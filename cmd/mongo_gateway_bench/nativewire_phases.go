package main

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/buger/jsonparser"
	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/nativewire"
	"go.mongodb.org/mongo-driver/v2/bson"
)

type nativeWireClientPool struct {
	clients []*nativewire.Client
	closers []func() error
}

func openNativeWireClientPool(ctx context.Context, cfg config, target *benchTarget, count int, compression nativewire.CompressionCodec) (*nativeWireClientPool, error) {
	if count <= 0 {
		count = 1
	}
	pool := &nativeWireClientPool{
		clients: make([]*nativewire.Client, 0, count),
		closers: make([]func() error, 0, count),
	}
	for i := 0; i < count; i++ {
		var (
			client *nativewire.Client
			closer func() error
			err    error
		)
		switch cfg.ClientMode {
		case clientModeNativeWireInproc:
			if target.nativeServer == nil {
				pool.Close()
				return nil, errors.New("native-wire-inproc target missing nativeServer")
			}
			client, closer, err = nativewire.NewInProcessClient(ctx, target.nativeServer)
			if err == nil && compression != nativewire.CompressionNone {
				client.SetCompression(compression)
				err = client.Hello(ctx)
			}
		case clientModeNativeWireTCP:
			if target.nativeAddr == "" {
				pool.Close()
				return nil, errors.New("native-wire-tcp target missing nativeAddr")
			}
			client, err = nativewire.DialContext(ctx, "tcp", target.nativeAddr)
			if err == nil {
				closer = client.Close
				if compression != nativewire.CompressionNone {
					client.SetCompression(compression)
					err = client.Hello(ctx)
				}
			}
		default:
			pool.Close()
			return nil, fmt.Errorf("unsupported native-wire client mode %q", cfg.ClientMode)
		}
		if err != nil {
			pool.Close()
			return nil, err
		}
		pool.clients = append(pool.clients, client)
		pool.closers = append(pool.closers, closer)
	}
	return pool, nil
}

func (p *nativeWireClientPool) Close() {
	if p == nil {
		return
	}
	for _, fn := range p.closers {
		if fn != nil {
			_ = fn()
		}
	}
}

func nativeWireFullCollectionName(cfg config) string {
	return cfg.Database + "." + cfg.Collection
}

func runNativeWireConcurrentOpsWithStop(ctx context.Context, cfg config, target *benchTarget, workers, totalOps int, shouldStop func() bool, fn func(worker int, client *nativewire.Client, op int) error) error {
	if workers <= 0 {
		workers = 1
	}
	pool, err := openNativeWireClientPool(ctx, cfg, target, workers, nativewire.CompressionNone)
	if err != nil {
		return err
	}
	defer pool.Close()

	workCh := make(chan int, workers*2)
	errCh := make(chan error, workers)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(workerID int, client *nativewire.Client) {
			defer wg.Done()
			for op := range workCh {
				if err := fn(workerID, client, op); err != nil {
					select {
					case errCh <- err:
					default:
					}
					return
				}
			}
		}(w, pool.clients[w])
	}

	var firstErr error
	for op := 0; op < totalOps; op++ {
		if op > 0 && shouldStop != nil && shouldStop() {
			break
		}
		select {
		case err := <-errCh:
			firstErr = err
		case <-ctx.Done():
			firstErr = ctx.Err()
		case workCh <- op:
		}
		if firstErr != nil {
			break
		}
	}
	close(workCh)
	wg.Wait()
	if firstErr != nil {
		return firstErr
	}
	select {
	case err := <-errCh:
		return err
	default:
		return nil
	}
}

func runNativeWirePingSweep(ctx context.Context, cfg config, target *benchTarget, profiler *profileRecorder) ([]phaseResult, error) {
	if len(cfg.PingSweep) == 0 {
		return nil, nil
	}
	phases := make([]phaseResult, 0, len(cfg.PingSweep))
	for _, clients := range cfg.PingSweep {
		phaseName := fmt.Sprintf("concurrent_ping_c%d", clients)
		phase, err := measureTreeDBProfiledPhase(target, profiler, phaseName, cfg.PingOps, func(sample func(time.Duration)) error {
			return runNativeWireConcurrentOpsWithStop(ctx, cfg, target, clients, cfg.PingOps, nil, func(_ int, client *nativewire.Client, _ int) error {
				begin := time.Now()
				err := client.Ping(ctx)
				sample(time.Since(begin))
				return err
			})
		})
		if err != nil {
			return nil, err
		}
		phases = append(phases, phase)
	}
	return phases, nil
}

func runNativeWireCoreAndTier1Phases(ctx context.Context, cfg config, target *benchTarget, profiler *profileRecorder, result *benchmarkResult, updatedCityValuesForUpdate func() []string) error {
	collName := nativeWireFullCollectionName(cfg)
	pool, err := openNativeWireClientPool(ctx, cfg, target, 1, nativewire.CompressionNone)
	if err != nil {
		return err
	}
	defer pool.Close()
	client := pool.clients[0]

	handle, err := client.OpenCollection(ctx, collName)
	if err != nil {
		return fmt.Errorf("nativewire open collection %s: %w", collName, err)
	}
	ref := nativewire.CollectionHandleRef(handle)

	// 1. id_find_one
	idPhase, err := measureTreeDBProfiledPhaseWithBudget(target, profiler, cfg, "id_find_one", cfg.Reads, func(sample func(time.Duration), shouldStop func() bool) error {
		idBuf := make([][]byte, 1)
		for i := 0; i < cfg.Reads; i++ {
			if i > 0 && shouldStop() {
				break
			}
			ordinal := benchmarkDocumentOrdinal(i, 7, cfg.Documents)
			idBuf[0] = nativeWireMongoPrimaryID(cfg.DocumentShape, ordinal)
			begin := time.Now()
			_, present, err := client.GetManyHandle(ctx, handle, idBuf)
			sample(time.Since(begin))
			if err != nil {
				return err
			}
			if len(present) != 1 || !present[0] {
				return fmt.Errorf("nativewire id_find_one missing doc ordinal=%d", ordinal)
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	result.Phases = append(result.Phases, idPhase)

	// 2. email_find_one
	if runEmailFindPhase(cfg) {
		emailPhase, err := measureTreeDBProfiledPhaseWithBudget(target, profiler, cfg, "email_find_one", cfg.Reads, func(sample func(time.Duration), shouldStop func() bool) error {
			for i := 0; i < cfg.Reads; i++ {
				if i > 0 && shouldStop() {
					break
				}
				ordinal := benchmarkDocumentOrdinal(i, 13, cfg.Documents)
				email := benchmarkEmail(ordinal)
				begin := time.Now()
				ids, _, err := client.IndexLookup(ctx, collName, "email_1", email, nativewire.CursorLimits{MaxItems: 1})
				if err == nil && len(ids) > 0 {
					_, _, err = client.GetManyHandle(ctx, handle, ids[:1])
				}
				sample(time.Since(begin))
				if err != nil {
					return err
				}
				if len(ids) == 0 {
					return fmt.Errorf("nativewire email_find_one missing email=%s", email)
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
		result.Phases = append(result.Phases, emailPhase)
	}

	// 3. age_range_indexed_limit_10
	rangePhaseName := "age_range_scan_limit_10"
	if cfg.RangeIndex {
		rangePhaseName = "age_range_indexed_limit_10"
	}
	rangePhase, err := runNativeWireRangePhase(ctx, cfg, target, profiler, client, handle, collName, rangePhaseName, cfg.RangeReads)
	if err != nil {
		return err
	}
	result.Phases = append(result.Phases, rangePhase)

	// 4. concurrent range readers
	for _, concurrentReaders := range concurrentRangeReaderCounts(cfg) {
		phaseName := fmt.Sprintf("concurrent_%s_r%d", rangePhaseName, concurrentReaders)
		cRangePhase, err := runNativeWireConcurrentRangePhase(ctx, cfg, target, profiler, collName, phaseName, concurrentReaders, cfg.ConcurrentRangeReads)
		if err != nil {
			return err
		}
		result.Phases = append(result.Phases, cRangePhase)
	}

	// 5. id_update_set
	var updateCityValues []string
	if cfg.Updates > 0 {
		updateCityValues = updatedCityValuesForUpdate()
	}
	updatePhase, err := measureTreeDBProfiledPhaseWithBudget(target, profiler, cfg, "id_update_set", cfg.Updates, func(sample func(time.Duration), shouldStop func() bool) error {
		for i := 0; i < cfg.Updates; i++ {
			if i > 0 && shouldStop() {
				break
			}
			ordinal := benchmarkDocumentOrdinal(i, 31, cfg.Documents)
			id := nativeWireMongoPrimaryID(cfg.DocumentShape, ordinal)
			mut := nativeWireSetUpdateMutation(i, ordinal, cfg.Documents, false, cfg.UpdateIndexedField, updateCityValues)
			begin := time.Now()
			res, err := client.MutateDocument(ctx, ref, id, mut, collections.MutateOptions{})
			sample(time.Since(begin))
			if err != nil {
				return err
			}
			if res.MatchedCount != 1 {
				return fmt.Errorf("nativewire id_update_set matched=%d want 1", res.MatchedCount)
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	result.Phases = append(result.Phases, updatePhase)

	// 6. concurrent read phases
	for _, readKind := range concurrentReadKindsForConfig(cfg) {
		for _, concurrentReaders := range concurrentReaderCounts(cfg) {
			if readKind == concurrentReadKindRange {
				phaseName := fmt.Sprintf("concurrent_%s_r%d", rangePhaseName, concurrentReaders)
				p, err := runNativeWireConcurrentRangePhase(ctx, cfg, target, profiler, collName, phaseName, concurrentReaders, cfg.ConcurrentReads)
				if err != nil {
					return err
				}
				result.Phases = append(result.Phases, p)
				continue
			}
			phaseName := concurrentReadPhaseName(cfg, readKind, concurrentReaders)
			p, err := measureTreeDBProfiledPhaseWithBudget(target, profiler, cfg, phaseName, cfg.ConcurrentReads, func(sample func(time.Duration), shouldStop func() bool) error {
				return runNativeWireConcurrentOpsWithStop(ctx, cfg, target, concurrentReaders, cfg.ConcurrentReads, shouldStop, func(_ int, c *nativewire.Client, op int) error {
					switch readKind {
					case concurrentReadKindID:
						ordinal := benchmarkDocumentOrdinal(op, 7, cfg.Documents)
						id := nativeWireMongoPrimaryID(cfg.DocumentShape, ordinal)
						begin := time.Now()
						_, present, err := c.GetMany(ctx, collName, [][]byte{id})
						sample(time.Since(begin))
						if err != nil {
							return err
						}
						if len(present) != 1 || !present[0] {
							return fmt.Errorf("nativewire concurrent id_find_one missing ordinal=%d", ordinal)
						}
						return nil
					case concurrentReadKindEmail:
						ordinal := benchmarkDocumentOrdinal(op, 13, cfg.Documents)
						email := benchmarkEmail(ordinal)
						begin := time.Now()
						ids, _, err := c.IndexLookup(ctx, collName, "email_1", email, nativewire.CursorLimits{MaxItems: 1})
						if err == nil && len(ids) > 0 {
							_, _, err = c.GetMany(ctx, collName, ids[:1])
						}
						sample(time.Since(begin))
						return err
					default:
						return fmt.Errorf("unsupported concurrent read kind %q", readKind)
					}
				})
			})
			if err != nil {
				return err
			}
			result.Phases = append(result.Phases, p)
		}
	}

	// 7. concurrent write phases
	for _, concurrentWriters := range concurrentWriterCounts(cfg) {
		phaseName := fmt.Sprintf("concurrent_id_update_set_w%d", concurrentWriters)
		concurrentUpdateCityValues := updatedCityValuesForUpdate()
		cWritePhase, err := measureTreeDBProfiledPhaseWithBudget(target, profiler, cfg, phaseName, cfg.ConcurrentWrites, func(sample func(time.Duration), shouldStop func() bool) error {
			return runNativeWireConcurrentOpsWithStop(ctx, cfg, target, concurrentWriters, cfg.ConcurrentWrites, shouldStop, func(_ int, c *nativewire.Client, op int) error {
				ordinal := benchmarkDocumentOrdinal(op, 37, cfg.Documents)
				id := nativeWireMongoPrimaryID(cfg.DocumentShape, ordinal)
				mut := nativeWireSetUpdateMutation(concurrentUpdateOperation(op, concurrentWriters, cfg.ConcurrentWrites), ordinal, cfg.Documents, true, cfg.UpdateIndexedField, concurrentUpdateCityValues)
				begin := time.Now()
				res, err := c.MutateDocument(ctx, nativewire.CollectionNameRef(collName), id, mut, collections.MutateOptions{})
				sample(time.Since(begin))
				if err != nil {
					return err
				}
				if res.MatchedCount != 1 {
					return fmt.Errorf("nativewire concurrent update matched=%d want 1", res.MatchedCount)
				}
				return nil
			})
		})
		if err != nil {
			return err
		}
		result.Phases = append(result.Phases, cWritePhase)
	}

	// 8. Tier 1 phases (all 11 phases over nativewire across template-v1, bson, json)
	if len(cfg.Tier1Phases) > 0 {
		tier1Results, err := runTier1NativeWirePhases(ctx, cfg, target, profiler, client, handle, collName)
		if err != nil {
			return err
		}
		result.Phases = append(result.Phases, tier1Results...)
	}

	// 9. id_delete_one
	if cfg.Deletes > 0 {
		deletePhase, err := measureTreeDBProfiledPhaseWithBudget(target, profiler, cfg, "id_delete_one", cfg.Deletes, func(sample func(time.Duration), shouldStop func() bool) error {
			idBuf := make([][]byte, 1)
			for i := 0; i < cfg.Deletes; i++ {
				if i > 0 && shouldStop() {
					break
				}
				idBuf[0] = nativeWireMongoPrimaryID(cfg.DocumentShape, cfg.Documents-1-i)
				begin := time.Now()
				deleted, err := client.DeleteBatch(ctx, collName, idBuf, nativewire.AckVisible)
				sample(time.Since(begin))
				if err != nil {
					return err
				}
				if deleted != 1 {
					return fmt.Errorf("nativewire id_delete_one deleted=%d want 1", deleted)
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
		result.Phases = append(result.Phases, deletePhase)
	}

	return nil
}

func nativeWireExtractAgeInt64(format collections.DocumentFormat, col *collections.Collection, mat *collections.StoredDocumentJSONMaterializer, jsonScratch *[]byte, doc []byte) (int64, error) {
	switch format {
	case collections.DocumentFormatBSON:
		age, ok := directBSONInt64Field(doc, "age")
		if !ok {
			return 0, errors.New("nativewire range document missing int64 age")
		}
		return age, nil
	case collections.DocumentFormatTemplateV1:
		var (
			raw []byte
			err error
		)
		if mat != nil {
			raw, err = mat.MaterializeJSONInto((*jsonScratch)[:0], doc)
		}
		if (mat == nil || err != nil) && col != nil {
			raw, err = col.StoredDocumentJSON(doc)
		}
		if err != nil {
			return 0, err
		}
		*jsonScratch = raw
		age, err := jsonparser.GetInt(raw, "age")
		if err != nil {
			return 0, fmt.Errorf("nativewire range template-v1 document missing int64 age: %w", err)
		}
		return age, nil
	default:
		age, err := jsonparser.GetInt(doc, "age")
		if err != nil {
			return 0, fmt.Errorf("nativewire range json document missing int64 age: %w", err)
		}
		return age, nil
	}
}

func nativeWireValidateAgeRangeDocs(format collections.DocumentFormat, col *collections.Collection, mat *collections.StoredDocumentJSONMaterializer, jsonScratch *[]byte, docs [][]byte, present []bool, minAge int64) (int, error) {
	count := 0
	for i, doc := range docs {
		if present != nil && (i >= len(present) || !present[i]) {
			continue
		}
		age, err := nativeWireExtractAgeInt64(format, col, mat, jsonScratch, doc)
		if err != nil {
			return count, err
		}
		if age < minAge {
			return count, fmt.Errorf("nativewire range returned age=%d below %d", age, minAge)
		}
		count++
	}
	return count, nil
}

func runNativeWireRangeOperation(ctx context.Context, cfg config, client *nativewire.Client, handle nativewire.CollectionHandle, useHandle bool, collName string, col *collections.Collection, mat *collections.StoredDocumentJSONMaterializer, jsonScratch *[]byte, minAge int64) error {
	if cfg.RangeIndex {
		ids, _, err := client.IndexRange(ctx, collName, "age_1", nativewire.IndexRange{
			Lower:          nativewire.Scalar{Type: collections.IndexValueInt64, Value: minAge},
			LowerInclusive: true,
			UpperUnbounded: true,
			Limit:          10,
		})
		if err != nil {
			return err
		}
		if len(ids) == 0 {
			return fmt.Errorf("nativewire indexed range returned no documents for minAge=%d", minAge)
		}
		var (
			docs    [][]byte
			present []bool
		)
		if useHandle {
			docs, present, err = client.GetManyHandle(ctx, handle, ids)
		} else {
			docs, present, err = client.GetMany(ctx, collName, ids)
		}
		if err != nil {
			return err
		}
		count, err := nativeWireValidateAgeRangeDocs(cfg.TreeDBDocumentFormat, col, mat, jsonScratch, docs, present, minAge)
		if err != nil {
			return err
		}
		if count == 0 {
			return fmt.Errorf("nativewire indexed range resolved no documents for minAge=%d", minAge)
		}
		return nil
	}

	filter := collections.DocumentFilter{
		Predicates: []collections.FieldPredicate{
			{Field: "age", Op: collections.FilterOpGte, Value: collections.FieldInt64(minAge)},
		},
	}
	page, err := client.OpenScanFilter(ctx, collName, filter, 10, nativewire.CursorLimits{MaxItems: 10})
	if err != nil {
		return err
	}
	seen := 0
	for {
		n, vErr := nativeWireValidateAgeRangeDocs(cfg.TreeDBDocumentFormat, col, mat, jsonScratch, page.Docs, nil, minAge)
		seen += n
		if vErr != nil {
			if page.Cursor.HasMore && page.Cursor.CursorID != 0 {
				_ = client.CursorClose(ctx, page.Cursor.CursorID)
			}
			return vErr
		}
		if !page.Cursor.HasMore || page.Cursor.CursorID == 0 {
			break
		}
		if seen >= 10 {
			_ = client.CursorClose(ctx, page.Cursor.CursorID)
			break
		}
		page, err = client.CursorNext(ctx, page.Cursor.CursorID, nativewire.CursorLimits{MaxItems: 10 - seen})
		if err != nil {
			return err
		}
	}
	if seen == 0 {
		return fmt.Errorf("nativewire scan range returned no documents for minAge=%d", minAge)
	}
	return nil
}

func runNativeWireRangePhase(ctx context.Context, cfg config, target *benchTarget, profiler *profileRecorder, client *nativewire.Client, handle nativewire.CollectionHandle, collName, phaseName string, ops int) (phaseResult, error) {
	var (
		col *collections.Collection
		mat *collections.StoredDocumentJSONMaterializer
		err error
	)
	if cfg.TreeDBDocumentFormat == collections.DocumentFormatTemplateV1 && target != nil && target.collections != nil {
		col, err = target.collections.OpenCollection(collName)
		if err != nil {
			return phaseResult{}, err
		}
		mat, err = col.NewStoredDocumentJSONMaterializer()
		if err != nil {
			return phaseResult{}, err
		}
		defer func() { _ = mat.Close() }()
	}
	var jsonScratch []byte
	return measureTreeDBProfiledPhaseWithBudget(target, profiler, cfg, phaseName, ops, func(sample func(time.Duration), shouldStop func() bool) error {
		for i := 0; i < ops; i++ {
			if i > 0 && shouldStop() {
				break
			}
			minAge := rangeReadMinAge(i, cfg.Documents)
			begin := time.Now()
			err := runNativeWireRangeOperation(ctx, cfg, client, handle, true, collName, col, mat, &jsonScratch, minAge)
			sample(time.Since(begin))
			if err != nil {
				return err
			}
		}
		return nil
	})
}

func runNativeWireConcurrentRangePhase(ctx context.Context, cfg config, target *benchTarget, profiler *profileRecorder, collName, phaseName string, workers, ops int) (phaseResult, error) {
	if workers <= 0 {
		workers = 1
	}
	var (
		col       *collections.Collection
		mats      []*collections.StoredDocumentJSONMaterializer
		scratches = make([][]byte, workers)
		err       error
	)
	if cfg.TreeDBDocumentFormat == collections.DocumentFormatTemplateV1 && target != nil && target.collections != nil {
		col, err = target.collections.OpenCollection(collName)
		if err != nil {
			return phaseResult{}, err
		}
		mats = make([]*collections.StoredDocumentJSONMaterializer, workers)
		for i := 0; i < workers; i++ {
			mats[i], err = col.NewStoredDocumentJSONMaterializer()
			if err != nil {
				for j := 0; j < i; j++ {
					_ = mats[j].Close()
				}
				return phaseResult{}, err
			}
		}
		defer func() {
			for _, m := range mats {
				if m != nil {
					_ = m.Close()
				}
			}
		}()
	}
	return measureTreeDBProfiledPhaseWithBudget(target, profiler, cfg, phaseName, ops, func(sample func(time.Duration), shouldStop func() bool) error {
		return runNativeWireConcurrentOpsWithStop(ctx, cfg, target, workers, ops, shouldStop, func(worker int, c *nativewire.Client, op int) error {
			minAge := rangeReadMinAge(op, cfg.Documents)
			var mat *collections.StoredDocumentJSONMaterializer
			if worker < len(mats) {
				mat = mats[worker]
			}
			begin := time.Now()
			err := runNativeWireRangeOperation(ctx, cfg, c, 0, false, collName, col, mat, &scratches[worker], minAge)
			sample(time.Since(begin))
			return err
		})
	})
}

func nativeWireSetUpdateMutation(op, documentOrdinal, docCount int, concurrent bool, updateIndexedField bool, updatedCityValues []string) collections.DocumentMutation {
	score := float64((op+documentOrdinal)%1000) / 10.0
	if concurrent {
		score += 0.5
	}
	ops := []collections.FieldMutation{
		{Op: collections.FieldOpSet, Path: "score", Value: collections.FieldFloat64(score)},
	}
	if updateIndexedField && len(updatedCityValues) > 0 {
		ops = append(ops, collections.FieldMutation{
			Op:    collections.FieldOpSet,
			Path:  "city",
			Value: collections.FieldString(updatedCityValues[(op+documentOrdinal)%len(updatedCityValues)]),
		})
	}
	return collections.DocumentMutation{Ops: ops}
}

func runTier1NativeWirePhases(ctx context.Context, cfg config, target *benchTarget, profiler *profileRecorder, client *nativewire.Client, handle nativewire.CollectionHandle, collName string) ([]phaseResult, error) {
	ops := cfg.Tier1Ops
	if ops <= 0 {
		ops = 2000
	}
	ref := nativewire.CollectionHandleRef(handle)
	results := make([]phaseResult, 0, len(cfg.Tier1Phases))

	for _, phaseName := range cfg.Tier1Phases {
		var (
			phase phaseResult
			err   error
		)
		switch phaseName {
		case tier1PhaseUpdateInc:
			phase, err = measureTreeDBProfiledPhaseWithBudget(target, profiler, cfg, tier1PhaseUpdateInc, ops, func(sample func(time.Duration), shouldStop func() bool) error {
				for i := 0; i < ops; i++ {
					if i > 0 && shouldStop() {
						break
					}
					ordinal := benchmarkDocumentOrdinal(i, 41, cfg.Documents)
					id := nativeWireMongoPrimaryID(cfg.DocumentShape, ordinal)
					mut := collections.DocumentMutation{
						Ops: []collections.FieldMutation{
							{Op: collections.FieldOpInc, Path: "score", Value: collections.FieldFloat64(1.5)},
							{Op: collections.FieldOpSet, Path: "tier1_tag", Value: collections.FieldString("inc")},
						},
					}
					begin := time.Now()
					res, err := client.MutateDocument(ctx, ref, id, mut, collections.MutateOptions{})
					sample(time.Since(begin))
					if err != nil {
						return err
					}
					if res.MatchedCount != 1 {
						return fmt.Errorf("nativewire %s matched=%d want 1", tier1PhaseUpdateInc, res.MatchedCount)
					}
				}
				return nil
			})

		case tier1PhaseFindAndModify:
			phase, err = measureTreeDBProfiledPhaseWithBudget(target, profiler, cfg, tier1PhaseFindAndModify, ops, func(sample func(time.Duration), shouldStop func() bool) error {
				for i := 0; i < ops; i++ {
					if i > 0 && shouldStop() {
						break
					}
					ordinal := benchmarkDocumentOrdinal(i, 43, cfg.Documents)
					email := benchmarkEmail(ordinal)
					mut := collections.DocumentMutation{
						Ops: []collections.FieldMutation{
							{Op: collections.FieldOpInc, Path: "score", Value: collections.FieldFloat64(1.0)},
						},
					}
					req := collections.FindAndModifyRequest{
						Filter: collections.DocumentFilter{
							Predicates: []collections.FieldPredicate{{Field: "email", Op: collections.FilterOpEq, Value: collections.FieldString(email)}},
						},
						Mutation:  &mut,
						ReturnNew: true,
					}
					begin := time.Now()
					res, err := client.FindAndModify(ctx, ref, req)
					sample(time.Since(begin))
					if err != nil {
						return err
					}
					if !res.Found {
						return fmt.Errorf("nativewire %s missing email=%s", tier1PhaseFindAndModify, email)
					}
				}
				return nil
			})

		case tier1PhaseCountFiltered:
			n := min(ops, 200)
			phase, err = measureTreeDBProfiledPhaseWithBudget(target, profiler, cfg, tier1PhaseCountFiltered, n, func(sample func(time.Duration), shouldStop func() bool) error {
				for i := 0; i < n; i++ {
					if i > 0 && shouldStop() {
						break
					}
					city := benchmarkCity(i)
					filter := collections.DocumentFilter{
						Predicates: []collections.FieldPredicate{{Field: "city", Op: collections.FilterOpEq, Value: collections.FieldString(city)}},
					}
					begin := time.Now()
					_, err := client.CountDocuments(ctx, ref, filter, collections.CountOptions{})
					sample(time.Since(begin))
					if err != nil {
						return err
					}
				}
				return nil
			})

		case tier1PhaseEstimatedCount:
			n := min(ops, 500)
			phase, err = measureTreeDBProfiledPhaseWithBudget(target, profiler, cfg, tier1PhaseEstimatedCount, n, func(sample func(time.Duration), shouldStop func() bool) error {
				for i := 0; i < n; i++ {
					if i > 0 && shouldStop() {
						break
					}
					begin := time.Now()
					cnt, err := client.EstimatedDocumentCount(ctx, ref)
					sample(time.Since(begin))
					if err != nil {
						return err
					}
					if cnt <= 0 {
						return fmt.Errorf("nativewire %s count=%d want >0", tier1PhaseEstimatedCount, cnt)
					}
				}
				return nil
			})

		case tier1PhaseDistinctIndexed:
			n := min(ops, 200)
			phase, err = measureTreeDBProfiledPhaseWithBudget(target, profiler, cfg, tier1PhaseDistinctIndexed, n, func(sample func(time.Duration), shouldStop func() bool) error {
				for i := 0; i < n; i++ {
					if i > 0 && shouldStop() {
						break
					}
					begin := time.Now()
					res, err := client.Distinct(ctx, ref, "city", collections.DocumentFilter{}, collections.DistinctOptions{})
					sample(time.Since(begin))
					if err != nil {
						return err
					}
					if len(res.Values) == 0 {
						return fmt.Errorf("nativewire %s returned 0 values", tier1PhaseDistinctIndexed)
					}
				}
				return nil
			})

		case tier1PhaseUpdateManyIndexed:
			n := min(ops, 200)
			phase, err = measureTreeDBProfiledPhaseWithBudget(target, profiler, cfg, tier1PhaseUpdateManyIndexed, n, func(sample func(time.Duration), shouldStop func() bool) error {
				for i := 0; i < n; i++ {
					if i > 0 && shouldStop() {
						break
					}
					email := benchmarkEmail(benchmarkDocumentOrdinal(i, 47, cfg.Documents))
					filter := collections.DocumentFilter{
						Predicates: []collections.FieldPredicate{{Field: "email", Op: collections.FilterOpEq, Value: collections.FieldString(email)}},
					}
					mut := collections.DocumentMutation{
						Ops: []collections.FieldMutation{
							{Op: collections.FieldOpInc, Path: "score", Value: collections.FieldFloat64(0.5)},
						},
					}
					begin := time.Now()
					res, err := client.MutateByFilter(ctx, ref, filter, mut, collections.MutateByFilterOptions{Multi: true})
					sample(time.Since(begin))
					if err != nil {
						return err
					}
					if res.MatchedCount < 1 {
						return fmt.Errorf("nativewire %s matched=%d want >=1", tier1PhaseUpdateManyIndexed, res.MatchedCount)
					}
				}
				return nil
			})

		case tier1PhaseDropRecreate:
			n := min(ops, 50)
			scratchName := cfg.Database + ".tier1_drop_scratch"
			phase, err = measureTreeDBProfiledPhaseWithBudget(target, profiler, cfg, tier1PhaseDropRecreate, n, func(sample func(time.Duration), shouldStop func() bool) error {
				seedIDs := make([][]byte, 10)
				seedDocs := make([][]byte, 10)
				for j := 0; j < 10; j++ {
					seedIDs[j] = nativeWireMongoPrimaryID(cfg.DocumentShape, j)
					var encErr error
					seedDocs[j], encErr = nativeWireStoredDocumentWithExtra(cfg.TreeDBDocumentFormat, cfg.DocumentShape, 0, j, nil, nil, nil)
					if encErr != nil {
						return encErr
					}
				}
				for i := 0; i < n; i++ {
					if i > 0 && shouldStop() {
						break
					}
					begin := time.Now()
					if _, err := client.DropCollection(ctx, scratchName); err != nil {
						return err
					}
					meta := collections.CollectionMeta{
						Name:    scratchName,
						Options: treeDBBenchmarkCollectionOptions(cfg),
						Indexes: []collections.IndexDefinition{
							{Name: "email_1", Field: "email", ValueType: collections.IndexValueString},
						},
					}
					if _, err := client.CreateCollection(ctx, meta); err != nil {
						return err
					}
					if _, err := client.InsertBatch(ctx, scratchName, cfg.TreeDBDocumentFormat, seedIDs, seedDocs, nativewire.AckVisible); err != nil {
						return err
					}
					sample(time.Since(begin))
				}
				_, _ = client.DropCollection(ctx, scratchName)
				return nil
			})

		case tier1PhaseOpCompressed:
			n := min(ops, 500)
			compPool, err := openNativeWireClientPool(ctx, cfg, target, 1, nativewire.CompressionZstd)
			if err != nil {
				return nil, fmt.Errorf("nativewire %s open compressed client: %w", tier1PhaseOpCompressed, err)
			}
			compClient := compPool.clients[0]
			bigNote := strings.Repeat("tier1-zstd-compressible-payload-", 24)
			phase, err = measureTreeDBProfiledPhaseWithBudget(target, profiler, cfg, tier1PhaseOpCompressed, n, func(sample func(time.Duration), shouldStop func() bool) error {
				for i := 0; i < n; i++ {
					if i > 0 && shouldStop() {
						break
					}
					ordinal := benchmarkDocumentOrdinal(i, 53, cfg.Documents)
					id := nativeWireMongoPrimaryID(cfg.DocumentShape, ordinal)
					mut := collections.DocumentMutation{
						Ops: []collections.FieldMutation{
							{Op: collections.FieldOpSet, Path: "compressed_note", Value: collections.FieldString(bigNote)},
						},
					}
					begin := time.Now()
					res, err := compClient.MutateDocument(ctx, nativewire.CollectionNameRef(collName), id, mut, collections.MutateOptions{})
					sample(time.Since(begin))
					if err != nil {
						return err
					}
					if res.MatchedCount != 1 {
						return fmt.Errorf("nativewire %s matched=%d want 1", tier1PhaseOpCompressed, res.MatchedCount)
					}
				}
				return nil
			})
			compPool.Close()

		case tier1PhaseUpdateExtended:
			n := min(ops, 500)
			phase, err = measureTreeDBProfiledPhaseWithBudget(target, profiler, cfg, tier1PhaseUpdateExtended, n, func(sample func(time.Duration), shouldStop func() bool) error {
				sliceLimit := 4
				for i := 0; i < n; i++ {
					if i > 0 && shouldStop() {
						break
					}
					ordinal := benchmarkDocumentOrdinal(i, 59, cfg.Documents)
					id := nativeWireMongoPrimaryID(cfg.DocumentShape, ordinal)
					mut := collections.DocumentMutation{
						Ops: []collections.FieldMutation{
							{Op: collections.FieldOpMul, Path: "score", Value: collections.FieldFloat64(1.0)},
							{Op: collections.FieldOpMin, Path: "age", Value: collections.FieldInt64(99)},
							{Op: collections.FieldOpCurrentDate, Path: "tier1_ts"},
							{Op: collections.FieldOpPush, Path: "tags", HasEach: true, Values: []collections.FieldValue{collections.FieldString("t" + strconv.Itoa(i%16))}, Slice: &sliceLimit},
						},
					}
					begin := time.Now()
					res, err := client.MutateDocument(ctx, ref, id, mut, collections.MutateOptions{})
					sample(time.Since(begin))
					if err != nil {
						return err
					}
					if res.MatchedCount != 1 {
						return fmt.Errorf("nativewire %s matched=%d want 1", tier1PhaseUpdateExtended, res.MatchedCount)
					}
				}
				return nil
			})

		case tier1PhaseFindAndModifyRemoveSrt:
			n := min(ops, 200)
			queueName := cfg.Database + ".tier1_queue_scratch"
			_, _ = client.DropCollection(ctx, queueName)
			if _, err := client.CreateCollection(ctx, collections.CollectionMeta{
				Name:    queueName,
				Options: treeDBBenchmarkCollectionOptions(cfg),
				Indexes: []collections.IndexDefinition{
					{Name: "priority_1", Field: "priority", ValueType: collections.IndexValueInt64},
				},
			}); err != nil {
				return nil, err
			}
			qIDs := make([][]byte, n)
			qDocs := make([][]byte, n)
			rng := rand.New(rand.NewSource(42))
			for j := 0; j < n; j++ {
				idStr := fmt.Sprintf("job-%06d", j)
				qIDs[j] = []byte(idStr)
				rawJSON := fmt.Sprintf(`{"_id":%q,"priority":%d,"state":"queued"}`, idStr, rng.Intn(1000))
				var encErr error
				qDocs[j], encErr = encodeNativeWireScratchDoc(cfg.TreeDBDocumentFormat, rawJSON)
				if encErr != nil {
					return nil, encErr
				}
			}
			if _, err := client.InsertBatch(ctx, queueName, cfg.TreeDBDocumentFormat, qIDs, qDocs, nativewire.AckVisible); err != nil {
				return nil, err
			}
			qRef := nativewire.CollectionNameRef(queueName)
			phase, err = measureTreeDBProfiledPhaseWithBudget(target, profiler, cfg, tier1PhaseFindAndModifyRemoveSrt, n, func(sample func(time.Duration), shouldStop func() bool) error {
				for i := 0; i < n; i++ {
					if i > 0 && shouldStop() {
						break
					}
					begin := time.Now()
					res, err := client.FindAndModify(ctx, qRef, collections.FindAndModifyRequest{
						Sort:   &collections.FindAndModifySort{Field: "priority", Descending: false},
						Remove: true,
					})
					sample(time.Since(begin))
					if err != nil {
						return err
					}
					if !res.Found {
						return fmt.Errorf("nativewire %s queue unexpectedly empty at op %d", tier1PhaseFindAndModifyRemoveSrt, i)
					}
				}
				return nil
			})
			_, _ = client.DropCollection(ctx, queueName)

		case tier1PhaseRetryableWrites:
			n := min(ops, 500)
			var sid [16]byte
			binary.LittleEndian.PutUint64(sid[0:8], 0x5452454544425257)
			binary.LittleEndian.PutUint64(sid[8:16], uint64(time.Now().UnixNano()))
			phase, err = measureTreeDBProfiledPhaseWithBudget(target, profiler, cfg, tier1PhaseRetryableWrites, n*2, func(sample func(time.Duration), shouldStop func() bool) error {
				for i := 0; i < n; i++ {
					if i > 0 && shouldStop() {
						break
					}
					ordinal := benchmarkDocumentOrdinal(i, 61, cfg.Documents)
					id := nativeWireMongoPrimaryID(cfg.DocumentShape, ordinal)
					mut := collections.DocumentMutation{
						Ops: []collections.FieldMutation{
							{Op: collections.FieldOpInc, Path: "score", Value: collections.FieldFloat64(1.0)},
						},
					}
					rctx := nativewire.WithRetryWriteKey(ctx, sid, int64(i+1), 0)
					// First attempt (execute)
					begin := time.Now()
					res1, err := client.MutateDocument(rctx, ref, id, mut, collections.MutateOptions{})
					sample(time.Since(begin))
					if err != nil {
						return err
					}
					if res1.MatchedCount != 1 {
						return fmt.Errorf("nativewire %s matched=%d want 1", tier1PhaseRetryableWrites, res1.MatchedCount)
					}
					// Second attempt (0-alloc idempotent replay)
					begin = time.Now()
					res2, err := client.MutateDocument(rctx, ref, id, mut, collections.MutateOptions{})
					sample(time.Since(begin))
					if err != nil {
						return err
					}
					if res2.MatchedCount != 1 {
						return fmt.Errorf("nativewire %s replay matched=%d want 1", tier1PhaseRetryableWrites, res2.MatchedCount)
					}
				}
				return nil
			})
			_, _ = client.EndRetrySessions(ctx, [][16]byte{sid})

		default:
			return nil, fmt.Errorf("unsupported tier1 phase %q", phaseName)
		}
		if err != nil {
			return nil, err
		}
		results = append(results, phase)
	}
	return results, nil
}

func runTier1DirectPhases(ctx context.Context, cfg config, target *benchTarget, profiler *profileRecorder) ([]phaseResult, error) {
	if target == nil || target.collections == nil {
		return nil, errors.New("direct TreeDB Tier 1 benchmark requires a collection manager")
	}
	srv := nativewire.NewServer(nativewire.ServerOptions{
		Collections:      target.collections,
		Backend:          target.db,
		MaxScanDocuments: max(1, cfg.Documents),
	})
	defer func() { _ = srv.Close() }()

	directTarget := *target
	directTarget.nativeServer = srv
	directCfg := cfg
	directCfg.ClientMode = clientModeNativeWireInproc

	client, cleanup, err := nativewire.NewInProcessClient(ctx, srv)
	if err != nil {
		return nil, err
	}
	defer func() { _ = cleanup() }()

	collName := directTreeDBCollectionName(cfg)
	handle, err := client.OpenCollection(ctx, collName)
	if err != nil {
		return nil, err
	}
	return runTier1NativeWirePhases(ctx, directCfg, &directTarget, profiler, client, handle, collName)
}

func encodeNativeWireScratchDoc(format collections.DocumentFormat, rawJSON string) ([]byte, error) {
	switch format {
	case collections.DocumentFormatTemplateV1:
		return collections.EncodeTemplateV1DocumentJSON([]byte(rawJSON))
	case collections.DocumentFormatBSON:
		var doc bson.D
		if err := bson.UnmarshalExtJSON([]byte(rawJSON), false, &doc); err != nil {
			return nil, err
		}
		return bson.Marshal(doc)
	default:
		return []byte(rawJSON), nil
	}
}
