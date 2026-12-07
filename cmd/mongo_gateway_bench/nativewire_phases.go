package main

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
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

func prewarmNativeWireClientPool(ctx context.Context, pool *nativeWireClientPool) error {
	if pool == nil || len(pool.clients) == 0 {
		return nil
	}
	start := make(chan struct{})
	var wg sync.WaitGroup
	errCh := make(chan error, len(pool.clients))
	for _, client := range pool.clients {
		wg.Add(1)
		go func(c *nativewire.Client) {
			defer wg.Done()
			<-start
			if err := c.Ping(ctx); err != nil {
				errCh <- err
			}
		}(client)
	}
	close(start)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			return err
		}
	}
	return nil
}

func runNativeWireConcurrentOpsWithPool(ctx context.Context, clients []*nativewire.Client, totalOps int, shouldStop func() bool, fn func(worker int, client *nativewire.Client, op int) error) error {
	workers := effectiveConcurrentWorkers(len(clients), totalOps)
	if workers <= 0 {
		return nil
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var next atomic.Int64
	var wg sync.WaitGroup
	var errOnce sync.Once
	var firstErr error
	recordErr := func(err error) {
		if err == nil {
			return
		}
		errOnce.Do(func() {
			firstErr = err
			cancel()
		})
	}

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(workerID int, client *nativewire.Client) {
			defer wg.Done()
			for {
				if err := runCtx.Err(); err != nil {
					return
				}
				op := int(next.Add(1) - 1)
				if op >= totalOps {
					return
				}
				if op > 0 && shouldStop != nil && shouldStop() {
					return
				}
				if err := fn(workerID, client, op); err != nil {
					recordErr(err)
					return
				}
			}
		}(w, clients[w])
	}
	wg.Wait()
	if firstErr != nil {
		return firstErr
	}
	return ctx.Err()
}

func runNativeWirePingSweep(ctx context.Context, cfg config, target *benchTarget, profiler *profileRecorder) ([]phaseResult, error) {
	if len(cfg.PingSweep) == 0 {
		return nil, nil
	}
	maxPingClients := 0
	for _, clients := range cfg.PingSweep {
		w := effectiveConcurrentWorkers(clients, cfg.PingOps)
		if w > maxPingClients {
			maxPingClients = w
		}
	}
	pool, err := openNativeWireClientPool(ctx, cfg, target, maxPingClients, nativewire.CompressionNone)
	if err != nil {
		return nil, err
	}
	defer pool.Close()
	if err := prewarmNativeWireClientPool(ctx, pool); err != nil {
		return nil, fmt.Errorf("prewarm nativewire pool for ping sweep: %w", err)
	}
	phases := make([]phaseResult, 0, len(cfg.PingSweep))
	for _, clients := range cfg.PingSweep {
		workers := effectiveConcurrentWorkers(clients, cfg.PingOps)
		phaseName := fmt.Sprintf("concurrent_ping_c%d", clients)
		phase, err := measureTreeDBProfiledPhase(target, profiler, phaseName, cfg.PingOps, func(sample func(time.Duration)) error {
			return runNativeWireConcurrentOpsWithPool(ctx, pool.clients[:workers], cfg.PingOps, nil, func(_ int, client *nativewire.Client, _ int) error {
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
				res, err := client.IndexLookupDocuments(ctx, ref, "email_1", email, nativewire.CursorLimits{MaxItems: 1})
				sample(time.Since(begin))
				if err != nil {
					return err
				}
				if len(res.Docs) == 0 || len(res.Docs[0]) == 0 {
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
			if res.ModifiedCount != 1 {
				return fmt.Errorf("nativewire id_update_set modified=%d want 1", res.ModifiedCount)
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
			readWorkers := effectiveConcurrentWorkers(concurrentReaders, cfg.ConcurrentReads)
			readPool, err := openNativeWireClientPool(ctx, cfg, target, readWorkers, nativewire.CompressionNone)
			if err != nil {
				return err
			}
			if err := prewarmNativeWireClientPool(ctx, readPool); err != nil {
				readPool.Close()
				return fmt.Errorf("prewarm nativewire pool for %s: %w", phaseName, err)
			}
			p, err := measureTreeDBProfiledPhaseWithBudget(target, profiler, cfg, phaseName, cfg.ConcurrentReads, func(sample func(time.Duration), shouldStop func() bool) error {
				return runNativeWireConcurrentOpsWithPool(ctx, readPool.clients, cfg.ConcurrentReads, shouldStop, func(_ int, c *nativewire.Client, op int) error {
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
						res, err := c.IndexLookupDocuments(ctx, nativewire.CollectionNameRef(collName), "email_1", email, nativewire.CursorLimits{MaxItems: 1})
						sample(time.Since(begin))
						if err != nil {
							return err
						}
						if len(res.Docs) == 0 || len(res.Docs[0]) == 0 {
							return fmt.Errorf("nativewire concurrent email_find_one missing email=%s", email)
						}
						return nil
					default:
						return fmt.Errorf("unsupported concurrent read kind %q", readKind)
					}
				})
			})
			readPool.Close()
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
		writeWorkers := effectiveConcurrentWorkers(concurrentWriters, cfg.ConcurrentWrites)
		writePool, err := openNativeWireClientPool(ctx, cfg, target, writeWorkers, nativewire.CompressionNone)
		if err != nil {
			return err
		}
		if err := prewarmNativeWireClientPool(ctx, writePool); err != nil {
			writePool.Close()
			return fmt.Errorf("prewarm nativewire pool for %s: %w", phaseName, err)
		}
		cWritePhase, err := measureTreeDBProfiledPhaseWithBudget(target, profiler, cfg, phaseName, cfg.ConcurrentWrites, func(sample func(time.Duration), shouldStop func() bool) error {
			return runNativeWireConcurrentOpsWithPool(ctx, writePool.clients, cfg.ConcurrentWrites, shouldStop, func(_ int, c *nativewire.Client, op int) error {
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
				if res.ModifiedCount != 1 {
					return fmt.Errorf("nativewire concurrent update modified=%d want 1", res.ModifiedCount)
				}
				return nil
			})
		})
		writePool.Close()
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

	// 8b. Tier 2 query predicate phases over nativewire across template-v1, bson, json
	if len(cfg.Tier2Phases) > 0 {
		tier2Results, err := runTier2NativeWirePhases(ctx, cfg, target, profiler, client, collName)
		if err != nil {
			return err
		}
		result.Phases = append(result.Phases, tier2Results...)
	}

	// 9. id_delete_one
	if cfg.Deletes > 0 {
		// Prime client's cached catalog version once before timing deletes so
		// prior drop_collection phases do not trigger a CommandStats RPC on op 0.
		_, _ = client.CurrentCatalogVersion(ctx)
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
		ref := nativewire.CollectionNameRef(collName)
		if useHandle {
			ref = nativewire.CollectionHandleRef(handle)
		}
		res, err := client.IndexRangeDocuments(ctx, ref, "age_1", nativewire.IndexRange{
			Lower:          nativewire.Scalar{Type: collections.IndexValueInt64, Value: minAge},
			LowerInclusive: true,
			UpperUnbounded: true,
			Limit:          10,
		})
		if err != nil {
			return err
		}
		if len(res.Docs) == 0 {
			return fmt.Errorf("nativewire indexed range returned no documents for minAge=%d", minAge)
		}
		count, err := nativeWireValidateAgeRangeDocs(cfg.TreeDBDocumentFormat, col, mat, jsonScratch, res.Docs, nil, minAge)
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
	poolWorkers := effectiveConcurrentWorkers(workers, ops)
	pool, err := openNativeWireClientPool(ctx, cfg, target, poolWorkers, nativewire.CompressionNone)
	if err != nil {
		return phaseResult{}, err
	}
	defer pool.Close()
	if err := prewarmNativeWireClientPool(ctx, pool); err != nil {
		return phaseResult{}, fmt.Errorf("prewarm nativewire pool for %s: %w", phaseName, err)
	}
	return measureTreeDBProfiledPhaseWithBudget(target, profiler, cfg, phaseName, ops, func(sample func(time.Duration), shouldStop func() bool) error {
		return runNativeWireConcurrentOpsWithPool(ctx, pool.clients, ops, shouldStop, func(worker int, c *nativewire.Client, op int) error {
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
	updatedKey := "updated"
	updateSeqKey := "update_seq"
	if concurrent {
		updatedKey = "concurrent_updated"
		updateSeqKey = "concurrent_update_seq"
	}
	ops := make([]collections.FieldMutation, 0, 3)
	ops = append(ops,
		collections.FieldMutation{Op: collections.FieldOpSet, Path: updatedKey, Value: collections.FieldBool(true)},
		collections.FieldMutation{Op: collections.FieldOpSet, Path: updateSeqKey, Value: collections.FieldInt64(int64(op))},
	)
	if updateIndexedField {
		var city string
		if updatedCityValues != nil {
			if len(updatedCityValues) > 0 {
				city = benchmarkUpdatedCityFromValues(updatedCityValues, op, documentOrdinal, docCount)
			}
		} else {
			city = benchmarkUpdatedCity(op, documentOrdinal, docCount)
		}
		ops = append(ops, collections.FieldMutation{
			Op:    collections.FieldOpSet,
			Path:  "city",
			Value: collections.FieldString(city),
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
				mut := collections.DocumentMutation{
					Ops: []collections.FieldMutation{
						{Op: collections.FieldOpInc, Path: "tier1_counter", Value: collections.FieldInt64(1)},
					},
				}
				for i := 0; i < ops; i++ {
					if i > 0 && shouldStop() {
						break
					}
					ordinal := benchmarkDocumentOrdinal(i, 41, cfg.Documents)
					id := nativeWireMongoPrimaryID(cfg.DocumentShape, ordinal)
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
				mut := collections.DocumentMutation{
					Ops: []collections.FieldMutation{
						{Op: collections.FieldOpInc, Path: "tier1_seq", Value: collections.FieldInt64(1)},
					},
				}
				for i := 0; i < ops; i++ {
					if i > 0 && shouldStop() {
						break
					}
					ordinal := benchmarkDocumentOrdinal(i, 43, cfg.Documents)
					var pred collections.FieldPredicate
					if cfg.DocumentShape != documentShapeYCSB && cfg.SecondaryIndexes >= 1 {
						pred = collections.FieldPredicate{Field: "email", Op: collections.FilterOpEq, Value: collections.FieldString(benchmarkEmail(ordinal))}
					} else {
						pred = collections.FieldPredicate{Field: "_id", Op: collections.FilterOpEq, Value: collections.FieldString(benchmarkIDForShape(cfg.DocumentShape, ordinal))}
					}
					req := collections.FindAndModifyRequest{
						Filter: collections.DocumentFilter{
							Predicates: []collections.FieldPredicate{pred},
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
					if !res.Found || len(res.Document) == 0 {
						return fmt.Errorf("nativewire %s missing or empty doc ordinal=%d", tier1PhaseFindAndModify, ordinal)
					}
				}
				return nil
			})

		case tier1PhaseCountFiltered:
			phase, err = measureTreeDBProfiledPhaseWithBudget(target, profiler, cfg, tier1PhaseCountFiltered, ops, func(sample func(time.Duration), shouldStop func() bool) error {
				for i := 0; i < ops; i++ {
					if i > 0 && shouldStop() {
						break
					}
					age := int64(18 + (i % 60))
					filter := collections.DocumentFilter{
						Predicates: []collections.FieldPredicate{{Field: "age", Op: collections.FilterOpEq, Value: collections.FieldInt64(age)}},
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
			phase, err = measureTreeDBProfiledPhaseWithBudget(target, profiler, cfg, tier1PhaseEstimatedCount, ops, func(sample func(time.Duration), shouldStop func() bool) error {
				for i := 0; i < ops; i++ {
					if i > 0 && shouldStop() {
						break
					}
					begin := time.Now()
					cnt, err := client.EstimatedDocumentCount(ctx, ref)
					sample(time.Since(begin))
					if err != nil {
						return err
					}
					if cnt != int64(cfg.Documents) {
						return fmt.Errorf("nativewire %s=%d want %d", tier1PhaseEstimatedCount, cnt, cfg.Documents)
					}
				}
				return nil
			})

		case tier1PhaseDistinctIndexed:
			phase, err = measureTreeDBProfiledPhaseWithBudget(target, profiler, cfg, tier1PhaseDistinctIndexed, ops, func(sample func(time.Duration), shouldStop func() bool) error {
				filter := collections.DocumentFilter{
					Predicates: []collections.FieldPredicate{
						{Field: "age", Op: collections.FilterOpGte, Value: collections.FieldInt64(25)},
						{Field: "age", Op: collections.FilterOpLte, Value: collections.FieldInt64(35)},
					},
				}
				for i := 0; i < ops; i++ {
					if i > 0 && shouldStop() {
						break
					}
					begin := time.Now()
					res, err := client.Distinct(ctx, ref, "age", filter, collections.DistinctOptions{})
					sample(time.Since(begin))
					if err != nil {
						return err
					}
					if len(res.Values) == 0 && cfg.Documents > 0 {
						return fmt.Errorf("nativewire %s returned 0 values", tier1PhaseDistinctIndexed)
					}
				}
				return nil
			})

		case tier1PhaseUpdateManyIndexed:
			phase, err = measureTreeDBProfiledPhaseWithBudget(target, profiler, cfg, tier1PhaseUpdateManyIndexed, ops, func(sample func(time.Duration), shouldStop func() bool) error {
				for i := 0; i < ops; i++ {
					if i > 0 && shouldStop() {
						break
					}
					age := int64(18 + (i % 60))
					filter := collections.DocumentFilter{
						Predicates: []collections.FieldPredicate{{Field: "age", Op: collections.FilterOpEq, Value: collections.FieldInt64(age)}},
					}
					mut := collections.DocumentMutation{
						Ops: []collections.FieldMutation{
							{Op: collections.FieldOpSet, Path: "tier1_batch_tag", Value: collections.FieldInt64(int64(i))},
						},
					}
					begin := time.Now()
					res, err := client.MutateByFilter(ctx, ref, filter, mut, collections.MutateByFilterOptions{Multi: true})
					sample(time.Since(begin))
					if err != nil {
						return err
					}
					if res.MatchedCount < 0 {
						return fmt.Errorf("nativewire %s matched=%d", tier1PhaseUpdateManyIndexed, res.MatchedCount)
					}
				}
				return nil
			})

		case tier1PhaseDropRecreate:
			scratchName := cfg.Database + ".tier1_drop_scratch"
			_, _ = client.DropCollection(ctx, scratchName)
			seedIDs := make([][]byte, 16)
			seedDocs := make([][]byte, 16)
			for j := 0; j < 16; j++ {
				idStr := fmt.Sprintf("%d", j)
				seedIDs[j] = []byte(idStr)
				rawJSON := fmt.Sprintf(`{"_id":%q,"v":"drop-test"}`, idStr)
				var encErr error
				seedDocs[j], encErr = encodeNativeWireScratchDoc(cfg.TreeDBDocumentFormat, rawJSON)
				if encErr != nil {
					return nil, encErr
				}
			}
			meta := collections.CollectionMeta{
				Name:    scratchName,
				Options: treeDBBenchmarkCollectionOptions(cfg),
			}
			catalogVersion, verErr := client.CurrentCatalogVersion(ctx)
			if verErr != nil {
				return nil, verErr
			}
			phase, err = measureTreeDBProfiledPhaseWithBudget(target, profiler, cfg, tier1PhaseDropRecreate, ops, func(sample func(time.Duration), shouldStop func() bool) error {
				for i := 0; i < ops; i++ {
					if i > 0 && shouldStop() {
						break
					}
					begin := time.Now()
					createCtx := nativewire.WithExpectedCatalogVersion(ctx, catalogVersion)
					if _, err := client.CreateCollection(createCtx, meta); err != nil {
						return err
					}
					catalogVersion++
					insertCtx := nativewire.WithExpectedCatalogVersion(ctx, catalogVersion)
					if err := client.InsertBatchNoResult(insertCtx, scratchName, cfg.TreeDBDocumentFormat, seedIDs, seedDocs, nativewire.AckVisible); err != nil {
						return err
					}
					dropped, err := client.DropCollection(ctx, scratchName)
					if err != nil {
						return err
					}
					if dropped {
						catalogVersion++
					}
					sample(time.Since(begin))
				}
				_, _ = client.DropCollection(ctx, scratchName)
				return nil
			})

		case tier1PhaseOpCompressed:
			compPool, err := openNativeWireClientPool(ctx, cfg, target, 1, nativewire.CompressionZstd)
			if err != nil {
				return nil, fmt.Errorf("nativewire %s open compressed client: %w", tier1PhaseOpCompressed, err)
			}
			compClient := compPool.clients[0]
			phase, err = measureTreeDBProfiledPhaseWithBudget(target, profiler, cfg, tier1PhaseOpCompressed, ops, func(sample func(time.Duration), shouldStop func() bool) error {
				idBuf := make([][]byte, 1)
				for i := 0; i < ops; i++ {
					if i > 0 && shouldStop() {
						break
					}
					ordinal := benchmarkDocumentOrdinal(i, 47, cfg.Documents)
					idBuf[0] = nativeWireMongoPrimaryID(cfg.DocumentShape, ordinal)
					begin := time.Now()
					docs, present, err := compClient.GetMany(ctx, collName, idBuf)
					sample(time.Since(begin))
					if err != nil {
						return err
					}
					if len(present) != 1 || !present[0] || len(docs) != 1 || len(docs[0]) == 0 {
						return fmt.Errorf("nativewire %s missing or empty doc ordinal=%d", tier1PhaseOpCompressed, ordinal)
					}
				}
				return nil
			})
			compPool.Close()

		case tier1PhaseUpdateExtended:
			phase, err = measureTreeDBProfiledPhaseWithBudget(target, profiler, cfg, tier1PhaseUpdateExtended, ops, func(sample func(time.Duration), shouldStop func() bool) error {
				for i := 0; i < ops; i++ {
					if i > 0 && shouldStop() {
						break
					}
					ordinal := benchmarkDocumentOrdinal(i, 53, cfg.Documents)
					id := nativeWireMongoPrimaryID(cfg.DocumentShape, ordinal)
					mut := collections.DocumentMutation{
						Ops: []collections.FieldMutation{
							{Op: collections.FieldOpMin, Path: "tier1_min", Value: collections.FieldInt64(int64(1000 - (i % 500)))},
							{Op: collections.FieldOpMax, Path: "tier1_max", Value: collections.FieldInt64(int64(i % 500))},
							{Op: collections.FieldOpCurrentDate, Path: "tier1_ts"},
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
			queueName := cfg.Database + ".tier1_queue_scratch"
			_, _ = client.DropCollection(ctx, queueName)
			if _, err := client.CreateCollection(ctx, collections.CollectionMeta{
				Name:    queueName,
				Options: treeDBBenchmarkCollectionOptions(cfg),
				Indexes: []collections.IndexDefinition{
					{Name: "priority_1", Field: "priority", ValueType: collections.IndexValueBSONOrderedV2},
				},
			}); err != nil {
				return nil, err
			}
			qIDs := make([][]byte, ops)
			qDocs := make([][]byte, ops)
			for j := 0; j < ops; j++ {
				idStr := fmt.Sprintf("job-%06d", j)
				qIDs[j] = []byte(idStr)
				rawJSON := fmt.Sprintf(`{"_id":%q,"priority":%d}`, idStr, ops-j)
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
			phase, err = measureTreeDBProfiledPhaseWithBudget(target, profiler, cfg, tier1PhaseFindAndModifyRemoveSrt, ops, func(sample func(time.Duration), shouldStop func() bool) error {
				for i := 0; i < ops; i++ {
					if i > 0 && shouldStop() {
						break
					}
					begin := time.Now()
					res, err := client.FindAndModify(ctx, qRef, collections.FindAndModifyRequest{
						Sort:             &collections.FindAndModifySort{Field: "priority", Descending: false},
						Remove:           true,
						MaxScanDocuments: ops,
					})
					sample(time.Since(begin))
					if err != nil {
						return err
					}
					if !res.Found || len(res.Document) == 0 {
						return fmt.Errorf("nativewire %s queue unexpectedly empty at op %d", tier1PhaseFindAndModifyRemoveSrt, i)
					}
				}
				return nil
			})
			_, _ = client.DropCollection(ctx, queueName)

		case tier1PhaseRetryableWrites:
			var sid [16]byte
			binary.LittleEndian.PutUint64(sid[0:8], 0x5452454544425257)
			binary.LittleEndian.PutUint64(sid[8:16], uint64(time.Now().UnixNano()))
			mut := collections.DocumentMutation{
				Ops: []collections.FieldMutation{
					{Op: collections.FieldOpInc, Path: "tier1_retry_counter", Value: collections.FieldInt64(1)},
				},
			}
			phase, err = measureTreeDBProfiledPhaseWithBudget(target, profiler, cfg, tier1PhaseRetryableWrites, ops, func(sample func(time.Duration), shouldStop func() bool) error {
				var txnNumber int64
				for i := 0; i < ops; i++ {
					if i > 0 && shouldStop() {
						break
					}
					pairIdx := i / 2
					if i%2 == 0 {
						txnNumber = int64(pairIdx + 1)
					}
					ordinal := benchmarkDocumentOrdinal(pairIdx, 59, cfg.Documents)
					id := nativeWireMongoPrimaryID(cfg.DocumentShape, ordinal)
					rctx := nativewire.WithRetryWriteKey(ctx, sid, txnNumber, 0)
					begin := time.Now()
					res, err := client.MutateDocument(rctx, ref, id, mut, collections.MutateOptions{})
					sample(time.Since(begin))
					if err != nil {
						return err
					}
					if res.MatchedCount != 1 {
						return fmt.Errorf("nativewire %s matched=%d want 1", tier1PhaseRetryableWrites, res.MatchedCount)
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
		MaxScanDocuments: max(1, cfg.Documents, cfg.Tier1Ops, cfg.Tier2Ops, 2000),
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
