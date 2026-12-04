package main

import (
	"context"
	"fmt"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
)

const (
	tier1PhaseUpdateInc              = "tier1_update_inc"
	tier1PhaseFindAndModify          = "tier1_find_and_modify"
	tier1PhaseCountFiltered          = "tier1_count_filtered"
	tier1PhaseEstimatedCount         = "tier1_estimated_count"
	tier1PhaseDistinctIndexed        = "tier1_distinct_indexed"
	tier1PhaseUpdateManyIndexed      = "tier1_update_many_indexed"
	tier1PhaseDropRecreate           = "tier1_drop_recreate"
	tier1PhaseOpCompressed           = "tier1_op_compressed"
	tier1PhaseUpdateExtended         = "tier1_update_extended"
	tier1PhaseFindAndModifyRemoveSrt = "tier1_find_and_modify_remove_sort"
	tier1PhaseRetryableWrites        = "tier1_retryable_writes"
)

var tier1BaselinePhases = []string{
	tier1PhaseUpdateInc,
	tier1PhaseFindAndModify,
	tier1PhaseCountFiltered,
	tier1PhaseEstimatedCount,
	tier1PhaseDistinctIndexed,
	tier1PhaseUpdateManyIndexed,
}

var tier1AllPhases = []string{
	tier1PhaseUpdateInc,
	tier1PhaseFindAndModify,
	tier1PhaseCountFiltered,
	tier1PhaseEstimatedCount,
	tier1PhaseDistinctIndexed,
	tier1PhaseUpdateManyIndexed,
	tier1PhaseDropRecreate,
	tier1PhaseOpCompressed,
	tier1PhaseUpdateExtended,
	tier1PhaseFindAndModifyRemoveSrt,
	tier1PhaseRetryableWrites,
}

func parseTier1Phases(raw string) ([]string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, nil
	}
	allowed := make(map[string]struct{}, len(tier1AllPhases))
	for _, p := range tier1AllPhases {
		allowed[p] = struct{}{}
	}
	seen := make(map[string]struct{}, len(tier1AllPhases))
	out := make([]string, 0, len(tier1BaselinePhases))
	appendUnique := func(name string) {
		if _, ok := seen[name]; ok {
			return
		}
		seen[name] = struct{}{}
		out = append(out, name)
	}
	for _, part := range strings.Split(trimmed, ",") {
		name := strings.ToLower(strings.TrimSpace(part))
		if name == "" {
			continue
		}
		switch name {
		case "baseline":
			for _, p := range tier1BaselinePhases {
				appendUnique(p)
			}
		case "all":
			for _, p := range tier1AllPhases {
				appendUnique(p)
			}
		default:
			if _, ok := allowed[name]; !ok {
				return nil, fmt.Errorf("unsupported -tier1-phases entry %q", name)
			}
			appendUnique(name)
		}
	}
	return out, nil
}

func runTier1BenchmarkPhases(ctx context.Context, cfg config, target *benchTarget, profiler *profileRecorder, db *mongo.Database, coll *mongo.Collection) ([]phaseResult, error) {
	if len(cfg.Tier1Phases) == 0 {
		return nil, nil
	}
	ops := cfg.Tier1Ops
	if ops <= 0 {
		ops = 2000
	}
	results := make([]phaseResult, 0, len(cfg.Tier1Phases))
	for _, phaseName := range cfg.Tier1Phases {
		var (
			phase phaseResult
			err   error
		)
		switch phaseName {
		case tier1PhaseUpdateInc:
			phase, err = runTier1UpdateIncPhase(ctx, cfg, target, profiler, coll, ops)
		case tier1PhaseFindAndModify:
			phase, err = runTier1FindAndModifyPhase(ctx, cfg, target, profiler, coll, ops)
		case tier1PhaseCountFiltered:
			phase, err = runTier1CountFilteredPhase(ctx, cfg, target, profiler, coll, min(ops, 200))
		case tier1PhaseEstimatedCount:
			phase, err = runTier1EstimatedCountPhase(ctx, cfg, target, profiler, coll, min(ops, 500))
		case tier1PhaseDistinctIndexed:
			phase, err = runTier1DistinctIndexedPhase(ctx, cfg, target, profiler, coll, min(ops, 200))
		case tier1PhaseUpdateManyIndexed:
			phase, err = runTier1UpdateManyIndexedPhase(ctx, cfg, target, profiler, coll, min(ops, 200))
		case tier1PhaseDropRecreate:
			phase, err = runTier1DropRecreatePhase(ctx, cfg, target, profiler, db, min(ops, 100))
		case tier1PhaseOpCompressed:
			phase, err = runTier1OpCompressedPhase(ctx, cfg, target, profiler, db, ops)
		case tier1PhaseUpdateExtended:
			phase, err = runTier1UpdateExtendedPhase(ctx, cfg, target, profiler, coll, ops)
		case tier1PhaseFindAndModifyRemoveSrt:
			phase, err = runTier1FindAndModifyRemoveSortPhase(ctx, cfg, target, profiler, db, min(ops, 500))
		case tier1PhaseRetryableWrites:
			phase, err = runTier1RetryableWritesPhase(ctx, cfg, target, profiler, db, min(ops, 1000))
		default:
			return nil, fmt.Errorf("unknown Tier 1 phase %q", phaseName)
		}
		if err != nil {
			if phaseName == tier1PhaseRetryableWrites && cfg.Target == "mongo" && strings.Contains(err.Error(), "Transaction numbers are only allowed on a replica set") {
				// Standalone mongod without a replica set does not support retryable txnNumber writes;
				// skip on standalone MongoDB while preserving TreeDB Mongo & TreeDB Native measurements.
				continue
			}
			return nil, fmt.Errorf("tier1 phase %s: %w", phaseName, err)
		}
		if phase.Name != "" {
			results = append(results, phase)
		}
	}
	return results, nil
}

func runTier1UpdateIncPhase(ctx context.Context, cfg config, target *benchTarget, profiler *profileRecorder, coll *mongo.Collection, ops int) (phaseResult, error) {
	return measureTreeDBProfiledPhaseWithBudget(target, profiler, cfg, tier1PhaseUpdateInc, ops, func(sample func(time.Duration), shouldStop func() bool) error {
		update := bson.D{{Key: "$inc", Value: bson.D{{Key: "tier1_counter", Value: int64(1)}}}}
		for i := 0; i < ops; i++ {
			if i > 0 && shouldStop() {
				break
			}
			ordinal := benchmarkDocumentOrdinal(i, 41, cfg.Documents)
			filter := bson.D{{Key: "_id", Value: benchmarkIDForShape(cfg.DocumentShape, ordinal)}}
			begin := time.Now()
			res, err := coll.UpdateOne(ctx, filter, update)
			sample(time.Since(begin))
			if err != nil {
				return err
			}
			if res.MatchedCount != 1 {
				return fmt.Errorf("tier1_update_inc matched=%d want 1", res.MatchedCount)
			}
		}
		return nil
	})
}

func runTier1FindAndModifyPhase(ctx context.Context, cfg config, target *benchTarget, profiler *profileRecorder, coll *mongo.Collection, ops int) (phaseResult, error) {
	return measureTreeDBProfiledPhaseWithBudget(target, profiler, cfg, tier1PhaseFindAndModify, ops, func(sample func(time.Duration), shouldStop func() bool) error {
		update := bson.D{{Key: "$inc", Value: bson.D{{Key: "tier1_seq", Value: int64(1)}}}}
		opts := options.FindOneAndUpdate().SetReturnDocument(options.After)
		for i := 0; i < ops; i++ {
			if i > 0 && shouldStop() {
				break
			}
			ordinal := benchmarkDocumentOrdinal(i, 43, cfg.Documents)
			filter := bson.D{{Key: "_id", Value: benchmarkIDForShape(cfg.DocumentShape, ordinal)}}
			begin := time.Now()
			raw, err := coll.FindOneAndUpdate(ctx, filter, update, opts).Raw()
			sample(time.Since(begin))
			if err != nil {
				return err
			}
			if len(raw) == 0 {
				return fmt.Errorf("tier1_find_and_modify returned empty document")
			}
		}
		return nil
	})
}

// withoutDeadline strips the parent's deadline so MongoDB Go driver v2 does not
// inject maxTimeMS on read commands, while still propagating parent cancellation.
func withoutDeadline(parent context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.WithoutCancel(parent))
	stop := context.AfterFunc(parent, cancel)
	return ctx, func() {
		stop()
		cancel()
	}
}

func runTier1CountFilteredPhase(ctx context.Context, cfg config, target *benchTarget, profiler *profileRecorder, coll *mongo.Collection, ops int) (phaseResult, error) {
	readCtx, cancel := withoutDeadline(ctx)
	defer cancel()
	return measureTreeDBProfiledPhaseWithBudget(target, profiler, cfg, tier1PhaseCountFiltered, ops, func(sample func(time.Duration), shouldStop func() bool) error {
		for i := 0; i < ops; i++ {
			if i > 0 && shouldStop() {
				break
			}
			age := int32(18 + (i % 60))
			filter := bson.D{{Key: "age", Value: age}}
			begin := time.Now()
			n, err := coll.CountDocuments(readCtx, filter)
			sample(time.Since(begin))
			if err != nil {
				return err
			}
			if n < 0 {
				return fmt.Errorf("tier1_count_filtered negative count=%d", n)
			}
		}
		return nil
	})
}

func runTier1EstimatedCountPhase(ctx context.Context, cfg config, target *benchTarget, profiler *profileRecorder, coll *mongo.Collection, ops int) (phaseResult, error) {
	readCtx, cancel := withoutDeadline(ctx)
	defer cancel()
	return measureTreeDBProfiledPhaseWithBudget(target, profiler, cfg, tier1PhaseEstimatedCount, ops, func(sample func(time.Duration), shouldStop func() bool) error {
		for i := 0; i < ops; i++ {
			if i > 0 && shouldStop() {
				break
			}
			begin := time.Now()
			n, err := coll.EstimatedDocumentCount(readCtx)
			sample(time.Since(begin))
			if err != nil {
				return err
			}
			if n != int64(cfg.Documents) {
				return fmt.Errorf("tier1_estimated_count=%d want %d", n, cfg.Documents)
			}
		}
		return nil
	})
}

func runTier1DistinctIndexedPhase(ctx context.Context, cfg config, target *benchTarget, profiler *profileRecorder, coll *mongo.Collection, ops int) (phaseResult, error) {
	readCtx, cancel := withoutDeadline(ctx)
	defer cancel()
	return measureTreeDBProfiledPhaseWithBudget(target, profiler, cfg, tier1PhaseDistinctIndexed, ops, func(sample func(time.Duration), shouldStop func() bool) error {
		filter := bson.D{{Key: "age", Value: bson.D{{Key: "$gte", Value: int32(25)}, {Key: "$lte", Value: int32(35)}}}}
		for i := 0; i < ops; i++ {
			if i > 0 && shouldStop() {
				break
			}
			begin := time.Now()
			res := coll.Distinct(readCtx, "age", filter)
			if err := res.Err(); err != nil {
				return err
			}
			var vals []any
			err := res.Decode(&vals)
			sample(time.Since(begin))
			if err != nil {
				return err
			}
			if len(vals) == 0 && cfg.Documents > 0 {
				return fmt.Errorf("tier1_distinct_indexed returned 0 values")
			}
		}
		return nil
	})
}

func runTier1UpdateManyIndexedPhase(ctx context.Context, cfg config, target *benchTarget, profiler *profileRecorder, coll *mongo.Collection, ops int) (phaseResult, error) {
	return measureTreeDBProfiledPhaseWithBudget(target, profiler, cfg, tier1PhaseUpdateManyIndexed, ops, func(sample func(time.Duration), shouldStop func() bool) error {
		for i := 0; i < ops; i++ {
			if i > 0 && shouldStop() {
				break
			}
			age := int32(18 + (i % 60))
			filter := bson.D{{Key: "age", Value: age}}
			update := bson.D{{Key: "$set", Value: bson.D{{Key: "tier1_batch_tag", Value: int32(i)}}}}
			begin := time.Now()
			res, err := coll.UpdateMany(ctx, filter, update)
			sample(time.Since(begin))
			if err != nil {
				return err
			}
			if res.MatchedCount < 0 {
				return fmt.Errorf("tier1_update_many_indexed matched=%d", res.MatchedCount)
			}
		}
		return nil
	})
}

func runTier1DropRecreatePhase(ctx context.Context, cfg config, target *benchTarget, profiler *profileRecorder, db *mongo.Database, ops int) (phaseResult, error) {
	scratch := db.Collection(cfg.Collection + "_tier1_drop")
	docs := make([]any, 0, 16)
	for j := 0; j < 16; j++ {
		docs = append(docs, bson.D{{Key: "_id", Value: int32(j)}, {Key: "v", Value: "drop-test"}})
	}
	return measureTreeDBProfiledPhaseWithBudget(target, profiler, cfg, tier1PhaseDropRecreate, ops, func(sample func(time.Duration), shouldStop func() bool) error {
		for i := 0; i < ops; i++ {
			if i > 0 && shouldStop() {
				break
			}
			begin := time.Now()
			if _, err := scratch.InsertMany(ctx, docs); err != nil {
				return err
			}
			if err := scratch.Drop(ctx); err != nil {
				return err
			}
			sample(time.Since(begin))
		}
		return nil
	})
}

func runTier1OpCompressedPhase(ctx context.Context, cfg config, target *benchTarget, profiler *profileRecorder, db *mongo.Database, ops int) (phaseResult, error) {
	uri := cfg.MongoURI
	if target != nil && target.mongoAddr != "" {
		uri = "mongodb://" + target.mongoAddr + "/?directConnection=true"
	}
	clientOpts := options.Client().ApplyURI(uri).SetCompressors([]string{"zstd"})
	compClient, err := mongo.Connect(clientOpts)
	if err != nil {
		return phaseResult{}, err
	}
	defer func() {
		_ = compClient.Disconnect(context.Background())
	}()
	compColl := compClient.Database(db.Name()).Collection(cfg.Collection)
	return measureTreeDBProfiledPhaseWithBudget(target, profiler, cfg, tier1PhaseOpCompressed, ops, func(sample func(time.Duration), shouldStop func() bool) error {
		for i := 0; i < ops; i++ {
			if i > 0 && shouldStop() {
				break
			}
			ordinal := benchmarkDocumentOrdinal(i, 47, cfg.Documents)
			filter := bson.D{{Key: "_id", Value: benchmarkIDForShape(cfg.DocumentShape, ordinal)}}
			begin := time.Now()
			raw, err := compColl.FindOne(ctx, filter).Raw()
			sample(time.Since(begin))
			if err != nil {
				return err
			}
			if len(raw) == 0 {
				return fmt.Errorf("tier1_op_compressed empty find result")
			}
		}
		return nil
	})
}

func runTier1UpdateExtendedPhase(ctx context.Context, cfg config, target *benchTarget, profiler *profileRecorder, coll *mongo.Collection, ops int) (phaseResult, error) {
	return measureTreeDBProfiledPhaseWithBudget(target, profiler, cfg, tier1PhaseUpdateExtended, ops, func(sample func(time.Duration), shouldStop func() bool) error {
		for i := 0; i < ops; i++ {
			if i > 0 && shouldStop() {
				break
			}
			ordinal := benchmarkDocumentOrdinal(i, 53, cfg.Documents)
			filter := bson.D{{Key: "_id", Value: benchmarkIDForShape(cfg.DocumentShape, ordinal)}}
			update := bson.D{
				{Key: "$min", Value: bson.D{{Key: "tier1_min", Value: int64(1000 - (i % 500))}}},
				{Key: "$max", Value: bson.D{{Key: "tier1_max", Value: int64(i % 500)}}},
				{Key: "$currentDate", Value: bson.D{{Key: "tier1_ts", Value: true}}},
			}
			begin := time.Now()
			res, err := coll.UpdateOne(ctx, filter, update)
			sample(time.Since(begin))
			if err != nil {
				return err
			}
			if res.MatchedCount != 1 {
				return fmt.Errorf("tier1_update_extended matched=%d want 1", res.MatchedCount)
			}
		}
		return nil
	})
}

func runTier1FindAndModifyRemoveSortPhase(ctx context.Context, cfg config, target *benchTarget, profiler *profileRecorder, db *mongo.Database, ops int) (phaseResult, error) {
	queue := db.Collection(cfg.Collection + "_tier1_queue")
	_ = queue.Drop(ctx)
	seed := make([]any, 0, ops)
	for i := 0; i < ops; i++ {
		seed = append(seed, bson.D{{Key: "_id", Value: int32(i)}, {Key: "priority", Value: int32(ops - i)}})
	}
	if _, err := queue.InsertMany(ctx, seed); err != nil {
		return phaseResult{}, err
	}
	opts := options.FindOneAndDelete().SetSort(bson.D{{Key: "priority", Value: int32(1)}})
	return measureTreeDBProfiledPhaseWithBudget(target, profiler, cfg, tier1PhaseFindAndModifyRemoveSrt, ops, func(sample func(time.Duration), shouldStop func() bool) error {
		for i := 0; i < ops; i++ {
			if i > 0 && shouldStop() {
				break
			}
			begin := time.Now()
			raw, err := queue.FindOneAndDelete(ctx, bson.D{}, opts).Raw()
			sample(time.Since(begin))
			if err != nil {
				return err
			}
			if len(raw) == 0 {
				return fmt.Errorf("tier1_find_and_modify_remove_sort empty result")
			}
		}
		return nil
	})
}

func runTier1RetryableWritesPhase(ctx context.Context, cfg config, target *benchTarget, profiler *profileRecorder, db *mongo.Database, ops int) (phaseResult, error) {
	uri := cfg.MongoURI
	if target != nil && target.mongoAddr != "" {
		uri = "mongodb://" + target.mongoAddr + "/?directConnection=true"
	}
	clientOpts := options.Client().ApplyURI(uri).SetRetryWrites(true)
	retryClient, err := mongo.Connect(clientOpts)
	if err != nil {
		return phaseResult{}, err
	}
	defer func() {
		_ = retryClient.Disconnect(context.Background())
	}()
	retryDB := retryClient.Database(db.Name())
	// Use explicit session + txnNumber via RunCommand so standalone TreeDB
	// targets exercise retryCache.Reserve (initial write + controlled replay)
	// even though the Go driver suppresses implicit retryWrites on standalone
	// topologies.
	sess, err := retryClient.StartSession()
	if err != nil {
		return phaseResult{}, err
	}
	defer sess.EndSession(context.Background())

	wcDoc := mongoWriteConcernCommandDoc(cfg)
	expectedIncrements := make(map[int]int64)
	res, err := measureTreeDBProfiledPhaseWithBudget(target, profiler, cfg, tier1PhaseRetryableWrites, ops, func(sample func(time.Duration), shouldStop func() bool) error {
		return mongo.WithSession(ctx, sess, func(sctx context.Context) error {
			var txnNumber int64
			for i := 0; i < ops; i++ {
				if i > 0 && shouldStop() {
					break
				}
				// Even iterations execute a fresh retryable write; odd iterations
				// replay the immediately preceding (lsid, txnNumber) to exercise
				// both reservation/caching and idempotent replay paths.
				pairIdx := i / 2
				isFresh := i%2 == 0
				if isFresh {
					txnNumber = int64(pairIdx + 1)
				}
				ordinal := benchmarkDocumentOrdinal(pairIdx, 59, cfg.Documents)
				cmd := bson.D{
					{Key: "update", Value: cfg.Collection},
					{Key: "updates", Value: bson.A{bson.D{
						{Key: "q", Value: bson.D{{Key: "_id", Value: benchmarkIDForShape(cfg.DocumentShape, ordinal)}}},
						{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "tier1_retry_counter", Value: int64(1)}}}}},
					}}},
					{Key: "txnNumber", Value: txnNumber},
				}
				if len(wcDoc) > 0 {
					cmd = append(cmd, bson.E{Key: "writeConcern", Value: wcDoc})
				}
				begin := time.Now()
				var resp bson.M
				err := retryDB.RunCommand(sctx, cmd).Decode(&resp)
				sample(time.Since(begin))
				if err != nil {
					return err
				}
				if n, ok := resp["n"].(int32); !ok || n != 1 {
					return fmt.Errorf("tier1_retryable_writes n=%v want 1", resp["n"])
				}
				if isFresh {
					expectedIncrements[ordinal]++
				}
			}
			return nil
		})
	})
	if err != nil {
		return phaseResult{}, err
	}
	// Verify outside timed RPCs that replays did not double-apply $inc.
	// Read from the primary so URIs with secondary readPreference cannot
	// observe lagging replicas and report false-positive counter mismatches.
	retryColl := retryDB.Collection(cfg.Collection, options.Collection().SetReadPreference(readpref.Primary()))
	checked := 0
	for ordinal, want := range expectedIncrements {
		if checked >= 16 {
			break
		}
		var doc bson.M
		if err := retryColl.FindOne(ctx, bson.D{{Key: "_id", Value: benchmarkIDForShape(cfg.DocumentShape, ordinal)}}).Decode(&doc); err != nil {
			return phaseResult{}, fmt.Errorf("tier1_retryable_writes verify doc %d: %w", ordinal, err)
		}
		var got int64
		switch v := doc["tier1_retry_counter"].(type) {
		case int64:
			got = v
		case int32:
			got = int64(v)
		default:
			return phaseResult{}, fmt.Errorf("tier1_retryable_writes doc %d counter type %T", ordinal, doc["tier1_retry_counter"])
		}
		if got != want {
			return phaseResult{}, fmt.Errorf("tier1_retryable_writes doc %d counter=%d want %d (replay double-applied)", ordinal, got, want)
		}
		checked++
	}
	return res, nil
}
