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
	waveDPhaseTxnTransfer     = "wave_d_txn_transfer"
	waveDPhaseRetryableReplay = "wave_d_retryable_replay"
	waveDPhaseChangeStreamE2E = "wave_d_change_stream_e2e"
)

var waveDAllPhases = []string{
	waveDPhaseTxnTransfer,
	waveDPhaseRetryableReplay,
	waveDPhaseChangeStreamE2E,
}

func isStandaloneMongoReplicaSetError(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "Transaction numbers are only allowed on a replica set") ||
		strings.Contains(msg, "only supported on replica sets") ||
		strings.Contains(msg, "The $changeStream stage is only supported on replica sets")
}

func runWaveDBenchmarkPhases(ctx context.Context, cfg config, target *benchTarget, profiler *profileRecorder, db *mongo.Database) ([]phaseResult, error) {
	if !cfg.WaveDPhases {
		return nil, nil
	}
	ops := cfg.WaveDOps
	if ops <= 0 {
		ops = 500
	}
	results := make([]phaseResult, 0, len(waveDAllPhases))
	for _, phaseName := range waveDAllPhases {
		var (
			phase phaseResult
			err   error
		)
		switch phaseName {
		case waveDPhaseTxnTransfer:
			phase, err = runWaveDTxnTransferPhase(ctx, cfg, target, profiler, db, ops)
		case waveDPhaseRetryableReplay:
			phase, err = runWaveDRetryableReplayPhase(ctx, cfg, target, profiler, db, ops)
		case waveDPhaseChangeStreamE2E:
			phase, err = runWaveDChangeStreamE2EPhase(ctx, cfg, target, profiler, db, ops)
		default:
			return nil, fmt.Errorf("unknown Wave D phase %q", phaseName)
		}
		if err != nil {
			if cfg.Target == "mongo" && isStandaloneMongoReplicaSetError(err) {
				// Standalone mongod without a replica set does not support transactions,
				// retryable txnNumber writes, or $changeStream; skip cleanly while
				// preserving replica-set MongoDB and TreeDB Mongo Gateway measurements.
				continue
			}
			return nil, fmt.Errorf("%s: %w", phaseName, err)
		}
		results = append(results, phase)
	}
	return results, nil
}

func connectWaveDClient(cfg config, target *benchTarget) (*mongo.Client, error) {
	uri := cfg.MongoURI
	if target != nil && target.mongoAddr != "" {
		uri = "mongodb://" + target.mongoAddr + "/?directConnection=true"
	}
	clientOpts := options.Client().ApplyURI(uri).SetRetryWrites(true)
	return mongo.Connect(clientOpts)
}

func extractBSONInt64(val any) (int64, bool) {
	switch v := val.(type) {
	case int64:
		return v, true
	case int32:
		return int64(v), true
	case int:
		return int64(v), true
	case float64:
		return int64(v), true
	default:
		return 0, false
	}
}

func runWaveDTxnTransferPhase(ctx context.Context, cfg config, target *benchTarget, profiler *profileRecorder, db *mongo.Database, ops int) (phaseResult, error) {
	const (
		numAccounts    = 64
		initialBalance = int64(1_000_000)
	)
	collName := cfg.Collection + "_wave_d_accounts"
	accountsColl := db.Collection(collName, options.Collection().SetReadPreference(readpref.Primary()))
	_ = accountsColl.Drop(ctx)

	seed := make([]any, 0, numAccounts)
	expectedBalances := make([]int64, numAccounts)
	for i := 0; i < numAccounts; i++ {
		seed = append(seed, bson.D{
			{Key: "_id", Value: int32(i)},
			{Key: "balance", Value: initialBalance},
		})
		expectedBalances[i] = initialBalance
	}
	if _, err := accountsColl.InsertMany(ctx, seed); err != nil {
		return phaseResult{}, fmt.Errorf("seed accounts: %w", err)
	}

	txnClient, err := connectWaveDClient(cfg, target)
	if err != nil {
		return phaseResult{}, err
	}
	defer func() {
		_ = txnClient.Disconnect(context.Background())
	}()

	txnDB := txnClient.Database(db.Name())
	adminDB := txnClient.Database("admin")
	sess, err := txnClient.StartSession()
	if err != nil {
		return phaseResult{}, err
	}
	defer sess.EndSession(context.Background())

	wcDoc := mongoWriteConcernCommandDoc(cfg)
	res, err := measureTreeDBProfiledPhaseWithBudget(target, profiler, cfg, waveDPhaseTxnTransfer, ops, func(sample func(time.Duration), shouldStop func() bool) error {
		return mongo.WithSession(ctx, sess, func(sctx context.Context) error {
			for i := 0; i < ops; i++ {
				if i > 0 && shouldStop() {
					break
				}
				fromIdx := i % numAccounts
				toIdx := (fromIdx + 1 + (i/numAccounts)%(numAccounts-1)) % numAccounts
				amount := int64(1 + (i % 10))
				txnNumber := int64(i + 1)

				debitCmd := bson.D{
					{Key: "update", Value: collName},
					{Key: "updates", Value: bson.A{bson.D{
						{Key: "q", Value: bson.D{{Key: "_id", Value: int32(fromIdx)}}},
						{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "balance", Value: -amount}}}}},
					}}},
					{Key: "txnNumber", Value: txnNumber},
					{Key: "startTransaction", Value: true},
					{Key: "autocommit", Value: false},
				}
				creditCmd := bson.D{
					{Key: "update", Value: collName},
					{Key: "updates", Value: bson.A{bson.D{
						{Key: "q", Value: bson.D{{Key: "_id", Value: int32(toIdx)}}},
						{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "balance", Value: amount}}}}},
					}}},
					{Key: "txnNumber", Value: txnNumber},
					{Key: "autocommit", Value: false},
				}
				commitCmd := bson.D{
					{Key: "commitTransaction", Value: int32(1)},
					{Key: "txnNumber", Value: txnNumber},
					{Key: "autocommit", Value: false},
				}
				if len(wcDoc) > 0 {
					commitCmd = append(commitCmd, bson.E{Key: "writeConcern", Value: wcDoc})
				}

				begin := time.Now()
				var debitResp bson.M
				if err := txnDB.RunCommand(sctx, debitCmd).Decode(&debitResp); err != nil {
					sample(time.Since(begin))
					return fmt.Errorf("txn %d debit: %w", txnNumber, err)
				}
				if n, ok := extractBSONInt64(debitResp["n"]); !ok || n != 1 {
					sample(time.Since(begin))
					return fmt.Errorf("txn %d debit n=%v, want 1", txnNumber, debitResp["n"])
				}

				var creditResp bson.M
				if err := txnDB.RunCommand(sctx, creditCmd).Decode(&creditResp); err != nil {
					sample(time.Since(begin))
					return fmt.Errorf("txn %d credit: %w", txnNumber, err)
				}
				if n, ok := extractBSONInt64(creditResp["n"]); !ok || n != 1 {
					sample(time.Since(begin))
					return fmt.Errorf("txn %d credit n=%v, want 1", txnNumber, creditResp["n"])
				}

				var commitResp bson.M
				if err := adminDB.RunCommand(sctx, commitCmd).Decode(&commitResp); err != nil {
					sample(time.Since(begin))
					return fmt.Errorf("txn %d commit: %w", txnNumber, err)
				}
				sample(time.Since(begin))

				expectedBalances[fromIdx] -= amount
				expectedBalances[toIdx] += amount
			}
			return nil
		})
	})
	if err != nil {
		return phaseResult{}, err
	}

	// Verify exact conservation of total balance and per-account balances outside timed RPCs.
	var totalBalance int64
	expectedTotal := int64(numAccounts) * initialBalance
	for i := 0; i < numAccounts; i++ {
		var doc bson.M
		if err := accountsColl.FindOne(ctx, bson.D{{Key: "_id", Value: int32(i)}}).Decode(&doc); err != nil {
			return phaseResult{}, fmt.Errorf("verify account %d: %w", i, err)
		}
		bal, ok := extractBSONInt64(doc["balance"])
		if !ok {
			return phaseResult{}, fmt.Errorf("verify account %d: unexpected balance type %T", i, doc["balance"])
		}
		if bal != expectedBalances[i] {
			return phaseResult{}, fmt.Errorf("verify account %d: balance=%d, want %d", i, bal, expectedBalances[i])
		}
		totalBalance += bal
	}
	if totalBalance != expectedTotal {
		return phaseResult{}, fmt.Errorf("total balance conservation violated: got %d, want %d", totalBalance, expectedTotal)
	}
	return res, nil
}

func runWaveDRetryableReplayPhase(ctx context.Context, cfg config, target *benchTarget, profiler *profileRecorder, db *mongo.Database, ops int) (phaseResult, error) {
	const numDocs = 64
	collName := cfg.Collection + "_wave_d_retry"
	retryColl := db.Collection(collName, options.Collection().SetReadPreference(readpref.Primary()))
	_ = retryColl.Drop(ctx)

	seed := make([]any, 0, numDocs)
	for i := 0; i < numDocs; i++ {
		seed = append(seed, bson.D{
			{Key: "_id", Value: int32(i)},
			{Key: "counter", Value: int64(0)},
		})
	}
	if _, err := retryColl.InsertMany(ctx, seed); err != nil {
		return phaseResult{}, fmt.Errorf("seed retry docs: %w", err)
	}

	retryClient, err := connectWaveDClient(cfg, target)
	if err != nil {
		return phaseResult{}, err
	}
	defer func() {
		_ = retryClient.Disconnect(context.Background())
	}()

	retryDB := retryClient.Database(db.Name())
	sess, err := retryClient.StartSession()
	if err != nil {
		return phaseResult{}, err
	}
	defer sess.EndSession(context.Background())

	wcDoc := mongoWriteConcernCommandDoc(cfg)
	expectedCounts := make([]int64, numDocs)
	res, err := measureTreeDBProfiledPhaseWithBudget(target, profiler, cfg, waveDPhaseRetryableReplay, ops, func(sample func(time.Duration), shouldStop func() bool) error {
		return mongo.WithSession(ctx, sess, func(sctx context.Context) error {
			var txnNumber int64
			for i := 0; i < ops; i++ {
				if i > 0 && shouldStop() {
					break
				}
				pairIdx := i / 2
				isFresh := i%2 == 0
				if isFresh {
					txnNumber = int64(pairIdx + 1)
				}
				docID := pairIdx % numDocs
				cmd := bson.D{
					{Key: "update", Value: collName},
					{Key: "updates", Value: bson.A{bson.D{
						{Key: "q", Value: bson.D{{Key: "_id", Value: int32(docID)}}},
						{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "counter", Value: int64(1)}}}}},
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
					return fmt.Errorf("op %d (txnNumber=%d fresh=%t): %w", i, txnNumber, isFresh, err)
				}
				if n, ok := extractBSONInt64(resp["n"]); !ok || n != 1 {
					return fmt.Errorf("op %d (txnNumber=%d fresh=%t): n=%v, want 1", i, txnNumber, isFresh, resp["n"])
				}
				if isFresh {
					expectedCounts[docID]++
				}
			}
			return nil
		})
	})
	if err != nil {
		return phaseResult{}, err
	}

	// Verify single-application semantics outside timed RPCs.
	for i := 0; i < numDocs; i++ {
		var doc bson.M
		if err := retryColl.FindOne(ctx, bson.D{{Key: "_id", Value: int32(i)}}).Decode(&doc); err != nil {
			return phaseResult{}, fmt.Errorf("verify retry doc %d: %w", i, err)
		}
		got, ok := extractBSONInt64(doc["counter"])
		if !ok {
			return phaseResult{}, fmt.Errorf("verify retry doc %d: unexpected counter type %T", i, doc["counter"])
		}
		if got != expectedCounts[i] {
			return phaseResult{}, fmt.Errorf("verify retry doc %d: counter=%d, want %d (replay double-applied)", i, got, expectedCounts[i])
		}
	}
	return res, nil
}

func runWaveDChangeStreamE2EPhase(ctx context.Context, cfg config, target *benchTarget, profiler *profileRecorder, db *mongo.Database, ops int) (phaseResult, error) {
	collName := cfg.Collection + "_wave_d_cs"
	csColl := db.Collection(collName)
	_ = csColl.Drop(ctx)

	aggCmd := bson.D{
		{Key: "aggregate", Value: collName},
		{Key: "pipeline", Value: bson.A{
			bson.D{{Key: "$changeStream", Value: bson.D{}}},
		}},
		{Key: "cursor", Value: bson.D{}},
	}
	openRaw, err := db.RunCommand(ctx, aggCmd).Raw()
	if err != nil {
		return phaseResult{}, fmt.Errorf("open $changeStream: %w", err)
	}
	cursorID, ok := openRaw.Lookup("cursor", "id").AsInt64OK()
	if !ok || cursorID == 0 {
		return phaseResult{}, fmt.Errorf("open $changeStream returned invalid cursor id %v", openRaw.Lookup("cursor", "id"))
	}
	defer func() {
		killCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = db.RunCommand(killCtx, bson.D{
			{Key: "killCursors", Value: collName},
			{Key: "cursors", Value: bson.A{cursorID}},
		}).Err()
	}()

	// Strip parent deadline so MongoDB Go driver v2 does not inject a duplicate
	// maxTimeMS field alongside getMoreCmd's explicit maxTimeMS.
	getMoreCtx, cancelGetMoreCtx := withoutDeadline(ctx)
	defer cancelGetMoreCtx()

	var (
		completedOps         int
		deliveredEvents      int
		lastPostResumeHexLen int
	)
	res, err := measureTreeDBProfiledPhaseWithBudget(target, profiler, cfg, waveDPhaseChangeStreamE2E, ops, func(sample func(time.Duration), shouldStop func() bool) error {
		for i := 0; i < ops; i++ {
			if i > 0 && shouldStop() {
				break
			}
			begin := time.Now()
			if _, err := csColl.InsertOne(ctx, bson.D{
				{Key: "_id", Value: int32(i)},
				{Key: "seq", Value: int64(i)},
				{Key: "payload", Value: "wave_d_change_stream_event"},
			}); err != nil {
				sample(time.Since(begin))
				return fmt.Errorf("insert event %d: %w", i, err)
			}

			matched := false
			for attempts := 0; attempts < 10 && !matched; attempts++ {
				getMoreCmd := bson.D{
					{Key: "getMore", Value: cursorID},
					{Key: "collection", Value: collName},
					{Key: "batchSize", Value: int32(64)},
					{Key: "maxTimeMS", Value: int64(2000)},
				}
				moreRaw, err := db.RunCommand(getMoreCtx, getMoreCmd).Raw()
				if err != nil {
					sample(time.Since(begin))
					return fmt.Errorf("getMore event %d: %w", i, err)
				}
				nextID, ok := moreRaw.Lookup("cursor", "id").AsInt64OK()
				if !ok || nextID != cursorID {
					sample(time.Since(begin))
					return fmt.Errorf("getMore event %d: cursor id changed to %d, want %d", i, nextID, cursorID)
				}
				postTokData := moreRaw.Lookup("cursor", "postBatchResumeToken", "_data")
				if postTokData.IsZero() {
					sample(time.Since(begin))
					return fmt.Errorf("getMore event %d: missing cursor.postBatchResumeToken._data", i)
				}
				switch postTokData.Type {
				case bson.TypeString:
					lastPostResumeHexLen = len(postTokData.StringValue())
				case bson.TypeBinary:
					_, raw := postTokData.Binary()
					lastPostResumeHexLen = len(raw)
				default:
					sample(time.Since(begin))
					return fmt.Errorf("getMore event %d: unexpected postBatchResumeToken._data type %v", i, postTokData.Type)
				}
				if lastPostResumeHexLen == 0 {
					sample(time.Since(begin))
					return fmt.Errorf("getMore event %d: empty postBatchResumeToken._data", i)
				}

				batchArr, ok := moreRaw.Lookup("cursor", "nextBatch").ArrayOK()
				if !ok {
					sample(time.Since(begin))
					return fmt.Errorf("getMore event %d: missing cursor.nextBatch", i)
				}
				vals, err := batchArr.Values()
				if err != nil {
					sample(time.Since(begin))
					return fmt.Errorf("getMore event %d: decode nextBatch: %w", i, err)
				}
				for _, val := range vals {
					evDoc, ok := val.DocumentOK()
					if !ok {
						continue
					}
					opType, _ := evDoc.Lookup("operationType").StringValueOK()
					if opType != "insert" {
						continue
					}
					docID, ok := evDoc.Lookup("documentKey", "_id").AsInt64OK()
					if ok && docID == int64(i) {
						matched = true
						deliveredEvents++
					}
				}
			}
			sample(time.Since(begin))
			if !matched {
				return fmt.Errorf("change stream did not deliver insert event _id=%d", i)
			}
			completedOps++
		}
		return nil
	})
	if err != nil {
		return phaseResult{}, err
	}
	if deliveredEvents != completedOps {
		return phaseResult{}, fmt.Errorf("delivered %d events, want %d", deliveredEvents, completedOps)
	}
	if lastPostResumeHexLen == 0 {
		return phaseResult{}, fmt.Errorf("missing postBatchResumeToken after %d delivered events", deliveredEvents)
	}
	return res, nil
}
