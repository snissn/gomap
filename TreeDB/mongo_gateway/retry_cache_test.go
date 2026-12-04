package mongogateway

import (
	"bytes"
	"errors"
	"sync"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestRetryableWritesIdempotentReplayAndTransactionRejection(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)

	sessionUUID := bson.Binary{Subtype: 0x04, Data: []byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}}
	lsid := bson.D{{Key: "id", Value: sessionUUID}}

	// 1. Retryable insert: second attempt with same (lsid, txnNumber=1) replays ok:1 instead of DuplicateKey.
	insCmd := bson.D{
		{Key: "insert", Value: "rdocs"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "r1"}, {Key: "n", Value: int64(10)}}}},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "$db", Value: "retrydb"},
	}
	r1 := serveCommand(t, server, 1, insCmd)
	assertOK(t, r1)
	r1Replay := serveCommand(t, server, 2, insCmd)
	assertOK(t, r1Replay)

	// 2. Retryable $inc update: replay must NOT double-increment.
	incCmd := bson.D{
		{Key: "update", Value: "rdocs"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "_id", Value: "r1"}}},
			{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "n", Value: int64(5)}}}}},
		}}},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(2)},
		{Key: "$db", Value: "retrydb"},
	}
	assertOK(t, serveCommand(t, server, 3, incCmd))
	assertOK(t, serveCommand(t, server, 4, incCmd))

	found := serveCommand(t, server, 5, bson.D{{Key: "find", Value: "rdocs"}, {Key: "filter", Value: bson.D{{Key: "_id", Value: "r1"}}}, {Key: "$db", Value: "retrydb"}})
	doc := cursorFirstBatch(t, found)[0]
	if v, _ := doc.Lookup("n").AsInt64OK(); v != 15 {
		t.Fatalf("expected n=15 after idempotent replay, got %d", v)
	}

	// 3. Retryable findAndModify replays identical post-image without double-applying.
	famCmd := bson.D{
		{Key: "findAndModify", Value: "rdocs"},
		{Key: "query", Value: bson.D{{Key: "_id", Value: "r1"}}},
		{Key: "update", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "n", Value: int64(1)}}}}},
		{Key: "new", Value: true},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(3)},
		{Key: "$db", Value: "retrydb"},
	}
	fam1 := serveCommand(t, server, 6, famCmd)
	fam2 := serveCommand(t, server, 7, famCmd)
	assertOK(t, fam1)
	assertOK(t, fam2)
	v1, _ := fam1.Lookup("value").Document().Lookup("n").AsInt64OK()
	v2, _ := fam2.Lookup("value").Document().Lookup("n").AsInt64OK()
	if v1 != 16 || v2 != 16 {
		t.Fatalf("expected findAndModify replay n=16, got v1=%d v2=%d", v1, v2)
	}

	// 4. Malformed endSessions batch (valid lsid + invalid entry) must reject
	// BEFORE evicting the valid session's retry outcomes.
	badEnd := serveCommand(t, server, 70, bson.D{
		{Key: "endSessions", Value: bson.A{lsid, bson.D{}}},
		{Key: "$db", Value: "admin"},
	})
	assertCommandError(t, badEnd, "FailedToParse")
	// Replaying incCmd after rejected endSessions must still hit the retry cache and NOT re-increment.
	assertOK(t, serveCommand(t, server, 71, incCmd))
	foundStill := serveCommand(t, server, 72, bson.D{{Key: "find", Value: "rdocs"}, {Key: "filter", Value: bson.D{{Key: "_id", Value: "r1"}}}, {Key: "$db", Value: "retrydb"}})
	if v, _ := cursorFirstBatch(t, foundStill)[0].Lookup("n").AsInt64OK(); v != 16 {
		t.Fatalf("expected n=16 after rejected endSessions replay, got %d", v)
	}

	// 5. Valid endSessions evicts the session's retry entries.
	assertOK(t, serveCommand(t, server, 8, bson.D{{Key: "endSessions", Value: bson.A{lsid}}, {Key: "$db", Value: "admin"}}))
	// After endSessions, re-sending insCmd with txnNumber=1 hits storage and reports writeErrors (DuplicateKey, n=0).
	afterEnd := serveCommand(t, server, 9, insCmd)
	assertOK(t, afterEnd)
	if n, _ := afterEnd.Lookup("n").AsInt64OK(); n != 0 {
		t.Fatalf("expected n=0 after endSessions duplicate insert, got %d", n)
	}
	if _, ok := afterEnd.Lookup("writeErrors").ArrayOK(); !ok {
		t.Fatalf("expected writeErrors on duplicate insert after endSessions, got %s", afterEnd)
	}

	// 5. Standalone multi-document transactions start, commit, and replay idempotently.
	txnCmd := bson.D{
		{Key: "insert", Value: "rdocs"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "r2"}}}},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(4)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "retrydb"},
	}
	assertOK(t, serveCommand(t, server, 10, txnCmd))
	commitCmd := bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(4)},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "admin"},
	}
	assertOK(t, serveCommand(t, server, 100, commitCmd))
	assertOK(t, serveCommand(t, server, 101, commitCmd))

	// 6. txnNumber without lsid MUST still be rejected.
	noLsid := bson.D{
		{Key: "insert", Value: "rdocs"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "r3"}}}},
		{Key: "txnNumber", Value: int64(5)},
		{Key: "$db", Value: "retrydb"},
	}
	assertCommandError(t, serveCommand(t, server, 11, noLsid), "BadValue")
}

func TestRetryableWritesConcurrentInFlightDeduplicates(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)

	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "counters"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "c1"}, {Key: "n", Value: int64(0)}}}},
		{Key: "$db", Value: "concdb"},
	}))

	sessionUUID := bson.Binary{Subtype: 0x04, Data: []byte{9, 8, 7, 6, 5, 4, 3, 2, 1, 0, 1, 2, 3, 4, 5, 6}}
	lsid := bson.D{{Key: "id", Value: sessionUUID}}

	const rounds = 16
	const workers = 8
	for round := 1; round <= rounds; round++ {
		incCmd := bson.D{
			{Key: "update", Value: "counters"},
			{Key: "updates", Value: bson.A{bson.D{
				{Key: "q", Value: bson.D{{Key: "_id", Value: "c1"}}},
				{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "n", Value: int64(1)}}}}},
			}}},
			{Key: "lsid", Value: lsid},
			{Key: "txnNumber", Value: int64(round)},
			{Key: "$db", Value: "concdb"},
		}
		start := make(chan struct{})
		var wg sync.WaitGroup
		responses := make([]bson.Raw, workers)
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				<-start
				responses[idx] = serveCommand(t, server, int32(round*100+idx), incCmd)
			}(w)
		}
		close(start)
		wg.Wait()
		for w := 0; w < workers; w++ {
			assertOK(t, responses[w])
		}
	}

	found := serveCommand(t, server, 9999, bson.D{
		{Key: "find", Value: "counters"},
		{Key: "filter", Value: bson.D{{Key: "_id", Value: "c1"}}},
		{Key: "$db", Value: "concdb"},
	})
	doc := cursorFirstBatch(t, found)[0]
	if got, _ := doc.Lookup("n").AsInt64OK(); got != rounds {
		t.Fatalf("concurrent retryable $inc applied %d times across %d rounds (expected exactly %d)", got, rounds, rounds)
	}
}

func TestRetryWriteCacheCompactsOrderOnDropSession(t *testing.T) {
	cache := newRetryWriteCache()
	for i := 0; i < 1000; i++ {
		var uuid [16]byte
		uuid[0] = byte(i)
		uuid[1] = byte(i >> 8)
		key := retryWriteKey{sessionUUID: uuid, txnNumber: 1}
		slot, _, hit := cache.Reserve(key)
		if hit {
			t.Fatalf("unexpected hit on fresh key %d", i)
		}
		cache.Complete(key, slot, pingOKResponse)
		cache.DropSession(uuid)
	}
	for i := range cache.shards {
		if n := len(cache.shards[i].order); n != 0 {
			t.Fatalf("shard %d retained %d stale order entries after DropSession", i, n)
		}
		if n := len(cache.shards[i].entries); n != 0 {
			t.Fatalf("shard %d retained %d entries after DropSession", i, n)
		}
	}
}

func TestRetryableWritesRejectBatchedAndHonorRetryWriteConcern(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)

	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "rw"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "d1"}, {Key: "n", Value: int64(10)}},
			bson.D{{Key: "_id", Value: "d2"}, {Key: "n", Value: int64(20)}},
		}},
		{Key: "$db", Value: "rwdb"},
	}))

	sessionUUID := bson.Binary{Subtype: 0x04, Data: []byte{4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4}}
	lsid := bson.D{{Key: "id", Value: sessionUUID}}

	// 1. Multi-statement retryable update with stmtIds [0, 1] must be rejected BEFORE mutating.
	batched := bson.D{
		{Key: "update", Value: "rw"},
		{Key: "updates", Value: bson.A{
			bson.D{{Key: "q", Value: bson.D{{Key: "_id", Value: "d1"}}}, {Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "n", Value: int64(1)}}}}}},
			bson.D{{Key: "q", Value: bson.D{{Key: "_id", Value: "d2"}}}, {Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "n", Value: int64(1)}}}}}},
		}},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "stmtIds", Value: bson.A{int32(0), int32(1)}},
		{Key: "$db", Value: "rwdb"},
	}
	assertCommandError(t, serveCommand(t, server, 2, batched), "BadValue")
	// Verify neither document was mutated.
	d1 := cursorFirstBatch(t, serveCommand(t, server, 3, bson.D{{Key: "find", Value: "rw"}, {Key: "filter", Value: bson.D{{Key: "_id", Value: "d1"}}}, {Key: "$db", Value: "rwdb"}}))[0]
	if v, _ := d1.Lookup("n").AsInt64OK(); v != 10 {
		t.Fatalf("rejected batched retryable write mutated d1.n to %d", v)
	}

	// 2. Initial write with {w: 1}, followed by retry with {w: 1, j: true}:
	// must NOT re-execute $inc, MUST trigger journal sync, and invalid writeConcern on retry must reject.
	firstCmd := bson.D{
		{Key: "update", Value: "rw"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "_id", Value: "d1"}}},
			{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "n", Value: int64(5)}}}}},
		}}},
		{Key: "writeConcern", Value: bson.D{{Key: "w", Value: int32(1)}}},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(2)},
		{Key: "$db", Value: "rwdb"},
	}
	assertOK(t, serveCommand(t, server, 4, firstCmd))

	beforeStats := server.StandaloneWriteConcernStats()
	retryJournalCmd := bson.D{
		{Key: "update", Value: "rw"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "_id", Value: "d1"}}},
			{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "n", Value: int64(5)}}}}},
		}}},
		{Key: "writeConcern", Value: bson.D{{Key: "w", Value: int32(1)}, {Key: "j", Value: true}}},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(2)},
		{Key: "$db", Value: "rwdb"},
	}
	assertOK(t, serveCommand(t, server, 5, retryJournalCmd))
	afterStats := server.StandaloneWriteConcernStats()
	if afterStats.SyncAttempts <= beforeStats.SyncAttempts {
		t.Fatalf("expected retry with j:true to execute journal sync, got before=%d after=%d", beforeStats.SyncAttempts, afterStats.SyncAttempts)
	}
	if afterStats.JournalAcknowledgements <= beforeStats.JournalAcknowledgements {
		t.Fatalf("expected retry with j:true to increment JournalAcknowledgements, got before=%d after=%d", beforeStats.JournalAcknowledgements, afterStats.JournalAcknowledgements)
	}

	// Retry with unsupported writeConcern must reject instead of returning cached ok:1.
	retryBadWC := bson.D{
		{Key: "update", Value: "rw"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "_id", Value: "d1"}}},
			{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "n", Value: int64(5)}}}}},
		}}},
		{Key: "writeConcern", Value: bson.D{{Key: "w", Value: "majority"}}},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(2)},
		{Key: "$db", Value: "rwdb"},
	}
	assertCommandError(t, serveCommand(t, server, 6, retryBadWC), "WriteConcernFailed")

	// Confirm d1.n was incremented exactly once (10 + 5 = 15).
	d1After := cursorFirstBatch(t, serveCommand(t, server, 7, bson.D{{Key: "find", Value: "rw"}, {Key: "filter", Value: bson.D{{Key: "_id", Value: "d1"}}}, {Key: "$db", Value: "rwdb"}}))[0]
	if v, _ := d1After.Lookup("n").AsInt64OK(); v != 15 {
		t.Fatalf("expected d1.n=15 after journaled retry, got %d", v)
	}

	// 3. Transient journal sync failure must preserve the logical mutation outcome
	// so retrying re-syncs without re-executing $inc.
	syncCalls := 0
	server.standaloneWriteConcernSync = func() (bool, error) {
		syncCalls++
		if syncCalls == 1 {
			return false, errors.New("transient journal sync failure")
		}
		return true, nil
	}
	defer func() { server.standaloneWriteConcernSync = nil }()

	transientCmd := bson.D{
		{Key: "update", Value: "rw"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "_id", Value: "d2"}}},
			{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "n", Value: int64(7)}}}}},
		}}},
		{Key: "writeConcern", Value: bson.D{{Key: "w", Value: int32(1)}, {Key: "j", Value: true}}},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(3)},
		{Key: "$db", Value: "rwdb"},
	}
	firstTry := serveCommand(t, server, 8, transientCmd)
	assertOK(t, firstTry)
	if firstTry.Lookup("writeConcernError").IsZero() {
		t.Fatalf("expected writeConcernError on transient sync failure, got %s", firstTry)
	}
	secondTry := serveCommand(t, server, 9, transientCmd)
	assertOK(t, secondTry)
	if !secondTry.Lookup("writeConcernError").IsZero() {
		t.Fatalf("expected clean reply on retry after sync recovers, got %s", secondTry)
	}
	if syncCalls != 2 {
		t.Fatalf("expected 2 sync attempts (initial failure + retry recovery), got %d", syncCalls)
	}
	d2After := cursorFirstBatch(t, serveCommand(t, server, 10, bson.D{{Key: "find", Value: "rw"}, {Key: "filter", Value: bson.D{{Key: "_id", Value: "d2"}}}, {Key: "$db", Value: "rwdb"}}))[0]
	if v, _ := d2After.Lookup("n").AsInt64OK(); v != 27 {
		t.Fatalf("expected d2.n=27 (20+7, applied once despite transient sync failure), got %d", v)
	}
}

func TestRetryWriteCacheEnforcesByteBudgetAndRejectsOversizedFindAndModify(t *testing.T) {
	// 1. Byte budget evicts completed replies so shard totalBytes stays <= retryWriteCacheMaxBytesPerShard.
	cache := newRetryWriteCache()
	bigReply := make([]byte, 200<<10) // 200 KiB (< 256 KiB single-reply cap)
	var uuid [16]byte
	uuid[0] = 7
	// Put 12 entries into the same shard (2.4 MiB > 1 MiB shard budget).
	var shardIdx uint64
	stored := 0
	for txn := int64(1); stored < 12; txn++ {
		key := retryWriteKey{sessionUUID: uuid, txnNumber: txn}
		if stored == 0 {
			shardIdx = cache.shardIndex(key)
		} else if cache.shardIndex(key) != shardIdx {
			continue
		}
		slot, _, hit := cache.Reserve(key)
		if hit {
			t.Fatalf("unexpected cache hit for txn %d", txn)
		}
		cache.Complete(key, slot, bigReply)
		stored++
	}
	shard := &cache.shards[shardIdx]
	shard.mu.Lock()
	gotBytes := shard.totalBytes
	gotEntries := len(shard.entries)
	shard.mu.Unlock()
	if gotBytes > retryWriteCacheMaxBytesPerShard {
		t.Fatalf("shard totalBytes=%d exceeded budget %d", gotBytes, retryWriteCacheMaxBytesPerShard)
	}
	if gotEntries == 0 || gotEntries > 5 {
		t.Fatalf("expected 1..5 retained 200KiB entries under 1MiB cap, got %d", gotEntries)
	}

	// 2. Retryable findAndModify returning a >256 KiB document must reject BEFORE mutation.
	server, err := OpenStandaloneServer(StandaloneOptions{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("OpenStandaloneServer: %v", err)
	}
	defer func() { _ = server.Close() }()

	largeBlob := make([]byte, retryWriteCacheMaxReplyBytes+4096)
	for i := range largeBlob {
		largeBlob[i] = 'a'
	}
	assertOK(t, serveCommand(t, server.Server, 1, bson.D{
		{Key: "insert", Value: "big"},
		{Key: "documents", Value: bson.A{bson.D{
			{Key: "_id", Value: "b1"},
			{Key: "n", Value: int64(1)},
			{Key: "blob", Value: string(largeBlob)},
		}}},
		{Key: "$db", Value: "bigdb"},
	}))

	lsid := bson.D{{Key: "id", Value: bson.Binary{Subtype: 0x04, Data: uuid[:]}}}
	oversized := serveCommand(t, server.Server, 2, bson.D{
		{Key: "findAndModify", Value: "big"},
		{Key: "query", Value: bson.D{{Key: "_id", Value: "b1"}}},
		{Key: "update", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "n", Value: int64(1)}}}}},
		{Key: "new", Value: true},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "$db", Value: "bigdb"},
	})
	assertCommandError(t, oversized, "BadValue")

	// Document must remain unmutated (n=1).
	found := cursorFirstBatch(t, serveCommand(t, server.Server, 3, bson.D{
		{Key: "find", Value: "big"},
		{Key: "filter", Value: bson.D{{Key: "_id", Value: "b1"}}},
		{Key: "projection", Value: bson.D{{Key: "n", Value: int32(1)}}},
		{Key: "$db", Value: "bigdb"},
	}))[0]
	if v, _ := found.Lookup("n").AsInt64OK(); v != 1 {
		t.Fatalf("oversized retryable findAndModify mutated n to %d", v)
	}
}

func TestRetryableUpdateUpsertRejectsOversizedReplyBeforeMutation(t *testing.T) {
	server, err := OpenStandaloneServer(StandaloneOptions{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("OpenStandaloneServer: %v", err)
	}
	defer func() { _ = server.Close() }()

	// A 300 KiB _id exceeds retryWriteCacheMaxReplyBytes (256 KiB). The
	// retryable upsert must reject BEFORE inserting so a retry cannot execute
	// the update a second time and double-increment n.
	largeID := string(bytes.Repeat([]byte("x"), 300<<10))
	uuid := [16]byte{0xbb, 0xcc, 0xdd, 0xee}
	lsid := bson.D{{Key: "id", Value: bson.Binary{Subtype: 0x04, Data: uuid[:]}}}
	cmd := bson.D{
		{Key: "update", Value: "ups"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "_id", Value: largeID}}},
			{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "n", Value: int64(1)}}}}},
			{Key: "upsert", Value: true},
		}}},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "$db", Value: "upsdb"},
	}

	first := serveCommand(t, server.Server, 1, cmd)
	if n, ok := first.Lookup("n").Int32OK(); !ok || n != 0 {
		t.Fatalf("oversized retryable upsert reported n=%v (want 0): %s", first.Lookup("n"), first)
	}
	writeErrors, ok := first.Lookup("writeErrors").ArrayOK()
	if !ok {
		t.Fatalf("oversized retryable upsert missing writeErrors: %s", first)
	}
	if vals, _ := writeErrors.Values(); len(vals) != 1 {
		t.Fatalf("oversized retryable upsert writeErrors len=%d want 1", len(vals))
	}

	// Collection must remain empty (upsert rejected before insert).
	batch := cursorFirstBatch(t, serveCommand(t, server.Server, 2, bson.D{
		{Key: "find", Value: "ups"},
		{Key: "filter", Value: bson.D{}},
		{Key: "$db", Value: "upsdb"},
	}))
	if len(batch) != 0 {
		t.Fatalf("oversized retryable upsert inserted %d documents", len(batch))
	}

	// Replaying with the same (lsid, txnNumber) must return the cached reply
	// without inserting or mutating.
	replay := serveCommand(t, server.Server, 3, cmd)
	if !bytes.Equal(first, replay) {
		t.Fatalf("retryable oversized upsert replay diverged:\nfirst:  %s\nreplay: %s", first, replay)
	}
	batch = cursorFirstBatch(t, serveCommand(t, server.Server, 4, bson.D{
		{Key: "find", Value: "ups"},
		{Key: "filter", Value: bson.D{}},
		{Key: "$db", Value: "upsdb"},
	}))
	if len(batch) != 0 {
		t.Fatalf("replayed oversized retryable upsert inserted %d documents", len(batch))
	}
}
