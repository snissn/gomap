package mongogateway

import (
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

	// 4. endSessions evicts the session's retry entries.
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

	// 5. Multi-document transaction markers MUST still be rejected.
	txnCmd := bson.D{
		{Key: "insert", Value: "rdocs"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "r2"}}}},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(4)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "retrydb"},
	}
	assertCommandError(t, serveCommand(t, server, 10, txnCmd), "BadValue")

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
