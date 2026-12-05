package mongogateway

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/mongo_gateway/wire"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func extractCursorFromResp(t *testing.T, resp bson.Raw, batchField string) (cursorID int64, ns string, batch []bson.Raw, postToken bson.Raw) {
	t.Helper()
	assertOK(t, resp)
	curDoc, ok := resp.Lookup("cursor").DocumentOK()
	if !ok {
		t.Fatalf("missing cursor document in response: %v", resp)
	}
	cursorID, ok = curDoc.Lookup("id").Int64OK()
	if !ok {
		t.Fatalf("missing cursor.id in response: %v", resp)
	}
	ns, _ = curDoc.Lookup("ns").StringValueOK()
	if arr, ok := curDoc.Lookup(batchField).ArrayOK(); ok {
		vals, err := arr.Values()
		if err != nil {
			t.Fatalf("decode %s: %v", batchField, err)
		}
		for _, v := range vals {
			d, ok := v.DocumentOK()
			if !ok {
				t.Fatalf("non-document element in %s", batchField)
			}
			batch = append(batch, d)
		}
	}
	if tokDoc, ok := curDoc.Lookup("postBatchResumeToken").DocumentOK(); ok {
		postToken = tokDoc
	}
	return cursorID, ns, batch, postToken
}

func TestMongoChangeStream_CollectionWatchInsertUpdateDeleteDrop(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)

	// Open collection-level change stream before any writes.
	openResp := serveCommand(t, server, 1, bson.D{
		{Key: "aggregate", Value: "members"},
		{Key: "pipeline", Value: bson.A{
			bson.D{{Key: "$changeStream", Value: bson.D{}}},
		}},
		{Key: "cursor", Value: bson.D{}},
		{Key: "$db", Value: "app"},
	})
	cursorID, ns, firstBatch, _ := extractCursorFromResp(t, openResp, "firstBatch")
	if cursorID == 0 {
		t.Fatal("expected non-zero tailable cursor id for $changeStream")
	}
	if ns != "app.members" {
		t.Fatalf("ns=%q, want app.members", ns)
	}
	if len(firstBatch) != 0 {
		t.Fatalf("expected empty firstBatch, got %d", len(firstBatch))
	}

	// Empty getMore keeps the cursor open.
	emptyResp := serveCommand(t, server, 1, bson.D{
		{Key: "getMore", Value: cursorID},
		{Key: "collection", Value: "members"},
		{Key: "$db", Value: "app"},
	})
	nextID, _, nextBatch, _ := extractCursorFromResp(t, emptyResp, "nextBatch")
	if nextID != cursorID {
		t.Fatalf("empty getMore closed or changed cursor: got %d, want %d", nextID, cursorID)
	}
	if len(nextBatch) != 0 {
		t.Fatalf("expected empty nextBatch, got %d", len(nextBatch))
	}

	// Perform insert, update, delete, drop.
	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "members"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "u1"}, {Key: "name", Value: "alice"}},
		}},
		{Key: "$db", Value: "app"},
	}))
	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "update", Value: "members"},
		{Key: "updates", Value: bson.A{
			bson.D{
				{Key: "q", Value: bson.D{{Key: "_id", Value: "u1"}}},
				{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "name", Value: "alice2"}}}}},
			},
		}},
		{Key: "$db", Value: "app"},
	}))
	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "delete", Value: "members"},
		{Key: "deletes", Value: bson.A{
			bson.D{{Key: "q", Value: bson.D{{Key: "_id", Value: "u1"}}}, {Key: "limit", Value: int32(1)}},
		}},
		{Key: "$db", Value: "app"},
	}))
	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "drop", Value: "members"},
		{Key: "$db", Value: "app"},
	}))

	// Drain via getMore.
	moreResp := serveCommand(t, server, 1, bson.D{
		{Key: "getMore", Value: cursorID},
		{Key: "collection", Value: "members"},
		{Key: "$db", Value: "app"},
	})
	nextID, _, events, postTok := extractCursorFromResp(t, moreResp, "nextBatch")
	if nextID != 0 {
		t.Fatalf("expected cursor id=0 after collection drop + invalidate, got %d", nextID)
	}
	if len(postTok) == 0 {
		t.Fatal("expected postBatchResumeToken")
	}
	if len(events) != 5 {
		t.Fatalf("expected 5 events (insert, update, delete, drop, invalidate), got %d: %v", len(events), events)
	}
	if invOp, _ := events[4].Lookup("operationType").StringValueOK(); invOp != "invalidate" {
		t.Fatalf("event[4].operationType=%q, want invalidate", invOp)
	}
	wantOps := []string{"insert", "update", "delete", "drop"}
	for i, want := range wantOps {
		got, _ := events[i].Lookup("operationType").StringValueOK()
		if got != want {
			t.Fatalf("event[%d].operationType=%q, want %q (doc=%v)", i, got, want, events[i])
		}
		nsDoc, ok := events[i].Lookup("ns").DocumentOK()
		if !ok {
			t.Fatalf("event[%d] missing ns", i)
		}
		if dbVal, _ := nsDoc.Lookup("db").StringValueOK(); dbVal != "app" {
			t.Fatalf("event[%d].ns.db=%q, want app", i, dbVal)
		}
		if collVal, _ := nsDoc.Lookup("coll").StringValueOK(); collVal != "members" {
			t.Fatalf("event[%d].ns.coll=%q, want members", i, collVal)
		}
	}
	// Insert event must carry documentKey._id and fullDocument.
	if idStr, _ := events[0].Lookup("documentKey", "_id").StringValueOK(); idStr != "u1" {
		t.Fatalf("insert documentKey._id=%q, want u1", idStr)
	}
	if name, _ := events[0].Lookup("fullDocument", "name").StringValueOK(); name != "alice" {
		t.Fatalf("insert fullDocument.name=%q, want alice", name)
	}
	// Delete event carries documentKey._id.
	if idStr, _ := events[2].Lookup("documentKey", "_id").StringValueOK(); idStr != "u1" {
		t.Fatalf("delete documentKey._id=%q, want u1", idStr)
	}

	// killCursors cleans up.
	killResp := serveCommand(t, server, 1, bson.D{
		{Key: "killCursors", Value: "members"},
		{Key: "cursors", Value: bson.A{cursorID}},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, killResp)

	// Subsequent getMore returns CursorNotFound (43).
	afterKill := serveCommand(t, server, 1, bson.D{
		{Key: "getMore", Value: cursorID},
		{Key: "collection", Value: "members"},
		{Key: "$db", Value: "app"},
	})
	assertCommandErrorCode(t, afterKill, 43, "CursorNotFound")
}

func TestMongoChangeStream_DatabaseLevelAggregate1(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)

	openResp := serveCommand(t, server, 1, bson.D{
		{Key: "aggregate", Value: int32(1)},
		{Key: "pipeline", Value: bson.A{
			bson.D{{Key: "$changeStream", Value: bson.D{}}},
		}},
		{Key: "cursor", Value: bson.D{}},
		{Key: "$db", Value: "shop"},
	})
	cursorID, ns, _, _ := extractCursorFromResp(t, openResp, "firstBatch")
	if cursorID == 0 {
		t.Fatal("expected non-zero cursor id")
	}
	if ns != "shop.$cmd.aggregate" {
		t.Fatalf("ns=%q, want shop.$cmd.aggregate", ns)
	}

	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "orders"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "o1"}}}},
		{Key: "$db", Value: "shop"},
	}))
	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "items"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "i1"}}}},
		{Key: "$db", Value: "shop"},
	}))
	// Different database must not appear.
	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "logs"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "l1"}}}},
		{Key: "$db", Value: "other"},
	}))

	moreResp := serveCommand(t, server, 1, bson.D{
		{Key: "getMore", Value: cursorID},
		{Key: "collection", Value: "$cmd.aggregate"},
		{Key: "$db", Value: "shop"},
	})
	_, _, events, _ := extractCursorFromResp(t, moreResp, "nextBatch")
	if len(events) != 2 {
		t.Fatalf("expected 2 events in shop db, got %d", len(events))
	}
	c0, _ := events[0].Lookup("ns", "coll").StringValueOK()
	c1, _ := events[1].Lookup("ns", "coll").StringValueOK()
	if c0 != "orders" || c1 != "items" {
		t.Fatalf("got collections %q, %q; want orders, items", c0, c1)
	}
}

func TestMongoChangeStream_ResumeAfterAndStartAfter(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)
	if err := server.Collections.EnableChangeStreamHistory(128); err != nil {
		t.Fatalf("EnableChangeStreamHistory: %v", err)
	}

	openResp := serveCommand(t, server, 1, bson.D{
		{Key: "aggregate", Value: "events"},
		{Key: "pipeline", Value: bson.A{bson.D{{Key: "$changeStream", Value: bson.D{}}}}},
		{Key: "cursor", Value: bson.D{}},
		{Key: "$db", Value: "app"},
	})
	cur1, _, _, _ := extractCursorFromResp(t, openResp, "firstBatch")

	for i := 1; i <= 3; i++ {
		assertOK(t, serveCommand(t, server, 1, bson.D{
			{Key: "insert", Value: "events"},
			{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: fmt.Sprintf("e%d", i)}}}},
			{Key: "$db", Value: "app"},
		}))
	}

	moreResp := serveCommand(t, server, 1, bson.D{
		{Key: "getMore", Value: cur1},
		{Key: "collection", Value: "events"},
		{Key: "$db", Value: "app"},
	})
	_, _, evs, _ := extractCursorFromResp(t, moreResp, "nextBatch")
	if len(evs) != 3 {
		t.Fatalf("expected 3 events, got %d", len(evs))
	}
	tok1, ok := evs[0].Lookup("_id").DocumentOK()
	if !ok {
		t.Fatalf("missing _id resume token on event 0")
	}
	tok2, _ := evs[1].Lookup("_id").DocumentOK()

	// Kill first cursor and resumeAfter tok1 -> replays e2, e3 in firstBatch.
	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "killCursors", Value: "events"},
		{Key: "cursors", Value: bson.A{cur1}},
		{Key: "$db", Value: "app"},
	}))

	resumedResp := serveCommand(t, server, 1, bson.D{
		{Key: "aggregate", Value: "events"},
		{Key: "pipeline", Value: bson.A{
			bson.D{{Key: "$changeStream", Value: bson.D{{Key: "resumeAfter", Value: tok1}}}},
		}},
		{Key: "cursor", Value: bson.D{}},
		{Key: "$db", Value: "app"},
	})
	cur2, _, batch2, _ := extractCursorFromResp(t, resumedResp, "firstBatch")
	if cur2 == 0 || len(batch2) != 2 {
		t.Fatalf("resumeAfter: cur=%d len=%d, want non-zero and 2", cur2, len(batch2))
	}
	if id, _ := batch2[0].Lookup("documentKey", "_id").StringValueOK(); id != "e2" {
		t.Fatalf("batch2[0]=%q, want e2", id)
	}
	if id, _ := batch2[1].Lookup("documentKey", "_id").StringValueOK(); id != "e3" {
		t.Fatalf("batch2[1]=%q, want e3", id)
	}

	// startAfter tok2 -> replays e3.
	startResp := serveCommand(t, server, 1, bson.D{
		{Key: "aggregate", Value: "events"},
		{Key: "pipeline", Value: bson.A{
			bson.D{{Key: "$changeStream", Value: bson.D{{Key: "startAfter", Value: tok2}}}},
		}},
		{Key: "cursor", Value: bson.D{}},
		{Key: "$db", Value: "app"},
	})
	_, _, batch3, _ := extractCursorFromResp(t, startResp, "firstBatch")
	if len(batch3) != 1 {
		t.Fatalf("startAfter len=%d, want 1", len(batch3))
	}
	if id, _ := batch3[0].Lookup("documentKey", "_id").StringValueOK(); id != "e3" {
		t.Fatalf("batch3[0]=%q, want e3", id)
	}
}

func TestMongoChangeStream_FullDocumentUpdateLookup(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)

	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "profiles"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "p1"}, {Key: "score", Value: int32(10)}},
		}},
		{Key: "$db", Value: "app"},
	}))

	openResp := serveCommand(t, server, 1, bson.D{
		{Key: "aggregate", Value: "profiles"},
		{Key: "pipeline", Value: bson.A{
			bson.D{{Key: "$changeStream", Value: bson.D{{Key: "fullDocument", Value: "updateLookup"}}}},
		}},
		{Key: "cursor", Value: bson.D{}},
		{Key: "$db", Value: "app"},
	})
	curID, _, _, _ := extractCursorFromResp(t, openResp, "firstBatch")

	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "update", Value: "profiles"},
		{Key: "updates", Value: bson.A{
			bson.D{
				{Key: "q", Value: bson.D{{Key: "_id", Value: "p1"}}},
				{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "score", Value: int32(42)}}}}},
			},
		}},
		{Key: "$db", Value: "app"},
	}))

	moreResp := serveCommand(t, server, 1, bson.D{
		{Key: "getMore", Value: curID},
		{Key: "collection", Value: "profiles"},
		{Key: "$db", Value: "app"},
	})
	_, _, evs, _ := extractCursorFromResp(t, moreResp, "nextBatch")
	if len(evs) != 1 {
		t.Fatalf("expected 1 update event, got %d", len(evs))
	}
	score, ok := evs[0].Lookup("fullDocument", "score").Int32OK()
	if !ok || score != 42 {
		t.Fatalf("updateLookup fullDocument.score=%d (ok=%v), want 42; ev=%v", score, ok, evs[0])
	}
}

func TestMongoChangeStream_DownstreamMatchAndProject(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)

	openResp := serveCommand(t, server, 1, bson.D{
		{Key: "aggregate", Value: "orders"},
		{Key: "pipeline", Value: bson.A{
			bson.D{{Key: "$changeStream", Value: bson.D{}}},
			bson.D{{Key: "$match", Value: bson.D{
				{Key: "operationType", Value: "insert"},
				{Key: "fullDocument.tier", Value: "gold"},
			}}},
			bson.D{{Key: "$project", Value: bson.D{
				{Key: "operationType", Value: int32(1)},
				{Key: "documentKey", Value: int32(1)},
			}}},
		}},
		{Key: "cursor", Value: bson.D{}},
		{Key: "$db", Value: "app"},
	})
	curID, _, _, _ := extractCursorFromResp(t, openResp, "firstBatch")

	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "orders"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "o1"}, {Key: "tier", Value: "silver"}},
			bson.D{{Key: "_id", Value: "o2"}, {Key: "tier", Value: "gold"}},
		}},
		{Key: "$db", Value: "app"},
	}))

	moreResp := serveCommand(t, server, 1, bson.D{
		{Key: "getMore", Value: curID},
		{Key: "collection", Value: "orders"},
		{Key: "$db", Value: "app"},
	})
	_, _, evs, _ := extractCursorFromResp(t, moreResp, "nextBatch")
	if len(evs) != 1 {
		t.Fatalf("expected 1 filtered event, got %d", len(evs))
	}
	if id, _ := evs[0].Lookup("documentKey", "_id").StringValueOK(); id != "o2" {
		t.Fatalf("filtered event id=%q, want o2", id)
	}
	if !evs[0].Lookup("fullDocument").IsZero() {
		t.Fatalf("expected $project to exclude fullDocument, got %v", evs[0])
	}
}

func TestMongoChangeStream_GetMoreMaxTimeMS(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)

	openResp := serveCommand(t, server, 1, bson.D{
		{Key: "aggregate", Value: "stream"},
		{Key: "pipeline", Value: bson.A{bson.D{{Key: "$changeStream", Value: bson.D{}}}}},
		{Key: "cursor", Value: bson.D{}},
		{Key: "$db", Value: "app"},
	})
	curID, _, _, _ := extractCursorFromResp(t, openResp, "firstBatch")

	// 1. Bounded wait with no events returns empty batch and keeps cursor open.
	start := time.Now()
	waitResp := serveCommand(t, server, 1, bson.D{
		{Key: "getMore", Value: curID},
		{Key: "collection", Value: "stream"},
		{Key: "maxTimeMS", Value: int32(60)},
		{Key: "$db", Value: "app"},
	})
	elapsed := time.Since(start)
	nextID, _, batch, _ := extractCursorFromResp(t, waitResp, "nextBatch")
	if nextID != curID || len(batch) != 0 {
		t.Fatalf("unexpected bounded wait result: nextID=%d len=%d", nextID, len(batch))
	}
	if elapsed < 40*time.Millisecond {
		t.Fatalf("getMore maxTimeMS=60 returned too early: %v", elapsed)
	}

	// 2. Concurrent getMore wakes immediately on new insert.
	done := make(chan bson.Raw, 1)
	go func() {
		done <- serveCommand(t, server, 1, bson.D{
			{Key: "getMore", Value: curID},
			{Key: "collection", Value: "stream"},
			{Key: "maxTimeMS", Value: int32(3000)},
			{Key: "$db", Value: "app"},
		})
	}()

	time.Sleep(30 * time.Millisecond)
	wakeStart := time.Now()
	assertOK(t, serveCommand(t, server, 2, bson.D{
		{Key: "insert", Value: "stream"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "w1"}}}},
		{Key: "$db", Value: "app"},
	}))

	select {
	case resp := <-done:
		if time.Since(wakeStart) > 1*time.Second {
			t.Fatalf("getMore did not wake promptly after insert: %v", time.Since(wakeStart))
		}
		_, _, evs, _ := extractCursorFromResp(t, resp, "nextBatch")
		if len(evs) != 1 {
			t.Fatalf("expected 1 event on wake, got %d", len(evs))
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for getMore to wake on insert")
	}
}

func TestMongoChangeStream_HistoryLostError286(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)
	if err := server.Collections.EnableChangeStreamHistory(2); err != nil {
		t.Fatalf("EnableChangeStreamHistory: %v", err)
	}

	openResp := serveCommand(t, server, 1, bson.D{
		{Key: "aggregate", Value: "ring"},
		{Key: "pipeline", Value: bson.A{bson.D{{Key: "$changeStream", Value: bson.D{}}}}},
		{Key: "cursor", Value: bson.D{}},
		{Key: "$db", Value: "app"},
	})
	curID, _, _, _ := extractCursorFromResp(t, openResp, "firstBatch")

	for i := 1; i <= 5; i++ {
		assertOK(t, serveCommand(t, server, 1, bson.D{
			{Key: "insert", Value: "ring"},
			{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: fmt.Sprintf("r%d", i)}}}},
			{Key: "$db", Value: "app"},
		}))
	}

	moreResp := serveCommand(t, server, 1, bson.D{
		{Key: "getMore", Value: curID},
		{Key: "collection", Value: "ring"},
		{Key: "$db", Value: "app"},
	})
	_, _, evs, _ := extractCursorFromResp(t, moreResp, "nextBatch")
	if len(evs) != 5 {
		t.Fatalf("expected 5 events, got %d", len(evs))
	}
	expiredTok, _ := evs[0].Lookup("_id").DocumentOK()

	errResp := serveCommand(t, server, 1, bson.D{
		{Key: "aggregate", Value: "ring"},
		{Key: "pipeline", Value: bson.A{
			bson.D{{Key: "$changeStream", Value: bson.D{{Key: "resumeAfter", Value: expiredTok}}}},
		}},
		{Key: "cursor", Value: bson.D{}},
		{Key: "$db", Value: "app"},
	})
	assertCommandErrorCode(t, errResp, 286, "ChangeStreamHistoryLost")
}

func TestMongoChangeStream_TransactionCommitOnly(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)

	openResp := serveCommand(t, server, 1, bson.D{
		{Key: "aggregate", Value: int32(1)},
		{Key: "pipeline", Value: bson.A{bson.D{{Key: "$changeStream", Value: bson.D{}}}}},
		{Key: "cursor", Value: bson.D{}},
		{Key: "$db", Value: "bank"},
	})
	curID, _, _, _ := extractCursorFromResp(t, openResp, "firstBatch")

	// Seed collection so transaction has existing collections.
	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "create", Value: "accounts"},
		{Key: "$db", Value: "bank"},
	}))

	// 1. Aborted transaction emits nothing.
	lsid1 := makeTestLSID(11)
	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "accounts"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "aborted1"}}}},
		{Key: "lsid", Value: lsid1},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "bank"},
	}))
	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "abortTransaction", Value: int32(1)},
		{Key: "lsid", Value: lsid1},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "admin"},
	}))

	emptyResp := serveCommand(t, server, 1, bson.D{
		{Key: "getMore", Value: curID},
		{Key: "collection", Value: "$cmd.aggregate"},
		{Key: "$db", Value: "bank"},
	})
	_, _, evs0, _ := extractCursorFromResp(t, emptyResp, "nextBatch")
	if len(evs0) != 0 {
		t.Fatalf("aborted txn should emit 0 events, got %d", len(evs0))
	}

	// 2. Committed transaction emits events.
	lsid2 := makeTestLSID(12)
	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "accounts"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "committed1"}}}},
		{Key: "lsid", Value: lsid2},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "bank"},
	}))
	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "lsid", Value: lsid2},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "admin"},
	}))

	moreResp := serveCommand(t, server, 1, bson.D{
		{Key: "getMore", Value: curID},
		{Key: "collection", Value: "$cmd.aggregate"},
		{Key: "$db", Value: "bank"},
	})
	_, _, evs1, _ := extractCursorFromResp(t, moreResp, "nextBatch")
	if len(evs1) != 1 {
		t.Fatalf("committed txn should emit 1 event, got %d", len(evs1))
	}
	if id, _ := evs1[0].Lookup("documentKey", "_id").StringValueOK(); id != "committed1" {
		t.Fatalf("committed txn event id=%q, want committed1", id)
	}
}

func TestMongoChangeStream_KillCursorsWakesBlockedGetMore(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)

	openResp := serveCommand(t, server, 1, bson.D{
		{Key: "aggregate", Value: "events"},
		{Key: "pipeline", Value: bson.A{
			bson.D{{Key: "$changeStream", Value: bson.D{}}},
		}},
		{Key: "cursor", Value: bson.D{}},
		{Key: "$db", Value: "app"},
	})
	cursorID, _, _, _ := extractCursorFromResp(t, openResp, "firstBatch")

	type getMoreRes struct {
		resp bson.Raw
		err  error
		dur  time.Duration
	}
	done := make(chan getMoreRes, 1)
	go func() {
		start := time.Now()
		resp, err := serveCommandResult(server, 2, bson.D{
			{Key: "getMore", Value: cursorID},
			{Key: "collection", Value: "events"},
			{Key: "maxTimeMS", Value: int32(5000)},
			{Key: "$db", Value: "app"},
		})
		done <- getMoreRes{resp: bson.Raw(resp), err: err, dur: time.Since(start)}
	}()

	time.Sleep(50 * time.Millisecond)

	killStart := time.Now()
	killDone := make(chan error, 1)
	go func() {
		_, err := serveCommandResult(server, 3, bson.D{
			{Key: "killCursors", Value: "events"},
			{Key: "cursors", Value: bson.A{cursorID}},
			{Key: "$db", Value: "app"},
		})
		killDone <- err
	}()

	select {
	case err := <-killDone:
		if err != nil {
			t.Fatalf("killCursors err: %v", err)
		}
		if elapsed := time.Since(killStart); elapsed > 500*time.Millisecond {
			t.Fatalf("killCursors blocked for %v, want <500ms", elapsed)
		}
	case <-time.After(1 * time.Second):
		t.Fatal("killCursors deadlocked while getMore was waiting")
	}

	select {
	case res := <-done:
		if res.err != nil {
			t.Fatalf("getMore transport err: %v", res.err)
		}
		if res.dur > 500*time.Millisecond {
			t.Fatalf("getMore took %v after killCursors, want <500ms", res.dur)
		}
		if okVal, ok := res.resp.Lookup("ok").DoubleOK(); !ok || okVal != 0 {
			t.Fatalf("expected error response on killed cursor, got %v", res.resp)
		}
		if code, _ := res.resp.Lookup("code").Int32OK(); code != commandCodeCursorNotFound {
			t.Fatalf("expected CursorNotFound (%d), got %d (%v)", commandCodeCursorNotFound, code, res.resp)
		}
	case <-time.After(1 * time.Second):
		t.Fatal("getMore did not wake promptly after killCursors")
	}
}

func TestMongoChangeStream_ServerCloseWakesBlockedGetMore(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)

	openResp := serveCommand(t, server, 1, bson.D{
		{Key: "aggregate", Value: "events"},
		{Key: "pipeline", Value: bson.A{
			bson.D{{Key: "$changeStream", Value: bson.D{}}},
		}},
		{Key: "cursor", Value: bson.D{}},
		{Key: "$db", Value: "app"},
	})
	cursorID, _, _, _ := extractCursorFromResp(t, openResp, "firstBatch")

	done := make(chan time.Duration, 1)
	go func() {
		start := time.Now()
		_, _ = serveCommandResult(server, 2, bson.D{
			{Key: "getMore", Value: cursorID},
			{Key: "collection", Value: "events"},
			{Key: "maxTimeMS", Value: int32(5000)},
			{Key: "$db", Value: "app"},
		})
		done <- time.Since(start)
	}()

	time.Sleep(50 * time.Millisecond)

	closeStart := time.Now()
	closeDone := make(chan error, 1)
	go func() {
		closeDone <- server.Close()
	}()

	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("server.Close err: %v", err)
		}
		if elapsed := time.Since(closeStart); elapsed > 500*time.Millisecond {
			t.Fatalf("server.Close blocked for %v, want <500ms", elapsed)
		}
	case <-time.After(1 * time.Second):
		t.Fatal("server.Close deadlocked while getMore was waiting")
	}

	select {
	case dur := <-done:
		if dur > 500*time.Millisecond {
			t.Fatalf("getMore took %v after server.Close, want <500ms", dur)
		}
	case <-time.After(1 * time.Second):
		t.Fatal("getMore did not wake promptly after server.Close")
	}
}

func TestMongoChangeStream_GetMorePropagatesExtraDrainError(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)
	mgr := server.Collections

	cs, err := mgr.Watch(context.Background(), collections.WatchOptions{
		Collection: "app.overflow",
		BufferSize: 1,
	})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	csCursor := &mongoChangeStreamCursor{
		stream: cs,
	}
	cursorID := server.nextCursorID.Add(1)
	server.cursorMu.Lock()
	server.addCursorLocked(cursorID, &serverCursor{
		ns:           "app.overflow",
		owner:        0,
		changeStream: csCursor,
		lastUsed:     time.Now(),
	})
	server.cursorMu.Unlock()

	type res struct {
		doc bson.Raw
		err error
	}
	done := make(chan res, 1)
	go func() {
		doc, handled, err := server.changeStreamGetMoreResponse(context.Background(), cursorID, "app.overflow", 0, 10, 2000, true)
		if !handled {
			done <- res{err: fmt.Errorf("not handled")}
			return
		}
		done <- res{doc: bson.Raw(doc), err: err}
	}()

	time.Sleep(30 * time.Millisecond)

	// Insert 4 documents into a BufferSize=1 stream: the first wakes Next(),
	// and the remaining 3 overflow the buffer so drainImmediateLocked returns
	// ErrChangeStreamHistoryLost as extraErr.
	_, err = mgr.CreateCollection(&collections.CollectionMeta{Name: "app.overflow"})
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("app.overflow")
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	for i := 0; i < 4; i++ {
		id := []byte(fmt.Sprintf("o-%d", i))
		doc := []byte(fmt.Sprintf(`{"_id":"o-%d"}`, i))
		if _, err := col.Insert(id, doc); err != nil {
			t.Fatalf("Insert %d: %v", i, err)
		}
	}

	select {
	case r := <-done:
		if r.err != nil {
			t.Fatalf("getMore error: %v", r.err)
		}
		if okVal, ok := r.doc.Lookup("ok").DoubleOK(); !ok || okVal != 0 {
			t.Fatalf("expected error response for extraErr overflow, got %v", r.doc)
		}
		if code, _ := r.doc.Lookup("code").Int32OK(); code != commandCodeChangeStreamHistoryLost {
			t.Fatalf("code=%d, want ChangeStreamHistoryLost (%d)", code, commandCodeChangeStreamHistoryLost)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for getMore")
	}
}

func TestMongoChangeStream_BatchBoundedByMaxMessageSize(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)
	if err := server.Collections.EnableChangeStreamHistory(64); err != nil {
		t.Fatalf("EnableChangeStreamHistory: %v", err)
	}

	// Open a change stream before inserts to capture the initial resume token.
	openResp := serveCommand(t, server, 1, bson.D{
		{Key: "aggregate", Value: "bigdocs"},
		{Key: "pipeline", Value: bson.A{bson.D{{Key: "$changeStream", Value: bson.D{}}}}},
		{Key: "cursor", Value: bson.D{}},
		{Key: "$db", Value: "app"},
	})
	cursorID, _, firstBatch, _ := extractCursorFromResp(t, openResp, "firstBatch")
	if len(firstBatch) != 0 {
		t.Fatalf("initial firstBatch len=%d, want 0", len(firstBatch))
	}

	// Insert 6 documents each with a 2 KiB payload (~12+ KiB total).
	payload := strings.Repeat("a", 2*1024)
	for i := 0; i < 6; i++ {
		resp := serveCommand(t, server, int32(10+i), bson.D{
			{Key: "insert", Value: "bigdocs"},
			{Key: "documents", Value: bson.A{
				bson.D{{Key: "_id", Value: fmt.Sprintf("d%d", i)}, {Key: "pad", Value: payload}},
			}},
			{Key: "$db", Value: "app"},
		})
		assertOK(t, resp)
		if n, _ := resp.Lookup("n").Int32OK(); n != 1 {
			t.Fatalf("insert %d n=%d, want 1 (resp=%s)", i, n, resp.String())
		}
	}

	// Bound wire message size to 10 KiB (budget = 10240 - 4096 = 6144 bytes):
	// each ~2.2 KiB event fits, 2 fit per batch, and 3 exceed the budget.
	server.MaxMessageLength = 10 * 1024

	var gotIDs []string
	var lastPostTok string
	batches := 0
	for len(gotIDs) < 6 && batches < 10 {
		gmResp := serveCommand(t, server, int32(100+batches), bson.D{
			{Key: "getMore", Value: cursorID},
			{Key: "collection", Value: "bigdocs"},
			{Key: "batchSize", Value: int32(100)},
			{Key: "$db", Value: "app"},
		})
		if len(gmResp) > int(server.maxMessageLength()) {
			t.Fatalf("batch %d response length %d exceeds maxMessageLength %d", batches, len(gmResp), server.maxMessageLength())
		}
		gotCurID, _, batch, postTok := extractCursorFromResp(t, gmResp, "nextBatch")
		if gotCurID != cursorID {
			t.Fatalf("batch %d cursorID=%d, want %d", batches, gotCurID, cursorID)
		}
		if len(batch) == 0 {
			t.Fatalf("batch %d unexpectedly empty after collecting %d/6 docs; gmResp=%s", batches, len(gotIDs), gmResp.String())
		}
		for _, ev := range batch {
			dk, ok := ev.Lookup("documentKey").DocumentOK()
			if !ok {
				t.Fatalf("missing documentKey in %v", ev)
			}
			idStr, ok := dk.Lookup("_id").StringValueOK()
			if !ok {
				t.Fatalf("missing documentKey._id in %v", ev)
			}
			gotIDs = append(gotIDs, idStr)
		}
		// postBatchResumeToken must equal the _id._data of the last event delivered in this batch.
		lastEvIDDoc, _ := batch[len(batch)-1].Lookup("_id").DocumentOK()
		wantTok, _ := lastEvIDDoc.Lookup("_data").StringValueOK()
		gotTok, _ := postTok.Lookup("_data").StringValueOK()
		if gotTok != wantTok {
			t.Fatalf("batch %d postBatchResumeToken=%q, want last delivered event token %q", batches, gotTok, wantTok)
		}
		lastPostTok = gotTok
		batches++
	}
	if batches < 2 {
		t.Fatalf("expected events to split across multiple batches, got %d batch(es)", batches)
	}
	wantIDs := []string{"d0", "d1", "d2", "d3", "d4", "d5"}
	if len(gotIDs) != len(wantIDs) {
		t.Fatalf("got %d docs (%v), want %d (%v)", len(gotIDs), gotIDs, len(wantIDs), wantIDs)
	}
	for i := range wantIDs {
		if gotIDs[i] != wantIDs[i] {
			t.Fatalf("gotIDs[%d]=%q, want %q (all=%v)", i, gotIDs[i], wantIDs[i], gotIDs)
		}
	}

	// Single oversized event must return BSONObjectTooLarge (10334) without
	// advancing lastToken past it, so a later getMore with a larger limit delivers it.
	server.MaxMessageLength = 64 * 1024
	resp := serveCommand(t, server, 200, bson.D{
		{Key: "insert", Value: "bigdocs"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "d6"}, {Key: "pad", Value: payload}},
		}},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, resp)
	if n, _ := resp.Lookup("n").Int32OK(); n != 1 {
		t.Fatalf("insert d6 n=%d, want 1 (resp=%s)", n, resp.String())
	}

	// 5 KiB maxMessageLength leaves 1024 bytes after reserve, smaller than one 2 KiB event.
	server.MaxMessageLength = 5 * 1024
	tooLargeResp := serveCommand(t, server, 201, bson.D{
		{Key: "getMore", Value: cursorID},
		{Key: "collection", Value: "bigdocs"},
		{Key: "$db", Value: "app"},
	})
	if okVal, ok := tooLargeResp.Lookup("ok").DoubleOK(); !ok || okVal != 0 {
		t.Fatalf("expected error for oversized single event, got %v", tooLargeResp)
	}
	if code, _ := tooLargeResp.Lookup("code").Int32OK(); code != 10334 {
		t.Fatalf("oversized event code=%d, want 10334 (BSONObjectTooLarge)", code)
	}

	// Restore limit and verify d6 is still delivered (not skipped) and resumes after lastPostTok.
	server.MaxMessageLength = 64 * 1024
	retryResp := serveCommand(t, server, 202, bson.D{
		{Key: "getMore", Value: cursorID},
		{Key: "collection", Value: "bigdocs"},
		{Key: "$db", Value: "app"},
	})
	_, _, retryBatch, retryTok := extractCursorFromResp(t, retryResp, "nextBatch")
	if len(retryBatch) != 1 {
		t.Fatalf("retryBatch len=%d, want 1 (d6 must not be skipped)", len(retryBatch))
	}
	dk, _ := retryBatch[0].Lookup("documentKey").DocumentOK()
	if idStr, _ := dk.Lookup("_id").StringValueOK(); idStr != "d6" {
		t.Fatalf("retryBatch[0] _id=%q, want d6", idStr)
	}
	if gotTok, _ := retryTok.Lookup("_data").StringValueOK(); gotTok == lastPostTok || gotTok == "" {
		t.Fatalf("retryTok=%q should advance past %q", gotTok, lastPostTok)
	}
}

func TestMongoChangeStream_ExplicitZeroBatchSizeEmptyFirstBatch(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)
	if err := server.Collections.EnableChangeStreamHistory(64); err != nil {
		t.Fatalf("EnableChangeStreamHistory: %v", err)
	}

	// Open a baseline stream to observe doc 1's resume token.
	baseResp := serveCommand(t, server, 1, bson.D{
		{Key: "aggregate", Value: "zbatch"},
		{Key: "pipeline", Value: bson.A{bson.D{{Key: "$changeStream", Value: bson.D{}}}}},
		{Key: "cursor", Value: bson.D{}},
		{Key: "$db", Value: "app"},
	})
	baseCurID, _, _, _ := extractCursorFromResp(t, baseResp, "firstBatch")

	for i := 1; i <= 3; i++ {
		resp := serveCommand(t, server, int32(10+i), bson.D{
			{Key: "insert", Value: "zbatch"},
			{Key: "documents", Value: bson.A{
				bson.D{{Key: "_id", Value: fmt.Sprintf("z%d", i)}},
			}},
			{Key: "$db", Value: "app"},
		})
		assertOK(t, resp)
	}

	gmBase := serveCommand(t, server, 20, bson.D{
		{Key: "getMore", Value: baseCurID},
		{Key: "collection", Value: "zbatch"},
		{Key: "batchSize", Value: int32(1)},
		{Key: "$db", Value: "app"},
	})
	_, _, baseBatch, _ := extractCursorFromResp(t, gmBase, "nextBatch")
	if len(baseBatch) != 1 {
		t.Fatalf("baseBatch len=%d, want 1", len(baseBatch))
	}
	tok1Doc, ok := baseBatch[0].Lookup("_id").DocumentOK()
	if !ok {
		t.Fatalf("missing _id in baseBatch[0]")
	}
	tok1Hex, _ := tok1Doc.Lookup("_data").StringValueOK()

	// Resume after z1 with explicit cursor: {batchSize: 0}.
	aggResp := serveCommand(t, server, 30, bson.D{
		{Key: "aggregate", Value: "zbatch"},
		{Key: "pipeline", Value: bson.A{
			bson.D{{Key: "$changeStream", Value: bson.D{
				{Key: "resumeAfter", Value: tok1Doc},
			}}},
		}},
		{Key: "cursor", Value: bson.D{{Key: "batchSize", Value: int32(0)}}},
		{Key: "$db", Value: "app"},
	})
	curID, _, firstBatch, postTok := extractCursorFromResp(t, aggResp, "firstBatch")
	if curID == 0 {
		t.Fatal("expected non-zero cursorID for explicit batchSize: 0")
	}
	if len(firstBatch) != 0 {
		t.Fatalf("firstBatch len=%d, want 0 for explicit cursor.batchSize=0", len(firstBatch))
	}
	if gotTok, _ := postTok.Lookup("_data").StringValueOK(); gotTok != tok1Hex {
		t.Fatalf("postBatchResumeToken=%q, want initial resume token %q", gotTok, tok1Hex)
	}

	// Subsequent getMore must deliver both queued replay events (z2, z3).
	gmResp := serveCommand(t, server, 31, bson.D{
		{Key: "getMore", Value: curID},
		{Key: "collection", Value: "zbatch"},
		{Key: "$db", Value: "app"},
	})
	_, _, nextBatch, _ := extractCursorFromResp(t, gmResp, "nextBatch")
	if len(nextBatch) != 2 {
		t.Fatalf("nextBatch len=%d, want 2", len(nextBatch))
	}
	dk0, _ := nextBatch[0].Lookup("documentKey").DocumentOK()
	dk1, _ := nextBatch[1].Lookup("documentKey").DocumentOK()
	id0, _ := dk0.Lookup("_id").StringValueOK()
	id1, _ := dk1.Lookup("_id").StringValueOK()
	if id0 != "z2" || id1 != "z3" {
		t.Fatalf("nextBatch IDs=[%q %q], want [z2 z3]", id0, id1)
	}
}

func TestMongoChangeStream_ProjectExcludingIDRejected(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)

	cases := []struct {
		name string
		proj bson.D
	}{
		{name: "id_zero", proj: bson.D{{Key: "_id", Value: int32(0)}, {Key: "operationType", Value: int32(1)}}},
		{name: "id_false", proj: bson.D{{Key: "_id", Value: false}, {Key: "operationType", Value: int32(1)}}},
		{name: "id_data_zero", proj: bson.D{{Key: "_id._data", Value: int32(0)}}},
	}
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resp := serveCommand(t, server, int32(500+i), bson.D{
				{Key: "aggregate", Value: "proj_items"},
				{Key: "pipeline", Value: bson.A{
					bson.D{{Key: "$changeStream", Value: bson.D{}}},
					bson.D{{Key: "$project", Value: tc.proj}},
				}},
				{Key: "cursor", Value: bson.D{}},
				{Key: "$db", Value: "app"},
			})
			assertCommandErrorCode(t, resp, commandCodeBadValue, "BadValue")
		})
	}
}

func TestMongoChangeStream_RegisterAfterCloseRejected(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)
	cmdDoc, err := marshalDocument(bson.D{
		{Key: "aggregate", Value: "closed_items"},
		{Key: "pipeline", Value: bson.A{
			bson.D{{Key: "$changeStream", Value: bson.D{}}},
		}},
		{Key: "cursor", Value: bson.D{}},
		{Key: "$db", Value: "app"},
	})
	if err != nil {
		t.Fatalf("marshalDocument: %v", err)
	}
	stageDoc, err := marshalDocument(bson.D{{Key: "$changeStream", Value: bson.D{}}})
	if err != nil {
		t.Fatalf("marshalDocument stage: %v", err)
	}
	// Simulate shutdown starting right before cursor registration.
	server.closed.Store(true)
	resp, err := server.changeStreamAggregateResponse(context.Background(), cmdDoc, []wire.Document{stageDoc}, 510)
	if err != nil {
		t.Fatalf("changeStreamAggregateResponse: %v", err)
	}
	assertCommandErrorCode(t, bson.Raw(resp), commandCodeShutdownInProgress, "ShutdownInProgress")
	if server.cursorCount.Load() != 0 {
		t.Fatalf("expected 0 registered cursors after shutdown, got %d", server.cursorCount.Load())
	}
}

func TestMongoChangeStream_EmptyBatchAdvancesPostBatchResumeToken(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)

	if err := server.Collections.EnableChangeStreamHistory(2); err != nil {
		t.Fatalf("EnableChangeStreamHistory: %v", err)
	}
	// Open a watch on quiet collection.
	aggResp := serveCommand(t, server, 520, bson.D{
		{Key: "aggregate", Value: "quiet"},
		{Key: "pipeline", Value: bson.A{
			bson.D{{Key: "$changeStream", Value: bson.D{}}},
		}},
		{Key: "cursor", Value: bson.D{}},
		{Key: "$db", Value: "app"},
	})
	curID, _, _, initTok := extractCursorFromResp(t, aggResp, "firstBatch")
	initHex, _ := initTok.Lookup("_data").StringValueOK()

	// Perform 4 writes on an unrelated collection, trimming global history past initTok.
	for i := 0; i < 4; i++ {
		insResp := serveCommand(t, server, 521, bson.D{
			{Key: "insert", Value: "noisy"},
			{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: fmt.Sprintf("n%d", i)}, {Key: "v", Value: i}}}},
			{Key: "$db", Value: "app"},
		})
		assertOK(t, insResp)
	}

	// getMore on quiet collection returns empty nextBatch, but postBatchResumeToken must advance.
	gmResp := serveCommand(t, server, 520, bson.D{
		{Key: "getMore", Value: curID},
		{Key: "collection", Value: "quiet"},
		{Key: "$db", Value: "app"},
	})
	_, _, nextBatch, postTok := extractCursorFromResp(t, gmResp, "nextBatch")
	if len(nextBatch) != 0 {
		t.Fatalf("expected empty nextBatch on quiet collection, got %d", len(nextBatch))
	}
	postHex, _ := postTok.Lookup("_data").StringValueOK()
	if postHex == initHex {
		t.Fatalf("expected postBatchResumeToken to advance beyond %q after unrelated writes", initHex)
	}

	// Resuming a new watch with postTok must succeed (not code 286 ChangeStreamHistoryLost).
	resumeResp := serveCommand(t, server, 522, bson.D{
		{Key: "aggregate", Value: "quiet"},
		{Key: "pipeline", Value: bson.A{
			bson.D{{Key: "$changeStream", Value: bson.D{
				{Key: "resumeAfter", Value: bson.D{{Key: "_data", Value: postHex}}},
			}}},
		}},
		{Key: "cursor", Value: bson.D{}},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, resumeResp)
}

func TestMongoChangeStream_CollectionDropEmitsInvalidateAndClosesCursor(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)

	// Open collection-scoped watch on app.ephem and database-scoped watch on app.
	collAgg := serveCommand(t, server, 530, bson.D{
		{Key: "aggregate", Value: "ephem"},
		{Key: "pipeline", Value: bson.A{
			bson.D{{Key: "$changeStream", Value: bson.D{}}},
		}},
		{Key: "cursor", Value: bson.D{}},
		{Key: "$db", Value: "app"},
	})
	collCurID, _, _, _ := extractCursorFromResp(t, collAgg, "firstBatch")

	dbAgg := serveCommand(t, server, 531, bson.D{
		{Key: "aggregate", Value: int32(1)},
		{Key: "pipeline", Value: bson.A{
			bson.D{{Key: "$changeStream", Value: bson.D{}}},
		}},
		{Key: "cursor", Value: bson.D{}},
		{Key: "$db", Value: "app"},
	})
	dbCurID, _, _, _ := extractCursorFromResp(t, dbAgg, "firstBatch")

	// Insert doc1, drop collection, then recreate and insert doc2.
	assertOK(t, serveCommand(t, server, 532, bson.D{
		{Key: "insert", Value: "ephem"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "d1"}}}},
		{Key: "$db", Value: "app"},
	}))
	assertOK(t, serveCommand(t, server, 532, bson.D{
		{Key: "drop", Value: "ephem"},
		{Key: "$db", Value: "app"},
	}))
	assertOK(t, serveCommand(t, server, 532, bson.D{
		{Key: "insert", Value: "ephem"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "d2"}}}},
		{Key: "$db", Value: "app"},
	}))

	// Collection-scoped watch must deliver insert(d1), drop, invalidate, and close (cursor.id == 0), never seeing d2.
	collGM := serveCommand(t, server, 530, bson.D{
		{Key: "getMore", Value: collCurID},
		{Key: "collection", Value: "ephem"},
		{Key: "$db", Value: "app"},
	})
	nextCollID, _, collBatch, _ := extractCursorFromResp(t, collGM, "nextBatch")
	if nextCollID != 0 {
		t.Fatalf("expected collection-scoped change stream cursor to close (id=0) after invalidate, got %d", nextCollID)
	}
	if len(collBatch) != 3 {
		t.Fatalf("collBatch len=%d, want 3 (insert, drop, invalidate)", len(collBatch))
	}
	op0, _ := collBatch[0].Lookup("operationType").StringValueOK()
	op1, _ := collBatch[1].Lookup("operationType").StringValueOK()
	op2, _ := collBatch[2].Lookup("operationType").StringValueOK()
	if op0 != "insert" || op1 != "drop" || op2 != "invalidate" {
		t.Fatalf("collBatch ops=[%q %q %q], want [insert drop invalidate]", op0, op1, op2)
	}

	// Database-scoped watch must remain open and observe insert(d1), drop, and insert(d2).
	dbGM := serveCommand(t, server, 531, bson.D{
		{Key: "getMore", Value: dbCurID},
		{Key: "collection", Value: "$cmd.aggregate"},
		{Key: "$db", Value: "app"},
	})
	nextDBID, _, dbBatch, _ := extractCursorFromResp(t, dbGM, "nextBatch")
	if nextDBID == 0 {
		t.Fatal("expected database-scoped change stream cursor to stay open after single collection drop")
	}
	if len(dbBatch) != 3 {
		t.Fatalf("dbBatch len=%d, want 3 (insert, drop, insert)", len(dbBatch))
	}
	dop0, _ := dbBatch[0].Lookup("operationType").StringValueOK()
	dop1, _ := dbBatch[1].Lookup("operationType").StringValueOK()
	dop2, _ := dbBatch[2].Lookup("operationType").StringValueOK()
	if dop0 != "insert" || dop1 != "drop" || dop2 != "insert" {
		t.Fatalf("dbBatch ops=[%q %q %q], want [insert drop insert]", dop0, dop1, dop2)
	}
}

func TestMongoChangeStream_DatabaseGetMoreRequiresDatabaseReadPrivilege(t *testing.T) {
	// Verify commandAuthorizationTarget treats getMore on $cmd.aggregate as
	// database-wide (empty collection), so a collection-level grant on
	// "$cmd.aggregate" can never satisfy database-level change stream getMore.
	cmdDoc, err := marshalDocument(bson.D{
		{Key: "getMore", Value: int64(1)},
		{Key: "collection", Value: "$cmd.aggregate"},
		{Key: "$db", Value: "app"},
	})
	if err != nil {
		t.Fatalf("marshalDocument: %v", err)
	}
	target, err := commandAuthorizationTarget("getMore", cmdDoc)
	if err != nil {
		t.Fatalf("commandAuthorizationTarget: %v", err)
	}
	if len(target.collectionRaw) != 0 || target.collection != "" {
		t.Fatalf("expected empty collection target for $cmd.aggregate getMore, got %q/%q", string(target.collectionRaw), target.collection)
	}
	collOnlyGrant := AuthRoleGrant{Role: AuthRoleRead, Database: "app", Collection: "$cmd.aggregate"}
	if roleAllows(collOnlyGrant, target) {
		t.Fatal("collection-scoped grant on $cmd.aggregate must NOT authorize database-level change stream getMore")
	}
	dbWideGrant := AuthRoleGrant{Role: AuthRoleRead, Database: "app"}
	if !roleAllows(dbWideGrant, target) {
		t.Fatal("database-wide read grant on app must authorize database-level change stream getMore")
	}
}

func TestMongoChangeStream_DeferredDropStillInvalidatesAndCloses(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)

	// Open collection-scoped watch on app.ephem_deferred.
	collAgg := serveCommand(t, server, 540, bson.D{
		{Key: "aggregate", Value: "ephem_deferred"},
		{Key: "pipeline", Value: bson.A{
			bson.D{{Key: "$changeStream", Value: bson.D{}}},
		}},
		{Key: "cursor", Value: bson.D{}},
		{Key: "$db", Value: "app"},
	})
	curID, _, _, _ := extractCursorFromResp(t, collAgg, "firstBatch")

	// Insert a large doc that fills the first batch budget, then drop the collection,
	// then recreate and insert a post-drop doc that must never be observed.
	payload := strings.Repeat("x", 2800)
	assertOK(t, serveCommand(t, server, 541, bson.D{
		{Key: "insert", Value: "ephem_deferred"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "d1"}, {Key: "pad", Value: payload}},
		}},
		{Key: "$db", Value: "app"},
	}))
	assertOK(t, serveCommand(t, server, 541, bson.D{
		{Key: "drop", Value: "ephem_deferred"},
		{Key: "$db", Value: "app"},
	}))
	assertOK(t, serveCommand(t, server, 541, bson.D{
		{Key: "insert", Value: "ephem_deferred"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "d2"}},
		}},
		{Key: "$db", Value: "app"},
	}))

	// 7 KiB MaxMessageLength leaves 3072 bytes after findBatchResponseReserveBytes:
	// the ~2.8 KiB insert fits alone, forcing the following drop event to be deferred.
	server.MaxMessageLength = 7 * 1024

	// Batch 1: returns only the insert event; cursor stays open.
	gm1 := serveCommand(t, server, 540, bson.D{
		{Key: "getMore", Value: curID},
		{Key: "collection", Value: "ephem_deferred"},
		{Key: "$db", Value: "app"},
	})
	id1, _, batch1, _ := extractCursorFromResp(t, gm1, "nextBatch")
	if id1 == 0 {
		t.Fatal("expected cursor to remain open after batch 1 (drop deferred)")
	}
	if len(batch1) != 1 {
		t.Fatalf("batch1 len=%d, want 1 (insert only)", len(batch1))
	}
	if op0, _ := batch1[0].Lookup("operationType").StringValueOK(); op0 != "insert" {
		t.Fatalf("batch1[0] operationType=%q, want insert", op0)
	}

	// Batch 2: returns the deferred drop + invalidate and closes the cursor (cursor.id == 0),
	// never observing d2 from the recreated collection.
	gm2 := serveCommand(t, server, 540, bson.D{
		{Key: "getMore", Value: id1},
		{Key: "collection", Value: "ephem_deferred"},
		{Key: "$db", Value: "app"},
	})
	id2, _, batch2, _ := extractCursorFromResp(t, gm2, "nextBatch")
	if id2 != 0 {
		t.Fatalf("expected cursor to close (id=0) after deferred drop + invalidate, got %d", id2)
	}
	if len(batch2) != 2 {
		t.Fatalf("batch2 len=%d, want 2 (drop, invalidate)", len(batch2))
	}
	op0, _ := batch2[0].Lookup("operationType").StringValueOK()
	op1, _ := batch2[1].Lookup("operationType").StringValueOK()
	if op0 != "drop" || op1 != "invalidate" {
		t.Fatalf("batch2 ops=[%q %q], want [drop invalidate]", op0, op1)
	}
}

func TestMongoChangeStream_ResumeFromDropTokenDeliversInvalidateAndCloses(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)
	if err := server.Collections.EnableChangeStreamHistory(64); err != nil {
		t.Fatalf("EnableChangeStreamHistory: %v", err)
	}

	// Open collection-scoped watch with batchSize: 1.
	aggResp := serveCommand(t, server, 550, bson.D{
		{Key: "aggregate", Value: "ephem_resume"},
		{Key: "pipeline", Value: bson.A{
			bson.D{{Key: "$changeStream", Value: bson.D{}}},
		}},
		{Key: "cursor", Value: bson.D{{Key: "batchSize", Value: int32(1)}}},
		{Key: "$db", Value: "app"},
	})
	curID, _, _, _ := extractCursorFromResp(t, aggResp, "firstBatch")
	if curID == 0 {
		t.Fatal("expected open cursor id")
	}

	// Insert doc, drop collection, then recreate collection and insert after_recreate.
	assertOK(t, serveCommand(t, server, 551, bson.D{
		{Key: "insert", Value: "ephem_resume"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "before_drop"}},
		}},
		{Key: "$db", Value: "app"},
	}))
	assertOK(t, serveCommand(t, server, 551, bson.D{
		{Key: "drop", Value: "ephem_resume"},
		{Key: "$db", Value: "app"},
	}))
	assertOK(t, serveCommand(t, server, 551, bson.D{
		{Key: "insert", Value: "ephem_resume"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "after_recreate"}},
		}},
		{Key: "$db", Value: "app"},
	}))

	// getMore #1 (batchSize: 1): consumes insert(before_drop).
	gm1 := serveCommand(t, server, 550, bson.D{
		{Key: "getMore", Value: curID},
		{Key: "collection", Value: "ephem_resume"},
		{Key: "batchSize", Value: int32(1)},
		{Key: "$db", Value: "app"},
	})
	id1, _, batch1, _ := extractCursorFromResp(t, gm1, "nextBatch")
	if id1 == 0 {
		t.Fatal("expected cursor to remain open after insert")
	}
	if len(batch1) != 1 {
		t.Fatalf("batch1 len=%d, want 1", len(batch1))
	}
	if op0, _ := batch1[0].Lookup("operationType").StringValueOK(); op0 != "insert" {
		t.Fatalf("batch1[0] operationType=%q, want insert", op0)
	}

	// getMore #2 (batchSize: 1): returns ONLY drop with token T_drop.
	gm2 := serveCommand(t, server, 550, bson.D{
		{Key: "getMore", Value: id1},
		{Key: "collection", Value: "ephem_resume"},
		{Key: "batchSize", Value: int32(1)},
		{Key: "$db", Value: "app"},
	})
	id2, _, batch2, _ := extractCursorFromResp(t, gm2, "nextBatch")
	if id2 == 0 {
		t.Fatal("expected cursor to remain open when invalidate is deferred by batchSize: 1")
	}
	if len(batch2) != 1 {
		t.Fatalf("batch2 len=%d, want 1 (drop only)", len(batch2))
	}
	if op0, _ := batch2[0].Lookup("operationType").StringValueOK(); op0 != "drop" {
		t.Fatalf("batch2[0] operationType=%q, want drop", op0)
	}
	dropTokDoc, ok := batch2[0].Lookup("_id").DocumentOK()
	if !ok {
		t.Fatal("drop event missing _id resume token")
	}
	dropTokHex, _ := dropTokDoc.Lookup("_data").StringValueOK()
	if dropTokHex == "" {
		t.Fatal("drop event missing _id._data")
	}

	// Close the original cursor (simulating client disconnect after receiving drop).
	assertOK(t, serveCommand(t, server, 550, bson.D{
		{Key: "killCursors", Value: "ephem_resume"},
		{Key: "cursors", Value: bson.A{id2}},
		{Key: "$db", Value: "app"},
	}))

	// Reconnect with resumeAfter: T_drop -> MUST deliver invalidate with a distinct token,
	// close the cursor (cursor.id == 0), and NEVER deliver after_recreate.
	resumeResp := serveCommand(t, server, 552, bson.D{
		{Key: "aggregate", Value: "ephem_resume"},
		{Key: "pipeline", Value: bson.A{
			bson.D{{Key: "$changeStream", Value: bson.D{
				{Key: "resumeAfter", Value: bson.D{{Key: "_data", Value: dropTokHex}}},
			}}},
		}},
		{Key: "cursor", Value: bson.D{}},
		{Key: "$db", Value: "app"},
	})
	resumeID, _, resumeBatch, _ := extractCursorFromResp(t, resumeResp, "firstBatch")
	if resumeID != 0 {
		t.Fatalf("expected resumed cursor to close (id=0) after invalidate, got %d", resumeID)
	}
	if len(resumeBatch) != 1 {
		t.Fatalf("resumeBatch len=%d, want 1 (invalidate only); got %v", len(resumeBatch), resumeBatch)
	}
	if op0, _ := resumeBatch[0].Lookup("operationType").StringValueOK(); op0 != "invalidate" {
		t.Fatalf("resumeBatch[0] operationType=%q, want invalidate", op0)
	}
	invTokDoc, ok := resumeBatch[0].Lookup("_id").DocumentOK()
	if !ok {
		t.Fatal("invalidate event missing _id resume token")
	}
	invTokHex, _ := invTokDoc.Lookup("_data").StringValueOK()
	if invTokHex == "" || invTokHex == dropTokHex {
		t.Fatalf("invalidate token %q must be non-empty and distinct from drop token %q", invTokHex, dropTokHex)
	}
}

func TestMongoChangeStream_NonBSONDocumentFormatFullDocument(t *testing.T) {
	t.Run("DocumentFormatJSON", func(t *testing.T) {
		server := newMongoCompatibilityMatrixServer(t)
		if _, err := server.Collections.CreateCollection(&collections.CollectionMeta{
			Name:    "app.json_docs",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection json_docs: %v", err)
		}

		openResp := serveCommand(t, server, 601, bson.D{
			{Key: "aggregate", Value: "json_docs"},
			{Key: "pipeline", Value: bson.A{bson.D{{Key: "$changeStream", Value: bson.D{}}}}},
			{Key: "cursor", Value: bson.D{}},
			{Key: "$db", Value: "app"},
		})
		cursorID, _, _, _ := extractCursorFromResp(t, openResp, "firstBatch")

		assertOK(t, serveCommand(t, server, 601, bson.D{
			{Key: "insert", Value: "json_docs"},
			{Key: "documents", Value: bson.A{
				bson.D{
					{Key: "_id", Value: "j1"},
					{Key: "n", Value: int32(42)},
					{Key: "big", Value: int64(9007199254740993)},
					{Key: "label", Value: "hello"},
				},
			}},
			{Key: "$db", Value: "app"},
		}))

		getMoreResp := serveCommand(t, server, 601, bson.D{
			{Key: "getMore", Value: cursorID},
			{Key: "collection", Value: "json_docs"},
			{Key: "$db", Value: "app"},
		})
		_, _, batch, _ := extractCursorFromResp(t, getMoreResp, "nextBatch")
		if len(batch) != 1 {
			t.Fatalf("expected 1 insert event, got %d", len(batch))
		}
		fullDoc, ok := batch[0].Lookup("fullDocument").DocumentOK()
		if !ok {
			t.Fatalf("expected fullDocument in JSON collection insert event: %v", batch[0])
		}
		nVal := fullDoc.Lookup("n")
		if nVal.Type != bson.TypeInt32 || nVal.Int32() != 42 {
			t.Fatalf("fullDocument.n = (%s, %v), want (int32, 42); fullDocument=%v", nVal.Type, nVal, fullDoc)
		}
		bigVal := fullDoc.Lookup("big")
		if bigVal.Type != bson.TypeInt64 || bigVal.Int64() != 9007199254740993 {
			t.Fatalf("fullDocument.big = (%s, %v), want (int64, 9007199254740993); fullDocument=%v", bigVal.Type, bigVal, fullDoc)
		}
		if label, _ := fullDoc.Lookup("label").StringValueOK(); label != "hello" {
			t.Fatalf("fullDocument.label = %q, want hello", label)
		}
	})

	t.Run("DocumentFormatTemplateV1", func(t *testing.T) {
		server := newMongoCompatibilityMatrixServer(t)
		if _, err := server.Collections.CreateCollection(&collections.CollectionMeta{
			Name:    "app.tpl_docs",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatTemplateV1},
		}); err != nil {
			t.Fatalf("CreateCollection tpl_docs: %v", err)
		}

		openResp := serveCommand(t, server, 602, bson.D{
			{Key: "aggregate", Value: "tpl_docs"},
			{Key: "pipeline", Value: bson.A{bson.D{{Key: "$changeStream", Value: bson.D{{Key: "fullDocument", Value: "updateLookup"}}}}}},
			{Key: "cursor", Value: bson.D{}},
			{Key: "$db", Value: "app"},
		})
		cursorID, _, _, _ := extractCursorFromResp(t, openResp, "firstBatch")

		assertOK(t, serveCommand(t, server, 602, bson.D{
			{Key: "insert", Value: "tpl_docs"},
			{Key: "documents", Value: bson.A{
				bson.D{
					{Key: "_id", Value: "t1"},
					{Key: "n", Value: int32(7)},
					{Key: "label", Value: "v1"},
				},
			}},
			{Key: "$db", Value: "app"},
		}))
		assertOK(t, serveCommand(t, server, 602, bson.D{
			{Key: "update", Value: "tpl_docs"},
			{Key: "updates", Value: bson.A{
				bson.D{
					{Key: "q", Value: bson.D{{Key: "_id", Value: "t1"}}},
					{Key: "u", Value: bson.D{
						{Key: "_id", Value: "t1"},
						{Key: "n", Value: int32(8)},
						{Key: "label", Value: "v2"},
					}},
				},
			}},
			{Key: "$db", Value: "app"},
		}))

		getMoreResp := serveCommand(t, server, 602, bson.D{
			{Key: "getMore", Value: cursorID},
			{Key: "collection", Value: "tpl_docs"},
			{Key: "$db", Value: "app"},
		})
		_, _, batch, _ := extractCursorFromResp(t, getMoreResp, "nextBatch")
		if len(batch) != 2 {
			t.Fatalf("expected 2 events (insert + replace), got %d", len(batch))
		}

		insDoc, ok := batch[0].Lookup("fullDocument").DocumentOK()
		if !ok {
			t.Fatalf("expected fullDocument on template-v1 insert event: %v", batch[0])
		}
		if nVal := insDoc.Lookup("n"); nVal.Type != bson.TypeInt32 || nVal.Int32() != 7 {
			t.Fatalf("insert fullDocument.n = (%s, %v), want (int32, 7); fullDocument=%v", nVal.Type, nVal, insDoc)
		}
		if label, _ := insDoc.Lookup("label").StringValueOK(); label != "v1" {
			t.Fatalf("insert fullDocument.label = %q, want v1", label)
		}

		repDoc, ok := batch[1].Lookup("fullDocument").DocumentOK()
		if !ok {
			t.Fatalf("expected fullDocument on template-v1 replace event: %v", batch[1])
		}
		if nVal := repDoc.Lookup("n"); nVal.Type != bson.TypeInt32 || nVal.Int32() != 8 {
			t.Fatalf("replace fullDocument.n = (%s, %v), want (int32, 8); fullDocument=%v", nVal.Type, nVal, repDoc)
		}
		if label, _ := repDoc.Lookup("label").StringValueOK(); label != "v2" {
			t.Fatalf("replace fullDocument.label = %q, want v2", label)
		}
	})
}

func TestMongoChangeStream_TemplateV1InsertSurvivesCollectionDrop(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)
	if err := server.Collections.EnableChangeStreamHistory(64); err != nil {
		t.Fatalf("EnableChangeStreamHistory: %v", err)
	}
	if _, err := server.Collections.CreateCollection(&collections.CollectionMeta{
		Name:    "app.tpl_drop",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatTemplateV1},
	}); err != nil {
		t.Fatalf("CreateCollection tpl_drop: %v", err)
	}

	openResp := serveCommand(t, server, 603, bson.D{
		{Key: "aggregate", Value: "tpl_drop"},
		{Key: "pipeline", Value: bson.A{bson.D{{Key: "$changeStream", Value: bson.D{}}}}},
		{Key: "cursor", Value: bson.D{{Key: "batchSize", Value: int32(1)}}},
		{Key: "$db", Value: "app"},
	})
	cursorID, _, _, _ := extractCursorFromResp(t, openResp, "firstBatch")

	// Seed a first document and consume its event to obtain a resume token before
	// the target insert + drop sequence.
	assertOK(t, serveCommand(t, server, 603, bson.D{
		{Key: "insert", Value: "tpl_drop"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "seed"}, {Key: "n", Value: int32(1)}},
		}},
		{Key: "$db", Value: "app"},
	}))
	seedMore := serveCommand(t, server, 603, bson.D{
		{Key: "getMore", Value: cursorID},
		{Key: "collection", Value: "tpl_drop"},
		{Key: "batchSize", Value: int32(1)},
		{Key: "$db", Value: "app"},
	})
	cursorID, _, seedBatch, _ := extractCursorFromResp(t, seedMore, "nextBatch")
	if len(seedBatch) != 1 {
		t.Fatalf("expected 1 seed event, got %d", len(seedBatch))
	}
	seedTokDoc, ok := seedBatch[0].Lookup("_id").DocumentOK()
	if !ok {
		t.Fatalf("expected _id resume token on seed event: %v", seedBatch[0])
	}
	seedTokHex, _ := seedTokDoc.Lookup("_data").StringValueOK()
	if seedTokHex == "" {
		t.Fatalf("expected _id._data resume token on seed event: %v", seedBatch[0])
	}

	// Insert the target template-v1 document and immediately drop the collection
	// before fetching queued events.
	assertOK(t, serveCommand(t, server, 603, bson.D{
		{Key: "insert", Value: "tpl_drop"},
		{Key: "documents", Value: bson.A{
			bson.D{
				{Key: "_id", Value: "t1"},
				{Key: "n", Value: int32(42)},
				{Key: "label", Value: "survived"},
				{Key: "nested", Value: bson.D{{Key: "k", Value: "v"}}},
			},
		}},
		{Key: "$db", Value: "app"},
	}))
	assertOK(t, serveCommand(t, server, 603, bson.D{
		{Key: "drop", Value: "tpl_drop"},
		{Key: "$db", Value: "app"},
	}))

	verifyPostDropBatch := func(t *testing.T, label string, batch []bson.Raw, nextCursorID int64) {
		t.Helper()
		if nextCursorID != 0 {
			t.Fatalf("%s: expected cursor id=0 after drop + invalidate, got %d", label, nextCursorID)
		}
		if len(batch) != 3 {
			t.Fatalf("%s: expected 3 events (insert, drop, invalidate), got %d: %v", label, len(batch), batch)
		}
		op0, _ := batch[0].Lookup("operationType").StringValueOK()
		op1, _ := batch[1].Lookup("operationType").StringValueOK()
		op2, _ := batch[2].Lookup("operationType").StringValueOK()
		if op0 != "insert" || op1 != "drop" || op2 != "invalidate" {
			t.Fatalf("%s: ops=[%q %q %q], want [insert drop invalidate]", label, op0, op1, op2)
		}
		fullDoc, ok := batch[0].Lookup("fullDocument").DocumentOK()
		if !ok {
			t.Fatalf("%s: expected fullDocument on template-v1 insert event after drop: %v", label, batch[0])
		}
		if id, _ := fullDoc.Lookup("_id").StringValueOK(); id != "t1" {
			t.Fatalf("%s: fullDocument._id = %q, want t1; fullDocument=%v", label, id, fullDoc)
		}
		if nVal := fullDoc.Lookup("n"); nVal.Type != bson.TypeInt32 || nVal.Int32() != 42 {
			t.Fatalf("%s: fullDocument.n = (%s, %v), want (int32, 42); fullDocument=%v", label, nVal.Type, nVal, fullDoc)
		}
		if lbl, _ := fullDoc.Lookup("label").StringValueOK(); lbl != "survived" {
			t.Fatalf("%s: fullDocument.label = %q, want survived; fullDocument=%v", label, lbl, fullDoc)
		}
		nested, ok := fullDoc.Lookup("nested").DocumentOK()
		if !ok {
			t.Fatalf("%s: expected fullDocument.nested document; fullDocument=%v", label, fullDoc)
		}
		if k, _ := nested.Lookup("k").StringValueOK(); k != "v" {
			t.Fatalf("%s: fullDocument.nested.k = %q, want v", label, k)
		}
	}

	// 1. Live queued delivery after drop.
	getMoreResp := serveCommand(t, server, 603, bson.D{
		{Key: "getMore", Value: cursorID},
		{Key: "collection", Value: "tpl_drop"},
		{Key: "$db", Value: "app"},
	})
	nextID, _, batch, _ := extractCursorFromResp(t, getMoreResp, "nextBatch")
	verifyPostDropBatch(t, "live_after_drop", batch, nextID)

	// 2. Persisted replay via resumeAfter from before the insert after the collection is dropped.
	resumeResp := serveCommand(t, server, 603, bson.D{
		{Key: "aggregate", Value: "tpl_drop"},
		{Key: "pipeline", Value: bson.A{bson.D{{Key: "$changeStream", Value: bson.D{
			{Key: "resumeAfter", Value: bson.D{{Key: "_data", Value: seedTokHex}}},
		}}}}},
		{Key: "cursor", Value: bson.D{}},
		{Key: "$db", Value: "app"},
	})
	resumeCursorID, _, resumeBatch, _ := extractCursorFromResp(t, resumeResp, "firstBatch")
	verifyPostDropBatch(t, "resume_after_drop", resumeBatch, resumeCursorID)
}

func TestMongoChangeStream_UpdateDescriptionSetAndUnset(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)

	// Seed one document.
	serveCommand(t, server, 701, bson.D{
		{Key: "insert", Value: "orders"},
		{Key: "documents", Value: bson.A{
			bson.D{
				{Key: "_id", Value: "ord1"},
				{Key: "status", Value: "pending"},
				{Key: "note", Value: "old-note"},
				{Key: "count", Value: int32(1)},
			},
		}},
		{Key: "$db", Value: "app"},
	})

	// Open default watcher (NO fullDocument: "updateLookup") and a second watcher
	// with a downstream $match on updateDescription.updatedFields.status.
	openDefaultResp := serveCommand(t, server, 702, bson.D{
		{Key: "aggregate", Value: "orders"},
		{Key: "pipeline", Value: bson.A{
			bson.D{{Key: "$changeStream", Value: bson.D{}}},
		}},
		{Key: "cursor", Value: bson.D{}},
		{Key: "$db", Value: "app"},
	})
	defaultCursorID, _, _, _ := extractCursorFromResp(t, openDefaultResp, "firstBatch")
	if defaultCursorID == 0 {
		t.Fatalf("expected non-zero default change stream cursor id")
	}

	openMatchResp := serveCommand(t, server, 703, bson.D{
		{Key: "aggregate", Value: "orders"},
		{Key: "pipeline", Value: bson.A{
			bson.D{{Key: "$changeStream", Value: bson.D{}}},
			bson.D{{Key: "$match", Value: bson.D{
				{Key: "updateDescription.updatedFields.status", Value: "shipped"},
			}}},
		}},
		{Key: "cursor", Value: bson.D{}},
		{Key: "$db", Value: "app"},
	})
	matchCursorID, _, _, _ := extractCursorFromResp(t, openMatchResp, "firstBatch")
	if matchCursorID == 0 {
		t.Fatalf("expected non-zero $match change stream cursor id")
	}

	// Run $set + $unset update.
	serveCommand(t, server, 704, bson.D{
		{Key: "update", Value: "orders"},
		{Key: "updates", Value: bson.A{
			bson.D{
				{Key: "q", Value: bson.D{{Key: "_id", Value: "ord1"}}},
				{Key: "u", Value: bson.D{
					{Key: "$set", Value: bson.D{
						{Key: "status", Value: "shipped"},
						{Key: "count", Value: int32(2)},
					}},
					{Key: "$unset", Value: bson.D{
						{Key: "note", Value: ""},
					}},
				}},
			},
		}},
		{Key: "$db", Value: "app"},
	})

	// 1. Default watcher receives update event with updateDescription (and no fullDocument).
	getMoreDefault := serveCommand(t, server, 702, bson.D{
		{Key: "getMore", Value: defaultCursorID},
		{Key: "collection", Value: "orders"},
		{Key: "$db", Value: "app"},
	})
	_, _, batch, _ := extractCursorFromResp(t, getMoreDefault, "nextBatch")
	if len(batch) != 1 {
		t.Fatalf("default watcher expected 1 update event, got %d: %v", len(batch), batch)
	}
	ev := batch[0]
	if op, _ := ev.Lookup("operationType").StringValueOK(); op != "update" {
		t.Fatalf("operationType=%q, want update", op)
	}
	if _, err := ev.LookupErr("fullDocument"); err == nil {
		t.Fatalf("expected default update event to omit fullDocument, got: %v", ev)
	}
	updDesc, ok := ev.Lookup("updateDescription").DocumentOK()
	if !ok {
		t.Fatalf("expected updateDescription document on update event, got: %v", ev)
	}
	updatedFields, ok := updDesc.Lookup("updatedFields").DocumentOK()
	if !ok {
		t.Fatalf("expected updateDescription.updatedFields document, got: %v", updDesc)
	}
	if st, _ := updatedFields.Lookup("status").StringValueOK(); st != "shipped" {
		t.Fatalf("updatedFields.status=%q, want shipped (updatedFields=%v)", st, updatedFields)
	}
	if cnt := updatedFields.Lookup("count"); cnt.Type != bson.TypeInt32 || cnt.Int32() != 2 {
		t.Fatalf("updatedFields.count=(%s, %v), want (int32, 2)", cnt.Type, cnt)
	}
	if _, err := updatedFields.LookupErr("_id"); err == nil {
		t.Fatalf("unchanged field _id should not be in updatedFields: %v", updatedFields)
	}
	removedArr, ok := updDesc.Lookup("removedFields").ArrayOK()
	if !ok {
		t.Fatalf("expected updateDescription.removedFields array, got: %v", updDesc)
	}
	removedVals, err := removedArr.Values()
	if err != nil {
		t.Fatalf("removedFields.Values: %v", err)
	}
	if len(removedVals) != 1 || removedVals[0].StringValue() != "note" {
		t.Fatalf("removedFields=%v, want [note]", removedVals)
	}
	truncArr, ok := updDesc.Lookup("truncatedArrays").ArrayOK()
	if !ok {
		t.Fatalf("expected updateDescription.truncatedArrays array, got: %v", updDesc)
	}
	if vals, err := truncArr.Values(); err != nil || len(vals) != 0 {
		t.Fatalf("truncatedArrays=(%v, %v), want empty array", vals, err)
	}

	// 2. Downstream $match on updateDescription.updatedFields.status matches!
	getMoreMatch := serveCommand(t, server, 703, bson.D{
		{Key: "getMore", Value: matchCursorID},
		{Key: "collection", Value: "orders"},
		{Key: "$db", Value: "app"},
	})
	_, _, matchBatch, _ := extractCursorFromResp(t, getMoreMatch, "nextBatch")
	if len(matchBatch) != 1 {
		t.Fatalf("$match watcher expected 1 matched update event, got %d: %v", len(matchBatch), matchBatch)
	}
	if op, _ := matchBatch[0].Lookup("operationType").StringValueOK(); op != "update" {
		t.Fatalf("matched event operationType=%q, want update", op)
	}
}

func TestMongoChangeStream_UpdateLookupDeletedDocumentEmitsNull(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)

	// Seed one document.
	serveCommand(t, server, 801, bson.D{
		{Key: "insert", Value: "orders_lookup_del"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "o1"}, {Key: "status", Value: "pending"}},
		}},
		{Key: "$db", Value: "app"},
	})

	// Stream 1: updateLookup without downstream filter.
	openResp1 := serveCommand(t, server, 802, bson.D{
		{Key: "aggregate", Value: "orders_lookup_del"},
		{Key: "pipeline", Value: bson.A{
			bson.D{{Key: "$changeStream", Value: bson.D{{Key: "fullDocument", Value: "updateLookup"}}}},
		}},
		{Key: "cursor", Value: bson.D{}},
		{Key: "$db", Value: "app"},
	})
	cursorID1, _, _, _ := extractCursorFromResp(t, openResp1, "firstBatch")

	// Stream 2: updateLookup with downstream fullDocument.status filter (must NOT match deleted doc).
	openResp2 := serveCommand(t, server, 803, bson.D{
		{Key: "aggregate", Value: "orders_lookup_del"},
		{Key: "pipeline", Value: bson.A{
			bson.D{{Key: "$changeStream", Value: bson.D{{Key: "fullDocument", Value: "updateLookup"}}}},
			bson.D{{Key: "$match", Value: bson.D{{Key: "fullDocument.status", Value: "shipped"}}}},
		}},
		{Key: "cursor", Value: bson.D{}},
		{Key: "$db", Value: "app"},
	})
	cursorID2, _, _, _ := extractCursorFromResp(t, openResp2, "firstBatch")

	// Update then immediately delete before either watcher polls.
	serveCommand(t, server, 804, bson.D{
		{Key: "update", Value: "orders_lookup_del"},
		{Key: "updates", Value: bson.A{
			bson.D{
				{Key: "q", Value: bson.D{{Key: "_id", Value: "o1"}}},
				{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "status", Value: "shipped"}}}}},
			},
		}},
		{Key: "$db", Value: "app"},
	})
	serveCommand(t, server, 805, bson.D{
		{Key: "delete", Value: "orders_lookup_del"},
		{Key: "deletes", Value: bson.A{
			bson.D{
				{Key: "q", Value: bson.D{{Key: "_id", Value: "o1"}}},
				{Key: "limit", Value: int32(1)},
			},
		}},
		{Key: "$db", Value: "app"},
	})

	// Poll Stream 1: update event must emit explicit BSON null fullDocument and intact updateDescription.
	gm1 := serveCommand(t, server, 802, bson.D{
		{Key: "getMore", Value: cursorID1},
		{Key: "collection", Value: "orders_lookup_del"},
		{Key: "$db", Value: "app"},
	})
	_, _, batch1, _ := extractCursorFromResp(t, gm1, "nextBatch")
	if len(batch1) < 2 {
		t.Fatalf("expected update and delete events, got %d", len(batch1))
	}
	updEv := batch1[0]
	if op, _ := updEv.Lookup("operationType").StringValueOK(); op != "update" {
		t.Fatalf("expected update event first, got %q", op)
	}
	fdVal := updEv.Lookup("fullDocument")
	if fdVal.Type != bson.TypeNull {
		t.Fatalf("expected fullDocument to be BSON null after delete, got type=%v", fdVal.Type)
	}
	updStatus := updEv.Lookup("updateDescription", "updatedFields", "status")
	if updStatus.Type != bson.TypeString || updStatus.StringValue() != "shipped" {
		t.Fatalf("expected updateDescription.updatedFields.status=shipped, got %v", updStatus)
	}

	// Poll Stream 2: downstream fullDocument.status == "shipped" filter must NOT match.
	gm2 := serveCommand(t, server, 803, bson.D{
		{Key: "getMore", Value: cursorID2},
		{Key: "collection", Value: "orders_lookup_del"},
		{Key: "$db", Value: "app"},
	})
	_, _, batch2, _ := extractCursorFromResp(t, gm2, "nextBatch")
	if len(batch2) != 0 {
		t.Fatalf("expected 0 matching events for fullDocument.status filter after delete, got %d", len(batch2))
	}
}

func TestMongoChangeStream_UpdateDescriptionNestedPaths(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)

	serveCommand(t, server, 901, bson.D{
		{Key: "insert", Value: "nested_orders"},
		{Key: "documents", Value: bson.A{
			bson.D{
				{Key: "_id", Value: "n1"},
				{Key: "a", Value: bson.D{
					{Key: "b", Value: int32(1)},
					{Key: "c", Value: int32(2)},
				}},
			},
		}},
		{Key: "$db", Value: "app"},
	})

	openResp := serveCommand(t, server, 902, bson.D{
		{Key: "aggregate", Value: "nested_orders"},
		{Key: "pipeline", Value: bson.A{
			bson.D{{Key: "$changeStream", Value: bson.D{}}},
		}},
		{Key: "cursor", Value: bson.D{}},
		{Key: "$db", Value: "app"},
	})
	cursorID, _, _, _ := extractCursorFromResp(t, openResp, "firstBatch")

	// Nested $unset on a.b and nested $set on a.c.
	serveCommand(t, server, 903, bson.D{
		{Key: "update", Value: "nested_orders"},
		{Key: "updates", Value: bson.A{
			bson.D{
				{Key: "q", Value: bson.D{{Key: "_id", Value: "n1"}}},
				{Key: "u", Value: bson.D{
					{Key: "$unset", Value: bson.D{{Key: "a.b", Value: ""}}},
					{Key: "$set", Value: bson.D{{Key: "a.c", Value: int32(9)}}},
				}},
			},
		}},
		{Key: "$db", Value: "app"},
	})

	gm := serveCommand(t, server, 902, bson.D{
		{Key: "getMore", Value: cursorID},
		{Key: "collection", Value: "nested_orders"},
		{Key: "maxTimeMS", Value: int32(0)},
		{Key: "$db", Value: "app"},
	})
	_, _, batch, _ := extractCursorFromResp(t, gm, "nextBatch")
	if len(batch) != 1 {
		t.Fatalf("expected 1 update event, got %d", len(batch))
	}
	updDesc := batch[0].Lookup("updateDescription").Document()
	updFields := updDesc.Lookup("updatedFields").Document()
	acVal := updFields.Lookup("a.c")
	if acVal.Type != bson.TypeInt32 || acVal.Int32() != 9 {
		t.Fatalf("expected updatedFields[a.c]=9, got %v (full updatedFields=%v)", acVal, updFields)
	}
	if aVal := updFields.Lookup("a"); aVal.Type != bson.Type(0) {
		t.Fatalf("expected no coarse top-level updatedFields[a], got %v", aVal)
	}
	removedArr, ok := updDesc.Lookup("removedFields").ArrayOK()
	if !ok {
		t.Fatalf("expected removedFields array, got %v", updDesc)
	}
	vals, err := removedArr.Values()
	if err != nil {
		t.Fatalf("removedFields.Values: %v", err)
	}
	if len(vals) != 1 || vals[0].StringValue() != "a.b" {
		t.Fatalf("expected removedFields=[a.b], got %v", vals)
	}
}

func TestMongoChangeStream_GetMoreDefaultAwaitWhenMaxTimeMSOmitted(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)

	openResp := serveCommand(t, server, 910, bson.D{
		{Key: "aggregate", Value: "await_default"},
		{Key: "pipeline", Value: bson.A{
			bson.D{{Key: "$changeStream", Value: bson.D{}}},
		}},
		{Key: "cursor", Value: bson.D{}},
		{Key: "$db", Value: "app"},
	})
	cursorID, _, _, _ := extractCursorFromResp(t, openResp, "firstBatch")

	// Trigger an insert 120ms later while getMore (with maxTimeMS omitted) is awaiting.
	go func() {
		time.Sleep(120 * time.Millisecond)
		serveCommand(t, server, 911, bson.D{
			{Key: "insert", Value: "await_default"},
			{Key: "documents", Value: bson.A{
				bson.D{{Key: "_id", Value: "w1"}},
			}},
			{Key: "$db", Value: "app"},
		})
	}()

	start := time.Now()
	gm := serveCommand(t, server, 910, bson.D{
		{Key: "getMore", Value: cursorID},
		{Key: "collection", Value: "await_default"},
		{Key: "$db", Value: "app"},
	})
	elapsed := time.Since(start)
	_, _, batch, _ := extractCursorFromResp(t, gm, "nextBatch")
	if len(batch) != 1 {
		t.Fatalf("expected default-await getMore to receive delayed insert, got %d events in %v", len(batch), elapsed)
	}
	if elapsed < 80*time.Millisecond {
		t.Fatalf("expected getMore to await delayed insert, returned too fast in %v", elapsed)
	}
}

func TestMongoChangeStream_DropDatabaseInvalidatesDBWideStream(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)

	serveCommand(t, server, 951, bson.D{
		{Key: "insert", Value: "items"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "i1"}},
		}},
		{Key: "$db", Value: "dropdb_test"},
	})

	// Open database-wide change stream (aggregate: 1).
	openResp := serveCommand(t, server, 952, bson.D{
		{Key: "aggregate", Value: int32(1)},
		{Key: "pipeline", Value: bson.A{
			bson.D{{Key: "$changeStream", Value: bson.D{}}},
		}},
		{Key: "cursor", Value: bson.D{}},
		{Key: "$db", Value: "dropdb_test"},
	})
	cursorID, _, _, _ := extractCursorFromResp(t, openResp, "firstBatch")
	if cursorID == 0 {
		t.Fatalf("expected non-zero DB-wide change stream cursor id")
	}

	// Drop the database.
	serveCommand(t, server, 953, bson.D{
		{Key: "dropDatabase", Value: int32(1)},
		{Key: "$db", Value: "dropdb_test"},
	})

	// Recreate the database & insert a new document; the invalidated DB-wide stream must NOT see it.
	serveCommand(t, server, 954, bson.D{
		{Key: "insert", Value: "items"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "after-recreate"}},
		}},
		{Key: "$db", Value: "dropdb_test"},
	})

	gm := serveCommand(t, server, 952, bson.D{
		{Key: "getMore", Value: cursorID},
		{Key: "collection", Value: "$cmd.aggregate"},
		{Key: "maxTimeMS", Value: int32(0)},
		{Key: "$db", Value: "dropdb_test"},
	})
	nextID, _, batch, _ := extractCursorFromResp(t, gm, "nextBatch")
	if nextID != 0 {
		t.Fatalf("expected DB-wide cursor to terminate with id=0 after dropDatabase, got id=%d", nextID)
	}
	ops := make([]string, 0, len(batch))
	for _, ev := range batch {
		op, _ := ev.Lookup("operationType").StringValueOK()
		ops = append(ops, op)
	}
	if len(ops) < 3 || ops[len(ops)-2] != "dropDatabase" || ops[len(ops)-1] != "invalidate" {
		t.Fatalf("expected batch ending with [dropDatabase, invalidate], got %v", ops)
	}
	// Verify dropDatabase event has ns.db == "dropdb_test" and no ns.coll.
	ddbEv := batch[len(batch)-2]
	dbVal, ok := ddbEv.Lookup("ns", "db").StringValueOK()
	if !ok || dbVal != "dropdb_test" {
		t.Fatalf("expected dropDatabase ns.db=dropdb_test, got %q (ok=%v)", dbVal, ok)
	}
	if collVal := ddbEv.Lookup("ns", "coll"); collVal.Type != bson.Type(0) {
		t.Fatalf("expected dropDatabase event to omit ns.coll, got %v", collVal)
	}
}

func TestMongoChangeStream_TransactionUpdateEmitsUpdateWithDescription(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)

	serveCommand(t, server, 960, bson.D{
		{Key: "insert", Value: "txn_orders"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "u1"}, {Key: "status", Value: "pending"}, {Key: "note", Value: "old"}},
			bson.D{{Key: "_id", Value: "r1"}, {Key: "status", Value: "pending"}},
		}},
		{Key: "$db", Value: "app"},
	})

	openResp := serveCommand(t, server, 961, bson.D{
		{Key: "aggregate", Value: "txn_orders"},
		{Key: "pipeline", Value: bson.A{
			bson.D{{Key: "$changeStream", Value: bson.D{}}},
		}},
		{Key: "cursor", Value: bson.D{}},
		{Key: "$db", Value: "app"},
	})
	cursorID, _, _, _ := extractCursorFromResp(t, openResp, "firstBatch")

	lsid := bson.D{{Key: "id", Value: bson.Binary{Subtype: 4, Data: []byte("0123456789abcdef")}}}
	// Start transaction with an operator $set/$unset update on u1.
	serveCommand(t, server, 962, bson.D{
		{Key: "update", Value: "txn_orders"},
		{Key: "updates", Value: bson.A{
			bson.D{
				{Key: "q", Value: bson.D{{Key: "_id", Value: "u1"}}},
				{Key: "u", Value: bson.D{
					{Key: "$set", Value: bson.D{{Key: "status", Value: "shipped"}}},
					{Key: "$unset", Value: bson.D{{Key: "note", Value: ""}}},
				}},
			},
		}},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "app"},
	})
	// Also stage a full-document replace on r1 in the same transaction.
	serveCommand(t, server, 962, bson.D{
		{Key: "update", Value: "txn_orders"},
		{Key: "updates", Value: bson.A{
			bson.D{
				{Key: "q", Value: bson.D{{Key: "_id", Value: "r1"}}},
				{Key: "u", Value: bson.D{{Key: "_id", Value: "r1"}, {Key: "status", Value: "replaced"}}},
			},
		}},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "app"},
	})
	serveCommand(t, server, 962, bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "admin"},
	})

	gm := serveCommand(t, server, 961, bson.D{
		{Key: "getMore", Value: cursorID},
		{Key: "collection", Value: "txn_orders"},
		{Key: "maxTimeMS", Value: int32(0)},
		{Key: "$db", Value: "app"},
	})
	_, _, batch, _ := extractCursorFromResp(t, gm, "nextBatch")
	if len(batch) != 2 {
		t.Fatalf("expected 2 transactional events (replace r1 + update u1), got %d", len(batch))
	}
	var sawUpdate, sawReplace bool
	for _, ev := range batch {
		op, _ := ev.Lookup("operationType").StringValueOK()
		id, _ := ev.Lookup("documentKey", "_id").StringValueOK()
		switch id {
		case "u1":
			if op != "update" {
				t.Fatalf("u1 operationType=%q, want update", op)
			}
			updDesc := ev.Lookup("updateDescription").Document()
			stVal := updDesc.Lookup("updatedFields", "status")
			if stVal.Type != bson.TypeString || stVal.StringValue() != "shipped" {
				t.Fatalf("u1 updatedFields.status=%v, want shipped", stVal)
			}
			remArr, ok := updDesc.Lookup("removedFields").ArrayOK()
			if !ok {
				t.Fatalf("u1 missing removedFields")
			}
			vals, _ := remArr.Values()
			if len(vals) != 1 || vals[0].StringValue() != "note" {
				t.Fatalf("u1 removedFields=%v, want [note]", vals)
			}
			sawUpdate = true
		case "r1":
			if op != "replace" {
				t.Fatalf("r1 operationType=%q, want replace", op)
			}
			sawReplace = true
		}
	}
	if !sawUpdate || !sawReplace {
		t.Fatalf("expected both update and replace events, sawUpdate=%v sawReplace=%v", sawUpdate, sawReplace)
	}
}
