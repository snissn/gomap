package mongogateway

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/snissn/gomap/TreeDB/collections"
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
	if nextID != cursorID {
		t.Fatalf("cursor id changed: %d vs %d", nextID, cursorID)
	}
	if len(postTok) == 0 {
		t.Fatal("expected postBatchResumeToken")
	}
	if len(events) != 4 {
		t.Fatalf("expected 4 events (insert, update, delete, drop), got %d: %v", len(events), events)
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
		doc, handled, err := server.changeStreamGetMoreResponse(context.Background(), cursorID, "app.overflow", 0, 10, 2000)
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
