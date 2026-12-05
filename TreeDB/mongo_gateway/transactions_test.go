package mongogateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/mongo_gateway/wire"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func makeTestLSID(b byte) bson.D {
	id := make([]byte, 16)
	id[0] = b
	id[15] = b
	return bson.D{{Key: "id", Value: bson.Binary{Subtype: 4, Data: id}}}
}

func assertCommandErrorCode(t *testing.T, resp bson.Raw, wantCode int32, wantCodeName string) {
	t.Helper()
	if okVal, ok := resp.Lookup("ok").DoubleOK(); ok && okVal == 1 {
		t.Fatalf("expected command error %d (%s), got ok=1: %v", wantCode, wantCodeName, resp)
	}
	code, ok := resp.Lookup("code").Int32OK()
	if !ok || code != wantCode {
		t.Fatalf("error code=%d (ok=%v), want %d (%s); resp=%v", code, ok, wantCode, wantCodeName, resp)
	}
	if wantCodeName != "" {
		codeName, _ := resp.Lookup("codeName").StringValueOK()
		if codeName != wantCodeName {
			t.Fatalf("error codeName=%q, want %q; resp=%v", codeName, wantCodeName, resp)
		}
	}
}

func TestMongoTxn_MultiDocMultiCollectionCommitAndReadYourOwnWrites(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)

	// Seed initial accounts.
	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "accounts"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "a1"}, {Key: "bal", Value: int64(100)}},
			bson.D{{Key: "_id", Value: "a2"}, {Key: "bal", Value: int64(50)}},
			bson.D{{Key: "_id", Value: "a3"}, {Key: "bal", Value: int64(10)}},
		}},
		{Key: "$db", Value: "bank"},
	}))

	lsid := makeTestLSID(1)
	txnNum := int64(1)

	// 1. Start txn with update on a1 (-25).
	resp2 := serveCommand(t, server, 2, bson.D{
		{Key: "update", Value: "accounts"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "_id", Value: "a1"}}},
			{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "bal", Value: int64(-25)}}}}},
		}}},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: txnNum},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "bank"},
	})
	assertOK(t, resp2)

	// 2. findAndModify on a2 (+25, return new image).
	famResp := serveCommand(t, server, 3, bson.D{
		{Key: "findAndModify", Value: "accounts"},
		{Key: "query", Value: bson.D{{Key: "_id", Value: "a2"}}},
		{Key: "update", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "bal", Value: int64(25)}}}}},
		{Key: "new", Value: true},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: txnNum},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "bank"},
	})
	assertOK(t, famResp)
	if bal, _ := famResp.Lookup("value", "bal").AsInt64OK(); bal != 75 {
		t.Fatalf("findAndModify new bal=%d, want 75", bal)
	}

	// 3. Delete a3.
	delResp := serveCommand(t, server, 4, bson.D{
		{Key: "delete", Value: "accounts"},
		{Key: "deletes", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "_id", Value: "a3"}}},
			{Key: "limit", Value: int32(1)},
		}}},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: txnNum},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "bank"},
	})
	assertOK(t, delResp)
	if n, _ := delResp.Lookup("n").AsInt64OK(); n != 1 {
		t.Fatalf("txn delete n=%d, want 1", n)
	}

	// 4. Insert into second collection (ledger).
	assertOK(t, serveCommand(t, server, 5, bson.D{
		{Key: "insert", Value: "ledger"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "l1"}, {Key: "from", Value: "a1"}, {Key: "to", Value: "a2"}, {Key: "amount", Value: int64(25)}},
		}},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: txnNum},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "bank"},
	}))

	// 5. Read-your-own-writes via find inside txn.
	inTxnFind := serveCommand(t, server, 6, bson.D{
		{Key: "find", Value: "accounts"},
		{Key: "filter", Value: bson.D{{Key: "_id", Value: "a1"}}},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: txnNum},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "bank"},
	})
	assertOK(t, inTxnFind)
	inBatch := cursorFirstBatch(t, inTxnFind)
	if len(inBatch) != 1 {
		t.Fatalf("in-txn find len=%d, want 1", len(inBatch))
	}
	if bal, _ := inBatch[0].Lookup("bal").AsInt64OK(); bal != 75 {
		t.Fatalf("in-txn a1 bal=%d, want 75", bal)
	}

	// 6. Read-your-own-writes via aggregate inside txn.
	inTxnAgg := serveCommand(t, server, 7, bson.D{
		{Key: "aggregate", Value: "accounts"},
		{Key: "pipeline", Value: bson.A{
			bson.D{{Key: "$match", Value: bson.D{{Key: "bal", Value: int64(75)}}}},
			bson.D{{Key: "$sort", Value: bson.D{{Key: "_id", Value: int32(1)}}}},
		}},
		{Key: "cursor", Value: bson.D{}},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: txnNum},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "bank"},
	})
	assertOK(t, inTxnAgg)
	aggBatch := cursorFirstBatch(t, inTxnAgg)
	assertBatchIDs(t, aggBatch, []string{"a1", "a2"})

	// 7. External reader must NOT see uncommitted writes.
	extFind := serveCommand(t, server, 8, bson.D{
		{Key: "find", Value: "accounts"},
		{Key: "filter", Value: bson.D{{Key: "_id", Value: "a1"}}},
		{Key: "$db", Value: "bank"},
	})
	assertOK(t, extFind)
	if bal, _ := cursorFirstBatch(t, extFind)[0].Lookup("bal").AsInt64OK(); bal != 100 {
		t.Fatalf("external a1 bal before commit=%d, want 100", bal)
	}
	extLedger := serveCommand(t, server, 9, bson.D{
		{Key: "find", Value: "ledger"},
		{Key: "filter", Value: bson.D{{Key: "_id", Value: "l1"}}},
		{Key: "$db", Value: "bank"},
	})
	assertOK(t, extLedger)
	if len(cursorFirstBatch(t, extLedger)) != 0 {
		t.Fatalf("external ledger before commit should be empty")
	}

	// 8. Commit transaction on admin DB.
	assertOK(t, serveCommand(t, server, 10, bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: txnNum},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "admin"},
	}))

	// 9. External reader now sees all committed mutations.
	extFindAfter := serveCommand(t, server, 11, bson.D{
		{Key: "find", Value: "accounts"},
		{Key: "sort", Value: bson.D{{Key: "_id", Value: int32(1)}}},
		{Key: "$db", Value: "bank"},
	})
	assertOK(t, extFindAfter)
	afterBatch := cursorFirstBatch(t, extFindAfter)
	assertBatchIDs(t, afterBatch, []string{"a1", "a2"})
	if bal, _ := afterBatch[0].Lookup("bal").AsInt64OK(); bal != 75 {
		t.Fatalf("external a1 bal after commit=%d, want 75", bal)
	}
	if bal, _ := afterBatch[1].Lookup("bal").AsInt64OK(); bal != 75 {
		t.Fatalf("external a2 bal after commit=%d, want 75", bal)
	}
	extLedgerAfter := serveCommand(t, server, 12, bson.D{
		{Key: "find", Value: "ledger"},
		{Key: "filter", Value: bson.D{{Key: "_id", Value: "l1"}}},
		{Key: "$db", Value: "bank"},
	})
	assertOK(t, extLedgerAfter)
	assertBatchIDs(t, cursorFirstBatch(t, extLedgerAfter), []string{"l1"})
}

func TestMongoTxn_AbortAndRetryIdempotency(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)

	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "items"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "i1"}, {Key: "v", Value: int64(1)}}}},
		{Key: "$db", Value: "app"},
	}))

	lsid := makeTestLSID(2)

	// Txn 1: stage update + abort + idempotent retry of abortTransaction.
	assertOK(t, serveCommand(t, server, 2, bson.D{
		{Key: "update", Value: "items"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "_id", Value: "i1"}}},
			{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "v", Value: int64(99)}}}}},
		}}},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "app"},
	}))
	assertOK(t, serveCommand(t, server, 3, bson.D{
		{Key: "abortTransaction", Value: int32(1)},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "admin"},
	}))
	// Retry abortTransaction -> idempotent ok=1.
	assertOK(t, serveCommand(t, server, 4, bson.D{
		{Key: "abortTransaction", Value: int32(1)},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "admin"},
	}))
	// commitTransaction after abort -> NoSuchTransaction (251).
	assertCommandErrorCode(t, serveCommand(t, server, 5, bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "admin"},
	}), 251, "NoSuchTransaction")

	// Verify rollback.
	found := serveCommand(t, server, 6, bson.D{
		{Key: "find", Value: "items"},
		{Key: "filter", Value: bson.D{{Key: "_id", Value: "i1"}}},
		{Key: "$db", Value: "app"},
	})
	if v, _ := cursorFirstBatch(t, found)[0].Lookup("v").AsInt64OK(); v != 1 {
		t.Fatalf("i1.v after abort=%d, want 1", v)
	}

	// Txn 2: commit + idempotent retry of commitTransaction.
	assertOK(t, serveCommand(t, server, 7, bson.D{
		{Key: "update", Value: "items"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "_id", Value: "i1"}}},
			{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "v", Value: int64(10)}}}}},
		}}},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(2)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "app"},
	}))
	assertOK(t, serveCommand(t, server, 8, bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(2)},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "admin"},
	}))
	// Retry commitTransaction -> returns cached ok=1 without re-applying +10.
	assertOK(t, serveCommand(t, server, 9, bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(2)},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "admin"},
	}))
	// abortTransaction after commit -> TransactionCommitted (256).
	assertCommandErrorCode(t, serveCommand(t, server, 10, bson.D{
		{Key: "abortTransaction", Value: int32(1)},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(2)},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "admin"},
	}), 256, "TransactionCommitted")

	found = serveCommand(t, server, 11, bson.D{
		{Key: "find", Value: "items"},
		{Key: "filter", Value: bson.D{{Key: "_id", Value: "i1"}}},
		{Key: "$db", Value: "app"},
	})
	if v, _ := cursorFirstBatch(t, found)[0].Lookup("v").AsInt64OK(); v != 11 {
		t.Fatalf("i1.v after retried commit=%d, want 11", v)
	}
}

func TestMongoTxn_WriteConflictMapsTo112TransientTransactionError(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)

	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "accounts"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "a1"}, {Key: "bal", Value: int64(100)}}}},
		{Key: "$db", Value: "bank"},
	}))

	lsid1 := makeTestLSID(11)
	lsid2 := makeTestLSID(22)

	// Both sessions start transactions and modify a1.
	assertOK(t, serveCommand(t, server, 2, bson.D{
		{Key: "update", Value: "accounts"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "_id", Value: "a1"}}},
			{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "bal", Value: int64(80)}}}}},
		}}},
		{Key: "lsid", Value: lsid1},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "bank"},
	}))
	assertOK(t, serveCommand(t, server, 3, bson.D{
		{Key: "update", Value: "accounts"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "_id", Value: "a1"}}},
			{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "bal", Value: int64(60)}}}}},
		}}},
		{Key: "lsid", Value: lsid2},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "bank"},
	}))
	// Session 2 also inserts into ledger (must NOT be committed on conflict!).
	assertOK(t, serveCommand(t, server, 4, bson.D{
		{Key: "insert", Value: "ledger"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "conflict_l1"}}}},
		{Key: "lsid", Value: lsid2},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "bank"},
	}))

	// Session 1 commits cleanly.
	assertOK(t, serveCommand(t, server, 5, bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "lsid", Value: lsid1},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "admin"},
	}))

	// Session 2 commits -> WriteConflict (112) with TransientTransactionError label.
	conflictResp := serveCommand(t, server, 6, bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "lsid", Value: lsid2},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "admin"},
	})
	assertCommandErrorCode(t, conflictResp, 112, "WriteConflict")
	labelsArr, ok := conflictResp.Lookup("errorLabels").ArrayOK()
	if !ok {
		t.Fatalf("expected errorLabels array on WriteConflict, got: %v", conflictResp)
	}
	vals, err := labelsArr.Values()
	if err != nil || len(vals) == 0 {
		t.Fatalf("expected non-empty errorLabels, err=%v", err)
	}
	if lbl, _ := vals[0].StringValueOK(); lbl != "TransientTransactionError" {
		t.Fatalf("errorLabels[0]=%q, want TransientTransactionError", lbl)
	}

	// Verify zero partial mutations from session 2.
	extLedger := serveCommand(t, server, 7, bson.D{
		{Key: "find", Value: "ledger"},
		{Key: "filter", Value: bson.D{{Key: "_id", Value: "conflict_l1"}}},
		{Key: "$db", Value: "bank"},
	})
	assertOK(t, extLedger)
	if len(cursorFirstBatch(t, extLedger)) != 0 {
		t.Fatalf("ledger/conflict_l1 should not exist after WriteConflict")
	}
}

func TestMongoTxn_EndSessionsAbortsOpenTxnAndRejectsMalformed(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)

	lsid := makeTestLSID(33)
	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "docs"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "d1"}}}},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "app"},
	}))

	// Duplicate startTransaction on already-active txn -> rejected.
	assertCommandError(t, serveCommand(t, server, 2, bson.D{
		{Key: "insert", Value: "docs"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "d2"}}}},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "app"},
	}), "BadValue")

	// endSessions aborts the open transaction.
	assertOK(t, serveCommand(t, server, 3, bson.D{
		{Key: "endSessions", Value: bson.A{lsid}},
		{Key: "$db", Value: "admin"},
	}))

	// commitTransaction after endSessions -> NoSuchTransaction (251).
	assertCommandErrorCode(t, serveCommand(t, server, 4, bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "admin"},
	}), 251, "NoSuchTransaction")

	// Verify d1 was never committed.
	found := serveCommand(t, server, 5, bson.D{
		{Key: "find", Value: "docs"},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, found)
	if len(cursorFirstBatch(t, found)) != 0 {
		t.Fatalf("expected 0 docs after endSessions abort")
	}

	// Malformed header: autocommit: false without lsid/txnNumber -> BadValue.
	assertCommandError(t, serveCommand(t, server, 6, bson.D{
		{Key: "insert", Value: "docs"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "bad"}}}},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "app"},
	}), "BadValue")

	// DDL inside transaction -> BadValue.
	assertCommandError(t, serveCommand(t, server, 7, bson.D{
		{Key: "drop", Value: "docs"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(2)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "app"},
	}), "BadValue")
}

func BenchmarkRetryWriteCacheReplay(b *testing.B) {
	cache := newRetryWriteCache()
	cmd, err := marshalDocument(bson.D{
		{Key: "insert", Value: "docs"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "d1"}}}},
		{Key: "lsid", Value: makeTestLSID(7)},
		{Key: "txnNumber", Value: int64(42)},
		{Key: "$db", Value: "app"},
	})
	if err != nil {
		b.Fatalf("marshal cmd: %v", err)
	}
	reply, err := marshalDocument(bson.D{{Key: "n", Value: int32(1)}, {Key: "ok", Value: 1.0}})
	if err != nil {
		b.Fatalf("marshal reply: %v", err)
	}
	key, ok := extractRetryWriteKey(cmd)
	if !ok {
		b.Fatal("expected retry write key")
	}
	slot, _, hit := cache.Reserve(key)
	if hit {
		b.Fatal("unexpected initial hit")
	}
	cache.Complete(key, slot, reply)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if hasTransactionMarkersFast(cmd) {
			b.Fatal("unexpected txn markers")
		}
		k, ok := extractRetryWriteKey(cmd)
		if !ok {
			b.Fatal("missing retry key")
		}
		_, cached, hit := cache.Reserve(k)
		if !hit || len(cached) == 0 {
			b.Fatal("expected cache hit")
		}
	}
}

func TestMongoTxn_UpsertDefaultJSONCollection(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)

	// Create collection with empty DocumentFormat (defaults to JSON).
	if _, err := server.Collections.CreateCollection(&collections.CollectionMeta{
		Name: "app.default_json",
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := server.Collections.OpenCollection("app.default_json")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	lsid := makeTestLSID(0x41)
	resp := serveCommand(t, server, 1, bson.D{
		{Key: "update", Value: "default_json"},
		{Key: "updates", Value: bson.A{
			bson.D{
				{Key: "q", Value: bson.D{{Key: "_id", Value: "u1"}}},
				{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "name", Value: "alice"}}}}},
				{Key: "upsert", Value: true},
			},
		}},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "app"},
	})
	if okVal, _ := resp.Lookup("ok").DoubleOK(); okVal != 1 {
		t.Fatalf("update upsert failed: %v", resp)
	}

	resp = serveCommand(t, server, 1, bson.D{
		{Key: "findAndModify", Value: "default_json"},
		{Key: "query", Value: bson.D{{Key: "_id", Value: "u2"}}},
		{Key: "update", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "name", Value: "bob"}}}}},
		{Key: "upsert", Value: true},
		{Key: "new", Value: true},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "app"},
	})
	if okVal, _ := resp.Lookup("ok").DoubleOK(); okVal != 1 {
		t.Fatalf("findAndModify upsert failed: %v", resp)
	}

	resp = serveCommand(t, server, 1, bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "app"},
	})
	if okVal, _ := resp.Lookup("ok").DoubleOK(); okVal != 1 {
		t.Fatalf("commitTransaction failed: %v", resp)
	}

	// Verify both documents are stored as valid JSON and readable via find.
	var storedCount int
	if _, err := col.ScanDocumentsFunc(16, func(rec collections.DocumentRecord) (bool, error) {
		if !json.Valid(rec.Document) {
			return false, fmt.Errorf("expected valid JSON for default-format collection doc %x, got %q", rec.ID, rec.Document)
		}
		storedCount++
		return true, nil
	}); err != nil {
		t.Fatalf("ScanDocumentsFunc: %v", err)
	}
	if storedCount != 2 {
		t.Fatalf("storedCount = %d, want 2", storedCount)
	}
	findResp := serveCommand(t, server, 1, bson.D{
		{Key: "find", Value: "default_json"},
		{Key: "filter", Value: bson.D{}},
		{Key: "$db", Value: "app"},
	})
	if okVal, _ := findResp.Lookup("ok").DoubleOK(); okVal != 1 {
		t.Fatalf("find failed: %v", findResp)
	}
	batchArr, ok := findResp.Lookup("cursor", "firstBatch").ArrayOK()
	if !ok {
		t.Fatalf("missing firstBatch: %v", findResp)
	}
	vals, _ := batchArr.Values()
	if len(vals) != 2 {
		t.Fatalf("expected 2 upserted docs, got %d", len(vals))
	}
}

func TestMongoTxn_ConcurrentStartAndIdleSweepNoDeadlock(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)
	server.txnManagerForServer().idleTimeout = 5 * time.Millisecond

	// Seed collection so transactions can run find/insert concurrently.
	_ = serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "race_items"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "seed"}, {Key: "v", Value: int32(0)}}}},
		{Key: "$db", Value: "app"},
	})

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				// Intentionally have pairs of goroutines race on the same (lsid, txnNumber)
				// as well as distinct ones while idle sweeps expire old entries.
				lsid := makeTestLSID(byte(0x50 + (gid % 4)))
				txnNum := int64(i + 1)
				_ = serveCommand(t, server, 1, bson.D{
					{Key: "insert", Value: "race_items"},
					{Key: "documents", Value: bson.A{
						bson.D{{Key: "_id", Value: fmt.Sprintf("g%d_i%d", gid, i)}, {Key: "v", Value: int32(i)}},
					}},
					{Key: "lsid", Value: lsid},
					{Key: "txnNumber", Value: txnNum},
					{Key: "startTransaction", Value: true},
					{Key: "autocommit", Value: false},
					{Key: "$db", Value: "app"},
				})
				if i%3 == 0 {
					time.Sleep(6 * time.Millisecond)
				}
				_ = serveCommand(t, server, 1, bson.D{
					{Key: "commitTransaction", Value: int32(1)},
					{Key: "lsid", Value: lsid},
					{Key: "txnNumber", Value: txnNum},
					{Key: "autocommit", Value: false},
					{Key: "$db", Value: "app"},
				})
			}
		}(g)
	}
	wg.Wait()
}

func TestMongoTxn_ServerCloseAbortsOpenTransactions(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)
	lsid := makeTestLSID(0x61)

	resp := serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "close_test"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "c1"}}}},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "app"},
	})
	if okVal, _ := resp.Lookup("ok").DoubleOK(); okVal != 1 {
		t.Fatalf("insert in txn failed: %v", resp)
	}

	mgr := server.txnManagerForServer()
	mgr.mu.Lock()
	activeBefore := len(mgr.active)
	mgr.mu.Unlock()
	if activeBefore != 1 {
		t.Fatalf("active txns before Close = %d, want 1", activeBefore)
	}

	if err := server.Close(); err != nil {
		t.Fatalf("server.Close: %v", err)
	}

	mgr.mu.Lock()
	activeAfter := len(mgr.active)
	mgr.mu.Unlock()
	if activeAfter != 0 {
		t.Fatalf("active txns after Close = %d, want 0", activeAfter)
	}
}

func TestMongoTxn_ScanLimitReturnsExplicitError(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)
	server.MaxFindScanDocuments = 2

	resp := serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "scan_limit"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "d1"}, {Key: "v", Value: int32(1)}},
			bson.D{{Key: "_id", Value: "d2"}, {Key: "v", Value: int32(2)}},
			bson.D{{Key: "_id", Value: "d3"}, {Key: "v", Value: int32(3)}},
		}},
		{Key: "$db", Value: "app"},
	})
	if okVal, _ := resp.Lookup("ok").DoubleOK(); okVal != 1 {
		t.Fatalf("seed insert failed: %v", resp)
	}

	lsid := makeTestLSID(0x71)
	findResp := serveCommand(t, server, 1, bson.D{
		{Key: "find", Value: "scan_limit"},
		{Key: "filter", Value: bson.D{}},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "app"},
	})
	if okVal, ok := findResp.Lookup("ok").DoubleOK(); ok && okVal == 1 {
		t.Fatalf("expected scan limit error, got ok=1: %v", findResp)
	}
}

func TestMongoTxn_UpsertDuplicateKeyReturns11000(t *testing.T) {
	// Verify txnWriteCommandError maps ErrDocumentExists and ErrUniqueIndexConflict to 11000.
	for _, err := range []error{collections.ErrDocumentExists, collections.ErrUniqueIndexConflict} {
		doc, marshalErr := txnWriteCommandError(err)
		if marshalErr != nil {
			t.Fatalf("txnWriteCommandError(%v): %v", err, marshalErr)
		}
		assertCommandErrorCode(t, bson.Raw(doc), mongoTxnCodeDuplicateKey, "DuplicateKey")
	}

	server := newMongoCompatibilityMatrixServer(t)
	if _, err := server.Collections.CreateCollection(&collections.CollectionMeta{
		Name: "app.dup_upsert",
		Indexes: []collections.IndexDefinition{
			{Name: "email_1", Field: "email", Unique: true, ValueType: collections.IndexValueString},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	resp := serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "dup_upsert"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "dup1"}, {Key: "email", Value: "a@example.com"}},
		}},
		{Key: "$db", Value: "app"},
	})
	if okVal, _ := resp.Lookup("ok").DoubleOK(); okVal != 1 {
		t.Fatalf("seed insert failed: %v", resp)
	}

	lsid := makeTestLSID(0x81)
	// Upsert a new _id with a conflicting unique email; commit must return DuplicateKey (11000).
	updResp := serveCommand(t, server, 1, bson.D{
		{Key: "update", Value: "dup_upsert"},
		{Key: "updates", Value: bson.A{
			bson.D{
				{Key: "q", Value: bson.D{{Key: "_id", Value: "dup2"}}},
				{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "email", Value: "a@example.com"}}}}},
				{Key: "upsert", Value: true},
			},
		}},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "app"},
	})
	if okVal, _ := updResp.Lookup("ok").DoubleOK(); okVal != 1 {
		t.Fatalf("upsert staging failed: %v", updResp)
	}

	commitResp := serveCommand(t, server, 1, bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "app"},
	})
	assertCommandErrorCode(t, commitResp, mongoTxnCodeDuplicateKey, "DuplicateKey")
}

func TestMongoTxn_FindAndAggregateGetMoreBatchSize(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)

	batchDocs := func(resp bson.Raw, field string) []bson.Raw {
		t.Helper()
		arr, ok := resp.Lookup("cursor", field).ArrayOK()
		if !ok {
			t.Fatalf("missing cursor.%s: %v", field, resp)
		}
		vals, err := arr.Values()
		if err != nil {
			t.Fatalf("cursor.%s values: %v", field, err)
		}
		out := make([]bson.Raw, 0, len(vals))
		for _, v := range vals {
			doc, ok := v.DocumentOK()
			if !ok {
				t.Fatalf("cursor.%s element is not a document: %v", field, v)
			}
			out = append(out, doc)
		}
		return out
	}

	// Seed 3 documents so batchSize: 1 requires multiple getMore calls.
	seedResp := serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "items"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "a"}, {Key: "n", Value: int32(1)}},
			bson.D{{Key: "_id", Value: "b"}, {Key: "n", Value: int32(2)}},
			bson.D{{Key: "_id", Value: "c"}, {Key: "n", Value: int32(3)}},
		}},
		{Key: "$db", Value: "app"},
	})
	if okVal, _ := seedResp.Lookup("ok").DoubleOK(); okVal != 1 {
		t.Fatalf("seed insert failed: %v", seedResp)
	}

	lsid := makeTestLSID(0x91)
	txnNum := int64(1)

	// 1. Transactional find with batchSize: 1 + getMore.
	findResp := serveCommand(t, server, 1, bson.D{
		{Key: "find", Value: "items"},
		{Key: "sort", Value: bson.D{{Key: "_id", Value: int32(1)}}},
		{Key: "batchSize", Value: int32(1)},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: txnNum},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "app"},
	})
	if okVal, _ := findResp.Lookup("ok").DoubleOK(); okVal != 1 {
		t.Fatalf("txn find failed: %v", findResp)
	}
	findCursor, ok := findResp.Lookup("cursor").DocumentOK()
	if !ok {
		t.Fatalf("missing cursor in txn find response: %v", findResp)
	}
	findCursorID, _ := findCursor.Lookup("id").Int64OK()
	if findCursorID == 0 {
		t.Fatalf("expected non-zero cursor id for find batchSize=1")
	}
	var findIDs []string
	for _, doc := range batchDocs(findResp, "firstBatch") {
		id, _ := doc.Lookup("_id").StringValueOK()
		findIDs = append(findIDs, id)
	}
	if len(findIDs) != 1 || findIDs[0] != "a" {
		t.Fatalf("find firstBatch IDs = %v, want [a]", findIDs)
	}

	for findCursorID != 0 {
		gmResp := serveCommand(t, server, 1, bson.D{
			{Key: "getMore", Value: findCursorID},
			{Key: "collection", Value: "items"},
			{Key: "batchSize", Value: int32(1)},
			{Key: "lsid", Value: lsid},
			{Key: "txnNumber", Value: txnNum},
			{Key: "autocommit", Value: false},
			{Key: "$db", Value: "app"},
		})
		if okVal, _ := gmResp.Lookup("ok").DoubleOK(); okVal != 1 {
			t.Fatalf("txn find getMore failed: %v", gmResp)
		}
		for _, doc := range batchDocs(gmResp, "nextBatch") {
			id, _ := doc.Lookup("_id").StringValueOK()
			findIDs = append(findIDs, id)
		}
		gmCursor, _ := gmResp.Lookup("cursor").DocumentOK()
		findCursorID, _ = gmCursor.Lookup("id").Int64OK()
	}
	if len(findIDs) != 3 || findIDs[0] != "a" || findIDs[1] != "b" || findIDs[2] != "c" {
		t.Fatalf("txn find+getMore IDs = %v, want [a b c]", findIDs)
	}

	// 2. Transactional aggregate with cursor: {batchSize: 1} + getMore.
	aggResp := serveCommand(t, server, 1, bson.D{
		{Key: "aggregate", Value: "items"},
		{Key: "pipeline", Value: bson.A{
			bson.D{{Key: "$sort", Value: bson.D{{Key: "_id", Value: int32(1)}}}},
		}},
		{Key: "cursor", Value: bson.D{{Key: "batchSize", Value: int32(1)}}},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: txnNum},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "app"},
	})
	if okVal, _ := aggResp.Lookup("ok").DoubleOK(); okVal != 1 {
		t.Fatalf("txn aggregate failed: %v", aggResp)
	}
	aggCursor, ok := aggResp.Lookup("cursor").DocumentOK()
	if !ok {
		t.Fatalf("missing cursor in txn aggregate response: %v", aggResp)
	}
	aggCursorID, _ := aggCursor.Lookup("id").Int64OK()
	if aggCursorID == 0 {
		t.Fatalf("expected non-zero cursor id for aggregate cursor.batchSize=1")
	}
	var aggIDs []string
	for _, doc := range batchDocs(aggResp, "firstBatch") {
		id, _ := doc.Lookup("_id").StringValueOK()
		aggIDs = append(aggIDs, id)
	}
	if len(aggIDs) != 1 || aggIDs[0] != "a" {
		t.Fatalf("aggregate firstBatch IDs = %v, want [a]", aggIDs)
	}

	for aggCursorID != 0 {
		gmResp := serveCommand(t, server, 1, bson.D{
			{Key: "getMore", Value: aggCursorID},
			{Key: "collection", Value: "items"},
			{Key: "batchSize", Value: int32(1)},
			{Key: "lsid", Value: lsid},
			{Key: "txnNumber", Value: txnNum},
			{Key: "autocommit", Value: false},
			{Key: "$db", Value: "app"},
		})
		if okVal, _ := gmResp.Lookup("ok").DoubleOK(); okVal != 1 {
			t.Fatalf("txn aggregate getMore failed: %v", gmResp)
		}
		for _, doc := range batchDocs(gmResp, "nextBatch") {
			id, _ := doc.Lookup("_id").StringValueOK()
			aggIDs = append(aggIDs, id)
		}
		gmCursor, _ := gmResp.Lookup("cursor").DocumentOK()
		aggCursorID, _ = gmCursor.Lookup("id").Int64OK()
	}
	if len(aggIDs) != 3 || aggIDs[0] != "a" || aggIDs[1] != "b" || aggIDs[2] != "c" {
		t.Fatalf("txn aggregate+getMore IDs = %v, want [a b c]", aggIDs)
	}

	// Commit transaction cleanly.
	commitResp := serveCommand(t, server, 1, bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: txnNum},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "app"},
	})
	if okVal, _ := commitResp.Lookup("ok").DoubleOK(); okVal != 1 {
		t.Fatalf("commitTransaction failed: %v", commitResp)
	}
}

func TestMongoTxn_WriteErrorAbortsTransactionAndPreventsPartialCommit(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)

	seedResp := serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "items"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "d1"}, {Key: "n", Value: int32(10)}},
			bson.D{{Key: "_id", Value: "d2"}, {Key: "n", Value: "not-a-number"}},
		}},
		{Key: "$db", Value: "app"},
	})
	if okVal, _ := seedResp.Lookup("ok").DoubleOK(); okVal != 1 {
		t.Fatalf("seed insert failed: %v", seedResp)
	}

	lsid := makeTestLSID(0xa1)
	txnNum := int64(1)

	// Item 0 increments numeric field d1.n; item 1 fails $inc on string d2.n.
	updResp := serveCommand(t, server, 1, bson.D{
		{Key: "update", Value: "items"},
		{Key: "updates", Value: bson.A{
			bson.D{
				{Key: "q", Value: bson.D{{Key: "_id", Value: "d1"}}},
				{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "n", Value: int32(5)}}}}},
			},
			bson.D{
				{Key: "q", Value: bson.D{{Key: "_id", Value: "d2"}}},
				{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "n", Value: int32(5)}}}}},
			},
		}},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: txnNum},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "app"},
	})
	if okVal, _ := updResp.Lookup("ok").DoubleOK(); okVal == 1 {
		t.Fatalf("expected transactional update batch to fail on string $inc, got ok=1: %v", updResp)
	}

	// Subsequent commitTransaction must fail with NoSuchTransaction (251) because
	// the write execution error aborted the transaction.
	commitResp := serveCommand(t, server, 1, bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: txnNum},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "app"},
	})
	if okVal, _ := commitResp.Lookup("ok").DoubleOK(); okVal == 1 {
		t.Fatalf("expected commitTransaction to fail after write error, got ok=1: %v", commitResp)
	}
	if code, _ := commitResp.Lookup("code").Int32OK(); code != mongoTxnCodeNoSuchTransaction {
		t.Fatalf("commitTransaction code = %d, want %d (NoSuchTransaction); resp=%v", code, mongoTxnCodeNoSuchTransaction, commitResp)
	}

	// Verify item 0's increment was NOT persisted.
	findResp := serveCommand(t, server, 1, bson.D{
		{Key: "find", Value: "items"},
		{Key: "filter", Value: bson.D{{Key: "_id", Value: "d1"}}},
		{Key: "$db", Value: "app"},
	})
	if okVal, _ := findResp.Lookup("ok").DoubleOK(); okVal != 1 {
		t.Fatalf("find d1 failed: %v", findResp)
	}
	cursorDoc, _ := findResp.Lookup("cursor").DocumentOK()
	batchArr, _ := cursorDoc.Lookup("firstBatch").ArrayOK()
	vals, err := batchArr.Values()
	if err != nil || len(vals) != 1 {
		t.Fatalf("expected 1 doc for d1, got vals=%v err=%v", vals, err)
	}
	doc, _ := vals[0].DocumentOK()
	nVal, _ := doc.Lookup("n").Int32OK()
	if nVal != 10 {
		t.Fatalf("d1.n = %d, want 10 (partial transactional write must not persist)", nVal)
	}
}

func TestMongoTxn_CursorBoundToTransactionClosedOnAbortAndRejectedOutsideTxn(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)

	lsid1 := makeTestLSID(0xa2)
	lsid2 := makeTestLSID(0xa3)
	txnNum := int64(1)

	// Start txn1 and insert 2 uncommitted documents.
	insResp := serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "items"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "u1"}, {Key: "v", Value: "uncommitted-1"}},
			bson.D{{Key: "_id", Value: "u2"}, {Key: "v", Value: "uncommitted-2"}},
		}},
		{Key: "lsid", Value: lsid1},
		{Key: "txnNumber", Value: txnNum},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "app"},
	})
	if okVal, _ := insResp.Lookup("ok").DoubleOK(); okVal != 1 {
		t.Fatalf("txn1 insert failed: %v", insResp)
	}

	// Open a retained cursor inside txn1 with batchSize: 1.
	findResp := serveCommand(t, server, 1, bson.D{
		{Key: "find", Value: "items"},
		{Key: "sort", Value: bson.D{{Key: "_id", Value: int32(1)}}},
		{Key: "batchSize", Value: int32(1)},
		{Key: "lsid", Value: lsid1},
		{Key: "txnNumber", Value: txnNum},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "app"},
	})
	if okVal, _ := findResp.Lookup("ok").DoubleOK(); okVal != 1 {
		t.Fatalf("txn1 find failed: %v", findResp)
	}
	findCursor, _ := findResp.Lookup("cursor").DocumentOK()
	cursorID, _ := findCursor.Lookup("id").Int64OK()
	if cursorID == 0 {
		t.Fatalf("expected non-zero cursor id for batchSize=1 on 2 docs")
	}

	// Non-transactional getMore must reject a transaction-bound cursor even while txn1 is active.
	nonTxnGM := serveCommand(t, server, 1, bson.D{
		{Key: "getMore", Value: cursorID},
		{Key: "collection", Value: "items"},
		{Key: "batchSize", Value: int32(1)},
		{Key: "$db", Value: "app"},
	})
	if okVal, _ := nonTxnGM.Lookup("ok").DoubleOK(); okVal == 1 {
		t.Fatalf("expected non-transactional getMore on txn-bound cursor to fail, got: %v", nonTxnGM)
	}
	if code, _ := nonTxnGM.Lookup("code").Int32OK(); code != commandCodeCursorNotFound {
		t.Fatalf("non-transactional getMore code = %d, want %d (CursorNotFound); resp=%v", code, commandCodeCursorNotFound, nonTxnGM)
	}

	// A different active transaction must also be rejected from reading txn1's cursor.
	txn2Start := serveCommand(t, server, 1, bson.D{
		{Key: "find", Value: "items"},
		{Key: "lsid", Value: lsid2},
		{Key: "txnNumber", Value: txnNum},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "app"},
	})
	if okVal, _ := txn2Start.Lookup("ok").DoubleOK(); okVal != 1 {
		t.Fatalf("txn2 start find failed: %v", txn2Start)
	}
	otherTxnGM := serveCommand(t, server, 1, bson.D{
		{Key: "getMore", Value: cursorID},
		{Key: "collection", Value: "items"},
		{Key: "batchSize", Value: int32(1)},
		{Key: "lsid", Value: lsid2},
		{Key: "txnNumber", Value: txnNum},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "app"},
	})
	if okVal, _ := otherTxnGM.Lookup("ok").DoubleOK(); okVal == 1 {
		t.Fatalf("expected cross-transaction getMore on txn1 cursor to fail, got: %v", otherTxnGM)
	}
	if code, _ := otherTxnGM.Lookup("code").Int32OK(); code != commandCodeCursorNotFound {
		t.Fatalf("cross-transaction getMore code = %d, want %d (CursorNotFound); resp=%v", code, commandCodeCursorNotFound, otherTxnGM)
	}

	// Abort txn1; its retained cursor must be closed.
	abortResp := serveCommand(t, server, 1, bson.D{
		{Key: "abortTransaction", Value: int32(1)},
		{Key: "lsid", Value: lsid1},
		{Key: "txnNumber", Value: txnNum},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "app"},
	})
	if okVal, _ := abortResp.Lookup("ok").DoubleOK(); okVal != 1 {
		t.Fatalf("abortTransaction failed: %v", abortResp)
	}

	// Ordinary getMore after abort must fail and must not leak u2.
	postAbortGM := serveCommand(t, server, 1, bson.D{
		{Key: "getMore", Value: cursorID},
		{Key: "collection", Value: "items"},
		{Key: "batchSize", Value: int32(1)},
		{Key: "$db", Value: "app"},
	})
	if okVal, _ := postAbortGM.Lookup("ok").DoubleOK(); okVal == 1 {
		t.Fatalf("expected post-abort getMore to fail, got: %v", postAbortGM)
	}
	if code, _ := postAbortGM.Lookup("code").Int32OK(); code != commandCodeCursorNotFound {
		t.Fatalf("post-abort getMore code = %d, want %d (CursorNotFound); resp=%v", code, commandCodeCursorNotFound, postAbortGM)
	}
	if got := server.cursorCount.Load(); got != 0 {
		t.Fatalf("cursorCount after abort = %d, want 0", got)
	}

	// Clean up txn2.
	abort2Resp := serveCommand(t, server, 1, bson.D{
		{Key: "abortTransaction", Value: int32(1)},
		{Key: "lsid", Value: lsid2},
		{Key: "txnNumber", Value: txnNum},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "app"},
	})
	if okVal, _ := abort2Resp.Lookup("ok").DoubleOK(); okVal != 1 {
		t.Fatalf("abortTransaction txn2 failed: %v", abort2Resp)
	}
}

func TestMongoGatewayTransaction_PrincipalBindingAndIncarnationIsolation(t *testing.T) {
	server, catalog := newAuthorizationTestServer(t)
	t.Cleanup(func() { _ = server.Close() })
	if err := catalog.UpsertPassword("admin", "root", []byte("root password")); err != nil {
		t.Fatal(err)
	}
	if err := catalog.UpsertPassword("admin", "reader", []byte("reader password")); err != nil {
		t.Fatal(err)
	}
	if err := catalog.SetUserRoles("admin", "reader", []AuthRoleGrant{{Role: AuthRoleRead, Database: "app", Collection: "items"}}); err != nil {
		t.Fatal(err)
	}
	setAuthorizationTestUser(server, 1, "admin", "root")
	setAuthorizationTestUser(server, 2, "admin", "reader")

	lsid := makeTestLSID(0xA1)
	txnNum := int64(1)

	// Root starts a transaction and stages an insert.
	insResp := serveAuthorizationCommand(t, server, 1, 1, bson.D{
		{Key: "insert", Value: "items"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "secret"}, {Key: "v", Value: int32(1)}}}},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: txnNum},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "app"},
	})
	if okVal, _ := insResp.Lookup("ok").DoubleOK(); okVal != 1 {
		t.Fatalf("root transactional insert failed: %v", insResp)
	}

	// Reader (different authenticated principal) must NOT be able to commit root's transaction.
	readerCommit := serveAuthorizationCommand(t, server, 2, 2, bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: txnNum},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "admin"},
	})
	assertCommandErrorCode(t, readerCommit, mongoTxnCodeNoSuchTransaction, "NoSuchTransaction")

	// Reader must NOT be able to abort root's transaction.
	readerAbort := serveAuthorizationCommand(t, server, 2, 3, bson.D{
		{Key: "abortTransaction", Value: int32(1)},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: txnNum},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "admin"},
	})
	assertCommandErrorCode(t, readerAbort, mongoTxnCodeNoSuchTransaction, "NoSuchTransaction")

	// Reader calling endSessions with root's lsid must NOT drop root's transaction.
	endResp := serveAuthorizationCommand(t, server, 2, 4, bson.D{
		{Key: "endSessions", Value: bson.A{lsid}},
		{Key: "$db", Value: "admin"},
	})
	if okVal, _ := endResp.Lookup("ok").DoubleOK(); okVal != 1 {
		t.Fatalf("reader endSessions failed: %v", endResp)
	}

	// Root can still commit its own transaction.
	rootCommit := serveAuthorizationCommand(t, server, 1, 5, bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: txnNum},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "admin"},
	})
	if okVal, _ := rootCommit.Lookup("ok").DoubleOK(); okVal != 1 {
		t.Fatalf("root commitTransaction failed: %v", rootCommit)
	}

	// Reader retrying commitTransaction with root's (lsid, txnNumber) must NOT observe root's cached outcome.
	readerRetry := serveAuthorizationCommand(t, server, 2, 6, bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: txnNum},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "admin"},
	})
	assertCommandErrorCode(t, readerRetry, mongoTxnCodeNoSuchTransaction, "NoSuchTransaction")

	// Verify drop+recreate user (new incarnation) cannot access old incarnation's transaction.
	if err := catalog.UpsertPassword("admin", "alice", []byte("alice pw 1")); err != nil {
		t.Fatal(err)
	}
	if err := catalog.SetUserRoles("admin", "alice", []AuthRoleGrant{{Role: AuthRoleReadWrite, Database: "app"}}); err != nil {
		t.Fatal(err)
	}
	setAuthorizationTestUser(server, 3, "admin", "alice")

	lsid2 := makeTestLSID(0xA2)
	aliceIns := serveAuthorizationCommand(t, server, 3, 7, bson.D{
		{Key: "insert", Value: "items"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "old-incarnation"}, {Key: "v", Value: int32(2)}}}},
		{Key: "lsid", Value: lsid2},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "app"},
	})
	if okVal, _ := aliceIns.Lookup("ok").DoubleOK(); okVal != 1 {
		t.Fatalf("alice insert failed: %v", aliceIns)
	}

	// Drop and recreate alice -> new incarnation.
	if err := catalog.DropUser("admin", "alice"); err != nil {
		t.Fatal(err)
	}
	if err := catalog.UpsertPassword("admin", "alice", []byte("alice pw 2")); err != nil {
		t.Fatal(err)
	}
	if err := catalog.SetUserRoles("admin", "alice", []AuthRoleGrant{{Role: AuthRoleReadWrite, Database: "app"}}); err != nil {
		t.Fatal(err)
	}
	setAuthorizationTestUser(server, 4, "admin", "alice")

	// Recreated alice must NOT be able to commit old incarnation's transaction.
	newAliceCommit := serveAuthorizationCommand(t, server, 4, 8, bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "lsid", Value: lsid2},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "admin"},
	})
	assertCommandErrorCode(t, newAliceCommit, mongoTxnCodeNoSuchTransaction, "NoSuchTransaction")

	// Verify old-incarnation doc was never committed.
	findResp := serveAuthorizationCommand(t, server, 1, 9, bson.D{
		{Key: "find", Value: "items"},
		{Key: "filter", Value: bson.D{{Key: "_id", Value: "old-incarnation"}}},
		{Key: "$db", Value: "app"},
	})
	firstBatch, ok := findResp.Lookup("cursor", "firstBatch").ArrayOK()
	if !ok {
		t.Fatalf("find missing firstBatch: %v", findResp)
	}
	vals, _ := firstBatch.Values()
	if len(vals) != 0 {
		t.Fatalf("old-incarnation doc unexpectedly committed: %v", vals)
	}
}

func TestMongoGatewayTransaction_ConcurrentCommitRetryWaitsForInFlight(t *testing.T) {
	t.Run("success", func(t *testing.T) {
		server := newMongoCompatibilityMatrixServer(t)
		mgr := server.txnManagerForServer()

		commitStarted := make(chan struct{})
		releaseCommit := make(chan struct{})
		var hookOnce sync.Once
		mgr.onBeforeCommit = func(mongoTxnKey) {
			hookOnce.Do(func() {
				close(commitStarted)
				<-releaseCommit
			})
		}

		lsid := makeTestLSID(0xB1)
		txnNum := int64(1)

		insResp := serveCommand(t, server, 1, bson.D{
			{Key: "insert", Value: "items"},
			{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "k1"}, {Key: "v", Value: int32(42)}}}},
			{Key: "lsid", Value: lsid},
			{Key: "txnNumber", Value: txnNum},
			{Key: "startTransaction", Value: true},
			{Key: "autocommit", Value: false},
			{Key: "$db", Value: "app"},
		})
		if okVal, _ := insResp.Lookup("ok").DoubleOK(); okVal != 1 {
			t.Fatalf("insert failed: %v", insResp)
		}

		commitCmd := bson.D{
			{Key: "commitTransaction", Value: int32(1)},
			{Key: "lsid", Value: lsid},
			{Key: "txnNumber", Value: txnNum},
			{Key: "autocommit", Value: false},
			{Key: "$db", Value: "admin"},
		}
		abortCmd := bson.D{
			{Key: "abortTransaction", Value: int32(1)},
			{Key: "lsid", Value: lsid},
			{Key: "txnNumber", Value: txnNum},
			{Key: "autocommit", Value: false},
			{Key: "$db", Value: "admin"},
		}

		var (
			wg        sync.WaitGroup
			resp1     bson.Raw
			resp2     bson.Raw
			abortResp bson.Raw
			retryDone = make(chan struct{})
		)
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp1 = serveCommand(t, server, 1, commitCmd)
		}()

		<-commitStarted

		wg.Add(2)
		go func() {
			defer wg.Done()
			defer close(retryDone)
			resp2 = serveCommand(t, server, 2, commitCmd)
		}()
		go func() {
			defer wg.Done()
			abortResp = serveCommand(t, server, 3, abortCmd)
		}()

		// Retry must wait for the in-flight commit instead of returning NoSuchTransaction immediately.
		select {
		case <-retryDone:
			t.Fatalf("commit retry returned prematurely while commit was still in flight: %v", resp2)
		case <-time.After(25 * time.Millisecond):
		}

		close(releaseCommit)
		wg.Wait()

		if okVal, _ := resp1.Lookup("ok").DoubleOK(); okVal != 1 {
			t.Fatalf("primary commitTransaction failed: %v", resp1)
		}
		if okVal, _ := resp2.Lookup("ok").DoubleOK(); okVal != 1 {
			t.Fatalf("concurrent retry commitTransaction failed (want ok=1): %v", resp2)
		}
		assertCommandErrorCode(t, abortResp, mongoTxnCodeTransactionCommitted, "TransactionCommitted")
	})

	t.Run("conflict", func(t *testing.T) {
		server := newMongoCompatibilityMatrixServer(t)
		mgr := server.txnManagerForServer()

		// Seed k1 before starting transaction.
		seedResp := serveCommand(t, server, 1, bson.D{
			{Key: "insert", Value: "items"},
			{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "k1"}, {Key: "v", Value: int32(1)}}}},
			{Key: "$db", Value: "app"},
		})
		if okVal, _ := seedResp.Lookup("ok").DoubleOK(); okVal != 1 {
			t.Fatalf("seed insert failed: %v", seedResp)
		}

		commitStarted := make(chan struct{})
		releaseCommit := make(chan struct{})
		var hookOnce sync.Once
		mgr.onBeforeCommit = func(mongoTxnKey) {
			hookOnce.Do(func() {
				close(commitStarted)
				<-releaseCommit
			})
		}

		lsid := makeTestLSID(0xB2)
		txnNum := int64(1)
		updResp := serveCommand(t, server, 1, bson.D{
			{Key: "update", Value: "items"},
			{Key: "updates", Value: bson.A{bson.D{
				{Key: "q", Value: bson.D{{Key: "_id", Value: "k1"}}},
				{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "v", Value: int32(2)}}}}},
			}}},
			{Key: "lsid", Value: lsid},
			{Key: "txnNumber", Value: txnNum},
			{Key: "startTransaction", Value: true},
			{Key: "autocommit", Value: false},
			{Key: "$db", Value: "app"},
		})
		if okVal, _ := updResp.Lookup("ok").DoubleOK(); okVal != 1 {
			t.Fatalf("txn update failed: %v", updResp)
		}

		// Conflicting non-transactional update to k1.
		conflictResp := serveCommand(t, server, 1, bson.D{
			{Key: "update", Value: "items"},
			{Key: "updates", Value: bson.A{bson.D{
				{Key: "q", Value: bson.D{{Key: "_id", Value: "k1"}}},
				{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "v", Value: int32(99)}}}}},
			}}},
			{Key: "$db", Value: "app"},
		})
		if okVal, _ := conflictResp.Lookup("ok").DoubleOK(); okVal != 1 {
			t.Fatalf("conflicting update failed: %v", conflictResp)
		}

		commitCmd := bson.D{
			{Key: "commitTransaction", Value: int32(1)},
			{Key: "lsid", Value: lsid},
			{Key: "txnNumber", Value: txnNum},
			{Key: "autocommit", Value: false},
			{Key: "$db", Value: "admin"},
		}
		var (
			wg    sync.WaitGroup
			resp1 bson.Raw
			resp2 bson.Raw
		)
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp1 = serveCommand(t, server, 1, commitCmd)
		}()
		<-commitStarted
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp2 = serveCommand(t, server, 2, commitCmd)
		}()
		time.Sleep(20 * time.Millisecond)
		close(releaseCommit)
		wg.Wait()

		assertCommandErrorCode(t, resp1, mongoTxnCodeWriteConflict, "WriteConflict")
		assertCommandErrorCode(t, resp2, mongoTxnCodeWriteConflict, "WriteConflict")
	})
}

func TestMongoGatewayTransaction_TemplateV1ScanAndMutations(t *testing.T) {
	opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, t.TempDir())
	opts.MemtableMode = "cow_btree"
	opts.FlushThreshold = 1 << 30
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	owner, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("open native db: %v", err)
	}
	t.Cleanup(func() {
		if err := owner.Close(); err != nil {
			t.Errorf("close native db: %v", err)
		}
	})
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := collections.NewCollectionManager(backend)
	t.Cleanup(func() { _ = mgr.Close() })

	server := NewServer()
	t.Cleanup(func() { _ = server.Close() })
	server.Collections = mgr
	server.DefaultCollectionOptions = collections.CollectionOptions{
		DocumentFormat: collections.DocumentFormatTemplateV1,
	}

	// Seed documents in a template-v1 collection.
	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "items"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "d1"}, {Key: "tag", Value: "alpha"}, {Key: "count", Value: int64(10)}},
			bson.D{{Key: "_id", Value: "d2"}, {Key: "tag", Value: "beta"}, {Key: "count", Value: int64(20)}},
		}},
		{Key: "$db", Value: "app"},
	}))

	extractFirstBatch := func(resp bson.Raw) []bson.Raw {
		t.Helper()
		arr, ok := resp.Lookup("cursor", "firstBatch").ArrayOK()
		if !ok {
			t.Fatalf("missing cursor.firstBatch: %v", resp)
		}
		vals, err := arr.Values()
		if err != nil {
			t.Fatalf("cursor.firstBatch values: %v", err)
		}
		docs := make([]bson.Raw, 0, len(vals))
		for _, v := range vals {
			doc, ok := v.DocumentOK()
			if !ok {
				t.Fatalf("firstBatch element not document: %v", v)
			}
			docs = append(docs, doc)
		}
		return docs
	}

	// Verify non-transactional find works.
	nonTxnFind := serveCommand(t, server, 2, bson.D{
		{Key: "find", Value: "items"},
		{Key: "sort", Value: bson.D{{Key: "_id", Value: int32(1)}}},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, nonTxnFind)
	nonTxnDocs := extractFirstBatch(nonTxnFind)
	if len(nonTxnDocs) != 2 {
		t.Fatalf("non-txn find got %d docs, want 2", len(nonTxnDocs))
	}

	lsid := makeTestLSID(77)
	txnNum := int64(1)

	// 1. Transactional find on template-v1 collection.
	txnFind := serveCommand(t, server, 3, bson.D{
		{Key: "find", Value: "items"},
		{Key: "filter", Value: bson.D{{Key: "tag", Value: "alpha"}}},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: txnNum},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, txnFind)
	txnFindDocs := extractFirstBatch(txnFind)
	if len(txnFindDocs) != 1 {
		t.Fatalf("txn find got %d docs, want 1", len(txnFindDocs))
	}
	if id, _ := txnFindDocs[0].Lookup("_id").StringValueOK(); id != "d1" {
		t.Fatalf("txn find doc _id=%q want d1", id)
	}

	// 2. Transactional aggregate on template-v1 collection.
	txnAgg := serveCommand(t, server, 4, bson.D{
		{Key: "aggregate", Value: "items"},
		{Key: "pipeline", Value: bson.A{
			bson.D{{Key: "$match", Value: bson.D{{Key: "tag", Value: "beta"}}}},
			bson.D{{Key: "$project", Value: bson.D{{Key: "_id", Value: int32(1)}, {Key: "count", Value: int32(1)}}}},
		}},
		{Key: "cursor", Value: bson.D{}},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: txnNum},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, txnAgg)
	txnAggDocs := extractFirstBatch(txnAgg)
	if len(txnAggDocs) != 1 {
		t.Fatalf("txn aggregate got %d docs, want 1", len(txnAggDocs))
	}
	if id, _ := txnAggDocs[0].Lookup("_id").StringValueOK(); id != "d2" {
		t.Fatalf("txn aggregate doc _id=%q want d2", id)
	}

	// 3. Transactional filter-based update on template-v1 collection.
	txnUpd := serveCommand(t, server, 5, bson.D{
		{Key: "update", Value: "items"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "tag", Value: "alpha"}}},
			{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "count", Value: int64(5)}}}}},
		}}},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: txnNum},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, txnUpd)
	if nMod, _ := txnUpd.Lookup("nModified").Int32OK(); nMod != 1 {
		t.Fatalf("txn update nModified=%d want 1; resp=%v", nMod, txnUpd)
	}

	// 4. Transactional find after staged write (read-your-own-writes).
	txnFindRYOW := serveCommand(t, server, 6, bson.D{
		{Key: "find", Value: "items"},
		{Key: "filter", Value: bson.D{{Key: "tag", Value: "alpha"}}},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: txnNum},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, txnFindRYOW)
	ryowDocs := extractFirstBatch(txnFindRYOW)
	if len(ryowDocs) != 1 {
		t.Fatalf("txn RYOW find got %d docs, want 1", len(ryowDocs))
	}
	if cnt, ok := ryowDocs[0].Lookup("count").AsInt64OK(); !ok || cnt != 15 {
		t.Fatalf("txn RYOW find count=%d (ok=%v), want 15", cnt, ok)
	}

	// 5. Transactional findAndModify (new: true) on staged doc.
	txnFAM := serveCommand(t, server, 7, bson.D{
		{Key: "findAndModify", Value: "items"},
		{Key: "query", Value: bson.D{{Key: "tag", Value: "alpha"}}},
		{Key: "update", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "count", Value: int64(1)}}}}},
		{Key: "new", Value: true},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: txnNum},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, txnFAM)
	famVal, ok := txnFAM.Lookup("value").DocumentOK()
	if !ok {
		t.Fatalf("txn findAndModify missing value doc: %v", txnFAM)
	}
	if cnt, ok := famVal.Lookup("count").AsInt64OK(); !ok || cnt != 16 {
		t.Fatalf("txn findAndModify new value count=%d (ok=%v), want 16", cnt, ok)
	}

	// 6. Transactional filter-based delete on template-v1 collection.
	txnDel := serveCommand(t, server, 8, bson.D{
		{Key: "delete", Value: "items"},
		{Key: "deletes", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "tag", Value: "beta"}}},
			{Key: "limit", Value: int32(1)},
		}}},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: txnNum},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, txnDel)
	if nDel, _ := txnDel.Lookup("n").Int32OK(); nDel != 1 {
		t.Fatalf("txn delete n=%d want 1; resp=%v", nDel, txnDel)
	}

	// 7. Commit transaction.
	assertOK(t, serveCommand(t, server, 9, bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: txnNum},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "admin"},
	}))

	// Verify final committed state via non-transactional find.
	finalFind := serveCommand(t, server, 10, bson.D{
		{Key: "find", Value: "items"},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, finalFind)
	finalDocs := extractFirstBatch(finalFind)
	if len(finalDocs) != 1 {
		t.Fatalf("post-commit find got %d docs, want 1", len(finalDocs))
	}
	if id, _ := finalDocs[0].Lookup("_id").StringValueOK(); id != "d1" {
		t.Fatalf("post-commit doc _id=%q want d1", id)
	}
	if cnt, ok := finalDocs[0].Lookup("count").AsInt64OK(); !ok || cnt != 16 {
		t.Fatalf("post-commit doc count=%d (ok=%v), want 16", cnt, ok)
	}
}

func TestMongoTxn_ExactIDFindUsesSnapshotPointRead(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)
	server.MaxFindScanDocuments = 1

	// Seed 2 documents (exceeding MaxFindScanDocuments = 1).
	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "items"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "d1"}, {Key: "status", Value: "ok"}, {Key: "v", Value: int64(1)}},
			bson.D{{Key: "_id", Value: "d2"}, {Key: "status", Value: "ok"}, {Key: "v", Value: int64(2)}},
		}},
		{Key: "$db", Value: "app"},
	}))

	extractBatch := func(resp bson.Raw) []bson.Raw {
		t.Helper()
		arr, ok := resp.Lookup("cursor", "firstBatch").ArrayOK()
		if !ok {
			t.Fatalf("missing cursor.firstBatch: %v", resp)
		}
		vals, err := arr.Values()
		if err != nil {
			t.Fatalf("firstBatch values: %v", err)
		}
		out := make([]bson.Raw, 0, len(vals))
		for _, v := range vals {
			doc, ok := v.DocumentOK()
			if !ok {
				t.Fatalf("firstBatch item not doc: %v", v)
			}
			out = append(out, doc)
		}
		return out
	}

	lsid := makeTestLSID(0x51)
	txnNum := int64(1)

	// 1. Point lookup by exact _id with limit: 1 succeeds despite MaxFindScanDocuments=1.
	resp1 := serveCommand(t, server, 2, bson.D{
		{Key: "find", Value: "items"},
		{Key: "filter", Value: bson.D{{Key: "_id", Value: "d1"}}},
		{Key: "limit", Value: int32(1)},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: txnNum},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, resp1)
	docs1 := extractBatch(resp1)
	if len(docs1) != 1 {
		t.Fatalf("point find d1 got %d docs, want 1", len(docs1))
	}
	if id, _ := docs1[0].Lookup("_id").StringValueOK(); id != "d1" {
		t.Fatalf("point find _id=%q want d1", id)
	}

	// 2. Extra predicate on exact _id filter is still evaluated.
	resp2 := serveCommand(t, server, 3, bson.D{
		{Key: "find", Value: "items"},
		{Key: "filter", Value: bson.D{{Key: "_id", Value: "d1"}, {Key: "status", Value: "mismatch"}}},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: txnNum},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, resp2)
	if docs2 := extractBatch(resp2); len(docs2) != 0 {
		t.Fatalf("point find with non-matching extra predicate got %d docs, want 0", len(docs2))
	}

	// 3. Read-your-own-writes: staged insert, update, delete via exact _id point lookup.
	assertOK(t, serveCommand(t, server, 4, bson.D{
		{Key: "insert", Value: "items"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "d3"}, {Key: "status", Value: "new"}, {Key: "v", Value: int64(3)}},
		}},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: txnNum},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "app"},
	}))
	resp3 := serveCommand(t, server, 5, bson.D{
		{Key: "find", Value: "items"},
		{Key: "filter", Value: bson.D{{Key: "_id", Value: "d3"}}},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: txnNum},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, resp3)
	if docs3 := extractBatch(resp3); len(docs3) != 1 {
		t.Fatalf("RYOW insert point find d3 got %d docs, want 1", len(docs3))
	}

	assertOK(t, serveCommand(t, server, 6, bson.D{
		{Key: "update", Value: "items"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "_id", Value: "d1"}}},
			{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "v", Value: int64(99)}}}}},
		}}},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: txnNum},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "app"},
	}))
	resp4 := serveCommand(t, server, 7, bson.D{
		{Key: "find", Value: "items"},
		{Key: "filter", Value: bson.D{{Key: "_id", Value: "d1"}}},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: txnNum},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, resp4)
	docs4 := extractBatch(resp4)
	if len(docs4) != 1 {
		t.Fatalf("RYOW update point find d1 got %d docs, want 1", len(docs4))
	}
	if v, ok := docs4[0].Lookup("v").AsInt64OK(); !ok || v != 99 {
		t.Fatalf("RYOW update d1 v=%d (ok=%v), want 99", v, ok)
	}

	assertOK(t, serveCommand(t, server, 8, bson.D{
		{Key: "delete", Value: "items"},
		{Key: "deletes", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "_id", Value: "d2"}}},
			{Key: "limit", Value: int32(1)},
		}}},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: txnNum},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "app"},
	}))
	resp5 := serveCommand(t, server, 9, bson.D{
		{Key: "find", Value: "items"},
		{Key: "filter", Value: bson.D{{Key: "_id", Value: "d2"}}},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: txnNum},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, resp5)
	if docs5 := extractBatch(resp5); len(docs5) != 0 {
		t.Fatalf("RYOW delete point find d2 got %d docs, want 0", len(docs5))
	}

	assertOK(t, serveCommand(t, server, 10, bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: txnNum},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "admin"},
	}))
}

func TestMongoTxn_FindSingleBatch(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)

	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "items"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "s1"}, {Key: "v", Value: int64(1)}},
			bson.D{{Key: "_id", Value: "s2"}, {Key: "v", Value: int64(2)}},
		}},
		{Key: "$db", Value: "app"},
	}))

	lsid := makeTestLSID(0x52)
	txnNum := int64(1)

	resp := serveCommand(t, server, 2, bson.D{
		{Key: "find", Value: "items"},
		{Key: "filter", Value: bson.D{}},
		{Key: "batchSize", Value: int32(1)},
		{Key: "singleBatch", Value: true},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: txnNum},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, resp)
	cursorID, ok := resp.Lookup("cursor", "id").AsInt64OK()
	if !ok || cursorID != 0 {
		t.Fatalf("singleBatch cursor.id=%d (ok=%v), want 0; resp=%v", cursorID, ok, resp)
	}
	arr, ok := resp.Lookup("cursor", "firstBatch").ArrayOK()
	if !ok {
		t.Fatalf("missing cursor.firstBatch: %v", resp)
	}
	vals, err := arr.Values()
	if err != nil {
		t.Fatalf("firstBatch values: %v", err)
	}
	if len(vals) != 1 {
		t.Fatalf("singleBatch firstBatch len=%d, want 1", len(vals))
	}

	// Non-boolean singleBatch returns FailedToParse matching ordinary find.
	badResp := serveCommand(t, server, 3, bson.D{
		{Key: "find", Value: "items"},
		{Key: "filter", Value: bson.D{}},
		{Key: "singleBatch", Value: "yes"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: txnNum},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "app"},
	})
	assertCommandErrorCode(t, badResp, commandCodeFailedToParse, "FailedToParse")

	assertOK(t, serveCommand(t, server, 4, bson.D{
		{Key: "abortTransaction", Value: int32(1)},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: txnNum},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "admin"},
	}))
}

func TestMongoTxn_NativeNoNetMutationsCommit(t *testing.T) {
	opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, t.TempDir())
	opts.MemtableMode = "cow_btree"
	opts.FlushThreshold = 1 << 30
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	owner, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("open native db: %v", err)
	}
	t.Cleanup(func() {
		if err := owner.Close(); err != nil {
			t.Errorf("close native db: %v", err)
		}
	})
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := collections.NewCollectionManager(backend)
	t.Cleanup(func() { _ = mgr.Close() })

	server := NewServer()
	t.Cleanup(func() { _ = server.Close() })
	server.Collections = mgr

	// Ensure collection exists first.
	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "items"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "seed"}, {Key: "v", Value: int64(0)}},
		}},
		{Key: "$db", Value: "app"},
	}))

	lsid := makeTestLSID(0x53)
	txnNum := int64(1)

	// Insert absent doc k1, then delete k1 inside the same transaction.
	assertOK(t, serveCommand(t, server, 2, bson.D{
		{Key: "insert", Value: "items"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "k1"}, {Key: "v", Value: int64(1)}},
		}},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: txnNum},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "app"},
	}))
	assertOK(t, serveCommand(t, server, 3, bson.D{
		{Key: "delete", Value: "items"},
		{Key: "deletes", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "_id", Value: "k1"}}},
			{Key: "limit", Value: int32(1)},
		}}},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: txnNum},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "app"},
	}))
	assertOK(t, serveCommand(t, server, 4, bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: txnNum},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "admin"},
	}))

	// Verify k1 remains absent.
	findResp := serveCommand(t, server, 5, bson.D{
		{Key: "find", Value: "items"},
		{Key: "filter", Value: bson.D{{Key: "_id", Value: "k1"}}},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, findResp)
	arr, ok := findResp.Lookup("cursor", "firstBatch").ArrayOK()
	if !ok {
		t.Fatalf("missing cursor.firstBatch: %v", findResp)
	}
	vals, err := arr.Values()
	if err != nil {
		t.Fatalf("firstBatch values: %v", err)
	}
	if len(vals) != 0 {
		t.Fatalf("expected k1 absent after commit, got %d docs", len(vals))
	}
}

type testAcceptedCommitError struct {
	err error
}

func (e *testAcceptedCommitError) Error() string {
	return e.err.Error()
}

func (e *testAcceptedCommitError) Unwrap() error {
	return e.err
}

func (e *testAcceptedCommitError) CommitPublicationAccepted() bool {
	return true
}

func assertHasErrorLabel(t *testing.T, resp bson.Raw, wantLabel string) {
	t.Helper()
	arr, ok := resp.Lookup("errorLabels").ArrayOK()
	if !ok {
		t.Fatalf("missing errorLabels in response: %v", resp)
	}
	vals, err := arr.Values()
	if err != nil {
		t.Fatalf("errorLabels values: %v", err)
	}
	for _, v := range vals {
		if s, ok := v.StringValueOK(); ok && s == wantLabel {
			return
		}
	}
	t.Fatalf("errorLabels does not contain %q: %v", wantLabel, resp)
}

func assertLacksErrorLabel(t *testing.T, resp bson.Raw, forbiddenLabel string) {
	t.Helper()
	arr, ok := resp.Lookup("errorLabels").ArrayOK()
	if !ok {
		return
	}
	vals, err := arr.Values()
	if err != nil {
		t.Fatalf("errorLabels values: %v", err)
	}
	for _, v := range vals {
		if s, ok := v.StringValueOK(); ok && s == forbiddenLabel {
			t.Fatalf("errorLabels unexpectedly contains %q: %v", forbiddenLabel, resp)
		}
	}
}

func TestMongoTxn_CommitOutcomePreservedAfterAcceptedAndAmbiguousErrors(t *testing.T) {
	t.Run("CommitPublicationAccepted", func(t *testing.T) {
		server := newMongoCompatibilityMatrixServer(t)
		assertOK(t, serveCommand(t, server, 1, bson.D{
			{Key: "insert", Value: "items"},
			{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "seed"}, {Key: "v", Value: int64(1)}}}},
			{Key: "$db", Value: "app"},
		}))

		lsid := makeTestLSID(0x61)
		txnNum := int64(1)

		assertOK(t, serveCommand(t, server, 2, bson.D{
			{Key: "insert", Value: "items"},
			{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "k1"}, {Key: "v", Value: int64(42)}}}},
			{Key: "lsid", Value: lsid},
			{Key: "txnNumber", Value: txnNum},
			{Key: "startTransaction", Value: true},
			{Key: "autocommit", Value: false},
			{Key: "$db", Value: "app"},
		}))

		server.txnManagerForServer().onCommit = func(ctx context.Context, _ mongoTxnKey, tx *collections.Transaction) error {
			if err := tx.Commit(ctx); err != nil {
				return err
			}
			return &testAcceptedCommitError{err: errors.New("post-publish finalize error")}
		}

		firstCommit := serveCommand(t, server, 3, bson.D{
			{Key: "commitTransaction", Value: int32(1)},
			{Key: "lsid", Value: lsid},
			{Key: "txnNumber", Value: txnNum},
			{Key: "autocommit", Value: false},
			{Key: "$db", Value: "admin"},
		})
		assertLacksErrorLabel(t, firstCommit, "TransientTransactionError")
		if code, ok := firstCommit.Lookup("code").Int32OK(); ok && code == mongoTxnCodeNoSuchTransaction {
			t.Fatalf("initial commit must not return NoSuchTransaction: %v", firstCommit)
		}

		// Retrying commitTransaction MUST return ok: 1 (committed), NEVER NoSuchTransaction + TransientTransactionError.
		retryCommit := serveCommand(t, server, 4, bson.D{
			{Key: "commitTransaction", Value: int32(1)},
			{Key: "lsid", Value: lsid},
			{Key: "txnNumber", Value: txnNum},
			{Key: "autocommit", Value: false},
			{Key: "$db", Value: "admin"},
		})
		assertOK(t, retryCommit)
		assertLacksErrorLabel(t, retryCommit, "TransientTransactionError")

		// Subsequent abortTransaction must report TransactionCommitted.
		abortAfter := serveCommand(t, server, 5, bson.D{
			{Key: "abortTransaction", Value: int32(1)},
			{Key: "lsid", Value: lsid},
			{Key: "txnNumber", Value: txnNum},
			{Key: "autocommit", Value: false},
			{Key: "$db", Value: "admin"},
		})
		assertCommandErrorCode(t, abortAfter, mongoTxnCodeTransactionCommitted, "TransactionCommitted")
	})

	t.Run("ErrCommitAmbiguous", func(t *testing.T) {
		server := newMongoCompatibilityMatrixServer(t)
		assertOK(t, serveCommand(t, server, 1, bson.D{
			{Key: "insert", Value: "items"},
			{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "seed"}, {Key: "v", Value: int64(1)}}}},
			{Key: "$db", Value: "app"},
		}))

		lsid := makeTestLSID(0x62)
		txnNum := int64(1)

		assertOK(t, serveCommand(t, server, 2, bson.D{
			{Key: "insert", Value: "items"},
			{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "k2"}, {Key: "v", Value: int64(99)}}}},
			{Key: "lsid", Value: lsid},
			{Key: "txnNumber", Value: txnNum},
			{Key: "startTransaction", Value: true},
			{Key: "autocommit", Value: false},
			{Key: "$db", Value: "app"},
		}))

		server.txnManagerForServer().onCommit = func(_ context.Context, _ mongoTxnKey, tx *collections.Transaction) error {
			_ = tx.Abort()
			return fmt.Errorf("injected ambiguous commit: %w", collections.ErrCommitAmbiguous)
		}

		firstCommit := serveCommand(t, server, 3, bson.D{
			{Key: "commitTransaction", Value: int32(1)},
			{Key: "lsid", Value: lsid},
			{Key: "txnNumber", Value: txnNum},
			{Key: "autocommit", Value: false},
			{Key: "$db", Value: "admin"},
		})
		assertCommandErrorCode(t, firstCommit, mongoTxnCodeInternalError, "InternalError")
		assertHasErrorLabel(t, firstCommit, "UnknownTransactionCommitResult")
		assertLacksErrorLabel(t, firstCommit, "TransientTransactionError")

		// Retrying commitTransaction MUST return UnknownTransactionCommitResult, NEVER NoSuchTransaction or TransientTransactionError.
		retryCommit := serveCommand(t, server, 4, bson.D{
			{Key: "commitTransaction", Value: int32(1)},
			{Key: "lsid", Value: lsid},
			{Key: "txnNumber", Value: txnNum},
			{Key: "autocommit", Value: false},
			{Key: "$db", Value: "admin"},
		})
		assertCommandErrorCode(t, retryCommit, mongoTxnCodeInternalError, "InternalError")
		assertHasErrorLabel(t, retryCommit, "UnknownTransactionCommitResult")
		assertLacksErrorLabel(t, retryCommit, "TransientTransactionError")

		// Subsequent abortTransaction must NOT claim ok: 1.
		abortAfter := serveCommand(t, server, 5, bson.D{
			{Key: "abortTransaction", Value: int32(1)},
			{Key: "lsid", Value: lsid},
			{Key: "txnNumber", Value: txnNum},
			{Key: "autocommit", Value: false},
			{Key: "$db", Value: "admin"},
		})
		assertCommandErrorCode(t, abortAfter, mongoTxnCodeInternalError, "InternalError")
		assertHasErrorLabel(t, abortAfter, "UnknownTransactionCommitResult")
	})
}

func TestMongoTxn_FindAndModifyRejectsConflictingRemoveOptions(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)

	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "items"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "doc1"}, {Key: "v", Value: int64(10)}},
		}},
		{Key: "$db", Value: "app"},
	}))

	lsid := makeTestLSID(0x63)

	cases := []struct {
		name     string
		extra    bson.D
		wantCode int32
		wantName string
	}{
		{
			name: "remove_and_update",
			extra: bson.D{
				{Key: "remove", Value: true},
				{Key: "update", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "v", Value: int64(20)}}}}},
			},
			wantCode: commandCodeBadValue,
			wantName: "BadValue",
		},
		{
			name: "remove_and_upsert",
			extra: bson.D{
				{Key: "remove", Value: true},
				{Key: "upsert", Value: true},
			},
			wantCode: commandCodeBadValue,
			wantName: "BadValue",
		},
		{
			name: "remove_and_new",
			extra: bson.D{
				{Key: "remove", Value: true},
				{Key: "new", Value: true},
			},
			wantCode: commandCodeBadValue,
			wantName: "BadValue",
		},
		{
			name:     "neither_remove_nor_update",
			extra:    nil,
			wantCode: commandCodeFailedToParse,
			wantName: "FailedToParse",
		},
	}

	reqID := int32(2)
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cmd := bson.D{
				{Key: "findAndModify", Value: "items"},
				{Key: "query", Value: bson.D{{Key: "_id", Value: "doc1"}}},
			}
			cmd = append(cmd, tc.extra...)
			cmd = append(cmd,
				bson.E{Key: "lsid", Value: lsid},
				bson.E{Key: "txnNumber", Value: int64(i + 1)},
				bson.E{Key: "startTransaction", Value: true},
				bson.E{Key: "autocommit", Value: false},
				bson.E{Key: "$db", Value: "app"},
			)
			resp := serveCommand(t, server, reqID, cmd)
			reqID++
			assertCommandErrorCode(t, resp, tc.wantCode, tc.wantName)
		})
	}

	findResp := serveCommand(t, server, reqID, bson.D{
		{Key: "find", Value: "items"},
		{Key: "filter", Value: bson.D{{Key: "_id", Value: "doc1"}}},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, findResp)
	arr, ok := findResp.Lookup("cursor", "firstBatch").ArrayOK()
	if !ok {
		t.Fatalf("missing cursor.firstBatch: %v", findResp)
	}
	vals, err := arr.Values()
	if err != nil {
		t.Fatalf("firstBatch values: %v", err)
	}
	if len(vals) != 1 {
		t.Fatalf("expected doc1 to survive rejected findAndModify calls, got %d docs", len(vals))
	}
}

func TestMongoTxn_FindHintValidation(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)

	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "items"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "doc1"}, {Key: "v", Value: int64(10)}},
			bson.D{{Key: "_id", Value: "doc2"}, {Key: "v", Value: int64(20)}},
		}},
		{Key: "$db", Value: "app"},
	}))
	assertOK(t, serveCommand(t, server, 2, bson.D{
		{Key: "createIndexes", Value: "items"},
		{Key: "indexes", Value: bson.A{
			bson.D{
				{Key: "key", Value: bson.D{{Key: "v", Value: int32(1)}}},
				{Key: "name", Value: "v_1"},
			},
		}},
		{Key: "$db", Value: "app"},
	}))

	lsid := makeTestLSID(0x64)
	reqID := int32(3)
	txnNumber := int64(1)

	runTxnFind := func(col string, filter bson.D, hint any) bson.Raw {
		t.Helper()
		cmd := bson.D{
			{Key: "find", Value: col},
			{Key: "filter", Value: filter},
			{Key: "hint", Value: hint},
			{Key: "lsid", Value: lsid},
			{Key: "txnNumber", Value: txnNumber},
			{Key: "startTransaction", Value: true},
			{Key: "autocommit", Value: false},
			{Key: "$db", Value: "app"},
		}
		resp := serveCommand(t, server, reqID, cmd)
		reqID++
		txnNumber++
		return resp
	}

	t.Run("missing_index_exact_id", func(t *testing.T) {
		resp := runTxnFind("items", bson.D{{Key: "_id", Value: "doc1"}}, "missing_index")
		assertCommandErrorCode(t, resp, commandCodeBadValue, "BadValue")
		if errmsg := resp.Lookup("errmsg").StringValue(); !strings.Contains(errmsg, "does not name an existing index") {
			t.Fatalf("unexpected errmsg %q", errmsg)
		}
	})

	t.Run("missing_index_general_filter", func(t *testing.T) {
		resp := runTxnFind("items", bson.D{{Key: "v", Value: int64(10)}}, "missing_index")
		assertCommandErrorCode(t, resp, commandCodeBadValue, "BadValue")
		if errmsg := resp.Lookup("errmsg").StringValue(); !strings.Contains(errmsg, "does not name an existing index") {
			t.Fatalf("unexpected errmsg %q", errmsg)
		}
	})

	t.Run("missing_collection_with_hint", func(t *testing.T) {
		resp := runTxnFind("no_such_col", bson.D{{Key: "_id", Value: "doc1"}}, "_id_")
		assertCommandErrorCode(t, resp, commandCodeBadValue, "BadValue")
		if errmsg := resp.Lookup("errmsg").StringValue(); !strings.Contains(errmsg, "does not name an existing index") {
			t.Fatalf("unexpected errmsg %q", errmsg)
		}
	})

	t.Run("primary_id_name_exact_id", func(t *testing.T) {
		resp := runTxnFind("items", bson.D{{Key: "_id", Value: "doc1"}}, "_id_")
		assertOK(t, resp)
		vals, err := resp.Lookup("cursor", "firstBatch").Array().Values()
		if err != nil || len(vals) != 1 || vals[0].Document().Lookup("_id").StringValue() != "doc1" {
			t.Fatalf("unexpected firstBatch for _id_ exact lookup: err=%v vals=%v", err, vals)
		}
	})

	t.Run("primary_id_key_pattern_general_filter", func(t *testing.T) {
		resp := runTxnFind("items", bson.D{{Key: "v", Value: int64(20)}}, bson.D{{Key: "_id", Value: int32(1)}})
		assertOK(t, resp)
		vals, err := resp.Lookup("cursor", "firstBatch").Array().Values()
		if err != nil || len(vals) != 1 || vals[0].Document().Lookup("_id").StringValue() != "doc2" {
			t.Fatalf("unexpected firstBatch for {_id:1} general filter: err=%v vals=%v", err, vals)
		}
	})

	t.Run("secondary_index_by_name_rejected", func(t *testing.T) {
		resp := runTxnFind("items", bson.D{{Key: "v", Value: int64(10)}}, "v_1")
		assertCommandErrorCode(t, resp, commandCodeBadValue, "BadValue")
		if errmsg := resp.Lookup("errmsg").StringValue(); !strings.Contains(errmsg, "secondary index hints are not supported inside transactions") {
			t.Fatalf("unexpected errmsg %q", errmsg)
		}
	})

	t.Run("secondary_index_by_key_pattern_rejected", func(t *testing.T) {
		resp := runTxnFind("items", bson.D{{Key: "v", Value: int64(10)}}, bson.D{{Key: "v", Value: int32(1)}})
		assertCommandErrorCode(t, resp, commandCodeBadValue, "BadValue")
		if errmsg := resp.Lookup("errmsg").StringValue(); !strings.Contains(errmsg, "secondary index hints are not supported inside transactions") {
			t.Fatalf("unexpected errmsg %q", errmsg)
		}
	})
}

func serveCommandWithOwner(tb testing.TB, server *Server, owner int64, requestID int32, doc bson.D) wire.Document {
	tb.Helper()
	raw, err := bson.Marshal(doc)
	if err != nil {
		tb.Fatalf("marshal BSON document: %v", err)
	}
	req, err := wire.AppendMsgMessage(nil, requestID, 0, 0, wire.Document(raw))
	if err != nil {
		tb.Fatalf("AppendMsgMessage: %v", err)
	}
	rw := &readWriter{r: bytes.NewReader(req)}
	if err := server.ServeOneWithOwner(rw, owner); err != nil {
		tb.Fatalf("ServeOneWithOwner: %v", err)
	}
	resp, err := readMsgResponseResult(rw.w.Bytes(), requestID)
	if err != nil {
		tb.Fatalf("readMsgResponseResult: %v", err)
	}
	return resp
}

func TestMongoTxn_GetMoreAcrossPooledConnections(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)

	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "items"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "d1"}, {Key: "v", Value: int64(1)}},
			bson.D{{Key: "_id", Value: "d2"}, {Key: "v", Value: int64(2)}},
			bson.D{{Key: "_id", Value: "d3"}, {Key: "v", Value: int64(3)}},
		}},
		{Key: "$db", Value: "testdb"},
	}))

	lsid := makeTestLSID(90)
	// Open txn cursor on connection owner=1 with batchSize=1.
	findResp := serveCommandWithOwner(t, server, 1, 2, bson.D{
		{Key: "find", Value: "items"},
		{Key: "batchSize", Value: int32(1)},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "testdb"},
	})
	assertOK(t, findResp)
	cursorID, ok := findResp.Lookup("cursor", "id").AsInt64OK()
	if !ok || cursorID == 0 {
		t.Fatalf("expected non-zero cursor id, got %v", findResp)
	}

	// getMore on a DIFFERENT pooled connection (owner=2) with same lsid/txnNumber succeeds.
	moreResp := serveCommandWithOwner(t, server, 2, 3, bson.D{
		{Key: "getMore", Value: cursorID},
		{Key: "collection", Value: "items"},
		{Key: "batchSize", Value: int32(1)},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "testdb"},
	})
	assertOK(t, moreResp)
	vals, err := moreResp.Lookup("cursor", "nextBatch").Array().Values()
	if err != nil || len(vals) != 1 {
		t.Fatalf("expected 1 doc in nextBatch on conn 2, got err=%v len=%d", err, len(vals))
	}

	// getMore with a different txnNumber on another session is rejected.
	otherLSID := makeTestLSID(91)
	assertOK(t, serveCommandWithOwner(t, server, 2, 4, bson.D{
		{Key: "find", Value: "items"},
		{Key: "limit", Value: int32(1)},
		{Key: "lsid", Value: otherLSID},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "testdb"},
	}))
	wrongTxnResp := serveCommandWithOwner(t, server, 2, 5, bson.D{
		{Key: "getMore", Value: cursorID},
		{Key: "collection", Value: "items"},
		{Key: "lsid", Value: otherLSID},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "testdb"},
	})
	assertCommandErrorCode(t, wrongTxnResp, 43, "CursorNotFound")

	// Abort both txns cleanly.
	assertOK(t, serveCommandWithOwner(t, server, 1, 6, bson.D{
		{Key: "abortTransaction", Value: int32(1)},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "admin"},
	}))
	assertOK(t, serveCommandWithOwner(t, server, 2, 7, bson.D{
		{Key: "abortTransaction", Value: int32(1)},
		{Key: "lsid", Value: otherLSID},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "admin"},
	}))
}

func TestMongoTxn_BackgroundReaperAbortsIdleTxnWithoutNewCommand(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)
	mgr := server.txnManagerForServer()
	mgr.idleTimeout = 15 * time.Millisecond

	lsid := makeTestLSID(92)
	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "items"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "idle1"}}}},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "testdb"},
	}))

	// Do NOT send any other transaction command; wait for background reaper to evict it.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		mgr.mu.Lock()
		nActive := len(mgr.active)
		mgr.mu.Unlock()
		if nActive == 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	mgr.mu.Lock()
	nActive := len(mgr.active)
	mgr.mu.Unlock()
	if nActive != 0 {
		t.Fatalf("expected background reaper to abort idle txn, still have %d active", nActive)
	}
}

func TestMongoTxn_DropSessionBoundsOrderSlice(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)
	mgr := server.txnManagerForServer()
	lsid := makeTestLSID(93)

	for i := int64(1); i <= 5; i++ {
		assertOK(t, serveCommand(t, server, int32(i*2), bson.D{
			{Key: "insert", Value: "items"},
			{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: fmt.Sprintf("k%d", i)}}}},
			{Key: "lsid", Value: lsid},
			{Key: "txnNumber", Value: i},
			{Key: "startTransaction", Value: true},
			{Key: "autocommit", Value: false},
			{Key: "$db", Value: "testdb"},
		}))
		assertOK(t, serveCommand(t, server, int32(i*2+1), bson.D{
			{Key: "commitTransaction", Value: int32(1)},
			{Key: "lsid", Value: lsid},
			{Key: "txnNumber", Value: i},
			{Key: "autocommit", Value: false},
			{Key: "$db", Value: "admin"},
		}))
	}

	var uuid [16]byte
	uuid[0] = 93
	uuid[15] = 93
	mgr.DropSession(AuthUser{}, uuid)

	mgr.mu.Lock()
	gotOrder := len(mgr.order)
	gotCompleted := len(mgr.completed)
	mgr.mu.Unlock()
	if gotOrder != 0 || gotCompleted != 0 {
		t.Fatalf("after DropSession: len(order)=%d len(completed)=%d, want 0, 0", gotOrder, gotCompleted)
	}
}

func TestMongoTxn_OneActiveTxnPerSession(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)
	lsid := makeTestLSID(94)

	// Start txnNumber=10.
	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "items"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "from_10"}}}},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(10)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "testdb"},
	}))

	// Lower txnNumber=9 on the same session is rejected with TransactionTooOld (225).
	tooOld := serveCommand(t, server, 2, bson.D{
		{Key: "insert", Value: "items"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "from_9"}}}},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(9)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "testdb"},
	})
	assertCommandErrorCode(t, tooOld, mongoTxnCodeTransactionTooOld, "TransactionTooOld")

	// Higher txnNumber=11 on the same session implicitly aborts txnNumber=10.
	assertOK(t, serveCommand(t, server, 3, bson.D{
		{Key: "insert", Value: "items"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "from_11"}}}},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(11)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "testdb"},
	}))

	// Committing implicitly-aborted txnNumber=10 fails with NoSuchTransaction.
	commit10 := serveCommand(t, server, 4, bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(10)},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "admin"},
	})
	assertCommandErrorCode(t, commit10, mongoTxnCodeNoSuchTransaction, "NoSuchTransaction")

	// Commit txnNumber=11 succeeds.
	assertOK(t, serveCommand(t, server, 5, bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(11)},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "admin"},
	}))

	// Verify only from_11 exists.
	findResp := serveCommand(t, server, 6, bson.D{
		{Key: "find", Value: "items"},
		{Key: "$db", Value: "testdb"},
	})
	assertOK(t, findResp)
	vals, err := findResp.Lookup("cursor", "firstBatch").Array().Values()
	if err != nil || len(vals) != 1 || vals[0].Document().Lookup("_id").StringValue() != "from_11" {
		t.Fatalf("unexpected docs after implicit abort: err=%v vals=%v", err, vals)
	}
}

func TestMongoTxn_ConcurrentAbortTransactionRetryWaitsForCleanup(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)
	mgr := server.txnManagerForServer()
	lsid := makeTestLSID(95)

	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "items"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "ab1"}}}},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "testdb"},
	}))

	entered := make(chan struct{})
	release := make(chan struct{})
	mgr.onBeforeAbort = func(mongoTxnKey) {
		close(entered)
		<-release
	}

	var wg sync.WaitGroup
	var resp1, resp2 wire.Document
	wg.Add(1)
	go func() {
		defer wg.Done()
		resp1 = serveCommandWithOwner(t, server, 1, 2, bson.D{
			{Key: "abortTransaction", Value: int32(1)},
			{Key: "lsid", Value: lsid},
			{Key: "txnNumber", Value: int64(1)},
			{Key: "autocommit", Value: false},
			{Key: "$db", Value: "admin"},
		})
	}()

	<-entered
	wg.Add(1)
	go func() {
		defer wg.Done()
		resp2 = serveCommandWithOwner(t, server, 2, 3, bson.D{
			{Key: "abortTransaction", Value: int32(1)},
			{Key: "lsid", Value: lsid},
			{Key: "txnNumber", Value: int64(1)},
			{Key: "autocommit", Value: false},
			{Key: "$db", Value: "admin"},
		})
	}()

	time.Sleep(15 * time.Millisecond)
	close(release)
	wg.Wait()

	assertOK(t, resp1)
	assertOK(t, resp2)
}

func TestMongoTxn_FindAndModifyExactIDRespectsMaxFindScanDocuments(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)
	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "items"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "d1"}, {Key: "v", Value: int64(1)}},
			bson.D{{Key: "_id", Value: "d2"}, {Key: "v", Value: int64(2)}},
		}},
		{Key: "$db", Value: "testdb"},
	}))

	server.MaxFindScanDocuments = 1
	lsid := makeTestLSID(96)
	famResp := serveCommand(t, server, 2, bson.D{
		{Key: "findAndModify", Value: "items"},
		{Key: "query", Value: bson.D{{Key: "_id", Value: "d2"}}},
		{Key: "update", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "v", Value: int64(22)}}}}},
		{Key: "new", Value: true},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "testdb"},
	})
	assertOK(t, famResp)
	if v, _ := famResp.Lookup("value", "v").AsInt64OK(); v != 22 {
		t.Fatalf("findAndModify exact _id new v=%d, want 22", v)
	}
	assertOK(t, serveCommand(t, server, 3, bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "admin"},
	}))
}

func TestMongoTxn_FindAndModifyOversizedReplyDoesNotStageWrite(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)
	bigPayload := strings.Repeat("a", 512)
	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "items"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "big1"}, {Key: "pad", Value: bigPayload}},
		}},
		{Key: "$db", Value: "testdb"},
	}))

	// Limit maxMessageSizeBytes so the findAndModify reply containing bigPayload overflows.
	server.MaxMessageLength = 256
	lsid := makeTestLSID(97)
	famResp := serveCommand(t, server, 2, bson.D{
		{Key: "findAndModify", Value: "items"},
		{Key: "query", Value: bson.D{{Key: "_id", Value: "big1"}}},
		{Key: "remove", Value: true},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "testdb"},
	})
	assertCommandErrorCode(t, famResp, commandCodeBadValue, "BadValue")

	// Restore limit; oversized findAndModify aborted the txn without staging the delete.
	server.MaxMessageLength = 0
	commitResp := serveCommand(t, server, 3, bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "admin"},
	})
	assertCommandErrorCode(t, commitResp, mongoTxnCodeNoSuchTransaction, "NoSuchTransaction")

	findResp := serveCommand(t, server, 4, bson.D{
		{Key: "find", Value: "items"},
		{Key: "filter", Value: bson.D{{Key: "_id", Value: "big1"}}},
		{Key: "$db", Value: "testdb"},
	})
	assertOK(t, findResp)
	vals, err := findResp.Lookup("cursor", "firstBatch").Array().Values()
	if err != nil || len(vals) != 1 {
		t.Fatalf("expected big1 to remain untouched after oversized findAndModify reply, got err=%v vals=%v", err, vals)
	}
}

func TestMongoTxn_CommitTransactionRetryMajorityWriteConcern(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)
	lsid := makeTestLSID(98)

	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "items"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "m1"}, {Key: "v", Value: int64(1)}}}},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "testdb"},
	}))

	// Initial commit with driver-shaped majority + wtimeout writeConcern.
	assertOK(t, serveCommand(t, server, 2, bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
		{Key: "writeConcern", Value: bson.D{
			{Key: "w", Value: "majority"},
			{Key: "wtimeout", Value: int32(10000)},
		}},
		{Key: "$db", Value: "admin"},
	}))

	// Retry commitTransaction with driver-shaped {w: "majority", wtimeout: 10000}.
	assertOK(t, serveCommand(t, server, 3, bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
		{Key: "writeConcern", Value: bson.D{
			{Key: "w", Value: "majority"},
			{Key: "wtimeout", Value: int32(10000)},
		}},
		{Key: "$db", Value: "admin"},
	}))
}

func TestMongoTxn_SessionHighWaterMarkRejectsOlderTxnNumberAfterCommitOrAbort(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)
	lsid := makeTestLSID(99)

	// 1. Start + commit txnNumber: 2.
	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "items"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "hw_2"}}}},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(2)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "testdb"},
	}))
	assertOK(t, serveCommand(t, server, 2, bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(2)},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "admin"},
	}))

	// Attempting to start unseen older txnNumber: 1 on the same session must fail with TransactionTooOld (225).
	tooOldAfterCommit := serveCommand(t, server, 3, bson.D{
		{Key: "insert", Value: "items"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "hw_1"}}}},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "testdb"},
	})
	assertCommandErrorCode(t, tooOldAfterCommit, mongoTxnCodeTransactionTooOld, "TransactionTooOld")

	// 2. Start + abort txnNumber: 4.
	assertOK(t, serveCommand(t, server, 4, bson.D{
		{Key: "insert", Value: "items"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "hw_4"}}}},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(4)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "testdb"},
	}))
	assertOK(t, serveCommand(t, server, 5, bson.D{
		{Key: "abortTransaction", Value: int32(1)},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(4)},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "admin"},
	}))

	// Attempting to start unseen older txnNumber: 3 on the same session must fail with TransactionTooOld (225).
	tooOldAfterAbort := serveCommand(t, server, 6, bson.D{
		{Key: "insert", Value: "items"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "hw_3"}}}},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(3)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "testdb"},
	})
	assertCommandErrorCode(t, tooOldAfterAbort, mongoTxnCodeTransactionTooOld, "TransactionTooOld")

	// 3. Retrying commitTransaction on completed txnNumber: 2 still returns {ok: 1} even when txnNumber: 4 is the high-water mark.
	assertOK(t, serveCommand(t, server, 7, bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(2)},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "admin"},
	}))

	// Retrying abortTransaction on completed txnNumber: 4 still returns {ok: 1}.
	assertOK(t, serveCommand(t, server, 8, bson.D{
		{Key: "abortTransaction", Value: int32(1)},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(4)},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "admin"},
	}))

	// 4. DropSession clears the high-water mark for the session.
	var uuid [16]byte
	uuid[0] = 99
	uuid[15] = 99
	server.txnManagerForServer().DropSession(AuthUser{}, uuid)

	assertOK(t, serveCommand(t, server, 9, bson.D{
		{Key: "insert", Value: "items"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "hw_1_after_drop"}}}},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "testdb"},
	}))
	assertOK(t, serveCommand(t, server, 10, bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "admin"},
	}))

	// 5. Sweep evicts expired high-water marks after mongoTxnCompletedOutcomeTT.
	mgr := server.txnManagerForServer()
	mgr.Sweep(time.Now().Add(mongoTxnCompletedOutcomeTT + time.Second).UnixNano())
	mgr.mu.Lock()
	gotHW := len(mgr.sessionHighWater)
	gotHWOrder := len(mgr.hwOrder)
	mgr.mu.Unlock()
	if gotHW != 0 || gotHWOrder != 0 {
		t.Fatalf("after TTL sweep: len(sessionHighWater)=%d len(hwOrder)=%d, want 0, 0", gotHW, gotHWOrder)
	}
}
