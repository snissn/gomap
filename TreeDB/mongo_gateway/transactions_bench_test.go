package mongogateway

import (
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func execBenchCmd(tb testing.TB, srv *Server, reqID int32, doc bson.D) bson.Raw {
	tb.Helper()
	resp := serveCommand(tb, srv, reqID, doc)
	raw := bson.Raw(resp)
	if okVal, ok := raw.Lookup("ok").DoubleOK(); !ok || okVal != 1 {
		tb.Fatalf("command failed: %v", raw)
	}
	return raw
}

func BenchmarkMongoTxn_SingleNodeTransfer(b *testing.B) {
	const (
		numAccounts    = 64
		initialBalance = int64(1_000_000)
		amount         = int64(1)
	)
	srv := newMongoCompatibilityMatrixServer(b)

	docs := make(bson.A, 0, numAccounts)
	for i := 0; i < numAccounts; i++ {
		docs = append(docs, bson.D{
			{Key: "_id", Value: int32(i)},
			{Key: "balance", Value: initialBalance},
		})
	}
	execBenchCmd(b, srv, 1, bson.D{
		{Key: "insert", Value: "accounts"},
		{Key: "documents", Value: docs},
		{Key: "$db", Value: "bank"},
	})

	lsid := makeTestLSID(0x42)
	var reqID int32 = 2

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		txnNumber := int64(i + 1)
		fromIdx := i % numAccounts
		toIdx := (i + 1) % numAccounts

		execBenchCmd(b, srv, reqID, bson.D{
			{Key: "update", Value: "accounts"},
			{Key: "updates", Value: bson.A{bson.D{
				{Key: "q", Value: bson.D{{Key: "_id", Value: int32(fromIdx)}}},
				{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "balance", Value: -amount}}}}},
			}}},
			{Key: "lsid", Value: lsid},
			{Key: "txnNumber", Value: txnNumber},
			{Key: "startTransaction", Value: true},
			{Key: "autocommit", Value: false},
			{Key: "$db", Value: "bank"},
		})
		reqID++

		execBenchCmd(b, srv, reqID, bson.D{
			{Key: "update", Value: "accounts"},
			{Key: "updates", Value: bson.A{bson.D{
				{Key: "q", Value: bson.D{{Key: "_id", Value: int32(toIdx)}}},
				{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "balance", Value: amount}}}}},
			}}},
			{Key: "lsid", Value: lsid},
			{Key: "txnNumber", Value: txnNumber},
			{Key: "autocommit", Value: false},
			{Key: "$db", Value: "bank"},
		})
		reqID++

		execBenchCmd(b, srv, reqID, bson.D{
			{Key: "commitTransaction", Value: int32(1)},
			{Key: "lsid", Value: lsid},
			{Key: "txnNumber", Value: txnNumber},
			{Key: "autocommit", Value: false},
			{Key: "$db", Value: "admin"},
		})
		reqID++
	}
}

func BenchmarkMongoTxn_RetryableWriteReplay(b *testing.B) {
	const numDocs = 64
	srv := newMongoCompatibilityMatrixServer(b)

	docs := make(bson.A, 0, numDocs)
	for i := 0; i < numDocs; i++ {
		docs = append(docs, bson.D{
			{Key: "_id", Value: int32(i)},
			{Key: "counter", Value: int64(0)},
		})
	}
	execBenchCmd(b, srv, 1, bson.D{
		{Key: "insert", Value: "retry_docs"},
		{Key: "documents", Value: docs},
		{Key: "$db", Value: "bank"},
	})

	lsid := makeTestLSID(0x55)
	var reqID int32 = 2

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		txnNumber := int64(i + 1)
		docID := int32(i % numDocs)
		cmd := bson.D{
			{Key: "update", Value: "retry_docs"},
			{Key: "updates", Value: bson.A{bson.D{
				{Key: "q", Value: bson.D{{Key: "_id", Value: docID}}},
				{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "counter", Value: int64(1)}}}}},
			}}},
			{Key: "lsid", Value: lsid},
			{Key: "txnNumber", Value: txnNumber},
			{Key: "$db", Value: "bank"},
		}

		// Initial execution + immediate cached replay (exact wave_d_retryable_replay pair).
		execBenchCmd(b, srv, reqID, cmd)
		reqID++
		execBenchCmd(b, srv, reqID, cmd)
		reqID++
	}
}

func TestMongoTxn_BenchPatternsParity(t *testing.T) {
	const (
		numAccounts    = 8
		initialBalance = int64(1000)
		transfers      = 32
	)
	srv := newMongoCompatibilityMatrixServer(t)

	docs := make(bson.A, 0, numAccounts)
	for i := 0; i < numAccounts; i++ {
		docs = append(docs, bson.D{
			{Key: "_id", Value: int32(i)},
			{Key: "balance", Value: initialBalance},
		})
	}
	execBenchCmd(t, srv, 1, bson.D{
		{Key: "insert", Value: "accounts"},
		{Key: "documents", Value: docs},
		{Key: "$db", Value: "bank"},
	})

	lsid := makeTestLSID(0x77)
	expected := make([]int64, numAccounts)
	for i := range expected {
		expected[i] = initialBalance
	}
	var reqID int32 = 2

	for i := 0; i < transfers; i++ {
		txnNumber := int64(i + 1)
		fromIdx := i % numAccounts
		toIdx := (i + 1) % numAccounts
		amount := int64((i % 7) + 1)

		execBenchCmd(t, srv, reqID, bson.D{
			{Key: "update", Value: "accounts"},
			{Key: "updates", Value: bson.A{bson.D{
				{Key: "q", Value: bson.D{{Key: "_id", Value: int32(fromIdx)}}},
				{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "balance", Value: -amount}}}}},
			}}},
			{Key: "lsid", Value: lsid},
			{Key: "txnNumber", Value: txnNumber},
			{Key: "startTransaction", Value: true},
			{Key: "autocommit", Value: false},
			{Key: "$db", Value: "bank"},
		})
		reqID++
		execBenchCmd(t, srv, reqID, bson.D{
			{Key: "update", Value: "accounts"},
			{Key: "updates", Value: bson.A{bson.D{
				{Key: "q", Value: bson.D{{Key: "_id", Value: int32(toIdx)}}},
				{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "balance", Value: amount}}}}},
			}}},
			{Key: "lsid", Value: lsid},
			{Key: "txnNumber", Value: txnNumber},
			{Key: "autocommit", Value: false},
			{Key: "$db", Value: "bank"},
		})
		reqID++
		execBenchCmd(t, srv, reqID, bson.D{
			{Key: "commitTransaction", Value: int32(1)},
			{Key: "lsid", Value: lsid},
			{Key: "txnNumber", Value: txnNumber},
			{Key: "autocommit", Value: false},
			{Key: "$db", Value: "admin"},
		})
		reqID++

		expected[fromIdx] -= amount
		expected[toIdx] += amount
	}

	// Verify exact balance conservation.
	for i := 0; i < numAccounts; i++ {
		resp := execBenchCmd(t, srv, reqID, bson.D{
			{Key: "find", Value: "accounts"},
			{Key: "filter", Value: bson.D{{Key: "_id", Value: int32(i)}}},
			{Key: "$db", Value: "bank"},
		})
		reqID++
		batch, ok := resp.Lookup("cursor", "firstBatch").ArrayOK()
		if !ok {
			t.Fatalf("missing firstBatch for account %d: %v", i, resp)
		}
		vals, err := batch.Values()
		if err != nil || len(vals) != 1 {
			t.Fatalf("account %d batch len=%d err=%v", i, len(vals), err)
		}
		got, ok := vals[0].Document().Lookup("balance").AsInt64OK()
		if !ok || got != expected[i] {
			t.Fatalf("account %d balance=%d, want %d", i, got, expected[i])
		}
	}

	// Verify retryable write single-application semantics.
	retryLSID := makeTestLSID(0x88)
	for i := 0; i < 16; i++ {
		cmd := bson.D{
			{Key: "update", Value: "accounts"},
			{Key: "updates", Value: bson.A{bson.D{
				{Key: "q", Value: bson.D{{Key: "_id", Value: int32(0)}}},
				{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "balance", Value: int64(10)}}}}},
			}}},
			{Key: "lsid", Value: retryLSID},
			{Key: "txnNumber", Value: int64(i + 1)},
			{Key: "$db", Value: "bank"},
		}
		execBenchCmd(t, srv, reqID, cmd)
		reqID++
		execBenchCmd(t, srv, reqID, cmd)
		reqID++
		expected[0] += 10
	}

	resp := execBenchCmd(t, srv, reqID, bson.D{
		{Key: "find", Value: "accounts"},
		{Key: "filter", Value: bson.D{{Key: "_id", Value: int32(0)}}},
		{Key: "$db", Value: "bank"},
	})
	batch, _ := resp.Lookup("cursor", "firstBatch").ArrayOK()
	vals, _ := batch.Values()
	got, _ := vals[0].Document().Lookup("balance").AsInt64OK()
	if got != expected[0] {
		t.Fatalf("retryable account 0 balance=%d, want %d", got, expected[0])
	}
}
