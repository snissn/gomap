package mongogateway

import (
	"context"
	"strings"
	"testing"

	"github.com/snissn/gomap/TreeDB/mongo_gateway/wire"
	"go.mongodb.org/mongo-driver/v2/bson"
)

var benchmarkFilterWriteReplySink []byte

func makeFilterWriteWireMsg(b *testing.B, cmd bson.D) (wire.Header, []byte) {
	b.Helper()
	rawCmd := mustDocument(b, cmd)
	msgBytes, err := wire.AppendMsgMessage(nil, 1, 0, 0, rawCmd)
	if err != nil {
		b.Fatalf("AppendMsgMessage: %v", err)
	}
	hdr, err := wire.ParseHeader(msgBytes[:wire.HeaderLen])
	if err != nil {
		b.Fatalf("ParseHeader: %v", err)
	}
	return hdr, msgBytes[wire.HeaderLen:]
}

func BenchmarkFilterWriteUpdateManyIndexed(b *testing.B) {
	server := newMongoCompatibilityMatrixServer(b)
	const fixtureDocs = 2000
	docs := make(bson.A, fixtureDocs)
	for i := 0; i < fixtureDocs; i++ {
		docs[i] = bson.D{
			{Key: "_id", Value: int32(i)},
			{Key: "age", Value: int32(18 + (i % 60))},
			{Key: "counter", Value: int64(0)},
			{Key: "tag", Value: "alpha"},
		}
	}
	assertOK(b, serveCommand(b, server, 1, bson.D{
		{Key: "insert", Value: "users_idx"},
		{Key: "documents", Value: docs},
		{Key: "$db", Value: "app"},
	}))
	assertOK(b, serveCommand(b, server, 2, bson.D{
		{Key: "createIndexes", Value: "users_idx"},
		{Key: "indexes", Value: bson.A{
			bson.D{{Key: "key", Value: bson.D{{Key: "age", Value: int32(1)}}}, {Key: "name", Value: "age_1"}},
		}},
		{Key: "$db", Value: "app"},
	}))

	hdr, body := makeFilterWriteWireMsg(b, bson.D{
		{Key: "update", Value: "users_idx"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "age", Value: int32(50)}}},
			{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "counter", Value: int64(1)}}}}},
			{Key: "multi", Value: true},
		}}},
		{Key: "$db", Value: "app"},
	})
	dst := make([]byte, 0, 4096)

	// Verify expected match count (33 docs for age=50 in 2000 docs mod 60).
	checkDoc := serveCommand(b, server, 3, bson.D{
		{Key: "update", Value: "users_idx"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "age", Value: int32(50)}}},
			{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "counter", Value: int64(1)}}}}},
			{Key: "multi", Value: true},
		}}},
		{Key: "$db", Value: "app"},
	})
	assertOK(b, checkDoc)
	assertInt32(b, checkDoc, "n", 33)
	assertInt32(b, checkDoc, "nModified", 33)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		resp, _, err := server.handleMessageInto(context.Background(), dst[:0], hdr, body, 0)
		if err != nil {
			b.Fatal(err)
		}
		benchmarkFilterWriteReplySink = resp
	}
	b.StopTimer()
	if b.Elapsed() > 0 {
		b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "ops/s")
	}
}

func BenchmarkFilterWriteUpdateManyUnindexed(b *testing.B) {
	server := newMongoCompatibilityMatrixServer(b)
	const fixtureDocs = 2000
	docs := make(bson.A, fixtureDocs)
	for i := 0; i < fixtureDocs; i++ {
		docs[i] = bson.D{
			{Key: "_id", Value: int32(i)},
			{Key: "age", Value: int32(18 + (i % 60))},
			{Key: "counter", Value: int64(0)},
			{Key: "tag", Value: "alpha"},
		}
	}
	assertOK(b, serveCommand(b, server, 1, bson.D{
		{Key: "insert", Value: "users_noidx"},
		{Key: "documents", Value: docs},
		{Key: "$db", Value: "app"},
	}))

	hdr, body := makeFilterWriteWireMsg(b, bson.D{
		{Key: "update", Value: "users_noidx"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "age", Value: int32(50)}}},
			{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "counter", Value: int64(1)}}}}},
			{Key: "multi", Value: true},
		}}},
		{Key: "$db", Value: "app"},
	})
	dst := make([]byte, 0, 4096)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		resp, _, err := server.handleMessageInto(context.Background(), dst[:0], hdr, body, 0)
		if err != nil {
			b.Fatal(err)
		}
		benchmarkFilterWriteReplySink = resp
	}
	b.StopTimer()
	if b.Elapsed() > 0 {
		b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "ops/s")
	}
}

func benchmarkFindAndModifyRemoveSort(b *testing.B, indexed bool) {
	server := newMongoCompatibilityMatrixServer(b)
	const batchSize = 200
	collName := "jobs_sort"
	if indexed {
		collName = "jobs_sort_idx"
		assertOK(b, serveCommand(b, server, 1, bson.D{
			{Key: "createIndexes", Value: collName},
			{Key: "indexes", Value: bson.A{
				bson.D{{Key: "key", Value: bson.D{{Key: "priority", Value: int32(1)}}}, {Key: "name", Value: "priority_1"}},
			}},
			{Key: "$db", Value: "app"},
		}))
	}

	nextID := int32(0)
	refill := func() {
		docs := make(bson.A, batchSize)
		for i := 0; i < batchSize; i++ {
			docs[i] = bson.D{
				{Key: "_id", Value: nextID},
				{Key: "priority", Value: int32((i * 37) % batchSize)},
				{Key: "status", Value: "queued"},
				{Key: "payload", Value: "job-payload-data"},
			}
			nextID++
		}
		assertOK(b, serveCommand(b, server, 2, bson.D{
			{Key: "insert", Value: collName},
			{Key: "documents", Value: docs},
			{Key: "$db", Value: "app"},
		}))
	}
	refill()

	var query bson.D
	if indexed {
		query = bson.D{}
	} else {
		query = bson.D{{Key: "status", Value: "queued"}}
	}
	hdr, body := makeFilterWriteWireMsg(b, bson.D{
		{Key: "findAndModify", Value: collName},
		{Key: "query", Value: query},
		{Key: "sort", Value: bson.D{{Key: "priority", Value: int32(1)}}},
		{Key: "remove", Value: true},
		{Key: "$db", Value: "app"},
	})
	dst := make([]byte, 0, 4096)

	remaining := batchSize
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if remaining == 0 {
			b.StopTimer()
			refill()
			remaining = batchSize
			b.StartTimer()
		}
		resp, _, err := server.handleMessageInto(context.Background(), dst[:0], hdr, body, 0)
		if err != nil {
			b.Fatal(err)
		}
		benchmarkFilterWriteReplySink = resp
		remaining--
	}
	b.StopTimer()
	if b.Elapsed() > 0 {
		b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "ops/s")
	}
}

func BenchmarkFilterWriteFindAndModifyRemoveSort(b *testing.B) {
	b.Run("unindexed", func(b *testing.B) {
		benchmarkFindAndModifyRemoveSort(b, false)
	})
	b.Run("indexed", func(b *testing.B) {
		benchmarkFindAndModifyRemoveSort(b, true)
	})
}

func TestFilterWriteUpdateManyIndexedSemantics(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)
	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "createIndexes", Value: "items"},
		{Key: "indexes", Value: bson.A{
			bson.D{{Key: "key", Value: bson.D{{Key: "age", Value: int32(1)}}}, {Key: "name", Value: "age_1"}},
			bson.D{{Key: "key", Value: bson.D{{Key: "email", Value: int32(1)}}}, {Key: "name", Value: "email_1"}, {Key: "unique", Value: true}},
		}},
		{Key: "$db", Value: "app"},
	}))
	assertOK(t, serveCommand(t, server, 2, bson.D{
		{Key: "insert", Value: "items"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: int32(1)}, {Key: "age", Value: int32(25)}, {Key: "active", Value: true}, {Key: "email", Value: "a@x.com"}, {Key: "count", Value: int32(0)}},
			bson.D{{Key: "_id", Value: int32(2)}, {Key: "age", Value: int32(25)}, {Key: "active", Value: false}, {Key: "email", Value: "b@x.com"}, {Key: "count", Value: int32(0)}},
			bson.D{{Key: "_id", Value: int32(3)}, {Key: "age", Value: int32(30)}, {Key: "active", Value: true}, {Key: "email", Value: "c@x.com"}, {Key: "count", Value: int32(0)}},
			bson.D{{Key: "_id", Value: int32(4)}, {Key: "age", Value: "not-a-number"}, {Key: "active", Value: true}, {Key: "email", Value: "d@x.com"}, {Key: "count", Value: int32(0)}},
		}},
		{Key: "$db", Value: "app"},
	}))

	// 1. Indexed equality update on non-unique field (fast path with unique index present).
	res := serveCommand(t, server, 3, bson.D{
		{Key: "update", Value: "items"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "age", Value: int32(25)}}},
			{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "count", Value: int32(1)}}}}},
			{Key: "multi", Value: true},
		}}},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, res)
	assertInt32(t, res, "n", 2)
	assertInt32(t, res, "nModified", 2)

	// 2. No-op update reports n=2, nModified=0.
	noop := serveCommand(t, server, 4, bson.D{
		{Key: "update", Value: "items"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "age", Value: int32(25)}}},
			{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "count", Value: int32(1)}}}}},
			{Key: "multi", Value: true},
		}}},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, noop)
	assertInt32(t, noop, "n", 2)
	assertInt32(t, noop, "nModified", 0)

	// 3. Indexed equality + residual predicate only updates matching subset.
	resid := serveCommand(t, server, 5, bson.D{
		{Key: "update", Value: "items"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "age", Value: int32(25)}, {Key: "active", Value: true}}},
			{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "count", Value: int32(10)}}}}},
			{Key: "multi", Value: true},
		}}},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, resid)
	assertInt32(t, resid, "n", 1)
	assertInt32(t, resid, "nModified", 1)

	// 4. Indexed range query respects BSON type-bracketing (excludes string "not-a-number").
	rng := serveCommand(t, server, 6, bson.D{
		{Key: "update", Value: "items"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "age", Value: bson.D{{Key: "$gte", Value: int32(25)}}}}},
			{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "count", Value: int32(100)}}}}},
			{Key: "multi", Value: true},
		}}},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, rng)
	assertInt32(t, rng, "n", 3)
	assertInt32(t, rng, "nModified", 3)

	// 5. Indexed $in deduplicates repeated values.
	inRes := serveCommand(t, server, 7, bson.D{
		{Key: "update", Value: "items"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "age", Value: bson.D{{Key: "$in", Value: bson.A{int32(25), int32(25), int32(30)}}}}}},
			{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "count", Value: int32(1)}}}}},
			{Key: "multi", Value: true},
		}}},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, inRes)
	assertInt32(t, inRes, "n", 3)
	assertInt32(t, inRes, "nModified", 3)

	// 6. Predicate drift between Stage 1 (indexed selection) and Stage 2 (batch update)
	// excludes the drifted document from both matched and modified counts.
	driftedOnce := false
	server.filterWriteSelectedHook = func() {
		if driftedOnce {
			return
		}
		driftedOnce = true
		assertOK(t, serveCommand(t, server, 8, bson.D{
			{Key: "update", Value: "items"},
			{Key: "updates", Value: bson.A{bson.D{
				{Key: "q", Value: bson.D{{Key: "_id", Value: int32(2)}}},
				{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "age", Value: int32(99)}}}}},
			}}},
			{Key: "$db", Value: "app"},
		}))
	}
	driftRes := serveCommand(t, server, 9, bson.D{
		{Key: "update", Value: "items"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "age", Value: int32(25)}}},
			{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "drifted_check", Value: true}}}}},
			{Key: "multi", Value: true},
		}}},
		{Key: "$db", Value: "app"},
	})
	server.filterWriteSelectedHook = nil
	assertOK(t, driftRes)
	assertInt32(t, driftRes, "n", 1)
	assertInt32(t, driftRes, "nModified", 1)

	// 7. Unique index violation falls back cleanly and reports a writeError.
	dupRes := serveCommand(t, server, 10, bson.D{
		{Key: "update", Value: "items"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "age", Value: bson.D{{Key: "$gte", Value: int32(25)}}}}},
			{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "email", Value: "dup@x.com"}}}}},
			{Key: "multi", Value: true},
		}}},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, dupRes)
	if _, ok := bson.Raw(dupRes).Lookup("writeErrors").ArrayOK(); !ok {
		t.Fatalf("expected unique index writeErrors, got %s", dupRes)
	}
}

func TestFilterWriteFindAndModifySortedEdgeCases(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)
	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "tasks"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "t3"}, {Key: "priority", Value: int32(10)}, {Key: "seq", Value: int32(1)}},
			bson.D{{Key: "_id", Value: "t1"}, {Key: "priority", Value: int32(10)}, {Key: "seq", Value: int32(2)}},
			bson.D{{Key: "_id", Value: "t2"}, {Key: "priority", Value: int32(5)}, {Key: "seq", Value: int32(3)}},
			bson.D{{Key: "_id", Value: "t0"}, {Key: "seq", Value: int32(4)}}, // missing priority sorts before numbers
		}},
		{Key: "$db", Value: "app"},
	}))

	// 1. Ascending sort picks missing priority (t0) first.
	r1 := serveCommand(t, server, 2, bson.D{
		{Key: "findAndModify", Value: "tasks"},
		{Key: "query", Value: bson.D{}},
		{Key: "sort", Value: bson.D{{Key: "priority", Value: int32(1)}}},
		{Key: "remove", Value: true},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, r1)
	if id, _ := r1.Lookup("value").Document().Lookup("_id").StringValueOK(); id != "t0" {
		t.Fatalf("expected t0 (missing priority), got %q", id)
	}

	// 2. Descending sort with tie on priority=10 tie-breaks by ascending _id -> t1 before t3.
	r2 := serveCommand(t, server, 3, bson.D{
		{Key: "findAndModify", Value: "tasks"},
		{Key: "query", Value: bson.D{}},
		{Key: "sort", Value: bson.D{{Key: "priority", Value: int32(-1)}}},
		{Key: "remove", Value: true},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, r2)
	if id, _ := r2.Lookup("value").Document().Lookup("_id").StringValueOK(); id != "t1" {
		t.Fatalf("expected t1 (priority 10, _id tie-break), got %q", id)
	}

	// 3. Multi-field sort on remaining docs (t2: p=5, t3: p=10) with update.
	r3 := serveCommand(t, server, 4, bson.D{
		{Key: "findAndModify", Value: "tasks"},
		{Key: "query", Value: bson.D{}},
		{Key: "sort", Value: bson.D{{Key: "priority", Value: int32(1)}, {Key: "seq", Value: int32(-1)}}},
		{Key: "update", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "done", Value: true}}}}},
		{Key: "new", Value: true},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, r3)
	if id, _ := r3.Lookup("value").Document().Lookup("_id").StringValueOK(); id != "t2" {
		t.Fatalf("expected t2, got %q", id)
	}

	// 4. Dotted sort path rejects array traversal.
	assertOK(t, serveCommand(t, server, 5, bson.D{
		{Key: "insert", Value: "arrsort"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "a1"}, {Key: "nested", Value: bson.A{bson.D{{Key: "k", Value: int32(1)}}}}},
		}},
		{Key: "$db", Value: "app"},
	}))
	badSort := serveCommand(t, server, 6, bson.D{
		{Key: "findAndModify", Value: "arrsort"},
		{Key: "query", Value: bson.D{}},
		{Key: "sort", Value: bson.D{{Key: "nested.k", Value: int32(1)}}},
		{Key: "remove", Value: true},
		{Key: "$db", Value: "app"},
	})
	assertCommandError(t, badSort, "BadValue")
	if msg, _ := badSort.Lookup("errmsg").StringValueOK(); !strings.Contains(msg, "dotted sort") {
		t.Fatalf("unexpected dotted sort error: %q", msg)
	}

	// 5. MaxFindScanDocuments cap is enforced on streaming top-1 scan.
	server.MaxFindScanDocuments = 1
	capErr := serveCommand(t, server, 7, bson.D{
		{Key: "findAndModify", Value: "tasks"},
		{Key: "query", Value: bson.D{}},
		{Key: "sort", Value: bson.D{{Key: "priority", Value: int32(1)}}},
		{Key: "remove", Value: true},
		{Key: "$db", Value: "app"},
	})
	assertCommandError(t, capErr, "BadValue")
}
