package mongogateway

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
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

func TestFilterWriteUpdateManyArrayCapableDisjointRangeBounds(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)
	server.DefaultCollectionOptions.AllowArrayValuesInIndex = true
	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "createIndexes", Value: "scores"},
		{Key: "indexes", Value: bson.A{
			bson.D{{Key: "key", Value: bson.D{{Key: "score", Value: int32(1)}}}, {Key: "name", Value: "score_1"}},
		}},
		{Key: "$db", Value: "app"},
	}))
	assertOK(t, serveCommand(t, server, 2, bson.D{
		{Key: "insert", Value: "scores"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "m1"}, {Key: "score", Value: bson.A{int32(2), int32(9)}}, {Key: "hit", Value: false}},
			bson.D{{Key: "_id", Value: "m2"}, {Key: "score", Value: bson.A{int32(4)}}, {Key: "hit", Value: false}},
		}},
		{Key: "$db", Value: "app"},
	}))

	// {score: [2, 9]} satisfies both $gt:5 (via 9) and $lt:3 (via 2).
	res := serveCommand(t, server, 3, bson.D{
		{Key: "update", Value: "scores"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "score", Value: bson.D{{Key: "$gt", Value: int32(5)}, {Key: "$lt", Value: int32(3)}}}}},
			{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "hit", Value: true}}}}},
			{Key: "multi", Value: true},
		}}},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, res)
	assertInt32(t, res, "n", 1)
	assertInt32(t, res, "nModified", 1)

	findM1 := serveCommand(t, server, 4, bson.D{{Key: "find", Value: "scores"}, {Key: "filter", Value: bson.D{{Key: "_id", Value: "m1"}}}, {Key: "$db", Value: "app"}})
	if hit, _ := cursorFirstBatch(t, findM1)[0].Lookup("hit").BooleanOK(); !hit {
		t.Fatalf("expected m1 to be updated, got %s", findM1)
	}
}

func TestFilterWriteUpdateManyBatchFailurePreservesPrefix(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)
	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "createIndexes", Value: "prefix_err"},
		{Key: "indexes", Value: bson.A{
			bson.D{{Key: "key", Value: bson.D{{Key: "tag", Value: int32(1)}}}, {Key: "name", Value: "tag_1"}},
		}},
		{Key: "$db", Value: "app"},
	}))
	assertOK(t, serveCommand(t, server, 2, bson.D{
		{Key: "insert", Value: "prefix_err"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: int32(1)}, {Key: "tag", Value: "g"}, {Key: "counter", Value: int32(1)}},
			bson.D{{Key: "_id", Value: int32(2)}, {Key: "tag", Value: "g"}, {Key: "counter", Value: int32(2)}},
			bson.D{{Key: "_id", Value: int32(3)}, {Key: "tag", Value: "g"}, {Key: "counter", Value: "not-a-number"}},
		}},
		{Key: "$db", Value: "app"},
	}))

	res := serveCommand(t, server, 3, bson.D{
		{Key: "update", Value: "prefix_err"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "tag", Value: "g"}}},
			{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "counter", Value: int32(1)}}}}},
			{Key: "multi", Value: true},
		}}},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, res)
	if _, ok := bson.Raw(res).Lookup("writeErrors").ArrayOK(); !ok {
		t.Fatalf("expected writeErrors for non-numeric $inc on doc 3, got %s", res)
	}
	assertInt32(t, res, "n", 2)
	assertInt32(t, res, "nModified", 2)

	for _, tc := range []struct {
		id   int32
		want int64
	}{{1, 2}, {2, 3}} {
		find := serveCommand(t, server, 4, bson.D{{Key: "find", Value: "prefix_err"}, {Key: "filter", Value: bson.D{{Key: "_id", Value: tc.id}}}, {Key: "$db", Value: "app"}})
		got, ok := cursorFirstBatch(t, find)[0].Lookup("counter").AsInt64OK()
		if !ok || got != tc.want {
			t.Fatalf("doc %d counter=%d ok=%v, want %d", tc.id, got, ok, tc.want)
		}
	}
}

func TestFilterWriteFindAndModifyUnsortedRemoveUsesIndexBeyondScanCap(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)
	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "createIndexes", Value: "haystack"},
		{Key: "indexes", Value: bson.A{
			bson.D{{Key: "key", Value: bson.D{{Key: "tag", Value: int32(1)}}}, {Key: "name", Value: "tag_1"}},
		}},
		{Key: "$db", Value: "app"},
	}))
	docs := make(bson.A, 20)
	for i := 0; i < 20; i++ {
		tag := "hay"
		if i == 19 {
			tag = "needle"
		}
		docs[i] = bson.D{{Key: "_id", Value: int32(i)}, {Key: "tag", Value: tag}}
	}
	assertOK(t, serveCommand(t, server, 2, bson.D{
		{Key: "insert", Value: "haystack"},
		{Key: "documents", Value: docs},
		{Key: "$db", Value: "app"},
	}))

	// MaxFindScanDocuments=2 would reject a collection scan before reaching _id=19,
	// but the secondary index on tag has only 1 matching candidate.
	server.MaxFindScanDocuments = 2
	rem := serveCommand(t, server, 3, bson.D{
		{Key: "findAndModify", Value: "haystack"},
		{Key: "query", Value: bson.D{{Key: "tag", Value: "needle"}}},
		{Key: "remove", Value: true},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, rem)
	valDoc, ok := rem.Lookup("value").DocumentOK()
	if !ok {
		t.Fatalf("expected removed document, got %s", rem)
	}
	if id, _ := valDoc.Lookup("_id").Int32OK(); id != 19 {
		t.Fatalf("expected removed _id=19, got %d", id)
	}
}

func TestFilterWriteUpdateManyNonScalarEqualityFallsBackToScan(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)
	server.DefaultCollectionOptions.AllowArrayValuesInIndex = true
	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "createIndexes", Value: "arr_eq"},
		{Key: "indexes", Value: bson.A{
			bson.D{{Key: "key", Value: bson.D{{Key: "score", Value: int32(1)}}}, {Key: "name", Value: "score_1"}},
		}},
		{Key: "$db", Value: "app"},
	}))
	assertOK(t, serveCommand(t, server, 2, bson.D{
		{Key: "insert", Value: "arr_eq"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "a1"}, {Key: "score", Value: bson.A{int32(2), int32(9)}}, {Key: "hit", Value: false}},
			bson.D{{Key: "_id", Value: "a2"}, {Key: "score", Value: bson.A{int32(9), int32(2)}}, {Key: "hit", Value: false}},
		}},
		{Key: "$db", Value: "app"},
	}))

	// Exact array equality {score: [2, 9]} cannot be encoded as a single index
	// scalar; updateMany must fall back to scanning rather than skipping it.
	res := serveCommand(t, server, 3, bson.D{
		{Key: "update", Value: "arr_eq"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "score", Value: bson.A{int32(2), int32(9)}}}},
			{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "hit", Value: true}}}}},
			{Key: "multi", Value: true},
		}}},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, res)
	assertInt32(t, res, "n", 1)
	assertInt32(t, res, "nModified", 1)

	findA1 := serveCommand(t, server, 4, bson.D{{Key: "find", Value: "arr_eq"}, {Key: "filter", Value: bson.D{{Key: "_id", Value: "a1"}}}, {Key: "$db", Value: "app"}})
	if hit, _ := cursorFirstBatch(t, findA1)[0].Lookup("hit").BooleanOK(); !hit {
		t.Fatalf("expected a1 to be updated via scan fallback, got %s", findA1)
	}
}

func TestFilterWriteUpdateManyUniqueKeyShiftPreservesDuplicateKeyError(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)
	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "createIndexes", Value: "uniq_shift"},
		{Key: "indexes", Value: bson.A{
			bson.D{{Key: "key", Value: bson.D{{Key: "x", Value: int32(1)}}}, {Key: "name", Value: "x_1"}, {Key: "unique", Value: true}},
		}},
		{Key: "$db", Value: "app"},
	}))
	assertOK(t, serveCommand(t, server, 2, bson.D{
		{Key: "insert", Value: "uniq_shift"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: int32(1)}, {Key: "tag", Value: "g"}, {Key: "x", Value: int32(1)}},
			bson.D{{Key: "_id", Value: int32(2)}, {Key: "tag", Value: "g"}, {Key: "x", Value: int32(2)}},
		}},
		{Key: "$db", Value: "app"},
	}))

	// Incrementing x by 1 on both docs must fail with a duplicate-key error on
	// doc 1 (x: 1->2 collides with doc 2's x: 2), matching sequential semantics.
	res := serveCommand(t, server, 3, bson.D{
		{Key: "update", Value: "uniq_shift"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "tag", Value: "g"}}},
			{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "x", Value: int32(1)}}}}},
			{Key: "multi", Value: true},
		}}},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, res)
	if _, ok := bson.Raw(res).Lookup("writeErrors").ArrayOK(); !ok {
		t.Fatalf("expected duplicate-key writeErrors on unique key shift, got %s", res)
	}
	assertInt32(t, res, "n", 0)
	assertInt32(t, res, "nModified", 0)
}

func TestFilterWriteUpdateManyIndexedResidualLargeDocuments(t *testing.T) {
	standalone, err := OpenStandaloneServer(StandaloneOptions{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("OpenStandaloneServer: %v", err)
	}
	defer func() { _ = standalone.Close() }()
	server := standalone.Server
	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "createIndexes", Value: "large_resid"},
		{Key: "indexes", Value: bson.A{
			bson.D{{Key: "key", Value: bson.D{{Key: "bucket", Value: int32(1)}}}, {Key: "name", Value: "bucket_1"}},
		}},
		{Key: "$db", Value: "app"},
	}))

	payload := strings.Repeat("x", 64*1024)
	const totalDocs = 24
	for i := 0; i < totalDocs; i++ {
		ins := serveCommand(t, server, int32(10+i), bson.D{
			{Key: "insert", Value: "large_resid"},
			{Key: "documents", Value: bson.A{bson.D{
				{Key: "_id", Value: int32(i)},
				{Key: "bucket", Value: "hot"},
				{Key: "keep", Value: i%4 == 0},
				{Key: "updated", Value: false},
				{Key: "blob", Value: payload},
			}}},
			{Key: "$db", Value: "app"},
		})
		assertOK(t, ins)
		assertInt32(t, ins, "n", 1)
	}

	res := serveCommand(t, server, 100, bson.D{
		{Key: "update", Value: "large_resid"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "bucket", Value: "hot"}, {Key: "keep", Value: true}}},
			{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "updated", Value: true}}}}},
			{Key: "multi", Value: true},
		}}},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, res)
	assertInt32(t, res, "n", totalDocs/4)
	assertInt32(t, res, "nModified", totalDocs/4)

	for i := 0; i < totalDocs; i++ {
		find := serveCommand(t, server, int32(200+i), bson.D{
			{Key: "find", Value: "large_resid"},
			{Key: "filter", Value: bson.D{{Key: "_id", Value: int32(i)}}},
			{Key: "projection", Value: bson.D{{Key: "updated", Value: int32(1)}}},
			{Key: "$db", Value: "app"},
		})
		got, _ := cursorFirstBatch(t, find)[0].Lookup("updated").BooleanOK()
		want := i%4 == 0
		if got != want {
			t.Fatalf("doc %d updated=%v, want %v", i, got, want)
		}
	}
}

func TestFilterWriteTemplateV1DecoderRefreshAndBudget(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)
	server.DefaultCollectionOptions = collections.CollectionOptions{
		DocumentFormat: collections.DocumentFormatTemplateV1,
	}

	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "tpl_docs"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "d1"}, {Key: "kind", Value: "target"}, {Key: "v", Value: int32(1)}},
			bson.D{{Key: "_id", Value: "d2"}, {Key: "kind", Value: "other"}, {Key: "v", Value: int32(2)}},
			bson.D{{Key: "_id", Value: "d3"}, {Key: "kind", Value: "target"}, {Key: "v", Value: int32(3)}},
		}},
		{Key: "$db", Value: "app"},
	}))

	col, err := server.openCollectionCached("app.tpl_docs")
	if err != nil {
		t.Fatalf("openCollectionCached: %v", err)
	}

	preds, orB, norB, err := parseFindFilter(mustDocument(t, bson.D{{Key: "kind", Value: "target"}}))
	if err != nil {
		t.Fatalf("parseFindFilter: %v", err)
	}
	plan := finalizeFindPlan(findPlan{predicates: preds, orBranches: orB, norBranches: norB})

	// 1. Verify exact budget accounting on single-key and multi-key TemplateV1 borrowed scans.
	budgetOne := newMongoWriteBudget(10)
	key, found, err := server.selectMongoFilterWriteKeyWithBudget(col, plan, budgetOne)
	if err != nil || !found || len(key) == 0 {
		t.Fatalf("selectMongoFilterWriteKeyWithBudget key=%x found=%v err=%v", key, found, err)
	}
	if budgetOne.examinedRemaining != 9 || budgetOne.targetsRemaining != 9 {
		t.Fatalf("selectMongoFilterWriteKeyWithBudget budget examined=%d targets=%d want 9, 9", budgetOne.examinedRemaining, budgetOne.targetsRemaining)
	}

	budgetMany := newMongoWriteBudget(10)
	keys, truncated, err := server.selectMongoFilterWriteKeysBorrowedScan(col, collections.DocumentFormatTemplateV1, plan, budgetMany, 10)
	if err != nil || truncated || len(keys) != 2 {
		t.Fatalf("selectMongoFilterWriteKeysBorrowedScan keys=%d truncated=%v err=%v", len(keys), truncated, err)
	}
	if budgetMany.examinedRemaining != 7 || budgetMany.targetsRemaining != 8 {
		t.Fatalf("selectMongoFilterWriteKeysBorrowedScan budget examined=%d targets=%d want 7, 8", budgetMany.examinedRemaining, budgetMany.targetsRemaining)
	}

	// 2. Concurrent new TemplateV1 shape insertions while filter write selectors run.
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 20; i++ {
			select {
			case <-stop:
				return
			default:
			}
			fieldName := fmt.Sprintf("extra_shape_%d", i)
			_ = serveCommand(t, server, int32(100+i), bson.D{
				{Key: "insert", Value: "tpl_docs"},
				{Key: "documents", Value: bson.A{bson.D{
					{Key: "_id", Value: fmt.Sprintf("dyn_%d", i)},
					{Key: "kind", Value: "target"},
					{Key: fieldName, Value: i},
				}}},
				{Key: "$db", Value: "app"},
			})
		}
	}()

	for iter := 0; iter < 15; iter++ {
		b1 := newMongoWriteBudget(100)
		if _, f, selErr := server.selectMongoFilterWriteKeyWithBudget(col, plan, b1); selErr != nil || !f {
			close(stop)
			wg.Wait()
			t.Fatalf("iter %d selectMongoFilterWriteKeyWithBudget: found=%v err=%v", iter, f, selErr)
		}
		b2 := newMongoWriteBudget(100)
		ks, tr, selErr := server.selectMongoFilterWriteKeysBorrowedScan(col, collections.DocumentFormatTemplateV1, plan, b2, 100)
		if selErr != nil || tr || len(ks) < 2 {
			close(stop)
			wg.Wait()
			t.Fatalf("iter %d selectMongoFilterWriteKeysBorrowedScan: len=%d trunc=%v err=%v", iter, len(ks), tr, selErr)
		}
	}
	close(stop)
	wg.Wait()
}

func TestFilterWriteFindAndModifySortedWithNorUsesIndexBeyondScanCap(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)
	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "createIndexes", Value: "nor_sort"},
		{Key: "indexes", Value: bson.A{
			bson.D{{Key: "key", Value: bson.D{{Key: "x", Value: int32(1)}}}, {Key: "name", Value: "x_1"}},
		}},
		{Key: "$db", Value: "app"},
	}))
	assertOK(t, serveCommand(t, server, 2, bson.D{
		{Key: "insert", Value: "nor_sort"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: int32(1)}, {Key: "x", Value: int32(1)}, {Key: "priority", Value: int32(5)}, {Key: "gone", Value: false}},
			bson.D{{Key: "_id", Value: int32(2)}, {Key: "x", Value: int32(2)}, {Key: "priority", Value: int32(10)}, {Key: "gone", Value: false}},
		}},
		{Key: "$db", Value: "app"},
	}))

	// MaxFindScanDocuments=1 rejects a collection scan before reaching _id=2,
	// but the index on x=2 has only 1 candidate even with a $nor clause + sort.
	server.MaxFindScanDocuments = 1

	// 1. Sorted update with $nor.
	upd := serveCommand(t, server, 3, bson.D{
		{Key: "findAndModify", Value: "nor_sort"},
		{Key: "query", Value: bson.D{
			{Key: "x", Value: int32(2)},
			{Key: "$nor", Value: bson.A{bson.D{{Key: "gone", Value: true}}}},
		}},
		{Key: "sort", Value: bson.D{{Key: "priority", Value: int32(1)}}},
		{Key: "update", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "touched", Value: true}}}}},
		{Key: "new", Value: true},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, upd)
	updVal, ok := upd.Lookup("value").DocumentOK()
	if !ok {
		t.Fatalf("expected updated document, got %s", upd)
	}
	if id, _ := updVal.Lookup("_id").Int32OK(); id != 2 {
		t.Fatalf("expected updated _id=2, got %d", id)
	}

	// 2. Sorted remove with $nor.
	rem := serveCommand(t, server, 4, bson.D{
		{Key: "findAndModify", Value: "nor_sort"},
		{Key: "query", Value: bson.D{
			{Key: "x", Value: int32(2)},
			{Key: "$nor", Value: bson.A{bson.D{{Key: "gone", Value: true}}}},
		}},
		{Key: "sort", Value: bson.D{{Key: "priority", Value: int32(1)}}},
		{Key: "remove", Value: true},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, rem)
	remVal, ok := rem.Lookup("value").DocumentOK()
	if !ok {
		t.Fatalf("expected removed document, got %s", rem)
	}
	if id, _ := remVal.Lookup("_id").Int32OK(); id != 2 {
		t.Fatalf("expected removed _id=2, got %d", id)
	}
}

func TestFilterWriteUpdateManyIndexedResidualDoesNotRetainUnmatchedCandidateKeys(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)
	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "createIndexes", Value: "big_ids"},
		{Key: "indexes", Value: bson.A{
			bson.D{{Key: "key", Value: bson.D{{Key: "bucket", Value: int32(1)}}}, {Key: "name", Value: "bucket_1"}},
		}},
		{Key: "$db", Value: "app"},
	}))

	// 12 docs with 256-byte _id keys (~3 KiB total), only 1 matches residual keep=true.
	idPrefix := strings.Repeat("k", 240)
	docs := make(bson.A, 12)
	for i := 0; i < 12; i++ {
		docs[i] = bson.D{
			{Key: "_id", Value: fmt.Sprintf("%s-%02d", idPrefix, i)},
			{Key: "bucket", Value: "hot"},
			{Key: "keep", Value: i == 11},
		}
	}
	assertOK(t, serveCommand(t, server, 2, bson.D{
		{Key: "insert", Value: "big_ids"},
		{Key: "documents", Value: docs},
		{Key: "$db", Value: "app"},
	}))

	col, err := server.openCollectionCached("app.big_ids")
	if err != nil {
		t.Fatalf("openCollectionCached: %v", err)
	}
	meta := col.MetaView()

	// Tight retainedKeyBytesRemaining allows only 1 matched ~250-byte key, NOT all 12 candidates.
	preds, orB, norB, err := parseFindFilter(mustDocument(t, bson.D{{Key: "bucket", Value: "hot"}, {Key: "keep", Value: true}}))
	if err != nil {
		t.Fatalf("parseFindFilter: %v", err)
	}
	plan := finalizeFindPlan(findPlan{predicates: preds, orBranches: orB, norBranches: norB})
	budget := newMongoWriteBudget(100)
	budget.retainedKeyBytesRemaining = 400
	keys, usedIdx, truncated, err := server.selectMongoFilterWriteKeysIndexed(col, meta, plan, budget, 100)
	if err != nil || !usedIdx || truncated {
		t.Fatalf("selectMongoFilterWriteKeysIndexed used=%v trunc=%v err=%v", usedIdx, truncated, err)
	}
	if len(keys) != 1 {
		t.Fatalf("expected 1 matched key, got %d", len(keys))
	}

	// Multikey / $in dedupe-cap fallback: when seenBytes exceeds dedupeByteCap,
	// selectMongoFilterWriteKeysIndexed restores budget and declines indexed selection.
	inPreds, inOr, inNor, err := parseFindFilter(mustDocument(t, bson.D{
		{Key: "bucket", Value: bson.D{{Key: "$in", Value: bson.A{"hot", "warm"}}}},
		{Key: "keep", Value: true},
	}))
	if err != nil {
		t.Fatalf("parseFindFilter($in): %v", err)
	}
	inPlan := finalizeFindPlan(findPlan{predicates: inPreds, orBranches: inOr, norBranches: inNor})
	dedupeBudget := newMongoWriteBudget(100)
	dedupeBudget.retainedKeyBytesRemaining = 400
	origExamined := dedupeBudget.examinedRemaining
	origTargets := dedupeBudget.targetsRemaining
	origBytes := dedupeBudget.retainedKeyBytesRemaining
	_, usedIdx, truncated, err = server.selectMongoFilterWriteKeysIndexed(col, meta, inPlan, dedupeBudget, 100)
	if err != nil || truncated || usedIdx {
		t.Fatalf("expected clean fallback on dedupe cap: used=%v trunc=%v err=%v", usedIdx, truncated, err)
	}
	if dedupeBudget.examinedRemaining != origExamined || dedupeBudget.targetsRemaining != origTargets || dedupeBudget.retainedKeyBytesRemaining != origBytes {
		t.Fatalf("budget not restored on dedupe cap fallback: got (%d,%d,%d) want (%d,%d,%d)",
			dedupeBudget.examinedRemaining, dedupeBudget.targetsRemaining, dedupeBudget.retainedKeyBytesRemaining,
			origExamined, origTargets, origBytes)
	}
}
