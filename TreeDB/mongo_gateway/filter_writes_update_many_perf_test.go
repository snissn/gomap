package mongogateway

import (
	"context"
	"math"
	"strings"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/mongo_gateway/wire"
	"go.mongodb.org/mongo-driver/v2/bson"
)

var benchmarkUpdateManyReplySink []byte

func newUpdateManyPerfTestServer(tb testing.TB) *Server {
	tb.Helper()
	db, err := backenddb.Open(backenddb.Options{Dir: tb.TempDir()})
	if err != nil {
		tb.Fatalf("open backend: %v", err)
	}
	tb.Cleanup(func() { _ = db.Close() })
	server := NewServer()
	server.Collections = collections.NewCollectionManager(db)
	server.DefaultCollectionOptions = collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON}
	return server
}

func TestMongoFilterUpdateManyFastBSONSetIncSemantics(t *testing.T) {
	server := newUpdateManyPerfTestServer(t)

	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "items"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "d1"}, {Key: "group", Value: "a"}, {Key: "count", Value: int32(10)}, {Key: "big", Value: int64(100)}, {Key: "score", Value: float64(1.5)}, {Key: "label", Value: "old"}},
			bson.D{{Key: "_id", Value: "d2"}, {Key: "group", Value: "a"}, {Key: "count", Value: int32(math.MaxInt32)}, {Key: "big", Value: int64(200)}, {Key: "score", Value: int32(2)}, {Key: "label", Value: "old"}},
			bson.D{{Key: "_id", Value: "d3"}, {Key: "group", Value: "b"}, {Key: "count", Value: int32(5)}, {Key: "label", Value: "keep"}},
		}},
		{Key: "$db", Value: "app"},
	}))
	assertOK(t, serveCommand(t, server, 2, bson.D{
		{Key: "createIndexes", Value: "items"},
		{Key: "indexes", Value: bson.A{
			bson.D{{Key: "key", Value: bson.D{{Key: "group", Value: int32(1)}}}, {Key: "name", Value: "group_1"}},
		}},
		{Key: "$db", Value: "app"},
	}))

	// 1. Filtered $set (same-shape + shape-changing + new field).
	resp := serveCommand(t, server, 3, bson.D{
		{Key: "update", Value: "items"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "group", Value: "a"}}},
			{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "label", Value: "updated-longer"}, {Key: "added", Value: true}}}}},
			{Key: "multi", Value: true},
		}}},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, resp)
	assertInt32(t, resp, "n", 2)
	assertInt32(t, resp, "nModified", 2)

	// Re-applying identical $set reports matched=2, modified=0.
	resp = serveCommand(t, server, 4, bson.D{
		{Key: "update", Value: "items"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "group", Value: "a"}}},
			{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "label", Value: "updated-longer"}, {Key: "added", Value: true}}}}},
			{Key: "multi", Value: true},
		}}},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, resp)
	assertInt32(t, resp, "n", 2)
	assertInt32(t, resp, "nModified", 0)

	// 2. Filtered $inc covering int32 stay-int32, int32->int64 promotion, int64, int32->double, and missing field creation.
	resp = serveCommand(t, server, 5, bson.D{
		{Key: "update", Value: "items"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "group", Value: "a"}}},
			{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{
				{Key: "count", Value: int32(1)},
				{Key: "big", Value: int64(5)},
				{Key: "score", Value: float64(0.5)},
				{Key: "missing_inc", Value: int64(7)},
			}}}},
			{Key: "multi", Value: true},
		}}},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, resp)
	assertInt32(t, resp, "n", 2)
	assertInt32(t, resp, "nModified", 2)

	// 3. Combined $set + $inc on filtered docs.
	resp = serveCommand(t, server, 6, bson.D{
		{Key: "update", Value: "items"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "group", Value: "a"}}},
			{Key: "u", Value: bson.D{
				{Key: "$set", Value: bson.D{{Key: "label", Value: "combo"}}},
				{Key: "$inc", Value: bson.D{{Key: "big", Value: int64(10)}}},
			}},
			{Key: "multi", Value: true},
		}}},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, resp)
	assertInt32(t, resp, "n", 2)
	assertInt32(t, resp, "nModified", 2)

	// 4. Match-all $set (routes through UpdateBSONSetBatchIfNoSecondaryUniqueIndexChanges).
	resp = serveCommand(t, server, 7, bson.D{
		{Key: "update", Value: "items"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{}},
			{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "all_tag", Value: "v1"}}}}},
			{Key: "multi", Value: true},
		}}},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, resp)
	assertInt32(t, resp, "n", 3)
	assertInt32(t, resp, "nModified", 3)

	// Verify exact stored field values and types.
	findDoc := func(id string) bson.Raw {
		t.Helper()
		res := serveCommand(t, server, 10, bson.D{
			{Key: "find", Value: "items"},
			{Key: "filter", Value: bson.D{{Key: "_id", Value: id}}},
			{Key: "$db", Value: "app"},
		})
		assertOK(t, res)
		batch := cursorFirstBatch(t, res)
		if len(batch) != 1 {
			t.Fatalf("find %s len=%d want 1", id, len(batch))
		}
		return batch[0]
	}

	d1 := findDoc("d1")
	if v, ok := d1.Lookup("count").Int32OK(); !ok || v != 11 {
		t.Fatalf("d1.count=%v ok=%v want int32(11)", v, ok)
	}
	if v, ok := d1.Lookup("big").Int64OK(); !ok || v != 115 {
		t.Fatalf("d1.big=%v ok=%v want int64(115)", v, ok)
	}
	if v, ok := d1.Lookup("score").DoubleOK(); !ok || v != 2.0 {
		t.Fatalf("d1.score=%v ok=%v want float64(2.0)", v, ok)
	}
	if v, ok := d1.Lookup("missing_inc").Int64OK(); !ok || v != 7 {
		t.Fatalf("d1.missing_inc=%v ok=%v want int64(7)", v, ok)
	}
	if v, ok := d1.Lookup("label").StringValueOK(); !ok || v != "combo" {
		t.Fatalf("d1.label=%q ok=%v want combo", v, ok)
	}
	if v, ok := d1.Lookup("all_tag").StringValueOK(); !ok || v != "v1" {
		t.Fatalf("d1.all_tag=%q ok=%v want v1", v, ok)
	}

	d2 := findDoc("d2")
	// int32(MaxInt32) + int32(1) must promote to int64(MaxInt32+1).
	if v, ok := d2.Lookup("count").Int64OK(); !ok || v != int64(math.MaxInt32)+1 {
		t.Fatalf("d2.count=%v type=%s want int64(%d)", v, d2.Lookup("count").Type, int64(math.MaxInt32)+1)
	}
	if v, ok := d2.Lookup("score").DoubleOK(); !ok || v != 2.5 {
		t.Fatalf("d2.score=%v ok=%v want float64(2.5)", v, ok)
	}

	d3 := findDoc("d3")
	if v, ok := d3.Lookup("count").Int32OK(); !ok || v != 5 {
		t.Fatalf("d3.count=%v ok=%v want 5", v, ok)
	}
	if v, ok := d3.Lookup("label").StringValueOK(); !ok || v != "keep" {
		t.Fatalf("d3.label=%q ok=%v want keep", v, ok)
	}
	if v, ok := d3.Lookup("all_tag").StringValueOK(); !ok || v != "v1" {
		t.Fatalf("d3.all_tag=%q ok=%v want v1", v, ok)
	}
}

func TestMongoFilterUpdateManyFastBSONIncErrors(t *testing.T) {
	server := newUpdateManyPerfTestServer(t)

	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "nums"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "a1"}, {Key: "group", Value: "bad"}, {Key: "v", Value: int64(1)}},
			bson.D{{Key: "_id", Value: "a2"}, {Key: "group", Value: "bad"}, {Key: "v", Value: "not-a-number"}},
			bson.D{{Key: "_id", Value: "o1"}, {Key: "group", Value: "overflow"}, {Key: "v", Value: int64(math.MaxInt64)}},
		}},
		{Key: "$db", Value: "app"},
	}))

	// Non-numeric $inc error falls back sequentially so a1 still updates and a2 reports error.
	resp := serveCommand(t, server, 2, bson.D{
		{Key: "update", Value: "nums"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "group", Value: "bad"}}},
			{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "v", Value: int64(1)}}}}},
			{Key: "multi", Value: true},
		}}},
		{Key: "$db", Value: "app"},
	})
	assertIndexedWriteError(t, resp, 0)
	errmsg, _ := bson.Raw(resp).Lookup("writeErrors").Array().Index(0).Document().Lookup("errmsg").StringValueOK()
	if !strings.Contains(errmsg, "$inc target must be numeric") {
		t.Fatalf("unexpected non-numeric $inc errmsg=%q", errmsg)
	}
	assertInt32(t, resp, "n", 1)
	assertInt32(t, resp, "nModified", 1)

	// Overflow $inc error.
	resp = serveCommand(t, server, 3, bson.D{
		{Key: "update", Value: "nums"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "group", Value: "overflow"}}},
			{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "v", Value: int64(1)}}}}},
			{Key: "multi", Value: true},
		}}},
		{Key: "$db", Value: "app"},
	})
	assertIndexedWriteError(t, resp, 0)
	errmsg, _ = bson.Raw(resp).Lookup("writeErrors").Array().Index(0).Document().Lookup("errmsg").StringValueOK()
	if !strings.Contains(errmsg, "$inc overflow") {
		t.Fatalf("unexpected overflow $inc errmsg=%q", errmsg)
	}
}

func TestMongoFilterUpdateManyFastBSONIncDriftRecheck(t *testing.T) {
	server := newUpdateManyPerfTestServer(t)

	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "users"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "u1"}, {Key: "active", Value: true}, {Key: "counter", Value: int64(10)}},
			bson.D{{Key: "_id", Value: "u2"}, {Key: "active", Value: true}, {Key: "counter", Value: int64(20)}},
		}},
		{Key: "$db", Value: "app"},
	}))

	selected, release := make(chan struct{}), make(chan struct{})
	server.filterWriteSelectedHook = func() { close(selected); <-release }
	result := make(chan commandResult, 1)
	go func() {
		doc, err := serveCommandResult(server, 2, bson.D{
			{Key: "update", Value: "users"},
			{Key: "updates", Value: bson.A{bson.D{
				{Key: "q", Value: bson.D{{Key: "active", Value: true}}},
				{Key: "u", Value: bson.D{
					{Key: "$set", Value: bson.D{{Key: "picked", Value: true}}},
					{Key: "$inc", Value: bson.D{{Key: "counter", Value: int64(1)}}},
				}},
				{Key: "multi", Value: true},
			}}},
			{Key: "$db", Value: "app"},
		})
		result <- commandResult{doc: doc, err: err}
	}()
	awaitMongoFilterWriteSignal(t, selected, "multi $inc filter write selection")
	assertOK(t, serveCommand(t, server, 3, bson.D{
		{Key: "update", Value: "users"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "_id", Value: "u2"}}},
			{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "active", Value: false}}}}},
		}}},
		{Key: "$db", Value: "app"},
	}))
	close(release)
	res := <-result
	if res.err != nil {
		t.Fatal(res.err)
	}
	assertOK(t, res.doc)
	assertInt32(t, res.doc, "n", 1)
	assertInt32(t, res.doc, "nModified", 1)

	findU2 := serveCommand(t, server, 4, bson.D{
		{Key: "find", Value: "users"},
		{Key: "filter", Value: bson.D{{Key: "_id", Value: "u2"}}},
		{Key: "$db", Value: "app"},
	})
	u2 := cursorFirstBatch(t, findU2)[0]
	if !u2.Lookup("picked").IsZero() {
		t.Fatalf("drifted u2 was unexpectedly set: %s", u2)
	}
	if v, ok := u2.Lookup("counter").Int64OK(); !ok || v != 20 {
		t.Fatalf("drifted u2 counter=%v ok=%v want 20", v, ok)
	}
}

func TestMongoFilterUpdateManyBSONFallbackOperators(t *testing.T) {
	server := newUpdateManyPerfTestServer(t)

	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "docs"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "d1"}, {Key: "grp", Value: "a"}, {Key: "nested", Value: bson.D{{Key: "x", Value: int32(1)}}}, {Key: "drop", Value: "yes"}, {Key: "tags", Value: bson.A{"t1"}}},
			bson.D{{Key: "_id", Value: "d2"}, {Key: "grp", Value: "a"}, {Key: "nested", Value: bson.D{{Key: "x", Value: int32(2)}}}, {Key: "drop", Value: "yes"}, {Key: "tags", Value: bson.A{"t2"}}},
		}},
		{Key: "$db", Value: "app"},
	}))

	// Dotted $set, $unset, and $push are ineligible for the raw top-level
	// fast plan and must fall back cleanly on DocumentFormatBSON collections.
	resp := serveCommand(t, server, 2, bson.D{
		{Key: "update", Value: "docs"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "grp", Value: "a"}}},
			{Key: "u", Value: bson.D{
				{Key: "$set", Value: bson.D{{Key: "nested.x", Value: int32(9)}}},
				{Key: "$unset", Value: bson.D{{Key: "drop", Value: ""}}},
				{Key: "$push", Value: bson.D{{Key: "tags", Value: "t3"}}},
			}},
			{Key: "multi", Value: true},
		}}},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, resp)
	assertInt32(t, resp, "n", 2)
	assertInt32(t, resp, "nModified", 2)

	findResp := serveCommand(t, server, 3, bson.D{
		{Key: "find", Value: "docs"},
		{Key: "filter", Value: bson.D{{Key: "_id", Value: "d1"}}},
		{Key: "$db", Value: "app"},
	})
	d1 := cursorFirstBatch(t, findResp)[0]
	if got := d1.Lookup("nested", "x").Int32(); got != 9 {
		t.Fatalf("d1 nested.x=%d want 9", got)
	}
	if !d1.Lookup("drop").IsZero() {
		t.Fatalf("d1 drop was not unset: %s", d1)
	}
	if vals, err := d1.Lookup("tags").Array().Values(); err != nil || len(vals) != 2 {
		t.Fatalf("d1 tags=%s err=%v want 2 elements", d1.Lookup("tags"), err)
	}
}

func TestMongoFilterUpdateManyFastBSONSecondaryUniqueIndexFallback(t *testing.T) {
	server := newUpdateManyPerfTestServer(t)

	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "uniq"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "a"}, {Key: "grp", Value: "x"}, {Key: "code", Value: int64(1)}},
			bson.D{{Key: "_id", Value: "b"}, {Key: "grp", Value: "x"}, {Key: "code", Value: int64(2)}},
		}},
		{Key: "$db", Value: "app"},
	}))
	assertOK(t, serveCommand(t, server, 2, bson.D{
		{Key: "createIndexes", Value: "uniq"},
		{Key: "indexes", Value: bson.A{
			bson.D{{Key: "key", Value: bson.D{{Key: "code", Value: int32(1)}}}, {Key: "name", Value: "code_1"}, {Key: "unique", Value: true}},
		}},
		{Key: "$db", Value: "app"},
	}))

	// 1. Match-all $set targeting a unique index field must fall back sequentially
	// and fail with duplicate key after updating the first doc (or on second doc).
	resp := serveCommand(t, server, 3, bson.D{
		{Key: "update", Value: "uniq"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{}},
			{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "code", Value: int64(99)}}}}},
			{Key: "multi", Value: true},
		}}},
		{Key: "$db", Value: "app"},
	})
	assertIndexedWriteError(t, resp, 0)
	assertInt32(t, resp, "n", 1)
	assertInt32(t, resp, "nModified", 1)

	// 2. Filtered $inc shifting unique code on doc "a" (99 -> 100) while doc "b" has 2.
	// Reset "a" to code=1 so shifting 1->2 collides sequentially with "b" (code=2).
	assertOK(t, serveCommand(t, server, 4, bson.D{
		{Key: "update", Value: "uniq"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "_id", Value: "a"}}},
			{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "code", Value: int64(1)}}}}},
		}}},
		{Key: "$db", Value: "app"},
	}))
	resp = serveCommand(t, server, 5, bson.D{
		{Key: "update", Value: "uniq"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "grp", Value: "x"}}},
			{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "code", Value: int64(1)}}}}},
			{Key: "multi", Value: true},
		}}},
		{Key: "$db", Value: "app"},
	})
	assertIndexedWriteError(t, resp, 0)
	assertInt32(t, resp, "n", 0)
	assertInt32(t, resp, "nModified", 0)
}

func BenchmarkMongoFilterUpdateManyIndexedSetInc(b *testing.B) {
	server := newUpdateManyPerfTestServer(b)

	const fixtureDocs = 512
	docs := make(bson.A, fixtureDocs)
	for i := 0; i < fixtureDocs; i++ {
		docs[i] = bson.D{
			{Key: "_id", Value: int32(i)},
			{Key: "age", Value: int32(18 + (i % 16))}, // 32 matching docs per age bucket
			{Key: "counter", Value: int64(0)},
			{Key: "status", Value: int32(1)},
			{Key: "tag", Value: "steady"},
		}
	}
	assertOK(b, serveCommand(b, server, 1, bson.D{
		{Key: "insert", Value: "upd_many_bench"},
		{Key: "documents", Value: docs},
		{Key: "$db", Value: "app"},
	}))
	assertOK(b, serveCommand(b, server, 2, bson.D{
		{Key: "createIndexes", Value: "upd_many_bench"},
		{Key: "indexes", Value: bson.A{
			bson.D{{Key: "key", Value: bson.D{{Key: "age", Value: int32(1)}}}, {Key: "name", Value: "age_1"}},
		}},
		{Key: "$db", Value: "app"},
	}))

	cases := []struct {
		name string
		cmds []bson.D
	}{
		{
			name: "indexed_filter_set_same_shape",
			cmds: []bson.D{
				{
					{Key: "update", Value: "upd_many_bench"},
					{Key: "updates", Value: bson.A{bson.D{
						{Key: "q", Value: bson.D{{Key: "age", Value: int32(25)}}},
						{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "status", Value: int32(2)}}}}},
						{Key: "multi", Value: true},
					}}},
					{Key: "$db", Value: "app"},
				},
				{
					{Key: "update", Value: "upd_many_bench"},
					{Key: "updates", Value: bson.A{bson.D{
						{Key: "q", Value: bson.D{{Key: "age", Value: int32(25)}}},
						{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "status", Value: int32(1)}}}}},
						{Key: "multi", Value: true},
					}}},
					{Key: "$db", Value: "app"},
				},
			},
		},
		{
			name: "indexed_filter_inc_int64",
			cmds: []bson.D{
				{
					{Key: "update", Value: "upd_many_bench"},
					{Key: "updates", Value: bson.A{bson.D{
						{Key: "q", Value: bson.D{{Key: "age", Value: int32(25)}}},
						{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "counter", Value: int64(1)}}}}},
						{Key: "multi", Value: true},
					}}},
					{Key: "$db", Value: "app"},
				},
			},
		},
		{
			name: "indexed_filter_set_and_inc",
			cmds: []bson.D{
				{
					{Key: "update", Value: "upd_many_bench"},
					{Key: "updates", Value: bson.A{bson.D{
						{Key: "q", Value: bson.D{{Key: "age", Value: int32(25)}}},
						{Key: "u", Value: bson.D{
							{Key: "$set", Value: bson.D{{Key: "status", Value: int32(3)}}},
							{Key: "$inc", Value: bson.D{{Key: "counter", Value: int64(1)}}},
						}},
						{Key: "multi", Value: true},
					}}},
					{Key: "$db", Value: "app"},
				},
				{
					{Key: "update", Value: "upd_many_bench"},
					{Key: "updates", Value: bson.A{bson.D{
						{Key: "q", Value: bson.D{{Key: "age", Value: int32(25)}}},
						{Key: "u", Value: bson.D{
							{Key: "$set", Value: bson.D{{Key: "status", Value: int32(4)}}},
							{Key: "$inc", Value: bson.D{{Key: "counter", Value: int64(1)}}},
						}},
						{Key: "multi", Value: true},
					}}},
					{Key: "$db", Value: "app"},
				},
			},
		},
		{
			name: "match_all_set",
			cmds: []bson.D{
				{
					{Key: "update", Value: "upd_many_bench"},
					{Key: "updates", Value: bson.A{bson.D{
						{Key: "q", Value: bson.D{}},
						{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "status", Value: int32(5)}}}}},
						{Key: "multi", Value: true},
					}}},
					{Key: "$db", Value: "app"},
				},
				{
					{Key: "update", Value: "upd_many_bench"},
					{Key: "updates", Value: bson.A{bson.D{
						{Key: "q", Value: bson.D{}},
						{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "status", Value: int32(6)}}}}},
						{Key: "multi", Value: true},
					}}},
					{Key: "$db", Value: "app"},
				},
			},
		},
		{
			name: "match_all_inc",
			cmds: []bson.D{
				{
					{Key: "update", Value: "upd_many_bench"},
					{Key: "updates", Value: bson.A{bson.D{
						{Key: "q", Value: bson.D{}},
						{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "counter", Value: int64(1)}}}}},
						{Key: "multi", Value: true},
					}}},
					{Key: "$db", Value: "app"},
				},
			},
		},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			type encodedMsg struct {
				hdr  wire.Header
				body []byte
			}
			msgs := make([]encodedMsg, len(tc.cmds))
			for idx, cmd := range tc.cmds {
				rawCmd := mustDocument(b, cmd)
				msgBytes, err := wire.AppendMsgMessage(nil, int32(idx+1), 0, 0, rawCmd)
				if err != nil {
					b.Fatalf("AppendMsgMessage: %v", err)
				}
				hdr, err := wire.ParseHeader(msgBytes[:wire.HeaderLen])
				if err != nil {
					b.Fatalf("ParseHeader: %v", err)
				}
				msgs[idx] = encodedMsg{hdr: hdr, body: msgBytes[wire.HeaderLen:]}
			}
			dst := make([]byte, 0, 4096)

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				m := msgs[i%len(msgs)]
				resp, _, err := server.handleMessageInto(context.Background(), dst[:0], m.hdr, m.body, 0)
				if err != nil {
					b.Fatal(err)
				}
				benchmarkUpdateManyReplySink = resp
			}
		})
	}
}
