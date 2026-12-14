package mongogateway

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
	"github.com/snissn/gomap/TreeDB/mongo_gateway/wire"
	"go.mongodb.org/mongo-driver/v2/bson"
)

var benchmarkDurableUpdateManyReplySink []byte

func openDurableUpdateManyStandalone(tb testing.TB, dir string, maxFindScan int, cowLimits treedb.COWMemtableLimits) *StandaloneServer {
	tb.Helper()
	opts := StandaloneOptions{
		Dir:                      dir,
		Profile:                  treedb.ProfileCommandWALDurable,
		COWMemtableLimits:        cowLimits,
		MaxFindScanDocuments:     maxFindScan,
		DefaultCollectionOptions: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
	}
	standalone, err := OpenStandaloneServer(opts)
	if err != nil {
		tb.Fatalf("OpenStandaloneServer: %v", err)
	}
	return standalone
}

func durableUpdateManySeedDocs(tb testing.TB, server *Server, colName string, totalDocs int) {
	tb.Helper()
	const insertBatch = 1000
	payload := strings.Repeat("p", 128)
	reqID := int32(1)
	idxResp := serveCommand(tb, server, reqID, bson.D{
		{Key: "createIndexes", Value: colName},
		{Key: "indexes", Value: bson.A{
			bson.D{{Key: "key", Value: bson.D{{Key: "age", Value: int32(1)}}}, {Key: "name", Value: "age_1"}},
		}},
		{Key: "$db", Value: "app"},
	})
	if okVal, ok := bson.Raw(idxResp).Lookup("ok").DoubleOK(); !ok || okVal != 1.0 {
		tb.Fatalf("createIndexes failed: %s", bson.Raw(idxResp).String())
	}
	reqID++
	for base := 0; base < totalDocs; base += insertBatch {
		end := min(base+insertBatch, totalDocs)
		docs := make(bson.A, end-base)
		for i := base; i < end; i++ {
			docs[i-base] = bson.D{
				{Key: "_id", Value: int32(i)},
				{Key: "age", Value: int32(18 + (i % 60))},
				{Key: "status", Value: int32(1)},
				{Key: "counter", Value: int64(0)},
				{Key: "tag", Value: "steady"},
				{Key: "payload", Value: payload},
			}
		}
		resp := serveCommand(tb, server, reqID, bson.D{
			{Key: "insert", Value: colName},
			{Key: "documents", Value: docs},
			{Key: "$db", Value: "app"},
		})
		if okVal, ok := bson.Raw(resp).Lookup("ok").DoubleOK(); !ok || okVal != 1.0 {
			tb.Fatalf("insert batch base=%d failed: %s", base, bson.Raw(resp).String())
		}
		reqID++
	}
}

func TestMongoFilterUpdateManyDurableReopen(t *testing.T) {
	dir := t.TempDir()
	const totalDocs = 12000
	// age = 18 + (i % 60); age in [20, 29) matches 9/60 = 15% = 1,800 docs.
	// Use [20, 40) -> 20/60 = 4,000 docs (spans >2048 default chunk boundary).
	const wantMatched = 4000

	standalone := openDurableUpdateManyStandalone(t, dir, 50_000, treedb.COWMemtableLimits{})
	durableUpdateManySeedDocs(t, standalone.Server, "users", totalDocs)

	resp := serveCommand(t, standalone.Server, 100, bson.D{
		{Key: "update", Value: "users"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "age", Value: bson.D{{Key: "$gte", Value: int32(20)}, {Key: "$lt", Value: int32(40)}}}}},
			{Key: "u", Value: bson.D{
				{Key: "$set", Value: bson.D{{Key: "status", Value: int32(7)}}},
				{Key: "$inc", Value: bson.D{{Key: "counter", Value: int64(3)}}},
			}},
			{Key: "multi", Value: true},
		}}},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, resp)
	assertInt32(t, resp, "n", wantMatched)
	assertInt32(t, resp, "nModified", wantMatched)

	if err := standalone.Close(); err != nil {
		t.Fatalf("close before reopen: %v", err)
	}

	reopened := openDurableUpdateManyStandalone(t, dir, 50_000, treedb.COWMemtableLimits{})
	t.Cleanup(func() {
		if err := reopened.Close(); err != nil {
			t.Errorf("close reopened: %v", err)
		}
	})

	// Verify matched count persisted after reopen.
	countResp := serveCommand(t, reopened.Server, 1, bson.D{
		{Key: "count", Value: "users"},
		{Key: "query", Value: bson.D{{Key: "status", Value: int32(7)}}},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, countResp)
	if got, ok := bson.Raw(countResp).Lookup("n").AsInt64OK(); !ok || got != wantMatched {
		t.Fatalf("reopened status==7 count=%d ok=%v want %d", got, ok, wantMatched)
	}

	// Spot-check updated and untouched docs across the full range.
	for _, id := range []int32{0, 2, 15, 21, 5999, 6002, 11960, 11962, 11999} {
		findResp := serveCommand(t, reopened.Server, 2+id, bson.D{
			{Key: "find", Value: "users"},
			{Key: "filter", Value: bson.D{{Key: "_id", Value: id}}},
			{Key: "$db", Value: "app"},
		})
		assertOK(t, findResp)
		batch := cursorFirstBatch(t, findResp)
		if len(batch) != 1 {
			t.Fatalf("reopened find _id=%d len=%d want 1", id, len(batch))
		}
		age := 18 + (id % 60)
		wantStatus := int32(1)
		wantCounter := int64(0)
		if age >= 20 && age < 40 {
			wantStatus = 7
			wantCounter = 3
		}
		if got, ok := batch[0].Lookup("status").Int32OK(); !ok || got != wantStatus {
			t.Fatalf("reopened _id=%d (age=%d) status=%v ok=%v want %d", id, age, got, ok, wantStatus)
		}
		if got, ok := batch[0].Lookup("counter").Int64OK(); !ok || got != wantCounter {
			t.Fatalf("reopened _id=%d (age=%d) counter=%v ok=%v want %d", id, age, got, ok, wantCounter)
		}
	}
}

func TestMongoFilterUpdateManyDurableSecondaryUniqueIndexFallback(t *testing.T) {
	standalone := openDurableUpdateManyStandalone(t, t.TempDir(), 20_000, treedb.COWMemtableLimits{})
	t.Cleanup(func() {
		if err := standalone.Close(); err != nil {
			t.Errorf("close standalone: %v", err)
		}
	})

	assertOK(t, serveCommand(t, standalone.Server, 1, bson.D{
		{Key: "insert", Value: "uniq"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "a"}, {Key: "grp", Value: "x"}, {Key: "code", Value: int64(1)}},
			bson.D{{Key: "_id", Value: "b"}, {Key: "grp", Value: "x"}, {Key: "code", Value: int64(2)}},
			bson.D{{Key: "_id", Value: "c"}, {Key: "grp", Value: "y"}, {Key: "code", Value: int64(3)}},
		}},
		{Key: "$db", Value: "app"},
	}))
	assertOK(t, serveCommand(t, standalone.Server, 2, bson.D{
		{Key: "createIndexes", Value: "uniq"},
		{Key: "indexes", Value: bson.A{
			bson.D{{Key: "key", Value: bson.D{{Key: "grp", Value: int32(1)}}}, {Key: "name", Value: "grp_1"}},
			bson.D{{Key: "key", Value: bson.D{{Key: "code", Value: int32(1)}}}, {Key: "name", Value: "code_1"}, {Key: "unique", Value: true}},
		}},
		{Key: "$db", Value: "app"},
	}))

	// Shifting code 1->2 on "a" collides with "b" (code=2) sequentially.
	resp := serveCommand(t, standalone.Server, 3, bson.D{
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

	// Match-all $set targeting unique field fails on second doc after updating first.
	resp = serveCommand(t, standalone.Server, 4, bson.D{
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
}

func TestMongoFilterUpdateManyDurableDriftRecheck(t *testing.T) {
	standalone := openDurableUpdateManyStandalone(t, t.TempDir(), 20_000, treedb.COWMemtableLimits{})
	t.Cleanup(func() {
		if err := standalone.Close(); err != nil {
			t.Errorf("close standalone: %v", err)
		}
	})

	docs := make(bson.A, 100)
	for i := 0; i < 100; i++ {
		docs[i] = bson.D{
			{Key: "_id", Value: fmt.Sprintf("u%03d", i)},
			{Key: "active", Value: true},
			{Key: "counter", Value: int64(10)},
		}
	}
	assertOK(t, serveCommand(t, standalone.Server, 1, bson.D{
		{Key: "insert", Value: "users"},
		{Key: "documents", Value: docs},
		{Key: "$db", Value: "app"},
	}))
	assertOK(t, serveCommand(t, standalone.Server, 2, bson.D{
		{Key: "createIndexes", Value: "users"},
		{Key: "indexes", Value: bson.A{
			bson.D{{Key: "key", Value: bson.D{{Key: "active", Value: int32(1)}}}, {Key: "name", Value: "active_1"}},
		}},
		{Key: "$db", Value: "app"},
	}))

	selected, release := make(chan struct{}), make(chan struct{})
	standalone.Server.filterWriteSelectedHook = func() { close(selected); <-release }
	result := make(chan commandResult, 1)
	go func() {
		doc, err := serveCommandResult(standalone.Server, 3, bson.D{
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
	awaitMongoFilterWriteSignal(t, selected, "durable multi filter write selection")
	assertOK(t, serveCommand(t, standalone.Server, 4, bson.D{
		{Key: "update", Value: "users"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "_id", Value: "u050"}}},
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
	assertInt32(t, res.doc, "n", 99)
	assertInt32(t, res.doc, "nModified", 99)

	findDrifted := serveCommand(t, standalone.Server, 5, bson.D{
		{Key: "find", Value: "users"},
		{Key: "filter", Value: bson.D{{Key: "_id", Value: "u050"}}},
		{Key: "$db", Value: "app"},
	})
	u50 := cursorFirstBatch(t, findDrifted)[0]
	if !u50.Lookup("picked").IsZero() {
		t.Fatalf("drifted u050 was unexpectedly set: %s", u50)
	}
	if v, ok := u50.Lookup("counter").Int64OK(); !ok || v != 10 {
		t.Fatalf("drifted u050 counter=%v ok=%v want 10", v, ok)
	}
}

func TestMongoFilterUpdateManyCOWCapacityHalvingFallback(t *testing.T) {
	t.Run("filtered_batch_halves_on_cow_capacity", func(t *testing.T) {
		standalone := openDurableUpdateManyStandalone(t, t.TempDir(), 20_000, treedb.COWMemtableLimits{})
		t.Cleanup(func() {
			if err := standalone.Close(); err != nil {
				t.Errorf("close standalone: %v", err)
			}
		})

		// Seed 3000 docs; age in [20, 50) matches 30/60 = 1500 docs.
		durableUpdateManySeedDocs(t, standalone.Server, "items", 3000)

		var observed []int
		prevHook := mongoFilterUpdateManyChunkHook
		mongoFilterUpdateManyChunkHook = func(chunkLen int, bsonSetBatch bool) error {
			if !bsonSetBatch {
				t.Errorf("expected filtered BSON $set batch path (bsonSetBatch=true)")
			}
			observed = append(observed, chunkLen)
			if chunkLen > 512 {
				return memtable.ErrCOWCapacity
			}
			return nil
		}
		defer func() { mongoFilterUpdateManyChunkHook = prevHook }()

		resp := serveCommand(t, standalone.Server, 500, bson.D{
			{Key: "update", Value: "items"},
			{Key: "updates", Value: bson.A{bson.D{
				{Key: "q", Value: bson.D{{Key: "age", Value: bson.D{{Key: "$gte", Value: int32(20)}, {Key: "$lt", Value: int32(50)}}}}},
				{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "status", Value: int32(9)}}}}},
				{Key: "multi", Value: true},
			}}},
			{Key: "$db", Value: "app"},
		})
		assertOK(t, resp)
		assertInt32(t, resp, "n", 1500)
		assertInt32(t, resp, "nModified", 1500)

		// 1500 -> ErrCOWCapacity -> 750 -> ErrCOWCapacity -> 375 (ok) -> 375 (ok) -> 375 (ok) -> 375 (ok).
		wantObserved := []int{1500, 750, 375, 375, 375, 375}
		if !reflect.DeepEqual(observed, wantObserved) {
			t.Fatalf("observed chunk sizes=%v want %v", observed, wantObserved)
		}

		countResp := serveCommand(t, standalone.Server, 501, bson.D{
			{Key: "count", Value: "items"},
			{Key: "query", Value: bson.D{{Key: "status", Value: int32(9)}}},
			{Key: "$db", Value: "app"},
		})
		assertOK(t, countResp)
		if got, ok := bson.Raw(countResp).Lookup("n").AsInt64OK(); !ok || got != 1500 {
			t.Fatalf("status==9 count=%d ok=%v want 1500", got, ok)
		}
	})

	t.Run("filtered_inc_batch_halves_on_cow_capacity", func(t *testing.T) {
		standalone := openDurableUpdateManyStandalone(t, t.TempDir(), 20_000, treedb.COWMemtableLimits{})
		t.Cleanup(func() {
			if err := standalone.Close(); err != nil {
				t.Errorf("close standalone: %v", err)
			}
		})

		durableUpdateManySeedDocs(t, standalone.Server, "items", 3000)

		var observed []int
		prevHook := mongoFilterUpdateManyChunkHook
		mongoFilterUpdateManyChunkHook = func(chunkLen int, bsonSetBatch bool) error {
			if bsonSetBatch {
				t.Errorf("expected generic filtered batch path (bsonSetBatch=false)")
			}
			observed = append(observed, chunkLen)
			if chunkLen > 512 {
				return memtable.ErrCOWCapacity
			}
			return nil
		}
		defer func() { mongoFilterUpdateManyChunkHook = prevHook }()

		resp := serveCommand(t, standalone.Server, 500, bson.D{
			{Key: "update", Value: "items"},
			{Key: "updates", Value: bson.A{bson.D{
				{Key: "q", Value: bson.D{{Key: "age", Value: bson.D{{Key: "$gte", Value: int32(20)}, {Key: "$lt", Value: int32(50)}}}}},
				{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "status", Value: int32(8)}}}}},
				{Key: "multi", Value: true},
			}}},
			{Key: "$db", Value: "app"},
		})
		assertOK(t, resp)
		assertInt32(t, resp, "n", 1500)
		assertInt32(t, resp, "nModified", 1500)

		wantObserved := []int{1500, 750, 375, 375, 375, 375}
		if !reflect.DeepEqual(observed, wantObserved) {
			t.Fatalf("observed chunk sizes=%v want %v", observed, wantObserved)
		}
	})

	t.Run("match_all_bson_set_halves_on_cow_capacity", func(t *testing.T) {
		standalone := openDurableUpdateManyStandalone(t, t.TempDir(), 20_000, treedb.COWMemtableLimits{})
		t.Cleanup(func() {
			if err := standalone.Close(); err != nil {
				t.Errorf("close standalone: %v", err)
			}
		})

		durableUpdateManySeedDocs(t, standalone.Server, "items", 1000)

		var observed []int
		prevHook := mongoFilterUpdateManyChunkHook
		mongoFilterUpdateManyChunkHook = func(chunkLen int, bsonSetBatch bool) error {
			if !bsonSetBatch {
				t.Errorf("expected match-all BSON set batch path (bsonSetBatch=true)")
			}
			observed = append(observed, chunkLen)
			if chunkLen > 300 {
				return memtable.ErrCOWCapacity
			}
			return nil
		}
		defer func() { mongoFilterUpdateManyChunkHook = prevHook }()

		resp := serveCommand(t, standalone.Server, 500, bson.D{
			{Key: "update", Value: "items"},
			{Key: "updates", Value: bson.A{bson.D{
				{Key: "q", Value: bson.D{}},
				{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "status", Value: int32(42)}}}}},
				{Key: "multi", Value: true},
			}}},
			{Key: "$db", Value: "app"},
		})
		assertOK(t, resp)
		assertInt32(t, resp, "n", 1000)
		assertInt32(t, resp, "nModified", 1000)

		// 1000 -> 500 -> 250 (ok) -> 250 -> 250 -> 250.
		wantObserved := []int{1000, 500, 250, 250, 250, 250}
		if !reflect.DeepEqual(observed, wantObserved) {
			t.Fatalf("observed chunk sizes=%v want %v", observed, wantObserved)
		}
	})

	t.Run("single_doc_cow_capacity_error_terminates", func(t *testing.T) {
		standalone := openDurableUpdateManyStandalone(t, t.TempDir(), 20_000, treedb.COWMemtableLimits{})
		t.Cleanup(func() {
			if err := standalone.Close(); err != nil {
				t.Errorf("close standalone: %v", err)
			}
		})

		durableUpdateManySeedDocs(t, standalone.Server, "items", 16)

		var observed []int
		prevHook := mongoFilterUpdateManyChunkHook
		mongoFilterUpdateManyChunkHook = func(chunkLen int, _ bool) error {
			observed = append(observed, chunkLen)
			return memtable.ErrCOWCapacity
		}
		defer func() { mongoFilterUpdateManyChunkHook = prevHook }()

		resp := serveCommand(t, standalone.Server, 500, bson.D{
			{Key: "update", Value: "items"},
			{Key: "updates", Value: bson.A{bson.D{
				{Key: "q", Value: bson.D{}},
				{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "status", Value: int32(77)}}}}},
				{Key: "multi", Value: true},
			}}},
			{Key: "$db", Value: "app"},
		})
		assertIndexedWriteError(t, resp, 0)
		// Halves 16 -> 8 -> 4 -> 2 -> 1 and returns ErrCOWCapacity without looping.
		wantObserved := []int{16, 8, 4, 2, 1}
		if !reflect.DeepEqual(observed, wantObserved) {
			t.Fatalf("observed chunk sizes=%v want %v", observed, wantObserved)
		}
	})
}

func TestMongoFilterUpdateManyPrimaryKeySortedSelectionParity(t *testing.T) {
	standalone := openDurableUpdateManyStandalone(t, t.TempDir(), 20_000, treedb.COWMemtableLimits{})
	t.Cleanup(func() {
		if err := standalone.Close(); err != nil {
			t.Errorf("close standalone: %v", err)
		}
	})

	// Seed 5000 docs where age is inversely correlated with _id so secondary
	// index order is reversed/interleaved relative to primary-key order.
	assertOK(t, serveCommand(t, standalone.Server, 1, bson.D{
		{Key: "createIndexes", Value: "rev"},
		{Key: "indexes", Value: bson.A{
			bson.D{{Key: "key", Value: bson.D{{Key: "age", Value: int32(1)}}}, {Key: "name", Value: "age_1"}},
		}},
		{Key: "$db", Value: "app"},
	}))
	const total = 5000
	reqID := int32(2)
	for base := 0; base < total; base += 1000 {
		docs := make(bson.A, 1000)
		for i := 0; i < 1000; i++ {
			id := base + i
			docs[i] = bson.D{
				{Key: "_id", Value: int32(id)},
				{Key: "age", Value: int32(total - id)},
				{Key: "status", Value: int32(0)},
			}
		}
		assertOK(t, serveCommand(t, standalone.Server, reqID, bson.D{
			{Key: "insert", Value: "rev"},
			{Key: "documents", Value: docs},
			{Key: "$db", Value: "app"},
		}))
		reqID++
	}

	// Match 4000 docs (age in [500, 4500)): fits in a single 16384-key chunk.
	var chunkCalls []int
	prevHook := mongoFilterUpdateManyChunkHook
	mongoFilterUpdateManyChunkHook = func(chunkLen int, _ bool) error {
		chunkCalls = append(chunkCalls, chunkLen)
		return nil
	}
	defer func() { mongoFilterUpdateManyChunkHook = prevHook }()

	resp := serveCommand(t, standalone.Server, reqID, bson.D{
		{Key: "update", Value: "rev"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "age", Value: bson.D{{Key: "$gte", Value: int32(500)}, {Key: "$lt", Value: int32(4500)}}}}},
			{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "status", Value: int32(1)}}}}},
			{Key: "multi", Value: true},
		}}},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, resp)
	assertInt32(t, resp, "n", 4000)
	assertInt32(t, resp, "nModified", 4000)

	// Confirm amortized single chunk instead of 2 chunks under the old 2048 cap.
	if !reflect.DeepEqual(chunkCalls, []int{4000}) {
		t.Fatalf("chunkCalls=%v want [4000]", chunkCalls)
	}

	countResp := serveCommand(t, standalone.Server, reqID+1, bson.D{
		{Key: "count", Value: "rev"},
		{Key: "query", Value: bson.D{{Key: "status", Value: int32(1)}}},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, countResp)
	if got, ok := bson.Raw(countResp).Lookup("n").AsInt64OK(); !ok || got != 4000 {
		t.Fatalf("status==1 count=%d ok=%v want 4000", got, ok)
	}
}

func BenchmarkMongoFilterUpdateManyDurable15KIndexed(b *testing.B) {
	const totalDocs = 100_000
	// age = 18 + (i % 60); age in [20, 29) matches i%60 in [2,10] -> 1667*9 = 15,003 docs.
	const expectedMatched = 15_003

	standalone := openDurableUpdateManyStandalone(b, b.TempDir(), 200_000, treedb.COWMemtableLimits{})
	b.Cleanup(func() {
		if err := standalone.Close(); err != nil {
			b.Errorf("close standalone: %v", err)
		}
	})
	durableUpdateManySeedDocs(b, standalone.Server, "upd_durable_15k", totalDocs)

	cases := []struct {
		name string
		cmds []bson.D
	}{
		{
			name: "indexed_range_15k_set",
			cmds: []bson.D{
				{
					{Key: "update", Value: "upd_durable_15k"},
					{Key: "updates", Value: bson.A{bson.D{
						{Key: "q", Value: bson.D{{Key: "age", Value: bson.D{{Key: "$gte", Value: int32(20)}, {Key: "$lt", Value: int32(29)}}}}},
						{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "status", Value: int32(2)}}}}},
						{Key: "multi", Value: true},
					}}},
					{Key: "$db", Value: "app"},
				},
				{
					{Key: "update", Value: "upd_durable_15k"},
					{Key: "updates", Value: bson.A{bson.D{
						{Key: "q", Value: bson.D{{Key: "age", Value: bson.D{{Key: "$gte", Value: int32(20)}, {Key: "$lt", Value: int32(29)}}}}},
						{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "status", Value: int32(1)}}}}},
						{Key: "multi", Value: true},
					}}},
					{Key: "$db", Value: "app"},
				},
			},
		},
		{
			name: "indexed_range_15k_inc",
			cmds: []bson.D{
				{
					{Key: "update", Value: "upd_durable_15k"},
					{Key: "updates", Value: bson.A{bson.D{
						{Key: "q", Value: bson.D{{Key: "age", Value: bson.D{{Key: "$gte", Value: int32(20)}, {Key: "$lt", Value: int32(29)}}}}},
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
				resp, _, err := standalone.Server.handleMessageInto(context.Background(), dst[:0], m.hdr, m.body, 0)
				if err != nil {
					b.Fatal(err)
				}
				if i == 0 {
					replyDoc, parseErr := extractBenchReplyDoc(resp)
					if parseErr != nil {
						b.Fatalf("parse reply: %v", parseErr)
					}
					if n, ok := replyDoc.Lookup("n").Int32OK(); !ok || n != expectedMatched {
						b.Fatalf("matched n=%v ok=%v want %d", n, ok, expectedMatched)
					}
				}
				benchmarkDurableUpdateManyReplySink = resp
			}
		})
	}
}

func extractBenchReplyDoc(wireMsg []byte) (bson.Raw, error) {
	if len(wireMsg) < wire.HeaderLen+5 {
		return nil, fmt.Errorf("short wire reply: %d", len(wireMsg))
	}
	// OP_MSG: 16-byte header + 4-byte flags + 1-byte section kind (0) + BSON doc.
	doc := bson.Raw(wireMsg[wire.HeaderLen+5:])
	if err := doc.Validate(); err != nil {
		return nil, err
	}
	return doc, nil
}
