package query_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/query"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestMongoTier2Expr_TypeModAllElemMatch(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "tier2_docs",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("tier2_docs")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	docs := []struct {
		id string
		m  map[string]any
	}{
		{"d1", map[string]any{
			"val":    "hello",
			"n":      10,
			"tags":   []any{"go", "db", "fast"},
			"scores": []any{5, 15, 25},
			"items": []any{
				map[string]any{"sku": "a", "qty": 3, "meta": map[string]any{"tier": "gold"}},
				map[string]any{"sku": "b", "qty": 1},
			},
		}},
		{"d2", map[string]any{
			"val":    []any{1, "nested", true},
			"n":      []any{4, 13, "skip"},
			"tags":   []any{"go", "rust"},
			"scores": []any{5, 25},
			"items": []any{
				map[string]any{"sku": "a", "qty": 1},
				map[string]any{"sku": "b", "qty": 5},
			},
		}},
		{"d3", map[string]any{
			"val":    nil,
			"n":      10.9,
			"tags":   "go",
			"scores": []any{10, 19},
			"items":  []any{1, 2, 3},
		}},
		{"d4", map[string]any{
			"n":      7,
			"tags":   []any{},
			"scores": []any{20, 30},
			"items": []any{
				map[string]any{"qty": 4},
			},
		}},
	}
	ids := make([][]byte, len(docs))
	maps := make([]map[string]any, len(docs))
	for i, d := range docs {
		ids[i] = []byte(d.id)
		maps[i] = d.m
	}
	insertDocsForFormat(t, col, collections.DocumentFormatJSON, ids, maps)

	runIDs := func(name string, filter *query.Expr) []string {
		t.Helper()
		plan := query.QueryPlan{
			CollectionName: "tier2_docs",
			Filter:         filter,
			OrderBy:        []query.OrderBySpec{{Field: "_id"}},
		}
		cp, err := query.Compile(col, mgr, plan, query.QueryOptions{
			NullSemantics: query.NullSemanticsMongo,
		})
		if err != nil {
			t.Fatalf("%s: Compile: %v", name, err)
		}
		res, err := cp.Execute(context.Background())
		if err != nil {
			t.Fatalf("%s: Execute: %v", name, err)
		}
		out := make([]string, len(res.Rows))
		for i, r := range res.Rows {
			out[i] = string(r.ID)
		}
		return out
	}

	assertEq := func(name string, got, want []string) {
		t.Helper()
		if len(got) != len(want) {
			t.Fatalf("%s: got %v, want %v", name, got, want)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("%s: got %v, want %v", name, got, want)
			}
		}
	}

	// $type: string matches scalar string (d1) and array containing string (d2).
	assertEq("type_string", runIDs("type_string", query.Call("MONGO_TYPE", query.Field("val"), query.Lit(query.StringValue("string")))), []string{"d1", "d2"})
	// $type: array (code 4) matches d2.
	assertEq("type_array_code", runIDs("type_array_code", query.Call("MONGO_TYPE", query.Field("val"), query.Lit(query.Int64Value(4)))), []string{"d2"})
	// $type: [bool, null] matches d2 (bool element) and d3 (null); d4 is missing so does not match.
	assertEq("type_array_list", runIDs("type_array_list", query.Call("MONGO_TYPE", query.Field("val"), query.Lit(query.ArrayValue([]query.Value{
		query.StringValue("bool"), query.StringValue("null"),
	})))), []string{"d2", "d3"})

	// $mod: [3, 1] matches d1 (10%3==1), d2 (array has 4 and 13), d3 (trunc(10.9)=10, 10%3==1), d4 (7%3==1).
	assertEq("mod_3_1", runIDs("mod_3_1", query.Call("MONGO_MOD", query.Field("n"), query.Lit(query.Int64Value(3)), query.Lit(query.Int64Value(1)))), []string{"d1", "d2", "d3", "d4"})
	// $mod: [5, 0] matches d1 (10) and d3 (trunc(10.9)=10).
	assertEq("mod_5_0", runIDs("mod_5_0", query.Call("MONGO_MOD", query.Field("n"), query.Lit(query.Int64Value(5)), query.Lit(query.Int64Value(0)))), []string{"d1", "d3"})
	// $mod divisor 0 must fail compilation.
	if _, err := query.Compile(col, mgr, query.QueryPlan{
		CollectionName: "tier2_docs",
		Filter:         query.Call("MONGO_MOD", query.Field("n"), query.Lit(query.Int64Value(0)), query.Lit(query.Int64Value(0))),
	}, query.QueryOptions{NullSemantics: query.NullSemanticsMongo}); err == nil {
		t.Fatalf("expected compile error for MONGO_MOD divisor 0")
	}

	// $all: ["go", "db"] matches only d1.
	assertEq("all_go_db", runIDs("all_go_db", query.Call("MONGO_ALL", query.Field("tags"), query.Lit(query.ArrayValue([]query.Value{
		query.StringValue("go"), query.StringValue("db"),
	})))), []string{"d1"})
	// $all: ["go"] matches d1, d2, and scalar d3.
	assertEq("all_go", runIDs("all_go", query.Call("MONGO_ALL", query.Field("tags"), query.Lit(query.ArrayValue([]query.Value{
		query.StringValue("go"),
	})))), []string{"d1", "d2", "d3"})
	// $all: [] matches nothing.
	assertEq("all_empty", runIDs("all_empty", query.Call("MONGO_ALL", query.Field("tags"), query.Lit(query.ArrayValue(nil)))), nil)

	// $elemMatch scalar: {$gte: 10, $lt: 20} matches d1 (15) and d3 (10, 19); NOT d2 ([5, 25]) and NOT d4 ([20, 30]).
	scalarPred := query.And(
		query.Gte(query.Field("$elem"), query.Lit(query.Int64Value(10))),
		query.Lt(query.Field("$elem"), query.Lit(query.Int64Value(20))),
	)
	assertEq("elemMatch_scalar", runIDs("elemMatch_scalar", query.Call("MONGO_ELEM_MATCH", query.Field("scores"), scalarPred, query.Lit(query.BoolValue(false)))), []string{"d1", "d3"})

	// $elemMatch document: {sku: "a", qty: {$gt: 2}} matches ONLY d1 (single elem has both); NOT d2 (split across 2 elems).
	docPred := query.And(
		query.Eq(query.Field("$elem.sku"), query.Lit(query.StringValue("a"))),
		query.Gt(query.Field("$elem.qty"), query.Lit(query.Int64Value(2))),
	)
	assertEq("elemMatch_doc", runIDs("elemMatch_doc", query.Call("MONGO_ELEM_MATCH", query.Field("items"), docPred, query.Lit(query.BoolValue(true)))), []string{"d1"})

	// $elemMatch document with $exists: false must skip non-object elements (d3 has [1, 2, 3], only d4 has {qty: 4}).
	missingSkuPred := query.Not(query.Exists(query.Field("$elem.sku")))
	assertEq("elemMatch_doc_exists_false", runIDs("elemMatch_doc_exists_false", query.Call("MONGO_ELEM_MATCH", query.Field("items"), missingSkuPred, query.Lit(query.BoolValue(true)))), []string{"d4"})
}

func TestMongoTier2_LateMaterializedTopN(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "tier2_topn",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("tier2_topn")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	const totalDocs = 200
	ids := make([][]byte, totalDocs)
	maps := make([]map[string]any, totalDocs)
	for i := 0; i < totalDocs; i++ {
		ids[i] = []byte(fmt.Sprintf("doc-%04d", i))
		val := any(i)
		if i%2 == 0 {
			val = fmt.Sprintf("str-%d", i)
		}
		tags := []any{"common"}
		if i%3 == 0 {
			tags = []any{"common", "alpha", "beta"}
		}
		items := []any{map[string]any{"sku": "x", "qty": 1}}
		if i%4 == 0 {
			items = []any{map[string]any{"sku": "a", "qty": 5}}
		}
		maps[i] = map[string]any{
			"val":     val,
			"n":       i,
			"tags":    tags,
			"items":   items,
			"score":   i * 10,
			"payload": fmt.Sprintf("heavy-payload-%04d", i),
		}
	}
	insertDocsForFormat(t, col, collections.DocumentFormatJSON, ids, maps)

	cases := []struct {
		name   string
		filter *query.Expr
		want   []string
	}{
		{
			name:   "MONGO_TYPE",
			filter: query.Call("MONGO_TYPE", query.Field("val"), query.Lit(query.StringValue("string"))),
			want:   []string{"doc-0198", "doc-0196", "doc-0194", "doc-0192", "doc-0190"},
		},
		{
			name:   "MONGO_MOD",
			filter: query.Call("MONGO_MOD", query.Field("n"), query.Lit(query.Int64Value(10)), query.Lit(query.Int64Value(7))),
			want:   []string{"doc-0197", "doc-0187", "doc-0177", "doc-0167", "doc-0157"},
		},
		{
			name: "MONGO_ALL",
			filter: query.Call("MONGO_ALL", query.Field("tags"), query.Lit(query.ArrayValue([]query.Value{
				query.StringValue("alpha"), query.StringValue("beta"),
			}))),
			want: []string{"doc-0198", "doc-0195", "doc-0192", "doc-0189", "doc-0186"},
		},
		{
			name: "MONGO_ELEM_MATCH",
			filter: query.Call("MONGO_ELEM_MATCH", query.Field("items"), query.And(
				query.Eq(query.Field("$elem.sku"), query.Lit(query.StringValue("a"))),
				query.Gt(query.Field("$elem.qty"), query.Lit(query.Int64Value(2))),
			), query.Lit(query.BoolValue(true))),
			want: []string{"doc-0196", "doc-0192", "doc-0188", "doc-0184", "doc-0180"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			plan := query.QueryPlan{
				CollectionName: "tier2_topn",
				Filter:         tc.filter,
				PostProject: []query.NamedExpr{
					{Name: "score", Expr: query.Field("score")},
					{Name: "payload", Expr: query.Field("payload")},
				},
				OrderBy: []query.OrderBySpec{{Field: "score", Desc: true}},
				Limit:   5,
			}
			cp, err := query.Compile(col, mgr, plan, query.QueryOptions{
				NullSemantics: query.NullSemanticsMongo,
			})
			if err != nil {
				t.Fatalf("Compile: %v", err)
			}
			if got := cp.Explain().Route; got != query.RouteLateMaterializedTopN {
				t.Fatalf("Route = %v, want RouteLateMaterializedTopN (notes=%v)", got, cp.Explain().Notes)
			}
			res, err := cp.Execute(context.Background())
			if err != nil {
				t.Fatalf("Execute: %v", err)
			}
			if res.Stats.FullDocsMaterialized > 5 {
				t.Fatalf("FullDocsMaterialized = %d, want <= 5 (limit)", res.Stats.FullDocsMaterialized)
			}
			if len(res.Rows) != len(tc.want) {
				t.Fatalf("got %d rows, want %d", len(res.Rows), len(tc.want))
			}
			for i, wantID := range tc.want {
				if string(res.Rows[i].ID) != wantID {
					var gotIDs []string
					for _, r := range res.Rows {
						raw, _, _ := col.GetInto(r.ID, nil)
						gotIDs = append(gotIDs, fmt.Sprintf("%s=%s", string(r.ID), string(raw)))
					}
					t.Fatalf("row[%d].ID = %q, want %q; all=%v", i, string(res.Rows[i].ID), wantID, gotIDs)
				}
			}
		})
	}
}

func TestLookupChunkedSnapshotConsistency(t *testing.T) {
	const numKeys = 640 // >512 so Strategy 2 spans 2 chunks

	runStrategy := func(t *testing.T, name string, foreignField string, createIndex bool) {
		t.Helper()
		mgr, cleanup := openTestManager(t)
		defer cleanup()

		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "local_" + name,
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("create local: %v", err)
		}
		foreignMeta := &collections.CollectionMeta{
			Name:    "foreign_" + name,
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		}
		if createIndex {
			foreignMeta.Indexes = []collections.IndexDefinition{{
				Name:      "idx_fk",
				Field:     "fk",
				ValueType: collections.IndexValueString,
			}}
		}
		if _, err := mgr.CreateCollection(foreignMeta); err != nil {
			t.Fatalf("create foreign: %v", err)
		}
		localCol, err := mgr.OpenCollection("local_" + name)
		if err != nil {
			t.Fatalf("open local: %v", err)
		}
		foreignCol, err := mgr.OpenCollection("foreign_" + name)
		if err != nil {
			t.Fatalf("open foreign: %v", err)
		}

		localIDs := make([][]byte, numKeys)
		localMaps := make([]map[string]any, numKeys)
		foreignIDs := make([][]byte, numKeys)
		foreignMaps := make([]map[string]any, numKeys)
		for i := 0; i < numKeys; i++ {
			k := fmt.Sprintf("k%04d", i)
			localIDs[i] = []byte(fmt.Sprintf("l%04d", i))
			localMaps[i] = map[string]any{"fk": k}
			foreignIDs[i] = []byte(k)
			foreignMaps[i] = map[string]any{"fk": k, "ver": 1}
		}
		insertDocsForFormat(t, localCol, collections.DocumentFormatJSON, localIDs, localMaps)
		insertDocsForFormat(t, foreignCol, collections.DocumentFormatJSON, foreignIDs, foreignMaps)

		plan := query.QueryPlan{
			CollectionName: "local_" + name,
			Lookup: &query.LookupSpec{
				ForeignCollection: "foreign_" + name,
				LocalField:        "fk",
				ForeignField:      foreignField,
				As:                "joined",
				JoinKind:          query.JoinLeftArray,
				ForeignFields:     []string{"ver"},
			},
			PostProject: []query.NamedExpr{
				{Name: "fk", Expr: query.Field("fk")},
				{Name: "joined", Expr: query.Field("joined")},
			},
		}
		cp, err := query.Compile(localCol, mgr, plan, query.QueryOptions{
			NullSemantics: query.NullSemanticsSQL,
		})
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}

		// Concurrently advance all 640 foreign rows atomically from ver=v to ver=v+1.
		var stop atomic.Bool
		var writeErr atomic.Value
		firstCommit := make(chan struct{})
		var closeFirst sync.Once
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer closeFirst.Do(func() { close(firstCommit) })
			items := make([]collections.UpdateBatchItem, numKeys)
			for ver := 2; !stop.Load(); ver++ {
				v := ver
				for i := 0; i < numKeys; i++ {
					doc := []byte(fmt.Sprintf(`{"fk":"k%04d","ver":%d}`, i, v))
					items[i] = collections.UpdateBatchItem{
						DocumentID: foreignIDs[i],
						Update: func([]byte) ([]byte, bool, error) {
							return doc, true, nil
						},
					}
				}
				if _, err := foreignCol.UpdateBatch(items); err != nil {
					writeErr.Store(err)
					return
				}
				closeFirst.Do(func() { close(firstCommit) })
			}
		}()

		const readIters = 30
		var maxVer int64
		for iter := 0; iter < readIters; iter++ {
			if iter == 1 {
				<-firstCommit
			}
			res, err := cp.Execute(context.Background())
			if err != nil {
				stop.Store(true)
				wg.Wait()
				t.Fatalf("iter %d Execute: %v", iter, err)
			}
			if len(res.Rows) != numKeys {
				stop.Store(true)
				wg.Wait()
				t.Fatalf("iter %d got %d rows, want %d", iter, len(res.Rows), numKeys)
			}
			var expectedVer int64 = -1
			for ri, r := range res.Rows {
				joined := r.Values[1]
				if joined.Kind != query.KindArray || len(joined.Elems) != 1 {
					stop.Store(true)
					wg.Wait()
					t.Fatalf("iter %d row %d: unexpected joined %v", iter, ri, joined)
				}
				obj := joined.Elems[0]
				if obj.Kind != query.KindObject {
					stop.Store(true)
					wg.Wait()
					t.Fatalf("iter %d row %d: expected object, got %v", iter, ri, obj)
				}
				var ver int64 = -1
				for j := 0; j+1 < len(obj.Elems); j += 2 {
					if obj.Elems[j].AsString() == "ver" {
						ver = obj.Elems[j+1].I64
						break
					}
				}
				if ver < 1 {
					stop.Store(true)
					wg.Wait()
					t.Fatalf("iter %d row %d: missing ver in %v", iter, ri, obj)
				}
				if expectedVer == -1 {
					expectedVer = ver
				} else if ver != expectedVer {
					stop.Store(true)
					wg.Wait()
					t.Fatalf("iter %d TORN SNAPSHOT across lookup: row %d saw ver=%d, earlier rows saw ver=%d", iter, ri, ver, expectedVer)
				}
			}
			if expectedVer > maxVer {
				maxVer = expectedVer
			}
		}

		stop.Store(true)
		wg.Wait()
		if v := writeErr.Load(); v != nil {
			t.Fatalf("concurrent writer failed: %v", v)
		}
		if maxVer <= 1 {
			t.Fatalf("no foreign update became visible during %d lookups; snapshot check did not run under concurrent writes", readIters)
		}
	}

	t.Run("Strategy1_ID", func(t *testing.T) {
		runStrategy(t, "s1", "_id", false)
	})
	t.Run("Strategy2_ChunkedIndex", func(t *testing.T) {
		runStrategy(t, "s2", "fk", true)
	})
}

func BenchmarkTier2LateMaterializedTopN(b *testing.B) {
	mgr, cleanup := openTestManager(b)
	defer cleanup()

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "bench_tier2_topn",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		b.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("bench_tier2_topn")
	if err != nil {
		b.Fatalf("OpenCollection: %v", err)
	}
	const totalDocs = 2000
	ids := make([][]byte, totalDocs)
	maps := make([]map[string]any, totalDocs)
	for i := 0; i < totalDocs; i++ {
		ids[i] = []byte(fmt.Sprintf("doc-%05d", i))
		maps[i] = map[string]any{
			"n":     i,
			"tags":  []any{"common", fmt.Sprintf("g%d", i%5), "target"},
			"items": []any{map[string]any{"sku": "a", "qty": i % 10}},
			"score": i * 3,
		}
	}
	insertDocsForFormat(b, col, collections.DocumentFormatJSON, ids, maps)

	plan := query.QueryPlan{
		CollectionName: "bench_tier2_topn",
		Filter: query.And(
			query.Call("MONGO_MOD", query.Field("n"), query.Lit(query.Int64Value(4)), query.Lit(query.Int64Value(0))),
			query.Call("MONGO_ELEM_MATCH", query.Field("items"), query.And(
				query.Eq(query.Field("$elem.sku"), query.Lit(query.StringValue("a"))),
				query.Gte(query.Field("$elem.qty"), query.Lit(query.Int64Value(4))),
			), query.Lit(query.BoolValue(true))),
		),
		PostProject: []query.NamedExpr{
			{Name: "score", Expr: query.Field("score")},
		},
		OrderBy: []query.OrderBySpec{{Field: "score", Desc: true}},
		Limit:   10,
	}
	cp, err := query.Compile(col, mgr, plan, query.QueryOptions{
		NullSemantics: query.NullSemanticsMongo,
	})
	if err != nil {
		b.Fatalf("Compile: %v", err)
	}
	ctx := context.Background()
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		res, err := cp.Execute(ctx)
		if err != nil {
			b.Fatalf("Execute: %v", err)
		}
		if len(res.Rows) != 10 {
			b.Fatalf("got %d rows, want 10", len(res.Rows))
		}
	}
}

func BenchmarkLookupChunkedSnapshot(b *testing.B) {
	mgr, cleanup := openTestManager(b)
	defer cleanup()

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "bench_local",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		b.Fatalf("create local: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "bench_foreign",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		Indexes: []collections.IndexDefinition{{
			Name:      "idx_fk",
			Field:     "fk",
			ValueType: collections.IndexValueString,
		}},
	}); err != nil {
		b.Fatalf("create foreign: %v", err)
	}
	localCol, err := mgr.OpenCollection("bench_local")
	if err != nil {
		b.Fatalf("open local: %v", err)
	}
	foreignCol, err := mgr.OpenCollection("bench_foreign")
	if err != nil {
		b.Fatalf("open foreign: %v", err)
	}
	const numKeys = 640
	localIDs := make([][]byte, numKeys)
	localMaps := make([]map[string]any, numKeys)
	foreignIDs := make([][]byte, numKeys)
	foreignMaps := make([]map[string]any, numKeys)
	for i := 0; i < numKeys; i++ {
		k := fmt.Sprintf("k%04d", i)
		localIDs[i] = []byte(fmt.Sprintf("l%04d", i))
		localMaps[i] = map[string]any{"fk": k}
		foreignIDs[i] = []byte(k)
		foreignMaps[i] = map[string]any{"fk": k, "ver": i}
	}
	insertDocsForFormat(b, localCol, collections.DocumentFormatJSON, localIDs, localMaps)
	insertDocsForFormat(b, foreignCol, collections.DocumentFormatJSON, foreignIDs, foreignMaps)

	plan := query.QueryPlan{
		CollectionName: "bench_local",
		Lookup: &query.LookupSpec{
			ForeignCollection: "bench_foreign",
			LocalField:        "fk",
			ForeignField:      "fk",
			As:                "joined",
			JoinKind:          query.JoinLeftArray,
			ForeignFields:     []string{"ver"},
		},
		PostProject: []query.NamedExpr{
			{Name: "fk", Expr: query.Field("fk")},
			{Name: "joined", Expr: query.Field("joined")},
		},
	}
	cp, err := query.Compile(localCol, mgr, plan, query.QueryOptions{
		NullSemantics: query.NullSemanticsSQL,
	})
	if err != nil {
		b.Fatalf("Compile: %v", err)
	}
	ctx := context.Background()
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		res, err := cp.Execute(ctx)
		if err != nil {
			b.Fatalf("Execute: %v", err)
		}
		if len(res.Rows) != numKeys {
			b.Fatalf("got %d rows, want %d", len(res.Rows), numKeys)
		}
	}
}

func TestTier2ReviewRound4_Decimal128Lookup_ElemMatchArg_RawTypeBinding_TopN_JSONIndex(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	// Create BSON collection for CR #4, #8, #9, #10, #11, #12.
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "r4_bson",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
	}); err != nil {
		t.Fatalf("CreateCollection r4_bson: %v", err)
	}
	bsonCol, err := mgr.OpenCollection("r4_bson")
	if err != nil {
		t.Fatalf("OpenCollection r4_bson: %v", err)
	}

	mustBSON := func(d bson.D) []byte {
		t.Helper()
		b, err := bson.Marshal(d)
		if err != nil {
			t.Fatalf("bson.Marshal: %v", err)
		}
		return b
	}

	bigDec, err := bson.ParseDecimal128("9223372036854775808.1")
	if err != nil {
		t.Fatalf("ParseDecimal128: %v", err)
	}
	if _, err := bsonCol.Insert([]byte("d_int32"), mustBSON(bson.D{{Key: "n", Value: int32(7)}, {Key: "score", Value: int32(10)}})); err != nil {
		t.Fatalf("Put d_int32: %v", err)
	}
	if _, err := bsonCol.Insert([]byte("d_int64"), mustBSON(bson.D{{Key: "n", Value: int64(7)}})); err != nil { // intentionally missing score (CR #12)
		t.Fatalf("Put d_int64: %v", err)
	}
	if _, err := bsonCol.Insert([]byte("d_dyn"), mustBSON(bson.D{{Key: "n", Value: "red"}, {Key: "typeName", Value: "string"}, {Key: "score", Value: int32(20)}})); err != nil {
		t.Fatalf("Put d_dyn: %v", err)
	}
	if _, err := bsonCol.Insert([]byte("d_dec"), mustBSON(bson.D{{Key: "big", Value: bigDec}})); err != nil {
		t.Fatalf("Put d_dec: %v", err)
	}

	// CR #4: Non-exact-int64 Decimal128 in structured field projection fails with ErrUnsupportedPlan.
	t.Run("CR4_Decimal128NonInt64FailsClosed", func(t *testing.T) {
		cp, err := query.Compile(bsonCol, mgr, query.QueryPlan{
			CollectionName: "r4_bson",
			PostProject:    []query.NamedExpr{{Name: "big", Expr: query.Field("big")}},
		}, query.QueryOptions{NullSemantics: query.NullSemanticsMongo})
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		_, err = cp.Execute(context.Background())
		if !errors.Is(err, query.ErrUnsupportedPlan) {
			t.Fatalf("expected ErrUnsupportedPlan for non-int64 Decimal128 projection, got %v", err)
		}
	})

	// CR #8: Nil or non-bool-literal 3rd arg in MONGO_ELEM_MATCH returns error instead of panicking.
	t.Run("CR8_ElemMatchModeArgValidation", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			arg  *query.Expr
		}{
			{"nil_arg", nil},
			{"string_arg", query.Lit(query.StringValue("true"))},
			{"field_arg", query.Field("n")},
		} {
			_, err := query.Compile(bsonCol, mgr, query.QueryPlan{
				CollectionName: "r4_bson",
				Filter:         query.Call("MONGO_ELEM_MATCH", query.Field("items"), query.Eq(query.Field("$elem"), query.Lit(query.Int64Value(1))), tc.arg),
			}, query.QueryOptions{NullSemantics: query.NullSemanticsMongo})
			if err == nil {
				t.Fatalf("%s: expected compile error, got nil", tc.name)
			}
		}
		// Bool parameter resolves cleanly to bool literal.
		if _, err := query.Compile(bsonCol, mgr, query.QueryPlan{
			CollectionName: "r4_bson",
			Filter:         query.Call("MONGO_ELEM_MATCH", query.Field("items"), query.Eq(query.Field("$elem"), query.Lit(query.Int64Value(1))), query.Param(0)),
		}, query.QueryOptions{NullSemantics: query.NullSemanticsMongo, Params: []query.Value{query.BoolValue(false)}}); err != nil {
			t.Fatalf("bool param should compile cleanly: %v", err)
		}
	})

	// CR #9: PreProject shadowing n=int32(7) with "red" must evaluate MONGO_TYPE against computed slot, not raw BSON.
	t.Run("CR9_PreProjectShadowedMongoType", func(t *testing.T) {
		cp, err := query.Compile(bsonCol, mgr, query.QueryPlan{
			CollectionName: "r4_bson",
			Filter:         query.Eq(query.Field("_id"), query.Lit(query.StringValue("d_int32"))),
			PreProject: []query.NamedExpr{
				{Name: "n", Expr: query.Lit(query.StringValue("red"))},
			},
			PostProject: []query.NamedExpr{
				{Name: "isInt", Expr: query.Call("MONGO_TYPE", query.Field("n"), query.Lit(query.StringValue("int")))},
				{Name: "isStr", Expr: query.Call("MONGO_TYPE", query.Field("n"), query.Lit(query.StringValue("string")))},
			},
		}, query.QueryOptions{NullSemantics: query.NullSemanticsMongo})
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		res, err := cp.Execute(context.Background())
		if err != nil {
			t.Fatalf("Execute: %v", err)
		}
		if len(res.Rows) != 1 {
			t.Fatalf("got %d rows, want 1", len(res.Rows))
		}
		if res.Rows[0].Values[0].Bool {
			t.Fatalf("isInt = true on shadowed string slot, want false")
		}
		if !res.Rows[0].Values[1].Bool {
			t.Fatalf("isStr = false on shadowed string slot, want true")
		}
	})

	// CR #10: MONGO_TYPE(MONGO_PATH(_doc, "$.n"), "long") normalizes $.n to n.
	t.Run("CR10_MongoPathNormalizedDollarPrefix", func(t *testing.T) {
		cp, err := query.Compile(bsonCol, mgr, query.QueryPlan{
			CollectionName: "r4_bson",
			Filter:         query.Call("MONGO_TYPE", query.Call("MONGO_PATH", query.Field("_doc"), query.Lit(query.StringValue("$.n"))), query.Lit(query.StringValue("long"))),
			PostProject:    []query.NamedExpr{{Name: "_id", Expr: query.Field("_id")}},
		}, query.QueryOptions{NullSemantics: query.NullSemanticsMongo})
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		res, err := cp.Execute(context.Background())
		if err != nil {
			t.Fatalf("Execute: %v", err)
		}
		if len(res.Rows) != 1 || res.Rows[0].Values[0].AsString() != "d_int64" {
			t.Fatalf("got %v, want [d_int64]", res.Rows)
		}
	})

	// CR #11: Dynamic $type mask retains projected operand so non-raw masks like "string" match,
	// while still keeping raw BSON available for exact tags like "long".
	t.Run("CR11_DynamicTypeMaskRetainsOperand", func(t *testing.T) {
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "r4_bson_dyn",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		}); err != nil {
			t.Fatalf("CreateCollection r4_bson_dyn: %v", err)
		}
		dynCol, err := mgr.OpenCollection("r4_bson_dyn")
		if err != nil {
			t.Fatalf("OpenCollection r4_bson_dyn: %v", err)
		}
		if _, err := dynCol.Insert([]byte("dyn_str"), mustBSON(bson.D{{Key: "n", Value: "red"}, {Key: "typeName", Value: "string"}})); err != nil {
			t.Fatalf("Insert dyn_str: %v", err)
		}
		if _, err := dynCol.Insert([]byte("dyn_long"), mustBSON(bson.D{{Key: "n", Value: int64(7)}, {Key: "typeName", Value: "long"}})); err != nil {
			t.Fatalf("Insert dyn_long: %v", err)
		}
		if _, err := dynCol.Insert([]byte("dyn_int32_miss"), mustBSON(bson.D{{Key: "n", Value: int32(7)}, {Key: "typeName", Value: "long"}})); err != nil {
			t.Fatalf("Insert dyn_int32_miss: %v", err)
		}
		cp, err := query.Compile(dynCol, mgr, query.QueryPlan{
			CollectionName: "r4_bson_dyn",
			Filter:         query.Call("MONGO_TYPE", query.Field("n"), query.Field("typeName")),
			PostProject:    []query.NamedExpr{{Name: "_id", Expr: query.Field("_id")}},
		}, query.QueryOptions{NullSemantics: query.NullSemanticsMongo})
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		res, err := cp.Execute(context.Background())
		if err != nil {
			t.Fatalf("Execute: %v", err)
		}
		if len(res.Rows) != 2 {
			t.Fatalf("got %d rows (%v), want 2 [dyn_long, dyn_str]", len(res.Rows), res.Rows)
		}
	})

	// CR #12: BSON MONGO_TYPE(n, "long") + OrderBy score + Limit 1 with missing score must NOT panic.
	t.Run("CR12_LateMatTopNMissingSortKeyNoPanic", func(t *testing.T) {
		cp, err := query.Compile(bsonCol, mgr, query.QueryPlan{
			CollectionName: "r4_bson",
			Filter:         query.Call("MONGO_TYPE", query.Field("n"), query.Lit(query.StringValue("long"))),
			OrderBy:        []query.OrderBySpec{{Field: "score", Desc: true}},
			Limit:          1,
			PostProject:    []query.NamedExpr{{Name: "_id", Expr: query.Field("_id")}},
		}, query.QueryOptions{NullSemantics: query.NullSemanticsMongo})
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		if cp.Explain().Route != query.RouteLateMaterializedTopN {
			t.Fatalf("route = %s, want %s", cp.Explain().Route, query.RouteLateMaterializedTopN)
		}
		res, err := cp.Execute(context.Background())
		if err != nil {
			t.Fatalf("Execute: %v", err)
		}
		if len(res.Rows) != 1 || res.Rows[0].Values[0].AsString() != "d_int64" {
			t.Fatalf("got %v, want [d_int64]", res.Rows)
		}
	})

	// CR #13: JSON collection with status index keeps index selection when combined with MONGO_TYPE.
	t.Run("CR13_JSONIndexSelectionWithMongoType", func(t *testing.T) {
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "r4_json",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
			Indexes: []collections.IndexDefinition{
				{Name: "idx_status", Field: "status", ValueType: collections.IndexValueString},
			},
		}); err != nil {
			t.Fatalf("CreateCollection r4_json: %v", err)
		}
		jsonCol, err := mgr.OpenCollection("r4_json")
		if err != nil {
			t.Fatalf("OpenCollection r4_json: %v", err)
		}
		if _, err := jsonCol.Insert([]byte("j1"), []byte(`{"status":"active","n":7}`)); err != nil {
			t.Fatalf("Put j1: %v", err)
		}
		if _, err := jsonCol.Insert([]byte("j2"), []byte(`{"status":"active","n":"str"}`)); err != nil {
			t.Fatalf("Put j2: %v", err)
		}
		if _, err := jsonCol.Insert([]byte("j3"), []byte(`{"status":"inactive","n":7}`)); err != nil {
			t.Fatalf("Put j3: %v", err)
		}
		cp, err := query.Compile(jsonCol, mgr, query.QueryPlan{
			CollectionName: "r4_json",
			Filter: query.And(
				query.Eq(query.Field("status"), query.Lit(query.StringValue("active"))),
				query.Call("MONGO_TYPE", query.Field("n"), query.Lit(query.StringValue("int"))),
			),
			PostProject: []query.NamedExpr{{Name: "_id", Expr: query.Field("_id")}},
		}, query.QueryOptions{NullSemantics: query.NullSemanticsMongo})
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		if len(cp.Explain().SelectedIndexes) == 0 || cp.Explain().SelectedIndexes[0] != "idx_status" {
			t.Fatalf("SelectedIndexes = %v, want [idx_status]", cp.Explain().SelectedIndexes)
		}
		res, err := cp.Execute(context.Background())
		if err != nil {
			t.Fatalf("Execute: %v", err)
		}
		if len(res.Rows) != 1 || string(res.Rows[0].ID) != "j1" {
			t.Fatalf("got %v, want [j1]", res.Rows)
		}
	})
}

func TestMongoTier2RawBSON_ScalarElemMatchDecimal128AndSignedIndex(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "r53_bson",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("r53_bson")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	dec10, err := bson.ParseDecimal128("10")
	if err != nil {
		t.Fatalf("ParseDecimal128(10): %v", err)
	}
	dec11, err := bson.ParseDecimal128("11")
	if err != nil {
		t.Fatalf("ParseDecimal128(11): %v", err)
	}
	raw1, err := bson.Marshal(bson.D{{Key: "_id", Value: "d1"}, {Key: "a", Value: bson.A{dec10}}})
	if err != nil {
		t.Fatalf("Marshal d1: %v", err)
	}
	raw2, err := bson.Marshal(bson.D{{Key: "_id", Value: "d2"}, {Key: "a", Value: bson.A{dec11}}})
	if err != nil {
		t.Fatalf("Marshal d2: %v", err)
	}
	raw3, err := bson.Marshal(bson.D{{Key: "_id", Value: "d3"}, {Key: "a", Value: bson.A{int32(10)}}})
	if err != nil {
		t.Fatalf("Marshal d3: %v", err)
	}
	for id, raw := range map[string][]byte{"d1": raw1, "d2": raw2, "d3": raw3} {
		if _, err := col.Insert([]byte(id), raw); err != nil {
			t.Fatalf("Insert %s: %v", id, err)
		}
	}

	t.Run("ScalarElemMatchDecimal128Mod", func(t *testing.T) {
		pred := query.Call("MONGO_MOD", query.Field("$elem"), query.Lit(query.Int64Value(5)), query.Lit(query.Int64Value(0)), query.Lit(query.BoolValue(true)))
		cp, err := query.Compile(col, mgr, query.QueryPlan{
			CollectionName: "r53_bson",
			Filter:         query.Call("MONGO_ELEM_MATCH", query.Field("a"), pred, query.Lit(query.BoolValue(false))),
			OrderBy:        []query.OrderBySpec{{Field: "_id"}},
			Limit:          5,
			PostProject:    []query.NamedExpr{{Name: "_id", Expr: query.Field("_id")}},
		}, query.QueryOptions{NullSemantics: query.NullSemanticsMongo})
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		res, err := cp.Execute(context.Background())
		if err != nil {
			t.Fatalf("Execute: %v", err)
		}
		if len(res.Rows) != 2 || res.Rows[0].Values[0].AsString() != "d1" || res.Rows[1].Values[0].AsString() != "d3" {
			t.Fatalf("got %v, want [d1 d3]", res.Rows)
		}
	})

	t.Run("RejectSignedArrayIndex", func(t *testing.T) {
		cases := []struct {
			name   string
			filter *query.Expr
			want   int
		}{
			{
				name:   "type_plus0",
				filter: query.Call("MONGO_TYPE", query.Call("MONGO_PATH", query.Field("_doc"), query.Lit(query.StringValue("a.+0"))), query.Lit(query.StringValue("int"))),
				want:   0,
			},
			{
				name:   "type_minus0",
				filter: query.Call("MONGO_TYPE", query.Call("MONGO_PATH", query.Field("_doc"), query.Lit(query.StringValue("a.-0"))), query.Lit(query.StringValue("int"))),
				want:   0,
			},
			{
				name:   "mod_minus0",
				filter: query.Call("MONGO_MOD", query.Call("MONGO_PATH", query.Field("_doc"), query.Lit(query.StringValue("a.-0"))), query.Lit(query.Int64Value(5)), query.Lit(query.Int64Value(0))),
				want:   0,
			},
			{
				name:   "mod_plus0",
				filter: query.Call("MONGO_MOD", query.Call("MONGO_PATH", query.Field("_doc"), query.Lit(query.StringValue("a.+0"))), query.Lit(query.Int64Value(5)), query.Lit(query.Int64Value(0))),
				want:   0,
			},
			{
				name:   "type_0",
				filter: query.Call("MONGO_TYPE", query.Call("MONGO_PATH", query.Field("_doc"), query.Lit(query.StringValue("a.0"))), query.Lit(query.StringValue("int"))),
				want:   1,
			},
			{
				name:   "mod_0",
				filter: query.Call("MONGO_MOD", query.Call("MONGO_PATH", query.Field("_doc"), query.Lit(query.StringValue("a.0"))), query.Lit(query.Int64Value(5)), query.Lit(query.Int64Value(0))),
				want:   2,
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				cp, err := query.Compile(col, mgr, query.QueryPlan{
					CollectionName: "r53_bson",
					Filter:         tc.filter,
					OrderBy:        []query.OrderBySpec{{Field: "_id"}},
					Limit:          5,
					PostProject:    []query.NamedExpr{{Name: "_id", Expr: query.Field("_id")}},
				}, query.QueryOptions{NullSemantics: query.NullSemanticsMongo})
				if err != nil {
					t.Fatalf("Compile: %v", err)
				}
				res, err := cp.Execute(context.Background())
				if err != nil {
					t.Fatalf("Execute: %v", err)
				}
				if len(res.Rows) != tc.want {
					t.Fatalf("got %d rows (%v), want %d", len(res.Rows), res.Rows, tc.want)
				}
			})
		}
	})
}

func TestQueryRawBSONDocElemMatchAndAllDecimal128(t *testing.T) {
	ctx := context.Background()
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "r54_bson",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("r54_bson")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	dec10, err := bson.ParseDecimal128("10")
	if err != nil {
		t.Fatalf("ParseDecimal128(10): %v", err)
	}
	dec105, err := bson.ParseDecimal128("10.5")
	if err != nil {
		t.Fatalf("ParseDecimal128(10.5): %v", err)
	}
	dec11, err := bson.ParseDecimal128("11")
	if err != nil {
		t.Fatalf("ParseDecimal128(11): %v", err)
	}

	rawDocs := []struct {
		id  string
		doc bson.D
	}{
		{
			id: "d1",
			doc: bson.D{
				{Key: "_id", Value: "d1"},
				{Key: "a", Value: bson.A{bson.D{{Key: "n", Value: dec10}, {Key: "k", Value: int32(1)}, {Key: "tags", Value: bson.A{dec10, "x"}}}}},
				{Key: "vals", Value: bson.A{dec10, "x"}},
			},
		},
		{
			id: "d2",
			doc: bson.D{
				{Key: "_id", Value: "d2"},
				{Key: "a", Value: bson.A{bson.D{{Key: "n", Value: dec11}, {Key: "k", Value: int32(2)}}}},
				{Key: "vals", Value: bson.A{dec105, "y"}},
			},
		},
		{
			id: "d3",
			doc: bson.D{
				{Key: "_id", Value: "d3"},
				{Key: "a", Value: bson.A{bson.D{{Key: "x", Value: bson.D{{Key: "n", Value: dec10}}}}}},
				{Key: "nested", Value: bson.D{{Key: "vals", Value: bson.A{dec10, "x"}}}},
			},
		},
	}
	for _, rd := range rawDocs {
		b, err := bson.Marshal(rd.doc)
		if err != nil {
			t.Fatalf("bson.Marshal(%s): %v", rd.id, err)
		}
		if _, err := col.Insert([]byte(rd.id), b); err != nil {
			t.Fatalf("Insert(%s): %v", rd.id, err)
		}
	}

	run := func(t *testing.T, filter *query.Expr, want []string) {
		t.Helper()
		cp, err := query.Compile(col, mgr, query.QueryPlan{
			CollectionName: "r54_bson",
			Filter:         filter,
			OrderBy:        []query.OrderBySpec{{Field: "_id"}},
			Limit:          10,
			PostProject:    []query.NamedExpr{{Name: "_id", Expr: query.Field("_id")}},
		}, query.QueryOptions{NullSemantics: query.NullSemanticsMongo})
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		res, err := cp.Execute(ctx)
		if err != nil {
			t.Fatalf("Execute: %v", err)
		}
		got := make([]string, len(res.Rows))
		for i, r := range res.Rows {
			got[i] = r.Values[0].AsString()
		}
		if len(got) != len(want) {
			t.Fatalf("got %v, want %v", got, want)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("got %v, want %v", got, want)
			}
		}
	}

	t.Run("doc_elemMatch_mod", func(t *testing.T) {
		pred := query.Call("MONGO_MOD", query.Field("$elem.n"), query.Lit(query.Int64Value(5)), query.Lit(query.Int64Value(0)))
		run(t, query.Call("MONGO_ELEM_MATCH", query.Field("a"), pred, query.Lit(query.BoolValue(true))), []string{"d1"})
	})
	t.Run("doc_elemMatch_type_decimal", func(t *testing.T) {
		pred := query.Call("MONGO_TYPE", query.Field("$elem.n"), query.Lit(query.StringValue("decimal")))
		run(t, query.Call("MONGO_ELEM_MATCH", query.Field("a"), pred, query.Lit(query.BoolValue(true))), []string{"d1", "d2"})
	})
	t.Run("doc_elemMatch_type_string", func(t *testing.T) {
		pred := query.Call("MONGO_TYPE", query.Field("$elem.n"), query.Lit(query.StringValue("string")))
		run(t, query.Call("MONGO_ELEM_MATCH", query.Field("a"), pred, query.Lit(query.BoolValue(true))), nil)
	})
	t.Run("doc_elemMatch_dotted_mod_and_type", func(t *testing.T) {
		pathExpr := query.Call("MONGO_PATH", query.Field("$elem"), query.Lit(query.StringValue("x.n")))
		modPred := query.Call("MONGO_MOD", pathExpr, query.Lit(query.Int64Value(5)), query.Lit(query.Int64Value(0)))
		typePred := query.Call("MONGO_TYPE", pathExpr, query.Lit(query.StringValue("decimal")))
		run(t, query.Call("MONGO_ELEM_MATCH", query.Field("a"), query.And(modPred, typePred), query.Lit(query.BoolValue(true))), []string{"d3"})
	})
	t.Run("doc_elemMatch_nested_all", func(t *testing.T) {
		pred := query.Call("MONGO_ALL", query.Field("$elem.tags"), query.Lit(query.ArrayValue([]query.Value{query.StringValue("x")})))
		run(t, query.Call("MONGO_ELEM_MATCH", query.Field("a"), pred, query.Lit(query.BoolValue(true))), []string{"d1"})
	})
	t.Run("raw_all_string_match", func(t *testing.T) {
		run(t, query.Call("MONGO_ALL", query.Field("vals"), query.Lit(query.ArrayValue([]query.Value{query.StringValue("x")}))), []string{"d1"})
	})
	t.Run("raw_all_decimal128_int_and_float_eq", func(t *testing.T) {
		run(t, query.Call("MONGO_ALL", query.Field("vals"), query.Lit(query.ArrayValue([]query.Value{query.Int64Value(10), query.StringValue("x")}))), []string{"d1"})
		run(t, query.Call("MONGO_ALL", query.Field("vals"), query.Lit(query.ArrayValue([]query.Value{query.Float64Value(10.5), query.StringValue("y")}))), []string{"d2"})
	})
	t.Run("raw_all_missing_null", func(t *testing.T) {
		run(t, query.Call("MONGO_ALL", query.Field("vals"), query.Lit(query.ArrayValue([]query.Value{query.NullValue()}))), []string{"d3"})
	})
	t.Run("raw_all_dotted_path", func(t *testing.T) {
		pathExpr := query.Call("MONGO_PATH", query.Field("_doc"), query.Lit(query.StringValue("nested.vals")))
		run(t, query.Call("MONGO_ALL", pathExpr, query.Lit(query.ArrayValue([]query.Value{query.StringValue("x")}))), []string{"d3"})
	})
	t.Run("raw_regex_all_decimal128_sibling", func(t *testing.T) {
		rxMatch := query.Regex(query.Field("vals"), "^x", false)
		rxMatch.MatchArrayElem = true
		run(t, rxMatch, []string{"d1"})

		rxNoMatch := query.Regex(query.Field("vals"), "^z", false)
		rxNoMatch.MatchArrayElem = true
		run(t, rxNoMatch, nil)

		pathExpr := query.Call("MONGO_PATH", query.Field("_doc"), query.Lit(query.StringValue("nested.vals")))
		rxDotted := query.Regex(pathExpr, "^x", false)
		rxDotted.MatchArrayElem = true
		run(t, rxDotted, []string{"d3"})

		rxElem := query.Regex(query.Field("$elem.tags"), "^x", false)
		rxElem.MatchArrayElem = true
		run(t, query.Call("MONGO_ELEM_MATCH", query.Field("a"), rxElem, query.Lit(query.BoolValue(true))), []string{"d1"})
	})
}

func TestQueryTier2ReviewFixesRound22(t *testing.T) {
	// 1. CR 4805322378: CompileExpr rejects nil required args for MONGO_TYPE/MONGO_MOD/MONGO_ALL without panicking.
	t.Run("nil_args_rejected_without_panic", func(t *testing.T) {
		cases := []struct {
			name string
			expr *query.Expr
		}{
			{"mongo_type_nil_arg1", query.Call("MONGO_TYPE", query.Field("n"), nil)},
			{"mongo_type_nil_arg0", query.Call("MONGO_TYPE", nil, query.Lit(query.StringValue("int")))},
			{"mongo_mod_nil_arg1", query.Call("MONGO_MOD", query.Field("n"), nil, query.Lit(query.Int64Value(0)))},
			{"mongo_mod_nil_arg2", query.Call("MONGO_MOD", query.Field("n"), query.Lit(query.Int64Value(5)), nil)},
			{"mongo_mod_nil_arg0", query.Call("MONGO_MOD", nil, query.Lit(query.Int64Value(5)), query.Lit(query.Int64Value(0)))},
			{"mongo_all_nil_arg1", query.Call("MONGO_ALL", query.Field("tags"), nil)},
			{"mongo_all_nil_arg0", query.Call("MONGO_ALL", nil, query.Lit(query.ArrayValue(nil)))},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				if _, err := query.CompileExpr(tc.expr, func(string) int { return 0 }, nil); err == nil {
					t.Fatalf("CompileExpr(%s): expected error, got nil", tc.name)
				}
			})
		}
	})

	ctx := context.Background()
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "tier2_r22",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("tier2_r22")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	mustBSON := func(d bson.D) []byte {
		b, err := bson.Marshal(d)
		if err != nil {
			t.Fatalf("bson.Marshal: %v", err)
		}
		return b
	}

	docs := []struct {
		id  string
		raw []byte
	}{
		{"arr_zero", mustBSON(bson.D{{Key: "_id", Value: "arr_zero"}, {Key: "a", Value: bson.A{int32(10)}}})},
		{"obj_00", mustBSON(bson.D{{Key: "_id", Value: "obj_00"}, {Key: "a", Value: bson.D{{Key: "00", Value: int32(10)}}}})},
		{"nested_arr_leaf", mustBSON(bson.D{{Key: "_id", Value: "nested_arr_leaf"}, {Key: "a", Value: bson.A{bson.D{{Key: "b", Value: bson.A{int32(10)}}}}}})},
		{"nested_scalar_leaf", mustBSON(bson.D{{Key: "_id", Value: "nested_scalar_leaf"}, {Key: "a", Value: bson.A{bson.D{{Key: "b", Value: int32(10)}}}}})},
		{"regex_and_int", mustBSON(bson.D{{Key: "_id", Value: "regex_and_int"}, {Key: "vals", Value: bson.A{bson.Regex{Pattern: "abc", Options: "i"}, int32(20)}}})},
		{"regex_only", mustBSON(bson.D{{Key: "_id", Value: "regex_only"}, {Key: "vals", Value: bson.A{bson.Regex{Pattern: "xyz"}}}})},
		{"doc_nested_regex", mustBSON(bson.D{{Key: "_id", Value: "doc_nested_regex"}, {Key: "items", Value: bson.A{bson.D{{Key: "meta", Value: bson.D{{Key: "tier", Value: "gold"}, {Key: "rx", Value: bson.Regex{Pattern: "abc"}}}}}}}})},
	}
	for _, d := range docs {
		if _, err := col.Insert([]byte(d.id), d.raw); err != nil {
			t.Fatalf("Insert(%s): %v", d.id, err)
		}
	}

	run := func(t *testing.T, filter *query.Expr, want []string) {
		t.Helper()
		cp, err := query.Compile(col, mgr, query.QueryPlan{
			CollectionName: "tier2_r22",
			Filter:         filter,
			OrderBy:        []query.OrderBySpec{{Field: "_id"}},
			Limit:          10,
			PostProject:    []query.NamedExpr{{Name: "_id", Expr: query.Field("_id")}},
		}, query.QueryOptions{NullSemantics: query.NullSemanticsMongo})
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		res, err := cp.Execute(ctx)
		if err != nil {
			t.Fatalf("Execute: %v", err)
		}
		got := make([]string, len(res.Rows))
		for i, r := range res.Rows {
			got[i] = r.Values[0].AsString()
		}
		if len(got) != len(want) {
			t.Fatalf("got %v, want %v", got, want)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("got[%d]=%q, want %q (all=%v)", i, got[i], want[i], got)
			}
		}
	}

	// 2. CR 4805322345: "00" is a literal object key, NOT array offset 0.
	t.Run("leading_zero_00_type_and_mod", func(t *testing.T) {
		path00 := query.Call("MONGO_PATH", query.Field("_doc"), query.Lit(query.StringValue("a.00")))
		run(t, query.Call("MONGO_TYPE", path00, query.Lit(query.StringValue("int"))), []string{"obj_00"})
		run(t, query.Call("MONGO_MOD", path00, query.Lit(query.Int64Value(5)), query.Lit(query.Int64Value(0))), []string{"obj_00"})
	})

	// 3. CR 4805322308: dotted raw MONGO_ELEM_MATCH visits actual array leaves without synthesizing arrays from scalars.
	t.Run("dotted_raw_elemMatch_array_leaves", func(t *testing.T) {
		pathAB := query.Call("MONGO_PATH", query.Field("_doc"), query.Lit(query.StringValue("a.b")))
		elemEq10 := query.Eq(query.Field("$elem"), query.Lit(query.Int64Value(10)))
		run(t, query.Call("MONGO_ELEM_MATCH", pathAB, elemEq10, query.Lit(query.BoolValue(false))), []string{"nested_arr_leaf"})
	})

	// 4. CR 4805322320: scalar $elemMatch skips non-matching unsupported BSON type (regex) on bracketed comparison.
	t.Run("scalar_elemMatch_regex_and_int", func(t *testing.T) {
		gt10 := &query.Expr{
			Kind:             query.ExprBinary,
			BinOp:            query.OpGt,
			Left:             query.Field("$elem"),
			Right:            query.Lit(query.Int64Value(10)),
			MongoTypeBracket: true,
		}
		run(t, query.Call("MONGO_ELEM_MATCH", query.Field("vals"), gt10, query.Lit(query.BoolValue(false))), []string{"regex_and_int"})
		run(t, query.Call("MONGO_ELEM_MATCH", query.Field("vals"), query.Not(gt10), query.Lit(query.BoolValue(false))), []string{"regex_and_int", "regex_only"})
	})

	// 5. CR 4805322366: doc $elemMatch does not decode unreferenced nested descendants (meta.rx).
	t.Run("doc_elemMatch_nested_projection_skips_unreferenced_regex", func(t *testing.T) {
		tierPath := query.Call("MONGO_PATH", query.Field("$elem"), query.Lit(query.StringValue("meta.tier")))
		pred := query.Eq(tierPath, query.Lit(query.StringValue("gold")))
		run(t, query.Call("MONGO_ELEM_MATCH", query.Field("items"), pred, query.Lit(query.BoolValue(true))), []string{"doc_nested_regex"})
	})

	// 6. CR 4805322390: _id-only projection with raw-BSON $type filter must NOT retain full doc copies in staged rows.
	t.Run("scan_only_raw_bson_filter_does_not_retain_full_docs", func(t *testing.T) {
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "tier2_r22_big",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		bigCol, err := mgr.OpenCollection("tier2_r22_big")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		payload := string(make([]byte, 32*1024))
		for i := 0; i < 20; i++ {
			id := fmt.Sprintf("big-%02d", i)
			raw := mustBSON(bson.D{
				{Key: "_id", Value: id},
				{Key: "n", Value: int32(i)},
				{Key: "payload", Value: payload},
			})
			if _, err := bigCol.Insert([]byte(id), raw); err != nil {
				t.Fatalf("Insert(%s): %v", id, err)
			}
		}
		// 20 docs * 32 KiB = 640 KiB total raw BSON; with MaxMemoryBytes = 128 KiB,
		// retaining full docs would exceed MaxMemoryBytes and fail.
		cp, err := query.Compile(bigCol, mgr, query.QueryPlan{
			CollectionName: "tier2_r22_big",
			Filter:         query.Call("MONGO_TYPE", query.Field("n"), query.Lit(query.StringValue("int"))),
			PostProject: []query.NamedExpr{
				{Name: "_id", Expr: query.Field("_id")},
			},
		}, query.QueryOptions{
			NullSemantics:  query.NullSemanticsMongo,
			MaxMemoryBytes: 128 * 1024,
		})
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		res, err := cp.Execute(ctx)
		if err != nil {
			t.Fatalf("Execute with tight memory budget failed (full docs likely retained): %v", err)
		}
		if len(res.Rows) != 20 {
			t.Fatalf("got %d rows, want 20", len(res.Rows))
		}
		for i, r := range res.Rows {
			if len(r.Document) != 0 {
				t.Fatalf("row[%d] retained %d bytes of full Document on _id-only projection", i, len(r.Document))
			}
		}
	})
}

func TestQueryRawBSONElemMatchPositionalMergeAndDecimal128Compare(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "tier2_pos_dec",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("tier2_pos_dec")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	mustBSON := func(d bson.D) []byte {
		raw, err := bson.Marshal(d)
		if err != nil {
			t.Fatalf("bson.Marshal: %v", err)
		}
		return raw
	}
	mustDec := func(str string) bson.Decimal128 {
		d, err := bson.ParseDecimal128(str)
		if err != nil {
			t.Fatalf("ParseDecimal128(%q): %v", str, err)
		}
		return d
	}

	docs := []struct {
		id  string
		doc bson.D
	}{
		{"d1", bson.D{
			{Key: "_id", Value: "d1"},
			{Key: "a", Value: bson.A{
				bson.D{{Key: "b", Value: bson.A{bson.D{{Key: "x", Value: int32(1)}, {Key: "y", Value: int32(2)}, {Key: "skip", Value: mustDec("10")}}}}},
			}},
			{Key: "nums", Value: bson.A{mustDec("10")}},
		}},
		{"d2", bson.D{
			{Key: "_id", Value: "d2"},
			{Key: "a", Value: bson.A{
				bson.D{{Key: "b", Value: bson.A{
					bson.D{{Key: "x", Value: int32(1)}, {Key: "y", Value: int32(9)}},
					bson.D{{Key: "x", Value: int32(8)}, {Key: "y", Value: int32(2)}},
				}}},
			}},
			{Key: "nums", Value: bson.A{mustDec("-0")}},
		}},
		{"d3", bson.D{
			{Key: "_id", Value: "d3"},
			{Key: "nums", Value: bson.A{mustDec("Infinity")}},
		}},
		{"d4", bson.D{
			{Key: "_id", Value: "d4"},
			{Key: "nums", Value: bson.A{mustDec("-Infinity")}},
		}},
		{"d5", bson.D{
			{Key: "_id", Value: "d5"},
			{Key: "nums", Value: bson.A{mustDec("NaN")}},
		}},
	}
	for _, d := range docs {
		if _, err := col.Insert([]byte(d.id), mustBSON(d.doc)); err != nil {
			t.Fatalf("Insert(%s): %v", d.id, err)
		}
	}

	ctx := context.Background()
	run := func(t *testing.T, filter *query.Expr, want []string) {
		t.Helper()
		cp, err := query.Compile(col, mgr, query.QueryPlan{
			CollectionName: "tier2_pos_dec",
			Filter:         filter,
			OrderBy:        []query.OrderBySpec{{Field: "_id"}},
			Limit:          10,
			PostProject:    []query.NamedExpr{{Name: "_id", Expr: query.Field("_id")}},
		}, query.QueryOptions{NullSemantics: query.NullSemanticsMongo})
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		res, err := cp.Execute(ctx)
		if err != nil {
			t.Fatalf("Execute: %v", err)
		}
		got := make([]string, len(res.Rows))
		for i, r := range res.Rows {
			got[i] = r.Values[0].AsString()
		}
		if len(got) != len(want) {
			t.Fatalf("got %v, want %v", got, want)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("got %v, want %v", got, want)
			}
		}
	}

	t.Run("doc_elemMatch_merge_positional_and_fanout", func(t *testing.T) {
		b0x := query.Call("MONGO_PATH", query.Field("$elem"), query.Lit(query.StringValue("b.0.x")))
		by := query.Call("MONGO_PATH", query.Field("$elem"), query.Lit(query.StringValue("b.y")))
		c1 := query.Eq(b0x, query.Lit(query.Int64Value(1)))
		c1.MatchArrayElem = true
		c2 := query.Eq(by, query.Lit(query.Int64Value(2)))
		c2.MatchArrayElem = true
		run(t, query.Call("MONGO_ELEM_MATCH", query.Field("a"), query.And(c1, c2), query.Lit(query.BoolValue(true))), []string{"d1", "d2"})
	})

	t.Run("scalar_elemMatch_decimal128_comparisons", func(t *testing.T) {
		elem := query.Field("$elem")
		mkBin := func(op query.BinaryOp, l, r *query.Expr) *query.Expr {
			e := &query.Expr{Kind: query.ExprBinary, BinOp: op, Left: l, Right: r, MongoTypeBracket: true}
			return query.Call("MONGO_ELEM_MATCH", query.Field("nums"), e, query.Lit(query.BoolValue(false)))
		}
		run(t, mkBin(query.OpGt, elem, query.Lit(query.Int64Value(5))), []string{"d1", "d3"})
		run(t, mkBin(query.OpLt, query.Lit(query.Int64Value(5)), elem), []string{"d1", "d3"}) // flipped literal-on-left
		run(t, mkBin(query.OpLt, elem, query.Lit(query.Int64Value(5))), []string{"d2", "d4"})
		run(t, mkBin(query.OpGte, elem, query.Lit(query.Int64Value(10))), []string{"d1", "d3"})
		run(t, mkBin(query.OpLte, elem, query.Lit(query.Int64Value(10))), []string{"d1", "d2", "d4"})
		run(t, mkBin(query.OpEq, elem, query.Lit(query.Int64Value(10))), []string{"d1"})
		run(t, mkBin(query.OpEq, elem, query.Lit(query.Int64Value(0))), []string{"d2"})
		run(t, mkBin(query.OpEq, elem, query.Lit(query.Float64Value(math.Inf(1)))), []string{"d3"})
		run(t, mkBin(query.OpEq, elem, query.Lit(query.Float64Value(math.Inf(-1)))), []string{"d4"})
		run(t, mkBin(query.OpEq, elem, query.Lit(query.Float64Value(math.NaN()))), nil)
		run(t, mkBin(query.OpNeq, elem, query.Lit(query.Int64Value(10))), []string{"d2", "d3", "d4", "d5"})

		inPred := &query.Expr{
			Kind:  query.ExprInList,
			Child: elem,
			List:  []query.Value{query.Int64Value(10), query.Int64Value(20)},
		}
		run(t, query.Call("MONGO_ELEM_MATCH", query.Field("nums"), inPred, query.Lit(query.BoolValue(false))), []string{"d1"})

		ninPred := &query.Expr{
			Kind:    query.ExprInList,
			Child:   elem,
			List:    []query.Value{query.Int64Value(10), query.Int64Value(20)},
			Negated: true,
		}
		run(t, query.Call("MONGO_ELEM_MATCH", query.Field("nums"), ninPred, query.Lit(query.BoolValue(false))), []string{"d2", "d3", "d4", "d5"})

		notGt20 := query.Not(&query.Expr{Kind: query.ExprBinary, BinOp: query.OpGt, Left: elem, Right: query.Lit(query.Int64Value(20)), MongoTypeBracket: true})
		run(t, query.Call("MONGO_ELEM_MATCH", query.Field("nums"), notGt20, query.Lit(query.BoolValue(false))), []string{"d1", "d2", "d4", "d5"})

		andRange := query.And(
			&query.Expr{Kind: query.ExprBinary, BinOp: query.OpGt, Left: elem, Right: query.Lit(query.Int64Value(5)), MongoTypeBracket: true},
			&query.Expr{Kind: query.ExprBinary, BinOp: query.OpLt, Left: elem, Right: query.Lit(query.Int64Value(15)), MongoTypeBracket: true},
		)
		run(t, query.Call("MONGO_ELEM_MATCH", query.Field("nums"), andRange, query.Lit(query.BoolValue(false))), []string{"d1"})

		orPred := query.Or(
			&query.Expr{Kind: query.ExprBinary, BinOp: query.OpEq, Left: elem, Right: query.Lit(query.Int64Value(10)), MongoTypeBracket: true},
			&query.Expr{Kind: query.ExprBinary, BinOp: query.OpEq, Left: elem, Right: query.Lit(query.Int64Value(0)), MongoTypeBracket: true},
		)
		run(t, query.Call("MONGO_ELEM_MATCH", query.Field("nums"), orPred, query.Lit(query.BoolValue(false))), []string{"d1", "d2"})
	})
}

func TestMongoTier2RawBSON_AllStoredRegexAndNaN(t *testing.T) {
	ctx := context.Background()
	mustDec := func(str string) bson.Decimal128 {
		d, err := bson.ParseDecimal128(str)
		if err != nil {
			t.Fatalf("ParseDecimal128(%q): %v", str, err)
		}
		return d
	}

	t.Run("StoredRegexInArrayAndScalar", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "all_regex_bson",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("all_regex_bson")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		docs := []struct {
			id  string
			doc bson.D
		}{
			{"d1", bson.D{{Key: "_id", Value: "d1"}, {Key: "a", Value: bson.A{bson.Regex{Pattern: "^a", Options: "i"}}}}},
			{"d2", bson.D{{Key: "_id", Value: "d2"}, {Key: "a", Value: bson.A{bson.Regex{Pattern: "^a", Options: "ii"}}}}},
			{"d3", bson.D{{Key: "_id", Value: "d3"}, {Key: "a", Value: bson.A{bson.Regex{Pattern: "^a", Options: "m"}}}}},
			{"d4", bson.D{{Key: "_id", Value: "d4"}, {Key: "a", Value: bson.A{bson.Regex{Pattern: "^a", Options: "im"}}}}},
			{"d5", bson.D{{Key: "_id", Value: "d5"}, {Key: "a", Value: bson.A{bson.Regex{Pattern: "^a", Options: ""}}}}},
			{"d6", bson.D{{Key: "_id", Value: "d6"}, {Key: "a", Value: bson.Regex{Pattern: "^a", Options: "i"}}}},
		}
		for _, tc := range docs {
			raw, err := bson.Marshal(tc.doc)
			if err != nil {
				t.Fatalf("Marshal(%s): %v", tc.id, err)
			}
			if _, err := col.Insert([]byte(tc.id), raw); err != nil {
				t.Fatalf("Insert(%s): %v", tc.id, err)
			}
		}

		rxCI := query.Regex(query.Field("a"), "^a", true)
		rxCI.MatchArrayElem = true
		cp, err := query.Compile(col, mgr, query.QueryPlan{
			CollectionName: "all_regex_bson",
			Filter:         rxCI,
			OrderBy:        []query.OrderBySpec{{Field: "_id"}},
			Limit:          10,
			PostProject:    []query.NamedExpr{{Name: "_id", Expr: query.Field("_id")}},
		}, query.QueryOptions{NullSemantics: query.NullSemanticsMongo})
		if err != nil {
			t.Fatalf("Compile(rxCI): %v", err)
		}
		res, err := cp.Execute(ctx)
		if err != nil {
			t.Fatalf("Execute(rxCI): %v", err)
		}
		got := make([]string, len(res.Rows))
		for i, r := range res.Rows {
			got[i] = r.Values[0].AsString()
		}
		want := []string{"d1", "d2", "d6"}
		if !slices.Equal(got, want) {
			t.Fatalf("rxCI got %v, want %v", got, want)
		}
	})

	t.Run("AllNaNInequalityRawAndTuple", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "all_nan_bson",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("all_nan_bson")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		docs := []struct {
			id  string
			doc bson.D
		}{
			{"d1", bson.D{{Key: "_id", Value: "d1"}, {Key: "a", Value: bson.A{math.NaN()}}}},
			{"d2", bson.D{{Key: "_id", Value: "d2"}, {Key: "a", Value: bson.A{mustDec("NaN")}}}},
			{"d3", bson.D{{Key: "_id", Value: "d3"}, {Key: "a", Value: bson.A{bson.A{math.NaN()}}}}},
			{"d4", bson.D{{Key: "_id", Value: "d4"}, {Key: "a", Value: bson.A{bson.D{{Key: "x", Value: math.NaN()}}}}}},
			{"d5", bson.D{{Key: "_id", Value: "d5"}, {Key: "a", Value: bson.A{1.5}}}},
		}
		for _, tc := range docs {
			raw, err := bson.Marshal(tc.doc)
			if err != nil {
				t.Fatalf("Marshal(%s): %v", tc.id, err)
			}
			if _, err := col.Insert([]byte(tc.id), raw); err != nil {
				t.Fatalf("Insert(%s): %v", tc.id, err)
			}
		}

		for _, tc := range []struct {
			name string
			req  query.Value
			want []string
		}{
			{"float_nan", query.Float64Value(math.NaN()), nil},
			{"nested_arr_nan", query.ArrayValue([]query.Value{query.Float64Value(math.NaN())}), nil},
			{"nested_obj_nan", query.ObjectValue([]query.Value{query.StringValue("x"), query.Float64Value(math.NaN())}), nil},
			{"finite", query.Float64Value(1.5), []string{"d5"}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				cp, err := query.Compile(col, mgr, query.QueryPlan{
					CollectionName: "all_nan_bson",
					Filter:         query.Call("MONGO_ALL", query.Field("a"), query.Lit(query.ArrayValue([]query.Value{tc.req}))),
					OrderBy:        []query.OrderBySpec{{Field: "_id"}},
					Limit:          10,
					PostProject:    []query.NamedExpr{{Name: "_id", Expr: query.Field("_id")}},
				}, query.QueryOptions{NullSemantics: query.NullSemanticsMongo})
				if err != nil {
					t.Fatalf("Compile(%s): %v", tc.name, err)
				}
				res, err := cp.Execute(ctx)
				if err != nil {
					t.Fatalf("Execute(%s): %v", tc.name, err)
				}
				var got []string
				for _, r := range res.Rows {
					got = append(got, r.Values[0].AsString())
				}
				if !slices.Equal(got, tc.want) {
					t.Fatalf("Execute(%s) got %v, want %v", tc.name, got, tc.want)
				}
			})
		}

		// Also verify tuple-value (non-raw-BSON) MONGO_ALL evaluation.
		ce, err := query.CompileExpr(
			query.Call("MONGO_ALL", query.Field("a"), query.Lit(query.ArrayValue([]query.Value{query.Float64Value(math.NaN())}))),
			func(path string) int { return 0 },
			nil,
		)
		if err != nil {
			t.Fatalf("CompileExpr: %v", err)
		}
		got, err := ce.EvalBool(
			[]query.Value{query.ArrayValue([]query.Value{query.Float64Value(math.NaN())})},
			query.RowMeta{},
			nil,
			query.NullSemanticsMongo,
		)
		if err != nil {
			t.Fatalf("EvalBool: %v", err)
		}
		if got {
			t.Fatalf("tuple MONGO_ALL([NaN], [NaN]) = true, want false")
		}
	})
}
