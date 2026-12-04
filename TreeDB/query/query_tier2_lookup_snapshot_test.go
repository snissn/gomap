package query_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/query"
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
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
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
			}
		}()

		const readIters = 30
		for iter := 0; iter < readIters; iter++ {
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
		}

		stop.Store(true)
		wg.Wait()
		if v := writeErr.Load(); v != nil {
			t.Fatalf("concurrent writer failed: %v", v)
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
