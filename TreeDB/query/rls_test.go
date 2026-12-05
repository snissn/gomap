package query

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
)

func openQueryRLSTestDB(t testing.TB) (*backenddb.DB, *collections.CollectionManager) {
	t.Helper()
	db, err := backenddb.Open(backenddb.Options{
		Dir:        t.TempDir(),
		Durability: backenddb.DurabilityDurable,
	})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	mgr := collections.NewCollectionManager(db)
	t.Cleanup(func() {
		_ = mgr.Close()
		_ = db.Close()
	})
	return db, mgr
}

func TestQueryRLS_FailClosedMissingPrincipal(t *testing.T) {
	_, mgr := openQueryRLSTestDB(t)
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "q_rls_fail"}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("q_rls_fail")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.Insert([]byte("a1"), []byte(`{"tenant_id":"tenant-a","val":10}`)); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	col.SetRLSPolicy(collections.RLSPolicy{Enabled: true, TenantField: "tenant_id"})

	cp, err := Compile(col, mgr, QueryPlan{
		CollectionName: "q_rls_fail",
		PostProject:    []NamedExpr{{Name: "val", Expr: Field("val")}},
	}, QueryOptions{})
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}

	if _, err := cp.Execute(context.Background()); !errors.Is(err, collections.ErrRLSMissingPrincipal) {
		t.Fatalf("Execute(no principal) err=%v, want ErrRLSMissingPrincipal", err)
	}
	emptyTenantCtx := collections.WithPrincipal(context.Background(), collections.Principal{SubjectID: "u1"})
	if _, err := cp.Execute(emptyTenantCtx); !errors.Is(err, collections.ErrRLSMissingPrincipal) {
		t.Fatalf("Execute(empty tenant) err=%v, want ErrRLSMissingPrincipal", err)
	}
}

func TestQueryRLS_AllRoutesAndConcurrentPlanReuse(t *testing.T) {
	_, mgr := openQueryRLSTestDB(t)

	// Collection 1: Indexed + Text + Vector collection covering:
	// - RouteParallelProjectedScan
	// - RouteIndexedRowScan
	// - RouteCoveringIndex
	// - RoutePrimaryKeyRange
	// - RouteLateMaterializedTopN
	// - RouteTextBM25F
	// - RouteVectorFilteredANN
	// - RouteHybridRRF
	meta := &collections.CollectionMeta{
		Name: "q_rls_multi",
		Indexes: []collections.IndexDefinition{
			{Name: "idx_tenant", Field: "tenant_id", ValueType: collections.IndexValueString},
			{Name: "idx_cat", Field: "category", ValueType: collections.IndexValueString},
			{
				Name: "idx_tenant_score",
				Components: []collections.IndexComponent{
					{Field: "tenant_id", Direction: 1},
					{Field: "score", Direction: 1},
				},
			},
		},
		TextIndexes: []collections.TextIndexDefinition{
			{Name: "txt_body", Fields: []collections.TextIndexField{{Field: "body", Weight: 1}}},
		},
		VectorIndexes: []collections.VectorIndexDefinition{
			{Name: "vec_emb", Field: "embedding", Dimensions: 3, Metric: collections.VectorMetricCosine},
		},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("q_rls_multi")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	docs := []struct {
		id  string
		doc string
	}{
		{"a1", `{"tenant_id":"tenant-a","category":"books","score":10,"dept":"eng","body":"quantum physics alpha","embedding":[0.9,0.4,0.0]}`},
		{"a2", `{"tenant_id":"tenant-a","category":"books","score":20,"dept":"hr","body":"quantum biology alpha","embedding":[0.8,0.6,0.0]}`},
		{"a3", `{"tenant_id":"tenant-a","category":"games","score":30,"dept":"eng","body":"arcade alpha","embedding":[0.7,0.7,0.0]}`},
		{"b1", `{"tenant_id":"tenant-b","category":"books","score":100,"dept":"eng","body":"quantum physics secret alpha","embedding":[1.0,0.0,0.0]}`},
		{"b2", `{"tenant_id":"tenant-b","category":"books","score":200,"dept":"hr","body":"quantum secret alpha","embedding":[0.99,0.1,0.0]}`},
		{"b3", `{"tenant_id":"tenant-b","category":"games","score":300,"dept":"eng","body":"arcade secret alpha","embedding":[0.98,0.2,0.0]}`},
	}
	ids := make([][]byte, len(docs))
	raws := make([][]byte, len(docs))
	for i, d := range docs {
		ids[i] = []byte(d.id)
		raws[i] = []byte(d.doc)
	}
	if _, err := col.InsertBatch(ids, raws); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	col.SetRLSPolicy(collections.RLSPolicy{Enabled: true, TenantField: "tenant_id"})

	ctxA := collections.WithPrincipal(context.Background(), collections.Principal{TenantID: "tenant-a"})
	ctxB := collections.WithPrincipal(context.Background(), collections.Principal{TenantID: "tenant-b"})
	ctxAdmin := collections.WithPrincipal(context.Background(), collections.Principal{AllowBypass: true})

	assertNoCrossTenant := func(t *testing.T, label string, res *QueryResult, wantPrefix string, wantCount int) {
		t.Helper()
		if len(res.Rows) != wantCount {
			t.Fatalf("%s: got %d rows, want %d (route=%s)", label, len(res.Rows), wantCount, res.Stats.Route)
		}
		for _, r := range res.Rows {
			if wantPrefix != "" && !strings.HasPrefix(string(r.ID), wantPrefix) {
				t.Fatalf("%s: leaked cross-tenant row ID=%q (want prefix %q)", label, r.ID, wantPrefix)
			}
		}
	}

	// 1. Full scan / indexed scan + concurrent reuse of the SAME *CompiledPlan across Tenant A & Tenant B.
	scanPlan, err := Compile(col, mgr, QueryPlan{
		CollectionName: "q_rls_multi",
		PostProject:    []NamedExpr{{Name: "tenant_id", Expr: Field("tenant_id")}, {Name: "score", Expr: Field("score")}},
	}, QueryOptions{})
	if err != nil {
		t.Fatalf("Compile scanPlan: %v", err)
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 32)
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			ctx := ctxA
			wantTenant := "tenant-a"
			wantPrefix := "a"
			if gid%2 == 1 {
				ctx = ctxB
				wantTenant = "tenant-b"
				wantPrefix = "b"
			}
			for iter := 0; iter < 5; iter++ {
				res, err := scanPlan.Execute(ctx)
				if err != nil {
					errCh <- fmt.Errorf("gid=%d err=%v", gid, err)
					return
				}
				if len(res.Rows) != 3 {
					errCh <- fmt.Errorf("gid=%d rows=%d want 3", gid, len(res.Rows))
					return
				}
				for _, r := range res.Rows {
					if !strings.HasPrefix(string(r.ID), wantPrefix) || string(r.Values[0].Bytes) != wantTenant {
						errCh <- fmt.Errorf("gid=%d leaked row id=%q tenant=%q", gid, r.ID, r.Values[0].Bytes)
						return
					}
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	// Admin bypass sees all 6 rows.
	adminRes, err := scanPlan.Execute(ctxAdmin)
	if err != nil {
		t.Fatalf("scanPlan.Execute(admin): %v", err)
	}
	if len(adminRes.Rows) != 6 {
		t.Fatalf("admin scan rows=%d, want 6", len(adminRes.Rows))
	}

	// 2. Filtered indexed scan (category == "books").
	catPlan, err := Compile(col, mgr, QueryPlan{
		CollectionName: "q_rls_multi",
		Filter:         Eq(Field("category"), Lit(StringValue("books"))),
		PostProject:    []NamedExpr{{Name: "score", Expr: Field("score")}},
	}, QueryOptions{})
	if err != nil {
		t.Fatalf("Compile catPlan: %v", err)
	}
	resA, err := catPlan.Execute(ctxA)
	if err != nil {
		t.Fatalf("catPlan(A): %v", err)
	}
	assertNoCrossTenant(t, "catPlan(A)", resA, "a", 2)
	resB, err := catPlan.Execute(ctxB)
	if err != nil {
		t.Fatalf("catPlan(B): %v", err)
	}
	assertNoCrossTenant(t, "catPlan(B)", resB, "b", 2)

	// 3. Primary key range scan (_id >= "a1" AND _id <= "b9").
	pkPlan, err := Compile(col, mgr, QueryPlan{
		CollectionName: "q_rls_multi",
		Filter:         And(Gte(Field("_id"), Lit(StringValue("a1"))), Lte(Field("_id"), Lit(StringValue("b9")))),
		PostProject:    []NamedExpr{{Name: "score", Expr: Field("score")}},
	}, QueryOptions{})
	if err != nil {
		t.Fatalf("Compile pkPlan: %v", err)
	}
	pkResA, err := pkPlan.Execute(ctxA)
	if err != nil {
		t.Fatalf("pkPlan(A): %v", err)
	}
	assertNoCrossTenant(t, "pkPlan(A)", pkResA, "a", 3)

	// 4. Late-materialized Top-N (ORDER BY score DESC LIMIT 2).
	topNPlan, err := Compile(col, mgr, QueryPlan{
		CollectionName: "q_rls_multi",
		OrderBy:        []OrderBySpec{{Field: "score", Desc: true}},
		Limit:          2,
		PostProject:    []NamedExpr{{Name: "score", Expr: Field("score")}},
	}, QueryOptions{})
	if err != nil {
		t.Fatalf("Compile topNPlan: %v", err)
	}
	topNA, err := topNPlan.Execute(ctxA)
	if err != nil {
		t.Fatalf("topNPlan(A): %v", err)
	}
	assertNoCrossTenant(t, "topNPlan(A)", topNA, "a", 2)
	if topNA.Rows[0].Values[0].I64 != 30 {
		t.Fatalf("topNPlan(A) top score=%d, want 30 (leaked tenant-b?)", topNA.Rows[0].Values[0].I64)
	}

	// 5. Covering index / GroupBy aggregate (COUNT(*), SUM(score)).
	aggPlan, err := Compile(col, mgr, QueryPlan{
		CollectionName: "q_rls_multi",
		GroupBy: &GroupBySpec{
			Aggs: []AggSpec{
				{Name: "cnt", Op: AggCountStar},
				{Name: "total", Op: AggSum, Expr: Field("score")},
			},
		},
	}, QueryOptions{})
	if err != nil {
		t.Fatalf("Compile aggPlan: %v", err)
	}
	aggA, err := aggPlan.Execute(ctxA)
	if err != nil {
		t.Fatalf("aggPlan(A): %v", err)
	}
	if len(aggA.Rows) != 1 || aggA.Rows[0].Values[0].I64 != 3 || aggA.Rows[0].Values[1].I64 != 60 {
		t.Fatalf("aggPlan(A) got=%+v, want cnt=3 total=60", aggA.Rows)
	}
	aggB, err := aggPlan.Execute(ctxB)
	if err != nil {
		t.Fatalf("aggPlan(B): %v", err)
	}
	if len(aggB.Rows) != 1 || aggB.Rows[0].Values[0].I64 != 3 || aggB.Rows[0].Values[1].I64 != 600 {
		t.Fatalf("aggPlan(B) got=%+v, want cnt=3 total=600", aggB.Rows)
	}

	// 6. Text BM25F route.
	textPlan, err := Compile(col, mgr, QueryPlan{
		CollectionName: "q_rls_multi",
		TextSearch:     &TextSearchSpec{IndexName: "txt_body", Query: "quantum alpha", TopK: 5},
		PostProject:    []NamedExpr{{Name: "tenant_id", Expr: Field("tenant_id")}},
	}, QueryOptions{})
	if err != nil {
		t.Fatalf("Compile textPlan: %v", err)
	}
	textResA, err := textPlan.Execute(ctxA)
	if err != nil {
		t.Fatalf("textPlan(A): %v", err)
	}
	if len(textResA.Rows) == 0 {
		t.Fatalf("textPlan(A) returned 0 rows")
	}
	for _, r := range textResA.Rows {
		if !strings.HasPrefix(string(r.ID), "a") {
			t.Fatalf("textPlan(A) leaked cross-tenant doc ID=%q", r.ID)
		}
	}

	// 7. Vector Filtered ANN route.
	vecPlan, err := Compile(col, mgr, QueryPlan{
		CollectionName: "q_rls_multi",
		VectorSearch:   &VectorSearchSpec{IndexName: "vec_emb", Query: []float32{1.0, 0.0, 0.0}, TopK: 5},
		PostProject:    []NamedExpr{{Name: "tenant_id", Expr: Field("tenant_id")}},
	}, QueryOptions{})
	if err != nil {
		t.Fatalf("Compile vecPlan: %v", err)
	}
	vecResA, err := vecPlan.Execute(ctxA)
	if err != nil {
		t.Fatalf("vecPlan(A): %v", err)
	}
	assertNoCrossTenant(t, "vecPlan(A)", vecResA, "a", 3)

	// 8. Hybrid RRF route.
	hybPlan, err := Compile(col, mgr, QueryPlan{
		CollectionName: "q_rls_multi",
		HybridSearch: &HybridSearchSpec{
			Text:   &TextSearchSpec{IndexName: "txt_body", Query: "quantum alpha", TopK: 5},
			Vector: &VectorSearchSpec{IndexName: "vec_emb", Query: []float32{1.0, 0.0, 0.0}, TopK: 5},
			TopK:   5,
		},
		PostProject: []NamedExpr{{Name: "tenant_id", Expr: Field("tenant_id")}},
	}, QueryOptions{})
	if err != nil {
		t.Fatalf("Compile hybPlan: %v", err)
	}
	hybResA, err := hybPlan.Execute(ctxA)
	if err != nil {
		t.Fatalf("hybPlan(A): %v", err)
	}
	if len(hybResA.Rows) == 0 {
		t.Fatalf("hybPlan(A) returned 0 rows")
	}
	for _, r := range hybResA.Rows {
		if !strings.HasPrefix(string(r.ID), "a") {
			t.Fatalf("hybPlan(A) leaked cross-tenant doc ID=%q", r.ID)
		}
	}

	// 9. Custom ReadPredicate (ABAC: only dept=="eng" within caller's tenant).
	col.SetRLSPolicy(collections.RLSPolicy{
		Enabled:     true,
		TenantField: "tenant_id",
		ReadPredicate: func(_ context.Context, p collections.Principal, doc []byte) (bool, error) {
			return strings.Contains(string(doc), `"tenant_id":"`+p.TenantID+`"`) &&
				strings.Contains(string(doc), `"dept":"eng"`), nil
		},
	})
	abacResA, err := scanPlan.Execute(ctxA)
	if err != nil {
		t.Fatalf("abac scanPlan(A): %v", err)
	}
	assertNoCrossTenant(t, "abac(A)", abacResA, "a", 2) // a1 and a3 only (not a2 which is hr, not b1/b3)
}

func TestQueryRLS_ColumnarAndMetadataAggregates(t *testing.T) {
	opts := treedb.OptionsFor(treedb.ProfileDurable, t.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("open durable backend: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	t.Cleanup(func() {
		_ = mgr.Close()
		_ = cleanupDB()
	})
	var meta collections.CollectionMeta
	if err := json.Unmarshal([]byte(`{
		"name": "q_rls_col",
		"options": {
			"column_sidecars": {
				"columns": [
					{"name": "tenant_id", "path": "tenant_id", "value_type": "string", "owner": "typed_column_part"},
					{"name": "category", "path": "category", "value_type": "string", "owner": "typed_column_part"},
					{"name": "amount", "path": "amount", "value_type": "int64", "owner": "typed_column_part"}
				]
			}
		}
	}`), &meta); err != nil {
		t.Fatalf("unmarshal collection meta: %v", err)
	}
	if _, err := mgr.CreateCollection(&meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("q_rls_col")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.InsertBatch(
		[][]byte{[]byte("a1"), []byte("a2"), []byte("b1"), []byte("b2")},
		[][]byte{
			[]byte(`{"tenant_id":"tenant-a","category":"books","amount":10}`),
			[]byte(`{"tenant_id":"tenant-a","category":"games","amount":25}`),
			[]byte(`{"tenant_id":"tenant-b","category":"books","amount":500}`),
			[]byte(`{"tenant_id":"tenant-b","category":"games","amount":900}`),
		},
	); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	col.SetRLSPolicy(collections.RLSPolicy{Enabled: true, TenantField: "tenant_id"})
	ctxA := collections.WithPrincipal(context.Background(), collections.Principal{TenantID: "tenant-a"})
	ctxB := collections.WithPrincipal(context.Background(), collections.Principal{TenantID: "tenant-b"})

	// Unfiltered global COUNT(*)/SUM(amount)/MIN(amount)/MAX(amount) must NOT leak tenant-b via metadata shortcut!
	globalAgg, err := Compile(col, mgr, QueryPlan{
		CollectionName: "q_rls_col",
		GroupBy: &GroupBySpec{
			Aggs: []AggSpec{
				{Name: "cnt", Op: AggCountStar},
				{Name: "sum_amt", Op: AggSum, Expr: Field("amount")},
				{Name: "min_amt", Op: AggMin, Expr: Field("amount")},
				{Name: "max_amt", Op: AggMax, Expr: Field("amount")},
			},
		},
	}, QueryOptions{})
	if err != nil {
		t.Fatalf("Compile globalAgg: %v", err)
	}
	resA, err := globalAgg.Execute(ctxA)
	if err != nil {
		t.Fatalf("globalAgg(A): %v", err)
	}
	if len(resA.Rows) != 1 || resA.Rows[0].Values[0].I64 != 2 || resA.Rows[0].Values[1].I64 != 35 || resA.Rows[0].Values[2].I64 != 10 || resA.Rows[0].Values[3].I64 != 25 {
		t.Fatalf("globalAgg(A) leaked cross-tenant stats: got=%+v want cnt=2 sum=35 min=10 max=25", resA.Rows)
	}
	resB, err := globalAgg.Execute(ctxB)
	if err != nil {
		t.Fatalf("globalAgg(B): %v", err)
	}
	if len(resB.Rows) != 1 || resB.Rows[0].Values[0].I64 != 2 || resB.Rows[0].Values[1].I64 != 1400 || resB.Rows[0].Values[2].I64 != 500 || resB.Rows[0].Values[3].I64 != 900 {
		t.Fatalf("globalAgg(B) wrong stats: got=%+v want cnt=2 sum=1400 min=500 max=900", resB.Rows)
	}

	// GROUP BY category rollup must isolate per tenant.
	groupPlan, err := Compile(col, mgr, QueryPlan{
		CollectionName: "q_rls_col",
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "category", Expr: Field("category")}},
			Aggs: []AggSpec{{Name: "sum_amt", Op: AggSum, Expr: Field("amount")}},
		},
		OrderBy: []OrderBySpec{{Field: "category"}},
	}, QueryOptions{})
	if err != nil {
		t.Fatalf("Compile groupPlan: %v", err)
	}
	gA, err := groupPlan.Execute(ctxA)
	if err != nil {
		t.Fatalf("groupPlan(A): %v", err)
	}
	if len(gA.Rows) != 2 || gA.Rows[0].Values[1].I64 != 10 || gA.Rows[1].Values[1].I64 != 25 {
		t.Fatalf("groupPlan(A) got=%+v want books=10, games=25", gA.Rows)
	}
}

func TestQueryRLS_LookupJoinForeignIsolation(t *testing.T) {
	_, mgr := openQueryRLSTestDB(t)
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "orders_rls"}); err != nil {
		t.Fatalf("CreateCollection orders: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "profiles_rls"}); err != nil {
		t.Fatalf("CreateCollection profiles: %v", err)
	}
	orders, _ := mgr.OpenCollection("orders_rls")
	profiles, _ := mgr.OpenCollection("profiles_rls")

	if _, err := orders.InsertBatch(
		[][]byte{[]byte("o1")},
		[][]byte{[]byte(`{"tenant_id":"tenant-a","user_key":"shared-key"}`)},
	); err != nil {
		t.Fatalf("insert orders: %v", err)
	}
	if _, err := profiles.InsertBatch(
		[][]byte{[]byte("p-a"), []byte("p-b")},
		[][]byte{
			[]byte(`{"tenant_id":"tenant-a","user_key":"shared-key","secret":"ok-a"}`),
			[]byte(`{"tenant_id":"tenant-b","user_key":"shared-key","secret":"secret-b"}`),
		},
	); err != nil {
		t.Fatalf("insert profiles: %v", err)
	}

	orders.SetRLSPolicy(collections.RLSPolicy{Enabled: true, TenantField: "tenant_id"})
	profiles.SetRLSPolicy(collections.RLSPolicy{Enabled: true, TenantField: "tenant_id"})

	joinPlan, err := Compile(orders, mgr, QueryPlan{
		CollectionName: "orders_rls",
		Lookup: &LookupSpec{
			ForeignCollection: "profiles_rls",
			LocalField:        "user_key",
			ForeignField:      "user_key",
			As:                "prof",
			JoinKind:          JoinLeftArray,
		},
		PostProject: []NamedExpr{{Name: "prof", Expr: Field("prof")}},
	}, QueryOptions{})
	if err != nil {
		t.Fatalf("Compile joinPlan: %v", err)
	}

	ctxA := collections.WithPrincipal(context.Background(), collections.Principal{TenantID: "tenant-a"})
	res, err := joinPlan.Execute(ctxA)
	if err != nil {
		t.Fatalf("joinPlan(A): %v", err)
	}
	if len(res.Rows) != 1 || res.Rows[0].Values[0].Kind != KindArray || len(res.Rows[0].Values[0].Elems) != 1 {
		t.Fatalf("joinPlan(A) leaked foreign cross-tenant row: got=%+v", res.Rows)
	}
}

func TestQueryRLS_CustomReadPredicateSharedDocument(t *testing.T) {
	_, mgr := openQueryRLSTestDB(t)
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "q_rls_shared_pred",
		Indexes: []collections.IndexDefinition{
			{Name: "by_tenant", Field: "tenant_id", ValueType: collections.IndexValueString},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("q_rls_shared_pred")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.InsertBatch(
		[][]byte{[]byte("a1"), []byte("b_shared"), []byte("b_private")},
		[][]byte{
			[]byte(`{"tenant_id":"tenant-a","shared":false,"title":"owned"}`),
			[]byte(`{"tenant_id":"tenant-b","shared":true,"title":"shared-with-all"}`),
			[]byte(`{"tenant_id":"tenant-b","shared":false,"title":"private-b"}`),
		},
	); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	col.SetRLSPolicy(collections.RLSPolicy{
		Enabled:     true,
		TenantField: "tenant_id",
		ReadPredicate: func(_ context.Context, p collections.Principal, doc []byte) (bool, error) {
			s := string(doc)
			return strings.Contains(s, `"tenant_id":"`+p.TenantID+`"`) || strings.Contains(s, `"shared":true`), nil
		},
	})

	ctxA := collections.WithPrincipal(context.Background(), collections.Principal{TenantID: "tenant-a"})

	// Collection.GetContext allows the shared document.
	if _, err := col.GetContext(ctxA, []byte("b_shared")); err != nil {
		t.Fatalf("GetContext(A, b_shared): %v", err)
	}
	if _, err := col.GetContext(ctxA, []byte("b_private")); err == nil {
		t.Fatalf("GetContext(A, b_private) should fail closed")
	}

	// CompiledPlan.Execute must honor the same custom ReadPredicate without injecting tenant_id == tenant-a.
	plan, err := Compile(col, mgr, QueryPlan{
		CollectionName: "q_rls_shared_pred",
		PostProject:    []NamedExpr{{Name: "title", Expr: Field("title")}},
	}, QueryOptions{})
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	res, err := plan.Execute(ctxA)
	if err != nil {
		t.Fatalf("Execute(A): %v", err)
	}
	gotIDs := make(map[string]bool, len(res.Rows))
	for _, r := range res.Rows {
		gotIDs[string(r.ID)] = true
	}
	if len(gotIDs) != 2 || !gotIDs["a1"] || !gotIDs["b_shared"] || gotIDs["b_private"] {
		t.Fatalf("Execute(A) got IDs=%v, want {a1, b_shared}", gotIDs)
	}
}
