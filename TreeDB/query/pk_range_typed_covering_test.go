package query_test

import (
	"bytes"
	"context"
	"fmt"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/query"
)

func assertRowsEqual(t *testing.T, label string, got, want []query.Row) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: row count got=%d want=%d\ngot=%v\nwant=%v", label, len(got), len(want), got, want)
	}
	for i := range got {
		if len(got[i].Values) != len(want[i].Values) {
			t.Fatalf("%s: row[%d] col count got=%d want=%d", label, i, len(got[i].Values), len(want[i].Values))
		}
		for j := range got[i].Values {
			if !query.ValuesEqualForGroup(got[i].Values[j], want[i].Values[j], query.NullSemanticsSQL) {
				t.Fatalf("%s: row[%d].val[%d] got=%v want=%v", label, i, j, got[i].Values[j], want[i].Values[j])
			}
		}
	}
}

func TestPrimaryKeyRangePlanningAndParity(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	schema := &collections.RowSchema{
		Columns: []collections.RowColumnDef{
			{Name: "id", Type: collections.RowColInt64, PrimaryKey: true},
			{Name: "bucket", Type: collections.RowColInt64},
			{Name: "label", Type: collections.RowColString},
		},
	}
	opts, err := collections.NewRowCollectionOptionsWithSchema(collections.DocumentFormatTemplateV1, schema)
	if err != nil {
		t.Fatalf("NewRowCollectionOptionsWithSchema: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "pk_range_rows",
		Options: opts,
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("pk_range_rows")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	const totalRows = 200
	ids := make([][]byte, totalRows)
	rows := make([][]collections.RowValue, totalRows)
	for i := 0; i < totalRows; i++ {
		ids[i] = []byte(fmt.Sprintf("id_%04d", i))
		rows[i] = []collections.RowValue{
			{Int64: int64(i)},
			{Int64: int64(i % 7)},
			{String: fmt.Sprintf("lbl_%04d", i)},
		}
	}
	if _, err := col.InsertRowBatch(ids, rows); err != nil {
		t.Fatalf("InsertRowBatch: %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	ctx := context.Background()

	runPlan := func(t *testing.T, name string, plan query.QueryPlan, qopts query.QueryOptions) *query.QueryResult {
		t.Helper()
		cp, err := query.Compile(col, mgr, plan, qopts)
		if err != nil {
			t.Fatalf("%s: Compile: %v", name, err)
		}
		res, err := cp.Execute(ctx)
		if err != nil {
			t.Fatalf("%s: Execute: %v", name, err)
		}
		return res
	}

	// Reference execution forced onto full scan via OR(filter, false).
	runFallbackRef := func(t *testing.T, name string, plan query.QueryPlan, qopts query.QueryOptions) *query.QueryResult {
		t.Helper()
		refPlan := plan
		if refPlan.Filter != nil {
			refPlan.Filter = query.Or(refPlan.Filter, query.Lit(query.BoolValue(false)))
		}
		cp, err := query.Compile(col, mgr, refPlan, qopts)
		if err != nil {
			t.Fatalf("%s ref: Compile: %v", name, err)
		}
		if cp.Explain().Route == query.RoutePrimaryKeyRange {
			t.Fatalf("%s ref: expected non-PK-range reference route, got %s", name, cp.Explain().Route)
		}
		res, err := cp.Execute(ctx)
		if err != nil {
			t.Fatalf("%s ref: Execute: %v", name, err)
		}
		return res
	}

	baseProject := []query.NamedExpr{
		{Name: "_id", Expr: query.Field("_id")},
		{Name: "id", Expr: query.Field("id")},
		{Name: "bucket", Expr: query.Field("bucket")},
	}

	sqlOpts := query.QueryOptions{NullSemantics: query.NullSemanticsSQL}

	t.Run("half_open_range", func(t *testing.T) {
		plan := query.QueryPlan{
			CollectionName: "pk_range_rows",
			Filter: query.And(
				query.Gte(query.Field("_id"), query.Lit(query.StringValue("id_0040"))),
				query.Lt(query.Field("_id"), query.Lit(query.StringValue("id_0055"))),
			),
			PostProject: baseProject,
			OrderBy:     []query.OrderBySpec{{Field: "_id", Desc: false}},
		}
		got := runPlan(t, "half_open", plan, sqlOpts)
		want := runFallbackRef(t, "half_open", plan, sqlOpts)
		if got.Explain.Route != query.RoutePrimaryKeyRange {
			t.Fatalf("expected RoutePrimaryKeyRange, got %s", got.Explain.Route)
		}
		if got.Stats.PrimaryDocsRead != 15 {
			t.Fatalf("expected PrimaryDocsRead=15, got %d", got.Stats.PrimaryDocsRead)
		}
		assertRowsEqual(t, "half_open", got.Rows, want.Rows)
	})

	t.Run("gt_and_lte_bounds", func(t *testing.T) {
		plan := query.QueryPlan{
			CollectionName: "pk_range_rows",
			Filter: query.And(
				query.Gt(query.Field("_id"), query.Lit(query.StringValue("id_0100"))),
				query.Lte(query.Field("_id"), query.Lit(query.StringValue("id_0110"))),
			),
			PostProject: baseProject,
			OrderBy:     []query.OrderBySpec{{Field: "_id", Desc: false}},
		}
		got := runPlan(t, "gt_lte", plan, sqlOpts)
		want := runFallbackRef(t, "gt_lte", plan, sqlOpts)
		if got.Explain.Route != query.RoutePrimaryKeyRange {
			t.Fatalf("expected RoutePrimaryKeyRange, got %s", got.Explain.Route)
		}
		if got.Stats.PrimaryDocsRead != 10 {
			t.Fatalf("expected PrimaryDocsRead=10, got %d", got.Stats.PrimaryDocsRead)
		}
		assertRowsEqual(t, "gt_lte", got.Rows, want.Rows)
	})

	t.Run("flipped_operands_and_params", func(t *testing.T) {
		plan := query.QueryPlan{
			CollectionName: "pk_range_rows",
			Filter: query.And(
				query.Lte(query.Param(0), query.Field("_id")),
				query.Gt(query.Param(1), query.Field("_id")),
			),
			PostProject: baseProject,
			OrderBy:     []query.OrderBySpec{{Field: "_id", Desc: false}},
		}
		pOpts := query.QueryOptions{
			NullSemantics: query.NullSemanticsSQL,
			Params:        []query.Value{query.StringValue("id_0020"), query.StringValue("id_0030")},
		}
		got := runPlan(t, "flipped_params", plan, pOpts)
		want := runFallbackRef(t, "flipped_params", plan, pOpts)
		if got.Explain.Route != query.RoutePrimaryKeyRange {
			t.Fatalf("expected RoutePrimaryKeyRange, got %s", got.Explain.Route)
		}
		if got.Stats.PrimaryDocsRead != 10 {
			t.Fatalf("expected PrimaryDocsRead=10, got %d", got.Stats.PrimaryDocsRead)
		}
		assertRowsEqual(t, "flipped_params", got.Rows, want.Rows)
	})

	t.Run("empty_ranges", func(t *testing.T) {
		cases := []*query.Expr{
			query.And(
				query.Gt(query.Field("_id"), query.Lit(query.StringValue("id_0100"))),
				query.Lt(query.Field("_id"), query.Lit(query.StringValue("id_0050"))),
			),
			query.And(
				query.Gt(query.Field("_id"), query.Lit(query.StringValue("id_0050"))),
				query.Lt(query.Field("_id"), query.Lit(query.StringValue("id_0050"))),
			),
			query.And(
				query.Gte(query.Field("_id"), query.Lit(query.StringValue("id_0050"))),
				query.Lt(query.Field("_id"), query.Lit(query.StringValue("id_0050"))),
			),
			query.Lt(query.Field("_id"), query.Lit(query.StringValue(""))),
		}
		for i, filter := range cases {
			plan := query.QueryPlan{
				CollectionName: "pk_range_rows",
				Filter:         filter,
				PostProject:    baseProject,
			}
			got := runPlan(t, fmt.Sprintf("empty_%d", i), plan, sqlOpts)
			if got.Explain.Route != query.RoutePrimaryKeyRange {
				t.Fatalf("empty_%d: expected RoutePrimaryKeyRange, got %s", i, got.Explain.Route)
			}
			if len(got.Rows) != 0 || got.Stats.PrimaryDocsRead != 0 {
				t.Fatalf("empty_%d: expected 0 rows and 0 PrimaryDocsRead, got rows=%d read=%d", i, len(got.Rows), got.Stats.PrimaryDocsRead)
			}
		}
	})

	t.Run("residual_filter", func(t *testing.T) {
		plan := query.QueryPlan{
			CollectionName: "pk_range_rows",
			Filter: query.And(
				query.Gte(query.Field("_id"), query.Lit(query.StringValue("id_0010"))),
				query.And(
					query.Lt(query.Field("_id"), query.Lit(query.StringValue("id_0050"))),
					query.Eq(query.Field("bucket"), query.Lit(query.Int64Value(3))),
				),
			),
			PostProject: baseProject,
			OrderBy:     []query.OrderBySpec{{Field: "_id", Desc: false}},
		}
		got := runPlan(t, "residual", plan, sqlOpts)
		want := runFallbackRef(t, "residual", plan, sqlOpts)
		if got.Explain.Route != query.RoutePrimaryKeyRange {
			t.Fatalf("expected RoutePrimaryKeyRange, got %s", got.Explain.Route)
		}
		if got.Stats.PrimaryDocsRead != 40 {
			t.Fatalf("expected PrimaryDocsRead=40, got %d", got.Stats.PrimaryDocsRead)
		}
		assertRowsEqual(t, "residual", got.Rows, want.Rows)
	})

	t.Run("limit_offset_asc_early_stop", func(t *testing.T) {
		plan := query.QueryPlan{
			CollectionName: "pk_range_rows",
			Filter:         query.Gte(query.Field("_id"), query.Lit(query.StringValue("id_0020"))),
			PostProject:    baseProject,
			OrderBy:        []query.OrderBySpec{{Field: "_id", Desc: false}},
			Offset:         5,
			Limit:          10,
		}
		got := runPlan(t, "limit_asc", plan, sqlOpts)
		want := runFallbackRef(t, "limit_asc", plan, sqlOpts)
		if got.Explain.Route != query.RoutePrimaryKeyRange {
			t.Fatalf("expected RoutePrimaryKeyRange, got %s", got.Explain.Route)
		}
		if got.Stats.PrimaryDocsRead > 16 {
			t.Fatalf("expected early-stop PrimaryDocsRead <= 16, got %d", got.Stats.PrimaryDocsRead)
		}
		assertRowsEqual(t, "limit_asc", got.Rows, want.Rows)
	})

	t.Run("order_by_id_desc_with_limit", func(t *testing.T) {
		plan := query.QueryPlan{
			CollectionName: "pk_range_rows",
			Filter: query.And(
				query.Gte(query.Field("_id"), query.Lit(query.StringValue("id_0020"))),
				query.Lt(query.Field("_id"), query.Lit(query.StringValue("id_0080"))),
			),
			PostProject: baseProject,
			OrderBy:     []query.OrderBySpec{{Field: "_id", Desc: true}},
			Offset:      3,
			Limit:       7,
		}
		got := runPlan(t, "order_desc", plan, sqlOpts)
		want := runFallbackRef(t, "order_desc", plan, sqlOpts)
		if got.Explain.Route != query.RoutePrimaryKeyRange {
			t.Fatalf("expected RoutePrimaryKeyRange, got %s", got.Explain.Route)
		}
		if got.Stats.PrimaryDocsRead > 11 {
			t.Fatalf("expected reverse early-stop PrimaryDocsRead <= 11, got %d", got.Stats.PrimaryDocsRead)
		}
		assertRowsEqual(t, "order_desc", got.Rows, want.Rows)
	})

	t.Run("fallbacks", func(t *testing.T) {
		// Non-string _id literal (int64, bytes) must fall back cleanly with parity.
		for name, filter := range map[string]*query.Expr{
			"int_lit":   query.Gte(query.Field("_id"), query.Lit(query.Int64Value(10))),
			"bytes_lit": query.Gte(query.Field("_id"), query.Lit(query.BytesValue([]byte("id_0010")))),
			"is_null":   query.IsNull(query.Field("_id")),
			"eq_null":   query.Eq(query.Field("_id"), query.Lit(query.NullValue())),
		} {
			plan := query.QueryPlan{
				CollectionName: "pk_range_rows",
				Filter:         filter,
				PostProject:    baseProject,
				OrderBy:        []query.OrderBySpec{{Field: "_id", Desc: false}},
			}
			got := runPlan(t, name, plan, sqlOpts)
			if got.Explain.Route == query.RoutePrimaryKeyRange {
				t.Fatalf("%s: must fall back from RoutePrimaryKeyRange", name)
			}
			want := runFallbackRef(t, name, plan, sqlOpts)
			assertRowsEqual(t, name, got.Rows, want.Rows)
		}

		// NullSemanticsMongo must fall back cleanly.
		mongoPlan := query.QueryPlan{
			CollectionName: "pk_range_rows",
			Filter:         query.Gte(query.Field("_id"), query.Lit(query.StringValue("id_0010"))),
			PostProject:    baseProject,
		}
		gotMongo := runPlan(t, "mongo_fallback", mongoPlan, query.QueryOptions{NullSemantics: query.NullSemanticsMongo})
		if gotMongo.Explain.Route == query.RoutePrimaryKeyRange {
			t.Fatalf("mongo_fallback: must fall back from RoutePrimaryKeyRange")
		}
	})

	t.Run("raw_doc_residual_filter_materializes_template_v1", func(t *testing.T) {
		rawDocPlan := query.QueryPlan{
			CollectionName: "pk_range_rows",
			Filter: query.And(
				query.Eq(query.Field("_id"), query.Lit(query.StringValue("id_0010"))),
				query.Not(query.IsNull(query.Field("_doc"))),
			),
			PostProject: baseProject,
		}
		got := runPlan(t, "raw_doc_residual", rawDocPlan, sqlOpts)
		if got.Explain.Route != query.RoutePrimaryKeyRange {
			t.Fatalf("raw_doc_residual: route=%s want %s", got.Explain.Route, query.RoutePrimaryKeyRange)
		}
		if len(got.Rows) != 1 || string(got.Rows[0].ID) != "id_0010" {
			t.Fatalf("raw_doc_residual: got %d rows (%+v), want 1 row id_0010", len(got.Rows), got.Rows)
		}
	})
}

func TestTypedIndexCoveringPlanningAndParity(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	schema := &collections.RowSchema{
		Columns: []collections.RowColumnDef{
			{Name: "id", Type: collections.RowColInt64, PrimaryKey: true},
			{Name: "bucket", Type: collections.RowColInt64, Nullable: false},
			{Name: "score", Type: collections.RowColFloat64, Nullable: false},
			{Name: "active", Type: collections.RowColBool, Nullable: false},
			{Name: "tag", Type: collections.RowColString, Nullable: false},
			{Name: "opt_bucket", Type: collections.RowColInt64, Nullable: true},
			{Name: "opt_score", Type: collections.RowColFloat64, Nullable: true},
			{Name: "opt_active", Type: collections.RowColBool, Nullable: true},
			{Name: "opt_tag", Type: collections.RowColString, Nullable: true},
			{Name: "raw_bin", Type: collections.RowColBytes, Nullable: false},
		},
	}
	opts, err := collections.NewRowCollectionOptionsWithSchema(collections.DocumentFormatTemplateV1, schema)
	if err != nil {
		t.Fatalf("NewRowCollectionOptionsWithSchema: %v", err)
	}

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "typed_cov_idx",
		Options: opts,
		Indexes: []collections.IndexDefinition{
			{Name: "idx_bucket", Field: "bucket", ValueType: collections.IndexValueInt64},
			{Name: "idx_score", Field: "score", ValueType: collections.IndexValueDouble},
			{Name: "idx_active", Field: "active", ValueType: collections.IndexValueBool},
			{Name: "idx_tag", Field: "tag", ValueType: collections.IndexValueString},
			{Name: "idx_opt_bucket", Field: "opt_bucket", ValueType: collections.IndexValueInt64},
			{Name: "idx_opt_score", Field: "opt_score", ValueType: collections.IndexValueDouble},
			{Name: "idx_opt_active", Field: "opt_active", ValueType: collections.IndexValueBool},
			{Name: "idx_opt_tag", Field: "opt_tag", ValueType: collections.IndexValueString},
			{Name: "idx_raw_bin", Field: "raw_bin", ValueType: collections.IndexValueString},
		},
	}); err != nil {
		t.Fatalf("CreateCollection indexed: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "typed_cov_scan",
		Options: opts,
	}); err != nil {
		t.Fatalf("CreateCollection scan: %v", err)
	}
	// Separate collection with ONLY a nullable index so COUNT(*) tests nullable fallback.
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "typed_cov_nullable_only",
		Options: opts,
		Indexes: []collections.IndexDefinition{
			{Name: "idx_opt_bucket", Field: "opt_bucket", ValueType: collections.IndexValueInt64},
		},
	}); err != nil {
		t.Fatalf("CreateCollection nullable_only: %v", err)
	}

	idxCol, err := mgr.OpenCollection("typed_cov_idx")
	if err != nil {
		t.Fatalf("OpenCollection idx: %v", err)
	}
	scanCol, err := mgr.OpenCollection("typed_cov_scan")
	if err != nil {
		t.Fatalf("OpenCollection scan: %v", err)
	}
	nullOnlyCol, err := mgr.OpenCollection("typed_cov_nullable_only")
	if err != nil {
		t.Fatalf("OpenCollection nullable_only: %v", err)
	}

	const n = 120
	ids := make([][]byte, n)
	rows := make([][]collections.RowValue, n)
	tags := []string{"alpha", "beta", "gamma", "delta"}
	for i := 0; i < n; i++ {
		ids[i] = []byte(fmt.Sprintf("r_%04d", i))
		optBucket := collections.RowValue{Int64: int64(i % 5)}
		optScore := collections.RowValue{Float64: float64(i%4) * 1.5}
		optActive := collections.RowValue{Bool: i%2 == 0}
		optTag := collections.RowValue{String: tags[i%len(tags)]}
		if i%3 == 0 {
			optBucket = collections.RowNull()
			optScore = collections.RowNull()
			optActive = collections.RowNull()
			optTag = collections.RowNull()
		}
		rows[i] = []collections.RowValue{
			{Int64: int64(i)},
			{Int64: int64(i % 8)},
			{Float64: float64(i%5) * 2.25},
			{Bool: i%3 == 0},
			{String: tags[i%len(tags)]},
			optBucket,
			optScore,
			optActive,
			optTag,
			{Bytes: []byte(fmt.Sprintf("bin_%d", i%3))},
		}
	}
	for _, c := range []*collections.Collection{idxCol, scanCol, nullOnlyCol} {
		if _, err := c.InsertRowBatch(ids, rows); err != nil {
			t.Fatalf("InsertRowBatch %s: %v", c.Name(), err)
		}
		if err := c.Flush(); err != nil {
			t.Fatalf("Flush %s: %v", c.Name(), err)
		}
	}

	ctx := context.Background()
	sqlOpts := query.QueryOptions{NullSemantics: query.NullSemanticsSQL}

	checkParity := func(t *testing.T, name string, col *collections.Collection, plan query.QueryPlan, expectCovering bool) {
		t.Helper()
		pIdx := plan
		pIdx.CollectionName = col.Name()
		cpIdx, err := query.Compile(col, mgr, pIdx, sqlOpts)
		if err != nil {
			t.Fatalf("%s idx Compile: %v", name, err)
		}
		resIdx, err := cpIdx.Execute(ctx)
		if err != nil {
			t.Fatalf("%s idx Execute: %v", name, err)
		}

		pScan := plan
		pScan.CollectionName = scanCol.Name()
		cpScan, err := query.Compile(scanCol, mgr, pScan, sqlOpts)
		if err != nil {
			t.Fatalf("%s scan Compile: %v", name, err)
		}
		resScan, err := cpScan.Execute(ctx)
		if err != nil {
			t.Fatalf("%s scan Execute: %v", name, err)
		}

		if expectCovering {
			if resIdx.Explain.Route != query.RouteCoveringIndex {
				t.Fatalf("%s: expected RouteCoveringIndex, got %s", name, resIdx.Explain.Route)
			}
			if resIdx.Stats.PrimaryDocsRead != 0 {
				t.Fatalf("%s: expected PrimaryDocsRead=0, got %d", name, resIdx.Stats.PrimaryDocsRead)
			}
		} else {
			if resIdx.Explain.Route == query.RouteCoveringIndex {
				t.Fatalf("%s: must NOT use RouteCoveringIndex, got %s (indexes=%v)", name, resIdx.Explain.Route, resIdx.Explain.SelectedIndexes)
			}
		}
		assertRowsEqual(t, name, resIdx.Rows, resScan.Rows)
	}

	// 1. NOT NULL typed columns (int64, double, bool, string): GROUP BY, COUNT(*), MIN, MAX, DISTINCT must use RouteCoveringIndex.
	for _, field := range []string{"bucket", "score", "active", "tag"} {
		checkParity(t, "groupby_"+field, idxCol, query.QueryPlan{
			GroupBy: &query.GroupBySpec{
				Keys: []query.NamedExpr{{Name: field, Expr: query.Field(field)}},
				Aggs: []query.AggSpec{{Name: "cnt", Op: query.AggCountStar}},
			},
			OrderBy: []query.OrderBySpec{{Field: field, Desc: false}},
		}, true)

		checkParity(t, "min_"+field, idxCol, query.QueryPlan{
			GroupBy: &query.GroupBySpec{
				Aggs: []query.AggSpec{{Name: "m", Op: query.AggMin, Expr: query.Field(field)}},
			},
		}, true)

		checkParity(t, "max_"+field, idxCol, query.QueryPlan{
			GroupBy: &query.GroupBySpec{
				Aggs: []query.AggSpec{{Name: "m", Op: query.AggMax, Expr: query.Field(field)}},
			},
		}, true)

		checkParity(t, "distinct_"+field, idxCol, query.QueryPlan{
			Distinct:    true,
			PostProject: []query.NamedExpr{{Name: field, Expr: query.Field(field)}},
			OrderBy:     []query.OrderBySpec{{Field: field, Desc: false}},
		}, true)
	}

	// Unbounded COUNT(*) on NOT NULL typed index.
	checkParity(t, "count_star_not_null", idxCol, query.QueryPlan{
		GroupBy: &query.GroupBySpec{
			Aggs: []query.AggSpec{{Name: "cnt", Op: query.AggCountStar}},
		},
	}, true)

	// Equality & range filter on NOT NULL typed index.
	checkParity(t, "count_eq_bucket", idxCol, query.QueryPlan{
		Filter: query.Eq(query.Field("bucket"), query.Lit(query.Int64Value(3))),
		GroupBy: &query.GroupBySpec{
			Aggs: []query.AggSpec{{Name: "cnt", Op: query.AggCountStar}},
		},
	}, true)

	checkParity(t, "groupby_range_bucket", idxCol, query.QueryPlan{
		Filter: query.And(
			query.Gte(query.Field("bucket"), query.Lit(query.Int64Value(2))),
			query.Lte(query.Field("bucket"), query.Lit(query.Int64Value(5))),
		),
		GroupBy: &query.GroupBySpec{
			Keys: []query.NamedExpr{{Name: "bucket", Expr: query.Field("bucket")}},
			Aggs: []query.AggSpec{{Name: "cnt", Op: query.AggCountStar}},
		},
		OrderBy: []query.OrderBySpec{{Field: "bucket", Desc: false}},
	}, true)

	// 2. Nullable typed columns: unbounded GROUP BY / COUNT(*) / DISTINCT must fall back so NULLs are never dropped.
	for _, field := range []string{"opt_bucket", "opt_score", "opt_active", "opt_tag"} {
		checkParity(t, "nullable_unbounded_groupby_"+field, idxCol, query.QueryPlan{
			GroupBy: &query.GroupBySpec{
				Keys: []query.NamedExpr{{Name: field, Expr: query.Field(field)}},
				Aggs: []query.AggSpec{{Name: "cnt", Op: query.AggCountStar}},
			},
			OrderBy: []query.OrderBySpec{{Field: field, Desc: false, NullsLast: true}},
		}, false)

		checkParity(t, "nullable_unbounded_distinct_"+field, idxCol, query.QueryPlan{
			Distinct:    true,
			PostProject: []query.NamedExpr{{Name: field, Expr: query.Field(field)}},
			OrderBy:     []query.OrderBySpec{{Field: field, Desc: false, NullsLast: true}},
		}, false)

		// MIN/MAX ignore NULLs so they CAN use RouteCoveringIndex on matching RowSchema nullable columns.
		checkParity(t, "nullable_min_"+field, idxCol, query.QueryPlan{
			GroupBy: &query.GroupBySpec{
				Aggs: []query.AggSpec{{Name: "m", Op: query.AggMin, Expr: query.Field(field)}},
			},
		}, true)
		checkParity(t, "nullable_max_"+field, idxCol, query.QueryPlan{
			GroupBy: &query.GroupBySpec{
				Aggs: []query.AggSpec{{Name: "m", Op: query.AggMax, Expr: query.Field(field)}},
			},
		}, true)
	}

	// Unbounded COUNT(*) on collection with only a nullable typed index must fall back.
	checkParity(t, "nullable_only_count_star", nullOnlyCol, query.QueryPlan{
		GroupBy: &query.GroupBySpec{
			Aggs: []query.AggSpec{{Name: "cnt", Op: query.AggCountStar}},
		},
	}, false)

	// Filtered queries on nullable typed column that strictly exclude NULLs CAN use RouteCoveringIndex.
	checkParity(t, "nullable_filtered_groupby_range", idxCol, query.QueryPlan{
		Filter: query.Gte(query.Field("opt_bucket"), query.Lit(query.Int64Value(1))),
		GroupBy: &query.GroupBySpec{
			Keys: []query.NamedExpr{{Name: "opt_bucket", Expr: query.Field("opt_bucket")}},
			Aggs: []query.AggSpec{{Name: "cnt", Op: query.AggCountStar}},
		},
		OrderBy: []query.OrderBySpec{{Field: "opt_bucket", Desc: false}},
	}, true)

	checkParity(t, "nullable_filtered_count_eq", idxCol, query.QueryPlan{
		Filter: query.Eq(query.Field("opt_bucket"), query.Lit(query.Int64Value(2))),
		GroupBy: &query.GroupBySpec{
			Aggs: []query.AggSpec{{Name: "cnt", Op: query.AggCountStar}},
		},
	}, true)

	// 3. RowColBytes with IndexValueString must NEVER use RouteCoveringIndex.
	checkParity(t, "bytes_col_string_idx_groupby", idxCol, query.QueryPlan{
		GroupBy: &query.GroupBySpec{
			Keys: []query.NamedExpr{{Name: "raw_bin", Expr: query.Field("raw_bin")}},
			Aggs: []query.AggSpec{{Name: "cnt", Op: query.AggCountStar}},
		},
		OrderBy: []query.OrderBySpec{{Field: "raw_bin", Desc: false}},
	}, false)

	// Silence unused bytes import if needed.
	_ = bytes.Equal
}

func TestPrimaryKeyRangeGroupByAndNonIDOrder(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	schema := &collections.RowSchema{
		Columns: []collections.RowColumnDef{
			{Name: "id", Type: collections.RowColInt64, PrimaryKey: true},
			{Name: "bucket", Type: collections.RowColInt64},
		},
	}
	opts, err := collections.NewRowCollectionOptionsWithSchema(collections.DocumentFormatTemplateV1, schema)
	if err != nil {
		t.Fatalf("NewRowCollectionOptionsWithSchema: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "pk_gb", Options: opts}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("pk_gb")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	ids := make([][]byte, 100)
	rows := make([][]collections.RowValue, 100)
	for i := 0; i < 100; i++ {
		ids[i] = []byte(fmt.Sprintf("k_%04d", i))
		rows[i] = []collections.RowValue{{Int64: int64(i)}, {Int64: int64(i % 5)}}
	}
	if _, err := col.InsertRowBatch(ids, rows); err != nil {
		t.Fatalf("InsertRowBatch: %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	ctx := context.Background()
	sqlOpts := query.QueryOptions{NullSemantics: query.NullSemanticsSQL}

	// 1. GROUP BY over _id range.
	gbPlan := query.QueryPlan{
		CollectionName: "pk_gb",
		Filter: query.And(
			query.Gte(query.Field("_id"), query.Lit(query.StringValue("k_0020"))),
			query.Lt(query.Field("_id"), query.Lit(query.StringValue("k_0045"))),
		),
		GroupBy: &query.GroupBySpec{
			Keys: []query.NamedExpr{{Name: "bucket", Expr: query.Field("bucket")}},
			Aggs: []query.AggSpec{{Name: "cnt", Op: query.AggCountStar}},
		},
		OrderBy: []query.OrderBySpec{{Field: "bucket", Desc: false}},
	}
	cp, err := query.Compile(col, mgr, gbPlan, sqlOpts)
	if err != nil {
		t.Fatalf("Compile gb: %v", err)
	}
	res, err := cp.Execute(ctx)
	if err != nil {
		t.Fatalf("Execute gb: %v", err)
	}
	if res.Explain.Route != query.RoutePrimaryKeyRange {
		t.Fatalf("expected RoutePrimaryKeyRange, got %s", res.Explain.Route)
	}
	if res.Stats.PrimaryDocsRead != 25 {
		t.Fatalf("expected PrimaryDocsRead=25, got %d", res.Stats.PrimaryDocsRead)
	}
	if len(res.Rows) != 5 {
		t.Fatalf("expected 5 groups, got %d", len(res.Rows))
	}
	for _, r := range res.Rows {
		if r.Values[1].I64 != 5 {
			t.Fatalf("expected count 5 per bucket, got %v", r.Values)
		}
	}

	// 2. Global COUNT(*) over empty _id range must return 0 (1 row with value 0).
	emptyCountPlan := query.QueryPlan{
		CollectionName: "pk_gb",
		Filter: query.And(
			query.Gt(query.Field("_id"), query.Lit(query.StringValue("k_0080"))),
			query.Lt(query.Field("_id"), query.Lit(query.StringValue("k_0020"))),
		),
		GroupBy: &query.GroupBySpec{
			Aggs: []query.AggSpec{{Name: "cnt", Op: query.AggCountStar}},
		},
	}
	cpEmpty, err := query.Compile(col, mgr, emptyCountPlan, sqlOpts)
	if err != nil {
		t.Fatalf("Compile emptyCount: %v", err)
	}
	resEmpty, err := cpEmpty.Execute(ctx)
	if err != nil {
		t.Fatalf("Execute emptyCount: %v", err)
	}
	if resEmpty.Explain.Route != query.RoutePrimaryKeyRange {
		t.Fatalf("expected RoutePrimaryKeyRange, got %s", resEmpty.Explain.Route)
	}
	if len(resEmpty.Rows) != 1 || resEmpty.Rows[0].Values[0].I64 != 0 {
		t.Fatalf("expected single row count=0, got %v", resEmpty.Rows)
	}

	// 3. Single-key equality _id = X and non-_id ORDER BY.
	eqPlan := query.QueryPlan{
		CollectionName: "pk_gb",
		Filter:         query.Eq(query.Field("_id"), query.Lit(query.StringValue("k_0042"))),
		PostProject:    []query.NamedExpr{{Name: "id", Expr: query.Field("id")}},
	}
	cpEq, err := query.Compile(col, mgr, eqPlan, sqlOpts)
	if err != nil {
		t.Fatalf("Compile eq: %v", err)
	}
	resEq, err := cpEq.Execute(ctx)
	if err != nil {
		t.Fatalf("Execute eq: %v", err)
	}
	if resEq.Explain.Route != query.RoutePrimaryKeyRange || resEq.Stats.PrimaryDocsRead != 1 {
		t.Fatalf("expected RoutePrimaryKeyRange with PrimaryDocsRead=1, got route=%s read=%d", resEq.Explain.Route, resEq.Stats.PrimaryDocsRead)
	}
	if len(resEq.Rows) != 1 || resEq.Rows[0].Values[0].I64 != 42 {
		t.Fatalf("expected id=42, got %v", resEq.Rows)
	}

	ordPlan := query.QueryPlan{
		CollectionName: "pk_gb",
		Filter: query.And(
			query.Gte(query.Field("_id"), query.Lit(query.StringValue("k_0010"))),
			query.Lt(query.Field("_id"), query.Lit(query.StringValue("k_0020"))),
		),
		PostProject: []query.NamedExpr{
			{Name: "id", Expr: query.Field("id")},
			{Name: "bucket", Expr: query.Field("bucket")},
		},
		OrderBy: []query.OrderBySpec{
			{Field: "bucket", Desc: true},
			{Field: "id", Desc: false},
		},
	}
	cpOrd, err := query.Compile(col, mgr, ordPlan, sqlOpts)
	if err != nil {
		t.Fatalf("Compile ord: %v", err)
	}
	resOrd, err := cpOrd.Execute(ctx)
	if err != nil {
		t.Fatalf("Execute ord: %v", err)
	}
	if resOrd.Explain.Route != query.RoutePrimaryKeyRange || resOrd.Stats.PrimaryDocsRead != 10 {
		t.Fatalf("expected RoutePrimaryKeyRange with PrimaryDocsRead=10, got route=%s read=%d", resOrd.Explain.Route, resOrd.Stats.PrimaryDocsRead)
	}
	if len(resOrd.Rows) != 10 || resOrd.Rows[0].Values[1].I64 != 4 || resOrd.Rows[0].Values[0].I64 != 14 {
		t.Fatalf("unexpected non-ID ordered first row: %v", resOrd.Rows)
	}
}

func TestTypedIndexCoveringSchemalessJSONEdgeCases(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	jsonOpts := collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "sl_idx",
		Options: jsonOpts,
		Indexes: []collections.IndexDefinition{
			{Name: "idx_v", Field: "v", ValueType: collections.IndexValueInt64},
		},
	}); err != nil {
		t.Fatalf("CreateCollection sl_idx: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "sl_scan",
		Options: jsonOpts,
	}); err != nil {
		t.Fatalf("CreateCollection sl_scan: %v", err)
	}
	idxCol, err := mgr.OpenCollection("sl_idx")
	if err != nil {
		t.Fatalf("OpenCollection sl_idx: %v", err)
	}
	scanCol, err := mgr.OpenCollection("sl_scan")
	if err != nil {
		t.Fatalf("OpenCollection sl_scan: %v", err)
	}
	docs := []struct {
		id  string
		doc string
	}{
		{"d1", `{"v": 1}`},
		{"d2", `{"v": 1}`},
		{"d3", `{"v": 2}`},
		{"d4", `{"v": null}`},
		{"d5", `{}`},
		{"d6", `{"v": {"$numberLong": "1"}}`},
	}
	for _, c := range []*collections.Collection{idxCol, scanCol} {
		for _, d := range docs {
			if _, err := c.Insert([]byte(d.id), []byte(d.doc)); err != nil {
				t.Fatalf("Insert %s: %v", d.id, err)
			}
		}
		if err := c.Flush(); err != nil {
			t.Fatalf("Flush: %v", err)
		}
	}

	ctx := context.Background()
	sqlOpts := query.QueryOptions{NullSemantics: query.NullSemanticsSQL}

	// 1. Unbounded GROUP BY on schemaless typed index must fall back so null/missing/wrong-type are preserved.
	gbPlan := query.QueryPlan{
		GroupBy: &query.GroupBySpec{
			Keys: []query.NamedExpr{{Name: "v", Expr: query.Field("v")}},
			Aggs: []query.AggSpec{{Name: "cnt", Op: query.AggCountStar}},
		},
		OrderBy: []query.OrderBySpec{{Field: "v", Desc: false, NullsLast: true}},
	}
	pIdx := gbPlan
	pIdx.CollectionName = "sl_idx"
	cpIdx, err := query.Compile(idxCol, mgr, pIdx, sqlOpts)
	if err != nil {
		t.Fatalf("Compile idx gb: %v", err)
	}
	if cpIdx.Explain().Route == query.RouteCoveringIndex {
		t.Fatalf("schemaless unbounded GROUP BY must not use RouteCoveringIndex")
	}
	resIdx, err := cpIdx.Execute(ctx)
	if err != nil {
		t.Fatalf("Execute idx gb: %v", err)
	}
	pScan := gbPlan
	pScan.CollectionName = "sl_scan"
	cpScan, err := query.Compile(scanCol, mgr, pScan, sqlOpts)
	if err != nil {
		t.Fatalf("Compile scan gb: %v", err)
	}
	resScan, err := cpScan.Execute(ctx)
	if err != nil {
		t.Fatalf("Execute scan gb: %v", err)
	}
	assertRowsEqual(t, "schemaless_groupby", resIdx.Rows, resScan.Rows)

	// 2. Equality COUNT(*) on schemaless IndexValueInt64 must decline RouteCoveringIndex
	// so Extended JSON wrapper objects ({"$numberLong":"1"}) match full-scan semantics (count=2, not 3).
	eqPlan := query.QueryPlan{
		CollectionName: "sl_idx",
		Filter:         query.Eq(query.Field("v"), query.Lit(query.Int64Value(1))),
		GroupBy: &query.GroupBySpec{
			Aggs: []query.AggSpec{{Name: "cnt", Op: query.AggCountStar}},
		},
	}
	cpEq, err := query.Compile(idxCol, mgr, eqPlan, sqlOpts)
	if err != nil {
		t.Fatalf("Compile eq: %v", err)
	}
	if cpEq.Explain().Route == query.RouteCoveringIndex {
		t.Fatalf("schemaless IndexValueInt64 must not use RouteCoveringIndex (Extended JSON wrapper parity)")
	}
	resEq, err := cpEq.Execute(ctx)
	if err != nil {
		t.Fatalf("Execute eq: %v", err)
	}
	eqScan := eqPlan
	eqScan.CollectionName = "sl_scan"
	cpEqScan, err := query.Compile(scanCol, mgr, eqScan, sqlOpts)
	if err != nil {
		t.Fatalf("Compile eq scan: %v", err)
	}
	resEqScan, err := cpEqScan.Execute(ctx)
	if err != nil {
		t.Fatalf("Execute eq scan: %v", err)
	}
	assertRowsEqual(t, "schemaless_eq_extended_json", resEq.Rows, resEqScan.Rows)
	if len(resEq.Rows) != 1 || resEq.Rows[0].Values[0].I64 != 2 {
		t.Fatalf("expected count=2 (excluding $numberLong wrapper), got %v", resEq.Rows)
	}

	// 3. Contradictory _id range with Lookup + keyless COUNT(*) must emit 1 row with cnt=0 (matching full scan).
	emptyLookupPlan := query.QueryPlan{
		CollectionName: "sl_scan",
		Filter: query.And(
			query.Gte(query.Field("_id"), query.Lit(query.StringValue("z"))),
			query.Lt(query.Field("_id"), query.Lit(query.StringValue("a"))),
		),
		Lookup: &query.LookupSpec{
			ForeignCollection: "sl_idx",
			LocalField:        "v",
			ForeignField:      "v",
			As:                "joined",
		},
		GroupBy: &query.GroupBySpec{
			Aggs: []query.AggSpec{{Name: "cnt", Op: query.AggCountStar}},
		},
	}
	cpEmptyLookup, err := query.Compile(scanCol, mgr, emptyLookupPlan, sqlOpts)
	if err != nil {
		t.Fatalf("Compile empty lookup: %v", err)
	}
	if cpEmptyLookup.Explain().Route != query.RoutePrimaryKeyRange {
		t.Fatalf("expected RoutePrimaryKeyRange, got %s", cpEmptyLookup.Explain().Route)
	}
	resEmptyLookup, err := cpEmptyLookup.Execute(ctx)
	if err != nil {
		t.Fatalf("Execute empty lookup: %v", err)
	}
	if len(resEmptyLookup.Rows) != 1 || resEmptyLookup.Rows[0].Values[0].I64 != 0 {
		t.Fatalf("expected 1 row with cnt=0 for empty PK range + Lookup, got %v", resEmptyLookup.Rows)
	}
}

func BenchmarkEngineRow100k_PKRangeAndTypedCovering(b *testing.B) {
	mgr, cleanup := openTestManager(b)
	defer cleanup()

	schema := &collections.RowSchema{
		Columns: []collections.RowColumnDef{
			{Name: "id", Type: collections.RowColInt64, PrimaryKey: true},
			{Name: "bucket", Type: collections.RowColInt64, Nullable: false},
			{Name: "payload", Type: collections.RowColBytes, Nullable: false},
		},
	}
	opts, err := collections.NewRowCollectionOptionsWithSchema(collections.DocumentFormatTemplateV1, schema)
	if err != nil {
		b.Fatalf("NewRowCollectionOptionsWithSchema: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "bench_idx",
		Options: opts,
		Indexes: []collections.IndexDefinition{
			{Name: "idx_bucket", Field: "bucket", ValueType: collections.IndexValueInt64},
		},
	}); err != nil {
		b.Fatalf("CreateCollection bench_idx: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "bench_scan",
		Options: opts,
	}); err != nil {
		b.Fatalf("CreateCollection bench_scan: %v", err)
	}
	idxCol, err := mgr.OpenCollection("bench_idx")
	if err != nil {
		b.Fatalf("OpenCollection bench_idx: %v", err)
	}
	scanCol, err := mgr.OpenCollection("bench_scan")
	if err != nil {
		b.Fatalf("OpenCollection bench_scan: %v", err)
	}

	const totalRows = 100_000
	const batchSize = 2000
	payload := bytes.Repeat([]byte("p"), 4096)
	ids := make([][]byte, batchSize)
	rows := make([][]collections.RowValue, batchSize)
	for base := 0; base < totalRows; base += batchSize {
		for j := 0; j < batchSize; j++ {
			id := base + j
			ids[j] = []byte(fmt.Sprintf("%016x", uint64(id)^0x8000000000000000))
			rows[j] = []collections.RowValue{
				{Int64: int64(id)},
				{Int64: int64(id % 64)},
				{Bytes: payload},
			}
		}
		if _, err := idxCol.InsertRowBatch(ids, rows); err != nil {
			b.Fatalf("InsertRowBatch idx: %v", err)
		}
		if _, err := scanCol.InsertRowBatch(ids, rows); err != nil {
			b.Fatalf("InsertRowBatch scan: %v", err)
		}
	}
	if err := idxCol.Flush(); err != nil {
		b.Fatalf("Flush idx: %v", err)
	}
	if err := scanCol.Flush(); err != nil {
		b.Fatalf("Flush scan: %v", err)
	}

	ctx := context.Background()
	sqlOpts := query.QueryOptions{NullSemantics: query.NullSemanticsSQL, Workers: 1}
	loKey := fmt.Sprintf("%016x", uint64(50000)^0x8000000000000000)
	hiKey := fmt.Sprintf("%016x", uint64(50200)^0x8000000000000000)

	b.Run("PKRange_200of100k", func(b *testing.B) {
		plan := query.QueryPlan{
			CollectionName: "bench_idx",
			Filter: query.And(
				query.Gte(query.Field("_id"), query.Lit(query.StringValue(loKey))),
				query.Lt(query.Field("_id"), query.Lit(query.StringValue(hiKey))),
			),
			PostProject: []query.NamedExpr{
				{Name: "id", Expr: query.Field("id")},
				{Name: "bucket", Expr: query.Field("bucket")},
			},
		}
		cp, err := query.Compile(idxCol, mgr, plan, sqlOpts)
		if err != nil {
			b.Fatalf("Compile: %v", err)
		}
		if cp.Explain().Route != query.RoutePrimaryKeyRange {
			b.Fatalf("expected RoutePrimaryKeyRange, got %s", cp.Explain().Route)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res, err := cp.Execute(ctx)
			if err != nil {
				b.Fatalf("Execute: %v", err)
			}
			if len(res.Rows) != 200 {
				b.Fatalf("got %d rows, want 200", len(res.Rows))
			}
		}
	})

	b.Run("FullScan_PKRange_200of100k", func(b *testing.B) {
		plan := query.QueryPlan{
			CollectionName: "bench_scan",
			Filter: query.Or(
				query.And(
					query.Gte(query.Field("_id"), query.Lit(query.StringValue(loKey))),
					query.Lt(query.Field("_id"), query.Lit(query.StringValue(hiKey))),
				),
				query.Lit(query.BoolValue(false)),
			),
			PostProject: []query.NamedExpr{
				{Name: "id", Expr: query.Field("id")},
				{Name: "bucket", Expr: query.Field("bucket")},
			},
		}
		cp, err := query.Compile(scanCol, mgr, plan, sqlOpts)
		if err != nil {
			b.Fatalf("Compile: %v", err)
		}
		if cp.Explain().Route == query.RoutePrimaryKeyRange {
			b.Fatalf("expected fallback scan route, got %s", cp.Explain().Route)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res, err := cp.Execute(ctx)
			if err != nil {
				b.Fatalf("Execute: %v", err)
			}
			if len(res.Rows) != 200 {
				b.Fatalf("got %d rows, want 200", len(res.Rows))
			}
		}
	})

	b.Run("TypedCovering_GroupBy_100k", func(b *testing.B) {
		plan := query.QueryPlan{
			CollectionName: "bench_idx",
			GroupBy: &query.GroupBySpec{
				Keys: []query.NamedExpr{{Name: "bucket", Expr: query.Field("bucket")}},
				Aggs: []query.AggSpec{{Name: "cnt", Op: query.AggCountStar}},
			},
		}
		cp, err := query.Compile(idxCol, mgr, plan, sqlOpts)
		if err != nil {
			b.Fatalf("Compile: %v", err)
		}
		if cp.Explain().Route != query.RouteCoveringIndex {
			b.Fatalf("expected RouteCoveringIndex, got %s", cp.Explain().Route)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res, err := cp.Execute(ctx)
			if err != nil {
				b.Fatalf("Execute: %v", err)
			}
			if len(res.Rows) != 64 || res.Stats.PrimaryDocsRead != 0 {
				b.Fatalf("got rows=%d read=%d, want 64/0", len(res.Rows), res.Stats.PrimaryDocsRead)
			}
		}
	})

	b.Run("FullScan_GroupBy_100k", func(b *testing.B) {
		plan := query.QueryPlan{
			CollectionName: "bench_scan",
			GroupBy: &query.GroupBySpec{
				Keys: []query.NamedExpr{{Name: "bucket", Expr: query.Field("bucket")}},
				Aggs: []query.AggSpec{{Name: "cnt", Op: query.AggCountStar}},
			},
		}
		cp, err := query.Compile(scanCol, mgr, plan, sqlOpts)
		if err != nil {
			b.Fatalf("Compile: %v", err)
		}
		if cp.Explain().Route == query.RouteCoveringIndex {
			b.Fatalf("expected non-covering scan route, got %s", cp.Explain().Route)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res, err := cp.Execute(ctx)
			if err != nil {
				b.Fatalf("Execute: %v", err)
			}
			if len(res.Rows) != 64 {
				b.Fatalf("got rows=%d, want 64", len(res.Rows))
			}
		}
	})
}
