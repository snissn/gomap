package query_test

import (
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/query"
)

func openCommandWALTestManager(t testing.TB) (*collections.CollectionManager, func()) {
	t.Helper()
	dir := t.TempDir()
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{
		RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
	}); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	d, err := backenddb.Open(backenddb.Options{
		Dir:        dir,
		Durability: backenddb.DurabilityDurable,
	})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	return mgr, func() {
		_ = mgr.Close()
		_ = d.Close()
	}
}

func TestExplainPlanEngineVisibilityAllEngines(t *testing.T) {
	mgr, cleanup := openCommandWALTestManager(t)
	defer cleanup()

	docOpts, err := collections.NewDocumentCollectionOptions(collections.DocumentFormatTemplateV1)
	if err != nil {
		t.Fatalf("NewDocumentCollectionOptions: %v", err)
	}
	rowSchema := &collections.RowSchema{
		Columns: []collections.RowColumnDef{
			{Name: "id", Type: collections.RowColInt64, PrimaryKey: true},
			{Name: "dept", Type: collections.RowColString},
		},
	}
	rowOpts, err := collections.NewRowCollectionOptionsWithSchema(collections.DocumentFormatTemplateV1, rowSchema)
	if err != nil {
		t.Fatalf("NewRowCollectionOptionsWithSchema: %v", err)
	}
	colCols := []collections.ColumnStoreColumn{
		{Name: "dept", Path: "dept", ValueType: collections.ColumnStoreValueString, Dictionary: true},
		{Name: "salary", Path: "salary", ValueType: collections.ColumnStoreValueInt64},
	}
	colOpts, err := collections.NewColumnCollectionOptions(collections.EnginePresetConfig{
		Columns: colCols,
	})
	if err != nil {
		t.Fatalf("NewColumnCollectionOptions: %v", err)
	}
	hybOpts, err := collections.NewHybridCollectionOptions(collections.EnginePresetConfig{
		Columns: colCols,
	})
	if err != nil {
		t.Fatalf("NewHybridCollectionOptions: %v", err)
	}
	vecOpts, err := collections.NewVectorCollectionOptions(collections.EnginePresetConfig{})
	if err != nil {
		t.Fatalf("NewVectorCollectionOptions: %v", err)
	}

	cases := []struct {
		name       string
		meta       collections.CollectionMeta
		plan       query.QueryPlan
		wantEngine collections.CollectionEngine
		wantRoute  query.RouteKind
	}{
		{
			name: "document",
			meta: collections.CollectionMeta{Name: "t_doc", Options: docOpts},
			plan: query.QueryPlan{
				CollectionName: "t_doc",
				PostProject:    []query.NamedExpr{{Name: "a", Expr: query.Field("a")}},
			},
			wantEngine: collections.EngineDocument,
			wantRoute:  query.RouteParallelProjectedScan,
		},
		{
			name: "row",
			meta: collections.CollectionMeta{Name: "t_row", Options: rowOpts},
			plan: query.QueryPlan{
				CollectionName: "t_row",
				PostProject:    []query.NamedExpr{{Name: "id", Expr: query.Field("id")}},
			},
			wantEngine: collections.EngineRow,
			wantRoute:  query.RouteParallelProjectedScan,
		},
		{
			name: "column",
			meta: collections.CollectionMeta{Name: "t_col", Options: colOpts},
			plan: query.QueryPlan{
				CollectionName: "t_col",
				GroupBy: &query.GroupBySpec{
					Keys: []query.NamedExpr{{Name: "dept", Expr: query.Field("dept")}},
					Aggs: []query.AggSpec{{Name: "cnt", Op: query.AggCountStar}},
				},
			},
			wantEngine: collections.EngineColumn,
			wantRoute:  query.RouteColumnSidecar,
		},
		{
			name: "hybrid",
			meta: collections.CollectionMeta{Name: "t_hyb", Options: hybOpts},
			plan: query.QueryPlan{
				CollectionName: "t_hyb",
				GroupBy: &query.GroupBySpec{
					Keys: []query.NamedExpr{{Name: "dept", Expr: query.Field("dept")}},
					Aggs: []query.AggSpec{{Name: "cnt", Op: query.AggCountStar}},
				},
			},
			wantEngine: collections.EngineHybrid,
			wantRoute:  query.RouteColumnSidecar,
		},
		{
			name: "vector",
			meta: collections.CollectionMeta{
				Name:    "t_vec",
				Options: vecOpts,
				VectorIndexes: []collections.VectorIndexDefinition{
					{Name: "vec_emb", Field: "emb", Dimensions: 4, Metric: collections.VectorMetricCosine},
				},
			},
			plan: query.QueryPlan{
				CollectionName: "t_vec",
				VectorSearch:   &query.VectorSearchSpec{IndexName: "vec_emb", Query: []float32{1, 0, 0, 0}, TopK: 5},
				PostProject:    []query.NamedExpr{{Name: "_id", Expr: query.Field("_id")}},
			},
			wantEngine: collections.EngineVector,
			wantRoute:  query.RouteVectorFilteredANN,
		},
		{
			name: "legacy_inferred_document",
			meta: collections.CollectionMeta{Name: "t_legacy"},
			plan: query.QueryPlan{
				CollectionName: "t_legacy",
				PostProject:    []query.NamedExpr{{Name: "x", Expr: query.Field("x")}},
			},
			wantEngine: collections.EngineDocument,
			wantRoute:  query.RouteParallelProjectedScan,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := mgr.CreateCollection(&tc.meta); err != nil {
				t.Fatalf("CreateCollection(%s): %v", tc.meta.Name, err)
			}
			col, err := mgr.OpenCollection(tc.meta.Name)
			if err != nil {
				t.Fatalf("OpenCollection(%s): %v", tc.meta.Name, err)
			}
			cp, err := query.Compile(col, mgr, tc.plan, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
			if err != nil {
				t.Fatalf("Compile(%s): %v", tc.meta.Name, err)
			}
			exp := cp.Explain()
			if exp.Engine != tc.wantEngine {
				t.Fatalf("Explain().Engine = %q, want %q", exp.Engine, tc.wantEngine)
			}
			if exp.Route != tc.wantRoute {
				t.Fatalf("Explain().Route = %q, want %q", exp.Route, tc.wantRoute)
			}
		})
	}
}
