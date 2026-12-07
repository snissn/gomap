package query

import (
	"context"
	"fmt"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
)

func TestHybridCoveringIndexUnfilteredCountStarUsesFastCountStar(t *testing.T) {
	opts := treedb.OptionsFor(treedb.ProfileDurable, t.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	db, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer cleanupDB()

	mgr := collections.NewCollectionManager(db)
	presetCfg := collections.EnginePresetConfig{
		DocumentFormat: collections.DocumentFormatTemplateV1,
		RowSchema: &collections.RowSchema{
			Columns: []collections.RowColumnDef{
				{Name: "id", Type: collections.RowColInt64, PrimaryKey: true},
				{Name: "cat", Type: collections.RowColString, Nullable: false},
				{Name: "val", Type: collections.RowColInt64, Nullable: false},
			},
		},
		Columns: []collections.ColumnStoreColumn{
			{Name: "cat", Path: "cat", Owner: collections.TypedStorageOwnerColumnPart, ValueType: collections.ColumnStoreValueString},
			{Name: "val", Path: "val", Owner: collections.TypedStorageOwnerColumnPart, ValueType: collections.ColumnStoreValueInt64},
		},
	}
	collOpts, err := collections.CollectionOptionsForEngine(collections.EngineHybrid, presetCfg)
	if err != nil {
		t.Fatalf("CollectionOptionsForEngine: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "hyb_cnt",
		Options: collOpts,
		Indexes: []collections.IndexDefinition{
			{Name: "idx_val", Field: "val", ValueType: collections.IndexValueInt64},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("hyb_cnt")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	const initialRows = 500
	ids := make([][]byte, initialRows)
	rows := make([][]collections.RowValue, initialRows)
	for i := 0; i < initialRows; i++ {
		ids[i] = []byte(fmt.Sprintf("%08d", i+1))
		rows[i] = []collections.RowValue{
			collections.RowInt64(int64(i + 1)),
			collections.RowString(fmt.Sprintf("c%d", i%10)),
			collections.RowInt64(int64(i)),
		}
	}
	if _, err := col.InsertRowBatch(ids, rows); err != nil {
		t.Fatalf("InsertRowBatch: %v", err)
	}

	plan := QueryPlan{
		GroupBy: &GroupBySpec{
			Aggs: []AggSpec{{Name: "cnt", Op: AggCountStar}},
		},
	}
	cp, err := Compile(col, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL})
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	if got := cp.Explain().Route; got != RouteCoveringIndex {
		t.Fatalf("route=%s want %s", got, RouteCoveringIndex)
	}

	ctx := context.Background()
	res, err := cp.Execute(ctx)
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if len(res.Rows) != 1 || res.Rows[0].Values[0].I64 != initialRows {
		t.Fatalf("count=%v want %d", res.Rows, initialRows)
	}
	if res.Stats.PrimaryDocsRead != 0 || res.Stats.IndexCandidates != 0 {
		t.Fatalf("expected O(1) zero-scan COUNT(*): PrimaryDocsRead=%d IndexCandidates=%d", res.Stats.PrimaryDocsRead, res.Stats.IndexCandidates)
	}

	// Mutate (+25 inserts with val=1, -10 deletes ids[0..9] which removes i=1 with val=1) and verify exact O(1) parity.
	moreIDs := make([][]byte, 25)
	moreRows := make([][]collections.RowValue, 25)
	for i := 0; i < 25; i++ {
		id := initialRows + i + 1
		moreIDs[i] = []byte(fmt.Sprintf("%08d", id))
		moreRows[i] = []collections.RowValue{
			collections.RowInt64(int64(id)),
			collections.RowString("c0"),
			collections.RowInt64(1),
		}
	}
	if _, err := col.InsertRowBatch(moreIDs, moreRows); err != nil {
		t.Fatalf("InsertRowBatch more: %v", err)
	}
	for i := 0; i < 10; i++ {
		if err := col.Delete(ids[i]); err != nil {
			t.Fatalf("Delete: %v", err)
		}
	}

	res2, err := cp.Execute(ctx)
	if err != nil {
		t.Fatalf("Execute after mutation: %v", err)
	}
	wantAfter := int64(initialRows + 25 - 10)
	if len(res2.Rows) != 1 || res2.Rows[0].Values[0].I64 != wantAfter {
		t.Fatalf("count after mutation=%v want %d", res2.Rows, wantAfter)
	}
	if res2.Stats.IndexCandidates != 0 {
		t.Fatalf("expected IndexCandidates==0 after mutation, got %d", res2.Stats.IndexCandidates)
	}

	// Filtered COUNT(*) still uses covering index and returns exact filtered count (25 after ids[1] was deleted).
	fltPlan := QueryPlan{
		Filter: Eq(Field("val"), Lit(Int64Value(1))),
		GroupBy: &GroupBySpec{
			Aggs: []AggSpec{{Name: "cnt", Op: AggCountStar}},
		},
	}
	fltCP, err := Compile(col, mgr, fltPlan, QueryOptions{NullSemantics: NullSemanticsSQL})
	if err != nil {
		t.Fatalf("Compile filtered: %v", err)
	}
	fltRes, err := fltCP.Execute(ctx)
	if err != nil {
		t.Fatalf("Execute filtered: %v", err)
	}
	if len(fltRes.Rows) != 1 || fltRes.Rows[0].Values[0].I64 != 25 {
		t.Fatalf("filtered count=%v want 25", fltRes.Rows)
	}
}
