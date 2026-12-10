package query_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/query"
)

func TestColumnarOptimizations_MaxScanMetaAggGlobalDistinctParallelMergeAndOmitRowID(t *testing.T) {
	ctx := context.Background()
	optsDB := treedb.Options{Dir: t.TempDir()}
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(optsDB)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() {
		_ = d.Close()
		cleanup()
	}()
	mgr := collections.NewCollectionManager(d)

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "rows"}); err != nil {
		t.Fatalf("CreateCollection rows: %v", err)
	}
	rowCol, err := mgr.OpenCollection("rows")
	if err != nil {
		t.Fatalf("OpenCollection rows: %v", err)
	}

	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "user_id", "path": "user_id", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "nullable_uid", "path": "nullable_uid", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "bucket", "path": "bucket", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "kind", "path": "kind", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "amount", "path": "amount", "value_type": "int64", "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		t.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "cols", Options: colOpts}); err != nil {
		t.Fatalf("CreateCollection cols: %v", err)
	}
	colCol, err := mgr.OpenCollection("cols")
	if err != nil {
		t.Fatalf("OpenCollection cols: %v", err)
	}

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "empty_cols", Options: colOpts}); err != nil {
		t.Fatalf("CreateCollection empty_cols: %v", err)
	}
	emptyCol, err := mgr.OpenCollection("empty_cols")
	if err != nil {
		t.Fatalf("OpenCollection empty_cols: %v", err)
	}

	// Insert across 6 parts so parallel workers (Workers=4) build multiple
	// non-empty worker tables and exercise the binary-tree merge + releaseMemory.
	kinds := []string{"click", "view", "search", "buy", "share"}
	const parts = 6
	const rowsPerPart = 400
	for p := 0; p < parts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			idx := p*rowsPerPart + i
			uid := int64((idx*37)%311 + 1)
			bucket := int64(idx % 64)
			kind := kinds[idx%len(kinds)]
			amt := int64((idx % 50) + 1)
			ids[i] = []byte(fmt.Sprintf("r-%06d", idx))
			if idx%9 == 0 {
				docs[i] = []byte(fmt.Sprintf(`{"user_id":%d,"nullable_uid":null,"bucket":%d,"kind":%q,"amount":%d}`, uid, bucket, kind, amt))
			} else {
				docs[i] = []byte(fmt.Sprintf(`{"user_id":%d,"nullable_uid":%d,"bucket":%d,"kind":%q,"amount":%d}`, uid, uid%113, bucket, kind, amt))
			}
		}
		if _, err := rowCol.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch row part %d: %v", p, err)
		}
		if _, err := colCol.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch col part %d: %v", p, err)
		}
	}

	// 1. Metadata-direct global aggregates with large vs small MaxScanDocs.
	t.Run("MetadataAggsWithMaxScanDocs", func(t *testing.T) {
		plan := query.QueryPlan{
			GroupBy: &query.GroupBySpec{
				Aggs: []query.AggSpec{
					{Name: "cnt_star", Op: query.AggCountStar},
					{Name: "sum_amt", Op: query.AggSum, Expr: query.Field("amount")},
					{Name: "min_amt", Op: query.AggMin, Expr: query.Field("amount")},
					{Name: "max_amt", Op: query.AggMax, Expr: query.Field("amount")},
				},
			},
		}
		wantCP, err := query.Compile(rowCol, mgr, plan, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
		if err != nil {
			t.Fatalf("compile row: %v", err)
		}
		wantRes, err := wantCP.Execute(ctx)
		if err != nil {
			t.Fatalf("exec row: %v", err)
		}

		largeCP, err := query.Compile(colCol, mgr, plan, query.QueryOptions{
			NullSemantics: query.NullSemanticsSQL,
			MaxScanDocs:   1 << 40,
			Workers:       4,
		})
		if err != nil {
			t.Fatalf("compile large: %v", err)
		}
		gotRes, err := largeCP.Execute(ctx)
		if err != nil {
			t.Fatalf("exec large: %v", err)
		}
		if gotRes.Stats.PrimaryDocsRead != 0 || gotRes.Stats.RowsExamined != parts*rowsPerPart {
			t.Fatalf("unexpected stats: %+v", gotRes.Stats)
		}
		if !reflect.DeepEqual(gotRes.Rows, wantRes.Rows) {
			t.Fatalf("got=%+v want=%+v", gotRes.Rows, wantRes.Rows)
		}

		smallCP, err := query.Compile(colCol, mgr, plan, query.QueryOptions{
			NullSemantics: query.NullSemanticsSQL,
			MaxScanDocs:   5,
			Workers:       2,
		})
		if err != nil {
			t.Fatalf("compile small: %v", err)
		}
		if _, err := smallCP.Execute(ctx); !errors.Is(err, query.ErrScanLimitExceeded) {
			t.Fatalf("metadata agg with MaxScanDocs=5: err=%v want ErrScanLimitExceeded", err)
		}
	})

	// 2. 64-shard global COUNT(DISTINCT int64) fast path: non-null, nullable, empty, MaxScanDocs, MaxMemoryBytes.
	t.Run("GlobalInt64CountDistinctFastPath", func(t *testing.T) {
		for _, field := range []string{"user_id", "nullable_uid"} {
			plan := query.QueryPlan{
				GroupBy: &query.GroupBySpec{
					Aggs: []query.AggSpec{
						{Name: "uniq", Op: query.AggCountDistinct, Expr: query.Field(field)},
					},
				},
			}
			wantCP, err := query.Compile(rowCol, mgr, plan, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
			if err != nil {
				t.Fatalf("compile row %s: %v", field, err)
			}
			wantRes, err := wantCP.Execute(ctx)
			if err != nil {
				t.Fatalf("exec row %s: %v", field, err)
			}

			gotCP, err := query.Compile(colCol, mgr, plan, query.QueryOptions{
				NullSemantics: query.NullSemanticsSQL,
				MaxScanDocs:   1 << 40,
				Workers:       4,
			})
			if err != nil {
				t.Fatalf("compile col %s: %v", field, err)
			}
			gotRes, err := gotCP.Execute(ctx)
			if err != nil {
				t.Fatalf("exec col %s: %v", field, err)
			}
			if gotRes.Stats.PrimaryDocsRead != 0 {
				t.Fatalf("%s: PrimaryDocsRead=%d want 0", field, gotRes.Stats.PrimaryDocsRead)
			}
			if !reflect.DeepEqual(gotRes.Rows, wantRes.Rows) {
				t.Fatalf("%s mismatch: got=%+v want=%+v", field, gotRes.Rows, wantRes.Rows)
			}

			// Small MaxScanDocs must fail closed.
			smallScanCP, err := query.Compile(colCol, mgr, plan, query.QueryOptions{
				NullSemantics: query.NullSemanticsSQL,
				MaxScanDocs:   10,
				Workers:       4,
			})
			if err != nil {
				t.Fatalf("compile smallScan %s: %v", field, err)
			}
			if _, err := smallScanCP.Execute(ctx); !errors.Is(err, query.ErrScanLimitExceeded) {
				t.Fatalf("%s MaxScanDocs=10: err=%v want ErrScanLimitExceeded", field, err)
			}
		}

		// Tight MaxMemoryBytes must fail closed with ErrMemoryLimitExceeded.
		memPlan := query.QueryPlan{
			GroupBy: &query.GroupBySpec{
				Aggs: []query.AggSpec{
					{Name: "uniq", Op: query.AggCountDistinct, Expr: query.Field("user_id")},
				},
			},
		}
		smallMemCP, err := query.Compile(colCol, mgr, memPlan, query.QueryOptions{
			NullSemantics:  query.NullSemanticsSQL,
			MaxMemoryBytes: 128,
			Workers:        4,
		})
		if err != nil {
			t.Fatalf("compile smallMem: %v", err)
		}
		if _, err := smallMemCP.Execute(ctx); !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("global count distinct MaxMemoryBytes=128: err=%v want ErrMemoryLimitExceeded", err)
		}

		// Low-cardinality large batch with tight MaxMemoryBytes (< batch.Rows*8) must succeed
		// because staging buffers flush in bounded chunks rather than retaining every row.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "lowcard_cols", Options: colOpts}); err != nil {
			t.Fatalf("CreateCollection lowcard_cols: %v", err)
		}
		lcCol, err := mgr.OpenCollection("lowcard_cols")
		if err != nil {
			t.Fatalf("OpenCollection lowcard_cols: %v", err)
		}
		lcIDs := make([][]byte, 2000)
		lcDocs := make([][]byte, 2000)
		for i := range lcIDs {
			lcIDs[i] = []byte(fmt.Sprintf("lc-%04d", i))
			lcDocs[i] = []byte(`{"user_id":42,"nullable_uid":42,"bucket":0,"kind":"click","amount":1}`)
		}
		if _, err := lcCol.InsertBatch(lcIDs, lcDocs); err != nil {
			t.Fatalf("InsertBatch lowcard_cols: %v", err)
		}
		lcCP, err := query.Compile(lcCol, mgr, memPlan, query.QueryOptions{
			NullSemantics:  query.NullSemanticsSQL,
			MaxMemoryBytes: 4096, // < 2000*8 = 16000 bytes
			Workers:        4,
		})
		if err != nil {
			t.Fatalf("compile lowcard: %v", err)
		}
		lcRes, err := lcCP.Execute(ctx)
		if err != nil {
			t.Fatalf("exec lowcard with MaxMemoryBytes=4096: %v", err)
		}
		if len(lcRes.Rows) != 1 || lcRes.Rows[0].Values[0].I64 != 1 {
			t.Fatalf("lowcard count distinct got=%+v want 1", lcRes.Rows)
		}

		// Empty table returns 1 row with 0.
		emptyCP, err := query.Compile(emptyCol, mgr, memPlan, query.QueryOptions{
			NullSemantics: query.NullSemanticsSQL,
			Workers:       2,
		})
		if err != nil {
			t.Fatalf("compile empty: %v", err)
		}
		emptyRes, err := emptyCP.Execute(ctx)
		if err != nil {
			t.Fatalf("exec empty: %v", err)
		}
		if len(emptyRes.Rows) != 1 || emptyRes.Rows[0].Values[0].I64 != 0 {
			t.Fatalf("empty global count distinct got=%+v want single row 0", emptyRes.Rows)
		}
	})

	// 3. Parallel binary-tree arenaGroupTable merge + releaseMemory + MaxScanDocs.
	t.Run("ParallelTreeMergeAndMaxScanDocs", func(t *testing.T) {
		plan := query.QueryPlan{
			GroupBy: &query.GroupBySpec{
				Keys: []query.NamedExpr{
					{Name: "bucket", Expr: query.Field("bucket")},
					{Name: "kind", Expr: query.Field("kind")},
				},
				Aggs: []query.AggSpec{
					{Name: "cnt", Op: query.AggCountStar},
					{Name: "sum_amt", Op: query.AggSum, Expr: query.Field("amount")},
					{Name: "min_amt", Op: query.AggMin, Expr: query.Field("amount")},
					{Name: "max_amt", Op: query.AggMax, Expr: query.Field("amount")},
				},
			},
			OrderBy: []query.OrderBySpec{{Field: "bucket"}, {Field: "kind"}},
		}
		wantCP, err := query.Compile(colCol, mgr, plan, query.QueryOptions{
			NullSemantics: query.NullSemanticsSQL,
			Workers:       1,
		})
		if err != nil {
			t.Fatalf("compile single-worker: %v", err)
		}
		wantRes, err := wantCP.Execute(ctx)
		if err != nil {
			t.Fatalf("exec single-worker: %v", err)
		}

		parCP, err := query.Compile(colCol, mgr, plan, query.QueryOptions{
			NullSemantics: query.NullSemanticsSQL,
			Workers:       4,
			MaxScanDocs:   1 << 40,
		})
		if err != nil {
			t.Fatalf("compile parallel: %v", err)
		}
		gotRes, err := parCP.Execute(ctx)
		if err != nil {
			t.Fatalf("exec parallel: %v", err)
		}
		if !reflect.DeepEqual(gotRes.Rows, wantRes.Rows) {
			t.Fatalf("parallel tree merge mismatch: got len=%d want len=%d", len(gotRes.Rows), len(wantRes.Rows))
		}
		if gotRes.Stats.MemoryBytesUsed <= 0 {
			t.Fatalf("expected positive MemoryBytesUsed for retained merged table, got %d", gotRes.Stats.MemoryBytesUsed)
		}

		smallCP, err := query.Compile(colCol, mgr, plan, query.QueryOptions{
			NullSemantics: query.NullSemanticsSQL,
			Workers:       4,
			MaxScanDocs:   10,
		})
		if err != nil {
			t.Fatalf("compile small: %v", err)
		}
		if _, err := smallCP.Execute(ctx); !errors.Is(err, query.ErrScanLimitExceeded) {
			t.Fatalf("group by MaxScanDocs=10: err=%v want ErrScanLimitExceeded", err)
		}

		// Scan budget must be enforced BEFORE evaluating expressions on over-budget batches:
		// with MaxScanDocs=1 and 2 rows where row 2 has divisor=0, must return ErrScanLimitExceeded,
		// not division by zero.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "divzero_cols", Options: colOpts}); err != nil {
			t.Fatalf("CreateCollection divzero_cols: %v", err)
		}
		dzCol, err := mgr.OpenCollection("divzero_cols")
		if err != nil {
			t.Fatalf("OpenCollection divzero_cols: %v", err)
		}
		if _, err := dzCol.InsertBatch(
			[][]byte{[]byte("dz-0"), []byte("dz-1")},
			[][]byte{
				[]byte(`{"user_id":1,"nullable_uid":1,"bucket":1,"kind":"click","amount":1}`),
				[]byte(`{"user_id":2,"nullable_uid":2,"bucket":1,"kind":"click","amount":0}`),
			},
		); err != nil {
			t.Fatalf("InsertBatch divzero_cols: %v", err)
		}
		dzPlan := query.QueryPlan{
			GroupBy: &query.GroupBySpec{
				Keys: []query.NamedExpr{{Name: "bucket", Expr: query.Field("bucket")}},
				Aggs: []query.AggSpec{
					{
						Name: "s",
						Op:   query.AggSum,
						Expr: &query.Expr{
							Kind:  query.ExprBinary,
							BinOp: query.OpMod,
							Left:  query.Lit(query.Int64Value(10)),
							Right: query.Field("amount"),
						},
					},
				},
			},
		}
		dzCP, err := query.Compile(dzCol, mgr, dzPlan, query.QueryOptions{
			NullSemantics: query.NullSemanticsMongo,
			Workers:       1,
			MaxScanDocs:   1,
		})
		if err != nil {
			t.Fatalf("compile divzero: %v", err)
		}
		if _, err := dzCP.Execute(ctx); !errors.Is(err, query.ErrScanLimitExceeded) {
			t.Fatalf("over-budget batch with row-2 mod-by-zero: err=%v want ErrScanLimitExceeded", err)
		}

		// Multi-worker merge with disjoint COUNT(DISTINCT) values on a shared multi-field group key
		// must commit destination memory growth before releasing source accounting.
		distMergePlan := query.QueryPlan{
			GroupBy: &query.GroupBySpec{
				Keys: []query.NamedExpr{
					{Name: "bucket", Expr: query.Field("bucket")},
					{Name: "kind", Expr: query.Field("kind")},
				},
				Aggs: []query.AggSpec{
					{Name: "uniq_u", Op: query.AggCountDistinct, Expr: query.Field("user_id")},
				},
			},
			OrderBy: []query.OrderBySpec{{Field: "bucket"}, {Field: "kind"}},
		}
		dmSingleCP, err := query.Compile(colCol, mgr, distMergePlan, query.QueryOptions{
			NullSemantics: query.NullSemanticsSQL,
			Workers:       1,
		})
		if err != nil {
			t.Fatalf("compile distMerge single: %v", err)
		}
		dmSingleRes, err := dmSingleCP.Execute(ctx)
		if err != nil {
			t.Fatalf("exec distMerge single: %v", err)
		}
		dmParCP, err := query.Compile(colCol, mgr, distMergePlan, query.QueryOptions{
			NullSemantics: query.NullSemanticsSQL,
			Workers:       4,
		})
		if err != nil {
			t.Fatalf("compile distMerge parallel: %v", err)
		}
		dmParRes, err := dmParCP.Execute(ctx)
		if err != nil {
			t.Fatalf("exec distMerge parallel: %v", err)
		}
		if !reflect.DeepEqual(dmParRes.Rows, dmSingleRes.Rows) {
			t.Fatalf("parallel COUNT(DISTINCT) tree merge mismatch: got len=%d want len=%d", len(dmParRes.Rows), len(dmSingleRes.Rows))
		}
		if dmParRes.Stats.MemoryBytesUsed < dmSingleRes.Stats.MemoryBytesUsed/2 {
			t.Fatalf("expected post-merge committed MemoryBytesUsed >= half single-worker (%d), got %d",
				dmSingleRes.Stats.MemoryBytesUsed, dmParRes.Stats.MemoryBytesUsed)
		}
	})

	// 4. PairHashCountDistinct with large vs small MaxScanDocs.
	t.Run("PairHashCountDistinctWithMaxScanDocs", func(t *testing.T) {
		plan := query.QueryPlan{
			GroupBy: &query.GroupBySpec{
				Keys: []query.NamedExpr{{Name: "bucket", Expr: query.Field("bucket")}},
				Aggs: []query.AggSpec{
					{Name: "cnt", Op: query.AggCountStar},
					{Name: "uniq_u", Op: query.AggCountDistinct, Expr: query.Field("user_id")},
				},
			},
			OrderBy: []query.OrderBySpec{{Field: "bucket"}},
		}
		wantCP, err := query.Compile(rowCol, mgr, plan, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
		if err != nil {
			t.Fatalf("compile row: %v", err)
		}
		wantRes, err := wantCP.Execute(ctx)
		if err != nil {
			t.Fatalf("exec row: %v", err)
		}

		gotCP, err := query.Compile(colCol, mgr, plan, query.QueryOptions{
			NullSemantics: query.NullSemanticsSQL,
			Workers:       4,
			MaxScanDocs:   1 << 40,
		})
		if err != nil {
			t.Fatalf("compile col: %v", err)
		}
		gotRes, err := gotCP.Execute(ctx)
		if err != nil {
			t.Fatalf("exec col: %v", err)
		}
		if !reflect.DeepEqual(gotRes.Rows, wantRes.Rows) {
			t.Fatalf("pair hash count distinct mismatch: got len=%d want len=%d", len(gotRes.Rows), len(wantRes.Rows))
		}

		smallCP, err := query.Compile(colCol, mgr, plan, query.QueryOptions{
			NullSemantics: query.NullSemanticsSQL,
			Workers:       4,
			MaxScanDocs:   10,
		})
		if err != nil {
			t.Fatalf("compile small: %v", err)
		}
		if _, err := smallCP.Execute(ctx); !errors.Is(err, query.ErrScanLimitExceeded) {
			t.Fatalf("pair hash count distinct MaxScanDocs=10: err=%v want ErrScanLimitExceeded", err)
		}
	})

	// 5. execColumnarRows OmitRowID + fast filter MaxScanDocs enforcement.
	t.Run("ExecColumnarRowsOmitRowIDAndFastFilterMaxScanDocs", func(t *testing.T) {
		plan := query.QueryPlan{
			Filter: &query.Expr{
				Kind:  query.ExprBinary,
				BinOp: query.OpEq,
				Left:  query.Field("kind"),
				Right: query.Lit(query.StringValue("click")),
			},
			PostProject: []query.NamedExpr{
				{Name: "user_id", Expr: query.Field("user_id")},
				{Name: "amount", Expr: query.Field("amount")},
			},
			OrderBy: []query.OrderBySpec{{Field: "amount", Desc: true}},
			Limit:   10,
		}
		// OmitRowID: true with SkipOrderByDocIDTieBreak: false must preserve
		// identical row values (including doc-ID tie-breaking) while omitting Row.ID.
		omitPreserveTieCP, err := query.Compile(colCol, mgr, plan, query.QueryOptions{
			NullSemantics: query.NullSemanticsSQL,
			OmitRowID:     true,
			MaxScanDocs:   1 << 40,
			Workers:       4,
		})
		if err != nil {
			t.Fatalf("compile omitPreserveTie: %v", err)
		}
		omitPreserveTieRes, err := omitPreserveTieCP.Execute(ctx)
		if err != nil {
			t.Fatalf("exec omitPreserveTie: %v", err)
		}
		if len(omitPreserveTieRes.Rows) != 10 {
			t.Fatalf("omitPreserveTie rows=%d want 10", len(omitPreserveTieRes.Rows))
		}
		for i, r := range omitPreserveTieRes.Rows {
			if len(r.ID) != 0 {
				t.Fatalf("row %d: expected empty Row.ID with OmitRowID=true, got %q", i, r.ID)
			}
		}

		// OmitRowID: true + SkipOrderByDocIDTieBreak: true (SQL path) omits Row.ID and skips doc-ID decode.
		omitCP, err := query.Compile(colCol, mgr, plan, query.QueryOptions{
			NullSemantics:            query.NullSemanticsSQL,
			OmitRowID:                true,
			SkipOrderByDocIDTieBreak: true,
			MaxScanDocs:              1 << 40,
			Workers:                  4,
		})
		if err != nil {
			t.Fatalf("compile omit: %v", err)
		}
		omitRes, err := omitCP.Execute(ctx)
		if err != nil {
			t.Fatalf("exec omit: %v", err)
		}
		if len(omitRes.Rows) != 10 {
			t.Fatalf("omit rows=%d want 10", len(omitRes.Rows))
		}
		for i, r := range omitRes.Rows {
			if len(r.ID) != 0 {
				t.Fatalf("row %d: expected empty Row.ID with OmitRowID=true, got %q", i, r.ID)
			}
		}

		// OmitRowID: false populates Row.ID and matches omitPreserveTieRes values exactly.
		keepCP, err := query.Compile(colCol, mgr, plan, query.QueryOptions{
			NullSemantics: query.NullSemanticsSQL,
			OmitRowID:     false,
			MaxScanDocs:   1 << 40,
			Workers:       4,
		})
		if err != nil {
			t.Fatalf("compile keep: %v", err)
		}
		keepRes, err := keepCP.Execute(ctx)
		if err != nil {
			t.Fatalf("exec keep: %v", err)
		}
		if len(keepRes.Rows) != 10 {
			t.Fatalf("keep rows=%d want 10", len(keepRes.Rows))
		}
		for i, r := range keepRes.Rows {
			if len(r.ID) == 0 {
				t.Fatalf("row %d: expected non-empty Row.ID with OmitRowID=false", i)
			}
			if !reflect.DeepEqual(omitPreserveTieRes.Rows[i].Values, r.Values) {
				t.Fatalf("row %d tie-break mismatch with OmitRowID=true: got=%+v want=%+v",
					i, omitPreserveTieRes.Rows[i].Values, r.Values)
			}
		}

		// Explicit tie-break regression: ID "z" inserted before ID "a" with identical sort key.
		// OmitRowID=true without SkipOrderByDocIDTieBreak must return the exact same row ("a") as OmitRowID=false.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "tie_cols", Options: colOpts}); err != nil {
			t.Fatalf("CreateCollection tie_cols: %v", err)
		}
		tieCol, err := mgr.OpenCollection("tie_cols")
		if err != nil {
			t.Fatalf("OpenCollection tie_cols: %v", err)
		}
		if _, err := tieCol.InsertBatch(
			[][]byte{[]byte("z"), []byte("a")},
			[][]byte{
				[]byte(`{"user_id":1,"nullable_uid":1,"bucket":0,"kind":"click","amount":100}`),
				[]byte(`{"user_id":2,"nullable_uid":2,"bucket":0,"kind":"click","amount":100}`),
			},
		); err != nil {
			t.Fatalf("InsertBatch tie_cols: %v", err)
		}
		tiePlan := query.QueryPlan{
			PostProject: []query.NamedExpr{
				{Name: "user_id", Expr: query.Field("user_id")},
				{Name: "amount", Expr: query.Field("amount")},
			},
			OrderBy: []query.OrderBySpec{{Field: "amount", Desc: true}},
			Limit:   1,
		}
		tieKeepCP, err := query.Compile(tieCol, mgr, tiePlan, query.QueryOptions{
			NullSemantics: query.NullSemanticsSQL,
			OmitRowID:     false,
			Workers:       1,
		})
		if err != nil {
			t.Fatalf("compile tieKeep: %v", err)
		}
		tieKeepRes, err := tieKeepCP.Execute(ctx)
		if err != nil {
			t.Fatalf("exec tieKeep: %v", err)
		}
		tieOmitCP, err := query.Compile(tieCol, mgr, tiePlan, query.QueryOptions{
			NullSemantics: query.NullSemanticsSQL,
			OmitRowID:     true,
			Workers:       1,
		})
		if err != nil {
			t.Fatalf("compile tieOmit: %v", err)
		}
		tieOmitRes, err := tieOmitCP.Execute(ctx)
		if err != nil {
			t.Fatalf("exec tieOmit: %v", err)
		}
		if len(tieKeepRes.Rows) != 1 || len(tieOmitRes.Rows) != 1 {
			t.Fatalf("tie rows keep=%d omit=%d want 1", len(tieKeepRes.Rows), len(tieOmitRes.Rows))
		}
		if !reflect.DeepEqual(tieOmitRes.Rows[0].Values, tieKeepRes.Rows[0].Values) || tieOmitRes.Rows[0].Values[0].I64 != 2 {
			t.Fatalf("OmitRowID=true changed ORDER BY tie winner: got=%+v want=%+v (user_id=2)", tieOmitRes.Rows[0].Values, tieKeepRes.Rows[0].Values)
		}
		if len(tieOmitRes.Rows[0].ID) != 0 {
			t.Fatalf("expected empty Row.ID on tieOmit, got %q", tieOmitRes.Rows[0].ID)
		}

		// Fast filter with !canEarlyStop (ORDER BY + LIMIT) must still enforce small MaxScanDocs.
		smallCP, err := query.Compile(colCol, mgr, plan, query.QueryOptions{
			NullSemantics:            query.NullSemanticsSQL,
			OmitRowID:                true,
			SkipOrderByDocIDTieBreak: true,
			MaxScanDocs:              10,
			Workers:                  4,
		})
		if err != nil {
			t.Fatalf("compile small: %v", err)
		}
		if _, err := smallCP.Execute(ctx); !errors.Is(err, query.ErrScanLimitExceeded) {
			t.Fatalf("execColumnarRows fast filter MaxScanDocs=10: err=%v want ErrScanLimitExceeded", err)
		}
	})
}
