package query_test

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
	"github.com/snissn/gomap/TreeDB/query"
)

func i3ColTopNOpenDB(t *testing.T) (*collections.CollectionManager, func()) {
	t.Helper()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	return collections.NewCollectionManager(d), func() {
		_ = d.Close()
		cleanup()
	}
}

func i3ColTopNHasExplainNote(plan *query.CompiledPlan, substr string) bool {
	for _, note := range plan.Explain().Notes {
		if strings.Contains(note, substr) {
			return true
		}
	}
	return false
}

func i3ColTopNAssertRowsEqual(t *testing.T, label string, got, want []query.Row, checkID bool) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: row count=%d want %d", label, len(got), len(want))
	}
	for i := range want {
		if checkID && string(got[i].ID) != string(want[i].ID) {
			t.Fatalf("%s row %d: ID=%q want %q", label, i, got[i].ID, want[i].ID)
		}
		if len(got[i].Values) != len(want[i].Values) {
			t.Fatalf("%s row %d: cols=%d want %d", label, i, len(got[i].Values), len(want[i].Values))
		}
		for c := range want[i].Values {
			gv := got[i].Values[c]
			wv := want[i].Values[c]
			if query.CompareForSort(gv, wv, query.NullSemanticsSQL, false, true) != 0 || gv.Kind != wv.Kind {
				t.Fatalf("%s row %d col %d (%s): got=%+v want=%+v", label, i, c, want[i].Columns[c], gv, wv)
			}
		}
	}
}

func i3ColTopNBuildColumns(extraCols int) []collections.ColumnStoreColumn {
	cols := []collections.ColumnStoreColumn{
		{Name: "event_time", Path: "event_time", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "url", Path: "url", ValueType: collections.ColumnStoreValueString, Dictionary: true, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "bucket", Path: "bucket", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "opt_score", Path: "opt_score", ValueType: collections.ColumnStoreValueInt64, Nullable: true, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "opt_tag", Path: "opt_tag", ValueType: collections.ColumnStoreValueString, Dictionary: true, Nullable: true, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "price", Path: "price", ValueType: collections.ColumnStoreValueDouble, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "active", Path: "active", ValueType: collections.ColumnStoreValueBool, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "note", Path: "note", ValueType: collections.ColumnStoreValueString, Owner: collections.TypedStorageOwnerColumnPart},
	}
	for i := 0; i < extraCols; i++ {
		name := fmt.Sprintf("c%03d", i)
		switch i % 4 {
		case 0:
			cols = append(cols, collections.ColumnStoreColumn{
				Name: name, Path: name, ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart,
			})
		case 1:
			cols = append(cols, collections.ColumnStoreColumn{
				Name: name, Path: name, ValueType: collections.ColumnStoreValueString, Dictionary: true, Owner: collections.TypedStorageOwnerColumnPart,
			})
		case 2:
			cols = append(cols, collections.ColumnStoreColumn{
				Name: name, Path: name, ValueType: collections.ColumnStoreValueDouble, Owner: collections.TypedStorageOwnerColumnPart,
			})
		default:
			cols = append(cols, collections.ColumnStoreColumn{
				Name: name, Path: name, ValueType: collections.ColumnStoreValueInt64, Nullable: true, Owner: collections.TypedStorageOwnerColumnPart,
			})
		}
	}
	return cols
}

func i3ColTopNBuildRowJSON(idx int, extraCols int) []byte {
	urls := []string{
		"https://example.com/home",
		"https://www.google.com/search?q=treedb",
		"https://news.ycombinator.com/item?id=1",
		"https://maps.google.com/place/nyc",
		"https://docs.example.org/guide",
	}
	tags := []string{"alpha", "beta", "gamma", "delta"}
	doc := make(map[string]any, 8+extraCols)
	doc["event_time"] = int64(1_700_000_000 + (idx*7919)%50000)
	doc["url"] = urls[idx%len(urls)]
	doc["bucket"] = int64(idx % 7)
	if idx%5 == 0 {
		doc["opt_score"] = nil
		doc["opt_tag"] = nil
	} else {
		doc["opt_score"] = int64((idx * 31) % 200)
		doc["opt_tag"] = tags[idx%len(tags)]
	}
	doc["price"] = float64(idx%100) + 0.25
	doc["active"] = idx%2 == 0
	doc["note"] = fmt.Sprintf("row-note-%05d", idx)

	for i := 0; i < extraCols; i++ {
		name := fmt.Sprintf("c%03d", i)
		switch i % 4 {
		case 0:
			doc[name] = int64(idx*13 + i)
		case 1:
			doc[name] = fmt.Sprintf("dict-v%02d", (idx+i)%23)
		case 2:
			doc[name] = float64(idx+i)*0.5 + 0.25
		default:
			if (idx+i)%6 == 0 {
				doc[name] = nil
			} else {
				doc[name] = int64(idx*7 - i)
			}
		}
	}
	b, err := json.Marshal(doc)
	if err != nil {
		panic(err)
	}
	return b
}

func TestColumnarLateTopN_ParityAndSemantics(t *testing.T) {
	ctx := context.Background()
	mgr, cleanup := i3ColTopNOpenDB(t)
	defer cleanup()

	cols := i3ColTopNBuildColumns(8) // 16 total columns

	// 1. Row baseline collection.
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "t_row"}); err != nil {
		t.Fatalf("CreateCollection t_row: %v", err)
	}
	rowCol, err := mgr.OpenCollection("t_row")
	if err != nil {
		t.Fatalf("OpenCollection t_row: %v", err)
	}

	// 2. Pure-columnar collection (ENGINE = column, OmitPrimaryKeyIndex = true).
	colEngineOpts, err := collections.NewColumnCollectionOptions(collections.EnginePresetConfig{
		DocumentFormat:      collections.DocumentFormatJSON,
		Columns:             cols,
		RetainedPayload:     collections.ColumnRetainedPayloadNonColumn,
		ProfileSupport:      collections.ColumnStoreProfileBenchmarkRelaxed,
		OmitPrimaryKeyIndex: true,
	})
	if err != nil {
		t.Fatalf("NewColumnCollectionOptions: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "t_col", Options: colEngineOpts}); err != nil {
		t.Fatalf("CreateCollection t_col: %v", err)
	}
	colCol, err := mgr.OpenCollection("t_col")
	if err != nil {
		t.Fatalf("OpenCollection t_col: %v", err)
	}

	// 3. Hybrid collection (ENGINE = hybrid).
	hybridOpts, err := collections.NewHybridCollectionOptions(collections.EnginePresetConfig{
		DocumentFormat: collections.DocumentFormatJSON,
		Columns:        cols,
		ProfileSupport: collections.ColumnStoreProfileBenchmarkRelaxed,
	})
	if err != nil {
		t.Fatalf("NewHybridCollectionOptions: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "t_hybrid", Options: hybridOpts}); err != nil {
		t.Fatalf("CreateCollection t_hybrid: %v", err)
	}
	hybridCol, err := mgr.OpenCollection("t_hybrid")
	if err != nil {
		t.Fatalf("OpenCollection t_hybrid: %v", err)
	}

	// 4. Empty pure-columnar collection.
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "t_empty", Options: colEngineOpts}); err != nil {
		t.Fatalf("CreateCollection t_empty: %v", err)
	}
	emptyCol, err := mgr.OpenCollection("t_empty")
	if err != nil {
		t.Fatalf("OpenCollection t_empty: %v", err)
	}

	// Insert across 5 parts so parallel workers span multiple parts and granules.
	const numParts = 5
	const rowsPerPart = 120
	for p := 0; p < numParts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			idx := p*rowsPerPart + i
			ids[i] = []byte(fmt.Sprintf("doc-%06d", idx))
			docs[i] = i3ColTopNBuildRowJSON(idx, 8)
		}
		for _, c := range []*collections.Collection{rowCol, colCol, hybridCol} {
			if _, err := c.InsertBatch(ids, docs); err != nil {
				t.Fatalf("InsertBatch %s part %d: %v", c.Name(), p, err)
			}
		}
	}

	allPostProject := make([]query.NamedExpr, len(cols))
	for i, c := range cols {
		allPostProject[i] = query.NamedExpr{Name: c.Name, Expr: query.Field(c.Name)}
	}

	cases := []struct {
		name            string
		plan            query.QueryPlan
		expectLateTopN  bool
		expectRowCount  int
		sqlOptsOnly     bool
		checkTieNoDocID bool
	}{
		{
			name: "like_filter_asc_limit",
			plan: query.QueryPlan{
				Filter:      query.Like(query.Field("url"), "%google%"),
				PostProject: allPostProject,
				OrderBy:     []query.OrderBySpec{{Field: "event_time", Desc: false}},
				Limit:       10,
			},
			expectLateTopN: true,
			expectRowCount: 10,
		},
		{
			name: "desc_with_offset",
			plan: query.QueryPlan{
				Filter:      query.Gt(query.Field("bucket"), query.Lit(query.Int64Value(1))),
				PostProject: allPostProject,
				OrderBy:     []query.OrderBySpec{{Field: "event_time", Desc: true}},
				Offset:      7,
				Limit:       12,
			},
			expectLateTopN: true,
			expectRowCount: 12,
		},
		{
			name: "multi_key_nullable_nulls_first_asc",
			plan: query.QueryPlan{
				PostProject: allPostProject,
				OrderBy: []query.OrderBySpec{
					{Field: "opt_score", Desc: false, NullsLast: false},
					{Field: "event_time", Desc: false, NullsLast: true},
				},
				Limit: 15,
			},
			expectLateTopN: true,
			expectRowCount: 15,
		},
		{
			name: "multi_key_nullable_nulls_last_asc",
			plan: query.QueryPlan{
				PostProject: allPostProject,
				OrderBy: []query.OrderBySpec{
					{Field: "opt_score", Desc: false, NullsLast: true},
					{Field: "event_time", Desc: true, NullsLast: true},
				},
				Limit: 15,
			},
			expectLateTopN: true,
			expectRowCount: 15,
		},
		{
			name: "nullable_string_nulls_first_desc",
			plan: query.QueryPlan{
				PostProject: allPostProject,
				OrderBy: []query.OrderBySpec{
					{Field: "opt_tag", Desc: true, NullsLast: false},
					{Field: "event_time", Desc: false},
				},
				Offset: 5,
				Limit:  10,
			},
			expectLateTopN: true,
			expectRowCount: 10,
		},
		{
			name: "computed_expr_order_by",
			plan: query.QueryPlan{
				PostProject: allPostProject,
				OrderBy: []query.OrderBySpec{
					{Expr: &query.Expr{Kind: query.ExprBinary, BinOp: query.OpAdd, Left: query.Field("event_time"), Right: query.Field("bucket")}, Desc: true},
					{Field: "event_time", Desc: false},
				},
				Limit: 8,
			},
			expectLateTopN: true,
			expectRowCount: 8,
		},
		{
			name: "offset_beyond_total_rows",
			plan: query.QueryPlan{
				Filter:      query.Like(query.Field("url"), "%google%"),
				PostProject: allPostProject,
				OrderBy:     []query.OrderBySpec{{Field: "event_time", Desc: false}},
				Offset:      2000,
				Limit:       10,
			},
			expectLateTopN: true,
			expectRowCount: 0,
		},
		{
			name: "unbounded_limit_zero_uses_standard_columnar",
			plan: query.QueryPlan{
				Filter:      query.Eq(query.Field("bucket"), query.Lit(query.Int64Value(3))),
				PostProject: allPostProject,
				OrderBy:     []query.OrderBySpec{{Field: "event_time", Desc: false}},
				Limit:       0,
			},
			expectLateTopN: false,
			expectRowCount: -1,
		},
		{
			name: "narrow_projection_declines_late_topn",
			plan: query.QueryPlan{
				Filter: query.Like(query.Field("url"), "%google%"),
				PostProject: []query.NamedExpr{
					{Name: "url", Expr: query.Field("url")},
					{Name: "event_time", Expr: query.Field("event_time")},
				},
				OrderBy: []query.OrderBySpec{{Field: "event_time", Desc: false}},
				Limit:   10,
			},
			expectLateTopN: false,
			expectRowCount: 10,
		},
		{
			name: "k_plus_m_above_cap_declines_late_topn",
			plan: query.QueryPlan{
				PostProject: allPostProject,
				OrderBy:     []query.OrderBySpec{{Field: "event_time", Desc: false}},
				Offset:      100,
				Limit:       5000,
			},
			expectLateTopN: false,
			expectRowCount: -1,
		},
	}

	sqlOpts := query.QueryOptions{
		NullSemantics:            query.NullSemanticsSQL,
		Workers:                  4,
		OmitRowID:                true,
		SkipOrderByDocIDTieBreak: true,
	}
	docIDOpts := query.QueryOptions{
		NullSemantics: query.NullSemanticsSQL,
		Workers:       4,
		OmitRowID:     false,
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// Reference execution on row collection.
			rowPlan, err := query.Compile(rowCol, mgr, tc.plan, docIDOpts)
			if err != nil {
				t.Fatalf("compile row: %v", err)
			}
			want, err := rowPlan.Execute(ctx)
			if err != nil {
				t.Fatalf("exec row: %v", err)
			}
			if tc.expectRowCount >= 0 && len(want.Rows) != tc.expectRowCount {
				t.Fatalf("row baseline count=%d want %d", len(want.Rows), tc.expectRowCount)
			}

			for _, target := range []*collections.Collection{colCol, hybridCol} {
				// Test SQL path (OmitRowID=true, SkipOrderByDocIDTieBreak=true -> IncludeDocIDs=false).
				cpSQL, err := query.Compile(target, mgr, tc.plan, sqlOpts)
				if err != nil {
					t.Fatalf("compile %s SQL: %v", target.Name(), err)
				}
				if cpSQL.Explain().Route != query.RouteColumnarScan {
					t.Fatalf("%s SQL route=%s want %s", target.Name(), cpSQL.Explain().Route, query.RouteColumnarScan)
				}
				gotLate := i3ColTopNHasExplainNote(cpSQL, "2-phase columnar late-materialized Top-N")
				if gotLate != tc.expectLateTopN {
					t.Fatalf("%s SQL lateTopN=%v want %v (notes=%v)", target.Name(), gotLate, tc.expectLateTopN, cpSQL.Explain().Notes)
				}
				resSQL, err := cpSQL.Execute(ctx)
				if err != nil {
					t.Fatalf("exec %s SQL: %v", target.Name(), err)
				}
				if resSQL.Stats.PrimaryDocsRead != 0 || resSQL.Stats.FullDocsMaterialized != 0 {
					t.Fatalf("%s SQL PrimaryDocsRead=%d FullDocsMaterialized=%d want 0", target.Name(), resSQL.Stats.PrimaryDocsRead, resSQL.Stats.FullDocsMaterialized)
				}
				for ri, r := range resSQL.Rows {
					if len(r.ID) != 0 {
						t.Fatalf("%s SQL row %d: expected empty Row.ID, got %q", target.Name(), ri, r.ID)
					}
				}

				// Deterministic tie-breaking check: Workers=1 must match Workers=4 identically.
				sqlOpts1 := sqlOpts
				sqlOpts1.Workers = 1
				cpSQL1, err := query.Compile(target, mgr, tc.plan, sqlOpts1)
				if err != nil {
					t.Fatalf("compile %s SQL 1w: %v", target.Name(), err)
				}
				resSQL1, err := cpSQL1.Execute(ctx)
				if err != nil {
					t.Fatalf("exec %s SQL 1w: %v", target.Name(), err)
				}
				i3ColTopNAssertRowsEqual(t, target.Name()+" SQL 4w vs 1w", resSQL.Rows, resSQL1.Rows, false)

				// Test DocID-preserving path (exact row-for-row + ID parity with row engine).
				cpID, err := query.Compile(target, mgr, tc.plan, docIDOpts)
				if err != nil {
					t.Fatalf("compile %s docID: %v", target.Name(), err)
				}
				resID, err := cpID.Execute(ctx)
				if err != nil {
					t.Fatalf("exec %s docID: %v", target.Name(), err)
				}
				if resID.Stats.PrimaryDocsRead != 0 {
					t.Fatalf("%s docID PrimaryDocsRead=%d want 0", target.Name(), resID.Stats.PrimaryDocsRead)
				}
				i3ColTopNAssertRowsEqual(t, target.Name()+" docID vs row", resID.Rows, want.Rows, true)
			}
		})
	}

	// Empty table test.
	t.Run("empty_table", func(t *testing.T) {
		p := query.QueryPlan{
			PostProject: allPostProject,
			OrderBy:     []query.OrderBySpec{{Field: "event_time", Desc: false}},
			Limit:       10,
		}
		cp, err := query.Compile(emptyCol, mgr, p, sqlOpts)
		if err != nil {
			t.Fatalf("compile empty: %v", err)
		}
		if !i3ColTopNHasExplainNote(cp, "2-phase columnar late-materialized Top-N") {
			t.Fatalf("expected 2-phase late-mat note on empty table, got %v", cp.Explain().Notes)
		}
		res, err := cp.Execute(ctx)
		if err != nil {
			t.Fatalf("exec empty: %v", err)
		}
		if len(res.Rows) != 0 {
			t.Fatalf("expected 0 rows on empty table, got %d", len(res.Rows))
		}
	})

	// MaxScanDocs enforcement.
	t.Run("max_scan_docs", func(t *testing.T) {
		p := query.QueryPlan{
			Filter:      query.Like(query.Field("url"), "%google%"),
			PostProject: allPostProject,
			OrderBy:     []query.OrderBySpec{{Field: "event_time", Desc: false}},
			Limit:       10,
		}
		opts := sqlOpts
		opts.MaxScanDocs = 50
		cp, err := query.Compile(colCol, mgr, p, opts)
		if err != nil {
			t.Fatalf("compile max_scan: %v", err)
		}
		if _, err := cp.Execute(ctx); !errors.Is(err, query.ErrScanLimitExceeded) {
			t.Fatalf("expected ErrScanLimitExceeded, got %v", err)
		}
	})

	// MaxMemoryBytes enforcement.
	t.Run("max_memory_bytes", func(t *testing.T) {
		p := query.QueryPlan{
			PostProject: allPostProject,
			OrderBy:     []query.OrderBySpec{{Field: "event_time", Desc: false}},
			Limit:       20,
		}
		opts := sqlOpts
		opts.MaxMemoryBytes = 128
		cp, err := query.Compile(colCol, mgr, p, opts)
		if err != nil {
			t.Fatalf("compile max_mem: %v", err)
		}
		if _, err := cp.Execute(ctx); !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("expected ErrMemoryLimitExceeded, got %v", err)
		}
	})

	// MaxMemoryBytes enforcement during Phase 2 when output expressions reduce
	// large fetched column payloads (e.g. LENGTH(note) over large strings).
	t.Run("max_memory_bytes_phase2_large_payload", func(t *testing.T) {
		largeCols := []collections.ColumnStoreColumn{
			{Name: "event_time", Path: "event_time", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
			{Name: "payload", Path: "payload", ValueType: collections.ColumnStoreValueString, Owner: collections.TypedStorageOwnerColumnPart},
		}
		largeOpts, err := collections.NewColumnCollectionOptions(collections.EnginePresetConfig{
			DocumentFormat:      collections.DocumentFormatJSON,
			Columns:             largeCols,
			RetainedPayload:     collections.ColumnRetainedPayloadNonColumn,
			ProfileSupport:      collections.ColumnStoreProfileBenchmarkRelaxed,
			OmitPrimaryKeyIndex: true,
		})
		if err != nil {
			t.Fatalf("NewColumnCollectionOptions large: %v", err)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "t_large_p2", Options: largeOpts}); err != nil {
			t.Fatalf("CreateCollection t_large_p2: %v", err)
		}
		largeCol, err := mgr.OpenCollection("t_large_p2")
		if err != nil {
			t.Fatalf("OpenCollection t_large_p2: %v", err)
		}
		const nRows = 20
		const payloadSize = 100 << 10 // 100 KiB per row -> ~2 MiB total in Phase 2
		ids := make([][]byte, nRows)
		docs := make([][]byte, nRows)
		for i := 0; i < nRows; i++ {
			ids[i] = []byte(fmt.Sprintf("lg-%04d", i))
			b, err := json.Marshal(map[string]any{
				"event_time": int64(1000 + i),
				"payload":    strings.Repeat(string(rune('a'+i%26)), payloadSize),
			})
			if err != nil {
				t.Fatalf("marshal large row: %v", err)
			}
			docs[i] = b
		}
		if _, err := largeCol.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch large: %v", err)
		}

		p := query.QueryPlan{
			PostProject: []query.NamedExpr{
				{Name: "event_time", Expr: query.Field("event_time")},
				{Name: "plen", Expr: &query.Expr{Kind: query.ExprFunc, FuncName: "length", Args: []*query.Expr{query.Field("payload")}}},
			},
			OrderBy: []query.OrderBySpec{{Field: "event_time", Desc: false}},
			Limit:   nRows,
		}

		// Tight 10 KiB budget must fail with ErrMemoryLimitExceeded during Phase 2 fetch.
		tightOpts := sqlOpts
		tightOpts.MaxMemoryBytes = 10 << 10
		cpTight, err := query.Compile(largeCol, mgr, p, tightOpts)
		if err != nil {
			t.Fatalf("compile tight phase2: %v", err)
		}
		if !i3ColTopNHasExplainNote(cpTight, "2-phase columnar late-materialized Top-N") {
			t.Fatalf("expected 2-phase late-mat Top-N note, got %v", cpTight.Explain().Notes)
		}
		if _, err := cpTight.Execute(ctx); !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("expected ErrMemoryLimitExceeded for 10 KiB budget on 2 MiB Phase-2 payload, got %v", err)
		}

		// Generous budget must succeed and report retained Phase-2 buffers in MemoryBytesUsed.
		okOpts := sqlOpts
		okOpts.MaxMemoryBytes = 16 << 20
		cpOK, err := query.Compile(largeCol, mgr, p, okOpts)
		if err != nil {
			t.Fatalf("compile ok phase2: %v", err)
		}
		resOK, err := cpOK.Execute(ctx)
		if err != nil {
			t.Fatalf("exec ok phase2: %v", err)
		}
		if len(resOK.Rows) != nRows {
			t.Fatalf("rows=%d want %d", len(resOK.Rows), nRows)
		}
		if resOK.Stats.MemoryBytesUsed < int64(nRows*payloadSize) {
			t.Fatalf("MemoryBytesUsed=%d want >= %d (Phase-2 fetched buffers must be accounted)", resOK.Stats.MemoryBytesUsed, nRows*payloadSize)
		}
	})
}

func TestColumnarLateTopN_Wide105ColumnsAndRace(t *testing.T) {
	ctx := context.Background()
	mgr, cleanup := i3ColTopNOpenDB(t)
	defer cleanup()

	// 8 base columns + 97 extra columns = 105 columns (ClickBench-width schema).
	const extraCols = 97
	cols := i3ColTopNBuildColumns(extraCols)
	if len(cols) != 105 {
		t.Fatalf("expected 105 columns, got %d", len(cols))
	}

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "wide_row"}); err != nil {
		t.Fatalf("CreateCollection wide_row: %v", err)
	}
	rowCol, err := mgr.OpenCollection("wide_row")
	if err != nil {
		t.Fatalf("OpenCollection wide_row: %v", err)
	}

	colOpts, err := collections.NewColumnCollectionOptions(collections.EnginePresetConfig{
		DocumentFormat:      collections.DocumentFormatJSON,
		Columns:             cols,
		RetainedPayload:     collections.ColumnRetainedPayloadNonColumn,
		ProfileSupport:      collections.ColumnStoreProfileBenchmarkRelaxed,
		OmitPrimaryKeyIndex: true,
	})
	if err != nil {
		t.Fatalf("NewColumnCollectionOptions: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "wide_col", Options: colOpts}); err != nil {
		t.Fatalf("CreateCollection wide_col: %v", err)
	}
	colCol, err := mgr.OpenCollection("wide_col")
	if err != nil {
		t.Fatalf("OpenCollection wide_col: %v", err)
	}

	// Insert 6 parts x 200 rows = 1200 rows across 105 columns.
	const numParts = 6
	const rowsPerPart = 200
	for p := 0; p < numParts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			idx := p*rowsPerPart + i
			ids[i] = []byte(fmt.Sprintf("w-%06d", idx))
			docs[i] = i3ColTopNBuildRowJSON(idx, extraCols)
		}
		if _, err := rowCol.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch wide_row part %d: %v", p, err)
		}
		if _, err := colCol.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch wide_col part %d: %v", p, err)
		}
	}

	allPostProject := make([]query.NamedExpr, len(cols))
	for i, c := range cols {
		allPostProject[i] = query.NamedExpr{Name: c.Name, Expr: query.Field(c.Name)}
	}

	widePlan := query.QueryPlan{
		Filter:      query.Like(query.Field("url"), "%google%"),
		PostProject: allPostProject,
		OrderBy: []query.OrderBySpec{
			{Field: "event_time", Desc: false},
		},
		Limit: 10,
	}

	sqlOpts := query.QueryOptions{
		NullSemantics:            query.NullSemanticsSQL,
		Workers:                  4,
		OmitRowID:                true,
		SkipOrderByDocIDTieBreak: true,
	}

	// Row baseline (event_time values are unique for google rows? Add note tie-break or check DocID path).
	docIDOpts := query.QueryOptions{
		NullSemantics: query.NullSemanticsSQL,
		Workers:       4,
		OmitRowID:     false,
	}
	rowCP, err := query.Compile(rowCol, mgr, widePlan, docIDOpts)
	if err != nil {
		t.Fatalf("compile wide_row: %v", err)
	}
	want, err := rowCP.Execute(ctx)
	if err != nil {
		t.Fatalf("exec wide_row: %v", err)
	}
	if len(want.Rows) != 10 {
		t.Fatalf("wide_row count=%d want 10", len(want.Rows))
	}

	// Verify 2-phase late-mat Top-N plan on 105-column pure-columnar table.
	colCP, err := query.Compile(colCol, mgr, widePlan, sqlOpts)
	if err != nil {
		t.Fatalf("compile wide_col SQL: %v", err)
	}
	if colCP.Explain().Route != query.RouteColumnarScan {
		t.Fatalf("wide_col route=%s want %s", colCP.Explain().Route, query.RouteColumnarScan)
	}
	if !i3ColTopNHasExplainNote(colCP, "phase1Cols=2, phase2Cols=104, topK=10") {
		t.Fatalf("unexpected EXPLAIN notes for 105-col Top-N: %v", colCP.Explain().Notes)
	}

	gotSQL, err := colCP.Execute(ctx)
	if err != nil {
		t.Fatalf("exec wide_col SQL: %v", err)
	}
	if gotSQL.Stats.PrimaryDocsRead != 0 || gotSQL.Stats.FullDocsMaterialized != 0 {
		t.Fatalf("wide_col SQL PrimaryDocsRead=%d FullDocsMaterialized=%d want 0", gotSQL.Stats.PrimaryDocsRead, gotSQL.Stats.FullDocsMaterialized)
	}
	if len(gotSQL.Rows) != 10 {
		t.Fatalf("wide_col SQL rows=%d want 10", len(gotSQL.Rows))
	}
	// Memory used for 10 winning rows x 105 columns must stay small (< 2 MiB).
	if gotSQL.Stats.MemoryBytesUsed <= 0 || gotSQL.Stats.MemoryBytesUsed > 2<<20 {
		t.Fatalf("wide_col SQL MemoryBytesUsed=%d out of expected bounded range", gotSQL.Stats.MemoryBytesUsed)
	}

	// Exact 105-column value parity via DocID path.
	colCPID, err := query.Compile(colCol, mgr, widePlan, docIDOpts)
	if err != nil {
		t.Fatalf("compile wide_col docID: %v", err)
	}
	gotID, err := colCPID.Execute(ctx)
	if err != nil {
		t.Fatalf("exec wide_col docID: %v", err)
	}
	i3ColTopNAssertRowsEqual(t, "wide_col 105-col vs row", gotID.Rows, want.Rows, true)

	// Concurrent -race execution check across 4 goroutines.
	var wg sync.WaitGroup
	errCh := make(chan error, 4)
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := colCP.Execute(ctx)
			if err != nil {
				errCh <- err
				return
			}
			if len(res.Rows) != 10 {
				errCh <- fmt.Errorf("concurrent exec got %d rows, want 10", len(res.Rows))
				return
			}
			for ri := range res.Rows {
				if len(res.Rows[ri].Values) != 105 {
					errCh <- fmt.Errorf("concurrent exec row %d got %d cols, want 105", ri, len(res.Rows[ri].Values))
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent wide_col execution failed: %v", err)
	}
}
