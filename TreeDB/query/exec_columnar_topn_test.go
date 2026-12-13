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

func TestColumnarLateTopN_DynamicZonePruneAndSemantics(t *testing.T) {
	ctx := context.Background()
	mgr, cleanup := i3ColTopNOpenDB(t)
	defer cleanup()

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "zone_row"}); err != nil {
		t.Fatalf("CreateCollection zone_row: %v", err)
	}
	rowCol, err := mgr.OpenCollection("zone_row")
	if err != nil {
		t.Fatalf("OpenCollection zone_row: %v", err)
	}

	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"omit_primary_key_index": true,
			"columns": [
				{"name": "event_time", "path": "event_time", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "tie_key", "path": "tie_key", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "ts_nullable", "path": "ts_nullable", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "url", "path": "url", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"},
				{"name": "payload", "path": "payload", "value_type": "string", "dictionary": false, "nullable": false, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		t.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "zone_col", Options: colOpts}); err != nil {
		t.Fatalf("CreateCollection zone_col: %v", err)
	}
	colCol, err := mgr.OpenCollection("zone_col")
	if err != nil {
		t.Fatalf("OpenCollection zone_col: %v", err)
	}

	// Build 24 disjoint-range parts ingested in shuffled order (100 rows/part).
	// Part 0 and Part 1 share a boundary tie value (event_time=100) so multi-column
	// tie-breaking on the K-th value spans parts.
	// Part 22 has partial NULLs in ts_nullable; Part 23 is all-NULL in ts_nullable.
	const numParts = 24
	const rowsPerPart = 100
	order := make([]int, numParts)
	for i := range order {
		order[i] = i
	}
	for i := range order {
		j := (i*7 + 5) % numParts
		order[i], order[j] = order[j], order[i]
	}

	rowSeq := 0
	for _, p := range order {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			ids[i] = []byte(fmt.Sprintf("z-%06d", rowSeq))
			rowSeq++

			var eventTime int64
			switch {
			case p == 0 && i < 15:
				// Create 15 tied rows at event_time=100 in part 0.
				eventTime = 100
			case p == 1 && i < 15:
				// And 15 more tied rows at event_time=100 in part 1 (higher tie_key).
				eventTime = 100
			case p == 23 && i >= rowsPerPart-15:
				// Create ties at the top end for DESC multi-column tie-breaker tests.
				eventTime = 240000
			case p == 22 && i >= rowsPerPart-15:
				eventTime = 240000
			default:
				eventTime = int64(p*10000 + i*10 + 200)
			}
			tieKey := int64(p*1000 + i)

			var tsNullJSON string
			switch {
			case p == 23:
				tsNullJSON = "null"
			case p == 22 && i%20 == 0:
				tsNullJSON = "null"
			default:
				tsNullJSON = fmt.Sprintf("%d", int64(p*10000+i*10+1))
			}

			url := fmt.Sprintf("https://other%d.example/%d", p, i)
			if i%4 == 0 {
				url = fmt.Sprintf("https://www.google.com/search?q=%d_%d", p, i)
			}
			docs[i] = []byte(fmt.Sprintf(
				`{"event_time":%d,"tie_key":%d,"ts_nullable":%s,"url":%q,"payload":"p-%02d-%03d"}`,
				eventTime, tieKey, tsNullJSON, url, p, i,
			))
		}
		if _, err := rowCol.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch zone_row p=%d: %v", p, err)
		}
		if _, err := colCol.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch zone_col p=%d: %v", p, err)
		}
	}

	postProj := []query.NamedExpr{
		{Name: "event_time", Expr: query.Field("event_time")},
		{Name: "tie_key", Expr: query.Field("tie_key")},
		{Name: "ts_nullable", Expr: query.Field("ts_nullable")},
		{Name: "url", Expr: query.Field("url")},
		{Name: "payload", Expr: query.Field("payload")},
	}
	opts := query.QueryOptions{
		NullSemantics: query.NullSemanticsSQL,
		Workers:       8,
		OmitRowID:     false,
	}

	cases := []struct {
		name           string
		plan           query.QueryPlan
		minPartsPruned int64
	}{
		{
			name: "ASC_LIMIT_10_over_90pct_pruned",
			plan: query.QueryPlan{
				PostProject: postProj,
				OrderBy:     []query.OrderBySpec{{Field: "event_time", Desc: false}},
				Limit:       10,
			},
			// Parts 0 and 1 both have min=100 (ties on K-th value), so parts 2..23 (22/24 = 91.7%) prune!
			minPartsPruned: 22,
		},
		{
			name: "DESC_LIMIT_10_over_90pct_pruned",
			plan: query.QueryPlan{
				PostProject: postProj,
				OrderBy:     []query.OrderBySpec{{Field: "event_time", Desc: true}},
				Limit:       10,
			},
			// Parts 22 and 23 both have max=240000, so parts 0..21 (22/24 = 91.7%) prune!
			minPartsPruned: 22,
		},
		{
			name: "ASC_OFFSET_15_LIMIT_10",
			plan: query.QueryPlan{
				PostProject: postProj,
				OrderBy:     []query.OrderBySpec{{Field: "event_time", Desc: false}},
				Offset:      15,
				Limit:       10,
			},
			minPartsPruned: 22,
		},
		{
			name: "MultiCol_ASC_tie_breaker_DESC",
			plan: query.QueryPlan{
				PostProject: postProj,
				OrderBy: []query.OrderBySpec{
					{Field: "event_time", Desc: false},
					{Field: "tie_key", Desc: true},
				},
				Limit: 10,
			},
			// Part 0 has event_time=100 (tie_key 0..14), Part 1 has event_time=100 (tie_key 1000..1014).
			// Strict min > cutoff MUST keep Part 1 so tie_key DESC picks Part 1's rows!
			minPartsPruned: 22,
		},
		{
			name: "MultiCol_DESC_tie_breaker_ASC",
			plan: query.QueryPlan{
				PostProject: postProj,
				OrderBy: []query.OrderBySpec{
					{Field: "event_time", Desc: true},
					{Field: "tie_key", Desc: false},
				},
				Limit: 10,
			},
			minPartsPruned: 22,
		},
		{
			name: "Nullable_ASC_NULLS_FIRST",
			plan: query.QueryPlan{
				PostProject: postProj,
				OrderBy:     []query.OrderBySpec{{Field: "ts_nullable", Desc: false, NullsLast: false}},
				Limit:       10,
			},
			// Parts 22 and 23 contain >10 NULLs total; exact NULLS FIRST parity must hold.
			minPartsPruned: 0,
		},
		{
			name: "Nullable_ASC_NULLS_FIRST_LIMIT_120_mixes_nulls_and_non_nulls",
			plan: query.QueryPlan{
				PostProject: postProj,
				OrderBy:     []query.OrderBySpec{{Field: "ts_nullable", Desc: false, NullsLast: false}},
				Limit:       120,
			},
			// 105 NULLs (100 from p=23 + 5 from p=22) + 15 smallest non-nulls from p=0.
			// With Limit=120 > rowsPerPart=100 and Workers=8, multiple parts are in flight
			// before any worker fills 120 rows, then subsequent non-null parts prune.
			minPartsPruned: 5,
		},
		{
			name: "Nullable_ASC_NULLS_LAST",
			plan: query.QueryPlan{
				PostProject: postProj,
				OrderBy:     []query.OrderBySpec{{Field: "ts_nullable", Desc: false, NullsLast: true}},
				Limit:       10,
			},
			// All-NULL part 23 + parts 1..22 (23/24 = 95.8%) pruned!
			minPartsPruned: 23,
		},
		{
			name: "Nullable_DESC_NULLS_FIRST_LIMIT_120",
			plan: query.QueryPlan{
				PostProject: postProj,
				OrderBy:     []query.OrderBySpec{{Field: "ts_nullable", Desc: true, NullsLast: false}},
				Limit:       120,
			},
			// 105 NULLs + 15 largest non-nulls from p=22; with Limit=120 > rowsPerPart=100
			// and Workers=8, subsequent non-null parts prune once a worker fills 120 rows.
			minPartsPruned: 5,
		},
		{
			name: "Nullable_DESC_NULLS_LAST",
			plan: query.QueryPlan{
				PostProject: postProj,
				OrderBy:     []query.OrderBySpec{{Field: "ts_nullable", Desc: true, NullsLast: true}},
				Limit:       10,
			},
			// Part 22 has largest non-nulls; all-NULL part 23 + parts 0..21 (23/24 = 95.8%) pruned!
			minPartsPruned: 22,
		},
		{
			name: "Filtered_LIKE_ASC_LIMIT_10",
			plan: query.QueryPlan{
				Filter:      query.Like(query.Field("url"), "%google%"),
				PostProject: postProj,
				OrderBy:     []query.OrderBySpec{{Field: "event_time", Desc: false}},
				Limit:       10,
			},
			minPartsPruned: 20,
		},
		{
			name: "Filtered_LIKE_DESC_LIMIT_10",
			plan: query.QueryPlan{
				Filter:      query.Like(query.Field("url"), "%google%"),
				PostProject: postProj,
				OrderBy:     []query.OrderBySpec{{Field: "event_time", Desc: true}},
				Limit:       10,
			},
			minPartsPruned: 20,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rowCP, err := query.Compile(rowCol, mgr, tc.plan, opts)
			if err != nil {
				t.Fatalf("compile row: %v", err)
			}
			want, err := rowCP.Execute(ctx)
			if err != nil {
				t.Fatalf("exec row: %v", err)
			}

			colCP, err := query.Compile(colCol, mgr, tc.plan, opts)
			if err != nil {
				t.Fatalf("compile col: %v", err)
			}
			if colCP.Explain().Route != query.RouteColumnarScan {
				t.Fatalf("route=%s want %s", colCP.Explain().Route, query.RouteColumnarScan)
			}
			got, err := colCP.Execute(ctx)
			if err != nil {
				t.Fatalf("exec col: %v", err)
			}
			i3ColTopNAssertRowsEqual(t, tc.name, got.Rows, want.Rows, true)
			if got.Stats.PartsPruned < tc.minPartsPruned {
				t.Fatalf("%s: PartsPruned=%d want >= %d (RowsExamined=%d)", tc.name, got.Stats.PartsPruned, tc.minPartsPruned, got.Stats.RowsExamined)
			}
		})
	}

	// Concurrent -race check across 4 goroutines running ASC + DESC simultaneously.
	ascCP, err := query.Compile(colCol, mgr, cases[0].plan, opts)
	if err != nil {
		t.Fatalf("compile concurrent ASC: %v", err)
	}
	descCP, err := query.Compile(colCol, mgr, cases[1].plan, opts)
	if err != nil {
		t.Fatalf("compile concurrent DESC: %v", err)
	}
	var wg sync.WaitGroup
	errCh := make(chan error, 4)
	for g := 0; g < 4; g++ {
		cpRun := ascCP
		if g%2 == 1 {
			cpRun = descCP
		}
		wg.Add(1)
		go func(cp *query.CompiledPlan) {
			defer wg.Done()
			res, err := cp.Execute(ctx)
			if err != nil {
				errCh <- err
				return
			}
			if len(res.Rows) != 10 {
				errCh <- fmt.Errorf("got %d rows, want 10", len(res.Rows))
			}
		}(cpRun)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent zone-pruned Top-N failed: %v", err)
	}
}

func TestColumnarLateTopN_NullableMissingFieldPreservedUnderNullsFirst(t *testing.T) {
	ctx := context.Background()
	mgr, cleanup := i3ColTopNOpenDB(t)
	defer cleanup()

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "miss_row"}); err != nil {
		t.Fatalf("CreateCollection miss_row: %v", err)
	}
	rowCol, err := mgr.OpenCollection("miss_row")
	if err != nil {
		t.Fatalf("OpenCollection miss_row: %v", err)
	}

	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"omit_primary_key_index": true,
			"columns": [
				{"name": "nts", "path": "nts", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "payload", "path": "payload", "value_type": "string", "nullable": false, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		t.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "miss_col", Options: colOpts}); err != nil {
		t.Fatalf("CreateCollection miss_col: %v", err)
	}
	colCol, err := mgr.OpenCollection("miss_col")
	if err != nil {
		t.Fatalf("OpenCollection miss_col: %v", err)
	}

	// Part 0: [1] (all present, low non-null value)
	p0IDs := [][]byte{[]byte("id-0")}
	p0Docs := [][]byte{[]byte(`{"nts":1,"payload":"present-1"}`)}
	// Part 1: [Missing, 100] (omitted nts field recorded in Granule.DefaultCount, plus high non-null value)
	p1IDs := [][]byte{[]byte("id-1"), []byte("id-2")}
	p1Docs := [][]byte{[]byte(`{"payload":"missing-winner"}`), []byte(`{"nts":100,"payload":"present-100"}`)}
	// Part 2: [200] (present, high value — should still be pruned by TopKBound under both NULLS FIRST and NULLS LAST)
	p2IDs := [][]byte{[]byte("id-3")}
	p2Docs := [][]byte{[]byte(`{"nts":200,"payload":"present-200"}`)}

	for _, batch := range []struct {
		ids  [][]byte
		docs [][]byte
	}{
		{p0IDs, p0Docs},
		{p1IDs, p1Docs},
		{p2IDs, p2Docs},
	} {
		if _, err := rowCol.InsertBatch(batch.ids, batch.docs); err != nil {
			t.Fatalf("InsertBatch miss_row: %v", err)
		}
		if _, err := colCol.InsertBatch(batch.ids, batch.docs); err != nil {
			t.Fatalf("InsertBatch miss_col: %v", err)
		}
	}

	postProj := []query.NamedExpr{
		{Name: "nts", Expr: query.Field("nts")},
		{Name: "payload", Expr: query.Field("payload")},
	}
	qOpts := query.QueryOptions{
		NullSemantics: query.NullSemanticsSQL,
		Workers:       2,
		OmitRowID:     false,
	}

	for _, tc := range []struct {
		name      string
		desc      bool
		nullsLast bool
	}{
		{name: "ASC_NULLS_FIRST", desc: false, nullsLast: false},
		{name: "ASC_NULLS_LAST", desc: false, nullsLast: true},
		{name: "DESC_NULLS_FIRST", desc: true, nullsLast: false},
		{name: "DESC_NULLS_LAST", desc: true, nullsLast: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan := query.QueryPlan{
				PostProject: postProj,
				OrderBy:     []query.OrderBySpec{{Field: "nts", Desc: tc.desc, NullsLast: tc.nullsLast}},
				Limit:       1,
			}
			rowCP, err := query.Compile(rowCol, mgr, plan, qOpts)
			if err != nil {
				t.Fatalf("compile row: %v", err)
			}
			want, err := rowCP.Execute(ctx)
			if err != nil {
				t.Fatalf("exec row: %v", err)
			}

			colCP, err := query.Compile(colCol, mgr, plan, qOpts)
			if err != nil {
				t.Fatalf("compile col: %v", err)
			}
			got, err := colCP.Execute(ctx)
			if err != nil {
				t.Fatalf("exec col: %v", err)
			}
			i3ColTopNAssertRowsEqual(t, tc.name, got.Rows, want.Rows, true)
		})
	}
}

func TestColumnarLateTopN_ComputedSecondaryOrderKeyPreservesErrors(t *testing.T) {
	ctx := context.Background()
	mgr, cleanup := i3ColTopNOpenDB(t)
	defer cleanup()

	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"omit_primary_key_index": true,
			"columns": [
				{"name": "ts", "path": "ts", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "d", "path": "d", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "payload", "path": "payload", "value_type": "string", "nullable": false, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		t.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "err_col", Options: colOpts}); err != nil {
		t.Fatalf("CreateCollection err_col: %v", err)
	}
	col, err := mgr.OpenCollection("err_col")
	if err != nil {
		t.Fatalf("OpenCollection err_col: %v", err)
	}

	if _, err := col.InsertBatch(
		[][]byte{[]byte("a-0")},
		[][]byte{[]byte(`{"ts":1,"d":1,"payload":"ok"}`)},
	); err != nil {
		t.Fatalf("InsertBatch part 0: %v", err)
	}
	if _, err := col.InsertBatch(
		[][]byte{[]byte("b-0"), []byte("b-1")},
		[][]byte{[]byte(`{"ts":1,"d":1,"payload":"ok2"}`), []byte(`{"ts":2,"d":0,"payload":"divzero"}`)},
	); err != nil {
		t.Fatalf("InsertBatch part 1: %v", err)
	}

	plan := query.QueryPlan{
		PostProject: []query.NamedExpr{
			{Name: "ts", Expr: query.Field("ts")},
			{Name: "payload", Expr: query.Field("payload")},
		},
		OrderBy: []query.OrderBySpec{
			{Field: "ts", Desc: false},
			{Expr: query.Call("MOD", query.Lit(query.Int64Value(1)), query.Field("d")), Desc: false},
		},
		Limit: 1,
	}
	cp, err := query.Compile(col, mgr, plan, query.QueryOptions{
		NullSemantics: query.NullSemanticsSQL,
		Workers:       2,
		OmitRowID:     true,
	})
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	if _, err := cp.Execute(ctx); err == nil {
		t.Fatalf("expected evaluation error from computed secondary ORDER BY key, got nil")
	}

	// Fallible filter (WHERE MOD(1, d) = 0 ORDER BY ts, d LIMIT 1) must also
	// disable whole-part Top-K pruning so division by zero in a higher part is
	// never suppressed.
	filterErrPlan := query.QueryPlan{
		Filter: query.Eq(
			query.Call("MOD", query.Lit(query.Int64Value(1)), query.Field("d")),
			query.Lit(query.Int64Value(0)),
		),
		PostProject: []query.NamedExpr{
			{Name: "ts", Expr: query.Field("ts")},
			{Name: "payload", Expr: query.Field("payload")},
		},
		OrderBy: []query.OrderBySpec{
			{Field: "ts", Desc: false},
			{Field: "d", Desc: false},
		},
		Limit: 1,
	}
	cpFilter, err := query.Compile(col, mgr, filterErrPlan, query.QueryOptions{
		NullSemantics: query.NullSemanticsSQL,
		Workers:       2,
		OmitRowID:     true,
	})
	if err != nil {
		t.Fatalf("compile fallible filter: %v", err)
	}
	if _, err := cpFilter.Execute(ctx); err == nil {
		t.Fatalf("expected evaluation error from fallible WHERE filter, got nil")
	}
}

func BenchmarkColumnarLateTopN_DynamicZonePrune(b *testing.B) {
	ctx := context.Background()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: b.TempDir()})
	if err != nil {
		b.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	b.Cleanup(func() {
		_ = d.Close()
		cleanup()
	})
	mgr := collections.NewCollectionManager(d)

	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"omit_primary_key_index": true,
			"columns": [
				{"name": "event_time", "path": "event_time", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "url", "path": "url", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"},
				{"name": "payload", "path": "payload", "value_type": "string", "dictionary": false, "nullable": false, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		b.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "bench_topn_zone", Options: colOpts}); err != nil {
		b.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("bench_topn_zone")
	if err != nil {
		b.Fatalf("OpenCollection: %v", err)
	}

	const numParts = 24
	const rowsPerPart = 500
	for p := numParts - 1; p >= 0; p-- {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			idx := p*rowsPerPart + i
			ids[i] = []byte(fmt.Sprintf("b-%08d", idx))
			docs[i] = []byte(fmt.Sprintf(`{"event_time":%d,"url":"https://www.google.com/p/%d/%d","payload":"pay-%d"}`, idx*10, p, i, idx))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			b.Fatalf("InsertBatch p=%d: %v", p, err)
		}
	}

	postProj := []query.NamedExpr{
		{Name: "event_time", Expr: query.Field("event_time")},
		{Name: "url", Expr: query.Field("url")},
		{Name: "payload", Expr: query.Field("payload")},
	}
	qOpts := query.QueryOptions{
		NullSemantics:            query.NullSemanticsSQL,
		Workers:                  4,
		OmitRowID:                true,
		SkipOrderByDocIDTieBreak: true,
	}

	for _, desc := range []bool{false, true} {
		name := "ASC"
		if desc {
			name = "DESC"
		}
		plan := query.QueryPlan{
			Filter:      query.Like(query.Field("url"), "%google%"),
			PostProject: postProj,
			OrderBy:     []query.OrderBySpec{{Field: "event_time", Desc: desc}},
			Limit:       10,
		}
		cp, err := query.Compile(col, mgr, plan, qOpts)
		if err != nil {
			b.Fatalf("compile %s: %v", name, err)
		}
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				res, err := cp.Execute(ctx)
				if err != nil {
					b.Fatalf("exec %s: %v", name, err)
				}
				if len(res.Rows) != 10 {
					b.Fatalf("rows=%d want 10", len(res.Rows))
				}
			}
		})
	}
}
