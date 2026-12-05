package query_test

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/query"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func openCB5Fixtures(tb testing.TB, rowCount int) (*collections.CollectionManager, *collections.Collection, *collections.Collection, *collections.Collection, func()) {
	tb.Helper()
	opts := treedb.OptionsFor(treedb.ProfileDurable, tb.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		tb.Fatalf("open backend: %v", err)
	}
	mgr := collections.NewCollectionManager(d)

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "hits_row",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("create hits_row: %v", err)
	}

	colsJSON := `[
		{"name": "WatchID", "path": "WatchID", "value_type": "int64", "owner": "typed_column_part"},
		{"name": "EventTime", "path": "EventTime", "value_type": "int64", "owner": "typed_column_part"},
		{"name": "URL", "path": "URL", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
		{"name": "Title", "path": "Title", "value_type": "string", "dictionary": true, "owner": "typed_column_part"}
	]`

	var sidecarOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(`{"document_format":"json","primary_layout":"row","column_sidecars":{"profile_support":"benchmark-relaxed","columns":`+colsJSON+`}}`), &sidecarOpts); err != nil {
		tb.Fatalf("unmarshal sidecarOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "hits_sidecar", Options: sidecarOpts}); err != nil {
		tb.Fatalf("create hits_sidecar: %v", err)
	}

	var shreddedOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(`{"document_format":"json","primary_layout":"column_shredded","column_store":{"enabled":true,"retained_payload":"non-column","profile_support":"benchmark-relaxed","columns":`+colsJSON+`}}`), &shreddedOpts); err != nil {
		tb.Fatalf("unmarshal shreddedOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "hits_shredded", Options: shreddedOpts}); err != nil {
		tb.Fatalf("create hits_shredded: %v", err)
	}

	rowCol, _ := mgr.OpenCollection("hits_row")
	sidecarCol, _ := mgr.OpenCollection("hits_sidecar")
	shreddedCol, _ := mgr.OpenCollection("hits_shredded")

	ids := make([][]byte, 0, rowCount)
	docs := make([][]byte, 0, rowCount)
	for i := 0; i < rowCount; i++ {
		var u string
		switch {
		case i%40 == 0:
			u = fmt.Sprintf("https://www.google.com/search?q=hit_%d", i)
		case i%60 == 0:
			u = fmt.Sprintf("https://yandex.ru/search/?text=hit_%d", i)
		default:
			u = fmt.Sprintf("https://site.example.org/page/%d", i%150)
		}
		doc := fmt.Sprintf(`{"WatchID":%d,"EventTime":%d,"URL":%q,"Title":"Title %d","ExtraCold":"cold_payload_%d"}`,
			100000+i, 1373800000+i, u, i%25, i)
		ids = append(ids, []byte(fmt.Sprintf("%08d", i)))
		docs = append(docs, []byte(doc))
	}
	for _, col := range []*collections.Collection{rowCol, sidecarCol, shreddedCol} {
		if _, err := col.InsertBatch(ids, docs); err != nil {
			tb.Fatalf("InsertBatch %s: %v", col.Name(), err)
		}
		if err := col.Flush(); err != nil {
			tb.Fatalf("Flush %s: %v", col.Name(), err)
		}
	}
	return mgr, rowCol, sidecarCol, shreddedCol, func() {
		_ = mgr.Close()
		_ = cleanupDB()
	}
}

func TestCB5a_Q33ColumnarDelegation(t *testing.T) {
	mgr, _, sidecarCol, shreddedCol, cleanup := openCB5Fixtures(t, 1200)
	defer cleanup()

	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	ctx := context.Background()
	runQ33 := func(table string) []string {
		rows, err := db.QueryContext(ctx, fmt.Sprintf("SELECT URL, COUNT(*) AS c FROM %s GROUP BY URL ORDER BY c DESC, URL ASC LIMIT 10;", table))
		if err != nil {
			t.Fatalf("Q33(%s): %v", table, err)
		}
		defer func() { _ = rows.Close() }()
		var out []string
		for rows.Next() {
			var u string
			var c int64
			if err := rows.Scan(&u, &c); err != nil {
				t.Fatalf("scan: %v", err)
			}
			out = append(out, fmt.Sprintf("%s=%d", u, c))
		}
		return out
	}

	want := runQ33("hits_row")
	for _, tc := range []struct {
		name string
		col  *collections.Collection
	}{
		{"hits_sidecar", sidecarCol},
		{"hits_shredded", shreddedCol},
	} {
		got := runQ33(tc.name)
		if len(got) != len(want) {
			t.Fatalf("%s len=%d want=%d", tc.name, len(got), len(want))
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("%s row[%d]=%q want=%q", tc.name, i, got[i], want[i])
			}
		}
		if tc.col.HasPreparedQueryReadyColumnGeneration() {
			t.Fatalf("%s unexpectedly triggered on-the-fly QRBG build on Q33", tc.name)
		}
	}
}

func TestCB5b_Q23PredicateFirstColumnarTopN(t *testing.T) {
	_, rowCol, sidecarCol, shreddedCol, cleanup := openCB5Fixtures(t, 1200)
	defer cleanup()

	ctx := context.Background()
	cases := []struct {
		name   string
		filter *query.Expr
	}{
		{
			name:   "Q23_SingleLike",
			filter: query.Like(query.Field("URL"), "%google%"),
		},
		{
			name:   "Q23_MultiSegmentLike",
			filter: query.Like(query.Field("URL"), "%https%google%search%"),
		},
		{
			name:   "Q23_MultiOrLike_AhoCorasick",
			filter: query.Or(query.Like(query.Field("URL"), "%google%"), query.Like(query.Field("URL"), "%yandex%")),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			makePlan := func(colName string) query.QueryPlan {
				return query.QueryPlan{
					CollectionName: colName,
					Filter:         tc.filter,
					PostProject: []query.NamedExpr{
						{Name: "_doc", Expr: query.Field("_doc")},
					},
					OrderBy: []query.OrderBySpec{
						{Field: "EventTime", Desc: false},
					},
					Limit: 5,
				}
			}
			rowCP, err := query.Compile(rowCol, nil, makePlan("hits_row"), query.QueryOptions{})
			if err != nil {
				t.Fatalf("compile row: %v", err)
			}
			rowRes, err := rowCP.Execute(ctx)
			if err != nil {
				t.Fatalf("exec row: %v", err)
			}
			if len(rowRes.Rows) != 5 {
				t.Fatalf("expected 5 matching rows, got %d", len(rowRes.Rows))
			}

			for _, col := range []*collections.Collection{sidecarCol, shreddedCol} {
				cp, err := query.Compile(col, nil, makePlan(col.Name()), query.QueryOptions{})
				if err != nil {
					t.Fatalf("compile %s: %v", col.Name(), err)
				}
				if cp.Explain().Route != query.RouteLateMaterializedTopN {
					t.Fatalf("%s route=%s want=%s", col.Name(), cp.Explain().Route, query.RouteLateMaterializedTopN)
				}
				res, err := cp.Execute(ctx)
				if err != nil {
					t.Fatalf("exec %s: %v", col.Name(), err)
				}
				if res.Stats.PrimaryDocsRead > 5 {
					t.Fatalf("%s Q23 PrimaryDocsRead=%d, want <= 5 (predicate-first columnar filtering failed!)", col.Name(), res.Stats.PrimaryDocsRead)
				}
				if len(res.Rows) != len(rowRes.Rows) {
					t.Fatalf("%s len=%d want=%d", col.Name(), len(res.Rows), len(rowRes.Rows))
				}
				for i := range rowRes.Rows {
					if string(res.Rows[i].ID) != string(rowRes.Rows[i].ID) {
						t.Fatalf("%s row[%d] ID=%q want=%q", col.Name(), i, res.Rows[i].ID, rowRes.Rows[i].ID)
					}
					// Verify residual cold field ("ExtraCold") was faithfully reconstructed!
					var gotDoc, wantDoc map[string]any
					if err := json.Unmarshal(res.Rows[i].Document, &gotDoc); err != nil {
						t.Fatalf("unmarshal got doc: %v", err)
					}
					if err := json.Unmarshal(rowRes.Rows[i].Document, &wantDoc); err != nil {
						t.Fatalf("unmarshal want doc: %v", err)
					}
					if gotDoc["ExtraCold"] != wantDoc["ExtraCold"] || gotDoc["URL"] != wantDoc["URL"] {
						t.Fatalf("%s row[%d] doc mismatch: got=%v want=%v", col.Name(), i, gotDoc, wantDoc)
					}
				}
			}
		})
	}
}

func TestCB5c_Wide105ColumnCollectionMeta(t *testing.T) {
	dir := t.TempDir()
	openDB := func() (*collections.CollectionManager, func() error) {
		opts := treedb.OptionsFor(treedb.ProfileDurable, dir)
		opts.BackgroundCheckpointInterval = -1
		opts.BackgroundCheckpointIdleDuration = -1
		d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
		if err != nil {
			t.Fatalf("open backend: %v", err)
		}
		mgr := collections.NewCollectionManager(d)
		return mgr, func() error {
			err1 := mgr.Close()
			err2 := cleanupDB()
			if err1 != nil {
				return err1
			}
			return err2
		}
	}

	// Build a 105-column typed_column_part schema (>11 KiB raw JSON CollectionMeta).
	type colSpec struct {
		Name       string `json:"name"`
		Path       string `json:"path"`
		ValueType  string `json:"value_type"`
		Dictionary bool   `json:"dictionary,omitempty"`
		Owner      string `json:"owner"`
	}
	cols := make([]colSpec, 105)
	for i := 0; i < 105; i++ {
		if i%2 == 0 {
			cols[i] = colSpec{Name: fmt.Sprintf("IntCol_%03d", i), Path: fmt.Sprintf("IntCol_%03d", i), ValueType: "int64", Owner: "typed_column_part"}
		} else {
			cols[i] = colSpec{Name: fmt.Sprintf("StrCol_%03d", i), Path: fmt.Sprintf("StrCol_%03d", i), ValueType: "string", Dictionary: true, Owner: "typed_column_part"}
		}
	}
	rawCfg, err := json.Marshal(map[string]any{
		"document_format": "json",
		"primary_layout":  "row",
		"column_sidecars": map[string]any{
			"profile_support": "benchmark-relaxed",
			"columns":         cols,
		},
	})
	if err != nil {
		t.Fatalf("marshal cfg: %v", err)
	}
	if len(rawCfg) <= 8192 {
		t.Fatalf("expected raw config > 8 KiB, got %d bytes", len(rawCfg))
	}
	var colOpts collections.CollectionOptions
	if err := json.Unmarshal(rawCfg, &colOpts); err != nil {
		t.Fatalf("unmarshal colOpts: %v", err)
	}

	// 1. Create, insert, flush, close (exercises TMZ1 compression + Command WAL write).
	mgr, closeDB := openDB()
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "wide_hits_105",
		Options: colOpts,
	}); err != nil {
		_ = closeDB()
		t.Fatalf("CreateCollection(105 columns) failed: %v", err)
	}
	col, err := mgr.OpenCollection("wide_hits_105")
	if err != nil {
		_ = closeDB()
		t.Fatalf("OpenCollection: %v", err)
	}
	docMap := make(map[string]any, 105)
	for i := 0; i < 105; i++ {
		if i%2 == 0 {
			docMap[fmt.Sprintf("IntCol_%03d", i)] = int64(i * 10)
		} else {
			docMap[fmt.Sprintf("StrCol_%03d", i)] = fmt.Sprintf("val_%d", i)
		}
	}
	rawDoc, _ := json.Marshal(docMap)
	if _, err := col.InsertBatch([][]byte{[]byte("row1")}, [][]byte{rawDoc}); err != nil {
		_ = closeDB()
		t.Fatalf("InsertBatch: %v", err)
	}
	if err := col.Flush(); err != nil {
		_ = closeDB()
		t.Fatalf("Flush: %v", err)
	}
	if err := closeDB(); err != nil {
		t.Fatalf("closeDB: %v", err)
	}

	// 2. Reopen from disk (exercises TMZ1 decompression + Command WAL replay) and query!
	mgr2, closeDB2 := openDB()
	defer func() { _ = closeDB2() }()
	db := tdbsql.OpenDB(mgr2)
	defer func() { _ = db.Close() }()
	var gotVal int64
	if err := db.QueryRowContext(context.Background(), "SELECT SUM(IntCol_104) FROM wide_hits_105;").Scan(&gotVal); err != nil {
		t.Fatalf("query reopened 105-column collection: %v", err)
	}
	if gotVal != 1040 {
		t.Fatalf("SUM(IntCol_104) = %d, want 1040", gotVal)
	}
}
