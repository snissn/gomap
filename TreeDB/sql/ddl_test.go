package sql_test

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"encoding/json"
	"errors"
	"math"
	"strings"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/query"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func openCommandWALTestManager(t testing.TB, dir string) (*collections.CollectionManager, func()) {
	t.Helper()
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
		t.Fatalf("open command-wal backend: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	return mgr, func() {
		_ = mgr.Close()
		_ = d.Close()
	}
}

func openNonWALBackendTestManager(t testing.TB, dir string) (*collections.CollectionManager, func()) {
	t.Helper()
	d, err := backenddb.Open(backenddb.Options{
		Dir:        dir,
		Durability: backenddb.DurabilityDurable,
	})
	if err != nil {
		t.Fatalf("open non-wal backend: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	return mgr, func() {
		_ = mgr.Close()
		_ = d.Close()
	}
}

type showTableRow struct {
	name              string
	engine            string
	primaryLayout     string
	documentFormat    string
	hasColumnSidecars bool
	indexCount        int64
}

func queryShowTables(t testing.TB, db *stdsql.DB) []showTableRow {
	t.Helper()
	rows, err := db.Query(`SHOW TABLES`)
	if err != nil {
		t.Fatalf("SHOW TABLES: %v", err)
	}
	defer func() { _ = rows.Close() }()

	cols, err := rows.Columns()
	if err != nil {
		t.Fatalf("SHOW TABLES Columns: %v", err)
	}
	wantCols := []string{"name", "engine", "primary_layout", "document_format", "has_column_sidecars", "index_count"}
	if len(cols) != len(wantCols) {
		t.Fatalf("SHOW TABLES columns=%v, want %v", cols, wantCols)
	}
	for i := range wantCols {
		if cols[i] != wantCols[i] {
			t.Fatalf("SHOW TABLES column[%d]=%q, want %q", i, cols[i], wantCols[i])
		}
	}

	var out []showTableRow
	for rows.Next() {
		var r showTableRow
		if err := rows.Scan(&r.name, &r.engine, &r.primaryLayout, &r.documentFormat, &r.hasColumnSidecars, &r.indexCount); err != nil {
			t.Fatalf("SHOW TABLES scan: %v", err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("SHOW TABLES rows.Err: %v", err)
	}
	return out
}

func TestSQLDDLAllFiveEnginesLifecycleAndExplain(t *testing.T) {
	mgr, cleanup := openCommandWALTestManager(t, t.TempDir())
	defer cleanup()

	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// 1. ENGINE = document
	if _, err := db.Exec(`CREATE TABLE docs ENGINE = document WITH (document_format = 'template-v1')`); err != nil {
		t.Fatalf("CREATE TABLE docs: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO docs (_id, title, views) VALUES ('d1', 'hello', 10), ('d2', 'world', 20)`); err != nil {
		t.Fatalf("INSERT docs: %v", err)
	}
	var docEngine, docRoute, docIdxs, docPreds, docNotes string
	if err := db.QueryRow(`EXPLAIN SELECT _id, title FROM docs WHERE views >= 15`).Scan(&docEngine, &docRoute, &docIdxs, &docPreds, &docNotes); err != nil {
		t.Fatalf("EXPLAIN docs: %v", err)
	}
	if docEngine != string(collections.EngineDocument) || docRoute != string(query.RouteParallelProjectedScan) {
		t.Fatalf("EXPLAIN docs got engine=%q route=%q, want document / parallel_projected_scan", docEngine, docRoute)
	}
	var gotTitle string
	if err := db.QueryRow(`SELECT title FROM docs WHERE views >= 15`).Scan(&gotTitle); err != nil || gotTitle != "world" {
		t.Fatalf("SELECT docs got %q err=%v, want world", gotTitle, err)
	}

	// 2. ENGINE = row (strict RowSchema with native TD1D types + PK + NOT NULL + BYTEA + JSON + VECTOR)
	if _, err := db.Exec(`CREATE TABLE users (
		id BIGINT PRIMARY KEY,
		uid UINT64 NOT NULL,
		name TEXT NOT NULL,
		score DOUBLE,
		active BOOL NOT NULL,
		payload BYTEA,
		meta JSON,
		emb VECTOR
	) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE users: %v", err)
	}
	rawBytes := []byte{0x00, 0x01, 0xfe, 0xff}
	vec := []float32{1.0, 0.5, 0.25, 0.0}
	if _, err := db.Exec(
		`INSERT INTO users (id, uid, name, score, active, payload, meta, emb) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		int64(101), int64(500), "Alice", 98.5, true, rawBytes, `{"tier":"gold"}`, vec,
	); err != nil {
		t.Fatalf("INSERT users: %v", err)
	}
	if _, err := db.Exec(
		`INSERT INTO users (id, uid, name, score, active) VALUES (?, ?, ?, NULL, ?)`,
		int64(102), int64(501), "Bob", false,
	); err != nil {
		t.Fatalf("INSERT users nullable: %v", err)
	}
	// Fail closed on NOT NULL violation in strict RowSchema.
	if _, err := db.Exec(`INSERT INTO users (id, uid, name, active) VALUES (103, 502, NULL, true)`); err == nil {
		t.Fatalf("expected NOT NULL failure on ENGINE = row")
	}
	// Fail closed on unknown column in strict RowSchema.
	if _, err := db.Exec(`INSERT INTO users (id, uid, name, active, unknown_col) VALUES (104, 503, 'Eve', true, 1)`); err == nil {
		t.Fatalf("expected unknown column failure on ENGINE = row")
	}

	var rowEngine, rowRoute, rowIdxs, rowPreds, rowNotes string
	if err := db.QueryRow(`EXPLAIN SELECT id, name, payload FROM users WHERE active = true`).Scan(&rowEngine, &rowRoute, &rowIdxs, &rowPreds, &rowNotes); err != nil {
		t.Fatalf("EXPLAIN users: %v", err)
	}
	if rowEngine != string(collections.EngineRow) || rowRoute != string(query.RouteParallelProjectedScan) {
		t.Fatalf("EXPLAIN users got engine=%q route=%q, want row / parallel_projected_scan", rowEngine, rowRoute)
	}
	var gotID int64
	var gotName string
	var gotPayload []byte
	if err := db.QueryRow(`SELECT id, name, payload FROM users WHERE active = true`).Scan(&gotID, &gotName, &gotPayload); err != nil {
		t.Fatalf("SELECT users: %v", err)
	}
	if gotID != 101 || gotName != "Alice" || !bytes.Equal(gotPayload, rawBytes) {
		t.Fatalf("SELECT users mismatch: id=%d name=%q payload=%x", gotID, gotName, gotPayload)
	}
	// UPDATE and DELETE on ENGINE = row.
	if _, err := db.Exec(`UPDATE users SET score = 99.5 WHERE id = 101`); err != nil {
		t.Fatalf("UPDATE users: %v", err)
	}
	var gotScore float64
	if err := db.QueryRow(`SELECT score FROM users WHERE id = 101`).Scan(&gotScore); err != nil || gotScore != 99.5 {
		t.Fatalf("SELECT updated score got %v err=%v, want 99.5", gotScore, err)
	}
	if _, err := db.Exec(`DELETE FROM users WHERE id = 102`); err != nil {
		t.Fatalf("DELETE users: %v", err)
	}

	// 3. ENGINE = column
	if _, err := db.Exec(`CREATE TABLE metrics (
		dept TEXT NOT NULL,
		salary BIGINT NOT NULL
	) ENGINE = column WITH (sort_key = 'dept', retained_payload = 'non-column')`); err != nil {
		t.Fatalf("CREATE TABLE metrics: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO metrics (_id, dept, salary) VALUES ('m1', 'eng', 100), ('m2', 'eng', 200), ('m3', 'sales', 80)`); err != nil {
		t.Fatalf("INSERT metrics: %v", err)
	}
	var colEngine, colRoute, colIdxs, colPreds, colNotes string
	if err := db.QueryRow(`EXPLAIN SELECT dept, MAX(salary) FROM metrics GROUP BY dept`).Scan(&colEngine, &colRoute, &colIdxs, &colPreds, &colNotes); err != nil {
		t.Fatalf("EXPLAIN metrics: %v", err)
	}
	if colEngine != string(collections.EngineColumn) || colRoute != string(query.RouteColumnSidecar) {
		t.Fatalf("EXPLAIN metrics got engine=%q route=%q, want column / column_sidecar", colEngine, colRoute)
	}
	var mDept string
	var mCnt, mSum int64
	if err := db.QueryRow(`SELECT dept, COUNT(*), SUM(salary) FROM metrics WHERE dept = 'eng' GROUP BY dept`).Scan(&mDept, &mCnt, &mSum); err != nil {
		t.Fatalf("SELECT metrics: %v", err)
	}
	if mDept != "eng" || mCnt != 2 || mSum != 300 {
		t.Fatalf("SELECT metrics got (%q, %d, %d), want (eng, 2, 300)", mDept, mCnt, mSum)
	}

	// 4. ENGINE = hybrid (row-primary + RowSchema + projected column sidecars)
	if _, err := db.Exec(`CREATE TABLE events (
		id BIGINT PRIMARY KEY,
		dept TEXT NOT NULL,
		amount BIGINT NOT NULL,
		extra JSON
	) ENGINE = hybrid WITH (columns = 'dept,amount')`); err != nil {
		t.Fatalf("CREATE TABLE events: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO events (id, dept, amount, extra) VALUES (1, 'ops', 40, '{"region":"us"}'), (2, 'ops', 60, '{"region":"eu"}')`); err != nil {
		t.Fatalf("INSERT events: %v", err)
	}
	var hybEngine, hybRoute, hybIdxs, hybPreds, hybNotes string
	if err := db.QueryRow(`EXPLAIN SELECT dept, MAX(amount) FROM events GROUP BY dept`).Scan(&hybEngine, &hybRoute, &hybIdxs, &hybPreds, &hybNotes); err != nil {
		t.Fatalf("EXPLAIN events: %v", err)
	}
	if hybEngine != string(collections.EngineHybrid) || hybRoute != string(query.RouteColumnSidecar) {
		t.Fatalf("EXPLAIN events got engine=%q route=%q, want hybrid / column_sidecar", hybEngine, hybRoute)
	}
	var hDept string
	var hSum int64
	if err := db.QueryRow(`SELECT dept, SUM(amount) FROM events GROUP BY dept`).Scan(&hDept, &hSum); err != nil || hDept != "ops" || hSum != 100 {
		t.Fatalf("SELECT events got (%q, %d) err=%v, want (ops, 100)", hDept, hSum, err)
	}

	// 5. ENGINE = vector (with atomic initial vector index under Command WAL)
	if _, err := db.Exec(`CREATE TABLE embeddings ENGINE = vector WITH (vector_field = 'emb', vector_dim = 4, metric = 'cosine')`); err != nil {
		t.Fatalf("CREATE TABLE embeddings: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO embeddings (_id, label, emb) VALUES (?, ?, ?), (?, ?, ?)`,
		"v1", "a", []float32{1, 0, 0, 0},
		"v2", "b", []float32{0, 1, 0, 0},
	); err != nil {
		t.Fatalf("INSERT embeddings: %v", err)
	}
	var vecEngine, vecRoute, vecIdxs, vecPreds, vecNotes string
	if err := db.QueryRow(`EXPLAIN SELECT _id, VECTOR_DISTANCE(emb, ?) AS dist FROM embeddings ORDER BY dist ASC LIMIT 1`, []float32{1, 0, 0, 0}).Scan(&vecEngine, &vecRoute, &vecIdxs, &vecPreds, &vecNotes); err != nil {
		t.Fatalf("EXPLAIN embeddings: %v", err)
	}
	if vecEngine != string(collections.EngineVector) || vecRoute != string(query.RouteVectorFilteredANN) {
		t.Fatalf("EXPLAIN embeddings got engine=%q route=%q, want vector / vector_filtered_ann", vecEngine, vecRoute)
	}
	var topID string
	var topDist float64
	if err := db.QueryRow(`SELECT _id, VECTOR_DISTANCE(emb, ?) AS dist FROM embeddings ORDER BY dist ASC LIMIT 1`, []float32{1, 0, 0, 0}).Scan(&topID, &topDist); err != nil || topID != "v1" {
		t.Fatalf("SELECT embeddings got (%q, %v) err=%v, want v1", topID, topDist, err)
	}

	// 6. SHOW TABLES sorted & exact metadata across all 5 engines.
	tables := queryShowTables(t, db)
	want := []showTableRow{
		{name: "docs", engine: "document", primaryLayout: "row", documentFormat: "template-v1", hasColumnSidecars: false, indexCount: 0},
		{name: "embeddings", engine: "vector", primaryLayout: "row", documentFormat: "json", hasColumnSidecars: false, indexCount: 1},
		{name: "events", engine: "hybrid", primaryLayout: "row", documentFormat: "template-v1", hasColumnSidecars: true, indexCount: 0},
		{name: "metrics", engine: "column", primaryLayout: "column_shredded", documentFormat: "json", hasColumnSidecars: false, indexCount: 0},
		{name: "users", engine: "row", primaryLayout: "row", documentFormat: "template-v1", hasColumnSidecars: false, indexCount: 0},
	}
	if len(tables) != len(want) {
		t.Fatalf("SHOW TABLES len=%d (%+v), want %d (%+v)", len(tables), tables, len(want), want)
	}
	for i := range want {
		if tables[i] != want[i] {
			t.Fatalf("SHOW TABLES[%d] = %+v, want %+v", i, tables[i], want[i])
		}
	}

	// 7. DROP TABLE and DROP TABLE IF EXISTS.
	if _, err := db.Exec(`DROP TABLE docs`); err != nil {
		t.Fatalf("DROP TABLE docs: %v", err)
	}
	if _, err := db.Exec(`DROP TABLE docs`); err == nil {
		t.Fatalf("expected error dropping missing table without IF EXISTS")
	}
	if _, err := db.Exec(`DROP TABLE IF EXISTS docs`); err != nil {
		t.Fatalf("DROP TABLE IF EXISTS docs: %v", err)
	}
	if got := len(queryShowTables(t, db)); got != 4 {
		t.Fatalf("SHOW TABLES after DROP len=%d, want 4", got)
	}
}

func TestSQLDDLCreateIndexesAndReopenPersistence(t *testing.T) {
	dir := t.TempDir()
	mgr, cleanup := openNonWALBackendTestManager(t, dir)
	db := tdbsql.OpenDB(mgr)

	// Create document + row + vector tables and B-Tree, UNIQUE, TEXT, and VECTOR indexes.
	if _, err := db.Exec(`CREATE TABLE catalog ENGINE = document WITH (document_format = 'json')`); err != nil {
		t.Fatalf("CREATE TABLE catalog: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE IF NOT EXISTS catalog ENGINE = document WITH (document_format = 'json')`); err != nil {
		t.Fatalf("CREATE TABLE IF NOT EXISTS catalog: %v", err)
	}
	if _, err := db.Exec(`CREATE UNIQUE INDEX idx_sku ON catalog (sku ASC)`); err != nil {
		t.Fatalf("CREATE UNIQUE INDEX: %v", err)
	}
	if _, err := db.Exec(`CREATE UNIQUE INDEX IF NOT EXISTS idx_sku ON catalog (sku ASC)`); err != nil {
		t.Fatalf("CREATE UNIQUE INDEX IF NOT EXISTS: %v", err)
	}
	if _, err := db.Exec(`CREATE INDEX idx_cat_price ON catalog (category ASC, price DESC)`); err != nil {
		t.Fatalf("CREATE compound INDEX: %v", err)
	}
	if _, err := db.Exec(`CREATE TEXT INDEX idx_desc ON catalog (description) WITH (analyzer = 'simple')`); err != nil {
		t.Fatalf("CREATE TEXT INDEX: %v", err)
	}
	if _, err := db.Exec(`CREATE TEXT INDEX IF NOT EXISTS idx_desc ON catalog (description) WITH (analyzer = 'simple')`); err != nil {
		t.Fatalf("CREATE TEXT INDEX IF NOT EXISTS: %v", err)
	}
	if _, err := db.Exec(`CREATE VECTOR INDEX idx_emb ON catalog (emb) WITH (dimensions = 4, metric = 'cosine')`); err != nil {
		t.Fatalf("CREATE VECTOR INDEX: %v", err)
	}
	if _, err := db.Exec(`CREATE VECTOR INDEX IF NOT EXISTS idx_emb ON catalog (emb) WITH (dimensions = 4, metric = 'cosine')`); err != nil {
		t.Fatalf("CREATE VECTOR INDEX IF NOT EXISTS: %v", err)
	}

	// Duplicate index without IF NOT EXISTS must fail closed.
	if _, err := db.Exec(`CREATE INDEX idx_sku ON catalog (sku)`); err == nil {
		t.Fatalf("expected error on duplicate index without IF NOT EXISTS")
	}

	// Also create a strict row table to verify persistence across reopen.
	if _, err := db.Exec(`CREATE TABLE accounts (id BIGINT PRIMARY KEY, email TEXT NOT NULL) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE accounts: %v", err)
	}
	if _, err := db.Exec(`CREATE UNIQUE INDEX idx_email ON accounts (email)`); err != nil {
		t.Fatalf("CREATE UNIQUE INDEX on row table: %v", err)
	}

	// Insert rows and verify unique constraint + text search + vector search.
	if _, err := db.Exec(`INSERT INTO accounts (id, email) VALUES (1, 'a@example.com')`); err != nil {
		t.Fatalf("INSERT accounts 1: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO accounts (id, email) VALUES (2, 'a@example.com')`); err == nil {
		t.Fatalf("expected unique index violation on duplicate email")
	}
	if _, err := db.Exec(`INSERT INTO catalog (_id, sku, category, price, description, emb) VALUES (?, ?, ?, ?, ?, ?)`,
		"c1", "SKU-1", "books", 25, "embedded storage engine", []float32{1, 0, 0, 0},
	); err != nil {
		t.Fatalf("INSERT catalog: %v", err)
	}
	if err := mgr.FlushAll(); err != nil {
		t.Fatalf("FlushAll: %v", err)
	}

	// Verify SHOW TABLES reports index_count = 4 on catalog (2 B-tree + 1 text + 1 vector) and 1 on accounts.
	before := queryShowTables(t, db)
	if len(before) != 2 || before[0].name != "accounts" || before[0].indexCount != 1 || before[1].name != "catalog" || before[1].indexCount != 4 {
		t.Fatalf("SHOW TABLES before reopen = %+v", before)
	}

	_ = db.Close()
	cleanup()

	// Reopen from disk and verify tables, engines, indexes, and rows persist!
	mgr2, cleanup2 := openNonWALBackendTestManager(t, dir)
	defer cleanup2()
	db2 := tdbsql.OpenDB(mgr2)
	defer func() { _ = db2.Close() }()

	after := queryShowTables(t, db2)
	if len(after) != len(before) {
		t.Fatalf("SHOW TABLES after reopen len=%d, want %d", len(after), len(before))
	}
	for i := range before {
		if after[i] != before[i] {
			t.Fatalf("SHOW TABLES after reopen[%d] = %+v, want %+v", i, after[i], before[i])
		}
	}

	// Verify EXPLAIN uses the persisted text index and scalar index after reopen.
	var eng, route, idxs, preds, notes string
	if err := db2.QueryRow(`EXPLAIN SELECT _id, BM25_SCORE() FROM catalog WHERE MATCH(description, 'storage') LIMIT 1`).Scan(&eng, &route, &idxs, &preds, &notes); err != nil {
		t.Fatalf("EXPLAIN text after reopen: %v", err)
	}
	if eng != "document" || route != string(query.RouteTextBM25F) {
		t.Fatalf("EXPLAIN text after reopen got engine=%q route=%q", eng, route)
	}
	if err := db2.QueryRow(`EXPLAIN SELECT id FROM accounts WHERE email = 'a@example.com'`).Scan(&eng, &route, &idxs, &preds, &notes); err != nil {
		t.Fatalf("EXPLAIN row index after reopen: %v", err)
	}
	if eng != "row" || route != string(query.RouteIndexedRowScan) {
		t.Fatalf("EXPLAIN row index after reopen got engine=%q route=%q", eng, route)
	}
	var gotID int64
	if err := db2.QueryRow(`SELECT id FROM accounts WHERE email = 'a@example.com'`).Scan(&gotID); err != nil || gotID != 1 {
		t.Fatalf("SELECT persisted account got %d err=%v, want 1", gotID, err)
	}
}

func TestSQLDDLReopenPersistenceAllFiveEngines(t *testing.T) {
	dir := t.TempDir()
	mgr, cleanup := openCommandWALTestManager(t, dir)
	db := tdbsql.OpenDB(mgr)

	ddls := []string{
		`CREATE TABLE p_doc ENGINE = document`,
		`CREATE TABLE p_row (id BIGINT PRIMARY KEY, val TEXT NOT NULL) ENGINE = row`,
		`CREATE TABLE p_col (dept TEXT NOT NULL, cnt BIGINT NOT NULL) ENGINE = column`,
		`CREATE TABLE p_hyb (id BIGINT PRIMARY KEY, dept TEXT NOT NULL) ENGINE = hybrid`,
		`CREATE TABLE p_vec ENGINE = vector WITH (vector_field = 'emb', vector_dim = 4, metric = 'l2')`,
	}
	for _, stmt := range ddls {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatalf("exec %q: %v", stmt, err)
		}
	}
	before := queryShowTables(t, db)
	_ = db.Close()
	cleanup()

	d2, err := backenddb.Open(backenddb.Options{
		Dir:        dir,
		Durability: backenddb.DurabilityDurable,
	})
	if err != nil {
		t.Fatalf("reopen command-wal backend: %v", err)
	}
	mgr2 := collections.NewCollectionManager(d2)
	defer func() {
		_ = mgr2.Close()
		_ = d2.Close()
	}()
	db2 := tdbsql.OpenDB(mgr2)
	defer func() { _ = db2.Close() }()

	after := queryShowTables(t, db2)
	if len(after) != 5 {
		t.Fatalf("SHOW TABLES after reopen len=%d (%+v), want 5", len(after), after)
	}
	for i := range before {
		if after[i] != before[i] {
			t.Fatalf("reopen mismatch[%d]: got %+v, want %+v", i, after[i], before[i])
		}
	}
}

func TestSQLDDLFailClosedNegativeCases(t *testing.T) {
	t.Run("InvalidEnginesOptionsAndColumns", func(t *testing.T) {
		mgr, cleanup := openCommandWALTestManager(t, t.TempDir())
		defer cleanup()
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		badDDLs := []struct {
			name string
			sql  string
		}{
			{"engine_kv", `CREATE TABLE t1 ENGINE = kv`},
			{"engine_unknown", `CREATE TABLE t2 ENGINE = unknown_engine`},
			{"engine_empty_str", `CREATE TABLE t3 ENGINE = ''`},
			{"unknown_with_option", `CREATE TABLE t4 ENGINE = document WITH (bogus_opt = 'x')`},
			{"duplicate_with_option", `CREATE TABLE t5 ENGINE = document WITH (document_format = 'json', document_format = 'bson')`},
			{"column_missing_columns", `CREATE TABLE t6 ENGINE = column`},
			{"hybrid_missing_columns", `CREATE TABLE t7 ENGINE = hybrid`},
			{"column_full_retained_conflict", `CREATE TABLE t8 (dept TEXT NOT NULL) ENGINE = column WITH (retained_payload = 'full')`},
			{"hybrid_none_retained_conflict", `CREATE TABLE t9 (dept TEXT NOT NULL) ENGINE = hybrid WITH (retained_payload = 'none')`},
			{"document_with_columns_option_conflict", `CREATE TABLE t10 (id BIGINT) ENGINE = document WITH (columns = 'id')`},
			{"document_with_sort_key_conflict", `CREATE TABLE t11 ENGINE = document WITH (sort_key = 'id')`},
			{"row_with_metric_conflict", `CREATE TABLE t12 (id BIGINT) ENGINE = row WITH (metric = 'cosine')`},
			{"invalid_column_type", `CREATE TABLE t13 (x BOGUSTYPE) ENGINE = row`},
			{"unknown_columns_subset", `CREATE TABLE t14 (id BIGINT, dept TEXT NOT NULL) ENGINE = hybrid WITH (columns = 'missing_col')`},
			{"row_json_format_conflict", `CREATE TABLE t15 (id BIGINT) ENGINE = row WITH (document_format = 'json')`},
			{"drop_missing_table", `DROP TABLE does_not_exist`},
		}
		for _, tc := range badDDLs {
			t.Run(tc.name, func(t *testing.T) {
				if _, err := db.Exec(tc.sql); err == nil {
					t.Fatalf("expected error for %q, got nil", tc.sql)
				}
			})
		}
		if tables := queryShowTables(t, db); len(tables) != 0 {
			t.Fatalf("failed CREATE TABLE statements mutated catalog: %+v", tables)
		}

		// Duplicate CREATE TABLE without IF NOT EXISTS must fail closed.
		if _, err := db.Exec(`CREATE TABLE dup_tbl ENGINE = document`); err != nil {
			t.Fatalf("initial create: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE dup_tbl ENGINE = document`); err == nil {
			t.Fatalf("expected error on duplicate CREATE TABLE without IF NOT EXISTS")
		}
		if _, err := db.Exec(`CREATE TABLE IF NOT EXISTS dup_tbl ENGINE = document`); err != nil {
			t.Fatalf("CREATE TABLE IF NOT EXISTS should succeed: %v", err)
		}

		// Unsupported DDL still returns ErrUnsupportedSQL.
		for _, unsup := range []string{
			`ALTER TABLE dup_tbl RENAME TO x`,
			`DROP INDEX CONCURRENTLY idx_a, idx_b`,
			`SHOW DATABASES`,
		} {
			if _, err := tdbsql.ParseUncached(unsup); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
				t.Fatalf("ParseUncached(%q) err=%v, want ErrUnsupportedSQL", unsup, err)
			}
		}

		// Read-only transaction rejects DDL writes but permits SHOW TABLES.
		tx, err := db.BeginTx(context.Background(), &stdsql.TxOptions{ReadOnly: true})
		if err != nil {
			t.Fatalf("BeginTx(ReadOnly): %v", err)
		}
		defer func() { _ = tx.Rollback() }()
		if _, err := tx.Exec(`CREATE TABLE ro_fail ENGINE = document`); !errors.Is(err, tdbsql.ErrTransactionsUnsupported) {
			t.Fatalf("CREATE TABLE in read-only tx err=%v, want ErrTransactionsUnsupported", err)
		}
		rows, err := tx.Query(`SHOW TABLES`)
		if err != nil {
			t.Fatalf("SHOW TABLES in read-only tx: %v", err)
		}
		_ = rows.Close()
	})

	t.Run("ColumnAndHybridWithoutCommandWALFailClosed", func(t *testing.T) {
		// 1. Durable backend WITHOUT Command WAL v1.
		mgrNoWAL, cleanupNoWAL := openNonWALBackendTestManager(t, t.TempDir())
		defer cleanupNoWAL()
		dbNoWAL := tdbsql.OpenDB(mgrNoWAL)
		defer func() { _ = dbNoWAL.Close() }()

		for _, q := range []string{
			`CREATE TABLE col_nowal (dept TEXT NOT NULL, v BIGINT NOT NULL) ENGINE = column`,
			`CREATE TABLE hyb_nowal (id BIGINT PRIMARY KEY, dept TEXT NOT NULL) ENGINE = hybrid`,
		} {
			_, err := dbNoWAL.Exec(q)
			if err == nil {
				t.Fatalf("expected Command WAL error for %q on non-WAL backend, got nil", q)
			}
			if !strings.Contains(strings.ToLower(err.Error()), "command wal") && !errors.Is(err, backenddb.ErrCommandWALRejected) {
				t.Fatalf("expected clear Command WAL error for %q, got %v", q, err)
			}
		}
		if tables := queryShowTables(t, dbNoWAL); len(tables) != 0 {
			t.Fatalf("failed non-WAL column/hybrid creates left stale tables: %+v", tables)
		}

		// 2. Fast (wal_off_relaxed) backend WITHOUT Command WAL.
		opts := treedb.OptionsFor(treedb.ProfileFast, t.TempDir())
		opts.BackgroundCheckpointInterval = -1
		opts.BackgroundCheckpointIdleDuration = -1
		dFast, cleanupFast, err := treedb.OpenBackendWithCachedLeafLog(opts)
		if err != nil {
			t.Fatalf("open fast backend: %v", err)
		}
		mgrFast := collections.NewCollectionManager(dFast)
		defer func() {
			_ = mgrFast.Close()
			_ = cleanupFast()
		}()
		dbFast := tdbsql.OpenDB(mgrFast)
		defer func() { _ = dbFast.Close() }()

		for _, q := range []string{
			`CREATE TABLE col_fast (dept TEXT NOT NULL) ENGINE = column`,
			`CREATE TABLE hyb_fast (dept TEXT NOT NULL) ENGINE = hybrid`,
			`CREATE TABLE col_fast_relaxed (dept TEXT NOT NULL) ENGINE = column WITH (profile_support = 'benchmark-relaxed')`,
		} {
			if _, err := dbFast.Exec(q); err == nil {
				t.Fatalf("expected error for %q on ProfileFast backend, got nil", q)
			}
		}
		if tables := queryShowTables(t, dbFast); len(tables) != 0 {
			t.Fatalf("failed fast-profile creates left stale tables: %+v", tables)
		}
	})
}

func TestSQLDDLParseCacheZeroAllocs(t *testing.T) {
	cache := tdbsql.NewParseCache(256)
	stmts := []string{
		`CREATE TABLE IF NOT EXISTS users (id BIGINT PRIMARY KEY, name TEXT NOT NULL, emb VECTOR(128)) ENGINE = row WITH (document_format = 'template-v1')`,
		`DROP TABLE IF EXISTS users`,
		`CREATE UNIQUE INDEX IF NOT EXISTS idx_u ON users (name ASC, id DESC)`,
		`CREATE TEXT INDEX idx_t ON docs (body) WITH (analyzer = 'simple')`,
		`CREATE VECTOR INDEX idx_v ON vecs (emb) WITH (dimensions = 128, metric = 'cosine')`,
		`SHOW TABLES`,
	}
	for _, q := range stmts {
		if _, err := cache.Parse(q); err != nil {
			t.Fatalf("initial parse %q: %v", q, err)
		}
		allocs := testing.AllocsPerRun(200, func() {
			s, err := cache.Parse(q)
			if err != nil || s == nil {
				t.Fatalf("cached parse %q failed: %v", q, err)
			}
		})
		if allocs != 0 {
			t.Fatalf("parse cache hit for %q allocated %.2f allocs/op, want 0", q, allocs)
		}
	}
}

func BenchmarkSQLParseCacheHit(b *testing.B) {
	cache := tdbsql.NewParseCache(256)
	queries := []struct {
		name string
		sql  string
	}{
		{
			name: "Select",
			sql:  `SELECT dept, COUNT(*) AS cnt, SUM(salary) AS total FROM emps WHERE status = $1 GROUP BY dept ORDER BY total DESC LIMIT 20`,
		},
		{
			name: "CreateTable",
			sql:  `CREATE TABLE IF NOT EXISTS users (id BIGINT PRIMARY KEY, dept TEXT NOT NULL, salary BIGINT NOT NULL) ENGINE = hybrid WITH (sort_key = 'dept')`,
		},
		{
			name: "ShowTables",
			sql:  `SHOW TABLES`,
		},
	}
	for _, tc := range queries {
		b.Run(tc.name, func(b *testing.B) {
			if _, err := cache.Parse(tc.sql); err != nil {
				b.Fatalf("warm parse: %v", err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				s, err := cache.Parse(tc.sql)
				if err != nil || s == nil {
					b.Fatalf("cache.Parse: %v", err)
				}
			}
		})
	}
}

func TestSQLDDLTypeAliasesDefaultEnginesAndDSN(t *testing.T) {
	// 1. Default omitted ENGINE + type aliases + tuple WITH options + vector column auto-index.
	mgr, cleanup := openCommandWALTestManager(t, t.TempDir())
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE default_doc`); err != nil {
		t.Fatalf("CREATE TABLE default_doc: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE default_row (
		id INTEGER PRIMARY KEY,
		u UBIGINT NOT NULL,
		f DOUBLE PRECISION,
		b BOOLEAN NOT NULL,
		s VARCHAR(64) NOT NULL,
		raw BLOB,
		j JSONB,
		v VECTOR
	)`); err != nil {
		t.Fatalf("CREATE TABLE default_row: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE hybrid_f32_alias (
		id INTEGER PRIMARY KEY,
		v FLOAT32[4] NOT NULL
	) ENGINE = hybrid`); err != nil {
		t.Fatalf("CREATE TABLE default_row: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE col_tuple (
		dept VARCHAR(32) NOT NULL,
		salary INT8 NOT NULL
	) ENGINE = column WITH (sort_key = (dept ASC, salary DESC), retained_payload = 'none')`); err != nil {
		t.Fatalf("CREATE TABLE col_tuple: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE vec_typed (
		tag TEXT NOT NULL,
		emb VECTOR(4) NOT NULL
	) ENGINE = vector WITH (metric = 'cosine')`); err != nil {
		t.Fatalf("CREATE TABLE vec_typed: %v", err)
	}

	tables := queryShowTables(t, db)
	byName := make(map[string]showTableRow, len(tables))
	for _, r := range tables {
		byName[r.name] = r
	}
	if byName["default_doc"].engine != "document" {
		t.Fatalf("default_doc engine=%q, want document", byName["default_doc"].engine)
	}
	if byName["default_row"].engine != "row" {
		t.Fatalf("default_row engine=%q, want row", byName["default_row"].engine)
	}
	if byName["col_tuple"].engine != "column" || byName["col_tuple"].primaryLayout != "column_shredded" {
		t.Fatalf("col_tuple=%+v, want column/column_shredded", byName["col_tuple"])
	}
	if byName["vec_typed"].engine != "vector" || !byName["vec_typed"].hasColumnSidecars || byName["vec_typed"].indexCount != 1 {
		t.Fatalf("vec_typed=%+v, want vector with sidecars & 1 index", byName["vec_typed"])
	}

	// 2. Dotted field index + code text analyzer options on non-WAL DB.
	mgrIdx, cleanupIdx := openNonWALBackendTestManager(t, t.TempDir())
	defer cleanupIdx()
	dbIdx := tdbsql.OpenDB(mgrIdx)
	defer func() { _ = dbIdx.Close() }()

	if _, err := dbIdx.Exec(`CREATE TABLE articles ENGINE = document`); err != nil {
		t.Fatalf("CREATE TABLE articles: %v", err)
	}
	if _, err := dbIdx.Exec(`CREATE INDEX idx_author_country ON articles (author.country ASC)`); err != nil {
		t.Fatalf("CREATE dotted INDEX: %v", err)
	}
	if _, err := dbIdx.Exec(`CREATE TEXT INDEX idx_code ON articles (snippet) WITH (analyzer = 'code', store_positions = true, store_offsets = true)`); err != nil {
		t.Fatalf("CREATE code TEXT INDEX: %v", err)
	}
	idxTables := queryShowTables(t, dbIdx)
	if len(idxTables) != 1 || idxTables[0].indexCount != 2 {
		t.Fatalf("articles SHOW TABLES=%+v, want index_count=2", idxTables)
	}

	// 3. End-to-end standard sql.Open("treedb", dir) DSN DDL lifecycle.
	dsnDB, err := stdsql.Open("treedb", t.TempDir())
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	defer func() { _ = dsnDB.Close() }()
	if _, err := dsnDB.Exec(`CREATE TABLE items (id BIGINT PRIMARY KEY, name TEXT NOT NULL) ENGINE = row`); err != nil {
		t.Fatalf("DSN CREATE TABLE: %v", err)
	}
	if _, err := dsnDB.Exec(`INSERT INTO items (id, name) VALUES (7, 'widget')`); err != nil {
		t.Fatalf("DSN INSERT: %v", err)
	}
	var itemName string
	if err := dsnDB.QueryRow(`SELECT name FROM items WHERE id = 7`).Scan(&itemName); err != nil || itemName != "widget" {
		t.Fatalf("DSN SELECT got %q err=%v, want widget", itemName, err)
	}
}

func TestSQLDDLRowSchemaDeclaredIDAndPrimaryKeyUniqueness(t *testing.T) {
	mgr, cleanup := openNonWALBackendTestManager(t, t.TempDir())
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// 1. Declared _id PRIMARY KEY column in RowSchema.
	if _, err := db.Exec(`CREATE TABLE a (_id TEXT PRIMARY KEY, n INT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE a: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO a (_id, n) VALUES ('k1', 1)`); err != nil {
		t.Fatalf("INSERT into a with declared _id PK: %v", err)
	}
	var gotID string
	var gotN int64
	if err := db.QueryRow(`SELECT _id, n FROM a WHERE _id = 'k1'`).Scan(&gotID, &gotN); err != nil {
		t.Fatalf("SELECT from a: %v", err)
	}
	if gotID != "k1" || gotN != 1 {
		t.Fatalf("SELECT from a got (%q, %d), want (k1, 1)", gotID, gotN)
	}
	colA, err := mgr.OpenCollection("a")
	if err != nil {
		t.Fatalf("OpenCollection(a): %v", err)
	}
	rowA, found, err := colA.GetRow([]byte("k1"), nil)
	if err != nil || !found {
		t.Fatalf("GetRow(a, k1): found=%t err=%v", found, err)
	}
	if len(rowA) != 2 || rowA[0].IsNull || rowA[0].String != "k1" || rowA[1].Int64 != 1 {
		t.Fatalf("GetRow(a, k1) got %+v, want [k1, 1]", rowA)
	}
	if _, err := db.Exec(`INSERT INTO a (n) VALUES (2)`); err == nil {
		t.Fatalf("expected error when omitting NOT NULL _id PK column")
	}

	// 2. Declared nullable _id column in RowSchema.
	if _, err := db.Exec(`CREATE TABLE a_null (_id TEXT, n INT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE a_null: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO a_null (_id, n) VALUES ('k2', 7)`); err != nil {
		t.Fatalf("INSERT into a_null with non-null _id: %v", err)
	}
	colANull, err := mgr.OpenCollection("a_null")
	if err != nil {
		t.Fatalf("OpenCollection(a_null): %v", err)
	}
	rowANull, found, err := colANull.GetRow([]byte("k2"), nil)
	if err != nil || !found {
		t.Fatalf("GetRow(a_null, k2): found=%t err=%v", found, err)
	}
	if len(rowANull) != 2 || rowANull[0].IsNull || rowANull[0].String != "k2" || rowANull[1].Int64 != 7 {
		t.Fatalf("GetRow(a_null, k2) got %+v, want [k2, 7]", rowANull)
	}
	if _, err := db.Exec(`INSERT INTO a_null (_id, n) VALUES (NULL, 8)`); err == nil {
		t.Fatalf("expected fail-closed error when inserting NULL _id without another PK")
	}

	// 3. Explicit _id cannot bypass PRIMARY KEY uniqueness on a separate PK column.
	if _, err := db.Exec(`CREATE TABLE b (id INT PRIMARY KEY, n INT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE b: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO b (_id, id, n) VALUES ('a', 1, 1), ('b', 1, 2)`); err == nil {
		t.Fatalf("expected fail-closed error when explicit _id conflicts with PRIMARY KEY")
	}
	pkOneID, err := tdbsql.EncodeRowPrimaryKeyID(
		collections.RowColumnDef{Name: "id", Type: collections.RowColInt64, PrimaryKey: true},
		collections.RowInt64(1),
	)
	if err != nil {
		t.Fatalf("EncodeRowPrimaryKeyID(1): %v", err)
	}
	if _, err := db.Exec(`INSERT INTO b (_id, id, n) VALUES ($1, 1, 10)`, string(pkOneID)); err != nil {
		t.Fatalf("INSERT into b with matching explicit _id: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO b (_id, id, n) VALUES ($1, 1, 20)`, string(pkOneID)); err == nil {
		t.Fatalf("expected duplicate PK error on matching explicit _id")
	}
	if _, err := db.Exec(`INSERT INTO b (id, n) VALUES (1, 30)`); err == nil {
		t.Fatalf("expected duplicate PK error on implicit _id")
	}
	var count int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM b`).Scan(&count); err != nil || count != 1 {
		t.Fatalf("SELECT COUNT(*) FROM b got %d err=%v, want 1", count, err)
	}
}

func TestSQLDDLRowSchemaTypedUpdateAndNilVectorParam(t *testing.T) {
	mgr, cleanup := openNonWALBackendTestManager(t, t.TempDir())
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE u (
		id BIGINT PRIMARY KEY,
		uid UINT64 NOT NULL,
		name TEXT NOT NULL,
		payload BYTEA,
		meta JSON,
		emb VECTOR,
		emb_req VECTOR NOT NULL
	) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE u: %v", err)
	}

	var nilVec []float32
	initVec := []float32{1, 0, 0, 0}
	if _, err := db.Exec(
		`INSERT INTO u (id, uid, name, payload, meta, emb, emb_req) VALUES (?, ?, ?, ?, ?, ?, ?)`,
		int64(1), int64(10), "Alice", []byte{0xaa, 0xbb}, `{"tier":"silver"}`, nilVec, initVec,
	); err != nil {
		t.Fatalf("INSERT with nil []float32 on nullable VECTOR column: %v", err)
	}
	// Typed []float32(nil) on NOT NULL VECTOR column must fail closed.
	if _, err := db.Exec(
		`INSERT INTO u (id, uid, name, emb_req) VALUES (?, ?, ?, ?)`,
		int64(2), int64(20), "Bob", nilVec,
	); err == nil {
		t.Fatalf("expected NOT NULL error for []float32(nil) on NOT NULL VECTOR column")
	}

	col, err := mgr.OpenCollection("u")
	if err != nil {
		t.Fatalf("OpenCollection(u): %v", err)
	}
	uID1, err := tdbsql.EncodeRowPrimaryKeyID(
		collections.RowColumnDef{Name: "id", Type: collections.RowColInt64, PrimaryKey: true},
		collections.RowInt64(1),
	)
	if err != nil {
		t.Fatalf("EncodeRowPrimaryKeyID(1): %v", err)
	}
	row, found, err := col.GetRow(uID1, nil)
	if err != nil || !found {
		t.Fatalf("GetRow(1): found=%t err=%v", found, err)
	}
	if !row[5].IsNull {
		t.Fatalf("expected nullable emb column to be NULL after []float32(nil) insert, got %+v", row[5])
	}

	// UPDATE BYTEA via raw []byte param.
	newBytes := []byte{0x01, 0x02, 0x03, 0xff}
	if _, err := db.Exec(`UPDATE u SET payload = ? WHERE id = 1`, newBytes); err != nil {
		t.Fatalf("UPDATE BYTEA raw bytes: %v", err)
	}
	row, _, err = col.GetRow(uID1, nil)
	if err != nil {
		t.Fatalf("GetRow after BYTEA raw update: %v", err)
	}
	if row[3].IsNull || !bytes.Equal(row[3].Bytes, newBytes) {
		t.Fatalf("BYTEA raw update got %+v, want %x", row[3], newBytes)
	}

	// UPDATE BYTEA via valid base64 string.
	if _, err := db.Exec(`UPDATE u SET payload = 'AQID' WHERE id = 1`); err != nil {
		t.Fatalf("UPDATE BYTEA base64 string: %v", err)
	}
	row, _, err = col.GetRow(uID1, nil)
	if err != nil {
		t.Fatalf("GetRow after BYTEA base64 update: %v", err)
	}
	if row[3].IsNull || !bytes.Equal(row[3].Bytes, []byte{1, 2, 3}) {
		t.Fatalf("BYTEA base64 update got %+v, want 010203", row[3])
	}

	// UPDATE BYTEA via invalid base64 string must fail closed.
	if _, err := db.Exec(`UPDATE u SET payload = '!!!not-base64!!!' WHERE id = 1`); err == nil {
		t.Fatalf("expected error on UPDATE BYTEA with invalid base64 string")
	}

	// UPDATE JSON with valid JSON object must store structured TD1D value (not escaped string).
	if _, err := db.Exec(`UPDATE u SET meta = '{"tier":"platinum","n":42}' WHERE id = 1`); err != nil {
		t.Fatalf("UPDATE JSON valid object: %v", err)
	}
	var gotTier string
	if err := db.QueryRow(`SELECT meta->>'tier' FROM u WHERE id = 1`).Scan(&gotTier); err != nil || gotTier != "platinum" {
		t.Fatalf("SELECT meta->>tier after JSON UPDATE got %q err=%v, want platinum", gotTier, err)
	}

	// UPDATE JSON with invalid JSON must fail closed.
	if _, err := db.Exec(`UPDATE u SET meta = '{bad json' WHERE id = 1`); err == nil {
		t.Fatalf("expected error on UPDATE JSON with invalid JSON")
	}

	// UPDATE VECTOR with []float32 param, then with []float32(nil) on nullable vs NOT NULL.
	updVec := []float32{0.25, 0.5, 0.75, 1.0}
	if _, err := db.Exec(`UPDATE u SET emb = ? WHERE id = 1`, updVec); err != nil {
		t.Fatalf("UPDATE VECTOR with []float32: %v", err)
	}
	row, _, err = col.GetRow(uID1, nil)
	if err != nil {
		t.Fatalf("GetRow after VECTOR update: %v", err)
	}
	if row[5].IsNull || len(row[5].Float32Vector) != 4 || row[5].Float32Vector[0] != 0.25 || row[5].Float32Vector[3] != 1.0 {
		t.Fatalf("VECTOR update got %+v, want %v", row[5], updVec)
	}
	if _, err := db.Exec(`UPDATE u SET emb = ? WHERE id = 1`, nilVec); err != nil {
		t.Fatalf("UPDATE nullable VECTOR with []float32(nil): %v", err)
	}
	row, _, err = col.GetRow(uID1, nil)
	if err != nil {
		t.Fatalf("GetRow after VECTOR nil update: %v", err)
	}
	if !row[5].IsNull {
		t.Fatalf("expected emb to be NULL after []float32(nil) UPDATE, got %+v", row[5])
	}
	if _, err := db.Exec(`UPDATE u SET emb_req = ? WHERE id = 1`, nilVec); err == nil {
		t.Fatalf("expected NOT NULL error on UPDATE NOT NULL VECTOR with []float32(nil)")
	}

	// UPDATE UINT64 via WHERE id = 1 succeeds, negative fails closed.
	if _, err := db.Exec(`UPDATE u SET uid = 999 WHERE id = 1`); err != nil {
		t.Fatalf("UPDATE UINT64 positive: %v", err)
	}
	row, _, err = col.GetRow(uID1, nil)
	if err != nil {
		t.Fatalf("GetRow after UINT64 update: %v", err)
	}
	if row[1].IsNull || row[1].Uint64 != 999 {
		t.Fatalf("UINT64 update got %+v, want 999", row[1])
	}
	if _, err := db.Exec(`UPDATE u SET uid = -1 WHERE id = 1`); err == nil {
		t.Fatalf("expected error on UPDATE UINT64 with negative value")
	}

	// UPDATE NOT NULL violation, unknown column, and PRIMARY KEY mutation fail closed.
	if _, err := db.Exec(`UPDATE u SET name = NULL WHERE id = 1`); err == nil {
		t.Fatalf("expected NOT NULL error on UPDATE name = NULL")
	}
	if _, err := db.Exec(`UPDATE u SET unknown_col = 1 WHERE _id = '1'`); err == nil {
		t.Fatalf("expected unknown column error on UPDATE unknown_col")
	}
	if _, err := db.Exec(`UPDATE u SET _id = '999' WHERE _id = '1'`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("expected ErrUnsupportedSQL on _id UPDATE, got %v", err)
	}
}

func TestSQLDDLCreateVectorIndexAutoInferDimensions(t *testing.T) {
	// End-to-end CREATE VECTOR INDEX without WITH (dimensions = ...) on both
	// ENGINE = hybrid (projected column sidecars) and ENGINE = vector tables.
	mgr, cleanup := openNonWALBackendTestManager(t, t.TempDir())
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	createTypedVectorMeta := func(rawJSON string) {
		t.Helper()
		var meta collections.CollectionMeta
		if err := json.Unmarshal([]byte(rawJSON), &meta); err != nil {
			t.Fatalf("unmarshal meta: %v", err)
		}
		if _, err := mgr.CreateCollection(&meta); err != nil {
			t.Fatalf("CreateCollection(%s): %v", meta.Name, err)
		}
	}

	createTypedVectorMeta(`{
		"name": "hyb_vec",
		"options": {
			"engine": "hybrid",
			"document_format": "template-v1",
			"primary_layout": "row",
			"column_sidecars": {
				"columns": [
					{"name": "label", "path": "label", "value_type": "string", "dictionary": true},
					{"name": "emb", "path": "emb", "value_type": "float32_vector", "vector_dims": 4}
				]
			}
		}
	}`)
	if _, err := db.Exec(`CREATE VECTOR INDEX idx_hyb_emb ON hyb_vec (emb)`); err != nil {
		t.Fatalf("CREATE VECTOR INDEX without dimensions on ENGINE = hybrid: %v", err)
	}
	colHyb, err := mgr.OpenCollection("hyb_vec")
	if err != nil {
		t.Fatalf("OpenCollection(hyb_vec): %v", err)
	}
	if got := colHyb.Meta().VectorIndexes; len(got) != 1 || got[0].Dimensions != 4 {
		t.Fatalf("hyb_vec VectorIndexes=%+v, want 1 index with Dimensions=4", got)
	}

	createTypedVectorMeta(`{
		"name": "vec_only",
		"options": {
			"engine": "vector",
			"document_format": "json",
			"primary_layout": "row",
			"column_sidecars": {
				"columns": [
					{"name": "label", "path": "label", "value_type": "string", "dictionary": true},
					{"name": "emb", "path": "emb", "value_type": "float32_vector", "vector_dims": 4}
				]
			}
		}
	}`)
	if _, err := db.Exec(`CREATE VECTOR INDEX idx_vec_emb ON vec_only (emb)`); err != nil {
		t.Fatalf("CREATE VECTOR INDEX without dimensions on ENGINE = vector: %v", err)
	}
	colVec, err := mgr.OpenCollection("vec_only")
	if err != nil {
		t.Fatalf("OpenCollection(vec_only): %v", err)
	}
	if got := colVec.Meta().VectorIndexes; len(got) != 1 || got[0].Dimensions != 4 {
		t.Fatalf("vec_only VectorIndexes=%+v, want 1 index with Dimensions=4", got)
	}

	// Also verify SQL-created ENGINE = hybrid and ENGINE = vector tables expose
	// VectorDims=4 through ResolveTypedStorageLayout for dimension auto-inference.
	mgrWAL, cleanupWAL := openCommandWALTestManager(t, t.TempDir())
	defer cleanupWAL()
	dbWAL := tdbsql.OpenDB(mgrWAL)
	defer func() { _ = dbWAL.Close() }()

	if _, err := dbWAL.Exec(`CREATE TABLE hyb_sql (id BIGINT PRIMARY KEY, label TEXT NOT NULL, emb VECTOR(4) NOT NULL) ENGINE = hybrid`); err != nil {
		t.Fatalf("CREATE TABLE hyb_sql: %v", err)
	}
	if _, err := dbWAL.Exec(`CREATE TABLE vec_sql (label TEXT NOT NULL, emb VECTOR(4) NOT NULL) ENGINE = vector`); err != nil {
		t.Fatalf("CREATE TABLE vec_sql: %v", err)
	}
	for _, tbl := range []string{"hyb_sql", "vec_sql"} {
		c, err := mgrWAL.OpenCollection(tbl)
		if err != nil {
			t.Fatalf("OpenCollection(%s): %v", tbl, err)
		}
		layout, err := collections.ResolveTypedStorageLayout(c.Meta())
		if err != nil {
			t.Fatalf("ResolveTypedStorageLayout(%s): %v", tbl, err)
		}
		foundDims := 0
		for _, f := range layout.Fields {
			if f.Name == "emb" {
				foundDims = f.VectorDims
			}
		}
		if foundDims != 4 {
			t.Fatalf("%s ResolveTypedStorageLayout emb VectorDims=%d, want 4", tbl, foundDims)
		}
	}
}

func TestSQLDDLReviewValidationGapsFailClosed(t *testing.T) {
	mgr, cleanup := openCommandWALTestManager(t, t.TempDir())
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// PRIMARY KEY rejected on engines/formats without RowSchema and on JSON/VECTOR columns.
	badCreateCases := []struct {
		name string
		sql  string
	}{
		{"pk_on_column", `CREATE TABLE bad_pk_col (id BIGINT PRIMARY KEY, dept TEXT) ENGINE = column`},
		{"pk_on_vector", `CREATE TABLE bad_pk_vec (id BIGINT PRIMARY KEY, emb VECTOR(4)) ENGINE = vector`},
		{"pk_on_hybrid_json", `CREATE TABLE bad_pk_hyb (id BIGINT PRIMARY KEY, dept TEXT) ENGINE = hybrid WITH (document_format = 'json')`},
		{"pk_on_json_col", `CREATE TABLE bad_pk_json (meta JSON PRIMARY KEY, n INT) ENGINE = row`},
		{"pk_on_vector_col", `CREATE TABLE bad_pk_vec_col (emb VECTOR(4) PRIMARY KEY, n INT) ENGINE = row`},
		{"vector_dim_unused_no_cols", `CREATE TABLE bad_vdim1 ENGINE = vector WITH (vector_dim = 4)`},
		{"vector_dim_unused_no_vec_col", `CREATE TABLE bad_vdim2 (label TEXT) ENGINE = vector WITH (vector_dim = 4)`},
		{"vector_field_non_vector_col", `CREATE TABLE bad_vfield (label TEXT, emb VECTOR(4)) ENGINE = vector WITH (vector_field = 'label', vector_dim = 4)`},
		{"columns_with_asc_direction", `CREATE TABLE bad_cols_asc (dept TEXT, salary BIGINT) ENGINE = column WITH (columns = (dept ASC))`},
	}
	for _, tc := range badCreateCases {
		if _, err := db.Exec(tc.sql); err == nil {
			t.Errorf("%s: expected error for %q", tc.name, tc.sql)
		}
	}

	// CREATE INDEX IF NOT EXISTS must still validate options and directions BEFORE early-return.
	mgrIdx, cleanupIdx := openNonWALBackendTestManager(t, t.TempDir())
	defer cleanupIdx()
	dbIdx := tdbsql.OpenDB(mgrIdx)
	defer func() { _ = dbIdx.Close() }()

	if _, err := dbIdx.Exec(`CREATE TABLE idx_t ENGINE = document WITH (document_format = 'json')`); err != nil {
		t.Fatalf("CREATE TABLE idx_t: %v", err)
	}
	if _, err := dbIdx.Exec(`CREATE INDEX idx_b ON idx_t (sku)`); err != nil {
		t.Fatalf("CREATE INDEX idx_b: %v", err)
	}
	if _, err := dbIdx.Exec(`CREATE TEXT INDEX idx_txt ON idx_t (body)`); err != nil {
		t.Fatalf("CREATE TEXT INDEX idx_txt: %v", err)
	}
	if _, err := dbIdx.Exec(`CREATE VECTOR INDEX idx_vec ON idx_t (emb) WITH (dimensions = 4)`); err != nil {
		t.Fatalf("CREATE VECTOR INDEX idx_vec: %v", err)
	}

	badIndexCases := []struct {
		name string
		sql  string
	}{
		{"btree_if_not_exists_bad_opt", `CREATE INDEX IF NOT EXISTS idx_b ON idx_t (sku) WITH (bad_opt = 1)`},
		{"text_if_not_exists_desc", `CREATE TEXT INDEX IF NOT EXISTS idx_txt ON idx_t (body DESC)`},
		{"text_if_not_exists_bad_opt", `CREATE TEXT INDEX IF NOT EXISTS idx_txt ON idx_t (body) WITH (bad_opt = 1)`},
		{"vector_if_not_exists_bad_opt", `CREATE VECTOR INDEX IF NOT EXISTS idx_vec ON idx_t (emb) WITH (dimensions = 4, bad_opt = 1)`},
		{"vector_dup_dim_alias", `CREATE VECTOR INDEX idx_vec2 ON idx_t (emb) WITH (dimensions = 4, dim = 4)`},
		{"vector_dup_dim_alias_2", `CREATE VECTOR INDEX idx_vec3 ON idx_t (emb) WITH (dim = 4, vector_dim = 8)`},
	}
	for _, tc := range badIndexCases {
		if _, err := dbIdx.Exec(tc.sql); err == nil {
			t.Errorf("%s: expected error for %q", tc.name, tc.sql)
		}
	}
}

func TestSQLDDLRowByteaStringConsistencyAndFixedVectorDimRejection(t *testing.T) {
	mgr, cleanup := openCommandWALTestManager(t, t.TempDir())
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// 1. Fixed-dimension VECTOR(N) must be rejected on ENGINE = row and when omitted
	// from WITH (columns = ...) on ENGINE = hybrid / column.
	if _, err := db.Exec(`CREATE TABLE bad_row_vec (id BIGINT PRIMARY KEY, emb VECTOR(4)) ENGINE = row`); err == nil {
		t.Fatalf("expected error for fixed-dimension VECTOR(4) on ENGINE = row")
	}
	if _, err := db.Exec(`CREATE TABLE bad_hyb_vec (id BIGINT PRIMARY KEY, tag TEXT, emb VECTOR(4)) ENGINE = hybrid WITH (columns = (tag))`); err == nil {
		t.Fatalf("expected error for fixed-dimension VECTOR(4) excluded from WITH (columns = ...) on ENGINE = hybrid")
	}
	if _, err := db.Exec(`CREATE TABLE bad_col_vec (tag TEXT, emb VECTOR(4)) ENGINE = column WITH (columns = (tag))`); err == nil {
		t.Fatalf("expected error for fixed-dimension VECTOR(4) excluded from WITH (columns = ...) on ENGINE = column")
	}

	// 2. BYTEA string literals must decode consistently (base64) across INSERT and UPDATE,
	// while raw []byte params store verbatim bytes and invalid base64 fails closed.
	if _, err := db.Exec(`CREATE TABLE bin_tbl (id BIGINT PRIMARY KEY, payload BYTEA NOT NULL) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE bin_tbl: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO bin_tbl (id, payload) VALUES (1, 'AQID')`); err != nil {
		t.Fatalf("INSERT BYTEA base64 string: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO bin_tbl (id, payload) VALUES (2, ?)`, []byte{0x01, 0x02, 0x03}); err != nil {
		t.Fatalf("INSERT BYTEA raw []byte: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO bin_tbl (id, payload) VALUES (3, '!!!not-base64!!!')`); err == nil {
		t.Fatalf("expected error on INSERT BYTEA with invalid base64 string")
	}
	// Empty explicit _id must fail closed against declared PRIMARY KEY.
	if _, err := db.Exec(`INSERT INTO bin_tbl (_id, id, payload) VALUES ('', 4, 'AQID')`); err == nil {
		t.Fatalf("expected error on empty explicit _id with declared PRIMARY KEY")
	}

	col, err := mgr.OpenCollection("bin_tbl")
	if err != nil {
		t.Fatalf("OpenCollection bin_tbl: %v", err)
	}
	pkDef := collections.RowColumnDef{Name: "id", Type: collections.RowColInt64, PrimaryKey: true}
	binID1, err := tdbsql.EncodeRowPrimaryKeyID(pkDef, collections.RowInt64(1))
	if err != nil {
		t.Fatalf("EncodeRowPrimaryKeyID(1): %v", err)
	}
	binID2, err := tdbsql.EncodeRowPrimaryKeyID(pkDef, collections.RowInt64(2))
	if err != nil {
		t.Fatalf("EncodeRowPrimaryKeyID(2): %v", err)
	}
	r1, found, err := col.GetRow(binID1, nil)
	if err != nil || !found || !bytes.Equal(r1[1].Bytes, []byte{0x01, 0x02, 0x03}) {
		t.Fatalf("INSERT 'AQID' got (%x, found=%v, err=%v), want 010203", r1[1].Bytes, found, err)
	}
	r2, found, err := col.GetRow(binID2, nil)
	if err != nil || !found || !bytes.Equal(r2[1].Bytes, []byte{0x01, 0x02, 0x03}) {
		t.Fatalf("INSERT raw []byte got (%x, found=%v, err=%v), want 010203", r2[1].Bytes, found, err)
	}
	// UPDATE with the same 'AQID' string must preserve the exact same bytes 0x010203.
	if _, err := db.Exec(`UPDATE bin_tbl SET payload = 'AQID' WHERE id = 1`); err != nil {
		t.Fatalf("UPDATE BYTEA base64 string: %v", err)
	}
	r1After, found, err := col.GetRow(binID1, nil)
	if err != nil || !found || !bytes.Equal(r1After[1].Bytes, r1[1].Bytes) {
		t.Fatalf("UPDATE 'AQID' changed bytes: before=%x after=%x (err=%v)", r1[1].Bytes, r1After[1].Bytes, err)
	}
}

func TestSQLDDLColumnEngineDeclaredDocColumnInsert(t *testing.T) {
	mgr, cleanup := openCommandWALTestManager(t, t.TempDir())
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE cdoc (doc TEXT NOT NULL) ENGINE = column`); err != nil {
		t.Fatalf("CREATE TABLE cdoc failed: %v", err)
	}
	res, err := db.Exec(`INSERT INTO cdoc (_id, doc) VALUES ('a', 'hello')`)
	if err != nil {
		t.Fatalf("INSERT INTO cdoc failed: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("INSERT cdoc RowsAffected=%d want 1", n)
	}
	var got string
	if err := db.QueryRow(`SELECT doc FROM cdoc`).Scan(&got); err != nil {
		t.Fatalf("SELECT doc FROM cdoc failed: %v", err)
	}
	if got != "hello" {
		t.Fatalf("SELECT doc FROM cdoc = %q want %q", got, "hello")
	}

	if _, err := db.Exec(`CREATE TABLE hdoc (doc TEXT NOT NULL) ENGINE = hybrid`); err != nil {
		t.Fatalf("CREATE TABLE hdoc failed: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO hdoc (_id, doc) VALUES ('b', 'world')`); err != nil {
		t.Fatalf("INSERT INTO hdoc failed: %v", err)
	}
	var gotH string
	if err := db.QueryRow(`SELECT doc FROM hdoc`).Scan(&gotH); err != nil {
		t.Fatalf("SELECT doc FROM hdoc failed: %v", err)
	}
	if gotH != "world" {
		t.Fatalf("SELECT doc FROM hdoc = %q want %q", gotH, "world")
	}

	if _, err := db.Exec(`CREATE TABLE bad_vdoc (_doc TEXT NOT NULL) ENGINE = column`); err == nil {
		t.Fatalf("expected CREATE TABLE with reserved _doc column to fail")
	}

	if _, err := db.Exec(`CREATE TABLE craw (x INT NOT NULL) ENGINE = column`); err != nil {
		t.Fatalf("CREATE TABLE craw failed: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO craw (_id, doc) VALUES ('c', '{"x": 42}')`); err != nil {
		t.Fatalf("raw-doc INSERT INTO craw failed: %v", err)
	}
	var gotX int64
	if err := db.QueryRow(`SELECT x FROM craw`).Scan(&gotX); err != nil {
		t.Fatalf("SELECT x FROM craw failed: %v", err)
	}
	if gotX != 42 {
		t.Fatalf("SELECT x FROM craw = %d want 42", gotX)
	}
}

func TestSQLDDLVectorEngineExcludedFixedVectorDimAndFloatZeroPK(t *testing.T) {
	mgr, cleanup := openCommandWALTestManager(t, t.TempDir())
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE bad_vec_excl (emb VECTOR(4), n INT) ENGINE = vector WITH (columns = (n))`); err == nil {
		t.Fatalf("expected CREATE TABLE ENGINE = vector excluding fixed-dim VECTOR(4) to fail")
	}

	if _, err := db.Exec(`CREATE TABLE float_pk (id DOUBLE PRIMARY KEY) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE float_pk failed: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO float_pk (id) VALUES (0.0), (-0.0)`); err == nil {
		t.Fatalf("expected duplicate primary key error for 0.0 and -0.0 in same INSERT")
	}
	if _, err := db.Exec(`INSERT INTO float_pk (id) VALUES (0.0)`); err != nil {
		t.Fatalf("INSERT 0.0 failed: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO float_pk (id) VALUES (-0.0)`); err == nil {
		t.Fatalf("expected duplicate primary key error inserting -0.0 after 0.0")
	}
	if _, err := db.Exec(`INSERT INTO float_pk (id) VALUES ($1)`, math.NaN()); err == nil {
		t.Fatalf("expected NaN primary key to be rejected")
	}
	if _, err := db.Exec(`INSERT INTO float_pk (id) VALUES ($1)`, math.Inf(1)); err == nil {
		t.Fatalf("expected +Inf primary key to be rejected")
	}
}

func TestSQLDDLReservedVirtualColumnsAndTextIDRestriction(t *testing.T) {
	mgr, cleanup := openCommandWALTestManager(t, t.TempDir())
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	negCases := []struct {
		name string
		sql  string
		want string
	}{
		{"non_text_id_int", `CREATE TABLE bad_id_int (_id INT PRIMARY KEY, n INT) ENGINE = row`, `must have type TEXT`},
		{"non_text_id_json", `CREATE TABLE bad_id_json (_id JSON, n INT) ENGINE = row`, `must have type TEXT`},
		{"non_text_id_col", `CREATE TABLE bad_id_col (_id BIGINT NOT NULL) ENGINE = column`, `must have type TEXT`},
		{"id_with_separate_pk", `CREATE TABLE bad_id_sep_pk (id INT PRIMARY KEY, _id TEXT) ENGINE = row`, `cannot be combined with separate PRIMARY KEY`},
		{"id_on_column_engine", `CREATE TABLE bad_id_text_col (_id TEXT NOT NULL) ENGINE = column`, `strict row schema`},
		{"id_on_vector_engine", `CREATE TABLE bad_id_text_vec (_id TEXT NOT NULL, emb VECTOR(4)) ENGINE = vector`, `strict row schema`},
		{"reserved_score_row", `CREATE TABLE bad_score (id INT PRIMARY KEY, _score DOUBLE NOT NULL) ENGINE = row`, `reserved for a query virtual column`},
		{"reserved_score_col", `CREATE TABLE bad_score_col (_score DOUBLE NOT NULL) ENGINE = column`, `reserved for a query virtual column`},
		{"dotted_col", `CREATE TABLE bad_dot ("a.b" TEXT NOT NULL) ENGINE = row`, `cannot contain '.'`},
		{"backslash_col", `CREATE TABLE bad_slash (id INT PRIMARY KEY, "a\b" INT) ENGINE = row`, `cannot contain '.'`},
	}
	for _, tc := range negCases {
		if _, err := db.Exec(tc.sql); err == nil {
			t.Fatalf("%s: expected error containing %q, got nil", tc.name, tc.want)
		} else if !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("%s: error %q does not contain %q", tc.name, err.Error(), tc.want)
		}
	}

	// _id TEXT PRIMARY KEY remains supported and queryable.
	if _, err := db.Exec(`CREATE TABLE ok_text_id (_id TEXT PRIMARY KEY, n INT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE ok_text_id failed: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO ok_text_id (_id, n) VALUES ('k1', 7)`); err != nil {
		t.Fatalf("INSERT ok_text_id failed: %v", err)
	}
	var gotID string
	var gotN int64
	if err := db.QueryRow(`SELECT _id, n FROM ok_text_id WHERE _id = 'k1'`).Scan(&gotID, &gotN); err != nil {
		t.Fatalf("SELECT ok_text_id failed: %v", err)
	}
	if gotID != "k1" || gotN != 7 {
		t.Fatalf("SELECT ok_text_id = (%q, %d), want (\"k1\", 7)", gotID, gotN)
	}
}

func TestSQLDDLRowSchemaRejectsRawDocInsertBypass(t *testing.T) {
	mgr, cleanup := openCommandWALTestManager(t, t.TempDir())
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE r_pk (id INT PRIMARY KEY, n INT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE r_pk failed: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO r_pk (_id, _doc) VALUES ('a', '{"id":1,"n":1}')`); err == nil || !strings.Contains(err.Error(), "raw \"_doc\" document insert is not supported") {
		t.Fatalf("expected raw _doc insert rejection on RowSchema table, got err=%v", err)
	}
	if _, err := db.Exec(`INSERT INTO r_pk (_id, doc) VALUES ('b', '{"id":1,"n":2}')`); err == nil || !strings.Contains(err.Error(), "raw \"doc\" document insert is not supported") {
		t.Fatalf("expected raw doc insert rejection on RowSchema table, got err=%v", err)
	}
	// Declared "doc" column on RowSchema table still works as a normal typed column.
	if _, err := db.Exec(`CREATE TABLE r_doccol (id INT PRIMARY KEY, doc TEXT NOT NULL) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE r_doccol failed: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO r_doccol (id, doc) VALUES (1, 'plain-text')`); err != nil {
		t.Fatalf("INSERT declared doc column on RowSchema table failed: %v", err)
	}
	var got string
	if err := db.QueryRow(`SELECT doc FROM r_doccol WHERE id = 1`).Scan(&got); err != nil || got != "plain-text" {
		t.Fatalf("SELECT doc from r_doccol = (%q, %v), want (\"plain-text\", nil)", got, err)
	}
}

func TestSQLDDLRejectsUnprojectedDocColumnWithoutRowSchema(t *testing.T) {
	mgr, cleanup := openCommandWALTestManager(t, t.TempDir())
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	unprojCases := []struct {
		name string
		sql  string
	}{
		{"hybrid_json_doc_json", `CREATE TABLE hdoc_json (doc JSON, n INT) ENGINE = hybrid WITH (document_format = 'json')`},
		{"column_excl_doc", `CREATE TABLE cdoc_excl (doc TEXT, n INT) ENGINE = column WITH (columns = (n))`},
		{"column_excl_notnull", `CREATE TABLE c_excl_nn (n INT, required TEXT NOT NULL) ENGINE = column WITH (columns = (n))`},
		{"hybrid_json_excl_col", `CREATE TABLE h_excl_col (n INT, extra TEXT NOT NULL) ENGINE = hybrid WITH (document_format = 'json', columns = (n))`},
		{"vector_excl_col", `CREATE TABLE v_excl_col (emb VECTOR(4), extra TEXT NOT NULL) ENGINE = vector WITH (columns = (emb))`},
	}
	for _, tc := range unprojCases {
		if _, err := db.Exec(tc.sql); err == nil || !strings.Contains(err.Error(), `must be projected into typed storage`) {
			t.Fatalf("%s: expected unprojected column rejection, got err=%v", tc.name, err)
		}
	}
	// Projected doc column on json-format hybrid table still works.
	if _, err := db.Exec(`CREATE TABLE hdoc_proj (doc TEXT, n INT) ENGINE = hybrid WITH (document_format = 'json', columns = (doc, n))`); err != nil {
		t.Fatalf("CREATE TABLE hdoc_proj failed: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO hdoc_proj (_id, doc) VALUES ('a', 'hello')`); err != nil {
		t.Fatalf("INSERT hdoc_proj failed: %v", err)
	}
	var got string
	if err := db.QueryRow(`SELECT doc FROM hdoc_proj WHERE _id = 'a'`).Scan(&got); err != nil || got != "hello" {
		t.Fatalf("SELECT doc from hdoc_proj = (%q, %v), want (\"hello\", nil)", got, err)
	}
}

func TestSQLDDLVectorMetricQuantizationAndExplainIntrospection(t *testing.T) {
	mgr, cleanup := openCommandWALTestManager(t, t.TempDir())
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE vec_quant (emb VECTOR(4)) ENGINE = vector WITH (metric = 'dot', quantization = 'fp16')`); err != nil {
		t.Fatalf("CREATE TABLE vec_quant: %v", err)
	}
	col, err := mgr.OpenCollection("vec_quant")
	if err != nil {
		t.Fatalf("OpenCollection(vec_quant): %v", err)
	}
	meta := col.Meta()
	if len(meta.VectorIndexes) != 1 || meta.VectorIndexes[0].Metric != collections.VectorMetricInnerProduct ||
		len(meta.VectorIndexes[0].QuantizedIndexes) != 1 || meta.VectorIndexes[0].QuantizedIndexes[0].Codec != collections.QuantizedVectorCodecFloat16 {
		t.Fatalf("unexpected vec_quant metadata: %+v", meta.VectorIndexes)
	}

	var eng, route, idxs, preds, notes string
	if err := db.QueryRow(`EXPLAIN SELECT _id, VECTOR_DISTANCE(emb, ?, 'dot') AS dist FROM vec_quant ORDER BY dist ASC LIMIT 1`, []float32{1, 0, 0, 0}).Scan(&eng, &route, &idxs, &preds, &notes); err != nil {
		t.Fatalf("EXPLAIN vec_quant: %v", err)
	}
	if route != "vector_filtered_ann" || !strings.Contains(notes, "metric=inner_product") || !strings.Contains(notes, "quantized=float16") {
		t.Fatalf("EXPLAIN vec_quant got route=%q notes=%q", route, notes)
	}

	mgr2, cleanup2 := openNonWALBackendTestManager(t, t.TempDir())
	defer cleanup2()
	db2 := tdbsql.OpenDB(mgr2)
	defer func() { _ = db2.Close() }()

	if _, err := db2.Exec(`CREATE TABLE vec_idx_tbl ENGINE = document WITH (document_format = 'json')`); err != nil {
		t.Fatalf("CREATE TABLE vec_idx_tbl: %v", err)
	}
	ddlCases := []struct {
		name       string
		sql        string
		wantMetric collections.VectorMetric
		wantCodecs []string
	}{
		{
			name:       "idx_cos_list",
			sql:        `CREATE VECTOR INDEX idx_cos_list ON vec_idx_tbl (e_cos) WITH (dimensions = 4, metric = 'cosine', quantization = ('sq8', 'fp16', 'bf16', 'rabitq'))`,
			wantMetric: collections.VectorMetricCosine,
			wantCodecs: []string{collections.QuantizedVectorCodecScalarU8, collections.QuantizedVectorCodecFloat16, collections.QuantizedVectorCodecBFloat16, "rabitq_1bit"},
		},
		{
			name:       "idx_l2_csv",
			sql:        `CREATE VECTOR INDEX idx_l2_csv ON vec_idx_tbl (e_l2) WITH (dimensions = 4, metric = 'l2', quantized = 'float16, bfloat16, brq_1bit')`,
			wantMetric: collections.VectorMetricL2,
			wantCodecs: []string{collections.QuantizedVectorCodecFloat16, collections.QuantizedVectorCodecBFloat16, "brq_1bit"},
		},
		{
			name:       "idx_ip_single",
			sql:        `CREATE VECTOR INDEX idx_ip_single ON vec_idx_tbl (e_ip) WITH (dimensions = 4, metric = 'inner_product', quantization = 'bf16')`,
			wantMetric: collections.VectorMetricInnerProduct,
			wantCodecs: []string{collections.QuantizedVectorCodecBFloat16},
		},
		{
			name:       "idx_none",
			sql:        `CREATE VECTOR INDEX idx_none ON vec_idx_tbl (e_none) WITH (dimensions = 4, metric = 'l2', quantization = 'none')`,
			wantMetric: collections.VectorMetricL2,
			wantCodecs: nil,
		},
	}
	for _, tc := range ddlCases {
		if _, err := db2.Exec(tc.sql); err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
	}
	if _, err := db2.Exec(`CREATE VECTOR INDEX idx_bad_quant ON vec_idx_tbl (e_cos) WITH (dimensions = 4, metric = 'cosine', quantization = 'bogus')`); err == nil {
		t.Fatal("expected error for unknown quantization codec")
	}

	col2, err := mgr2.OpenCollection("vec_idx_tbl")
	if err != nil {
		t.Fatalf("OpenCollection(vec_idx_tbl): %v", err)
	}
	byName := make(map[string]collections.VectorIndexDefinition, len(col2.Meta().VectorIndexes))
	for _, vi := range col2.Meta().VectorIndexes {
		byName[vi.Name] = vi
	}
	for _, tc := range ddlCases {
		vi, ok := byName[tc.name]
		if !ok {
			t.Fatalf("missing vector index %q", tc.name)
		}
		if vi.Metric != tc.wantMetric {
			t.Fatalf("%s metric=%v want %v", tc.name, vi.Metric, tc.wantMetric)
		}
		if len(vi.QuantizedIndexes) != len(tc.wantCodecs) {
			t.Fatalf("%s quantized len=%d want %d (%+v)", tc.name, len(vi.QuantizedIndexes), len(tc.wantCodecs), vi.QuantizedIndexes)
		}
		for i, wantCodec := range tc.wantCodecs {
			if vi.QuantizedIndexes[i].Codec != wantCodec {
				t.Fatalf("%s quantized[%d]=%q want %q", tc.name, i, vi.QuantizedIndexes[i].Codec, wantCodec)
			}
		}
	}
	if err := db2.QueryRow(`EXPLAIN SELECT _id, VECTOR_DISTANCE(idx_l2_csv, ?, 'l2') AS dist FROM vec_idx_tbl ORDER BY dist ASC LIMIT 1`, []float32{1, 0, 0, 0}).Scan(&eng, &route, &idxs, &preds, &notes); err != nil {
		t.Fatalf("EXPLAIN idx_l2_csv: %v", err)
	}
	if !strings.Contains(notes, "vector_index=idx_l2_csv metric=l2 quantized=float16,bfloat16,brq_1bit") {
		t.Fatalf("EXPLAIN idx_l2_csv notes=%q", notes)
	}
}

func TestSQLHybridAndColumnScalarOwnerColumnarScan(t *testing.T) {
	mgr, cleanup := openCommandWALTestManager(t, t.TempDir())
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	cases := []struct {
		name   string
		table  string
		ddl    string
		engine collections.CollectionEngine
	}{
		{
			name:  "hybrid",
			table: "hits_hybrid_colpart",
			ddl: `CREATE TABLE hits_hybrid_colpart (
				AdvEngineID SMALLINT NOT NULL,
				ResolutionWidth SMALLINT NOT NULL,
				UserID BIGINT NOT NULL,
				URL TEXT NOT NULL,
				Extra TEXT NOT NULL
			) ENGINE = hybrid WITH (columns = 'AdvEngineID,ResolutionWidth,UserID')`,
			engine: collections.EngineHybrid,
		},
		{
			name:  "column",
			table: "hits_column_colpart",
			ddl: `CREATE TABLE hits_column_colpart (
				AdvEngineID SMALLINT NOT NULL,
				ResolutionWidth SMALLINT NOT NULL,
				UserID BIGINT NOT NULL
			) ENGINE = column`,
			engine: collections.EngineColumn,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := db.Exec(tc.ddl); err != nil {
				t.Fatalf("CREATE TABLE %s: %v", tc.table, err)
			}
			col, err := mgr.OpenCollection(tc.table)
			if err != nil {
				t.Fatalf("OpenCollection(%s): %v", tc.table, err)
			}
			layout, err := collections.ResolveTypedStorageLayout(col.Meta())
			if err != nil {
				t.Fatalf("ResolveTypedStorageLayout: %v", err)
			}
			if !layout.Enabled || len(layout.Fields) != 3 {
				t.Fatalf("unexpected layout: enabled=%v fields=%d", layout.Enabled, len(layout.Fields))
			}
			for _, f := range layout.Fields {
				if f.Owner != collections.TypedStorageOwnerColumnPart {
					t.Fatalf("field %q owner=%q, want %q", f.Name, f.Owner, collections.TypedStorageOwnerColumnPart)
				}
			}
			if tc.engine == collections.EngineHybrid {
				if _, err := db.Exec(`INSERT INTO ` + tc.table + ` (AdvEngineID, ResolutionWidth, UserID, URL, Extra) VALUES (1, 1920, 42, 'https://a', 'x'), (0, 1280, 99, 'https://b', 'y')`); err != nil {
					t.Fatalf("INSERT: %v", err)
				}
			} else {
				if _, err := db.Exec(`INSERT INTO ` + tc.table + ` (AdvEngineID, ResolutionWidth, UserID) VALUES (1, 1920, 42), (0, 1280, 99)`); err != nil {
					t.Fatalf("INSERT: %v", err)
				}
			}
			var eng, route, idxs, preds, notes string
			if err := db.QueryRow(`EXPLAIN SELECT SUM(AdvEngineID), COUNT(*), AVG(ResolutionWidth) FROM `+tc.table+` WHERE AdvEngineID <> 0`).Scan(&eng, &route, &idxs, &preds, &notes); err != nil {
				t.Fatalf("EXPLAIN: %v", err)
			}
			if eng != string(tc.engine) || route != string(query.RouteColumnarScan) {
				t.Fatalf("EXPLAIN got engine=%q route=%q (notes=%q), want %q / %q", eng, route, notes, tc.engine, query.RouteColumnarScan)
			}
			var sumAdv, cnt int64
			var avgRes float64
			if err := db.QueryRow(`SELECT SUM(AdvEngineID), COUNT(*), AVG(ResolutionWidth) FROM `+tc.table+` WHERE AdvEngineID <> 0`).Scan(&sumAdv, &cnt, &avgRes); err != nil {
				t.Fatalf("SELECT: %v", err)
			}
			if sumAdv != 1 || cnt != 1 || avgRes != 1920 {
				t.Fatalf("SELECT got (%d, %d, %v), want (1, 1, 1920)", sumAdv, cnt, avgRes)
			}
		})
	}
}

func TestSQLHybridAndColumnNullableUint64PreservesRowAssetOwner(t *testing.T) {
	mgr, cleanup := openCommandWALTestManager(t, t.TempDir())
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	for _, tc := range []struct {
		name  string
		table string
		ddl   string
	}{
		{
			name:  "column",
			table: "nullable_u64_col",
			ddl:   `CREATE TABLE nullable_u64_col (n UBIGINT, v BIGINT NOT NULL) ENGINE = column`,
		},
		{
			name:  "hybrid",
			table: "nullable_u64_hyb",
			ddl:   `CREATE TABLE nullable_u64_hyb (n UINT64, v BIGINT NOT NULL) ENGINE = hybrid WITH (columns = 'n,v')`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := db.Exec(tc.ddl); err != nil {
				t.Fatalf("CREATE TABLE %s: %v", tc.table, err)
			}
			col, err := mgr.OpenCollection(tc.table)
			if err != nil {
				t.Fatalf("OpenCollection(%s): %v", tc.table, err)
			}
			layout, err := collections.ResolveTypedStorageLayout(col.Meta())
			if err != nil {
				t.Fatalf("ResolveTypedStorageLayout: %v", err)
			}
			owners := make(map[string]collections.TypedStorageFieldOwner, len(layout.Fields))
			for _, f := range layout.Fields {
				owners[f.Name] = f.Owner
			}
			if owners["n"] != collections.TypedStorageOwnerRowAsset {
				t.Fatalf("nullable uint64 field n owner=%q, want %q", owners["n"], collections.TypedStorageOwnerRowAsset)
			}
			if owners["v"] != collections.TypedStorageOwnerColumnPart {
				t.Fatalf("non-null int64 field v owner=%q, want %q", owners["v"], collections.TypedStorageOwnerColumnPart)
			}
			if _, err := db.Exec(`INSERT INTO ` + tc.table + ` (n, v) VALUES (NULL, 1), (42, 2)`); err != nil {
				t.Fatalf("INSERT: %v", err)
			}
		})
	}
}
