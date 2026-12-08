package sql_test

import (
	"context"
	stdsql "database/sql"
	"slices"
	"strings"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func orderbyOpenDB(t *testing.T, dir string, initFormat bool) (*collections.CollectionManager, *stdsql.DB, func()) {
	t.Helper()
	if initFormat {
		if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{
			RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
		}); err != nil {
			t.Fatalf("SaveFormatConfig: %v", err)
		}
	}
	d, err := backenddb.Open(backenddb.Options{
		Dir:        dir,
		Durability: backenddb.DurabilityDurable,
	})
	if err != nil {
		t.Fatalf("backenddb.Open: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	db := tdbsql.OpenDB(mgr)
	return mgr, db, func() {
		_ = db.Close()
		_ = mgr.Close()
		_ = d.Close()
	}
}

func orderbyShowCreateTable(t *testing.T, db *stdsql.DB, table string) (string, string) {
	t.Helper()
	row := db.QueryRow("SHOW CREATE TABLE " + table)
	var tbl, ddl string
	if err := row.Scan(&tbl, &ddl); err != nil {
		t.Fatalf("SHOW CREATE TABLE %s: %v", table, err)
	}
	return tbl, ddl
}

func TestOrderBy_CreateTableParseAndPersistence(t *testing.T) {
	dir := t.TempDir()

	// Phase 1: Create tables with ORDER BY (before and after ENGINE, single and multi-key).
	mgr, db, closeFn := orderbyOpenDB(t, dir, true)

	ddlStatements := []string{
		`CREATE TABLE events_col (tenant BIGINT NOT NULL, ts BIGINT NOT NULL, msg TEXT) ENGINE = column_shredded ORDER BY (tenant, ts)`,
		`CREATE TABLE events_single (ts BIGINT NOT NULL, val DOUBLE) ORDER BY ts ENGINE = column`,
		`CREATE TABLE events_hybrid (id BIGINT PRIMARY KEY, tenant BIGINT NOT NULL, name TEXT) ORDER BY (tenant, name) ENGINE = hybrid`,
		`CREATE TABLE events_row (id BIGINT PRIMARY KEY, score DOUBLE) ENGINE = row ORDER BY (score, id)`,
	}
	for _, stmt := range ddlStatements {
		if _, err := db.Exec(stmt); err != nil {
			closeFn()
			t.Fatalf("Exec(%q): %v", stmt, err)
		}
	}

	// Verify SHOW CREATE TABLE before reopen.
	tbl, ddl := orderbyShowCreateTable(t, db, "events_col")
	if tbl != "events_col" || !strings.Contains(ddl, "ORDER BY (tenant, ts)") || !strings.Contains(ddl, "ENGINE = column") {
		closeFn()
		t.Fatalf("SHOW CREATE TABLE events_col = (%q, %q)", tbl, ddl)
	}

	// Verify persisted metadata before reopen.
	col, err := mgr.OpenCollection("events_col")
	if err != nil {
		closeFn()
		t.Fatalf("OpenCollection(events_col): %v", err)
	}
	if got := collections.CollectionOrderByColumns(col.Meta()); !slices.Equal(got, []string{"tenant", "ts"}) {
		closeFn()
		t.Fatalf("events_col orderBy = %v, want [tenant ts]", got)
	}
	closeFn()

	// Phase 2: Reopen DB and verify TypedColumnOrderBy survives close/reopen!
	mgr2, db2, closeFn2 := orderbyOpenDB(t, dir, false)
	defer closeFn2()

	wantOrderBy := map[string][]string{
		"events_col":    {"tenant", "ts"},
		"events_single": {"ts"},
		"events_hybrid": {"tenant", "name"},
		"events_row":    {"score", "id"},
	}
	for table, want := range wantOrderBy {
		c, err := mgr2.OpenCollection(table)
		if err != nil {
			t.Fatalf("reopen OpenCollection(%s): %v", table, err)
		}
		if got := collections.CollectionOrderByColumns(c.Meta()); !slices.Equal(got, want) {
			t.Fatalf("reopen %s TypedColumnOrderBy = %v, want %v", table, got, want)
		}
		gotTbl, gotDDL := orderbyShowCreateTable(t, db2, table)
		wantClause := "ORDER BY (" + strings.Join(want, ", ") + ")"
		if gotTbl != table || !strings.Contains(gotDDL, wantClause) {
			t.Fatalf("reopen SHOW CREATE TABLE %s = (%q, %q), want %q", table, gotTbl, gotDDL, wantClause)
		}
	}

	// Also verify SHOW CREATE TABLE inside a transaction.
	tx, err := db2.Begin()
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	var txTbl, txDDL string
	if err := tx.QueryRow("SHOW CREATE TABLE events_hybrid").Scan(&txTbl, &txDDL); err != nil {
		_ = tx.Rollback()
		t.Fatalf("tx SHOW CREATE TABLE: %v", err)
	}
	_ = tx.Rollback()
	if txTbl != "events_hybrid" || !strings.Contains(txDDL, "ORDER BY (tenant, name)") {
		t.Fatalf("tx SHOW CREATE TABLE = (%q, %q)", txTbl, txDDL)
	}
}

func TestOrderBy_CreateTableValidationErrors(t *testing.T) {
	dir := t.TempDir()
	_, db, closeFn := orderbyOpenDB(t, dir, true)
	defer closeFn()

	badDDLs := []struct {
		name string
		sql  string
	}{
		{
			name: "unknown_column",
			sql:  `CREATE TABLE bad1 (a BIGINT) ENGINE = column ORDER BY (a, missing_col)`,
		},
		{
			name: "duplicate_column",
			sql:  `CREATE TABLE bad2 (a BIGINT) ENGINE = column ORDER BY (a, a)`,
		},
		{
			name: "duplicate_clause",
			sql:  `CREATE TABLE bad3 (a BIGINT, b BIGINT) ENGINE = column ORDER BY (a) ORDER BY (b)`,
		},
		{
			name: "empty_list",
			sql:  `CREATE TABLE bad4 (a BIGINT) ENGINE = column ORDER BY ()`,
		},
		{
			name: "non_orderable_jsonb",
			sql:  `CREATE TABLE bad5 (id BIGINT PRIMARY KEY, doc JSONB) ENGINE = hybrid ORDER BY (doc)`,
		},
		{
			name: "document_engine_rejected",
			sql:  `CREATE TABLE bad6 (a BIGINT) ENGINE = document ORDER BY (a)`,
		},
		{
			name: "conflict_with_sort_key",
			sql:  `CREATE TABLE bad7 (a BIGINT NOT NULL, b BIGINT NOT NULL) ENGINE = column ORDER BY (a) WITH (sort_key = 'b')`,
		},
	}

	for _, tc := range badDDLs {
		if _, err := db.Exec(tc.sql); err == nil {
			t.Errorf("%s: expected error for %q, got nil", tc.name, tc.sql)
		}
	}
}

func TestOrderBy_PhysicalPartSortingAndZoneMapPruning(t *testing.T) {
	dir := t.TempDir()
	mgr, db, closeFn := orderbyOpenDB(t, dir, true)
	defer closeFn()

	if _, err := db.Exec(`CREATE TABLE metrics (tenant BIGINT NOT NULL, ts BIGINT NOT NULL, val BIGINT NOT NULL) ENGINE = column ORDER BY (tenant, ts)`); err != nil {
		t.Fatalf("CREATE TABLE metrics: %v", err)
	}

	// Verify ORDER BY (tenant, ts) was wired directly into the typed-storage SortKey.
	col, err := mgr.OpenCollection("metrics")
	if err != nil {
		t.Fatalf("OpenCollection(metrics): %v", err)
	}
	layout, err := collections.ResolveTypedStorageLayout(col.Meta())
	if err != nil {
		t.Fatalf("ResolveTypedStorageLayout: %v", err)
	}
	wantSortKey := []collections.ColumnSortKey{{Column: "tenant"}, {Column: "ts"}}
	if !slices.Equal(layout.SortKey, wantSortKey) {
		t.Fatalf("layout.SortKey = %+v, want %+v", layout.SortKey, wantSortKey)
	}

	// Insert unsorted rows across 3 tenants and multiple timestamps in two batches.
	if _, err := db.Exec(`INSERT INTO metrics (tenant, ts, val) VALUES
		(3, 300, 30),
		(1, 200, 12),
		(2, 150, 21),
		(1, 100, 11),
		(2, 250, 22),
		(3, 100, 31)`); err != nil {
		t.Fatalf("INSERT batch 1: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO metrics (tenant, ts, val) VALUES
		(2, 100, 20),
		(1, 300, 13),
		(3, 200, 32)`); err != nil {
		t.Fatalf("INSERT batch 2: %v", err)
	}

	// Query selective leading-key + secondary-key range predicate and verify exact results.
	rows, err := db.Query(`SELECT tenant, ts, val FROM metrics WHERE tenant = 2 AND ts >= 150 AND ts <= 250 ORDER BY ts`)
	if err != nil {
		t.Fatalf("SELECT filtered: %v", err)
	}
	defer func() { _ = rows.Close() }()
	type rowTriple struct{ tenant, ts, val int64 }
	var got []rowTriple
	for rows.Next() {
		var r rowTriple
		if err := rows.Scan(&r.tenant, &r.ts, &r.val); err != nil {
			t.Fatalf("Scan: %v", err)
		}
		got = append(got, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows.Err: %v", err)
	}
	want := []rowTriple{{2, 150, 21}, {2, 250, 22}}
	if !slices.Equal(got, want) {
		t.Fatalf("filtered query = %+v, want %+v", got, want)
	}

	// Out-of-range query (pruned by zone map) returns 0 rows.
	var cnt int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM metrics WHERE tenant = 99`).Scan(&cnt); err != nil {
		t.Fatalf("SELECT COUNT out-of-range: %v", err)
	}
	if cnt != 0 {
		t.Fatalf("out-of-range count = %d, want 0", cnt)
	}
}

func TestOrderBy_ShowCreateTableWithSearchPath(t *testing.T) {
	dir := t.TempDir()
	_, db, closeFn := orderbyOpenDB(t, dir, true)
	defer closeFn()

	ctx := context.Background()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("db.Conn: %v", err)
	}
	defer func() { _ = conn.Close() }()

	if _, err := conn.ExecContext(ctx, `CREATE SCHEMA tenant`); err != nil {
		t.Fatalf("CREATE SCHEMA tenant: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `SET search_path TO tenant`); err != nil {
		t.Fatalf("SET search_path: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE events (tenant_id BIGINT NOT NULL, ts BIGINT NOT NULL) ENGINE = column ORDER BY (tenant_id, ts)`); err != nil {
		t.Fatalf("CREATE TABLE events: %v", err)
	}
	var tbl, ddl string
	if err := conn.QueryRowContext(ctx, `SHOW CREATE TABLE events`).Scan(&tbl, &ddl); err != nil {
		t.Fatalf("SHOW CREATE TABLE events with search_path: %v", err)
	}
	if !strings.Contains(ddl, "ORDER BY (tenant_id, ts)") {
		t.Fatalf("SHOW CREATE TABLE events = (%q, %q), want ORDER BY (tenant_id, ts)", tbl, ddl)
	}
}

func TestOrderBy_ShowCreateTableInTransaction(t *testing.T) {
	mgr, closeMgr := openNativeSQLTestManager(t)
	defer closeMgr()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.Exec(`CREATE TABLE tx_events (id BIGINT PRIMARY KEY, tenant BIGINT NOT NULL, ts BIGINT NOT NULL) ENGINE = row ORDER BY (tenant, ts)`); err != nil {
		t.Fatalf("tx CREATE TABLE: %v", err)
	}
	var tbl, ddl string
	if err := tx.QueryRow(`SHOW CREATE TABLE tx_events`).Scan(&tbl, &ddl); err != nil {
		t.Fatalf("tx SHOW CREATE TABLE before commit: %v", err)
	}
	if tbl != "tx_events" || !strings.Contains(ddl, "ORDER BY (tenant, ts)") {
		t.Fatalf("tx SHOW CREATE TABLE = (%q, %q), want ORDER BY (tenant, ts)", tbl, ddl)
	}
	if _, err := tx.Exec(`DROP TABLE tx_events`); err != nil {
		t.Fatalf("tx DROP TABLE: %v", err)
	}
	if err := tx.QueryRow(`SHOW CREATE TABLE tx_events`).Scan(&tbl, &ddl); err == nil {
		t.Fatalf("expected error for SHOW CREATE TABLE after staged DROP, got (%q, %q)", tbl, ddl)
	}
}

func TestOrderBy_ShowCreateTableQuotedIdentifiersRoundTrip(t *testing.T) {
	dir := t.TempDir()
	_, db, closeFn := orderbyOpenDB(t, dir, true)
	defer closeFn()

	if _, err := db.Exec(`CREATE TABLE "odd table" ("odd col" BIGINT NOT NULL, "select" TEXT) ENGINE = row ORDER BY ("odd col", "select")`); err != nil {
		t.Fatalf("CREATE TABLE quoted: %v", err)
	}
	var tbl, ddl string
	if err := db.QueryRow(`SHOW CREATE TABLE "odd table"`).Scan(&tbl, &ddl); err != nil {
		t.Fatalf("SHOW CREATE TABLE quoted: %v", err)
	}
	if tbl != "odd table" {
		t.Fatalf("table = %q, want %q", tbl, "odd table")
	}
	stmt, err := tdbsql.Parse(ddl)
	if err != nil {
		t.Fatalf("Parse(SHOW CREATE TABLE output %q) failed: %v", ddl, err)
	}
	ct, ok := stmt.(*tdbsql.CreateTableStmt)
	if !ok {
		t.Fatalf("parsed stmt type = %T, want *CreateTableStmt", stmt)
	}
	if ct.Name != "odd table" || !slices.Equal(ct.OrderBy, []string{"odd col", "select"}) {
		t.Fatalf("round-trip parsed CreateTableStmt = name:%q orderBy:%v", ct.Name, ct.OrderBy)
	}
}

func TestOrderBy_ShowCreateTableHybridVectorDims(t *testing.T) {
	dir := t.TempDir()
	_, db, closeFn := orderbyOpenDB(t, dir, true)
	defer closeFn()

	if _, err := db.Exec(`CREATE TABLE hybrid_vecs (id BIGINT PRIMARY KEY, vec VECTOR(3) NOT NULL) ENGINE = hybrid ORDER BY (id)`); err != nil {
		t.Fatalf("CREATE TABLE hybrid_vecs: %v", err)
	}
	var tbl, ddl string
	if err := db.QueryRow(`SHOW CREATE TABLE hybrid_vecs`).Scan(&tbl, &ddl); err != nil {
		t.Fatalf("SHOW CREATE TABLE hybrid_vecs: %v", err)
	}
	if !strings.Contains(ddl, "VECTOR(3)") || !strings.Contains(ddl, "ORDER BY (id)") {
		t.Fatalf("SHOW CREATE TABLE hybrid_vecs = (%q, %q), want VECTOR(3) and ORDER BY (id)", tbl, ddl)
	}
}

func TestOrderBy_ShowCreateTableConstraintsAndSerial(t *testing.T) {
	dir := t.TempDir()
	_, db, closeFn := orderbyOpenDB(t, dir, true)
	defer closeFn()

	if _, err := db.Exec(`CREATE TABLE parents (id BIGSERIAL PRIMARY KEY) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE parents: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE children (id BIGSERIAL PRIMARY KEY, parent_id BIGINT NOT NULL, score BIGINT NOT NULL, CONSTRAINT chk_score CHECK (score >= 0), CONSTRAINT fk_parent FOREIGN KEY (parent_id) REFERENCES parents (id) ON DELETE CASCADE) ENGINE = row ORDER BY (parent_id, id)`); err != nil {
		t.Fatalf("CREATE TABLE children: %v", err)
	}

	var tbl, ddl string
	if err := db.QueryRow(`SHOW CREATE TABLE children`).Scan(&tbl, &ddl); err != nil {
		t.Fatalf("SHOW CREATE TABLE children: %v", err)
	}
	for _, want := range []string{
		"id BIGSERIAL PRIMARY KEY",
		"CONSTRAINT chk_score CHECK (",
		"CONSTRAINT fk_parent FOREIGN KEY (parent_id) REFERENCES parents (id) ON DELETE CASCADE",
		"ORDER BY (parent_id, id)",
	} {
		if !strings.Contains(ddl, want) {
			t.Fatalf("SHOW CREATE TABLE children = %q, missing %q", ddl, want)
		}
	}
	if _, err := tdbsql.Parse(ddl); err != nil {
		t.Fatalf("Parse(SHOW CREATE TABLE children %q): %v", ddl, err)
	}
}
