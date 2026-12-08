package sql_test

import (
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

	// Phase 2: Reopen DB and verify ColumnStoreOrderBy survives close/reopen!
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
			t.Fatalf("reopen %s ColumnStoreOrderBy = %v, want %v", table, got, want)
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
	}

	for _, tc := range badDDLs {
		if _, err := db.Exec(tc.sql); err == nil {
			t.Errorf("%s: expected error for %q, got nil", tc.name, tc.sql)
		}
	}
}
