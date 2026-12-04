package sql_test

import (
	"context"
	"testing"

	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func TestSQLRowSchemaUpdateUint64Literal(t *testing.T) {
	ctx := context.Background()
	mgr, cleanup := openCommandWALTestManager(t, t.TempDir())
	defer cleanup()

	db := tdbsql.OpenDB(mgr)
	defer db.Close()

	if _, err := db.ExecContext(ctx, `CREATE TABLE u64_upd (id INT64 PRIMARY KEY, u UINT64, f DOUBLE) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO u64_upd (id, u, f) VALUES (1, 10, 1.5)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE u64_upd SET u = 9223372036854775808, f = 9223372036854775808 WHERE id = 1`); err != nil {
		t.Fatalf("UPDATE with uint64 literal: %v", err)
	}

	var gotU uint64
	var gotF float64
	if err := db.QueryRowContext(ctx, `SELECT u, f FROM u64_upd WHERE id = 1`).Scan(&gotU, &gotF); err != nil {
		t.Fatalf("SELECT: %v", err)
	}
	const wantU uint64 = 9223372036854775808
	if gotU != wantU {
		t.Fatalf("got u=%d, want %d", gotU, wantU)
	}
	if gotF != float64(wantU) {
		t.Fatalf("got f=%v, want %v", gotF, float64(wantU))
	}
}
