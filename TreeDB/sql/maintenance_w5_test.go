package sql_test

import (
	"context"
	stdsql "database/sql"
	"errors"
	"strings"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func TestMaintenanceW5_ParseForms(t *testing.T) {
	cases := []struct {
		sql     string
		kind    tdbsql.MaintenanceKind
		analyze bool
		targets int
		index   string
	}{
		{`ANALYZE`, tdbsql.MaintenanceAnalyze, true, 0, ""},
		{`analyse verbose t`, tdbsql.MaintenanceAnalyze, true, 1, ""},
		{`ANALYZE (VERBOSE, SKIP_LOCKED false) t (a, b), public.u;`, tdbsql.MaintenanceAnalyze, true, 2, ""},
		{`VACUUM`, tdbsql.MaintenanceVacuum, false, 0, ""},
		{`VACUUM FULL FREEZE VERBOSE ANALYZE t (a)`, tdbsql.MaintenanceVacuum, true, 1, ""},
		{`VACUUM (FULL, ANALYZE on, INDEX_CLEANUP auto, TRUNCATE false) t`, tdbsql.MaintenanceVacuum, true, 1, ""},
		{`VACUUM (BUFFER_USAGE_LIMIT '256kB') t`, tdbsql.MaintenanceVacuum, false, 1, ""},
		{`VACUUM (PARALLEL 2, DISABLE_PAGE_SKIPPING) t, u`, tdbsql.MaintenanceVacuum, false, 2, ""},
		{`CHECKPOINT`, tdbsql.MaintenanceCheckpoint, false, 0, ""},
		{`CLUSTER`, tdbsql.MaintenanceCluster, false, 0, ""},
		{`CLUSTER VERBOSE t USING t_pkey`, tdbsql.MaintenanceCluster, false, 1, "t_pkey"},
		{`CLUSTER (VERBOSE) t`, tdbsql.MaintenanceCluster, false, 1, ""},
	}
	for _, tc := range cases {
		stmt, err := tdbsql.Parse(tc.sql)
		if err != nil {
			t.Fatalf("%s: %v", tc.sql, err)
		}
		m, ok := stmt.(*tdbsql.MaintenanceStmt)
		if !ok {
			t.Fatalf("%s: got %T", tc.sql, stmt)
		}
		if m.Kind != tc.kind || m.Analyze != tc.analyze || len(m.Targets) != tc.targets || m.Index != tc.index {
			t.Fatalf("%s: got %+v", tc.sql, m)
		}
	}

	bad := []struct{ sql, want string }{
		{`VACUUM t (a)`, "ANALYZE option must be specified when a column list is provided"},
		{`VACUUM (ANALYZE false) t (a)`, "ANALYZE option must be specified when a column list is provided"},
		{`VACUUM (bogus) t`, `unrecognized VACUUM option "bogus"`},
		{`ANALYZE (FULL) t`, `unrecognized ANALYZE option "full"`},
		{`CLUSTER (FREEZE) t`, `unrecognized CLUSTER option "freeze"`},
		{`VACUUM (FREEZE maybe) t`, "freeze requires a Boolean value"},
		{`VACUUM (PARALLEL 5000) t`, "between 0 and 1024"},
		{`VACUUM (FULL, PARALLEL 2) t`, "VACUUM FULL cannot be performed in parallel"},
		{`VACUUM (ONLY_DATABASE_STATS) t`, "ONLY_DATABASE_STATS cannot be specified with a list of tables"},
	}
	for _, tc := range bad {
		if _, err := tdbsql.Parse(tc.sql); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("%s: err=%v, want %q", tc.sql, err, tc.want)
		}
	}
	if _, err := tdbsql.Parse(`CLUSTER t_idx ON t`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("CLUSTER idx ON t: err=%v, want ErrUnsupportedSQL", err)
	}
}

func TestMaintenanceW5_ExecValidatedNoOps(t *testing.T) {
	// Non-WAL backend: command_wal_v2 rejects catalog index mutations.
	mgr, cleanup := openNonWALBackendTestManager(t, t.TempDir())
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	mustExec := func(q string) {
		t.Helper()
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	mustExec(`CREATE TABLE mt (id BIGINT PRIMARY KEY, a TEXT, b INT) ENGINE = row`)
	mustExec(`CREATE INDEX mt_a ON mt (a)`)
	mustExec(`INSERT INTO mt (id, a, b) VALUES (1, 'x', 10), (2, 'y', 20)`)
	mustExec(`CREATE VIEW mv AS SELECT id FROM mt`)

	for _, q := range []string{
		`ANALYZE`, `ANALYZE mt`, `ANALYZE VERBOSE mt (a, b)`, `ANALYZE public.mt`, `ANALYZE mv`,
		`VACUUM`, `VACUUM mt`, `VACUUM FULL mt`, `VACUUM ANALYZE mt (b)`, `VACUUM (VERBOSE, ANALYZE) mt, mv`,
		`CHECKPOINT`, `CLUSTER`, `CLUSTER mt`, `CLUSTER mt USING mt_a`, `CLUSTER mt USING mt_pkey`,
	} {
		mustExec(q)
	}

	var n int
	if err := db.QueryRow(`SELECT count(*) FROM mt`).Scan(&n); err != nil || n != 2 {
		t.Fatalf("rows after maintenance: n=%d err=%v", n, err)
	}

	errCases := []struct{ sql, want string }{
		{`ANALYZE nope`, `relation "nope" does not exist`},
		{`VACUUM mt, nope`, `relation "nope" does not exist`},
		{`CLUSTER nope`, `relation "nope" does not exist`},
		{`CLUSTER mv`, `relation "mv" does not exist`},
		{`ANALYZE mt (zz)`, `column "zz" of relation "mt" does not exist`},
		{`ANALYZE mt (a, a)`, `column "a" of relation "mt" appears more than once`},
		{`CLUSTER mt USING nope_idx`, `index "nope_idx" for table "mt" does not exist`},
	}
	for _, tc := range errCases {
		_, err := db.Exec(tc.sql)
		if err == nil || err.Error() != tc.want {
			t.Fatalf("%s: err=%v, want %q", tc.sql, err, tc.want)
		}
	}
	if _, err := db.Exec(`ANALYZE nope`); !errors.Is(err, collections.ErrCollectionNotFound) {
		t.Fatalf("ANALYZE nope: err=%v, want ErrCollectionNotFound", err)
	}
}

func TestMaintenanceW5_TransactionBlock(t *testing.T) {
	mgr, cleanup := openNativeSQLTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()
	if _, err := db.Exec(`CREATE TABLE tt (id BIGINT PRIMARY KEY, a TEXT) ENGINE = row`); err != nil {
		t.Fatal(err)
	}
	// Plain (template-v1 document) table: ANALYZE in a tx must validate via
	// the catalog only, without pinning the collection into the tx.
	if _, err := db.Exec(`CREATE TABLE tdoc (id BIGINT, a TEXT)`); err != nil {
		t.Fatal(err)
	}

	tx, err := db.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{
		`ANALYZE tt`, `ANALYZE tt (a)`, `ANALYZE tdoc`, `CHECKPOINT`, `CLUSTER tt`,
		`CREATE TABLE tnew (id BIGINT PRIMARY KEY, c TEXT) ENGINE = row`, `ANALYZE tnew (c)`,
	} {
		if _, err := tx.Exec(q); err != nil {
			t.Fatalf("in tx %s: %v", q, err)
		}
	}
	for _, tc := range []struct{ sql, want string }{
		{`VACUUM`, "VACUUM cannot run inside a transaction block"},
		{`VACUUM (ANALYZE) tt`, "VACUUM cannot run inside a transaction block"},
		{`CLUSTER`, "CLUSTER cannot run inside a transaction block"},
		{`ANALYZE nope`, `relation "nope" does not exist`},
		{`ANALYZE tnew (zz)`, `column "zz" of relation "tnew" does not exist`},
	} {
		if _, err := tx.Exec(tc.sql); err == nil || err.Error() != tc.want {
			t.Fatalf("in tx %s: err=%v, want %q", tc.sql, err, tc.want)
		}
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("rollback: %v", err)
	}
	if _, err := db.Exec(`ANALYZE tnew`); err == nil || err.Error() != `relation "tnew" does not exist` {
		t.Fatalf("ANALYZE rolled-back table: err=%v", err)
	}

	ro, err := db.BeginTx(context.Background(), &stdsql.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ro.Rollback() }()
	if _, err := ro.Exec(`ANALYZE tt`); err != nil {
		t.Fatalf("read-only ANALYZE: %v", err)
	}
	if _, err := ro.Exec(`CLUSTER tt`); err == nil || err.Error() != "cannot execute CLUSTER in a read-only transaction" {
		t.Fatalf("read-only CLUSTER: err=%v", err)
	}
	if _, err := ro.Exec(`VACUUM tt`); err == nil || err.Error() != "VACUUM cannot run inside a transaction block" {
		t.Fatalf("read-only VACUUM: err=%v", err)
	}
}
