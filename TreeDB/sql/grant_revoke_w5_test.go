package sql_test

import (
	"errors"
	"strings"
	"testing"

	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func TestGrantRevokeW5_Parse(t *testing.T) {
	cases := []struct {
		q        string
		revoke   bool
		roleMem  bool
		objType  string
		objects  []string
		grantees []string
	}{
		{`GRANT SELECT ON t TO alice`, false, false, "TABLE", []string{"t"}, []string{"alice"}},
		{`GRANT SELECT, INSERT (a, b), UPDATE (b) ON TABLE public.t, u TO alice, PUBLIC WITH GRANT OPTION GRANTED BY CURRENT_USER`, false, false, "TABLE", []string{"t", "u"}, []string{"alice", "PUBLIC"}},
		{`GRANT ALL PRIVILEGES ON t TO GROUP staff;`, false, false, "TABLE", []string{"t"}, []string{"staff"}},
		{`GRANT ALL ON ALL TABLES IN SCHEMA public TO bob`, false, false, "ALL TABLES IN SCHEMA", []string{"public"}, []string{"bob"}},
		{`GRANT USAGE, SELECT ON SEQUENCE s1 TO bob`, false, false, "SEQUENCE", []string{"s1"}, []string{"bob"}},
		{`GRANT USAGE ON SCHEMA public TO bob`, false, false, "SCHEMA", []string{"public"}, []string{"bob"}},
		{`GRANT CONNECT, TEMP ON DATABASE treedb TO bob`, false, false, "DATABASE", []string{"treedb"}, []string{"bob"}},
		{`GRANT EXECUTE ON FUNCTION f(int, text), g TO bob`, false, false, "FUNCTION", []string{"f", "g"}, []string{"bob"}},
		{`REVOKE GRANT OPTION FOR SELECT ON t FROM alice CASCADE`, true, false, "TABLE", []string{"t"}, []string{"alice"}},
		{`REVOKE ALL ON t FROM PUBLIC RESTRICT`, true, false, "TABLE", []string{"t"}, []string{"PUBLIC"}},
		{`GRANT admins, "Ops" TO alice WITH ADMIN OPTION GRANTED BY bob`, false, true, "", nil, []string{"alice"}},
		{`GRANT admins TO alice WITH INHERIT FALSE`, false, true, "", nil, []string{"alice"}},
		{`REVOKE ADMIN OPTION FOR admins FROM alice CASCADE`, true, true, "", nil, []string{"alice"}},
		{`REVOKE admins FROM alice`, true, true, "", nil, []string{"alice"}},
	}
	for _, tc := range cases {
		st, err := tdbsql.Parse(tc.q)
		if err != nil {
			t.Fatalf("%s: %v", tc.q, err)
		}
		g, ok := st.(*tdbsql.GrantStmt)
		if !ok {
			t.Fatalf("%s: got %T", tc.q, st)
		}
		if g.Revoke != tc.revoke || g.RoleMembership != tc.roleMem || g.ObjectType != tc.objType ||
			strings.Join(g.Objects, ",") != strings.Join(tc.objects, ",") || strings.Join(g.Grantees, ",") != strings.Join(tc.grantees, ",") {
			t.Fatalf("%s: got %+v", tc.q, g)
		}
	}
}

func TestGrantRevokeW5_ParseErrors(t *testing.T) {
	unsupported := []string{
		`GRANT USAGE ON TYPE mytype TO bob`,
		`GRANT USAGE ON LANGUAGE plpgsql TO bob`,
		`GRANT USAGE ON FOREIGN DATA WRAPPER w TO bob`,
		`GRANT CREATE ON TABLESPACE ts TO bob`,
	}
	for _, q := range unsupported {
		if _, err := tdbsql.Parse(q); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("%s: want ErrUnsupportedSQL, got %v", q, err)
		}
	}
	syntax := []string{
		`GRANT SELECT ON t`,
		`GRANT SELECT TO bob`,
		`GRANT ON t TO bob`,
		`REVOKE SELECT ON t TO bob`,
		`GRANT admins FROM bob`,
		`GRANT SELECT ON t TO bob CASCADE`,
		`GRANT admins TO bob WITH GRANT OPTION`,
	}
	for _, q := range syntax {
		if _, err := tdbsql.Parse(q); !errors.Is(err, tdbsql.ErrSyntax) {
			t.Fatalf("%s: want ErrSyntax, got %v", q, err)
		}
	}
}

func TestGrantRevokeW5_Exec(t *testing.T) {
	mgr, cleanup := openNativeSQLTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	for _, q := range []string{
		`CREATE TABLE t (id INT PRIMARY KEY, a TEXT) ENGINE = row`,
		`CREATE VIEW v AS SELECT id FROM t`,
		`INSERT INTO t (id, a) VALUES (1, 'x')`,
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	ok := []string{
		`GRANT SELECT ON t TO alice`,
		`GRANT SELECT (id, a), UPDATE (a) ON public.t TO alice WITH GRANT OPTION`,
		`GRANT SELECT ON v, t TO PUBLIC`,
		`REVOKE ALL PRIVILEGES ON TABLE t FROM alice CASCADE`,
		`GRANT ALL ON ALL TABLES IN SCHEMA public TO nobody_known`,
		`GRANT USAGE ON SCHEMA public TO bob`,
		`GRANT USAGE, SELECT ON SEQUENCE t_id_seq TO bob`,
		`GRANT CONNECT ON DATABASE treedb TO bob`,
		`GRANT EXECUTE ON FUNCTION f(integer) TO bob`,
		`GRANT unknown_role TO alice`,
		`REVOKE unknown_role FROM alice`,
	}
	for _, q := range ok {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	bad := []struct{ q, want string }{
		{`GRANT SELECT ON missing TO alice`, `relation "missing" does not exist`},
		{`REVOKE SELECT ON t, missing FROM alice`, `relation "missing" does not exist`},
		{`GRANT SELECT (nope) ON t TO alice`, `column "nope" of relation "t" does not exist`},
		{`GRANT USAGE ON SCHEMA nope TO bob`, `schema "nope" does not exist`},
		{`GRANT SELECT ON ALL TABLES IN SCHEMA nope TO bob`, `schema "nope" does not exist`},
		{`GRANT EXECUTE ON t TO bob`, `invalid privilege type EXECUTE for relation`},
		{`GRANT DELETE ON SEQUENCE s TO bob`, `invalid privilege type DELETE for sequence`},
		{`GRANT SELECT (a) ON SEQUENCE s TO bob`, `column privileges are only valid for relations`},
		{`GRANT DELETE (a) ON t TO bob`, `invalid privilege type DELETE for column`},
		{`GRANT frobnicate ON t TO bob`, `unrecognized privilege type "frobnicate"`},
	}
	for _, tc := range bad {
		_, err := db.Exec(tc.q)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("%s: want error containing %q, got %v", tc.q, tc.want, err)
		}
	}

	// GRANT is a no-op: data and access are unchanged.
	var n int
	if err := db.QueryRow(`SELECT count(*) FROM t`).Scan(&n); err != nil || n != 1 {
		t.Fatalf("count after GRANT: n=%d err=%v", n, err)
	}

	// Accepted inside an explicit transaction.
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`GRANT SELECT ON t TO alice`); err != nil {
		t.Fatalf("GRANT in tx: %v", err)
	}
	if _, err := tx.Exec(`INSERT INTO t (id, a) VALUES (2, 'y')`); err != nil {
		t.Fatalf("insert in tx: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(`SELECT count(*) FROM t`).Scan(&n); err != nil || n != 2 {
		t.Fatalf("count after tx: n=%d err=%v", n, err)
	}
}
