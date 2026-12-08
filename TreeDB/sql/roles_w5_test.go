package sql_test

import (
	stdsql "database/sql"
	"errors"
	"testing"

	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func w5RoleErr(t *testing.T, db *stdsql.DB, q, wantCode, wantMsg string) {
	t.Helper()
	_, err := db.Exec(q)
	var se *tdbsql.SQLStateError
	if !errors.As(err, &se) {
		t.Fatalf("%s: want SQLStateError %s %q, got %v", q, wantCode, wantMsg, err)
	}
	if se.Code != wantCode || se.Message != wantMsg {
		t.Fatalf("%s: got %s %q, want %s %q", q, se.Code, se.Message, wantCode, wantMsg)
	}
}

func rolesW5Exec(t *testing.T, db *stdsql.DB, q string) {
	t.Helper()
	if _, err := db.Exec(q); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
}

func TestRolesW5_CreateAlterDrop(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	rolesW5Exec(t, db, `CREATE ROLE regress_r1`)
	rolesW5Exec(t, db, `CREATE USER regress_u1 WITH PASSWORD 'secret' CREATEDB CONNECTION LIMIT -1 VALID UNTIL 'infinity'`)
	rolesW5Exec(t, db, `CREATE GROUP regress_g1`)
	rolesW5Exec(t, db, `CREATE ROLE "Regress_Mixed" NOLOGIN SUPERUSER NOINHERIT REPLICATION BYPASSRLS SYSID 42`)

	w5RoleErr(t, db, `CREATE ROLE regress_r1`, "42710", `role "regress_r1" already exists`)
	w5RoleErr(t, db, `CREATE USER REGRESS_R1`, "42710", `role "regress_r1" already exists`)
	w5RoleErr(t, db, `CREATE ROLE pg_regress`, "42939", `role name "pg_regress" is reserved`)
	w5RoleErr(t, db, `CREATE ROLE public`, "42939", `role name "public" is reserved`)
	w5RoleErr(t, db, `CREATE ROLE none`, "42939", `role name "none" is reserved`)
	w5RoleErr(t, db, `CREATE ROLE current_user`, "42939", `CURRENT_USER cannot be used as a role name here`)
	w5RoleErr(t, db, `CREATE ROLE regress_x LOGIN NOLOGIN`, "42601", `conflicting or redundant options`)
	w5RoleErr(t, db, `CREATE ROLE regress_x CONNECTION LIMIT -2`, "22023", `invalid connection limit: -2`)

	rolesW5Exec(t, db, `ALTER ROLE regress_r1 WITH LOGIN PASSWORD NULL`)
	rolesW5Exec(t, db, `ALTER USER regress_u1 NOCREATEDB`)
	rolesW5Exec(t, db, `ALTER ROLE regress_r1`)
	w5RoleErr(t, db, `ALTER ROLE regress_missing LOGIN`, "42704", `role "regress_missing" does not exist`)

	rolesW5Exec(t, db, `ALTER ROLE regress_r1 RENAME TO regress_r2`)
	w5RoleErr(t, db, `ALTER ROLE regress_r1 RENAME TO regress_r3`, "42704", `role "regress_r1" does not exist`)
	w5RoleErr(t, db, `ALTER ROLE regress_r2 RENAME TO regress_u1`, "42710", `role "regress_u1" already exists`)
	w5RoleErr(t, db, `ALTER ROLE regress_r2 RENAME TO pg_x`, "42939", `role name "pg_x" is reserved`)
	rolesW5Exec(t, db, `ALTER GROUP regress_g1 RENAME TO regress_g2`)

	// A failing multi-name DROP must not drop anything.
	w5RoleErr(t, db, `DROP ROLE regress_r2, regress_missing`, "42704", `role "regress_missing" does not exist`)
	w5RoleErr(t, db, `CREATE ROLE regress_r2`, "42710", `role "regress_r2" already exists`)
	w5RoleErr(t, db, `DROP ROLE regress_r2, regress_r2`, "42704", `role "regress_r2" does not exist`)

	rolesW5Exec(t, db, `DROP ROLE IF EXISTS regress_r2, regress_missing, "Regress_Mixed"`)
	rolesW5Exec(t, db, `DROP USER regress_u1`)
	rolesW5Exec(t, db, `DROP GROUP IF EXISTS regress_g2`)
	w5RoleErr(t, db, `DROP ROLE regress_u1`, "42704", `role "regress_u1" does not exist`)
	w5RoleErr(t, db, `DROP ROLE regress_mixed`, "42704", `role "regress_mixed" does not exist`)
	rolesW5Exec(t, db, `CREATE ROLE regress_r2`) // name reusable after drop

	// A new connector starts with an empty, independent role registry.
	db2 := tdbsql.OpenDB(mgr)
	defer func() { _ = db2.Close() }()
	rolesW5Exec(t, db2, `CREATE ROLE regress_r2`)
}

func TestRolesW5_FailClosed(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()
	rolesW5Exec(t, db, `CREATE ROLE regress_fc`)

	unsupported := []string{
		`CREATE ROLE regress_a IN ROLE regress_fc`,
		`CREATE ROLE regress_a ROLE regress_fc`,
		`CREATE ROLE regress_a ADMIN regress_fc`,
		`CREATE ROLE regress_a USER regress_fc`,
		`CREATE ROLE regress_a UNENCRYPTED PASSWORD 'x'`,
		`CREATE USER MAPPING FOR regress_fc SERVER s`,
		`ALTER ROLE regress_fc SET search_path = public`,
		`ALTER ROLE regress_fc RESET ALL`,
		`ALTER ROLE regress_fc IN DATABASE d SET x = 1`,
		`ALTER ROLE ALL SET x = 1`,
		`ALTER ROLE current_user LOGIN`,
		`ALTER GROUP regress_fc ADD USER regress_fc`,
		`DROP ROLE current_user`,
		`DROP ROLE public`,
	}
	for _, q := range unsupported {
		if _, err := db.Exec(q); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Errorf("%s: want ErrUnsupportedSQL, got %v", q, err)
		}
	}
	syntax := []string{
		`CREATE ROLE regress_a FOO`,
		`CREATE ROLE regress_a CONNECTION LIMIT x`,
		`ALTER ROLE regress_fc SYSID 3`,
		`ALTER ROLE regress_fc RENAME regress_b`,
		`DROP ROLE IF regress_fc`,
	}
	for _, q := range syntax {
		if _, err := db.Exec(q); !errors.Is(err, tdbsql.ErrSyntax) {
			t.Errorf("%s: want ErrSyntax, got %v", q, err)
		}
	}

	// Role DDL is not transactional: refuse inside a transaction block.
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`CREATE ROLE regress_tx`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("CREATE ROLE in tx: want ErrUnsupportedSQL, got %v", err)
	}
	_ = tx.Rollback()
	rolesW5Exec(t, db, `CREATE ROLE regress_tx`)
}

func TestRolesW5_ParseOptions(t *testing.T) {
	stmt, err := tdbsql.Parse(`CREATE USER regress_p WITH ENCRYPTED PASSWORD 'pw' NOSUPERUSER CONNECTION LIMIT 5 VALID UNTIL '2030-01-01'`)
	if err != nil {
		t.Fatal(err)
	}
	rs, ok := stmt.(*tdbsql.RoleStmt)
	if !ok {
		t.Fatalf("got %T, want *RoleStmt", stmt)
	}
	o := rs.Options
	if rs.Kind != tdbsql.RoleCreate || rs.Keyword != "USER" || len(rs.Names) != 1 || rs.Names[0] != "regress_p" {
		t.Fatalf("unexpected stmt %+v", rs)
	}
	if o.Password == nil || *o.Password != "pw" || o.Superuser == nil || *o.Superuser ||
		o.ConnLimit == nil || *o.ConnLimit != 5 || o.ValidUntil == nil || *o.ValidUntil != "2030-01-01" || o.Login != nil {
		t.Fatalf("unexpected options %+v", o)
	}
	if rs.CommandTag() != "CREATE ROLE" {
		t.Fatalf("tag = %q", rs.CommandTag())
	}
	for q, tag := range map[string]string{
		`DROP USER IF EXISTS a, b`:      "DROP ROLE",
		`ALTER USER a RENAME TO b`:      "ALTER ROLE",
		`ALTER ROLE a NOLOGIN`:          "ALTER ROLE",
		`CREATE GROUP g`:                "CREATE ROLE",
		`DROP GROUP g;`:                 "DROP ROLE",
		`ALTER ROLE "A" WITH SUPERUSER`: "ALTER ROLE",
	} {
		st, err := tdbsql.Parse(q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		if got := st.(*tdbsql.RoleStmt).CommandTag(); got != tag {
			t.Errorf("%s: tag %q, want %q", q, got, tag)
		}
	}
}
