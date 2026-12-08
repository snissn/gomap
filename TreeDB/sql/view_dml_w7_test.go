package sql_test

import (
	"context"
	stdsql "database/sql"
	"errors"
	"testing"

	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func w7ViewDMLExec(t *testing.T, db *stdsql.DB, q string, args ...any) int64 {
	t.Helper()
	res, err := db.Exec(q, args...)
	if err != nil {
		t.Fatalf("exec %q: %v", q, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		t.Fatalf("RowsAffected %q: %v", q, err)
	}
	return n
}

func w7ViewDMLAssertNotUpdatable(t *testing.T, err error, desc string) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s: expected error, got nil", desc)
	}
	if !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("%s: err = %v, want ErrUnsupportedSQL", desc, err)
	}
	var stater interface{ SQLState() string }
	if !errors.As(err, &stater) || stater.SQLState() != "55000" {
		gotCode := ""
		if stater != nil {
			gotCode = stater.SQLState()
		}
		t.Fatalf("%s: SQLState = %q (err=%v), want 55000", desc, gotCode, err)
	}
}

func TestW7ViewDMLSimpleInsertUpdateDelete(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	w7ViewDMLExec(t, db, `CREATE TABLE items (id INT PRIMARY KEY, name TEXT NOT NULL, active BOOLEAN, price INT)`)
	w7ViewDMLExec(t, db, `CREATE VIEW v_all AS SELECT * FROM items`)
	w7ViewDMLExec(t, db, `CREATE VIEW v_active AS SELECT id AS item_id, name AS item_name, price FROM items WHERE active = true`)

	// INSERT via SELECT * view (positional and explicit columns).
	if n := w7ViewDMLExec(t, db, `INSERT INTO v_all VALUES (1, 'alpha', true, 10)`); n != 1 {
		t.Fatalf("positional insert into v_all: affected=%d, want 1", n)
	}
	if n := w7ViewDMLExec(t, db, `INSERT INTO v_all (id, name, active, price) VALUES (2, 'beta', false, 20), (3, 'gamma', true, 30)`); n != 2 {
		t.Fatalf("multi-row insert into v_all: affected=%d, want 2", n)
	}

	// UPDATE and DELETE via SELECT * view.
	if n := w7ViewDMLExec(t, db, `UPDATE v_all SET price = price + 5 WHERE id = 1`); n != 1 {
		t.Fatalf("update v_all: affected=%d, want 1", n)
	}
	if n := w7ViewDMLExec(t, db, `DELETE FROM v_all WHERE id = 2`); n != 1 {
		t.Fatalf("delete v_all: affected=%d, want 1", n)
	}

	// INSERT via projected/aliased view (explicit and positional).
	if n := w7ViewDMLExec(t, db, `INSERT INTO v_active (item_id, item_name, price) VALUES (4, 'delta', 40)`); n != 1 {
		t.Fatalf("insert into v_active: affected=%d, want 1", n)
	}
	if n := w7ViewDMLExec(t, db, `INSERT INTO v_active VALUES (5, 'eps', 50)`); n != 1 {
		t.Fatalf("positional insert into v_active: affected=%d, want 1", n)
	}
	// Rows 4 and 5 have active = NULL so they are in items but NOT visible through v_active.
	var totalCount int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM items`).Scan(&totalCount); err != nil {
		t.Fatalf("count items: %v", err)
	}
	if totalCount != 4 {
		t.Fatalf("items count = %d, want 4", totalCount)
	}

	// UPDATE via filtered view must AND the view's WHERE predicate (only rows 1 and 3 have active = true).
	if n := w7ViewDMLExec(t, db, `UPDATE v_active SET price = 99`); n != 2 {
		t.Fatalf("update v_active: affected=%d, want 2", n)
	}
	// Verify row 4 (active IS NULL) was NOT updated.
	var p4 int64
	if err := db.QueryRow(`SELECT price FROM items WHERE id = 4`).Scan(&p4); err != nil {
		t.Fatalf("query price id=4: %v", err)
	}
	if p4 != 40 {
		t.Fatalf("row 4 price = %d, want 40 (unchanged)", p4)
	}

	// Verify operator precedence when user WHERE has OR: (active = true) AND (id = 1 OR id = 4).
	if n := w7ViewDMLExec(t, db, `UPDATE v_active SET item_name = 'alpha_v2' WHERE item_id = 1 OR item_id = 4`); n != 1 {
		t.Fatalf("update v_active with OR: affected=%d, want 1", n)
	}
	var name1, name4 string
	if err := db.QueryRow(`SELECT name FROM items WHERE id = 1`).Scan(&name1); err != nil {
		t.Fatalf("query name id=1: %v", err)
	}
	if err := db.QueryRow(`SELECT name FROM items WHERE id = 4`).Scan(&name4); err != nil {
		t.Fatalf("query name id=4: %v", err)
	}
	if name1 != "alpha_v2" || name4 != "delta" {
		t.Fatalf("got name1=%q name4=%q, want alpha_v2 / delta", name1, name4)
	}

	// DELETE via filtered view with OR predicate only deletes active row 1, leaving row 4 intact.
	if n := w7ViewDMLExec(t, db, `DELETE FROM v_active WHERE item_id = 1 OR item_id = 4`); n != 1 {
		t.Fatalf("delete v_active with OR: affected=%d, want 1", n)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM items`).Scan(&totalCount); err != nil {
		t.Fatalf("count items after delete: %v", err)
	}
	if totalCount != 3 {
		t.Fatalf("items count after delete = %d, want 3", totalCount)
	}
}

func TestW7ViewDMLReturningAndAliases(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	w7ViewDMLExec(t, db, `CREATE TABLE users (id INT PRIMARY KEY, full_name TEXT NOT NULL, role TEXT)`)
	w7ViewDMLExec(t, db, `CREATE VIEW v_users AS SELECT u.id AS uid, u.full_name AS uname FROM users AS u WHERE u.role = 'member'`)

	// INSERT ... RETURNING * exposes view columns with view aliases.
	rows, err := db.Query(`INSERT INTO v_users (uid, uname) VALUES (1, 'Alice') RETURNING *`)
	if err != nil {
		t.Fatalf("insert returning *: %v", err)
	}
	cols, err := rows.Columns()
	if err != nil {
		t.Fatalf("columns: %v", err)
	}
	if len(cols) != 2 || cols[0] != "uid" || cols[1] != "uname" {
		t.Fatalf("INSERT RETURNING * cols = %v, want [uid uname]", cols)
	}
	if !rows.Next() {
		t.Fatalf("expected 1 row from INSERT RETURNING *")
	}
	var gotID int64
	var gotName string
	if err := rows.Scan(&gotID, &gotName); err != nil {
		t.Fatalf("scan: %v", err)
	}
	_ = rows.Close()
	if gotID != 1 || gotName != "Alice" {
		t.Fatalf("INSERT RETURNING * got (%d, %q), want (1, Alice)", gotID, gotName)
	}

	// Make row 1 visible through v_users.
	w7ViewDMLExec(t, db, `UPDATE users SET role = 'member' WHERE id = 1`)

	// UPDATE with table alias + RETURNING view columns.
	rows, err = db.Query(`UPDATE v_users AS vu SET uname = 'Alice B' WHERE vu.uid = 1 RETURNING vu.uid, vu.uname`)
	if err != nil {
		t.Fatalf("update returning: %v", err)
	}
	cols, err = rows.Columns()
	if err != nil {
		t.Fatalf("update returning cols: %v", err)
	}
	if len(cols) != 2 || cols[0] != "uid" || cols[1] != "uname" {
		t.Fatalf("UPDATE RETURNING cols = %v, want [uid uname]", cols)
	}
	if !rows.Next() {
		t.Fatalf("expected 1 row from UPDATE RETURNING")
	}
	if err := rows.Scan(&gotID, &gotName); err != nil {
		t.Fatalf("scan update returning: %v", err)
	}
	_ = rows.Close()
	if gotID != 1 || gotName != "Alice B" {
		t.Fatalf("UPDATE RETURNING got (%d, %q), want (1, Alice B)", gotID, gotName)
	}

	// DELETE ... RETURNING *.
	rows, err = db.Query(`DELETE FROM v_users WHERE uid = 1 RETURNING *`)
	if err != nil {
		t.Fatalf("delete returning *: %v", err)
	}
	if !rows.Next() {
		t.Fatalf("expected 1 row from DELETE RETURNING *")
	}
	if err := rows.Scan(&gotID, &gotName); err != nil {
		t.Fatalf("scan delete returning: %v", err)
	}
	_ = rows.Close()
	if gotID != 1 || gotName != "Alice B" {
		t.Fatalf("DELETE RETURNING * got (%d, %q), want (1, Alice B)", gotID, gotName)
	}
}

func TestW7ViewDMLTransactionsAndRollback(t *testing.T) {
	mgr, cleanup := openNativeSQLTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	w7ViewDMLExec(t, db, `CREATE TABLE accounts (id INT PRIMARY KEY, owner TEXT NOT NULL, balance INT) ENGINE = row`)
	w7ViewDMLExec(t, db, `INSERT INTO accounts VALUES (1, 'alice', 100), (2, 'bob', 200)`)
	w7ViewDMLExec(t, db, `CREATE VIEW v_rich AS SELECT id AS aid, owner, balance FROM accounts WHERE balance >= 100`)

	ctx := context.Background()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	var retID int64
	if err := tx.QueryRow(`INSERT INTO v_rich (aid, owner, balance) VALUES (3, 'carol', 300) RETURNING aid`).Scan(&retID); err != nil {
		t.Fatalf("tx insert returning: %v", err)
	}
	if retID != 3 {
		t.Fatalf("tx insert returning aid = %d, want 3", retID)
	}
	if _, err := tx.Exec(`UPDATE v_rich SET balance = balance + 50 WHERE aid = 1`); err != nil {
		t.Fatalf("tx update view: %v", err)
	}
	if _, err := tx.Exec(`DELETE FROM v_rich WHERE aid = 2`); err != nil {
		t.Fatalf("tx delete view: %v", err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("Rollback: %v", err)
	}

	// After rollback, base table is untouched.
	var cnt, bal1 int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM accounts`).Scan(&cnt); err != nil {
		t.Fatalf("count after rollback: %v", err)
	}
	if err := db.QueryRow(`SELECT balance FROM accounts WHERE id = 1`).Scan(&bal1); err != nil {
		t.Fatalf("bal1 after rollback: %v", err)
	}
	if cnt != 2 || bal1 != 100 {
		t.Fatalf("after rollback cnt=%d bal1=%d, want 2 / 100", cnt, bal1)
	}

	// Now commit a transaction through the view.
	tx2, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx 2: %v", err)
	}
	if _, err := tx2.Exec(`UPDATE v_rich SET balance = 150 WHERE aid = 1`); err != nil {
		t.Fatalf("tx2 update: %v", err)
	}
	if _, err := tx2.Exec(`DELETE FROM v_rich WHERE aid = 2`); err != nil {
		t.Fatalf("tx2 delete: %v", err)
	}
	if err := tx2.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	if err := db.QueryRow(`SELECT COUNT(*) FROM accounts`).Scan(&cnt); err != nil {
		t.Fatalf("count after commit: %v", err)
	}
	if err := db.QueryRow(`SELECT balance FROM accounts WHERE id = 1`).Scan(&bal1); err != nil {
		t.Fatalf("bal1 after commit: %v", err)
	}
	if cnt != 1 || bal1 != 150 {
		t.Fatalf("after commit cnt=%d bal1=%d, want 1 / 150", cnt, bal1)
	}
}

func TestW7ViewDMLNestedViewsAndConstraints(t *testing.T) {
	mgr, cleanup := openNativeSQLTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	w7ViewDMLExec(t, db, `CREATE TABLE products (id INT PRIMARY KEY, name TEXT NOT NULL, active BOOLEAN, price INT CHECK (price > 0)) ENGINE = row`)
	w7ViewDMLExec(t, db, `INSERT INTO products VALUES (1, 'a', true, 10), (2, 'b', true, 50), (3, 'c', false, 60)`)
	w7ViewDMLExec(t, db, `CREATE VIEW v1 AS SELECT id AS pid, name, price FROM products WHERE active = true`)
	w7ViewDMLExec(t, db, `CREATE VIEW v2 AS SELECT pid AS id2, name AS n2, price FROM v1 WHERE price >= 20`)

	// Only row 2 matches both active = true AND price >= 20.
	if n := w7ViewDMLExec(t, db, `UPDATE v2 SET n2 = 'b_updated'`); n != 1 {
		t.Fatalf("update nested view v2: affected=%d, want 1", n)
	}
	var n1, n2, n3 string
	_ = db.QueryRow(`SELECT name FROM products WHERE id = 1`).Scan(&n1)
	_ = db.QueryRow(`SELECT name FROM products WHERE id = 2`).Scan(&n2)
	_ = db.QueryRow(`SELECT name FROM products WHERE id = 3`).Scan(&n3)
	if n1 != "a" || n2 != "b_updated" || n3 != "c" {
		t.Fatalf("nested view update got (%q, %q, %q), want (a, b_updated, c)", n1, n2, n3)
	}

	// CHECK constraint on base table must still be enforced through view INSERT.
	if _, err := db.Exec(`INSERT INTO v2 (id2, n2, price) VALUES (4, 'bad', -5)`); !errors.Is(err, tdbsql.ErrCheckViolation) {
		t.Fatalf("CHECK violation through view: got %v, want ErrCheckViolation", err)
	}
}

func TestW7ViewDMLNonUpdatableFailClosed(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	w7ViewDMLExec(t, db, `CREATE TABLE t1 (id INT PRIMARY KEY, grp TEXT, val INT)`)
	w7ViewDMLExec(t, db, `CREATE TABLE t2 (id INT PRIMARY KEY, label TEXT)`)
	w7ViewDMLExec(t, db, `INSERT INTO t1 VALUES (1, 'a', 10)`)
	w7ViewDMLExec(t, db, `INSERT INTO t2 VALUES (1, 'x')`)

	nonUpdatableViews := []struct {
		name string
		ddl  string
	}{
		{"v_distinct", `CREATE VIEW v_distinct AS SELECT DISTINCT grp FROM t1`},
		{"v_groupby", `CREATE VIEW v_groupby AS SELECT grp, SUM(val) AS s FROM t1 GROUP BY grp`},
		{"v_agg", `CREATE VIEW v_agg AS SELECT COUNT(*) AS c FROM t1`},
		{"v_limit", `CREATE VIEW v_limit AS SELECT id, val FROM t1 LIMIT 5`},
		{"v_offset", `CREATE VIEW v_offset AS SELECT id, val FROM t1 OFFSET 1`},
		{"v_join", `CREATE VIEW v_join AS SELECT t1.id, t2.label FROM t1 JOIN t2 ON t1.id = t2.id`},
		{"v_expr", `CREATE VIEW v_expr AS SELECT id, val + 1 AS val2 FROM t1`},
		{"v_window", `CREATE VIEW v_window AS SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS rn FROM t1`},
		{"v_cte", `CREATE VIEW v_cte AS WITH c AS (SELECT id FROM t1) SELECT id FROM c`},
		{"v_const", `CREATE VIEW v_const AS SELECT 1 AS one`},
	}

	for _, tc := range nonUpdatableViews {
		w7ViewDMLExec(t, db, tc.ddl)
		_, err := db.Exec(`INSERT INTO ` + tc.name + ` VALUES (1)`)
		w7ViewDMLAssertNotUpdatable(t, err, "INSERT "+tc.name)
		_, err = db.Exec(`UPDATE ` + tc.name + ` SET id = 2`)
		w7ViewDMLAssertNotUpdatable(t, err, "UPDATE "+tc.name)
		_, err = db.Exec(`DELETE FROM ` + tc.name)
		w7ViewDMLAssertNotUpdatable(t, err, "DELETE "+tc.name)
	}

	// Unexposed column in INSERT / UPDATE / DELETE / RETURNING fails closed.
	w7ViewDMLExec(t, db, `CREATE VIEW v_sub AS SELECT id FROM t1`)
	_, err := db.Exec(`INSERT INTO v_sub (id, val) VALUES (2, 20)`)
	w7ViewDMLAssertNotUpdatable(t, err, "INSERT unexposed column")
	_, err = db.Exec(`UPDATE v_sub SET val = 99 WHERE id = 1`)
	w7ViewDMLAssertNotUpdatable(t, err, "UPDATE unexposed column")
	_, err = db.Exec(`DELETE FROM v_sub WHERE val = 10`)
	w7ViewDMLAssertNotUpdatable(t, err, "DELETE unexposed column in WHERE")
	_, err = db.Query(`INSERT INTO v_sub (id) VALUES (2) RETURNING val`)
	w7ViewDMLAssertNotUpdatable(t, err, "RETURNING unexposed column")

	// Duplicate base column mapping fails closed on INSERT / UPDATE.
	w7ViewDMLExec(t, db, `CREATE VIEW v_dup_base AS SELECT id, val AS v1, val AS v2 FROM t1`)
	_, err = db.Exec(`INSERT INTO v_dup_base (id, v1, v2) VALUES (2, 10, 20)`)
	w7ViewDMLAssertNotUpdatable(t, err, "INSERT duplicate base column")
	_, err = db.Exec(`UPDATE v_dup_base SET v1 = 1, v2 = 2 WHERE id = 1`)
	w7ViewDMLAssertNotUpdatable(t, err, "UPDATE duplicate base column")
}

func TestW7ViewDMLMultiTableAndCorrelatedExists(t *testing.T) {
	mgr, cleanup := openNativeSQLTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	w7ViewDMLExec(t, db, `CREATE TABLE t_base (id INT PRIMARY KEY, val INT, secret INT) ENGINE = row`)
	w7ViewDMLExec(t, db, `CREATE TABLE aux (id INT PRIMARY KEY, val INT) ENGINE = row`)
	w7ViewDMLExec(t, db, `INSERT INTO t_base VALUES (1, 10, 999), (2, 20, 888)`)
	w7ViewDMLExec(t, db, `INSERT INTO aux VALUES (1, 77)`)
	w7ViewDMLExec(t, db, `CREATE VIEW v_proj AS SELECT id AS vid, val AS vv FROM t_base`)

	// Unqualified 'val' is NOT exposed by v_proj (which renamed it to vv), so it must
	// bind to aux.val rather than being shadowed by hidden base column t_base.val.
	if n := w7ViewDMLExec(t, db, `UPDATE v_proj SET vv = val FROM aux WHERE v_proj.vid = aux.id`); n != 1 {
		t.Fatalf("UPDATE ... FROM unqualified aux column: affected=%d, want 1", n)
	}
	var gotVal int64
	if err := db.QueryRow(`SELECT val FROM t_base WHERE id = 1`).Scan(&gotVal); err != nil {
		t.Fatalf("select val id=1: %v", err)
	}
	if gotVal != 77 {
		t.Fatalf("t_base.val id=1 = %d, want 77 (from aux.val, not shadowed t_base.val)", gotVal)
	}

	// Hidden base column 'secret' (not in v_proj and not in aux) must fail closed.
	_, err := db.Exec(`UPDATE v_proj SET vv = secret FROM aux WHERE v_proj.vid = aux.id`)
	w7ViewDMLAssertNotUpdatable(t, err, "UPDATE ... FROM hidden base column")

	// Correlated EXISTS referencing view alias/column (v_proj.vid) in UPDATE ... FROM.
	if n := w7ViewDMLExec(t, db, `UPDATE v_proj SET vv = 123 FROM aux AS src WHERE v_proj.vid = src.id AND EXISTS (SELECT 1 FROM aux WHERE aux.id = v_proj.vid)`); n != 1 {
		t.Fatalf("UPDATE ... FROM with correlated EXISTS: affected=%d, want 1", n)
	}
	if err := db.QueryRow(`SELECT val FROM t_base WHERE id = 1`).Scan(&gotVal); err != nil {
		t.Fatalf("select val after EXISTS update: %v", err)
	}
	if gotVal != 123 {
		t.Fatalf("t_base.val after EXISTS update = %d, want 123", gotVal)
	}

	// Multi-table DELETE ... USING with correlated EXISTS referencing v_proj.vid.
	if n := w7ViewDMLExec(t, db, `DELETE FROM v_proj USING aux AS src WHERE v_proj.vid = src.id AND EXISTS (SELECT 1 FROM aux WHERE aux.id = v_proj.vid)`); n != 1 {
		t.Fatalf("DELETE ... USING with correlated EXISTS: affected=%d, want 1", n)
	}
	var remaining int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM t_base`).Scan(&remaining); err != nil {
		t.Fatalf("count remaining: %v", err)
	}
	if remaining != 1 {
		t.Fatalf("remaining rows = %d, want 1", remaining)
	}

	// A view whose own WHERE clause contains a subquery (e.g. correlated NOT EXISTS)
	// must fail closed with ErrUnsupportedSQL / SQLSTATE 55000 rather than deleting invisible rows.
	w7ViewDMLExec(t, db, `CREATE VIEW vf_subq AS SELECT b.id AS vid, b.val AS vv FROM t_base AS b WHERE NOT EXISTS (SELECT 1 FROM aux WHERE aux.id = b.id)`)
	_, err = db.Exec(`DELETE FROM vf_subq USING aux WHERE aux.id = 1`)
	w7ViewDMLAssertNotUpdatable(t, err, "DELETE from view with subquery in view WHERE")
	_, err = db.Exec(`UPDATE vf_subq SET vv = 555`)
	w7ViewDMLAssertNotUpdatable(t, err, "UPDATE view with subquery in view WHERE")
	if err := db.QueryRow(`SELECT COUNT(*) FROM t_base`).Scan(&remaining); err != nil {
		t.Fatalf("count remaining after rejected subquery view DML: %v", err)
	}
	if remaining != 1 {
		t.Fatalf("remaining rows after rejected subquery view DML = %d, want 1", remaining)
	}
}
