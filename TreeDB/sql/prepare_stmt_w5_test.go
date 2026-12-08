package sql_test

import (
	"context"
	stdsql "database/sql"
	"errors"
	"reflect"
	"strings"
	"testing"

	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func w5PrepConn(t *testing.T) (*stdsql.DB, *stdsql.Conn) {
	t.Helper()
	mgr, cleanup := openTestManager(t)
	t.Cleanup(cleanup)
	db := tdbsql.OpenDB(mgr)
	t.Cleanup(func() { _ = db.Close() })
	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatalf("conn: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return db, conn
}

func w5PrepExec(t *testing.T, conn *stdsql.Conn, q string) int64 {
	t.Helper()
	res, err := conn.ExecContext(context.Background(), q)
	if err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	n, _ := res.RowsAffected()
	return n
}

func w5PrepRows(t *testing.T, conn *stdsql.Conn, q string) ([]string, []string) {
	t.Helper()
	rows, err := conn.QueryContext(context.Background(), q)
	if err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	defer func() { _ = rows.Close() }()
	cols, _ := rows.Columns()
	var out []string
	for rows.Next() {
		vals := make([]stdsql.NullString, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatalf("%s: scan: %v", q, err)
		}
		cells := make([]string, len(vals))
		for i, v := range vals {
			cells[i] = "<NULL>"
			if v.Valid {
				cells[i] = v.String
			}
		}
		out = append(out, strings.Join(cells, "|"))
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("%s: rows: %v", q, err)
	}
	return cols, out
}

func w5PrepExecErr(t *testing.T, conn *stdsql.Conn, q, want string) error {
	t.Helper()
	_, err := conn.ExecContext(context.Background(), q)
	if err == nil {
		t.Fatalf("%s: expected error containing %q", q, want)
	}
	if !strings.Contains(err.Error(), want) {
		t.Fatalf("%s: error %q does not contain %q", q, err, want)
	}
	return err
}

func TestPrepareExecuteW5_DMLAndSelect(t *testing.T) {
	_, conn := w5PrepConn(t)
	w5PrepExec(t, conn, `CREATE TABLE pt (id INT PRIMARY KEY, name TEXT, qty INT)`)

	w5PrepExec(t, conn, `PREPARE ins (int, text, int) AS INSERT INTO pt VALUES ($1, $2, $3)`)
	if n := w5PrepExec(t, conn, `EXECUTE ins(1, 'a', 10)`); n != 1 {
		t.Fatalf("EXECUTE ins rows affected = %d, want 1", n)
	}
	w5PrepExec(t, conn, `EXECUTE ins (2, 'b', 20)`)
	// Declared int type coerces a quoted literal.
	w5PrepExec(t, conn, `EXECUTE ins('3', 'c', 1 + 29)`)

	w5PrepExec(t, conn, `PREPARE sel(int) AS SELECT name, qty FROM pt WHERE id >= $1 ORDER BY id`)
	if _, got := w5PrepRows(t, conn, `EXECUTE sel(2)`); !reflect.DeepEqual(got, []string{"b|20", "c|30"}) {
		t.Fatalf("EXECUTE sel(2) = %v", got)
	}

	w5PrepExec(t, conn, `PREPARE upd AS UPDATE pt SET qty = qty + $2 WHERE id = $1`)
	if n := w5PrepExec(t, conn, `EXECUTE upd(1, 5)`); n != 1 {
		t.Fatalf("EXECUTE upd rows affected = %d, want 1", n)
	}
	w5PrepExec(t, conn, `PREPARE del(int) AS DELETE FROM pt WHERE id = $1`)
	if n := w5PrepExec(t, conn, `EXECUTE del(2)`); n != 1 {
		t.Fatalf("EXECUTE del rows affected = %d, want 1", n)
	}
	if _, got := w5PrepRows(t, conn, `EXECUTE sel(0)`); !reflect.DeepEqual(got, []string{"a|15", "c|30"}) {
		t.Fatalf("after upd/del EXECUTE sel(0) = %v", got)
	}

	// Parameterless statement, EXECUTE without parens, case-folded names.
	w5PrepExec(t, conn, `PREPARE CountAll AS SELECT count(*) FROM pt`)
	if _, got := w5PrepRows(t, conn, `EXECUTE countall`); !reflect.DeepEqual(got, []string{"2"}) {
		t.Fatalf("EXECUTE countall = %v", got)
	}
	// Exec of a SELECT prepared statement reports the row count.
	if n := w5PrepExec(t, conn, `EXECUTE sel(0)`); n != 2 {
		t.Fatalf("Exec EXECUTE sel rows = %d, want 2", n)
	}
}

func TestPrepareExecuteW5_ValuesAndTypedParams(t *testing.T) {
	_, conn := w5PrepConn(t)
	w5PrepExec(t, conn, `PREPARE v AS VALUES (1, 'x'), (2, 'y')`)
	cols, got := w5PrepRows(t, conn, `EXECUTE v`)
	if !reflect.DeepEqual(cols, []string{"column1", "column2"}) || !reflect.DeepEqual(got, []string{"1|x", "2|y"}) {
		t.Fatalf("EXECUTE v cols=%v rows=%v", cols, got)
	}
	w5PrepExec(t, conn, `PREPARE add1(int) AS SELECT $1 + 1`)
	if _, got := w5PrepRows(t, conn, `EXECUTE add1('41')`); !reflect.DeepEqual(got, []string{"42"}) {
		t.Fatalf("EXECUTE add1('41') = %v", got)
	}
}

func TestPrepareExecuteW5_RegistryErrors(t *testing.T) {
	db, conn := w5PrepConn(t)
	w5PrepExec(t, conn, `PREPARE q(int) AS SELECT $1`)
	w5PrepExecErr(t, conn, `PREPARE q AS SELECT 1`, `prepared statement "q" already exists`)
	w5PrepExecErr(t, conn, `EXECUTE nope`, `prepared statement "nope" does not exist`)
	w5PrepExecErr(t, conn, `DEALLOCATE nope`, `prepared statement "nope" does not exist`)
	w5PrepExecErr(t, conn, `EXECUTE q`, `wrong number of parameters for prepared statement "q"`)
	w5PrepExecErr(t, conn, `EXECUTE q(1, 2)`, `wrong number of parameters for prepared statement "q"`)

	// Session scoped: another connection does not see q.
	other, err := db.Conn(context.Background())
	if err != nil {
		t.Fatalf("other conn: %v", err)
	}
	defer func() { _ = other.Close() }()
	w5PrepExecErr(t, other, `EXECUTE q(1)`, `prepared statement "q" does not exist`)

	// DEALLOCATE frees the name for reuse; DEALLOCATE PREPARE and ALL forms.
	w5PrepExec(t, conn, `DEALLOCATE q`)
	w5PrepExecErr(t, conn, `EXECUTE q(1)`, `does not exist`)
	w5PrepExec(t, conn, `PREPARE q AS SELECT 2`)
	if _, got := w5PrepRows(t, conn, `EXECUTE q`); !reflect.DeepEqual(got, []string{"2"}) {
		t.Fatalf("re-prepared q = %v", got)
	}
	w5PrepExec(t, conn, `DEALLOCATE PREPARE q`)
	w5PrepExec(t, conn, `PREPARE a AS SELECT 1`)
	w5PrepExec(t, conn, `PREPARE b AS SELECT 2`)
	w5PrepExec(t, conn, `DEALLOCATE ALL`)
	w5PrepExecErr(t, conn, `EXECUTE a`, `does not exist`)
	w5PrepExecErr(t, conn, `EXECUTE b`, `does not exist`)
}

func TestPrepareExecuteW5_NotTransactional(t *testing.T) {
	_, conn := w5PrepConn(t)
	ctx := context.Background()
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `PREPARE inside AS SELECT 7`); err != nil {
		t.Fatalf("PREPARE in tx: %v", err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("rollback: %v", err)
	}
	if _, got := w5PrepRows(t, conn, `EXECUTE inside`); !reflect.DeepEqual(got, []string{"7"}) {
		t.Fatalf("EXECUTE after rollback = %v", got)
	}
}

func TestPrepareExecuteW5_FailClosed(t *testing.T) {
	_, conn := w5PrepConn(t)
	for _, q := range []string{
		`PREPARE c AS CREATE TABLE x (id INT PRIMARY KEY)`,
		`PREPARE e AS EXPLAIN SELECT 1`,
		`PREPARE TRANSACTION 'gid'`,
		`PREPARE n AS EXECUTE other`,
	} {
		_, err := conn.ExecContext(context.Background(), q)
		if !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("%s: err = %v, want ErrUnsupportedSQL", q, err)
		}
	}
	for _, q := range []string{
		`PREPARE`,
		`PREPARE p AS`,
		`PREPARE p (int AS SELECT 1`,
		`EXECUTE`,
		`DEALLOCATE`,
	} {
		if _, err := conn.ExecContext(context.Background(), q); !errors.Is(err, tdbsql.ErrSyntax) {
			t.Fatalf("%s: err = %v, want ErrSyntax", q, err)
		}
	}
}
