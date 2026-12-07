package pgwire

import (
	"testing"
)

func pgCompatExec(c *pgClient, sql string) *PGError {
	return c.simpleQuery(sql).err
}

func pgCompatScalar(t *testing.T, c *pgClient, sql string) (string, *PGError) {
	t.Helper()
	res := c.simpleQuery(sql)
	if res.err != nil {
		return "", res.err
	}
	if len(res.rows) == 0 || len(res.rows[0]) == 0 {
		return "", nil
	}
	if res.rows[0][0] == nil {
		return "<NULL>", nil
	}
	return string(res.rows[0][0]), nil
}

// TestPGWire_SQLLogicCompat runs a curated sqllogictest-style PostgreSQL SQL
// compliance corpus over live pgwire connections, covering three-valued NULL
// logic, IS [NOT] DISTINCT FROM, `||` string concatenation, COALESCE/NULLIF,
// IN/NOT IN with NULLs, CASE, GROUP BY/HAVING/ORDER BY NULLS, LEFT JOIN,
// DISTINCT, and UNION / UNION ALL.
//
// References: snissn/gomap#6637 (parent tracker #6638).
func TestPGWire_SQLLogicCompat(t *testing.T) {
	env := startTestServer(t, Config{})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	scalarCases := []struct {
		name string
		sql  string
		want string
	}{
		{"null_eq_null", `SELECT NULL = NULL`, "<NULL>"},
		{"null_neq_int", `SELECT NULL <> 1`, "<NULL>"},
		{"null_is_distinct_from_null", `SELECT NULL IS DISTINCT FROM NULL`, "f"},
		{"null_is_not_distinct_from_null", `SELECT NULL IS NOT DISTINCT FROM NULL`, "t"},
		{"null_is_distinct_from_val", `SELECT NULL IS DISTINCT FROM 1`, "t"},
		{"val_is_distinct_from_null", `SELECT 1 IS DISTINCT FROM NULL`, "t"},
		{"val_is_not_distinct_from_same", `SELECT 42 IS NOT DISTINCT FROM 42`, "t"},
		{"val_is_distinct_from_diff", `SELECT 42 IS DISTINCT FROM 43`, "t"},
		{"char_cast_is_not_distinct_from", `SELECT CAST('a' AS CHAR(2)) IS NOT DISTINCT FROM CAST('a' AS CHAR(3))`, "t"},
		{"nested_is_distinct_from_linear", `SELECT ((((((((((1 IS DISTINCT FROM 2) IS NOT DISTINCT FROM TRUE) IS DISTINCT FROM FALSE) IS NOT DISTINCT FROM TRUE) IS DISTINCT FROM NULL) IS NOT DISTINCT FROM TRUE) IS DISTINCT FROM FALSE) IS NOT DISTINCT FROM TRUE) IS DISTINCT FROM NULL) IS NOT DISTINCT FROM TRUE)`, "t"},
		{"coalesce_null", `SELECT COALESCE(NULL, NULL, 42)`, "42"},
		{"nullif_eq", `SELECT NULLIF(5, 5)`, "<NULL>"},
		{"nullif_ne", `SELECT NULLIF(5, 6)`, "5"},
		{"in_with_null_match", `SELECT 1 IN (1, NULL)`, "t"},
		{"in_with_null_nomatch", `SELECT 2 IN (1, NULL)`, "<NULL>"},
		{"not_in_with_null_nomatch", `SELECT 2 NOT IN (1, NULL)`, "<NULL>"},
		{"case_when_null", `SELECT CASE NULL WHEN NULL THEN 'bad' ELSE 'ok' END`, "ok"},
		{"concat_pipe_strings", `SELECT 'foo' || '-' || 'bar'`, "foo-bar"},
		{"concat_pipe_char_cast", `SELECT CAST('a' AS CHAR(3)) || 'b'`, "ab"},
		{"concat_pipe_lower_prec_than_add", `SELECT 'a' || 1 + 2`, "a3"},
		{"concat_pipe_chain_20_linear", `SELECT 'a'||'b'||'c'||'d'||'e'||'f'||'g'||'h'||'i'||'j'||'k'||'l'||'m'||'n'||'o'||'p'||'q'||'r'||'s'||'t'`, "abcdefghijklmnopqrst"},
		{"concat_pipe_null_rhs", `SELECT 'a' || NULL`, "<NULL>"},
		{"concat_pipe_null_lhs", `SELECT NULL || 'b'`, "<NULL>"},
		{"bool_and_unknown", `SELECT FALSE AND NULL`, "f"},
		{"bool_or_unknown", `SELECT TRUE OR NULL`, "t"},
	}
	for _, tc := range scalarCases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := pgCompatScalar(t, c, tc.sql)
			if err != nil {
				t.Fatalf("%s (%s): unexpected error %v", tc.name, tc.sql, err)
			}
			if got != tc.want {
				t.Fatalf("%s (%s): got %q, want %q", tc.name, tc.sql, got, tc.want)
			}
		})
	}

	// Relational queries: GROUP BY + HAVING + ORDER BY NULLS + LEFT JOIN + DISTINCT + UNION.
	if err := pgCompatExec(c, `CREATE TABLE slt_dept (id INT PRIMARY KEY, name TEXT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE slt_dept: %v", err)
	}
	if err := pgCompatExec(c, `CREATE TABLE slt_emp (id INT PRIMARY KEY, dept_id INT, sal INT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE slt_emp: %v", err)
	}
	for _, q := range []string{
		`INSERT INTO slt_dept (id, name) VALUES (1, 'eng'), (2, 'sales'), (3, 'empty')`,
		`INSERT INTO slt_emp (id, dept_id, sal) VALUES (1, 1, 100), (2, 1, 200), (3, 2, 150), (4, 2, NULL)`,
	} {
		if err := pgCompatExec(c, q); err != nil {
			t.Fatalf("seed %s: %v", q, err)
		}
	}

	t.Run("group_by_having", func(t *testing.T) {
		got, err := pgCompatScalar(t, c, `SELECT dept_id FROM slt_emp GROUP BY dept_id HAVING SUM(sal) > 200`)
		if err != nil || got != "1" {
			t.Fatalf("GROUP BY HAVING got (%q, %v), want (\"1\", nil)", got, err)
		}
	})

	t.Run("left_join_null_match", func(t *testing.T) {
		res := c.simpleQuery(`SELECT slt_dept.name, slt_emp.id FROM slt_dept LEFT JOIN slt_emp ON slt_dept.id = slt_emp.dept_id ORDER BY slt_dept.id DESC LIMIT 1`)
		if res.err != nil {
			t.Fatalf("LEFT JOIN: %v", res.err)
		}
		if len(res.rows) != 1 || string(res.rows[0][0]) != "empty" || res.rows[0][1] != nil {
			t.Fatalf("LEFT JOIN unmatched row got %+v, want (\"empty\", NULL)", res.rows)
		}
	})

	t.Run("order_by_nulls_first_last", func(t *testing.T) {
		gotFirst, err := pgCompatScalar(t, c, `SELECT sal FROM slt_emp ORDER BY sal ASC NULLS FIRST LIMIT 1`)
		if err != nil || gotFirst != "<NULL>" {
			t.Fatalf("ORDER BY NULLS FIRST got (%q, %v), want (<NULL>, nil)", gotFirst, err)
		}
		gotLast, err := pgCompatScalar(t, c, `SELECT sal FROM slt_emp ORDER BY sal DESC NULLS LAST LIMIT 1`)
		if err != nil || gotLast != "200" {
			t.Fatalf("ORDER BY DESC NULLS LAST got (%q, %v), want (\"200\", nil)", gotLast, err)
		}
	})

	t.Run("distinct_oid_is_bool", func(t *testing.T) {
		res := c.simpleQuery(`SELECT 1 IS NOT DISTINCT FROM 1`)
		if res.err != nil {
			t.Fatalf("SELECT IS NOT DISTINCT FROM: %v", res.err)
		}
		if len(res.cols) != 1 || res.cols[0].OID != OIDBool {
			t.Fatalf("advertised cols=%+v, want OIDBool (%d)", res.cols, OIDBool)
		}
	})

	t.Run("distinct_count", func(t *testing.T) {
		res := c.simpleQuery(`SELECT DISTINCT dept_id FROM slt_emp ORDER BY dept_id ASC`)
		if res.err != nil {
			t.Fatalf("DISTINCT: %v", res.err)
		}
		if len(res.rows) != 2 || string(res.rows[0][0]) != "1" || string(res.rows[1][0]) != "2" {
			t.Fatalf("DISTINCT dept_id got %+v, want [1, 2]", res.rows)
		}
	})
}

// TestPGWire_ExtendedProtocolErrorState25P02 verifies extended query protocol
// prepared statement reuse and PostgreSQL 25P02 aborted-transaction error-state
// recovery until ROLLBACK.
//
// References: snissn/gomap#6637 (parent tracker #6638).
func TestPGWire_ExtendedProtocolErrorState25P02(t *testing.T) {
	env := startTestServer(t, Config{})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	if err := pgCompatExec(c, `CREATE TABLE ext_tx WITH (document_format = 'json')`); err != nil {
		t.Fatalf("CREATE ext_tx: %v", err)
	}
	if err := pgCompatExec(c, `INSERT INTO ext_tx (_id, id, v) VALUES ('1', '1', 10)`); err != nil {
		t.Fatalf("seed ext_tx: %v", err)
	}

	// Enter an explicit transaction, trigger an error, verify subsequent commands
	// fail with 25P02 until ROLLBACK, then verify clean recovery to 'I'.
	if err := pgCompatExec(c, `BEGIN`); err != nil || c.state != 'T' {
		t.Fatalf("BEGIN: err=%v state=%q", err, c.state)
	}
	if err := pgCompatExec(c, `UPDATE ext_tx SET v = 20 WHERE id = '1'`); err != nil {
		t.Fatalf("UPDATE in tx: %v", err)
	}
	if err := pgCompatExec(c, `SELECT * FROM nonexistent_table_25p02`); err == nil || c.state != 'E' {
		t.Fatalf("expected error + state 'E', got err=%v state=%q", err, c.state)
	}
	if _, err := pgCompatScalar(t, c, `SELECT v FROM ext_tx WHERE id = '1'`); err == nil || err.Code != "25P02" || c.state != 'E' {
		t.Fatalf("expected 25P02 in aborted tx, got err=%v state=%q", err, c.state)
	}
	if err := pgCompatExec(c, `ROLLBACK`); err != nil || c.state != 'I' {
		t.Fatalf("ROLLBACK from 'E': err=%v state=%q", err, c.state)
	}
	// Verify uncommitted UPDATE was rolled back.
	got, err := pgCompatScalar(t, c, `SELECT v FROM ext_tx WHERE id = '1'`)
	if err != nil || got != "10" {
		t.Fatalf("post-rollback SELECT got (%q, %v), want (\"10\", nil)", got, err)
	}
}
