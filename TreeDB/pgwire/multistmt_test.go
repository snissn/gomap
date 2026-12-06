package pgwire

import (
	"reflect"
	"strings"
	"testing"
)

type batchStmtResult struct {
	cols []colDesc
	rows [][][]byte
	tag  string
}

type batchQueryResult struct {
	stmts       []batchStmtResult
	empty       bool
	err         *PGError
	afterErrMsg byte // non-zero if a non-ReadyForQuery message arrived after ErrorResponse
	state       byte
}

func (c *pgClient) simpleQueryBatch(sqlStr string) batchQueryResult {
	body := append([]byte(sqlStr), 0)
	_ = c.writeMsg(msgQuery, body)
	_ = c.w.Flush()

	var res batchQueryResult
	var cur batchStmtResult
	hasCur := false

	for {
		t, payload, err := c.readMsg()
		if err != nil {
			res.err = &PGError{Code: "08006", Message: err.Error()}
			return res
		}
		if res.err != nil && t != respReadyForQuery {
			if res.afterErrMsg == 0 {
				res.afterErrMsg = t
			}
			continue
		}
		switch t {
		case respRowDescription:
			cur = batchStmtResult{cols: parseRowDescription(payload)}
			hasCur = true
		case respDataRow:
			cur.rows = append(cur.rows, parseDataRow(payload))
			hasCur = true
		case respCommandComplete:
			cur.tag, _, _ = readCString(payload, 0)
			res.stmts = append(res.stmts, cur)
			cur = batchStmtResult{}
			hasCur = false
		case respEmptyQuery:
			res.empty = true
		case respError:
			if hasCur {
				res.stmts = append(res.stmts, cur)
				cur = batchStmtResult{}
				hasCur = false
			}
			res.err = parseErrorPayload(payload)
		case respReadyForQuery:
			res.state = payload[0]
			c.state = res.state
			return res
		}
	}
}

func collectSplit(s string) ([]string, error) {
	first, rest, err := splitSQLStatements(s)
	if err != nil {
		return nil, err
	}
	if first == "" {
		return nil, nil
	}
	out := make([]string, 0, 1+len(rest))
	out = append(out, first)
	out = append(out, rest...)
	return out, nil
}

func TestSplitSQLStatements(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want []string
	}{
		{
			name: "empty",
			in:   "",
			want: nil,
		},
		{
			name: "whitespace_and_semicolons",
			in:   "  \t\n ; ; ; \r\n ",
			want: nil,
		},
		{
			name: "comments_only",
			in:   "-- line ; comment\n /* block ; /* nested ; */ ; */ ; -- trailing",
			want: nil,
		},
		{
			name: "single_stmt_no_semi",
			in:   "SELECT 1",
			want: []string{"SELECT 1"},
		},
		{
			name: "single_stmt_trailing_semis_and_comments",
			in:   "  ; -- lead\n SELECT 1 ; ; /* trail */ ",
			want: []string{"SELECT 1"},
		},
		{
			name: "simple_multi",
			in:   "BEGIN; INSERT INTO t VALUES (1); COMMIT;",
			want: []string{"BEGIN", "INSERT INTO t VALUES (1)", "COMMIT"},
		},
		{
			name: "single_quoted_semicolons_and_escaped_quotes",
			in:   `SELECT 'a;b'; SELECT 'it''s;ok'; SELECT ''';'`,
			want: []string{`SELECT 'a;b'`, `SELECT 'it''s;ok'`, `SELECT ''';'`},
		},
		{
			name: "escape_string_backslash_and_doubled_quotes",
			in:   `SELECT E'escaped\';semi'; SELECT e'trailing\\'; SELECT E'both''\' ; '; SELECT 4`,
			want: []string{
				`SELECT E'escaped\';semi'`,
				`SELECT e'trailing\\'`,
				`SELECT E'both''\' ; '`,
				`SELECT 4`,
			},
		},
		{
			name: "ident_ending_in_E_before_quote_not_escape_string",
			in:   `SELECT CASE'\'; SELECT 2`,
			want: []string{`SELECT CASE'\'`, `SELECT 2`},
		},
		{
			name: "double_quoted_identifiers_with_semicolons",
			in:   `SELECT "col;1" FROM "tbl""semi;2"; SELECT "x;y"`,
			want: []string{`SELECT "col;1" FROM "tbl""semi;2"`, `SELECT "x;y"`},
		},
		{
			name: "backtick_quoted_identifiers_with_semicolons",
			in:   "CREATE TABLE `review;table` (id bigint NOT NULL PRIMARY KEY); SELECT `a``b;c`",
			want: []string{
				"CREATE TABLE `review;table` (id bigint NOT NULL PRIMARY KEY)",
				"SELECT `a``b;c`",
			},
		},
		{
			name: "line_comments_with_semicolons_and_bare_cr",
			in:   "-- ignore ; this\nSELECT 1 -- inline ; comment\r; SELECT 2 -- bare cr ; \rSELECT 3",
			want: []string{"SELECT 1", "SELECT 2  \rSELECT 3"},
		},
		{
			name: "line_comments_bare_cr_separator",
			in:   "-- comment ; bare cr\rSELECT 1; -- c2\rSELECT 2",
			want: []string{"SELECT 1", "SELECT 2"},
		},
		{
			name: "nested_block_comments_with_semicolons",
			in:   "/* outer ; /* inner ; */ still ; */ SELECT /* mid ; /* deep ; */ */ 1 /* end ; */; SELECT 2",
			want: []string{"SELECT   1", "SELECT 2"},
		},
		{
			name: "dollar_quoted_strings",
			in:   `SELECT $$hello; world$$; SELECT $tag$a; $other$ b; $tag$; SELECT $t_1$x;y$t_1$`,
			want: []string{
				`SELECT $$hello; world$$`,
				`SELECT $tag$a; $other$ b; $tag$`,
				`SELECT $t_1$x;y$t_1$`,
			},
		},
		{
			name: "unquoted_ident_with_dollar_not_dollar_quote",
			in:   `SELECT foo$bar$baz; SELECT 2`,
			want: []string{`SELECT foo$bar$baz`, `SELECT 2`},
		},
		{
			name: "positional_params_not_dollar_quotes",
			in:   `SELECT $1; SELECT $2`,
			want: []string{`SELECT $1`, `SELECT $2`},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := collectSplit(tc.in)
			if err != nil {
				t.Fatalf("splitSQLStatements(%q) unexpected error: %v", tc.in, err)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("splitSQLStatements(%q)\n got: %#v\nwant: %#v", tc.in, got, tc.want)
			}
		})
	}
}

func TestSplitSQLStatements_UnterminatedErrors(t *testing.T) {
	cases := []struct {
		name string
		in   string
	}{
		{"unterminated_block_comment", "/* unclosed comment"},
		{"unterminated_nested_block_comment", "/* outer /* inner */ still open"},
		{"unterminated_block_comment_before_set", "SET application_name = 'ok' /* unclosed"},
		{"unterminated_single_quote", "SELECT 'unterminated; SELECT 2"},
		{"unterminated_escape_quote", `SELECT E'unterminated\'; SELECT 2`},
		{"unterminated_double_quote", `SELECT "unterminated; SELECT 2`},
		{"unterminated_backtick_quote", "SELECT `unterminated; SELECT 2"},
		{"unterminated_dollar_quote", `SELECT $tag$unterminated; SELECT 2`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := splitSQLStatements(tc.in)
			if err == nil {
				t.Fatalf("expected syntax error for %q, got nil", tc.in)
			}
			pgErr := MapError(err)
			if pgErr.Code != SQLStateSyntaxError {
				t.Fatalf("expected SQLSTATE 42601 for %q, got %+v", tc.in, pgErr)
			}
		})
	}
}

func TestSplitSQLStatements_SingleStmtZeroAlloc(t *testing.T) {
	q := "SELECT id, val FROM users WHERE id = 42;"
	allocs := testing.AllocsPerRun(100, func() {
		first, rest, err := splitSQLStatements(q)
		if err != nil || first == "" || len(rest) != 0 {
			t.Fatalf("unexpected split: first=%q rest=%v err=%v", first, rest, err)
		}
	})
	if allocs != 0 {
		t.Fatalf("expected 0 allocs on single-statement fast path, got %v", allocs)
	}
}

func TestSplitSingleSQLStatement_BoundedZeroAlloc(t *testing.T) {
	huge := strings.Repeat("SELECT 1; ", 5000)
	allocs := testing.AllocsPerRun(50, func() {
		stmt, multi, err := splitSingleSQLStatement(huge)
		if err != nil || !multi || stmt != "SELECT 1" {
			t.Fatalf("unexpected bounded split: stmt=%q multi=%v err=%v", stmt, multi, err)
		}
	})
	if allocs != 0 {
		t.Fatalf("expected 0 allocs on bounded multi-statement detection, got %v", allocs)
	}
}

func TestPGWire_MultiStmt_DDLDMLSelect(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	res := c.simpleQueryBatch(`
		CREATE TABLE ms_items (id bigint NOT NULL PRIMARY KEY, val text NOT NULL);
		INSERT INTO ms_items (id, val) VALUES (1, 'alpha'), (2, 'beta');
		SELECT id, val FROM ms_items ORDER BY id;
	`)
	if res.err != nil || res.afterErrMsg != 0 {
		t.Fatalf("unexpected error: err=%v afterErr=%q", res.err, res.afterErrMsg)
	}
	if res.state != 'I' {
		t.Fatalf("expected ReadyForQuery state 'I', got %q", res.state)
	}
	if len(res.stmts) != 3 {
		t.Fatalf("expected 3 statement results, got %d: %+v", len(res.stmts), res.stmts)
	}
	if res.stmts[0].tag != "CREATE TABLE" {
		t.Fatalf("stmt[0].tag = %q, want CREATE TABLE", res.stmts[0].tag)
	}
	if res.stmts[1].tag != "INSERT 0 2" {
		t.Fatalf("stmt[1].tag = %q, want INSERT 0 2", res.stmts[1].tag)
	}
	if res.stmts[2].tag != "SELECT 2" {
		t.Fatalf("stmt[2].tag = %q, want SELECT 2", res.stmts[2].tag)
	}
	if len(res.stmts[2].rows) != 2 {
		t.Fatalf("expected 2 rows, got %d", len(res.stmts[2].rows))
	}
	if string(res.stmts[2].rows[0][0]) != "1" || string(res.stmts[2].rows[0][1]) != "alpha" {
		t.Fatalf("row 0 = (%q, %q), want (1, alpha)", res.stmts[2].rows[0][0], res.stmts[2].rows[0][1])
	}
	if string(res.stmts[2].rows[1][0]) != "2" || string(res.stmts[2].rows[1][1]) != "beta" {
		t.Fatalf("row 1 = (%q, %q), want (2, beta)", res.stmts[2].rows[1][0], res.stmts[2].rows[1][1])
	}
}

func TestPGWire_MultiStmt_Transactions(t *testing.T) {
	env := startTestServer(t, Config{})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	if res := c.simpleQuery(`CREATE TABLE ms_tx WITH (document_format = 'json')`); res.err != nil {
		t.Fatalf("create table: %v", res.err)
	}

	// 1) BEGIN; INSERT; COMMIT; in one 'Q' message.
	res := c.simpleQueryBatch(`BEGIN; INSERT INTO ms_tx (_id, val) VALUES ('1', 'committed'); COMMIT;`)
	if res.err != nil || res.afterErrMsg != 0 || res.state != 'I' {
		t.Fatalf("BEGIN/INSERT/COMMIT failed: %+v", res)
	}
	if len(res.stmts) != 3 || res.stmts[0].tag != "BEGIN" || res.stmts[1].tag != "INSERT 0 1" || res.stmts[2].tag != "COMMIT" {
		t.Fatalf("unexpected tags for BEGIN/INSERT/COMMIT: %+v", res.stmts)
	}

	// 2) BEGIN; INSERT; ROLLBACK; in one 'Q' message.
	res = c.simpleQueryBatch(`BEGIN; INSERT INTO ms_tx (_id, val) VALUES ('2', 'rolledback'); ROLLBACK;`)
	if res.err != nil || res.afterErrMsg != 0 || res.state != 'I' {
		t.Fatalf("BEGIN/INSERT/ROLLBACK failed: %+v", res)
	}
	if len(res.stmts) != 3 || res.stmts[0].tag != "BEGIN" || res.stmts[1].tag != "INSERT 0 1" || res.stmts[2].tag != "ROLLBACK" {
		t.Fatalf("unexpected tags for BEGIN/INSERT/ROLLBACK: %+v", res.stmts)
	}

	// 3) Verify only committed row 1 exists.
	chk := c.simpleQuery(`SELECT _id, val FROM ms_tx ORDER BY _id`)
	if chk.err != nil || len(chk.rows) != 1 || string(chk.rows[0][0]) != "1" || string(chk.rows[0][1]) != "committed" {
		t.Fatalf("expected only row (1, committed), got %+v", chk)
	}

	// 4) BEGIN; INSERT without COMMIT leaves connection in 'T', then COMMIT; SELECT in next batch returns to 'I'.
	res = c.simpleQueryBatch(`BEGIN; INSERT INTO ms_tx (_id, val) VALUES ('3', 'in_tx');`)
	if res.err != nil || res.afterErrMsg != 0 || res.state != 'T' {
		t.Fatalf("expected state 'T' after BEGIN; INSERT, got %+v", res)
	}
	res = c.simpleQueryBatch(`COMMIT; SELECT _id FROM ms_tx ORDER BY _id;`)
	if res.err != nil || res.afterErrMsg != 0 || res.state != 'I' {
		t.Fatalf("expected state 'I' after COMMIT; SELECT, got %+v", res)
	}
	if len(res.stmts) != 2 || res.stmts[0].tag != "COMMIT" || res.stmts[1].tag != "SELECT 2" || len(res.stmts[1].rows) != 2 {
		t.Fatalf("unexpected COMMIT; SELECT results: %+v", res.stmts)
	}
}

func TestPGWire_MultiStmt_MidBatchErrorHaltsAndAbortsTx(t *testing.T) {
	env := startTestServer(t, Config{})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	if res := c.simpleQuery(`CREATE TABLE ms_err WITH (document_format = 'json')`); res.err != nil {
		t.Fatalf("create table: %v", res.err)
	}

	// 1) Mid-batch error outside explicit tx halts remaining statements and returns 'I'.
	res := c.simpleQueryBatch(`
		INSERT INTO ms_err (_id, val) VALUES ('1', 'before_err');
		SELECT * FROM table_that_does_not_exist_6550;
		INSERT INTO ms_err (_id, val) VALUES ('2', 'must_not_execute');
	`)
	if res.err == nil {
		t.Fatalf("expected error on nonexistent table, got nil")
	}
	if res.afterErrMsg != 0 {
		t.Fatalf("protocol violation: received message %q after ErrorResponse", res.afterErrMsg)
	}
	if res.state != 'I' {
		t.Fatalf("expected ReadyForQuery state 'I' outside tx, got %q", res.state)
	}
	if len(res.stmts) != 1 || res.stmts[0].tag != "INSERT 0 1" {
		t.Fatalf("expected only 1 completed statement before error, got %+v", res.stmts)
	}
	chk := c.simpleQuery(`SELECT _id FROM ms_err ORDER BY _id`)
	if chk.err != nil || len(chk.rows) != 1 || string(chk.rows[0][0]) != "1" {
		t.Fatalf("expected only row 1 (row 2 must not have executed), got %+v", chk)
	}

	// 2) Mid-batch error inside explicit BEGIN halts remaining statements and marks tx aborted ('E').
	res = c.simpleQueryBatch(`
		BEGIN;
		INSERT INTO ms_err (_id, val) VALUES ('10', 'in_aborted_tx');
		SELECT * FROM table_that_does_not_exist_6550;
		INSERT INTO ms_err (_id, val) VALUES ('11', 'must_not_execute');
		COMMIT;
	`)
	if res.err == nil {
		t.Fatalf("expected error inside explicit tx batch, got nil")
	}
	if res.afterErrMsg != 0 {
		t.Fatalf("protocol violation: received message %q after ErrorResponse", res.afterErrMsg)
	}
	if res.state != 'E' {
		t.Fatalf("expected ReadyForQuery state 'E' after error inside BEGIN, got %q", res.state)
	}
	if len(res.stmts) != 2 || res.stmts[0].tag != "BEGIN" || res.stmts[1].tag != "INSERT 0 1" {
		t.Fatalf("expected BEGIN + INSERT 0 1 before error, got %+v", res.stmts)
	}

	// Subsequent non-ROLLBACK query must fail with 25P02 while in 'E'.
	blocked := c.simpleQuery(`SELECT 1`)
	if blocked.err == nil || blocked.err.Code != SQLStateInFailedTxn || blocked.state != 'E' {
		t.Fatalf("expected 25P02 + state 'E' in failed tx, got %+v", blocked)
	}

	// ROLLBACK; SELECT in one batch recovers from 'E' to 'I' and confirms row 10 was rolled back.
	rec := c.simpleQueryBatch(`ROLLBACK; SELECT _id FROM ms_err ORDER BY _id;`)
	if rec.err != nil || rec.afterErrMsg != 0 || rec.state != 'I' {
		t.Fatalf("expected clean recovery after ROLLBACK; SELECT, got %+v", rec)
	}
	if len(rec.stmts) != 2 || rec.stmts[0].tag != "ROLLBACK" || len(rec.stmts[1].rows) != 1 || string(rec.stmts[1].rows[0][0]) != "1" {
		t.Fatalf("expected ROLLBACK + only row 1 remaining, got %+v", rec.stmts)
	}
}

func TestPGWire_MultiStmt_QuotesCommentsAndDollarQuotes(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	res := c.simpleQueryBatch(`
		-- Leading comment ; with ; semicolons
		CREATE TABLE ms_q (id bigint NOT NULL PRIMARY KEY, val text NOT NULL);
		/* Outer block comment ; /* nested ; comment */ still comment ; */
		INSERT INTO ms_q (id, val) VALUES (1, 'a;b'), (2, 'it''s;fine');
		SET application_name='app;semi';
		SHOW application_name;
		SELECT /* mid /* nested ; */ */ id, val FROM ms_q ORDER BY id; -- trailing ; comment
	`)
	if res.err != nil || res.afterErrMsg != 0 || res.state != 'I' {
		t.Fatalf("unexpected error/state: %+v", res)
	}
	if len(res.stmts) != 5 {
		t.Fatalf("expected 5 statement results, got %d: %+v", len(res.stmts), res.stmts)
	}
	if res.stmts[0].tag != "CREATE TABLE" || res.stmts[1].tag != "INSERT 0 2" || res.stmts[2].tag != "SET" || res.stmts[3].tag != "SHOW" || res.stmts[4].tag != "SELECT 2" {
		t.Fatalf("unexpected statement tags: %+v", res.stmts)
	}
	if len(res.stmts[3].rows) != 1 || string(res.stmts[3].rows[0][0]) != "app;semi" {
		t.Fatalf("SHOW application_name = %+v, want app;semi", res.stmts[3].rows)
	}
	if string(res.stmts[4].rows[0][1]) != "a;b" || string(res.stmts[4].rows[1][1]) != "it's;fine" {
		t.Fatalf("unexpected string literal rows: %+v", res.stmts[4].rows)
	}

	// Dollar-quoted strings (including spaces and semicolons) and quoted GUC names.
	res = c.simpleQueryBatch(`SET custom_dq1 = $$hello;world$$; SET custom_dq2 = $tag$foo; $inner$ bar;$tag$; SET "quoted;guc" = 'ok; val'; SHOW custom_dq1; SHOW custom_dq2; SHOW "quoted;guc";`)
	if res.err != nil || res.afterErrMsg != 0 || res.state != 'I' {
		t.Fatalf("dollar-quoted SET/SHOW batch failed: %+v", res)
	}
	if len(res.stmts) != 6 {
		t.Fatalf("expected 6 results for dollar-quoted batch, got %d: %+v", len(res.stmts), res.stmts)
	}
	if string(res.stmts[3].rows[0][0]) != "$$hello;world$$" {
		t.Fatalf("SHOW custom_dq1 = %q, want $$hello;world$$", res.stmts[3].rows[0][0])
	}
	if string(res.stmts[4].rows[0][0]) != "$tag$foo; $inner$ bar;$tag$" {
		t.Fatalf("SHOW custom_dq2 = %q, want $tag$foo; $inner$ bar;$tag$", res.stmts[4].rows[0][0])
	}
	if string(res.stmts[5].rows[0][0]) != "ok; val" {
		t.Fatalf(`SHOW "quoted;guc" = %q, want "ok; val"`, res.stmts[5].rows[0][0])
	}

	// Backtick-quoted identifier containing a semicolon must not split.
	res = c.simpleQueryBatch("CREATE TABLE `review;table` (id bigint NOT NULL PRIMARY KEY); INSERT INTO `review;table` (id) VALUES (7); SELECT id FROM `review;table`;")
	if res.err != nil || res.afterErrMsg != 0 || res.state != 'I' {
		t.Fatalf("backtick identifier batch failed: %+v", res)
	}
	if len(res.stmts) != 3 || len(res.stmts[2].rows) != 1 || string(res.stmts[2].rows[0][0]) != "7" {
		t.Fatalf("unexpected backtick identifier batch results: %+v", res.stmts)
	}

	// Unterminated block comment must fail with syntax error (42601) before session dispatch.
	res = c.simpleQueryBatch("SET application_name = 'bad' /* unclosed")
	if res.err == nil || res.err.Code != SQLStateSyntaxError || res.state != 'I' {
		t.Fatalf("expected 42601 for unterminated block comment, got %+v", res)
	}
}

func TestPGWire_MultiStmt_EmptyCommentOnlyAndTrailingSemicolons(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	for _, q := range []string{
		"",
		"   \t\n  ",
		";",
		";;;",
		"-- comment only ;",
		"/* block ; comment */",
		"-- c1\n ; /* nested /* ; */ */ ; ",
	} {
		res := c.simpleQueryBatch(q)
		if res.err != nil || !res.empty || len(res.stmts) != 0 || res.state != 'I' {
			t.Fatalf("query %q: expected EmptyQueryResponse + state 'I', got %+v", q, res)
		}
	}

	// Trailing empty statements after ';' must be skipped.
	res := c.simpleQueryBatch(`SELECT 1; ; -- trailing comment`)
	if res.err != nil || res.empty || res.state != 'I' {
		t.Fatalf("unexpected error/empty for trailing semicolons: %+v", res)
	}
	if len(res.stmts) != 1 || res.stmts[0].tag != "SELECT 1" || len(res.stmts[0].rows) != 1 || string(res.stmts[0].rows[0][0]) != "1" {
		t.Fatalf("expected single SELECT 1 result, got %+v", res.stmts)
	}
}
