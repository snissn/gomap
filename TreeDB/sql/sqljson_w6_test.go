package sql_test

import (
	stdsql "database/sql"
	"errors"
	"reflect"
	"testing"

	"github.com/snissn/gomap/TreeDB/query"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func w6SQLJSONOpenDB(t *testing.T) (*stdsql.DB, func()) {
	t.Helper()
	mgr, cleanup := openTestManager(t)
	db := tdbsql.OpenDB(mgr)
	return db, func() {
		_ = db.Close()
		cleanup()
	}
}

func w6SQLJSONExec(t *testing.T, db *stdsql.DB, q string, args ...any) {
	t.Helper()
	if _, err := db.Exec(q, args...); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
}

func w6SQLJSONQueryBool(t *testing.T, db *stdsql.DB, q string, args ...any) stdsql.NullBool {
	t.Helper()
	var nb stdsql.NullBool
	if err := db.QueryRow(q, args...).Scan(&nb); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	return nb
}

func w6SQLJSONQueryString(t *testing.T, db *stdsql.DB, q string, args ...any) stdsql.NullString {
	t.Helper()
	var ns stdsql.NullString
	if err := db.QueryRow(q, args...).Scan(&ns); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	return ns
}

func w6SQLJSONQueryInt64(t *testing.T, db *stdsql.DB, q string, args ...any) stdsql.NullInt64 {
	t.Helper()
	var ni stdsql.NullInt64
	if err := db.QueryRow(q, args...).Scan(&ni); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	return ni
}

func w6SQLJSONQueryRows(t *testing.T, db *stdsql.DB, q string, args ...any) [][]string {
	t.Helper()
	rows, err := db.Query(q, args...)
	if err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	defer func() { _ = rows.Close() }()
	cols, _ := rows.Columns()
	var out [][]string
	for rows.Next() {
		vals := make([]stdsql.NullString, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatalf("%s: scan: %v", q, err)
		}
		row := make([]string, len(cols))
		for i, v := range vals {
			if v.Valid {
				row[i] = v.String
			} else {
				row[i] = "<NULL>"
			}
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("%s: rows: %v", q, err)
	}
	return out
}

func TestSQLJSONW6_JSONExists(t *testing.T) {
	db, cleanup := w6SQLJSONOpenDB(t)
	defer cleanup()

	doc := `{"a":1,"b":[10,20,30],"items":[{"k":"x","v":2},{"k":"y","v":8}]}`

	cases := []struct {
		q         string
		args      []any
		wantValid bool
		wantBool  bool
	}{
		{`SELECT JSON_EXISTS($1, '$.a')`, []any{doc}, true, true},
		{`SELECT JSON_EXISTS($1, '$.missing')`, []any{doc}, true, false},
		{`SELECT JSON_EXISTS($1 FORMAT JSON, '$.b[2]')`, []any{doc}, true, true},
		{`SELECT JSON_EXISTS($1, '$.items[*] ? (@.v > $min && @.k == $key)' PASSING 5 AS min, 'y' AS key)`, []any{doc}, true, true},
		{`SELECT JSON_EXISTS($1, '$.items[*] ? (@.v > $min && @.k == $key)' PASSING 5 AS min, 'x' AS key)`, []any{doc}, true, false},
		// ON ERROR behaviors for strict structural errors
		{`SELECT JSON_EXISTS($1, 'strict $.missing')`, []any{doc}, true, false},
		{`SELECT JSON_EXISTS($1, 'strict $.missing' FALSE ON ERROR)`, []any{doc}, true, false},
		{`SELECT JSON_EXISTS($1, 'strict $.missing' TRUE ON ERROR)`, []any{doc}, true, true},
		{`SELECT JSON_EXISTS($1, 'strict $.missing' UNKNOWN ON ERROR)`, []any{doc}, false, false},
		// NULL context or path -> SQL NULL
		{`SELECT JSON_EXISTS(NULL, '$.a' TRUE ON ERROR)`, nil, false, false},
		{`SELECT JSON_EXISTS($1, NULL FALSE ON ERROR)`, []any{doc}, false, false},
	}
	for _, tc := range cases {
		got := w6SQLJSONQueryBool(t, db, tc.q, tc.args...)
		if got.Valid != tc.wantValid || (tc.wantValid && got.Bool != tc.wantBool) {
			t.Fatalf("%s = %+v, want (valid=%v, bool=%v)", tc.q, got, tc.wantValid, tc.wantBool)
		}
	}

	// ERROR ON ERROR must fail on strict missing key
	var nb stdsql.NullBool
	if err := db.QueryRow(`SELECT JSON_EXISTS($1, 'strict $.missing' ERROR ON ERROR)`, doc).Scan(&nb); err == nil {
		t.Fatalf("expected error for JSON_EXISTS ERROR ON ERROR, got %+v", nb)
	}

	// Unsupported jsonpath feature must fail closed even with FALSE ON ERROR
	if err := db.QueryRow(`SELECT JSON_EXISTS($1, '$.a.size()' FALSE ON ERROR)`, doc).Scan(&nb); !errors.Is(err, query.ErrUnsupportedPlan) {
		t.Fatalf("expected ErrUnsupportedPlan for unsupported jsonpath method, got %v", err)
	}
}

func TestSQLJSONW6_JSONValue(t *testing.T) {
	db, cleanup := w6SQLJSONOpenDB(t)
	defer cleanup()

	doc := `{"name":"alice","age":30,"pi":3.5,"ok":true,"nil":null,"arr":[1,2],"obj":{"k":"v"}}`

	// Default RETURNING text
	if got := w6SQLJSONQueryString(t, db, `SELECT JSON_VALUE($1, '$.name')`, doc); !got.Valid || got.String != "alice" {
		t.Fatalf("JSON_VALUE name = %+v, want alice", got)
	}
	if got := w6SQLJSONQueryString(t, db, `SELECT JSON_VALUE($1, '$.age')`, doc); !got.Valid || got.String != "30" {
		t.Fatalf("JSON_VALUE age text = %+v, want 30", got)
	}
	if got := w6SQLJSONQueryString(t, db, `SELECT JSON_VALUE($1, '$.nil' DEFAULT 'fallback' ON EMPTY)`, doc); got.Valid {
		t.Fatalf("JSON_VALUE json null = %+v, want SQL NULL (not empty)", got)
	}

	// RETURNING typed scalars + PASSING
	if got := w6SQLJSONQueryInt64(t, db, `SELECT JSON_VALUE($1, '$.age' RETURNING int)`, doc); !got.Valid || got.Int64 != 30 {
		t.Fatalf("JSON_VALUE age int = %+v, want 30", got)
	}
	if got := w6SQLJSONQueryBool(t, db, `SELECT JSON_VALUE($1, '$.ok' RETURNING boolean)`, doc); !got.Valid || !got.Bool {
		t.Fatalf("JSON_VALUE ok bool = %+v, want true", got)
	}
	if got := w6SQLJSONQueryString(t, db, `SELECT JSON_VALUE($1, '$.name' RETURNING jsonb)`, doc); !got.Valid || got.String != `"alice"` {
		t.Fatalf("JSON_VALUE returning jsonb = %+v, want \"alice\"", got)
	}
	if got := w6SQLJSONQueryInt64(t, db, `SELECT JSON_VALUE($1, '$.arr[*] ? (@ > $min)' PASSING 1 AS min RETURNING int)`, doc); !got.Valid || got.Int64 != 2 {
		t.Fatalf("JSON_VALUE PASSING min = %+v, want 2", got)
	}

	// ON EMPTY & ON ERROR (both orders) + lazy DEFAULT
	if got := w6SQLJSONQueryInt64(t, db, `SELECT JSON_VALUE($1, '$.missing' RETURNING int DEFAULT -1 ON EMPTY)`, doc); !got.Valid || got.Int64 != -1 {
		t.Fatalf("JSON_VALUE DEFAULT ON EMPTY = %+v, want -1", got)
	}
	if got := w6SQLJSONQueryInt64(t, db, `SELECT JSON_VALUE($1, '$.name' RETURNING int DEFAULT -2 ON ERROR DEFAULT -1 ON EMPTY)`, doc); !got.Valid || got.Int64 != -2 {
		t.Fatalf("JSON_VALUE cast failure ON ERROR = %+v, want -2", got)
	}
	if got := w6SQLJSONQueryInt64(t, db, `SELECT JSON_VALUE($1, '$.obj' RETURNING int DEFAULT -3 ON ERROR)`, doc); !got.Valid || got.Int64 != -3 {
		t.Fatalf("JSON_VALUE non-scalar ON ERROR = %+v, want -3", got)
	}
	if got := w6SQLJSONQueryInt64(t, db, `SELECT JSON_VALUE($1, '$.arr[*]' RETURNING int DEFAULT -4 ON ERROR)`, doc); !got.Valid || got.Int64 != -4 {
		t.Fatalf("JSON_VALUE multi-item ON ERROR = %+v, want -4", got)
	}
	// Strict missing triggers ON ERROR (not ON EMPTY)
	if got := w6SQLJSONQueryInt64(t, db, `SELECT JSON_VALUE($1, 'strict $.missing' RETURNING int DEFAULT -1 ON EMPTY DEFAULT -9 ON ERROR)`, doc); !got.Valid || got.Int64 != -9 {
		t.Fatalf("JSON_VALUE strict missing = %+v, want -9", got)
	}
	// Lazy DEFAULT: 1/0 must not evaluate when no error/empty occurs
	if got := w6SQLJSONQueryInt64(t, db, `SELECT JSON_VALUE($1, '$.age' RETURNING int DEFAULT 1/0 ON EMPTY DEFAULT 1/0 ON ERROR)`, doc); !got.Valid || got.Int64 != 30 {
		t.Fatalf("JSON_VALUE lazy default = %+v, want 30", got)
	}

	// ERROR ON EMPTY and ERROR ON ERROR
	var ns stdsql.NullString
	if err := db.QueryRow(`SELECT JSON_VALUE($1, '$.missing' ERROR ON EMPTY)`, doc).Scan(&ns); err == nil {
		t.Fatalf("expected error for ERROR ON EMPTY, got %+v", ns)
	}
	if err := db.QueryRow(`SELECT JSON_VALUE($1, '$.obj' ERROR ON ERROR)`, doc).Scan(&ns); err == nil {
		t.Fatalf("expected error for ERROR ON ERROR on object, got %+v", ns)
	}
}

func TestSQLJSONW6_JSONQuery(t *testing.T) {
	db, cleanup := w6SQLJSONOpenDB(t)
	defer cleanup()

	doc := `{"s":"hello","n":42,"arr":[1,2,3],"obj":{"a":1},"items":[{"x":1},{"x":2}]}`

	cases := []struct {
		q         string
		wantValid bool
		want      string
	}{
		{`SELECT JSON_QUERY($1, '$.obj')`, true, `{"a":1}`},
		{`SELECT JSON_QUERY($1, '$.arr')`, true, `[1,2,3]`},
		{`SELECT JSON_QUERY($1, '$.s')`, true, `"hello"`},
		// Wrapper modes
		{`SELECT JSON_QUERY($1, '$.items[*].x' WITH WRAPPER)`, true, `[1,2]`},
		{`SELECT JSON_QUERY($1, '$.items[*].x' WITH UNCONDITIONAL ARRAY WRAPPER)`, true, `[1,2]`},
		{`SELECT JSON_QUERY($1, '$.arr' WITH UNCONDITIONAL ARRAY WRAPPER)`, true, `[[1,2,3]]`},
		{`SELECT JSON_QUERY($1, '$.arr' WITH CONDITIONAL ARRAY WRAPPER)`, true, `[1,2,3]`},
		{`SELECT JSON_QUERY($1, '$.n' WITH CONDITIONAL WRAPPER)`, true, `[42]`},
		{`SELECT JSON_QUERY($1, '$.obj' WITH CONDITIONAL WRAPPER)`, true, `{"a":1}`},
		{`SELECT JSON_QUERY($1, '$.items[*].x' WITHOUT ARRAY WRAPPER)`, false, ``}, // multi-item -> ON ERROR (default NULL)
		// KEEP / OMIT QUOTES
		{`SELECT JSON_QUERY($1, '$.s' RETURNING text KEEP QUOTES ON SCALAR STRING)`, true, `"hello"`},
		{`SELECT JSON_QUERY($1, '$.s' RETURNING text OMIT QUOTES ON SCALAR STRING)`, true, `hello`},
		{`SELECT JSON_QUERY($1, '$.s' RETURNING text OMIT QUOTES)`, true, `hello`},
		// ON EMPTY / ON ERROR
		{`SELECT JSON_QUERY($1, '$.missing' EMPTY ARRAY ON EMPTY)`, true, `[]`},
		{`SELECT JSON_QUERY($1, '$.missing' EMPTY ON EMPTY)`, true, `[]`},
		{`SELECT JSON_QUERY($1, '$.missing' EMPTY OBJECT ON EMPTY)`, true, `{}`},
		{`SELECT JSON_QUERY($1, '$.missing' DEFAULT '{"d":1}' ON EMPTY)`, true, `{"d":1}`},
		{`SELECT JSON_QUERY($1, '$.items[*].x' EMPTY ARRAY ON ERROR)`, true, `[]`},
		{`SELECT JSON_QUERY($1, 'strict $.missing' EMPTY OBJECT ON ERROR)`, true, `{}`},
		// PASSING + RETURNING text FORMAT JSON
		{`SELECT JSON_QUERY($1, '$.items[*] ? (@.x == $target)' PASSING 2 AS target RETURNING text FORMAT JSON)`, true, `{"x":2}`},
	}
	for _, tc := range cases {
		got := w6SQLJSONQueryString(t, db, tc.q, doc)
		if got.Valid != tc.wantValid || (tc.wantValid && got.String != tc.want) {
			t.Fatalf("%s = %+v, want (valid=%v, %q)", tc.q, got, tc.wantValid, tc.want)
		}
	}

	// OMIT QUOTES + WITH WRAPPER is a syntax error
	var ns stdsql.NullString
	if err := db.QueryRow(`SELECT JSON_QUERY($1, '$.s' WITH WRAPPER OMIT QUOTES)`, doc).Scan(&ns); err == nil {
		t.Fatalf("expected syntax error for WITH WRAPPER OMIT QUOTES, got %+v", ns)
	}
}

func TestSQLJSONW6_JSONTable(t *testing.T) {
	db, cleanup := w6SQLJSONOpenDB(t)
	defer cleanup()

	doc := `{"items":[
		{"id":10,"name":"alpha","tags":["a","b"],"active":true},
		{"id":20,"name":"beta","tags":["c"]},
		{"id":30,"tags":[]}
	]}`

	q := `SELECT ord, id, name, has_active, tags_json
	      FROM JSON_TABLE($1, '$.items[*]' AS items_path
	        COLUMNS (
	          ord FOR ORDINALITY,
	          id int PATH '$.id',
	          name text DEFAULT 'unnamed' ON EMPTY,
	          has_active boolean EXISTS PATH '$.active',
	          tags_json jsonb PATH '$.tags'
	        )
	      ) AS jt
	      ORDER BY ord`
	got := w6SQLJSONQueryRows(t, db, q, doc)
	want := [][]string{
		{"1", "10", "alpha", "true", `["a","b"]`},
		{"2", "20", "beta", "false", `["c"]`},
		{"3", "30", "unnamed", "false", `[]`},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("JSON_TABLE rows =\n%v\nwant:\n%v", got, want)
	}

	// PASSING + column alias override + table-level EMPTY ON ERROR
	q2 := `SELECT r_id, r_val
	       FROM JSON_TABLE($1, '$.items[*] ? (@.id >= $min)' PASSING 20 AS min
	         COLUMNS (
	           id int PATH '$.id',
	           v text PATH '$.name' DEFAULT 'n/a' ON EMPTY
	         )
	         EMPTY ARRAY ON ERROR
	       ) AS t(r_id, r_val)
	       ORDER BY r_id`
	got2 := w6SQLJSONQueryRows(t, db, q2, doc)
	want2 := [][]string{
		{"20", "beta"},
		{"30", "n/a"},
	}
	if !reflect.DeepEqual(got2, want2) {
		t.Fatalf("JSON_TABLE PASSING rows = %v, want %v", got2, want2)
	}

	// Table-level EMPTY ON ERROR vs ERROR ON ERROR for strict missing root path
	gotEmpty := w6SQLJSONQueryRows(t, db, `SELECT x FROM JSON_TABLE('{"a":1}', 'strict $.missing' COLUMNS (x int PATH '$') EMPTY ON ERROR) AS jt`)
	if len(gotEmpty) != 0 {
		t.Fatalf("JSON_TABLE EMPTY ON ERROR = %v, want 0 rows", gotEmpty)
	}
	if _, err := db.Query(`SELECT x FROM JSON_TABLE('{"a":1}', 'strict $.missing' COLUMNS (x int PATH '$') ERROR ON ERROR) AS jt`); err == nil {
		t.Fatalf("expected error for JSON_TABLE ERROR ON ERROR")
	}

	// NULL context returns 0 rows
	gotNull := w6SQLJSONQueryRows(t, db, `SELECT x FROM JSON_TABLE(NULL, '$[*]' COLUMNS (x int PATH '$')) AS jt`)
	if len(gotNull) != 0 {
		t.Fatalf("JSON_TABLE NULL context = %v, want 0 rows", gotNull)
	}
}

func TestSQLJSONW6_TableColumnsAndJoin(t *testing.T) {
	db, cleanup := w6SQLJSONOpenDB(t)
	defer cleanup()

	w6SQLJSONExec(t, db, `CREATE TABLE sqljson_docs (id INT PRIMARY KEY, payload JSONB)`)
	w6SQLJSONExec(t, db, `INSERT INTO sqljson_docs VALUES (1, '{"user":"alice","score":95}')`)
	w6SQLJSONExec(t, db, `INSERT INTO sqljson_docs VALUES (2, '{"user":"bob","score":40}')`)
	w6SQLJSONExec(t, db, `INSERT INTO sqljson_docs VALUES (3, '{"user":"carol"}')`)

	got := w6SQLJSONQueryRows(t, db, `
		SELECT id,
		       JSON_VALUE(payload, '$.user'),
		       JSON_VALUE(payload, '$.score' RETURNING int DEFAULT 0 ON EMPTY)
		FROM sqljson_docs
		WHERE JSON_EXISTS(payload, '$.user')
		ORDER BY id`)
	want := [][]string{
		{"1", "alice", "95"},
		{"2", "bob", "40"},
		{"3", "carol", "0"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("table scan SQL/JSON = %v, want %v", got, want)
	}

	// Join regular table with JSON_TABLE
	gotJoin := w6SQLJSONQueryRows(t, db, `
		SELECT d.id, jt.label
		FROM sqljson_docs d
		JOIN JSON_TABLE('[{"id":1,"label":"gold"},{"id":3,"label":"bronze"}]', '$[*]'
		       COLUMNS (id int PATH '$.id', label text PATH '$.label')) AS jt
		  ON d.id = jt.id
		ORDER BY d.id`)
	wantJoin := [][]string{
		{"1", "gold"},
		{"3", "bronze"},
	}
	if !reflect.DeepEqual(gotJoin, wantJoin) {
		t.Fatalf("JOIN JSON_TABLE = %v, want %v", gotJoin, wantJoin)
	}
}

func TestSQLJSONW6_FailClosedUnsupported(t *testing.T) {
	db, cleanup := w6SQLJSONOpenDB(t)
	defer cleanup()

	w6SQLJSONExec(t, db, `CREATE TABLE sqljson_lat (id INT PRIMARY KEY, doc JSONB)`)
	w6SQLJSONExec(t, db, `INSERT INTO sqljson_lat VALUES (1, '{"a":1}')`)

	unsupported := []string{
		`SELECT * FROM JSON_TABLE('{"a":[{"b":1}]}', '$' COLUMNS (NESTED PATH '$.a[*]' COLUMNS (b int PATH '$.b'))) AS jt`,
		`SELECT * FROM JSON_TABLE('{"a":[{"b":1}]}', '$' COLUMNS (NESTED '$.a[*]' COLUMNS (b int PATH '$.b'))) AS jt`,
		`SELECT * FROM JSON_TABLE('{"a":1}', '$' COLUMNS (a int PATH '$.a') PLAN DEFAULT (INNER)) AS jt`,
		`SELECT JSON_EXISTS('{"a":1}' FORMAT JSON ENCODING UTF8, '$.a')`,
		`SELECT JSON_VALUE('{"a":1}' FORMAT JSON ENCODING UTF8, '$.a')`,
		`SELECT JSON_QUERY('{"a":1}', '$.a' RETURNING text FORMAT JSON ENCODING UTF8)`,
		`SELECT * FROM JSON_TABLE('{"a":1}' FORMAT JSON ENCODING UTF8, '$' COLUMNS (a int PATH '$.a')) AS jt`,
		`SELECT * FROM sqljson_lat, LATERAL JSON_TABLE(sqljson_lat.doc, '$' COLUMNS (a int PATH '$.a')) AS jt`,
	}
	for _, q := range unsupported {
		rows, err := db.Query(q)
		if err == nil {
			_ = rows.Close()
			t.Fatalf("%s: expected ErrUnsupportedSQL, got nil", q)
		}
		if !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("%s: err = %v, want ErrUnsupportedSQL", q, err)
		}
	}
}

func TestSQLJSONW6_OnEmptyDefaultErrorAndPassingTypes(t *testing.T) {
	db, cleanup := w6SQLJSONOpenDB(t)
	defer cleanup()

	// Failing ON EMPTY default must route through ON ERROR (JSON_VALUE, JSON_QUERY, JSON_TABLE).
	if got := w6SQLJSONQueryInt64(t, db, `SELECT JSON_VALUE('{}', '$.missing' RETURNING int DEFAULT 'bad' ON EMPTY DEFAULT 42 ON ERROR)`); !got.Valid || got.Int64 != 42 {
		t.Fatalf("JSON_VALUE failing ON EMPTY default -> ON ERROR = %+v, want 42", got)
	}
	if got := w6SQLJSONQueryInt64(t, db, `SELECT JSON_VALUE('{}', '$.missing' RETURNING int DEFAULT 'bad' ON EMPTY NULL ON ERROR)`); got.Valid {
		t.Fatalf("JSON_VALUE failing ON EMPTY default -> NULL ON ERROR = %+v, want NULL", got)
	}
	if got := w6SQLJSONQueryString(t, db, `SELECT JSON_QUERY('{}', '$.missing' DEFAULT 'not json' ON EMPTY EMPTY OBJECT ON ERROR)`); !got.Valid || got.String != `{}` {
		t.Fatalf("JSON_QUERY failing ON EMPTY default -> EMPTY OBJECT ON ERROR = %+v, want {}", got)
	}
	gotJT := w6SQLJSONQueryRows(t, db, `SELECT x FROM JSON_TABLE('[{}]', '$[*]' COLUMNS (x int PATH '$.missing' DEFAULT 'bad' ON EMPTY DEFAULT 99 ON ERROR)) AS jt`)
	if !reflect.DeepEqual(gotJT, [][]string{{"99"}}) {
		t.Fatalf("JSON_TABLE failing ON EMPTY default -> ON ERROR = %v, want [[99]]", gotJT)
	}
	// ERROR ON EMPTY itself must still error even if DEFAULT ... ON ERROR is set.
	var ni stdsql.NullInt64
	if err := db.QueryRow(`SELECT JSON_VALUE('{}', '$.missing' RETURNING int ERROR ON EMPTY DEFAULT 42 ON ERROR)`).Scan(&ni); err == nil {
		t.Fatalf("expected ERROR ON EMPTY to raise error even with DEFAULT ON ERROR, got %+v", ni)
	}

	// PASSING JSON-typed CASE / COALESCE expressions must be parsed as JSON, while
	// JSON_QUERY(... RETURNING text OMIT QUOTES) must be passed as a JSON string.
	if got := w6SQLJSONQueryInt64(t, db, `SELECT JSON_VALUE('{}', '$x.a' PASSING (CASE WHEN true THEN '{"a":7}'::jsonb ELSE '{}'::jsonb END) AS x RETURNING int)`); !got.Valid || got.Int64 != 7 {
		t.Fatalf("PASSING CASE jsonb = %+v, want 7", got)
	}
	if got := w6SQLJSONQueryInt64(t, db, `SELECT JSON_VALUE('{}', '$x.a' PASSING COALESCE(NULL, '{"a":9}'::jsonb) AS x RETURNING int)`); !got.Valid || got.Int64 != 9 {
		t.Fatalf("PASSING COALESCE jsonb = %+v, want 9", got)
	}
	if got := w6SQLJSONQueryString(t, db, `SELECT JSON_VALUE('{}', '$s' PASSING JSON_QUERY('"hello"', '$' RETURNING text OMIT QUOTES) AS s)`); !got.Valid || got.String != "hello" {
		t.Fatalf("PASSING JSON_QUERY RETURNING text OMIT QUOTES = %+v, want hello", got)
	}
	if got := w6SQLJSONQueryInt64(t, db, `SELECT JSON_VALUE('{}', '$x.a' PASSING JSON_QUERY('{"a":11}', '$') AS x RETURNING int)`); !got.Valid || got.Int64 != 11 {
		t.Fatalf("PASSING JSON_QUERY default jsonb = %+v, want 11", got)
	}
}
