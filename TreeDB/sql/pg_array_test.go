package sql_test

import (
	"bytes"
	stdsql "database/sql"
	"encoding/json"
	"strings"
	"testing"

	"github.com/snissn/gomap/TreeDB/query"
	_ "github.com/snissn/gomap/TreeDB/sql"
)

func openPGArrayTestDB(t *testing.T) *stdsql.DB {
	t.Helper()
	db, err := stdsql.Open("treedb", t.TempDir())
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func TestPGArrayLiteralsAndSubscripting(t *testing.T) {
	db := openPGArrayTestDB(t)

	t.Run("array_literals_and_empty", func(t *testing.T) {
		var s string
		if err := db.QueryRow(`SELECT ARRAY[1, 2, 3]`).Scan(&s); err != nil {
			t.Fatalf("ARRAY[1,2,3]: %v", err)
		}
		if s != "[1,2,3]" {
			t.Fatalf("got %q, want [1,2,3]", s)
		}

		if err := db.QueryRow(`SELECT ARRAY[]`).Scan(&s); err != nil {
			t.Fatalf("ARRAY[]: %v", err)
		}
		if s != "[]" {
			t.Fatalf("got %q, want []", s)
		}

		if err := db.QueryRow(`SELECT ARRAY[]::text[]`).Scan(&s); err != nil {
			t.Fatalf("ARRAY[]::text[]: %v", err)
		}
		if s != "[]" {
			t.Fatalf("got %q, want []", s)
		}

		if err := db.QueryRow(`SELECT ARRAY[ARRAY[1, 2], ARRAY[3, 4]]`).Scan(&s); err != nil {
			t.Fatalf("nested ARRAY: %v", err)
		}
		if s != "[[1,2],[3,4]]" {
			t.Fatalf("got %q, want [[1,2],[3,4]]", s)
		}

		if err := db.QueryRow(`SELECT ARRAY[[1, 2], [3, 4]]`).Scan(&s); err != nil {
			t.Fatalf("compact nested ARRAY: %v", err)
		}
		if s != "[[1,2],[3,4]]" {
			t.Fatalf("got %q, want [[1,2],[3,4]]", s)
		}

		if err := db.QueryRow(`SELECT ARRAY[1, 2, 3]::text`).Scan(&s); err != nil {
			t.Fatalf("ARRAY::text: %v", err)
		}
		if s != "{1,2,3}" {
			t.Fatalf("got %q, want {1,2,3}", s)
		}

		if err := db.QueryRow(`SELECT ARRAY['a', 'b c', NULL, 'NULL', '']::text`).Scan(&s); err != nil {
			t.Fatalf("ARRAY text quoting: %v", err)
		}
		if s != `{a,"b c",NULL,"NULL",""}` {
			t.Fatalf("got %q, want %q", s, `{a,"b c",NULL,"NULL",""}`)
		}

		// BYTEA elements in arrays must be hex-encoded and quoted/escaped so they round-trip cleanly.
		if err := db.QueryRow(`SELECT ARRAY['\x2c'::bytea, ''::bytea, 'NULL'::bytea, NULL]::text`).Scan(&s); err != nil {
			t.Fatalf("BYTEA array::text: %v", err)
		}
		wantByteaArr := `{"\\x2c","\\x","\\x4e554c4c",NULL}`
		if s != wantByteaArr {
			t.Fatalf("BYTEA array::text = %q, want %q", s, wantByteaArr)
		}
		var b0, b1, b2 []byte
		var b3 []byte
		if err := db.QueryRow(`SELECT (ARRAY['\x2c'::bytea, ''::bytea, 'NULL'::bytea, NULL]::text::bytea[])[1]`).Scan(&b0); err != nil {
			t.Fatalf("BYTEA array roundtrip [1]: %v", err)
		}
		if !bytes.Equal(b0, []byte{0x2c}) {
			t.Fatalf("roundtrip [1] = %x, want 2c", b0)
		}
		if err := db.QueryRow(`SELECT (ARRAY['\x2c'::bytea, ''::bytea, 'NULL'::bytea, NULL]::text::bytea[])[2]`).Scan(&b1); err != nil {
			t.Fatalf("BYTEA array roundtrip [2]: %v", err)
		}
		if len(b1) != 0 {
			t.Fatalf("roundtrip [2] = %x, want empty", b1)
		}
		if err := db.QueryRow(`SELECT (ARRAY['\x2c'::bytea, ''::bytea, 'NULL'::bytea, NULL]::text::bytea[])[3]`).Scan(&b2); err != nil {
			t.Fatalf("BYTEA array roundtrip [3]: %v", err)
		}
		if string(b2) != "NULL" {
			t.Fatalf("roundtrip [3] = %q, want NULL", string(b2))
		}
		if err := db.QueryRow(`SELECT (ARRAY['\x2c'::bytea, ''::bytea, 'NULL'::bytea, NULL]::text::bytea[])[4]`).Scan(&b3); err != nil {
			t.Fatalf("BYTEA array roundtrip [4]: %v", err)
		}
		if b3 != nil {
			t.Fatalf("roundtrip [4] = %v, want nil", b3)
		}
	})

	t.Run("one_based_subscripting", func(t *testing.T) {
		var v stdsql.NullInt64
		if err := db.QueryRow(`SELECT ARRAY[10, 20, 30][1]`).Scan(&v); err != nil {
			t.Fatalf("arr[1]: %v", err)
		}
		if !v.Valid || v.Int64 != 10 {
			t.Fatalf("arr[1] = %+v, want 10", v)
		}

		if err := db.QueryRow(`SELECT (ARRAY[10, 20, 30])[3]`).Scan(&v); err != nil {
			t.Fatalf("(arr)[3]: %v", err)
		}
		if !v.Valid || v.Int64 != 30 {
			t.Fatalf("(arr)[3] = %+v, want 30", v)
		}

		// Out-of-bounds and NULL return NULL.
		for _, q := range []string{
			`SELECT ARRAY[10, 20, 30][0]`,
			`SELECT ARRAY[10, 20, 30][-1]`,
			`SELECT ARRAY[10, 20, 30][4]`,
			`SELECT ARRAY[10, 20, 30][NULL]`,
			`SELECT (NULL::int[])[1]`,
		} {
			var nv stdsql.NullInt64
			if err := db.QueryRow(q).Scan(&nv); err != nil {
				t.Fatalf("%s: %v", q, err)
			}
			if nv.Valid {
				t.Fatalf("%s = %+v, want NULL", q, nv)
			}
		}

		// Chained nested subscripting.
		if err := db.QueryRow(`SELECT ARRAY[ARRAY[1, 2], ARRAY[3, 4]][2][1]`).Scan(&v); err != nil {
			t.Fatalf("nested subscript: %v", err)
		}
		if !v.Valid || v.Int64 != 3 {
			t.Fatalf("nested subscript = %+v, want 3", v)
		}

		// Subscript followed by cast.
		var ts string
		if err := db.QueryRow(`SELECT ARRAY[10, 20, 30][2]::text`).Scan(&ts); err != nil {
			t.Fatalf("arr[2]::text: %v", err)
		}
		if ts != "20" {
			t.Fatalf("arr[2]::text = %q, want 20", ts)
		}

		// Cast string literal to int[] then subscript.
		if err := db.QueryRow(`SELECT ('{100,200,300}'::int[])[2]`).Scan(&v); err != nil {
			t.Fatalf("cast literal subscript: %v", err)
		}
		if !v.Valid || v.Int64 != 200 {
			t.Fatalf("cast literal subscript = %+v, want 200", v)
		}

		// Table-backed array subscripting with column index.
		if _, err := db.Exec(`CREATE TABLE arr_tbl (id INT, idx INT, vals JSON)`); err != nil {
			t.Fatalf("CREATE TABLE arr_tbl: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO arr_tbl (id, idx, vals) VALUES (1, 2, ARRAY[7, 8, 9]), (2, 5, ARRAY[7, 8, 9])`); err != nil {
			t.Fatalf("INSERT arr_tbl: %v", err)
		}
		rows, err := db.Query(`SELECT id, vals[idx], ARRAY[id, id + 10][2] FROM arr_tbl ORDER BY id`)
		if err != nil {
			t.Fatalf("SELECT arr_tbl: %v", err)
		}
		defer rows.Close()

		type rowRes struct {
			id   int64
			elem stdsql.NullInt64
			calc int64
		}
		var got []rowRes
		for rows.Next() {
			var r rowRes
			if err := rows.Scan(&r.id, &r.elem, &r.calc); err != nil {
				t.Fatalf("Scan: %v", err)
			}
			got = append(got, r)
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("rows.Err: %v", err)
		}
		if len(got) != 2 || !got[0].elem.Valid || got[0].elem.Int64 != 8 || got[0].calc != 11 || got[1].elem.Valid || got[1].calc != 12 {
			t.Fatalf("unexpected table subscript results: %+v", got)
		}

		// Non-integer index and non-array target fail closed.
		if err := db.QueryRow(`SELECT ARRAY[1, 2]['a']`).Scan(&v); err == nil {
			t.Fatalf("expected error for non-integer subscript")
		}
		if err := db.QueryRow(`SELECT (123)[1]`).Scan(&v); err == nil {
			t.Fatalf("expected error for subscripting non-array")
		}
	})
}

func TestPGByteaNameOIDCasts(t *testing.T) {
	db := openPGArrayTestDB(t)

	t.Run("bytea", func(t *testing.T) {
		var b []byte
		if err := db.QueryRow(`SELECT '\xdeadbeef'::bytea`).Scan(&b); err != nil {
			t.Fatalf("hex bytea: %v", err)
		}
		if !bytes.Equal(b, []byte{0xde, 0xad, 0xbe, 0xef}) {
			t.Fatalf("hex bytea = %x, want deadbeef", b)
		}

		if err := db.QueryRow(`SELECT CAST('\X00ff' AS bytea)`).Scan(&b); err != nil {
			t.Fatalf("CAST hex bytea: %v", err)
		}
		if !bytes.Equal(b, []byte{0x00, 0xff}) {
			t.Fatalf("CAST hex bytea = %x, want 00ff", b)
		}

		if err := db.QueryRow(`SELECT 'hello'::bytea`).Scan(&b); err != nil {
			t.Fatalf("plain bytea: %v", err)
		}
		if string(b) != "hello" {
			t.Fatalf("plain bytea = %q, want hello", string(b))
		}

		if err := db.QueryRow(`SELECT 'a\\b\101'::bytea`).Scan(&b); err != nil {
			t.Fatalf("escape bytea: %v", err)
		}
		if string(b) != `a\bA` {
			t.Fatalf("escape bytea = %q, want a\\bA", string(b))
		}

		if err := db.QueryRow(`SELECT bytea '\x6162'`).Scan(&b); err != nil {
			t.Fatalf("typed literal bytea: %v", err)
		}
		if string(b) != "ab" {
			t.Fatalf("typed literal bytea = %q, want ab", string(b))
		}

		for _, bad := range []string{
			`SELECT '\xabc'::bytea`,
			`SELECT '\xzz'::bytea`,
			`SELECT '\999'::bytea`,
			`SELECT 123::bytea`,
		} {
			var tmp []byte
			if err := db.QueryRow(bad).Scan(&tmp); err == nil {
				t.Fatalf("expected error for %s", bad)
			}
		}
	})

	t.Run("name", func(t *testing.T) {
		var s string
		if err := db.QueryRow(`SELECT 'my_ident'::name`).Scan(&s); err != nil {
			t.Fatalf("name cast: %v", err)
		}
		if s != "my_ident" {
			t.Fatalf("got %q, want my_ident", s)
		}

		// Truncates to 63 bytes on UTF-8 boundary.
		longASCII := strings.Repeat("a", 80)
		if err := db.QueryRow(`SELECT $1::name`, longASCII).Scan(&s); err != nil {
			t.Fatalf("long name cast: %v", err)
		}
		if len(s) != 63 {
			t.Fatalf("len(name) = %d, want 63", len(s))
		}

		// 31 two-byte runes = 62 bytes; 32 two-byte runes = 64 bytes -> truncates to 62 bytes.
		longUTF8 := strings.Repeat("é", 35)
		if err := db.QueryRow(`SELECT $1::name`, longUTF8).Scan(&s); err != nil {
			t.Fatalf("utf8 name cast: %v", err)
		}
		if len(s) != 62 || s != strings.Repeat("é", 31) {
			t.Fatalf("utf8 name = %q (len %d), want 31x é (len 62)", s, len(s))
		}
	})

	t.Run("oid", func(t *testing.T) {
		var n int64
		for _, tc := range []struct {
			q    string
			want int64
		}{
			{`SELECT 0::oid`, 0},
			{`SELECT 42::oid`, 42},
			{`SELECT 4294967295::oid`, 4294967295},
			{`SELECT '4294967295'::oid`, 4294967295},
			{`SELECT CAST('12345' AS oid)`, 12345},
			{`SELECT oid '99'`, 99},
		} {
			if err := db.QueryRow(tc.q).Scan(&n); err != nil {
				t.Fatalf("%s: %v", tc.q, err)
			}
			if n != tc.want {
				t.Fatalf("%s = %d, want %d", tc.q, n, tc.want)
			}
		}

		for _, bad := range []string{
			`SELECT (-1)::oid`,
			`SELECT 4294967296::oid`,
			`SELECT '-1'::oid`,
			`SELECT '4294967296'::oid`,
			`SELECT 'abc'::oid`,
		} {
			var dummy any
			if err := db.QueryRow(bad).Scan(&dummy); err == nil {
				t.Fatalf("expected error for %s, got %v", bad, dummy)
			}
		}
	})
}

func TestPGArrayCasts(t *testing.T) {
	db := openPGArrayTestDB(t)

	cases := []struct {
		name string
		sql  string
		want string
	}{
		{"empty_int_lit", `SELECT '{}'::int[]`, `[]`},
		{"int_lit", `SELECT '{1,2,3}'::int[]`, `[1,2,3]`},
		{"int4_lit_spaces_null", `SELECT '{ 1 , NULL , 3 }'::int4[]`, `[1,null,3]`},
		{"integer_from_array", `SELECT ARRAY['10', '20']::integer[]`, `[10,20]`},
		{"int2_from_array", `SELECT ARRAY[1, 32767]::int2[]`, `[1,32767]`},
		{"int8_bigint", `SELECT '{10000000000, -5}'::bigint[]`, `[10000000000,-5]`},
		{"float4_real", `SELECT '{1.5, -2.5}'::real[]`, `[1.5,-2.5]`},
		{"float8_double_precision", `SELECT '{1.25, 2.5}'::double precision[]`, `[1.25,2.5]`},
		{"bool_array", `SELECT '{t, false, 1, 0, NULL}'::bool[]`, `[true,false,true,false,null]`},
		{"boolean_from_array", `SELECT ARRAY[1, 0]::boolean[]`, `[true,false]`},
		{"text_quoted_escapes", `SELECT '{"a","b,c","d\"e","f\\g",NULL,"NULL",""}'::text[]`, `["a","b,c","d\"e","f\\g",null,"NULL",""]`},
		{"varchar_array", `SELECT ARRAY[1, 2, 3]::varchar[]`, `["1","2","3"]`},
		{"varchar_mod_array", `SELECT ARRAY['abcdef', 'xy']::varchar(3)[]`, `["abc","xy"]`},
		{"nested_2d_int", `SELECT '{{1,2},{3,4}}'::int[]`, `[[1,2],[3,4]]`},
		{"nested_2d_int_explicit", `SELECT '{{1,2},{3,4}}'::int[][]`, `[[1,2],[3,4]]`},
		{"native_array_repeated_brackets", `SELECT ARRAY[1, 2]::int[][]`, `[1,2]`},
		{"nested_array_to_text", `SELECT ARRAY[ARRAY[1, 2], ARRAY[3, 4]]::text[]`, `[["1","2"],["3","4"]]`},
		{"cast_as_syntax", `SELECT CAST('{1,2,3}' AS int8[])`, `[1,2,3]`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var got string
			if err := db.QueryRow(tc.sql).Scan(&got); err != nil {
				t.Fatalf("%s: %v", tc.sql, err)
			}
			var gotVal, wantVal any
			if err := json.Unmarshal([]byte(got), &gotVal); err != nil {
				t.Fatalf("unmarshal got %q: %v", got, err)
			}
			if err := json.Unmarshal([]byte(tc.want), &wantVal); err != nil {
				t.Fatalf("unmarshal want %q: %v", tc.want, err)
			}
			gb, _ := json.Marshal(gotVal)
			wb, _ := json.Marshal(wantVal)
			if string(gb) != string(wb) {
				t.Fatalf("%s = %s, want %s", tc.sql, gb, wb)
			}
		})
	}

	// Error cases: range overflow and malformed array literals.
	badCases := []string{
		`SELECT '{32768}'::int2[]`,
		`SELECT '{3000000000}'::int4[]`,
		`SELECT '{1,}'::int[]`,
		`SELECT '{,1}'::int[]`,
		`SELECT '{"unterminated}'::text[]`,
		`SELECT '{1,2}extra'::int[]`,
		`SELECT 'not_an_array'::int[]`,
		`SELECT '` + strings.Repeat("{", 35) + "1" + strings.Repeat("}", 35) + `'::int[]`,
	}
	for _, q := range badCases {
		var dummy any
		if err := db.QueryRow(q).Scan(&dummy); err == nil {
			t.Fatalf("expected error for %q, got %v", q, dummy)
		}
	}

	// Bounded allocation guard: oversized array literal and cast-result expansion rejected before allocating.
	oversized := "{" + strings.Repeat("a,", (10<<20)/2+10) + "a}"
	if _, err := query.EvalCastValue(query.StringValue(oversized), "TEXT[]", nil); err == nil {
		t.Fatalf("expected error for oversized array literal")
	}
	small128 := "{" + strings.Repeat("a,", 127) + "a}"
	if _, err := query.EvalCastValue(query.StringValue(small128), "CHAR(10485760)[]", nil); err == nil {
		t.Fatalf("expected error for oversized CHAR(N)[] cast expansion")
	}
}
