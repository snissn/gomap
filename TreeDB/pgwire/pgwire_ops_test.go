package pgwire

import (
	"testing"
)

func TestPGWire_ExtendedPGOpsParamOIDPropagation(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	cases := []struct {
		name   string
		sql    string
		params [][]byte
		want   string
	}{
		{
			name:   "bitwise_and_params",
			sql:    `SELECT $1 & $2`,
			params: [][]byte{[]byte("6"), []byte("3")},
			want:   "2",
		},
		{
			name:   "bitwise_or_params",
			sql:    `SELECT $1 | $2`,
			params: [][]byte{[]byte("6"), []byte("3")},
			want:   "7",
		},
		{
			name:   "bitwise_xor_params",
			sql:    `SELECT $1 # $2`,
			params: [][]byte{[]byte("6"), []byte("3")},
			want:   "5",
		},
		{
			name:   "bitwise_shl_params",
			sql:    `SELECT $1 << $2`,
			params: [][]byte{[]byte("1"), []byte("4")},
			want:   "16",
		},
		{
			name:   "bitwise_not_param",
			sql:    `SELECT ~$1`,
			params: [][]byte{[]byte("5")},
			want:   "-6",
		},
		{
			name:   "power_params",
			sql:    `SELECT $1 ^ $2`,
			params: [][]byte{[]byte("2"), []byte("10")},
			want:   "1024",
		},
		{
			name:   "regex_params",
			sql:    `SELECT $1 ~ $2`,
			params: [][]byte{[]byte("foobar"), []byte("^foo")},
			want:   "t",
		},
		{
			name:   "concat_params",
			sql:    `SELECT $1 || $2`,
			params: [][]byte{[]byte("hi "), []byte("pg")},
			want:   "hi pg",
		},
		{
			name:   "concat_param_left_of_int",
			sql:    `SELECT $1 || 42`,
			params: [][]byte{[]byte("hello")},
			want:   "hello42",
		},
		{
			name:   "concat_param_right_of_int",
			sql:    `SELECT 1 || $1`,
			params: [][]byte{[]byte("x")},
			want:   "1x",
		},
		{
			name:   "power_param_fractional_right_of_int",
			sql:    `SELECT 9 ^ $1`,
			params: [][]byte{[]byte("0.5")},
			want:   "3",
		},
		{
			name:   "wrapped_paren_select_bitwise_params",
			sql:    `(SELECT $1 & $2 LIMIT 1) LIMIT 1`,
			params: [][]byte{[]byte("6"), []byte("3")},
			want:   "2",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// Pass nil param OIDs so pgwire must infer them from operator context.
			c.writeParse(tc.name, tc.sql, nil)
			c.writeBind("", tc.name, nil, tc.params, nil)
			c.writeDescribe('P', "")
			c.writeExecute("", 0)
			c.writeSync()

			expectMsg(t, c, respParseComplete)
			expectMsg(t, c, respBindComplete)
			expectMsg(t, c, respRowDescription)

			typ, payload, err := c.readMsg()
			if err != nil || typ != respDataRow {
				t.Fatalf("expected DataRow, got %q %v (payload=%q)", typ, err, string(payload))
			}
			row := parseDataRow(payload)
			if len(row) != 1 || string(row[0]) != tc.want {
				t.Fatalf("%s: got %q, want %q", tc.sql, string(row[0]), tc.want)
			}
			expectMsg(t, c, respCommandComplete)
			expectMsg(t, c, respReadyForQuery)
		})
	}

	t.Run("bitwise_not_explicit_int8_result_oid", func(t *testing.T) {
		c.writeParse("bitnot_i8", `SELECT ~$1`, []uint32{OIDInt8})
		c.writeBind("", "bitnot_i8", nil, [][]byte{[]byte("5")}, nil)
		c.writeDescribe('P', "")
		c.writeExecute("", 0)
		c.writeSync()

		expectMsg(t, c, respParseComplete)
		expectMsg(t, c, respBindComplete)
		typ, payload, err := c.readMsg()
		if err != nil || typ != respRowDescription {
			t.Fatalf("expected RowDescription, got %q %v", typ, err)
		}
		cols := parseRowDescription(payload)
		if len(cols) != 1 || cols[0].OID != OIDInt8 {
			t.Fatalf("SELECT ~$1 with OIDInt8: got cols=%+v, want single OIDInt8", cols)
		}
		typ, payload, err = c.readMsg()
		if err != nil || typ != respDataRow {
			t.Fatalf("expected DataRow, got %q %v", typ, err)
		}
		row := parseDataRow(payload)
		if len(row) != 1 || string(row[0]) != "-6" {
			t.Fatalf("got %q, want -6", string(row[0]))
		}
		expectMsg(t, c, respCommandComplete)
		expectMsg(t, c, respReadyForQuery)
	})

	t.Run("parenthesized_select_wrapper_describe_and_execute", func(t *testing.T) {
		c.writeParse("paren_lim", `(SELECT 1 AS n LIMIT 1) LIMIT 1`, nil)
		c.writeBind("", "paren_lim", nil, nil, nil)
		c.writeDescribe('P', "")
		c.writeExecute("", 0)
		c.writeSync()

		expectMsg(t, c, respParseComplete)
		expectMsg(t, c, respBindComplete)
		typ, payload, err := c.readMsg()
		if err != nil || typ != respRowDescription {
			t.Fatalf("expected RowDescription, got %q %v", typ, err)
		}
		cols := parseRowDescription(payload)
		if len(cols) != 1 || cols[0].Name != "n" || cols[0].OID != OIDInt8 {
			t.Fatalf("wrapper RowDescription got %+v, want [{Name:n OID:OIDInt8}]", cols)
		}
		typ, payload, err = c.readMsg()
		if err != nil || typ != respDataRow {
			t.Fatalf("expected DataRow, got %q %v (payload=%q)", typ, err, string(payload))
		}
		row := parseDataRow(payload)
		if len(row) != 1 || string(row[0]) != "1" {
			t.Fatalf("got %q, want 1", string(row[0]))
		}
		expectMsg(t, c, respCommandComplete)
		expectMsg(t, c, respReadyForQuery)
	})

	t.Run("parenthesized_select_star_row_schema_wrapper", func(t *testing.T) {
		if res := c.simpleQuery(`CREATE TABLE t_wrap_star (n INT, m TEXT)`); res.err != nil {
			t.Fatalf("create table: %v", res.err)
		}
		if res := c.simpleQuery(`INSERT INTO t_wrap_star (n, m) VALUES (7, 'ok')`); res.err != nil {
			t.Fatalf("insert: %v", res.err)
		}

		c.writeParse("paren_star", `(SELECT * FROM t_wrap_star LIMIT 1) LIMIT 1`, nil)
		c.writeBind("", "paren_star", nil, nil, nil)
		c.writeDescribe('P', "")
		c.writeExecute("", 0)
		c.writeSync()

		expectMsg(t, c, respParseComplete)
		expectMsg(t, c, respBindComplete)
		typ, payload, err := c.readMsg()
		if err != nil || typ != respRowDescription {
			t.Fatalf("expected RowDescription, got %q %v", typ, err)
		}
		cols := parseRowDescription(payload)
		if len(cols) != 3 ||
			cols[0].Name != "_id" || cols[0].OID != OIDText ||
			cols[1].Name != "n" || cols[1].OID != OIDInt8 ||
			cols[2].Name != "m" || cols[2].OID != OIDText {
			t.Fatalf("wrapper star RowDescription got %+v, want [(_id, OIDText), (n, OIDInt8), (m, OIDText)]", cols)
		}
		typ, payload, err = c.readMsg()
		if err != nil || typ != respDataRow {
			t.Fatalf("expected DataRow, got %q %v (payload=%q)", typ, err, string(payload))
		}
		row := parseDataRow(payload)
		if len(row) != 3 || string(row[1]) != "7" || string(row[2]) != "ok" {
			t.Fatalf("got %q, want [<_id> 7 ok]", row)
		}
		expectMsg(t, c, respCommandComplete)
		expectMsg(t, c, respReadyForQuery)
	})

	t.Run("derived_table_cross_join_star_describe_and_execute", func(t *testing.T) {
		c.writeParse("derived_join_star", `SELECT * FROM (SELECT 1 AS a) AS l CROSS JOIN (SELECT 2 AS b) AS r`, nil)
		c.writeBind("", "derived_join_star", nil, nil, nil)
		c.writeDescribe('P', "")
		c.writeExecute("", 0)
		c.writeSync()

		expectMsg(t, c, respParseComplete)
		expectMsg(t, c, respBindComplete)
		typ, payload, err := c.readMsg()
		if err != nil || typ != respRowDescription {
			t.Fatalf("expected RowDescription, got %q %v", typ, err)
		}
		cols := parseRowDescription(payload)
		if len(cols) != 2 ||
			cols[0].Name != "a" || cols[0].OID != OIDInt8 ||
			cols[1].Name != "b" || cols[1].OID != OIDInt8 {
			t.Fatalf("derived join star RowDescription got %+v, want [(a, OIDInt8), (b, OIDInt8)]", cols)
		}
		typ, payload, err = c.readMsg()
		if err != nil || typ != respDataRow {
			t.Fatalf("expected DataRow, got %q %v (payload=%q)", typ, err, string(payload))
		}
		row := parseDataRow(payload)
		if len(row) != 2 || string(row[0]) != "1" || string(row[1]) != "2" {
			t.Fatalf("got %q, want [1 2]", row)
		}
		expectMsg(t, c, respCommandComplete)
		expectMsg(t, c, respReadyForQuery)
	})

	t.Run("derived_table_unnest_star_describe_and_execute", func(t *testing.T) {
		c.writeParse("derived_unnest_star", `SELECT * FROM (SELECT NULL AS xs) s CROSS JOIN UNNEST(s.xs) AS elem`, nil)
		c.writeBind("", "derived_unnest_star", nil, nil, nil)
		c.writeDescribe('P', "")
		c.writeExecute("", 0)
		c.writeSync()

		expectMsg(t, c, respParseComplete)
		expectMsg(t, c, respBindComplete)
		typ, payload, err := c.readMsg()
		if err != nil || typ != respRowDescription {
			t.Fatalf("expected RowDescription, got %q %v", typ, err)
		}
		cols := parseRowDescription(payload)
		if len(cols) != 2 ||
			cols[0].Name != "xs" || cols[0].OID != OIDText ||
			cols[1].Name != "elem" || cols[1].OID != OIDText {
			t.Fatalf("derived unnest star RowDescription got %+v, want [(xs, OIDText), (elem, OIDText)]", cols)
		}
		expectMsg(t, c, respCommandComplete)
		expectMsg(t, c, respReadyForQuery)
	})

	t.Run("derived_table_cross_join_view_and_cte_star", func(t *testing.T) {
		if res := c.simpleQuery(`CREATE VIEW v_join_star AS SELECT 2 AS b`); res.err != nil {
			t.Fatalf("create view: %v", res.err)
		}

		c.writeParse("derived_join_view", `SELECT * FROM (SELECT 1 AS a) l CROSS JOIN v_join_star`, nil)
		c.writeBind("", "derived_join_view", nil, nil, nil)
		c.writeDescribe('P', "")
		c.writeExecute("", 0)
		c.writeSync()

		expectMsg(t, c, respParseComplete)
		expectMsg(t, c, respBindComplete)
		typ, payload, err := c.readMsg()
		if err != nil || typ != respRowDescription {
			t.Fatalf("expected RowDescription, got %q %v", typ, err)
		}
		cols := parseRowDescription(payload)
		if len(cols) != 2 ||
			cols[0].Name != "a" || cols[0].OID != OIDInt8 ||
			cols[1].Name != "b" || cols[1].OID != OIDInt8 {
			t.Fatalf("derived join view star RowDescription got %+v, want [(a, OIDInt8), (b, OIDInt8)]", cols)
		}
		typ, payload, err = c.readMsg()
		if err != nil || typ != respDataRow {
			t.Fatalf("expected DataRow, got %q %v (payload=%q)", typ, err, string(payload))
		}
		row := parseDataRow(payload)
		if len(row) != 2 || string(row[0]) != "1" || string(row[1]) != "2" {
			t.Fatalf("got %q, want [1 2]", row)
		}
		expectMsg(t, c, respCommandComplete)
		expectMsg(t, c, respReadyForQuery)

		c.writeParse("derived_join_cte", `WITH c(b) AS (SELECT 2) SELECT * FROM (SELECT 1 AS a) l CROSS JOIN c`, nil)
		c.writeBind("", "derived_join_cte", nil, nil, nil)
		c.writeDescribe('P', "")
		c.writeExecute("", 0)
		c.writeSync()

		expectMsg(t, c, respParseComplete)
		expectMsg(t, c, respBindComplete)
		typ, payload, err = c.readMsg()
		if err != nil || typ != respRowDescription {
			t.Fatalf("expected RowDescription, got %q %v", typ, err)
		}
		cols = parseRowDescription(payload)
		if len(cols) != 2 ||
			cols[0].Name != "a" || cols[0].OID != OIDInt8 ||
			cols[1].Name != "b" || cols[1].OID != OIDInt8 {
			t.Fatalf("derived join cte star RowDescription got %+v, want [(a, OIDInt8), (b, OIDInt8)]", cols)
		}
		typ, payload, err = c.readMsg()
		if err != nil || typ != respDataRow {
			t.Fatalf("expected DataRow, got %q %v (payload=%q)", typ, err, string(payload))
		}
		row = parseDataRow(payload)
		if len(row) != 2 || string(row[0]) != "1" || string(row[1]) != "2" {
			t.Fatalf("got %q, want [1 2]", row)
		}
		expectMsg(t, c, respCommandComplete)
		expectMsg(t, c, respReadyForQuery)
	})

	t.Run("derived_table_cross_join_empty_schemaless_star", func(t *testing.T) {
		if res := c.simpleQuery(`CREATE TABLE emptydocs_join_star ENGINE = document`); res.err != nil {
			t.Fatalf("create schemaless table: %v", res.err)
		}

		c.writeParse("derived_join_empty_doc", `SELECT * FROM (SELECT 1 AS a) l CROSS JOIN emptydocs_join_star`, nil)
		c.writeBind("", "derived_join_empty_doc", nil, nil, nil)
		c.writeDescribe('P', "")
		c.writeExecute("", 0)
		c.writeSync()

		expectMsg(t, c, respParseComplete)
		expectMsg(t, c, respBindComplete)
		typ, payload, err := c.readMsg()
		if err != nil || typ != respRowDescription {
			t.Fatalf("expected RowDescription, got %q %v", typ, err)
		}
		cols := parseRowDescription(payload)
		if len(cols) != 2 ||
			cols[0].Name != "a" || cols[0].OID != OIDInt8 ||
			cols[1].Name != "_id" || cols[1].OID != OIDText {
			t.Fatalf("derived join empty schemaless star RowDescription got %+v, want [(a, OIDInt8), (_id, OIDText)]", cols)
		}
		expectMsg(t, c, respCommandComplete)
		expectMsg(t, c, respReadyForQuery)
	})

	t.Run("nested_with_shadowing_cte_definition_time_scope_star", func(t *testing.T) {
		q := `WITH t AS (SELECT 1 AS a, 2 AS b) SELECT * FROM (WITH u AS (SELECT * FROM t), t AS (SELECT 3 AS c) SELECT * FROM u) s`
		c.writeParse("nested_cte_shadow", q, nil)
		c.writeBind("", "nested_cte_shadow", nil, nil, nil)
		c.writeDescribe('P', "")
		c.writeExecute("", 0)
		c.writeSync()

		expectMsg(t, c, respParseComplete)
		expectMsg(t, c, respBindComplete)
		typ, payload, err := c.readMsg()
		if err != nil || typ != respRowDescription {
			t.Fatalf("expected RowDescription, got %q %v", typ, err)
		}
		cols := parseRowDescription(payload)
		if len(cols) != 2 ||
			cols[0].Name != "a" || cols[0].OID != OIDInt8 ||
			cols[1].Name != "b" || cols[1].OID != OIDInt8 {
			t.Fatalf("nested CTE shadowing RowDescription got %+v, want [(a, OIDInt8), (b, OIDInt8)]", cols)
		}
		typ, payload, err = c.readMsg()
		if err != nil || typ != respDataRow {
			t.Fatalf("expected DataRow, got %q %v (payload=%q)", typ, err, string(payload))
		}
		row := parseDataRow(payload)
		if len(row) != 2 || string(row[0]) != "1" || string(row[1]) != "2" {
			t.Fatalf("got %q, want [1 2]", row)
		}
		expectMsg(t, c, respCommandComplete)
		expectMsg(t, c, respReadyForQuery)
	})

	t.Run("deeply_nested_derived_table_star_describe_and_execute", func(t *testing.T) {
		q := `SELECT 1 AS a, 2 AS b`
		for i := 0; i < 20; i++ {
			q = `SELECT * FROM (` + q + `) s`
		}
		q = `SELECT *, 3 AS c FROM (` + q + `) s`
		c.writeParse("deep_star", q, nil)
		c.writeBind("", "deep_star", nil, nil, nil)
		c.writeDescribe('P', "")
		c.writeExecute("", 0)
		c.writeSync()

		expectMsg(t, c, respParseComplete)
		expectMsg(t, c, respBindComplete)
		typ, payload, err := c.readMsg()
		if err != nil || typ != respRowDescription {
			t.Fatalf("expected RowDescription, got %q %v", typ, err)
		}
		cols := parseRowDescription(payload)
		if len(cols) != 3 ||
			cols[0].Name != "a" || cols[0].OID != OIDInt8 ||
			cols[1].Name != "b" || cols[1].OID != OIDInt8 ||
			cols[2].Name != "c" || cols[2].OID != OIDInt8 {
			t.Fatalf("deep star RowDescription got %+v, want [(a, OIDInt8), (b, OIDInt8), (c, OIDInt8)]", cols)
		}
		typ, payload, err = c.readMsg()
		if err != nil || typ != respDataRow {
			t.Fatalf("expected DataRow, got %q %v (payload=%q)", typ, err, string(payload))
		}
		row := parseDataRow(payload)
		if len(row) != 3 || string(row[0]) != "1" || string(row[1]) != "2" || string(row[2]) != "3" {
			t.Fatalf("got %q, want [1 2 3]", row)
		}
		expectMsg(t, c, respCommandComplete)
		expectMsg(t, c, respReadyForQuery)
	})
}
