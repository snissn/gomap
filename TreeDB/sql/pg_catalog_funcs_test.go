package sql_test

import (
	stdsql "database/sql"
	"strings"
	"testing"

	_ "github.com/snissn/gomap/TreeDB/sql"
)

func openPGCatalogFuncsTestDB(t *testing.T) *stdsql.DB {
	t.Helper()
	db, err := stdsql.Open("treedb", t.TempDir())
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func TestPGCatalogFuncs_LiteralsAndEdgeCases(t *testing.T) {
	db := openPGCatalogFuncsTestDB(t)

	t.Run("pg_table_is_visible", func(t *testing.T) {
		var vis stdsql.NullBool
		if err := db.QueryRow(`SELECT pg_table_is_visible(16384)`).Scan(&vis); err != nil || !vis.Valid || !vis.Bool {
			t.Fatalf("pg_table_is_visible(16384) = (%+v, %v), want (true, nil)", vis, err)
		}
		if err := db.QueryRow(`SELECT pg_table_is_visible(NULL)`).Scan(&vis); err != nil || vis.Valid {
			t.Fatalf("pg_table_is_visible(NULL) = (%+v, %v), want (NULL, nil)", vis, err)
		}
		if err := db.QueryRow(`SELECT pg_table_is_visible($1)`, "2200").Scan(&vis); err != nil || !vis.Valid || !vis.Bool {
			t.Fatalf("pg_table_is_visible('2200') = (%+v, %v), want (true, nil)", vis, err)
		}
		if err := db.QueryRow(`SELECT pg_table_is_visible('not_an_oid')`).Scan(&vis); err == nil {
			t.Fatalf("expected error for invalid oid string")
		}
		if err := db.QueryRow(`SELECT pg_table_is_visible()`).Scan(&vis); err == nil {
			t.Fatalf("expected arity error for 0 args")
		}
	})

	t.Run("current_schema_and_current_schemas", func(t *testing.T) {
		var s string
		if err := db.QueryRow(`SELECT current_schema()`).Scan(&s); err != nil || s != "public" {
			t.Fatalf("current_schema() = (%q, %v), want (public, nil)", s, err)
		}
		if err := db.QueryRow(`SELECT current_schemas(true)::text`).Scan(&s); err != nil || s != "{pg_catalog,public}" {
			t.Fatalf("current_schemas(true)::text = (%q, %v), want ({pg_catalog,public}, nil)", s, err)
		}
		if err := db.QueryRow(`SELECT current_schemas(false)::text`).Scan(&s); err != nil || s != "{public}" {
			t.Fatalf("current_schemas(false)::text = (%q, %v), want ({public}, nil)", s, err)
		}
		if err := db.QueryRow(`SELECT (current_schemas(true))[1]`).Scan(&s); err != nil || s != "pg_catalog" {
			t.Fatalf("(current_schemas(true))[1] = (%q, %v), want (pg_catalog, nil)", s, err)
		}
		if err := db.QueryRow(`SELECT (current_schemas(true))[2]`).Scan(&s); err != nil || s != "public" {
			t.Fatalf("(current_schemas(true))[2] = (%q, %v), want (public, nil)", s, err)
		}
		var n int64
		if err := db.QueryRow(`SELECT array_length(current_schemas(true))`).Scan(&n); err != nil || n != 2 {
			t.Fatalf("array_length(current_schemas(true)) = (%d, %v), want (2, nil)", n, err)
		}
		if err := db.QueryRow(`SELECT array_length(current_schemas(false))`).Scan(&n); err != nil || n != 1 {
			t.Fatalf("array_length(current_schemas(false)) = (%d, %v), want (1, nil)", n, err)
		}
		var ns stdsql.NullString
		if err := db.QueryRow(`SELECT current_schemas(NULL)`).Scan(&ns); err != nil || ns.Valid {
			t.Fatalf("current_schemas(NULL) = (%+v, %v), want (NULL, nil)", ns, err)
		}
		if err := db.QueryRow(`SELECT current_schemas('invalid_bool')`).Scan(&ns); err == nil {
			t.Fatalf("expected error for invalid bool string")
		}
	})

	t.Run("format_type", func(t *testing.T) {
		cases := []struct {
			query string
			want  string
		}{
			{`SELECT format_type(16, -1)`, "boolean"},
			{`SELECT format_type(17, -1)`, "bytea"},
			{`SELECT format_type(19, -1)`, "name"},
			{`SELECT format_type(20, -1)`, "bigint"},
			{`SELECT format_type(21, -1)`, "smallint"},
			{`SELECT format_type(23, -1)`, "integer"},
			{`SELECT format_type(23, NULL)`, "integer"},
			{`SELECT format_type(25, -1)`, "text"},
			{`SELECT format_type(26, -1)`, "oid"},
			{`SELECT format_type(114, -1)`, "json"},
			{`SELECT format_type(700, -1)`, "real"},
			{`SELECT format_type(701, -1)`, "double precision"},
			{`SELECT format_type(1042, -1)`, "character"},
			{`SELECT format_type(1042, 12)`, "character(8)"},
			{`SELECT format_type(1043, -1)`, "character varying"},
			{`SELECT format_type(1043, 24)`, "character varying(20)"},
			{`SELECT format_type(1082, -1)`, "date"},
			{`SELECT format_type(1114, -1)`, "timestamp without time zone"},
			{`SELECT format_type(1184, -1)`, "timestamp with time zone"},
			{`SELECT format_type(1700, -1)`, "numeric"},
			{`SELECT format_type(1700, 655366)`, "numeric(10,2)"},
			{`SELECT format_type(2950, -1)`, "uuid"},
			{`SELECT format_type(3802, -1)`, "jsonb"},
			{`SELECT format_type(1000, -1)`, "boolean[]"},
			{`SELECT format_type(1001, -1)`, "bytea[]"},
			{`SELECT format_type(1005, -1)`, "smallint[]"},
			{`SELECT format_type(1007, -1)`, "integer[]"},
			{`SELECT format_type(1009, -1)`, "text[]"},
			{`SELECT format_type(1015, 24)`, "character varying(20)[]"},
			{`SELECT format_type(1016, -1)`, "bigint[]"},
			{`SELECT format_type(1021, -1)`, "real[]"},
			{`SELECT format_type(1022, -1)`, "double precision[]"},
			{`SELECT format_type(3807, -1)`, "jsonb[]"},
			{`SELECT format_type(0, -1)`, "-"},
			{`SELECT format_type(999999, -1)`, "???"},
		}
		for _, tc := range cases {
			var got string
			if err := db.QueryRow(tc.query).Scan(&got); err != nil {
				t.Fatalf("%s: unexpected err: %v", tc.query, err)
			}
			if got != tc.want {
				t.Fatalf("%s: got %q, want %q", tc.query, got, tc.want)
			}
		}
		var ns stdsql.NullString
		if err := db.QueryRow(`SELECT format_type(NULL, -1)`).Scan(&ns); err != nil || ns.Valid {
			t.Fatalf("format_type(NULL, -1) = (%+v, %v), want (NULL, nil)", ns, err)
		}
		if err := db.QueryRow(`SELECT format_type(23)`).Scan(&ns); err == nil {
			t.Fatalf("expected arity error for format_type(23)")
		}
	})

	t.Run("pg_get_expr_and_pg_encoding_to_char_and_version", func(t *testing.T) {
		var ns stdsql.NullString
		if err := db.QueryRow(`SELECT pg_get_expr(NULL, 16384)`).Scan(&ns); err != nil || ns.Valid {
			t.Fatalf("pg_get_expr(2 args) = (%+v, %v), want (NULL, nil)", ns, err)
		}
		if err := db.QueryRow(`SELECT pg_get_expr('expr', 16384, true)`).Scan(&ns); err != nil || ns.Valid {
			t.Fatalf("pg_get_expr(3 args) = (%+v, %v), want (NULL, nil)", ns, err)
		}
		if err := db.QueryRow(`SELECT pg_get_expr(NULL)`).Scan(&ns); err == nil {
			t.Fatalf("expected arity error for pg_get_expr(1 arg)")
		}

		var enc string
		if err := db.QueryRow(`SELECT pg_encoding_to_char(6)`).Scan(&enc); err != nil || enc != "UTF8" {
			t.Fatalf("pg_encoding_to_char(6) = (%q, %v), want (UTF8, nil)", enc, err)
		}
		if err := db.QueryRow(`SELECT pg_encoding_to_char(NULL)`).Scan(&ns); err != nil || ns.Valid {
			t.Fatalf("pg_encoding_to_char(NULL) = (%+v, %v), want (NULL, nil)", ns, err)
		}
		if err := db.QueryRow(`SELECT pg_encoding_to_char('bad')`).Scan(&ns); err == nil {
			t.Fatalf("expected error for pg_encoding_to_char('bad')")
		}

		var ver string
		if err := db.QueryRow(`SELECT version()`).Scan(&ver); err != nil || ver != "PostgreSQL 17.0 (TreeDB)" {
			t.Fatalf("version() = (%q, %v), want (PostgreSQL 17.0 (TreeDB), nil)", ver, err)
		}
	})

	t.Run("current_setting", func(t *testing.T) {
		cases := []struct {
			name string
			want string
		}{
			{"server_version", "17.0"},
			{"server_version_num", "170000"},
			{"SERVER_VERSION_NUM", "170000"},
			{"server_encoding", "UTF8"},
			{"client_encoding", "UTF8"},
			{"standard_conforming_strings", "on"},
			{"TimeZone", "UTC"},
			{"search_path", `"$user", public`},
			{"transaction_isolation", "repeatable read"},
			{"DateStyle", "ISO, MDY"},
			{"integer_datetimes", "on"},
		}
		for _, tc := range cases {
			var got string
			if err := db.QueryRow(`SELECT current_setting($1)`, tc.name).Scan(&got); err != nil {
				t.Fatalf("current_setting(%q): unexpected err: %v", tc.name, err)
			}
			if got != tc.want {
				t.Fatalf("current_setting(%q) = %q, want %q", tc.name, got, tc.want)
			}
		}

		var ns stdsql.NullString
		if err := db.QueryRow(`SELECT current_setting('unknown.param', true)`).Scan(&ns); err != nil || ns.Valid {
			t.Fatalf("current_setting('unknown.param', true) = (%+v, %v), want (NULL, nil)", ns, err)
		}
		if err := db.QueryRow(`SELECT current_setting('unknown.param', false)`).Scan(&ns); err == nil || !strings.Contains(err.Error(), "unrecognized configuration parameter") {
			t.Fatalf("current_setting('unknown.param', false) err = %v, want unrecognized configuration parameter", err)
		}
		if err := db.QueryRow(`SELECT current_setting('unknown.param')`).Scan(&ns); err == nil || !strings.Contains(err.Error(), "unrecognized configuration parameter") {
			t.Fatalf("current_setting('unknown.param') err = %v, want unrecognized configuration parameter", err)
		}
		if err := db.QueryRow(`SELECT current_setting(NULL)`).Scan(&ns); err != nil || ns.Valid {
			t.Fatalf("current_setting(NULL) = (%+v, %v), want (NULL, nil)", ns, err)
		}
		if err := db.QueryRow(`SELECT current_setting('server_version', NULL)`).Scan(&ns); err != nil || ns.Valid {
			t.Fatalf("current_setting('server_version', NULL) = (%+v, %v), want (NULL, nil)", ns, err)
		}
		if err := db.QueryRow(`SELECT current_setting()`).Scan(&ns); err == nil {
			t.Fatalf("expected arity error for current_setting()")
		}
	})
}

func TestPGCatalogFuncs_CatalogViewsAndPhysicalTable(t *testing.T) {
	db := openPGCatalogFuncsTestDB(t)

	if _, err := db.Exec(`CREATE TABLE accounts (id BIGINT NOT NULL PRIMARY KEY, name TEXT NOT NULL, balance DOUBLE PRECISION, active BOOLEAN, payload BYTEA) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE accounts: %v", err)
	}
	if _, err := db.Exec(`CREATE INDEX idx_accounts_name ON accounts (name)`); err != nil {
		t.Fatalf("CREATE INDEX: %v", err)
	}

	// 1. Catalog JOIN using pg_table_is_visible(c.oid), format_type(a.atttypid, -1), pg_get_expr, current_schema().
	rows, err := db.Query(`
		SELECT a.attname, format_type(a.atttypid, -1), pg_table_is_visible(c.oid), pg_get_expr(NULL, c.oid), current_schema()
		FROM pg_catalog.pg_attribute a
		JOIN pg_catalog.pg_class c ON a.attrelid = c.oid
		WHERE c.relname = 'accounts'
		  AND pg_table_is_visible(c.oid)
		  AND a.attnum > 0
		ORDER BY a.attnum
	`)
	if err != nil {
		t.Fatalf("catalog query: %v", err)
	}
	defer func() { _ = rows.Close() }()

	type attrInfo struct {
		name   string
		typ    string
		vis    bool
		expr   stdsql.NullString
		schema string
	}
	var got []attrInfo
	for rows.Next() {
		var r attrInfo
		if err := rows.Scan(&r.name, &r.typ, &r.vis, &r.expr, &r.schema); err != nil {
			t.Fatalf("scan: %v", err)
		}
		got = append(got, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows.Err: %v", err)
	}
	wantCols := [][2]string{
		{"id", "bigint"},
		{"name", "text"},
		{"balance", "double precision"},
		{"active", "boolean"},
		{"payload", "bytea"},
	}
	if len(got) != len(wantCols) {
		t.Fatalf("got %d attrs (%+v), want %d", len(got), got, len(wantCols))
	}
	for i, w := range wantCols {
		if got[i].name != w[0] || got[i].typ != w[1] || !got[i].vis || got[i].expr.Valid || got[i].schema != "public" {
			t.Fatalf("attr[%d] = %+v, want name=%q typ=%q vis=true expr=NULL schema=public", i, got[i], w[0], w[1])
		}
	}

	// 2. Dynamic evaluation against a physical row-engine table (exercises compiler.go -> query.CallCustom).
	if _, err := db.Exec(`CREATE TABLE type_probe (id BIGINT NOT NULL PRIMARY KEY, type_oid BIGINT, typemod BIGINT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE type_probe: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO type_probe (id, type_oid, typemod) VALUES (1, 20, -1), (2, 1043, 24), (3, NULL, -1)`); err != nil {
		t.Fatalf("INSERT type_probe: %v", err)
	}
	probeRows, err := db.Query(`
		SELECT id, format_type(type_oid, typemod), pg_table_is_visible(id), current_setting('server_version_num')
		FROM type_probe
		WHERE pg_table_is_visible(id)
		ORDER BY id
	`)
	if err != nil {
		t.Fatalf("physical table query: %v", err)
	}
	defer func() { _ = probeRows.Close() }()

	type probeRow struct {
		id  int64
		typ stdsql.NullString
		vis bool
		ver string
	}
	var gotProbes []probeRow
	for probeRows.Next() {
		var r probeRow
		if err := probeRows.Scan(&r.id, &r.typ, &r.vis, &r.ver); err != nil {
			t.Fatalf("scan probe: %v", err)
		}
		gotProbes = append(gotProbes, r)
	}
	if err := probeRows.Err(); err != nil {
		t.Fatalf("probeRows.Err: %v", err)
	}
	if len(gotProbes) != 3 {
		t.Fatalf("got %d probe rows, want 3", len(gotProbes))
	}
	if !gotProbes[0].typ.Valid || gotProbes[0].typ.String != "bigint" || !gotProbes[0].vis || gotProbes[0].ver != "170000" {
		t.Fatalf("probe[0] = %+v", gotProbes[0])
	}
	if !gotProbes[1].typ.Valid || gotProbes[1].typ.String != "character varying(20)" {
		t.Fatalf("probe[1] = %+v", gotProbes[1])
	}
	if gotProbes[2].typ.Valid {
		t.Fatalf("probe[2] expected NULL format_type, got %+v", gotProbes[2])
	}
}
