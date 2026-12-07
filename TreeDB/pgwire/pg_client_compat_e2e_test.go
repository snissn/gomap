package pgwire

import (
	"encoding/binary"
	"strings"
	"testing"
)

type extSyncResult struct {
	parsed    bool
	bound     bool
	paramOIDs []uint32
	cols      []colDesc
	noData    bool
	rows      [][][]byte
	tag       string
	err       *PGError
	state     byte
}

func (c *pgClient) readUntilReady(t *testing.T) extSyncResult {
	t.Helper()
	var res extSyncResult
	for {
		mt, payload, err := c.readMsg()
		if err != nil {
			t.Fatalf("readMsg: %v", err)
		}
		switch mt {
		case respParseComplete:
			res.parsed = true
		case respBindComplete:
			res.bound = true
		case respParamDescription:
			if len(payload) >= 2 {
				n := int(binary.BigEndian.Uint16(payload[:2]))
				res.paramOIDs = make([]uint32, n)
				for i := 0; i < n && 2+4*(i+1) <= len(payload); i++ {
					res.paramOIDs[i] = binary.BigEndian.Uint32(payload[2+4*i : 2+4*(i+1)])
				}
			}
		case respRowDescription:
			res.cols = parseRowDescription(payload)
		case respNoData:
			res.noData = true
		case respDataRow:
			res.rows = append(res.rows, parseDataRow(payload))
		case respCommandComplete:
			res.tag, _, _ = readCString(payload, 0)
		case respError:
			res.err = parseErrorPayload(payload)
		case respReadyForQuery:
			res.state = payload[0]
			c.state = res.state
			return res
		}
	}
}

func TestPGWire_ClientAndORMCompatE2E(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "row"})
	cli := dialPG(t, "tcp", env.addr, true)
	defer cli.close()

	// Seed representative schema (table + secondary index + view).
	for _, ddl := range []string{
		`CREATE TABLE orm_users (id BIGINT NOT NULL PRIMARY KEY, email TEXT NOT NULL, balance DOUBLE PRECISION, active BOOLEAN, raw_blob BYTEA)`,
		`CREATE INDEX idx_orm_users_email ON orm_users (email)`,
		`CREATE VIEW active_orm_users AS SELECT id, email FROM orm_users WHERE active = true`,
	} {
		res := cli.simpleQuery(ddl)
		if res.err != nil {
			t.Fatalf("DDL %q failed: %v", ddl, res.err)
		}
	}

	t.Run("psql_introspection_queries", func(t *testing.T) {
		// \dn: list schemas
		dn := cli.simpleQuery(`SELECT nspname FROM pg_catalog.pg_namespace WHERE nspname IN ('pg_catalog', 'public', 'information_schema') ORDER BY nspname`)
		if dn.err != nil {
			t.Fatalf(`\dn query failed: %v`, dn.err)
		}
		if len(dn.rows) != 3 || string(dn.rows[0][0]) != "information_schema" || string(dn.rows[1][0]) != "pg_catalog" || string(dn.rows[2][0]) != "public" {
			t.Fatalf(`\dn rows = %q, want [information_schema pg_catalog public]`, dn.rows)
		}

		// \dt: list visible tables in current_schema()
		dt := cli.simpleQuery(`
			SELECT n.nspname, c.relname, c.relkind
			FROM pg_catalog.pg_class c
			JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
			WHERE c.relkind IN ('r', 'p')
			  AND n.nspname = current_schema()
			  AND pg_table_is_visible(c.oid)
			ORDER BY c.relname
		`)
		if dt.err != nil {
			t.Fatalf(`\dt query failed: %v`, dt.err)
		}
		if len(dt.rows) != 1 || string(dt.rows[0][0]) != "public" || string(dt.rows[0][1]) != "orm_users" || string(dt.rows[0][2]) != "r" {
			t.Fatalf(`\dt rows = %q, want [[public orm_users r]]`, dt.rows)
		}

		// \dv: list visible views
		dv := cli.simpleQuery(`
			SELECT n.nspname, c.relname, c.relkind
			FROM pg_catalog.pg_class c
			JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
			WHERE c.relkind = 'v'
			  AND pg_table_is_visible(c.oid)
			ORDER BY c.relname
		`)
		if dv.err != nil {
			t.Fatalf(`\dv query failed: %v`, dv.err)
		}
		if len(dv.rows) != 1 || string(dv.rows[0][1]) != "active_orm_users" || string(dv.rows[0][2]) != "v" {
			t.Fatalf(`\dv rows = %q, want [[public active_orm_users v]]`, dv.rows)
		}

		// \di: list visible indexes joined with pg_index
		di := cli.simpleQuery(`
			SELECT c.relname, i.indisprimary
			FROM pg_catalog.pg_class c
			JOIN pg_catalog.pg_index i ON i.indexrelid = c.oid
			WHERE c.relkind = 'i'
			  AND pg_table_is_visible(c.oid)
			ORDER BY c.relname
		`)
		if di.err != nil {
			t.Fatalf(`\di query failed: %v`, di.err)
		}
		if len(di.rows) != 2 {
			t.Fatalf(`\di row count = %d (%q), want 2`, len(di.rows), di.rows)
		}

		// \d orm_users: column names, format_type(atttypid, -1), attnotnull, pg_get_expr stub
		desc := cli.simpleQuery(`
			SELECT a.attname, format_type(a.atttypid, -1), a.attnotnull, pg_get_expr(NULL, c.oid)
			FROM pg_catalog.pg_attribute a
			JOIN pg_catalog.pg_class c ON a.attrelid = c.oid
			WHERE c.relname = 'orm_users'
			  AND pg_table_is_visible(c.oid)
			  AND a.attnum > 0
			  AND a.attisdropped = false
			ORDER BY a.attnum
		`)
		if desc.err != nil {
			t.Fatalf(`\d orm_users query failed: %v`, desc.err)
		}
		want := [][3]string{
			{"id", "bigint", "t"},
			{"email", "text", "t"},
			{"balance", "double precision", "f"},
			{"active", "boolean", "f"},
			{"raw_blob", "bytea", "f"},
		}
		if len(desc.rows) != len(want) {
			t.Fatalf(`\d rows = %d, want %d`, len(desc.rows), len(want))
		}
		for i, w := range want {
			if string(desc.rows[i][0]) != w[0] || string(desc.rows[i][1]) != w[1] || string(desc.rows[i][2]) != w[2] || desc.rows[i][3] != nil {
				t.Fatalf(`\d row[%d] = (%q, %q, %q, %v), want (%q, %q, %q, nil)`,
					i, desc.rows[i][0], desc.rows[i][1], desc.rows[i][2], desc.rows[i][3], w[0], w[1], w[2])
			}
		}
	})

	t.Run("session_and_current_setting_introspection", func(t *testing.T) {
		res := cli.simpleQuery(`
			SELECT
				version(),
				current_schema(),
				current_schemas(true)::text,
				current_schemas(false)::text,
				current_setting('server_version_num'),
				current_setting('standard_conforming_strings'),
				current_setting('TimeZone'),
				current_setting('does_not_exist', true),
				pg_encoding_to_char(6)
		`)
		if res.err != nil {
			t.Fatalf("session query failed: %v", res.err)
		}
		if len(res.rows) != 1 || len(res.rows[0]) != 9 {
			t.Fatalf("unexpected row shape: %+v", res.rows)
		}
		row := res.rows[0]
		if !strings.HasPrefix(string(row[0]), "PostgreSQL 17.0") {
			t.Fatalf("version() = %q", row[0])
		}
		if string(row[1]) != "public" {
			t.Fatalf("current_schema() = %q", row[1])
		}
		if string(row[2]) != "{pg_catalog,public}" {
			t.Fatalf("current_schemas(true)::text = %q", row[2])
		}
		if string(row[3]) != "{public}" {
			t.Fatalf("current_schemas(false)::text = %q", row[3])
		}
		if string(row[4]) != "170000" {
			t.Fatalf("current_setting('server_version_num') = %q", row[4])
		}
		if string(row[5]) != "on" {
			t.Fatalf("current_setting('standard_conforming_strings') = %q", row[5])
		}
		if string(row[6]) != "UTC" {
			t.Fatalf("current_setting('TimeZone') = %q", row[6])
		}
		if row[7] != nil {
			t.Fatalf("current_setting('does_not_exist', true) = %q, want NULL", row[7])
		}
		if string(row[8]) != "UTF8" {
			t.Fatalf("pg_encoding_to_char(6) = %q", row[8])
		}

		// Unknown setting without missing_ok must return a PG error and leave conn idle.
		errRes := cli.simpleQuery(`SELECT current_setting('no_such_guc')`)
		if errRes.err == nil {
			t.Fatalf("expected error for unknown current_setting")
		}
		if errRes.state != 'I' {
			t.Fatalf("state after error = %q, want 'I'", errRes.state)
		}
	})

	t.Run("pgx_v5_extended_protocol_discovery_and_crud", func(t *testing.T) {
		// 1. pg_catalog.pg_type discovery via Parse + Describe + Bind (binary result format) + Execute + Sync.
		cli.writeParse("pgx_type_discover", `SELECT oid, typname, typcategory FROM pg_catalog.pg_type WHERE typname = $1`, []uint32{OIDText})
		cli.writeDescribe('S', "pgx_type_discover")
		cli.writeBind("", "pgx_type_discover", []int16{FormatText}, [][]byte{[]byte("int8")}, []int16{FormatBinary, FormatText, FormatText})
		cli.writeExecute("", 0)
		cli.writeSync()

		r := cli.readUntilReady(t)
		if r.err != nil {
			t.Fatalf("pgx_type_discover error: %v", r.err)
		}
		if !r.parsed || !r.bound {
			t.Fatalf("expected ParseComplete and BindComplete, got %+v", r)
		}
		if len(r.rows) != 1 || len(r.rows[0]) != 3 {
			t.Fatalf("pgx_type_discover rows = %+v", r.rows)
		}
		if len(r.rows[0][0]) != 8 {
			t.Fatalf("expected 8-byte binary int8 oid, got len=%d (%x)", len(r.rows[0][0]), r.rows[0][0])
		}
		gotOID := int64(binary.BigEndian.Uint64(r.rows[0][0]))
		if gotOID != 20 || string(r.rows[0][1]) != "int8" || string(r.rows[0][2]) != "N" {
			t.Fatalf("pgx_type_discover = (%d, %q, %q), want (20, int8, N)", gotOID, r.rows[0][1], r.rows[0][2])
		}

		// 2. Reuse prepared statement for another type with all-text result format.
		cli.writeBind("", "pgx_type_discover", []int16{FormatText}, [][]byte{[]byte("text")}, []int16{FormatText})
		cli.writeExecute("", 0)
		cli.writeSync()
		r2 := cli.readUntilReady(t)
		if r2.err != nil || len(r2.rows) != 1 || string(r2.rows[0][0]) != "25" {
			t.Fatalf("pgx_type_discover reuse = (%+v, err=%v), want oid=25", r2.rows, r2.err)
		}

		// 3. Parameterized format_type($1, $2) via Extended Protocol.
		cli.writeParse("pgx_fmt_type", `SELECT format_type($1, $2)`, []uint32{OIDInt8, OIDInt8})
		cli.writeBind("", "pgx_fmt_type", []int16{FormatText, FormatText}, [][]byte{[]byte("1043"), []byte("24")}, []int16{FormatText})
		cli.writeExecute("", 0)
		cli.writeSync()
		rFmt := cli.readUntilReady(t)
		if rFmt.err != nil || len(rFmt.rows) != 1 || string(rFmt.rows[0][0]) != "character varying(20)" {
			t.Fatalf("pgx_fmt_type = (%+v, err=%v), want character varying(20)", rFmt.rows, rFmt.err)
		}

		// 4. Prepared CRUD with statement reuse (INSERT + binary/text SELECT + UPDATE + DELETE).
		cli.writeParse("stmt_ins", `INSERT INTO orm_users (id, email, balance, active) VALUES ($1, $2, $3, $4)`, []uint32{OIDInt8, OIDText, OIDFloat8, OIDBool})
		cli.writeBind("", "stmt_ins", []int16{FormatText}, [][]byte{[]byte("1"), []byte("alice@example.com"), []byte("125.5"), []byte("true")}, nil)
		cli.writeExecute("", 0)
		cli.writeSync()
		if ins := cli.readUntilReady(t); ins.err != nil {
			t.Fatalf("stmt_ins #1 error: %v", ins.err)
		}

		// Reuse stmt_ins for row 2.
		cli.writeBind("", "stmt_ins", []int16{FormatText}, [][]byte{[]byte("2"), []byte("bob@example.com"), []byte("42.0"), []byte("false")}, nil)
		cli.writeExecute("", 0)
		cli.writeSync()
		if ins2 := cli.readUntilReady(t); ins2.err != nil {
			t.Fatalf("stmt_ins #2 error: %v", ins2.err)
		}

		// Prepare SELECT and execute twice (once binary int8 + text email, once text).
		cli.writeParse("stmt_get", `SELECT id, email FROM orm_users WHERE id = $1`, []uint32{OIDInt8})
		cli.writeDescribe('S', "stmt_get")
		cli.writeBind("", "stmt_get", []int16{FormatText}, [][]byte{[]byte("1")}, []int16{FormatBinary, FormatText})
		cli.writeExecute("", 0)
		cli.writeSync()
		sel1 := cli.readUntilReady(t)
		if sel1.err != nil || len(sel1.rows) != 1 {
			t.Fatalf("stmt_get #1 = (%+v, err=%v)", sel1.rows, sel1.err)
		}
		if int64(binary.BigEndian.Uint64(sel1.rows[0][0])) != 1 || string(sel1.rows[0][1]) != "alice@example.com" {
			t.Fatalf("stmt_get #1 decoded = (%x, %q)", sel1.rows[0][0], sel1.rows[0][1])
		}

		cli.writeBind("", "stmt_get", []int16{FormatText}, [][]byte{[]byte("2")}, []int16{FormatText})
		cli.writeExecute("", 0)
		cli.writeSync()
		sel2 := cli.readUntilReady(t)
		if sel2.err != nil || len(sel2.rows) != 1 || string(sel2.rows[0][0]) != "2" || string(sel2.rows[0][1]) != "bob@example.com" {
			t.Fatalf("stmt_get #2 = (%+v, err=%v)", sel2.rows, sel2.err)
		}

		// Close prepared statements cleanly.
		cli.writeClose('S', "pgx_type_discover")
		cli.writeClose('S', "pgx_fmt_type")
		cli.writeClose('S', "stmt_ins")
		cli.writeClose('S', "stmt_get")
		cli.writeSync()
		if cl := cli.readUntilReady(t); cl.err != nil {
			t.Fatalf("close statements error: %v", cl.err)
		}

		// Active session SET must be reflected by current_setting().
		if r := cli.simpleQuery(`SET application_name = 'probe'`); r.err != nil {
			t.Fatalf("SET application_name: %v", r.err)
		}
		cs := cli.simpleQuery(`SELECT current_setting('application_name')`)
		if cs.err != nil || len(cs.rows) != 1 || string(cs.rows[0][0]) != "probe" {
			t.Fatalf("current_setting('application_name') after SET = (%q, err=%v), want 'probe'", cs.rows, cs.err)
		}

		// pg_table_is_visible must advertise OIDBool and encode binary 1-byte bool.
		cli.writeParse("pgx_vis", `SELECT pg_table_is_visible(c.oid) FROM pg_catalog.pg_class c WHERE c.relname = 'orm_users'`, nil)
		cli.writeDescribe('S', "pgx_vis")
		cli.writeBind("", "pgx_vis", nil, nil, []int16{FormatBinary})
		cli.writeExecute("", 0)
		cli.writeSync()
		vis := cli.readUntilReady(t)
		if vis.err != nil || len(vis.rows) != 1 || len(vis.rows[0][0]) != 1 || vis.rows[0][0][0] != 1 {
			t.Fatalf("binary pg_table_is_visible = (%x, err=%v), want single byte 0x01", vis.rows, vis.err)
		}
		cli.writeClose('S', "pgx_vis")
		cli.writeSync()
		_ = cli.readUntilReady(t)

		// Uncast current_schemas(true) must advertise OIDNameArray (1003) and encode
		// PG text array "{pg_catalog,public}" and PG binary name[] wire format.
		schemasText := cli.simpleQuery(`SELECT current_schemas(true)`)
		if schemasText.err != nil || len(schemasText.cols) != 1 || schemasText.cols[0].OID != OIDNameArray {
			t.Fatalf("current_schemas(true) RowDescription = (%+v, err=%v), want OIDNameArray (%d)", schemasText.cols, schemasText.err, OIDNameArray)
		}
		if len(schemasText.rows) != 1 || string(schemasText.rows[0][0]) != "{pg_catalog,public}" {
			t.Fatalf("current_schemas(true) text = %q, want {pg_catalog,public}", schemasText.rows)
		}
		cli.writeParse("pgx_schemas", `SELECT current_schemas(true)`, nil)
		cli.writeDescribe('S', "pgx_schemas")
		cli.writeBind("", "pgx_schemas", nil, nil, []int16{FormatBinary})
		cli.writeExecute("", 0)
		cli.writeSync()
		schemasBin := cli.readUntilReady(t)
		if schemasBin.err != nil || len(schemasBin.cols) != 1 || schemasBin.cols[0].OID != OIDNameArray || len(schemasBin.rows) != 1 {
			t.Fatalf("binary current_schemas(true) = (cols=%+v, rows=%x, err=%v)", schemasBin.cols, schemasBin.rows, schemasBin.err)
		}
		rawBin := schemasBin.rows[0][0]
		wantBin := appendPGNameArrayBinary(nil, []string{"pg_catalog", "public"})
		if string(rawBin) != string(wantBin) {
			t.Fatalf("binary current_schemas(true) = %x, want %x", rawBin, wantBin)
		}
		cli.writeClose('S', "pgx_schemas")
		cli.writeSync()
		_ = cli.readUntilReady(t)
	})

	t.Run("orm_transactional_workflow", func(t *testing.T) {
		if r := cli.simpleQuery(`CREATE TABLE orm_tx_users WITH (document_format = 'json')`); r.err != nil {
			t.Fatalf("CREATE TABLE orm_tx_users: %v", r.err)
		}

		// 1. BEGIN -> INSERT -> RYOW SELECT -> UPDATE -> RYOW SELECT -> ROLLBACK.
		if r := cli.simpleQuery(`BEGIN`); r.err != nil || r.state != 'T' {
			t.Fatalf("BEGIN = (state=%q, err=%v)", r.state, r.err)
		}
		if r := cli.simpleQuery(`INSERT INTO orm_tx_users (id, email, balance, active) VALUES (10, 'temp@example.com', 10.0, true)`); r.err != nil {
			t.Fatalf("tx INSERT: %v", r.err)
		}
		ryow1 := cli.simpleQuery(`SELECT email FROM orm_tx_users WHERE id = 10`)
		if ryow1.err != nil || len(ryow1.rows) != 1 || string(ryow1.rows[0][0]) != "temp@example.com" {
			t.Fatalf("RYOW SELECT after INSERT = (%q, err=%v)", ryow1.rows, ryow1.err)
		}
		if r := cli.simpleQuery(`UPDATE orm_tx_users SET email = 'temp2@example.com' WHERE id = 10`); r.err != nil {
			t.Fatalf("tx UPDATE: %v", r.err)
		}
		ryow2 := cli.simpleQuery(`SELECT email FROM orm_tx_users WHERE id = 10`)
		if ryow2.err != nil || len(ryow2.rows) != 1 || string(ryow2.rows[0][0]) != "temp2@example.com" {
			t.Fatalf("RYOW SELECT after UPDATE = (%q, err=%v)", ryow2.rows, ryow2.err)
		}
		if r := cli.simpleQuery(`ROLLBACK`); r.err != nil || r.state != 'I' {
			t.Fatalf("ROLLBACK = (state=%q, err=%v)", r.state, r.err)
		}
		afterRB := cli.simpleQuery(`SELECT COUNT(*) FROM orm_tx_users WHERE id = 10`)
		if afterRB.err != nil || len(afterRB.rows) != 1 || string(afterRB.rows[0][0]) != "0" {
			t.Fatalf("post-ROLLBACK count = (%q, err=%v), want 0", afterRB.rows, afterRB.err)
		}

		// 2. BEGIN -> INSERT -> UPDATE -> COMMIT and verify visibility on a second connection.
		if r := cli.simpleQuery(`BEGIN`); r.err != nil || r.state != 'T' {
			t.Fatalf("BEGIN #2 = (state=%q, err=%v)", r.state, r.err)
		}
		if r := cli.simpleQuery(`INSERT INTO orm_tx_users (id, email, balance, active) VALUES (11, 'commit@example.com', 50.0, true)`); r.err != nil {
			t.Fatalf("tx2 INSERT: %v", r.err)
		}
		if r := cli.simpleQuery(`UPDATE orm_tx_users SET balance = 75.5 WHERE id = 11`); r.err != nil {
			t.Fatalf("tx2 UPDATE: %v", r.err)
		}
		if r := cli.simpleQuery(`COMMIT`); r.err != nil || r.state != 'I' {
			t.Fatalf("COMMIT = (state=%q, err=%v)", r.state, r.err)
		}

		cli2 := dialPG(t, "tcp", env.addr, false)
		defer cli2.close()
		vis := cli2.simpleQuery(`SELECT email, balance FROM orm_tx_users WHERE id = 11`)
		if vis.err != nil || len(vis.rows) != 1 || string(vis.rows[0][0]) != "commit@example.com" || string(vis.rows[0][1]) != "75.5" {
			t.Fatalf("conn2 visibility = (%q, err=%v), want [commit@example.com 75.5]", vis.rows, vis.err)
		}

		// 3. Verify ORM nested SAVEPOINT / ROLLBACK TO SAVEPOINT / RELEASE SAVEPOINT workflow.
		if r := cli.simpleQuery(`BEGIN`); r.err != nil || r.state != 'T' {
			t.Fatalf("BEGIN #3 = (state=%q, err=%v)", r.state, r.err)
		}
		if r := cli.simpleQuery(`INSERT INTO orm_tx_users (id, email, balance, active) VALUES (12, 'outer@example.com', 100.0, true)`); r.err != nil {
			t.Fatalf("tx3 outer INSERT: %v", r.err)
		}
		if r := cli.simpleQuery(`SAVEPOINT sp1`); r.err != nil || r.state != 'T' {
			t.Fatalf("SAVEPOINT sp1 = (state=%q, err=%v)", r.state, r.err)
		}
		if r := cli.simpleQuery(`INSERT INTO orm_tx_users (id, email, balance, active) VALUES (13, 'inner@example.com', 200.0, true)`); r.err != nil {
			t.Fatalf("tx3 inner INSERT: %v", r.err)
		}
		if r := cli.simpleQuery(`ROLLBACK TO SAVEPOINT sp1`); r.err != nil || r.state != 'T' {
			t.Fatalf("ROLLBACK TO SAVEPOINT sp1 = (state=%q, err=%v)", r.state, r.err)
		}
		if r := cli.simpleQuery(`RELEASE SAVEPOINT sp1`); r.err != nil || r.state != 'T' {
			t.Fatalf("RELEASE SAVEPOINT sp1 = (state=%q, err=%v)", r.state, r.err)
		}
		if r := cli.simpleQuery(`COMMIT`); r.err != nil || r.state != 'I' {
			t.Fatalf("COMMIT #3 = (state=%q, err=%v)", r.state, r.err)
		}
		outerRow := cli2.simpleQuery(`SELECT email FROM orm_tx_users WHERE id = 12`)
		if outerRow.err != nil || len(outerRow.rows) != 1 || string(outerRow.rows[0][0]) != "outer@example.com" {
			t.Fatalf("outer row after SAVEPOINT commit = (%q, err=%v), want outer@example.com", outerRow.rows, outerRow.err)
		}
		innerRow := cli2.simpleQuery(`SELECT COUNT(*) FROM orm_tx_users WHERE id = 13`)
		if innerRow.err != nil || len(innerRow.rows) != 1 || string(innerRow.rows[0][0]) != "0" {
			t.Fatalf("rolled-back inner row count = (%q, err=%v), want 0", innerRow.rows, innerRow.err)
		}

		// 4. Verify live SET session lookup works inside BEGIN ... COMMIT and via CREATE VIEW.
		if r := cli.simpleQuery(`SET application_name = 'tx_probe'`); r.err != nil {
			t.Fatalf("SET application_name: %v", r.err)
		}
		if r := cli.simpleQuery(`BEGIN`); r.err != nil || r.state != 'T' {
			t.Fatalf("BEGIN #4 = (state=%q, err=%v)", r.state, r.err)
		}
		txSetting := cli.simpleQuery(`SELECT current_setting('application_name') FROM orm_tx_users LIMIT 1`)
		if txSetting.err != nil || len(txSetting.rows) != 1 || string(txSetting.rows[0][0]) != "tx_probe" {
			t.Fatalf("in-tx current_setting = (%q, err=%v), want tx_probe", txSetting.rows, txSetting.err)
		}
		if r := cli.simpleQuery(`COMMIT`); r.err != nil || r.state != 'I' {
			t.Fatalf("COMMIT #4 = (state=%q, err=%v)", r.state, r.err)
		}
		if r := cli.simpleQuery(`CREATE VIEW v_pg_compat AS SELECT c.relname, pg_table_is_visible(c.oid) AS vis, format_type(23, -1) AS tname, current_setting('application_name') AS app FROM pg_catalog.pg_class c`); r.err != nil {
			t.Fatalf("CREATE VIEW v_pg_compat: %v", r.err)
		}
		vRes := cli.simpleQuery(`SELECT relname, vis, tname, app FROM v_pg_compat WHERE relname = 'orm_tx_users'`)
		if vRes.err != nil || len(vRes.rows) != 1 || string(vRes.rows[0][1]) != "t" || string(vRes.rows[0][2]) != "integer" || string(vRes.rows[0][3]) != "tx_probe" {
			t.Fatalf("SELECT from v_pg_compat = (%q, err=%v), want [orm_tx_users t integer tx_probe]", vRes.rows, vRes.err)
		}
		retRes := cli.simpleQuery(`UPDATE orm_tx_users SET balance = 101.0 WHERE id = 12 RETURNING current_setting('application_name')`)
		if retRes.err != nil || len(retRes.rows) != 1 || string(retRes.rows[0][0]) != "tx_probe" {
			t.Fatalf("schemaless UPDATE RETURNING current_setting = (%q, err=%v), want tx_probe", retRes.rows, retRes.err)
		}
	})
}
