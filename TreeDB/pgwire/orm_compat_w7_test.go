package pgwire

import (
	"encoding/binary"
	"strings"
	"testing"
)

func w7ORMExecOK(t *testing.T, c *pgClient, sql string, wantState byte) queryResult {
	t.Helper()
	res := c.simpleQuery(sql)
	if res.err != nil {
		t.Fatalf("query %q failed: %+v", sql, res.err)
	}
	if wantState != 0 && res.state != wantState {
		t.Fatalf("query %q ReadyForQuery=%q, want %q", sql, res.state, wantState)
	}
	return res
}

func w7ORMExecErrCode(t *testing.T, c *pgClient, sql, wantCode string, wantState byte) {
	t.Helper()
	res := c.simpleQuery(sql)
	if res.err == nil {
		t.Fatalf("query %q succeeded (rows=%q), want SQLSTATE %s", sql, res.rows, wantCode)
	}
	if res.err.Code != wantCode {
		t.Fatalf("query %q SQLSTATE=%q (%s), want %q", sql, res.err.Code, res.err.Message, wantCode)
	}
	if wantState != 0 && res.state != wantState {
		t.Fatalf("query %q ReadyForQuery=%q, want %q", sql, res.state, wantState)
	}
}

func w7ORMScalarEq(t *testing.T, c *pgClient, sql, want string) {
	t.Helper()
	res := w7ORMExecOK(t, c, sql, 0)
	if len(res.rows) != 1 || len(res.rows[0]) != 1 {
		t.Fatalf("query %q returned %d rows, want 1x1 scalar %q", sql, len(res.rows), want)
	}
	got := "<NULL>"
	if res.rows[0][0] != nil {
		got = string(res.rows[0][0])
	}
	if got != want {
		t.Fatalf("query %q = %q, want %q", sql, got, want)
	}
}

func w7ORMRowsEq(t *testing.T, label string, got [][][]byte, want [][]string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: row count = %d (%q), want %d (%q)", label, len(got), got, len(want), want)
	}
	for i := range want {
		if len(got[i]) != len(want[i]) {
			t.Fatalf("%s: row[%d] col count = %d (%q), want %d (%q)", label, i, len(got[i]), got[i], len(want[i]), want[i])
		}
		for j := range want[i] {
			cell := "<NULL>"
			if got[i][j] != nil {
				cell = string(got[i][j])
			}
			if cell != want[i][j] {
				t.Fatalf("%s: row[%d][%d] = %q, want %q", label, i, j, cell, want[i][j])
			}
		}
	}
}

func w7ORMExtExec(
	t *testing.T,
	c *pgClient,
	stmtName, sql string,
	paramOIDs []uint32,
	paramFormats []int16,
	params [][]byte,
	resultFormats []int16,
) extSyncResult {
	t.Helper()
	c.writeParse(stmtName, sql, paramOIDs)
	c.writeDescribe('S', stmtName)
	c.writeBind("", stmtName, paramFormats, params, resultFormats)
	c.writeExecute("", 0)
	c.writeSync()
	return c.readUntilReady(t)
}

func w7ORMExtClose(t *testing.T, c *pgClient, stmtName string) {
	t.Helper()
	c.writeClose('S', stmtName)
	c.writeSync()
	if r := c.readUntilReady(t); r.err != nil {
		t.Fatalf("close statement %q: %+v", stmtName, r.err)
	}
}

// TestPGWire_ORMCompatSuiteW7 exercises end-to-end pgwire compatibility across
// real-world ORM and driver workflows: SQLAlchemy/Alembic, Drizzle, GORM,
// Prisma, and pgx/v5, including Wave 6 features (arrays + array OIDs, enums,
// JSONB + SQL/JSON, table partitioning, Full-Text Search, SQL functions,
// transactions, and pg_catalog/information_schema introspection).
func TestPGWire_ORMCompatSuiteW7(t *testing.T) {
	env := startNativeTestServer(t, Config{DefaultEngine: "row"})

	c1 := dialPG(t, "tcp", env.addr, false)
	defer c1.close()
	c2 := dialPG(t, "tcp", env.addr, false)
	defer c2.close()

	// 1. SQLAlchemy 2.x + Alembic: handshake, enums, array columns & OIDs,
	//    transactional DDL, SAVEPOINT recovery, and information_schema introspection.
	t.Run("sqlalchemy_alembic_enums_arrays_and_migrations", func(t *testing.T) {
		rVer := w7ORMExecOK(t, c1, `SELECT pg_catalog.version()`, 'I')
		if len(rVer.rows) != 1 || !strings.Contains(string(rVer.rows[0][0]), "PostgreSQL") {
			t.Fatalf("version() = %q, want PostgreSQL banner", rVer.rows)
		}

		rSchemas := w7ORMExecOK(t, c1, `SELECT schema_name FROM information_schema.schemata WHERE schema_name = 'public'`, 'I')
		w7ORMRowsEq(t, "information_schema.schemata public", rSchemas.rows, [][]string{{"public"}})

		rEnum := w7ORMExecOK(t, c1, `CREATE TYPE ticket_priority AS ENUM ('low', 'medium', 'high', 'critical')`, 'I')
		if rEnum.tag != "CREATE TYPE" {
			t.Fatalf("CREATE TYPE tag = %q, want CREATE TYPE", rEnum.tag)
		}

		// Transactional Alembic migration creating enum + array columns + ALTER TABLE ADD COLUMN.
		w7ORMExecOK(t, c1, `BEGIN`, 'T')
		w7ORMExecOK(t, c1, `CREATE TABLE alembic_version_w7 (version_num TEXT NOT NULL PRIMARY KEY)`, 'T')
		w7ORMExecOK(t, c1, `
			CREATE TABLE sa_tickets (
				id BIGINT NOT NULL PRIMARY KEY,
				title TEXT NOT NULL,
				priority ticket_priority NOT NULL,
				tags TEXT[],
				scores INT[]
			)
		`, 'T')
		w7ORMExecOK(t, c1, `ALTER TABLE sa_tickets ADD COLUMN labels TEXT[]`, 'T')
		w7ORMExecOK(t, c1, `INSERT INTO alembic_version_w7 (version_num) VALUES ('w7_001_tickets')`, 'T')
		w7ORMExecOK(t, c1, `COMMIT`, 'I')

		// Verify valid enum + array insert and SAVEPOINT rollback on invalid enum (22P02).
		w7ORMExecOK(t, c1, `BEGIN`, 'T')
		w7ORMExecOK(t, c1, `
			INSERT INTO sa_tickets (id, title, priority, tags, scores, labels)
			VALUES (1, 'wire-array', 'high', '{"orm","pgwire"}', '{10,20,30}', ARRAY['backend','w7'])
		`, 'T')
		w7ORMExecOK(t, c1, `SAVEPOINT sp_enum_check`, 'T')
		w7ORMExecErrCode(t, c1, `
			INSERT INTO sa_tickets (id, title, priority, tags, scores, labels)
			VALUES (2, 'bad-enum', 'urgent', '{}', '{}', '{}')
		`, SQLStateInvalidTextRepr, 'E')
		w7ORMExecOK(t, c1, `ROLLBACK TO SAVEPOINT sp_enum_check`, 'T')
		w7ORMExecOK(t, c1, `RELEASE SAVEPOINT sp_enum_check`, 'T')
		w7ORMExecOK(t, c1, `
			INSERT INTO sa_tickets (id, title, priority, tags, scores, labels)
			VALUES (2, 'enum-recovered', 'low', '{"alembic"}', '{5}', '{"v1"}')
		`, 'T')
		w7ORMExecOK(t, c1, `COMMIT`, 'I')

		// Verify wire RowDescription OIDs for array columns (TEXT[] -> 1009, INT[] -> 1007).
		rArr := w7ORMExecOK(t, c1, `SELECT priority, tags, scores, labels FROM sa_tickets WHERE id = 1`, 'I')
		if len(rArr.cols) != 4 {
			t.Fatalf("sa_tickets cols = %d, want 4", len(rArr.cols))
		}
		if rArr.cols[1].OID != OIDTextArray || rArr.cols[2].OID != OIDInt4Array || rArr.cols[3].OID != OIDTextArray {
			t.Fatalf("array OIDs = (%d, %d, %d), want (%d, %d, %d)",
				rArr.cols[1].OID, rArr.cols[2].OID, rArr.cols[3].OID,
				OIDTextArray, OIDInt4Array, OIDTextArray)
		}
		w7ORMRowsEq(t, "sa_tickets row 1", rArr.rows, [][]string{
			{"high", "{orm,pgwire}", "{10,20,30}", "{backend,w7}"},
		})

		// Alembic/SQLAlchemy information_schema.tables & information_schema.columns introspection.
		rTbl := w7ORMExecOK(t, c1, `
			SELECT table_name, table_type
			FROM information_schema.tables
			WHERE table_schema = 'public' AND table_name = 'sa_tickets'
		`, 'I')
		w7ORMRowsEq(t, "information_schema.tables sa_tickets", rTbl.rows, [][]string{{"sa_tickets", "BASE TABLE"}})

		rCols := w7ORMExecOK(t, c1, `
			SELECT column_name
			FROM information_schema.columns
			WHERE table_schema = 'public' AND table_name = 'sa_tickets'
			ORDER BY ordinal_position
		`, 'I')
		w7ORMRowsEq(t, "information_schema.columns sa_tickets", rCols.rows, [][]string{
			{"id"}, {"title"}, {"priority"}, {"tags"}, {"scores"}, {"labels"},
		})
	})

	// 2. Drizzle ORM: JSONB + SQL/JSON (JSON_EXISTS, JSON_VALUE, JSON_QUERY),
	//    ON CONFLICT DO UPDATE RETURNING, and extended-protocol parameterized queries.
	t.Run("drizzle_jsonb_sqljson_and_returning", func(t *testing.T) {
		w7ORMExecOK(t, c1, `
			CREATE TABLE drizzle_docs (
				id BIGINT NOT NULL PRIMARY KEY,
				slug TEXT NOT NULL,
				meta JSONB NOT NULL,
				flags BOOL[]
			)
		`, 'I')
		w7ORMExecOK(t, c1, `CREATE UNIQUE INDEX idx_drizzle_docs_slug ON drizzle_docs (slug)`, 'I')

		rIns := w7ORMExecOK(t, c1, `
			INSERT INTO drizzle_docs (id, slug, meta, flags)
			VALUES
				(1, 'pg17-guide', '{"author":{"name":"alice","verified":true},"metrics":{"views":120},"tags":["pg","sql"]}', '{t,f}'),
				(2, 'orm-notes', '{"author":{"name":"bob","verified":false},"metrics":{"views":45},"tags":["drizzle"]}', '{f,f}')
			RETURNING id, slug
		`, 'I')
		w7ORMRowsEq(t, "drizzle multi-row INSERT RETURNING", rIns.rows, [][]string{
			{"1", "pg17-guide"},
			{"2", "orm-notes"},
		})

		// Drizzle upsert: INSERT ... ON CONFLICT (slug) DO UPDATE ... RETURNING.
		rUp := w7ORMExecOK(t, c1, `
			INSERT INTO drizzle_docs (id, slug, meta, flags)
			VALUES (99, 'pg17-guide', '{"author":{"name":"alice","verified":true},"metrics":{"views":250},"tags":["pg","sql","json"]}', '{t,t}')
			ON CONFLICT (slug) DO UPDATE
			SET meta = EXCLUDED.meta, flags = EXCLUDED.flags
			RETURNING id, slug
		`, 'I')
		w7ORMRowsEq(t, "drizzle ON CONFLICT RETURNING", rUp.rows, [][]string{{"1", "pg17-guide"}})

		// SQL/JSON query functions over stored JSONB column.
		rJSON := w7ORMExecOK(t, c1, `
			SELECT
				id,
				JSON_EXISTS(meta, '$.author.verified ? (@ == true)'),
				JSON_VALUE(meta, '$.author.name'),
				JSON_VALUE(meta, '$.metrics.views' RETURNING int),
				JSON_QUERY(meta, '$.tags')
			FROM drizzle_docs
			ORDER BY id
		`, 'I')
		w7ORMRowsEq(t, "drizzle SQL/JSON query functions", rJSON.rows, [][]string{
			{"1", "t", "alice", "250", `["pg","sql","json"]`},
			{"2", "f", "bob", "45", `["drizzle"]`},
		})

		// Extended protocol parameterized lookup (node-postgres / Drizzle pattern).
		ext := w7ORMExtExec(
			t, c1, "drizzle_get_by_slug",
			`SELECT id, JSON_VALUE(meta, '$.author.name'), flags FROM drizzle_docs WHERE slug = $1`,
			[]uint32{OIDText},
			[]int16{FormatText},
			[][]byte{[]byte("pg17-guide")},
			[]int16{FormatText, FormatText, FormatText},
		)
		if ext.err != nil {
			t.Fatalf("drizzle_get_by_slug error: %+v", ext.err)
		}
		if len(ext.cols) != 3 || ext.cols[2].OID != OIDBoolArray {
			t.Fatalf("drizzle_get_by_slug cols = %+v, want flags OIDBoolArray (%d)", ext.cols, OIDBoolArray)
		}
		w7ORMRowsEq(t, "drizzle extended lookup", ext.rows, [][]string{{"1", "alice", "{true,true}"}})
		w7ORMExtClose(t, c1, "drizzle_get_by_slug")
	})

	// 3. GORM: declarative RANGE partitioning, routed INSERT/SELECT/UPDATE/DELETE,
	//    and ATTACH/DETACH PARTITION lifecycle with bound enforcement (23514).
	t.Run("gorm_partitioning_routing_and_attach_detach", func(t *testing.T) {
		w7ORMExecOK(t, c1, `CREATE TABLE gorm_events (id BIGINT PRIMARY KEY, tenant TEXT NOT NULL, payload TEXT) PARTITION BY RANGE (id)`, 'I')
		w7ORMExecOK(t, c1, `CREATE TABLE gorm_events_p1 PARTITION OF gorm_events FOR VALUES FROM (0) TO (1000)`, 'I')
		w7ORMExecOK(t, c1, `CREATE TABLE gorm_events_p2 PARTITION OF gorm_events FOR VALUES FROM (1000) TO (2000)`, 'I')

		// Transactional batch insert routed across partitions.
		w7ORMExecOK(t, c1, `BEGIN`, 'T')
		w7ORMExecOK(t, c1, `
			INSERT INTO gorm_events (id, tenant, payload)
			VALUES (10, 'acme', 'login'), (500, 'acme', 'click'), (1200, 'globex', 'purchase')
		`, 'T')
		w7ORMExecOK(t, c1, `COMMIT`, 'I')

		w7ORMScalarEq(t, c1, `SELECT COUNT(*) FROM gorm_events_p1`, "2")
		w7ORMScalarEq(t, c1, `SELECT COUNT(*) FROM gorm_events_p2`, "1")

		// UPDATE and DELETE through partitioned parent.
		w7ORMExecOK(t, c1, `UPDATE gorm_events SET payload = 'checkout' WHERE id = 1200`, 'I')
		w7ORMExecOK(t, c1, `DELETE FROM gorm_events WHERE id = 500`, 'I')
		rParent := w7ORMExecOK(t, c1, `SELECT id, tenant, payload FROM gorm_events ORDER BY id`, 'I')
		w7ORMRowsEq(t, "gorm_events after update/delete", rParent.rows, [][]string{
			{"10", "acme", "login"},
			{"1200", "globex", "checkout"},
		})

		// Standalone shard -> out-of-range ATTACH fails (23514) -> valid ATTACH -> visible -> DETACH CONCURRENTLY.
		w7ORMExecOK(t, c1, `CREATE TABLE gorm_events_p3 (id BIGINT PRIMARY KEY, tenant TEXT NOT NULL, payload TEXT)`, 'I')
		w7ORMExecOK(t, c1, `INSERT INTO gorm_events_p3 (id, tenant, payload) VALUES (2500, 'initech', 'archive')`, 'I')

		w7ORMExecErrCode(t, c1, `ALTER TABLE gorm_events ATTACH PARTITION gorm_events_p3 FOR VALUES FROM (3000) TO (4000)`, SQLStateCheckViolation, 'I')
		rAttach := w7ORMExecOK(t, c1, `ALTER TABLE gorm_events ATTACH PARTITION gorm_events_p3 FOR VALUES FROM (2000) TO (3000)`, 'I')
		if rAttach.tag != "ALTER TABLE" {
			t.Fatalf("ATTACH PARTITION tag = %q, want ALTER TABLE", rAttach.tag)
		}
		w7ORMScalarEq(t, c1, `SELECT COUNT(*) FROM gorm_events`, "3")

		rDetach := w7ORMExecOK(t, c1, `ALTER TABLE gorm_events DETACH PARTITION gorm_events_p3 CONCURRENTLY`, 'I')
		if rDetach.tag != "ALTER TABLE" {
			t.Fatalf("DETACH PARTITION tag = %q, want ALTER TABLE", rDetach.tag)
		}
		w7ORMScalarEq(t, c1, `SELECT COUNT(*) FROM gorm_events`, "2")
	})

	// 4. Prisma: Full-Text Search (tsvector/tsquery, @@, plainto/phraseto/websearch),
	//    LANGUAGE SQL user-defined functions, and pg_catalog introspection.
	t.Run("prisma_fts_sql_functions_and_catalog_introspection", func(t *testing.T) {
		w7ORMExecOK(t, c1, `
			CREATE TABLE prisma_articles (
				id BIGINT NOT NULL PRIMARY KEY,
				title TEXT NOT NULL,
				content TEXT NOT NULL
			)
		`, 'I')
		w7ORMExecOK(t, c1, `
			INSERT INTO prisma_articles (id, title, content) VALUES
				(1, 'PostgreSQL Search', 'Full text search with a fat cat on a mat'),
				(2, 'Drizzle Tips', 'Typed SQL builders and JSONB queries'),
				(3, 'GORM Notes', 'Fat cat and dog partitioning guide')
		`, 'I')

		// FTS @@ with to_tsvector / to_tsquery / plainto_tsquery / phraseto_tsquery / websearch_to_tsquery.
		rFTS1 := w7ORMExecOK(t, c1, `
			SELECT id FROM prisma_articles
			WHERE to_tsvector('english', title || ' ' || content) @@ to_tsquery('english', 'postgresql & search')
			ORDER BY id
		`, 'I')
		w7ORMRowsEq(t, "prisma FTS to_tsquery", rFTS1.rows, [][]string{{"1"}})

		rFTS2 := w7ORMExecOK(t, c1, `
			SELECT id FROM prisma_articles
			WHERE to_tsvector('english', content) @@ plainto_tsquery('english', 'full text')
			ORDER BY id
		`, 'I')
		w7ORMRowsEq(t, "prisma FTS plainto_tsquery", rFTS2.rows, [][]string{{"1"}})

		rFTS3 := w7ORMExecOK(t, c1, `
			SELECT id FROM prisma_articles
			WHERE to_tsvector('english', content) @@ websearch_to_tsquery('english', '"fat cat" -dog')
			ORDER BY id
		`, 'I')
		w7ORMRowsEq(t, "prisma FTS websearch_to_tsquery", rFTS3.rows, [][]string{{"1"}})

		// SQL function DDL (CREATE, CREATE OR REPLACE, call in SELECT, DROP).
		w7ORMExecOK(t, c1, `
			CREATE FUNCTION w7_article_score(base_score int, boost int) RETURNS int
			AS $$ SELECT $1 + $2 * 10 $$ LANGUAGE SQL IMMUTABLE
		`, 'I')
		w7ORMScalarEq(t, c1, `SELECT w7_article_score(5, 2)`, "25")

		w7ORMExecOK(t, c1, `
			CREATE OR REPLACE FUNCTION w7_article_score(base_score int, boost int) RETURNS int
			AS $$ SELECT $1 + $2 * 20 $$ LANGUAGE SQL IMMUTABLE
		`, 'I')
		rScore := w7ORMExecOK(t, c1, `SELECT id, w7_article_score(id, 2) FROM prisma_articles WHERE id <= 2 ORDER BY id`, 'I')
		w7ORMRowsEq(t, "prisma SQL function over table", rScore.rows, [][]string{
			{"1", "41"},
			{"2", "42"},
		})
		w7ORMExecOK(t, c1, `DROP FUNCTION w7_article_score(int, int)`, 'I')
		w7ORMExecOK(t, c1, `DROP FUNCTION IF EXISTS w7_article_score(int, int)`, 'I')

		// Prisma-style pg_catalog introspection across pg_class, pg_namespace, pg_attribute, pg_type.
		rCat := w7ORMExecOK(t, c1, `
			SELECT a.attname, format_type(a.atttypid, -1), a.attnotnull
			FROM pg_catalog.pg_attribute a
			JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
			JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
			WHERE n.nspname = 'public'
			  AND c.relname = 'prisma_articles'
			  AND a.attnum > 0
			  AND a.attisdropped = false
			ORDER BY a.attnum
		`, 'I')
		w7ORMRowsEq(t, "prisma pg_attribute introspection", rCat.rows, [][]string{
			{"id", "bigint", "t"},
			{"title", "text", "t"},
			{"content", "text", "t"},
		})
	})

	// 5. pgx/v5: extended protocol statement reuse, binary scalar decoding,
	//    pg_type array/jsonb discovery, session GUC propagation, and cross-conn tx isolation.
	t.Run("pgx_v5_extended_protocol_binary_types_and_tx_isolation", func(t *testing.T) {
		// pg_type discovery for Wave 6 types (_int4, _text, jsonb) via binary OID + text typname.
		extType := w7ORMExtExec(
			t, c1, "pgx_w7_type_probe",
			`SELECT oid, typname, typcategory FROM pg_catalog.pg_type WHERE typname = $1`,
			[]uint32{OIDText},
			[]int16{FormatText},
			[][]byte{[]byte("jsonb")},
			[]int16{FormatBinary, FormatText, FormatText},
		)
		if extType.err != nil || len(extType.rows) != 1 || len(extType.rows[0][0]) != 8 {
			t.Fatalf("pgx_w7_type_probe jsonb = (%+v, err=%v)", extType.rows, extType.err)
		}
		if gotOID := int64(binary.BigEndian.Uint64(extType.rows[0][0])); gotOID != int64(OIDJSONB) || string(extType.rows[0][1]) != "jsonb" {
			t.Fatalf("pgx_w7_type_probe jsonb = (%d, %q), want (%d, jsonb)", gotOID, extType.rows[0][1], OIDJSONB)
		}

		// Reuse prepared statement for _int4 array type.
		c1.writeBind("", "pgx_w7_type_probe", []int16{FormatText}, [][]byte{[]byte("_int4")}, []int16{FormatBinary, FormatText, FormatText})
		c1.writeExecute("", 0)
		c1.writeSync()
		extArrType := c1.readUntilReady(t)
		if extArrType.err != nil || len(extArrType.rows) != 1 || len(extArrType.rows[0][0]) != 8 {
			t.Fatalf("pgx_w7_type_probe _int4 = (%+v, err=%v)", extArrType.rows, extArrType.err)
		}
		if gotOID := int64(binary.BigEndian.Uint64(extArrType.rows[0][0])); gotOID != int64(OIDInt4Array) || string(extArrType.rows[0][2]) != "A" {
			t.Fatalf("pgx_w7_type_probe _int4 = (%d, %q), want (%d, A)", gotOID, extArrType.rows[0][2], OIDInt4Array)
		}
		w7ORMExtClose(t, c1, "pgx_w7_type_probe")

		// Session GUC via SET + current_setting inside and outside a transaction.
		w7ORMExecOK(t, c1, `SET application_name = 'pgx-w7-app'`, 'I')
		w7ORMScalarEq(t, c1, `SELECT current_setting('application_name')`, "pgx-w7-app")

		// Cross-connection transaction visibility (uncommitted hidden on c2, committed visible on c2).
		w7ORMExecOK(t, c1, `CREATE TABLE pgx_items (id BIGINT NOT NULL PRIMARY KEY, label TEXT NOT NULL, active BOOLEAN NOT NULL)`, 'I')

		w7ORMExecOK(t, c1, `BEGIN`, 'T')
		w7ORMScalarEq(t, c1, `SELECT current_setting('application_name')`, "pgx-w7-app")

		ins := w7ORMExtExec(
			t, c1, "pgx_w7_ins",
			`INSERT INTO pgx_items (id, label, active) VALUES ($1, $2, $3)`,
			[]uint32{OIDInt8, OIDText, OIDBool},
			[]int16{FormatText, FormatText, FormatText},
			[][]byte{[]byte("1"), []byte("alpha"), []byte("true")},
			nil,
		)
		if ins.err != nil {
			t.Fatalf("pgx_w7_ins error: %+v", ins.err)
		}
		// c2 must not see uncommitted row from c1.
		w7ORMScalarEq(t, c2, `SELECT COUNT(*) FROM pgx_items`, "0")
		w7ORMExecOK(t, c1, `COMMIT`, 'I')
		w7ORMExtClose(t, c1, "pgx_w7_ins")

		// After COMMIT, c2 reads row 1 using binary int8 + text label + binary bool.
		sel := w7ORMExtExec(
			t, c2, "pgx_w7_sel",
			`SELECT id, label, active FROM pgx_items WHERE id = $1`,
			[]uint32{OIDInt8},
			[]int16{FormatText},
			[][]byte{[]byte("1")},
			[]int16{FormatBinary, FormatText, FormatBinary},
		)
		if sel.err != nil || len(sel.rows) != 1 || len(sel.rows[0]) != 3 {
			t.Fatalf("pgx_w7_sel = (%+v, err=%v)", sel.rows, sel.err)
		}
		if len(sel.rows[0][0]) != 8 || int64(binary.BigEndian.Uint64(sel.rows[0][0])) != 1 {
			t.Fatalf("pgx_w7_sel binary id = %x, want 1", sel.rows[0][0])
		}
		if string(sel.rows[0][1]) != "alpha" {
			t.Fatalf("pgx_w7_sel label = %q, want alpha", sel.rows[0][1])
		}
		if len(sel.rows[0][2]) != 1 || sel.rows[0][2][0] != 1 {
			t.Fatalf("pgx_w7_sel binary active = %x, want 0x01", sel.rows[0][2])
		}
		w7ORMExtClose(t, c2, "pgx_w7_sel")

		// ROLLBACK discards uncommitted writes cleanly.
		w7ORMExecOK(t, c1, `BEGIN`, 'T')
		w7ORMExecOK(t, c1, `INSERT INTO pgx_items (id, label, active) VALUES (2, 'rolled-back', false)`, 'T')
		w7ORMExecOK(t, c1, `ROLLBACK`, 'I')
		w7ORMScalarEq(t, c2, `SELECT COUNT(*) FROM pgx_items`, "1")
	})
}
