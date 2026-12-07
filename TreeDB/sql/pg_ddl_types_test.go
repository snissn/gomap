package sql_test

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"encoding/json"
	"strings"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func openPGDDLTestDB(t *testing.T, opts ...tdbsql.Option) (*stdsql.DB, *collections.CollectionManager, func()) {
	t.Helper()
	dir := t.TempDir()
	mgr, closeMgr := openNonWALBackendTestManager(t, dir)
	db := tdbsql.OpenDB(mgr, opts...)
	return db, mgr, func() {
		_ = db.Close()
		closeMgr()
	}
}

func TestPGDDLColumnTypesCreateAndAlter(t *testing.T) {
	db, _, cleanup := openPGDDLTestDB(t)
	defer cleanup()

	ctx := context.Background()
	_, err := db.ExecContext(ctx, `
		CREATE TABLE pg_types_tbl (
			id SERIAL PRIMARY KEY,
			sm SMALLSERIAL,
			bg BIGSERIAL,
			price NUMERIC(10, 2),
			qty NUMERIC(5),
			ratio DECIMAL(8, 3),
			raw_num NUMERIC,
			d DATE,
			ts TIMESTAMP,
			ts_p TIMESTAMP(6),
			ts_wtz TIMESTAMP WITH TIME ZONE,
			ts_p_wtz TIMESTAMP(3) WITH TIME ZONE,
			ts_wotz TIMESTAMP WITHOUT TIME ZONE,
			tstz TIMESTAMPTZ,
			tstz_p TIMESTAMPTZ(6),
			nm NAME,
			o OID,
			bin BYTEA
		)
	`)
	if err != nil {
		t.Fatalf("CREATE TABLE pg_types_tbl: %v", err)
	}

	_, err = db.ExecContext(ctx, `
		INSERT INTO pg_types_tbl (price, qty, ratio, raw_num, d, ts, ts_p, ts_wtz, ts_p_wtz, ts_wotz, tstz, tstz_p, nm, o, bin)
		VALUES (19.95, 42, 0.125, 3.5, '2026-12-07', '2026-12-07 01:02:03', '2026-12-07 01:02:03.123456',
		        '2026-12-07 01:02:03+00', '2026-12-07 01:02:03.123+00', '2026-12-07 01:02:03',
		        '2026-12-07T01:02:03Z', '2026-12-07T01:02:03.654321Z', 'pg_catalog', 16384, '\xdeadbeef')
	`)
	if err != nil {
		t.Fatalf("INSERT pg_types_tbl: %v", err)
	}

	var (
		id, sm, bg, o                     int64
		price, qty, ratio, rawNum         float64
		d, ts, tsP, tsWTZ, tsPWTZ, tsWOTZ string
		tstz, tstzP, nm                   string
		bin                               []byte
	)
	err = db.QueryRowContext(ctx, `
		SELECT id, sm, bg, price, qty, ratio, raw_num, d, ts, ts_p, ts_wtz, ts_p_wtz, ts_wotz, tstz, tstz_p, nm, o, bin
		FROM pg_types_tbl
	`).Scan(&id, &sm, &bg, &price, &qty, &ratio, &rawNum, &d, &ts, &tsP, &tsWTZ, &tsPWTZ, &tsWOTZ, &tstz, &tstzP, &nm, &o, &bin)
	if err != nil {
		t.Fatalf("SELECT pg_types_tbl: %v", err)
	}
	if id != 1 || sm != 1 || bg != 1 {
		t.Fatalf("serial columns = (%d, %d, %d), want (1, 1, 1)", id, sm, bg)
	}
	if price != 19.95 || qty != 42 || ratio != 0.125 || rawNum != 3.5 {
		t.Fatalf("numeric columns = (%v, %v, %v, %v)", price, qty, ratio, rawNum)
	}
	if d != "2026-12-07" || nm != "pg_catalog" || o != 16384 {
		t.Fatalf("date/name/oid = (%q, %q, %d)", d, nm, o)
	}
	if !bytes.Equal(bin, []byte{0xde, 0xad, 0xbe, 0xef}) {
		t.Fatalf("bytea = %x, want deadbeef", bin)
	}

	// ALTER TABLE ADD COLUMN with PG column types including SERIAL backfill.
	for _, ddl := range []string{
		"ALTER TABLE pg_types_tbl ADD COLUMN extra_num NUMERIC(12, 4)",
		"ALTER TABLE pg_types_tbl ADD COLUMN extra_date DATE",
		"ALTER TABLE pg_types_tbl ADD COLUMN extra_tz TIMESTAMP WITH TIME ZONE",
		"ALTER TABLE pg_types_tbl ADD COLUMN extra_name NAME",
		"ALTER TABLE pg_types_tbl ADD COLUMN extra_oid OID",
		"ALTER TABLE pg_types_tbl ADD COLUMN extra_bin BYTEA",
		"ALTER TABLE pg_types_tbl ADD COLUMN extra_seq SERIAL",
	} {
		if _, err := db.ExecContext(ctx, ddl); err != nil {
			t.Fatalf("%s: %v", ddl, err)
		}
	}
	var extraSeq int64
	if err := db.QueryRowContext(ctx, "SELECT extra_seq FROM pg_types_tbl WHERE id = 1").Scan(&extraSeq); err != nil {
		t.Fatalf("SELECT extra_seq: %v", err)
	}
	if extraSeq != 1 {
		t.Fatalf("backfilled extra_seq = %d, want 1", extraSeq)
	}
}

func TestPGSerialAutoIncrementExplicitAndReopen(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	// Session 1: create, insert omitted, explicit, DEFAULT, multi-row.
	{
		d, err := backenddb.Open(backenddb.Options{Dir: dir, Durability: backenddb.DurabilityDurable})
		if err != nil {
			t.Fatalf("open backend 1: %v", err)
		}
		mgr := collections.NewCollectionManager(d)
		db := tdbsql.OpenDB(mgr)

		if _, err := db.ExecContext(ctx, "CREATE TABLE items (id SERIAL PRIMARY KEY, label TEXT NOT NULL)"); err != nil {
			t.Fatalf("CREATE TABLE items: %v", err)
		}
		if _, err := db.ExecContext(ctx, "INSERT INTO items (label) VALUES ('a'), ('b')"); err != nil {
			t.Fatalf("INSERT omitted: %v", err)
		}
		// Explicit value higher than sequence must be preserved and advance sequence.
		if _, err := db.ExecContext(ctx, "INSERT INTO items (id, label) VALUES (10, 'explicit')"); err != nil {
			t.Fatalf("INSERT explicit: %v", err)
		}
		// Next omitted insert must advance to 11.
		if _, err := db.ExecContext(ctx, "INSERT INTO items (label) VALUES ('after_explicit')"); err != nil {
			t.Fatalf("INSERT after explicit: %v", err)
		}
		// Positional DEFAULT must advance to 12.
		if _, err := db.ExecContext(ctx, "INSERT INTO items VALUES (DEFAULT, 'via_default')"); err != nil {
			t.Fatalf("INSERT DEFAULT: %v", err)
		}
		// Explicit NULL must fail closed.
		if _, err := db.ExecContext(ctx, "INSERT INTO items (id, label) VALUES (NULL, 'bad')"); err == nil {
			t.Fatalf("expected NOT NULL failure for explicit NULL in SERIAL column")
		}

		_ = db.Close()
		_ = mgr.Close()
		_ = d.Close()
	}

	// Session 2: reopen and verify sequence continues at 13.
	{
		d, err := backenddb.Open(backenddb.Options{Dir: dir, Durability: backenddb.DurabilityDurable})
		if err != nil {
			t.Fatalf("open backend 2: %v", err)
		}
		mgr := collections.NewCollectionManager(d)
		db := tdbsql.OpenDB(mgr)
		defer func() {
			_ = db.Close()
			_ = mgr.Close()
			_ = d.Close()
		}()

		if _, err := db.ExecContext(ctx, "INSERT INTO items (label) VALUES ('after_reopen')"); err != nil {
			t.Fatalf("INSERT after reopen: %v", err)
		}

		rows, err := db.QueryContext(ctx, "SELECT id, label FROM items ORDER BY id ASC")
		if err != nil {
			t.Fatalf("SELECT items: %v", err)
		}
		defer rows.Close()

		type rec struct {
			id    int64
			label string
		}
		var got []rec
		for rows.Next() {
			var r rec
			if err := rows.Scan(&r.id, &r.label); err != nil {
				t.Fatalf("Scan: %v", err)
			}
			got = append(got, r)
		}
		want := []rec{
			{1, "a"},
			{2, "b"},
			{10, "explicit"},
			{11, "after_explicit"},
			{12, "via_default"},
			{13, "after_reopen"},
		}
		if len(got) != len(want) {
			t.Fatalf("got %v, want %v", got, want)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("row[%d] = %v, want %v", i, got[i], want[i])
			}
		}

		// TRUNCATE resets sequence back to 1.
		if _, err := db.ExecContext(ctx, "TRUNCATE TABLE items"); err != nil {
			t.Fatalf("TRUNCATE: %v", err)
		}
		var nextID int64
		if err := db.QueryRowContext(ctx, "INSERT INTO items (label) VALUES ('fresh') RETURNING id").Scan(&nextID); err != nil {
			t.Fatalf("INSERT after TRUNCATE: %v", err)
		}
		if nextID != 1 {
			t.Fatalf("id after TRUNCATE = %d, want 1", nextID)
		}
	}
}

func TestPGSerialFailClosedConstraints(t *testing.T) {
	db, _, cleanup := openPGDDLTestDB(t)
	defer cleanup()
	ctx := context.Background()

	badDDLs := []string{
		"CREATE TABLE bad_doc (id SERIAL, name TEXT) ENGINE = document",
		"CREATE TABLE bad_col (id SERIAL, name TEXT) ENGINE = column",
		"CREATE TABLE bad_hyb (id SERIAL, name TEXT) ENGINE = hybrid WITH (document_format = 'json')",
		"CREATE TABLE bad_null (id SERIAL NULL, name TEXT)",
		"CREATE TABLE bad_num (x NUMERIC(0, 2))",
		"CREATE TABLE bad_num2 (x NUMERIC(10, -1))",
		"CREATE TABLE bad_int_param (x INT(10))",
	}
	for _, ddl := range badDDLs {
		if _, err := db.ExecContext(ctx, ddl); err == nil {
			t.Fatalf("expected error for %q, got nil", ddl)
		}
	}

	// Document table ALTER TABLE ADD COLUMN SERIAL must fail closed.
	if _, err := db.ExecContext(ctx, "CREATE TABLE doc_t (name TEXT) ENGINE = document"); err != nil {
		t.Fatalf("CREATE TABLE doc_t: %v", err)
	}
	if _, err := db.ExecContext(ctx, "ALTER TABLE doc_t ADD COLUMN id SERIAL"); err == nil {
		t.Fatalf("expected error adding SERIAL column to ENGINE = document table")
	} else if !strings.Contains(err.Error(), "ENGINE = document") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestTableShorthand(t *testing.T) {
	db, _, cleanup := openPGDDLTestDB(t)
	defer cleanup()
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, "CREATE TABLE t_short (id SERIAL PRIMARY KEY, name TEXT)"); err != nil {
		t.Fatalf("CREATE TABLE t_short: %v", err)
	}
	if _, err := db.ExecContext(ctx, "INSERT INTO t_short (name) VALUES ('alice'), ('bob')"); err != nil {
		t.Fatalf("INSERT t_short: %v", err)
	}

	checkTableQuery := func(q string) {
		t.Helper()
		rows, err := db.QueryContext(ctx, q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		defer rows.Close()
		var names []string
		for rows.Next() {
			var id, docStr string
			if err := rows.Scan(&id, &docStr); err != nil {
				t.Fatalf("%s scan: %v", q, err)
			}
			var doc map[string]any
			if err := json.Unmarshal([]byte(docStr), &doc); err != nil {
				t.Fatalf("%s unmarshal %q: %v", q, docStr, err)
			}
			names = append(names, doc["name"].(string))
		}
		if len(names) != 2 || names[0] != "alice" || names[1] != "bob" {
			t.Fatalf("%s got %v, want [alice bob]", q, names)
		}
	}

	checkTableQuery("TABLE t_short")
	checkTableQuery("TABLE public.t_short")

	// Schema-qualified TABLE s.t
	if _, err := db.ExecContext(ctx, "CREATE TABLE myschema.items (id INT PRIMARY KEY, v TEXT)"); err != nil {
		t.Fatalf("CREATE TABLE myschema.items: %v", err)
	}
	if _, err := db.ExecContext(ctx, "INSERT INTO myschema.items (id, v) VALUES (1, 'ok')"); err != nil {
		t.Fatalf("INSERT myschema.items: %v", err)
	}
	rows, err := db.QueryContext(ctx, "TABLE myschema.items")
	if err != nil {
		t.Fatalf("TABLE myschema.items: %v", err)
	}
	defer rows.Close()
	count := 0
	for rows.Next() {
		var id, docStr string
		if err := rows.Scan(&id, &docStr); err != nil {
			t.Fatalf("scan myschema.items: %v", err)
		}
		count++
	}
	if count != 1 {
		t.Fatalf("TABLE myschema.items count = %d, want 1", count)
	}

	// CTE + TABLE shorthand
	var copied int64
	if err := db.QueryRowContext(ctx, "WITH c AS (TABLE t_short) SELECT COUNT(*) FROM c").Scan(&copied); err != nil {
		t.Fatalf("WITH c AS (TABLE t_short): %v", err)
	}
	if copied != 2 {
		t.Fatalf("CTE TABLE count = %d, want 2", copied)
	}
}

func TestPGSerialPersistedHighWaterMarkAcrossDeleteAndReopen(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	// Session 1: generate IDs 1 and 2, then delete all rows.
	{
		d, err := backenddb.Open(backenddb.Options{Dir: dir, Durability: backenddb.DurabilityDurable})
		if err != nil {
			t.Fatalf("open backend 1: %v", err)
		}
		mgr := collections.NewCollectionManager(d)
		db := tdbsql.OpenDB(mgr)

		if _, err := db.ExecContext(ctx, "CREATE TABLE seq_del (id SERIAL PRIMARY KEY, name TEXT)"); err != nil {
			t.Fatalf("CREATE TABLE seq_del: %v", err)
		}
		if _, err := db.ExecContext(ctx, "INSERT INTO seq_del (name) VALUES ('a'), ('b')"); err != nil {
			t.Fatalf("INSERT seq_del: %v", err)
		}
		if _, err := db.ExecContext(ctx, "DELETE FROM seq_del"); err != nil {
			t.Fatalf("DELETE seq_del: %v", err)
		}

		// SHOW TABLES must hide internal sequence collection.
		tables, err := tdbsql.ListTables(ctx, mgr)
		if err != nil {
			t.Fatalf("ListTables: %v", err)
		}
		for _, tbl := range tables {
			if tbl.Name == "_treedb_sql_sequences" {
				t.Fatalf("internal sequence collection leaked into ListTables")
			}
		}

		_ = db.Close()
		_ = mgr.Close()
		_ = d.Close()
	}

	// Session 2: reopen and verify next generated SERIAL ID is 3 (not 1).
	{
		d, err := backenddb.Open(backenddb.Options{Dir: dir, Durability: backenddb.DurabilityDurable})
		if err != nil {
			t.Fatalf("open backend 2: %v", err)
		}
		mgr := collections.NewCollectionManager(d)
		db := tdbsql.OpenDB(mgr)

		var nextID int64
		if err := db.QueryRowContext(ctx, "INSERT INTO seq_del (name) VALUES ('after_delete_reopen') RETURNING id").Scan(&nextID); err != nil {
			t.Fatalf("INSERT after delete+reopen: %v", err)
		}
		if nextID != 3 {
			t.Fatalf("next SERIAL id after delete+reopen = %d, want 3", nextID)
		}

		// TRUNCATE resets persisted high-water mark as well.
		if _, err := db.ExecContext(ctx, "TRUNCATE TABLE seq_del"); err != nil {
			t.Fatalf("TRUNCATE seq_del: %v", err)
		}
		_ = db.Close()
		_ = mgr.Close()
		_ = d.Close()
	}

	// Session 3: reopen after TRUNCATE and verify next ID starts at 1.
	{
		d, err := backenddb.Open(backenddb.Options{Dir: dir, Durability: backenddb.DurabilityDurable})
		if err != nil {
			t.Fatalf("open backend 3: %v", err)
		}
		mgr := collections.NewCollectionManager(d)
		db := tdbsql.OpenDB(mgr)
		defer func() {
			_ = db.Close()
			_ = mgr.Close()
			_ = d.Close()
		}()

		var nextID int64
		if err := db.QueryRowContext(ctx, "INSERT INTO seq_del (name) VALUES ('after_truncate_reopen') RETURNING id").Scan(&nextID); err != nil {
			t.Fatalf("INSERT after truncate+reopen: %v", err)
		}
		if nextID != 1 {
			t.Fatalf("next SERIAL id after truncate+reopen = %d, want 1", nextID)
		}
	}
}

func TestPGSerialAddSecondSerialPreservesExistingCounter(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	{
		d, err := backenddb.Open(backenddb.Options{Dir: dir, Durability: backenddb.DurabilityDurable})
		if err != nil {
			t.Fatalf("open backend 1: %v", err)
		}
		mgr := collections.NewCollectionManager(d)
		db := tdbsql.OpenDB(mgr)

		if _, err := db.ExecContext(ctx, "CREATE TABLE multi_seq (id SERIAL PRIMARY KEY, name TEXT)"); err != nil {
			t.Fatalf("CREATE TABLE multi_seq: %v", err)
		}
		if _, err := db.ExecContext(ctx, "INSERT INTO multi_seq (name) VALUES ('r1'), ('r2'), ('r3')"); err != nil {
			t.Fatalf("INSERT multi_seq: %v", err)
		}
		if _, err := db.ExecContext(ctx, "DELETE FROM multi_seq WHERE id >= 2"); err != nil {
			t.Fatalf("DELETE multi_seq: %v", err)
		}
		if _, err := db.ExecContext(ctx, "ALTER TABLE multi_seq ADD COLUMN other SERIAL"); err != nil {
			t.Fatalf("ALTER TABLE ADD COLUMN other SERIAL: %v", err)
		}
		var id, other int64
		if err := db.QueryRowContext(ctx, "INSERT INTO multi_seq (name) VALUES ('r4') RETURNING id, other").Scan(&id, &other); err != nil {
			t.Fatalf("INSERT after ALTER: %v", err)
		}
		if id != 4 || other != 2 {
			t.Fatalf("got (id=%d, other=%d), want (4, 2)", id, other)
		}
		_ = db.Close()
		_ = mgr.Close()
		_ = d.Close()
	}

	// Reopen and verify both counters persisted independently.
	{
		d, err := backenddb.Open(backenddb.Options{Dir: dir, Durability: backenddb.DurabilityDurable})
		if err != nil {
			t.Fatalf("open backend 2: %v", err)
		}
		mgr := collections.NewCollectionManager(d)
		db := tdbsql.OpenDB(mgr)
		defer func() {
			_ = db.Close()
			_ = mgr.Close()
			_ = d.Close()
		}()

		var id, other int64
		if err := db.QueryRowContext(ctx, "INSERT INTO multi_seq (name) VALUES ('r5') RETURNING id, other").Scan(&id, &other); err != nil {
			t.Fatalf("INSERT after reopen: %v", err)
		}
		if id != 5 || other != 3 {
			t.Fatalf("after reopen got (id=%d, other=%d), want (5, 3)", id, other)
		}
	}
}

func TestPGSerialUnsignedRowColUint64AutoIncrement(t *testing.T) {
	db, mgr, cleanup := openPGDDLTestDB(t)
	defer cleanup()
	ctx := context.Background()

	meta := collections.CollectionMeta{
		Name: "u64_seq_tbl",
		Options: collections.CollectionOptions{
			Engine:         collections.EngineRow,
			DocumentFormat: collections.DocumentFormatTemplateV1,
			RowSchema: &collections.RowSchema{
				Columns: []collections.RowColumnDef{
					{Name: "id", Type: collections.RowColUint64, Nullable: false, PrimaryKey: true, AutoIncrement: true},
					{Name: "name", Type: collections.RowColString, Nullable: true},
				},
				OrderedPrimaryKeyIDs: true,
			},
		},
	}
	if _, _, err := mgr.CreateCollectionWithStatus(meta); err != nil {
		t.Fatalf("CreateCollectionWithStatus: %v", err)
	}

	var id1, id2, id3 int64
	if err := db.QueryRowContext(ctx, "INSERT INTO u64_seq_tbl (name) VALUES ('a') RETURNING id").Scan(&id1); err != nil {
		t.Fatalf("INSERT omitted 1: %v", err)
	}
	if err := db.QueryRowContext(ctx, "INSERT INTO u64_seq_tbl (id, name) VALUES (10, 'b') RETURNING id").Scan(&id2); err != nil {
		t.Fatalf("INSERT explicit 10: %v", err)
	}
	if err := db.QueryRowContext(ctx, "INSERT INTO u64_seq_tbl (name) VALUES ('c') RETURNING id").Scan(&id3); err != nil {
		t.Fatalf("INSERT omitted 3: %v", err)
	}
	if id1 != 1 || id2 != 10 || id3 != 11 {
		t.Fatalf("u64 auto-increment ids = (%d, %d, %d), want (1, 10, 11)", id1, id2, id3)
	}
}

func TestPGSerialTempTableCleanupResetsSequence(t *testing.T) {
	db, _, cleanup := openPGDDLTestDB(t)
	defer cleanup()
	ctx := context.Background()

	// Create a TEMP SERIAL table on a pinned connection, issue ID 1, then close the connection.
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("db.Conn: %v", err)
	}
	if _, err := conn.ExecContext(ctx, "CREATE TEMP TABLE tmp_seq_reuse (id SERIAL PRIMARY KEY, v TEXT)"); err != nil {
		_ = conn.Close()
		t.Fatalf("CREATE TEMP TABLE: %v", err)
	}
	var tmpID int64
	if err := conn.QueryRowContext(ctx, "INSERT INTO tmp_seq_reuse (v) VALUES ('temp') RETURNING id").Scan(&tmpID); err != nil {
		_ = conn.Close()
		t.Fatalf("INSERT TEMP: %v", err)
	}
	if tmpID != 1 {
		_ = conn.Close()
		t.Fatalf("temp id = %d, want 1", tmpID)
	}
	if err := conn.Close(); err != nil {
		t.Fatalf("conn.Close: %v", err)
	}

	// Create a permanent table with the same name; its sequence must start fresh at 1.
	if _, err := db.ExecContext(ctx, "CREATE TABLE tmp_seq_reuse (id SERIAL PRIMARY KEY, v TEXT)"); err != nil {
		t.Fatalf("CREATE permanent table: %v", err)
	}
	var permID int64
	if err := db.QueryRowContext(ctx, "INSERT INTO tmp_seq_reuse (v) VALUES ('perm') RETURNING id").Scan(&permID); err != nil {
		t.Fatalf("INSERT permanent: %v", err)
	}
	if permID != 1 {
		t.Fatalf("permanent id after temp-table cleanup = %d, want 1", permID)
	}
}

func TestTableShorthandInSubqueries(t *testing.T) {
	db, _, cleanup := openPGDDLTestDB(t)
	defer cleanup()
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, "CREATE TABLE t_sub (id INT PRIMARY KEY, name TEXT)"); err != nil {
		t.Fatalf("CREATE TABLE t_sub: %v", err)
	}
	if _, err := db.ExecContext(ctx, "INSERT INTO t_sub (id, name) VALUES (1, 'a'), (2, 'b')"); err != nil {
		t.Fatalf("INSERT t_sub: %v", err)
	}

	// Derived table: SELECT * FROM (TABLE t_sub) AS x
	var cnt int64
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM (TABLE t_sub) AS x").Scan(&cnt); err != nil {
		t.Fatalf("SELECT COUNT(*) FROM (TABLE t_sub) AS x: %v", err)
	}
	if cnt != 2 {
		t.Fatalf("derived TABLE count = %d, want 2", cnt)
	}

	// EXISTS (TABLE t_sub)
	var exists bool
	if err := db.QueryRowContext(ctx, "SELECT EXISTS (TABLE t_sub)").Scan(&exists); err != nil {
		t.Fatalf("SELECT EXISTS (TABLE t_sub): %v", err)
	}
	if !exists {
		t.Fatalf("EXISTS (TABLE t_sub) = false, want true")
	}

	// Parenthesized (TABLE t_sub) ORDER BY ... LIMIT 1
	rows, err := db.QueryContext(ctx, "(TABLE t_sub) ORDER BY id DESC LIMIT 1")
	if err != nil {
		t.Fatalf("(TABLE t_sub) ORDER BY id DESC LIMIT 1: %v", err)
	}
	defer rows.Close()
	if !rows.Next() {
		t.Fatalf("expected 1 row from (TABLE t_sub) ORDER BY id DESC LIMIT 1")
	}

	// Direct TABLE t_sub ORDER BY ... LIMIT ... OFFSET ... (unparenthesized)
	rows2, err := db.QueryContext(ctx, "TABLE t_sub ORDER BY id DESC LIMIT $1 OFFSET $2", 1, 1)
	if err != nil {
		t.Fatalf("TABLE t_sub ORDER BY id DESC LIMIT $1 OFFSET $2: %v", err)
	}
	defer rows2.Close()
	if !rows2.Next() {
		t.Fatalf("expected 1 row from TABLE t_sub ORDER BY id DESC LIMIT $1 OFFSET $2")
	}
	var idStr, docStr string
	if err := rows2.Scan(&idStr, &docStr); err != nil {
		t.Fatalf("Scan TABLE ORDER BY LIMIT OFFSET: %v", err)
	}
	var doc map[string]any
	if err := json.Unmarshal([]byte(docStr), &doc); err != nil {
		t.Fatalf("Unmarshal %q: %v", docStr, err)
	}
	if doc["name"] != "a" {
		t.Fatalf("TABLE ORDER BY id DESC LIMIT 1 OFFSET 1 got name=%v, want 'a'", doc["name"])
	}
	if rows2.Next() {
		t.Fatalf("expected only 1 row from LIMIT 1")
	}

	// WITH cte AS (...) TABLE cte
	var cteID int64
	if err := db.QueryRowContext(ctx, "WITH x AS (SELECT 1 AS id) TABLE x").Scan(&cteID); err != nil {
		t.Fatalf("WITH x AS (SELECT 1 AS id) TABLE x: %v", err)
	}
	if cteID != 1 {
		t.Fatalf("WITH ... TABLE x got %d, want 1", cteID)
	}
}
