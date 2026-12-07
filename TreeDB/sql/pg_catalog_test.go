package sql_test

import (
	stdsql "database/sql"
	"testing"
)

func TestSQLPGCatalogAndInformationSchemaViews(t *testing.T) {
	dir := t.TempDir()
	db, err := stdsql.Open("treedb", dir)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE users (id BIGINT NOT NULL PRIMARY KEY, email TEXT NOT NULL, score DOUBLE PRECISION, active BOOLEAN, raw_data BYTEA) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE users: %v", err)
	}
	if _, err := db.Exec(`CREATE INDEX idx_users_email ON users (email)`); err != nil {
		t.Fatalf("CREATE INDEX: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE events WITH (document_format = 'json')`); err != nil {
		t.Fatalf("CREATE TABLE events: %v", err)
	}
	if _, err := db.Exec(`CREATE VIEW active_users AS SELECT id, email FROM users WHERE active = true`); err != nil {
		t.Fatalf("CREATE VIEW: %v", err)
	}

	// 1. pg_catalog.pg_namespace
	var nspCount int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM pg_catalog.pg_namespace WHERE nspname IN ('pg_catalog', 'public', 'information_schema')`).Scan(&nspCount); err != nil || nspCount != 3 {
		t.Fatalf("pg_namespace count = (%d, %v), want (3, nil)", nspCount, err)
	}

	// 2. pg_catalog.pg_type (pgx / psycopg type OID discovery)
	var int8OID int64
	var typCategory string
	if err := db.QueryRow(`SELECT oid, typcategory FROM pg_catalog.pg_type WHERE typname = 'int8'`).Scan(&int8OID, &typCategory); err != nil || int8OID != 20 || typCategory != "N" {
		t.Fatalf("pg_type int8 = (%d, %q, %v), want (20, 'N', nil)", int8OID, typCategory, err)
	}
	var textArrElem int64
	if err := db.QueryRow(`SELECT typelem FROM pg_type WHERE oid = 1009`).Scan(&textArrElem); err != nil || textArrElem != 25 {
		t.Fatalf("pg_type _text typelem = (%d, %v), want (25, nil)", textArrElem, err)
	}

	// 3. psql \dt style JOIN across pg_class + pg_namespace
	rows, err := db.Query(`
		SELECT c.relname, c.relkind
		FROM pg_catalog.pg_class c
		JOIN pg_catalog.pg_namespace n ON c.relnamespace = n.oid
		WHERE n.nspname = 'public' AND c.relkind IN ('r', 'v')
		ORDER BY c.relname
	`)
	if err != nil {
		t.Fatalf("pg_class JOIN pg_namespace: %v", err)
	}
	defer func() { _ = rows.Close() }()
	type relEntry struct{ name, kind string }
	var gotRels []relEntry
	for rows.Next() {
		var r relEntry
		if err := rows.Scan(&r.name, &r.kind); err != nil {
			t.Fatalf("scan rel: %v", err)
		}
		gotRels = append(gotRels, r)
	}
	wantRels := []relEntry{
		{"active_users", "v"},
		{"events", "r"},
		{"users", "r"},
	}
	if len(gotRels) != len(wantRels) {
		t.Fatalf("pg_class rels = %+v, want %+v", gotRels, wantRels)
	}
	for i := range wantRels {
		if gotRels[i] != wantRels[i] {
			t.Fatalf("pg_class rel[%d] = %+v, want %+v", i, gotRels[i], wantRels[i])
		}
	}

	// 4. pg_catalog.pg_attribute JOIN pg_class (ORM column reflection)
	attrRows, err := db.Query(`
		SELECT a.attname, a.atttypid, a.attnotnull
		FROM pg_catalog.pg_attribute a
		JOIN pg_catalog.pg_class c ON a.attrelid = c.oid
		WHERE c.relname = 'users' AND a.attnum > 0 AND a.attisdropped = false
		ORDER BY a.attnum
	`)
	if err != nil {
		t.Fatalf("pg_attribute join: %v", err)
	}
	defer func() { _ = attrRows.Close() }()
	type attrEntry struct {
		name    string
		typOID  int64
		notNull bool
	}
	var gotAttrs []attrEntry
	for attrRows.Next() {
		var a attrEntry
		if err := attrRows.Scan(&a.name, &a.typOID, &a.notNull); err != nil {
			t.Fatalf("scan attr: %v", err)
		}
		gotAttrs = append(gotAttrs, a)
	}
	wantAttrs := []attrEntry{
		{"id", 20, true},
		{"email", 25, true},
		{"score", 701, false},
		{"active", 16, false},
		{"raw_data", 17, false},
	}
	if len(gotAttrs) != len(wantAttrs) {
		t.Fatalf("pg_attribute users = %+v, want %+v", gotAttrs, wantAttrs)
	}
	for i := range wantAttrs {
		if gotAttrs[i] != wantAttrs[i] {
			t.Fatalf("pg_attribute[%d] = %+v, want %+v", i, gotAttrs[i], wantAttrs[i])
		}
	}

	// 5. pg_catalog.pg_index (PK + secondary index)
	var pkCount, idxCount int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM pg_catalog.pg_index WHERE indisprimary = true`).Scan(&pkCount); err != nil || pkCount != 1 {
		t.Fatalf("pg_index pkCount = (%d, %v), want (1, nil)", pkCount, err)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM pg_catalog.pg_index`).Scan(&idxCount); err != nil || idxCount != 2 {
		t.Fatalf("pg_index total = (%d, %v), want (2, nil)", idxCount, err)
	}

	// 6. information_schema.tables, information_schema.columns, information_schema.schemata
	var infoTables int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = 'public' AND table_type = 'BASE TABLE'`).Scan(&infoTables); err != nil || infoTables != 2 {
		t.Fatalf("information_schema.tables BASE TABLE count = (%d, %v), want (2, nil)", infoTables, err)
	}
	var colDataType, colNullable string
	if err := db.QueryRow(`SELECT data_type, is_nullable FROM information_schema.columns WHERE table_name = 'users' AND column_name = 'raw_data'`).Scan(&colDataType, &colNullable); err != nil || colDataType != "bytea" || colNullable != "YES" {
		t.Fatalf("information_schema.columns raw_data = (%q, %q, %v), want ('bytea', 'YES', nil)", colDataType, colNullable, err)
	}
	var schemataCount int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name = 'public'`).Scan(&schemataCount); err != nil || schemataCount != 1 {
		t.Fatalf("information_schema.schemata public = (%d, %v), want (1, nil)", schemataCount, err)
	}

	// 7. Works inside an explicit transaction too (ORM schema reflection inside BEGIN..COMMIT).
	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	defer func() { _ = tx.Rollback() }()
	var txType string
	if err := tx.QueryRow(`SELECT typname FROM pg_catalog.pg_type WHERE oid = 25`).Scan(&txType); err != nil || txType != "text" {
		t.Fatalf("in-tx pg_type(25) = (%q, %v), want ('text', nil)", txType, err)
	}
	_ = tx.Rollback()

	// 8. Regression checks for Codex P2 findings:
	// (a) pg_index JOIN pg_class on indexrelid = oid resolves primary-key index relation.
	var pkeyName string
	if err := db.QueryRow(`
		SELECT c.relname
		FROM pg_catalog.pg_index i
		JOIN pg_catalog.pg_class c ON i.indexrelid = c.oid
		WHERE i.indisprimary = true
	`).Scan(&pkeyName); err != nil || pkeyName != "users_pkey" {
		t.Fatalf("pg_index JOIN pg_class pkey = (%q, %v), want ('users_pkey', nil)", pkeyName, err)
	}

	// (b) Document table with DeclaredColumns reflects declared columns instead of _id/_doc fallback.
	if _, err := db.Exec(`CREATE TABLE doc_metrics (val DOUBLE PRECISION) ENGINE = document`); err != nil {
		t.Fatalf("CREATE TABLE doc_metrics: %v", err)
	}
	var docCol string
	if err := db.QueryRow(`SELECT column_name FROM information_schema.columns WHERE table_name = 'doc_metrics'`).Scan(&docCol); err != nil || docCol != "val" {
		t.Fatalf("doc_metrics declared column = (%q, %v), want ('val', nil)", docCol, err)
	}

	// (c) Underscore-prefixed user tables (e.g. _users) are NOT hidden from catalogs.
	if _, err := db.Exec(`CREATE TABLE _users (id BIGINT NOT NULL PRIMARY KEY) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE _users: %v", err)
	}
	var underscoreRel string
	if err := db.QueryRow(`SELECT relname FROM pg_catalog.pg_class WHERE relname = '_users'`).Scan(&underscoreRel); err != nil || underscoreRel != "_users" {
		t.Fatalf("_users in pg_class = (%q, %v), want ('_users', nil)", underscoreRel, err)
	}

	// (d) Non-public schema tables preserve schema_name / relnamespace across all catalogs.
	if _, err := db.Exec(`CREATE TABLE myschema.items (id BIGINT NOT NULL PRIMARY KEY, name TEXT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE myschema.items: %v", err)
	}
	var mySchemaTable string
	if err := db.QueryRow(`SELECT table_name FROM information_schema.tables WHERE table_schema = 'myschema'`).Scan(&mySchemaTable); err != nil || mySchemaTable != "items" {
		t.Fatalf("information_schema.tables myschema = (%q, %v), want ('items', nil)", mySchemaTable, err)
	}
	var mySchemaRel string
	if err := db.QueryRow(`
		SELECT c.relname
		FROM pg_catalog.pg_class c
		JOIN pg_catalog.pg_namespace n ON c.relnamespace = n.oid
		WHERE n.nspname = 'myschema' AND c.relkind = 'r'
	`).Scan(&mySchemaRel); err != nil || mySchemaRel != "items" {
		t.Fatalf("pg_class JOIN pg_namespace myschema = (%q, %v), want ('items', nil)", mySchemaRel, err)
	}
	var mySchemaCount int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name = 'myschema'`).Scan(&mySchemaCount); err != nil || mySchemaCount != 1 {
		t.Fatalf("information_schema.schemata myschema = (%d, %v), want (1, nil)", mySchemaCount, err)
	}

	// (e) Views expose projected columns in pg_class.relnatts, pg_attribute, and information_schema.columns.
	var viewNatts int64
	if err := db.QueryRow(`SELECT relnatts FROM pg_catalog.pg_class WHERE relname = 'active_users' AND relkind = 'v'`).Scan(&viewNatts); err != nil || viewNatts != 2 {
		t.Fatalf("active_users relnatts = (%d, %v), want (2, nil)", viewNatts, err)
	}
	var viewColType string
	if err := db.QueryRow(`SELECT data_type FROM information_schema.columns WHERE table_name = 'active_users' AND column_name = 'id'`).Scan(&viewColType); err != nil || viewColType != "bigint" {
		t.Fatalf("active_users.id data_type = (%q, %v), want ('bigint', nil)", viewColType, err)
	}
	var viewAttrCount int64
	if err := db.QueryRow(`
		SELECT COUNT(*)
		FROM pg_catalog.pg_attribute a
		JOIN pg_catalog.pg_class c ON a.attrelid = c.oid
		WHERE c.relname = 'active_users' AND c.relkind = 'v'
	`).Scan(&viewAttrCount); err != nil || viewAttrCount != 2 {
		t.Fatalf("active_users pg_attribute count = (%d, %v), want (2, nil)", viewAttrCount, err)
	}

	// (f) Joined SELECT * view expands columns from both FROM and JOIN sources.
	if _, err := db.Exec(`CREATE TABLE orders (order_id BIGINT NOT NULL PRIMARY KEY, user_id BIGINT NOT NULL, total DOUBLE PRECISION) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE orders: %v", err)
	}
	if _, err := db.Exec(`CREATE VIEW user_orders AS SELECT * FROM users JOIN orders ON users.id = orders.user_id`); err != nil {
		t.Fatalf("CREATE VIEW user_orders: %v", err)
	}
	var joinedViewNatts int64
	if err := db.QueryRow(`SELECT relnatts FROM pg_catalog.pg_class WHERE relname = 'user_orders' AND relkind = 'v'`).Scan(&joinedViewNatts); err != nil || joinedViewNatts != 10 {
		t.Fatalf("user_orders relnatts = (%d, %v), want (10, nil)", joinedViewNatts, err)
	}
	var joinedOrderCol string
	if err := db.QueryRow(`SELECT data_type FROM information_schema.columns WHERE table_name = 'user_orders' AND column_name = 'total'`).Scan(&joinedOrderCol); err != nil || joinedOrderCol != "double precision" {
		t.Fatalf("user_orders.total data_type = (%q, %v), want ('double precision', nil)", joinedOrderCol, err)
	}

	// (g) Physical user table named pg_type retains transactional read-your-own-writes semantics.
	if _, err := db.Exec(`CREATE TABLE pg_type (id BIGINT NOT NULL PRIMARY KEY, label TEXT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE pg_type: %v", err)
	}
	txPhys, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin txPhys: %v", err)
	}
	defer func() { _ = txPhys.Rollback() }()
	if _, err := txPhys.Exec(`INSERT INTO pg_type (id, label) VALUES (1, 'user-row')`); err != nil {
		t.Fatalf("INSERT pg_type in tx: %v", err)
	}
	var physCount int64
	if err := txPhys.QueryRow(`SELECT COUNT(*) FROM pg_type`).Scan(&physCount); err != nil || physCount != 1 {
		t.Fatalf("in-tx COUNT(*) on physical pg_type = (%d, %v), want (1, nil)", physCount, err)
	}
	_ = txPhys.Rollback()

	// (h) Aggregate/expression view columns infer numeric/boolean types, and LEFT JOIN clears NOT NULL.
	if _, err := db.Exec(`CREATE VIEW user_order_stats AS SELECT COUNT(*) AS n, users.id AS uid, orders.user_id AS ouid FROM users LEFT JOIN orders ON users.id = orders.user_id`); err != nil {
		t.Fatalf("CREATE VIEW user_order_stats: %v", err)
	}
	var countType string
	if err := db.QueryRow(`SELECT data_type FROM information_schema.columns WHERE table_name = 'user_order_stats' AND column_name = 'n'`).Scan(&countType); err != nil || countType != "bigint" {
		t.Fatalf("user_order_stats.n data_type = (%q, %v), want ('bigint', nil)", countType, err)
	}
	var ouidNullable string
	if err := db.QueryRow(`SELECT is_nullable FROM information_schema.columns WHERE table_name = 'user_order_stats' AND column_name = 'ouid'`).Scan(&ouidNullable); err != nil || ouidNullable != "YES" {
		t.Fatalf("user_order_stats.ouid is_nullable = (%q, %v), want ('YES', nil)", ouidNullable, err)
	}

	// (i) Derived-table / CTE views and unaliased expression names match execution output names.
	if _, err := db.Exec(`CREATE VIEW derived_v AS SELECT * FROM (SELECT id FROM users) AS s`); err != nil {
		t.Fatalf("CREATE VIEW derived_v: %v", err)
	}
	var derivedCol string
	if err := db.QueryRow(`SELECT column_name FROM information_schema.columns WHERE table_name = 'derived_v'`).Scan(&derivedCol); err != nil || derivedCol != "id" {
		t.Fatalf("derived_v column = (%q, %v), want ('id', nil)", derivedCol, err)
	}
	if _, err := db.Exec(`CREATE VIEW unaliased_v AS SELECT id + 1, COUNT(*) FROM users GROUP BY id`); err != nil {
		t.Fatalf("CREATE VIEW unaliased_v: %v", err)
	}
	var unaliasedCols []string
	uRows, err := db.Query(`SELECT column_name FROM information_schema.columns WHERE table_name = 'unaliased_v' ORDER BY ordinal_position`)
	if err != nil {
		t.Fatalf("information_schema.columns unaliased_v: %v", err)
	}
	defer func() { _ = uRows.Close() }()
	for uRows.Next() {
		var cn string
		if err := uRows.Scan(&cn); err != nil {
			t.Fatalf("scan unaliased_v col: %v", err)
		}
		unaliasedCols = append(unaliasedCols, cn)
	}
	if len(unaliasedCols) != 2 || unaliasedCols[0] != "col0" || unaliasedCols[1] != "count(*)" {
		t.Fatalf("unaliased_v columns = %v, want [col0 count(*)]", unaliasedCols)
	}

	// (j) View over a built-in virtual catalog exposes all catalog columns without recursion.
	if _, err := db.Exec(`CREATE VIEW cat_v AS SELECT * FROM pg_catalog.pg_type`); err != nil {
		t.Fatalf("CREATE VIEW cat_v: %v", err)
	}
	var catVNatts int64
	if err := db.QueryRow(`SELECT relnatts FROM pg_catalog.pg_class WHERE relname = 'cat_v' AND relkind = 'v'`).Scan(&catVNatts); err != nil || catVNatts != 10 {
		t.Fatalf("cat_v relnatts = (%d, %v), want (10, nil)", catVNatts, err)
	}

	// (k) Deep acyclic view chain (5 nested views) reflects synthetic _id + declared columns without truncation.
	for i := 1; i <= 5; i++ {
		src := "orders"
		if i > 1 {
			src = "chain_v" + string(rune('0'+i-1))
		}
		if _, err := db.Exec(`CREATE VIEW chain_v` + string(rune('0'+i)) + ` AS SELECT * FROM ` + src); err != nil {
			t.Fatalf("CREATE VIEW chain_v%d: %v", i, err)
		}
	}
	var chainNatts int64
	if err := db.QueryRow(`SELECT relnatts FROM pg_catalog.pg_class WHERE relname = 'chain_v5' AND relkind = 'v'`).Scan(&chainNatts); err != nil || chainNatts != 4 {
		t.Fatalf("chain_v5 relnatts = (%d, %v), want (4, nil)", chainNatts, err)
	}
}
