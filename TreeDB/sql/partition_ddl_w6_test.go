package sql_test

import (
	stdsql "database/sql"
	"errors"
	"strings"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func partDDLOpenDB(t *testing.T) (*collections.CollectionManager, *stdsql.DB, func()) {
	t.Helper()
	mgr, cleanup := openNativeSQLTestManager(t)
	db := tdbsql.OpenDB(mgr)
	return mgr, db, func() {
		_ = db.Close()
		cleanup()
	}
}

func partDDLMustExec(t *testing.T, db *stdsql.DB, q string) {
	t.Helper()
	if _, err := db.Exec(q); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
}

func partDDLWantSQLState(t *testing.T, err error, wantCode, wantSubstr string) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected error (SQLSTATE %s, %q), got nil", wantCode, wantSubstr)
	}
	var sse *tdbsql.SQLStateError
	if wantCode != "" {
		if !errors.As(err, &sse) {
			t.Fatalf("expected SQLStateError %s, got %T: %v", wantCode, err, err)
		}
		if sse.SQLState() != wantCode {
			t.Fatalf("SQLSTATE = %q, want %q (err=%v)", sse.SQLState(), wantCode, err)
		}
	}
	if wantSubstr != "" && !strings.Contains(err.Error(), wantSubstr) {
		t.Fatalf("error %q does not contain %q", err.Error(), wantSubstr)
	}
}

func partDDLWantMeta(t *testing.T, mgr *collections.CollectionManager, table string) *tdbsql.TablePartitionMeta {
	t.Helper()
	meta, ok, err := tdbsql.LookupTablePartitionMeta(mgr, table)
	if err != nil {
		t.Fatalf("LookupTablePartitionMeta(%q): %v", table, err)
	}
	if !ok || meta == nil {
		t.Fatalf("expected partition metadata for %q, got none", table)
	}
	return meta
}

func TestPartitionDDLW6_RangeAndInheritance(t *testing.T) {
	mgr, db, done := partDDLOpenDB(t)
	defer done()

	partDDLMustExec(t, db, `CREATE TABLE sales (id BIGINT, region TEXT, amount DOUBLE PRECISION) PARTITION BY RANGE (id)`)
	partDDLMustExec(t, db, `CREATE TABLE sales_low PARTITION OF sales FOR VALUES FROM (MINVALUE) TO (100)`)
	partDDLMustExec(t, db, `CREATE TABLE sales_mid PARTITION OF sales FOR VALUES FROM (100) TO (200)`)
	partDDLMustExec(t, db, `CREATE TABLE sales_high PARTITION OF sales FOR VALUES FROM (200) TO (MAXVALUE)`)
	partDDLMustExec(t, db, `CREATE TABLE sales_def PARTITION OF sales DEFAULT`)

	pm := partDDLWantMeta(t, mgr, "sales")
	if pm.Spec == nil || pm.Spec.Strategy != tdbsql.PartitionStrategyRange || len(pm.Spec.Columns) != 1 || pm.Spec.Columns[0] != "id" {
		t.Fatalf("unexpected parent spec: %+v", pm.Spec)
	}
	if len(pm.Children) != 4 {
		t.Fatalf("expected 4 children, got %d", len(pm.Children))
	}

	cm := partDDLWantMeta(t, mgr, "sales_mid")
	if cm.Parent != "sales" || cm.Bound == nil || cm.Bound.From[0].IntVal != 100 || cm.Bound.To[0].IntVal != 200 {
		t.Fatalf("unexpected child meta: %+v", cm)
	}

	// Verify child inherited columns by inserting and selecting directly.
	partDDLMustExec(t, db, `INSERT INTO sales_mid (id, region, amount) VALUES (150, 'us', 42.5)`)
	var gotID int64
	var gotRegion string
	var gotAmount float64
	if err := db.QueryRow(`SELECT id, region, amount FROM sales_mid`).Scan(&gotID, &gotRegion, &gotAmount); err != nil {
		t.Fatalf("select from child: %v", err)
	}
	if gotID != 150 || gotRegion != "us" || gotAmount != 42.5 {
		t.Fatalf("got (%d, %q, %v), want (150, \"us\", 42.5)", gotID, gotRegion, gotAmount)
	}

	// IF NOT EXISTS on existing parent and child is idempotent.
	partDDLMustExec(t, db, `CREATE TABLE IF NOT EXISTS sales (id BIGINT, region TEXT, amount DOUBLE PRECISION) PARTITION BY RANGE (id)`)
	partDDLMustExec(t, db, `CREATE TABLE IF NOT EXISTS sales_mid PARTITION OF sales FOR VALUES FROM (100) TO (200)`)

	// Internal partition catalog collection must be hidden from SHOW TABLES.
	rows, err := db.Query(`SHOW TABLES`)
	if err != nil {
		t.Fatalf("SHOW TABLES: %v", err)
	}
	defer rows.Close()
	for rows.Next() {
		var name, eng, layout, docFmt string
		var hasSidecars bool
		var idxCount int64
		if err := rows.Scan(&name, &eng, &layout, &docFmt, &hasSidecars, &idxCount); err != nil {
			t.Fatalf("scan SHOW TABLES: %v", err)
		}
		if strings.HasPrefix(name, "_treedb_sql_") {
			t.Fatalf("SHOW TABLES leaked internal collection %q", name)
		}
	}
}

func TestPartitionDDLW6_MultiColRangeAndTypedLiterals(t *testing.T) {
	mgr, db, done := partDDLOpenDB(t)
	defer done()

	partDDLMustExec(t, db, `CREATE TABLE events (yr INT, dt DATE, val TEXT) PARTITION BY RANGE (yr, dt)`)
	partDDLMustExec(t, db, `CREATE TABLE events_2024_h1 PARTITION OF events FOR VALUES FROM (2024, '2024-01-01'::date) TO (2024, DATE '2024-07-01')`)
	partDDLMustExec(t, db, `CREATE TABLE events_2024_h2 PARTITION OF events FOR VALUES FROM (2024, '2024-07-01') TO (2025, '2025-01-01')`)

	// Overlapping multi-column range must fail.
	_, err := db.Exec(`CREATE TABLE events_overlap PARTITION OF events FOR VALUES FROM (2024, '2024-06-15') TO (2024, '2024-08-01')`)
	partDDLWantSQLState(t, err, "42P17", "would overlap partition")

	// Wrong arity must fail.
	_, err = db.Exec(`CREATE TABLE events_bad_from PARTITION OF events FOR VALUES FROM (2025) TO (2026, '2026-01-01')`)
	partDDLWantSQLState(t, err, "42P17", "FROM must specify exactly one value per partitioning column")
	_, err = db.Exec(`CREATE TABLE events_bad_to PARTITION OF events FOR VALUES FROM (2025, '2025-01-01') TO (2026)`)
	partDDLWantSQLState(t, err, "42P17", "TO must specify exactly one value per partitioning column")

	// Trailing datums after MINVALUE/MAXVALUE must not bypass empty-range checks.
	_, err = db.Exec(`CREATE TABLE events_min_empty PARTITION OF events FOR VALUES FROM (MINVALUE, '2024-01-01') TO (MINVALUE, '2024-02-01')`)
	partDDLWantSQLState(t, err, "42P17", "empty range bound")
	_, err = db.Exec(`CREATE TABLE events_max_empty PARTITION OF events FOR VALUES FROM (MAXVALUE, '2024-01-01') TO (MAXVALUE, '2024-02-01')`)
	partDDLWantSQLState(t, err, "42P17", "empty range bound")

	pm := partDDLWantMeta(t, mgr, "events")
	if len(pm.Children) != 2 {
		t.Fatalf("expected 2 children, got %d", len(pm.Children))
	}
}

func TestPartitionDDLW6_ListAndHashAndSubpartition(t *testing.T) {
	mgr, db, done := partDDLOpenDB(t)
	defer done()

	// LIST partitioning with NULL, deduplication, and DEFAULT.
	partDDLMustExec(t, db, `CREATE TABLE items (cat TEXT, sub INT) PARTITION BY LIST (cat)`)
	partDDLMustExec(t, db, `CREATE TABLE items_ab PARTITION OF items FOR VALUES IN ('a', 'b', 'a', NULL)`)
	partDDLMustExec(t, db, `CREATE TABLE items_c PARTITION OF items FOR VALUES IN ('c') PARTITION BY RANGE (sub)`)
	partDDLMustExec(t, db, `CREATE TABLE items_c_lo PARTITION OF items_c FOR VALUES FROM (0) TO (10)`)
	partDDLMustExec(t, db, `CREATE TABLE items_def PARTITION OF items DEFAULT`)

	pm := partDDLWantMeta(t, mgr, "items")
	if len(pm.Children) != 3 {
		t.Fatalf("expected 3 children on items, got %d", len(pm.Children))
	}
	if len(pm.Children[0].Bound.ListValues) != 3 {
		t.Fatalf("expected deduplicated 3 list values (a, b, NULL), got %d", len(pm.Children[0].Bound.ListValues))
	}
	subMeta := partDDLWantMeta(t, mgr, "items_c")
	if subMeta.Parent != "items" || subMeta.Spec == nil || subMeta.Spec.Strategy != tdbsql.PartitionStrategyRange || len(subMeta.Children) != 1 {
		t.Fatalf("unexpected subpartition metadata: %+v", subMeta)
	}

	// Explicit ::type casts and typed literal prefixes in partition bounds must be evaluated before overlap checks.
	partDDLMustExec(t, db, `CREATE TABLE items_cast_1 PARTITION OF items FOR VALUES IN ('01'::int)`)
	_, err := db.Exec(`CREATE TABLE items_cast_dup PARTITION OF items FOR VALUES IN ('1')`)
	partDDLWantSQLState(t, err, "42P17", "would overlap partition")
	_, err = db.Exec(`CREATE TABLE items_cast_bad PARTITION OF items FOR VALUES IN ('notanint'::int)`)
	partDDLWantSQLState(t, err, "22P02", "invalid input syntax for type bigint")
	partDDLMustExec(t, db, `CREATE TABLE items_typed_2 PARTITION OF items FOR VALUES IN (INTEGER '02')`)
	_, err = db.Exec(`CREATE TABLE items_typed_dup PARTITION OF items FOR VALUES IN ('2')`)
	partDDLWantSQLState(t, err, "42P17", "would overlap partition")
	if _, err := db.Exec(`CREATE TABLE items_typed_bad PARTITION OF items FOR VALUES IN (BOGUSTYPE '3')`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("expected ErrUnsupportedSQL for unsupported typed literal prefix, got %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE items_cast_mod PARTITION OF items FOR VALUES IN ('abcdef'::varchar(3))`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("expected ErrUnsupportedSQL for parameterized ::varchar(3) cast in partition bound, got %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE items_cast_char PARTITION OF items FOR VALUES IN ('abcdef'::char)`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("expected ErrUnsupportedSQL for ::char cast in partition bound, got %v", err)
	}

	// UINT64 partition keys must preserve the full unsigned 64-bit domain.
	partDDLMustExec(t, db, `CREATE TABLE utab (u UINT64) PARTITION BY LIST (u)`)
	partDDLMustExec(t, db, `CREATE TABLE utab_max PARTITION OF utab FOR VALUES IN ('18446744073709551615')`)
	_, err = db.Exec(`CREATE TABLE utab_max_dup PARTITION OF utab FOR VALUES IN (18446744073709551615)`)
	partDDLWantSQLState(t, err, "42P17", "would overlap partition")

	// LIST overlap (value and NULL) and duplicate DEFAULT must fail.
	_, err = db.Exec(`CREATE TABLE items_dup_val PARTITION OF items FOR VALUES IN ('b', 'd')`)
	partDDLWantSQLState(t, err, "42P17", "would overlap partition")
	_, err = db.Exec(`CREATE TABLE items_dup_null PARTITION OF items FOR VALUES IN (NULL)`)
	partDDLWantSQLState(t, err, "42P17", "would overlap partition")
	_, err = db.Exec(`CREATE TABLE items_def2 PARTITION OF items DEFAULT`)
	partDDLWantSQLState(t, err, "42P17", "conflicts with existing default partition")

	// HASH partitioning with both option orders and hierarchical moduli.
	partDDLMustExec(t, db, `CREATE TABLE htab (k INT, v TEXT) PARTITION BY HASH (k)`)
	partDDLMustExec(t, db, `CREATE TABLE htab_0 PARTITION OF htab FOR VALUES WITH (MODULUS 4, REMAINDER 0)`)
	partDDLMustExec(t, db, `CREATE TABLE htab_1 PARTITION OF htab FOR VALUES WITH (REMAINDER 1, MODULUS 4)`)
	partDDLMustExec(t, db, `CREATE TABLE htab_2a PARTITION OF htab FOR VALUES WITH (MODULUS 8, REMAINDER 2)`)

	// Overlapping hash remainders and non-factor moduli must fail.
	_, err = db.Exec(`CREATE TABLE htab_dup PARTITION OF htab FOR VALUES WITH (MODULUS 4, REMAINDER 0)`)
	partDDLWantSQLState(t, err, "42P17", "would overlap partition")
	_, err = db.Exec(`CREATE TABLE htab_factor_overlap PARTITION OF htab FOR VALUES WITH (MODULUS 8, REMAINDER 5)`)
	partDDLWantSQLState(t, err, "42P17", "would overlap partition")
	_, err = db.Exec(`CREATE TABLE htab_bad_factor PARTITION OF htab FOR VALUES WITH (MODULUS 3, REMAINDER 2)`)
	partDDLWantSQLState(t, err, "42P17", "must be a factor of the next larger modulus")
	_, err = db.Exec(`CREATE TABLE htab_def PARTITION OF htab DEFAULT`)
	partDDLWantSQLState(t, err, "42P17", "a hash-partitioned table may not have a default partition")
}

func TestPartitionDDLW6_DropCleanup(t *testing.T) {
	mgr, db, done := partDDLOpenDB(t)
	defer done()

	partDDLMustExec(t, db, `CREATE TABLE dp (k INT) PARTITION BY RANGE (k)`)
	partDDLMustExec(t, db, `CREATE TABLE dp_1 PARTITION OF dp FOR VALUES FROM (0) TO (10)`)
	partDDLMustExec(t, db, `DROP TABLE dp_1`)

	// After dropping dp_1, its bound range is free again.
	partDDLMustExec(t, db, `CREATE TABLE dp_1b PARTITION OF dp FOR VALUES FROM (0) TO (10)`)
	pm := partDDLWantMeta(t, mgr, "dp")
	if len(pm.Children) != 1 || pm.Children[0].Name != "dp_1b" {
		t.Fatalf("expected only dp_1b after drop+recreate, got %+v", pm.Children)
	}

	partDDLMustExec(t, db, `DROP TABLE dp`)
	if _, ok, err := tdbsql.LookupTablePartitionMeta(mgr, "dp"); err != nil || ok {
		t.Fatalf("expected dp metadata removed, got ok=%v err=%v", ok, err)
	}

	// TEMP partitioned table metadata must be cleaned up when session closes.
	db.SetMaxIdleConns(0)
	conn, err := db.Conn(t.Context())
	if err != nil {
		t.Fatalf("db.Conn: %v", err)
	}
	if _, err := conn.ExecContext(t.Context(), `CREATE TEMP TABLE tmp_part (k INT) PARTITION BY RANGE (k)`); err != nil {
		_ = conn.Close()
		t.Fatalf("CREATE TEMP TABLE tmp_part: %v", err)
	}
	partDDLWantMeta(t, mgr, "tmp_part")
	if err := conn.Close(); err != nil {
		t.Fatalf("conn.Close: %v", err)
	}
	if _, ok, err := tdbsql.LookupTablePartitionMeta(mgr, "tmp_part"); err != nil || ok {
		t.Fatalf("expected tmp_part metadata removed on session close, got ok=%v err=%v", ok, err)
	}
}

func TestPartitionDDLW6_ValidationAndFailClosed(t *testing.T) {
	_, db, done := partDDLOpenDB(t)
	defer done()

	partDDLMustExec(t, db, `CREATE TABLE plain (a INT)`)
	partDDLMustExec(t, db, `CREATE TABLE prange (a INT) PARTITION BY RANGE (a)`)
	partDDLMustExec(t, db, `CREATE TABLE plist (a INT) PARTITION BY LIST (a)`)
	partDDLMustExec(t, db, `CREATE TABLE phash (a INT) PARTITION BY HASH (a)`)

	// Parent validation errors.
	_, err := db.Exec(`CREATE TABLE bad_col (a INT) PARTITION BY RANGE (missing)`)
	partDDLWantSQLState(t, err, "42703", `column "missing" named in partition key does not exist`)

	_, err = db.Exec(`CREATE TABLE bad_list (a INT, b INT) PARTITION BY LIST (a, b)`)
	partDDLWantSQLState(t, err, "0A000", `cannot use "list" partition strategy with more than one column`)

	_, err = db.Exec(`CREATE TABLE bad_pk (id BIGINT PRIMARY KEY, a INT) PARTITION BY RANGE (a)`)
	partDDLWantSQLState(t, err, "0A000", "unique constraint on partitioned table must include all partitioning columns")

	// PK that matches partition key must succeed.
	partDDLMustExec(t, db, `CREATE TABLE good_pk (id BIGINT PRIMARY KEY, a INT) PARTITION BY RANGE (id)`)

	// Child parent/strategy/bound errors.
	_, err = db.Exec(`CREATE TABLE c_noparent PARTITION OF nonexistent FOR VALUES IN (1)`)
	if !errors.Is(err, collections.ErrCollectionNotFound) {
		t.Fatalf("expected ErrCollectionNotFound for missing parent, got %v", err)
	}
	_, err = db.Exec(`CREATE TABLE c_notpart PARTITION OF plain FOR VALUES IN (1)`)
	partDDLWantSQLState(t, err, "42809", `"plain" is not partitioned`)

	_, err = db.Exec(`CREATE TABLE c_wrong_r PARTITION OF prange FOR VALUES IN (1)`)
	partDDLWantSQLState(t, err, "42P17", "invalid bound specification for a range partition")
	_, err = db.Exec(`CREATE TABLE c_wrong_l PARTITION OF plist FOR VALUES FROM (1) TO (2)`)
	partDDLWantSQLState(t, err, "42P17", "invalid bound specification for a list partition")
	_, err = db.Exec(`CREATE TABLE c_wrong_h PARTITION OF phash FOR VALUES IN (1)`)
	partDDLWantSQLState(t, err, "42P17", "invalid bound specification for a hash partition")

	_, err = db.Exec(`CREATE TABLE c_null_r PARTITION OF prange FOR VALUES FROM (NULL) TO (10)`)
	partDDLWantSQLState(t, err, "42P17", "cannot specify NULL in range bound")
	_, err = db.Exec(`CREATE TABLE c_min_l PARTITION OF plist FOR VALUES IN (MINVALUE)`)
	partDDLWantSQLState(t, err, "42P17", "cannot specify MINVALUE in list partition bound")

	_, err = db.Exec(`CREATE TABLE c_empty_r1 PARTITION OF prange FOR VALUES FROM (10) TO (10)`)
	partDDLWantSQLState(t, err, "42P17", "empty range bound")
	_, err = db.Exec(`CREATE TABLE c_empty_r2 PARTITION OF prange FOR VALUES FROM (20) TO (10)`)
	partDDLWantSQLState(t, err, "42P17", "empty range bound")

	_, err = db.Exec(`CREATE TABLE c_bad_type PARTITION OF plist FOR VALUES IN ('notanint')`)
	partDDLWantSQLState(t, err, "22P02", "invalid input syntax for type bigint")

	_, err = db.Exec(`CREATE TABLE c_mod0 PARTITION OF phash FOR VALUES WITH (MODULUS 0, REMAINDER 0)`)
	partDDLWantSQLState(t, err, "42P17", "modulus for hash partition must be an integer value greater than zero")
	_, err = db.Exec(`CREATE TABLE c_remneg PARTITION OF phash FOR VALUES WITH (MODULUS 4, REMAINDER -1)`)
	partDDLWantSQLState(t, err, "42P17", "remainder for hash partition must be an integer value greater than or equal to zero")
	_, err = db.Exec(`CREATE TABLE c_remhi PARTITION OF phash FOR VALUES WITH (MODULUS 4, REMAINDER 4)`)
	partDDLWantSQLState(t, err, "42P17", "remainder for hash partition must be less than modulus")

	// Inherited CHECK and FOREIGN KEY constraints must be enforced on direct child writes.
	partDDLMustExec(t, db, `CREATE TABLE fk_ref (id BIGINT PRIMARY KEY)`)
	partDDLMustExec(t, db, `INSERT INTO fk_ref (id) VALUES (1)`)
	partDDLMustExec(t, db, `CREATE TABLE checked_parent (k INT, amount INT CHECK (amount > 0), ref_id BIGINT REFERENCES fk_ref(id)) PARTITION BY RANGE (k)`)
	partDDLMustExec(t, db, `CREATE TABLE checked_child PARTITION OF checked_parent FOR VALUES FROM (0) TO (100)`)
	partDDLMustExec(t, db, `INSERT INTO checked_child (k, amount, ref_id) VALUES (10, 5, 1)`)
	if _, err := db.Exec(`INSERT INTO checked_child (k, amount, ref_id) VALUES (10, -1, 1)`); !errors.Is(err, tdbsql.ErrCheckViolation) {
		t.Fatalf("expected ErrCheckViolation on inherited CHECK constraint, got %v", err)
	}
	if _, err := db.Exec(`INSERT INTO checked_child (k, amount, ref_id) VALUES (10, 5, 999)`); !errors.Is(err, tdbsql.ErrForeignKeyViolation) {
		t.Fatalf("expected ErrForeignKeyViolation on inherited FOREIGN KEY constraint, got %v", err)
	}

	// ALTER TABLE on partitioned parent or child must fail closed.
	for _, q := range []string{
		`ALTER TABLE prange ADD COLUMN extra INT`,
		`ALTER TABLE prange DROP COLUMN a`,
		`ALTER TABLE prange ALTER COLUMN a TYPE TEXT`,
		`ALTER TABLE checked_child DROP COLUMN k`,
	} {
		if _, err := db.Exec(q); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("%s: expected ErrUnsupportedSQL, got %v", q, err)
		}
	}

	// Fixed-dimension VECTOR(4) on ENGINE = hybrid parent must preserve dimensions on inherited children.
	t.Run("HybridFixedVectorDims", func(t *testing.T) {
		vmgr, vcleanup := openCommandWALTestManager(t, t.TempDir())
		defer vcleanup()
		vdb := tdbsql.OpenDB(vmgr)
		defer func() { _ = vdb.Close() }()

		partDDLMustExec(t, vdb, `CREATE TABLE vec_part (k INT, emb VECTOR(4)) ENGINE = hybrid PARTITION BY RANGE (k)`)
		partDDLMustExec(t, vdb, `CREATE TABLE vec_part_1 PARTITION OF vec_part FOR VALUES FROM (0) TO (10)`)
		partDDLMustExec(t, vdb, `CREATE TABLE vec_part_2 PARTITION OF vec_part FOR VALUES FROM (10) TO (20) ENGINE = hybrid`)
		if _, err := vdb.Exec(`CREATE TABLE vec_part_row PARTITION OF vec_part FOR VALUES FROM (20) TO (30) ENGINE = row`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("expected ErrUnsupportedSQL for fixed-dim vector child with ENGINE = row, got %v", err)
		}
		for _, childName := range []string{"vec_part_1", "vec_part_2"} {
			col, err := vmgr.OpenCollection(childName)
			if err != nil {
				t.Fatalf("OpenCollection(%q): %v", childName, err)
			}
			layout, err := collections.ResolveTypedStorageLayout(col.Meta())
			if err != nil {
				t.Fatalf("ResolveTypedStorageLayout(%q): %v", childName, err)
			}
			foundDim := 0
			for _, f := range layout.Fields {
				if f.Name == "emb" {
					foundDim = f.VectorDims
				}
			}
			if foundDim != 4 {
				t.Fatalf("%s inherited emb VectorDims = %d, want 4", childName, foundDim)
			}
		}
	})

	// Fail closed (ErrUnsupportedSQL) on unsupported sub-clauses.
	unsupported := []string{
		`CREATE TABLE u_expr1 (a INT) PARTITION BY RANGE ((a + 1))`,
		`CREATE TABLE u_expr2 (a TEXT) PARTITION BY LIST (lower(a))`,
		`CREATE TABLE u_opclass (a TEXT) PARTITION BY LIST (a text_pattern_ops)`,
		`CREATE TABLE u_colopts PARTITION OF prange (a NOT NULL) FOR VALUES FROM (0) TO (10)`,
		`CREATE TABLE u_ctas PARTITION BY RANGE (a) AS SELECT 1 AS a`,
		`CREATE TABLE u_expr_bound PARTITION OF prange FOR VALUES FROM (1 + 2) TO (10)`,
		`CREATE TABLE u_doc_child PARTITION OF prange FOR VALUES FROM (0) TO (10) ENGINE = document`,
	}
	for _, q := range unsupported {
		if _, err := db.Exec(q); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("%s: expected ErrUnsupportedSQL, got %v", q, err)
		}
	}

	// Fail closed inside an explicit transaction (CREATE and DROP).
	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	if _, err := tx.Exec(`CREATE TABLE tx_part (a INT) PARTITION BY RANGE (a)`); !errors.Is(err, tdbsql.ErrTransactionsUnsupported) {
		_ = tx.Rollback()
		t.Fatalf("expected ErrTransactionsUnsupported on CREATE in tx, got %v", err)
	}
	if _, err := tx.Exec(`DROP TABLE prange`); !errors.Is(err, tdbsql.ErrTransactionsUnsupported) {
		_ = tx.Rollback()
		t.Fatalf("expected ErrTransactionsUnsupported on DROP parent in tx, got %v", err)
	}
	if _, err := tx.Exec(`DROP TABLE checked_child`); !errors.Is(err, tdbsql.ErrTransactionsUnsupported) {
		_ = tx.Rollback()
		t.Fatalf("expected ErrTransactionsUnsupported on DROP child in tx, got %v", err)
	}
	_ = tx.Rollback()
}
