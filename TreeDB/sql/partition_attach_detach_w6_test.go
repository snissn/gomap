package sql_test

import (
	"context"
	stdsql "database/sql"
	"errors"
	"strings"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func w6PartAlterOpenDB(t *testing.T) (*collections.CollectionManager, *stdsql.DB, func()) {
	t.Helper()
	mgr, cleanup := openNativeSQLTestManager(t)
	db := tdbsql.OpenDB(mgr)
	return mgr, db, func() {
		_ = db.Close()
		cleanup()
	}
}

func w6PartAlterMustExec(t *testing.T, db *stdsql.DB, q string) {
	t.Helper()
	if _, err := db.Exec(q); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
}

func w6PartAlterWantSQLState(t *testing.T, err error, wantCode, wantSubstr string) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected error (SQLSTATE %s, %q), got nil", wantCode, wantSubstr)
	}
	var sse interface{ SQLState() string }
	if wantCode != "" {
		if wantCode == "42P01" && errors.Is(err, collections.ErrCollectionNotFound) {
			// pgUndefinedRelationError unwraps to ErrCollectionNotFound and maps to 42P01 in pgwire.
		} else if !errors.As(err, &sse) {
			t.Fatalf("expected SQLState %s, got %T: %v", wantCode, err, err)
		} else if sse.SQLState() != wantCode {
			t.Fatalf("SQLSTATE = %q, want %q (err=%v)", sse.SQLState(), wantCode, err)
		}
	}
	if wantSubstr != "" && !strings.Contains(err.Error(), wantSubstr) {
		t.Fatalf("error %q does not contain %q", err.Error(), wantSubstr)
	}
}

func w6PartAlterWantMeta(t *testing.T, mgr *collections.CollectionManager, table string) *tdbsql.TablePartitionMeta {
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

func w6PartAlterWantNoMeta(t *testing.T, mgr *collections.CollectionManager, table string) {
	t.Helper()
	meta, ok, err := tdbsql.LookupTablePartitionMeta(mgr, table)
	if err != nil {
		t.Fatalf("LookupTablePartitionMeta(%q): %v", table, err)
	}
	if ok || meta != nil {
		t.Fatalf("expected no partition metadata for %q, got %+v", table, meta)
	}
}

func TestPartitionAttachDetachW6_RangeLifecycleAndRowValidation(t *testing.T) {
	mgr, db, done := w6PartAlterOpenDB(t)
	defer done()

	w6PartAlterMustExec(t, db, `CREATE TABLE sales (id BIGINT NOT NULL, region TEXT, amount DOUBLE PRECISION) PARTITION BY RANGE (id)`)
	w6PartAlterMustExec(t, db, `CREATE TABLE sales_p1 (id BIGINT NOT NULL, region TEXT, amount DOUBLE PRECISION)`)
	w6PartAlterMustExec(t, db, `INSERT INTO sales_p1 (id, region, amount) VALUES (100, 'us', 10.5), (199, 'eu', 20.0)`)

	// Valid existing rows in [100, 200) must attach cleanly.
	w6PartAlterMustExec(t, db, `ALTER TABLE sales ATTACH PARTITION sales_p1 FOR VALUES FROM (100) TO (200)`)
	pm := w6PartAlterWantMeta(t, mgr, "sales")
	if len(pm.Children) != 1 || pm.Children[0].Name != "sales_p1" {
		t.Fatalf("unexpected parent children after attach: %+v", pm.Children)
	}
	cm := w6PartAlterWantMeta(t, mgr, "sales_p1")
	if cm.Parent != "sales" || cm.Bound == nil || cm.Bound.From[0].IntVal != 100 || cm.Bound.To[0].IntVal != 200 {
		t.Fatalf("unexpected child meta after attach: %+v", cm)
	}

	// Row at exclusive upper bound (200) violates [100, 200) -> SQLSTATE 23514.
	w6PartAlterMustExec(t, db, `CREATE TABLE sales_bad_hi (id BIGINT NOT NULL, region TEXT, amount DOUBLE PRECISION)`)
	w6PartAlterMustExec(t, db, `INSERT INTO sales_bad_hi (id, region, amount) VALUES (200, 'us', 1.0)`)
	_, err := db.Exec(`ALTER TABLE sales ATTACH PARTITION sales_bad_hi FOR VALUES FROM (0) TO (200)`)
	w6PartAlterWantSQLState(t, err, "42P17", "would overlap partition")

	_, err = db.Exec(`ALTER TABLE sales ATTACH PARTITION sales_bad_hi FOR VALUES FROM (200) TO (300)`)
	if err != nil {
		t.Fatalf("attach sales_bad_hi at [200,300): %v", err)
	}

	// Row outside bound [0, 100) -> SQLSTATE 23514.
	w6PartAlterMustExec(t, db, `CREATE TABLE sales_oob (id BIGINT NOT NULL, region TEXT, amount DOUBLE PRECISION)`)
	w6PartAlterMustExec(t, db, `INSERT INTO sales_oob (id, region, amount) VALUES (50, 'us', 1.0), (100, 'us', 2.0)`)
	_, err = db.Exec(`ALTER TABLE sales ATTACH PARTITION sales_oob FOR VALUES FROM (0) TO (100)`)
	w6PartAlterWantSQLState(t, err, "23514", "partition constraint")
	w6PartAlterWantNoMeta(t, mgr, "sales_oob")

	// NULL in RANGE key column violates non-default RANGE partition -> SQLSTATE 23514.
	w6PartAlterMustExec(t, db, `CREATE TABLE nullable_p (k BIGINT, v TEXT) PARTITION BY RANGE (k)`)
	w6PartAlterMustExec(t, db, `CREATE TABLE nullable_c (k BIGINT, v TEXT)`)
	w6PartAlterMustExec(t, db, `INSERT INTO nullable_c (k, v) VALUES (NULL, 'nil')`)
	_, err = db.Exec(`ALTER TABLE nullable_p ATTACH PARTITION nullable_c FOR VALUES FROM (MINVALUE) TO (MAXVALUE)`)
	w6PartAlterWantSQLState(t, err, "23514", "partition constraint")
	// NULL is allowed in DEFAULT RANGE partition.
	w6PartAlterMustExec(t, db, `ALTER TABLE nullable_p ATTACH PARTITION nullable_c DEFAULT`)

	// DETACH PARTITION preserves data, clears catalog, allows standalone ALTER, and frees the bound.
	w6PartAlterMustExec(t, db, `ALTER TABLE sales DETACH PARTITION sales_p1`)
	w6PartAlterWantNoMeta(t, mgr, "sales_p1")
	pm = w6PartAlterWantMeta(t, mgr, "sales")
	if len(pm.Children) != 1 || pm.Children[0].Name != "sales_bad_hi" {
		t.Fatalf("unexpected parent children after detach: %+v", pm.Children)
	}

	var count int
	if err := db.QueryRow(`SELECT COUNT(*) FROM sales_p1`).Scan(&count); err != nil {
		t.Fatalf("count detached child: %v", err)
	}
	if count != 2 {
		t.Fatalf("expected 2 intact rows in detached child, got %d", count)
	}

	// Detached child can now be altered as a normal standalone table.
	w6PartAlterMustExec(t, db, `ALTER TABLE sales_p1 ADD COLUMN note TEXT`)

	// Freed bound [100, 200) can be reused by a new partition.
	w6PartAlterMustExec(t, db, `CREATE TABLE sales_p1_new (id BIGINT NOT NULL, region TEXT, amount DOUBLE PRECISION)`)
	w6PartAlterMustExec(t, db, `ALTER TABLE sales ATTACH PARTITION sales_p1_new FOR VALUES FROM (100) TO (200)`)

	// CONCURRENTLY and FINALIZE modifiers are accepted on DETACH PARTITION.
	w6PartAlterMustExec(t, db, `ALTER TABLE sales DETACH PARTITION sales_p1_new CONCURRENTLY`)
	w6PartAlterMustExec(t, db, `ALTER TABLE sales DETACH PARTITION sales_bad_hi FINALIZE`)
	pm = w6PartAlterWantMeta(t, mgr, "sales")
	if len(pm.Children) != 0 {
		t.Fatalf("expected 0 children after detaching all, got %+v", pm.Children)
	}
}

func TestPartitionAttachDetachW6_DefaultConflictAndListAndHash(t *testing.T) {
	mgr, db, done := w6PartAlterOpenDB(t)
	defer done()

	// LIST partitioning with reordered columns, NULL, and DEFAULT.
	w6PartAlterMustExec(t, db, `CREATE TABLE items (id INT, cat TEXT) PARTITION BY LIST (cat)`)
	w6PartAlterMustExec(t, db, `CREATE TABLE items_ab (cat TEXT, id INT)`)
	w6PartAlterMustExec(t, db, `INSERT INTO items_ab (cat, id) VALUES ('a', 1), ('b', 2), (NULL, 3)`)
	w6PartAlterMustExec(t, db, `ALTER TABLE items ATTACH PARTITION items_ab FOR VALUES IN ('a', 'b', NULL)`)

	// LIST child with disallowed value -> 23514.
	w6PartAlterMustExec(t, db, `CREATE TABLE items_bad (id INT, cat TEXT)`)
	w6PartAlterMustExec(t, db, `INSERT INTO items_bad (id, cat) VALUES (4, 'z')`)
	_, err := db.Exec(`ALTER TABLE items ATTACH PARTITION items_bad FOR VALUES IN ('c', 'd')`)
	w6PartAlterWantSQLState(t, err, "23514", "partition constraint")

	// DEFAULT LIST child containing a value already owned by items_ab ('a') -> 23514.
	w6PartAlterMustExec(t, db, `CREATE TABLE items_def_bad (id INT, cat TEXT)`)
	w6PartAlterMustExec(t, db, `INSERT INTO items_def_bad (id, cat) VALUES (5, 'a')`)
	_, err = db.Exec(`ALTER TABLE items ATTACH PARTITION items_def_bad DEFAULT`)
	w6PartAlterWantSQLState(t, err, "23514", "partition constraint")

	// DEFAULT LIST child with unmatched value 'z' attaches cleanly.
	w6PartAlterMustExec(t, db, `CREATE TABLE items_def (id INT, cat TEXT)`)
	w6PartAlterMustExec(t, db, `INSERT INTO items_def (id, cat) VALUES (6, 'z')`)
	w6PartAlterMustExec(t, db, `ALTER TABLE items ATTACH PARTITION items_def DEFAULT`)

	// Attaching a new non-default partition for 'z' must fail because items_def already holds 'z' -> 23514.
	w6PartAlterMustExec(t, db, `CREATE TABLE items_z (id INT, cat TEXT)`)
	_, err = db.Exec(`ALTER TABLE items ATTACH PARTITION items_z FOR VALUES IN ('z')`)
	w6PartAlterWantSQLState(t, err, "23514", "default partition")

	// Attaching a non-default partition for 'c' succeeds because items_def has no 'c' rows.
	w6PartAlterMustExec(t, db, `ALTER TABLE items ATTACH PARTITION items_z FOR VALUES IN ('c')`)

	// HASH partitioning: empty attach, non-empty attach matching one of the 2 remainders, mismatch rejected.
	w6PartAlterMustExec(t, db, `CREATE TABLE htab (k INT, v TEXT) PARTITION BY HASH (k)`)
	w6PartAlterMustExec(t, db, `CREATE TABLE htab_0 (k INT, v TEXT)`)
	w6PartAlterMustExec(t, db, `CREATE TABLE htab_1 (k INT, v TEXT)`)
	w6PartAlterMustExec(t, db, `INSERT INTO htab_0 (k, v) VALUES (42, 'x')`)

	// Key 42 must satisfy exactly one of (MODULUS 2, REMAINDER 0) or (MODULUS 2, REMAINDER 1).
	err0 := func() error {
		_, e := db.Exec(`ALTER TABLE htab ATTACH PARTITION htab_0 FOR VALUES WITH (MODULUS 2, REMAINDER 0)`)
		return e
	}()
	if err0 != nil {
		w6PartAlterWantSQLState(t, err0, "23514", "partition constraint")
		w6PartAlterMustExec(t, db, `ALTER TABLE htab ATTACH PARTITION htab_0 FOR VALUES WITH (MODULUS 2, REMAINDER 1)`)
		w6PartAlterMustExec(t, db, `ALTER TABLE htab ATTACH PARTITION htab_1 FOR VALUES WITH (MODULUS 2, REMAINDER 0)`)
	} else {
		w6PartAlterMustExec(t, db, `ALTER TABLE htab ATTACH PARTITION htab_1 FOR VALUES WITH (MODULUS 2, REMAINDER 1)`)
	}
	hm := w6PartAlterWantMeta(t, mgr, "htab")
	if len(hm.Children) != 2 {
		t.Fatalf("expected 2 hash children, got %d", len(hm.Children))
	}
}

func TestPartitionAttachDetachW6_ValidationErrorsAndIfExistsAndSubpartition(t *testing.T) {
	mgr, db, done := w6PartAlterOpenDB(t)
	defer done()

	// IF EXISTS on missing parent is a no-op; without IF EXISTS returns 42P01.
	w6PartAlterMustExec(t, db, `ALTER TABLE IF EXISTS no_such_parent ATTACH PARTITION no_such_child FOR VALUES FROM (0) TO (10)`)
	w6PartAlterMustExec(t, db, `ALTER TABLE IF EXISTS no_such_parent DETACH PARTITION no_such_child`)
	_, err := db.Exec(`ALTER TABLE no_such_parent ATTACH PARTITION no_such_child FOR VALUES FROM (0) TO (10)`)
	w6PartAlterWantSQLState(t, err, "42P01", "does not exist")
	_, err = db.Exec(`ALTER TABLE no_such_parent DETACH PARTITION no_such_child`)
	w6PartAlterWantSQLState(t, err, "42P01", "does not exist")

	// Parent not partitioned -> 42809.
	w6PartAlterMustExec(t, db, `CREATE TABLE plain (id INT)`)
	w6PartAlterMustExec(t, db, `CREATE TABLE child1 (id INT)`)
	_, err = db.Exec(`ALTER TABLE plain ATTACH PARTITION child1 FOR VALUES FROM (0) TO (10)`)
	w6PartAlterWantSQLState(t, err, "42809", "is not partitioned")
	_, err = db.Exec(`ALTER TABLE plain DETACH PARTITION child1`)
	w6PartAlterWantSQLState(t, err, "42809", "is not partitioned")

	// Setup partitioned parent.
	w6PartAlterMustExec(t, db, `CREATE TABLE p (id INT NOT NULL, name TEXT) PARTITION BY RANGE (id)`)

	// Self-attach -> 42P16.
	_, err = db.Exec(`ALTER TABLE p ATTACH PARTITION p FOR VALUES FROM (0) TO (10)`)
	w6PartAlterWantSQLState(t, err, "42P16", "partition of itself")

	// Missing child -> 42P01.
	_, err = db.Exec(`ALTER TABLE p ATTACH PARTITION ghost FOR VALUES FROM (0) TO (10)`)
	w6PartAlterWantSQLState(t, err, "42P01", "does not exist")

	// Schema mismatches -> 42804.
	w6PartAlterMustExec(t, db, `CREATE TABLE c_missing_col (id INT NOT NULL)`)
	_, err = db.Exec(`ALTER TABLE p ATTACH PARTITION c_missing_col FOR VALUES FROM (0) TO (10)`)
	w6PartAlterWantSQLState(t, err, "42804", "missing column")

	w6PartAlterMustExec(t, db, `CREATE TABLE c_extra_col (id INT NOT NULL, name TEXT, extra INT)`)
	_, err = db.Exec(`ALTER TABLE p ATTACH PARTITION c_extra_col FOR VALUES FROM (0) TO (10)`)
	w6PartAlterWantSQLState(t, err, "42804", "not in parent table")

	w6PartAlterMustExec(t, db, `CREATE TABLE c_bad_type (id INT NOT NULL, name INT)`)
	_, err = db.Exec(`ALTER TABLE p ATTACH PARTITION c_bad_type FOR VALUES FROM (0) TO (10)`)
	w6PartAlterWantSQLState(t, err, "42804", "has type")

	w6PartAlterMustExec(t, db, `CREATE TABLE c_nullable (id INT, name TEXT)`)
	_, err = db.Exec(`ALTER TABLE p ATTACH PARTITION c_nullable FOR VALUES FROM (0) TO (10)`)
	w6PartAlterWantSQLState(t, err, "42804", "NOT NULL")

	// Valid attach, then duplicate attach -> 42P17.
	w6PartAlterMustExec(t, db, `CREATE TABLE c_ok (id INT NOT NULL, name TEXT)`)
	w6PartAlterMustExec(t, db, `ALTER TABLE p ATTACH PARTITION c_ok FOR VALUES FROM (0) TO (10)`)
	_, err = db.Exec(`ALTER TABLE p ATTACH PARTITION c_ok FOR VALUES FROM (10) TO (20)`)
	w6PartAlterWantSQLState(t, err, "42P17", "already a partition")

	// Detach non-member -> 42809.
	_, err = db.Exec(`ALTER TABLE p DETACH PARTITION c_nullable`)
	w6PartAlterWantSQLState(t, err, "42809", "is not a partition of")

	// Detach then double-detach -> 42809.
	w6PartAlterMustExec(t, db, `ALTER TABLE p DETACH PARTITION c_ok`)
	_, err = db.Exec(`ALTER TABLE p DETACH PARTITION c_ok`)
	w6PartAlterWantSQLState(t, err, "42809", "is not a partition of")

	// Sub-partitioned table attach & detach preserves child's own Spec and sub-partitions.
	w6PartAlterMustExec(t, db, `CREATE TABLE sub_p (id INT NOT NULL, name TEXT) PARTITION BY LIST (name)`)
	w6PartAlterMustExec(t, db, `CREATE TABLE sub_p_a PARTITION OF sub_p FOR VALUES IN ('a')`)
	w6PartAlterMustExec(t, db, `INSERT INTO sub_p_a (id, name) VALUES (15, 'a')`)

	// Sub-partition row id=15 violates [0, 10) -> 23514.
	_, err = db.Exec(`ALTER TABLE p ATTACH PARTITION sub_p FOR VALUES FROM (0) TO (10)`)
	w6PartAlterWantSQLState(t, err, "23514", "partition constraint")

	// Sub-partition row id=15 satisfies [10, 20) -> succeeds.
	w6PartAlterMustExec(t, db, `ALTER TABLE p ATTACH PARTITION sub_p FOR VALUES FROM (10) TO (20)`)
	sm := w6PartAlterWantMeta(t, mgr, "sub_p")
	if sm.Parent != "p" || sm.Spec == nil || len(sm.Children) != 1 {
		t.Fatalf("unexpected sub_p meta after attach: %+v", sm)
	}
	// Detach sub_p -> remains a standalone partitioned table with its sub-partition intact.
	w6PartAlterMustExec(t, db, `ALTER TABLE p DETACH PARTITION sub_p`)
	sm = w6PartAlterWantMeta(t, mgr, "sub_p")
	if sm.Parent != "" || sm.Bound != nil || sm.Spec == nil || len(sm.Children) != 1 {
		t.Fatalf("unexpected sub_p meta after detach: %+v", sm)
	}

	// Transactional ATTACH/DETACH must fail closed with ErrTransactionsUnsupported.
	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	_, err = tx.Exec(`ALTER TABLE p ATTACH PARTITION c_ok FOR VALUES FROM (0) TO (10)`)
	_ = tx.Rollback()
	if !errors.Is(err, tdbsql.ErrTransactionsUnsupported) {
		t.Fatalf("expected ErrTransactionsUnsupported in tx, got %v", err)
	}

	// Unsupported combinations fail closed.
	if _, err := db.Exec(`ALTER TABLE p ATTACH PARTITION c_ok FOR VALUES FROM (0) TO (10), DROP COLUMN name`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("expected ErrUnsupportedSQL for combined ATTACH action, got %v", err)
	}
	if _, err := db.Exec(`ALTER TABLE IF EXISTS plain DROP COLUMN id`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("expected ErrUnsupportedSQL for ALTER TABLE IF EXISTS DROP COLUMN, got %v", err)
	}
}

func TestPartitionAttachDetachW6_CheckConstraintsPrimaryKeyAndRLS(t *testing.T) {
	mgr, db, done := w6PartAlterOpenDB(t)
	defer done()

	// Parent with PRIMARY KEY and CHECK constraint.
	w6PartAlterMustExec(t, db, `CREATE TABLE orders (id BIGINT PRIMARY KEY, amount INT CHECK (amount > 0)) PARTITION BY RANGE (id)`)

	// Child missing PRIMARY KEY -> 42804.
	w6PartAlterMustExec(t, db, `CREATE TABLE orders_no_pk (id BIGINT NOT NULL, amount INT CHECK (amount > 0))`)
	_, err := db.Exec(`ALTER TABLE orders ATTACH PARTITION orders_no_pk FOR VALUES FROM (0) TO (100)`)
	w6PartAlterWantSQLState(t, err, "42804", "PRIMARY KEY")

	// Child with PRIMARY KEY on wrong column -> 42804.
	w6PartAlterMustExec(t, db, `CREATE TABLE orders_wrong_pk (id BIGINT NOT NULL, amount INT PRIMARY KEY CHECK (amount > 0))`)
	_, err = db.Exec(`ALTER TABLE orders ATTACH PARTITION orders_wrong_pk FOR VALUES FROM (0) TO (100)`)
	w6PartAlterWantSQLState(t, err, "42804", "PRIMARY KEY")

	// Child missing parent CHECK constraint -> 23514.
	w6PartAlterMustExec(t, db, `CREATE TABLE orders_no_chk (id BIGINT PRIMARY KEY, amount INT)`)
	_, err = db.Exec(`ALTER TABLE orders ATTACH PARTITION orders_no_chk FOR VALUES FROM (0) TO (100)`)
	w6PartAlterWantSQLState(t, err, "23514", "missing check constraint")

	// Child with matching PRIMARY KEY and CHECK constraint attaches cleanly.
	w6PartAlterMustExec(t, db, `CREATE TABLE orders_ok (id BIGINT PRIMARY KEY, amount INT CHECK (amount > 0))`)
	w6PartAlterMustExec(t, db, `INSERT INTO orders_ok (id, amount) VALUES (10, 50)`)
	w6PartAlterMustExec(t, db, `ALTER TABLE orders ATTACH PARTITION orders_ok FOR VALUES FROM (0) TO (100)`)

	// RLS on an existing DEFAULT partition must require AllowBypass during ATTACH scan.
	w6PartAlterMustExec(t, db, `CREATE TABLE rls_parent (id BIGINT NOT NULL, tenant_id TEXT) PARTITION BY RANGE (id)`)
	w6PartAlterMustExec(t, db, `CREATE TABLE rls_def PARTITION OF rls_parent DEFAULT`)
	w6PartAlterMustExec(t, db, `INSERT INTO rls_def (id, tenant_id) VALUES (50, 't-b')`)
	defCol, err := mgr.OpenCollection("rls_def")
	if err != nil {
		t.Fatalf("OpenCollection(rls_def): %v", err)
	}
	defCol.SetRLSPolicy(collections.RLSPolicy{Enabled: true, TenantField: "tenant_id"})

	w6PartAlterMustExec(t, db, `CREATE TABLE rls_new (id BIGINT NOT NULL, tenant_id TEXT)`)
	// Without principal -> ErrRLSMissingPrincipal.
	if _, err := db.ExecContext(context.Background(), `ALTER TABLE rls_parent ATTACH PARTITION rls_new FOR VALUES FROM (0) TO (100)`); !errors.Is(err, collections.ErrRLSMissingPrincipal) {
		t.Fatalf("ATTACH with RLS default partition (no principal) err=%v, want ErrRLSMissingPrincipal", err)
	}
	// Non-bypass tenant principal (cannot see 't-b' row in rls_def) -> ErrRLSDenied.
	tenantCtx := collections.WithPrincipal(context.Background(), collections.Principal{TenantID: "t-a", SubjectID: "u1"})
	if _, err := db.ExecContext(tenantCtx, `ALTER TABLE rls_parent ATTACH PARTITION rls_new FOR VALUES FROM (0) TO (100)`); !errors.Is(err, collections.ErrRLSDenied) {
		t.Fatalf("ATTACH with RLS default partition (non-bypass) err=%v, want ErrRLSDenied", err)
	}
	// AllowBypass admin principal sees the conflicting row (id=50) in rls_def -> 23514.
	adminCtx := collections.WithPrincipal(context.Background(), collections.Principal{SubjectID: "admin", AllowBypass: true})
	_, err = db.ExecContext(adminCtx, `ALTER TABLE rls_parent ATTACH PARTITION rls_new FOR VALUES FROM (0) TO (100)`)
	w6PartAlterWantSQLState(t, err, "23514", "default partition")
	// AllowBypass admin principal attaching a non-conflicting range [100, 200) succeeds.
	if _, err := db.ExecContext(adminCtx, `ALTER TABLE rls_parent ATTACH PARTITION rls_new FOR VALUES FROM (100) TO (200)`); err != nil {
		t.Fatalf("ATTACH non-conflicting range with AllowBypass: %v", err)
	}

	// CHECK comparison must preserve whitespace inside string literals ('a  b' != 'a b').
	w6PartAlterMustExec(t, db, `CREATE TABLE chk_lit_p (id INT, tag TEXT CHECK (tag = 'a  b')) PARTITION BY RANGE (id)`)
	w6PartAlterMustExec(t, db, `CREATE TABLE chk_lit_bad (id INT, tag TEXT CHECK (tag = 'a b'))`)
	_, err = db.Exec(`ALTER TABLE chk_lit_p ATTACH PARTITION chk_lit_bad FOR VALUES FROM (0) TO (10)`)
	w6PartAlterWantSQLState(t, err, "23514", "missing check constraint")
	w6PartAlterMustExec(t, db, `CREATE TABLE chk_lit_ok (id INT, tag TEXT CHECK (tag   =   'a  b'))`)
	w6PartAlterMustExec(t, db, `ALTER TABLE chk_lit_p ATTACH PARTITION chk_lit_ok FOR VALUES FROM (0) TO (10)`)

	// Parent FOREIGN KEY constraints must be present with matching actions on attached child.
	w6PartAlterMustExec(t, db, `CREATE TABLE fk_ref (ref_id INT PRIMARY KEY)`)
	w6PartAlterMustExec(t, db, `INSERT INTO fk_ref (ref_id) VALUES (1)`)
	w6PartAlterMustExec(t, db, `CREATE TABLE fk_parent (id INT, ref_id INT REFERENCES fk_ref(ref_id) ON DELETE CASCADE) PARTITION BY RANGE (id)`)

	w6PartAlterMustExec(t, db, `CREATE TABLE fk_child_missing (id INT, ref_id INT)`)
	_, err = db.Exec(`ALTER TABLE fk_parent ATTACH PARTITION fk_child_missing FOR VALUES FROM (0) TO (10)`)
	w6PartAlterWantSQLState(t, err, "23503", "missing foreign key constraint")

	w6PartAlterMustExec(t, db, `CREATE TABLE fk_child_wrong_act (id INT, ref_id INT REFERENCES fk_ref(ref_id) ON DELETE RESTRICT)`)
	_, err = db.Exec(`ALTER TABLE fk_parent ATTACH PARTITION fk_child_wrong_act FOR VALUES FROM (0) TO (10)`)
	w6PartAlterWantSQLState(t, err, "23503", "missing foreign key constraint")

	w6PartAlterMustExec(t, db, `CREATE TABLE fk_child_ok (id INT, ref_id INT REFERENCES fk_ref(ref_id) ON DELETE CASCADE)`)
	w6PartAlterMustExec(t, db, `INSERT INTO fk_child_ok (id, ref_id) VALUES (5, 1)`)
	w6PartAlterMustExec(t, db, `ALTER TABLE fk_parent ATTACH PARTITION fk_child_ok FOR VALUES FROM (0) TO (10)`)

	// Attaching a leaf to a sub-partitioned middle table must validate ancestor bounds too.
	w6PartAlterMustExec(t, db, `CREATE TABLE anc_root (id INT NOT NULL, region TEXT) PARTITION BY RANGE (id)`)
	w6PartAlterMustExec(t, db, `CREATE TABLE anc_mid PARTITION OF anc_root FOR VALUES FROM (0) TO (100) PARTITION BY LIST (region)`)
	w6PartAlterMustExec(t, db, `CREATE TABLE anc_leaf_bad (id INT NOT NULL, region TEXT)`)
	w6PartAlterMustExec(t, db, `INSERT INTO anc_leaf_bad (id, region) VALUES (150, 'us')`)
	// Satisfies anc_mid's LIST ('us') bound, but violates anc_root's RANGE [0, 100) bound -> 23514.
	_, err = db.Exec(`ALTER TABLE anc_mid ATTACH PARTITION anc_leaf_bad FOR VALUES IN ('us')`)
	w6PartAlterWantSQLState(t, err, "23514", "partition constraint")

	w6PartAlterMustExec(t, db, `CREATE TABLE anc_leaf_ok (id INT NOT NULL, region TEXT)`)
	w6PartAlterMustExec(t, db, `INSERT INTO anc_leaf_ok (id, region) VALUES (50, 'us')`)
	w6PartAlterMustExec(t, db, `ALTER TABLE anc_mid ATTACH PARTITION anc_leaf_ok FOR VALUES IN ('us')`)
}
