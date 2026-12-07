package sql_test

import (
	"context"
	stdsql "database/sql"
	"errors"
	"sync"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func openNativeSQLTestManager(t testing.TB) (*collections.CollectionManager, func()) {
	t.Helper()
	opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, t.TempDir())
	opts.MemtableMode = "cow_btree"
	opts.COWMemtableLimits = treedb.StandaloneCOWMemtableLimits()
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	owner, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("open native owner: %v", err)
	}
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		_ = owner.Close()
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := collections.NewCollectionManager(backend)
	return mgr, func() {
		_ = mgr.Close()
		_ = owner.Close()
	}
}

func TestSQLTxnDDL_CreateTableRollbackAndCommit(t *testing.T) {
	engines := []struct {
		name      string
		createSQL string
		insertSQL string
		selectSQL string
	}{
		{
			name:      "row",
			createSQL: `CREATE TABLE mig_users (id BIGINT PRIMARY KEY, name TEXT NOT NULL) ENGINE = row`,
			insertSQL: `INSERT INTO mig_users (id, name) VALUES (1, 'alice'), (2, 'bob')`,
			selectSQL: `SELECT id, name FROM mig_users ORDER BY id`,
		},
		{
			name:      "json",
			createSQL: `CREATE TABLE mig_users (id BIGINT, name TEXT) ENGINE = document WITH (document_format = 'json')`,
			insertSQL: `INSERT INTO mig_users (_id, id, name) VALUES ('1', 1, 'alice'), ('2', 2, 'bob')`,
			selectSQL: `SELECT id, name FROM mig_users ORDER BY id`,
		},
	}

	for _, eng := range engines {
		t.Run(eng.name, func(t *testing.T) {
			mgr, cleanup := openNativeSQLTestManager(t)
			defer cleanup()
			db := tdbsql.OpenDB(mgr)
			defer func() { _ = db.Close() }()

			// 1. CREATE TABLE + INSERT + SELECT (RYOW) + ROLLBACK -> zero catalog entry left.
			tx, err := db.Begin()
			if err != nil {
				t.Fatalf("begin rollback tx: %v", err)
			}
			if _, err := tx.Exec(eng.createSQL); err != nil {
				t.Fatalf("CREATE TABLE in tx: %v", err)
			}
			if _, err := tx.Exec(eng.insertSQL); err != nil {
				t.Fatalf("INSERT into newly created table in tx: %v", err)
			}
			// RYOW inside tx must see both rows.
			rows, err := tx.Query(eng.selectSQL)
			if err != nil {
				t.Fatalf("SELECT in tx: %v", err)
			}
			var gotNames []string
			for rows.Next() {
				var id int64
				var name string
				if err := rows.Scan(&id, &name); err != nil {
					t.Fatalf("scan in tx: %v", err)
				}
				gotNames = append(gotNames, name)
			}
			_ = rows.Close()
			if len(gotNames) != 2 || gotNames[0] != "alice" || gotNames[1] != "bob" {
				t.Fatalf("RYOW rows = %v, want [alice bob]", gotNames)
			}
			// Another connection outside the tx must NOT see the uncommitted table.
			if _, err := db.Query(`SELECT * FROM mig_users`); !errors.Is(err, collections.ErrCollectionNotFound) {
				t.Fatalf("uncommitted table visible outside tx: err=%v, want ErrCollectionNotFound", err)
			}
			if err := tx.Rollback(); err != nil {
				t.Fatalf("rollback: %v", err)
			}
			if _, err := mgr.OpenCollection("mig_users"); !errors.Is(err, collections.ErrCollectionNotFound) {
				t.Fatalf("table still exists after ROLLBACK: err=%v", err)
			}
			if tables := queryShowTables(t, db); len(tables) != 0 {
				t.Fatalf("SHOW TABLES after ROLLBACK = %v, want empty", tables)
			}

			// 2. CREATE TABLE + INSERT + UPDATE + DELETE + COMMIT -> published atomically.
			tx2, err := db.Begin()
			if err != nil {
				t.Fatalf("begin commit tx: %v", err)
			}
			if _, err := tx2.Exec(eng.createSQL); err != nil {
				t.Fatalf("CREATE TABLE in tx2: %v", err)
			}
			if _, err := tx2.Exec(eng.insertSQL); err != nil {
				t.Fatalf("INSERT in tx2: %v", err)
			}
			if _, err := tx2.Exec(`UPDATE mig_users SET name = 'alicia' WHERE id = 1`); err != nil {
				t.Fatalf("UPDATE in tx2: %v", err)
			}
			if _, err := tx2.Exec(`DELETE FROM mig_users WHERE id = 2`); err != nil {
				t.Fatalf("DELETE in tx2: %v", err)
			}
			if err := tx2.Commit(); err != nil {
				t.Fatalf("commit tx2: %v", err)
			}

			// Subsequent session must see mig_users and its updated row.
			var id int64
			var name string
			if err := db.QueryRow(eng.selectSQL).Scan(&id, &name); err != nil {
				t.Fatalf("SELECT after commit: %v", err)
			}
			if id != 1 || name != "alicia" {
				t.Fatalf("after commit got (%d, %q), want (1, alicia)", id, name)
			}
		})
	}
}

func TestSQLTxnDDL_DropTableRollbackAndCommit(t *testing.T) {
	engines := []struct {
		name      string
		createSQL string
		insertSQL string
	}{
		{
			name:      "row",
			createSQL: `CREATE TABLE drop_me (id BIGINT PRIMARY KEY, val TEXT) ENGINE = row`,
			insertSQL: `INSERT INTO drop_me (id, val) VALUES (1, 'keep')`,
		},
		{
			name:      "json",
			createSQL: `CREATE TABLE drop_me (id BIGINT, val TEXT) ENGINE = document WITH (document_format = 'json')`,
			insertSQL: `INSERT INTO drop_me (_id, id, val) VALUES ('1', 1, 'keep')`,
		},
	}

	for _, eng := range engines {
		t.Run(eng.name, func(t *testing.T) {
			mgr, cleanup := openNativeSQLTestManager(t)
			defer cleanup()
			db := tdbsql.OpenDB(mgr)
			defer func() { _ = db.Close() }()

			if _, err := db.Exec(eng.createSQL); err != nil {
				t.Fatalf("seed create: %v", err)
			}
			if _, err := db.Exec(eng.insertSQL); err != nil {
				t.Fatalf("seed insert: %v", err)
			}

			// DROP TABLE + ROLLBACK preserves table and rows.
			tx, err := db.Begin()
			if err != nil {
				t.Fatalf("begin: %v", err)
			}
			if _, err := tx.Exec(`DROP TABLE drop_me`); err != nil {
				t.Fatalf("DROP TABLE in tx: %v", err)
			}
			if _, err := tx.Query(`SELECT * FROM drop_me`); !errors.Is(err, collections.ErrCollectionNotFound) {
				t.Fatalf("SELECT after DROP TABLE in tx: err=%v, want ErrCollectionNotFound", err)
			}
			// Outside session still sees drop_me before COMMIT.
			var v string
			if err := db.QueryRow(`SELECT val FROM drop_me WHERE id = 1`).Scan(&v); err != nil || v != "keep" {
				t.Fatalf("outside SELECT during uncommitted DROP: got (%q, %v), want (keep, nil)", v, err)
			}
			if err := tx.Rollback(); err != nil {
				t.Fatalf("rollback: %v", err)
			}
			if err := db.QueryRow(`SELECT val FROM drop_me WHERE id = 1`).Scan(&v); err != nil || v != "keep" {
				t.Fatalf("after ROLLBACK of DROP TABLE: got (%q, %v), want (keep, nil)", v, err)
			}

			// DROP TABLE + COMMIT removes table.
			tx2, err := db.Begin()
			if err != nil {
				t.Fatalf("begin tx2: %v", err)
			}
			if _, err := tx2.Exec(`DROP TABLE drop_me`); err != nil {
				t.Fatalf("DROP TABLE in tx2: %v", err)
			}
			if err := tx2.Commit(); err != nil {
				t.Fatalf("commit tx2: %v", err)
			}
			if _, err := mgr.OpenCollection("drop_me"); !errors.Is(err, collections.ErrCollectionNotFound) {
				t.Fatalf("table still exists after committed DROP TABLE: err=%v", err)
			}
		})
	}
}

func TestSQLTxnDDL_AlterTableRollbackAndCommit(t *testing.T) {
	engines := []struct {
		name       string
		createSQL  string
		insert1SQL string
		insert2SQL string
	}{
		{
			name:       "row",
			createSQL:  `CREATE TABLE alt_tbl (id BIGINT PRIMARY KEY, name TEXT) ENGINE = row`,
			insert1SQL: `INSERT INTO alt_tbl (id, name) VALUES (1, 'one')`,
			insert2SQL: `INSERT INTO alt_tbl (id, name, note) VALUES (2, 'two', 'added')`,
		},
		{
			name:       "json",
			createSQL:  `CREATE TABLE alt_tbl (id BIGINT, name TEXT) ENGINE = document WITH (document_format = 'json')`,
			insert1SQL: `INSERT INTO alt_tbl (_id, id, name) VALUES ('1', 1, 'one')`,
			insert2SQL: `INSERT INTO alt_tbl (_id, id, name, note) VALUES ('2', 2, 'two', 'added')`,
		},
	}

	for _, eng := range engines {
		t.Run(eng.name, func(t *testing.T) {
			mgr, cleanup := openNativeSQLTestManager(t)
			defer cleanup()
			db := tdbsql.OpenDB(mgr)
			defer func() { _ = db.Close() }()

			if _, err := db.Exec(eng.createSQL); err != nil {
				t.Fatalf("seed create: %v", err)
			}
			if _, err := db.Exec(eng.insert1SQL); err != nil {
				t.Fatalf("seed insert: %v", err)
			}

			// ALTER TABLE ADD COLUMN + INSERT + RYOW SELECT + ROLLBACK.
			tx, err := db.Begin()
			if err != nil {
				t.Fatalf("begin: %v", err)
			}
			if _, err := tx.Exec(`ALTER TABLE alt_tbl ADD COLUMN note TEXT NULL`); err != nil {
				t.Fatalf("ALTER TABLE ADD COLUMN in tx: %v", err)
			}
			if _, err := tx.Exec(eng.insert2SQL); err != nil {
				t.Fatalf("INSERT with new column in tx: %v", err)
			}
			var cnt int64
			if err := tx.QueryRow(`SELECT COUNT(*) FROM alt_tbl WHERE note = 'added'`).Scan(&cnt); err != nil || cnt != 1 {
				t.Fatalf("RYOW SELECT on added column: got (%d, %v), want (1, nil)", cnt, err)
			}
			if err := tx.Rollback(); err != nil {
				t.Fatalf("rollback: %v", err)
			}

			// Verify schema and rows reverted after ROLLBACK.
			col, err := mgr.OpenCollection("alt_tbl")
			if err != nil {
				t.Fatalf("open alt_tbl: %v", err)
			}
			for _, dc := range tdbsql.DeclaredSchemaColumns(col.Meta()) {
				if dc == "note" {
					t.Fatalf("column 'note' persisted after ROLLBACK")
				}
			}
			if err := db.QueryRow(`SELECT COUNT(*) FROM alt_tbl`).Scan(&cnt); err != nil || cnt != 1 {
				t.Fatalf("row count after ROLLBACK = (%d, %v), want (1, nil)", cnt, err)
			}

			// ALTER TABLE ADD COLUMN + INSERT + COMMIT.
			tx2, err := db.Begin()
			if err != nil {
				t.Fatalf("begin tx2: %v", err)
			}
			if _, err := tx2.Exec(`ALTER TABLE alt_tbl ADD COLUMN note TEXT NULL`); err != nil {
				t.Fatalf("ALTER TABLE ADD COLUMN in tx2: %v", err)
			}
			if _, err := tx2.Exec(eng.insert2SQL); err != nil {
				t.Fatalf("INSERT with new column in tx2: %v", err)
			}
			if err := tx2.Commit(); err != nil {
				t.Fatalf("commit tx2: %v", err)
			}

			var note1 stdsql.NullString
			if err := db.QueryRow(`SELECT note FROM alt_tbl WHERE id = 1`).Scan(&note1); err != nil || note1.Valid {
				t.Fatalf("row 1 note after COMMIT = (%+v, %v), want NULL", note1, err)
			}
			var note2 stdsql.NullString
			if err := db.QueryRow(`SELECT note FROM alt_tbl WHERE id = 2`).Scan(&note2); err != nil || !note2.Valid || note2.String != "added" {
				t.Fatalf("row 2 note after COMMIT = (%+v, %v), want 'added'", note2, err)
			}
		})
	}
}

func TestSQLTxnDDL_CreateAndDropIndexRollbackAndCommit(t *testing.T) {
	engines := []struct {
		name      string
		createSQL string
		insertSQL string
	}{
		{
			name:      "row",
			createSQL: `CREATE TABLE idx_tbl (id BIGINT PRIMARY KEY, email TEXT) ENGINE = row`,
			insertSQL: `INSERT INTO idx_tbl (id, email) VALUES (1, 'a@example.com')`,
		},
		{
			name:      "json",
			createSQL: `CREATE TABLE idx_tbl (id BIGINT, email TEXT) ENGINE = document WITH (document_format = 'json')`,
			insertSQL: `INSERT INTO idx_tbl (_id, id, email) VALUES ('1', 1, 'a@example.com')`,
		},
	}

	for _, eng := range engines {
		t.Run(eng.name, func(t *testing.T) {
			mgr, cleanup := openNativeSQLTestManager(t)
			defer cleanup()
			db := tdbsql.OpenDB(mgr)
			defer func() { _ = db.Close() }()

			if _, err := db.Exec(eng.createSQL); err != nil {
				t.Fatalf("seed create: %v", err)
			}
			if _, err := db.Exec(eng.insertSQL); err != nil {
				t.Fatalf("seed insert: %v", err)
			}

			// CREATE INDEX + ROLLBACK -> no index exists.
			tx, err := db.Begin()
			if err != nil {
				t.Fatalf("begin: %v", err)
			}
			if _, err := tx.Exec(`CREATE INDEX idx_email ON idx_tbl (email)`); err != nil {
				t.Fatalf("CREATE INDEX in tx: %v", err)
			}
			if err := tx.Rollback(); err != nil {
				t.Fatalf("rollback: %v", err)
			}
			col, err := mgr.OpenCollection("idx_tbl")
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			if len(col.Meta().Indexes) != 0 {
				t.Fatalf("indexes after ROLLBACK = %+v, want empty", col.Meta().Indexes)
			}

			// CREATE INDEX + COMMIT -> index persists.
			tx2, err := db.Begin()
			if err != nil {
				t.Fatalf("begin tx2: %v", err)
			}
			if _, err := tx2.Exec(`CREATE UNIQUE INDEX idx_email ON idx_tbl (email)`); err != nil {
				t.Fatalf("CREATE UNIQUE INDEX in tx2: %v", err)
			}
			if err := tx2.Commit(); err != nil {
				t.Fatalf("commit tx2: %v", err)
			}
			col, _ = mgr.OpenCollection("idx_tbl")
			if len(col.Meta().Indexes) != 1 || col.Meta().Indexes[0].Name != "idx_email" {
				t.Fatalf("indexes after COMMIT = %+v, want [idx_email]", col.Meta().Indexes)
			}

			// DROP INDEX + ROLLBACK -> index restored.
			tx3, err := db.Begin()
			if err != nil {
				t.Fatalf("begin tx3: %v", err)
			}
			if _, err := tx3.Exec(`DROP INDEX idx_email ON idx_tbl`); err != nil {
				t.Fatalf("DROP INDEX in tx3: %v", err)
			}
			if err := tx3.Rollback(); err != nil {
				t.Fatalf("rollback tx3: %v", err)
			}
			col, _ = mgr.OpenCollection("idx_tbl")
			if len(col.Meta().Indexes) != 1 || col.Meta().Indexes[0].Name != "idx_email" {
				t.Fatalf("indexes after ROLLBACK of DROP INDEX = %+v, want [idx_email]", col.Meta().Indexes)
			}

			// DROP INDEX + COMMIT -> index removed.
			tx4, err := db.Begin()
			if err != nil {
				t.Fatalf("begin tx4: %v", err)
			}
			if _, err := tx4.Exec(`DROP INDEX idx_email ON idx_tbl`); err != nil {
				t.Fatalf("DROP INDEX in tx4: %v", err)
			}
			if err := tx4.Commit(); err != nil {
				t.Fatalf("commit tx4: %v", err)
			}
			col, _ = mgr.OpenCollection("idx_tbl")
			if len(col.Meta().Indexes) != 0 {
				t.Fatalf("indexes after COMMIT of DROP INDEX = %+v, want empty", col.Meta().Indexes)
			}
		})
	}
}

func TestSQLTxnDDL_Savepoints(t *testing.T) {
	mgr, cleanup := openNativeSQLTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE keep_tbl (id BIGINT PRIMARY KEY, v TEXT) ENGINE = row`); err != nil {
		t.Fatalf("seed create: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO keep_tbl (id, v) VALUES (1, 'orig')`); err != nil {
		t.Fatalf("seed insert: %v", err)
	}

	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := tx.Exec(`CREATE TABLE t1 (id BIGINT PRIMARY KEY, v TEXT) ENGINE = row`); err != nil {
		t.Fatalf("create t1: %v", err)
	}
	if _, err := tx.Exec(`INSERT INTO t1 (id, v) VALUES (1, 't1_val')`); err != nil {
		t.Fatalf("insert t1: %v", err)
	}
	if _, err := tx.Exec(`SAVEPOINT sp1`); err != nil {
		t.Fatalf("savepoint sp1: %v", err)
	}
	if _, err := tx.Exec(`CREATE TABLE t2 (id BIGINT PRIMARY KEY, v TEXT) ENGINE = row`); err != nil {
		t.Fatalf("create t2: %v", err)
	}
	if _, err := tx.Exec(`INSERT INTO t2 (id, v) VALUES (2, 't2_val')`); err != nil {
		t.Fatalf("insert t2: %v", err)
	}
	if _, err := tx.Exec(`DROP TABLE keep_tbl`); err != nil {
		t.Fatalf("drop keep_tbl: %v", err)
	}
	if _, err := tx.Exec(`ROLLBACK TO SAVEPOINT sp1`); err != nil {
		t.Fatalf("rollback to sp1: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}

	// t1 must exist with its row.
	var v string
	if err := db.QueryRow(`SELECT v FROM t1 WHERE id = 1`).Scan(&v); err != nil || v != "t1_val" {
		t.Fatalf("t1 after commit: got (%q, %v), want (t1_val, nil)", v, err)
	}
	// t2 must NOT exist.
	if _, err := mgr.OpenCollection("t2"); !errors.Is(err, collections.ErrCollectionNotFound) {
		t.Fatalf("t2 exists after ROLLBACK TO SAVEPOINT: err=%v", err)
	}
	// keep_tbl must still exist with its original row.
	if err := db.QueryRow(`SELECT v FROM keep_tbl WHERE id = 1`).Scan(&v); err != nil || v != "orig" {
		t.Fatalf("keep_tbl after commit: got (%q, %v), want (orig, nil)", v, err)
	}
}

func TestSQLTxnDDL_ReadOnlyRejectsDDL(t *testing.T) {
	mgr, cleanup := openNativeSQLTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE ro_tbl (id BIGINT PRIMARY KEY, v TEXT) ENGINE = row`); err != nil {
		t.Fatalf("seed create: %v", err)
	}
	if _, err := db.Exec(`CREATE INDEX idx_v ON ro_tbl (v)`); err != nil {
		t.Fatalf("seed index: %v", err)
	}

	tx, err := db.BeginTx(context.Background(), &stdsql.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatalf("begin read only: %v", err)
	}
	defer func() { _ = tx.Rollback() }()

	ddlStmts := []string{
		`CREATE TABLE ro_new (id BIGINT PRIMARY KEY) ENGINE = row`,
		`DROP TABLE ro_tbl`,
		`ALTER TABLE ro_tbl ADD COLUMN extra TEXT NULL`,
		`CREATE INDEX idx_v2 ON ro_tbl (v)`,
		`DROP INDEX idx_v ON ro_tbl`,
	}
	for _, q := range ddlStmts {
		if _, err := tx.Exec(q); !errors.Is(err, tdbsql.ErrReadOnlyTransaction) {
			t.Fatalf("%q in READ ONLY tx: got err=%v, want ErrReadOnlyTransaction", q, err)
		}
	}
}

func TestSQLTxnDDL_ConcurrentIsolation(t *testing.T) {
	mgr, cleanup := openNativeSQLTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE shared_tbl (id BIGINT PRIMARY KEY, v TEXT) ENGINE = row`); err != nil {
		t.Fatalf("seed create: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO shared_tbl (id, v) VALUES (1, 'init')`); err != nil {
		t.Fatalf("seed insert: %v", err)
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < 5; i++ {
				tx, err := db.Begin()
				if err != nil {
					errCh <- err
					return
				}
				tbl := "conc_tbl_" + string(rune('a'+worker))
				if _, err := tx.Exec(`CREATE TABLE ` + tbl + ` (id BIGINT PRIMARY KEY, v TEXT) ENGINE = row`); err != nil {
					_ = tx.Rollback()
					errCh <- err
					return
				}
				if _, err := tx.Exec(`INSERT INTO ` + tbl + ` (id, v) VALUES (1, 'ok')`); err != nil {
					_ = tx.Rollback()
					errCh <- err
					return
				}
				if i%2 == 0 {
					if err := tx.Rollback(); err != nil {
						errCh <- err
						return
					}
				} else {
					if err := tx.Commit(); err != nil {
						errCh <- err
						return
					}
					if _, err := db.Exec(`DROP TABLE IF EXISTS ` + tbl); err != nil {
						errCh <- err
						return
					}
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent txn DDL error: %v", err)
	}
}

func TestSQLTxnDDL_CreateTableInsertOnConflict(t *testing.T) {
	mgr, cleanup := openNativeSQLTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	if _, err := tx.Exec(`CREATE TABLE upsert_new (id BIGINT PRIMARY KEY, v TEXT) ENGINE = row`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := tx.Exec(`INSERT INTO upsert_new (id, v) VALUES (1, 'first')`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("initial INSERT: %v", err)
	}
	var retID int64
	var retV string
	if err := tx.QueryRow(`INSERT INTO upsert_new (id, v) VALUES (1, 'updated') ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v RETURNING id, v`).Scan(&retID, &retV); err != nil {
		_ = tx.Rollback()
		t.Fatalf("INSERT ON CONFLICT DO UPDATE RETURNING: %v", err)
	}
	if retID != 1 || retV != "updated" {
		_ = tx.Rollback()
		t.Fatalf("RETURNING got (%d, %q), want (1, %q)", retID, retV, "updated")
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	var gotV string
	if err := db.QueryRow(`SELECT v FROM upsert_new WHERE id = 1`).Scan(&gotV); err != nil {
		t.Fatalf("post-commit SELECT: %v", err)
	}
	if gotV != "updated" {
		t.Fatalf("post-commit v=%q, want %q", gotV, "updated")
	}
}

func TestSQLTxnDDL_DropRecreateDifferentSchemaAndSavepointRollback(t *testing.T) {
	mgr, cleanup := openNativeSQLTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE recreate_tbl (id BIGINT PRIMARY KEY, v TEXT) ENGINE = row`); err != nil {
		t.Fatalf("seed create: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO recreate_tbl (id, v) VALUES (1, 'orig')`); err != nil {
		t.Fatalf("seed insert: %v", err)
	}

	// Part 1: DROP + CREATE with different schema + INSERT + SELECT (direct & extended) + ROLLBACK.
	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin 1: %v", err)
	}
	if _, err := tx.Exec(`DROP TABLE recreate_tbl`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("DROP TABLE: %v", err)
	}
	if _, err := tx.Exec(`CREATE TABLE recreate_tbl (id BIGINT PRIMARY KEY, score BIGINT, tag TEXT) ENGINE = row`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("CREATE TABLE recreate: %v", err)
	}
	if _, err := tx.Exec(`INSERT INTO recreate_tbl (id, score, tag) VALUES (1, 99, 'fresh')`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("INSERT recreated: %v", err)
	}
	var gotScore int64
	var gotTag string
	if err := tx.QueryRow(`SELECT score, tag FROM recreate_tbl WHERE id = 1`).Scan(&gotScore, &gotTag); err != nil {
		_ = tx.Rollback()
		t.Fatalf("direct SELECT recreated: %v", err)
	}
	if gotScore != 99 || gotTag != "fresh" {
		_ = tx.Rollback()
		t.Fatalf("direct SELECT got (%d, %q), want (99, %q)", gotScore, gotTag, "fresh")
	}
	if err := tx.QueryRow(`WITH c AS (SELECT id, score, tag FROM recreate_tbl) SELECT score, tag FROM c WHERE id = 1`).Scan(&gotScore, &gotTag); err != nil {
		_ = tx.Rollback()
		t.Fatalf("extended SELECT recreated: %v", err)
	}
	if gotScore != 99 || gotTag != "fresh" {
		_ = tx.Rollback()
		t.Fatalf("extended SELECT got (%d, %q), want (99, %q)", gotScore, gotTag, "fresh")
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("Rollback 1: %v", err)
	}

	var origV string
	if err := db.QueryRow(`SELECT v FROM recreate_tbl WHERE id = 1`).Scan(&origV); err != nil {
		t.Fatalf("post-rollback SELECT: %v", err)
	}
	if origV != "orig" {
		t.Fatalf("post-rollback v=%q, want %q", origV, "orig")
	}

	// Part 2: SAVEPOINT -> DROP -> CREATE -> INSERT(id=1) -> ROLLBACK TO SAVEPOINT -> UPDATE(id=1) -> COMMIT.
	tx2, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin 2: %v", err)
	}
	if _, err := tx2.Exec(`SAVEPOINT sp`); err != nil {
		_ = tx2.Rollback()
		t.Fatalf("SAVEPOINT: %v", err)
	}
	if _, err := tx2.Exec(`DROP TABLE recreate_tbl`); err != nil {
		_ = tx2.Rollback()
		t.Fatalf("DROP TABLE 2: %v", err)
	}
	if _, err := tx2.Exec(`CREATE TABLE recreate_tbl (id BIGINT PRIMARY KEY, score BIGINT) ENGINE = row`); err != nil {
		_ = tx2.Rollback()
		t.Fatalf("CREATE TABLE 2: %v", err)
	}
	if _, err := tx2.Exec(`INSERT INTO recreate_tbl (id, score) VALUES (1, 42)`); err != nil {
		_ = tx2.Rollback()
		t.Fatalf("INSERT 2: %v", err)
	}
	if _, err := tx2.Exec(`ROLLBACK TO SAVEPOINT sp`); err != nil {
		_ = tx2.Rollback()
		t.Fatalf("ROLLBACK TO SAVEPOINT: %v", err)
	}
	if _, err := tx2.Exec(`UPDATE recreate_tbl SET v = 'updated_after_sp' WHERE id = 1`); err != nil {
		_ = tx2.Rollback()
		t.Fatalf("UPDATE after savepoint rollback: %v", err)
	}
	if err := tx2.Commit(); err != nil {
		t.Fatalf("Commit 2: %v", err)
	}

	var updatedV string
	if err := db.QueryRow(`SELECT v FROM recreate_tbl WHERE id = 1`).Scan(&updatedV); err != nil {
		t.Fatalf("post-commit SELECT 2: %v", err)
	}
	if updatedV != "updated_after_sp" {
		t.Fatalf("post-commit v=%q, want %q", updatedV, "updated_after_sp")
	}
}

func TestSQLTxnDDL_CreateUniqueIndexThenInsertDuplicateFailsAtomically(t *testing.T) {
	mgr, cleanup := openNativeSQLTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE uniq_late_tbl (id BIGINT PRIMARY KEY, v TEXT) ENGINE = row`); err != nil {
		t.Fatalf("seed create: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO uniq_late_tbl (id, v) VALUES (1, 'dup')`); err != nil {
		t.Fatalf("seed insert: %v", err)
	}

	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	if _, err := tx.Exec(`CREATE UNIQUE INDEX idx_uniq_late_v ON uniq_late_tbl (v)`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("CREATE UNIQUE INDEX: %v", err)
	}
	if _, err := tx.Exec(`INSERT INTO uniq_late_tbl (id, v) VALUES (2, 'dup')`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("INSERT duplicate: %v", err)
	}
	if err := tx.Commit(); err == nil {
		t.Fatalf("expected Commit to fail due to duplicate value violating pending unique index")
	}

	// Verify atomicity: duplicate row (id=2) must NOT have been committed.
	var cnt int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM uniq_late_tbl`).Scan(&cnt); err != nil {
		t.Fatalf("post-failed-commit COUNT: %v", err)
	}
	if cnt != 1 {
		t.Fatalf("post-failed-commit row count=%d, want 1", cnt)
	}
}
