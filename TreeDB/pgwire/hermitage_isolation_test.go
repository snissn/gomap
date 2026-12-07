package pgwire

import (
	"fmt"
	"strings"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
)

func startNativeTestServer(tb testing.TB, cfg Config) *testEnv {
	tb.Helper()
	dir := tb.TempDir()
	opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, dir)
	opts.MemtableMode = "cow_btree"
	opts.COWMemtableLimits = treedb.StandaloneCOWMemtableLimits()
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	owner, err := treedb.Open(opts)
	if err != nil {
		tb.Fatalf("open native owner: %v", err)
	}
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		_ = owner.Close()
		tb.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := collections.NewCollectionManager(backend)
	srv := New(mgr, cfg)
	ln, err := srv.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = srv.Close()
		_ = mgr.Close()
		_ = owner.Close()
		tb.Fatalf("listen: %v", err)
	}
	done := make(chan error, 1)
	go func() {
		done <- srv.Serve(ln)
	}()
	tb.Cleanup(func() {
		_ = srv.Close()
		<-done
		_ = mgr.Close()
		_ = owner.Close()
	})
	return &testEnv{
		srv:     srv,
		mgr:     mgr,
		cleanup: owner.Close,
		addr:    ln.Addr().String(),
	}
}

func hermitageExec(c *pgClient, sql string) *PGError {
	return c.simpleQuery(sql).err
}

func hermitageScalar(t *testing.T, c *pgClient, sql string) (string, *PGError) {
	t.Helper()
	res := c.simpleQuery(sql)
	if res.err != nil {
		return "", res.err
	}
	if len(res.rows) == 0 || len(res.rows[0]) == 0 {
		return "", nil
	}
	if res.rows[0][0] == nil {
		return "<NULL>", nil
	}
	return string(res.rows[0][0]), nil
}

func isSerializationConflict(err *PGError) bool {
	if err == nil {
		return false
	}
	if err.Code == "40001" {
		return true
	}
	msg := strings.ToLower(err.Message)
	return strings.Contains(msg, "conflict") || strings.Contains(msg, "concurrent")
}

// TestPGWire_HermitageIsolationMatrix runs Martin Kleppmann's Hermitage
// (ept/hermitage) transaction isolation anomaly matrix over live pgwire
// sessions against TreeDB's Snapshot Isolation (REPEATABLE READ) MVCC engine.
//
// References: snissn/gomap#6633 (parent tracker #6638).
func TestPGWire_HermitageIsolationMatrix(t *testing.T) {
	for _, spec := range []struct {
		name      string
		ddl       string
		seedSQL   string
		insert3   string
		allow0A00 bool // ENGINE=row (template-v1) multi-doc txns tracked by #6632
	}{
		{
			name:    "json",
			ddl:     `CREATE TABLE hermitage WITH (document_format = 'json')`,
			seedSQL: `INSERT INTO hermitage (_id, id, v) VALUES ('1', '1', 10), ('2', '2', 20)`,
			insert3: `INSERT INTO hermitage (_id, id, v) VALUES ('3', '3', 10)`,
		},
		{
			name:      "row",
			ddl:       `CREATE TABLE hermitage (id TEXT PRIMARY KEY, v INT) ENGINE = row`,
			seedSQL:   `INSERT INTO hermitage (id, v) VALUES ('1', 10), ('2', 20)`,
			insert3:   `INSERT INTO hermitage (id, v) VALUES ('3', 10)`,
			allow0A00: false,
		},
	} {
		t.Run(spec.name, func(t *testing.T) {
			var env *testEnv
			if spec.name == "row" {
				env = startNativeTestServer(t, Config{})
			} else {
				env = startTestServer(t, Config{})
			}
			c1 := dialPG(t, "tcp", env.addr, false)
			defer c1.close()
			c2 := dialPG(t, "tcp", env.addr, false)
			defer c2.close()

			if err := hermitageExec(c1, spec.ddl); err != nil {
				t.Fatalf("CREATE TABLE (%s): %v", spec.name, err)
			}
			reset := func(t *testing.T) {
				t.Helper()
				_ = hermitageExec(c1, `ROLLBACK`)
				_ = hermitageExec(c2, `ROLLBACK`)
				if err := hermitageExec(c1, `DELETE FROM hermitage`); err != nil {
					t.Fatalf("DELETE reset: %v", err)
				}
				if err := hermitageExec(c1, spec.seedSQL); err != nil {
					t.Fatalf("seed: %v", err)
				}
			}

			// Probe whether this table format supports multi-document MVCC txns.
			reset(t)
			if err := hermitageExec(c1, `BEGIN`); err != nil {
				t.Fatalf("BEGIN: %v", err)
			}
			probeErr := hermitageExec(c1, `UPDATE hermitage SET v = 11 WHERE id = '1'`)
			_ = hermitageExec(c1, `ROLLBACK`)
			if probeErr != nil {
				if spec.allow0A00 && probeErr.Code == "0A000" {
					t.Logf("%s table format currently fails closed on multi-doc MVCC txns with 0A000 (%s); skipping anomaly matrix until #6632 lands", spec.name, probeErr.Message)
					return
				}
				t.Fatalf("unexpected probe UPDATE error: %v", probeErr)
			}

			t.Run("G0_DirtyWrite", func(t *testing.T) {
				reset(t)
				if err := hermitageExec(c1, `BEGIN ISOLATION LEVEL REPEATABLE READ`); err != nil {
					t.Fatalf("c1 BEGIN: %v", err)
				}
				if err := hermitageExec(c2, `BEGIN ISOLATION LEVEL REPEATABLE READ`); err != nil {
					t.Fatalf("c2 BEGIN: %v", err)
				}
				if err := hermitageExec(c1, `UPDATE hermitage SET v = 11 WHERE id = '1'`); err != nil {
					t.Fatalf("c1 UPDATE 1: %v", err)
				}
				if err := hermitageExec(c2, `UPDATE hermitage SET v = 21 WHERE id = '1'`); err != nil && !isSerializationConflict(err) {
					t.Fatalf("c2 UPDATE 1 unexpected err: %v", err)
				}
				if err := hermitageExec(c2, `UPDATE hermitage SET v = 22 WHERE id = '2'`); err != nil && !isSerializationConflict(err) {
					t.Fatalf("c2 UPDATE 2 unexpected err: %v", err)
				}
				ec2 := hermitageExec(c2, `COMMIT`)
				if err := hermitageExec(c1, `UPDATE hermitage SET v = 12 WHERE id = '2'`); err != nil && !isSerializationConflict(err) {
					t.Fatalf("c1 UPDATE 2 unexpected err: %v", err)
				}
				ec1 := hermitageExec(c1, `COMMIT`)
				if ec1 == nil && ec2 == nil {
					t.Fatalf("G0 Dirty Write: both conflicting writers committed without conflict")
				}
				v1, err1 := hermitageScalar(t, c1, `SELECT v FROM hermitage WHERE id = '1'`)
				v2, err2 := hermitageScalar(t, c1, `SELECT v FROM hermitage WHERE id = '2'`)
				if err1 != nil || err2 != nil {
					t.Fatalf("verify SELECT: err1=%v err2=%v", err1, err2)
				}
				if (v1 == "11" && v2 == "22") || (v1 == "21" && v2 == "12") {
					t.Fatalf("G0 Dirty Write interleaved state observed: (%s, %s)", v1, v2)
				}
			})

			t.Run("G1a_AbortedRead", func(t *testing.T) {
				reset(t)
				if err := hermitageExec(c1, `BEGIN`); err != nil {
					t.Fatalf("c1 BEGIN: %v", err)
				}
				if err := hermitageExec(c2, `BEGIN`); err != nil {
					t.Fatalf("c2 BEGIN: %v", err)
				}
				if err := hermitageExec(c1, `UPDATE hermitage SET v = 101 WHERE id = '1'`); err != nil {
					t.Fatalf("c1 UPDATE: %v", err)
				}
				during, err := hermitageScalar(t, c2, `SELECT v FROM hermitage WHERE id = '1'`)
				if err != nil {
					t.Fatalf("c2 SELECT during: %v", err)
				}
				if err := hermitageExec(c1, `ROLLBACK`); err != nil {
					t.Fatalf("c1 ROLLBACK: %v", err)
				}
				after, err := hermitageScalar(t, c2, `SELECT v FROM hermitage WHERE id = '1'`)
				if err != nil {
					t.Fatalf("c2 SELECT after: %v", err)
				}
				if err := hermitageExec(c2, `COMMIT`); err != nil {
					t.Fatalf("c2 COMMIT: %v", err)
				}
				if during != "10" || after != "10" {
					t.Fatalf("G1a Aborted Read observed: during=%q after=%q want \"10\"", during, after)
				}
			})

			t.Run("G1b_IntermediateRead", func(t *testing.T) {
				reset(t)
				if err := hermitageExec(c1, `BEGIN`); err != nil {
					t.Fatalf("c1 BEGIN: %v", err)
				}
				if err := hermitageExec(c2, `BEGIN`); err != nil {
					t.Fatalf("c2 BEGIN: %v", err)
				}
				if err := hermitageExec(c1, `UPDATE hermitage SET v = 101 WHERE id = '1'`); err != nil {
					t.Fatalf("c1 UPDATE 1: %v", err)
				}
				during, err := hermitageScalar(t, c2, `SELECT v FROM hermitage WHERE id = '1'`)
				if err != nil {
					t.Fatalf("c2 SELECT during: %v", err)
				}
				if err := hermitageExec(c1, `UPDATE hermitage SET v = 102 WHERE id = '1'`); err != nil {
					t.Fatalf("c1 UPDATE 2: %v", err)
				}
				if err := hermitageExec(c1, `COMMIT`); err != nil {
					t.Fatalf("c1 COMMIT: %v", err)
				}
				afterCommit, err := hermitageScalar(t, c2, `SELECT v FROM hermitage WHERE id = '1'`)
				if err != nil {
					t.Fatalf("c2 SELECT after commit: %v", err)
				}
				if err := hermitageExec(c2, `COMMIT`); err != nil {
					t.Fatalf("c2 COMMIT: %v", err)
				}
				if during != "10" || afterCommit != "10" {
					t.Fatalf("G1b Intermediate Read / snapshot break: during=%q afterCommit=%q want \"10\"", during, afterCommit)
				}
			})

			t.Run("G1c_CircularInformationFlow", func(t *testing.T) {
				reset(t)
				if err := hermitageExec(c1, `BEGIN`); err != nil {
					t.Fatalf("c1 BEGIN: %v", err)
				}
				if err := hermitageExec(c2, `BEGIN`); err != nil {
					t.Fatalf("c2 BEGIN: %v", err)
				}
				if err := hermitageExec(c1, `UPDATE hermitage SET v = 11 WHERE id = '1'`); err != nil {
					t.Fatalf("c1 UPDATE: %v", err)
				}
				if err := hermitageExec(c2, `UPDATE hermitage SET v = 22 WHERE id = '2'`); err != nil {
					t.Fatalf("c2 UPDATE: %v", err)
				}
				c1Sees2, err := hermitageScalar(t, c1, `SELECT v FROM hermitage WHERE id = '2'`)
				if err != nil {
					t.Fatalf("c1 SELECT 2: %v", err)
				}
				c2Sees1, err := hermitageScalar(t, c2, `SELECT v FROM hermitage WHERE id = '1'`)
				if err != nil {
					t.Fatalf("c2 SELECT 1: %v", err)
				}
				if err := hermitageExec(c1, `COMMIT`); err != nil {
					t.Fatalf("c1 COMMIT: %v", err)
				}
				if err := hermitageExec(c2, `COMMIT`); err != nil {
					t.Fatalf("c2 COMMIT: %v", err)
				}
				if c1Sees2 != "20" || c2Sees1 != "10" {
					t.Fatalf("G1c Circular Information Flow: c1Sees2=%q (want 20) c2Sees1=%q (want 10)", c1Sees2, c2Sees1)
				}
			})

			t.Run("P4_LostUpdate", func(t *testing.T) {
				reset(t)
				if err := hermitageExec(c1, `BEGIN`); err != nil {
					t.Fatalf("c1 BEGIN: %v", err)
				}
				if err := hermitageExec(c2, `BEGIN`); err != nil {
					t.Fatalf("c2 BEGIN: %v", err)
				}
				if _, err := hermitageScalar(t, c1, `SELECT v FROM hermitage WHERE id = '1'`); err != nil {
					t.Fatalf("c1 SELECT: %v", err)
				}
				if _, err := hermitageScalar(t, c2, `SELECT v FROM hermitage WHERE id = '1'`); err != nil {
					t.Fatalf("c2 SELECT: %v", err)
				}
				if err := hermitageExec(c1, `UPDATE hermitage SET v = 11 WHERE id = '1'`); err != nil {
					t.Fatalf("c1 UPDATE: %v", err)
				}
				if err := hermitageExec(c2, `UPDATE hermitage SET v = 12 WHERE id = '1'`); err != nil {
					t.Fatalf("c2 UPDATE: %v", err)
				}
				if err := hermitageExec(c1, `COMMIT`); err != nil {
					t.Fatalf("c1 COMMIT: %v", err)
				}
				ec2 := hermitageExec(c2, `COMMIT`)
				if !isSerializationConflict(ec2) {
					t.Fatalf("P4 Lost Update: expected 40001 conflict on c2 COMMIT, got %v", ec2)
				}
				finalV, err := hermitageScalar(t, c1, `SELECT v FROM hermitage WHERE id = '1'`)
				if err != nil {
					t.Fatalf("verify SELECT: %v", err)
				}
				if finalV != "11" {
					t.Fatalf("P4 Lost Update: final v=%q want \"11\"", finalV)
				}
			})

			t.Run("G_single_ReadSkew", func(t *testing.T) {
				reset(t)
				if err := hermitageExec(c1, `BEGIN`); err != nil {
					t.Fatalf("c1 BEGIN: %v", err)
				}
				if err := hermitageExec(c2, `BEGIN`); err != nil {
					t.Fatalf("c2 BEGIN: %v", err)
				}
				r1, err := hermitageScalar(t, c1, `SELECT v FROM hermitage WHERE id = '1'`)
				if err != nil {
					t.Fatalf("c1 SELECT 1: %v", err)
				}
				if err := hermitageExec(c2, `UPDATE hermitage SET v = 11 WHERE id = '1'`); err != nil {
					t.Fatalf("c2 UPDATE 1: %v", err)
				}
				if err := hermitageExec(c2, `UPDATE hermitage SET v = 22 WHERE id = '2'`); err != nil {
					t.Fatalf("c2 UPDATE 2: %v", err)
				}
				if err := hermitageExec(c2, `COMMIT`); err != nil {
					t.Fatalf("c2 COMMIT: %v", err)
				}
				r2, err := hermitageScalar(t, c1, `SELECT v FROM hermitage WHERE id = '2'`)
				if err != nil {
					t.Fatalf("c1 SELECT 2: %v", err)
				}
				if err := hermitageExec(c1, `COMMIT`); err != nil {
					t.Fatalf("c1 COMMIT: %v", err)
				}
				if r1 != "10" || r2 != "20" {
					t.Fatalf("G-single Read Skew: r1=%q r2=%q want (\"10\", \"20\")", r1, r2)
				}
			})

			t.Run("G2_item_WriteSkew_SnapshotIsolationBoundary", func(t *testing.T) {
				reset(t)
				if err := hermitageExec(c1, `BEGIN ISOLATION LEVEL REPEATABLE READ`); err != nil {
					t.Fatalf("c1 BEGIN: %v", err)
				}
				if err := hermitageExec(c2, `BEGIN ISOLATION LEVEL REPEATABLE READ`); err != nil {
					t.Fatalf("c2 BEGIN: %v", err)
				}
				for _, q := range []string{`SELECT v FROM hermitage WHERE id = '1'`, `SELECT v FROM hermitage WHERE id = '2'`} {
					if _, err := hermitageScalar(t, c1, q); err != nil {
						t.Fatalf("c1 %s: %v", q, err)
					}
					if _, err := hermitageScalar(t, c2, q); err != nil {
						t.Fatalf("c2 %s: %v", q, err)
					}
				}
				if err := hermitageExec(c1, `UPDATE hermitage SET v = 0 WHERE id = '1'`); err != nil {
					t.Fatalf("c1 UPDATE: %v", err)
				}
				if err := hermitageExec(c2, `UPDATE hermitage SET v = 0 WHERE id = '2'`); err != nil {
					t.Fatalf("c2 UPDATE: %v", err)
				}
				ec1 := hermitageExec(c1, `COMMIT`)
				ec2 := hermitageExec(c2, `COMMIT`)
				// Under PostgreSQL REPEATABLE READ (Snapshot Isolation), disjoint-key
				// write skew is permitted (SSI would reject one with 40001).
				if ec1 != nil {
					t.Fatalf("c1 COMMIT failed unexpectedly: %v", ec1)
				}
				if ec2 != nil && !isSerializationConflict(ec2) {
					t.Fatalf("c2 COMMIT unexpected error: %v", ec2)
				}
			})

			t.Run("G2_PredicatePhantom", func(t *testing.T) {
				reset(t)
				if err := hermitageExec(c1, `BEGIN`); err != nil {
					t.Fatalf("c1 BEGIN: %v", err)
				}
				cnt1, err := hermitageScalar(t, c1, `SELECT COUNT(*) FROM hermitage WHERE v = 10`)
				if err != nil {
					t.Fatalf("c1 COUNT before: %v", err)
				}
				if err := hermitageExec(c2, `BEGIN`); err != nil {
					t.Fatalf("c2 BEGIN: %v", err)
				}
				if err := hermitageExec(c2, spec.insert3); err != nil {
					t.Fatalf("c2 INSERT: %v", err)
				}
				if err := hermitageExec(c2, `COMMIT`); err != nil {
					t.Fatalf("c2 COMMIT: %v", err)
				}
				cnt2, err := hermitageScalar(t, c1, `SELECT COUNT(*) FROM hermitage WHERE v = 10`)
				if err != nil {
					t.Fatalf("c1 COUNT after: %v", err)
				}
				if err := hermitageExec(c1, `COMMIT`); err != nil {
					t.Fatalf("c1 COMMIT: %v", err)
				}
				if cnt1 != "1" || cnt2 != "1" {
					t.Fatalf("G2 Predicate Phantom: count changed within snapshot: %q -> %q", cnt1, cnt2)
				}
			})

			t.Run("ReadOnly_And_UnsupportedIsolationLevels", func(t *testing.T) {
				reset(t)
				if err := hermitageExec(c1, `BEGIN READ ONLY`); err != nil {
					t.Fatalf("BEGIN READ ONLY: %v", err)
				}
				if err := hermitageExec(c1, `UPDATE hermitage SET v = 99 WHERE id = '1'`); err == nil || err.Code != SQLStateReadOnlySQLTransaction {
					t.Fatalf("UPDATE in READ ONLY txn: got %v, want SQLSTATE %s", err, SQLStateReadOnlySQLTransaction)
				}
				_ = hermitageExec(c1, `ROLLBACK`)

				for _, level := range []string{"READ UNCOMMITTED"} {
					err := hermitageExec(c1, fmt.Sprintf("BEGIN ISOLATION LEVEL %s", level))
					if err == nil || err.Code != "0A000" {
						t.Fatalf("BEGIN ISOLATION LEVEL %s: got %v, want fail-closed 0A000", level, err)
					}
				}
			})
		})
	}
}

// TestPGWire_HermitageReadCommitted verifies READ COMMITTED statement-level
// snapshot isolation over live pgwire sessions for both JSON and native row
// tables (snissn/gomap#6797).
func TestPGWire_HermitageReadCommitted(t *testing.T) {
	for _, spec := range []struct {
		name    string
		ddl     string
		seedSQL string
		insert3 string
		insert4 string
	}{
		{
			name:    "json",
			ddl:     `CREATE TABLE hermitage_rc WITH (document_format = 'json')`,
			seedSQL: `INSERT INTO hermitage_rc (_id, id, v) VALUES ('1', '1', 10), ('2', '2', 20)`,
			insert3: `INSERT INTO hermitage_rc (_id, id, v) VALUES ('3', '3', 10)`,
			insert4: `INSERT INTO hermitage_rc (_id, id, v) VALUES ('4', '4', 40)`,
		},
		{
			name:    "row",
			ddl:     `CREATE TABLE hermitage_rc (id TEXT PRIMARY KEY, v INT) ENGINE = row`,
			seedSQL: `INSERT INTO hermitage_rc (id, v) VALUES ('1', 10), ('2', 20)`,
			insert3: `INSERT INTO hermitage_rc (id, v) VALUES ('3', 10)`,
			insert4: `INSERT INTO hermitage_rc (id, v) VALUES ('4', 40)`,
		},
	} {
		t.Run(spec.name, func(t *testing.T) {
			var env *testEnv
			if spec.name == "row" {
				env = startNativeTestServer(t, Config{})
			} else {
				env = startTestServer(t, Config{})
			}
			c1 := dialPG(t, "tcp", env.addr, false)
			defer c1.close()
			c2 := dialPG(t, "tcp", env.addr, false)
			defer c2.close()

			if err := hermitageExec(c1, spec.ddl); err != nil {
				t.Fatalf("CREATE TABLE (%s): %v", spec.name, err)
			}
			reset := func(t *testing.T) {
				t.Helper()
				_ = hermitageExec(c1, `ROLLBACK`)
				_ = hermitageExec(c2, `ROLLBACK`)
				if err := hermitageExec(c1, `DELETE FROM hermitage_rc`); err != nil {
					t.Fatalf("DELETE reset: %v", err)
				}
				if err := hermitageExec(c1, spec.seedSQL); err != nil {
					t.Fatalf("seed: %v", err)
				}
			}

			t.Run("ShowTransactionIsolation_And_SetTransaction", func(t *testing.T) {
				reset(t)
				iso, err := hermitageScalar(t, c1, `SHOW transaction_isolation`)
				if err != nil || iso != "repeatable read" {
					t.Fatalf("default SHOW transaction_isolation = %q, %v (want repeatable read)", iso, err)
				}
				if err := hermitageExec(c1, `BEGIN ISOLATION LEVEL READ COMMITTED`); err != nil {
					t.Fatalf("BEGIN READ COMMITTED: %v", err)
				}
				iso, err = hermitageScalar(t, c1, `SHOW transaction_isolation`)
				if err != nil || iso != "read committed" {
					t.Fatalf("in-tx SHOW transaction_isolation = %q, %v (want read committed)", iso, err)
				}
				if err := hermitageExec(c1, `COMMIT`); err != nil {
					t.Fatalf("COMMIT: %v", err)
				}
				iso, err = hermitageScalar(t, c1, `SHOW transaction_isolation`)
				if err != nil || iso != "repeatable read" {
					t.Fatalf("post-commit SHOW transaction_isolation = %q, %v (want repeatable read)", iso, err)
				}

				// SET TRANSACTION ISOLATION LEVEL READ COMMITTED before first query.
				if err := hermitageExec(c1, `BEGIN`); err != nil {
					t.Fatalf("BEGIN: %v", err)
				}
				if err := hermitageExec(c1, `SET TRANSACTION ISOLATION LEVEL READ COMMITTED`); err != nil {
					t.Fatalf("SET TRANSACTION READ COMMITTED: %v", err)
				}
				iso, err = hermitageScalar(t, c1, `SHOW transaction_isolation`)
				if err != nil || iso != "read committed" {
					t.Fatalf("after SET TRANSACTION SHOW transaction_isolation = %q, %v (want read committed)", iso, err)
				}
				vBefore, err := hermitageScalar(t, c1, `SELECT v FROM hermitage_rc WHERE id = '1'`)
				if err != nil || vBefore != "10" {
					t.Fatalf("c1 SELECT before = %q, %v (want 10)", vBefore, err)
				}
				if err := hermitageExec(c2, `UPDATE hermitage_rc SET v = 77 WHERE id = '1'`); err != nil {
					t.Fatalf("c2 UPDATE: %v", err)
				}
				vAfter, err := hermitageScalar(t, c1, `SELECT v FROM hermitage_rc WHERE id = '1'`)
				if err != nil || vAfter != "77" {
					t.Fatalf("c1 SELECT after SET TRANSACTION READ COMMITTED = %q, %v (want 77)", vAfter, err)
				}
				if err := hermitageExec(c1, `COMMIT`); err != nil {
					t.Fatalf("COMMIT: %v", err)
				}
			})

			t.Run("G0_DirtyWrite", func(t *testing.T) {
				reset(t)
				if err := hermitageExec(c1, `BEGIN ISOLATION LEVEL READ COMMITTED`); err != nil {
					t.Fatalf("c1 BEGIN: %v", err)
				}
				if err := hermitageExec(c2, `BEGIN ISOLATION LEVEL READ COMMITTED`); err != nil {
					t.Fatalf("c2 BEGIN: %v", err)
				}
				if err := hermitageExec(c1, `UPDATE hermitage_rc SET v = 11 WHERE id = '1'`); err != nil {
					t.Fatalf("c1 UPDATE 1: %v", err)
				}
				if err := hermitageExec(c2, `UPDATE hermitage_rc SET v = 21 WHERE id = '1'`); err != nil && !isSerializationConflict(err) {
					t.Fatalf("c2 UPDATE 1 unexpected err: %v", err)
				}
				if err := hermitageExec(c2, `UPDATE hermitage_rc SET v = 22 WHERE id = '2'`); err != nil && !isSerializationConflict(err) {
					t.Fatalf("c2 UPDATE 2 unexpected err: %v", err)
				}
				ec2 := hermitageExec(c2, `COMMIT`)
				if err := hermitageExec(c1, `UPDATE hermitage_rc SET v = 12 WHERE id = '2'`); err != nil && !isSerializationConflict(err) {
					t.Fatalf("c1 UPDATE 2 unexpected err: %v", err)
				}
				ec1 := hermitageExec(c1, `COMMIT`)
				if ec1 == nil && ec2 == nil {
					t.Fatalf("G0 Dirty Write: both conflicting writers committed without conflict")
				}
				v1, err1 := hermitageScalar(t, c1, `SELECT v FROM hermitage_rc WHERE id = '1'`)
				v2, err2 := hermitageScalar(t, c1, `SELECT v FROM hermitage_rc WHERE id = '2'`)
				if err1 != nil || err2 != nil {
					t.Fatalf("verify SELECT: err1=%v err2=%v", err1, err2)
				}
				if (v1 == "11" && v2 == "22") || (v1 == "21" && v2 == "12") {
					t.Fatalf("G0 Dirty Write interleaved state observed: (%s, %s)", v1, v2)
				}
			})

			t.Run("G1a_AbortedRead", func(t *testing.T) {
				reset(t)
				if err := hermitageExec(c1, `BEGIN ISOLATION LEVEL READ COMMITTED`); err != nil {
					t.Fatalf("c1 BEGIN: %v", err)
				}
				if err := hermitageExec(c2, `BEGIN ISOLATION LEVEL READ COMMITTED`); err != nil {
					t.Fatalf("c2 BEGIN: %v", err)
				}
				if err := hermitageExec(c1, `UPDATE hermitage_rc SET v = 101 WHERE id = '1'`); err != nil {
					t.Fatalf("c1 UPDATE: %v", err)
				}
				during, err := hermitageScalar(t, c2, `SELECT v FROM hermitage_rc WHERE id = '1'`)
				if err != nil {
					t.Fatalf("c2 SELECT during: %v", err)
				}
				if err := hermitageExec(c1, `ROLLBACK`); err != nil {
					t.Fatalf("c1 ROLLBACK: %v", err)
				}
				after, err := hermitageScalar(t, c2, `SELECT v FROM hermitage_rc WHERE id = '1'`)
				if err != nil {
					t.Fatalf("c2 SELECT after: %v", err)
				}
				if err := hermitageExec(c2, `COMMIT`); err != nil {
					t.Fatalf("c2 COMMIT: %v", err)
				}
				if during != "10" || after != "10" {
					t.Fatalf("G1a Aborted Read observed: during=%q after=%q want \"10\"", during, after)
				}
			})

			t.Run("G1b_IntermediateRead", func(t *testing.T) {
				reset(t)
				if err := hermitageExec(c1, `BEGIN ISOLATION LEVEL READ COMMITTED`); err != nil {
					t.Fatalf("c1 BEGIN: %v", err)
				}
				if err := hermitageExec(c2, `BEGIN ISOLATION LEVEL READ COMMITTED`); err != nil {
					t.Fatalf("c2 BEGIN: %v", err)
				}
				if err := hermitageExec(c1, `UPDATE hermitage_rc SET v = 101 WHERE id = '1'`); err != nil {
					t.Fatalf("c1 UPDATE 1: %v", err)
				}
				during, err := hermitageScalar(t, c2, `SELECT v FROM hermitage_rc WHERE id = '1'`)
				if err != nil {
					t.Fatalf("c2 SELECT during: %v", err)
				}
				if err := hermitageExec(c1, `UPDATE hermitage_rc SET v = 102 WHERE id = '1'`); err != nil {
					t.Fatalf("c1 UPDATE 2: %v", err)
				}
				if err := hermitageExec(c1, `COMMIT`); err != nil {
					t.Fatalf("c1 COMMIT: %v", err)
				}
				afterCommit, err := hermitageScalar(t, c2, `SELECT v FROM hermitage_rc WHERE id = '1'`)
				if err != nil {
					t.Fatalf("c2 SELECT after commit: %v", err)
				}
				if err := hermitageExec(c2, `COMMIT`); err != nil {
					t.Fatalf("c2 COMMIT: %v", err)
				}
				if during != "10" {
					t.Fatalf("G1b Intermediate Read observed: during=%q want \"10\"", during)
				}
				if afterCommit != "102" {
					t.Fatalf("READ COMMITTED did not observe committed value: afterCommit=%q want \"102\"", afterCommit)
				}
			})

			t.Run("G1c_CircularInformationFlow", func(t *testing.T) {
				reset(t)
				if err := hermitageExec(c1, `BEGIN ISOLATION LEVEL READ COMMITTED`); err != nil {
					t.Fatalf("c1 BEGIN: %v", err)
				}
				if err := hermitageExec(c2, `BEGIN ISOLATION LEVEL READ COMMITTED`); err != nil {
					t.Fatalf("c2 BEGIN: %v", err)
				}
				if err := hermitageExec(c1, `UPDATE hermitage_rc SET v = 11 WHERE id = '1'`); err != nil {
					t.Fatalf("c1 UPDATE: %v", err)
				}
				if err := hermitageExec(c2, `UPDATE hermitage_rc SET v = 22 WHERE id = '2'`); err != nil {
					t.Fatalf("c2 UPDATE: %v", err)
				}
				c1Sees2, err := hermitageScalar(t, c1, `SELECT v FROM hermitage_rc WHERE id = '2'`)
				if err != nil {
					t.Fatalf("c1 SELECT 2: %v", err)
				}
				c2Sees1, err := hermitageScalar(t, c2, `SELECT v FROM hermitage_rc WHERE id = '1'`)
				if err != nil {
					t.Fatalf("c2 SELECT 1: %v", err)
				}
				if err := hermitageExec(c1, `COMMIT`); err != nil {
					t.Fatalf("c1 COMMIT: %v", err)
				}
				if err := hermitageExec(c2, `COMMIT`); err != nil {
					t.Fatalf("c2 COMMIT: %v", err)
				}
				if c1Sees2 != "20" || c2Sees1 != "10" {
					t.Fatalf("G1c Circular Information Flow: c1Sees2=%q (want 20) c2Sees1=%q (want 10)", c1Sees2, c2Sees1)
				}
			})

			t.Run("NonRepeatableRead_And_PhantomVisibility", func(t *testing.T) {
				reset(t)
				if err := hermitageExec(c1, `BEGIN ISOLATION LEVEL READ COMMITTED`); err != nil {
					t.Fatalf("c1 BEGIN: %v", err)
				}
				v1Before, err := hermitageScalar(t, c1, `SELECT v FROM hermitage_rc WHERE id = '1'`)
				if err != nil || v1Before != "10" {
					t.Fatalf("c1 SELECT 1 before = %q, %v (want 10)", v1Before, err)
				}
				cntBefore, err := hermitageScalar(t, c1, `SELECT COUNT(*) FROM hermitage_rc WHERE v = 10`)
				if err != nil || cntBefore != "1" {
					t.Fatalf("c1 COUNT before = %q, %v (want 1)", cntBefore, err)
				}

				if err := hermitageExec(c2, `BEGIN ISOLATION LEVEL READ COMMITTED`); err != nil {
					t.Fatalf("c2 BEGIN: %v", err)
				}
				if err := hermitageExec(c2, `UPDATE hermitage_rc SET v = 99 WHERE id = '1'`); err != nil {
					t.Fatalf("c2 UPDATE: %v", err)
				}
				if err := hermitageExec(c2, spec.insert3); err != nil {
					t.Fatalf("c2 INSERT 3: %v", err)
				}
				if err := hermitageExec(c2, `COMMIT`); err != nil {
					t.Fatalf("c2 COMMIT: %v", err)
				}

				v1After, err := hermitageScalar(t, c1, `SELECT v FROM hermitage_rc WHERE id = '1'`)
				if err != nil || v1After != "99" {
					t.Fatalf("c1 SELECT 1 after commit = %q, %v (want 99)", v1After, err)
				}
				v3After, err := hermitageScalar(t, c1, `SELECT v FROM hermitage_rc WHERE id = '3'`)
				if err != nil || v3After != "10" {
					t.Fatalf("c1 SELECT phantom 3 after commit = %q, %v (want 10)", v3After, err)
				}
				if err := hermitageExec(c1, `COMMIT`); err != nil {
					t.Fatalf("c1 COMMIT: %v", err)
				}
			})

			t.Run("RYOW_And_Savepoint_Preserved_Across_Refresh", func(t *testing.T) {
				reset(t)
				if err := hermitageExec(c1, `BEGIN ISOLATION LEVEL READ COMMITTED`); err != nil {
					t.Fatalf("c1 BEGIN: %v", err)
				}
				if err := hermitageExec(c1, `UPDATE hermitage_rc SET v = 15 WHERE id = '1'`); err != nil {
					t.Fatalf("c1 UPDATE 1: %v", err)
				}
				if err := hermitageExec(c1, `SAVEPOINT sp1`); err != nil {
					t.Fatalf("c1 SAVEPOINT: %v", err)
				}
				if err := hermitageExec(c1, spec.insert4); err != nil {
					t.Fatalf("c1 INSERT 4: %v", err)
				}

				// c2 commits a change to row 2 and inserts row 3.
				if err := hermitageExec(c2, `UPDATE hermitage_rc SET v = 29 WHERE id = '2'`); err != nil {
					t.Fatalf("c2 UPDATE 2: %v", err)
				}
				if err := hermitageExec(c2, spec.insert3); err != nil {
					t.Fatalf("c2 INSERT 3: %v", err)
				}

				// c1 sees c2's committed rows AND its own staged writes.
				v1, err := hermitageScalar(t, c1, `SELECT v FROM hermitage_rc WHERE id = '1'`)
				if err != nil || v1 != "15" {
					t.Fatalf("c1 RYOW id=1 = %q, %v (want 15)", v1, err)
				}
				v2, err := hermitageScalar(t, c1, `SELECT v FROM hermitage_rc WHERE id = '2'`)
				if err != nil || v2 != "29" {
					t.Fatalf("c1 refreshed id=2 = %q, %v (want 29)", v2, err)
				}
				v4, err := hermitageScalar(t, c1, `SELECT v FROM hermitage_rc WHERE id = '4'`)
				if err != nil || v4 != "40" {
					t.Fatalf("c1 RYOW id=4 = %q, %v (want 40)", v4, err)
				}

				// ROLLBACK TO SAVEPOINT drops row 4 but keeps row 1 and still sees row 2 & 3.
				if err := hermitageExec(c1, `ROLLBACK TO SAVEPOINT sp1`); err != nil {
					t.Fatalf("c1 ROLLBACK TO SAVEPOINT: %v", err)
				}
				cnt, err := hermitageScalar(t, c1, `SELECT COUNT(*) FROM hermitage_rc`)
				if err != nil || cnt != "3" {
					t.Fatalf("c1 COUNT after rollback to sp1 = %q, %v (want 3)", cnt, err)
				}
				if err := hermitageExec(c1, `COMMIT`); err != nil {
					t.Fatalf("c1 COMMIT: %v", err)
				}
			})

			t.Run("WriteWriteConflict_Detected_After_Refresh", func(t *testing.T) {
				reset(t)
				if err := hermitageExec(c1, `BEGIN ISOLATION LEVEL READ COMMITTED`); err != nil {
					t.Fatalf("c1 BEGIN: %v", err)
				}
				if err := hermitageExec(c1, `UPDATE hermitage_rc SET v = 111 WHERE id = '1'`); err != nil {
					t.Fatalf("c1 UPDATE 1: %v", err)
				}
				if err := hermitageExec(c2, `UPDATE hermitage_rc SET v = 222 WHERE id = '1'`); err != nil {
					t.Fatalf("c2 UPDATE 1: %v", err)
				}
				// Trigger a refresh via a SELECT in c1, then commit.
				v1, err := hermitageScalar(t, c1, `SELECT v FROM hermitage_rc WHERE id = '1'`)
				if err != nil || v1 != "111" {
					t.Fatalf("c1 RYOW id=1 = %q, %v (want 111)", v1, err)
				}
				ec1 := hermitageExec(c1, `COMMIT`)
				if !isSerializationConflict(ec1) {
					t.Fatalf("expected 40001 write-write conflict on c1 COMMIT, got %v", ec1)
				}
			})
		})
	}
}

// TestPGWire_HermitageSerializable verifies SERIALIZABLE SSI point-read and
// range/predicate conflict detection (G2-item write skew and G2 phantom cycles)
// over live pgwire sessions for both JSON and native row tables (snissn/gomap#6798).
func TestPGWire_HermitageSerializable(t *testing.T) {
	for _, spec := range []struct {
		name     string
		ddlA     string
		ddlB     string
		seedA    string
		seedB    string
		pkCol    string
		insertA3 string
		insertA4 string
		insertB2 string
	}{
		{
			name:     "json",
			ddlA:     `CREATE TABLE hermitage_ssi WITH (document_format = 'json')`,
			ddlB:     `CREATE TABLE hermitage_ssi_b WITH (document_format = 'json')`,
			seedA:    `INSERT INTO hermitage_ssi (_id, id, v) VALUES ('1', '1', 10), ('2', '2', 20)`,
			seedB:    `INSERT INTO hermitage_ssi_b (_id, id, v) VALUES ('1', '1', 100)`,
			pkCol:    "_id",
			insertA3: `INSERT INTO hermitage_ssi (_id, id, v) VALUES ('3', '3', 2)`,
			insertA4: `INSERT INTO hermitage_ssi (_id, id, v) VALUES ('4', '4', 1)`,
			insertB2: `INSERT INTO hermitage_ssi_b (_id, id, v) VALUES ('2', '2', 200)`,
		},
		{
			name:     "row",
			ddlA:     `CREATE TABLE hermitage_ssi (id TEXT PRIMARY KEY, v INT) ENGINE = row`,
			ddlB:     `CREATE TABLE hermitage_ssi_b (id TEXT PRIMARY KEY, v INT) ENGINE = row`,
			seedA:    `INSERT INTO hermitage_ssi (id, v) VALUES ('1', 10), ('2', 20)`,
			seedB:    `INSERT INTO hermitage_ssi_b (id, v) VALUES ('1', 100)`,
			pkCol:    "id",
			insertA3: `INSERT INTO hermitage_ssi (id, v) VALUES ('3', 2)`,
			insertA4: `INSERT INTO hermitage_ssi (id, v) VALUES ('4', 1)`,
			insertB2: `INSERT INTO hermitage_ssi_b (id, v) VALUES ('2', 200)`,
		},
	} {
		t.Run(spec.name, func(t *testing.T) {
			var env *testEnv
			if spec.name == "row" {
				env = startNativeTestServer(t, Config{})
			} else {
				env = startTestServer(t, Config{})
			}
			c1 := dialPG(t, "tcp", env.addr, false)
			defer c1.close()
			c2 := dialPG(t, "tcp", env.addr, false)
			defer c2.close()

			if err := hermitageExec(c1, spec.ddlA); err != nil {
				t.Fatalf("CREATE TABLE hermitage_ssi (%s): %v", spec.name, err)
			}
			if err := hermitageExec(c1, spec.ddlB); err != nil {
				t.Fatalf("CREATE TABLE hermitage_ssi_b (%s): %v", spec.name, err)
			}
			reset := func(t *testing.T) {
				t.Helper()
				_ = hermitageExec(c1, `ROLLBACK`)
				_ = hermitageExec(c2, `ROLLBACK`)
				if err := hermitageExec(c1, `DELETE FROM hermitage_ssi`); err != nil {
					t.Fatalf("DELETE reset A: %v", err)
				}
				if err := hermitageExec(c1, `DELETE FROM hermitage_ssi_b`); err != nil {
					t.Fatalf("DELETE reset B: %v", err)
				}
				if err := hermitageExec(c1, spec.seedA); err != nil {
					t.Fatalf("seed A: %v", err)
				}
				if err := hermitageExec(c1, spec.seedB); err != nil {
					t.Fatalf("seed B: %v", err)
				}
			}

			t.Run("ShowTransactionIsolation_And_SetTransaction", func(t *testing.T) {
				reset(t)
				iso, err := hermitageScalar(t, c1, `SHOW transaction_isolation`)
				if err != nil || iso != "repeatable read" {
					t.Fatalf("default SHOW transaction_isolation = %q, %v (want repeatable read)", iso, err)
				}
				if err := hermitageExec(c1, `BEGIN ISOLATION LEVEL SERIALIZABLE`); err != nil {
					t.Fatalf("BEGIN SERIALIZABLE: %v", err)
				}
				iso, err = hermitageScalar(t, c1, `SHOW transaction_isolation`)
				if err != nil || iso != "serializable" {
					t.Fatalf("in-tx SHOW transaction_isolation = %q, %v (want serializable)", iso, err)
				}
				cs, err := hermitageScalar(t, c1, `SELECT current_setting('transaction_isolation')`)
				if err != nil || cs != "serializable" {
					t.Fatalf("in-tx current_setting('transaction_isolation') = %q, %v (want serializable)", cs, err)
				}
				if err := hermitageExec(c1, `COMMIT`); err != nil {
					t.Fatalf("COMMIT: %v", err)
				}

				if err := hermitageExec(c1, `BEGIN`); err != nil {
					t.Fatalf("BEGIN: %v", err)
				}
				if err := hermitageExec(c1, `SET TRANSACTION ISOLATION LEVEL SERIALIZABLE`); err != nil {
					t.Fatalf("SET TRANSACTION SERIALIZABLE: %v", err)
				}
				iso, err = hermitageScalar(t, c1, `SHOW transaction_isolation`)
				if err != nil || iso != "serializable" {
					t.Fatalf("after SET TRANSACTION SHOW transaction_isolation = %q, %v (want serializable)", iso, err)
				}
				if err := hermitageExec(c1, `COMMIT`); err != nil {
					t.Fatalf("COMMIT: %v", err)
				}
			})

			t.Run("G2Item_WriteSkew_Prevented", func(t *testing.T) {
				reset(t)
				if err := hermitageExec(c1, `BEGIN ISOLATION LEVEL SERIALIZABLE`); err != nil {
					t.Fatalf("c1 BEGIN: %v", err)
				}
				if err := hermitageExec(c2, `BEGIN ISOLATION LEVEL SERIALIZABLE`); err != nil {
					t.Fatalf("c2 BEGIN: %v", err)
				}
				// T1 reads id=1 and updates id=2; T2 reads id=2 and updates id=1.
				v1, err := hermitageScalar(t, c1, fmt.Sprintf(`SELECT v FROM hermitage_ssi WHERE %s = '1'`, spec.pkCol))
				if err != nil || v1 != "10" {
					t.Fatalf("c1 SELECT 1 = %q, %v (want 10)", v1, err)
				}
				v2, err := hermitageScalar(t, c2, fmt.Sprintf(`SELECT v FROM hermitage_ssi WHERE %s = '2'`, spec.pkCol))
				if err != nil || v2 != "20" {
					t.Fatalf("c2 SELECT 2 = %q, %v (want 20)", v2, err)
				}
				if err := hermitageExec(c1, fmt.Sprintf(`UPDATE hermitage_ssi SET v = 11 WHERE %s = '2'`, spec.pkCol)); err != nil {
					t.Fatalf("c1 UPDATE 2: %v", err)
				}
				if err := hermitageExec(c2, fmt.Sprintf(`UPDATE hermitage_ssi SET v = 21 WHERE %s = '1'`, spec.pkCol)); err != nil {
					t.Fatalf("c2 UPDATE 1: %v", err)
				}
				if err := hermitageExec(c1, `COMMIT`); err != nil {
					t.Fatalf("c1 COMMIT: %v", err)
				}
				ec2 := hermitageExec(c2, `COMMIT`)
				if !isSerializationConflict(ec2) {
					t.Fatalf("G2-item write skew: expected SQLSTATE 40001 on c2 COMMIT, got %v", ec2)
				}
			})

			t.Run("G2_AntiDependencyPhantom_Prevented", func(t *testing.T) {
				reset(t)
				if err := hermitageExec(c1, `BEGIN ISOLATION LEVEL SERIALIZABLE`); err != nil {
					t.Fatalf("c1 BEGIN: %v", err)
				}
				if err := hermitageExec(c2, `BEGIN ISOLATION LEVEL SERIALIZABLE`); err != nil {
					t.Fatalf("c2 BEGIN: %v", err)
				}
				// T1 checks COUNT(*) WHERE v = 1 (sees 0) and inserts v = 2.
				// T2 checks COUNT(*) WHERE v = 2 (sees 0) and inserts v = 1.
				cnt1, err := hermitageScalar(t, c1, `SELECT COUNT(*) FROM hermitage_ssi WHERE v = 1`)
				if err != nil || cnt1 != "0" {
					t.Fatalf("c1 COUNT v=1 = %q, %v (want 0)", cnt1, err)
				}
				cnt2, err := hermitageScalar(t, c2, `SELECT COUNT(*) FROM hermitage_ssi WHERE v = 2`)
				if err != nil || cnt2 != "0" {
					t.Fatalf("c2 COUNT v=2 = %q, %v (want 0)", cnt2, err)
				}
				if err := hermitageExec(c1, spec.insertA3); err != nil {
					t.Fatalf("c1 INSERT v=2: %v", err)
				}
				if err := hermitageExec(c2, spec.insertA4); err != nil {
					t.Fatalf("c2 INSERT v=1: %v", err)
				}
				if err := hermitageExec(c1, `COMMIT`); err != nil {
					t.Fatalf("c1 COMMIT: %v", err)
				}
				ec2 := hermitageExec(c2, `COMMIT`)
				if !isSerializationConflict(ec2) {
					t.Fatalf("G2 phantom: expected SQLSTATE 40001 on c2 COMMIT, got %v", ec2)
				}
			})

			t.Run("DisjointSerializableTransactions_Succeed", func(t *testing.T) {
				reset(t)
				// Disjoint point reads & writes on the same table both commit cleanly.
				if err := hermitageExec(c1, `BEGIN ISOLATION LEVEL SERIALIZABLE`); err != nil {
					t.Fatalf("c1 BEGIN: %v", err)
				}
				if err := hermitageExec(c2, `BEGIN ISOLATION LEVEL SERIALIZABLE`); err != nil {
					t.Fatalf("c2 BEGIN: %v", err)
				}
				v1, err := hermitageScalar(t, c1, fmt.Sprintf(`SELECT v FROM hermitage_ssi WHERE %s = '1'`, spec.pkCol))
				if err != nil || v1 != "10" {
					t.Fatalf("c1 SELECT 1 = %q, %v", v1, err)
				}
				v2, err := hermitageScalar(t, c2, fmt.Sprintf(`SELECT v FROM hermitage_ssi WHERE %s = '2'`, spec.pkCol))
				if err != nil || v2 != "20" {
					t.Fatalf("c2 SELECT 2 = %q, %v", v2, err)
				}
				if err := hermitageExec(c1, fmt.Sprintf(`UPDATE hermitage_ssi SET v = 11 WHERE %s = '1'`, spec.pkCol)); err != nil {
					t.Fatalf("c1 UPDATE 1: %v", err)
				}
				if err := hermitageExec(c2, fmt.Sprintf(`UPDATE hermitage_ssi SET v = 22 WHERE %s = '2'`, spec.pkCol)); err != nil {
					t.Fatalf("c2 UPDATE 2: %v", err)
				}
				if err := hermitageExec(c1, `COMMIT`); err != nil {
					t.Fatalf("c1 COMMIT (disjoint keys): %v", err)
				}
				if err := hermitageExec(c2, `COMMIT`); err != nil {
					t.Fatalf("c2 COMMIT (disjoint keys): %v", err)
				}

				// Disjoint table scans & writes both commit cleanly.
				if err := hermitageExec(c1, `BEGIN ISOLATION LEVEL SERIALIZABLE`); err != nil {
					t.Fatalf("c1 BEGIN tables: %v", err)
				}
				if err := hermitageExec(c2, `BEGIN ISOLATION LEVEL SERIALIZABLE`); err != nil {
					t.Fatalf("c2 BEGIN tables: %v", err)
				}
				if _, err := hermitageScalar(t, c1, `SELECT COUNT(*) FROM hermitage_ssi`); err != nil {
					t.Fatalf("c1 COUNT A: %v", err)
				}
				if _, err := hermitageScalar(t, c2, `SELECT COUNT(*) FROM hermitage_ssi_b`); err != nil {
					t.Fatalf("c2 COUNT B: %v", err)
				}
				if err := hermitageExec(c1, spec.insertA3); err != nil {
					t.Fatalf("c1 INSERT A: %v", err)
				}
				if err := hermitageExec(c2, spec.insertB2); err != nil {
					t.Fatalf("c2 INSERT B: %v", err)
				}
				if err := hermitageExec(c1, `COMMIT`); err != nil {
					t.Fatalf("c1 COMMIT (disjoint tables): %v", err)
				}
				if err := hermitageExec(c2, `COMMIT`); err != nil {
					t.Fatalf("c2 COMMIT (disjoint tables): %v", err)
				}
			})
		})
	}
}
