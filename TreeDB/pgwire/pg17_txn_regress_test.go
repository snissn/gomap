package pgwire

import (
	"fmt"
	"sync"
	"testing"
)

type pg17TableSpec struct {
	name      string
	useNative bool
	cfg       Config
	pkCol     string
	createDDL func(table string) string
	createSrc func(table string) string
	insertSQL func(table, id string, v int) string
	upsertSQL func(table, id string, v int, delta bool) string
	copySQL   func(table string) string
	copyLine  func(id string, v int) string
}

func pg17EngineSpecs() []pg17TableSpec {
	return []pg17TableSpec{
		{
			name:      "json",
			useNative: false,
			cfg:       Config{},
			pkCol:     "_id",
			createDDL: func(table string) string {
				return fmt.Sprintf(`CREATE TABLE %s WITH (document_format = 'json')`, table)
			},
			createSrc: func(table string) string {
				return fmt.Sprintf(`CREATE TABLE %s WITH (document_format = 'json')`, table)
			},
			insertSQL: func(table, id string, v int) string {
				return fmt.Sprintf(`INSERT INTO %s (_id, v) VALUES ('%s', %d)`, table, id, v)
			},
			upsertSQL: func(table, id string, v int, delta bool) string {
				if delta {
					return fmt.Sprintf(`INSERT INTO %s (_id, v) VALUES ('%s', %d) ON CONFLICT (_id) DO UPDATE SET v = %s.v + EXCLUDED.v`, table, id, v, table)
				}
				return fmt.Sprintf(`INSERT INTO %s (_id, v) VALUES ('%s', %d) ON CONFLICT (_id) DO UPDATE SET v = EXCLUDED.v`, table, id, v)
			},
			copySQL: func(table string) string {
				return fmt.Sprintf(`COPY %s (_id, v) FROM STDIN (FORMAT text)`, table)
			},
			copyLine: func(id string, v int) string {
				return fmt.Sprintf("%s\t%d\n", id, v)
			},
		},
		{
			name:      "row",
			useNative: true,
			cfg:       Config{DefaultEngine: "row"},
			pkCol:     "id",
			createDDL: func(table string) string {
				return fmt.Sprintf(`CREATE TABLE %s (id TEXT NOT NULL PRIMARY KEY, v INT NOT NULL) ENGINE = row`, table)
			},
			createSrc: func(table string) string {
				return fmt.Sprintf(`CREATE TABLE %s (id TEXT NOT NULL PRIMARY KEY, v INT NOT NULL) ENGINE = row`, table)
			},
			insertSQL: func(table, id string, v int) string {
				return fmt.Sprintf(`INSERT INTO %s (id, v) VALUES ('%s', %d)`, table, id, v)
			},
			upsertSQL: func(table, id string, v int, delta bool) string {
				if delta {
					return fmt.Sprintf(`INSERT INTO %s (id, v) VALUES ('%s', %d) ON CONFLICT (id) DO UPDATE SET v = %s.v + EXCLUDED.v`, table, id, v, table)
				}
				return fmt.Sprintf(`INSERT INTO %s (id, v) VALUES ('%s', %d) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v`, table, id, v)
			},
			copySQL: func(table string) string {
				return fmt.Sprintf(`COPY %s (id, v) FROM STDIN (FORMAT text)`, table)
			},
			copyLine: func(id string, v int) string {
				return fmt.Sprintf("%s\t%d\n", id, v)
			},
		},
	}
}

func startPG17TestEnv(t *testing.T, eng pg17TableSpec) *testEnv {
	t.Helper()
	if eng.useNative {
		return startNativeTestServer(t, eng.cfg)
	}
	return startTestServer(t, eng.cfg)
}

func mustExecOK(t *testing.T, c *pgClient, sql string, wantState byte) queryResult {
	t.Helper()
	res := c.simpleQuery(sql)
	if res.err != nil {
		t.Fatalf("%s: unexpected error %v (state=%q)", sql, res.err, res.state)
	}
	if wantState != 0 && res.state != wantState {
		t.Fatalf("%s: state=%q, want %q", sql, res.state, wantState)
	}
	return res
}

func mustExecErrCode(t *testing.T, c *pgClient, sql, wantCode string, wantState byte) queryResult {
	t.Helper()
	res := c.simpleQuery(sql)
	if res.err == nil {
		t.Fatalf("%s: expected SQLSTATE %s, got nil (state=%q)", sql, wantCode, res.state)
	}
	if res.err.Code != wantCode {
		t.Fatalf("%s: SQLSTATE=%s (%s), want %s", sql, res.err.Code, res.err.Message, wantCode)
	}
	if wantState != 0 && res.state != wantState {
		t.Fatalf("%s: state=%q, want %q", sql, res.state, wantState)
	}
	return res
}

func mustScalarEq(t *testing.T, c *pgClient, sql, want string) {
	t.Helper()
	res := c.simpleQuery(sql)
	if res.err != nil {
		t.Fatalf("%s: unexpected error %v", sql, res.err)
	}
	if len(res.rows) != 1 || len(res.rows[0]) < 1 {
		t.Fatalf("%s: got %d rows, want 1 row with scalar %q", sql, len(res.rows), want)
	}
	var got string
	if res.rows[0][0] == nil {
		got = "<NULL>"
	} else {
		got = string(res.rows[0][0])
	}
	if got != want {
		t.Fatalf("%s: got %q, want %q", sql, got, want)
	}
}

func rowsAsStrings(rows [][][]byte) [][]string {
	out := make([][]string, len(rows))
	for i, r := range rows {
		row := make([]string, len(r))
		for j, cell := range r {
			if cell == nil {
				row[j] = "<NULL>"
			} else {
				row[j] = string(cell)
			}
		}
		out[i] = row
	}
	return out
}

func mustRowsEq(t *testing.T, sql string, gotRows [][][]byte, want [][]string) {
	t.Helper()
	got := rowsAsStrings(gotRows)
	if len(got) != len(want) {
		t.Fatalf("%s: got %d rows %v, want %d rows %v", sql, len(got), got, len(want), want)
	}
	for i := range want {
		if len(got[i]) != len(want[i]) {
			t.Fatalf("%s: row %d got %v, want %v", sql, i, got[i], want[i])
		}
		for j := range want[i] {
			if got[i][j] != want[i][j] {
				t.Fatalf("%s: row %d col %d got %q, want %q (full got=%v)", sql, i, j, got[i][j], want[i][j], got)
			}
		}
	}
}

// TestPGWire_PG17_TransactionsRegress runs curated upstream PostgreSQL 17
// `transactions` regression coverage over live pgwire sessions for both JSON
// and native ENGINE=row tables.
//
// References: snissn/gomap#6803 (Part of #6804).
func TestPGWire_PG17_TransactionsRegress(t *testing.T) {
	for _, eng := range pg17EngineSpecs() {
		t.Run(eng.name, func(t *testing.T) {
			t.Run("Atomicity_And_RYOW", func(t *testing.T) {
				env := startPG17TestEnv(t, eng)
				c1 := dialPG(t, "tcp", env.addr, false)
				defer c1.close()
				c2 := dialPG(t, "tcp", env.addr, false)
				defer c2.close()

				mustExecOK(t, c1, eng.createDDL("tx_atom"), 'I')
				mustExecOK(t, c1, eng.insertSQL("tx_atom", "k1", 10), 'I')
				mustExecOK(t, c1, eng.insertSQL("tx_atom", "k2", 20), 'I')

				// Uncommitted INSERT/UPDATE/DELETE visible to c1 (RYOW) and hidden from c2; ROLLBACK restores initial state.
				mustExecOK(t, c1, `BEGIN`, 'T')
				mustExecOK(t, c1, eng.insertSQL("tx_atom", "k3", 30), 'T')
				mustExecOK(t, c1, fmt.Sprintf(`UPDATE tx_atom SET v = 110 WHERE %s = 'k1'`, eng.pkCol), 'T')
				mustExecOK(t, c1, fmt.Sprintf(`DELETE FROM tx_atom WHERE %s = 'k2'`, eng.pkCol), 'T')
				mustScalarEq(t, c1, `SELECT SUM(v) FROM tx_atom`, "140")
				mustScalarEq(t, c2, `SELECT SUM(v) FROM tx_atom`, "30")
				mustExecOK(t, c1, `ROLLBACK`, 'I')
				mustScalarEq(t, c1, `SELECT SUM(v) FROM tx_atom`, "30")
				mustScalarEq(t, c2, `SELECT SUM(v) FROM tx_atom`, "30")

				// Repeat and COMMIT; c2 observes all changes atomically.
				mustExecOK(t, c1, `BEGIN`, 'T')
				mustExecOK(t, c1, eng.insertSQL("tx_atom", "k3", 30), 'T')
				mustExecOK(t, c1, fmt.Sprintf(`UPDATE tx_atom SET v = 110 WHERE %s = 'k1'`, eng.pkCol), 'T')
				mustExecOK(t, c1, fmt.Sprintf(`DELETE FROM tx_atom WHERE %s = 'k2'`, eng.pkCol), 'T')
				mustExecOK(t, c1, `COMMIT`, 'I')
				res := mustExecOK(t, c2, fmt.Sprintf(`SELECT %s, v FROM tx_atom ORDER BY %s`, eng.pkCol, eng.pkCol), 'I')
				mustRowsEq(t, "post-commit rows", res.rows, [][]string{{"k1", "110"}, {"k3", "30"}})
			})

			t.Run("ReadOnly_25006_And_SetTransaction", func(t *testing.T) {
				env := startPG17TestEnv(t, eng)
				c := dialPG(t, "tcp", env.addr, false)
				defer c.close()

				mustExecOK(t, c, eng.createDDL("tx_ro"), 'I')
				mustExecOK(t, c, eng.insertSQL("tx_ro", "k1", 10), 'I')

				// BEGIN READ ONLY rejects INSERT, UPDATE, DELETE with 25006.
				for _, dml := range []string{
					eng.insertSQL("tx_ro", "k2", 20),
					fmt.Sprintf(`UPDATE tx_ro SET v = 99 WHERE %s = 'k1'`, eng.pkCol),
					fmt.Sprintf(`DELETE FROM tx_ro WHERE %s = 'k1'`, eng.pkCol),
				} {
					mustExecOK(t, c, `BEGIN READ ONLY`, 'T')
					mustScalarEq(t, c, `SELECT COUNT(*) FROM tx_ro`, "1")
					mustExecErrCode(t, c, dml, SQLStateReadOnlySQLTransaction, 'E')
					mustExecOK(t, c, `ROLLBACK`, 'I')
				}

				// SET TRANSACTION READ ONLY inside BEGIN rejects writes with 25006.
				mustExecOK(t, c, `BEGIN`, 'T')
				mustExecOK(t, c, `SET TRANSACTION READ ONLY`, 'T')
				mustExecErrCode(t, c, eng.insertSQL("tx_ro", "k2", 20), SQLStateReadOnlySQLTransaction, 'E')
				mustExecOK(t, c, `ROLLBACK`, 'I')

				// BEGIN READ ONLY + SET TRANSACTION READ WRITE enables writes.
				mustExecOK(t, c, `BEGIN READ ONLY`, 'T')
				mustExecOK(t, c, `SET TRANSACTION READ WRITE`, 'T')
				mustExecOK(t, c, eng.insertSQL("tx_ro", "k2", 20), 'T')
				mustExecOK(t, c, `COMMIT`, 'I')
				mustScalarEq(t, c, `SELECT COUNT(*) FROM tx_ro`, "2")

				// SET TRANSACTION outside tx fails with 25P01 and stays idle.
				mustExecErrCode(t, c, `SET TRANSACTION READ ONLY`, SQLStateNoActiveSQLTransaction, 'I')

				// SET TRANSACTION after first query fails with 25001 and enters 'E'.
				mustExecOK(t, c, `BEGIN`, 'T')
				mustScalarEq(t, c, `SELECT 1`, "1")
				mustExecErrCode(t, c, `SET TRANSACTION READ ONLY`, SQLStateActiveSQLTransaction, 'E')
				mustExecOK(t, c, `ROLLBACK`, 'I')
			})

			t.Run("IsolationLevel_ReadCommitted_vs_RepeatableRead", func(t *testing.T) {
				env := startPG17TestEnv(t, eng)
				c1 := dialPG(t, "tcp", env.addr, false)
				defer c1.close()
				c2 := dialPG(t, "tcp", env.addr, false)
				defer c2.close()

				mustExecOK(t, c1, eng.createDDL("tx_iso"), 'I')
				mustExecOK(t, c1, eng.insertSQL("tx_iso", "k1", 10), 'I')

				// SET TRANSACTION ISOLATION LEVEL READ COMMITTED refreshes snapshot per statement.
				mustExecOK(t, c1, `BEGIN`, 'T')
				mustExecOK(t, c1, `SET TRANSACTION ISOLATION LEVEL READ COMMITTED`, 'T')
				mustScalarEq(t, c1, `SHOW transaction_isolation`, "read committed")
				mustScalarEq(t, c1, fmt.Sprintf(`SELECT v FROM tx_iso WHERE %s = 'k1'`, eng.pkCol), "10")
				mustExecOK(t, c2, fmt.Sprintf(`UPDATE tx_iso SET v = 42 WHERE %s = 'k1'`, eng.pkCol), 'I')
				mustScalarEq(t, c1, fmt.Sprintf(`SELECT v FROM tx_iso WHERE %s = 'k1'`, eng.pkCol), "42")
				mustExecOK(t, c1, `COMMIT`, 'I')

				// SET TRANSACTION ISOLATION LEVEL REPEATABLE READ pins snapshot across statements.
				mustExecOK(t, c1, `BEGIN`, 'T')
				mustExecOK(t, c1, `SET TRANSACTION ISOLATION LEVEL REPEATABLE READ`, 'T')
				mustScalarEq(t, c1, `SHOW transaction_isolation`, "repeatable read")
				mustScalarEq(t, c1, fmt.Sprintf(`SELECT v FROM tx_iso WHERE %s = 'k1'`, eng.pkCol), "42")
				mustExecOK(t, c2, fmt.Sprintf(`UPDATE tx_iso SET v = 99 WHERE %s = 'k1'`, eng.pkCol), 'I')
				mustScalarEq(t, c1, fmt.Sprintf(`SELECT v FROM tx_iso WHERE %s = 'k1'`, eng.pkCol), "42")
				mustExecOK(t, c1, `COMMIT`, 'I')
				mustScalarEq(t, c1, fmt.Sprintf(`SELECT v FROM tx_iso WHERE %s = 'k1'`, eng.pkCol), "99")
			})

			t.Run("SetLocal_Rollback_And_SavepointScoping", func(t *testing.T) {
				env := startPG17TestEnv(t, eng)
				c := dialPG(t, "tcp", env.addr, false)
				defer c.close()

				mustExecOK(t, c, `SET application_name = 'pg17_base'`, 'I')
				mustScalarEq(t, c, `SHOW application_name`, "pg17_base")

				// Savepoint rollback reverts inner SET LOCAL; outer ROLLBACK reverts tx-level SET LOCAL.
				mustExecOK(t, c, `BEGIN`, 'T')
				mustExecOK(t, c, `SET LOCAL application_name = 'pg17_tx'`, 'T')
				mustScalarEq(t, c, `SHOW application_name`, "pg17_tx")
				mustExecOK(t, c, `SAVEPOINT sp1`, 'T')
				mustExecOK(t, c, `SET LOCAL application_name = 'pg17_sp1'`, 'T')
				mustScalarEq(t, c, `SHOW application_name`, "pg17_sp1")
				mustExecOK(t, c, `ROLLBACK TO SAVEPOINT sp1`, 'T')
				mustScalarEq(t, c, `SHOW application_name`, "pg17_tx")
				mustExecOK(t, c, `SET LOCAL application_name = 'pg17_sp1_kept'`, 'T')
				mustExecOK(t, c, `RELEASE SAVEPOINT sp1`, 'T')
				mustScalarEq(t, c, `SHOW application_name`, "pg17_sp1_kept")
				mustExecOK(t, c, `ROLLBACK`, 'I')
				mustScalarEq(t, c, `SHOW application_name`, "pg17_base")

				// SET LOCAL also reverts on COMMIT.
				mustExecOK(t, c, `BEGIN`, 'T')
				mustExecOK(t, c, `SET LOCAL application_name = 'pg17_commit_scoped'`, 'T')
				mustScalarEq(t, c, `SHOW application_name`, "pg17_commit_scoped")
				mustExecOK(t, c, `COMMIT`, 'I')
				mustScalarEq(t, c, `SHOW application_name`, "pg17_base")
			})

			t.Run("CommitAndRollback_AndChain", func(t *testing.T) {
				env := startPG17TestEnv(t, eng)
				c1 := dialPG(t, "tcp", env.addr, false)
				defer c1.close()
				c2 := dialPG(t, "tcp", env.addr, false)
				defer c2.close()

				mustExecOK(t, c1, eng.createDDL("tx_chain"), 'I')

				mustExecOK(t, c1, `BEGIN`, 'T')
				mustExecOK(t, c1, eng.insertSQL("tx_chain", "k1", 10), 'T')
				res := mustExecOK(t, c1, `COMMIT AND CHAIN`, 'T')
				if res.tag != "COMMIT" {
					t.Fatalf("COMMIT AND CHAIN tag=%q, want COMMIT", res.tag)
				}
				// Row k1 is already committed and visible to c2.
				mustScalarEq(t, c2, `SELECT COUNT(*) FROM tx_chain`, "1")

				mustExecOK(t, c1, eng.insertSQL("tx_chain", "k2", 20), 'T')
				res = mustExecOK(t, c1, `ROLLBACK AND CHAIN`, 'T')
				if res.tag != "ROLLBACK" {
					t.Fatalf("ROLLBACK AND CHAIN tag=%q, want ROLLBACK", res.tag)
				}
				// Row k2 was rolled back, but c1 is still in an active transaction.
				mustExecOK(t, c1, eng.insertSQL("tx_chain", "k3", 30), 'T')
				res = mustExecOK(t, c1, `COMMIT AND NO CHAIN`, 'I')
				if res.tag != "COMMIT" {
					t.Fatalf("COMMIT AND NO CHAIN tag=%q, want COMMIT", res.tag)
				}
				chk := mustExecOK(t, c2, fmt.Sprintf(`SELECT %s, v FROM tx_chain ORDER BY %s`, eng.pkCol, eng.pkCol), 'I')
				mustRowsEq(t, "chained rows", chk.rows, [][]string{{"k1", "10"}, {"k3", "30"}})

				// COMMIT AND CHAIN preserves READ ONLY characteristic.
				mustExecOK(t, c1, `BEGIN READ ONLY`, 'T')
				mustExecOK(t, c1, `COMMIT AND CHAIN`, 'T')
				mustExecErrCode(t, c1, eng.insertSQL("tx_chain", "k4", 40), SQLStateReadOnlySQLTransaction, 'E')
				mustExecOK(t, c1, `ROLLBACK`, 'I')
			})

			t.Run("MultiStatement_SimpleQuery_InTx", func(t *testing.T) {
				env := startPG17TestEnv(t, eng)
				c := dialPG(t, "tcp", env.addr, false)
				defer c.close()

				mustExecOK(t, c, eng.createDDL("tx_multi"), 'I')

				batch := c.simpleQueryBatch(fmt.Sprintf(`
					BEGIN;
					%s;
					%s;
					UPDATE tx_multi SET v = v + 5 WHERE %s = 'k1';
					SELECT SUM(v) FROM tx_multi;
					COMMIT;
				`, eng.insertSQL("tx_multi", "k1", 10), eng.insertSQL("tx_multi", "k2", 20), eng.pkCol))
				if batch.err != nil || batch.afterErrMsg != 0 || batch.state != 'I' {
					t.Fatalf("multi-stmt tx batch failed: %+v", batch)
				}
				wantTags := []string{"BEGIN", "INSERT 0 1", "INSERT 0 1", "UPDATE 1", "SELECT 1", "COMMIT"}
				if len(batch.stmts) != len(wantTags) {
					t.Fatalf("got %d stmt results, want %d: %+v", len(batch.stmts), len(wantTags), batch.stmts)
				}
				for i, wt := range wantTags {
					if batch.stmts[i].tag != wt {
						t.Fatalf("stmt[%d].tag=%q, want %q", i, batch.stmts[i].tag, wt)
					}
				}
				mustRowsEq(t, "multi-stmt SUM", batch.stmts[4].rows, [][]string{{"35"}})

				// Mid-batch duplicate PK error inside explicit tx halts remaining statements and enters 'E'.
				mustExecOK(t, c, `BEGIN`, 'T')
				errBatch := c.simpleQueryBatch(fmt.Sprintf(`
					%s;
					%s;
					%s;
				`, eng.insertSQL("tx_multi", "k3", 30), eng.insertSQL("tx_multi", "k1", 99), eng.insertSQL("tx_multi", "k4", 40)))
				if errBatch.err == nil || errBatch.err.Code != "23505" || errBatch.state != 'E' || errBatch.afterErrMsg != 0 {
					t.Fatalf("mid-batch error expected 23505 + 'E', got %+v", errBatch)
				}
				mustExecOK(t, c, `ROLLBACK`, 'I')
				mustScalarEq(t, c, `SELECT COUNT(*) FROM tx_multi`, "2")
			})

			t.Run("DML_Returning_InTx", func(t *testing.T) {
				env := startPG17TestEnv(t, eng)
				c := dialPG(t, "tcp", env.addr, false)
				defer c.close()

				mustExecOK(t, c, eng.createDDL("tx_ret"), 'I')

				mustExecOK(t, c, `BEGIN`, 'T')
				rIns := mustExecOK(t, c, fmt.Sprintf(`%s RETURNING %s, v`, eng.insertSQL("tx_ret", "k1", 10), eng.pkCol), 'T')
				mustRowsEq(t, "INSERT RETURNING", rIns.rows, [][]string{{"k1", "10"}})

				rUpd := mustExecOK(t, c, fmt.Sprintf(`UPDATE tx_ret SET v = v + 15 WHERE %s = 'k1' RETURNING %s, v`, eng.pkCol, eng.pkCol), 'T')
				mustRowsEq(t, "UPDATE RETURNING", rUpd.rows, [][]string{{"k1", "25"}})

				rDel := mustExecOK(t, c, fmt.Sprintf(`DELETE FROM tx_ret WHERE %s = 'k1' RETURNING %s, v`, eng.pkCol, eng.pkCol), 'T')
				mustRowsEq(t, "DELETE RETURNING", rDel.rows, [][]string{{"k1", "25"}})

				mustScalarEq(t, c, `SELECT COUNT(*) FROM tx_ret`, "0")
				mustExecOK(t, c, `ROLLBACK`, 'I')

				// Commit path: INSERT + UPDATE RETURNING persisted.
				mustExecOK(t, c, `BEGIN`, 'T')
				rIns2 := mustExecOK(t, c, fmt.Sprintf(`%s RETURNING %s, v`, eng.insertSQL("tx_ret", "k2", 50), eng.pkCol), 'T')
				mustRowsEq(t, "INSERT RETURNING commit", rIns2.rows, [][]string{{"k2", "50"}})
				rUpd2 := mustExecOK(t, c, fmt.Sprintf(`UPDATE tx_ret SET v = 75 WHERE %s = 'k2' RETURNING %s, v`, eng.pkCol, eng.pkCol), 'T')
				mustRowsEq(t, "UPDATE RETURNING commit", rUpd2.rows, [][]string{{"k2", "75"}})
				mustExecOK(t, c, `COMMIT`, 'I')
				mustScalarEq(t, c, fmt.Sprintf(`SELECT v FROM tx_ret WHERE %s = 'k2'`, eng.pkCol), "75")
			})

			t.Run("CopyFromStdin_InTx", func(t *testing.T) {
				env := startPG17TestEnv(t, eng)
				c1 := dialPG(t, "tcp", env.addr, false)
				defer c1.close()
				c2 := dialPG(t, "tcp", env.addr, false)
				defer c2.close()

				mustExecOK(t, c1, eng.createDDL("tx_copy"), 'I')

				// COPY inside BEGIN + SAVEPOINT rollback + COMMIT.
				mustExecOK(t, c1, `BEGIN`, 'T')
				payload1 := eng.copyLine("c1", 10) + eng.copyLine("c2", 20)
				tag, pgErr, state := runCopyIn(t, c1, eng.copySQL("tx_copy"), []byte(payload1))
				if pgErr != nil || tag != "COPY 2" || state != 'T' {
					t.Fatalf("COPY 1: tag=%q err=%v state=%q", tag, pgErr, state)
				}
				mustScalarEq(t, c1, `SELECT COUNT(*) FROM tx_copy`, "2")
				mustScalarEq(t, c2, `SELECT COUNT(*) FROM tx_copy`, "0")

				mustExecOK(t, c1, `SAVEPOINT sp_cp`, 'T')
				payload2 := eng.copyLine("c3", 30) + eng.copyLine("c4", 40)
				tag, pgErr, state = runCopyIn(t, c1, eng.copySQL("tx_copy"), []byte(payload2))
				if pgErr != nil || tag != "COPY 2" || state != 'T' {
					t.Fatalf("COPY 2: tag=%q err=%v state=%q", tag, pgErr, state)
				}
				mustScalarEq(t, c1, `SELECT COUNT(*) FROM tx_copy`, "4")
				mustExecOK(t, c1, `ROLLBACK TO SAVEPOINT sp_cp`, 'T')
				mustScalarEq(t, c1, `SELECT COUNT(*) FROM tx_copy`, "2")
				mustExecOK(t, c1, `COMMIT`, 'I')
				rCopy := mustExecOK(t, c2, fmt.Sprintf(`SELECT %s, v FROM tx_copy ORDER BY %s`, eng.pkCol, eng.pkCol), 'I')
				mustRowsEq(t, "committed COPY rows", rCopy.rows, [][]string{{"c1", "10"}, {"c2", "20"}})
				mustScalarEq(t, c2, `SELECT SUM(CAST(v AS BIGINT)) FROM tx_copy`, "30")

				// COPY inside BEGIN followed by ROLLBACK discards copied rows.
				mustExecOK(t, c1, `BEGIN`, 'T')
				payload3 := eng.copyLine("c5", 50)
				tag, pgErr, state = runCopyIn(t, c1, eng.copySQL("tx_copy"), []byte(payload3))
				if pgErr != nil || tag != "COPY 1" || state != 'T' {
					t.Fatalf("COPY 3: tag=%q err=%v state=%q", tag, pgErr, state)
				}
				mustExecOK(t, c1, `ROLLBACK`, 'I')
				mustScalarEq(t, c2, `SELECT COUNT(*) FROM tx_copy`, "2")
			})

			t.Run("AbortedTx_25P02_Recovery", func(t *testing.T) {
				env := startPG17TestEnv(t, eng)
				c := dialPG(t, "tcp", env.addr, false)
				defer c.close()

				mustExecOK(t, c, eng.createDDL("tx_abort"), 'I')
				mustExecOK(t, c, eng.insertSQL("tx_abort", "k1", 10), 'I')

				// 1) Recovery via full ROLLBACK.
				mustExecOK(t, c, `BEGIN`, 'T')
				mustExecOK(t, c, eng.insertSQL("tx_abort", "k2", 20), 'T')
				mustExecErrCode(t, c, eng.insertSQL("tx_abort", "k1", 99), "23505", 'E')
				mustExecErrCode(t, c, `SELECT COUNT(*) FROM tx_abort`, SQLStateInFailedTxn, 'E')
				mustExecErrCode(t, c, eng.insertSQL("tx_abort", "k3", 30), SQLStateInFailedTxn, 'E')
				mustExecErrCode(t, c, `SAVEPOINT sp_nope`, SQLStateInFailedTxn, 'E')
				mustExecOK(t, c, `ROLLBACK`, 'I')
				mustScalarEq(t, c, `SELECT COUNT(*) FROM tx_abort`, "1")

				// 2) Recovery via ROLLBACK TO SAVEPOINT.
				mustExecOK(t, c, `BEGIN`, 'T')
				mustExecOK(t, c, eng.insertSQL("tx_abort", "k2", 20), 'T')
				mustExecOK(t, c, `SAVEPOINT sp_rec`, 'T')
				mustExecOK(t, c, eng.insertSQL("tx_abort", "k3", 30), 'T')
				mustExecErrCode(t, c, eng.insertSQL("tx_abort", "k1", 99), "23505", 'E')
				mustExecErrCode(t, c, `SELECT COUNT(*) FROM tx_abort`, SQLStateInFailedTxn, 'E')
				mustExecOK(t, c, `ROLLBACK TO SAVEPOINT sp_rec`, 'T')
				mustScalarEq(t, c, `SELECT SUM(v) FROM tx_abort`, "30")
				mustExecOK(t, c, `COMMIT`, 'I')
				mustScalarEq(t, c, `SELECT SUM(v) FROM tx_abort`, "30")
			})
		})
	}
}

// TestPGWire_PG17_SubxactsRegress runs curated upstream PostgreSQL 17
// `subxacts` (nested SAVEPOINT / ROLLBACK TO SAVEPOINT / RELEASE SAVEPOINT)
// regression and isolation coverage for both JSON and native ENGINE=row tables.
//
// References: snissn/gomap#6803 (Part of #6804).
func TestPGWire_PG17_SubxactsRegress(t *testing.T) {
	for _, eng := range pg17EngineSpecs() {
		t.Run(eng.name, func(t *testing.T) {
			t.Run("DeeplyNested_Sp1_Sp2_Sp3", func(t *testing.T) {
				env := startPG17TestEnv(t, eng)
				c1 := dialPG(t, "tcp", env.addr, false)
				defer c1.close()
				c2 := dialPG(t, "tcp", env.addr, false)
				defer c2.close()

				mustExecOK(t, c1, eng.createDDL("sub_nest"), 'I')
				mustExecOK(t, c1, eng.insertSQL("sub_nest", "r0", 1), 'I')

				mustExecOK(t, c1, `BEGIN`, 'T')
				mustExecOK(t, c1, eng.insertSQL("sub_nest", "r1", 10), 'T')
				mustExecOK(t, c1, `SAVEPOINT sp1`, 'T')
				mustExecOK(t, c1, eng.insertSQL("sub_nest", "r2", 20), 'T')
				mustExecOK(t, c1, `SAVEPOINT sp2`, 'T')
				mustExecOK(t, c1, eng.insertSQL("sub_nest", "r3", 30), 'T')
				mustExecOK(t, c1, `SAVEPOINT sp3`, 'T')
				mustExecOK(t, c1, eng.insertSQL("sub_nest", "r4", 40), 'T')
				mustExecOK(t, c1, fmt.Sprintf(`UPDATE sub_nest SET v = 999 WHERE %s = 'r0'`, eng.pkCol), 'T')

				mustScalarEq(t, c1, `SELECT SUM(v) FROM sub_nest`, "1099")
				mustScalarEq(t, c2, `SELECT SUM(v) FROM sub_nest`, "1")

				mustExecOK(t, c1, `ROLLBACK TO SAVEPOINT sp3`, 'T')
				mustScalarEq(t, c1, `SELECT SUM(v) FROM sub_nest`, "61")

				mustExecOK(t, c1, `ROLLBACK TO SAVEPOINT sp2`, 'T')
				mustScalarEq(t, c1, `SELECT SUM(v) FROM sub_nest`, "31")

				mustExecOK(t, c1, `RELEASE SAVEPOINT sp1`, 'T')
				mustScalarEq(t, c1, `SELECT SUM(v) FROM sub_nest`, "31")

				mustExecOK(t, c1, `COMMIT`, 'I')
				res := mustExecOK(t, c2, fmt.Sprintf(`SELECT %s, v FROM sub_nest ORDER BY %s`, eng.pkCol, eng.pkCol), 'I')
				mustRowsEq(t, "deeply nested committed rows", res.rows, [][]string{{"r0", "1"}, {"r1", "10"}, {"r2", "20"}})
			})

			t.Run("DuplicateShadowedSavepointNames", func(t *testing.T) {
				env := startPG17TestEnv(t, eng)
				c := dialPG(t, "tcp", env.addr, false)
				defer c.close()

				mustExecOK(t, c, eng.createDDL("sub_shadow"), 'I')

				mustExecOK(t, c, `BEGIN`, 'T')
				mustExecOK(t, c, eng.insertSQL("sub_shadow", "r1", 10), 'T')
				mustExecOK(t, c, `SAVEPOINT a`, 'T')
				mustExecOK(t, c, eng.insertSQL("sub_shadow", "r2", 20), 'T')
				// Shadow savepoint `a` with an inner savepoint of the same name.
				mustExecOK(t, c, `SAVEPOINT a`, 'T')
				mustExecOK(t, c, eng.insertSQL("sub_shadow", "r3", 30), 'T')
				mustScalarEq(t, c, `SELECT SUM(v) FROM sub_shadow`, "60")

				// ROLLBACK TO a rolls back only the inner `a` (r3 discarded, r2 preserved).
				mustExecOK(t, c, `ROLLBACK TO SAVEPOINT a`, 'T')
				mustScalarEq(t, c, `SELECT SUM(v) FROM sub_shadow`, "30")

				// RELEASE a destroys only the inner `a`, re-exposing the outer `a`.
				mustExecOK(t, c, `RELEASE SAVEPOINT a`, 'T')
				mustExecOK(t, c, eng.insertSQL("sub_shadow", "r4", 40), 'T')
				mustScalarEq(t, c, `SELECT SUM(v) FROM sub_shadow`, "70")

				// Now ROLLBACK TO a targets the outer `a` (both r2 and r4 discarded, only r1 remains).
				mustExecOK(t, c, `ROLLBACK TO SAVEPOINT a`, 'T')
				mustScalarEq(t, c, `SELECT SUM(v) FROM sub_shadow`, "10")
				mustExecOK(t, c, `COMMIT`, 'I')

				res := mustExecOK(t, c, fmt.Sprintf(`SELECT %s, v FROM sub_shadow ORDER BY %s`, eng.pkCol, eng.pkCol), 'I')
				mustRowsEq(t, "shadowed savepoint committed rows", res.rows, [][]string{{"r1", "10"}})
			})

			t.Run("ReleaseSavepoint_CollapsesInnerSavepoints", func(t *testing.T) {
				env := startPG17TestEnv(t, eng)
				c := dialPG(t, "tcp", env.addr, false)
				defer c.close()

				mustExecOK(t, c, eng.createDDL("sub_rel"), 'I')

				mustExecOK(t, c, `BEGIN`, 'T')
				mustExecOK(t, c, `SAVEPOINT s1`, 'T')
				mustExecOK(t, c, eng.insertSQL("sub_rel", "r1", 10), 'T')
				mustExecOK(t, c, `SAVEPOINT s2`, 'T')
				mustExecOK(t, c, eng.insertSQL("sub_rel", "r2", 20), 'T')
				mustExecOK(t, c, `SAVEPOINT s3`, 'T')
				mustExecOK(t, c, eng.insertSQL("sub_rel", "r3", 30), 'T')

				// Releasing s2 collapses both s2 and s3 into s1 while keeping r2 and r3.
				mustExecOK(t, c, `RELEASE SAVEPOINT s2`, 'T')
				mustScalarEq(t, c, `SELECT SUM(v) FROM sub_rel`, "60")

				// Guard savepoint lets us verify s3 no longer exists (3B001) and recover cleanly.
				mustExecOK(t, c, `SAVEPOINT guard`, 'T')
				mustExecErrCode(t, c, `ROLLBACK TO SAVEPOINT s3`, SQLStateInvalidSavepointSpec, 'E')
				mustExecOK(t, c, `ROLLBACK TO SAVEPOINT guard`, 'T')
				mustScalarEq(t, c, `SELECT SUM(v) FROM sub_rel`, "60")

				// Rolling back to s1 discards r1, r2, and r3 together.
				mustExecOK(t, c, `ROLLBACK TO SAVEPOINT s1`, 'T')
				mustScalarEq(t, c, `SELECT COUNT(*) FROM sub_rel`, "0")
				mustExecOK(t, c, `COMMIT`, 'I')
				mustScalarEq(t, c, `SELECT COUNT(*) FROM sub_rel`, "0")
			})

			t.Run("ErrorStateRecovery_E_To_T_Nested", func(t *testing.T) {
				env := startPG17TestEnv(t, eng)
				c := dialPG(t, "tcp", env.addr, false)
				defer c.close()

				mustExecOK(t, c, eng.createDDL("sub_err"), 'I')
				mustExecOK(t, c, eng.insertSQL("sub_err", "seed", 1), 'I')

				mustExecOK(t, c, `BEGIN`, 'T')
				mustExecOK(t, c, eng.insertSQL("sub_err", "r1", 10), 'T')
				mustExecOK(t, c, `SAVEPOINT sp1`, 'T')
				mustExecOK(t, c, eng.insertSQL("sub_err", "r2", 20), 'T')
				mustExecOK(t, c, `SAVEPOINT sp2`, 'T')
				mustExecOK(t, c, eng.insertSQL("sub_err", "r3", 30), 'T')

				// Trigger error inside sp2 -> state 'E', queries blocked with 25P02.
				mustExecErrCode(t, c, eng.insertSQL("sub_err", "seed", 99), "23505", 'E')
				mustExecErrCode(t, c, `SELECT SUM(v) FROM sub_err`, SQLStateInFailedTxn, 'E')
				mustExecOK(t, c, `ROLLBACK TO SAVEPOINT sp2`, 'T')
				mustScalarEq(t, c, `SELECT SUM(v) FROM sub_err`, "31")

				// Trigger a second error and roll all the way back to sp1.
				mustExecErrCode(t, c, eng.insertSQL("sub_err", "seed", 88), "23505", 'E')
				mustExecErrCode(t, c, `SELECT SUM(v) FROM sub_err`, SQLStateInFailedTxn, 'E')
				mustExecOK(t, c, `ROLLBACK TO SAVEPOINT sp1`, 'T')
				mustScalarEq(t, c, `SELECT SUM(v) FROM sub_err`, "11")

				mustExecOK(t, c, `COMMIT`, 'I')
				mustScalarEq(t, c, `SELECT SUM(v) FROM sub_err`, "11")
			})

			t.Run("ErrorCodes_25P01_And_3B001", func(t *testing.T) {
				env := startPG17TestEnv(t, eng)
				c := dialPG(t, "tcp", env.addr, false)
				defer c.close()

				mustExecErrCode(t, c, `SAVEPOINT sp1`, SQLStateNoActiveSQLTransaction, 'I')
				mustExecErrCode(t, c, `ROLLBACK TO SAVEPOINT sp1`, SQLStateNoActiveSQLTransaction, 'I')
				mustExecErrCode(t, c, `RELEASE SAVEPOINT sp1`, SQLStateNoActiveSQLTransaction, 'I')

				mustExecOK(t, c, `BEGIN`, 'T')
				mustExecErrCode(t, c, `ROLLBACK TO SAVEPOINT does_not_exist`, SQLStateInvalidSavepointSpec, 'E')
				mustExecErrCode(t, c, `SELECT 1`, SQLStateInFailedTxn, 'E')
				mustExecOK(t, c, `ROLLBACK`, 'I')

				mustExecOK(t, c, `BEGIN`, 'T')
				mustExecErrCode(t, c, `RELEASE SAVEPOINT does_not_exist`, SQLStateInvalidSavepointSpec, 'E')
				mustExecErrCode(t, c, `SELECT 1`, SQLStateInFailedTxn, 'E')
				mustExecOK(t, c, `ROLLBACK`, 'I')
			})

			t.Run("ConcurrentReaderIsolation_Subxacts", func(t *testing.T) {
				env := startPG17TestEnv(t, eng)
				writer := dialPG(t, "tcp", env.addr, false)
				defer writer.close()
				rrReader := dialPG(t, "tcp", env.addr, false)
				defer rrReader.close()
				rcReader := dialPG(t, "tcp", env.addr, false)
				defer rcReader.close()

				mustExecOK(t, writer, eng.createDDL("sub_iso"), 'I')
				mustExecOK(t, writer, eng.insertSQL("sub_iso", "base", 10), 'I')

				mustExecOK(t, rrReader, `BEGIN ISOLATION LEVEL REPEATABLE READ`, 'T')
				mustExecOK(t, rcReader, `BEGIN ISOLATION LEVEL READ COMMITTED`, 'T')
				mustScalarEq(t, rrReader, `SELECT SUM(v) FROM sub_iso`, "10")
				mustScalarEq(t, rcReader, `SELECT SUM(v) FROM sub_iso`, "10")

				// Writer performs nested subxacts; neither reader observes uncommitted writes.
				mustExecOK(t, writer, `BEGIN`, 'T')
				mustExecOK(t, writer, eng.insertSQL("sub_iso", "w1", 20), 'T')
				mustExecOK(t, writer, `SAVEPOINT sp1`, 'T')
				mustExecOK(t, writer, eng.insertSQL("sub_iso", "w2", 30), 'T')
				mustExecOK(t, writer, `SAVEPOINT sp2`, 'T')
				mustExecOK(t, writer, eng.insertSQL("sub_iso", "w3", 40), 'T')
				mustScalarEq(t, rrReader, `SELECT SUM(v) FROM sub_iso`, "10")
				mustScalarEq(t, rcReader, `SELECT SUM(v) FROM sub_iso`, "10")

				mustExecOK(t, writer, `ROLLBACK TO SAVEPOINT sp2`, 'T')
				mustExecOK(t, writer, `RELEASE SAVEPOINT sp1`, 'T')
				mustScalarEq(t, rrReader, `SELECT SUM(v) FROM sub_iso`, "10")
				mustScalarEq(t, rcReader, `SELECT SUM(v) FROM sub_iso`, "10")

				// Outer COMMIT makes w1+w2 visible atomically to RC reader while RR reader stays pinned.
				mustExecOK(t, writer, `COMMIT`, 'I')
				mustScalarEq(t, rrReader, `SELECT SUM(v) FROM sub_iso`, "10")
				mustScalarEq(t, rcReader, `SELECT SUM(v) FROM sub_iso`, "60")

				mustExecOK(t, rrReader, `COMMIT`, 'I')
				mustExecOK(t, rcReader, `COMMIT`, 'I')
				mustScalarEq(t, rrReader, `SELECT SUM(v) FROM sub_iso`, "60")
			})
		})
	}
}

// TestPGWire_PG17_InsertConflictRegress runs curated upstream PostgreSQL 17
// `insert_conflict` regression and concurrency specs over live pgwire sessions
// for both JSON and native ENGINE=row tables.
//
// References: snissn/gomap#6803 (Part of #6804).
func TestPGWire_PG17_InsertConflictRegress(t *testing.T) {
	for _, eng := range pg17EngineSpecs() {
		t.Run(eng.name, func(t *testing.T) {
			t.Run("DoNothing_And_DoUpdate_Excluded_Where_Returning", func(t *testing.T) {
				env := startPG17TestEnv(t, eng)
				c := dialPG(t, "tcp", env.addr, false)
				defer c.close()

				mustExecOK(t, c, eng.createDDL("ic_basic"), 'I')
				mustExecOK(t, c, eng.insertSQL("ic_basic", "k1", 10), 'I')

				// ON CONFLICT DO NOTHING RETURNING omits skipped row and returns inserted row.
				r1 := mustExecOK(t, c, fmt.Sprintf(
					`INSERT INTO ic_basic (%s, v) VALUES ('k1', 99), ('k2', 20) ON CONFLICT (%s) DO NOTHING RETURNING %s, v`,
					eng.pkCol, eng.pkCol, eng.pkCol,
				), 'I')
				mustRowsEq(t, "DO NOTHING RETURNING", r1.rows, [][]string{{"k2", "20"}})

				// ON CONFLICT DO UPDATE ... WHERE (false) skips update and returns 0 rows.
				r2 := mustExecOK(t, c, fmt.Sprintf(
					`INSERT INTO ic_basic (%s, v) VALUES ('k1', 5) ON CONFLICT (%s) DO UPDATE SET v = EXCLUDED.v WHERE ic_basic.v < EXCLUDED.v RETURNING %s, v`,
					eng.pkCol, eng.pkCol, eng.pkCol,
				), 'I')
				if len(r2.rows) != 0 {
					t.Fatalf("DO UPDATE WHERE false expected 0 rows, got %v", rowsAsStrings(r2.rows))
				}
				mustScalarEq(t, c, fmt.Sprintf(`SELECT v FROM ic_basic WHERE %s = 'k1'`, eng.pkCol), "10")

				// ON CONFLICT DO UPDATE ... WHERE (true) updates using EXCLUDED and returns updated row.
				r3 := mustExecOK(t, c, fmt.Sprintf(
					`INSERT INTO ic_basic (%s, v) VALUES ('k1', 25) ON CONFLICT (%s) DO UPDATE SET v = ic_basic.v + EXCLUDED.v WHERE ic_basic.v < EXCLUDED.v RETURNING %s, v`,
					eng.pkCol, eng.pkCol, eng.pkCol,
				), 'I')
				mustRowsEq(t, "DO UPDATE WHERE true RETURNING", r3.rows, [][]string{{"k1", "35"}})
			})

			t.Run("InsertSelect_OnConflict_Returning", func(t *testing.T) {
				env := startPG17TestEnv(t, eng)
				c := dialPG(t, "tcp", env.addr, false)
				defer c.close()

				mustExecOK(t, c, eng.createSrc("ic_src"), 'I')
				mustExecOK(t, c, eng.createDDL("ic_dst"), 'I')
				mustExecOK(t, c, eng.insertSQL("ic_src", "k1", 5), 'I')
				mustExecOK(t, c, eng.insertSQL("ic_src", "k2", 20), 'I')
				mustExecOK(t, c, eng.insertSQL("ic_dst", "k1", 10), 'I')

				r := mustExecOK(t, c, fmt.Sprintf(
					`INSERT INTO ic_dst (%s, v) SELECT %s, v FROM ic_src ORDER BY %s ON CONFLICT (%s) DO UPDATE SET v = ic_dst.v + EXCLUDED.v RETURNING %s, v`,
					eng.pkCol, eng.pkCol, eng.pkCol, eng.pkCol, eng.pkCol,
				), 'I')
				mustRowsEq(t, "INSERT SELECT ON CONFLICT RETURNING", r.rows, [][]string{{"k1", "15"}, {"k2", "20"}})

				chk := mustExecOK(t, c, fmt.Sprintf(`SELECT %s, v FROM ic_dst ORDER BY %s`, eng.pkCol, eng.pkCol), 'I')
				mustRowsEq(t, "ic_dst final", chk.rows, [][]string{{"k1", "15"}, {"k2", "20"}})
			})

			t.Run("SecondaryUniqueIndex_Conflict", func(t *testing.T) {
				env := startPG17TestEnv(t, eng)
				c := dialPG(t, "tcp", env.addr, false)
				defer c.close()

				if eng.useNative {
					mustExecOK(t, c, `CREATE TABLE ic_uniq (id TEXT NOT NULL PRIMARY KEY, code TEXT NOT NULL, v INT NOT NULL) ENGINE = row`, 'I')
				} else {
					mustExecOK(t, c, `CREATE TABLE ic_uniq WITH (document_format = 'json')`, 'I')
				}
				mustExecOK(t, c, `CREATE UNIQUE INDEX idx_ic_uniq_code ON ic_uniq (code)`, 'I')
				mustExecOK(t, c, fmt.Sprintf(`INSERT INTO ic_uniq (%s, code, v) VALUES ('1', 'alpha', 10), ('2', 'beta', 20)`, eng.pkCol), 'I')

				// Conflict on secondary unique index `code` with DO NOTHING.
				rSkip := mustExecOK(t, c, fmt.Sprintf(
					`INSERT INTO ic_uniq (%s, code, v) VALUES ('99', 'alpha', 999) ON CONFLICT (code) DO NOTHING RETURNING %s, code, v`,
					eng.pkCol, eng.pkCol,
				), 'I')
				if len(rSkip.rows) != 0 {
					t.Fatalf("secondary unique DO NOTHING expected 0 rows, got %v", rowsAsStrings(rSkip.rows))
				}

				// Conflict on secondary unique index `code` with DO UPDATE RETURNING.
				rUpd := mustExecOK(t, c, fmt.Sprintf(
					`INSERT INTO ic_uniq (%s, code, v) VALUES ('99', 'beta', 5) ON CONFLICT (code) DO UPDATE SET v = ic_uniq.v + EXCLUDED.v RETURNING %s, code, v`,
					eng.pkCol, eng.pkCol,
				), 'I')
				mustRowsEq(t, "secondary unique DO UPDATE RETURNING", rUpd.rows, [][]string{{"2", "beta", "25"}})
			})

			t.Run("SQLState_42P10_And_21000", func(t *testing.T) {
				env := startPG17TestEnv(t, eng)
				c := dialPG(t, "tcp", env.addr, false)
				defer c.close()

				mustExecOK(t, c, eng.createDDL("ic_err"), 'I')
				mustExecOK(t, c, eng.insertSQL("ic_err", "k1", 10), 'I')

				// Non-unique column target -> 42P10.
				mustExecErrCode(t, c, fmt.Sprintf(
					`INSERT INTO ic_err (%s, v) VALUES ('k2', 20) ON CONFLICT (v) DO NOTHING`, eng.pkCol,
				), SQLStateInvalidColumnReference, 'I')

				// Affecting same row twice in a single DO UPDATE -> 21000 and atomic rollback.
				mustExecErrCode(t, c, fmt.Sprintf(
					`INSERT INTO ic_err (%s, v) VALUES ('k_new', 1), ('k1', 2), ('k1', 3) ON CONFLICT (%s) DO UPDATE SET v = EXCLUDED.v`,
					eng.pkCol, eng.pkCol,
				), SQLStateCardinalityViolation, 'I')
				mustScalarEq(t, c, `SELECT COUNT(*) FROM ic_err`, "1")
				mustScalarEq(t, c, fmt.Sprintf(`SELECT v FROM ic_err WHERE %s = 'k1'`, eng.pkCol), "10")
			})

			t.Run("OnConflict_InTx_Savepoint_RollbackTo", func(t *testing.T) {
				env := startPG17TestEnv(t, eng)
				c := dialPG(t, "tcp", env.addr, false)
				defer c.close()

				mustExecOK(t, c, eng.createDDL("ic_sp"), 'I')
				mustExecOK(t, c, eng.insertSQL("ic_sp", "k1", 10), 'I')

				mustExecOK(t, c, `BEGIN`, 'T')
				r1 := mustExecOK(t, c, fmt.Sprintf(`%s RETURNING %s, v`, eng.upsertSQL("ic_sp", "k1", 5, true), eng.pkCol), 'T')
				mustRowsEq(t, "tx upsert 1", r1.rows, [][]string{{"k1", "15"}})

				mustExecOK(t, c, `SAVEPOINT sp1`, 'T')
				r2 := mustExecOK(t, c, fmt.Sprintf(`%s RETURNING %s, v`, eng.upsertSQL("ic_sp", "k1", 100, true), eng.pkCol), 'T')
				mustRowsEq(t, "sp1 upsert 2", r2.rows, [][]string{{"k1", "115"}})
				mustExecOK(t, c, fmt.Sprintf(`INSERT INTO ic_sp (%s, v) VALUES ('k2', 20) ON CONFLICT (%s) DO NOTHING`, eng.pkCol, eng.pkCol), 'T')
				mustScalarEq(t, c, `SELECT SUM(v) FROM ic_sp`, "135")

				mustExecOK(t, c, `ROLLBACK TO SAVEPOINT sp1`, 'T')
				mustScalarEq(t, c, `SELECT SUM(v) FROM ic_sp`, "15")
				mustExecOK(t, c, `COMMIT`, 'I')

				chk := mustExecOK(t, c, fmt.Sprintf(`SELECT %s, v FROM ic_sp ORDER BY %s`, eng.pkCol, eng.pkCol), 'I')
				mustRowsEq(t, "ic_sp final", chk.rows, [][]string{{"k1", "15"}})
			})

			t.Run("Concurrent_MultiSession_OnConflict_RR_And_RC", func(t *testing.T) {
				env := startPG17TestEnv(t, eng)
				s1 := dialPG(t, "tcp", env.addr, false)
				defer s1.close()
				s2 := dialPG(t, "tcp", env.addr, false)
				defer s2.close()

				mustExecOK(t, s1, eng.createDDL("ic_conc"), 'I')
				mustExecOK(t, s1, eng.insertSQL("ic_conc", "k1", 10), 'I')

				// 1) REPEATABLE READ: concurrent upserts on same key -> first committer wins, second fails with 40001.
				mustExecOK(t, s1, `BEGIN ISOLATION LEVEL REPEATABLE READ`, 'T')
				mustExecOK(t, s2, `BEGIN ISOLATION LEVEL REPEATABLE READ`, 'T')
				mustExecOK(t, s1, eng.upsertSQL("ic_conc", "k1", 5, true), 'T')
				mustExecOK(t, s2, eng.upsertSQL("ic_conc", "k1", 7, true), 'T')
				mustExecOK(t, s1, `COMMIT`, 'I')
				mustExecErrCode(t, s2, `COMMIT`, SQLStateSerializationFailure, 'I')
				mustScalarEq(t, s1, fmt.Sprintf(`SELECT v FROM ic_conc WHERE %s = 'k1'`, eng.pkCol), "15")

				// 2) READ COMMITTED: s2 opens RC tx before s1 commits, then upserts and observes s1's committed value.
				mustExecOK(t, s1, `BEGIN ISOLATION LEVEL READ COMMITTED`, 'T')
				mustExecOK(t, s2, `BEGIN ISOLATION LEVEL READ COMMITTED`, 'T')
				mustScalarEq(t, s2, fmt.Sprintf(`SELECT v FROM ic_conc WHERE %s = 'k1'`, eng.pkCol), "15")
				mustExecOK(t, s1, eng.upsertSQL("ic_conc", "k1", 10, true), 'T')
				mustExecOK(t, s1, `COMMIT`, 'I')

				// s2 executes ON CONFLICT DO UPDATE in its already-open RC tx: must see 25 and update to 32.
				rRC := mustExecOK(t, s2, fmt.Sprintf(`%s RETURNING %s, v`, eng.upsertSQL("ic_conc", "k1", 7, true), eng.pkCol), 'T')
				mustRowsEq(t, "RC upsert after s1 commit", rRC.rows, [][]string{{"k1", "32"}})
				mustExecOK(t, s2, `COMMIT`, 'I')
				mustScalarEq(t, s1, fmt.Sprintf(`SELECT v FROM ic_conc WHERE %s = 'k1'`, eng.pkCol), "32")

				// 3) Multi-client concurrent autocommit ON CONFLICT DO UPDATE increments with zero lost updates.
				const clients = 4
				const iters = 8
				conns := make([]*pgClient, clients)
				for cid := 0; cid < clients; cid++ {
					conns[cid] = dialPG(t, "tcp", env.addr, false)
					defer conns[cid].close()
				}
				start := make(chan struct{})
				errCh := make(chan error, clients)
				var wg sync.WaitGroup
				for cid := 0; cid < clients; cid++ {
					wg.Add(1)
					go func(id int, c *pgClient) {
						defer wg.Done()
						<-start
						for j := 0; j < iters; j++ {
							r := c.simpleQuery(eng.upsertSQL("ic_conc", "counter", 1, true))
							if r.err != nil {
								errCh <- fmt.Errorf("client %d iter %d: %v", id, j, r.err)
								return
							}
						}
					}(cid, conns[cid])
				}
				close(start)
				wg.Wait()
				close(errCh)
				for err := range errCh {
					t.Fatal(err)
				}
				mustScalarEq(t, s1, fmt.Sprintf(`SELECT v FROM ic_conc WHERE %s = 'counter'`, eng.pkCol), fmt.Sprintf("%d", clients*iters))
			})
		})
	}
}
