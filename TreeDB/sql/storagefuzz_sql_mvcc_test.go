package sql_test

import (
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

type sqlMVCCProfile string

const (
	sqlMVCCProfileDurable        sqlMVCCProfile = "cmdwal_durable"
	sqlMVCCProfileCommandRelaxed sqlMVCCProfile = "cmdwal_relaxed"
	sqlMVCCProfileFastRelaxed    sqlMVCCProfile = "wal_off_relaxed"
)

type sqlMVCCTableMode string

const (
	sqlMVCCTableRow  sqlMVCCTableMode = "row"
	sqlMVCCTableJSON sqlMVCCTableMode = "json"
)

type sqlMVCCRow struct {
	Val int64
	Tag string
}

type sqlMVCCFuzzConfig struct {
	name        string
	profile     sqlMVCCProfile
	tableMode   sqlMVCCTableMode
	seed        int64
	steps       int
	keySpace    int64
	reopenEvery int
}

type sqlMVCCDBHandle struct {
	db      *stdsql.DB
	closeFn func() error
}

func (h *sqlMVCCDBHandle) Close() error {
	if h == nil || h.closeFn == nil {
		return nil
	}
	fn := h.closeFn
	h.closeFn = nil
	h.db = nil
	return fn()
}

func openSQLMVCCFuzzDB(t *testing.T, dir string, profile sqlMVCCProfile) *sqlMVCCDBHandle {
	t.Helper()
	switch profile {
	case sqlMVCCProfileDurable:
		db, err := stdsql.Open("treedb", dir)
		if err != nil {
			t.Fatalf("sql.Open(durable, %q): %v", dir, err)
		}
		db.SetMaxOpenConns(16)
		db.SetMaxIdleConns(8)
		return &sqlMVCCDBHandle{db: db, closeFn: db.Close}

	case sqlMVCCProfileFastRelaxed:
		dsn := dir + "?durability=wal_off_relaxed"
		db, err := stdsql.Open("treedb", dsn)
		if err != nil {
			t.Fatalf("sql.Open(wal_off_relaxed, %q): %v", dsn, err)
		}
		db.SetMaxOpenConns(16)
		db.SetMaxIdleConns(8)
		return &sqlMVCCDBHandle{db: db, closeFn: db.Close}

	case sqlMVCCProfileCommandRelaxed:
		opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, dir)
		opts.MemtableMode = "cow_btree"
		opts.COWMemtableLimits = treedb.StandaloneCOWMemtableLimits()
		opts.BackgroundCheckpointInterval = -1
		opts.BackgroundCheckpointIdleDuration = -1
		owner, err := treedb.Open(opts)
		if err != nil {
			t.Fatalf("treedb.Open(ProfileCommandWALRelaxed, %q): %v", dir, err)
		}
		backend, err := owner.NativeSemanticBackend()
		if err != nil {
			_ = owner.Close()
			t.Fatalf("NativeSemanticBackend(%q): %v", dir, err)
		}
		mgr := collections.NewCollectionManager(backend)
		db := tdbsql.OpenDB(mgr)
		db.SetMaxOpenConns(16)
		db.SetMaxIdleConns(8)
		return &sqlMVCCDBHandle{
			db: db,
			closeFn: func() error {
				var firstErr error
				if err := db.Close(); err != nil {
					firstErr = err
				}
				if err := mgr.Close(); err != nil && firstErr == nil {
					firstErr = err
				}
				if err := owner.Close(); err != nil && firstErr == nil {
					firstErr = err
				}
				return firstErr
			},
		}

	default:
		t.Fatalf("unknown sqlMVCCProfile %q", profile)
		return nil
	}
}

func sqlMVCCSeedOverride(defaultSeed int64) int64 {
	raw := strings.TrimSpace(os.Getenv("TREEDB_STORAGEFUZZ_SEED"))
	if raw == "" {
		return defaultSeed
	}
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return defaultSeed
	}
	return v
}

func cloneSQLMVCCModel(src map[int64]sqlMVCCRow) map[int64]sqlMVCCRow {
	dst := make(map[int64]sqlMVCCRow, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

func restoreSQLMVCCModel(dst, src map[int64]sqlMVCCRow) {
	for k := range dst {
		delete(dst, k)
	}
	for k, v := range src {
		dst[k] = v
	}
}

func createSQLMVCCTable(t *testing.T, db *stdsql.DB, table string, mode sqlMVCCTableMode) {
	t.Helper()
	switch mode {
	case sqlMVCCTableRow:
		ddl := fmt.Sprintf(`CREATE TABLE %s (id BIGINT NOT NULL PRIMARY KEY, val BIGINT NOT NULL, tag TEXT NOT NULL) ENGINE = row`, table)
		if _, err := db.Exec(ddl); err != nil {
			t.Fatalf("CREATE TABLE %s (row): %v", table, err)
		}
		idxDDL := fmt.Sprintf(`CREATE INDEX idx_%s_val ON %s (val)`, table, table)
		if _, err := db.Exec(idxDDL); err != nil {
			t.Fatalf("CREATE INDEX on %s: %v", table, err)
		}
	case sqlMVCCTableJSON:
		ddl := fmt.Sprintf(`CREATE TABLE %s WITH (document_format = 'json')`, table)
		if _, err := db.Exec(ddl); err != nil {
			t.Fatalf("CREATE TABLE %s (json): %v", table, err)
		}
	default:
		t.Fatalf("unknown table mode %q", mode)
	}
}

type sqlQueryExecutor interface {
	ExecContext(ctx context.Context, query string, args ...any) (stdsql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*stdsql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *stdsql.Row
}

func assertSQLRowsAffected(t *testing.T, res stdsql.Result, want int64, label string) {
	t.Helper()
	got, err := res.RowsAffected()
	if err != nil {
		t.Fatalf("%s: RowsAffected() returned error: %v", label, err)
	}
	if got != want {
		t.Fatalf("%s: RowsAffected=%d, want %d", label, got, want)
	}
}

func formatJSONDocID(id int64) string {
	return fmt.Sprintf("k%06d", id)
}

func execSQLMVCCInsertOne(ctx context.Context, q sqlQueryExecutor, table string, mode sqlMVCCTableMode, id, val int64, tag string) (stdsql.Result, error) {
	if mode == sqlMVCCTableJSON {
		return q.ExecContext(ctx, fmt.Sprintf(`INSERT INTO %s (_id, id, val, tag) VALUES (?, ?, ?, ?)`, table), formatJSONDocID(id), id, val, tag)
	}
	return q.ExecContext(ctx, fmt.Sprintf(`INSERT INTO %s (id, val, tag) VALUES (?, ?, ?)`, table), id, val, tag)
}

func execSQLMVCCInsertTwo(ctx context.Context, q sqlQueryExecutor, table string, mode sqlMVCCTableMode, id1, val1 int64, tag1 string, id2, val2 int64, tag2 string) (stdsql.Result, error) {
	if mode == sqlMVCCTableJSON {
		return q.ExecContext(ctx, fmt.Sprintf(`INSERT INTO %s (_id, id, val, tag) VALUES (?, ?, ?, ?), (?, ?, ?, ?)`, table),
			formatJSONDocID(id1), id1, val1, tag1,
			formatJSONDocID(id2), id2, val2, tag2,
		)
	}
	return q.ExecContext(ctx, fmt.Sprintf(`INSERT INTO %s (id, val, tag) VALUES (?, ?, ?), (?, ?, ?)`, table),
		id1, val1, tag1,
		id2, val2, tag2,
	)
}

func execSQLMVCCInsertOnConflictDoNothing(ctx context.Context, q sqlQueryExecutor, table string, mode sqlMVCCTableMode, id, val int64, tag string) (stdsql.Result, error) {
	if mode == sqlMVCCTableJSON {
		return q.ExecContext(ctx, fmt.Sprintf(`INSERT INTO %s (_id, id, val, tag) VALUES (?, ?, ?, ?) ON CONFLICT (_id) DO NOTHING`, table), formatJSONDocID(id), id, val, tag)
	}
	return q.ExecContext(ctx, fmt.Sprintf(`INSERT INTO %s (id, val, tag) VALUES (?, ?, ?) ON CONFLICT (id) DO NOTHING`, table), id, val, tag)
}

func execSQLMVCCInsertOnConflictDoUpdate(ctx context.Context, q sqlQueryExecutor, table string, mode sqlMVCCTableMode, id, val int64, tag string) (stdsql.Result, error) {
	if mode == sqlMVCCTableJSON {
		return q.ExecContext(ctx, fmt.Sprintf(`INSERT INTO %s (_id, id, val, tag) VALUES (?, ?, ?, ?) ON CONFLICT (_id) DO UPDATE SET val = EXCLUDED.val, tag = EXCLUDED.tag`, table), formatJSONDocID(id), id, val, tag)
	}
	return q.ExecContext(ctx, fmt.Sprintf(`INSERT INTO %s (id, val, tag) VALUES (?, ?, ?) ON CONFLICT (id) DO UPDATE SET val = EXCLUDED.val, tag = EXCLUDED.tag`, table), id, val, tag)
}

func verifySQLMVCCFullParity(t *testing.T, ctx context.Context, q sqlQueryExecutor, table string, want map[int64]sqlMVCCRow, label string) {
	t.Helper()

	rows, err := q.QueryContext(ctx, fmt.Sprintf(`SELECT id, val, tag FROM %s ORDER BY id`, table))
	if err != nil {
		t.Fatalf("%s: SELECT ORDER BY id failed: %v", label, err)
	}
	defer func() { _ = rows.Close() }()

	type gotEntry struct {
		id  int64
		row sqlMVCCRow
	}
	var got []gotEntry
	for rows.Next() {
		var id, val int64
		var tag string
		if err := rows.Scan(&id, &val, &tag); err != nil {
			t.Fatalf("%s: rows.Scan failed: %v", label, err)
		}
		got = append(got, gotEntry{id: id, row: sqlMVCCRow{Val: val, Tag: tag}})
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("%s: rows.Err failed: %v", label, err)
	}

	wantIDs := make([]int64, 0, len(want))
	var wantSum int64
	for id, r := range want {
		wantIDs = append(wantIDs, id)
		wantSum += r.Val
	}
	sort.Slice(wantIDs, func(i, j int) bool { return wantIDs[i] < wantIDs[j] })

	if len(got) != len(wantIDs) {
		t.Fatalf("%s: row count mismatch: got %d rows, want %d rows", label, len(got), len(wantIDs))
	}
	for i, wantID := range wantIDs {
		wantRow := want[wantID]
		if got[i].id != wantID || got[i].row != wantRow {
			t.Fatalf("%s: row[%d] mismatch: got (id=%d, val=%d, tag=%q), want (id=%d, val=%d, tag=%q)",
				label, i, got[i].id, got[i].row.Val, got[i].row.Tag, wantID, wantRow.Val, wantRow.Tag)
		}
	}

	var gotCnt int64
	var gotSum stdsql.NullInt64
	if err := q.QueryRowContext(ctx, fmt.Sprintf(`SELECT COUNT(*), SUM(val) FROM %s`, table)).Scan(&gotCnt, &gotSum); err != nil {
		t.Fatalf("%s: SELECT COUNT(*), SUM(val) failed: %v", label, err)
	}
	if gotCnt != int64(len(want)) {
		t.Fatalf("%s: COUNT(*) mismatch: got %d, want %d", label, gotCnt, len(want))
	}
	if len(want) == 0 {
		if gotSum.Valid {
			t.Fatalf("%s: SUM(val) on empty table: got %d, want NULL", label, gotSum.Int64)
		}
	} else {
		if !gotSum.Valid || gotSum.Int64 != wantSum {
			t.Fatalf("%s: SUM(val) mismatch: got (%d, valid=%t), want (%d, valid=true)", label, gotSum.Int64, gotSum.Valid, wantSum)
		}
	}
}

func verifySQLMVCCPoint(t *testing.T, ctx context.Context, q sqlQueryExecutor, table string, id int64, want map[int64]sqlMVCCRow, label string) {
	t.Helper()
	var val int64
	var tag string
	err := q.QueryRowContext(ctx, fmt.Sprintf(`SELECT val, tag FROM %s WHERE id = ?`, table), id).Scan(&val, &tag)
	expected, exists := want[id]
	if !exists {
		if !errors.Is(err, stdsql.ErrNoRows) {
			t.Fatalf("%s: point SELECT id=%d expected ErrNoRows, got (%d, %q, %v)", label, id, val, tag, err)
		}
		return
	}
	if err != nil {
		t.Fatalf("%s: point SELECT id=%d failed: %v", label, id, err)
	}
	if val != expected.Val || tag != expected.Tag {
		t.Fatalf("%s: point SELECT id=%d mismatch: got (%d, %q), want (%d, %q)", label, id, val, tag, expected.Val, expected.Tag)
	}
}

// verifySQLMVCCFailClosedGuards deterministically verifies that fail-closed
// transaction guards (missing-savepoint ROLLBACK TO SAVEPOINT / RELEASE
// SAVEPOINT, nested BEGIN, and DDL inside an active transaction) reject
// cleanly, preserve staged RYOW state, allow commit, and leave no rejected
// catalog entries behind — for both driver-managed (*sql.Tx) and SQL-control
// (BEGIN/COMMIT on *sql.Conn) transactions.
func verifySQLMVCCFailClosedGuards(
	t *testing.T,
	ctx context.Context,
	db *stdsql.DB,
	table string,
	committed map[int64]sqlMVCCRow,
	label string,
) {
	t.Helper()
	const badTable = "bad_tx_ddl_guard"

	runGuards := func(q sqlQueryExecutor, staged map[int64]sqlMVCCRow, sub string, newVal int64, newTag string) {
		res, err := q.ExecContext(ctx, fmt.Sprintf(`UPDATE %s SET val = ?, tag = ? WHERE id = 1`, table), newVal, newTag)
		if err != nil {
			t.Fatalf("%s/%s: stage UPDATE id=1: %v", label, sub, err)
		}
		assertSQLRowsAffected(t, res, 1, label+"/"+sub+"/stage_update")
		staged[1] = sqlMVCCRow{Val: newVal, Tag: newTag}

		guards := []struct {
			name    string
			sql     string
			checkFn func(error) bool
			wantMsg string
		}{
			{
				name:    "rollback_to_missing_savepoint",
				sql:     `ROLLBACK TO SAVEPOINT missing_sp_guard`,
				checkFn: func(e error) bool { return errors.Is(e, tdbsql.ErrSavepointNotFound) },
				wantMsg: "ErrSavepointNotFound",
			},
			{
				name:    "release_missing_savepoint",
				sql:     `RELEASE SAVEPOINT missing_sp_guard`,
				checkFn: func(e error) bool { return errors.Is(e, tdbsql.ErrSavepointNotFound) },
				wantMsg: "ErrSavepointNotFound",
			},
			{
				name:    "nested_begin",
				sql:     `BEGIN`,
				checkFn: func(e error) bool { return errors.Is(e, tdbsql.ErrTransactionsUnsupported) },
				wantMsg: "ErrTransactionsUnsupported",
			},
			{
				name:    "ddl_in_tx",
				sql:     fmt.Sprintf(`CREATE TABLE %s (id BIGINT NOT NULL PRIMARY KEY) ENGINE = row`, badTable),
				checkFn: func(e error) bool { return errors.Is(e, tdbsql.ErrTransactionsUnsupported) },
				wantMsg: "ErrTransactionsUnsupported",
			},
		}

		for _, g := range guards {
			if _, err := q.ExecContext(ctx, g.sql); !g.checkFn(err) {
				t.Fatalf("%s/%s/%s: expected %s, got %v", label, sub, g.name, g.wantMsg, err)
			}
			// Immediately verify staged RYOW state was NOT discarded or poisoned.
			verifySQLMVCCPoint(t, ctx, q, table, 1, staged, label+"/"+sub+"/"+g.name+"/ryow")
		}
	}

	// 1. Driver-managed transaction (*sql.Tx).
	func() {
		tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelSnapshot})
		if err != nil {
			t.Fatalf("%s/driver_tx: BeginTx: %v", label, err)
		}
		txDone := false
		defer func() {
			if !txDone {
				_ = tx.Rollback()
			}
		}()

		staged := cloneSQLMVCCModel(committed)
		runGuards(tx, staged, "driver_tx", 111, "guard_driver")
		if err := tx.Commit(); err != nil {
			t.Fatalf("%s/driver_tx: Commit after guards: %v", label, err)
		}
		txDone = true
		committed[1] = staged[1]
	}()

	verifySQLMVCCPoint(t, ctx, db, table, 1, committed, label+"/driver_tx/post_commit")
	var cnt int64
	if err := db.QueryRowContext(ctx, fmt.Sprintf(`SELECT COUNT(*) FROM %s`, badTable)).Scan(&cnt); !errors.Is(err, collections.ErrCollectionNotFound) {
		t.Fatalf("%s/driver_tx: rejected DDL table %s should not exist (expected ErrCollectionNotFound), got cnt=%d err=%v", label, badTable, cnt, err)
	}

	// 2. SQL-control transaction (BEGIN / COMMIT on *sql.Conn).
	func() {
		conn, err := db.Conn(ctx)
		if err != nil {
			t.Fatalf("%s/sql_tx: db.Conn: %v", label, err)
		}
		defer func() { _ = conn.Close() }()

		if _, err := conn.ExecContext(ctx, `BEGIN`); err != nil {
			t.Fatalf("%s/sql_tx: BEGIN: %v", label, err)
		}
		staged := cloneSQLMVCCModel(committed)
		runGuards(conn, staged, "sql_tx", 112, "guard_sql")
		if _, err := conn.ExecContext(ctx, `COMMIT`); err != nil {
			t.Fatalf("%s/sql_tx: COMMIT after guards: %v", label, err)
		}
		committed[1] = staged[1]
	}()

	verifySQLMVCCPoint(t, ctx, db, table, 1, committed, label+"/sql_tx/post_commit")
	if err := db.QueryRowContext(ctx, fmt.Sprintf(`SELECT COUNT(*) FROM %s`, badTable)).Scan(&cnt); !errors.Is(err, collections.ErrCollectionNotFound) {
		t.Fatalf("%s/sql_tx: rejected DDL table %s should not exist (expected ErrCollectionNotFound), got cnt=%d err=%v", label, badTable, cnt, err)
	}
}

// applyRandomSQLMVCCOp executes one randomized DML / ON CONFLICT / SAVEPOINT /
// RYOW / fail-closed guard operation inside an active transaction (either
// *sql.Tx or *sql.Conn with SQL BEGIN) and updates staged to match exact SQL
// semantics.
func applyRandomSQLMVCCOp(
	t *testing.T,
	ctx context.Context,
	rng *rand.Rand,
	q sqlQueryExecutor,
	table string,
	mode sqlMVCCTableMode,
	keySpace int64,
	staged map[int64]sqlMVCCRow,
	tagPrefix string,
	opSeq int,
	label string,
) {
	t.Helper()
	applyRandomSQLMVCCOpDepth(t, ctx, rng, q, table, mode, keySpace, staged, tagPrefix, opSeq, label, 0)
}

func applyRandomSQLMVCCOpDepth(
	t *testing.T,
	ctx context.Context,
	rng *rand.Rand,
	q sqlQueryExecutor,
	table string,
	mode sqlMVCCTableMode,
	keySpace int64,
	staged map[int64]sqlMVCCRow,
	tagPrefix string,
	opSeq int,
	label string,
	depth int,
) {
	t.Helper()

	pick := rng.Intn(100)
	switch {
	case pick < 16:
		// Single-row INSERT (both new key and duplicate key).
		id := int64(rng.Intn(int(keySpace))) + 1
		val := int64(rng.Intn(401)) - 200
		tag := fmt.Sprintf("%s_i%d", tagPrefix, opSeq)
		res, err := execSQLMVCCInsertOne(ctx, q, table, mode, id, val, tag)
		if _, exists := staged[id]; exists {
			if !errors.Is(err, collections.ErrDocumentExists) {
				t.Fatalf("%s: duplicate INSERT id=%d expected ErrDocumentExists, got %v", label, id, err)
			}
			verifySQLMVCCPoint(t, ctx, q, table, id, staged, label+"/dup_insert_ryow")
			return
		}
		if err != nil {
			t.Fatalf("%s: INSERT id=%d failed: %v", label, id, err)
		}
		assertSQLRowsAffected(t, res, 1, fmt.Sprintf("%s/insert_id=%d", label, id))
		staged[id] = sqlMVCCRow{Val: val, Tag: tag}

	case pick < 24:
		// Multi-row atomic INSERT (2 rows; may contain duplicate with existing or intra-batch duplicate).
		id1 := int64(rng.Intn(int(keySpace))) + 1
		id2 := int64(rng.Intn(int(keySpace))) + 1
		val1 := int64(rng.Intn(401)) - 200
		val2 := int64(rng.Intn(401)) - 200
		tag1 := fmt.Sprintf("%s_m1_%d", tagPrefix, opSeq)
		tag2 := fmt.Sprintf("%s_m2_%d", tagPrefix, opSeq)
		_, exists1 := staged[id1]
		_, exists2 := staged[id2]
		shouldFail := exists1 || exists2 || id1 == id2
		res, err := execSQLMVCCInsertTwo(ctx, q, table, mode, id1, val1, tag1, id2, val2, tag2)
		if shouldFail {
			if !errors.Is(err, collections.ErrDocumentExists) {
				t.Fatalf("%s: multi-row INSERT (%d, %d) expected ErrDocumentExists, got %v", label, id1, id2, err)
			}
			// Atomic failure must not stage either row — verify immediately inside the same tx!
			verifySQLMVCCPoint(t, ctx, q, table, id1, staged, label+"/multi_insert_fail_id1")
			if id2 != id1 {
				verifySQLMVCCPoint(t, ctx, q, table, id2, staged, label+"/multi_insert_fail_id2")
			}
			return
		}
		if err != nil {
			t.Fatalf("%s: multi-row INSERT (%d, %d) failed: %v", label, id1, id2, err)
		}
		assertSQLRowsAffected(t, res, 2, fmt.Sprintf("%s/multi_insert(%d,%d)", label, id1, id2))
		staged[id1] = sqlMVCCRow{Val: val1, Tag: tag1}
		staged[id2] = sqlMVCCRow{Val: val2, Tag: tag2}

	case pick < 34:
		// INSERT ... ON CONFLICT (id/_id) DO NOTHING.
		id := int64(rng.Intn(int(keySpace))) + 1
		val := int64(rng.Intn(401)) - 200
		tag := fmt.Sprintf("%s_ocn%d", tagPrefix, opSeq)
		res, err := execSQLMVCCInsertOnConflictDoNothing(ctx, q, table, mode, id, val, tag)
		if err != nil {
			t.Fatalf("%s: ON CONFLICT DO NOTHING id=%d failed: %v", label, id, err)
		}
		wantAffected := int64(0)
		if _, exists := staged[id]; !exists {
			wantAffected = 1
			staged[id] = sqlMVCCRow{Val: val, Tag: tag}
		}
		assertSQLRowsAffected(t, res, wantAffected, fmt.Sprintf("%s/oc_do_nothing_id=%d", label, id))
		verifySQLMVCCPoint(t, ctx, q, table, id, staged, label+"/oc_do_nothing_ryow")

	case pick < 44:
		// INSERT ... ON CONFLICT (id/_id) DO UPDATE SET val = EXCLUDED.val, tag = EXCLUDED.tag.
		id := int64(rng.Intn(int(keySpace))) + 1
		val := int64(rng.Intn(401)) - 200
		tag := fmt.Sprintf("%s_ocu%d", tagPrefix, opSeq)
		res, err := execSQLMVCCInsertOnConflictDoUpdate(ctx, q, table, mode, id, val, tag)
		if err != nil {
			t.Fatalf("%s: ON CONFLICT DO UPDATE id=%d failed: %v", label, id, err)
		}
		assertSQLRowsAffected(t, res, 1, fmt.Sprintf("%s/oc_do_update_id=%d", label, id))
		staged[id] = sqlMVCCRow{Val: val, Tag: tag}
		verifySQLMVCCPoint(t, ctx, q, table, id, staged, label+"/oc_do_update_ryow")

	case pick < 56:
		// Point UPDATE by id.
		id := int64(rng.Intn(int(keySpace))) + 1
		newVal := int64(rng.Intn(401)) - 200
		newTag := fmt.Sprintf("%s_u%d", tagPrefix, opSeq)
		res, err := q.ExecContext(ctx, fmt.Sprintf(`UPDATE %s SET val = ?, tag = ? WHERE id = ?`, table), newVal, newTag, id)
		if err != nil {
			t.Fatalf("%s: UPDATE id=%d failed: %v", label, id, err)
		}
		_, exists := staged[id]
		wantAffected := int64(0)
		if exists {
			wantAffected = 1
			staged[id] = sqlMVCCRow{Val: newVal, Tag: newTag}
		}
		assertSQLRowsAffected(t, res, wantAffected, fmt.Sprintf("%s/update_id=%d", label, id))

	case pick < 64:
		// Range predicate UPDATE: val = val + delta WHERE val >= lo AND val <= hi.
		lo := int64(rng.Intn(301)) - 150
		hi := lo + int64(rng.Intn(120))
		delta := int64(rng.Intn(21)) - 10
		res, err := q.ExecContext(ctx, fmt.Sprintf(`UPDATE %s SET val = val + ? WHERE val >= ? AND val <= ?`, table), delta, lo, hi)
		if err != nil {
			t.Fatalf("%s: range UPDATE [%d..%d] failed: %v", label, lo, hi, err)
		}
		var wantAffected int64
		for id, r := range staged {
			if r.Val >= lo && r.Val <= hi {
				r.Val += delta
				staged[id] = r
				wantAffected++
			}
		}
		assertSQLRowsAffected(t, res, wantAffected, fmt.Sprintf("%s/range_update[%d..%d]", label, lo, hi))

	case pick < 74:
		// Point DELETE by id.
		id := int64(rng.Intn(int(keySpace))) + 1
		res, err := q.ExecContext(ctx, fmt.Sprintf(`DELETE FROM %s WHERE id = ?`, table), id)
		if err != nil {
			t.Fatalf("%s: DELETE id=%d failed: %v", label, id, err)
		}
		wantAffected := int64(0)
		if _, exists := staged[id]; exists {
			delete(staged, id)
			wantAffected = 1
		}
		assertSQLRowsAffected(t, res, wantAffected, fmt.Sprintf("%s/delete_id=%d", label, id))

	case pick < 79:
		// Predicate DELETE: WHERE val < cutoff.
		cutoff := int64(rng.Intn(201)) - 150
		res, err := q.ExecContext(ctx, fmt.Sprintf(`DELETE FROM %s WHERE val < ?`, table), cutoff)
		if err != nil {
			t.Fatalf("%s: predicate DELETE val<%d failed: %v", label, cutoff, err)
		}
		var wantAffected int64
		for id, r := range staged {
			if r.Val < cutoff {
				delete(staged, id)
				wantAffected++
			}
		}
		assertSQLRowsAffected(t, res, wantAffected, fmt.Sprintf("%s/pred_delete_lt=%d", label, cutoff))

	case pick < 89 && depth == 0:
		// Randomized SAVEPOINT -> speculative DML (+ optional nested savepoint) ->
		// ROLLBACK TO SAVEPOINT or RELEASE SAVEPOINT, verifying full staged parity.
		spOuter := fmt.Sprintf("sp_o_%d", opSeq)
		outerSnap := cloneSQLMVCCModel(staged)
		if _, err := q.ExecContext(ctx, fmt.Sprintf(`SAVEPOINT %s`, spOuter)); err != nil {
			t.Fatalf("%s: SAVEPOINT %s failed: %v", label, spOuter, err)
		}

		subOps := 1 + rng.Intn(2)
		for s := 0; s < subOps; s++ {
			applyRandomSQLMVCCOpDepth(t, ctx, rng, q, table, mode, keySpace, staged, fmt.Sprintf("%s_sp%d", tagPrefix, opSeq), s, fmt.Sprintf("%s/sp_sub%d", label, s), depth+1)
		}

		// Optionally nest an inner savepoint that rolls back and releases.
		if rng.Intn(2) == 0 {
			spInner := fmt.Sprintf("sp_i_%d", opSeq)
			innerSnap := cloneSQLMVCCModel(staged)
			if _, err := q.ExecContext(ctx, fmt.Sprintf(`SAVEPOINT %s`, spInner)); err != nil {
				t.Fatalf("%s: SAVEPOINT %s failed: %v", label, spInner, err)
			}
			applyRandomSQLMVCCOpDepth(t, ctx, rng, q, table, mode, keySpace, staged, fmt.Sprintf("%s_spi%d", tagPrefix, opSeq), 0, label+"/sp_inner", depth+1)
			if _, err := q.ExecContext(ctx, fmt.Sprintf(`ROLLBACK TO SAVEPOINT %s`, spInner)); err != nil {
				t.Fatalf("%s: ROLLBACK TO SAVEPOINT %s failed: %v", label, spInner, err)
			}
			restoreSQLMVCCModel(staged, innerSnap)
			verifySQLMVCCFullParity(t, ctx, q, table, staged, label+"/after_inner_sp_rollback")
			if _, err := q.ExecContext(ctx, fmt.Sprintf(`RELEASE SAVEPOINT %s`, spInner)); err != nil {
				t.Fatalf("%s: RELEASE SAVEPOINT %s failed: %v", label, spInner, err)
			}
		}

		if rng.Intn(100) < 60 {
			if _, err := q.ExecContext(ctx, fmt.Sprintf(`ROLLBACK TO SAVEPOINT %s`, spOuter)); err != nil {
				t.Fatalf("%s: ROLLBACK TO SAVEPOINT %s failed: %v", label, spOuter, err)
			}
			restoreSQLMVCCModel(staged, outerSnap)
			verifySQLMVCCFullParity(t, ctx, q, table, staged, label+"/after_outer_sp_rollback")
			if _, err := q.ExecContext(ctx, fmt.Sprintf(`RELEASE SAVEPOINT %s`, spOuter)); err != nil {
				t.Fatalf("%s: RELEASE SAVEPOINT %s failed: %v", label, spOuter, err)
			}
		} else {
			if _, err := q.ExecContext(ctx, fmt.Sprintf(`RELEASE SAVEPOINT %s`, spOuter)); err != nil {
				t.Fatalf("%s: RELEASE SAVEPOINT %s failed: %v", label, spOuter, err)
			}
			verifySQLMVCCFullParity(t, ctx, q, table, staged, label+"/after_outer_sp_release")
		}

	case pick < 94:
		// RYOW point SELECT.
		id := int64(rng.Intn(int(keySpace))) + 1
		verifySQLMVCCPoint(t, ctx, q, table, id, staged, label+"/ryow_point")

	case pick < 97:
		// RYOW full ORDER BY id + COUNT/SUM parity.
		verifySQLMVCCFullParity(t, ctx, q, table, staged, label+"/ryow_full")

	default:
		// Fail-closed non-poisoning guards inside an active transaction:
		// missing savepoints, nested BEGIN, and DDL must fail closed without
		// poisoning staged state.
		switch rng.Intn(4) {
		case 0:
			if _, err := q.ExecContext(ctx, `ROLLBACK TO SAVEPOINT missing_sp_guard`); !errors.Is(err, tdbsql.ErrSavepointNotFound) {
				t.Fatalf("%s: ROLLBACK TO missing savepoint expected ErrSavepointNotFound, got %v", label, err)
			}
		case 1:
			if _, err := q.ExecContext(ctx, `RELEASE SAVEPOINT missing_sp_guard`); !errors.Is(err, tdbsql.ErrSavepointNotFound) {
				t.Fatalf("%s: RELEASE missing savepoint expected ErrSavepointNotFound, got %v", label, err)
			}
		case 2:
			if _, err := q.ExecContext(ctx, `BEGIN`); !errors.Is(err, tdbsql.ErrTransactionsUnsupported) {
				t.Fatalf("%s: nested BEGIN expected ErrTransactionsUnsupported, got %v", label, err)
			}
		case 3:
			if _, err := q.ExecContext(ctx, `CREATE TABLE bad_tx_ddl (id BIGINT NOT NULL PRIMARY KEY) ENGINE = row`); !errors.Is(err, tdbsql.ErrTransactionsUnsupported) {
				t.Fatalf("%s: DDL inside tx expected ErrTransactionsUnsupported, got %v", label, err)
			}
		}
		// Immediately verify staged state is intact after rejected statement.
		probeID := int64(rng.Intn(int(keySpace))) + 1
		verifySQLMVCCPoint(t, ctx, q, table, probeID, staged, label+"/post_guard_ryow")
	}
}

func runStorageSQLMVCCFuzz(t *testing.T, cfg sqlMVCCFuzzConfig) {
	t.Helper()
	seed := sqlMVCCSeedOverride(cfg.seed)
	rng := rand.New(rand.NewSource(seed))
	ctx := context.Background()

	dir := filepath.Join(t.TempDir(), "sql-mvcc-"+cfg.name)
	handle := openSQLMVCCFuzzDB(t, dir, cfg.profile)
	defer func() {
		if err := handle.Close(); err != nil {
			t.Errorf("final Close(%s, seed=%d): %v", cfg.name, seed, err)
		}
	}()

	const table = "mvcc_items"
	createSQLMVCCTable(t, handle.db, table, cfg.tableMode)

	committed := make(map[int64]sqlMVCCRow)

	// Exercise empty-table parity (COUNT(*)=0, SUM(val) IS NULL) on every profile.
	verifySQLMVCCFullParity(t, ctx, handle.db, table, committed, fmt.Sprintf("%s/seed=%d/empty", cfg.name, seed))

	// Seed a few initial rows so UPDATE/DELETE/conflict paths fire immediately.
	initCount := int64(4)
	if cfg.keySpace < initCount {
		initCount = cfg.keySpace
	}
	for id := int64(1); id <= initCount; id++ {
		val := id * 10
		tag := fmt.Sprintf("seed_%d", id)
		res, err := execSQLMVCCInsertOne(ctx, handle.db, table, cfg.tableMode, id, val, tag)
		if err != nil {
			t.Fatalf("seed INSERT id=%d (seed=%d): %v", id, seed, err)
		}
		assertSQLRowsAffected(t, res, 1, fmt.Sprintf("%s/seed=%d/seed_id=%d", cfg.name, seed, id))
		committed[id] = sqlMVCCRow{Val: val, Tag: tag}
	}
	verifySQLMVCCFullParity(t, ctx, handle.db, table, committed, fmt.Sprintf("%s/seed=%d/init", cfg.name, seed))

	// Deterministically exercise all 5 fail-closed guards on both *sql.Tx and SQL BEGIN/COMMIT.
	verifySQLMVCCFailClosedGuards(t, ctx, handle.db, table, committed, fmt.Sprintf("%s/seed=%d/guards", cfg.name, seed))
	verifySQLMVCCFullParity(t, ctx, handle.db, table, committed, fmt.Sprintf("%s/seed=%d/post_guards", cfg.name, seed))

	for step := 1; step <= cfg.steps; step++ {
		stepLabel := fmt.Sprintf("%s/seed=%d/step=%d", cfg.name, seed, step)
		action := rng.Intn(100)

		switch {
		case action < 60:
			// Driver-managed transaction (db.BeginTx) with concurrent read-only snapshot check.
			func() {
				tx, err := handle.db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelSnapshot})
				if err != nil {
					t.Fatalf("%s: BeginTx failed: %v", stepLabel, err)
				}
				txDone := false
				defer func() {
					if !txDone {
						_ = tx.Rollback()
					}
				}()

				staged := cloneSQLMVCCModel(committed)
				preSnapshot := cloneSQLMVCCModel(committed)

				opCount := 1 + rng.Intn(5)
				for op := 0; op < opCount; op++ {
					applyRandomSQLMVCCOp(t, ctx, rng, tx, table, cfg.tableMode, cfg.keySpace, staged, fmt.Sprintf("d%d", step), op, fmt.Sprintf("%s/op%d", stepLabel, op))
				}

				// Pin a concurrent read-only snapshot BEFORE tx finishes; it must NEVER see staged writes.
				roTx, err := handle.db.BeginTx(ctx, &stdsql.TxOptions{ReadOnly: true, Isolation: stdsql.LevelSnapshot})
				if err != nil {
					t.Fatalf("%s: BeginTx(ReadOnly) failed: %v", stepLabel, err)
				}
				roDone := false
				defer func() {
					if !roDone {
						_ = roTx.Rollback()
					}
				}()

				verifySQLMVCCFullParity(t, ctx, roTx, table, preSnapshot, stepLabel+"/ro_before_end")

				// Verify read-only tx rejects writes fail-closed.
				if rng.Intn(4) == 0 {
					if _, werr := roTx.ExecContext(ctx, fmt.Sprintf(`DELETE FROM %s WHERE id = 1`, table)); !errors.Is(werr, tdbsql.ErrTransactionsUnsupported) {
						t.Fatalf("%s: read-only DELETE expected ErrTransactionsUnsupported, got %v", stepLabel, werr)
					}
				}

				commit := rng.Intn(100) < 65
				if commit {
					if err := tx.Commit(); err != nil {
						t.Fatalf("%s: tx.Commit failed: %v", stepLabel, err)
					}
					txDone = true
					committed = staged
				} else {
					if err := tx.Rollback(); err != nil {
						t.Fatalf("%s: tx.Rollback failed: %v", stepLabel, err)
					}
					txDone = true
				}

				// Even AFTER tx.Commit(), roTx MUST still see preSnapshot (snapshot isolation)!
				verifySQLMVCCFullParity(t, ctx, roTx, table, preSnapshot, stepLabel+"/ro_after_end")
				if err := roTx.Commit(); err != nil {
					t.Fatalf("%s: roTx.Commit failed: %v", stepLabel, err)
				}
				roDone = true
			}()

		case action < 85:
			// SQL transaction control statements (BEGIN / COMMIT / ROLLBACK / conn-close abort) on a pinned *sql.Conn.
			func() {
				conn, err := handle.db.Conn(ctx)
				if err != nil {
					t.Fatalf("%s: db.Conn failed: %v", stepLabel, err)
				}
				connClosed := false
				defer func() {
					if !connClosed {
						_ = conn.Close()
					}
				}()

				beginSQL := `BEGIN`
				if rng.Intn(2) == 0 {
					beginSQL = `BEGIN TRANSACTION;`
				}
				if _, err := conn.ExecContext(ctx, beginSQL); err != nil {
					t.Fatalf("%s: %s failed: %v", stepLabel, beginSQL, err)
				}
				staged := cloneSQLMVCCModel(committed)
				opCount := 1 + rng.Intn(4)
				for op := 0; op < opCount; op++ {
					applyRandomSQLMVCCOp(t, ctx, rng, conn, table, cfg.tableMode, cfg.keySpace, staged, fmt.Sprintf("s%d", step), op, fmt.Sprintf("%s/sqltx_op%d", stepLabel, op))
				}

				endChoice := rng.Intn(100)
				switch {
				case endChoice < 55:
					commitSQL := `COMMIT`
					if rng.Intn(2) == 0 {
						commitSQL = `COMMIT WORK;`
					}
					if _, err := conn.ExecContext(ctx, commitSQL); err != nil {
						t.Fatalf("%s: %s failed: %v", stepLabel, commitSQL, err)
					}
					committed = staged
				case endChoice < 85:
					rbSQL := `ROLLBACK`
					if rng.Intn(2) == 0 {
						rbSQL = `ROLLBACK TRANSACTION;`
					}
					if _, err := conn.ExecContext(ctx, rbSQL); err != nil {
						t.Fatalf("%s: %s failed: %v", stepLabel, rbSQL, err)
					}
				default:
					// Intentionally abandon uncommitted SQL BEGIN by closing conn (ResetSession must abort!).
				}
				if err := conn.Close(); err != nil {
					t.Fatalf("%s: conn.Close failed: %v", stepLabel, err)
				}
				connClosed = true
			}()

		default:
			// Two concurrent transactions: either write-write conflict on same key OR disjoint non-conflicting commit.
			func() {
				tx1, err := handle.db.BeginTx(ctx, nil)
				if err != nil {
					t.Fatalf("%s: conflict tx1 BeginTx: %v", stepLabel, err)
				}
				tx1Done := false
				defer func() {
					if !tx1Done {
						_ = tx1.Rollback()
					}
				}()

				tx2, err := handle.db.BeginTx(ctx, nil)
				if err != nil {
					t.Fatalf("%s: conflict tx2 BeginTx: %v", stepLabel, err)
				}
				tx2Done := false
				defer func() {
					if !tx2Done {
						_ = tx2.Rollback()
					}
				}()

				sameKey := rng.Intn(100) < 65
				id1 := int64(rng.Intn(int(cfg.keySpace))) + 1
				id2 := id1
				if !sameKey && cfg.keySpace > 1 {
					id2 = (id1 % cfg.keySpace) + 1
				}

				applyOne := func(tx *stdsql.Tx, id, val int64, tag string, exists bool) error {
					var res stdsql.Result
					var err error
					if exists {
						res, err = tx.ExecContext(ctx, fmt.Sprintf(`UPDATE %s SET val = ?, tag = ? WHERE id = ?`, table), val, tag, id)
					} else {
						res, err = execSQLMVCCInsertOne(ctx, tx, table, cfg.tableMode, id, val, tag)
					}
					if err != nil {
						return err
					}
					ra, rerr := res.RowsAffected()
					if rerr != nil {
						return fmt.Errorf("RowsAffected: %w", rerr)
					}
					if ra != 1 {
						return fmt.Errorf("RowsAffected=%d, want 1", ra)
					}
					return nil
				}

				val1 := int64(rng.Intn(401)) - 200
				tag1 := fmt.Sprintf("c1_%d", step)
				val2 := int64(rng.Intn(401)) - 200
				tag2 := fmt.Sprintf("c2_%d", step)

				_, exists1 := committed[id1]
				_, exists2 := committed[id2]

				if err := applyOne(tx1, id1, val1, tag1, exists1); err != nil {
					t.Fatalf("%s: tx1 mutate id=%d: %v", stepLabel, id1, err)
				}
				if err := applyOne(tx2, id2, val2, tag2, exists2); err != nil {
					t.Fatalf("%s: tx2 mutate id=%d: %v", stepLabel, id2, err)
				}

				if err := tx1.Commit(); err != nil {
					t.Fatalf("%s: tx1.Commit: %v", stepLabel, err)
				}
				tx1Done = true
				committed[id1] = sqlMVCCRow{Val: val1, Tag: tag1}

				err2 := tx2.Commit()
				tx2Done = true
				if sameKey {
					if !errors.Is(err2, collections.ErrTxnConflict) {
						t.Fatalf("%s: conflicting tx2.Commit on id=%d expected ErrTxnConflict, got %v", stepLabel, id2, err2)
					}
				} else {
					if err2 != nil {
						t.Fatalf("%s: disjoint tx2.Commit (id1=%d, id2=%d) failed: %v", stepLabel, id1, id2, err2)
					}
					committed[id2] = sqlMVCCRow{Val: val2, Tag: tag2}
				}
			}()
		}

		// Verify autocommit parity after every step.
		verifySQLMVCCFullParity(t, ctx, handle.db, table, committed, stepLabel+"/post_step")

		// Periodic close + reopen durability/persistence verification.
		if cfg.reopenEvery > 0 && step%cfg.reopenEvery == 0 {
			if err := handle.Close(); err != nil {
				t.Fatalf("%s: periodic Close failed: %v", stepLabel, err)
			}
			handle = openSQLMVCCFuzzDB(t, dir, cfg.profile)
			verifySQLMVCCFullParity(t, ctx, handle.db, table, committed, stepLabel+"/post_reopen")
		}
	}

	// Final close + reopen verification.
	if err := handle.Close(); err != nil {
		t.Fatalf("%s/seed=%d: final reopen Close failed: %v", cfg.name, seed, err)
	}
	handle = openSQLMVCCFuzzDB(t, dir, cfg.profile)
	verifySQLMVCCFullParity(t, ctx, handle.db, table, committed, fmt.Sprintf("%s/seed=%d/final_reopen", cfg.name, seed))
}

// runSynchronizedSnapshotAndConflictBarrier deterministically proves under
// concurrent goroutines that:
//  1. A pinned read-only snapshot transaction observes the pre-commit value
//     even AFTER a concurrent writer commits a paired transfer.
//  2. Two concurrent writers staging conflicting updates to the same account
//     result in exactly one winner and one collections.ErrTxnConflict loser.
//  3. A fresh reader immediately observes the winning commit's exact balances.
func runSynchronizedSnapshotAndConflictBarrier(
	t *testing.T,
	ctx context.Context,
	db *stdsql.DB,
	table string,
	sharedBalances []atomic.Int64,
	label string,
) {
	t.Helper()

	const (
		winDelta  = int64(17)
		loseDelta = int64(29)
	)
	base1 := sharedBalances[1].Load()
	base2 := sharedBalances[2].Load()

	readerPinned := make(chan struct{})
	w1Staged := make(chan struct{})
	w2Staged := make(chan struct{})
	w1Committed := make(chan struct{})
	w2Done := make(chan struct{})
	errCh := make(chan error, 3)

	var wg sync.WaitGroup
	wg.Add(3)

	// Goroutine 1: Pinned read-only snapshot reader.
	go func() {
		defer wg.Done()
		roTx, err := db.BeginTx(ctx, &stdsql.TxOptions{ReadOnly: true, Isolation: stdsql.LevelSnapshot})
		if err != nil {
			close(readerPinned)
			errCh <- fmt.Errorf("barrier reader BeginTx: %w", err)
			return
		}
		roDone := false
		defer func() {
			if !roDone {
				_ = roTx.Rollback()
			}
		}()

		var v1, v2 int64
		if err := roTx.QueryRowContext(ctx, fmt.Sprintf(`SELECT val FROM %s WHERE id = 1`, table)).Scan(&v1); err != nil {
			close(readerPinned)
			errCh <- fmt.Errorf("barrier reader pre-commit id=1: %w", err)
			return
		}
		if err := roTx.QueryRowContext(ctx, fmt.Sprintf(`SELECT val FROM %s WHERE id = 2`, table)).Scan(&v2); err != nil {
			close(readerPinned)
			errCh <- fmt.Errorf("barrier reader pre-commit id=2: %w", err)
			return
		}
		if v1 != base1 || v2 != base2 {
			close(readerPinned)
			errCh <- fmt.Errorf("barrier reader pre-commit got (%d,%d), want (%d,%d)", v1, v2, base1, base2)
			return
		}
		close(readerPinned)

		<-w2Done

		// Re-read inside the SAME pinned snapshot AFTER w1 committed and w2 conflicted.
		var after1, after2 int64
		if err := roTx.QueryRowContext(ctx, fmt.Sprintf(`SELECT val FROM %s WHERE id = 1`, table)).Scan(&after1); err != nil {
			errCh <- fmt.Errorf("barrier reader post-commit id=1: %w", err)
			return
		}
		if err := roTx.QueryRowContext(ctx, fmt.Sprintf(`SELECT val FROM %s WHERE id = 2`, table)).Scan(&after2); err != nil {
			errCh <- fmt.Errorf("barrier reader post-commit id=2: %w", err)
			return
		}
		if after1 != base1 || after2 != base2 {
			errCh <- fmt.Errorf("barrier reader snapshot isolation violated: got (%d,%d) after concurrent commit, want (%d,%d)", after1, after2, base1, base2)
			return
		}
		if err := roTx.Commit(); err != nil {
			errCh <- fmt.Errorf("barrier reader Commit: %w", err)
			return
		}
		roDone = true
	}()

	// Goroutine 2: Winning writer (paired transfer 1 -> 2 by winDelta).
	go func() {
		defer wg.Done()
		<-readerPinned
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			close(w1Staged)
			close(w1Committed)
			errCh <- fmt.Errorf("barrier w1 BeginTx: %w", err)
			return
		}
		txDone := false
		defer func() {
			if !txDone {
				_ = tx.Rollback()
			}
		}()

		if _, err := tx.ExecContext(ctx, fmt.Sprintf(`UPDATE %s SET val = val - ?, tag = 'barrier_win' WHERE id = 1`, table), winDelta); err != nil {
			close(w1Staged)
			close(w1Committed)
			errCh <- fmt.Errorf("barrier w1 debit: %w", err)
			return
		}
		if _, err := tx.ExecContext(ctx, fmt.Sprintf(`UPDATE %s SET val = val + ?, tag = 'barrier_win' WHERE id = 2`, table), winDelta); err != nil {
			close(w1Staged)
			close(w1Committed)
			errCh <- fmt.Errorf("barrier w1 credit: %w", err)
			return
		}
		close(w1Staged)

		<-w2Staged
		if err := tx.Commit(); err != nil {
			close(w1Committed)
			errCh <- fmt.Errorf("barrier w1 Commit: %w", err)
			return
		}
		txDone = true
		sharedBalances[1].Add(-winDelta)
		sharedBalances[2].Add(winDelta)
		close(w1Committed)
	}()

	// Goroutine 3: Conflicting writer (stages competing transfer on account 1, commits after w1 -> MUST get ErrTxnConflict).
	go func() {
		defer wg.Done()
		defer close(w2Done)
		<-w1Staged
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			close(w2Staged)
			errCh <- fmt.Errorf("barrier w2 BeginTx: %w", err)
			return
		}
		txDone := false
		defer func() {
			if !txDone {
				_ = tx.Rollback()
			}
		}()

		if _, err := tx.ExecContext(ctx, fmt.Sprintf(`UPDATE %s SET val = val - ?, tag = 'aborted_barrier_lose' WHERE id = 1`, table), loseDelta); err != nil {
			close(w2Staged)
			errCh <- fmt.Errorf("barrier w2 debit: %w", err)
			return
		}
		if _, err := tx.ExecContext(ctx, fmt.Sprintf(`UPDATE %s SET val = val + ?, tag = 'aborted_barrier_lose' WHERE id = 2`, table), loseDelta); err != nil {
			close(w2Staged)
			errCh <- fmt.Errorf("barrier w2 credit: %w", err)
			return
		}
		close(w2Staged)

		<-w1Committed
		err = tx.Commit()
		txDone = true
		if !errors.Is(err, collections.ErrTxnConflict) {
			errCh <- fmt.Errorf("barrier w2 Commit expected ErrTxnConflict, got %v", err)
			return
		}
	}()

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("%s: %v", label, err)
	}

	// Fresh reader must immediately observe w1's winning commit.
	var fresh1, fresh2 int64
	if err := db.QueryRowContext(ctx, fmt.Sprintf(`SELECT val FROM %s WHERE id = 1`, table)).Scan(&fresh1); err != nil {
		t.Fatalf("%s: fresh read id=1: %v", label, err)
	}
	if err := db.QueryRowContext(ctx, fmt.Sprintf(`SELECT val FROM %s WHERE id = 2`, table)).Scan(&fresh2); err != nil {
		t.Fatalf("%s: fresh read id=2: %v", label, err)
	}
	if fresh1 != base1-winDelta || fresh2 != base2+winDelta {
		t.Fatalf("%s: fresh read got (%d,%d), want (%d,%d)", label, fresh1, fresh2, base1-winDelta, base2+winDelta)
	}
}

func runStorageSQLMVCCRaceChaos(t *testing.T, profile sqlMVCCProfile, mode sqlMVCCTableMode, seed int64) {
	t.Helper()
	seed = sqlMVCCSeedOverride(seed)
	ctx := context.Background()

	dir := filepath.Join(t.TempDir(), fmt.Sprintf("sql-mvcc-race-%s-%s", profile, mode))
	handle := openSQLMVCCFuzzDB(t, dir, profile)
	defer func() {
		if err := handle.Close(); err != nil {
			t.Errorf("final Close(race/%s/%s, seed=%d): %v", profile, mode, seed, err)
		}
	}()

	const (
		table           = "mvcc_race"
		sharedAccounts  = 8
		initialBalance  = int64(1000)
		expectedSum     = sharedAccounts * initialBalance
		numWriters      = 4
		numReaders      = 3
		writerRounds    = 35
		disjointBaseID  = int64(100)
		disjointStride  = int64(100)
		disjointKeySpan = int64(16)
	)

	createSQLMVCCTable(t, handle.db, table, mode)

	// Seed Partition A: shared accounts 1..sharedAccounts with tracked per-account balances.
	sharedBalances := make([]atomic.Int64, sharedAccounts+1)
	for id := int64(1); id <= sharedAccounts; id++ {
		res, err := execSQLMVCCInsertOne(ctx, handle.db, table, mode, id, initialBalance, "acct_init")
		if err != nil {
			t.Fatalf("seed shared account %d: %v", id, err)
		}
		assertSQLRowsAffected(t, res, 1, fmt.Sprintf("race/seed_acct=%d", id))
		sharedBalances[id].Store(initialBalance)
	}

	// Phase 1: Deterministic synchronized snapshot-overlap & write-write conflict barrier.
	runSynchronizedSnapshotAndConflictBarrier(
		t, ctx, handle.db, table, sharedBalances,
		fmt.Sprintf("race/%s/%s/seed=%d/barrier", profile, mode, seed),
	)

	// Track exact acknowledged commits per disjoint writer partition (Partition B).
	ackedPartitions := make([]map[int64]sqlMVCCRow, numWriters)
	for w := 0; w < numWriters; w++ {
		ackedPartitions[w] = make(map[int64]sqlMVCCRow)
	}

	errCh := make(chan error, 1)
	var failed atomic.Bool
	reportErr := func(err error) {
		if failed.CompareAndSwap(false, true) {
			errCh <- err
		}
	}

	var completedReaderIters atomic.Int64
	var committedTransfers atomic.Int64

	stopReaders := make(chan struct{})
	var writerWG sync.WaitGroup
	var readerWG sync.WaitGroup

	// Phase 2: Concurrent chaotic snapshot-isolated readers + contending/disjoint writers.
	for r := 0; r < numReaders; r++ {
		readerWG.Add(1)
		go func(rid int) {
			defer readerWG.Done()
			rng := rand.New(rand.NewSource(seed + 1000 + int64(rid)))
			for {
				if failed.Load() {
					return
				}
				select {
				case <-stopReaders:
					return
				default:
				}

				roTx, err := handle.db.BeginTx(ctx, &stdsql.TxOptions{ReadOnly: true, Isolation: stdsql.LevelSnapshot})
				if err != nil {
					reportErr(fmt.Errorf("reader %d BeginTx(ReadOnly): %w", rid, err))
					return
				}

				snap1, sum1, err := readSharedAccountSnapshot(ctx, roTx, table, sharedAccounts)
				if err != nil {
					_ = roTx.Rollback()
					reportErr(fmt.Errorf("reader %d first snapshot read: %w", rid, err))
					return
				}
				if len(snap1) != sharedAccounts {
					_ = roTx.Rollback()
					reportErr(fmt.Errorf("reader %d first snapshot count=%d, want %d", rid, len(snap1), sharedAccounts))
					return
				}
				if sum1 != expectedSum {
					_ = roTx.Rollback()
					reportErr(fmt.Errorf("reader %d observed torn/non-atomic shared sum=%d, want %d (rows=%v)", rid, sum1, expectedSum, snap1))
					return
				}
				for id, row := range snap1 {
					if strings.HasPrefix(row.Tag, "aborted_") {
						_ = roTx.Rollback()
						reportErr(fmt.Errorf("reader %d observed leaked aborted tag on id=%d: %q", rid, id, row.Tag))
						return
					}
				}

				// Check aggregate parity inside the same pinned snapshot.
				var aggCnt int64
				var aggSum int64
				if err := roTx.QueryRowContext(ctx, fmt.Sprintf(`SELECT COUNT(*), SUM(val) FROM %s WHERE id <= ?`, table), sharedAccounts).Scan(&aggCnt, &aggSum); err != nil {
					_ = roTx.Rollback()
					reportErr(fmt.Errorf("reader %d aggregate read: %w", rid, err))
					return
				}
				if aggCnt != sharedAccounts || aggSum != expectedSum {
					_ = roTx.Rollback()
					reportErr(fmt.Errorf("reader %d aggregate mismatch: cnt=%d sum=%d, want cnt=%d sum=%d", rid, aggCnt, aggSum, sharedAccounts, expectedSum))
					return
				}

				// Yield briefly while writers commit concurrently, then re-read the SAME pinned snapshot.
				time.Sleep(time.Duration(1+rng.Intn(3)) * time.Millisecond)

				snap2, sum2, err := readSharedAccountSnapshot(ctx, roTx, table, sharedAccounts)
				if err != nil {
					_ = roTx.Rollback()
					reportErr(fmt.Errorf("reader %d second snapshot read: %w", rid, err))
					return
				}
				if sum2 != sum1 || len(snap2) != len(snap1) {
					_ = roTx.Rollback()
					reportErr(fmt.Errorf("reader %d snapshot drift: sum1=%d sum2=%d len1=%d len2=%d", rid, sum1, sum2, len(snap1), len(snap2)))
					return
				}
				for id, r1 := range snap1 {
					if r2, ok := snap2[id]; !ok || r2 != r1 {
						_ = roTx.Rollback()
						reportErr(fmt.Errorf("reader %d non-repeatable read on id=%d: first=%+v second=%+v", rid, id, r1, r2))
						return
					}
				}

				// Also verify no aborted sentinel tag leaks anywhere in Partition B.
				rowsB, err := roTx.QueryContext(ctx, fmt.Sprintf(`SELECT id, tag FROM %s WHERE id >= ?`, table), disjointBaseID)
				if err != nil {
					_ = roTx.Rollback()
					reportErr(fmt.Errorf("reader %d partition B scan: %w", rid, err))
					return
				}
				for rowsB.Next() {
					var id int64
					var tag string
					if err := rowsB.Scan(&id, &tag); err != nil {
						_ = rowsB.Close()
						_ = roTx.Rollback()
						reportErr(fmt.Errorf("reader %d partition B scan row: %w", rid, err))
						return
					}
					if strings.HasPrefix(tag, "aborted_") {
						_ = rowsB.Close()
						_ = roTx.Rollback()
						reportErr(fmt.Errorf("reader %d observed leaked aborted tag on partition B id=%d: %q", rid, id, tag))
						return
					}
				}
				if err := rowsB.Err(); err != nil {
					_ = rowsB.Close()
					_ = roTx.Rollback()
					reportErr(fmt.Errorf("reader %d partition B rows.Err: %w", rid, err))
					return
				}
				_ = rowsB.Close()

				if err := roTx.Commit(); err != nil {
					reportErr(fmt.Errorf("reader %d roTx.Commit: %w", rid, err))
					return
				}
				completedReaderIters.Add(1)
			}
		}(r)
	}

	// Concurrent writer sessions.
	for w := 0; w < numWriters; w++ {
		writerWG.Add(1)
		go func(wid int) {
			defer writerWG.Done()
			rng := rand.New(rand.NewSource(seed + 100 + int64(wid)))
			myBase := disjointBaseID + int64(wid)*disjointStride
			myModel := ackedPartitions[wid]

			for round := 0; round < writerRounds; round++ {
				if failed.Load() {
					return
				}

				if round%2 == 0 {
					// Partition A: atomic paired transfer across shared accounts (contending across writers).
					a := int64(rng.Intn(sharedAccounts)) + 1
					b := int64(rng.Intn(sharedAccounts-1)) + 1
					if b >= a {
						b++
					}
					delta := int64(1 + rng.Intn(50))
					willRollback := rng.Intn(100) < 25
					tag := fmt.Sprintf("xfer_w%d_r%d", wid, round)
					if willRollback {
						tag = fmt.Sprintf("aborted_xfer_w%d_r%d", wid, round)
					}

					tx, err := handle.db.BeginTx(ctx, nil)
					if err != nil {
						reportErr(fmt.Errorf("writer %d round %d BeginTx(A): %w", wid, round, err))
						return
					}
					resA, err := tx.ExecContext(ctx, fmt.Sprintf(`UPDATE %s SET val = val - ?, tag = ? WHERE id = ?`, table), delta, tag, a)
					if err != nil {
						_ = tx.Rollback()
						reportErr(fmt.Errorf("writer %d round %d debit id=%d: %w", wid, round, a, err))
						return
					}
					if ra, rerr := resA.RowsAffected(); rerr != nil || ra != 1 {
						_ = tx.Rollback()
						reportErr(fmt.Errorf("writer %d round %d debit id=%d RowsAffected=(%d,%v), want (1,nil)", wid, round, a, ra, rerr))
						return
					}
					resB, err := tx.ExecContext(ctx, fmt.Sprintf(`UPDATE %s SET val = val + ?, tag = ? WHERE id = ?`, table), delta, tag, b)
					if err != nil {
						_ = tx.Rollback()
						reportErr(fmt.Errorf("writer %d round %d credit id=%d: %w", wid, round, b, err))
						return
					}
					if ra, rerr := resB.RowsAffected(); rerr != nil || ra != 1 {
						_ = tx.Rollback()
						reportErr(fmt.Errorf("writer %d round %d credit id=%d RowsAffected=(%d,%v), want (1,nil)", wid, round, b, ra, rerr))
						return
					}
					if willRollback {
						if err := tx.Rollback(); err != nil {
							reportErr(fmt.Errorf("writer %d round %d Rollback(A): %w", wid, round, err))
							return
						}
						continue
					}
					if err := tx.Commit(); err != nil {
						if errors.Is(err, collections.ErrTxnConflict) {
							continue
						}
						reportErr(fmt.Errorf("writer %d round %d Commit(A): %w", wid, round, err))
						return
					}
					// Commit succeeded: record exact commutative balance deltas!
					sharedBalances[a].Add(-delta)
					sharedBalances[b].Add(delta)
					committedTransfers.Add(1)
				} else {
					// Partition B: disjoint per-writer key range (zero cross-writer conflicts, exact acked model).
					willRollback := rng.Intn(100) < 30
					useSQLBegin := rng.Intn(3) == 0
					staged := cloneSQLMVCCModel(myModel)

					var execQ sqlQueryExecutor
					var tx *stdsql.Tx
					var conn *stdsql.Conn
					var err error

					if useSQLBegin {
						conn, err = handle.db.Conn(ctx)
						if err != nil {
							reportErr(fmt.Errorf("writer %d round %d db.Conn(B): %w", wid, round, err))
							return
						}
						if _, err := conn.ExecContext(ctx, `BEGIN`); err != nil {
							_ = conn.Close()
							reportErr(fmt.Errorf("writer %d round %d SQL BEGIN(B): %w", wid, round, err))
							return
						}
						execQ = conn
					} else {
						tx, err = handle.db.BeginTx(ctx, nil)
						if err != nil {
							reportErr(fmt.Errorf("writer %d round %d BeginTx(B): %w", wid, round, err))
							return
						}
						execQ = tx
					}

					abortB := func() {
						if tx != nil {
							_ = tx.Rollback()
						}
						if conn != nil {
							_ = conn.Close()
						}
					}

					ops := 1 + rng.Intn(3)
					for op := 0; op < ops; op++ {
						id := myBase + int64(rng.Intn(int(disjointKeySpan)))
						val := int64(rng.Intn(501)) - 250
						tag := fmt.Sprintf("w%d_r%d_o%d", wid, round, op)
						if willRollback {
							tag = fmt.Sprintf("aborted_w%d_r%d_o%d", wid, round, op)
						}
						_, exists := staged[id]
						switch rng.Intn(3) {
						case 0: // INSERT or UPDATE
							if !exists {
								res, err := execSQLMVCCInsertOne(ctx, execQ, table, mode, id, val, tag)
								if err != nil {
									abortB()
									reportErr(fmt.Errorf("writer %d round %d INSERT id=%d: %w", wid, round, id, err))
									return
								}
								if ra, rerr := res.RowsAffected(); rerr != nil || ra != 1 {
									abortB()
									reportErr(fmt.Errorf("writer %d round %d INSERT id=%d RowsAffected=(%d,%v), want (1,nil)", wid, round, id, ra, rerr))
									return
								}
							} else {
								res, err := execQ.ExecContext(ctx, fmt.Sprintf(`UPDATE %s SET val = ?, tag = ? WHERE id = ?`, table), val, tag, id)
								if err != nil {
									abortB()
									reportErr(fmt.Errorf("writer %d round %d UPDATE id=%d: %w", wid, round, id, err))
									return
								}
								if ra, rerr := res.RowsAffected(); rerr != nil || ra != 1 {
									abortB()
									reportErr(fmt.Errorf("writer %d round %d UPDATE id=%d RowsAffected=(%d,%v), want (1,nil)", wid, round, id, ra, rerr))
									return
								}
							}
							staged[id] = sqlMVCCRow{Val: val, Tag: tag}
						case 1: // DELETE
							res, err := execQ.ExecContext(ctx, fmt.Sprintf(`DELETE FROM %s WHERE id = ?`, table), id)
							if err != nil {
								abortB()
								reportErr(fmt.Errorf("writer %d round %d DELETE id=%d: %w", wid, round, id, err))
								return
							}
							wantRA := int64(0)
							if exists {
								wantRA = 1
							}
							if ra, rerr := res.RowsAffected(); rerr != nil || ra != wantRA {
								abortB()
								reportErr(fmt.Errorf("writer %d round %d DELETE id=%d RowsAffected=(%d,%v), want (%d,nil)", wid, round, id, ra, rerr, wantRA))
								return
							}
							delete(staged, id)
						case 2: // RYOW point read
							var gotVal int64
							var gotTag string
							qerr := execQ.QueryRowContext(ctx, fmt.Sprintf(`SELECT val, tag FROM %s WHERE id = ?`, table), id).Scan(&gotVal, &gotTag)
							wantRow, wantExists := staged[id]
							if !wantExists {
								if !errors.Is(qerr, stdsql.ErrNoRows) {
									abortB()
									reportErr(fmt.Errorf("writer %d round %d RYOW id=%d expected ErrNoRows, got (%d,%q,%v)", wid, round, id, gotVal, gotTag, qerr))
									return
								}
							} else if qerr != nil || gotVal != wantRow.Val || gotTag != wantRow.Tag {
								abortB()
								reportErr(fmt.Errorf("writer %d round %d RYOW id=%d mismatch: got (%d,%q,%v) want (%d,%q)", wid, round, id, gotVal, gotTag, qerr, wantRow.Val, wantRow.Tag))
								return
							}
						}
					}

					if willRollback {
						if tx != nil {
							if err := tx.Rollback(); err != nil {
								reportErr(fmt.Errorf("writer %d round %d Rollback(B): %w", wid, round, err))
								return
							}
						} else {
							if rng.Intn(2) == 0 {
								if _, err := conn.ExecContext(ctx, `ROLLBACK`); err != nil {
									_ = conn.Close()
									reportErr(fmt.Errorf("writer %d round %d SQL ROLLBACK(B): %w", wid, round, err))
									return
								}
							}
							// Otherwise intentionally abandon uncommitted SQL BEGIN on conn.Close().
							if err := conn.Close(); err != nil {
								reportErr(fmt.Errorf("writer %d round %d conn.Close(B): %w", wid, round, err))
								return
							}
						}
						continue
					}

					if tx != nil {
						if err := tx.Commit(); err != nil {
							reportErr(fmt.Errorf("writer %d round %d Commit(B): %w", wid, round, err))
							return
						}
					} else {
						if _, err := conn.ExecContext(ctx, `COMMIT`); err != nil {
							_ = conn.Close()
							reportErr(fmt.Errorf("writer %d round %d SQL COMMIT(B): %w", wid, round, err))
							return
						}
						if err := conn.Close(); err != nil {
							reportErr(fmt.Errorf("writer %d round %d conn.Close after COMMIT(B): %w", wid, round, err))
							return
						}
					}
					myModel = staged
					ackedPartitions[wid] = myModel
				}
			}
		}(w)
	}

	writerWG.Wait()
	close(stopReaders)
	readerWG.Wait()

	select {
	case err := <-errCh:
		t.Fatalf("race chaos error (profile=%s, mode=%s, seed=%d): %v", profile, mode, seed, err)
	default:
	}

	if committedTransfers.Load() == 0 {
		t.Fatalf("race chaos (profile=%s, mode=%s, seed=%d): zero Partition A transfers committed", profile, mode, seed)
	}
	if completedReaderIters.Load() == 0 {
		t.Fatalf("race chaos (profile=%s, mode=%s, seed=%d): zero snapshot reader iterations completed", profile, mode, seed)
	}

	// Close and reopen from disk, then verify:
	// 1. Partition A (shared accounts) matches EVERY exact per-account tracked balance AND SUM(val) == expectedSum, with zero aborted tags.
	// 2. Partition B matches the exact union of all acknowledged committed transactions across all writers.
	if err := handle.Close(); err != nil {
		t.Fatalf("post-race Close(profile=%s, mode=%s, seed=%d): %v", profile, mode, seed, err)
	}
	handle = openSQLMVCCFuzzDB(t, dir, profile)

	snapA, sumA, err := readSharedAccountSnapshot(ctx, handle.db, table, sharedAccounts)
	if err != nil {
		t.Fatalf("post-reopen Partition A read: %v", err)
	}
	if len(snapA) != sharedAccounts || sumA != expectedSum {
		t.Fatalf("post-reopen Partition A mismatch: count=%d sum=%d, want count=%d sum=%d", len(snapA), sumA, sharedAccounts, expectedSum)
	}
	for id := int64(1); id <= sharedAccounts; id++ {
		row, ok := snapA[id]
		if !ok {
			t.Fatalf("post-reopen Partition A missing account id=%d", id)
		}
		if strings.HasPrefix(row.Tag, "aborted_") {
			t.Fatalf("post-reopen Partition A leaked aborted tag on id=%d: %q", id, row.Tag)
		}
		wantBal := sharedBalances[id].Load()
		if row.Val != wantBal {
			t.Fatalf("post-reopen Partition A account id=%d balance=%d, want exact acknowledged balance=%d", id, row.Val, wantBal)
		}
	}

	wantB := make(map[int64]sqlMVCCRow)
	var wantBSum int64
	for _, part := range ackedPartitions {
		for id, row := range part {
			wantB[id] = row
			wantBSum += row.Val
		}
	}
	wantBIDs := make([]int64, 0, len(wantB))
	for id := range wantB {
		wantBIDs = append(wantBIDs, id)
	}
	sort.Slice(wantBIDs, func(i, j int) bool { return wantBIDs[i] < wantBIDs[j] })

	rowsB, err := handle.db.QueryContext(ctx, fmt.Sprintf(`SELECT id, val, tag FROM %s WHERE id >= ? ORDER BY id`, table), disjointBaseID)
	if err != nil {
		t.Fatalf("post-reopen Partition B SELECT: %v", err)
	}
	defer func() { _ = rowsB.Close() }()

	idx := 0
	for rowsB.Next() {
		var id, val int64
		var tag string
		if err := rowsB.Scan(&id, &val, &tag); err != nil {
			t.Fatalf("post-reopen Partition B scan: %v", err)
		}
		if idx >= len(wantBIDs) {
			t.Fatalf("post-reopen Partition B extra row: id=%d val=%d tag=%q beyond want len=%d", id, val, tag, len(wantBIDs))
		}
		wantID := wantBIDs[idx]
		wantRow := wantB[wantID]
		if id != wantID || val != wantRow.Val || tag != wantRow.Tag {
			t.Fatalf("post-reopen Partition B row[%d] mismatch: got (id=%d, val=%d, tag=%q), want (id=%d, val=%d, tag=%q)",
				idx, id, val, tag, wantID, wantRow.Val, wantRow.Tag)
		}
		idx++
	}
	if err := rowsB.Err(); err != nil {
		t.Fatalf("post-reopen Partition B rows.Err: %v", err)
	}
	if idx != len(wantBIDs) {
		t.Fatalf("post-reopen Partition B row count=%d, want %d", idx, len(wantBIDs))
	}

	var totalCnt int64
	var totalSum stdsql.NullInt64
	if err := handle.db.QueryRowContext(ctx, fmt.Sprintf(`SELECT COUNT(*), SUM(val) FROM %s`, table)).Scan(&totalCnt, &totalSum); err != nil {
		t.Fatalf("post-reopen total COUNT/SUM: %v", err)
	}
	wantTotalCnt := int64(sharedAccounts + len(wantB))
	wantTotalSum := expectedSum + wantBSum
	if totalCnt != wantTotalCnt || !totalSum.Valid || totalSum.Int64 != wantTotalSum {
		t.Fatalf("post-reopen total parity mismatch: got (cnt=%d, sum=%d valid=%t), want (cnt=%d, sum=%d)",
			totalCnt, totalSum.Int64, totalSum.Valid, wantTotalCnt, wantTotalSum)
	}
}

func readSharedAccountSnapshot(ctx context.Context, q sqlQueryExecutor, table string, maxID int64) (map[int64]sqlMVCCRow, int64, error) {
	rows, err := q.QueryContext(ctx, fmt.Sprintf(`SELECT id, val, tag FROM %s WHERE id <= ? ORDER BY id`, table), maxID)
	if err != nil {
		return nil, 0, err
	}
	defer func() { _ = rows.Close() }()

	out := make(map[int64]sqlMVCCRow, maxID)
	var sum int64
	for rows.Next() {
		var id, val int64
		var tag string
		if err := rows.Scan(&id, &val, &tag); err != nil {
			return nil, 0, err
		}
		out[id] = sqlMVCCRow{Val: val, Tag: tag}
		sum += val
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	return out, sum, nil
}

func TestStorageSQLMVCCSmoke(t *testing.T) {
	t.Run("cmdwal_durable_row", func(t *testing.T) {
		runStorageSQLMVCCFuzz(t, sqlMVCCFuzzConfig{
			name:        "smoke_cmdwal_durable_row",
			profile:     sqlMVCCProfileDurable,
			tableMode:   sqlMVCCTableRow,
			seed:        2026066701,
			steps:       36,
			keySpace:    12,
			reopenEvery: 18,
		})
	})

	t.Run("wal_off_relaxed_json", func(t *testing.T) {
		runStorageSQLMVCCFuzz(t, sqlMVCCFuzzConfig{
			name:        "smoke_wal_off_relaxed_json",
			profile:     sqlMVCCProfileFastRelaxed,
			tableMode:   sqlMVCCTableJSON,
			seed:        2026066702,
			steps:       36,
			keySpace:    12,
			reopenEvery: 18,
		})
	})
}

func TestStorageSQLMVCCStress(t *testing.T) {
	if os.Getenv("TREEDB_STORAGEFUZZ_STRESS") != "1" {
		t.Skip("set TREEDB_STORAGEFUZZ_STRESS=1 to run SQL MVCC storagefuzz stress suite")
	}

	cases := []sqlMVCCFuzzConfig{
		{
			name:        "stress_cmdwal_durable_row",
			profile:     sqlMVCCProfileDurable,
			tableMode:   sqlMVCCTableRow,
			seed:        2026066711,
			steps:       120,
			keySpace:    24,
			reopenEvery: 30,
		},
		{
			name:        "stress_cmdwal_durable_json",
			profile:     sqlMVCCProfileDurable,
			tableMode:   sqlMVCCTableJSON,
			seed:        2026066712,
			steps:       120,
			keySpace:    24,
			reopenEvery: 30,
		},
		{
			name:        "stress_cmdwal_relaxed_row",
			profile:     sqlMVCCProfileCommandRelaxed,
			tableMode:   sqlMVCCTableRow,
			seed:        2026066713,
			steps:       120,
			keySpace:    24,
			reopenEvery: 30,
		},
		{
			name:        "stress_cmdwal_relaxed_json",
			profile:     sqlMVCCProfileCommandRelaxed,
			tableMode:   sqlMVCCTableJSON,
			seed:        2026066714,
			steps:       120,
			keySpace:    24,
			reopenEvery: 30,
		},
		{
			name:        "stress_wal_off_relaxed_json",
			profile:     sqlMVCCProfileFastRelaxed,
			tableMode:   sqlMVCCTableJSON,
			seed:        2026066715,
			steps:       120,
			keySpace:    24,
			reopenEvery: 30,
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			runStorageSQLMVCCFuzz(t, tc)
		})
	}
}

func TestStorageSQLMVCCRaceStress(t *testing.T) {
	if os.Getenv("TREEDB_STORAGEFUZZ_STRESS") != "1" {
		t.Skip("set TREEDB_STORAGEFUZZ_STRESS=1 to run SQL MVCC race stress suite")
	}

	for _, tc := range []struct {
		name    string
		profile sqlMVCCProfile
		mode    sqlMVCCTableMode
		seed    int64
	}{
		{"cmdwal_durable_row", sqlMVCCProfileDurable, sqlMVCCTableRow, 2026066721},
		{"cmdwal_relaxed_row", sqlMVCCProfileCommandRelaxed, sqlMVCCTableRow, 2026066722},
		{"wal_off_relaxed_json", sqlMVCCProfileFastRelaxed, sqlMVCCTableJSON, 2026066723},
	} {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			runStorageSQLMVCCRaceChaos(t, tc.profile, tc.mode, tc.seed)
		})
	}
}
