package sql_test

import (
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func boolPtr(v bool) *bool { return &v }

func TestParseExplainOptions(t *testing.T) {
	tests := []struct {
		name     string
		sql      string
		wantOpts *tdbsql.ExplainOptions
	}{
		{
			name:     "plain_explain",
			sql:      `EXPLAIN SELECT id FROM items`,
			wantOpts: nil,
		},
		{
			name:     "costs_off",
			sql:      `EXPLAIN (COSTS OFF) SELECT id FROM items`,
			wantOpts: &tdbsql.ExplainOptions{Costs: boolPtr(false)},
		},
		{
			name:     "costs_on",
			sql:      `EXPLAIN (COSTS ON) SELECT id FROM items`,
			wantOpts: &tdbsql.ExplainOptions{Costs: boolPtr(true)},
		},
		{
			name:     "costs_false_true_numeric",
			sql:      `EXPLAIN (COSTS FALSE, ANALYZE 1, BUFFERS 0) SELECT id FROM items`,
			wantOpts: &tdbsql.ExplainOptions{Costs: boolPtr(false), Analyze: true, Buffers: false},
		},
		{
			name: "analyze_buffers_timing_off",
			sql:  `EXPLAIN (ANALYZE, BUFFERS, TIMING OFF) SELECT id FROM items`,
			wantOpts: &tdbsql.ExplainOptions{
				Analyze: true,
				Buffers: true,
				Timing:  boolPtr(false),
			},
		},
		{
			name: "all_pg_options_text",
			sql:  `EXPLAIN (ANALYZE ON, VERBOSE TRUE, COSTS OFF, BUFFERS ON, TIMING FALSE, SUMMARY OFF, SETTINGS ON, WAL ON, MEMORY TRUE, FORMAT TEXT) SELECT id FROM items`,
			wantOpts: &tdbsql.ExplainOptions{
				Analyze:  true,
				Verbose:  true,
				Costs:    boolPtr(false),
				Buffers:  true,
				Timing:   boolPtr(false),
				Summary:  boolPtr(false),
				Settings: true,
				WAL:      true,
				Memory:   true,
				Format:   "TEXT",
			},
		},
		{
			name:     "format_text",
			sql:      `EXPLAIN (FORMAT TEXT) SELECT id FROM items`,
			wantOpts: &tdbsql.ExplainOptions{Format: "TEXT"},
		},
		{
			name:     "legacy_analyze",
			sql:      `EXPLAIN ANALYZE SELECT id FROM items`,
			wantOpts: &tdbsql.ExplainOptions{Analyze: true},
		},
		{
			name:     "legacy_analyse_verbose",
			sql:      `EXPLAIN ANALYSE VERBOSE SELECT id FROM items`,
			wantOpts: &tdbsql.ExplainOptions{Analyze: true, Verbose: true},
		},
		{
			name:     "legacy_verbose",
			sql:      `EXPLAIN VERBOSE SELECT id FROM items`,
			wantOpts: &tdbsql.ExplainOptions{Verbose: true},
		},
		{
			name:     "with_cte_costs_off",
			sql:      `EXPLAIN (COSTS OFF) WITH cte AS (SELECT id FROM items) SELECT id FROM cte`,
			wantOpts: &tdbsql.ExplainOptions{Costs: boolPtr(false)},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := tdbsql.Parse(tc.sql)
			if err != nil {
				t.Fatalf("Parse(%q): %v", tc.sql, err)
			}
			sel, ok := stmt.(*tdbsql.SelectStmt)
			if !ok {
				t.Fatalf("Parse(%q) returned %T, want *SelectStmt", tc.sql, stmt)
			}
			if !sel.Explain {
				t.Fatalf("Parse(%q): Explain = false, want true", tc.sql)
			}
			if tc.wantOpts == nil {
				if sel.ExplainOpts != nil {
					t.Fatalf("Parse(%q): ExplainOpts = %+v, want nil", tc.sql, sel.ExplainOpts)
				}
				return
			}
			if sel.ExplainOpts == nil {
				t.Fatalf("Parse(%q): ExplainOpts = nil, want %+v", tc.sql, tc.wantOpts)
			}
			got := sel.ExplainOpts
			want := tc.wantOpts
			checkBoolPtr := func(field string, g, w *bool) {
				if (g == nil) != (w == nil) || (g != nil && *g != *w) {
					t.Fatalf("%s: got %v, want %v", field, g, w)
				}
			}
			if got.Analyze != want.Analyze {
				t.Fatalf("Analyze: got %v, want %v", got.Analyze, want.Analyze)
			}
			if got.Verbose != want.Verbose {
				t.Fatalf("Verbose: got %v, want %v", got.Verbose, want.Verbose)
			}
			checkBoolPtr("Costs", got.Costs, want.Costs)
			if got.Buffers != want.Buffers {
				t.Fatalf("Buffers: got %v, want %v", got.Buffers, want.Buffers)
			}
			checkBoolPtr("Timing", got.Timing, want.Timing)
			checkBoolPtr("Summary", got.Summary, want.Summary)
			if got.Settings != want.Settings {
				t.Fatalf("Settings: got %v, want %v", got.Settings, want.Settings)
			}
			if got.WAL != want.WAL {
				t.Fatalf("WAL: got %v, want %v", got.WAL, want.WAL)
			}
			if got.Memory != want.Memory {
				t.Fatalf("Memory: got %v, want %v", got.Memory, want.Memory)
			}
			if got.Format != want.Format {
				t.Fatalf("Format: got %q, want %q", got.Format, want.Format)
			}
		})
	}
}

func TestParseExplainOptionsErrors(t *testing.T) {
	tests := []struct {
		name    string
		sql     string
		wantErr error
	}{
		{
			name:    "empty_parens",
			sql:     `EXPLAIN () SELECT 1`,
			wantErr: tdbsql.ErrSyntax,
		},
		{
			name:    "bad_bool_value",
			sql:     `EXPLAIN (COSTS MAYBE) SELECT 1`,
			wantErr: tdbsql.ErrSyntax,
		},
		{
			name:    "bad_format_value",
			sql:     `EXPLAIN (FORMAT CSV) SELECT 1`,
			wantErr: tdbsql.ErrSyntax,
		},
		{
			name:    "unsupported_format_json",
			sql:     `EXPLAIN (FORMAT JSON) SELECT 1`,
			wantErr: tdbsql.ErrUnsupportedSQL,
		},
		{
			name:    "unsupported_format_xml",
			sql:     `EXPLAIN (FORMAT XML) SELECT 1`,
			wantErr: tdbsql.ErrUnsupportedSQL,
		},
		{
			name:    "unsupported_format_yaml",
			sql:     `EXPLAIN (FORMAT YAML) SELECT 1`,
			wantErr: tdbsql.ErrUnsupportedSQL,
		},
		{
			name:    "missing_format_value",
			sql:     `EXPLAIN (FORMAT) SELECT 1`,
			wantErr: tdbsql.ErrSyntax,
		},
		{
			name:    "unknown_option",
			sql:     `EXPLAIN (UNKNOWN_OPT) SELECT 1`,
			wantErr: tdbsql.ErrUnsupportedSQL,
		},
		{
			name:    "non_dml_or_select_after_options",
			sql:     `EXPLAIN (COSTS OFF) CREATE TABLE items (id INT)`,
			wantErr: tdbsql.ErrUnsupportedSQL,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := tdbsql.Parse(tc.sql)
			if err == nil {
				t.Fatalf("Parse(%q) unexpectedly succeeded", tc.sql)
			}
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("Parse(%q) err = %v, want %v", tc.sql, err, tc.wantErr)
			}
		})
	}
}

func TestParseCreateTempTable(t *testing.T) {
	tests := []struct {
		name            string
		sql             string
		wantTemporary   bool
		wantIfNotExists bool
		wantName        string
	}{
		{
			name:          "regular_table",
			sql:           `CREATE TABLE t1 (id INT PRIMARY KEY)`,
			wantTemporary: false,
			wantName:      "t1",
		},
		{
			name:          "temp_table",
			sql:           `CREATE TEMP TABLE t2 (id INT PRIMARY KEY, label TEXT)`,
			wantTemporary: true,
			wantName:      "t2",
		},
		{
			name:          "temporary_table",
			sql:           `CREATE TEMPORARY TABLE t3 (id INT PRIMARY KEY, label TEXT)`,
			wantTemporary: true,
			wantName:      "t3",
		},
		{
			name:            "temp_if_not_exists",
			sql:             `CREATE TEMP TABLE IF NOT EXISTS t4 (id INT)`,
			wantTemporary:   true,
			wantIfNotExists: true,
			wantName:        "t4",
		},
		{
			name:            "temporary_if_not_exists",
			sql:             `CREATE TEMPORARY TABLE IF NOT EXISTS t5 (id INT)`,
			wantTemporary:   true,
			wantIfNotExists: true,
			wantName:        "t5",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := tdbsql.Parse(tc.sql)
			if err != nil {
				t.Fatalf("Parse(%q): %v", tc.sql, err)
			}
			ct, ok := stmt.(*tdbsql.CreateTableStmt)
			if !ok {
				t.Fatalf("Parse(%q) returned %T, want *CreateTableStmt", tc.sql, stmt)
			}
			if ct.Temporary != tc.wantTemporary {
				t.Fatalf("Temporary = %v, want %v", ct.Temporary, tc.wantTemporary)
			}
			if ct.IfNotExists != tc.wantIfNotExists {
				t.Fatalf("IfNotExists = %v, want %v", ct.IfNotExists, tc.wantIfNotExists)
			}
			if ct.Name != tc.wantName {
				t.Fatalf("Name = %q, want %q", ct.Name, tc.wantName)
			}
		})
	}

	for _, bad := range []string{
		`CREATE TEMP VIEW v AS SELECT 1`,
		`CREATE TEMPORARY INDEX idx ON t (id)`,
		`CREATE TEMP`,
	} {
		if _, err := tdbsql.Parse(bad); !errors.Is(err, tdbsql.ErrSyntax) {
			t.Fatalf("Parse(%q) err = %v, want ErrSyntax", bad, err)
		}
	}
}

func TestExplainOptionsExecution(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	db := stdsql.OpenDB(tdbsql.NewConnector(mgr))
	defer db.Close()

	if _, err := db.Exec(`CREATE TABLE exp_items (id INT PRIMARY KEY, val TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO exp_items (id, val) VALUES (1, 'a'), (2, 'b'), (3, 'c')`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	// 1. EXPLAIN (COSTS OFF) SELECT ...
	var engine, route, idxs, preds, notes string
	if err := db.QueryRow(`EXPLAIN (COSTS OFF) SELECT id, val FROM exp_items WHERE id >= 2`).Scan(&engine, &route, &idxs, &preds, &notes); err != nil {
		t.Fatalf("EXPLAIN (COSTS OFF): %v", err)
	}
	if engine == "" || route == "" {
		t.Fatalf("EXPLAIN (COSTS OFF) empty plan: engine=%q route=%q", engine, route)
	}

	// 2. EXPLAIN (ANALYZE, BUFFERS, TIMING OFF) SELECT ...
	if err := db.QueryRow(`EXPLAIN (ANALYZE, BUFFERS, TIMING OFF) SELECT id, val FROM exp_items WHERE id >= 2`).Scan(&engine, &route, &idxs, &preds, &notes); err != nil {
		t.Fatalf("EXPLAIN (ANALYZE, BUFFERS, TIMING OFF): %v", err)
	}
	if !strings.Contains(notes, "analyze: rows=2") {
		t.Fatalf("expected analyze row count in notes, got %q", notes)
	}
	if strings.Contains(notes, "actual_time=") {
		t.Fatalf("TIMING OFF should omit actual_time, got %q", notes)
	}

	// 3. Legacy EXPLAIN ANALYZE SELECT ...
	if err := db.QueryRow(`EXPLAIN ANALYZE SELECT id, val FROM exp_items WHERE id = $1`, 1).Scan(&engine, &route, &idxs, &preds, &notes); err != nil {
		t.Fatalf("EXPLAIN ANALYZE: %v", err)
	}
	if !strings.Contains(notes, "analyze: rows=1") || !strings.Contains(notes, "actual_time=") {
		t.Fatalf("EXPLAIN ANALYZE expected analyze rows and actual_time in notes, got %q", notes)
	}

	// 4. EXPLAIN (COSTS OFF) WITH ... SELECT ...
	if err := db.QueryRow(`EXPLAIN (COSTS OFF) WITH sub AS (SELECT id, val FROM exp_items) SELECT id FROM sub`).Scan(&engine, &route, &idxs, &preds, &notes); err != nil {
		t.Fatalf("EXPLAIN (COSTS OFF) WITH: %v", err)
	}
	if route == "" {
		t.Fatalf("EXPLAIN (COSTS OFF) WITH returned empty route")
	}
}

func TestCreateTempTableAndCleanupOnClose(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	connector := tdbsql.NewConnector(mgr)
	db := stdsql.OpenDB(connector)
	defer db.Close()
	// Force connection close on Conn.Close() so we can deterministically verify
	// connection-scoped temp table cleanup.
	db.SetMaxIdleConns(0)

	ctx := context.Background()

	// Create a permanent table to verify IF NOT EXISTS does not hijack ownership.
	if _, err := db.ExecContext(ctx, `CREATE TABLE perm_tbl (id INT PRIMARY KEY, name TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE perm_tbl: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO perm_tbl (id, name) VALUES (1, 'keep')`); err != nil {
		t.Fatalf("INSERT perm_tbl: %v", err)
	}

	// Open a dedicated connection, create TEMP and TEMPORARY tables, insert & query.
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("db.Conn: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TEMP TABLE tmp_a (id INT PRIMARY KEY, v TEXT)`); err != nil {
		t.Fatalf("CREATE TEMP TABLE tmp_a: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TEMPORARY TABLE tmp_b (id INT PRIMARY KEY, v INT)`); err != nil {
		t.Fatalf("CREATE TEMPORARY TABLE tmp_b: %v", err)
	}
	// IF NOT EXISTS on an existing permanent table must not mark it as temporary.
	if _, err := conn.ExecContext(ctx, `CREATE TEMP TABLE IF NOT EXISTS perm_tbl (id INT PRIMARY KEY, name TEXT)`); err != nil {
		t.Fatalf("CREATE TEMP TABLE IF NOT EXISTS perm_tbl: %v", err)
	}
	// Create a temp table, explicitly DROP it, then create a permanent table with the same name.
	if _, err := conn.ExecContext(ctx, `CREATE TEMP TABLE tmp_recreated (id INT PRIMARY KEY)`); err != nil {
		t.Fatalf("CREATE TEMP TABLE tmp_recreated: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `DROP TABLE tmp_recreated`); err != nil {
		t.Fatalf("DROP TABLE tmp_recreated: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE tmp_recreated (id INT PRIMARY KEY)`); err != nil {
		t.Fatalf("CREATE TABLE tmp_recreated: %v", err)
	}

	if _, err := conn.ExecContext(ctx, `INSERT INTO tmp_a (id, v) VALUES (1, 'hello'), (2, 'world')`); err != nil {
		t.Fatalf("INSERT tmp_a: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO tmp_b (id, v) VALUES (10, 42)`); err != nil {
		t.Fatalf("INSERT tmp_b: %v", err)
	}

	var gotV string
	if err := conn.QueryRowContext(ctx, `SELECT v FROM tmp_a WHERE id = 2`).Scan(&gotV); err != nil {
		t.Fatalf("SELECT tmp_a: %v", err)
	}
	if gotV != "world" {
		t.Fatalf("tmp_a val = %q, want %q", gotV, "world")
	}

	var gotInt int
	if err := conn.QueryRowContext(ctx, `SELECT v FROM tmp_b WHERE id = 10`).Scan(&gotInt); err != nil {
		t.Fatalf("SELECT tmp_b: %v", err)
	}
	if gotInt != 42 {
		t.Fatalf("tmp_b val = %d, want 42", gotInt)
	}

	// Close connection: tmp_a and tmp_b must be dropped; perm_tbl and tmp_recreated must survive.
	if err := conn.Close(); err != nil {
		t.Fatalf("conn.Close: %v", err)
	}

	for _, dropped := range []string{"tmp_a", "tmp_b"} {
		if _, err := db.QueryContext(ctx, `SELECT * FROM `+dropped); err == nil {
			t.Fatalf("expected temp table %q to be dropped after connection close", dropped)
		}
	}

	var permName string
	if err := db.QueryRowContext(ctx, `SELECT name FROM perm_tbl WHERE id = 1`).Scan(&permName); err != nil {
		t.Fatalf("permanent table perm_tbl should survive temp IF NOT EXISTS + conn close: %v", err)
	}
	if permName != "keep" {
		t.Fatalf("perm_tbl name = %q, want %q", permName, "keep")
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO tmp_recreated (id) VALUES (7)`); err != nil {
		t.Fatalf("recreated permanent table should survive conn close: %v", err)
	}
}

func TestCreateTempTableConcurrentConnections(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	db := stdsql.OpenDB(tdbsql.NewConnector(mgr))
	defer db.Close()
	db.SetMaxIdleConns(0)

	const workers = 6
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			ctx := context.Background()
			conn, err := db.Conn(ctx)
			if err != nil {
				errs <- err
				return
			}
			tbl := fmt.Sprintf("tmp_worker_%d", id)
			if _, err := conn.ExecContext(ctx, fmt.Sprintf(`CREATE TEMP TABLE %s (id INT PRIMARY KEY, n INT)`, tbl)); err != nil {
				_ = conn.Close()
				errs <- err
				return
			}
			if _, err := conn.ExecContext(ctx, fmt.Sprintf(`INSERT INTO %s (id, n) VALUES (1, %d)`, tbl, id*10)); err != nil {
				_ = conn.Close()
				errs <- err
				return
			}
			var got int
			if err := conn.QueryRowContext(ctx, fmt.Sprintf(`SELECT n FROM %s WHERE id = 1`, tbl)).Scan(&got); err != nil {
				_ = conn.Close()
				errs <- err
				return
			}
			if got != id*10 {
				_ = conn.Close()
				errs <- fmt.Errorf("worker %d got %d, want %d", id, got, id*10)
				return
			}
			if err := conn.Close(); err != nil {
				errs <- err
				return
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent temp table error: %v", err)
		}
	}

	for i := 0; i < workers; i++ {
		tbl := fmt.Sprintf("tmp_worker_%d", i)
		if _, err := db.Query(`SELECT * FROM ` + tbl); err == nil {
			t.Fatalf("expected %q to be cleaned up after worker conn close", tbl)
		}
	}
}

func TestCreateTempTableCrossConnOwnershipSafety(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	db := stdsql.OpenDB(tdbsql.NewConnector(mgr))
	defer db.Close()
	db.SetMaxIdleConns(0)

	ctx := context.Background()

	// Scenario 1: Conn A creates temp table, Conn B drops it and recreates as permanent.
	// Closing Conn A must NOT drop Conn B's permanent table.
	connA, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("db.Conn A: %v", err)
	}
	connB, err := db.Conn(ctx)
	if err != nil {
		_ = connA.Close()
		t.Fatalf("db.Conn B: %v", err)
	}

	if _, err := connA.ExecContext(ctx, `CREATE TEMP TABLE cross_t (id INT PRIMARY KEY, v TEXT)`); err != nil {
		t.Fatalf("connA CREATE TEMP TABLE: %v", err)
	}
	if _, err := connB.ExecContext(ctx, `DROP TABLE cross_t`); err != nil {
		t.Fatalf("connB DROP TABLE: %v", err)
	}
	if _, err := connB.ExecContext(ctx, `CREATE TABLE cross_t (id INT PRIMARY KEY, v TEXT)`); err != nil {
		t.Fatalf("connB CREATE permanent TABLE: %v", err)
	}
	if _, err := connB.ExecContext(ctx, `INSERT INTO cross_t (id, v) VALUES (1, 'permanent')`); err != nil {
		t.Fatalf("connB INSERT: %v", err)
	}

	if err := connA.Close(); err != nil {
		t.Fatalf("connA.Close: %v", err)
	}

	var got string
	if err := connB.QueryRowContext(ctx, `SELECT v FROM cross_t WHERE id = 1`).Scan(&got); err != nil {
		t.Fatalf("permanent cross_t should survive connA.Close: %v", err)
	}
	if got != "permanent" {
		t.Fatalf("cross_t v = %q, want %q", got, "permanent")
	}
	if err := connB.Close(); err != nil {
		t.Fatalf("connB.Close: %v", err)
	}

	// Scenario 2: Conn C creates temp table, Conn D drops it and creates its own temp table
	// with the same name. Closing C must NOT drop D's temp table; closing D MUST drop it.
	connC, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("db.Conn C: %v", err)
	}
	connD, err := db.Conn(ctx)
	if err != nil {
		_ = connC.Close()
		t.Fatalf("db.Conn D: %v", err)
	}
	if _, err := connC.ExecContext(ctx, `CREATE TEMP TABLE cross_t2 (id INT PRIMARY KEY)`); err != nil {
		t.Fatalf("connC CREATE TEMP TABLE: %v", err)
	}
	if _, err := connD.ExecContext(ctx, `DROP TABLE cross_t2`); err != nil {
		t.Fatalf("connD DROP TABLE: %v", err)
	}
	if _, err := connD.ExecContext(ctx, `CREATE TEMP TABLE cross_t2 (id INT PRIMARY KEY)`); err != nil {
		t.Fatalf("connD CREATE TEMP TABLE: %v", err)
	}
	if _, err := connD.ExecContext(ctx, `INSERT INTO cross_t2 (id) VALUES (99)`); err != nil {
		t.Fatalf("connD INSERT: %v", err)
	}

	if err := connC.Close(); err != nil {
		t.Fatalf("connC.Close: %v", err)
	}

	var gotID int
	if err := connD.QueryRowContext(ctx, `SELECT id FROM cross_t2 WHERE id = 99`).Scan(&gotID); err != nil {
		t.Fatalf("connD temp table cross_t2 should survive connC.Close: %v", err)
	}
	if gotID != 99 {
		t.Fatalf("cross_t2 id = %d, want 99", gotID)
	}

	if err := connD.Close(); err != nil {
		t.Fatalf("connD.Close: %v", err)
	}
	if _, err := db.QueryContext(ctx, `SELECT * FROM cross_t2`); err == nil {
		t.Fatalf("expected connD temp table cross_t2 to be dropped after connD.Close")
	}
}

func TestExplainAnalyzeExtendedExecutor(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	db := stdsql.OpenDB(tdbsql.NewConnector(mgr))
	defer db.Close()

	if _, err := db.Exec(`CREATE TABLE exp_ext (id INT PRIMARY KEY, val TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO exp_ext (id, val) VALUES (1, 'a'), (2, 'b'), (3, 'c')`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	var engine, route, idxs, preds, notes string
	if err := db.QueryRow(`EXPLAIN ANALYZE WITH sub AS (SELECT id, val FROM exp_ext WHERE id >= 2) SELECT id FROM sub`).Scan(&engine, &route, &idxs, &preds, &notes); err != nil {
		t.Fatalf("EXPLAIN ANALYZE WITH: %v", err)
	}
	if route != "sql_extended" {
		t.Fatalf("route = %q, want sql_extended", route)
	}
	if !strings.Contains(notes, "analyze: rows=2") || !strings.Contains(notes, "actual_time=") {
		t.Fatalf("EXPLAIN ANALYZE WITH notes = %q, want analyze: rows=2 and actual_time=", notes)
	}

	if err := db.QueryRow(`EXPLAIN (ANALYZE, TIMING OFF) WITH sub AS (SELECT id, val FROM exp_ext WHERE id >= 2) SELECT id FROM sub`).Scan(&engine, &route, &idxs, &preds, &notes); err != nil {
		t.Fatalf("EXPLAIN (ANALYZE, TIMING OFF) WITH: %v", err)
	}
	if !strings.Contains(notes, "analyze: rows=2") {
		t.Fatalf("EXPLAIN (ANALYZE, TIMING OFF) WITH notes = %q, want analyze: rows=2", notes)
	}
	if strings.Contains(notes, "actual_time=") {
		t.Fatalf("TIMING OFF should omit actual_time, got %q", notes)
	}
}

func TestExplainAnalyzeInTransaction(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	db := stdsql.OpenDB(tdbsql.NewConnector(mgr))
	defer db.Close()

	if _, err := db.Exec(`CREATE TABLE exp_tx ENGINE = document WITH (document_format = 'json')`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO exp_tx (_id, val) VALUES ('1', 'a'), ('2', 'b')`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	ctx := context.Background()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	defer tx.Rollback()

	if _, err := tx.ExecContext(ctx, `INSERT INTO exp_tx (_id, val) VALUES ('3', 'uncommitted')`); err != nil {
		t.Fatalf("tx INSERT: %v", err)
	}

	var engine, route, idxs, preds, notes string
	if err := tx.QueryRowContext(ctx, `EXPLAIN ANALYZE SELECT _id, val FROM exp_tx`).Scan(&engine, &route, &idxs, &preds, &notes); err != nil {
		t.Fatalf("tx EXPLAIN ANALYZE: %v", err)
	}
	if !strings.Contains(notes, "analyze: rows=3") || !strings.Contains(notes, "actual_time=") {
		t.Fatalf("tx EXPLAIN ANALYZE notes = %q, want analyze: rows=3 (including uncommitted row) and actual_time=", notes)
	}

	if err := tx.QueryRowContext(ctx, `EXPLAIN (ANALYZE, TIMING OFF) SELECT _id, val FROM exp_tx`).Scan(&engine, &route, &idxs, &preds, &notes); err != nil {
		t.Fatalf("tx EXPLAIN (ANALYZE, TIMING OFF): %v", err)
	}
	if !strings.Contains(notes, "analyze: rows=3") {
		t.Fatalf("tx EXPLAIN (ANALYZE, TIMING OFF) notes = %q, want analyze: rows=3", notes)
	}
	if strings.Contains(notes, "actual_time=") {
		t.Fatalf("TIMING OFF in tx should omit actual_time, got %q", notes)
	}

	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
}

func TestExplainAnalyzePostProcessingDistinctLimit(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	db := stdsql.OpenDB(tdbsql.NewConnector(mgr))
	defer db.Close()

	if _, err := db.Exec(`CREATE TABLE exp_docs ENGINE = document WITH (document_format = 'json')`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO exp_docs (_id, doc) VALUES ('1', '{"x":"alpha"}'), ('2', '{"x":"alpha"}'), ('3', '{"x":"beta"}')`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	// Non-transactional: DISTINCT over text-arrow projection + LIMIT 1 is deferred
	// to queryRows.Next(), so ANALYZE must drain queryRows and report rows=1.
	var engine, route, idxs, preds, notes string
	if err := db.QueryRow(`EXPLAIN ANALYZE SELECT DISTINCT doc->>'x' FROM exp_docs LIMIT 1`).Scan(&engine, &route, &idxs, &preds, &notes); err != nil {
		t.Fatalf("EXPLAIN ANALYZE DISTINCT LIMIT: %v", err)
	}
	if !strings.Contains(notes, "analyze: rows=1") || !strings.Contains(notes, "actual_time=") {
		t.Fatalf("non-tx EXPLAIN ANALYZE DISTINCT LIMIT notes = %q, want analyze: rows=1 and actual_time=", notes)
	}

	// Also verify DISTINCT without LIMIT deduplicates 3 rows to 2 distinct values.
	if err := db.QueryRow(`EXPLAIN (ANALYZE, TIMING OFF) SELECT DISTINCT doc->>'x' FROM exp_docs`).Scan(&engine, &route, &idxs, &preds, &notes); err != nil {
		t.Fatalf("EXPLAIN ANALYZE DISTINCT: %v", err)
	}
	if !strings.Contains(notes, "analyze: rows=2") {
		t.Fatalf("non-tx EXPLAIN ANALYZE DISTINCT notes = %q, want analyze: rows=2", notes)
	}

	// Transactional: same post-processing path inside an explicit read-write tx.
	ctx := context.Background()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	defer tx.Rollback()

	if _, err := tx.ExecContext(ctx, `INSERT INTO exp_docs (_id, doc) VALUES ('4', '{"x":"gamma"}')`); err != nil {
		t.Fatalf("tx INSERT: %v", err)
	}
	if err := tx.QueryRowContext(ctx, `EXPLAIN ANALYZE SELECT DISTINCT doc->>'x' FROM exp_docs LIMIT 1`).Scan(&engine, &route, &idxs, &preds, &notes); err != nil {
		t.Fatalf("tx EXPLAIN ANALYZE DISTINCT LIMIT: %v", err)
	}
	if !strings.Contains(notes, "analyze: rows=1") || !strings.Contains(notes, "actual_time=") {
		t.Fatalf("tx EXPLAIN ANALYZE DISTINCT LIMIT notes = %q, want analyze: rows=1 and actual_time=", notes)
	}
	if err := tx.QueryRowContext(ctx, `EXPLAIN (ANALYZE, TIMING OFF) SELECT DISTINCT doc->>'x' FROM exp_docs`).Scan(&engine, &route, &idxs, &preds, &notes); err != nil {
		t.Fatalf("tx EXPLAIN ANALYZE DISTINCT: %v", err)
	}
	if !strings.Contains(notes, "analyze: rows=3") {
		t.Fatalf("tx EXPLAIN ANALYZE DISTINCT notes = %q, want analyze: rows=3", notes)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
}

func TestCreateTempTableSiblingManagersOwnershipSafety(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("open backend db: %v", err)
	}
	defer func() { _ = backend.Close() }()

	mgrA := collections.NewCollectionManager(backend)
	defer func() { _ = mgrA.Close() }()
	mgrB := collections.NewCollectionManager(backend)
	defer func() { _ = mgrB.Close() }()

	dbA := stdsql.OpenDB(tdbsql.NewConnector(mgrA))
	defer dbA.Close()
	dbA.SetMaxIdleConns(0)

	dbB := stdsql.OpenDB(tdbsql.NewConnector(mgrB))
	defer dbB.Close()
	dbB.SetMaxIdleConns(0)

	ctx := context.Background()

	// Scenario 1: Sibling manager A creates temp table, sibling manager B drops it
	// and recreates it as a permanent table. Closing A's connection must NOT drop B's table.
	connA, err := dbA.Conn(ctx)
	if err != nil {
		t.Fatalf("dbA.Conn: %v", err)
	}
	connB, err := dbB.Conn(ctx)
	if err != nil {
		_ = connA.Close()
		t.Fatalf("dbB.Conn: %v", err)
	}

	if _, err := connA.ExecContext(ctx, `CREATE TEMP TABLE sibling_t (id INT PRIMARY KEY, v TEXT)`); err != nil {
		t.Fatalf("connA CREATE TEMP TABLE: %v", err)
	}
	if _, err := connB.ExecContext(ctx, `DROP TABLE sibling_t`); err != nil {
		t.Fatalf("connB DROP TABLE: %v", err)
	}
	if _, err := connB.ExecContext(ctx, `CREATE TABLE sibling_t (id INT PRIMARY KEY, v TEXT)`); err != nil {
		t.Fatalf("connB CREATE permanent TABLE: %v", err)
	}
	if _, err := connB.ExecContext(ctx, `INSERT INTO sibling_t (id, v) VALUES (1, 'from_sibling_B')`); err != nil {
		t.Fatalf("connB INSERT: %v", err)
	}

	if err := connA.Close(); err != nil {
		t.Fatalf("connA.Close: %v", err)
	}

	var got string
	if err := connB.QueryRowContext(ctx, `SELECT v FROM sibling_t WHERE id = 1`).Scan(&got); err != nil {
		t.Fatalf("permanent sibling_t should survive sibling connA.Close: %v", err)
	}
	if got != "from_sibling_B" {
		t.Fatalf("sibling_t v = %q, want %q", got, "from_sibling_B")
	}
	if err := connB.Close(); err != nil {
		t.Fatalf("connB.Close: %v", err)
	}

	// Scenario 2: Sibling manager A creates temp table, sibling manager B drops it
	// and creates its own temp table with the same name. Closing A must NOT drop B's
	// temp table; closing B MUST drop it.
	connA2, err := dbA.Conn(ctx)
	if err != nil {
		t.Fatalf("dbA.Conn 2: %v", err)
	}
	connB2, err := dbB.Conn(ctx)
	if err != nil {
		_ = connA2.Close()
		t.Fatalf("dbB.Conn 2: %v", err)
	}

	if _, err := connA2.ExecContext(ctx, `CREATE TEMP TABLE sibling_t2 (id INT PRIMARY KEY)`); err != nil {
		t.Fatalf("connA2 CREATE TEMP TABLE: %v", err)
	}
	if _, err := connB2.ExecContext(ctx, `DROP TABLE sibling_t2`); err != nil {
		t.Fatalf("connB2 DROP TABLE: %v", err)
	}
	if _, err := connB2.ExecContext(ctx, `CREATE TEMP TABLE sibling_t2 (id INT PRIMARY KEY)`); err != nil {
		t.Fatalf("connB2 CREATE TEMP TABLE: %v", err)
	}
	if _, err := connB2.ExecContext(ctx, `INSERT INTO sibling_t2 (id) VALUES (77)`); err != nil {
		t.Fatalf("connB2 INSERT: %v", err)
	}

	if err := connA2.Close(); err != nil {
		t.Fatalf("connA2.Close: %v", err)
	}

	var gotID int
	if err := connB2.QueryRowContext(ctx, `SELECT id FROM sibling_t2 WHERE id = 77`).Scan(&gotID); err != nil {
		t.Fatalf("sibling connB2 temp table should survive connA2.Close: %v", err)
	}
	if gotID != 77 {
		t.Fatalf("sibling_t2 id = %d, want 77", gotID)
	}

	if err := connB2.Close(); err != nil {
		t.Fatalf("connB2.Close: %v", err)
	}
	if _, err := dbB.QueryContext(ctx, `SELECT * FROM sibling_t2`); err == nil {
		t.Fatalf("expected sibling_t2 to be dropped after connB2.Close")
	}
}

func TestTempTableCleanupOnPooledConnReset(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	db := stdsql.OpenDB(tdbsql.NewConnector(mgr))
	defer db.Close()
	db.SetMaxIdleConns(1)
	db.SetMaxOpenConns(1)

	ctx := context.Background()

	// Session 1: create and populate a temporary table, then return the
	// connection to the pool (not a physical driver Close).
	c1, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("db.Conn session 1: %v", err)
	}
	if _, err := c1.ExecContext(ctx, `CREATE TEMP TABLE t_pool (id INT PRIMARY KEY, v TEXT)`); err != nil {
		_ = c1.Close()
		t.Fatalf("session 1 CREATE TEMP TABLE: %v", err)
	}
	if _, err := c1.ExecContext(ctx, `INSERT INTO t_pool (id, v) VALUES (1, 'sess1')`); err != nil {
		_ = c1.Close()
		t.Fatalf("session 1 INSERT: %v", err)
	}
	if err := c1.Close(); err != nil {
		t.Fatalf("c1.Close: %v", err)
	}

	// Session 2: reuse the same pooled connection; ResetSession must have
	// dropped session 1's temp table so reads fail and recreating the same
	// temp table name succeeds cleanly.
	c2, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("db.Conn session 2: %v", err)
	}
	defer func() { _ = c2.Close() }()

	if rows, err := c2.QueryContext(ctx, `SELECT v FROM t_pool`); err == nil {
		_ = rows.Close()
		t.Fatalf("expected t_pool from session 1 to be dropped on pooled connection reset")
	}
	if _, err := c2.ExecContext(ctx, `CREATE TEMP TABLE t_pool (id INT PRIMARY KEY, v TEXT)`); err != nil {
		t.Fatalf("session 2 CREATE TEMP TABLE t_pool: %v", err)
	}
	if _, err := c2.ExecContext(ctx, `INSERT INTO t_pool (id, v) VALUES (2, 'sess2')`); err != nil {
		t.Fatalf("session 2 INSERT: %v", err)
	}
	var got string
	if err := c2.QueryRowContext(ctx, `SELECT v FROM t_pool WHERE id = 2`).Scan(&got); err != nil {
		t.Fatalf("session 2 SELECT: %v", err)
	}
	if got != "sess2" {
		t.Fatalf("session 2 t_pool v = %q, want %q", got, "sess2")
	}
}

func TestExecCreateTableRejectsTemporary(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	stmt, err := tdbsql.Parse(`CREATE TEMP TABLE unowned_tmp (id INT PRIMARY KEY)`)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	createStmt, ok := stmt.(*tdbsql.CreateTableStmt)
	if !ok {
		t.Fatalf("expected *CreateTableStmt, got %T", stmt)
	}
	err = tdbsql.ExecCreateTable(context.Background(), mgr, createStmt)
	if !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("ExecCreateTable(Temporary=true) err = %v, want ErrUnsupportedSQL", err)
	}
}

func TestExplainUnsupportedFormatsRejected(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	db := stdsql.OpenDB(tdbsql.NewConnector(mgr))
	defer db.Close()

	ctx := context.Background()
	if _, err := db.ExecContext(ctx, `CREATE TABLE fmt_items (id INT PRIMARY KEY)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	for _, format := range []string{"JSON", "XML", "YAML"} {
		rows, err := db.QueryContext(ctx, fmt.Sprintf(`EXPLAIN (FORMAT %s) SELECT id FROM fmt_items`, format))
		if err == nil {
			_ = rows.Close()
			t.Fatalf("EXPLAIN (FORMAT %s) unexpectedly succeeded", format)
		}
		if !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("EXPLAIN (FORMAT %s) err = %v, want ErrUnsupportedSQL", format, err)
		}
	}
}
