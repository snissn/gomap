package sql_test

import (
	"context"
	stdsql "database/sql"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func w7ExplainDMLOpenDB(t *testing.T) (*stdsql.DB, func()) {
	t.Helper()
	mgr, cleanup := openTestManager(t)
	db := stdsql.OpenDB(tdbsql.NewConnector(mgr))
	return db, func() {
		_ = db.Close()
		cleanup()
	}
}

func w7ExplainDMLOpenNativeDB(t *testing.T) (*stdsql.DB, func()) {
	t.Helper()
	mgr, cleanup := openNativeSQLTestManager(t)
	db := stdsql.OpenDB(tdbsql.NewConnector(mgr))
	return db, func() {
		_ = db.Close()
		cleanup()
	}
}

func w7ExplainDMLQueryLines(t *testing.T, db *stdsql.DB, query string, args ...any) []string {
	t.Helper()
	rows, err := db.QueryContext(context.Background(), query, args...)
	if err != nil {
		t.Fatalf("Query(%q): %v", query, err)
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		t.Fatalf("Columns(%q): %v", query, err)
	}
	if len(cols) != 1 || cols[0] != "QUERY PLAN" {
		t.Fatalf("Columns(%q) = %v, want [QUERY PLAN]", query, cols)
	}
	var lines []string
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			t.Fatalf("Scan(%q): %v", query, err)
		}
		lines = append(lines, line)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("Rows.Err(%q): %v", query, err)
	}
	return lines
}

func w7ExplainDMLCountRows(t *testing.T, db *stdsql.DB, table string) int {
	t.Helper()
	var n int
	if err := db.QueryRowContext(context.Background(), `SELECT COUNT(*) FROM `+table).Scan(&n); err != nil {
		t.Fatalf("COUNT(%s): %v", table, err)
	}
	return n
}

func w7ExplainDMLUnmarshalJSON(t *testing.T, raw string) map[string]any {
	t.Helper()
	var arr []map[string]any
	if err := json.Unmarshal([]byte(raw), &arr); err != nil {
		t.Fatalf("json.Unmarshal(%q): %v", raw, err)
	}
	if len(arr) != 1 {
		t.Fatalf("JSON plan array len = %d, want 1", len(arr))
	}
	return arr[0]
}

func TestW7ExplainDMLParse(t *testing.T) {
	valid := []struct {
		name       string
		sql        string
		wantFormat string
		wantAnlz   bool
	}{
		{
			name: "plain_insert",
			sql:  `EXPLAIN INSERT INTO items (id, v) VALUES (1, 'a')`,
		},
		{
			name: "costs_off_update",
			sql:  `EXPLAIN (COSTS OFF) UPDATE items SET v = 'b' WHERE id = 1`,
		},
		{
			name:       "json_delete",
			sql:        `EXPLAIN (FORMAT JSON, COSTS OFF) DELETE FROM items WHERE id = 1`,
			wantFormat: "JSON",
		},
		{
			name:       "analyze_text_insert",
			sql:        `EXPLAIN (ANALYZE, FORMAT TEXT) INSERT INTO items (id, v) VALUES ($1, $2)`,
			wantFormat: "TEXT",
			wantAnlz:   true,
		},
		{
			name:     "legacy_analyze_update",
			sql:      `EXPLAIN ANALYZE UPDATE items SET v = 'c'`,
			wantAnlz: true,
		},
	}

	for _, tc := range valid {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := tdbsql.Parse(tc.sql)
			if err != nil {
				t.Fatalf("Parse(%q): %v", tc.sql, err)
			}
			exp, ok := stmt.(*tdbsql.ExplainDMLStmt)
			if !ok {
				t.Fatalf("Parse(%q) returned %T, want *ExplainDMLStmt", tc.sql, stmt)
			}
			if tc.wantFormat != "" {
				if exp.Options == nil || exp.Options.Format != tc.wantFormat {
					t.Fatalf("Format = %+v, want %q", exp.Options, tc.wantFormat)
				}
			}
			if tc.wantAnlz && (exp.Options == nil || !exp.Options.Analyze) {
				t.Fatalf("Analyze = false, want true")
			}
		})
	}

	invalid := []struct {
		name    string
		sql     string
		wantErr error
	}{
		{
			name:    "xml_insert",
			sql:     `EXPLAIN (FORMAT XML) INSERT INTO items (id) VALUES (1)`,
			wantErr: tdbsql.ErrUnsupportedSQL,
		},
		{
			name:    "yaml_delete",
			sql:     `EXPLAIN (FORMAT YAML) DELETE FROM items`,
			wantErr: tdbsql.ErrUnsupportedSQL,
		},
		{
			name:    "create_table_unsupported",
			sql:     `EXPLAIN CREATE TABLE items (id INT)`,
			wantErr: tdbsql.ErrUnsupportedSQL,
		},
	}

	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			_, err := tdbsql.Parse(tc.sql)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("Parse(%q) err = %v, want %v", tc.sql, err, tc.wantErr)
			}
		})
	}
}

func TestW7ExplainDMLNoMutationTextAndJSON(t *testing.T) {
	db, cleanup := w7ExplainDMLOpenDB(t)
	defer cleanup()

	ctx := context.Background()
	if _, err := db.ExecContext(ctx, `CREATE TABLE dml_t (id INT PRIMARY KEY, v TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO dml_t (id, v) VALUES (1, 'one'), (2, 'two')`); err != nil {
		t.Fatalf("seed INSERT: %v", err)
	}

	// 1. Plain EXPLAIN INSERT (TEXT, costs on) must not mutate.
	insLines := w7ExplainDMLQueryLines(t, db, `EXPLAIN INSERT INTO dml_t (id, v) VALUES (3, 'three'), (4, 'four')`)
	insText := strings.Join(insLines, "\n")
	if !strings.Contains(insText, "ModifyTable (Insert) on dml_t") || !strings.Contains(insText, "cost=") || !strings.Contains(insText, "rows=2") || !strings.Contains(insText, "Values Scan") {
		t.Fatalf("unexpected EXPLAIN INSERT plan:\n%s", insText)
	}
	if got := w7ExplainDMLCountRows(t, db, "dml_t"); got != 2 {
		t.Fatalf("EXPLAIN INSERT mutated table: count=%d, want 2", got)
	}

	// 2. EXPLAIN (COSTS OFF) INSERT is deterministic and omits cost=.
	off1 := strings.Join(w7ExplainDMLQueryLines(t, db, `EXPLAIN (COSTS OFF) INSERT INTO dml_t (id, v) VALUES (3, 'three')`), "\n")
	off2 := strings.Join(w7ExplainDMLQueryLines(t, db, `EXPLAIN (COSTS OFF) INSERT INTO dml_t (id, v) VALUES (3, 'three')`), "\n")
	if off1 != off2 {
		t.Fatalf("non-deterministic EXPLAIN (COSTS OFF) INSERT:\n%s\nvs\n%s", off1, off2)
	}
	if strings.Contains(off1, "cost=") {
		t.Fatalf("EXPLAIN (COSTS OFF) should omit cost=, got:\n%s", off1)
	}

	// 3. EXPLAIN (FORMAT JSON, COSTS OFF) INSERT ... ON CONFLICT DO NOTHING.
	jsonLines := w7ExplainDMLQueryLines(t, db, `EXPLAIN (FORMAT JSON, COSTS OFF) INSERT INTO dml_t (id, v) VALUES (3, 'three') ON CONFLICT (id) DO NOTHING`)
	if len(jsonLines) != 1 {
		t.Fatalf("JSON explain returned %d rows, want 1", len(jsonLines))
	}
	root := w7ExplainDMLUnmarshalJSON(t, jsonLines[0])
	planObj := root["Plan"].(map[string]any)
	if planObj["Node Type"] != "ModifyTable" || planObj["Operation"] != "Insert" || planObj["Relation Name"] != "dml_t" {
		t.Fatalf("unexpected JSON plan header: %#v", planObj)
	}
	if planObj["Conflict Resolution"] != "NOTHING" {
		t.Fatalf("Conflict Resolution = %v, want NOTHING", planObj["Conflict Resolution"])
	}
	if _, hasCost := planObj["Startup Cost"]; hasCost {
		t.Fatalf("COSTS OFF JSON should omit Startup Cost: %#v", planObj)
	}
	if got := w7ExplainDMLCountRows(t, db, "dml_t"); got != 2 {
		t.Fatalf("EXPLAIN JSON INSERT mutated table: count=%d, want 2", got)
	}

	// 4. EXPLAIN (COSTS OFF) UPDATE must not mutate.
	updText := strings.Join(w7ExplainDMLQueryLines(t, db, `EXPLAIN (COSTS OFF) UPDATE dml_t SET v = 'mutated' WHERE id = 1`), "\n")
	if !strings.Contains(updText, "ModifyTable (Update) on dml_t") || strings.Contains(updText, "cost=") {
		t.Fatalf("unexpected EXPLAIN UPDATE plan:\n%s", updText)
	}
	var v1 string
	if err := db.QueryRowContext(ctx, `SELECT v FROM dml_t WHERE id = 1`).Scan(&v1); err != nil {
		t.Fatalf("SELECT id=1: %v", err)
	}
	if v1 != "one" {
		t.Fatalf("EXPLAIN UPDATE mutated row: v=%q, want %q", v1, "one")
	}

	// 5. EXPLAIN (FORMAT JSON) UPDATE includes costs and does not mutate.
	updJSON := w7ExplainDMLQueryLines(t, db, `EXPLAIN (FORMAT JSON) UPDATE dml_t SET v = 'mutated' WHERE id = 1`)
	updRoot := w7ExplainDMLUnmarshalJSON(t, updJSON[0])
	updPlan := updRoot["Plan"].(map[string]any)
	if updPlan["Node Type"] != "ModifyTable" || updPlan["Operation"] != "Update" {
		t.Fatalf("unexpected UPDATE JSON plan: %#v", updPlan)
	}
	if _, hasCost := updPlan["Startup Cost"]; !hasCost {
		t.Fatalf("default JSON UPDATE plan should include Startup Cost: %#v", updPlan)
	}

	// 6. EXPLAIN (COSTS OFF) DELETE and FORMAT JSON DELETE must not mutate.
	delText := strings.Join(w7ExplainDMLQueryLines(t, db, `EXPLAIN (COSTS OFF) DELETE FROM dml_t WHERE id = 2`), "\n")
	if !strings.Contains(delText, "ModifyTable (Delete) on dml_t") {
		t.Fatalf("unexpected EXPLAIN DELETE plan:\n%s", delText)
	}
	delJSON := w7ExplainDMLQueryLines(t, db, `EXPLAIN (FORMAT JSON, COSTS OFF) DELETE FROM dml_t`)
	delRoot := w7ExplainDMLUnmarshalJSON(t, delJSON[0])
	delPlan := delRoot["Plan"].(map[string]any)
	if delPlan["Node Type"] != "ModifyTable" || delPlan["Operation"] != "Delete" {
		t.Fatalf("unexpected DELETE JSON plan: %#v", delPlan)
	}
	if got := w7ExplainDMLCountRows(t, db, "dml_t"); got != 2 {
		t.Fatalf("EXPLAIN DELETE mutated table: count=%d, want 2", got)
	}
}

func TestW7ExplainDMLAnalyzeExecutesAndReportsRowsTiming(t *testing.T) {
	db, cleanup := w7ExplainDMLOpenDB(t)
	defer cleanup()

	ctx := context.Background()
	if _, err := db.ExecContext(ctx, `CREATE TABLE anlz_t (id INT PRIMARY KEY, v TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}

	// 1. EXPLAIN ANALYZE INSERT (TEXT).
	insText := strings.Join(w7ExplainDMLQueryLines(t, db, `EXPLAIN ANALYZE INSERT INTO anlz_t (id, v) VALUES (1, 'a'), (2, 'b'), (3, 'c')`), "\n")
	if !strings.Contains(insText, "ModifyTable (Insert) on anlz_t") ||
		!strings.Contains(insText, "rows=3 loops=1") ||
		!strings.Contains(insText, "actual time=") ||
		!strings.Contains(insText, "Execution Time:") {
		t.Fatalf("unexpected EXPLAIN ANALYZE INSERT plan:\n%s", insText)
	}
	if got := w7ExplainDMLCountRows(t, db, "anlz_t"); got != 3 {
		t.Fatalf("EXPLAIN ANALYZE INSERT row count = %d, want 3", got)
	}

	// 2. EXPLAIN (ANALYZE, TIMING OFF) UPDATE.
	updText := strings.Join(w7ExplainDMLQueryLines(t, db, `EXPLAIN (ANALYZE, TIMING OFF) UPDATE anlz_t SET v = 'updated' WHERE id >= 2`), "\n")
	if !strings.Contains(updText, "ModifyTable (Update) on anlz_t") || !strings.Contains(updText, "actual rows=2 loops=1") {
		t.Fatalf("unexpected EXPLAIN (ANALYZE, TIMING OFF) UPDATE plan:\n%s", updText)
	}
	if strings.Contains(updText, "actual time=") || strings.Contains(updText, "Execution Time:") {
		t.Fatalf("TIMING OFF should omit timing fields:\n%s", updText)
	}

	// 3. EXPLAIN (ANALYZE, FORMAT JSON) DELETE with bind parameter.
	delJSON := w7ExplainDMLQueryLines(t, db, `EXPLAIN (ANALYZE, FORMAT JSON) DELETE FROM anlz_t WHERE id = $1`, 1)
	delRoot := w7ExplainDMLUnmarshalJSON(t, delJSON[0])
	if _, hasExec := delRoot["Execution Time"]; !hasExec {
		t.Fatalf("JSON ANALYZE plan missing Execution Time: %#v", delRoot)
	}
	delPlan := delRoot["Plan"].(map[string]any)
	if delPlan["Actual Rows"] != float64(1) || delPlan["Actual Loops"] != float64(1) {
		t.Fatalf("unexpected Actual Rows/Loops: %#v", delPlan)
	}
	if got := w7ExplainDMLCountRows(t, db, "anlz_t"); got != 2 {
		t.Fatalf("EXPLAIN ANALYZE DELETE row count = %d, want 2", got)
	}

	// 4. EXPLAIN (ANALYZE, COSTS OFF, FORMAT JSON) INSERT ... RETURNING.
	retJSON := w7ExplainDMLQueryLines(t, db, `EXPLAIN (ANALYZE, COSTS OFF, FORMAT JSON) INSERT INTO anlz_t (id, v) VALUES (10, 'ten') RETURNING id`)
	retRoot := w7ExplainDMLUnmarshalJSON(t, retJSON[0])
	retPlan := retRoot["Plan"].(map[string]any)
	if retPlan["Actual Rows"] != float64(1) {
		t.Fatalf("RETURNING Actual Rows = %v, want 1", retPlan["Actual Rows"])
	}
	if _, hasCost := retPlan["Startup Cost"]; hasCost {
		t.Fatalf("COSTS OFF should omit Startup Cost: %#v", retPlan)
	}
	if got := w7ExplainDMLCountRows(t, db, "anlz_t"); got != 3 {
		t.Fatalf("after RETURNING INSERT count = %d, want 3", got)
	}

	// 5. EXPLAIN INSERT ... SELECT (without and with ANALYZE).
	selPlanText := strings.Join(w7ExplainDMLQueryLines(t, db, `EXPLAIN (COSTS OFF) INSERT INTO anlz_t (id, v) SELECT id + 100, v FROM anlz_t`), "\n")
	if !strings.Contains(selPlanText, "Subquery Scan") {
		t.Fatalf("expected Subquery Scan for INSERT SELECT, got:\n%s", selPlanText)
	}
	if got := w7ExplainDMLCountRows(t, db, "anlz_t"); got != 3 {
		t.Fatalf("non-ANALYZE INSERT SELECT mutated table: count=%d, want 3", got)
	}
	selAnlzText := strings.Join(w7ExplainDMLQueryLines(t, db, `EXPLAIN (ANALYZE, COSTS OFF) INSERT INTO anlz_t (id, v) SELECT id + 100, v FROM anlz_t`), "\n")
	if !strings.Contains(selAnlzText, "rows=3 loops=1") {
		t.Fatalf("expected rows=3 for ANALYZE INSERT SELECT, got:\n%s", selAnlzText)
	}
	if got := w7ExplainDMLCountRows(t, db, "anlz_t"); got != 6 {
		t.Fatalf("after ANALYZE INSERT SELECT count = %d, want 6", got)
	}
}

func TestW7ExplainDMLValidationAndTransactions(t *testing.T) {
	db, cleanup := w7ExplainDMLOpenNativeDB(t)
	defer cleanup()

	ctx := context.Background()
	if _, err := db.ExecContext(ctx, `CREATE TABLE tx_t (id INT PRIMARY KEY, v TEXT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE VIEW tx_v AS SELECT id, v FROM tx_t`); err != nil {
		t.Fatalf("CREATE VIEW: %v", err)
	}

	// Missing table must fail without auto-creating.
	for _, q := range []string{
		`EXPLAIN INSERT INTO missing_tbl (id) VALUES (1)`,
		`EXPLAIN UPDATE missing_tbl SET id = 2`,
		`EXPLAIN DELETE FROM missing_tbl`,
	} {
		rows, err := db.QueryContext(ctx, q)
		if err == nil {
			_ = rows.Close()
			t.Fatalf("Query(%q) unexpectedly succeeded", q)
		}
	}

	// View target must fail.
	if rows, err := db.QueryContext(ctx, `EXPLAIN INSERT INTO tx_v (id, v) VALUES (1, 'a')`); err == nil {
		_ = rows.Close()
		t.Fatalf("EXPLAIN INSERT into view unexpectedly succeeded")
	} else if !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("EXPLAIN INSERT into view err = %v, want ErrUnsupportedSQL", err)
	}

	// Wrong bind argument count must fail.
	if rows, err := db.QueryContext(ctx, `EXPLAIN INSERT INTO tx_t (id, v) VALUES ($1, $2)`, 1); err == nil {
		_ = rows.Close()
		t.Fatalf("EXPLAIN with wrong param count unexpectedly succeeded")
	} else if !errors.Is(err, tdbsql.ErrSyntax) {
		t.Fatalf("EXPLAIN with wrong param count err = %v, want ErrSyntax", err)
	}

	// Uncompilable WHERE predicates must propagate errors instead of falling back to Seq Scan.
	for _, q := range []string{
		`EXPLAIN DELETE FROM tx_t WHERE nosuchfunction(id) = 1`,
		`EXPLAIN UPDATE tx_t SET v = 'x' WHERE nosuchfunction(id) = 1`,
	} {
		rows, err := db.QueryContext(ctx, q)
		if err == nil {
			_ = rows.Close()
			t.Fatalf("Query(%q) unexpectedly succeeded", q)
		}
	}

	// Transaction rollback rolls back EXPLAIN ANALYZE INSERT.
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	rows, err := tx.QueryContext(ctx, `EXPLAIN ANALYZE INSERT INTO tx_t (id, v) VALUES (99, 'tx')`)
	if err != nil {
		_ = tx.Rollback()
		t.Fatalf("tx EXPLAIN ANALYZE INSERT: %v", err)
	}
	var txLines []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			t.Fatalf("Scan: %v", err)
		}
		txLines = append(txLines, s)
	}
	_ = rows.Close()
	if !strings.Contains(strings.Join(txLines, "\n"), "rows=1 loops=1") {
		t.Fatalf("tx EXPLAIN ANALYZE plan = %v, want rows=1", txLines)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("Rollback: %v", err)
	}
	if got := w7ExplainDMLCountRows(t, db, "tx_t"); got != 0 {
		t.Fatalf("rolled-back EXPLAIN ANALYZE INSERT persisted: count=%d, want 0", got)
	}

	// Read-only transaction: non-ANALYZE succeeds, ANALYZE fails with ErrReadOnlyTransaction.
	roTx, err := db.BeginTx(ctx, &stdsql.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatalf("BeginTx(ReadOnly): %v", err)
	}
	defer roTx.Rollback()

	roRows, err := roTx.QueryContext(ctx, `EXPLAIN (COSTS OFF) INSERT INTO tx_t (id, v) VALUES (1, 'ro')`)
	if err != nil {
		t.Fatalf("read-only EXPLAIN INSERT failed: %v", err)
	}
	_ = roRows.Close()

	if badRows, err := roTx.QueryContext(ctx, `EXPLAIN ANALYZE INSERT INTO tx_t (id, v) VALUES (1, 'ro')`); err == nil {
		_ = badRows.Close()
		t.Fatalf("read-only EXPLAIN ANALYZE INSERT unexpectedly succeeded")
	} else if !errors.Is(err, tdbsql.ErrReadOnlyTransaction) {
		t.Fatalf("read-only EXPLAIN ANALYZE INSERT err = %v, want ErrReadOnlyTransaction", err)
	}
}
