package sql_test

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"strings"
	"sync"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/query"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func TestDMLReturningRowSchema(t *testing.T) {
	db, _, cleanup := openPGDDLTestDB(t)
	defer cleanup()

	ctx := tdbsql.WithDatabaseName(context.Background(), "analytics_db")
	if _, err := db.ExecContext(ctx, `
		CREATE TABLE products (
			id SERIAL PRIMARY KEY,
			name TEXT NOT NULL,
			price NUMERIC(10, 2) NOT NULL,
			active BOOL NOT NULL,
			payload BYTEA
		)
	`); err != nil {
		t.Fatalf("CREATE TABLE products: %v", err)
	}

	// 1. INSERT ... VALUES ... RETURNING * (multi-row + native types)
	rows, err := db.QueryContext(ctx, `
		INSERT INTO products (name, price, active, payload)
		VALUES ('widget', 12.5, true, '\x0102'), ('gadget', 25.0, false, '\x0a0b')
		RETURNING *
	`)
	if err != nil {
		t.Fatalf("INSERT RETURNING *: %v", err)
	}
	cols, err := rows.Columns()
	if err != nil {
		t.Fatalf("Columns: %v", err)
	}
	wantCols := []string{"id", "name", "price", "active", "payload"}
	if len(cols) != len(wantCols) {
		t.Fatalf("cols = %v, want %v", cols, wantCols)
	}
	for i := range wantCols {
		if cols[i] != wantCols[i] {
			t.Fatalf("col[%d] = %q, want %q", i, cols[i], wantCols[i])
		}
	}
	type prodRow struct {
		id      int64
		name    string
		price   float64
		active  bool
		payload []byte
	}
	var got []prodRow
	for rows.Next() {
		var r prodRow
		if err := rows.Scan(&r.id, &r.name, &r.price, &r.active, &r.payload); err != nil {
			t.Fatalf("Scan INSERT RETURNING *: %v", err)
		}
		got = append(got, r)
	}
	rows.Close()
	if len(got) != 2 || got[0].id != 1 || got[0].name != "widget" || got[0].price != 12.5 || !got[0].active || !bytes.Equal(got[0].payload, []byte{1, 2}) {
		t.Fatalf("unexpected row 0: %+v", got)
	}
	if got[1].id != 2 || got[1].name != "gadget" || got[1].price != 25.0 || got[1].active || !bytes.Equal(got[1].payload, []byte{10, 11}) {
		t.Fatalf("unexpected row 1: %+v", got)
	}

	// 2. INSERT ... RETURNING expr_list with CURRENT_DATABASE() & parameter
	var retID int64
	var doubled float64
	var dbName string
	if err := db.QueryRowContext(ctx,
		"INSERT INTO products (name, price, active) VALUES ($1, $2, true) RETURNING id, price * 2 AS doubled, CURRENT_DATABASE() AS db",
		"sprocket", 7.25,
	).Scan(&retID, &doubled, &dbName); err != nil {
		t.Fatalf("INSERT RETURNING expr_list: %v", err)
	}
	if retID != 3 || doubled != 14.5 || dbName != "analytics_db" {
		t.Fatalf("got (%d, %v, %q), want (3, 14.5, analytics_db)", retID, doubled, dbName)
	}

	// 3. UPDATE point-PK fast path RETURNING expr_list
	var updID int64
	var updPrice float64
	if err := db.QueryRowContext(ctx,
		"UPDATE products SET price = 99.5 WHERE id = 2 RETURNING id, price",
	).Scan(&updID, &updPrice); err != nil {
		t.Fatalf("UPDATE point RETURNING: %v", err)
	}
	if updID != 2 || updPrice != 99.5 {
		t.Fatalf("UPDATE point got (%d, %v), want (2, 99.5)", updID, updPrice)
	}

	// 4. UPDATE query-wide WHERE RETURNING *
	uRows, err := db.QueryContext(ctx, "UPDATE products SET active = true WHERE price < 20 RETURNING id, name, active")
	if err != nil {
		t.Fatalf("UPDATE query-wide RETURNING: %v", err)
	}
	var updCount int
	for uRows.Next() {
		var id int64
		var name string
		var active bool
		if err := uRows.Scan(&id, &name, &active); err != nil {
			t.Fatalf("Scan UPDATE RETURNING: %v", err)
		}
		if !active {
			t.Fatalf("expected active=true after UPDATE for id=%d", id)
		}
		updCount++
	}
	uRows.Close()
	if updCount != 2 {
		t.Fatalf("UPDATE query-wide returned %d rows, want 2", updCount)
	}

	// 5. UPDATE matching 0 rows returns empty result with valid columns
	emptyRows, err := db.QueryContext(ctx, "UPDATE products SET price = 0 WHERE id = 9999 RETURNING id, name")
	if err != nil {
		t.Fatalf("UPDATE 0 rows RETURNING: %v", err)
	}
	eCols, _ := emptyRows.Columns()
	if len(eCols) != 2 || eCols[0] != "id" || eCols[1] != "name" {
		t.Fatalf("empty UPDATE cols = %v, want [id name]", eCols)
	}
	if emptyRows.Next() {
		t.Fatalf("expected 0 rows from non-matching UPDATE")
	}
	emptyRows.Close()

	// 6. DELETE point-PK fast path RETURNING *
	var delID int64
	var delName string
	if err := db.QueryRowContext(ctx, "DELETE FROM products WHERE id = 1 RETURNING id, name").Scan(&delID, &delName); err != nil {
		t.Fatalf("DELETE point RETURNING: %v", err)
	}
	if delID != 1 || delName != "widget" {
		t.Fatalf("DELETE point got (%d, %q), want (1, widget)", delID, delName)
	}

	// 7. DELETE query-wide WHERE RETURNING id, price
	dRows, err := db.QueryContext(ctx, "DELETE FROM products WHERE price >= 7 RETURNING id, price")
	if err != nil {
		t.Fatalf("DELETE query-wide RETURNING: %v", err)
	}
	var delCount int
	for dRows.Next() {
		var id int64
		var price float64
		if err := dRows.Scan(&id, &price); err != nil {
			t.Fatalf("Scan DELETE RETURNING: %v", err)
		}
		delCount++
	}
	dRows.Close()
	if delCount != 2 {
		t.Fatalf("DELETE query-wide returned %d rows, want 2", delCount)
	}
}

func TestDMLReturningBSONNativeTypes(t *testing.T) {
	db, _, cleanup := openPGDDLTestDB(t, tdbsql.WithDefaultFormat(collections.DocumentFormatBSON))
	defer cleanup()

	ctx := context.Background()
	if _, err := db.ExecContext(ctx, "CREATE TABLE bson_docs ENGINE = document WITH (document_format = 'bson')"); err != nil {
		t.Fatalf("CREATE TABLE bson_docs: %v", err)
	}

	var gotID string
	var gotCount int64
	var gotFlag bool
	if err := db.QueryRowContext(ctx,
		"INSERT INTO bson_docs (_id, count, flag) VALUES ('doc1', 42, true) RETURNING _id, count, flag",
	).Scan(&gotID, &gotCount, &gotFlag); err != nil {
		t.Fatalf("BSON INSERT RETURNING: %v", err)
	}
	if gotID != "doc1" || gotCount != 42 || !gotFlag {
		t.Fatalf("BSON INSERT RETURNING got (%q, %d, %v)", gotID, gotCount, gotFlag)
	}

	if err := db.QueryRowContext(ctx,
		"UPDATE bson_docs SET count = 100 WHERE _id = 'doc1' RETURNING _id, count",
	).Scan(&gotID, &gotCount); err != nil {
		t.Fatalf("BSON UPDATE RETURNING: %v", err)
	}
	if gotID != "doc1" || gotCount != 100 {
		t.Fatalf("BSON UPDATE RETURNING got (%q, %d)", gotID, gotCount)
	}

	if err := db.QueryRowContext(ctx,
		"DELETE FROM bson_docs WHERE _id = 'doc1' RETURNING _id, count",
	).Scan(&gotID, &gotCount); err != nil {
		t.Fatalf("BSON DELETE RETURNING: %v", err)
	}
	if gotID != "doc1" || gotCount != 100 {
		t.Fatalf("BSON DELETE RETURNING got (%q, %d)", gotID, gotCount)
	}
}

func TestDMLReturningFailClosedTxBudgetAndCtx(t *testing.T) {
	// 1. Fail-closed inside read-only tx, ON CONFLICT RETURNING in tx, aggregate in RETURNING, and canceled ctx.
	{
		db, _, cleanup := openPGDDLTestDB(t)
		defer cleanup()
		ctx := context.Background()
		if _, err := db.ExecContext(ctx, "CREATE TABLE tx_t (id SERIAL PRIMARY KEY, v INT)"); err != nil {
			t.Fatalf("CREATE TABLE tx_t: %v", err)
		}
		roTx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
		if err != nil {
			t.Fatalf("BeginTx ReadOnly: %v", err)
		}
		defer func() { _ = roTx.Rollback() }()
		if _, err := roTx.QueryContext(ctx, "INSERT INTO tx_t (v) VALUES (1) RETURNING id"); !errors.Is(err, tdbsql.ErrReadOnlyTransaction) {
			t.Fatalf("expected ErrReadOnlyTransaction in read-only tx for INSERT RETURNING, got %v", err)
		}
		if _, err := roTx.QueryContext(ctx, "UPDATE tx_t SET v = 2 WHERE id = 1 RETURNING id"); !errors.Is(err, tdbsql.ErrReadOnlyTransaction) {
			t.Fatalf("expected ErrReadOnlyTransaction in read-only tx for UPDATE RETURNING, got %v", err)
		}
		if _, err := roTx.QueryContext(ctx, "DELETE FROM tx_t WHERE id = 1 RETURNING id"); !errors.Is(err, tdbsql.ErrReadOnlyTransaction) {
			t.Fatalf("expected ErrReadOnlyTransaction in read-only tx for DELETE RETURNING, got %v", err)
		}
		if _, err := roTx.ExecContext(ctx, "DELETE FROM tx_t WHERE id = 1 RETURNING id"); !errors.Is(err, tdbsql.ErrReadOnlyTransaction) {
			t.Fatalf("expected ErrReadOnlyTransaction in read-only tx for ExecContext DELETE RETURNING, got %v", err)
		}
		_ = roTx.Rollback()

		// ON CONFLICT ... RETURNING remains fail-closed inside a transaction (split to T2).
		rwTx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("BeginTx RW: %v", err)
		}
		if _, err := rwTx.QueryContext(ctx, "INSERT INTO tx_t (id, v) VALUES (1, 10) ON CONFLICT (id) DO NOTHING RETURNING id"); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			_ = rwTx.Rollback()
			t.Fatalf("expected ErrUnsupportedSQL in tx for ON CONFLICT RETURNING, got %v", err)
		}
		_ = rwTx.Rollback()

		// Aggregate in RETURNING must fail closed.
		if _, err := db.QueryContext(ctx, "INSERT INTO tx_t (v) VALUES (1) RETURNING COUNT(*)"); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("expected ErrUnsupportedSQL for aggregate in RETURNING, got %v", err)
		}

		// Canceled context must propagate.
		canceledCtx, cancel := context.WithCancel(ctx)
		cancel()
		if _, err := db.QueryContext(canceledCtx, "INSERT INTO tx_t (v) VALUES (1) RETURNING id"); !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
	}

	// 2. Tight query memory budget bounds intermediate RETURNING buffers fail-closed.
	{
		db, _, cleanup := openPGDDLTestDB(t, tdbsql.WithMaxMemoryBytes(128))
		defer cleanup()
		ctx := context.Background()
		if _, err := db.ExecContext(ctx, "CREATE TABLE mem_t (id SERIAL PRIMARY KEY, body TEXT)"); err != nil {
			t.Fatalf("CREATE TABLE mem_t: %v", err)
		}
		big := string(bytes.Repeat([]byte("x"), 512))
		if _, err := db.QueryContext(ctx, "INSERT INTO mem_t (body) VALUES ($1) RETURNING *", big); !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("expected query.ErrMemoryLimitExceeded, got %v", err)
		}
	}
}

func TestDMLReturningCodexRound1Regressions(t *testing.T) {
	db, _, cleanup := openPGDDLTestDB(t)
	defer cleanup()
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, "CREATE TABLE ret_guard (id SERIAL PRIMARY KEY, v INT NOT NULL)"); err != nil {
		t.Fatalf("CREATE TABLE ret_guard: %v", err)
	}
	if _, err := db.ExecContext(ctx, "INSERT INTO ret_guard (v) VALUES (10), (20)"); err != nil {
		t.Fatalf("INSERT seed: %v", err)
	}

	// Finding 4820326863 (P1): invalid RETURNING projection must fail BEFORE committing any mutation.
	if _, err := db.QueryContext(ctx, "INSERT INTO ret_guard (v) VALUES (30) RETURNING no_such_function(v)"); err == nil {
		t.Fatalf("expected error for unsupported function in INSERT RETURNING")
	}
	if _, err := db.QueryContext(ctx, "UPDATE ret_guard SET v = 999 WHERE id = 1 RETURNING no_such_function(v)"); err == nil {
		t.Fatalf("expected error for unsupported function in UPDATE RETURNING (point)")
	}
	if _, err := db.QueryContext(ctx, "UPDATE ret_guard SET v = 999 WHERE v >= 10 RETURNING no_such_function(v)"); err == nil {
		t.Fatalf("expected error for unsupported function in UPDATE RETURNING (query)")
	}
	if _, err := db.QueryContext(ctx, "DELETE FROM ret_guard WHERE id = 1 RETURNING no_such_function(v)"); err == nil {
		t.Fatalf("expected error for unsupported function in DELETE RETURNING (point)")
	}
	if _, err := db.QueryContext(ctx, "DELETE FROM ret_guard WHERE v >= 10 RETURNING no_such_function(v)"); err == nil {
		t.Fatalf("expected error for unsupported function in DELETE RETURNING (query)")
	}

	// Verify table contents are completely untouched (rows (1,10) and (2,20)).
	rows, err := db.QueryContext(ctx, "SELECT id, v FROM ret_guard ORDER BY id ASC")
	if err != nil {
		t.Fatalf("SELECT ret_guard: %v", err)
	}
	defer rows.Close()
	type pair struct{ id, v int64 }
	var got []pair
	for rows.Next() {
		var p pair
		if err := rows.Scan(&p.id, &p.v); err != nil {
			t.Fatalf("Scan: %v", err)
		}
		got = append(got, p)
	}
	if len(got) != 2 || got[0] != (pair{1, 10}) || got[1] != (pair{2, 20}) {
		t.Fatalf("ret_guard was mutated despite invalid RETURNING: got %+v, want [{1 10} {2 20}]", got)
	}

	// Finding 4820326871 (P2): INSERT ... SELECT ... RETURNING without source alias & literal SELECT.
	if _, err := db.ExecContext(ctx, "CREATE TABLE dst_ret (v INT NOT NULL)"); err != nil {
		t.Fatalf("CREATE TABLE dst_ret: %v", err)
	}
	r1, err := db.QueryContext(ctx, "INSERT INTO dst_ret (v) SELECT v FROM ret_guard RETURNING v")
	if err != nil {
		t.Fatalf("INSERT SELECT FROM RETURNING without alias: %v", err)
	}
	var vals []int64
	for r1.Next() {
		var v int64
		if err := r1.Scan(&v); err != nil {
			t.Fatalf("Scan r1: %v", err)
		}
		vals = append(vals, v)
	}
	r1.Close()
	if len(vals) != 2 || vals[0] != 10 || vals[1] != 20 {
		t.Fatalf("INSERT SELECT FROM RETURNING got %v, want [10 20]", vals)
	}

	var litV int64
	if err := db.QueryRowContext(ctx, "INSERT INTO dst_ret (v) SELECT 1 RETURNING v").Scan(&litV); err != nil {
		t.Fatalf("INSERT SELECT literal RETURNING: %v", err)
	}
	if litV != 1 {
		t.Fatalf("INSERT SELECT literal RETURNING got %d, want 1", litV)
	}
}

func TestDMLReturningCodexRound3Regressions(t *testing.T) {
	db, _, cleanup := openPGDDLTestDB(t)
	defer cleanup()
	ctx := context.Background()

	// Finding 4820584974 (P2): physical _id must not be overwritten by an embedded "_id" field in schemaless docs.
	if _, err := db.ExecContext(ctx, "CREATE TABLE doc_phys ENGINE = document"); err != nil {
		t.Fatalf("CREATE TABLE doc_phys: %v", err)
	}
	var insID string
	if err := db.QueryRowContext(ctx, `INSERT INTO doc_phys (_id, _doc) VALUES ('physical', '{"_id":"fake","v":1}') RETURNING _id`).Scan(&insID); err != nil {
		t.Fatalf("INSERT doc_phys RETURNING _id: %v", err)
	}
	if insID != "physical" {
		t.Fatalf("INSERT RETURNING _id = %q, want %q", insID, "physical")
	}
	var delID string
	if err := db.QueryRowContext(ctx, `DELETE FROM doc_phys WHERE _id = 'physical' RETURNING _id`).Scan(&delID); err != nil {
		t.Fatalf("DELETE doc_phys RETURNING _id: %v", err)
	}
	if delID != "physical" {
		t.Fatalf("DELETE RETURNING _id = %q, want %q", delID, "physical")
	}

	// Finding 4820584981 (P2): RowSchema INSERT ... RETURNING _doc must materialize the virtual JSON document.
	if _, err := db.ExecContext(ctx, "CREATE TABLE probe_row (id INT PRIMARY KEY, v INT) ENGINE = row"); err != nil {
		t.Fatalf("CREATE TABLE probe_row: %v", err)
	}
	var rawDoc []byte
	if err := db.QueryRowContext(ctx, "INSERT INTO probe_row (id, v) VALUES (2, 3) RETURNING _doc").Scan(&rawDoc); err != nil {
		t.Fatalf("INSERT probe_row RETURNING _doc: %v", err)
	}
	if len(rawDoc) == 0 {
		t.Fatalf("expected non-empty virtual _doc from RowSchema INSERT RETURNING _doc")
	}
	if !bytes.Contains(rawDoc, []byte(`"id":2`)) || !bytes.Contains(rawDoc, []byte(`"v":3`)) {
		t.Fatalf("unexpected virtual _doc payload: %s", rawDoc)
	}
}

func TestDMLReturningRowSchemaNestedJSON(t *testing.T) {
	db, _, cleanup := openPGDDLTestDB(t)
	defer cleanup()
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, "CREATE TABLE rjson (id INT PRIMARY KEY, j JSON) ENGINE = row"); err != nil {
		t.Fatalf("CREATE TABLE rjson: %v", err)
	}
	var nested int64
	if err := db.QueryRowContext(ctx, `INSERT INTO rjson (id, j) VALUES (1, '{"nested":7}') RETURNING j.nested`).Scan(&nested); err != nil {
		t.Fatalf("INSERT RETURNING j.nested: %v", err)
	}
	if nested != 7 {
		t.Fatalf("INSERT RETURNING j.nested = %d, want 7", nested)
	}
}

func TestDMLUpdateReturningConcurrentAtomicity(t *testing.T) {
	db, _, cleanup := openPGDDLTestDB(t)
	defer cleanup()
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, "CREATE TABLE rc (id INT PRIMARY KEY, v INT NOT NULL, tag TEXT)"); err != nil {
		t.Fatalf("CREATE TABLE rc: %v", err)
	}
	if _, err := db.ExecContext(ctx, "INSERT INTO rc (id, v, tag) VALUES (1, 0, 'x'), (2, 0, 'y')"); err != nil {
		t.Fatalf("INSERT seed: %v", err)
	}

	const workers = 32
	for _, tc := range []struct {
		name string
		sql  string
	}{
		{name: "point_pk", sql: "UPDATE rc SET v = v + 1 WHERE id = 1 RETURNING v"},
		{name: "query_wide", sql: "UPDATE rc SET v = v + 1 WHERE tag = 'y' RETURNING v"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var wg sync.WaitGroup
			results := make(chan int64, workers)
			errs := make(chan error, workers)
			for i := 0; i < workers; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					var v int64
					if err := db.QueryRowContext(ctx, tc.sql).Scan(&v); err != nil {
						errs <- err
						return
					}
					results <- v
				}()
			}
			wg.Wait()
			close(results)
			close(errs)
			for err := range errs {
				t.Fatalf("concurrent UPDATE RETURNING error: %v", err)
			}
			seen := make(map[int64]bool, workers)
			for v := range results {
				if seen[v] {
					t.Fatalf("duplicate RETURNING value %d under concurrency", v)
				}
				seen[v] = true
			}
			if len(seen) != workers {
				t.Fatalf("got %d distinct RETURNING values, want %d", len(seen), workers)
			}
			for i := int64(1); i <= workers; i++ {
				if !seen[i] {
					t.Fatalf("missing RETURNING value %d", i)
				}
			}
		})
	}
}

func TestDMLDocumentInsertReturningConcurrentAtomicity(t *testing.T) {
	db, _, cleanup := openPGDDLTestDB(t)
	defer cleanup()
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, "CREATE TABLE ric ENGINE = document"); err != nil {
		t.Fatalf("CREATE TABLE ric: %v", err)
	}

	const nRows = 256
	vals := make([]string, nRows)
	for i := range vals {
		vals[i] = "(1)"
	}
	insSQL := "INSERT INTO ric (v) VALUES " + strings.Join(vals, ",") + " RETURNING v"

	stop := make(chan struct{})
	var updWG sync.WaitGroup
	updWG.Add(1)
	go func() {
		defer updWG.Done()
		for {
			select {
			case <-stop:
				return
			default:
				_, _ = db.ExecContext(ctx, "UPDATE ric SET v = 2")
			}
		}
	}()

	for iter := 0; iter < 5; iter++ {
		rows, err := db.QueryContext(ctx, insSQL)
		if err != nil {
			close(stop)
			updWG.Wait()
			t.Fatalf("iter %d INSERT RETURNING: %v", iter, err)
		}
		count := 0
		for rows.Next() {
			var v int64
			if err := rows.Scan(&v); err != nil {
				rows.Close()
				close(stop)
				updWG.Wait()
				t.Fatalf("iter %d Scan: %v", iter, err)
			}
			if v != 1 {
				rows.Close()
				close(stop)
				updWG.Wait()
				t.Fatalf("iter %d saw concurrent UPDATE value %d in INSERT RETURNING (want 1)", iter, v)
			}
			count++
		}
		rows.Close()
		if count != nRows {
			close(stop)
			updWG.Wait()
			t.Fatalf("iter %d returned %d rows, want %d", iter, count, nRows)
		}
	}
	close(stop)
	updWG.Wait()
}

func TestDMLReturningMemoryLimitPreventsMutation(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	mgr, closeMgr := openNonWALBackendTestManager(t, dir)
	defer closeMgr()

	adminDB := tdbsql.OpenDB(mgr)
	defer adminDB.Close()
	limitedDB := tdbsql.OpenDB(mgr, tdbsql.WithMaxMemoryBytes(128))
	defer limitedDB.Close()

	// 1. UPDATE ... RETURNING exceeding MaxMemoryBytes must NOT commit the update.
	if _, err := adminDB.ExecContext(ctx, "CREATE TABLE upd_mem (id INT PRIMARY KEY, v TEXT NOT NULL)"); err != nil {
		t.Fatalf("CREATE TABLE upd_mem: %v", err)
	}
	if _, err := adminDB.ExecContext(ctx, "INSERT INTO upd_mem (id, v) VALUES (1, 'orig')"); err != nil {
		t.Fatalf("INSERT seed: %v", err)
	}
	big := strings.Repeat("z", 256)
	if _, err := limitedDB.QueryContext(ctx, "UPDATE upd_mem SET v = $1 WHERE id = 1 RETURNING *", big); !errors.Is(err, query.ErrMemoryLimitExceeded) {
		t.Fatalf("expected query.ErrMemoryLimitExceeded on UPDATE RETURNING, got %v", err)
	}
	var gotV string
	if err := adminDB.QueryRowContext(ctx, "SELECT v FROM upd_mem WHERE id = 1").Scan(&gotV); err != nil {
		t.Fatalf("SELECT upd_mem: %v", err)
	}
	if gotV != "orig" {
		t.Fatalf("UPDATE committed despite RETURNING memory limit error: got %q, want %q", gotV, "orig")
	}

	// 2. Document INSERT ... RETURNING exceeding MaxMemoryBytes must NOT commit the insert.
	if _, err := adminDB.ExecContext(ctx, "CREATE TABLE doc_mem ENGINE = document"); err != nil {
		t.Fatalf("CREATE TABLE doc_mem: %v", err)
	}
	if _, err := limitedDB.QueryContext(ctx, "INSERT INTO doc_mem (_id, body) VALUES ('d1', $1) RETURNING *", big); !errors.Is(err, query.ErrMemoryLimitExceeded) {
		t.Fatalf("expected query.ErrMemoryLimitExceeded on document INSERT RETURNING, got %v", err)
	}
	var cnt int64
	if err := adminDB.QueryRowContext(ctx, "SELECT COUNT(*) FROM doc_mem").Scan(&cnt); err != nil {
		t.Fatalf("SELECT COUNT(*) doc_mem: %v", err)
	}
	if cnt != 0 {
		t.Fatalf("document INSERT committed despite RETURNING memory limit error: count=%d, want 0", cnt)
	}
}

func TestDMLUpdateReturningPreflightAppliesIncrement(t *testing.T) {
	db, _, cleanup := openPGDDLTestDB(t)
	defer cleanup()
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, "CREATE TABLE inc_ret (id INT PRIMARY KEY, v INT NOT NULL)"); err != nil {
		t.Fatalf("CREATE TABLE inc_ret: %v", err)
	}
	if _, err := db.ExecContext(ctx, "INSERT INTO inc_ret (id, v) VALUES (1, 0)"); err != nil {
		t.Fatalf("INSERT seed: %v", err)
	}
	var out string
	if err := db.QueryRowContext(ctx,
		"UPDATE inc_ret SET v = v + 1 WHERE id = 1 RETURNING REGEXP_REPLACE('abc', CASE WHEN v = 0 THEN '[' ELSE 'a' END, 'x')",
	).Scan(&out); err != nil {
		t.Fatalf("UPDATE RETURNING with increment branch: %v", err)
	}
	if out != "xbc" {
		t.Fatalf("got %q, want %q", out, "xbc")
	}
}

func TestDMLUpdateReturningPreflightAppliesNestedJSON(t *testing.T) {
	db, _, cleanup := openPGDDLTestDB(t)
	defer cleanup()
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, "CREATE TABLE sj (id INT PRIMARY KEY, j JSON) ENGINE = row"); err != nil {
		t.Fatalf("CREATE TABLE sj: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO sj (id, j) VALUES (1, '{"nested":0}')`); err != nil {
		t.Fatalf("INSERT sj: %v", err)
	}
	// Updating j.nested = 1 selects the invalid regex branch '[' in RETURNING;
	// preflight must catch this and abort BEFORE mutating j.nested.
	if _, err := db.QueryContext(ctx,
		"UPDATE sj SET j.nested = 1 WHERE id = 1 RETURNING REGEXP_REPLACE('abc', CASE WHEN j.nested = 1 THEN '[' ELSE 'a' END, 'x')",
	); err == nil {
		t.Fatalf("expected invalid-regex error from RETURNING on updated j.nested=1")
	}
	var nested int64
	if err := db.QueryRowContext(ctx, "SELECT j.nested FROM sj WHERE id = 1").Scan(&nested); err != nil {
		t.Fatalf("SELECT j.nested: %v", err)
	}
	if nested != 0 {
		t.Fatalf("j.nested was mutated to %d despite preflight RETURNING error (want 0)", nested)
	}
}

func TestDMLUpdateReturningPreflightRebuildsVirtualDoc(t *testing.T) {
	db, _, cleanup := openPGDDLTestDB(t)
	defer cleanup()
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, "CREATE TABLE vdoc_upd (id INT PRIMARY KEY, v TEXT NOT NULL) ENGINE = row"); err != nil {
		t.Fatalf("CREATE TABLE vdoc_upd: %v", err)
	}
	if _, err := db.ExecContext(ctx, "INSERT INTO vdoc_upd (id, v) VALUES (1, 'old')"); err != nil {
		t.Fatalf("INSERT vdoc_upd: %v", err)
	}
	// Updating v = 'changed' causes CAST(_doc AS TEXT) LIKE '%changed%' to trigger
	// the invalid regex branch '['; preflight must rebuild _doc and abort before mutating v.
	if _, err := db.QueryContext(ctx,
		"UPDATE vdoc_upd SET v = 'changed' WHERE id = 1 RETURNING REGEXP_REPLACE('abc', CASE WHEN CAST(_doc AS TEXT) LIKE '%changed%' THEN '[' ELSE 'a' END, 'x')",
	); err == nil {
		t.Fatalf("expected invalid-regex error from RETURNING referencing updated _doc")
	}
	var gotV string
	if err := db.QueryRowContext(ctx, "SELECT v FROM vdoc_upd WHERE id = 1").Scan(&gotV); err != nil {
		t.Fatalf("SELECT v: %v", err)
	}
	if gotV != "old" {
		t.Fatalf("v was mutated to %q despite preflight RETURNING error on _doc (want %q)", gotV, "old")
	}
}

func TestDMLUpdateReturningPreflightNormalizesTypedSetValues(t *testing.T) {
	db, _, cleanup := openPGDDLTestDB(t)
	defer cleanup()
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, "CREATE TABLE typed_upd (id INT PRIMARY KEY, j JSON, b BYTEA) ENGINE = row"); err != nil {
		t.Fatalf("CREATE TABLE typed_upd: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO typed_upd (id, j, b) VALUES (1, '{"nested":0}', 'aGVsbG8=')`); err != nil {
		t.Fatalf("INSERT typed_upd: %v", err)
	}

	// Whole-column JSON replacement must decode the JSON string before rebuilding
	// _doc and evaluating RETURNING expressions, so invalid regex aborts before commit.
	if _, err := db.QueryContext(ctx,
		`UPDATE typed_upd SET j = '{"nested":1}' WHERE id = 1 RETURNING REGEXP_REPLACE('abc', CASE WHEN CAST(_doc AS TEXT) LIKE '%"nested":1%' THEN '[' ELSE 'a' END, 'x')`,
	); err == nil {
		t.Fatalf("expected invalid-regex error from RETURNING on whole-column JSON assignment via _doc")
	}
	var nested int64
	if err := db.QueryRowContext(ctx, "SELECT j.nested FROM typed_upd WHERE id = 1").Scan(&nested); err != nil {
		t.Fatalf("SELECT j.nested: %v", err)
	}
	if nested != 0 {
		t.Fatalf("j.nested was mutated to %d despite preflight RETURNING error on _doc (want 0)", nested)
	}

	// Direct nested field access on whole-column JSON replacement must also see decoded object.
	if _, err := db.QueryContext(ctx,
		`UPDATE typed_upd SET j = '{"nested":2}' WHERE id = 1 RETURNING REGEXP_REPLACE('abc', CASE WHEN j.nested = 2 THEN '[' ELSE 'a' END, 'x')`,
	); err == nil {
		t.Fatalf("expected invalid-regex error from RETURNING on whole-column JSON assignment via j.nested")
	}
	if err := db.QueryRowContext(ctx, "SELECT j.nested FROM typed_upd WHERE id = 1").Scan(&nested); err != nil {
		t.Fatalf("SELECT j.nested (2): %v", err)
	}
	if nested != 0 {
		t.Fatalf("j.nested was mutated to %d despite preflight RETURNING error on j.nested (want 0)", nested)
	}

	// BYTEA base64 string assignment must decode to bytes before preflighting RETURNING.
	if _, err := db.QueryContext(ctx,
		`UPDATE typed_upd SET b = 'd29ybGQ=' WHERE id = 1 RETURNING REGEXP_REPLACE('abc', CASE WHEN OCTET_LENGTH(b) = 5 THEN '[' ELSE 'a' END, 'x')`,
	); err == nil {
		t.Fatalf("expected invalid-regex error from RETURNING on BYTEA base64 assignment")
	}
	var gotB []byte
	if err := db.QueryRowContext(ctx, "SELECT b FROM typed_upd WHERE id = 1").Scan(&gotB); err != nil {
		t.Fatalf("SELECT b: %v", err)
	}
	if string(gotB) != "hello" {
		t.Fatalf("b was mutated to %q despite preflight RETURNING error (want %q)", string(gotB), "hello")
	}
}

func TestDMLUpdateReturningPreflightStagesNewDocumentFields(t *testing.T) {
	db, _, cleanup := openPGDDLTestDB(t)
	defer cleanup()
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, "CREATE TABLE docs"); err != nil {
		t.Fatalf("CREATE TABLE docs: %v", err)
	}
	if _, err := db.ExecContext(ctx, "INSERT INTO docs (_id, name) VALUES ('one', 'alpha')"); err != nil {
		t.Fatalf("INSERT docs: %v", err)
	}

	// Introducing a previously absent top-level field 'fresh' must be staged in
	// preflight so RETURNING sees fresh=1 and aborts before mutating the doc.
	if _, err := db.QueryContext(ctx,
		"UPDATE docs SET fresh = 1 WHERE _id = 'one' RETURNING REGEXP_REPLACE('abc', CASE WHEN fresh = 1 THEN '[' ELSE 'a' END, 'x')",
	); err == nil {
		t.Fatalf("expected invalid-regex error from RETURNING on newly introduced field fresh=1")
	}
	var fresh any
	if err := db.QueryRowContext(ctx, "SELECT fresh FROM docs WHERE _id = 'one'").Scan(&fresh); err != nil {
		t.Fatalf("SELECT fresh: %v", err)
	}
	if fresh != nil {
		t.Fatalf("fresh was persisted as %v despite preflight RETURNING error (want nil)", fresh)
	}

	// Introducing a previously absent nested object path 'nested.a' must also be staged.
	if _, err := db.QueryContext(ctx,
		"UPDATE docs SET nested.a = 1 WHERE _id = 'one' RETURNING REGEXP_REPLACE('abc', CASE WHEN nested.a = 1 THEN '[' ELSE 'a' END, 'x')",
	); err == nil {
		t.Fatalf("expected invalid-regex error from RETURNING on newly introduced nested.a=1")
	}
	var nestedA any
	if err := db.QueryRowContext(ctx, "SELECT nested.a FROM docs WHERE _id = 'one'").Scan(&nestedA); err != nil {
		t.Fatalf("SELECT nested.a: %v", err)
	}
	if nestedA != nil {
		t.Fatalf("nested.a was persisted as %v despite preflight RETURNING error (want nil)", nestedA)
	}
}

func TestDMLReturningExecPathValidation(t *testing.T) {
	db, _, cleanup := openPGDDLTestDB(t)
	defer cleanup()
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, "CREATE TABLE ret_exec (id INT PRIMARY KEY, v TEXT NOT NULL) ENGINE = row"); err != nil {
		t.Fatalf("CREATE TABLE ret_exec: %v", err)
	}
	if _, err := db.ExecContext(ctx, "INSERT INTO ret_exec (id, v) VALUES (1, 'orig')"); err != nil {
		t.Fatalf("INSERT ret_exec: %v", err)
	}

	// ExecContext with invalid RETURNING on DELETE must fail without deleting.
	if _, err := db.ExecContext(ctx, "DELETE FROM ret_exec WHERE id = 1 RETURNING no_such_function(v)"); err == nil {
		t.Fatalf("expected error from DELETE ... RETURNING no_such_function(v) via ExecContext")
	}
	// Prepared Stmt.ExecContext with invalid RETURNING on DELETE must also fail without deleting.
	stmt, err := db.PrepareContext(ctx, "DELETE FROM ret_exec WHERE id = $1 RETURNING no_such_function(v)")
	if err != nil {
		t.Fatalf("PrepareContext DELETE RETURNING: %v", err)
	}
	defer stmt.Close()
	if _, err := stmt.ExecContext(ctx, 1); err == nil {
		t.Fatalf("expected error from prepared DELETE ... RETURNING no_such_function(v) via Stmt.ExecContext")
	}

	// ExecContext with invalid RETURNING on UPDATE must fail without mutating.
	if _, err := db.ExecContext(ctx, "UPDATE ret_exec SET v = 'mutated' WHERE id = 1 RETURNING no_such_function(v)"); err == nil {
		t.Fatalf("expected error from UPDATE ... RETURNING no_such_function(v) via ExecContext")
	}

	// ExecContext with invalid RETURNING on INSERT must fail without inserting.
	if _, err := db.ExecContext(ctx, "INSERT INTO ret_exec (id, v) VALUES (2, 'bad') RETURNING no_such_function(v)"); err == nil {
		t.Fatalf("expected error from INSERT ... RETURNING no_such_function(v) via ExecContext")
	}

	// Verify table state is completely untouched.
	var cnt int64
	var gotV string
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM ret_exec").Scan(&cnt); err != nil {
		t.Fatalf("SELECT COUNT(*): %v", err)
	}
	if cnt != 1 {
		t.Fatalf("row count = %d, want 1 after failed RETURNING Exec calls", cnt)
	}
	if err := db.QueryRowContext(ctx, "SELECT v FROM ret_exec WHERE id = 1").Scan(&gotV); err != nil {
		t.Fatalf("SELECT v: %v", err)
	}
	if gotV != "orig" {
		t.Fatalf("v = %q, want %q", gotV, "orig")
	}

	// Valid ExecContext with RETURNING must succeed and report RowsAffected.
	res, err := db.ExecContext(ctx, "INSERT INTO ret_exec (id, v) VALUES (2, 'two'), (3, 'three') RETURNING id")
	if err != nil {
		t.Fatalf("valid INSERT RETURNING via ExecContext: %v", err)
	}
	if n, err := res.RowsAffected(); err != nil || n != 2 {
		t.Fatalf("INSERT RETURNING RowsAffected = (%d, %v), want (2, nil)", n, err)
	}
	res, err = db.ExecContext(ctx, "UPDATE ret_exec SET v = 'updated' WHERE id >= 2 RETURNING id")
	if err != nil {
		t.Fatalf("valid UPDATE RETURNING via ExecContext: %v", err)
	}
	if n, err := res.RowsAffected(); err != nil || n != 2 {
		t.Fatalf("UPDATE RETURNING RowsAffected = (%d, %v), want (2, nil)", n, err)
	}
	res, err = db.ExecContext(ctx, "DELETE FROM ret_exec WHERE id >= 2 RETURNING id")
	if err != nil {
		t.Fatalf("valid DELETE RETURNING via ExecContext: %v", err)
	}
	if n, err := res.RowsAffected(); err != nil || n != 2 {
		t.Fatalf("DELETE RETURNING RowsAffected = (%d, %v), want (2, nil)", n, err)
	}

	// ExecContext with RETURNING inside an explicit transaction succeeds and reports RowsAffected.
	txDB, txCleanup := openNativeReturningTestDB(t)
	defer txCleanup()
	if _, err := txDB.ExecContext(ctx, "CREATE TABLE ret_exec (id INT PRIMARY KEY, v TEXT) ENGINE = row"); err != nil {
		t.Fatalf("CREATE TABLE ret_exec (native): %v", err)
	}
	if _, err := txDB.ExecContext(ctx, "INSERT INTO ret_exec (id, v) VALUES (1, 'orig')"); err != nil {
		t.Fatalf("seed ret_exec (native): %v", err)
	}
	tx, err := txDB.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	res, err = tx.ExecContext(ctx, "INSERT INTO ret_exec (id, v) VALUES (10, 'ten'), (11, 'eleven') RETURNING id")
	if err != nil {
		_ = tx.Rollback()
		t.Fatalf("tx.ExecContext INSERT RETURNING: %v", err)
	}
	if n, err := res.RowsAffected(); err != nil || n != 2 {
		_ = tx.Rollback()
		t.Fatalf("tx.ExecContext INSERT RETURNING RowsAffected = (%d, %v), want (2, nil)", n, err)
	}
	res, err = tx.ExecContext(ctx, "UPDATE ret_exec SET v = 'tx_upd' WHERE id >= 10 RETURNING id")
	if err != nil {
		_ = tx.Rollback()
		t.Fatalf("tx.ExecContext UPDATE RETURNING: %v", err)
	}
	if n, err := res.RowsAffected(); err != nil || n != 2 {
		_ = tx.Rollback()
		t.Fatalf("tx.ExecContext UPDATE RETURNING RowsAffected = (%d, %v), want (2, nil)", n, err)
	}
	res, err = tx.ExecContext(ctx, "DELETE FROM ret_exec WHERE id = 1 RETURNING id")
	if err != nil {
		_ = tx.Rollback()
		t.Fatalf("tx.ExecContext DELETE RETURNING: %v", err)
	}
	if n, err := res.RowsAffected(); err != nil || n != 1 {
		_ = tx.Rollback()
		t.Fatalf("tx.ExecContext DELETE RETURNING RowsAffected = (%d, %v), want (1, nil)", n, err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("tx.Rollback: %v", err)
	}
	// Rollback must preserve original row id=1 and discard rows 10, 11.
	if err := txDB.QueryRowContext(ctx, "SELECT COUNT(*) FROM ret_exec").Scan(&cnt); err != nil {
		t.Fatalf("SELECT COUNT after tx rollback: %v", err)
	}
	if cnt != 1 {
		t.Fatalf("row count after tx rollback = %d, want 1", cnt)
	}
}

func openNativeReturningTestDB(t *testing.T, opts ...tdbsql.Option) (*sql.DB, func()) {
	t.Helper()
	tOpts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, t.TempDir())
	tOpts.MemtableMode = "cow_btree"
	tOpts.COWMemtableLimits = treedb.StandaloneCOWMemtableLimits()
	tOpts.BackgroundCheckpointInterval = -1
	tOpts.BackgroundCheckpointIdleDuration = -1
	owner, err := treedb.Open(tOpts)
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		_ = owner.Close()
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := collections.NewCollectionManager(backend)
	db := tdbsql.OpenDB(mgr, opts...)
	return db, func() {
		_ = db.Close()
		_ = mgr.Close()
		_ = owner.Close()
	}
}

func TestDMLReturningInTx_RowEngine_RYOW_CommitRollbackSavepoint(t *testing.T) {
	db, cleanup := openNativeReturningTestDB(t)
	defer cleanup()
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, `
		CREATE TABLE tx_row_ret (
			id BIGINT NOT NULL PRIMARY KEY,
			name TEXT NOT NULL,
			score BIGINT NOT NULL,
			raw BYTEA NULL
		) ENGINE = row
	`); err != nil {
		t.Fatalf("CREATE TABLE tx_row_ret: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO tx_row_ret (id, name, score, raw) VALUES (1, 'seed', 10, $1)`, []byte("abc")); err != nil {
		t.Fatalf("seed insert: %v", err)
	}

	// 1. RYOW + COMMIT using *sql.Tx
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	var gotID, gotScore int64
	var gotName string
	var gotRaw []byte
	if err := tx.QueryRowContext(ctx,
		`INSERT INTO tx_row_ret (id, name, score, raw) VALUES (2, 'bob', 20, $1) RETURNING *`,
		[]byte("xyz"),
	).Scan(&gotID, &gotName, &gotScore, &gotRaw); err != nil {
		_ = tx.Rollback()
		t.Fatalf("tx INSERT RETURNING *: %v", err)
	}
	if gotID != 2 || gotName != "bob" || gotScore != 20 || string(gotRaw) != "xyz" {
		_ = tx.Rollback()
		t.Fatalf("tx INSERT RETURNING * = (%d, %q, %d, %q), want (2, bob, 20, xyz)", gotID, gotName, gotScore, string(gotRaw))
	}

	// UPDATE staged row via point-ID fast path + expression RETURNING
	var doubled int64
	if err := tx.QueryRowContext(ctx,
		`UPDATE tx_row_ret SET score = score + 5, name = 'bobby' WHERE id = 2 RETURNING id, name, score * 2 AS doubled, raw`,
	).Scan(&gotID, &gotName, &doubled, &gotRaw); err != nil {
		_ = tx.Rollback()
		t.Fatalf("tx point UPDATE RETURNING: %v", err)
	}
	if gotID != 2 || gotName != "bobby" || doubled != 50 || string(gotRaw) != "xyz" {
		_ = tx.Rollback()
		t.Fatalf("tx point UPDATE RETURNING = (%d, %q, %d, %q), want (2, bobby, 50, xyz)", gotID, gotName, doubled, string(gotRaw))
	}

	// UPDATE both committed and staged rows via general WHERE
	rows, err := tx.QueryContext(ctx,
		`UPDATE tx_row_ret SET score = score + 1 WHERE score >= 10 RETURNING id, score`,
	)
	if err != nil {
		_ = tx.Rollback()
		t.Fatalf("tx general UPDATE RETURNING: %v", err)
	}
	gotScores := map[int64]int64{}
	for rows.Next() {
		var id, sc int64
		if err := rows.Scan(&id, &sc); err != nil {
			_ = rows.Close()
			_ = tx.Rollback()
			t.Fatalf("scan general UPDATE RETURNING: %v", err)
		}
		gotScores[id] = sc
	}
	_ = rows.Close()
	if len(gotScores) != 2 || gotScores[1] != 11 || gotScores[2] != 26 {
		_ = tx.Rollback()
		t.Fatalf("general UPDATE RETURNING scores = %v, want {1:11, 2:26}", gotScores)
	}

	// INSERT ... SELECT ... RETURNING with params in both SELECT and RETURNING
	var insSelID, insSelScore int64
	if err := tx.QueryRowContext(ctx,
		`INSERT INTO tx_row_ret (id, name, score) SELECT id + 10, name, score FROM tx_row_ret WHERE id = $1 RETURNING id, score + $2`,
		2, 100,
	).Scan(&insSelID, &insSelScore); err != nil {
		_ = tx.Rollback()
		t.Fatalf("tx INSERT SELECT RETURNING: %v", err)
	}
	if insSelID != 12 || insSelScore != 126 {
		_ = tx.Rollback()
		t.Fatalf("tx INSERT SELECT RETURNING = (%d, %d), want (12, 126)", insSelID, insSelScore)
	}

	// DELETE ... RETURNING on newly staged row
	if err := tx.QueryRowContext(ctx,
		`DELETE FROM tx_row_ret WHERE id = 12 RETURNING id, name, score`,
	).Scan(&gotID, &gotName, &gotScore); err != nil {
		_ = tx.Rollback()
		t.Fatalf("tx DELETE RETURNING: %v", err)
	}
	if gotID != 12 || gotName != "bobby" || gotScore != 26 {
		_ = tx.Rollback()
		t.Fatalf("tx DELETE RETURNING = (%d, %q, %d), want (12, bobby, 26)", gotID, gotName, gotScore)
	}

	// Uncommitted mutations must NOT be visible on another connection before Commit.
	var outerCount int64
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM tx_row_ret`).Scan(&outerCount); err != nil {
		_ = tx.Rollback()
		t.Fatalf("outer count before commit: %v", err)
	}
	if outerCount != 1 {
		_ = tx.Rollback()
		t.Fatalf("outer count before commit = %d, want 1", outerCount)
	}

	if err := tx.Commit(); err != nil {
		t.Fatalf("tx.Commit: %v", err)
	}

	// Committed state visible outside tx.
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM tx_row_ret`).Scan(&outerCount); err != nil {
		t.Fatalf("outer count after commit: %v", err)
	}
	if outerCount != 2 {
		t.Fatalf("outer count after commit = %d, want 2", outerCount)
	}

	// 2. SAVEPOINT + ROLLBACK TO SAVEPOINT via explicit SQL BEGIN
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("db.Conn: %v", err)
	}
	defer func() { _ = conn.Close() }()

	if _, err := conn.ExecContext(ctx, `BEGIN`); err != nil {
		t.Fatalf("BEGIN: %v", err)
	}
	if err := conn.QueryRowContext(ctx,
		`INSERT INTO tx_row_ret (id, name, score) VALUES (3, 'keep', 30) RETURNING id`,
	).Scan(&gotID); err != nil || gotID != 3 {
		_, _ = conn.ExecContext(ctx, `ROLLBACK`)
		t.Fatalf("pre-sp INSERT RETURNING: id=%d err=%v", gotID, err)
	}
	if _, err := conn.ExecContext(ctx, `SAVEPOINT sp1`); err != nil {
		_, _ = conn.ExecContext(ctx, `ROLLBACK`)
		t.Fatalf("SAVEPOINT sp1: %v", err)
	}
	if err := conn.QueryRowContext(ctx,
		`INSERT INTO tx_row_ret (id, name, score) VALUES (4, 'discard', 40) RETURNING id`,
	).Scan(&gotID); err != nil || gotID != 4 {
		_, _ = conn.ExecContext(ctx, `ROLLBACK`)
		t.Fatalf("post-sp INSERT RETURNING: id=%d err=%v", gotID, err)
	}
	if err := conn.QueryRowContext(ctx,
		`UPDATE tx_row_ret SET score = 999 WHERE id = 3 RETURNING score`,
	).Scan(&gotScore); err != nil || gotScore != 999 {
		_, _ = conn.ExecContext(ctx, `ROLLBACK`)
		t.Fatalf("post-sp UPDATE RETURNING: score=%d err=%v", gotScore, err)
	}
	if err := conn.QueryRowContext(ctx,
		`DELETE FROM tx_row_ret WHERE id = 1 RETURNING id`,
	).Scan(&gotID); err != nil || gotID != 1 {
		_, _ = conn.ExecContext(ctx, `ROLLBACK`)
		t.Fatalf("post-sp DELETE RETURNING: id=%d err=%v", gotID, err)
	}
	if _, err := conn.ExecContext(ctx, `ROLLBACK TO SAVEPOINT sp1`); err != nil {
		_, _ = conn.ExecContext(ctx, `ROLLBACK`)
		t.Fatalf("ROLLBACK TO SAVEPOINT sp1: %v", err)
	}
	// Verify RYOW state after ROLLBACK TO SAVEPOINT: id=1 restored, id=3 score=30, id=4 gone.
	if err := conn.QueryRowContext(ctx, `SELECT score FROM tx_row_ret WHERE id = 3`).Scan(&gotScore); err != nil || gotScore != 30 {
		_, _ = conn.ExecContext(ctx, `ROLLBACK`)
		t.Fatalf("post-rollback-to-sp id=3 score = (%d, %v), want (30, nil)", gotScore, err)
	}
	if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM tx_row_ret`).Scan(&outerCount); err != nil || outerCount != 3 {
		_, _ = conn.ExecContext(ctx, `ROLLBACK`)
		t.Fatalf("post-rollback-to-sp count = (%d, %v), want (3, nil)", outerCount, err)
	}
	if _, err := conn.ExecContext(ctx, `COMMIT`); err != nil {
		t.Fatalf("COMMIT: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM tx_row_ret`).Scan(&outerCount); err != nil || outerCount != 3 {
		t.Fatalf("committed count = (%d, %v), want (3, nil)", outerCount, err)
	}
}

func TestDMLReturningInTx_JSONDocument_RYOW_RollbackSavepoint(t *testing.T) {
	db, cleanup := openNativeReturningTestDB(t)
	defer cleanup()
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, `CREATE TABLE tx_json_ret ENGINE = document WITH (document_format = 'json')`); err != nil {
		t.Fatalf("CREATE TABLE tx_json_ret: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO tx_json_ret (_id, name, score) VALUES ('k1', 'alice', 10)`); err != nil {
		t.Fatalf("seed insert: %v", err)
	}

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("db.Conn: %v", err)
	}
	defer func() { _ = conn.Close() }()

	if _, err := conn.ExecContext(ctx, `BEGIN`); err != nil {
		t.Fatalf("BEGIN: %v", err)
	}

	var gotID, gotName string
	var gotScore int64
	if err := conn.QueryRowContext(ctx,
		`INSERT INTO tx_json_ret (_id, name, score) VALUES ('k2', 'bob', 20) RETURNING _id, name, score`,
	).Scan(&gotID, &gotName, &gotScore); err != nil {
		_, _ = conn.ExecContext(ctx, `ROLLBACK`)
		t.Fatalf("json tx INSERT RETURNING: %v", err)
	}
	if gotID != "k2" || gotName != "bob" || gotScore != 20 {
		_, _ = conn.ExecContext(ctx, `ROLLBACK`)
		t.Fatalf("json tx INSERT RETURNING = (%q, %q, %d), want (k2, bob, 20)", gotID, gotName, gotScore)
	}

	if _, err := conn.ExecContext(ctx, `SAVEPOINT s1`); err != nil {
		_, _ = conn.ExecContext(ctx, `ROLLBACK`)
		t.Fatalf("SAVEPOINT s1: %v", err)
	}
	if err := conn.QueryRowContext(ctx,
		`UPDATE tx_json_ret SET score = score + 5 WHERE _id = 'k2' RETURNING _id, score`,
	).Scan(&gotID, &gotScore); err != nil || gotID != "k2" || gotScore != 25 {
		_, _ = conn.ExecContext(ctx, `ROLLBACK`)
		t.Fatalf("json tx UPDATE RETURNING = (%q, %d, %v), want (k2, 25, nil)", gotID, gotScore, err)
	}
	if err := conn.QueryRowContext(ctx,
		`DELETE FROM tx_json_ret WHERE name = 'alice' RETURNING _id, name, score`,
	).Scan(&gotID, &gotName, &gotScore); err != nil || gotID != "k1" || gotName != "alice" || gotScore != 10 {
		_, _ = conn.ExecContext(ctx, `ROLLBACK`)
		t.Fatalf("json tx DELETE RETURNING = (%q, %q, %d, %v), want (k1, alice, 10, nil)", gotID, gotName, gotScore, err)
	}

	// Roll back to savepoint: k1 restored, k2 score back to 20.
	if _, err := conn.ExecContext(ctx, `ROLLBACK TO SAVEPOINT s1`); err != nil {
		_, _ = conn.ExecContext(ctx, `ROLLBACK`)
		t.Fatalf("ROLLBACK TO SAVEPOINT s1: %v", err)
	}
	if err := conn.QueryRowContext(ctx, `SELECT score FROM tx_json_ret WHERE _id = 'k2'`).Scan(&gotScore); err != nil || gotScore != 20 {
		_, _ = conn.ExecContext(ctx, `ROLLBACK`)
		t.Fatalf("after sp rollback k2 score = (%d, %v), want (20, nil)", gotScore, err)
	}
	var cnt int64
	if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM tx_json_ret`).Scan(&cnt); err != nil || cnt != 2 {
		_, _ = conn.ExecContext(ctx, `ROLLBACK`)
		t.Fatalf("after sp rollback count = (%d, %v), want (2, nil)", cnt, err)
	}
	if _, err := conn.ExecContext(ctx, `COMMIT`); err != nil {
		t.Fatalf("COMMIT: %v", err)
	}

	// Full ROLLBACK test on JSON collection
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx rollback test: %v", err)
	}
	if err := tx.QueryRowContext(ctx,
		`DELETE FROM tx_json_ret WHERE _id = 'k2' RETURNING _id`,
	).Scan(&gotID); err != nil || gotID != "k2" {
		_ = tx.Rollback()
		t.Fatalf("tx DELETE RETURNING before rollback: %q %v", gotID, err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("tx.Rollback: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM tx_json_ret`).Scan(&cnt); err != nil || cnt != 2 {
		t.Fatalf("count after full rollback = (%d, %v), want (2, nil)", cnt, err)
	}
}

func TestDMLReturningInTx_MemoryBudgetAtomic(t *testing.T) {
	db, cleanup := openNativeReturningTestDB(t, tdbsql.WithMaxMemoryBytes(256))
	defer cleanup()
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, `CREATE TABLE tx_mem_t (id BIGINT NOT NULL PRIMARY KEY, body TEXT NOT NULL) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE tx_mem_t: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO tx_mem_t (id, body) VALUES (1, 'ok')`); err != nil {
		t.Fatalf("seed insert: %v", err)
	}
	big := string(bytes.Repeat([]byte("z"), 1024))
	if _, err := db.ExecContext(ctx, `INSERT INTO tx_mem_t (id, body) VALUES (9, $1)`, big); err != nil {
		t.Fatalf("seed big row insert: %v", err)
	}

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	if _, err := tx.QueryContext(ctx, `INSERT INTO tx_mem_t (id, body) VALUES (2, $1) RETURNING *`, big); !errors.Is(err, query.ErrMemoryLimitExceeded) {
		_ = tx.Rollback()
		t.Fatalf("tx INSERT RETURNING memory budget err = %v, want ErrMemoryLimitExceeded", err)
	}
	if _, err := tx.QueryContext(ctx, `UPDATE tx_mem_t SET body = $1 WHERE id = 1 RETURNING *`, big); !errors.Is(err, query.ErrMemoryLimitExceeded) {
		_ = tx.Rollback()
		t.Fatalf("tx UPDATE RETURNING memory budget err = %v, want ErrMemoryLimitExceeded", err)
	}
	if _, err := tx.QueryContext(ctx, `DELETE FROM tx_mem_t WHERE id = 9 RETURNING *`); !errors.Is(err, query.ErrMemoryLimitExceeded) {
		_ = tx.Rollback()
		t.Fatalf("tx DELETE RETURNING memory budget err = %v, want ErrMemoryLimitExceeded", err)
	}
	// None of the failed statements should have mutated tx state.
	var body string
	if err := tx.QueryRowContext(ctx, `SELECT body FROM tx_mem_t WHERE id = 1`).Scan(&body); err != nil || body != "ok" {
		_ = tx.Rollback()
		t.Fatalf("tx state after budget failures: body=(%q, %v), want (ok, nil)", body, err)
	}
	var gotID int64
	if err := tx.QueryRowContext(ctx, `SELECT id FROM tx_mem_t WHERE id = 9`).Scan(&gotID); err != nil || gotID != 9 {
		_ = tx.Rollback()
		t.Fatalf("tx row 9 after failed DELETE RETURNING = (%d, %v), want (9, nil)", gotID, err)
	}
	if err := tx.QueryRowContext(ctx, `SELECT id FROM tx_mem_t WHERE id = 2`).Scan(&gotID); !errors.Is(err, sql.ErrNoRows) {
		_ = tx.Rollback()
		t.Fatalf("tx row 2 after failed INSERT RETURNING = (%d, %v), want ErrNoRows", gotID, err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("tx.Commit: %v", err)
	}
}
