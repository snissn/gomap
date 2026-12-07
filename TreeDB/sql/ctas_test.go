package sql_test

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"errors"
	"testing"

	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func openCTASTestDB(t *testing.T) *stdsql.DB {
	t.Helper()
	db, err := stdsql.Open("treedb", t.TempDir())
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func TestCreateTableAsSelect(t *testing.T) {
	db := openCTASTestDB(t)

	if _, err := db.Exec(`CREATE TABLE src (id INT, name TEXT, score DOUBLE, active BOOL, raw BYTEA, tags JSON)`); err != nil {
		t.Fatalf("CREATE TABLE src: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO src (id, name, score, active, raw, tags) VALUES (1, 'alice', 9.5, true, '\xdeadbeef'::bytea, ARRAY['go', 'db']), (2, 'bob', 7.25, false, '\x0102'::bytea, ARRAY['sql'])`); err != nil {
		t.Fatalf("INSERT src: %v", err)
	}

	t.Run("basic_ctas_preserves_types_and_positional_insert", func(t *testing.T) {
		res, err := db.Exec(`CREATE TABLE dst AS SELECT id, name, score, active, raw, tags FROM src ORDER BY id`)
		if err != nil {
			t.Fatalf("CTAS dst: %v", err)
		}
		if n, err := res.RowsAffected(); err != nil || n != 2 {
			t.Fatalf("RowsAffected = %d, err = %v, want 2", n, err)
		}

		// Verify native types round-tripped without stringification.
		var (
			id     int64
			name   string
			score  float64
			active bool
			raw    []byte
			tags   string
		)
		if err := db.QueryRow(`SELECT id, name, score, active, raw, tags FROM dst WHERE id = 1`).Scan(&id, &name, &score, &active, &raw, &tags); err != nil {
			t.Fatalf("SELECT dst: %v", err)
		}
		if id != 1 || name != "alice" || score != 9.5 || !active || !bytes.Equal(raw, []byte{0xde, 0xad, 0xbe, 0xef}) || tags != `["go","db"]` {
			t.Fatalf("unexpected row: id=%d name=%q score=%v active=%v raw=%x tags=%s", id, name, score, active, raw, tags)
		}

		// Verify subsequent positional INSERT works using inferred declared columns.
		if _, err := db.Exec(`INSERT INTO dst VALUES (3, 'carol', 8.0, true, '\x0a0b'::bytea, ARRAY['ts'])`); err != nil {
			t.Fatalf("positional INSERT into CTAS table: %v", err)
		}
		var cnt int64
		if err := db.QueryRow(`SELECT COUNT(*) FROM dst`).Scan(&cnt); err != nil {
			t.Fatalf("COUNT dst: %v", err)
		}
		if cnt != 3 {
			t.Fatalf("COUNT dst = %d, want 3", cnt)
		}
	})

	t.Run("ctas_with_cte_and_params", func(t *testing.T) {
		res, err := db.Exec(`CREATE TABLE dst_cte AS WITH filtered AS (SELECT id, name FROM src WHERE id >= $1) SELECT id, name FROM filtered`, 2)
		if err != nil {
			t.Fatalf("CTAS WITH CTE: %v", err)
		}
		if n, err := res.RowsAffected(); err != nil || n != 1 {
			t.Fatalf("RowsAffected = %d, err = %v, want 1", n, err)
		}
		var id int64
		var name string
		if err := db.QueryRow(`SELECT id, name FROM dst_cte`).Scan(&id, &name); err != nil {
			t.Fatalf("SELECT dst_cte: %v", err)
		}
		if id != 2 || name != "bob" {
			t.Fatalf("got (%d, %q), want (2, bob)", id, name)
		}
	})

	t.Run("ctas_if_not_exists_and_duplicate", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE dst AS SELECT 99 AS id`); err == nil {
			t.Fatalf("expected error creating duplicate table without IF NOT EXISTS")
		}
		res, err := db.Exec(`CREATE TABLE IF NOT EXISTS dst AS SELECT 99 AS id`)
		if err != nil {
			t.Fatalf("CTAS IF NOT EXISTS on existing table: %v", err)
		}
		if n, err := res.RowsAffected(); err != nil || n != 0 {
			t.Fatalf("RowsAffected = %d, err = %v, want 0", n, err)
		}
		// Existing row count must remain untouched (3).
		var cnt int64
		if err := db.QueryRow(`SELECT COUNT(*) FROM dst`).Scan(&cnt); err != nil {
			t.Fatalf("COUNT dst: %v", err)
		}
		if cnt != 3 {
			t.Fatalf("COUNT dst = %d, want 3", cnt)
		}
	})

	t.Run("ctas_with_no_data_and_parenthesized_select", func(t *testing.T) {
		res, err := db.Exec(`CREATE TABLE dst_empty AS (SELECT id, name FROM src) WITH NO DATA`)
		if err != nil {
			t.Fatalf("CTAS WITH NO DATA: %v", err)
		}
		if n, err := res.RowsAffected(); err != nil || n != 0 {
			t.Fatalf("RowsAffected = %d, err = %v, want 0", n, err)
		}
		var cnt int64
		if err := db.QueryRow(`SELECT COUNT(*) FROM dst_empty`).Scan(&cnt); err != nil {
			t.Fatalf("COUNT dst_empty: %v", err)
		}
		if cnt != 0 {
			t.Fatalf("COUNT dst_empty = %d, want 0", cnt)
		}
		if _, err := db.Exec(`INSERT INTO dst_empty VALUES (10, 'dave')`); err != nil {
			t.Fatalf("positional INSERT into WITH NO DATA table: %v", err)
		}
	})

	t.Run("temp_ctas_auto_drops_on_conn_close", func(t *testing.T) {
		ctx := context.Background()
		conn, err := db.Conn(ctx)
		if err != nil {
			t.Fatalf("db.Conn: %v", err)
		}
		if _, err := conn.ExecContext(ctx, `CREATE TEMP TABLE tmp_ctas AS SELECT id, name FROM src`); err != nil {
			_ = conn.Close()
			t.Fatalf("CREATE TEMP TABLE AS SELECT: %v", err)
		}
		var cnt int64
		if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM tmp_ctas`).Scan(&cnt); err != nil {
			_ = conn.Close()
			t.Fatalf("SELECT tmp_ctas: %v", err)
		}
		if cnt != 2 {
			_ = conn.Close()
			t.Fatalf("COUNT tmp_ctas = %d, want 2", cnt)
		}
		if err := conn.Close(); err != nil {
			t.Fatalf("conn.Close: %v", err)
		}
		if err := db.QueryRow(`SELECT COUNT(*) FROM tmp_ctas`).Scan(&cnt); err == nil {
			t.Fatalf("expected temp CTAS table to be dropped after conn close")
		}
	})

	t.Run("context_and_database_name_propagation", func(t *testing.T) {
		ctx := tdbsql.WithDatabaseName(context.Background(), "analytics_db")
		if _, err := db.ExecContext(ctx, `CREATE TABLE db_meta AS SELECT current_database() AS db_name`); err != nil {
			t.Fatalf("CTAS with database context: %v", err)
		}
		var gotDB string
		if err := db.QueryRow(`SELECT db_name FROM db_meta`).Scan(&gotDB); err != nil {
			t.Fatalf("SELECT db_meta: %v", err)
		}
		if gotDB != "analytics_db" {
			t.Fatalf("db_name = %q, want analytics_db", gotDB)
		}

		canceledCtx, cancel := context.WithCancel(context.Background())
		cancel()
		if _, err := db.ExecContext(canceledCtx, `CREATE TABLE canceled_ctas AS SELECT 1 AS x`); !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
	})

	t.Run("fail_closed_in_transactions", func(t *testing.T) {
		ctx := context.Background()
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("BeginTx RW: %v", err)
		}
		if _, err := tx.ExecContext(ctx, `CREATE TABLE tx_ctas AS SELECT 1 AS x`); !errors.Is(err, tdbsql.ErrTransactionsUnsupported) {
			_ = tx.Rollback()
			t.Fatalf("RW tx CTAS err = %v, want ErrTransactionsUnsupported", err)
		}
		_ = tx.Rollback()

		roTx, err := db.BeginTx(ctx, &stdsql.TxOptions{ReadOnly: true})
		if err != nil {
			t.Fatalf("BeginTx RO: %v", err)
		}
		if _, err := roTx.ExecContext(ctx, `CREATE TABLE ro_tx_ctas AS SELECT 1 AS x`); !errors.Is(err, tdbsql.ErrTransactionsUnsupported) {
			_ = roTx.Rollback()
			t.Fatalf("RO tx CTAS err = %v, want ErrTransactionsUnsupported", err)
		}
		_ = roTx.Rollback()
	})
}
