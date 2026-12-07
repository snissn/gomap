package sql_test

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
	"go.mongodb.org/mongo-driver/v2/bson"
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
		if _, err := db.Exec(`CREATE TABLE dst_dup AS SELECT 1 AS id`); err != nil {
			t.Fatalf("seed dst_dup: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO dst_dup VALUES (2), (3)`); err != nil {
			t.Fatalf("insert dst_dup: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE dst_dup AS SELECT 99 AS id`); err == nil {
			t.Fatalf("expected error creating duplicate table without IF NOT EXISTS")
		}
		res, err := db.Exec(`CREATE TABLE IF NOT EXISTS dst_dup AS SELECT 99 AS id`)
		if err != nil {
			t.Fatalf("CTAS IF NOT EXISTS on existing table: %v", err)
		}
		if n, err := res.RowsAffected(); err != nil || n != 0 {
			t.Fatalf("RowsAffected = %d, err = %v, want 0", n, err)
		}
		// Existing row count must remain untouched (3).
		var cnt int64
		if err := db.QueryRow(`SELECT COUNT(*) FROM dst_dup`).Scan(&cnt); err != nil {
			t.Fatalf("COUNT dst_dup: %v", err)
		}
		if cnt != 3 {
			t.Fatalf("COUNT dst_dup = %d, want 3", cnt)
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
		tempDB := openCTASTestDB(t)
		tempDB.SetMaxIdleConns(0)
		if _, err := tempDB.Exec(`CREATE TABLE tmp_src (id INT, name TEXT)`); err != nil {
			t.Fatalf("CREATE TABLE tmp_src: %v", err)
		}
		if _, err := tempDB.Exec(`INSERT INTO tmp_src VALUES (1, 'a'), (2, 'b')`); err != nil {
			t.Fatalf("INSERT tmp_src: %v", err)
		}
		ctx := context.Background()
		conn, err := tempDB.Conn(ctx)
		if err != nil {
			t.Fatalf("tempDB.Conn: %v", err)
		}
		if _, err := conn.ExecContext(ctx, `CREATE TEMP TABLE tmp_ctas AS SELECT id, name FROM tmp_src`); err != nil {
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
		err = tempDB.QueryRow(`SELECT COUNT(*) FROM tmp_ctas`).Scan(&cnt)
		if !errors.Is(err, collections.ErrCollectionNotFound) {
			t.Fatalf("expected ErrCollectionNotFound after conn close, got %v", err)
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

	t.Run("transactional_ctas_and_readonly_guard", func(t *testing.T) {
		ctx := context.Background()
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("BeginTx RW: %v", err)
		}
		if _, err := tx.ExecContext(ctx, `CREATE TABLE tx_ctas AS SELECT 1 AS x`); err != nil {
			_ = tx.Rollback()
			t.Fatalf("RW tx CTAS err = %v, want nil", err)
		}
		if err := tx.Rollback(); err != nil {
			t.Fatalf("RW tx CTAS Rollback: %v", err)
		}
		if _, err := db.QueryContext(ctx, `SELECT x FROM tx_ctas`); err == nil {
			t.Fatalf("tx_ctas should not exist after ROLLBACK")
		}

		roTx, err := db.BeginTx(ctx, &stdsql.TxOptions{ReadOnly: true})
		if err != nil {
			t.Fatalf("BeginTx RO: %v", err)
		}
		if _, err := roTx.ExecContext(ctx, `CREATE TABLE ro_tx_ctas AS SELECT 1 AS x`); !errors.Is(err, tdbsql.ErrReadOnlyTransaction) {
			_ = roTx.Rollback()
			t.Fatalf("RO tx CTAS err = %v, want ErrReadOnlyTransaction", err)
		}
		_ = roTx.Rollback()
	})

	t.Run("preserve_integer_precision_in_mixed_numeric_ctas", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE doc_nums ENGINE = document`); err != nil {
			t.Fatalf("CREATE TABLE doc_nums: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO doc_nums (_id, n) VALUES ('1', 1), ('2', 18446744073709551615)`); err != nil {
			t.Fatalf("INSERT doc_nums: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE cp_nums AS SELECT _id, n FROM doc_nums`); err != nil {
			t.Fatalf("CTAS cp_nums: %v", err)
		}
		var maxU64 string
		if err := db.QueryRow(`SELECT n FROM cp_nums WHERE _id = '2'`).Scan(&maxU64); err != nil {
			t.Fatalf("SELECT cp_nums max uint64: %v", err)
		}
		if maxU64 != "18446744073709551615" {
			t.Fatalf("cp_nums max uint64 = %q, want 18446744073709551615", maxU64)
		}

		// Also test negative int64 + max uint64 (falls back to document engine losslessly).
		if _, err := db.Exec(`CREATE TABLE doc_nums_signed ENGINE = document`); err != nil {
			t.Fatalf("CREATE TABLE doc_nums_signed: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO doc_nums_signed (_id, n) VALUES ('1', -5), ('2', 18446744073709551615)`); err != nil {
			t.Fatalf("INSERT doc_nums_signed: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE cp_nums_signed AS SELECT _id, n FROM doc_nums_signed`); err != nil {
			t.Fatalf("CTAS cp_nums_signed: %v", err)
		}
		var negVal int64
		if err := db.QueryRow(`SELECT n FROM cp_nums_signed WHERE _id = '1'`).Scan(&negVal); err != nil {
			t.Fatalf("SELECT cp_nums_signed neg: %v", err)
		}
		if negVal != -5 {
			t.Fatalf("negVal = %d, want -5", negVal)
		}
		var maxU64Signed string
		if err := db.QueryRow(`SELECT n FROM cp_nums_signed WHERE _id = '2'`).Scan(&maxU64Signed); err != nil {
			t.Fatalf("SELECT cp_nums_signed max uint64: %v", err)
		}
		if maxU64Signed != "18446744073709551615" {
			t.Fatalf("cp_nums_signed max uint64 = %q, want 18446744073709551615", maxU64Signed)
		}
	})

	t.Run("infer_empty_and_all_null_ctas_column_types_from_projection", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE empty_src (id BIGINT, score DOUBLE, active BOOL)`); err != nil {
			t.Fatalf("CREATE TABLE empty_src: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE empty_dst AS SELECT id, score, active FROM empty_src`); err != nil {
			t.Fatalf("CTAS empty_dst: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO empty_dst VALUES (42, 3.5, true)`); err != nil {
			t.Fatalf("positional INSERT into empty_dst: %v", err)
		}
		var id int64
		var score float64
		var active bool
		if err := db.QueryRow(`SELECT id, score, active FROM empty_dst`).Scan(&id, &score, &active); err != nil {
			t.Fatalf("SELECT empty_dst: %v", err)
		}
		if id != 42 || score != 3.5 || !active {
			t.Fatalf("got (%d, %v, %v), want (42, 3.5, true)", id, score, active)
		}

		// Filtered-out rows and all-NULL typed column preserve BIGINT.
		if _, err := db.Exec(`INSERT INTO empty_src (id, score, active) VALUES (NULL, NULL, NULL)`); err != nil {
			t.Fatalf("INSERT NULL row into empty_src: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE null_dst AS SELECT id FROM empty_src`); err != nil {
			t.Fatalf("CTAS null_dst: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO null_dst VALUES (7)`); err != nil {
			t.Fatalf("positional INSERT into null_dst: %v", err)
		}
	})

	t.Run("with_no_data_skips_select_execution", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE bad_cast_src (name TEXT)`); err != nil {
			t.Fatalf("CREATE TABLE bad_cast_src: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO bad_cast_src (name) VALUES ('bad')`); err != nil {
			t.Fatalf("INSERT bad_cast_src: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE nodata_cast_dst AS SELECT name::int AS n FROM bad_cast_src WITH NO DATA`); err != nil {
			t.Fatalf("CTAS WITH NO DATA should skip SELECT execution: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO nodata_cast_dst VALUES (123)`); err != nil {
			t.Fatalf("positional INSERT int into nodata_cast_dst: %v", err)
		}
		var n int64
		if err := db.QueryRow(`SELECT n FROM nodata_cast_dst`).Scan(&n); err != nil {
			t.Fatalf("SELECT nodata_cast_dst: %v", err)
		}
		if n != 123 {
			t.Fatalf("n = %d, want 123", n)
		}
	})

	t.Run("star_with_no_data_matches_select_projection", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE doc_star_src ENGINE = document`); err != nil {
			t.Fatalf("CREATE TABLE doc_star_src: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE doc_star_nodata AS SELECT * FROM doc_star_src WITH NO DATA`); err != nil {
			t.Fatalf("CTAS SELECT * FROM schemaless doc WITH NO DATA: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE doc_star_data AS SELECT * FROM doc_star_src`); err != nil {
			t.Fatalf("CTAS SELECT * FROM schemaless doc: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE row_star_src (id BIGINT, label TEXT)`); err != nil {
			t.Fatalf("CREATE TABLE row_star_src: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE row_star_nodata AS SELECT * FROM row_star_src WITH NO DATA`); err != nil {
			t.Fatalf("CTAS SELECT * FROM row table WITH NO DATA: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO row_star_nodata VALUES ('k1', '{"id":1,"label":"a"}')`); err != nil {
			t.Fatalf("positional INSERT matching (_id, col2) star projection: %v", err)
		}
	})

	t.Run("explicit_document_engine_filters_implicit_id", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE exp_doc_src ENGINE = document`); err != nil {
			t.Fatalf("CREATE TABLE exp_doc_src: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO exp_doc_src (_id, n) VALUES ('k1', 10), ('k2', 20)`); err != nil {
			t.Fatalf("INSERT exp_doc_src: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE exp_doc_dst ENGINE = document AS SELECT _id, n FROM exp_doc_src`); err != nil {
			t.Fatalf("CTAS ENGINE = document with _id: %v", err)
		}
		var n int64
		if err := db.QueryRow(`SELECT n FROM exp_doc_dst WHERE _id = 'k2'`).Scan(&n); err != nil {
			t.Fatalf("SELECT exp_doc_dst: %v", err)
		}
		if n != 20 {
			t.Fatalf("exp_doc_dst n = %d, want 20", n)
		}
	})

	t.Run("division_inferred_as_double", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE div_src (id BIGINT)`); err != nil {
			t.Fatalf("CREATE TABLE div_src: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO div_src (id) VALUES (1)`); err != nil {
			t.Fatalf("INSERT div_src: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE div_dst AS SELECT id / 2 AS half FROM div_src WITH NO DATA`); err != nil {
			t.Fatalf("CTAS division WITH NO DATA: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO div_dst SELECT id / 2 FROM div_src`); err != nil {
			t.Fatalf("INSERT division float result into div_dst: %v", err)
		}
		var half float64
		if err := db.QueryRow(`SELECT half FROM div_dst`).Scan(&half); err != nil {
			t.Fatalf("SELECT div_dst: %v", err)
		}
		if half != 0.5 {
			t.Fatalf("half = %v, want 0.5", half)
		}
	})

	t.Run("round_trunc_preserve_integer_type_in_ctas_with_no_data", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE rt_dst AS SELECT ROUND(9007199254740993) AS r, TRUNC(9007199254740993) AS tr WITH NO DATA`); err != nil {
			t.Fatalf("CTAS ROUND/TRUNC WITH NO DATA: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO rt_dst SELECT ROUND(9007199254740993), TRUNC(9007199254740993)`); err != nil {
			t.Fatalf("INSERT ROUND/TRUNC into rt_dst: %v", err)
		}
		var r, tr int64
		if err := db.QueryRow(`SELECT r, tr FROM rt_dst`).Scan(&r, &tr); err != nil {
			t.Fatalf("SELECT rt_dst: %v", err)
		}
		if r != 9007199254740993 || tr != 9007199254740993 {
			t.Fatalf("got (%d, %d), want (9007199254740993, 9007199254740993)", r, tr)
		}
	})

	t.Run("array_subscript_infers_element_type_in_ctas_with_no_data", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE sub_src (id BIGINT)`); err != nil {
			t.Fatalf("CREATE TABLE sub_src: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO sub_src (id) VALUES (1)`); err != nil {
			t.Fatalf("INSERT sub_src: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE sub_dst AS SELECT (ARRAY[id, 2])[1] AS a, ('{10,20}'::int[])[2] AS b, ARRAY[ARRAY[1, 2], ARRAY[3, 4]][2][1] AS c FROM sub_src WITH NO DATA`); err != nil {
			t.Fatalf("CTAS subscript WITH NO DATA: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO sub_dst SELECT (ARRAY[id, 2])[1], ('{10,20}'::int[])[2], ARRAY[ARRAY[1, 2], ARRAY[3, 4]][2][1] FROM sub_src`); err != nil {
			t.Fatalf("INSERT subscript results into sub_dst: %v", err)
		}
		var a, b, c int64
		if err := db.QueryRow(`SELECT a, b, c FROM sub_dst`).Scan(&a, &b, &c); err != nil {
			t.Fatalf("SELECT sub_dst: %v", err)
		}
		if a != 1 || b != 20 || c != 3 {
			t.Fatalf("got (%d, %d, %d), want (1, 20, 3)", a, b, c)
		}
	})

	t.Run("case_mixed_branches_preserve_precision_in_ctas_with_no_data", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE case_src (id BIGINT)`); err != nil {
			t.Fatalf("CREATE TABLE case_src: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO case_src (id) VALUES (1), (2)`); err != nil {
			t.Fatalf("INSERT case_src: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE case_dst AS SELECT id, CASE WHEN id = 1 THEN 1.5 ELSE 9007199254740993 END AS n FROM case_src WITH NO DATA`); err != nil {
			t.Fatalf("CTAS mixed CASE WITH NO DATA: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO case_dst SELECT id, CASE WHEN id = 1 THEN 1.5 ELSE 9007199254740993 END FROM case_src`); err != nil {
			t.Fatalf("INSERT mixed CASE into case_dst: %v", err)
		}
		var f float64
		if err := db.QueryRow(`SELECT n FROM case_dst WHERE id = 1`).Scan(&f); err != nil {
			t.Fatalf("SELECT case_dst id=1: %v", err)
		}
		if f != 1.5 {
			t.Fatalf("id=1 n = %v, want 1.5", f)
		}
		var bigInt int64
		if err := db.QueryRow(`SELECT n FROM case_dst WHERE id = 2`).Scan(&bigInt); err != nil {
			t.Fatalf("SELECT case_dst id=2: %v", err)
		}
		if bigInt != 9007199254740993 {
			t.Fatalf("id=2 n = %d, want 9007199254740993", bigInt)
		}
	})

	t.Run("window_projection_infers_type_in_ctas_with_no_data", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE win_src (id BIGINT, val DOUBLE)`); err != nil {
			t.Fatalf("CREATE TABLE win_src: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO win_src (id, val) VALUES (1, 10.5), (2, 20.5)`); err != nil {
			t.Fatalf("INSERT win_src: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE win_dst AS SELECT ROW_NUMBER() OVER (ORDER BY id) AS rn, AVG(val) OVER () AS avg_v, LAG(id, 1, 0) OVER (ORDER BY id) AS prev_id FROM win_src WITH NO DATA`); err != nil {
			t.Fatalf("CTAS window WITH NO DATA: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO win_dst SELECT ROW_NUMBER() OVER (ORDER BY id), AVG(val) OVER (), LAG(id, 1, 0) OVER (ORDER BY id) FROM win_src`); err != nil {
			t.Fatalf("INSERT window results into win_dst: %v", err)
		}
		var rn, prevID int64
		var avgV float64
		if err := db.QueryRow(`SELECT rn, avg_v, prev_id FROM win_dst ORDER BY rn LIMIT 1`).Scan(&rn, &avgV, &prevID); err != nil {
			t.Fatalf("SELECT win_dst: %v", err)
		}
		if rn != 1 || avgV != 15.5 || prevID != 0 {
			t.Fatalf("got (%d, %v, %d), want (1, 15.5, 0)", rn, avgV, prevID)
		}
	})

	t.Run("preserve_object_values_in_ctas", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE obj_docs ENGINE = document`); err != nil {
			t.Fatalf("CREATE TABLE obj_docs: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO obj_docs (_id, _doc) VALUES ('d1', '{"payload":{"x":1},"nested":[{"x":2}]}')`); err != nil {
			t.Fatalf("INSERT obj_docs: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE obj_cp AS SELECT payload, nested FROM obj_docs`); err != nil {
			t.Fatalf("CTAS obj_cp: %v", err)
		}
		var payload, nested string
		if err := db.QueryRow(`SELECT payload, nested FROM obj_cp`).Scan(&payload, &nested); err != nil {
			t.Fatalf("SELECT obj_cp: %v", err)
		}
		if payload != `{"x":1}` || nested != `[{"x":2}]` {
			t.Fatalf("got payload=%q nested=%q, want {\"x\":1} and [{\"x\":2}]", payload, nested)
		}
	})

	t.Run("preserve_bytea_in_mixed_type_document_fallback", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE bin_mix_src (id BIGINT)`); err != nil {
			t.Fatalf("CREATE TABLE bin_mix_src: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO bin_mix_src (id) VALUES (1), (2)`); err != nil {
			t.Fatalf("INSERT bin_mix_src: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE bin_mix_dst AS SELECT id, '\xdeadbeef'::bytea AS raw, CASE WHEN id = 1 THEN 1 ELSE 'x' END AS v FROM bin_mix_src`); err != nil {
			t.Fatalf("CTAS bin_mix_dst: %v", err)
		}
		var raw []byte
		var v1 int64
		if err := db.QueryRow(`SELECT raw, v FROM bin_mix_dst WHERE id = 1`).Scan(&raw, &v1); err != nil {
			t.Fatalf("SELECT bin_mix_dst id=1: %v", err)
		}
		if !bytes.Equal(raw, []byte{0xde, 0xad, 0xbe, 0xef}) || v1 != 1 {
			t.Fatalf("id=1 got raw=%x v=%d, want deadbeef and 1", raw, v1)
		}
		var raw2 []byte
		var v2 string
		if err := db.QueryRow(`SELECT raw, v FROM bin_mix_dst WHERE id = 2`).Scan(&raw2, &v2); err != nil {
			t.Fatalf("SELECT bin_mix_dst id=2: %v", err)
		}
		if !bytes.Equal(raw2, []byte{0xde, 0xad, 0xbe, 0xef}) || v2 != "x" {
			t.Fatalf("id=2 got raw=%x v=%q, want deadbeef and x", raw2, v2)
		}
	})

	t.Run("preserve_bytea_elements_in_array_ctas", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE bin_arr_dst AS SELECT ARRAY['\xdeadbeef'::bytea, '\x0102'::bytea] AS raw`); err != nil {
			t.Fatalf("CTAS bin_arr_dst: %v", err)
		}
		var b1, b2 []byte
		if err := db.QueryRow(`SELECT raw[1], raw[2] FROM bin_arr_dst`).Scan(&b1, &b2); err != nil {
			t.Fatalf("SELECT bin_arr_dst: %v", err)
		}
		if !bytes.Equal(b1, []byte{0xde, 0xad, 0xbe, 0xef}) || !bytes.Equal(b2, []byte{0x01, 0x02}) {
			t.Fatalf("got b1=%x b2=%x, want deadbeef and 0102", b1, b2)
		}
	})

	t.Run("preserve_bson_objectid_and_datetime_in_ctas_objects", func(t *testing.T) {
		rawDB, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
		if err != nil {
			t.Fatalf("treedb.Open: %v", err)
		}
		mgr := collections.NewCollectionManager(rawDB)
		bDB := tdbsql.OpenDB(mgr)
		defer func() {
			_ = bDB.Close()
			_ = mgr.Close()
			_ = rawDB.Close()
		}()

		if _, err := bDB.Exec(`CREATE TABLE bson_docs ENGINE = document WITH (document_format = 'bson')`); err != nil {
			t.Fatalf("CREATE TABLE bson_docs: %v", err)
		}
		oid := bson.NewObjectID()
		ts := time.Date(2025, 1, 2, 3, 4, 5, 0, time.UTC)
		rawDoc, err := bson.Marshal(bson.M{
			"payload": bson.M{
				"oid": oid,
				"ts":  ts,
			},
		})
		if err != nil {
			t.Fatalf("bson.Marshal: %v", err)
		}
		if _, err := bDB.Exec(`INSERT INTO bson_docs (_id, _doc) VALUES ('d1', $1)`, rawDoc); err != nil {
			t.Fatalf("INSERT bson_docs: %v", err)
		}
		if _, err := bDB.Exec(`CREATE TABLE bson_cp AS SELECT _id, payload FROM bson_docs`); err != nil {
			t.Fatalf("CTAS bson_cp: %v", err)
		}
		var oidIsNull, tsIsNull bool
		if err := bDB.QueryRow(`SELECT payload.oid IS NULL, payload.ts IS NULL FROM bson_cp`).Scan(&oidIsNull, &tsIsNull); err != nil {
			t.Fatalf("SELECT bson_cp null check: %v", err)
		}
		if oidIsNull || tsIsNull {
			t.Fatalf("expected non-null oid and ts in bson_cp, got oidIsNull=%v tsIsNull=%v", oidIsNull, tsIsNull)
		}
		col, err := mgr.OpenCollection("bson_cp")
		if err != nil {
			t.Fatalf("OpenCollection bson_cp: %v", err)
		}
		storedBSON, err := col.Get([]byte("d1"))
		if err != nil {
			t.Fatalf("col.Get bson_cp: %v", err)
		}
		var parsed struct {
			Payload struct {
				OID bson.ObjectID `bson:"oid"`
				TS  time.Time     `bson:"ts"`
			} `bson:"payload"`
		}
		if err := bson.Unmarshal(storedBSON, &parsed); err != nil {
			t.Fatalf("bson.Unmarshal bson_cp: %v", err)
		}
		if parsed.Payload.OID != oid || !parsed.Payload.TS.UTC().Equal(ts) {
			t.Fatalf("got oid=%v ts=%v, want oid=%v ts=%v", parsed.Payload.OID, parsed.Payload.TS, oid, ts)
		}
	})

	t.Run("ceil_floor_sign_mod_div_preserve_runtime_types_in_ctas_with_no_data", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE math_dst AS SELECT CEIL(9007199254740993) AS c1, CEILING(9007199254740993) AS c2, FLOOR(9007199254740993) AS f1, SIGN(1.5) AS sf, MOD(10, 3) AS m, DIV(10, 3) AS d WITH NO DATA`); err != nil {
			t.Fatalf("CTAS math_dst WITH NO DATA: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO math_dst SELECT CEIL(9007199254740993), CEILING(9007199254740993), FLOOR(9007199254740993), SIGN(1.5), MOD(10, 3), DIV(10, 3)`); err != nil {
			t.Fatalf("INSERT math_dst: %v", err)
		}
		var c1, c2, f1, m, d int64
		var sf float64
		if err := db.QueryRow(`SELECT c1, c2, f1, sf, m, d FROM math_dst`).Scan(&c1, &c2, &f1, &sf, &m, &d); err != nil {
			t.Fatalf("SELECT math_dst: %v", err)
		}
		if c1 != 9007199254740993 || c2 != 9007199254740993 || f1 != 9007199254740993 || sf != 1.0 || m != 1 || d != 3 {
			t.Fatalf("got (%d, %d, %d, %v, %d, %d), want (9007199254740993, 9007199254740993, 9007199254740993, 1, 1, 3)", c1, c2, f1, sf, m, d)
		}
	})

	t.Run("explicit_document_engine_preserves_bytea", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE doc_bytea_dst ENGINE = document AS SELECT '\xdeadbeef'::bytea AS raw`); err != nil {
			t.Fatalf("CTAS explicit ENGINE = document with BYTEA: %v", err)
		}
		var raw []byte
		if err := db.QueryRow(`SELECT raw FROM doc_bytea_dst`).Scan(&raw); err != nil {
			t.Fatalf("SELECT doc_bytea_dst: %v", err)
		}
		if !bytes.Equal(raw, []byte{0xde, 0xad, 0xbe, 0xef}) {
			t.Fatalf("raw = %x, want deadbeef", raw)
		}
	})

	t.Run("negated_ubigint_ctas_with_no_data", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE ubig_src (n UBIGINT)`); err != nil {
			t.Fatalf("CREATE TABLE ubig_src: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO ubig_src (n) VALUES (1)`); err != nil {
			t.Fatalf("INSERT ubig_src: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE ubig_neg_dst AS SELECT -n AS n FROM ubig_src WITH NO DATA`); err != nil {
			t.Fatalf("CTAS -n WITH NO DATA: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO ubig_neg_dst SELECT -n FROM ubig_src`); err != nil {
			t.Fatalf("INSERT -n into ubig_neg_dst: %v", err)
		}
		var n int64
		if err := db.QueryRow(`SELECT n FROM ubig_neg_dst`).Scan(&n); err != nil {
			t.Fatalf("SELECT ubig_neg_dst: %v", err)
		}
		if n != -1 {
			t.Fatalf("n = %d, want -1", n)
		}
	})

	t.Run("preserve_empty_bytea_in_bson_array_ctas", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE empty_bin_arr_dst AS SELECT ARRAY['\x'::bytea] AS raw`); err != nil {
			t.Fatalf("CTAS empty_bin_arr_dst: %v", err)
		}
		var isNull bool
		if err := db.QueryRow(`SELECT raw[1] IS NULL FROM empty_bin_arr_dst`).Scan(&isNull); err != nil {
			t.Fatalf("SELECT empty_bin_arr_dst IS NULL: %v", err)
		}
		if isNull {
			t.Fatalf("expected non-null empty bytea element in empty_bin_arr_dst")
		}
		var b []byte
		if err := db.QueryRow(`SELECT raw[1] FROM empty_bin_arr_dst`).Scan(&b); err != nil {
			t.Fatalf("SELECT empty_bin_arr_dst raw[1]: %v", err)
		}
		if len(b) != 0 {
			t.Fatalf("raw[1] = %x, want empty bytes", b)
		}
	})

	t.Run("preserve_bson_binary_subtype_in_ctas", func(t *testing.T) {
		rawDB, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
		if err != nil {
			t.Fatalf("treedb.Open: %v", err)
		}
		mgr := collections.NewCollectionManager(rawDB)
		bDB := tdbsql.OpenDB(mgr)
		defer func() {
			_ = bDB.Close()
			_ = mgr.Close()
			_ = rawDB.Close()
		}()

		if _, err := bDB.Exec(`CREATE TABLE bson_sub_docs ENGINE = document WITH (document_format = 'bson')`); err != nil {
			t.Fatalf("CREATE TABLE bson_sub_docs: %v", err)
		}
		rawDoc, err := bson.Marshal(bson.M{
			"payload": bson.M{
				"bin": bson.Binary{Subtype: 128, Data: []byte{0xca, 0xfe}},
			},
		})
		if err != nil {
			t.Fatalf("bson.Marshal: %v", err)
		}
		if _, err := bDB.Exec(`INSERT INTO bson_sub_docs (_id, _doc) VALUES ('d1', $1)`, rawDoc); err != nil {
			t.Fatalf("INSERT bson_sub_docs: %v", err)
		}
		if _, err := bDB.Exec(`CREATE TABLE bson_sub_cp AS SELECT _id, payload FROM bson_sub_docs`); err != nil {
			t.Fatalf("CTAS bson_sub_cp: %v", err)
		}
		col, err := mgr.OpenCollection("bson_sub_cp")
		if err != nil {
			t.Fatalf("OpenCollection bson_sub_cp: %v", err)
		}
		copiedDoc, err := col.Get([]byte("d1"))
		if err != nil {
			t.Fatalf("col.Get bson_sub_cp: %v", err)
		}
		var parsed struct {
			Payload struct {
				Bin bson.Binary `bson:"bin"`
			} `bson:"payload"`
		}
		if err := bson.Unmarshal(copiedDoc, &parsed); err != nil {
			t.Fatalf("bson.Unmarshal copiedDoc: %v", err)
		}
		if parsed.Payload.Bin.Subtype != 128 || !bytes.Equal(parsed.Payload.Bin.Data, []byte{0xca, 0xfe}) {
			t.Fatalf("got subtype=%d data=%x, want subtype=128 data=cafe", parsed.Payload.Bin.Subtype, parsed.Payload.Bin.Data)
		}

		// Verify BSON->JSON INSERT ... SELECT sanitizes nonzero-subtype bson.Binary
		// to base64 without dropping sibling map fields across randomized map order.
		if _, err := bDB.Exec(`CREATE TABLE bson_five_src ENGINE = document WITH (document_format = 'bson')`); err != nil {
			t.Fatalf("CREATE TABLE bson_five_src: %v", err)
		}
		fiveDoc, err := bson.Marshal(bson.M{
			"a":   int64(1),
			"b":   "two",
			"c":   true,
			"d":   int64(4),
			"bin": bson.Binary{Subtype: 128, Data: []byte{0xca, 0xfe}},
		})
		if err != nil {
			t.Fatalf("bson.Marshal fiveDoc: %v", err)
		}
		if _, err := bDB.Exec(`INSERT INTO bson_five_src (_id, _doc) VALUES ('f1', $1)`, fiveDoc); err != nil {
			t.Fatalf("INSERT bson_five_src: %v", err)
		}
		if _, err := bDB.Exec(`CREATE TABLE json_five_dst ENGINE = document WITH (document_format = 'json')`); err != nil {
			t.Fatalf("CREATE TABLE json_five_dst: %v", err)
		}
		jsonCol, err := mgr.OpenCollection("json_five_dst")
		if err != nil {
			t.Fatalf("OpenCollection json_five_dst: %v", err)
		}
		for i := 0; i < 10; i++ {
			id := fmt.Sprintf("j%d", i)
			if _, err := bDB.Exec(`INSERT INTO json_five_dst (_id, a, b, c, d, bin) SELECT $1, a, b, c, d, bin FROM bson_five_src`, id); err != nil {
				t.Fatalf("INSERT json_five_dst iter %d: %v", i, err)
			}
			rawJSON, err := jsonCol.Get([]byte(id))
			if err != nil {
				t.Fatalf("jsonCol.Get %s: %v", id, err)
			}
			var m map[string]any
			if err := json.Unmarshal(rawJSON, &m); err != nil {
				t.Fatalf("json.Unmarshal %s: %v", id, err)
			}
			if m["a"] != float64(1) || m["b"] != "two" || m["c"] != true || m["d"] != float64(4) || m["bin"] != "yv4=" {
				t.Fatalf("iter %d: got JSON %s, want all 5 fields with bin=\"yv4=\"", i, string(rawJSON))
			}
		}
	})

	t.Run("unsigned_subtraction_ctas_with_no_data", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE ubig_sub_src (u UBIGINT, v UBIGINT)`); err != nil {
			t.Fatalf("CREATE TABLE ubig_sub_src: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO ubig_sub_src (u, v) VALUES (1, 2)`); err != nil {
			t.Fatalf("INSERT ubig_sub_src: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE ubig_sub_dst AS SELECT u - v AS n FROM ubig_sub_src WITH NO DATA`); err != nil {
			t.Fatalf("CTAS u - v WITH NO DATA: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO ubig_sub_dst SELECT u - v FROM ubig_sub_src`); err != nil {
			t.Fatalf("INSERT u - v into ubig_sub_dst: %v", err)
		}
		var n int64
		if err := db.QueryRow(`SELECT n FROM ubig_sub_dst`).Scan(&n); err != nil {
			t.Fatalf("SELECT ubig_sub_dst: %v", err)
		}
		if n != -1 {
			t.Fatalf("n = %d, want -1", n)
		}
	})

	t.Run("cyclic_view_through_scalar_subquery_rejected_in_ctas_with_no_data", func(t *testing.T) {
		if _, err := db.Exec(`CREATE VIEW cyc_v AS SELECT (SELECT n FROM cyc_v) AS n`); err != nil {
			t.Fatalf("CREATE VIEW cyc_v: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE cyc_cp AS SELECT n FROM cyc_v WITH NO DATA`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("expected ErrUnsupportedSQL for cyclic view through scalar subquery, got %v", err)
		}
	})

	t.Run("abs_min_int64_ctas_with_no_data", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE abs_src (n BIGINT)`); err != nil {
			t.Fatalf("CREATE TABLE abs_src: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO abs_src (n) VALUES (-9223372036854775808), (-5)`); err != nil {
			t.Fatalf("INSERT abs_src: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE abs_cp AS SELECT ABS(n) AS a FROM abs_src WITH NO DATA`); err != nil {
			t.Fatalf("CTAS ABS(n) WITH NO DATA: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO abs_cp SELECT ABS(n) FROM abs_src`); err != nil {
			t.Fatalf("INSERT ABS(n) into abs_cp: %v", err)
		}
		var got string
		if err := db.QueryRow(`SELECT a FROM abs_cp ORDER BY a DESC LIMIT 1`).Scan(&got); err != nil {
			t.Fatalf("SELECT abs_cp: %v", err)
		}
		if got != "9223372036854775808" {
			t.Fatalf("got %q, want 9223372036854775808", got)
		}
	})

	t.Run("negated_min_int64_ctas_with_no_data", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE neg_big_src (n BIGINT)`); err != nil {
			t.Fatalf("CREATE TABLE neg_big_src: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO neg_big_src (n) VALUES (-9223372036854775808), (5)`); err != nil {
			t.Fatalf("INSERT neg_big_src: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE neg_big_cp AS SELECT -n AS n FROM neg_big_src WITH NO DATA`); err != nil {
			t.Fatalf("CTAS -n WITH NO DATA: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO neg_big_cp SELECT -n FROM neg_big_src`); err != nil {
			t.Fatalf("INSERT -n into neg_big_cp: %v", err)
		}
		var maxStr string
		if err := db.QueryRow(`SELECT n FROM neg_big_cp ORDER BY n DESC LIMIT 1`).Scan(&maxStr); err != nil {
			t.Fatalf("SELECT neg_big_cp max: %v", err)
		}
		if maxStr != "9223372036854775808" {
			t.Fatalf("got %q, want 9223372036854775808", maxStr)
		}
	})

	t.Run("with_no_data_validates_select_without_evaluating_rows", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE val_src (n BIGINT)`); err != nil {
			t.Fatalf("CREATE TABLE val_src: %v", err)
		}
		for _, q := range []string{
			`CREATE TABLE bogus_sel AS SELECT UNDEFINED_FUNC(n) AS n FROM val_src WITH NO DATA`,
			`CREATE TABLE bogus_where AS SELECT n FROM val_src WHERE UNDEFINED_FUNC(n) > 0 WITH NO DATA`,
			`CREATE TABLE bogus_order AS SELECT n FROM val_src ORDER BY UNDEFINED_FUNC(n) WITH NO DATA`,
			`CREATE TABLE bogus_fromless AS SELECT UNDEFINED_FUNC(1) AS n WITH NO DATA`,
		} {
			if _, err := db.Exec(q); err == nil {
				t.Fatalf("expected error for invalid WITH NO DATA query: %s", q)
			}
		}
	})

	t.Run("sum_bigint_overflow_ctas_with_no_data", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE sum_ovf_src (n BIGINT)`); err != nil {
			t.Fatalf("CREATE TABLE sum_ovf_src: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO sum_ovf_src (n) VALUES (9223372036854775807), (1)`); err != nil {
			t.Fatalf("INSERT sum_ovf_src: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE sum_ovf_cp AS SELECT SUM(n) AS n FROM sum_ovf_src WITH NO DATA`); err != nil {
			t.Fatalf("CTAS SUM(n) WITH NO DATA: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO sum_ovf_cp SELECT SUM(n) FROM sum_ovf_src`); err != nil {
			t.Fatalf("INSERT SUM(n) into sum_ovf_cp: %v", err)
		}
		var got string
		if err := db.QueryRow(`SELECT n FROM sum_ovf_cp`).Scan(&got); err != nil {
			t.Fatalf("SELECT sum_ovf_cp: %v", err)
		}
		if got != "9223372036854775808" {
			t.Fatalf("SUM(n) = %q, want 9223372036854775808", got)
		}

		if _, err := db.Exec(`CREATE TABLE wsum_ovf_cp AS SELECT SUM(n) OVER () AS n FROM sum_ovf_src WITH NO DATA`); err != nil {
			t.Fatalf("CTAS window SUM(n) WITH NO DATA: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO wsum_ovf_cp SELECT SUM(n) OVER () FROM sum_ovf_src`); err != nil {
			t.Fatalf("INSERT window SUM(n) into wsum_ovf_cp: %v", err)
		}
		var wgot string
		if err := db.QueryRow(`SELECT n FROM wsum_ovf_cp LIMIT 1`).Scan(&wgot); err != nil {
			t.Fatalf("SELECT wsum_ovf_cp: %v", err)
		}
		if wgot != "9223372036854775808" {
			t.Fatalf("window SUM(n) = %q, want 9223372036854775808", wgot)
		}
	})

	t.Run("greatest_least_ctas_with_no_data", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE gl_int_cp AS SELECT GREATEST(1, 2) AS g, LEAST(1, 2) AS l WITH NO DATA`); err != nil {
			t.Fatalf("CTAS GREATEST/LEAST int WITH NO DATA: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO gl_int_cp SELECT GREATEST(1, 2), LEAST(1, 2)`); err != nil {
			t.Fatalf("INSERT GREATEST/LEAST int: %v", err)
		}
		var g, l int64
		if err := db.QueryRow(`SELECT g, l FROM gl_int_cp`).Scan(&g, &l); err != nil {
			t.Fatalf("SELECT gl_int_cp: %v", err)
		}
		if g != 2 || l != 1 {
			t.Fatalf("got (%d, %d), want (2, 1)", g, l)
		}

		if _, err := db.Exec(`CREATE TABLE gl_mix_cp AS SELECT GREATEST(1, 2.5) AS g, LEAST(1, 2.5) AS l WITH NO DATA`); err != nil {
			t.Fatalf("CTAS GREATEST/LEAST mixed WITH NO DATA: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO gl_mix_cp SELECT GREATEST(1, 2.5), LEAST(1, 2.5)`); err != nil {
			t.Fatalf("INSERT GREATEST/LEAST mixed: %v", err)
		}
		var gm float64
		var lm int64
		if err := db.QueryRow(`SELECT g, l FROM gl_mix_cp`).Scan(&gm, &lm); err != nil {
			t.Fatalf("SELECT gl_mix_cp: %v", err)
		}
		if gm != 2.5 || lm != 1 {
			t.Fatalf("got (%v, %d), want (2.5, 1)", gm, lm)
		}
	})

	t.Run("ubigint_add_mul_overflow_ctas_with_no_data", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE uovf_src (u UBIGINT, v UBIGINT)`); err != nil {
			t.Fatalf("CREATE TABLE uovf_src: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO uovf_src (u, v) VALUES (18446744073709551615, 2), (9007199254740993, 2)`); err != nil {
			t.Fatalf("INSERT uovf_src: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE uovf_add_cp AS SELECT u + v AS n FROM uovf_src WITH NO DATA`); err != nil {
			t.Fatalf("CTAS u + v WITH NO DATA: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO uovf_add_cp SELECT u + v FROM uovf_src`); err != nil {
			t.Fatalf("INSERT u + v into uovf_add_cp: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE uovf_mul_cp AS SELECT u * v AS n FROM uovf_src WITH NO DATA`); err != nil {
			t.Fatalf("CTAS u * v WITH NO DATA: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO uovf_mul_cp SELECT u * v FROM uovf_src`); err != nil {
			t.Fatalf("INSERT u * v into uovf_mul_cp: %v", err)
		}
		var addExact string
		if err := db.QueryRow(`SELECT n FROM uovf_add_cp ORDER BY n ASC LIMIT 1`).Scan(&addExact); err != nil {
			t.Fatalf("SELECT exact add: %v", err)
		}
		if addExact != "9007199254740995" {
			t.Fatalf("exact add = %q, want 9007199254740995", addExact)
		}
		var addOverflow float64
		if err := db.QueryRow(`SELECT n FROM uovf_add_cp ORDER BY n DESC LIMIT 1`).Scan(&addOverflow); err != nil {
			t.Fatalf("SELECT overflow add: %v", err)
		}
		if addOverflow < 1.8e19 {
			t.Fatalf("overflow add = %v, want ~1.8446744e19", addOverflow)
		}
		var mulExact string
		if err := db.QueryRow(`SELECT n FROM uovf_mul_cp ORDER BY n ASC LIMIT 1`).Scan(&mulExact); err != nil {
			t.Fatalf("SELECT exact mul: %v", err)
		}
		if mulExact != "18014398509481986" {
			t.Fatalf("exact mul = %q, want 18014398509481986", mulExact)
		}
		var mulOverflow float64
		if err := db.QueryRow(`SELECT n FROM uovf_mul_cp ORDER BY n DESC LIMIT 1`).Scan(&mulOverflow); err != nil {
			t.Fatalf("SELECT overflow mul: %v", err)
		}
		if mulOverflow < 3.6e19 {
			t.Fatalf("overflow mul = %v, want ~3.6893488e19", mulOverflow)
		}
	})

	t.Run("mixed_case_arithmetic_ctas_with_no_data", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE mix_arith_src (n BIGINT)`); err != nil {
			t.Fatalf("CREATE TABLE mix_arith_src: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO mix_arith_src (n) VALUES (1), (2)`); err != nil {
			t.Fatalf("INSERT mix_arith_src: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE mix_arith_cp AS SELECT (CASE WHEN n=1 THEN 1.5 ELSE 2 END)+0 AS x FROM mix_arith_src WITH NO DATA`); err != nil {
			t.Fatalf("CTAS mixed CASE + 0 WITH NO DATA: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO mix_arith_cp SELECT (CASE WHEN n=1 THEN 1.5 ELSE 2 END)+0 FROM mix_arith_src`); err != nil {
			t.Fatalf("INSERT mixed CASE + 0: %v", err)
		}
		var cnt int64
		if err := db.QueryRow(`SELECT COUNT(*) FROM mix_arith_cp`).Scan(&cnt); err != nil {
			t.Fatalf("COUNT mix_arith_cp: %v", err)
		}
		if cnt != 2 {
			t.Fatalf("cnt = %d, want 2", cnt)
		}
	})

	t.Run("temporal_cast_before_ctas_with_data_suffix", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE ts_nodata_cp AS SELECT '2026-01-01'::timestamp WITH NO DATA`); err != nil {
			t.Fatalf("CTAS ::timestamp WITH NO DATA: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE ts_data_cp AS SELECT '2026-01-01'::timestamp WITH DATA`); err != nil {
			t.Fatalf("CTAS ::timestamp WITH DATA: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE tstz_nodata_cp AS SELECT '2026-01-01'::timestamp WITH TIME ZONE WITH NO DATA`); err != nil {
			t.Fatalf("CTAS ::timestamp WITH TIME ZONE WITH NO DATA: %v", err)
		}
		var cnt int64
		if err := db.QueryRow(`SELECT COUNT(*) FROM ts_nodata_cp`).Scan(&cnt); err != nil {
			t.Fatalf("COUNT ts_nodata_cp: %v", err)
		}
		if cnt != 0 {
			t.Fatalf("ts_nodata_cp count = %d, want 0", cnt)
		}
		if err := db.QueryRow(`SELECT COUNT(*) FROM ts_data_cp`).Scan(&cnt); err != nil {
			t.Fatalf("COUNT ts_data_cp: %v", err)
		}
		if cnt != 1 {
			t.Fatalf("ts_data_cp count = %d, want 1", cnt)
		}
	})

	t.Run("coderabbit_round16_regressions", func(t *testing.T) {
		// 4823051135: BYTEA array cast to TEXT does not require BSON and works on ENGINE = row.
		if _, err := db.Exec(`CREATE TABLE bytea_arr_text_row ENGINE = row AS SELECT ARRAY['\x01'::bytea]::text AS s`); err != nil {
			t.Fatalf("CTAS ENGINE=row ARRAY[bytea]::text: %v", err)
		}

		// 4823051152: static validation checks zero-arg builtin arity.
		if _, err := db.Exec(`CREATE TABLE bad_arity_cp AS SELECT current_database(1) AS n WITH NO DATA`); err == nil {
			t.Fatalf("expected error for current_database(1) WITH NO DATA")
		}

		// 4823051161: cyclic view wrapped in a cast is rejected.
		if _, err := db.Exec(`CREATE VIEW cyc_cast_v AS SELECT (SELECT n FROM cyc_cast_v)::int AS n`); err != nil {
			t.Fatalf("CREATE VIEW cyc_cast_v: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE cyc_cast_cp AS SELECT n FROM cyc_cast_v WITH NO DATA`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("expected ErrUnsupportedSQL for cast-wrapped cyclic view, got %v", err)
		}

		// 4823051191: missing relation inside scalar subquery is rejected in WITH NO DATA.
		if _, err := db.Exec(`CREATE TABLE missing_subq_cp AS SELECT (SELECT 1 FROM missing_subq_src_xyz) AS n WITH NO DATA`); err == nil {
			t.Fatalf("expected error for missing relation in scalar subquery WITH NO DATA")
		}
	})

	t.Run("round18_codex_regressions", func(t *testing.T) {
		// 4823350855: ROUND with negative precision can widen BIGINT->UBIGINT.
		if _, err := db.Exec(`CREATE TABLE round_neg_cp AS SELECT ROUND(9223372036854775807, -1) AS n WITH NO DATA`); err != nil {
			t.Fatalf("CTAS ROUND negative precision WITH NO DATA: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO round_neg_cp SELECT ROUND(9223372036854775807, -1)`); err != nil {
			t.Fatalf("INSERT ROUND negative precision: %v", err)
		}
		var rounded string
		if err := db.QueryRow(`SELECT n FROM round_neg_cp`).Scan(&rounded); err != nil {
			t.Fatalf("SELECT round_neg_cp: %v", err)
		}
		if rounded != "9223372036854775810" {
			t.Fatalf("ROUND(MaxInt64, -1) = %q, want 9223372036854775810", rounded)
		}

		// 4823350863 & 4826293407: dynamic mixed-element array subscript uses lossless fallback and preserves numeric kinds.
		if _, err := db.Exec(`CREATE TABLE mix_arr_idx (i INT)`); err != nil {
			t.Fatalf("CREATE TABLE mix_arr_idx: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO mix_arr_idx VALUES (1), (2)`); err != nil {
			t.Fatalf("INSERT mix_arr_idx: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE mix_arr_sub_cp AS SELECT (ARRAY[1, 2.5])[i] AS n FROM mix_arr_idx WITH NO DATA`); err != nil {
			t.Fatalf("CTAS mixed array subscript WITH NO DATA: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO mix_arr_sub_cp SELECT (ARRAY[1, 2.5])[i] FROM mix_arr_idx`); err != nil {
			t.Fatalf("INSERT mixed array subscript: %v", err)
		}
		rows, err := db.Query(`SELECT n FROM mix_arr_sub_cp ORDER BY n ASC`)
		if err != nil {
			t.Fatalf("SELECT mix_arr_sub_cp: %v", err)
		}
		defer func() { _ = rows.Close() }()
		var gotVals []any
		for rows.Next() {
			var v any
			if err := rows.Scan(&v); err != nil {
				t.Fatalf("Scan mix_arr_sub_cp: %v", err)
			}
			gotVals = append(gotVals, v)
		}
		if len(gotVals) != 2 {
			t.Fatalf("mix_arr_sub_cp len = %d, want 2", len(gotVals))
		}
		if v0, ok := gotVals[0].(int64); !ok || v0 != 1 {
			t.Fatalf("mix_arr_sub_cp[0] = %T(%v), want int64(1)", gotVals[0], gotVals[0])
		}
		if v1, ok := gotVals[1].(float64); !ok || v1 != 2.5 {
			t.Fatalf("mix_arr_sub_cp[1] = %T(%v), want float64(2.5)", gotVals[1], gotVals[1])
		}

		// 4823350871: subscripting a 2D array cast with single [] suffix preserves 2D shape.
		if _, err := db.Exec(`CREATE TABLE cast_2d_sub_cp AS SELECT (ARRAY[[1, 2], [3, 4]]::int[])[1] AS n WITH NO DATA`); err != nil {
			t.Fatalf("CTAS 2D array::int[] subscript WITH NO DATA: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO cast_2d_sub_cp SELECT (ARRAY[[1, 2], [3, 4]]::int[])[1]`); err != nil {
			t.Fatalf("INSERT 2D array::int[] subscript: %v", err)
		}
		var subRow string
		if err := db.QueryRow(`SELECT n FROM cast_2d_sub_cp`).Scan(&subRow); err != nil {
			t.Fatalf("SELECT cast_2d_sub_cp: %v", err)
		}
		if subRow != "[1,2]" {
			t.Fatalf("cast_2d_sub_cp = %q, want [1,2]", subRow)
		}
	})

	t.Run("round19_codex_regressions", func(t *testing.T) {
		// 4823526428: EXTRACT infers BIGINT in WITH NO DATA CTAS.
		if _, err := db.Exec(`CREATE TABLE extract_yr_cp AS SELECT EXTRACT(YEAR FROM '2026-01-01') AS n WITH NO DATA`); err != nil {
			t.Fatalf("CTAS EXTRACT WITH NO DATA: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO extract_yr_cp SELECT EXTRACT(YEAR FROM '2026-01-01')`); err != nil {
			t.Fatalf("INSERT EXTRACT: %v", err)
		}
		var yr int64
		if err := db.QueryRow(`SELECT n FROM extract_yr_cp`).Scan(&yr); err != nil {
			t.Fatalf("SELECT extract_yr_cp: %v", err)
		}
		if yr != 2026 {
			t.Fatalf("EXTRACT(YEAR) = %d, want 2026", yr)
		}

		// 4823526440: whitespace between opening braces in PG array literal preserves 2D shape.
		if _, err := db.Exec(`CREATE TABLE ws_arr_sub_cp AS SELECT ('{ {1,2}, {3,4} }'::int[])[1] AS n WITH NO DATA`); err != nil {
			t.Fatalf("CTAS whitespace 2D array literal WITH NO DATA: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO ws_arr_sub_cp SELECT ('{ {1,2}, {3,4} }'::int[])[1]`); err != nil {
			t.Fatalf("INSERT whitespace 2D array literal: %v", err)
		}
		var row string
		if err := db.QueryRow(`SELECT n FROM ws_arr_sub_cp`).Scan(&row); err != nil {
			t.Fatalf("SELECT ws_arr_sub_cp: %v", err)
		}
		if row != "[1,2]" {
			t.Fatalf("ws_arr_sub_cp = %q, want [1,2]", row)
		}
	})

	t.Run("round20_codex_and_coderabbit_regressions", func(t *testing.T) {
		// 4823684929: JSONPathExpr -> uses native mixed fallback; ->> uses TEXT.
		if _, err := db.Exec(`CREATE TABLE jpath_src (payload JSON)`); err != nil {
			t.Fatalf("CREATE TABLE jpath_src: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO jpath_src (payload) VALUES ('{"n":123,"s":"hi"}')`); err != nil {
			t.Fatalf("INSERT jpath_src: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE jpath_cp AS SELECT payload->'n' AS n, payload->>'s' AS s FROM jpath_src WITH NO DATA`); err != nil {
			t.Fatalf("CTAS JSONPath WITH NO DATA: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO jpath_cp SELECT payload->'n', payload->>'s' FROM jpath_src`); err != nil {
			t.Fatalf("INSERT JSONPath: %v", err)
		}
		var n int64
		var s string
		if err := db.QueryRow(`SELECT n, s FROM jpath_cp`).Scan(&n, &s); err != nil {
			t.Fatalf("SELECT jpath_cp: %v", err)
		}
		if n != 123 || s != "hi" {
			t.Fatalf("jpath_cp = (%d, %q), want (123, \"hi\")", n, s)
		}

		// 4823727144: nonnegative ROUND precision preserves BIGINT on ENGINE = row.
		if _, err := db.Exec(`CREATE TABLE round_nonneg_row ENGINE = row AS SELECT ROUND(7, 0) AS n WITH NO DATA`); err != nil {
			t.Fatalf("CTAS ENGINE=row ROUND(7, 0) WITH NO DATA: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO round_nonneg_row SELECT ROUND(7, 0)`); err != nil {
			t.Fatalf("INSERT ROUND(7, 0): %v", err)
		}
		var r int64
		if err := db.QueryRow(`SELECT n FROM round_nonneg_row`).Scan(&r); err != nil {
			t.Fatalf("SELECT round_nonneg_row: %v", err)
		}
		if r != 7 {
			t.Fatalf("ROUND(7, 0) = %d, want 7", r)
		}

		// 4823727150: heterogeneous scalar elements cast to int[] infer BIGINT on ENGINE = row.
		if _, err := db.Exec(`CREATE TABLE cast_het_row ENGINE = row AS SELECT (ARRAY[1, '2']::int[])[1] AS n WITH NO DATA`); err != nil {
			t.Fatalf("CTAS ENGINE=row (ARRAY[1,'2']::int[])[1] WITH NO DATA: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO cast_het_row SELECT (ARRAY[1, '2']::int[])[1]`); err != nil {
			t.Fatalf("INSERT (ARRAY[1,'2']::int[])[1]: %v", err)
		}
		var h int64
		if err := db.QueryRow(`SELECT n FROM cast_het_row`).Scan(&h); err != nil {
			t.Fatalf("SELECT cast_het_row: %v", err)
		}
		if h != 1 {
			t.Fatalf("(ARRAY[1,'2']::int[])[1] = %d, want 1", h)
		}
	})

	t.Run("round21_untyped_doc_field_ctas_with_no_data", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE untyped_docs ENGINE = document`); err != nil {
			t.Fatalf("CREATE TABLE untyped_docs: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO untyped_docs (_id, n) VALUES ('d1', 9007199254740993)`); err != nil {
			t.Fatalf("INSERT untyped_docs: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE untyped_cp AS SELECT n FROM untyped_docs WITH NO DATA`); err != nil {
			t.Fatalf("CTAS untyped n WITH NO DATA: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO untyped_cp SELECT n FROM untyped_docs`); err != nil {
			t.Fatalf("INSERT untyped n: %v", err)
		}
		var got string
		if err := db.QueryRow(`SELECT n FROM untyped_cp`).Scan(&got); err != nil {
			t.Fatalf("SELECT untyped_cp: %v", err)
		}
		if got != "9007199254740993" {
			t.Fatalf("untyped_cp n = %q, want 9007199254740993", got)
		}

		if _, err := db.Exec(`CREATE TABLE untyped_coalesce_cp AS SELECT COALESCE(n, 1.5) AS n FROM untyped_docs WITH NO DATA`); err != nil {
			t.Fatalf("CTAS COALESCE(untyped n, 1.5) WITH NO DATA: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO untyped_coalesce_cp SELECT COALESCE(n, 1.5) FROM untyped_docs`); err != nil {
			t.Fatalf("INSERT COALESCE(untyped n, 1.5): %v", err)
		}
		var gotCoalesce string
		if err := db.QueryRow(`SELECT n FROM untyped_coalesce_cp`).Scan(&gotCoalesce); err != nil {
			t.Fatalf("SELECT untyped_coalesce_cp: %v", err)
		}
		if gotCoalesce != "9007199254740993" {
			t.Fatalf("untyped_coalesce_cp n = %q, want 9007199254740993", gotCoalesce)
		}
	})

	t.Run("round22_codex_regressions", func(t *testing.T) {
		// 4823997714: subscripting a JSON array column preserves dynamic element types.
		if _, err := db.Exec(`CREATE TABLE arr_col_src (arr JSON)`); err != nil {
			t.Fatalf("CREATE TABLE arr_col_src: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO arr_col_src (arr) VALUES (ARRAY[1, 2])`); err != nil {
			t.Fatalf("INSERT arr_col_src: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE arr_col_sub_cp AS SELECT arr[1] AS n FROM arr_col_src WITH NO DATA`); err != nil {
			t.Fatalf("CTAS arr[1] WITH NO DATA: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO arr_col_sub_cp SELECT arr[1] FROM arr_col_src`); err != nil {
			t.Fatalf("INSERT arr[1]: %v", err)
		}
		var elem int64
		if err := db.QueryRow(`SELECT n FROM arr_col_sub_cp`).Scan(&elem); err != nil {
			t.Fatalf("SELECT arr_col_sub_cp: %v", err)
		}
		if elem != 1 {
			t.Fatalf("arr_col_sub_cp = %d, want 1", elem)
		}

		// 4823997730: nested JSON path payload.n does not inherit top-level column n's type.
		if _, err := db.Exec(`CREATE TABLE nested_path_src (n DOUBLE, payload JSON)`); err != nil {
			t.Fatalf("CREATE TABLE nested_path_src: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO nested_path_src (n, payload) VALUES (1.5, '{"n":"hello"}')`); err != nil {
			t.Fatalf("INSERT nested_path_src: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE nested_path_cp AS SELECT payload.n AS v FROM nested_path_src WITH NO DATA`); err != nil {
			t.Fatalf("CTAS payload.n WITH NO DATA: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO nested_path_cp SELECT payload.n FROM nested_path_src`); err != nil {
			t.Fatalf("INSERT payload.n: %v", err)
		}
		var v string
		if err := db.QueryRow(`SELECT v FROM nested_path_cp`).Scan(&v); err != nil {
			t.Fatalf("SELECT nested_path_cp: %v", err)
		}
		if v != "hello" {
			t.Fatalf("nested_path_cp v = %q, want \"hello\"", v)
		}
	})

	t.Run("round23_typed_bytea_column_in_ctas_array_with_no_data", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE bytea_col_src (raw BYTEA)`); err != nil {
			t.Fatalf("CREATE TABLE bytea_col_src: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO bytea_col_src (raw) VALUES ('\xdeadbeef'::bytea)`); err != nil {
			t.Fatalf("INSERT bytea_col_src: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE bytea_arr_nodata_cp AS SELECT ARRAY[raw] AS a FROM bytea_col_src WITH NO DATA`); err != nil {
			t.Fatalf("CTAS ARRAY[raw] WITH NO DATA: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO bytea_arr_nodata_cp SELECT ARRAY[raw] FROM bytea_col_src`); err != nil {
			t.Fatalf("INSERT ARRAY[raw]: %v", err)
		}
		var got any
		if err := db.QueryRow(`SELECT a[1] FROM bytea_arr_nodata_cp`).Scan(&got); err != nil {
			t.Fatalf("SELECT a[1] FROM bytea_arr_nodata_cp: %v", err)
		}
		gotBytes, ok := got.([]byte)
		if !ok || !bytes.Equal(gotBytes, []byte{0xde, 0xad, 0xbe, 0xef}) {
			t.Fatalf("a[1] = %T(%v), want []byte(deadbeef)", got, got)
		}
	})

	t.Run("round24_codex_regressions", func(t *testing.T) {
		// 4824309210: MAKE_ARRAY(bytea) selects BSON storage in WITH NO DATA CTAS.
		if _, err := db.Exec(`CREATE TABLE make_arr_bytea_cp AS SELECT MAKE_ARRAY('\xdeadbeef'::bytea) AS a WITH NO DATA`); err != nil {
			t.Fatalf("CTAS MAKE_ARRAY(bytea) WITH NO DATA: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO make_arr_bytea_cp SELECT MAKE_ARRAY('\xdeadbeef'::bytea)`); err != nil {
			t.Fatalf("INSERT MAKE_ARRAY(bytea): %v", err)
		}
		var got any
		if err := db.QueryRow(`SELECT a[1] FROM make_arr_bytea_cp`).Scan(&got); err != nil {
			t.Fatalf("SELECT a[1] FROM make_arr_bytea_cp: %v", err)
		}
		gotBytes, ok := got.([]byte)
		if !ok || !bytes.Equal(gotBytes, []byte{0xde, 0xad, 0xbe, 0xef}) {
			t.Fatalf("MAKE_ARRAY a[1] = %T(%v), want []byte(deadbeef)", got, got)
		}

		// 4824309217: COND inside COALESCE preserves exact 64-bit integer without narrowing to DOUBLE.
		if _, err := db.Exec(`CREATE TABLE cond_coalesce_cp AS SELECT COALESCE(COND(true, 9007199254740993, 0), 1.5) AS n WITH NO DATA`); err != nil {
			t.Fatalf("CTAS COALESCE(COND(...), 1.5) WITH NO DATA: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO cond_coalesce_cp SELECT COALESCE(COND(true, 9007199254740993, 0), 1.5)`); err != nil {
			t.Fatalf("INSERT COALESCE(COND(...), 1.5): %v", err)
		}
		var gotNum string
		if err := db.QueryRow(`SELECT n FROM cond_coalesce_cp`).Scan(&gotNum); err != nil {
			t.Fatalf("SELECT cond_coalesce_cp: %v", err)
		}
		if gotNum != "9007199254740993" {
			t.Fatalf("cond_coalesce_cp n = %q, want 9007199254740993", gotNum)
		}
	})

	t.Run("round25_codex_regressions", func(t *testing.T) {
		// 4824422954: subscripting a 2D BYTEA array cast preserves BSON storage.
		if _, err := db.Exec(`CREATE TABLE bytea_2d_cast_cp AS SELECT (ARRAY[['\xdeadbeef'::bytea]]::bytea[])[1] AS a WITH NO DATA`); err != nil {
			t.Fatalf("CTAS (ARRAY[[bytea]]::bytea[])[1] WITH NO DATA: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO bytea_2d_cast_cp SELECT (ARRAY[['\xdeadbeef'::bytea]]::bytea[])[1]`); err != nil {
			t.Fatalf("INSERT (ARRAY[[bytea]]::bytea[])[1]: %v", err)
		}
		var got any
		if err := db.QueryRow(`SELECT a[1] FROM bytea_2d_cast_cp`).Scan(&got); err != nil {
			t.Fatalf("SELECT a[1] FROM bytea_2d_cast_cp: %v", err)
		}
		gotBytes, ok := got.([]byte)
		if !ok || !bytes.Equal(gotBytes, []byte{0xde, 0xad, 0xbe, 0xef}) {
			t.Fatalf("bytea_2d_cast_cp a[1] = %T(%v), want []byte(deadbeef)", got, got)
		}

		// 4824422937: WITH NO DATA projection from a BSON-backed source preserves BSON binary values.
		if _, err := db.Exec(`CREATE TABLE bson_src_nodata ENGINE = document WITH (document_format = 'bson')`); err != nil {
			t.Fatalf("CREATE TABLE bson_src_nodata: %v", err)
		}
		rawDoc, err := bson.Marshal(bson.M{
			"payload": bson.M{
				"bin": []byte{0xde, 0xad, 0xbe, 0xef},
			},
		})
		if err != nil {
			t.Fatalf("bson.Marshal: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO bson_src_nodata (_id, _doc) VALUES ('b1', $1)`, rawDoc); err != nil {
			t.Fatalf("INSERT bson_src_nodata: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE bson_dst_nodata AS SELECT payload FROM bson_src_nodata WITH NO DATA`); err != nil {
			t.Fatalf("CTAS payload FROM bson_src_nodata WITH NO DATA: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO bson_dst_nodata SELECT payload FROM bson_src_nodata`); err != nil {
			t.Fatalf("INSERT payload into bson_dst_nodata: %v", err)
		}
		var binVal any
		if err := db.QueryRow(`SELECT payload.bin FROM bson_dst_nodata`).Scan(&binVal); err != nil {
			t.Fatalf("SELECT payload.bin FROM bson_dst_nodata: %v", err)
		}
		binBytes, ok := binVal.([]byte)
		if !ok || !bytes.Equal(binBytes, []byte{0xde, 0xad, 0xbe, 0xef}) {
			t.Fatalf("bson_dst_nodata payload.bin = %T(%v), want []byte(deadbeef)", binVal, binVal)
		}
	})

	t.Run("round26_mixed_bytea_branch_ctas_with_no_data", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE mix_bytea_cp AS SELECT COALESCE('\xdeadbeef'::bytea, 'x') AS n WITH NO DATA`); err != nil {
			t.Fatalf("CTAS COALESCE(bytea, text) WITH NO DATA: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO mix_bytea_cp SELECT COALESCE('\xdeadbeef'::bytea, 'x')`); err != nil {
			t.Fatalf("INSERT COALESCE(bytea, text): %v", err)
		}
		var got any
		if err := db.QueryRow(`SELECT n FROM mix_bytea_cp`).Scan(&got); err != nil {
			t.Fatalf("SELECT mix_bytea_cp: %v", err)
		}
		gotBytes, ok := got.([]byte)
		if !ok || !bytes.Equal(gotBytes, []byte{0xde, 0xad, 0xbe, 0xef}) {
			t.Fatalf("mix_bytea_cp n = %T(%v), want []byte(deadbeef)", got, got)
		}
	})

	t.Run("round27_codex_regressions", func(t *testing.T) {
		// 4824729440: bitwise & and power ^ infer numeric types in WITH NO DATA CTAS.
		if _, err := db.Exec(`CREATE TABLE bit_and_cp AS SELECT 1 & 1 AS b, COALESCE(9007199254740993 & 9007199254740993, 1.5) AS c, 2 ^ 3 AS p WITH NO DATA`); err != nil {
			t.Fatalf("CTAS bitwise/pow WITH NO DATA: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO bit_and_cp SELECT 1 & 1, COALESCE(9007199254740993 & 9007199254740993, 1.5), 2 ^ 3`); err != nil {
			t.Fatalf("INSERT bitwise/pow: %v", err)
		}
		var b int64
		var c string
		var p float64
		if err := db.QueryRow(`SELECT b, c, p FROM bit_and_cp`).Scan(&b, &c, &p); err != nil {
			t.Fatalf("SELECT bit_and_cp: %v", err)
		}
		if b != 1 || c != "9007199254740993" || p != 8 {
			t.Fatalf("bit_and_cp = (%d, %q, %v), want (1, \"9007199254740993\", 8)", b, c, p)
		}

		// 4824729448: native JSON-path -> over BSON source preserves BSON binary values.
		if _, err := db.Exec(`CREATE TABLE bson_jpath_src ENGINE = document WITH (document_format = 'bson')`); err != nil {
			t.Fatalf("CREATE TABLE bson_jpath_src: %v", err)
		}
		rawDoc, err := bson.Marshal(bson.M{
			"payload": bson.M{
				"bin": []byte{0xde, 0xad, 0xbe, 0xef},
			},
		})
		if err != nil {
			t.Fatalf("bson.Marshal: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO bson_jpath_src (_id, _doc) VALUES ('j1', $1)`, rawDoc); err != nil {
			t.Fatalf("INSERT bson_jpath_src: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE bson_jpath_cp AS SELECT payload->'bin' AS n FROM bson_jpath_src WITH NO DATA`); err != nil {
			t.Fatalf("CTAS payload->'bin' WITH NO DATA: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO bson_jpath_cp SELECT payload->'bin' FROM bson_jpath_src`); err != nil {
			t.Fatalf("INSERT payload->'bin': %v", err)
		}
		var binVal any
		if err := db.QueryRow(`SELECT n FROM bson_jpath_cp`).Scan(&binVal); err != nil {
			t.Fatalf("SELECT n FROM bson_jpath_cp: %v", err)
		}
		binBytes, ok := binVal.([]byte)
		if !ok || !bytes.Equal(binBytes, []byte{0xde, 0xad, 0xbe, 0xef}) {
			t.Fatalf("bson_jpath_cp n = %T(%v), want []byte(deadbeef)", binVal, binVal)
		}
	})

	t.Run("round28_codex_regressions", func(t *testing.T) {
		// 4824858500: JSON_EXTRACT over BSON source preserves BSON binary values.
		if _, err := db.Exec(`CREATE TABLE bson_jext_src ENGINE = document WITH (document_format = 'bson')`); err != nil {
			t.Fatalf("CREATE TABLE bson_jext_src: %v", err)
		}
		rawDoc, err := bson.Marshal(bson.M{
			"payload": bson.M{
				"bin": []byte{0xde, 0xad, 0xbe, 0xef},
			},
		})
		if err != nil {
			t.Fatalf("bson.Marshal: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO bson_jext_src (_id, _doc) VALUES ('e1', $1)`, rawDoc); err != nil {
			t.Fatalf("INSERT bson_jext_src: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE bson_jext_cp AS SELECT JSON_EXTRACT(payload, 'bin') AS n FROM bson_jext_src WITH NO DATA`); err != nil {
			t.Fatalf("CTAS JSON_EXTRACT(payload, 'bin') WITH NO DATA: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO bson_jext_cp SELECT JSON_EXTRACT(payload, 'bin') FROM bson_jext_src`); err != nil {
			t.Fatalf("INSERT JSON_EXTRACT(payload, 'bin'): %v", err)
		}
		var binVal any
		if err := db.QueryRow(`SELECT n FROM bson_jext_cp`).Scan(&binVal); err != nil {
			t.Fatalf("SELECT n FROM bson_jext_cp: %v", err)
		}
		binBytes, ok := binVal.([]byte)
		if !ok || !bytes.Equal(binBytes, []byte{0xde, 0xad, 0xbe, 0xef}) {
			t.Fatalf("bson_jext_cp n = %T(%v), want []byte(deadbeef)", binVal, binVal)
		}

		// 4824858507: ARRAY[arr]::int[] with dynamic JSON column arr preserves array shape.
		if _, err := db.Exec(`CREATE TABLE dyn_arr_src (arr JSON)`); err != nil {
			t.Fatalf("CREATE TABLE dyn_arr_src: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO dyn_arr_src (arr) VALUES (ARRAY[1, 2])`); err != nil {
			t.Fatalf("INSERT dyn_arr_src: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE dyn_arr_cp AS SELECT (ARRAY[arr]::int[])[1] AS n FROM dyn_arr_src WITH NO DATA`); err != nil {
			t.Fatalf("CTAS (ARRAY[arr]::int[])[1] WITH NO DATA: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO dyn_arr_cp SELECT (ARRAY[arr]::int[])[1] FROM dyn_arr_src`); err != nil {
			t.Fatalf("INSERT (ARRAY[arr]::int[])[1]: %v", err)
		}
		var arrStr string
		if err := db.QueryRow(`SELECT n FROM dyn_arr_cp`).Scan(&arrStr); err != nil {
			t.Fatalf("SELECT n FROM dyn_arr_cp: %v", err)
		}
		if arrStr != "[1,2]" {
			t.Fatalf("dyn_arr_cp n = %q, want [1,2]", arrStr)
		}
	})

	t.Run("round29_array_subscript_func_ctas_with_no_data", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE arr_sub_fn_bytea_cp AS SELECT ARRAY_SUBSCRIPT(ARRAY['\xdeadbeef'::bytea], 1) AS n WITH NO DATA`); err != nil {
			t.Fatalf("CTAS ARRAY_SUBSCRIPT(bytea) WITH NO DATA: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO arr_sub_fn_bytea_cp SELECT ARRAY_SUBSCRIPT(ARRAY['\xdeadbeef'::bytea], 1)`); err != nil {
			t.Fatalf("INSERT ARRAY_SUBSCRIPT(bytea): %v", err)
		}
		var got any
		if err := db.QueryRow(`SELECT n FROM arr_sub_fn_bytea_cp`).Scan(&got); err != nil {
			t.Fatalf("SELECT n FROM arr_sub_fn_bytea_cp: %v", err)
		}
		gotBytes, ok := got.([]byte)
		if !ok || !bytes.Equal(gotBytes, []byte{0xde, 0xad, 0xbe, 0xef}) {
			t.Fatalf("arr_sub_fn_bytea_cp n = %T(%v), want []byte(deadbeef)", got, got)
		}

		// Nested 2D ARRAY_SUBSCRIPT returning a bytea array preserves BSON storage.
		if _, err := db.Exec(`CREATE TABLE arr_sub_fn_2d_cp AS SELECT ARRAY_SUBSCRIPT(ARRAY[ARRAY['\xdeadbeef'::bytea]], 1) AS a WITH NO DATA`); err != nil {
			t.Fatalf("CTAS nested ARRAY_SUBSCRIPT(bytea) WITH NO DATA: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO arr_sub_fn_2d_cp SELECT ARRAY_SUBSCRIPT(ARRAY[ARRAY['\xdeadbeef'::bytea]], 1)`); err != nil {
			t.Fatalf("INSERT nested ARRAY_SUBSCRIPT(bytea): %v", err)
		}
		var got2 any
		if err := db.QueryRow(`SELECT a[1] FROM arr_sub_fn_2d_cp`).Scan(&got2); err != nil {
			t.Fatalf("SELECT a[1] FROM arr_sub_fn_2d_cp: %v", err)
		}
		got2Bytes, ok := got2.([]byte)
		if !ok || !bytes.Equal(got2Bytes, []byte{0xde, 0xad, 0xbe, 0xef}) {
			t.Fatalf("arr_sub_fn_2d_cp a[1] = %T(%v), want []byte(deadbeef)", got2, got2)
		}
	})

	t.Run("round30_codex_regressions", func(t *testing.T) {
		// 4825111997: CTAS rejects all reserved internal collections including sequences.
		if _, err := db.Exec(`CREATE TABLE _treedb_sql_sequences AS SELECT 1 AS n WITH NO DATA`); err == nil {
			t.Fatalf("expected error for CTAS into reserved _treedb_sql_sequences")
		}
		if _, err := db.Exec(`CREATE TABLE _treedb_sql_views AS SELECT 1 AS n WITH NO DATA`); err == nil {
			t.Fatalf("expected error for CTAS into reserved _treedb_sql_views")
		}

		// 4825112014: pure literal SELECT with ARRAY[...] and subscripting works inside an active tx.
		tx, err := db.Begin()
		if err != nil {
			t.Fatalf("Begin: %v", err)
		}
		defer func() { _ = tx.Rollback() }()
		var arrJSON string
		var elem int64
		if err := tx.QueryRow(`SELECT ARRAY[1, 2], (ARRAY[10, 20])[2]`).Scan(&arrJSON, &elem); err != nil {
			t.Fatalf("tx SELECT ARRAY[...] + subscript: %v", err)
		}
		if arrJSON != "[1,2]" || elem != 20 {
			t.Fatalf("got (%q, %d), want (\"[1,2]\", 20)", arrJSON, elem)
		}
	})

	t.Run("round31_unsigned_bitwise_ctas_with_no_data", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE ubit_cp AS SELECT 18446744073709551615 & 18446744073709551615 AS a, ~18446744073709551615 AS b, 18446744073709551615 >> 1 AS c WITH NO DATA`); err != nil {
			t.Fatalf("CTAS unsigned bitwise WITH NO DATA: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO ubit_cp SELECT 18446744073709551615 & 18446744073709551615, ~18446744073709551615, 18446744073709551615 >> 1`); err != nil {
			t.Fatalf("INSERT unsigned bitwise: %v", err)
		}
		var a, b, c string
		if err := db.QueryRow(`SELECT a, b, c FROM ubit_cp`).Scan(&a, &b, &c); err != nil {
			t.Fatalf("SELECT ubit_cp: %v", err)
		}
		if a != "18446744073709551615" || b != "0" || c != "9223372036854775807" {
			t.Fatalf("ubit_cp = (%q, %q, %q), want (18446744073709551615, 0, 9223372036854775807)", a, b, c)
		}
	})

	t.Run("round32_codex_regressions", func(t *testing.T) {
		// 4825401975: CTE nested path payload.bin preserves BSON storage from BSON source.
		if _, err := db.Exec(`CREATE TABLE bson_cte_src ENGINE = document WITH (document_format = 'bson')`); err != nil {
			t.Fatalf("CREATE TABLE bson_cte_src: %v", err)
		}
		rawDoc, err := bson.Marshal(bson.M{
			"payload": bson.M{
				"bin": []byte{0xde, 0xad, 0xbe, 0xef},
			},
		})
		if err != nil {
			t.Fatalf("bson.Marshal: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO bson_cte_src (_id, _doc) VALUES ('c1', $1)`, rawDoc); err != nil {
			t.Fatalf("INSERT bson_cte_src: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE bson_cte_cp AS WITH x AS (SELECT payload FROM bson_cte_src) SELECT payload.bin AS n FROM x WITH NO DATA`); err != nil {
			t.Fatalf("CTAS CTE payload.bin WITH NO DATA: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO bson_cte_cp WITH x AS (SELECT payload FROM bson_cte_src) SELECT payload.bin FROM x`); err != nil {
			t.Fatalf("INSERT CTE payload.bin: %v", err)
		}
		var binVal any
		if err := db.QueryRow(`SELECT n FROM bson_cte_cp`).Scan(&binVal); err != nil {
			t.Fatalf("SELECT n FROM bson_cte_cp: %v", err)
		}
		binBytes, ok := binVal.([]byte)
		if !ok || !bytes.Equal(binBytes, []byte{0xde, 0xad, 0xbe, 0xef}) {
			t.Fatalf("bson_cte_cp n = %T(%v), want []byte(deadbeef)", binVal, binVal)
		}

		// 4825401988: extended SELECT *, ROW_NUMBER() OVER () WITH NO DATA includes implicit _id.
		if _, err := db.Exec(`CREATE TABLE star_win_src (n BIGINT)`); err != nil {
			t.Fatalf("CREATE TABLE star_win_src: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO star_win_src (n) VALUES (42)`); err != nil {
			t.Fatalf("INSERT star_win_src: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE star_win_cp AS SELECT *, ROW_NUMBER() OVER () AS rn FROM star_win_src WITH NO DATA`); err != nil {
			t.Fatalf("CTAS SELECT *, ROW_NUMBER() WITH NO DATA: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO star_win_cp SELECT *, ROW_NUMBER() OVER () AS rn FROM star_win_src`); err != nil {
			t.Fatalf("INSERT SELECT *, ROW_NUMBER(): %v", err)
		}
		var n, rn int64
		if err := db.QueryRow(`SELECT n, rn FROM star_win_cp`).Scan(&n, &rn); err != nil {
			t.Fatalf("SELECT star_win_cp: %v", err)
		}
		if n != 42 || rn != 1 {
			t.Fatalf("star_win_cp = (%d, %d), want (42, 1)", n, rn)
		}
	})

	t.Run("round33_codex_regressions", func(t *testing.T) {
		// 4825516525: UNNEST output column included in CTAS star expansion WITH NO DATA.
		if _, err := db.Exec(`CREATE TABLE unnest_star_src (arr JSON)`); err != nil {
			t.Fatalf("CREATE TABLE unnest_star_src: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO unnest_star_src (arr) VALUES (ARRAY[10]), (ARRAY[20])`); err != nil {
			t.Fatalf("INSERT unnest_star_src: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE unnest_star_cp AS SELECT *, ROW_NUMBER() OVER () AS rn FROM unnest_star_src CROSS JOIN UNNEST(arr) AS elem WITH NO DATA`); err != nil {
			t.Fatalf("CTAS UNNEST star WITH NO DATA: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO unnest_star_cp SELECT *, ROW_NUMBER() OVER () AS rn FROM unnest_star_src CROSS JOIN UNNEST(arr) AS elem`); err != nil {
			t.Fatalf("INSERT UNNEST star: %v", err)
		}
		var cnt int64
		if err := db.QueryRow(`SELECT COUNT(*) FROM unnest_star_cp`).Scan(&cnt); err != nil {
			t.Fatalf("COUNT unnest_star_cp: %v", err)
		}
		if cnt != 2 {
			t.Fatalf("unnest_star_cp count = %d, want 2", cnt)
		}

		// 4825516539: nested EXISTS / IN referencing a missing relation rejected in WITH NO DATA.
		for _, q := range []string{
			`CREATE TABLE miss_exists_cp AS SELECT EXISTS(SELECT 1 FROM no_such_rel_xyz) AS x WITH NO DATA`,
			`CREATE TABLE miss_in_cp AS SELECT 1 IN (SELECT 1 FROM no_such_rel_xyz) AS x WITH NO DATA`,
		} {
			if _, err := db.Exec(q); err == nil {
				t.Fatalf("expected error for missing nested relation in WITH NO DATA: %s", q)
			}
		}
	})

	t.Run("round34_virtual_catalog_ctas_with_no_data", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE cat_relname_cp AS SELECT relname FROM pg_catalog.pg_class WITH NO DATA`); err != nil {
			t.Fatalf("CTAS pg_catalog.pg_class WITH NO DATA: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO cat_relname_cp SELECT relname FROM pg_catalog.pg_class LIMIT 1`); err != nil {
			t.Fatalf("INSERT pg_catalog.pg_class: %v", err)
		}
		var cnt int64
		if err := db.QueryRow(`SELECT COUNT(*) FROM cat_relname_cp`).Scan(&cnt); err != nil {
			t.Fatalf("COUNT cat_relname_cp: %v", err)
		}
		if cnt != 1 {
			t.Fatalf("cat_relname_cp count = %d, want 1", cnt)
		}

		if _, err := db.Exec(`CREATE TABLE info_tables_cp AS SELECT * FROM information_schema.tables WITH NO DATA`); err != nil {
			t.Fatalf("CTAS information_schema.tables WITH NO DATA: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO info_tables_cp SELECT * FROM information_schema.tables LIMIT 1`); err != nil {
			t.Fatalf("INSERT information_schema.tables: %v", err)
		}
		if err := db.QueryRow(`SELECT COUNT(*) FROM info_tables_cp`).Scan(&cnt); err != nil {
			t.Fatalf("COUNT info_tables_cp: %v", err)
		}
		if cnt != 1 {
			t.Fatalf("info_tables_cp count = %d, want 1", cnt)
		}
	})

	t.Run("round35_cte_unnest_nested_bson_ctas_with_no_data", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE bson_unnest_src ENGINE = document WITH (document_format = 'bson')`); err != nil {
			t.Fatalf("CREATE TABLE bson_unnest_src: %v", err)
		}
		rawDoc, err := bson.Marshal(bson.M{
			"payload": bson.M{
				"arr": []any{[]byte{0xde, 0xad, 0xbe, 0xef}},
			},
		})
		if err != nil {
			t.Fatalf("bson.Marshal: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO bson_unnest_src (_id, _doc) VALUES ('u1', $1)`, rawDoc); err != nil {
			t.Fatalf("INSERT bson_unnest_src: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE bson_unnest_cp AS WITH x AS (SELECT payload FROM bson_unnest_src) SELECT elem FROM x CROSS JOIN UNNEST(payload.arr) AS elem WITH NO DATA`); err != nil {
			t.Fatalf("CTAS CTE UNNEST(payload.arr) WITH NO DATA: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO bson_unnest_cp WITH x AS (SELECT payload FROM bson_unnest_src) SELECT elem FROM x CROSS JOIN UNNEST(payload.arr) AS elem`); err != nil {
			t.Fatalf("INSERT CTE UNNEST(payload.arr): %v", err)
		}
		var got any
		if err := db.QueryRow(`SELECT elem FROM bson_unnest_cp`).Scan(&got); err != nil {
			t.Fatalf("SELECT elem FROM bson_unnest_cp: %v", err)
		}
		gotBytes, ok := got.([]byte)
		if !ok || !bytes.Equal(gotBytes, []byte{0xde, 0xad, 0xbe, 0xef}) {
			t.Fatalf("bson_unnest_cp elem = %T(%v), want []byte(deadbeef)", got, got)
		}
	})

	t.Run("round36_schemaless_star_ctas_with_no_data", func(t *testing.T) {
		// Non-empty schemaless document collection: SELECT *, ROW_NUMBER() OVER () expands (_id, a, b, rn).
		if _, err := db.Exec(`CREATE TABLE sl_docs ENGINE = document`); err != nil {
			t.Fatalf("CREATE TABLE sl_docs: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO sl_docs (_id, a, b) VALUES ('d1', 10, 'hi')`); err != nil {
			t.Fatalf("INSERT sl_docs: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE sl_docs_cp AS SELECT *, ROW_NUMBER() OVER () AS rn FROM sl_docs WITH NO DATA`); err != nil {
			t.Fatalf("CTAS schemaless star WITH NO DATA: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO sl_docs_cp SELECT *, ROW_NUMBER() OVER () AS rn FROM sl_docs`); err != nil {
			t.Fatalf("INSERT schemaless star: %v", err)
		}
		var a, rn int64
		var b string
		if err := db.QueryRow(`SELECT a, b, rn FROM sl_docs_cp`).Scan(&a, &b, &rn); err != nil {
			t.Fatalf("SELECT sl_docs_cp: %v", err)
		}
		if a != 10 || b != "hi" || rn != 1 {
			t.Fatalf("sl_docs_cp = (%d, %q, %d), want (10, \"hi\", 1)", a, b, rn)
		}

		// Empty schemaless document collection: SELECT *, ROW_NUMBER() OVER () expands (_id, rn).
		if _, err := db.Exec(`CREATE TABLE sl_empty ENGINE = document`); err != nil {
			t.Fatalf("CREATE TABLE sl_empty: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE sl_empty_cp AS SELECT *, ROW_NUMBER() OVER () AS rn FROM sl_empty WITH NO DATA`); err != nil {
			t.Fatalf("CTAS empty schemaless star WITH NO DATA: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO sl_empty_cp SELECT *, ROW_NUMBER() OVER () AS rn FROM sl_empty`); err != nil {
			t.Fatalf("INSERT empty schemaless star: %v", err)
		}
		var cnt int64
		if err := db.QueryRow(`SELECT COUNT(*) FROM sl_empty_cp`).Scan(&cnt); err != nil {
			t.Fatalf("COUNT sl_empty_cp: %v", err)
		}
		if cnt != 0 {
			t.Fatalf("sl_empty_cp count = %d, want 0", cnt)
		}
	})

	t.Run("round37_codex_and_coderabbit_regressions", func(t *testing.T) {
		// 4826428265: scalar JSON string "123" survives schema-only CTAS + INSERT without turning into int 123.
		if _, err := db.Exec(`CREATE TABLE json_scalar_src (j JSON)`); err != nil {
			t.Fatalf("CREATE TABLE json_scalar_src: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO json_scalar_src (j) VALUES ('"123"')`); err != nil {
			t.Fatalf("INSERT json_scalar_src: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE json_scalar_cp AS SELECT j FROM json_scalar_src WITH NO DATA`); err != nil {
			t.Fatalf("CTAS json_scalar_src WITH NO DATA: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO json_scalar_cp SELECT j FROM json_scalar_src`); err != nil {
			t.Fatalf("INSERT json_scalar_cp: %v", err)
		}
		var jv any
		if err := db.QueryRow(`SELECT j FROM json_scalar_cp`).Scan(&jv); err != nil {
			t.Fatalf("SELECT json_scalar_cp: %v", err)
		}
		if s, ok := jv.(string); !ok || s != "123" {
			t.Fatalf("json_scalar_cp j = %T(%v), want string(\"123\")", jv, jv)
		}

		// 4826428280: COALESCE(DIV(n, d), 1.5) over BSON source preserves exact integer.
		if _, err := db.Exec(`CREATE TABLE bson_div_src ENGINE = document WITH (document_format = 'bson')`); err != nil {
			t.Fatalf("CREATE TABLE bson_div_src: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO bson_div_src (_id, n, d) VALUES ('1', 9007199254740993, 1)`); err != nil {
			t.Fatalf("INSERT bson_div_src: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE bson_div_cp AS SELECT COALESCE(DIV(n, d), 1.5) AS v FROM bson_div_src WITH NO DATA`); err != nil {
			t.Fatalf("CTAS COALESCE(DIV) WITH NO DATA: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO bson_div_cp SELECT COALESCE(DIV(n, d), 1.5) FROM bson_div_src`); err != nil {
			t.Fatalf("INSERT COALESCE(DIV): %v", err)
		}
		var divStr string
		if err := db.QueryRow(`SELECT v FROM bson_div_cp`).Scan(&divStr); err != nil {
			t.Fatalf("SELECT bson_div_cp: %v", err)
		}
		if divStr != "9007199254740993" {
			t.Fatalf("bson_div_cp v = %q, want 9007199254740993", divStr)
		}

		// 4826293420: fallback colN generation avoids colliding with explicit later column col2.
		if _, err := db.Exec(`CREATE TABLE col_collision_cp AS SELECT _doc, 1 AS col2 FROM src WITH NO DATA`); err != nil {
			t.Fatalf("CTAS fallback colN collision avoidance: %v", err)
		}

		// 4826293429: invalid non-integer subscript literal rejected in WITH NO DATA.
		if _, err := db.Exec(`CREATE TABLE bad_sub_idx_cp AS SELECT (ARRAY[1])['bad'] AS x WITH NO DATA`); err == nil {
			t.Fatalf("expected error for non-integer subscript index in WITH NO DATA")
		}

		// 4826293437: constant in-range index on ARRAY[...] infers that element's type on ENGINE = row.
		if _, err := db.Exec(`CREATE TABLE const_idx_row ENGINE = row AS SELECT (ARRAY[42, 'other'])[1] AS n WITH NO DATA`); err != nil {
			t.Fatalf("CTAS ENGINE=row (ARRAY[42,'other'])[1] WITH NO DATA: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO const_idx_row SELECT (ARRAY[42, 'other'])[1]`); err != nil {
			t.Fatalf("INSERT (ARRAY[42,'other'])[1]: %v", err)
		}
		var ci int64
		if err := db.QueryRow(`SELECT n FROM const_idx_row`).Scan(&ci); err != nil {
			t.Fatalf("SELECT const_idx_row: %v", err)
		}
		if ci != 42 {
			t.Fatalf("const_idx_row n = %d, want 42", ci)
		}

		// 4826640732: IF NOT EXISTS on an existing destination must short-circuit
		// before executing the SELECT (under the destination table lock).
		if _, err := db.Exec(`CREATE TABLE IF NOT EXISTS src AS SELECT SQRT(-1) AS n`); err != nil {
			t.Fatalf("CTAS IF NOT EXISTS on existing table should skip SELECT: %v", err)
		}

		// 4826791746: public.-qualified source columns preserve BYTEA/BSON inference in WITH NO DATA.
		if _, err := db.Exec(`CREATE TABLE public_bins (id BIGINT, raw BYTEA) ENGINE = row`); err != nil {
			t.Fatalf("CREATE TABLE public_bins: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO public_bins (id, raw) VALUES (1, '\xdeadbeef'::bytea)`); err != nil {
			t.Fatalf("INSERT public_bins: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE public_bins_cp AS SELECT public.public_bins.raw AS r FROM public_bins WITH NO DATA`); err != nil {
			t.Fatalf("CTAS public.public_bins.raw WITH NO DATA: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO public_bins_cp SELECT public.public_bins.raw FROM public_bins`); err != nil {
			t.Fatalf("INSERT public_bins_cp: %v", err)
		}
		var rawGot []byte
		if err := db.QueryRow(`SELECT r FROM public_bins_cp`).Scan(&rawGot); err != nil {
			t.Fatalf("SELECT public_bins_cp: %v", err)
		}
		if !bytes.Equal(rawGot, []byte{0xde, 0xad, 0xbe, 0xef}) {
			t.Fatalf("public_bins_cp r = %x, want deadbeef", rawGot)
		}

		// 4826946335: PG array-literal string shape inference inspects beyond element 1
		// and respects quoted strings / escapes.
		if _, err := db.Exec(`CREATE TABLE arr_lit_nested_cp AS SELECT ('{NULL,{1,2}}'::int[])[2] AS n WITH NO DATA`); err != nil {
			t.Fatalf("CTAS ('{NULL,{1,2}}'::int[])[2] WITH NO DATA: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO arr_lit_nested_cp SELECT ('{NULL,{1,2}}'::int[])[2]`); err != nil {
			t.Fatalf("INSERT arr_lit_nested_cp: %v", err)
		}
		var nestedArr string
		if err := db.QueryRow(`SELECT n FROM arr_lit_nested_cp`).Scan(&nestedArr); err != nil {
			t.Fatalf("SELECT arr_lit_nested_cp: %v", err)
		}
		if nestedArr != "[1,2]" {
			t.Fatalf("arr_lit_nested_cp n = %q, want [1,2]", nestedArr)
		}

		if _, err := db.Exec(`CREATE TABLE arr_lit_quoted_cp ENGINE = row AS SELECT ('{"{not_array}",1}'::text[])[1] AS s WITH NO DATA`); err != nil {
			t.Fatalf("CTAS ENGINE=row ('{\"{not_array}\",1}'::text[])[1] WITH NO DATA: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO arr_lit_quoted_cp SELECT ('{"{not_array}",1}'::text[])[1]`); err != nil {
			t.Fatalf("INSERT arr_lit_quoted_cp: %v", err)
		}
		var quotedElem string
		if err := db.QueryRow(`SELECT s FROM arr_lit_quoted_cp`).Scan(&quotedElem); err != nil {
			t.Fatalf("SELECT arr_lit_quoted_cp: %v", err)
		}
		if quotedElem != "{not_array}" {
			t.Fatalf("arr_lit_quoted_cp s = %q, want {not_array}", quotedElem)
		}
	})
}
