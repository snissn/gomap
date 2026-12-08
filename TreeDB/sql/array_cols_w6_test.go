package sql_test

import (
	"context"
	stdsql "database/sql"
	"errors"
	"strings"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func arrayColsOpenRowDB(t *testing.T) (*stdsql.DB, *collections.CollectionManager, func()) {
	t.Helper()
	mgr, closeMgr := openNonWALBackendTestManager(t, t.TempDir())
	db := tdbsql.OpenDB(mgr)
	return db, mgr, func() {
		_ = db.Close()
		closeMgr()
	}
}

func arrayColsOpenNativeTxDB(t *testing.T) (*stdsql.DB, *collections.CollectionManager, func()) {
	t.Helper()
	mgr, closeMgr := openNativeSQLTestManager(t)
	db := tdbsql.OpenDB(mgr)
	return db, mgr, func() {
		_ = db.Close()
		closeMgr()
	}
}

func arrayColsExec(t *testing.T, db *stdsql.DB, query string, args ...any) {
	t.Helper()
	if _, err := db.ExecContext(context.Background(), query, args...); err != nil {
		t.Fatalf("exec %q: %v", query, err)
	}
}

func arrayColsQueryString(t *testing.T, db *stdsql.DB, query string, args ...any) string {
	t.Helper()
	var s string
	if err := db.QueryRowContext(context.Background(), query, args...).Scan(&s); err != nil {
		t.Fatalf("query %q: %v", query, err)
	}
	return s
}

func TestArrayColsCreateTableAndSelectPGFormat(t *testing.T) {
	db, _, cleanup := arrayColsOpenRowDB(t)
	defer cleanup()

	arrayColsExec(t, db, `
		CREATE TABLE arr_types (
			id INT PRIMARY KEY,
			i2 INT2[],
			i4 INT[],
			i8 BIGINT[],
			txt TEXT[],
			vc VARCHAR(20)[],
			ch CHAR(5)[],
			b BOOL[],
			f4 FLOAT4[],
			f8 DOUBLE PRECISION[],
			num NUMERIC(10, 2)[],
			bin BYTEA[],
			d DATE[],
			ts TIMESTAMP(6)[],
			tstz TIMESTAMP WITH TIME ZONE[],
			j JSON[],
			jb JSONB[],
			mat INT[][],
			cube TEXT[][][],
			bounded INT[3],
			bounded2 INT[2][3],
			sql_arr INT ARRAY,
			sql_arr_n TEXT ARRAY[4],
			vc_arr VARCHAR(16) ARRAY
		) ENGINE = row
	`)

	arrayColsExec(t, db, `
		INSERT INTO arr_types (
			id, i2, i4, i8, txt, vc, ch, b, f4, f8, num, bin, d, ts, tstz, j, jb,
			mat, cube, bounded, bounded2, sql_arr, sql_arr_n, vc_arr
		) VALUES (
			1,
			'{1,2}',
			ARRAY[10, 20, 30],
			'{100,200,NULL}',
			'{"a","b c",NULL,"NULL",""}',
			ARRAY['hello', 'world'],
			'{x,y}',
			'{t,f,NULL}',
			'{1.5,2.5}',
			ARRAY[3.25, 4.5],
			'{10.5,20.25}',
			ARRAY['\xdeadbeef'::bytea, ''::bytea, NULL],
			'{2026-12-08}',
			'{"2026-12-08 01:02:03"}',
			'{"2026-12-08T01:02:03Z"}',
			ARRAY['{"k":1}'],
			ARRAY['{"m":2}'],
			'{{1,2},{3,4}}',
			'{{{a,b},{c,d}}}',
			ARRAY[7, 8, 9],
			ARRAY[[1, 2], [3, 4]],
			'{5,6}',
			ARRAY['p', 'q'],
			'{foo,bar}'
		)
	`)

	checks := []struct {
		col  string
		want string
	}{
		{"i2", "{1,2}"},
		{"i4", "{10,20,30}"},
		{"i8", "{100,200,NULL}"},
		{"txt", `{a,"b c",NULL,"NULL",""}`},
		{"vc", "{hello,world}"},
		{"ch", "{x,y}"},
		{"b", "{true,false,NULL}"},
		{"f4", "{1.5,2.5}"},
		{"f8", "{3.25,4.5}"},
		{"num", "{10.5,20.25}"},
		{"bin", `{"\\xdeadbeef","\\x",NULL}`},
		{"d", "{2026-12-08}"},
		{"ts", `{"2026-12-08 01:02:03"}`},
		{"tstz", "{2026-12-08T01:02:03Z}"},
		{"j", `{"{\"k\":1}"}`},
		{"jb", `{"{\"m\":2}"}`},
		{"mat", "{{1,2},{3,4}}"},
		{"cube", "{{{a,b},{c,d}}}"},
		{"bounded", "{7,8,9}"},
		{"bounded2", "{{1,2},{3,4}}"},
		{"sql_arr", "{5,6}"},
		{"sql_arr_n", "{p,q}"},
		{"vc_arr", "{foo,bar}"},
	}
	for _, tc := range checks {
		got := arrayColsQueryString(t, db, "SELECT "+tc.col+" FROM arr_types WHERE id = 1")
		if got != tc.want {
			t.Fatalf("SELECT %s = %q, want %q", tc.col, got, tc.want)
		}
	}

	// BYTEA[] elements must decode back to raw bytes on read (octet_length = 4, not 10).
	var byteaLen int64
	if err := db.QueryRowContext(context.Background(), `SELECT octet_length(bin[1]) FROM arr_types WHERE id = 1`).Scan(&byteaLen); err != nil {
		t.Fatalf("SELECT octet_length(bin[1]): %v", err)
	}
	if byteaLen != 4 {
		t.Fatalf("octet_length(bin[1]) = %d, want 4", byteaLen)
	}

	// Foreign BYTEA[] projected through a native lookup join inside a CTE must also decode to raw bytes.
	arrayColsExec(t, db, `CREATE TABLE arr_join_l (id INT PRIMARY KEY) ENGINE = row`)
	arrayColsExec(t, db, `INSERT INTO arr_join_l (id) VALUES (1)`)
	if err := db.QueryRowContext(context.Background(), `
		WITH c AS (SELECT r.bin FROM arr_join_l l JOIN arr_types r ON l.id = r.id)
		SELECT octet_length(bin[1]) FROM c
	`).Scan(&byteaLen); err != nil {
		t.Fatalf("CTE lookup join octet_length(bin[1]): %v", err)
	}
	if byteaLen != 4 {
		t.Fatalf("CTE lookup join octet_length(bin[1]) = %d, want 4", byteaLen)
	}

	// FLOAT8[] integral-looking numbers must remain float64 on read (no int64 overflow on * 100).
	arrayColsExec(t, db, `CREATE TABLE arr_float_arith (id INT PRIMARY KEY, f FLOAT8[]) ENGINE = row`)
	arrayColsExec(t, db, `INSERT INTO arr_float_arith (id, f) VALUES (1, '{1000000000000000000}')`)
	var scaled float64
	if err := db.QueryRowContext(context.Background(), `SELECT f[1] * 100 FROM arr_float_arith WHERE id = 1`).Scan(&scaled); err != nil {
		t.Fatalf("SELECT f[1] * 100: %v", err)
	}
	if scaled != 1e20 {
		t.Fatalf("f[1] * 100 = %g, want 1e20", scaled)
	}

	// Native CROSS JOIN UNNEST must restore element types for BYTEA[] and FLOAT8[].
	if err := db.QueryRowContext(context.Background(), `SELECT octet_length(e) FROM arr_types CROSS JOIN UNNEST(bin) AS e WHERE id = 1 LIMIT 1`).Scan(&byteaLen); err != nil {
		t.Fatalf("native UNNEST octet_length(e): %v", err)
	}
	if byteaLen != 4 {
		t.Fatalf("native UNNEST octet_length(e) = %d, want 4", byteaLen)
	}
	if err := db.QueryRowContext(context.Background(), `SELECT e * 100 FROM arr_float_arith CROSS JOIN UNNEST(f) AS e WHERE id = 1 LIMIT 1`).Scan(&scaled); err != nil {
		t.Fatalf("native UNNEST FLOAT8[] e * 100: %v", err)
	}
	if scaled != 1e20 {
		t.Fatalf("native UNNEST FLOAT8[] e * 100 = %g, want 1e20", scaled)
	}

	// GROUP BY on array column still formats in PG array text format.
	if got := arrayColsQueryString(t, db, `SELECT i4 FROM arr_types GROUP BY i4`); got != "{10,20,30}" {
		t.Fatalf("SELECT i4 GROUP BY i4 = %q, want {10,20,30}", got)
	}

	// Array-preserving expressions (MIN, CASE, COALESCE) preserve PG array text formatting.
	if got := arrayColsQueryString(t, db, `SELECT MIN(i4) FROM arr_types`); got != "{10,20,30}" {
		t.Fatalf("SELECT MIN(i4) = %q, want {10,20,30}", got)
	}
	if got := arrayColsQueryString(t, db, `SELECT CASE WHEN id = 1 THEN i4 ELSE i4 END FROM arr_types WHERE id = 1`); got != "{10,20,30}" {
		t.Fatalf("SELECT CASE i4 = %q, want {10,20,30}", got)
	}
	if got := arrayColsQueryString(t, db, `SELECT COALESCE(NULL, i4) FROM arr_types WHERE id = 1`); got != "{10,20,30}" {
		t.Fatalf("SELECT COALESCE(NULL, i4) = %q, want {10,20,30}", got)
	}
	if got := arrayColsQueryString(t, db, `SELECT FIRST_VALUE(i4) OVER () FROM arr_types WHERE id = 1`); got != "{10,20,30}" {
		t.Fatalf("SELECT FIRST_VALUE(i4) OVER () = %q, want {10,20,30}", got)
	}
	if got := arrayColsQueryString(t, db, `SELECT MIN(i4) OVER () FROM arr_types WHERE id = 1`); got != "{10,20,30}" {
		t.Fatalf("SELECT MIN(i4) OVER () = %q, want {10,20,30}", got)
	}
	if got := arrayColsQueryString(t, db, `SELECT LAG(NULL, 1, i4) OVER (ORDER BY id) FROM arr_types WHERE id = 1`); got != "{10,20,30}" {
		t.Fatalf("SELECT LAG(NULL, 1, i4) = %q, want {10,20,30}", got)
	}
	if got := arrayColsQueryString(t, db, `SELECT i4::INT[] FROM arr_types WHERE id = 1`); got != "{10,20,30}" {
		t.Fatalf("SELECT i4::INT[] = %q, want {10,20,30}", got)
	}
	if got := arrayColsQueryString(t, db, `WITH RECURSIVE c(a) AS (SELECT NULL UNION ALL SELECT i4 FROM arr_types WHERE id = 1) SELECT a FROM c WHERE a IS NOT NULL`); got != "{10,20,30}" {
		t.Fatalf("WITH RECURSIVE UNION ALL array col = %q, want {10,20,30}", got)
	}
	if got := arrayColsQueryString(t, db, `WITH RECURSIVE c(x) AS (WITH d(y) AS (SELECT i4 FROM arr_types WHERE id = 1) SELECT y FROM d UNION ALL SELECT x FROM c WHERE false) SELECT x FROM c`); got != "{10,20,30}" {
		t.Fatalf("WITH RECURSIVE nested CTE renamed array col = %q, want {10,20,30}", got)
	}
	if got := arrayColsQueryString(t, db, `SELECT (SELECT i4 FROM arr_types WHERE id = 1)`); got != "{10,20,30}" {
		t.Fatalf("scalar subquery array col = %q, want {10,20,30}", got)
	}

	// Derived SELECT DISTINCT + LIMIT/OFFSET over array column must deduplicate and paginate properly.
	arrayColsExec(t, db, `CREATE TABLE arr_distinct (id INT PRIMARY KEY, a INT[]) ENGINE = row`)
	arrayColsExec(t, db, `INSERT INTO arr_distinct (id, a) VALUES (1, '{1}'), (2, '{1}'), (3, '{2}')`)
	dRows, err := db.QueryContext(context.Background(), `SELECT * FROM (SELECT DISTINCT a FROM arr_distinct ORDER BY a LIMIT 1 OFFSET 1) s`)
	if err != nil {
		t.Fatalf("derived SELECT DISTINCT array: %v", err)
	}
	var gotDistinct []string
	for dRows.Next() {
		var v string
		if err := dRows.Scan(&v); err != nil {
			_ = dRows.Close()
			t.Fatalf("Scan derived DISTINCT: %v", err)
		}
		gotDistinct = append(gotDistinct, v)
	}
	_ = dRows.Close()
	if len(gotDistinct) != 1 || gotDistinct[0] != "{2}" {
		t.Fatalf("derived SELECT DISTINCT LIMIT 1 OFFSET 1 = %v, want [{2}]", gotDistinct)
	}

	// CTE with CROSS JOIN UNNEST preserves PG array text formatting on the source array column.
	if got := arrayColsQueryString(t, db, `WITH c AS (SELECT i4 FROM arr_types WHERE id = 1) SELECT i4 FROM c CROSS JOIN UNNEST(i4) AS e LIMIT 1`); got != "{10,20,30}" {
		t.Fatalf("CTE CROSS JOIN UNNEST source array col = %q, want {10,20,30}", got)
	}

	// CTE with column alias and derived table preserve PG array text formatting.
	if got := arrayColsQueryString(t, db, `WITH c(vals) AS (SELECT i4 FROM arr_types WHERE id = 1) SELECT vals FROM c`); got != "{10,20,30}" {
		t.Fatalf("CTE renamed array col = %q, want {10,20,30}", got)
	}
	if got := arrayColsQueryString(t, db, `SELECT sub.i4 FROM (SELECT t.i4 FROM arr_types t WHERE t.id = 1) AS sub`); got != "{10,20,30}" {
		t.Fatalf("derived normalized array col = %q, want {10,20,30}", got)
	}

	// Verify information_schema.columns reports ARRAY and PostgreSQL udt_name.
	var dataType, udtName string
	if err := db.QueryRowContext(context.Background(), `
		SELECT data_type, udt_name
		FROM information_schema.columns
		WHERE table_name = 'arr_types' AND column_name = 'i4'
	`).Scan(&dataType, &udtName); err != nil {
		t.Fatalf("information_schema.columns i4: %v", err)
	}
	if dataType != "ARRAY" || udtName != "_int4" {
		t.Fatalf("i4 catalog = (%q, %q), want (ARRAY, _int4)", dataType, udtName)
	}
	if err := db.QueryRowContext(context.Background(), `
		SELECT data_type, udt_name
		FROM information_schema.columns
		WHERE table_name = 'arr_types' AND column_name = 'txt'
	`).Scan(&dataType, &udtName); err != nil {
		t.Fatalf("information_schema.columns txt: %v", err)
	}
	if dataType != "ARRAY" || udtName != "_text" {
		t.Fatalf("txt catalog = (%q, %q), want (ARRAY, _text)", dataType, udtName)
	}

	// Verify pg_attribute JOIN pg_type resolves newly exposed array types (_numeric, _json).
	for _, tc := range []struct {
		col     string
		typname string
	}{
		{"num", "_numeric"},
		{"j", "_json"},
	} {
		var gotTyp string
		if err := db.QueryRowContext(context.Background(), `
			SELECT t.typname
			FROM pg_catalog.pg_attribute a
			JOIN pg_catalog.pg_class c ON a.attrelid = c.oid
			JOIN pg_catalog.pg_type t ON a.atttypid = t.oid
			WHERE c.relname = 'arr_types' AND a.attname = $1
		`, tc.col).Scan(&gotTyp); err != nil {
			t.Fatalf("pg_attribute JOIN pg_type for %s: %v", tc.col, err)
		}
		if gotTyp != tc.typname {
			t.Fatalf("pg_type.typname for %s = %q, want %q", tc.col, gotTyp, tc.typname)
		}
	}
}

func TestArrayColsInsertUpdateReturningAndSubscript(t *testing.T) {
	db, _, cleanup := arrayColsOpenRowDB(t)
	defer cleanup()
	ctx := context.Background()

	arrayColsExec(t, db, `CREATE TABLE arr_dml (id INT PRIMARY KEY, nums INT[], tags TEXT[]) ENGINE = row`)

	// INSERT with PG literal, empty literal '{}', ARRAY[], and NULL + RETURNING.
	var retNums, retTags string
	if err := db.QueryRowContext(ctx,
		`INSERT INTO arr_dml (id, nums, tags) VALUES (1, '{10,20,30}', '{"x","y z"}') RETURNING nums, tags`,
	).Scan(&retNums, &retTags); err != nil {
		t.Fatalf("INSERT RETURNING: %v", err)
	}
	if retNums != "{10,20,30}" || retTags != `{x,"y z"}` {
		t.Fatalf("INSERT RETURNING = (%q, %q), want ({10,20,30}, {x,\"y z\"})", retNums, retTags)
	}

	arrayColsExec(t, db, `INSERT INTO arr_dml (id, nums, tags) VALUES (2, '{}', ARRAY[]), (3, NULL, NULL)`)

	// Empty array '{}' and ARRAY[] must round-trip as "{}" on SELECT and SELECT * (extended).
	var id int64
	var nums, tags stdsql.NullString
	if err := db.QueryRowContext(ctx, `SELECT id, nums, tags FROM arr_dml WHERE id = 2`).Scan(&id, &nums, &tags); err != nil {
		t.Fatalf("SELECT id=2: %v", err)
	}
	if id != 2 || !nums.Valid || nums.String != "{}" || !tags.Valid || tags.String != "{}" {
		t.Fatalf("SELECT id=2 = (%d, %+v, %+v), want (2, {}, {})", id, nums, tags)
	}
	if err := db.QueryRowContext(ctx, `SELECT * FROM (SELECT id, nums, tags FROM arr_dml WHERE id = 2) AS sub`).Scan(&id, &nums, &tags); err != nil {
		t.Fatalf("SELECT * derived id=2: %v", err)
	}
	if id != 2 || !nums.Valid || nums.String != "{}" || !tags.Valid || tags.String != "{}" {
		t.Fatalf("SELECT * derived id=2 = (%d, %+v, %+v), want (2, {}, {})", id, nums, tags)
	}

	if err := db.QueryRowContext(ctx, `SELECT nums, tags FROM arr_dml WHERE id = 3`).Scan(&nums, &tags); err != nil {
		t.Fatalf("SELECT id=3: %v", err)
	}
	if nums.Valid || tags.Valid {
		t.Fatalf("id=3 = (%+v, %+v), want (NULL, NULL)", nums, tags)
	}

	// Subscripting and array_length still see native array values during evaluation.
	var elem, length int64
	if err := db.QueryRowContext(ctx, `SELECT nums[2], array_length(nums) FROM arr_dml WHERE nums[1] = 10`).Scan(&elem, &length); err != nil {
		t.Fatalf("SELECT subscript/array_length: %v", err)
	}
	if elem != 20 || length != 3 {
		t.Fatalf("subscript/array_length = (%d, %d), want (20, 3)", elem, length)
	}

	// UPDATE with PG literal and ARRAY[...] + RETURNING (including CASE/COALESCE expressions).
	if err := db.QueryRowContext(ctx,
		`UPDATE arr_dml SET nums = '{99,100}', tags = ARRAY['updated', 'a,b'] WHERE id = 1 RETURNING CASE WHEN id = 1 THEN nums ELSE nums END, COALESCE(NULL, tags)`,
	).Scan(&retNums, &retTags); err != nil {
		t.Fatalf("UPDATE RETURNING: %v", err)
	}
	if retNums != "{99,100}" || retTags != `{updated,"a,b"}` {
		t.Fatalf("UPDATE RETURNING = (%q, %q), want ({99,100}, {updated,\"a,b\"})", retNums, retTags)
	}

	// UPDATE to NULL.
	arrayColsExec(t, db, `UPDATE arr_dml SET nums = NULL WHERE id = 1`)
	if err := db.QueryRowContext(ctx, `SELECT nums FROM arr_dml WHERE id = 1`).Scan(&nums); err != nil {
		t.Fatalf("SELECT nums after NULL update: %v", err)
	}
	if nums.Valid {
		t.Fatalf("expected NULL after update, got %+v", nums)
	}

	// INSERT INTO ... SELECT preserves array values across tables.
	arrayColsExec(t, db, `CREATE TABLE arr_copy (id INT PRIMARY KEY, nums INT[], tags TEXT[]) ENGINE = row`)
	arrayColsExec(t, db, `INSERT INTO arr_copy SELECT id, nums, tags FROM arr_dml WHERE id = 1`)
	if got := arrayColsQueryString(t, db, `SELECT tags FROM arr_copy WHERE id = 1`); got != `{updated,"a,b"}` {
		t.Fatalf("arr_copy tags = %q, want %q", got, `{updated,"a,b"}`)
	}

	// Lookup JOIN formats both local and foreign array columns in PG array text format.
	var leftTags, rightTags string
	if err := db.QueryRowContext(ctx, `SELECT a.tags, b.tags FROM arr_dml a JOIN arr_copy b ON a.id = b.id WHERE a.id = 1`).Scan(&leftTags, &rightTags); err != nil {
		t.Fatalf("JOIN SELECT array cols: %v", err)
	}
	if leftTags != `{updated,"a,b"}` || rightTags != `{updated,"a,b"}` {
		t.Fatalf("JOIN array cols = (%q, %q), want both {updated,\"a,b\"}", leftTags, rightTags)
	}

	// UPDATE ... FROM ... RETURNING must preserve PG array text format for both target and FROM columns.
	var updTargetNums, updFromTags string
	if err := db.QueryRowContext(ctx, `
		UPDATE arr_dml SET nums = '{7,8}' FROM arr_copy s
		WHERE arr_dml.id = s.id AND arr_dml.id = 1
		RETURNING arr_dml.nums, s.tags
	`).Scan(&updTargetNums, &updFromTags); err != nil {
		t.Fatalf("UPDATE FROM RETURNING array cols: %v", err)
	}
	if updTargetNums != "{7,8}" || updFromTags != `{updated,"a,b"}` {
		t.Fatalf("UPDATE FROM RETURNING = (%q, %q), want ({7,8}, {updated,\"a,b\"})", updTargetNums, updFromTags)
	}

	// Extended GROUP BY (via CTE) preserves PG array formatting on grouped array key and expression keys.
	if got := arrayColsQueryString(t, db, `WITH c AS (SELECT tags FROM arr_copy) SELECT tags FROM c GROUP BY tags`); got != `{updated,"a,b"}` {
		t.Fatalf("CTE GROUP BY array col = %q, want %q", got, `{updated,"a,b"}`)
	}
	if got := arrayColsQueryString(t, db, `WITH c AS (SELECT tags FROM arr_copy) SELECT COALESCE(tags, tags) FROM c GROUP BY COALESCE(tags, tags)`); got != `{updated,"a,b"}` {
		t.Fatalf("CTE GROUP BY COALESCE(array) = %q, want %q", got, `{updated,"a,b"}`)
	}

	// Partitioned parent with array columns routes INSERTs and formats SELECTs in PG array text.
	t.Run("partitioned_array_cols", func(t *testing.T) {
		partDB, _, partCleanup := arrayColsOpenNativeTxDB(t)
		defer partCleanup()

		arrayColsExec(t, partDB, `CREATE TABLE arr_part_parent (id INT, a INT[]) PARTITION BY RANGE (id) ENGINE = row`)
		arrayColsExec(t, partDB, `CREATE TABLE arr_part_child PARTITION OF arr_part_parent FOR VALUES FROM (0) TO (100)`)
		arrayColsExec(t, partDB, `INSERT INTO arr_part_parent (id, a) VALUES (1, '{1,2}')`)
		if got := arrayColsQueryString(t, partDB, `SELECT a FROM arr_part_parent WHERE id = 1`); got != "{1,2}" {
			t.Fatalf("partition parent SELECT array col = %q, want {1,2}", got)
		}
		if got := arrayColsQueryString(t, partDB, `SELECT a FROM arr_part_child WHERE id = 1`); got != "{1,2}" {
			t.Fatalf("partition child array col = %q, want {1,2}", got)
		}
		if _, err := partDB.ExecContext(ctx, `INSERT INTO arr_part_child (id, a) VALUES (2, '{not_int}')`); err == nil {
			t.Fatalf("expected error inserting invalid INT[] literal into inherited partition child")
		}
		arrayColsExec(t, partDB, `CREATE TABLE arr_part_bad_attach (id INT, a TEXT[]) ENGINE = row`)
		if _, err := partDB.ExecContext(ctx, `ALTER TABLE arr_part_parent ATTACH PARTITION arr_part_bad_attach FOR VALUES FROM (100) TO (200)`); err == nil {
			t.Fatalf("expected error attaching TEXT[] child to INT[] partitioned parent")
		}
	})

	// CREATE TABLE ... (LIKE ...) preserves array element types.
	arrayColsExec(t, db, `CREATE TABLE arr_like_copy (LIKE arr_copy) ENGINE = row`)
	arrayColsExec(t, db, `INSERT INTO arr_like_copy (id, nums, tags) VALUES (1, '{5,6}', '{"p","q"}')`)
	if got := arrayColsQueryString(t, db, `SELECT nums FROM arr_like_copy WHERE id = 1`); got != "{5,6}" {
		t.Fatalf("CREATE TABLE LIKE array col = %q, want {5,6}", got)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO arr_like_copy (id, nums, tags) VALUES (2, '{not_int}', '{}')`); err == nil {
		t.Fatalf("expected error inserting invalid INT[] literal into CREATE TABLE LIKE copy")
	}

	// CREATE TABLE ... AS SELECT preserves declared array column types.
	arrayColsExec(t, db, `CREATE TABLE arr_ctas_copy ENGINE = row AS SELECT id, nums, tags FROM arr_like_copy`)
	if got := arrayColsQueryString(t, db, `SELECT nums FROM arr_ctas_copy WHERE id = 1`); got != "{5,6}" {
		t.Fatalf("CTAS array col = %q, want {5,6}", got)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO arr_ctas_copy (id, nums, tags) VALUES (2, '{not_int}', '{}')`); err == nil {
		t.Fatalf("expected error inserting invalid INT[] literal into CTAS copy")
	}

	t.Run("check_and_on_conflict", func(t *testing.T) {
		txDB, _, txCleanup := arrayColsOpenNativeTxDB(t)
		defer txCleanup()

		// CHECK constraint sees decoded native KindArray for array_length(a).
		arrayColsExec(t, txDB, `CREATE TABLE arr_check (id INT PRIMARY KEY, a INT[], CHECK (array_length(a) = 2)) ENGINE = row`)
		arrayColsExec(t, txDB, `INSERT INTO arr_check (id, a) VALUES (1, '{10,20}')`)
		if _, err := txDB.ExecContext(ctx, `INSERT INTO arr_check (id, a) VALUES (2, '{10,20,30}')`); err == nil {
			t.Fatalf("expected CHECK constraint failure for 3-element array")
		}

		// ON CONFLICT DO UPDATE must validate array target even when copying from a JSON column.
		arrayColsExec(t, txDB, `CREATE TABLE arr_upsert (id INT PRIMARY KEY, a INT[], j JSON) ENGINE = row`)
		arrayColsExec(t, txDB, `INSERT INTO arr_upsert (id, a, j) VALUES (1, '{1,2}', '{"not":"an array"}')`)
		if _, err := txDB.ExecContext(ctx, `INSERT INTO arr_upsert (id, a, j) VALUES (1, '{3,4}', '{"not":"an array"}') ON CONFLICT (id) DO UPDATE SET a = EXCLUDED.j`); err == nil {
			t.Fatalf("expected error assigning JSON object EXCLUDED.j to INT[] column in ON CONFLICT DO UPDATE")
		}
	})
}

func TestArrayColsAlterTableAddColumnAndTx(t *testing.T) {
	t.Run("autocommit_empty_and_nonempty", func(t *testing.T) {
		db, _, cleanup := arrayColsOpenRowDB(t)
		defer cleanup()

		arrayColsExec(t, db, `CREATE TABLE alter_arr (id INT PRIMARY KEY) ENGINE = row`)
		arrayColsExec(t, db, `ALTER TABLE alter_arr ADD COLUMN a INT[]`)
		arrayColsExec(t, db, `INSERT INTO alter_arr (id, a) VALUES (1, '{1,2,3}')`)

		// ADD COLUMN on non-empty table preserves existing array column and adds new array column.
		arrayColsExec(t, db, `ALTER TABLE alter_arr ADD COLUMN b TEXT[][]`)
		arrayColsExec(t, db, `ALTER TABLE alter_arr ADD COLUMN c BOOL ARRAY`)
		arrayColsExec(t, db, `UPDATE alter_arr SET b = '{{a,b},{c,d}}', c = ARRAY[true, false] WHERE id = 1`)

		if got := arrayColsQueryString(t, db, `SELECT a FROM alter_arr WHERE id = 1`); got != "{1,2,3}" {
			t.Fatalf("a = %q, want {1,2,3}", got)
		}
		if got := arrayColsQueryString(t, db, `SELECT b FROM alter_arr WHERE id = 1`); got != "{{a,b},{c,d}}" {
			t.Fatalf("b = %q, want {{a,b},{c,d}}", got)
		}
		if got := arrayColsQueryString(t, db, `SELECT c FROM alter_arr WHERE id = 1`); got != "{true,false}" {
			t.Fatalf("c = %q, want {true,false}", got)
		}

		// ALTER TABLE ... ALTER COLUMN ... SET DATA TYPE ... USING on an unrelated column
		// must re-encode BYTEA[] columns cleanly (not base64-corrupt them).
		arrayColsExec(t, db, `CREATE TABLE alter_bytea_arr (id INT PRIMARY KEY, label TEXT, bin BYTEA[]) ENGINE = row`)
		arrayColsExec(t, db, `INSERT INTO alter_bytea_arr (id, label, bin) VALUES (1, '42', ARRAY['\xdeadbeef'::bytea, ''::bytea, NULL])`)
		arrayColsExec(t, db, `ALTER TABLE alter_bytea_arr ALTER COLUMN label SET DATA TYPE INT USING CAST(label AS INT)`)
		var gotLabel, gotBinLen int64
		var gotBin string
		if err := db.QueryRowContext(context.Background(), `SELECT label, bin, octet_length(bin[1]) FROM alter_bytea_arr WHERE id = 1`).Scan(&gotLabel, &gotBin, &gotBinLen); err != nil {
			t.Fatalf("post-ALTER USING SELECT: %v", err)
		}
		if gotLabel != 42 || gotBin != `{"\\xdeadbeef","\\x",NULL}` || gotBinLen != 4 {
			t.Fatalf("post-ALTER USING = (%d, %q, %d), want (42, {\"\\\\xdeadbeef\",\"\\\\x\",NULL}, 4)", gotLabel, gotBin, gotBinLen)
		}
	})

	t.Run("explicit_tx_commit_and_rollback", func(t *testing.T) {
		db, _, cleanup := arrayColsOpenNativeTxDB(t)
		defer cleanup()
		ctx := context.Background()

		arrayColsExec(t, db, `CREATE TABLE tx_arr (id INT PRIMARY KEY, vals INT[]) ENGINE = row`)

		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("BeginTx: %v", err)
		}
		if _, err := tx.ExecContext(ctx, `ALTER TABLE tx_arr ADD COLUMN labels TEXT[]`); err != nil {
			t.Fatalf("tx ALTER TABLE ADD COLUMN: %v", err)
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO tx_arr (id, vals, labels) VALUES (1, '{4,5}', '{"k","v"}')`); err != nil {
			t.Fatalf("tx INSERT: %v", err)
		}
		var gotVals, gotLabels string
		if err := tx.QueryRowContext(ctx, `SELECT vals, labels FROM tx_arr WHERE id = 1`).Scan(&gotVals, &gotLabels); err != nil {
			t.Fatalf("tx SELECT: %v", err)
		}
		if gotVals != "{4,5}" || gotLabels != "{k,v}" {
			t.Fatalf("tx SELECT = (%q, %q), want ({4,5}, {k,v})", gotVals, gotLabels)
		}
		if err := tx.Commit(); err != nil {
			t.Fatalf("Commit: %v", err)
		}

		if got := arrayColsQueryString(t, db, `SELECT labels FROM tx_arr WHERE id = 1`); got != "{k,v}" {
			t.Fatalf("post-commit SELECT labels = %q, want {k,v}", got)
		}

		// Rolled-back ALTER TABLE ADD COLUMN must not persist.
		tx2, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("BeginTx 2: %v", err)
		}
		if _, err := tx2.ExecContext(ctx, `ALTER TABLE tx_arr ADD COLUMN temp_arr INT[]`); err != nil {
			t.Fatalf("tx2 ALTER TABLE: %v", err)
		}
		if err := tx2.Rollback(); err != nil {
			t.Fatalf("Rollback: %v", err)
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO tx_arr (id, temp_arr) VALUES (2, '{1}')`); err == nil {
			t.Fatalf("expected error referencing rolled-back column temp_arr")
		}
	})
}

func TestArrayColsDocumentEngineAndVectorCompat(t *testing.T) {
	db, _, cleanup := arrayColsOpenRowDB(t)
	defer cleanup()

	// ENGINE = document accepts array column declarations in DeclaredColumns.
	arrayColsExec(t, db, `CREATE TABLE doc_arr (a INT[], b TEXT[]) ENGINE = document`)
	arrayColsExec(t, db, `ALTER TABLE doc_arr ADD COLUMN c BOOL[]`)
	arrayColsExec(t, db, `INSERT INTO doc_arr (a, b, c) VALUES (ARRAY[1, 2], ARRAY['x'], ARRAY[true])`)

	// Legacy FLOAT32[4] vector syntax must remain RowColFloat32Vector.
	walMgr, closeWAL := openCommandWALTestManager(t, t.TempDir())
	defer closeWAL()
	walDB := tdbsql.OpenDB(walMgr)
	defer func() { _ = walDB.Close() }()

	arrayColsExec(t, walDB, `CREATE TABLE vec_compat (id INT PRIMARY KEY, v FLOAT32[4] NOT NULL) ENGINE = hybrid`)
	col, err := walMgr.OpenCollection("vec_compat")
	if err != nil {
		t.Fatalf("OpenCollection vec_compat: %v", err)
	}
	rs := col.Meta().Options.RowSchema
	if rs == nil || len(rs.Columns) != 2 || rs.Columns[1].Type != collections.RowColFloat32Vector || rs.Columns[1].ArrayElementType != "" {
		t.Fatalf("unexpected vec_compat schema: %+v", rs)
	}
}

func TestArrayColsFailClosed(t *testing.T) {
	db, _, cleanup := arrayColsOpenRowDB(t)
	defer cleanup()
	ctx := context.Background()

	// Unsupported array element types and invalid array type syntax fail closed.
	badDDLs := []struct {
		ddl         string
		wantUnsupp  bool
		description string
	}{
		{`CREATE TABLE bad1 (a SERIAL[]) ENGINE = row`, true, "SERIAL[]"},
		{`CREATE TABLE bad2 (a BIGSERIAL[]) ENGINE = row`, true, "BIGSERIAL[]"},
		{`CREATE TABLE bad3 (a VECTOR[]) ENGINE = row`, true, "VECTOR[]"},
		{`CREATE TABLE bad4 (a VECTOR(4)[]) ENGINE = row`, true, "VECTOR(4)[]"},
		{`CREATE TABLE bad5 (a UNKNOWNTYPE[]) ENGINE = row`, true, "UNKNOWNTYPE[]"},
		{`CREATE TABLE bad5b (a UBIGINT[]) ENGINE = row`, true, "UBIGINT[]"},
		{`CREATE TABLE bad6 (a INT[0]) ENGINE = row`, false, "INT[0]"},
		{`CREATE TABLE bad7 (a INT[-1]) ENGINE = row`, false, "INT[-1]"},
		{`CREATE TABLE bad8 (a INT[abc]) ENGINE = row`, false, "INT[abc]"},
		{`CREATE TABLE bad9 (a INT ARRAY[]) ENGINE = row`, false, "INT ARRAY[]"},
		{`CREATE TABLE bad10 (a INT ARRAY ARRAY) ENGINE = row`, false, "INT ARRAY ARRAY"},
		{`CREATE TABLE bad11 (a INT[] ARRAY) ENGINE = row`, false, "INT[] ARRAY"},
		{`CREATE TABLE bad12 (a INT[] PRIMARY KEY) ENGINE = row`, false, "PRIMARY KEY on array"},
		{`CREATE TABLE bad13 (_id INT[]) ENGINE = row`, false, "_id array"},
		{`CREATE TABLE bad14 (a INT[]) ENGINE = column`, false, "ENGINE = column array"},
	}
	for _, tc := range badDDLs {
		_, err := db.ExecContext(ctx, tc.ddl)
		if err == nil {
			t.Fatalf("%s (%q): expected error, got nil", tc.description, tc.ddl)
		}
		if tc.wantUnsupp && !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("%s (%q): got %v, want ErrUnsupportedSQL", tc.description, tc.ddl, err)
		}
	}

	// Setup table for DML and ALTER COLUMN TYPE fail-closed checks.
	arrayColsExec(t, db, `CREATE TABLE strict_arr (id INT PRIMARY KEY, a INT[] NOT NULL, s TEXT) ENGINE = row`)
	arrayColsExec(t, db, `INSERT INTO strict_arr (id, a, s) VALUES (1, '{1,2}', 'ok')`)

	// ALTER COLUMN TYPE involving array columns fails closed with ErrUnsupportedSQL.
	for _, ddl := range []string{
		`ALTER TABLE strict_arr ALTER COLUMN s SET DATA TYPE INT[]`,
		`ALTER TABLE strict_arr ALTER COLUMN a SET DATA TYPE TEXT`,
	} {
		_, err := db.ExecContext(ctx, ddl)
		if err == nil || !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("%q: got %v, want ErrUnsupportedSQL", ddl, err)
		}
	}

	// Malformed array literals, wrong types, NOT NULL violations, and nested path updates fail closed.
	arrayColsExec(t, db, `CREATE TABLE strict_json_arr (id INT PRIMARY KEY, j JSON[]) ENGINE = row`)
	if _, err := db.ExecContext(ctx, `INSERT INTO strict_json_arr (id, j) VALUES (1, ARRAY['not valid json'])`); err == nil {
		t.Fatalf("expected error for invalid JSON element in JSON[] column")
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO strict_json_arr (id, j) VALUES (1, '{"not valid json"}')`); err == nil {
		t.Fatalf("expected error for invalid JSON element in JSON[] PG literal")
	}
	badDMLs := []string{
		`INSERT INTO strict_arr (id, a) VALUES (2, 'not_an_array')`,
		`INSERT INTO strict_arr (id, a) VALUES (2, '[1,2,3]')`,
		`INSERT INTO strict_arr (id, a) VALUES (2, '{1,abc}')`,
		`INSERT INTO strict_arr (id, a) VALUES (2, ARRAY[[1],[2,3]])`,
		`INSERT INTO strict_arr (id, a) VALUES (2, ARRAY[ARRAY[1], 2])`,
		`INSERT INTO strict_arr (id, a) VALUES (2, ARRAY['\xdeadbeef'::bytea])`,
		`INSERT INTO strict_arr (id, a) VALUES (2, 123)`,
		`INSERT INTO strict_arr (id, a) VALUES (2, NULL)`,
		`UPDATE strict_arr SET a = '{bad}' WHERE id = 1`,
		`UPDATE strict_arr SET a = NULL WHERE id = 1`,
		`UPDATE strict_arr SET a.x = 1 WHERE id = 1`,
	}
	for _, dml := range badDMLs {
		if _, err := db.ExecContext(ctx, dml); err == nil {
			t.Fatalf("expected error for %q, got nil", dml)
		}
	}

	// Verify existing row remained intact after rejected DMLs.
	if got := arrayColsQueryString(t, db, `SELECT a FROM strict_arr WHERE id = 1`); got != "{1,2}" {
		t.Fatalf("row 1 after failed DMLs = %q, want {1,2}", got)
	}
	// Sanity-check that plain JSON columns still return JSON format (not PG array format).
	arrayColsExec(t, db, `CREATE TABLE plain_json (id INT PRIMARY KEY, j JSON) ENGINE = row`)
	arrayColsExec(t, db, `INSERT INTO plain_json (id, j) VALUES (1, ARRAY[1, 2, 3])`)
	if got := arrayColsQueryString(t, db, `SELECT j FROM plain_json WHERE id = 1`); !strings.HasPrefix(got, "[") {
		t.Fatalf("plain JSON column = %q, want JSON array [...]", got)
	}
}

func TestArrayColsReopenPersistence(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	// Session 1: create table with typed array columns and insert rows.
	{
		d, err := backenddb.Open(backenddb.Options{Dir: dir, Durability: backenddb.DurabilityDurable})
		if err != nil {
			t.Fatalf("open backend 1: %v", err)
		}
		mgr := collections.NewCollectionManager(d)
		db := tdbsql.OpenDB(mgr)

		arrayColsExec(t, db, `CREATE TABLE persist_arr (id INT PRIMARY KEY, nums INT[], bin BYTEA[], f FLOAT8[]) ENGINE = row`)
		arrayColsExec(t, db, `INSERT INTO persist_arr (id, nums, bin, f) VALUES (1, '{10,20}', ARRAY['\xdeadbeef'::bytea], '{1000000000000000000}')`)

		_ = db.Close()
		_ = mgr.Close()
		_ = d.Close()
	}

	// Session 2: reopen and verify array_element_type metadata, PG formatting, BYTEA[] decoding, and FLOAT8[] arithmetic survive restart.
	{
		d, err := backenddb.Open(backenddb.Options{Dir: dir, Durability: backenddb.DurabilityDurable})
		if err != nil {
			t.Fatalf("open backend 2: %v", err)
		}
		mgr := collections.NewCollectionManager(d)
		db := tdbsql.OpenDB(mgr)
		defer func() {
			_ = db.Close()
			_ = mgr.Close()
			_ = d.Close()
		}()

		var nums, bin string
		var binLen int64
		var scaled float64
		if err := db.QueryRowContext(ctx, `SELECT nums, bin, octet_length(bin[1]), f[1] * 100 FROM persist_arr WHERE id = 1`).Scan(&nums, &bin, &binLen, &scaled); err != nil {
			t.Fatalf("post-reopen SELECT: %v", err)
		}
		if nums != "{10,20}" || bin != `{"\\xdeadbeef"}` || binLen != 4 || scaled != 1e20 {
			t.Fatalf("post-reopen got (%q, %q, %d, %g), want ({10,20}, {\"\\\\xdeadbeef\"}, 4, 1e20)", nums, bin, binLen, scaled)
		}
		// Reject invalid array literal after reopen to prove ArrayElementType metadata persisted.
		if _, err := db.ExecContext(ctx, `INSERT INTO persist_arr (id, nums, bin, f) VALUES (2, '{not_int}', '{}', '{}')`); err == nil {
			t.Fatalf("expected invalid INT[] literal error after reopen")
		}
	}
}
