package sql_test

import (
	"context"
	stdsql "database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/query"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func openTestManager(t testing.TB) (*collections.CollectionManager, func()) {
	t.Helper()
	opts := treedb.OptionsFor(treedb.ProfileDurable, t.TempDir())
	opts.ValueLog.PointerThreshold = 128
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	return mgr, func() {
		_ = mgr.Close()
		_ = cleanup()
	}
}

// --- 1. Parse Cache Zero-Alloc & LRU Eviction ---

func TestSQLParseCacheZeroAllocs(t *testing.T) {
	cache := tdbsql.NewParseCache(256)
	const q = `SELECT user.country, COUNT(*) AS cnt, SUM(amount) AS total
		FROM orders
		WHERE status = $1 AND amount BETWEEN $2 AND $3
		GROUP BY user.country
		HAVING COUNT(*) > 1
		ORDER BY total DESC NULLS LAST
		LIMIT 20 OFFSET 0`

	// Warm the cache.
	stmt, err := cache.Parse(q)
	if err != nil {
		t.Fatalf("initial parse: %v", err)
	}
	if stmt == nil {
		t.Fatalf("expected non-nil AST")
	}

	allocs := testing.AllocsPerRun(200, func() {
		s, err := cache.Parse(q)
		if err != nil || s == nil {
			t.Fatalf("cached parse failed: %v", err)
		}
	})
	if allocs != 0 {
		t.Fatalf("expected 0 allocs/op on parse cache hit, got %.2f", allocs)
	}

	// Verify LRU capacity bound and eviction.
	small := tdbsql.NewParseCache(4)
	for i := 0; i < 8; i++ {
		qs := fmt.Sprintf("SELECT a FROM t%d WHERE x = ?", i)
		if _, err := small.Parse(qs); err != nil {
			t.Fatalf("parse %d: %v", i, err)
		}
	}
	if _, ok := small.Get("SELECT a FROM t0 WHERE x = ?"); ok {
		t.Fatalf("expected t0 to be evicted from 4-entry LRU cache")
	}
	if _, ok := small.Get("SELECT a FROM t7 WHERE x = ?"); !ok {
		t.Fatalf("expected t7 to remain in 4-entry LRU cache")
	}
}

// --- 2. Fail-Closed Dialect & Transaction Guards ---

func TestSQLFailClosedUnsupported(t *testing.T) {
	unsupported := []struct {
		name string
		sql  string
	}{
		{"cte_recursive_cycle", "WITH RECURSIVE cte(x) AS (SELECT 1 UNION ALL SELECT x FROM cte) CYCLE x SET c USING p SELECT * FROM cte"},
		{"window_frame_exclude_current_row", "SELECT SUM(x) OVER (ORDER BY x ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW) FROM a"},
		{"window_frame_exclude_group", "SELECT SUM(x) OVER (ORDER BY x RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE GROUP) FROM a"},
		{"window_in_where", "SELECT x FROM a WHERE ROW_NUMBER() OVER (ORDER BY x) = 1"},
		{"ddl_alter_rename", "ALTER TABLE users RENAME TO people"},
		{"ddl_drop_index_concurrently_cascade", "DROP INDEX CONCURRENTLY idx_users CASCADE"},
		{"multi_statement_parse", "SELECT a FROM t; SELECT b FROM t"},
		{"sql_begin_parse", "BEGIN"},
	}

	for _, tc := range unsupported {
		t.Run(tc.name, func(t *testing.T) {
			_, err := tdbsql.ParseUncached(tc.sql)
			if !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
				t.Fatalf("sql %q: expected ErrUnsupportedSQL, got %v", tc.sql, err)
			}
		})
	}

	// Verify read-write Begin and BeginTx succeed and commit/rollback cleanly.
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin(): expected nil error, got %v", err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("Begin().Rollback(): %v", err)
	}
	tx2, err := db.BeginTx(context.Background(), &stdsql.TxOptions{ReadOnly: false})
	if err != nil {
		t.Fatalf("BeginTx(ReadOnly=false): expected nil error, got %v", err)
	}
	if err := tx2.Commit(); err != nil {
		t.Fatalf("BeginTx(ReadOnly=false).Commit(): %v", err)
	}
}

// --- 3. Full SQL Feature Parity Across json, template-v1, bson, row-with-column-sidecars ---

func TestSQLFormatsParity(t *testing.T) {
	sidecarOpts := func() collections.CollectionOptions {
		var o collections.CollectionOptions
		raw := `{
			"document_format": "json",
			"primary_layout": "row",
			"column_sidecars": {
				"profile_support": "benchmark-relaxed",
				"columns": [
					{"name": "dept", "path": "dept", "value_type": "string", "dictionary": true},
					{"name": "salary", "path": "salary", "value_type": "int64"}
				]
			}
		}`
		if err := json.Unmarshal([]byte(raw), &o); err != nil {
			t.Fatalf("unmarshal sidecar opts: %v", err)
		}
		return o
	}

	formats := []struct {
		name string
		opts func() collections.CollectionOptions
	}{
		{"json", func() collections.CollectionOptions {
			return collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON}
		}},
		{"template-v1", func() collections.CollectionOptions {
			return collections.CollectionOptions{DocumentFormat: collections.DocumentFormatTemplateV1}
		}},
		{"bson", func() collections.CollectionOptions {
			return collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON}
		}},
		{"row-with-column-sidecars", sidecarOpts},
	}

	for _, fc := range formats {
		t.Run(fc.name, func(t *testing.T) {
			mgr, cleanup := openTestManager(t)
			defer cleanup()

			if _, err := mgr.CreateCollection(&collections.CollectionMeta{
				Name:    "emps",
				Options: fc.opts(),
			}); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}

			db := tdbsql.OpenDB(mgr)
			defer func() { _ = db.Close() }()

			// Insert via multi-row INSERT with dotted path and NULLs.
			res, err := db.Exec(`INSERT INTO emps (_id, dept, name, salary, bonus, user.country) VALUES
				(?, ?, ?, ?, ?, ?),
				(?, ?, ?, ?, ?, ?),
				(?, ?, ?, ?, ?, ?),
				(?, ?, ?, ?, ?, ?),
				(?, ?, ?, ?, ?, ?)`,
				"e1", "eng", "Alice", 100, 10, "US",
				"e2", "eng", "Bob", 200, 20, "US",
				"e3", "eng", "Carol", 150, nil, "CA",
				"e4", "sales", "Dave", 80, 5, "UK",
				"e5", "sales", "Eve", 120, 15, "US",
			)
			if err != nil {
				t.Fatalf("INSERT: %v", err)
			}
			if n, _ := res.RowsAffected(); n != 5 {
				t.Fatalf("expected 5 rows inserted, got %d", n)
			}

			col, _ := mgr.OpenCollection("emps")
			if err := col.Flush(); err != nil {
				t.Fatalf("flush: %v", err)
			}

			// 3a. GROUP BY + aggregates + HAVING + ORDER BY.
			rows, err := db.Query(`
				SELECT dept, COUNT(*) AS cnt, COUNT(bonus) AS bcnt, COUNT(DISTINCT user.country) AS countries,
				       SUM(salary) AS sum_sal, AVG(salary) AS avg_sal, MIN(salary) AS min_sal, MAX(salary) AS max_sal
				FROM emps
				GROUP BY dept
				HAVING SUM(salary) >= ?
				ORDER BY sum_sal DESC`, 200)
			if err != nil {
				t.Fatalf("GROUP BY query: %v", err)
			}
			type aggRow struct {
				dept                   string
				cnt, bcnt, countries   int64
				sumSal, minSal, maxSal int64
				avgSal                 float64
			}
			var got []aggRow
			for rows.Next() {
				var r aggRow
				if err := rows.Scan(&r.dept, &r.cnt, &r.bcnt, &r.countries, &r.sumSal, &r.avgSal, &r.minSal, &r.maxSal); err != nil {
					t.Fatalf("scan agg: %v", err)
				}
				got = append(got, r)
			}
			_ = rows.Close()
			if len(got) != 2 {
				t.Fatalf("expected 2 groups, got %d: %+v", len(got), got)
			}
			if got[0].dept != "eng" || got[0].cnt != 3 || got[0].bcnt != 2 || got[0].countries != 2 || got[0].sumSal != 450 || got[0].minSal != 100 || got[0].maxSal != 200 || math.Abs(got[0].avgSal-150) > 1e-9 {
				t.Fatalf("unexpected eng group: %+v", got[0])
			}
			if got[1].dept != "sales" || got[1].cnt != 2 || got[1].bcnt != 2 || got[1].sumSal != 200 {
				t.Fatalf("unexpected sales group: %+v", got[1])
			}

			// 3b. Dotted paths, quoted dotted path, JSON-path ->/->>, JSON_EXTRACT,
			// scalar functions (COALESCE, NULLIF, LOWER, UPPER, LENGTH, ABS, ROUND, CAST, CASE),
			// WHERE predicates (BETWEEN, IN, NOT IN, IS NULL, LIKE, ILIKE, $1 params).
			var id, country1, country2, country3, lo, hi, tier string
			var length, bonusVal, casted int64
			var rounded float64
			var nullified stdsql.NullInt64
			err = db.QueryRow(`
				SELECT _id,
				       user.country,
				       doc->'user'->>'country',
				       JSON_EXTRACT(doc, '$.user.country'),
				       LOWER(name),
				       UPPER(dept),
				       LENGTH(name),
				       COALESCE(bonus, -1),
				       NULLIF(salary, 150),
				       ROUND(ABS(-12.345), 1),
				       CAST('42' AS BIGINT),
				       CASE WHEN salary >= 150 THEN 'senior' ELSE 'mid' END
				FROM emps
				WHERE salary BETWEEN $1 AND $2
				  AND dept IN ('eng', 'ops')
				  AND "user.country" NOT IN ('UK')
				  AND bonus IS NULL
				  AND name LIKE 'Car%'
				  AND name ILIKE 'carol'
				LIMIT 1`, 100, 200).Scan(
				&id, &country1, &country2, &country3, &lo, &hi, &length, &bonusVal, &nullified, &rounded, &casted, &tier,
			)
			if err != nil {
				t.Fatalf("scalar expression query: %v", err)
			}
			if id != "e3" || country1 != "CA" || country2 != "CA" || country3 != "CA" ||
				lo != "carol" || hi != "ENG" || length != 5 || bonusVal != -1 ||
				nullified.Valid || math.Abs(rounded-12.3) > 1e-9 || casted != 42 || tier != "senior" {
				t.Fatalf("unexpected scalar result: id=%s c=(%s,%s,%s) lo=%s hi=%s len=%d bonus=%d nullified=%+v round=%v cast=%d tier=%s",
					id, country1, country2, country3, lo, hi, length, bonusVal, nullified, rounded, casted, tier)
			}

			// 3c. SELECT * returns _id and valid JSON _doc across all formats.
			var starID, starDoc string
			if err := db.QueryRow(`SELECT * FROM emps WHERE _id = ?`, "e1").Scan(&starID, &starDoc); err != nil {
				t.Fatalf("SELECT *: %v", err)
			}
			if starID != "e1" {
				t.Fatalf("SELECT * _id = %q, want e1", starID)
			}
			var decoded map[string]any
			if err := json.Unmarshal([]byte(starDoc), &decoded); err != nil {
				t.Fatalf("SELECT * _doc is not valid JSON (%q): %v", starDoc, err)
			}
			if decoded["name"] != "Alice" {
				t.Fatalf("SELECT * decoded name = %v, want Alice", decoded["name"])
			}
			userObj, ok := decoded["user"].(map[string]any)
			if !ok || userObj["country"] != "US" {
				t.Fatalf("SELECT * decoded user = %#v (%T), want map with country=US (raw=%s)", decoded["user"], decoded["user"], starDoc)
			}

			// 3d. DISTINCT + ORDER BY NULLS FIRST / NULLS LAST + LIMIT / OFFSET.
			rows, err = db.Query(`SELECT DISTINCT dept FROM emps ORDER BY dept ASC LIMIT 1 OFFSET 1`)
			if err != nil {
				t.Fatalf("DISTINCT query: %v", err)
			}
			var d string
			if !rows.Next() {
				t.Fatalf("expected 1 row from DISTINCT LIMIT 1 OFFSET 1")
			}
			if err := rows.Scan(&d); err != nil {
				t.Fatalf("scan distinct: %v", err)
			}
			_ = rows.Close()
			if d != "sales" {
				t.Fatalf("expected 'sales', got %q", d)
			}

			// 3e. EXPLAIN SELECT for column-sidecars route check.
			if fc.name == "row-with-column-sidecars" {
				for _, q := range []string{
					`EXPLAIN SELECT dept, COUNT(*) FROM emps GROUP BY dept`,
					`EXPLAIN SELECT dept, MAX(salary) FROM emps GROUP BY dept`,
				} {
					var engine, route, idxs, preds, notes string
					if err := db.QueryRow(q).Scan(&engine, &route, &idxs, &preds, &notes); err != nil {
						t.Fatalf("EXPLAIN %q: %v", q, err)
					}
					if engine != string(collections.EngineHybrid) {
						t.Fatalf("expected engine %q for %q, got %q", collections.EngineHybrid, q, engine)
					}
					if route != string(query.RouteColumnSidecar) {
						t.Fatalf("expected route %q for %q, got %q (notes=%q)", query.RouteColumnSidecar, q, route, notes)
					}
				}
			}
		})
	}
}

// --- 4. UNNEST and INNER / LEFT JOIN ---

func TestSQLUnnestAndJoin(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "articles"}); err != nil {
		t.Fatalf("create articles: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "authors"}); err != nil {
		t.Fatalf("create authors: %v", err)
	}

	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`INSERT INTO authors (_id, name) VALUES ('a1', 'Alice'), ('a2', 'Bob')`); err != nil {
		t.Fatalf("insert authors: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO articles (_id, doc) VALUES
		('p1', '{"author_id":"a1","title":"Go SQL","tags":["go","sql"]}'),
		('p2', '{"author_id":"a2","title":"Vector AI","tags":["ai","go"]}'),
		('p3', '{"author_id":"a9","title":"Orphan","tags":["misc"]}')`); err != nil {
		t.Fatalf("insert articles: %v", err)
	}

	// UNNEST + GROUP BY.
	rows, err := db.Query(`
		SELECT tag, COUNT(*) AS cnt
		FROM articles CROSS JOIN UNNEST(tags) AS tag
		GROUP BY tag
		ORDER BY cnt DESC, tag ASC`)
	if err != nil {
		t.Fatalf("UNNEST query: %v", err)
	}
	var tags []string
	var cnts []int64
	for rows.Next() {
		var tag string
		var cnt int64
		if err := rows.Scan(&tag, &cnt); err != nil {
			t.Fatalf("scan unnest: %v", err)
		}
		tags = append(tags, tag)
		cnts = append(cnts, cnt)
	}
	_ = rows.Close()
	if len(tags) != 4 || tags[0] != "go" || cnts[0] != 2 {
		t.Fatalf("unexpected UNNEST result: tags=%v cnts=%v", tags, cnts)
	}

	// INNER JOIN.
	rows, err = db.Query(`
		SELECT p.title, a.name
		FROM articles AS p
		INNER JOIN authors AS a ON p.author_id = a._id
		ORDER BY p.title ASC`)
	if err != nil {
		t.Fatalf("INNER JOIN: %v", err)
	}
	var innerPairs []string
	for rows.Next() {
		var title, author string
		if err := rows.Scan(&title, &author); err != nil {
			t.Fatalf("scan inner join: %v", err)
		}
		innerPairs = append(innerPairs, title+":"+author)
	}
	_ = rows.Close()
	if len(innerPairs) != 2 || innerPairs[0] != "Go SQL:Alice" || innerPairs[1] != "Vector AI:Bob" {
		t.Fatalf("unexpected INNER JOIN rows: %v", innerPairs)
	}

	// LEFT JOIN preserves unmatched row with NULL author name.
	rows, err = db.Query(`
		SELECT p.title, a.name
		FROM articles AS p
		LEFT JOIN authors AS a ON p.author_id = a._id
		ORDER BY p.title ASC`)
	if err != nil {
		t.Fatalf("LEFT JOIN: %v", err)
	}
	var leftCount int
	var orphanNull bool
	for rows.Next() {
		var title string
		var author stdsql.NullString
		if err := rows.Scan(&title, &author); err != nil {
			t.Fatalf("scan left join: %v", err)
		}
		leftCount++
		if title == "Orphan" && !author.Valid {
			orphanNull = true
		}
	}
	_ = rows.Close()
	if leftCount != 3 || !orphanNull {
		t.Fatalf("expected 3 LEFT JOIN rows with NULL author for Orphan, got count=%d orphanNull=%v", leftCount, orphanNull)
	}
}

// --- 5. Hybrid AI: BM25F MATCH, 3-Route Filtered VECTOR_DISTANCE, Hybrid RRF, EXPLAIN ---

func TestSQLHybridAI(t *testing.T) {
	d, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	defer func() {
		_ = mgr.Close()
		_ = d.Close()
	}()

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "products",
		Indexes: []collections.IndexDefinition{
			{
				Name:      "idx_category",
				ValueType: collections.IndexValueBSONOrderedV2,
				Components: []collections.IndexComponent{
					{Field: "category", Direction: 1},
				},
			},
		},
	}); err != nil {
		t.Fatalf("create products: %v", err)
	}
	col, err := mgr.OpenCollection("products")
	if err != nil {
		t.Fatalf("open products: %v", err)
	}
	if _, _, err := col.CreateTextIndex(collections.TextIndexDefinition{
		Name:   "txt_desc",
		Fields: []collections.TextIndexField{{Field: "desc", Weight: 1.0}},
	}); err != nil {
		t.Fatalf("CreateTextIndex: %v", err)
	}
	if _, err := col.CreateVectorIndex(collections.VectorIndexDefinition{
		Name:       "vec_emb",
		Field:      "embedding",
		Dimensions: 4,
		Metric:     collections.VectorMetricCosine,
	}); err != nil {
		t.Fatalf("CreateVectorIndex: %v", err)
	}

	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	docs := []struct {
		id  string
		doc string
	}{
		{"p1", `{"category":"books","desc":"embedded database storage engine in go","embedding":[1.0,0.0,0.0,0.0]}`},
		{"p2", `{"category":"books","desc":"cooking recipes for beginners","embedding":[0.9,0.1,0.0,0.0]}`},
		{"p3", `{"category":"tools","desc":"embedded database vector search","embedding":[0.99,0.01,0.0,0.0]}`},
		{"p4", `{"category":"books","desc":"distributed systems consensus","embedding":[0.0,1.0,0.0,0.0]}`},
	}
	for _, doc := range docs {
		if _, err := db.Exec(`INSERT INTO products (_id, doc) VALUES (?, ?)`, doc.id, doc.doc); err != nil {
			t.Fatalf("insert %s: %v", doc.id, err)
		}
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}

	// 5a. BM25F MATCH + BM25_SCORE() + EXPLAIN.
	var engine, route, idxs, preds, notes string
	if err := db.QueryRow(`EXPLAIN SELECT _id, BM25_SCORE() AS score FROM products WHERE MATCH(desc, ?) LIMIT 3`, "embedded database").Scan(&engine, &route, &idxs, &preds, &notes); err != nil {
		t.Fatalf("EXPLAIN text: %v", err)
	}
	if route != string(query.RouteTextBM25F) {
		t.Fatalf("expected route %q, got %q", query.RouteTextBM25F, route)
	}

	rows, err := db.Query(`SELECT _id, BM25_SCORE() AS score FROM products WHERE MATCH(desc, ?) ORDER BY score DESC LIMIT 3`, "embedded database")
	if err != nil {
		t.Fatalf("MATCH query: %v", err)
	}
	var textIDs []string
	for rows.Next() {
		var id string
		var score float64
		if err := rows.Scan(&id, &score); err != nil {
			t.Fatalf("scan text: %v", err)
		}
		if score <= 0 {
			t.Fatalf("expected positive BM25 score for %s, got %f", id, score)
		}
		textIDs = append(textIDs, id)
	}
	_ = rows.Close()
	if len(textIDs) < 2 {
		t.Fatalf("expected at least 2 BM25 hits, got %v", textIDs)
	}

	// 5b. 3-route filtered VECTOR_DISTANCE with []float32 parameter directly!
	qVec := []float32{1.0, 0.0, 0.0, 0.0}
	if err := db.QueryRow(`EXPLAIN SELECT _id, VECTOR_DISTANCE(embedding, ?, 'cosine') AS dist FROM products WHERE category = ? ORDER BY dist ASC LIMIT 2`, qVec, "books").Scan(&engine, &route, &idxs, &preds, &notes); err != nil {
		t.Fatalf("EXPLAIN vector: %v", err)
	}
	if route != string(query.RouteVectorFilteredANN) {
		t.Fatalf("expected route %q, got %q", query.RouteVectorFilteredANN, route)
	}

	rows, err = db.Query(`SELECT _id, category, VECTOR_DISTANCE(embedding, ?) AS dist FROM products WHERE category = ? ORDER BY dist ASC LIMIT 2`, qVec, "books")
	if err != nil {
		t.Fatalf("VECTOR_DISTANCE filtered query: %v", err)
	}
	var vecIDs []string
	var prevDist float64 = -1
	for rows.Next() {
		var id, cat string
		var dist float64
		if err := rows.Scan(&id, &cat, &dist); err != nil {
			t.Fatalf("scan vector: %v", err)
		}
		if cat != "books" {
			t.Fatalf("filtered vector search leaked category %q", cat)
		}
		if prevDist >= 0 && dist < prevDist-1e-6 {
			t.Fatalf("distances not sorted ASC: %f < %f", dist, prevDist)
		}
		prevDist = dist
		vecIDs = append(vecIDs, id)
	}
	_ = rows.Close()
	if len(vecIDs) != 2 || vecIDs[0] != "p1" || vecIDs[1] != "p2" {
		t.Fatalf("expected [p1 p2] for filtered cosine vector search, got %v", vecIDs)
	}

	// 5c. Hybrid RRF combining MATCH + ORDER BY VECTOR_DISTANCE.
	if err := db.QueryRow(`EXPLAIN SELECT _id FROM products WHERE MATCH(desc, ?) ORDER BY VECTOR_DISTANCE(embedding, ?) LIMIT 3`, "embedded database", qVec).Scan(&engine, &route, &idxs, &preds, &notes); err != nil {
		t.Fatalf("EXPLAIN hybrid: %v", err)
	}
	if route != string(query.RouteHybridRRF) {
		t.Fatalf("expected route %q, got %q", query.RouteHybridRRF, route)
	}
}

// --- 6. Format-Aware DML (INSERT, UPDATE with FastPathSpliced > 0, DELETE) ---

func TestSQLDMLAllFormats(t *testing.T) {
	formats := []collections.DocumentFormat{
		collections.DocumentFormatJSON,
		collections.DocumentFormatTemplateV1,
		collections.DocumentFormatBSON,
	}

	for _, format := range formats {
		t.Run(string(format), func(t *testing.T) {
			mgr, cleanup := openTestManager(t)
			defer cleanup()

			if _, err := mgr.CreateCollection(&collections.CollectionMeta{
				Name: "items",
				Options: collections.CollectionOptions{
					DocumentFormat: format,
				},
			}); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}

			conn := tdbsql.NewConnector(mgr, tdbsql.WithDMLChunkSize(2))
			db := stdsql.OpenDB(conn)
			defer func() { _ = db.Close() }()

			// Multi-row INSERT (>=4 fields so template-v1 uses slotted TD1D fast-path).
			if _, err := db.Exec(`INSERT INTO items (_id, status, counter, opt, region) VALUES
				('i1', 'active', 10, 'keep', 'us'),
				('i2', 'active', 20, 'keep', 'eu'),
				('i3', 'draft', 30, 'keep', 'ap')`); err != nil {
				t.Fatalf("INSERT: %v", err)
			}

			// Point UPDATE by _id: $set + $inc (hits FastPathSpliced on template-v1).
			res, err := db.Exec(`UPDATE items SET status = ?, counter = counter + ? WHERE _id = ?`, "updated", 5, "i1")
			if err != nil {
				t.Fatalf("point UPDATE: %v", err)
			}
			if n, _ := res.RowsAffected(); n != 1 {
				t.Fatalf("expected 1 row updated, got %d", n)
			}

			if format == collections.DocumentFormatTemplateV1 {
				st := conn.UpdateStats()
				if st.TemplateV1PatchStats.FastPathSpliced <= 0 {
					t.Fatalf("expected FastPathSpliced > 0 on template-v1 UPDATE, got %+v", st.TemplateV1PatchStats)
				}
			}

			// Point UPDATE setting opt = NULL.
			if _, err := db.Exec(`UPDATE items SET opt = NULL WHERE _id = ?`, "i1"); err != nil {
				t.Fatalf("point UPDATE opt=NULL: %v", err)
			}

			// Verify updated row.
			var status string
			var counter int64
			var opt stdsql.NullString
			if err := db.QueryRow(`SELECT status, counter, opt FROM items WHERE _id = ?`, "i1").Scan(&status, &counter, &opt); err != nil {
				t.Fatalf("verify point update: %v", err)
			}
			if status != "updated" || counter != 15 || opt.Valid {
				t.Fatalf("unexpected row after point UPDATE: status=%q counter=%d opt=%+v", status, counter, opt)
			}

			// Top-level $set on BSON triggers BSONSetUsed > 0.
			if format == collections.DocumentFormatBSON {
				if _, err := db.Exec(`UPDATE items SET status = ? WHERE _id = ?`, "bson_fast", "i2"); err != nil {
					t.Fatalf("BSON top-level UPDATE: %v", err)
				}
				if conn.UpdateStats().BSONSetUsed <= 0 {
					t.Fatalf("expected BSONSetUsed > 0 on BSON top-level $set")
				}
			}

			// Query-wide chunked UPDATE.
			res, err = db.Exec(`UPDATE items SET counter = counter + 1 WHERE counter >= 15`)
			if err != nil {
				t.Fatalf("query-wide UPDATE: %v", err)
			}
			if n, _ := res.RowsAffected(); n != 3 {
				t.Fatalf("expected 3 rows updated, got %d", n)
			}

			// Fast _id DELETE.
			res, err = db.Exec(`DELETE FROM items WHERE _id = ?`, "i3")
			if err != nil {
				t.Fatalf("point DELETE: %v", err)
			}
			if n, _ := res.RowsAffected(); n != 1 {
				t.Fatalf("expected 1 row deleted, got %d", n)
			}

			// Query-wide DELETE.
			res, err = db.Exec(`DELETE FROM items WHERE counter > 16`)
			if err != nil {
				t.Fatalf("query-wide DELETE: %v", err)
			}
			if n, _ := res.RowsAffected(); n != 1 {
				t.Fatalf("expected 1 row deleted (i2), got %d", n)
			}

			var remaining int64
			if err := db.QueryRow(`SELECT COUNT(*) FROM items`).Scan(&remaining); err != nil {
				t.Fatalf("count remaining: %v", err)
			}
			if remaining != 1 {
				t.Fatalf("expected 1 remaining row, got %d", remaining)
			}
		})
	}
}

// --- 7. Command-WAL Reopen Recovery ---

func TestSQLCommandWALReopenRecovery(t *testing.T) {
	dir := t.TempDir()
	dsn := "file://" + dir + "?format=template-v1"

	// Session 1: INSERT, UPDATE, DELETE, then Close (durable WAL-on).
	db1, err := stdsql.Open("treedb", dsn)
	if err != nil {
		t.Fatalf("open db1: %v", err)
	}
	if _, err := db1.Exec(`INSERT INTO ledger (_id, account, balance) VALUES ('k1', 'alice', 100), ('k2', 'bob', 200), ('k3', 'carol', 300)`); err != nil {
		t.Fatalf("insert: %v", err)
	}
	if _, err := db1.Exec(`UPDATE ledger SET balance = balance + 50 WHERE _id = 'k1'`); err != nil {
		t.Fatalf("update: %v", err)
	}
	if _, err := db1.Exec(`DELETE FROM ledger WHERE _id = 'k3'`); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if err := db1.Close(); err != nil {
		t.Fatalf("close db1: %v", err)
	}

	// Session 2: Reopen from same directory and verify all mutations recovered!
	db2, err := stdsql.Open("treedb", dsn)
	if err != nil {
		t.Fatalf("open db2: %v", err)
	}
	defer func() { _ = db2.Close() }()

	var cnt, sum int64
	if err := db2.QueryRow(`SELECT COUNT(*), SUM(balance) FROM ledger`).Scan(&cnt, &sum); err != nil {
		t.Fatalf("query after reopen: %v", err)
	}
	if cnt != 2 || sum != 350 {
		t.Fatalf("after reopen: expected cnt=2 sum=350, got cnt=%d sum=%d", cnt, sum)
	}
}

// --- 8. DSN Lifecycle vs Borrowed CollectionManager ---

func TestSQLDSNLifecycleAndBorrowedManager(t *testing.T) {
	// 8a. Borrowed manager via OpenDB must NOT be closed when sql.DB.Close() is called.
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "docs"}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	db := tdbsql.OpenDB(mgr)
	if _, err := db.Exec(`INSERT INTO docs (_id, val) VALUES ('d1', 7)`); err != nil {
		t.Fatalf("insert: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("db.Close(): %v", err)
	}
	// Manager must still be open and usable!
	col, err := mgr.OpenCollection("docs")
	if err != nil {
		t.Fatalf("borrowed mgr was closed by sql.DB.Close(): %v", err)
	}
	raw, err := col.Get([]byte("d1"))
	if err != nil || len(raw) == 0 {
		t.Fatalf("expected readable doc from borrowed mgr after sql.DB.Close(), err=%v", err)
	}

	// 8b. Bare directory DSN opens and closes cleanly without leaking goroutines.
	dir := t.TempDir()
	dsnDB, err := stdsql.Open("treedb", dir)
	if err != nil {
		t.Fatalf("sql.Open bare dir: %v", err)
	}
	if _, err := dsnDB.Exec(`INSERT INTO notes (_id, text) VALUES ('n1', 'hello')`); err != nil {
		t.Fatalf("insert via bare DSN: %v", err)
	}
	var txt string
	if err := dsnDB.QueryRow(`SELECT text FROM notes WHERE _id = 'n1'`).Scan(&txt); err != nil {
		t.Fatalf("select via bare DSN: %v", err)
	}
	if txt != "hello" {
		t.Fatalf("expected 'hello', got %q", txt)
	}
	if err := dsnDB.Close(); err != nil {
		t.Fatalf("dsnDB.Close(): %v", err)
	}
}

// --- 9. Adversarial Review Regression Tests ---

func TestSQLNestedBSONUpdatePreservesSiblingsAndInc(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "profiles",
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatBSON,
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(
		`INSERT INTO profiles (_id, doc) VALUES (?, ?)`,
		"p1", `{"name":"Alice","user":{"country":"US","role":"admin","score":10}}`,
	); err != nil {
		t.Fatalf("insert bson doc: %v", err)
	}

	if _, err := db.Exec(
		`UPDATE profiles SET "user.score" = "user.score" + 5, "user.city" = 'NYC' WHERE _id = ?`,
		"p1",
	); err != nil {
		t.Fatalf("nested bson update: %v", err)
	}

	var name, country, role, city string
	var score int64
	if err := db.QueryRow(
		`SELECT name, "user.country", "user.role", "user.city", "user.score" FROM profiles WHERE _id = ?`,
		"p1",
	).Scan(&name, &country, &role, &city, &score); err != nil {
		t.Fatalf("select after nested bson update: %v", err)
	}
	if name != "Alice" || country != "US" || role != "admin" || city != "NYC" || score != 15 {
		t.Fatalf("unexpected nested bson fields: name=%q country=%q role=%q city=%q score=%d", name, country, role, city, score)
	}

	// Also verify nested unset preserves siblings.
	if _, err := db.Exec(`UPDATE profiles SET "user.role" = NULL WHERE _id = ?`, "p1"); err != nil {
		t.Fatalf("nested bson unset: %v", err)
	}
	var roleNull stdsql.NullString
	if err := db.QueryRow(
		`SELECT "user.country", "user.city", "user.score", "user.role" FROM profiles WHERE _id = ?`,
		"p1",
	).Scan(&country, &city, &score, &roleNull); err != nil {
		t.Fatalf("select after nested bson unset: %v", err)
	}
	if country != "US" || city != "NYC" || score != 15 || roleNull.Valid {
		t.Fatalf("unexpected fields after nested unset: country=%q city=%q score=%d role=%+v", country, city, score, roleNull)
	}
}

func TestSQLReadOnlyTxRejectsDML(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "items"}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`INSERT INTO items (_id, val) VALUES ('i1', 10)`); err != nil {
		t.Fatalf("seed insert: %v", err)
	}

	tx, err := db.BeginTx(context.Background(), &stdsql.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatalf("BeginTx ReadOnly: %v", err)
	}

	var val int64
	if err := tx.QueryRow(`SELECT val FROM items WHERE _id = 'i1'`).Scan(&val); err != nil || val != 10 {
		t.Fatalf("SELECT in read-only tx: val=%d err=%v", val, err)
	}

	for _, q := range []string{
		`INSERT INTO items (_id, val) VALUES ('i2', 20)`,
		`UPDATE items SET val = 99 WHERE _id = 'i1'`,
		`DELETE FROM items WHERE _id = 'i1'`,
	} {
		if _, err := tx.Exec(q); !errors.Is(err, tdbsql.ErrTransactionsUnsupported) {
			t.Fatalf("expected ErrTransactionsUnsupported for %q in read-only tx, got %v", q, err)
		}
	}

	if err := tx.Rollback(); err != nil {
		t.Fatalf("Rollback: %v", err)
	}

	// DML must work again after the read-only tx finishes.
	if _, err := db.Exec(`UPDATE items SET val = 42 WHERE _id = 'i1'`); err != nil {
		t.Fatalf("UPDATE after read-only tx rollback: %v", err)
	}
	if err := db.QueryRow(`SELECT val FROM items WHERE _id = 'i1'`).Scan(&val); err != nil || val != 42 {
		t.Fatalf("SELECT after update: val=%d err=%v", val, err)
	}
}

func TestSQLDMLPointIDPredicateSQL3VL(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "t"}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`INSERT INTO t (_id, v) VALUES ('a1', 1), ('b2', 2)`); err != nil {
		t.Fatalf("seed insert: %v", err)
	}

	// WHERE _id = NULL -> SQL 3VL UNKNOWN -> 0 rows, no error.
	res, err := db.Exec(`DELETE FROM t WHERE _id = NULL`)
	if err != nil {
		t.Fatalf("DELETE WHERE _id = NULL: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 0 {
		t.Fatalf("DELETE WHERE _id = NULL affected %d, want 0", n)
	}

	// WHERE _id = ? with nil -> SQL 3VL UNKNOWN -> 0 rows, no error.
	res, err = db.Exec(`DELETE FROM t WHERE _id = ?`, nil)
	if err != nil {
		t.Fatalf("DELETE WHERE _id = ? (nil): %v", err)
	}
	if n, _ := res.RowsAffected(); n != 0 {
		t.Fatalf("DELETE WHERE _id = ? (nil) affected %d, want 0", n)
	}

	// WHERE _id = LOWER('A1') -> falls back to query evaluation and matches 'a1'.
	res, err = db.Exec(`DELETE FROM t WHERE _id = LOWER('A1')`)
	if err != nil {
		t.Fatalf("DELETE WHERE _id = LOWER('A1'): %v", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("DELETE WHERE _id = LOWER('A1') affected %d, want 1", n)
	}

	var cnt int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM t`).Scan(&cnt); err != nil || cnt != 1 {
		t.Fatalf("remaining count = %d (err=%v), want 1", cnt, err)
	}
}

func TestSQLJoinSelectStarAfterForeignFields(t *testing.T) {
	for _, fmtOpt := range []collections.DocumentFormat{
		collections.DocumentFormatJSON,
		collections.DocumentFormatBSON,
	} {
		t.Run(string(fmtOpt), func(t *testing.T) {
			mgr, cleanup := openTestManager(t)
			defer cleanup()

			for _, name := range []string{"users", "orders"} {
				if _, err := mgr.CreateCollection(&collections.CollectionMeta{
					Name:    name,
					Options: collections.CollectionOptions{DocumentFormat: fmtOpt},
				}); err != nil {
					t.Fatalf("CreateCollection(%s): %v", name, err)
				}
			}
			db := tdbsql.OpenDB(mgr)
			defer func() { _ = db.Close() }()

			if _, err := db.Exec(`INSERT INTO users (_id, name, email) VALUES ('u1', 'Alice', 'alice@example.com')`); err != nil {
				t.Fatalf("insert user: %v", err)
			}
			if _, err := db.Exec(`INSERT INTO orders (_id, doc) VALUES ('o1', '{"uid":"u1","meta":{"region":"us-west"},"total":55}')`); err != nil {
				t.Fatalf("insert order: %v", err)
			}

			var uName, uEmail, oID, oDoc string
			if err := db.QueryRow(`SELECT u.name, u.email, * FROM orders o JOIN users u ON o.uid = u._id`).Scan(&uName, &uEmail, &oID, &oDoc); err != nil {
				t.Fatalf("SELECT u.name, u.email, * JOIN: %v", err)
			}
			if uName != "Alice" || uEmail != "alice@example.com" || oID != "o1" {
				t.Fatalf("unexpected join columns: name=%q email=%q id=%q", uName, uEmail, oID)
			}
			var decoded map[string]any
			if err := json.Unmarshal([]byte(oDoc), &decoded); err != nil {
				t.Fatalf("oDoc is not valid JSON (%q): %v", oDoc, err)
			}
			metaObj, ok := decoded["meta"].(map[string]any)
			if !ok || metaObj["region"] != "us-west" {
				t.Fatalf("unexpected oDoc meta: %#v (raw=%s)", decoded["meta"], oDoc)
			}
		})
	}
}

func TestSQLRejectsMixedParamStyles(t *testing.T) {
	for _, q := range []string{
		`SELECT * FROM t WHERE a = ? AND b = $1`,
		`SELECT * FROM t WHERE a = $1 AND b = ?`,
		`INSERT INTO t (_id, a, b) VALUES ('1', ?, $2)`,
		`UPDATE t SET a = ? WHERE _id = $1`,
		`DELETE FROM t WHERE a = $1 AND b = ?`,
	} {
		if _, err := tdbsql.ParseUncached(q); !errors.Is(err, tdbsql.ErrSyntax) {
			t.Fatalf("expected ErrSyntax for mixed param styles in %q, got %v", q, err)
		}
	}
}

func TestSQLVectorMetricValidationAndDuplicateSearchRejects(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "docs",
		TextIndexes: []collections.TextIndexDefinition{
			{Name: "txt_body", Fields: []collections.TextIndexField{{Field: "body", Weight: 1.0}}},
		},
		VectorIndexes: []collections.VectorIndexDefinition{
			{Name: "vec_cos", Field: "emb_cos", Metric: collections.VectorMetricCosine, Dimensions: 2, Strategy: collections.VectorIndexStrategyColumnGraph},
			{Name: "vec_l2", Field: "emb_l2", Metric: collections.VectorMetricL2, Dimensions: 2, Strategy: collections.VectorIndexStrategyColumnGraph},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`INSERT INTO docs (_id, doc) VALUES ('d1', '{"body":"hello world","emb_cos":[1,0],"emb_l2":[1,0]}')`); err != nil {
		t.Fatalf("insert: %v", err)
	}

	// Mismatched explicit metric must fail closed with ErrUnsupportedSQL.
	_, err := db.Query(`SELECT _id, VECTOR_DISTANCE(emb_cos, ?, 'l2') AS d FROM docs ORDER BY d ASC LIMIT 1`, []float32{1, 0})
	if !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("expected ErrUnsupportedSQL for mismatched vector metric, got %v", err)
	}

	// Matching L2 metric must succeed and return non-negative L2 distance (~0 for identical vector).
	var id string
	var dist float64
	if err := db.QueryRow(`SELECT _id, VECTOR_DISTANCE(emb_l2, ?, 'l2') AS d FROM docs ORDER BY d ASC LIMIT 1`, []float32{1, 0}).Scan(&id, &dist); err != nil {
		t.Fatalf("L2 VECTOR_DISTANCE query: %v", err)
	}
	if id != "d1" || math.Abs(dist) > 1e-5 {
		t.Fatalf("unexpected L2 result: id=%q dist=%v", id, dist)
	}

	// Duplicate MATCH predicates must fail closed.
	_, err = db.Query(`SELECT _id FROM docs WHERE MATCH(body, 'hello') AND MATCH(body, 'world')`)
	if !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("expected ErrUnsupportedSQL for duplicate MATCH, got %v", err)
	}

	// Conflicting VECTOR_DISTANCE calls must fail closed.
	_, err = db.Query(`SELECT VECTOR_DISTANCE(emb_cos, ?), VECTOR_DISTANCE(emb_cos, ?) FROM docs LIMIT 1`, []float32{1, 0}, []float32{0, 1})
	if !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("expected ErrUnsupportedSQL for conflicting VECTOR_DISTANCE, got %v", err)
	}
}

func TestSQLBacktickAndDoubleQuoteEscapes(t *testing.T) {
	stmt, err := tdbsql.ParseUncached("SELECT `a``b\"\"c`, \"x\"\"y``z\" FROM t")
	if err != nil {
		t.Fatalf("ParseUncached: %v", err)
	}
	sel := stmt.(*tdbsql.SelectStmt)
	c0 := sel.Select[0].Expr.(*tdbsql.IdentExpr).Path()
	c1 := sel.Select[1].Expr.(*tdbsql.IdentExpr).Path()
	if c0 != "a`b\"\"c" {
		t.Fatalf("backtick ident = %q, want %q", c0, "a`b\"\"c")
	}
	if c1 != "x\"y``z" {
		t.Fatalf("double-quote ident = %q, want %q", c1, "x\"y``z")
	}
}

func TestSQLUint64OverflowRejected(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "nums"}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`INSERT INTO nums (_id, v) VALUES ('n1', ?)`, uint64(math.MaxInt64)+1); err == nil {
		t.Fatalf("expected overflow error for uint64 > MaxInt64, got nil")
	}
	if _, err := db.Exec(`INSERT INTO nums (_id, v) VALUES ('n2', ?)`, uint(math.MaxInt64)+1); err == nil {
		t.Fatalf("expected overflow error for uint > MaxInt64, got nil")
	}
	// MaxInt64 itself must succeed.
	if _, err := db.Exec(`INSERT INTO nums (_id, v) VALUES ('n3', ?)`, uint64(math.MaxInt64)); err != nil {
		t.Fatalf("expected uint64(MaxInt64) to succeed, got %v", err)
	}
}

func TestSQLDuplicateInsertColumnsAndCanceledQueryCtx(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "dup"}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	for _, q := range []string{
		`INSERT INTO dup (_id, _id, a) VALUES ('1', '2', 3)`,
		`INSERT INTO dup (_id, a, a) VALUES ('1', 2, 3)`,
	} {
		if _, err := db.Exec(q); !errors.Is(err, tdbsql.ErrSyntax) {
			t.Fatalf("expected ErrSyntax for duplicate INSERT column in %q, got %v", q, err)
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := db.QueryContext(ctx, `EXPLAIN SELECT * FROM dup`); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled for canceled EXPLAIN query, got %v", err)
	}
}

func TestSQLReviewFixesRound1(t *testing.T) {
	t.Run("DistinctCaseAggregatesCanonicalKey", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "emps"}); err != nil {
			t.Fatalf("create: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		if _, err := db.Exec(`INSERT INTO emps (_id, dept, salary) VALUES ('e1', 'eng', 100), ('e2', 'sales', 200)`); err != nil {
			t.Fatalf("insert: %v", err)
		}
		var engSum, salesSum int64
		if err := db.QueryRow(`
			SELECT
				SUM(CASE WHEN dept = 'eng' THEN salary ELSE 0 END) AS eng_sum,
				SUM(CASE WHEN dept = 'sales' THEN salary ELSE 0 END) AS sales_sum
			FROM emps`).Scan(&engSum, &salesSum); err != nil {
			t.Fatalf("query: %v", err)
		}
		if engSum != 100 || salesSum != 200 {
			t.Fatalf("got (%d, %d), want (100, 200)", engSum, salesSum)
		}
	})

	t.Run("TemplateV1SelectStarClosesMaterializer", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "docs",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatTemplateV1},
		}); err != nil {
			t.Fatalf("create: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		if _, err := db.Exec(`INSERT INTO docs (_id, a, b, c, d) VALUES ('d1', 1, 2, 3, 4)`); err != nil {
			t.Fatalf("insert: %v", err)
		}
		rows, err := db.Query(`SELECT * FROM docs`)
		if err != nil {
			t.Fatalf("query: %v", err)
		}
		var id, doc string
		if !rows.Next() {
			t.Fatalf("expected 1 row")
		}
		if err := rows.Scan(&id, &doc); err != nil {
			t.Fatalf("scan: %v", err)
		}
		if err := rows.Close(); err != nil {
			t.Fatalf("close: %v", err)
		}
		if id != "d1" || doc == "" {
			t.Fatalf("unexpected row: id=%q doc=%q", id, doc)
		}
	})

	t.Run("ForeignWhereRejectedFailClosed", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		for _, name := range []string{"posts", "authors"} {
			if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: name}); err != nil {
				t.Fatalf("create %s: %v", name, err)
			}
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		_, err := db.Query(`SELECT a.name FROM posts p JOIN authors a ON p.uid = a._id WHERE a.age = 30`)
		if !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("expected ErrUnsupportedSQL for foreign-table WHERE, got %v", err)
		}
	})

	t.Run("JoinCollectsForeignFieldsFromExpressions", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		for _, name := range []string{"posts", "authors"} {
			if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: name}); err != nil {
				t.Fatalf("create %s: %v", name, err)
			}
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		if _, err := db.Exec(`INSERT INTO authors (_id, name, age) VALUES ('a1', 'Alice', -30)`); err != nil {
			t.Fatalf("insert author: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO posts (_id, uid, title) VALUES ('p1', 'a1', 'Hello')`); err != nil {
			t.Fatalf("insert post: %v", err)
		}
		var name string
		var absAge int64
		if err := db.QueryRow(`SELECT a.name, ABS(a.age) FROM posts p JOIN authors a ON p.uid = a._id`).Scan(&name, &absAge); err != nil {
			t.Fatalf("query: %v", err)
		}
		if name != "Alice" || absAge != 30 {
			t.Fatalf("got (%q, %d), want (Alice, 30)", name, absAge)
		}
	})

	t.Run("LimitZeroReturnsEmptyResult", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "emps"}); err != nil {
			t.Fatalf("create: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		if _, err := db.Exec(`INSERT INTO emps (_id, name) VALUES ('e1', 'Alice'), ('e2', 'Bob')`); err != nil {
			t.Fatalf("insert: %v", err)
		}
		// Literal LIMIT 0
		rows, err := db.Query(`SELECT _id FROM emps LIMIT 0`)
		if err != nil {
			t.Fatalf("limit 0 literal: %v", err)
		}
		if rows.Next() {
			t.Fatalf("expected 0 rows for LIMIT 0")
		}
		_ = rows.Close()

		// Bound parameter LIMIT ?
		rows2, err := db.Query(`SELECT _id FROM emps LIMIT ?`, 0)
		if err != nil {
			t.Fatalf("limit 0 param: %v", err)
		}
		if rows2.Next() {
			t.Fatalf("expected 0 rows for LIMIT ? (0)")
		}
		_ = rows2.Close()
	})
}

func TestSQLReviewFixesRound2(t *testing.T) {
	t.Run("RejectSumAndAvgDistinct", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "nums"}); err != nil {
			t.Fatalf("create: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		for _, q := range []string{
			`SELECT SUM(DISTINCT x) FROM nums`,
			`SELECT AVG(DISTINCT x) FROM nums`,
		} {
			_, err := db.Query(q)
			if !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
				t.Fatalf("query %q: expected ErrUnsupportedSQL, got %v", q, err)
			}
		}
	})

	t.Run("OrderByAliasedJoinedField", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		for _, name := range []string{"posts", "authors"} {
			if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: name}); err != nil {
				t.Fatalf("create %s: %v", name, err)
			}
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		if _, err := db.Exec(`INSERT INTO authors (_id, name) VALUES ('a1', 'Zoe'), ('a2', 'Alice')`); err != nil {
			t.Fatalf("insert authors: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO posts (_id, uid) VALUES ('p1', 'a1'), ('p2', 'a2')`); err != nil {
			t.Fatalf("insert posts: %v", err)
		}
		var first string
		if err := db.QueryRow(`SELECT a.name AS n FROM posts p JOIN authors a ON p.uid = a._id ORDER BY n ASC LIMIT 1`).Scan(&first); err != nil {
			t.Fatalf("query: %v", err)
		}
		if first != "Alice" {
			t.Fatalf("got %q, want Alice", first)
		}
	})

	t.Run("IncrementPreservesNull", func(t *testing.T) {
		for _, fmtOpt := range []collections.DocumentFormat{
			collections.DocumentFormatJSON,
			collections.DocumentFormatBSON,
		} {
			t.Run(string(fmtOpt), func(t *testing.T) {
				mgr, cleanup := openTestManager(t)
				defer cleanup()
				if _, err := mgr.CreateCollection(&collections.CollectionMeta{
					Name:    "emps",
					Options: collections.CollectionOptions{DocumentFormat: fmtOpt},
				}); err != nil {
					t.Fatalf("create: %v", err)
				}
				db := tdbsql.OpenDB(mgr)
				defer func() { _ = db.Close() }()

				if _, err := db.Exec(`INSERT INTO emps (_id, x) VALUES ('e1', NULL)`); err != nil {
					t.Fatalf("insert: %v", err)
				}
				if _, err := db.Exec(`UPDATE emps SET x = x + 1 WHERE _id = 'e1'`); err != nil {
					t.Fatalf("update: %v", err)
				}
				var x stdsql.NullInt64
				if err := db.QueryRow(`SELECT x FROM emps WHERE _id = 'e1'`).Scan(&x); err != nil {
					t.Fatalf("select: %v", err)
				}
				if x.Valid {
					t.Fatalf("expected NULL x after NULL + 1, got %d", x.Int64)
				}
			})
		}
	})
}

func TestSQLCodeRabbitFixes(t *testing.T) {
	t.Run("UnnestAliasWhereRejectedFailClosed", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "articles"}); err != nil {
			t.Fatalf("create: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		_, err := db.Query(`SELECT tag FROM articles CROSS JOIN UNNEST(tags) AS tag WHERE tag = 'go'`)
		if !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("expected ErrUnsupportedSQL for UNNEST alias WHERE, got %v", err)
		}
	})

	t.Run("JoinOnBothForeignRejected", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		for _, name := range []string{"posts", "authors"} {
			if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: name}); err != nil {
				t.Fatalf("create: %v", err)
			}
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		_, err := db.Query(`SELECT a.name FROM posts p JOIN authors a ON a.parent = a._id`)
		if !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("expected ErrUnsupportedSQL for both-foreign JOIN ON, got %v", err)
		}
	})

	t.Run("JSONTextArrowPreservesText", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "nums"}); err != nil {
			t.Fatalf("create: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		if _, err := db.Exec(`INSERT INTO nums (_id, doc) VALUES ('d1', '{"n":42}')`); err != nil {
			t.Fatalf("insert: %v", err)
		}
		var asText string
		if err := db.QueryRow(`SELECT doc->>'n' FROM nums WHERE _id = 'd1'`).Scan(&asText); err != nil {
			t.Fatalf("query ->>: %v", err)
		}
		if asText != "42" {
			t.Fatalf("got %q, want \"42\"", asText)
		}
	})

	t.Run("IntegerOverflowRejectedOnIncrement", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "ov"}); err != nil {
			t.Fatalf("create: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		if _, err := db.Exec(`INSERT INTO ov (_id, counter) VALUES ('c1', ?)`, int64(math.MaxInt64)); err != nil {
			t.Fatalf("insert: %v", err)
		}
		if _, err := db.Exec(`UPDATE ov SET counter = counter + 1 WHERE _id = 'c1'`); err == nil {
			t.Fatalf("expected integer overflow error on MaxInt64 + 1")
		}
	})

	t.Run("IntegerIDPredicateConsistentWithAndTrue", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "t"}); err != nil {
			t.Fatalf("create: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		if _, err := db.Exec(`INSERT INTO t (_id, v) VALUES ('7', 1)`); err != nil {
			t.Fatalf("insert: %v", err)
		}
		res1, err := db.Exec(`UPDATE t SET v = 2 WHERE _id = 7`)
		if err != nil {
			t.Fatalf("update _id = 7: %v", err)
		}
		n1, _ := res1.RowsAffected()
		res2, err := db.Exec(`UPDATE t SET v = 3 WHERE _id = 7 AND TRUE`)
		if err != nil {
			t.Fatalf("update _id = 7 AND TRUE: %v", err)
		}
		n2, _ := res2.RowsAffected()
		if n1 != n2 || n1 != 0 {
			t.Fatalf("expected consistent 0 rows affected for integer _id predicate, got n1=%d n2=%d", n1, n2)
		}
	})

	t.Run("BSONInsertRawJSONPreservesInt64Precision", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "big",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		}); err != nil {
			t.Fatalf("create: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		if _, err := db.Exec(`INSERT INTO big (_id, doc) VALUES ('b1', '{"n":9007199254740993}')`); err != nil {
			t.Fatalf("insert: %v", err)
		}
		var n int64
		if err := db.QueryRow(`SELECT n FROM big WHERE _id = 'b1'`).Scan(&n); err != nil {
			t.Fatalf("select: %v", err)
		}
		if n != 9007199254740993 {
			t.Fatalf("got %d, want 9007199254740993", n)
		}
		if _, err := db.Exec(`INSERT INTO big (_id, doc) VALUES ('b2', '{"n":99999999999999999999999999999}')`); err == nil {
			t.Fatalf("expected out-of-range integer error for BSON insert")
		}
	})

	t.Run("BeginTxRejectsUnsupportedIsolation", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		_, err := db.BeginTx(context.Background(), &stdsql.TxOptions{
			ReadOnly:  true,
			Isolation: stdsql.LevelReadUncommitted,
		})
		if !errors.Is(err, tdbsql.ErrTransactionsUnsupported) {
			t.Fatalf("expected ErrTransactionsUnsupported for LevelReadUncommitted, got %v", err)
		}
	})
}

func TestSQLReviewFixesRound3(t *testing.T) {
	t.Run("RejectRankedSearchInDMLWhere", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "docs",
			TextIndexes: []collections.TextIndexDefinition{
				{Name: "txt_body", Fields: []collections.TextIndexField{{Field: "body", Weight: 1.0}}},
			},
		}); err != nil {
			t.Fatalf("create: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		if _, err := db.Exec(`INSERT INTO docs (_id, body) VALUES ('d1', 'hello world')`); err != nil {
			t.Fatalf("insert: %v", err)
		}
		if _, err := db.Exec(`UPDATE docs SET body = 'world' WHERE MATCH(body, 'hello')`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("expected ErrUnsupportedSQL for UPDATE with MATCH, got %v", err)
		}
		if _, err := db.Exec(`DELETE FROM docs WHERE MATCH(body, 'hello')`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("expected ErrUnsupportedSQL for DELETE with MATCH, got %v", err)
		}
	})

	t.Run("DistinctComparesVisibleJoinedColumnsOnly", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		for _, name := range []string{"posts", "authors"} {
			if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: name}); err != nil {
				t.Fatalf("create %s: %v", name, err)
			}
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		if _, err := db.Exec(`INSERT INTO authors (_id, name, age) VALUES ('a1', 'Alice', 30), ('a2', 'Alice', 40)`); err != nil {
			t.Fatalf("insert authors: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO posts (_id, uid) VALUES ('p1', 'a1'), ('p2', 'a2')`); err != nil {
			t.Fatalf("insert posts: %v", err)
		}
		rows, err := db.Query(`SELECT DISTINCT a.name, CASE WHEN a.age > 0 THEN 1 ELSE 0 END FROM posts p JOIN authors a ON p.uid = a._id`)
		if err != nil {
			t.Fatalf("query distinct join: %v", err)
		}
		defer func() { _ = rows.Close() }()
		var count int
		for rows.Next() {
			var name string
			var flag int64
			if err := rows.Scan(&name, &flag); err != nil {
				t.Fatalf("scan: %v", err)
			}
			if name != "Alice" || flag != 1 {
				t.Fatalf("unexpected row: (%q, %d)", name, flag)
			}
			count++
		}
		if count != 1 {
			t.Fatalf("expected 1 distinct row, got %d", count)
		}
	})

	t.Run("JoinedForeignIDPopulatedFromMetadata", func(t *testing.T) {
		for _, fmtOpt := range []collections.DocumentFormat{
			collections.DocumentFormatJSON,
			collections.DocumentFormatTemplateV1,
		} {
			t.Run(string(fmtOpt), func(t *testing.T) {
				mgr, cleanup := openTestManager(t)
				defer cleanup()
				for _, name := range []string{"posts", "authors"} {
					if _, err := mgr.CreateCollection(&collections.CollectionMeta{
						Name:    name,
						Options: collections.CollectionOptions{DocumentFormat: fmtOpt},
					}); err != nil {
						t.Fatalf("create %s: %v", name, err)
					}
				}
				db := tdbsql.OpenDB(mgr)
				defer func() { _ = db.Close() }()

				if _, err := db.Exec(`INSERT INTO authors (_id, name) VALUES ('a1', 'Alice')`); err != nil {
					t.Fatalf("insert author: %v", err)
				}
				if _, err := db.Exec(`INSERT INTO posts (_id, uid) VALUES ('p1', 'a1')`); err != nil {
					t.Fatalf("insert post: %v", err)
				}
				var aid, name string
				if err := db.QueryRow(`SELECT a._id, a.name FROM posts p JOIN authors a ON p.uid = a._id`).Scan(&aid, &name); err != nil {
					t.Fatalf("query joined _id: %v", err)
				}
				if aid != "a1" || name != "Alice" {
					t.Fatalf("got (%q, %q), want (a1, Alice)", aid, name)
				}
			})
		}
	})
}

func TestSQLReviewFixesRound4(t *testing.T) {
	t.Run("GroupByMultipleSameFunctionExpressions", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "pts"}); err != nil {
			t.Fatalf("create: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		if _, err := db.Exec(`INSERT INTO pts (_id, x, y) VALUES ('p1', 1, 2), ('p2', 1, 3)`); err != nil {
			t.Fatalf("insert: %v", err)
		}
		rows, err := db.Query(`SELECT ABS(x), ABS(y), COUNT(*) FROM pts GROUP BY ABS(x), ABS(y) ORDER BY ABS(y) ASC`)
		if err != nil {
			t.Fatalf("query: %v", err)
		}
		defer func() { _ = rows.Close() }()
		type row struct{ ax, ay, cnt int64 }
		var got []row
		for rows.Next() {
			var r row
			if err := rows.Scan(&r.ax, &r.ay, &r.cnt); err != nil {
				t.Fatalf("scan: %v", err)
			}
			got = append(got, r)
		}
		if len(got) != 2 || got[0] != (row{1, 2, 1}) || got[1] != (row{1, 3, 1}) {
			t.Fatalf("got %+v, want [{1 2 1} {1 3 1}]", got)
		}
	})

	t.Run("TemplateV1IncrementPreservesNullAndMissing", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "tv1",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatTemplateV1},
		}); err != nil {
			t.Fatalf("create: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		if _, err := db.Exec(`INSERT INTO tv1 (_id, a, b, c, z) VALUES ('r1', 1, 2, 3, NULL), ('r2', 1, 2, 3, 10)`); err != nil {
			t.Fatalf("insert: %v", err)
		}
		// Point update on explicit NULL z -> remains NULL, no error.
		if _, err := db.Exec(`UPDATE tv1 SET z = z + 1 WHERE _id = 'r1'`); err != nil {
			t.Fatalf("point update NULL z: %v", err)
		}
		// Point update on missing field m -> remains missing/NULL, no error.
		if _, err := db.Exec(`UPDATE tv1 SET m = m + 1 WHERE _id = 'r1'`); err != nil {
			t.Fatalf("point update missing m: %v", err)
		}
		// Query-wide update on z across NULL and numeric rows.
		if _, err := db.Exec(`UPDATE tv1 SET z = z + 5 WHERE a = 1`); err != nil {
			t.Fatalf("query-wide update z: %v", err)
		}
		var z1, m1, z2 stdsql.NullInt64
		if err := db.QueryRow(`SELECT z, m FROM tv1 WHERE _id = 'r1'`).Scan(&z1, &m1); err != nil {
			t.Fatalf("select r1: %v", err)
		}
		if z1.Valid || m1.Valid {
			t.Fatalf("expected NULL z and missing m on r1, got z=%+v m=%+v", z1, m1)
		}
		// Verify stored TemplateV1 field presence: z remains explicit NULL, m remains missing.
		colTV1, err := mgr.OpenCollection("tv1")
		if err != nil {
			t.Fatalf("open tv1: %v", err)
		}
		rawR1, foundR1, err := colTV1.GetInto([]byte("r1"), nil)
		if err != nil || !foundR1 {
			t.Fatalf("get r1: found=%v err=%v", foundR1, err)
		}
		projTV1, err := colTV1.NewRowFieldProjector([]string{"z", "m"}, collections.RowFieldProjectorOptions{})
		if err != nil {
			t.Fatalf("projector: %v", err)
		}
		defer projTV1.Close()
		pv := make([]collections.ProjectedScalar, 2)
		if _, err := projTV1.Extract(rawR1, pv); err != nil {
			t.Fatalf("extract: %v", err)
		}
		if pv[0].Kind != collections.ProjectedScalarNull || pv[1].Kind != collections.ProjectedScalarMissing {
			t.Fatalf("expected z=Null and m=Missing in stored doc, got z=%v m=%v", pv[0].Kind, pv[1].Kind)
		}
		if err := db.QueryRow(`SELECT z FROM tv1 WHERE _id = 'r2'`).Scan(&z2); err != nil {
			t.Fatalf("select r2: %v", err)
		}
		if !z2.Valid || z2.Int64 != 15 {
			t.Fatalf("expected z=15 on r2, got %+v", z2)
		}
	})
}

func TestSQLReviewFixesRound5(t *testing.T) {
	t.Run("GroupByQualifiedCompoundExpression", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "t"}); err != nil {
			t.Fatalf("create: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		if _, err := db.Exec(`INSERT INTO t (_id, x) VALUES ('a', 1), ('b', 1)`); err != nil {
			t.Fatalf("insert: %v", err)
		}
		var ax, cnt int64
		if err := db.QueryRow(`SELECT ABS(t.x), COUNT(*) FROM t GROUP BY ABS(x)`).Scan(&ax, &cnt); err != nil {
			t.Fatalf("query: %v", err)
		}
		if ax != 1 || cnt != 2 {
			t.Fatalf("got (%d, %d), want (1, 2)", ax, cnt)
		}
	})

	t.Run("JSONExtractOnStructuredDocumentField", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "t"}); err != nil {
			t.Fatalf("create: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		if _, err := db.Exec(`INSERT INTO t (_id, doc) VALUES ('d1', '{"o":{"v":5}}'), ('d2', '{"o":{"v":9}}')`); err != nil {
			t.Fatalf("insert: %v", err)
		}
		rows, err := db.Query(`SELECT JSON_EXTRACT(o, '$.v') FROM t WHERE JSON_EXTRACT(o, '$.v') = 5`)
		if err != nil {
			t.Fatalf("query: %v", err)
		}
		defer func() { _ = rows.Close() }()
		var vals []int64
		for rows.Next() {
			var v int64
			if err := rows.Scan(&v); err != nil {
				t.Fatalf("scan: %v", err)
			}
			vals = append(vals, v)
		}
		if len(vals) != 1 || vals[0] != 5 {
			t.Fatalf("got %v, want [5]", vals)
		}
	})

	t.Run("TextArrowSerializesStructuredJSON", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "t"}); err != nil {
			t.Fatalf("create: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		if _, err := db.Exec(`INSERT INTO t (_id, doc) VALUES ('d1', '{"o":{"v":5},"arr":[10,20],"n":42}')`); err != nil {
			t.Fatalf("insert: %v", err)
		}
		var oText, arrText, nText string
		if err := db.QueryRow(`SELECT doc->>'o', doc->>'arr', doc->>'n' FROM t WHERE _id = 'd1'`).Scan(&oText, &arrText, &nText); err != nil {
			t.Fatalf("query: %v", err)
		}
		if oText != `{"v":5}` || arrText != `[10,20]` || nText != "42" {
			t.Fatalf("got (%q, %q, %q), want ({\\\"v\\\":5}, [10,20], 42)", oText, arrText, nText)
		}
	})

	t.Run("PositionalOrderByOrdinal", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "t"}); err != nil {
			t.Fatalf("create: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		if _, err := db.Exec(`INSERT INTO t (_id, v) VALUES ('a', 1), ('b', 2)`); err != nil {
			t.Fatalf("insert: %v", err)
		}
		var id string
		if err := db.QueryRow(`SELECT _id FROM t ORDER BY 1 DESC LIMIT 1`).Scan(&id); err != nil {
			t.Fatalf("query: %v", err)
		}
		if id != "b" {
			t.Fatalf("got %q, want b", id)
		}
		if _, err := db.Query(`SELECT _id FROM t ORDER BY 99 DESC`); !errors.Is(err, tdbsql.ErrSyntax) {
			t.Fatalf("expected ErrSyntax for out-of-range ORDER BY ordinal, got %v", err)
		}
	})
}

func TestSQLReviewFixesRound6(t *testing.T) {
	t.Run("RejectMinInt64SubtractionOverflow", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "t"}); err != nil {
			t.Fatalf("create: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		if _, err := db.Exec(`INSERT INTO t (_id, x) VALUES ('a', 1)`); err != nil {
			t.Fatalf("insert: %v", err)
		}
		if _, err := db.Exec(`UPDATE t SET x = x - ? WHERE _id = 'a'`, int64(math.MinInt64)); err == nil {
			t.Fatalf("expected integer overflow error for x - math.MinInt64")
		}
		var x int64
		if err := db.QueryRow(`SELECT x FROM t WHERE _id = 'a'`).Scan(&x); err != nil {
			t.Fatalf("select: %v", err)
		}
		if x != 1 {
			t.Fatalf("expected x to remain 1, got %d", x)
		}
	})

	t.Run("RejectAggregateWithRankedSearch", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "docs",
			TextIndexes: []collections.TextIndexDefinition{
				{Name: "txt_body", Fields: []collections.TextIndexField{{Field: "body", Weight: 1.0}}},
			},
		}); err != nil {
			t.Fatalf("create: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		_, err := db.Query(`SELECT COUNT(*) FROM docs WHERE MATCH(body, 'hello')`)
		if !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("expected ErrUnsupportedSQL for aggregate with MATCH, got %v", err)
		}
	})

	t.Run("RejectVectorDistanceProjectionInHybridQuery", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "docs",
			TextIndexes: []collections.TextIndexDefinition{
				{Name: "txt_body", Fields: []collections.TextIndexField{{Field: "body", Weight: 1.0}}},
			},
			VectorIndexes: []collections.VectorIndexDefinition{
				{Name: "vec_emb", Field: "emb", Dimensions: 2, Metric: collections.VectorMetricCosine},
			},
		}); err != nil {
			t.Fatalf("create: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		qVec := []float32{1, 0}
		_, err := db.Query(`SELECT _id, VECTOR_DISTANCE(emb, ?) FROM docs WHERE MATCH(body, 'hello') LIMIT 5`, qVec)
		if !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("expected ErrUnsupportedSQL for VECTOR_DISTANCE projection in hybrid query, got %v", err)
		}
	})
}

func TestSQLReviewFixesRound7(t *testing.T) {
	t.Run("RejectUnindexedResidualWhereWithVectorSearch", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "docs",
			VectorIndexes: []collections.VectorIndexDefinition{
				{Name: "vec_emb", Field: "emb", Dimensions: 2, Metric: collections.VectorMetricCosine},
			},
		}); err != nil {
			t.Fatalf("create: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		_, err := db.Query(`SELECT _id, VECTOR_DISTANCE(emb, ?) AS d FROM docs WHERE x = 1 ORDER BY d ASC LIMIT 1`, []float32{1, 0})
		if !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("expected ErrUnsupportedSQL for unindexed WHERE + VECTOR_DISTANCE, got %v", err)
		}
	})

	t.Run("OffsetWithoutLimitOnRankedSearch", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "docs",
			TextIndexes: []collections.TextIndexDefinition{
				{Name: "txt_body", Fields: []collections.TextIndexField{{Field: "body", Weight: 1.0}}},
			},
		}); err != nil {
			t.Fatalf("create: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		if _, err := db.Exec(`INSERT INTO docs (_id, body) VALUES ('d1', 'hello world'), ('d2', 'hello again')`); err != nil {
			t.Fatalf("insert: %v", err)
		}
		rows, err := db.Query(`SELECT _id FROM docs WHERE MATCH(body, 'hello') OFFSET 1`)
		if err != nil {
			t.Fatalf("query offset without limit: %v", err)
		}
		defer func() { _ = rows.Close() }()
		var ids []string
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				t.Fatalf("scan: %v", err)
			}
			ids = append(ids, id)
		}
		if len(ids) != 1 {
			t.Fatalf("expected 1 remaining doc for OFFSET 1 without LIMIT, got %v", ids)
		}
	})

	t.Run("RejectDescendingVectorDistanceOrder", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "docs",
			VectorIndexes: []collections.VectorIndexDefinition{
				{Name: "vec_emb", Field: "emb", Dimensions: 2, Metric: collections.VectorMetricCosine},
			},
		}); err != nil {
			t.Fatalf("create: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		for _, q := range []string{
			`SELECT _id, VECTOR_DISTANCE(emb, ?) AS d FROM docs ORDER BY d DESC LIMIT 1`,
			`SELECT _id, VECTOR_DISTANCE(emb, ?) FROM docs ORDER BY 2 DESC LIMIT 1`,
			`SELECT _id FROM docs ORDER BY VECTOR_DISTANCE(emb, ?) DESC LIMIT 1`,
		} {
			if _, err := db.Query(q, []float32{1, 0}); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
				t.Fatalf("query %q: expected ErrUnsupportedSQL for DESC vector distance, got %v", q, err)
			}
		}
	})

	t.Run("CodeRabbitRound2Hardening", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "t"}); err != nil {
			t.Fatalf("create: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		// Duplicate LIMIT / OFFSET rejected.
		if _, err := tdbsql.ParseUncached(`SELECT _id FROM t LIMIT 1 LIMIT 2`); !errors.Is(err, tdbsql.ErrSyntax) {
			t.Fatalf("expected ErrSyntax for duplicate LIMIT, got %v", err)
		}
		if _, err := tdbsql.ParseUncached(`SELECT _id FROM t OFFSET 1 OFFSET 2`); !errors.Is(err, tdbsql.ErrSyntax) {
			t.Fatalf("expected ErrSyntax for duplicate OFFSET, got %v", err)
		}
		// -9223372036854775808 preserved as int64.
		stmt, err := tdbsql.ParseUncached(`SELECT -9223372036854775808 FROM t`)
		if err != nil {
			t.Fatalf("parse min int64: %v", err)
		}
		sel := stmt.(*tdbsql.SelectStmt)
		lit, ok := sel.Select[0].Expr.(*tdbsql.LiteralExpr)
		if !ok || lit.Val.Kind != query.KindInt64 || lit.Val.I64 != math.MinInt64 {
			t.Fatalf("expected KindInt64 MinInt64, got %+v", sel.Select[0].Expr)
		}
		// Direct Exec argument-count mismatch rejected.
		if _, err := db.Exec(`INSERT INTO t (_id, v) VALUES (?, ?)`, "a", 1, "extra"); err == nil {
			t.Fatalf("expected argument count error on direct Exec")
		}
		// String-encoded JSON in JSON_EXTRACT works alongside structured object.
		if _, err := db.Exec(`INSERT INTO t (_id, payload) VALUES ('s1', '{"v":7}')`); err != nil {
			t.Fatalf("insert string payload: %v", err)
		}
		var v int64
		if err := db.QueryRow(`SELECT JSON_EXTRACT(payload, '$.v') FROM t WHERE _id = 's1'`).Scan(&v); err != nil || v != 7 {
			t.Fatalf("expected 7 from string JSON_EXTRACT, got v=%d err=%v", v, err)
		}
	})
}

func TestSQLReviewFixesRound8(t *testing.T) {
	t.Run("RejectScalarFilterWithMatch", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "docs",
			TextIndexes: []collections.TextIndexDefinition{
				{Name: "txt_body", Fields: []collections.TextIndexField{{Field: "body", Weight: 1.0}}},
			},
		}); err != nil {
			t.Fatalf("create: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		_, err := db.Query(`SELECT _id FROM docs WHERE MATCH(body, 'hello') AND x = 1 LIMIT 1`)
		if !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("expected ErrUnsupportedSQL for MATCH + scalar WHERE, got %v", err)
		}
	})

	t.Run("GroupByTextArrowKeyPreserved", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "docs"}); err != nil {
			t.Fatalf("create: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		if _, err := db.Exec(`INSERT INTO docs (_id, x) VALUES ('d1', 0), ('d2', 1)`); err != nil {
			t.Fatalf("insert: %v", err)
		}
		rows, err := db.Query(`SELECT doc->>'x', COUNT(*) FROM docs GROUP BY doc->>'x' ORDER BY 1 ASC`)
		if err != nil {
			t.Fatalf("query group by ->>: %v", err)
		}
		defer func() { _ = rows.Close() }()
		type row struct {
			x   string
			cnt int64
		}
		var got []row
		for rows.Next() {
			var r row
			if err := rows.Scan(&r.x, &r.cnt); err != nil {
				t.Fatalf("scan: %v", err)
			}
			got = append(got, r)
		}
		if len(got) != 2 || got[0] != (row{"0", 1}) || got[1] != (row{"1", 1}) {
			t.Fatalf("got %+v, want [{0 1} {1 1}]", got)
		}
	})
}

func TestSQLReviewFixesRound9(t *testing.T) {
	t.Run("RejectDistinctAndConflictingOrderByWithRankedSearch", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "docs",
			TextIndexes: []collections.TextIndexDefinition{
				{Name: "txt_body", Fields: []collections.TextIndexField{{Field: "body", Weight: 1.0}}},
			},
			VectorIndexes: []collections.VectorIndexDefinition{
				{Name: "vec_emb", Field: "emb", Dimensions: 2, Metric: collections.VectorMetricCosine},
			},
			Indexes: []collections.IndexDefinition{
				{
					Name:      "idx_abc",
					ValueType: collections.IndexValueBSONOrderedV2,
					Components: []collections.IndexComponent{
						{Field: "a", Direction: 1},
						{Field: "b", Direction: 1},
						{Field: "c", Direction: 1},
					},
				},
			},
		}); err != nil {
			t.Fatalf("create: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		// DISTINCT + MATCH rejected.
		if _, err := db.Query(`SELECT DISTINCT cat FROM docs WHERE MATCH(body, 'hello') LIMIT 2`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("expected ErrUnsupportedSQL for DISTINCT + MATCH, got %v", err)
		}
		// Conflicting scalar ORDER BY + MATCH rejected.
		if _, err := db.Query(`SELECT _id, x FROM docs WHERE MATCH(body, 'hello') ORDER BY x DESC LIMIT 1`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("expected ErrUnsupportedSQL for ORDER BY x DESC + MATCH, got %v", err)
		}
		// Non-prefix compound index field (a=1 AND c=3 on (a,b,c)) rejected with VECTOR_DISTANCE.
		if _, err := db.Query(`SELECT _id, VECTOR_DISTANCE(emb, ?) AS d FROM docs WHERE a = 1 AND c = 3 ORDER BY d ASC LIMIT 1`, []float32{1, 0}); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("expected ErrUnsupportedSQL for non-prefix compound filter + VECTOR_DISTANCE, got %v", err)
		}
		// Hybrid query with unindexed WHERE rejected.
		if _, err := db.Query(`SELECT _id FROM docs WHERE MATCH(body, 'hello') AND x = 1 ORDER BY VECTOR_DISTANCE(emb, ?) LIMIT 1`, []float32{1, 0}); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("expected ErrUnsupportedSQL for hybrid + scalar WHERE, got %v", err)
		}
	})
}

func TestSQLReviewFixesRound10(t *testing.T) {
	t.Run("RejectJoinAndUnnestWithRankedSearch", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "docs",
			TextIndexes: []collections.TextIndexDefinition{
				{Name: "txt_body", Fields: []collections.TextIndexField{{Field: "body", Weight: 1.0}}},
			},
		}); err != nil {
			t.Fatalf("create docs: %v", err)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "authors"}); err != nil {
			t.Fatalf("create authors: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		if _, err := db.Query(`SELECT a.name FROM docs d JOIN authors a ON d.uid = a._id WHERE MATCH(body, 'hello') LIMIT 1`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("expected ErrUnsupportedSQL for JOIN + MATCH, got %v", err)
		}
		if _, err := db.Query(`SELECT tag FROM docs CROSS JOIN UNNEST(tags) AS tag WHERE MATCH(body, 'hello') LIMIT 1`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("expected ErrUnsupportedSQL for UNNEST + MATCH, got %v", err)
		}
	})

	t.Run("GroupedJSONTargetPathExtraction", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "docs"}); err != nil {
			t.Fatalf("create: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		if _, err := db.Exec(`INSERT INTO docs (_id, doc) VALUES ('d1', '{"o":{"v":5}}'), ('d2', '{"o":{"v":6}}')`); err != nil {
			t.Fatalf("insert: %v", err)
		}
		rows, err := db.Query(`SELECT o->'v', COUNT(*) FROM docs GROUP BY o ORDER BY 1 ASC`)
		if err != nil {
			t.Fatalf("query grouped o->'v': %v", err)
		}
		defer func() { _ = rows.Close() }()
		type row struct{ v, cnt int64 }
		var got []row
		for rows.Next() {
			var r row
			if err := rows.Scan(&r.v, &r.cnt); err != nil {
				t.Fatalf("scan: %v", err)
			}
			got = append(got, r)
		}
		if len(got) != 2 || got[0] != (row{5, 1}) || got[1] != (row{6, 1}) {
			t.Fatalf("got %+v, want [{5 1} {6 1}]", got)
		}
	})
}

func TestSQLReviewFixesRound11(t *testing.T) {
	t.Run("PositionalGroupByOrdinal", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "docs"}); err != nil {
			t.Fatalf("create: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		if _, err := db.Exec(`INSERT INTO docs (_id, x) VALUES ('d1', 1), ('d2', 2)`); err != nil {
			t.Fatalf("insert: %v", err)
		}
		rows, err := db.Query(`SELECT x, COUNT(*) FROM docs GROUP BY 1 ORDER BY 1 ASC`)
		if err != nil {
			t.Fatalf("query group by 1: %v", err)
		}
		defer func() { _ = rows.Close() }()
		type row struct{ x, cnt int64 }
		var got []row
		for rows.Next() {
			var r row
			if err := rows.Scan(&r.x, &r.cnt); err != nil {
				t.Fatalf("scan: %v", err)
			}
			got = append(got, r)
		}
		if len(got) != 2 || got[0] != (row{1, 1}) || got[1] != (row{2, 1}) {
			t.Fatalf("got %+v, want [{1 1} {2 1}]", got)
		}
		if _, err := db.Query(`SELECT x, COUNT(*) FROM docs GROUP BY 2`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("expected ErrUnsupportedSQL for GROUP BY aggregate ordinal, got %v", err)
		}
	})

	t.Run("RejectJoinedTableUnnest", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		for _, name := range []string{"docs", "authors"} {
			if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: name}); err != nil {
				t.Fatalf("create %s: %v", name, err)
			}
		}
		docsCol, err := mgr.OpenCollection("docs")
		if err != nil {
			t.Fatalf("open docs: %v", err)
		}
		stmt, err := tdbsql.Parse(`SELECT a.name, tag FROM docs d JOIN authors a ON d.uid = a._id CROSS JOIN UNNEST(a.tags) AS tag`)
		if err != nil {
			t.Fatalf("parse: %v", err)
		}
		// Native compiler still rejects joined-table UNNEST; extended executor handles it.
		if _, err := tdbsql.CompileSelect(docsCol, mgr, stmt.(*tdbsql.SelectStmt), nil, query.QueryOptions{}); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("expected ErrUnsupportedSQL from native compiler for joined-table UNNEST, got %v", err)
		}
	})
}

func TestSQLReviewFixesRound12(t *testing.T) {
	t.Run("VectorParamPreservedAsNumericArrayInDML", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "docs",
			VectorIndexes: []collections.VectorIndexDefinition{
				{Name: "vec_emb", Field: "emb", Dimensions: 2, Metric: collections.VectorMetricCosine},
			},
		}); err != nil {
			t.Fatalf("create: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		if _, err := db.Exec(`INSERT INTO docs (_id, emb) VALUES (?, ?)`, "d1", []float32{1, 0}); err != nil {
			t.Fatalf("insert vec: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO docs (_id, emb) VALUES (?, ?)`, "d2", []float32{0, 1}); err != nil {
			t.Fatalf("insert vec 2: %v", err)
		}
		var id string
		var dist float64
		if err := db.QueryRow(`SELECT _id, VECTOR_DISTANCE(emb, ?) AS d FROM docs ORDER BY d ASC LIMIT 1`, []float32{1, 0}).Scan(&id, &dist); err != nil {
			t.Fatalf("vector search after SQL INSERT: %v", err)
		}
		if id != "d1" || dist > 1e-6 {
			t.Fatalf("got (%q, %v), want (d1, ~0)", id, dist)
		}
	})

	t.Run("GroupBySelectAliasResolved", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "docs"}); err != nil {
			t.Fatalf("create: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		if _, err := db.Exec(`INSERT INTO docs (_id, x) VALUES ('d1', 1), ('d2', 2)`); err != nil {
			t.Fatalf("insert: %v", err)
		}
		rows, err := db.Query(`SELECT x AS k, COUNT(*) FROM docs GROUP BY k ORDER BY k ASC`)
		if err != nil {
			t.Fatalf("query group by alias: %v", err)
		}
		defer func() { _ = rows.Close() }()
		type row struct{ k, cnt int64 }
		var got []row
		for rows.Next() {
			var r row
			if err := rows.Scan(&r.k, &r.cnt); err != nil {
				t.Fatalf("scan: %v", err)
			}
			got = append(got, r)
		}
		if len(got) != 2 || got[0] != (row{1, 1}) || got[1] != (row{2, 1}) {
			t.Fatalf("got %+v, want [{1 1} {2 1}]", got)
		}
	})
}

func TestSQLReviewFixesRound13(t *testing.T) {
	t.Run("SelfJoinPrimaryAliasPrecedence", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "t"}); err != nil {
			t.Fatalf("create: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		if _, err := db.Exec(`INSERT INTO t (_id, x, uid) VALUES ('a', 1, 'b'), ('b', 2, 'a')`); err != nil {
			t.Fatalf("insert: %v", err)
		}
		rows, err := db.Query(`SELECT t.x, m.x FROM t AS t JOIN t m ON t.uid = m._id ORDER BY t.x ASC`)
		if err != nil {
			t.Fatalf("self-join query: %v", err)
		}
		defer func() { _ = rows.Close() }()
		type pair struct{ lx, rx int64 }
		var got []pair
		for rows.Next() {
			var p pair
			if err := rows.Scan(&p.lx, &p.rx); err != nil {
				t.Fatalf("scan: %v", err)
			}
			got = append(got, p)
		}
		if len(got) != 2 || got[0] != (pair{1, 2}) || got[1] != (pair{2, 1}) {
			t.Fatalf("got %+v, want [{1 2} {2 1}]", got)
		}
	})
}

func TestSQLReviewFixesRound14(t *testing.T) {
	t.Run("RejectDuplicateBoundsOnIndexedFieldWithVectorSearch", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "docs",
			Indexes: []collections.IndexDefinition{
				{Name: "idx_x", Field: "x", ValueType: collections.IndexValueBSONOrderedV2},
			},
			VectorIndexes: []collections.VectorIndexDefinition{
				{Name: "vec_emb", Field: "emb", Dimensions: 2, Metric: collections.VectorMetricCosine},
			},
		}); err != nil {
			t.Fatalf("create: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		_, err := db.Query(`SELECT _id, VECTOR_DISTANCE(emb, ?) AS d FROM docs WHERE x >= 2 AND x >= 1 ORDER BY d ASC LIMIT 1`, []float32{1, 0})
		if !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("expected ErrUnsupportedSQL for duplicate lower bounds + VECTOR_DISTANCE, got %v", err)
		}
	})

	t.Run("HavingResolvesSelectAggregateAlias", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "docs"}); err != nil {
			t.Fatalf("create: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		if _, err := db.Exec(`INSERT INTO docs (_id, x) VALUES ('d1', 1), ('d2', 2)`); err != nil {
			t.Fatalf("insert: %v", err)
		}
		rows, err := db.Query(`SELECT SUM(x) AS s FROM docs GROUP BY x HAVING s > 1`)
		if err != nil {
			t.Fatalf("HAVING alias query: %v", err)
		}
		defer func() { _ = rows.Close() }()
		var got []int64
		for rows.Next() {
			var s int64
			if err := rows.Scan(&s); err != nil {
				t.Fatalf("scan: %v", err)
			}
			got = append(got, s)
		}
		if len(got) != 1 || got[0] != 2 {
			t.Fatalf("got %v, want [2]", got)
		}
	})
}

func TestSQLReviewFixesRound15(t *testing.T) {
	t.Run("SelfJoinForeignAliasMatchesTableNameInCompoundExpr", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "t"}); err != nil {
			t.Fatalf("create: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		if _, err := db.Exec(`INSERT INTO t (_id, x, uid) VALUES ('a', 1, 'b'), ('b', 2, 'a')`); err != nil {
			t.Fatalf("insert: %v", err)
		}
		rows, err := db.Query(`SELECT e.x, t.x, t.x + 0 FROM t e JOIN t t ON e.uid = t._id ORDER BY e.x ASC`)
		if err != nil {
			t.Fatalf("self-join compound expr query: %v", err)
		}
		defer func() { _ = rows.Close() }()
		type triple struct{ a, b, c int64 }
		var got []triple
		for rows.Next() {
			var r triple
			if err := rows.Scan(&r.a, &r.b, &r.c); err != nil {
				t.Fatalf("scan: %v", err)
			}
			got = append(got, r)
		}
		if len(got) != 2 || got[0] != (triple{1, 2, 2}) || got[1] != (triple{2, 1, 1}) {
			t.Fatalf("got %+v, want [{1 2 2} {2 1 1}]", got)
		}
	})
}

func TestSQLReviewFixesRound16(t *testing.T) {
	t.Run("BinaryIDParamExcludedFromPointFastPath", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "docs"}); err != nil {
			t.Fatalf("create: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		if _, err := db.Exec(`INSERT INTO docs (_id, x) VALUES ('a', 1)`); err != nil {
			t.Fatalf("insert: %v", err)
		}
		res, err := db.Exec(`UPDATE docs SET x = 99 WHERE _id = ?`, []byte("a"))
		if err != nil {
			t.Fatalf("update binary _id: %v", err)
		}
		if n, _ := res.RowsAffected(); n != 0 {
			t.Fatalf("expected 0 rows affected for []byte _id predicate, got %d", n)
		}
	})

	t.Run("DistinctTextArrowPreservesStructuredJSONObjects", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "docs"}); err != nil {
			t.Fatalf("create: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		if _, err := db.Exec(`INSERT INTO docs (_id, doc) VALUES ('d1', '{"o":{"v":5}}'), ('d2', '{"o":{"v":6}}'), ('d3', '{"o":{"v":5}}')`); err != nil {
			t.Fatalf("insert: %v", err)
		}
		rows, err := db.Query(`SELECT DISTINCT doc->>'o' FROM docs`)
		if err != nil {
			t.Fatalf("query distinct ->>: %v", err)
		}
		defer func() { _ = rows.Close() }()
		got := make(map[string]bool)
		var count int
		for rows.Next() {
			var s string
			if err := rows.Scan(&s); err != nil {
				t.Fatalf("scan: %v", err)
			}
			got[s] = true
			count++
		}
		if count != 2 || !got[`{"v":5}`] || !got[`{"v":6}`] {
			t.Fatalf("got count=%d set=%v, want 2 distinct JSON objects", count, got)
		}
	})

	t.Run("PreserveUnnestAliasMatchingTableName", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "docs"}); err != nil {
			t.Fatalf("create: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		if _, err := db.Exec(`INSERT INTO docs (_id, doc) VALUES ('d1', '{"x":1,"tags":[{"v":10}]}'), ('d2', '{"x":2,"tags":[{"v":20}]}')`); err != nil {
			t.Fatalf("insert: %v", err)
		}
		rows, err := db.Query(`SELECT d.x, docs.v FROM docs d CROSS JOIN UNNEST(tags) AS docs ORDER BY d.x ASC`)
		if err != nil {
			t.Fatalf("query unnest alias=table: %v", err)
		}
		defer func() { _ = rows.Close() }()
		type pair struct{ x, v int64 }
		var got []pair
		for rows.Next() {
			var p pair
			if err := rows.Scan(&p.x, &p.v); err != nil {
				t.Fatalf("scan: %v", err)
			}
			got = append(got, p)
		}
		if len(got) != 2 || got[0] != (pair{1, 10}) || got[1] != (pair{2, 20}) {
			t.Fatalf("got %+v, want [{1 10} {2 20}]", got)
		}
	})
}

func TestSQLReviewFixesRound17(t *testing.T) {
	t.Run("GroupByOrdinalDoesNotRewriteLiterals", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "nums"}); err != nil {
			t.Fatalf("create: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		if _, err := db.Exec(`INSERT INTO nums (_id, x) VALUES ('a', 10), ('b', 10), ('c', 20)`); err != nil {
			t.Fatalf("insert: %v", err)
		}
		var x, cnt, lit int64
		if err := db.QueryRow(`SELECT x, COUNT(*), 1 FROM nums GROUP BY 1 HAVING COUNT(*) > 1`).Scan(&x, &cnt, &lit); err != nil {
			t.Fatalf("query: %v", err)
		}
		if x != 10 || cnt != 2 || lit != 1 {
			t.Fatalf("got (%d, %d, %d), want (10, 2, 1)", x, cnt, lit)
		}
	})

	t.Run("DistinctTextArrowDeduplicatesCrossTypeScalars", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "docs"}); err != nil {
			t.Fatalf("create: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		if _, err := db.Exec(`INSERT INTO docs (_id, doc) VALUES ('d1', '{"x":1}'), ('d2', '{"x":"1"}'), ('d3', '{"x":2}')`); err != nil {
			t.Fatalf("insert: %v", err)
		}
		rows, err := db.Query(`SELECT DISTINCT doc->>'x' FROM docs ORDER BY 1 ASC`)
		if err != nil {
			t.Fatalf("query distinct ->>: %v", err)
		}
		defer func() { _ = rows.Close() }()
		var got []string
		for rows.Next() {
			var s string
			if err := rows.Scan(&s); err != nil {
				t.Fatalf("scan: %v", err)
			}
			got = append(got, s)
		}
		if len(got) != 2 || got[0] != "1" || got[1] != "2" {
			t.Fatalf("got %v, want [1 2]", got)
		}
	})

	t.Run("SelfJoinArrowAndAmbiguousOrderByAlias", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "t"}); err != nil {
			t.Fatalf("create: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		if _, err := db.Exec(`INSERT INTO t (_id, x, y, uid) VALUES ('a', 1, 9, 'b'), ('b', 2, 0, 'a')`); err != nil {
			t.Fatalf("insert: %v", err)
		}
		var ex, tx int64
		if err := db.QueryRow(`SELECT e->'x', t->'x' FROM t e JOIN t t ON e.uid = t._id WHERE e.x = 1`).Scan(&ex, &tx); err != nil {
			t.Fatalf("self-join arrow query: %v", err)
		}
		if ex != 1 || tx != 2 {
			t.Fatalf("got (%d, %d), want (1, 2)", ex, tx)
		}
		if _, err := db.Query(`SELECT x AS k, y AS k FROM t ORDER BY k LIMIT 1`); !errors.Is(err, tdbsql.ErrSyntax) {
			t.Fatalf("expected ErrSyntax for ambiguous ORDER BY alias, got %v", err)
		}
	})
}

func TestSQLReviewFixesRound18(t *testing.T) {
	t.Run("GroupByStructuredTextArrowPreservesDistinctObjects", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "docs"}); err != nil {
			t.Fatalf("create: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		if _, err := db.Exec(`INSERT INTO docs (_id, doc) VALUES ('d1', '{"o":{"v":5}}'), ('d2', '{"o":{"v":6}}'), ('d3', '{"o":{"v":5}}')`); err != nil {
			t.Fatalf("insert: %v", err)
		}
		rows, err := db.Query(`SELECT doc->>'o', COUNT(*) FROM docs GROUP BY doc->>'o'`)
		if err != nil {
			t.Fatalf("query group by structured ->>: %v", err)
		}
		defer func() { _ = rows.Close() }()
		got := make(map[string]int64)
		for rows.Next() {
			var s string
			var cnt int64
			if err := rows.Scan(&s, &cnt); err != nil {
				t.Fatalf("scan: %v", err)
			}
			got[s] = cnt
		}
		if len(got) != 2 || got[`{"v":5}`] != 2 || got[`{"v":6}`] != 1 {
			t.Fatalf("got %v, want map[{\"v\":5}:2 {\"v\":6}:1]", got)
		}
	})
}

func TestSQLReviewFixesRound19(t *testing.T) {
	t.Run("StructuredTextArrowInExpressionsAndPredicates", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "t"}); err != nil {
			t.Fatalf("create: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		if _, err := db.Exec(`INSERT INTO t (_id, doc) VALUES ('d1', '{"o":{"v":5}}'), ('d2', '{"o":{"v":6}}')`); err != nil {
			t.Fatalf("insert: %v", err)
		}
		var length int64
		if err := db.QueryRow(`SELECT LENGTH(doc->>'o') FROM t WHERE doc->>'o' = '{"v":5}'`).Scan(&length); err != nil {
			t.Fatalf("query LENGTH(doc->>'o'): %v", err)
		}
		if length != 7 {
			t.Fatalf("got length=%d, want 7", length)
		}
	})

	t.Run("RejectDottedJSONPathKey", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "t"}); err != nil {
			t.Fatalf("create: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		if _, err := db.Query(`SELECT doc->'a.b' FROM t`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("expected ErrUnsupportedSQL for dotted JSON key, got %v", err)
		}
	})
}

func TestSQLReviewFixesRound20(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "r20_docs"}); err != nil {
		t.Fatalf("create: %v", err)
	}
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`INSERT INTO r20_docs (_id, doc) VALUES ('1', '{"o":{"v":5,"nested":{"k":"hi"}},"payload":{"o":{"v":7}},"raw":"{\"x\":9}"}')`); err != nil {
		t.Fatalf("insert: %v", err)
	}

	var c1, c2, c3, c4, c5, c6 int64
	var c7, c8 string
	err := db.QueryRow(`SELECT JSON_EXTRACT(doc->'o', '$.v'), JSON_EXTRACT(payload->'o', '$.v'), JSON_EXTRACT(o, '$.v'), JSON_EXTRACT(COALESCE(o, o), '$.v'), (COALESCE(o, o))->'v', JSON_EXTRACT(raw, '$.x'), (COALESCE(o, o))->>'v', (COALESCE(o, o))->'nested'->>'k' FROM r20_docs`).Scan(&c1, &c2, &c3, &c4, &c5, &c6, &c7, &c8)
	if err != nil {
		t.Fatalf("QueryRow structured JSON extraction fallbacks: %v", err)
	}
	if c1 != 5 || c2 != 7 || c3 != 5 || c4 != 5 || c5 != 5 || c6 != 9 || c7 != "5" || c8 != "hi" {
		t.Fatalf("got (%d, %d, %d, %d, %d, %d, %q, %q), want (5, 7, 5, 5, 5, 9, \"5\", \"hi\")", c1, c2, c3, c4, c5, c6, c7, c8)
	}
}

func TestSQLReviewFixesRound21(t *testing.T) {
	t.Run("GroupedObjectPrefixDottedIdent", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "t"}); err != nil {
			t.Fatalf("create: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		if _, err := db.Exec(`INSERT INTO t (_id, doc) VALUES ('1', '{"o":{"v":5}}'), ('2', '{"o":{"v":6}}'), ('3', '{"o":{"v":5}}')`); err != nil {
			t.Fatalf("insert: %v", err)
		}

		rows, err := db.Query(`SELECT o.v, o->'v', COUNT(*) FROM t GROUP BY o HAVING o.v >= 5 ORDER BY o.v ASC`)
		if err != nil {
			t.Fatalf("query: %v", err)
		}
		defer func() { _ = rows.Close() }()

		type row struct{ a, b, cnt int64 }
		var got []row
		for rows.Next() {
			var r row
			if err := rows.Scan(&r.a, &r.b, &r.cnt); err != nil {
				t.Fatalf("scan: %v", err)
			}
			got = append(got, r)
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("rows err: %v", err)
		}
		want := []row{{5, 5, 2}, {6, 6, 1}}
		if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
			t.Fatalf("got %+v, want %+v", got, want)
		}
	})

	t.Run("StructuredArrayIndexJSONExtract", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "t"}); err != nil {
			t.Fatalf("create: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		if _, err := db.Exec(`INSERT INTO t (_id, doc) VALUES ('1', '{"arr":[10,20],"nested":{"items":[{"k":"first"},{"k":"second"}]}}')`); err != nil {
			t.Fatalf("insert: %v", err)
		}

		var a0, a1, lit0 int64
		var nestedK string
		err := db.QueryRow(`SELECT JSON_EXTRACT(arr, '$[0]'), JSON_EXTRACT(arr, '$[1]'), JSON_EXTRACT('[10,20]', '$[0]'), JSON_EXTRACT(nested, '$.items[1].k') FROM t WHERE JSON_EXTRACT(arr, '$[0]') = 10`).Scan(&a0, &a1, &lit0, &nestedK)
		if err != nil {
			t.Fatalf("query: %v", err)
		}
		if a0 != 10 || a1 != 20 || lit0 != 10 || nestedK != "second" {
			t.Fatalf("got (%d, %d, %d, %q), want (10, 20, 10, \"second\")", a0, a1, lit0, nestedK)
		}
	})
}

func TestSQLReviewFixesRound22(t *testing.T) {
	t.Run("WholeDocShorthandInJSONExtractFallback", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "t"}); err != nil {
			t.Fatalf("create: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		if _, err := db.Exec(`INSERT INTO t (_id, doc) VALUES ('1', '{"arr":[10,20]}')`); err != nil {
			t.Fatalf("insert: %v", err)
		}

		var a0, a1 int64
		var rootDoc string
		if err := db.QueryRow(`SELECT JSON_EXTRACT(doc, '$.arr[0]'), JSON_EXTRACT(t, '$.arr[1]'), JSON_EXTRACT(doc, '$') FROM t`).Scan(&a0, &a1, &rootDoc); err != nil {
			t.Fatalf("query: %v", err)
		}
		if a0 != 10 || a1 != 20 || rootDoc == "" {
			t.Fatalf("got (%d, %d, %q), want (10, 20, non-empty)", a0, a1, rootDoc)
		}
	})

	t.Run("PostGroupSelectAliasInJSONPathAndIdent", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "t"}); err != nil {
			t.Fatalf("create: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		if _, err := db.Exec(`INSERT INTO t (_id, doc) VALUES ('1', '{"o":{"v":5}}'), ('2', '{"o":{"v":6}}')`); err != nil {
			t.Fatalf("insert: %v", err)
		}

		rows, err := db.Query(`SELECT o AS k, COUNT(*) FROM t GROUP BY o HAVING k->'v' > 0 AND k.v > 0 AND JSON_EXTRACT(k, '$.v') > 0`)
		if err != nil {
			t.Fatalf("query: %v", err)
		}
		defer func() { _ = rows.Close() }()

		count := 0
		for rows.Next() {
			var k string
			var cnt int64
			if err := rows.Scan(&k, &cnt); err != nil {
				t.Fatalf("scan: %v", err)
			}
			count++
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("rows err: %v", err)
		}
		if count != 2 {
			t.Fatalf("got %d rows, want 2", count)
		}
	})
}

func TestSQLReviewFixesRound23(t *testing.T) {
	formats := []struct {
		name string
		fmt  collections.DocumentFormat
	}{
		{"json", collections.DocumentFormatJSON},
		{"template_v1", collections.DocumentFormatTemplateV1},
		{"bson", collections.DocumentFormatBSON},
	}
	for _, tc := range formats {
		t.Run(tc.name, func(t *testing.T) {
			mgr, cleanup := openTestManager(t)
			defer cleanup()
			if _, err := mgr.CreateCollection(&collections.CollectionMeta{
				Name: "t",
				Options: collections.CollectionOptions{
					DocumentFormat: tc.fmt,
				},
			}); err != nil {
				t.Fatalf("create: %v", err)
			}
			db := tdbsql.OpenDB(mgr)
			defer func() { _ = db.Close() }()

			if _, err := db.Exec(`INSERT INTO t (_id, doc) VALUES ('1', '{"arr":[10,20]}')`); err != nil {
				t.Fatalf("insert: %v", err)
			}

			var a0 int64
			var rootDoc string
			if err := db.QueryRow(`SELECT JSON_EXTRACT(doc, '$.arr[0]'), JSON_EXTRACT(doc, '$') FROM t WHERE JSON_EXTRACT(doc, '$.arr[0]') = 10`).Scan(&a0, &rootDoc); err != nil {
				t.Fatalf("query (%s): %v", tc.name, err)
			}
			if a0 != 10 || rootDoc == "" {
				t.Fatalf("%s: got (%d, %q), want (10, non-empty)", tc.name, a0, rootDoc)
			}
		})
	}
}

func TestSQLReviewFixesRound24(t *testing.T) {
	t.Run("GroupedPrefixInJSONOperatorTarget", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "t"}); err != nil {
			t.Fatalf("create: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		if _, err := db.Exec(`INSERT INTO t (_id, doc) VALUES ('1', '{"o":{"nested":{"v":5}}}'), ('2', '{"o":{"nested":{"v":6}}}')`); err != nil {
			t.Fatalf("insert: %v", err)
		}

		rows, err := db.Query(`SELECT o.nested.v, o.nested->'v', COUNT(*) FROM t GROUP BY o HAVING o.nested->'v' >= 5 ORDER BY o.nested.v ASC`)
		if err != nil {
			t.Fatalf("query: %v", err)
		}
		defer func() { _ = rows.Close() }()

		type row struct{ a, b, cnt int64 }
		var got []row
		for rows.Next() {
			var r row
			if err := rows.Scan(&r.a, &r.b, &r.cnt); err != nil {
				t.Fatalf("scan: %v", err)
			}
			got = append(got, r)
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("rows err: %v", err)
		}
		want := []row{{5, 5, 1}, {6, 6, 1}}
		if len(got) != 2 || got[0] != want[0] || got[1] != want[1] {
			t.Fatalf("got %+v, want %+v", got, want)
		}
	})

	t.Run("CoalesceDocInJSONExtractAcrossFormats", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			fmt  collections.DocumentFormat
		}{
			{"json", collections.DocumentFormatJSON},
			{"template_v1", collections.DocumentFormatTemplateV1},
			{"bson", collections.DocumentFormatBSON},
		} {
			t.Run(tc.name, func(t *testing.T) {
				mgr, cleanup := openTestManager(t)
				defer cleanup()
				if _, err := mgr.CreateCollection(&collections.CollectionMeta{
					Name:    "t",
					Options: collections.CollectionOptions{DocumentFormat: tc.fmt},
				}); err != nil {
					t.Fatalf("create: %v", err)
				}
				db := tdbsql.OpenDB(mgr)
				defer func() { _ = db.Close() }()

				if _, err := db.Exec(`INSERT INTO t (_id, doc) VALUES ('1', '{"o":{"nested":{"v":5}}}')`); err != nil {
					t.Fatalf("insert: %v", err)
				}
				var v int64
				if err := db.QueryRow(`SELECT JSON_EXTRACT(COALESCE(_doc, _doc), '$.o.nested.v') FROM t`).Scan(&v); err != nil {
					t.Fatalf("query (%s): %v", tc.name, err)
				}
				if v != 5 {
					t.Fatalf("%s: got %d, want 5", tc.name, v)
				}
			})
		}
	})
}

func TestSQLReviewFixesRound25(t *testing.T) {
	t.Run("TemplateV1GroupByDocJSONExtract", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "t",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatTemplateV1},
		}); err != nil {
			t.Fatalf("create: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		if _, err := db.Exec(`INSERT INTO t (_id, doc) VALUES ('1', '{"arr":[10,20]}'), ('2', '{"arr":[30,40]}')`); err != nil {
			t.Fatalf("insert: %v", err)
		}
		rows, err := db.Query(`SELECT JSON_EXTRACT(doc, '$.arr[0]') AS a0, COUNT(*) FROM t GROUP BY JSON_EXTRACT(doc, '$.arr[0]') ORDER BY a0 ASC`)
		if err != nil {
			t.Fatalf("query: %v", err)
		}
		defer func() { _ = rows.Close() }()

		type row struct{ a0, cnt int64 }
		var got []row
		for rows.Next() {
			var r row
			if err := rows.Scan(&r.a0, &r.cnt); err != nil {
				t.Fatalf("scan: %v", err)
			}
			got = append(got, r)
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("rows err: %v", err)
		}
		want := []row{{10, 1}, {30, 1}}
		if len(got) != 2 || got[0] != want[0] || got[1] != want[1] {
			t.Fatalf("got %+v, want %+v", got, want)
		}
	})

	t.Run("GroupByWholeDocJSONExtract", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "t"}); err != nil {
			t.Fatalf("create: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		if _, err := db.Exec(`INSERT INTO t (_id, doc) VALUES ('1', '{"arr":[10,20]}'), ('2', '{"arr":[30,40]}')`); err != nil {
			t.Fatalf("insert: %v", err)
		}
		rows, err := db.Query(`SELECT JSON_EXTRACT(_doc, '$.arr[0]') AS a0, COUNT(*) FROM t GROUP BY _doc ORDER BY a0 ASC`)
		if err != nil {
			t.Fatalf("query: %v", err)
		}
		defer func() { _ = rows.Close() }()

		type row struct{ a0, cnt int64 }
		var got []row
		for rows.Next() {
			var r row
			if err := rows.Scan(&r.a0, &r.cnt); err != nil {
				t.Fatalf("scan: %v", err)
			}
			got = append(got, r)
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("rows err: %v", err)
		}
		want := []row{{10, 1}, {30, 1}}
		if len(got) != 2 || got[0] != want[0] || got[1] != want[1] {
			t.Fatalf("got %+v, want %+v", got, want)
		}
	})
}

func TestSQLReviewFixesRound26(t *testing.T) {
	for _, tc := range []struct {
		name string
		fmt  collections.DocumentFormat
	}{
		{"json", collections.DocumentFormatJSON},
		{"template_v1", collections.DocumentFormatTemplateV1},
		{"bson", collections.DocumentFormatBSON},
	} {
		t.Run("GroupByDoc_"+tc.name, func(t *testing.T) {
			mgr, cleanup := openTestManager(t)
			defer cleanup()
			if _, err := mgr.CreateCollection(&collections.CollectionMeta{
				Name:    "t",
				Options: collections.CollectionOptions{DocumentFormat: tc.fmt},
			}); err != nil {
				t.Fatalf("create: %v", err)
			}
			db := tdbsql.OpenDB(mgr)
			defer func() { _ = db.Close() }()

			if _, err := db.Exec(`INSERT INTO t (_id, doc) VALUES ('1', '{"x":2,"arr":[10,20]}'), ('2', '{"x":1,"arr":[30,40]}')`); err != nil {
				t.Fatalf("insert: %v", err)
			}

			rows, err := db.Query(`SELECT JSON_EXTRACT(_doc, '$.arr[0]') AS a0, COUNT(*) FROM t GROUP BY _doc ORDER BY a0 ASC`)
			if err != nil {
				t.Fatalf("group query (%s): %v", tc.name, err)
			}
			defer func() { _ = rows.Close() }()
			type row struct{ a0, cnt int64 }
			var got []row
			for rows.Next() {
				var r row
				if err := rows.Scan(&r.a0, &r.cnt); err != nil {
					t.Fatalf("scan: %v", err)
				}
				got = append(got, r)
			}
			want := []row{{10, 1}, {30, 1}}
			if len(got) != 2 || got[0] != want[0] || got[1] != want[1] {
				t.Fatalf("%s group got %+v, want %+v", tc.name, got, want)
			}

			var topA0 int64
			if err := db.QueryRow(`SELECT JSON_EXTRACT(_doc, '$.arr[0]') FROM t ORDER BY x ASC LIMIT 1`).Scan(&topA0); err != nil {
				t.Fatalf("top-n query (%s): %v", tc.name, err)
			}
			if topA0 != 30 {
				t.Fatalf("%s top-n got %d, want 30", tc.name, topA0)
			}
		})
	}
}

func TestSQLReviewFixesRound27(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "t"}); err != nil {
		t.Fatalf("create: %v", err)
	}
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`INSERT INTO t (_id, x, uid) VALUES ('a', 1, 'b'), ('b', 2, 'a')`); err != nil {
		t.Fatalf("insert: %v", err)
	}

	rows, err := db.Query(`SELECT e.x, doc.x, doc->'x', JSON_EXTRACT(doc, '$.x') FROM t e JOIN t doc ON e.uid = doc._id ORDER BY e.x ASC`)
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	defer func() { _ = rows.Close() }()

	type row struct{ a, b, c, d int64 }
	var got []row
	for rows.Next() {
		var r row
		if err := rows.Scan(&r.a, &r.b, &r.c, &r.d); err != nil {
			t.Fatalf("scan: %v", err)
		}
		got = append(got, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows err: %v", err)
	}
	want := []row{{1, 2, 2, 2}, {2, 1, 1, 1}}
	if len(got) != 2 || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}

func TestSQLReviewFixesRound28(t *testing.T) {
	t.Run("UnnestAliasPrecedenceOverDocShorthand", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "t"}); err != nil {
			t.Fatalf("create: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		if _, err := db.Exec(`INSERT INTO t (_id, doc) VALUES ('1', '{"x":1,"tags":[{"x":10}]}')`); err != nil {
			t.Fatalf("insert: %v", err)
		}
		var a, b, c int64
		if err := db.QueryRow(`SELECT doc.x, doc->'x', JSON_EXTRACT(doc, '$.x') FROM t d CROSS JOIN UNNEST(tags) AS doc`).Scan(&a, &b, &c); err != nil {
			t.Fatalf("query: %v", err)
		}
		if a != 10 || b != 10 || c != 10 {
			t.Fatalf("got (%d, %d, %d), want (10, 10, 10)", a, b, c)
		}
	})

	t.Run("PreserveIntermediateTextInJSONOperatorChain", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "t"}); err != nil {
			t.Fatalf("create: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		if _, err := db.Exec(`INSERT INTO t (_id, doc) VALUES ('1', '{"s":"{\"v\":6}"}')`); err != nil {
			t.Fatalf("insert: %v", err)
		}
		var a, b int64
		if err := db.QueryRow(`SELECT doc->>'s'->'v', (doc->>'s')->'v' FROM t`).Scan(&a, &b); err != nil {
			t.Fatalf("query: %v", err)
		}
		if a != 6 || b != 6 {
			t.Fatalf("got (%d, %d), want (6, 6)", a, b)
		}
	})
}

func TestSQLReviewFixesRound29(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "docs"}); err != nil {
		t.Fatalf("create docs: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "authors"}); err != nil {
		t.Fatalf("create authors: %v", err)
	}
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`INSERT INTO authors (_id, x) VALUES ('a1', 10), ('a2', 20)`); err != nil {
		t.Fatalf("insert authors: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO docs (_id, uid) VALUES ('d1', 'a1'), ('d2', 'a2')`); err != nil {
		t.Fatalf("insert docs: %v", err)
	}

	rows, err := db.Query(`SELECT authors.x, authors.x + 0, COUNT(*) FROM docs d JOIN authors a ON d.uid = a._id GROUP BY authors.x ORDER BY authors.x ASC`)
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	defer func() { _ = rows.Close() }()

	type row struct{ a, b, cnt int64 }
	var got []row
	for rows.Next() {
		var r row
		if err := rows.Scan(&r.a, &r.b, &r.cnt); err != nil {
			t.Fatalf("scan: %v", err)
		}
		got = append(got, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows err: %v", err)
	}
	want := []row{{10, 10, 1}, {20, 20, 1}}
	if len(got) != 2 || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}

func TestSQLReviewFixesRound30(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "t"}); err != nil {
		t.Fatalf("create: %v", err)
	}
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`INSERT INTO t (_id, doc) VALUES ('1', '{"x":1,"flag":true}')`); err != nil {
		t.Fatalf("insert: %v", err)
	}
	var a, b int64
	var fl bool
	if err := db.QueryRow(`SELECT JSON_EXTRACT(doc->'x', '$'), JSON_EXTRACT('1', '$'), JSON_EXTRACT(doc->'flag', '$') FROM t WHERE JSON_EXTRACT(doc->'x', '$') = 1`).Scan(&a, &b, &fl); err != nil {
		t.Fatalf("query: %v", err)
	}
	if a != 1 || b != 1 || !fl {
		t.Fatalf("got (%d, %d, %v), want (1, 1, true)", a, b, fl)
	}
}

func TestSQLReviewFixesRound31(t *testing.T) {
	for _, tc := range []struct {
		name string
		fmt  collections.DocumentFormat
	}{
		{"json", collections.DocumentFormatJSON},
		{"template_v1", collections.DocumentFormatTemplateV1},
		{"bson", collections.DocumentFormatBSON},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mgr, cleanup := openTestManager(t)
			defer cleanup()
			if _, err := mgr.CreateCollection(&collections.CollectionMeta{
				Name:    "t",
				Options: collections.CollectionOptions{DocumentFormat: tc.fmt},
			}); err != nil {
				t.Fatalf("create: %v", err)
			}
			db := tdbsql.OpenDB(mgr)
			defer func() { _ = db.Close() }()

			if _, err := db.Exec(`INSERT INTO t (_id, doc) VALUES ('1', '{"x":1}')`); err != nil {
				t.Fatalf("insert: %v", err)
			}
			var a, b, cnt int64
			if err := db.QueryRow(`SELECT _doc->'x', JSON_EXTRACT(_doc, '$.x'), COUNT(*) FROM t GROUP BY _doc HAVING _doc->'x' = 1`).Scan(&a, &b, &cnt); err != nil {
				t.Fatalf("query (%s): %v", tc.name, err)
			}
			if a != 1 || b != 1 || cnt != 1 {
				t.Fatalf("%s: got (%d, %d, %d), want (1, 1, 1)", tc.name, a, b, cnt)
			}
		})
	}
}

func TestSQLReviewFixesRound32(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "t"}); err != nil {
		t.Fatalf("create: %v", err)
	}
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`INSERT INTO t (_id, doc) VALUES ('1', '{"s":"{\"v\":6}"}')`); err != nil {
		t.Fatalf("insert: %v", err)
	}
	var a, b, c int64
	if err := db.QueryRow(`SELECT s->'v', COALESCE(s, s)->'v', JSON_EXTRACT(s, '$.v') FROM t WHERE s->'v' = 6`).Scan(&a, &b, &c); err != nil {
		t.Fatalf("query: %v", err)
	}
	if a != 6 || b != 6 || c != 6 {
		t.Fatalf("got (%d, %d, %d), want (6, 6, 6)", a, b, c)
	}
}

func TestSQLReviewFixesRound33(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "docs"}); err != nil {
		t.Fatalf("create docs: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "authors"}); err != nil {
		t.Fatalf("create authors: %v", err)
	}
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`INSERT INTO authors (_id, s) VALUES ('a1', '{"v":6}')`); err != nil {
		t.Fatalf("insert authors: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO docs (_id, uid) VALUES ('d1', 'a1')`); err != nil {
		t.Fatalf("insert docs: %v", err)
	}
	var v int64
	if err := db.QueryRow(`SELECT a.s->'v' FROM docs d JOIN authors a ON d.uid = a._id`).Scan(&v); err != nil {
		t.Fatalf("query: %v", err)
	}
	if v != 6 {
		t.Fatalf("got %d, want 6", v)
	}
}

func TestSQLReviewFixesRound34(t *testing.T) {
	// 1. Grouped string-encoded JSON target with -> and HAVING must use JSON-aware fallback.
	t.Run("GroupedStringJSONTarget", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "r34_grp"}); err != nil {
			t.Fatalf("create: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		if _, err := db.Exec(`INSERT INTO r34_grp (_id, s) VALUES ('1', '{"v":6}')`); err != nil {
			t.Fatalf("insert: %v", err)
		}
		var arrowVal, extVal, cnt int64
		if err := db.QueryRow(`SELECT s->'v', JSON_EXTRACT(s, '$.v'), COUNT(*) FROM r34_grp GROUP BY s HAVING s->'v' = 6`).Scan(&arrowVal, &extVal, &cnt); err != nil {
			t.Fatalf("query: %v", err)
		}
		if arrowVal != 6 || extVal != 6 || cnt != 1 {
			t.Fatalf("got (%d, %d, %d), want (6, 6, 1)", arrowVal, extVal, cnt)
		}
	})

	// 2. Raw BSON document whose length low byte is 0x7b ('{', e.g., 123 bytes) must insert as BSON, not JSON.
	t.Run("InsertRawBSONLength0x7B", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "r34_bson",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		}); err != nil {
			t.Fatalf("create: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		rawBSON, err := bson.Marshal(bson.D{{Key: "s", Value: strings.Repeat("a", 110)}})
		if err != nil {
			t.Fatalf("bson.Marshal: %v", err)
		}
		if len(rawBSON) != 123 || rawBSON[0] != '{' {
			t.Fatalf("expected 123-byte BSON starting with 0x7b, got len=%d first=0x%x", len(rawBSON), rawBSON[0])
		}
		if _, err := db.Exec(`INSERT INTO r34_bson (_id, doc) VALUES (?, ?)`, "b1", rawBSON); err != nil {
			t.Fatalf("INSERT 123-byte BSON failed: %v", err)
		}
		var got string
		if err := db.QueryRow(`SELECT s FROM r34_bson WHERE _id = 'b1'`).Scan(&got); err != nil {
			t.Fatalf("SELECT: %v", err)
		}
		if got != strings.Repeat("a", 110) {
			t.Fatalf("got len=%d, want 110", len(got))
		}
	})
}

func TestSQLReviewFixesRound35(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "r35_bson_oid",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
	}); err != nil {
		t.Fatalf("create: %v", err)
	}
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	oid := bson.NewObjectID()
	rawBSON, err := bson.Marshal(bson.D{{Key: "oid", Value: oid}, {Key: "name", Value: "alice"}})
	if err != nil {
		t.Fatalf("bson.Marshal: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO r35_bson_oid (_id, doc) VALUES (?, ?)`, "o1", rawBSON); err != nil {
		t.Fatalf("INSERT: %v", err)
	}
	var id, doc string
	if err := db.QueryRow(`SELECT * FROM r35_bson_oid WHERE _id = 'o1'`).Scan(&id, &doc); err != nil {
		t.Fatalf("SELECT *: %v", err)
	}
	if !strings.Contains(doc, oid.Hex()) {
		t.Fatalf("expected _doc to preserve ObjectID hex %q, got %s", oid.Hex(), doc)
	}
	if strings.Contains(doc, `"oid":null`) || strings.Contains(doc, `"oid": null`) {
		t.Fatalf("_doc lost ObjectID to null: %s", doc)
	}
}

func TestSQLReviewFixesRound36(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "r36_gb"}); err != nil {
		t.Fatalf("create: %v", err)
	}
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`INSERT INTO r36_gb (_id, x, y) VALUES ('1', 1, 10)`); err != nil {
		t.Fatalf("insert 1: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO r36_gb (_id, x, y) VALUES ('2', 1, 20)`); err != nil {
		t.Fatalf("insert 2: %v", err)
	}

	rows, err := db.Query(`SELECT x AS y, y AS z, COUNT(*) FROM r36_gb GROUP BY x, y ORDER BY z ASC`)
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	defer rows.Close()

	type row struct{ y, z, cnt int64 }
	var got []row
	for rows.Next() {
		var r row
		if err := rows.Scan(&r.y, &r.z, &r.cnt); err != nil {
			t.Fatalf("scan: %v", err)
		}
		got = append(got, r)
	}
	if len(got) != 2 || got[0] != (row{1, 10, 1}) || got[1] != (row{1, 20, 1}) {
		t.Fatalf("got %+v, want [{1 10 1} {1 20 1}]", got)
	}
}

func TestSQLReviewFixesRound37(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "r37_agg"}); err != nil {
		t.Fatalf("create: %v", err)
	}
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`INSERT INTO r37_agg (_id, s) VALUES ('1', '{"v":6}')`); err != nil {
		t.Fatalf("insert 1: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO r37_agg (_id, s) VALUES ('2', '{"v":2}')`); err != nil {
		t.Fatalf("insert 2: %v", err)
	}
	var v int64
	if err := db.QueryRow(`SELECT MAX(s)->'v' FROM r37_agg`).Scan(&v); err != nil {
		t.Fatalf("SELECT MAX(s)->'v': %v", err)
	}
	if v != 6 {
		t.Fatalf("got %d, want 6", v)
	}
}

func TestSQLReviewFixesRound38(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "r38_gb"}); err != nil {
		t.Fatalf("create: %v", err)
	}
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`INSERT INTO r38_gb (_id, x, y) VALUES ('1', 1, 10)`); err != nil {
		t.Fatalf("insert 1: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO r38_gb (_id, x, y) VALUES ('2', 1, 20)`); err != nil {
		t.Fatalf("insert 2: %v", err)
	}

	rows, err := db.Query(`SELECT x AS y, r38_gb.y AS z, COUNT(*) FROM r38_gb GROUP BY x, y ORDER BY z ASC`)
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	defer rows.Close()

	type row struct{ y, z, cnt int64 }
	var got []row
	for rows.Next() {
		var r row
		if err := rows.Scan(&r.y, &r.z, &r.cnt); err != nil {
			t.Fatalf("scan: %v", err)
		}
		got = append(got, r)
	}
	if len(got) != 2 || got[0] != (row{1, 10, 1}) || got[1] != (row{1, 20, 1}) {
		t.Fatalf("got %+v, want [{1 10 1} {1 20 1}]", got)
	}
}

func TestSQLReviewFixesRound39(t *testing.T) {
	// 1. Intermediate -> extracting string-encoded JSON evaluates left-to-right.
	t.Run("ChainedArrowOverJSONString", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "r39_chain"}); err != nil {
			t.Fatalf("create: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		if _, err := db.Exec(`INSERT INTO r39_chain (_id, s) VALUES ('1', '{"v":6}')`); err != nil {
			t.Fatalf("insert: %v", err)
		}
		var a, b int64
		if err := db.QueryRow(`SELECT doc->'s'->'v', (doc->'s')->'v' FROM r39_chain`).Scan(&a, &b); err != nil {
			t.Fatalf("query: %v", err)
		}
		if a != 6 || b != 6 {
			t.Fatalf("got (%d, %d), want (6, 6)", a, b)
		}
	})

	// 2. Grouped input prefix takes precedence over conflicting SELECT alias.
	t.Run("GroupedPrefixBeforeSelectAlias", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "r39_grp"}); err != nil {
			t.Fatalf("create: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()
		if _, err := db.Exec(`INSERT INTO r39_grp (_id, doc) VALUES ('1', '{"o":{"v":5},"p":{"v":9}}')`); err != nil {
			t.Fatalf("insert: %v", err)
		}

		var pOut string
		var pv, cnt int64
		if err := db.QueryRow(`SELECT o AS p, p.v, COUNT(*) FROM r39_grp GROUP BY o, p`).Scan(&pOut, &pv, &cnt); err != nil {
			t.Fatalf("query: %v", err)
		}
		if pv != 9 || cnt != 1 {
			t.Fatalf("got pv=%d cnt=%d, want pv=9 cnt=1", pv, cnt)
		}
	})
}

func TestSQLReviewFixesRound40(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "r40_je"}); err != nil {
		t.Fatalf("create: %v", err)
	}
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`INSERT INTO r40_je (_id, doc) VALUES ('1', '{"o":{"v":5},"p":{"v":9}}')`); err != nil {
		t.Fatalf("insert: %v", err)
	}
	var pOut string
	var pv, cnt int64
	if err := db.QueryRow(`SELECT o AS p, JSON_EXTRACT(p, '$.v'), COUNT(*) FROM r40_je GROUP BY o, p`).Scan(&pOut, &pv, &cnt); err != nil {
		t.Fatalf("query: %v", err)
	}
	if pv != 9 || cnt != 1 {
		t.Fatalf("got pv=%d cnt=%d, want pv=9 cnt=1", pv, cnt)
	}
}

func TestSQLReviewFixesRound41(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "r41_br"}); err != nil {
		t.Fatalf("create: %v", err)
	}
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`INSERT INTO r41_br (_id, doc) VALUES ('1', '{"o":{"[0]":9}}')`); err != nil {
		t.Fatalf("insert: %v", err)
	}
	var v, cnt int64
	if err := db.QueryRow(`SELECT o->'[0]', COUNT(*) FROM r41_br GROUP BY o HAVING o->'[0]' = 9`).Scan(&v, &cnt); err != nil {
		t.Fatalf("query: %v", err)
	}
	if v != 9 || cnt != 1 {
		t.Fatalf("got (%d, %d), want (9, 1)", v, cnt)
	}
}
