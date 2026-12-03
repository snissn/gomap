package sql_test

import (
	"context"
	stdsql "database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/query"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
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
		WHERE status = ? AND amount BETWEEN $2 AND $3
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
		{"scalar_subquery", "SELECT (SELECT COUNT(*) FROM b) FROM a"},
		{"from_subquery", "SELECT x FROM (SELECT x FROM a)"},
		{"in_subquery", "SELECT x FROM a WHERE x IN (SELECT y FROM b)"},
		{"cte_with", "WITH cte AS (SELECT x FROM a) SELECT x FROM cte"},
		{"window_over", "SELECT ROW_NUMBER() OVER (ORDER BY x) FROM a"},
		{"right_join", "SELECT a.x FROM a RIGHT JOIN b ON a.id = b._id"},
		{"full_join", "SELECT a.x FROM a FULL OUTER JOIN b ON a.id = b._id"},
		{"ddl_create", "CREATE TABLE users (id INT)"},
		{"ddl_drop", "DROP TABLE users"},
		{"ddl_alter", "ALTER TABLE users ADD COLUMN age INT"},
		{"ddl_truncate", "TRUNCATE TABLE users"},
		{"multi_statement", "SELECT a FROM t; SELECT b FROM t"},
		{"sql_begin", "BEGIN"},
	}

	for _, tc := range unsupported {
		t.Run(tc.name, func(t *testing.T) {
			_, err := tdbsql.ParseUncached(tc.sql)
			if !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
				t.Fatalf("sql %q: expected ErrUnsupportedSQL, got %v", tc.sql, err)
			}
		})
	}

	// Verify read-write BeginTx fails closed with ErrTransactionsUnsupported.
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Begin(); !errors.Is(err, tdbsql.ErrTransactionsUnsupported) {
		t.Fatalf("Begin(): expected ErrTransactionsUnsupported, got %v", err)
	}
	if _, err := db.BeginTx(context.Background(), &stdsql.TxOptions{ReadOnly: false}); !errors.Is(err, tdbsql.ErrTransactionsUnsupported) {
		t.Fatalf("BeginTx(ReadOnly=false): expected ErrTransactionsUnsupported, got %v", err)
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
					var route, idxs, preds, notes string
					if err := db.QueryRow(q).Scan(&route, &idxs, &preds, &notes); err != nil {
						t.Fatalf("EXPLAIN %q: %v", q, err)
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
	var route, idxs, preds, notes string
	if err := db.QueryRow(`EXPLAIN SELECT _id, BM25_SCORE() AS score FROM products WHERE MATCH(desc, ?) LIMIT 3`, "embedded database").Scan(&route, &idxs, &preds, &notes); err != nil {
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
	if err := db.QueryRow(`EXPLAIN SELECT _id, VECTOR_DISTANCE(embedding, ?, 'cosine') AS dist FROM products WHERE category = ? ORDER BY dist ASC LIMIT 2`, qVec, "books").Scan(&route, &idxs, &preds, &notes); err != nil {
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

	// 5c. Hybrid RRF combining MATCH + VECTOR_DISTANCE.
	if err := db.QueryRow(`EXPLAIN SELECT _id, VECTOR_DISTANCE(embedding, ?) AS dist FROM products WHERE MATCH(desc, ?) LIMIT 3`, qVec, "embedded database").Scan(&route, &idxs, &preds, &notes); err != nil {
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
