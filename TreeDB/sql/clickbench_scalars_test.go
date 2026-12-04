package sql_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func TestSQLParseExtractSyntax(t *testing.T) {
	valid := []string{
		"SELECT extract(minute FROM EventTime) FROM hits",
		"SELECT EXTRACT(YEAR FROM EventTime) AS y FROM hits",
		"SELECT EXTRACT('minute', EventTime) FROM hits",
		"SELECT EXTRACT('minute' FROM EventTime) FROM hits",
	}
	for _, q := range valid {
		stmt, err := tdbsql.ParseUncached(q)
		if err != nil {
			t.Fatalf("ParseUncached(%q) failed: %v", q, err)
		}
		sel, ok := stmt.(*tdbsql.SelectStmt)
		if !ok || len(sel.Select) != 1 {
			t.Fatalf("ParseUncached(%q): unexpected stmt %T", q, stmt)
		}
		fn, ok := sel.Select[0].Expr.(*tdbsql.FuncExpr)
		if !ok || fn.Name != "EXTRACT" || len(fn.Args) != 2 {
			t.Fatalf("ParseUncached(%q): expected 2-arg EXTRACT FuncExpr, got %#v", q, sel.Select[0].Expr)
		}
	}

	if _, err := tdbsql.ParseUncached("SELECT EXTRACT(minute FROM EventTime) OVER (ORDER BY EventTime) FROM hits"); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("expected ErrUnsupportedSQL for EXTRACT ... OVER, got %v", err)
	}
}

func TestSQLClickBenchQ18Q28Q42(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "hits",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("create hits: %v", err)
	}
	col, err := mgr.OpenCollection("hits")
	if err != nil {
		t.Fatalf("open hits: %v", err)
	}

	docs := []string{
		`{"UserID":101,"EventTime":"2013-07-14 10:15:12","EventDate":"2013-07-14","SearchPhrase":"treedb","Referer":"https://www.example.com/a/b","CounterID":62,"IsRefresh":0,"DontCountHits":0}`,
		`{"UserID":101,"EventTime":"2013-07-14 10:15:45","EventDate":"2013-07-14","SearchPhrase":"treedb","Referer":"http://example.com/longer/path/here","CounterID":62,"IsRefresh":0,"DontCountHits":0}`,
		`{"UserID":101,"EventTime":"2013-07-14 10:15:59","EventDate":"2013-07-14","SearchPhrase":"treedb","Referer":"https://www.example.com/c","CounterID":62,"IsRefresh":0,"DontCountHits":0}`,
		`{"UserID":202,"EventTime":"2013-07-14 10:20:05","EventDate":"2013-07-14","SearchPhrase":"clickbench","Referer":"https://docs.golang.org/pkg/regexp/","CounterID":62,"IsRefresh":0,"DontCountHits":0}`,
		`{"UserID":202,"EventTime":"2013-07-14 10:20:55","EventDate":"2013-07-14","SearchPhrase":"clickbench","Referer":"https://docs.golang.org/src/regexp/regexp.go","CounterID":62,"IsRefresh":0,"DontCountHits":0}`,
		`{"UserID":303,"EventTime":"2013-07-15 08:05:10","EventDate":"2013-07-15","SearchPhrase":"","Referer":"","CounterID":62,"IsRefresh":0,"DontCountHits":0}`,
		`{"UserID":303,"EventTime":"2013-07-15 08:05:40","EventDate":"2013-07-15","SearchPhrase":"","Referer":"https://news.ycombinator.com/item?id=1","CounterID":62,"IsRefresh":1,"DontCountHits":0}`,
		`{"UserID":404,"EventTime":"2013-07-16 09:00:00","EventDate":"2013-07-16","SearchPhrase":"ignored","Referer":"https://www.example.com/z","CounterID":62,"IsRefresh":0,"DontCountHits":0}`,
	}
	ids := make([][]byte, len(docs))
	rawDocs := make([][]byte, len(docs))
	for i, d := range docs {
		ids[i] = []byte(fmt.Sprintf("hit-%03d", i))
		rawDocs[i] = []byte(d)
	}
	if _, err := col.InsertBatch(ids, rawDocs); err != nil {
		t.Fatalf("insert hits: %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("flush hits: %v", err)
	}

	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()
	ctx := context.Background()

	// Exact ClickBench Q18:
	t.Run("Q18_exact", func(t *testing.T) {
		const q18 = `SELECT UserID, extract(minute FROM EventTime) AS m, SearchPhrase, COUNT(*) FROM hits GROUP BY UserID, m, SearchPhrase ORDER BY COUNT(*) DESC LIMIT 10;`
		rows, err := db.QueryContext(ctx, q18)
		if err != nil {
			t.Fatalf("Q18 query failed: %v", err)
		}
		defer func() { _ = rows.Close() }()

		type row struct {
			uid    int64
			minute int64
			phrase string
			cnt    int64
		}
		var got []row
		for rows.Next() {
			var r row
			if err := rows.Scan(&r.uid, &r.minute, &r.phrase, &r.cnt); err != nil {
				t.Fatalf("Q18 scan: %v", err)
			}
			got = append(got, r)
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("Q18 rows.Err: %v", err)
		}
		if len(got) != 4 {
			t.Fatalf("Q18 got %d rows, want 4: %+v", len(got), got)
		}
		if got[0] != (row{uid: 101, minute: 15, phrase: "treedb", cnt: 3}) {
			t.Fatalf("Q18 top row = %+v, want {101 15 treedb 3}", got[0])
		}
		if got[1].cnt != 2 || got[2].cnt != 2 {
			t.Fatalf("Q18 expected counts 2, 2 in positions 1..2, got %+v", got)
		}
		if got[3] != (row{uid: 404, minute: 0, phrase: "ignored", cnt: 1}) {
			t.Fatalf("Q18 last row = %+v, want {404 0 ignored 1}", got[3])
		}
	})

	// Exact ClickBench Q28 (verifies full SQL parity) + low-threshold Q28 (verifies host extraction & aggs):
	t.Run("Q28_exact_and_results", func(t *testing.T) {
		const q28Exact = `SELECT REGEXP_REPLACE(Referer, '^https?://(?:www\.)?([^/]+)/.*$', '\1') AS k, AVG(length(Referer)) AS l, COUNT(*) AS c, MIN(Referer) FROM hits WHERE Referer <> '' GROUP BY k HAVING COUNT(*) > 100000 ORDER BY l DESC LIMIT 25;`
		rows, err := db.QueryContext(ctx, q28Exact)
		if err != nil {
			t.Fatalf("Q28 exact query failed: %v", err)
		}
		if rows.Next() {
			t.Fatalf("Q28 exact expected 0 rows on 8-row dataset")
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("Q28 exact rows.Err: %v", err)
		}
		_ = rows.Close()

		const q28Low = `SELECT REGEXP_REPLACE(Referer, '^https?://(?:www\.)?([^/]+)/.*$', '\1') AS k, AVG(length(Referer)) AS l, COUNT(*) AS c, MIN(Referer) FROM hits WHERE Referer <> '' GROUP BY k HAVING COUNT(*) > 1 ORDER BY l DESC LIMIT 25;`
		rows, err = db.QueryContext(ctx, q28Low)
		if err != nil {
			t.Fatalf("Q28 low-threshold query failed: %v", err)
		}
		defer func() { _ = rows.Close() }()

		type row struct {
			k   string
			l   float64
			c   int64
			min string
		}
		var got []row
		for rows.Next() {
			var r row
			if err := rows.Scan(&r.k, &r.l, &r.c, &r.min); err != nil {
				t.Fatalf("Q28 scan: %v", err)
			}
			got = append(got, r)
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("Q28 rows.Err: %v", err)
		}
		if len(got) != 2 {
			t.Fatalf("Q28 got %d rows, want 2: %+v", len(got), got)
		}
		// docs.golang.org: lengths 35 and 44 -> avg 39.5, count 2
		if got[0].k != "docs.golang.org" || got[0].c != 2 || math.Abs(got[0].l-39.5) > 1e-9 || got[0].min != "https://docs.golang.org/pkg/regexp/" {
			t.Fatalf("Q28 row[0] = %+v", got[0])
		}
		// example.com: lengths 27, 35, 25, 25 -> avg 28.0, count 4
		if got[1].k != "example.com" || got[1].c != 4 || math.Abs(got[1].l-28.0) > 1e-9 || got[1].min != "http://example.com/longer/path/here" {
			t.Fatalf("Q28 row[1] = %+v", got[1])
		}
	})

	// Exact ClickBench Q42 (verifies full SQL parity) + low-offset Q42 (verifies buckets & ordering):
	t.Run("Q42_exact_and_results", func(t *testing.T) {
		const q42Exact = `SELECT DATE_TRUNC('minute', EventTime) AS M, COUNT(*) AS PageViews FROM hits WHERE CounterID = 62 AND EventDate >= '2013-07-14' AND EventDate <= '2013-07-15' AND IsRefresh = 0 AND DontCountHits = 0 GROUP BY DATE_TRUNC('minute', EventTime) ORDER BY DATE_TRUNC('minute', EventTime) LIMIT 10 OFFSET 1000;`
		rows, err := db.QueryContext(ctx, q42Exact)
		if err != nil {
			t.Fatalf("Q42 exact query failed: %v", err)
		}
		if rows.Next() {
			t.Fatalf("Q42 exact expected 0 rows with OFFSET 1000 on 8-row dataset")
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("Q42 exact rows.Err: %v", err)
		}
		_ = rows.Close()

		const q42Low = `SELECT DATE_TRUNC('minute', EventTime) AS M, COUNT(*) AS PageViews FROM hits WHERE CounterID = 62 AND EventDate >= '2013-07-14' AND EventDate <= '2013-07-15' AND IsRefresh = 0 AND DontCountHits = 0 GROUP BY DATE_TRUNC('minute', EventTime) ORDER BY DATE_TRUNC('minute', EventTime) LIMIT 10 OFFSET 0;`
		rows, err = db.QueryContext(ctx, q42Low)
		if err != nil {
			t.Fatalf("Q42 low-offset query failed: %v", err)
		}
		defer func() { _ = rows.Close() }()

		type row struct {
			m  string
			pv int64
		}
		var got []row
		for rows.Next() {
			var r row
			if err := rows.Scan(&r.m, &r.pv); err != nil {
				t.Fatalf("Q42 scan: %v", err)
			}
			got = append(got, r)
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("Q42 rows.Err: %v", err)
		}
		want := []row{
			{m: "2013-07-14 10:15:00", pv: 3},
			{m: "2013-07-14 10:20:00", pv: 2},
			{m: "2013-07-15 08:05:00", pv: 1},
		}
		if len(got) != len(want) {
			t.Fatalf("Q42 got %+v, want %+v", got, want)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("Q42 row[%d] = %+v, want %+v", i, got[i], want[i])
			}
		}
	})
}
