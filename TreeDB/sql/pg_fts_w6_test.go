package sql_test

import (
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/snissn/gomap/TreeDB/query"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func w6FTSOpenDB(t *testing.T) (*stdsql.DB, func()) {
	t.Helper()
	mgr, cleanup := openTestManager(t)
	db := tdbsql.OpenDB(mgr)
	return db, func() {
		_ = db.Close()
		cleanup()
	}
}

func w6FTSQueryString(t *testing.T, db *stdsql.DB, q string) string {
	t.Helper()
	var got string
	if err := db.QueryRowContext(context.Background(), q).Scan(&got); err != nil {
		t.Fatalf("%s: unexpected error: %v", q, err)
	}
	return got
}

func w6FTSQueryBool(t *testing.T, db *stdsql.DB, q string) bool {
	t.Helper()
	var got bool
	if err := db.QueryRowContext(context.Background(), q).Scan(&got); err != nil {
		t.Fatalf("%s: unexpected error: %v", q, err)
	}
	return got
}

func w6FTSExpectSQLState(t *testing.T, db *stdsql.DB, q, wantState string) {
	t.Helper()
	var got any
	err := db.QueryRowContext(context.Background(), q).Scan(&got)
	if err == nil {
		t.Fatalf("%s: expected error with SQLSTATE %s, got %v", q, wantState, got)
	}
	var stater interface{ SQLState() string }
	if !errors.As(err, &stater) {
		t.Fatalf("%s: expected error implementing SQLState(), got %T (%v)", q, err, err)
	}
	if stater.SQLState() != wantState {
		t.Fatalf("%s: SQLState = %q, want %q (err=%v)", q, stater.SQLState(), wantState, err)
	}
}

func TestPGFTS_CastsAndColumnTypes(t *testing.T) {
	db, cleanup := w6FTSOpenDB(t)
	defer cleanup()
	ctx := context.Background()

	castCases := []struct {
		expr string
		want string
	}{
		{`'a:1,2 b:3'::tsvector`, `'a':1,2 'b':3`},
		{`'b:3 a:2 a:1'::tsvector`, `'a':1,2 'b':3`},
		{`'fat:1A,2B,3D cat:4'::tsvector`, `'cat':4 'fat':1A,2B,3`},
		{`'cat:1A,1B'::tsvector`, `'cat':1A`},
		{`'cat:1D,1A'::tsvector`, `'cat':1A`},
		{`CAST('hello world' AS TSVECTOR)`, `'hello' 'world'`},
		{`tsvector 'alpha:1 beta:2'`, `'alpha':1 'beta':2`},
		{`''::tsvector`, ``},
		{`'a & b'::tsquery`, `'a' & 'b'`},
		{`'a | b & c'::tsquery`, `'a' | 'b' & 'c'`},
		{`'(a | b) & !c'::tsquery`, `( 'a' | 'b' ) & !'c'`},
		{`CAST('fat <-> cat:*' AS TSQUERY)`, `'fat' <-> 'cat':*`},
		{`tsquery 'a <2> b:AB'`, `'a' <2> 'b':AB`},
		{`''::tsquery`, ``},
		{`'english'::regconfig`, `english`},
		{`'pg_catalog.simple'::regconfig`, `simple`},
		{`regconfig 'simple'`, `simple`},
	}
	for _, tc := range castCases {
		got := w6FTSQueryString(t, db, "SELECT "+tc.expr)
		if got != tc.want {
			t.Errorf("%s = %q, want %q", tc.expr, got, tc.want)
		}
	}

	for _, typ := range []string{"tsvector", "tsquery", "regconfig"} {
		var got any = "sentinel"
		if err := db.QueryRowContext(ctx, "SELECT CAST(NULL AS "+typ+")").Scan(&got); err != nil {
			t.Errorf("NULL::%s: %v", typ, err)
		} else if got != nil {
			t.Errorf("NULL::%s = %v, want NULL", typ, got)
		}
	}

	if _, err := db.ExecContext(ctx, `CREATE TABLE w6_fts_docs (
		id BIGINT PRIMARY KEY,
		title TEXT,
		tsv TSVECTOR,
		tsq TSQUERY
	)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO w6_fts_docs (id, title, tsv, tsq) VALUES
		(1, 'The quick brown fox', 'brown:3 dog:9 fox:4 jumps:5 lazy:8 quick:2'::tsvector, 'quick & fox'::tsquery),
		(2, 'Fat cats and rats', 'cats:2 fat:1 rats:4'::tsvector, 'cats <2> rats'::tsquery),
		(3, 'Empty doc', NULL, NULL)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	var id int64
	if err := db.QueryRowContext(ctx, `SELECT id FROM w6_fts_docs WHERE tsv @@ websearch_to_tsquery('english', '"brown fox" -cat')`).Scan(&id); err != nil {
		t.Fatalf("SELECT WHERE @@: %v", err)
	}
	if id != 1 {
		t.Fatalf("matched id = %d, want 1", id)
	}

	var matched int64
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM w6_fts_docs WHERE tsv @@ tsq`).Scan(&matched); err != nil {
		t.Fatalf("COUNT WHERE tsv @@ tsq: %v", err)
	}
	if matched != 2 {
		t.Fatalf("matched count = %d, want 2", matched)
	}
}

func TestPGFTS_Constructors(t *testing.T) {
	db, cleanup := w6FTSOpenDB(t)
	defer cleanup()

	cases := []struct {
		sql  string
		want string
	}{
		// to_tsvector: English removes stop words but preserves 1-based positions.
		{`SELECT to_tsvector('The fat cat sat on the mat')`, `'cat':3 'fat':2 'mat':7 'sat':4`},
		{`SELECT to_tsvector('english', 'The fat cat sat on the mat')`, `'cat':3 'fat':2 'mat':7 'sat':4`},
		{`SELECT to_tsvector('english'::regconfig, 'Fat cat, fat dog!')`, `'cat':2 'dog':4 'fat':1,3`},
		{`SELECT to_tsvector('simple', 'The Fat Cat')`, `'cat':3 'fat':2 'the':1`},
		{`SELECT to_tsvector('pg_catalog.simple', 'The Fat Cat')`, `'cat':3 'fat':2 'the':1`},

		// to_tsquery
		{`SELECT to_tsquery('Fat & Cat')`, `'fat' & 'cat'`},
		{`SELECT to_tsquery('english', 'the & fat & cat')`, `'fat' & 'cat'`},
		{`SELECT to_tsquery('english', 'fat <-> and <-> cat')`, `'fat' <2> 'cat'`},
		{`SELECT to_tsquery('english', 'fat <-> (the <-> and) <-> cat')`, `'fat' <3> 'cat'`},
		{`SELECT to_tsquery('english', 'the:* & cat')`, `'the':* & 'cat'`},
		{`SELECT to_tsquery('simple', 'the & cat')`, `'the' & 'cat'`},
		{`SELECT to_tsquery('simple', 'foo,bar')`, `'foo' <-> 'bar'`},
		{`SELECT to_tsquery('simple', '''hello world''')`, `'hello' <-> 'world'`},

		// plainto_tsquery
		{`SELECT plainto_tsquery('The Fat & Cats!')`, `'fat' & 'cats'`},
		{`SELECT plainto_tsquery('simple', 'The Fat Cats')`, `'the' & 'fat' & 'cats'`},
		{`SELECT plainto_tsquery('the and or')`, ``},

		// phraseto_tsquery
		{`SELECT phraseto_tsquery('The fat cat')`, `'fat' <-> 'cat'`},
		{`SELECT phraseto_tsquery('fat and cat')`, `'fat' <2> 'cat'`},
		{`SELECT phraseto_tsquery('simple', 'fat and cat')`, `'fat' <-> 'and' <-> 'cat'`},

		// websearch_to_tsquery
		{`SELECT websearch_to_tsquery('english', 'fat cat')`, `'fat' & 'cat'`},
		{`SELECT websearch_to_tsquery('english', 'fat or cat')`, `'fat' | 'cat'`},
		{`SELECT websearch_to_tsquery('english', 'fat -cat')`, `'fat' & !'cat'`},
		{`SELECT websearch_to_tsquery('english', '"fat cat" or dog')`, `'fat' <-> 'cat' | 'dog'`},
		{`SELECT websearch_to_tsquery('english', '-"fat cat" dog')`, `!( 'fat' <-> 'cat' ) & 'dog'`},
		{`SELECT websearch_to_tsquery('english', 'or fat or')`, `'fat'`},
	}
	for _, tc := range cases {
		got := w6FTSQueryString(t, db, tc.sql)
		if got != tc.want {
			t.Errorf("%s = %q, want %q", tc.sql, got, tc.want)
		}
	}

	// NULL propagation on constructors.
	for _, q := range []string{
		`SELECT to_tsvector(NULL)`,
		`SELECT to_tsvector(NULL, 'hello')`,
		`SELECT to_tsvector('english', NULL)`,
		`SELECT to_tsquery(NULL)`,
		`SELECT plainto_tsquery(NULL)`,
		`SELECT phraseto_tsquery(NULL)`,
		`SELECT websearch_to_tsquery(NULL)`,
	} {
		var got any = "sentinel"
		if err := db.QueryRowContext(context.Background(), q).Scan(&got); err != nil {
			t.Errorf("%s: %v", q, err)
		} else if got != nil {
			t.Errorf("%s = %v, want NULL", q, got)
		}
	}
}

func TestPGFTS_MatchOperator(t *testing.T) {
	db, cleanup := w6FTSOpenDB(t)
	defer cleanup()

	cases := []struct {
		sql  string
		want bool
	}{
		// Basic boolean operators and precedence (! > <-> > & > |)
		{`SELECT to_tsvector('a fat cat sat on a mat') @@ to_tsquery('cat & rat')`, false},
		{`SELECT to_tsvector('a fat cat sat on a mat') @@ to_tsquery('cat & mat')`, true},
		{`SELECT to_tsvector('a fat cat sat on a mat') @@ to_tsquery('cat | rat')`, true},
		{`SELECT to_tsvector('a fat cat sat on a mat') @@ to_tsquery('cat & !rat')`, true},
		{`SELECT to_tsvector('a fat cat sat on a mat') @@ to_tsquery('!cat')`, false},
		{`SELECT to_tsvector('a fat cat sat on a mat') @@ to_tsquery('rat | fat & cat')`, true},
		{`SELECT to_tsvector('a fat cat sat on a mat') @@ to_tsquery('(rat | dog) & cat')`, false},

		// Phrase matching (<->, <N>, <0>, chained, disjunction, negation)
		{`SELECT to_tsvector('a fat cat sat on a mat') @@ to_tsquery('fat <-> cat')`, true},
		{`SELECT to_tsvector('a fat cat sat on a mat') @@ to_tsquery('cat <-> fat')`, false},
		{`SELECT to_tsvector('a fat cat sat on a mat') @@ to_tsquery('fat <2> sat')`, true},
		{`SELECT to_tsvector('a fat cat sat on a mat') @@ to_tsquery('fat <3> sat')`, false},
		{`SELECT to_tsvector('a fat cat sat on a mat') @@ to_tsquery('fat <-> cat <-> sat')`, true},
		{`SELECT to_tsvector('a fat cat sat on a mat') @@ to_tsquery('(dog | fat) <-> cat')`, true},
		{`SELECT to_tsvector('a fat cat sat on a mat') @@ to_tsquery('fat <-> !dog')`, true},
		{`SELECT to_tsvector('a fat cat sat on a mat') @@ to_tsquery('fat <-> !cat')`, false},
		{`SELECT 'a:1 b:1 c:2'::tsvector @@ 'a <0> b <-> c'::tsquery`, true},
		// Right-grouped phrases and joined negated phrase operands
		{`SELECT 'a:1 b:2 c:3'::tsvector @@ 'a <-> (b <-> c)'::tsquery`, true},
		{`SELECT 'a:1 b:2 c:4'::tsvector @@ 'a <-> (b <-> c)'::tsquery`, false},
		{`SELECT 'a:1 b:2 c:3 d:4'::tsvector @@ '(a <-> b) <-> (c <-> d)'::tsquery`, true},
		{`SELECT 'a:1 b:2 c:3'::tsvector @@ '(!a <-> !b) <-> c'::tsquery`, false},
		{`SELECT 'a:1 x:2 c:3'::tsvector @@ '(!a <-> !b) <-> c'::tsquery`, false},
		{`SELECT 'x:1 y:2 c:3'::tsvector @@ '(!a <-> !b) <-> c'::tsquery`, true},
		{`SELECT 'a:1 b:2 c:3'::tsvector @@ 'a <-> (!b <-> !c)'::tsquery`, false},
		{`SELECT 'a:1 x:2 y:3'::tsvector @@ 'a <-> (!b <-> !c)'::tsquery`, true},
		// Negating negative position sets, structural negated phrase widths, and width-aligned AND
		{`SELECT 'x:1 a:2'::tsvector @@ 'x <-> !(!a & !b)'::tsquery`, true},
		{`SELECT 'x:1 z:2'::tsvector @@ 'x <-> !(!a & !b)'::tsquery`, false},
		{`SELECT 'a:1 d:4'::tsvector @@ 'a <-> !(b <-> c) <-> d'::tsquery`, true},
		{`SELECT 'a:1 b:2 c:3 d:4'::tsvector @@ 'a <-> !(b <-> c) <-> d'::tsquery`, false},
		{`SELECT 'a:1 b:2 c:3'::tsvector @@ '(a & (a <-> b)) <-> c'::tsquery`, true},
		{`SELECT 'a:1 x:2 c:3'::tsvector @@ '(a & (a <-> b)) <-> c'::tsquery`, false},
		{`SELECT 'a:1 b:2 c:2'::tsvector @@ '(a | (a <-> b)) <-> c'::tsquery`, false},
		{`SELECT 'a:1 b:2 c:3'::tsvector @@ '(a | (a <-> b)) <-> c'::tsquery`, true},

		// Prefix matching (:*) and weights (:A, :AB)
		{`SELECT to_tsvector('supernova star') @@ to_tsquery('super:*')`, true},
		{`SELECT to_tsvector('supernova star') @@ to_tsquery('super:* <-> star')`, true},
		{`SELECT to_tsvector('supernova star') @@ to_tsquery('supx:*')`, false},
		{`SELECT 'cat:1A dog:2B'::tsvector @@ 'cat:A & dog:B'::tsquery`, true},
		{`SELECT 'cat:1A dog:2B'::tsvector @@ 'cat:B'::tsquery`, false},
		{`SELECT 'cat:1A,1B'::tsvector @@ 'cat:B'::tsquery`, false},
		{`SELECT 'cat:1A,1B'::tsvector @@ 'cat:A'::tsquery`, true},
		{`SELECT 'cat'::tsvector @@ 'cat:A'::tsquery`, true},
		{`SELECT to_tsvector('simple', 'foo,bar') @@ to_tsquery('simple', 'foo,bar')`, true},
		{`SELECT to_tsvector('simple', 'hello world') @@ to_tsquery('simple', '''hello world''')`, true},

		// Empty tsquery never matches
		{`SELECT to_tsvector('fat cat') @@ ''::tsquery`, false},
		{`SELECT to_tsvector('fat cat') @@ plainto_tsquery('the and')`, false},

		// Implicit PG coercions (text @@ tsquery, tsvector @@ text, text @@ text)
		{`SELECT 'The quick brown fox' @@ to_tsquery('quick <-> brown')`, true},
		{`SELECT 'Cat:1'::text @@ to_tsquery('cat')`, true},
		{`SELECT 'Cat:1'::tsvector @@ to_tsquery('cat')`, false},
		{`SELECT to_tsvector('fat cat') @@ 'fat & '::text`, true},
		{`SELECT to_tsvector('quick brown fox') @@ 'quick fox'`, true},
		{`SELECT 'The quick brown fox' @@ 'quick fox'`, true},
		{`SELECT 'The quick brown fox' @@ 'quick & fox'`, true},

		// Precedence with SQL AND / OR / NOT
		{`SELECT to_tsvector('fat cat') @@ to_tsquery('fat') AND to_tsvector('fat cat') @@ to_tsquery('cat')`, true},
		{`SELECT NOT (to_tsvector('fat cat') @@ to_tsquery('dog'))`, true},
	}
	for _, tc := range cases {
		got := w6FTSQueryBool(t, db, tc.sql)
		if got != tc.want {
			t.Errorf("%s = %v, want %v", tc.sql, got, tc.want)
		}
	}

	// NULL propagation on @@
	for _, q := range []string{
		`SELECT NULL::tsvector @@ to_tsquery('cat')`,
		`SELECT to_tsvector('cat') @@ NULL::tsquery`,
	} {
		var got any = "sentinel"
		if err := db.QueryRowContext(context.Background(), q).Scan(&got); err != nil {
			t.Errorf("%s: %v", q, err)
		} else if got != nil {
			t.Errorf("%s = %v, want NULL", q, got)
		}
	}
}

func TestPGFTS_ErrorsAndFailClosed(t *testing.T) {
	db, cleanup := w6FTSOpenDB(t)
	defer cleanup()

	// Malformed tsquery / tsvector syntax must return SQLSTATE 42601.
	malformed := []string{
		`SELECT 'a & '::tsquery`,
		`SELECT '& a'::tsquery`,
		`SELECT 'a & | b'::tsquery`,
		`SELECT '(a & b'::tsquery`,
		`SELECT 'a & b)'::tsquery`,
		`SELECT '()'::tsquery`,
		`SELECT 'a b'::tsquery`,
		`SELECT '!'::tsquery`,
		`SELECT 'a <->'::tsquery`,
		`SELECT 'a <> b'::tsquery`,
		`SELECT 'a <-1> b'::tsquery`,
		`SELECT 'a <xyz> b'::tsquery`,
		`SELECT 'a:Z'::tsquery`,
		`SELECT 'a:'::tsquery`,
		`SELECT '''unterminated'::tsquery`,
		`SELECT to_tsquery('a & | b')`,
		`SELECT to_tsvector('fat cat') @@ 'fat &'`,
		`SELECT 'a:0'::tsvector`,
		`SELECT 'a:'::tsvector`,
		`SELECT 'a:1,'::tsvector`,
		`SELECT '''unterminated'::tsvector`,
		`SELECT ''''''::tsvector`,
	}
	for _, q := range malformed {
		w6FTSExpectSQLState(t, db, q, "42601")
	}

	// pg_input_is_valid for tsvector/tsquery.
	if !w6FTSQueryBool(t, db, `SELECT pg_input_is_valid('a & b', 'tsquery')`) {
		t.Errorf("pg_input_is_valid valid tsquery = false, want true")
	}
	if w6FTSQueryBool(t, db, `SELECT pg_input_is_valid('a & ', 'tsquery')`) {
		t.Errorf("pg_input_is_valid invalid tsquery = true, want false")
	}
	if !w6FTSQueryBool(t, db, `SELECT pg_input_is_valid('a:1,2 b:3', 'tsvector')`) {
		t.Errorf("pg_input_is_valid valid tsvector = false, want true")
	}
	if w6FTSQueryBool(t, db, `SELECT pg_input_is_valid('a:0', 'tsvector')`) {
		t.Errorf("pg_input_is_valid invalid tsvector = true, want false")
	}

	// Single '@' must remain a syntax error.
	if _, err := tdbsql.Parse(`SELECT 'a' @ 'b'`); !errors.Is(err, tdbsql.ErrSyntax) {
		t.Fatalf("single @: got %v, want ErrSyntax", err)
	}

	// Fail-closed on unsupported text search configurations / dictionaries.
	for _, q := range []string{
		`SELECT to_tsvector('french', 'bonjour le monde')`,
		`SELECT to_tsquery('german', 'hund & katze')`,
		`SELECT plainto_tsquery('custom_dict', 'hello world')`,
		`SELECT 'custom_dict'::regconfig`,
	} {
		var got any
		err := db.QueryRowContext(context.Background(), q).Scan(&got)
		if !errors.Is(err, query.ErrUnsupportedPlan) {
			t.Fatalf("%s: err = %v, want ErrUnsupportedPlan", q, err)
		}
		w6FTSExpectSQLState(t, db, q, "0A000")
	}

	// Fail-closed on ALTER TEXT SEARCH CONFIGURATION.
	if _, err := tdbsql.Parse(`ALTER TEXT SEARCH CONFIGURATION english ALTER MAPPING FOR asciiword WITH simple`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("ALTER TEXT SEARCH CONFIGURATION: err = %v, want ErrUnsupportedSQL", err)
	}

	// Oversized tsvector output (> 1 MiB) and oversized @@ left operand must fail with SQLSTATE 54000.
	var sb strings.Builder
	for i := 0; i < 80000; i++ {
		if i > 0 {
			sb.WriteByte(' ')
		}
		fmt.Fprintf(&sb, "w%05d", i)
	}
	var got any
	err := db.QueryRowContext(context.Background(), `SELECT to_tsvector('simple', $1)`, sb.String()).Scan(&got)
	var stater interface{ SQLState() string }
	if !errors.As(err, &stater) || stater.SQLState() != "54000" {
		t.Fatalf("oversized to_tsvector output: err = %v, want SQLSTATE 54000", err)
	}
	oversizedVec := "'" + strings.Repeat("a", (1<<20)+16) + "':1"
	err = db.QueryRowContext(context.Background(), `SELECT $1 @@ to_tsquery('simple', 'a')`, oversizedVec).Scan(&got)
	if !errors.As(err, &stater) || stater.SQLState() != "54000" {
		t.Fatalf("oversized @@ tsvector: err = %v, want SQLSTATE 54000", err)
	}
}
