package query_test

import (
	"errors"
	"regexp"
	"strings"
	"sync"
	"testing"

	"github.com/snissn/gomap/TreeDB/query"
)

func evalTestExpr(t *testing.T, e *query.Expr, slots map[string]int, tuple []query.Value) (query.Value, error) {
	t.Helper()
	ce, err := query.CompileExpr(e, func(path string) int {
		if idx, ok := slots[path]; ok {
			return idx
		}
		return -100
	}, nil)
	if err != nil {
		return query.Value{}, err
	}
	arena := query.NewByteArena(4096)
	return ce.Eval(tuple, query.RowMeta{}, arena, query.NullSemanticsSQL)
}

func TestDateTruncScalar(t *testing.T) {
	slots := map[string]int{"ts": 0, "unit": 1}

	cases := []struct {
		name string
		unit string
		ts   query.Value
		want string
	}{
		{"second_space", "second", query.StringValue("2013-07-14 12:34:56"), "2013-07-14 12:34:56"},
		{"second_frac", "second", query.StringValue("2013-07-14 12:34:56.789"), "2013-07-14 12:34:56"},
		{"minute_space", "minute", query.StringValue("2013-07-14 12:34:56"), "2013-07-14 12:34:00"},
		{"hour_space", "hour", query.StringValue("2013-07-14 12:34:56"), "2013-07-14 12:00:00"},
		{"day_space", "day", query.StringValue("2013-07-14 12:34:56"), "2013-07-14 00:00:00"},
		{"month_space", "month", query.StringValue("2013-07-14 12:34:56"), "2013-07-01 00:00:00"},
		{"year_space", "year", query.StringValue("2013-07-14 12:34:56"), "2013-01-01 00:00:00"},
		{"minute_rfc3339", "MINUTE", query.StringValue("2013-07-14T12:34:56Z"), "2013-07-14T12:34:00"},
		{"day_rfc3339", " day ", query.StringValue("2013-07-14T12:34:56+02:00"), "2013-07-14T00:00:00"},
		{"month_date_only", "month", query.StringValue("2013-07-14"), "2013-07-01 00:00:00"},
		{"year_date_only", "year", query.StringValue("2013-07-14"), "2013-01-01 00:00:00"},
		{"leap_day", "day", query.StringValue("2012-02-29"), "2012-02-29 00:00:00"},
		{"minute_unix_int", "minute", query.Int64Value(1373805296), "2013-07-14 12:34:00"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			expr := query.Call("DATE_TRUNC", query.Lit(query.StringValue(tc.unit)), query.Field("ts"))
			got, err := evalTestExpr(t, expr, slots, []query.Value{tc.ts})
			if err != nil {
				t.Fatalf("eval failed: %v", err)
			}
			if got.Kind != query.KindString || got.AsString() != tc.want {
				t.Fatalf("got (%v, %q), want (string, %q)", got.Kind, got.AsString(), tc.want)
			}
		})
	}

	// Dynamic unit from field.
	t.Run("dynamic_unit", func(t *testing.T) {
		expr := query.Call("DATE_TRUNC", query.Field("unit"), query.Field("ts"))
		got, err := evalTestExpr(t, expr, slots, []query.Value{
			query.StringValue("2013-07-14 12:34:56"),
			query.StringValue("hour"),
		})
		if err != nil {
			t.Fatalf("eval failed: %v", err)
		}
		if got.Kind != query.KindString || got.AsString() != "2013-07-14 12:00:00" {
			t.Fatalf("got %q, want 2013-07-14 12:00:00", got.AsString())
		}
	})

	// NULL and unparseable inputs (including invalid calendar dates and trailing junk).
	t.Run("null_and_invalid_ts", func(t *testing.T) {
		for _, expr := range []*query.Expr{
			query.Call("DATE_TRUNC", query.Lit(query.StringValue("minute")), query.Lit(query.NullValue())),
			query.Call("DATE_TRUNC", query.Lit(query.NullValue()), query.Lit(query.StringValue("2013-07-14 12:34:56"))),
			query.Call("DATE_TRUNC", query.Lit(query.StringValue("minute")), query.Lit(query.StringValue("not-a-timestamp"))),
			query.Call("DATE_TRUNC", query.Lit(query.StringValue("minute")), query.Lit(query.StringValue("2013-07-14 12:34:56junk"))),
			query.Call("DATE_TRUNC", query.Lit(query.StringValue("minute")), query.Lit(query.StringValue("2013-02-31 12:34:56"))),
			query.Call("DATE_TRUNC", query.Lit(query.StringValue("day")), query.Lit(query.StringValue("2013-02-29"))),
			query.Call("DATE_TRUNC", query.Lit(query.StringValue("minute")), query.Lit(query.StringValue("2013-07-14T12:34:56+25:00"))),
		} {
			got, err := evalTestExpr(t, expr, slots, nil)
			if err != nil {
				t.Fatalf("unexpected err: %v", err)
			}
			if !got.IsNullOrMissing() {
				t.Fatalf("expected NULL, got %v", got)
			}
		}
	})

	// Unknown unit errors (compile-time and runtime) and bad arity.
	t.Run("errors", func(t *testing.T) {
		if _, err := query.CompileExpr(query.Call("DATE_TRUNC", query.Lit(query.StringValue("fortnight")), query.Field("ts")), func(string) int { return 0 }, nil); !errors.Is(err, query.ErrUnsupportedPlan) {
			t.Fatalf("expected ErrUnsupportedPlan for unknown constant unit, got %v", err)
		}
		if _, err := query.CompileExpr(query.Call("DATE_TRUNC", query.Lit(query.StringValue("minute"))), func(string) int { return 0 }, nil); !errors.Is(err, query.ErrUnsupportedPlan) {
			t.Fatalf("expected ErrUnsupportedPlan for bad arity, got %v", err)
		}
		_, err := evalTestExpr(t, query.Call("DATE_TRUNC", query.Field("unit"), query.Field("ts")), slots, []query.Value{
			query.StringValue("2013-07-14 12:34:56"),
			query.StringValue("bogus_unit"),
		})
		if err == nil {
			t.Fatalf("expected error for unknown dynamic unit")
		}
	})
}

func TestExtractScalar(t *testing.T) {
	slots := map[string]int{"ts": 0, "field": 1}

	// 2013-07-14 12:34:56 UTC is Sunday (dow=0), day 195 of year, epoch 1373805296.
	cases := []struct {
		name  string
		field string
		ts    query.Value
		want  int64
	}{
		{"year", "year", query.StringValue("2013-07-14 12:34:56"), 2013},
		{"month", "month", query.StringValue("2013-07-14 12:34:56"), 7},
		{"day", "day", query.StringValue("2013-07-14 12:34:56"), 14},
		{"hour", "hour", query.StringValue("2013-07-14 12:34:56"), 12},
		{"minute", "minute", query.StringValue("2013-07-14 12:34:56"), 34},
		{"second", "second", query.StringValue("2013-07-14 12:34:56"), 56},
		{"dow", "dow", query.StringValue("2013-07-14 12:34:56"), 0},
		{"doy", "doy", query.StringValue("2013-07-14 12:34:56"), 195},
		{"epoch", "epoch", query.StringValue("2013-07-14 12:34:56"), 1373805296},
		{"epoch_rfc3339_tz", "EPOCH", query.StringValue("2013-07-14T14:34:56+02:00"), 1373805296},
		{"minute_rfc3339", "MINUTE", query.StringValue("2013-07-14T12:34:56Z"), 34},
		{"day_date_only", "day", query.StringValue("2013-07-14"), 14},
		{"hour_date_only", "hour", query.StringValue("2013-07-14"), 0},
		{"minute_unix_int", "minute", query.Int64Value(1373805296), 34},
		{"epoch_unix_int", "epoch", query.Int64Value(1373805296), 1373805296},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			expr := query.Call("EXTRACT", query.Lit(query.StringValue(tc.field)), query.Field("ts"))
			got, err := evalTestExpr(t, expr, slots, []query.Value{tc.ts})
			if err != nil {
				t.Fatalf("eval failed: %v", err)
			}
			if got.Kind != query.KindInt64 || got.I64 != tc.want {
				t.Fatalf("got (%v, %d), want (int64, %d)", got.Kind, got.I64, tc.want)
			}
		})
	}

	t.Run("null_and_errors", func(t *testing.T) {
		for _, expr := range []*query.Expr{
			query.Call("EXTRACT", query.Lit(query.StringValue("minute")), query.Lit(query.NullValue())),
			query.Call("EXTRACT", query.Lit(query.StringValue("minute")), query.Lit(query.StringValue("2013-07-14 12:34:56junk"))),
			query.Call("EXTRACT", query.Lit(query.StringValue("day")), query.Lit(query.StringValue("2013-02-31 12:34:56"))),
			query.Call("EXTRACT", query.Lit(query.StringValue("day")), query.Lit(query.StringValue("2013-02-29"))),
			query.Call("EXTRACT", query.Lit(query.StringValue("minute")), query.Lit(query.StringValue("2013-07-14T12:34:56+25:00"))),
		} {
			got, err := evalTestExpr(t, expr, slots, nil)
			if err != nil || !got.IsNullOrMissing() {
				t.Fatalf("expected NULL, got (%v, %v)", got, err)
			}
		}
		if _, err := query.CompileExpr(query.Call("EXTRACT", query.Lit(query.StringValue("bogus_field")), query.Field("ts")), func(string) int { return 0 }, nil); !errors.Is(err, query.ErrUnsupportedPlan) {
			t.Fatalf("expected ErrUnsupportedPlan for unsupported field, got %v", err)
		}
		if _, err := evalTestExpr(t, query.Call("EXTRACT", query.Field("field"), query.Field("ts")), slots, []query.Value{
			query.StringValue("2013-07-14 12:34:56"),
			query.StringValue("badfield"),
		}); err == nil {
			t.Fatalf("expected error for unsupported dynamic field")
		}
	})
}

func TestRegexpReplaceScalar(t *testing.T) {
	slots := map[string]int{"s": 0, "pat": 1, "repl": 2}
	const q28Pat = `^https?://(?:www\.)?([^/]+)/.*$`

	cases := []struct {
		name string
		s    string
		pat  string
		repl string
		want string
	}{
		{"q28_https_www", "https://www.example.com/foo/bar", q28Pat, `\1`, "example.com"},
		{"q28_http_bare", "http://example.org/a/b?c=1", q28Pat, `\1`, "example.org"},
		{"q28_subdomain", "https://sub.domain.co.uk/index.html", q28Pat, `\1`, "sub.domain.co.uk"},
		{"q28_no_match", "not-a-url", q28Pat, `\1`, "not-a-url"},
		{"q28_empty", "", q28Pat, `\1`, ""},
		{"multi_group_swap", "foo-123", `([a-z]+)-([0-9]+)`, `\2:\1`, "123:foo"},
		{"group_followed_by_digit", "abc", `(a)`, `\10`, "a0bc"},
		{"literal_backslash", "abc", `b`, `\\`, `a\c`},
		{"literal_backslash_1", "abc", `(b)`, `\\1`, `a\1c`},
		{"literal_dollar", "abc", `(b)`, `$1`, "a$1c"},
		{"global_replace", "a1b2c3", `[0-9]`, `#`, "a#b#c#"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			expr := query.Call("REGEXP_REPLACE",
				query.Field("s"),
				query.Lit(query.StringValue(tc.pat)),
				query.Lit(query.StringValue(tc.repl)),
			)
			got, err := evalTestExpr(t, expr, slots, []query.Value{query.StringValue(tc.s)})
			if err != nil {
				t.Fatalf("eval failed: %v", err)
			}
			if got.Kind != query.KindString || got.AsString() != tc.want {
				t.Fatalf("got (%v, %q), want (string, %q)", got.Kind, got.AsString(), tc.want)
			}
		})
	}

	// Dynamic pattern cache + concurrent -race check.
	t.Run("dynamic_concurrent", func(t *testing.T) {
		expr := query.Call("REGEXP_REPLACE", query.Field("s"), query.Field("pat"), query.Field("repl"))
		ce, err := query.CompileExpr(expr, func(path string) int { return slots[path] }, nil)
		if err != nil {
			t.Fatalf("compile: %v", err)
		}
		var wg sync.WaitGroup
		for g := 0; g < 8; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				arena := query.NewByteArena(1024)
				for i := 0; i < 50; i++ {
					arena.Reset()
					got, err := ce.Eval([]query.Value{
						query.StringValue("https://www.example.com/path/to/page"),
						query.StringValue(q28Pat),
						query.StringValue(`\1`),
					}, query.RowMeta{}, arena, query.NullSemanticsSQL)
					if err != nil || got.AsString() != "example.com" {
						t.Errorf("concurrent eval: got (%q, %v)", got.AsString(), err)
						return
					}
				}
			}()
		}
		wg.Wait()
	})

	// Regression test: dynamic regex pattern backed by reset ByteArena (e.g. LOWER(pat))
	// must copy the key before caching so subsequent arena resets do not corrupt the cache.
	t.Run("dynamic_arena_reset_no_aliasing", func(t *testing.T) {
		expr := query.Call("REGEXP_REPLACE",
			query.Field("s"),
			query.Call("LOWER", query.Field("pat")),
			query.Lit(query.StringValue("X")),
		)
		ce, err := query.CompileExpr(expr, func(path string) int { return slots[path] }, nil)
		if err != nil {
			t.Fatalf("compile: %v", err)
		}
		arena := query.NewByteArena(256)
		rows := []struct {
			s    string
			pat  string
			want string
		}{
			{"alpha_beta", "ALPHA", "X_beta"},
			{"gamma_delta", "GAMMA", "X_delta"},
			{"alpha_again", "ALPHA", "X_again"},
			{"gamma_again", "GAMMA", "X_again"},
		}
		for i, r := range rows {
			arena.Reset()
			got, err := ce.Eval([]query.Value{
				query.StringValue(r.s),
				query.StringValue(r.pat),
			}, query.RowMeta{}, arena, query.NullSemanticsSQL)
			if err != nil {
				t.Fatalf("row %d eval failed: %v", i, err)
			}
			if got.AsString() != r.want {
				t.Fatalf("row %d: got %q, want %q", i, got.AsString(), r.want)
			}
		}
	})

	// NULL propagation and error checks.
	t.Run("null_and_errors", func(t *testing.T) {
		for _, expr := range []*query.Expr{
			query.Call("REGEXP_REPLACE", query.Lit(query.NullValue()), query.Lit(query.StringValue("a")), query.Lit(query.StringValue("b"))),
			query.Call("REGEXP_REPLACE", query.Lit(query.StringValue("a")), query.Lit(query.NullValue()), query.Lit(query.StringValue("b"))),
			query.Call("REGEXP_REPLACE", query.Lit(query.StringValue("a")), query.Lit(query.StringValue("a")), query.Lit(query.NullValue())),
		} {
			got, err := evalTestExpr(t, expr, slots, nil)
			if err != nil || !got.IsNullOrMissing() {
				t.Fatalf("expected NULL, got (%v, %v)", got, err)
			}
		}
		if _, err := query.CompileExpr(query.Call("REGEXP_REPLACE", query.Field("s"), query.Lit(query.StringValue("[invalid")), query.Lit(query.StringValue("x"))), func(string) int { return 0 }, nil); !errors.Is(err, query.ErrUnsupportedPlan) {
			t.Fatalf("expected ErrUnsupportedPlan for invalid regex, got %v", err)
		}
		if _, err := query.CompileExpr(query.Call("REGEXP_REPLACE", query.Field("s"), query.Lit(query.StringValue("a"))), func(string) int { return 0 }, nil); !errors.Is(err, query.ErrUnsupportedPlan) {
			t.Fatalf("expected ErrUnsupportedPlan for wrong arity, got %v", err)
		}
	})

	// Regression test: REGEXP_REPLACE must enforce ByteArena memory budget and charge output bytes.
	t.Run("arena_budget_enforced", func(t *testing.T) {
		resolve := func(path string) int { return slots[path] }

		// 1. Expanding literal replacement via LENGTH(REGEXP_REPLACE(...)) exceeds 64-byte budget.
		litExpand := query.Call("LENGTH", query.Call("REGEXP_REPLACE",
			query.Field("s"),
			query.Lit(query.StringValue("a")),
			query.Lit(query.StringValue("0123456789")),
		))
		ceLit, err := query.CompileExpr(litExpand, resolve, nil)
		if err != nil {
			t.Fatalf("compile litExpand: %v", err)
		}
		tinyArena := query.NewByteArena(64)
		_, err = ceLit.Eval([]query.Value{query.StringValue("aaaaaaaaaa")}, query.RowMeta{}, tinyArena, query.NullSemanticsSQL)
		if !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("expected ErrMemoryLimitExceeded for literal expansion, got %v", err)
		}

		// 2. Expanding backreference replacement exceeds 64-byte budget.
		refExpand := query.Call("REGEXP_REPLACE",
			query.Field("s"),
			query.Lit(query.StringValue("(a)")),
			query.Lit(query.StringValue(`\1\1\1\1\1\1\1\1\1\1`)),
		)
		ceRef, err := query.CompileExpr(refExpand, resolve, nil)
		if err != nil {
			t.Fatalf("compile refExpand: %v", err)
		}
		tinyArena.Reset()
		_, err = ceRef.Eval([]query.Value{query.StringValue("aaaaaaaaaa")}, query.RowMeta{}, tinyArena, query.NullSemanticsSQL)
		if !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("expected ErrMemoryLimitExceeded for backreference expansion, got %v", err)
		}

		// 3. Normal replacement within budget succeeds and charges arena.
		normal := query.Call("REGEXP_REPLACE",
			query.Field("s"),
			query.Lit(query.StringValue(q28Pat)),
			query.Lit(query.StringValue(`\1`)),
		)
		ceNorm, err := query.CompileExpr(normal, resolve, nil)
		if err != nil {
			t.Fatalf("compile normal: %v", err)
		}
		tinyArena.Reset()
		got, err := ceNorm.Eval([]query.Value{query.StringValue("https://www.example.com/foo/bar")}, query.RowMeta{}, tinyArena, query.NullSemanticsSQL)
		if err != nil {
			t.Fatalf("normal eval failed: %v", err)
		}
		if got.AsString() != "example.com" {
			t.Fatalf("got %q, want example.com", got.AsString())
		}
		if tinyArena.UsedBytes() != int64(len("example.com")) {
			t.Fatalf("expected arena UsedBytes=%d, got %d", len("example.com"), tinyArena.UsedBytes())
		}

		// 4. Streaming 1 MiB deletion under a 64-byte arena succeeds with O(1) match memory.
		delExpr := query.Call("REGEXP_REPLACE",
			query.Field("s"),
			query.Lit(query.StringValue("a")),
			query.Lit(query.StringValue("")),
		)
		ceDel, err := query.CompileExpr(delExpr, resolve, nil)
		if err != nil {
			t.Fatalf("compile delExpr: %v", err)
		}
		tinyArena.Reset()
		got, err = ceDel.Eval([]query.Value{query.StringValue(strings.Repeat("a", 1<<20))}, query.RowMeta{}, tinyArena, query.NullSemanticsSQL)
		if err != nil {
			t.Fatalf("1 MiB deletion failed: %v", err)
		}
		if got.AsString() != "" {
			t.Fatalf("expected empty string, got len=%d", len(got.Bytes))
		}
	})

	// Regression test: exact parity with Go's regexp.ReplaceAll for zero-length matches and anchors.
	t.Run("zero_length_and_anchors_parity", func(t *testing.T) {
		parityCases := []struct {
			name string
			src  string
			pat  string
			repl string
		}{
			{"empty_pat", "ab", "", "X"},
			{"empty_pat_utf8", "a世b", "", "X"},
			{"astar_ab", "ab", "a*", "X"},
			{"astar_a", "a", "a*", "X"},
			{"astar_utf8", "a世b", "a*", "X"},
			{"bstar_a", "a", "b*", "X"},
			{"end_anchor", "ab", "$", "X"},
			{"begin_anchor", "abc", "^", "X"},
			{"multiline_begin", "line1\nline2\nline3", `(?m)^`, "> "},
			{"word_boundary", "foo foobar foo", `\bfoo\b`, "bar"},
			{"word_boundary_empty", "foo bar", `\b`, "|"},
			{"non_word_boundary", "abcd", `\B`, "-"},
			{"non_root_begin_alt", "foobarfoo", `^foo|bar`, "X"},
		}
		for _, tc := range parityCases {
			t.Run(tc.name, func(t *testing.T) {
				want := regexp.MustCompile(tc.pat).ReplaceAllString(tc.src, tc.repl)
				expr := query.Call("REGEXP_REPLACE",
					query.Field("s"),
					query.Lit(query.StringValue(tc.pat)),
					query.Lit(query.StringValue(tc.repl)),
				)
				got, err := evalTestExpr(t, expr, slots, []query.Value{query.StringValue(tc.src)})
				if err != nil {
					t.Fatalf("eval failed: %v", err)
				}
				if got.AsString() != want {
					t.Fatalf("pat=%q src=%q: got %q, want %q", tc.pat, tc.src, got.AsString(), want)
				}
			})
		}

		// Anchored pattern with many matches under tiny arena fails closed with ErrMemoryLimitExceeded.
		anchored := query.Call("REGEXP_REPLACE",
			query.Field("s"),
			query.Lit(query.StringValue(`(?m)^`)),
			query.Lit(query.StringValue("")),
		)
		ce, err := query.CompileExpr(anchored, func(path string) int { return slots[path] }, nil)
		if err != nil {
			t.Fatalf("compile anchored: %v", err)
		}
		tinyArena := query.NewByteArena(64)
		_, err = ce.Eval([]query.Value{query.StringValue(strings.Repeat("x\n", 100))}, query.RowMeta{}, tinyArena, query.NullSemanticsSQL)
		if !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("expected ErrMemoryLimitExceeded for anchored many-match under tiny arena, got %v", err)
		}
	})
}

func BenchmarkExprClickBenchScalars(b *testing.B) {
	resolve := func(string) int { return 0 }

	b.Run("DateTruncMinute", func(b *testing.B) {
		ce, err := query.CompileExpr(
			query.Call("DATE_TRUNC", query.Lit(query.StringValue("minute")), query.Field("EventTime")),
			resolve, nil,
		)
		if err != nil {
			b.Fatal(err)
		}
		tuple := []query.Value{query.StringValue("2013-07-14 12:34:56")}
		arena := query.NewByteArena(4096)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			arena.Reset()
			v, err := ce.Eval(tuple, query.RowMeta{}, arena, query.NullSemanticsSQL)
			if err != nil || len(v.Bytes) != 19 {
				b.Fatalf("unexpected result: %v, %v", v, err)
			}
		}
	})

	b.Run("ExtractMinute", func(b *testing.B) {
		ce, err := query.CompileExpr(
			query.Call("EXTRACT", query.Lit(query.StringValue("minute")), query.Field("EventTime")),
			resolve, nil,
		)
		if err != nil {
			b.Fatal(err)
		}
		tuple := []query.Value{query.StringValue("2013-07-14 12:34:56")}
		arena := query.NewByteArena(4096)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			arena.Reset()
			v, err := ce.Eval(tuple, query.RowMeta{}, arena, query.NullSemanticsSQL)
			if err != nil || v.I64 != 34 {
				b.Fatalf("unexpected result: %v, %v", v, err)
			}
		}
	})

	b.Run("RegexpReplaceQ28", func(b *testing.B) {
		ce, err := query.CompileExpr(
			query.Call("REGEXP_REPLACE",
				query.Field("Referer"),
				query.Lit(query.StringValue(`^https?://(?:www\.)?([^/]+)/.*$`)),
				query.Lit(query.StringValue(`\1`)),
			),
			resolve, nil,
		)
		if err != nil {
			b.Fatal(err)
		}
		tuple := []query.Value{query.StringValue("https://www.example.com/foo/bar/baz?q=1")}
		arena := query.NewByteArena(4096)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			arena.Reset()
			v, err := ce.Eval(tuple, query.RowMeta{}, arena, query.NullSemanticsSQL)
			if err != nil || len(v.Bytes) != len("example.com") {
				b.Fatalf("unexpected result: %q, %v", v.AsString(), err)
			}
		}
	})
}
