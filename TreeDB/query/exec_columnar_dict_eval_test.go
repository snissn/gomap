package query

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"regexp"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
)

func TestExtractURLHostBytesParity(t *testing.T) {
	re := regexp.MustCompile(clickBenchURLHostPattern)
	repl := []byte("${1}")

	edgeCases := [][]byte{
		[]byte(""),
		[]byte("http://"),
		[]byte("https://"),
		[]byte("http://a"),
		[]byte("https://a"),
		[]byte("http:///"),
		[]byte("https:///"),
		[]byte("http:///path"),
		[]byte("https:///path/to/file"),
		[]byte("http://a/"),
		[]byte("https://a/"),
		[]byte("http://www."),
		[]byte("https://www."),
		[]byte("http://www./"),
		[]byte("https://www./"),
		[]byte("http://www./path"),
		[]byte("https://www./path/sub"),
		[]byte("http://www.a/"),
		[]byte("https://www.a/b"),
		[]byte("http://www..com/x"),
		[]byte("http://www.www.example.com/"),
		[]byte("https://www.www.example.com/a/b"),
		[]byte("http://www.example.com/"),
		[]byte("https://www.example.com/foo/bar?baz=1&x=2#frag"),
		[]byte("http://example.com"),
		[]byte("https://example.com"),
		[]byte("http://example.com/"),
		[]byte("http://example.com:8080/path"),
		[]byte("ftp://example.com/path"),
		[]byte("HTTP://example.com/path"),
		[]byte("Http://example.com/path"),
		[]byte(" http://example.com/path"),
		[]byte("http://foo\nbar/baz"),
		[]byte("https://www.foo\nbar/baz"),
		[]byte("http://www.\n/baz"),
		[]byte("http://www.\n/"),
		[]byte("http://foo/bar\nbaz"),
		[]byte("http://foo/\n"),
		[]byte("https://www.example.com/a/b\n"),
		[]byte("http://foo\rbar/baz\rqux"),
		[]byte("http://пример.рф/путь/к/странице"),
		[]byte("https://www.пример.рф/"),
		[]byte("https://www.日本語.jp/テスト?q=1"),
		[]byte("http://www.a\x00b/c\x00d"),
		[]byte("http://\xff\xfe/a\x80b"),
		[]byte("https://www.\xff/path"),
		[]byte("http://www./\n"),
		[]byte("http://ww.example.com/a"),
		[]byte("http://wwwx.example.com/a"),
		[]byte("http://WWW.example.com/a"),
	}

	checkOne := func(src []byte) {
		t.Helper()
		want := re.ReplaceAll(src, repl)
		host, matched := extractURLHostBytes(src)
		var got []byte
		if matched {
			got = host
		} else {
			got = src
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("extractURLHostBytes(%q): got %q (matched=%v), want %q", src, got, matched, want)
		}
	}

	for _, tc := range edgeCases {
		checkOne(tc)
	}

	// Deterministic property/fuzz check across 5,000 adversarial random inputs.
	rng := rand.New(rand.NewSource(7117))
	prefixes := []string{"", "http://", "https://", "HTTP://", "ftp://", " http://", "http:/", "https:///", "http://www.", "https://www.", "http://www.www."}
	alphabet := []byte("abcxyz0123.-:/?\n\r\x00\xffw.")
	utf8Chunks := []string{"пример", "日本語", "é", "🚀", "www.", "/", "\n", "a"}
	var buf []byte
	for i := 0; i < 5000; i++ {
		buf = buf[:0]
		buf = append(buf, prefixes[rng.Intn(len(prefixes))]...)
		n := rng.Intn(32)
		for j := 0; j < n; j++ {
			if rng.Intn(5) == 0 {
				buf = append(buf, utf8Chunks[rng.Intn(len(utf8Chunks))]...)
			} else {
				buf = append(buf, alphabet[rng.Intn(len(alphabet))])
			}
		}
		checkOne(buf)
	}
}

func TestCompiledRegexpReplaceURLHostFastPathAndArenaBudget(t *testing.T) {
	ce, err := CompileExpr(
		Call("REGEXP_REPLACE", Field("Referer"), Lit(StringValue(clickBenchURLHostPattern)), Lit(StringValue(`\1`))),
		func(path string) int { return 0 },
		nil,
	)
	if err != nil {
		t.Fatalf("CompileExpr: %v", err)
	}
	if !ce.fastURLHostExtract {
		t.Fatalf("expected fastURLHostExtract=true for exact Q28 pattern")
	}

	// Non-matching replacement ($1 becomes literal $$1) must NOT activate fastURLHostExtract.
	ceLiteralDollar, err := CompileExpr(
		Call("REGEXP_REPLACE", Field("Referer"), Lit(StringValue(clickBenchURLHostPattern)), Lit(StringValue(`$1`))),
		func(path string) int { return 0 },
		nil,
	)
	if err != nil {
		t.Fatalf("CompileExpr literal dollar: %v", err)
	}
	if ceLiteralDollar.fastURLHostExtract {
		t.Fatalf("expected fastURLHostExtract=false for literal $1 replacement")
	}

	arena := NewByteArena(64)
	v, err := ce.Eval([]Value{StringValue("https://www.example.com/a/b")}, RowMeta{}, arena, NullSemanticsSQL)
	if err != nil {
		t.Fatalf("Eval matched: %v", err)
	}
	if v.AsString() != "example.com" {
		t.Fatalf("got %q want example.com", v.AsString())
	}
	if arena.UsedBytes() != int64(len("example.com")) {
		t.Fatalf("arena UsedBytes=%d want %d", arena.UsedBytes(), len("example.com"))
	}

	// Non-matching input does not charge arena.
	arena.Reset()
	v, err = ce.Eval([]Value{StringValue("http://no-slash.example.com")}, RowMeta{}, arena, NullSemanticsSQL)
	if err != nil {
		t.Fatalf("Eval non-match: %v", err)
	}
	if v.AsString() != "http://no-slash.example.com" {
		t.Fatalf("got %q want original", v.AsString())
	}
	if arena.UsedBytes() != 0 {
		t.Fatalf("non-match charged arena UsedBytes=%d want 0", arena.UsedBytes())
	}

	// Over-budget match returns ErrMemoryLimitExceeded.
	tinyArena := NewByteArena(4)
	_, err = ce.Eval([]Value{StringValue("https://www.example.com/a/b")}, RowMeta{}, tinyArena, NullSemanticsSQL)
	if !errors.Is(err, ErrMemoryLimitExceeded) {
		t.Fatalf("expected ErrMemoryLimitExceeded, got %v", err)
	}
}

func makeContiguousDictSlice(name string, dict []string, codes []int64, valid, missing []bool, withBytes, withArena bool) collections.ProjectedColumnSlice {
	col := collections.ProjectedColumnSlice{
		Name:      name,
		Kind:      collections.ProjectedColumnString,
		DictCodes: codes,
		Valid:     valid,
		Missing:   missing,
	}
	if !withBytes {
		col.Dict = append([]string(nil), dict...)
		return col
	}
	var arena []byte
	offsets := make([]uint32, len(dict)+1)
	dictBytes := make([][]byte, len(dict))
	for i, s := range dict {
		offsets[i] = uint32(len(arena))
		arena = append(arena, s...)
	}
	offsets[len(dict)] = uint32(len(arena))
	for i := range dict {
		dictBytes[i] = arena[offsets[i]:offsets[i+1]]
	}
	col.DictBytes = dictBytes
	if withArena {
		col.DictArena = arena
		col.DictOffsets = offsets
	}
	return col
}

func TestColumnarDictFilterMaskAndCountParity(t *testing.T) {
	dictURL := []string{
		"",
		"https://www.google.com/search?q=treedb",
		"https://maps.google.com/place",
		"https://example.com/google/page",
		"https://docs.golang.org/pkg/regexp/",
		"http://пример.рф/Google/тест",
		"https://sub.google.org/a_b",
	}
	dictPhrase := []string{"", "treedb", "Google", "golang", "пример"}
	rows := 28
	urlCodes := make([]int64, rows)
	phraseCodes := make([]int64, rows)
	intVals := make([]int64, rows)
	validURL := make([]bool, rows)
	missingPhrase := make([]bool, rows)
	visible := make([]bool, rows)
	for r := 0; r < rows; r++ {
		urlCodes[r] = int64(r % len(dictURL))
		phraseCodes[r] = int64((r * 3) % len(dictPhrase))
		intVals[r] = int64(r % 5)
		validURL[r] = r%11 != 0
		missingPhrase[r] = r%13 == 0
		visible[r] = r%7 != 0
	}
	// Inject an out-of-range dict code to verify safe NULL parity.
	urlCodes[rows-1] = 999

	slots := map[string]int{"URL": 0, "SearchPhrase": 1, "CounterID": 2}
	resolve := func(p string) int { return slots[p] }

	filters := []struct {
		name string
		expr *Expr
	}{
		{"like_contains", Like(Field("URL"), "%google%")},
		{"not_like_contains", &Expr{Kind: ExprLike, Child: Field("URL"), Pattern: "%.google.%", Negated: true}},
		{"like_prefix", Like(Field("URL"), "https://www.%")},
		{"like_suffix", Like(Field("URL"), "%regexp/")},
		{"like_exact", Like(Field("SearchPhrase"), "treedb")},
		{"like_general_wildcard", Like(Field("URL"), "%https%google%search%")},
		{"like_underscore", Like(Field("URL"), "%a_b")},
		{"ilike_contains", ILike(Field("URL"), "%GOOGLE%")},
		{"not_ilike", &Expr{Kind: ExprLike, Child: Field("URL"), Pattern: "%google%", CaseInsensitive: true, Negated: true}},
		{"neq_empty", Neq(Field("SearchPhrase"), Lit(StringValue("")))},
		{"eq_empty", Eq(Field("SearchPhrase"), Lit(StringValue("")))},
		{"eq_const", Eq(Field("SearchPhrase"), Lit(StringValue("golang")))},
		{"in_list", In(Field("SearchPhrase"), StringValue("treedb"), StringValue("пример"))},
		{"not_in_list", NotIn(Field("SearchPhrase"), StringValue(""), StringValue("treedb"))},
		{"zero_match_short_circuit", Like(Field("URL"), "%does_not_exist_anywhere%")},
		{"or_multi_like", Or(Like(Field("URL"), "%google%"), Like(Field("URL"), "%golang%"))},
		{"q21_multi_conjunct", And(Like(Field("URL"), "%google%"), Neq(Field("SearchPhrase"), Lit(StringValue(""))))},
		{"loose_first_selective_second", And(Neq(Field("SearchPhrase"), Lit(StringValue(""))), Like(Field("URL"), "%golang%"))},
		{"q22_three_conjuncts", And(And(ILike(Field("URL"), "%google%"), &Expr{Kind: ExprLike, Child: Field("URL"), Pattern: "%.google.%", Negated: true}), Neq(Field("SearchPhrase"), Lit(StringValue(""))))},
		{"mixed_int_and_dict", And(Gte(Field("CounterID"), Lit(Int64Value(2))), Like(Field("URL"), "%google%"))},
		{"int_neq_zero", Neq(Field("CounterID"), Lit(Int64Value(0)))},
	}

	layouts := []struct {
		name      string
		withBytes bool
		withArena bool
		nullable  bool
		visMask   bool
	}{
		{"dictbytes_arena_dense", true, true, false, false},
		{"dictbytes_noarena_nullable_vis", true, false, true, true},
		{"dictstrings_only_nullable_vis", false, false, true, true},
	}

	for _, layout := range layouts {
		t.Run(layout.name, func(t *testing.T) {
			var vURL, mPhrase, vis []bool
			if layout.nullable {
				vURL = validURL
				mPhrase = missingPhrase
			}
			if layout.visMask {
				vis = visible
			}
			batch := &collections.ProjectedColumnBatch{
				Rows:    rows,
				Visible: vis,
				Columns: []collections.ProjectedColumnSlice{
					makeContiguousDictSlice("URL", dictURL, urlCodes, vURL, nil, layout.withBytes, layout.withArena),
					makeContiguousDictSlice("SearchPhrase", dictPhrase, phraseCodes, nil, mPhrase, layout.withBytes, layout.withArena),
					{Name: "CounterID", Kind: collections.ProjectedColumnInt64, Int64s: intVals},
				},
			}

			for _, f := range filters {
				t.Run(f.name, func(t *testing.T) {
					ce, err := CompileExpr(f.expr, resolve, nil)
					if err != nil {
						t.Fatalf("CompileExpr: %v", err)
					}
					preds, ok := compileColumnarFastFilter(ce)
					if !ok {
						t.Fatalf("compileColumnarFastFilter returned false for %s", f.name)
					}

					// Reference row-by-row EvalBool.
					tuple := make([]Value, 3)
					arena := NewByteArena(4096)
					var wantRows []int
					for r := 0; r < rows; r++ {
						if batch.Visible != nil && !batch.Visible[r] {
							continue
						}
						fillTupleFromColumnBatch(tuple, batch.Columns, r)
						match, err := ce.EvalBool(tuple, RowMeta{}, arena, NullSemanticsSQL)
						if err != nil {
							t.Fatalf("EvalBool row %d: %v", r, err)
						}
						arena.Reset()
						if match {
							wantRows = append(wantRows, r)
						}
					}

					var lutScratch []uint8
					gotRows, ok := evalColumnarDictFilterMask(batch, preds, nil, &lutScratch, NullSemanticsSQL)
					if !ok {
						t.Fatalf("evalColumnarDictFilterMask returned ok=false")
					}
					if len(gotRows) != len(wantRows) {
						t.Fatalf("matched len=%d want %d (got=%v want=%v)", len(gotRows), len(wantRows), gotRows, wantRows)
					}
					for i := range wantRows {
						if gotRows[i] != wantRows[i] {
							t.Fatalf("matched[%d]=%d want %d", i, gotRows[i], wantRows[i])
						}
					}

					var selScratch []int
					gotCnt, ok := countColumnarDictFilterMatches(batch, preds, &selScratch, &lutScratch, NullSemanticsSQL)
					if !ok {
						t.Fatalf("countColumnarDictFilterMatches returned ok=false")
					}
					if gotCnt != int64(len(wantRows)) {
						t.Fatalf("count=%d want %d", gotCnt, len(wantRows))
					}
				})
			}

			// Verify nullable + NullSemanticsMongo declines fast filter safely.
			if layout.nullable {
				ce, err := CompileExpr(Neq(Field("URL"), Lit(StringValue(""))), resolve, nil)
				if err != nil {
					t.Fatalf("CompileExpr: %v", err)
				}
				preds, ok := compileColumnarFastFilter(ce)
				if !ok {
					t.Fatalf("compileColumnarFastFilter failed")
				}
				if _, ok := evalColumnarDictFilterMask(batch, preds, nil, nil, NullSemanticsMongo); ok {
					t.Fatalf("expected ok=false for nullable batch under NullSemanticsMongo")
				}
			}
		})
	}
}

func openDictEvalFixtures(t *testing.T) (*collections.CollectionManager, *collections.Collection, *collections.Collection, func()) {
	t.Helper()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	mgr := collections.NewCollectionManager(d)

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "hits_row"}); err != nil {
		_ = d.Close()
		cleanup()
		t.Fatalf("CreateCollection row: %v", err)
	}
	rowCol, err := mgr.OpenCollection("hits_row")
	if err != nil {
		_ = d.Close()
		cleanup()
		t.Fatalf("OpenCollection row: %v", err)
	}

	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "CounterID", "path": "CounterID", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "UserID", "path": "UserID", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "SearchPhrase", "path": "SearchPhrase", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"},
				{"name": "URL", "path": "URL", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"},
				{"name": "Title", "path": "Title", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"},
				{"name": "Referer", "path": "Referer", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		_ = d.Close()
		cleanup()
		t.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "hits_col", Options: colOpts}); err != nil {
		_ = d.Close()
		cleanup()
		t.Fatalf("CreateCollection col: %v", err)
	}
	colCol, err := mgr.OpenCollection("hits_col")
	if err != nil {
		_ = d.Close()
		cleanup()
		t.Fatalf("OpenCollection col: %v", err)
	}

	referers := []string{
		"",
		"https://www.example.com/a/b",
		"http://example.com/c",
		"https://docs.golang.org/pkg/regexp/",
		"http://www./special/path",
		"http://no-trailing-slash.org",
		"http://пример.рф/путь",
		"https://www.日本語.jp/テスト",
		"http://host\nwithnewline/ok",
		"http://host/bad\nnewline",
		"ftp://other.example/x",
	}
	urls := []string{
		"",
		"https://www.google.com/search?q=treedb",
		"https://news.ycombinator.com/google",
		"https://maps.google.com/place/東京",
		"https://пример.рф/статья/123",
		"https://example.org/plain",
	}
	titles := []string{
		"",
		"Google Search Results",
		"TreeDB Docs — 日本語",
		"Example Google Guide",
		"Plain Page",
	}
	phrases := []string{
		"", "", "", "", "", "", "", "", // >65% empty strings like ClickBench hits
		"treedb",
		"clickbench",
		"пример поиска",
		"golang regexp",
	}

	// Insert 6 distinct parts so parallel workers process multiple parts and merge.
	const parts = 6
	const rowsPerPart = 320
	var deleteIDs [][]byte
	for p := 0; p < parts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			idx := p*rowsPerPart + i
			id := []byte(fmt.Sprintf("hit-%06d", idx))
			ids[i] = id
			if idx%19 == 0 {
				deleteIDs = append(deleteIDs, id)
			}
			rec := map[string]any{
				"UserID": int64((idx * 31) % 211),
			}
			if idx%29 != 0 {
				rec["CounterID"] = int64((idx % 17) + 1)
			} else {
				rec["CounterID"] = nil
			}
			if idx%23 != 0 {
				sp := phrases[idx%len(phrases)]
				if idx%37 == 0 {
					// Add unique per-part search phrases to test cross-part dedup.
					sp = fmt.Sprintf("unique-phrase-%d-%d", p%3, i%40)
				}
				rec["SearchPhrase"] = sp
			} else {
				rec["SearchPhrase"] = nil
			}
			if idx%31 != 0 {
				rec["URL"] = urls[idx%len(urls)]
			} else {
				rec["URL"] = nil
			}
			if idx%41 != 0 {
				rec["Title"] = titles[idx%len(titles)]
			} else {
				rec["Title"] = nil
			}
			if idx%17 != 0 {
				rec["Referer"] = referers[idx%len(referers)]
			} else {
				rec["Referer"] = nil
			}
			b, err := json.Marshal(rec)
			if err != nil {
				t.Fatalf("marshal: %v", err)
			}
			docs[i] = b
		}
		if _, err := rowCol.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch row part %d: %v", p, err)
		}
		if _, err := colCol.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch col part %d: %v", p, err)
		}
	}

	// Delete a subset of rows to exercise non-nil batch.Visible visibility bitmaps.
	for _, id := range deleteIDs {
		if _, err := rowCol.DeleteDocument(id); err != nil {
			t.Fatalf("DeleteDocument row: %v", err)
		}
		if _, err := colCol.DeleteDocument(id); err != nil {
			t.Fatalf("DeleteDocument col: %v", err)
		}
	}

	return mgr, rowCol, colCol, func() {
		_ = d.Close()
		cleanup()
	}
}

func assertRowsEqual(t *testing.T, name string, got, want []Row) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: row count=%d want %d", name, len(got), len(want))
	}
	for ri := range want {
		if len(got[ri].Values) != len(want[ri].Values) {
			t.Fatalf("%s row %d: col count=%d want %d", name, ri, len(got[ri].Values), len(want[ri].Values))
		}
		for ci := range want[ri].Values {
			gv := got[ri].Values[ci]
			wv := want[ri].Values[ci]
			if gv.Kind == KindFloat64 && wv.Kind == KindFloat64 {
				diff := gv.F64 - wv.F64
				if diff < 0 {
					diff = -diff
				}
				if diff > 1e-9 {
					t.Fatalf("%s row %d col %d: got %g want %g (diff=%g)", name, ri, ci, gv.F64, wv.F64, diff)
				}
				continue
			}
			if !ValuesEqualForGroup(gv, wv, NullSemanticsSQL) {
				t.Fatalf("%s row %d col %d: got %+v want %+v", name, ri, ci, gv, wv)
			}
		}
	}
}

func TestColumnarDictEvalEndToEndParity(t *testing.T) {
	ctx := context.Background()
	mgr, rowCol, colCol, cleanup := openDictEvalFixtures(t)
	defer cleanup()

	q28KeyExpr := Call("REGEXP_REPLACE", Field("Referer"), Lit(StringValue(clickBenchURLHostPattern)), Lit(StringValue(`\1`)))

	cases := []struct {
		name string
		plan QueryPlan
	}{
		{
			name: "Q5_unfiltered_count_distinct_string",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Aggs: []AggSpec{
						{Name: "cd", Op: AggCountDistinct, Expr: Field("SearchPhrase")},
					},
				},
			},
		},
		{
			name: "Q5_filtered_count_distinct_string",
			plan: QueryPlan{
				Filter: Like(Field("URL"), "%google%"),
				GroupBy: &GroupBySpec{
					Aggs: []AggSpec{
						{Name: "cd", Op: AggCountDistinct, Expr: Field("SearchPhrase")},
					},
				},
			},
		},
		{
			name: "Q5_zero_match_filtered_count_distinct_string",
			plan: QueryPlan{
				Filter: Like(Field("URL"), "%no_such_substr_xyz%"),
				GroupBy: &GroupBySpec{
					Aggs: []AggSpec{
						{Name: "cd", Op: AggCountDistinct, Expr: Field("SearchPhrase")},
					},
				},
			},
		},
		{
			name: "Q20_count_star_like_google",
			plan: QueryPlan{
				Filter: Like(Field("URL"), "%google%"),
				GroupBy: &GroupBySpec{
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
			},
		},
		{
			name: "Q20_zero_match_count_star",
			plan: QueryPlan{
				Filter: Like(Field("URL"), "%never_matches_anything%"),
				GroupBy: &GroupBySpec{
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
			},
		},
		{
			name: "Q22_multi_like_not_like_neq",
			plan: QueryPlan{
				Filter: And(
					And(Like(Field("Title"), "%Google%"), &Expr{Kind: ExprLike, Child: Field("URL"), Pattern: "%.google.%", Negated: true}),
					Neq(Field("SearchPhrase"), Lit(StringValue(""))),
				),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
					Aggs: []AggSpec{
						{Name: "min_url", Op: AggMin, Expr: Field("URL")},
						{Name: "min_title", Op: AggMin, Expr: Field("Title")},
						{Name: "c", Op: AggCountStar},
						{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
					},
				},
				OrderBy: []OrderBySpec{{Field: "c", Desc: true}, {Field: "SearchPhrase", Desc: false}},
			},
		},
		{
			name: "Q27_counterid_avg_length_url_filtered",
			plan: QueryPlan{
				Filter: Neq(Field("URL"), Lit(StringValue(""))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "CounterID", Expr: Field("CounterID")}},
					Aggs: []AggSpec{
						{Name: "l", Op: AggAvg, Expr: Call("LENGTH", Field("URL"))},
						{Name: "c", Op: AggCountStar},
					},
				},
				Having:  Gt(Field("c"), Lit(Int64Value(10))),
				OrderBy: []OrderBySpec{{Field: "l", Desc: true}, {Field: "CounterID", Desc: false}},
				Limit:   25,
			},
		},
		{
			name: "Q27_unfiltered_with_null_keys_and_all_length_aggs",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "CounterID", Expr: Field("CounterID")}},
					Aggs: []AggSpec{
						{Name: "avg_l", Op: AggAvg, Expr: Call("LENGTH", Field("URL"))},
						{Name: "sum_l", Op: AggSum, Expr: Call("LENGTH", Field("URL"))},
						{Name: "min_l", Op: AggMin, Expr: Call("LENGTH", Field("URL"))},
						{Name: "max_l", Op: AggMax, Expr: Call("LENGTH", Field("URL"))},
						{Name: "cnt_l", Op: AggCount, Expr: Call("LENGTH", Field("URL"))},
						{Name: "c", Op: AggCountStar},
					},
				},
				OrderBy: []OrderBySpec{{Field: "CounterID", Desc: false}},
			},
		},
		{
			name: "global_length_url_aggs",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Aggs: []AggSpec{
						{Name: "avg_l", Op: AggAvg, Expr: Call("LENGTH", Field("URL"))},
						{Name: "sum_l", Op: AggSum, Expr: Call("LENGTH", Field("URL"))},
						{Name: "min_l", Op: AggMin, Expr: Call("LENGTH", Field("URL"))},
						{Name: "max_l", Op: AggMax, Expr: Call("LENGTH", Field("URL"))},
						{Name: "c", Op: AggCountStar},
					},
				},
			},
		},
		{
			name: "dict_key_with_other_dict_length_agg",
			plan: QueryPlan{
				Filter: Neq(Field("SearchPhrase"), Lit(StringValue(""))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
					Aggs: []AggSpec{
						{Name: "avg_l", Op: AggAvg, Expr: Call("LENGTH", Field("URL"))},
						{Name: "c", Op: AggCountStar},
					},
				},
				OrderBy: []OrderBySpec{{Field: "SearchPhrase", Desc: false}},
			},
		},
		{
			name: "Q28_regexp_replace_referer_filtered",
			plan: QueryPlan{
				Filter: Neq(Field("Referer"), Lit(StringValue(""))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "k", Expr: q28KeyExpr}},
					Aggs: []AggSpec{
						{Name: "l", Op: AggAvg, Expr: Call("LENGTH", Field("Referer"))},
						{Name: "c", Op: AggCountStar},
						{Name: "min_ref", Op: AggMin, Expr: Field("Referer")},
					},
				},
				Having:  Gt(Field("c"), Lit(Int64Value(10))),
				OrderBy: []OrderBySpec{{Field: "l", Desc: true}, {Field: "k", Desc: false}},
				Limit:   25,
			},
		},
		{
			name: "Q28_regexp_replace_referer_unfiltered_with_nulls_and_all_aggs",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "k", Expr: q28KeyExpr}},
					Aggs: []AggSpec{
						{Name: "avg_l", Op: AggAvg, Expr: Call("LENGTH", Field("Referer"))},
						{Name: "sum_l", Op: AggSum, Expr: Call("LENGTH", Field("Referer"))},
						{Name: "min_l", Op: AggMin, Expr: Call("LENGTH", Field("Referer"))},
						{Name: "max_l", Op: AggMax, Expr: Call("LENGTH", Field("Referer"))},
						{Name: "cnt_ref", Op: AggCount, Expr: Field("Referer")},
						{Name: "min_ref", Op: AggMin, Expr: Field("Referer")},
						{Name: "max_ref", Op: AggMax, Expr: Field("Referer")},
						{Name: "c", Op: AggCountStar},
					},
				},
				OrderBy: []OrderBySpec{{Field: "k", Desc: false}},
			},
		},
		{
			name: "general_regexp_replace_dict_groupby",
			plan: QueryPlan{
				Filter: Neq(Field("URL"), Lit(StringValue(""))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{
						Name: "stripped",
						Expr: Call("REGEXP_REPLACE", Field("URL"), Lit(StringValue(`^https?://`)), Lit(StringValue(""))),
					}},
					Aggs: []AggSpec{
						{Name: "avg_l", Op: AggAvg, Expr: Call("LENGTH", Field("URL"))},
						{Name: "c", Op: AggCountStar},
						{Name: "min_u", Op: AggMin, Expr: Field("URL")},
					},
				},
				OrderBy: []OrderBySpec{{Field: "stripped", Desc: false}},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4}
			rowCP, err := Compile(rowCol, mgr, tc.plan, opts)
			if err != nil {
				t.Fatalf("compile row: %v", err)
			}
			want, err := rowCP.Execute(ctx)
			if err != nil {
				t.Fatalf("exec row: %v", err)
			}

			colCP, err := Compile(colCol, mgr, tc.plan, opts)
			if err != nil {
				t.Fatalf("compile col: %v", err)
			}
			got, err := colCP.Execute(ctx)
			if err != nil {
				t.Fatalf("exec col: %v", err)
			}
			if got.Stats.Route != RouteColumnarScan {
				t.Fatalf("route=%s want %s", got.Stats.Route, RouteColumnarScan)
			}
			if got.Stats.PrimaryDocsRead != 0 {
				t.Fatalf("PrimaryDocsRead=%d want 0", got.Stats.PrimaryDocsRead)
			}
			assertRowsEqual(t, tc.name, got.Rows, want.Rows)
		})
	}
}

func TestColumnarDictCountDistinctLimitsAndEmpty(t *testing.T) {
	ctx := context.Background()
	mgr, _, colCol, cleanup := openDictEvalFixtures(t)
	defer cleanup()

	q5Plan := QueryPlan{
		GroupBy: &GroupBySpec{
			Aggs: []AggSpec{{Name: "cd", Op: AggCountDistinct, Expr: Field("SearchPhrase")}},
		},
	}

	// MaxScanDocs enforcement.
	cpScan, err := Compile(colCol, mgr, q5Plan, QueryOptions{
		NullSemantics: NullSemanticsSQL,
		Workers:       4,
		MaxScanDocs:   10,
	})
	if err != nil {
		t.Fatalf("Compile MaxScanDocs: %v", err)
	}
	if _, err := cpScan.Execute(ctx); !errors.Is(err, ErrScanLimitExceeded) {
		t.Fatalf("Q5 MaxScanDocs=10: got err=%v want ErrScanLimitExceeded", err)
	}

	// MaxMemoryBytes enforcement.
	cpMem, err := Compile(colCol, mgr, q5Plan, QueryOptions{
		NullSemantics:  NullSemanticsSQL,
		Workers:        4,
		MaxMemoryBytes: 128,
	})
	if err != nil {
		t.Fatalf("Compile MaxMemoryBytes: %v", err)
	}
	if _, err := cpMem.Execute(ctx); !errors.Is(err, ErrMemoryLimitExceeded) {
		t.Fatalf("Q5 MaxMemoryBytes=128: got err=%v want ErrMemoryLimitExceeded", err)
	}

	// Q28 MaxMemoryBytes enforcement.
	q28Plan := QueryPlan{
		Filter: Neq(Field("Referer"), Lit(StringValue(""))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{
				Name: "k",
				Expr: Call("REGEXP_REPLACE", Field("Referer"), Lit(StringValue(clickBenchURLHostPattern)), Lit(StringValue(`\1`))),
			}},
			Aggs: []AggSpec{
				{Name: "l", Op: AggAvg, Expr: Call("LENGTH", Field("Referer"))},
				{Name: "c", Op: AggCountStar},
				{Name: "min_ref", Op: AggMin, Expr: Field("Referer")},
			},
		},
	}
	cpQ28Mem, err := Compile(colCol, mgr, q28Plan, QueryOptions{
		NullSemantics:  NullSemanticsSQL,
		Workers:        2,
		MaxMemoryBytes: 64,
	})
	if err != nil {
		t.Fatalf("Compile Q28 MaxMemoryBytes: %v", err)
	}
	if _, err := cpQ28Mem.Execute(ctx); !errors.Is(err, ErrMemoryLimitExceeded) {
		t.Fatalf("Q28 MaxMemoryBytes=64: got err=%v want ErrMemoryLimitExceeded", err)
	}
}

func BenchmarkExtractURLHostVsRE2(b *testing.B) {
	samples := [][]byte{
		[]byte("https://www.example.com/foo/bar/baz?x=1&y=2"),
		[]byte("http://docs.golang.org/pkg/regexp/"),
		[]byte("http://no-slash.example.com"),
		[]byte("https://www.google.com/search?q=treedb"),
		[]byte("http://пример.рф/путь"),
		[]byte(""),
	}
	re := regexp.MustCompile(clickBenchURLHostPattern)
	repl := []byte("${1}")

	b.Run("RE2", func(b *testing.B) {
		b.ReportAllocs()
		var sink int
		for i := 0; i < b.N; i++ {
			s := samples[i%len(samples)]
			out := re.ReplaceAll(s, repl)
			sink += len(out)
		}
		_ = sink
	})

	b.Run("FastURLHost", func(b *testing.B) {
		b.ReportAllocs()
		var sink int
		for i := 0; i < b.N; i++ {
			s := samples[i%len(samples)]
			if host, ok := extractURLHostBytes(s); ok {
				sink += len(host)
			} else {
				sink += len(s)
			}
		}
		_ = sink
	})
}

func TestQ28MultiPartAllEmptyStringCountDistinct(t *testing.T) {
	ctx := context.Background()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() {
		_ = d.Close()
		cleanup()
	}()
	mgr := collections.NewCollectionManager(d)
	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "SearchPhrase", "path": "SearchPhrase", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "empty_strings", Options: colOpts}); err != nil {
		t.Fatalf("create: %v", err)
	}
	col, err := mgr.OpenCollection("empty_strings")
	if err != nil {
		t.Fatalf("open col: %v", err)
	}
	// Empty collection -> COUNT(DISTINCT SearchPhrase) == 0.
	q5Plan := QueryPlan{
		GroupBy: &GroupBySpec{
			Aggs: []AggSpec{{Name: "cd", Op: AggCountDistinct, Expr: Field("SearchPhrase")}},
		},
	}
	cp, err := Compile(col, mgr, q5Plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2})
	if err != nil {
		t.Fatalf("compile empty: %v", err)
	}
	res, err := cp.Execute(ctx)
	if err != nil {
		t.Fatalf("exec empty: %v", err)
	}
	if len(res.Rows) != 1 || res.Rows[0].Values[0].I64 != 0 {
		t.Fatalf("empty table COUNT(DISTINCT)=%+v want 0", res.Rows)
	}

	// Insert only empty strings and NULLs -> COUNT(DISTINCT SearchPhrase) == 1.
	ids := [][]byte{[]byte("a"), []byte("b"), []byte("c")}
	docs := [][]byte{[]byte(`{"SearchPhrase":""}`), []byte(`{"SearchPhrase":null}`), []byte(`{"SearchPhrase":""}`)}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	res, err = cp.Execute(ctx)
	if err != nil {
		t.Fatalf("exec empty strings: %v", err)
	}
	if len(res.Rows) != 1 || res.Rows[0].Values[0].I64 != 1 {
		t.Fatalf("all-empty-string COUNT(DISTINCT)=%+v want 1", res.Rows)
	}

	// Oversized single distinct string must fail MaxMemoryBytes before cloning.
	bigVal := bytes.Repeat([]byte("x"), 2048)
	bigDoc, err := json.Marshal(map[string]any{"SearchPhrase": string(bigVal)})
	if err != nil {
		t.Fatalf("marshal bigDoc: %v", err)
	}
	if _, err := col.InsertBatch([][]byte{[]byte("big")}, [][]byte{bigDoc}); err != nil {
		t.Fatalf("InsertBatch big: %v", err)
	}
	cpTight, err := Compile(col, mgr, q5Plan, QueryOptions{
		NullSemantics:  NullSemanticsSQL,
		Workers:        2,
		MaxMemoryBytes: 512,
	})
	if err != nil {
		t.Fatalf("compile tight: %v", err)
	}
	if _, err := cpTight.Execute(ctx); !errors.Is(err, ErrMemoryLimitExceeded) {
		t.Fatalf("oversized string COUNT(DISTINCT) MaxMemoryBytes=512: got err=%v want ErrMemoryLimitExceeded", err)
	}
}
