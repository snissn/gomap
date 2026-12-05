package collections

import (
	"slices"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
)

func TestAnalyzeTextTrigram(t *testing.T) {
	t.Run("basic_and_edge_cases", func(t *testing.T) {
		tests := []struct {
			name string
			in   string
			want []TextToken
		}{
			{
				name: "empty",
				in:   "",
				want: []TextToken{},
			},
			{
				name: "less_than_3_ascii",
				in:   "ab",
				want: []TextToken{},
			},
			{
				name: "less_than_3_utf8",
				in:   "éü",
				want: []TextToken{},
			},
			{
				name: "exact_3_ascii",
				in:   "cat",
				want: []TextToken{
					{Term: "cat", Position: 0, StartOffset: 0, EndOffset: 3},
				},
			},
			{
				name: "concatenate",
				in:   "concatenate",
				want: []TextToken{
					{Term: "con", Position: 0, StartOffset: 0, EndOffset: 3},
					{Term: "onc", Position: 1, StartOffset: 1, EndOffset: 4},
					{Term: "nca", Position: 2, StartOffset: 2, EndOffset: 5},
					{Term: "cat", Position: 3, StartOffset: 3, EndOffset: 6},
					{Term: "ate", Position: 4, StartOffset: 4, EndOffset: 7},
					{Term: "ten", Position: 5, StartOffset: 5, EndOffset: 8},
					{Term: "ena", Position: 6, StartOffset: 6, EndOffset: 9},
					{Term: "nat", Position: 7, StartOffset: 7, EndOffset: 10},
					{Term: "ate", Position: 8, StartOffset: 8, EndOffset: 11},
				},
			},
			{
				name: "punctuation_and_spaces",
				in:   "foo-bar",
				want: []TextToken{
					{Term: "foo", Position: 0, StartOffset: 0, EndOffset: 3},
					{Term: "oo-", Position: 1, StartOffset: 1, EndOffset: 4},
					{Term: "o-b", Position: 2, StartOffset: 2, EndOffset: 5},
					{Term: "-ba", Position: 3, StartOffset: 3, EndOffset: 6},
					{Term: "bar", Position: 4, StartOffset: 4, EndOffset: 7},
				},
			},
			{
				name: "utf8_cafe",
				in:   "CAFÉ",
				want: []TextToken{
					{Term: "caf", Position: 0, StartOffset: 0, EndOffset: 3},
					{Term: "afé", Position: 1, StartOffset: 1, EndOffset: 5},
				},
			},
			{
				name: "unicode_kelvin_sign",
				in:   "\u212aelvin",
				want: []TextToken{
					{Term: "kel", Position: 0, StartOffset: 0, EndOffset: 5},
					{Term: "elv", Position: 1, StartOffset: 3, EndOffset: 6},
					{Term: "lvi", Position: 2, StartOffset: 4, EndOffset: 7},
					{Term: "vin", Position: 3, StartOffset: 5, EndOffset: 8},
				},
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				got, err := AnalyzeText(TextAnalyzerTrigram, tc.in)
				if err != nil {
					t.Fatalf("AnalyzeText(%q): %v", tc.in, err)
				}
				if !slices.Equal(got, tc.want) {
					t.Fatalf("AnalyzeText(%q) = %+v, want %+v", tc.in, got, tc.want)
				}
			})
		}
	})

	t.Run("option_validation", func(t *testing.T) {
		if _, err := AnalyzeTextWithOptions(TextAnalyzerTrigram, nil, "hello"); err != nil {
			t.Fatalf("expected nil options allowed, got %v", err)
		}
		if _, err := AnalyzeTextWithOptions(TextAnalyzerTrigram, &TextAnalyzerOptions{}, "hello"); err != nil {
			t.Fatalf("expected empty options allowed, got %v", err)
		}
		if _, err := AnalyzeTextWithOptions(TextAnalyzerTrigram, &TextAnalyzerOptions{StopWords: []string{"the"}}, "hello"); err == nil {
			t.Fatal("expected stop_words to be rejected for trigram analyzer")
		}
		if _, err := AnalyzeTextWithOptions(TextAnalyzerTrigram, &TextAnalyzerOptions{Stemmer: "english"}, "hello"); err == nil {
			t.Fatal("expected stemmer to be rejected for trigram analyzer")
		}
		if _, err := AnalyzeTextWithOptions(TextAnalyzerTrigram, &TextAnalyzerOptions{Synonyms: map[string][]string{"a": {"b"}}}, "hello"); err == nil {
			t.Fatal("expected synonyms to be rejected for trigram analyzer")
		}
	})
}

func TestCollectionTrigramTextIndexLifecycleAndSearch(t *testing.T) {
	dir := t.TempDir()

	openCol := func(t *testing.T, create bool) (*backenddb.DB, *CollectionManager, *Collection) {
		t.Helper()
		db, err := backenddb.Open(backenddb.Options{Dir: dir})
		if err != nil {
			t.Fatalf("open backend: %v", err)
		}
		mgr := NewCollectionManager(db)
		if create {
			meta := CollectionMeta{
				Name: "docs",
				Options: CollectionOptions{
					DocumentFormat: DocumentFormatJSON,
				},
				TextIndexes: []TextIndexDefinition{{
					Name:           "tri",
					Version:        TextIndexVersionV2,
					Analyzer:       TextAnalyzerTrigram,
					StorePositions: false,
					Fields:         []TextIndexField{{Field: "body"}},
				}},
			}
			if _, err := mgr.CreateCollection(&meta); err != nil {
				_ = mgr.Close()
				_ = db.Close()
				t.Fatalf("CreateCollection: %v", err)
			}
		}
		col, err := mgr.OpenCollection("docs")
		if err != nil {
			_ = mgr.Close()
			_ = db.Close()
			t.Fatalf("OpenCollection: %v", err)
		}
		return db, mgr, col
	}

	searchIDs := func(t *testing.T, col *Collection, query string) []string {
		t.Helper()
		res, err := col.SearchText(TextSearchOptions{
			IndexName: "tri",
			Query:     query,
			QueryMode: TextSearchQueryModeLiteral,
			Operator:  TextSearchOperatorAND,
			TopK:      10,
		})
		if err != nil {
			t.Fatalf("SearchText(%q): %v", query, err)
		}
		ids := make([]string, 0, len(res.Results))
		for _, r := range res.Results {
			ids = append(ids, string(r.DocumentID))
		}
		slices.Sort(ids)
		return ids
	}

	db, mgr, col := openCol(t, true)
	docs := []struct {
		id  string
		raw string
	}{
		{"d-cat", `{"body":"cat"}`},
		{"d-concat", `{"body":"concatenate strings"}`},
		{"d-hyphen", `{"body":"prefix foo-bar suffix"}`},
		{"d-cafe", `{"body":"CAFÉ espresso"}`},
		{"d-del", `{"body":"cat temporary"}`},
	}
	for _, doc := range docs {
		if _, err := col.Insert([]byte(doc.id), []byte(doc.raw)); err != nil {
			t.Fatalf("Insert %s: %v", doc.id, err)
		}
	}

	if got := searchIDs(t, col, "cat"); !slices.Equal(got, []string{"d-cat", "d-concat", "d-del"}) {
		t.Fatalf("query 'cat' got %v, want [d-cat d-concat d-del]", got)
	}
	if got := searchIDs(t, col, "foo-bar"); !slices.Equal(got, []string{"d-hyphen"}) {
		t.Fatalf("query 'foo-bar' got %v, want [d-hyphen]", got)
	}
	if got := searchIDs(t, col, "café"); !slices.Equal(got, []string{"d-cafe"}) {
		t.Fatalf("query 'café' got %v, want [d-cafe]", got)
	}

	// Update d-cat so it no longer contains "cat", and delete d-del.
	if _, _, err := col.Update([]byte("d-cat"), func([]byte) ([]byte, bool, error) {
		return []byte(`{"body":"doggy"}`), true, nil
	}); err != nil {
		t.Fatalf("Update d-cat: %v", err)
	}
	if err := col.Delete([]byte("d-del")); err != nil {
		t.Fatalf("Delete d-del: %v", err)
	}

	if got := searchIDs(t, col, "cat"); !slices.Equal(got, []string{"d-concat"}) {
		t.Fatalf("after update/delete query 'cat' got %v, want [d-concat]", got)
	}
	if got := searchIDs(t, col, "doggy"); !slices.Equal(got, []string{"d-cat"}) {
		t.Fatalf("after update query 'doggy' got %v, want [d-cat]", got)
	}

	// Close and reopen to verify persistence.
	if err := mgr.Close(); err != nil {
		t.Fatalf("mgr.Close: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("db.Close: %v", err)
	}

	db2, mgr2, col2 := openCol(t, false)
	defer func() {
		_ = mgr2.Close()
		_ = db2.Close()
	}()

	if got := searchIDs(t, col2, "cat"); !slices.Equal(got, []string{"d-concat"}) {
		t.Fatalf("after reopen query 'cat' got %v, want [d-concat]", got)
	}
	if got := searchIDs(t, col2, "foo-bar"); !slices.Equal(got, []string{"d-hyphen"}) {
		t.Fatalf("after reopen query 'foo-bar' got %v, want [d-hyphen]", got)
	}
	if got := searchIDs(t, col2, "café"); !slices.Equal(got, []string{"d-cafe"}) {
		t.Fatalf("after reopen query 'café' got %v, want [d-cafe]", got)
	}
	if got := searchIDs(t, col2, "doggy"); !slices.Equal(got, []string{"d-cat"}) {
		t.Fatalf("after reopen query 'doggy' got %v, want [d-cat]", got)
	}
}
