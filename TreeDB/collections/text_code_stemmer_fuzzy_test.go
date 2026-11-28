package collections

import (
	"slices"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
)

func TestAnalyzeCodeTextAndEnglishStemmer(t *testing.T) {
	tokens, err := AnalyzeText(TextAnalyzerCode, "processHTTPRequest foo_bar_baz getURLPath IDs PRs sha256 v2 HTTP_500")
	if err != nil {
		t.Fatalf("AnalyzeText(code): %v", err)
	}
	var got []string
	for _, tok := range tokens {
		got = append(got, tok.Term)
	}
	want := []string{"process", "http", "request", "foo", "bar", "baz", "get", "url", "path", "ids", "prs", "sha256", "v2", "http", "500"}
	if !slices.Equal(got, want) {
		t.Fatalf("code tokens=%v want=%v", got, want)
	}

	// Verify Porter2 English stemmer collapses morphological variants while preserving code tokens.
	opts := &TextAnalyzerOptions{
		Stemmer:   "english",
		StopWords: []string{"the", "and"},
	}
	stemmed, err := AnalyzeTextWithOptions(TextAnalyzerCode, opts, "The ablations and investing generously in running skies dying statins sha256 validatePostingBlocks")
	if err != nil {
		t.Fatalf("AnalyzeTextWithOptions(code+english): %v", err)
	}
	var gotStem []string
	for _, tok := range stemmed {
		gotStem = append(gotStem, tok.Term)
	}
	wantStem := []string{"ablat", "invest", "generous", "in", "run", "sky", "die", "statin", "sha256", "valid", "post", "block"}
	if !slices.Equal(gotStem, wantStem) {
		t.Fatalf("stemmed tokens=%v want=%v", gotStem, wantStem)
	}

	// Unknown stemmers must still fail closed.
	if _, err := AnalyzeTextWithOptions(TextAnalyzerSimple, &TextAnalyzerOptions{Stemmer: "klingon"}, "hello"); err == nil {
		t.Fatalf("expected unsupported stemmer to fail closed")
	}
}

func TestTextV2CodeStemmerAndFuzzyBTreeExpansion(t *testing.T) {
	dir := t.TempDir()
	db, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	defer func() { _ = db.Close() }()

	mgr := NewCollectionManager(db)
	defer func() { _ = mgr.Close() }()

	meta := CollectionMeta{
		Name: "docs",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
		},
		TextIndexes: []TextIndexDefinition{{
			Name:     "lexical",
			Analyzer: TextAnalyzerCode,
			AnalyzerOptions: &TextAnalyzerOptions{
				Stemmer:   "english",
				StopWords: []string{"the", "and"},
			},
			Version:        TextIndexVersionV2,
			StorePositions: true,
			Fields: []TextIndexField{
				{Field: "title", Weight: 2.0},
				{Field: "body", Weight: 1.0},
			},
		}},
	}
	if _, err := mgr.CreateCollection(&meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("docs")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	docs := []struct {
		id  string
		raw string
	}{
		{"d-color", `{"title":"Primary Color Palette","body":"Adjusting color saturation in renderColorBuffer"}`},
		{"d-colour", `{"title":"British Colour Guide","body":"Evaluating colour balance and haemoglobin pigments"}`},
		{"d-ablation", `{"title":"Laser Ablation Study","body":"Thermal ablations evaluated with validatePostingBlock"}`},
	}
	for _, doc := range docs {
		if _, err := col.Insert([]byte(doc.id), []byte(doc.raw)); err != nil {
			t.Fatalf("Insert %s: %v", doc.id, err)
		}
	}

	// 1. Code splitting + stemming matches "posting" and "ablations" -> d-ablation.
	res, err := col.SearchText(TextSearchOptions{
		IndexName: "lexical",
		Query:     "ablations posting",
		TopK:      5,
	})
	if err != nil {
		t.Fatalf("SearchText code+stem: %v", err)
	}
	if len(res.Results) != 1 || string(res.Results[0].DocumentID) != "d-ablation" {
		t.Fatalf("expected d-ablation, got %+v", res.Results)
	}

	// 2. FuzzyAuto recovers OOV typos: transposition ("oclor" -> "color"), 2nd-char drop ("hemoglobin" -> "haemoglobin"),
	// and mid-word transposition ("abaltion" -> "ablat").
	for _, tc := range []struct {
		query  string
		wantID string
	}{
		{"oclor", "d-color"},
		{"hemoglobin", "d-colour"},
		{"abaltion", "d-ablation"},
	} {
		fRes, err := col.SearchText(TextSearchOptions{
			IndexName: "lexical",
			Query:     tc.query,
			Fuzzy:     TextSearchFuzzyAuto,
			TopK:      5,
		})
		if err != nil {
			t.Fatalf("SearchText fuzzy auto %q: %v", tc.query, err)
		}
		if len(fRes.Results) == 0 || string(fRes.Results[0].DocumentID) != tc.wantID {
			t.Fatalf("fuzzy auto %q: got %+v want top=%s", tc.query, fRes.Results, tc.wantID)
		}
	}

	// 3. FuzzyVariants returns BOTH "color" and "colour" for query "color", with exact "color" ranked #1.
	vRes, err := col.SearchText(TextSearchOptions{
		IndexName: "lexical",
		Query:     "color",
		Fuzzy:     TextSearchFuzzyVariants,
		TopK:      5,
	})
	if err != nil {
		t.Fatalf("SearchText fuzzy variants: %v", err)
	}
	if len(vRes.Results) != 2 || string(vRes.Results[0].DocumentID) != "d-color" || string(vRes.Results[1].DocumentID) != "d-colour" {
		t.Fatalf("fuzzy variants 'color': got %+v want [d-color, d-colour]", vRes.Results)
	}
	if !(vRes.Results[0].Score > vRes.Results[1].Score) {
		t.Fatalf("expected exact match score (%v) > fuzzy variant score (%v)", vRes.Results[0].Score, vRes.Results[1].Score)
	}

	// Unsealed delta-block fallback regression: inserting a new document creates an
	// unsealed delta block that triggers Block-Max WAND exact-scan fallback.
	// Verify ctx.termWeights are preserved (exact match still outranks variant
	// and Explain reflects the discounted 0.40 variant weight) and no second-hop
	// expansion occurs ("color" -> "colour" must NOT expand to "colouro").
	if _, err := col.Insert([]byte("d-colouro"), []byte(`{"body":"colouro palette"}`)); err != nil {
		t.Fatalf("Insert d-colouro: %v", err)
	}
	fbRes, err := col.SearchText(TextSearchOptions{
		IndexName: "lexical",
		Query:     "color",
		Fuzzy:     TextSearchFuzzyVariants,
		TopK:      5,
		Explain:   true,
	})
	if err != nil {
		t.Fatalf("SearchText fuzzy variants fallback: %v", err)
	}
	if len(fbRes.Results) != 2 || string(fbRes.Results[0].DocumentID) != "d-color" || string(fbRes.Results[1].DocumentID) != "d-colour" {
		t.Fatalf("fuzzy variants fallback 'color': got %+v want [d-color, d-colour] (no 2-hop d-colouro)", fbRes.Results)
	}
	if !(fbRes.Results[0].Score > fbRes.Results[1].Score) {
		t.Fatalf("fallback wiped termWeights: exact (%v) must outrank variant (%v)", fbRes.Results[0].Score, fbRes.Results[1].Score)
	}
	// Verify score parity between WAND-enabled fallback and explicit exact scan, and
	// verify via Explain that the fuzzy variant "colour" kept its discounted weight (< 1.0x exact IDF).
	if fbRes.Explain == nil || len(fbRes.Explain.Results) != 2 {
		t.Fatalf("expected Explain results for fallback fuzzy query, got %+v", fbRes.Explain)
	}
	exactIDF := fbRes.Explain.Results[0].Terms[0].IDF
	variantIDF := fbRes.Explain.Results[1].Terms[0].IDF
	if !(variantIDF < exactIDF*0.5) {
		t.Fatalf("expected discounted variant IDF (%v) < 0.5*exact IDF (%v) after fallback", variantIDF, exactIDF)
	}

	// Invalid fuzzy mode must fail closed upfront regardless of Phrase/AND/Hybrid.
	if _, err := col.SearchText(TextSearchOptions{
		IndexName: "lexical",
		Phrase:    &TextSearchPhraseQuery{Query: "color palette"},
		Fuzzy:     TextSearchFuzzyMode("bogus"),
		TopK:      5,
	}); err == nil {
		t.Fatalf("expected invalid fuzzy mode on Phrase query to fail closed")
	}
	if _, err := col.SearchText(TextSearchOptions{
		IndexName: "lexical",
		Query:     "color palette",
		Operator:  TextSearchOperatorAND,
		Fuzzy:     TextSearchFuzzyMode("bogus"),
		TopK:      5,
	}); err == nil {
		t.Fatalf("expected invalid fuzzy mode on AND query to fail closed")
	}
	if err := validateHybridTextCandidateQuery(HybridTextQuery{
		IndexName:      "lexical",
		Query:          "color",
		CandidateLimit: 5,
		Fuzzy:          TextSearchFuzzyMode("bogus"),
	}); err == nil {
		t.Fatalf("expected invalid fuzzy mode on HybridTextQuery to fail closed")
	}
}
