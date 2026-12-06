package collections

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"os"
	"sort"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/durabilitycut"
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
)

const (
	indexParityColName      = "sf_index_parity"
	indexParityTextName     = "lexical_v2"
	indexParityVectorName   = "emb_vec"
	indexParityCategoryIdx  = "category_idx"
	indexParityScoreIdx     = "score_idx"
	indexParityVectorDims   = 4
	indexParityVectorEps    = 1e-4
	indexParityScoreBuckets = 5
)

var (
	indexParityCategories = []string{"alpha_cat", "beta_cat", "gamma_cat", "delta_cat"}
	indexParityVocab      = []string{"amber", "beacon", "cobalt", "dynamo", "ember", "falcon", "granite", "harbor"}
)

type indexParityDoc struct {
	ID        string    `json:"_id"`
	Category  string    `json:"category"`
	Score     int64     `json:"score"`
	Title     string    `json:"title"`
	Body      string    `json:"body"`
	Embedding []float32 `json:"embedding"`
	Revision  int64     `json:"revision"`
}

func (d indexParityDoc) canonicalJSON() []byte {
	b, err := json.Marshal(d)
	if err != nil {
		panic(fmt.Sprintf("marshal indexParityDoc: %v", err))
	}
	return b
}

func mustParseIndexParityDoc(t *testing.T, raw []byte) indexParityDoc {
	t.Helper()
	var doc indexParityDoc
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("unmarshal indexParityDoc %q: %v", string(raw), err)
	}
	return doc
}

func indexParityUnitVector(rng *rand.Rand) []float32 {
	v := make([]float32, indexParityVectorDims)
	var sumSq float64
	for i := range v {
		x := float32(rng.Float64()*2.0 - 1.0)
		if math.Abs(float64(x)) < 0.05 {
			x = 0.25
		}
		v[i] = x
		sumSq += float64(x) * float64(x)
	}
	norm := float32(math.Sqrt(sumSq))
	if norm == 0 {
		v[0] = 1
		return v
	}
	for i := range v {
		v[i] /= norm
	}
	return v
}

func indexParityCosineSimilarity(a, b []float32) float64 {
	var dot, na, nb float64
	for i := range a {
		fa, fb := float64(a[i]), float64(b[i])
		dot += fa * fb
		na += fa * fa
		nb += fb * fb
	}
	if na == 0 || nb == 0 {
		return 0
	}
	return dot / (math.Sqrt(na) * math.Sqrt(nb))
}

func indexParityGenText(rng *rand.Rand, minWords, maxWords int) string {
	n := minWords + rng.Intn(maxWords-minWords+1)
	words := make([]string, n)
	for i := 0; i < n; i++ {
		words[i] = indexParityVocab[rng.Intn(len(indexParityVocab))]
	}
	return strings.Join(words, " ")
}

func indexParityGenDoc(rng *rand.Rand, id string, rev int64) indexParityDoc {
	return indexParityDoc{
		ID:        id,
		Category:  indexParityCategories[rng.Intn(len(indexParityCategories))],
		Score:     int64((rng.Intn(indexParityScoreBuckets) + 1) * 10),
		Title:     indexParityGenText(rng, 2, 3),
		Body:      indexParityGenText(rng, 3, 5),
		Embedding: indexParityUnitVector(rng),
		Revision:  rev,
	}
}

func indexParityDocTokens(doc indexParityDoc) (titleTokens, bodyTokens []string) {
	return strings.Fields(doc.Title), strings.Fields(doc.Body)
}

func indexParityDocHasTerm(doc indexParityDoc, term string) bool {
	tt, bt := indexParityDocTokens(doc)
	for _, w := range tt {
		if w == term {
			return true
		}
	}
	for _, w := range bt {
		if w == term {
			return true
		}
	}
	return false
}

func indexParityFieldMatchesPhrase(tokens []string, phrase []string, slop int) bool {
	if len(phrase) == 0 || len(tokens) < len(phrase) {
		return false
	}
	if len(phrase) == 1 {
		for _, tok := range tokens {
			if tok == phrase[0] {
				return true
			}
		}
		return false
	}
	// Bounded ordered phrase match with total extra intervening tokens <= slop.
	var matchFrom func(posIdx, phraseIdx, usedSlop int) bool
	matchFrom = func(posIdx, phraseIdx, usedSlop int) bool {
		if phraseIdx == len(phrase) {
			return true
		}
		for next := posIdx; next < len(tokens); next++ {
			extra := next - posIdx
			if usedSlop+extra > slop {
				return false
			}
			if tokens[next] == phrase[phraseIdx] {
				if matchFrom(next+1, phraseIdx+1, usedSlop+extra) {
					return true
				}
			}
		}
		return false
	}
	for i := 0; i < len(tokens); i++ {
		if tokens[i] == phrase[0] {
			if matchFrom(i+1, 1, 0) {
				return true
			}
		}
	}
	return false
}

func indexParityDocMatchesPhrase(doc indexParityDoc, phrase []string, slop int) bool {
	tt, bt := indexParityDocTokens(doc)
	return indexParityFieldMatchesPhrase(tt, phrase, slop) || indexParityFieldMatchesPhrase(bt, phrase, slop)
}

type indexParityMode uint8

const (
	indexParityModeHybridAllIndexes indexParityMode = iota
	indexParityModeColumnShredded
)

type indexParityConfig struct {
	name            string
	mode            indexParityMode
	seed            int64
	steps           int
	keyCount        int
	reopenEvery     int
	injectFaultStep int
}

// buildIndexParityMeta constructs the CollectionMeta via JSON so the typed-column
// schema uses canonical JSON keys without introducing legacy Go type identifiers.
func buildIndexParityMeta(t *testing.T, mode indexParityMode) CollectionMeta {
	t.Helper()
	var raw string
	switch mode {
	case indexParityModeHybridAllIndexes:
		raw = `{
			"name": "sf_index_parity",
			"options": {
				"document_format": "json",
				"primary_layout": "row",
				"column_store": {
					"enabled": true,
					"retained_payload": "full",
					"retained_payload_encoding": "json",
					"columns": [
						{"name": "score", "path": "score", "value_type": "int64"},
						{"name": "category", "path": "category", "value_type": "string"},
						{"name": "embedding", "path": "embedding", "value_type": "float32_vector", "vector_dims": 4, "owner": "typed_column_part"}
					]
				}
			},
			"indexes": [
				{"name": "category_idx", "field": "category", "value_type": "string"},
				{"name": "score_idx", "field": "score", "value_type": "int64"}
			],
			"text_indexes": [
				{
					"name": "lexical_v2",
					"version": "v2",
					"store_positions": true,
					"fields": [
						{"field": "title", "weight": 3},
						{"field": "body", "weight": 1}
					]
				}
			],
			"vector_indexes": [
				{
					"name": "emb_vec",
					"field": "embedding",
					"metric": "cosine",
					"dimensions": 4,
					"m": 8,
					"strategy": "column_graph"
				}
			]
		}`
	case indexParityModeColumnShredded:
		raw = `{
			"name": "sf_index_parity",
			"options": {
				"document_format": "json",
				"primary_layout": "column_shredded",
				"column_store": {
					"enabled": true,
					"retained_payload": "non-column",
					"retained_payload_encoding": "semantic-stream-v1",
					"reconstruction": "retained-payload-and-columns",
					"columns": [
						{"name": "score", "path": "score", "value_type": "int64"},
						{"name": "category", "path": "category", "value_type": "string"}
					]
				}
			}
		}`
	default:
		t.Fatalf("unknown indexParityMode %d", mode)
	}
	var meta CollectionMeta
	if err := json.Unmarshal([]byte(raw), &meta); err != nil {
		t.Fatalf("unmarshal indexParity CollectionMeta: %v", err)
	}
	return meta
}

func assertParityIDSetEqual(t *testing.T, label string, got [][]byte, want map[string]struct{}) {
	t.Helper()
	gotSet := make(map[string]struct{}, len(got))
	for _, id := range got {
		s := string(id)
		if _, dup := gotSet[s]; dup {
			t.Fatalf("%s: duplicate ID %q in result set", label, s)
		}
		gotSet[s] = struct{}{}
	}
	if len(gotSet) != len(want) {
		t.Fatalf("%s: id count=%d (%v), want %d (%v)",
			label, len(gotSet), sortedStringKeys(gotSet), len(want), sortedStringKeys(want))
	}
	for id := range want {
		if _, ok := gotSet[id]; !ok {
			t.Fatalf("%s: missing expected id %q (got=%v want=%v)",
				label, id, sortedStringKeys(gotSet), sortedStringKeys(want))
		}
	}
}

func sortedStringKeys(m map[string]struct{}) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func assertIndexParityDocEqual(t *testing.T, label string, gotDoc, wantDoc indexParityDoc) {
	t.Helper()
	if gotDoc.ID != wantDoc.ID || gotDoc.Category != wantDoc.Category || gotDoc.Score != wantDoc.Score ||
		gotDoc.Title != wantDoc.Title || gotDoc.Body != wantDoc.Body || gotDoc.Revision != wantDoc.Revision {
		t.Fatalf("%s: doc=%+v, want %+v", label, gotDoc, wantDoc)
	}
	if len(gotDoc.Embedding) != len(wantDoc.Embedding) {
		t.Fatalf("%s: embedding len=%d, want %d", label, len(gotDoc.Embedding), len(wantDoc.Embedding))
	}
	for i := range wantDoc.Embedding {
		if math.Abs(float64(gotDoc.Embedding[i]-wantDoc.Embedding[i])) > 1e-5 {
			t.Fatalf("%s: embedding[%d]=%v, want %v", label, i, gotDoc.Embedding[i], wantDoc.Embedding[i])
		}
	}
}

func verifyIndexParityAgainstOracle(
	t *testing.T,
	ctx context.Context,
	col *Collection,
	mode indexParityMode,
	liveDocs map[string]indexParityDoc,
	keySpace []string,
	rng *rand.Rand,
	label string,
) {
	t.Helper()

	// 1. Primary document parity for every key in keySpace.
	for _, id := range keySpace {
		wantDoc, wantExists := liveDocs[id]
		raw, found, err := col.GetInto([]byte(id), nil)
		if err != nil {
			t.Fatalf("%s: GetInto(%s): %v", label, id, err)
		}
		if found != wantExists {
			t.Fatalf("%s: GetInto(%s) found=%v, want %v", label, id, found, wantExists)
		}
		if !wantExists {
			continue
		}
		gotDoc := mustParseIndexParityDoc(t, raw)
		assertIndexParityDocEqual(t, fmt.Sprintf("%s:GetInto(%s)", label, id), gotDoc, wantDoc)
	}

	// 2. Scalar / columnar equality and range index parity (hybrid mode has scalar indexes).
	if mode == indexParityModeHybridAllIndexes {
		for _, cat := range indexParityCategories {
			want := make(map[string]struct{})
			for id, doc := range liveDocs {
				if doc.Category == cat {
					want[id] = struct{}{}
				}
			}
			gotIDs, err := col.FindByIndexValue(indexParityCategoryIdx, cat)
			if err != nil {
				t.Fatalf("%s: FindByIndexValue(%s=%q): %v", label, indexParityCategoryIdx, cat, err)
			}
			assertParityIDSetEqual(t, label+":category="+cat, gotIDs, want)
		}

		// Range queries over score_idx: [20, 40] inclusive and (10, 50) exclusive.
		type scoreRangeCase struct {
			lo, hi       int64
			loInc, hiInc bool
		}
		for _, rc := range []scoreRangeCase{
			{lo: 20, hi: 40, loInc: true, hiInc: true},
			{lo: 10, hi: 50, loInc: false, hiInc: false},
		} {
			want := make(map[string]struct{})
			for id, doc := range liveDocs {
				loOK := (rc.loInc && doc.Score >= rc.lo) || (!rc.loInc && doc.Score > rc.lo)
				hiOK := (rc.hiInc && doc.Score <= rc.hi) || (!rc.hiInc && doc.Score < rc.hi)
				if loOK && hiOK {
					want[id] = struct{}{}
				}
			}
			gotIDs, truncated, err := col.FindByIndexRange(indexParityScoreIdx, IndexRangeOptions{
				Lower: IndexRangeBound{Value: rc.lo, Inclusive: rc.loInc},
				Upper: IndexRangeBound{Value: rc.hi, Inclusive: rc.hiInc},
			})
			if err != nil {
				t.Fatalf("%s: FindByIndexRange(score %d..%d): %v", label, rc.lo, rc.hi, err)
			}
			if truncated {
				t.Fatalf("%s: FindByIndexRange(score %d..%d) unexpectedly truncated", label, rc.lo, rc.hi)
			}
			assertParityIDSetEqual(t, fmt.Sprintf("%s:score_range_%d_%d", label, rc.lo, rc.hi), gotIDs, want)
		}
	}

	// 3. Filter scan parity (compound equality + range predicate via ScanDocumentsByFilter).
	targetCat := indexParityCategories[rng.Intn(len(indexParityCategories))]
	minScore := int64(20)
	maxScore := int64(40)
	wantFilter := make(map[string]struct{})
	for id, doc := range liveDocs {
		if doc.Category == targetCat && doc.Score >= minScore && doc.Score <= maxScore {
			wantFilter[id] = struct{}{}
		}
	}
	filterRecs, filterTrunc, err := col.ScanDocumentsByFilter(ctx, DocumentFilter{
		Predicates: []FieldPredicate{
			{Field: "category", Op: FilterOpEq, Value: FieldString(targetCat)},
			{Field: "score", Op: FilterOpGte, Value: FieldInt64(minScore)},
			{Field: "score", Op: FilterOpLte, Value: FieldInt64(maxScore)},
		},
	}, 0, 0)
	if err != nil {
		t.Fatalf("%s: ScanDocumentsByFilter(cat=%s score=%d..%d): %v", label, targetCat, minScore, maxScore, err)
	}
	if filterTrunc {
		t.Fatalf("%s: ScanDocumentsByFilter unexpectedly truncated", label)
	}
	filterIDs := make([][]byte, len(filterRecs))
	for i, rec := range filterRecs {
		filterIDs[i] = rec.ID
	}
	assertParityIDSetEqual(t, fmt.Sprintf("%s:filter(cat=%s,score=%d..%d)", label, targetCat, minScore, maxScore), filterIDs, wantFilter)

	if mode != indexParityModeHybridAllIndexes {
		return
	}

	// 4. text-v2 full-text search parity: OR terms, AND terms, exact phrase (slop=0), slop-1 phrase.
	w1 := indexParityVocab[rng.Intn(len(indexParityVocab))]
	w2 := indexParityVocab[(rng.Intn(len(indexParityVocab)-1)+1)%len(indexParityVocab)]
	if w1 == w2 {
		w2 = indexParityVocab[(len(indexParityVocab) - 1)]
	}

	// 4a. Single-term & OR query.
	wantOR := make(map[string]struct{})
	for id, doc := range liveDocs {
		if indexParityDocHasTerm(doc, w1) || indexParityDocHasTerm(doc, w2) {
			wantOR[id] = struct{}{}
		}
	}
	orResp, err := col.SearchText(TextSearchOptions{
		IndexName:        indexParityTextName,
		Query:            w1 + " " + w2,
		Operator:         TextSearchOperatorOR,
		TopK:             128,
		IncludeDocuments: true,
	})
	if err != nil {
		t.Fatalf("%s: SearchText(OR %q %q): %v", label, w1, w2, err)
	}
	orIDs := make([][]byte, 0, len(orResp.Results))
	for _, hit := range orResp.Results {
		orIDs = append(orIDs, hit.DocumentID)
		if wantDoc, ok := liveDocs[string(hit.DocumentID)]; ok {
			gotDoc := mustParseIndexParityDoc(t, hit.Document)
			assertIndexParityDocEqual(t, fmt.Sprintf("%s:SearchText(OR %s)", label, hit.DocumentID), gotDoc, wantDoc)
		}
	}
	assertParityIDSetEqual(t, fmt.Sprintf("%s:text_or(%s,%s)", label, w1, w2), orIDs, wantOR)

	// 4b. AND query.
	wantAND := make(map[string]struct{})
	for id, doc := range liveDocs {
		if indexParityDocHasTerm(doc, w1) && indexParityDocHasTerm(doc, w2) {
			wantAND[id] = struct{}{}
		}
	}
	andResp, err := col.SearchText(TextSearchOptions{
		IndexName: indexParityTextName,
		Query:     w1 + " " + w2,
		Operator:  TextSearchOperatorAND,
		TopK:      128,
	})
	if err != nil {
		t.Fatalf("%s: SearchText(AND %q %q): %v", label, w1, w2, err)
	}
	andIDs := make([][]byte, 0, len(andResp.Results))
	for _, hit := range andResp.Results {
		andIDs = append(andIDs, hit.DocumentID)
	}
	assertParityIDSetEqual(t, fmt.Sprintf("%s:text_and(%s,%s)", label, w1, w2), andIDs, wantAND)

	// 4c. Phrase queries (slop=0 and slop=1), deterministically picking a phrase from sorted live docs when available.
	phraseWords := []string{w1, w2}
	for _, id := range keySpace {
		doc, ok := liveDocs[id]
		if !ok {
			continue
		}
		bt := strings.Fields(doc.Body)
		if len(bt) >= 2 {
			phraseWords = []string{bt[0], bt[1]}
			break
		}
	}
	for _, slop := range []int{0, 1} {
		wantPhrase := make(map[string]struct{})
		for id, doc := range liveDocs {
			if indexParityDocMatchesPhrase(doc, phraseWords, slop) {
				wantPhrase[id] = struct{}{}
			}
		}
		pResp, err := col.SearchText(TextSearchOptions{
			IndexName: indexParityTextName,
			Phrase: &TextSearchPhraseQuery{
				Query: strings.Join(phraseWords, " "),
				Slop:  slop,
			},
			TopK: 128,
		})
		if err != nil {
			t.Fatalf("%s: SearchText(phrase=%q slop=%d): %v", label, strings.Join(phraseWords, " "), slop, err)
		}
		pIDs := make([][]byte, 0, len(pResp.Results))
		for _, hit := range pResp.Results {
			pIDs = append(pIDs, hit.DocumentID)
		}
		assertParityIDSetEqual(t, fmt.Sprintf("%s:text_phrase(%s,slop=%d)", label, strings.Join(phraseWords, "_"), slop), pIDs, wantPhrase)
	}

	// 5. Vector index search parity (exact-bitmap filtered search + unfiltered search + hybrid search).
	if len(liveDocs) == 0 {
		return
	}
	qVec := indexParityUnitVector(rng)
	type scoredDoc struct {
		id  string
		sim float64
	}
	scoreSubset := func(filter func(id string, doc indexParityDoc) bool) []scoredDoc {
		var scored []scoredDoc
		for id, doc := range liveDocs {
			if filter != nil && !filter(id, doc) {
				continue
			}
			scored = append(scored, scoredDoc{id: id, sim: indexParityCosineSimilarity(qVec, doc.Embedding)})
		}
		sort.Slice(scored, func(i, j int) bool {
			if math.Abs(scored[i].sim-scored[j].sim) > 1e-6 {
				return scored[i].sim > scored[j].sim
			}
			return scored[i].id < scored[j].id
		})
		return scored
	}

	// 5a. Filtered exact-bitmap vector search over a category allow-set.
	var allowBytes [][]byte
	allowMap := make(map[string]struct{})
	for id, doc := range liveDocs {
		if doc.Category == targetCat {
			allowBytes = append(allowBytes, []byte(id))
			allowMap[id] = struct{}{}
		}
	}
	if len(allowBytes) > 0 {
		topK := min(5, len(allowBytes))
		oracleFiltered := scoreSubset(func(id string, _ indexParityDoc) bool {
			_, ok := allowMap[id]
			return ok
		})
		fResp, err := col.SearchVectorIndexFiltered(ctx, VectorIndexSearchOptions{
			IndexName:        indexParityVectorName,
			Query:            qVec,
			TopK:             topK,
			EfSearch:         64,
			IncludeDocuments: true,
		}, NewSortedDocIDSet(allowBytes))
		if err != nil {
			t.Fatalf("%s: SearchVectorIndexFiltered: %v", label, err)
		}
		if len(fResp.Results) != topK {
			t.Fatalf("%s: SearchVectorIndexFiltered len=%d, want %d", label, len(fResp.Results), topK)
		}
		cutoffSim := oracleFiltered[topK-1].sim
		seen := make(map[string]struct{}, len(fResp.Results))
		prevScore := math.Inf(1)
		for i, hit := range fResp.Results {
			id := string(hit.ID)
			if _, ok := allowMap[id]; !ok {
				t.Fatalf("%s: SearchVectorIndexFiltered[%d] returned disallowed/deleted id %q", label, i, id)
			}
			if _, dup := seen[id]; dup {
				t.Fatalf("%s: SearchVectorIndexFiltered duplicate id %q", label, id)
			}
			seen[id] = struct{}{}
			wantDoc := liveDocs[id]
			gotDoc := mustParseIndexParityDoc(t, hit.Document)
			assertIndexParityDocEqual(t, fmt.Sprintf("%s:SearchVectorIndexFiltered[%d](%s)", label, i, id), gotDoc, wantDoc)
			actualSim := indexParityCosineSimilarity(qVec, wantDoc.Embedding)
			if math.Abs(hit.Score-actualSim) > indexParityVectorEps {
				t.Fatalf("%s: SearchVectorIndexFiltered[%d] id=%s score=%f, want cosine=%f", label, i, id, hit.Score, actualSim)
			}
			if hit.Score > prevScore+indexParityVectorEps {
				t.Fatalf("%s: SearchVectorIndexFiltered[%d] id=%s out-of-order score=%f > prev=%f", label, i, id, hit.Score, prevScore)
			}
			prevScore = hit.Score
			if actualSim+indexParityVectorEps < cutoffSim {
				t.Fatalf("%s: SearchVectorIndexFiltered[%d] id=%s sim=%f below exact top-%d cutoff %f", label, i, id, actualSim, topK, cutoffSim)
			}
		}
	}

	// 5b. Unfiltered vector search: verify zero deleted/stale docs, exact document content, score accuracy, order, and top-K match.
	topK := min(5, len(liveDocs))
	oracleAll := scoreSubset(nil)
	vResp, err := col.SearchVectorIndex(VectorIndexSearchOptions{
		IndexName:        indexParityVectorName,
		Query:            qVec,
		TopK:             topK,
		EfSearch:         64,
		IncludeDocuments: true,
	})
	if err != nil {
		t.Fatalf("%s: SearchVectorIndex: %v", label, err)
	}
	if len(vResp.Results) != topK {
		t.Fatalf("%s: SearchVectorIndex len=%d, want %d", label, len(vResp.Results), topK)
	}
	cutoffAll := oracleAll[topK-1].sim
	seenVec := make(map[string]struct{}, len(vResp.Results))
	prevVecScore := math.Inf(1)
	for i, hit := range vResp.Results {
		id := string(hit.ID)
		wantDoc, ok := liveDocs[id]
		if !ok {
			t.Fatalf("%s: SearchVectorIndex[%d] returned deleted/nonexistent id %q", label, i, id)
		}
		if _, dup := seenVec[id]; dup {
			t.Fatalf("%s: SearchVectorIndex duplicate id %q", label, id)
		}
		seenVec[id] = struct{}{}
		gotDoc := mustParseIndexParityDoc(t, hit.Document)
		assertIndexParityDocEqual(t, fmt.Sprintf("%s:SearchVectorIndex[%d](%s)", label, i, id), gotDoc, wantDoc)
		actualSim := indexParityCosineSimilarity(qVec, wantDoc.Embedding)
		if math.Abs(hit.Score-actualSim) > indexParityVectorEps {
			t.Fatalf("%s: SearchVectorIndex[%d] id=%s score=%f, want cosine=%f", label, i, id, hit.Score, actualSim)
		}
		if hit.Score > prevVecScore+indexParityVectorEps {
			t.Fatalf("%s: SearchVectorIndex[%d] id=%s out-of-order score=%f > prev=%f", label, i, id, hit.Score, prevVecScore)
		}
		prevVecScore = hit.Score
		if actualSim+indexParityVectorEps < cutoffAll {
			t.Fatalf("%s: SearchVectorIndex[%d] id=%s sim=%f below top-%d cutoff %f", label, i, id, actualSim, topK, cutoffAll)
		}
	}

	// 5c. Hybrid search combining text-v2 + vector + scalar filter: verify non-empty when eligible
	// docs exist, no duplicates, descending score order, scalar filter compliance, and full doc equality.
	hResp, err := col.SearchHybrid(HybridSearchOptions{
		TopK:             topK,
		IncludeDocuments: true,
		Text: &HybridTextQuery{
			IndexName:      indexParityTextName,
			Query:          w1 + " " + w2,
			CandidateLimit: 64,
		},
		Vector: &HybridVectorQuery{
			IndexName:      indexParityVectorName,
			Query:          qVec,
			CandidateLimit: 64,
			EfSearch:       64,
			QueryMode:      VectorIndexQueryModeExact,
		},
		ScalarFilter: &HybridScalarFilter{
			IndexName: indexParityCategoryIdx,
			Value:     targetCat,
		},
	})
	if err != nil {
		t.Fatalf("%s: SearchHybrid: %v", label, err)
	}
	wantHybridCount := min(topK, len(allowMap))
	if len(hResp.Results) != wantHybridCount {
		t.Fatalf("%s: SearchHybrid len=%d, want %d (eligible=%d)", label, len(hResp.Results), wantHybridCount, len(allowMap))
	}
	seenHybrid := make(map[string]struct{}, len(hResp.Results))
	prevHybridScore := math.Inf(1)
	for i, hit := range hResp.Results {
		id := string(hit.ID)
		if _, dup := seenHybrid[id]; dup {
			t.Fatalf("%s: SearchHybrid duplicate id %q", label, id)
		}
		seenHybrid[id] = struct{}{}
		wantDoc, ok := liveDocs[id]
		if !ok {
			t.Fatalf("%s: SearchHybrid[%d] returned deleted id %q", label, i, id)
		}
		if wantDoc.Category != targetCat {
			t.Fatalf("%s: SearchHybrid[%d] returned id %q with category=%q, want %q", label, i, id, wantDoc.Category, targetCat)
		}
		if hit.FusedScore > prevHybridScore+indexParityVectorEps {
			t.Fatalf("%s: SearchHybrid[%d] id=%s out-of-order score=%f > prev=%f", label, i, id, hit.FusedScore, prevHybridScore)
		}
		prevHybridScore = hit.FusedScore
		gotDoc := mustParseIndexParityDoc(t, hit.Document)
		assertIndexParityDocEqual(t, fmt.Sprintf("%s:SearchHybrid[%d](%s)", label, i, id), gotDoc, wantDoc)
	}
}

func runStorageIndexParityFuzz(t *testing.T, cfg indexParityConfig) {
	t.Helper()
	ctx := context.Background()
	rng := rand.New(rand.NewSource(cfg.seed))
	dir := t.TempDir()
	exactDeleteSupported := rootpublication.StableRelativeNamespaceSupported()

	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{
		RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
	}); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}

	openDB := func() (*backenddb.DB, *CollectionManager) {
		d, err := backenddb.Open(backenddb.Options{
			Dir:                    dir,
			CommandWAL:             true,
			Durability:             backenddb.DurabilityDurable,
			DisableBackgroundPrune: true,
		})
		if err != nil {
			t.Fatalf("backenddb.Open(%s): %v", cfg.name, err)
		}
		return d, NewCollectionManager(d)
	}

	db, mgr := openDB()
	closed := false
	defer func() {
		if !closed {
			_ = mgr.Close()
			_ = db.Close()
		}
	}()

	meta := buildIndexParityMeta(t, cfg.mode)
	if _, err := mgr.CreateCollection(&meta); err != nil {
		t.Fatalf("CreateCollection(%s): %v", cfg.name, err)
	}
	col, err := mgr.OpenCollection(indexParityColName)
	if err != nil {
		t.Fatalf("OpenCollection(%s): %v", cfg.name, err)
	}

	keySpace := make([]string, cfg.keyCount)
	for i := range keySpace {
		keySpace[i] = fmt.Sprintf("doc-%03d", i)
	}
	liveDocs := make(map[string]indexParityDoc, cfg.keyCount)
	var nextRev int64 = 1

	// Seed initial batch so vector/text/columnar structures are populated from step 1.
	seedCount := min(6, cfg.keyCount)
	seedIDs := make([][]byte, 0, seedCount)
	seedBytes := make([][]byte, 0, seedCount)
	for i := 0; i < seedCount; i++ {
		id := keySpace[i]
		doc := indexParityGenDoc(rng, id, nextRev)
		nextRev++
		seedIDs = append(seedIDs, []byte(id))
		seedBytes = append(seedBytes, doc.canonicalJSON())
		liveDocs[id] = doc
	}
	if _, err := col.InsertBatch(seedIDs, seedBytes); err != nil {
		t.Fatalf("seed InsertBatch: %v", err)
	}
	if cfg.mode == indexParityModeHybridAllIndexes {
		if _, err := col.RebuildVectorIndex(indexParityVectorName); err != nil {
			t.Fatalf("initial RebuildVectorIndex: %v", err)
		}
	}
	verifyIndexParityAgainstOracle(t, ctx, col, cfg.mode, liveDocs, keySpace, rng, fmt.Sprintf("%s/init", cfg.name))

	reopenAndVerify := func(label string) {
		t.Helper()
		if err := mgr.Close(); err != nil {
			t.Fatalf("%s: mgr.Close: %v", label, err)
		}
		if err := db.Close(); err != nil {
			t.Fatalf("%s: db.Close: %v", label, err)
		}
		closed = true
		db, mgr = openDB()
		closed = false
		var openErr error
		col, openErr = mgr.OpenCollection(indexParityColName)
		if openErr != nil {
			t.Fatalf("%s: OpenCollection after reopen: %v", label, openErr)
		}
		verifyIndexParityAgainstOracle(t, ctx, col, cfg.mode, liveDocs, keySpace, rng, label)
	}

	var opHistory []string
	recordOp := func(s string) {
		opHistory = append(opHistory, s)
		if len(opHistory) > 12 {
			opHistory = opHistory[len(opHistory)-12:]
		}
	}

	for step := 1; step <= cfg.steps; step++ {
		// Inject deterministic ENOSPC / EIO faults on CommandWAL append boundary and assert
		// fail-closed preservation of primary + all secondary indexes.
		if cfg.injectFaultStep > 0 && step%cfg.injectFaultStep == 0 {
			faultErr := syscall.ENOSPC
			faultName := "ENOSPC"
			if (step/cfg.injectFaultStep)%2 == 0 {
				faultErr = syscall.EIO
				faultName = "EIO"
			}
			var fired atomic.Bool
			restore := durabilitycut.Install(func(e durabilitycut.Event) error {
				if e.Resource == durabilitycut.ResourceCommandWAL && e.Point == durabilitycut.BeforeDependencyAppend {
					fired.Store(true)
					return faultErr
				}
				return nil
			})
			// Attempt a mutation (update an existing doc, or insert a missing one).
			targetID := keySpace[rng.Intn(len(keySpace))]
			faultDoc := indexParityGenDoc(rng, targetID, nextRev)
			nextRev++
			var opErr error
			if _, exists := liveDocs[targetID]; exists {
				_, _, opErr = col.Update([]byte(targetID), func([]byte) ([]byte, bool, error) {
					return faultDoc.canonicalJSON(), true, nil
				})
			} else {
				_, opErr = col.Insert([]byte(targetID), faultDoc.canonicalJSON())
			}
			restore()
			if !fired.Load() {
				t.Fatalf("seed=%d step=%d injected %s at BeforeDependencyAppend never fired (opErr=%v)", cfg.seed, step, faultName, opErr)
			}
			if !errors.Is(opErr, faultErr) {
				t.Fatalf("seed=%d step=%d injected %s at BeforeDependencyAppend returned %v, want errors.Is(_, %v)", cfg.seed, step, faultName, opErr, faultErr)
			}
			// Reopen cleanly after the injected fault and verify exact pre-fault parity!
			reopenAndVerify(fmt.Sprintf("%s/step%d_post_%s_reopen", cfg.name, step, faultName))
			continue
		}

		op := rng.Intn(100)
		switch {
		case op < 22:
			// Single Insert (pick a non-existent key if available, else verify ErrDocumentExists).
			id := keySpace[rng.Intn(len(keySpace))]
			doc := indexParityGenDoc(rng, id, nextRev)
			nextRev++
			_, exists := liveDocs[id]
			recordOp(fmt.Sprintf("step%d:Insert(%s,exists=%t)", step, id, exists))
			_, err := col.Insert([]byte(id), doc.canonicalJSON())
			if exists {
				if !errors.Is(err, ErrDocumentExists) {
					t.Fatalf("seed=%d step=%d Insert(%s) existing err=%v, want ErrDocumentExists (history=%v)", cfg.seed, step, id, err, opHistory)
				}
			} else {
				if err != nil {
					t.Fatalf("seed=%d step=%d Insert(%s): %v (history=%v)", cfg.seed, step, id, err, opHistory)
				}
				liveDocs[id] = doc
			}

		case op < 44:
			// InsertBatch of 1..4 missing keys.
			var batchIDs [][]byte
			var batchDocs [][]byte
			var staged []indexParityDoc
			wantN := 1 + rng.Intn(4)
			for _, id := range keySpace {
				if _, exists := liveDocs[id]; exists {
					continue
				}
				doc := indexParityGenDoc(rng, id, nextRev)
				nextRev++
				batchIDs = append(batchIDs, []byte(id))
				batchDocs = append(batchDocs, doc.canonicalJSON())
				staged = append(staged, doc)
				if len(batchIDs) >= wantN {
					break
				}
			}
			if len(batchIDs) == 0 {
				continue
			}
			recordOp(fmt.Sprintf("step%d:InsertBatch(n=%d)", step, len(batchIDs)))
			if _, err := col.InsertBatch(batchIDs, batchDocs); err != nil {
				t.Fatalf("seed=%d step=%d InsertBatch(%d): %v (history=%v)", cfg.seed, step, len(batchIDs), err, opHistory)
			}
			for _, doc := range staged {
				liveDocs[doc.ID] = doc
			}

		case op < 68:
			// Update / Replace existing document.
			id := keySpace[rng.Intn(len(keySpace))]
			_, exists := liveDocs[id]
			doc := indexParityGenDoc(rng, id, nextRev)
			nextRev++
			recordOp(fmt.Sprintf("step%d:Update(%s,exists=%t)", step, id, exists))
			matched, modified, err := col.Update([]byte(id), func([]byte) ([]byte, bool, error) {
				return doc.canonicalJSON(), true, nil
			})
			if err != nil {
				t.Fatalf("seed=%d step=%d Update(%s): %v (history=%v)", cfg.seed, step, id, err, opHistory)
			}
			if matched != exists {
				t.Fatalf("seed=%d step=%d Update(%s) matched=%v, want %v", cfg.seed, step, id, matched, exists)
			}
			if exists {
				if !modified {
					t.Fatalf("seed=%d step=%d Update(%s) modified=false, want true", cfg.seed, step, id)
				}
				liveDocs[id] = doc
			} else if modified {
				t.Fatalf("seed=%d step=%d Update(%s) missing doc returned modified=true, want false", cfg.seed, step, id)
			}

		case op < 84:
			// Delete single document.
			id := keySpace[rng.Intn(len(keySpace))]
			_, exists := liveDocs[id]
			deleted, err := col.DeleteDocument([]byte(id))
			if err != nil {
				t.Fatalf("seed=%d step=%d DeleteDocument(%s): %v", cfg.seed, step, id, err)
			}
			if deleted != exists {
				t.Fatalf("seed=%d step=%d DeleteDocument(%s)=%v, want %v", cfg.seed, step, id, deleted, exists)
			}
			if exists {
				delete(liveDocs, id)
			}

		default:
			// CompactStorage + AdvanceColumnAssetDurableFallback + ColumnAssetGC.
			if err := db.Checkpoint(); err != nil {
				t.Fatalf("seed=%d step=%d pre-compact Checkpoint: %v", cfg.seed, step, err)
			}
			if _, err := col.CompactStorage(ctx, CompactStorageOptions{SyncEachPhase: true}); err != nil {
				t.Fatalf("seed=%d step=%d CompactStorage: %v", cfg.seed, step, err)
			}
			if err := col.AdvanceColumnAssetDurableFallback(ctx); err != nil {
				t.Fatalf("seed=%d step=%d AdvanceColumnAssetDurableFallback: %v", cfg.seed, step, err)
			}
			beforeTCA := listStoragefuzzTCASegments(t, db.ColumnAssetRootDir())
			gcStats, err := col.ColumnAssetGC(ctx, ColumnAssetGCOptions{
				DryRun:   !exactDeleteSupported,
				Detailed: true,
			})
			if err != nil {
				t.Fatalf("seed=%d step=%d ColumnAssetGC: %v", cfg.seed, step, err)
			}
			if !gcStats.Plan.Complete || gcStats.Plan.Segments.Unknown != 0 || gcStats.Plan.Segments.Missing != 0 {
				t.Fatalf("seed=%d step=%d ColumnAssetGC plan not clean: %+v", cfg.seed, step, gcStats.Plan.Segments)
			}
			verifyStoragefuzzColumnAssetGCFiles(t, db.ColumnAssetRootDir(), beforeTCA, gcStats.Plan, gcStats, exactDeleteSupported, fmt.Sprintf("%s/step%d_gc", cfg.name, step))
			verifyIndexParityAgainstOracle(t, ctx, col, cfg.mode, liveDocs, keySpace, rng, fmt.Sprintf("%s/step%d_post_compact_gc", cfg.name, step))
		}

		// Periodic parity verification every 5 steps.
		if step%5 == 0 {
			verifyIndexParityAgainstOracle(t, ctx, col, cfg.mode, liveDocs, keySpace, rng, fmt.Sprintf("%s/step%d_mid", cfg.name, step))
		}

		// Periodic reopen + full parity verification.
		if cfg.reopenEvery > 0 && step%cfg.reopenEvery == 0 {
			reopenAndVerify(fmt.Sprintf("%s/step%d_reopen", cfg.name, step))
		}
	}

	// Final compact + GC + reopen + full brute-force parity verification.
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("%s: final Checkpoint: %v", cfg.name, err)
	}
	if _, err := col.CompactStorage(ctx, CompactStorageOptions{SyncEachPhase: true}); err != nil {
		t.Fatalf("%s: final CompactStorage: %v", cfg.name, err)
	}
	if err := col.AdvanceColumnAssetDurableFallback(ctx); err != nil {
		t.Fatalf("%s: final AdvanceColumnAssetDurableFallback: %v", cfg.name, err)
	}
	beforeFinalTCA := listStoragefuzzTCASegments(t, db.ColumnAssetRootDir())
	if gcStats, err := col.ColumnAssetGC(ctx, ColumnAssetGCOptions{DryRun: !exactDeleteSupported, Detailed: true}); err != nil {
		t.Fatalf("%s: final ColumnAssetGC: %v", cfg.name, err)
	} else {
		if !gcStats.Plan.Complete || gcStats.Plan.Segments.Unknown != 0 || gcStats.Plan.Segments.Missing != 0 {
			t.Fatalf("%s: final ColumnAssetGC plan not clean: %+v", cfg.name, gcStats.Plan.Segments)
		}
		verifyStoragefuzzColumnAssetGCFiles(t, db.ColumnAssetRootDir(), beforeFinalTCA, gcStats.Plan, gcStats, exactDeleteSupported, cfg.name+"/final_gc")
	}
	verifyIndexParityAgainstOracle(t, ctx, col, cfg.mode, liveDocs, keySpace, rng, fmt.Sprintf("%s/final_live", cfg.name))
	reopenAndVerify(fmt.Sprintf("%s/final_reopen", cfg.name))
}

func TestStorageIndexParitySmoke(t *testing.T) {
	t.Run("hybrid_text_v2_vector_scalar", func(t *testing.T) {
		runStorageIndexParityFuzz(t, indexParityConfig{
			name:            "smoke_hybrid",
			mode:            indexParityModeHybridAllIndexes,
			seed:            2026065681,
			steps:           25,
			keyCount:        16,
			reopenEvery:     15,
			injectFaultStep: 12,
		})
	})

	t.Run("column_shredded_scalar_assets", func(t *testing.T) {
		runStorageIndexParityFuzz(t, indexParityConfig{
			name:            "smoke_shredded",
			mode:            indexParityModeColumnShredded,
			seed:            2026065682,
			steps:           25,
			keyCount:        16,
			reopenEvery:     15,
			injectFaultStep: 12,
		})
	})
}

func TestStorageIndexParityStress(t *testing.T) {
	if os.Getenv("TREEDB_STORAGEFUZZ_STRESS") != "1" {
		t.Skip("set TREEDB_STORAGEFUZZ_STRESS=1 to run index parity storagefuzz stress suite")
	}

	for _, tc := range []indexParityConfig{
		{
			name:            "stress_hybrid_seed1",
			mode:            indexParityModeHybridAllIndexes,
			seed:            2026065691,
			steps:           90,
			keyCount:        32,
			reopenEvery:     30,
			injectFaultStep: 22,
		},
		{
			name:            "stress_hybrid_seed2",
			mode:            indexParityModeHybridAllIndexes,
			seed:            2026065692,
			steps:           90,
			keyCount:        32,
			reopenEvery:     30,
			injectFaultStep: 25,
		},
		{
			name:            "stress_shredded_seed1",
			mode:            indexParityModeColumnShredded,
			seed:            2026065693,
			steps:           90,
			keyCount:        32,
			reopenEvery:     30,
			injectFaultStep: 22,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runStorageIndexParityFuzz(t, tc)
		})
	}
}
