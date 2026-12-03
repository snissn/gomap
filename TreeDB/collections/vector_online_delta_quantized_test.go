package collections

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/brq"
)

const testOnlineDeltaQuantizedIndexName = "embedding_u8_alpha"

func testOnlineDeltaScalarU8PerGranuleAlphaDef(name string) QuantizedVectorIndexDefinition {
	return QuantizedVectorIndexDefinition{
		Name:    name,
		Codec:   QuantizedVectorCodecScalarU8,
		Version: 1,
		ScalarU8Calibration: &ScalarU8CalibrationConfig{
			Mode:     ScalarU8CalibrationModePerGranuleAlpha,
			Grouping: ScalarU8CalibrationGroupingStorageLayoutGranule,
			AlphaPolicy: ScalarU8AlphaPolicy{
				Name: ScalarU8AlphaPolicyMaxAbs,
			},
		},
	}
}

func openOnlineDeltaQuantizedTestCollection(tb testing.TB, dir string, dims, onlineDeltaMax int, withQuantized bool) (*backenddb.DB, *CollectionManager, *Collection, VectorIndexDefinition) {
	tb.Helper()
	var qDefs []QuantizedVectorIndexDefinition
	if withQuantized {
		qDefs = []QuantizedVectorIndexDefinition{
			testOnlineDeltaScalarU8PerGranuleAlphaDef(testOnlineDeltaQuantizedIndexName),
		}
	}
	return openOnlineDeltaQuantizedTestCollectionWithQuantizedDefs(tb, dir, dims, onlineDeltaMax, qDefs)
}

func openOnlineDeltaQuantizedTestCollectionWithQuantizedDefs(tb testing.TB, dir string, dims, onlineDeltaMax int, qDefs []QuantizedVectorIndexDefinition) (*backenddb.DB, *CollectionManager, *Collection, VectorIndexDefinition) {
	tb.Helper()
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1}}); err != nil {
		tb.Fatalf("SaveFormatConfig: %v", err)
	}
	d := openCollectionCommandWALDB(tb, dir)
	mgr := NewCollectionManager(d)
	def := VectorIndexDefinition{
		Name:                  "embedding_graph",
		Field:                 "embedding",
		Metric:                VectorMetricCosine,
		Dimensions:            dims,
		M:                     16,
		EfConstruction:        128,
		EfSearch:              64,
		Encoding:              VectorIndexEncodingFloat32,
		Strategy:              VectorIndexStrategyColumnGraph,
		OnlineDeltaMaxVectors: onlineDeltaMax,
		QuantizedIndexes:      qDefs,
	}
	cfg := columnGraphRebuildColumnStoreConfigV2A(dims)
	cfg.RetainedPayload = ColumnRetainedPayloadNonColumn
	meta := CollectionMeta{
		Name: "docs",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			ColumnStore:    cfg,
		},
		VectorIndexes: []VectorIndexDefinition{def},
	}
	if _, err := mgr.CreateCollection(&meta); err != nil {
		_ = mgr.Close()
		_ = d.Close()
		tb.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("docs")
	if err != nil {
		_ = mgr.Close()
		_ = d.Close()
		tb.Fatalf("OpenCollection: %v", err)
	}
	return d, mgr, col, def
}

func makeOnlineNonColumnDoc(tb testing.TB, id string, timeUS int64, kind, body string, vec []float32) []byte {
	tb.Helper()
	raw, err := json.Marshal(map[string]any{
		"did":       id,
		"kind":      kind,
		"time_us":   timeUS,
		"body":      body,
		"embedding": vec,
	})
	if err != nil {
		tb.Fatalf("json.Marshal: %v", err)
	}
	return raw
}

func bruteForceCosineTopK(live map[string][]float32, query []float32, topK int) []VectorIndexSearchResult {
	queryInvNorm, err := columnVectorGraphInvNorm(query)
	if err != nil {
		return nil
	}
	all := make([]VectorIndexSearchResult, 0, len(live))
	for id, vec := range live {
		invNorm, err := columnVectorGraphInvNorm(vec)
		if err != nil {
			continue
		}
		dot := columnVectorGraphNativeDotProductFloat64(query, vec)
		score := dot * float64(queryInvNorm) * float64(invNorm)
		all = append(all, VectorIndexSearchResult{
			ID:    []byte(id),
			Score: score,
		})
	}
	slices.SortFunc(all, compareOnlineVectorResults)
	if len(all) > topK {
		all = all[:topK]
	}
	return all
}

func computeRecallAtK(got, truth []VectorIndexSearchResult, k int) float64 {
	if k <= 0 || len(truth) == 0 {
		return 1
	}
	limit := min(k, len(truth))
	truthSet := make(map[string]struct{}, limit)
	for i := 0; i < limit; i++ {
		truthSet[string(truth[i].ID)] = struct{}{}
	}
	hits := 0
	for i := 0; i < min(k, len(got)); i++ {
		if _, ok := truthSet[string(got[i].ID)]; ok {
			hits++
		}
	}
	return float64(hits) / float64(limit)
}

func makeClusteredNormalizedVector(rng *rand.Rand, centers [][]float32, cluster int, noise float64) []float32 {
	base := centers[cluster%len(centers)]
	vec := make([]float32, len(base))
	var sum float64
	for i, v := range base {
		val := float64(v) + rng.NormFloat64()*noise
		vec[i] = float32(val)
		sum += val * val
	}
	if sum > 0 {
		inv := float32(1 / math.Sqrt(sum))
		for i := range vec {
			vec[i] *= inv
		}
	}
	return vec
}

func makeVectorCenters(rng *rand.Rand, count, dims int) [][]float32 {
	centers := make([][]float32, count)
	for i := range centers {
		centers[i] = makeDeterministicUnitOrRawVector(rng, dims, true)
	}
	return centers
}

func TestColumnVectorGraphSearchCosine_TombstonedDocIDsHonored(t *testing.T) {
	dir := t.TempDir()
	d, mgr, col, def := openOnlineDeltaQuantizedTestCollection(t, dir, 32, 4096, true)
	defer func() {
		_ = mgr.Close()
		_ = d.Close()
	}()

	rng := rand.New(rand.NewSource(607801))
	centers := makeVectorCenters(rng, 8, 32)
	const n = 120
	ids := make([][]byte, n)
	docs := make([][]byte, n)
	vecs := make(map[string][]float32, n)
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("base-%04d", i)
		vec := makeClusteredNormalizedVector(rng, centers, i, 0.15)
		ids[i] = []byte(id)
		docs[i] = makeOnlineNonColumnDoc(t, id, int64(i+1), "base", "payload-"+id, vec)
		vecs[id] = vec
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if _, err := col.RebuildVectorIndex(def.Name); err != nil {
		t.Fatalf("RebuildVectorIndex: %v", err)
	}

	reader, err := col.openColumnVectorGraphPhysicalRowReader(def.Name, columnVectorGraphPhysicalRowReaderOptions{
		UseResourceQuantizedAssets: true,
	})
	if err != nil {
		t.Fatalf("openColumnVectorGraphPhysicalRowReader: %v", err)
	}
	defer func() { _ = reader.Close() }()

	query := append([]float32(nil), vecs["base-0000"]...)
	tombstonedDocIDs := map[string]struct{}{
		"base-0000": {},
		"base-0008": {},
		"base-0016": {},
	}
	// Also tombstone ordinal 0 (or find ordinal of base-0024) via bitset.
	tombstonedOrdinals := make([]uint64, (reader.RowCount()+63)/64)
	tombOrdDocID := ""
	for ord := 0; ord < reader.RowCount(); ord++ {
		id, ok := reader.documentIDForOrdinal(ord)
		if ok && string(id) == "base-0024" {
			tombstonedOrdinals[ord>>6] |= 1 << (uint(ord) & 63)
			tombOrdDocID = string(id)
			break
		}
	}
	if tombOrdDocID == "" {
		t.Fatal("failed to locate ordinal for base-0024")
	}

	for _, mode := range []columnVectorGraphNativeSearchQueryMode{
		columnVectorGraphNativeSearchQueryModeQuantizedRerank,
		columnVectorGraphNativeSearchQueryModeQuantizedOnly,
	} {
		opts := columnVectorGraphNativeSearchOptions{
			TopK:                      10,
			EfSearch:                  64,
			QueryMode:                 mode,
			QuantizedIndexName:        testOnlineDeltaQuantizedIndexName,
			TombstonedOrdinals:        tombstonedOrdinals,
			TombstonedDocIDs:          tombstonedDocIDs,
			QuantizedRerankCandidates: 0,
		}
		if mode == columnVectorGraphNativeSearchQueryModeQuantizedRerank {
			opts.QuantizedRerankCandidates = 40
		}

		// Direct SearchCosine path (column_vector_graph_search.go).
		var scratch columnVectorGraphNativeSearchScratch
		results, _, err := reader.SearchCosine(query, opts, &scratch)
		if err != nil {
			t.Fatalf("SearchCosine mode=%s: %v", mode, err)
		}
		if len(results) != 10 {
			t.Fatalf("SearchCosine mode=%s len=%d want 10", mode, len(results))
		}
		for _, r := range results {
			if _, banned := tombstonedDocIDs[string(r.ID)]; banned {
				t.Fatalf("SearchCosine mode=%s returned tombstoned docID %q", mode, r.ID)
			}
			if string(r.ID) == tombOrdDocID {
				t.Fatalf("SearchCosine mode=%s returned tombstoned ordinal docID %q", mode, r.ID)
			}
		}

		// Prepared scalar_u8 traversal path (column_hnsw_prepared_quantized_search.go).
		pack, ok := collectionScalarU8PreparedTraversalPackForReader(reader, mode, columnVectorGraphNativeSearchStatsModeDefault, testOnlineDeltaQuantizedIndexName)
		if !ok || pack == nil {
			t.Fatalf("expected scalar_u8 prepared traversal pack for mode=%s", mode)
		}
		var prepScratch columnVectorGraphNativeSearchScratch
		prepResults, _, err := reader.SearchCosineScalarU8PreparedTraversal(pack, query, opts, &prepScratch)
		if err != nil {
			t.Fatalf("SearchCosineScalarU8PreparedTraversal mode=%s: %v", mode, err)
		}
		if len(prepResults) != 10 {
			t.Fatalf("SearchCosineScalarU8PreparedTraversal mode=%s len=%d want 10", mode, len(prepResults))
		}
		for _, r := range prepResults {
			if _, banned := tombstonedDocIDs[string(r.ID)]; banned {
				t.Fatalf("SearchCosineScalarU8PreparedTraversal mode=%s returned tombstoned docID %q", mode, r.ID)
			}
			if string(r.ID) == tombOrdDocID {
				t.Fatalf("SearchCosineScalarU8PreparedTraversal mode=%s returned tombstoned ordinal docID %q", mode, r.ID)
			}
		}
	}
}

func TestVectorOnlineDelta_QuantizedRerank_HybridInsertUpdateDelete(t *testing.T) {
	dir := t.TempDir()
	const (
		dims      = 64
		baseCount = 400
		numPolls  = 50
	)
	d, mgr, col, def := openOnlineDeltaQuantizedTestCollection(t, dir, dims, 4096, true)
	defer func() {
		_ = mgr.Close()
		_ = d.Close()
	}()

	rng := rand.New(rand.NewSource(607802))
	centers := makeVectorCenters(rng, 16, dims)

	live := make(map[string][]float32, baseCount+numPolls*4)
	baseOriginal := make(map[string][]float32, baseCount)
	ids := make([][]byte, baseCount)
	docs := make([][]byte, baseCount)
	for i := 0; i < baseCount; i++ {
		id := fmt.Sprintf("base-%05d", i)
		vec := makeClusteredNormalizedVector(rng, centers, i, 0.12)
		ids[i] = []byte(id)
		docs[i] = makeOnlineNonColumnDoc(t, id, int64(i+1), "base", "body-"+id, vec)
		live[id] = vec
		baseOriginal[id] = vec
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	buildStatus, err := col.RebuildVectorIndex(def.Name)
	if err != nil {
		t.Fatalf("RebuildVectorIndex: %v", err)
	}
	if !buildStatus.Loaded {
		t.Fatalf("RebuildVectorIndex status=%+v want Loaded=true", buildStatus)
	}

	cleanStatus, err := col.VectorIndexStatus(def.Name)
	if err != nil {
		t.Fatalf("VectorIndexStatus clean: %v", err)
	}
	if cleanStatus.BaseGraphGeneration == 0 {
		t.Fatalf("clean status BaseGraphGeneration=0 want > 0: %+v", cleanStatus)
	}
	if cleanStatus.OnlineDeltaActive || cleanStatus.OnlineDeltaVectors != 0 || cleanStatus.OnlineDeltaTombstones != 0 {
		t.Fatalf("clean status expected inactive empty online delta, got %+v", cleanStatus)
	}
	initialBaseGen := cleanStatus.BaseGraphGeneration

	deletedBaseIDs := make(map[string]struct{})
	updatedBaseOldVecs := make(map[string][]float32)
	insertedIDs := make([]string, 0, numPolls*2)
	var searchBuf VectorIndexSearchBuffer
	timeSeq := int64(baseCount + 1)

	// Run 50 incremental polls of inserts, updates (overwriting base vectors),
	// and deletes with ZERO RebuildVectorIndex calls.
	for poll := 0; poll < numPolls; poll++ {
		// 1. Insert 2 new documents.
		for j := 0; j < 2; j++ {
			id := fmt.Sprintf("ins-p%02d-%d", poll, j)
			vec := makeClusteredNormalizedVector(rng, centers, poll*3+j, 0.08)
			timeSeq++
			doc := makeOnlineNonColumnDoc(t, id, timeSeq, "inserted", "ins-body-"+id, vec)
			if _, err := col.Insert([]byte(id), doc); err != nil {
				t.Fatalf("poll %d insert %s: %v", poll, id, err)
			}
			live[id] = vec
			insertedIDs = append(insertedIDs, id)
		}

		// 2. Update 1 base document in-place with a brand-new vector direction.
		updID := fmt.Sprintf("base-%05d", poll*2)
		if _, already := updatedBaseOldVecs[updID]; !already {
			updatedBaseOldVecs[updID] = baseOriginal[updID]
		}
		newVec := makeClusteredNormalizedVector(rng, centers, (poll+7)%len(centers), 0.05)
		timeSeq++
		updDoc := makeOnlineNonColumnDoc(t, updID, timeSeq, "updated", "upd-body-"+updID, newVec)
		if _, err := col.Replace([]byte(updID), updDoc); err != nil {
			t.Fatalf("poll %d update %s: %v", poll, updID, err)
		}
		live[updID] = newVec

		// 3. Delete 1 distinct base document (total 50 deletes = 12.5% < 20% auto-compact threshold).
		delID := fmt.Sprintf("base-%05d", poll*2+1)
		if err := col.Delete([]byte(delID)); err != nil {
			t.Fatalf("poll %d delete %s: %v", poll, delID, err)
		}
		delete(live, delID)
		deletedBaseIDs[delID] = struct{}{}

		// Verify immediate visibility on first poll, mid polls, and final poll.
		if poll == 0 || poll == 9 || poll == 24 || poll == numPolls-1 {
			latestInsID := insertedIDs[len(insertedIDs)-1]
			// Query for the just-inserted doc via SearchVectorIndex (with documents!).
			respIns, err := col.SearchVectorIndex(VectorIndexSearchOptions{
				IndexName:                 def.Name,
				Query:                     live[latestInsID],
				TopK:                      5,
				EfSearch:                  64,
				QueryMode:                 VectorIndexQueryModeQuantizedRerank,
				QuantizedIndexName:        testOnlineDeltaQuantizedIndexName,
				QuantizedRerankCandidates: 32,
				IncludeDocuments:          true,
			})
			if err != nil {
				t.Fatalf("poll %d SearchVectorIndex inserted: %v", poll, err)
			}
			if respIns.Path != VectorIndexSearchPathOnlineHybridHNSW {
				t.Fatalf("poll %d path=%q want %q", poll, respIns.Path, VectorIndexSearchPathOnlineHybridHNSW)
			}
			if len(respIns.Results) == 0 || string(respIns.Results[0].ID) != latestInsID {
				t.Fatalf("poll %d inserted doc %q not top-1: got %+v", poll, latestInsID, respIns.Results)
			}
			var decoded map[string]any
			if err := json.Unmarshal(respIns.Results[0].Document, &decoded); err != nil {
				t.Fatalf("poll %d unmarshal reconstructed doc: %v", poll, err)
			}
			if decoded["body"] != "ins-body-"+latestInsID || decoded["kind"] != "inserted" {
				t.Fatalf("poll %d reconstructed doc mismatch: %v", poll, decoded)
			}

			// Query for the just-updated doc via SearchVectorIndexWithBuffer.
			respUpd, err := col.SearchVectorIndexWithBuffer(VectorIndexSearchOptions{
				IndexName:                 def.Name,
				Query:                     live[updID],
				TopK:                      5,
				EfSearch:                  64,
				QueryMode:                 VectorIndexQueryModeQuantizedRerank,
				QuantizedIndexName:        testOnlineDeltaQuantizedIndexName,
				QuantizedRerankCandidates: 32,
			}, &searchBuf)
			if err != nil {
				t.Fatalf("poll %d SearchVectorIndexWithBuffer updated: %v", poll, err)
			}
			if len(respUpd.Results) == 0 || string(respUpd.Results[0].ID) != updID {
				t.Fatalf("poll %d updated doc %q not top-1: got %+v", poll, updID, respUpd.Results)
			}
			if respUpd.Results[0].Score < 0.999 {
				t.Fatalf("poll %d updated doc %q score=%f want ~1.0", poll, updID, respUpd.Results[0].Score)
			}

			// Query directly with the just-deleted base doc's vector: it must NEVER appear!
			respDel, err := col.SearchVectorIndexWithBuffer(VectorIndexSearchOptions{
				IndexName:                 def.Name,
				Query:                     baseOriginal[delID],
				TopK:                      10,
				EfSearch:                  64,
				QueryMode:                 VectorIndexQueryModeQuantizedRerank,
				QuantizedIndexName:        testOnlineDeltaQuantizedIndexName,
				QuantizedRerankCandidates: 32,
			}, &searchBuf)
			if err != nil {
				t.Fatalf("poll %d SearchVectorIndexWithBuffer deleted query: %v", poll, err)
			}
			for _, r := range respDel.Results {
				if _, isDel := deletedBaseIDs[string(r.ID)]; isDel {
					t.Fatalf("poll %d returned deleted base doc %q", poll, r.ID)
				}
			}

			// Query directly with the old vector of updID: if updID appears, its score
			// must reflect its NEW vector (never the superseded base vector)!
			respOld, err := col.SearchVectorIndex(VectorIndexSearchOptions{
				IndexName:                 def.Name,
				Query:                     updatedBaseOldVecs[updID],
				TopK:                      10,
				EfSearch:                  64,
				QueryMode:                 VectorIndexQueryModeQuantizedRerank,
				QuantizedIndexName:        testOnlineDeltaQuantizedIndexName,
				QuantizedRerankCandidates: 32,
				IncludeDocuments:          true,
			})
			if err != nil {
				t.Fatalf("poll %d SearchVectorIndex superseded query: %v", poll, err)
			}
			for _, r := range respOld.Results {
				if _, isDel := deletedBaseIDs[string(r.ID)]; isDel {
					t.Fatalf("poll %d superseded query returned deleted base doc %q", poll, r.ID)
				}
				if string(r.ID) == updID {
					expectedDot := columnVectorGraphNativeDotProductFloat64(updatedBaseOldVecs[updID], live[updID])
					if math.Abs(r.Score-expectedDot) > 1e-3 {
						t.Fatalf("poll %d doc %q returned stale base score=%f want updated score=%f", poll, updID, r.Score, expectedDot)
					}
				}
			}
		}
	}

	// Verify VectorIndexStatus accurately reports all 4 new observability fields
	// and confirms zero base-graph rebuilds occurred.
	st, err := col.VectorIndexStatus(def.Name)
	if err != nil {
		t.Fatalf("VectorIndexStatus after 50 polls: %v", err)
	}
	if !st.OnlineDeltaActive {
		t.Fatalf("expected OnlineDeltaActive=true, got %+v", st)
	}
	wantDeltaVectors := numPolls*2 + numPolls // 100 inserts + 50 updates
	if st.OnlineDeltaVectors != wantDeltaVectors {
		t.Fatalf("OnlineDeltaVectors=%d want %d (status=%+v)", st.OnlineDeltaVectors, wantDeltaVectors, st)
	}
	if st.OnlineDeltaTombstones < numPolls {
		t.Fatalf("OnlineDeltaTombstones=%d want >= %d (status=%+v)", st.OnlineDeltaTombstones, numPolls, st)
	}
	if st.BaseGraphGeneration != initialBaseGen {
		t.Fatalf("BaseGraphGeneration=%d want unchanged %d (zero rebuilds)", st.BaseGraphGeneration, initialBaseGen)
	}

	// Verify recall@10 >= 0.95 vs brute-force exact cosine across 20 queries for
	// both SearchVectorIndex and SearchVectorIndexWithBuffer, and also verify
	// VectorIndexQueryModeQuantizedOnly succeeds cleanly.
	var totalRecallSearch, totalRecallBuf float64
	const numQueries = 20
	for q := 0; q < numQueries; q++ {
		query := makeClusteredNormalizedVector(rng, centers, q, 0.14)
		truth := bruteForceCosineTopK(live, query, 10)

		resp, err := col.SearchVectorIndex(VectorIndexSearchOptions{
			IndexName:                 def.Name,
			Query:                     query,
			TopK:                      10,
			EfSearch:                  64,
			QueryMode:                 VectorIndexQueryModeQuantizedRerank,
			QuantizedIndexName:        testOnlineDeltaQuantizedIndexName,
			QuantizedRerankCandidates: 48,
		})
		if err != nil {
			t.Fatalf("query %d SearchVectorIndex quantized_rerank: %v", q, err)
		}
		for _, r := range resp.Results {
			if _, isDel := deletedBaseIDs[string(r.ID)]; isDel {
				t.Fatalf("query %d SearchVectorIndex returned deleted doc %q", q, r.ID)
			}
		}
		totalRecallSearch += computeRecallAtK(resp.Results, truth, 10)

		bufResp, err := col.SearchVectorIndexWithBuffer(VectorIndexSearchOptions{
			IndexName:                 def.Name,
			Query:                     query,
			TopK:                      10,
			EfSearch:                  64,
			QueryMode:                 VectorIndexQueryModeQuantizedRerank,
			QuantizedIndexName:        testOnlineDeltaQuantizedIndexName,
			QuantizedRerankCandidates: 48,
		}, &searchBuf)
		if err != nil {
			t.Fatalf("query %d SearchVectorIndexWithBuffer quantized_rerank: %v", q, err)
		}
		for _, r := range bufResp.Results {
			if _, isDel := deletedBaseIDs[string(r.ID)]; isDel {
				t.Fatalf("query %d SearchVectorIndexWithBuffer returned deleted doc %q", q, r.ID)
			}
		}
		totalRecallBuf += computeRecallAtK(bufResp.Results, truth, 10)
	}
	avgRecallSearch := totalRecallSearch / numQueries
	avgRecallBuf := totalRecallBuf / numQueries
	if avgRecallSearch < 0.95 {
		t.Fatalf("SearchVectorIndex quantized_rerank recall@10=%.4f want >= 0.95", avgRecallSearch)
	}
	if avgRecallBuf < 0.95 {
		t.Fatalf("SearchVectorIndexWithBuffer quantized_rerank recall@10=%.4f want >= 0.95", avgRecallBuf)
	}

	// Smoke-check quantized_only on online hybrid too.
	qOnlyResp, err := col.SearchVectorIndexWithBuffer(VectorIndexSearchOptions{
		IndexName:          def.Name,
		Query:              makeClusteredNormalizedVector(rng, centers, 0, 0.1),
		TopK:               10,
		EfSearch:           64,
		QueryMode:          VectorIndexQueryModeQuantizedOnly,
		QuantizedIndexName: testOnlineDeltaQuantizedIndexName,
	}, &searchBuf)
	if err != nil {
		t.Fatalf("SearchVectorIndexWithBuffer quantized_only: %v", err)
	}
	if qOnlyResp.Path != VectorIndexSearchPathOnlineHybridHNSW || len(qOnlyResp.Results) != 10 {
		t.Fatalf("quantized_only resp path=%q len=%d want online_hybrid_hnsw len=10", qOnlyResp.Path, len(qOnlyResp.Results))
	}
	for _, r := range qOnlyResp.Results {
		if _, isDel := deletedBaseIDs[string(r.ID)]; isDel {
			t.Fatalf("quantized_only returned deleted doc %q", r.ID)
		}
	}

	// Verify canceled context propagates after the online quantized base view is cached.
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := col.SearchVectorIndexWithBuffer(VectorIndexSearchOptions{
		Context:                   canceledCtx,
		IndexName:                 def.Name,
		Query:                     makeClusteredNormalizedVector(rng, centers, 0, 0.1),
		TopK:                      10,
		EfSearch:                  64,
		QueryMode:                 VectorIndexQueryModeQuantizedRerank,
		QuantizedIndexName:        testOnlineDeltaQuantizedIndexName,
		QuantizedRerankCandidates: 32,
	}, &searchBuf); !errors.Is(err, context.Canceled) {
		t.Fatalf("cached quantized online hybrid canceled ctx err=%v want context.Canceled", err)
	}
}

func TestVectorOnlineDelta_QuantizedRerank_DeltaOnlyBeforeFirstBuild(t *testing.T) {
	dir := t.TempDir()
	const (
		dims          = 32
		maxDelta      = 64
		initialInsert = 40
	)
	d, mgr, col, def := openOnlineDeltaQuantizedTestCollection(t, dir, dims, maxDelta, true)
	defer func() {
		_ = mgr.Close()
		_ = d.Close()
	}()

	rng := rand.New(rand.NewSource(607803))
	centers := makeVectorCenters(rng, 8, dims)
	live := make(map[string][]float32, initialInsert)
	for i := 0; i < initialInsert; i++ {
		id := fmt.Sprintf("delta-%04d", i)
		vec := makeClusteredNormalizedVector(rng, centers, i, 0.15)
		doc := makeOnlineNonColumnDoc(t, id, int64(i+1), "delta-only", "delta-body-"+id, vec)
		if _, err := col.Insert([]byte(id), doc); err != nil {
			t.Fatalf("Insert %s: %v", id, err)
		}
		live[id] = vec
	}

	// Check VectorIndexStatus before any RebuildVectorIndex.
	st, err := col.VectorIndexStatus(def.Name)
	if err != nil {
		t.Fatalf("VectorIndexStatus delta-only: %v", err)
	}
	if !st.OnlineDeltaActive || st.OnlineDeltaVectors != initialInsert || st.OnlineDeltaTombstones != 0 || st.BaseGraphGeneration != 0 {
		t.Fatalf("delta-only status=%+v want Active=true Vectors=%d Tombstones=0 BaseGen=0", st, initialInsert)
	}

	query := makeClusteredNormalizedVector(rng, centers, 2, 0.1)
	truth := bruteForceCosineTopK(live, query, 10)

	// 1. SearchVectorIndex IncludeDocuments=false with quantized_rerank.
	respNoDoc, err := col.SearchVectorIndex(VectorIndexSearchOptions{
		IndexName:                 def.Name,
		Query:                     query,
		TopK:                      10,
		QueryMode:                 VectorIndexQueryModeQuantizedRerank,
		QuantizedIndexName:        testOnlineDeltaQuantizedIndexName,
		QuantizedRerankCandidates: 24,
		IncludeDocuments:          false,
	})
	if err != nil {
		t.Fatalf("SearchVectorIndex delta-only IncludeDocuments=false: %v", err)
	}
	if respNoDoc.Path != VectorIndexSearchPathOnlineDelta {
		t.Fatalf("path=%q want %q", respNoDoc.Path, VectorIndexSearchPathOnlineDelta)
	}
	if recall := computeRecallAtK(respNoDoc.Results, truth, 10); recall < 1.0 {
		t.Fatalf("delta-only IncludeDocuments=false recall@10=%.4f want 1.0", recall)
	}

	// 2. SearchVectorIndex IncludeDocuments=true on ColumnRetainedPayloadNonColumn.
	respWithDoc, err := col.SearchVectorIndex(VectorIndexSearchOptions{
		IndexName:                 def.Name,
		Query:                     query,
		TopK:                      10,
		QueryMode:                 VectorIndexQueryModeQuantizedRerank,
		QuantizedIndexName:        testOnlineDeltaQuantizedIndexName,
		QuantizedRerankCandidates: 24,
		IncludeDocuments:          true,
	})
	if err != nil {
		t.Fatalf("SearchVectorIndex delta-only IncludeDocuments=true: %v", err)
	}
	if respWithDoc.Path != VectorIndexSearchPathOnlineDelta || len(respWithDoc.Results) != 10 {
		t.Fatalf("respWithDoc path=%q len=%d want online_delta len=10", respWithDoc.Path, len(respWithDoc.Results))
	}
	for i, r := range respWithDoc.Results {
		var decoded map[string]any
		if err := json.Unmarshal(r.Document, &decoded); err != nil {
			t.Fatalf("result[%d] invalid JSON %q: %v", i, r.Document, err)
		}
		if decoded["did"] != string(r.ID) || decoded["body"] != "delta-body-"+string(r.ID) || decoded["kind"] != "delta-only" {
			t.Fatalf("result[%d] reconstructed non-column doc mismatch: %v", i, decoded)
		}
	}

	// 3. SearchVectorIndexWithBuffer with quantized_rerank and quantized_only.
	var buf VectorIndexSearchBuffer
	for _, mode := range []VectorIndexQueryMode{VectorIndexQueryModeQuantizedRerank, VectorIndexQueryModeQuantizedOnly} {
		opts := VectorIndexSearchOptions{
			IndexName:          def.Name,
			Query:              query,
			TopK:               10,
			QueryMode:          mode,
			QuantizedIndexName: testOnlineDeltaQuantizedIndexName,
		}
		if mode == VectorIndexQueryModeQuantizedRerank {
			opts.QuantizedRerankCandidates = 20
		}
		bufResp, err := col.SearchVectorIndexWithBuffer(opts, &buf)
		if err != nil {
			t.Fatalf("SearchVectorIndexWithBuffer delta-only mode=%s: %v", mode, err)
		}
		if bufResp.Path != VectorIndexSearchPathOnlineDelta {
			t.Fatalf("mode=%s path=%q want %q", mode, bufResp.Path, VectorIndexSearchPathOnlineDelta)
		}
		if recall := computeRecallAtK(bufResp.Results, truth, 10); recall < 1.0 {
			t.Fatalf("mode=%s recall@10=%.4f want 1.0", mode, recall)
		}
	}

	// 4. Invalid quantized options fail closed even in delta-only mode.
	if _, err := col.SearchVectorIndex(VectorIndexSearchOptions{
		IndexName:          def.Name,
		Query:              query,
		TopK:               10,
		QueryMode:          VectorIndexQueryModeQuantizedRerank,
		QuantizedIndexName: "undeclared_quantized",
	}); !errors.Is(err, ErrVectorIndexSearchUnavailable) {
		t.Fatalf("undeclared QuantizedIndexName err=%v want ErrVectorIndexSearchUnavailable", err)
	}
	if _, err := col.SearchVectorIndex(VectorIndexSearchOptions{
		IndexName:                 def.Name,
		Query:                     query,
		TopK:                      10,
		QueryMode:                 VectorIndexQueryModeQuantizedRerank,
		QuantizedIndexName:        testOnlineDeltaQuantizedIndexName,
		QuantizedRerankCandidates: 5,
	}); err == nil {
		t.Fatal("expected error when QuantizedRerankCandidates < TopK")
	}

	// 5. Overflow OnlineDeltaMaxVectors -> must fail closed (never silently fall back).
	// Use a collection without physical column-asset support so background auto-compaction
	// cannot race and build a base graph while we verify delta-only overflow fail-closed.
	overflowDir := t.TempDir()
	od, err := backenddb.Open(backenddb.Options{Dir: overflowDir})
	if err != nil {
		t.Fatalf("Open overflow DB: %v", err)
	}
	omgr := NewCollectionManager(od)
	defer func() {
		_ = omgr.Close()
		_ = od.Close()
	}()
	overflowDef := VectorIndexDefinition{
		Name:                  "emb_overflow",
		Field:                 "embedding",
		Metric:                VectorMetricCosine,
		Dimensions:            dims,
		Strategy:              VectorIndexStrategyColumnGraph,
		OnlineDeltaMaxVectors: 16,
		QuantizedIndexes: []QuantizedVectorIndexDefinition{
			testOnlineDeltaScalarU8PerGranuleAlphaDef(testOnlineDeltaQuantizedIndexName),
		},
	}
	if _, err := omgr.CreateCollection(&CollectionMeta{
		Name:          "items",
		Options:       CollectionOptions{DocumentFormat: DocumentFormatJSON},
		VectorIndexes: []VectorIndexDefinition{overflowDef},
	}); err != nil {
		t.Fatalf("CreateCollection overflow: %v", err)
	}
	ocol, err := omgr.OpenCollection("items")
	if err != nil {
		t.Fatalf("OpenCollection overflow: %v", err)
	}
	for i := 0; i < 20; i++ {
		id := fmt.Sprintf("ov-%04d", i)
		vec := makeClusteredNormalizedVector(rng, centers, i, 0.15)
		if _, err := ocol.Insert([]byte(id), makeOnlineNonColumnDoc(t, id, int64(i+1), "ov", "b", vec)); err != nil {
			t.Fatalf("Insert overflow %s: %v", id, err)
		}
	}
	if _, err := ocol.SearchVectorIndex(VectorIndexSearchOptions{
		IndexName:          overflowDef.Name,
		Query:              query,
		TopK:               5,
		QueryMode:          VectorIndexQueryModeQuantizedRerank,
		QuantizedIndexName: testOnlineDeltaQuantizedIndexName,
	}); !errors.Is(err, ErrVectorIndexSearchUnavailable) {
		t.Fatalf("overflow quantized_rerank err=%v want ErrVectorIndexSearchUnavailable", err)
	}
	if _, err := ocol.SearchVectorIndexWithBuffer(VectorIndexSearchOptions{
		IndexName:          overflowDef.Name,
		Query:              query,
		TopK:               5,
		QueryMode:          VectorIndexQueryModeQuantizedRerank,
		QuantizedIndexName: testOnlineDeltaQuantizedIndexName,
	}, &buf); !errors.Is(err, ErrVectorIndexSearchUnavailable) {
		t.Fatalf("overflow WithBuffer quantized_rerank err=%v want ErrVectorIndexSearchUnavailable", err)
	}
}

func TestVectorOnlineDelta_StatusBeforeSearchPreservesOverflowAutoCompaction(t *testing.T) {
	dir := t.TempDir()
	const (
		dims      = 32
		maxDelta  = 16
		numInsert = 20
	)
	d, mgr, col, def := openOnlineDeltaQuantizedTestCollection(t, dir, dims, maxDelta, true)
	defer func() {
		_ = mgr.Close()
		_ = d.Close()
	}()

	rng := rand.New(rand.NewSource(607807))
	centers := makeVectorCenters(rng, 4, dims)
	ids := make([][]byte, numInsert)
	docs := make([][]byte, numInsert)
	vecs := make([][]float32, numInsert)
	for i := 0; i < numInsert; i++ {
		id := fmt.Sprintf("ov-auto-%04d", i)
		vec := makeClusteredNormalizedVector(rng, centers, i, 0.12)
		ids[i] = []byte(id)
		docs[i] = makeOnlineNonColumnDoc(t, id, int64(i+1), "ov-auto", "body-"+id, vec)
		vecs[i] = vec
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	// Inspect VectorIndexStatus BEFORE any search; it must remain non-mutating
	// (no background compaction scheduled yet) while reporting overflow state.
	stBefore, err := col.VectorIndexStatus(def.Name)
	if err != nil {
		t.Fatalf("VectorIndexStatus before search: %v", err)
	}
	if stBefore.Loaded || stBefore.OnlineDeltaActive || stBefore.BaseGraphGeneration != 0 {
		t.Fatalf("status before search=%+v want Loaded=false OnlineDeltaActive=false BaseGraphGeneration=0", stBefore)
	}
	if cs := col.getOnlineVectorCollectionState(); cs != nil {
		cs.mu.RLock()
		idxState := cs.indexes[def.Name]
		cs.mu.RUnlock()
		if idxState != nil && idxState.compacting.Load() {
			t.Fatal("VectorIndexStatus unexpectedly scheduled background auto-compaction")
		}
	}

	// First search reuses the overflowed hydrated snapshot and MUST trigger
	// background auto-compaction without any additional mutation or explicit
	// RebuildVectorIndex/CompactVectorIndex call.
	deadline := time.Now().Add(15 * time.Second)
	var lastErr error
	for time.Now().Before(deadline) {
		resp, err := col.SearchVectorIndex(VectorIndexSearchOptions{
			IndexName:                 def.Name,
			Query:                     vecs[0],
			TopK:                      5,
			EfSearch:                  32,
			QueryMode:                 VectorIndexQueryModeQuantizedRerank,
			QuantizedIndexName:        testOnlineDeltaQuantizedIndexName,
			QuantizedRerankCandidates: 16,
		})
		if err == nil {
			if len(resp.Results) == 0 || string(resp.Results[0].ID) != "ov-auto-0000" {
				t.Fatalf("post-auto-compact results=%+v want top-1 ov-auto-0000", resp.Results)
			}
			stAfter, statusErr := col.VectorIndexStatus(def.Name)
			if statusErr != nil {
				t.Fatalf("VectorIndexStatus after auto-compact: %v", statusErr)
			}
			if !stAfter.Loaded || stAfter.BaseGraphGeneration == 0 {
				t.Fatalf("status after auto-compact=%+v want Loaded=true BaseGraphGeneration>0", stAfter)
			}
			return
		}
		lastErr = err
		if !errors.Is(err, ErrVectorIndexSearchUnavailable) {
			t.Fatalf("unexpected search error while waiting for auto-compaction: %v", err)
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("overflowed index never auto-compacted after VectorIndexStatus + SearchVectorIndex: lastErr=%v", lastErr)
}

func TestVectorOnlineDelta_QuantizedRerank_BRQ1BitHybrid(t *testing.T) {
	dir := t.TempDir()
	const (
		dims      = 32
		baseCount = 80
		brqName   = "embedding_brq_1bit"
	)
	qDefs := []QuantizedVectorIndexDefinition{{
		Name:    brqName,
		Codec:   brq.CodecName,
		Version: brq.CodecVersion,
	}}
	d, mgr, col, def := openOnlineDeltaQuantizedTestCollectionWithQuantizedDefs(t, dir, dims, 4096, qDefs)
	defer func() {
		_ = mgr.Close()
		_ = d.Close()
	}()

	rng := rand.New(rand.NewSource(607808))
	centers := makeVectorCenters(rng, 8, dims)
	ids := make([][]byte, baseCount)
	docs := make([][]byte, baseCount)
	baseVecs := make(map[string][]float32, baseCount)
	for i := 0; i < baseCount; i++ {
		id := fmt.Sprintf("brq-base-%04d", i)
		vec := makeClusteredNormalizedVector(rng, centers, i, 0.12)
		ids[i] = []byte(id)
		docs[i] = makeOnlineNonColumnDoc(t, id, int64(i+1), "base", "body-"+id, vec)
		baseVecs[id] = vec
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if _, err := col.RebuildVectorIndex(def.Name); err != nil {
		t.Fatalf("RebuildVectorIndex: %v", err)
	}

	// Perform online insert, update, and delete with zero RebuildVectorIndex.
	insVec := makeClusteredNormalizedVector(rng, centers, 0, 0.04)
	if _, err := col.Insert([]byte("brq-ins-0001"), makeOnlineNonColumnDoc(t, "brq-ins-0001", 200, "ins", "body-ins", insVec)); err != nil {
		t.Fatalf("Insert brq-ins-0001: %v", err)
	}
	updVec := makeClusteredNormalizedVector(rng, centers, 3, 0.04)
	if _, err := col.Replace([]byte("brq-base-0000"), makeOnlineNonColumnDoc(t, "brq-base-0000", 201, "upd", "body-upd", updVec)); err != nil {
		t.Fatalf("Replace brq-base-0000: %v", err)
	}
	if err := col.Delete([]byte("brq-base-0001")); err != nil {
		t.Fatalf("Delete brq-base-0001: %v", err)
	}

	// Verify both default statsMode (prepared hnsw_search_pack BRQ route) and
	// BenchmarkDebug statsMode (generic SearchCosine fallback via hnswSearchPack
	// vector source) work cleanly and honor tombstones.
	var buf VectorIndexSearchBuffer
	for _, statsMode := range []VectorIndexSearchStatsMode{
		VectorIndexSearchStatsModeDefault,
		VectorIndexSearchStatsModeBenchmarkDebug,
	} {
		respIns, err := col.SearchVectorIndex(VectorIndexSearchOptions{
			IndexName:                 def.Name,
			Query:                     insVec,
			TopK:                      5,
			EfSearch:                  48,
			QueryMode:                 VectorIndexQueryModeQuantizedRerank,
			QuantizedIndexName:        brqName,
			QuantizedRerankCandidates: 32,
			StatsMode:                 statsMode,
			IncludeDocuments:          true,
		})
		if err != nil {
			t.Fatalf("BRQ SearchVectorIndex statsMode=%q inserted: %v", statsMode, err)
		}
		if respIns.Path != VectorIndexSearchPathOnlineHybridHNSW || len(respIns.Results) == 0 || string(respIns.Results[0].ID) != "brq-ins-0001" {
			t.Fatalf("BRQ statsMode=%q inserted resp=%+v want top-1 brq-ins-0001", statsMode, respIns.Results)
		}

		respDel, err := col.SearchVectorIndex(VectorIndexSearchOptions{
			IndexName:                 def.Name,
			Query:                     baseVecs["brq-base-0001"],
			TopK:                      10,
			EfSearch:                  48,
			QueryMode:                 VectorIndexQueryModeQuantizedRerank,
			QuantizedIndexName:        brqName,
			QuantizedRerankCandidates: 32,
			StatsMode:                 statsMode,
		})
		if err != nil {
			t.Fatalf("BRQ SearchVectorIndex statsMode=%q deleted: %v", statsMode, err)
		}
		for _, r := range respDel.Results {
			if string(r.ID) == "brq-base-0001" {
				t.Fatalf("BRQ statsMode=%q returned deleted base doc brq-base-0001", statsMode)
			}
		}
	}

	bufResp, err := col.SearchVectorIndexWithBuffer(VectorIndexSearchOptions{
		IndexName:                 def.Name,
		Query:                     updVec,
		TopK:                      5,
		EfSearch:                  48,
		QueryMode:                 VectorIndexQueryModeQuantizedRerank,
		QuantizedIndexName:        brqName,
		QuantizedRerankCandidates: 32,
	}, &buf)
	if err != nil {
		t.Fatalf("BRQ SearchVectorIndexWithBuffer updated: %v", err)
	}
	if len(bufResp.Results) == 0 || string(bufResp.Results[0].ID) != "brq-base-0000" {
		t.Fatalf("BRQ WithBuffer updated results=%+v want top-1 brq-base-0000", bufResp.Results)
	}
}

func TestVectorOnlineDelta_QuantizedRerank_TopKExceedsBaseRowCount(t *testing.T) {
	dir := t.TempDir()
	const (
		dims       = 32
		baseCount  = 20
		deltaCount = 10
	)
	d, mgr, col, def := openOnlineDeltaQuantizedTestCollection(t, dir, dims, 4096, true)
	defer func() {
		_ = mgr.Close()
		_ = d.Close()
	}()

	rng := rand.New(rand.NewSource(607809))
	centers := makeVectorCenters(rng, 4, dims)

	// Empty delta-only edge cases: zero-norm query fails closed, TopK=0 returns 0 hits cleanly.
	if _, err := col.SearchVectorIndex(VectorIndexSearchOptions{
		IndexName:          def.Name,
		Query:              make([]float32, dims),
		TopK:               5,
		QueryMode:          VectorIndexQueryModeQuantizedRerank,
		QuantizedIndexName: testOnlineDeltaQuantizedIndexName,
	}); err == nil {
		t.Fatal("expected error for zero-norm cosine query on empty delta-only collection")
	}
	emptyTop0, err := col.SearchVectorIndex(VectorIndexSearchOptions{
		IndexName:          def.Name,
		Query:              centers[0],
		TopK:               0,
		QueryMode:          VectorIndexQueryModeQuantizedRerank,
		QuantizedIndexName: testOnlineDeltaQuantizedIndexName,
	})
	if err != nil || len(emptyTop0.Results) != 0 || emptyTop0.Path != VectorIndexSearchPathOnlineDelta {
		t.Fatalf("empty delta TopK=0 resp=%+v err=%v want 0 results online_delta nil err", emptyTop0, err)
	}

	// Build 20 base vectors, then insert 10 delta vectors (30 live total).
	baseIDs := make([][]byte, baseCount)
	baseDocs := make([][]byte, baseCount)
	for i := 0; i < baseCount; i++ {
		id := fmt.Sprintf("tk-base-%04d", i)
		baseIDs[i] = []byte(id)
		baseDocs[i] = makeOnlineNonColumnDoc(t, id, int64(i+1), "base", "body-"+id, makeClusteredNormalizedVector(rng, centers, i, 0.15))
	}
	if _, err := col.InsertBatch(baseIDs, baseDocs); err != nil {
		t.Fatalf("InsertBatch base: %v", err)
	}
	if _, err := col.RebuildVectorIndex(def.Name); err != nil {
		t.Fatalf("RebuildVectorIndex: %v", err)
	}
	for i := 0; i < deltaCount; i++ {
		id := fmt.Sprintf("tk-delta-%04d", i)
		if _, err := col.Insert([]byte(id), makeOnlineNonColumnDoc(t, id, int64(baseCount+i+1), "delta", "body-"+id, makeClusteredNormalizedVector(rng, centers, i, 0.15))); err != nil {
			t.Fatalf("Insert delta %s: %v", id, err)
		}
	}

	// TopK=25 > baseRowCount=20 with QuantizedRerankCandidates=32 must succeed
	// and return 25 merged results across base + delta.
	query := makeClusteredNormalizedVector(rng, centers, 1, 0.10)
	resp, err := col.SearchVectorIndex(VectorIndexSearchOptions{
		IndexName:                 def.Name,
		Query:                     query,
		TopK:                      25,
		EfSearch:                  32,
		QueryMode:                 VectorIndexQueryModeQuantizedRerank,
		QuantizedIndexName:        testOnlineDeltaQuantizedIndexName,
		QuantizedRerankCandidates: 32,
		IncludeDocuments:          true,
	})
	if err != nil {
		t.Fatalf("SearchVectorIndex TopK=25 > baseRowCount=20: %v", err)
	}
	if resp.Path != VectorIndexSearchPathOnlineHybridHNSW || len(resp.Results) != 25 {
		t.Fatalf("TopK=25 resp path=%q len=%d want online_hybrid_hnsw len=25", resp.Path, len(resp.Results))
	}

	var buf VectorIndexSearchBuffer
	bufResp, err := col.SearchVectorIndexWithBuffer(VectorIndexSearchOptions{
		IndexName:                 def.Name,
		Query:                     query,
		TopK:                      25,
		EfSearch:                  32,
		QueryMode:                 VectorIndexQueryModeQuantizedRerank,
		QuantizedIndexName:        testOnlineDeltaQuantizedIndexName,
		QuantizedRerankCandidates: 32,
	}, &buf)
	if err != nil {
		t.Fatalf("SearchVectorIndexWithBuffer TopK=25 > baseRowCount=20: %v", err)
	}
	if bufResp.Path != VectorIndexSearchPathOnlineHybridHNSW || len(bufResp.Results) != 25 {
		t.Fatalf("WithBuffer TopK=25 resp path=%q len=%d want online_hybrid_hnsw len=25", bufResp.Path, len(bufResp.Results))
	}

	// TopK=0 on online hybrid also succeeds cleanly with 0 hits.
	hybridTop0, err := col.SearchVectorIndexWithBuffer(VectorIndexSearchOptions{
		IndexName:          def.Name,
		Query:              query,
		TopK:               0,
		QueryMode:          VectorIndexQueryModeQuantizedRerank,
		QuantizedIndexName: testOnlineDeltaQuantizedIndexName,
	}, &buf)
	if err != nil || len(hybridTop0.Results) != 0 {
		t.Fatalf("hybrid TopK=0 resp=%+v err=%v want 0 results nil err", hybridTop0, err)
	}
}

func TestVectorOnlineDelta_QuantizedRerank_CosineNormalizedF32V1TopologyPack(t *testing.T) {
	meta := cosineNormalizedF32V1TestMeta()
	meta.VectorIndexes[0].OnlineDeltaMaxVectors = 4096
	meta.VectorIndexes[0].QuantizedIndexes = []QuantizedVectorIndexDefinition{
		testOnlineDeltaScalarU8PerGranuleAlphaDef(testOnlineDeltaQuantizedIndexName),
	}
	_, db, col := openTypedMinimaCollectionMeta(t, meta)
	defer db.Close()

	dims := meta.VectorIndexes[0].Dimensions
	indexName := meta.VectorIndexes[0].Name
	const baseCount = 24

	rng := rand.New(rand.NewSource(607810))
	centers := makeVectorCenters(rng, 4, dims)
	ids := make([][]byte, baseCount)
	retained := make([][]byte, baseCount)
	vectors := make([][]float32, baseCount)
	content := make([]string, baseCount)
	user := make([]string, baseCount)
	path := make([]string, baseCount)
	baseVecs := make(map[string][]float32, baseCount)
	for i := 0; i < baseCount; i++ {
		id := fmt.Sprintf("norm-base-%04d", i)
		vec := makeClusteredNormalizedVector(rng, centers, i, 0.10)
		ids[i] = []byte(id)
		retained[i] = []byte(`{"id":"` + id + `"}`)
		vectors[i] = vec
		content[i], user[i], path[i] = id, "u", "p"
		baseVecs[id] = vec
	}
	if _, _, err := col.InsertTypedBatchWithStats(ids, retained, []TypedColumnBatch{
		{Name: "embedding", Float32Vectors: vectors},
		{Name: "content", Strings: content},
		{Name: "user", Strings: user},
		{Name: "path", Strings: path},
	}); err != nil {
		t.Fatalf("InsertTypedBatchWithStats: %v", err)
	}
	if _, err := col.RebuildVectorIndex(indexName); err != nil {
		t.Fatalf("RebuildVectorIndex: %v", err)
	}

	// Mutate after building the topology-only cosine_normalized_f32_v1 pack.
	insVec := makeClusteredNormalizedVector(rng, centers, 0, 0.04)
	if _, _, err := col.InsertTypedBatchWithStats(
		[][]byte{[]byte("norm-ins-0001")},
		[][]byte{[]byte(`{"id":"norm-ins-0001"}`)},
		[]TypedColumnBatch{
			{Name: "embedding", Float32Vectors: [][]float32{insVec}},
			{Name: "content", Strings: []string{"ins"}},
			{Name: "user", Strings: []string{"u"}},
			{Name: "path", Strings: []string{"p"}},
		},
	); err != nil {
		t.Fatalf("InsertTypedBatchWithStats norm-ins-0001: %v", err)
	}
	updVec := makeClusteredNormalizedVector(rng, centers, 2, 0.03)
	if _, err := col.ReplaceTypedBatch(
		[][]byte{[]byte("norm-base-0001")},
		[][]byte{[]byte(`{"id":"norm-base-0001"}`)},
		[]TypedColumnBatch{
			{Name: "embedding", Float32Vectors: [][]float32{updVec}},
			{Name: "content", Strings: []string{"upd"}},
			{Name: "user", Strings: []string{"u"}},
			{Name: "path", Strings: []string{"p"}},
		},
	); err != nil {
		t.Fatalf("ReplaceTypedBatch norm-base-0001: %v", err)
	}
	if err := col.Delete([]byte("norm-base-0000")); err != nil {
		t.Fatalf("Delete norm-base-0000: %v", err)
	}

	// Verify openOnlineBaseQuantizedViewAtSnapshot binds external canonical
	// normalized vectors for topology-only cosine_normalized_f32_v1 packs even
	// after newer mutations advance the active manifest generation past
	// state.BaseManifestGeneration.
	snap := db.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	defer func() { _ = snap.Close() }()

	if pack, _, ok := col.openOnlineBaseHNSWSearchPackAtSnapshot(meta.VectorIndexes[0], snap); ok || pack != nil {
		if pack != nil {
			_ = pack.Close()
		}
		t.Fatalf("openOnlineBaseHNSWSearchPackAtSnapshot returned unbound topology-only pack")
	}

	view, _, openedGen, err := col.openOnlineBaseQuantizedViewAtSnapshot(indexName, snap, 0)
	if err != nil {
		t.Fatalf("openOnlineBaseQuantizedViewAtSnapshot topology-only pack: %v", err)
	}
	defer func() {
		if closeErr := view.close(); closeErr != nil {
			t.Fatalf("view.close: %v", closeErr)
		}
	}()
	if openedGen == 0 {
		t.Fatalf("openedGen=0 want >0")
	}
	if view.reader == nil || view.reader.hnswSearchPack == nil || !view.reader.hnswSearchPack.Header.ExternalNormalizedVectors {
		t.Fatalf("expected topology-only hnswSearchPack with ExternalNormalizedVectors=true")
	}
	if err := view.reader.hnswSearchPack.validateLive(); err != nil {
		t.Fatalf("bound topology-only hnswSearchPack.validateLive: %v", err)
	}

	tombstoned := map[string]struct{}{"norm-base-0000": {}}
	var scratch columnVectorGraphNativeSearchScratch
	searchOpts := columnVectorGraphNativeSearchOptions{
		TopK:                      5,
		EfSearch:                  32,
		QueryMode:                 columnVectorGraphNativeSearchQueryModeQuantizedRerank,
		QuantizedIndexName:        testOnlineDeltaQuantizedIndexName,
		QuantizedRerankCandidates: 16,
		TombstonedDocIDs:          tombstoned,
	}
	prepHits, _, err := view.reader.SearchCosineScalarU8PreparedTraversal(view.reader.hnswSearchPack, baseVecs["norm-base-0002"], searchOpts, &scratch)
	if err != nil {
		t.Fatalf("SearchCosineScalarU8PreparedTraversal on topology-only online view: %v", err)
	}
	if len(prepHits) == 0 || string(prepHits[0].ID) != "norm-base-0002" {
		t.Fatalf("prepared traversal hits=%+v want top-1 norm-base-0002", prepHits)
	}

	delHits, _, err := view.reader.SearchCosineScalarU8PreparedTraversal(view.reader.hnswSearchPack, baseVecs["norm-base-0000"], searchOpts, &scratch)
	if err != nil {
		t.Fatalf("SearchCosineScalarU8PreparedTraversal tombstoned query: %v", err)
	}
	for _, hit := range delHits {
		if string(hit.ID) == "norm-base-0000" {
			t.Fatalf("topology-only prepared traversal returned tombstoned doc norm-base-0000")
		}
	}

	genericHits, _, err := view.reader.SearchCosine(baseVecs["norm-base-0002"], searchOpts, &scratch)
	if err != nil {
		t.Fatalf("generic SearchCosine on topology-only online view: %v", err)
	}
	if len(genericHits) == 0 || string(genericHits[0].ID) != "norm-base-0002" {
		t.Fatalf("generic SearchCosine hits=%+v want top-1 norm-base-0002", genericHits)
	}
	for _, hit := range genericHits {
		if string(hit.ID) == "norm-base-0000" {
			t.Fatalf("topology-only generic SearchCosine returned tombstoned doc norm-base-0000")
		}
	}
}

func TestVectorOnlineDelta_QuantizedRerank_MissingQuantizedAssetsFailsClosed(t *testing.T) {
	dir := t.TempDir()
	const dims = 32
	d, mgr, col, def := openOnlineDeltaQuantizedTestCollection(t, dir, dims, 4096, false)
	defer func() {
		_ = mgr.Close()
		_ = d.Close()
	}()

	rng := rand.New(rand.NewSource(607804))
	centers := makeVectorCenters(rng, 4, dims)
	ids := make([][]byte, 20)
	docs := make([][]byte, 20)
	for i := 0; i < 20; i++ {
		id := fmt.Sprintf("base-%04d", i)
		ids[i] = []byte(id)
		docs[i] = makeOnlineNonColumnDoc(t, id, int64(i+1), "base", "b", makeClusteredNormalizedVector(rng, centers, i, 0.1))
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if _, err := col.RebuildVectorIndex(def.Name); err != nil {
		t.Fatalf("RebuildVectorIndex: %v", err)
	}
	// Add online delta on top of the non-quantized base graph.
	if _, err := col.Insert([]byte("delta-0001"), makeOnlineNonColumnDoc(t, "delta-0001", 100, "ins", "b", makeClusteredNormalizedVector(rng, centers, 0, 0.1))); err != nil {
		t.Fatalf("Insert delta: %v", err)
	}

	query := makeClusteredNormalizedVector(rng, centers, 0, 0.1)
	var buf VectorIndexSearchBuffer
	for _, mode := range []VectorIndexQueryMode{VectorIndexQueryModeQuantizedRerank, VectorIndexQueryModeQuantizedOnly} {
		opts := VectorIndexSearchOptions{
			IndexName:          def.Name,
			Query:              query,
			TopK:               5,
			QueryMode:          mode,
			QuantizedIndexName: testOnlineDeltaQuantizedIndexName,
		}
		resp, err := col.SearchVectorIndex(opts)
		if !errors.Is(err, ErrVectorIndexSearchUnavailable) {
			t.Fatalf("SearchVectorIndex mode=%s err=%v want ErrVectorIndexSearchUnavailable", mode, err)
		}
		if len(resp.Results) != 0 || resp.Path != "" || resp.Status.Loaded || !resp.Status.RebuildNeeded || resp.Status.State != VectorIndexStateColumnGraphUnavailable || resp.Status.Reason != VectorIndexReasonColumnGraphAssetMismatch {
			t.Fatalf("SearchVectorIndex mode=%s resp=%+v want fail-closed unavailable asset-mismatch status", mode, resp)
		}
		bufResp, err := col.SearchVectorIndexWithBuffer(opts, &buf)
		if !errors.Is(err, ErrVectorIndexSearchUnavailable) {
			t.Fatalf("SearchVectorIndexWithBuffer mode=%s err=%v want ErrVectorIndexSearchUnavailable", mode, err)
		}
		if len(bufResp.Results) != 0 || bufResp.Path != "" || bufResp.Status.Loaded || !bufResp.Status.RebuildNeeded || bufResp.Status.State != VectorIndexStateColumnGraphUnavailable || bufResp.Status.Reason != VectorIndexReasonColumnGraphAssetMismatch {
			t.Fatalf("SearchVectorIndexWithBuffer mode=%s resp=%+v want fail-closed unavailable asset-mismatch status", mode, bufResp)
		}
	}

	// Delete ALL base documents (so baseRowCount <= tombstoneCount) and ensure
	// missing quantized assets STILL fail closed (never silently fail open!).
	for i := 0; i < 20; i++ {
		if err := col.Delete(ids[i]); err != nil {
			t.Fatalf("Delete %s: %v", ids[i], err)
		}
	}
	if _, err := col.SearchVectorIndex(VectorIndexSearchOptions{
		IndexName:          def.Name,
		Query:              query,
		TopK:               5,
		QueryMode:          VectorIndexQueryModeQuantizedRerank,
		QuantizedIndexName: testOnlineDeltaQuantizedIndexName,
	}); !errors.Is(err, ErrVectorIndexSearchUnavailable) {
		t.Fatalf("all-tombstoned missing quantized assets err=%v want ErrVectorIndexSearchUnavailable", err)
	}
}

func TestVectorOnlineDelta_QuantizedRerank_ConcurrentSearchAndMutate(t *testing.T) {
	dir := t.TempDir()
	const (
		dims      = 32
		baseCount = 240
	)
	d, mgr, col, def := openOnlineDeltaQuantizedTestCollection(t, dir, dims, 4096, true)

	rng := rand.New(rand.NewSource(607805))
	centers := makeVectorCenters(rng, 12, dims)
	ids := make([][]byte, baseCount)
	docs := make([][]byte, baseCount)
	baseVecs := make(map[string][]float32, baseCount)
	for i := 0; i < baseCount; i++ {
		id := fmt.Sprintf("base-%05d", i)
		vec := makeClusteredNormalizedVector(rng, centers, i, 0.12)
		ids[i] = []byte(id)
		docs[i] = makeOnlineNonColumnDoc(t, id, int64(i+1), "base", "b-"+id, vec)
		baseVecs[id] = vec
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		_ = mgr.Close()
		_ = d.Close()
		t.Fatalf("InsertBatch: %v", err)
	}
	if _, err := col.RebuildVectorIndex(def.Name); err != nil {
		_ = mgr.Close()
		_ = d.Close()
		t.Fatalf("RebuildVectorIndex: %v", err)
	}

	// Prepare deterministic mutations applied concurrently with quantized searches.
	const (
		numInserts = 30
		numUpdates = 20
		numDeletes = 20
	)
	expectedInserted := make(map[string][]float32, numInserts)
	expectedUpdated := make(map[string][]float32, numUpdates)
	expectedDeleted := make(map[string]struct{}, numDeletes)
	for i := 0; i < numInserts; i++ {
		expectedInserted[fmt.Sprintf("conc-ins-%04d", i)] = makeClusteredNormalizedVector(rng, centers, i, 0.08)
	}
	for i := 0; i < numUpdates; i++ {
		expectedUpdated[fmt.Sprintf("base-%05d", i*2)] = makeClusteredNormalizedVector(rng, centers, i+5, 0.05)
	}
	for i := 0; i < numDeletes; i++ {
		expectedDeleted[fmt.Sprintf("base-%05d", i*2+1)] = struct{}{}
	}

	stopReaders := make(chan struct{})
	var readerErrs atomic.Int64
	var firstReaderErr atomic.Value
	var readerWG sync.WaitGroup
	for rIdx := 0; rIdx < 4; rIdx++ {
		readerWG.Add(1)
		go func(worker int) {
			defer readerWG.Done()
			localRNG := rand.New(rand.NewSource(int64(9000 + worker)))
			var buf VectorIndexSearchBuffer
			for {
				select {
				case <-stopReaders:
					return
				default:
				}
				query := makeClusteredNormalizedVector(localRNG, centers, worker, 0.15)
				opts := VectorIndexSearchOptions{
					IndexName:                 def.Name,
					Query:                     query,
					TopK:                      8,
					EfSearch:                  48,
					QueryMode:                 VectorIndexQueryModeQuantizedRerank,
					QuantizedIndexName:        testOnlineDeltaQuantizedIndexName,
					QuantizedRerankCandidates: 32,
				}
				var err error
				if worker%2 == 0 {
					_, err = col.SearchVectorIndexWithBuffer(opts, &buf)
				} else {
					opts.IncludeDocuments = true
					_, err = col.SearchVectorIndex(opts)
				}
				if err != nil {
					if readerErrs.Add(1) == 1 {
						firstReaderErr.Store(err.Error())
					}
					return
				}
			}
		}(rIdx)
	}

	timeSeq := int64(baseCount + 1)
	for id, vec := range expectedInserted {
		timeSeq++
		if _, err := col.Insert([]byte(id), makeOnlineNonColumnDoc(t, id, timeSeq, "conc-ins", "body-"+id, vec)); err != nil {
			close(stopReaders)
			readerWG.Wait()
			_ = mgr.Close()
			_ = d.Close()
			t.Fatalf("concurrent insert %s: %v", id, err)
		}
	}
	for id, vec := range expectedUpdated {
		timeSeq++
		if _, err := col.Replace([]byte(id), makeOnlineNonColumnDoc(t, id, timeSeq, "conc-upd", "body-"+id, vec)); err != nil {
			close(stopReaders)
			readerWG.Wait()
			_ = mgr.Close()
			_ = d.Close()
			t.Fatalf("concurrent update %s: %v", id, err)
		}
	}
	for id := range expectedDeleted {
		if err := col.Delete([]byte(id)); err != nil {
			close(stopReaders)
			readerWG.Wait()
			_ = mgr.Close()
			_ = d.Close()
			t.Fatalf("concurrent delete %s: %v", id, err)
		}
	}

	close(stopReaders)
	readerWG.Wait()
	if readerErrs.Load() > 0 {
		_ = mgr.Close()
		_ = d.Close()
		t.Fatalf("concurrent quantized reader failed (%d errors): %v", readerErrs.Load(), firstReaderErr.Load())
	}

	// Close and reopen DB + CollectionManager to verify persistence across restart.
	if err := mgr.Close(); err != nil {
		_ = d.Close()
		t.Fatalf("mgr.Close: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("d.Close: %v", err)
	}

	d2 := openCollectionCommandWALDB(t, dir)
	mgr2 := NewCollectionManager(d2)
	defer func() {
		_ = mgr2.Close()
		_ = d2.Close()
	}()
	col2, err := mgr2.OpenCollection("docs")
	if err != nil {
		t.Fatalf("reopen OpenCollection: %v", err)
	}

	st2, err := col2.VectorIndexStatus(def.Name)
	if err != nil {
		t.Fatalf("reopen VectorIndexStatus: %v", err)
	}
	if !st2.OnlineDeltaActive || st2.OnlineDeltaVectors != numInserts+numUpdates || st2.OnlineDeltaTombstones < numDeletes || st2.BaseGraphGeneration == 0 {
		t.Fatalf("reopen status=%+v want active delta vectors=%d tombstones>=%d baseGen>0", st2, numInserts+numUpdates, numDeletes)
	}

	var buf2 VectorIndexSearchBuffer
	for id, vec := range expectedInserted {
		resp, err := col2.SearchVectorIndexWithBuffer(VectorIndexSearchOptions{
			IndexName:                 def.Name,
			Query:                     vec,
			TopK:                      5,
			EfSearch:                  64,
			QueryMode:                 VectorIndexQueryModeQuantizedRerank,
			QuantizedIndexName:        testOnlineDeltaQuantizedIndexName,
			QuantizedRerankCandidates: 32,
		}, &buf2)
		if err != nil {
			t.Fatalf("reopen search inserted %s: %v", id, err)
		}
		if len(resp.Results) == 0 || string(resp.Results[0].ID) != id {
			t.Fatalf("reopen inserted %s not top-1: got %+v", id, resp.Results)
		}
		break
	}
	for id, vec := range expectedUpdated {
		resp, err := col2.SearchVectorIndex(VectorIndexSearchOptions{
			IndexName:                 def.Name,
			Query:                     vec,
			TopK:                      5,
			EfSearch:                  64,
			QueryMode:                 VectorIndexQueryModeQuantizedRerank,
			QuantizedIndexName:        testOnlineDeltaQuantizedIndexName,
			QuantizedRerankCandidates: 32,
			IncludeDocuments:          true,
		})
		if err != nil {
			t.Fatalf("reopen search updated %s: %v", id, err)
		}
		if len(resp.Results) == 0 || string(resp.Results[0].ID) != id {
			t.Fatalf("reopen updated %s not top-1: got %+v", id, resp.Results)
		}
		break
	}
	for id := range expectedDeleted {
		resp, err := col2.SearchVectorIndexWithBuffer(VectorIndexSearchOptions{
			IndexName:                 def.Name,
			Query:                     baseVecs[id],
			TopK:                      10,
			EfSearch:                  64,
			QueryMode:                 VectorIndexQueryModeQuantizedRerank,
			QuantizedIndexName:        testOnlineDeltaQuantizedIndexName,
			QuantizedRerankCandidates: 32,
		}, &buf2)
		if err != nil {
			t.Fatalf("reopen search deleted %s: %v", id, err)
		}
		for _, r := range resp.Results {
			if _, isDel := expectedDeleted[string(r.ID)]; isDel {
				t.Fatalf("reopen returned deleted base doc %q", r.ID)
			}
		}
	}
}

func BenchmarkVectorOnlineDelta_QuantizedRerank(b *testing.B) {
	const (
		baseCount  = 10000
		dims       = 384
		topK       = 10
		efSearch   = 64
		rerankK    = 64
		numQueries = 16
	)
	deltaCounts := []int{0, 100, 500}

	dir := b.TempDir()
	d, mgr, col, def := openOnlineDeltaQuantizedTestCollection(b, dir, dims, 4096, true)
	defer func() {
		_ = mgr.Close()
		_ = d.Close()
	}()

	rng := rand.New(rand.NewSource(607806))
	centers := makeVectorCenters(rng, 32, dims)

	live := make(map[string][]float32, baseCount+500)
	const batchSize = 500
	for start := 0; start < baseCount; start += batchSize {
		end := min(start+batchSize, baseCount)
		ids := make([][]byte, 0, end-start)
		docs := make([][]byte, 0, end-start)
		for i := start; i < end; i++ {
			id := fmt.Sprintf("base-%05d", i)
			vec := makeClusteredNormalizedVector(rng, centers, i, 0.14)
			ids = append(ids, []byte(id))
			docs = append(docs, makeOnlineNonColumnDoc(b, id, int64(i+1), "base", "payload", vec))
			live[id] = vec
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			b.Fatalf("InsertBatch base [%d:%d]: %v", start, end, err)
		}
	}
	if _, err := col.RebuildVectorIndex(def.Name); err != nil {
		b.Fatalf("RebuildVectorIndex: %v", err)
	}

	queries := make([][]float32, numQueries)
	for i := range queries {
		queries[i] = makeClusteredNormalizedVector(rng, centers, i, 0.14)
	}

	insertedSoFar := 0
	for _, targetDelta := range deltaCounts {
		if targetDelta > insertedSoFar {
			addN := targetDelta - insertedSoFar
			ids := make([][]byte, 0, addN)
			docs := make([][]byte, 0, addN)
			for i := 0; i < addN; i++ {
				idx := insertedSoFar + i
				id := fmt.Sprintf("delta-%05d", idx)
				vec := makeClusteredNormalizedVector(rng, centers, idx, 0.12)
				ids = append(ids, []byte(id))
				docs = append(docs, makeOnlineNonColumnDoc(b, id, int64(baseCount+idx+1), "delta", "delta-payload", vec))
				live[id] = vec
			}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				b.Fatalf("InsertBatch delta %d: %v", targetDelta, err)
			}
			insertedSoFar = targetDelta
		}

		b.Run(fmt.Sprintf("delta_%d", targetDelta), func(b *testing.B) {
			var buf VectorIndexSearchBuffer
			// Warm prepared quantized cache & verify recall@10 >= 0.95 before ResetTimer.
			var recallSum float64
			for qIdx, query := range queries {
				opts := VectorIndexSearchOptions{
					IndexName:                 def.Name,
					Query:                     query,
					TopK:                      topK,
					EfSearch:                  efSearch,
					QueryMode:                 VectorIndexQueryModeQuantizedRerank,
					QuantizedIndexName:        testOnlineDeltaQuantizedIndexName,
					QuantizedRerankCandidates: rerankK,
				}
				resp, err := col.SearchVectorIndexWithBuffer(opts, &buf)
				if err != nil {
					b.Fatalf("warm SearchVectorIndexWithBuffer q=%d: %v", qIdx, err)
				}
				truth := bruteForceCosineTopK(live, query, topK)
				recallSum += computeRecallAtK(resp.Results, truth, topK)
			}
			avgRecall := recallSum / float64(len(queries))
			if avgRecall < 0.95 {
				b.Fatalf("delta_%d recall@10=%.4f want >= 0.95", targetDelta, avgRecall)
			}

			b.ReportAllocs()
			b.ResetTimer()
			var sink int
			for i := 0; i < b.N; i++ {
				resp, err := col.SearchVectorIndexWithBuffer(VectorIndexSearchOptions{
					IndexName:                 def.Name,
					Query:                     queries[i%len(queries)],
					TopK:                      topK,
					EfSearch:                  efSearch,
					QueryMode:                 VectorIndexQueryModeQuantizedRerank,
					QuantizedIndexName:        testOnlineDeltaQuantizedIndexName,
					QuantizedRerankCandidates: rerankK,
				}, &buf)
				if err != nil {
					b.Fatalf("SearchVectorIndexWithBuffer: %v", err)
				}
				sink += len(resp.Results)
			}
			b.StopTimer()
			if sink == 0 {
				b.Fatal("empty benchmark results")
			}
			b.ReportMetric(avgRecall, "recall@10")
		})
	}
}
