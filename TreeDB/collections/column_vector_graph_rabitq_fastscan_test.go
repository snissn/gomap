package collections

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	"strings"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/rabitq"
)

func TestRaBitQFastScanDefinitionNormalization6530(t *testing.T) {
	t.Parallel()

	def := VectorIndexDefinition{
		Name:       "embedding",
		Field:      "embedding",
		Dimensions: 64,
		Metric:     VectorMetricCosine,
		Strategy:   VectorIndexStrategyColumnGraph,
		QuantizedIndexes: []QuantizedVectorIndexDefinition{
			{Name: "q_rabitq", Codec: rabitq.CodecName},
			{Name: "q_fastscan", Codec: QuantizedVectorCodecRaBitQ1BitFastScan},
		},
	}
	got, err := normalizeQuantizedVectorIndexDefinitions(def)
	if err != nil {
		t.Fatalf("normalizeQuantizedVectorIndexDefinitions: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("len=%d want 2", len(got))
	}
	if got[0].Codec != rabitq.CodecName || got[0].Version != rabitq.CodecVersion {
		t.Fatalf("q[0]=%+v want rabitq_1bit v1", got[0])
	}
	if got[1].Codec != QuantizedVectorCodecRaBitQ1BitFastScan || got[1].Version != rabitq.CodecVersion {
		t.Fatalf("q[1]=%+v want rabitq_1bit_fastscan v1", got[1])
	}
	if id := columnVectorGraphQuantizedAssetID(got[0]); id != "quantized/q_rabitq/packed_codes" {
		t.Fatalf("rabitq asset id=%q", id)
	}
	if id := columnVectorGraphQuantizedAssetID(got[1]); id != "quantized/q_fastscan/rabitq_1bit_fastscan/packed_codes" {
		t.Fatalf("fastscan asset id=%q", id)
	}

	for _, bad := range []struct {
		name string
		q    QuantizedVectorIndexDefinition
		want string
	}{
		{
			name: "bad_version",
			q:    QuantizedVectorIndexDefinition{Name: "q", Codec: QuantizedVectorCodecRaBitQ1BitFastScan, Version: 2},
			want: "rabitq_1bit_fastscan version=2",
		},
		{
			name: "with_scalar_u8_calibration",
			q:    QuantizedVectorIndexDefinition{Name: "q", Codec: QuantizedVectorCodecRaBitQ1BitFastScan, ScalarU8Calibration: &ScalarU8CalibrationConfig{Mode: ScalarU8CalibrationModeLegacy}},
			want: "scalar_u8_calibration",
		},
	} {
		t.Run(bad.name, func(t *testing.T) {
			d := def
			d.QuantizedIndexes = []QuantizedVectorIndexDefinition{bad.q}
			if _, err := normalizeQuantizedVectorIndexDefinitions(d); err == nil || !strings.Contains(err.Error(), bad.want) {
				t.Fatalf("err=%v want substring %q", err, bad.want)
			}
		})
	}
}

func TestRaBitQFastScanLeavesExactRaBitQUnchanged6530(t *testing.T) {
	t.Parallel()

	const (
		dims = 64
		rows = 128
	)
	docs, queries := makeMetricParityDataset(dims, rows, false)
	qDefs := []QuantizedVectorIndexDefinition{
		{Name: "q_exact", Codec: rabitq.CodecName, Version: rabitq.CodecVersion},
		{Name: "q_fs", Codec: QuantizedVectorCodecRaBitQ1BitFastScan, Version: rabitq.CodecVersion},
	}
	db, col, def := openHalfPrecisionTestCollection6501(t, t.TempDir(), VectorMetricCosine, dims, qDefs, docs, false)
	defer func() { _ = db.Close() }()

	reader, err := col.openColumnVectorGraphPhysicalRowReader(def.Name, columnVectorGraphPhysicalRowReaderOptions{})
	if err != nil {
		t.Fatalf("openColumnVectorGraphPhysicalRowReader: %v", err)
	}
	defer func() { _ = reader.Close() }()

	var scratchExact, scratchFS columnVectorGraphNativeSearchScratch
	q := queries[0]
	exactScorer, err := reader.prepareRabitQQuantizedScorer(columnVectorGraphNativeSearchQueryModeQuantizedOnly, "q_exact", q, &scratchExact)
	if err != nil {
		t.Fatalf("prepareRabitQQuantizedScorer: %v", err)
	}
	fsScorer, err := reader.prepareRabitQFastScanQuantizedScorer(columnVectorGraphNativeSearchQueryModeQuantizedOnly, "q_fs", q, &scratchFS)
	if err != nil {
		t.Fatalf("prepareRabitQFastScanQuantizedScorer: %v", err)
	}

	allOrds := make([]int, rows)
	shuffledOrds := make([]int, rows)
	for i := 0; i < rows; i++ {
		allOrds[i] = i
		shuffledOrds[i] = (i*37 + 13) % rows
	}
	var statsExact, statsFS columnVectorGraphNativeSearchStats
	exactScores, err := exactScorer.scoreOrdinals(allOrds, nil, &scratchExact, &statsExact)
	if err != nil {
		t.Fatalf("exact scoreOrdinals: %v", err)
	}
	fsContigScores, err := fsScorer.scoreOrdinals(allOrds, nil, &scratchFS, &statsFS)
	if err != nil {
		t.Fatalf("fastscan contiguous scoreOrdinals: %v", err)
	}
	fsShuffledScores, err := fsScorer.scoreOrdinals(shuffledOrds, nil, &scratchFS, &statsFS)
	if err != nil {
		t.Fatalf("fastscan shuffled scoreOrdinals: %v", err)
	}

	var maxDiff float64
	for i := 0; i < rows; i++ {
		singleFS, err := fsScorer.scoreOrdinal(i, &scratchFS, &statsFS)
		if err != nil {
			t.Fatalf("fastscan scoreOrdinal(%d): %v", i, err)
		}
		if singleFS != fsContigScores[i] {
			t.Fatalf("ordinal=%d single=%v != contiguous=%v", i, singleFS, fsContigScores[i])
		}
		if diff := math.Abs(exactScores[i] - fsContigScores[i]); diff > maxDiff {
			maxDiff = diff
		}
	}
	for i, ord := range shuffledOrds {
		if fsShuffledScores[i] != fsContigScores[ord] {
			t.Fatalf("shuffled[%d] (ord=%d) score=%v != contiguous=%v", i, ord, fsShuffledScores[i], fsContigScores[ord])
		}
	}
	if maxDiff > 0.05 {
		t.Fatalf("max |exact_rabitq - fastscan| = %v want <= 0.05", maxDiff)
	}
}

func TestRaBitQFastScanAllMetricsAndRecall6530(t *testing.T) {
	t.Parallel()

	const (
		dims = 64
		rows = 180
		topK = 10
	)
	qDefs := []QuantizedVectorIndexDefinition{
		{Name: "q_fastscan", Codec: QuantizedVectorCodecRaBitQ1BitFastScan, Version: rabitq.CodecVersion},
	}

	for _, metric := range []VectorMetric{VectorMetricCosine, VectorMetricInnerProduct, VectorMetricL2} {
		t.Run(metric.String(), func(t *testing.T) {
			includeZero := metric != VectorMetricCosine
			docs, queries := makeMetricParityDataset(dims, rows, includeZero)
			db, col, def := openHalfPrecisionTestCollection6501(t, t.TempDir(), metric, dims, qDefs, docs, false)
			defer func() { _ = db.Close() }()

			var buf VectorIndexSearchBuffer
			var totalRecallRerank float64
			for qi, q := range queries {
				gt := groundTruthTopK(metric, docs, q, topK, "")

				// quantized_only
				qOnlyResp, err := col.SearchVectorIndexWithBuffer(VectorIndexSearchOptions{
					IndexName:          def.Name,
					Query:              q,
					TopK:               topK,
					EfSearch:           128,
					QueryMode:          VectorIndexQueryModeQuantizedOnly,
					QuantizedIndexName: "q_fastscan",
					StatsMode:          VectorIndexSearchStatsModeFullDiagnostics,
				}, &buf)
				if err != nil {
					t.Fatalf("quantized_only query %d: %v", qi, err)
				}
				if len(qOnlyResp.Results) != topK {
					t.Fatalf("quantized_only query %d len=%d want %d", qi, len(qOnlyResp.Results), topK)
				}
				if qOnlyResp.Stats.QuantizedScorerActive != 1 || qOnlyResp.Stats.QuantizedScoreCalls == 0 {
					t.Fatalf("quantized_only query %d stats=%+v want active quantized scorer", qi, qOnlyResp.Stats)
				}

				// quantized_rerank
				qRerankResp, err := col.SearchVectorIndexWithBuffer(VectorIndexSearchOptions{
					IndexName:                 def.Name,
					Query:                     q,
					TopK:                      topK,
					EfSearch:                  128,
					QueryMode:                 VectorIndexQueryModeQuantizedRerank,
					QuantizedIndexName:        "q_fastscan",
					QuantizedRerankCandidates: 128,
					StatsMode:                 VectorIndexSearchStatsModeFullDiagnostics,
				}, &buf)
				if err != nil {
					t.Fatalf("quantized_rerank query %d: %v", qi, err)
				}
				if len(qRerankResp.Results) != topK {
					t.Fatalf("quantized_rerank query %d len=%d want %d", qi, len(qRerankResp.Results), topK)
				}
				if qRerankResp.Stats.QuantizedScorerActive != 1 || qRerankResp.Stats.QuantizedScoreCalls == 0 {
					t.Fatalf("quantized_rerank query %d stats=%+v want active quantized scorer", qi, qRerankResp.Stats)
				}
				totalRecallRerank += recallAtK(qRerankResp.Results, gt)
			}
			avgRecall := totalRecallRerank / float64(len(queries))
			t.Logf("metric=%-13s codec=rabitq_1bit_fastscan mode=quantized_rerank avg Recall@%d = %.4f", metric, topK, avgRecall)
			if avgRecall < 0.95 {
				t.Fatalf("metric=%s quantized_rerank Recall@%d=%.4f want >= 0.95", metric, topK, avgRecall)
			}
		})
	}
}

func TestRaBitQFastScanFilteredHybridOnlineDeltaCompactReopen6530(t *testing.T) {
	t.Parallel()

	const (
		dims = 64
		rows = 160
		topK = 8
	)
	docs, queries := makeMetricParityDataset(dims, rows, false)
	qDefs := []QuantizedVectorIndexDefinition{
		{Name: "q_fastscan", Codec: QuantizedVectorCodecRaBitQ1BitFastScan, Version: rabitq.CodecVersion},
	}
	dir := t.TempDir()
	db, col, def := openHalfPrecisionTestCollection6501(t, dir, VectorMetricCosine, dims, qDefs, docs, true)

	// 1. Filtered ANN across exact_bitmap, bitmap_gated_hnsw, and oversampled_post_filter
	for _, fs := range []struct {
		name  string
		count int
	}{
		{name: "exact_bitmap", count: 16},
		{name: "bitmap_gated_hnsw", count: 40},
		{name: "oversampled_post_filter", count: 120},
	} {
		allowed := make([][]byte, 0, fs.count)
		allowedSet := make(map[string]struct{}, fs.count)
		for i := 0; i < fs.count; i++ {
			allowed = append(allowed, []byte(docs[i].id))
			allowedSet[docs[i].id] = struct{}{}
		}
		for _, mode := range []VectorIndexQueryMode{VectorIndexQueryModeQuantizedOnly, VectorIndexQueryModeQuantizedRerank} {
			opts := VectorIndexSearchOptions{
				IndexName:          def.Name,
				Query:              queries[0],
				TopK:               topK,
				EfSearch:           96,
				QueryMode:          mode,
				QuantizedIndexName: "q_fastscan",
				StatsMode:          VectorIndexSearchStatsModeFullDiagnostics,
			}
			if mode == VectorIndexQueryModeQuantizedRerank {
				opts.QuantizedRerankCandidates = 12
			}
			resp, err := col.SearchVectorIndexFiltered(context.Background(), opts, NewSortedDocIDSet(allowed))
			if err != nil {
				_ = db.Close()
				t.Fatalf("filtered route=%s mode=%s: %v", fs.name, mode, err)
			}
			if len(resp.Results) != topK {
				_ = db.Close()
				t.Fatalf("filtered route=%s mode=%s len=%d want %d", fs.name, mode, len(resp.Results), topK)
			}
			for _, r := range resp.Results {
				if _, ok := allowedSet[string(r.ID)]; !ok {
					_ = db.Close()
					t.Fatalf("filtered route=%s mode=%s returned disallowed id %q", fs.name, mode, string(r.ID))
				}
			}
			if resp.Stats.QuantizedScorerActive != 1 {
				_ = db.Close()
				t.Fatalf("filtered route=%s mode=%s stats=%+v want QuantizedScorerActive=1", fs.name, mode, resp.Stats)
			}
		}
	}

	// 2. Hybrid BM25F + HNSW RRF (quantized_rerank)
	hResp, err := col.SearchHybrid(HybridSearchOptions{
		TopK: topK,
		Text: &HybridTextQuery{
			IndexName:      "lexical",
			Query:          "quantum storage engine",
			CandidateLimit: 30,
		},
		Vector: &HybridVectorQuery{
			IndexName:                 def.Name,
			Query:                     queries[0],
			CandidateLimit:            30,
			EfSearch:                  96,
			QueryMode:                 VectorIndexQueryModeQuantizedRerank,
			QuantizedIndexName:        "q_fastscan",
			QuantizedRerankCandidates: 64,
		},
	})
	if err != nil {
		_ = db.Close()
		t.Fatalf("SearchHybrid quantized_rerank: %v", err)
	}
	if len(hResp.Results) == 0 {
		_ = db.Close()
		t.Fatalf("SearchHybrid quantized_rerank returned 0 results")
	}

	// 3. Online delta mutation (insert exact match for queries[0]) + search + CompactVectorIndex
	deltaDocID := "delta-exact-hit"
	rawDelta, err := json.Marshal(map[string]any{
		"group":     "g0",
		"body":      "topic g0 delta quantum storage engine",
		"embedding": queries[0],
	})
	if err != nil {
		_ = db.Close()
		t.Fatalf("marshal delta doc: %v", err)
	}
	if _, err := col.InsertBatch([][]byte{[]byte(deltaDocID)}, [][]byte{rawDelta}); err != nil {
		_ = db.Close()
		t.Fatalf("InsertBatch delta: %v", err)
	}

	var buf VectorIndexSearchBuffer
	onlineResp, err := col.SearchVectorIndexWithBuffer(VectorIndexSearchOptions{
		IndexName:                 def.Name,
		Query:                     queries[0],
		TopK:                      topK,
		EfSearch:                  96,
		QueryMode:                 VectorIndexQueryModeQuantizedRerank,
		QuantizedIndexName:        "q_fastscan",
		QuantizedRerankCandidates: 64,
		StatsMode:                 VectorIndexSearchStatsModeFullDiagnostics,
	}, &buf)
	if err != nil {
		_ = db.Close()
		t.Fatalf("online delta search: %v", err)
	}
	if len(onlineResp.Results) == 0 || string(onlineResp.Results[0].ID) != deltaDocID {
		_ = db.Close()
		t.Fatalf("online delta search top0=%+v want %q", onlineResp.Results, deltaDocID)
	}

	if _, err := col.CompactVectorIndex(context.Background(), def.Name); err != nil {
		_ = db.Close()
		t.Fatalf("CompactVectorIndex: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("db.Close: %v", err)
	}

	// 4. Reopen and verify durability + search
	reopenedDB, err := backenddb.Open(backenddb.Options{Dir: dir, CommandWAL: true, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("reopen db.Open: %v", err)
	}
	defer func() { _ = reopenedDB.Close() }()
	reopenedCol, err := NewCollectionManager(reopenedDB).OpenCollection("items")
	if err != nil {
		t.Fatalf("reopen OpenCollection: %v", err)
	}
	reopenResp, err := reopenedCol.SearchVectorIndexWithBuffer(VectorIndexSearchOptions{
		IndexName:                 def.Name,
		Query:                     queries[0],
		TopK:                      topK,
		EfSearch:                  96,
		QueryMode:                 VectorIndexQueryModeQuantizedRerank,
		QuantizedIndexName:        "q_fastscan",
		QuantizedRerankCandidates: 64,
		StatsMode:                 VectorIndexSearchStatsModeFullDiagnostics,
	}, &buf)
	if err != nil {
		t.Fatalf("reopen search: %v", err)
	}
	if len(reopenResp.Results) == 0 || string(reopenResp.Results[0].ID) != deltaDocID {
		t.Fatalf("reopen search top0=%+v want %q", reopenResp.Results, deltaDocID)
	}
	if reopenResp.Stats.QuantizedScorerActive != 1 {
		t.Fatalf("reopen search stats=%+v want QuantizedScorerActive=1", reopenResp.Stats)
	}
}

func BenchmarkRaBitQFastScanVsExactScorer6530(b *testing.B) {
	rng := rand.New(rand.NewSource(6530))
	for _, dims := range []int{128, 768, 1536} {
		const rows = 1024
		docs := make([]metricParityDoc, rows)
		for i := 0; i < rows; i++ {
			v := make([]float32, dims)
			for d := 0; d < dims; d++ {
				v[d] = float32(rng.NormFloat64())
			}
			docs[i] = metricParityDoc{
				id:     fmt.Sprintf("d-%04d", i),
				group:  fmt.Sprintf("g%d", i%4),
				vector: v,
			}
		}
		query := make([]float32, dims)
		for d := 0; d < dims; d++ {
			query[d] = float32(rng.NormFloat64())
		}
		qDefs := []QuantizedVectorIndexDefinition{
			{Name: "q_exact", Codec: rabitq.CodecName, Version: rabitq.CodecVersion},
			{Name: "q_fs", Codec: QuantizedVectorCodecRaBitQ1BitFastScan, Version: rabitq.CodecVersion},
		}
		db, col, def := openHalfPrecisionTestCollection6501ForBench(b, b.TempDir(), VectorMetricCosine, dims, qDefs, docs)
		reader, err := col.openColumnVectorGraphPhysicalRowReader(def.Name, columnVectorGraphPhysicalRowReaderOptions{})
		if err != nil {
			_ = db.Close()
			b.Fatalf("openColumnVectorGraphPhysicalRowReader: %v", err)
		}

		var scratchExact, scratchFS columnVectorGraphNativeSearchScratch
		exactScorer, err := reader.prepareRabitQQuantizedScorer(columnVectorGraphNativeSearchQueryModeQuantizedOnly, "q_exact", query, &scratchExact)
		if err != nil {
			_ = reader.Close()
			_ = db.Close()
			b.Fatalf("prepareRabitQQuantizedScorer: %v", err)
		}
		fsScorer, err := reader.prepareRabitQFastScanQuantizedScorer(columnVectorGraphNativeSearchQueryModeQuantizedOnly, "q_fs", query, &scratchFS)
		if err != nil {
			_ = reader.Close()
			_ = db.Close()
			b.Fatalf("prepareRabitQFastScanQuantizedScorer: %v", err)
		}

		contigOrds := make([]int, rows)
		for i := range contigOrds {
			contigOrds[i] = i
		}
		batch32Ords := make([]int, 32)
		for i := range batch32Ords {
			batch32Ords[i] = (i*29 + 7) % rows
		}
		dst := make([]float64, rows)

		b.Run(fmt.Sprintf("dim=%d/contig1024/rabitq_1bit", dims), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := exactScorer.scoreOrdinals(contigOrds, dst, &scratchExact, nil); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rows), "ns/vec")
		})
		b.Run(fmt.Sprintf("dim=%d/contig1024/rabitq_1bit_fastscan", dims), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := fsScorer.scoreOrdinals(contigOrds, dst, &scratchFS, nil); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rows), "ns/vec")
		})
		b.Run(fmt.Sprintf("dim=%d/random32/rabitq_1bit", dims), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := exactScorer.scoreOrdinals(batch32Ords, dst[:32], &scratchExact, nil); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*32), "ns/vec")
		})
		b.Run(fmt.Sprintf("dim=%d/random32/rabitq_1bit_fastscan", dims), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := fsScorer.scoreOrdinals(batch32Ords, dst[:32], &scratchFS, nil); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*32), "ns/vec")
		})

		_ = reader.Close()
		_ = db.Close()
	}
}

func openHalfPrecisionTestCollection6501ForBench(
	b *testing.B,
	dir string,
	metric VectorMetric,
	dims int,
	qDefs []QuantizedVectorIndexDefinition,
	docs []metricParityDoc,
) (*backenddb.DB, *Collection, VectorIndexDefinition) {
	b.Helper()
	db, err := backenddb.Open(backenddb.Options{Dir: dir, CommandWAL: true, DisableBackgroundPrune: true})
	if err != nil {
		b.Fatalf("db.Open: %v", err)
	}
	mgr := NewCollectionManager(db)
	def := VectorIndexDefinition{
		Name:             "embedding",
		Field:            "embedding",
		Dimensions:       dims,
		Metric:           metric,
		Strategy:         VectorIndexStrategyColumnGraph,
		M:                16,
		EfConstruction:   64,
		EfSearch:         64,
		QuantizedIndexes: qDefs,
	}
	meta := &CollectionMeta{
		Name: "items",
		Options: CollectionOptions{
			ColumnStore: &ColumnStoreConfig{
				Enabled: true,
				Columns: []ColumnStoreColumn{
					{Name: "group", Path: "group", ValueType: ColumnStoreValueString},
					{Name: "embedding", Path: "embedding", Owner: TypedStorageOwnerColumnPart, ValueType: ColumnStoreValueFloat32Vector, VectorDims: dims},
				},
			},
		},
		VectorIndexes: []VectorIndexDefinition{def},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		_ = db.Close()
		b.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("items")
	if err != nil {
		_ = db.Close()
		b.Fatalf("OpenCollection: %v", err)
	}
	ids := make([][]byte, len(docs))
	payloads := make([][]byte, len(docs))
	for i, doc := range docs {
		raw, err := json.Marshal(map[string]any{
			"group":     doc.group,
			"embedding": doc.vector,
		})
		if err != nil {
			_ = db.Close()
			b.Fatalf("marshal doc %d: %v", i, err)
		}
		ids[i] = []byte(doc.id)
		payloads[i] = raw
	}
	if _, err := col.InsertBatch(ids, payloads); err != nil {
		_ = db.Close()
		b.Fatalf("InsertBatch: %v", err)
	}
	if _, err := col.RebuildVectorIndex(def.Name); err != nil {
		_ = db.Close()
		b.Fatalf("RebuildVectorIndex: %v", err)
	}
	return db, col, def
}
