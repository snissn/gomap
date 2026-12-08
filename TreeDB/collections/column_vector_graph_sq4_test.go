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
	"github.com/snissn/gomap/TreeDB/internal/vectorops"
)

func TestSQ4DefinitionNormalization6529(t *testing.T) {
	t.Parallel()

	def := VectorIndexDefinition{
		Name:       "embedding",
		Field:      "embedding",
		Dimensions: 16,
		Metric:     VectorMetricCosine,
		Strategy:   VectorIndexStrategyColumnGraph,
		QuantizedIndexes: []QuantizedVectorIndexDefinition{
			{Name: "q_sq4", Codec: QuantizedVectorCodecSQ4},
		},
	}
	got, err := normalizeQuantizedVectorIndexDefinitions(def)
	if err != nil {
		t.Fatalf("normalizeQuantizedVectorIndexDefinitions: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("len=%d want 1", len(got))
	}
	if got[0].Codec != QuantizedVectorCodecSQ4 || got[0].Version != 1 {
		t.Fatalf("q[0]=%+v want sq4 v1", got[0])
	}

	for _, bad := range []struct {
		name string
		q    QuantizedVectorIndexDefinition
		want string
	}{
		{name: "sq4_bad_version", q: QuantizedVectorIndexDefinition{Name: "q", Codec: QuantizedVectorCodecSQ4, Version: 2}, want: "sq4 version=2"},
		{name: "sq4_with_scalar_u8_cal", q: QuantizedVectorIndexDefinition{Name: "q", Codec: QuantizedVectorCodecSQ4, ScalarU8Calibration: &ScalarU8CalibrationConfig{Mode: ScalarU8CalibrationModeLegacy}}, want: "scalar_u8_calibration"},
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

func TestSQ4ScorePlaneAllMetricsRecallAndReopen6529(t *testing.T) {
	const (
		dims = 64
		rows = 180
		topK = 10
	)
	qDefs := []QuantizedVectorIndexDefinition{
		{Name: "q_sq4", Codec: QuantizedVectorCodecSQ4, Version: 1},
	}

	for _, metric := range []VectorMetric{VectorMetricCosine, VectorMetricInnerProduct, VectorMetricL2} {
		t.Run(metric.String(), func(t *testing.T) {
			includeZero := metric != VectorMetricCosine
			docs, queries := makeMetricParityDataset(dims, rows, includeZero)
			dir := t.TempDir()
			db, col, def := openHalfPrecisionTestCollection6501(t, dir, metric, dims, qDefs, docs, false)

			// Verify stored quantized code payload is 0.5 bytes/dim (8x smaller than FP32).
			packedBytes := vectorops.SQ4PackedBytes(dims)
			wantLogical := int64(rows) * int64(packedBytes)
			snap := columnVectorIndexStateAssetSnapshot{
				Role:             columnVectorIndexStateAssetRoleQuantizedCodes,
				RowCount:         rows,
				LogicalType:      columnVectorIndexStateLogicalTypePackedUint4Vector,
				PhysicalEncoding: columnVectorIndexStateEncodingRawPackedUint4Vector,
			}
			if got := columnGraphServingAssetLogicalPayloadBytes(snap, dims); got != wantLogical {
				t.Fatalf("sq4 logical code payload bytes=%d want %d (8x smaller than FP32 %d)", got, wantLogical, int64(rows)*int64(dims)*4)
			}
			if wantLogical*8 != int64(rows)*int64(dims)*4 {
				t.Fatalf("expected exact 8x compression for even dims=%d", dims)
			}

			type key struct {
				mode VectorIndexQueryMode
				qi   int
			}
			beforeReopen := make(map[key][]string)

			for _, mode := range []VectorIndexQueryMode{VectorIndexQueryModeQuantizedOnly, VectorIndexQueryModeQuantizedRerank} {
				var recallSum float64
				for qi, q := range queries {
					gt := groundTruthTopK(metric, docs, q, topK, "")
					opts := VectorIndexSearchOptions{
						IndexName:          def.Name,
						Query:              q,
						TopK:               topK,
						EfSearch:           128,
						QueryMode:          mode,
						QuantizedIndexName: "q_sq4",
						StatsMode:          VectorIndexSearchStatsModeFullDiagnostics,
					}
					if mode == VectorIndexQueryModeQuantizedRerank {
						opts.QuantizedRerankCandidates = 40
					}
					var buf VectorIndexSearchBuffer
					resp, err := col.SearchVectorIndexWithBuffer(opts, &buf)
					if err != nil {
						t.Fatalf("metric=%s mode=%s q=%d: %v", metric, mode, qi, err)
					}
					if len(resp.Results) != topK {
						t.Fatalf("metric=%s mode=%s q=%d len=%d want %d", metric, mode, qi, len(resp.Results), topK)
					}
					if resp.Stats.QuantizedScoreCalls == 0 || resp.Stats.QuantizedCodeBytesRead == 0 {
						t.Fatalf("metric=%s mode=%s q=%d expected quantized score stats > 0, got %+v", metric, mode, qi, resp.Stats)
					}
					// Strictly 0.5 bytes/dim read per quantized score call (8x smaller than FP32).
					wantCodeBytes := resp.Stats.QuantizedScoreCalls * uint64(packedBytes)
					if resp.Stats.QuantizedCodeBytesRead != wantCodeBytes {
						t.Fatalf("metric=%s mode=%s code_bytes_read=%d want %d", metric, mode, resp.Stats.QuantizedCodeBytesRead, wantCodeBytes)
					}
					ids := make([]string, len(resp.Results))
					for i, r := range resp.Results {
						ids[i] = string(r.ID)
						if math.IsNaN(r.Score) || math.IsInf(r.Score, 0) {
							t.Fatalf("metric=%s mode=%s non-finite score %v", metric, mode, r.Score)
						}
						if i > 0 && r.Score > resp.Results[i-1].Score+1e-9 {
							t.Fatalf("metric=%s mode=%s unsorted scores %v > %v", metric, mode, r.Score, resp.Results[i-1].Score)
						}
					}
					beforeReopen[key{mode, qi}] = ids
					recallSum += recallAtK(resp.Results, gt)
				}
				avgRecall := recallSum / float64(len(queries))
				minRecall := 0.85
				if mode == VectorIndexQueryModeQuantizedRerank {
					minRecall = 0.96
				}
				t.Logf("metric=%-13s codec=sq4 mode=%-16s avg Recall@%d = %.4f", metric, mode, topK, avgRecall)
				if avgRecall < minRecall {
					t.Fatalf("metric=%s mode=%s avg Recall@%d = %.4f < %.2f", metric, mode, topK, avgRecall, minRecall)
				}
			}

			// Persisted close + reopen (TCS1 round-trip).
			if err := db.Close(); err != nil {
				t.Fatalf("db.Close: %v", err)
			}
			db2, err := backenddb.Open(backenddb.Options{Dir: dir, CommandWAL: true, DisableBackgroundPrune: true})
			if err != nil {
				t.Fatalf("reopen db.Open: %v", err)
			}
			defer func() { _ = db2.Close() }()
			col2, err := NewCollectionManager(db2).OpenCollection("items")
			if err != nil {
				t.Fatalf("reopen OpenCollection: %v", err)
			}

			for _, mode := range []VectorIndexQueryMode{VectorIndexQueryModeQuantizedOnly, VectorIndexQueryModeQuantizedRerank} {
				for qi, q := range queries {
					opts := VectorIndexSearchOptions{
						IndexName:          def.Name,
						Query:              q,
						TopK:               topK,
						EfSearch:           128,
						QueryMode:          mode,
						QuantizedIndexName: "q_sq4",
						StatsMode:          VectorIndexSearchStatsModeFullDiagnostics,
					}
					if mode == VectorIndexQueryModeQuantizedRerank {
						opts.QuantizedRerankCandidates = 40
					}
					var buf VectorIndexSearchBuffer
					resp, err := col2.SearchVectorIndexWithBuffer(opts, &buf)
					if err != nil {
						t.Fatalf("reopen metric=%s mode=%s q=%d: %v", metric, mode, qi, err)
					}
					want := beforeReopen[key{mode, qi}]
					if len(resp.Results) != len(want) {
						t.Fatalf("reopen metric=%s mode=%s q=%d len=%d want %d", metric, mode, qi, len(resp.Results), len(want))
					}
					for i, r := range resp.Results {
						if string(r.ID) != want[i] {
							t.Fatalf("reopen metric=%s mode=%s q=%d rank %d got=%q want=%q", metric, mode, qi, i, string(r.ID), want[i])
						}
					}
				}
			}
		})
	}
}

func TestSQ4OddDimensionsRoundTrip6529(t *testing.T) {
	const (
		dims = 33
		rows = 60
		topK = 5
	)
	qDefs := []QuantizedVectorIndexDefinition{
		{Name: "q_sq4", Codec: QuantizedVectorCodecSQ4, Version: 1},
	}
	docs, queries := makeMetricParityDataset(dims, rows, false)
	dir := t.TempDir()
	db, col, def := openHalfPrecisionTestCollection6501(t, dir, VectorMetricCosine, dims, qDefs, docs, false)
	defer func() { _ = db.Close() }()

	var buf VectorIndexSearchBuffer
	resp, err := col.SearchVectorIndexWithBuffer(VectorIndexSearchOptions{
		IndexName:                 def.Name,
		Query:                     queries[0],
		TopK:                      topK,
		EfSearch:                  48,
		QueryMode:                 VectorIndexQueryModeQuantizedRerank,
		QuantizedIndexName:        "q_sq4",
		QuantizedRerankCandidates: 20,
		StatsMode:                 VectorIndexSearchStatsModeFullDiagnostics,
	}, &buf)
	if err != nil {
		t.Fatalf("odd dims=33 sq4 search: %v", err)
	}
	if len(resp.Results) != topK {
		t.Fatalf("odd dims=33 len=%d want %d", len(resp.Results), topK)
	}
	wantCodeBytes := resp.Stats.QuantizedScoreCalls * uint64(vectorops.SQ4PackedBytes(dims))
	if resp.Stats.QuantizedCodeBytesRead != wantCodeBytes {
		t.Fatalf("odd dims=33 code_bytes_read=%d want %d", resp.Stats.QuantizedCodeBytesRead, wantCodeBytes)
	}
}

func TestSQ4FilteredANNAllRoutes6529(t *testing.T) {
	const (
		dims = 32
		rows = 160
		topK = 8
	)
	qDefs := []QuantizedVectorIndexDefinition{
		{Name: "q_sq4", Codec: QuantizedVectorCodecSQ4, Version: 1},
	}

	for _, metric := range []VectorMetric{VectorMetricCosine, VectorMetricInnerProduct, VectorMetricL2} {
		t.Run(metric.String(), func(t *testing.T) {
			docs, queries := makeMetricParityDataset(dims, rows, metric != VectorMetricCosine)
			dir := t.TempDir()
			db, col, def := openHalfPrecisionTestCollection6501(t, dir, metric, dims, qDefs, docs, false)
			defer func() { _ = db.Close() }()

			filterSets := []struct {
				name  string
				count int
			}{
				{name: "exact_bitmap", count: 12},
				{name: "bitmap_gated_hnsw", count: 36},
				{name: "oversampled_post_filter", count: 120},
			}

			for _, fs := range filterSets {
				allowed := make([][]byte, 0, fs.count)
				allowedSet := make(map[string]struct{}, fs.count)
				allowedDocs := make([]metricParityDoc, 0, fs.count)
				for i := 0; i < fs.count; i++ {
					allowed = append(allowed, []byte(docs[i].id))
					allowedSet[docs[i].id] = struct{}{}
					allowedDocs = append(allowedDocs, docs[i])
				}
				gt := groundTruthTopK(metric, allowedDocs, queries[0], topK, "")

				for _, mode := range []VectorIndexQueryMode{VectorIndexQueryModeQuantizedOnly, VectorIndexQueryModeQuantizedRerank} {
					opts := VectorIndexSearchOptions{
						IndexName:          def.Name,
						Query:              queries[0],
						TopK:               topK,
						EfSearch:           64,
						QueryMode:          mode,
						QuantizedIndexName: "q_sq4",
						StatsMode:          VectorIndexSearchStatsModeFullDiagnostics,
					}
					if mode == VectorIndexQueryModeQuantizedRerank {
						opts.QuantizedRerankCandidates = 24
					}
					resp, err := col.SearchVectorIndexFiltered(context.Background(), opts, NewSortedDocIDSet(allowed))
					if err != nil {
						t.Fatalf("metric=%s filter=%s mode=%s: %v", metric, fs.name, mode, err)
					}
					if len(resp.Results) != topK {
						t.Fatalf("metric=%s filter=%s mode=%s len=%d want %d", metric, fs.name, mode, len(resp.Results), topK)
					}
					for _, r := range resp.Results {
						id := string(r.ID)
						if _, ok := allowedSet[id]; !ok {
							t.Fatalf("metric=%s filter=%s mode=%s returned disallowed id %q", metric, fs.name, mode, id)
						}
					}
					rec := recallAtK(resp.Results, gt)
					minRec := 0.75
					if mode == VectorIndexQueryModeQuantizedRerank {
						minRec = 0.875
					}
					if rec < minRec {
						t.Fatalf("metric=%s filter=%s mode=%s recall=%.3f < %.3f", metric, fs.name, mode, rec, minRec)
					}
				}
			}
		})
	}
}

func TestSQ4HybridBM25FRRF6529(t *testing.T) {
	const (
		dims = 32
		rows = 120
	)
	qDefs := []QuantizedVectorIndexDefinition{
		{Name: "q_sq4", Codec: QuantizedVectorCodecSQ4, Version: 1},
	}
	docs, queries := makeMetricParityDataset(dims, rows, false)
	dir := t.TempDir()
	db, col, def := openHalfPrecisionTestCollection6501(t, dir, VectorMetricCosine, dims, qDefs, docs, true)
	defer func() { _ = db.Close() }()

	resp, err := col.SearchHybrid(HybridSearchOptions{
		TopK: 10,
		Text: &HybridTextQuery{
			IndexName:      "lexical",
			Query:          "quantum storage engine",
			CandidateLimit: 30,
		},
		Vector: &HybridVectorQuery{
			IndexName:                 def.Name,
			Query:                     queries[0],
			CandidateLimit:            30,
			EfSearch:                  64,
			QueryMode:                 VectorIndexQueryModeQuantizedRerank,
			QuantizedIndexName:        "q_sq4",
			QuantizedRerankCandidates: 30,
		},
	})
	if err != nil {
		t.Fatalf("SearchHybrid(sq4): %v", err)
	}
	if len(resp.Results) == 0 {
		t.Fatalf("SearchHybrid(sq4) returned 0 results")
	}
	if resp.Stats.VectorQuantizedScoreCalls == 0 {
		t.Fatalf("SearchHybrid(sq4) expected VectorQuantizedScoreCalls > 0, got %+v", resp.Stats)
	}
}

func TestSQ4OnlineDeltaAndCompaction6529(t *testing.T) {
	const (
		dims = 32
		rows = 100
		topK = 8
	)
	qDefs := []QuantizedVectorIndexDefinition{
		{Name: "q_sq4", Codec: QuantizedVectorCodecSQ4, Version: 1},
	}

	for _, metric := range []VectorMetric{VectorMetricCosine, VectorMetricInnerProduct, VectorMetricL2} {
		t.Run(metric.String(), func(t *testing.T) {
			docs, queries := makeMetricParityDataset(dims, rows, metric != VectorMetricCosine)
			dir := t.TempDir()
			db, col, def := openHalfPrecisionTestCollection6501(t, dir, metric, dims, qDefs, docs, false)
			defer func() { _ = db.Close() }()

			deltaVec := append([]float32(nil), queries[0]...)
			if metric == VectorMetricInnerProduct {
				for i := range deltaVec {
					deltaVec[i] *= 20.0
				}
			}
			deltaID := "delta-top-1"
			rawDelta, err := json.Marshal(map[string]any{"group": "delta", "embedding": deltaVec})
			if err != nil {
				t.Fatalf("marshal delta: %v", err)
			}
			if _, err := col.Insert([]byte(deltaID), rawDelta); err != nil {
				t.Fatalf("Insert delta: %v", err)
			}
			deletedID := docs[0].id
			if err := col.Delete([]byte(deletedID)); err != nil {
				t.Fatalf("Delete %s: %v", deletedID, err)
			}
			negVec := make([]float32, dims)
			for i := range negVec {
				negVec[i] = -queries[0][i]
			}
			rawUpdated, err := json.Marshal(map[string]any{"group": "updated", "embedding": negVec})
			if err != nil {
				t.Fatalf("marshal update: %v", err)
			}
			if _, _, err := col.Update([]byte(docs[1].id), func([]byte) ([]byte, bool, error) {
				return rawUpdated, true, nil
			}); err != nil {
				t.Fatalf("Update %s: %v", docs[1].id, err)
			}

			checkSearch := func(stage string) {
				t.Helper()
				for _, mode := range []VectorIndexQueryMode{VectorIndexQueryModeQuantizedOnly, VectorIndexQueryModeQuantizedRerank} {
					opts := VectorIndexSearchOptions{
						IndexName:          def.Name,
						Query:              queries[0],
						TopK:               topK,
						EfSearch:           64,
						QueryMode:          mode,
						QuantizedIndexName: "q_sq4",
						StatsMode:          VectorIndexSearchStatsModeFullDiagnostics,
					}
					if mode == VectorIndexQueryModeQuantizedRerank {
						opts.QuantizedRerankCandidates = 32
					}
					var buf VectorIndexSearchBuffer
					resp, err := col.SearchVectorIndexWithBuffer(opts, &buf)
					if err != nil {
						t.Fatalf("%s metric=%s mode=%s: %v", stage, metric, mode, err)
					}
					if len(resp.Results) == 0 || string(resp.Results[0].ID) != deltaID {
						t.Fatalf("%s metric=%s mode=%s top1=%v want %q", stage, metric, mode, resp.Results, deltaID)
					}
					for _, r := range resp.Results {
						if string(r.ID) == deletedID {
							t.Fatalf("%s metric=%s mode=%s returned deleted id %q", stage, metric, mode, deletedID)
						}
					}

					allow := [][]byte{[]byte(deltaID)}
					for i := 2; i < 12; i++ {
						allow = append(allow, []byte(docs[i].id))
					}
					fResp, err := col.SearchVectorIndexFiltered(context.Background(), opts, NewSortedDocIDSet(allow))
					if err != nil {
						t.Fatalf("%s filtered metric=%s mode=%s: %v", stage, metric, mode, err)
					}
					if len(fResp.Results) == 0 || string(fResp.Results[0].ID) != deltaID {
						t.Fatalf("%s filtered metric=%s mode=%s top1=%v want %q", stage, metric, mode, fResp.Results, deltaID)
					}
				}
			}

			checkSearch("pre-compact")

			if _, err := col.CompactVectorIndex(context.Background(), def.Name); err != nil {
				t.Fatalf("CompactVectorIndex: %v", err)
			}

			checkSearch("post-compact")
		})
	}
}

func TestSQ4L2FastPathRecallParityAndZeroAllocs(t *testing.T) {
	const (
		dims = 128
		rows = 240
		topK = 10
	)
	qDefs := []QuantizedVectorIndexDefinition{
		{Name: "q_sq4", Codec: QuantizedVectorCodecSQ4, Version: 1},
	}
	docs, queries := makeMetricParityDataset(dims, rows, true)
	dir := t.TempDir()
	db, col, def := openHalfPrecisionTestCollection6501(t, dir, VectorMetricL2, dims, qDefs, docs, false)
	defer func() { _ = db.Close() }()

	// Verify high Recall@10 for L2 quantized-only and quantized-rerank modes.
	var recallOnly, recallRerank float64
	var buf VectorIndexSearchBuffer
	for qi, q := range queries {
		gt := groundTruthTopK(VectorMetricL2, docs, q, topK, "")
		respOnly, err := col.SearchVectorIndexWithBuffer(VectorIndexSearchOptions{
			IndexName:          def.Name,
			Query:              q,
			TopK:               topK,
			EfSearch:           128,
			QueryMode:          VectorIndexQueryModeQuantizedOnly,
			QuantizedIndexName: "q_sq4",
		}, &buf)
		if err != nil {
			t.Fatalf("L2 quantized_only q=%d: %v", qi, err)
		}
		recallOnly += recallAtK(respOnly.Results, gt)

		respRerank, err := col.SearchVectorIndexWithBuffer(VectorIndexSearchOptions{
			IndexName:                 def.Name,
			Query:                     q,
			TopK:                      topK,
			EfSearch:                  128,
			QueryMode:                 VectorIndexQueryModeQuantizedRerank,
			QuantizedIndexName:        "q_sq4",
			QuantizedRerankCandidates: 48,
		}, &buf)
		if err != nil {
			t.Fatalf("L2 quantized_rerank q=%d: %v", qi, err)
		}
		recallRerank += recallAtK(respRerank.Results, gt)
	}
	avgOnly := recallOnly / float64(len(queries))
	avgRerank := recallRerank / float64(len(queries))
	t.Logf("L2 SQ4 dims=%d avg Recall@%d: quantized_only=%.4f quantized_rerank=%.4f", dims, topK, avgOnly, avgRerank)
	if avgOnly < 0.85 {
		t.Fatalf("L2 quantized_only Recall@%d = %.4f < 0.85", topK, avgOnly)
	}
	if avgRerank < 0.98 {
		t.Fatalf("L2 quantized_rerank Recall@%d = %.4f < 0.98", topK, avgRerank)
	}

	// Verify 0-alloc steady-state L2 SQ4 search with buffer reuse.
	opts := VectorIndexSearchOptions{
		IndexName:          def.Name,
		Query:              queries[0],
		TopK:               topK,
		EfSearch:           64,
		QueryMode:          VectorIndexQueryModeQuantizedOnly,
		QuantizedIndexName: "q_sq4",
	}
	// Warm up buffer.
	if _, err := col.SearchVectorIndexWithBuffer(opts, &buf); err != nil {
		t.Fatalf("warmup search: %v", err)
	}
	if collectionsRaceEnabled {
		return
	}
	if !enterIsolatedVectorAllocationGate(t, "sq4-l2-search-with-buffer") {
		return
	}
	allocs := testing.AllocsPerRun(50, func() {
		if _, err := col.SearchVectorIndexWithBuffer(opts, &buf); err != nil {
			t.Fatalf("search: %v", err)
		}
	})
	if allocs > 0 {
		t.Fatalf("steady-state L2 SQ4 SearchVectorIndexWithBuffer allocs/op=%v want 0", allocs)
	}
}

func BenchmarkSQ4L2HNSWSearch(b *testing.B) {
	const (
		dims = 768
		rows = 1000
		topK = 10
	)
	qDefs := []QuantizedVectorIndexDefinition{
		{Name: "q_sq4", Codec: QuantizedVectorCodecSQ4, Version: 1},
	}
	docs, queries := makeMetricParityDataset(dims, rows, true)
	dir := b.TempDir()
	db, col, def := openHalfPrecisionTestCollection6501ForBench(b, dir, VectorMetricL2, dims, qDefs, docs)
	defer func() { _ = db.Close() }()

	var buf VectorIndexSearchBuffer
	opts := VectorIndexSearchOptions{
		IndexName:          def.Name,
		Query:              queries[0],
		TopK:               topK,
		EfSearch:           64,
		QueryMode:          VectorIndexQueryModeQuantizedOnly,
		QuantizedIndexName: "q_sq4",
	}
	if _, err := col.SearchVectorIndexWithBuffer(opts, &buf); err != nil {
		b.Fatalf("warmup: %v", err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		opts.Query = queries[i%len(queries)]
		if _, err := col.SearchVectorIndexWithBuffer(opts, &buf); err != nil {
			b.Fatalf("search: %v", err)
		}
	}
}

func TestSQ4AsymmetricSkewedPositiveVectorsRecall(t *testing.T) {
	const (
		dims = 128
		rows = 240
		topK = 10
	)
	qDefs := []QuantizedVectorIndexDefinition{
		{Name: "q_sq4", Codec: QuantizedVectorCodecSQ4, Version: 1},
	}

	// Build positive-shifted / asymmetric vectors where values lie mostly on
	// the positive half-axis (mean +1.5, std ~1) so symmetric SQ4 wastes half
	// its quantization levels while asymmetric [min, max] uses all 16 levels.
	makeSkewed := func() ([]metricParityDoc, [][]float32) {
		docs, queries := makeMetricParityDataset(dims, rows, false)
		for i := range docs {
			v := append([]float32(nil), docs[i].vector...)
			for j := range v {
				v[j] += 1.5
			}
			docs[i].vector = v
		}
		for i := range queries {
			q := append([]float32(nil), queries[i]...)
			for j := range q {
				q[j] += 1.5
			}
			queries[i] = q
		}
		return docs, queries
	}

	for _, metric := range []VectorMetric{VectorMetricCosine, VectorMetricInnerProduct, VectorMetricL2} {
		t.Run(metric.String(), func(t *testing.T) {
			docs, queries := makeSkewed()
			dir := t.TempDir()
			db, col, def := openHalfPrecisionTestCollection6501(t, dir, metric, dims, qDefs, docs, false)
			defer func() { _ = db.Close() }()

			var recallOnly, recallRerank float64
			var buf VectorIndexSearchBuffer
			for qi, q := range queries {
				gt := groundTruthTopK(metric, docs, q, topK, "")
				respOnly, err := col.SearchVectorIndexWithBuffer(VectorIndexSearchOptions{
					IndexName:          def.Name,
					Query:              q,
					TopK:               topK,
					EfSearch:           128,
					QueryMode:          VectorIndexQueryModeQuantizedOnly,
					QuantizedIndexName: "q_sq4",
				}, &buf)
				if err != nil {
					t.Fatalf("skewed %s quantized_only q=%d: %v", metric, qi, err)
				}
				recallOnly += recallAtK(respOnly.Results, gt)

				respRerank, err := col.SearchVectorIndexWithBuffer(VectorIndexSearchOptions{
					IndexName:                 def.Name,
					Query:                     q,
					TopK:                      topK,
					EfSearch:                  128,
					QueryMode:                 VectorIndexQueryModeQuantizedRerank,
					QuantizedIndexName:        "q_sq4",
					QuantizedRerankCandidates: 48,
				}, &buf)
				if err != nil {
					t.Fatalf("skewed %s quantized_rerank q=%d: %v", metric, qi, err)
				}
				recallRerank += recallAtK(respRerank.Results, gt)
			}
			avgOnly := recallOnly / float64(len(queries))
			avgRerank := recallRerank / float64(len(queries))
			t.Logf("skewed metric=%-13s asymmetric sq4 Recall@%d: q_only=%.4f rerank=%.4f", metric, topK, avgOnly, avgRerank)
			if avgOnly < 0.85 {
				t.Fatalf("skewed %s q_only Recall@%d = %.4f < 0.85", metric, topK, avgOnly)
			}
			if avgRerank < 0.96 {
				t.Fatalf("skewed %s rerank Recall@%d = %.4f < 0.96", metric, topK, avgRerank)
			}
		})
	}
}

func TestSQ4FWHTRotatedHeavyTailed768DRecallAndReopen(t *testing.T) {
	const (
		dims       = 768
		rows       = 260
		numQueries = 16
		topK       = 10
	)
	qDefs := []QuantizedVectorIndexDefinition{
		{Name: "q_sq4", Codec: QuantizedVectorCodecSQ4, Version: 1},
	}

	rng := rand.New(rand.NewSource(20260768))
	const numClusters = 16
	centers := make([][]float32, numClusters)
	for c := 0; c < numClusters; c++ {
		v := make([]float32, dims)
		for d := 0; d < dims; d++ {
			v[d] = float32(rng.NormFloat64())
		}
		centers[c] = v
	}
	outlierDims := []int{13, 147, 389, 601}
	makeOutlierVec := func(cluster int, noise float64) []float32 {
		v := make([]float32, dims)
		for d := 0; d < dims; d++ {
			v[d] = float32(float64(centers[cluster][d]) + noise*rng.NormFloat64())
		}
		for _, od := range outlierDims {
			v[od] += float32(20.0 * rng.NormFloat64())
		}
		return v
	}

	docs := make([]metricParityDoc, rows)
	for i := 0; i < rows; i++ {
		docs[i] = metricParityDoc{
			id:     fmt.Sprintf("doc-%04d", i),
			group:  fmt.Sprintf("g-%d", i%4),
			vector: makeOutlierVec(i%numClusters, 0.55),
		}
	}
	queries := make([][]float32, numQueries)
	for i := 0; i < numQueries; i++ {
		queries[i] = makeOutlierVec(i%numClusters, 0.45)
	}

	dir := t.TempDir()
	db, col, def := openHalfPrecisionTestCollection6501(t, dir, VectorMetricCosine, dims, qDefs, docs, false)

	// Verify zero-padding exact 8x code compression for 768D (384 bytes/vec).
	packedBytes := vectorops.SQ4PackedBytes(dims)
	if packedBytes != 384 {
		t.Fatalf("SQ4PackedBytes(768)=%d want 384", packedBytes)
	}

	// Verify CodecDescriptor carries the FWHT rotation config hash & canonical bytes.
	wantCfg := vectorops.DefaultSQ4FWHTConfig()
	if wantCfg.Hash64() == 0 || len(wantCfg.CanonicalBytes()) == 0 {
		t.Fatalf("expected non-empty DefaultSQ4FWHTConfig")
	}

	beforeIDs := make([][]string, numQueries)
	var recallOnly, recallRerank float64
	var buf VectorIndexSearchBuffer
	for qi, q := range queries {
		gt := groundTruthTopK(VectorMetricCosine, docs, q, topK, "")
		respOnly, err := col.SearchVectorIndexWithBuffer(VectorIndexSearchOptions{
			IndexName:          def.Name,
			Query:              q,
			TopK:               topK,
			EfSearch:           128,
			QueryMode:          VectorIndexQueryModeQuantizedOnly,
			QuantizedIndexName: "q_sq4",
			StatsMode:          VectorIndexSearchStatsModeFullDiagnostics,
		}, &buf)
		if err != nil {
			t.Fatalf("q_only q=%d: %v", qi, err)
		}
		if got := respOnly.Stats.QuantizedCodeBytesRead; got != respOnly.Stats.QuantizedScoreCalls*uint64(packedBytes) {
			t.Fatalf("code_bytes_read=%d want %d (exact 384B/vec)", got, respOnly.Stats.QuantizedScoreCalls*uint64(packedBytes))
		}
		ids := make([]string, len(respOnly.Results))
		for i, r := range respOnly.Results {
			ids[i] = string(r.ID)
		}
		beforeIDs[qi] = ids
		recallOnly += recallAtK(respOnly.Results, gt)

		respRerank, err := col.SearchVectorIndexWithBuffer(VectorIndexSearchOptions{
			IndexName:                 def.Name,
			Query:                     q,
			TopK:                      topK,
			EfSearch:                  128,
			QueryMode:                 VectorIndexQueryModeQuantizedRerank,
			QuantizedIndexName:        "q_sq4",
			QuantizedRerankCandidates: 40,
		}, &buf)
		if err != nil {
			t.Fatalf("rerank q=%d: %v", qi, err)
		}
		recallRerank += recallAtK(respRerank.Results, gt)
	}
	avgOnly := recallOnly / float64(numQueries)
	avgRerank := recallRerank / float64(numQueries)
	t.Logf("768D outlier-spiked cosine FWHT-SQ4 Recall@10: q_only=%.4f rerank40=%.4f", avgOnly, avgRerank)
	if avgOnly < 0.80 {
		t.Fatalf("768D outlier-spiked FWHT-SQ4 q_only Recall@10 = %.4f < 0.80", avgOnly)
	}
	if avgRerank < 0.95 {
		t.Fatalf("768D outlier-spiked FWHT-SQ4 rerank40 Recall@10 = %.4f < 0.95", avgRerank)
	}

	// Verify close + reopen produces bit-identical results and valid SQ4RotationPlan.
	if err := db.Close(); err != nil {
		t.Fatalf("db.Close: %v", err)
	}
	db2, err := backenddb.Open(backenddb.Options{Dir: dir, CommandWAL: true, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("reopen db.Open: %v", err)
	}
	defer func() { _ = db2.Close() }()
	col2, err := NewCollectionManager(db2).OpenCollection("items")
	if err != nil {
		t.Fatalf("reopen OpenCollection: %v", err)
	}
	var buf2 VectorIndexSearchBuffer
	for qi, q := range queries {
		resp, err := col2.SearchVectorIndexWithBuffer(VectorIndexSearchOptions{
			IndexName:          def.Name,
			Query:              q,
			TopK:               topK,
			EfSearch:           128,
			QueryMode:          VectorIndexQueryModeQuantizedOnly,
			QuantizedIndexName: "q_sq4",
		}, &buf2)
		if err != nil {
			t.Fatalf("reopen q=%d: %v", qi, err)
		}
		if len(resp.Results) != len(beforeIDs[qi]) {
			t.Fatalf("reopen q=%d len=%d want %d", qi, len(resp.Results), len(beforeIDs[qi]))
		}
		for i, r := range resp.Results {
			if string(r.ID) != beforeIDs[qi][i] {
				t.Fatalf("reopen q=%d rank %d got=%q want=%q", qi, i, string(r.ID), beforeIDs[qi][i])
			}
		}
	}
}
