package collections

import (
	"context"
	"encoding/json"
	"math"
	"strings"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
)

func TestFP8E4M3DefinitionNormalization6528(t *testing.T) {
	t.Parallel()

	def := VectorIndexDefinition{
		Name:       "embedding",
		Field:      "embedding",
		Dimensions: 16,
		Metric:     VectorMetricCosine,
		Strategy:   VectorIndexStrategyColumnGraph,
		QuantizedIndexes: []QuantizedVectorIndexDefinition{
			{Name: "q_fp8", Codec: QuantizedVectorCodecFP8E4M3},
			{Name: "q_fp8_alias", Codec: "fp8"},
		},
	}
	got, err := normalizeQuantizedVectorIndexDefinitions(def)
	if err != nil {
		t.Fatalf("normalizeQuantizedVectorIndexDefinitions: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("len=%d want 2", len(got))
	}
	if got[0].Codec != QuantizedVectorCodecFP8E4M3 || got[0].Version != 1 {
		t.Fatalf("q[0]=%+v want fp8_e4m3 v1", got[0])
	}
	if got[1].Codec != QuantizedVectorCodecFP8E4M3 || got[1].Version != 1 {
		t.Fatalf("q[1]=%+v want fp8 normalized to fp8_e4m3 v1", got[1])
	}

	for _, bad := range []struct {
		name string
		q    QuantizedVectorIndexDefinition
		want string
	}{
		{name: "fp8_bad_version", q: QuantizedVectorIndexDefinition{Name: "q", Codec: QuantizedVectorCodecFP8E4M3, Version: 2}, want: "fp8_e4m3 version=2"},
		{name: "fp8_with_scalar_u8_cal", q: QuantizedVectorIndexDefinition{Name: "q", Codec: QuantizedVectorCodecFP8E4M3, ScalarU8Calibration: &ScalarU8CalibrationConfig{Mode: ScalarU8CalibrationModeLegacy}}, want: "scalar_u8_calibration"},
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

func TestFP8E4M3ScorePlaneAllMetricsRecallAndReopen6528(t *testing.T) {
	const (
		dims = 64
		rows = 180
		topK = 10
	)
	qDefs := []QuantizedVectorIndexDefinition{
		{Name: "q_fp8", Codec: QuantizedVectorCodecFP8E4M3, Version: 1},
	}

	for _, metric := range []VectorMetric{VectorMetricCosine, VectorMetricInnerProduct, VectorMetricL2} {
		t.Run(metric.String(), func(t *testing.T) {
			includeZero := metric != VectorMetricCosine
			docs, queries := makeMetricParityDataset(dims, rows, includeZero)
			dir := t.TempDir()
			db, col, def := openHalfPrecisionTestCollection6501(t, dir, metric, dims, qDefs, docs, false)

			// Verify stored quantized code payload is 1 byte/dim (4x smaller than FP32).
			wantLogical := int64(rows) * int64(dims)
			snap := columnVectorIndexStateAssetSnapshot{
				Role:             columnVectorIndexStateAssetRoleQuantizedCodes,
				RowCount:         rows,
				LogicalType:      columnVectorIndexStateLogicalTypeByteVector,
				PhysicalEncoding: columnVectorIndexStateEncodingRawFixedBytes,
			}
			if got := columnGraphServingAssetLogicalPayloadBytes(snap, dims); got != wantLogical {
				t.Fatalf("fp8_e4m3 logical code payload bytes=%d want %d (4x smaller than FP32 %d)", got, wantLogical, int64(rows)*int64(dims)*4)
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
						QuantizedIndexName: "q_fp8",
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
					// Strictly 1 byte/dim read per quantized score call (4x smaller than FP32).
					wantCodeBytes := resp.Stats.QuantizedScoreCalls * uint64(dims)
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
				minRecall := 0.95
				if mode == VectorIndexQueryModeQuantizedRerank {
					minRecall = 0.99
				}
				t.Logf("metric=%-13s codec=fp8_e4m3 mode=%-16s avg Recall@%d = %.4f", metric, mode, topK, avgRecall)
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
						QuantizedIndexName: "q_fp8",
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

func TestFP8E4M3FilteredANNAllRoutes6528(t *testing.T) {
	const (
		dims = 32
		rows = 160
		topK = 8
	)
	qDefs := []QuantizedVectorIndexDefinition{
		{Name: "q_fp8", Codec: QuantizedVectorCodecFP8E4M3, Version: 1},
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
						QuantizedIndexName: "q_fp8",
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
					if rec < 0.875 {
						t.Fatalf("metric=%s filter=%s mode=%s recall=%.3f < 0.875", metric, fs.name, mode, rec)
					}
				}
			}
		})
	}
}

func TestFP8E4M3HybridBM25FRRF6528(t *testing.T) {
	const (
		dims = 32
		rows = 120
	)
	qDefs := []QuantizedVectorIndexDefinition{
		{Name: "q_fp8", Codec: QuantizedVectorCodecFP8E4M3, Version: 1},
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
			QuantizedIndexName:        "q_fp8",
			QuantizedRerankCandidates: 30,
		},
	})
	if err != nil {
		t.Fatalf("SearchHybrid(fp8_e4m3): %v", err)
	}
	if len(resp.Results) == 0 {
		t.Fatalf("SearchHybrid(fp8_e4m3) returned 0 results")
	}
	if resp.Stats.VectorQuantizedScoreCalls == 0 {
		t.Fatalf("SearchHybrid(fp8_e4m3) expected VectorQuantizedScoreCalls > 0, got %+v", resp.Stats)
	}
}

func TestFP8E4M3OnlineDeltaAndCompaction6528(t *testing.T) {
	const (
		dims = 32
		rows = 100
		topK = 8
	)
	qDefs := []QuantizedVectorIndexDefinition{
		{Name: "q_fp8", Codec: QuantizedVectorCodecFP8E4M3, Version: 1},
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
						QuantizedIndexName: "q_fp8",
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
