package collections

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/brq"
	"github.com/snissn/gomap/TreeDB/internal/rabitq"
	"github.com/snissn/gomap/TreeDB/internal/vectorops"
)

func TestHalfPrecisionDefinitionNormalization6501(t *testing.T) {
	t.Parallel()

	def := VectorIndexDefinition{
		Name:       "embedding",
		Field:      "embedding",
		Dimensions: 16,
		Metric:     VectorMetricCosine,
		Strategy:   VectorIndexStrategyColumnGraph,
		QuantizedIndexes: []QuantizedVectorIndexDefinition{
			{Name: "q_fp16", Codec: QuantizedVectorCodecFloat16},
			{Name: "q_fp16_alias", Codec: "fp16"},
			{Name: "q_bf16", Codec: QuantizedVectorCodecBFloat16},
			{Name: "q_bf16_alias", Codec: "bf16"},
		},
	}
	got, err := normalizeQuantizedVectorIndexDefinitions(def)
	if err != nil {
		t.Fatalf("normalizeQuantizedVectorIndexDefinitions: %v", err)
	}
	if len(got) != 4 {
		t.Fatalf("len=%d want 4", len(got))
	}
	if got[0].Codec != QuantizedVectorCodecFloat16 || got[0].Version != 1 {
		t.Fatalf("q[0]=%+v want float16 v1", got[0])
	}
	if got[1].Codec != QuantizedVectorCodecFloat16 || got[1].Version != 1 {
		t.Fatalf("q[1]=%+v want fp16 normalized to float16 v1", got[1])
	}
	if got[2].Codec != QuantizedVectorCodecBFloat16 || got[2].Version != 1 {
		t.Fatalf("q[2]=%+v want bfloat16 v1", got[2])
	}
	if got[3].Codec != QuantizedVectorCodecBFloat16 || got[3].Version != 1 {
		t.Fatalf("q[3]=%+v want bf16 normalized to bfloat16 v1", got[3])
	}

	for _, bad := range []struct {
		name string
		q    QuantizedVectorIndexDefinition
		want string
	}{
		{name: "float16_bad_version", q: QuantizedVectorIndexDefinition{Name: "q", Codec: QuantizedVectorCodecFloat16, Version: 2}, want: "float16 version=2"},
		{name: "bfloat16_bad_version", q: QuantizedVectorIndexDefinition{Name: "q", Codec: QuantizedVectorCodecBFloat16, Version: 2}, want: "bfloat16 version=2"},
		{name: "float16_with_scalar_u8_cal", q: QuantizedVectorIndexDefinition{Name: "q", Codec: QuantizedVectorCodecFloat16, ScalarU8Calibration: &ScalarU8CalibrationConfig{Mode: ScalarU8CalibrationModeLegacy}}, want: "scalar_u8_calibration"},
		{name: "bfloat16_with_scalar_u8_cal", q: QuantizedVectorIndexDefinition{Name: "q", Codec: QuantizedVectorCodecBFloat16, ScalarU8Calibration: &ScalarU8CalibrationConfig{Mode: ScalarU8CalibrationModeLegacy}}, want: "scalar_u8_calibration"},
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

func openHalfPrecisionTestCollection6501(
	t *testing.T,
	dir string,
	metric VectorMetric,
	dims int,
	qDefs []QuantizedVectorIndexDefinition,
	docs []metricParityDoc,
	withTextIndex bool,
) (*backenddb.DB, *Collection, VectorIndexDefinition) {
	t.Helper()
	db, err := backenddb.Open(backenddb.Options{Dir: dir, CommandWAL: true, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	mgr := NewCollectionManager(db)
	def := VectorIndexDefinition{
		Name:             "embedding",
		Field:            "embedding",
		Dimensions:       dims,
		Metric:           metric,
		Strategy:         VectorIndexStrategyColumnGraph,
		M:                16,
		EfConstruction:   128,
		EfSearch:         96,
		QuantizedIndexes: qDefs,
	}
	var textIndexes []TextIndexDefinition
	if withTextIndex {
		textIndexes = []TextIndexDefinition{
			{
				Name:   "lexical",
				Fields: []TextIndexField{{Field: "body", Weight: 1}},
			},
		}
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
		TextIndexes:   textIndexes,
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		_ = db.Close()
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("items")
	if err != nil {
		_ = db.Close()
		t.Fatalf("OpenCollection: %v", err)
	}
	ids := make([][]byte, len(docs))
	payloads := make([][]byte, len(docs))
	for i, doc := range docs {
		body := fmt.Sprintf("topic %s item %d alpha beta", doc.group, i)
		if i%3 == 0 {
			body += " quantum storage engine"
		}
		raw, err := json.Marshal(map[string]any{
			"group":     doc.group,
			"body":      body,
			"embedding": doc.vector,
		})
		if err != nil {
			_ = db.Close()
			t.Fatalf("marshal doc %d: %v", i, err)
		}
		ids[i] = []byte(doc.id)
		payloads[i] = raw
	}
	if _, err := col.InsertBatch(ids, payloads); err != nil {
		_ = db.Close()
		t.Fatalf("InsertBatch: %v", err)
	}
	if _, err := col.RebuildVectorIndex(def.Name); err != nil {
		_ = db.Close()
		t.Fatalf("RebuildVectorIndex: %v", err)
	}
	return db, col, def
}

func TestHalfPrecisionScorePlanesAllMetricsAndRecall6501(t *testing.T) {
	const (
		dims = 64
		rows = 180
		topK = 10
	)
	qDefs := []QuantizedVectorIndexDefinition{
		{Name: "q_fp16", Codec: QuantizedVectorCodecFloat16, Version: 1},
		{Name: "q_bf16", Codec: QuantizedVectorCodecBFloat16, Version: 1},
	}

	for _, metric := range []VectorMetric{VectorMetricCosine, VectorMetricInnerProduct, VectorMetricL2} {
		t.Run(string(metric), func(t *testing.T) {
			includeZero := metric != VectorMetricCosine
			docs, queries := makeMetricParityDataset(dims, rows, includeZero)
			dir := t.TempDir()
			db, col, def := openHalfPrecisionTestCollection6501(t, dir, metric, dims, qDefs, docs, false)

			// Verify stored quantized payload is 2 bytes/dim (2x smaller than FP32).
			for _, qDef := range qDefs {
				wantLogical := int64(rows) * int64(dims) * 2
				snap := columnVectorIndexStateAssetSnapshot{
					Role:             columnVectorIndexStateAssetRoleQuantizedCodes,
					RowCount:         rows,
					LogicalType:      columnVectorIndexStateLogicalTypeFloat16Vector,
					PhysicalEncoding: columnVectorIndexStateEncodingRawFloat16Vector,
				}
				if qDef.Codec == QuantizedVectorCodecBFloat16 {
					snap.LogicalType = columnVectorIndexStateLogicalTypeBFloat16Vector
					snap.PhysicalEncoding = columnVectorIndexStateEncodingRawBFloat16Vector
				}
				if got := columnGraphServingAssetLogicalPayloadBytes(snap, dims); got != wantLogical {
					t.Fatalf("codec=%s logical payload bytes=%d want %d (2x smaller than FP32 %d)", qDef.Codec, got, wantLogical, int64(rows)*int64(dims)*4)
				}
			}

			// Collect pre-reopen results and verify Recall@10 across all queries.
			type key struct {
				codec string
				mode  VectorIndexQueryMode
				qi    int
			}
			beforeReopen := make(map[key][]string)

			for _, qDef := range qDefs {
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
							QuantizedIndexName: qDef.Name,
							StatsMode:          VectorIndexSearchStatsModeFullDiagnostics,
						}
						if mode == VectorIndexQueryModeQuantizedRerank {
							opts.QuantizedRerankCandidates = 40
						}
						var buf VectorIndexSearchBuffer
						resp, err := col.SearchVectorIndexWithBuffer(opts, &buf)
						if err != nil {
							t.Fatalf("metric=%s codec=%s mode=%s q=%d: %v", metric, qDef.Codec, mode, qi, err)
						}
						if len(resp.Results) != topK {
							t.Fatalf("metric=%s codec=%s mode=%s q=%d len=%d want %d", metric, qDef.Codec, mode, qi, len(resp.Results), topK)
						}
						if resp.Stats.QuantizedScoreCalls == 0 || resp.Stats.QuantizedCodeBytesRead == 0 {
							t.Fatalf("metric=%s codec=%s mode=%s q=%d expected quantized score stats > 0, got %+v", metric, qDef.Codec, mode, qi, resp.Stats)
						}
						// Verify strictly 2 bytes/dim read per quantized score call.
						wantCodeBytes := resp.Stats.QuantizedScoreCalls * uint64(dims) * 2
						if resp.Stats.QuantizedCodeBytesRead != wantCodeBytes {
							t.Fatalf("metric=%s codec=%s mode=%s code_bytes_read=%d want %d", metric, qDef.Codec, mode, resp.Stats.QuantizedCodeBytesRead, wantCodeBytes)
						}
						ids := make([]string, len(resp.Results))
						for i, r := range resp.Results {
							ids[i] = string(r.ID)
							if math.IsNaN(r.Score) || math.IsInf(r.Score, 0) {
								t.Fatalf("metric=%s codec=%s mode=%s non-finite score %v", metric, qDef.Codec, mode, r.Score)
							}
							if i > 0 && r.Score > resp.Results[i-1].Score+1e-9 {
								t.Fatalf("metric=%s codec=%s mode=%s unsorted scores %v > %v", metric, qDef.Codec, mode, r.Score, resp.Results[i-1].Score)
							}
						}
						beforeReopen[key{qDef.Codec, mode, qi}] = ids
						recallSum += recallAtK(resp.Results, gt)
					}
					avgRecall := recallSum / float64(len(queries))
					minRecall := 0.98
					if mode == VectorIndexQueryModeQuantizedRerank {
						minRecall = 0.99
					}
					t.Logf("metric=%-13s codec=%-8s mode=%-16s avg Recall@%d = %.4f", metric, qDef.Codec, mode, topK, avgRecall)
					if avgRecall < minRecall {
						t.Fatalf("metric=%s codec=%s mode=%s avg Recall@%d = %.4f < %.2f", metric, qDef.Codec, mode, topK, avgRecall, minRecall)
					}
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

			for _, qDef := range qDefs {
				for _, mode := range []VectorIndexQueryMode{VectorIndexQueryModeQuantizedOnly, VectorIndexQueryModeQuantizedRerank} {
					for qi, q := range queries {
						opts := VectorIndexSearchOptions{
							IndexName:          def.Name,
							Query:              q,
							TopK:               topK,
							EfSearch:           128,
							QueryMode:          mode,
							QuantizedIndexName: qDef.Name,
							StatsMode:          VectorIndexSearchStatsModeFullDiagnostics,
						}
						if mode == VectorIndexQueryModeQuantizedRerank {
							opts.QuantizedRerankCandidates = 40
						}
						var buf VectorIndexSearchBuffer
						resp, err := col2.SearchVectorIndexWithBuffer(opts, &buf)
						if err != nil {
							t.Fatalf("reopen metric=%s codec=%s mode=%s q=%d: %v", metric, qDef.Codec, mode, qi, err)
						}
						want := beforeReopen[key{qDef.Codec, mode, qi}]
						if len(resp.Results) != len(want) {
							t.Fatalf("reopen metric=%s codec=%s mode=%s q=%d len=%d want %d", metric, qDef.Codec, mode, qi, len(resp.Results), len(want))
						}
						for i, r := range resp.Results {
							if string(r.ID) != want[i] {
								t.Fatalf("reopen metric=%s codec=%s mode=%s q=%d rank %d got=%q want=%q", metric, qDef.Codec, mode, qi, i, string(r.ID), want[i])
							}
						}
					}
				}
			}
		})
	}
}

func TestHalfPrecisionFilteredANNAllRoutesAndAllCodecs6501(t *testing.T) {
	const (
		dims = 32
		rows = 160
		topK = 8
	)
	qDefs := []QuantizedVectorIndexDefinition{
		{Name: "q_u8", Codec: QuantizedVectorCodecScalarU8, Version: 1},
		{Name: "q_fp16", Codec: QuantizedVectorCodecFloat16, Version: 1},
		{Name: "q_bf16", Codec: QuantizedVectorCodecBFloat16, Version: 1},
		{Name: "q_rabitq", Codec: rabitq.CodecName, Version: rabitq.CodecVersion},
		{Name: "q_brq", Codec: brq.CodecName, Version: brq.CodecVersion},
	}

	for _, metric := range []VectorMetric{VectorMetricCosine, VectorMetricInnerProduct, VectorMetricL2} {
		t.Run(string(metric), func(t *testing.T) {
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

				for _, qDef := range qDefs {
					for _, mode := range []VectorIndexQueryMode{VectorIndexQueryModeQuantizedOnly, VectorIndexQueryModeQuantizedRerank} {
						opts := VectorIndexSearchOptions{
							IndexName:          def.Name,
							Query:              queries[0],
							TopK:               topK,
							EfSearch:           64,
							QueryMode:          mode,
							QuantizedIndexName: qDef.Name,
							StatsMode:          VectorIndexSearchStatsModeFullDiagnostics,
						}
						if mode == VectorIndexQueryModeQuantizedRerank {
							opts.QuantizedRerankCandidates = 24
						}
						resp, err := col.SearchVectorIndexFiltered(context.Background(), opts, NewSortedDocIDSet(allowed))
						if err != nil {
							t.Fatalf("metric=%s filter=%s codec=%s mode=%s: %v", metric, fs.name, qDef.Codec, mode, err)
						}
						if len(resp.Results) != topK {
							t.Fatalf("metric=%s filter=%s codec=%s mode=%s len=%d want %d", metric, fs.name, qDef.Codec, mode, len(resp.Results), topK)
						}
						for _, r := range resp.Results {
							id := string(r.ID)
							if _, ok := allowedSet[id]; !ok {
								t.Fatalf("metric=%s filter=%s codec=%s mode=%s returned disallowed id %q", metric, fs.name, qDef.Codec, mode, id)
							}
						}
						if qDef.Codec == QuantizedVectorCodecFloat16 || qDef.Codec == QuantizedVectorCodecBFloat16 {
							rec := recallAtK(resp.Results, gt)
							if rec < 0.875 {
								t.Fatalf("metric=%s filter=%s codec=%s mode=%s recall=%.3f < 0.875", metric, fs.name, qDef.Codec, mode, rec)
							}
						}
					}
				}
			}
		})
	}
}

func TestHalfPrecisionHybridBM25FRRF6501(t *testing.T) {
	const (
		dims = 32
		rows = 120
	)
	qDefs := []QuantizedVectorIndexDefinition{
		{Name: "q_fp16", Codec: QuantizedVectorCodecFloat16, Version: 1},
		{Name: "q_bf16", Codec: QuantizedVectorCodecBFloat16, Version: 1},
	}
	docs, queries := makeMetricParityDataset(dims, rows, false)
	dir := t.TempDir()
	db, col, def := openHalfPrecisionTestCollection6501(t, dir, VectorMetricCosine, dims, qDefs, docs, true)
	defer func() { _ = db.Close() }()

	for _, qDef := range qDefs {
		t.Run(qDef.Codec, func(t *testing.T) {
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
					QuantizedIndexName:        qDef.Name,
					QuantizedRerankCandidates: 30,
				},
			})
			if err != nil {
				t.Fatalf("SearchHybrid(%s): %v", qDef.Codec, err)
			}
			if len(resp.Results) == 0 {
				t.Fatalf("SearchHybrid(%s) returned 0 results", qDef.Codec)
			}
			if resp.Stats.VectorQuantizedScoreCalls == 0 {
				t.Fatalf("SearchHybrid(%s) expected VectorQuantizedScoreCalls > 0, got %+v", qDef.Codec, resp.Stats)
			}
		})
	}
}

func TestHalfPrecisionOnlineDeltaAndCompaction6501(t *testing.T) {
	const (
		dims = 32
		rows = 100
		topK = 8
	)
	qDefs := []QuantizedVectorIndexDefinition{
		{Name: "q_fp16", Codec: QuantizedVectorCodecFloat16, Version: 1},
		{Name: "q_bf16", Codec: QuantizedVectorCodecBFloat16, Version: 1},
	}

	for _, metric := range []VectorMetric{VectorMetricCosine, VectorMetricInnerProduct, VectorMetricL2} {
		t.Run(string(metric), func(t *testing.T) {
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
				for _, qDef := range qDefs {
					for _, mode := range []VectorIndexQueryMode{VectorIndexQueryModeQuantizedOnly, VectorIndexQueryModeQuantizedRerank} {
						opts := VectorIndexSearchOptions{
							IndexName:          def.Name,
							Query:              queries[0],
							TopK:               topK,
							EfSearch:           64,
							QueryMode:          mode,
							QuantizedIndexName: qDef.Name,
							StatsMode:          VectorIndexSearchStatsModeFullDiagnostics,
						}
						if mode == VectorIndexQueryModeQuantizedRerank {
							opts.QuantizedRerankCandidates = 32
						}
						var buf VectorIndexSearchBuffer
						resp, err := col.SearchVectorIndexWithBuffer(opts, &buf)
						if err != nil {
							t.Fatalf("%s metric=%s codec=%s mode=%s: %v", stage, metric, qDef.Codec, mode, err)
						}
						if len(resp.Results) == 0 || string(resp.Results[0].ID) != deltaID {
							t.Fatalf("%s metric=%s codec=%s mode=%s top1=%v want %q", stage, metric, qDef.Codec, mode, resp.Results, deltaID)
						}
						for _, r := range resp.Results {
							if string(r.ID) == deletedID {
								t.Fatalf("%s metric=%s codec=%s mode=%s returned deleted id %q", stage, metric, qDef.Codec, mode, deletedID)
							}
						}

						allow := [][]byte{[]byte(deltaID)}
						for i := 2; i < 12; i++ {
							allow = append(allow, []byte(docs[i].id))
						}
						fResp, err := col.SearchVectorIndexFiltered(context.Background(), opts, NewSortedDocIDSet(allow))
						if err != nil {
							t.Fatalf("%s filtered metric=%s codec=%s mode=%s: %v", stage, metric, qDef.Codec, mode, err)
						}
						if len(fResp.Results) == 0 || string(fResp.Results[0].ID) != deltaID {
							t.Fatalf("%s filtered metric=%s codec=%s mode=%s top1=%v want %q", stage, metric, qDef.Codec, mode, fResp.Results, deltaID)
						}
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

func TestHalfPrecisionInnerProductCancellingQueryExactFP64(t *testing.T) {
	query := []float32{1e10, 1, -1e10, 0, 1, 0, 0, 0}
	ones := []float32{1, 1, 1, 1, 1, 1, 1, 1}
	for _, isBF16 := range []bool{false, true} {
		name := "float16"
		row := make([]uint16, len(ones))
		if isBF16 {
			name = "bfloat16"
			vectorops.Float32ToBFloat16(row, ones)
		} else {
			vectorops.Float32ToFloat16(row, ones)
		}
		t.Run(name, func(t *testing.T) {
			scorer := columnVectorGraphHalfPrecisionQuantizedScorer{
				metric:     VectorMetricInnerProduct,
				isBFloat16: isBF16,
				query:      query,
			}
			gotSingle, ok := scorer.scoreSingleWords(row)
			if !ok || gotSingle != 2 {
				t.Fatalf("scoreSingleWords=%v ok=%v want 2", gotSingle, ok)
			}
			gotBatch, ok := scorer.scoreBatch4Words(row, row, row, row)
			if !ok || gotBatch != [4]float64{2, 2, 2, 2} {
				t.Fatalf("scoreBatch4Words=%v ok=%v want [2 2 2 2]", gotBatch, ok)
			}
		})
	}
}
