package collections

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/buger/jsonparser"
	backenddb "github.com/snissn/gomap/TreeDB/db"
)

func vectorIngestBenchDocs(tb testing.TB, defaultDocs int) int {
	tb.Helper()
	raw := os.Getenv("TREEDB_VECTOR_INGEST_DOCS")
	if raw == "" {
		return defaultDocs
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n <= 0 {
		tb.Fatalf("invalid TREEDB_VECTOR_INGEST_DOCS=%q", raw)
	}
	return n
}

func makeVectorIngestBenchDocs(tb testing.TB, docs, dims int) ([][]byte, [][]byte) {
	tb.Helper()
	ids := make([][]byte, docs)
	documents := make([][]byte, docs)
	vec := make([]float32, dims)
	for i := 0; i < docs; i++ {
		id := fmt.Sprintf("doc-%07d", i)
		ids[i] = []byte(id)
		var norm2 float64
		for d := 0; d < dims; d++ {
			v := float32(math.Sin(float64(i*17+d*31) * 0.013))
			vec[d] = v
			norm2 += float64(v) * float64(v)
		}
		inv := float32(1.0 / math.Sqrt(norm2))
		for d := 0; d < dims; d++ {
			vec[d] *= inv
		}
		raw, err := json.Marshal(map[string]any{
			"time_us":   int64(i + 1),
			"kind":      "vector",
			"did":       id,
			"embedding": vec,
		})
		if err != nil {
			tb.Fatalf("json.Marshal doc %d: %v", i, err)
		}
		documents[i] = raw
	}
	return ids, documents
}

func vectorIngestBenchIndexDef(dims int) (VectorIndexDefinition, error) {
	return normalizeVectorIndexDefinition(VectorIndexDefinition{
		Name:           "embedding_graph_bench",
		Field:          "embedding",
		Metric:         VectorMetricCosine,
		Dimensions:     dims,
		M:              16,
		EfConstruction: 100,
		EfSearch:       64,
		Strategy:       VectorIndexStrategyColumnGraph,
		QuantizedIndexes: []QuantizedVectorIndexDefinition{
			{
				Name:    "q_float16",
				Codec:   QuantizedVectorCodecFloat16,
				Version: 1,
			},
			{
				Name:    "q_scalar_u8_alpha",
				Codec:   QuantizedVectorCodecScalarU8,
				Version: 1,
				ScalarU8Calibration: &ScalarU8CalibrationConfig{
					Mode:     ScalarU8CalibrationModePerGranuleAlpha,
					Grouping: ScalarU8CalibrationGroupingStorageLayoutGranule,
					AlphaPolicy: ScalarU8AlphaPolicy{
						Name: ScalarU8AlphaPolicyMaxAbs,
					},
				},
			},
			{
				Name:    "q_sq4",
				Codec:   QuantizedVectorCodecSQ4,
				Version: 1,
			},
		},
	})
}

func BenchmarkVectorIngestAndRebuild768D(b *testing.B) {
	docs := vectorIngestBenchDocs(b, 50000)
	const dims = 768
	const batchSize = 128

	ids, documents := makeVectorIngestBenchDocs(b, docs, dims)
	def, err := vectorIngestBenchIndexDef(dims)
	if err != nil {
		b.Fatalf("normalizeVectorIndexDefinition: %v", err)
	}

	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		b.StopTimer()
		dir := b.TempDir()
		if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{
			RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
		}); err != nil {
			b.Fatalf("SaveFormatConfig: %v", err)
		}
		d := openCollectionCommandWALDB(b, dir)
		meta := CollectionMeta{
			Name: "docs",
			Options: CollectionOptions{
				DocumentFormat: DocumentFormatJSON,
				ColumnStore:    columnGraphRebuildColumnStoreConfigV2A(dims),
			},
			VectorIndexes: []VectorIndexDefinition{def},
		}
		mgr := NewCollectionManager(d)
		if _, err := mgr.CreateCollection(&meta); err != nil {
			_ = d.Close()
			b.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("docs")
		if err != nil {
			_ = d.Close()
			b.Fatalf("OpenCollection: %v", err)
		}

		b.StartTimer()
		insertStart := time.Now()
		var aggStats CollectionInsertStats
		for start := 0; start < docs; start += batchSize {
			end := start + batchSize
			if end > docs {
				end = docs
			}
			_, st, err := col.InsertBatchWithStats(ids[start:end], documents[start:end])
			if err != nil {
				_ = d.Close()
				b.Fatalf("InsertBatch[%d:%d]: %v", start, end, err)
			}
			aggStats.ColumnPublishDocumentExtraction += st.ColumnPublishDocumentExtraction
			aggStats.ColumnPublishTypedColumnPreparation += st.ColumnPublishTypedColumnPreparation
			aggStats.ColumnPublishAssetPreparation += st.ColumnPublishAssetPreparation
			aggStats.ColumnPublishAssetAppend += st.ColumnPublishAssetAppend
			aggStats.RetainedPayloadPrepare += st.RetainedPayloadPrepare
		}
		if err := col.Flush(); err != nil {
			_ = d.Close()
			b.Fatalf("Flush: %v", err)
		}
		insertDur := time.Since(insertStart)

		rebuildStart := time.Now()
		status, err := col.RebuildVectorIndex(def.Name)
		if err != nil {
			_ = d.Close()
			b.Fatalf("RebuildVectorIndex: %v", err)
		}
		rebuildDur := time.Since(rebuildStart)
		b.StopTimer()

		if err := d.Close(); err != nil {
			b.Fatalf("Close: %v", err)
		}

		docsPerSec := float64(docs) / insertDur.Seconds()
		b.ReportMetric(insertDur.Seconds(), "insert_sec")
		b.ReportMetric(docsPerSec, "insert_docs/s")
		b.ReportMetric(rebuildDur.Seconds(), "rebuild_sec")
		b.ReportMetric(status.ColumnGraphBuild.AdjacencyBuild.Seconds(), "hnsw_sec")
		b.ReportMetric(status.ColumnGraphBuild.QuantizedPreparation.Seconds(), "quant_sec")
		b.ReportMetric(status.ColumnGraphBuild.SearchPackPreparation.Seconds(), "pack_sec")
		b.Logf("docs=%d dims=%d insert=%s (%.1f docs/s) [docExtract=%s typedPrep=%s assetPrep=%s append=%s retained=%s] rebuild=%s [snap=%s rowExtract=%s hnsw=%s remap=%s invNorm=%s adjState=%s rowRef=%s docID=%s quant=%s pack=%s pub=%s]",
			docs, dims,
			insertDur, docsPerSec,
			aggStats.ColumnPublishDocumentExtraction,
			aggStats.ColumnPublishTypedColumnPreparation,
			aggStats.ColumnPublishAssetPreparation,
			aggStats.ColumnPublishAssetAppend,
			aggStats.RetainedPayloadPrepare,
			rebuildDur,
			status.ColumnGraphBuild.Snapshot,
			status.ColumnGraphBuild.RowExtraction,
			status.ColumnGraphBuild.AdjacencyBuild,
			status.ColumnGraphBuild.LocalityRemap,
			status.ColumnGraphBuild.InvNormPreparation,
			status.ColumnGraphBuild.AdjacencyStatePreparation,
			status.ColumnGraphBuild.RowRefPreparation,
			status.ColumnGraphBuild.DocumentIDPreparation,
			status.ColumnGraphBuild.QuantizedPreparation,
			status.ColumnGraphBuild.SearchPackPreparation,
			status.ColumnGraphBuild.Publication,
		)
	}
}

func BenchmarkConvertColumnJSONParserFloat32Vector768D(b *testing.B) {
	const dims = 768
	vec := make([]float32, dims)
	for d := 0; d < dims; d++ {
		vec[d] = float32(math.Sin(float64(d*31)*0.013)) * 0.1234567
	}
	rawBytes, err := json.Marshal(vec)
	if err != nil {
		b.Fatalf("json.Marshal: %v", err)
	}
	raw := jsonParserIndexValue{raw: rawBytes, valueType: jsonparser.Array}
	b.ReportAllocs()
	b.ResetTimer()
	var sink float32
	for i := 0; i < b.N; i++ {
		out, err := convertColumnJSONParserFloat32Vector(raw, dims)
		if err != nil {
			b.Fatalf("convertColumnJSONParserFloat32Vector: %v", err)
		}
		sink += out[0]
	}
	_ = sink
}
