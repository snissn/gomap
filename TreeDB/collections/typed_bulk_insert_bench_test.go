package collections

import (
	"encoding/json"
	"fmt"
	"math"
	"testing"
	"time"

	backenddb "github.com/snissn/gomap/TreeDB/db"
)

func makeBinaryBulkVectorBenchFlat(tb testing.TB, docs, dims int) (ids [][]byte, flat []float32) {
	tb.Helper()
	ids = make([][]byte, docs)
	flat = make([]float32, docs*dims)
	for i := 0; i < docs; i++ {
		id := fmt.Sprintf("doc-%07d", i)
		ids[i] = []byte(id)
		vec := flat[i*dims : (i+1)*dims]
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
	}
	return ids, flat
}

func makeBinaryBulkVectorBenchJSON(tb testing.TB, ids [][]byte, flat []float32, dims int) [][]byte {
	tb.Helper()
	jsonDocs := make([][]byte, len(ids))
	for i, id := range ids {
		raw, err := json.Marshal(map[string]any{
			"id":        string(id),
			"embedding": flat[i*dims : (i+1)*dims],
		})
		if err != nil {
			tb.Fatalf("json.Marshal doc %d: %v", i, err)
		}
		jsonDocs[i] = raw
	}
	return jsonDocs
}

func openBinaryBulkVectorBenchCollection(tb testing.TB, dims int) (*backenddb.DB, *Collection, VectorIndexDefinition) {
	tb.Helper()
	dir := tb.TempDir()
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{
		RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
	}); err != nil {
		tb.Fatalf("SaveFormatConfig: %v", err)
	}
	d := openCollectionCommandWALDB(tb, dir)
	def, err := normalizeVectorIndexDefinition(VectorIndexDefinition{
		Name:           "embedding_graph",
		Field:          "embedding",
		Metric:         VectorMetricCosine,
		Dimensions:     dims,
		M:              16,
		EfConstruction: 100,
		EfSearch:       64,
		Strategy:       VectorIndexStrategyColumnGraph,
	})
	if err != nil {
		_ = d.Close()
		tb.Fatalf("normalizeVectorIndexDefinition: %v", err)
	}
	meta := typedBulkVectorCollectionMeta("docs", dims, def)
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&meta); err != nil {
		_ = d.Close()
		tb.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("docs")
	if err != nil {
		_ = d.Close()
		tb.Fatalf("OpenCollection: %v", err)
	}
	return d, col, def
}

// BenchmarkBinaryBulkVectorIngest768D compares JSON InsertBatch (batchSize=128)
// against direct-binary BulkInsertFloat32Vectors at batchSize=128, 1024, and
// 4096 on 768D vectors. Set TREEDB_VECTOR_INGEST_DOCS to override the default
// document count (default 10000).
func BenchmarkBinaryBulkVectorIngest768D(b *testing.B) {
	docs := vectorIngestBenchDocs(b, 10000)
	const dims = 768

	ids, flat := makeBinaryBulkVectorBenchFlat(b, docs, dims)

	b.Run("json_insert_batch_128", func(b *testing.B) {
		const batchSize = 128
		jsonDocs := makeBinaryBulkVectorBenchJSON(b, ids, flat, dims)
		b.ResetTimer()
		for iter := 0; iter < b.N; iter++ {
			b.StopTimer()
			d, col, _ := openBinaryBulkVectorBenchCollection(b, dims)
			b.StartTimer()
			start := time.Now()
			for i := 0; i < docs; i += batchSize {
				end := min(i+batchSize, docs)
				if _, _, err := col.InsertBatchWithStats(ids[i:end], jsonDocs[i:end]); err != nil {
					_ = d.Close()
					b.Fatalf("InsertBatchWithStats[%d:%d]: %v", i, end, err)
				}
			}
			if err := col.Flush(); err != nil {
				_ = d.Close()
				b.Fatalf("Flush: %v", err)
			}
			elapsed := time.Since(start)
			b.StopTimer()
			_ = d.Close()
			b.ReportMetric(float64(docs)/elapsed.Seconds(), "docs/s")
			b.ReportMetric(elapsed.Seconds(), "ingest_sec")
		}
	})

	for _, batchSize := range []int{128, 1024, 4096, 8192} {
		b.Run(fmt.Sprintf("binary_bulk_flat_%d", batchSize), func(b *testing.B) {
			b.ResetTimer()
			for iter := 0; iter < b.N; iter++ {
				b.StopTimer()
				d, col, _ := openBinaryBulkVectorBenchCollection(b, dims)
				b.StartTimer()
				start := time.Now()
				_, st, err := col.BulkInsertFloat32Vectors(ids, "embedding", flat, dims, TypedBulkInsertOptions{
					BatchSize: batchSize,
				})
				if err != nil {
					_ = d.Close()
					b.Fatalf("BulkInsertFloat32Vectors: %v", err)
				}
				elapsed := time.Since(start)
				b.StopTimer()
				_ = d.Close()
				b.ReportMetric(float64(docs)/elapsed.Seconds(), "docs/s")
				b.ReportMetric(elapsed.Seconds(), "ingest_sec")
				b.ReportMetric(float64(st.ColumnPublishAssetAppend.Nanoseconds())/float64(docs), "append_ns/doc")
			}
		})
	}
}
