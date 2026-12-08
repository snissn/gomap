package collections

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	"os"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func envIntOrDefault(key string, fallback int) int {
	raw := os.Getenv(key)
	if raw == "" {
		return fallback
	}
	v, err := strconv.Atoi(raw)
	if err != nil || v <= 0 {
		return fallback
	}
	return v
}

func BenchmarkSearchVectorIndexFiltered100k(b *testing.B) {
	totalRows := envIntOrDefault("TREEDB_FILTERED_BENCH_ROWS", 100000)
	dims := envIntOrDefault("TREEDB_FILTERED_BENCH_DIMS", 128)
	const (
		topK         = 10
		numQueries   = 64
		rerankCands  = 64
		efSearch     = 64
		insertStride = 2000
	)

	rng := rand.New(rand.NewSource(1337))
	vecs := make([][]float32, totalRows)
	ids := make([][]byte, totalRows)
	for i := 0; i < totalRows; i++ {
		v := make([]float32, dims)
		var norm2 float64
		for d := 0; d < dims; d++ {
			val := float32(rng.NormFloat64())
			v[d] = val
			norm2 += float64(val) * float64(val)
		}
		inv := float32(1.0 / math.Sqrt(norm2))
		for d := 0; d < dims; d++ {
			v[d] *= inv
		}
		vecs[i] = v
		ids[i] = []byte(fmt.Sprintf("doc-%06d", i))
	}

	def := VectorIndexDefinition{
		Name:           "emb_idx",
		Field:          "embedding",
		Dimensions:     dims,
		Metric:         VectorMetricCosine,
		M:              16,
		EfConstruction: 64,
		EfSearch:       efSearch,
		Encoding:       VectorIndexEncodingFloat32,
		Strategy:       VectorIndexStrategyColumnGraph,
		QuantizedIndexes: []QuantizedVectorIndexDefinition{
			{Name: "scalar_u8", Codec: QuantizedVectorCodecScalarU8, Version: 1},
		},
	}

	_, d, col, def := openColumnGraphRebuildTestCollectionWithDefV2A(b, b.TempDir(), def, nil)
	defer func() {
		_ = col.manager.Close()
		_ = d.Close()
	}()

	for start := 0; start < totalRows; start += insertStride {
		end := start + insertStride
		if end > totalRows {
			end = totalRows
		}
		batchIDs := ids[start:end]
		batchDocs := make([][]byte, end-start)
		for i := start; i < end; i++ {
			raw, err := json.Marshal(struct {
				ID        string    `json:"id"`
				DID       string    `json:"did"`
				Kind      string    `json:"kind"`
				TimeUS    int64     `json:"time_us"`
				Embedding []float32 `json:"embedding"`
			}{
				ID:        string(ids[i]),
				DID:       string(ids[i]),
				Kind:      "b0",
				TimeUS:    int64(i + 1),
				Embedding: vecs[i],
			})
			if err != nil {
				b.Fatalf("marshal doc %d: %v", i, err)
			}
			batchDocs[i-start] = raw
		}
		if _, err := col.InsertBatch(batchIDs, batchDocs); err != nil {
			b.Fatalf("InsertBatch [%d:%d]: %v", start, end, err)
		}
	}
	if _, err := col.RebuildVectorIndex(def.Name); err != nil {
		b.Fatalf("RebuildVectorIndex: %v", err)
	}

	// Build 10% and 1% allow-sets (sorted).
	allow10IDs := make([][]byte, 0, totalRows/10+1)
	allow1IDs := make([][]byte, 0, totalRows/100+1)
	for i := 0; i < totalRows; i++ {
		if i%10 == 0 {
			allow10IDs = append(allow10IDs, ids[i])
		}
		if i%100 == 0 {
			allow1IDs = append(allow1IDs, ids[i])
		}
	}
	allow10 := NewSortedDocIDSet(allow10IDs)
	allow1 := NewSortedDocIDSet(allow1IDs)

	queries := make([][]float32, numQueries)
	for q := 0; q < numQueries; q++ {
		queries[q] = vecs[(q*997)%totalRows]
	}

	// Exact ground truth for Recall@10 over allow10 and allow1.
	exactTopK := func(q []float32, stride int) map[string]struct{} {
		type scored struct {
			id    string
			score float64
		}
		top := make([]scored, 0, topK+1)
		for i := 0; i < totalRows; i += stride {
			var dot float64
			v := vecs[i]
			for j := 0; j < dims; j++ {
				dot += float64(q[j]) * float64(v[j])
			}
			cand := scored{id: string(ids[i]), score: dot}
			pos := len(top)
			for pos > 0 && top[pos-1].score < cand.score {
				pos--
			}
			if pos < topK {
				if len(top) < topK {
					top = append(top, scored{})
				}
				copy(top[pos+1:], top[pos:])
				top[pos] = cand
			}
		}
		out := make(map[string]struct{}, len(top))
		for _, s := range top {
			out[s.id] = struct{}{}
		}
		return out
	}

	gt10 := make([]map[string]struct{}, numQueries)
	gt1 := make([]map[string]struct{}, numQueries)
	for q := 0; q < numQueries; q++ {
		gt10[q] = exactTopK(queries[q], 10)
		gt1[q] = exactTopK(queries[q], 100)
	}

	ctx := context.Background()
	baseOpts := VectorIndexSearchOptions{
		IndexName:                 def.Name,
		TopK:                      topK,
		EfSearch:                  efSearch,
		QueryMode:                 VectorIndexQueryModeQuantizedRerank,
		QuantizedIndexName:        "scalar_u8",
		QuantizedRerankCandidates: rerankCands,
		StatsMode:                 VectorIndexSearchStatsModeProduction,
	}

	// Warm up prepared search cache before timing.
	warmOpts := baseOpts
	warmOpts.Query = queries[0]
	if _, err := col.SearchVectorIndexFiltered(ctx, warmOpts, allow1); err != nil {
		b.Fatalf("warmup filtered_1pct: %v", err)
	}

	cases := []struct {
		name     string
		allowSet SortedDocIDSet
		gt       []map[string]struct{}
		threads  int
	}{
		{"filtered_10pct_1T", allow10, gt10, 1},
		{"filtered_10pct_8T", allow10, gt10, 8},
		{"filtered_1pct_1T", allow1, gt1, 1},
		{"filtered_1pct_8T", allow1, gt1, 8},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			// Measure Recall@10 once across all numQueries.
			var hits, total int
			for q := 0; q < numQueries; q++ {
				opts := baseOpts
				opts.Query = queries[q]
				resp, err := col.SearchVectorIndexFiltered(ctx, opts, tc.allowSet)
				if err != nil {
					b.Fatalf("recall SearchVectorIndexFiltered: %v", err)
				}
				for _, r := range resp.Results {
					if _, ok := tc.gt[q][string(r.ID)]; ok {
						hits++
					}
				}
				total += topK
			}
			recall := float64(hits) / float64(total)

			b.ReportAllocs()
			b.ResetTimer()
			start := time.Now()
			if tc.threads == 1 {
				lats := make([]int64, 0, b.N)
				for i := 0; i < b.N; i++ {
					opts := baseOpts
					opts.Query = queries[i%numQueries]
					t0 := time.Now()
					if _, err := col.SearchVectorIndexFiltered(ctx, opts, tc.allowSet); err != nil {
						b.Fatalf("SearchVectorIndexFiltered: %v", err)
					}
					lats = append(lats, time.Since(t0).Nanoseconds())
				}
				elapsed := time.Since(start)
				b.StopTimer()
				sort.Slice(lats, func(i, j int) bool { return lats[i] < lats[j] })
				p50us := float64(lats[len(lats)/2]) / 1000.0
				b.ReportMetric(float64(b.N)/elapsed.Seconds(), "qps")
				b.ReportMetric(p50us, "p50_us")
				b.ReportMetric(recall, "recall@10")
			} else {
				var idx atomic.Int64
				var wg sync.WaitGroup
				wg.Add(tc.threads)
				for w := 0; w < tc.threads; w++ {
					go func() {
						defer wg.Done()
						for {
							n := int(idx.Add(1) - 1)
							if n >= b.N {
								return
							}
							opts := baseOpts
							opts.Query = queries[n%numQueries]
							if _, err := col.SearchVectorIndexFiltered(ctx, opts, tc.allowSet); err != nil {
								b.Errorf("SearchVectorIndexFiltered: %v", err)
								return
							}
						}
					}()
				}
				wg.Wait()
				elapsed := time.Since(start)
				b.StopTimer()
				b.ReportMetric(float64(b.N)/elapsed.Seconds(), "qps")
				b.ReportMetric(recall, "recall@10")
			}
		})
	}
}

func BenchmarkSearchVectorIndexFilteredMultiCodec(b *testing.B) {
	totalRows := envIntOrDefault("TREEDB_FILTERED_BENCH_ROWS", 100000)
	dims := envIntOrDefault("TREEDB_FILTERED_BENCH_DIMS", 768)
	efSearch := envIntOrDefault("TREEDB_FILTERED_BENCH_EF", 128)
	rerankCands := envIntOrDefault("TREEDB_FILTERED_BENCH_RERANK", 40)
	const (
		topK         = 10
		numQueries   = 32
		insertStride = 2000
	)

	rng := rand.New(rand.NewSource(1337))
	vecs := make([][]float32, totalRows)
	ids := make([][]byte, totalRows)
	for i := 0; i < totalRows; i++ {
		v := make([]float32, dims)
		var norm2 float64
		for d := 0; d < dims; d++ {
			val := float32(rng.NormFloat64())
			v[d] = val
			norm2 += float64(val) * float64(val)
		}
		inv := float32(1.0 / math.Sqrt(norm2))
		for d := 0; d < dims; d++ {
			v[d] *= inv
		}
		vecs[i] = v
		ids[i] = []byte(fmt.Sprintf("doc-%07d", i))
	}

	def := VectorIndexDefinition{
		Name:           "emb_idx",
		Field:          "embedding",
		Dimensions:     dims,
		Metric:         VectorMetricCosine,
		M:              16,
		EfConstruction: 64,
		EfSearch:       efSearch,
		Encoding:       VectorIndexEncodingFloat32,
		Strategy:       VectorIndexStrategyColumnGraph,
		QuantizedIndexes: []QuantizedVectorIndexDefinition{
			{Name: "float16", Codec: QuantizedVectorCodecFloat16, Version: 1},
			{Name: "scalar_u8", Codec: QuantizedVectorCodecScalarU8, Version: 1},
			{Name: "sq4", Codec: QuantizedVectorCodecSQ4, Version: 1},
		},
	}

	_, d, col, def := openColumnGraphRebuildTestCollectionWithDefV2A(b, b.TempDir(), def, nil)
	defer func() {
		_ = col.manager.Close()
		_ = d.Close()
	}()

	for start := 0; start < totalRows; start += insertStride {
		end := start + insertStride
		if end > totalRows {
			end = totalRows
		}
		batchIDs := ids[start:end]
		batchDocs := make([][]byte, end-start)
		for i := start; i < end; i++ {
			raw, err := json.Marshal(struct {
				ID        string    `json:"id"`
				DID       string    `json:"did"`
				Kind      string    `json:"kind"`
				TimeUS    int64     `json:"time_us"`
				Embedding []float32 `json:"embedding"`
			}{
				ID:        string(ids[i]),
				DID:       string(ids[i]),
				Kind:      "b0",
				TimeUS:    int64(i + 1),
				Embedding: vecs[i],
			})
			if err != nil {
				b.Fatalf("marshal doc %d: %v", i, err)
			}
			batchDocs[i-start] = raw
		}
		if _, err := col.InsertBatch(batchIDs, batchDocs); err != nil {
			b.Fatalf("InsertBatch [%d:%d]: %v", start, end, err)
		}
	}
	if _, err := col.RebuildVectorIndex(def.Name); err != nil {
		b.Fatalf("RebuildVectorIndex: %v", err)
	}

	allow10IDs := make([][]byte, 0, totalRows/10+1)
	allow1IDs := make([][]byte, 0, totalRows/100+1)
	for i := 0; i < totalRows; i++ {
		if i%10 == 0 {
			allow10IDs = append(allow10IDs, ids[i])
		}
		if i%100 == 0 {
			allow1IDs = append(allow1IDs, ids[i])
		}
	}
	allow10 := NewSortedDocIDSet(allow10IDs)
	allow1 := NewSortedDocIDSet(allow1IDs)

	queries := make([][]float32, numQueries)
	for q := 0; q < numQueries; q++ {
		queries[q] = vecs[(q*997)%totalRows]
	}

	exactTopK := func(q []float32, stride int) map[string]struct{} {
		type scored struct {
			id    string
			score float64
		}
		top := make([]scored, 0, topK+1)
		for i := 0; i < totalRows; i += stride {
			var dot float64
			v := vecs[i]
			for j := 0; j < dims; j++ {
				dot += float64(q[j]) * float64(v[j])
			}
			cand := scored{id: string(ids[i]), score: dot}
			pos := len(top)
			for pos > 0 && top[pos-1].score < cand.score {
				pos--
			}
			if pos < topK {
				if len(top) < topK {
					top = append(top, scored{})
				}
				copy(top[pos+1:], top[pos:])
				top[pos] = cand
			}
		}
		out := make(map[string]struct{}, len(top))
		for _, s := range top {
			out[s.id] = struct{}{}
		}
		return out
	}

	gt10 := make([]map[string]struct{}, numQueries)
	gt1 := make([]map[string]struct{}, numQueries)
	for q := 0; q < numQueries; q++ {
		gt10[q] = exactTopK(queries[q], 10)
		gt1[q] = exactTopK(queries[q], 100)
	}

	codecs := []struct {
		name string
		opts VectorIndexSearchOptions
	}{
		{
			name: "fp32",
			opts: VectorIndexSearchOptions{
				IndexName: def.Name,
				TopK:      topK,
				EfSearch:  efSearch,
				QueryMode: VectorIndexQueryModeExact,
				StatsMode: VectorIndexSearchStatsModeProduction,
			},
		},
		{
			name: "float16",
			opts: VectorIndexSearchOptions{
				IndexName:                 def.Name,
				TopK:                      topK,
				EfSearch:                  efSearch,
				QueryMode:                 VectorIndexQueryModeQuantizedRerank,
				QuantizedIndexName:        "float16",
				QuantizedRerankCandidates: rerankCands,
				StatsMode:                 VectorIndexSearchStatsModeProduction,
			},
		},
		{
			name: "scalar_u8",
			opts: VectorIndexSearchOptions{
				IndexName:                 def.Name,
				TopK:                      topK,
				EfSearch:                  efSearch,
				QueryMode:                 VectorIndexQueryModeQuantizedRerank,
				QuantizedIndexName:        "scalar_u8",
				QuantizedRerankCandidates: rerankCands,
				StatsMode:                 VectorIndexSearchStatsModeProduction,
			},
		},
		{
			name: "sq4",
			opts: VectorIndexSearchOptions{
				IndexName:                 def.Name,
				TopK:                      topK,
				EfSearch:                  efSearch,
				QueryMode:                 VectorIndexQueryModeQuantizedRerank,
				QuantizedIndexName:        "sq4",
				QuantizedRerankCandidates: rerankCands,
				StatsMode:                 VectorIndexSearchStatsModeProduction,
			},
		},
	}

	selectivities := []struct {
		name     string
		allowSet SortedDocIDSet
		gt       []map[string]struct{}
	}{
		{"10pct", allow10, gt10},
		{"1pct", allow1, gt1},
	}

	ctx := context.Background()
	for _, codec := range codecs {
		warmOpts := codec.opts
		warmOpts.Query = queries[0]
		if _, err := col.SearchVectorIndexFiltered(ctx, warmOpts, allow1); err != nil {
			b.Fatalf("warmup %s: %v", codec.name, err)
		}
		for _, sel := range selectivities {
			for _, threads := range []int{1, 8} {
				subName := fmt.Sprintf("%s_%s_%dT", codec.name, sel.name, threads)
				b.Run(subName, func(b *testing.B) {
					var hits, total int
					for q := 0; q < numQueries; q++ {
						opts := codec.opts
						opts.Query = queries[q]
						resp, err := col.SearchVectorIndexFiltered(ctx, opts, sel.allowSet)
						if err != nil {
							b.Fatalf("recall %s: %v", subName, err)
						}
						for _, r := range resp.Results {
							if _, ok := sel.gt[q][string(r.ID)]; ok {
								hits++
							}
						}
						total += topK
					}
					recall := float64(hits) / float64(total)

					b.ReportAllocs()
					b.ResetTimer()
					start := time.Now()
					if threads == 1 {
						lats := make([]int64, 0, b.N)
						for i := 0; i < b.N; i++ {
							opts := codec.opts
							opts.Query = queries[i%numQueries]
							t0 := time.Now()
							if _, err := col.SearchVectorIndexFiltered(ctx, opts, sel.allowSet); err != nil {
								b.Fatalf("%s: %v", subName, err)
							}
							lats = append(lats, time.Since(t0).Nanoseconds())
						}
						elapsed := time.Since(start)
						b.StopTimer()
						sort.Slice(lats, func(i, j int) bool { return lats[i] < lats[j] })
						p50us := float64(lats[len(lats)/2]) / 1000.0
						b.ReportMetric(float64(b.N)/elapsed.Seconds(), "qps")
						b.ReportMetric(p50us, "p50_us")
						b.ReportMetric(recall, "recall@10")
					} else {
						var idx atomic.Int64
						var wg sync.WaitGroup
						wg.Add(threads)
						for w := 0; w < threads; w++ {
							go func() {
								defer wg.Done()
								for {
									n := int(idx.Add(1) - 1)
									if n >= b.N {
										return
									}
									opts := codec.opts
									opts.Query = queries[n%numQueries]
									if _, err := col.SearchVectorIndexFiltered(ctx, opts, sel.allowSet); err != nil {
										b.Errorf("%s: %v", subName, err)
										return
									}
								}
							}()
						}
						wg.Wait()
						elapsed := time.Since(start)
						b.StopTimer()
						b.ReportMetric(float64(b.N)/elapsed.Seconds(), "qps")
						b.ReportMetric(recall, "recall@10")
					}
				})
			}
		}
	}
}

func BenchmarkResolveDocIDsInto(b *testing.B) {
	totalRows := envIntOrDefault("TREEDB_FILTERED_BENCH_ROWS", 500000)
	var idBytes []byte
	offsets := make([]uint64, totalRows+1)
	allIDs := make([][]byte, totalRows)
	for i := 0; i < totalRows; i++ {
		id := []byte(fmt.Sprintf("doc-%07d", i))
		allIDs[i] = id
		offsets[i] = uint64(len(idBytes))
		idBytes = append(idBytes, id...)
	}
	offsets[totalRows] = uint64(len(idBytes))
	docIDHash := buildColumnHNSWSearchPackDocIDHashTable(totalRows, offsets, idBytes)
	pack := &columnHNSWSearchPackPreparedView{
		Header:                 columnHNSWSearchPackHeader{Rows: totalRows},
		DocumentIDOffsets:      offsets,
		DocumentIDBytes:        idBytes,
		DocumentIDHash:         docIDHash,
		documentIDOffsetChunks: newColumnHNSWSearchPackPreparedChunks([][]uint64{offsets}),
		documentIDByteChunks:   newColumnHNSWSearchPackPreparedChunks([][]byte{idBytes}),
		documentIDHashChunks:   newColumnHNSWSearchPackPreparedChunks([][]uint64{docIDHash}),
	}

	makeAllow := func(stride int) [][]byte {
		out := make([][]byte, 0, totalRows/stride+1)
		for i := 0; i < totalRows; i += stride {
			out = append(out, allIDs[i])
		}
		return out
	}

	cases := []struct {
		name  string
		allow [][]byte
	}{
		{"10pct", makeAllow(10)},
		{"1pct", makeAllow(100)},
	}

	words := (totalRows + 63) >> 6
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			ordBuf := make([]uint32, 0, len(tc.allow))
			bitBuf := make([]uint64, words)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				clear(bitBuf)
				ordBuf, bitBuf = pack.resolveDocIDsInto(tc.allow, nil, nil, ordBuf[:0], bitBuf)
				if len(ordBuf) != len(tc.allow) {
					b.Fatalf("resolved %d ordinals, want %d", len(ordBuf), len(tc.allow))
				}
			}
		})
	}
}

func BenchmarkFilteredANNOrdinalBitset10Pct(b *testing.B) {
	totalRows := envIntOrDefault("TREEDB_FILTERED_BENCH_ROWS", 100000)
	dims := envIntOrDefault("TREEDB_FILTERED_BENCH_DIMS", 128)
	efSearch := envIntOrDefault("TREEDB_FILTERED_BENCH_EF", 128)
	rerankCands := envIntOrDefault("TREEDB_FILTERED_BENCH_RERANK", 40)
	const (
		topK         = 10
		numQueries   = 32
		insertStride = 2000
	)

	rng := rand.New(rand.NewSource(1337))
	vecs := make([][]float32, totalRows)
	ids := make([][]byte, totalRows)
	for i := 0; i < totalRows; i++ {
		v := make([]float32, dims)
		var norm2 float64
		for d := 0; d < dims; d++ {
			val := float32(rng.NormFloat64())
			v[d] = val
			norm2 += float64(val) * float64(val)
		}
		inv := float32(1.0 / math.Sqrt(norm2))
		for d := 0; d < dims; d++ {
			v[d] *= inv
		}
		vecs[i] = v
		ids[i] = []byte(fmt.Sprintf("doc-%07d", i))
	}

	def := VectorIndexDefinition{
		Name:           "emb_idx",
		Field:          "embedding",
		Dimensions:     dims,
		Metric:         VectorMetricCosine,
		M:              16,
		EfConstruction: 64,
		EfSearch:       efSearch,
		Encoding:       VectorIndexEncodingFloat32,
		Strategy:       VectorIndexStrategyColumnGraph,
		QuantizedIndexes: []QuantizedVectorIndexDefinition{
			{Name: "float16", Codec: QuantizedVectorCodecFloat16, Version: 1},
			{Name: "scalar_u8", Codec: QuantizedVectorCodecScalarU8, Version: 1},
			{Name: "sq4", Codec: QuantizedVectorCodecSQ4, Version: 1},
		},
	}

	_, d, col, def := openColumnGraphRebuildTestCollectionWithDefV2A(b, b.TempDir(), def, nil)
	defer func() {
		_ = col.manager.Close()
		_ = d.Close()
	}()

	for start := 0; start < totalRows; start += insertStride {
		end := start + insertStride
		if end > totalRows {
			end = totalRows
		}
		batchIDs := ids[start:end]
		batchDocs := make([][]byte, end-start)
		for i := start; i < end; i++ {
			raw, err := json.Marshal(struct {
				ID        string    `json:"id"`
				DID       string    `json:"did"`
				Kind      string    `json:"kind"`
				TimeUS    int64     `json:"time_us"`
				Embedding []float32 `json:"embedding"`
			}{
				ID:        string(ids[i]),
				DID:       string(ids[i]),
				Kind:      "b0",
				TimeUS:    int64(i + 1),
				Embedding: vecs[i],
			})
			if err != nil {
				b.Fatalf("marshal doc %d: %v", i, err)
			}
			batchDocs[i-start] = raw
		}
		if _, err := col.InsertBatch(batchIDs, batchDocs); err != nil {
			b.Fatalf("InsertBatch [%d:%d]: %v", start, end, err)
		}
	}
	if _, err := col.RebuildVectorIndex(def.Name); err != nil {
		b.Fatalf("RebuildVectorIndex: %v", err)
	}

	allow10IDs := make([][]byte, 0, totalRows/10+1)
	for i := 0; i < totalRows; i += 10 {
		allow10IDs = append(allow10IDs, ids[i])
	}
	allow10 := NewSortedDocIDSet(allow10IDs)

	preparedFilter, err := col.PrepareVectorOrdinalFilter(def.Name, allow10)
	if err != nil {
		b.Fatalf("PrepareVectorOrdinalFilter: %v", err)
	}

	queries := make([][]float32, numQueries)
	for q := 0; q < numQueries; q++ {
		queries[q] = vecs[(q*997)%totalRows]
	}

	gt10 := make([]map[string]struct{}, numQueries)
	for q := 0; q < numQueries; q++ {
		type scored struct {
			id    string
			score float64
		}
		top := make([]scored, 0, topK+1)
		qv := queries[q]
		for i := 0; i < totalRows; i += 10 {
			var dot float64
			v := vecs[i]
			for j := 0; j < dims; j++ {
				dot += float64(qv[j]) * float64(v[j])
			}
			cand := scored{id: string(ids[i]), score: dot}
			pos := len(top)
			for pos > 0 && top[pos-1].score < cand.score {
				pos--
			}
			if pos < topK {
				if len(top) < topK {
					top = append(top, scored{})
				}
				copy(top[pos+1:], top[pos:])
				top[pos] = cand
			}
		}
		out := make(map[string]struct{}, len(top))
		for _, s := range top {
			out[s.id] = struct{}{}
		}
		gt10[q] = out
	}

	codecs := []struct {
		name string
		opts VectorIndexSearchOptions
	}{
		{
			name: "fp32",
			opts: VectorIndexSearchOptions{
				IndexName: def.Name,
				TopK:      topK,
				EfSearch:  efSearch,
				QueryMode: VectorIndexQueryModeExact,
				StatsMode: VectorIndexSearchStatsModeProduction,
			},
		},
		{
			name: "float16",
			opts: VectorIndexSearchOptions{
				IndexName:                 def.Name,
				TopK:                      topK,
				EfSearch:                  efSearch,
				QueryMode:                 VectorIndexQueryModeQuantizedRerank,
				QuantizedIndexName:        "float16",
				QuantizedRerankCandidates: rerankCands,
				StatsMode:                 VectorIndexSearchStatsModeProduction,
			},
		},
		{
			name: "scalar_u8",
			opts: VectorIndexSearchOptions{
				IndexName:                 def.Name,
				TopK:                      topK,
				EfSearch:                  efSearch,
				QueryMode:                 VectorIndexQueryModeQuantizedRerank,
				QuantizedIndexName:        "scalar_u8",
				QuantizedRerankCandidates: rerankCands,
				StatsMode:                 VectorIndexSearchStatsModeProduction,
			},
		},
		{
			name: "sq4",
			opts: VectorIndexSearchOptions{
				IndexName:                 def.Name,
				TopK:                      topK,
				EfSearch:                  efSearch,
				QueryMode:                 VectorIndexQueryModeQuantizedRerank,
				QuantizedIndexName:        "sq4",
				QuantizedRerankCandidates: rerankCands,
				StatsMode:                 VectorIndexSearchStatsModeProduction,
			},
		},
	}

	ctx := context.Background()
	for _, codec := range codecs {
		warmOpts := codec.opts
		warmOpts.Query = queries[0]
		if _, err := col.SearchVectorIndexWithOrdinalFilter(ctx, warmOpts, preparedFilter); err != nil {
			b.Fatalf("warmup %s: %v", codec.name, err)
		}
		for _, mode := range []struct {
			name     string
			prepared bool
		}{
			{"docid_hash", false},
			{"ordinal_bitset", true},
		} {
			for _, threads := range []int{1, 8} {
				subName := fmt.Sprintf("%s_%s_%dT", codec.name, mode.name, threads)
				b.Run(subName, func(b *testing.B) {
					var hits, total int
					for q := 0; q < numQueries; q++ {
						opts := codec.opts
						opts.Query = queries[q]
						var (
							resp VectorIndexSearchResponse
							err  error
						)
						if mode.prepared {
							resp, err = col.SearchVectorIndexWithOrdinalFilter(ctx, opts, preparedFilter)
						} else {
							resp, err = col.SearchVectorIndexFiltered(ctx, opts, allow10)
						}
						if err != nil {
							b.Fatalf("recall %s: %v", subName, err)
						}
						for _, r := range resp.Results {
							if _, ok := gt10[q][string(r.ID)]; ok {
								hits++
							}
						}
						total += topK
					}
					recall := float64(hits) / float64(total)

					b.ReportAllocs()
					b.ResetTimer()
					start := time.Now()
					if threads == 1 {
						lats := make([]int64, 0, b.N)
						for i := 0; i < b.N; i++ {
							opts := codec.opts
							opts.Query = queries[i%numQueries]
							t0 := time.Now()
							var err error
							if mode.prepared {
								_, err = col.SearchVectorIndexWithOrdinalFilter(ctx, opts, preparedFilter)
							} else {
								_, err = col.SearchVectorIndexFiltered(ctx, opts, allow10)
							}
							if err != nil {
								b.Fatalf("%s: %v", subName, err)
							}
							lats = append(lats, time.Since(t0).Nanoseconds())
						}
						elapsed := time.Since(start)
						b.StopTimer()
						sort.Slice(lats, func(i, j int) bool { return lats[i] < lats[j] })
						p50us := float64(lats[len(lats)/2]) / 1000.0
						b.ReportMetric(float64(b.N)/elapsed.Seconds(), "qps")
						b.ReportMetric(p50us, "p50_us")
						b.ReportMetric(recall, "recall@10")
					} else {
						var idx atomic.Int64
						var wg sync.WaitGroup
						wg.Add(threads)
						for w := 0; w < threads; w++ {
							go func() {
								defer wg.Done()
								for {
									n := int(idx.Add(1) - 1)
									if n >= b.N {
										return
									}
									opts := codec.opts
									opts.Query = queries[n%numQueries]
									var err error
									if mode.prepared {
										_, err = col.SearchVectorIndexWithOrdinalFilter(ctx, opts, preparedFilter)
									} else {
										_, err = col.SearchVectorIndexFiltered(ctx, opts, allow10)
									}
									if err != nil {
										b.Errorf("%s: %v", subName, err)
										return
									}
								}
							}()
						}
						wg.Wait()
						elapsed := time.Since(start)
						b.StopTimer()
						b.ReportMetric(float64(b.N)/elapsed.Seconds(), "qps")
						b.ReportMetric(recall, "recall@10")
					}
				})
			}
		}
	}
}
