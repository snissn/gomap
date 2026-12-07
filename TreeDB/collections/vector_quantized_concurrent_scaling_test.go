package collections

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/snissn/gomap/TreeDB/internal/rabitq"
)

func quantizedOnlyConcurrentTestDefs() []QuantizedVectorIndexDefinition {
	return []QuantizedVectorIndexDefinition{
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
		{
			Name:    "q_rabitq_1bit_fastscan",
			Codec:   QuantizedVectorCodecRaBitQ1BitFastScan,
			Version: rabitq.CodecVersion,
		},
	}
}

func TestQuantizedOnlyConcurrentScaling(t *testing.T) {
	const (
		dims    = 64
		rows    = 256
		topK    = 10
		workers = 8
		iters   = 16
	)
	docs, queries := makeMetricParityDataset(dims, rows, false)
	qDefs := quantizedOnlyConcurrentTestDefs()
	db, col, def := openHalfPrecisionTestCollection6501(t, t.TempDir(), VectorMetricCosine, dims, qDefs, docs, false)
	defer func() { _ = db.Close() }()

	for _, q := range qDefs {
		q := q
		t.Run(q.Name, func(t *testing.T) {
			// Warm once at 1T (mirrors 1T -> 8T progression).
			var warmBuf VectorIndexSearchBuffer
			warmOpts := VectorIndexSearchOptions{
				IndexName:          def.Name,
				Query:              queries[0],
				TopK:               topK,
				EfSearch:           64,
				QueryMode:          VectorIndexQueryModeQuantizedOnly,
				QuantizedIndexName: q.Name,
				StatsMode:          VectorIndexSearchStatsModeProduction,
			}
			warmResp, err := col.SearchVectorIndexWithBuffer(warmOpts, &warmBuf)
			if err != nil {
				t.Fatalf("warm quantized_only %s: %v", q.Name, err)
			}
			if len(warmResp.Results) != topK {
				t.Fatalf("warm quantized_only %s len=%d want %d", q.Name, len(warmResp.Results), topK)
			}

			prepared, _, _, err := col.acquireCollectionVectorIndexPreparedSearch(warmOpts)
			if err != nil {
				t.Fatalf("acquireCollectionVectorIndexPreparedSearch(%s): %v", q.Name, err)
			}

			// Run 8 concurrent workers in quantized_only mode without pre-opening
			// per-worker readers. Prepared traversal routes share the immutable
			// primary reader concurrently, so no lazy reader opens occur.
			var wg sync.WaitGroup
			start := make(chan struct{})
			errCh := make(chan error, workers*2)
			for w := 0; w < workers; w++ {
				wg.Add(1)
				go func(worker int) {
					defer wg.Done()
					var buf VectorIndexSearchBuffer
					<-start
					for i := 0; i < iters; i++ {
						resp, sErr := col.SearchVectorIndexWithBuffer(VectorIndexSearchOptions{
							IndexName:          def.Name,
							Query:              queries[(worker+i)%len(queries)],
							TopK:               topK,
							EfSearch:           64,
							QueryMode:          VectorIndexQueryModeQuantizedOnly,
							QuantizedIndexName: q.Name,
							StatsMode:          VectorIndexSearchStatsModeProduction,
						}, &buf)
						if sErr != nil {
							errCh <- fmt.Errorf("worker=%d iter=%d quantized_only: %w", worker, i, sErr)
							return
						}
						if len(resp.Results) != topK || resp.Stats.SearchRouteQuantizedOnly != 1 || resp.Stats.QuantizedScorerActive != 1 {
							errCh <- fmt.Errorf("worker=%d iter=%d quantized_only bad stats=%+v len=%d", worker, i, resp.Stats, len(resp.Results))
							return
						}
					}
				}(w)
			}
			close(start)
			wg.Wait()

			// Verify no extra lazy readers were opened during the 8T quantized_only burst.
			prepared.quantizedReadersMu.Lock()
			readerCount := len(prepared.quantizedReaders)
			prepared.quantizedReadersMu.Unlock()
			if readerCount != 1 {
				t.Fatalf("codec=%s quantizedReaders=%d after 8T quantized_only burst; want 1 shared immutable reader", q.Name, readerCount)
			}

			// Also verify concurrent mixed quantized_only + quantized_rerank under -race.
			startMixed := make(chan struct{})
			for w := 0; w < workers; w++ {
				wg.Add(1)
				go func(worker int) {
					defer wg.Done()
					var buf VectorIndexSearchBuffer
					<-startMixed
					for i := 0; i < iters; i++ {
						mode := VectorIndexQueryModeQuantizedOnly
						rerank := 0
						if (worker+i)%2 == 1 {
							mode = VectorIndexQueryModeQuantizedRerank
							rerank = 24
						}
						resp, sErr := col.SearchVectorIndexWithBuffer(VectorIndexSearchOptions{
							IndexName:                 def.Name,
							Query:                     queries[(worker+i)%len(queries)],
							TopK:                      topK,
							EfSearch:                  64,
							QueryMode:                 mode,
							QuantizedIndexName:        q.Name,
							QuantizedRerankCandidates: rerank,
							StatsMode:                 VectorIndexSearchStatsModeProduction,
						}, &buf)
						if sErr != nil {
							errCh <- fmt.Errorf("worker=%d iter=%d mode=%s: %w", worker, i, mode, sErr)
							return
						}
						if len(resp.Results) != topK {
							errCh <- fmt.Errorf("worker=%d iter=%d mode=%s len=%d want %d", worker, i, mode, len(resp.Results), topK)
							return
						}
					}
				}(w)
			}
			close(startMixed)
			wg.Wait()
			close(errCh)
			for sErr := range errCh {
				t.Fatalf("%v", sErr)
			}

			prepared.quantizedReadersMu.Lock()
			readerCountAfterMixed := len(prepared.quantizedReaders)
			prepared.quantizedReadersMu.Unlock()
			if readerCountAfterMixed != 1 {
				t.Fatalf("codec=%s quantizedReaders=%d after mixed 8T burst; want 1", q.Name, readerCountAfterMixed)
			}

			// Verify 0 allocs/op on steady-state quantized_only buffered search.
			allocs := testing.AllocsPerRun(20, func() {
				resp, sErr := col.SearchVectorIndexWithBuffer(warmOpts, &warmBuf)
				if sErr != nil || len(resp.Results) != topK {
					t.Fatalf("alloc check %s: err=%v len=%d", q.Name, sErr, len(resp.Results))
				}
			})
			if allocs != 0 {
				t.Fatalf("codec=%s quantized_only SearchVectorIndexWithBuffer allocs/op=%.1f want 0", q.Name, allocs)
			}
		})
	}
}

func BenchmarkQuantizedOnlyVsRerankConcurrent(b *testing.B) {
	const (
		dims   = 128
		rows   = 4096
		topK   = 10
		ef     = 64
		rerank = 40
	)
	docs, queries := makeMetricParityDataset(dims, rows, false)
	qDefs := quantizedOnlyConcurrentTestDefs()
	db, col, def := openHalfPrecisionTestCollection6501ForBench(b, b.TempDir(), VectorMetricCosine, dims, qDefs, docs)
	defer func() { _ = db.Close() }()

	modes := []struct {
		name             string
		mode             VectorIndexQueryMode
		rerankCandidates int
	}{
		{name: "q_only", mode: VectorIndexQueryModeQuantizedOnly, rerankCandidates: 0},
		{name: "rerank", mode: VectorIndexQueryModeQuantizedRerank, rerankCandidates: rerank},
	}

	for _, q := range qDefs {
		q := q
		b.Run(q.Name, func(b *testing.B) {
			for _, m := range modes {
				m := m
				for _, concurrency := range []int{1, 8} {
					concurrency := concurrency
					b.Run(fmt.Sprintf("%s/c=%d", m.name, concurrency), func(b *testing.B) {
						// For c=1, run a single warm call (same as a real 1T run).
						// For c=8, deliberately do NOT pre-open per-worker readers so
						// any cold-to-8T lazy-open cliff is faithfully measured.
						if concurrency == 1 {
							var warmBuf VectorIndexSearchBuffer
							if _, err := col.SearchVectorIndexWithBuffer(VectorIndexSearchOptions{
								IndexName:                 def.Name,
								Query:                     queries[0],
								TopK:                      topK,
								EfSearch:                  ef,
								QueryMode:                 m.mode,
								QuantizedIndexName:        q.Name,
								QuantizedRerankCandidates: m.rerankCandidates,
								StatsMode:                 VectorIndexSearchStatsModeProduction,
							}, &warmBuf); err != nil {
								b.Fatalf("warm: %v", err)
							}
						}

						b.ReportAllocs()
						var next atomic.Int64
						var firstErr atomic.Value
						start := make(chan struct{})
						var wg sync.WaitGroup
						workers := concurrency
						wg.Add(workers)
						for w := 0; w < workers; w++ {
							go func(worker int) {
								defer wg.Done()
								var buf VectorIndexSearchBuffer
								<-start
								for {
									idx := int(next.Add(1) - 1)
									if idx >= b.N {
										return
									}
									resp, err := col.SearchVectorIndexWithBuffer(VectorIndexSearchOptions{
										IndexName:                 def.Name,
										Query:                     queries[idx%len(queries)],
										TopK:                      topK,
										EfSearch:                  ef,
										QueryMode:                 m.mode,
										QuantizedIndexName:        q.Name,
										QuantizedRerankCandidates: m.rerankCandidates,
										StatsMode:                 VectorIndexSearchStatsModeProduction,
									}, &buf)
									if err != nil {
										firstErr.CompareAndSwap(nil, err.Error())
										return
									}
									if len(resp.Results) != topK {
										firstErr.CompareAndSwap(nil, fmt.Sprintf("len=%d want %d", len(resp.Results), topK))
										return
									}
								}
							}(w)
						}

						t0 := time.Now()
						b.ResetTimer()
						close(start)
						wg.Wait()
						b.StopTimer()
						elapsed := time.Since(t0)

						if errVal := firstErr.Load(); errVal != nil {
							b.Fatalf("%s", errVal.(string))
						}
						if elapsed > 0 {
							b.ReportMetric(float64(b.N)/elapsed.Seconds(), "qps")
						}
					})
				}
			}
		})
	}
}
