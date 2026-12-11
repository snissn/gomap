package collections

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/brq"
	"github.com/snissn/gomap/TreeDB/internal/rabitq"
)

func allQuantizedCodecDefs6502() []QuantizedVectorIndexDefinition {
	return []QuantizedVectorIndexDefinition{
		{
			Name:    "q_scalar_u8_legacy",
			Codec:   QuantizedVectorCodecScalarU8,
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
			Name:    "q_float16",
			Codec:   QuantizedVectorCodecFloat16,
			Version: 1,
		},
		{
			Name:    "q_bfloat16",
			Codec:   QuantizedVectorCodecBFloat16,
			Version: 1,
		},
		{
			Name:    "q_rabitq_1bit",
			Codec:   rabitq.CodecName,
			Version: rabitq.CodecVersion,
		},
		{
			Name:    "q_brq_1bit",
			Codec:   brq.CodecName,
			Version: brq.CodecVersion,
		},
	}
}

func openDurabilityMatrixCollection6502(
	tb testing.TB,
	dir string,
	metric VectorMetric,
	dims int,
	onlineDeltaMax int,
	qDefs []QuantizedVectorIndexDefinition,
) (*backenddb.DB, *CollectionManager, *Collection, VectorIndexDefinition) {
	tb.Helper()
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1}}); err != nil {
		tb.Fatalf("SaveFormatConfig: %v", err)
	}
	d := openCollectionCommandWALDB(tb, dir)
	mgr := NewCollectionManager(d)
	def := VectorIndexDefinition{
		Name:                  "embedding_graph",
		Field:                 "embedding",
		Metric:                metric,
		Dimensions:            dims,
		M:                     16,
		EfConstruction:        128,
		EfSearch:              96,
		Encoding:              VectorIndexEncodingFloat32,
		Strategy:              VectorIndexStrategyColumnGraph,
		OnlineDeltaMaxVectors: onlineDeltaMax,
		QuantizedIndexes:      qDefs,
	}
	meta := &CollectionMeta{
		Name: "items",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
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
		_ = mgr.Close()
		_ = d.Close()
		tb.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("items")
	if err != nil {
		_ = mgr.Close()
		_ = d.Close()
		tb.Fatalf("OpenCollection: %v", err)
	}
	return d, mgr, col, def
}

func reopenDurabilityMatrixCollection6502(tb testing.TB, dir string) (*backenddb.DB, *CollectionManager, *Collection) {
	tb.Helper()
	d := openCollectionCommandWALDB(tb, dir)
	mgr := NewCollectionManager(d)
	col, err := mgr.OpenCollection("items")
	if err != nil {
		_ = mgr.Close()
		_ = d.Close()
		tb.Fatalf("reopen OpenCollection: %v", err)
	}
	return d, mgr, col
}

func marshalDurabilityDoc6502(tb testing.TB, group string, vec []float32) []byte {
	tb.Helper()
	raw, err := json.Marshal(map[string]any{
		"group":     group,
		"embedding": vec,
	})
	if err != nil {
		tb.Fatalf("json.Marshal: %v", err)
	}
	return raw
}

func bruteForceTopK6502(metric VectorMetric, live map[string][]float32, query []float32, topK int) []VectorIndexSearchResult {
	docs := make([]metricParityDoc, 0, len(live))
	for id, vec := range live {
		docs = append(docs, metricParityDoc{id: id, vector: vec})
	}
	return groundTruthTopK(metric, docs, query, topK, "")
}

func makeShiftedClusterVector6502(rng *rand.Rand, center []float32, scale, noise float64) []float32 {
	vec := make([]float32, len(center))
	for i, c := range center {
		vec[i] = float32((float64(c) + rng.NormFloat64()*noise) * scale)
	}
	return vec
}

func makeUnitCenter6502(rng *rand.Rand, dims int, biasStart, biasEnd int) []float32 {
	v := make([]float32, dims)
	var sum float64
	for i := 0; i < dims; i++ {
		val := rng.NormFloat64() * 0.25
		if i >= biasStart && i < biasEnd {
			val += 2.0
		}
		v[i] = float32(val)
		sum += val * val
	}
	inv := float32(1 / math.Sqrt(sum))
	for i := range v {
		v[i] *= inv
	}
	return v
}

func minRecallThreshold6502(codec string, mode VectorIndexQueryMode) float64 {
	isOneBit := codec == rabitq.CodecName || codec == brq.CodecName
	if mode == VectorIndexQueryModeQuantizedRerank {
		if isOneBit {
			return 0.80
		}
		return 0.90
	}
	// quantized_only
	if isOneBit {
		return 0.55
	}
	if codec == QuantizedVectorCodecScalarU8 {
		return 0.80
	}
	// float16 / bfloat16
	return 0.90
}

func TestVectorQuantizedDurabilityAndDriftMatrix6502(t *testing.T) {
	const (
		dims             = 64
		initialRows      = 160
		shiftedInserts   = 24
		updatedBaseCount = 16
		deletedBaseCount = 12
		topK             = 10
		efSearch         = 128
		rerankCandidates = 48
	)

	qDefs := allQuantizedCodecDefs6502()

	for _, metric := range []VectorMetric{VectorMetricCosine, VectorMetricInnerProduct, VectorMetricL2} {
		t.Run(metric.String(), func(t *testing.T) {
			rng := rand.New(rand.NewSource(6502 + int64(metric)*97))
			dir := t.TempDir()
			db, mgr, col, def := openDurabilityMatrixCollection6502(t, dir, metric, dims, 1024, qDefs)
			closed1 := false
			defer func() {
				if !closed1 {
					_ = mgr.Close()
					_ = db.Close()
				}
			}()

			// Initial clusters concentrated in lower half of dimensions with unit-ish scale [0.7, 1.8].
			baseCenters := make([][]float32, 6)
			for c := range baseCenters {
				baseCenters[c] = makeUnitCenter6502(rng, dims, (c*5)%32, ((c*5)%32)+5)
			}
			// Shifted clusters concentrated in upper half of dimensions (orthogonal drift) with 10x magnitude jump.
			shiftedCenters := make([][]float32, 3)
			for c := range shiftedCenters {
				shiftedCenters[c] = makeUnitCenter6502(rng, dims, 32+(c*10)%30, 32+((c*10)%30)+8)
			}

			live := make(map[string][]float32, initialRows+shiftedInserts)
			initIDs := make([][]byte, initialRows)
			initPayloads := make([][]byte, initialRows)
			for i := 0; i < initialRows; i++ {
				id := fmt.Sprintf("base-%04d", i)
				scale := 0.8 + rng.Float64()*1.0
				vec := makeShiftedClusterVector6502(rng, baseCenters[i%len(baseCenters)], scale, 0.08)
				live[id] = vec
				initIDs[i] = []byte(id)
				initPayloads[i] = marshalDurabilityDoc6502(t, fmt.Sprintf("g%d", i%4), vec)
			}
			if _, err := col.InsertBatch(initIDs, initPayloads); err != nil {
				t.Fatalf("InsertBatch initial: %v", err)
			}
			initStatus, err := col.RebuildVectorIndex(def.Name)
			if err != nil {
				t.Fatalf("RebuildVectorIndex initial: %v", err)
			}
			if !initStatus.Loaded || initStatus.OnlineDeltaVectors != 0 {
				t.Fatalf("initial status=%+v want Loaded=true OnlineDeltaVectors=0", initStatus)
			}
			initialGen := initStatus.BaseGraphGeneration

			// Evaluation queries: 6 targeting base clusters + 3 targeting shifted clusters (10x magnitude).
			queries := make([][]float32, 0, 9)
			for c := range baseCenters {
				queries = append(queries, makeShiftedClusterVector6502(rng, baseCenters[c], 1.2, 0.04))
			}
			for c := range shiftedCenters {
				queries = append(queries, makeShiftedClusterVector6502(rng, shiftedCenters[c], 10.0, 0.04))
			}

			// Step 2: Online mutations — shifted inserts, direction+magnitude updates, and top-matching deletes.
			for i := 0; i < shiftedInserts; i++ {
				id := fmt.Sprintf("shifted-%04d", i)
				scale := 9.0 + rng.Float64()*4.0 // ~10x magnitude jump
				vec := makeShiftedClusterVector6502(rng, shiftedCenters[i%len(shiftedCenters)], scale, 0.07)
				if _, err := col.Insert([]byte(id), marshalDurabilityDoc6502(t, "shifted", vec)); err != nil {
					t.Fatalf("Insert shifted %s: %v", id, err)
				}
				live[id] = vec
			}

			// Update 16 existing base vectors with both direction and 6x-12x magnitude shift.
			updatedSet := make(map[string]struct{}, updatedBaseCount)
			for i := 0; i < updatedBaseCount; i++ {
				id := fmt.Sprintf("base-%04d", i*5)
				scale := 6.0 + rng.Float64()*6.0
				vec := makeShiftedClusterVector6502(rng, shiftedCenters[i%len(shiftedCenters)], scale, 0.07)
				replacement := marshalDurabilityDoc6502(t, "updated", vec)
				if _, _, err := col.Update([]byte(id), func(_ []byte) ([]byte, bool, error) {
					return replacement, true, nil
				}); err != nil {
					t.Fatalf("Update %s: %v", id, err)
				}
				live[id] = vec
				updatedSet[id] = struct{}{}
			}

			// Delete top-matching base docs across base queries so tombstones are heavily exercised.
			deletedSet := make(map[string]struct{}, deletedBaseCount)
			for qi := 0; qi < len(baseCenters) && len(deletedSet) < deletedBaseCount; qi++ {
				gt := bruteForceTopK6502(metric, live, queries[qi], topK)
				for _, r := range gt {
					id := string(r.ID)
					if _, isUpdated := updatedSet[id]; isUpdated {
						continue
					}
					if _, already := deletedSet[id]; already {
						continue
					}
					if err := col.Delete([]byte(id)); err != nil {
						t.Fatalf("Delete %s: %v", id, err)
					}
					delete(live, id)
					deletedSet[id] = struct{}{}
					if len(deletedSet) >= deletedBaseCount {
						break
					}
				}
			}
			if len(deletedSet) != deletedBaseCount {
				t.Fatalf("deleted %d base docs, want %d", len(deletedSet), deletedBaseCount)
			}

			stBeforeCompact, err := col.VectorIndexStatus(def.Name)
			if err != nil {
				t.Fatalf("VectorIndexStatus before compact: %v", err)
			}
			if !stBeforeCompact.OnlineDeltaActive || stBeforeCompact.OnlineDeltaVectors == 0 || stBeforeCompact.OnlineDeltaTombstones == 0 {
				t.Fatalf("expected active online delta + tombstones before compact, got %+v", stBeforeCompact)
			}

			type resultKey struct {
				qName string
				mode  VectorIndexQueryMode
				qi    int
			}

			verifyMatrix := func(
				stage string,
				target *Collection,
				expectOnlineHybrid bool,
				expectExactParity map[resultKey][]string,
			) map[resultKey][]string {
				t.Helper()
				captured := make(map[resultKey][]string, len(qDefs)*2*len(queries))
				for _, qDef := range qDefs {
					for _, mode := range []VectorIndexQueryMode{VectorIndexQueryModeQuantizedOnly, VectorIndexQueryModeQuantizedRerank} {
						var recallSum float64
						for qi, q := range queries {
							gt := bruteForceTopK6502(metric, live, q, topK)
							opts := VectorIndexSearchOptions{
								IndexName:          def.Name,
								Query:              q,
								TopK:               topK,
								EfSearch:           efSearch,
								QueryMode:          mode,
								QuantizedIndexName: qDef.Name,
								StatsMode:          VectorIndexSearchStatsModeFullDiagnostics,
							}
							if mode == VectorIndexQueryModeQuantizedRerank {
								opts.QuantizedRerankCandidates = rerankCandidates
							}
							var buf VectorIndexSearchBuffer
							resp, err := target.SearchVectorIndexWithBuffer(opts, &buf)
							if err != nil {
								t.Fatalf("[%s] metric=%s q=%s mode=%s qi=%d: %v", stage, metric, qDef.Name, mode, qi, err)
							}
							if len(resp.Results) != topK {
								t.Fatalf("[%s] metric=%s q=%s mode=%s qi=%d len=%d want %d", stage, metric, qDef.Name, mode, qi, len(resp.Results), topK)
							}
							if expectOnlineHybrid && resp.Path != VectorIndexSearchPathOnlineHybridHNSW {
								t.Fatalf("[%s] metric=%s q=%s mode=%s qi=%d path=%q want %q", stage, metric, qDef.Name, mode, qi, resp.Path, VectorIndexSearchPathOnlineHybridHNSW)
							}
							if !expectOnlineHybrid {
								if resp.Stats.QuantizedScoreCalls == 0 || resp.Stats.QuantizedScorerActive == 0 {
									t.Fatalf("[%s] metric=%s q=%s mode=%s qi=%d expected active quantized scorer stats, got %+v", stage, metric, qDef.Name, mode, qi, resp.Stats)
								}
							}
							seen := make(map[string]struct{}, len(resp.Results))
							ids := make([]string, len(resp.Results))
							for i, r := range resp.Results {
								id := string(r.ID)
								ids[i] = id
								if _, dead := deletedSet[id]; dead {
									t.Fatalf("[%s] metric=%s q=%s mode=%s qi=%d resurrected tombstoned doc %q", stage, metric, qDef.Name, mode, qi, id)
								}
								if _, dup := seen[id]; dup {
									t.Fatalf("[%s] metric=%s q=%s mode=%s qi=%d duplicate doc %q", stage, metric, qDef.Name, mode, qi, id)
								}
								seen[id] = struct{}{}
								if math.IsNaN(r.Score) || math.IsInf(r.Score, 0) {
									t.Fatalf("[%s] metric=%s q=%s mode=%s qi=%d non-finite score %v", stage, metric, qDef.Name, mode, qi, r.Score)
								}
								if i > 0 && r.Score > resp.Results[i-1].Score+1e-9 {
									t.Fatalf("[%s] metric=%s q=%s mode=%s qi=%d unsorted scores %v > %v", stage, metric, qDef.Name, mode, qi, r.Score, resp.Results[i-1].Score)
								}
							}
							rk := resultKey{qName: qDef.Name, mode: mode, qi: qi}
							captured[rk] = ids
							if expectExactParity != nil {
								want := expectExactParity[rk]
								if !slices.Equal(ids, want) {
									t.Fatalf("[%s] metric=%s q=%s mode=%s qi=%d reopen mismatch:\ngot:  %v\nwant: %v", stage, metric, qDef.Name, mode, qi, ids, want)
								}
							}
							recallSum += recallAtK(resp.Results, gt)
						}
						avgRecall := recallSum / float64(len(queries))
						minRecall := minRecallThreshold6502(qDef.Codec, mode)
						t.Logf("[%s] metric=%-13s q=%-19s mode=%-16s avg Recall@%d = %.4f (min %.2f)", stage, metric, qDef.Name, mode, topK, avgRecall, minRecall)
						if avgRecall < minRecall {
							t.Fatalf("[%s] metric=%s q=%s mode=%s avg Recall@%d = %.4f < %.2f", stage, metric, qDef.Name, mode, topK, avgRecall, minRecall)
						}
					}
				}
				return captured
			}

			// Step 3: Verify pre-compaction search with active online delta + tombstones.
			preReopenDelta := verifyMatrix("pre_compact_online", col, true, nil)

			// Step 4: Close + Reopen while online delta is active -> verify identical results & zero resurrections.
			if err := mgr.Close(); err != nil {
				t.Fatalf("mgr.Close pre-compact: %v", err)
			}
			if err := db.Close(); err != nil {
				t.Fatalf("db.Close pre-compact: %v", err)
			}
			closed1 = true

			db2, mgr2, col2 := reopenDurabilityMatrixCollection6502(t, dir)
			closed2 := false
			defer func() {
				if !closed2 {
					_ = mgr2.Close()
					_ = db2.Close()
				}
			}()

			stReopenDelta, err := col2.VectorIndexStatus(def.Name)
			if err != nil {
				t.Fatalf("VectorIndexStatus after pre-compact reopen: %v", err)
			}
			if !stReopenDelta.OnlineDeltaActive || stReopenDelta.OnlineDeltaVectors == 0 || stReopenDelta.OnlineDeltaTombstones == 0 {
				t.Fatalf("expected rehydrated online delta + tombstones after reopen, got %+v", stReopenDelta)
			}
			verifyMatrix("reopen_pre_compact_online", col2, true, preReopenDelta)

			// Step 5: Run CompactVectorIndex -> verify recalibration, delta cleared, cache invalidated, GC-eligible old assets.
			compactStats, err := col2.CompactVectorIndex(context.Background(), def.Name)
			if err != nil {
				t.Fatalf("CompactVectorIndex: %v", err)
			}
			if !compactStats.UsedColumnGraph {
				t.Fatalf("CompactVectorIndex UsedColumnGraph=false want true: %+v", compactStats)
			}
			if compactStats.DeltaRowsAfter != 0 {
				t.Fatalf("CompactVectorIndex DeltaRowsAfter=%d want 0: %+v", compactStats.DeltaRowsAfter, compactStats)
			}
			if compactStats.BaseRowsAfter != len(live) {
				t.Fatalf("CompactVectorIndex BaseRowsAfter=%d want %d: %+v", compactStats.BaseRowsAfter, len(live), compactStats)
			}

			stAfterCompact, err := col2.VectorIndexStatus(def.Name)
			if err != nil {
				t.Fatalf("VectorIndexStatus after compact: %v", err)
			}
			if !stAfterCompact.Loaded || stAfterCompact.OnlineDeltaActive || stAfterCompact.OnlineDeltaVectors != 0 || stAfterCompact.OnlineDeltaTombstones != 0 {
				t.Fatalf("expected clean loaded index after compact, got %+v", stAfterCompact)
			}
			if stAfterCompact.BaseGraphGeneration <= initialGen {
				t.Fatalf("expected BaseGraphGeneration to advance after compact: before=%d after=%d", initialGen, stAfterCompact.BaseGraphGeneration)
			}

			// Verify old unreferenced quantized assets are GC-eligible.
			gcStats, err := col2.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{DryRun: true})
			if err != nil {
				t.Fatalf("ColumnAssetGC dry-run after compact: %v", err)
			}
			t.Logf("[post_compact_gc] metric=%s eligible_segments=%d eligible_bytes=%d", metric, gcStats.SegmentsEligible, gcStats.BytesEligible)
			if gcStats.SegmentsEligible == 0 || gcStats.BytesEligible == 0 {
				t.Fatalf("expected old unreferenced quantized/graph assets to be GC-eligible after compact, got %+v", gcStats)
			}

			postCompactResults := verifyMatrix("post_compact_recalibrated", col2, false, nil)

			// Step 6: Close + Reopen AFTER compaction -> verify durable TCS1 quantized assets reload cleanly and match pre-close.
			if err := mgr2.Close(); err != nil {
				t.Fatalf("mgr2.Close post-compact: %v", err)
			}
			if err := db2.Close(); err != nil {
				t.Fatalf("db2.Close post-compact: %v", err)
			}
			closed2 = true

			db3, mgr3, col3 := reopenDurabilityMatrixCollection6502(t, dir)
			defer func() {
				_ = mgr3.Close()
				_ = db3.Close()
			}()

			stReopenPostCompact, err := col3.VectorIndexStatus(def.Name)
			if err != nil {
				t.Fatalf("VectorIndexStatus after post-compact reopen: %v", err)
			}
			if !stReopenPostCompact.Loaded || stReopenPostCompact.OnlineDeltaActive || stReopenPostCompact.OnlineDeltaVectors != 0 {
				t.Fatalf("expected clean loaded index after post-compact reopen, got %+v", stReopenPostCompact)
			}
			verifyMatrix("reopen_post_compact", col3, false, postCompactResults)
		})
	}
}

func TestVectorQuantizedConcurrentMutateSearchCompact6502(t *testing.T) {
	const (
		dims        = 64
		initialRows = 96
		topK        = 8
		efSearch    = 64
	)

	qDefs := []QuantizedVectorIndexDefinition{
		{
			Name:    "q_scalar_u8",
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
		{Name: "q_float16", Codec: QuantizedVectorCodecFloat16, Version: 1},
		{Name: "q_bfloat16", Codec: QuantizedVectorCodecBFloat16, Version: 1},
		{Name: "q_rabitq_1bit", Codec: rabitq.CodecName, Version: rabitq.CodecVersion},
		{Name: "q_brq_1bit", Codec: brq.CodecName, Version: brq.CodecVersion},
	}

	for _, metric := range []VectorMetric{VectorMetricCosine, VectorMetricInnerProduct, VectorMetricL2} {
		t.Run(metric.String(), func(t *testing.T) {
			rng := rand.New(rand.NewSource(65020 + int64(metric)*31))
			dir := t.TempDir()
			db, mgr, col, def := openDurabilityMatrixCollection6502(t, dir, metric, dims, 2048, qDefs)
			closed := false
			defer func() {
				if !closed {
					_ = mgr.Close()
					_ = db.Close()
				}
			}()

			centers := make([][]float32, 4)
			for c := range centers {
				centers[c] = makeUnitCenter6502(rng, dims, c*16, c*16+16)
			}

			initIDs := make([][]byte, initialRows)
			initPayloads := make([][]byte, initialRows)
			for i := 0; i < initialRows; i++ {
				id := fmt.Sprintf("init-%04d", i)
				vec := makeShiftedClusterVector6502(rng, centers[i%len(centers)], 1.0+rng.Float64(), 0.1)
				initIDs[i] = []byte(id)
				initPayloads[i] = marshalDurabilityDoc6502(t, "init", vec)
			}
			if _, err := col.InsertBatch(initIDs, initPayloads); err != nil {
				t.Fatalf("InsertBatch: %v", err)
			}
			if _, err := col.RebuildVectorIndex(def.Name); err != nil {
				t.Fatalf("RebuildVectorIndex: %v", err)
			}

			queryVecs := make([][]float32, len(centers))
			for i, c := range centers {
				queryVecs[i] = makeShiftedClusterVector6502(rng, c, 2.0, 0.05)
			}

			var (
				stopFlag       atomic.Bool
				errMu          sync.Mutex
				firstErr       error
				deletedIDsMu   sync.Mutex
				deletedIDs     = make(map[string]struct{})
				searchOps      atomic.Int64
				writeOps       atomic.Int64
				compactOps     atomic.Int64
				compactRetried atomic.Int64
			)
			recordErr := func(err error) {
				if err == nil {
					return
				}
				errMu.Lock()
				if firstErr == nil {
					firstErr = err
				}
				errMu.Unlock()
				stopFlag.Store(true)
			}

			var wg sync.WaitGroup

			// 2 writer goroutines: Insert, Update, and permanent Delete.
			for w := 0; w < 2; w++ {
				wg.Add(1)
				go func(worker int) {
					defer wg.Done()
					localRng := rand.New(rand.NewSource(int64(9000 + worker*131)))
					for step := 0; step < 60 && !stopFlag.Load(); step++ {
						switch step % 3 {
						case 0:
							id := fmt.Sprintf("dyn-%d-%04d", worker, step)
							vec := makeShiftedClusterVector6502(localRng, centers[step%len(centers)], 5.0+localRng.Float64()*5.0, 0.1)
							if _, err := col.Insert([]byte(id), marshalDurabilityDoc6502(t, "dyn", vec)); err != nil {
								recordErr(fmt.Errorf("writer %d Insert %s: %w", worker, id, err))
								return
							}
						case 1:
							// Update an init doc outside the permanent-delete range [0..19].
							targetIdx := 20 + ((worker*29 + step) % (initialRows - 20))
							id := fmt.Sprintf("init-%04d", targetIdx)
							vec := makeShiftedClusterVector6502(localRng, centers[(step+1)%len(centers)], 8.0+localRng.Float64()*4.0, 0.1)
							replacement := marshalDurabilityDoc6502(t, "upd", vec)
							if _, _, err := col.Update([]byte(id), func(_ []byte) ([]byte, bool, error) {
								return replacement, true, nil
							}); err != nil {
								recordErr(fmt.Errorf("writer %d Update %s: %w", worker, id, err))
								return
							}
						case 2:
							// Permanently delete disjoint init docs in [0..19].
							delIdx := worker*10 + (step / 3)
							if delIdx < (worker+1)*10 && delIdx < 20 {
								id := fmt.Sprintf("init-%04d", delIdx)
								if err := col.Delete([]byte(id)); err != nil {
									recordErr(fmt.Errorf("writer %d Delete %s: %w", worker, id, err))
									return
								}
								deletedIDsMu.Lock()
								deletedIDs[id] = struct{}{}
								deletedIDsMu.Unlock()
							}
						}
						writeOps.Add(1)
						time.Sleep(3 * time.Millisecond)
					}
				}(w)
			}

			// 4 concurrent reader goroutines rotating across all quantized codecs.
			for r := 0; r < 4; r++ {
				wg.Add(1)
				go func(reader int) {
					defer wg.Done()
					var buf VectorIndexSearchBuffer
					for step := 0; !stopFlag.Load() && step < 240; step++ {
						qDef := qDefs[(reader+step)%len(qDefs)]
						mode := VectorIndexQueryModeQuantizedRerank
						if step%5 == 0 {
							mode = VectorIndexQueryModeQuantizedOnly
						}
						opts := VectorIndexSearchOptions{
							IndexName:          def.Name,
							Query:              queryVecs[(reader+step)%len(queryVecs)],
							TopK:               topK,
							EfSearch:           efSearch,
							QueryMode:          mode,
							QuantizedIndexName: qDef.Name,
						}
						if mode == VectorIndexQueryModeQuantizedRerank {
							opts.QuantizedRerankCandidates = 32
						}
						resp, err := col.SearchVectorIndexWithBuffer(opts, &buf)
						if err != nil {
							recordErr(fmt.Errorf("reader %d q=%s mode=%s: %w", reader, qDef.Name, mode, err))
							return
						}
						if len(resp.Results) == 0 || len(resp.Results) > topK {
							recordErr(fmt.Errorf("reader %d q=%s mode=%s unexpected len=%d", reader, qDef.Name, mode, len(resp.Results)))
							return
						}
						for i, res := range resp.Results {
							if math.IsNaN(res.Score) || math.IsInf(res.Score, 0) {
								recordErr(fmt.Errorf("reader %d q=%s non-finite score %v", reader, qDef.Name, res.Score))
								return
							}
							if i > 0 && res.Score > resp.Results[i-1].Score+1e-9 {
								recordErr(fmt.Errorf("reader %d q=%s unsorted scores %v > %v", reader, qDef.Name, res.Score, resp.Results[i-1].Score))
								return
							}
						}
						searchOps.Add(1)
					}
				}(r)
			}

			// 1 compactor goroutine running CompactVectorIndex concurrently with readers & writers.
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < 6 && !stopFlag.Load(); i++ {
					time.Sleep(30 * time.Millisecond)
					if stopFlag.Load() {
						return
					}
					if _, err := col.CompactVectorIndex(context.Background(), def.Name); err != nil {
						// In command-WAL mode, RebuildVectorIndex intentionally rejects
						// publication with a retryable concurrent-modification error if an
						// intervening collection write advances the manifest during drain.
						if errors.Is(err, ErrConcurrentMutation) || strings.Contains(err.Error(), "concurrent schema modification detected") {
							compactRetried.Add(1)
							continue
						}
						recordErr(fmt.Errorf("compactor iter %d: %w", i, err))
						return
					}
					compactOps.Add(1)
				}
				stopFlag.Store(true)
			}()

			wg.Wait()
			if firstErr != nil {
				t.Fatalf("concurrent stress failed: %v", firstErr)
			}
			t.Logf("metric=%s concurrent ops: writes=%d searches=%d compacts=%d compact_retries=%d deleted=%d",
				metric, writeOps.Load(), searchOps.Load(), compactOps.Load(), compactRetried.Load(), len(deletedIDs))

			// Final quiesced compaction + verification across all codecs + close/reopen.
			finalStats, err := col.CompactVectorIndex(context.Background(), def.Name)
			if err != nil {
				t.Fatalf("final CompactVectorIndex: %v", err)
			}
			if finalStats.DeltaRowsAfter != 0 {
				t.Fatalf("final CompactVectorIndex DeltaRowsAfter=%d want 0", finalStats.DeltaRowsAfter)
			}

			checkNoDeleted := func(stage string, target *Collection) {
				t.Helper()
				for _, qDef := range qDefs {
					for qi, q := range queryVecs {
						var buf VectorIndexSearchBuffer
						resp, err := target.SearchVectorIndexWithBuffer(VectorIndexSearchOptions{
							IndexName:                 def.Name,
							Query:                     q,
							TopK:                      topK,
							EfSearch:                  efSearch,
							QueryMode:                 VectorIndexQueryModeQuantizedRerank,
							QuantizedIndexName:        qDef.Name,
							QuantizedRerankCandidates: 32,
						}, &buf)
						if err != nil {
							t.Fatalf("[%s] q=%s qi=%d: %v", stage, qDef.Name, qi, err)
						}
						for _, res := range resp.Results {
							if _, dead := deletedIDs[string(res.ID)]; dead {
								t.Fatalf("[%s] q=%s qi=%d resurrected permanently deleted doc %q", stage, qDef.Name, qi, string(res.ID))
							}
						}
					}
				}
			}
			checkNoDeleted("post_final_compact", col)

			if err := mgr.Close(); err != nil {
				t.Fatalf("mgr.Close: %v", err)
			}
			if err := db.Close(); err != nil {
				t.Fatalf("db.Close: %v", err)
			}
			closed = true

			db2, mgr2, col2 := reopenDurabilityMatrixCollection6502(t, dir)
			defer func() {
				_ = mgr2.Close()
				_ = db2.Close()
			}()
			checkNoDeleted("post_reopen", col2)
		})
	}
}

func TestSearchVectorIndexWithBufferQuantizedConcurrentCacheClose7046(t *testing.T) {
	const (
		dims        = 64
		initialRows = 64
		topK        = 8
		efSearch    = 32
	)
	qDefs := []QuantizedVectorIndexDefinition{
		{
			Name:    "q_scalar_u8",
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
	}

	rng := rand.New(rand.NewSource(7046))
	dir := t.TempDir()
	db, mgr, col, def := openDurabilityMatrixCollection6502(t, dir, VectorMetricCosine, dims, 2048, qDefs)
	defer func() {
		_ = mgr.Close()
		_ = db.Close()
	}()

	centers := make([][]float32, 4)
	for c := range centers {
		centers[c] = makeUnitCenter6502(rng, dims, c*16, c*16+16)
	}
	initIDs := make([][]byte, initialRows)
	initPayloads := make([][]byte, initialRows)
	for i := 0; i < initialRows; i++ {
		initIDs[i] = []byte(fmt.Sprintf("doc-%04d", i))
		vec := makeShiftedClusterVector6502(rng, centers[i%len(centers)], 1.0+rng.Float64(), 0.1)
		initPayloads[i] = marshalDurabilityDoc6502(t, "init", vec)
	}
	if _, err := col.InsertBatch(initIDs, initPayloads); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if _, err := col.RebuildVectorIndex(def.Name); err != nil {
		t.Fatalf("RebuildVectorIndex: %v", err)
	}
	queryVec := makeShiftedClusterVector6502(rng, centers[0], 2.0, 0.05)

	var (
		stopFlag atomic.Bool
		errMu    sync.Mutex
		firstErr error
		wg       sync.WaitGroup
	)
	recordErr := func(err error) {
		errMu.Lock()
		if firstErr == nil {
			firstErr = err
		}
		errMu.Unlock()
		stopFlag.Store(true)
	}

	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func(reader int) {
			defer wg.Done()
			var buf VectorIndexSearchBuffer
			for step := 0; !stopFlag.Load() && step < 250; step++ {
				mode := VectorIndexQueryModeQuantizedOnly
				rerank := 0
				if step%2 == 1 {
					mode = VectorIndexQueryModeQuantizedRerank
					rerank = 16
				}
				resp, err := col.SearchVectorIndexWithBuffer(VectorIndexSearchOptions{
					IndexName:                 def.Name,
					Query:                     queryVec,
					TopK:                      topK,
					EfSearch:                  efSearch,
					QueryMode:                 mode,
					QuantizedIndexName:        qDefs[0].Name,
					QuantizedRerankCandidates: rerank,
				}, &buf)
				if err != nil {
					recordErr(fmt.Errorf("reader %d step %d mode=%s: %w", reader, step, mode, err))
					return
				}
				if len(resp.Results) == 0 || len(resp.Results) > topK {
					recordErr(fmt.Errorf("reader %d step %d unexpected len=%d", reader, step, len(resp.Results)))
					return
				}
			}
		}(r)
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 40 && !stopFlag.Load(); i++ {
			if err := col.CloseVectorIndexPreparedSearchCache(); err != nil {
				recordErr(fmt.Errorf("CloseVectorIndexPreparedSearchCache iter %d: %w", i, err))
				return
			}
		}
		stopFlag.Store(true)
	}()

	wg.Wait()
	if firstErr != nil {
		t.Fatalf("concurrent quantized search + cache close failed: %v", firstErr)
	}
	if err := col.CloseVectorIndexPreparedSearchCache(); err != nil {
		t.Fatalf("final CloseVectorIndexPreparedSearchCache: %v", err)
	}
	if snap := col.collectionVectorIndexPreparedSearchCacheSnapshot(); snap.Entries != 0 || snap.ActiveHandles != 0 {
		t.Fatalf("cache snapshot after final close=%+v want zero entries and handles", snap)
	}
}

func TestVectorQuantizedOnlineSnapshotStaleBaseGeneration7088(t *testing.T) {
	const (
		dims        = 64
		initialRows = 48
		topK        = 8
		efSearch    = 32
	)
	qDefs := []QuantizedVectorIndexDefinition{
		{
			Name:    "q_float16",
			Codec:   QuantizedVectorCodecFloat16,
			Version: 1,
		},
	}

	rng := rand.New(rand.NewSource(7088))
	dir := t.TempDir()
	db, mgr, col, def := openDurabilityMatrixCollection6502(t, dir, VectorMetricInnerProduct, dims, 2048, qDefs)
	defer func() {
		_ = mgr.Close()
		_ = db.Close()
	}()

	centers := make([][]float32, 4)
	for c := range centers {
		centers[c] = makeUnitCenter6502(rng, dims, c*16, c*16+16)
	}
	initIDs := make([][]byte, initialRows)
	initPayloads := make([][]byte, initialRows)
	for i := 0; i < initialRows; i++ {
		initIDs[i] = []byte(fmt.Sprintf("init-%04d", i))
		vec := makeShiftedClusterVector6502(rng, centers[i%len(centers)], 5.0+rng.Float64()*5.0, 0.1)
		initPayloads[i] = marshalDurabilityDoc6502(t, "init", vec)
	}
	if _, err := col.InsertBatch(initIDs, initPayloads); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if _, err := col.RebuildVectorIndex(def.Name); err != nil {
		t.Fatalf("initial RebuildVectorIndex: %v", err)
	}

	// Mutate after rebuild so the online delta state hydrates at base generation G1.
	deltaVec1 := makeShiftedClusterVector6502(rng, centers[0], 6.0, 0.1)
	if _, err := col.Insert([]byte("delta-1"), marshalDurabilityDoc6502(t, "dyn", deltaVec1)); err != nil {
		t.Fatalf("Insert delta-1: %v", err)
	}
	queryVec := makeShiftedClusterVector6502(rng, centers[0], 2.0, 0.05)
	var buf VectorIndexSearchBuffer
	if _, err := col.SearchVectorIndexWithBuffer(VectorIndexSearchOptions{
		IndexName:                 def.Name,
		Query:                     queryVec,
		TopK:                      topK,
		EfSearch:                  efSearch,
		QueryMode:                 VectorIndexQueryModeQuantizedRerank,
		QuantizedIndexName:        qDefs[0].Name,
		QuantizedRerankCandidates: 32,
	}, &buf); err != nil {
		t.Fatalf("initial online quantized_rerank search: %v", err)
	}

	snap1, _, err := col.onlineVectorSnapshot(def.Name)
	if err != nil {
		t.Fatalf("onlineVectorSnapshot(G1): %v", err)
	}
	if snap1 == nil || snap1.baseGraphGeneration == 0 {
		t.Fatalf("expected hydrated online snapshot at G1, got %+v", snap1)
	}
	gen1 := snap1.baseGraphGeneration

	// Simulate the race window in RebuildVectorIndex where the new base graph
	// generation G2 is committed to the manifest before invalidateOnlineVectorStates()
	// runs, and a concurrent writer immediately introduces an online delta while
	// the cached base quantized view is evicted/cold.
	if _, err := col.rebuildVectorIndexWithCommandWALIntent(def.Name, nil); err != nil {
		t.Fatalf("rebuildVectorIndexWithCommandWALIntent(G2): %v", err)
	}
	deltaVec2 := makeShiftedClusterVector6502(rng, centers[1], 7.0, 0.1)
	if _, err := col.Insert([]byte("delta-2"), marshalDurabilityDoc6502(t, "dyn", deltaVec2)); err != nil {
		t.Fatalf("Insert delta-2: %v", err)
	}
	if cs := col.getOnlineVectorCollectionState(); cs != nil {
		cs.mu.RLock()
		st := cs.indexes[def.Name]
		cs.mu.RUnlock()
		if st != nil {
			_ = st.closeBaseQuantizedView()
		}
	}

	// Search must detect that status.BaseGraphGeneration advanced from G1 to G2,
	// rehydrate the online snapshot, and succeed instead of exhausting base-gen retries.
	resp, err := col.SearchVectorIndexWithBuffer(VectorIndexSearchOptions{
		IndexName:                 def.Name,
		Query:                     queryVec,
		TopK:                      topK,
		EfSearch:                  efSearch,
		QueryMode:                 VectorIndexQueryModeQuantizedRerank,
		QuantizedIndexName:        qDefs[0].Name,
		QuantizedRerankCandidates: 32,
	}, &buf)
	if err != nil {
		t.Fatalf("quantized_rerank search across un-invalidated base generation advance: %v", err)
	}
	if len(resp.Results) == 0 || len(resp.Results) > topK {
		t.Fatalf("unexpected result len=%d", len(resp.Results))
	}
	if resp.Status.BaseGraphGeneration <= gen1 {
		t.Fatalf("expected BaseGraphGeneration > %d after rehydration, got %d", gen1, resp.Status.BaseGraphGeneration)
	}
}
