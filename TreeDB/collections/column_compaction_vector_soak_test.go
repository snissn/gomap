package collections

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
)

const (
	vectorCompactionSoakCollectionName = "docs"
	vectorCompactionSoakVectorIndex    = "embedding_graph"
	vectorCompactionSoakQuantizedIndex = "embedding_u8"
	vectorCompactionSoakDimensions     = 16
)

func openVectorCompactionSoakDB(tb testing.TB, profile treedb.Profile, dir string) (*backenddb.DB, func() error) {
	tb.Helper()
	opts := treedb.OptionsFor(profile, dir)
	opts.BackgroundIndexVacuumInterval = -1
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		tb.Fatalf("OpenBackendWithCachedLeafLog(%s): %v", profile, err)
	}
	return d, cleanup
}

func createVectorCompactionSoakCollection(tb testing.TB, mgr *CollectionManager, name string, dim int) *Collection {
	tb.Helper()
	meta := &CollectionMeta{
		Name: name,
		Options: CollectionOptions{
			ColumnStore: &ColumnStoreConfig{
				Enabled:                 true,
				RetainedPayload:         ColumnRetainedPayloadNonColumn,
				RetainedPayloadEncoding: ColumnRetainedPayloadEncodingJSON,
				Columns: []ColumnStoreColumn{
					{
						Name:       "embedding",
						Path:       "embedding",
						ValueType:  ColumnStoreValueFloat32Vector,
						VectorDims: dim,
						Owner:      TypedStorageOwnerColumnPart,
					},
					{
						Name:      "seq",
						Path:      "seq",
						ValueType: ColumnStoreValueInt64,
						Owner:     TypedStorageOwnerColumnPart,
					},
				},
			},
		},
		Indexes: []IndexDefinition{
			{
				Name:      "by_category",
				Field:     "category",
				ValueType: IndexValueString,
			},
		},
		TextIndexes: []TextIndexDefinition{
			{
				Name:   "body_text",
				Fields: []TextIndexField{{Field: "body"}},
			},
		},
		VectorIndexes: []VectorIndexDefinition{
			{
				Name:           vectorCompactionSoakVectorIndex,
				Field:          "embedding",
				Metric:         VectorMetricCosine,
				Dimensions:     dim,
				M:              8,
				EfConstruction: 32,
				EfSearch:       32,
				Strategy:       VectorIndexStrategyColumnGraph,
				QuantizedIndexes: []QuantizedVectorIndexDefinition{
					{
						Name:    vectorCompactionSoakQuantizedIndex,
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
				},
			},
		},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		tb.Fatalf("CreateCollection(%s): %v", name, err)
	}
	col, err := mgr.OpenCollection(name)
	if err != nil {
		tb.Fatalf("OpenCollection(%s): %v", name, err)
	}
	return col
}

func makeVectorCompactionSoakVector(seed int, dim int) []float32 {
	vec := make([]float32, dim)
	var normSq float64
	for d := 0; d < dim; d++ {
		angle := float64(seed+1)*0.37 + float64(d+1)*0.71
		v := math.Sin(angle) + 0.5*math.Cos(angle*1.7+float64(seed%11)*0.23)
		vec[d] = float32(v)
		normSq += v * v
	}
	inv := float32(1.0 / math.Sqrt(normSq))
	for d := range vec {
		vec[d] *= inv
	}
	return vec
}

func makeVectorCompactionSoakDoc(tb testing.TB, id string, seed int, seq int64, category string, dim int) ([]byte, []float32) {
	tb.Helper()
	vec := makeVectorCompactionSoakVector(seed, dim)
	payload := map[string]any{
		"category":  category,
		"seq":       seq,
		"body":      fmt.Sprintf("treedb typed storage document %s category %s sequence %d", id, category, seq),
		"embedding": vec,
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		tb.Fatalf("marshal soak doc %s: %v", id, err)
	}
	return raw, vec
}

func countColumnAssetTCASegments(tb testing.TB, columnAssetRoot string) (count int, totalBytes int64) {
	tb.Helper()
	if _, err := os.Stat(columnAssetRoot); os.IsNotExist(err) {
		return 0, 0
	}
	err := filepath.WalkDir(columnAssetRoot, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		if strings.HasSuffix(d.Name(), ".tca") {
			count++
		}
		totalBytes += info.Size()
		return nil
	})
	if err != nil {
		tb.Fatalf("walk %s: %v", columnAssetRoot, err)
	}
	return count, totalBytes
}

func dirBreakdownString(tb testing.TB, dir string) string {
	tb.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err.Error()
	}
	parts := make([]string, 0, len(entries))
	for _, entry := range entries {
		p := filepath.Join(dir, entry.Name())
		var sz int64
		if entry.IsDir() {
			sz = dirTotalFileBytes(tb, p)
		} else if info, err := entry.Info(); err == nil {
			sz = info.Size()
		}
		parts = append(parts, fmt.Sprintf("%s=%d", entry.Name(), sz))
	}
	return strings.Join(parts, " ")
}

func dirTotalFileBytesIfExists(tb testing.TB, dir string) int64 {
	tb.Helper()
	if _, err := os.Stat(dir); os.IsNotExist(err) {
		return 0
	}
	return dirTotalFileBytes(tb, dir)
}

func dirTotalFileBytes(tb testing.TB, dir string) int64 {
	tb.Helper()
	var total int64
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		total += info.Size()
		return nil
	})
	if err != nil {
		tb.Fatalf("walk %s: %v", dir, err)
	}
	return total
}

func countActiveAndOrphanGraphSegments(tb testing.TB, col *Collection, indexName string) (manifestGraphRecords int, manifestStateRecords int, liveSegmentFiles int, reclaimableSegments int) {
	tb.Helper()
	snap := col.db.AcquireSnapshot()
	if snap == nil {
		tb.Fatalf("AcquireSnapshot returned nil")
	}
	defer func() { _ = snap.Close() }()
	catalog, err := loadCollectionCatalog(snap, col.currentMeta().Name)
	if err != nil || catalog == nil {
		tb.Fatalf("loadCollectionCatalog: catalog=%v err=%v", catalog, err)
	}
	cfg := catalog.meta.Options.ColumnStore
	if cfg == nil || !cfg.Enabled || cfg.ActiveManifest == nil {
		return 0, 0, 0, 0
	}
	rootName := collectionColumnManifestRootName(catalog.meta.Name)
	if cfg.ManifestRoot != nil && cfg.ManifestRoot.Name != "" {
		rootName = cfg.ManifestRoot.Name
	}
	baseRoot := catalog.rootID(rootName)
	records, err := loadColumnManifestRecordsFromRoot(snap, baseRoot)
	if err != nil {
		tb.Fatalf("loadColumnManifestRecordsFromRoot: %v", err)
	}
	liveFiles := make(map[uint32]struct{})
	for _, rec := range records {
		switch {
		case bytesHasPrefix(rec.key, columnManifestVectorGraphRecordPrefixBytes):
			manifestGraphRecords++
			graph, err := decodeColumnVectorGraphManifestRecord(rec.value)
			if err != nil {
				tb.Fatalf("decode graph record: %v", err)
			}
			refs, err := columnVectorGraphManifestAssetRefsForScan(graph, cfg.ActiveManifest.Generation, cfg.AssetManager.Namespace)
			if err != nil {
				tb.Fatalf("graph refs: %v", err)
			}
			for _, ref := range refs {
				if ref.FileID != 0 {
					liveFiles[ref.FileID] = struct{}{}
				}
			}
		case bytesHasPrefix(rec.key, columnVectorIndexStateRecordPrefixBytes):
			manifestStateRecords++
			state, err := decodeColumnVectorIndexStateRecord(rec.value)
			if err != nil {
				tb.Fatalf("decode state record: %v", err)
			}
			refs, err := columnVectorIndexStateManifestAssetRefsForScan(state, cfg.ActiveManifest.Generation, cfg.AssetManager.Namespace)
			if err != nil {
				tb.Fatalf("state refs: %v", err)
			}
			for _, ref := range refs {
				if ref.FileID != 0 {
					liveFiles[ref.FileID] = struct{}{}
				}
			}
		}
	}
	gcPlan, err := col.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{DryRun: true})
	if err != nil {
		tb.Fatalf("ColumnAssetGC dry-run: %v", err)
	}
	return manifestGraphRecords, manifestStateRecords, len(liveFiles), gcPlan.SegmentsEligible
}

func bytesHasPrefix(s, prefix []byte) bool {
	if len(s) < len(prefix) {
		return false
	}
	for i := range prefix {
		if s[i] != prefix[i] {
			return false
		}
	}
	return true
}

func verifyVectorSearchLoadedAndAccurate(tb testing.TB, col *Collection, probeID string, probeVec []float32) {
	tb.Helper()
	status, err := col.VectorIndexStatus(vectorCompactionSoakVectorIndex)
	if err != nil {
		tb.Fatalf("VectorIndexStatus: %v", err)
	}
	if !status.Loaded || status.RebuildNeeded {
		tb.Fatalf("vector index not loaded after compaction (serving continuity broken): %+v", status)
	}
	exactResp, err := col.SearchVectorIndex(VectorIndexSearchOptions{
		IndexName: vectorCompactionSoakVectorIndex,
		Query:     probeVec,
		QueryMode: VectorIndexQueryModeExact,
		TopK:      5,
		EfSearch:  64,
	})
	if err != nil {
		tb.Fatalf("SearchVectorIndex(exact): %v", err)
	}
	if len(exactResp.Results) == 0 || string(exactResp.Results[0].ID) != probeID {
		got := ""
		if len(exactResp.Results) > 0 {
			got = string(exactResp.Results[0].ID)
		}
		tb.Fatalf("SearchVectorIndex(exact) top-1=%q want %q (results=%d)", got, probeID, len(exactResp.Results))
	}
	quantResp, err := col.SearchVectorIndex(VectorIndexSearchOptions{
		IndexName:                 vectorCompactionSoakVectorIndex,
		Query:                     probeVec,
		QueryMode:                 VectorIndexQueryModeQuantizedRerank,
		QuantizedIndexName:        vectorCompactionSoakQuantizedIndex,
		QuantizedRerankCandidates: 32,
		TopK:                      5,
		EfSearch:                  64,
	})
	if err != nil {
		tb.Fatalf("SearchVectorIndex(quantized_rerank): %v", err)
	}
	if len(quantResp.Results) == 0 || string(quantResp.Results[0].ID) != probeID {
		got := ""
		if len(quantResp.Results) > 0 {
			got = string(quantResp.Results[0].ID)
		}
		tb.Fatalf("SearchVectorIndex(quantized_rerank) top-1=%q want %q (results=%d)", got, probeID, len(quantResp.Results))
	}
}

func TestColumnStoreCompact_WithVectorGraph_200BatchSoak(t *testing.T) {
	if !rootpublication.StableRelativeNamespaceSupported() {
		t.Skip("destructive column-asset GC requires stable relative namespace support")
	}

	const (
		totalBatches = 200
		docsPerBatch = 5
		churnEvery   = 40 // 5 churn cycles across 200 batches
	)

	profile := treedb.ProfileCommandWALDurable
	dir := t.TempDir()
	d, closeDB := openVectorCompactionSoakDB(t, profile, dir)
	mgr := NewCollectionManager(d)
	col := createVectorCompactionSoakCollection(t, mgr, vectorCompactionSoakCollectionName, vectorCompactionSoakDimensions)

	type liveDoc struct {
		id       string
		seed     int
		seq      int64
		category string
		vec      []float32
		raw      []byte
	}
	live := make(map[string]liveDoc, totalBatches*docsPerBatch)
	var liveOrder []string

	compactOpts := CompactStorageOptions{
		LeafPackMinExpectedReclaimBytes:    64 << 10,
		LeafPackMinExpectedReclaimRatioPPM: 250_000,
	}

	nextSeed := 1
	for batch := 1; batch <= totalBatches; batch++ {
		ids := make([][]byte, docsPerBatch)
		docs := make([][]byte, docsPerBatch)
		for i := 0; i < docsPerBatch; i++ {
			id := fmt.Sprintf("doc-%04d-%02d", batch, i)
			cat := fmt.Sprintf("cat-%02d", (batch+i)%8)
			seed := nextSeed
			nextSeed++
			raw, vec := makeVectorCompactionSoakDoc(t, id, seed, int64(batch), cat, vectorCompactionSoakDimensions)
			ids[i] = []byte(id)
			docs[i] = raw
			live[id] = liveDoc{id: id, seed: seed, seq: int64(batch), category: cat, vec: vec, raw: raw}
			liveOrder = append(liveOrder, id)
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			_ = closeDB()
			t.Fatalf("InsertBatch %d: %v", batch, err)
		}
		if err := col.Flush(); err != nil {
			_ = closeDB()
			t.Fatalf("Flush batch %d: %v", batch, err)
		}

		// Cycles 1-2 (batches 1..80) stay pure insert-only so CompactStorage exercises
		// MergeInsertOnlyParts; cycles 3-5 (batches 81..200) perform Updates & Deletes
		// so CompactStorage exercises full mutation-part compaction as well.
		if batch > 80 && batch%20 == 0 {
			updID := fmt.Sprintf("doc-%04d-00", batch-10)
			if cur, ok := live[updID]; ok {
				newSeed := nextSeed
				nextSeed++
				newRaw, newVec := makeVectorCompactionSoakDoc(t, updID, newSeed, cur.seq+1000, "cat-updated", vectorCompactionSoakDimensions)
				if _, err := col.UpdateBatch([]UpdateBatchItem{{
					DocumentID: []byte(updID),
					Update: func([]byte) ([]byte, bool, error) {
						return newRaw, true, nil
					},
				}}); err != nil {
					_ = closeDB()
					t.Fatalf("UpdateBatch %s: %v", updID, err)
				}
				cur.seed = newSeed
				cur.seq += 1000
				cur.category = "cat-updated"
				cur.vec = newVec
				cur.raw = newRaw
				live[updID] = cur
			}
			delID := fmt.Sprintf("doc-%04d-01", batch-10)
			if _, ok := live[delID]; ok {
				if _, err := col.DeleteBatch([][]byte{[]byte(delID)}); err != nil {
					_ = closeDB()
					t.Fatalf("DeleteBatch %s: %v", delID, err)
				}
				delete(live, delID)
			}
		}

		if batch%churnEvery == 0 {
			// Rebuild vector index first so CompactStorage encounters a live loaded
			// column_graph index + fragmented parts (and across 5 cycles, multi-gen
			// HNSW segments that must be collapsed to <= 1 generation on disk).
			if _, err := col.RebuildVectorIndex(vectorCompactionSoakVectorIndex); err != nil {
				_ = closeDB()
				t.Fatalf("RebuildVectorIndex at batch %d: %v", batch, err)
			}
			// Warm prepared search cache before CompactStorage so mmap-pin release
			// is exercised on every churn cycle.
			probe := live[fmt.Sprintf("doc-%04d-02", batch)]
			verifyVectorSearchLoadedAndAccurate(t, col, probe.id, probe.vec)

			cs, err := col.CompactStorage(context.Background(), compactOpts)
			if err != nil {
				_ = closeDB()
				t.Fatalf("CompactStorage at batch %d: %v", batch, err)
			}
			ts := cs.TypedStorage[vectorCompactionSoakCollectionName]
			if !ts.PartsCompacted || ts.VectorIndexesRebuilt != 1 || ts.LivePartsAfter != 1 || ts.MutationPartsAfter != 0 {
				_ = closeDB()
				t.Fatalf("batch %d: expected part compaction + vector rebuild continuity, got %+v", batch, ts)
			}
			if err := d.Checkpoint(); err != nil {
				_ = closeDB()
				t.Fatalf("Checkpoint at batch %d: %v", batch, err)
			}

			// Serving continuity: vector search must remain loaded and accurate
			// IMMEDIATELY after CompactStorage without requiring a manual rebuild.
			verifyVectorSearchLoadedAndAccurate(t, col, probe.id, probe.vec)

			tcaCount, _ := countColumnAssetTCASegments(t, d.ColumnAssetRootDir())
			if tcaCount > 16 {
				_ = closeDB()
				t.Fatalf("batch %d: .tca segment count=%d > 16", batch, tcaCount)
			}
			graphRecs, stateRecs, _, reclaimable := countActiveAndOrphanGraphSegments(t, col, vectorCompactionSoakVectorIndex)
			if graphRecs > 1 || stateRecs > 1 || reclaimable != 0 {
				_ = closeDB()
				t.Fatalf("batch %d: graphRecs=%d stateRecs=%d reclaimableSegments=%d want <=1, <=1, 0",
					batch, graphRecs, stateRecs, reclaimable)
			}
		}
	}

	// Build a fresh 1-generation steady-state reference DB containing the exact same
	// final live documents so we can assert strict storage bloat bounds.
	freshDir := t.TempDir()
	freshDB, closeFresh := openVectorCompactionSoakDB(t, profile, freshDir)
	freshMgr := NewCollectionManager(freshDB)
	freshCol := createVectorCompactionSoakCollection(t, freshMgr, vectorCompactionSoakCollectionName, vectorCompactionSoakDimensions)
	freshIDs := make([][]byte, 0, len(live))
	freshDocs := make([][]byte, 0, len(live))
	for _, id := range liveOrder {
		doc, ok := live[id]
		if !ok {
			continue
		}
		freshIDs = append(freshIDs, []byte(doc.id))
		freshDocs = append(freshDocs, doc.raw)
	}
	if _, err := freshCol.InsertBatch(freshIDs, freshDocs); err != nil {
		_ = closeFresh()
		_ = closeDB()
		t.Fatalf("fresh InsertBatch: %v", err)
	}
	if _, err := freshCol.RebuildVectorIndex(vectorCompactionSoakVectorIndex); err != nil {
		_ = closeFresh()
		_ = closeDB()
		t.Fatalf("fresh RebuildVectorIndex: %v", err)
	}
	if _, err := freshCol.CompactStorage(context.Background(), compactOpts); err != nil {
		_ = closeFresh()
		_ = closeDB()
		t.Fatalf("fresh CompactStorage: %v", err)
	}
	if err := freshDB.Checkpoint(); err != nil {
		_ = closeFresh()
		_ = closeDB()
		t.Fatalf("fresh Checkpoint: %v", err)
	}
	freshTCACount, freshColAssetBytes := countColumnAssetTCASegments(t, freshDB.ColumnAssetRootDir())
	freshTotalBytes := dirTotalFileBytes(t, freshDir)
	freshBreakdown := dirBreakdownString(t, freshDir)
	if err := closeFresh(); err != nil {
		_ = closeDB()
		t.Fatalf("closeFresh: %v", err)
	}

	soakTCACount, soakColAssetBytes := countColumnAssetTCASegments(t, d.ColumnAssetRootDir())
	soakTotalBytes := dirTotalFileBytes(t, dir)
	soakBreakdown := dirBreakdownString(t, dir)
	t.Logf("200-batch soak footprint: tca=%d (fresh=%d) column-assets=%d (fresh=%d, ratio=%.2fx) total=%d (fresh=%d, ratio=%.2fx)\n  soak:  %s\n  fresh: %s",
		soakTCACount, freshTCACount,
		soakColAssetBytes, freshColAssetBytes, float64(soakColAssetBytes)/float64(freshColAssetBytes),
		soakTotalBytes, freshTotalBytes, float64(soakTotalBytes)/float64(freshTotalBytes),
		soakBreakdown, freshBreakdown)

	if soakTCACount == 0 || soakTCACount > 16 {
		_ = closeDB()
		t.Fatalf("final .tca segment count=%d want in [1, 16]", soakTCACount)
	}
	if freshColAssetBytes == 0 {
		_ = closeDB()
		t.Fatalf("fresh column-assets/ size unexpectedly 0 (root=%s)", freshDB.ColumnAssetRootDir())
	}
	if maxColAssetBytes := (freshColAssetBytes * 13) / 10; soakColAssetBytes > maxColAssetBytes {
		_ = closeDB()
		t.Fatalf("column-assets/ size=%d > 1.3x steady-state=%d (fresh=%d)", soakColAssetBytes, maxColAssetBytes, freshColAssetBytes)
	}
	if runtime.GOOS != "windows" {
		leafPackSupported := rootpublication.StableRelativeNamespaceSupported() && rootpublication.StableCrossParentMoveNoReplaceSupported()
		if leafPackSupported {
			if maxTotalBytes := (freshTotalBytes * 15) / 10; soakTotalBytes > maxTotalBytes {
				_ = closeDB()
				t.Fatalf("total DB dir size=%d > 1.5x steady-state=%d (fresh=%d)", soakTotalBytes, maxTotalBytes, freshTotalBytes)
			}
		} else {
			// On platforms without atomic no-replace cross-parent rename (e.g. macOS),
			// outer-leaf value-log packing is unsupported; verify the entire rest of the
			// DB directory (column_assets + index.db + value_vlog + wal) stays <= 1.5x.
			soakExclLeaf := soakTotalBytes - dirTotalFileBytesIfExists(t, filepath.Join(dir, "leaf_vlog"))
			freshExclLeaf := freshTotalBytes - dirTotalFileBytesIfExists(t, filepath.Join(freshDir, "leaf_vlog"))
			if maxExclLeaf := (freshExclLeaf * 15) / 10; soakExclLeaf > maxExclLeaf {
				_ = closeDB()
				t.Fatalf("total DB dir (excluding unsupported leaf_vlog pack) size=%d > 1.5x steady-state=%d (fresh=%d)",
					soakExclLeaf, maxExclLeaf, freshExclLeaf)
			}
		}
	}

	// Verify point lookup + scalar index + vector search before close.
	probeUpdated := live["doc-0170-00"]
	probeLatest := live["doc-0200-02"]
	verifyVectorSearchLoadedAndAccurate(t, col, probeUpdated.id, probeUpdated.vec)
	verifyVectorSearchLoadedAndAccurate(t, col, probeLatest.id, probeLatest.vec)
	gotRaw, err := col.Get([]byte(probeUpdated.id))
	if err != nil || len(gotRaw) == 0 {
		_ = closeDB()
		t.Fatalf("Get(%s): len=%d err=%v", probeUpdated.id, len(gotRaw), err)
	}
	catIDs, err := col.FindByIndex("by_category", "cat-updated")
	if err != nil || len(catIDs) == 0 {
		_ = closeDB()
		t.Fatalf("FindByIndex(cat-updated): count=%d err=%v", len(catIDs), err)
	}

	if err := closeDB(); err != nil {
		t.Fatalf("closeDB: %v", err)
	}

	// Reopen and verify vector search (exact & quantized_rerank) + Get stay intact.
	reopenedDB, closeReopened := openVectorCompactionSoakDB(t, profile, dir)
	defer func() { _ = closeReopened() }()
	reopenedMgr := NewCollectionManager(reopenedDB)
	reopenedCol, err := reopenedMgr.OpenCollection(vectorCompactionSoakCollectionName)
	if err != nil {
		t.Fatalf("reopen OpenCollection: %v", err)
	}
	verifyVectorSearchLoadedAndAccurate(t, reopenedCol, probeUpdated.id, probeUpdated.vec)
	verifyVectorSearchLoadedAndAccurate(t, reopenedCol, probeLatest.id, probeLatest.vec)
	reopenRaw, err := reopenedCol.Get([]byte(probeUpdated.id))
	if err != nil || len(reopenRaw) == 0 {
		t.Fatalf("reopen Get(%s): len=%d err=%v", probeUpdated.id, len(reopenRaw), err)
	}
}

func TestColumnStoreCompact_WithVectorGraph_AllRowsDeleted(t *testing.T) {
	if !rootpublication.StableRelativeNamespaceSupported() {
		t.Skip("destructive column-asset GC requires stable relative namespace support")
	}

	for _, viaCompactStorage := range []bool{false, true} {
		name := "direct_compact_and_gc"
		if viaCompactStorage {
			name = "via_compact_storage"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			d, closeDB := openVectorCompactionSoakDB(t, treedb.ProfileCommandWALDurable, dir)
			mgr := NewCollectionManager(d)
			col := createVectorCompactionSoakCollection(t, mgr, vectorCompactionSoakCollectionName, vectorCompactionSoakDimensions)

			const count = 24
			ids := make([][]byte, count)
			docs := make([][]byte, count)
			for i := 0; i < count; i++ {
				id := fmt.Sprintf("del-%03d", i)
				raw, _ := makeVectorCompactionSoakDoc(t, id, i+1, int64(i+1), "ephemeral", vectorCompactionSoakDimensions)
				ids[i] = []byte(id)
				docs[i] = raw
			}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				_ = closeDB()
				t.Fatalf("InsertBatch: %v", err)
			}
			if _, err := col.RebuildVectorIndex(vectorCompactionSoakVectorIndex); err != nil {
				_ = closeDB()
				t.Fatalf("RebuildVectorIndex: %v", err)
			}
			// Warm prepared search cache before deleting all rows.
			probeVec := makeVectorCompactionSoakVector(1, vectorCompactionSoakDimensions)
			verifyVectorSearchLoadedAndAccurate(t, col, "del-000", probeVec)

			if deleted, err := col.DeleteBatch(ids); err != nil || deleted != count {
				_ = closeDB()
				t.Fatalf("DeleteBatch: deleted=%d err=%v", deleted, err)
			}

			if viaCompactStorage {
				if _, err := col.CompactStorage(context.Background(), CompactStorageOptions{}); err != nil {
					_ = closeDB()
					t.Fatalf("CompactStorage all rows deleted: %v", err)
				}
			} else {
				stats, err := col.ColumnStoreCompact(context.Background(), ColumnStoreCompactOptions{})
				if err != nil {
					_ = closeDB()
					t.Fatalf("ColumnStoreCompact all rows deleted: %v", err)
				}
				if !stats.Compacted || stats.RowsCompacted != 0 || len(stats.SupersededRefs) == 0 {
					_ = closeDB()
					t.Fatalf("unexpected all-deleted ColumnStoreCompact stats: %+v", stats)
				}
				if err := col.AdvanceColumnAssetDurableFallback(context.Background()); err != nil {
					_ = closeDB()
					t.Fatalf("AdvanceColumnAssetDurableFallback: %v", err)
				}
				gcStats, err := col.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{CandidateRefs: stats.SupersededRefs})
				if err != nil {
					_ = closeDB()
					t.Fatalf("ColumnAssetGC: %v", err)
				}
				if gcStats.SegmentsDeleted == 0 {
					_ = closeDB()
					t.Fatalf("expected GC to reclaim all superseded segments after deleting all rows, got %+v", gcStats)
				}
			}

			graphRecs, stateRecs, liveGraphFiles, reclaimable := countActiveAndOrphanGraphSegments(t, col, vectorCompactionSoakVectorIndex)
			if graphRecs != 0 || stateRecs != 0 || liveGraphFiles != 0 || reclaimable != 0 {
				_ = closeDB()
				t.Fatalf("all rows deleted left stale graph state: graphRecs=%d stateRecs=%d liveGraphFiles=%d reclaimable=%d",
					graphRecs, stateRecs, liveGraphFiles, reclaimable)
			}
			tcaCount, _ := countColumnAssetTCASegments(t, d.ColumnAssetRootDir())
			if tcaCount != 0 {
				_ = closeDB()
				t.Fatalf("expected 0 .tca segments after deleting all rows and GC, got %d", tcaCount)
			}
			if err := closeDB(); err != nil {
				t.Fatalf("closeDB: %v", err)
			}

			// Verify clean reopen on empty compacted collection.
			reopenedDB, closeReopened := openVectorCompactionSoakDB(t, treedb.ProfileCommandWALDurable, dir)
			defer func() { _ = closeReopened() }()
			reopenedMgr := NewCollectionManager(reopenedDB)
			reopenedCol, err := reopenedMgr.OpenCollection(vectorCompactionSoakCollectionName)
			if err != nil {
				t.Fatalf("reopen OpenCollection: %v", err)
			}
			doc, err := reopenedCol.Get([]byte("del-000"))
			if err != nil || len(doc) != 0 {
				t.Fatalf("reopen Get(del-000): len=%d err=%v", len(doc), err)
			}
			status, err := reopenedCol.VectorIndexStatus(vectorCompactionSoakVectorIndex)
			if err != nil {
				t.Fatalf("reopen VectorIndexStatus: %v", err)
			}
			if status.Loaded {
				t.Fatalf("expected vector index not loaded on empty invalidated manifest, got %+v", status)
			}
		})
	}
}

func TestCompactStoragePlan_ColumnAssetDebtConvergesToZero(t *testing.T) {
	if !rootpublication.StableRelativeNamespaceSupported() {
		t.Skip("destructive column-asset GC requires stable relative namespace support")
	}

	planOpts := CompactStorageOptions{
		LeafPackMinExpectedReclaimBytes:    64 << 10,
		LeafPackMinExpectedReclaimRatioPPM: 250_000,
	}

	t.Run("fragmented_insert_only_parts", func(t *testing.T) {
		dir := t.TempDir()
		d, closeDB := openVectorCompactionSoakDB(t, treedb.ProfileCommandWALDurable, dir)
		defer func() { _ = closeDB() }()
		mgr := NewCollectionManager(d)
		col := createVectorCompactionSoakCollection(t, mgr, vectorCompactionSoakCollectionName, vectorCompactionSoakDimensions)

		// Insert 24 small flushed batches (> default threshold 16) so typed-storage parts are fragmented.
		for b := 0; b < 24; b++ {
			id := fmt.Sprintf("frag-%03d", b)
			raw, _ := makeVectorCompactionSoakDoc(t, id, b+1, int64(b+1), "frag", vectorCompactionSoakDimensions)
			if _, err := col.InsertBatch([][]byte{[]byte(id)}, [][]byte{raw}); err != nil {
				t.Fatalf("InsertBatch %d: %v", b, err)
			}
			if err := col.Flush(); err != nil {
				t.Fatalf("Flush %d: %v", b, err)
			}
		}

		planBefore, err := col.CompactStoragePlan(context.Background(), planOpts)
		if err != nil {
			t.Fatalf("CompactStoragePlan before: %v", err)
		}
		tsBefore := planBefore.TypedStorage[vectorCompactionSoakCollectionName]
		if !planBefore.HasDebt() || !tsBefore.HasDebt() || !tsBefore.PartCompactionNeeded || tsBefore.LivePartsBefore <= DefaultTypedStorageCompactPartThreshold {
			t.Fatalf("expected typed-storage part compaction debt for 24 fragmented parts, got plan=%+v ts=%+v", planBefore, tsBefore)
		}

		compactStats, err := col.CompactStorage(context.Background(), planOpts)
		if err != nil {
			t.Fatalf("CompactStorage: %v", err)
		}
		tsCompact := compactStats.TypedStorage[vectorCompactionSoakCollectionName]
		if !tsCompact.PartsCompacted || tsCompact.LivePartsAfter > DefaultTypedStorageCompactPartThreshold || tsCompact.HasDebt() {
			t.Fatalf("expected CompactStorage to clear typed-storage part debt, got %+v", tsCompact)
		}
		planAfter, err := col.CompactStoragePlan(context.Background(), planOpts)
		if err != nil {
			t.Fatalf("CompactStoragePlan after: %v", err)
		}
		assertCompactStorageDebtCleared(t, planAfter, vectorCompactionSoakCollectionName)
	})

	t.Run("superseded_hnsw_graph_segments", func(t *testing.T) {
		dir := t.TempDir()
		d, closeDB := openVectorCompactionSoakDB(t, treedb.ProfileCommandWALDurable, dir)
		defer func() { _ = closeDB() }()
		mgr := NewCollectionManager(d)
		col := createVectorCompactionSoakCollection(t, mgr, vectorCompactionSoakCollectionName, vectorCompactionSoakDimensions)

		ids := make([][]byte, 20)
		docs := make([][]byte, 20)
		for i := 0; i < 20; i++ {
			id := fmt.Sprintf("hnsw-%03d", i)
			raw, _ := makeVectorCompactionSoakDoc(t, id, i+1, int64(i+1), "graph", vectorCompactionSoakDimensions)
			ids[i] = []byte(id)
			docs[i] = raw
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}
		for round := 0; round < 3; round++ {
			if _, err := col.RebuildVectorIndex(vectorCompactionSoakVectorIndex); err != nil {
				t.Fatalf("RebuildVectorIndex round %d: %v", round, err)
			}
		}

		planBefore, err := mgr.CompactStoragePlan(context.Background(), planOpts)
		if err != nil {
			t.Fatalf("CompactStoragePlan before: %v", err)
		}
		tsBefore := planBefore.TypedStorage[vectorCompactionSoakCollectionName]
		if !planBefore.HasDebt() || !tsBefore.HasDebt() || tsBefore.GCReclaimableSegmentsBefore == 0 {
			t.Fatalf("expected typed-storage GC debt with superseded HNSW segments, got plan=%+v ts=%+v", planBefore, tsBefore)
		}

		compactStats, err := mgr.CompactStorage(context.Background(), planOpts)
		if err != nil {
			t.Fatalf("CompactStorage: %v", err)
		}
		tsCompact := compactStats.TypedStorage[vectorCompactionSoakCollectionName]
		if tsCompact.GCSegmentsDeleted == 0 || tsCompact.HasDebt() {
			t.Fatalf("expected CompactStorage to reclaim superseded HNSW segments, got %+v", tsCompact)
		}
		graphRecs, stateRecs, _, reclaimable := countActiveAndOrphanGraphSegments(t, col, vectorCompactionSoakVectorIndex)
		if graphRecs != 1 || stateRecs != 1 || reclaimable != 0 {
			t.Fatalf("expected 1 active graph gen and 0 reclaimable segments, got graphRecs=%d stateRecs=%d reclaimable=%d",
				graphRecs, stateRecs, reclaimable)
		}

		planAfter, err := mgr.CompactStoragePlan(context.Background(), planOpts)
		if err != nil {
			t.Fatalf("CompactStoragePlan after: %v", err)
		}
		assertCompactStorageDebtCleared(t, planAfter, vectorCompactionSoakCollectionName)
	})

	t.Run("mutation_parts_with_loaded_vector_graph", func(t *testing.T) {
		dir := t.TempDir()
		d, closeDB := openVectorCompactionSoakDB(t, treedb.ProfileCommandWALDurable, dir)
		defer func() { _ = closeDB() }()
		mgr := NewCollectionManager(d)
		col := createVectorCompactionSoakCollection(t, mgr, vectorCompactionSoakCollectionName, vectorCompactionSoakDimensions)

		ids := make([][]byte, 16)
		docs := make([][]byte, 16)
		var probeVec []float32
		for i := 0; i < 16; i++ {
			id := fmt.Sprintf("mut-%03d", i)
			raw, vec := makeVectorCompactionSoakDoc(t, id, i+1, int64(i+1), "mut", vectorCompactionSoakDimensions)
			if i == 0 {
				probeVec = vec
			}
			ids[i] = []byte(id)
			docs[i] = raw
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}
		if _, err := col.RebuildVectorIndex(vectorCompactionSoakVectorIndex); err != nil {
			t.Fatalf("RebuildVectorIndex: %v", err)
		}
		if _, err := col.DeleteBatch([][]byte{[]byte("mut-015")}); err != nil {
			t.Fatalf("DeleteBatch: %v", err)
		}

		planBefore, err := col.CompactStoragePlan(context.Background(), planOpts)
		if err != nil {
			t.Fatalf("CompactStoragePlan before: %v", err)
		}
		tsBefore := planBefore.TypedStorage[vectorCompactionSoakCollectionName]
		if !planBefore.HasDebt() || !tsBefore.HasDebt() || tsBefore.MutationPartsBefore == 0 || !tsBefore.PartCompactionNeeded {
			t.Fatalf("expected mutation-part debt, got plan=%+v ts=%+v", planBefore, tsBefore)
		}

		compactStats, err := col.CompactStorage(context.Background(), planOpts)
		if err != nil {
			t.Fatalf("CompactStorage: %v", err)
		}
		tsCompact := compactStats.TypedStorage[vectorCompactionSoakCollectionName]
		if !tsCompact.PartsCompacted || tsCompact.MutationPartsAfter != 0 || tsCompact.VectorIndexesRebuilt != 1 || tsCompact.HasDebt() {
			t.Fatalf("expected mutation parts compacted to 0 and built vector index automatically rebuilt, got %+v", tsCompact)
		}
		// Serving continuity: vector search must be loaded and accurate immediately
		// after CompactStorage without any manual rebuild.
		verifyVectorSearchLoadedAndAccurate(t, col, "mut-000", probeVec)

		planAfter, err := col.CompactStoragePlan(context.Background(), planOpts)
		if err != nil {
			t.Fatalf("CompactStoragePlan after: %v", err)
		}
		assertCompactStorageDebtCleared(t, planAfter, vectorCompactionSoakCollectionName)
	})
}

func assertCompactStorageDebtCleared(tb testing.TB, plan CompactStorageStats, colName string) {
	tb.Helper()
	if ts := plan.TypedStorage[colName]; ts.HasDebt() {
		tb.Fatalf("expected typed-storage debt=0, got %+v", ts)
	}
	rem := plan.Storage.RemainingDebt
	if rem.ValueLogRewriteSegments != 0 || rem.ValueLogGCSegments != 0 || rem.LeafGCGenerations != 0 || rem.ZeroByteValueLogFiles != 0 || rem.IndexVacuumRequired {
		tb.Fatalf("expected non-leaf-pack storage debt=0, got %+v", rem)
	}
	leafPackSupported := rootpublication.StableRelativeNamespaceSupported() && rootpublication.StableCrossParentMoveNoReplaceSupported()
	if leafPackSupported && plan.HasDebt() {
		tb.Fatalf("expected CompactStoragePlan.HasDebt()=false on leaf-pack-supported platform, got %+v", plan)
	}
}

func TestCompactStorageStatsHasDebt_TypedStorage(t *testing.T) {
	base := CompactStorageStats{
		TypedStorage: map[string]TypedStorageCompactionStats{
			"disabled": {Enabled: false, RemainingPartCompactionDebt: true, RemainingGCSegments: 3},
			"clean":    {Enabled: true},
		},
	}
	if base.HasDebt() {
		t.Fatalf("expected clean/disabled typed-storage stats HasDebt()=false, got true")
	}
	cases := []struct {
		name string
		ts   TypedStorageCompactionStats
	}{
		{name: "part_compaction", ts: TypedStorageCompactionStats{Enabled: true, RemainingPartCompactionDebt: true}},
		{name: "rewrite_segments", ts: TypedStorageCompactionStats{Enabled: true, RemainingRewriteSegments: 1}},
		{name: "rewrite_bytes", ts: TypedStorageCompactionStats{Enabled: true, RemainingRewriteBytes: 4096}},
		{name: "gc_segments", ts: TypedStorageCompactionStats{Enabled: true, RemainingGCSegments: 1}},
		{name: "gc_bytes", ts: TypedStorageCompactionStats{Enabled: true, RemainingGCBytes: 8192}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := CompactStorageStats{
				TypedStorage: map[string]TypedStorageCompactionStats{"docs": tc.ts},
			}
			if !s.HasDebt() {
				t.Fatalf("expected HasDebt()=true for %s (%+v)", tc.name, tc.ts)
			}
		})
	}
}

func TestColumnStoreCompact_MergeInsertOnlyParts_InvalidatesAndSupersedesVectorGraph(t *testing.T) {
	if !rootpublication.StableRelativeNamespaceSupported() {
		t.Skip("destructive column-asset GC requires stable relative namespace support")
	}
	dir := t.TempDir()
	d, closeDB := openVectorCompactionSoakDB(t, treedb.ProfileCommandWALDurable, dir)
	defer func() { _ = closeDB() }()
	mgr := NewCollectionManager(d)
	col := createVectorCompactionSoakCollection(t, mgr, vectorCompactionSoakCollectionName, vectorCompactionSoakDimensions)

	var probeVec []float32
	for b := 0; b < 6; b++ {
		id := fmt.Sprintf("merge-%03d", b)
		raw, vec := makeVectorCompactionSoakDoc(t, id, b+1, int64(b+1), "merge", vectorCompactionSoakDimensions)
		if b == 0 {
			probeVec = vec
		}
		if _, err := col.InsertBatch([][]byte{[]byte(id)}, [][]byte{raw}); err != nil {
			t.Fatalf("InsertBatch %d: %v", b, err)
		}
		if err := col.Flush(); err != nil {
			t.Fatalf("Flush %d: %v", b, err)
		}
	}
	if _, err := col.RebuildVectorIndex(vectorCompactionSoakVectorIndex); err != nil {
		t.Fatalf("RebuildVectorIndex: %v", err)
	}
	verifyVectorSearchLoadedAndAccurate(t, col, "merge-000", probeVec)

	stats, err := col.ColumnStoreCompact(context.Background(), ColumnStoreCompactOptions{
		MergeInsertOnlyParts: true,
	})
	if err != nil {
		t.Fatalf("ColumnStoreCompact(MergeInsertOnlyParts): %v", err)
	}
	if !stats.Compacted || stats.RowsCompacted != 6 || len(stats.SupersededRefs) == 0 {
		t.Fatalf("unexpected insert-only merge stats: %+v", stats)
	}
	// Vector index status must cleanly report RebuildNeeded (TCMG/TVIS dropped).
	status, err := col.VectorIndexStatus(vectorCompactionSoakVectorIndex)
	if err != nil {
		t.Fatalf("VectorIndexStatus after merge: %v", err)
	}
	if status.Loaded || !status.RebuildNeeded || status.State != VectorIndexStateColumnGraphRebuildNeeded {
		t.Fatalf("expected RebuildNeeded after ColumnStoreCompact, got %+v", status)
	}
	graphRecs, stateRecs, _, _ := countActiveAndOrphanGraphSegments(t, col, vectorCompactionSoakVectorIndex)
	if graphRecs != 0 || stateRecs != 0 {
		t.Fatalf("expected 0 TCMG/TVIS records after insert-only merge, got graph=%d state=%d", graphRecs, stateRecs)
	}

	// Advancing durable fallback + GC must reclaim the superseded graph & part segments.
	if err := col.AdvanceColumnAssetDurableFallback(context.Background()); err != nil {
		t.Fatalf("AdvanceColumnAssetDurableFallback: %v", err)
	}
	gcStats, err := col.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{CandidateRefs: stats.SupersededRefs})
	if err != nil {
		t.Fatalf("ColumnAssetGC: %v", err)
	}
	if gcStats.SegmentsDeleted == 0 {
		t.Fatalf("expected GC to delete superseded part and graph segments, got %+v", gcStats)
	}

	// Rebuilding vector index over the merged 1-part manifest must succeed cleanly.
	if _, err := col.RebuildVectorIndex(vectorCompactionSoakVectorIndex); err != nil {
		t.Fatalf("RebuildVectorIndex after merge: %v", err)
	}
	verifyVectorSearchLoadedAndAccurate(t, col, "merge-000", probeVec)
}

func TestColumnStoreCompact_AdmittedTypedGraphServing(t *testing.T) {
	requireTypedGraphPublicServingTest(t)
	ctx := context.Background()

	insertOne := func(t *testing.T, col *Collection, id, content string, vec []float32) {
		t.Helper()
		columns := []TypedColumnBatch{
			{Name: "embedding", Float32Vectors: [][]float32{vec}},
			{Name: "content", Strings: []string{content}},
			{Name: "user", Strings: []string{"tenant"}},
			{Name: "path", Strings: []string{"source"}},
		}
		if _, _, err := col.InsertTypedBatchWithStats([][]byte{[]byte(id)}, [][]byte{[]byte(fmt.Sprintf(`{"id":%q}`, id))}, columns); err != nil {
			t.Fatalf("InsertTypedBatchWithStats(%s): %v", id, err)
		}
	}

	t.Run("direct_column_store_compact_invalidates_typed_publication", func(t *testing.T) {
		meta := typedMinimaCollectionMeta()
		_, db, col := openTypedMinimaCollectionMeta(t, meta)
		defer func() { _ = db.Close() }()
		opts := typedGraphPublicTestOptions()

		insertOne(t, col, "doc-1", "alpha", []float32{1, 0, 0, 0, 0, 0, 0, 0})
		insertOne(t, col, "doc-2", "beta", []float32{0, 1, 0, 0, 0, 0, 0, 0})
		if _, err := col.RebuildVectorIndex("embedding_graph"); err != nil {
			t.Fatalf("RebuildVectorIndex: %v", err)
		}
		if err := col.EnsureColumnGraphServing(ctx, "embedding_graph", opts); err != nil {
			t.Fatalf("EnsureColumnGraphServing: %v", err)
		}
		if _, err := col.DeleteBatch([][]byte{[]byte("doc-2")}); err != nil {
			t.Fatalf("DeleteBatch: %v", err)
		}

		stats, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{})
		if err != nil {
			t.Fatalf("ColumnStoreCompact: %v", err)
		}
		if !stats.Compacted || stats.RowsCompacted != 1 {
			t.Fatalf("unexpected compaction stats: %+v", stats)
		}
		pub := col.typedGraphPublicationSnapshot()
		if pub == nil || !pub.invalid {
			t.Fatalf("expected direct ColumnStoreCompact to invalidate admitted typedPublication, got %+v", pub)
		}
	})

	t.Run("compact_storage_all_rows_deleted_reconciles_empty_serving", func(t *testing.T) {
		meta := typedMinimaCollectionMeta()
		_, db, col := openTypedMinimaCollectionMeta(t, meta)
		defer func() { _ = db.Close() }()
		opts := typedGraphPublicTestOptions()
		query := VectorIndexSearchOptions{
			IndexName: "embedding_graph",
			Query:     []float32{1, 0, 0, 0, 0, 0, 0, 0},
			TopK:      4,
			EfSearch:  8,
			StatsMode: VectorIndexSearchStatsModeProduction,
		}

		insertOne(t, col, "doc-1", "alpha", query.Query)
		if _, err := col.RebuildVectorIndex("embedding_graph"); err != nil {
			t.Fatalf("RebuildVectorIndex: %v", err)
		}
		if err := col.EnsureColumnGraphServing(ctx, "embedding_graph", opts); err != nil {
			t.Fatalf("EnsureColumnGraphServing: %v", err)
		}
		if _, err := col.DeleteBatch([][]byte{[]byte("doc-1")}); err != nil {
			t.Fatalf("DeleteBatch: %v", err)
		}

		cs, err := col.CompactStorage(ctx, CompactStorageOptions{})
		if err != nil {
			t.Fatalf("CompactStorage: %v", err)
		}
		ts := cs.TypedStorage[meta.Name]
		if !ts.PartsCompacted || ts.VectorIndexesRebuilt != 1 {
			t.Fatalf("expected CompactStorage to compact and reconcile admitted empty serving, got %+v", ts)
		}
		var buf VectorIndexSearchBuffer
		resp, view, err := col.SearchVectorIndexWithBufferReadView(query, &buf)
		if err != nil {
			t.Fatalf("SearchVectorIndexWithBufferReadView after all-rows-deleted CompactStorage: %v", err)
		}
		if closeErr := view.Close(); closeErr != nil {
			t.Fatalf("view.Close: %v", closeErr)
		}
		if len(resp.Results) != 0 || resp.Stats.ColumnGraphWork.Route != "typed_empty" {
			t.Fatalf("expected empty typed_empty search result after all-rows-deleted CompactStorage, got results=%d work=%+v",
				len(resp.Results), resp.Stats.ColumnGraphWork)
		}
	})

	t.Run("compact_storage_live_rows_reconciles_serving", func(t *testing.T) {
		meta := typedMinimaCollectionMeta()
		_, db, col := openTypedMinimaCollectionMeta(t, meta)
		defer func() { _ = db.Close() }()
		opts := typedGraphPublicTestOptions()
		query := VectorIndexSearchOptions{
			IndexName: "embedding_graph",
			Query:     []float32{1, 0, 0, 0, 0, 0, 0, 0},
			TopK:      4,
			EfSearch:  8,
			StatsMode: VectorIndexSearchStatsModeProduction,
		}

		insertOne(t, col, "doc-1", "alpha", query.Query)
		insertOne(t, col, "doc-2", "beta", []float32{0, 1, 0, 0, 0, 0, 0, 0})
		if _, err := col.RebuildVectorIndex("embedding_graph"); err != nil {
			t.Fatalf("RebuildVectorIndex: %v", err)
		}
		if err := col.EnsureColumnGraphServing(ctx, "embedding_graph", opts); err != nil {
			t.Fatalf("EnsureColumnGraphServing: %v", err)
		}
		if _, err := col.DeleteBatch([][]byte{[]byte("doc-2")}); err != nil {
			t.Fatalf("DeleteBatch: %v", err)
		}

		cs, err := col.CompactStorage(ctx, CompactStorageOptions{})
		if err != nil {
			t.Fatalf("CompactStorage: %v", err)
		}
		ts := cs.TypedStorage[meta.Name]
		if !ts.PartsCompacted || ts.VectorIndexesRebuilt != 1 {
			t.Fatalf("expected CompactStorage to compact and reconcile admitted live serving, got %+v", ts)
		}
		var buf VectorIndexSearchBuffer
		resp, view, err := col.SearchVectorIndexWithBufferReadView(query, &buf)
		if err != nil {
			t.Fatalf("SearchVectorIndexWithBufferReadView after live CompactStorage: %v", err)
		}
		if closeErr := view.Close(); closeErr != nil {
			t.Fatalf("view.Close: %v", closeErr)
		}
		if len(resp.Results) != 1 || string(resp.Results[0].ID) != "doc-1" {
			t.Fatalf("expected doc-1 after CompactStorage, got %+v", resp.Results)
		}
	})

	t.Run("non_admitted_captured_base_all_rows_deleted_reclaims_assets", func(t *testing.T) {
		for _, directCompactFirst := range []bool{false, true} {
			name := "compact_storage_only"
			if directCompactFirst {
				name = "direct_compact_then_compact_storage"
			}
			t.Run(name, func(t *testing.T) {
				meta := typedMinimaCollectionMeta()
				_, db, col := openTypedMinimaCollectionMeta(t, meta)
				defer func() { _ = db.Close() }()

				insertOne(t, col, "doc-1", "alpha", []float32{1, 0, 0, 0, 0, 0, 0, 0})
				insertOne(t, col, "doc-2", "beta", []float32{0, 1, 0, 0, 0, 0, 0, 0})
				// Rebuild graph WITHOUT calling EnsureColumnGraphServing so a durable
				// typedGraphBase alias is captured with servingPolicy == nil.
				if _, err := col.RebuildVectorIndex("embedding_graph"); err != nil {
					t.Fatalf("RebuildVectorIndex: %v", err)
				}
				if col.typedGraphServingPolicy() != nil {
					t.Fatalf("expected nil servingPolicy without EnsureColumnGraphServing")
				}
				beforeBaseRefs, err := col.typedGraphBaseReachabilityRefsWithBudget(ctx, 0, 0)
				if err != nil {
					t.Fatalf("typedGraphBaseReachabilityRefsWithBudget before: %v", err)
				}
				if len(beforeBaseRefs) == 0 {
					t.Fatalf("expected non-empty captured typedGraphBase refs after RebuildVectorIndex")
				}

				if _, err := col.DeleteBatch([][]byte{[]byte("doc-1"), []byte("doc-2")}); err != nil {
					t.Fatalf("DeleteBatch: %v", err)
				}
				if directCompactFirst {
					if _, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{}); err != nil {
						t.Fatalf("ColumnStoreCompact: %v", err)
					}
					planBefore, err := col.CompactStoragePlan(ctx, CompactStorageOptions{})
					if err != nil {
						t.Fatalf("CompactStoragePlan before: %v", err)
					}
					if !planBefore.TypedStorage[meta.Name].HasDebt() {
						t.Fatalf("expected CompactStoragePlan to report debt for stale non-empty captured base on empty collection, got %+v",
							planBefore.TypedStorage[meta.Name])
					}
				}

				cs, err := col.CompactStorage(ctx, CompactStorageOptions{})
				if err != nil {
					t.Fatalf("CompactStorage: %v", err)
				}
				ts := cs.TypedStorage[meta.Name]
				if ts.VectorIndexesRebuilt != 1 || ts.GCSegmentsDeleted == 0 || ts.HasDebt() {
					t.Fatalf("expected captured base retired and old segments reclaimed, got %+v", ts)
				}
				afterBaseRefs, err := col.typedGraphBaseReachabilityRefsWithBudget(ctx, 0, 0)
				if err != nil {
					t.Fatalf("typedGraphBaseReachabilityRefsWithBudget after: %v", err)
				}
				oldRefSet := make(map[ColumnAssetRef]struct{}, len(beforeBaseRefs))
				for _, ref := range beforeBaseRefs {
					oldRefSet[ref] = struct{}{}
				}
				for _, ref := range afterBaseRefs {
					if _, stillPinned := oldRefSet[ref]; stillPinned {
						t.Fatalf("old captured typedGraphBase ref still pinned after all-rows-deleted CompactStorage: %+v", ref)
					}
				}
				for _, ref := range beforeBaseRefs {
					segPath, err := columnAssetSegmentPath(db.ColumnAssetRootDir(), ref)
					if err != nil {
						t.Fatalf("columnAssetSegmentPath(%+v): %v", ref, err)
					}
					if _, statErr := os.Stat(segPath); !os.IsNotExist(statErr) {
						t.Fatalf("old captured base segment %q still exists after CompactStorage (statErr=%v)", segPath, statErr)
					}
				}
				planAfter, err := col.CompactStoragePlan(ctx, CompactStorageOptions{})
				if err != nil {
					t.Fatalf("CompactStoragePlan after: %v", err)
				}
				if planAfter.TypedStorage[meta.Name].HasDebt() {
					t.Fatalf("expected second CompactStoragePlan typed-storage debt=0, got %+v", planAfter.TypedStorage[meta.Name])
				}
			})
		}
	})
}

func TestColumnStoreCompact_ConcurrentReadersAndCompactStorage(t *testing.T) {
	if !rootpublication.StableRelativeNamespaceSupported() {
		t.Skip("destructive column-asset GC requires stable relative namespace support")
	}

	dir := t.TempDir()
	d, closeDB := openVectorCompactionSoakDB(t, treedb.ProfileCommandWALDurable, dir)
	defer func() { _ = closeDB() }()
	mgr := NewCollectionManager(d)
	col := createVectorCompactionSoakCollection(t, mgr, vectorCompactionSoakCollectionName, vectorCompactionSoakDimensions)

	const initialDocs = 40
	probeVecs := make([][]float32, initialDocs)
	for i := 0; i < initialDocs; i++ {
		id := fmt.Sprintf("race-%03d", i)
		raw, vec := makeVectorCompactionSoakDoc(t, id, i+1, int64(i+1), "stable", vectorCompactionSoakDimensions)
		probeVecs[i] = vec
		if _, err := col.InsertBatch([][]byte{[]byte(id)}, [][]byte{raw}); err != nil {
			t.Fatalf("InsertBatch %d: %v", i, err)
		}
	}
	if _, err := col.RebuildVectorIndex(vectorCompactionSoakVectorIndex); err != nil {
		t.Fatalf("RebuildVectorIndex: %v", err)
	}

	stop := make(chan struct{})
	var readErrs atomic.Int64
	var firstErrMu sync.Mutex
	var firstErr error
	recordErr := func(err error) {
		readErrs.Add(1)
		firstErrMu.Lock()
		if firstErr == nil {
			firstErr = err
		}
		firstErrMu.Unlock()
	}

	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		workerID := g
		go func() {
			defer wg.Done()
			readerCol, err := mgr.OpenCollection(vectorCompactionSoakCollectionName)
			if err != nil {
				recordErr(fmt.Errorf("worker %d OpenCollection: %w", workerID, err))
				return
			}
			iter := 0
			for {
				select {
				case <-stop:
					return
				default:
				}
				idx := (workerID*7 + iter) % initialDocs
				iter++
				id := fmt.Sprintf("race-%03d", idx)
				doc, err := readerCol.Get([]byte(id))
				if err != nil || len(doc) == 0 {
					recordErr(fmt.Errorf("worker %d Get(%s): len=%d err=%v", workerID, id, len(doc), err))
					return
				}
				mode := VectorIndexQueryModeExact
				quantName := ""
				rerank := 0
				if iter%2 == 0 {
					mode = VectorIndexQueryModeQuantizedRerank
					quantName = vectorCompactionSoakQuantizedIndex
					rerank = 16
				}
				_, err = readerCol.SearchVectorIndex(VectorIndexSearchOptions{
					IndexName:                 vectorCompactionSoakVectorIndex,
					Query:                     probeVecs[idx],
					QueryMode:                 mode,
					QuantizedIndexName:        quantName,
					QuantizedRerankCandidates: rerank,
					TopK:                      3,
					EfSearch:                  24,
				})
				if err != nil && !errors.Is(err, ErrVectorIndexSearchUnavailable) && !(mode == VectorIndexQueryModeQuantizedRerank && errors.Is(err, errColumnHNSWSearchPackSearchUnsupportedMode)) {
					recordErr(fmt.Errorf("worker %d SearchVectorIndex(mode=%s): %v", workerID, mode, err))
					return
				}
			}
		}()
	}

	// Run 3 rounds of incremental churn + CompactStorage while readers hammer Get & SearchVectorIndex.
	for round := 0; round < 3; round++ {
		for b := 0; b < 18; b++ {
			id := fmt.Sprintf("churn-%d-%02d", round, b)
			raw, _ := makeVectorCompactionSoakDoc(t, id, 1000+round*100+b, int64(round*100+b), "churn", vectorCompactionSoakDimensions)
			if _, err := col.InsertBatch([][]byte{[]byte(id)}, [][]byte{raw}); err != nil {
				close(stop)
				wg.Wait()
				t.Fatalf("round %d InsertBatch %d: %v", round, b, err)
			}
			if err := col.Flush(); err != nil {
				close(stop)
				wg.Wait()
				t.Fatalf("round %d Flush %d: %v", round, b, err)
			}
		}
		if _, err := col.DeleteBatch([][]byte{[]byte(fmt.Sprintf("churn-%d-00", round))}); err != nil {
			close(stop)
			wg.Wait()
			t.Fatalf("round %d DeleteBatch: %v", round, err)
		}
		for attempt := 0; attempt < 5; attempt++ {
			_, err := col.CompactStorage(context.Background(), CompactStorageOptions{})
			if err == nil {
				break
			}
			// On platforms with online leaf-generation packing (Linux), active
			// concurrent reader snapshots can transiently trigger
			// ErrResourcePinned or ErrRecoverableRootSetStale during the
			// backend leaf-generation-pack phase. Retry transiently while
			// failing immediately on any non-transient error.
			if !errors.Is(err, rootpublication.ErrResourcePinned) && !errors.Is(err, backenddb.ErrRecoverableRootSetStale) {
				close(stop)
				wg.Wait()
				t.Fatalf("round %d CompactStorage: %v", round, err)
			}
			runtime.Gosched()
		}
	}

	close(stop)
	wg.Wait()
	if readErrs.Load() > 0 {
		t.Fatalf("concurrent readers observed %d errors; first=%v", readErrs.Load(), firstErr)
	}
	// Once concurrent readers stop, CompactStorage must succeed cleanly on the
	// first attempt (verifying zero leaked snapshots or resource pins).
	if _, err := col.CompactStorage(context.Background(), CompactStorageOptions{}); err != nil {
		t.Fatalf("post-quiesce CompactStorage: %v", err)
	}
	verifyVectorSearchLoadedAndAccurate(t, col, "race-000", probeVecs[0])
}

func BenchmarkColumnStoreCompact_MergeFragmentedParts(b *testing.B) {
	if !rootpublication.StableRelativeNamespaceSupported() {
		b.Skip("destructive column-asset GC requires stable relative namespace support")
	}
	const (
		numBatches   = 64
		docsPerBatch = 8
	)
	var lastSegsBefore, lastSegsAfter int
	var lastBytesBefore, lastBytesAfter int64

	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		dir := b.TempDir()
		d, closeDB := openVectorCompactionSoakDB(b, treedb.ProfileCommandWALDurable, dir)
		mgr := NewCollectionManager(d)
		col := createVectorCompactionSoakCollection(b, mgr, vectorCompactionSoakCollectionName, vectorCompactionSoakDimensions)
		for batch := 0; batch < numBatches; batch++ {
			ids := make([][]byte, docsPerBatch)
			docs := make([][]byte, docsPerBatch)
			for r := 0; r < docsPerBatch; r++ {
				idx := batch*docsPerBatch + r
				id := fmt.Sprintf("bench-%05d", idx)
				raw, _ := makeVectorCompactionSoakDoc(b, id, idx+1, int64(idx+1), fmt.Sprintf("c-%d", idx%8), vectorCompactionSoakDimensions)
				ids[r] = []byte(id)
				docs[r] = raw
			}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				_ = closeDB()
				b.Fatalf("InsertBatch %d: %v", batch, err)
			}
			if err := col.Flush(); err != nil {
				_ = closeDB()
				b.Fatalf("Flush %d: %v", batch, err)
			}
		}
		segsBefore, bytesBefore := countColumnAssetTCASegments(b, d.ColumnAssetRootDir())
		lastSegsBefore, lastBytesBefore = segsBefore, bytesBefore

		b.StartTimer()
		stats, err := col.ColumnStoreCompact(context.Background(), ColumnStoreCompactOptions{
			MergeInsertOnlyParts: true,
		})
		if err != nil {
			b.StopTimer()
			_ = closeDB()
			b.Fatalf("ColumnStoreCompact: %v", err)
		}
		if err := col.AdvanceColumnAssetDurableFallback(context.Background()); err != nil {
			b.StopTimer()
			_ = closeDB()
			b.Fatalf("AdvanceColumnAssetDurableFallback: %v", err)
		}
		if _, err := col.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{CandidateRefs: stats.SupersededRefs}); err != nil {
			b.StopTimer()
			_ = closeDB()
			b.Fatalf("ColumnAssetGC: %v", err)
		}
		b.StopTimer()

		segsAfter, bytesAfter := countColumnAssetTCASegments(b, d.ColumnAssetRootDir())
		lastSegsAfter, lastBytesAfter = segsAfter, bytesAfter
		if err := closeDB(); err != nil {
			b.Fatalf("closeDB: %v", err)
		}
	}
	b.ReportMetric(float64(lastSegsBefore), "segs_before")
	b.ReportMetric(float64(lastSegsAfter), "segs_after")
	b.ReportMetric(float64(lastBytesBefore), "bytes_before")
	b.ReportMetric(float64(lastBytesAfter), "bytes_after")
}

func BenchmarkVectorSearch_AfterColumnCompaction(b *testing.B) {
	const (
		numBatches   = 64
		docsPerBatch = 8
		totalDocs    = numBatches * docsPerBatch
	)
	for _, compacted := range []bool{false, true} {
		name := "fragmented_64_parts"
		if compacted {
			name = "compacted_1_part"
		}
		b.Run(name, func(b *testing.B) {
			dir := b.TempDir()
			d, closeDB := openVectorCompactionSoakDB(b, treedb.ProfileCommandWALDurable, dir)
			defer func() { _ = closeDB() }()
			mgr := NewCollectionManager(d)
			col := createVectorCompactionSoakCollection(b, mgr, vectorCompactionSoakCollectionName, vectorCompactionSoakDimensions)

			queries := make([][]float32, 16)
			wantIDs := make([]string, 16)
			for batch := 0; batch < numBatches; batch++ {
				ids := make([][]byte, docsPerBatch)
				docs := make([][]byte, docsPerBatch)
				for r := 0; r < docsPerBatch; r++ {
					idx := batch*docsPerBatch + r
					id := fmt.Sprintf("vbench-%05d", idx)
					raw, vec := makeVectorCompactionSoakDoc(b, id, idx+1, int64(idx+1), fmt.Sprintf("c-%d", idx%8), vectorCompactionSoakDimensions)
					ids[r] = []byte(id)
					docs[r] = raw
					if idx < len(queries) {
						queries[idx] = vec
						wantIDs[idx] = id
					}
				}
				if _, err := col.InsertBatch(ids, docs); err != nil {
					b.Fatalf("InsertBatch %d: %v", batch, err)
				}
				if err := col.Flush(); err != nil {
					b.Fatalf("Flush %d: %v", batch, err)
				}
			}
			if _, err := col.RebuildVectorIndex(vectorCompactionSoakVectorIndex); err != nil {
				b.Fatalf("RebuildVectorIndex: %v", err)
			}
			if compacted {
				if _, err := col.CompactStorage(context.Background(), CompactStorageOptions{}); err != nil {
					b.Fatalf("CompactStorage: %v", err)
				}
			}
			// Warm prepared search cache and verify 100% top-1 recall on probes.
			hits := 0
			for q := range queries {
				resp, err := col.SearchVectorIndex(VectorIndexSearchOptions{
					IndexName:                 vectorCompactionSoakVectorIndex,
					Query:                     queries[q],
					QueryMode:                 VectorIndexQueryModeQuantizedRerank,
					QuantizedIndexName:        vectorCompactionSoakQuantizedIndex,
					QuantizedRerankCandidates: 32,
					TopK:                      5,
					EfSearch:                  64,
				})
				if err != nil {
					b.Fatalf("warm SearchVectorIndex: %v", err)
				}
				if len(resp.Results) > 0 && string(resp.Results[0].ID) == wantIDs[q] {
					hits++
				}
			}
			if hits != len(queries) {
				b.Fatalf("recall@1=%d/%d want %d/%d", hits, len(queries), len(queries), len(queries))
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				q := queries[i%len(queries)]
				resp, err := col.SearchVectorIndex(VectorIndexSearchOptions{
					IndexName:                 vectorCompactionSoakVectorIndex,
					Query:                     q,
					QueryMode:                 VectorIndexQueryModeQuantizedRerank,
					QuantizedIndexName:        vectorCompactionSoakQuantizedIndex,
					QuantizedRerankCandidates: 32,
					TopK:                      5,
					EfSearch:                  64,
				})
				if err != nil || len(resp.Results) == 0 {
					b.Fatalf("SearchVectorIndex: results=%d err=%v", len(resp.Results), err)
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(hits)/float64(len(queries)), "recall@1")
			_ = totalDocs
		})
	}
}

func openNonScalarVectorCollectionForSeg1Test(t *testing.T, dir string) (*backenddb.DB, *CollectionManager, *Collection) {
	t.Helper()
	if !rootpublication.StableRelativeNamespaceSupported() {
		t.Skip("exact column-asset reclamation requires stable relative namespace authority")
	}
	d, cleanup := openVectorCompactionSoakDB(t, treedb.ProfileCommandWALDurable, dir)
	t.Cleanup(func() { _ = cleanup() })

	mgr := NewCollectionManager(d)
	meta := &CollectionMeta{
		Name: "gh_comments_like",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatTemplateV1,
			ColumnStore: &ColumnStoreConfig{
				Enabled:                 true,
				RetainedPayload:         ColumnRetainedPayloadNonColumn,
				RetainedPayloadEncoding: ColumnRetainedPayloadEncodingTemplateV1,
				Columns: []ColumnStoreColumn{
					{
						Name:       "embedding",
						Path:       "embedding",
						ValueType:  ColumnStoreValueFloat32Vector,
						VectorDims: 16,
						Owner:      TypedStorageOwnerColumnPart,
					},
				},
			},
		},
		VectorIndexes: []VectorIndexDefinition{
			{
				Name:                  "embedding_graph",
				Field:                 "embedding",
				Metric:                VectorMetricCosine,
				Dimensions:            16,
				M:                     8,
				EfConstruction:        32,
				EfSearch:              32,
				Strategy:              VectorIndexStrategyColumnGraph,
				OnlineDeltaMaxVectors: 64,
				QuantizedIndexes: []QuantizedVectorIndexDefinition{
					{
						Name:    "embedding_u8",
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
				},
			},
		},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	return d, mgr, col
}

func makeDeterministicUnitVec16(seed int) []float32 {
	v := make([]float32, 16)
	var sum float64
	for i := range v {
		x := math.Sin(float64(seed*17+i*13+1)) + 0.25*math.Cos(float64(seed*7-i*5))
		v[i] = float32(x)
		sum += float64(v[i]) * float64(v[i])
	}
	norm := float32(math.Sqrt(sum))
	if norm == 0 {
		v[0] = 1
		return v
	}
	for i := range v {
		v[i] /= norm
	}
	return v
}

func insertNonScalarVectorBatch(t *testing.T, col *Collection, startID, count, version int) {
	t.Helper()
	ids := make([][]byte, count)
	docs := make([][]byte, count)
	vecs := make([][]float32, count)
	for i := 0; i < count; i++ {
		idNum := startID + i
		ids[i] = []byte(fmt.Sprintf("doc-%04d", idNum))
		raw := []byte(fmt.Sprintf(`{"id":"doc-%04d","body":"comment body %d version %d","repo":"snissn/gomap"}`, idNum, idNum, version))
		enc, err := EncodeTemplateV1DocumentJSON(raw)
		if err != nil {
			t.Fatalf("EncodeTemplateV1DocumentJSON: %v", err)
		}
		docs[i] = enc
		vecs[i] = makeDeterministicUnitVec16(idNum*100 + version)
	}
	if _, _, err := col.InsertBatchWithStatsValidatedFloat32Projection(
		ids,
		docs,
		"embedding",
		VectorMetricCosine,
		vecs,
		docs,
	); err != nil {
		t.Fatalf("InsertBatchWithStatsValidatedFloat32Projection: %v", err)
	}
}

func listSegmentFilesForCollection(t *testing.T, db *backenddb.DB, col *Collection) []string {
	t.Helper()
	ns := col.Meta().Options.ColumnStore.AssetManager.Namespace
	segDir := filepath.Join(db.ColumnAssetRootDir(), filepath.FromSlash(ns), "assets", "segments")
	entries, err := os.ReadDir(segDir)
	if err != nil {
		t.Fatalf("ReadDir(%s): %v", segDir, err)
	}
	var out []string
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".tca") {
			out = append(out, e.Name())
		}
	}
	return out
}

func TestCompactStorage_NonScalarVectorCollection_DoesNotPoisonSharedSegment000001(t *testing.T) {
	dir := t.TempDir()
	d, mgr, col := openNonScalarVectorCollectionForSeg1Test(t, dir)
	ctx := context.Background()

	// Seed initial rows and build graph.
	insertNonScalarVectorBatch(t, col, 0, 40, 1)
	if _, err := col.RebuildVectorIndex("embedding_graph"); err != nil {
		t.Fatalf("initial RebuildVectorIndex: %v", err)
	}

	// Run 3 mutation-bearing compaction cycles via CompactStorage.
	for cycle := 2; cycle <= 4; cycle++ {
		// Delete + re-insert existing docs (creates mutation parts) + add a few new ones.
		delIDs := make([][]byte, 10)
		for i := 0; i < 10; i++ {
			delIDs[i] = []byte(fmt.Sprintf("doc-%04d", i))
		}
		if _, err := col.DeleteBatch(delIDs); err != nil {
			t.Fatalf("cycle %d DeleteBatch: %v", cycle, err)
		}
		insertNonScalarVectorBatch(t, col, 0, 10, cycle)
		insertNonScalarVectorBatch(t, col, 40+(cycle-2)*5, 5, cycle)

		if _, err := mgr.CompactStorage(ctx, CompactStorageOptions{
			Mode: backenddb.CompactStorageFull,
		}); err != nil {
			t.Fatalf("cycle %d CompactStorage: %v", cycle, err)
		}

		// Reachability must remain complete with zero unknown segments and zero reclaimable debt.
		dry, err := col.ColumnAssetGC(ctx, ColumnAssetGCOptions{DryRun: true})
		if err != nil {
			t.Fatalf("cycle %d ColumnAssetGC(DryRun): %v", cycle, err)
		}
		if !dry.Plan.Complete || dry.Plan.Segments.Unknown != 0 {
			t.Fatalf("cycle %d reachability poisoned: complete=%t unknown=%d segments=%+v",
				cycle, dry.Plan.Complete, dry.Plan.Segments.Unknown, dry.Plan.Segments)
		}
		if dry.SegmentsEligible != 0 {
			t.Fatalf("cycle %d left %d reclaimable segments uncollected after CompactStorage", cycle, dry.SegmentsEligible)
		}

		files := listSegmentFilesForCollection(t, d, col)
		if len(files) > 12 {
			t.Fatalf("cycle %d segment file leak: got %d files (%v), want <= 12", cycle, len(files), files)
		}

		// Verify vector search remains live and accurate.
		resp, err := col.SearchVectorIndex(VectorIndexSearchOptions{
			IndexName:                 "embedding_graph",
			Query:                     makeDeterministicUnitVec16(5*100 + cycle),
			QueryMode:                 VectorIndexQueryModeQuantizedRerank,
			QuantizedIndexName:        "embedding_u8",
			QuantizedRerankCandidates: 32,
			TopK:                      5,
			EfSearch:                  32,
		})
		if err != nil {
			t.Fatalf("cycle %d SearchVectorIndex: %v", cycle, err)
		}
		if len(resp.Results) == 0 || string(resp.Results[0].ID) != "doc-0005" {
			t.Fatalf("cycle %d SearchVectorIndex top-1 = %+v, want doc-0005", cycle, resp.Results)
		}
	}
}

func TestCompactStorage_SelfHealsPrePoisonedSharedSegment000001(t *testing.T) {
	dir := t.TempDir()
	d, mgr, col := openNonScalarVectorCollectionForSeg1Test(t, dir)
	ctx := context.Background()

	// Seed an unreferenced dead prefix in segment-000001.tca (simulating a
	// prior compaction before the isolated-output fix), then insert one
	// insert-only batch (appends after dead prefix) and build the vector index.
	// Now live_parts=1, mutation_parts=0, unknown_segments=1.
	cfg := *col.Meta().Options.ColumnStore
	if _, err := writeColumnAssetToManagerSegment(
		d.ColumnAssetRootDir(),
		cfg,
		[]byte("dead-prefix-from-prior-compaction-before-fix"),
		ColumnAssetKindTCS1PartImage,
		1,
		99,
		columnAssetM12ASegmentFileID,
	); err != nil {
		t.Fatalf("seed dead prefix in segment-000001.tca: %v", err)
	}
	insertNonScalarVectorBatch(t, col, 0, 30, 1)
	if _, err := col.RebuildVectorIndex("embedding_graph"); err != nil {
		t.Fatalf("RebuildVectorIndex: %v", err)
	}

	dryBefore, err := col.ColumnAssetGC(ctx, ColumnAssetGCOptions{DryRun: true})
	if err != nil {
		t.Fatalf("ColumnAssetGC before: %v", err)
	}
	if dryBefore.Plan.Complete || dryBefore.Plan.Segments.Unknown != 1 {
		t.Fatalf("expected pre-poisoned state (complete=false, unknown=1), got complete=%t unknown=%d",
			dryBefore.Plan.Complete, dryBefore.Plan.Segments.Unknown)
	}

	planBefore, err := mgr.CompactStoragePlan(ctx, CompactStorageOptions{Mode: backenddb.CompactStorageFull})
	if err != nil {
		t.Fatalf("CompactStoragePlan before: %v", err)
	}
	if !planBefore.HasDebt() {
		t.Fatalf("expected CompactStoragePlan.HasDebt() == true for pre-poisoned unknown segment, got false")
	}

	// One CompactStorage call must evacuate the live part out of segment-000001.tca,
	// advance durable fallback, and unlink segment-000001.tca + superseded assets.
	if _, err := mgr.CompactStorage(ctx, CompactStorageOptions{Mode: backenddb.CompactStorageFull}); err != nil {
		t.Fatalf("CompactStorage self-heal: %v", err)
	}

	dryAfter, err := col.ColumnAssetGC(ctx, ColumnAssetGCOptions{DryRun: true})
	if err != nil {
		t.Fatalf("ColumnAssetGC after: %v", err)
	}
	if !dryAfter.Plan.Complete || dryAfter.Plan.Segments.Unknown != 0 || dryAfter.SegmentsEligible != 0 {
		t.Fatalf("expected self-healed state (complete=true, unknown=0, eligible=0), got complete=%t unknown=%d eligible=%d",
			dryAfter.Plan.Complete, dryAfter.Plan.Segments.Unknown, dryAfter.SegmentsEligible)
	}
	for _, f := range listSegmentFilesForCollection(t, d, col) {
		if f == columnAssetSegmentFileName(columnAssetM12ASegmentFileID) {
			t.Fatalf("poisoned %s was not deleted after CompactStorage self-heal", f)
		}
	}

	resp, err := col.SearchVectorIndex(VectorIndexSearchOptions{
		IndexName:                 "embedding_graph",
		Query:                     makeDeterministicUnitVec16(7*100 + 1),
		QueryMode:                 VectorIndexQueryModeQuantizedRerank,
		QuantizedIndexName:        "embedding_u8",
		QuantizedRerankCandidates: 32,
		TopK:                      5,
		EfSearch:                  32,
	})
	if err != nil {
		t.Fatalf("SearchVectorIndex after self-heal: %v", err)
	}
	if len(resp.Results) == 0 || string(resp.Results[0].ID) != "doc-0007" {
		t.Fatalf("SearchVectorIndex after self-heal top-1 = %+v, want doc-0007", resp.Results)
	}
}

func TestColumnStoreCompact_NonScalarVectorCollection_WritesIsolatedSegment(t *testing.T) {
	dir := t.TempDir()
	d, _, col := openNonScalarVectorCollectionForSeg1Test(t, dir)
	ctx := context.Background()

	insertNonScalarVectorBatch(t, col, 0, 30, 1)
	if _, err := col.DeleteBatch([][]byte{[]byte("doc-0000"), []byte("doc-0001")}); err != nil {
		t.Fatalf("DeleteBatch: %v", err)
	}
	insertNonScalarVectorBatch(t, col, 0, 2, 2)

	compactStats, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
		MergeInsertOnlyParts: true,
	})
	if err != nil {
		t.Fatalf("ColumnStoreCompact: %v", err)
	}
	if !compactStats.Compacted {
		t.Fatalf("expected ColumnStoreCompact to compact mutation parts")
	}
	for _, ref := range compactStats.PublishedRefs {
		if ref.FileID == columnAssetM12ASegmentFileID {
			t.Fatalf("compacted ref %+v reused shared segment file_id=%d", ref, columnAssetM12ASegmentFileID)
		}
	}

	// Advancing durable fallback and running ColumnAssetGC WITHOUT CandidateRefs
	// must cleanly delete segment-000001.tca with zero unknown segments.
	if err := col.AdvanceColumnAssetDurableFallback(ctx); err != nil {
		t.Fatalf("AdvanceColumnAssetDurableFallback: %v", err)
	}
	gcStats, err := col.ColumnAssetGC(ctx, ColumnAssetGCOptions{})
	if err != nil {
		t.Fatalf("ColumnAssetGC: %v", err)
	}
	if !gcStats.Plan.Complete || gcStats.Plan.Segments.Unknown != 0 || gcStats.SegmentsDeleted == 0 {
		t.Fatalf("unexpected ColumnAssetGC stats: complete=%t unknown=%d deleted=%d",
			gcStats.Plan.Complete, gcStats.Plan.Segments.Unknown, gcStats.SegmentsDeleted)
	}
	for _, f := range listSegmentFilesForCollection(t, d, col) {
		if f == columnAssetSegmentFileName(columnAssetM12ASegmentFileID) {
			t.Fatalf("shared %s still exists after isolated compaction + GC", f)
		}
	}
}
