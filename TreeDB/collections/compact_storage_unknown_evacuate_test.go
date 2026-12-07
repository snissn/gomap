package collections

import (
	"context"
	"fmt"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
)

func TestCompactStorage_UnknownSegmentEvacuation_StreamsWithoutFullMaterialization(t *testing.T) {
	if !rootpublication.StableRelativeNamespaceSupported() {
		t.Skip("exact column-asset reclamation requires stable relative namespace authority")
	}

	dir := t.TempDir()
	backend, cleanup := openVectorCompactionSoakDB(t, treedb.ProfileCommandWALDurable, dir)
	closedInitial := false
	t.Cleanup(func() {
		if !closedInitial {
			_ = cleanup()
		}
	})

	mgr := NewCollectionManager(backend)
	t.Cleanup(func() {
		if !closedInitial {
			_ = mgr.Close()
		}
	})

	meta := &CollectionMeta{
		Name: "bluesky_like",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			ColumnStore: &ColumnStoreConfig{
				Enabled:                 true,
				RetainedPayload:         ColumnRetainedPayloadNonColumn,
				RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
				Columns: []ColumnStoreColumn{
					{Name: "did", Path: "did", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart},
					{Name: "kind", Path: "kind", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart},
					{Name: "time_us", Path: "time_us", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
					{Name: "collection", Path: "commit.collection", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart},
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

	insertBatch := func(start, count int) {
		t.Helper()
		ids := make([][]byte, count)
		docs := make([][]byte, count)
		for i := 0; i < count; i++ {
			n := start + i
			ids[i] = []byte(fmt.Sprintf("bsky-%08d", n))
			docs[i] = []byte(fmt.Sprintf(
				`{"did":"did:plc:user%06d","kind":"commit","time_us":%d,"commit":{"collection":"app.bsky.feed.post","operation":"create","record":{"text":"hello bluesky world message payload number %08d with some realistic text content"}}}`,
				n%10000, 1700000000000000+int64(n), n,
			))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch(%d..%d): %v", start, start+count, err)
		}
	}

	// Step 1: Insert 50,000 rows in 10 batches into shared segment-000001.tca.
	const initialBatches = 10
	const batchRows = 5000
	for b := 0; b < initialBatches; b++ {
		insertBatch(b*batchRows, batchRows)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if err := backend.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	// Step 2: Run periodic insert-only merge (like JSONBench 100M load) into
	// isolated segments, superseding the old parts in segment-000001.tca.
	ctx := context.Background()
	mergeStats, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
		MergeInsertOnlyParts: true,
		TargetMergedPartRows: 25000,
	})
	if err != nil {
		t.Fatalf("ColumnStoreCompact(MergeInsertOnlyParts): %v", err)
	}
	if !mergeStats.Compacted {
		t.Fatalf("expected initial insert-only merge to compact")
	}

	// Step 3: Insert 1 small live batch (1,000 rows) that appends to
	// segment-000001.tca after the superseded prefix. Now liveParts=3 (<=16),
	// mutationParts=0, and segment-000001.tca is Unknown with ProtectedBytes>0.
	const tailRows = 1000
	insertBatch(initialBatches*batchRows, tailRows)
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush tail: %v", err)
	}
	if err := backend.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint tail: %v", err)
	}

	dryBefore, err := col.ColumnAssetGC(ctx, ColumnAssetGCOptions{DryRun: true})
	if err != nil {
		t.Fatalf("ColumnAssetGC(DryRun) before: %v", err)
	}
	if dryBefore.Plan.Complete || dryBefore.Plan.Segments.Unknown == 0 {
		t.Fatalf("expected Unknown segment before CompactStorage, got complete=%t unknown=%d segments=%+v",
			dryBefore.Plan.Complete, dryBefore.Plan.Segments.Unknown, dryBefore.Plan.Segments)
	}

	runtime.GC()
	var msBefore, msAfter runtime.MemStats
	runtime.ReadMemStats(&msBefore)

	stats, err := mgr.CompactStorage(ctx, CompactStorageOptions{
		Mode: backenddb.CompactStorageFull,
	})
	if err != nil {
		t.Fatalf("CompactStorage: %v", err)
	}

	runtime.ReadMemStats(&msAfter)
	allocDelta := msAfter.TotalAlloc - msBefore.TotalAlloc
	ts := stats.TypedStorage[meta.Name]
	t.Logf("CompactStorage typed_storage=%+v total_alloc_delta=%d bytes (%.2f MiB)",
		ts, allocDelta, float64(allocDelta)/(1024*1024))

	// Verify Unknown segment was evacuated and unlinked cleanly.
	dryAfter, err := col.ColumnAssetGC(ctx, ColumnAssetGCOptions{DryRun: true})
	if err != nil {
		t.Fatalf("ColumnAssetGC(DryRun) after: %v", err)
	}
	if !dryAfter.Plan.Complete || dryAfter.Plan.Segments.Unknown != 0 || dryAfter.SegmentsEligible != 0 {
		t.Fatalf("expected clean reachability after CompactStorage, got complete=%t unknown=%d eligible=%d",
			dryAfter.Plan.Complete, dryAfter.Plan.Segments.Unknown, dryAfter.SegmentsEligible)
	}
	for _, f := range listSegmentFilesForCollection(t, backend, col) {
		if f == columnAssetSegmentFileName(columnAssetM12ASegmentFileID) {
			t.Fatalf("evacuated %s was not unlinked", f)
		}
	}

	// Evacuation MUST stream via ColumnAssetRewrite rather than materializing
	// the entire collection via ColumnStoreCompact(Force: true).
	if ts.PartsCompacted {
		t.Fatalf("expected streaming ColumnAssetRewrite evacuation (PartsCompacted=false), got PartsCompacted=true (full collection materialization)")
	}
	if ts.RewriteSegmentsRewritten == 0 {
		t.Fatalf("expected RewriteSegmentsRewritten > 0 for unknown-segment evacuation, got %+v", ts)
	}
	// Verify all rows remain readable after evacuation.
	totalRows := initialBatches*batchRows + tailRows
	for _, idx := range []int{0, 12345, 49999, 50000, totalRows - 1} {
		id := []byte(fmt.Sprintf("bsky-%08d", idx))
		doc, err := col.Get(id)
		if err != nil || len(doc) == 0 {
			t.Fatalf("Get(%s) after evacuation failed: len=%d err=%v", id, len(doc), err)
		}
	}

	// Close and reopen the database to verify that the remapped manifest and
	// copied column assets are durable and recoverable after reopening.
	if err := mgr.Close(); err != nil {
		t.Fatalf("Close manager before reopen: %v", err)
	}
	if err := cleanup(); err != nil {
		t.Fatalf("Close DB before reopen: %v", err)
	}
	closedInitial = true

	reopenedBackend, reopenedCleanup := openVectorCompactionSoakDB(t, treedb.ProfileCommandWALDurable, dir)
	t.Cleanup(func() { _ = reopenedCleanup() })
	reopenedMgr := NewCollectionManager(reopenedBackend)
	t.Cleanup(func() { _ = reopenedMgr.Close() })
	reopenedCol, err := reopenedMgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection after reopen: %v", err)
	}

	dryReopen, err := reopenedCol.ColumnAssetGC(ctx, ColumnAssetGCOptions{DryRun: true})
	if err != nil {
		t.Fatalf("ColumnAssetGC(DryRun) after reopen: %v", err)
	}
	if !dryReopen.Plan.Complete || dryReopen.Plan.Segments.Unknown != 0 || dryReopen.SegmentsEligible != 0 {
		t.Fatalf("expected clean reachability after reopen, got complete=%t unknown=%d eligible=%d",
			dryReopen.Plan.Complete, dryReopen.Plan.Segments.Unknown, dryReopen.SegmentsEligible)
	}
	for _, idx := range []int{0, 12345, 49999, 50000, totalRows - 1} {
		id := []byte(fmt.Sprintf("bsky-%08d", idx))
		doc, err := reopenedCol.Get(id)
		if err != nil || len(doc) == 0 {
			t.Fatalf("Get(%s) after reopen failed: len=%d err=%v", id, len(doc), err)
		}
	}
	// Verify remapped typed-column assets across all retained parts after reopen.
	reopenSummary, err := reopenedCol.inspectTypedStorageManifestSummary(ctx)
	if err != nil {
		t.Fatalf("inspectTypedStorageManifestSummary after reopen: %v", err)
	}
	if reopenSummary.liveParts != 3 {
		t.Fatalf("reopened manifest liveParts=%d, want 3", reopenSummary.liveParts)
	}
	reopenCount, err := reopenedCol.CountDocuments(ctx, DocumentFilter{}, CountOptions{})
	if err != nil {
		t.Fatalf("CountDocuments after reopen: %v", err)
	}
	if reopenCount.Count != int64(totalRows) {
		t.Fatalf("reopened CountDocuments=%d, want %d", reopenCount.Count, totalRows)
	}
	reopenFiltered, err := reopenedCol.CountDocuments(ctx, DocumentFilter{
		Predicates: []FieldPredicate{{
			Field: "time_us",
			Op:    FilterOpGte,
			Value: FieldInt64(1700000000000000),
		}},
	}, CountOptions{})
	if err != nil {
		t.Fatalf("CountDocuments(time_us>=1700000000000000) after reopen: %v", err)
	}
	if reopenFiltered.Count != int64(totalRows) {
		t.Fatalf("reopened filtered CountDocuments=%d, want %d", reopenFiltered.Count, totalRows)
	}
}

func TestBgStorageMaintain_ConcurrentBulkInsertAndPeriodicMerge_BoundedEvacuation(t *testing.T) {
	if !rootpublication.StableRelativeNamespaceSupported() {
		t.Skip("exact column-asset reclamation requires stable relative namespace authority")
	}

	dir := t.TempDir()
	backend, cleanup := openVectorCompactionSoakDB(t, treedb.ProfileCommandWALDurable, dir)
	t.Cleanup(func() { _ = cleanup() })

	mgr := NewCollectionManager(backend)
	t.Cleanup(func() { _ = mgr.Close() })

	meta := &CollectionMeta{
		Name: "bluesky_concurrent",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			ColumnStore: &ColumnStoreConfig{
				Enabled:                 true,
				RetainedPayload:         ColumnRetainedPayloadNonColumn,
				RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
				Columns: []ColumnStoreColumn{
					{Name: "did", Path: "did", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart},
					{Name: "time_us", Path: "time_us", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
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

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var maintErr atomic.Value
	var maintPasses atomic.Int64
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-ctx.Done():
				return
			default:
			}
			plan, err := mgr.planCollectionStorageMaintenance(ctx)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				maintErr.Store(fmt.Errorf("planCollectionStorageMaintenance: %w", err))
				return
			}
			if plan.StructuralDebt || plan.HasPendingOverlays || plan.ReclaimableBytes > 0 {
				if _, err := mgr.runCollectionStorageMaintenance(ctx); err != nil {
					if ctx.Err() != nil {
						return
					}
					maintErr.Store(fmt.Errorf("runCollectionStorageMaintenance: %w", err))
					return
				}
				maintPasses.Add(1)
			}
			time.Sleep(15 * time.Millisecond)
		}
	}()

	const totalBatches = 16
	const batchRows = 500
	for b := 0; b < totalBatches; b++ {
		ids := make([][]byte, batchRows)
		docs := make([][]byte, batchRows)
		for i := 0; i < batchRows; i++ {
			n := b*batchRows + i
			ids[i] = []byte(fmt.Sprintf("conc-%08d", n))
			docs[i] = []byte(fmt.Sprintf(`{"did":"did:plc:u%04d","time_us":%d,"text":"concurrent payload %d"}`, n%1000, 1700000000000+int64(n), n))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			cancel()
			wg.Wait()
			t.Fatalf("InsertBatch %d: %v", b, err)
		}
		if (b+1)%4 == 0 {
			if err := col.Flush(); err != nil {
				cancel()
				wg.Wait()
				t.Fatalf("Flush %d: %v", b, err)
			}
			if err := backend.Checkpoint(); err != nil {
				cancel()
				wg.Wait()
				t.Fatalf("Checkpoint %d: %v", b, err)
			}
			if _, err := col.ColumnStoreCompact(context.Background(), ColumnStoreCompactOptions{
				MergeInsertOnlyParts: true,
				TargetMergedPartRows: 1500,
			}); err != nil {
				cancel()
				wg.Wait()
				t.Fatalf("periodic ColumnStoreCompact %d: %v", b, err)
			}
		}
	}

	cancel()
	wg.Wait()
	if v := maintErr.Load(); v != nil {
		t.Fatalf("concurrent bg maintenance failed: %v", v)
	}
	t.Logf("concurrent bg maintenance completed %d passes cleanly", maintPasses.Load())

	// Final CompactStorage must converge cleanly with 0 unknown segments.
	if err := col.Flush(); err != nil {
		t.Fatalf("final Flush: %v", err)
	}
	if err := backend.RefreshCommandWALCheckpointFallback(); err != nil {
		t.Fatalf("final RefreshCommandWALCheckpointFallback: %v", err)
	}
	if err := backend.Checkpoint(); err != nil {
		t.Fatalf("final Checkpoint: %v", err)
	}
	if err := backend.CleanupCommandWALCoveredSegmentsAtCheckpoint(false); err != nil {
		t.Fatalf("final CleanupCommandWALCoveredSegmentsAtCheckpoint: %v", err)
	}
	var csStats CompactStorageStats
	for pass := 0; pass < 2; pass++ {
		csStats, err = mgr.CompactStorage(context.Background(), CompactStorageOptions{
			Mode: backenddb.CompactStorageFull,
		})
		if err != nil {
			t.Fatalf("final CompactStorage pass %d: %v", pass+1, err)
		}
		if !csStats.HasDebt() {
			break
		}
	}
	t.Logf("final CompactStorage typed_storage=%+v", csStats.TypedStorage[meta.Name])
	dry, err := col.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{DryRun: true, SegmentDetails: true})
	if err != nil {
		t.Fatalf("final ColumnAssetGC(DryRun): %v", err)
	}
	if !dry.Plan.Complete || dry.Plan.Segments.Unknown != 0 {
		t.Fatalf("expected complete reachability with 0 unknown segments, got complete=%t unknown=%d eligible=%d",
			dry.Plan.Complete, dry.Plan.Segments.Unknown, dry.SegmentsEligible)
	}
	for _, idx := range []int{0, 1999, 4500, totalBatches*batchRows - 1} {
		id := []byte(fmt.Sprintf("conc-%08d", idx))
		doc, err := col.Get(id)
		if err != nil || len(doc) == 0 {
			t.Fatalf("Get(%s) after concurrent load+maintenance: len=%d err=%v", id, len(doc), err)
		}
	}
}

func TestColumnAssetRewriteEligibleSegments_EvacuateUnknownRules(t *testing.T) {
	segDir := t.TempDir()
	seg1Name := columnAssetSegmentFileName(1)
	seg1Path := filepath.Join(segDir, seg1Name)
	ref := ColumnAssetRef{
		Kind:       ColumnAssetKindTCS1PartImage,
		Namespace:  "ns",
		Generation: 1,
		PartID:     1,
		FileID:     1,
		Offset:     64,
		Length:     128,
		Checksum:   1,
	}
	plan := ColumnAssetReachabilityPlan{
		Namespace: "ns",
		Segments: ColumnAssetReachabilitySegmentStats{
			Unknown: 1,
		},
		SegmentEntries: []ColumnAssetReachabilitySegmentEntry{{
			Namespace:      "ns",
			FileID:         1,
			Path:           seg1Path,
			Bytes:          192,
			Status:         ColumnAssetReachabilitySegmentUnknown,
			ProtectedBytes: 128,
			UnknownBytes:   64,
			RefCount:       1,
		}},
	}

	// Default (evacuateUnknown=false) must NOT select Unknown segments.
	masksActive := map[ColumnAssetRef]columnAssetReachabilitySourceMask{
		ref: columnAssetReachabilitySourceActiveManifestMask,
	}
	if got := columnAssetRewriteEligibleSegmentsWithOptions(segDir, plan, masksActive, false); len(got) != 0 {
		t.Fatalf("evacuateUnknown=false selected %d segments, want 0", len(got))
	}

	// evacuateUnknown=true selects Unknown segment with active manifest refs.
	if got := columnAssetRewriteEligibleSegmentsWithOptions(segDir, plan, masksActive, true); len(got) != 1 {
		t.Fatalf("evacuateUnknown=true selected %d segments, want 1", len(got))
	}

	// Snapshot/durable-fallback and mapped-resource pins do not block Unknown evacuation.
	masksPinned := map[ColumnAssetRef]columnAssetReachabilitySourceMask{
		ref: columnAssetReachabilitySourceActiveManifestMask |
			columnAssetReachabilitySourcePinnedSnapshotMask |
			columnAssetReachabilitySourceMappedResourcePinMask,
	}
	if got := columnAssetRewriteEligibleSegmentsWithOptions(segDir, plan, masksPinned, true); len(got) != 1 {
		t.Fatalf("evacuateUnknown=true with snapshot/mapped pin selected %d segments, want 1", len(got))
	}

	// In-flight write/prepared/quarantine pins MUST still block Unknown evacuation.
	for _, blocking := range []columnAssetReachabilitySourceMask{
		columnAssetReachabilitySourcePendingPublishMask,
		columnAssetReachabilitySourcePreparedAssetMask,
		columnAssetReachabilitySourcePreparedQueryMask,
		columnAssetReachabilitySourceQuarantineMask,
	} {
		masksBlocked := map[ColumnAssetRef]columnAssetReachabilitySourceMask{
			ref: columnAssetReachabilitySourceActiveManifestMask | blocking,
		}
		if got := columnAssetRewriteEligibleSegmentsWithOptions(segDir, plan, masksBlocked, true); len(got) != 0 {
			t.Fatalf("evacuateUnknown=true with blocking mask %#x selected %d segments, want 0", blocking, len(got))
		}
	}
}
