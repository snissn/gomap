package db

import (
	"bytes"
	"context"
	"fmt"
	"reflect"
	"testing"

	"github.com/snissn/gomap/TreeDB/internal/leafrefscan"
	"github.com/snissn/gomap/TreeDB/page"
)

func TestMaintenanceReachabilityCollectorsSharePageWalkAndMatchStandaloneConsumers(t *testing.T) {
	db, leafLog := openLeafGenerationGCTestDB(t)

	grouped := appendPointersInNewSegment(t, db.dir, 0, 1, 410_000, 1, func(int) []byte {
		return bytes.Repeat([]byte("maintenance-reachability-grouped|"), 32)
	})[0]
	if err := db.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	writeLeafGenerationKeys(t, db, "base", 1024, 'a')
	b := db.NewBatch().(*Batch)
	recordLen := page.ValuePtrRecordLength(grouped)
	for i := 0; i < 3; i++ {
		ptr := grouped
		ptr.Length = page.ValuePtrMarkGrouped(recordLen, uint8(i))
		if err := b.SetPointer([]byte(fmt.Sprintf("grouped/%d", i)), ptr); err != nil {
			t.Fatalf("SetPointer grouped %d: %v", i, err)
		}
	}
	if err := b.Set([]byte("inline"), []byte("value")); err != nil {
		t.Fatalf("Set inline: %v", err)
	}
	if err := b.WriteSync(); err != nil {
		t.Fatalf("WriteSync: %v", err)
	}
	closeNoErr(t, b)
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf: %v", err)
	}
	writeLeafGenerationKeys(t, db, "current", 1, 'z')

	wantRefs, _, err := db.scanValueLogRefCounts(context.Background())
	if err != nil {
		t.Fatalf("standalone ref counts: %v", err)
	}
	wantLive, err := db.estimateValueLogLiveBytesBySegment(context.Background())
	if err != nil {
		t.Fatalf("standalone live bytes: %v", err)
	}
	snap := db.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	defer closeNoErr(t, snap)
	wantLeaf, err := db.scanLeafGenerationLiveStats(context.Background(), snap)
	if err != nil {
		t.Fatalf("standalone leaf-generation totals: %v", err)
	}

	got, err := db.maintenanceReachabilityScan(context.Background(), snap, maintenanceReachabilityScanOptions{
		Collectors: maintenanceReachabilityValueLogRefCounts |
			maintenanceReachabilityValueLogLiveBytes |
			maintenanceReachabilityLeafGenerationTotals,
	})
	if err != nil {
		t.Fatalf("maintenanceReachabilityScan: %v", err)
	}
	if !reflect.DeepEqual(got.valueLogRefCounts, wantRefs) {
		t.Fatalf("ref counts mismatch: combined=%v standalone=%v", got.valueLogRefCounts, wantRefs)
	}
	if !reflect.DeepEqual(got.valueLogLiveBytesBySegment, wantLive) {
		t.Fatalf("live bytes mismatch: combined=%v standalone=%v", got.valueLogLiveBytesBySegment, wantLive)
	}
	if !reflect.DeepEqual(got.leafGenerationLive, wantLeaf) {
		t.Fatalf("leaf-generation totals mismatch: combined=%v standalone=%v", got.leafGenerationLive, wantLeaf)
	}
	if got.valueLogRefCounts[grouped.FileID] != 3 {
		t.Fatalf("grouped ref count=%d want 3", got.valueLogRefCounts[grouped.FileID])
	}
	if got.valueLogLiveBytesBySegment[grouped.FileID] != (int64(recordLen) + 4) {
		t.Fatalf("grouped live bytes=%d want physical record=%d", got.valueLogLiveBytesBySegment[grouped.FileID], int64(recordLen)+4)
	}
	if got.counters.SharedScans != 1 || got.counters.PagesVisited == 0 {
		t.Fatalf("shared traversal counters=%+v", got.counters)
	}
}

func TestMaintenanceReachabilityCollectorSelectionSkipsUnusedWork(t *testing.T) {
	db, _ := openLeafGenerationGCTestDB(t)
	ptr := appendPointersInNewSegment(t, db.dir, 0, 1, 420_000, 1, func(int) []byte {
		return bytes.Repeat([]byte("maintenance-reachability-selection|"), 32)
	})[0]
	if err := db.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}
	b := db.NewBatch().(*Batch)
	if err := b.SetPointer([]byte("pointer"), ptr); err != nil {
		t.Fatalf("SetPointer: %v", err)
	}
	if err := b.WriteSync(); err != nil {
		t.Fatalf("WriteSync: %v", err)
	}
	closeNoErr(t, b)
	writeLeafGenerationKeys(t, db, "leaf", 512, 'l')

	snap := db.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	defer closeNoErr(t, snap)
	got, err := db.maintenanceReachabilityScan(context.Background(), snap, maintenanceReachabilityScanOptions{
		Collectors: maintenanceReachabilityValueLogRefCounts,
	})
	if err != nil {
		t.Fatalf("maintenanceReachabilityScan ref-only: %v", err)
	}
	if got.valueLogRefCounts[ptr.FileID] != 1 {
		t.Fatalf("ref count=%d want 1", got.valueLogRefCounts[ptr.FileID])
	}
	if got.valueLogLiveBytesBySegment != nil {
		t.Fatalf("live-byte collector unexpectedly initialized: %v", got.valueLogLiveBytesBySegment)
	}
	if got.leafGenerationLive.Generations != nil {
		t.Fatalf("leaf collector unexpectedly initialized: %v", got.leafGenerationLive)
	}
	if got.recordLengthLookups != 0 || got.leafFrameProjections != 0 {
		t.Fatalf("unused collector work: record lengths=%d leaf frames=%d", got.recordLengthLookups, got.leafFrameProjections)
	}
}

func TestScanValueLogRefCountsUsesSharedCollectorAndPreservesHook(t *testing.T) {
	db, _ := openLeafGenerationGCTestDB(t)
	ptr := appendPointersInNewSegment(t, db.dir, 0, 1, 430_000, 1, func(int) []byte {
		return bytes.Repeat([]byte("maintenance-reachability-ref-migration|"), 32)
	})[0]
	if err := db.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}
	b := db.NewBatch().(*Batch)
	if err := b.SetPointer([]byte("pointer"), ptr); err != nil {
		t.Fatalf("SetPointer: %v", err)
	}
	if err := b.WriteSync(); err != nil {
		t.Fatalf("WriteSync: %v", err)
	}
	closeNoErr(t, b)
	ctx := context.Background()

	var hookCalls int
	restore := registerScanValueLogRefCountsHook(func() { hookCalls++ })
	defer restore()

	got, gotSeq, err := db.scanValueLogRefCounts(ctx)
	if err != nil {
		t.Fatalf("scanValueLogRefCounts: %v", err)
	}
	if hookCalls != 1 {
		t.Fatalf("scan hook calls=%d want 1", hookCalls)
	}
	if gotSeq != db.State().CommitSeq {
		t.Fatalf("commit sequence=%d want published %d", gotSeq, db.State().CommitSeq)
	}
	if got[ptr.FileID] != 1 {
		t.Fatalf("ref count for segment %d=%d want 1", ptr.FileID, got[ptr.FileID])
	}
}

func clearRewritePlanLiveBytesCacheForTest(db *DB) {
	db.rewritePlanLiveBytesMu.Lock()
	db.rewritePlanLiveBytesCache = valueLogRewriteLiveBytesCache{}
	db.rewritePlanLiveBytesMu.Unlock()
}

func TestEstimateValueLogLiveBytesBySegmentUsesSharedCollectorAndCaches(t *testing.T) {
	db, _ := openLeafGenerationGCTestDB(t)
	grouped := appendPointersInNewSegment(t, db.dir, 0, 1, 440_000, 1, func(int) []byte {
		return bytes.Repeat([]byte("maintenance-reachability-live-migration|"), 32)
	})[0]
	if err := db.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}
	b := db.NewBatch().(*Batch)
	recordLen := page.ValuePtrRecordLength(grouped)
	for i := 0; i < 3; i++ {
		ptr := grouped
		ptr.Length = page.ValuePtrMarkGrouped(recordLen, uint8(i))
		if err := b.SetPointer([]byte(fmt.Sprintf("grouped-live/%d", i)), ptr); err != nil {
			t.Fatalf("SetPointer grouped %d: %v", i, err)
		}
	}
	if err := b.WriteSync(); err != nil {
		t.Fatalf("WriteSync: %v", err)
	}
	closeNoErr(t, b)
	ctx := context.Background()

	clearRewritePlanLiveBytesCacheForTest(db)
	var hookCalls int
	restore := registerRewritePlanLiveEstimateHook(func() { hookCalls++ })
	defer restore()
	got, err := db.estimateValueLogLiveBytesBySegment(ctx)
	if err != nil {
		t.Fatalf("estimateValueLogLiveBytesBySegment: %v", err)
	}
	if hookCalls != 1 {
		t.Fatalf("uncached live-estimate hook calls=%d want 1", hookCalls)
	}
	if got[grouped.FileID] != (int64(recordLen) + 4) {
		t.Fatalf("grouped live bytes=%d want physical record=%d", got[grouped.FileID], int64(recordLen)+4)
	}
	if _, err := db.estimateValueLogLiveBytesBySegment(ctx); err != nil {
		t.Fatalf("cached estimateValueLogLiveBytesBySegment: %v", err)
	}
	if hookCalls != 1 {
		t.Fatalf("cached live estimate reran scanner: hook calls=%d want 1", hookCalls)
	}
}

func TestEstimateValueLogLiveBytesBySegmentRefreshesOnceOnMissingSnapshotFile(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Options{
		Dir:                        dir,
		Durability:                 DurabilityWALOffRelaxed,
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: true,
		LeafPrefixCompression:      true,
		IndexColumnarLeaves:        true,
		IndexPackedValuePtr:        true,
		LeafPageReadCacheEntries:   -1,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	leafLog := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
	leafLog.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 0)
	db.SetLeafPageLog(leafLog)
	t.Cleanup(func() { closeNoErr(t, leafLog) })
	t.Cleanup(func() { closeNoErr(t, db) })
	ptr := appendPointersInNewSegment(t, db.dir, 0, 1, 450_000, 1, func(int) []byte {
		return bytes.Repeat([]byte("maintenance-reachability-live-refresh|"), 32)
	})[0]
	if err := db.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}
	b := db.NewBatch().(*Batch)
	if err := b.SetPointer([]byte("refresh-pointer"), ptr); err != nil {
		t.Fatalf("SetPointer: %v", err)
	}
	if err := b.WriteSync(); err != nil {
		t.Fatalf("WriteSync: %v", err)
	}
	closeNoErr(t, b)
	writeLeafGenerationKeys(t, db, "refresh-outer-leaf", 1024, 'r')

	clearRewritePlanLiveBytesCacheForTest(db)
	forceStalePublishedValueLogSetForReadRetryTest(t, db)
	refreshBefore := db.valueLogManager.RefreshScanCount()
	var hookCalls int
	restore := registerRewritePlanLiveEstimateHook(func() { hookCalls++ })
	defer restore()

	got, err := db.estimateValueLogLiveBytesBySegment(context.Background())
	if err != nil {
		t.Fatalf("estimateValueLogLiveBytesBySegment after stale set: %v", err)
	}
	if gotRefreshes := db.valueLogManager.RefreshScanCount() - refreshBefore; gotRefreshes != 1 {
		t.Fatalf("refresh scans=%d want 1", gotRefreshes)
	}
	if hookCalls != 2 {
		t.Fatalf("uncached live-estimate hook calls=%d want initial attempt plus retry", hookCalls)
	}
	if want := int64(page.ValuePtrRecordLength(ptr)) + 4; got[ptr.FileID] != want {
		t.Fatalf("live bytes for refreshed segment=%d want %d", got[ptr.FileID], want)
	}
}

func TestMaintenanceReachabilityLeafSubtreeCachePolicy(t *testing.T) {
	db, _ := openLeafGenerationGCTestDB(t)
	writeLeafGenerationKeys(t, db, "cache", 1024, 'c')
	snap := db.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	defer closeNoErr(t, snap)

	scan := func(disable bool) maintenanceReachabilityResult {
		t.Helper()
		got, err := db.maintenanceReachabilityScan(context.Background(), snap, maintenanceReachabilityScanOptions{
			Collectors:              maintenanceReachabilityLeafGenerationTotals,
			DisableLeafSubtreeCache: disable,
		})
		if err != nil {
			t.Fatalf("maintenanceReachabilityScan disable=%v: %v", disable, err)
		}
		return got
	}

	db.clearLeafGenerationReachabilityCaches()
	if first := scan(false); first.counters.PagesVisited == 0 {
		t.Fatalf("cold cached scan visited no pages: %+v", first.counters)
	}
	if second := scan(false); second.counters.PagesVisited != 0 || second.counters.MemoHits == 0 {
		t.Fatalf("warm cached scan did not reuse root subtree: %+v", second.counters)
	}

	db.clearLeafGenerationReachabilityCaches()
	if first := scan(true); first.counters.PagesVisited == 0 {
		t.Fatalf("first uncached scan visited no pages: %+v", first.counters)
	}
	if second := scan(true); second.counters.PagesVisited == 0 {
		t.Fatalf("disabled cache unexpectedly reused subtree: %+v", second.counters)
	}
}

func TestScanCandidateExternalReferencesCompressedOuterLeavesDoNotPopulatePointReadCache(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Options{
		Dir:                        dir,
		Durability:                 DurabilityWALOffRelaxed,
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: true,
		LeafPrefixCompression:      true,
		IndexColumnarLeaves:        true,
		IndexPackedValuePtr:        true,
		LeafPageReadCacheEntries:   -1,
		ValueLog: ValueLogOptions{
			Compression:   ValueLogCompressionAuto,
			ReadIntegrity: IntegritySkipChecksums,
		},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	leafLog, err := NewStandaloneLeafPageLog(dir, StandaloneLeafPageLogOptions{
		Compression: ValueLogCompressionAuto,
	})
	if err != nil {
		closeNoErr(t, db)
		t.Fatalf("NewStandaloneLeafPageLog: %v", err)
	}
	db.SetLeafPageLog(leafLog)
	defer closeNoErr(t, leafLog)
	defer closeNoErr(t, db)
	writeLeafGenerationKeys(t, db, "compressed-scan", 2048, 'c')

	// Reset any entries admitted while the write published its durable root. The
	// maintenance scan is a one-pass projection and must not displace the point-
	// read working set with every compressed outer-leaf frame it encounters.
	db.valueLogManager.SetGroupedFrameCacheEntries(0)
	db.valueLogManager.SetGroupedFrameCacheEntries(2048)
	snap := db.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	defer closeNoErr(t, snap)
	var grouped page.LeafLogPtr
	if err := leafrefscan.WalkRoots(context.Background(), []uint64{snap.state.RootPageID}, snap.idx.pager.Get, nil, func(ptr page.LeafLogPtr) error {
		if grouped.FileID == 0 && page.ValuePtrIsGrouped(ptr.ValuePtr()) {
			grouped = ptr
		}
		return nil
	}); err != nil {
		t.Fatalf("walk outer-leaf refs: %v", err)
	}
	if grouped.FileID == 0 {
		t.Fatal("fixture produced no grouped outer-leaf pointer")
	}
	if data, _, err := db.valueLogManager.ReadUnsafeTo(grouped.ValuePtr(), make([]byte, 0, page.PageSize)); err != nil {
		t.Fatalf("probe compressed grouped outer leaf: %v", err)
	} else if len(data) != page.PageSize {
		t.Fatalf("probe outer leaf size=%d want %d", len(data), page.PageSize)
	}
	if probe := db.valueLogManager.GroupedFrameCacheDetailedStats(); probe.Stores == 0 {
		t.Fatalf("fixture grouped frame was not compressed/cacheable: %+v", probe)
	}
	db.valueLogManager.SetGroupedFrameCacheEntries(0)
	db.valueLogManager.SetGroupedFrameCacheEntries(2048)

	references, err := db.scanCandidateExternalReferencesV1(snap)
	if err != nil {
		t.Fatalf("scanCandidateExternalReferencesV1: %v", err)
	}
	if len(references) == 0 {
		t.Fatal("candidate scan reported no outer-leaf segment dependencies")
	}
	stats := db.valueLogManager.GroupedFrameCacheDetailedStats()
	if stats.Stores != 0 || stats.Entries != 0 || stats.RetainedBytes != 0 {
		t.Fatalf("one-pass maintenance scan polluted grouped point-read cache: %+v", stats)
	}
}

func TestScanLeafGenerationLiveStatsUsesPublishedViewWhenOptionDisabled(t *testing.T) {
	db, _ := openLeafGenerationGCTestDB(t)
	writeLeafGenerationKeys(t, db, "published-view", 512, 'p')

	snap := db.AcquireSnapshot()
	if snap == nil || snap.state == nil || snap.state.LeafGenerations == nil {
		t.Fatal("expected snapshot with published leaf-generation state")
	}
	defer closeNoErr(t, snap)

	db.indexOuterLeavesInValueLog = false
	stats, err := db.scanLeafGenerationLiveStats(context.Background(), snap)
	if err != nil {
		t.Fatalf("scanLeafGenerationLiveStats: %v", err)
	}
	livePages := 0
	for _, totals := range stats.Generations {
		livePages += totals.LivePages
	}
	if livePages == 0 {
		t.Fatalf("published leaf-generation view was ignored: %+v", stats.Generations)
	}
}

func TestCollectRetainedValueLogLiveIDs_IncludesValueLogLeafLogAndProtectedRoots(t *testing.T) {
	db, _ := openLeafGenerationGCTestDB(t)
	ptr := appendPointersInNewSegment(t, db.dir, 0, 1, 450_000, 1, func(int) []byte {
		return bytes.Repeat([]byte("retained-live-id-value|"), 32)
	})[0]
	if err := db.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}
	b := db.NewBatch().(*Batch)
	b.SetPointer([]byte("live-value-key"), ptr)
	if err := b.WriteSync(); err != nil {
		_ = b.Close()
		t.Fatalf("WriteSync: %v", err)
	}
	if err := b.Close(); err != nil {
		t.Fatalf("batch Close: %v", err)
	}
	writeLeafGenerationKeys(t, db, "retained-leaf-", 128, 'r')

	snap := db.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	defer closeNoErr(t, snap)
	wantScan, err := db.maintenanceReachabilityScan(context.Background(), snap, maintenanceReachabilityScanOptions{
		Collectors: maintenanceReachabilityValueLogRefCounts | maintenanceReachabilityLeafFileIDs,
	})
	if err != nil {
		t.Fatalf("maintenanceReachabilityScan: %v", err)
	}
	if len(wantScan.leafFileIDs) == 0 {
		t.Fatal("expected at least one leaf_vlog file ID")
	}

	got, gotStats, err := db.CollectRetainedValueLogLiveIDs(context.Background(), nil)
	if err != nil {
		t.Fatalf("CollectRetainedValueLogLiveIDs: %v", err)
	}
	if gotStats.FromTracker || gotStats.Records == 0 || gotStats.ValuePointerRecords == 0 || gotStats.OuterLeafRecords == 0 || gotStats.OuterLeafBytes == 0 {
		t.Fatalf("expected non-zero full-scan stats in outer-leaf mode, got %+v", gotStats)
	}
	if _, ok := got[ptr.FileID]; !ok {
		t.Fatalf("missing value_vlog file ID %d in live set %v", ptr.FileID, got)
	}
	for leafID := range wantScan.leafFileIDs {
		wantID := page.ValueLogFileID(leafID)
		if _, ok := got[wantID]; ok {
			t.Fatalf("primary root leaf_vlog file ID %d (raw %d) should be excluded in split mode, got %v", wantID, leafID, got)
		}
	}

	// Verify a detached protected root's pointer is also preserved when passed.
	detachedPtr := appendPointersInNewSegment(t, db.dir, 0, 2, 460_000, 1, func(int) []byte {
		return bytes.Repeat([]byte("detached-protected-root|"), 32)
	})[0]
	if err := db.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet(detached): %v", err)
	}
	oldRoot := snap.state.RootPageID
	b2 := db.NewBatch().(*Batch)
	b2.SetPointer([]byte("detached-only-key"), detachedPtr)
	if err := b2.WriteSync(); err != nil {
		_ = b2.Close()
		t.Fatalf("WriteSync(detached): %v", err)
	}
	_ = b2.Close()
	detachedRoot := db.State().RootPageID
	if detachedRoot == oldRoot {
		t.Fatal("expected new root after detached write")
	}
	b3 := db.NewBatch().(*Batch)
	if err := b3.Delete([]byte("detached-only-key")); err != nil {
		_ = b3.Close()
		t.Fatalf("Delete(detached): %v", err)
	}
	if err := b3.WriteSync(); err != nil {
		_ = b3.Close()
		t.Fatalf("WriteSync(delete): %v", err)
	}
	_ = b3.Close()

	withoutProtected, _, err := db.CollectRetainedValueLogLiveIDs(context.Background(), nil)
	if err != nil {
		t.Fatalf("CollectRetainedValueLogLiveIDs(withoutProtected): %v", err)
	}
	if _, ok := withoutProtected[detachedPtr.FileID]; ok {
		t.Fatalf("expected deleted pointer file ID %d to be absent without protected root", detachedPtr.FileID)
	}
	withProtected, _, err := db.CollectRetainedValueLogLiveIDs(context.Background(), func() ([]uint64, []uint64) {
		return []uint64{detachedRoot}, nil
	})
	if err != nil {
		t.Fatalf("CollectRetainedValueLogLiveIDs(withProtected): %v", err)
	}
	if _, ok := withProtected[detachedPtr.FileID]; !ok {
		t.Fatalf("expected protected root %d to keep file ID %d live", detachedRoot, detachedPtr.FileID)
	}
}

func BenchmarkMaintenanceReachability(b *testing.B) {
	db := openCompactStorageAuditBenchmarkFixture(b, 4096, 256)
	ctx := context.Background()

	b.Run("ref_counts", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			snap := db.AcquireSnapshot()
			if snap == nil {
				b.Fatal("AcquireSnapshot returned nil")
			}
			_, err := db.maintenanceReachabilityScan(ctx, snap, maintenanceReachabilityScanOptions{
				Collectors: maintenanceReachabilityValueLogRefCounts,
			})
			if closeErr := snap.Close(); closeErr != nil {
				b.Fatalf("close snapshot: %v", closeErr)
			}
			if err != nil {
				b.Fatalf("maintenanceReachabilityScan: %v", err)
			}
		}
	})
	b.Run("live_bytes", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			clearRewritePlanLiveBytesCacheForTest(db)
			b.StartTimer()
			if _, err := db.estimateValueLogLiveBytesBySegment(ctx); err != nil {
				b.Fatalf("estimateValueLogLiveBytesBySegment: %v", err)
			}
		}
	})
	b.Run("leaf_generation", func(b *testing.B) {
		snap := db.AcquireSnapshot()
		if snap == nil {
			b.Fatal("AcquireSnapshot returned nil")
		}
		defer func() { _ = snap.Close() }()
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, err := db.scanLeafGenerationLiveStatsWithOptions(ctx, snap, leafGenerationLiveStatsScanOptions{DisableCache: true}); err != nil {
				b.Fatalf("scanLeafGenerationLiveStatsWithOptions: %v", err)
			}
		}
	})
	b.Run("all_collectors", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			in, err := db.acquireCompactStorageAuditInput(CompactStorageOptions{})
			if err != nil {
				b.Fatalf("acquireCompactStorageAuditInput: %v", err)
			}
			raw, scanErr := db.scanCompactStorageAudit(ctx, in)
			raw.countRecords.close()
			err = scanErr
			in.close()
			if err != nil {
				b.Fatalf("scanCompactStorageAudit: %v", err)
			}
		}
	})
}

func TestCompactStorageAuditAndRetainedLiveIDsSkipOuterLeavesWithoutOrdinaryValueLog(t *testing.T) {
	db, leafLog := openLeafGenerationGCTestDB(t)

	// Write enough inline keys across two leaf generations so outer leaves exist
	// in leaf_vlog/, while value_vlog/ has ZERO ordinary value-log segments.
	writeLeafGenerationKeys(t, db, "gen1", 1024, 'a')
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf: %v", err)
	}
	writeLeafGenerationKeys(t, db, "gen2", 512, 'b')

	ctx := context.Background()
	snap := db.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	wantLeaf, err := db.scanLeafGenerationLiveStats(ctx, snap)
	if closeErr := snap.Close(); closeErr != nil {
		t.Fatalf("close snapshot: %v", closeErr)
	}
	if err != nil {
		t.Fatalf("scanLeafGenerationLiveStats: %v", err)
	}
	if len(wantLeaf.Generations) == 0 {
		t.Fatalf("expected non-empty leaf generation live stats")
	}

	// 1. scanCompactStorageAudit must not decompress/scan outer leaves when no
	// ordinary value_vlog segments exist, while still computing exact
	// leafGenerationLive totals from internal nodes.
	var auditOuterLeafRecords int64
	var auditScanCalls int
	restore := setMaintenanceReachabilityScanHookForTesting(func(res maintenanceReachabilityResult) {
		auditScanCalls++
		auditOuterLeafRecords += res.outerLeafRecords
	})
	in, err := db.acquireCompactStorageAuditInput(CompactStorageOptions{})
	if err != nil {
		restore()
		t.Fatalf("acquireCompactStorageAuditInput: %v", err)
	}
	raw, err := db.scanCompactStorageAudit(ctx, in)
	raw.countRecords.close()
	in.close()
	restore()
	if err != nil {
		t.Fatalf("scanCompactStorageAudit: %v", err)
	}
	if auditScanCalls != 1 {
		t.Fatalf("scanCompactStorageAudit scan calls=%d want 1", auditScanCalls)
	}
	if auditOuterLeafRecords != 0 {
		t.Fatalf("scanCompactStorageAudit outerLeafRecords=%d want 0 when value_vlog has zero ordinary segments", auditOuterLeafRecords)
	}
	if !reflect.DeepEqual(raw.leafGenerationLive, wantLeaf) {
		t.Fatalf("scanCompactStorageAudit leafGenerationLive mismatch: got=%+v want=%+v", raw.leafGenerationLive, wantLeaf)
	}

	// 2. CollectRetainedValueLogLiveIDs must also skip outer leaf decompression
	// when no ordinary value_vlog segments exist.
	liveIDs, stats, err := db.CollectRetainedValueLogLiveIDs(ctx, nil)
	if err != nil {
		t.Fatalf("CollectRetainedValueLogLiveIDs: %v", err)
	}
	if stats.OuterLeafRecords != 0 || stats.OuterLeafBytes != 0 {
		t.Fatalf("CollectRetainedValueLogLiveIDs scanned outer leaves (records=%d bytes=%d), want 0", stats.OuterLeafRecords, stats.OuterLeafBytes)
	}
	if len(liveIDs) != 0 {
		t.Fatalf("expected 0 retained ordinary live IDs, got %v", liveIDs)
	}

	// 3. Once an ordinary value-log segment exists in value_vlog/, outer leaves
	// MUST be scanned again (fail-closed).
	ptr := appendPointersInNewSegment(t, db.dir, 0, 1, 610_000, 1, func(int) []byte {
		return bytes.Repeat([]byte("ordinary-vlog-segment|"), 32)
	})[0]
	if err := db.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}
	b := db.NewBatch().(*Batch)
	if err := b.SetPointer([]byte("ordinary/ptr"), ptr); err != nil {
		t.Fatalf("SetPointer: %v", err)
	}
	if err := b.WriteSync(); err != nil {
		t.Fatalf("WriteSync: %v", err)
	}
	closeNoErr(t, b)

	auditOuterLeafRecords = 0
	restore = setMaintenanceReachabilityScanHookForTesting(func(res maintenanceReachabilityResult) {
		auditOuterLeafRecords += res.outerLeafRecords
	})
	in2, err := db.acquireCompactStorageAuditInput(CompactStorageOptions{})
	if err != nil {
		restore()
		t.Fatalf("acquireCompactStorageAuditInput after ordinary vlog: %v", err)
	}
	raw2, err := db.scanCompactStorageAudit(ctx, in2)
	raw2.countRecords.close()
	in2.close()
	restore()
	if err != nil {
		t.Fatalf("scanCompactStorageAudit after ordinary vlog: %v", err)
	}
	if auditOuterLeafRecords == 0 {
		t.Fatalf("expected outer leaves to be scanned once ordinary value_vlog segment exists")
	}
	if _, ok := raw2.valueLogReferencedSegments[ptr.FileID]; !ok {
		t.Fatalf("expected ordinary file %d in audit references %v", ptr.FileID, raw2.valueLogReferencedSegments)
	}
	liveIDs2, stats2, err := db.CollectRetainedValueLogLiveIDs(ctx, nil)
	if err != nil {
		t.Fatalf("CollectRetainedValueLogLiveIDs after ordinary vlog: %v", err)
	}
	if stats2.OuterLeafRecords == 0 {
		t.Fatalf("expected CollectRetainedValueLogLiveIDs to scan outer leaves when ordinary value_vlog exists")
	}
	if _, ok := liveIDs2[ptr.FileID]; !ok {
		t.Fatalf("expected ordinary file %d in retained live IDs %v", ptr.FileID, liveIDs2)
	}
}
