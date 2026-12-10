package valuelog

import (
	"bytes"
	"path/filepath"
	"testing"

	"github.com/snissn/gomap/TreeDB/page"
)

func heapCache7153WriteGroupedSegment(t *testing.T, dir string, lane, seq uint32, frames int) (uint32, string, []page.ValuePtr) {
	t.Helper()
	fileID, err := EncodeFileID(lane, seq)
	if err != nil {
		t.Fatalf("EncodeFileID: %v", err)
	}
	path := filepath.Join(dir, "value-l"+string(rune('0'+lane))+"-00000"+string(rune('0'+seq))+".log")
	w, err := NewWriter(path, fileID)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	w.SetBlockCompression(BlockCodecSnappy, true)
	var ptrs []page.ValuePtr
	payload := bytes.Repeat([]byte("heap-cache-7153-payload-"), 64)
	for f := 0; f < frames; f++ {
		recs := make([]Record, 8)
		for i := range recs {
			recs[i] = Record{
				RID:   uint64(f*8 + i + 1),
				Value: append([]byte(nil), payload...),
			}
		}
		framePtrs, stats, err := w.AppendFrameWithStats(0, nil, recs)
		if err != nil {
			_ = w.Close()
			t.Fatalf("AppendFrameWithStats: %v", err)
		}
		if !stats.Kept {
			_ = w.Close()
			t.Fatalf("expected compressed grouped frame to be kept, got stats=%+v", stats)
		}
		ptrs = append(ptrs, framePtrs[0])
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Writer.Close: %v", err)
	}
	return fileID, path, ptrs
}

func TestHeapCache7153_SharedBudgetDeduplicatesAcrossManagers(t *testing.T) {
	dir := t.TempDir()
	fileID1, path1, ptrs1 := heapCache7153WriteGroupedSegment(t, dir, 0, 1, 16)
	fileID2, path2, ptrs2 := heapCache7153WriteGroupedSegment(t, dir, 0, 2, 16)

	primary, err := NewManager(dir)
	if err != nil {
		t.Fatalf("NewManager(primary): %v", err)
	}
	defer func() { _ = primary.Close() }()
	const budgetBytes = 32 << 10
	primary.SetDisableReadChecksum(true)
	primary.SetGroupedFrameCacheMaxBytes(budgetBytes)
	primary.SetGroupedFrameCacheEntries(64)

	reader, err := NewManager(dir)
	if err != nil {
		t.Fatalf("NewManager(reader): %v", err)
	}
	defer func() { _ = reader.Close() }()
	reader.SetDisableReadChecksum(true)
	reader.ShareGroupedFrameCacheBudget(primary)

	if err := primary.RegisterSegment(path1, fileID1); err != nil {
		t.Fatalf("primary.RegisterSegment: %v", err)
	}
	if err := reader.RegisterSegment(path2, fileID2); err != nil {
		t.Fatalf("reader.RegisterSegment: %v", err)
	}

	// Verify shared budget configuration is mirrored immediately.
	if got := reader.GroupedFrameCacheDetailedStats().BudgetBytes; got != budgetBytes {
		t.Fatalf("reader BudgetBytes=%d, want %d", got, budgetBytes)
	}

	// Populate both managers and verify the single shared budget caps total retention.
	for _, ptr := range ptrs1 {
		if _, err := primary.Read(ptr); err != nil {
			t.Fatalf("primary.Read: %v", err)
		}
	}
	for _, ptr := range ptrs2 {
		if _, err := reader.Read(ptr); err != nil {
			t.Fatalf("reader.Read: %v", err)
		}
	}

	pStats := primary.GroupedFrameCacheDetailedStats()
	rStats := reader.GroupedFrameCacheDetailedStats()
	if pStats.BudgetBytes != budgetBytes || rStats.BudgetBytes != budgetBytes {
		t.Fatalf("unexpected budgets: primary=%d reader=%d want=%d", pStats.BudgetBytes, rStats.BudgetBytes, budgetBytes)
	}
	if pStats.RetainedBytes == 0 {
		t.Fatalf("expected non-zero retained bytes after reads, got %+v", pStats)
	}
	if pStats.RetainedBytes > budgetBytes {
		t.Fatalf("shared RetainedBytes=%d exceeded budget=%d", pStats.RetainedBytes, budgetBytes)
	}
	if pStats.RetainedBytes != rStats.RetainedBytes {
		t.Fatalf("shared budget retained bytes diverged: primary=%d reader=%d", pStats.RetainedBytes, rStats.RetainedBytes)
	}

	// Clearing both managers drops retained bytes to zero.
	reader.ClearGroupedFrameCache()
	primary.ClearGroupedFrameCache()
	after := primary.GroupedFrameCacheDetailedStats()
	if after.Entries != 0 || after.RetainedBytes != 0 {
		t.Fatalf("after ClearGroupedFrameCache: entries=%d retained=%d, want 0/0", after.Entries, after.RetainedBytes)
	}
}

func TestHeapCache7153_MarkZombieDropsGroupedFrameCacheAndBlocksReadmission(t *testing.T) {
	dir := t.TempDir()
	fileID, path, ptrs := heapCache7153WriteGroupedSegment(t, dir, 0, 1, 8)

	mgr, err := NewManager(dir)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer func() { _ = mgr.Close() }()
	mgr.SetDisableReadChecksum(true)
	if err := mgr.RegisterSegment(path, fileID); err != nil {
		t.Fatalf("RegisterSegment: %v", err)
	}

	// Pin a Set so the file stays open after MarkZombie.
	set := mgr.CurrentSet()
	defer func() { _ = mgr.Release(set) }()

	for _, ptr := range ptrs {
		if _, err := mgr.Read(ptr); err != nil {
			t.Fatalf("Read: %v", err)
		}
	}
	before := mgr.GroupedFrameCacheDetailedStats()
	if before.Entries == 0 || before.RetainedBytes == 0 {
		t.Fatalf("expected populated groupedFrameCache before MarkZombie, got %+v", before)
	}

	if err := mgr.MarkZombie(fileID); err != nil {
		t.Fatalf("MarkZombie: %v", err)
	}
	afterZombie := mgr.GroupedFrameCacheDetailedStats()
	if afterZombie.Entries != 0 || afterZombie.RetainedBytes != 0 {
		t.Fatalf("expected MarkZombie to drop groupedFrameCache, got entries=%d retained=%d", afterZombie.Entries, afterZombie.RetainedBytes)
	}

	// Reading through the still-pinned zombie file must succeed without repopulating the cache.
	f := set.Files[fileID]
	if f == nil {
		t.Fatalf("expected pinned file %d in Set", fileID)
	}
	if _, err := f.Read(ptrs[0], false); err != nil {
		t.Fatalf("pinned zombie Read: %v", err)
	}
	afterRead := mgr.GroupedFrameCacheDetailedStats()
	if afterRead.Entries != 0 || afterRead.RetainedBytes != 0 {
		t.Fatalf("zombie read repopulated groupedFrameCache: entries=%d retained=%d", afterRead.Entries, afterRead.RetainedBytes)
	}
}

func BenchmarkHeapCache7153_ClearGroupedFrameCache(b *testing.B) {
	dir := b.TempDir()
	fileID, path, ptrs := heapCache7153WriteGroupedSegment(&testing.T{}, dir, 0, 1, 8)
	mgr, err := NewManager(dir)
	if err != nil {
		b.Fatalf("NewManager: %v", err)
	}
	defer func() { _ = mgr.Close() }()
	mgr.SetDisableReadChecksum(true)
	if err := mgr.RegisterSegment(path, fileID); err != nil {
		b.Fatalf("RegisterSegment: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := mgr.Read(ptrs[i%len(ptrs)]); err != nil {
			b.Fatalf("Read: %v", err)
		}
		mgr.ClearGroupedFrameCache()
	}
}
