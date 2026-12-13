package pager

import (
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/snissn/gomap/TreeDB/page"
)

func TestPagerLifecycle(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "index.db")

	chunkSize := mmapOffsetGranularity()
	if chunkSize < int64(page.PageSize) {
		chunkSize = int64(page.PageSize)
	}

	pagesPerChunk := int(chunkSize / int64(page.PageSize))

	// 1. Open new
	p, err := Open(path, chunkSize)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}

	// 2. Alloc 1 page (fits in Chunk 0)
	id, err := p.Alloc(1)
	if err != nil {
		t.Fatalf("Alloc failed: %v", err)
	}
	if id != 0 {
		t.Errorf("Expected ID 0, got %d", id)
	}

	// Verify file size
	info, _ := os.Stat(path)
	if info.Size() != chunkSize {
		t.Errorf("Expected file size %d, got %d", chunkSize, info.Size())
	}

	// Write data
	data := make([]byte, page.PageSize)
	data[0] = 0xAA
	data[page.PageSize-1] = 0xBB
	if err := p.Write(0, data); err != nil {
		t.Fatalf("Write failed: %v", err)
	}

	// Read back
	readBuf, err := p.Get(0)
	if err != nil {
		t.Fatalf("Get failed: %v", err)
	}
	if readBuf[0] != 0xAA || readBuf[page.PageSize-1] != 0xBB {
		t.Errorf("Read data mismatch")
	}

	// 3. Alloc enough pages to cross into Chunk 1.
	// We have 1 page used. Capacity is pagesPerChunk.
	// We need to alloc `pagesPerChunk` more pages.
	// Total will be 1 + pagesPerChunk.
	// Example: 16KB chunk (4 pages). Used 1. Alloc 4. Total 5.
	// 5 pages requires 2 chunks (capacity 8 pages).

	countToAlloc := pagesPerChunk
	id, err = p.Alloc(countToAlloc)
	if err != nil {
		t.Fatalf("Alloc %d failed: %v", countToAlloc, err)
	}
	if id != 1 {
		t.Errorf("Expected ID 1, got %d", id)
	}

	expectedTotal := 1 + countToAlloc
	if p.PageCount() != uint64(expectedTotal) {
		t.Errorf("Expected %d pages, got %d", expectedTotal, p.PageCount())
	}

	// Verify file size (should be 2 chunks)
	info, _ = os.Stat(path)
	if info.Size() != chunkSize*2 {
		t.Errorf("Expected file size %d, got %d", chunkSize*2, info.Size())
	}

	// Write to the last page (which should be in the new chunk)
	lastPageID := uint64(expectedTotal - 1)
	data2 := make([]byte, page.PageSize)
	data2[0] = 0xCC
	if err := p.Write(lastPageID, data2); err != nil {
		t.Fatalf("Write page %d failed: %v", lastPageID, err)
	}

	// Verify reads
	rb0, _ := p.Get(0)
	rbLast, _ := p.Get(lastPageID)
	if rb0[0] != 0xAA {
		t.Error("Page 0 corrupted")
	}
	if rbLast[0] != 0xCC {
		t.Error("Last Page corrupted")
	}

	// 4. Close
	if err := p.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	// 5. Reopen
	p2, err := Open(path, chunkSize)
	if err != nil {
		t.Fatalf("Reopen failed: %v", err)
	}

	// Set Page Count
	p2.SetPageCount(uint64(expectedTotal))

	// Verify data persistence
	rb0_2, _ := p2.Get(0)
	rbLast_2, _ := p2.Get(lastPageID)
	if rb0_2[0] != 0xAA {
		t.Error("Reopen: Page 0 corrupted")
	}
	if rbLast_2[0] != 0xCC {
		t.Error("Reopen: Last Page corrupted")
	}

	p2.Close()
}

func TestFlushDirtyChunksFromRetainsLowerChunksForFinalSync(t *testing.T) {
	chunkSize := mmapOffsetGranularity()
	if chunkSize < int64(page.PageSize) {
		chunkSize = int64(page.PageSize)
	}
	pagesPerChunk := int(chunkSize / int64(page.PageSize))
	p, err := Open(filepath.Join(t.TempDir(), "selective-sync.db"), chunkSize)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = p.Close() }()
	if _, err := p.Alloc(pagesPerChunk + 1); err != nil {
		t.Fatalf("alloc: %v", err)
	}
	data := make([]byte, page.PageSize)
	if err := p.Write(0, data); err != nil {
		t.Fatalf("write chunk 0: %v", err)
	}
	if err := p.Write(uint64(pagesPerChunk), data); err != nil {
		t.Fatalf("write chunk 1: %v", err)
	}
	if err := p.FlushDirtyChunksFrom(1); err != nil {
		t.Fatalf("selective flush: %v", err)
	}
	p.mu.RLock()
	lowerDirty := p.dirtyChunks.contains(0)
	upperDirty := p.dirtyChunks.contains(1)
	p.mu.RUnlock()
	if !lowerDirty || upperDirty {
		t.Fatalf("dirty chunks after selective flush: lower=%t upper=%t", lowerDirty, upperDirty)
	}
	if err := p.Sync(); err != nil {
		t.Fatalf("final sync: %v", err)
	}
	p.mu.RLock()
	dirtyCount := p.dirtyChunks.count
	p.mu.RUnlock()
	if dirtyCount != 0 {
		t.Fatalf("dirty chunks after final sync=%d want 0", dirtyCount)
	}
}

func TestPagerSyncPagesPersistsRequestedPagesWithoutClearingDirtyChunks(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "index_sync_pages.db")
	chunkSize := int64(page.PageSize * 4)
	if gran := mmapOffsetGranularity(); gran > 0 && chunkSize%gran != 0 {
		chunkSize = ((chunkSize + gran - 1) / gran) * gran
	}
	pagesPerChunk := int(chunkSize / int64(page.PageSize))
	pageCount := pagesPerChunk + 1

	p, err := Open(path, chunkSize)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if _, err := p.Alloc(pageCount); err != nil {
		t.Fatalf("Alloc: %v", err)
	}
	for _, pageID := range []uint64{0, 1, 2, uint64(pagesPerChunk)} {
		buf := make([]byte, page.PageSize)
		buf[0] = byte(pageID + 1)
		if err := p.Write(pageID, buf); err != nil {
			t.Fatalf("Write(%d): %v", pageID, err)
		}
	}
	dirtyBefore := p.dirtyChunks.count
	if dirtyBefore < 2 {
		t.Fatalf("dirty chunks=%d want at least 2", dirtyBefore)
	}

	if err := p.SyncPages([]uint64{uint64(pagesPerChunk), 2, 1, 1, 0}); err != nil {
		t.Fatalf("SyncPages: %v", err)
	}
	if got := p.dirtyChunks.count; got != dirtyBefore {
		t.Fatalf("dirty chunks=%d want unchanged %d", got, dirtyBefore)
	}
	if err := p.SyncPages([]uint64{uint64(pageCount)}); !errors.Is(err, ErrPageOutOfBounds) {
		t.Fatalf("SyncPages out of bounds error=%v", err)
	}
	if err := p.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := Open(path, chunkSize)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer reopened.Close()
	reopened.SetPageCount(uint64(pageCount))
	for _, pageID := range []uint64{0, 1, 2, uint64(pagesPerChunk)} {
		buf, err := reopened.Get(pageID)
		if err != nil {
			t.Fatalf("Get(%d): %v", pageID, err)
		}
		if got, want := buf[0], byte(pageID+1); got != want {
			t.Fatalf("Get(%d)[0]=%d want %d", pageID, got, want)
		}
	}
}

func TestPagerTruncate(t *testing.T) {

	dir := t.TempDir()

	path := filepath.Join(dir, "index_trunc.db")

	chunkSize := int64(page.PageSize * 4) // 4 pages per chunk
	if gran := mmapOffsetGranularity(); gran > 0 && chunkSize%gran != 0 {
		chunkSize = gran
	}

	p, err := Open(path, chunkSize)

	if err != nil {

		t.Fatalf("Open failed: %v", err)

	}

	defer p.Close()

	// 1. Alloc 2 pages

	if _, err := p.Alloc(2); err != nil {

		t.Fatalf("Alloc failed: %v", err)

	}

	if p.PageCount() != 2 {

		t.Errorf("Expected 2 pages, got %d", p.PageCount())

	}

	// 2. Try to truncate to 1 (Shrink) -> Should fail

	if err := p.Truncate(1); err == nil {

		t.Error("Expected error when shrinking, got nil")

	}

	// 3. Truncate to 5 (Grow) -> Should succeed

	if err := p.Truncate(5); err != nil {

		t.Fatalf("Truncate(5) failed: %v", err)

	}

	if p.PageCount() != 5 {

		t.Errorf("Expected 5 pages, got %d", p.PageCount())

	}

	if _, err := p.Alloc(1); err != nil {
		t.Fatalf("Alloc after Truncate: %v", err)
	}
	if err := p.GrowTo(5); err != nil {
		t.Fatalf("GrowTo already-covered target: %v", err)
	}
	if got := p.PageCount(); got != 6 {
		t.Fatalf("GrowTo reduced page count to %d", got)
	}
	if err := p.Truncate(5); err == nil {
		t.Fatal("Truncate accepted shrinking after GrowTo")
	}

	// Verify file size grew

	info, _ := os.Stat(path)

	pagesPerChunk := chunkSize / int64(page.PageSize)
	chunks := (int64(5) + pagesPerChunk - 1) / pagesPerChunk
	expectedSize := chunkSize * chunks

	if info.Size() != expectedSize {
		t.Errorf("Expected file size %d, got %d", expectedSize, info.Size())
	}

}

func TestPagerTruncateSerializesConcurrentGrowth(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "index_truncate_concurrent.db")
	chunkSize := int64(page.PageSize * 4)
	if gran := mmapOffsetGranularity(); gran > 0 && chunkSize%gran != 0 {
		chunkSize = gran
	}

	p, err := Open(path, chunkSize)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer p.Close()
	if _, err := p.Alloc(2); err != nil {
		t.Fatalf("initial Alloc: %v", err)
	}

	observed := make(chan uint64, 1)
	release := make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	var snapshots atomic.Int32
	previousHook := testHookTruncateAfterPageCount
	testHookTruncateAfterPageCount = func(current uint64) {
		if snapshots.Add(1) != 1 {
			return
		}
		observed <- current
		<-release
	}
	t.Cleanup(func() { testHookTruncateAfterPageCount = previousHook })

	truncateErr := make(chan error, 1)
	go func() { truncateErr <- p.Truncate(5) }()
	select {
	case current := <-observed:
		if current != 2 {
			t.Fatalf("truncate observed pages=%d want 2", current)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("truncate did not reach page-count snapshot")
	}

	// Both calls observed 2 pages. The old implementation serialized only the
	// later allocations, so their stale +3 and +4 deltas produced 9 pages.
	if err := p.Truncate(6); err != nil {
		t.Fatalf("concurrent Truncate: %v", err)
	}
	close(release)
	select {
	case err := <-truncateErr:
		if err != nil {
			t.Fatalf("Truncate: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("truncate did not finish")
	}
	if got := p.PageCount(); got != 6 {
		t.Fatalf("page count=%d want later target 6", got)
	}
}

func TestPagerAsyncPreGrow_DefaultChunkEnabled(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "index_pregrow.db")

	chunkSize := int64(256 << 10) // TreeDB default main chunk size
	if gran := mmapOffsetGranularity(); gran > 0 && chunkSize%gran != 0 {
		chunkSize = ((chunkSize + gran - 1) / gran) * gran
	}

	p, err := Open(path, chunkSize)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer p.Close()

	pagesPerChunk := int(chunkSize / int64(page.PageSize))
	if pagesPerChunk < 2 {
		t.Fatalf("unexpected pagesPerChunk=%d for chunkSize=%d", pagesPerChunk, chunkSize)
	}

	// Fill almost an entire chunk. This should trigger async pre-grow and map
	// one additional chunk in the background.
	if _, err := p.Alloc(pagesPerChunk - 1); err != nil {
		t.Fatalf("Alloc failed: %v", err)
	}

	wantCapacity := int64(2) * chunkSize
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if got := p.currentCapacityBytes(); got >= wantCapacity {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}

	t.Fatalf("async pre-grow did not reach capacity=%d within timeout; got=%d", wantCapacity, p.currentCapacityBytes())
}

func findCollidingRoutePageIDs(targetSet uint64, count int) []uint64 {
	out := make([]uint64, 0, count)
	for id := uint64(2); len(out) < count; id++ {
		if internalRouteSlot(id) == targetSet {
			out = append(out, id)
		}
	}
	return out
}

func TestInternalRouteCache_2WayCollisionCoexistence(t *testing.T) {
	dir := t.TempDir()
	p, err := Open(filepath.Join(dir, "route_2way.db"), 64*1024)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer p.Close()

	// Cache is lazily allocated: nil before first PutInternalRoute.
	if p.internalRoutes.Load() != nil {
		t.Fatalf("expected internalRoutes to be lazily allocated (nil initially)")
	}
	if got := p.GetInternalRoute(2); got != nil {
		t.Fatalf("expected nil on cold GetInternalRoute, got %+v", got)
	}
	if p.internalRoutes.Load() != nil {
		t.Fatalf("expected internalRoutes to remain nil after GetInternalRoute miss")
	}
	if !p.ShouldCacheInternalRoute(2) {
		t.Fatalf("expected ShouldCacheInternalRoute(2)=true when cache is nil")
	}

	ids := findCollidingRoutePageIDs(42, 3)
	e0 := &InternalRouteEntry{PageID: ids[0], Children: []uint64{100}}
	e1 := &InternalRouteEntry{PageID: ids[1], Children: []uint64{200}}

	p.PutInternalRoute(ids[0], e0)
	if p.internalRoutes.Load() == nil {
		t.Fatalf("expected internalRoutes to be allocated after first PutInternalRoute")
	}
	if !p.ShouldCacheInternalRoute(ids[1]) {
		t.Fatalf("expected empty second way to admit immediately")
	}
	p.PutInternalRoute(ids[1], e1)

	// Both colliding pageIDs must coexist in the 2-way set.
	if got := p.GetInternalRoute(ids[0]); got != e0 {
		t.Fatalf("GetInternalRoute(%d) = %p, want %p", ids[0], got, e0)
	}
	if got := p.GetInternalRoute(ids[1]); got != e1 {
		t.Fatalf("GetInternalRoute(%d) = %p, want %p", ids[1], got, e1)
	}

	// Updating an existing pageID must update in place without duplicating across ways
	// or evicting the sibling way.
	e0Updated := &InternalRouteEntry{PageID: ids[0], Children: []uint64{101}}
	p.PutInternalRoute(ids[0], e0Updated)
	if got := p.GetInternalRoute(ids[0]); got != e0Updated {
		t.Fatalf("updated GetInternalRoute(%d) = %p, want %p", ids[0], got, e0Updated)
	}
	if got := p.GetInternalRoute(ids[1]); got != e1 {
		t.Fatalf("sibling GetInternalRoute(%d) = %p, want %p", ids[1], got, e1)
	}
	set := &p.internalRoutes.Load()[42]
	if set.ways[0].Load() == set.ways[1].Load() {
		t.Fatalf("duplicate entry stored across both ways")
	}
}

func TestInternalRouteCache_2HitGhostTagAntiThrash(t *testing.T) {
	dir := t.TempDir()
	p, err := Open(filepath.Join(dir, "route_antithrash.db"), 64*1024)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer p.Close()

	// Fill every set (8192 x 2 = 16384 hot entries) so all sets are full.
	hotBySet := make([][2]uint64, internalRouteCacheSets)
	filledSets := 0
	var nextID uint64 = 2
	for filledSets < internalRouteCacheSets {
		slot := internalRouteSlot(nextID)
		if hotBySet[slot][0] == 0 {
			hotBySet[slot][0] = nextID
			p.PutInternalRoute(nextID, &InternalRouteEntry{PageID: nextID, Children: []uint64{nextID}})
		} else if hotBySet[slot][1] == 0 {
			hotBySet[slot][1] = nextID
			p.PutInternalRoute(nextID, &InternalRouteEntry{PageID: nextID, Children: []uint64{nextID}})
			filledSets++
		}
		nextID++
	}

	// Stream 20,000 cold distinct pages through full sets:
	// 1st hit must NOT admit (returns false) and must NOT evict any hot page.
	coldStart := nextID + 1000
	for i := uint64(0); i < 20000; i++ {
		coldID := coldStart + i
		if p.ShouldCacheInternalRoute(coldID) {
			t.Fatalf("cold 1-hit page %d should not be admitted on first miss", coldID)
		}
	}

	// Verify 0 allocs on cold 1-hit misses.
	probeID := coldStart + 50000
	allocs := testing.AllocsPerRun(500, func() {
		probeID++
		if p.GetInternalRoute(probeID) != nil {
			t.Fatalf("unexpected hit for cold page %d", probeID)
		}
		if p.ShouldCacheInternalRoute(probeID) {
			t.Fatalf("unexpected 1-hit admission for cold page %d", probeID)
		}
	})
	if allocs != 0 {
		t.Fatalf("cold 1-hit miss allocs = %v, want 0", allocs)
	}

	// Verify all 16,384 hot entries survived the 20,000-page cold scan untouched.
	for s := 0; s < internalRouteCacheSets; s++ {
		for w := 0; w < 2; w++ {
			id := hotBySet[s][w]
			if got := p.GetInternalRoute(id); got == nil || got.PageID != id {
				t.Fatalf("hot page %d in set %d way %d was evicted by cold stream", id, s, w)
			}
		}
	}

	// Now prove 2-hit admission: probing the same cold page twice consecutively
	// admits it on the 2nd hit and keeps the other hot way intact.
	hotWarmID := coldStart + 100000
	targetSet := internalRouteSlot(hotWarmID)
	if p.ShouldCacheInternalRoute(hotWarmID) {
		t.Fatalf("1st miss for %d should return false", hotWarmID)
	}
	if !p.ShouldCacheInternalRoute(hotWarmID) {
		t.Fatalf("2nd consecutive miss for %d should return true (ghost-tag hit)", hotWarmID)
	}
	admitted := &InternalRouteEntry{PageID: hotWarmID, Children: []uint64{999}}
	p.PutInternalRoute(hotWarmID, admitted)
	if got := p.GetInternalRoute(hotWarmID); got != admitted {
		t.Fatalf("expected admitted page %d to be cached", hotWarmID)
	}
	if p.ShouldCacheInternalRoute(hotWarmID) {
		t.Fatalf("already-cached page %d should return false from ShouldCacheInternalRoute", hotWarmID)
	}
	// Exactly one of the two previous hot pages in targetSet must still be cached.
	survivors := 0
	for w := 0; w < 2; w++ {
		if p.GetInternalRoute(hotBySet[targetSet][w]) != nil {
			survivors++
		}
	}
	if survivors != 1 {
		t.Fatalf("expected 1 surviving hot sibling in set %d after 2-hit admission, got %d", targetSet, survivors)
	}
}

func TestInternalRouteCache_PerWayInvalidationPreservesSibling(t *testing.T) {
	dir := t.TempDir()
	p, err := Open(filepath.Join(dir, "route_invalidate.db"), 64*1024)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer p.Close()

	ids := findCollidingRoutePageIDs(123, 3)
	e0 := &InternalRouteEntry{PageID: ids[0], Children: []uint64{10}}
	e1 := &InternalRouteEntry{PageID: ids[1], Children: []uint64{20}}
	p.PutInternalRoute(ids[0], e0)
	p.PutInternalRoute(ids[1], e1)

	// Record ids[2] in ghostTag.
	if p.ShouldCacheInternalRoute(ids[2]) {
		t.Fatalf("expected first miss for ids[2] to return false")
	}

	// Invalidate ids[0] -> must clear ONLY ids[0] without evicting sibling ids[1].
	p.InvalidateInternalRoute(ids[0])
	if got := p.GetInternalRoute(ids[0]); got != nil {
		t.Fatalf("expected ids[0] invalidated, got %+v", got)
	}
	if got := p.GetInternalRoute(ids[1]); got != e1 {
		t.Fatalf("expected sibling ids[1] preserved, got %p want %p", got, e1)
	}

	// When way 0 is empty and way 1 holds ids[1], ShouldCacheInternalRoute(ids[1])
	// must still return false (already cached).
	if p.ShouldCacheInternalRoute(ids[1]) {
		t.Fatalf("expected ShouldCacheInternalRoute(ids[1])=false when cached in way 1")
	}

	// Re-fill way 0 with ids[0], then invalidate ids[2] to clear its ghostTag.
	p.PutInternalRoute(ids[0], e0)
	p.InvalidateInternalRoute(ids[2])
	if p.ShouldCacheInternalRoute(ids[2]) {
		t.Fatalf("expected ids[2] ghostTag cleared by InvalidateInternalRoute")
	}
}

func TestInternalRouteCache_PrimaryBankForwarding(t *testing.T) {
	dir := t.TempDir()
	mainPager, err := Open(filepath.Join(dir, "main.db"), 64*1024)
	if err != nil {
		t.Fatalf("Open main: %v", err)
	}
	defer mainPager.Close()

	bankPager, err := Open(filepath.Join(dir, "bank.db"), 64*1024)
	if err != nil {
		t.Fatalf("Open bank: %v", err)
	}
	defer bankPager.Close()
	mainPager.primaryBanks.Store(bankPager)

	ids := findCollidingRoutePageIDs(77, 3)
	global0 := page.PrimaryBankNamespace + ids[0]
	global1 := page.PrimaryBankNamespace + ids[1]
	global2 := page.PrimaryBankNamespace + ids[2]

	if !mainPager.ShouldCacheInternalRoute(global0) {
		t.Fatalf("expected ShouldCacheInternalRoute(global0)=true")
	}
	mainPager.PutInternalRoute(global0, &InternalRouteEntry{PageID: global0, Children: []uint64{1}})
	mainPager.PutInternalRoute(global1, &InternalRouteEntry{PageID: global1, Children: []uint64{2}})

	// Verify stored in companion bank pager under bank-local IDs.
	if got := bankPager.GetInternalRoute(ids[0]); got == nil || got.PageID != ids[0] {
		t.Fatalf("bankPager.GetInternalRoute(%d) = %+v", ids[0], got)
	}
	if got := mainPager.GetInternalRoute(global1); got == nil || got.PageID != ids[1] {
		t.Fatalf("mainPager.GetInternalRoute(global1) = %+v", got)
	}

	// Both ways full in companion -> 1-hit miss on global2 returns false, 2nd returns true.
	if mainPager.ShouldCacheInternalRoute(global2) {
		t.Fatalf("expected 1st miss on global2 to return false")
	}
	if !mainPager.ShouldCacheInternalRoute(global2) {
		t.Fatalf("expected 2nd miss on global2 to return true")
	}

	// Invalidate global0 via mainPager -> sibling global1 must remain cached.
	mainPager.InvalidateInternalRoute(global0)
	if got := mainPager.GetInternalRoute(global0); got != nil {
		t.Fatalf("expected global0 invalidated, got %+v", got)
	}
	if got := mainPager.GetInternalRoute(global1); got == nil {
		t.Fatalf("expected sibling global1 preserved")
	}
}

func TestInternalRouteCache_ConcurrentGetPutInvalidateRace(t *testing.T) {
	dir := t.TempDir()
	p, err := Open(filepath.Join(dir, "route_race.db"), 64*1024)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer p.Close()

	// Use 8 pageIDs colliding on the exact same set to maximize contention.
	ids := findCollidingRoutePageIDs(313, 8)
	entries := make([]*InternalRouteEntry, len(ids))
	for i, id := range ids {
		entries[i] = &InternalRouteEntry{PageID: id, Children: []uint64{id * 10}}
	}

	var wg sync.WaitGroup
	for g := 0; g < 6; g++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < 4000; i++ {
				idx := (i + worker) % len(ids)
				id := ids[idx]
				if got := p.GetInternalRoute(id); got != nil && got.PageID != id {
					t.Errorf("GetInternalRoute(%d) returned wrong PageID %d", id, got.PageID)
					return
				}
				if p.ShouldCacheInternalRoute(id) {
					p.PutInternalRoute(id, entries[idx])
				}
			}
		}(g)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 2000; i++ {
			p.InvalidateInternalRoute(ids[i%len(ids)])
			if i%250 == 0 {
				p.ClearInternalRouteCache()
			}
		}
	}()
	wg.Wait()
}
