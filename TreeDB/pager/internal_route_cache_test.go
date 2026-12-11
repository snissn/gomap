package pager

import (
	"path/filepath"
	"sync"
	"testing"

	"github.com/snissn/gomap/TreeDB/page"
)

func makeTestRouteEntry(pageID uint64, child uint64) *InternalRouteEntry {
	return &InternalRouteEntry{
		PageID:     pageID,
		Prefix:     []byte("pfx/"),
		SuffixData: []byte("a" + "b"),
		SuffixEnds: []uint16{1, 2},
		Children:   []uint64{child, child + 1},
	}
}

func TestInternalRouteCacheBasicAndInvalidations(t *testing.T) {
	dir := t.TempDir()
	p, err := Open(filepath.Join(dir, "index.db"), 64*1024)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = p.Close() }()

	if _, err := p.Alloc(16); err != nil {
		t.Fatalf("Alloc: %v", err)
	}

	// Initially empty.
	if got := p.GetInternalRoute(2); got != nil {
		t.Fatalf("expected nil on cold cache, got %+v", got)
	}

	// Basic Put / Get / Invalidate.
	e2 := makeTestRouteEntry(2, 100)
	p.PutInternalRoute(2, e2)
	if got := p.GetInternalRoute(2); got != e2 {
		t.Fatalf("GetInternalRoute(2) = %p, want %p", got, e2)
	}
	p.InvalidateInternalRoute(2)
	if got := p.GetInternalRoute(2); got != nil {
		t.Fatalf("expected nil after InvalidateInternalRoute, got %+v", got)
	}

	// Mismatched PageID on Put is ignored.
	p.PutInternalRoute(2, makeTestRouteEntry(3, 200))
	if got := p.GetInternalRoute(2); got != nil {
		t.Fatalf("expected nil for mismatched PageID Put, got %+v", got)
	}

	// Write (writeViewWithWork) invalidates target page.
	p.PutInternalRoute(4, makeTestRouteEntry(4, 104))
	p.PutInternalRoute(5, makeTestRouteEntry(5, 105))
	blank := make([]byte, page.PageSize)
	if err := p.Write(4, blank); err != nil {
		t.Fatalf("Write(4): %v", err)
	}
	if got := p.GetInternalRoute(4); got != nil {
		t.Fatalf("expected nil after Write(4), got %+v", got)
	}
	if got := p.GetInternalRoute(5); got == nil {
		t.Fatalf("expected page 5 to remain cached after Write(4)")
	}

	// WriteAdjacentViewsWithWork (writeOwnedSpanWithWork) invalidates both pages.
	p.PutInternalRoute(6, makeTestRouteEntry(6, 106))
	p.PutInternalRoute(7, makeTestRouteEntry(7, 107))
	if _, _, ok, err := p.WriteAdjacentViewsWithWork(6, blank, blank, nil); err != nil || !ok {
		t.Fatalf("WriteAdjacentViewsWithWork(6): ok=%v err=%v", ok, err)
	}
	if got := p.GetInternalRoute(6); got != nil {
		t.Fatalf("expected nil after WriteAdjacentViewsWithWork on page 6")
	}
	if got := p.GetInternalRoute(7); got != nil {
		t.Fatalf("expected nil after WriteAdjacentViewsWithWork on page 7")
	}

	// GetForWrite invalidates target page.
	p.PutInternalRoute(8, makeTestRouteEntry(8, 108))
	if _, err := p.GetForWrite(8); err != nil {
		t.Fatalf("GetForWrite(8): %v", err)
	}
	if got := p.GetInternalRoute(8); got != nil {
		t.Fatalf("expected nil after GetForWrite(8)")
	}

	// MarkUnverified invalidates target page.
	p.MarkVerified(9)
	p.PutInternalRoute(9, makeTestRouteEntry(9, 109))
	p.MarkUnverified(9)
	if got := p.GetInternalRoute(9); got != nil {
		t.Fatalf("expected nil after MarkUnverified(9)")
	}

	// Truncate clears cache.
	p.PutInternalRoute(10, makeTestRouteEntry(10, 110))
	if err := p.Truncate(20); err != nil {
		t.Fatalf("Truncate(20): %v", err)
	}
	if got := p.GetInternalRoute(10); got != nil {
		t.Fatalf("expected nil after Truncate")
	}

	// SetPageCount clears cache.
	p.PutInternalRoute(11, makeTestRouteEntry(11, 111))
	p.SetPageCount(20)
	if got := p.GetInternalRoute(11); got != nil {
		t.Fatalf("expected nil after SetPageCount")
	}

	// Close clears cache.
	p.PutInternalRoute(12, makeTestRouteEntry(12, 112))
	if err := p.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := p.GetInternalRoute(12); got != nil {
		t.Fatalf("expected nil after Close")
	}
}

func TestInternalRouteCachePrimaryBankForwarding(t *testing.T) {
	dir := t.TempDir()
	primary, err := Open(filepath.Join(dir, "primary.db"), 64*1024)
	if err != nil {
		t.Fatalf("Open primary: %v", err)
	}
	defer func() { _ = primary.Close() }()

	companion, err := Open(filepath.Join(dir, "companion.db"), 64*1024)
	if err != nil {
		t.Fatalf("Open companion: %v", err)
	}
	defer func() { _ = companion.Close() }()

	if _, err := primary.Alloc(8); err != nil {
		t.Fatalf("primary.Alloc: %v", err)
	}
	if _, err := companion.Alloc(8); err != nil {
		t.Fatalf("companion.Alloc: %v", err)
	}
	if err := primary.AttachPrimaryBankPager(companion); err != nil {
		t.Fatalf("AttachPrimaryBankPager: %v", err)
	}

	bankID := page.PrimaryBankNamespace + 3
	orig := makeTestRouteEntry(bankID, 300)
	primary.PutInternalRoute(bankID, orig)

	// Original entry must not have been mutated.
	if orig.PageID != bankID {
		t.Fatalf("orig.PageID mutated to %d, want %d", orig.PageID, bankID)
	}

	// Both primary (namespaced) and companion (local) see the cached entry with local PageID.
	gotPrimary := primary.GetInternalRoute(bankID)
	gotCompanion := companion.GetInternalRoute(3)
	if gotPrimary == nil || gotCompanion == nil {
		t.Fatalf("expected cache hit on both primary (%v) and companion (%v)", gotPrimary, gotCompanion)
	}
	if gotPrimary != gotCompanion {
		t.Fatalf("expected identical cached pointer across primary and companion")
	}
	if gotCompanion.PageID != 3 {
		t.Fatalf("companion entry PageID = %d, want 3", gotCompanion.PageID)
	}

	// InvalidateInternalRoute forwards to companion.
	primary.InvalidateInternalRoute(bankID)
	if companion.GetInternalRoute(3) != nil || primary.GetInternalRoute(bankID) != nil {
		t.Fatalf("expected invalidation via primary to clear companion")
	}

	// Write via primary invalidates companion.
	primary.PutInternalRoute(bankID, makeTestRouteEntry(bankID, 301))
	if err := primary.Write(bankID, make([]byte, page.PageSize)); err != nil {
		t.Fatalf("primary.Write(bankID): %v", err)
	}
	if companion.GetInternalRoute(3) != nil {
		t.Fatalf("expected primary.Write(bankID) to invalidate companion")
	}

	// GetForWrite via primary invalidates companion.
	primary.PutInternalRoute(bankID, makeTestRouteEntry(bankID, 302))
	if _, err := primary.GetForWrite(bankID); err != nil {
		t.Fatalf("primary.GetForWrite(bankID): %v", err)
	}
	if companion.GetInternalRoute(3) != nil {
		t.Fatalf("expected primary.GetForWrite(bankID) to invalidate companion")
	}

	// MarkUnverified via primary invalidates companion.
	primary.MarkVerified(bankID)
	primary.PutInternalRoute(bankID, makeTestRouteEntry(bankID, 303))
	primary.MarkUnverified(bankID)
	if companion.GetInternalRoute(3) != nil {
		t.Fatalf("expected primary.MarkUnverified(bankID) to invalidate companion")
	}
}

func TestInternalRouteCacheZeroAllocs(t *testing.T) {
	dir := t.TempDir()
	p, err := Open(filepath.Join(dir, "index.db"), 64*1024)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = p.Close() }()

	if _, err := p.Alloc(8); err != nil {
		t.Fatalf("Alloc: %v", err)
	}

	missAllocs := testing.AllocsPerRun(1000, func() {
		if p.GetInternalRoute(2) != nil {
			t.Fatal("unexpected hit")
		}
	})
	if missAllocs != 0 {
		t.Fatalf("GetInternalRoute miss allocs = %v, want 0", missAllocs)
	}

	entry := makeTestRouteEntry(2, 42)
	p.PutInternalRoute(2, entry)
	hitAllocs := testing.AllocsPerRun(1000, func() {
		if p.GetInternalRoute(2) != entry {
			t.Fatal("expected hit")
		}
	})
	if hitAllocs != 0 {
		t.Fatalf("GetInternalRoute hit allocs = %v, want 0", hitAllocs)
	}
}

func TestInternalRouteCacheConcurrentRace(t *testing.T) {
	dir := t.TempDir()
	p, err := Open(filepath.Join(dir, "index.db"), 64*1024)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = p.Close() }()

	if _, err := p.Alloc(32); err != nil {
		t.Fatalf("Alloc: %v", err)
	}
	blank := make([]byte, page.PageSize)

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 500; i++ {
				pid := uint64(2 + (i+id)%20)
				switch (i + id) % 6 {
				case 0, 1:
					if e := p.GetInternalRoute(pid); e != nil && e.PageID != pid {
						t.Errorf("slot mismatch: got PageID %d for %d", e.PageID, pid)
					}
				case 2:
					p.PutInternalRoute(pid, makeTestRouteEntry(pid, pid*10))
				case 3:
					p.InvalidateInternalRoute(pid)
				case 4:
					p.MarkUnverified(pid)
				case 5:
					if id%2 == 0 {
						_, _ = p.GetForWrite(pid)
					} else {
						_ = p.Write(pid, blank)
					}
				}
			}
		}(g)
	}
	wg.Wait()
}
