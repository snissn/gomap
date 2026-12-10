package pager

import (
	"path/filepath"
	"sync"
	"testing"

	"github.com/snissn/gomap/TreeDB/page"
)

func TestPagerInternalRouteCache_PutGetInvalidate(t *testing.T) {
	dir := t.TempDir()
	p, err := Open(filepath.Join(dir, "index.db"), 64*1024)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = p.Close() }()

	base, err := p.Alloc(8)
	if err != nil {
		t.Fatalf("Alloc: %v", err)
	}
	pid := base + 2

	entry := &InternalRouteEntry{
		PageID:   pid,
		KeysBE8:  []uint64{10, 20, 30},
		Children: []uint64{100, 200, 300},
	}
	p.PutInternalRoute(pid, entry)
	if got := p.GetInternalRoute(pid); got != entry {
		t.Fatalf("GetInternalRoute(%d) = %v, want %v", pid, got, entry)
	}

	rv := p.BeginReadView()
	if got := rv.GetInternalRoute(pid); got != entry {
		t.Fatalf("ReadView.GetInternalRoute(%d) = %v, want %v", pid, got, entry)
	}

	// Write must invalidate.
	buf := make([]byte, page.PageSize)
	if err := p.Write(pid, buf); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if got := p.GetInternalRoute(pid); got != nil {
		t.Fatalf("after Write, GetInternalRoute(%d) = %v, want nil", pid, got)
	}

	// GetForWrite must invalidate.
	p.PutInternalRoute(pid, entry)
	if _, err := p.GetForWrite(pid); err != nil {
		t.Fatalf("GetForWrite: %v", err)
	}
	if got := p.GetInternalRoute(pid); got != nil {
		t.Fatalf("after GetForWrite, GetInternalRoute(%d) = %v, want nil", pid, got)
	}

	// MarkUnverified must invalidate.
	p.PutInternalRoute(pid, entry)
	p.MarkUnverified(pid)
	if got := p.GetInternalRoute(pid); got != nil {
		t.Fatalf("after MarkUnverified, GetInternalRoute(%d) = %v, want nil", pid, got)
	}

	// Truncate (grow) must clear.
	p.PutInternalRoute(pid, entry)
	if err := p.Truncate(p.PageCount() + 4); err != nil {
		t.Fatalf("Truncate: %v", err)
	}
	if got := p.GetInternalRoute(pid); got != nil {
		t.Fatalf("after Truncate, GetInternalRoute(%d) = %v, want nil", pid, got)
	}

	// Close must clear.
	p.PutInternalRoute(pid, entry)
	if err := p.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := p.GetInternalRoute(pid); got != nil {
		t.Fatalf("after Close, GetInternalRoute(%d) = %v, want nil", pid, got)
	}
}

func TestPagerInternalRouteCache_ConcurrentRace(t *testing.T) {
	dir := t.TempDir()
	p, err := Open(filepath.Join(dir, "index.db"), 64*1024)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = p.Close() }()

	if _, err := p.Alloc(16); err != nil {
		t.Fatalf("Alloc: %v", err)
	}
	blank := make([]byte, page.PageSize)

	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				pid := uint64((i % 12) + 2)
				rv := p.BeginReadView()
				_ = rv.GetInternalRoute(pid)
				_, _ = rv.Get(pid)
				_ = rv.IsVerified(pid)
				p.PutInternalRoute(pid, &InternalRouteEntry{
					PageID:   pid,
					KeysBE8:  []uint64{1, 2, 3},
					Children: []uint64{10, 20, 30},
				})
			}
		}(g)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 100; i++ {
			pid := uint64((i % 12) + 2)
			_ = p.Write(pid, blank)
			p.InvalidateInternalRoute(pid)
		}
	}()
	wg.Wait()
}
