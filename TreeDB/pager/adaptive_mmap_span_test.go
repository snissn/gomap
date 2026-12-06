package pager

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"

	"github.com/snissn/gomap/TreeDB/page"
)

func countIssuedMappings(p *Pager) int {
	p.mu.RLock()
	defer p.mu.RUnlock()
	count := 0
	for _, m := range p.mappings {
		if m.issued {
			count++
		}
	}
	return count
}

func TestAdaptiveMmapSpanCoalescing_GrowAndReopen(t *testing.T) {
	if !nativePartialMappingSupported() {
		t.Skip("adaptive mmap span coalescing requires native partial mapping support")
	}

	const chunkSize = int64(256 << 10)
	dir := t.TempDir()
	path := filepath.Join(dir, "index.db")

	p, err := Open(path, chunkSize)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	// Small DB starts at 1 chunk (256 KiB).
	if _, err := p.Alloc(1); err != nil {
		_ = p.Close()
		t.Fatalf("Alloc(1): %v", err)
	}
	info, err := os.Stat(path)
	if err != nil {
		_ = p.Close()
		t.Fatalf("Stat initial: %v", err)
	}
	if info.Size() != chunkSize {
		_ = p.Close()
		t.Fatalf("initial file size=%d want %d", info.Size(), chunkSize)
	}
	if got := countIssuedMappings(p); got != 1 {
		_ = p.Close()
		t.Fatalf("initial issued mappings=%d want 1", got)
	}

	// Grow incrementally past 4 MiB up to exactly 12 MiB (3072 pages = 48 chunks of 256 KiB).
	const totalPages = (12 << 20) / page.PageSize
	pagesPerChunk := int(chunkSize / page.PageSize)
	for int(p.PageCount()) < totalPages {
		n := pagesPerChunk
		if rem := totalPages - int(p.PageCount()); rem < n {
			n = rem
		}
		start, err := p.Alloc(n)
		if err != nil {
			_ = p.Close()
			t.Fatalf("Alloc(%d): %v", n, err)
		}
		buf, err := p.GetForWrite(start)
		if err != nil {
			_ = p.Close()
			t.Fatalf("GetForWrite(%d): %v", start, err)
		}
		binary.LittleEndian.PutUint64(buf[:8], start)
	}

	if err := p.Sync(); err != nil {
		_ = p.Close()
		t.Fatalf("Sync: %v", err)
	}

	// Growth from 0..4 MiB uses <=16 mappings; 4..12 MiB uses 2 coalesced 4 MiB spans.
	growMappings := countIssuedMappings(p)
	if growMappings > 20 {
		_ = p.Close()
		t.Fatalf("expected coalesced mappings after growing to 12 MiB, got %d issued mappings for %d chunks",
			growMappings, len(p.chunks))
	}

	if err := p.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Async pregrow during Alloc may extend the 12 MiB file by one 4 MiB span
	// before Close; compute the exact expected 4 MiB span count from file size.
	statInfo, err := os.Stat(path)
	if err != nil {
		t.Fatalf("Stat(%s): %v", path, err)
	}
	wantMappings := int((statInfo.Size() + (4 << 20) - 1) / (4 << 20))
	if wantMappings < 3 || wantMappings > 4 {
		t.Fatalf("unexpected file size=%d bytes (wantMappings=%d, want 3..4)", statInfo.Size(), wantMappings)
	}

	// Reopen RW with 256 KiB chunkSize: file should map in wantMappings x 4 MiB spans.
	rw, err := Open(path, chunkSize)
	if err != nil {
		t.Fatalf("Reopen RW: %v", err)
	}
	if got := countIssuedMappings(rw); got != wantMappings {
		_ = rw.Close()
		t.Fatalf("reopen RW issued mappings=%d want %d for %d-byte file", got, wantMappings, info.Size())
	}
	for pid := uint64(1); pid < totalPages; pid += uint64(pagesPerChunk) {
		data, err := rw.Get(pid)
		if err != nil {
			_ = rw.Close()
			t.Fatalf("RW Get(%d): %v", pid, err)
		}
		if got := binary.LittleEndian.Uint64(data[:8]); got != pid {
			_ = rw.Close()
			t.Fatalf("RW page %d marker=%d want %d", pid, got, pid)
		}
	}
	if err := rw.Close(); err != nil {
		t.Fatalf("Close RW: %v", err)
	}

	// Reopen RO with 256 KiB chunkSize: 12 MiB should also map in 3 x 4 MiB spans.
	ro, err := OpenReadOnly(path, chunkSize)
	if err != nil {
		t.Fatalf("Reopen RO: %v", err)
	}
	if got := countIssuedMappings(ro); got != wantMappings {
		_ = ro.Close()
		t.Fatalf("reopen RO issued mappings=%d want %d for %d-byte file", got, wantMappings, info.Size())
	}
	for pid := uint64(1); pid < totalPages; pid += uint64(pagesPerChunk) {
		data, err := ro.Get(pid)
		if err != nil {
			_ = ro.Close()
			t.Fatalf("RO Get(%d): %v", pid, err)
		}
		if got := binary.LittleEndian.Uint64(data[:8]); got != pid {
			_ = ro.Close()
			t.Fatalf("RO page %d marker=%d want %d", pid, got, pid)
		}
	}
	if err := ro.Close(); err != nil {
		t.Fatalf("Close RO: %v", err)
	}

	// Verify RO with trailing partial chunk (8 MiB + 8 KiB -> 2 x 4 MiB spans + 1 partial mapping = 3).
	partialPath := filepath.Join(dir, "partial.db")
	f, err := os.Create(partialPath)
	if err != nil {
		t.Fatalf("Create partial: %v", err)
	}
	if err := f.Truncate((8 << 20) + 2*page.PageSize); err != nil {
		_ = f.Close()
		t.Fatalf("Truncate partial: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("Close partial: %v", err)
	}
	roPartial, err := OpenReadOnly(partialPath, chunkSize)
	if err != nil {
		t.Fatalf("OpenReadOnly partial: %v", err)
	}
	if got := countIssuedMappings(roPartial); got != 3 {
		_ = roPartial.Close()
		t.Fatalf("partial RO issued mappings=%d want 3", got)
	}
	if err := roPartial.Close(); err != nil {
		t.Fatalf("Close partial RO: %v", err)
	}
}
