package memtable

import "testing"

func TestAppendOnlyKeyArena_GeometricGrowthRetainAndDrop(t *testing.T) {
	var a appendOnlyKeyArena
	// Small allocation stays at the 2 KiB default chunk.
	b0 := a.alloc(16)
	if len(b0) != 16 || cap(a.cur) != appendOnlyKeyArenaDefaultChunk {
		t.Fatalf("first chunk cap=%d want %d", cap(a.cur), appendOnlyKeyArenaDefaultChunk)
	}
	// Allocate >128 KiB of 32-byte keys so geometric growth reaches 64 KiB.
	for i := 0; i < 5000; i++ {
		dst := a.alloc(32)
		dst[0] = byte(i)
		dst[31] = byte(i >> 8)
	}
	if cap(a.cur) != appendOnlyKeyArenaMaxChunk {
		t.Fatalf("grown chunk cap=%d want %d", cap(a.cur), appendOnlyKeyArenaMaxChunk)
	}

	// Reset retains bounded chunks locally; warm reuse must not exceed caps.
	a.reset()
	if len(a.retained) == 0 || a.retainedB == 0 {
		t.Fatalf("expected retained chunks after reset, got len=%d bytes=%d", len(a.retained), a.retainedB)
	}
	if len(a.retained) > appendOnlyKeyArenaRetainChunks || a.retainedB > appendOnlyKeyArenaRetainMaxCap {
		t.Fatalf("retained bounds exceeded: chunks=%d bytes=%d", len(a.retained), a.retainedB)
	}

	// Warm allocations after reset reuse retained chunks with 0 allocs.
	allocs := testing.AllocsPerRun(50, func() {
		for i := 0; i < 1024; i++ {
			dst := a.alloc(32)
			dst[0] = byte(i)
		}
		a.reset()
	})
	if allocs != 0 {
		t.Fatalf("warm keyArena alloc+reset allocs=%.2f want 0", allocs)
	}

	a.dropRetained()
	if len(a.retained) != 0 || a.retainedB != 0 {
		t.Fatalf("expected dropRetained to clear retained chunks, got len=%d bytes=%d", len(a.retained), a.retainedB)
	}
}
