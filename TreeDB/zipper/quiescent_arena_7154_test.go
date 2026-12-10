package zipper

import "testing"

func TestQuiescentArena7154_ReleaseSpanNativeLeafLogPayloadArenas(t *testing.T) {
	ReleaseQuiescentSpanNativeLeafLogPayloadArenas(0)
	t.Cleanup(func() { ReleaseQuiescentSpanNativeLeafLogPayloadArenas(0) })

	a1 := acquireSpanNativeLeafLogPayloadArena(2 << 20)
	a2 := acquireSpanNativeLeafLogPayloadArena(512 << 10)
	releaseSpanNativeLeafLogPayloadArena(a1)
	releaseSpanNativeLeafLogPayloadArena(a2)

	spanNativeLeafLogPayloadArenaStrongMu.Lock()
	beforeBytes := spanNativeLeafLogPayloadArenaStrongBytes
	beforeCount := spanNativeLeafLogPayloadArenaStrongCount
	spanNativeLeafLogPayloadArenaStrongMu.Unlock()
	if beforeCount != 2 || beforeBytes < (2<<20)+(512<<10) {
		t.Fatalf("unexpected strong slots before trim: count=%d bytes=%d", beforeCount, beforeBytes)
	}

	// Trim to 1 MiB should evict the 2 MiB arena and keep the 512 KiB arena.
	dropped := ReleaseQuiescentSpanNativeLeafLogPayloadArenas(1 << 20)
	if dropped < (2 << 20) {
		t.Fatalf("dropped=%d want >= %d", dropped, 2<<20)
	}
	spanNativeLeafLogPayloadArenaStrongMu.Lock()
	midBytes := spanNativeLeafLogPayloadArenaStrongBytes
	midCount := spanNativeLeafLogPayloadArenaStrongCount
	spanNativeLeafLogPayloadArenaStrongMu.Unlock()
	if midCount != 1 || midBytes > (1<<20) {
		t.Fatalf("unexpected strong slots after 1MiB trim: count=%d bytes=%d", midCount, midBytes)
	}

	// Trim to 0 drops all remaining strong slots.
	droppedZero := ReleaseQuiescentSpanNativeLeafLogPayloadArenas(0)
	if droppedZero != midBytes {
		t.Fatalf("droppedZero=%d want %d", droppedZero, midBytes)
	}
	spanNativeLeafLogPayloadArenaStrongMu.Lock()
	afterBytes := spanNativeLeafLogPayloadArenaStrongBytes
	afterCount := spanNativeLeafLogPayloadArenaStrongCount
	spanNativeLeafLogPayloadArenaStrongMu.Unlock()
	if afterCount != 0 || afterBytes != 0 {
		t.Fatalf("expected empty strong slots after zero trim, got count=%d bytes=%d", afterCount, afterBytes)
	}
}
