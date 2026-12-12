package valuelog

import "testing"

func TestFileDecodeScratch_ContendedTryLockFallsBackToPool(t *testing.T) {
	f := &File{}
	f.scratchMu.Lock()
	defer f.scratchMu.Unlock()

	// Both takeDecodeScratch and releaseDecodeScratch must be strictly
	// non-blocking when scratchMu is held by another reader, falling back
	// to the global P-local sync.Pool without deadlocking or spinning.
	buf := f.takeDecodeScratch(8 << 10)
	if cap(buf) < 8<<10 {
		t.Fatalf("cap(buf)=%d want >=8KiB", cap(buf))
	}
	f.releaseDecodeScratch(buf)
}

func BenchmarkFileDecodeScratchParallel(b *testing.B) {
	f := &File{}
	f.releaseDecodeScratch(make([]byte, 0, 16<<10))
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			buf := f.takeDecodeScratch(8 << 10)
			f.releaseDecodeScratch(buf)
		}
	})
}
