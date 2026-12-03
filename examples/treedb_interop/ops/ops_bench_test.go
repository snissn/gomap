package ops

import (
	"testing"
)

func openSeededBenchDB(b *testing.B, reopen bool) (*DB, []byte, []byte) {
	b.Helper()
	dir := b.TempDir()
	d, err := Open(dir)
	if err != nil {
		b.Fatal(err)
	}
	if err := Seed(d); err != nil {
		d.Close()
		b.Fatal(err)
	}
	if reopen {
		if err := d.Close(); err != nil {
			b.Fatal(err)
		}
		d, err = Open(dir)
		if err != nil {
			b.Fatal(err)
		}
	}
	b.Cleanup(func() { _ = d.Close() })
	k, v := FixtureBuffers(KeyCount, 0, true)
	return d, k, v
}

func benchmarkIORead(b *testing.B, op, batchSize int, reopen bool) {
	d, k, _ := openSeededBenchDB(b, reopen)
	out := make([]byte, batchSize*ValueBytes)
	// Warm read path.
	for i := 0; i < KeyCount; i += batchSize {
		if rc := IO(d, op, batchSize, KeyBytes, ValueBytes, k[i*KeyBytes:(i+batchSize)*KeyBytes], out); rc != int32(batchSize*ValueBytes) {
			b.Fatalf("warmup rc=%d", rc)
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	var sink int32
	for i := 0; i < b.N; i++ {
		s := (i * batchSize) & (KeyCount - 1)
		rc := IO(d, op, batchSize, KeyBytes, ValueBytes, k[s*KeyBytes:(s+batchSize)*KeyBytes], out)
		if rc != int32(batchSize*ValueBytes) {
			b.Fatalf("rc=%d", rc)
		}
		sink += rc
	}
	b.StopTimer()
	if sink == 0 {
		b.Fatal("unexpected zero sink")
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*batchSize), "ns/key")
}

func BenchmarkIO_Noop_1(b *testing.B)    { benchmarkIORead(b, OpNoop, 1, true) }
func BenchmarkIO_Noop_64(b *testing.B)   { benchmarkIORead(b, OpNoop, 64, true) }
func BenchmarkIO_WarmGet_1(b *testing.B) { benchmarkIORead(b, OpRead, 1, true) }
func BenchmarkIO_WarmGet_64(b *testing.B) {
	benchmarkIORead(b, OpRead, 64, true)
}
func BenchmarkIO_DirtyGet_64(b *testing.B) {
	benchmarkIORead(b, OpRead, 64, false)
}

func benchmarkIOSyncUpdate(b *testing.B, batchSize int) {
	d, k, v := openSeededBenchDB(b, true)
	for i := 0; i < KeyCount; i++ {
		v[i*ValueBytes] ^= 1
	}
	// Warm up one write batch so steady-state per-op allocations are isolated.
	if rc := IO(d, OpWrite, batchSize, KeyBytes, ValueBytes, k[:batchSize*KeyBytes], v[:batchSize*ValueBytes]); rc != 0 {
		b.Fatalf("warmup write rc=%d", rc)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s := (i * batchSize) & (KeyCount - 1)
		if rc := IO(d, OpWrite, batchSize, KeyBytes, ValueBytes, k[s*KeyBytes:(s+batchSize)*KeyBytes], v[s*ValueBytes:(s+batchSize)*ValueBytes]); rc != 0 {
			b.Fatalf("write rc=%d", rc)
		}
	}
	b.StopTimer()
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*batchSize), "ns/key")
}

func BenchmarkIO_SyncUpdate_1(b *testing.B)  { benchmarkIOSyncUpdate(b, 1) }
func BenchmarkIO_SyncUpdate_64(b *testing.B) { benchmarkIOSyncUpdate(b, 64) }

func BenchmarkHandleLookup(b *testing.B) {
	d, err := Open(b.TempDir())
	if err != nil {
		b.Fatal(err)
	}
	h := Register(d)
	if h <= 256 {
		Close(h)
		b.Fatalf("expected handle > 256, got %d", h)
	}
	defer func() {
		if rc := Close(h); rc != 0 {
			b.Fatalf("close: %d", rc)
		}
	}()
	b.ReportAllocs()
	b.ResetTimer()
	var sink int32
	for i := 0; i < b.N; i++ {
		l, ok := Acquire(h)
		if !ok || l.DB() == nil {
			b.Fatal("acquire failed")
		}
		l.Release()
		sink++
	}
	if sink == 0 {
		b.Fatal("unexpected zero sink")
	}
}
