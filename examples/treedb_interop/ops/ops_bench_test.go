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
	k, v := Buffer(N, 0, true)
	return d, k, v
}

func benchmarkIORead(b *testing.B, op, width int, reopen bool) {
	d, k, _ := openSeededBenchDB(b, reopen)
	out := make([]byte, width*V)
	// Warm read path.
	for i := 0; i < N; i += width {
		if rc := IO(d, op, width, K, V, k[i*K:(i+width)*K], out); rc != int32(width*V) {
			b.Fatalf("warmup rc=%d", rc)
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	var sink int32
	for i := 0; i < b.N; i++ {
		s := (i * width) & (N - 1)
		rc := IO(d, op, width, K, V, k[s*K:(s+width)*K], out)
		if rc != int32(width*V) {
			b.Fatalf("rc=%d", rc)
		}
		sink += rc
	}
	b.StopTimer()
	if sink == 0 {
		b.Fatal("unexpected zero sink")
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*width), "ns/key")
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

func benchmarkIOSyncUpdate(b *testing.B, width int) {
	d, k, v := openSeededBenchDB(b, true)
	for i := 0; i < N; i++ {
		v[i*V] ^= 1
	}
	// Warm up one write batch so steady-state per-op allocations are isolated.
	if rc := IO(d, OpWrite, width, K, V, k[:width*K], v[:width*V]); rc != 0 {
		b.Fatalf("warmup write rc=%d", rc)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s := (i * width) & (N - 1)
		if rc := IO(d, OpWrite, width, K, V, k[s*K:(s+width)*K], v[s*V:(s+width)*V]); rc != 0 {
			b.Fatalf("write rc=%d", rc)
		}
	}
	b.StopTimer()
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*width), "ns/key")
}

func BenchmarkIO_SyncUpdate_1(b *testing.B)  { benchmarkIOSyncUpdate(b, 1) }
func BenchmarkIO_SyncUpdate_64(b *testing.B) { benchmarkIOSyncUpdate(b, 64) }

func BenchmarkHandleLookup(b *testing.B) {
	d, err := Open(b.TempDir())
	if err != nil {
		b.Fatal(err)
	}
	// Advance handle sequence > 256 so uint64 boxing is actually measured.
	var h uint64
	for {
		h = Register(d)
		if h > 256 {
			break
		}
		handles.Delete(h)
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
		sink += Use(h, func(db *DB) int32 {
			if db == nil {
				return Invalid
			}
			return 1
		})
	}
	if sink == 0 {
		b.Fatal("unexpected zero sink")
	}
}
