package caching

import (
	"bytes"
	"encoding/binary"
	"errors"
	"sync"
	"testing"
	"time"

	backenddb "github.com/snissn/gomap/TreeDB/db"
)

func openCOWSnapshotIteratorTestDB(tb testing.TB) (*DB, *backenddb.DB) {
	tb.Helper()
	dir := tb.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		tb.Fatalf("backend open: %v", err)
	}
	cached, err := Open(dir, backend, Options{
		DisableWAL:     true,
		AllowUnsafe:    true,
		MemtableMode:   "cow_btree",
		MemtableShards: 1,
		FlushThreshold: 1 << 30,
	})
	if err != nil {
		_ = backend.Close()
		tb.Fatalf("cached open: %v", err)
	}
	tb.Cleanup(func() {
		_ = cached.Close()
		_ = backend.Close()
	})
	return cached, backend
}

func TestSnapshotBoundIterator_ForEachKey_ParityAndEarlyStop(t *testing.T) {
	cached, _ := openCOWSnapshotIteratorTestDB(t)

	// 2500 keys crosses multiple 1024-key chunks and leaves a partial tail.
	const total = 2500
	var kbuf [8]byte
	for i := 0; i < total; i++ {
		binary.BigEndian.PutUint64(kbuf[:], uint64(i))
		if err := cached.Set(kbuf[:], []byte{1}); err != nil {
			t.Fatalf("Set(%d): %v", i, err)
		}
	}

	snap := cached.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot=nil")
	}
	defer func() { _ = snap.Close() }()

	// Full scan parity vs Valid/Key/Next.
	itRef, err := snap.Iterator(nil, nil)
	if err != nil {
		t.Fatalf("ref Iterator: %v", err)
	}
	defer itRef.Close()
	var want [][]byte
	for ; itRef.Valid(); itRef.Next() {
		want = append(want, append([]byte(nil), itRef.Key()...))
	}
	if err := itRef.Error(); err != nil {
		t.Fatalf("ref Error: %v", err)
	}
	if len(want) != total {
		t.Fatalf("want %d keys, got %d", total, len(want))
	}

	itScan, err := snap.Iterator(nil, nil)
	if err != nil {
		t.Fatalf("scan Iterator: %v", err)
	}
	defer itScan.Close()
	sbi, ok := itScan.(*snapshotBoundIterator)
	if !ok {
		t.Fatalf("expected *snapshotBoundIterator, got %T", itScan)
	}
	var got [][]byte
	if err := sbi.ForEachKey(func(k []byte) bool {
		got = append(got, append([]byte(nil), k...))
		return true
	}); err != nil {
		t.Fatalf("ForEachKey: %v", err)
	}
	if len(got) != len(want) {
		t.Fatalf("ForEachKey len=%d want=%d", len(got), len(want))
	}
	for i := range want {
		if !bytes.Equal(got[i], want[i]) {
			t.Fatalf("mismatch at %d: got %x want %x", i, got[i], want[i])
		}
	}

	// Early stop across chunk boundary (stop at key 1500).
	itStop, err := snap.Iterator(nil, nil)
	if err != nil {
		t.Fatalf("stop Iterator: %v", err)
	}
	defer itStop.Close()
	seen := 0
	if err := itStop.(*snapshotBoundIterator).ForEachKey(func(k []byte) bool {
		seen++
		return seen < 1500
	}); err != nil {
		t.Fatalf("early stop ForEachKey: %v", err)
	}
	if seen != 1500 {
		t.Fatalf("early stop seen=%d want=1500", seen)
	}

	// Empty range.
	var lo, hi [8]byte
	binary.BigEndian.PutUint64(lo[:], 99999)
	binary.BigEndian.PutUint64(hi[:], 100000)
	itEmpty, err := snap.Iterator(lo[:], hi[:])
	if err != nil {
		t.Fatalf("empty Iterator: %v", err)
	}
	defer itEmpty.Close()
	emptyCount := 0
	if err := itEmpty.(*snapshotBoundIterator).ForEachKey(func(k []byte) bool {
		emptyCount++
		return true
	}); err != nil {
		t.Fatalf("empty ForEachKey: %v", err)
	}
	if emptyCount != 0 {
		t.Fatalf("emptyCount=%d want=0", emptyCount)
	}

	// Nil callback returns ErrClosed.
	if err := sbi.ForEachKey(nil); !errors.Is(err, backenddb.ErrClosed) {
		t.Fatalf("nil fn err=%v want ErrClosed", err)
	}
}

func TestSnapshotBoundIterator_ForEachKey_PanicReleasesReadGate(t *testing.T) {
	cached, _ := openCOWSnapshotIteratorTestDB(t)
	for i := 0; i < 64; i++ {
		var k [8]byte
		binary.BigEndian.PutUint64(k[:], uint64(i))
		if err := cached.Set(k[:], []byte{1}); err != nil {
			t.Fatalf("Set: %v", err)
		}
	}

	snap := cached.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot=nil")
	}
	it, err := snap.Iterator(nil, nil)
	if err != nil {
		_ = snap.Close()
		t.Fatalf("Iterator: %v", err)
	}

	panicked := false
	func() {
		defer func() {
			if r := recover(); r != nil {
				panicked = true
			}
		}()
		_ = it.(*snapshotBoundIterator).ForEachKey(func(k []byte) bool {
			panic("boom-in-callback")
		})
	}()
	if !panicked {
		t.Fatal("expected callback panic")
	}

	// Close iterator + snapshot with timeout to prove moveMu and read gate were released.
	done := make(chan error, 1)
	go func() {
		err1 := it.Close()
		err2 := snap.Close()
		done <- errors.Join(err1, err2)
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Close after recovered panic failed: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Snapshot.Close hung after recovered panic in ForEachKey")
	}
}

func TestSnapshotBoundIterator_ForEachKey_ConcurrentSnapshotClose(t *testing.T) {
	cached, _ := openCOWSnapshotIteratorTestDB(t)
	var kbuf [8]byte
	for i := 0; i < 16000; i++ {
		binary.BigEndian.PutUint64(kbuf[:], uint64(i))
		if err := cached.Set(kbuf[:], []byte{1}); err != nil {
			t.Fatalf("Set: %v", err)
		}
	}

	for iter := 0; iter < 8; iter++ {
		snap := cached.AcquireSnapshot()
		if snap == nil {
			t.Fatal("AcquireSnapshot=nil")
		}
		it, err := snap.Iterator(nil, nil)
		if err != nil {
			_ = snap.Close()
			t.Fatalf("Iterator: %v", err)
		}

		started := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(1)
		var scanErr error
		go func() {
			defer wg.Done()
			first := true
			scanErr = it.(*snapshotBoundIterator).ForEachKey(func(k []byte) bool {
				if first {
					first = false
					close(started)
				}
				return true
			})
		}()

		<-started
		closeErr := snap.Close()
		wg.Wait()
		_ = it.Close()
		if closeErr != nil {
			t.Fatalf("snap.Close: %v", closeErr)
		}
		if scanErr != nil && !errors.Is(scanErr, backenddb.ErrClosed) {
			t.Fatalf("unexpected ForEachKey error under concurrent close: %v", scanErr)
		}
	}
}

func TestSnapshotBoundIterator_ShardedStripes(t *testing.T) {
	cached, _ := openCOWSnapshotIteratorTestDB(t)
	if err := cached.Set([]byte("k1"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	snap := cached.AcquireSnapshot()
	defer func() { _ = snap.Close() }()

	seen := make(map[uint32]bool)
	for i := 0; i < cowReadGateShards; i++ {
		it, err := snap.Iterator(nil, nil)
		if err != nil {
			t.Fatalf("Iterator %d: %v", i, err)
		}
		seen[it.(*snapshotBoundIterator).stripe] = true
		_ = it.Close()
	}
	if len(seen) != cowReadGateShards {
		t.Fatalf("expected %d distinct stripes across %d iterators, got %d", cowReadGateShards, cowReadGateShards, len(seen))
	}
}

func BenchmarkSnapshotIterator_4c_Scan(b *testing.B) {
	cached, _ := openCOWSnapshotIteratorTestDB(b)
	const rows = 100000
	var kbuf [17]byte
	kbuf[0] = 2
	for i := 0; i < rows; i++ {
		binary.BigEndian.PutUint64(kbuf[1:9], uint64(i%128)^(1<<63))
		binary.BigEndian.PutUint64(kbuf[9:17], uint64(i)^(1<<63))
		if err := cached.Set(kbuf[:], []byte{1}); err != nil {
			b.Fatalf("Set: %v", err)
		}
	}
	if err := cached.Checkpoint(); err != nil {
		b.Fatalf("Checkpoint: %v", err)
	}

	b.Run("ValidKeyNext_4c", func(b *testing.B) {
		b.ReportAllocs()
		// SetParallelism(1) spawns GOMAXPROCS workers (4 goroutines under -cpu=4 / GOMAXPROCS=4).
		b.SetParallelism(1)
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				snap := cached.AcquireSnapshot()
				it, err := snap.Iterator(nil, nil)
				if err != nil {
					b.Fatal(err)
				}
				n := 0
				for ; it.Valid(); it.Next() {
					if len(it.Key()) == 17 {
						n++
					}
				}
				if err := it.Error(); err != nil {
					b.Fatal(err)
				}
				_ = it.Close()
				_ = snap.Close()
				if n != rows {
					b.Fatalf("got %d rows want %d", n, rows)
				}
			}
		})
		b.StopTimer()
		b.ReportMetric(float64(b.N*rows)/b.Elapsed().Seconds(), "rows/s")
	})

	b.Run("ForEachKey_4c", func(b *testing.B) {
		b.ReportAllocs()
		// SetParallelism(1) spawns GOMAXPROCS workers (4 goroutines under -cpu=4 / GOMAXPROCS=4).
		b.SetParallelism(1)
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				snap := cached.AcquireSnapshot()
				it, err := snap.Iterator(nil, nil)
				if err != nil {
					b.Fatal(err)
				}
				n := 0
				if err := it.(*snapshotBoundIterator).ForEachKey(func(k []byte) bool {
					if len(k) == 17 {
						n++
					}
					return true
				}); err != nil {
					b.Fatal(err)
				}
				_ = it.Close()
				_ = snap.Close()
				if n != rows {
					b.Fatalf("got %d rows want %d", n, rows)
				}
			}
		})
		b.StopTimer()
		b.ReportMetric(float64(b.N*rows)/b.Elapsed().Seconds(), "rows/s")
	})
}
