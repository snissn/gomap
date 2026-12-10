package db

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"unsafe"
)

func TestSnapshotReadStripePadding(t *testing.T) {
	if got := unsafe.Sizeof(snapshotReadStripe{}); got != 64 {
		t.Fatalf("snapshotReadStripe size = %d, want 64", got)
	}
}

func TestSnapshotConcurrentGetAndCloseFinalizesOnce(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() {
		if err := d.Close(); err != nil {
			t.Fatalf("DB.Close: %v", err)
		}
	}()

	const numKeys = 64
	keys := make([][]byte, numKeys)
	for i := 0; i < numKeys; i++ {
		k := []byte(fmt.Sprintf("k-%03d", i))
		v := []byte(fmt.Sprintf("val-%03d", i))
		keys[i] = k
		if err := d.Set(k, v); err != nil {
			t.Fatalf("Set(%q): %v", k, err)
		}
	}

	const rounds = 32
	const readers = 16
	for round := 0; round < rounds; round++ {
		snap := d.AcquireSnapshot()
		if snap == nil {
			t.Fatalf("round %d: AcquireSnapshot returned nil", round)
		}

		receipt := &snapshotCleanupReceipt{snapshot: snap}
		if err := snap.AdoptSnapshotCleanupCompletion(receipt); err != nil {
			t.Fatalf("round %d: AdoptSnapshotCleanupCompletion: %v", round, err)
		}

		start := make(chan struct{})
		var wg sync.WaitGroup
		var errCh = make(chan error, readers)

		for r := 0; r < readers; r++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				<-start
				for i := 0; i < 64; i++ {
					k := keys[(id+i)%numKeys]
					v, err := snap.Get(k)
					if err != nil {
						if errors.Is(err, ErrClosed) {
							return
						}
						errCh <- fmt.Errorf("round %d reader %d Get(%q): %w", round, id, k, err)
						return
					}
					want := fmt.Sprintf("val-%03d", (id+i)%numKeys)
					if string(v) != want {
						errCh <- fmt.Errorf("round %d reader %d Get(%q) = %q, want %q", round, id, k, v, want)
						return
					}
				}
			}(r)
		}

		closeDone := make(chan error, 1)
		go func() {
			<-start
			closeDone <- snap.Close()
		}()

		close(start)
		wg.Wait()
		if err := <-closeDone; err != nil {
			t.Fatalf("round %d: snap.Close: %v", round, err)
		}
		close(errCh)
		for err := range errCh {
			t.Fatal(err)
		}

		receipt.mu.Lock()
		gotCalls := receipt.calls
		gotErr := receipt.err
		receipt.mu.Unlock()
		if gotCalls != 1 || gotErr != nil {
			t.Fatalf("round %d: finalizations = %d (err=%v), want 1 (nil)", round, gotCalls, gotErr)
		}
		if got := snap.readStateSummary(); got != snapshotReadClosedBit {
			t.Fatalf("round %d: readStateSummary = %#x, want %#x", round, got, snapshotReadClosedBit)
		}
		if _, err := snap.Get(keys[0]); !errors.Is(err, ErrClosed) {
			t.Fatalf("round %d: Get after Close = %v, want ErrClosed", round, err)
		}
	}
}

func BenchmarkSnapshotBeginEndReadParallel(b *testing.B) {
	var s Snapshot
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			stripe, err := s.beginRead()
			if err != nil {
				b.Fatalf("beginRead: %v", err)
			}
			s.endRead(stripe)
		}
	})
}

func TestSnapshotPoolGetPutAndFinalizedReadStripes(t *testing.T) {
	pool := NewSnapshotPool()
	s := pool.Get()
	if s == nil {
		t.Fatal("SnapshotPool.Get returned nil")
	}
	if got := s.generation.Load(); got != 1 {
		t.Fatalf("generation = %d, want 1", got)
	}
	if !s.closed.Load() {
		t.Fatal("new snapshot from pool should start closed")
	}
	if s.registryShardHint != snapshotShardHintUnset {
		t.Fatalf("registryShardHint = %d, want %d", s.registryShardHint, snapshotShardHintUnset)
	}
	// Direct Put on an unfinalized snapshot must still mark all read stripes closed.
	s.closed.Store(false)
	s.resetReadStripes()
	pool.Put(s)
	if !s.closed.Load() {
		t.Fatal("Put did not mark snapshot closed")
	}
	if got := s.readStateSummary(); got != snapshotReadClosedBit {
		t.Fatalf("readStateSummary after direct Put = %#x, want %#x", got, snapshotReadClosedBit)
	}

	// Put after finalized close must also preserve closed state and stripes.
	s2 := pool.Get()
	s2.closed.Store(true)
	s2.markReadStripesClosed()
	s2.finalized.Store(true)
	pool.Put(s2)
	if !s2.closed.Load() {
		t.Fatal("Put cleared closed flag on finalized snapshot")
	}
	if got := s2.readStateSummary(); got != snapshotReadClosedBit {
		t.Fatalf("readStateSummary after finalized Put = %#x, want %#x", got, snapshotReadClosedBit)
	}
}

func BenchmarkSnapshotPoolGetPutParallel(b *testing.B) {
	pool := NewSnapshotPool()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			s := pool.Get()
			s.closed.Store(true)
			s.markReadStripesClosed()
			s.finalized.Store(true)
			pool.Put(s)
		}
	})
}
