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

func TestSnapshotLazyReadStripesAllocationAndUpgrade(t *testing.T) {
	t.Logf("unsafe.Sizeof(Snapshot{}) = %d", unsafe.Sizeof(Snapshot{}))
	if got := unsafe.Sizeof(Snapshot{}); got > 96 {
		t.Fatalf("unsafe.Sizeof(Snapshot{}) = %d, want <= 96", got)
	}

	d, err := Open(Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() {
		if err := d.Close(); err != nil {
			t.Fatalf("DB.Close: %v", err)
		}
	}()

	key := []byte("snapshot-lazy-stripe-key")
	val := []byte("snapshot-lazy-stripe-value")
	if err := d.SetSync(key, val); err != nil {
		t.Fatalf("SetSync: %v", err)
	}

	// Single-reader snapshot must stay unstriped and allocate only 1 object.
	buf := make([]byte, 0, len(val))
	allocs := testing.AllocsPerRun(200, func() {
		snap := d.AcquireSnapshot()
		if snap == nil {
			t.Fatal("AcquireSnapshot returned nil")
		}
		if snap.readStripes.Load() != nil {
			t.Fatal("fresh snapshot unexpectedly allocated readStripes")
		}
		var getErr error
		buf, getErr = snap.GetAppend(key, buf[:0])
		if getErr != nil {
			t.Fatalf("GetAppend: %v", getErr)
		}
		if snap.readStripes.Load() != nil {
			t.Fatal("single-reader snapshot unexpectedly upgraded to readStripes")
		}
		if err := snap.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	})
	if allocs > 1.0 {
		t.Fatalf("AcquireSnapshot+GetAppend+Close allocs/run = %v, want <= 1.0", allocs)
	}

	// Concurrent readers must lazily upgrade to readStripes and preserve
	// closed-state invariants after Close.
	snap := d.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	tok1, err := snap.beginRead()
	if err != nil {
		t.Fatalf("beginRead 1: %v", err)
	}
	if tok1 != -1 || snap.readStripes.Load() != nil {
		t.Fatalf("first reader upgraded prematurely: tok1=%d stripes=%p", tok1, snap.readStripes.Load())
	}
	tok2, err := snap.beginRead()
	if err != nil {
		t.Fatalf("beginRead 2: %v", err)
	}
	if snap.readStripes.Load() == nil {
		t.Fatal("second concurrent reader did not lazily upgrade readStripes")
	}
	tok3, err := snap.beginRead()
	if err != nil {
		t.Fatalf("beginRead 3: %v", err)
	}
	if tok3 < 0 {
		t.Fatalf("third reader after upgrade used unstriped token %d", tok3)
	}
	snap.endRead(tok3)
	snap.endRead(tok2)
	snap.endRead(tok1)
	if err := snap.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := snap.readStateSummary(); got != snapshotReadClosedBit {
		t.Fatalf("readStateSummary after striped Close = %#x, want %#x", got, snapshotReadClosedBit)
	}
	if _, err := snap.GetAppend(key, buf[:0]); !errors.Is(err, ErrClosed) {
		t.Fatalf("GetAppend after Close = %v, want ErrClosed", err)
	}
}

func TestSnapshotBoundedAdmissionStaysUnstripedUnderOverlappingReads(t *testing.T) {
	if got := unsafe.Sizeof(Snapshot{}); got > 96 {
		t.Fatalf("unsafe.Sizeof(Snapshot{}) = %d, want <= 96", got)
	}

	d, err := Open(Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() {
		if err := d.Close(); err != nil {
			t.Fatalf("DB.Close: %v", err)
		}
	}()

	key := []byte("bounded-unstriped-key")
	if err := d.SetSync(key, []byte("val")); err != nil {
		t.Fatalf("SetSync: %v", err)
	}

	snap, err := d.AcquireSnapshotWithAllocationAdmission(func(SnapshotAllocationSizes) error { return nil })
	if err != nil {
		t.Fatalf("AcquireSnapshotWithAllocationAdmission: %v", err)
	}
	if !snap.noLazyStripes {
		_ = snap.Close()
		t.Fatal("bounded snapshot did not set noLazyStripes")
	}

	// Overlapping reads on a bounded-admission snapshot must stay unstriped and
	// allocate 0 bytes.
	tok1, err := snap.beginRead()
	if err != nil {
		_ = snap.Close()
		t.Fatalf("beginRead 1: %v", err)
	}
	allocs := testing.AllocsPerRun(100, func() {
		tok2, err := snap.beginRead()
		if err != nil {
			t.Fatalf("beginRead 2: %v", err)
		}
		if tok2 != -1 {
			t.Fatalf("bounded snapshot upgraded to stripe token %d", tok2)
		}
		snap.endRead(tok2)
	})
	snap.endRead(tok1)
	if allocs != 0 {
		_ = snap.Close()
		t.Fatalf("overlapping beginRead/endRead on bounded snapshot allocated %v, want 0", allocs)
	}
	if snap.readStripes.Load() != nil {
		_ = snap.Close()
		t.Fatal("bounded snapshot allocated readStripes under overlapping reads")
	}
	if err := snap.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := snap.readStateSummary(); got != snapshotReadClosedBit {
		t.Fatalf("readStateSummary after Close = %#x, want %#x", got, snapshotReadClosedBit)
	}
	if _, err := snap.Get(key); !errors.Is(err, ErrClosed) {
		t.Fatalf("Get after Close = %v, want ErrClosed", err)
	}
}

func BenchmarkAcquireSnapshotGetAppendClose(b *testing.B) {
	d, err := Open(Options{Dir: b.TempDir()})
	if err != nil {
		b.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	const numKeys = 1024
	keys := make([][]byte, numKeys)
	val := make([]byte, 128)
	for i := range val {
		val[i] = byte(i)
	}
	for i := 0; i < numKeys; i++ {
		k := []byte(fmt.Sprintf("bench-snap-key-%06d", i))
		keys[i] = k
		if err := d.Set(k, val); err != nil {
			b.Fatalf("Set: %v", err)
		}
	}

	buf := make([]byte, 0, len(val))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		snap := d.AcquireSnapshot()
		if snap == nil {
			b.Fatal("AcquireSnapshot returned nil")
		}
		buf, err = snap.GetAppend(keys[i&(numKeys-1)], buf[:0])
		if err != nil {
			b.Fatalf("GetAppend: %v", err)
		}
		if err := snap.Close(); err != nil {
			b.Fatalf("Close: %v", err)
		}
	}
}

func BenchmarkAcquireSnapshotGetAppendCloseParallel(b *testing.B) {
	d, err := Open(Options{Dir: b.TempDir()})
	if err != nil {
		b.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	const numKeys = 1024
	keys := make([][]byte, numKeys)
	val := make([]byte, 128)
	for i := range val {
		val[i] = byte(i)
	}
	for i := 0; i < numKeys; i++ {
		k := []byte(fmt.Sprintf("bench-snap-par-key-%06d", i))
		keys[i] = k
		if err := d.Set(k, val); err != nil {
			b.Fatalf("Set: %v", err)
		}
	}

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		buf := make([]byte, 0, len(val))
		idx := 0
		for pb.Next() {
			snap := d.AcquireSnapshot()
			if snap == nil {
				b.Fatal("AcquireSnapshot returned nil")
			}
			var getErr error
			buf, getErr = snap.GetAppend(keys[idx&(numKeys-1)], buf[:0])
			if getErr != nil {
				b.Fatalf("GetAppend: %v", getErr)
			}
			if err := snap.Close(); err != nil {
				b.Fatalf("Close: %v", err)
			}
			idx++
		}
	})
}

func TestSnapshotDetachedBodyAndZeroValueSafeUnderRace(t *testing.T) {
	// Zero-value Snapshot must fail closed cleanly without panicking.
	zero := &Snapshot{}
	if _, err := zero.Get([]byte("k")); !errors.Is(err, ErrClosed) {
		t.Fatalf("zero.Get err=%v want ErrClosed", err)
	}
	if _, err := zero.GetAppend([]byte("k"), nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("zero.GetAppend err=%v want ErrClosed", err)
	}
	if zero.Pager() != nil {
		t.Fatal("zero.Pager != nil")
	}
	if zero.State() != nil {
		t.Fatal("zero.State != nil")
	}
	if _, ok := zero.StateToken(); ok {
		t.Fatal("zero.StateToken ok=true want false")
	}
	if _, err := zero.Iterator(nil, nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("zero.Iterator err=%v want ErrClosed", err)
	}
	zero.MarkForegroundRead()
	zero.DetachForegroundRead()
	if err := zero.Close(); err != nil {
		t.Fatalf("zero.Close err=%v", err)
	}

	d, err := Open(Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	key := []byte("detached-body-key")
	val := []byte("detached-body-val")
	if err := d.SetSync(key, val); err != nil {
		t.Fatalf("SetSync: %v", err)
	}

	// Ordinary snapshot detaches its pooled snapshotBody on Close.
	snap := d.AcquireSnapshot()
	if snap == nil || snap.snapshotBody == nil {
		t.Fatal("AcquireSnapshot returned nil handle or nil body")
	}
	if err := snap.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if snap.snapshotBody != nil {
		t.Fatal("expected pooled snapshotBody to be detached after Close")
	}
	// Acquire/close another snapshot (reusing the pooled body) and verify stale
	// handle remains permanently closed.
	fresh := d.AcquireSnapshot()
	if fresh == nil {
		t.Fatal("fresh AcquireSnapshot returned nil")
	}
	if _, err := snap.GetAppend(key, nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("stale snap.GetAppend err=%v want ErrClosed", err)
	}
	if err := fresh.Close(); err != nil {
		t.Fatalf("fresh.Close: %v", err)
	}

	// Concurrent GetAppend + Close must be -race clean with body detachment.
	for iter := 0; iter < 100; iter++ {
		s := d.AcquireSnapshot()
		if s == nil {
			t.Fatal("AcquireSnapshot returned nil")
		}
		var wg sync.WaitGroup
		for r := 0; r < 6; r++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				var buf [32]byte
				for j := 0; j < 20; j++ {
					got, getErr := s.GetAppend(key, buf[:0])
					if getErr != nil {
						if !errors.Is(getErr, ErrClosed) {
							t.Errorf("GetAppend unexpected err: %v", getErr)
						}
						return
					}
					if string(got) != string(val) {
						t.Errorf("GetAppend=%q want %q", got, val)
					}
				}
			}()
		}
		if err := s.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		wg.Wait()
	}
}

func TestAcquireSnapshotIntoLifecycleAndRace(t *testing.T) {
	d, err := Open(Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	key := []byte("inline-snap-key")
	val := []byte("inline-snap-val")
	if err := d.SetSync(key, val); err != nil {
		t.Fatalf("SetSync: %v", err)
	}

	// nil dst falls back to AcquireSnapshot.
	if fallback := d.AcquireSnapshotInto(nil); fallback == nil {
		t.Fatal("AcquireSnapshotInto(nil) returned nil")
	} else if err := fallback.Close(); err != nil {
		t.Fatalf("fallback.Close: %v", err)
	}

	// Inline acquire -> read -> CloseAndResetInline reuses storage cleanly at 0 allocs.
	var inline Snapshot
	var buf [64]byte
	// Warm pools.
	s := d.AcquireSnapshotInto(&inline)
	if s != &inline {
		t.Fatalf("AcquireSnapshotInto returned %p, want %p", s, &inline)
	}
	got, err := s.GetAppend(key, buf[:0])
	if err != nil || string(got) != string(val) {
		t.Fatalf("GetAppend=(%q, %v), want (%q, nil)", got, err, val)
	}
	reusable, err := s.CloseAndResetInline()
	if err != nil || !reusable {
		t.Fatalf("CloseAndResetInline=(%v, %v), want (true, nil)", reusable, err)
	}
	if inline.snapshotBody != nil || inline.closed.Load() || inline.finalized.Load() {
		t.Fatal("CloseAndResetInline did not reset inline Snapshot to zero value")
	}
	if _, err := inline.GetAppend(key, buf[:0]); !errors.Is(err, ErrClosed) {
		t.Fatalf("zeroed inline GetAppend err=%v, want ErrClosed", err)
	}

	allocs := testing.AllocsPerRun(200, func() {
		snap := d.AcquireSnapshotInto(&inline)
		if snap != &inline {
			panic("unexpected snapshot pointer")
		}
		out, getErr := snap.GetAppend(key, buf[:0])
		if getErr != nil || len(out) != len(val) {
			panic("unexpected GetAppend result")
		}
		ok, closeErr := snap.CloseAndResetInline()
		if closeErr != nil || !ok {
			panic("expected reusable clean close")
		}
	})
	if allocs != 0 {
		t.Fatalf("AcquireSnapshotInto+GetAppend+CloseAndResetInline allocs=%v, want 0", allocs)
	}

	// Active bound iterator prevents CloseAndResetInline from marking storage reusable.
	var iterInline Snapshot
	s = d.AcquireSnapshotInto(&iterInline)
	if s != &iterInline {
		t.Fatal("AcquireSnapshotInto(iter) failed")
	}
	it, err := s.Iterator(nil, nil)
	if err != nil {
		t.Fatalf("Iterator: %v", err)
	}
	reusable, err = s.CloseAndResetInline()
	if err != nil || reusable {
		t.Fatalf("CloseAndResetInline with live iterator=(%v, %v), want (false, nil)", reusable, err)
	}
	if err := it.Close(); err != nil {
		t.Fatalf("it.Close: %v", err)
	}
	if iterInline.snapshotBody != nil {
		t.Fatal("expected snapshotBody detached after bound iterator closed")
	}

	// Concurrent parallel inline acquire/read/close under -race.
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			var local Snapshot
			var scratch [64]byte
			for i := 0; i < 100; i++ {
				snap := d.AcquireSnapshotInto(&local)
				if snap != &local {
					t.Errorf("goroutine %d iter %d: AcquireSnapshotInto failed", id, i)
					return
				}
				out, getErr := snap.GetAppend(key, scratch[:0])
				if getErr != nil || string(out) != string(val) {
					t.Errorf("goroutine %d iter %d: GetAppend=(%q, %v)", id, i, out, getErr)
					_, _ = snap.CloseAndResetInline()
					return
				}
				ok, closeErr := snap.CloseAndResetInline()
				if closeErr != nil || !ok {
					t.Errorf("goroutine %d iter %d: CloseAndResetInline=(%v, %v)", id, i, ok, closeErr)
					return
				}
			}
		}(g)
	}
	wg.Wait()

	// Closed DB returns nil and leaves dst zeroed.
	if err := d.Close(); err != nil {
		t.Fatalf("Close db: %v", err)
	}
	var closedInline Snapshot
	if snap := d.AcquireSnapshotInto(&closedInline); snap != nil {
		t.Fatalf("AcquireSnapshotInto on closed DB = %v, want nil", snap)
	}
	if closedInline.snapshotBody != nil {
		t.Fatal("AcquireSnapshotInto on closed DB left non-nil snapshotBody")
	}
}
