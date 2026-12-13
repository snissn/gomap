package caching

import (
	"bytes"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
)

func newCachedSnapshotTestDB(t *testing.T) (*DB, *backenddb.DB) {
	t.Helper()
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("backend open: %v", err)
	}
	cached, err := Open(dir, backend, Options{DisableWAL: true, AllowUnsafe: true, FlushThreshold: 1 << 30})
	if err != nil {
		_ = backend.Close()
		t.Fatalf("cached open: %v", err)
	}
	return cached, backend
}

func TestAcquireSnapshot_CachedPathAllocsAreBounded(t *testing.T) {
	cached, backend := newCachedSnapshotTestDB(t)
	defer func() {
		_ = cached.Close()
		_ = backend.Close()
	}()

	if err := cached.Set([]byte("alloc-key"), []byte("alloc-value")); err != nil {
		t.Fatalf("Set: %v", err)
	}
	warm := cached.AcquireSnapshot()
	if warm == nil {
		t.Fatal("warm AcquireSnapshot=nil")
	}
	if warm.view == nil {
		_ = warm.Close()
		t.Fatal("warm snapshot used backend fast path; want cached path")
	}
	if err := warm.Close(); err != nil {
		t.Fatalf("warm Close: %v", err)
	}

	allocs := testing.AllocsPerRun(1000, func() {
		snap := cached.AcquireSnapshot()
		if snap == nil {
			panic("AcquireSnapshot=nil")
		}
		if snap.view == nil {
			panic("AcquireSnapshot did not retain queued cached view")
		}
		if err := snap.Close(); err != nil {
			panic(err)
		}
	})
	// Only the exported caching.Snapshot handle is allocated per acquisition;
	// cachingSnapshotBody and its inline backenddb.Snapshot are reused via pool
	// after clean Close(). Keep the safety cost bounded to that single handle.
	if allocs > 1.1 {
		t.Fatalf("cached AcquireSnapshot allocs/run=%f want <= 1.1", allocs)
	}
}

func TestAcquireSnapshot_CachedPathSnapshotIsolationAcrossAcquisitions(t *testing.T) {
	cached, backend := newCachedSnapshotTestDB(t)
	defer func() {
		_ = cached.Close()
		_ = backend.Close()
	}()

	key := []byte("snapshot-acquisition-isolation")
	if err := cached.Set(key, []byte("old")); err != nil {
		t.Fatalf("Set old: %v", err)
	}
	oldSnap := cached.AcquireSnapshot()
	if oldSnap == nil {
		t.Fatal("old AcquireSnapshot=nil")
	}
	defer func() { _ = oldSnap.Close() }()

	if err := cached.Set(key, []byte("new")); err != nil {
		t.Fatalf("Set new: %v", err)
	}
	newSnap := cached.AcquireSnapshot()
	if newSnap == nil {
		t.Fatal("new AcquireSnapshot=nil")
	}
	defer func() { _ = newSnap.Close() }()

	gotOld, err := oldSnap.GetAppend(key, nil)
	if err != nil {
		t.Fatalf("old snapshot GetAppend: %v", err)
	}
	if !bytes.Equal(gotOld, []byte("old")) {
		t.Fatalf("old snapshot value=%q want old", string(gotOld))
	}
	gotNew, err := newSnap.GetAppend(key, nil)
	if err != nil {
		t.Fatalf("new snapshot GetAppend: %v", err)
	}
	if !bytes.Equal(gotNew, []byte("new")) {
		t.Fatalf("new snapshot value=%q want new", string(gotNew))
	}
}

func TestAcquireSnapshot_CachedPathConcurrentAcquireCloseWithWrites(t *testing.T) {
	cached, backend := newCachedSnapshotTestDB(t)
	defer func() {
		_ = cached.Close()
		_ = backend.Close()
	}()

	key := []byte("snapshot-concurrent-cached-key")
	if err := cached.Set(key, []byte("v00")); err != nil {
		t.Fatalf("Set seed: %v", err)
	}
	seed := cached.AcquireSnapshot()
	if seed == nil {
		t.Fatal("seed AcquireSnapshot=nil")
	}
	if err := seed.Close(); err != nil {
		t.Fatalf("seed Close: %v", err)
	}

	var stop atomic.Bool
	errCh := make(chan error, 1)
	publishErr := func(err error) {
		if err == nil {
			return
		}
		if stop.CompareAndSwap(false, true) {
			errCh <- err
		}
	}

	var wg sync.WaitGroup
	for worker := 0; worker < 4; worker++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < 250 && !stop.Load(); i++ {
				snap := cached.AcquireSnapshot()
				if snap == nil {
					publishErr(fmt.Errorf("worker %d acquire %d: nil snapshot", worker, i))
					return
				}
				var got []byte
				var err error
				if i%2 == 0 {
					got, err = snap.Get(key)
				} else {
					got, err = snap.GetAppend(key, nil)
				}
				closeErr := snap.Close()
				if err != nil {
					publishErr(fmt.Errorf("worker %d get %d: %w", worker, i, err))
					return
				}
				if len(got) == 0 {
					publishErr(fmt.Errorf("worker %d get %d: empty value", worker, i))
					return
				}
				if closeErr != nil {
					publishErr(fmt.Errorf("worker %d close %d: %w", worker, i, closeErr))
					return
				}
			}
		}(worker)
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 1; i <= 25 && !stop.Load(); i++ {
			value := []byte(fmt.Sprintf("v%02d", i))
			if err := cached.Set(key, value); err != nil {
				publishErr(fmt.Errorf("writer set %d: %w", i, err))
				return
			}
		}
	}()

	wg.Wait()
	select {
	case err := <-errCh:
		t.Fatal(err)
	default:
	}
}

func TestAcquireBackendSnapshotFastPath_InvalidatesOnWriteAndRecoversAfterCheckpoint(t *testing.T) {
	cached, backend := newCachedSnapshotTestDB(t)
	defer func() {
		_ = cached.Close()
		_ = backend.Close()
	}()

	key := []byte("fast-path-invalidation-key")
	if err := cached.Set(key, []byte("v1")); err != nil {
		t.Fatalf("Set v1: %v", err)
	}
	if err := cached.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint 1: %v", err)
	}

	// Warm and hit the lock-free fast-path cache twice on the same clean view.
	for i := 0; i < 2; i++ {
		snap := cached.AcquireSnapshot()
		if snap == nil {
			t.Fatalf("round %d: AcquireSnapshot=nil", i)
		}
		if snap.view != nil {
			_ = snap.Close()
			t.Fatalf("round %d: expected backend fast path (view==nil)", i)
		}
		got, err := snap.GetAppend(key, nil)
		if err != nil {
			_ = snap.Close()
			t.Fatalf("round %d: GetAppend: %v", i, err)
		}
		if !bytes.Equal(got, []byte("v1")) {
			_ = snap.Close()
			t.Fatalf("round %d: got=%q want v1", i, got)
		}
		if err := snap.Close(); err != nil {
			t.Fatalf("round %d: Close: %v", i, err)
		}
	}

	// Writing a newer value must immediately bypass the backend fast path.
	if err := cached.Set(key, []byte("v2")); err != nil {
		t.Fatalf("Set v2: %v", err)
	}
	if fast := cached.AcquireBackendSnapshotFastPath(); fast != nil {
		_ = fast.Close()
		t.Fatal("AcquireBackendSnapshotFastPath succeeded with dirty mutable memtable")
	}
	snap := cached.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot after write=nil")
	}
	got, err := snap.GetAppend(key, nil)
	if err != nil {
		_ = snap.Close()
		t.Fatalf("GetAppend after write: %v", err)
	}
	if !bytes.Equal(got, []byte("v2")) {
		_ = snap.Close()
		t.Fatalf("got=%q want v2", got)
	}
	if err := snap.Close(); err != nil {
		t.Fatalf("Close after write: %v", err)
	}

	// After Checkpoint, the new clean view must take the backend fast path again.
	if err := cached.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint 2: %v", err)
	}
	snap2 := cached.AcquireSnapshot()
	if snap2 == nil {
		t.Fatal("AcquireSnapshot after Checkpoint 2=nil")
	}
	if snap2.view != nil {
		_ = snap2.Close()
		t.Fatal("expected backend fast path after Checkpoint 2")
	}
	got2, err := snap2.GetAppend(key, nil)
	if err != nil {
		_ = snap2.Close()
		t.Fatalf("GetAppend after Checkpoint 2: %v", err)
	}
	if !bytes.Equal(got2, []byte("v2")) {
		_ = snap2.Close()
		t.Fatalf("got2=%q want v2", got2)
	}
	if err := snap2.Close(); err != nil {
		t.Fatalf("Close after Checkpoint 2: %v", err)
	}
}

func TestAcquireSnapshot_InlineBackendSingleAllocAndSafety(t *testing.T) {
	cached, backend := newCachedSnapshotTestDB(t)
	defer func() {
		_ = cached.Close()
		_ = backend.Close()
	}()

	key := []byte("inline-backend-snap-key")
	val := []byte("inline-backend-snap-val")
	if err := cached.Set(key, val); err != nil {
		t.Fatalf("Set: %v", err)
	}
	if err := cached.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	// Backend fast path inside caching.DB.AcquireSnapshot uses inline backenddb.Snapshot
	// inside the pooled body and allocates only the exported caching.Snapshot handle.
	warm := cached.AcquireSnapshot()
	if warm == nil {
		t.Fatal("warm AcquireSnapshot=nil")
	}
	if !warm.backendInline || warm.pooled == nil || warm.backend != &warm.pooled.inlineBackend {
		_ = warm.Close()
		t.Fatalf("expected inline backend snapshot: inline=%v pooled=%v", warm.backendInline, warm.pooled)
	}
	if err := warm.Close(); err != nil {
		t.Fatalf("warm Close: %v", err)
	}

	var buf [64]byte
	allocs := testing.AllocsPerRun(500, func() {
		snap := cached.AcquireSnapshot()
		if snap == nil {
			panic("AcquireSnapshot=nil")
		}
		if !snap.backendInline {
			panic("expected inline backend snapshot")
		}
		out, err := snap.GetAppend(key, buf[:0])
		if err != nil || len(out) != len(val) {
			panic("unexpected GetAppend result")
		}
		if err := snap.Close(); err != nil {
			panic(err)
		}
	})
	if allocs > 1.1 {
		t.Fatalf("fast-path AcquireSnapshot+GetAppend+Close allocs/run=%f want <= 1.1", allocs)
	}

	// AcquireBackendSnapshotFastPath exposes *backenddb.Snapshot directly, so
	// it must still allocate distinct unpooled handles across calls.
	raw1 := cached.AcquireBackendSnapshotFastPath()
	if raw1 == nil {
		t.Fatal("AcquireBackendSnapshotFastPath #1 = nil")
	}
	if err := raw1.Close(); err != nil {
		t.Fatalf("raw1.Close: %v", err)
	}
	raw2 := cached.AcquireBackendSnapshotFastPath()
	if raw2 == nil {
		t.Fatal("AcquireBackendSnapshotFastPath #2 = nil")
	}
	if raw1 == raw2 {
		_ = raw2.Close()
		t.Fatal("AcquireBackendSnapshotFastPath reused exported *backenddb.Snapshot address")
	}
	if err := raw2.Close(); err != nil {
		t.Fatalf("raw2.Close: %v", err)
	}
}
