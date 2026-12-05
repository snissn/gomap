package caching

import (
	"slices"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
)

func TestSkiplistDeleteRange_EmptyShardRotationPreservesQueueRangeSpans(t *testing.T) {
	backendDir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: backendDir})
	if err != nil {
		t.Fatalf("backend Open: %v", err)
	}
	defer func() { _ = backend.Close() }()

	if err := backend.SetSync([]byte("z/015"), []byte("v1")); err != nil {
		t.Fatalf("backend SetSync: %v", err)
	}

	db, err := Open(t.TempDir(), backend, Options{
		ExternalCommandWAL: true,
		MemtableMode:       "skiplist",
		MemtableShards:     4,
		FlushThreshold:     1 << 20,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	if err := db.Set([]byte("k/01/006"), []byte("v2")); err != nil {
		t.Fatalf("Set(k/01/006): %v", err)
	}
	if err := db.DeleteRangeAfterCommandWALAppend(nil, nil, func() error { return nil }); err != nil {
		t.Fatalf("DeleteRangeAfterCommandWALAppend: %v", err)
	}
	if err := db.Set([]byte("z/023"), []byte("v3")); err != nil {
		t.Fatalf("Set(z/023): %v", err)
	}

	assertQueueAligned := func(step string) {
		t.Helper()
		db.mu.RLock()
		qLen := len(db.queue)
		spanLen := len(db.queueRangeSpans)
		iterLen := len(db.rootIteratorState.immutables)
		db.mu.RUnlock()
		if qLen != spanLen || qLen != iterLen {
			t.Fatalf("%s: queue/rangeSpans/rootIterator desync: len(queue)=%d len(queueRangeSpans)=%d len(rootIterator.immutables)=%d",
				step, qLen, spanLen, iterLen)
		}
		view := db.memtables.Load()
		if view != nil && len(view.queueRangeSpans) != len(view.rootIterator.immutables) {
			t.Fatalf("%s: published view desync: len(view.queueRangeSpans)=%d len(view.rootIterator.immutables)=%d",
				step, len(view.queueRangeSpans), len(view.rootIterator.immutables))
		}
	}

	want := []string{"z/023"}

	snap := db.AcquireSnapshot()
	defer func() { _ = snap.Close() }()
	assertQueueAligned("after AcquireSnapshot")

	it, err := snap.Iterator([]byte("z/015"), nil)
	if err != nil {
		t.Fatalf("snap.Iterator: %v", err)
	}
	if got := collectIteratorKeysForDeleteRangeTest(t, it); !slices.Equal(got, want) {
		t.Fatalf("snap.Iterator(z/015, nil) = %v, want %v", got, want)
	}

	rit, err := snap.ReverseIterator([]byte("z/015"), nil)
	if err != nil {
		t.Fatalf("snap.ReverseIterator: %v", err)
	}
	if got := collectIteratorKeysForDeleteRangeTest(t, rit); !slices.Equal(got, want) {
		t.Fatalf("snap.ReverseIterator(z/015, nil) = %v, want %v", got, want)
	}

	dbIt, err := db.Iterator([]byte("z/015"), nil)
	if err != nil {
		t.Fatalf("db.Iterator: %v", err)
	}
	if got := collectIteratorKeysForDeleteRangeTest(t, dbIt); !slices.Equal(got, want) {
		t.Fatalf("db.Iterator(z/015, nil) = %v, want %v", got, want)
	}

	dbRit, err := db.ReverseIterator([]byte("z/015"), nil)
	if err != nil {
		t.Fatalf("db.ReverseIterator: %v", err)
	}
	if got := collectIteratorKeysForDeleteRangeTest(t, dbRit); !slices.Equal(got, want) {
		t.Fatalf("db.ReverseIterator(z/015, nil) = %v, want %v", got, want)
	}

	// Also exercise rotateMemtableLockedWithCapacity directly when empty
	// skiplist shards exist alongside a queued DeleteRange span.
	if err := db.Set([]byte("z/024"), []byte("v4")); err != nil {
		t.Fatalf("Set(z/024): %v", err)
	}
	db.mu.Lock()
	err = db.rotateMemtableLockedWithCapacity(false, -1)
	db.mu.Unlock()
	if err != nil {
		t.Fatalf("rotateMemtableLockedWithCapacity: %v", err)
	}
	assertQueueAligned("after rotateMemtableLockedWithCapacity")

	wantAfterRotate := []string{"z/023", "z/024"}
	dbIt2, err := db.Iterator([]byte("z/015"), nil)
	if err != nil {
		t.Fatalf("db.Iterator after rotateMemtableLockedWithCapacity: %v", err)
	}
	if got := collectIteratorKeysForDeleteRangeTest(t, dbIt2); !slices.Equal(got, wantAfterRotate) {
		t.Fatalf("db.Iterator after rotateMemtableLockedWithCapacity = %v, want %v", got, wantAfterRotate)
	}

	// Drain all queued units (including the empty-table range-span layer) via
	// Checkpoint and verify deleted keys remain deleted afterward.
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	assertQueueAligned("after Checkpoint")

	dbIt3, err := db.Iterator(nil, nil)
	if err != nil {
		t.Fatalf("db.Iterator after Checkpoint: %v", err)
	}
	if got := collectIteratorKeysForDeleteRangeTest(t, dbIt3); !slices.Equal(got, wantAfterRotate) {
		t.Fatalf("db.Iterator(nil, nil) after Checkpoint = %v, want %v", got, wantAfterRotate)
	}
}
