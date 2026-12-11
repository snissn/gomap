package caching

import (
	"bytes"
	"container/heap"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/snissn/gomap/TreeDB/batch"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
)

type refStableOpMergeHeap []stableOpMergeItem

func (h refStableOpMergeHeap) Len() int { return len(h) }
func (h refStableOpMergeHeap) Less(i, j int) bool {
	if cmp := bytes.Compare(h[i].key, h[j].key); cmp != 0 {
		return cmp < 0
	}
	return h[i].priority < h[j].priority
}
func (h refStableOpMergeHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *refStableOpMergeHeap) Push(x any)   { *h = append(*h, x.(stableOpMergeItem)) }
func (h *refStableOpMergeHeap) Pop() any {
	old := *h
	n := len(old)
	x := old[n-1]
	*h = old[:n-1]
	return x
}

func TestStableOpMergeHeapExactOrderingEquivalence(t *testing.T) {
	rng := rand.New(rand.NewSource(7136))
	// Arbitrary variable-length byte keys (0 to 48 bytes, including shared prefixes).
	keyPool := [][]byte{
		{},
		{0x00},
		{0x00, 0x00},
		[]byte("a"),
		[]byte("aa"),
		[]byte("ab"),
		[]byte("prefix/000001"),
		[]byte("prefix/000001/extra"),
		[]byte("prefix/000002"),
		bytes.Repeat([]byte("z"), 33),
		bytes.Repeat([]byte("z"), 34),
	}
	for i := 0; i < 40; i++ {
		n := rng.Intn(48)
		k := make([]byte, n)
		for j := range k {
			k[j] = byte('a' + rng.Intn(6))
		}
		keyPool = append(keyPool, k)
	}

	var direct stableOpMergeHeap
	var ref refStableOpMergeHeap
	for i := 0; i < 200; i++ {
		item := stableOpMergeItem{
			key:      keyPool[rng.Intn(len(keyPool))],
			priority: rng.Intn(16),
		}
		direct = append(direct, item)
		ref = append(ref, item)
	}
	(&direct).init()
	heap.Init(&ref)

	// Interleave push, fix, peek, and pop operations and assert exact parity.
	for step := 0; step < 300; step++ {
		switch step % 4 {
		case 0:
			item := stableOpMergeItem{
				key:      keyPool[rng.Intn(len(keyPool))],
				priority: rng.Intn(16),
			}
			(&direct).push(item)
			heap.Push(&ref, item)
		case 1:
			if len(direct) > 0 {
				idx := rng.Intn(len(direct))
				newItem := stableOpMergeItem{
					key:      keyPool[rng.Intn(len(keyPool))],
					priority: rng.Intn(16),
				}
				// Find matching element in ref by rebuilding from identical state after fix
				// when testing fix independently:
				var directCopy stableOpMergeHeap
				directCopy = append(directCopy, direct...)
				var refCopy refStableOpMergeHeap
				refCopy = append(refCopy, direct...)
				directCopy[idx] = newItem
				refCopy[idx] = newItem
				(&directCopy).fix(idx)
				heap.Fix(&refCopy, idx)
				for len(directCopy) > 0 {
					got := (&directCopy).pop()
					want := heap.Pop(&refCopy).(stableOpMergeItem)
					if !bytes.Equal(got.key, want.key) || got.priority != want.priority {
						t.Fatalf("fix mismatch: got=(%x,%d) want=(%x,%d)", got.key, got.priority, want.key, want.priority)
					}
				}
			}
		default:
			if len(direct) == 0 {
				continue
			}
			peek := direct.peek()
			if peek == nil || !bytes.Equal(peek.key, ref[0].key) || peek.priority != ref[0].priority {
				t.Fatalf("peek mismatch: got=%+v want=%+v", peek, ref[0])
			}
			got := (&direct).pop()
			want := heap.Pop(&ref).(stableOpMergeItem)
			if !bytes.Equal(got.key, want.key) || got.priority != want.priority {
				t.Fatalf("pop mismatch: got=(%x,%d) want=(%x,%d)", got.key, got.priority, want.key, want.priority)
			}
		}
	}
	for len(direct) > 0 {
		got := (&direct).pop()
		want := heap.Pop(&ref).(stableOpMergeItem)
		if !bytes.Equal(got.key, want.key) || got.priority != want.priority {
			t.Fatalf("drain mismatch: got=(%x,%d) want=(%x,%d)", got.key, got.priority, want.key, want.priority)
		}
	}
	if len(ref) != 0 {
		t.Fatalf("ref heap not empty: %d", len(ref))
	}
}

func TestMergeCanonicalStableIteratorHeapMultiSourceShadowing(t *testing.T) {
	// Create 5 append-only memtables (oldest to newest) with overlapping
	// variable-length keys, tombstones, and disjoint keys.
	units := make([]flushUnit, 5)
	expected := make(map[string]batch.Entry)
	rng := rand.New(rand.NewSource(713601))

	keys := make([][]byte, 120)
	for i := range keys {
		switch i % 4 {
		case 0:
			keys[i] = []byte(fmt.Sprintf("k/%03d", i))
		case 1:
			keys[i] = []byte(fmt.Sprintf("long-variable-key-prefix/%06d/suffix-%d", i, i%7))
		case 2:
			keys[i] = []byte{byte(i), byte(i >> 1)}
		default:
			keys[i] = []byte(fmt.Sprintf("shared/%02d/%04d", i%11, i))
		}
	}

	totalSourceOps := 0
	for u := range units {
		mt := memtable.NewAppendOnlyWithCapacity(64)
		for _, k := range keys {
			if rng.Intn(3) == 0 {
				continue
			}
			totalSourceOps++
			if rng.Intn(5) == 0 {
				mt.Delete(k)
				expected[string(k)] = batch.Entry{Type: batch.OpDelete, Key: append([]byte(nil), k...)}
			} else {
				val := []byte(fmt.Sprintf("u%d-v-%x", u, k))
				mt.Set(k, val)
				expected[string(k)] = batch.Entry{Type: batch.OpPut, Key: append([]byte(nil), k...), Value: val}
			}
		}
		mt.Freeze()
		units[u] = flushUnit{mem: mt}
	}

	var out canonicalFlushRun
	var emitted []batch.Entry
	if err := mergeCanonicalStableIteratorUnits(units, &out, func(e batch.Entry) error {
		cp := e
		cp.Key = append([]byte(nil), e.Key...)
		cp.Value = append([]byte(nil), e.Value...)
		emitted = append(emitted, cp)
		return nil
	}); err != nil {
		t.Fatalf("mergeCanonicalStableIteratorUnits: %v", err)
	}

	if out.plannedPointOps != len(expected) {
		t.Fatalf("plannedPointOps=%d want=%d", out.plannedPointOps, len(expected))
	}
	if out.plannedPointOps+out.shadowedPointOps != totalSourceOps {
		t.Fatalf("planned(%d)+shadowed(%d)=%d want=%d", out.plannedPointOps, out.shadowedPointOps, out.plannedPointOps+out.shadowedPointOps, totalSourceOps)
	}
	for i, e := range emitted {
		if i > 0 && bytes.Compare(emitted[i-1].Key, e.Key) >= 0 {
			t.Fatalf("emitted keys out of strict order at %d: %q >= %q", i, emitted[i-1].Key, e.Key)
		}
		want, ok := expected[string(e.Key)]
		if !ok {
			t.Fatalf("unexpected key %q", e.Key)
		}
		if e.Type != want.Type || !bytes.Equal(e.Value, want.Value) {
			t.Fatalf("key %q mismatch: got=(type=%v,val=%q) want=(type=%v,val=%q)", e.Key, e.Type, e.Value, want.Type, want.Value)
		}
	}
}

func openTestCachingDBWithBackend(t *testing.T, opts Options) *DB {
	t.Helper()
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("backenddb.Open: %v", err)
	}
	db, err := Open(dir, backend, opts)
	if err != nil {
		_ = backend.Close()
		t.Fatalf("caching.Open: %v", err)
	}
	t.Cleanup(func() {
		_ = db.Close()
		_ = backend.Close()
	})
	return db
}

func TestSnapshotAcquireCloseConcurrentWithWritesFlushAndRotation(t *testing.T) {
	db := openTestCachingDBWithBackend(t, Options{
		AllowUnsafe:    true,
		DisableWAL:     true,
		FlushThreshold: 4096,
		MemtableShards: 8,
		MemtableMode:   "append_only",
	})

	// Seed initial keys of varying lengths.
	for i := 0; i < 200; i++ {
		k := []byte(fmt.Sprintf("varlen-seed-key-%04d-%s", i, bytes.Repeat([]byte("x"), i%13)))
		v := []byte(fmt.Sprintf("seed-val-%04d", i))
		if err := db.Set(k, v); err != nil {
			t.Fatalf("seed Set: %v", err)
		}
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("seed Checkpoint: %v", err)
	}

	var stop atomic.Bool
	var wg sync.WaitGroup

	// 8 concurrent snapshot-per-key readers.
	for r := 0; r < 8; r++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; !stop.Load() && i < 400; i++ {
				snap := db.AcquireSnapshot()
				if snap == nil {
					t.Errorf("reader %d: AcquireSnapshot returned nil", id)
					return
				}
				idx := (id*31 + i) % 200
				k := []byte(fmt.Sprintf("varlen-seed-key-%04d-%s", idx, bytes.Repeat([]byte("x"), idx%13)))
				val, err := snap.Get(k)
				if err != nil {
					t.Errorf("reader %d: snap.Get(%q): %v", id, k, err)
					_ = snap.Close()
					return
				}
				if len(val) == 0 {
					t.Errorf("reader %d: empty value for %q", id, k)
				}
				if err := snap.Close(); err != nil {
					t.Errorf("reader %d: snap.Close(): %v", id, err)
					return
				}
				// Second Close must be a safe no-op.
				if err := snap.Close(); err != nil {
					t.Errorf("reader %d: second snap.Close(): %v", id, err)
					return
				}
			}
		}(r)
	}

	// 2 concurrent writers + 1 checkpoint/flush driver.
	for w := 0; w < 2; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 150; i++ {
				idx := (id*97 + i) % 200
				k := []byte(fmt.Sprintf("varlen-seed-key-%04d-%s", idx, bytes.Repeat([]byte("x"), idx%13)))
				v := []byte(fmt.Sprintf("updated-w%d-i%04d", id, i))
				if err := db.Set(k, v); err != nil {
					t.Errorf("writer %d: Set: %v", id, err)
					return
				}
				if i%30 == 0 {
					b := db.NewBatch()
					_ = b.Set(k, v)
					if err := b.Write(); err != nil {
						t.Errorf("writer %d: Batch.Write: %v", id, err)
					}
					_ = b.Close()
				}
			}
		}(w)
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 6; i++ {
			if err := db.Checkpoint(); err != nil {
				t.Errorf("Checkpoint: %v", err)
				return
			}
		}
		stop.Store(true)
	}()

	wg.Wait()

	if err := db.Checkpoint(); err != nil {
		t.Fatalf("final Checkpoint: %v", err)
	}
	if got := db.memtableViewReaders.Load(); got != 0 {
		t.Fatalf("memtableViewReaders=%d want=0 after all snapshots closed", got)
	}
}

func TestMemtableViewReaderRegisterUnregisterConcurrentNoLeak(t *testing.T) {
	db := openTestCachingDBWithBackend(t, Options{
		AllowUnsafe:    true,
		DisableWAL:     true,
		FlushThreshold: 1 << 20,
		MemtableShards: 4,
		MemtableMode:   "append_only",
	})
	view := db.memtables.Load()
	if view == nil {
		t.Fatal("initial memtable view is nil")
	}

	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 2000; i++ {
				db.registerMemtableViewReader(view)
				db.unregisterMemtableViewReader(view)
			}
		}()
	}
	wg.Wait()

	if got := db.memtableViewReaders.Load(); got != 0 {
		t.Fatalf("memtableViewReaders=%d want=0 after concurrent register/unregister", got)
	}
	if got := view.readerRefs.Load(); got != 0 {
		t.Fatalf("view.readerRefs=%d want=0 after concurrent register/unregister", got)
	}
}

func TestSnapshotMutableDirtySeqTracksEmptyAndNonEmptyShards(t *testing.T) {
	db := openTestCachingDBWithBackend(t, Options{
		AllowUnsafe:    true,
		DisableWAL:     true,
		FlushThreshold: 1 << 20,
		MemtableShards: 4,
		MemtableMode:   "append_only",
	})

	// Initially all mutable shards are empty.
	view := db.memtables.Load()
	if view == nil || !view.mutablesInitiallyEmpty {
		t.Fatalf("expected initial view to have mutablesInitiallyEmpty=true")
	}
	seqBefore := db.mutableDirtySeq.Load()
	if seqBefore != view.mutablesEmptyAtSeq {
		t.Fatalf("initial mutableDirtySeq=%d != mutablesEmptyAtSeq=%d", seqBefore, view.mutablesEmptyAtSeq)
	}

	// Write a key with an empty value; mutableDirtySeq must advance so
	// AcquireSnapshot rotates and makes the key visible.
	if err := db.Set([]byte("empty-val-key"), []byte{}); err != nil {
		t.Fatalf("Set: %v", err)
	}
	if db.mutableDirtySeq.Load() == seqBefore {
		t.Fatalf("expected mutableDirtySeq to advance after Set")
	}

	snap := db.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	got, err := snap.Get([]byte("empty-val-key"))
	if err != nil {
		t.Fatalf("snap.Get: %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("got=%q want empty", got)
	}
	if err := snap.Close(); err != nil {
		t.Fatalf("snap.Close: %v", err)
	}

	// After rotation in AcquireSnapshot, the newly published view has empty mutables again.
	viewAfter := db.memtables.Load()
	if viewAfter == nil || !viewAfter.mutablesInitiallyEmpty {
		t.Fatalf("expected post-rotation view to have mutablesInitiallyEmpty=true")
	}
	if db.mutableDirtySeq.Load() != viewAfter.mutablesEmptyAtSeq {
		t.Fatalf("post-rotation mutableDirtySeq=%d != mutablesEmptyAtSeq=%d", db.mutableDirtySeq.Load(), viewAfter.mutablesEmptyAtSeq)
	}
}

func TestSnapshotMutableDirtySeqResetsOnDeleteRangeClear(t *testing.T) {
	db := openTestCachingDBWithBackend(t, Options{
		AllowUnsafe:    true,
		DisableWAL:     true,
		FlushThreshold: 1 << 20,
		MemtableShards: 1,
		MemtableMode:   "append_only",
	})

	if err := db.Set([]byte("k"), []byte("v")); err != nil {
		t.Fatalf("Set(k, v): %v", err)
	}
	if err := db.DeleteRange(nil, nil); err != nil {
		t.Fatalf("DeleteRange(nil, nil): %v", err)
	}
	// After DeleteRange(nil, nil) clears the mutable shards via resetMutableShardsLocked,
	// writing a zero-byte key/value pair must advance mutableDirtySeq so AcquireSnapshot
	// rotates and observes it.
	if err := db.Set(nil, nil); err != nil {
		t.Fatalf("Set(nil, nil): %v", err)
	}
	hasDB, err := db.Has(nil)
	if err != nil {
		t.Fatalf("db.Has(nil): %v", err)
	}
	if !hasDB {
		t.Fatalf("db.Has(nil)=false want=true")
	}

	snap := db.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	defer func() { _ = snap.Close() }()
	hasSnap, err := snap.Has(nil)
	if err != nil {
		t.Fatalf("snap.Has(nil): %v", err)
	}
	if !hasSnap {
		t.Fatalf("snap.Has(nil)=false want=true after DeleteRange(nil, nil) + Set(nil, nil)")
	}
}
