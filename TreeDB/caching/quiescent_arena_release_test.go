package caching

import (
	"encoding/binary"
	"fmt"
	"math/rand"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
)

func TestHashSortedQuiescentArenaRelease_CheckpointTrimsHeap(t *testing.T) {
	runtime.GC()
	runtime.GC()
	var beforeMS runtime.MemStats
	runtime.ReadMemStats(&beforeMS)

	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	defer func() { _ = backend.Close() }()

	db, err := Open(dir, backend, Options{
		AllowUnsafe:    true,
		DisableWAL:     true,
		MemtableMode:   "hash_sorted",
		MemtableShards: 16,
		FlushThreshold: 32 << 20,
	})
	if err != nil {
		t.Fatalf("open caching db: %v", err)
	}
	defer func() { _ = db.Close() }()

	rng := rand.New(rand.NewSource(42))
	const totalKeys = 120000
	const batchSize = 1000
	val := make([]byte, 256)
	for i := range val {
		val[i] = byte('a' + (i % 26))
	}

	var sampleKeys [][16]byte
	for base := 0; base < totalKeys; base += batchSize {
		b := db.NewBatch()
		for j := 0; j < batchSize; j++ {
			var k [16]byte
			binary.BigEndian.PutUint64(k[0:8], rng.Uint64())
			binary.BigEndian.PutUint64(k[8:16], uint64(base+j))
			if (base+j)%20000 == 0 {
				sampleKeys = append(sampleKeys, k)
			}
			if err := b.Set(k[:], val); err != nil {
				_ = b.Close()
				t.Fatalf("batch set: %v", err)
			}
		}
		if err := b.Write(); err != nil {
			_ = b.Close()
			t.Fatalf("batch write: %v", err)
		}
		_ = b.Close()
	}

	if err := db.Checkpoint(); err != nil {
		t.Fatalf("checkpoint: %v", err)
	}
	db.ReleaseQuiescentArenas()
	runtime.GC()
	runtime.GC()

	// After Checkpoint + ReleaseQuiescentArenas, all mutable HashSorted shards
	// should be empty and trimmed with 0 retained arena bytes and 0 entry capacity,
	// and all idle HashSorted leases should be drained.
	var retainedShards int
	for i := range db.mutableShards {
		shard := &db.mutableShards[i]
		shard.mu.Lock()
		mt, ok := shard.mem.(*memtable.HashSorted)
		if ok && mt != nil && mt.Len() == 0 {
			retainedShards++
			if got := mt.ArenaRetainedBytes(); got != 0 {
				shard.mu.Unlock()
				t.Fatalf("shard %d retained arena bytes=%d after quiescent trim, want 0", i, got)
			}
			if got := mt.EntryCapacity(); got != 0 {
				shard.mu.Unlock()
				t.Fatalf("shard %d entry capacity=%d after quiescent trim, want 0", i, got)
			}
		}
		shard.mu.Unlock()
	}
	if retainedShards == 0 {
		t.Fatalf("expected empty HashSorted mutable shards after checkpoint")
	}
	db.hashSortedMemLeaseMu.Lock()
	idleLeases := len(db.hashSortedMemLeases)
	db.hashSortedMemLeaseMu.Unlock()
	if idleLeases != 0 {
		t.Fatalf("expected 0 idle hashSortedMemLeases after quiescent trim, got %d", idleLeases)
	}

	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	deltaBytes := int64(ms.HeapAlloc) - int64(beforeMS.HeapAlloc)
	t.Logf("post-checkpoint HeapAlloc=%.2fMiB (before=%.2fMiB delta=%.2fMiB) HeapInuse=%.2fMiB",
		float64(ms.HeapAlloc)/(1<<20), float64(beforeMS.HeapAlloc)/(1<<20), float64(deltaBytes)/(1<<20), float64(ms.HeapInuse)/(1<<20))

	// With 16 shards and 32MiB FlushThreshold, untrimmed HashSorted shards
	// retain tens of MiB even when empty. Assert tight bound on the heap delta
	// relative to pre-test baseline so prior tests in the same package binary
	// cannot cause false positives.
	const maxRetainedHeapDelta = 32 << 20 // 32 MiB generous upper bound for test DB delta
	if deltaBytes > maxRetainedHeapDelta {
		t.Fatalf("post-checkpoint HeapAlloc delta=%.2fMiB (after=%.2fMiB before=%.2fMiB) exceeds %dMiB; HashSorted mutable shards/pools were not trimmed",
			float64(deltaBytes)/(1<<20), float64(ms.HeapAlloc)/(1<<20), float64(beforeMS.HeapAlloc)/(1<<20), maxRetainedHeapDelta>>20)
	}

	// Verify previously written keys remain readable and post-trim writes succeed.
	for _, k := range sampleKeys {
		got, err := db.Get(k[:])
		if err != nil {
			t.Fatalf("get after checkpoint: %v", err)
		}
		if len(got) != len(val) {
			t.Fatalf("get len=%d want %d", len(got), len(val))
		}
	}
	if err := db.Set([]byte("post-trim-key"), []byte("post-trim-val")); err != nil {
		t.Fatalf("post-trim set: %v", err)
	}
	got, err := db.Get([]byte("post-trim-key"))
	if err != nil || string(got) != "post-trim-val" {
		t.Fatalf("post-trim get=%q err=%v", got, err)
	}
}

func TestHashSortedPool_ConcurrentRotationWithActiveSnapshotsAndIterators(t *testing.T) {
	db, err := Open(t.TempDir(), NewMockBackend(), Options{
		AllowUnsafe:    true,
		DisableWAL:     true,
		MemtableMode:   "hash_sorted",
		MemtableShards: 4,
		FlushThreshold: 256 << 10, // frequent rotations to stress pool recycling
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()

	var stop atomic.Bool
	var errMu sync.Mutex
	var firstErr error
	recordErr := func(err error) {
		if err == nil {
			return
		}
		errMu.Lock()
		if firstErr == nil {
			firstErr = err
		}
		errMu.Unlock()
	}

	var readerWG sync.WaitGroup
	for r := 0; r < 4; r++ {
		readerWG.Add(1)
		go func(id int) {
			defer readerWG.Done()
			for !stop.Load() {
				if id%2 == 0 {
					snap := db.AcquireSnapshot()
					if snap == nil {
						continue
					}
					it, err := snap.Iterator(nil, nil)
					if err != nil {
						_ = snap.Close()
						recordErr(fmt.Errorf("snap iterator: %w", err))
						return
					}
					count := 0
					for it.Valid() && count < 64 {
						k := it.Key()
						v := it.Value()
						if len(k) != 16 || len(v) < 16 {
							recordErr(fmt.Errorf("corrupt snap entry len(k)=%d len(v)=%d", len(k), len(v)))
							_ = it.Close()
							_ = snap.Close()
							return
						}
						if string(v[:16]) != string(k) {
							recordErr(fmt.Errorf("value corruption in snap: key=%x valPrefix=%x", k, v[:16]))
							_ = it.Close()
							_ = snap.Close()
							return
						}
						it.Next()
						count++
					}
					_ = it.Close()
					_ = snap.Close()
				} else {
					it, err := db.Iterator(nil, nil)
					if err != nil {
						recordErr(fmt.Errorf("db iterator: %w", err))
						return
					}
					count := 0
					for it.Valid() && count < 64 {
						k := it.Key()
						v := it.Value()
						if len(k) != 16 || len(v) < 16 || string(v[:16]) != string(k) {
							recordErr(fmt.Errorf("value corruption in db iterator: len(k)=%d len(v)=%d", len(k), len(v)))
							_ = it.Close()
							return
						}
						it.Next()
						count++
					}
					_ = it.Close()
				}
			}
		}(r)
	}

	rng := rand.New(rand.NewSource(99))
	const totalBatches = 80
	const batchSize = 250
	for bIdx := 0; bIdx < totalBatches; bIdx++ {
		b := db.NewBatch()
		for j := 0; j < batchSize; j++ {
			var k [16]byte
			binary.BigEndian.PutUint64(k[0:8], rng.Uint64())
			binary.BigEndian.PutUint64(k[8:16], uint64(bIdx*batchSize+j))
			v := make([]byte, 128)
			copy(v[:16], k[:])
			if err := b.Set(k[:], v); err != nil {
				_ = b.Close()
				stop.Store(true)
				readerWG.Wait()
				t.Fatalf("batch set: %v", err)
			}
		}
		if err := b.Write(); err != nil {
			_ = b.Close()
			stop.Store(true)
			readerWG.Wait()
			t.Fatalf("batch write: %v", err)
		}
		_ = b.Close()
	}

	stop.Store(true)
	readerWG.Wait()
	if firstErr != nil {
		t.Fatal(firstErr)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("checkpoint: %v", err)
	}
}

func TestAdaptiveMemtableMode_HashSortedReentersAppendOnlyOnSequentialWrites(t *testing.T) {
	db, err := Open(t.TempDir(), NewMockBackend(), Options{
		AllowUnsafe:              true,
		DisableWAL:               true,
		FlushThreshold:           512 << 10,
		MemtableMode:             "adaptive",
		MemtableShards:           4,
		ValueLogPointerThreshold: 1 << 20,
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()

	// Phase 1: Large random burst (30k keys) forces adaptive mode into hash_sorted.
	rng := rand.New(rand.NewSource(7))
	val := make([]byte, 128)
	for base := 0; base < 30000; base += 1000 {
		b := db.NewBatch()
		for j := 0; j < 1000; j++ {
			var k [16]byte
			binary.BigEndian.PutUint64(k[0:8], rng.Uint64())
			binary.BigEndian.PutUint64(k[8:16], uint64(base+j))
			if err := b.Set(k[:], val); err != nil {
				_ = b.Close()
				t.Fatalf("random set: %v", err)
			}
		}
		if err := b.Write(); err != nil {
			_ = b.Close()
			t.Fatalf("random write: %v", err)
		}
		_ = b.Close()
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("checkpoint after random: %v", err)
	}
	if got := db.Stats()["treedb.cache.memtable_mode"]; got != "hash_sorted" {
		t.Fatalf("after random burst mode=%q, want hash_sorted", got)
	}

	// Phase 2: Tiny sequential burst (256 keys) must NOT oscillate back to append_only.
	b := db.NewBatch()
	for i := 0; i < 256; i++ {
		var k [16]byte
		k[0] = 0xfe
		binary.BigEndian.PutUint64(k[8:16], uint64(i))
		if err := b.Set(k[:], val); err != nil {
			_ = b.Close()
			t.Fatalf("tiny seq set: %v", err)
		}
	}
	if err := b.Write(); err != nil {
		_ = b.Close()
		t.Fatalf("tiny seq write: %v", err)
	}
	_ = b.Close()
	db.mu.Lock()
	if err := db.rotateMemtableLocked(false); err != nil {
		db.mu.Unlock()
		t.Fatalf("rotate after tiny seq: %v", err)
	}
	db.mu.Unlock()
	if got := db.Stats()["treedb.cache.memtable_mode"]; got != "hash_sorted" {
		t.Fatalf("tiny sequential burst oscillated mode=%q, want hash_sorted", got)
	}

	// Phase 3: Sustained sequential burst (30k keys) must cleanly switch back to append_only.
	for base := 0; base < 30000; base += 1000 {
		b := db.NewBatch()
		for j := 0; j < 1000; j++ {
			var k [16]byte
			k[0] = 0xff
			binary.BigEndian.PutUint64(k[8:16], uint64(base+j))
			if err := b.Set(k[:], val); err != nil {
				_ = b.Close()
				t.Fatalf("seq set: %v", err)
			}
		}
		if err := b.Write(); err != nil {
			_ = b.Close()
			t.Fatalf("seq write: %v", err)
		}
		_ = b.Close()
	}
	if got := db.Stats()["treedb.cache.memtable_mode"]; got != "append_only" {
		t.Fatalf("after sustained sequential burst mode=%q (writes=%d seq=%d), want append_only",
			got, db.memtableStats.writes.Load(), db.memtableStats.seqWrites.Load())
	}
}

func BenchmarkHashSortedPool_RandomWriteRotate(b *testing.B) {
	db, err := Open(b.TempDir(), NewMockBackend(), Options{
		AllowUnsafe:    true,
		DisableWAL:     true,
		MemtableMode:   "hash_sorted",
		MemtableShards: 8,
		FlushThreshold: 2 << 20, // force frequent rotations & recycling
	})
	if err != nil {
		b.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()

	const batchSize = 500
	rng := rand.New(rand.NewSource(12345))
	val := make([]byte, 256)
	for i := range val {
		val[i] = byte('a' + (i % 26))
	}
	keys := make([][16]byte, batchSize*16)
	for i := range keys {
		binary.BigEndian.PutUint64(keys[i][0:8], rng.Uint64())
		binary.BigEndian.PutUint64(keys[i][8:16], uint64(i))
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		batch := db.NewBatch()
		base := (i % 16) * batchSize
		for j := 0; j < batchSize; j++ {
			if err := batch.Set(keys[base+j][:], val); err != nil {
				_ = batch.Close()
				b.Fatalf("set: %v", err)
			}
		}
		if err := batch.Write(); err != nil {
			_ = batch.Close()
			b.Fatalf("write: %v", err)
		}
		_ = batch.Close()
	}
}
