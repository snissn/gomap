package caching

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/mvccadmission"
)

func TestBatchParallelApply_SortedRandomSetViewAndDelete(t *testing.T) {
	modes := []string{"append_only", "btree", "adaptive"}
	for _, mode := range modes {
		t.Run(mode, func(t *testing.T) {
			db, err := Open(t.TempDir(), NewMockBackend(), Options{
				DisableWAL:     true,
				AllowUnsafe:    true,
				FlushThreshold: 256 << 20,
				MemtableMode:   mode,
				MemtableShards: 16,
			})
			if err != nil {
				t.Fatalf("Open(%s): %v", mode, err)
			}
			defer func() { _ = db.Close() }()

			const count = 4096
			// 1. Sorted Put batch (triggers parallel hash + parallel sorted shard apply).
			b := db.NewBatchWithSize(count)
			for i := 0; i < count; i++ {
				key := []byte(fmt.Sprintf("varlen-prefix-%03d/item-%06d", i%17, i))
				val := []byte(fmt.Sprintf("val-sorted-%06d-%s", i, bytes.Repeat([]byte("x"), i%37)))
				if err := b.Set(key, val); err != nil {
					t.Fatalf("sorted Set(%d): %v", i, err)
				}
			}
			if err := b.Write(); err != nil {
				t.Fatalf("sorted Write: %v", err)
			}
			if err := b.Close(); err != nil {
				t.Fatalf("sorted Close: %v", err)
			}
			for i := 0; i < count; i += 13 {
				key := []byte(fmt.Sprintf("varlen-prefix-%03d/item-%06d", i%17, i))
				want := []byte(fmt.Sprintf("val-sorted-%06d-%s", i, bytes.Repeat([]byte("x"), i%37)))
				got, err := db.Get(key)
				if err != nil {
					t.Fatalf("Get sorted %d: %v", i, err)
				}
				if !bytes.Equal(got, want) {
					t.Fatalf("Get sorted %d = %q, want %q", i, got, want)
				}
			}

			// 2. Sorted SetView batch (forces !allowBatchArenaBorrow so parallel workers
			// exercise shard.appendOnlyDirectValueCopierFn concurrently).
			viewKeys := make([][]byte, count)
			viewVals := make([][]byte, count)
			bView := db.NewBatchWithSize(count)
			for i := 0; i < count; i++ {
				viewKeys[i] = []byte(fmt.Sprintf("view-sorted-%06d-len-%d", i, i%19))
				viewVals[i] = []byte(fmt.Sprintf("view-val-%06d-%s", i, bytes.Repeat([]byte("y"), (i%29)+1)))
				if err := bView.SetView(viewKeys[i], viewVals[i]); err != nil {
					t.Fatalf("SetView(%d): %v", i, err)
				}
			}
			if err := bView.Write(); err != nil {
				t.Fatalf("SetView Write: %v", err)
			}
			if err := bView.Close(); err != nil {
				t.Fatalf("SetView Close: %v", err)
			}
			// Mutate caller buffers after Write to prove parallel direct arena copy owns bytes.
			for i := range viewVals {
				viewVals[i][0] = 'Z'
			}
			for i := 0; i < count; i += 17 {
				want := []byte(fmt.Sprintf("view-val-%06d-%s", i, bytes.Repeat([]byte("y"), (i%29)+1)))
				got, err := db.Get(viewKeys[i])
				if err != nil {
					t.Fatalf("Get SetView %d: %v", i, err)
				}
				if !bytes.Equal(got, want) {
					t.Fatalf("Get SetView %d = %q, want %q", i, got, want)
				}
			}

			// 3. Random-order batch with overwrites + mixed deletes.
			rng := rand.New(rand.NewSource(42))
			perm := rng.Perm(count)
			bRand := db.NewBatchWithSize(count)
			for _, idx := range perm {
				key := []byte(fmt.Sprintf("varlen-prefix-%03d/item-%06d", idx%17, idx))
				if idx%5 == 0 {
					if err := bRand.Delete(key); err != nil {
						t.Fatalf("random Delete(%d): %v", idx, err)
					}
				} else {
					val := []byte(fmt.Sprintf("val-rand-%06d", idx))
					if err := bRand.Set(key, val); err != nil {
						t.Fatalf("random Set(%d): %v", idx, err)
					}
				}
			}
			if err := bRand.Write(); err != nil {
				t.Fatalf("random Write: %v", err)
			}
			if err := bRand.Close(); err != nil {
				t.Fatalf("random Close: %v", err)
			}
			for i := 0; i < count; i += 7 {
				key := []byte(fmt.Sprintf("varlen-prefix-%03d/item-%06d", i%17, i))
				got, err := db.Get(key)
				if err != nil {
					t.Fatalf("Get random %d: %v", i, err)
				}
				if i%5 == 0 {
					if got != nil {
						t.Fatalf("expected key %d deleted, got %q", i, got)
					}
				} else {
					want := []byte(fmt.Sprintf("val-rand-%06d", i))
					if !bytes.Equal(got, want) {
						t.Fatalf("Get random %d = %q, want %q", i, got, want)
					}
				}
			}

			// 4. Delete-only batch across all 16 shards (parallel delete apply).
			bDel := db.NewBatchWithSize(count)
			for _, idx := range perm {
				if err := bDel.Delete(viewKeys[idx]); err != nil {
					t.Fatalf("del-only Delete(%d): %v", idx, err)
				}
			}
			if err := bDel.Write(); err != nil {
				t.Fatalf("del-only Write: %v", err)
			}
			if err := bDel.Close(); err != nil {
				t.Fatalf("del-only Close: %v", err)
			}
			for i := 0; i < count; i += 19 {
				got, err := db.Get(viewKeys[i])
				if err != nil {
					t.Fatalf("Get deleted %d: %v", i, err)
				}
				if got != nil {
					t.Fatalf("expected view key %d deleted, got %q", i, got)
				}
			}
		})
	}
}

func TestBatchParallelApply_ConcurrentBatchesPointWritesAndUpdatesRace(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir, ChunkSize: 64 * 1024})
	if err != nil {
		t.Fatalf("backend open: %v", err)
	}
	db, err := Open(dir, backend, Options{
		DisableWAL:     true,
		AllowUnsafe:    true,
		FlushThreshold: 256 << 20,
		MemtableMode:   "adaptive",
		MemtableShards: 16,
	})
	if err != nil {
		_ = backend.Close()
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	var wg sync.WaitGroup
	errCh := make(chan error, 16)

	// Two parallel large-batch writers (sorted + random + SetView + delete-only).
	for w := 0; w < 2; w++ {
		workerID := w
		wg.Add(1)
		go func() {
			defer wg.Done()
			const batchN = 2048
			for round := 0; round < 3; round++ {
				b := db.NewBatchWithSize(batchN)
				for i := 0; i < batchN; i++ {
					k := []byte(fmt.Sprintf("w%d/r%d/k%05d", workerID, round, i))
					v := []byte(fmt.Sprintf("v-%d-%d-%d", workerID, round, i))
					var err error
					if round == 1 {
						err = b.SetView(k, v)
					} else {
						err = b.Set(k, v)
					}
					if err != nil {
						_ = b.Close()
						errCh <- err
						return
					}
				}
				if err := b.Write(); err != nil {
					_ = b.Close()
					errCh <- err
					return
				}
				_ = b.Close()

				// Delete-only batch of the keys just written in round 2.
				if round == 2 {
					bd := db.NewBatchWithSize(batchN)
					for i := batchN - 1; i >= 0; i-- {
						k := []byte(fmt.Sprintf("w%d/r%d/k%05d", workerID, round, i))
						if err := bd.Delete(k); err != nil {
							_ = bd.Close()
							errCh <- err
							return
						}
					}
					if err := bd.Write(); err != nil {
						_ = bd.Close()
						errCh <- err
						return
					}
					_ = bd.Close()
				}
			}
		}()
	}

	// Concurrent point Set / SetPointWithMVCCInput / Delete writers.
	for w := 0; w < 2; w++ {
		workerID := w
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 400; i++ {
				k := []byte(fmt.Sprintf("point-%d-%04d", workerID, i%64))
				v := []byte(fmt.Sprintf("pv-%d-%d", workerID, i))
				if err := db.Set(k, v); err != nil {
					errCh <- err
					return
				}
				if err := db.SetPointWithMVCCInput(k, v, false, mvccadmission.Input{}); err != nil {
					errCh <- err
					return
				}
				if i%7 == 0 {
					if err := db.Delete(k); err != nil {
						errCh <- err
						return
					}
				}
			}
		}()
	}

	// Concurrent Update workers verifying enterUpdateMode/leaveUpdateMode fencing.
	const updateKey = "shared-counter"
	const updateWorkers = 2
	const updatesPerWorker = 100
	for w := 0; w < updateWorkers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < updatesPerWorker; i++ {
				err := db.Update([]byte(updateKey), func(old []byte) (backenddb.UpdateResult, error) {
					var cur uint64
					if len(old) == 8 {
						cur = binary.BigEndian.Uint64(old)
					}
					var next [8]byte
					binary.BigEndian.PutUint64(next[:], cur+1)
					return backenddb.UpdateResult{Op: backenddb.UpdateSet, Value: next[:]}, nil
				})
				if err != nil {
					errCh <- err
					return
				}
			}
		}()
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatal(err)
		}
	}

	got, err := db.Get([]byte(updateKey))
	if err != nil {
		t.Fatalf("Get(%s): %v", updateKey, err)
	}
	if len(got) != 8 {
		t.Fatalf("counter len=%d want 8", len(got))
	}
	if n := binary.BigEndian.Uint64(got); n != updateWorkers*updatesPerWorker {
		t.Fatalf("counter=%d want %d", n, updateWorkers*updatesPerWorker)
	}
}

func TestPointWriteFastPath_UpdateVsConcurrentSetNoLostFence(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir, ChunkSize: 64 * 1024})
	if err != nil {
		t.Fatalf("backend open: %v", err)
	}
	db, err := Open(dir, backend, Options{
		DisableWAL:     true,
		AllowUnsafe:    true,
		FlushThreshold: 256 << 20,
		MemtableMode:   "append_only",
		MemtableShards: 8,
	})
	if err != nil {
		_ = backend.Close()
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	key := []byte("contended-key")
	var stop atomic.Bool
	var wg sync.WaitGroup
	errCh := make(chan error, 4)

	wg.Add(1)
	go func() {
		defer wg.Done()
		for !stop.Load() {
			if err := db.Set(key, []byte("from-set")); err != nil {
				errCh <- err
				return
			}
			if err := db.Delete(key); err != nil {
				errCh <- err
				return
			}
		}
	}()

	for i := 0; i < 100; i++ {
		wantVal := []byte(fmt.Sprintf("upd-%d", i))
		if err := db.Update(key, func(old []byte) (backenddb.UpdateResult, error) {
			return backenddb.UpdateResult{Op: backenddb.UpdateSet, Value: wantVal}, nil
		}); err != nil {
			stop.Store(true)
			wg.Wait()
			t.Fatalf("Update(%d): %v", i, err)
		}
	}
	stop.Store(true)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatal(err)
		}
	}
	if active := db.activeUpdateCount.Load(); active != 0 {
		t.Fatalf("activeUpdateCount=%d want 0", active)
	}
}

func TestPointWriteFastPath_ShardLimitEnforced(t *testing.T) {
	db, err := Open(t.TempDir(), NewMockBackend(), Options{
		DisableWAL:     true,
		AllowUnsafe:    true,
		FlushThreshold: 1 << 30,
		MemtableShards: 1,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	shard := &db.mutableShards[0]
	shard.mu.Lock()
	shard.bytes = maxMemtableBytesPerShard - 8
	shard.mu.Unlock()

	if err := db.Set([]byte("k1"), bytes.Repeat([]byte("a"), 16)); !errors.Is(err, ErrMemtableFull) {
		t.Fatalf("Set: expected ErrMemtableFull, got %v", err)
	}
	if err := db.SetPointWithMVCCInput([]byte("k1"), bytes.Repeat([]byte("a"), 16), false, mvccadmission.Input{}); !errors.Is(err, ErrMemtableFull) {
		t.Fatalf("SetPointWithMVCCInput: expected ErrMemtableFull, got %v", err)
	}
	if err := db.Delete(bytes.Repeat([]byte("d"), 16)); !errors.Is(err, ErrMemtableFull) {
		t.Fatalf("Delete: expected ErrMemtableFull, got %v", err)
	}
}

func TestBatchParallelApply_ConcurrentOverlappingBatchesAtomic(t *testing.T) {
	db, err := Open(t.TempDir(), NewMockBackend(), Options{
		DisableWAL:     true,
		AllowUnsafe:    true,
		FlushThreshold: 256 << 20,
		MemtableMode:   "append_only",
		MemtableShards: 16,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	const keyCount = 4096
	keys := make([][]byte, keyCount)
	for i := 0; i < keyCount; i++ {
		keys[i] = []byte(fmt.Sprintf("overlap-key-%05d", i))
	}

	for round := 0; round < 6; round++ {
		ba := db.NewBatchWithSize(keyCount)
		bb := db.NewBatchWithSize(keyCount)
		for i := 0; i < keyCount; i++ {
			if err := ba.Set(keys[i], []byte("a")); err != nil {
				t.Fatalf("round %d ba.Set: %v", round, err)
			}
			if err := bb.Set(keys[i], []byte("b")); err != nil {
				t.Fatalf("round %d bb.Set: %v", round, err)
			}
		}

		start := make(chan struct{})
		errCh := make(chan error, 2)
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			errCh <- ba.Write()
		}()
		go func() {
			defer wg.Done()
			<-start
			errCh <- bb.Write()
		}()
		close(start)
		wg.Wait()
		close(errCh)
		_ = ba.Close()
		_ = bb.Close()
		for err := range errCh {
			if err != nil {
				t.Fatalf("round %d Write: %v", round, err)
			}
		}

		var countA, countB int
		for i := 0; i < keyCount; i++ {
			got, err := db.Get(keys[i])
			if err != nil {
				t.Fatalf("round %d Get(%d): %v", round, i, err)
			}
			switch string(got) {
			case "a":
				countA++
			case "b":
				countB++
			default:
				t.Fatalf("round %d key %d unexpected value %q", round, i, got)
			}
		}
		if countA != keyCount && countB != keyCount {
			t.Fatalf("round %d torn state: a=%d b=%d", round, countA, countB)
		}
	}
}

func TestSmallFlatIndexedBatch_ShardCountsModesSortedAndUnsorted(t *testing.T) {
	shardCounts := []int{1, 2, 16, 32}
	modes := []string{"append_only", "hash_sorted", "btree", "skiplist", "adaptive"}
	for _, shards := range shardCounts {
		for _, mode := range modes {
			t.Run(fmt.Sprintf("shards=%d/mode=%s", shards, mode), func(t *testing.T) {
				db, err := Open(t.TempDir(), NewMockBackend(), Options{
					DisableWAL:     true,
					AllowUnsafe:    true,
					FlushThreshold: 256 << 20,
					MemtableMode:   mode,
					MemtableShards: shards,
				})
				if err != nil {
					t.Fatalf("Open(shards=%d, mode=%s): %v", shards, mode, err)
				}
				defer func() { _ = db.Close() }()

				const count = 100
				expected := make(map[string]string, count*2)

				// 1. Sorted small batch (streamEligible == true, variable-length keys).
				bSeq := db.NewBatchWithSize(count)
				for i := 0; i < count; i++ {
					k := fmt.Sprintf("seq/prefix-%02d/key-%05d-%s", i%11, i, string(bytes.Repeat([]byte("k"), i%9)))
					v := fmt.Sprintf("seq-val-%05d-%s", i, string(bytes.Repeat([]byte("v"), (i%17)+1)))
					if err := bSeq.Set([]byte(k), []byte(v)); err != nil {
						t.Fatalf("seq Set(%d): %v", i, err)
					}
					expected[k] = v
				}
				if err := bSeq.Write(); err != nil {
					t.Fatalf("seq Write: %v", err)
				}
				_ = bSeq.Close()

				// 2. Sorted SetView small batch (forces value copier path when !allowBatchArenaBorrow).
				viewKeys := make([][]byte, 64)
				viewVals := make([][]byte, 64)
				bView := db.NewBatchWithSize(len(viewKeys))
				for i := range viewKeys {
					viewKeys[i] = []byte(fmt.Sprintf("view/k-%04d-%d", i, i%7))
					viewVals[i] = []byte(fmt.Sprintf("view-val-%04d", i))
					if err := bView.SetView(viewKeys[i], viewVals[i]); err != nil {
						t.Fatalf("SetView(%d): %v", i, err)
					}
					expected[string(viewKeys[i])] = string(viewVals[i])
				}
				if err := bView.Write(); err != nil {
					t.Fatalf("SetView Write: %v", err)
				}
				_ = bView.Close()
				for i := range viewVals {
					viewVals[i][0] = 'Z'
				}

				// 3. Unsorted small batch (streamEligible == false) with overwrites and deletes.
				rng := rand.New(rand.NewSource(99))
				perm := rng.Perm(count)
				bRand := db.NewBatchWithSize(count)
				for _, idx := range perm {
					k := fmt.Sprintf("seq/prefix-%02d/key-%05d-%s", idx%11, idx, string(bytes.Repeat([]byte("k"), idx%9)))
					if idx%4 == 0 {
						if err := bRand.Delete([]byte(k)); err != nil {
							t.Fatalf("rand Delete(%d): %v", idx, err)
						}
						delete(expected, k)
					} else {
						v := fmt.Sprintf("rand-val-%05d", idx)
						if err := bRand.Set([]byte(k), []byte(v)); err != nil {
							t.Fatalf("rand Set(%d): %v", idx, err)
						}
						expected[k] = v
					}
				}
				if err := bRand.Write(); err != nil {
					t.Fatalf("rand Write: %v", err)
				}
				_ = bRand.Close()

				// Verify point reads for all expected and deleted keys.
				for i := 0; i < count; i++ {
					k := fmt.Sprintf("seq/prefix-%02d/key-%05d-%s", i%11, i, string(bytes.Repeat([]byte("k"), i%9)))
					got, err := db.Get([]byte(k))
					if err != nil {
						t.Fatalf("Get(%q): %v", k, err)
					}
					want, ok := expected[k]
					if !ok {
						if got != nil {
							t.Fatalf("Get(%q)=%q want deleted", k, got)
						}
					} else if string(got) != want {
						t.Fatalf("Get(%q)=%q want %q", k, got, want)
					}
				}
				for i := range viewKeys {
					k := string(viewKeys[i])
					got, err := db.Get(viewKeys[i])
					if err != nil {
						t.Fatalf("Get view(%q): %v", k, err)
					}
					if string(got) != expected[k] {
						t.Fatalf("Get view(%q)=%q want %q", k, got, expected[k])
					}
				}

				// Verify full range scan (exercises shard.rng min/max bounds).
				it, err := db.Iterator(nil, nil)
				if err != nil {
					t.Fatalf("Iterator: %v", err)
				}
				seen := 0
				for ; it.Valid(); it.Next() {
					k := string(it.Key())
					v := string(it.Value())
					want, ok := expected[k]
					if !ok {
						t.Fatalf("Iterator saw unexpected key %q=%q", k, v)
					}
					if v != want {
						t.Fatalf("Iterator key %q=%q want %q", k, v, want)
					}
					seen++
				}
				if err := it.Error(); err != nil {
					t.Fatalf("Iterator error: %v", err)
				}
				_ = it.Close()
				if seen != len(expected) {
					t.Fatalf("Iterator saw %d keys, want %d", seen, len(expected))
				}
			})
		}
	}
}

func TestSmallFlatIndexedBatch_ConcurrentOverlappingBatchesAtomic(t *testing.T) {
	db, err := Open(t.TempDir(), NewMockBackend(), Options{
		DisableWAL:     true,
		AllowUnsafe:    true,
		FlushThreshold: 256 << 20,
		MemtableMode:   "append_only",
		MemtableShards: 16,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	const keyCount = 100
	keys := make([][]byte, keyCount)
	for i := 0; i < keyCount; i++ {
		keys[i] = []byte(fmt.Sprintf("small-overlap-%03d-%s", i, string(bytes.Repeat([]byte("x"), i%7))))
	}

	for round := 0; round < 20; round++ {
		ba := db.NewBatchWithSize(keyCount)
		bb := db.NewBatchWithSize(keyCount)
		if round%2 == 0 {
			// Sorted overlapping small batches.
			for i := 0; i < keyCount; i++ {
				if err := ba.Set(keys[i], []byte("a")); err != nil {
					t.Fatalf("round %d ba.Set: %v", round, err)
				}
				if err := bb.Set(keys[i], []byte("b")); err != nil {
					t.Fatalf("round %d bb.Set: %v", round, err)
				}
			}
		} else {
			// Unsorted overlapping small batches (reverse order vs forward order).
			for i := keyCount - 1; i >= 0; i-- {
				if err := ba.Set(keys[i], []byte("a")); err != nil {
					t.Fatalf("round %d ba.Set: %v", round, err)
				}
			}
			for i := 0; i < keyCount; i++ {
				if err := bb.Set(keys[i], []byte("b")); err != nil {
					t.Fatalf("round %d bb.Set: %v", round, err)
				}
			}
		}

		start := make(chan struct{})
		errCh := make(chan error, 2)
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			errCh <- ba.Write()
		}()
		go func() {
			defer wg.Done()
			<-start
			errCh <- bb.Write()
		}()
		close(start)
		wg.Wait()
		close(errCh)
		_ = ba.Close()
		_ = bb.Close()
		for err := range errCh {
			if err != nil {
				t.Fatalf("round %d Write: %v", round, err)
			}
		}

		var countA, countB int
		for i := 0; i < keyCount; i++ {
			got, err := db.Get(keys[i])
			if err != nil {
				t.Fatalf("round %d Get(%d): %v", round, i, err)
			}
			switch string(got) {
			case "a":
				countA++
			case "b":
				countB++
			default:
				t.Fatalf("round %d key %d unexpected value %q", round, i, got)
			}
		}
		if countA != keyCount && countB != keyCount {
			t.Fatalf("round %d torn state: a=%d b=%d", round, countA, countB)
		}
	}
}

func BenchmarkSmallBatchWrite_100Entries_16Shards(b *testing.B) {
	const batchSize = 100
	seqKeys := make([][]byte, batchSize)
	vals := make([][]byte, batchSize)
	for i := 0; i < batchSize; i++ {
		seqKeys[i] = []byte(fmt.Sprintf("bench/small/varlen-%04d-%s", i, string(bytes.Repeat([]byte("k"), i%9))))
		vals[i] = bytes.Repeat([]byte{byte('a' + i%26)}, 64)
	}
	rng := rand.New(rand.NewSource(7))
	perm := rng.Perm(batchSize)
	randKeys := make([][]byte, batchSize)
	for i, idx := range perm {
		randKeys[i] = seqKeys[idx]
	}

	cases := []struct {
		name  string
		keys  [][]byte
		reuse bool
	}{
		{name: "Seq_FreshBatch", keys: seqKeys, reuse: false},
		{name: "Seq_ResetBatch", keys: seqKeys, reuse: true},
		{name: "Rand_FreshBatch", keys: randKeys, reuse: false},
		{name: "Rand_ResetBatch", keys: randKeys, reuse: true},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			db, err := Open(b.TempDir(), NewMockBackend(), Options{
				DisableWAL:     true,
				AllowUnsafe:    true,
				FlushThreshold: 1 << 30,
				MemtableMode:   "append_only",
				MemtableShards: 16,
			})
			if err != nil {
				b.Fatalf("Open: %v", err)
			}
			defer func() { _ = db.Close() }()

			var reused *Batch
			if tc.reuse {
				reused = db.NewBatchWithSize(batchSize)
				defer func() { _ = reused.Close() }()
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				var wb *Batch
				if tc.reuse {
					wb = reused
					wb.Reset()
				} else {
					wb = db.NewBatchWithSize(batchSize)
				}
				for j := 0; j < batchSize; j++ {
					if err := wb.Set(tc.keys[j], vals[j]); err != nil {
						b.Fatalf("Set: %v", err)
					}
				}
				if err := wb.Write(); err != nil {
					b.Fatalf("Write: %v", err)
				}
				if !tc.reuse {
					_ = wb.Close()
				}
			}
		})
	}
}
