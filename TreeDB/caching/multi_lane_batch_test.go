package caching

import (
	"bytes"
	"fmt"
	"sync"
	"testing"

	"github.com/snissn/gomap/TreeDB/batch"
	backenddb "github.com/snissn/gomap/TreeDB/db"
)

func TestFlushAllCoalescesAcrossLanes(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("backend Open: %v", err)
	}
	defer backend.Close()

	opts := Options{
		JournalLanes:             6,
		MemtableShards:           16,
		FlushBuildConcurrency:    2,
		ValueLogPointerThreshold: 1,
		ValueLogGenerationPolicy: uint8(backenddb.ValueLogGenerationHotWarmCold),
		AllowUnsafe:              true,
	}

	db, err := Open(dir, backend, opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer db.Close()

	if len(db.valueLogHotLanes) != 4 {
		t.Fatalf("hot lanes=%d want 4", len(db.valueLogHotLanes))
	}

	var mu sync.Mutex
	flushedLanes := make(map[int]int)
	syncedLanes := make(map[int]int)
	db.testOnVlogFlush = func(laneID int) {
		mu.Lock()
		flushedLanes[laneID]++
		mu.Unlock()
	}
	db.testOnVlogSync = func(laneID int) {
		mu.Lock()
		syncedLanes[laneID]++
		mu.Unlock()
	}

	// Write enough keys to populate all 16 shards across all 4 hot lanes.
	const numKeys = 256
	for i := 0; i < numKeys; i++ {
		k := []byte(fmt.Sprintf("coalesce-key-%04d", i))
		v := []byte(fmt.Sprintf("coalesce-val-%04d", i))
		if err := db.Set(k, v); err != nil {
			t.Fatalf("Set(%d): %v", i, err)
		}
	}

	db.mu.Lock()
	if err := db.rotateMemtableLocked(false); err != nil {
		db.mu.Unlock()
		t.Fatalf("rotateMemtableLocked: %v", err)
	}
	queued := len(db.queue)
	db.mu.Unlock()
	if queued < 8 {
		t.Fatalf("expected multi-shard queue depth >= 8, got %d", queued)
	}

	batchesBefore := db.backendWriteBatchesTotal.Load()
	db.flushAll(true)
	batchesDelta := db.backendWriteBatchesTotal.Load() - batchesBefore

	if batchesDelta != 1 {
		t.Fatalf("backend write batches=%d want 1 (cross-lane coalescing across %d queued shards)", batchesDelta, queued)
	}

	mu.Lock()
	hotSet := make(map[int]struct{}, len(db.valueLogHotLanes))
	for _, id := range db.valueLogHotLanes {
		hotSet[id] = struct{}{}
		if flushedLanes[id] != 1 {
			t.Errorf("hot lane %d flushed %d times, want 1", id, flushedLanes[id])
		}
		if syncedLanes[id] != 1 {
			t.Errorf("hot lane %d synced %d times, want 1", id, syncedLanes[id])
		}
	}
	for id, count := range flushedLanes {
		if _, ok := hotSet[id]; !ok && count > 0 {
			t.Errorf("non-hot lane %d flushed %d times, want 0", id, count)
		}
	}
	mu.Unlock()

	for i := 0; i < numKeys; i++ {
		k := []byte(fmt.Sprintf("coalesce-key-%04d", i))
		want := []byte(fmt.Sprintf("coalesce-val-%04d", i))
		got, err := db.Get(k)
		if err != nil {
			t.Fatalf("Get(%d): %v", i, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("Get(%d)=%q want %q", i, got, want)
		}
	}
}

func TestFlushAllCrossLaneRespectsRangeDeleteBarrier(t *testing.T) {
	dir := t.TempDir()
	backend := NewMockBackend()

	db, err := Open(dir, backend, Options{
		ExternalCommandWAL:       true,
		JournalLanes:             6,
		MemtableShards:           8,
		FlushBuildConcurrency:    2,
		FlushThreshold:           1 << 20,
		ValueLogGenerationPolicy: uint8(backenddb.ValueLogGenerationHotWarmCold),
		AllowUnsafe:              true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer db.Close()

	// Pre-barrier writes across multiple shards/lanes.
	for i := 0; i < 64; i++ {
		k := []byte(fmt.Sprintf("k-%04d", i))
		if err := db.Set(k, []byte("old")); err != nil {
			t.Fatalf("Set old %d: %v", i, err)
		}
	}
	// Global range-delete barrier deleting [k-0010, k-0040).
	if err := db.DeleteRangeAfterCommandWALAppend([]byte("k-0010"), []byte("k-0040"), func() error { return nil }); err != nil {
		t.Fatalf("DeleteRangeAfterCommandWALAppend: %v", err)
	}
	// Post-barrier writes re-inserting [k-0020, k-0030) across multiple lanes.
	for i := 20; i < 30; i++ {
		k := []byte(fmt.Sprintf("k-%04d", i))
		if err := db.Set(k, []byte("new")); err != nil {
			t.Fatalf("Set new %d: %v", i, err)
		}
	}

	db.mu.Lock()
	if err := db.rotateMutableShardsLocked(minMemtablePrealloc, false); err != nil {
		db.mu.Unlock()
		t.Fatalf("rotateMutableShardsLocked: %v", err)
	}
	db.mu.Unlock()

	db.flushAll(true)

	for i := 0; i < 64; i++ {
		k := []byte(fmt.Sprintf("k-%04d", i))
		got, err := db.Get(k)
		if err != nil {
			t.Fatalf("Get(%d): %v", i, err)
		}
		switch {
		case i >= 20 && i < 30:
			if string(got) != "new" {
				t.Fatalf("Get(%s)=%q want %q", k, got, "new")
			}
		case i >= 10 && i < 40:
			if got != nil {
				t.Fatalf("Get(%s)=%q want nil (deleted by range barrier)", k, got)
			}
		default:
			if string(got) != "old" {
				t.Fatalf("Get(%s)=%q want %q", k, got, "old")
			}
		}
	}
}

func TestMultiLanePointerBatchAndConcurrentFlushRace(t *testing.T) {
	for _, lanes := range []int{0, 6, 10} {
		t.Run(fmt.Sprintf("lanes=%d", lanes), func(t *testing.T) {
			dir := t.TempDir()
			backend, err := backenddb.Open(backenddb.Options{Dir: dir})
			if err != nil {
				t.Fatalf("backend Open: %v", err)
			}
			defer backend.Close()
			db, err := Open(dir, backend, Options{
				JournalLanes:             lanes,
				MemtableShards:           16,
				FlushThreshold:           32 << 10,
				FlushBuildConcurrency:    2,
				DisableWAL:               true,
				RelaxedSync:              true,
				ValueLogPointerThreshold: 16,
				ValueLogGenerationPolicy: uint8(backenddb.ValueLogGenerationHotWarmCold),
				AllowUnsafe:              true,
			})
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			defer db.Close()

			const (
				workers    = 4
				batches    = 8
				batchItems = 64 // >= multiLaneValueLogMinRecords
			)
			val := bytes.Repeat([]byte("v"), 128)
			var wg sync.WaitGroup
			errCh := make(chan error, workers)
			for w := 0; w < workers; w++ {
				wg.Add(1)
				go func(workerID int) {
					defer wg.Done()
					for bIdx := 0; bIdx < batches; bIdx++ {
						b := db.NewBatchWithSize(batchItems)
						for i := 0; i < batchItems; i++ {
							k := []byte(fmt.Sprintf("w%02d-b%02d-k%04d", workerID, bIdx, i))
							if err := b.Set(k, val); err != nil {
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
					}
				}(w)
			}
			wg.Wait()
			close(errCh)
			for err := range errCh {
				t.Fatalf("worker write error: %v", err)
			}

			if err := db.Checkpoint(); err != nil {
				t.Fatalf("Checkpoint: %v", err)
			}
			for w := 0; w < workers; w++ {
				for bIdx := 0; bIdx < batches; bIdx++ {
					for i := 0; i < batchItems; i += 17 {
						k := []byte(fmt.Sprintf("w%02d-b%02d-k%04d", w, bIdx, i))
						got, err := db.Get(k)
						if err != nil {
							t.Fatalf("Get(%s): %v", k, err)
						}
						if !bytes.Equal(got, val) {
							t.Fatalf("Get(%s) len=%d want %d", k, len(got), len(val))
						}
					}
				}
			}
		})
	}
}

func TestCollectFlushUnitLaneIDs(t *testing.T) {
	units := []flushUnit{
		{laneID: 0},
		{laneID: 3},
		{laneID: 4},
		{laneID: 3},
		{laneID: 5},
		{laneID: 0},
	}
	var scratch [8]int
	got := collectFlushUnitLaneIDs(-1, units, scratch[:0])
	want := []int{0, 3, 4, 5}
	if len(got) != len(want) {
		t.Fatalf("collectFlushUnitLaneIDs(-1)=%v want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("collectFlushUnitLaneIDs(-1)[%d]=%d want %d", i, got[i], want[i])
		}
	}

	gotSingle := collectFlushUnitLaneIDs(3, units, scratch[:0])
	if len(gotSingle) != 1 || gotSingle[0] != 3 {
		t.Fatalf("collectFlushUnitLaneIDs(3)=%v want [3]", gotSingle)
	}
}

func BenchmarkMultiLaneBatchWrite(b *testing.B) {
	for _, lanes := range []int{0, 6, 10} {
		b.Run(fmt.Sprintf("lanes=%d", lanes), func(b *testing.B) {
			dir := b.TempDir()
			backend := NewMockBackend()
			db, err := Open(dir, backend, Options{
				JournalLanes:             lanes,
				MemtableShards:           16,
				FlushThreshold:           64 << 20,
				DisableWAL:               true,
				RelaxedSync:              true,
				ValueLogPointerThreshold: 32,
				ValueLogGenerationPolicy: uint8(backenddb.ValueLogGenerationHotWarmCold),
				AllowUnsafe:              true,
			})
			if err != nil {
				b.Fatalf("Open: %v", err)
			}
			defer db.Close()

			const batchSize = 128
			keys := make([][]byte, batchSize)
			for i := range keys {
				keys[i] = []byte(fmt.Sprintf("bench-key-%06d", i))
			}
			val := bytes.Repeat([]byte("x"), 256)

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				bt := db.NewBatchWithSize(batchSize)
				for j := 0; j < batchSize; j++ {
					if err := bt.Set(keys[j], val); err != nil {
						b.Fatalf("Set: %v", err)
					}
				}
				if err := bt.Write(); err != nil {
					b.Fatalf("Write: %v", err)
				}
				_ = bt.Close()
			}
		})
	}
}

var _ = batch.OpPut
