package caching

import (
	"fmt"
	"os"
	"runtime"
	"strconv"
	"testing"

	"github.com/snissn/gomap/TreeDB/internal/memtable"
)

func quiescentArena7154MakeJSONValue(i int, size int) []byte {
	prefix := fmt.Sprintf(`{"id":%d,"kind":"doc","payload":"`, i)
	if size <= len(prefix)+2 {
		return []byte(prefix + `"}`)
	}
	buf := make([]byte, size)
	copy(buf, prefix)
	for j := len(prefix); j < size-2; j++ {
		buf[j] = byte('a' + (j+i)%26)
	}
	buf[size-2] = '"'
	buf[size-1] = '}'
	return buf
}

func TestQuiescentArena7154_CheckpointReleasesArenasAndPreservesReuse(t *testing.T) {
	lockEntrySlicePoolStateForTest(t)
	resetEntrySlicePoolStateForTest(t)
	batchArenaPoolTestMu.Lock()
	t.Cleanup(batchArenaPoolTestMu.Unlock)
	resetBatchArenaPoolsForTest()
	memtable.DropAppendOnlyEntryPools()
	t.Cleanup(memtable.DropAppendOnlyEntryPools)

	db, err := Open(t.TempDir(), NewMockBackend(), Options{
		AllowUnsafe:    true,
		DisableWAL:     true,
		MemtableMode:   "append_only",
		MemtableShards: 8,
		FlushThreshold: 4 << 20,
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()

	// Burst write enough batches to grow per-shard memtables, direct arenas,
	// batch arenas, entry slices, and append-only entry pools.
	const totalKeys = 24000
	const batchSize = 500
	for base := 0; base < totalKeys; base += batchSize {
		b := db.NewBatch()
		for j := 0; j < batchSize; j++ {
			idx := base + j
			k := fmt.Sprintf("key-%08d", idx)
			v := quiescentArena7154MakeJSONValue(idx, 256)
			if err := b.Set([]byte(k), v); err != nil {
				_ = b.Close()
				t.Fatalf("batch set %d: %v", idx, err)
			}
		}
		if err := b.Write(); err != nil {
			_ = b.Close()
			t.Fatalf("batch write at %d: %v", base, err)
		}
		_ = b.Close()
	}

	if err := db.Checkpoint(); err != nil {
		t.Fatalf("checkpoint: %v", err)
	}
	runtime.GC()
	runtime.GC()

	if got := memtable.AppendOnlyEntryPoolStatsSnapshot().RetainedBytesEstimate; got > quiescentCheckpointAppendOnlyEntryPoolTargetBytes {
		t.Fatalf("appendOnlyEntryPool retained=%d want <= %d", got, quiescentCheckpointAppendOnlyEntryPoolTargetBytes)
	}
	if got := batchArenaPoolBytes.Load(); got > quiescentCheckpointBatchArenaTargetBytes {
		t.Fatalf("batchArenaPoolBytes=%d want <= %d", got, quiescentCheckpointBatchArenaTargetBytes)
	}
	if got := entrySlicePoolBytes.Load(); got > quiescentCheckpointEntrySliceTargetBytes {
		t.Fatalf("entrySlicePoolBytes=%d want <= %d", got, quiescentCheckpointEntrySliceTargetBytes)
	}
	for i := range db.mutableShards {
		shard := &db.mutableShards[i]
		shard.mu.Lock()
		directRetained := shard.appendOnlyDirectValueArena.retainedBytes
		shard.mu.Unlock()
		if directRetained > quiescentCheckpointDirectArenaShardTargetBytes {
			t.Fatalf("shard %d direct arena retained=%d want <= %d", i, directRetained, quiescentCheckpointDirectArenaShardTargetBytes)
		}
	}
	_, _, leaseBackingBytes, leaseValueArena := db.appendOnlyMemLeaseStats()
	if leaseBackingBytes != 0 || leaseValueArena.ActiveBytes != 0 || leaseValueArena.RetainedBytes != 0 {
		t.Fatalf("idle append-only mem leases retained backing=%d valueArena=%+v want 0", leaseBackingBytes, leaseValueArena)
	}

	// Verify existing data is readable and post-trim writes + second checkpoint work cleanly.
	for _, probe := range []int{0, 1234, totalKeys - 1} {
		k := fmt.Sprintf("key-%08d", probe)
		want := quiescentArena7154MakeJSONValue(probe, 256)
		got, err := db.Get([]byte(k))
		if err != nil {
			t.Fatalf("get %s after checkpoint: %v", k, err)
		}
		if string(got) != string(want) {
			t.Fatalf("get %s mismatch", k)
		}
	}

	b := db.NewBatch()
	for i := 0; i < 200; i++ {
		k := fmt.Sprintf("post-%06d", i)
		if err := b.Set([]byte(k), quiescentArena7154MakeJSONValue(i, 256)); err != nil {
			_ = b.Close()
			t.Fatalf("post-trim set %d: %v", i, err)
		}
	}
	if err := b.Write(); err != nil {
		_ = b.Close()
		t.Fatalf("post-trim batch write: %v", err)
	}
	_ = b.Close()
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("second checkpoint: %v", err)
	}
	gotPost, err := db.Get([]byte("post-000042"))
	if err != nil || string(gotPost) != string(quiescentArena7154MakeJSONValue(42, 256)) {
		t.Fatalf("post-trim get mismatch: err=%v len=%d", err, len(gotPost))
	}
}

func TestQuiescentArena7154_HeapMeasure(t *testing.T) {
	if os.Getenv("TREEDB_7154_HEAP_MEASURE") == "" {
		t.Skip("set TREEDB_7154_HEAP_MEASURE=1 to run heap measurement")
	}
	keys := 100000
	if raw := os.Getenv("TREEDB_7154_HEAP_KEYS"); raw != "" {
		if parsed, err := strconv.Atoi(raw); err == nil && parsed > 0 {
			keys = parsed
		}
	}

	memtable.DropAppendOnlyEntryPools()
	db, err := Open(t.TempDir(), NewMockBackend(), Options{
		AllowUnsafe:    true,
		DisableWAL:     true,
		MemtableMode:   "append_only",
		MemtableShards: 16,
		FlushThreshold: 64 << 20,
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()

	const batchSize = 1000
	for base := 0; base < keys; base += batchSize {
		n := batchSize
		if base+n > keys {
			n = keys - base
		}
		b := db.NewBatch()
		for j := 0; j < n; j++ {
			idx := base + j
			k := fmt.Sprintf("k-%010d", idx)
			v := quiescentArena7154MakeJSONValue(idx, 256)
			if err := b.Set([]byte(k), v); err != nil {
				_ = b.Close()
				t.Fatalf("set %d: %v", idx, err)
			}
		}
		if err := b.Write(); err != nil {
			_ = b.Close()
			t.Fatalf("write %d: %v", base, err)
		}
		_ = b.Close()
	}

	if err := db.Checkpoint(); err != nil {
		t.Fatalf("checkpoint: %v", err)
	}
	runtime.GC()
	runtime.GC()

	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	aoPool := memtable.AppendOnlyEntryPoolStatsSnapshot().RetainedBytesEstimate
	directStats := db.appendOnlyDirectArenaBackingStats()
	_, _, leaseBacking, _ := db.appendOnlyMemLeaseStats()
	t.Logf("HEAP_MEASURE keys=%d HeapAlloc=%.2fMiB HeapInuse=%.2fMiB aoEntryPool=%.2fMiB batchArena=%.2fMiB entrySlice=%.2fMiB directArena=%.2fMiB idleLease=%.2fMiB",
		keys,
		float64(ms.HeapAlloc)/(1<<20),
		float64(ms.HeapInuse)/(1<<20),
		float64(aoPool)/(1<<20),
		float64(batchArenaPoolBytes.Load())/(1<<20),
		float64(entrySlicePoolBytes.Load())/(1<<20),
		float64(directStats.retainedBytes)/(1<<20),
		float64(leaseBacking)/(1<<20),
	)
}

func BenchmarkQuiescentArena7154_PostTrimWriteBurst(b *testing.B) {
	db, err := Open(b.TempDir(), NewMockBackend(), Options{
		AllowUnsafe:    true,
		DisableWAL:     true,
		MemtableMode:   "append_only",
		MemtableShards: 8,
		FlushThreshold: 16 << 20,
	})
	if err != nil {
		b.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()

	const burstSize = 512
	keys := make([][]byte, burstSize)
	vals := make([][]byte, burstSize)
	for i := 0; i < burstSize; i++ {
		keys[i] = []byte(fmt.Sprintf("bench-k-%08d", i))
		vals[i] = quiescentArena7154MakeJSONValue(i, 256)
	}

	// Warm then checkpoint to trigger quiescent trim before measuring post-trim burst.
	wb := db.NewBatch()
	for i := 0; i < burstSize; i++ {
		if err := wb.Set(keys[i], vals[i]); err != nil {
			b.Fatalf("warmup set: %v", err)
		}
	}
	if err := wb.Write(); err != nil {
		b.Fatalf("warmup write: %v", err)
	}
	_ = wb.Close()
	if err := db.Checkpoint(); err != nil {
		b.Fatalf("warmup checkpoint: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		batch := db.NewBatch()
		for j := 0; j < burstSize; j++ {
			if err := batch.Set(keys[j], vals[j]); err != nil {
				b.Fatalf("set: %v", err)
			}
		}
		if err := batch.Write(); err != nil {
			b.Fatalf("write: %v", err)
		}
		_ = batch.Close()
	}
}
