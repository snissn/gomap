package memtable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math/rand"
	"reflect"
	"testing"
)

func TestHashSorted_ResetWithCapacityLimitAndArenaReuse(t *testing.T) {
	indexer := NewHashSortedIndexer()
	defer indexer.Close()

	const capLimit = 512 << 10
	m := NewHashSortedWithCapacityAndIndexer(capLimit, indexer)

	val := make([]byte, 256)
	for i := range val {
		val[i] = byte('a' + (i % 26))
	}

	// Populate ~256 KiB of data so multiple arena chunks are allocated.
	for i := 0; i < 1000; i++ {
		var k [8]byte
		binary.BigEndian.PutUint64(k[:], uint64(i))
		m.Set(k[:], val)
	}
	m.Freeze()
	beforeArena := m.ArenaRetainedBytes()
	if beforeArena == 0 {
		t.Fatalf("expected non-zero arena bytes before reset")
	}

	// Reset with capacity limit >= arena bytes: should retain chunks and reuse them.
	m.ResetWithCapacityLimit(capLimit)
	if m.Len() != 0 || m.Size() != 0 {
		t.Fatalf("expected empty table after reset, len=%d size=%d", m.Len(), m.Size())
	}
	retainedAfterReset := m.ArenaRetainedBytes()
	if retainedAfterReset == 0 || retainedAfterReset > capLimit {
		t.Fatalf("retainedAfterReset=%d want in (0, %d]", retainedAfterReset, capLimit)
	}

	// Refill with same amount of data; arena chunks should be reused without growing.
	for i := 0; i < 1000; i++ {
		var k [8]byte
		binary.BigEndian.PutUint64(k[:], uint64(10000+i))
		m.Set(k[:], val)
	}
	if got := m.ArenaRetainedBytes(); got != retainedAfterReset {
		t.Fatalf("arena grew on steady reuse: before=%d after=%d", retainedAfterReset, got)
	}

	// Verify data integrity after reuse.
	var probe [8]byte
	binary.BigEndian.PutUint64(probe[:], 10500)
	gotVal, del, ok := m.Get(probe[:])
	if !ok || del || len(gotVal) != len(val) {
		t.Fatalf("probe after reuse failed: ok=%v del=%v len=%d", ok, del, len(gotVal))
	}
	binary.BigEndian.PutUint64(probe[:], 500)
	if _, _, ok := m.Get(probe[:]); ok {
		t.Fatalf("stale key from before reset still present")
	}

	// Reset with capacity <= 0 releases all arena chunks and entry capacity.
	m.ResetWithCapacityLimit(0)
	if got := m.ArenaRetainedBytes(); got != 0 {
		t.Fatalf("expected 0 retained arena bytes after ResetWithCapacityLimit(0), got %d", got)
	}
	if got := m.EntryCapacity(); got != 0 {
		t.Fatalf("expected 0 entry capacity after ResetWithCapacityLimit(0), got %d", got)
	}
}

func TestHashSorted_TrimQuiescent(t *testing.T) {
	indexer := NewHashSortedIndexer()
	defer indexer.Close()

	m := NewHashSortedWithCapacityAndIndexer(1<<20, indexer)
	if m.EntryCapacity() == 0 {
		t.Fatalf("expected preallocated entry capacity")
	}

	// Non-empty table must NOT be trimmed.
	m.Set([]byte("k1"), make([]byte, 1024))
	if m.TrimQuiescent() {
		t.Fatalf("TrimQuiescent returned true on non-empty table")
	}
	if m.Len() != 1 {
		t.Fatalf("non-empty table modified by TrimQuiescent: len=%d", m.Len())
	}

	// Empty table (after Reset) must be trimmed down to zero arena & entry capacity.
	m.Reset()
	if !m.TrimQuiescent() {
		t.Fatalf("TrimQuiescent returned false on empty table")
	}
	if got := m.ArenaRetainedBytes(); got != 0 {
		t.Fatalf("expected 0 retained arena bytes after TrimQuiescent, got %d", got)
	}
	if got := m.EntryCapacity(); got != 0 {
		t.Fatalf("expected 0 entry capacity after TrimQuiescent, got %d", got)
	}

	// Table must remain fully usable after TrimQuiescent.
	m.Set([]byte("after-trim"), []byte("ok"))
	v, del, ok := m.Get([]byte("after-trim"))
	if !ok || del || string(v) != "ok" {
		t.Fatalf("Get after TrimQuiescent failed: v=%q del=%v ok=%v", v, del, ok)
	}
}

func TestHashSorted_ResetWithConcurrentIndexerRace(t *testing.T) {
	indexer := NewHashSortedIndexer()
	defer indexer.Close()

	m := NewHashSortedWithCapacityAndIndexer(4<<20, indexer)
	rng := rand.New(rand.NewSource(7))
	val := make([]byte, 64)

	for round := 0; round < 4; round++ {
		// Exceed hashSortedSealKeysThreshold (32768) so async indexer chunks are enqueued.
		for i := 0; i < 36000; i++ {
			var k [16]byte
			binary.BigEndian.PutUint64(k[0:8], rng.Uint64())
			binary.BigEndian.PutUint64(k[8:16], uint64(i))
			m.Set(k[:], val)
		}
		m.Freeze()
		it := m.NewIterator(nil, nil)
		count := 0
		for it.Valid() && count < 32 {
			it.Next()
			count++
		}
		_ = it.Close()
		m.ResetWithCapacityLimit(2 << 20)
		if m.Len() != 0 {
			t.Fatalf("round %d: expected empty after reset, got len=%d", round, m.Len())
		}
	}
}

func BenchmarkHashSortedRandomPut16Shards(b *testing.B) {
	indexer := NewHashSortedIndexer()
	defer indexer.Close()

	const (
		numShards    = 16
		shardCap     = 4 << 20 // 4 MiB per shard (64 MiB total)
		keysPerRound = 8192    // 512 keys/shard per round
	)

	val := make([]byte, 256)
	for i := range val {
		val[i] = byte('a' + (i % 26))
	}
	keys := make([][16]byte, keysPerRound)
	rng := rand.New(rand.NewSource(42))
	for i := range keys {
		binary.BigEndian.PutUint64(keys[i][0:8], rng.Uint64())
		binary.BigEndian.PutUint64(keys[i][8:16], uint64(i))
	}

	b.Run("fresh_rotate_16_shards", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for iter := 0; iter < b.N; iter++ {
			var shards [numShards]*HashSorted
			for s := 0; s < numShards; s++ {
				shards[s] = NewHashSortedWithCapacityAndIndexer(shardCap, indexer)
			}
			for i := 0; i < keysPerRound; i++ {
				s := int(keys[i][0]) & (numShards - 1)
				shards[s].Set(keys[i][:], val)
			}
			for s := 0; s < numShards; s++ {
				shards[s].Freeze()
				it := shards[s].NewIterator(nil, nil)
				for it.Valid() {
					_ = it.UnsafeKey()
					_ = it.UnsafeValue()
					it.Next()
				}
				_ = it.Close()
				shards[s].ResetWithCapacityLimit(0)
			}
		}
	})

	b.Run("pooled_rotate_16_shards", func(b *testing.B) {
		var shards [numShards]*HashSorted
		for s := 0; s < numShards; s++ {
			shards[s] = NewHashSortedWithCapacityAndIndexer(shardCap, indexer)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for iter := 0; iter < b.N; iter++ {
			for i := 0; i < keysPerRound; i++ {
				s := int(keys[i][0]) & (numShards - 1)
				shards[s].Set(keys[i][:], val)
			}
			for s := 0; s < numShards; s++ {
				shards[s].Freeze()
				it := shards[s].NewIterator(nil, nil)
				for it.Valid() {
					_ = it.UnsafeKey()
					_ = it.UnsafeValue()
					it.Next()
				}
				_ = it.Close()
				shards[s].ResetWithCapacityLimit(shardCap)
			}
		}
	})
}

func TestHashSorted_PointerFreeNoScanTypes(t *testing.T) {
	var hasPtr func(reflect.Type) bool
	hasPtr = func(rt reflect.Type) bool {
		switch rt.Kind() {
		case reflect.Pointer, reflect.UnsafePointer, reflect.Slice, reflect.Map, reflect.Chan, reflect.Func, reflect.Interface, reflect.String:
			return true
		case reflect.Array:
			return hasPtr(rt.Elem())
		case reflect.Struct:
			for i := 0; i < rt.NumField(); i++ {
				if hasPtr(rt.Field(i).Type) {
					return true
				}
			}
		}
		return false
	}

	if hasPtr(reflect.TypeOf(hashSortedEntry{})) {
		t.Fatalf("hashSortedEntry must be 100%% pointer-free (noscan)")
	}
	if hasPtr(reflect.TypeOf(hashSortedHashSlot{})) {
		t.Fatalf("hashSortedHashSlot must be 100%% pointer-free (noscan)")
	}
}

func TestHashSorted_ExtValOverwriteAndDeleteReclaimsSlots(t *testing.T) {
	m := NewHashSorted()
	key := []byte("hot-key")

	// 1. Repeated SetSteal overwrites reuse the same extVals slot in-place.
	for i := 0; i < 1000; i++ {
		val := make([]byte, 32)
		binary.BigEndian.PutUint64(val, uint64(i))
		m.SetSteal(key, val)
	}
	m.mu.RLock()
	extLen := len(m.extVals)
	m.mu.RUnlock()
	if extLen != 1 {
		t.Fatalf("expected 1 extVals slot after 1000 SetSteal overwrites, got %d", extLen)
	}
	got, del, ok := m.Get(key)
	if !ok || del || binary.BigEndian.Uint64(got) != 999 {
		t.Fatalf("unexpected latest value after SetSteal overwrites: ok=%v del=%v val=%x", ok, del, got)
	}

	// 2. Repeated SetSteal -> Delete -> SetSteal cycles release superseded slices and reuse freed slots.
	for i := 0; i < 1000; i++ {
		m.Delete(key)
		m.mu.RLock()
		if len(m.extVals) != 1 || m.extVals[0] != nil {
			m.mu.RUnlock()
			t.Fatalf("iter %d: expected extVals[0]==nil after Delete, got len=%d val=%v", i, len(m.extVals), m.extVals[0])
		}
		m.mu.RUnlock()

		val := make([]byte, 32)
		binary.BigEndian.PutUint64(val, uint64(2000+i))
		m.SetSteal(key, val)
	}
	m.mu.RLock()
	extLen = len(m.extVals)
	m.mu.RUnlock()
	if extLen != 1 {
		t.Fatalf("expected 1 extVals slot after 1000 SetSteal/Delete cycles, got %d", extLen)
	}

	// 3. Arena-backed Set overwrite clears extVals[0] and subsequent SetSteal reuses it.
	m.Set(key, []byte("arena-val"))
	m.mu.RLock()
	if len(m.extVals) != 1 || m.extVals[0] != nil {
		m.mu.RUnlock()
		t.Fatalf("expected extVals[0]==nil after arena Set overwrite, got len=%d val=%v", len(m.extVals), m.extVals[0])
	}
	m.mu.RUnlock()

	m.SetSteal(key, []byte("stolen-again"))
	m.mu.RLock()
	extLen = len(m.extVals)
	m.mu.RUnlock()
	if extLen != 1 {
		t.Fatalf("expected extVals slot reuse after arena Set, got len=%d", extLen)
	}

	// 4. PutWithCallback/DeleteWithCallback error leaves extVals intact; success clears it.
	errBoom := errors.New("boom")
	if err := m.PutWithCallback(key, []byte("cb-fail"), func(k, v []byte) error { return errBoom }); !errors.Is(err, errBoom) {
		t.Fatalf("expected errBoom, got %v", err)
	}
	if v, del, ok := m.Get(key); !ok || del || !bytes.Equal(v, []byte("stolen-again")) {
		t.Fatalf("failed PutWithCallback mutated value: ok=%v del=%v v=%q", ok, del, v)
	}
	if err := m.DeleteWithCallback(key, func(k, v []byte) error { return nil }); err != nil {
		t.Fatalf("DeleteWithCallback: %v", err)
	}
	m.mu.RLock()
	if len(m.extVals) != 1 || m.extVals[0] != nil {
		m.mu.RUnlock()
		t.Fatalf("expected extVals[0]==nil after DeleteWithCallback, got len=%d val=%v", len(m.extVals), m.extVals[0])
	}
	m.mu.RUnlock()
}
