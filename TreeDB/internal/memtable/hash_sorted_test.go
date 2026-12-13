package memtable

import (
	"encoding/binary"
	"math/rand"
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
