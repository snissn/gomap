package memtable

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/rand"
	"reflect"
	"sync"
	"testing"

	"github.com/snissn/gomap/TreeDB/node"
)

func TestAppendOnlyHashSlotIsPointerFree(t *testing.T) {
	typ := reflect.TypeOf(appendOnlyHashSlot{})
	for i := 0; i < typ.NumField(); i++ {
		f := typ.Field(i)
		switch f.Type.Kind() {
		case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
			reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		default:
			t.Fatalf("appendOnlyHashSlot.%s has non-integer kind %v; slot must remain pointer-free", f.Name, f.Type.Kind())
		}
	}
}

func TestAppendOnlyHashIndexCollisionsWrapAroundAndGrow(t *testing.T) {
	var idx appendOnlyHashIndex
	// Use a hash whose low bits land at the last slot (15 mod 16) to force wrap-around.
	const collidingHash = uint64(0xdeadbeef0000000f)

	entries := make([]appendOnlyEntry, 0, 64)
	extKeys := make([][]byte, 0, 64)
	addEntry := func(k string) int {
		i := len(entries)
		extIdx := uint32(len(extKeys))
		extKeys = append(extKeys, []byte(k))
		entries = append(entries, appendOnlyEntry{
			keyLoc: appendOnlyKeyLocExtBit | extIdx,
			keyLen: uint32(len(k)),
		})
		return i
	}

	// Insert enough colliding keys to trigger multiple table growths (16 -> 32 -> 64).
	const numKeys = 30
	wantIdx := make(map[string]int, numKeys)
	for i := 0; i < numKeys; i++ {
		k := fmt.Sprintf("colliding-key-%03d", i)
		entryIdx := addEntry(k)
		idx.setWithHash(entries, nil, extKeys, []byte(k), collidingHash, entryIdx, 1)
		wantIdx[k] = entryIdx
	}

	if idx.len() != numKeys {
		t.Fatalf("len=%d want %d", idx.len(), numKeys)
	}
	if idx.cap()&(idx.cap()-1) != 0 {
		t.Fatalf("cap=%d is not a power of 2", idx.cap())
	}
	if idx.len() > appendOnlyHashMaxLoad(idx.cap()) {
		t.Fatalf("load %d exceeds maxLoad %d for cap %d", idx.len(), appendOnlyHashMaxLoad(idx.cap()), idx.cap())
	}

	// Overwrite several keys inside the collision chain.
	for i := 0; i < numKeys; i += 3 {
		k := fmt.Sprintf("colliding-key-%03d", i)
		entryIdx := addEntry(k)
		idx.setWithHash(entries, nil, extKeys, []byte(k), collidingHash, entryIdx, 1)
		wantIdx[k] = entryIdx
	}
	if idx.len() != numKeys {
		t.Fatalf("len after overwrites=%d want %d", idx.len(), numKeys)
	}

	// Verify all lookups hit the latest index.
	for k, want := range wantIdx {
		got, ok := idx.getWithHash(entries, nil, extKeys, []byte(k), collidingHash)
		if !ok || got != want {
			t.Fatalf("getWithHash(%q) = (%d, %v), want (%d, true)", k, got, ok, want)
		}
	}

	// Verify miss with the same colliding hash.
	if got, ok := idx.getWithHash(entries, nil, extKeys, []byte("missing-colliding-key"), collidingHash); ok {
		t.Fatalf("unexpected hit for missing colliding key: idx=%d", got)
	}

	// Verify forEach visits every live index exactly once.
	seen := make(map[int]int, numKeys)
	idx.forEach(func(i int) {
		seen[i]++
	})
	if len(seen) != numKeys {
		t.Fatalf("forEach visited %d entries, want %d", len(seen), numKeys)
	}
	for _, want := range wantIdx {
		if seen[want] != 1 {
			t.Fatalf("entry %d visited %d times, want 1", want, seen[want])
		}
	}
}

func TestAppendOnlyHashIndexVariableLengthKeysOverwritesDeletesAndReset(t *testing.T) {
	m := NewAppendOnlyWithCapacity(0)

	// Force fallback from sorted runs into the hash latest-index using variable-length keys.
	// Insert keys with enough order breaks (> appendOnlySortedRunMaxCount) to trigger fallback.
	const totalKeys = appendOnlySortedRunMaxCount*3 + 64
	keys := make([][]byte, totalKeys)
	for i := 0; i < totalKeys; i++ {
		// Variable lengths: 0 (for i==0), 1, 3, 7, 9, 15, 31, 65, ...
		switch i % 7 {
		case 0:
			if i == 0 {
				keys[i] = []byte{}
			} else {
				keys[i] = []byte(fmt.Sprintf("k%04d", totalKeys-i))
			}
		case 1:
			keys[i] = []byte(fmt.Sprintf("short-%04d", totalKeys-i))
		case 2:
			keys[i] = []byte(fmt.Sprintf("medium-variable-length-key-%04d", totalKeys-i))
		case 3:
			keys[i] = []byte(fmt.Sprintf("a/%04d/suffix", totalKeys-i))
		case 4:
			// 8-byte key mixed in to verify latest + latest64 interoperability.
			var k8 [8]byte
			binary.BigEndian.PutUint64(k8[:], uint64(totalKeys-i))
			keys[i] = k8[:]
		case 5:
			keys[i] = bytes.Repeat([]byte{byte('a' + (i % 26))}, 12+(i%37))
		case 6:
			keys[i] = []byte(fmt.Sprintf("prefix-%04d-%s", totalKeys-i, bytes.Repeat([]byte("z"), i%19)))
		}
	}

	want := make(map[string]string, totalKeys)
	deleted := make(map[string]bool)

	for i, k := range keys {
		v := fmt.Sprintf("v1-%d", i)
		m.Set(k, []byte(v))
		want[string(k)] = v
		deleted[string(k)] = false
	}

	// Verify hash index fallback happened.
	m.mu.RLock()
	if m.ordered || len(m.sortedRuns) != 0 {
		m.mu.RUnlock()
		t.Fatalf("expected hash-index fallback: ordered=%v sortedRuns=%d", m.ordered, len(m.sortedRuns))
	}
	if m.latest.len() == 0 {
		m.mu.RUnlock()
		t.Fatalf("expected non-empty pointer-free latest hash index")
	}
	m.mu.RUnlock()

	// Overwrite every 3rd key and delete every 5th key.
	for i, k := range keys {
		if i%3 == 0 {
			v := fmt.Sprintf("v2-%d", i)
			m.Set(k, []byte(v))
			want[string(k)] = v
			deleted[string(k)] = false
		}
		if i%5 == 0 {
			m.Delete(k)
			delete(want, string(k))
			deleted[string(k)] = true
		}
	}

	// Verify point lookups via Get and GetEntry.
	for _, k := range keys {
		got, isDel, ok := m.Get(k)
		if !ok {
			t.Fatalf("Get(%q) missing", k)
		}
		if deleted[string(k)] {
			if !isDel {
				t.Fatalf("Get(%q) deleted=false, want true", k)
			}
			_, _, flags, found := m.GetEntry(k)
			if !found || flags&node.FlagTombstone == 0 {
				t.Fatalf("GetEntry(%q) = (flags=%d, found=%v), want tombstone", k, flags, found)
			}
		} else {
			if isDel || string(got) != want[string(k)] {
				t.Fatalf("Get(%q) = (%q, del=%v), want (%q, false)", k, got, isDel, want[string(k)])
			}
		}
	}

	// Verify forward iterator ordering (uses buildSortedLatestIndicesLocked).
	it := m.NewIterator(nil, nil)
	var prevKey []byte
	seenCount := 0
	for it.Valid() {
		k := append([]byte(nil), it.UnsafeKey()...)
		if seenCount > 0 && bytes.Compare(prevKey, k) >= 0 {
			t.Fatalf("iterator out of order: prev=%q cur=%q", prevKey, k)
		}
		prevKey = k
		seenCount++
		if deleted[string(k)] {
			if !it.IsDeleted() {
				t.Fatalf("iter key %q IsDeleted=false, want true", k)
			}
		} else {
			if it.IsDeleted() || string(it.UnsafeValue()) != want[string(k)] {
				t.Fatalf("iter key %q = (%q, del=%v), want (%q, false)", k, it.UnsafeValue(), it.IsDeleted(), want[string(k)])
			}
		}
		it.Next()
	}
	_ = it.Close()
	if seenCount != len(deleted) {
		t.Fatalf("iterator visited %d keys, want %d", seenCount, len(deleted))
	}

	// Verify Reset retains small hash table backing cleanly and clears entries.
	m.Reset()
	m.mu.RLock()
	afterResetLen := m.latest.len()
	afterResetCap := m.latest.cap()
	m.mu.RUnlock()
	if afterResetLen != 0 {
		t.Fatalf("after Reset latest.len()=%d, want 0", afterResetLen)
	}
	if afterResetCap == 0 {
		t.Fatalf("expected small hash table backing to be retained on Reset")
	}
	for _, k := range keys[:10] {
		if _, _, ok := m.Get(k); ok {
			t.Fatalf("Get(%q) hit after Reset", k)
		}
	}

	// Reuse after Reset and verify Release drops hash table backing.
	m.Set([]byte("reused-key"), []byte("reused-val"))
	if got, del, ok := m.Get([]byte("reused-key")); !ok || del || string(got) != "reused-val" {
		t.Fatalf("Get after reuse = (%q, %v, %v), want (reused-val, false, true)", got, del, ok)
	}
	m.Release()
	m.mu.RLock()
	if m.latest.len() != 0 || m.latest.cap() != 0 {
		m.mu.RUnlock()
		t.Fatalf("Release leaked hash table: len=%d cap=%d", m.latest.len(), m.latest.cap())
	}
	m.mu.RUnlock()
}

func TestAppendOnlyFrozenConcurrentReadsHashIndex(t *testing.T) {
	m := NewAppendOnlyWithCapacity(0)
	const numKeys = appendOnlySortedRunMaxCount + 256
	keys := make([][]byte, numKeys)
	vals := make([][]byte, numKeys)
	for i := 0; i < numKeys; i++ {
		keys[i] = []byte(fmt.Sprintf("varlen-concurrent-key-%05d-%s", numKeys-i, bytes.Repeat([]byte("x"), i%13)))
		vals[i] = []byte(fmt.Sprintf("val-%05d", i))
		m.Set(keys[i], vals[i])
	}
	// Overwrite a subset before freezing.
	for i := 0; i < numKeys; i += 4 {
		vals[i] = []byte(fmt.Sprintf("val-updated-%05d", i))
		m.Set(keys[i], vals[i])
	}
	m.Freeze()

	const workers = 8
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func(seed int64) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(seed))
			for iter := 0; iter < 500; iter++ {
				idx := rng.Intn(numKeys)
				got, del, ok := m.Get(keys[idx])
				if !ok || del || !bytes.Equal(got, vals[idx]) {
					t.Errorf("Get(%q) = (%q, %v, %v), want (%q, false, true)", keys[idx], got, del, ok, vals[idx])
					return
				}
				gotVal, _, flags, found := m.GetEntry(keys[idx])
				if !found || flags&node.FlagTombstone != 0 || !bytes.Equal(gotVal, vals[idx]) {
					t.Errorf("GetEntry(%q) mismatch", keys[idx])
					return
				}
				if _, _, ok := m.Get([]byte("absent-key-xyz")); ok {
					t.Errorf("unexpected hit for absent key")
					return
				}
			}
			// Also exercise concurrent iterator creation/scan on frozen table.
			it := m.NewIterator(nil, nil)
			count := 0
			for it.Valid() {
				count++
				it.Next()
			}
			_ = it.Close()
			if count != numKeys {
				t.Errorf("frozen iterator count=%d want %d", count, numKeys)
			}
		}(int64(w + 1))
	}
	wg.Wait()
}

func TestAppendOnlyBuildSortedLatestIndicesOrdering(t *testing.T) {
	m := NewAppendOnlyWithCapacity(0)
	// Seed > appendOnlySortedRunMaxCount descending keys to enter hash-index mode.
	for i := 0; i < appendOnlySortedRunMaxCount+10; i++ {
		k := fmt.Sprintf("z-%04d", appendOnlySortedRunMaxCount+10-i)
		m.Set([]byte(k), []byte("v"))
	}
	// Add tricky variable-length prefix keys and empty key out of order.
	tricky := []string{"", "a", "aa", "ab", "b", "a\x00", "a\xff", "12345678", "1234567", "123456789"}
	for i := len(tricky) - 1; i >= 0; i-- {
		m.Set([]byte(tricky[i]), []byte("v1"))
	}
	// Overwrite a couple to make sure duplicates are deduplicated to latest index.
	m.Set([]byte("a"), []byte("v2"))
	m.Set([]byte(""), []byte("v-empty-2"))

	m.mu.Lock()
	indices := m.buildSortedLatestIndicesLocked()
	active := m.entries[:m.count]
	for i := 1; i < len(indices); i++ {
		prev := m.entryKeyLocked(&active[indices[i-1]])
		cur := m.entryKeyLocked(&active[indices[i]])
		if bytes.Compare(prev, cur) >= 0 {
			m.mu.Unlock()
			t.Fatalf("indices not strictly sorted at %d: prev=%q cur=%q", i, prev, cur)
		}
	}
	// Check that overwritten keys point to their latest values.
	for _, idx := range indices {
		k := string(m.entryKeyLocked(&active[idx]))
		val := m.entryValueLocked(&active[idx])
		if k == "a" && string(val) != "v2" {
			m.mu.Unlock()
			t.Fatalf("key 'a' value=%q want v2", val)
		}
		if k == "" && string(val) != "v-empty-2" {
			m.mu.Unlock()
			t.Fatalf("empty key value=%q want v-empty-2", val)
		}
	}
	m.mu.Unlock()
}

func BenchmarkAppendOnlyHashIndexLookup(b *testing.B) {
	m := NewAppendOnlyWithCapacity(0)
	const numKeys = 16384
	keys := make([][]byte, numKeys)
	for i := 0; i < numKeys; i++ {
		keys[i] = []byte(fmt.Sprintf("varlen/key/%06d/%s", numKeys-i, bytes.Repeat([]byte("k"), i%24)))
		m.Set(keys[i], []byte("payload-value-bytes"))
	}
	m.Freeze()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		v, _, ok := m.Get(keys[i&(numKeys-1)])
		if !ok {
			b.Fatal("missing key")
		}
		appendOnlyGetBenchSink = v
	}
}

func BenchmarkAppendOnlyBuildSortedLatestIndices(b *testing.B) {
	m := NewAppendOnlyWithCapacity(0)
	const numKeys = 8192
	rng := rand.New(rand.NewSource(42))
	for i := 0; i < numKeys; i++ {
		k := fmt.Sprintf("varlen/sort/%08x/%s", rng.Uint32(), bytes.Repeat([]byte("x"), i%16))
		m.Set([]byte(k), []byte("v"))
	}
	// Warm up pool/scratch once.
	m.mu.Lock()
	_ = m.buildSortedLatestIndicesLocked()
	m.mu.Unlock()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		m.mu.Lock()
		indices := m.buildSortedLatestIndicesLocked()
		m.indexBuf = indices[:0]
		m.mu.Unlock()
	}
}
