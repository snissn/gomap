package memtable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"
	"time"

	"github.com/cespare/xxhash/v2"
	batchpkg "github.com/snissn/gomap/TreeDB/batch"
	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/page"
)

func TestAppendOnlyNextCapacityGrowthPolicy(t *testing.T) {
	tests := []struct {
		name    string
		current int
		want    int
	}{
		{name: "below-min", current: appendOnlyMinInitialEntries - 1, want: appendOnlyMinInitialEntries},
		{name: "below-cutoff-quadruples", current: appendOnlyMinInitialEntries, want: appendOnlyMinInitialEntries * 4},
		{name: "just-below-cutoff-quadruples", current: appendOnlyAggressiveGrowCutoff - 1, want: (appendOnlyAggressiveGrowCutoff - 1) * 4},
		{name: "at-cutoff-doubles", current: appendOnlyAggressiveGrowCutoff, want: appendOnlyAggressiveGrowCutoff * 2},
		{name: "above-cutoff-doubles", current: appendOnlyAggressiveGrowCutoff + 1, want: (appendOnlyAggressiveGrowCutoff + 1) * 2},
	}

	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			if got := appendOnlyNextCapacity(tc.current); got != tc.want {
				t.Fatalf("appendOnlyNextCapacity(%d)=%d want=%d", tc.current, got, tc.want)
			}
		})
	}
}

func TestAppendOnlyInlineGrowthSkipsIntermediateDoublingBelowCutoff(t *testing.T) {
	mt := &AppendOnly{
		entries:        make([]appendOnlyEntry, appendOnlyMinInitialEntries),
		baseEntriesLen: appendOnlyMinInitialEntries,
		ordered:        true,
		lastIdx:        -1,
	}
	if got := cap(mt.entries); got != appendOnlyMinInitialEntries {
		t.Fatalf("initial cap(entries)=%d want=%d", got, appendOnlyMinInitialEntries)
	}

	growthCaps := make([]int, 0, 2)
	lastCap := cap(mt.entries)
	value := []byte("v")
	for i := 0; i < appendOnlyMinInitialEntries*2+1; i++ {
		var key [8]byte
		binary.BigEndian.PutUint64(key[:], uint64(i))
		mt.Set(key[:], value)
		if got := cap(mt.entries); got != lastCap {
			growthCaps = append(growthCaps, got)
			lastCap = got
		}
	}

	if len(growthCaps) != 1 {
		t.Fatalf("growth caps=%v want exactly one growth step", growthCaps)
	}
	if growthCaps[0] < appendOnlyMinInitialEntries*4 {
		t.Fatalf("growth cap=%d want >= %d", growthCaps[0], appendOnlyMinInitialEntries*4)
	}
}

func BenchmarkAppendOnlyBatchReserveGrowth(b *testing.B) {
	const (
		batchEntries = 500
		batches      = 400
	)

	b.ReportAllocs()
	before := AppendOnlyEntryReserveStatsSnapshot()
	for i := 0; i < b.N; i++ {
		DropAppendOnlyEntryPools()
		mt := NewAppendOnlyWithEntryCapacity(appendOnlyMinInitialEntries)
		var key [appendOnlyInlineKeyLen]byte
		seq := uint64(0)
		for batch := 0; batch < batches; batch++ {
			mt.mu.Lock()
			mt.reserveAdditionalEntriesLocked(batchEntries)
			for j := 0; j < batchEntries; j++ {
				binary.BigEndian.PutUint64(key[:], seq)
				mt.appendEntryLocked(key[:], nil, page.ValuePtr{}, node.FlagInline, page.EntryRevision(seq+1), false, true)
				seq++
			}
			mt.mu.Unlock()
		}
		mt.ReleaseDropEntries()
	}
	after := AppendOnlyEntryReserveStatsSnapshot()
	if b.N > 0 {
		b.ReportMetric(float64(after.GrowCallsTotal-before.GrowCallsTotal)/float64(b.N), "reserve_grows/op")
		b.ReportMetric(float64(after.GrowBytesTotal-before.GrowBytesTotal)/float64(b.N)/(1<<20), "reserve_grow_MiB/op")
	}
}

func BenchmarkAppendOnlyEntryPoolLargeHintReuse(b *testing.B) {
	const entries = 1 << 17

	DropAppendOnlyEntryPools()
	b.Cleanup(DropAppendOnlyEntryPools)
	putAppendOnlyEntries(make([]appendOnlyEntry, 0, entries))

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		reused := getAppendOnlyEntries(entries)
		putAppendOnlyEntries(reused[:0])
	}
}

func BenchmarkAppendOnlySetBorrowValueSmallKeyAllocs(b *testing.B) {
	DropAppendOnlyEntryPools()
	b.Cleanup(DropAppendOnlyEntryPools)

	mt := NewAppendOnlyWithEntryCapacity(b.N)
	mt.ReserveAdditionalEntries(b.N)
	value := []byte("borrowed-value")
	var key [16]byte

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		binary.BigEndian.PutUint64(key[8:], uint64(i))
		mt.SetEntryBorrowValue(key[:], value, page.ValuePtr{}, node.FlagInline)
	}
}

func TestAppendOnlyInitialEntriesForCapacity(t *testing.T) {
	t.Run("pointer-estimate", func(t *testing.T) {
		capacity := defaultMemtableCapacity
		got := appendOnlyInitialEntriesForCapacity(capacity, appendOnlyEstimatedBytesPerEntryPointer)
		want := capacity / appendOnlyEstimatedBytesPerEntryPointer
		if got != want {
			t.Fatalf("pointer estimate entries=%d want=%d", got, want)
		}
	})

	t.Run("custom-estimate", func(t *testing.T) {
		capacity := 96 * 200
		got := appendOnlyInitialEntriesForCapacity(capacity, 96)
		if got != 200 {
			t.Fatalf("custom estimate entries=%d want=%d", got, 200)
		}
	})

	t.Run("minimum-clamp", func(t *testing.T) {
		got := appendOnlyInitialEntriesForCapacity(1, 1<<20)
		if got != appendOnlyMinInitialEntries {
			t.Fatalf("min clamp entries=%d want=%d", got, appendOnlyMinInitialEntries)
		}
	})
}

func TestAppendOnlyInitialEntriesForCount(t *testing.T) {
	t.Run("exact-count", func(t *testing.T) {
		got := appendOnlyInitialEntriesForCount(200)
		if got != 200 {
			t.Fatalf("entry count=%d want=%d", got, 200)
		}
	})

	t.Run("minimum-clamp", func(t *testing.T) {
		got := appendOnlyInitialEntriesForCount(1)
		if got != appendOnlyMinInitialEntries {
			t.Fatalf("min clamp entries=%d want=%d", got, appendOnlyMinInitialEntries)
		}
	})

	t.Run("maximum-clamp", func(t *testing.T) {
		got := appendOnlyInitialEntriesForCount(appendOnlyMaxInitialEntries + 1)
		if got != appendOnlyMaxInitialEntries {
			t.Fatalf("max clamp entries=%d want=%d", got, appendOnlyMaxInitialEntries)
		}
	})
}

func TestAppendOnlyTrimEntryCapacityPreservesUnorderedEntries(t *testing.T) {
	m := NewAppendOnlyWithEntryCapacity(4096)

	m.Set([]byte("k3"), []byte("old3"))
	m.Set([]byte("k1"), []byte("old1"))
	m.Set([]byte("k2"), []byte("v2"))
	m.Set([]byte("k1"), []byte("new1"))
	m.Delete([]byte("k3"))

	beforeCap := m.EntryCapacity()
	beforeBytes := m.EntryBackingBytes()
	if beforeCap <= appendOnlyMinInitialEntries {
		t.Fatalf("test setup capacity=%d want above min=%d", beforeCap, appendOnlyMinInitialEntries)
	}

	before, after := m.TrimEntryCapacity(1)
	if before != beforeBytes {
		t.Fatalf("trim before bytes=%d want %d", before, beforeBytes)
	}
	if after >= before {
		t.Fatalf("trim after bytes=%d want below before=%d", after, before)
	}
	if got := m.EntryCapacity(); got < m.Len() {
		t.Fatalf("entry capacity after trim=%d below len=%d", got, m.Len())
	}

	if got, del, ok := m.Get([]byte("k1")); !ok || del || string(got) != "new1" {
		t.Fatalf("Get(k1)=(%q,%v,%v), want (new1,false,true)", string(got), del, ok)
	}
	if got, del, ok := m.Get([]byte("k2")); !ok || del || string(got) != "v2" {
		t.Fatalf("Get(k2)=(%q,%v,%v), want (v2,false,true)", string(got), del, ok)
	}
	if got, del, ok := m.Get([]byte("k3")); !ok || !del || got != nil {
		t.Fatalf("Get(k3)=(%v,%v,%v), want tombstone", got, del, ok)
	}

	it := m.NewIterator(nil, nil)
	defer func() { _ = it.Close() }()
	want := []struct {
		key     string
		value   string
		deleted bool
	}{
		{key: "k1", value: "new1"},
		{key: "k2", value: "v2"},
		{key: "k3", deleted: true},
	}
	for i, w := range want {
		if !it.Valid() {
			t.Fatalf("iterator ended at %d", i)
		}
		if got := string(it.Key()); got != w.key {
			t.Fatalf("iterator key[%d]=%q want %q", i, got, w.key)
		}
		if got := it.IsDeleted(); got != w.deleted {
			t.Fatalf("iterator deleted[%d]=%v want %v", i, got, w.deleted)
		}
		if !w.deleted && string(it.Value()) != w.value {
			t.Fatalf("iterator value[%d]=%q want %q", i, string(it.Value()), w.value)
		}
		it.Next()
	}
	if it.Valid() {
		t.Fatalf("iterator has extra key %q", string(it.Key()))
	}
}

func TestAppendOnlyCRUD(t *testing.T) {
	m := NewAppendOnlyWithCapacity(0)

	m.Set([]byte("k2"), []byte("v2"))
	m.Set([]byte("k1"), []byte("v1"))
	m.Set([]byte("k1"), []byte("v1b"))
	m.Delete([]byte("k2"))

	val, del, ok := m.Get([]byte("k1"))
	if !ok || del || string(val) != "v1b" {
		t.Fatalf("Get(k1) = (%q,%v,%v), want (v1b,false,true)", string(val), del, ok)
	}

	val, del, ok = m.Get([]byte("k2"))
	if !ok || !del || val != nil {
		t.Fatalf("Get(k2) = (%v,%v,%v), want (nil,true,true)", val, del, ok)
	}
}

func TestAppendOnlyKeyPartsOwnsKeyBytes(t *testing.T) {
	m := NewAppendOnlyWithCapacity(0)
	first := []byte("city\x00\x00")
	second := []byte("user-0001")
	m.SetInlineNilKeyParts(first, second)

	first[0] = 'x'
	second[0] = 'x'

	key := []byte("city\x00\x00user-0001")
	value, _, flags, found := m.GetEntry(key)
	if !found {
		t.Fatalf("missing key built from original parts")
	}
	if flags != node.FlagInline {
		t.Fatalf("flags=%08b want inline", flags)
	}
	if value != nil {
		t.Fatalf("value=%q want nil", value)
	}
	if _, _, _, found := m.GetEntry([]byte("xity\x00\x00xser-0001")); found {
		t.Fatalf("mutated caller key parts affected stored key")
	}
}

func TestAppendOnlyDeleteKeyPartsOwnsKeyBytes(t *testing.T) {
	m := NewAppendOnlyWithCapacity(0)
	first := []byte("city\x00\x00")
	second := []byte("user-0001")
	m.DeleteKeyParts(first, second)

	first[0] = 'x'
	second[0] = 'x'

	_, deleted, found := m.Get([]byte("city\x00\x00user-0001"))
	if !found || !deleted {
		t.Fatalf("Get(original)=(deleted=%v,found=%v) want tombstone", deleted, found)
	}
	if _, _, found := m.Get([]byte("xity\x00\x00xser-0001")); found {
		t.Fatalf("mutated caller key parts affected stored tombstone")
	}
}

func TestAppendOnlyApplyStealEntryFunc(t *testing.T) {
	m := NewAppendOnlyWithEntryCapacity(3)
	err := m.ApplyStealEntryFunc(3, func(i int) (key, value []byte, ptr page.ValuePtr, flags byte, err error) {
		return []byte{byte('a' + i)}, []byte{byte('v' + i)}, page.ValuePtr{}, node.FlagInline, nil
	})
	if err != nil {
		t.Fatalf("ApplyStealEntryFunc: %v", err)
	}
	for i := 0; i < 3; i++ {
		key := []byte{byte('a' + i)}
		value, _, flags, found := m.GetEntry(key)
		if !found {
			t.Fatalf("missing key %q", key)
		}
		if flags != node.FlagInline {
			t.Fatalf("key %q flags=%08b want inline", key, flags)
		}
		if got, want := string(value), string([]byte{byte('v' + i)}); got != want {
			t.Fatalf("key %q value=%q want=%q", key, got, want)
		}
	}
}

func TestAppendOnlyApplyStealEntryFuncStopsOnError(t *testing.T) {
	m := NewAppendOnlyWithEntryCapacity(3)
	errStop := errors.New("stop")
	err := m.ApplyStealEntryFunc(3, func(i int) (key, value []byte, ptr page.ValuePtr, flags byte, err error) {
		if i == 1 {
			return nil, nil, page.ValuePtr{}, 0, errStop
		}
		return []byte{byte('a' + i)}, []byte{byte('v' + i)}, page.ValuePtr{}, node.FlagInline, nil
	})
	if !errors.Is(err, errStop) {
		t.Fatalf("ApplyStealEntryFunc err=%v want %v", err, errStop)
	}
	if got := m.Len(); got != 1 {
		t.Fatalf("Len=%d want 1", got)
	}
}

func TestAppendOnlyApplyStealEntryFuncRejectsNilEmitter(t *testing.T) {
	m := NewAppendOnlyWithEntryCapacity(3)
	if err := m.ApplyStealEntryFunc(1, nil); err == nil {
		t.Fatalf("ApplyStealEntryFunc with nil emitter returned nil")
	}
}

func TestAppendOnlyIteratorSortedLatest(t *testing.T) {
	m := NewAppendOnlyWithCapacity(0)

	// Out-of-order + duplicate key forces sort/dedup snapshot path.
	m.Set([]byte("k2"), []byte("v2"))
	m.Set([]byte("k1"), []byte("v1"))
	m.Set([]byte("k1"), []byte("v1b"))
	m.Delete([]byte("k2"))

	it := m.NewIterator(nil, nil)
	defer func() { _ = it.Close() }()

	if !it.Valid() || string(it.Key()) != "k1" {
		t.Fatalf("first key = %q, want k1", string(it.Key()))
	}
	if got := string(it.Value()); got != "v1b" {
		t.Fatalf("k1 value = %q, want v1b", got)
	}
	it.Next()

	if !it.Valid() || string(it.Key()) != "k2" {
		t.Fatalf("second key = %q, want k2", string(it.Key()))
	}
	_, _, flags := it.UnsafeEntry()
	if flags&node.FlagTombstone == 0 {
		t.Fatalf("k2 should be tombstone, flags=%d", flags)
	}
	it.Next()

	if it.Valid() {
		t.Fatalf("iterator should be exhausted")
	}
}

func TestAppendOnlySortedRunsFrozenLookupsIteratorDuplicatesAndTombstones(t *testing.T) {
	m := NewAppendOnlyWithCapacity(0)
	m.Set([]byte("k3"), []byte("old3"))
	m.Set([]byte("k1"), []byte("old1")) // order break: [k3], [k1]
	m.Set([]byte("k2"), []byte("v2"))   // extends second sorted run
	m.Set([]byte("k1"), []byte("new1")) // duplicate starts a newer run
	m.Delete([]byte("k3"))              // tombstone extends duplicate run

	if m.ordered {
		t.Fatalf("expected unordered sorted-run state")
	}
	if got := len(m.sortedRuns); got != 3 {
		t.Fatalf("sorted run count=%d want=3", got)
	}
	if got := m.latest.len() + len(m.latest64); got != 0 {
		t.Fatalf("hash latest index len=%d want 0 before fallback", got)
	}

	m.Freeze()
	if got, del, ok := m.Get([]byte("k1")); !ok || del || string(got) != "new1" {
		t.Fatalf("frozen Get(k1)=(%q,%v,%v), want (new1,false,true)", string(got), del, ok)
	}
	if got, del, ok := m.Get([]byte("k3")); !ok || !del || got != nil {
		t.Fatalf("frozen Get(k3)=(%v,%v,%v), want tombstone", got, del, ok)
	}
	if got, ptr, flags, ok := m.GetEntry([]byte("k2")); !ok || string(got) != "v2" || ptr != (page.ValuePtr{}) || flags != node.FlagInline {
		t.Fatalf("frozen GetEntry(k2)=(%q,%+v,%d,%v), want (v2,zero,%d,true)", string(got), ptr, flags, ok, node.FlagInline)
	}

	it := m.NewIterator(nil, nil)
	defer func() { _ = it.Close() }()
	want := []struct {
		key     string
		value   string
		deleted bool
	}{
		{key: "k1", value: "new1"},
		{key: "k2", value: "v2"},
		{key: "k3", deleted: true},
	}
	for i, w := range want {
		if !it.Valid() {
			t.Fatalf("iterator ended at %d", i)
		}
		if got := string(it.Key()); got != w.key {
			t.Fatalf("iterator key[%d]=%q want %q", i, got, w.key)
		}
		if got := it.IsDeleted(); got != w.deleted {
			t.Fatalf("iterator deleted[%d]=%v want %v", i, got, w.deleted)
		}
		if !w.deleted && string(it.Value()) != w.value {
			t.Fatalf("iterator value[%d]=%q want %q", i, string(it.Value()), w.value)
		}
		it.Next()
	}
	if it.Valid() {
		t.Fatalf("iterator has extra key %q", string(it.Key()))
	}
}

func TestAppendOnlySortedRunsFallbackBuildsHashIndexAfterRunCap(t *testing.T) {
	m := NewAppendOnlyWithCapacity(0)
	for i := 0; i < appendOnlySortedRunMaxCount+2; i++ {
		v := appendOnlySortedRunMaxCount + 2 - i
		key := []byte{byte(v >> 8), byte(v)}
		m.Set(key, []byte{byte(i)})
	}
	m.mu.RLock()
	runCount := len(m.sortedRuns)
	latestDirty := m.latestDirty
	latestLen := m.latest.len() + len(m.latest64)
	count := m.count
	m.mu.RUnlock()
	if runCount != 0 {
		t.Fatalf("sorted run count after cap fallback=%d want 0", runCount)
	}
	if latestDirty {
		t.Fatalf("latestDirty=true after cap fallback")
	}
	if latestLen != count {
		t.Fatalf("latest index len=%d want count=%d", latestLen, count)
	}
}

func TestAppendOnlyResetClearsLatestIndex(t *testing.T) {
	m := NewAppendOnlyWithCapacity(0)
	m.Set([]byte("k1"), []byte("v1"))
	m.Set([]byte("k2"), []byte("v2"))
	m.Reset()

	if v, del, ok := m.Get([]byte("k1")); ok || del || v != nil {
		t.Fatalf("Get(k1) after reset = (%v,%v,%v), want (nil,false,false)", v, del, ok)
	}

	it := m.NewIterator(nil, nil)
	if it.Valid() {
		t.Fatalf("iterator should be empty after reset")
	}
	if err := it.Close(); err != nil {
		t.Fatalf("iterator close after reset: %v", err)
	}

	m.Set([]byte("k1"), []byte("v1b"))
	v, del, ok := m.Get([]byte("k1"))
	if !ok || del || string(v) != "v1b" {
		t.Fatalf("Get(k1) after reset+set = (%q,%v,%v), want (v1b,false,true)", string(v), del, ok)
	}
}

func TestAppendOnlyGetOnly8ByteKeysNoPanic(t *testing.T) {
	m := NewAppendOnlyWithCapacity(0)

	var k2 [8]byte
	var k1 [8]byte
	binary.BigEndian.PutUint64(k2[:], 2)
	binary.BigEndian.PutUint64(k1[:], 1)

	m.Set(k2[:], []byte("v2"))
	m.Set(k1[:], []byte("v1"))
	m.Set(k1[:], []byte("v1b"))

	// Build latest index cache; with only 8-byte keys this populates latest64 but
	// may leave latest nil.
	it := m.NewIterator(nil, nil)
	_ = it.Close()

	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("unexpected panic for 8-byte-key lookup fast path: %v", r)
		}
	}()

	if v, del, ok := m.Get(k1[:]); !ok || del || string(v) != "v1b" {
		t.Fatalf("Get(k1)=(%q,%v,%v), want (v1b,false,true)", string(v), del, ok)
	}
	if _, _, ok := m.Get([]byte("not-8-byte-key")); ok {
		t.Fatalf("expected non-8-byte key miss")
	}
	if _, _, _, ok := m.GetEntry([]byte("another-miss")); ok {
		t.Fatalf("expected GetEntry miss")
	}
}

func TestAppendOnlyOrderedGetAndGetEntryFastPath(t *testing.T) {
	keyKinds := []struct {
		name    string
		makeKey func(uint64) []byte
	}{
		{
			name: "non-8-byte",
			makeKey: func(v uint64) []byte {
				return []byte{byte('a' + v)}
			},
		},
		{
			name: "8-byte",
			makeKey: func(v uint64) []byte {
				k := make([]byte, 8)
				binary.BigEndian.PutUint64(k, v)
				return k
			},
		},
	}
	states := []struct {
		name   string
		frozen bool
	}{
		{name: "mutable", frozen: false},
		{name: "frozen", frozen: true},
	}

	for _, kk := range keyKinds {
		kk := kk
		for _, state := range states {
			state := state
			t.Run(kk.name+"/"+state.name, func(t *testing.T) {
				m := NewAppendOnlyWithCapacity(0)

				hitKey := kk.makeKey(1)
				tombstoneKey := kk.makeKey(2)
				emptyKey := kk.makeKey(3)
				pointerKey := kk.makeKey(4)
				missKey := kk.makeKey(5)

				m.Set(hitKey, []byte("value-hit"))
				m.Delete(tombstoneKey)
				m.Set(emptyKey, []byte{})
				ptrWant := page.ValuePtr{Offset: 123, Length: 456, FileID: 7}
				m.SetEntry(pointerKey, nil, ptrWant, node.FlagPointer)

				if !m.ordered {
					t.Fatalf("expected memtable to stay ordered for fast path")
				}
				if state.frozen {
					m.Freeze()
				}

				if got, del, ok := m.Get(hitKey); !ok || del || string(got) != "value-hit" {
					t.Fatalf("Get(hit) = (%q,%v,%v), want (value-hit,false,true)", string(got), del, ok)
				}
				if got, del, ok := m.Get(tombstoneKey); !ok || !del || got != nil {
					t.Fatalf("Get(tombstone) = (%v,%v,%v), want (nil,true,true)", got, del, ok)
				}
				if got, del, ok := m.Get(emptyKey); !ok || del || got != nil {
					t.Fatalf("Get(empty) = (%v,%v,%v), want (nil,false,true)", got, del, ok)
				}
				if got, del, ok := m.Get(pointerKey); !ok || del || got != nil {
					t.Fatalf("Get(pointer) = (%v,%v,%v), want (nil,false,true)", got, del, ok)
				}
				if got, del, ok := m.Get(missKey); ok || del || got != nil {
					t.Fatalf("Get(miss) = (%v,%v,%v), want (nil,false,false)", got, del, ok)
				}

				if got, ptr, flags, ok := m.GetEntry(hitKey); !ok || string(got) != "value-hit" || ptr != (page.ValuePtr{}) || flags != node.FlagInline {
					t.Fatalf("GetEntry(hit) = (%q,%+v,%d,%v), want (value-hit,zero,%d,true)", string(got), ptr, flags, ok, node.FlagInline)
				}
				if got, ptr, flags, ok := m.GetEntry(tombstoneKey); !ok || got != nil || ptr != (page.ValuePtr{}) || flags != node.FlagTombstone {
					t.Fatalf("GetEntry(tombstone) = (%v,%+v,%d,%v), want (nil,zero,%d,true)", got, ptr, flags, ok, node.FlagTombstone)
				}
				if got, ptr, flags, ok := m.GetEntry(emptyKey); !ok || got != nil || ptr != (page.ValuePtr{}) || flags != node.FlagInline {
					t.Fatalf("GetEntry(empty) = (%v,%+v,%d,%v), want (nil,zero,%d,true)", got, ptr, flags, ok, node.FlagInline)
				}
				if got, ptr, flags, ok := m.GetEntry(pointerKey); !ok || got != nil || ptr != ptrWant || flags != node.FlagPointer {
					t.Fatalf("GetEntry(pointer) = (%v,%+v,%d,%v), want (nil,%+v,%d,true)", got, ptr, flags, ok, ptrWant, node.FlagPointer)
				}
				if got, ptr, flags, ok := m.GetEntry(missKey); ok || got != nil || ptr != (page.ValuePtr{}) || flags != 0 {
					t.Fatalf("GetEntry(miss) = (%v,%+v,%d,%v), want (nil,zero,0,false)", got, ptr, flags, ok)
				}
			})
		}
	}
}

func TestAppendOnlyPreferSortedPointProbesForSparseFrozenBatches(t *testing.T) {
	m := NewAppendOnlyWithCapacity(0)
	var key [8]byte
	for i := uint64(0); i < 1000; i++ {
		binary.BigEndian.PutUint64(key[:], i)
		m.Set(key[:], []byte("v"))
	}
	m.Freeze()

	binary.BigEndian.PutUint64(key[:], 10)
	first := append([]byte(nil), key[:]...)
	binary.BigEndian.PutUint64(key[:], 900)
	last := append([]byte(nil), key[:]...)
	if !m.PreferSortedPointProbes(first, last, 16) {
		t.Fatal("expected sparse frozen batch to prefer point probes")
	}

	binary.BigEndian.PutUint64(key[:], 10)
	first = append(first[:0], key[:]...)
	binary.BigEndian.PutUint64(key[:], 40)
	last = append(last[:0], key[:]...)
	if m.PreferSortedPointProbes(first, last, 16) {
		t.Fatal("expected dense frozen batch to keep iterator scan")
	}
}

func TestAppendOnlyGetUsesSortedRunsAfterOrderBreak(t *testing.T) {
	keyKinds := []struct {
		name    string
		makeKey func(v uint64) []byte
	}{
		{
			name: "non-8-byte",
			makeKey: func(v uint64) []byte {
				return []byte{byte('a' + v)}
			},
		},
		{
			name: "8-byte",
			makeKey: func(v uint64) []byte {
				k := make([]byte, 8)
				binary.BigEndian.PutUint64(k, v)
				return k
			},
		},
	}

	for _, kk := range keyKinds {
		kk := kk
		t.Run(kk.name, func(t *testing.T) {
			m := NewAppendOnlyWithCapacity(0)

			hi := kk.makeKey(2)
			lo := kk.makeKey(1)

			m.Set(hi, []byte("hi"))
			m.Set(lo, []byte("lo")) // force unordered

			m.mu.RLock()
			ordered := m.ordered
			dirty := m.latestDirty
			runCount := len(m.sortedRuns)
			latestSize := m.latest.len() + len(m.latest64)
			m.mu.RUnlock()
			if ordered {
				t.Fatalf("expected memtable to become unordered")
			}
			if dirty {
				t.Fatalf("expected sorted-run index to stay clean after order break")
			}
			if runCount != 2 {
				t.Fatalf("sorted run count after order break=%d want=2", runCount)
			}
			if latestSize != 0 {
				t.Fatalf("hash latest index size after order break=%d want=0", latestSize)
			}

			if got, del, ok := m.Get(lo); !ok || del || string(got) != "lo" {
				t.Fatalf("Get(lo) = (%q,%v,%v), want (lo,false,true)", string(got), del, ok)
			}

			m.Set(lo, []byte("lo2"))

			m.mu.RLock()
			dirty = m.latestDirty
			runCount = len(m.sortedRuns)
			latestSize = m.latest.len() + len(m.latest64)
			m.mu.RUnlock()
			if dirty {
				t.Fatalf("expected duplicate write to keep sorted-run index clean")
			}
			if runCount != 3 {
				t.Fatalf("sorted run count after duplicate write=%d want=3", runCount)
			}
			if latestSize != 0 {
				t.Fatalf("hash latest index size after duplicate write=%d want=0", latestSize)
			}
			if got, del, ok := m.Get(lo); !ok || del || string(got) != "lo2" {
				t.Fatalf("Get(lo after overwrite) = (%q,%v,%v), want (lo2,false,true)", string(got), del, ok)
			}

			m.Delete(lo)

			m.mu.RLock()
			dirty = m.latestDirty
			runCount = len(m.sortedRuns)
			latestSize = m.latest.len() + len(m.latest64)
			m.mu.RUnlock()
			if dirty {
				t.Fatalf("expected delete to keep sorted-run index clean")
			}
			if runCount != 4 {
				t.Fatalf("sorted run count after delete=%d want=4", runCount)
			}
			if latestSize != 0 {
				t.Fatalf("hash latest index size after delete=%d want=0", latestSize)
			}
			if got, del, ok := m.Get(lo); !ok || !del || got != nil {
				t.Fatalf("Get(lo after delete) = (%v,%v,%v), want (nil,true,true)", got, del, ok)
			}
		})
	}
}

func TestAppendOnlyGet_EmptyKey_IncrementalLatestIndex(t *testing.T) {
	m := NewAppendOnlyWithCapacity(0)

	// Force the memtable into the unordered path so it uses the sorted-run latest
	// index before adding a smaller empty-key run.
	m.Set([]byte("b"), []byte("1"))
	m.Set([]byte("a"), []byte("2"))

	// Trigger a point read against the sorted-run index before adding the empty key.
	if got, del, ok := m.Get([]byte("a")); !ok || del || string(got) != "2" {
		t.Fatalf("precondition Get(a) = (%q,%v,%v), want (2,false,true)", string(got), del, ok)
	}

	m.Set([]byte{}, []byte("empty"))

	if got, del, ok := m.Get([]byte{}); !ok || del || string(got) != "empty" {
		t.Fatalf("Get(empty key) = (%q,%v,%v), want (empty,false,true)", string(got), del, ok)
	}
	if got, ptr, flags, ok := m.GetEntry([]byte{}); !ok || string(got) != "empty" || ptr != (page.ValuePtr{}) || flags != node.FlagInline {
		t.Fatalf("GetEntry(empty key) = (%q,%+v,%d,%v), want (empty,zero,%d,true)", string(got), ptr, flags, ok, node.FlagInline)
	}
}

var appendOnlyGetBenchSink []byte
var appendOnlyGetBenchSinkBool bool

func benchmarkAppendOnlyOrderedGetMemtable(b *testing.B, count int) *AppendOnly {
	b.Helper()
	m := NewAppendOnlyWithCapacity(0)
	for i := 0; i < count; i++ {
		var key [8]byte
		binary.BigEndian.PutUint64(key[:], uint64(i))
		m.Set(key[:], []byte("v"))
	}
	if !m.ordered {
		b.Fatalf("expected ordered memtable for benchmark")
	}
	return m
}

func benchmarkAppendOnlyGetOrderedVsReverseScan(b *testing.B, count int) {
	ordered := benchmarkAppendOnlyOrderedGetMemtable(b, count)
	reverse := benchmarkAppendOnlyOrderedGetMemtable(b, count)
	reverse.mu.Lock()
	reverse.ordered = false
	reverse.latestDirty = true
	reverse.latest.clear()
	clear(reverse.latest64)
	reverse.mu.Unlock()

	var first [8]byte
	binary.BigEndian.PutUint64(first[:], 0)
	var miss [8]byte
	binary.BigEndian.PutUint64(miss[:], uint64(count+1))

	b.Run("ordered_hit_first", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			v, del, ok := ordered.Get(first[:])
			appendOnlyGetBenchSink = v
			appendOnlyGetBenchSinkBool = del || ok
		}
	})
	b.Run("reverse_scan_pattern_hit_first", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			v, del, ok := reverse.Get(first[:])
			appendOnlyGetBenchSink = v
			appendOnlyGetBenchSinkBool = del || ok
		}
	})
	b.Run("ordered_miss", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			v, del, ok := ordered.Get(miss[:])
			appendOnlyGetBenchSink = v
			appendOnlyGetBenchSinkBool = del || ok
		}
	})
	b.Run("reverse_scan_pattern_miss", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			v, del, ok := reverse.Get(miss[:])
			appendOnlyGetBenchSink = v
			appendOnlyGetBenchSinkBool = del || ok
		}
	})
}

func BenchmarkAppendOnlyGetOrderedVsReverseScan_10K(b *testing.B) {
	benchmarkAppendOnlyGetOrderedVsReverseScan(b, 10_000)
}

func BenchmarkAppendOnlyGetOrderedVsReverseScan_100K(b *testing.B) {
	benchmarkAppendOnlyGetOrderedVsReverseScan(b, 100_000)
}

func TestAppendOnlyIteratorUnorderedDoesNotBlockWriter(t *testing.T) {
	m := NewAppendOnlyWithCapacity(0)
	m.Set([]byte("k2"), []byte("v2"))
	m.Set([]byte("k1"), []byte("v1")) // force unordered path

	it := m.NewIterator(nil, nil)
	defer func() { _ = it.Close() }()

	done := make(chan struct{})
	go func() {
		m.Set([]byte("k3"), []byte("v3"))
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(500 * time.Millisecond):
		t.Fatalf("writer blocked while unordered iterator was open")
	}
}

func TestAppendOnlyApplyCopyEntryFuncAndHasAnySortedLiveFunc(t *testing.T) {
	m := NewAppendOnlyWithCapacity(0)
	if m.HasAnySortedLiveFunc(1, func(int) []byte { return []byte("a") }) {
		t.Fatal("empty table reported live key")
	}

	keys := [][]byte{[]byte("k01"), []byte("k02"), []byte("k03")}
	vals := [][]byte{[]byte("v01"), []byte("v02"), []byte("v03")}
	m.ApplyCopyEntryFunc(len(keys), func(i int) ([]byte, []byte, page.ValuePtr, byte) {
		return keys[i], vals[i], page.ValuePtr{}, node.FlagInline
	})
	// Mutate caller buffers to prove ApplyCopyEntryFunc copied both keys and values.
	keys[0][0] = 'x'
	vals[0][0] = 'x'
	if got, _, flags, ok := m.GetEntry([]byte("k01")); !ok || flags != node.FlagInline || !bytes.Equal(got, []byte("v01")) {
		t.Fatalf("k01 got=%q flags=%d ok=%t, want v01/inline/true", got, flags, ok)
	}

	// Strictly greater monotonic batch hits O(1) disjoint check.
	disjoint := [][]byte{[]byte("k04"), []byte("k05")}
	if m.HasAnySortedLiveFunc(len(disjoint), func(i int) []byte { return disjoint[i] }) {
		t.Fatal("disjoint strictly-greater batch reported live key")
	}

	// Overlapping batch detects live key.
	overlap := [][]byte{[]byte("k00"), []byte("k02"), []byte("k09")}
	if !m.HasAnySortedLiveFunc(len(overlap), func(i int) []byte { return overlap[i] }) {
		t.Fatal("overlapping batch missed live key k02")
	}

	// Tombstoned key must not count as live.
	m.Delete([]byte("k02"))
	onlyDeleted := [][]byte{[]byte("k02"), []byte("k09")}
	if m.HasAnySortedLiveFunc(len(onlyDeleted), func(i int) []byte { return onlyDeleted[i] }) {
		t.Fatal("tombstoned key k02 reported as live")
	}

	// Unordered writes (dirty latest map fallback) must still detect live keys.
	m.Set([]byte("k00"), []byte("v00"))
	if !m.HasAnySortedLiveFunc(2, func(i int) []byte { return [][]byte{[]byte("k00"), []byte("k99")}[i] }) {
		t.Fatal("unordered fallback missed live key k00")
	}
	if m.HasAnySortedLiveFunc(2, func(i int) []byte { return [][]byte{[]byte("k02"), []byte("k99")}[i] }) {
		t.Fatal("unordered fallback reported tombstoned/missing keys as live")
	}
}

func TestAppendOnlyApplyIndexedBatch(t *testing.T) {
	t.Run("trusted-sorted-ordered-and-order-break", func(t *testing.T) {
		m := NewAppendOnlyWithCapacity(0)
		entries := []batchpkg.Entry{
			{Type: batchpkg.OpPut, Key: []byte("varlen/a-01"), Value: []byte("va1"), Revision: 11},
			{Type: batchpkg.OpPut, Key: []byte("other-shard/skip"), Value: []byte("skip"), Revision: 12},
			{Type: batchpkg.OpPut, Key: []byte("varlen/b-02"), Value: []byte("vb2"), Revision: 13},
			{Type: batchpkg.OpPut, Key: []byte("varlen/c-03"), Value: []byte("vc3"), ValuePtr: page.ValuePtr{FileID: 7, Offset: 42, Length: 3}, IsPtr: true, Revision: 14},
			{Type: batchpkg.OpDelete, Key: []byte("varlen/d-04"), Revision: 15},
		}
		idxs := []int{0, 2, 3, 4}
		hashes := make([]uint64, len(entries))
		for i := range entries {
			hashes[i] = xxhash.Sum64(entries[i].Key)
		}

		// First sorted batch on empty table keeps m.ordered == true and borrows values.
		borrowed := m.ApplyIndexedBatch(entries, idxs, hashes, true, true, true, nil, false)
		if !borrowed {
			t.Fatal("expected borrowed=true for inline values with borrowValues=true")
		}
		if !m.ordered {
			t.Fatal("expected m.ordered=true after strictly sorted batch on empty table")
		}
		if !m.HasPointerEntries() {
			t.Fatal("expected HasPointerEntries=true after pointer entry")
		}

		// Verify skipped entry was not written.
		if _, _, _, found := m.GetEntry([]byte("other-shard/skip")); found {
			t.Fatal("unexpected skipped entry present in memtable")
		}
		// Verify inline, pointer (without inline value), tombstone, and revisions.
		val, _, flags, rev, ok := m.GetEntryWithRevision([]byte("varlen/a-01"))
		if !ok || flags != node.FlagInline || !bytes.Equal(val, []byte("va1")) || rev != 11 {
			t.Fatalf("a-01 = (%q, flags=%d, rev=%d, ok=%v)", val, flags, rev, ok)
		}
		val, ptr, flags, rev, ok := m.GetEntryWithRevision([]byte("varlen/c-03"))
		if !ok || flags != node.FlagPointer || val != nil || ptr != (page.ValuePtr{FileID: 7, Offset: 42, Length: 3}) || rev != 14 {
			t.Fatalf("c-03 = (%q, ptr=%+v, flags=%d, rev=%d, ok=%v)", val, ptr, flags, rev, ok)
		}
		_, _, flags, rev, ok = m.GetEntryWithRevision([]byte("varlen/d-04"))
		if !ok || flags&node.FlagTombstone == 0 || rev != 15 {
			t.Fatalf("d-04 = (flags=%d, rev=%d, ok=%v), want tombstone rev=15", flags, rev, ok)
		}

		// Second strictly greater sorted batch stays ordered.
		entries2 := []batchpkg.Entry{
			{Type: batchpkg.OpPut, Key: []byte("varlen/e-05"), Value: []byte("ve5"), Revision: 21},
			{Type: batchpkg.OpPut, Key: []byte("varlen/f-06"), Value: []byte("vf6"), ValuePtr: page.ValuePtr{FileID: 9, Offset: 100, Length: 3}, IsPtr: true, Revision: 22},
		}
		borrowed2 := m.ApplyIndexedBatch(entries2, []int{0, 1}, nil, false, true, false, nil, true)
		if borrowed2 {
			t.Fatal("expected borrowed=false when borrowValues=false")
		}
		if !m.ordered {
			t.Fatal("expected m.ordered=true after strictly greater sorted batch")
		}
		val, ptr, flags, rev, ok = m.GetEntryWithRevision([]byte("varlen/f-06"))
		if !ok || flags != node.FlagPointer || !bytes.Equal(val, []byte("vf6")) || ptr.FileID != 9 || rev != 22 {
			t.Fatalf("f-06 with storeInlinePtrValues=true = (%q, ptr=%+v, flags=%d, rev=%d, ok=%v)", val, ptr, flags, rev, ok)
		}

		// Overlapping batch breaks order and updates keys via sortedRuns/hash index.
		entries3 := []batchpkg.Entry{
			{Type: batchpkg.OpPut, Key: []byte("varlen/b-02"), Value: []byte("vb2-updated"), Revision: 31},
			{Type: batchpkg.OpDelete, Key: []byte("varlen/a-01"), Revision: 32},
		}
		hashes3 := []uint64{xxhash.Sum64(entries3[0].Key), xxhash.Sum64(entries3[1].Key)}
		m.ApplyIndexedBatch(entries3, []int{0, 1}, hashes3, true, true, false, nil, false)
		if m.ordered {
			t.Fatal("expected m.ordered=false after overlapping batch")
		}
		val, _, flags, rev, ok = m.GetEntryWithRevision([]byte("varlen/b-02"))
		if !ok || flags != node.FlagInline || !bytes.Equal(val, []byte("vb2-updated")) || rev != 31 {
			t.Fatalf("b-02 updated = (%q, flags=%d, rev=%d, ok=%v)", val, flags, rev, ok)
		}
		_, _, flags, rev, ok = m.GetEntryWithRevision([]byte("varlen/a-01"))
		if !ok || flags&node.FlagTombstone == 0 || rev != 32 {
			t.Fatalf("a-01 deleted = (flags=%d, rev=%d, ok=%v)", flags, rev, ok)
		}
	})

	t.Run("unsorted-hash-index-and-value-copier", func(t *testing.T) {
		m := NewAppendOnlyWithCapacity(0)
		// Force hash-index mode by exceeding appendOnlySortedRunMaxCount order breaks.
		for i := appendOnlySortedRunMaxCount + 10; i >= 0; i-- {
			k := []byte{byte('z'), byte(i >> 8), byte(i)}
			m.Set(k, []byte("seed"))
		}
		if m.ordered || len(m.sortedRuns) != 0 {
			t.Fatalf("expected hash-index mode (ordered=%v sortedRuns=%d)", m.ordered, len(m.sortedRuns))
		}

		srcVals := [][]byte{
			[]byte("copied-val-0"),
			[]byte("copied-val-1"),
			[]byte("copied-val-2"),
		}
		entries := []batchpkg.Entry{
			{Type: batchpkg.OpPut, Key: []byte("unsorted-key-ccc"), Value: srcVals[0], Revision: 101},
			{Type: batchpkg.OpPut, Key: []byte("unsorted-key-aaa"), Value: srcVals[1], Revision: 102},
			{Type: batchpkg.OpDelete, Key: []byte("unsorted-key-ccc"), Revision: 103},
			{Type: batchpkg.OpPut, Key: []byte("unsorted-key-bbb"), Value: srcVals[2], Revision: 104},
		}
		hashes := make([]uint64, len(entries))
		for i := range entries {
			hashes[i] = xxhash.Sum64(entries[i].Key)
		}
		var arena []byte
		copier := func(v []byte) []byte {
			start := len(arena)
			arena = append(arena, v...)
			return arena[start:len(arena):len(arena)]
		}
		borrowed := m.ApplyIndexedBatch(entries, []int{0, 1, 2, 3}, hashes, true, false, false, copier, false)
		if borrowed {
			t.Fatal("expected borrowed=false when using copyValue")
		}
		// Mutate caller buffers to prove copyValue isolated stored values.
		for i := range srcVals {
			srcVals[i][0] = 'X'
		}

		val, _, flags, rev, ok := m.GetEntryWithRevisionHash([]byte("unsorted-key-aaa"), hashes[1])
		if !ok || flags != node.FlagInline || !bytes.Equal(val, []byte("copied-val-1")) || rev != 102 {
			t.Fatalf("aaa = (%q, flags=%d, rev=%d, ok=%v)", val, flags, rev, ok)
		}
		val, _, flags, rev, ok = m.GetEntryWithRevisionHash([]byte("unsorted-key-bbb"), hashes[3])
		if !ok || flags != node.FlagInline || !bytes.Equal(val, []byte("copied-val-2")) || rev != 104 {
			t.Fatalf("bbb = (%q, flags=%d, rev=%d, ok=%v)", val, flags, rev, ok)
		}
		_, _, flags, rev, ok = m.GetEntryWithRevisionHash([]byte("unsorted-key-ccc"), hashes[2])
		if !ok || flags&node.FlagTombstone == 0 || rev != 103 {
			t.Fatalf("ccc = (flags=%d, rev=%d, ok=%v), want tombstone rev=103", flags, rev, ok)
		}
	})

	t.Run("borrow-false-on-delete-only", func(t *testing.T) {
		m := NewAppendOnlyWithCapacity(0)
		entries := []batchpkg.Entry{
			{Type: batchpkg.OpDelete, Key: []byte("del-1"), Revision: 1},
			{Type: batchpkg.OpDelete, Key: []byte("del-2"), Revision: 2},
		}
		if borrowed := m.ApplyIndexedBatch(entries, []int{0, 1}, nil, false, true, true, nil, false); borrowed {
			t.Fatal("expected borrowed=false when no non-empty values were written")
		}
	})
}
