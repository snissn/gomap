package memtable

import (
	"bytes"
	"fmt"
	"math/rand"
	"reflect"
	"runtime"
	"sync"
	"testing"
	"unsafe"

	"github.com/cespare/xxhash/v2"
	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/page"
)

func assertTypePointerFree(t *testing.T, path string, typ reflect.Type) {
	t.Helper()
	switch typ.Kind() {
	case reflect.Bool,
		reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr,
		reflect.Float32, reflect.Float64, reflect.Complex64, reflect.Complex128:
		return
	case reflect.Array:
		assertTypePointerFree(t, path+"[]", typ.Elem())
		return
	case reflect.Struct:
		for i := 0; i < typ.NumField(); i++ {
			f := typ.Field(i)
			assertTypePointerFree(t, path+"."+f.Name, f.Type)
		}
		return
	default:
		t.Fatalf("%s has GC-scanned kind %v (type %v); must be 100%% pointer-free (noscan)", path, typ.Kind(), typ)
	}
}

func TestAppendOnlyEntryIsCompactAndPointerFree(t *testing.T) {
	const maxSize = 48
	if sz := unsafe.Sizeof(appendOnlyEntry{}); sz > maxSize {
		t.Fatalf("unsafe.Sizeof(appendOnlyEntry{}) = %d bytes, want <= %d", sz, maxSize)
	}
	assertTypePointerFree(t, "appendOnlyEntry", reflect.TypeOf(appendOnlyEntry{}))
}

func TestAppendOnlyHandleEquivalenceAllKeyValueShapes(t *testing.T) {
	type kvSpec struct {
		key   []byte
		val   []byte
		ptr   page.ValuePtr
		flags byte
		rev   page.EntryRevision
		mode  int // 0=copy, 1=borrow, 2=steal, 3=keyParts
		partA []byte
		partB []byte
	}

	var specs []kvSpec
	// Empty key and empty/nil values.
	specs = append(specs,
		kvSpec{key: []byte{}, val: []byte("empty-key-val"), flags: node.FlagInline, rev: 1, mode: 0},
		kvSpec{key: []byte("k-empty-val"), val: []byte{}, flags: node.FlagInline, rev: 2, mode: 0},
		kvSpec{key: []byte("k-nil-val"), val: nil, flags: node.FlagInline, rev: 3, mode: 1},
		kvSpec{key: []byte("k-tombstone"), val: nil, flags: node.FlagTombstone, rev: 4, mode: 0},
		kvSpec{key: []byte("k-ptr"), val: nil, ptr: page.ValuePtr{FileID: 9, Offset: 12345, Length: 77}, flags: node.FlagPointer, rev: 5, mode: 0},
		kvSpec{key: []byte("partA:partB"), val: nil, flags: node.FlagInline, rev: page.LegacyEntryRevision, mode: 3, partA: []byte("partA:"), partB: []byte("partB")},
		kvSpec{key: []byte("delPartA:delPartB"), val: nil, flags: node.FlagTombstone, rev: page.LegacyEntryRevision, mode: 3, partA: []byte("delPartA:"), partB: []byte("delPartB")},
	)

	// Variable-length keys across short, 8B, medium, wide, >1KiB, and >64KiB,
	// with small (arena-copied) and large (>512B, external) borrowed/stolen values.
	keyLens := []int{1, 3, 7, 8, 9, 16, 32, 128, 512, 1200, 70000}
	valLens := []int{0, 1, 16, 128, 512, 513, 2048}
	seq := uint64(10)
	for i := 0; i < appendOnlySortedRunMaxCount+80; i++ {
		kl := keyLens[i%len(keyLens)]
		vl := valLens[i%len(valLens)]
		k := make([]byte, kl)
		for j := range k {
			k[j] = byte('a' + (i+j)%26)
		}
		// Ensure uniqueness in reverse-ish order so hash fallback triggers.
		tag := fmt.Sprintf("%05d", 10000-i)
		copy(k, tag)
		var v []byte
		if vl > 0 {
			v = make([]byte, vl)
			for j := range v {
				v[j] = byte((i*31 + j) & 0xff)
			}
		}
		seq++
		specs = append(specs, kvSpec{
			key:   k,
			val:   v,
			flags: node.FlagInline,
			rev:   page.EntryRevision(seq),
			mode:  i % 3,
		})
	}

	m := NewAppendOnlyWithCapacity(64 << 10)
	expected := make(map[string]kvSpec, len(specs))
	for _, sp := range specs {
		kCopy := append([]byte(nil), sp.key...)
		vCopy := append([]byte(nil), sp.val...)
		switch sp.mode {
		case 0:
			m.SetEntryWithRevision(kCopy, vCopy, sp.ptr, sp.flags, sp.rev)
			// Mutate caller buffers to prove isolation on copy path.
			if len(kCopy) > 0 {
				kCopy[0] ^= 0xff
			}
			if len(vCopy) > 0 {
				vCopy[0] ^= 0xff
			}
		case 1:
			m.SetEntryBorrowValueWithRevisionHash(kCopy, vCopy, sp.ptr, sp.flags, sp.rev, xxhash.Sum64(kCopy))
			if len(kCopy) > 0 {
				kCopy[0] ^= 0xff
			}
		case 2:
			m.SetEntryStealWithRevisionHash(kCopy, vCopy, sp.ptr, sp.flags, sp.rev, xxhash.Sum64(kCopy))
		case 3:
			a := append([]byte(nil), sp.partA...)
			b := append([]byte(nil), sp.partB...)
			if sp.flags&node.FlagTombstone != 0 {
				m.DeleteKeyParts(a, b)
			} else {
				m.SetInlineNilKeyParts(a, b)
			}
			if len(a) > 0 {
				a[0] ^= 0xff
			}
			if len(b) > 0 {
				b[0] ^= 0xff
			}
		}
		expected[string(sp.key)] = sp
	}

	verifyAll := func(phase string) {
		t.Helper()
		for _, sp := range expected {
			gotVal, gotPtr, gotFlags, gotRev, found := m.GetEntryWithRevision(sp.key)
			if !found {
				t.Fatalf("%s: GetEntryWithRevision missing key len=%d", phase, len(sp.key))
			}
			if gotFlags != sp.flags || gotPtr != sp.ptr || gotRev != sp.rev {
				t.Fatalf("%s: meta mismatch flags=%d/%d ptr=%+v/%+v rev=%d/%d", phase, gotFlags, sp.flags, gotPtr, sp.ptr, gotRev, sp.rev)
			}
			if sp.flags&node.FlagTombstone != 0 || len(sp.val) == 0 {
				if gotVal != nil {
					t.Fatalf("%s: expected nil val for empty/tombstone, got len=%d", phase, len(gotVal))
				}
			} else if !bytes.Equal(gotVal, sp.val) {
				t.Fatalf("%s: val mismatch len=%d/%d", phase, len(gotVal), len(sp.val))
			}

			gv, gdel, gok := m.GetWithHash(sp.key, xxhash.Sum64(sp.key))
			if !gok || gdel != (sp.flags&node.FlagTombstone != 0) {
				t.Fatalf("%s: GetWithHash mismatch ok=%v del=%v", phase, gok, gdel)
			}
			if !gdel && len(sp.val) > 0 && !bytes.Equal(gv, sp.val) {
				t.Fatalf("%s: GetWithHash val mismatch", phase)
			}
		}

		// Forward iterator check.
		it := m.NewIterator(nil, nil)
		seen := 0
		var prev []byte
		for it.Valid() {
			k := append([]byte(nil), it.UnsafeKey()...)
			if seen > 0 && bytes.Compare(prev, k) >= 0 {
				_ = it.Close()
				t.Fatalf("%s: forward iterator out of order at %d", phase, seen)
			}
			prev = k
			sp, ok := expected[string(k)]
			if !ok {
				_ = it.Close()
				t.Fatalf("%s: unexpected key in iterator", phase)
			}
			iv, iptr, iflags, irev := it.(*appendOnlyIterator).UnsafeEntryWithRevision()
			if iflags != sp.flags || iptr != sp.ptr || irev != sp.rev {
				_ = it.Close()
				t.Fatalf("%s: iter meta mismatch", phase)
			}
			if len(sp.val) > 0 && sp.flags&node.FlagTombstone == 0 && !bytes.Equal(iv, sp.val) {
				_ = it.Close()
				t.Fatalf("%s: iter val mismatch", phase)
			}
			seen++
			it.Next()
		}
		if err := it.Close(); err != nil {
			t.Fatalf("%s: forward iter close: %v", phase, err)
		}
		if seen != len(expected) {
			t.Fatalf("%s: forward iter seen=%d want=%d", phase, seen, len(expected))
		}

		// Reverse iterator check.
		rit := m.NewReverseIterator(nil, nil)
		rseen := 0
		prev = nil
		for rit.Valid() {
			k := append([]byte(nil), rit.UnsafeKey()...)
			if rseen > 0 && bytes.Compare(prev, k) <= 0 {
				_ = rit.Close()
				t.Fatalf("%s: reverse iterator out of order at %d", phase, rseen)
			}
			prev = k
			rseen++
			rit.Next()
		}
		if err := rit.Close(); err != nil {
			t.Fatalf("%s: reverse iter close: %v", phase, err)
		}
		if rseen != len(expected) {
			t.Fatalf("%s: reverse iter seen=%d want=%d", phase, rseen, len(expected))
		}
	}

	verifyAll("mutable")

	// TrimEntryCapacity must preserve all entries and handles.
	m.TrimEntryCapacity(m.Len())
	verifyAll("after-trim")

	// Freeze and verify lock-free reads & shared-snapshot iterators.
	m.Freeze()
	verifyAll("frozen")

	// Reset must clear external slice tables and leave table reusable.
	m.Reset()
	m.mu.RLock()
	extKLen, extVLen := len(m.extKeys), len(m.extVals)
	m.mu.RUnlock()
	if extKLen != 0 || extVLen != 0 {
		t.Fatalf("Reset did not clear ext tables: extKeys=%d extVals=%d", extKLen, extVLen)
	}
	if m.Len() != 0 || m.Size() != 0 {
		t.Fatalf("Reset left len=%d size=%d", m.Len(), m.Size())
	}
	m.Set([]byte("post-reset-key"), []byte("post-reset-val"))
	if got, del, ok := m.Get([]byte("post-reset-key")); !ok || del || string(got) != "post-reset-val" {
		t.Fatalf("post-reset Get=(%q,%v,%v)", got, del, ok)
	}
}

func TestAppendOnlyReserveAdditionalEntriesPreSizesHashIndex(t *testing.T) {
	m := NewAppendOnlyWithCapacity(64 << 10)
	// Trigger transition from sortedRuns -> m.latest hash index with variable-length keys.
	const seedKeys = appendOnlySortedRunMaxCount + 32
	for i := 0; i < seedKeys; i++ {
		k := []byte(fmt.Sprintf("seed-varlen-%05d", seedKeys-i))
		m.Set(k, []byte("v"))
	}

	m.mu.RLock()
	if m.ordered || len(m.sortedRuns) != 0 || m.latest.len() == 0 {
		m.mu.RUnlock()
		t.Fatalf("expected active hash index after seed: ordered=%v runs=%d latest=%d", m.ordered, len(m.sortedRuns), m.latest.len())
	}
	capBefore := m.latest.cap()
	m.mu.RUnlock()

	// Reserve for a large batch of 25,000 additional keys; hash index must pre-size
	// up front so inserting all 25,000 keys triggers zero mid-batch rehashes.
	const batchN = 25000
	m.ReserveAdditionalEntries(batchN)

	m.mu.RLock()
	capAfterReserve := m.latest.cap()
	slotsPtrAfterReserve := &m.latest.slots[0]
	m.mu.RUnlock()
	if capAfterReserve <= capBefore {
		t.Fatalf("expected hash index cap to grow on reserve: before=%d after=%d", capBefore, capAfterReserve)
	}
	if wantMin := appendOnlyHashCapForEntries(seedKeys + batchN); capAfterReserve < wantMin {
		t.Fatalf("hash index cap after reserve=%d want >= %d", capAfterReserve, wantMin)
	}

	val := bytes.Repeat([]byte("v"), 64)
	for i := 0; i < batchN; i++ {
		k := []byte(fmt.Sprintf("batch-varlen-key-%06d", batchN-i))
		m.SetEntryBorrowValueWithRevisionHash(k, val, page.ValuePtr{}, node.FlagInline, page.EntryRevision(i+1), xxhash.Sum64(k))
	}

	m.mu.RLock()
	capAfterBatch := m.latest.cap()
	slotsPtrAfterBatch := &m.latest.slots[0]
	m.mu.RUnlock()
	if capAfterBatch != capAfterReserve || slotsPtrAfterBatch != slotsPtrAfterReserve {
		t.Fatalf("hash index rehashed mid-batch despite ReserveAdditionalEntries: cap %d->%d", capAfterReserve, capAfterBatch)
	}
}

func TestAppendOnlyConcurrentReadersWritersIteratorsRace(t *testing.T) {
	m := NewAppendOnlyWithCapacity(64 << 10)
	const writers = 2
	const readers = 4
	const opsPerWriter = 400

	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(id + 1)))
			for i := 0; i < opsPerWriter; i++ {
				k := []byte(fmt.Sprintf("w%d/k/%06d/%s", id, rng.Intn(500), bytes.Repeat([]byte("a"), i%17)))
				v := bytes.Repeat([]byte{byte(i)}, (i%700)+1)
				h := xxhash.Sum64(k)
				switch i % 4 {
				case 0:
					m.SetEntryWithRevisionHash(k, v, page.ValuePtr{}, node.FlagInline, page.EntryRevision(i+1), h)
				case 1:
					m.SetEntryBorrowValueWithRevisionHash(k, v, page.ValuePtr{}, node.FlagInline, page.EntryRevision(i+1), h)
				case 2:
					m.SetEntryStealWithRevisionHash(append([]byte(nil), k...), append([]byte(nil), v...), page.ValuePtr{}, node.FlagInline, page.EntryRevision(i+1), h)
				case 3:
					m.DeleteWithRevisionHash(k, page.EntryRevision(i+1), h)
				}
			}
		}(w)
	}
	for r := 0; r < readers; r++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(id + 100)))
			for i := 0; i < 150; i++ {
				k := []byte(fmt.Sprintf("w%d/k/%06d/", id%writers, rng.Intn(500)))
				_, _, _ = m.Get(k)
				_, _, _, _, _ = m.GetEntryWithRevisionHash(k, xxhash.Sum64(k))
				_, _, _, _, _, _ = m.SeekGE(k, nil)
				if i%15 == 0 {
					it := m.NewIterator(nil, nil)
					for steps := 0; steps < 25 && it.Valid(); steps++ {
						_ = it.UnsafeKey()
						_ = it.UnsafeValue()
						it.Next()
					}
					_ = it.Close()
				}
				if i%20 == 0 {
					rit := m.NewReverseIterator(nil, nil)
					for steps := 0; steps < 25 && rit.Valid(); steps++ {
						_ = rit.UnsafeKey()
						_ = rit.UnsafeValue()
						rit.Next()
					}
					_ = rit.Close()
				}
			}
		}(r)
	}
	wg.Wait()

	// Exercise mutable iterator lease blocking concurrent Reset under -race.
	it := m.NewIterator(nil, nil)
	done := make(chan struct{})
	go func() {
		m.Reset()
		close(done)
	}()
	for steps := 0; steps < 50 && it.Valid(); steps++ {
		_ = it.UnsafeKey()
		_ = it.UnsafeValue()
		it.Next()
	}
	_ = it.Close()
	<-done
}

func BenchmarkAppendOnlyBatchWriteVarlenMixed(b *testing.B) {
	const batchSize = 1000
	const entriesPerReset = 65536
	keys := make([][]byte, entriesPerReset)
	hashes := make([]uint64, entriesPerReset)
	rng := rand.New(rand.NewSource(12345))
	for i := range keys {
		kl := 12 + rng.Intn(36)
		k := make([]byte, kl)
		for j := range k {
			k[j] = byte('a' + rng.Intn(26))
		}
		keys[i] = k
		hashes[i] = xxhash.Sum64(k)
	}
	val := bytes.Repeat([]byte("x"), 128)
	m := NewAppendOnlyWithCapacity(16 << 20)

	b.ReportAllocs()
	b.ResetTimer()
	idx := 0
	for i := 0; i < b.N; i++ {
		if idx+batchSize > entriesPerReset {
			m.Reset()
			idx = 0
		}
		m.ReserveAdditionalEntries(batchSize)
		for j := 0; j < batchSize; j++ {
			pos := idx + j
			m.SetEntryBorrowValueWithRevisionHash(keys[pos], val, page.ValuePtr{}, node.FlagInline, page.EntryRevision(pos+1), hashes[pos])
		}
		idx += batchSize
	}
}

func BenchmarkAppendOnlyGCScanAfterVarlenLoad(b *testing.B) {
	const numEntries = 200000
	m := NewAppendOnlyWithCapacity(64 << 20)
	m.ReserveAdditionalEntries(numEntries)
	rng := rand.New(rand.NewSource(99))
	val := bytes.Repeat([]byte("v"), 128)
	var keyBuf [48]byte
	for i := 0; i < numEntries; i++ {
		n := 16 + rng.Intn(32)
		for j := 0; j < n; j++ {
			keyBuf[j] = byte('a' + rng.Intn(26))
		}
		k := keyBuf[:n]
		m.SetEntryBorrowValueWithRevisionHash(k, val, page.ValuePtr{}, node.FlagInline, page.EntryRevision(i+1), xxhash.Sum64(k))
	}
	m.Freeze()
	runtime.GC()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		runtime.GC()
	}
	runtime.KeepAlive(m)
}
