package caching

import (
	"bytes"
	"errors"
	"fmt"
	"sync"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/merging"
	"github.com/snissn/gomap/TreeDB/page"
)

func TestPrefixScanIterator_EquivalenceAndDoubleClose(t *testing.T) {
	backend := NewMockBackend()
	expected := make(map[string]string)
	for i := 0; i < 60; i++ {
		k := fmt.Sprintf("k/%04d", i)
		v := fmt.Sprintf("backend-%04d", i)
		backend.Set([]byte(k), []byte(v))
		expected[k] = v
	}

	db, err := Open(t.TempDir(), backend, Options{
		DisableWAL:     true,
		AllowUnsafe:    true,
		FlushThreshold: 1 << 30,
		MemtableShards: 1,
		MemtableMode:   "append_only",
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()

	// Layer 1 (older queued memtable): overwrite some keys and delete others.
	for i := 10; i < 30; i += 2 {
		k := fmt.Sprintf("k/%04d", i)
		v := fmt.Sprintf("mem1-%04d", i)
		if err := db.Set([]byte(k), []byte(v)); err != nil {
			t.Fatalf("set layer1: %v", err)
		}
		expected[k] = v
	}
	for i := 15; i < 25; i += 2 {
		k := fmt.Sprintf("k/%04d", i)
		if err := db.Delete([]byte(k)); err != nil {
			t.Fatalf("delete layer1: %v", err)
		}
		delete(expected, k)
	}
	db.mu.Lock()
	if err := db.rotateMemtableLocked(false); err != nil {
		db.mu.Unlock()
		t.Fatalf("rotate layer1: %v", err)
	}
	db.mu.Unlock()

	// Layer 2 (newer queued memtable): re-insert a deleted key, delete a live key,
	// and add keys outside the scan range so coarse min/max overlaps [k/0010, k/0045).
	if err := db.Set([]byte("k/0000"), []byte("low-sentinel")); err != nil {
		t.Fatal(err)
	}
	expected["k/0000"] = "low-sentinel"
	if err := db.Set([]byte("k/0099"), []byte("high-sentinel")); err != nil {
		t.Fatal(err)
	}
	expected["k/0099"] = "high-sentinel"
	if err := db.Set([]byte("k/0017"), []byte("revived-0017")); err != nil {
		t.Fatal(err)
	}
	expected["k/0017"] = "revived-0017"
	if err := db.Delete([]byte("k/0020")); err != nil {
		t.Fatal(err)
	}
	delete(expected, "k/0020")
	db.mu.Lock()
	if err := db.rotateMemtableLocked(false); err != nil {
		db.mu.Unlock()
		t.Fatalf("rotate layer2: %v", err)
	}
	db.mu.Unlock()

	// Layer 3 (disjoint-in-range memtable whose coarse range overlaps [k/0010, k/0045)).
	if err := db.Set([]byte("k/0001"), []byte("low-2")); err != nil {
		t.Fatal(err)
	}
	expected["k/0001"] = "low-2"
	if err := db.Set([]byte("k/0098"), []byte("high-2")); err != nil {
		t.Fatal(err)
	}
	expected["k/0098"] = "high-2"
	db.mu.Lock()
	if err := db.rotateMemtableLocked(false); err != nil {
		db.mu.Unlock()
		t.Fatalf("rotate layer3: %v", err)
	}
	db.mu.Unlock()

	start := []byte("k/0010")
	end := []byte("k/0045")

	var wantKeys []string
	for i := 10; i < 45; i++ {
		k := fmt.Sprintf("k/%04d", i)
		if _, ok := expected[k]; ok {
			wantKeys = append(wantKeys, k)
		}
	}

	// Forward scan + concurrent writes (snapshot isolation) + double Close.
	it, err := db.Iterator(start, end)
	if err != nil {
		t.Fatalf("Iterator: %v", err)
	}
	// Concurrent write after iterator creation must not appear in the scan.
	if err := db.Set([]byte("k/0012"), []byte("after-open")); err != nil {
		t.Fatalf("concurrent set: %v", err)
	}
	var gotKeys []string
	for it.Valid() {
		k := string(it.Key())
		v := string(it.Value())
		if wantV := expected[k]; v != wantV {
			t.Fatalf("forward key %q value=%q want=%q", k, v, wantV)
		}
		gotKeys = append(gotKeys, k)
		it.Next()
	}
	if err := it.Error(); err != nil {
		t.Fatalf("forward error: %v", err)
	}
	if len(gotKeys) != len(wantKeys) {
		t.Fatalf("forward len=%d want=%d (got=%v)", len(gotKeys), len(wantKeys), gotKeys)
	}
	for i := range wantKeys {
		if gotKeys[i] != wantKeys[i] {
			t.Fatalf("forward[%d]=%q want=%q", i, gotKeys[i], wantKeys[i])
		}
	}
	if err := it.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := it.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}

	// Update expected with the post-open write for the reverse scan check.
	expected["k/0012"] = "after-open"

	rit, err := db.ReverseIterator(start, end)
	if err != nil {
		t.Fatalf("ReverseIterator: %v", err)
	}
	var gotRev []string
	for rit.Valid() {
		k := string(rit.Key())
		v := string(rit.Value())
		if wantV := expected[k]; v != wantV {
			t.Fatalf("reverse key %q value=%q want=%q", k, v, wantV)
		}
		gotRev = append(gotRev, k)
		rit.Next()
	}
	if err := rit.Error(); err != nil {
		t.Fatalf("reverse error: %v", err)
	}
	if len(gotRev) != len(wantKeys) {
		t.Fatalf("reverse len=%d want=%d", len(gotRev), len(wantKeys))
	}
	for i := range wantKeys {
		want := wantKeys[len(wantKeys)-1-i]
		if gotRev[i] != want {
			t.Fatalf("reverse[%d]=%q want=%q", i, gotRev[i], want)
		}
	}
	// Concurrent Close must be race-free and idempotent.
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := rit.Close(); err != nil {
				t.Errorf("concurrent Close: %v", err)
			}
		}()
	}
	wg.Wait()
}

func TestPrefixScanIterator_EmptyInRangeMemtablesBypassMerge(t *testing.T) {
	backend, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("backend open: %v", err)
	}
	defer backend.Close()
	for i := 10; i < 20; i++ {
		if err := backend.Set([]byte(fmt.Sprintf("k/%04d", i)), []byte("backend")); err != nil {
			t.Fatalf("backend set: %v", err)
		}
	}

	db, err := Open(t.TempDir(), backend, Options{
		DisableWAL:     true,
		AllowUnsafe:    true,
		FlushThreshold: 1 << 30,
		MemtableShards: 1,
		MemtableMode:   "append_only",
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()

	// Create queued memtables whose coarse [min, max] spans [k/0000, k/0099]
	// (overlapping [k/0010, k/0020)), but with ZERO keys inside [k/0010, k/0020).
	for layer := 0; layer < 3; layer++ {
		if err := db.Set([]byte(fmt.Sprintf("k/%04d", layer)), []byte("low")); err != nil {
			t.Fatal(err)
		}
		if err := db.Set([]byte(fmt.Sprintf("k/%04d", 90+layer)), []byte("high")); err != nil {
			t.Fatal(err)
		}
		db.mu.Lock()
		if err := db.rotateMemtableLocked(false); err != nil {
			db.mu.Unlock()
			t.Fatal(err)
		}
		db.mu.Unlock()
	}

	for _, reverse := range []bool{false, true} {
		var it merging.Iterator
		if reverse {
			it, err = db.ReverseIterator([]byte("k/0010"), []byte("k/0020"))
		} else {
			it, err = db.Iterator([]byte("k/0010"), []byte("k/0020"))
		}
		if err != nil {
			t.Fatalf("reverse=%t iterator: %v", reverse, err)
		}
		tracked, ok := it.(*foregroundTrackedIterator)
		if !ok {
			_ = it.Close()
			t.Fatalf("expected *foregroundTrackedIterator, got %T", it)
		}
		if tracked.view != nil {
			_ = it.Close()
			t.Fatalf("reverse=%t: expected memtable view to be released immediately when no memtable has keys in range", reverse)
		}
		if _, isMerger := tracked.Iterator.(*merging.MergingIterator); isMerger {
			_ = it.Close()
			t.Fatalf("reverse=%t: expected direct backend iterator, got *merging.MergingIterator", reverse)
		}
		count := 0
		for it.Valid() {
			if !bytes.Equal(it.Value(), []byte("backend")) {
				_ = it.Close()
				t.Fatalf("unexpected value %q", it.Value())
			}
			count++
			it.Next()
		}
		if err := it.Error(); err != nil {
			_ = it.Close()
			t.Fatalf("iterator error: %v", err)
		}
		if count != 10 {
			_ = it.Close()
			t.Fatalf("reverse=%t count=%d want=10", reverse, count)
		}
		if err := it.Close(); err != nil {
			t.Fatalf("close: %v", err)
		}
	}
}

func TestPrefixScanIterator_AllocsPerRun(t *testing.T) {
	backend, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("backend open: %v", err)
	}
	defer backend.Close()
	for i := 0; i < 200; i++ {
		if err := backend.Set([]byte(fmt.Sprintf("prefix/%06d", i)), []byte("backend-val")); err != nil {
			t.Fatalf("backend set: %v", err)
		}
	}

	db, err := Open(t.TempDir(), backend, Options{
		DisableWAL:     true,
		AllowUnsafe:    true,
		FlushThreshold: 1 << 30,
		MemtableShards: 1,
		MemtableMode:   "append_only",
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()

	// Create 4 queued immutable memtables overlapping the scan range.
	for layer := 0; layer < 4; layer++ {
		for i := layer; i < 200; i += 10 {
			if err := db.Set([]byte(fmt.Sprintf("prefix/%06d", i)), []byte("mem-val")); err != nil {
				t.Fatal(err)
			}
		}
		db.mu.Lock()
		if err := db.rotateMemtableLocked(false); err != nil {
			db.mu.Unlock()
			t.Fatal(err)
		}
		db.mu.Unlock()
	}

	start := []byte("prefix/000050")
	end := []byte("prefix/000150")

	// Warm up pools.
	for i := 0; i < 4; i++ {
		it, err := db.Iterator(start, end)
		if err != nil {
			t.Fatal(err)
		}
		for it.Valid() {
			_ = it.Key()
			it.Next()
		}
		if err := it.Close(); err != nil {
			t.Fatal(err)
		}
	}

	allocs := testing.AllocsPerRun(100, func() {
		it, err := db.Iterator(start, end)
		if err != nil {
			t.Fatalf("Iterator: %v", err)
		}
		count := 0
		for it.Valid() {
			_ = it.Key()
			it.Next()
			count++
		}
		if count != 100 {
			t.Fatalf("count=%d want=100", count)
		}
		if err := it.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	})
	// Steady-state Prefix Scan with 4 queued memtables + real backend tree
	// avoids per-memtable AppendOnly iterator and valueLogIterator allocations
	// while keeping outer iterator handles unpooled for double-Close safety
	// (~3-5 allocs per 100-key scan, vs ~40+ before). Under -race, sync.Pool
	// intentionally drops ~25% of Put calls, making AllocsPerRun non-deterministic.
	if !testRaceEnabled && allocs > 6 {
		t.Fatalf("Prefix Scan with 4 queued memtables allocated %.1f allocs/run (want <= 6)", allocs)
	}
}

func TestPrefixScanIterator_PointerAndTombstoneMemtableEquivalence(t *testing.T) {
	backend, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("backend open: %v", err)
	}
	defer backend.Close()
	for i := 0; i < 40; i++ {
		if err := backend.Set([]byte(fmt.Sprintf("p/%04d", i)), []byte(fmt.Sprintf("be-%04d", i))); err != nil {
			t.Fatalf("backend set: %v", err)
		}
	}

	db, err := Open(t.TempDir(), backend, Options{
		DisableWAL:               true,
		AllowUnsafe:              true,
		FlushThreshold:           1 << 30,
		MemtableShards:           1,
		MemtableMode:             "append_only",
		ValueLogPointerThreshold: 1,
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()

	// Layer 1: pointer-backed values in range (forces ValueLog pointer resolution).
	bigVal := string(bytes.Repeat([]byte("V"), 64))
	if err := db.Set([]byte("p/0012"), []byte(bigVal)); err != nil {
		t.Fatal(err)
	}
	if err := db.Set([]byte("p/0015"), []byte(bigVal+"2")); err != nil {
		t.Fatal(err)
	}
	db.mu.Lock()
	if err := db.rotateMemtableLocked(false); err != nil {
		db.mu.Unlock()
		t.Fatal(err)
	}
	db.mu.Unlock()

	// Layer 2: tombstone-only entry inside [p/0010, p/0020) shadowing layer 1 & backend.
	if err := db.Delete([]byte("p/0012")); err != nil {
		t.Fatal(err)
	}
	if err := db.Delete([]byte("p/0018")); err != nil {
		t.Fatal(err)
	}
	db.mu.Lock()
	if err := db.rotateMemtableLocked(false); err != nil {
		db.mu.Unlock()
		t.Fatal(err)
	}
	db.mu.Unlock()

	want := make(map[string]string)
	var wantOrder []string
	for i := 10; i < 20; i++ {
		k := fmt.Sprintf("p/%04d", i)
		if i == 12 || i == 18 {
			continue
		}
		v := fmt.Sprintf("be-%04d", i)
		if i == 15 {
			v = bigVal + "2"
		}
		want[k] = v
		wantOrder = append(wantOrder, k)
	}

	for _, reverse := range []bool{false, true} {
		var it merging.Iterator
		if reverse {
			it, err = db.ReverseIterator([]byte("p/0010"), []byte("p/0020"))
		} else {
			it, err = db.Iterator([]byte("p/0010"), []byte("p/0020"))
		}
		if err != nil {
			t.Fatalf("reverse=%t iterator: %v", reverse, err)
		}
		var got []string
		for it.Valid() {
			k := string(it.Key())
			v := string(it.Value())
			if wantV, ok := want[k]; !ok || v != wantV {
				_ = it.Close()
				t.Fatalf("reverse=%t key %q val=%q want=%q (present=%t)", reverse, k, v, wantV, ok)
			}
			got = append(got, k)
			it.Next()
		}
		if err := it.Error(); err != nil {
			_ = it.Close()
			t.Fatalf("reverse=%t error: %v", reverse, err)
		}
		if err := it.Close(); err != nil {
			t.Fatalf("reverse=%t close: %v", reverse, err)
		}
		if err := it.Close(); err != nil {
			t.Fatalf("reverse=%t second close: %v", reverse, err)
		}
		if len(got) != len(wantOrder) {
			t.Fatalf("reverse=%t len=%d want=%d", reverse, len(got), len(wantOrder))
		}
		for i := range wantOrder {
			exp := wantOrder[i]
			if reverse {
				exp = wantOrder[len(wantOrder)-1-i]
			}
			if got[i] != exp {
				t.Fatalf("reverse=%t got[%d]=%q want=%q", reverse, i, got[i], exp)
			}
		}
	}
}

type stubErrorUnsafeIterator struct {
	err error
}

func (s *stubErrorUnsafeIterator) Valid() bool         { return false }
func (s *stubErrorUnsafeIterator) Next()               {}
func (s *stubErrorUnsafeIterator) Seek([]byte)         {}
func (s *stubErrorUnsafeIterator) UnsafeKey() []byte   { return nil }
func (s *stubErrorUnsafeIterator) UnsafeValue() []byte { return nil }
func (s *stubErrorUnsafeIterator) UnsafeEntry() ([]byte, page.ValuePtr, byte) {
	return nil, page.ValuePtr{}, 0
}
func (s *stubErrorUnsafeIterator) Key() []byte                 { return nil }
func (s *stubErrorUnsafeIterator) Value() []byte               { return nil }
func (s *stubErrorUnsafeIterator) KeyCopy(dst []byte) []byte   { return dst[:0] }
func (s *stubErrorUnsafeIterator) ValueCopy(dst []byte) []byte { return dst[:0] }
func (s *stubErrorUnsafeIterator) IsDeleted() bool             { return false }
func (s *stubErrorUnsafeIterator) Error() error                { return s.err }
func (s *stubErrorUnsafeIterator) Close() error                { return nil }
func (s *stubErrorUnsafeIterator) Domain() ([]byte, []byte)    { return nil, nil }

func TestSingleSourceAndValueLogIterator_ErrorAfterClose(t *testing.T) {
	wantErr := errors.New("boom")

	single := newSingleSourceIterator(&stubErrorUnsafeIterator{err: wantErr}, nil, nil, false)
	if err := single.Close(); err != nil {
		t.Fatalf("single Close: %v", err)
	}
	if err := single.Error(); !errors.Is(err, wantErr) {
		t.Fatalf("single Error after Close = %v, want %v", err, wantErr)
	}
	if err := single.Close(); err != nil {
		t.Fatalf("single second Close: %v", err)
	}
	if err := single.Error(); !errors.Is(err, wantErr) {
		t.Fatalf("single Error after second Close = %v, want %v", err, wantErr)
	}

	vlog := newValueLogIterator(&stubErrorUnsafeIterator{err: wantErr}, func([]byte, page.ValuePtr) ([]byte, error) {
		return nil, nil
	})
	if err := vlog.Close(); err != nil {
		t.Fatalf("vlog Close: %v", err)
	}
	if vlog.Valid() {
		t.Fatalf("vlog Valid after Close = true, want false")
	}
	if err := vlog.Error(); !errors.Is(err, wantErr) {
		t.Fatalf("vlog Error after Close = %v, want %v", err, wantErr)
	}
	if err := vlog.Close(); err != nil {
		t.Fatalf("vlog second Close: %v", err)
	}
	if err := vlog.Error(); !errors.Is(err, wantErr) {
		t.Fatalf("vlog Error after second Close = %v, want %v", err, wantErr)
	}
}

func BenchmarkPrefixScan_QueuedMemtables(b *testing.B) {
	backend, err := backenddb.Open(backenddb.Options{Dir: b.TempDir()})
	if err != nil {
		b.Fatal(err)
	}
	defer backend.Close()
	for i := 0; i < 500; i++ {
		if err := backend.Set([]byte(fmt.Sprintf("prefix/%06d", i)), []byte("backend-val")); err != nil {
			b.Fatal(err)
		}
	}
	db, err := Open(b.TempDir(), backend, Options{
		DisableWAL:     true,
		AllowUnsafe:    true,
		FlushThreshold: 1 << 30,
		MemtableShards: 1,
		MemtableMode:   "append_only",
	})
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()

	for layer := 0; layer < 4; layer++ {
		for i := layer; i < 500; i += 8 {
			if err := db.Set([]byte(fmt.Sprintf("prefix/%06d", i)), []byte("mem-val")); err != nil {
				b.Fatal(err)
			}
		}
		db.mu.Lock()
		if err := db.rotateMemtableLocked(false); err != nil {
			db.mu.Unlock()
			b.Fatal(err)
		}
		db.mu.Unlock()
	}

	start := []byte("prefix/000100")
	end := []byte("prefix/000200")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		it, err := db.Iterator(start, end)
		if err != nil {
			b.Fatal(err)
		}
		for it.Valid() {
			_ = it.Key()
			it.Next()
		}
		if err := it.Close(); err != nil {
			b.Fatal(err)
		}
	}
}
