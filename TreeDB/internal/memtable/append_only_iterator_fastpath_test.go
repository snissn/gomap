package memtable

import (
	"bytes"
	"fmt"
	"sync"
	"testing"

	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/page"
)

func collectIteratorKeys(t *testing.T, it interface {
	Valid() bool
	Next()
	Key() []byte
	IsDeleted() bool
	Close() error
}) ([]string, []bool) {
	t.Helper()
	var keys []string
	var deleted []bool
	for it.Valid() {
		keys = append(keys, string(it.Key()))
		deleted = append(deleted, it.IsDeleted())
		it.Next()
	}
	if err := it.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	return keys, deleted
}

func TestAppendOnly_NewIteratorIfNonEmpty_StatesAndBounds(t *testing.T) {
	cases := []struct {
		name      string
		ordered   bool
		freeze    bool
		prebuild  bool
		tombstone bool
	}{
		{name: "ordered_mutable", ordered: true, freeze: false},
		{name: "ordered_frozen", ordered: true, freeze: true},
		{name: "unordered_mutable", ordered: false, freeze: false},
		{name: "unordered_frozen_cold", ordered: false, freeze: true, prebuild: false},
		{name: "unordered_frozen_warm", ordered: false, freeze: true, prebuild: true},
		{name: "unordered_frozen_tombstone", ordered: false, freeze: true, prebuild: true, tombstone: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mt := NewAppendOnlyWithCapacity(64)
			if tc.ordered {
				mt.Set([]byte("k/0010"), []byte("v10"))
				mt.Set([]byte("k/0020"), []byte("v20"))
				mt.Set([]byte("k/0050"), []byte("v50"))
			} else {
				mt.Set([]byte("k/0050"), []byte("v50"))
				mt.Set([]byte("k/0010"), []byte("v10"))
				if tc.tombstone {
					mt.Delete([]byte("k/0020"))
				} else {
					mt.Set([]byte("k/0020"), []byte("v20"))
				}
			}
			if tc.freeze {
				mt.Freeze()
			}
			if tc.prebuild {
				it := mt.NewIterator(nil, nil)
				if err := it.Close(); err != nil {
					t.Fatalf("prebuild Close: %v", err)
				}
			}

			// Disjoint / empty / inverted bounds must return nil.
			emptyRanges := [][2][]byte{
				{[]byte("k/0000"), []byte("k/0010")},
				{[]byte("k/0021"), []byte("k/0050")},
				{[]byte("k/0051"), []byte("k/0099")},
				{[]byte("k/0020"), []byte("k/0020")},
				{[]byte("k/0030"), []byte("k/0010")},
			}
			for _, r := range emptyRanges {
				if it := mt.NewIteratorIfNonEmpty(r[0], r[1]); it != nil {
					_ = it.Close()
					t.Fatalf("forward [%q,%q): got non-nil iterator", r[0], r[1])
				}
				if it := mt.NewReverseIteratorIfNonEmpty(r[0], r[1]); it != nil {
					_ = it.Close()
					t.Fatalf("reverse [%q,%q): got non-nil iterator", r[0], r[1])
				}
			}

			// In-range forward scan (including tombstone-only range).
			fit := mt.NewIteratorIfNonEmpty([]byte("k/0015"), []byte("k/0030"))
			if fit == nil {
				t.Fatalf("forward [k/0015,k/0030): got nil, want k/0020")
			}
			fkeys, fdel := collectIteratorKeys(t, fit)
			if len(fkeys) != 1 || fkeys[0] != "k/0020" || fdel[0] != tc.tombstone {
				t.Fatalf("forward got keys=%v del=%v want [k/0020] del=[%v]", fkeys, fdel, tc.tombstone)
			}

			// In-range reverse scan.
			rit := mt.NewReverseIteratorIfNonEmpty([]byte("k/0010"), []byte("k/0050"))
			if rit == nil {
				t.Fatalf("reverse [k/0010,k/0050): got nil")
			}
			rkeys, rdel := collectIteratorKeys(t, rit)
			wantRev := []string{"k/0020", "k/0010"}
			if len(rkeys) != len(wantRev) || rkeys[0] != wantRev[0] || rkeys[1] != wantRev[1] || rdel[0] != tc.tombstone || rdel[1] {
				t.Fatalf("reverse got keys=%v del=%v want %v", rkeys, rdel, wantRev)
			}
		})
	}
}

func TestAppendOnly_NewIteratorIfNonEmpty_ZeroAllocs(t *testing.T) {
	mt := NewAppendOnlyWithCapacity(256)
	for i := 99; i >= 0; i-- {
		mt.Set([]byte(fmt.Sprintf("k/%04d", i*2)), []byte("val"))
	}
	mt.Freeze()

	emptyStart := []byte("k/0011")
	emptyEnd := []byte("k/0012")
	scanStart := []byte("k/0010")
	scanEnd := []byte("k/0030")

	// Warm up snapshot and iterator pool.
	for i := 0; i < 4; i++ {
		it := mt.NewIteratorIfNonEmpty(scanStart, scanEnd)
		if it == nil {
			t.Fatal("expected non-nil warm iterator")
		}
		for it.Valid() {
			_ = it.UnsafeKey()
			it.Next()
		}
		if err := it.Close(); err != nil {
			t.Fatal(err)
		}
	}

	emptyAllocs := testing.AllocsPerRun(100, func() {
		if it := mt.NewIteratorIfNonEmpty(emptyStart, emptyEnd); it != nil {
			_ = it.Close()
			t.Fatal("expected nil iterator for empty gap")
		}
	})
	if emptyAllocs != 0 {
		t.Fatalf("empty range NewIteratorIfNonEmpty allocated %.1f allocs/run, want 0", emptyAllocs)
	}

	nonEmptyAllocs := testing.AllocsPerRun(100, func() {
		it := mt.NewIteratorIfNonEmpty(scanStart, scanEnd)
		if it == nil {
			t.Fatal("expected non-nil iterator")
		}
		count := 0
		for it.Valid() {
			_ = it.UnsafeKey()
			it.Next()
			count++
		}
		if count != 10 {
			t.Fatalf("count=%d want=10", count)
		}
		if err := it.Close(); err != nil {
			t.Fatal(err)
		}
	})
	if nonEmptyAllocs != 0 {
		t.Fatalf("non-empty NewIteratorIfNonEmpty allocated %.1f allocs/run, want 0", nonEmptyAllocs)
	}

	revAllocs := testing.AllocsPerRun(100, func() {
		it := mt.NewReverseIteratorIfNonEmpty(scanStart, scanEnd)
		if it == nil {
			t.Fatal("expected non-nil reverse iterator")
		}
		count := 0
		for it.Valid() {
			_ = it.UnsafeKey()
			it.Next()
			count++
		}
		if count != 10 {
			t.Fatalf("reverse count=%d want=10", count)
		}
		if err := it.Close(); err != nil {
			t.Fatal(err)
		}
	})
	if revAllocs != 0 {
		t.Fatalf("non-empty NewReverseIteratorIfNonEmpty allocated %.1f allocs/run, want 0", revAllocs)
	}
}

func TestAppendOnly_HasPointerEntriesAndConcurrentIterators(t *testing.T) {
	mt := NewAppendOnlyWithCapacity(64)
	if mt.HasPointerEntries() {
		t.Fatalf("fresh table HasPointerEntries() = true, want false")
	}
	mt.Set([]byte("b"), []byte("inline"))
	mt.Set([]byte("a"), []byte("inline2"))
	if mt.HasPointerEntries() {
		t.Fatalf("inline-only table HasPointerEntries() = true, want false")
	}
	mt.SetEntry([]byte("c"), nil, page.ValuePtr{FileID: 1, Offset: 42, Length: 128}, node.FlagPointer)
	if !mt.HasPointerEntries() {
		t.Fatalf("pointer table HasPointerEntries() = false, want true")
	}
	mt.Freeze()

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				if id%2 == 0 {
					it := mt.NewIteratorIfNonEmpty([]byte("a"), []byte("d"))
					if it == nil {
						t.Errorf("expected non-nil forward iterator")
						return
					}
					var got []byte
					for it.Valid() {
						got = append(got, it.UnsafeKey()...)
						it.Next()
					}
					if err := it.Close(); err != nil {
						t.Errorf("forward close: %v", err)
					}
					if !bytes.Equal(got, []byte("abc")) {
						t.Errorf("forward keys=%q want %q", got, "abc")
					}
				} else {
					it := mt.NewReverseIteratorIfNonEmpty([]byte("a"), []byte("d"))
					if it == nil {
						t.Errorf("expected non-nil reverse iterator")
						return
					}
					var got []byte
					for it.Valid() {
						got = append(got, it.UnsafeKey()...)
						it.Next()
					}
					if err := it.Close(); err != nil {
						t.Errorf("reverse close: %v", err)
					}
					if !bytes.Equal(got, []byte("cba")) {
						t.Errorf("reverse keys=%q want %q", got, "cba")
					}
				}
			}
		}(g)
	}
	wg.Wait()

	mt.Reset()
	if mt.HasPointerEntries() {
		t.Fatalf("after Reset HasPointerEntries() = true, want false")
	}
}
