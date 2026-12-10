//go:build !windows

package main

import (
	"bytes"
	"slices"
	"testing"

	"github.com/snissn/gomap/kvstore"
)

func yogadbBenchSaveFlags(t *testing.T) {
	t.Helper()
	origNoSync := *yogaDBNoSync
	origCacheMB := *yogaDBCacheMB
	origDefer := *yogaDBDeferAllowReads
	t.Cleanup(func() {
		*yogaDBNoSync = origNoSync
		*yogaDBCacheMB = origCacheMB
		*yogaDBDeferAllowReads = origDefer
	})
}

func yogadbBenchOpen(t *testing.T, dir string, noSync, deferAllowReads bool) *YogaDBWrapper {
	t.Helper()
	yogadbBenchSaveFlags(t)
	*yogaDBNoSync = noSync
	*yogaDBCacheMB = 16
	*yogaDBDeferAllowReads = deferAllowReads

	db, err := NewYogaDB(dir)
	if err != nil {
		t.Fatalf("NewYogaDB: %v", err)
	}
	w, ok := db.(*YogaDBWrapper)
	if !ok {
		t.Fatalf("NewYogaDB returned %T, want *YogaDBWrapper", db)
	}
	t.Cleanup(func() {
		if err := w.Close(); err != nil {
			t.Errorf("YogaDB Close: %v", err)
		}
	})
	return w
}

func yogadbBenchCollectIter(t *testing.T, it kvstore.Iterator) (keys []string, vals map[string][]byte) {
	t.Helper()
	defer func() {
		if err := it.Close(); err != nil {
			t.Errorf("iterator Close: %v", err)
		}
		// Second Close must be a safe no-op (must not double-unlock roTx).
		if err := it.Close(); err != nil {
			t.Errorf("second iterator Close: %v", err)
		}
	}()
	vals = make(map[string][]byte)
	for ; it.Valid(); it.Next() {
		k := string(it.KeyCopy(nil))
		v := it.ValueCopy(nil)
		keys = append(keys, k)
		vals[k] = v
	}
	if err := it.Error(); err != nil {
		t.Fatalf("iterator Error: %v", err)
	}
	return keys, vals
}

func TestYogaDBHiddenRegistration(t *testing.T) {
	if _, err := GetDBFactory("yogadb"); err != nil {
		t.Fatalf("GetDBFactory(yogadb): %v", err)
	}
	allDBs := resolveDBs("all", "")
	if slices.Contains(allDBs, "yogadb") {
		t.Fatalf("yogadb must not be in default 'all' DB set: %v", allDBs)
	}
	explicit := resolveDBs("treedb,pebble,yogadb", "")
	if !slices.Contains(explicit, "yogadb") {
		t.Fatalf("explicit -dbs list missing yogadb: %v", explicit)
	}
}

func TestYogaDBCRUDAndSyncer(t *testing.T) {
	for _, noSync := range []bool{false, true} {
		name := "sync"
		if noSync {
			name = "nosync"
		}
		t.Run(name, func(t *testing.T) {
			w := yogadbBenchOpen(t, t.TempDir(), noSync, false)
			if w.Name() != "YogaDB" {
				t.Fatalf("Name() = %q, want YogaDB", w.Name())
			}
			if got := w.RangeDeleteMode(); got != kvstore.RangeDeleteModeNative {
				t.Fatalf("RangeDeleteMode() = %q, want %q", got, kvstore.RangeDeleteModeNative)
			}

			// Missing key -> (nil, nil)
			got, err := w.Get([]byte("missing"))
			if err != nil || got != nil {
				t.Fatalf("Get(missing) = (%q, %v), want (nil, nil)", got, err)
			}

			// Inline value, empty value, and large VLOG (>64B) value.
			inlineVal := []byte("small-value")
			emptyVal := []byte{}
			largeVal := bytes.Repeat([]byte("L"), 512)

			if err := w.Set([]byte("k-inline"), inlineVal); err != nil {
				t.Fatalf("Set inline: %v", err)
			}
			if err := w.Set([]byte("k-empty"), emptyVal); err != nil {
				t.Fatalf("Set empty: %v", err)
			}
			if err := w.SetSync([]byte("k-large"), largeVal); err != nil {
				t.Fatalf("SetSync large: %v", err)
			}

			if v, err := w.Get([]byte("k-inline")); err != nil || !bytes.Equal(v, inlineVal) {
				t.Fatalf("Get(k-inline) = (%q, %v), want %q", v, err, inlineVal)
			}
			if v, err := w.Get([]byte("k-empty")); err != nil || v == nil || len(v) != 0 {
				t.Fatalf("Get(k-empty) = (%#v, %v), want empty non-nil slice", v, err)
			}
			if v, err := w.Get([]byte("k-large")); err != nil || !bytes.Equal(v, largeVal) {
				t.Fatalf("Get(k-large) len=%d err=%v, want len=%d", len(v), err, len(largeVal))
			}

			if err := w.Delete([]byte("k-inline")); err != nil {
				t.Fatalf("Delete: %v", err)
			}
			if v, err := w.Get([]byte("k-inline")); err != nil || v != nil {
				t.Fatalf("Get after Delete = (%q, %v), want (nil, nil)", v, err)
			}

			if err := w.DeleteSync([]byte("k-large")); err != nil {
				t.Fatalf("DeleteSync: %v", err)
			}
			if v, err := w.Get([]byte("k-large")); err != nil || v != nil {
				t.Fatalf("Get after DeleteSync = (%q, %v), want (nil, nil)", v, err)
			}
		})
	}
}

func TestYogaDBBatchAndCommitSync(t *testing.T) {
	for _, noSync := range []bool{false, true} {
		name := "sync"
		if noSync {
			name = "nosync"
		}
		t.Run(name, func(t *testing.T) {
			w := yogadbBenchOpen(t, t.TempDir(), noSync, false)

			b, err := w.NewBatch()
			if err != nil {
				t.Fatalf("NewBatch: %v", err)
			}
			defer func() { _ = b.Close() }()

			largeVal := bytes.Repeat([]byte("B"), 256)
			if err := b.Set([]byte("b1"), []byte("v1")); err != nil {
				t.Fatalf("batch Set b1: %v", err)
			}
			if err := b.Set([]byte("b2"), largeVal); err != nil {
				t.Fatalf("batch Set b2: %v", err)
			}
			if err := b.Set([]byte("b3"), []byte("v3")); err != nil {
				t.Fatalf("batch Set b3: %v", err)
			}
			if err := b.Commit(); err != nil {
				t.Fatalf("batch Commit: %v", err)
			}

			// CommitSync must succeed even when noSync=true (OmitMemWalFsync).
			if err := b.Delete([]byte("b3")); err != nil {
				t.Fatalf("batch Delete b3: %v", err)
			}
			if err := b.Set([]byte("b4"), []byte("v4")); err != nil {
				t.Fatalf("batch Set b4: %v", err)
			}
			if err := b.CommitSync(); err != nil {
				t.Fatalf("batch CommitSync: %v", err)
			}

			if v, err := w.Get([]byte("b1")); err != nil || !bytes.Equal(v, []byte("v1")) {
				t.Fatalf("Get(b1) = (%q, %v)", v, err)
			}
			if v, err := w.Get([]byte("b2")); err != nil || !bytes.Equal(v, largeVal) {
				t.Fatalf("Get(b2) len=%d err=%v", len(v), err)
			}
			if v, err := w.Get([]byte("b3")); err != nil || v != nil {
				t.Fatalf("Get(b3) = (%q, %v), want nil", v, err)
			}
			if v, err := w.Get([]byte("b4")); err != nil || !bytes.Equal(v, []byte("v4")) {
				t.Fatalf("Get(b4) = (%q, %v)", v, err)
			}
		})
	}
}

func TestYogaDBIteratorsInlineAndLargeValues(t *testing.T) {
	w := yogadbBenchOpen(t, t.TempDir(), false, false)

	wantVals := map[string][]byte{
		"a": []byte("small-a"),
		"b": bytes.Repeat([]byte("B"), 128),
		"c": []byte("small-c"),
		"d": bytes.Repeat([]byte("D"), 1024),
		"e": []byte("small-e"),
	}
	for k, v := range wantVals {
		if err := w.Set([]byte(k), v); err != nil {
			t.Fatalf("Set(%q): %v", k, err)
		}
	}

	// Forward unbounded
	it, err := w.Iterator(nil, nil)
	if err != nil {
		t.Fatalf("Iterator(nil, nil): %v", err)
	}
	gotKeys, gotVals := yogadbBenchCollectIter(t, it)
	if !slices.Equal(gotKeys, []string{"a", "b", "c", "d", "e"}) {
		t.Fatalf("forward unbounded keys = %v", gotKeys)
	}
	for k, want := range wantVals {
		if !bytes.Equal(gotVals[k], want) {
			t.Fatalf("forward val[%q] len=%d, want len=%d", k, len(gotVals[k]), len(want))
		}
	}

	// Forward half-open [b, e)
	it, err = w.Iterator([]byte("b"), []byte("e"))
	if err != nil {
		t.Fatalf("Iterator(b, e): %v", err)
	}
	gotKeys, gotVals = yogadbBenchCollectIter(t, it)
	if !slices.Equal(gotKeys, []string{"b", "c", "d"}) {
		t.Fatalf("forward [b,e) keys = %v, want [b c d]", gotKeys)
	}
	for _, k := range gotKeys {
		if !bytes.Equal(gotVals[k], wantVals[k]) {
			t.Fatalf("forward [b,e) val[%q] mismatch", k)
		}
	}

	// Reverse unbounded
	it, err = w.ReverseIterator(nil, nil)
	if err != nil {
		t.Fatalf("ReverseIterator(nil, nil): %v", err)
	}
	gotKeys, gotVals = yogadbBenchCollectIter(t, it)
	if !slices.Equal(gotKeys, []string{"e", "d", "c", "b", "a"}) {
		t.Fatalf("reverse unbounded keys = %v", gotKeys)
	}
	for k, want := range wantVals {
		if !bytes.Equal(gotVals[k], want) {
			t.Fatalf("reverse val[%q] len=%d, want len=%d", k, len(gotVals[k]), len(want))
		}
	}

	// Reverse half-open [b, e) -> d, c, b
	it, err = w.ReverseIterator([]byte("b"), []byte("e"))
	if err != nil {
		t.Fatalf("ReverseIterator(b, e): %v", err)
	}
	gotKeys, _ = yogadbBenchCollectIter(t, it)
	if !slices.Equal(gotKeys, []string{"d", "c", "b"}) {
		t.Fatalf("reverse [b,e) keys = %v, want [d c b]", gotKeys)
	}

	// Reverse upper bound past last key: [c, z) -> e, d, c
	it, err = w.ReverseIterator([]byte("c"), []byte("z"))
	if err != nil {
		t.Fatalf("ReverseIterator(c, z): %v", err)
	}
	gotKeys, _ = yogadbBenchCollectIter(t, it)
	if !slices.Equal(gotKeys, []string{"e", "d", "c"}) {
		t.Fatalf("reverse [c,z) keys = %v, want [e d c]", gotKeys)
	}

	// Empty ranges: end=[]byte{}, start==end, start>end
	emptyCases := [][2][]byte{
		{nil, {}},
		{[]byte("c"), []byte("c")},
		{[]byte("d"), []byte("b")},
	}
	for _, tc := range emptyCases {
		fit, err := w.Iterator(tc[0], tc[1])
		if err != nil {
			t.Fatalf("Iterator(%q,%q): %v", tc[0], tc[1], err)
		}
		if ks, _ := yogadbBenchCollectIter(t, fit); len(ks) != 0 {
			t.Fatalf("forward empty range (%q,%q) yielded %v", tc[0], tc[1], ks)
		}
		rit, err := w.ReverseIterator(tc[0], tc[1])
		if err != nil {
			t.Fatalf("ReverseIterator(%q,%q): %v", tc[0], tc[1], err)
		}
		if ks, _ := yogadbBenchCollectIter(t, rit); len(ks) != 0 {
			t.Fatalf("reverse empty range (%q,%q) yielded %v", tc[0], tc[1], ks)
		}
	}
}

func TestYogaDBBatchDeleteRange(t *testing.T) {
	w := yogadbBenchOpen(t, t.TempDir(), false, false)

	for _, kv := range []struct {
		k string
		v []byte
	}{
		{"a", []byte("va")},
		{"b", bytes.Repeat([]byte("B"), 200)}, // VLOG large value
		{"c", []byte("vc")},
		{"d", bytes.Repeat([]byte("D"), 300)}, // VLOG large value
		{"e", []byte("ve")},
	} {
		if err := w.Set([]byte(kv.k), kv.v); err != nil {
			t.Fatalf("Set(%q): %v", kv.k, err)
		}
	}

	// Reject mixing point ops and DeleteRange in one batch.
	mixed1, err := w.NewBatch()
	if err != nil {
		t.Fatalf("NewBatch: %v", err)
	}
	defer func() { _ = mixed1.Close() }()
	if err := mixed1.Set([]byte("x"), []byte("1")); err != nil {
		t.Fatalf("mixed1 Set: %v", err)
	}
	if err := mixed1.(kvstore.BatchRangeDeleter).DeleteRange([]byte("a"), []byte("b")); err == nil {
		t.Fatalf("DeleteRange after Set should fail closed")
	}

	mixed2, err := w.NewBatch()
	if err != nil {
		t.Fatalf("NewBatch: %v", err)
	}
	defer func() { _ = mixed2.Close() }()
	if err := mixed2.(kvstore.BatchRangeDeleter).DeleteRange([]byte("a"), []byte("b")); err != nil {
		t.Fatalf("mixed2 DeleteRange: %v", err)
	}
	if err := mixed2.Set([]byte("x"), []byte("1")); err == nil {
		t.Fatalf("Set after DeleteRange should fail closed")
	}
	if err := mixed2.Delete([]byte("x")); err == nil {
		t.Fatalf("Delete after DeleteRange should fail closed")
	}

	// Empty end bound []byte{} must be a no-op, not a full wipe.
	noopBatch, err := w.NewBatch()
	if err != nil {
		t.Fatalf("NewBatch: %v", err)
	}
	defer func() { _ = noopBatch.Close() }()
	if err := noopBatch.(kvstore.BatchRangeDeleter).DeleteRange(nil, []byte{}); err != nil {
		t.Fatalf("DeleteRange(nil, empty): %v", err)
	}
	if err := noopBatch.Commit(); err != nil {
		t.Fatalf("noop Commit: %v", err)
	}

	// Delete half-open [b, e): removes b, c, d (both inline and VLOG) and preserves a, e.
	delBatch, err := w.NewBatch()
	if err != nil {
		t.Fatalf("NewBatch: %v", err)
	}
	defer func() { _ = delBatch.Close() }()
	if err := delBatch.(kvstore.BatchRangeDeleter).DeleteRange([]byte("b"), []byte("e")); err != nil {
		t.Fatalf("DeleteRange(b, e): %v", err)
	}
	if err := delBatch.Commit(); err != nil {
		t.Fatalf("delBatch Commit: %v", err)
	}

	it, err := w.Iterator(nil, nil)
	if err != nil {
		t.Fatalf("Iterator: %v", err)
	}
	gotKeys, _ := yogadbBenchCollectIter(t, it)
	if !slices.Equal(gotKeys, []string{"a", "e"}) {
		t.Fatalf("keys after DeleteRange([b,e)) = %v, want [a e]", gotKeys)
	}
}

func TestYogaDBCheckpointAndReopen(t *testing.T) {
	dir := t.TempDir()
	yogadbBenchSaveFlags(t)
	*yogaDBNoSync = true
	*yogaDBCacheMB = 16
	*yogaDBDeferAllowReads = false

	db, err := NewYogaDB(dir)
	if err != nil {
		t.Fatalf("NewYogaDB: %v", err)
	}
	w := db.(*YogaDBWrapper)
	largeVal := bytes.Repeat([]byte("P"), 512)
	if err := w.Set([]byte("k1"), []byte("v1")); err != nil {
		t.Fatalf("Set k1: %v", err)
	}
	if err := w.Set([]byte("k2"), largeVal); err != nil {
		t.Fatalf("Set k2: %v", err)
	}
	if err := w.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := NewYogaDB(dir)
	if err != nil {
		t.Fatalf("reopen NewYogaDB: %v", err)
	}
	defer func() { _ = reopened.Close() }()

	if v, err := reopened.Get([]byte("k1")); err != nil || !bytes.Equal(v, []byte("v1")) {
		t.Fatalf("reopened Get(k1) = (%q, %v)", v, err)
	}
	if v, err := reopened.Get([]byte("k2")); err != nil || !bytes.Equal(v, largeVal) {
		t.Fatalf("reopened Get(k2) len=%d err=%v", len(v), err)
	}
}

func TestYogaDBDeferAllowReads(t *testing.T) {
	w := yogadbBenchOpen(t, t.TempDir(), true, true)

	// Batch loading works before AllowReads.
	b, err := w.NewBatch()
	if err != nil {
		t.Fatalf("NewBatch: %v", err)
	}
	defer func() { _ = b.Close() }()
	if err := b.Set([]byte("k1"), []byte("v1")); err != nil {
		t.Fatalf("batch Set: %v", err)
	}
	if err := b.Commit(); err != nil {
		t.Fatalf("batch Commit: %v", err)
	}

	// First read lazily calls AllowReads() instead of panicking.
	v, err := w.Get([]byte("k1"))
	if err != nil || !bytes.Equal(v, []byte("v1")) {
		t.Fatalf("Get(k1) after deferred AllowReads = (%q, %v)", v, err)
	}
}

func TestProfileYogaDBNoSyncPropagation(t *testing.T) {
	yogadbBenchSaveFlags(t)

	cases := []struct {
		name     string
		profile  string
		explicit map[string]bool
		initial  bool
		want     bool
	}{
		{name: "fast", profile: "fast", explicit: map[string]bool{}, initial: false, want: true},
		{name: "wal_on_fast", profile: "wal_on_fast", explicit: map[string]bool{}, initial: false, want: true},
		{name: "bench_unsafe", profile: "bench_unsafe", explicit: map[string]bool{}, initial: false, want: true},
		{name: "durable", profile: "durable", explicit: map[string]bool{}, initial: true, want: false},
		{name: "balanced_preserves_default", profile: "balanced", explicit: map[string]bool{}, initial: false, want: false},
		{name: "fast_respects_explicit_override", profile: "fast", explicit: map[string]bool{"yogadb-nosync": true}, initial: false, want: false},
		{name: "durable_respects_explicit_override", profile: "durable", explicit: map[string]bool{"yogadb-nosync": true}, initial: true, want: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			*yogaDBNoSync = tc.initial
			if err := applyProfile(tc.profile, tc.explicit); err != nil {
				t.Fatalf("applyProfile(%q): %v", tc.profile, err)
			}
			if *yogaDBNoSync != tc.want {
				t.Fatalf("profile %q: yogaDBNoSync=%t, want %t", tc.profile, *yogaDBNoSync, tc.want)
			}
		})
	}
}
