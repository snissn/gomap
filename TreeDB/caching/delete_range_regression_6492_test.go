package caching

import (
	"bytes"
	"fmt"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
)

func TestBatchDeleteRangeWithLargePtrValueAndCommandWALMaterializedRID(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir, NewMockBackend(), Options{
		AllowUnsafe:              true,
		DisableWAL:               true,
		MemtableMode:             "btree",
		MemtableShards:           2,
		FlushThreshold:           1 << 20,
		ValueLogPointerThreshold: 32,
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()

	largeVal := bytes.Repeat([]byte("v"), 128)
	b := db.NewBatchWithSize(4)
	defer b.Close()

	// Seed 3 entries where index 2 is a large value recorded in b.ptrValueIdxs,
	// then follow with a DeleteRange that covers those keys so materialization
	// shrinks len(b.entries) below idx=2.
	if err := b.Set([]byte("k00"), []byte("a")); err != nil {
		t.Fatalf("set k00: %v", err)
	}
	if err := b.Set([]byte("k01"), []byte("b")); err != nil {
		t.Fatalf("set k01: %v", err)
	}
	if err := b.Set([]byte("k02"), largeVal); err != nil {
		t.Fatalf("set k02: %v", err)
	}
	if err := b.DeleteRange([]byte("k00"), []byte("k05")); err != nil {
		t.Fatalf("delete range: %v", err)
	}
	if len(b.ptrValueIdxs) == 0 {
		t.Fatal("expected large Set to record ptrValueIdxs before DeleteRange materialization")
	}

	b.commandWALMaterializedRID = true
	b.commandWALAppend = func() error { return nil }
	if err := b.Write(); err != nil {
		t.Fatalf("Write with DeleteRange + ptrValueIdxs + commandWALMaterializedRID failed: %v", err)
	}

	for _, k := range []string{"k00", "k01", "k02"} {
		got, err := db.Get([]byte(k))
		if err != nil {
			t.Fatalf("Get(%s): %v", k, err)
		}
		if got != nil {
			t.Fatalf("Get(%s) = %q, want nil (deleted by DeleteRange)", k, got)
		}
	}
}

func TestDeleteRangeDisableJournalScansBackendWhenBackendRangeUnknown(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	defer backend.Close()
	db, err := Open(dir, backend, Options{
		AllowUnsafe:    true,
		DisableWAL:     true,
		MemtableMode:   "btree",
		MemtableShards: 2,
		FlushThreshold: 1 << 20,
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()

	// Write and flush keys into the backend, then run a full-range DeleteRange
	// that invalidates db.backendRangeKnown = false.
	for i := 0; i < 8; i++ {
		if err := db.Set([]byte(fmt.Sprintf("a/%02d", i)), []byte("v1")); err != nil {
			t.Fatalf("Set initial: %v", err)
		}
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint 1: %v", err)
	}
	if err := db.DeleteRange([]byte("a/00"), []byte("a/99")); err != nil {
		t.Fatalf("DeleteRange 1: %v", err)
	}

	// Write a second wave of keys and flush them to the backend while
	// db.backendRangeKnown remains false, plus one live in-memory key outside
	// the delete range so DeleteRange takes the non-coversInMemory scan path.
	for i := 0; i < 8; i++ {
		if err := db.Set([]byte(fmt.Sprintf("w/%02d", i)), []byte("v2")); err != nil {
			t.Fatalf("Set wave 2: %v", err)
		}
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint 2: %v", err)
	}
	if err := db.Set([]byte("z/keep"), []byte("live")); err != nil {
		t.Fatalf("Set keep: %v", err)
	}

	// DeleteRange [w/02, w/06) must scan the backend even though
	// db.backendRangeKnown is false.
	if err := db.DeleteRange([]byte("w/02"), []byte("w/06")); err != nil {
		t.Fatalf("DeleteRange 2: %v", err)
	}

	it, err := db.Iterator([]byte("w/00"), []byte("w/99"))
	if err != nil {
		t.Fatalf("Iterator: %v", err)
	}
	defer it.Close()
	var got []string
	for ; it.Valid(); it.Next() {
		got = append(got, string(it.Key()))
	}
	if err := it.Error(); err != nil {
		t.Fatalf("Iterator error: %v", err)
	}
	want := []string{"w/00", "w/01", "w/06", "w/07"}
	if len(got) != len(want) {
		t.Fatalf("keys after DeleteRange = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("key[%d] = %q, want %q (all=%v)", i, got[i], want[i], got)
		}
	}
}
