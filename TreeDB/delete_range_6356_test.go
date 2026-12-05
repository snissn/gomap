package treedb

import (
	"slices"
	"testing"
)

func collectIteratorKeys6356(t *testing.T, it Iterator) []string {
	t.Helper()
	var keys []string
	for it.Valid() {
		keys = append(keys, string(it.Key()))
		it.Next()
	}
	if err := it.Error(); err != nil {
		_ = it.Close()
		t.Fatalf("iterator error: %v", err)
	}
	if err := it.Close(); err != nil {
		t.Fatalf("iterator close: %v", err)
	}
	return keys
}

func TestSkiplistDeleteRange_PublicRepro6356(t *testing.T) {
	dir := t.TempDir()
	openOpts := Options{
		Dir:                          dir,
		Durability:                   DurabilityWALOnRelaxed,
		CommandWAL:                   true,
		MemtableMode:                 "skiplist",
		BackgroundCheckpointInterval: -1,
	}

	db, err := Open(openOpts)
	if err != nil {
		t.Fatalf("Open 1: %v", err)
	}
	if err := db.SetSync([]byte("z/015"), []byte("v1")); err != nil {
		_ = db.Close()
		t.Fatalf("SetSync(z/015): %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close 1: %v", err)
	}

	db, err = Open(openOpts)
	if err != nil {
		t.Fatalf("Open 2: %v", err)
	}
	defer func() { _ = db.Close() }()

	if err := db.Set([]byte("k/01/006"), []byte("v2")); err != nil {
		t.Fatalf("Set(k/01/006): %v", err)
	}
	if err := db.DeleteRange(nil, nil); err != nil {
		t.Fatalf("DeleteRange(nil, nil): %v", err)
	}
	if err := db.Set([]byte("z/023"), []byte("v3")); err != nil {
		t.Fatalf("Set(z/023): %v", err)
	}

	want := []string{"z/023"}

	snap := db.AcquireSnapshot()
	defer func() { _ = snap.Close() }()

	it, err := snap.Iterator([]byte("z/015"), nil)
	if err != nil {
		t.Fatalf("snap.Iterator: %v", err)
	}
	if got := collectIteratorKeys6356(t, it); !slices.Equal(got, want) {
		t.Fatalf("snap.Iterator(z/015, nil) = %v, want %v", got, want)
	}

	rit, err := snap.ReverseIterator([]byte("z/015"), nil)
	if err != nil {
		t.Fatalf("snap.ReverseIterator: %v", err)
	}
	if got := collectIteratorKeys6356(t, rit); !slices.Equal(got, want) {
		t.Fatalf("snap.ReverseIterator(z/015, nil) = %v, want %v", got, want)
	}

	dbIt, err := db.Iterator([]byte("z/015"), nil)
	if err != nil {
		t.Fatalf("db.Iterator: %v", err)
	}
	if got := collectIteratorKeys6356(t, dbIt); !slices.Equal(got, want) {
		t.Fatalf("db.Iterator(z/015, nil) = %v, want %v", got, want)
	}

	dbRit, err := db.ReverseIterator([]byte("z/015"), nil)
	if err != nil {
		t.Fatalf("db.ReverseIterator: %v", err)
	}
	if got := collectIteratorKeys6356(t, dbRit); !slices.Equal(got, want) {
		t.Fatalf("db.ReverseIterator(z/015, nil) = %v, want %v", got, want)
	}
}
