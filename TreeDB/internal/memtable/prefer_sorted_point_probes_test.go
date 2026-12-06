package memtable

import (
	"encoding/binary"
	"testing"
)

func TestBTreePreferSortedPointProbes(t *testing.T) {
	m := NewBTree()
	var key [8]byte
	for i := uint64(0); i < 1000; i++ {
		binary.BigEndian.PutUint64(key[:], i)
		m.Set(key[:], []byte("v"))
	}

	if m.PreferSortedPointProbes(nil, nil, 0) {
		t.Fatal("expected zero refCount to return false")
	}
	var nilBT *BTree
	if nilBT.PreferSortedPointProbes(key[:], key[:], 1) {
		t.Fatal("expected nil BTree to return false")
	}

	binary.BigEndian.PutUint64(key[:], 10)
	first := append([]byte(nil), key[:]...)
	binary.BigEndian.PutUint64(key[:], 900)
	last := append([]byte(nil), key[:]...)
	if !m.PreferSortedPointProbes(first, last, 16) {
		t.Fatal("expected sparse BTree batch to prefer point probes")
	}
	if !m.PreferSortedPointProbes([]byte("n:00000001"), []byte("n:00009999"), 64) {
		t.Fatal("expected non-u64 small BTree batch to prefer point probes")
	}

	binary.BigEndian.PutUint64(key[:], 10)
	first = append(first[:0], key[:]...)
	binary.BigEndian.PutUint64(key[:], 40)
	last = append(last[:0], key[:]...)
	if m.PreferSortedPointProbes(first, last, 16) {
		t.Fatal("expected dense u64 BTree batch to keep iterator scan")
	}
}

func TestMutableAppendOnlyAndHashSortedPreferSortedPointProbes(t *testing.T) {
	ao := NewAppendOnlyWithCapacity(0)
	hs := NewHashSorted()
	var key [8]byte
	// Insert out of order so AppendOnly is unordered and mutable.
	for i := uint64(1000); i > 0; i-- {
		binary.BigEndian.PutUint64(key[:], i)
		ao.Set(key[:], []byte("v"))
		hs.Set(key[:], []byte("v"))
	}

	binary.BigEndian.PutUint64(key[:], 10)
	first := append([]byte(nil), key[:]...)
	binary.BigEndian.PutUint64(key[:], 900)
	last := append([]byte(nil), key[:]...)
	if !ao.PreferSortedPointProbes(first, last, 64) {
		t.Fatal("expected mutable unordered AppendOnly to prefer point probes")
	}
	if !hs.PreferSortedPointProbes(first, last, 64) {
		t.Fatal("expected mutable HashSorted to prefer point probes")
	}

	// Mutable ordered AppendOnly still keeps iterator scan for dense u64 spans,
	// while preferring point probes for sparse batches.
	orderedAO := NewAppendOnlyWithCapacity(0)
	for i := uint64(0); i < 1000; i++ {
		binary.BigEndian.PutUint64(key[:], i)
		orderedAO.Set(key[:], []byte("v"))
	}
	if !orderedAO.PreferSortedPointProbes(first, last, 16) {
		t.Fatal("expected mutable ordered AppendOnly sparse batch to prefer point probes")
	}
	binary.BigEndian.PutUint64(key[:], 10)
	denseFirst := append([]byte(nil), key[:]...)
	binary.BigEndian.PutUint64(key[:], 40)
	denseLast := append([]byte(nil), key[:]...)
	if orderedAO.PreferSortedPointProbes(denseFirst, denseLast, 16) {
		t.Fatal("expected mutable ordered AppendOnly dense batch to keep iterator scan")
	}
}
