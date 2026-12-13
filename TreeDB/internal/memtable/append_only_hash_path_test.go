package memtable

import (
	"bytes"
	"fmt"
	"sync"
	"testing"

	"github.com/cespare/xxhash/v2"
	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/page"
)

func TestAppendOnlyPrecomputedHashEquivalence(t *testing.T) {
	// Variable-length keys covering empty, short, 8-byte, medium, and long keys.
	var keys [][]byte
	keys = append(keys, []byte{})
	for i := 0; i < 400; i++ {
		switch i % 7 {
		case 0:
			keys = append(keys, []byte{byte(i)})
		case 1:
			keys = append(keys, []byte(fmt.Sprintf("k%d", i)))
		case 2:
			keys = append(keys, []byte(fmt.Sprintf("%08d", i)))
		case 3:
			keys = append(keys, []byte(fmt.Sprintf("varlen-key-%04d-suffix", i)))
		case 4:
			keys = append(keys, []byte(fmt.Sprintf("prefix/%03d/%s", i, bytes.Repeat([]byte("a"), 17+(i%23)))))
		case 5:
			keys = append(keys, bytes.Repeat([]byte{byte(i%251 + 1)}, 64+(i%19)))
		default:
			keys = append(keys, bytes.Repeat([]byte{byte('x')}, 300+(i%11)))
			keys[len(keys)-1][0] = byte(i >> 8)
			keys[len(keys)-1][1] = byte(i)
		}
	}

	// Write in reverse/interleaved order (> appendOnlySortedRunMaxCount) to force
	// transition from ordered -> sortedRuns -> unordered hash latest-index.
	mHashed := NewAppendOnlyWithCapacity(64 << 10)
	mUnhashed := NewAppendOnlyWithCapacity(64 << 10)

	for step := 0; step < len(keys); step++ {
		idx := (len(keys) - 1 - step)
		k := keys[idx]
		h := xxhash.Sum64(k)
		v := []byte(fmt.Sprintf("val-%d", idx))
		rev := page.EntryRevision(step + 1)
		switch step % 4 {
		case 0:
			mHashed.SetEntryWithRevisionHash(k, v, page.ValuePtr{}, node.FlagInline, rev, h)
			mUnhashed.SetEntryWithRevision(k, v, page.ValuePtr{}, node.FlagInline, rev)
		case 1:
			vBorrow := append([]byte(nil), v...)
			mHashed.SetEntryBorrowValueWithRevisionHash(k, vBorrow, page.ValuePtr{}, node.FlagInline, rev, h)
			mUnhashed.SetEntryBorrowValueWithRevision(k, vBorrow, page.ValuePtr{}, node.FlagInline, rev)
		case 2:
			kSteal := append([]byte(nil), k...)
			vSteal := append([]byte(nil), v...)
			mHashed.SetEntryStealWithRevisionHash(kSteal, vSteal, page.ValuePtr{}, node.FlagInline, rev, h)
			mUnhashed.SetEntryStealWithRevision(append([]byte(nil), k...), append([]byte(nil), v...), page.ValuePtr{}, node.FlagInline, rev)
		default:
			ptr := page.ValuePtr{FileID: uint32(step + 1), Offset: uint64(step * 16), Length: uint32(len(v))}
			mHashed.SetEntryWithRevisionHash(k, nil, ptr, node.FlagPointer, rev, h)
			mUnhashed.SetEntryWithRevision(k, nil, ptr, node.FlagPointer, rev)
		}
	}

	// Overwrite a subset and tombstone another subset (both hashed & unhashed).
	for i := 0; i < len(keys); i += 3 {
		k := keys[i]
		h := xxhash.Sum64(k)
		rev := page.EntryRevision(10000 + i)
		if i%6 == 0 {
			mHashed.DeleteWithRevisionHash(k, rev, h)
			mUnhashed.SetEntryWithRevision(k, nil, page.ValuePtr{}, node.FlagTombstone, rev)
		} else {
			newVal := []byte(fmt.Sprintf("overwritten-%d", i))
			mHashed.SetEntryWithRevisionHash(k, newVal, page.ValuePtr{}, node.FlagInline, rev, h)
			mUnhashed.SetEntryWithRevision(k, newVal, page.ValuePtr{}, node.FlagInline, rev)
		}
	}

	// DeleteStealWithRevisionHash on a few keys too.
	for i := 1; i < len(keys); i += 17 {
		k := keys[i]
		h := xxhash.Sum64(k)
		rev := page.EntryRevision(20000 + i)
		mHashed.DeleteStealWithRevisionHash(append([]byte(nil), k...), rev, h)
		mUnhashed.SetEntryStealWithRevision(append([]byte(nil), k...), nil, page.ValuePtr{}, node.FlagTombstone, rev)
	}

	assertEqualLookups := func(phase string) {
		t.Helper()
		for i, k := range keys {
			h := xxhash.Sum64(k)
			v1, p1, f1, r1, ok1 := mHashed.GetEntryWithRevisionHash(k, h)
			v2, p2, f2, r2, ok2 := mHashed.GetEntryWithRevision(k)
			v3, p3, f3, r3, ok3 := mUnhashed.GetEntryWithRevisionHash(k, h)
			v4, p4, f4, r4, ok4 := mUnhashed.GetEntryWithRevision(k)

			if ok1 != ok2 || ok1 != ok3 || ok1 != ok4 {
				t.Fatalf("%s key[%d]: found mismatch %v/%v/%v/%v", phase, i, ok1, ok2, ok3, ok4)
			}
			if !bytes.Equal(v1, v2) || !bytes.Equal(v1, v3) || !bytes.Equal(v1, v4) {
				t.Fatalf("%s key[%d]: val mismatch %q/%q/%q/%q", phase, i, v1, v2, v3, v4)
			}
			if p1 != p2 || p1 != p3 || p1 != p4 {
				t.Fatalf("%s key[%d]: ptr mismatch %+v/%+v/%+v/%+v", phase, i, p1, p2, p3, p4)
			}
			if f1 != f2 || f1 != f3 || f1 != f4 {
				t.Fatalf("%s key[%d]: flags mismatch %d/%d/%d/%d", phase, i, f1, f2, f3, f4)
			}
			if r1 != r2 || r1 != r3 || r1 != r4 {
				t.Fatalf("%s key[%d]: rev mismatch %d/%d/%d/%d", phase, i, r1, r2, r3, r4)
			}

			gv1, del1, gok1 := mHashed.GetWithHash(k, h)
			gv2, del2, gok2 := mUnhashed.Get(k)
			if gok1 != gok2 || del1 != del2 || !bytes.Equal(gv1, gv2) {
				t.Fatalf("%s key[%d]: GetWithHash mismatch (%q,%v,%v) vs (%q,%v,%v)", phase, i, gv1, del1, gok1, gv2, del2, gok2)
			}
		}

		// Missing keys.
		for _, missing := range [][]byte{[]byte("missing-1"), []byte("12345678"), bytes.Repeat([]byte("z"), 99)} {
			h := xxhash.Sum64(missing)
			if _, _, _, _, ok := mHashed.GetEntryWithRevisionHash(missing, h); ok {
				t.Fatalf("%s: expected miss for %q", phase, missing)
			}
			if _, _, ok := mHashed.GetWithHash(missing, h); ok {
				t.Fatalf("%s: expected GetWithHash miss for %q", phase, missing)
			}
		}
	}

	assertEqualLookups("mutable")

	// Freeze and verify concurrent lock-free frozen reads under -race.
	mHashed.Freeze()
	mUnhashed.Freeze()
	assertEqualLookups("frozen")

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := worker; i < len(keys); i += 8 {
				k := keys[i]
				h := xxhash.Sum64(k)
				v1, p1, f1, r1, ok1 := mHashed.GetEntryWithRevisionHash(k, h)
				v2, p2, f2, r2, ok2 := mUnhashed.GetEntryWithRevision(k)
				if ok1 != ok2 || f1 != f2 || p1 != p2 || r1 != r2 || !bytes.Equal(v1, v2) {
					t.Errorf("concurrent frozen mismatch for key[%d]", i)
					return
				}
			}
		}(g)
	}
	wg.Wait()
}

func TestAppendOnlyHashIndexCollisionsWithPrecomputedHash(t *testing.T) {
	// Force identical 64-bit hash values across distinct variable-length keys to
	// verify linear probing + full bytes.Equal disambiguation.
	const forcedHash = uint64(0xdeadbeefcafebabe)
	distinctKeys := [][]byte{
		{},
		[]byte("a"),
		[]byte("collision-key-alpha"),
		[]byte("collision-key-beta"),
		bytes.Repeat([]byte("c"), 128),
	}

	entries := make([]appendOnlyEntry, 0, len(distinctKeys)*2)
	extKeys := make([][]byte, 0, len(distinctKeys)*2)
	addExt := func(k []byte) int {
		pos := len(entries)
		var ent appendOnlyEntry
		if len(k) > 0 {
			extIdx := uint32(len(extKeys))
			extKeys = append(extKeys, k)
			ent.keyLoc = appendOnlyKeyLocExtBit | extIdx
			ent.keyLen = uint32(len(k))
		}
		entries = append(entries, ent)
		return pos
	}
	var idx appendOnlyHashIndex

	for i, k := range distinctKeys {
		pos := addExt(k)
		idx.setWithHash(entries, nil, extKeys, k, forcedHash, pos, len(distinctKeys))
		if pos != i {
			t.Fatalf("unexpected entry pos=%d want=%d", pos, i)
		}
	}
	if idx.len() != len(distinctKeys) {
		t.Fatalf("len=%d want=%d", idx.len(), len(distinctKeys))
	}

	for i, k := range distinctKeys {
		got, ok := idx.getWithHash(entries, nil, extKeys, k, forcedHash)
		if !ok || got != i {
			t.Fatalf("getWithHash(%q)=(%d,%v) want=(%d,true)", k, got, ok, i)
		}
	}

	// Overwrite an existing colliding key in place.
	overwriteKey := distinctKeys[2]
	newPos := addExt(overwriteKey)
	idx.setWithHash(entries, nil, extKeys, overwriteKey, forcedHash, newPos, len(distinctKeys))
	if idx.len() != len(distinctKeys) {
		t.Fatalf("after overwrite len=%d want=%d", idx.len(), len(distinctKeys))
	}
	if got, ok := idx.getWithHash(entries, nil, extKeys, overwriteKey, forcedHash); !ok || got != newPos {
		t.Fatalf("after overwrite getWithHash=(%d,%v) want=(%d,true)", got, ok, newPos)
	}

	// Lookup a non-existent key with the same colliding hash.
	if _, ok := idx.getWithHash(entries, nil, extKeys, []byte("absent-colliding-key"), forcedHash); ok {
		t.Fatalf("expected miss for absent colliding key")
	}
}
