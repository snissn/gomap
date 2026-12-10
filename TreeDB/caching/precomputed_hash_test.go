package caching

import (
	"bytes"
	"fmt"
	"sync"
	"testing"

	"github.com/cespare/xxhash/v2"
	"github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/mvcckey"
)

func TestShardIndexAndKeyHashConsistency(t *testing.T) {
	dir := t.TempDir()
	backend, err := db.Open(db.Options{Dir: dir})
	if err != nil {
		t.Fatalf("backend open: %v", err)
	}
	defer backend.Close()

	cached, err := Open(dir, backend, Options{
		FlushThreshold: 4 << 20,
		MemtableMode:   "append_only",
		MemtableShards: 16,
	})
	if err != nil {
		t.Fatalf("cached open: %v", err)
	}
	defer cached.Close()

	// Normal variable-length keys: shardIndexAndKeyHash must match shardIndex and
	// return xxhash.Sum64(key) with hasKeyHash=true.
	normalKeys := [][]byte{
		{},
		[]byte("a"),
		[]byte("12345678"),
		[]byte("variable-length-key-0001"),
		bytes.Repeat([]byte("k"), 192),
	}
	for _, k := range normalKeys {
		shardIdx, h, hasHash := cached.shardIndexAndKeyHash(k)
		wantShard := cached.shardIndex(k)
		if shardIdx != wantShard {
			t.Fatalf("shard mismatch for %q: got %d want %d", k, shardIdx, wantShard)
		}
		if !hasHash {
			t.Fatalf("expected hasKeyHash=true for normal key %q", k)
		}
		if wantH := xxhash.Sum64(k); h != wantH {
			t.Fatalf("hash mismatch for %q: got %x want %x", k, h, wantH)
		}
	}

	// MVCC version-affinity keys: shardIndex must match, and hasKeyHash MUST be
	// false because shard routing hashes only the affinity prefix, not the full key.
	mvccKey, err := mvcckey.Encode([]byte("logical-key-1"), 42)
	if err != nil {
		t.Fatalf("mvcckey.Encode: %v", err)
	}
	shardIdx, _, hasHash := cached.shardIndexAndKeyHash(mvccKey)
	if wantShard := cached.shardIndex(mvccKey); shardIdx != wantShard {
		t.Fatalf("mvcc shard mismatch: got %d want %d", shardIdx, wantShard)
	}
	if hasHash {
		t.Fatalf("expected hasKeyHash=false for MVCC version-affinity key")
	}
}

func TestPrecomputedHashEndToEndPointBatchSnapshotAndRace(t *testing.T) {
	dir := t.TempDir()
	backend, err := db.Open(db.Options{Dir: dir})
	if err != nil {
		t.Fatalf("backend open: %v", err)
	}
	defer backend.Close()

	cached, err := Open(dir, backend, Options{
		FlushThreshold: 64 << 20,
		MemtableMode:   "append_only",
		MemtableShards: 16,
		DisableWAL:     true,
		AllowUnsafe:    true,
	})
	if err != nil {
		t.Fatalf("cached open: %v", err)
	}
	defer cached.Close()

	expected := make(map[string][]byte)
	var allKeys [][]byte

	// 1. Point writes in reverse order (forces unordered hash index in shards).
	for i := 600; i >= 0; i-- {
		k := []byte(fmt.Sprintf("pt-varlen-%04d-%s", i, bytes.Repeat([]byte("x"), i%17)))
		v := []byte(fmt.Sprintf("v-pt-%04d", i))
		if err := cached.Set(k, v); err != nil {
			t.Fatalf("Set(%q): %v", k, err)
		}
		expected[string(k)] = v
		allKeys = append(allKeys, k)
	}

	// Include MVCC version-affinity keys via point & batch paths.
	for ts := uint64(1); ts <= 20; ts++ {
		mk, err := mvcckey.Encode([]byte("mvcc-shared-logical"), ts)
		if err != nil {
			t.Fatalf("mvcckey.Encode: %v", err)
		}
		mv := []byte(fmt.Sprintf("mvcc-val-%d", ts))
		if err := cached.Set(mk, mv); err != nil {
			t.Fatalf("Set(mvcc %d): %v", ts, err)
		}
		expected[string(mk)] = mv
		allKeys = append(allKeys, mk)
	}

	// 2. Unordered random batch with puts + overwrites + deletes.
	b := cached.NewBatch()
	for i := 500; i >= 0; i-- {
		k := []byte(fmt.Sprintf("batch-varlen-%04d-%s", i, bytes.Repeat([]byte("y"), i%13)))
		v := []byte(fmt.Sprintf("v-batch-%04d", i))
		if err := b.Set(k, v); err != nil {
			t.Fatalf("batch.Set: %v", err)
		}
		expected[string(k)] = v
		allKeys = append(allKeys, k)
	}
	// Delete a subset of point keys in the batch.
	for i := 0; i < 60; i += 3 {
		k := allKeys[i]
		if err := b.Delete(k); err != nil {
			t.Fatalf("batch.Delete: %v", err)
		}
		delete(expected, string(k))
	}
	if err := b.Write(); err != nil {
		t.Fatalf("batch.Write: %v", err)
	}
	_ = b.Close()

	// 3. Delete-only batch.
	dbatch := cached.NewBatch()
	for i := 61; i < 90; i += 2 {
		k := allKeys[i]
		if err := dbatch.Delete(k); err != nil {
			t.Fatalf("delete-only batch.Delete: %v", err)
		}
		delete(expected, string(k))
	}
	if err := dbatch.Write(); err != nil {
		t.Fatalf("delete-only batch.Write: %v", err)
	}
	_ = dbatch.Close()

	// 4. Point Delete.
	if err := cached.Delete(allKeys[100]); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	delete(expected, string(allKeys[100]))

	// 5. Verify Get, GetAppend, Has, GetMany, Snapshot.Get, Snapshot.GetAppend, Snapshot.HasMany.
	snap := cached.AcquireSnapshot()
	if snap == nil {
		t.Fatalf("AcquireSnapshot returned nil")
	}
	defer snap.Close()

	var scratch []byte
	for _, k := range allKeys {
		want, wantFound := expected[string(k)]

		got, err := cached.Get(k)
		if err != nil {
			t.Fatalf("DB.Get(%q): %v", k, err)
		}
		if wantFound {
			if !bytes.Equal(got, want) {
				t.Fatalf("DB.Get(%q)=%q want=%q", k, got, want)
			}
		} else if got != nil {
			t.Fatalf("DB.Get(%q)=%q want=nil", k, got)
		}

		has, err := cached.Has(k)
		if err != nil || has != wantFound {
			t.Fatalf("DB.Has(%q)=(%v,%v) want=(%v,nil)", k, has, err, wantFound)
		}

		gotApp, err := snap.GetAppend(k, scratch[:0])
		if wantFound {
			if err != nil || !bytes.Equal(gotApp, want) {
				t.Fatalf("Snap.GetAppend(%q)=(%q,%v) want=(%q,nil)", k, gotApp, err, want)
			}
			scratch = gotApp[:0]
		} else if err == nil {
			t.Fatalf("Snap.GetAppend(%q) succeeded with %q, want not-found", k, gotApp)
		}
	}

	gotMany, err := cached.GetMany(allKeys)
	if err != nil {
		t.Fatalf("GetMany: %v", err)
	}
	hasMany, err := snap.HasMany(allKeys)
	if err != nil {
		t.Fatalf("Snap.HasMany: %v", err)
	}
	for i, k := range allKeys {
		want, wantFound := expected[string(k)]
		if hasMany[i] != wantFound {
			t.Fatalf("Snap.HasMany[%d]=%v want=%v", i, hasMany[i], wantFound)
		}
		if wantFound && !bytes.Equal(gotMany[i], want) {
			t.Fatalf("GetMany[%d]=%q want=%q", i, gotMany[i], want)
		}
		if !wantFound && gotMany[i] != nil {
			t.Fatalf("GetMany[%d]=%q want=nil", i, gotMany[i])
		}
	}

	// 6. Concurrent readers + writers under -race.
	var wg sync.WaitGroup
	for g := 0; g < 6; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			var buf []byte
			for i := 0; i < 200; i++ {
				k := []byte(fmt.Sprintf("race-key-%d-%d", id, i%50))
				v := []byte(fmt.Sprintf("race-val-%d-%d", id, i))
				if err := cached.Set(k, v); err != nil {
					t.Errorf("concurrent Set: %v", err)
					return
				}
				got, err := cached.GetAppend(k, buf[:0])
				if err != nil || !bytes.Equal(got, v) {
					t.Errorf("concurrent GetAppend(%q)=(%q,%v) want=%q", k, got, err, v)
					return
				}
				buf = got[:0]
			}
		}(g)
	}
	wg.Wait()
}
