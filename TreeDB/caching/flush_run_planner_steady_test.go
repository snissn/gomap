package caching

import (
	"bytes"
	"errors"
	"fmt"
	"testing"

	"github.com/snissn/gomap/TreeDB/batch"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
)

func makeVarlenTestKey(kind int, seq int) []byte {
	switch kind % 3 {
	case 0:
		return []byte(fmt.Sprintf("k/%04d/%08d", seq/256, seq))
	case 1:
		return []byte(fmt.Sprintf("tenant:%03d/namespace:alpha/entity:%08d/suffix", seq%17, seq))
	default:
		return []byte(fmt.Sprintf("wide/%03d/seg/%05d/payload/item/%010d/end", seq/1000, seq/64, seq))
	}
}

func TestMergeCanonicalStableIteratorHeap_VarlenRunsAndShadowing(t *testing.T) {
	const numUnits = 6
	units := make([]flushUnit, numUnits)
	expected := make(map[string]string)

	// Mix disjoint sequential runs, interleaved variable-length keys,
	// overwrites (shadowing across newer memtables), and deletes.
	for u := 0; u < numUnits; u++ {
		m, err := memtable.NewWithCapacityMode(0, memtable.ModeAppendOnly)
		if err != nil {
			t.Fatalf("new memtable %d: %v", u, err)
		}
		// Disjoint sequential run for this unit (exercises cached secondKey run-drain).
		base := u * 200
		for i := 0; i < 150; i++ {
			k := makeVarlenTestKey(u, base+i)
			v := fmt.Sprintf("u%d-seq-%d", u, base+i)
			m.Set(k, []byte(v))
			expected[string(k)] = v
		}
		// Overlapping/shadowed variable-length keys across units.
		for i := 0; i < 40; i++ {
			k := []byte(fmt.Sprintf("overlap/key/%03d/varlen-%02d", i, i%7))
			if u == numUnits-1 && i%5 == 0 {
				m.Delete(k)
				delete(expected, string(k))
			} else {
				v := fmt.Sprintf("u%d-ov-%d", u, i)
				m.Set(k, []byte(v))
				expected[string(k)] = v
			}
		}
		units[u] = flushUnit{mem: m, memBytes: m.Size(), memLen: m.Len()}
	}

	sourcePointOps, sourceDeleteOps, err := countCanonicalStableIteratorUnits(units)
	if err != nil {
		t.Fatalf("countCanonicalStableIteratorUnits: %v", err)
	}
	runStats := &canonicalFlushRun{
		sourceMemtables: len(units),
		sourcePointOps:  sourcePointOps,
		deletePointOps:  sourceDeleteOps,
	}

	var prevKey []byte
	got := make(map[string]string)
	deletes := 0
	if err := mergeCanonicalStableIteratorUnits(units, runStats, func(entry batch.Entry) error {
		if prevKey != nil && bytes.Compare(prevKey, entry.Key) >= 0 {
			t.Fatalf("out-of-order key: prev=%q cur=%q", prevKey, entry.Key)
		}
		prevKey = append(prevKey[:0], entry.Key...)
		if entry.Type == batch.OpDelete {
			deletes++
			delete(got, string(entry.Key))
			return nil
		}
		got[string(entry.Key)] = string(entry.Value)
		return nil
	}); err != nil {
		t.Fatalf("mergeCanonicalStableIteratorUnits: %v", err)
	}

	if runStats.sourcePointOps != runStats.plannedPointOps+runStats.shadowedPointOps {
		t.Fatalf("conservation mismatch: source=%d planned=%d shadowed=%d", runStats.sourcePointOps, runStats.plannedPointOps, runStats.shadowedPointOps)
	}
	if runStats.shadowedPointOps == 0 {
		t.Fatalf("expected non-zero shadowedPointOps")
	}
	if deletes == 0 {
		t.Fatalf("expected non-zero deletes")
	}
	if len(got) != len(expected) {
		t.Fatalf("got %d live keys, want %d", len(got), len(expected))
	}
	for k, wantV := range expected {
		if gotV, ok := got[k]; !ok || gotV != wantV {
			t.Fatalf("key %q: got (%q, %t), want %q", k, gotV, ok, wantV)
		}
	}
}

func TestMergeCanonicalStableIteratorHeap_EmitError(t *testing.T) {
	units := make([]flushUnit, 3)
	for u := 0; u < 3; u++ {
		m, err := memtable.NewWithCapacityMode(0, memtable.ModeAppendOnly)
		if err != nil {
			t.Fatalf("new memtable: %v", err)
		}
		for i := 0; i < 20; i++ {
			k := makeVarlenTestKey(u, u*100+i)
			m.Set(k, []byte("val"))
		}
		units[u] = flushUnit{mem: m, memBytes: m.Size(), memLen: m.Len()}
	}
	sentinel := errors.New("emit boom")
	seen := 0
	err := mergeCanonicalStableIteratorUnits(units, &canonicalFlushRun{}, func(entry batch.Entry) error {
		seen++
		if seen == 7 {
			return sentinel
		}
		return nil
	})
	if !errors.Is(err, sentinel) {
		t.Fatalf("got err=%v, want %v", err, sentinel)
	}
}

func TestFlushCanonicalPointUnitsStableIteratorStreamed_PipelinedMultiChunk(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{
		Dir:                        dir,
		Durability:                 backenddb.DurabilityWALOffRelaxed,
		LeafPrefixCompression:      true,
		IndexColumnarLeaves:        true,
		IndexPackedValuePtr:        true,
		IndexInternalBaseDelta:     true,
		IndexOuterLeavesInValueLog: false,
	})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	defer func() { _ = backend.Close() }()

	db, err := Open(dir, backend, Options{
		DisableWAL:               true,
		AllowUnsafe:              true,
		FlushThreshold:           64 << 10,
		MemtableMode:             "append_only",
		FlushBackendMaxEntries:   256, // Force many chunks to exercise the producer/consumer pipeline.
		FlushBuildConcurrency:    4,
		FlushBacklogCoalescing:   true,
		ValueLogPointerThreshold: 512,
	})
	if err != nil {
		t.Fatalf("open caching db: %v", err)
	}

	const totalKeys = 4000
	expected := make(map[string]string, totalKeys)
	for i := 0; i < totalKeys; i++ {
		k := makeVarlenTestKey(i, i)
		v := fmt.Sprintf("val-%06d-payload-varlen", i)
		if err := db.Set(k, []byte(v)); err != nil {
			t.Fatalf("Set %d: %v", i, err)
		}
		expected[string(k)] = v
	}
	// Overwrite and delete a subset to exercise shadowing across memtables.
	for i := 0; i < totalKeys; i += 17 {
		k := makeVarlenTestKey(i, i)
		if i%34 == 0 {
			if err := db.Delete(k); err != nil {
				t.Fatalf("Delete %d: %v", i, err)
			}
			delete(expected, string(k))
		} else {
			v := fmt.Sprintf("val-updated-%06d", i)
			if err := db.Set(k, []byte(v)); err != nil {
				t.Fatalf("Set update %d: %v", i, err)
			}
			expected[string(k)] = v
		}
	}

	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	// Verify all keys directly from the backend B+Tree after checkpoint.
	for k, wantV := range expected {
		gotV, err := backend.Get([]byte(k))
		if err != nil {
			t.Fatalf("backend.Get(%q): %v", k, err)
		}
		if string(gotV) != wantV {
			t.Fatalf("backend.Get(%q) = %q, want %q", k, gotV, wantV)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func BenchmarkMergeCanonicalStableIteratorHeap_VarlenDisjoint(b *testing.B) {
	const numUnits = 16
	const keysPerUnit = 2048
	units := make([]flushUnit, numUnits)
	for u := 0; u < numUnits; u++ {
		m, err := memtable.NewWithCapacityMode(0, memtable.ModeAppendOnly)
		if err != nil {
			b.Fatalf("new memtable: %v", err)
		}
		base := u * keysPerUnit
		for i := 0; i < keysPerUnit; i++ {
			k := []byte(fmt.Sprintf("tenant/001/stream/%08d/item", base+i))
			m.Set(k, []byte("value-payload-128b-0123456789"))
		}
		units[u] = flushUnit{mem: m, memBytes: m.Size(), memLen: m.Len()}
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		out := &canonicalFlushRun{}
		if err := mergeCanonicalStableIteratorUnits(units, out, nil); err != nil {
			b.Fatal(err)
		}
	}
}
