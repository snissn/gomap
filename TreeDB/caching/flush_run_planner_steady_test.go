package caching

import (
	"bytes"
	"errors"
	"fmt"
	"reflect"
	"testing"

	"github.com/snissn/gomap/TreeDB/batch"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/page"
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

func TestCountAndMergeCanonicalStableIteratorUnits_ParallelUnsortedAppendOnly(t *testing.T) {
	const numUnits = 12
	units := make([]flushUnit, numUnits)
	for u := 0; u < numUnits; u++ {
		m := memtable.NewAppendOnlyWithEntryCapacity(512)
		// Insert keys in pseudo-random unsorted order across variable lengths,
		// mixing inline values, tombstones, pointers, overwrites, and revisions.
		for i := 0; i < 300; i++ {
			seq := (i*73 + u*19) % 400
			k := makeVarlenTestKey(u+i, seq)
			rev := page.EntryRevision(u*1000 + i + 1)
			switch (u + i) % 11 {
			case 0:
				m.SetEntryWithRevision(k, nil, page.ValuePtr{}, node.FlagTombstone, rev)
			case 1:
				ptr := page.ValuePtr{
					FileID: page.ValueLogFileID(uint32(u + 1)),
					Offset: uint64(i * 64),
					Length: 48,
				}
				m.SetEntryWithRevision(k, nil, ptr, node.FlagPointer, rev)
			default:
				v := []byte(fmt.Sprintf("u%02d-i%04d-seq%04d", u, i, seq))
				m.SetEntryWithRevision(k, v, page.ValuePtr{}, node.FlagInline, rev)
			}
		}
		m.Freeze()
		units[u] = flushUnit{mem: m, memBytes: m.Size(), memLen: m.Len()}
	}

	sourcePointOps, sourceDeleteOps, err := countCanonicalStableIteratorUnits(units)
	if err != nil {
		t.Fatalf("countCanonicalStableIteratorUnits: %v", err)
	}

	// Compare legacy reference merge against mergeCanonicalStableIteratorUnits
	// and mergeCanonicalStableIteratorUnitsToChunks (with small chunkCap to
	// force repeated ops = ops[:0] slot reuse across inline/delete/pointer ops).
	refRun := canonicalFlushRun{sourceMemtables: len(units), sourcePointOps: sourcePointOps, deletePointOps: sourceDeleteOps}
	var refEntries []batch.Entry
	if err := oneStableLegacyReference(units, &refRun, func(e batch.Entry) error {
		refEntries = append(refEntries, e)
		return nil
	}); err != nil {
		t.Fatalf("oneStableLegacyReference: %v", err)
	}

	gotRun := canonicalFlushRun{sourceMemtables: len(units), sourcePointOps: sourcePointOps, deletePointOps: sourceDeleteOps}
	var gotEntries []batch.Entry
	if err := mergeCanonicalStableIteratorUnits(units, &gotRun, func(e batch.Entry) error {
		gotEntries = append(gotEntries, e)
		return nil
	}); err != nil {
		t.Fatalf("mergeCanonicalStableIteratorUnits: %v", err)
	}
	if !reflect.DeepEqual(gotRun, refRun) || !reflect.DeepEqual(gotEntries, refEntries) {
		t.Fatalf("merge mismatch: gotRun=%+v refRun=%+v len=%d/%d", gotRun, refRun, len(gotEntries), len(refEntries))
	}

	chunkRun := canonicalFlushRun{sourceMemtables: len(units), sourcePointOps: sourcePointOps, deletePointOps: sourceDeleteOps}
	const chunkCap = 17
	ops := getEntrySlice(chunkCap)
	defer func() { putEntrySlice(ops) }()
	var chunkEntries []batch.Entry
	emitChunk := func(last bool) error {
		if len(ops) == 0 {
			return nil
		}
		chunkEntries = append(chunkEntries, ops...)
		ops = ops[:0]
		return nil
	}
	emitter := stableChunkEmitter{ops: &ops, chunkCap: chunkCap, emitChunk: emitChunk}
	if err := mergeCanonicalStableIteratorUnitsToChunks(units, &chunkRun, true, &emitter); err != nil {
		t.Fatalf("mergeCanonicalStableIteratorUnitsToChunks: %v", err)
	}
	if err := emitChunk(true); err != nil {
		t.Fatalf("emitChunk(true): %v", err)
	}
	if !reflect.DeepEqual(chunkRun, refRun) || !reflect.DeepEqual(chunkEntries, refEntries) {
		t.Fatalf("chunked merge mismatch: chunkRun=%+v refRun=%+v len=%d/%d", chunkRun, refRun, len(chunkEntries), len(refEntries))
	}
	if chunkRun.sourcePointOps != chunkRun.plannedPointOps+chunkRun.shadowedPointOps {
		t.Fatalf("conservation mismatch: source=%d planned=%d shadowed=%d", chunkRun.sourcePointOps, chunkRun.plannedPointOps, chunkRun.shadowedPointOps)
	}
}

func TestFlushCanonicalPointUnitsStableIteratorStreamed_ZeroCopyStagingWithPointersAndDeletes(t *testing.T) {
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
		FlushThreshold:           32 << 10,
		MemtableShards:           8,
		MemtableMode:             "append_only",
		FlushBackendMaxEntries:   192,
		FlushBuildConcurrency:    4,
		FlushBacklogCoalescing:   true,
		ValueLogPointerThreshold: 128,
	})
	if err != nil {
		t.Fatalf("open caching db: %v", err)
	}

	const totalKeys = 3000
	expected := make(map[string][]byte, totalKeys)
	largePad := bytes.Repeat([]byte("L"), 256)
	for i := 0; i < totalKeys; i++ {
		seq := (i * 997) % totalKeys
		k := makeVarlenTestKey(seq, seq)
		var v []byte
		if seq%3 == 0 {
			v = append([]byte(fmt.Sprintf("ptr-%06d-", seq)), largePad...)
		} else {
			v = []byte(fmt.Sprintf("inl-%06d", seq))
		}
		if err := db.Set(k, v); err != nil {
			t.Fatalf("Set %d: %v", i, err)
		}
		expected[string(k)] = v
	}
	for i := 0; i < totalKeys; i += 5 {
		k := makeVarlenTestKey(i, i)
		switch i % 15 {
		case 0:
			if err := db.Delete(k); err != nil {
				t.Fatalf("Delete %d: %v", i, err)
			}
			delete(expected, string(k))
		case 5:
			v := []byte(fmt.Sprintf("upd-inline-%06d", i))
			if err := db.Set(k, v); err != nil {
				t.Fatalf("Set upd inline %d: %v", i, err)
			}
			expected[string(k)] = v
		default:
			v := append([]byte(fmt.Sprintf("upd-ptr-%06d-", i)), largePad...)
			if err := db.Set(k, v); err != nil {
				t.Fatalf("Set upd ptr %d: %v", i, err)
			}
			expected[string(k)] = v
		}
	}

	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	for i := 0; i < totalKeys; i++ {
		k := makeVarlenTestKey(i, i)
		got, err := backend.Get(k)
		if err != nil {
			t.Fatalf("backend.Get(%q): %v", k, err)
		}
		want, ok := expected[string(k)]
		if !ok {
			if got != nil {
				t.Fatalf("backend.Get(%q) = %q, want nil (deleted)", k, got)
			}
			continue
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("backend.Get(%q) len=%d want len=%d", k, len(got), len(want))
		}
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func BenchmarkCountAndMergeColdUnsortedAppendOnlyUnits(b *testing.B) {
	const numUnits = 16
	const keysPerUnit = 2048
	keys := make([][][]byte, numUnits)
	val := bytes.Repeat([]byte("v"), 64)
	for u := 0; u < numUnits; u++ {
		keys[u] = make([][]byte, keysPerUnit)
		for i := 0; i < keysPerUnit; i++ {
			seq := (i*7919 + u*313) % (keysPerUnit * numUnits)
			keys[u][i] = []byte(fmt.Sprintf("tenant:%03d/stream:%04d/entity:%010d", u, seq%97, seq))
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		b.StopTimer()
		units := make([]flushUnit, numUnits)
		for u := 0; u < numUnits; u++ {
			m := memtable.NewAppendOnlyWithEntryCapacity(keysPerUnit)
			for i := 0; i < keysPerUnit; i++ {
				m.Set(keys[u][i], val)
			}
			m.Freeze()
			units[u] = flushUnit{mem: m, memBytes: m.Size(), memLen: m.Len()}
		}
		b.StartTimer()
		sourceOps, sourceDeletes, err := countCanonicalStableIteratorUnits(units)
		if err != nil {
			b.Fatal(err)
		}
		run := &canonicalFlushRun{
			sourceMemtables: len(units),
			sourcePointOps:  sourceOps,
			deletePointOps:  sourceDeletes,
		}
		ops := getEntrySlice(4096)
		emitChunk := func(last bool) error {
			ops = ops[:0]
			return nil
		}
		emitter := stableChunkEmitter{ops: &ops, chunkCap: 4096, emitChunk: emitChunk}
		if err := mergeCanonicalStableIteratorUnitsToChunks(units, run, false, &emitter); err != nil {
			b.Fatal(err)
		}
		if err := emitChunk(true); err != nil {
			b.Fatal(err)
		}
		putEntrySlice(ops)
	}
}
