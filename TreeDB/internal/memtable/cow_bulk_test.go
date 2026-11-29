package memtable

import (
	"fmt"
	"math/rand"
	"sort"
	"testing"

	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/page"
)

func TestCOWEmptyConstantPayloadAccounting(t *testing.T) {
	b, w := cowTestWriter(t, DefaultCOWLimits())
	defer func() {
		cowTestClose(w)
		b.Close()
		if got := b.Stats(); got.TotalBytes != 0 {
			t.Fatalf("leaked budget stats: %+v", got)
		}
	}()

	// Seed 600 keys with empty inline values (secondary-index shape).
	const n = 600
	entries := make([]COWMutation, n)
	var totalKeyBytes uint64
	for i := range entries {
		k := []byte(fmt.Sprintf("idx/%08d", i))
		totalKeyBytes += uint64(len(k))
		entries[i] = COWMutation{Key: k, Flags: node.FlagInline}
	}
	est, err := w.Estimate(entries, COWPrepareOptions{})
	if err != nil {
		t.Fatalf("Estimate(batch1): %v", err)
	}
	wantKeyPayload := cowAllocation(totalKeyBytes)
	if !bytesToStringZeroCopy {
		wantKeyPayload = uint64(n) * cowAllocation(uint64(len(entries[0].Key)))
	}
	if est.Payload != wantKeyPayload {
		t.Fatalf("empty-constant batch Payload=%d, want %d (zero value bytes)", est.Payload, wantKeyPayload)
	}
	r1 := cowTestPublish(t, w, entries)
	defer cowTestRelease(r1)

	// Second batch (bulk run) with empty constant values also charges 0 value bytes.
	batch2 := make([]COWMutation, 128)
	var totalKey2 uint64
	for i := range batch2 {
		k := []byte(fmt.Sprintf("idx/%08d", n+i))
		totalKey2 += uint64(len(k))
		batch2[i] = COWMutation{Key: k, Flags: node.FlagInline}
	}
	est2, err := w.Estimate(batch2, COWPrepareOptions{})
	if err != nil {
		t.Fatalf("Estimate(batch2): %v", err)
	}
	wantKey2 := cowAllocation(totalKey2)
	if !bytesToStringZeroCopy {
		wantKey2 = uint64(len(batch2)) * cowAllocation(uint64(len(batch2[0].Key)))
	}
	if est2.Payload != wantKey2 {
		t.Fatalf("empty-constant bulk batch Payload=%d, want %d", est2.Payload, wantKey2)
	}
	p2, err := w.Prepare(batch2, COWPrepareOptions{})
	if err != nil {
		t.Fatalf("Prepare(batch2): %v", err)
	}
	defer func() {
		ret := p2.Cancel()
		ret.Drain()
	}()
	if p2.Charge().Payload != est2.Payload || p2.Charge().Nodes != est2.Nodes {
		t.Fatalf("bulk Estimate/Prepare mismatch: est=%+v prep=%+v", est2, p2.Charge())
	}
	r2 := p2.Publish()
	defer cowTestRelease(r2)
	if r2.bulk == nil {
		t.Fatal("expected batch2 to activate bulk sorted-run layer")
	}

	// Single-op overwrite with empty constant value charges 0 bytes total.
	single := []COWMutation{{Key: batch2[0].Key, Flags: node.FlagTombstone}}
	estSingle, err := w.Estimate(single, COWPrepareOptions{})
	if err != nil {
		t.Fatalf("Estimate(single): %v", err)
	}
	if estSingle.Payload != 0 {
		t.Fatalf("single existing-key empty-tombstone Payload=%d, want 0", estSingle.Payload)
	}
	r3 := cowTestPublish(t, w, single)
	defer cowTestRelease(r3)
	got, ok := r3.Get(batch2[0].Key)
	if !ok || got.Flags != node.FlagTombstone || got.Value != "" {
		t.Fatalf("Get after empty tombstone=(%+v, %v)", got, ok)
	}

	// Non-constant empty value (FlagPointer with non-zero Ptr) MUST still charge value metadata.
	ptrMut := []COWMutation{{
		Key:   batch2[1].Key,
		Ptr:   page.ValuePtr{FileID: 7, Offset: 128, Length: 64},
		Flags: node.FlagPointer,
	}}
	estPtr, err := w.Estimate(ptrMut, COWPrepareOptions{})
	if err != nil {
		t.Fatalf("Estimate(ptr): %v", err)
	}
	if want := cowAllocation(cowValueMetadataBytes); estPtr.Payload != want {
		t.Fatalf("pointer-metadata Payload=%d, want %d", estPtr.Payload, want)
	}
}

func TestCOWBulkRunsGeometricCompactionAndMultiLayerSemantics(t *testing.T) {
	limits := DefaultCOWLimits()
	limits.MaxGenerationBytes = 64 << 20
	limits.MaxInFlightBytes = 64 << 20
	limits.MaxTotalBytes = 128 << 20
	limits.MaxRetiredBytes = 128 << 20
	b, w := cowTestWriter(t, limits)
	defer func() {
		cowTestClose(w)
		b.Close()
		if got := b.Stats(); got.TotalBytes != 0 {
			t.Fatalf("leaked budget stats: %+v", got)
		}
	}()

	expected := make(map[string]string)
	var roots []*COWRoot
	defer func() {
		for _, r := range roots {
			cowTestRelease(r)
		}
	}()

	rng := rand.New(rand.NewSource(42))

	// Batch 0: 600 keys -> builds initial B-tree (>= cowBulkMinTreeEntries).
	seed := make([]COWMutation, 600)
	for i := range seed {
		k := fmt.Sprintf("k/%06d", i*10)
		v := fmt.Sprintf("seed-%04d", i)
		seed[i] = COWMutation{Key: []byte(k), Value: []byte(v), Flags: node.FlagInline}
		expected[k] = v
	}
	r0 := cowTestPublish(t, w, seed)
	roots = append(roots, r0)
	if r0.bulk != nil {
		t.Fatal("initial B-tree build should not use bulk layer")
	}

	// 18 sorted batches of 80 keys each with overlapping & brand-new keys:
	// Triggers tier 0 -> tier 1 compaction twice (8+8+2 => 4 runs total: 2 tier-1, 2 tier-0).
	var cumulativeLogical int64
	for k, v := range expected {
		sz, _ := cowLogicalSize(len(k), len(v), node.FlagInline)
		cumulativeLogical += sz
	}

	for batchIdx := 0; batchIdx < 18; batchIdx++ {
		keySet := make(map[string]string, 80)
		for len(keySet) < 80 {
			var k string
			if len(keySet) < 12 {
				// Overlap existing tree/bulk keys to test shadowing & dedup.
				k = fmt.Sprintf("k/%06d", rng.Intn(6000))
			} else {
				k = fmt.Sprintf("k/%06d", rng.Intn(12000))
			}
			keySet[k] = fmt.Sprintf("b%02d-v%d", batchIdx, len(keySet))
		}
		keys := make([]string, 0, len(keySet))
		for k := range keySet {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		batch := make([]COWMutation, len(keys))
		for i, k := range keys {
			batch[i] = COWMutation{Key: []byte(k), Value: []byte(keySet[k]), Flags: node.FlagInline}
		}

		est, err := w.Estimate(batch, COWPrepareOptions{})
		if err != nil {
			t.Fatalf("batch %d Estimate: %v", batchIdx, err)
		}
		if bound, ok := w.RawBatchPredictionUpperBound(batch); !ok {
			t.Fatalf("batch %d RawBatchPredictionUpperBound returned false", batchIdx)
		} else if bound.History() < est.History() || bound.Total() < est.Total() {
			t.Fatalf("batch %d RawBatchPredictionUpperBound=%+v < Estimate=%+v", batchIdx, bound, est)
		}

		// Test Cancel on batch 7 (right before first compaction) leaves state intact.
		if batchIdx == 7 {
			beforeStats := b.Stats()
			cancelled, err := w.Prepare(batch, COWPrepareOptions{})
			if err != nil {
				t.Fatalf("batch 7 Prepare for cancel: %v", err)
			}
			ret := cancelled.Cancel()
			ret.Drain()
			if got := b.Stats(); got.TotalBytes != beforeStats.TotalBytes || got.ReservedBytes != beforeStats.ReservedBytes {
				t.Fatalf("Cancel leaked stats: before=%+v after=%+v", beforeStats, got)
			}
		}

		prep, err := w.Prepare(batch, COWPrepareOptions{})
		if err != nil {
			t.Fatalf("batch %d Prepare: %v", batchIdx, err)
		}
		func() {
			defer func() {
				ret := prep.Cancel()
				ret.Drain()
			}()
			if prep.Charge() != est {
				t.Fatalf("batch %d Prepare charge=%+v != Estimate=%+v", batchIdx, prep.Charge(), est)
			}
			deltaBytes, ok := prep.LogicalSizeDelta()
			if !ok {
				t.Fatalf("batch %d LogicalSizeDelta overflow", batchIdx)
			}
			for _, k := range keys {
				expected[k] = keySet[k]
			}
			var wantLogical int64
			for k, v := range expected {
				sz, _ := cowLogicalSize(len(k), len(v), node.FlagInline)
				wantLogical += sz
			}
			cumulativeLogical += deltaBytes
			if cumulativeLogical != wantLogical {
				t.Fatalf("batch %d cumulative logical=%d != want=%d (delta=%d)", batchIdx, cumulativeLogical, wantLogical, deltaBytes)
			}

			r := prep.Publish()
			roots = append(roots, r)
			if r.bulk == nil {
				t.Fatalf("batch %d did not keep bulk runs", batchIdx)
			}
			if r.Len() != len(expected) {
				t.Fatalf("batch %d Len=%d, want %d", batchIdx, r.Len(), len(expected))
			}
		}()
	}

	latestBulk := roots[len(roots)-1]
	// 18 batches with fanout 8 -> 2 tier-1 runs + 2 tier-0 runs = 4 runs.
	if got := len(latestBulk.bulk.runs); got != 4 {
		t.Fatalf("expected 4 runs after 18 base-8 batches, got %d", got)
	}
	verifyRootMatchesMap(t, latestBulk, expected)
	verifyTraversalPingPong(t, latestBulk, expected)

	// Layer L1 + L0 single-op updates ON TOP of bulk runs (25 single ops:
	// 17 spill into L1, remaining 8 stay in L0), mixing overwrites and new keys.
	for i := 0; i < 25; i++ {
		var k string
		if i%3 == 0 {
			k = fmt.Sprintf("k/%06d", i*10) // shadows tree/bulk
		} else if i%3 == 1 {
			k = fmt.Sprintf("k/%06d", 15000+i) // new above max
		} else {
			k = fmt.Sprintf("a/%06d", i) // new below min
		}
		v := fmt.Sprintf("single-%02d", i)
		m := []COWMutation{{Key: []byte(k), Value: []byte(v), Flags: node.FlagInline}}
		if bound, ok := w.RawPointPredictionUpperBound(m[0]); ok {
			est, err := w.Estimate(m, COWPrepareOptions{})
			if err != nil {
				t.Fatalf("single %d Estimate: %v", i, err)
			}
			if bound.History() < est.History() {
				t.Fatalf("single %d RawPointPredictionUpperBound=%+v < Estimate=%+v", i, bound, est)
			}
		}
		r := cowTestPublish(t, w, m)
		roots = append(roots, r)
		expected[k] = v
	}

	fourLayer := roots[len(roots)-1]
	if fourLayer.bulk == nil || fourLayer.l1 == nil || len(fourLayer.delta) == 0 || fourLayer.tree.Len() == 0 {
		t.Fatalf("expected all 4 layers populated: tree=%d bulk=%v l1=%v l0=%d",
			fourLayer.tree.Len(), fourLayer.bulk != nil, fourLayer.l1 != nil, len(fourLayer.delta))
	}
	verifyRootMatchesMap(t, fourLayer, expected)
	verifyTraversalPingPong(t, fourLayer, expected)

	// Verify 0-alloc ScanOwned on 4-layer root (tree + bulk + L1 + L0).
	allocs := testing.AllocsPerRun(20, func() {
		count := 0
		fourLayer.ScanOwned(func(COWRecord) bool {
			count++
			return true
		})
		if count != len(expected) {
			t.Fatalf("4-layer ScanOwned count=%d, want %d", count, len(expected))
		}
	})
	if allocs != 0 {
		t.Fatalf("4-layer ScanOwned allocated %.2f times/op, want 0", allocs)
	}

	// Verify ForkCOWWriter preserves bulk+L1+L0 and physical Remove flushes all layers.
	forked, err := ForkCOWWriter(fourLayer)
	if err != nil {
		t.Fatalf("ForkCOWWriter: %v", err)
	}
	defer cowTestClose(forked)
	delKey := "k/000010"
	delete(expected, delKey)
	flushed := cowTestPublish(t, forked, []COWMutation{{Key: []byte(delKey), Remove: true}})
	defer cowTestRelease(flushed)
	if flushed.bulk != nil || flushed.l1 != nil || len(flushed.delta) != 0 {
		t.Fatalf("expected Remove flush to clear bulk/L1/L0, got bulk=%v l1=%v l0=%d",
			flushed.bulk != nil, flushed.l1 != nil, len(flushed.delta))
	}
	verifyRootMatchesMap(t, flushed, expected)
}

func TestCOWBulkTraversalTightWorkPauseAndResume(t *testing.T) {
	b, w := cowTestWriter(t, DefaultCOWLimits())
	defer func() {
		cowTestClose(w)
		b.Close()
		if got := b.Stats(); got.TotalBytes != 0 {
			t.Fatalf("leaked budget stats: %+v", got)
		}
	}()

	expected := make(map[string]string)
	seed := make([]COWMutation, 520)
	for i := range seed {
		k := fmt.Sprintf("key-%05d", i*2)
		v := fmt.Sprintf("v0-%d", i)
		seed[i] = COWMutation{Key: []byte(k), Value: []byte(v), Flags: node.FlagInline}
		expected[k] = v
	}
	r := cowTestPublish(t, w, seed)
	defer cowTestRelease(r)

	// Append 3 bulk runs with overlapping & distinct keys.
	var prev *COWRoot = r
	for run := 0; run < 3; run++ {
		batch := make([]COWMutation, 64)
		for i := range batch {
			k := fmt.Sprintf("key-%05d", i*15+run)
			v := fmt.Sprintf("bulk-%d-%d", run, i)
			batch[i] = COWMutation{Key: []byte(k), Value: []byte(v), Flags: node.FlagInline}
			expected[k] = v
		}
		next := cowTestPublish(t, w, batch)
		if prev != r {
			cowTestRelease(prev)
		}
		prev = next
	}
	defer cowTestRelease(prev)

	// Open traversal and step with tiny byte/record budgets to force pauses in
	// every bulk search, compare, and skip-equal state.
	initWork := COWTraversalWork{RecordLimit: 100, ByteLimit: 64 << 10}
	tr, err := prev.NewTraversal(&initWork, 0)
	if err != nil {
		t.Fatalf("NewTraversal: %v", err)
	}
	defer func() {
		for {
			wClose := COWTraversalWork{RecordLimit: 4, ByteLimit: 4096}
			done, ret, err := tr.CloseStep(&wClose)
			if err != nil {
				t.Fatalf("CloseStep: %v", err)
			}
			if done {
				ret.Drain()
				return
			}
		}
	}()

	runOp := func(op COWTraversalOperation, key string) (COWRecord, bool) {
		for {
			bw := COWTraversalWork{RecordLimit: 2, ByteLimit: 4096}
			if err := tr.Begin(op, key, &bw); err == nil {
				break
			}
		}
		limit := uint64(512)
		for iters := 0; ; iters++ {
			if iters > 50000 {
				t.Fatalf("Step(%v, %q) did not make progress", op, key)
			}
			sw := COWTraversalWork{RecordLimit: 1, ByteLimit: limit}
			done, err := tr.Step(&sw)
			if err != nil {
				t.Fatalf("Step(%v, %q): %v", op, key, err)
			}
			if done {
				break
			}
			if sw.Records == 0 && sw.Bytes == 0 {
				limit *= 2
			}
		}
		rw := COWTraversalWork{RecordLimit: 2, ByteLimit: 4096}
		rec, ok, err := tr.Record(&rw)
		if err != nil {
			t.Fatalf("Record: %v", err)
		}
		return rec, ok
	}

	sortedKeys := make([]string, 0, len(expected))
	for k := range expected {
		sortedKeys = append(sortedKeys, k)
	}
	sort.Strings(sortedKeys)

	// SeekGE to middle, walk Next 5 steps, reverse Prev 10 steps, reverse Next 10 steps.
	midIdx := len(sortedKeys) / 2
	rec, ok := runOp(COWSeekGE, sortedKeys[midIdx])
	if !ok || rec.Key != sortedKeys[midIdx] || rec.Value != expected[sortedKeys[midIdx]] {
		t.Fatalf("SeekGE(%q)=(%+v, %v)", sortedKeys[midIdx], rec, ok)
	}
	pos := midIdx
	for range 5 {
		pos++
		rec, ok = runOp(COWNext, "")
		if !ok || rec.Key != sortedKeys[pos] || rec.Value != expected[sortedKeys[pos]] {
			t.Fatalf("Next pos=%d got (%+v, %v) want %q=%q", pos, rec, ok, sortedKeys[pos], expected[sortedKeys[pos]])
		}
	}
	for range 10 {
		pos--
		rec, ok = runOp(COWPrev, "")
		if !ok || rec.Key != sortedKeys[pos] || rec.Value != expected[sortedKeys[pos]] {
			t.Fatalf("Prev pos=%d got (%+v, %v) want %q=%q", pos, rec, ok, sortedKeys[pos], expected[sortedKeys[pos]])
		}
	}
	for range 10 {
		pos++
		rec, ok = runOp(COWNext, "")
		if !ok || rec.Key != sortedKeys[pos] || rec.Value != expected[sortedKeys[pos]] {
			t.Fatalf("Next2 pos=%d got (%+v, %v) want %q=%q", pos, rec, ok, sortedKeys[pos], expected[sortedKeys[pos]])
		}
	}
}

func TestCOWBulkBufferedPhysicalRemoveTightInFlightBudget(t *testing.T) {
	limits := DefaultCOWLimits()
	limits.MaxInFlightBytes = 4 << 20
	limits.MaxGenerationBytes = 64 << 20
	limits.MaxTotalBytes = 128 << 20
	limits.MaxRetiredBytes = 128 << 20
	b, w := cowTestWriter(t, limits)
	defer func() {
		cowTestClose(w)
		b.Close()
		if got := b.Stats(); got.TotalBytes != 0 {
			t.Fatalf("leaked budget stats: %+v", got)
		}
	}()

	expected := make(map[string]string, 512+16*64)
	seed := make([]COWMutation, 512)
	for i := range seed {
		k := fmt.Sprintf("k/%06d", i)
		v := fmt.Sprintf("v-seed-%04d", i)
		seed[i] = COWMutation{Key: []byte(k), Value: []byte(v), Flags: node.FlagInline}
		expected[k] = v
	}
	latest := cowTestPublish(t, w, seed)
	defer func() {
		if latest != nil {
			cowTestRelease(latest)
		}
	}()

	// Buffer 16 sorted 64-key bulk batches (1,024 buffered entries across 2 tier-1 runs).
	for batchIdx := 0; batchIdx < 16; batchIdx++ {
		batch := make([]COWMutation, 64)
		base := 512 + batchIdx*64
		for i := range batch {
			k := fmt.Sprintf("k/%06d", base+i)
			v := fmt.Sprintf("v-b%02d-%02d", batchIdx, i)
			batch[i] = COWMutation{Key: []byte(k), Value: []byte(v), Flags: node.FlagInline}
			expected[k] = v
		}
		next := cowTestPublish(t, w, batch)
		cowTestRelease(latest)
		latest = next
	}
	if latest.bulk == nil || latest.bulk.count != 1024 {
		t.Fatalf("expected 1024 buffered bulk entries, got bulk=%v", latest.bulk)
	}

	// One physical Remove must remain admissible and publish under the 4 MiB
	// in-flight limit, flushing buffered bulk runs into the B-tree cleanly.
	delKey := "k/000700"
	delete(expected, delKey)
	prep, err := w.Prepare([]COWMutation{{Key: []byte(delKey), Remove: true}}, COWPrepareOptions{})
	if err != nil {
		t.Fatalf("physical Remove after 16 bulk batches refused under 4 MiB in-flight limit: %v", err)
	}
	defer func() {
		ret := prep.Cancel()
		ret.Drain()
	}()
	next := prep.Publish()
	cowTestRelease(latest)
	latest = next

	if latest.bulk != nil {
		t.Fatal("expected physical Remove to flush bulk runs into private B-tree")
	}
	if latest.Len() != len(expected) {
		t.Fatalf("Len after Remove=%d, want %d", latest.Len(), len(expected))
	}
	if _, ok := latest.Get([]byte(delKey)); ok {
		t.Fatalf("removed key %q still visible", delKey)
	}
	verifyRootMatchesMap(t, latest, expected)
}

func TestCOWBulkKnownBrandNewKeys(t *testing.T) {
	b, w := cowTestWriter(t, DefaultCOWLimits())
	defer func() {
		cowTestClose(w)
		b.Close()
		if got := b.Stats(); got.TotalBytes != 0 {
			t.Fatalf("leaked budget stats: %+v", got)
		}
	}()

	expected := make(map[string]string)
	var latest *COWRoot
	defer func() {
		if latest != nil {
			cowTestRelease(latest)
		}
	}()

	// Seed private B-tree with an initial batch.
	seed := make([]COWMutation, 128)
	for i := range seed {
		k := fmt.Sprintf("k/%06d", i*4)
		v := fmt.Sprintf("v0-%d", i)
		seed[i] = COWMutation{Key: []byte(k), Value: []byte(v), Flags: node.FlagInline}
		expected[k] = v
	}
	latest = cowTestPublish(t, w, seed)

	// Append 8 disjoint interleaved bulk batches with KnownBrandNewKeys=true
	// (exercising both non-compacting and cascading geometric compaction runs).
	for batchIdx := 0; batchIdx < 8; batchIdx++ {
		batch := make([]COWMutation, 64)
		for i := range batch {
			k := fmt.Sprintf("k/%06d/b%02d", i*4+1, batchIdx)
			v := fmt.Sprintf("v-%d-%d", batchIdx, i)
			batch[i] = COWMutation{Key: []byte(k), Value: []byte(v), Flags: node.FlagInline}
			expected[k] = v
		}
		prep, err := w.Prepare(batch, COWPrepareOptions{KnownBrandNewKeys: true})
		if err != nil {
			t.Fatalf("batch %d Prepare(KnownBrandNewKeys): %v", batchIdx, err)
		}
		next := prep.Publish()
		cowTestRelease(latest)
		latest = next
	}

	if latest.Len() != len(expected) {
		t.Fatalf("Len=%d, want %d", latest.Len(), len(expected))
	}
	verifyRootMatchesMap(t, latest, expected)
}

func TestCOWBulkKnownBrandNewKeysRetainedTombstones(t *testing.T) {
	b, w := cowTestWriter(t, DefaultCOWLimits())
	defer func() {
		cowTestClose(w)
		b.Close()
		if got := b.Stats(); got.TotalBytes != 0 {
			t.Fatalf("leaked budget stats: %+v", got)
		}
	}()

	// Seed 600 retained tombstones.
	tombs := make([]COWMutation, 600)
	for i := range tombs {
		tombs[i] = COWMutation{Key: []byte(fmt.Sprintf("k/%06d", i)), Flags: node.FlagTombstone}
	}
	r1 := cowTestPublish(t, w, tombs)
	defer func() {
		if r1 != nil {
			cowTestRelease(r1)
		}
	}()
	if !r1.hasTombstones {
		t.Fatal("expected hasTombstones=true after publishing tombstones")
	}

	// Fork writer and insert 64 replacement keys with KnownBrandNewKeys=true.
	forked, err := ForkCOWWriter(r1)
	if err != nil {
		t.Fatalf("ForkCOWWriter: %v", err)
	}
	defer cowTestClose(forked)

	replacements := make([]COWMutation, 64)
	for i := range replacements {
		replacements[i] = COWMutation{
			Key:   []byte(fmt.Sprintf("k/%06d", i)),
			Value: []byte(fmt.Sprintf("v-%03d", i)),
			Flags: node.FlagInline,
		}
	}
	prep, err := forked.Prepare(replacements, COWPrepareOptions{KnownBrandNewKeys: true})
	if err != nil {
		t.Fatalf("Prepare replacement inserts: %v", err)
	}
	r2 := prep.Publish()
	defer cowTestRelease(r2)

	// Len must remain 600 (64 tombstones replaced in-place, 0 brand-new keys added).
	if r2.Len() != 600 {
		t.Fatalf("Len after tombstone replacement=%d, want 600", r2.Len())
	}
	scanned := 0
	live := 0
	r2.ScanOwned(func(rec COWRecord) bool {
		scanned++
		if rec.Flags&node.FlagTombstone == 0 {
			live++
		}
		return true
	})
	if scanned != 600 || live != 64 {
		t.Fatalf("ScanOwned scanned=%d live=%d, want scanned=600 live=64", scanned, live)
	}
}
