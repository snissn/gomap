package memtable

import (
	"fmt"
	"math/rand"
	"sort"
	"testing"

	btree "github.com/snissn/gomap/TreeDB/internal/cowbtree"
	"github.com/snissn/gomap/TreeDB/node"
)

func TestCOWPrebuiltBulkAdoptCompactAndRetrySafety(t *testing.T) {
	budget, err := NewCOWBudget(DefaultCOWLimits())
	if err != nil {
		t.Fatalf("NewCOWBudget: %v", err)
	}
	w, err := NewCOWWriter(budget)
	if err != nil {
		t.Fatalf("NewCOWWriter: %v", err)
	}
	defer func() {
		ret := w.Close()
		ret.Drain()
	}()

	makeBatch := func(prefix string, start, count int) []COWMutation {
		out := make([]COWMutation, count)
		for i := 0; i < count; i++ {
			k := []byte(fmt.Sprintf("%s-%06d", prefix, start+i))
			v := []byte(fmt.Sprintf("val-%s-%06d-payload", prefix, start+i))
			out[i] = COWMutation{Key: k, Value: v, Flags: node.FlagInline}
		}
		return out
	}

	// Seed >= cowBulkMinTreeEntries (512) into w.private so subsequent batches use bulk runs.
	seed := makeBatch("a", 0, cowBulkMinTreeEntries)
	p0, err := w.Prepare(seed, COWPrepareOptions{KnownBrandNewKeys: true})
	if err != nil {
		t.Fatalf("Prepare(seed): %v", err)
	}
	root := p0.Publish()

	// Append 9 batches (>= cowBulkTierFanout=8) with PrebuiltBulk so both the
	// non-compacting O(1) path and base-8 compacting k-way merge path are exercised,
	// including out-of-order key ranges (knownBrandNewKeys=true and false).
	var lastPrebuilt *COWPrebuiltBulk
	for b := 0; b < 9; b++ {
		// Alternate high/low prefixes to exercise out-of-order multi-producer ranges.
		prefix := fmt.Sprintf("b%02d", 20-b)
		batch := makeBatch(prefix, 0, cowBulkMinBatchEntries)
		payloadCharge, sliceCharge, ok := MeasureCOWPrebuiltBulk(batch)
		if !ok || payloadCharge == 0 || sliceCharge == 0 {
			t.Fatalf("MeasureCOWPrebuiltBulk(batch %d) failed: ok=%v payload=%d slice=%d", b, ok, payloadCharge, sliceCharge)
		}
		pb := BuildCOWPrebuiltBulk(batch, payloadCharge)
		if pb == nil {
			t.Fatalf("BuildCOWPrebuiltBulk(batch %d) returned nil", b)
		}
		lastPrebuilt = pb

		p, err := w.Prepare(batch, COWPrepareOptions{
			KnownBrandNewKeys: b%2 == 0,
			PrebuiltBulk:      pb,
		})
		if err != nil {
			t.Fatalf("Prepare(batch %d): %v", b, err)
		}
		ret := root.Release()
		ret.Drain()
		root = p.Publish()
		if !pb.consumed.Load() {
			t.Fatalf("batch %d: expected PrebuiltBulk to be marked consumed", b)
		}
	}

	// Retry safety: passing an already-consumed PrebuiltBulk must fall back cleanly
	// without reusing stale entries or panicking.
	retryBatch := makeBatch("z99", 0, cowBulkMinBatchEntries)
	pRetry, err := w.Prepare(retryBatch, COWPrepareOptions{
		KnownBrandNewKeys: true,
		PrebuiltBulk:      lastPrebuilt,
	})
	if err != nil {
		t.Fatalf("Prepare(retry with consumed PrebuiltBulk): %v", err)
	}
	ret := root.Release()
	ret.Drain()
	root = pRetry.Publish()
	defer func() {
		r := root.Release()
		r.Drain()
	}()

	wantLen := cowBulkMinTreeEntries + 10*cowBulkMinBatchEntries
	if got := root.Len(); got != wantLen {
		t.Fatalf("root.Len()=%d want %d", got, wantLen)
	}
	for _, probe := range []string{"a-000000", "b20-000000", "b12-000063", "z99-000000"} {
		rec, ok := root.Get([]byte(probe))
		if !ok || len(rec.Value) == 0 {
			t.Fatalf("missing key %q after PrebuiltBulk commits", probe)
		}
	}
}

func cowPrebuiltBulkTestNewWriter(t *testing.T) (*COWBudget, *COWWriter) {
	t.Helper()
	limits := DefaultCOWLimits()
	limits.MaxGenerationBytes = 256 << 20
	limits.MaxInFlightBytes = 128 << 20
	limits.MaxTotalBytes = 512 << 20
	limits.MaxRetiredBytes = 512 << 20
	b, err := NewCOWBudget(limits)
	if err != nil {
		t.Fatalf("NewCOWBudget: %v", err)
	}
	w, err := NewCOWWriter(b)
	if err != nil {
		b.Close()
		t.Fatalf("NewCOWWriter: %v", err)
	}
	return b, w
}

func cowPrebuiltBulkTestBuild(t *testing.T, batch []COWMutation) (*COWPrebuiltBulk, uint64) {
	t.Helper()
	payloadCharge, sliceCharge, ok := MeasureCOWPrebuiltBulk(batch)
	if !ok || sliceCharge == 0 {
		t.Fatalf("MeasureCOWPrebuiltBulk failed: ok=%v payload=%d slice=%d", ok, payloadCharge, sliceCharge)
	}
	pb := BuildCOWPrebuiltBulk(batch, payloadCharge)
	if pb == nil {
		t.Fatalf("BuildCOWPrebuiltBulk returned nil")
	}
	return pb, payloadCharge
}

func cowPrebuiltBulkTestLogicalTotal(expected map[string]string) int64 {
	var total int64
	for k, v := range expected {
		sz, _ := cowLogicalSize(len(k), len(v), node.FlagInline)
		total += sz
	}
	return total
}

func cowPrebuiltBulkTestVerifyRoot(t *testing.T, root *COWRoot, expected map[string]string) {
	t.Helper()
	if got := root.Len(); got != len(expected) {
		t.Fatalf("root.Len()=%d, want %d", got, len(expected))
	}
	keys := make([]string, 0, len(expected))
	for k := range expected {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	idx := 0
	var prevKey string
	root.ScanOwned(func(rec COWRecord) bool {
		if idx > 0 && rec.Key <= prevKey {
			t.Fatalf("ScanOwned out of order at %d: %q <= %q", idx, rec.Key, prevKey)
		}
		if idx >= len(keys) {
			t.Fatalf("ScanOwned yielded extra key %q (want %d keys)", rec.Key, len(keys))
		}
		wantK := keys[idx]
		wantV := expected[wantK]
		if rec.Key != wantK || rec.Value != wantV {
			t.Fatalf("ScanOwned[%d] = (%q, %q), want (%q, %q)", idx, rec.Key, rec.Value, wantK, wantV)
		}
		prevKey = rec.Key
		idx++
		return true
	})
	if idx != len(keys) {
		t.Fatalf("ScanOwned yielded %d keys, want %d", idx, len(keys))
	}
}

func cowPrebuiltBulkTestMakeSortedBatch(keys []string, valFn func(k string) string) []COWMutation {
	sort.Strings(keys)
	out := make([]COWMutation, len(keys))
	for i, k := range keys {
		out[i] = COWMutation{
			Key:   []byte(k),
			Value: []byte(valFn(k)),
			Flags: node.FlagInline,
		}
	}
	return out
}

func TestCOWPrebuiltBulkCompactDisjointFastPath(t *testing.T) {
	t.Run("ascending", func(t *testing.T) {
		b, w := cowPrebuiltBulkTestNewWriter(t)
		var root *COWRoot
		defer func() {
			if root != nil {
				ret := root.Release()
				ret.Drain()
			}
			ret := w.Close()
			ret.Drain()
			b.Close()
			if got := b.Stats(); got.TotalBytes != 0 {
				t.Fatalf("leaked budget stats: %+v", got)
			}
		}()

		expected := make(map[string]string)
		seed := make([]COWMutation, cowBulkMinTreeEntries)
		for i := range seed {
			k := fmt.Sprintf("doc/%08d", i)
			v := fmt.Sprintf("seed-%08d", i)
			seed[i] = COWMutation{Key: []byte(k), Value: []byte(v), Flags: node.FlagInline}
			expected[k] = v
		}
		p0, err := w.Prepare(seed, COWPrepareOptions{KnownBrandNewKeys: true})
		if err != nil {
			t.Fatalf("Prepare(seed): %v", err)
		}
		cumLogical, ok := p0.LogicalSizeDelta()
		if !ok {
			t.Fatal("seed LogicalSizeDelta overflow")
		}
		root = p0.Publish()

		const batchSize = 128
		for batchIdx := 0; batchIdx < 16; batchIdx++ {
			batch := make([]COWMutation, batchSize)
			base := cowBulkMinTreeEntries + batchIdx*batchSize
			for i := range batch {
				k := fmt.Sprintf("doc/%08d", base+i)
				v := fmt.Sprintf("val-b%02d-%04d", batchIdx, i)
				batch[i] = COWMutation{Key: []byte(k), Value: []byte(v), Flags: node.FlagInline}
				expected[k] = v
			}
			pb, _ := cowPrebuiltBulkTestBuild(t, batch)
			est, err := w.Estimate(batch, COWPrepareOptions{KnownBrandNewKeys: true, PrebuiltBulk: pb})
			if err != nil {
				t.Fatalf("batch %d Estimate: %v", batchIdx, err)
			}
			p, err := w.Prepare(batch, COWPrepareOptions{KnownBrandNewKeys: true, PrebuiltBulk: pb})
			if err != nil {
				t.Fatalf("batch %d Prepare: %v", batchIdx, err)
			}
			if p.Charge() != est {
				t.Fatalf("batch %d Charge=%+v != Estimate=%+v", batchIdx, p.Charge(), est)
			}
			delta, ok := p.LogicalSizeDelta()
			if !ok {
				t.Fatalf("batch %d LogicalSizeDelta overflow", batchIdx)
			}
			cumLogical += delta
			next := p.Publish()
			ret := root.Release()
			ret.Drain()
			root = next
			if !pb.consumed.Load() {
				t.Fatalf("batch %d: prebuilt not marked consumed", batchIdx)
			}
			if wantLog := cowPrebuiltBulkTestLogicalTotal(expected); cumLogical != wantLog {
				t.Fatalf("batch %d cumLogical=%d, want %d", batchIdx, cumLogical, wantLog)
			}
		}
		if root.bulk == nil || len(root.bulk.runs) != 2 {
			t.Fatalf("expected 2 tier-1 bulk runs after 16 batches, got bulk=%+v", root.bulk)
		}
		cowPrebuiltBulkTestVerifyRoot(t, root, expected)
	})

	t.Run("out_of_order_disjoint", func(t *testing.T) {
		b, w := cowPrebuiltBulkTestNewWriter(t)
		var root *COWRoot
		defer func() {
			if root != nil {
				ret := root.Release()
				ret.Drain()
			}
			ret := w.Close()
			ret.Drain()
			b.Close()
			if got := b.Stats(); got.TotalBytes != 0 {
				t.Fatalf("leaked budget stats: %+v", got)
			}
		}()

		expected := make(map[string]string)
		seed := make([]COWMutation, cowBulkMinTreeEntries)
		for i := range seed {
			k := fmt.Sprintf("a/%08d", i)
			v := fmt.Sprintf("s-%04d", i)
			seed[i] = COWMutation{Key: []byte(k), Value: []byte(v), Flags: node.FlagInline}
			expected[k] = v
		}
		p0, err := w.Prepare(seed, COWPrepareOptions{KnownBrandNewKeys: true})
		if err != nil {
			t.Fatalf("Prepare(seed): %v", err)
		}
		cumLogical, _ := p0.LogicalSizeDelta()
		root = p0.Publish()

		// 8 pairwise disjoint ranges arriving out of order (including an empty key
		// in block 0 so empty-key edge cases are covered in disjoint concatenation).
		blockOrder := []int{5, 2, 7, 0, 4, 1, 6, 3}
		const batchSize = 96
		for step, blk := range blockOrder {
			batch := make([]COWMutation, batchSize)
			for i := range batch {
				var k string
				if blk == 0 && i == 0 {
					k = ""
				} else {
					k = fmt.Sprintf("blk%02d/%06d", blk, i)
				}
				v := fmt.Sprintf("v-blk%02d-%04d", blk, i)
				batch[i] = COWMutation{Key: []byte(k), Value: []byte(v), Flags: node.FlagInline}
				expected[k] = v
			}
			pb, _ := cowPrebuiltBulkTestBuild(t, batch)
			p, err := w.Prepare(batch, COWPrepareOptions{KnownBrandNewKeys: true, PrebuiltBulk: pb})
			if err != nil {
				t.Fatalf("step %d (blk %d) Prepare: %v", step, blk, err)
			}
			delta, ok := p.LogicalSizeDelta()
			if !ok {
				t.Fatalf("step %d LogicalSizeDelta overflow", step)
			}
			cumLogical += delta
			next := p.Publish()
			ret := root.Release()
			ret.Drain()
			root = next
		}
		if root.bulk == nil || len(root.bulk.runs) != 1 || root.bulk.runs[0].tier != 1 {
			t.Fatalf("expected 1 tier-1 compacted run, got %+v", root.bulk)
		}
		if root.bulk.runs[0].minKey != "" {
			t.Fatalf("expected minKey=%q, got %q", "", root.bulk.runs[0].minKey)
		}
		if wantLog := cowPrebuiltBulkTestLogicalTotal(expected); cumLogical != wantLog {
			t.Fatalf("cumLogical=%d, want %d", cumLogical, wantLog)
		}
		cowPrebuiltBulkTestVerifyRoot(t, root, expected)
	})

	t.Run("monotonic_strictly_greater_without_brand_new_flag", func(t *testing.T) {
		b, w := cowPrebuiltBulkTestNewWriter(t)
		var root *COWRoot
		defer func() {
			if root != nil {
				ret := root.Release()
				ret.Drain()
			}
			ret := w.Close()
			ret.Drain()
			b.Close()
			if got := b.Stats(); got.TotalBytes != 0 {
				t.Fatalf("leaked budget stats: %+v", got)
			}
		}()

		expected := make(map[string]string)
		seed := make([]COWMutation, cowBulkMinTreeEntries)
		for i := range seed {
			k := fmt.Sprintf("m/%08d", i)
			v := fmt.Sprintf("seed-%d", i)
			seed[i] = COWMutation{Key: []byte(k), Value: []byte(v), Flags: node.FlagInline}
			expected[k] = v
		}
		p0, err := w.Prepare(seed, COWPrepareOptions{})
		if err != nil {
			t.Fatalf("Prepare(seed): %v", err)
		}
		cumLogical, _ := p0.LogicalSizeDelta()
		root = p0.Publish()

		// KnownBrandNewKeys=false, but strictly monotonic so disjointStrictlyGreater=true.
		const batchSize = 64
		for batchIdx := 0; batchIdx < 8; batchIdx++ {
			batch := make([]COWMutation, batchSize)
			base := cowBulkMinTreeEntries + batchIdx*batchSize
			for i := range batch {
				k := fmt.Sprintf("m/%08d", base+i)
				v := fmt.Sprintf("v-%02d-%03d", batchIdx, i)
				batch[i] = COWMutation{Key: []byte(k), Value: []byte(v), Flags: node.FlagInline}
				expected[k] = v
			}
			pb, _ := cowPrebuiltBulkTestBuild(t, batch)
			p, err := w.Prepare(batch, COWPrepareOptions{KnownBrandNewKeys: false, PrebuiltBulk: pb})
			if err != nil {
				t.Fatalf("batch %d Prepare: %v", batchIdx, err)
			}
			delta, _ := p.LogicalSizeDelta()
			cumLogical += delta
			next := p.Publish()
			ret := root.Release()
			ret.Drain()
			root = next
		}
		if wantLog := cowPrebuiltBulkTestLogicalTotal(expected); cumLogical != wantLog {
			t.Fatalf("cumLogical=%d, want %d", cumLogical, wantLog)
		}
		cowPrebuiltBulkTestVerifyRoot(t, root, expected)
	})
}

func TestCOWPrebuiltBulkCompactOverlappingTier1AndTier2(t *testing.T) {
	t.Run("tier1_8x2500", func(t *testing.T) {
		b, w := cowPrebuiltBulkTestNewWriter(t)
		var root *COWRoot
		defer func() {
			if root != nil {
				ret := root.Release()
				ret.Drain()
			}
			ret := w.Close()
			ret.Drain()
			b.Close()
			if got := b.Stats(); got.TotalBytes != 0 {
				t.Fatalf("leaked budget stats: %+v", got)
			}
		}()

		expected := make(map[string]string, cowBulkMinTreeEntries+8*2500)
		seed := make([]COWMutation, cowBulkMinTreeEntries)
		for i := range seed {
			k := fmt.Sprintf("idx/seed/%08d", i)
			v := ""
			seed[i] = COWMutation{Key: []byte(k), Value: nil, Flags: node.FlagInline}
			expected[k] = v
		}
		p0, err := w.Prepare(seed, COWPrepareOptions{KnownBrandNewKeys: true})
		if err != nil {
			t.Fatalf("Prepare(seed): %v", err)
		}
		cumLogical, _ := p0.LogicalSizeDelta()
		root = p0.Publish()

		const batchSize = 2500
		for batchIdx := 0; batchIdx < cowBulkTierFanout; batchIdx++ {
			keys := make([]string, batchSize)
			for i := 0; i < batchSize; i++ {
				// Interleaved secondary-index-like keys across all 8 runs.
				keys[i] = fmt.Sprintf("idx/field/%05d/doc/%02d-%05d", (i*37+batchIdx)%10000, batchIdx, i)
			}
			batch := cowPrebuiltBulkTestMakeSortedBatch(keys, func(k string) string {
				return ""
			})
			for _, m := range batch {
				expected[string(m.Key)] = ""
			}
			pb, _ := cowPrebuiltBulkTestBuild(t, batch)
			est, err := w.Estimate(batch, COWPrepareOptions{KnownBrandNewKeys: true, PrebuiltBulk: pb})
			if err != nil {
				t.Fatalf("batch %d Estimate: %v", batchIdx, err)
			}
			p, err := w.Prepare(batch, COWPrepareOptions{KnownBrandNewKeys: true, PrebuiltBulk: pb})
			if err != nil {
				t.Fatalf("batch %d Prepare: %v", batchIdx, err)
			}
			if p.Charge() != est {
				t.Fatalf("batch %d Charge=%+v != Estimate=%+v", batchIdx, p.Charge(), est)
			}
			delta, ok := p.LogicalSizeDelta()
			if !ok {
				t.Fatalf("batch %d LogicalSizeDelta overflow", batchIdx)
			}
			cumLogical += delta
			next := p.Publish()
			ret := root.Release()
			ret.Drain()
			root = next
		}
		if root.bulk == nil || len(root.bulk.runs) != 1 || root.bulk.runs[0].tier != 1 || len(root.bulk.runs[0].entries) != 8*batchSize {
			t.Fatalf("unexpected tier-1 bulk state: %+v", root.bulk)
		}
		if wantLog := cowPrebuiltBulkTestLogicalTotal(expected); cumLogical != wantLog {
			t.Fatalf("cumLogical=%d, want %d", cumLogical, wantLog)
		}
		cowPrebuiltBulkTestVerifyRoot(t, root, expected)
	})

	t.Run("tier2_cascading_64_batches_and_8x20000_direct", func(t *testing.T) {
		// Part A: 64 overlapping batches through COWWriter -> triggers 15-way
		// cascading tier-0 + tier-1 -> tier-2 compaction (non-power-of-2 K=15).
		b, w := cowPrebuiltBulkTestNewWriter(t)
		var root *COWRoot
		defer func() {
			if root != nil {
				ret := root.Release()
				ret.Drain()
			}
			ret := w.Close()
			ret.Drain()
			b.Close()
			if got := b.Stats(); got.TotalBytes != 0 {
				t.Fatalf("leaked budget stats: %+v", got)
			}
		}()

		expected := make(map[string]string, cowBulkMinTreeEntries+64*cowBulkMinBatchEntries)
		seed := make([]COWMutation, cowBulkMinTreeEntries)
		for i := range seed {
			k := fmt.Sprintf("zseed/%06d", i)
			v := fmt.Sprintf("sv-%d", i)
			seed[i] = COWMutation{Key: []byte(k), Value: []byte(v), Flags: node.FlagInline}
			expected[k] = v
		}
		p0, err := w.Prepare(seed, COWPrepareOptions{KnownBrandNewKeys: true})
		if err != nil {
			t.Fatalf("Prepare(seed): %v", err)
		}
		cumLogical, _ := p0.LogicalSizeDelta()
		root = p0.Publish()

		for batchIdx := 0; batchIdx < 64; batchIdx++ {
			keys := make([]string, cowBulkMinBatchEntries)
			for i := range keys {
				keys[i] = fmt.Sprintf("sec/%04d/b%02d/%03d", (i*13+batchIdx*7)%500, batchIdx, i)
			}
			batch := cowPrebuiltBulkTestMakeSortedBatch(keys, func(k string) string {
				return fmt.Sprintf("v-%d", batchIdx)
			})
			for _, m := range batch {
				expected[string(m.Key)] = string(m.Value)
			}
			pb, _ := cowPrebuiltBulkTestBuild(t, batch)
			p, err := w.Prepare(batch, COWPrepareOptions{KnownBrandNewKeys: true, PrebuiltBulk: pb})
			if err != nil {
				t.Fatalf("batch %d Prepare: %v", batchIdx, err)
			}
			delta, _ := p.LogicalSizeDelta()
			cumLogical += delta
			next := p.Publish()
			ret := root.Release()
			ret.Drain()
			root = next
		}
		if root.bulk == nil || len(root.bulk.runs) != 1 || root.bulk.runs[0].tier != 2 {
			t.Fatalf("expected 1 tier-2 run after 64 batches, got %+v", root.bulk)
		}
		if wantLog := cowPrebuiltBulkTestLogicalTotal(expected); cumLogical != wantLog {
			t.Fatalf("cumLogical=%d, want %d", cumLogical, wantLog)
		}
		cowPrebuiltBulkTestVerifyRoot(t, root, expected)

		// Part B: Direct 8 x 20,000 tier-2 overlapping compaction via cowBulkBuildAppend.
		const runSize = 20000
		priv := new(btree.Map[string, cowValue])
		oldRuns := make([]cowBulkRun, cowBulkTierFanout-1)
		refMap := make(map[string]cowValue, cowBulkTierFanout*runSize)
		for r := 0; r < cowBulkTierFanout-1; r++ {
			keys := make([]string, runSize)
			for i := 0; i < runSize; i++ {
				keys[i] = fmt.Sprintf("t2/%06d/r%02d/%05d", (i*73+r*11)%100000, r, i)
			}
			sort.Strings(keys)
			runEntries := make([]cowDeltaEntry, runSize)
			for i, k := range keys {
				val := cowEncodeValue(COWMutation{Key: []byte(k), Flags: node.FlagInline})
				runEntries[i] = cowDeltaEntry{key: k, value: val}
				refMap[k] = val
			}
			oldRuns[r] = cowBulkRun{
				minKey:  runEntries[0].key,
				maxKey:  runEntries[len(runEntries)-1].key,
				entries: runEntries,
				tier:    0,
			}
		}
		oldBulk := &cowBulkRuns{
			runs:   oldRuns,
			count:  (cowBulkTierFanout - 1) * runSize,
			minKey: oldRuns[0].minKey,
			maxKey: oldRuns[0].maxKey,
		}
		for i := range oldRuns {
			if oldRuns[i].minKey < oldBulk.minKey {
				oldBulk.minKey = oldRuns[i].minKey
			}
			if oldRuns[i].maxKey > oldBulk.maxKey {
				oldBulk.maxKey = oldRuns[i].maxKey
			}
		}
		newKeys := make([]string, runSize)
		for i := 0; i < runSize; i++ {
			newKeys[i] = fmt.Sprintf("t2/%06d/r%02d/%05d", (i*73+7*11)%100000, 7, i)
		}
		newBatch := cowPrebuiltBulkTestMakeSortedBatch(newKeys, func(string) string { return "" })
		pb, payloadCharge := cowPrebuiltBulkTestBuild(t, newBatch)
		for _, de := range pb.entries {
			refMap[de.key] = de.value
		}
		plan, ok := cowBulkPlanAppend(oldBulk, len(newBatch))
		if !ok || !plan.compact || plan.mergeMaxLen != cowBulkTierFanout*runSize {
			t.Fatalf("unexpected plan: %+v ok=%v", plan, ok)
		}
		nextBulk, added, logicalDelta, charge := cowBulkBuildAppend(
			priv, "", false, oldBulk, newBatch, plan, payloadCharge, true, pb,
		)
		if added != runSize {
			t.Fatalf("added=%d, want %d", added, runSize)
		}
		if logicalDelta != pb.logicalDelta {
			t.Fatalf("logicalDelta=%+v, want %+v", logicalDelta, pb.logicalDelta)
		}
		if charge != plan.nodeCharge {
			t.Fatalf("charge=%d, want %d", charge, plan.nodeCharge)
		}
		if len(nextBulk.runs) != 1 || len(nextBulk.runs[0].entries) != len(refMap) {
			t.Fatalf("got %d runs / %d entries, want 1 / %d", len(nextBulk.runs), len(nextBulk.runs[0].entries), len(refMap))
		}
		gotEntries := nextBulk.runs[0].entries
		for i := 0; i < len(gotEntries); i++ {
			if i > 0 && gotEntries[i].key <= gotEntries[i-1].key {
				t.Fatalf("merged entries not strictly sorted at %d: %q <= %q", i, gotEntries[i].key, gotEntries[i-1].key)
			}
			wantV, exists := refMap[gotEntries[i].key]
			if !exists || gotEntries[i].value != wantV {
				t.Fatalf("entry %d (%q) mismatch", i, gotEntries[i].key)
			}
		}
	})
}

func TestCOWPrebuiltBulkCompactMixedOverwriteAndBrandNew(t *testing.T) {
	t.Run("writer_end_to_end_tail_dupes_then_brand_new_prebuilt", func(t *testing.T) {
		b, w := cowPrebuiltBulkTestNewWriter(t)
		var root *COWRoot
		defer func() {
			if root != nil {
				ret := root.Release()
				ret.Drain()
			}
			ret := w.Close()
			ret.Drain()
			b.Close()
			if got := b.Stats(); got.TotalBytes != 0 {
				t.Fatalf("leaked budget stats: %+v", got)
			}
		}()

		expected := make(map[string]string)
		seed := make([]COWMutation, cowBulkMinTreeEntries)
		for i := range seed {
			k := fmt.Sprintf("k/%05d", i*2)
			v := fmt.Sprintf("seed-%04d", i)
			seed[i] = COWMutation{Key: []byte(k), Value: []byte(v), Flags: node.FlagInline}
			expected[k] = v
		}
		p0, err := w.Prepare(seed, COWPrepareOptions{})
		if err != nil {
			t.Fatalf("Prepare(seed): %v", err)
		}
		cumLogical, _ := p0.LogicalSizeDelta()
		root = p0.Publish()

		// 7 batches with KnownBrandNewKeys=false that share duplicate keys across
		// tailRuns (including empty key "" overwritten multiple times and keys
		// shadowing both private and older tailRuns).
		for batchIdx := 0; batchIdx < cowBulkTierFanout-1; batchIdx++ {
			keySet := make(map[string]string, 80)
			if batchIdx == 0 || batchIdx == 3 || batchIdx == 6 {
				keySet[""] = fmt.Sprintf("empty-v%d-len-%0*d", batchIdx, batchIdx*3, 0)
			}
			// Shared hot keys overwritten across several tailRuns with varying value sizes.
			for j := 0; j < 20; j++ {
				k := fmt.Sprintf("k/%05d", (j*3+batchIdx)%40)
				keySet[k] = fmt.Sprintf("ov-b%02d-j%02d-%0*d", batchIdx, j, (batchIdx+1)*4, 0)
			}
			// Additional keys specific to this batch.
			for len(keySet) < 80 {
				n := len(keySet)
				k := fmt.Sprintf("k/%05d/r%02d", n*10+batchIdx, batchIdx)
				keySet[k] = fmt.Sprintf("u-b%02d-%03d", batchIdx, n)
			}
			keys := make([]string, 0, len(keySet))
			for k := range keySet {
				keys = append(keys, k)
			}
			batch := cowPrebuiltBulkTestMakeSortedBatch(keys, func(k string) string { return keySet[k] })
			for k, v := range keySet {
				expected[k] = v
			}

			var opts COWPrepareOptions
			if batchIdx%2 == 0 {
				pb, _ := cowPrebuiltBulkTestBuild(t, batch)
				opts.PrebuiltBulk = pb
			}
			p, err := w.Prepare(batch, opts)
			if err != nil {
				t.Fatalf("batch %d Prepare: %v", batchIdx, err)
			}
			delta, ok := p.LogicalSizeDelta()
			if !ok {
				t.Fatalf("batch %d LogicalSizeDelta overflow", batchIdx)
			}
			cumLogical += delta
			next := p.Publish()
			ret := root.Release()
			ret.Drain()
			root = next
		}

		// 8th batch: brand-new keys interleaved across the entire key range,
		// triggering 8-way compaction where tailRuns have internal duplicates!
		newKeys := make([]string, 96)
		for i := range newKeys {
			newKeys[i] = fmt.Sprintf("k/%05d/brandnew-%03d", i*5, i)
		}
		batch8 := cowPrebuiltBulkTestMakeSortedBatch(newKeys, func(k string) string {
			return "brandnew-val-" + k
		})
		for _, m := range batch8 {
			expected[string(m.Key)] = string(m.Value)
		}
		pb8, _ := cowPrebuiltBulkTestBuild(t, batch8)
		est8, err := w.Estimate(batch8, COWPrepareOptions{KnownBrandNewKeys: true, PrebuiltBulk: pb8})
		if err != nil {
			t.Fatalf("batch8 Estimate: %v", err)
		}
		p8, err := w.Prepare(batch8, COWPrepareOptions{KnownBrandNewKeys: true, PrebuiltBulk: pb8})
		if err != nil {
			t.Fatalf("batch8 Prepare: %v", err)
		}
		if p8.Charge() != est8 {
			t.Fatalf("batch8 Charge=%+v != Estimate=%+v", p8.Charge(), est8)
		}
		delta8, ok := p8.LogicalSizeDelta()
		if !ok {
			t.Fatal("batch8 LogicalSizeDelta overflow")
		}
		cumLogical += delta8
		next := p8.Publish()
		ret := root.Release()
		ret.Drain()
		root = next

		if root.bulk == nil || len(root.bulk.runs) != 1 || root.bulk.runs[0].tier != 1 {
			t.Fatalf("expected 1 tier-1 compacted run, got %+v", root.bulk)
		}
		if wantLog := cowPrebuiltBulkTestLogicalTotal(expected); cumLogical != wantLog {
			t.Fatalf("cumLogical=%d, want %d", cumLogical, wantLog)
		}
		cowPrebuiltBulkTestVerifyRoot(t, root, expected)
	})

	t.Run("randomized_varied_K_equivalence", func(t *testing.T) {
		// Verify loser tree & disjoint paths across diverse K = numTail + 1
		// (powers of two and non-powers of two up to cowBulkMaxRuns + 1).
		rng := rand.New(rand.NewSource(7205))
		kValues := []int{2, 3, 4, 5, 7, 8, 9, 13, 15, 22, cowBulkMaxRuns + 1}
		for _, kTotal := range kValues {
			numTail := kTotal - 1
			for trial := 0; trial < 4; trial++ {
				disjointMode := trial == 0
				outOfOrderDisjoint := trial == 1

				tailRuns := make([]cowBulkRun, numTail)
				ref := make(map[string]cowValue)
				mergeMaxLen := 0

				// Generate block order for disjoint tests.
				perm := rng.Perm(kTotal)
				for r := 0; r < numTail; r++ {
					runLen := 1 + rng.Intn(40)
					keySet := make(map[string]struct{}, runLen)
					for len(keySet) < runLen {
						var k string
						if disjointMode {
							k = fmt.Sprintf("d%02d/%05d", r, rng.Intn(500))
						} else if outOfOrderDisjoint {
							k = fmt.Sprintf("d%02d/%05d", perm[r], rng.Intn(500))
						} else {
							// Heavy overlap and duplicates across tailRuns.
							if rng.Intn(25) == 0 {
								k = ""
							} else {
								k = fmt.Sprintf("k/%03d", rng.Intn(60))
							}
						}
						keySet[k] = struct{}{}
					}
					keys := make([]string, 0, len(keySet))
					for k := range keySet {
						keys = append(keys, k)
					}
					sort.Strings(keys)
					entries := make([]cowDeltaEntry, len(keys))
					for i, k := range keys {
						v := cowEncodeValue(COWMutation{
							Key:   []byte(k),
							Value: []byte(fmt.Sprintf("r%02d-t%d-%03d", r, trial, i)),
							Flags: node.FlagInline,
						})
						entries[i] = cowDeltaEntry{key: k, value: v}
						ref[k] = v // ascending r => newest run wins
					}
					tailRuns[r] = cowBulkRun{
						minKey:  entries[0].key,
						maxKey:  entries[len(entries)-1].key,
						entries: entries,
						tier:    0,
					}
					mergeMaxLen += len(entries)
				}

				// New prebuilt batch strictly brand-new vs ref.
				newLen := 1 + rng.Intn(40)
				newKeySet := make(map[string]struct{}, newLen)
				for len(newKeySet) < newLen {
					var k string
					if disjointMode {
						k = fmt.Sprintf("d%02d/%05d", numTail, rng.Intn(500))
					} else if outOfOrderDisjoint {
						k = fmt.Sprintf("d%02d/%05d", perm[numTail], rng.Intn(500))
					} else {
						k = fmt.Sprintf("k/%03d/new-%04d", rng.Intn(60), rng.Intn(10000))
					}
					if _, exists := ref[k]; !exists {
						newKeySet[k] = struct{}{}
					}
				}
				newKeys := make([]string, 0, len(newKeySet))
				for k := range newKeySet {
					newKeys = append(newKeys, k)
				}
				newBatch := cowPrebuiltBulkTestMakeSortedBatch(newKeys, func(k string) string {
					return "new-" + k
				})
				pb := BuildCOWPrebuiltBulk(newBatch, 1<<20)
				for _, de := range pb.entries {
					ref[de.key] = de.value
				}
				mergeMaxLen += len(newBatch)

				oldBulk := &cowBulkRuns{
					runs:   tailRuns,
					count:  mergeMaxLen - len(newBatch),
					minKey: tailRuns[0].minKey,
					maxKey: tailRuns[0].maxKey,
				}
				for i := range tailRuns {
					if tailRuns[i].minKey < oldBulk.minKey {
						oldBulk.minKey = tailRuns[i].minKey
					}
					if tailRuns[i].maxKey > oldBulk.maxKey {
						oldBulk.maxKey = tailRuns[i].maxKey
					}
				}
				plan := cowBulkAppendPlan{
					mergeStart:  0,
					mergeMaxLen: mergeMaxLen,
					outRuns:     1,
					outTier:     1,
					compact:     true,
					nodeCharge:  cowBulkRunsHeaderCharge(1) + cowDeltaCharge(mergeMaxLen),
				}
				priv := new(btree.Map[string, cowValue])
				nextBulk, added, logicalDelta, charge := cowBulkBuildAppend(
					priv, "", false, oldBulk, newBatch, plan, 1<<20, true, pb,
				)
				if added != len(newBatch) {
					t.Fatalf("K=%d trial=%d: added=%d want %d", kTotal, trial, added, len(newBatch))
				}
				if logicalDelta != pb.logicalDelta {
					t.Fatalf("K=%d trial=%d: logicalDelta=%+v want %+v", kTotal, trial, logicalDelta, pb.logicalDelta)
				}
				if charge != plan.nodeCharge {
					t.Fatalf("K=%d trial=%d: charge=%d want %d", kTotal, trial, charge, plan.nodeCharge)
				}
				got := nextBulk.runs[0].entries
				if len(got) != len(ref) {
					t.Fatalf("K=%d trial=%d: merged len=%d want %d", kTotal, trial, len(got), len(ref))
				}
				wantKeys := make([]string, 0, len(ref))
				for k := range ref {
					wantKeys = append(wantKeys, k)
				}
				sort.Strings(wantKeys)
				for i, k := range wantKeys {
					if got[i].key != k || got[i].value != ref[k] {
						t.Fatalf("K=%d trial=%d entry[%d]=(%q,%q) want (%q,%q)",
							kTotal, trial, i, got[i].key, got[i].value, k, ref[k])
					}
				}
				if nextBulk.minKey != wantKeys[0] || nextBulk.maxKey != wantKeys[len(wantKeys)-1] {
					t.Fatalf("K=%d trial=%d min/max=(%q,%q) want (%q,%q)",
						kTotal, trial, nextBulk.minKey, nextBulk.maxKey, wantKeys[0], wantKeys[len(wantKeys)-1])
				}
				if nextBulk.count != len(ref) {
					t.Fatalf("K=%d trial=%d count=%d want %d", kTotal, trial, nextBulk.count, len(ref))
				}
			}
		}
	})
}

func TestCOWPrebuiltBulkCompactNonPrebuiltAndOverwriteFallback(t *testing.T) {
	b, w := cowPrebuiltBulkTestNewWriter(t)
	var root *COWRoot
	defer func() {
		if root != nil {
			ret := root.Release()
			ret.Drain()
		}
		ret := w.Close()
		ret.Drain()
		b.Close()
		if got := b.Stats(); got.TotalBytes != 0 {
			t.Fatalf("leaked budget stats: %+v", got)
		}
	}()

	expected := make(map[string]string)
	seed := make([]COWMutation, cowBulkMinTreeEntries)
	for i := range seed {
		k := fmt.Sprintf("k/%05d", i*2)
		v := fmt.Sprintf("seed-%04d", i)
		seed[i] = COWMutation{Key: []byte(k), Value: []byte(v), Flags: node.FlagInline}
		expected[k] = v
	}
	p0, err := w.Prepare(seed, COWPrepareOptions{})
	if err != nil {
		t.Fatalf("Prepare(seed): %v", err)
	}
	cumLogical, _ := p0.LogicalSizeDelta()
	root = p0.Publish()

	// Round 1 (batches 0..7): prebuilt == nil with overwrites across tailRuns & private.
	for batchIdx := 0; batchIdx < cowBulkTierFanout; batchIdx++ {
		keys := make([]string, 64)
		for i := range keys {
			if i < 20 {
				keys[i] = fmt.Sprintf("k/%05d", i*2) // shadows private & earlier tailRuns
			} else {
				keys[i] = fmt.Sprintf("k/%05d/np%02d", i*3, batchIdx)
			}
		}
		batch := cowPrebuiltBulkTestMakeSortedBatch(keys, func(k string) string {
			return fmt.Sprintf("np-b%02d-%s", batchIdx, k)
		})
		for _, m := range batch {
			expected[string(m.Key)] = string(m.Value)
		}
		p, err := w.Prepare(batch, COWPrepareOptions{KnownBrandNewKeys: false, PrebuiltBulk: nil})
		if err != nil {
			t.Fatalf("round1 batch %d Prepare: %v", batchIdx, err)
		}
		delta, _ := p.LogicalSizeDelta()
		cumLogical += delta
		next := p.Publish()
		ret := root.Release()
		ret.Drain()
		root = next
	}
	if wantLog := cowPrebuiltBulkTestLogicalTotal(expected); cumLogical != wantLog {
		t.Fatalf("round1 cumLogical=%d, want %d", cumLogical, wantLog)
	}
	cowPrebuiltBulkTestVerifyRoot(t, root, expected)

	// Round 2 (batches 8..15): PrebuiltBulk != nil with KnownBrandNewKeys=false
	// overwriting keys in tailRuns, older tier-1 run, and private.
	var consumedPB *COWPrebuiltBulk
	for batchIdx := 0; batchIdx < cowBulkTierFanout; batchIdx++ {
		keys := make([]string, 64)
		for i := range keys {
			if i < 24 {
				keys[i] = fmt.Sprintf("k/%05d", i*2) // overwrites private + tier-1 + tailRuns
			} else {
				keys[i] = fmt.Sprintf("k/%05d/r2-%02d", i*5, batchIdx)
			}
		}
		batch := cowPrebuiltBulkTestMakeSortedBatch(keys, func(k string) string {
			return fmt.Sprintf("r2-b%02d-%s", batchIdx, k)
		})
		for _, m := range batch {
			expected[string(m.Key)] = string(m.Value)
		}
		pb, _ := cowPrebuiltBulkTestBuild(t, batch)
		consumedPB = pb
		p, err := w.Prepare(batch, COWPrepareOptions{KnownBrandNewKeys: false, PrebuiltBulk: pb})
		if err != nil {
			t.Fatalf("round2 batch %d Prepare: %v", batchIdx, err)
		}
		delta, _ := p.LogicalSizeDelta()
		cumLogical += delta
		next := p.Publish()
		ret := root.Release()
		ret.Drain()
		root = next
	}
	if wantLog := cowPrebuiltBulkTestLogicalTotal(expected); cumLogical != wantLog {
		t.Fatalf("round2 cumLogical=%d, want %d", cumLogical, wantLog)
	}
	cowPrebuiltBulkTestVerifyRoot(t, root, expected)

	// Round 3 (batches 16..23): retry safety on compacting 8th batch using an
	// already-consumed PrebuiltBulk must fall back cleanly to encoding entries.
	for batchIdx := 0; batchIdx < cowBulkTierFanout; batchIdx++ {
		keys := make([]string, 64)
		for i := range keys {
			keys[i] = fmt.Sprintf("z/r3/b%02d/%04d", batchIdx, i)
		}
		batch := cowPrebuiltBulkTestMakeSortedBatch(keys, func(k string) string {
			return fmt.Sprintf("r3-%d", batchIdx)
		})
		for _, m := range batch {
			expected[string(m.Key)] = string(m.Value)
		}
		opts := COWPrepareOptions{KnownBrandNewKeys: true}
		if batchIdx == cowBulkTierFanout-1 {
			// Pass already-consumed prebuilt on the compacting 8th batch.
			opts.PrebuiltBulk = consumedPB
		} else {
			pb, _ := cowPrebuiltBulkTestBuild(t, batch)
			opts.PrebuiltBulk = pb
		}
		p, err := w.Prepare(batch, opts)
		if err != nil {
			t.Fatalf("round3 batch %d Prepare: %v", batchIdx, err)
		}
		delta, _ := p.LogicalSizeDelta()
		cumLogical += delta
		next := p.Publish()
		ret := root.Release()
		ret.Drain()
		root = next
	}
	if wantLog := cowPrebuiltBulkTestLogicalTotal(expected); cumLogical != wantLog {
		t.Fatalf("round3 cumLogical=%d, want %d", cumLogical, wantLog)
	}
	cowPrebuiltBulkTestVerifyRoot(t, root, expected)
}

func TestCOWPrebuiltBulkCompact8WaySingleElementAndZeroExtraAllocs(t *testing.T) {
	t.Run("8way_single_element_all_tail_dupes_empty_key", func(t *testing.T) {
		// Exercises the specialized numRuns==8 loop exhausting on iteration 0
		// while all 7 older tailRuns share the empty key "" and only newest wins.
		tailRuns := make([]cowBulkRun, cowBulkTierFanout-1)
		for r := 0; r < cowBulkTierFanout-1; r++ {
			val := cowEncodeValue(COWMutation{
				Key:   []byte(""),
				Value: []byte(fmt.Sprintf("tail-%d", r)),
				Flags: node.FlagInline,
			})
			tailRuns[r] = cowBulkRun{
				minKey:  "",
				maxKey:  "",
				entries: []cowDeltaEntry{{key: "", value: val}},
				tier:    0,
			}
		}
		oldBulk := &cowBulkRuns{
			runs:   tailRuns,
			count:  cowBulkTierFanout - 1,
			minKey: "",
			maxKey: "",
		}
		newBatch := []COWMutation{{Key: []byte("a"), Value: []byte("new-a"), Flags: node.FlagInline}}
		pb := BuildCOWPrebuiltBulk(newBatch, 1<<16)
		plan := cowBulkAppendPlan{
			mergeStart:  0,
			mergeMaxLen: cowBulkTierFanout,
			outRuns:     1,
			outTier:     1,
			compact:     true,
			nodeCharge:  cowBulkRunsHeaderCharge(1) + cowDeltaCharge(cowBulkTierFanout),
		}
		priv := new(btree.Map[string, cowValue])
		nextBulk, added, logicalDelta, charge := cowBulkBuildAppend(
			priv, "", false, oldBulk, newBatch, plan, 1<<16, true, pb,
		)
		if added != 1 || logicalDelta != pb.logicalDelta || charge != plan.nodeCharge {
			t.Fatalf("unexpected accounting: added=%d delta=%+v charge=%d", added, logicalDelta, charge)
		}
		got := nextBulk.runs[0].entries
		if len(got) != 2 {
			t.Fatalf("len(merged)=%d, want 2: %+v", len(got), got)
		}
		if got[0].key != "" || got[0].value != tailRuns[cowBulkTierFanout-2].entries[0].value {
			t.Fatalf("got[0]=(%q,%q), want newest tail empty-key entry", got[0].key, got[0].value)
		}
		if got[1].key != "a" || got[1].value != pb.entries[0].value {
			t.Fatalf("got[1]=(%q,%q), want new entry", got[1].key, got[1].value)
		}
	})

	t.Run("zero_extra_allocs_disjoint_and_overlapping", func(t *testing.T) {
		if testRaceEnabled {
			t.Skip("allocation count check skipped under -race")
		}
		for _, mode := range []string{"disjoint", "disjoint_ooo", "overlapping"} {
			t.Run(mode, func(t *testing.T) {
				const runSize = 128
				oooOrder := [cowBulkTierFanout]int{5, 2, 7, 0, 4, 1, 6, 3}
				makeKeys := func(runIdx int) []string {
					keys := make([]string, runSize)
					switch mode {
					case "disjoint":
						for i := 0; i < runSize; i++ {
							keys[i] = fmt.Sprintf("d/%08d", runIdx*runSize+i)
						}
					case "disjoint_ooo":
						for i := 0; i < runSize; i++ {
							keys[i] = fmt.Sprintf("d/%08d", oooOrder[runIdx]*runSize+i)
						}
					case "overlapping":
						for i := 0; i < runSize; i++ {
							keys[i] = fmt.Sprintf("o/%05d/%02d/%04d", (i*97+runIdx*13)%1000, runIdx, i)
						}
						sort.Strings(keys)
					}
					return keys
				}

				oldRuns := make([]cowBulkRun, cowBulkTierFanout-1)
				for r := 0; r < cowBulkTierFanout-1; r++ {
					keys := makeKeys(r)
					ents := make([]cowDeltaEntry, len(keys))
					for i, k := range keys {
						ents[i] = cowDeltaEntry{key: k, value: cowEncodeValue(COWMutation{Key: []byte(k), Flags: node.FlagInline})}
					}
					oldRuns[r] = cowBulkRun{minKey: ents[0].key, maxKey: ents[len(ents)-1].key, entries: ents, tier: 0}
				}
				oldBulk := &cowBulkRuns{runs: oldRuns, count: (cowBulkTierFanout - 1) * runSize, minKey: oldRuns[0].minKey, maxKey: oldRuns[0].maxKey}
				for i := range oldRuns {
					if oldRuns[i].minKey < oldBulk.minKey {
						oldBulk.minKey = oldRuns[i].minKey
					}
					if oldRuns[i].maxKey > oldBulk.maxKey {
						oldBulk.maxKey = oldRuns[i].maxKey
					}
				}
				newKeys := makeKeys(cowBulkTierFanout - 1)
				newBatch := make([]COWMutation, len(newKeys))
				for i, k := range newKeys {
					newBatch[i] = COWMutation{Key: []byte(k), Flags: node.FlagInline}
				}
				payloadCharge, _, ok := MeasureCOWPrebuiltBulk(newBatch)
				if !ok {
					t.Fatal("MeasureCOWPrebuiltBulk failed")
				}
				pb := BuildCOWPrebuiltBulk(newBatch, payloadCharge)
				plan, ok := cowBulkPlanAppend(oldBulk, len(newBatch))
				if !ok || !plan.compact {
					t.Fatalf("unexpected plan: %+v ok=%v", plan, ok)
				}
				priv := new(btree.Map[string, cowValue])

				allocs := testing.AllocsPerRun(20, func() {
					pb.consumed.Store(false)
					next, added, _, _ := cowBulkBuildAppend(
						priv, "", false, oldBulk, newBatch, plan, payloadCharge, true, pb,
					)
					if added != runSize || next.count != cowBulkTierFanout*runSize {
						t.Fatalf("unexpected result: added=%d count=%d", added, next.count)
					}
					cowBulkBenchSink = next
				})
				// Exactly 3 allocations: merged slice, outRuns slice, and *cowBulkRuns struct.
				if allocs != 3 {
					t.Fatalf("%s: cowBulkBuildAppend allocated %.1f times/op, want 3 (zero extra heap allocs)", mode, allocs)
				}
			})
		}
	})
}

var cowBulkBenchSink *cowBulkRuns

func BenchmarkCOWBulkCompactPrebuilt8Way(b *testing.B) {
	type benchCase struct {
		name    string
		runSize int
		mode    string // "disjoint", "disjoint_ooo", "overlapping"
	}
	cases := []benchCase{
		{name: "disjoint/8x2500", runSize: 2500, mode: "disjoint"},
		{name: "disjoint/8x20000", runSize: 20000, mode: "disjoint"},
		{name: "disjoint_ooo/8x2500", runSize: 2500, mode: "disjoint_ooo"},
		{name: "overlapping/8x2500", runSize: 2500, mode: "overlapping"},
		{name: "overlapping/8x20000", runSize: 20000, mode: "overlapping"},
	}

	oooOrder := [cowBulkTierFanout]int{5, 2, 7, 0, 4, 1, 6, 3}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			priv := new(btree.Map[string, cowValue])
			oldRuns := make([]cowBulkRun, cowBulkTierFanout-1)
			makeKeys := func(runIdx int) []string {
				keys := make([]string, tc.runSize)
				switch tc.mode {
				case "disjoint":
					base := runIdx * tc.runSize
					for i := 0; i < tc.runSize; i++ {
						keys[i] = fmt.Sprintf("doc/%010d", base+i)
					}
				case "disjoint_ooo":
					base := oooOrder[runIdx] * tc.runSize
					for i := 0; i < tc.runSize; i++ {
						keys[i] = fmt.Sprintf("doc/%010d", base+i)
					}
				case "overlapping":
					for i := 0; i < tc.runSize; i++ {
						// Realistic secondary-index key distribution interleaved across all 8 runs.
						keys[i] = fmt.Sprintf("idx/f01/%06d/%02d/%06d", (i*2654435761+runIdx*97)%1000000, runIdx, i)
					}
					sort.Strings(keys)
				}
				return keys
			}

			for r := 0; r < cowBulkTierFanout-1; r++ {
				keys := makeKeys(r)
				entries := make([]cowDeltaEntry, len(keys))
				for i, k := range keys {
					entries[i] = cowDeltaEntry{
						key:   k,
						value: cowEncodeValue(COWMutation{Key: []byte(k), Flags: node.FlagInline}),
					}
				}
				oldRuns[r] = cowBulkRun{
					minKey:  entries[0].key,
					maxKey:  entries[len(entries)-1].key,
					entries: entries,
					tier:    0,
				}
			}
			oldBulk := &cowBulkRuns{
				runs:   oldRuns,
				count:  (cowBulkTierFanout - 1) * tc.runSize,
				minKey: oldRuns[0].minKey,
				maxKey: oldRuns[0].maxKey,
			}
			for i := range oldRuns {
				if oldRuns[i].minKey < oldBulk.minKey {
					oldBulk.minKey = oldRuns[i].minKey
				}
				if oldRuns[i].maxKey > oldBulk.maxKey {
					oldBulk.maxKey = oldRuns[i].maxKey
				}
			}

			newKeys := makeKeys(cowBulkTierFanout - 1)
			newBatch := make([]COWMutation, len(newKeys))
			for i, k := range newKeys {
				newBatch[i] = COWMutation{Key: []byte(k), Flags: node.FlagInline}
			}
			payloadCharge, _, ok := MeasureCOWPrebuiltBulk(newBatch)
			if !ok {
				b.Fatalf("MeasureCOWPrebuiltBulk failed")
			}
			pb := BuildCOWPrebuiltBulk(newBatch, payloadCharge)
			plan, ok := cowBulkPlanAppend(oldBulk, len(newBatch))
			if !ok || !plan.compact {
				b.Fatalf("expected compacting plan, got %+v ok=%v", plan, ok)
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				pb.consumed.Store(false)
				next, added, _, _ := cowBulkBuildAppend(
					priv, "", false, oldBulk, newBatch, plan, payloadCharge, true, pb,
				)
				if added != tc.runSize {
					b.Fatalf("added=%d want %d", added, tc.runSize)
				}
				cowBulkBenchSink = next
			}
		})
	}
}
