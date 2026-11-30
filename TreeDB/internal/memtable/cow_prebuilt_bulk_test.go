package memtable

import (
	"fmt"
	"testing"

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
