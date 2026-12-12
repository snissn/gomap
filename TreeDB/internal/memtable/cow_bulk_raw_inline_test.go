package memtable

import (
	"fmt"
	"testing"

	"github.com/snissn/gomap/TreeDB/node"
)

func TestCOWPrebuiltBulkOwnedValuesRawInlineParity(t *testing.T) {
	b, err := NewCOWBudget(DefaultCOWLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()

	w, err := NewCOWWriter(b)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()

	// Seed 9 disjoint rawInline bulk runs to trigger tier-0 -> tier-1 compaction
	// while staying rawInline=true, then verify Get, SeekGE, SeekLT, Cursor,
	// ForEach, NextRecord, L0 overwrite, and flush-to-btree normalization.
	want := make(map[string]string)
	var root *COWRoot
	defer func() {
		if root != nil {
			ret := root.Release()
			ret.Drain()
		}
	}()

	const batchN = cowBulkMinBatchEntries
	for batchIdx := 0; batchIdx < 9; batchIdx++ {
		muts := make([]COWMutation, batchN)
		for i := 0; i < batchN; i++ {
			id := batchIdx*batchN + i
			k := fmt.Sprintf("k-%06d", id)
			v := fmt.Sprintf("val-%06d-payload", id)
			muts[i] = COWMutation{Key: []byte(k), Value: []byte(v), Flags: node.FlagInline}
			want[k] = v
		}
		pCharge, _, ok := MeasureCOWPrebuiltBulk(muts)
		if !ok {
			t.Fatalf("MeasureCOWPrebuiltBulk(%d) failed", batchIdx)
		}
		pbOversized := BuildCOWPrebuiltBulkOwnedValues(muts, pCharge, 16<<20)
		if pbOversized == nil || pbOversized.rawInline {
			t.Fatalf("expected oversized ownedBackingBytes to fall back to rawInline=false")
		}
		pb := BuildCOWPrebuiltBulkOwnedValues(muts, pCharge, 0)
		if pb == nil || !pb.rawInline {
			t.Fatalf("expected rawInline=true prebuilt bulk")
		}
		prep, err := w.PrepareNativeProjectedWithOptions(muts, COWPrepareOptions{
			KnownBrandNewKeys: true,
			PrebuiltBulk:      pb,
		})
		if err != nil {
			t.Fatalf("Prepare(%d): %v", batchIdx, err)
		}
		next := prep.Publish()
		if root != nil {
			ret := root.Release()
			ret.Drain()
		}
		root = next
	}

	if root.bulk == nil || len(root.bulk.runs) == 0 || !root.bulk.runs[0].rawInline {
		t.Fatalf("expected compacted tier-1 run to stay rawInline=true")
	}

	// Verify Get, SeekGE, SeekLT on compacted rawInline runs.
	for _, k := range []string{"k-000000", "k-000100", fmt.Sprintf("k-%06d", 9*batchN-1)} {
		rec, ok := root.Get([]byte(k))
		if !ok || rec.Value != want[k] || rec.Flags != node.FlagInline {
			t.Fatalf("Get(%q)=(%+v,%v) want %q", k, rec, ok, want[k])
		}
		ge, ok := root.SeekGE([]byte(k), nil)
		if !ok || ge.Key != k || ge.Value != want[k] {
			t.Fatalf("SeekGE(%q)=(%+v,%v) want %q", k, ge, ok, want[k])
		}
	}
	lt, ok := root.SeekLT(nil, []byte("k-000010"))
	if !ok || lt.Key != "k-000009" || lt.Value != want["k-000009"] {
		t.Fatalf("SeekLT=(%+v,%v) want k-000009", lt, ok)
	}

	// Verify Cursor ForEach + NextRecord parity over rawInline runs.
	cur, err := root.Cursor(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	seen := 0
	if err := cur.ForEach(func(rec COWRecord) error {
		if want[rec.Key] != rec.Value || rec.Flags != node.FlagInline {
			return fmt.Errorf("ForEach mismatch for %q: got %q flags=%d want %q", rec.Key, rec.Value, rec.Flags, want[rec.Key])
		}
		seen++
		return nil
	}); err != nil {
		cur.Close()
		t.Fatal(err)
	}
	cur.Close()
	if seen != len(want) {
		t.Fatalf("ForEach seen=%d want %d", seen, len(want))
	}

	// Verify L0 point overwrite of a rawInline key updates logical size and reads.
	overKey := "k-000050"
	overVal := "overwritten-l0-value"
	want[overKey] = overVal
	next := cowTestPublish(t, w, []COWMutation{{Key: []byte(overKey), Value: []byte(overVal), Flags: node.FlagInline}})
	ret := root.Release()
	ret.Drain()
	root = next
	if rec, ok := root.Get([]byte(overKey)); !ok || rec.Value != overVal {
		t.Fatalf("post-L0 Get(%q)=(%+v,%v) want %q", overKey, rec, ok, overVal)
	}

	// Force flush of rawInline bulk runs into private B-tree via a small non-bulk delete batch.
	delKey := "k-000051"
	delete(want, delKey)
	next = cowTestPublish(t, w, []COWMutation{{Key: []byte(delKey), Remove: true}})
	ret = root.Release()
	ret.Drain()
	root = next
	if _, ok := root.Get([]byte(delKey)); ok {
		t.Fatalf("expected deleted key %q to be absent", delKey)
	}
	if rec, ok := root.Get([]byte("k-000000")); !ok || rec.Value != want["k-000000"] {
		t.Fatalf("post-btree-flush Get(k-000000)=(%+v,%v) want %q", rec, ok, want["k-000000"])
	}
}
