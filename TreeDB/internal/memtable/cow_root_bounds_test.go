package memtable

import (
	"fmt"
	"testing"

	"github.com/snissn/gomap/TreeDB/node"
)

func cowRootBoundsNewBudget(t testing.TB) *COWBudget {
	t.Helper()
	limits := DefaultCOWLimits()
	limits.MaxInFlightBytes = 64 << 20
	limits.MaxGenerationBytes = 64 << 20
	limits.MaxRetiredBytes = 128 << 20
	b, err := NewCOWBudget(limits)
	if err != nil {
		t.Fatalf("NewCOWBudget: %v", err)
	}
	t.Cleanup(func() { b.Close() })
	return b
}

func TestCOWRootBoundsTombstonesAndLayers(t *testing.T) {
	b := cowRootBoundsNewBudget(t)
	w, err := NewCOWWriter(b)
	if err != nil {
		t.Fatalf("NewCOWWriter: %v", err)
	}
	defer func() {
		ret := w.Close()
		ret.Drain()
	}()

	// 1. Empty root
	pEmpty, err := w.Prepare(nil, COWPrepareOptions{})
	if err != nil {
		t.Fatalf("Prepare empty: %v", err)
	}
	rEmpty := pEmpty.Publish()
	defer func() {
		ret := rEmpty.Release()
		ret.Drain()
	}()
	if k, ok := rEmpty.MinKey(); ok || k != "" {
		t.Fatalf("empty MinKey=(%q, %v), want (\"\", false)", k, ok)
	}
	if k, ok := rEmpty.MaxKey(); ok || k != "" {
		t.Fatalf("empty MaxKey=(%q, %v), want (\"\", false)", k, ok)
	}
	if _, ok := rEmpty.Get([]byte("any")); ok {
		t.Fatalf("empty Get returned hit")
	}

	// 2. Single tombstone entry (must be covered by MinKey and MaxKey)
	pSingle, err := w.Prepare([]COWMutation{{
		Key:   []byte("k-mid"),
		Flags: node.FlagTombstone,
	}}, COWPrepareOptions{})
	if err != nil {
		t.Fatalf("Prepare single tombstone: %v", err)
	}
	rSingle := pSingle.Publish()
	defer func() {
		ret := rSingle.Release()
		ret.Drain()
	}()
	if k, ok := rSingle.MinKey(); !ok || k != "k-mid" {
		t.Fatalf("single tombstone MinKey=(%q, %v), want (\"k-mid\", true)", k, ok)
	}
	if k, ok := rSingle.MaxKey(); !ok || k != "k-mid" {
		t.Fatalf("single tombstone MaxKey=(%q, %v), want (\"k-mid\", true)", k, ok)
	}
	if rec, ok := rSingle.Get([]byte("k-mid")); !ok || rec.Flags != node.FlagTombstone {
		t.Fatalf("single tombstone Get=(%+v, %v), want FlagTombstone", rec, ok)
	}

	// 3. Populate bulk/tree layer with interior keys, then add tombstones at new min and max in delta/l1.
	batch := make([]COWMutation, 128)
	for i := range batch {
		batch[i] = COWMutation{
			Key:   []byte(fmt.Sprintf("k-%04d", i+100)),
			Value: []byte("val"),
		}
	}
	pBatch, err := w.Prepare(batch, COWPrepareOptions{})
	if err != nil {
		t.Fatalf("Prepare batch: %v", err)
	}
	rBatch := pBatch.Publish()
	defer func() {
		ret := rBatch.Release()
		ret.Drain()
	}()
	if k, ok := rBatch.MinKey(); !ok || k != "k-0100" {
		t.Fatalf("batch MinKey=(%q, %v), want (\"k-0100\", true)", k, ok)
	}
	if k, ok := rBatch.MaxKey(); !ok || k != "k-mid" {
		t.Fatalf("batch MaxKey=(%q, %v), want (\"k-mid\", true)", k, ok)
	}

	// Add tombstones at strictly smaller and strictly larger keys (lands in delta).
	pMinTomb, err := w.Prepare([]COWMutation{{
		Key:   []byte("a-min-tombstone"),
		Flags: node.FlagTombstone,
	}}, COWPrepareOptions{})
	if err != nil {
		t.Fatalf("Prepare min tombstone: %v", err)
	}
	rMinTomb := pMinTomb.Publish()
	defer func() {
		ret := rMinTomb.Release()
		ret.Drain()
	}()

	pMaxTomb, err := w.Prepare([]COWMutation{{
		Key:   []byte("z-max-tombstone"),
		Flags: node.FlagTombstone,
	}}, COWPrepareOptions{})
	if err != nil {
		t.Fatalf("Prepare max tombstone: %v", err)
	}
	rMaxTomb := pMaxTomb.Publish()
	defer func() {
		ret := rMaxTomb.Release()
		ret.Drain()
	}()

	if k, ok := rMaxTomb.MinKey(); !ok || k != "a-min-tombstone" {
		t.Fatalf("with min/max tombstones MinKey=(%q, %v), want (\"a-min-tombstone\", true)", k, ok)
	}
	if k, ok := rMaxTomb.MaxKey(); !ok || k != "z-max-tombstone" {
		t.Fatalf("with min/max tombstones MaxKey=(%q, %v), want (\"z-max-tombstone\", true)", k, ok)
	}
	if rec, ok := rMaxTomb.Get([]byte("a-min-tombstone")); !ok || rec.Flags != node.FlagTombstone {
		t.Fatalf("Get min tombstone=(%+v, %v), want FlagTombstone", rec, ok)
	}
	if rec, ok := rMaxTomb.Get([]byte("z-max-tombstone")); !ok || rec.Flags != node.FlagTombstone {
		t.Fatalf("Get max tombstone=(%+v, %v), want FlagTombstone", rec, ok)
	}
	if _, ok := rMaxTomb.Get([]byte("0-before-min")); ok {
		t.Fatalf("Get before min unexpectedly hit")
	}
	if _, ok := rMaxTomb.Get([]byte("zz-after-max")); ok {
		t.Fatalf("Get after max unexpectedly hit")
	}

	// Push enough single-key writes to spill delta into L1 and verify bounds include L1 tombstones.
	var rL1 *COWRoot
	for i := 0; i < cowDeltaL0MaxEntries+4; i++ {
		mut := COWMutation{
			Key:   []byte(fmt.Sprintf("m-%04d", i)),
			Value: []byte("l1-val"),
		}
		if i == 0 {
			mut = COWMutation{Key: []byte("00-l1-min-tomb"), Flags: node.FlagTombstone}
		} else if i == 1 {
			mut = COWMutation{Key: []byte("zz-l1-max-tomb"), Flags: node.FlagTombstone}
		}
		p, err := w.Prepare([]COWMutation{mut}, COWPrepareOptions{})
		if err != nil {
			t.Fatalf("Prepare L1 step %d: %v", i, err)
		}
		if rL1 != nil {
			ret := rL1.Release()
			ret.Drain()
		}
		rL1 = p.Publish()
	}
	defer func() {
		if rL1 != nil {
			ret := rL1.Release()
			ret.Drain()
		}
	}()
	if k, ok := rL1.MinKey(); !ok || k != "00-l1-min-tomb" {
		t.Fatalf("L1 MinKey=(%q, %v), want (\"00-l1-min-tomb\", true)", k, ok)
	}
	if k, ok := rL1.MaxKey(); !ok || k != "zz-l1-max-tomb" {
		t.Fatalf("L1 MaxKey=(%q, %v), want (\"zz-l1-max-tomb\", true)", k, ok)
	}
	if rec, ok := rL1.Get([]byte("00-l1-min-tomb")); !ok || rec.Flags != node.FlagTombstone {
		t.Fatalf("Get L1 min tombstone=(%+v, %v), want FlagTombstone", rec, ok)
	}
	if rec, ok := rL1.Get([]byte("zz-l1-max-tomb")); !ok || rec.Flags != node.FlagTombstone {
		t.Fatalf("Get L1 max tombstone=(%+v, %v), want FlagTombstone", rec, ok)
	}
}

func TestCOWRootBoundsAndGetWithBulkLayer(t *testing.T) {
	b := cowRootBoundsNewBudget(t)
	w, err := NewCOWWriter(b)
	if err != nil {
		t.Fatalf("NewCOWWriter: %v", err)
	}
	defer func() {
		ret := w.Close()
		ret.Drain()
	}()

	// Seed the backing B-tree with cowBulkMinTreeEntries keys in the middle range.
	seed := make([]COWMutation, cowBulkMinTreeEntries)
	for i := range seed {
		seed[i] = COWMutation{
			Key:   []byte(fmt.Sprintf("m-%05d", i)),
			Value: []byte("seed"),
		}
	}
	pSeed, err := w.Prepare(seed, COWPrepareOptions{})
	if err != nil {
		t.Fatalf("Prepare seed: %v", err)
	}
	rSeed := pSeed.Publish()
	defer func() {
		ret := rSeed.Release()
		ret.Drain()
	}()

	// Append a sorted bulk batch spanning strictly smaller ("a-...") and strictly larger ("z-...")
	// keys than the backing B-tree, with tombstones at the bulk boundaries.
	bulkEntries := make([]COWMutation, cowBulkMinBatchEntries)
	bulkEntries[0] = COWMutation{Key: []byte("a-bulk-min-tomb"), Flags: node.FlagTombstone}
	for i := 1; i < len(bulkEntries)-1; i++ {
		bulkEntries[i] = COWMutation{
			Key:   []byte(fmt.Sprintf("b-%05d", i)),
			Value: []byte("bulk-v"),
		}
	}
	bulkEntries[len(bulkEntries)-1] = COWMutation{Key: []byte("z-bulk-max-tomb"), Flags: node.FlagTombstone}

	pBulk, err := w.Prepare(bulkEntries, COWPrepareOptions{KnownBrandNewKeys: true})
	if err != nil {
		t.Fatalf("Prepare bulk: %v", err)
	}
	r := pBulk.Publish()
	defer func() {
		ret := r.Release()
		ret.Drain()
	}()
	if r.bulk == nil {
		t.Fatalf("expected bulk run to be populated")
	}
	if k, ok := r.MinKey(); !ok || k != "a-bulk-min-tomb" {
		t.Fatalf("MinKey=(%q, %v), want (\"a-bulk-min-tomb\", true)", k, ok)
	}
	if k, ok := r.MaxKey(); !ok || k != "z-bulk-max-tomb" {
		t.Fatalf("MaxKey=(%q, %v), want (\"z-bulk-max-tomb\", true)", k, ok)
	}
	if rec, ok := r.Get([]byte("a-bulk-min-tomb")); !ok || rec.Flags != node.FlagTombstone {
		t.Fatalf("Get min bulk tombstone=(%+v, %v), want FlagTombstone", rec, ok)
	}
	if rec, ok := r.Get([]byte("z-bulk-max-tomb")); !ok || rec.Flags != node.FlagTombstone {
		t.Fatalf("Get max bulk tombstone=(%+v, %v), want FlagTombstone", rec, ok)
	}
	if rec, ok := r.Get([]byte("m-00010")); !ok || rec.Value != "seed" {
		t.Fatalf("Get tree key=(%+v, %v), want seed", rec, ok)
	}
	if _, ok := r.Get([]byte("0-before-all")); ok {
		t.Fatalf("Get before all unexpectedly hit")
	}
	if _, ok := r.Get([]byte("zz-after-all")); ok {
		t.Fatalf("Get after all unexpectedly hit")
	}
}
