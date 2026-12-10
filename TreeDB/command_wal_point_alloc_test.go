package treedb

import (
	"bytes"
	"fmt"
	"testing"
)

// TestPublicCommandWALRelaxedPointWriteAllocBudget guards the relaxed point
// Set/Delete fast path against re-introducing per-op closure allocations
// across public group-commit registration, publish-barrier locking, and
// command-WAL rotation hooks.
func TestPublicCommandWALRelaxedPointWriteAllocBudget(t *testing.T) {
	opts := OptionsFor(ProfileCommandWALRelaxed, t.TempDir())
	opts.MemtableMode = "hash_sorted"
	db, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	// Use arbitrary non-8-byte keys so the budget holds for general workloads.
	keys := make([][]byte, 256)
	for i := range keys {
		keys[i] = []byte(fmt.Sprintf("general-point-key-%05d", i))
	}
	val := bytes.Repeat([]byte("v"), 128)

	// Warm up memtable arenas, shard maps, and fixed-WAL buffers.
	for i := range keys {
		if err := db.Set(keys[i], val); err != nil {
			t.Fatalf("warmup Set(%d): %v", i, err)
		}
	}

	idx := 0
	setAllocs := testing.AllocsPerRun(200, func() {
		k := keys[idx%len(keys)]
		idx++
		if err := db.Set(k, val); err != nil {
			t.Fatalf("Set: %v", err)
		}
	})
	delAllocs := testing.AllocsPerRun(200, func() {
		k := keys[idx%len(keys)]
		idx++
		if err := db.Delete(k); err != nil {
			t.Fatalf("Delete: %v", err)
		}
	})
	t.Logf("relaxed point allocs/op: Set=%.1f Delete=%.1f", setAllocs, delAllocs)

	// Previously Set/Delete incurred ~6-8 allocs/op from per-call closures
	// (appendFrame, revision wrapper, LockCommandWALPublishWithBarriers,
	// afterAppend). Keep a tight upper bound so those closures do not return.
	const maxAllocsPerOp = 2.0
	if setAllocs > maxAllocsPerOp {
		t.Fatalf("relaxed Set allocs/op=%.1f exceeds budget %.1f", setAllocs, maxAllocsPerOp)
	}
	if delAllocs > maxAllocsPerOp {
		t.Fatalf("relaxed Delete allocs/op=%.1f exceeds budget %.1f", delAllocs, maxAllocsPerOp)
	}
}
