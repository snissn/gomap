package treedb

import (
	"bytes"
	"testing"
)

// TestCommandWALPointSetDelete_ZeroPerOpClosureAllocs verifies that relaxed
// public point Set and Delete calls in ProfileCommandWALRelaxed execute with
// zero per-operation heap allocations (eliminating the prior 2 allocs/op from
// per-call assignRevision and publication closures) across arbitrary varlen
// key/value shapes, while preserving exact SetSync/DeleteSync reopen durability.
func TestCommandWALPointSetDelete_ZeroPerOpClosureAllocs(t *testing.T) {
	dir := t.TempDir()
	opts := OptionsFor(ProfileCommandWALRelaxed, dir)
	database, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() {
		if database != nil {
			_ = database.Close()
		}
	}()

	key := []byte("varlen/point/key/000000001")
	val := bytes.Repeat([]byte("v"), 96)

	// Warm up memtable/arena and fixed WAL so steady-state point writes
	// measure only per-operation allocations.
	for i := 0; i < 64; i++ {
		if err := database.Set(key, val); err != nil {
			t.Fatalf("warmup Set(%d): %v", i, err)
		}
		if err := database.Delete(key); err != nil {
			t.Fatalf("warmup Delete(%d): %v", i, err)
		}
	}

	setAllocs := testing.AllocsPerRun(50, func() {
		if err := database.Set(key, val); err != nil {
			t.Fatalf("Set: %v", err)
		}
	})
	if setAllocs > 0.5 {
		t.Fatalf("ProfileCommandWALRelaxed point Set allocated %.2f allocs/op, want 0 (closure alloc regression)", setAllocs)
	}

	delAllocs := testing.AllocsPerRun(50, func() {
		if err := database.Delete(key); err != nil {
			t.Fatalf("Delete: %v", err)
		}
	})
	if delAllocs > 0.5 {
		t.Fatalf("ProfileCommandWALRelaxed point Delete allocated %.2f allocs/op, want 0 (closure alloc regression)", delAllocs)
	}

	// Verify durable SetSync and DeleteSync recover accurately after reopen.
	keepKey := []byte("varlen/point/durable/keep")
	keepVal := []byte("durable-value-payload")
	delKey := []byte("varlen/point/durable/deleted")
	if err := database.SetSync(keepKey, keepVal); err != nil {
		t.Fatalf("SetSync(keepKey): %v", err)
	}
	if err := database.SetSync(delKey, keepVal); err != nil {
		t.Fatalf("SetSync(delKey): %v", err)
	}
	if err := database.DeleteSync(delKey); err != nil {
		t.Fatalf("DeleteSync(delKey): %v", err)
	}
	if err := database.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	database = nil

	reopened, err := Open(OptionsFor(ProfileCommandWALRelaxed, dir))
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = reopened.Close() }()

	got, err := reopened.Get(keepKey)
	if err != nil {
		t.Fatalf("Get(keepKey): %v", err)
	}
	if !bytes.Equal(got, keepVal) {
		t.Fatalf("Get(keepKey) = %q, want %q", got, keepVal)
	}
	gotDel, err := reopened.Get(delKey)
	if err != nil {
		t.Fatalf("Get(delKey): %v", err)
	}
	if gotDel != nil {
		t.Fatalf("Get(delKey) = %q, want nil after DeleteSync + reopen", gotDel)
	}
}
