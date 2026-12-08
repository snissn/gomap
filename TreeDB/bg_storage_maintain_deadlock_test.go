package treedb

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

// TestCloseDoesNotDeadlockWithAutoCheckpointAndRetainedPrune verifies that
// DB.Close() unwinds promptly when CompactStorage (or bgStorageMaintainWorker)
// runs concurrently with Checkpoint() and retained value-log pruning in cached
// non-COW mode (snissn/gomap#6828).
func TestCloseDoesNotDeadlockWithAutoCheckpointAndRetainedPrune(t *testing.T) {
	dir := t.TempDir()
	opts := Options{
		Dir:                          dir,
		Durability:                   DurabilityWALOffRelaxed,
		FlushThreshold:               256 << 10,
		ValueLog:                     ValueLogOptions{PointerThreshold: 1},
		BackgroundCheckpointInterval: 25 * time.Millisecond,
	}
	db, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	val := bytes.Repeat([]byte("v"), 4096)
	for i := 0; i < 64; i++ {
		if err := db.Set([]byte(fmt.Sprintf("k-%04d", i)), val); err != nil {
			t.Fatalf("Set: %v", err)
		}
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	for i := 0; i < 32; i++ {
		if err := db.Delete([]byte(fmt.Sprintf("k-%04d", i))); err != nil {
			t.Fatalf("Delete: %v", err)
		}
	}

	// Exercise concurrent CompactStorage (with cancelable context) and
	// Checkpoint, then cancel CompactStorage and verify DB.Close() completes
	// promptly without deadlocking.
	ctx, cancel := context.WithCancel(context.Background())
	compactDone := make(chan error, 1)
	go func() {
		_, err := db.CompactStorage(ctx, CompactStorageOptions{Mode: CompactStorageQuick})
		compactDone <- err
	}()

	cpDone := make(chan error, 1)
	go func() {
		cpDone <- db.Checkpoint()
	}()

	time.Sleep(30 * time.Millisecond)
	cancel()

	select {
	case err := <-compactDone:
		if err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, ErrClosed) {
			t.Fatalf("CompactStorage unexpected error: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for canceled CompactStorage to unwind")
	}

	select {
	case err := <-cpDone:
		if err != nil && !errors.Is(err, ErrClosed) {
			t.Fatalf("Checkpoint unexpected error: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for Checkpoint to finish")
	}

	closeDone := make(chan error, 1)
	go func() {
		closeDone <- db.Close()
	}()
	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("Close: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for DB.Close()")
	}
}
