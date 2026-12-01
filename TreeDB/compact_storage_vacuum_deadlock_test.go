package treedb

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	backenddb "github.com/snissn/gomap/TreeDB/db"
)

func TestCompactStorageAndConcurrentVacuumNoDeadlock(t *testing.T) {
	opts := OptionsFor(ProfileCommandWALDurable, t.TempDir())
	opts.BackgroundIndexVacuumInterval = -1
	opts.BackgroundCheckpointInterval = -1
	d, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	// Populate enough keys to create live pages and WAL records.
	for i := 0; i < 128; i++ {
		if err := d.Set([]byte(fmt.Sprintf("k-%04d", i)), []byte(fmt.Sprintf("val-%04d-payload-data", i))); err != nil {
			t.Fatalf("Set %d: %v", i, err)
		}
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	errCh := make(chan error, 2)

	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 6; i++ {
			if _, err := d.backend.CompactStorage(ctx, backenddb.CompactStorageOptions{}); err != nil {
				if ctx.Err() != nil {
					errCh <- fmt.Errorf("CompactStorage iter %d timed out/canceled: %w", i, err)
					return
				}
			}
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 6; i++ {
			if err := d.VacuumIndexOnline(ctx); err != nil {
				if ctx.Err() != nil {
					errCh <- fmt.Errorf("VacuumIndexOnline iter %d timed out/canceled: %w", i, err)
					return
				}
			}
		}
	}()

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(16 * time.Second):
		t.Fatal("deadlock detected between concurrent CompactStorage and VacuumIndexOnline")
	}
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}
