package caching

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	backenddb "github.com/snissn/gomap/TreeDB/db"
)

func TestCheckpoint_IgnoresMissingRetainedValueLogPath(t *testing.T) {
	dir := t.TempDir()

	backend, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("backend open: %v", err)
	}

	db, err := Open(dir, backend, Options{
		FlushThreshold:           256 << 20,
		DisableWAL:               true,
		RelaxedSync:              true,
		AllowUnsafe:              true,
		MemtableShards:           1,
		JournalLanes:             1,
		ValueLogCompression:      1,
		ValueLogPointerThreshold: 1,
		ValueLogGenerationPolicy: uint8(backenddb.ValueLogGenerationOff),
	})
	if err != nil {
		_ = backend.Close()
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})

	stalePath := filepath.Join(dir, "value-l0-000001.log")
	if err := os.WriteFile(stalePath, []byte("stale"), 0o600); err != nil {
		t.Fatalf("seed stale path: %v", err)
	}
	if err := os.Remove(stalePath); err != nil {
		t.Fatalf("remove stale path: %v", err)
	}

	db.markValueLogRetain(stalePath)
	l := &db.lanes[0]
	l.vlogMu.Lock()
	l.vlogClosedSizes = map[string]int64{stalePath: 2 << 30}
	l.vlogClosedBytes.Store(2 << 30)
	l.vlogMu.Unlock()
	db.valueLogRetainedClosedBytes.Store(2 << 30)

	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	db.waitForRetainedValueLogPrune()
	if err := db.backgroundError(); err != nil {
		t.Fatalf("backgroundError: %v", err)
	}
	if db.valueLogRetained(stalePath) {
		t.Fatalf("expected stale retained path to be forgotten")
	}

	l.vlogMu.Lock()
	_, tracked := l.vlogClosedSizes[stalePath]
	closedBytes := l.vlogClosedBytes.Load()
	l.vlogMu.Unlock()
	if tracked {
		t.Fatalf("expected stale path to be untracked from closed sizes")
	}
	if got := db.valueLogRetainedClosedBytes.Load(); got != 0 {
		t.Fatalf("expected retained closed bytes to be cleared, got %d", got)
	}
	if closedBytes != 0 {
		t.Fatalf("expected lane closed bytes to be cleared, got %d", closedBytes)
	}
}

// TestPruneRetainedValueLogsForMaintenance_DoesNotDeadlockWithFenceAndCheckpoint
// reproduces the 3-way deadlock from snissn/gomap#6828:
//  1. Maintenance holds BeginValueLogMaintenanceFence (db.writeMu.Lock()).
//  2. Auto-checkpoint sets db.checkpointing=true and blocks on db.writeMu.Lock().
//  3. Background scheduleRetainedValueLogPrune owns db.retainedPruneDone and
//     blocks in db.checkpointCond.Wait() waiting for db.checkpointing to clear.
//  4. Maintenance calls PruneRetainedValueLogsForMaintenance() while holding
//     the fence, waiting on <-db.retainedPruneDone.
func TestPruneRetainedValueLogsForMaintenance_DoesNotDeadlockWithFenceAndCheckpoint(t *testing.T) {
	dir := t.TempDir()

	backend, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("backend open: %v", err)
	}

	db, err := Open(dir, backend, Options{
		FlushThreshold:           256 << 20,
		DisableWAL:               true,
		RelaxedSync:              true,
		AllowUnsafe:              true,
		MemtableShards:           1,
		JournalLanes:             1,
		ValueLogCompression:      1,
		ValueLogPointerThreshold: 1,
		ValueLogGenerationPolicy: uint8(backenddb.ValueLogGenerationOff),
	})
	if err != nil {
		_ = backend.Close()
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})

	stalePath := filepath.Join(dir, "value-l0-000001.log")
	if err := os.WriteFile(stalePath, []byte("stale"), 0o600); err != nil {
		t.Fatalf("seed stale path: %v", err)
	}
	db.markValueLogRetain(stalePath)
	l := &db.lanes[0]
	l.vlogMu.Lock()
	l.vlogClosedSizes = map[string]int64{stalePath: 2 << 30}
	l.vlogClosedBytes.Store(2 << 30)
	l.vlogMu.Unlock()
	db.valueLogRetainedClosedBytes.Store(2 << 30)

	// Step 1: Acquire value-log maintenance fence (holds db.writeMu.Lock()).
	finishFence, err := db.BeginValueLogMaintenanceFence(context.Background())
	if err != nil {
		t.Fatalf("BeginValueLogMaintenanceFence: %v", err)
	}
	fenceReleased := false
	releaseFence := func() {
		if !fenceReleased {
			fenceReleased = true
			finishFence()
		}
	}
	defer releaseFence()

	// Step 2: Start a checkpoint; it sets db.checkpointing=true and blocks on
	// db.writeMu.Lock() held by the fence above.
	cpCtx, cpCancel := context.WithCancel(context.Background())
	defer cpCancel()
	cpDone := make(chan error, 1)
	go func() {
		cpDone <- db.CheckpointContext(cpCtx)
	}()

	deadline := time.Now().Add(2 * time.Second)
	for !db.checkpointing.Load() {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for CheckpointContext to set checkpointing=true")
		}
		time.Sleep(time.Millisecond)
	}

	// Step 3: Schedule forced background retained prune; it owns
	// db.retainedPruneDone and blocks in db.checkpointCond.Wait() waiting for
	// db.checkpointing to clear.
	db.scheduleRetainedValueLogPruneForce()
	deadline = time.Now().Add(2 * time.Second)
	for !db.retainedPruneActive() {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for background retained prune to become active")
		}
		time.Sleep(time.Millisecond)
	}

	// Step 4: Call PruneRetainedValueLogsForMaintenance while still holding the
	// maintenance fence (exact CompactStorage call sequence).
	pruneDone := make(chan struct{})
	go func() {
		db.PruneRetainedValueLogsForMaintenance()
		close(pruneDone)
	}()

	select {
	case <-pruneDone:
		// Success: no deadlock. Release fence and confirm checkpoint completes.
		releaseFence()
		select {
		case err := <-cpDone:
			if err != nil {
				t.Fatalf("CheckpointContext failed: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for CheckpointContext after fence release")
		}
	case <-time.After(2 * time.Second):
		// Cleanly unwind goroutines before failing so test cleanup does not hang.
		cpCancel()
		releaseFence()
		<-cpDone
		<-pruneDone
		t.Fatal("deadlock: PruneRetainedValueLogsForMaintenance hung while fence and checkpointing were active")
	}
}

func TestBeginValueLogMaintenanceFence_RespectsContextCancel(t *testing.T) {
	dir := t.TempDir()

	backend, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("backend open: %v", err)
	}

	db, err := Open(dir, backend, Options{
		FlushThreshold:           256 << 20,
		DisableWAL:               true,
		RelaxedSync:              true,
		AllowUnsafe:              true,
		MemtableShards:           1,
		JournalLanes:             1,
		ValueLogCompression:      1,
		ValueLogPointerThreshold: 1,
		ValueLogGenerationPolicy: uint8(backenddb.ValueLogGenerationOff),
	})
	if err != nil {
		_ = backend.Close()
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})

	db.writeMu.Lock()
	locked := true
	unlock := func() {
		if locked {
			locked = false
			db.writeMu.Unlock()
		}
	}
	defer unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	done := make(chan error, 1)
	go func() {
		finish, err := db.BeginValueLogMaintenanceFence(ctx)
		if err == nil && finish != nil {
			finish()
		}
		done <- err
	}()

	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected context.DeadlineExceeded, got %v", err)
		}
	case <-time.After(2 * time.Second):
		unlock()
		<-done
		t.Fatal("BeginValueLogMaintenanceFence ignored context cancellation while waiting for writeMu")
	}
}

func TestPruneRetainedValueLogsForMaintenanceContext_RespectsCancel(t *testing.T) {
	dir := t.TempDir()

	backend, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("backend open: %v", err)
	}

	db, err := Open(dir, backend, Options{
		FlushThreshold:           256 << 20,
		DisableWAL:               true,
		RelaxedSync:              true,
		AllowUnsafe:              true,
		MemtableShards:           1,
		JournalLanes:             1,
		ValueLogCompression:      1,
		ValueLogPointerThreshold: 1,
		ValueLogGenerationPolicy: uint8(backenddb.ValueLogGenerationOff),
	})
	if err != nil {
		_ = backend.Close()
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})

	// Simulate an active inline (non-background) retained prune so
	// PruneRetainedValueLogsForMaintenanceContext must wait on retainedPruneDone.
	inlineDone := make(chan struct{})
	db.retainedPruneMu.Lock()
	db.retainedPruneDone = inlineDone
	db.retainedPruneRunningDone = inlineDone
	db.retainedPruneBackground = false
	db.retainedPruneMu.Unlock()

	released := false
	releaseInline := func() {
		if !released {
			released = true
			db.retainedPruneMu.Lock()
			if db.retainedPruneDone == inlineDone {
				db.retainedPruneDone = nil
				db.retainedPruneRunningDone = nil
			}
			db.retainedPruneMu.Unlock()
			close(inlineDone)
		}
	}
	defer releaseInline()

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	errCh := make(chan error, 1)
	go func() {
		errCh <- db.PruneRetainedValueLogsForMaintenanceContext(ctx)
	}()

	select {
	case err := <-errCh:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected context.DeadlineExceeded, got %v", err)
		}
	case <-time.After(2 * time.Second):
		releaseInline()
		<-errCh
		t.Fatal("PruneRetainedValueLogsForMaintenanceContext ignored context cancellation")
	}
}

func TestPruneRetainedValueLogsForMaintenanceContext_CancelDuringInlineScanDoesNotPoisonBgErr(t *testing.T) {
	for _, tc := range []struct {
		name    string
		timeout bool
		wantErr error
	}{
		{name: "canceled", timeout: false, wantErr: context.Canceled},
		{name: "deadline_exceeded", timeout: true, wantErr: context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()

			backend, err := backenddb.Open(backenddb.Options{Dir: dir})
			if err != nil {
				t.Fatalf("backend open: %v", err)
			}

			db, err := Open(dir, backend, Options{
				FlushThreshold:           256 << 20,
				DisableWAL:               true,
				RelaxedSync:              true,
				AllowUnsafe:              true,
				MemtableShards:           1,
				JournalLanes:             1,
				ValueLogCompression:      1,
				ValueLogPointerThreshold: 1,
				ValueLogGenerationPolicy: uint8(backenddb.ValueLogGenerationOff),
			})
			if err != nil {
				_ = backend.Close()
				t.Fatalf("Open: %v", err)
			}

			// Seed at least one persisted key so the inline retained-prune scan
			// enters the backend iterator and invokes testRetainedPruneScanHook.
			if err := db.Set([]byte("seed"), []byte("value-in-vlog")); err != nil {
				_ = db.Close()
				t.Fatalf("Set seed: %v", err)
			}
			if err := db.Checkpoint(); err != nil {
				_ = db.Close()
				t.Fatalf("Checkpoint seed: %v", err)
			}

			retainedPath := filepath.Join(dir, "value-l0-000001.log")
			if err := os.WriteFile(retainedPath, []byte("retained"), 0o600); err != nil {
				_ = db.Close()
				t.Fatalf("seed retained path: %v", err)
			}
			db.markValueLogRetain(retainedPath)
			l := &db.lanes[0]
			l.vlogMu.Lock()
			l.vlogClosedSizes = map[string]int64{retainedPath: 2 << 30}
			l.vlogClosedBytes.Store(2 << 30)
			l.vlogMu.Unlock()
			db.valueLogRetainedClosedBytes.Store(2 << 30)

			started := make(chan struct{}, 1)
			db.testRetainedPruneScanHook = func(ctx context.Context, _ string) error {
				select {
				case started <- struct{}{}:
				default:
				}
				<-ctx.Done()
				return retainedPruneContextErr(ctx)
			}

			var (
				ctx    context.Context
				cancel context.CancelFunc
			)
			if tc.timeout {
				ctx, cancel = context.WithTimeout(context.Background(), 40*time.Millisecond)
			} else {
				ctx, cancel = context.WithCancel(context.Background())
			}
			defer cancel()

			errCh := make(chan error, 1)
			go func() {
				errCh <- db.PruneRetainedValueLogsForMaintenanceContext(ctx)
			}()

			select {
			case <-started:
			case <-time.After(2 * time.Second):
				cancel()
				<-errCh
				_ = db.Close()
				t.Fatal("timed out waiting for inline retained prune scan hook")
			}

			if !tc.timeout {
				cancel()
			}

			select {
			case err := <-errCh:
				if !errors.Is(err, tc.wantErr) {
					_ = db.Close()
					t.Fatalf("PruneRetainedValueLogsForMaintenanceContext err=%v want %v", err, tc.wantErr)
				}
			case <-time.After(2 * time.Second):
				cancel()
				<-errCh
				_ = db.Close()
				t.Fatal("timed out waiting for canceled inline retained prune to return")
			}

			db.testRetainedPruneScanHook = nil

			if bgErr := db.backgroundError(); bgErr != nil {
				_ = db.Close()
				t.Fatalf("caller cancellation poisoned backgroundError: %v", bgErr)
			}
			if err := db.Set([]byte("after-cancel"), []byte("ok")); err != nil {
				_ = db.Close()
				t.Fatalf("Set after canceled prune: %v", err)
			}
			if err := db.Checkpoint(); err != nil {
				_ = db.Close()
				t.Fatalf("Checkpoint after canceled prune: %v", err)
			}
			if err := db.Close(); err != nil {
				t.Fatalf("Close after canceled prune: %v", err)
			}
		})
	}
}
