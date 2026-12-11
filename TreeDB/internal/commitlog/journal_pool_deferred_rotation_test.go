package commitlog

import (
	"bytes"
	"errors"
	"fmt"
	"testing"
)

func TestCommandJournalPoolDeferredRelaxedRotation_NoForegroundSyncAndBarrierRecovery(t *testing.T) {
	for _, barrierMode := range []string{"durable_append", "flush_observed_sync"} {
		t.Run(barrierMode, func(t *testing.T) {
			dir := t.TempDir()
			pool, err := OpenCommandJournalPool(dir, CommandJournalPoolOptions{
				Lanes: 3,
				CommandJournalOptions: CommandJournalOptions{
					SegmentTargetBytes:     4096,
					CaptureStableResources: true,
				},
			})
			if err != nil {
				t.Fatalf("OpenCommandJournalPool: %v", err)
			}
			defer func() { _ = pool.Close() }()

			payload := bytes.Repeat([]byte("r"), 512)
			var lastRelaxedLSN uint64
			const warmupCount = 45
			const relaxedCount = 90
			for i := 0; i < warmupCount; i++ {
				lane := i % 3
				lsn, _, err := pool.AppendRawKVPointCommandV2ObservedAndFlush(
					lane,
					CommandDurabilityRelaxed,
					0,
					RawKVOpSet,
					[]byte(fmt.Sprintf("key-%04d", i)),
					payload,
					uint64(i+1),
					true,
					false,
					false,
					nil,
					nil,
				)
				if err != nil {
					t.Fatalf("AppendRawKVPointCommandV2ObservedAndFlush(%d): %v", i, err)
				}
				lastRelaxedLSN = lsn
			}
			// After each lane has rotated once (flushing initial dirSyncPending),
			// subsequent relaxed pool rotations must perform zero file syncs and
			// zero directory syncs on the foreground append path.
			midStats := pool.WriterDurabilityStats()
			midPendingCount := func() int {
				pool.frontierMu.Lock()
				defer pool.frontierMu.Unlock()
				return len(pool.pendingRotatedPaths)
			}()
			if midPendingCount == 0 {
				t.Fatalf("expected deferred rotated paths after warmup")
			}
			for i := warmupCount; i < relaxedCount; i++ {
				lane := i % 3
				lsn, _, err := pool.AppendRawKVPointCommandV2ObservedAndFlush(
					lane,
					CommandDurabilityRelaxed,
					0,
					RawKVOpSet,
					[]byte(fmt.Sprintf("key-%04d", i)),
					payload,
					uint64(i+1),
					true,
					false,
					false,
					nil,
					nil,
				)
				if err != nil {
					t.Fatalf("AppendRawKVPointCommandV2ObservedAndFlush(%d): %v", i, err)
				}
				lastRelaxedLSN = lsn
			}

			// Anti-regression: relaxed pool rotations must NOT run foreground
			// synchronous fsyncs or steady-state directory syncs on the append
			// path, and must retain rotated closed handles until a barrier.
			afterStats := pool.WriterDurabilityStats()
			if afterStats.FileSyncCalls != 0 {
				t.Fatalf("relaxed pool rotations performed %d foreground file syncs, want 0", afterStats.FileSyncCalls)
			}
			if afterStats.DirectorySyncCalls != midStats.DirectorySyncCalls {
				t.Fatalf("steady-state relaxed pool rotations performed %d extra directory syncs (mid=%d, after=%d), want 0",
					afterStats.DirectorySyncCalls-midStats.DirectorySyncCalls, midStats.DirectorySyncCalls, afterStats.DirectorySyncCalls)
			}
			afterPendingCount := func() int {
				pool.frontierMu.Lock()
				defer pool.frontierMu.Unlock()
				return len(pool.pendingRotatedPaths)
			}()
			if afterPendingCount <= midPendingCount {
				t.Fatalf("expected additional deferred rotated paths during second half (mid=%d, after=%d)", midPendingCount, afterPendingCount)
			}

			var expectedMaxLSN uint64
			switch barrierMode {
			case "durable_append":
				durableLSN, _, err := pool.AppendRawKVPointCommandV2ObservedAndFlush(
					0,
					CommandDurabilityDurable,
					0,
					RawKVOpSet,
					[]byte("durable-barrier-key"),
					[]byte("durable-val"),
					relaxedCount+1,
					true,
					true,
					false,
					nil,
					nil,
				)
				if err != nil {
					t.Fatalf("durable AppendRawKVPointCommandV2ObservedAndFlush: %v", err)
				}
				if durableLSN <= lastRelaxedLSN {
					t.Fatalf("durableLSN=%d <= lastRelaxedLSN=%d", durableLSN, lastRelaxedLSN)
				}
				expectedMaxLSN = pool.AppendedLSN()
			case "flush_observed_sync":
				if err := pool.FlushObserved(true); err != nil {
					t.Fatalf("FlushObserved(true): %v", err)
				}
				expectedMaxLSN = lastRelaxedLSN
			}

			if pool.hasPendingRotatedPaths() {
				t.Fatalf("expected all deferred rotated paths to be synced and drained after %s", barrierMode)
			}
			if got := pool.DurableFrontier(); got < expectedMaxLSN {
				t.Fatalf("DurableFrontier() = %d, want >= %d", got, expectedMaxLSN)
			}
			if err := pool.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			// Reopen and verify contiguous multi-lane recovery across all
			// rotated and active segments.
			reopened, err := OpenCommandJournalPool(dir, CommandJournalPoolOptions{
				Lanes: 3,
				CommandJournalOptions: CommandJournalOptions{
					SegmentTargetBytes:     4096,
					CaptureStableResources: true,
				},
			})
			if err != nil {
				t.Fatalf("reopen OpenCommandJournalPool: %v", err)
			}
			defer func() { _ = reopened.Close() }()
			if got := reopened.AppendedLSN(); got != expectedMaxLSN {
				t.Fatalf("reopened AppendedLSN() = %d, want %d", got, expectedMaxLSN)
			}
		})
	}
}

func TestCommandJournalPoolDeferredRelaxedRotation_PendingMmapErrorPoisonsPool(t *testing.T) {
	dir := t.TempDir()
	pool, err := OpenCommandJournalPool(dir, CommandJournalPoolOptions{
		Lanes: 2,
		CommandJournalOptions: CommandJournalOptions{
			SegmentTargetBytes:     4096,
			CaptureStableResources: true,
		},
	})
	if err != nil {
		t.Fatalf("OpenCommandJournalPool: %v", err)
	}
	defer func() { _ = pool.Close() }()

	payload := bytes.Repeat([]byte("m"), 512)
	for i := 0; i < 30; i++ {
		if _, _, err := pool.AppendRawKVPointCommandV2ObservedAndFlush(
			i%2,
			CommandDurabilityRelaxed,
			0,
			RawKVOpSet,
			[]byte(fmt.Sprintf("key-%04d", i)),
			payload,
			uint64(i+1),
			true,
			false,
			false,
			nil,
			nil,
		); err != nil {
			t.Fatalf("Append(%d): %v", i, err)
		}
	}
	if !pool.hasPendingRotatedPaths() {
		t.Fatalf("expected deferred rotated paths")
	}

	// Inject a failed pendingMmap barrier on one retained closed handle to
	// verify fail-closed error propagation and pool poisoning on barrier sync.
	injectedErr := errors.New("injected deferred rotation msync error")
	failedMmap := &fixedWALPendingMmapSync{done: make(chan struct{}), err: injectedErr}
	close(failedMmap.done)

	pool.frontierMu.Lock()
	targetPath := pool.pendingRotatedPaths[0]
	pool.closedHandles[targetPath].pendingMmap = failedMmap
	pool.frontierMu.Unlock()

	err = pool.FlushObserved(true)
	if !errors.Is(err, injectedErr) {
		t.Fatalf("FlushObserved(true) err = %v, want %v", err, injectedErr)
	}
	if !pool.poisoned.Load() {
		t.Fatalf("expected pool to be poisoned after deferred rotation msync failure")
	}
}

func TestCommandJournalPoolDeferredRelaxedRotation_BoundsRetainedDescriptors(t *testing.T) {
	dir := t.TempDir()
	pool, err := OpenCommandJournalPool(dir, CommandJournalPoolOptions{
		Lanes: 2,
		CommandJournalOptions: CommandJournalOptions{
			SegmentTargetBytes:     2048,
			CaptureStableResources: true,
		},
	})
	if err != nil {
		t.Fatalf("OpenCommandJournalPool: %v", err)
	}
	defer func() { _ = pool.Close() }()

	payload := bytes.Repeat([]byte("b"), 1024)
	// Generate well over maxPendingDeferredRotatedHandles rotations with
	// relaxed-only appends and zero durable barriers.
	for i := 0; i < (maxPendingDeferredRotatedHandles+20)*3; i++ {
		if _, _, err := pool.AppendRawKVPointCommandV2ObservedAndFlush(
			i%2,
			CommandDurabilityRelaxed,
			0,
			RawKVOpSet,
			[]byte(fmt.Sprintf("k-%05d", i)),
			payload,
			uint64(i+1),
			true,
			false,
			false,
			nil,
			nil,
		); err != nil {
			t.Fatalf("Append(%d): %v", i, err)
		}
		if got := pool.pendingRotatedCount.Load(); got > maxPendingDeferredRotatedHandles*2 {
			t.Fatalf("pendingRotatedCount=%d exceeded bound %d at append %d", got, maxPendingDeferredRotatedHandles*2, i)
		}
	}
	pool.frontierMu.Lock()
	retained := len(pool.closedHandles)
	pool.frontierMu.Unlock()
	if retained > maxPendingDeferredRotatedHandles {
		t.Fatalf("retained closedHandles=%d exceeded soft cap %d", retained, maxPendingDeferredRotatedHandles)
	}
}
