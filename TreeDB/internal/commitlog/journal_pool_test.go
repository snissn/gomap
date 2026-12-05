package commitlog

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func testPoolEnvelope(payload []byte, durable bool) CommandEnvelope {
	class := CommandDurabilityRelaxed
	if durable {
		class = CommandDurabilityDurable
	}
	return CommandEnvelope{
		Version:         CommandFrameVersionV2,
		DurabilityClass: class,
		Kind:            CommandKindRawKVBatch,
		Scope:           CommandScopeRawKV,
		PayloadFormat:   PayloadFormatRawKVBatchV1,
		Payload:         payload,
	}
}

func makeTestRawKVPayload(key, val string) ([]byte, error) {
	return EncodeRawKVBatchPayload([]RawKVOperation{{
		Op:    RawKVOpSet,
		Key:   []byte(key),
		Value: []byte(val),
	}})
}

func testRawKVPayload(t testing.TB, key, val string) []byte {
	t.Helper()
	payload, err := makeTestRawKVPayload(key, val)
	if err != nil {
		t.Fatalf("EncodeRawKVBatchPayload: %v", err)
	}
	return payload
}

func runWithTimeout(t *testing.T, timeout time.Duration, fn func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()
	select {
	case <-done:
	case <-time.After(timeout):
		t.Fatalf("operation timed out after %v (possible deadlock or lost wakeup)", timeout)
	}
}

func TestCommandJournalPoolMultiLaneAppendReopenAndContiguousLSNs(t *testing.T) {
	for _, lanes := range []int{1, 4, 8} {
		t.Run(fmt.Sprintf("lanes=%d", lanes), func(t *testing.T) {
			runWithTimeout(t, 30*time.Second, func() {
				dir := t.TempDir()
				pool, err := OpenCommandJournalPool(dir, CommandJournalPoolOptions{
					CommandJournalOptions: CommandJournalOptions{
						SegmentTargetBytes:     64 << 10,
						CaptureStableResources: true,
					},
					Lanes: lanes,
				})
				if err != nil {
					t.Fatalf("OpenCommandJournalPool: %v", err)
				}
				if got := pool.LaneCount(); got != lanes {
					t.Fatalf("LaneCount=%d want %d", got, lanes)
				}

				const workers = 8
				const perWorker = 30
				const total = workers * perWorker

				var wg sync.WaitGroup
				lsnCh := make(chan uint64, total)
				errCh := make(chan error, workers)
				for w := 0; w < workers; w++ {
					wg.Add(1)
					go func(workerID int) {
						defer wg.Done()
						for i := 0; i < perWorker; i++ {
							laneIdx := (workerID + i) % lanes
							payload, err := makeTestRawKVPayload(fmt.Sprintf("w%d-k%04d", workerID, i), fmt.Sprintf("val-%d-%d", workerID, i))
							if err != nil {
								errCh <- err
								return
							}
							// Mix durable and relaxed writes concurrently across lanes.
							syncWrite := (i%3 == 0)
							lsn, _, err := pool.AppendCommandOnLane(laneIdx, testPoolEnvelope(payload, syncWrite), CommandAppendOptions{
								ImmutableHooks: true,
								TrustedPayload: true,
							}, syncWrite, nil, nil)
							if err != nil {
								errCh <- fmt.Errorf("worker %d iter %d lane %d: %w", workerID, i, laneIdx, err)
								return
							}
							if syncWrite {
								// Verify per-append durable frontier immediately (without waiting for final FlushObserved).
								if frontier := pool.DurableFrontier(); frontier < lsn {
									errCh <- fmt.Errorf("durable append lsn=%d returned with DurableFrontier=%d < lsn", lsn, frontier)
									return
								}
							}
							lsnCh <- lsn
						}
					}(w)
				}
				wg.Wait()
				close(lsnCh)
				close(errCh)
				for err := range errCh {
					t.Fatal(err)
				}
				if err := pool.FlushObserved(true); err != nil {
					t.Fatalf("FlushObserved(true): %v", err)
				}
				if got := pool.DurableFrontier(); got < total {
					t.Fatalf("DurableFrontier=%d want >= %d", got, total)
				}
				wantMaxLSN := pool.AppendedLSN()

				snaps, err := pool.CaptureCleanupSnapshots()
				if err != nil {
					t.Fatalf("CaptureCleanupSnapshots: %v", err)
				}
				if len(snaps) != lanes {
					t.Fatalf("len(snaps)=%d want %d", len(snaps), lanes)
				}
				for i, snap := range snaps {
					if snap.Lane != i {
						t.Fatalf("snap[%d].Lane=%d want %d", i, snap.Lane, i)
					}
				}

				var lsns []uint64
				for lsn := range lsnCh {
					lsns = append(lsns, lsn)
				}
				sort.Slice(lsns, func(i, j int) bool { return lsns[i] < lsns[j] })
				if len(lsns) != total {
					t.Fatalf("len(lsns)=%d want %d", len(lsns), total)
				}
				// Payload LSNs must be strictly unique and <= wantMaxLSN (any extra
				// LSNs in multi-lane mode are coalesced durable-prefix barriers).
				for i := 1; i < len(lsns); i++ {
					if lsns[i] <= lsns[i-1] {
						t.Fatalf("duplicate/non-monotonic payload LSN: lsn[%d]=%d <= lsn[%d]=%d", i, lsns[i], i-1, lsns[i-1])
					}
				}
				if err := pool.Close(); err != nil {
					t.Fatalf("Close: %v", err)
				}

				// Reopen with InitialLSN=0: NextLSN must seed to wantMaxLSN+1, while
				// DurableFrontier must stay at caller-supplied InitialLSN (0) until fsynced.
				reopened, err := OpenCommandJournalPool(dir, CommandJournalPoolOptions{
					CommandJournalOptions: CommandJournalOptions{
						SegmentTargetBytes:     64 << 10,
						CaptureStableResources: true,
					},
					Lanes: lanes,
				})
				if err != nil {
					t.Fatalf("reopen OpenCommandJournalPool: %v", err)
				}
				defer reopened.Close()
				if got := reopened.NextLSN(); got != wantMaxLSN+1 {
					t.Fatalf("reopened NextLSN=%d want %d", got, wantMaxLSN+1)
				}
				if got := reopened.DurableFrontier(); got != 0 {
					t.Fatalf("reopened DurableFrontier=%d want 0 before explicit fsync", got)
				}
				if err := reopened.FlushObserved(true); err != nil {
					t.Fatalf("reopened FlushObserved(true): %v", err)
				}
				if got := reopened.DurableFrontier(); got != wantMaxLSN {
					t.Fatalf("reopened DurableFrontier after fsync=%d want %d", got, wantMaxLSN)
				}
			})
		})
	}
}

func TestCommandJournalPoolMixedRelaxedThenDurableNoDeadlock(t *testing.T) {
	runWithTimeout(t, 15*time.Second, func() {
		dir := t.TempDir()
		pool, err := OpenCommandJournalPool(dir, CommandJournalPoolOptions{Lanes: 4})
		if err != nil {
			t.Fatalf("OpenCommandJournalPool: %v", err)
		}
		defer pool.Close()

		// Append relaxed frames on lanes 0, 1, 2 (not synced).
		for lane := 0; lane < 3; lane++ {
			payload := testRawKVPayload(t, fmt.Sprintf("relaxed-%d", lane), "v")
			lsn, _, err := pool.AppendCommandOnLane(lane, testPoolEnvelope(payload, false), CommandAppendOptions{
				ImmutableHooks: true,
				TrustedPayload: true,
			}, false, nil, nil)
			if err != nil {
				t.Fatalf("relaxed lane %d: %v", lane, err)
			}
			if lsn != uint64(lane+1) {
				t.Fatalf("relaxed lane %d lsn=%d want %d", lane, lsn, lane+1)
			}
		}

		// Launch a concurrent later relaxed append on lane 3 while lane 3's durable
		// append is in flight (via beforeAppend hook) to verify target durability
		// never blocks on irrelevant later LSNs and LanePath is race-free.
		hookEntered := make(chan struct{})
		laterDone := make(chan error, 1)
		go func() {
			<-hookEntered
			_ = pool.LanePath(3)
			laterPayload, err := makeTestRawKVPayload("later-relaxed-3", "v")
			if err != nil {
				laterDone <- err
				return
			}
			_, _, err = pool.AppendCommandOnLane(3, testPoolEnvelope(laterPayload, false), CommandAppendOptions{
				ImmutableHooks: true,
				TrustedPayload: true,
			}, false, nil, nil)
			laterDone <- err
		}()
		payload := testRawKVPayload(t, "durable-3", "v")
		lsn, _, err := pool.AppendCommandOnLane(3, testPoolEnvelope(payload, true), CommandAppendOptions{
			ImmutableHooks: true,
			TrustedPayload: true,
		}, true, func() error {
			close(hookEntered)
			return nil
		}, nil)
		if err != nil {
			t.Fatalf("durable lane 3: %v", err)
		}
		if lsn != 4 {
			t.Fatalf("durable lane 3 lsn=%d want 4", lsn)
		}
		if got := pool.DurableFrontier(); got < 4 {
			t.Fatalf("DurableFrontier=%d want >= 4", got)
		}
		if err := <-laterDone; err != nil {
			t.Fatalf("concurrent later relaxed lane 3: %v", err)
		}
	})
}

func TestCommandJournalPoolSingleDirectoryOwnerExclusive(t *testing.T) {
	dir := t.TempDir()
	p1, err := OpenCommandJournalPool(dir, CommandJournalPoolOptions{Lanes: 4})
	if err != nil {
		t.Fatalf("first OpenCommandJournalPool: %v", err)
	}
	defer p1.Close()

	if _, err := OpenCommandJournalPool(dir, CommandJournalPoolOptions{Lanes: 4}); !errors.Is(err, ErrJournalOwnerExists) {
		t.Fatalf("second OpenCommandJournalPool err=%v want ErrJournalOwnerExists", err)
	}
}

func TestCommandJournalPoolFailsClosedOnIncompleteTail(t *testing.T) {
	dir := t.TempDir()
	for lane := 0; lane < 4; lane++ {
		path := filepath.Join(dir, CommandSegmentName(lane, 1))
		w, err := NewWriter(path)
		if err != nil {
			t.Fatalf("NewWriter lane %d: %v", lane, err)
		}
		payload := testRawKVPayload(t, fmt.Sprintf("k-%d", lane), "val")
		env := testPoolEnvelope(payload, true)
		env.LSN = uint64(lane + 1)
		if err := w.AppendCommand(env); err != nil {
			_ = w.Close()
			t.Fatalf("AppendCommand lane %d: %v", lane, err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close lane %d: %v", lane, err)
		}
	}
	lane2Path := filepath.Join(dir, CommandSegmentName(2, 1))
	f, err := os.OpenFile(lane2Path, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatalf("open lane 2: %v", err)
	}
	if _, err := f.Write([]byte{0x01, 0x02, 0x03}); err != nil {
		_ = f.Close()
		t.Fatalf("write torn tail: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close lane 2: %v", err)
	}

	if _, err := OpenCommandJournalPool(dir, CommandJournalPoolOptions{Lanes: 4}); err == nil {
		t.Fatalf("OpenCommandJournalPool unexpectedly succeeded with unclassifiable torn tail")
	}
}

func TestCommandJournalPoolRejectsMissingLSNHoleOnReopen(t *testing.T) {
	dir := t.TempDir()
	// Lane 0 has LSN 1, Lane 1 has LSN 3 (LSN 2 is missing -> must fail closed).
	for _, spec := range []struct {
		lane int
		lsn  uint64
	}{{0, 1}, {1, 3}} {
		path := filepath.Join(dir, CommandSegmentName(spec.lane, 1))
		w, err := NewWriter(path)
		if err != nil {
			t.Fatalf("NewWriter lane %d: %v", spec.lane, err)
		}
		payload := testRawKVPayload(t, fmt.Sprintf("k-%d", spec.lsn), "val")
		env := testPoolEnvelope(payload, true)
		env.LSN = spec.lsn
		if err := w.AppendCommand(env); err != nil {
			_ = w.Close()
			t.Fatalf("AppendCommand lane %d: %v", spec.lane, err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close lane %d: %v", spec.lane, err)
		}
	}
	if _, err := OpenCommandJournalPool(dir, CommandJournalPoolOptions{Lanes: 4}); !errors.Is(err, ErrCommandWALMissingLSN) {
		t.Fatalf("OpenCommandJournalPool missing LSN err=%v want ErrCommandWALMissingLSN", err)
	}
}

func TestCommandJournalPoolRejectsDuplicateLSNAcrossLanesOnOpen(t *testing.T) {
	dir := t.TempDir()
	for _, lane := range []int{0, 1} {
		path := filepath.Join(dir, CommandSegmentName(lane, 1))
		w, err := NewWriter(path)
		if err != nil {
			t.Fatalf("NewWriter lane %d: %v", lane, err)
		}
		if err := w.AppendCommand(CommandEnvelope{
			Version:         CommandFrameVersionV2,
			DurabilityClass: CommandDurabilityDurable,
			LSN:             1,
			Kind:            CommandKindRawKVBatch,
			Scope:           CommandScopeRawKV,
			PayloadFormat:   PayloadFormatRawKVBatchV1,
		}); err != nil {
			_ = w.Close()
			t.Fatalf("AppendCommand lane %d: %v", lane, err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close lane %d: %v", lane, err)
		}
	}
	if _, err := OpenCommandJournalPool(dir, CommandJournalPoolOptions{Lanes: 4}); !errors.Is(err, ErrCommandWALDuplicateLSN) {
		t.Fatalf("OpenCommandJournalPool duplicate LSN err=%v want ErrCommandWALDuplicateLSN", err)
	}
}

func TestCommandJournalPoolRejectsActiveLegacyOnUnconfiguredLane(t *testing.T) {
	dir := t.TempDir()
	// Put an active legacy raw segment on lane 5, then open pool with only 2 lanes.
	path := filepath.Join(dir, CommandSegmentName(5, 1))
	w, err := NewWriter(path)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	if err := w.AppendBatch([]Record{{Op: OpSetInline, Key: []byte("legacy"), Value: []byte("v"), Seq: 1}}); err != nil {
		_ = w.Close()
		t.Fatalf("AppendBatch: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := OpenCommandJournalPool(dir, CommandJournalPoolOptions{Lanes: 2}); err == nil || (!errors.Is(err, ErrCommandWALLegacyPayload) && !errors.Is(err, ErrCorrupt)) {
		t.Fatalf("OpenCommandJournalPool unconfigured legacy lane err=%v want ErrCommandWALLegacyPayload or ErrCorrupt", err)
	}
}

func TestCommandJournalPoolPoisonWrapsSentinelAndConcurrentCloseSafe(t *testing.T) {
	runWithTimeout(t, 15*time.Second, func() {
		dir := t.TempDir()
		pool, err := OpenCommandJournalPool(dir, CommandJournalPoolOptions{Lanes: 4})
		if err != nil {
			t.Fatalf("OpenCommandJournalPool: %v", err)
		}

		cause := errors.New("injected disk error")
		pool.markPoisoned(cause)
		pErr := pool.poisonedError()
		if !errors.Is(pErr, ErrCommandJournalPoolPoisoned) || !errors.Is(pErr, cause) {
			t.Fatalf("poisonedError=%v want both ErrCommandJournalPoolPoisoned and cause", pErr)
		}
		payload := testRawKVPayload(t, "after-poison", "v")
		if _, _, err := pool.AppendCommandOnLane(0, testPoolEnvelope(payload, true), CommandAppendOptions{
			ImmutableHooks: true,
			TrustedPayload: true,
		}, true, nil, nil); !errors.Is(err, ErrCommandJournalPoolPoisoned) {
			t.Fatalf("append after poison err=%v want ErrCommandJournalPoolPoisoned", err)
		}

		// Concurrent Close + NextLSN must not race or panic.
		var wg sync.WaitGroup
		for i := 0; i < 4; i++ {
			wg.Add(2)
			go func() {
				defer wg.Done()
				_ = pool.Close()
			}()
			go func() {
				defer wg.Done()
				_ = pool.NextLSN()
			}()
		}
		wg.Wait()
	})
}

func TestCommandJournalPoolRecoveryVerifiesActiveDescriptorIdentity(t *testing.T) {
	dir := t.TempDir()
	payload := testRawKVPayload(t, "k-id", "v-id")

	pool, err := OpenCommandJournalPool(dir, CommandJournalPoolOptions{
		CommandJournalOptions: CommandJournalOptions{SegmentTargetBytes: 1 << 20},
		Lanes:                 2,
	})
	if err != nil {
		t.Fatalf("OpenCommandJournalPool: %v", err)
	}
	if _, _, err := pool.AppendCommandOnLane(0, testPoolEnvelope(payload, false), CommandAppendOptions{ImmutableHooks: true}, false, nil, nil); err != nil {
		t.Fatalf("append lane 0: %v", err)
	}
	if _, _, err := pool.AppendCommandOnLane(1, testPoolEnvelope(payload, true), CommandAppendOptions{ImmutableHooks: true}, true, nil, nil); err != nil {
		t.Fatalf("append lane 1: %v", err)
	}
	if err := pool.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Place a zero-byte active segment on lane 2 and open with Lanes=3:
	// swapping lane 2's inode between initial scan and writer open MUST fail
	// specifically with the active-segment identity-mismatch error, proving
	// zero-byte segments are opened and tracked by descriptor rather than skipped.
	emptySeg := filepath.Join(dir, CommandSegmentName(2, 1))
	if err := os.WriteFile(emptySeg, nil, 0o600); err != nil {
		t.Fatalf("write empty segment: %v", err)
	}

	swapLaneInode := func(targetLane int) func(lane int, path string) {
		return func(lane int, path string) {
			if lane != targetLane {
				return
			}
			data, readErr := os.ReadFile(path)
			if readErr != nil {
				t.Errorf("read %s: %v", path, readErr)
				return
			}
			// Keep the original file linked under a non-segment name so Linux
			// cannot recycle its inode and Windows does not block rename on an
			// open handle.
			backup := filepath.Join(filepath.Dir(path), fmt.Sprintf("backup-lane-%d-%d", targetLane, time.Now().UnixNano()))
			if err := os.Rename(path, backup); err != nil {
				t.Errorf("rename orig %s: %v", path, err)
				return
			}
			if err := os.WriteFile(path, data, 0o600); err != nil {
				t.Errorf("write replacement %s: %v", path, err)
			}
		}
	}

	prevHook := testPoolBeforeOpenActiveLane
	t.Cleanup(func() { testPoolBeforeOpenActiveLane = prevHook })

	// 1. Swapping non-empty active lane 0 fails with identity mismatch.
	testPoolBeforeOpenActiveLane = swapLaneInode(0)
	reopened, err := OpenCommandJournalPool(dir, CommandJournalPoolOptions{
		CommandJournalOptions: CommandJournalOptions{SegmentTargetBytes: 1 << 20},
		Lanes:                 3,
	})
	if err == nil {
		_ = reopened.Close()
		t.Fatalf("expected active-segment identity mismatch error for lane 0, got nil")
	}
	if !strings.Contains(err.Error(), "segment identity changed") {
		t.Fatalf("expected lane 0 identity mismatch error, got: %v", err)
	}

	// 2. Swapping zero-byte active lane 2 also fails with identity mismatch,
	// proving recovery did not skip zero-byte segments before descriptor open.
	testPoolBeforeOpenActiveLane = swapLaneInode(2)
	reopened, err = OpenCommandJournalPool(dir, CommandJournalPoolOptions{
		CommandJournalOptions: CommandJournalOptions{SegmentTargetBytes: 1 << 20},
		Lanes:                 3,
	})
	if err == nil {
		_ = reopened.Close()
		t.Fatalf("expected active-segment identity mismatch error for empty lane 2, got nil")
	}
	if !strings.Contains(err.Error(), "segment identity changed") {
		t.Fatalf("expected empty lane 2 identity mismatch error, got: %v", err)
	}

	// 3. Without any swap, reopen succeeds cleanly with all 3 lanes.
	testPoolBeforeOpenActiveLane = nil
	reopened, err = OpenCommandJournalPool(dir, CommandJournalPoolOptions{
		CommandJournalOptions: CommandJournalOptions{SegmentTargetBytes: 1 << 20},
		Lanes:                 3,
	})
	if err != nil {
		t.Fatalf("reopen without swap: %v", err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatalf("close reopened: %v", err)
	}
}

func TestCommandJournalPoolFixedWALCoveredAndUncoveredTerminalTail(t *testing.T) {
	if !FixedWALCreationSupported() {
		t.Skip("fixed-container publication is unsupported on this platform")
	}
	dir := t.TempDir()
	poolOpts := CommandJournalPoolOptions{
		CommandJournalOptions: CommandJournalOptions{
			SegmentTargetBytes: 256 << 10,
		},
		Lanes: 2,
	}
	pool, err := openCommandJournalPool(dir, poolOpts, false)
	if err != nil {
		t.Fatalf("openCommandJournalPool: %v", err)
	}
	fixed, err := pool.HasFixedWriter()
	if err != nil || !fixed {
		_ = pool.Close()
		t.Fatalf("HasFixedWriter=%v err=%v want true", fixed, err)
	}
	p0 := testRawKVPayload(t, "fixed-k0", "fixed-v0")
	lsn0, _, err := pool.AppendCommandOnLane(0, testPoolEnvelope(p0, true), CommandAppendOptions{
		ImmutableHooks: true,
		TrustedPayload: true,
	}, true, nil, nil)
	if err != nil {
		_ = pool.Close()
		t.Fatalf("append lane 0: %v", err)
	}
	// Write a complete frame on lane 1, then a relaxed frame on lane 1 that we
	// will turn into a recognizable incomplete terminal extent.
	p1 := testRawKVPayload(t, "fixed-k1", "fixed-v1")
	lsn1, _, err := pool.AppendCommandOnLane(1, testPoolEnvelope(p1, true), CommandAppendOptions{
		ImmutableHooks: true,
		TrustedPayload: true,
	}, true, nil, nil)
	if err != nil {
		_ = pool.Close()
		t.Fatalf("append lane 1 complete: %v", err)
	}
	if err := pool.FlushObserved(true); err != nil {
		_ = pool.Close()
		t.Fatalf("FlushObserved: %v", err)
	}
	largeVal := strings.Repeat("x", 8<<10)
	pTail := testRawKVPayload(t, "fixed-tail", largeVal)
	tailLSN, _, err := pool.AppendCommandOnLane(1, testPoolEnvelope(pTail, false), CommandAppendOptions{
		ImmutableHooks: true,
		TrustedPayload: true,
	}, false, nil, nil)
	if err != nil {
		_ = pool.Close()
		t.Fatalf("append lane 1 tail: %v", err)
	}
	lane1Path := pool.LanePath(1)
	if err := pool.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Corrupt the final extent on lane 1 into a recognizable incomplete relaxed
	// extent (intact V2 identity, corrupted body byte, zeroed footer).
	f, err := os.Open(lane1Path)
	if err != nil {
		t.Fatalf("open lane 1: %v", err)
	}
	state, _, err := loadFixedWAL(f)
	_ = f.Close()
	if err != nil || len(state.extents) < 2 {
		t.Fatalf("loadFixedWAL lane 1: state=%v err=%v", state, err)
	}
	lastExtent := state.extents[len(state.extents)-1]
	wantCompleteEnd := lastExtent.logical
	image, err := os.ReadFile(lane1Path)
	if err != nil {
		t.Fatalf("read lane 1: %v", err)
	}
	image[lastExtent.physical+fixedWALWitnessSize+lastExtent.length-1] ^= 0xff
	clear(image[lastExtent.end-fixedWALWitnessSize : lastExtent.end])
	if err := os.WriteFile(lane1Path, image, 0o600); err != nil {
		t.Fatalf("write torn lane 1: %v", err)
	}

	// 1. Uncovered tail (InitialLSN == tailLSN - 1) must fail closed without
	// mutating the on-disk container.
	uncoveredOpts := poolOpts
	uncoveredOpts.InitialLSN = tailLSN - 1
	uncoveredOpts.AllowCoveredActiveTerminalTails = true
	if p, err := openCommandJournalPool(dir, uncoveredOpts, false); err == nil {
		_ = p.Close()
		t.Fatalf("reopen with uncovered fixed-WAL tail (InitialLSN=%d tailLSN=%d) unexpectedly succeeded", uncoveredOpts.InitialLSN, tailLSN)
	}
	afterUncovered, err := os.ReadFile(lane1Path)
	if err != nil || !bytes.Equal(afterUncovered, image) {
		t.Fatalf("uncovered fixed-WAL reopen mutated lane 1 image (err=%v)", err)
	}

	// 2. Covered tail with AllowCoveredActiveTerminalTails=false must also fail
	// closed without mutating disk.
	disallowedOpts := poolOpts
	disallowedOpts.InitialLSN = tailLSN
	disallowedOpts.AllowCoveredActiveTerminalTails = false
	if p, err := openCommandJournalPool(dir, disallowedOpts, false); err == nil {
		_ = p.Close()
		t.Fatalf("reopen with AllowCoveredActiveTerminalTails=false unexpectedly succeeded")
	}
	afterDisallowed, err := os.ReadFile(lane1Path)
	if err != nil || !bytes.Equal(afterDisallowed, image) {
		t.Fatalf("disallowed fixed-WAL reopen mutated lane 1 image (err=%v)", err)
	}

	// 3. Covered tail (InitialLSN == tailLSN) with AllowCoveredActiveTerminalTails=true
	// must atomically repair the fixed-WAL container and allow subsequent writes.
	coveredOpts := poolOpts
	coveredOpts.InitialLSN = tailLSN
	coveredOpts.AllowCoveredActiveTerminalTails = true
	reopened, err := openCommandJournalPool(dir, coveredOpts, false)
	if err != nil {
		t.Fatalf("reopen with covered fixed-WAL tail failed: %v", err)
	}
	if got := reopened.NextLSN(); got != tailLSN+1 {
		_ = reopened.Close()
		t.Fatalf("reopened NextLSN=%d want %d (lsn0=%d lsn1=%d)", got, tailLSN+1, lsn0, lsn1)
	}
	if ok, err := reopened.HasFixedWriter(); err != nil || !ok {
		_ = reopened.Close()
		t.Fatalf("reopened HasFixedWriter=%v err=%v want true", ok, err)
	}

	// Verify the repaired fixed-WAL container has zero incomplete extents and
	// exact retained logical size == wantCompleteEnd before appending new frames.
	rf, err := os.Open(lane1Path)
	if err != nil {
		_ = reopened.Close()
		t.Fatalf("open repaired lane 1: %v", err)
	}
	repairedState, _, err := loadFixedWAL(rf)
	_ = rf.Close()
	if err != nil {
		_ = reopened.Close()
		t.Fatalf("loadFixedWAL repaired lane 1: %v", err)
	}
	if len(repairedState.incomplete) != 0 || repairedState.logical != wantCompleteEnd {
		_ = reopened.Close()
		t.Fatalf("repaired fixed WAL incomplete=%d logical=%d want 0 and %d", len(repairedState.incomplete), repairedState.logical, wantCompleteEnd)
	}

	// Append on both lanes and reopen cleanly.
	pNext := testRawKVPayload(t, "after-fixed-repair", "ok")
	nextLSN, _, err := reopened.AppendCommandOnLane(1, testPoolEnvelope(pNext, true), CommandAppendOptions{
		ImmutableHooks: true,
		TrustedPayload: true,
	}, true, nil, nil)
	if err != nil {
		_ = reopened.Close()
		t.Fatalf("append after fixed repair: %v", err)
	}
	if nextLSN <= tailLSN {
		_ = reopened.Close()
		t.Fatalf("nextLSN=%d want > %d", nextLSN, tailLSN)
	}
	if err := reopened.Close(); err != nil {
		t.Fatalf("close reopened: %v", err)
	}

	finalPool, err := openCommandJournalPool(dir, CommandJournalPoolOptions{
		CommandJournalOptions: CommandJournalOptions{
			SegmentTargetBytes: 256 << 10,
			InitialLSN:         tailLSN,
		},
		Lanes: 2,
	}, false)
	if err != nil {
		t.Fatalf("final reopen after fixed repair: %v", err)
	}
	if err := finalPool.Close(); err != nil {
		t.Fatalf("close final pool: %v", err)
	}
}

func TestCommandJournalPoolStreamCoveredAndUncoveredTerminalTail(t *testing.T) {
	dir := t.TempDir()
	segPath := filepath.Join(dir, CommandSegmentName(0, 1))
	w, err := NewWriter(segPath)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	p1 := testRawKVPayload(t, "stream-k1", "stream-v1")
	env1 := testPoolEnvelope(p1, true)
	env1.LSN = 1
	if err := w.AppendCommand(env1); err != nil {
		_ = w.Close()
		t.Fatalf("AppendCommand 1: %v", err)
	}
	if err := w.Flush(); err != nil {
		_ = w.Close()
		t.Fatalf("Flush 1: %v", err)
	}
	info1, err := os.Stat(segPath)
	if err != nil {
		_ = w.Close()
		t.Fatalf("Stat 1: %v", err)
	}
	completeEnd := info1.Size()

	// Append a second frame (LSN 2), then truncate its final 4 bytes to create
	// a recognizable torn stream tail with tailLSN == 2.
	p2 := testRawKVPayload(t, "stream-k2", strings.Repeat("z", 128))
	env2 := testPoolEnvelope(p2, false)
	env2.LSN = 2
	if err := w.AppendCommand(env2); err != nil {
		_ = w.Close()
		t.Fatalf("AppendCommand 2: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close writer: %v", err)
	}
	info2, err := os.Stat(segPath)
	if err != nil {
		t.Fatalf("Stat 2: %v", err)
	}
	if err := os.Truncate(segPath, info2.Size()-4); err != nil {
		t.Fatalf("Truncate torn tail: %v", err)
	}
	tornImage, err := os.ReadFile(segPath)
	if err != nil {
		t.Fatalf("ReadFile torn: %v", err)
	}

	// Uncovered tail (InitialLSN=1, tailLSN=2 == InitialLSN+1) must fail closed
	// without mutating the segment.
	if p, err := OpenCommandJournalPool(dir, CommandJournalPoolOptions{
		CommandJournalOptions:           CommandJournalOptions{InitialLSN: 1},
		Lanes:                           4,
		AllowCoveredActiveTerminalTails: true,
	}); err == nil {
		_ = p.Close()
		t.Fatalf("reopen with uncovered stream tail unexpectedly succeeded")
	}
	afterUncovered, err := os.ReadFile(segPath)
	if err != nil || !bytes.Equal(afterUncovered, tornImage) {
		t.Fatalf("uncovered stream reopen mutated segment (err=%v)", err)
	}

	// Covered tail (InitialLSN=2, tailLSN=2 <= InitialLSN) must trim in place
	// and reopen cleanly with 4 lanes.
	reopened, err := OpenCommandJournalPool(dir, CommandJournalPoolOptions{
		CommandJournalOptions:           CommandJournalOptions{InitialLSN: 2},
		Lanes:                           4,
		AllowCoveredActiveTerminalTails: true,
	})
	if err != nil {
		t.Fatalf("reopen with covered stream tail failed: %v", err)
	}
	trimmedInfo, err := os.Stat(segPath)
	if err != nil {
		_ = reopened.Close()
		t.Fatalf("Stat trimmed: %v", err)
	}
	if trimmedInfo.Size() != completeEnd {
		_ = reopened.Close()
		t.Fatalf("trimmed size=%d want %d", trimmedInfo.Size(), completeEnd)
	}
	if err := reopened.Close(); err != nil {
		t.Fatalf("Close reopened: %v", err)
	}
}

func BenchmarkCommandJournalPoolConcurrentAppend(b *testing.B) {
	payload := testRawKVPayload(b, "bench-key-000000001", "bench-value-payload-0123456789abcdef0123456789abcdef")
	payloadCRC := ChecksumCommandPayload(payload)
	for _, lanes := range []int{1, 4, 8} {
		b.Run(fmt.Sprintf("relaxed/lanes=%d", lanes), func(b *testing.B) {
			pool, err := OpenCommandJournalPool(b.TempDir(), CommandJournalPoolOptions{
				CommandJournalOptions: CommandJournalOptions{
					SegmentTargetBytes: 64 << 20,
				},
				Lanes: lanes,
			})
			if err != nil {
				b.Fatalf("OpenCommandJournalPool: %v", err)
			}
			b.Cleanup(func() { _ = pool.Close() })
			var counter atomic.Uint64
			b.ReportAllocs()
			b.SetBytes(int64(len(payload)))
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				laneIdx := int(counter.Add(1)-1) % lanes
				env := testPoolEnvelope(payload, false)
				opts := CommandAppendOptions{
					ImmutableHooks: true,
					TrustedPayload: true,
					PayloadCRC:     payloadCRC,
					HasPayloadCRC:  true,
				}
				for pb.Next() {
					if _, _, err := pool.AppendCommandOnLane(laneIdx, env, opts, false, nil, nil); err != nil {
						b.Error(err)
						return
					}
				}
			})
		})
	}
}
