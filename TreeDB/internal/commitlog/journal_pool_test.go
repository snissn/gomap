package commitlog

import (
	"bytes"
	"encoding/binary"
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

	"github.com/snissn/gomap/TreeDB/internal/crc"
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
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

func TestCommandJournalPoolRejectsCrossLaneDuplicateLSNInCoveredTornTail(t *testing.T) {
	writeCompleteFrame := func(path string, lsn uint64) {
		t.Helper()
		w, err := NewWriter(path)
		if err != nil {
			t.Fatalf("NewWriter(%s): %v", filepath.Base(path), err)
		}
		payload := testRawKVPayload(t, fmt.Sprintf("dup-k-%d", lsn), "complete")
		env := testPoolEnvelope(payload, true)
		env.LSN = lsn
		if err := w.AppendCommand(env); err != nil {
			_ = w.Close()
			t.Fatalf("AppendCommand(%d): %v", lsn, err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close(%s): %v", filepath.Base(path), err)
		}
	}
	writeTornFrame := func(path string, lsn uint64) {
		t.Helper()
		w, err := NewWriter(path)
		if err != nil {
			t.Fatalf("NewWriter(%s): %v", filepath.Base(path), err)
		}
		payload := testRawKVPayload(t, fmt.Sprintf("dup-torn-%d", lsn), strings.Repeat("x", 128))
		env := testPoolEnvelope(payload, false)
		env.LSN = lsn
		if err := w.AppendCommand(env); err != nil {
			_ = w.Close()
			t.Fatalf("AppendCommand(torn %d): %v", lsn, err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close(%s): %v", filepath.Base(path), err)
		}
		info, err := os.Stat(path)
		if err != nil {
			t.Fatalf("Stat(%s): %v", filepath.Base(path), err)
		}
		if err := os.Truncate(path, info.Size()-4); err != nil {
			t.Fatalf("Truncate(%s): %v", filepath.Base(path), err)
		}
	}

	for _, tc := range []struct {
		name         string
		completeLane int
		tornLane     int
	}{
		{name: "complete_lane0_torn_lane1", completeLane: 0, tornLane: 1},
		{name: "torn_lane0_complete_lane1", completeLane: 0, tornLane: 1},
	} {
		if tc.name == "torn_lane0_complete_lane1" {
			tc.completeLane = 1
			tc.tornLane = 0
		}
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			completePath := filepath.Join(dir, CommandSegmentName(tc.completeLane, 1))
			tornPath := filepath.Join(dir, CommandSegmentName(tc.tornLane, 1))
			writeCompleteFrame(completePath, 2)
			writeTornFrame(tornPath, 2)

			origComplete, err := os.ReadFile(completePath)
			if err != nil {
				t.Fatalf("ReadFile complete: %v", err)
			}
			origTorn, err := os.ReadFile(tornPath)
			if err != nil {
				t.Fatalf("ReadFile torn: %v", err)
			}

			p, err := OpenCommandJournalPool(dir, CommandJournalPoolOptions{
				CommandJournalOptions:           CommandJournalOptions{InitialLSN: 2},
				Lanes:                           2,
				AllowCoveredActiveTerminalTails: true,
			})
			if err == nil {
				_ = p.Close()
				t.Fatalf("expected cross-lane duplicate LSN error, got nil")
			}
			if !errors.Is(err, ErrCorrupt) || !errors.Is(err, ErrCommandWALDuplicateLSN) {
				t.Fatalf("err=%v want both ErrCorrupt and ErrCommandWALDuplicateLSN", err)
			}
			afterComplete, err := os.ReadFile(completePath)
			if err != nil || !bytes.Equal(afterComplete, origComplete) {
				t.Fatalf("complete lane mutated on failed duplicate open (err=%v)", err)
			}
			afterTorn, err := os.ReadFile(tornPath)
			if err != nil || !bytes.Equal(afterTorn, origTorn) {
				t.Fatalf("torn lane mutated on failed duplicate open (err=%v)", err)
			}
		})
	}
}

func TestCommandJournalPoolFixedWALRepairedToZeroStillEnforcesIdentity(t *testing.T) {
	if !FixedWALCreationSupported() {
		t.Skip("fixed-container publication is unsupported on this platform")
	}
	dir := t.TempDir()
	poolOpts := CommandJournalPoolOptions{
		CommandJournalOptions: CommandJournalOptions{SegmentTargetBytes: 256 << 10},
		Lanes:                 2,
	}
	pool, err := openCommandJournalPool(dir, poolOpts, false)
	if err != nil {
		t.Fatalf("openCommandJournalPool: %v", err)
	}
	p0 := testRawKVPayload(t, "k0", "v0")
	if _, _, err := pool.AppendCommandOnLane(0, testPoolEnvelope(p0, true), CommandAppendOptions{
		ImmutableHooks: true,
		TrustedPayload: true,
	}, true, nil, nil); err != nil {
		_ = pool.Close()
		t.Fatalf("append lane 0: %v", err)
	}
	// Write ONLY one relaxed frame on lane 1 so repairing it yields logical size 0.
	p1 := testRawKVPayload(t, "k1-only", strings.Repeat("a", 8<<10))
	tailLSN, _, err := pool.AppendCommandOnLane(1, testPoolEnvelope(p1, false), CommandAppendOptions{
		ImmutableHooks: true,
		TrustedPayload: true,
	}, false, nil, nil)
	if err != nil {
		_ = pool.Close()
		t.Fatalf("append lane 1: %v", err)
	}
	lane1Path := pool.LanePath(1)
	if err := pool.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	f, err := os.Open(lane1Path)
	if err != nil {
		t.Fatalf("open lane 1: %v", err)
	}
	state, _, err := loadFixedWAL(f)
	_ = f.Close()
	if err != nil || len(state.extents) != 1 {
		t.Fatalf("loadFixedWAL lane 1: state=%v err=%v", state, err)
	}
	ext := state.extents[0]
	image, err := os.ReadFile(lane1Path)
	if err != nil {
		t.Fatalf("ReadFile lane 1: %v", err)
	}
	image[ext.physical+fixedWALWitnessSize+ext.length-1] ^= 0xff
	clear(image[ext.end-fixedWALWitnessSize : ext.end])
	if err := os.WriteFile(lane1Path, image, 0o600); err != nil {
		t.Fatalf("WriteFile torn lane 1: %v", err)
	}

	// Swap lane 1's inode between scan/repair (which repairs it to logical 0)
	// and writer open: must still fail with segment identity mismatch.
	prevHook := testPoolBeforeOpenActiveLane
	t.Cleanup(func() { testPoolBeforeOpenActiveLane = prevHook })
	testPoolBeforeOpenActiveLane = func(lane int, path string) {
		if lane != 1 {
			return
		}
		data, readErr := os.ReadFile(path)
		if readErr != nil {
			t.Errorf("read %s: %v", path, readErr)
			return
		}
		backup := filepath.Join(filepath.Dir(path), fmt.Sprintf("backup-repaired-zero-%d", time.Now().UnixNano()))
		if err := os.Rename(path, backup); err != nil {
			t.Errorf("rename %s: %v", path, err)
			return
		}
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Errorf("write replacement %s: %v", path, err)
		}
	}

	reopenOpts := poolOpts
	reopenOpts.InitialLSN = tailLSN
	reopenOpts.AllowCoveredActiveTerminalTails = true
	reopened, err := openCommandJournalPool(dir, reopenOpts, false)
	if err == nil {
		_ = reopened.Close()
		t.Fatalf("expected identity mismatch after swapping fixed-WAL container repaired to logical size 0")
	}
	if !strings.Contains(err.Error(), "segment identity changed") {
		t.Fatalf("err=%v want segment identity changed", err)
	}
}

func TestCommandJournalPoolFixedWALInteriorIncompleteExtentFailsClosed(t *testing.T) {
	if !FixedWALCreationSupported() {
		t.Skip("fixed-container publication is unsupported on this platform")
	}
	dir := t.TempDir()
	poolOpts := CommandJournalPoolOptions{
		CommandJournalOptions: CommandJournalOptions{SegmentTargetBytes: 256 << 10},
		Lanes:                 1,
	}
	pool, err := openCommandJournalPool(dir, poolOpts, false)
	if err != nil {
		t.Fatalf("openCommandJournalPool: %v", err)
	}
	p1 := testRawKVPayload(t, "interior-1", strings.Repeat("b", 4<<10))
	if _, _, err := pool.AppendCommandOnLane(0, testPoolEnvelope(p1, false), CommandAppendOptions{
		ImmutableHooks: true,
		TrustedPayload: true,
	}, false, nil, nil); err != nil {
		_ = pool.Close()
		t.Fatalf("append 1: %v", err)
	}
	p2 := testRawKVPayload(t, "after-2", "intact-tail")
	lsn2, _, err := pool.AppendCommandOnLane(0, testPoolEnvelope(p2, true), CommandAppendOptions{
		ImmutableHooks: true,
		TrustedPayload: true,
	}, true, nil, nil)
	if err != nil {
		_ = pool.Close()
		t.Fatalf("append 2: %v", err)
	}
	segPath := pool.LanePath(0)
	if err := pool.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Corrupt extent 0 (interior!) into a recognizable incomplete relaxed extent
	// while leaving extent 1 intact.
	f, err := os.Open(segPath)
	if err != nil {
		t.Fatalf("open seg: %v", err)
	}
	state, _, err := loadFixedWAL(f)
	_ = f.Close()
	if err != nil || len(state.extents) != 2 {
		t.Fatalf("loadFixedWAL: state=%v err=%v", state, err)
	}
	firstExt := state.extents[0]
	image, err := os.ReadFile(segPath)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	image[firstExt.physical+fixedWALWitnessSize+firstExt.length-1] ^= 0xff
	clear(image[firstExt.end-fixedWALWitnessSize : firstExt.end])
	if err := os.WriteFile(segPath, image, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	reopenOpts := poolOpts
	reopenOpts.InitialLSN = lsn2
	reopenOpts.AllowCoveredActiveTerminalTails = true
	if reopened, err := openCommandJournalPool(dir, reopenOpts, false); err == nil {
		_ = reopened.Close()
		t.Fatalf("expected ErrCorrupt for interior incomplete fixed-WAL extent, got nil")
	} else if !errors.Is(err, ErrCorrupt) {
		t.Fatalf("err=%v want ErrCorrupt", err)
	}
	after, err := os.ReadFile(segPath)
	if err != nil || !bytes.Equal(after, image) {
		t.Fatalf("interior incomplete fixed-WAL reopen mutated file (err=%v)", err)
	}
}

// buildSyntheticFixedWALWithIncompleteTail constructs a valid fixed-WAL
// container byte image in pure Go (no Unix syscalls required) containing a
// single recognizable incomplete relaxed extent for lsn.
func buildSyntheticFixedWALWithIncompleteTail(t *testing.T, lsn uint64) []byte {
	t.Helper()
	payload := testRawKVPayload(t, "synth-fixed-k", strings.Repeat("f", 256))
	env := testPoolEnvelope(payload, false)
	env.LSN = lsn
	encoded, err := EncodeCommandFrameV2(env)
	if err != nil {
		t.Fatalf("EncodeCommandFrameV2: %v", err)
	}
	frame := make([]byte, segmentHeaderSize+len(encoded))
	binary.LittleEndian.PutUint32(frame[0:4], uint32(len(encoded)))
	binary.LittleEndian.PutUint32(frame[4:8], crc.Checksum(encoded))
	copy(frame[segmentHeaderSize:], encoded)
	wantExtentCRC := crc.Checksum(frame)

	const capacity = int64(256 << 10)
	image := make([]byte, capacity)
	var identity [16]byte
	for i := range identity {
		identity[i] = byte(i + 1)
	}
	copy(image[0:8], fixedWALMagic[:])
	copy(image[8:24], identity[:])
	binary.LittleEndian.PutUint64(image[24:32], uint64(capacity))
	binary.LittleEndian.PutUint32(image[32:36], crc.Checksum(image[:32]))

	pos := int64(fixedWALHeaderSize)
	end := fixedWALAlign(pos+fixedWALWitnessSize+int64(len(frame))) + fixedWALWitnessSize
	hdr := image[pos : pos+fixedWALWitnessSize]
	copy(hdr[0:8], fixedWALExtentMagic[:])
	copy(hdr[8:24], identity[:])
	binary.LittleEndian.PutUint64(hdr[24:32], uint64(pos))
	binary.LittleEndian.PutUint64(hdr[32:40], 0)
	binary.LittleEndian.PutUint64(hdr[40:48], uint64(len(frame)))
	binary.LittleEndian.PutUint64(hdr[48:56], uint64(end))
	binary.LittleEndian.PutUint64(hdr[56:64], lsn)
	binary.LittleEndian.PutUint64(hdr[64:72], lsn)
	binary.LittleEndian.PutUint32(hdr[72:76], wantExtentCRC)
	binary.LittleEndian.PutUint32(hdr[92:96], crc.Checksum(hdr[:92]))

	copy(image[pos+fixedWALWitnessSize:], frame)
	// Corrupt final payload byte and leave footer all-zero so loadFixedWAL
	// classifies this extent as CommandWALIncompleteFrame.
	image[pos+fixedWALWitnessSize+int64(len(frame))-1] ^= 0xff
	return image
}

func TestCommandJournalPoolFixedWALCoveredTailCrossPlatform(t *testing.T) {
	dir := t.TempDir()
	segPath := filepath.Join(dir, CommandSegmentName(0, 1))
	image := buildSyntheticFixedWALWithIncompleteTail(t, 1)
	if err := os.WriteFile(segPath, image, 0o600); err != nil {
		t.Fatalf("WriteFile synthetic fixed WAL: %v", err)
	}

	opts := CommandJournalPoolOptions{
		CommandJournalOptions: CommandJournalOptions{
			SegmentTargetBytes: 256 << 10,
			InitialLSN:         1,
		},
		Lanes:                           1,
		AllowCoveredActiveTerminalTails: true,
	}
	pool, err := openCommandJournalPool(dir, opts, false)
	if !FixedWALCreationSupported() {
		if err == nil {
			_ = pool.Close()
			t.Fatalf("expected fail-closed error on unsupported platform, got nil")
		}
		if !errors.Is(err, rootpublication.ErrNamespacePersistenceUnsupported) {
			t.Fatalf("err=%v want ErrNamespacePersistenceUnsupported", err)
		}
		after, readErr := os.ReadFile(segPath)
		if readErr != nil || !bytes.Equal(after, image) {
			t.Fatalf("unsupported platform mutated synthetic fixed WAL (err=%v)", readErr)
		}
		return
	}
	if err != nil {
		t.Fatalf("openCommandJournalPool on supported platform failed: %v", err)
	}
	if err := pool.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	f, err := os.Open(segPath)
	if err != nil {
		t.Fatalf("open repaired: %v", err)
	}
	state, _, err := loadFixedWAL(f)
	_ = f.Close()
	if err != nil {
		t.Fatalf("loadFixedWAL repaired: %v", err)
	}
	if len(state.incomplete) != 0 || state.logical != 0 {
		t.Fatalf("repaired state incomplete=%d logical=%d want 0, 0", len(state.incomplete), state.logical)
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

func TestCommandJournalPoolSealedFrontierRequiresSyncedDurableFrame(t *testing.T) {
	dir := t.TempDir()
	pool, err := OpenCommandJournalPool(dir, CommandJournalPoolOptions{
		Lanes: 4,
	})
	if err != nil {
		t.Fatalf("OpenCommandJournalPool: %v", err)
	}
	defer func() { _ = pool.Close() }()

	// Append a relaxed frame on lane 1 (LSN 1).
	lsn1, _, err := pool.AppendCommandOnLane(1, testPoolEnvelope(testRawKVPayload(t, "k1", "v1"), false), CommandAppendOptions{}, false, nil, nil)
	if err != nil {
		t.Fatalf("AppendCommandOnLane relaxed: %v", err)
	}
	if lsn1 != 1 {
		t.Fatalf("lsn1=%d, want 1", lsn1)
	}

	// Capture only dirty lanes (lane 1) and sync lane 1's handle, but do NOT
	// call MarkCapturedPrefixSynced yet.
	captures, frontier, err := pool.CaptureSyncs()
	if err != nil {
		t.Fatalf("CaptureSyncs: %v", err)
	}
	defer func() {
		for _, c := range captures {
			if c != nil {
				c.Release()
			}
		}
	}()
	if frontier != 1 {
		t.Fatalf("CaptureSyncs frontier=%d, want 1", frontier)
	}
	if captures[1] == nil {
		t.Fatalf("expected lane 1 capture handle")
	}
	for i, c := range captures {
		if i != 1 && c != nil {
			t.Fatalf("expected clean lane %d to be skipped, got handle %+v", i, c)
		}
	}
	if err := captures[1].Sync(); err != nil {
		t.Fatalf("captures[1].Sync: %v", err)
	}

	// Capture a deferred durable barrier on lane 0 (LSN 2), emitting
	// emittedDurableLSN=2 BEFORE lane 0's fdatasync runs.
	barrierLSN, barrierCap, err := pool.CaptureContiguousDurableBarrier(1, nil)
	if err != nil {
		t.Fatalf("CaptureContiguousDurableBarrier: %v", err)
	}
	if barrierLSN != 2 || barrierCap == nil {
		t.Fatalf("barrierLSN=%d barrierCap=%v, want 2 and non-nil", barrierLSN, barrierCap)
	}
	defer barrierCap.Release()

	// Now call MarkCapturedPrefixSynced for lane 1's relaxed capture while
	// barrier 2 is STILL unsynced on lane 0. sealedFrontier MUST NOT advance
	// using the unsynced emittedDurableLSN=2.
	pool.MarkCapturedPrefixSynced(captures, frontier)
	pool.frontierMu.Lock()
	gotSealed := pool.sealedFrontier
	gotSyncedDurable := pool.syncedDurableLSN
	pool.frontierMu.Unlock()
	if gotSealed != 0 || gotSyncedDurable != 0 {
		t.Fatalf("before barrier fsync: sealedFrontier=%d syncedDurableLSN=%d, want 0 and 0", gotSealed, gotSyncedDurable)
	}

	// Once barrier 2 actually fsyncs and completes, sealedFrontier advances to 2.
	if err := barrierCap.Sync(); err != nil {
		t.Fatalf("barrierCap.Sync: %v", err)
	}
	if err := pool.CompleteContiguousDurableBarrier(barrierLSN, nil); err != nil {
		t.Fatalf("CompleteContiguousDurableBarrier: %v", err)
	}
	pool.frontierMu.Lock()
	gotSealed = pool.sealedFrontier
	gotSyncedDurable = pool.syncedDurableLSN
	pool.frontierMu.Unlock()
	if gotSealed != 2 || gotSyncedDurable != 2 {
		t.Fatalf("after barrier fsync: sealedFrontier=%d syncedDurableLSN=%d, want 2 and 2", gotSealed, gotSyncedDurable)
	}
}

func TestCommandJournalPoolCaptureBarrierDepTargetCoversPreBarrierFrontier(t *testing.T) {
	dir := t.TempDir()
	pool, err := OpenCommandJournalPool(dir, CommandJournalPoolOptions{
		Lanes: 4,
	})
	if err != nil {
		t.Fatalf("OpenCommandJournalPool: %v", err)
	}
	defer func() { _ = pool.Close() }()

	lsn1, _, err := pool.AppendCommandOnLane(1, testPoolEnvelope(testRawKVPayload(t, "k1", "v1"), false), CommandAppendOptions{}, false, nil, nil)
	if err != nil || lsn1 != 1 {
		t.Fatalf("append lsn1=(%d, %v), want (1, nil)", lsn1, err)
	}
	lsn2, _, err := pool.AppendCommandOnLane(2, testPoolEnvelope(testRawKVPayload(t, "k2", "v2"), false), CommandAppendOptions{}, false, nil, nil)
	if err != nil || lsn2 != 2 {
		t.Fatalf("append lsn2=(%d, %v), want (2, nil)", lsn2, err)
	}

	var observedDepTarget uint64
	barrierLSN, barrierCap, err := pool.CaptureContiguousDurableBarrier(1, func(depTarget uint64) error {
		observedDepTarget = depTarget
		return nil
	})
	if err != nil {
		t.Fatalf("CaptureContiguousDurableBarrier: %v", err)
	}
	if barrierCap != nil {
		defer barrierCap.Release()
	}
	if barrierLSN != 3 {
		t.Fatalf("barrierLSN=%d, want 3", barrierLSN)
	}
	if observedDepTarget != 2 {
		t.Fatalf("beforeBarrier depTarget=%d, want 2 (must cover full preBarrierTarget=barrierLSN-1)", observedDepTarget)
	}
	if err := barrierCap.Sync(); err != nil {
		t.Fatalf("barrierCap.Sync: %v", err)
	}
	if err := pool.CompleteContiguousDurableBarrier(barrierLSN, nil); err != nil {
		t.Fatalf("CompleteContiguousDurableBarrier: %v", err)
	}
}

func TestCommandJournalPoolSingleLaneCaptureSyncsIncludesRetiredLaneFrontier(t *testing.T) {
	dir := t.TempDir()
	pool4, err := OpenCommandJournalPool(dir, CommandJournalPoolOptions{
		Lanes: 4,
	})
	if err != nil {
		t.Fatalf("OpenCommandJournalPool(4): %v", err)
	}
	lsn1, _, err := pool4.AppendCommandOnLane(0, testPoolEnvelope(testRawKVPayload(t, "k1", "v1"), true), CommandAppendOptions{}, true, nil, nil)
	if err != nil || lsn1 != 1 {
		t.Fatalf("append lane0=(%d, %v), want (1, nil)", lsn1, err)
	}
	lsn2, _, err := pool4.AppendCommandOnLane(1, testPoolEnvelope(testRawKVPayload(t, "k2", "v2"), false), CommandAppendOptions{}, false, nil, nil)
	if err != nil || lsn2 != 2 {
		t.Fatalf("append lane1=(%d, %v), want (2, nil)", lsn2, err)
	}
	if err := pool4.Close(); err != nil {
		t.Fatalf("pool4.Close: %v", err)
	}

	pool1, err := OpenCommandJournalPool(dir, CommandJournalPoolOptions{
		Lanes: 1,
	})
	if err != nil {
		t.Fatalf("OpenCommandJournalPool(1): %v", err)
	}
	defer func() { _ = pool1.Close() }()

	captures, frontier, err := pool1.CaptureSyncs()
	if err != nil {
		t.Fatalf("CaptureSyncs: %v", err)
	}
	for _, c := range captures {
		if c != nil {
			defer c.Release()
		}
	}
	if frontier != 2 {
		t.Fatalf("single-lane CaptureSyncs frontier=%d, want 2 (must include retired lane frontier)", frontier)
	}
}

func TestCommandJournalPoolSyncDirtyLanesThroughCurrent(t *testing.T) {
	dir := t.TempDir()
	pool, err := OpenCommandJournalPool(dir, CommandJournalPoolOptions{
		Lanes: 4,
	})
	if err != nil {
		t.Fatalf("OpenCommandJournalPool: %v", err)
	}
	defer func() { _ = pool.Close() }()

	lsn1, _, err := pool.AppendCommandOnLane(1, testPoolEnvelope(testRawKVPayload(t, "k1", "v1"), false), CommandAppendOptions{}, false, nil, nil)
	if err != nil || lsn1 != 1 {
		t.Fatalf("append lane1=(%d, %v), want (1, nil)", lsn1, err)
	}
	lsn2, _, err := pool.AppendCommandOnLane(2, testPoolEnvelope(testRawKVPayload(t, "k2", "v2"), false), CommandAppendOptions{}, false, nil, nil)
	if err != nil || lsn2 != 2 {
		t.Fatalf("append lane2=(%d, %v), want (2, nil)", lsn2, err)
	}
	if got := pool.DurableFrontier(); got != 0 {
		t.Fatalf("before SyncDirtyLanesThroughCurrent: DurableFrontier=%d, want 0", got)
	}
	if err := pool.SyncDirtyLanesThroughCurrent(); err != nil {
		t.Fatalf("SyncDirtyLanesThroughCurrent: %v", err)
	}
	if got := pool.DurableFrontier(); got != 2 {
		t.Fatalf("after SyncDirtyLanesThroughCurrent: DurableFrontier=%d, want 2", got)
	}
	// Second call with no new dirty lanes is a no-op.
	if err := pool.SyncDirtyLanesThroughCurrent(); err != nil {
		t.Fatalf("second SyncDirtyLanesThroughCurrent: %v", err)
	}
}

func TestCommandJournalPoolAdaptiveLane0SmallCapturedDurableSingleSyncRound(t *testing.T) {
	dir := t.TempDir()
	var barrierCount atomic.Int64
	pool, err := OpenCommandJournalPool(dir, CommandJournalPoolOptions{
		CommandJournalOptions: CommandJournalOptions{
			SegmentTargetBytes: 1 << 20,
		},
		Lanes: 4,
		OnDurableBarrierAppended: func(uint64) {
			barrierCount.Add(1)
		},
	})
	if err != nil {
		t.Fatalf("OpenCommandJournalPool: %v", err)
	}
	defer func() { _ = pool.Close() }()

	// Small durable appends (< AdaptiveLaneFanoutMinBytes) must select lane 0,
	// while small relaxed appends must still fan out round-robin.
	for i := 0; i < 8; i++ {
		if lane := pool.NextLaneIndexForAppend(128, true); lane != 0 {
			t.Fatalf("small durable NextLaneIndexForAppend=%d, want 0", lane)
		}
	}
	relaxedSeen := make(map[int]bool)
	for i := 0; i < 4; i++ {
		relaxedSeen[pool.NextLaneIndexForAppend(128, false)] = true
	}
	if len(relaxedSeen) != 4 {
		t.Fatalf("small relaxed NextLaneIndexForAppend touched %d lanes, want 4", len(relaxedSeen))
	}

	// Concurrent small capturedDurable point + command appends must all coalesce
	// onto lane 0 as CommandDurabilityDurable with zero barrier frames.
	const workers = 8
	const perWorker = 4
	const total = workers * perWorker
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				k := []byte(fmt.Sprintf("w%d-k%02d", workerID, i))
				v := []byte("small-val-128b-payload")
				if i%2 == 0 {
					lane := pool.NextLaneIndexForAppend(len(k)+len(v), true)
					if lane != 0 {
						errCh <- fmt.Errorf("worker %d iter %d point lane=%d want 0", workerID, i, lane)
						return
					}
					lsn, _, err := pool.AppendRawKVPointCommandV2ObservedAndFlush(
						lane, CommandDurabilityDurable, 0, RawKVOpSet, k, v, 0,
						false, false, false, nil, nil,
					)
					if err != nil {
						errCh <- fmt.Errorf("worker %d iter %d point append: %w", workerID, i, err)
						return
					}
					if got := pool.EmittedDurableLSN(); got < lsn {
						errCh <- fmt.Errorf("worker %d iter %d EmittedDurableLSN=%d < lsn=%d", workerID, i, got, lsn)
						return
					}
				} else {
					payload, err := makeTestRawKVPayload(string(k), string(v))
					if err != nil {
						errCh <- err
						return
					}
					lane := pool.NextLaneIndexForAppend(len(payload), true)
					if lane != 0 {
						errCh <- fmt.Errorf("worker %d iter %d cmd lane=%d want 0", workerID, i, lane)
						return
					}
					lsn, _, err := pool.AppendCommandOnLane(
						lane,
						testPoolEnvelope(payload, true),
						CommandAppendOptions{ImmutableHooks: true, TrustedPayload: true, DeferFixedFlush: true},
						false, nil, nil,
					)
					if err != nil {
						errCh <- fmt.Errorf("worker %d iter %d cmd append: %w", workerID, i, err)
						return
					}
					if got := pool.EmittedDurableLSN(); got < lsn {
						errCh <- fmt.Errorf("worker %d iter %d EmittedDurableLSN=%d < lsn=%d", workerID, i, got, lsn)
						return
					}
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	captures, frontier, err := pool.CaptureSyncs()
	if err != nil {
		t.Fatalf("CaptureSyncs: %v", err)
	}
	defer func() {
		for _, c := range captures {
			if c != nil {
				c.Release()
			}
		}
	}()
	if frontier != total {
		t.Fatalf("CaptureSyncs frontier=%d, want %d", frontier, total)
	}
	if captures[0] == nil {
		t.Fatalf("expected lane 0 to be captured")
	}
	for lane := 1; lane < len(captures); lane++ {
		if captures[lane] != nil {
			t.Fatalf("expected sibling lane %d to remain clean, got non-nil capture (LSN=%d)", lane, captures[lane].LSN)
		}
	}
	if got := pool.EmittedDurableLSN(); got != total {
		t.Fatalf("EmittedDurableLSN=%d, want %d", got, total)
	}

	// Single sync round on lane 0 must advance durableFrontier, syncedDurableLSN,
	// and sealedFrontier to total with zero barrier frames.
	if err := captures[0].Sync(); err != nil {
		t.Fatalf("lane 0 Sync: %v", err)
	}
	pool.MarkCapturedPrefixSynced(captures, frontier)

	pool.frontierMu.Lock()
	gotDurable := pool.durableFrontier
	gotSyncedDurable := pool.syncedDurableLSN
	gotSealed := pool.sealedFrontier
	pool.frontierMu.Unlock()
	if gotDurable != total || gotSyncedDurable != total || gotSealed != total {
		t.Fatalf("post-sync frontiers=(durable:%d syncedDurable:%d sealed:%d), want all %d", gotDurable, gotSyncedDurable, gotSealed, total)
	}

	// CaptureContiguousDurableBarrier must be a zero-barrier no-op since
	// sealedFrontier already covers frontier.
	barrierLSN, barrierCap, err := pool.CaptureContiguousDurableBarrier(frontier, nil)
	if err != nil || barrierLSN != 0 || barrierCap != nil {
		t.Fatalf("CaptureContiguousDurableBarrier=(%d, %v, %v), want (0, nil, nil)", barrierLSN, barrierCap, err)
	}
	if got := barrierCount.Load(); got != 0 {
		t.Fatalf("OnDurableBarrierAppended called %d times, want 0", got)
	}
	if got := pool.AppendedLSN(); got != total {
		t.Fatalf("AppendedLSN=%d, want %d (no extra barrier LSN)", got, total)
	}
}

func TestCommandJournalPoolAdaptiveLargePayloadsFanOutAndSeal(t *testing.T) {
	dir := t.TempDir()
	pool, err := OpenCommandJournalPool(dir, CommandJournalPoolOptions{
		CommandJournalOptions: CommandJournalOptions{
			SegmentTargetBytes: 2 << 20,
		},
		Lanes: 4,
	})
	if err != nil {
		t.Fatalf("OpenCommandJournalPool: %v", err)
	}
	defer func() { _ = pool.Close() }()

	largeVal := string(make([]byte, AdaptiveLaneFanoutMinBytes))
	const frames = 8
	for i := 0; i < frames; i++ {
		payload, err := makeTestRawKVPayload(fmt.Sprintf("big-k-%02d", i), largeVal)
		if err != nil {
			t.Fatalf("makeTestRawKVPayload(%d): %v", i, err)
		}
		if len(payload) < AdaptiveLaneFanoutMinBytes {
			t.Fatalf("payload len=%d < AdaptiveLaneFanoutMinBytes=%d", len(payload), AdaptiveLaneFanoutMinBytes)
		}
		lane := pool.NextLaneIndexForAppend(len(payload), true)
		if _, _, err := pool.AppendCommandOnLane(
			lane,
			testPoolEnvelope(payload, true),
			CommandAppendOptions{ImmutableHooks: true, TrustedPayload: true, DeferFixedFlush: true},
			false, nil, nil,
		); err != nil {
			t.Fatalf("AppendCommandOnLane(%d): %v", i, err)
		}
	}

	captures, frontier, err := pool.CaptureSyncs()
	if err != nil {
		t.Fatalf("CaptureSyncs: %v", err)
	}
	defer func() {
		for _, c := range captures {
			if c != nil {
				c.Release()
			}
		}
	}()
	if frontier != frames {
		t.Fatalf("frontier=%d, want %d", frontier, frames)
	}
	dirtyLanes := 0
	for _, c := range captures {
		if c != nil {
			dirtyLanes++
			if err := c.Sync(); err != nil {
				t.Fatalf("lane sync: %v", err)
			}
		}
	}
	if dirtyLanes != 4 {
		t.Fatalf("large payloads touched %d lanes, want 4", dirtyLanes)
	}
	pool.MarkCapturedPrefixSynced(captures, frontier)
	barrierLSN, barrierCap, err := pool.CaptureContiguousDurableBarrier(frontier, nil)
	if err != nil || barrierLSN == 0 || barrierCap == nil {
		t.Fatalf("CaptureContiguousDurableBarrier=(%d, %v, %v), want non-zero barrier", barrierLSN, barrierCap, err)
	}
	defer barrierCap.Release()
	if err := barrierCap.Sync(); err != nil {
		t.Fatalf("barrier Sync: %v", err)
	}
	if err := pool.CompleteContiguousDurableBarrier(barrierLSN, nil); err != nil {
		t.Fatalf("CompleteContiguousDurableBarrier: %v", err)
	}
	if got := pool.DurableFrontier(); got < barrierLSN {
		t.Fatalf("DurableFrontier=%d, want >= %d", got, barrierLSN)
	}
}

func TestCommandJournalPoolAdaptiveMixedSmallAndLargeConcurrentRecovery(t *testing.T) {
	runWithTimeout(t, 30*time.Second, func() {
		dir := t.TempDir()
		pool, err := OpenCommandJournalPool(dir, CommandJournalPoolOptions{
			CommandJournalOptions: CommandJournalOptions{
				SegmentTargetBytes: 2 << 20,
			},
			Lanes: 4,
		})
		if err != nil {
			t.Fatalf("OpenCommandJournalPool: %v", err)
		}

		largeVal := string(make([]byte, AdaptiveLaneFanoutMinBytes))
		const workers = 6
		const perWorker = 10
		var wg sync.WaitGroup
		errCh := make(chan error, workers)
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func(workerID int) {
				defer wg.Done()
				for i := 0; i < perWorker; i++ {
					isLarge := (workerID+i)%3 == 0
					syncWrite := (i%2 == 0)
					val := "tiny-val"
					if isLarge {
						val = largeVal
					}
					payload, err := makeTestRawKVPayload(fmt.Sprintf("mix-w%d-%02d", workerID, i), val)
					if err != nil {
						errCh <- err
						return
					}
					lane := pool.NextLaneIndexForAppend(len(payload), true)
					lsn, _, err := pool.AppendCommandOnLane(
						lane,
						testPoolEnvelope(payload, true),
						CommandAppendOptions{ImmutableHooks: true, TrustedPayload: true},
						syncWrite, nil, nil,
					)
					if err != nil {
						errCh <- fmt.Errorf("worker %d iter %d: %w", workerID, i, err)
						return
					}
					if syncWrite {
						if got := pool.DurableFrontier(); got < lsn {
							errCh <- fmt.Errorf("worker %d iter %d DurableFrontier=%d < lsn=%d", workerID, i, got, lsn)
							return
						}
					}
				}
			}(w)
		}
		wg.Wait()
		close(errCh)
		for err := range errCh {
			_ = pool.Close()
			t.Fatal(err)
		}

		captures, frontier, err := pool.CaptureSyncs()
		if err != nil {
			_ = pool.Close()
			t.Fatalf("CaptureSyncs: %v", err)
		}
		for _, c := range captures {
			if c != nil {
				if syncErr := c.Sync(); syncErr != nil {
					c.Release()
					_ = pool.Close()
					t.Fatalf("capture Sync: %v", syncErr)
				}
				c.Release()
			}
		}
		pool.MarkCapturedPrefixSynced(captures, frontier)
		if _, err := pool.SealContiguousDurableBarrierWithHook(frontier, nil); err != nil {
			_ = pool.Close()
			t.Fatalf("SealContiguousDurableBarrierWithHook: %v", err)
		}

		wantMaxLSN := pool.AppendedLSN()
		pool.frontierMu.Lock()
		gotDurable := pool.durableFrontier
		gotSyncedDurable := pool.syncedDurableLSN
		gotSealed := pool.sealedFrontier
		pool.frontierMu.Unlock()
		if gotDurable != wantMaxLSN || gotSyncedDurable != wantMaxLSN || gotSealed != wantMaxLSN {
			_ = pool.Close()
			t.Fatalf("frontiers=(durable:%d syncedDurable:%d sealed:%d), want all %d", gotDurable, gotSyncedDurable, gotSealed, wantMaxLSN)
		}
		if err := pool.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		// Reopen pool and verify global LSN contiguity & clean recovery across all lanes.
		reopened, err := OpenCommandJournalPool(dir, CommandJournalPoolOptions{
			CommandJournalOptions: CommandJournalOptions{
				SegmentTargetBytes: 2 << 20,
			},
			Lanes: 4,
		})
		if err != nil {
			t.Fatalf("reopen OpenCommandJournalPool: %v", err)
		}
		defer func() { _ = reopened.Close() }()
		if got := reopened.AppendedLSN(); got != wantMaxLSN {
			t.Fatalf("reopened AppendedLSN=%d, want %d", got, wantMaxLSN)
		}
		if got := reopened.NextLSN(); got != wantMaxLSN+1 {
			t.Fatalf("reopened NextLSN=%d, want %d", got, wantMaxLSN+1)
		}
	})
}

func TestCommandJournalPoolAdaptiveNoDurableDirectBehindUnsyncedRelaxedOnLane0(t *testing.T) {
	dir := t.TempDir()
	pool, err := OpenCommandJournalPool(dir, CommandJournalPoolOptions{
		CommandJournalOptions: CommandJournalOptions{
			SegmentTargetBytes: 1 << 20,
		},
		Lanes: 4,
	})
	if err != nil {
		t.Fatalf("OpenCommandJournalPool: %v", err)
	}
	defer func() { _ = pool.Close() }()

	// 1. Append an unsynced CommandDurabilityRelaxed frame n directly on lane 0.
	relaxedPayload, err := makeTestRawKVPayload("relaxed-k", "relaxed-v")
	if err != nil {
		t.Fatalf("makeTestRawKVPayload: %v", err)
	}
	lsnRelaxed, _, err := pool.AppendCommandOnLane(
		0,
		testPoolEnvelope(relaxedPayload, false),
		CommandAppendOptions{ImmutableHooks: true, TrustedPayload: true},
		false, nil, nil,
	)
	if err != nil {
		t.Fatalf("AppendCommandOnLane(relaxed): %v", err)
	}
	if got := pool.EmittedDurableLSN(); got != 0 {
		t.Fatalf("EmittedDurableLSN after relaxed append=%d, want 0", got)
	}
	pool.frontierMu.Lock()
	gotUnsyncedRelaxed := pool.unsyncedRelaxed
	gotUnsyncedNonLane0 := pool.unsyncedNonLane0
	gotUnsyncedRotated := pool.unsyncedRotated
	pool.frontierMu.Unlock()
	if gotUnsyncedRelaxed != 1 || gotUnsyncedNonLane0 != 0 || gotUnsyncedRotated != 0 {
		t.Fatalf("counters after lane-0 relaxed=(relaxed:%d nonLane0:%d rotated:%d), want (1, 0, 0)",
			gotUnsyncedRelaxed, gotUnsyncedNonLane0, gotUnsyncedRotated)
	}

	// 2. Subsequent small capturedDurable command append n+1 on lane 0 MUST NOT
	// emit CommandDurabilityDurable directly behind unsynced relaxed frame n.
	capPayload, err := makeTestRawKVPayload("cap-cmd-k", "cap-cmd-v")
	if err != nil {
		t.Fatalf("makeTestRawKVPayload: %v", err)
	}
	lsnCapCmd, _, err := pool.AppendCommandOnLane(
		0,
		testPoolEnvelope(capPayload, true),
		CommandAppendOptions{ImmutableHooks: true, TrustedPayload: true, DeferFixedFlush: true},
		false, nil, nil,
	)
	if err != nil {
		t.Fatalf("AppendCommandOnLane(capturedDurable behind relaxed): %v", err)
	}
	if lsnCapCmd != lsnRelaxed+1 {
		t.Fatalf("lsnCapCmd=%d, want %d", lsnCapCmd, lsnRelaxed+1)
	}
	if got := pool.EmittedDurableLSN(); got != 0 {
		t.Fatalf("EmittedDurableLSN=%d after capturedDurable command behind unsynced relaxed, want 0", got)
	}

	// 3. Subsequent small capturedDurable point append n+2 on lane 0 MUST ALSO
	// fall back to Relaxed rather than emitting CommandDurabilityDurable directly.
	lsnCapPoint, _, err := pool.AppendRawKVPointCommandV2ObservedAndFlush(
		0, CommandDurabilityDurable, 0, RawKVOpSet, []byte("cap-pt-k"), []byte("cap-pt-v"), 0,
		false, false, false, nil, nil,
	)
	if err != nil {
		t.Fatalf("AppendRawKVPointCommandV2ObservedAndFlush(capturedDurable behind relaxed): %v", err)
	}
	if lsnCapPoint != lsnCapCmd+1 {
		t.Fatalf("lsnCapPoint=%d, want %d", lsnCapPoint, lsnCapCmd+1)
	}
	if got := pool.EmittedDurableLSN(); got != 0 {
		t.Fatalf("EmittedDurableLSN=%d after capturedDurable point behind unsynced relaxed, want 0", got)
	}

	// Verify on-disk frames for lsnRelaxed..lsnCapPoint are all Relaxed until sealed.
	captures, frontier, err := pool.CaptureSyncs()
	if err != nil {
		t.Fatalf("CaptureSyncs: %v", err)
	}
	if frontier != lsnCapPoint {
		t.Fatalf("CaptureSyncs frontier=%d, want %d", frontier, lsnCapPoint)
	}
	for lane, c := range captures {
		if lane == 0 {
			if c == nil {
				t.Fatalf("expected lane 0 to be captured")
			}
			if err := c.Sync(); err != nil {
				c.Release()
				t.Fatalf("lane 0 Sync: %v", err)
			}
			c.Release()
		} else if c != nil {
			c.Release()
			t.Fatalf("expected sibling lane %d to remain clean", lane)
		}
	}
	pool.MarkCapturedPrefixSynced(captures, frontier)

	pool.frontierMu.Lock()
	gotUnsyncedRelaxed = pool.unsyncedRelaxed
	gotSealed := pool.sealedFrontier
	pool.frontierMu.Unlock()
	if gotUnsyncedRelaxed != 0 {
		t.Fatalf("unsyncedRelaxed after sync=%d, want 0", gotUnsyncedRelaxed)
	}
	if gotSealed != 0 {
		t.Fatalf("sealedFrontier before barrier=%d, want 0 (frames were Relaxed)", gotSealed)
	}

	// Seal with a durable barrier now that all predecessors are synced.
	barrierLSN, err := pool.SealContiguousDurableBarrierWithHook(frontier, nil)
	if err != nil {
		t.Fatalf("SealContiguousDurableBarrierWithHook: %v", err)
	}
	if barrierLSN != lsnCapPoint+1 {
		t.Fatalf("barrierLSN=%d, want %d", barrierLSN, lsnCapPoint+1)
	}
	if got := pool.EmittedDurableLSN(); got != barrierLSN {
		t.Fatalf("EmittedDurableLSN after barrier=%d, want %d", got, barrierLSN)
	}

	// 4. Now that unsyncedRelaxed == 0, a subsequent small capturedDurable append
	// on lane 0 MUST emit CommandDurabilityDurable directly again.
	afterLSN, _, err := pool.AppendRawKVPointCommandV2ObservedAndFlush(
		0, CommandDurabilityDurable, 0, RawKVOpSet, []byte("after-k"), []byte("after-v"), 0,
		false, false, false, nil, nil,
	)
	if err != nil {
		t.Fatalf("AppendRawKVPointCommandV2ObservedAndFlush(after seal): %v", err)
	}
	if got := pool.EmittedDurableLSN(); got != afterLSN {
		t.Fatalf("EmittedDurableLSN after seal=%d, want %d", got, afterLSN)
	}
}
