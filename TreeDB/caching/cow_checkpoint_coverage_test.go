package caching

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/commitlog"
	"github.com/snissn/gomap/TreeDB/internal/transactionowner"
)

var errCOWCheckpointWALFence = errors.New("test: COW checkpoint WAL fence refused")

type cowCheckpointWALBackend struct {
	*backenddb.DB
	failRotation, failFlush    bool
	rotations, flushes         int
	syncRotations, syncFlushes int
}

func (b *cowCheckpointWALBackend) RotateCommandWALActiveSegment(sync bool) error {
	b.rotations++
	if sync {
		b.syncRotations++
	}
	if b.failRotation {
		return errCOWCheckpointWALFence
	}
	return b.DB.RotateCommandWALActiveSegment(sync)
}
func (b *cowCheckpointWALBackend) FlushCommandWAL(sync bool) error {
	b.flushes++
	if sync {
		b.syncFlushes++
	}
	if b.failFlush {
		return errCOWCheckpointWALFence
	}
	return b.DB.FlushCommandWAL(sync)
}

func (b *cowCheckpointWALBackend) SyncPrivateCOWGenerationWAL(owner *transactionowner.Owner) error {
	b.syncFlushes++
	return b.DB.SyncPrivateCOWGenerationWAL(owner)
}

// There is deliberately no public raw notification for this native-only frame.
// The original accepted ticket is the coverage proof, including an empty final
// raw batch. Wrapper coverage must not replace it or cause a separate commit.
func TestCOWCheckpointCompleteCoverageAndWALFence(t *testing.T) {
	registerNativeBridgeTestCommand()
	for _, mode := range []string{"checkpoint", "close", "rotation-error", "flush-error"} {
		t.Run(mode, func(t *testing.T) {
			cache, backend := nativeBridgeFixture(t, true)
			capture, err := backend.CaptureNativeSemanticState()
			if err != nil {
				t.Fatal(err)
			}
			payload, err := commitlog.EncodeCollectionInsertBatchByIDPayload("native", []commitlog.CollectionDocument{{ID: []byte("id"), Document: []byte(`{"v":1}`)}})
			if err != nil {
				t.Fatal(err)
			}
			intent, err := backend.NewCommandWALIntent(commitlog.CommandKindCollectionInsertBatchByID, commitlog.CommandScopeCollection, commitlog.PayloadFormatCollectionInsertBatchByIDV1, payload)
			if err != nil {
				t.Fatal(err)
			}
			publication := &backenddb.NativePreparedPublication{Basis: capture.State(), State: nativeBridgeState(t, capture), StartSequence: capture.LogicalSequence()}
			result, err := backend.WriteNativePublication(publication, intent, false)
			if err != nil || !result.LogicalInstalled || result.AssignedLSN != 1 || result.Seal.Valid() {
				t.Fatalf("unsealed original native frame=%+v %v", result, err)
			}
			if err := capture.Close(); err != nil {
				t.Fatal(err)
			}
			original := cache.cow.prefix.LogicalFrontiers()
			if original.C != 1 || original.S.CanonicalLSN != 0 || backend.CommandWALActiveBytes() == 0 {
				t.Fatalf("missing pending original frame: %+v", original)
			}
			wal := &cowCheckpointWALBackend{DB: backend, failRotation: mode == "rotation-error", failFlush: mode == "flush-error"}
			cache.backend = wal
			cache.SetCommandWALCheckpointPublishHook(func(bool) (uint64, []backenddb.CommandWALLSNRange, error) {
				t.Error("COW consulted per-producer coverage")
				return 99, []backenddb.CommandWALLSNRange{{First: 99, Last: 99}}, errors.New("obsolete producer range")
			})
			cleanups := 0
			cache.SetCommandWALCheckpointCleanupHook(func(bool) error {
				cleanups++
				if backend.State().AppliedCommandLSN != 1 {
					t.Error("cleanup ran without complete applied cut")
				}
				return nil
			})
			if mode == "rotation-error" || mode == "flush-error" {
				if err := cache.Checkpoint(); !errors.Is(err, errCOWCheckpointWALFence) {
					t.Fatalf("original fence error=%v", err)
				}
				failed := cache.cow.prefix.LogicalFrontiers()
				if failed.V != original.V || failed.C != original.C || failed.S != original.S || backend.State().AppliedCommandLSN != 0 || cleanups != 0 {
					t.Fatalf("failed fence published/dropped prefix: %+v -> %+v cleanup=%d", original, failed, cleanups)
				}
				wal.failRotation, wal.failFlush = false, false
			}
			if mode == "close" {
				if err := cache.Close(); err != nil {
					t.Fatal(err)
				}
			} else {
				before := backend.State().CommitSeq
				if err := cache.Checkpoint(); err != nil {
					t.Fatal(err)
				}
				frontier := cache.cow.prefix.LogicalFrontiers()
				if frontier.S.CanonicalLSN != 1 || frontier.S.LogicalSequence != original.V || backend.State().CommitSeq != before+1 {
					t.Fatalf("not one exact accepted-cut publication: %+v", frontier)
				}
				if backend.CommandWALActiveBytes() != 0 || cleanups != 1 {
					t.Fatalf("native-only completion lost rotation/cleanup: bytes=%d cleanup=%d", backend.CommandWALActiveBytes(), cleanups)
				}
				if err := cache.Close(); err != nil {
					t.Fatal(err)
				}
			}
			if wal.rotations == 0 || wal.flushes == 0 || cleanups != 1 {
				t.Fatalf("missing WAL/completion work: rotate=%d flush=%d cleanup=%d", wal.rotations, wal.flushes, cleanups)
			}
			if stats := cache.COWMemoryStats(); stats.TotalBytes != 0 {
				t.Fatalf("original native cleanup debt: %+v", stats)
			}
		})
	}
}

func TestCOWCheckpointRelaxedDefersWALFlushSync(t *testing.T) {
	registerNativeBridgeTestCommand()
	cache, backend := nativeBridgeFixture(t, true)
	cache.relaxedSync = true

	capture, err := backend.CaptureNativeSemanticState()
	if err != nil {
		t.Fatal(err)
	}
	payload, err := commitlog.EncodeCollectionInsertBatchByIDPayload("native", []commitlog.CollectionDocument{{ID: []byte("id-relaxed"), Document: []byte(`{"v":1}`)}})
	if err != nil {
		t.Fatal(err)
	}
	intent, err := backend.NewCommandWALIntent(commitlog.CommandKindCollectionInsertBatchByID, commitlog.CommandScopeCollection, commitlog.PayloadFormatCollectionInsertBatchByIDV1, payload)
	if err != nil {
		t.Fatal(err)
	}
	publication := &backenddb.NativePreparedPublication{Basis: capture.State(), State: nativeBridgeState(t, capture), StartSequence: capture.LogicalSequence()}
	result, err := backend.WriteNativePublication(publication, intent, false)
	if err != nil || !result.LogicalInstalled || result.AssignedLSN != 1 {
		t.Fatalf("write native relaxed frame=%+v err=%v", result, err)
	}
	if err := capture.Close(); err != nil {
		t.Fatal(err)
	}

	wal := &cowCheckpointWALBackend{DB: backend}
	cache.backend = wal
	if err := cache.Checkpoint(); err != nil {
		t.Fatalf("relaxed Checkpoint: %v", err)
	}
	if wal.flushes == 0 {
		t.Fatal("expected relaxed Checkpoint to drain command WAL userspace buffer via FlushCommandWAL(false)")
	}
	if wal.syncFlushes != 0 {
		t.Fatalf("relaxed Checkpoint unexpectedly synced command WAL before durable root coverage: syncFlushes=%d want 0", wal.syncFlushes)
	}
	if wal.syncRotations != 0 {
		t.Fatalf("relaxed Checkpoint unexpectedly pre-rotated command WAL with sync: syncRotations=%d want 0", wal.syncRotations)
	}
	if backend.State().AppliedCommandLSN != 1 {
		t.Fatalf("AppliedCommandLSN=%d want 1", backend.State().AppliedCommandLSN)
	}
	if err := cache.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestCOWPressureMaterializationRelaxedDefersWALFlushSync(t *testing.T) {
	registerNativeBridgeTestCommand()
	for _, tc := range []struct {
		name string
		mode cowPrefixMaterialization
	}{
		{name: "generation", mode: cowGenerationPressureMaterialization},
		{name: "reservation", mode: cowReservationPressureMaterialization},
		{name: "synchronous", mode: cowSynchronousPressureMaterialization},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cache, backend := nativeBridgeFixture(t, true)
			cache.relaxedSync = true

			capture, err := backend.CaptureNativeSemanticState()
			if err != nil {
				t.Fatal(err)
			}
			payload, err := commitlog.EncodeCollectionInsertBatchByIDPayload("native", []commitlog.CollectionDocument{{ID: []byte("id-" + tc.name), Document: []byte(`{"v":1}`)}})
			if err != nil {
				t.Fatal(err)
			}
			intent, err := backend.NewCommandWALIntent(commitlog.CommandKindCollectionInsertBatchByID, commitlog.CommandScopeCollection, commitlog.PayloadFormatCollectionInsertBatchByIDV1, payload)
			if err != nil {
				t.Fatal(err)
			}
			publication := &backenddb.NativePreparedPublication{Basis: capture.State(), State: nativeBridgeState(t, capture), StartSequence: capture.LogicalSequence()}
			result, err := backend.WriteNativePublication(publication, intent, false)
			if err != nil || !result.LogicalInstalled || result.AssignedLSN != 1 {
				t.Fatalf("write native relaxed frame=%+v err=%v", result, err)
			}
			if err := capture.Close(); err != nil {
				t.Fatal(err)
			}
			if tc.mode == cowGenerationPressureMaterialization {
				if err := cache.rolloverCOWForFlush(); err != nil {
					t.Fatalf("rolloverCOWForFlush: %v", err)
				}
			}

			wal := &cowCheckpointWALBackend{DB: backend}
			cache.backend = wal
			if tc.mode == cowReservationPressureMaterialization {
				// Bypass materializeCOWPrefixProjected's soft-bytes pressure guard
				// so this unit fixture exercises the reservation flush WAL path directly.
				cache.flushMu.Lock()
				err = cache.materializeCOWPrefixProjectedLocked(context.Background(), false, nil, tc.mode, nil, false)
				cache.flushMu.Unlock()
			} else {
				err = cache.materializeCOWPrefixProjected(context.Background(), false, nil, tc.mode, nil, false)
			}
			if err != nil {
				t.Fatalf("relaxed pressure materialization (%s): %v", tc.name, err)
			}
			if wal.flushes == 0 {
				t.Fatalf("expected relaxed pressure materialization (%s) to drain command WAL userspace buffer via FlushCommandWAL(false)", tc.name)
			}
			if wal.syncFlushes != 0 {
				t.Fatalf("relaxed pressure materialization (%s) unexpectedly synced command WAL: syncFlushes=%d want 0", tc.name, wal.syncFlushes)
			}
			if wal.syncRotations != 0 {
				t.Fatalf("relaxed pressure materialization (%s) unexpectedly rotated command WAL with sync: syncRotations=%d want 0", tc.name, wal.syncRotations)
			}
			if backend.State().AppliedCommandLSN != 1 {
				t.Fatalf("AppliedCommandLSN=%d want 1", backend.State().AppliedCommandLSN)
			}
			if err := cache.Checkpoint(); err != nil {
				t.Fatalf("follow-up Checkpoint: %v", err)
			}
			if err := cache.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func copyDirForCrashReopenTest(t *testing.T, src, dst string) {
	t.Helper()
	err := filepath.WalkDir(src, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		if rel == "." {
			return os.MkdirAll(dst, 0o755)
		}
		if d.Name() == "LOCK" || strings.HasSuffix(d.Name(), ".lock") {
			return nil
		}
		target := filepath.Join(dst, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(target, data, 0o644)
	})
	if err != nil {
		t.Fatalf("copyDirForCrashReopenTest(%s -> %s): %v", src, dst, err)
	}
}

func TestCOWPressureMaterializationRelaxedCrashReopen(t *testing.T) {
	for _, tc := range []struct {
		name string
		mode cowPrefixMaterialization
	}{
		{name: "generation", mode: cowGenerationPressureMaterialization},
		{name: "reservation", mode: cowReservationPressureMaterialization},
		{name: "synchronous", mode: cowSynchronousPressureMaterialization},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			opts := cowCheckpointRecoveryOptions(dir)
			backend, err := backenddb.Open(opts)
			if err != nil {
				t.Fatalf("open backend: %v", err)
			}
			owner := transactionowner.New()
			if err := backend.BindPrivateCOWOwner(owner); err != nil {
				_ = backend.Close()
				t.Fatalf("BindPrivateCOWOwner: %v", err)
			}
			cache, err := Open(dir, backend, Options{
				TransactionOwner:         owner,
				MemtableMode:             opts.MemtableMode,
				AllowUnsafe:              true,
				RelaxedSync:              true,
				ExternalCommandWAL:       true,
				MemtableShards:           2,
				FlushThreshold:           1 << 30,
				ValueLogPointerThreshold: 1,
				ValueLogCompression:      uint8(vlogCompressionOff),
			})
			if err != nil {
				_ = backend.Close()
				t.Fatalf("open cache: %v", err)
			}
			if err := backend.BindNativeSemanticBridge(owner, cache); err != nil {
				_ = cache.Close()
				_ = backend.Close()
				t.Fatalf("BindNativeSemanticBridge: %v", err)
			}
			t.Cleanup(func() {
				if !cache.closing.Load() {
					_ = cache.Close()
				}
				_ = backend.Close()
			})

			preKey := "pre-" + tc.name
			writeCOWAutoFallbackRaw(t, cache, backend, preKey)
			if tc.mode == cowGenerationPressureMaterialization {
				if err := cache.rolloverCOWForFlush(); err != nil {
					t.Fatalf("rolloverCOWForFlush: %v", err)
				}
			}

			wal := &cowCheckpointWALBackend{DB: backend}
			cache.backend = wal
			if tc.mode == cowReservationPressureMaterialization {
				// Bypass materializeCOWPrefixProjected's soft-bytes pressure guard
				// so this fixture exercises the reservation pressure flush path directly.
				cache.flushMu.Lock()
				err = cache.materializeCOWPrefixProjectedLocked(context.Background(), false, nil, tc.mode, nil, false)
				cache.flushMu.Unlock()
			} else {
				err = cache.materializeCOWPrefixProjected(context.Background(), false, nil, tc.mode, nil, false)
			}
			if err != nil {
				t.Fatalf("relaxed pressure materialization (%s): %v", tc.name, err)
			}
			if wal.flushes == 0 {
				t.Fatalf("expected FlushCommandWAL(false) drain during pressure materialization (%s)", tc.name)
			}
			if wal.syncFlushes != 0 {
				t.Fatalf("expected 0 WAL fsyncs during relaxed pressure materialization (%s), got %d", tc.name, wal.syncFlushes)
			}
			appliedBeforeCrash := backend.State().AppliedCommandLSN
			if appliedBeforeCrash == 0 {
				t.Fatalf("expected durable AppliedCommandLSN > 0 after pressure materialization (%s)", tc.name)
			}

			// Append a post-materialization relaxed suffix without calling
			// Checkpoint(), then copy the live on-disk directory to simulate
			// an abrupt crash and truncate the active WAL segment inside the
			// post-materialization frame's payload so it becomes an incomplete
			// relaxed tail above AppliedCommandLSN.
			postKey := "post-" + tc.name
			writeCOWAutoFallbackRaw(t, cache, backend, postKey)
			postLSN := backend.CommandWALNextLSN() - 1
			if postLSN <= appliedBeforeCrash {
				t.Fatalf("expected postLSN > appliedBeforeCrash: post=%d applied=%d", postLSN, appliedBeforeCrash)
			}
			if err := backend.FlushCommandWAL(false); err != nil {
				t.Fatalf("FlushCommandWAL(false) after postKey: %v", err)
			}

			crashDir := filepath.Join(t.TempDir(), "crashed")
			copyDirForCrashReopenTest(t, opts.Dir, crashDir)

			crashWALDir := filepath.Join(crashDir, "wal")
			activeWAL, _, frameEnd := findCOWCheckpointRecoveryFrame(t, crashWALDir, postLSN)
			image, err := os.ReadFile(activeWAL)
			if err != nil {
				t.Fatalf("ReadFile(%s): %v", activeWAL, err)
			}
			fixedWALMagic := []byte{'T', 'D', 'B', 'W', 'A', 'L', 3, 0}
			fixedWALExtentMagic := []byte{'T', 'D', 'B', 'E', 'X', 'T', 3, 0}
			fixedWALEndMagic := []byte{'T', 'D', 'B', 'E', 'N', 'D', 3, 0}
			const fixedWALWitnessSize = 96
			if bytes.HasPrefix(image, fixedWALMagic) {
				// Preallocated fixed-size WAL container: match fixed_wal.go's
				// interrupted relaxed extent signature (corrupted payload +
				// all-zero 96-byte extent footer).
				pos := bytes.LastIndex(image, fixedWALExtentMagic)
				endOff := bytes.LastIndex(image, fixedWALEndMagic)
				if pos < 0 || endOff < 0 || pos+48 > len(image) || endOff+fixedWALWitnessSize > len(image) {
					t.Fatalf("failed to locate last fixed-WAL extent in %s: pos=%d endOff=%d len=%d", activeWAL, pos, endOff, len(image))
				}
				length := int64(binary.LittleEndian.Uint64(image[pos+40 : pos+48]))
				if length <= 0 || int(pos)+fixedWALWitnessSize+int(length) > len(image) {
					t.Fatalf("invalid fixed-WAL extent length in %s: pos=%d length=%d len=%d", activeWAL, pos, length, len(image))
				}
				image[pos+fixedWALWitnessSize+int(length)-1] ^= 0xff
				clear(image[endOff : endOff+fixedWALWitnessSize])
				if err := os.WriteFile(activeWAL, image, 0o600); err != nil {
					t.Fatalf("WriteFile(%s): %v", activeWAL, err)
				}
			} else {
				if frameEnd <= 1 {
					t.Fatalf("unexpectedly small active WAL %s: frameEnd=%d", activeWAL, frameEnd)
				}
				if err := os.Truncate(activeWAL, frameEnd-1); err != nil {
					t.Fatalf("Truncate(%s): %v", activeWAL, err)
				}
			}

			reopenOpts := opts
			reopenOpts.Dir = crashDir
			reopened, err := backenddb.OpenForNativeSemanticOwner(reopenOpts)
			if err != nil {
				t.Fatalf("reopen crashed DB (%s): %v", tc.name, err)
			}
			defer func() {
				if closeErr := reopened.Close(); closeErr != nil {
					t.Errorf("close reopened DB (%s): %v", tc.name, closeErr)
				}
			}()

			gotVal, err := reopened.Get([]byte("key"))
			if err != nil {
				t.Fatalf("Get(\"key\") after crash reopen (%s): %v", tc.name, err)
			}
			if !bytes.Equal(gotVal, []byte(preKey)) {
				t.Fatalf("materialized prefix mismatch after crash reopen (%s): got %q want %q (incomplete relaxed suffix %q must be discarded)", tc.name, string(gotVal), preKey, postKey)
			}
			if gotLSN := reopened.State().AppliedCommandLSN; gotLSN < appliedBeforeCrash {
				t.Fatalf("AppliedCommandLSN regressed after crash reopen (%s): got %d want >= %d", tc.name, gotLSN, appliedBeforeCrash)
			}
		})
	}
}
