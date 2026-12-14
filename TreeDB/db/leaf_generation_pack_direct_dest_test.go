package db

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
	"github.com/snissn/gomap/TreeDB/internal/valuelog"
)

func listLeafVLogFiles(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(LeafLogDirPath(dir))
	if err != nil {
		t.Fatalf("ReadDir(%s): %v", LeafLogDirPath(dir), err)
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	slices.Sort(names)
	return names
}

func setupDirectDestPackTestDB(t *testing.T) (*DB, *rewriteWriter, string, uint64, map[string][]byte) {
	t.Helper()
	dir := t.TempDir()
	d, err := Open(Options{
		Dir:                        dir,
		IndexOuterLeavesInValueLog: true,
		KeepRecent:                 1,
		DisableBackgroundPrune:     true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	leafLog := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 0, d.valueLogIdentityPins)
	leafLog.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 0)
	d.SetLeafPageLog(leafLog)

	expected := make(map[string][]byte, 1000)
	writeBatch := func(start, end int, fill byte) {
		b := d.NewBatch()
		val := bytes.Repeat([]byte{fill}, 220)
		for i := start; i < end; i++ {
			k := fmt.Sprintf("k/%06d", i)
			if err := b.Set([]byte(k), val); err != nil {
				t.Fatalf("Set(%s): %v", k, err)
			}
			expected[k] = append([]byte(nil), val...)
		}
		if err := b.Write(); err != nil {
			t.Fatalf("Write: %v", err)
		}
		if err := b.Close(); err != nil {
			t.Fatalf("Close batch: %v", err)
		}
	}

	// Gen 1: keys 0..600, then rotated so gen 1 is sealed.
	writeBatch(0, 600, 'a')
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf 1: %v", err)
	}
	// Gen 2: keys 1000..1200, then rotated so gen 2 is sealed.
	writeBatch(1000, 1200, 'b')
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf 2: %v", err)
	}
	// Partially overwrite gen 1 (leaving 450..600 live in gen 1) so gen 1 is
	// a partially-dead sealed pack candidate.
	writeBatch(0, 450, 'c')
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	plan, err := d.LeafGenerationPlan(context.Background(), LeafGenerationPlanOptions{
		Force: true,
	})
	if err != nil {
		t.Fatalf("LeafGenerationPlan: %v", err)
	}
	var packGenID uint64
	for _, gen := range plan.Generations {
		if gen.Eligible && !gen.WholeGenerationGCEligible && gen.BytesLive > 0 && gen.BytesDead > 0 {
			packGenID = gen.GenerationID
			break
		}
	}
	if packGenID == 0 {
		t.Fatalf("expected a partially-dead eligible pack generation, plan=%+v", plan.Generations)
	}
	return d, leafLog, dir, packGenID, expected
}

func closeAndReopenVerifyDirectDest(t *testing.T, d *DB, leafLog *rewriteWriter, dir string, expected map[string][]byte) {
	t.Helper()
	if closer, ok := d.leafPageLog.(interface{ Close() error }); ok {
		if err := closer.Close(); err != nil {
			t.Fatalf("d.leafPageLog.Close: %v", err)
		}
	}
	d.SetLeafPageLog(nil)
	if err := leafLog.Close(); err != nil {
		t.Fatalf("leafLog.Close: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("d.Close: %v", err)
	}

	reopened, err := Open(Options{
		Dir:                        dir,
		IndexOuterLeavesInValueLog: true,
		KeepRecent:                 1,
		DisableBackgroundPrune:     true,
	})
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	defer func() {
		if err := reopened.Close(); err != nil {
			t.Fatalf("reopened.Close: %v", err)
		}
	}()
	for k, want := range expected {
		got, err := reopened.Get([]byte(k))
		if err != nil {
			t.Fatalf("Reopened Get(%s): %v", k, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("Reopened Get(%s): value mismatch (got %d bytes, want %d bytes)", k, len(got), len(want))
		}
	}
}

func TestLeafGenerationPackDirectDestination_PublishAndRollback(t *testing.T) {
	if !rootpublication.StableRelativeNamespaceSupported() {
		t.Skip("direct-destination leaf generation pack requires relative namespace support")
	}
	origCrossParent := leafGenerationPackCrossParentMoveSupported
	leafGenerationPackCrossParentMoveSupported = func() bool { return false }
	t.Cleanup(func() {
		leafGenerationPackCrossParentMoveSupported = origCrossParent
	})

	t.Run("publish_gc_and_reopen_parity", func(t *testing.T) {
		d, leafLog, dir, packGenID, expected := setupDirectDestPackTestDB(t)

		stats, err := d.LeafGenerationPack(context.Background(), LeafGenerationPackOptions{
			GenerationIDs: []uint64{packGenID},
			Force:         true,
			Sync:          true,
		})
		if err != nil {
			_ = leafLog.Close()
			_ = d.Close()
			t.Fatalf("LeafGenerationPack(direct-dest): %v", err)
		}
		if stats.LeafPagesCopied == 0 || len(stats.CreatedFileIDs) == 0 {
			_ = leafLog.Close()
			_ = d.Close()
			t.Fatalf("expected copied leaf pages and created files, got %+v", stats)
		}

		// Verify no staging directories exist in leaf_vlog.
		for _, name := range listLeafVLogFiles(t, dir) {
			if strings.HasPrefix(name, ".leaf-pack-copy-") {
				t.Fatalf("unexpected staging directory %q in direct-destination mode", name)
			}
		}

		if err := d.Checkpoint(); err != nil {
			_ = leafLog.Close()
			_ = d.Close()
			t.Fatalf("Checkpoint after pack: %v", err)
		}
		if err := d.refreshDurableRootFallback(); err != nil {
			_ = leafLog.Close()
			_ = d.Close()
			t.Fatalf("refreshDurableRootFallback after pack: %v", err)
		}

		// Reclaim the now-dead packed source generation via LeafGenerationGC.
		gcStats, err := d.LeafGenerationGC(context.Background(), LeafGenerationGCOptions{})
		if err != nil {
			_ = leafLog.Close()
			_ = d.Close()
			t.Fatalf("LeafGenerationGC after pack: %v", err)
		}
		if gcStats.GenerationsDeleted == 0 || gcStats.BytesDeleted == 0 {
			_ = leafLog.Close()
			_ = d.Close()
			t.Fatalf("expected packed source generation to be reclaimed by LeafGenerationGC, got %+v", gcStats)
		}

		closeAndReopenVerifyDirectDest(t, d, leafLog, dir, expected)
	})

	t.Run("compact_storage_full_reclaims_dead_pages_and_reopens", func(t *testing.T) {
		d, leafLog, dir, _, expected := setupDirectDestPackTestDB(t)

		stats, err := d.CompactStorage(context.Background(), CompactStorageOptions{
			Mode:                            CompactStorageFull,
			LeafPackMinExpectedReclaimBytes: 1,
			LeafPackMinReclaimPerCopyPPM:    1,
		})
		if err != nil {
			_ = leafLog.Close()
			_ = d.Close()
			t.Fatalf("CompactStorage(Full): %v", err)
		}
		sawPackPhase := false
		for _, phase := range stats.Phases {
			if strings.HasPrefix(phase.Name, "leaf-generation-pack-") {
				sawPackPhase = true
				if phase.Status == CompactStoragePhaseStatusUnsupported {
					_ = leafLog.Close()
					_ = d.Close()
					t.Fatalf("expected leaf-generation-pack phase to succeed in direct-dest mode, got %+v", phase)
				}
			}
		}
		if !sawPackPhase {
			_ = leafLog.Close()
			_ = d.Close()
			t.Fatalf("expected leaf-generation-pack phase in CompactStorage(Full), phases=%+v", stats.Phases)
		}
		totalCopied := 0
		for _, packRun := range stats.LeafGenerationPacks {
			totalCopied += packRun.Pack.LeafPagesCopied
		}
		if totalCopied == 0 {
			_ = leafLog.Close()
			_ = d.Close()
			t.Fatalf("expected LeafPagesCopied > 0 in CompactStorage(Full), got %+v", stats.LeafGenerationPacks)
		}

		closeAndReopenVerifyDirectDest(t, d, leafLog, dir, expected)
	})

	t.Run("abort_before_promotion_cleans_orphan", func(t *testing.T) {
		d, leafLog, dir, packGenID, expected := setupDirectDestPackTestDB(t)
		beforeFiles := listLeafVLogFiles(t, dir)

		injected := errors.New("injected before-promotion abort")
		restore := registerLeafGenerationPackPublishHook(func(event leafGenerationPackPublishEvent) error {
			if event.Phase == leafGenerationPackBeforePromotion {
				return injected
			}
			return nil
		})
		defer restore()

		_, err := d.LeafGenerationPack(context.Background(), LeafGenerationPackOptions{
			GenerationIDs: []uint64{packGenID},
			Force:         true,
			Sync:          true,
		})
		if !errors.Is(err, injected) {
			_ = leafLog.Close()
			_ = d.Close()
			t.Fatalf("LeafGenerationPack abort err=%v want %v", err, injected)
		}

		afterFiles := listLeafVLogFiles(t, dir)
		if !slices.Equal(beforeFiles, afterFiles) {
			_ = leafLog.Close()
			_ = d.Close()
			t.Fatalf("orphan files left after pre-promotion abort: before=%v after=%v", beforeFiles, afterFiles)
		}

		closeAndReopenVerifyDirectDest(t, d, leafLog, dir, expected)
	})

	t.Run("conflict_retry_cleans_first_attempt_and_publishes", func(t *testing.T) {
		d, leafLog, dir, packGenID, expected := setupDirectDestPackTestDB(t)
		var firstAttemptFiles []uint32
		conflictInjected := false
		restore := registerLeafGenerationPackCopyHook(func(event leafGenerationPackCopyEvent) {
			if event.Phase == leafGenerationPackCopyComplete && event.Attempt == 1 && !conflictInjected {
				conflictInjected = true
				firstAttemptFiles = append(firstAttemptFiles, event.CreatedFileIDs...)
				// Mutate a key to bump CommitSeq and force errLeafGenerationPackPublishConflict.
				b := d.NewBatch()
				val := bytes.Repeat([]byte{'z'}, 220)
				_ = b.Set([]byte("k/000000"), val)
				_ = b.Write()
				_ = b.Close()
				expected["k/000000"] = val
			}
		})
		defer restore()

		stats, err := d.LeafGenerationPack(context.Background(), LeafGenerationPackOptions{
			GenerationIDs: []uint64{packGenID},
			Force:         true,
			Sync:          true,
		})
		if err != nil {
			_ = leafLog.Close()
			_ = d.Close()
			t.Fatalf("LeafGenerationPack retry: %v", err)
		}
		if stats.CopyAttempts != 2 || stats.CopyAborts != 1 {
			_ = leafLog.Close()
			_ = d.Close()
			t.Fatalf("expected CopyAttempts=2 CopyAborts=1, got %+v", stats)
		}
		// Verify first-attempt segment files were unlinked and do not linger.
		if len(firstAttemptFiles) == 0 {
			_ = leafLog.Close()
			_ = d.Close()
			t.Fatal("expected at least one first-attempt file ID to be captured")
		}
		leafDir := LeafLogDirPath(dir)
		for _, fid := range firstAttemptFiles {
			segPath := valuelog.SegmentPath(leafDir, fid)
			if _, err := os.Stat(segPath); !os.IsNotExist(err) {
				_ = leafLog.Close()
				_ = d.Close()
				t.Fatalf("first-attempt orphan segment lingered after conflict retry: fileID=%d path=%s statErr=%v", fid, segPath, err)
			}
		}

		closeAndReopenVerifyDirectDest(t, d, leafLog, dir, expected)
	})

	t.Run("stable_file_sync_barrier_invoked_and_error_rolls_back", func(t *testing.T) {
		d, leafLog, dir, packGenID, expected := setupDirectDestPackTestDB(t)
		beforeFiles := listLeafVLogFiles(t, dir)

		origSync := leafGenerationPackAuthoritySyncFile
		t.Cleanup(func() { leafGenerationPackAuthoritySyncFile = origSync })

		syncErr := errors.New("injected stable file sync barrier error")
		syncCalls := 0
		leafGenerationPackAuthoritySyncFile = func(f *os.File) error {
			syncCalls++
			return syncErr
		}
		_, err := d.LeafGenerationPack(context.Background(), LeafGenerationPackOptions{
			GenerationIDs: []uint64{packGenID},
			Force:         true,
			Sync:          true,
		})
		if !errors.Is(err, syncErr) {
			_ = leafLog.Close()
			_ = d.Close()
			t.Fatalf("LeafGenerationPack sync error=%v want %v", err, syncErr)
		}
		if syncCalls == 0 {
			_ = leafLog.Close()
			_ = d.Close()
			t.Fatal("expected leafGenerationPackAuthoritySyncFile (rootpublication.SyncStableFile) to be called")
		}
		afterFiles := listLeafVLogFiles(t, dir)
		if !slices.Equal(beforeFiles, afterFiles) {
			_ = leafLog.Close()
			_ = d.Close()
			t.Fatalf("orphan files left after stable file sync failure: before=%v after=%v", beforeFiles, afterFiles)
		}

		// Now let the real SyncStableFile run and verify it is invoked and succeeds.
		syncCalls = 0
		leafGenerationPackAuthoritySyncFile = func(f *os.File) error {
			syncCalls++
			return origSync(f)
		}
		stats, err := d.LeafGenerationPack(context.Background(), LeafGenerationPackOptions{
			GenerationIDs: []uint64{packGenID},
			Force:         true,
			Sync:          true,
		})
		if err != nil {
			_ = leafLog.Close()
			_ = d.Close()
			t.Fatalf("LeafGenerationPack with real SyncStableFile: %v", err)
		}
		if syncCalls == 0 || stats.LeafPagesCopied == 0 {
			_ = leafLog.Close()
			_ = d.Close()
			t.Fatalf("expected SyncStableFile calls > 0 and LeafPagesCopied > 0, got syncCalls=%d stats=%+v", syncCalls, stats)
		}

		closeAndReopenVerifyDirectDest(t, d, leafLog, dir, expected)
	})

	t.Run("crash_left_intent_marker_reconciles_unpublished_and_preserves_published", func(t *testing.T) {
		d, leafLog, dir, _, expected := setupDirectDestPackTestDB(t)
		leafDir := LeafLogDirPath(dir)

		// Capture a published segment name and synthesize a crash-left unpublished
		// Mode B segment with a higher sequence number + intent markers for both.
		if closer, ok := d.leafPageLog.(interface{ Close() error }); ok {
			if err := closer.Close(); err != nil {
				t.Fatalf("d.leafPageLog.Close: %v", err)
			}
		}
		d.SetLeafPageLog(nil)
		if err := leafLog.Close(); err != nil {
			t.Fatalf("leafLog.Close: %v", err)
		}
		if err := d.Close(); err != nil {
			t.Fatalf("d.Close: %v", err)
		}

		existing := listLeafVLogFiles(t, dir)
		var publishedSegName string
		for _, name := range existing {
			if strings.HasPrefix(name, "value-l255-") && strings.HasSuffix(name, ".log") {
				publishedSegName = name
				break
			}
		}
		if publishedSegName == "" {
			t.Fatalf("no published leaf segment found in %v", existing)
		}

		unpublishedFileID, err := valuelog.EncodeFileID(rewriteLeafLogLaneID, 9999)
		if err != nil {
			t.Fatal(err)
		}
		unpublishedPath := valuelog.SegmentPath(leafDir, unpublishedFileID)
		unpublishedName := filepath.Base(unpublishedPath)
		if err := os.WriteFile(unpublishedPath, []byte("crash-left-unpublished-pack"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(leafDir, leafGenerationPackDirectIntentName(unpublishedName)), nil, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(leafDir, leafGenerationPackDirectIntentName(publishedSegName)), nil, 0o600); err != nil {
			t.Fatal(err)
		}

		reopened, err := Open(Options{
			Dir:                        dir,
			IndexOuterLeavesInValueLog: true,
			KeepRecent:                 1,
			DisableBackgroundPrune:     true,
		})
		if err != nil {
			t.Fatalf("Reopen with crash-left intent markers: %v", err)
		}
		defer func() { _ = reopened.Close() }()

		if _, err := os.Stat(unpublishedPath); !os.IsNotExist(err) {
			t.Fatalf("crash-left unpublished segment %s was not removed on reopen: statErr=%v", unpublishedPath, err)
		}
		if _, err := os.Stat(filepath.Join(leafDir, leafGenerationPackDirectIntentName(unpublishedName))); !os.IsNotExist(err) {
			t.Fatalf("unpublished intent marker was not removed: statErr=%v", err)
		}
		if _, err := os.Stat(filepath.Join(leafDir, publishedSegName)); err != nil {
			t.Fatalf("published segment %s was unexpectedly removed: %v", publishedSegName, err)
		}
		if _, err := os.Stat(filepath.Join(leafDir, leafGenerationPackDirectIntentName(publishedSegName))); !os.IsNotExist(err) {
			t.Fatalf("published stale intent marker was not removed: statErr=%v", err)
		}
		for k, want := range expected {
			got, err := reopened.Get([]byte(k))
			if err != nil || !bytes.Equal(got, want) {
				t.Fatalf("Reopened Get(%s): err=%v len=%d want=%d", k, err, len(got), len(want))
			}
		}
	})

	t.Run("concurrent_direct_stable_prepare_hides_until_release_and_no_eexist", func(t *testing.T) {
		dir := t.TempDir()
		d, err := Open(Options{
			Dir:                        dir,
			IndexOuterLeavesInValueLog: true,
			KeepRecent:                 1,
			DisableBackgroundPrune:     true,
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = d.Close() }()

		const workers = 4
		closures := make([]*LeafGenerationPackStablePreparedClosure, workers)
		errs := make([]error, workers)
		var wg sync.WaitGroup
		wg.Add(workers)
		for i := 0; i < workers; i++ {
			go func(idx int) {
				defer wg.Done()
				pageBuf := buildLeafGenerationPackStablePage(t, byte('a'+idx))
				closures[idx], errs[idx] = d.PrepareLeafGenerationPackStableClosure(context.Background(), [][]byte{pageBuf})
			}(i)
		}
		wg.Wait()
		for i := 0; i < workers; i++ {
			if errs[i] != nil {
				for _, c := range closures {
					if c != nil {
						_ = c.Release()
					}
				}
				t.Fatalf("concurrent PrepareLeafGenerationPackStableClosure[%d]: %v", i, errs[i])
			}
			segs := closures[i].Segments()
			if len(segs) == 0 {
				t.Fatalf("closure[%d] returned no segments", i)
			}
			// Hide mark must remain active while the prepared closure is live.
			if !d.valueLogManager.IsUnpublishedSegment(segs[0].FileID) {
				t.Fatalf("closure[%d] segment %d is not hidden while prepared closure is live", i, segs[0].FileID)
			}
		}
		// Refresh and manifest reconciliation must skip all live prepared segments.
		if err := d.valueLogManager.Refresh(); err != nil {
			t.Fatalf("Refresh while prepared closures live: %v", err)
		}
		if _, err := d.reconcileLeafGenerationManifestWithDirInPlace(d.State().CommitSeq); err != nil {
			t.Fatalf("reconcileLeafGenerationManifestWithDirInPlace: %v", err)
		}
		for i, c := range closures {
			fid := c.Segments()[0].FileID
			if d.valueLogManager.HasSegment(fid) {
				t.Fatalf("prepared segment %d became visible in valueLogManager before publish", fid)
			}
			if err := c.Release(); err != nil {
				t.Fatalf("closure[%d].Release: %v", i, err)
			}
			if d.valueLogManager.IsUnpublishedSegment(fid) {
				t.Fatalf("prepared segment %d remained hidden after Release", fid)
			}
		}
	})

	t.Run("exact_durable_manifest_reopen_cleans_intent_marker", func(t *testing.T) {
		d, leafLog, dir, packGenID, expected := setupDirectDestPackTestDB(t)
		leafDir := LeafLogDirPath(dir)

		// Run a real pack so the committed root carries an exact durable manifest
		// token (causing reopen to take the selectedExact==true recovery path).
		if _, err := d.LeafGenerationPack(context.Background(), LeafGenerationPackOptions{
			GenerationIDs: []uint64{packGenID},
			Force:         true,
			Sync:          true,
		}); err != nil {
			_ = leafLog.Close()
			_ = d.Close()
			t.Fatalf("LeafGenerationPack: %v", err)
		}
		if closer, ok := d.leafPageLog.(interface{ Close() error }); ok {
			if err := closer.Close(); err != nil {
				t.Fatalf("d.leafPageLog.Close: %v", err)
			}
		}
		d.SetLeafPageLog(nil)
		if err := leafLog.Close(); err != nil {
			t.Fatalf("leafLog.Close: %v", err)
		}
		if err := d.Close(); err != nil {
			t.Fatalf("d.Close: %v", err)
		}

		// Synthesize a crash-left Mode B unpublished segment + intent marker.
		unpublishedFileID, err := valuelog.EncodeFileID(rewriteLeafLogLaneID, 9998)
		if err != nil {
			t.Fatal(err)
		}
		unpublishedPath := valuelog.SegmentPath(leafDir, unpublishedFileID)
		unpublishedName := filepath.Base(unpublishedPath)
		if err := os.WriteFile(unpublishedPath, []byte("crash-left-exact-manifest-pack"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(leafDir, leafGenerationPackDirectIntentName(unpublishedName)), nil, 0o600); err != nil {
			t.Fatal(err)
		}

		reopened, err := Open(Options{
			Dir:                        dir,
			IndexOuterLeavesInValueLog: true,
			KeepRecent:                 1,
			DisableBackgroundPrune:     true,
		})
		if err != nil {
			t.Fatalf("Reopen with exact durable manifest + crash-left marker: %v", err)
		}
		defer func() { _ = reopened.Close() }()

		if _, selectedExact, err := reopened.loadSelectedDurableLeafGenerationManifest(); err != nil || !selectedExact {
			t.Fatalf("expected selectedExact=true on reopened DB, got selectedExact=%t err=%v", selectedExact, err)
		}
		if _, err := os.Stat(unpublishedPath); !os.IsNotExist(err) {
			t.Fatalf("crash-left unpublished segment %s was not removed on exact-manifest reopen: statErr=%v", unpublishedPath, err)
		}
		if _, err := os.Stat(filepath.Join(leafDir, leafGenerationPackDirectIntentName(unpublishedName))); !os.IsNotExist(err) {
			t.Fatalf("crash-left intent marker was not removed on exact-manifest reopen: statErr=%v", err)
		}
		for k, want := range expected {
			got, err := reopened.Get([]byte(k))
			if err != nil || !bytes.Equal(got, want) {
				t.Fatalf("Reopened Get(%s): err=%v len=%d want=%d", k, err, len(got), len(want))
			}
		}
	})
}
