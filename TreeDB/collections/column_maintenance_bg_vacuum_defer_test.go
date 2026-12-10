package collections

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
)

func bgVacuumStatUint64(t *testing.T, stats map[string]string, key string) uint64 {
	t.Helper()
	raw := stats[key]
	if raw == "" {
		return 0
	}
	v, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		t.Fatalf("parse stat %q=%q: %v", key, raw, err)
	}
	return v
}

func waitForBGVacuumStat(t *testing.T, timeout time.Duration, statsFn func() map[string]string, desc string, pred func(map[string]string) bool) map[string]string {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var last map[string]string
	for time.Now().Before(deadline) {
		last = statsFn()
		if pred(last) {
			return last
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s; last bg_vacuum stats: enabled=%q runs=%q probes=%q vacuums=%q bulk_skips=%q last_outcome=%q last_err=%q",
		desc,
		last["treedb.bg_vacuum.enabled"],
		last["treedb.bg_vacuum.runs"],
		last["treedb.bg_vacuum.trigger_probes"],
		last["treedb.bg_vacuum.vacuums"],
		last["treedb.bg_vacuum.bulk_ingest_skips_total"],
		last["treedb.bg_vacuum.last_outcome"],
		last["treedb.bg_vacuum.last_err"],
	)
	return nil
}

func openBGVacuumDeferTestCollection(t *testing.T) (*CollectionManager, *Collection, func() error, func() map[string]string, func()) {
	t.Helper()
	t.Setenv("TREEDB_DISABLE_BACKGROUND_INDEX_VACUUM", "0")
	opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, t.TempDir())
	opts.DisableBackgroundPrune = true
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	opts.MaxWALBytes = -1
	opts.BackgroundIndexVacuumInterval = 10 * time.Millisecond
	opts.BackgroundIndexVacuumMaxBacklogSkips = 1
	opts.BackgroundIndexVacuumSpanRatioPPM = 1
	opts.BackgroundIndexVacuumCollectionRootPages = 1
	opts.BackgroundIndexVacuumCollectionRootSpanRatioPPM = 1
	opts.BackgroundStorageCompactionInterval = -1

	d, closeDB, statsFn, err := treedb.OpenBackendWithCachedLeafLogStats(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLogStats: %v", err)
	}
	// Hold a setup deferral and wait for one observed bulk_ingest_skip so no
	// prior background vacuum tick can be mid-flight when setup completes.
	setupDefer := d.BeginBulkIngest()
	waitForBGVacuumStat(t, 5*time.Second, statsFn, "initial setup bulk_ingest_skip", func(s map[string]string) bool {
		return bgVacuumStatUint64(t, s, "treedb.bg_vacuum.bulk_ingest_skips_total") >= 1
	})
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "events",
		Options: CollectionOptions{
			ColumnStore: &ColumnStoreConfig{
				Enabled: true,
				Columns: []ColumnStoreColumn{
					{Name: "time_us", Path: "time_us", ValueType: ColumnStoreValueInt64},
					{Name: "kind", Path: "kind", ValueType: ColumnStoreValueString},
					{Name: "did", Path: "did", ValueType: ColumnStoreValueString},
				},
			},
		},
	}); err != nil {
		setupDefer()
		_ = mgr.Close()
		_ = closeDB()
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("events")
	if err != nil {
		setupDefer()
		_ = mgr.Close()
		_ = closeDB()
		t.Fatalf("OpenCollection: %v", err)
	}
	cleanup := func() error {
		setupDefer()
		return errors.Join(mgr.Close(), closeDB())
	}
	return mgr, col, cleanup, statsFn, setupDefer
}

func TestColumnAssetRewriteDefersBackgroundIndexVacuum(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum not supported on windows")
	}
	requireStandaloneColumnProductionAuthorityTest(t)

	t.Run("success_defers_and_resumes", func(t *testing.T) {
		mgr, col, cleanup, statsFn, releaseSetup := openBGVacuumDeferTestCollection(t)
		defer func() {
			if err := cleanup(); err != nil {
				t.Fatalf("cleanup: %v", err)
			}
		}()
		d := mgr.db

		if _, err := col.Insert([]byte("e1"), []byte(`{"time_us":1,"kind":"like","did":"d1"}`)); err != nil {
			t.Fatalf("Insert: %v", err)
		}
		candidate := writeColumnAssetReachabilityCandidateM15A(t, d, col, 3, 99)
		if err := d.Checkpoint(); err != nil {
			t.Fatalf("pre-rewrite Checkpoint: %v", err)
		}

		var hookCalled atomic.Bool
		var vacuumsBefore uint64
		var probesBefore uint64
		stats, err := col.columnAssetRewriteWithOptions(context.Background(), columnAssetRewriteOptions{
			ColumnAssetRewriteOptions: ColumnAssetRewriteOptions{
				CandidateRefs: []ColumnAssetRef{candidate},
			},
			afterCopyHookForTest: func() error {
				hookCalled.Store(true)
				// Release the test's setup deferral so ONLY ColumnAssetRewrite's
				// own deferral scope keeps background index.db auto-vacuum paused.
				releaseSetup()
				if !d.BulkIngestActive() {
					return errors.New("expected BulkIngestActive=true during ColumnAssetRewrite")
				}
				snap := statsFn()
				skipsBefore := bgVacuumStatUint64(t, snap, "treedb.bg_vacuum.bulk_ingest_skips_total")
				vacuumsBefore = bgVacuumStatUint64(t, snap, "treedb.bg_vacuum.vacuums")
				probesBefore = bgVacuumStatUint64(t, snap, "treedb.bg_vacuum.trigger_probes")

				during := waitForBGVacuumStat(t, 5*time.Second, statsFn, "bg_vacuum bulk_ingest_skip during ColumnAssetRewrite", func(s map[string]string) bool {
					return bgVacuumStatUint64(t, s, "treedb.bg_vacuum.bulk_ingest_skips_total") >= skipsBefore+2
				})
				if got := during["treedb.bg_vacuum.last_outcome"]; got != "bulk_ingest_skip" {
					return fmt.Errorf("last_outcome during rewrite=%q want bulk_ingest_skip", got)
				}
				if got := bgVacuumStatUint64(t, during, "treedb.bg_vacuum.vacuums"); got != vacuumsBefore {
					return fmt.Errorf("background vacuum ran during ColumnAssetRewrite: before=%d during=%d", vacuumsBefore, got)
				}
				if got := bgVacuumStatUint64(t, during, "treedb.bg_vacuum.trigger_probes"); got != probesBefore {
					return fmt.Errorf("background vacuum probed during ColumnAssetRewrite: before=%d during=%d", probesBefore, got)
				}
				return nil
			},
		})
		if err != nil {
			t.Fatalf("ColumnAssetRewrite failed unexpectedly (must not suffer concurrent root modification): %v", err)
		}
		if !hookCalled.Load() {
			t.Fatal("expected afterCopyHookForTest to execute")
		}
		if stats.SegmentsRewritten != 1 {
			t.Fatalf("SegmentsRewritten=%d want 1", stats.SegmentsRewritten)
		}
		if d.BulkIngestActive() {
			t.Fatal("expected BulkIngestActive=false after ColumnAssetRewrite returns")
		}

		// Background auto-vacuum must resume cleanly after rewrite returns.
		waitForBGVacuumStat(t, 10*time.Second, statsFn, "bg_vacuum resume after ColumnAssetRewrite", func(s map[string]string) bool {
			return bgVacuumStatUint64(t, s, "treedb.bg_vacuum.vacuums") > vacuumsBefore
		})
	})

	t.Run("error_releases_deferral_and_dry_run_skips_deferral", func(t *testing.T) {
		dir := prepareColumnAssetReachabilityCommandWALDirM15A(t)
		d := openCollectionCommandWALDB(t, dir)
		defer func() { _ = d.Close() }()
		mgr := NewCollectionManager(d)
		defer func() { _ = mgr.Close() }()
		col := openColumnStoreCollectionM10B(t, d, mgr)

		if _, err := col.Insert([]byte("e1"), []byte(`{"time_us":1,"kind":"like","did":"d1"}`)); err != nil {
			t.Fatalf("Insert: %v", err)
		}
		candidate := writeColumnAssetReachabilityCandidateM15A(t, d, col, 3, 99)
		if err := d.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint: %v", err)
		}

		// DryRun must not leave deferral active (and never acquires it).
		if _, err := col.ColumnAssetRewrite(context.Background(), ColumnAssetRewriteOptions{
			DryRun:        true,
			CandidateRefs: []ColumnAssetRef{candidate},
		}); err != nil {
			t.Fatalf("DryRun ColumnAssetRewrite: %v", err)
		}
		if d.BulkIngestActive() {
			t.Fatal("expected BulkIngestActive=false after DryRun ColumnAssetRewrite")
		}

		injected := errors.New("injected rewrite failure")
		sawActive := false
		_, err := col.columnAssetRewriteWithOptions(context.Background(), columnAssetRewriteOptions{
			ColumnAssetRewriteOptions: ColumnAssetRewriteOptions{
				CandidateRefs: []ColumnAssetRef{candidate},
			},
			afterCopyHookForTest: func() error {
				sawActive = d.BulkIngestActive()
				return injected
			},
		})
		if !errors.Is(err, injected) {
			t.Fatalf("ColumnAssetRewrite err=%v want %v", err, injected)
		}
		if !sawActive {
			t.Fatal("expected BulkIngestActive=true inside afterCopyHookForTest on error path")
		}
		if d.BulkIngestActive() {
			t.Fatal("expected BulkIngestActive=false after ColumnAssetRewrite error return")
		}
	})
}

func TestColumnStoreCompactDefersBackgroundIndexVacuum(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum not supported on windows")
	}

	t.Run("mutation_compact_defers_and_resumes", func(t *testing.T) {
		mgr, col, cleanup, statsFn, releaseSetup := openBGVacuumDeferTestCollection(t)
		defer func() {
			if err := cleanup(); err != nil {
				t.Fatalf("cleanup: %v", err)
			}
		}()
		d := mgr.db

		if _, err := col.InsertBatch([][]byte{[]byte("e1"), []byte("e2")}, [][]byte{
			[]byte(`{"time_us":1,"kind":"like","did":"d1"}`),
			[]byte(`{"time_us":2,"kind":"post","did":"d2"}`),
		}); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}
		if _, _, err := col.Update([]byte("e1"), func([]byte) ([]byte, bool, error) {
			return []byte(`{"time_us":10,"kind":"like","did":"d1-updated"}`), true, nil
		}); err != nil {
			t.Fatalf("Update: %v", err)
		}
		if err := d.Checkpoint(); err != nil {
			t.Fatalf("pre-compact Checkpoint: %v", err)
		}

		var hookCalled atomic.Bool
		var vacuumsBefore uint64
		var probesBefore uint64
		restoreHook := setColumnStoreCompactionAfterPrepareTestHook(func(_ ColumnPublishPreparedAssets) error {
			hookCalled.Store(true)
			releaseSetup()
			if !d.BulkIngestActive() {
				return errors.New("expected BulkIngestActive=true during ColumnStoreCompact")
			}
			snap := statsFn()
			skipsBefore := bgVacuumStatUint64(t, snap, "treedb.bg_vacuum.bulk_ingest_skips_total")
			vacuumsBefore = bgVacuumStatUint64(t, snap, "treedb.bg_vacuum.vacuums")
			probesBefore = bgVacuumStatUint64(t, snap, "treedb.bg_vacuum.trigger_probes")

			during := waitForBGVacuumStat(t, 5*time.Second, statsFn, "bg_vacuum bulk_ingest_skip during ColumnStoreCompact", func(s map[string]string) bool {
				return bgVacuumStatUint64(t, s, "treedb.bg_vacuum.bulk_ingest_skips_total") >= skipsBefore+2
			})
			if got := during["treedb.bg_vacuum.last_outcome"]; got != "bulk_ingest_skip" {
				return fmt.Errorf("last_outcome during compact=%q want bulk_ingest_skip", got)
			}
			if got := bgVacuumStatUint64(t, during, "treedb.bg_vacuum.vacuums"); got != vacuumsBefore {
				return fmt.Errorf("background vacuum ran during ColumnStoreCompact: before=%d during=%d", vacuumsBefore, got)
			}
			if got := bgVacuumStatUint64(t, during, "treedb.bg_vacuum.trigger_probes"); got != probesBefore {
				return fmt.Errorf("background vacuum probed during ColumnStoreCompact: before=%d during=%d", probesBefore, got)
			}
			return nil
		})
		defer restoreHook()

		stats, err := col.ColumnStoreCompact(context.Background(), ColumnStoreCompactOptions{})
		if err != nil {
			t.Fatalf("ColumnStoreCompact: %v", err)
		}
		if !hookCalled.Load() {
			t.Fatal("expected after-prepare hook to execute")
		}
		if !stats.Compacted {
			t.Fatalf("expected Compacted=true, got %+v", stats)
		}
		if d.BulkIngestActive() {
			t.Fatal("expected BulkIngestActive=false after ColumnStoreCompact returns")
		}

		// Background auto-vacuum must resume cleanly after compaction returns.
		waitForBGVacuumStat(t, 10*time.Second, statsFn, "bg_vacuum resume after ColumnStoreCompact", func(s map[string]string) bool {
			return bgVacuumStatUint64(t, s, "treedb.bg_vacuum.vacuums") > vacuumsBefore
		})
	})

	t.Run("error_and_insert_only_merge_release_deferral", func(t *testing.T) {
		dir := prepareColumnAssetReachabilityCommandWALDirM15A(t)
		d := openCollectionCommandWALDB(t, dir)
		defer func() { _ = d.Close() }()
		mgr := NewCollectionManager(d)
		defer func() { _ = mgr.Close() }()
		col := openColumnStoreCollectionM10B(t, d, mgr)

		if _, err := col.Insert([]byte("e1"), []byte(`{"time_us":1,"kind":"like","did":"d1"}`)); err != nil {
			t.Fatalf("Insert 1: %v", err)
		}
		if _, err := col.Insert([]byte("e2"), []byte(`{"time_us":2,"kind":"post","did":"d2"}`)); err != nil {
			t.Fatalf("Insert 2: %v", err)
		}
		if err := d.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint: %v", err)
		}

		// Error path on insert-only merge releases deferral.
		injected := errors.New("injected compaction error")
		sawActive := false
		restoreHook := setColumnStoreCompactionAfterPrepareTestHook(func(_ ColumnPublishPreparedAssets) error {
			sawActive = d.BulkIngestActive()
			return injected
		})
		_, err := col.ColumnStoreCompact(context.Background(), ColumnStoreCompactOptions{
			MergeInsertOnlyParts: true,
			TargetMergedPartRows: 16,
		})
		restoreHook()
		if !errors.Is(err, injected) {
			t.Fatalf("insert-only ColumnStoreCompact err=%v want %v", err, injected)
		}
		if !sawActive {
			t.Fatal("expected BulkIngestActive=true during insert-only merge ColumnStoreCompact")
		}
		if d.BulkIngestActive() {
			t.Fatal("expected BulkIngestActive=false after insert-only ColumnStoreCompact error return")
		}

		// Success path on insert-only merge acquires and releases deferral cleanly.
		sawActive = false
		restoreHook = setColumnStoreCompactionAfterPrepareTestHook(func(_ ColumnPublishPreparedAssets) error {
			sawActive = d.BulkIngestActive()
			return nil
		})
		stats, err := col.ColumnStoreCompact(context.Background(), ColumnStoreCompactOptions{
			MergeInsertOnlyParts: true,
			TargetMergedPartRows: 16,
		})
		restoreHook()
		if err != nil {
			t.Fatalf("insert-only ColumnStoreCompact success: %v", err)
		}
		if !stats.Compacted {
			t.Fatalf("expected Compacted=true, got %+v", stats)
		}
		if !sawActive {
			t.Fatal("expected BulkIngestActive=true during insert-only merge ColumnStoreCompact")
		}
		if d.BulkIngestActive() {
			t.Fatal("expected BulkIngestActive=false after insert-only ColumnStoreCompact return")
		}
	})
}

func TestNativeColumnStoreCompactDefersBackgroundIndexVacuum(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum not supported on windows")
	}
	t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_LOOP", "1")
	t.Setenv("TREEDB_DISABLE_BACKGROUND_INDEX_VACUUM", "0")

	opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, t.TempDir())
	opts.MemtableMode = "cow_btree"
	opts.FlushThreshold = 1 << 30
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	opts.BackgroundIndexVacuumInterval = 10 * time.Millisecond
	opts.BackgroundStorageCompactionInterval = -1
	opts.MaxWALBytes = -1

	database, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	handle, err := database.NativeSemanticBackend()
	if err != nil {
		_ = database.Close()
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	setupDefer := handle.BeginBulkIngest()
	waitForBGVacuumStat(t, 5*time.Second, database.Stats, "native setup bulk_ingest_skip", func(s map[string]string) bool {
		return bgVacuumStatUint64(t, s, "treedb.bg_vacuum.bulk_ingest_skips_total") >= 1
	})

	manager := NewCollectionManager(handle)
	t.Cleanup(func() {
		setupDefer()
		if err := manager.Close(); err != nil {
			t.Error(err)
		}
		if err := database.Close(); err != nil {
			t.Error(err)
		}
	})

	if _, err := manager.CreateCollection(&CollectionMeta{
		Name: "events",
		Options: CollectionOptions{
			ColumnStore: &ColumnStoreConfig{
				Enabled: true,
				Columns: []ColumnStoreColumn{{
					Name:      "label",
					Path:      "label",
					ValueType: ColumnStoreValueString,
					Owner:     TypedStorageOwnerRowAsset,
				}},
				RetainedPayload:         ColumnRetainedPayloadNonColumn,
				RetainedPayloadEncoding: ColumnRetainedPayloadEncodingJSON,
			},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := manager.OpenCollection("events")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if col.db != nil || col.nativeJSON == nil || col.nativeJSON.db != handle {
		t.Fatalf("expected native collection with col.db==nil and col.nativeJSON.db==handle")
	}

	ids := [][]byte{[]byte("a"), []byte("b")}
	retained := [][]byte{[]byte(`{"id":"a","payload":"seed-a"}`), []byte(`{"id":"b","payload":"seed-b"}`)}
	if _, _, err := col.InsertTypedBatchWithStats(ids, retained, []TypedColumnBatch{{Name: "label", Strings: []string{"alpha", "beta"}}}); err != nil {
		t.Fatalf("InsertTypedBatchWithStats: %v", err)
	}
	if err := database.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint 1: %v", err)
	}
	docA, err := json.Marshal(map[string]string{"id": "a", "payload": "updated-a"})
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	if _, err := col.ReplaceTypedBatch([][]byte{[]byte("a")}, [][]byte{docA}, []TypedColumnBatch{{Name: "label", Strings: []string{"gamma"}}}); err != nil {
		t.Fatalf("ReplaceTypedBatch: %v", err)
	}
	if err := database.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint 2: %v", err)
	}

	snapBefore := database.Stats()
	skipsBefore := bgVacuumStatUint64(t, snapBefore, "treedb.bg_vacuum.bulk_ingest_skips_total")
	vacuumsBefore := bgVacuumStatUint64(t, snapBefore, "treedb.bg_vacuum.vacuums")

	var hookCalled atomic.Bool
	restore := setColumnStoreCompactionAfterPrepareTestHook(func(_ ColumnPublishPreparedAssets) error {
		hookCalled.Store(true)
		setupDefer()
		if !handle.BulkIngestActive() {
			return errors.New("expected native backend BulkIngestActive=true during native ColumnStoreCompact")
		}
		// Allow multiple 10ms bg_vacuum ticks to observe BulkIngestActive on
		// handle without calling database.Stats() under the native compaction lock.
		time.Sleep(60 * time.Millisecond)
		if !handle.BulkIngestActive() {
			return errors.New("expected native backend BulkIngestActive=true throughout native ColumnStoreCompact")
		}
		return nil
	})
	defer restore()

	stats, err := col.ColumnStoreCompact(context.Background(), ColumnStoreCompactOptions{})
	if err != nil {
		t.Fatalf("native ColumnStoreCompact: %v", err)
	}
	if !hookCalled.Load() {
		t.Fatal("expected native after-prepare hook to execute")
	}
	if !stats.Compacted {
		t.Fatalf("expected native Compacted=true, got %+v", stats)
	}
	if handle.BulkIngestActive() {
		t.Fatal("expected native backend BulkIngestActive=false after native ColumnStoreCompact returns")
	}
	snapAfter := database.Stats()
	if got := bgVacuumStatUint64(t, snapAfter, "treedb.bg_vacuum.bulk_ingest_skips_total"); got <= skipsBefore {
		t.Fatalf("expected native bg_vacuum bulk_ingest_skips_total to advance during compaction: before=%d after=%d", skipsBefore, got)
	}
	if got := bgVacuumStatUint64(t, snapAfter, "treedb.bg_vacuum.vacuums"); got != vacuumsBefore {
		t.Fatalf("expected no background vacuum during native compaction: before=%d after=%d", vacuumsBefore, got)
	}

	// Pre-canceled and unsupported native calls must not leak deferral.
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := col.ColumnStoreCompact(canceledCtx, ColumnStoreCompactOptions{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("pre-canceled native ColumnStoreCompact err=%v want context.Canceled", err)
	}
	if handle.BulkIngestActive() {
		t.Fatal("expected native backend BulkIngestActive=false after pre-canceled native ColumnStoreCompact")
	}
}
