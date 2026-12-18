package collections

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
)

func listColumnAssetSegmentFiles(t *testing.T, rootDir string) map[string]int64 {
	t.Helper()
	out := make(map[string]int64)
	err := filepath.WalkDir(rootDir, func(path string, d os.DirEntry, walkErr error) error {
		if walkErr != nil {
			if os.IsNotExist(walkErr) {
				return nil
			}
			return walkErr
		}
		if d.IsDir() || !strings.HasSuffix(d.Name(), ".tca") {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		out[path] = info.Size()
		return nil
	})
	if err != nil {
		t.Fatalf("listColumnAssetSegmentFiles(%q): %v", rootDir, err)
	}
	return out
}

func bgStorageStatUint64(t *testing.T, stats map[string]string, key string) uint64 {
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

func waitForBGStorageStat(t *testing.T, timeout time.Duration, statsFn func() map[string]string, desc string, pred func(map[string]string) bool) map[string]string {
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
	t.Fatalf("timed out waiting for %s; last bg_storage_compact stats: enabled=%q runs=%q compactions=%q bulk_skips=%q last_err=%q",
		desc,
		last["treedb.bg_storage_compact.enabled"],
		last["treedb.bg_storage_compact.runs"],
		last["treedb.bg_storage_compact.compactions"],
		last["treedb.bg_storage_compact.bulk_ingest_skips_total"],
		last["treedb.bg_storage_compact.last_err"],
	)
	return nil
}

func createGlobalSortTestCollection(t *testing.T, mgr *CollectionManager, omitPK bool) *Collection {
	t.Helper()
	cols := []ColumnStoreColumn{
		{Name: "CounterID", Path: "CounterID", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "EventDate", Path: "EventDate", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "UserID", Path: "UserID", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "URL", Path: "URL", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
	}
	meta := &CollectionMeta{
		Name: "hits",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			PrimaryLayout:  PrimaryLayoutColumnShredded,
			ColumnStore: &ColumnStoreConfig{
				Enabled:                 true,
				OmitPrimaryKeyIndex:     omitPK,
				Columns:                 cols,
				SortKey:                 []ColumnSortKey{{Column: "CounterID"}, {Column: "EventDate"}, {Column: "UserID"}},
				RetainedPayload:         ColumnRetainedPayloadNonColumn,
				RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
			},
		},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("hits")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	const numBatches = 8
	const rowsPerBatch = 32
	rowID := 0
	for b := 0; b < numBatches; b++ {
		ids := make([][]byte, rowsPerBatch)
		docs := make([][]byte, rowsPerBatch)
		for i := 0; i < rowsPerBatch; i++ {
			cid := int64((i*7)%120 + 1)
			day := (b*3+i)%28 + 1
			dt := fmt.Sprintf("2013-07-%02d", day)
			uid := int64(math.MaxInt64/4) + int64(rowID*997)
			u := fmt.Sprintf("https://example.com/%d/%d", cid, i%5)
			ids[i] = []byte(fmt.Sprintf("hit-%06d", rowID))
			raw, err := json.Marshal(map[string]any{
				"CounterID": cid,
				"EventDate": dt,
				"UserID":    uid,
				"URL":       u,
			})
			if err != nil {
				t.Fatalf("marshal: %v", err)
			}
			docs[i] = raw
			rowID++
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch batch %d: %v", b, err)
		}
	}
	return col
}

// TestColumnStoreCompactFencesInFlightBgStorageMaintainAndCompletesCleanly
// verifies both halves of the #7212 P0 fix end-to-end:
//  1. An already-in-flight bgStorageMaintainWorker cycle (even one that remaps
//     physical roots via VacuumIndexOnline) is fenced before ColumnStoreCompact
//     snapshots state.baseRoot.
//  2. Subsequent autonomous bgStorageMaintainWorker ticks defer cleanly while
//     ColumnStoreCompact holds BeginBulkIngest(), so compaction completes
//     without concurrent root modification abort and resumes maintenance after.
func TestColumnStoreCompactFencesInFlightBgStorageMaintainAndCompletesCleanly(t *testing.T) {
	t.Setenv("TREEDB_DISABLE_BACKGROUND_STORAGE_COMPACTION", "0")
	opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, t.TempDir())
	opts.DisableBackgroundPrune = true
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	opts.MaxWALBytes = -1
	opts.BackgroundIndexVacuumInterval = -1
	opts.BackgroundStorageCompactionInterval = 10 * time.Millisecond

	d, closeDB, statsFn, err := treedb.OpenBackendWithCachedLeafLogStats(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLogStats: %v", err)
	}
	setupDefer := d.BeginBulkIngest()
	if err := d.WaitBackgroundStorageMaintenanceIdle(context.Background()); err != nil {
		setupDefer()
		_ = closeDB()
		t.Fatalf("initial WaitBackgroundStorageMaintenanceIdle: %v", err)
	}
	mgr := NewCollectionManager(d)
	defer func() {
		setupDefer()
		if err := errors.Join(mgr.Close(), closeDB()); err != nil {
			t.Fatalf("cleanup: %v", err)
		}
	}()

	col := createGlobalSortTestCollection(t, mgr, true)
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("pre-compact Checkpoint: %v", err)
	}

	// Start an in-flight background storage maintenance hook BEFORE calling
	// ColumnStoreCompact. The hook blocks until compactGoroutine is waiting,
	// optionally remaps index roots via VacuumIndexOnline on non-Windows, and
	// then finishes so ColumnStoreCompact snapshots the post-maintenance roots.
	hookEntered := make(chan struct{})
	releaseHook := make(chan struct{})
	var hookRuns atomic.Int32
	unreg := d.RegisterStorageMaintenanceHook("inflight-remap-hook", func(ctx context.Context) (bool, error) {
		run := hookRuns.Add(1)
		if run == 1 {
			close(hookEntered)
			select {
			case <-releaseHook:
			case <-ctx.Done():
				return false, ctx.Err()
			}
			if runtime.GOOS != "windows" {
				if err := d.VacuumIndexOnline(ctx); err != nil {
					return false, err
				}
			}
			return true, nil
		}
		return true, nil
	})
	defer unreg()

	// Release setup deferral so the first maintenance hook run enters flight.
	setupDefer()
	select {
	case <-hookEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("in-flight background storage maintenance hook did not start")
	}

	var afterPrepareObserved atomic.Bool
	restoreAfterPrepare := setColumnStoreCompactionAfterPrepareTestHook(func(_ ColumnPublishPreparedAssets) error {
		afterPrepareObserved.Store(true)
		if !d.BulkIngestActive() {
			return errors.New("expected BulkIngestActive=true during ColumnStoreCompact")
		}
		if got := hookRuns.Load(); got != 1 {
			return fmt.Errorf("background storage maintenance ran again during ColumnStoreCompact: runs=%d want 1", got)
		}
		skipsBefore := bgStorageStatUint64(t, statsFn(), "treedb.bg_storage_compact.bulk_ingest_skips_total")
		waitForBGStorageStat(t, 5*time.Second, statsFn, "bg_storage_compact bulk_ingest_skip during ColumnStoreCompact", func(s map[string]string) bool {
			return bgStorageStatUint64(t, s, "treedb.bg_storage_compact.bulk_ingest_skips_total") >= skipsBefore+2
		})
		if got := hookRuns.Load(); got != 1 {
			return fmt.Errorf("background storage maintenance hook executed during deferral: runs=%d want 1", got)
		}
		return nil
	})
	defer restoreAfterPrepare()

	type compactResult struct {
		stats ColumnStoreCompactStats
		err   error
	}
	resCh := make(chan compactResult, 1)
	go func() {
		st, err := col.ColumnStoreCompact(context.Background(), ColumnStoreCompactOptions{
			MergeInsertOnlyParts: true,
			GlobalSortMerge:      true,
			TargetMergedPartRows: 64,
		})
		resCh <- compactResult{stats: st, err: err}
	}()

	// Wait until ColumnStoreCompact has entered BulkIngestActive and is fenced
	// waiting for the in-flight maintenance hook.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if d.BulkIngestActive() {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !d.BulkIngestActive() {
		t.Fatal("ColumnStoreCompact did not activate BulkIngest deferral while waiting on in-flight maintenance")
	}
	if afterPrepareObserved.Load() {
		t.Fatal("ColumnStoreCompact reached afterPrepare before in-flight maintenance finished")
	}

	// Unblock the in-flight maintenance hook (which performs a physical root remap).
	close(releaseHook)

	select {
	case res := <-resCh:
		if res.err != nil {
			t.Fatalf("ColumnStoreCompact failed despite fencing bgStorageMaintainWorker: %v", res.err)
		}
		if !res.stats.Compacted || res.stats.RowsCompacted != 256 {
			t.Fatalf("unexpected compaction stats: %+v", res.stats)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("ColumnStoreCompact timed out")
	}

	if !afterPrepareObserved.Load() {
		t.Fatal("expected afterPrepare hook to execute")
	}
	if d.BulkIngestActive() {
		t.Fatal("expected BulkIngestActive=false after ColumnStoreCompact returned")
	}

	// Background storage maintenance must resume automatically once compaction ends.
	resumeDeadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(resumeDeadline) {
		if hookRuns.Load() >= 2 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got := hookRuns.Load(); got < 2 {
		t.Fatalf("expected background storage maintenance to resume after compaction, got hookRuns=%d", got)
	}
}

// TestColumnStoreCompactGlobalSortMergeUnpublishedDurableSegmentCleanup proves
// the #7212 P1 fix:
//   - Pre-apply / preflight failures and cancellations in durable GlobalSortMerge
//     release all pins and remove unpublished segments where exact deletion is supported.
//   - Ambiguous commit errors (!columnAssetRewritePublishFailedBeforeApply)
//     preserve all prepared .tca segments intact for crash recovery / ColumnAssetGC.
func TestColumnStoreCompactGlobalSortMergeUnpublishedDurableSegmentCleanup(t *testing.T) {
	t.Run("preflight_failure_cleans_up_unpublished_segments", func(t *testing.T) {
		if runtime.GOOS == "windows" {
			t.Skip("online vacuum root relocation preflight trigger not supported on windows")
		}
		dir := t.TempDir()
		d := openGlobalSortCompactTestDB(t, dir)
		defer func() { _ = d.Close() }()
		mgr := NewCollectionManager(d)
		defer func() { _ = mgr.Close() }()

		col := createGlobalSortTestCollection(t, mgr, true)
		if err := d.Checkpoint(); err != nil {
			t.Fatalf("pre-compact Checkpoint: %v", err)
		}

		registry := d.StableResourceIdentityPinRegistry()
		baselinePins := registry.ActivePins()
		baselineIdentities := registry.ActiveIdentities()
		beforeFiles := listColumnAssetSegmentFiles(t, d.ColumnAssetRootDir())

		var preparedPaths []string
		var sawStable bool
		var pinsDuringPrepare uint64
		restoreHook := setColumnStoreCompactionAfterPrepareTestHook(func(prepared ColumnPublishPreparedAssets) error {
			sawStable = prepared.stableResourcesRequired
			for _, asset := range prepared.Assets {
				p, err := columnAssetSegmentPath(d.ColumnAssetRootDir(), asset.Ref)
				if err != nil {
					return err
				}
				preparedPaths = append(preparedPaths, p)
			}
			// Relocate collection roots so real publish preflight fails with
			// errColumnAssetRewritePublishPreflightFailed + ErrConcurrentMutation.
			if _, err := mgr.CreateCollection(&CollectionMeta{Name: "a_relocate_preflight"}); err != nil {
				return err
			}
			cCol, err := mgr.OpenCollection("a_relocate_preflight")
			if err != nil {
				return err
			}
			if _, err := cCol.Insert([]byte("k"), []byte(`{"v":1}`)); err != nil {
				return err
			}
			if err := d.Checkpoint(); err != nil {
				return err
			}
			if err := d.VacuumIndexOnline(context.Background()); err != nil {
				return err
			}
			pinsDuringPrepare = registry.ActivePins()
			return nil
		})
		defer restoreHook()

		_, err := col.ColumnStoreCompact(context.Background(), ColumnStoreCompactOptions{
			MergeInsertOnlyParts: true,
			GlobalSortMerge:      true,
			TargetMergedPartRows: 64,
		})
		if !errors.Is(err, ErrConcurrentMutation) || !errors.Is(err, errColumnAssetRewritePublishPreflightFailed) {
			t.Fatalf("ColumnStoreCompact error=%v; want preflight ErrConcurrentMutation", err)
		}
		if ordinaryColumnStableAuthorityEnabled() && !sawStable {
			t.Fatal("expected durable GlobalSortMerge to use stableResourcesRequired=true")
		}
		if len(preparedPaths) == 0 {
			t.Fatal("expected prepared .tca segment paths during GlobalSortMerge")
		}

		afterFiles := listColumnAssetSegmentFiles(t, d.ColumnAssetRootDir())
		var leaked []string
		for path := range afterFiles {
			if _, existed := beforeFiles[path]; !existed {
				leaked = append(leaked, path)
			}
		}
		sort.Strings(leaked)
		if len(leaked) != 0 {
			t.Fatalf("leaked %d unpublished durable compaction .tca segment(s) after preflight failure: %v", len(leaked), leaked)
		}
		if ordinaryColumnStableAuthorityEnabled() && registry.ActivePins() >= pinsDuringPrepare {
			t.Fatalf("expected failed compaction pins released: after=%d duringPrepare=%d (baseline=%d)", registry.ActivePins(), pinsDuringPrepare, baselinePins)
		}
		if got := registry.ActiveIdentities(); got != baselineIdentities {
			t.Fatalf("stable identities after preflight failure=%d want baseline %d (pins=%d baselinePins=%d)", got, baselineIdentities, registry.ActivePins(), baselinePins)
		}
	})

	t.Run("cancel_before_publish_cleans_up_unpublished_segments", func(t *testing.T) {
		dir := t.TempDir()
		d := openGlobalSortCompactTestDB(t, dir)
		defer func() { _ = d.Close() }()
		mgr := NewCollectionManager(d)
		defer func() { _ = mgr.Close() }()

		col := createGlobalSortTestCollection(t, mgr, true)
		if err := d.Checkpoint(); err != nil {
			t.Fatalf("pre-compact Checkpoint: %v", err)
		}

		registry := d.StableResourceIdentityPinRegistry()
		baselinePins := registry.ActivePins()
		baselineIdentities := registry.ActiveIdentities()
		beforeFiles := listColumnAssetSegmentFiles(t, d.ColumnAssetRootDir())
		var preparedFiles map[string]int64
		restoreHook := setColumnStoreCompactionAfterPrepareTestHook(func(_ ColumnPublishPreparedAssets) error {
			preparedFiles = listColumnAssetSegmentFiles(t, d.ColumnAssetRootDir())
			return context.Canceled
		})
		defer restoreHook()

		_, err := col.ColumnStoreCompact(context.Background(), ColumnStoreCompactOptions{
			MergeInsertOnlyParts: true,
			GlobalSortMerge:      true,
			TargetMergedPartRows: 64,
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("ColumnStoreCompact error=%v; want context.Canceled", err)
		}

		afterFiles := listColumnAssetSegmentFiles(t, d.ColumnAssetRootDir())
		if len(preparedFiles) <= len(beforeFiles) {
			t.Fatal("cancellation did not exercise newly prepared segments")
		}
		for path, size := range beforeFiles {
			if got, ok := afterFiles[path]; !ok || got != size {
				t.Fatalf("preexisting segment %q changed after cancellation: present=%t size=%d want %d", path, ok, got, size)
			}
		}
		wantFiles := beforeFiles
		if !rootpublication.StableRelativeNamespaceSupported() {
			// Without exact parent-relative removal the cleaner must leave
			// prepared segments intact rather than unlinking by path.
			wantFiles = preparedFiles
		}
		if !maps.Equal(afterFiles, wantFiles) {
			t.Fatalf("segments after cancellation: got %v want %v", afterFiles, wantFiles)
		}
		if got := registry.ActivePins(); got != baselinePins {
			t.Fatalf("stable pins after cancellation=%d want baseline %d", got, baselinePins)
		}
		if got := registry.ActiveIdentities(); got != baselineIdentities {
			t.Fatalf("stable identities after cancellation=%d want baseline %d", got, baselineIdentities)
		}
	})

	t.Run("ambiguous_commit_preserves_unpublished_segments", func(t *testing.T) {
		dir := t.TempDir()
		d := openGlobalSortCompactTestDB(t, dir)
		defer func() { _ = d.Close() }()
		mgr := NewCollectionManager(d)
		defer func() { _ = mgr.Close() }()

		col := createGlobalSortTestCollection(t, mgr, true)
		if err := d.Checkpoint(); err != nil {
			t.Fatalf("pre-compact Checkpoint: %v", err)
		}

		beforeFiles := listColumnAssetSegmentFiles(t, d.ColumnAssetRootDir())
		preparedFiles := make(map[string]int64)
		restorePrepare := setColumnStoreCompactionAfterPrepareTestHook(func(prepared ColumnPublishPreparedAssets) error {
			for _, asset := range prepared.Assets {
				p, err := columnAssetSegmentPath(d.ColumnAssetRootDir(), asset.Ref)
				if err != nil {
					return err
				}
				info, err := os.Stat(p)
				if err != nil {
					return err
				}
				preparedFiles[p] = info.Size()
			}
			return nil
		})
		defer restorePrepare()

		// Simulate an ambiguous post-apply commit failure (not pre-apply).
		restorePublish := setTypedStorageCompactionPublishTestHook(func(releaseResources func(), _ func() (uint64, []uint64, error)) (uint64, []uint64, error) {
			releaseResources()
			return 0, nil, backenddb.ErrRecoveryRequired
		})
		defer restorePublish()

		_, err := col.ColumnStoreCompact(context.Background(), ColumnStoreCompactOptions{
			MergeInsertOnlyParts: true,
			GlobalSortMerge:      true,
			TargetMergedPartRows: 64,
		})
		if !errors.Is(err, backenddb.ErrRecoveryRequired) {
			t.Fatalf("ColumnStoreCompact error=%v; want ErrRecoveryRequired", err)
		}
		if len(preparedFiles) == 0 {
			t.Fatal("expected prepared .tca files before ambiguous publish")
		}

		afterFiles := listColumnAssetSegmentFiles(t, d.ColumnAssetRootDir())
		for path, wantSize := range preparedFiles {
			if _, existed := beforeFiles[path]; existed {
				continue
			}
			gotSize, ok := afterFiles[path]
			if !ok {
				t.Fatalf("ambiguous commit error deleted prepared segment %q (must remain intact for recovery/GC)", path)
			}
			if gotSize != wantSize {
				t.Fatalf("ambiguous commit error mutated prepared segment %q size=%d want %d", path, gotSize, wantSize)
			}
		}
	})
}
