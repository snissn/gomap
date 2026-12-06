package treedb

import (
	"context"
	"errors"
	"fmt"
	"os"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultBackgroundStorageCompactionInterval = 10 * time.Minute
	envDisableBackgroundStorageCompaction      = "TREEDB_DISABLE_BACKGROUND_STORAGE_COMPACTION"
)

type bgStorageMaintainWorker struct {
	enabled  atomic.Bool
	interval time.Duration

	stopOnce sync.Once
	stopCh   chan struct{}
	doneCh   chan struct{}
	kickCh   chan struct{}
	cancel   context.CancelFunc

	runSemOnce      sync.Once
	runSem          chan struct{}
	runs            atomic.Uint64
	compactions     atomic.Uint64
	lastRunUnix     atomic.Int64
	lastCompactUnix atomic.Int64
	lastErr         atomic.Value // string
}

// Start launches the debt-gated background storage compaction loop.
func (w *bgStorageMaintainWorker) Start(db *DB, interval time.Duration) {
	if interval <= 0 || db == nil {
		w.enabled.Store(false)
		return
	}
	if v := strings.TrimSpace(os.Getenv(envDisableBackgroundStorageCompaction)); v == "1" || strings.EqualFold(v, "true") {
		w.enabled.Store(false)
		return
	}

	ctx, cancel := context.WithCancel(context.Background())
	w.enabled.Store(true)
	w.interval = interval
	w.stopCh = make(chan struct{})
	w.doneCh = make(chan struct{})
	w.kickCh = make(chan struct{}, 1)
	w.cancel = cancel
	w.lastErr.Store("")

	go func() {
		defer close(w.doneCh)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		for {
			select {
			case <-w.stopCh:
				return
			case <-w.kickCh:
			case <-ticker.C:
			}
			_, _ = w.runOnce(ctx, db)
		}
	}()
}

func (w *bgStorageMaintainWorker) Enabled() bool {
	return w.enabled.Load()
}

func (w *bgStorageMaintainWorker) Kick() {
	if !w.Enabled() || w.kickCh == nil {
		return
	}
	select {
	case w.kickCh <- struct{}{}:
	default:
	}
}

func (w *bgStorageMaintainWorker) Stop() {
	if !w.Enabled() {
		return
	}
	w.stopOnce.Do(func() {
		if w.cancel != nil {
			w.cancel()
		}
		close(w.stopCh)
		<-w.doneCh
		w.enabled.Store(false)
	})
}

func (w *bgStorageMaintainWorker) acquireRunLock(ctx context.Context) error {
	w.runSemOnce.Do(func() {
		w.runSem = make(chan struct{}, 1)
	})
	select {
	case w.runSem <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (w *bgStorageMaintainWorker) runOnce(ctx context.Context, db *DB) (bool, error) {
	if db == nil || db.backend == nil || db.backend.IsClosing() {
		return false, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}

	if err := w.acquireRunLock(ctx); err != nil {
		return false, err
	}
	defer func() { <-w.runSem }()

	now := time.Now()
	if db.backend == nil || db.backend.IsClosing() {
		return false, nil
	}
	// Defer while foreground write backlog or deferred vector build is active.
	if db.cached != nil && db.cached.QueueBacklogBytes() > 0 {
		w.runs.Add(1)
		w.lastRunUnix.Store(now.Unix())
		return false, nil
	}
	if db.bgVac.deferredVectorBuildEpoch.Load() != nil {
		w.runs.Add(1)
		w.lastRunUnix.Store(now.Unix())
		return false, nil
	}

	// 1. Run any registered higher-layer hooks (e.g., CollectionManager folding
	// root overlays, compacting fragmented .tca parts, and running CompactStorage).
	hookCompacted, hookErr := db.backend.RunStorageMaintenanceHooks(ctx)
	if hookErr != nil {
		w.runs.Add(1)
		w.lastRunUnix.Store(now.Unix())
		if !errors.Is(hookErr, context.Canceled) && !errors.Is(hookErr, context.DeadlineExceeded) && !errors.Is(hookErr, ErrClosed) {
			w.lastErr.Store(hookErr.Error())
		}
		return hookCompacted, hookErr
	}
	if hookCompacted {
		w.compactions.Add(1)
		w.runs.Add(1)
		w.lastRunUnix.Store(now.Unix())
		w.lastCompactUnix.Store(now.Unix())
		w.lastErr.Store("")
		return true, nil
	}

	// 2. Check core TreeDB storage debt (value-log rewrite/GC, leaf-gen pack/GC,
	// index vacuum) and compact only when debt is present.
	plan, err := db.CompactStoragePlan(ctx, CompactStorageOptions{Mode: CompactStorageDefault})
	if err != nil {
		w.runs.Add(1)
		w.lastRunUnix.Store(now.Unix())
		if isBenignBackgroundStorageCompactionError(err) {
			w.lastErr.Store("")
			return false, nil
		}
		w.lastErr.Store(err.Error())
		return false, err
	}
	if !hasActionableBackgroundStorageDebt(plan.RemainingDebt) {
		w.runs.Add(1)
		w.lastRunUnix.Store(now.Unix())
		w.lastErr.Store("")
		return false, nil
	}

	stats, err := db.CompactStorage(ctx, CompactStorageOptions{Mode: CompactStorageDefault})
	if err != nil {
		w.runs.Add(1)
		w.lastRunUnix.Store(now.Unix())
		if isBenignBackgroundStorageCompactionError(err) {
			w.lastErr.Store("")
			return false, nil
		}
		w.lastErr.Store(err.Error())
		return false, err
	}

	w.runs.Add(1)
	w.lastRunUnix.Store(now.Unix())
	w.lastErr.Store("")
	if !compactStorageDidWork(stats) {
		return false, nil
	}
	w.compactions.Add(1)
	w.lastCompactUnix.Store(now.Unix())
	return true, nil
}

func bgStorageMaintainStatsInto(out map[string]string, w *bgStorageMaintainWorker) {
	if out == nil || w == nil {
		return
	}
	out["treedb.bg_storage_compact.enabled"] = fmt.Sprintf("%t", w.Enabled())
	out["treedb.bg_storage_compact.interval_ms"] = fmt.Sprintf("%d", w.interval.Milliseconds())
	out["treedb.bg_storage_compact.runs"] = fmt.Sprintf("%d", w.runs.Load())
	out["treedb.bg_storage_compact.compactions"] = fmt.Sprintf("%d", w.compactions.Load())
	out["treedb.bg_storage_compact.last_run_unix"] = fmt.Sprintf("%d", w.lastRunUnix.Load())
	out["treedb.bg_storage_compact.last_compact_unix"] = fmt.Sprintf("%d", w.lastCompactUnix.Load())
	if v := w.lastErr.Load(); v != nil {
		if s, ok := v.(string); ok && s != "" {
			out["treedb.bg_storage_compact.last_err"] = s
		}
	}
}

// KickBackgroundStorageCompaction requests an immediate asynchronous
// debt-gated storage compaction pass if background storage compaction is enabled.
func (db *DB) KickBackgroundStorageCompaction() {
	if db == nil {
		return
	}
	db.bgStorageMaintain.Kick()
}

// RunBackgroundStorageCompactionOnce runs one synchronous debt-gated storage
// compaction pass (invoking registered CollectionManager hooks and core
// CompactStoragePlan/CompactStorage when debt exists).
func (db *DB) RunBackgroundStorageCompactionOnce(ctx context.Context) (bool, error) {
	if err := db.ensureOpen(); err != nil {
		return false, err
	}
	return db.bgStorageMaintain.runOnce(ctx, db)
}

func isBenignBackgroundStorageCompactionError(err error) bool {
	if err == nil {
		return true
	}
	if !backgroundIndexVacuumShouldReport(err) || errors.Is(err, ErrClosed) {
		return true
	}
	return strings.Contains(err.Error(), "requires two recoverable durable slots")
}

func hasActionableBackgroundStorageDebt(d CompactStorageDebt) bool {
	if d.ValueLogRewriteSegments > 0 ||
		d.ValueLogRewriteBytes > 0 ||
		d.ValueLogGCSegments > 0 ||
		d.ValueLogGCBytes > 0 ||
		d.LeafPackGenerations > 0 ||
		d.LeafPackBytes > 0 ||
		d.LeafGCGenerations > 0 ||
		d.LeafGCBytes > 0 {
		return true
	}
	// Online index vacuum is unsupported on Windows; avoid invoking
	// CompactStorage in a no-op loop when only index vacuum debt is present.
	return d.IndexVacuumRequired && runtime.GOOS != "windows"
}

func compactStorageDidWork(stats CompactStorageStats) bool {
	if stats.ValueLogRewrite.RecordsCopied > 0 ||
		stats.ValueLogRewrite.ValueRecordsCopied > 0 ||
		stats.ValueLogGC.SegmentsDeleted > 0 ||
		stats.LeafGenerationGC.GenerationsDeleted > 0 ||
		stats.LeafGenerationGC.FilesDeleted > 0 ||
		stats.SystemMetadataGC.OpsCommitted > 0 ||
		stats.ZeroByteValueLogFilesDeleted > 0 {
		return true
	}
	for _, pack := range stats.LeafGenerationPacks {
		if pack.Ran {
			return true
		}
	}
	for _, phase := range stats.Phases {
		if phase.Status == CompactStoragePhaseStatusSucceeded {
			return true
		}
	}
	return false
}
