package treedb

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	treedbdb "github.com/snissn/gomap/TreeDB/db"
)

const (
	defaultBackgroundStorageCompactionInterval = 10 * time.Minute
	envDisableBackgroundStorageCompaction      = "TREEDB_DISABLE_BACKGROUND_STORAGE_COMPACTION"

	defaultBgCompactBand1Ratio             = 1.08
	defaultBgCompactBand1RatioMinBytes     = 4 << 20
	defaultBgCompactBand1MinBytes          = 16 << 20
	defaultBgCompactBand2Ratio             = 1.25
	defaultBgCompactBand2MinBytes          = 128 << 20
	defaultBgCompactMaxBacklogDeferrals    = 3
	defaultBgCompactMaxBacklogDeferAge     = 2 * time.Minute
	defaultBgCompactBacklogRetryInterval   = 30 * time.Second
	defaultBgCompactWriteKickBytes         = 32 << 20
	defaultBgCompactWriteQuietWindow       = 5 * time.Second
	defaultBgCompactWriteKickMaxWait       = 30 * time.Second
	defaultBgCompactBackoffBase            = 10 * time.Minute
	defaultBgCompactBackoffMax             = 4 * time.Hour
	defaultBgCompactBackoffResetWriteBytes = 64 << 20
	defaultBgCompactMinProgressBytes       = 2 << 20
)

type bgStorageBand int

const (
	bgStorageBandConverged bgStorageBand = 0
	bgStorageBandModerate  bgStorageBand = 1
	bgStorageBandBloated   bgStorageBand = 2
)

type bgStorageDebtAssessment struct {
	band                  bgStorageBand
	totalBytes            int64
	reclaimableBytes      int64
	coreReclaimableBytes  int64
	bloatRatio            float64
	indexVacuumActionable bool
	coreActionable        bool
	collectionActionable  bool
}

type bgStorageMaintainWorker struct {
	enabled  atomic.Bool
	closed   atomic.Bool
	interval time.Duration

	stopChOnce     sync.Once
	stopCh         chan struct{}
	stopOnce       sync.Once
	doneCh         chan struct{}
	kickCh         chan struct{}
	cancel         context.CancelFunc
	clearObservers func()

	runSemOnce           sync.Once
	runSem               chan struct{}
	inMaintenance        atomic.Bool
	bulkIngestDeferred   atomic.Bool
	foregroundWriteBytes atomic.Uint64

	stateMu              sync.Mutex
	stopped              bool
	debounceTimer        *time.Timer
	debounceFirstArmedAt time.Time
	backlogRetryTimer    *time.Timer
	lastWriteKickFgBytes uint64
	hasCleanLatch        bool
	lastCleanCommitSeq   uint64
	lastCleanWriteBytes  uint64
	lastCleanCoordEpoch  uint64
	backlogDeferCount    int
	backlogDeferSince    time.Time
	noProgressStreak     uint64
	backoffUntil         time.Time
	backoffStartFgBytes  uint64

	// Injectable test seams (guarded by stateMu; nil/zero uses production defaults).
	nowFn                   func() time.Time
	writeKickThresholdBytes uint64
	writeQuietWindow        time.Duration
	writeKickMaxWait        time.Duration
	backlogRetryInterval    time.Duration
	maxBacklogDeferrals     int
	maxBacklogDeferAge      time.Duration
	planCoreFn              func(ctx context.Context, db *DB, opts CompactStorageOptions) (CompactStorageStats, error)
	compactCoreFn           func(ctx context.Context, db *DB, opts CompactStorageOptions) (CompactStorageStats, error)
	queueBacklogFn          func(db *DB) int64

	runs                   atomic.Uint64
	compactions            atomic.Uint64
	bulkIngestSkips        atomic.Uint64
	lastRunUnix            atomic.Int64
	lastCompactUnix        atomic.Int64
	lastErr                atomic.Value // string
	lastBand               atomic.Int32
	noProgressStreakAtomic atomic.Uint64
	backoffUntilUnix       atomic.Int64
	lastBloatRatioMilli    atomic.Uint64
	lastReclaimableBytes   atomic.Int64
}

func saturatingAddInt64(a, b int64) int64 {
	if b > 0 && a > math.MaxInt64-b {
		return math.MaxInt64
	}
	if b < 0 && a < math.MinInt64-b {
		return math.MinInt64
	}
	return a + b
}

func (w *bgStorageMaintainWorker) ensureStopCh() chan struct{} {
	w.stopChOnce.Do(func() {
		w.stopCh = make(chan struct{})
	})
	return w.stopCh
}

func (w *bgStorageMaintainWorker) now() time.Time {
	if w == nil {
		return time.Now()
	}
	w.stateMu.Lock()
	fn := w.nowFn
	w.stateMu.Unlock()
	if fn != nil {
		return fn()
	}
	return time.Now()
}

func (w *bgStorageMaintainWorker) readCommitSeq(db *DB) uint64 {
	if db == nil || db.backend == nil {
		return 0
	}
	if st := db.backend.State(); st != nil {
		return st.CommitSeq
	}
	return 0
}

func (w *bgStorageMaintainWorker) readWriteBytes(db *DB) uint64 {
	if db == nil {
		return 0
	}
	var total uint64
	if db.backend != nil {
		total += db.backend.PublishedWriteBytes()
	}
	if db.cached != nil {
		total += db.cached.ForegroundFlushedBytes()
	}
	return total
}

func (w *bgStorageMaintainWorker) readQueueBacklogBytes(db *DB) int64 {
	if w != nil {
		w.stateMu.Lock()
		fn := w.queueBacklogFn
		w.stateMu.Unlock()
		if fn != nil {
			return fn(db)
		}
	}
	if db != nil && db.cached != nil {
		return db.cached.QueueBacklogBytes()
	}
	return 0
}

func (w *bgStorageMaintainWorker) planCore(ctx context.Context, db *DB, opts CompactStorageOptions) (CompactStorageStats, error) {
	if w != nil {
		w.stateMu.Lock()
		fn := w.planCoreFn
		w.stateMu.Unlock()
		if fn != nil {
			return fn(ctx, db, opts)
		}
	}
	return db.CompactStoragePlan(ctx, opts)
}

func (w *bgStorageMaintainWorker) compactCore(ctx context.Context, db *DB, opts CompactStorageOptions) (CompactStorageStats, error) {
	if w != nil {
		w.stateMu.Lock()
		fn := w.compactCoreFn
		w.stateMu.Unlock()
		if fn != nil {
			return fn(ctx, db, opts)
		}
	}
	return db.CompactStorage(ctx, opts)
}

// Start launches the adaptive bloat-driven background storage compaction loop.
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
	stopCh := w.ensureStopCh()
	w.closed.Store(false)
	w.stateMu.Lock()
	w.stopped = false
	w.lastWriteKickFgBytes = w.foregroundWriteBytes.Load()
	w.stateMu.Unlock()

	w.enabled.Store(true)
	w.interval = interval
	w.doneCh = make(chan struct{})
	w.kickCh = make(chan struct{}, 1)
	w.cancel = cancel
	w.lastErr.Store("")
	w.lastBloatRatioMilli.Store(1000)

	// Capture stable backend/cached pointers so observers and cleanup never
	// race with DB.Close() nil-ing db.backend / db.cached.
	// Cached flushes are always foreground writes (never maintenance), so they
	// remain accounted even while maintenance is in progress.
	backend := db.backend
	cached := db.cached
	backendObserver := func(deltaBytes int64) {
		w.noteWriteActivity(deltaBytes, false, backend)
	}
	cachedObserver := func(deltaBytes int64) {
		w.noteWriteActivity(deltaBytes, true, backend)
	}
	if backend != nil {
		backend.SetWriteVolumeObserver(backendObserver)
		backend.SetBulkIngestEndObserver(func() {
			if w.closed.Load() || !w.Enabled() {
				return
			}
			if w.bulkIngestDeferred.Swap(false) {
				w.Kick()
			}
		})
	}
	if cached != nil {
		cached.SetWriteVolumeObserver(cachedObserver)
	}
	w.clearObservers = func() {
		if backend != nil {
			backend.SetWriteVolumeObserver(nil)
			backend.SetBulkIngestEndObserver(nil)
		}
		if cached != nil {
			cached.SetWriteVolumeObserver(nil)
		}
	}

	go func() {
		defer close(w.doneCh)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		for {
			select {
			case <-stopCh:
				return
			case <-w.kickCh:
			case <-ticker.C:
			}
			_, _ = w.runOnceMode(ctx, db, true)
		}
	}()
}

func (w *bgStorageMaintainWorker) noteWriteActivity(deltaBytes int64, alwaysForeground bool, backend *treedbdb.DB) {
	if w == nil || deltaBytes <= 0 || w.closed.Load() || !w.Enabled() {
		return
	}
	if !alwaysForeground && w.inMaintenance.Load() {
		return
	}
	curFgBytes := w.foregroundWriteBytes.Add(uint64(deltaBytes))
	if w.inMaintenance.Load() {
		// Record concurrent foreground bytes for backoff-reset accounting, but
		// do not arm a kick while a maintenance pass is already running.
		return
	}
	now := w.now()

	shouldKickNow := false
	w.stateMu.Lock()
	if w.stopped {
		w.stateMu.Unlock()
		return
	}
	if !w.backoffUntil.IsZero() && now.Before(w.backoffUntil) {
		if curFgBytes >= w.backoffStartFgBytes && curFgBytes-w.backoffStartFgBytes >= defaultBgCompactBackoffResetWriteBytes {
			w.noProgressStreak = 0
			w.backoffUntil = time.Time{}
			w.noProgressStreakAtomic.Store(0)
			w.backoffUntilUnix.Store(0)
		} else {
			w.stateMu.Unlock()
			return
		}
	}
	thresh := w.writeKickThresholdBytes
	if thresh == 0 {
		thresh = defaultBgCompactWriteKickBytes
	}
	if curFgBytes >= w.lastWriteKickFgBytes && curFgBytes-w.lastWriteKickFgBytes >= thresh {
		if backend != nil && backend.BulkIngestActive() {
			if w.debounceTimer != nil {
				w.debounceTimer.Stop()
				w.debounceTimer = nil
			}
			w.debounceFirstArmedAt = time.Time{}
			w.bulkIngestDeferred.Store(true)
			w.stateMu.Unlock()
			// Dekker re-check: if the final BeginBulkIngest scope ended
			// concurrently before bulkIngestDeferred was stored, kick now so
			// the deferred maintenance check is never lost.
			if !backend.BulkIngestActive() && w.bulkIngestDeferred.Swap(false) {
				w.Kick()
			}
			return
		}
		quiet := w.writeQuietWindow
		if quiet <= 0 {
			quiet = defaultBgCompactWriteQuietWindow
		}
		maxWait := w.writeKickMaxWait
		if maxWait <= 0 {
			maxWait = defaultBgCompactWriteKickMaxWait
		}
		if w.debounceFirstArmedAt.IsZero() {
			w.debounceFirstArmedAt = now
		}
		remaining := maxWait - now.Sub(w.debounceFirstArmedAt)
		if remaining <= 0 {
			if w.debounceTimer != nil {
				w.debounceTimer.Stop()
				w.debounceTimer = nil
			}
			w.debounceFirstArmedAt = time.Time{}
			shouldKickNow = true
		} else {
			delay := quiet
			if remaining < delay {
				delay = remaining
			}
			if w.debounceTimer != nil {
				w.debounceTimer.Stop()
			}
			w.debounceTimer = time.AfterFunc(delay, func() {
				w.stateMu.Lock()
				w.debounceFirstArmedAt = time.Time{}
				stopped := w.stopped
				w.stateMu.Unlock()
				if !stopped {
					w.Kick()
				}
			})
		}
	}
	w.stateMu.Unlock()

	if shouldKickNow {
		w.Kick()
	}
}

func (w *bgStorageMaintainWorker) armBacklogRetryLocked(now time.Time, maxAge time.Duration) {
	if w.stopped || !w.Enabled() || w.backlogRetryTimer != nil {
		return
	}
	retry := w.backlogRetryInterval
	if retry <= 0 {
		retry = defaultBgCompactBacklogRetryInterval
	}
	// Never clamp an expired deadline to 1ms; only shorten the retry interval
	// when a positive remaining time until maxAge is shorter than retry.
	if !w.backlogDeferSince.IsZero() && maxAge > 0 {
		remaining := maxAge - now.Sub(w.backlogDeferSince)
		if remaining > 0 && remaining < retry {
			retry = remaining
		}
	}
	w.backlogRetryTimer = time.AfterFunc(retry, func() {
		w.stateMu.Lock()
		w.backlogRetryTimer = nil
		stopped := w.stopped
		w.stateMu.Unlock()
		if !stopped {
			w.Kick()
		}
	})
}

func (w *bgStorageMaintainWorker) clearBacklogRetryLocked() {
	if w.backlogRetryTimer != nil {
		w.backlogRetryTimer.Stop()
		w.backlogRetryTimer = nil
	}
}

func (w *bgStorageMaintainWorker) recordAutonomousBackoffLocked(now time.Time, beforeFgBytes, afterFgBytes uint64) {
	// If >= 64 MiB of foreground writes arrived concurrently during this pass,
	// preserve beforeFgBytes as the baseline so the burst is not swallowed.
	if afterFgBytes >= beforeFgBytes && afterFgBytes-beforeFgBytes >= defaultBgCompactBackoffResetWriteBytes {
		w.lastWriteKickFgBytes = beforeFgBytes
		w.noProgressStreak = 0
		w.backoffUntil = time.Time{}
		w.noProgressStreakAtomic.Store(0)
		w.backoffUntilUnix.Store(0)
		w.hasCleanLatch = false
		return
	}
	shift := w.noProgressStreak
	if shift > 6 {
		shift = 6
	}
	delay := defaultBgCompactBackoffBase << shift
	if delay > defaultBgCompactBackoffMax {
		delay = defaultBgCompactBackoffMax
	}
	w.noProgressStreak++
	w.backoffUntil = now.Add(delay)
	w.backoffStartFgBytes = afterFgBytes
	w.lastWriteKickFgBytes = afterFgBytes
	w.noProgressStreakAtomic.Store(w.noProgressStreak)
	w.backoffUntilUnix.Store(w.backoffUntil.Unix())
	w.hasCleanLatch = false
}

func (w *bgStorageMaintainWorker) Enabled() bool {
	return w.enabled.Load()
}

func (w *bgStorageMaintainWorker) Kick() {
	if w.closed.Load() || !w.Enabled() || w.kickCh == nil {
		return
	}
	select {
	case w.kickCh <- struct{}{}:
	default:
	}
}

// Stop shuts down the background worker (if enabled), cancels any in-flight
// synchronous RunBackgroundStorageCompactionOnce call via stopCh, stops all
// timers, and drains w.runSem so DB.Close() never races or deadlocks.
func (w *bgStorageMaintainWorker) Stop() {
	w.closed.Store(true)
	w.stopOnce.Do(func() {
		if w.clearObservers != nil {
			w.clearObservers()
			w.clearObservers = nil
		}
		w.stateMu.Lock()
		w.stopped = true
		w.debounceFirstArmedAt = time.Time{}
		if w.debounceTimer != nil {
			w.debounceTimer.Stop()
			w.debounceTimer = nil
		}
		w.clearBacklogRetryLocked()
		w.stateMu.Unlock()

		if w.cancel != nil {
			w.cancel()
		}
		close(w.ensureStopCh())
		if w.doneCh != nil {
			<-w.doneCh
		}
		w.enabled.Store(false)

		// Drain any in-flight RunBackgroundStorageCompactionOnce before DB.Close()
		// tears down db.cached / db.backend. Closing stopCh above cancels its
		// derived context so this acquire cannot deadlock.
		if err := w.acquireRunLock(context.Background()); err == nil {
			<-w.runSem
		}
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

// WaitIdle blocks until any currently in-flight background storage maintenance
// cycle completes, respecting ctx cancellation and worker shutdown. Callers
// already executing inside a background storage maintenance hook return
// immediately so nested collection maintenance cannot self-deadlock.
func (w *bgStorageMaintainWorker) WaitIdle(ctx context.Context) error {
	if w == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if treedbdb.IsBackgroundStorageMaintenanceContext(ctx) {
		return nil
	}
	if w.closed.Load() {
		return ErrClosed
	}
	w.runSemOnce.Do(func() {
		w.runSem = make(chan struct{}, 1)
	})
	stopCh := w.ensureStopCh()
	select {
	case w.runSem <- struct{}{}:
		<-w.runSem
		if w.closed.Load() {
			return ErrClosed
		}
		return nil
	case <-stopCh:
		return ErrClosed
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (w *bgStorageMaintainWorker) runOnce(ctx context.Context, db *DB) (bool, error) {
	return w.runOnceMode(ctx, db, false)
}

func (w *bgStorageMaintainWorker) runOnceMode(ctx context.Context, db *DB, autonomous bool) (bool, error) {
	if db == nil {
		return false, nil
	}
	if w.closed.Load() {
		if autonomous {
			return false, nil
		}
		return false, ErrClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}

	// Derive a stop-aware context for synchronous callers so Close()/Stop()
	// immediately cancels an in-flight RunBackgroundStorageCompactionOnce and
	// cannot deadlock waiting on w.runSem.
	runCtx := ctx
	if !autonomous {
		stopCh := w.ensureStopCh()
		var cancel context.CancelFunc
		runCtx, cancel = context.WithCancel(ctx)
		stopWatchDone := make(chan struct{})
		go func() {
			select {
			case <-stopCh:
				cancel()
			case <-runCtx.Done():
			}
			close(stopWatchDone)
		}()
		defer func() {
			cancel()
			<-stopWatchDone
		}()
	}

	if err := w.acquireRunLock(runCtx); err != nil {
		if w.closed.Load() && !autonomous {
			return false, ErrClosed
		}
		return false, err
	}
	defer func() { <-w.runSem }()

	if w.closed.Load() {
		if autonomous {
			return false, nil
		}
		return false, ErrClosed
	}

	// Safe to read db.backend / db.cached only after acquiring runSem and
	// verifying !w.closed.Load() (Stop() drains runSem before DB.Close() nils them).
	now := w.now()
	if db.backend == nil || db.backend.IsClosing() {
		return false, nil
	}
	if autonomous && db.backend.BulkIngestActive() {
		w.bulkIngestDeferred.Store(true)
		if !db.backend.BulkIngestActive() && w.bulkIngestDeferred.Swap(false) {
			w.Kick()
		}
		w.bulkIngestSkips.Add(1)
		w.runs.Add(1)
		w.lastRunUnix.Store(now.Unix())
		return false, nil
	}
	if db.bgVac.deferredVectorBuildEpoch.Load() != nil {
		w.runs.Add(1)
		w.lastRunUnix.Store(now.Unix())
		return false, nil
	}

	beforeCommitSeq := w.readCommitSeq(db)
	beforeWriteBytes := w.readWriteBytes(db)
	beforeFgBytes := w.foregroundWriteBytes.Load()
	beforeCoordEpoch := db.backend.StorageMaintenanceCoordinatorEpoch()
	hasLegacyHooks := db.backend.HasLegacyStorageMaintenanceHooks()

	// Autonomous-only pre-plan gates:
	// 1. Exponential backoff takes precedence over ticks, write kicks, and backlog deadline.
	// 2. 0-I/O dirty gate parks unchanged converged DBs with 0 plans and 0 hook calls.
	if autonomous {
		w.stateMu.Lock()
		if !w.backoffUntil.IsZero() && now.Before(w.backoffUntil) {
			if beforeFgBytes >= w.backoffStartFgBytes && beforeFgBytes-w.backoffStartFgBytes >= defaultBgCompactBackoffResetWriteBytes {
				w.noProgressStreak = 0
				w.backoffUntil = time.Time{}
				w.noProgressStreakAtomic.Store(0)
				w.backoffUntilUnix.Store(0)
			} else {
				w.stateMu.Unlock()
				w.runs.Add(1)
				w.lastRunUnix.Store(now.Unix())
				return false, nil
			}
		}
		cleanLatched := !hasLegacyHooks &&
			w.hasCleanLatch &&
			beforeCommitSeq == w.lastCleanCommitSeq &&
			beforeWriteBytes == w.lastCleanWriteBytes &&
			beforeCoordEpoch == w.lastCleanCoordEpoch
		w.stateMu.Unlock()

		if cleanLatched && !db.backend.HasDirtyStorageMaintenanceCoordinatorHooks() {
			w.runs.Add(1)
			w.lastRunUnix.Store(now.Unix())
			return false, nil
		}
	}

	backlog := w.readQueueBacklogBytes(db)
	if backlog > 0 {
		if !autonomous {
			w.runs.Add(1)
			w.lastRunUnix.Store(now.Unix())
			return false, nil
		}
		w.stateMu.Lock()
		maxDefers := w.maxBacklogDeferrals
		if maxDefers <= 0 {
			maxDefers = defaultBgCompactMaxBacklogDeferrals
		}
		maxAge := w.maxBacklogDeferAge
		if maxAge <= 0 {
			maxAge = defaultBgCompactMaxBacklogDeferAge
		}
		bypassAllowed := w.backlogDeferCount >= maxDefers ||
			(!w.backlogDeferSince.IsZero() && now.Sub(w.backlogDeferSince) >= maxAge)
		if !bypassAllowed {
			if w.backlogDeferCount == 0 {
				w.backlogDeferSince = now
			}
			w.backlogDeferCount++
			w.armBacklogRetryLocked(now, maxAge)
			w.stateMu.Unlock()
			w.runs.Add(1)
			w.lastRunUnix.Store(now.Unix())
			return false, nil
		}
		w.clearBacklogRetryLocked()
		w.stateMu.Unlock()
	} else {
		w.stateMu.Lock()
		w.backlogDeferCount = 0
		w.backlogDeferSince = time.Time{}
		w.clearBacklogRetryLocked()
		w.stateMu.Unlock()
	}

	// Legacy opaque hooks (kept for backwards compatibility with callers/tests).
	hookCtx := treedbdb.WithBackgroundStorageMaintenanceContext(runCtx)
	if hasLegacyHooks {
		w.inMaintenance.Store(true)
		hookCompacted, hookErr := db.backend.RunStorageMaintenanceHooks(hookCtx)
		w.inMaintenance.Store(false)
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
	}

	// Phase 1: Plan higher-layer coordinator hooks (e.g. CollectionManager) and
	// core TreeDB storage debt in one unified assessment.
	hookPlan, hookPlanErr := db.backend.PlanStorageMaintenanceCoordinatorHooks(hookCtx)
	if hookPlanErr != nil {
		w.runs.Add(1)
		w.lastRunUnix.Store(now.Unix())
		if autonomous {
			afterFgBytes := w.foregroundWriteBytes.Load()
			w.stateMu.Lock()
			w.recordAutonomousBackoffLocked(now, beforeFgBytes, afterFgBytes)
			w.stateMu.Unlock()
		}
		if isBenignBackgroundStorageCompactionError(hookPlanErr) {
			w.lastErr.Store("")
			return false, nil
		}
		w.lastErr.Store(hookPlanErr.Error())
		return false, hookPlanErr
	}

	var corePlan CompactStorageStats
	var err error
	const maxStalePlanAttempts = 2
	for attempt := 0; attempt < maxStalePlanAttempts; attempt++ {
		corePlan, err = w.planCore(runCtx, db, CompactStorageOptions{Mode: CompactStorageDefault})
		if err == nil || !errors.Is(err, ErrCompactStorageAuditStale) {
			break
		}
	}
	if err != nil {
		// Under continuous writes (backlog > 0 after deferral ceiling bypass),
		// planning audits can repeatedly fail with ErrCompactStorageAuditStale.
		// Rather than starving compaction forever, fall back directly to
		// CompactStorageFull (which owns internal fencing and revalidation).
		if autonomous && backlog > 0 && errors.Is(err, ErrCompactStorageAuditStale) {
			return w.runFallbackFullCompactionOnStalePlan(runCtx, db, now, beforeFgBytes)
		}
		w.runs.Add(1)
		w.lastRunUnix.Store(now.Unix())
		if autonomous {
			afterFgBytes := w.foregroundWriteBytes.Load()
			w.stateMu.Lock()
			w.recordAutonomousBackoffLocked(now, beforeFgBytes, afterFgBytes)
			w.stateMu.Unlock()
		}
		if isBenignBackgroundStorageCompactionError(err) {
			w.lastErr.Store("")
			return false, nil
		}
		w.lastErr.Store(err.Error())
		return false, err
	}

	assessment := assessBgStorageDebt(corePlan, hookPlan)
	w.lastBand.Store(int32(assessment.band))
	w.lastBloatRatioMilli.Store(uint64(math.Round(assessment.bloatRatio * 1000)))
	w.lastReclaimableBytes.Store(assessment.reclaimableBytes)

	if autonomous {
		if assessment.band == bgStorageBandConverged {
			canLatch := !planHasHiddenPinnedDebt(corePlan) && !hookPlan.HasHiddenPinnedDebt
			w.stateMu.Lock()
			w.hasCleanLatch = canLatch
			if canLatch {
				w.lastCleanCommitSeq = beforeCommitSeq
				w.lastCleanWriteBytes = beforeWriteBytes
				w.lastCleanCoordEpoch = beforeCoordEpoch
			}
			w.lastWriteKickFgBytes = beforeFgBytes
			w.backlogDeferCount = 0
			w.backlogDeferSince = time.Time{}
			w.clearBacklogRetryLocked()
			w.noProgressStreak = 0
			w.backoffUntil = time.Time{}
			w.noProgressStreakAtomic.Store(0)
			w.backoffUntilUnix.Store(0)
			w.stateMu.Unlock()

			w.runs.Add(1)
			w.lastRunUnix.Store(now.Unix())
			w.lastErr.Store("")
			return false, nil
		}
		// Band 1 stays polite while foreground write backlog is non-zero;
		// only Band 2 bypasses backlog deferral once the ceiling is reached.
		if assessment.band == bgStorageBandModerate && backlog > 0 {
			w.stateMu.Lock()
			maxAge := w.maxBacklogDeferAge
			if maxAge <= 0 {
				maxAge = defaultBgCompactMaxBacklogDeferAge
			}
			// Reset deferral start so repeated Band 1 deferrals use the normal
			// retry interval instead of spinning on an expired deadline.
			w.backlogDeferSince = now
			w.backlogDeferCount++
			w.armBacklogRetryLocked(now, maxAge)
			w.stateMu.Unlock()

			w.runs.Add(1)
			w.lastRunUnix.Store(now.Unix())
			w.lastErr.Store("")
			return false, nil
		}
	} else {
		if !assessment.coreActionable && !assessment.collectionActionable {
			w.runs.Add(1)
			w.lastRunUnix.Store(now.Unix())
			w.lastErr.Store("")
			return false, nil
		}
	}

	// Phase 2: Execute collection-layer maintenance (if needed) followed by
	// outer (*treedb.DB).CompactStorage as the single core executor.
	mode := CompactStorageQuick
	if assessment.band == bgStorageBandBloated || !autonomous {
		mode = CompactStorageFull
	}

	w.inMaintenance.Store(true)
	defer w.inMaintenance.Store(false)

	var (
		hookDidWork bool
		coreDidWork bool
		coreRan     bool
		coreStats   CompactStorageStats
	)

	if assessment.collectionActionable {
		hookDidWork, err = db.backend.RunStorageMaintenanceCoordinatorHooks(hookCtx)
		if err != nil {
			w.runs.Add(1)
			w.lastRunUnix.Store(now.Unix())
			if autonomous {
				afterFgBytes := w.foregroundWriteBytes.Load()
				w.stateMu.Lock()
				w.backlogDeferCount = 0
				w.backlogDeferSince = time.Time{}
				w.clearBacklogRetryLocked()
				w.recordAutonomousBackoffLocked(now, beforeFgBytes, afterFgBytes)
				w.stateMu.Unlock()
			}
			if isBenignBackgroundStorageCompactionError(err) {
				w.lastErr.Store("")
				return false, nil
			}
			w.lastErr.Store(err.Error())
			return false, err
		}
	}

	if assessment.coreActionable || hookDidWork {
		coreStats, err = w.compactCore(runCtx, db, CompactStorageOptions{Mode: mode})
		if err != nil {
			w.runs.Add(1)
			w.lastRunUnix.Store(now.Unix())
			if hookDidWork {
				w.compactions.Add(1)
				w.lastCompactUnix.Store(now.Unix())
			}
			if autonomous {
				afterFgBytes := w.foregroundWriteBytes.Load()
				w.stateMu.Lock()
				w.backlogDeferCount = 0
				w.backlogDeferSince = time.Time{}
				w.clearBacklogRetryLocked()
				w.recordAutonomousBackoffLocked(now, beforeFgBytes, afterFgBytes)
				w.stateMu.Unlock()
			}
			if isBenignBackgroundStorageCompactionError(err) {
				w.lastErr.Store("")
				return hookDidWork, nil
			}
			w.lastErr.Store(err.Error())
			return hookDidWork, err
		}
		coreRan = true
		coreDidWork = compactStorageDidWork(coreStats)
	}

	didWork := hookDidWork || coreDidWork
	w.runs.Add(1)
	w.lastRunUnix.Store(now.Unix())
	w.lastErr.Store("")
	if didWork {
		w.compactions.Add(1)
		w.lastCompactUnix.Store(now.Unix())
	}

	afterFgBytes := w.foregroundWriteBytes.Load()
	w.stateMu.Lock()
	w.backlogDeferCount = 0
	w.backlogDeferSince = time.Time{}
	w.clearBacklogRetryLocked()
	w.hasCleanLatch = false
	if autonomous {
		// Track collection/structural progress and core progress independently:
		// - Structural-only debt returning hookDidWork=false must NOT count as progress.
		// - Folding one overlay must NOT mask unrelated irreducible core debt.
		collectionMadeProgress := !assessment.collectionActionable || hookDidWork
		coreMadeProgress := true
		if assessment.coreActionable {
			if !coreRan {
				coreMadeProgress = false
			} else {
				afterCoreReclaimable := coreDebtReclaimableBytes(coreStats.RemainingDebt)
				var reclaimedBytes int64
				if assessment.coreReclaimableBytes > afterCoreReclaimable {
					reclaimedBytes = assessment.coreReclaimableBytes - afterCoreReclaimable
				}
				directReclaimed := saturatingAddInt64(
					saturatingAddInt64(coreStats.ValueLogGC.BytesDeleted, coreStats.LeafGenerationGC.BytesDeleted),
					coreStats.ValueLogRewrite.SourceBytesReclaimed,
				)
				if indexShrink := usageDomainBytes(coreStats.Before, "index") - usageDomainBytes(coreStats.After, "index"); indexShrink > 0 {
					directReclaimed = saturatingAddInt64(directReclaimed, indexShrink)
				}
				if directReclaimed > reclaimedBytes {
					reclaimedBytes = directReclaimed
				}
				afterIndexVacuumUnsupported := compactStoragePhaseUnsupported(coreStats.Phases, "index-vacuum")
				afterIndexVacuumActionable := coreStats.RemainingDebt.IndexVacuumRequired &&
					runtime.GOOS != "windows" &&
					!afterIndexVacuumUnsupported
				afterCoreDebtRemains := afterCoreReclaimable > 0 || afterIndexVacuumActionable
				afterCoreStats := CompactStorageStats{
					Before:        coreStats.After,
					Phases:        coreStats.Phases,
					RemainingDebt: coreStats.RemainingDebt,
				}
				// If compaction reclaimed bytes and drove core storage back into Band 0
				// (e.g., reclaiming < 2 MiB on a small DB while a few KiB of unsupported
				// leaf-pack debt remain below Band 1), treat it as progress so the next
				// autonomous pass can observe Band 0 and arm the clean latch instead of
				// entering exponential backoff.
				afterCoreConverged := (coreDidWork || reclaimedBytes > 0) &&
					coreStorageBytes(afterCoreStats) > 0 &&
					assessBgStorageDebt(afterCoreStats, treedbdb.CollectionMaintenancePlan{}).band == bgStorageBandConverged
				vacuumSucceeded := assessment.indexVacuumActionable &&
					!afterIndexVacuumActionable &&
					compactStoragePhaseSucceeded(coreStats.Phases, "index-vacuum")

				minProgress := int64(defaultBgCompactMinProgressBytes)
				if mode != CompactStorageQuick {
					if tenth := assessment.coreReclaimableBytes / 10; tenth > minProgress {
						minProgress = tenth
					}
				}
				// If index-vacuum was planned as actionable but execution reported
				// Unsupported (e.g. private-COW / nativeSemanticActive) with no other
				// progress, treat as non-progress so backoff engages instead of spinning.
				unsupportedVacuumOnly := assessment.indexVacuumActionable &&
					afterIndexVacuumUnsupported &&
					reclaimedBytes < minProgress &&
					!coreDidWork
				coreMadeProgress = !unsupportedVacuumOnly && (!afterCoreDebtRemains || afterCoreConverged || vacuumSucceeded || reclaimedBytes >= minProgress)
			}
		}

		if collectionMadeProgress && coreMadeProgress {
			w.lastWriteKickFgBytes = afterFgBytes
			w.noProgressStreak = 0
			w.backoffUntil = time.Time{}
			w.noProgressStreakAtomic.Store(0)
			w.backoffUntilUnix.Store(0)
		} else {
			w.recordAutonomousBackoffLocked(now, beforeFgBytes, afterFgBytes)
		}
	} else {
		w.lastWriteKickFgBytes = afterFgBytes
	}
	w.stateMu.Unlock()

	return didWork, nil
}

func (w *bgStorageMaintainWorker) runFallbackFullCompactionOnStalePlan(ctx context.Context, db *DB, now time.Time, beforeFgBytes uint64) (bool, error) {
	w.inMaintenance.Store(true)
	coreStats, err := w.compactCore(ctx, db, CompactStorageOptions{Mode: CompactStorageFull})
	w.inMaintenance.Store(false)

	w.runs.Add(1)
	w.lastRunUnix.Store(now.Unix())
	afterFgBytes := w.foregroundWriteBytes.Load()

	if err != nil {
		w.stateMu.Lock()
		w.backlogDeferCount = 0
		w.backlogDeferSince = time.Time{}
		w.clearBacklogRetryLocked()
		w.recordAutonomousBackoffLocked(now, beforeFgBytes, afterFgBytes)
		w.stateMu.Unlock()
		if isBenignBackgroundStorageCompactionError(err) {
			w.lastErr.Store("")
			return false, nil
		}
		w.lastErr.Store(err.Error())
		return false, err
	}

	didWork := compactStorageDidWork(coreStats)
	w.lastErr.Store("")
	if didWork {
		w.compactions.Add(1)
		w.lastCompactUnix.Store(now.Unix())
	}

	w.stateMu.Lock()
	w.backlogDeferCount = 0
	w.backlogDeferSince = time.Time{}
	w.clearBacklogRetryLocked()
	w.hasCleanLatch = false
	if didWork {
		w.lastWriteKickFgBytes = afterFgBytes
		w.noProgressStreak = 0
		w.backoffUntil = time.Time{}
		w.noProgressStreakAtomic.Store(0)
		w.backoffUntilUnix.Store(0)
	} else {
		w.recordAutonomousBackoffLocked(now, beforeFgBytes, afterFgBytes)
	}
	w.stateMu.Unlock()
	return didWork, nil
}

func planHasHiddenPinnedDebt(plan CompactStorageStats) bool {
	return plan.ValueLogGC.SegmentsProtectedRetained > 0 ||
		plan.ValueLogGC.SegmentsProtectedOther > 0 ||
		plan.ValueLogGC.ObservedSourceSegmentsProtected > 0 ||
		plan.LeafGenerationGC.GenerationsRetiring > 0
}

func usageDomainBytes(usages []CompactStorageUsage, name string) int64 {
	for _, u := range usages {
		if u.Name == name && u.Bytes > 0 {
			return u.Bytes
		}
	}
	return 0
}

func coreStorageBytes(stats CompactStorageStats) int64 {
	usages := stats.Before
	if len(usages) == 0 {
		usages = stats.After
	}
	var total int64
	for _, u := range usages {
		switch u.Name {
		case "index", "leaf_vlog", "value_vlog":
			if u.Bytes > 0 {
				total = saturatingAddInt64(total, u.Bytes)
			}
		}
	}
	return total
}

func coreDebtReclaimableBytes(d CompactStorageDebt) int64 {
	var total int64
	if d.ValueLogRewriteBytes > 0 {
		total = saturatingAddInt64(total, d.ValueLogRewriteBytes)
	}
	if d.ValueLogGCBytes > 0 {
		total = saturatingAddInt64(total, d.ValueLogGCBytes)
	}
	if d.LeafPackBytes > 0 {
		total = saturatingAddInt64(total, d.LeafPackBytes)
	}
	if d.LeafGCBytes > 0 {
		total = saturatingAddInt64(total, d.LeafGCBytes)
	}
	return total
}

func compactStoragePhaseUnsupported(phases []treedbdb.CompactStoragePhaseStats, name string) bool {
	for _, p := range phases {
		if p.Name == name && p.Status == CompactStoragePhaseStatusUnsupported {
			return true
		}
	}
	return false
}

func compactStoragePhaseSucceeded(phases []treedbdb.CompactStoragePhaseStats, name string) bool {
	for _, p := range phases {
		if p.Name == name && p.Status == CompactStoragePhaseStatusSucceeded {
			return true
		}
	}
	return false
}

func assessBgStorageDebt(corePlan CompactStorageStats, hookPlan treedbdb.CollectionMaintenancePlan) bgStorageDebtAssessment {
	coreBytes := coreStorageBytes(corePlan)
	totalBytes := coreBytes
	if hookPlan.ColumnAssetsTotalBytes > 0 {
		totalBytes = saturatingAddInt64(totalBytes, hookPlan.ColumnAssetsTotalBytes)
	}

	indexVacuumActionable := corePlan.RemainingDebt.IndexVacuumRequired &&
		runtime.GOOS != "windows" &&
		!compactStoragePhaseUnsupported(corePlan.Phases, "index-vacuum")

	coreReclaimable := coreDebtReclaimableBytes(corePlan.RemainingDebt)
	hookReclaimable := hookPlan.ReclaimableBytes
	if hookReclaimable < 0 {
		hookReclaimable = 0
	}
	reclaimable := saturatingAddInt64(coreReclaimable, hookReclaimable)

	bloatRatio := 1.0
	if totalBytes > 0 && reclaimable > 0 {
		denom := totalBytes - reclaimable
		if denom < 1 {
			denom = 1
		}
		bloatRatio = float64(totalBytes) / float64(denom)
	}

	coreActionable := hasActionableBackgroundStorageDebt(corePlan.RemainingDebt) &&
		(!corePlan.RemainingDebt.IndexVacuumRequired || indexVacuumActionable ||
			corePlan.RemainingDebt.ValueLogRewriteSegments > 0 ||
			corePlan.RemainingDebt.ValueLogRewriteBytes > 0 ||
			corePlan.RemainingDebt.ValueLogGCSegments > 0 ||
			corePlan.RemainingDebt.ValueLogGCBytes > 0 ||
			corePlan.RemainingDebt.LeafPackGenerations > 0 ||
			corePlan.RemainingDebt.LeafPackBytes > 0 ||
			corePlan.RemainingDebt.LeafGCGenerations > 0 ||
			corePlan.RemainingDebt.LeafGCBytes > 0)

	collectionActionable := hookPlan.HasPendingOverlays || hookPlan.StructuralDebt || hookReclaimable > 0

	band := bgStorageBandConverged
	switch {
	case bloatRatio >= defaultBgCompactBand2Ratio || reclaimable >= defaultBgCompactBand2MinBytes || indexVacuumActionable:
		band = bgStorageBandBloated
	case (bloatRatio >= defaultBgCompactBand1Ratio && reclaimable >= defaultBgCompactBand1RatioMinBytes) ||
		reclaimable >= defaultBgCompactBand1MinBytes ||
		hookPlan.StructuralDebt ||
		hookPlan.HasPendingOverlays:
		band = bgStorageBandModerate
	}

	return bgStorageDebtAssessment{
		band:                  band,
		totalBytes:            totalBytes,
		reclaimableBytes:      reclaimable,
		coreReclaimableBytes:  coreReclaimable,
		bloatRatio:            bloatRatio,
		indexVacuumActionable: indexVacuumActionable,
		coreActionable:        coreActionable,
		collectionActionable:  collectionActionable,
	}
}

func bgStorageMaintainStatsInto(out map[string]string, w *bgStorageMaintainWorker) {
	if out == nil || w == nil {
		return
	}
	out["treedb.bg_storage_compact.enabled"] = fmt.Sprintf("%t", w.Enabled())
	out["treedb.bg_storage_compact.interval_ms"] = fmt.Sprintf("%d", w.interval.Milliseconds())
	out["treedb.bg_storage_compact.runs"] = fmt.Sprintf("%d", w.runs.Load())
	out["treedb.bg_storage_compact.compactions"] = fmt.Sprintf("%d", w.compactions.Load())
	out["treedb.bg_storage_compact.bulk_ingest_skips_total"] = fmt.Sprintf("%d", w.bulkIngestSkips.Load())
	out["treedb.bg_storage_compact.last_run_unix"] = fmt.Sprintf("%d", w.lastRunUnix.Load())
	out["treedb.bg_storage_compact.last_compact_unix"] = fmt.Sprintf("%d", w.lastCompactUnix.Load())
	out["treedb.bg_storage_compact.band"] = fmt.Sprintf("%d", w.lastBand.Load())
	out["treedb.bg_storage_compact.no_progress_streak"] = fmt.Sprintf("%d", w.noProgressStreakAtomic.Load())
	out["treedb.bg_storage_compact.backoff_until_unix"] = fmt.Sprintf("%d", w.backoffUntilUnix.Load())
	ratioMilli := w.lastBloatRatioMilli.Load()
	if ratioMilli == 0 {
		ratioMilli = 1000
	}
	out["treedb.bg_storage_compact.last_bloat_ratio_milli"] = fmt.Sprintf("%d", ratioMilli)
	out["treedb.bg_storage_compact.last_reclaimable_bytes"] = fmt.Sprintf("%d", w.lastReclaimableBytes.Load())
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
	if !backgroundIndexVacuumShouldReport(err) ||
		errors.Is(err, ErrClosed) ||
		errors.Is(err, treedbdb.ErrNativeSemanticUnsupported) ||
		errors.Is(err, ErrCompactStorageAuditStale) {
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
