package treedb

import (
	"bytes"
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	treedbdb "github.com/snissn/gomap/TreeDB/db"
)

func TestBackgroundStorageCompactionDefaultOnAndOptOut(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Options{
		Dir:                           dir,
		BackgroundIndexVacuumInterval: -1,
	})
	if err != nil {
		t.Fatalf("Open default: %v", err)
	}
	if !db.bgStorageMaintain.Enabled() {
		_ = db.Close()
		t.Fatal("expected background storage compaction enabled by default for writable DB")
	}
	stats := db.Stats()
	if stats["treedb.bg_storage_compact.enabled"] != "true" {
		_ = db.Close()
		t.Fatalf("expected treedb.bg_storage_compact.enabled=true, got %q", stats["treedb.bg_storage_compact.enabled"])
	}
	if backendStats := db.backend.Stats(); backendStats["treedb.bg_storage_compact.enabled"] != "true" {
		_ = db.Close()
		t.Fatalf("expected backend treedb.bg_storage_compact.enabled=true, got %q", backendStats["treedb.bg_storage_compact.enabled"])
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close default: %v", err)
	}

	// Opt-out via negative interval.
	dbOff, err := Open(Options{
		Dir:                                 t.TempDir(),
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: -1,
	})
	if err != nil {
		t.Fatalf("Open opt-out: %v", err)
	}
	defer func() { _ = dbOff.Close() }()
	if dbOff.bgStorageMaintain.Enabled() {
		t.Fatal("expected background storage compaction disabled when interval < 0")
	}
	if backendStats := dbOff.backend.Stats(); backendStats["treedb.bg_storage_compact.enabled"] != "false" {
		t.Fatalf("expected opt-out backend treedb.bg_storage_compact.enabled=false, got %q", backendStats["treedb.bg_storage_compact.enabled"])
	}

	// ReadOnly automatically disables background storage compaction.
	dbRO, err := Open(Options{
		Dir:      dir,
		ReadOnly: true,
	})
	if err != nil {
		t.Fatalf("Open ReadOnly: %v", err)
	}
	defer func() { _ = dbRO.Close() }()
	if dbRO.bgStorageMaintain.Enabled() {
		t.Fatal("expected background storage compaction disabled for ReadOnly DB")
	}
	if backendStats := dbRO.backend.Stats(); backendStats["treedb.bg_storage_compact.enabled"] != "false" {
		t.Fatalf("expected ReadOnly backend treedb.bg_storage_compact.enabled=false, got %q", backendStats["treedb.bg_storage_compact.enabled"])
	}

	// ProfileBenchUnsafe disables background storage compaction by default.
	benchOpts := OptionsForBenchmark(ProfileBenchUnsafe, t.TempDir())
	if benchOpts.BackgroundStorageCompactionInterval >= 0 {
		t.Fatalf("expected ProfileBenchUnsafe to set BackgroundStorageCompactionInterval < 0, got %v", benchOpts.BackgroundStorageCompactionInterval)
	}
}

func TestBackgroundStorageCompactionHookAndIdempotentCleanNoOp(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	// Settle any initial platform-dependent slack (e.g. Windows chunk_slack)
	// before asserting that an immediately following pass is an idempotent no-op.
	if _, err := db.RunBackgroundStorageCompactionOnce(context.Background()); err != nil {
		t.Fatalf("RunBackgroundStorageCompactionOnce settle: %v", err)
	}
	compacted, err := db.RunBackgroundStorageCompactionOnce(context.Background())
	if err != nil {
		t.Fatalf("RunBackgroundStorageCompactionOnce clean: %v", err)
	}
	if compacted {
		t.Fatal("expected clean DB to skip compaction")
	}

	// Register a higher-layer hook (mirroring CollectionManager) and verify
	// KickBackgroundStorageCompaction invokes it asynchronously.
	var hookCalls atomic.Int32
	unreg := db.backend.RegisterStorageMaintenanceHook("test-hook", func(ctx context.Context) (bool, error) {
		hookCalls.Add(1)
		return true, nil
	})
	defer unreg()

	db.KickBackgroundStorageCompaction()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if hookCalls.Load() > 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if hookCalls.Load() == 0 {
		t.Fatal("expected KickBackgroundStorageCompaction to invoke registered storage maintenance hook")
	}
	stats := db.Stats()
	if stats["treedb.bg_storage_compact.compactions"] == "0" {
		t.Fatalf("expected compactions > 0 after hook acted, got %+v", stats)
	}

	// Unregistering stops future invocations.
	unreg()
	before := hookCalls.Load()
	if _, err := db.RunBackgroundStorageCompactionOnce(context.Background()); err != nil {
		t.Fatalf("RunBackgroundStorageCompactionOnce after unreg: %v", err)
	}
	if hookCalls.Load() != before {
		t.Fatalf("expected unregistered hook not to run again (before=%d after=%d)", before, hookCalls.Load())
	}
}

func TestBackgroundStorageCompactionCloseCancelsInFlightHook(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	started := make(chan struct{})
	canceled := make(chan struct{})
	unreg := db.backend.RegisterStorageMaintenanceHook("blocking-hook", func(ctx context.Context) (bool, error) {
		select {
		case <-started:
		default:
			close(started)
		}
		<-ctx.Done()
		select {
		case <-canceled:
		default:
			close(canceled)
		}
		return false, ctx.Err()
	})
	defer unreg()

	db.KickBackgroundStorageCompaction()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("blocking hook did not start in time")
	}

	closeDone := make(chan error, 1)
	go func() {
		closeDone <- db.Close()
	}()

	select {
	case <-canceled:
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not cancel in-flight background storage compaction hook")
	}
	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("Close: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Close hung waiting on background storage compaction worker")
	}
}

func TestBackgroundStorageCompactionReclaimsCoreStorageDebt(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	// Create value-log churn across multiple checkpoints so CompactStoragePlan reports debt.
	val := bytes.Repeat([]byte("a"), 16*1024)
	for round := 0; round < 3; round++ {
		for i := 0; i < 40; i++ {
			k := []byte(fmt.Sprintf("k-%03d", i))
			if err := db.Set(k, val); err != nil {
				t.Fatalf("Set: %v", err)
			}
		}
		if err := db.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint %d: %v", round, err)
		}
	}
	for i := 0; i < 38; i++ {
		if err := db.Delete([]byte(fmt.Sprintf("k-%03d", i))); err != nil {
			t.Fatalf("Delete: %v", err)
		}
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint delete: %v", err)
	}

	if _, err := db.RunBackgroundStorageCompactionOnce(context.Background()); err != nil {
		t.Fatalf("RunBackgroundStorageCompactionOnce: %v", err)
	}
	// Verify surviving keys remain intact after background compaction.
	for i := 38; i < 40; i++ {
		got, err := db.Get([]byte(fmt.Sprintf("k-%03d", i)))
		if err != nil || !bytes.Equal(got, val) {
			t.Fatalf("Get surviving key k-%03d: len=%d err=%v", i, len(got), err)
		}
	}
}

func TestCompactStorageDidWork(t *testing.T) {
	if compactStorageDidWork(CompactStorageStats{}) {
		t.Fatal("empty CompactStorageStats must not report work")
	}
	if compactStorageDidWork(CompactStorageStats{
		Phases: []CompactStoragePhaseStats{
			{Name: "value-log-rewrite", Status: CompactStoragePhaseStatusNotRequired},
			{Name: "index-vacuum", Status: CompactStoragePhaseStatusUnsupported},
		},
	}) {
		t.Fatal("unsupported/not-required phases must not report compaction work")
	}
	if !compactStorageDidWork(CompactStorageStats{
		Phases: []CompactStoragePhaseStats{
			{Name: "value-log-gc", Status: CompactStoragePhaseStatusSucceeded},
		},
	}) {
		t.Fatal("succeeded phase must report compaction work")
	}
	if !compactStorageDidWork(CompactStorageStats{ZeroByteValueLogFilesDeleted: 1}) {
		t.Fatal("deleted zero-byte value-log files must report compaction work")
	}
	if !compactStorageDidWork(CompactStorageStats{
		ValueLogGC: treedbdb.ValueLogGCStats{SegmentsDeleted: 1},
		Phases: []CompactStoragePhaseStats{
			{Name: "value-log-gc"},
			{Name: "index-vacuum", Status: CompactStoragePhaseStatusUnsupported},
		},
	}) {
		t.Fatal("value-log GC deleting segments must report compaction work even when index vacuum is unsupported")
	}
	if !compactStorageDidWork(CompactStorageStats{
		ValueLogRewrite: treedbdb.ValueLogRewriteStats{RecordsCopied: 4},
	}) {
		t.Fatal("value-log rewrite copying records must report compaction work")
	}
	if !compactStorageDidWork(CompactStorageStats{
		LeafGenerationGC: treedbdb.LeafGenerationGCStats{FilesDeleted: 1},
	}) {
		t.Fatal("leaf-generation GC deleting files must report compaction work")
	}
	if !compactStorageDidWork(CompactStorageStats{
		SystemMetadataGC: treedbdb.SystemMetadataGCStats{OpsCommitted: 1},
	}) {
		t.Fatal("system-metadata GC committing ops must report compaction work")
	}
	if compactStorageDidWork(CompactStorageStats{
		LeafGenerationPacks: []treedbdb.LeafGenerationPackRunOnceStats{
			{Ran: false, SkipReason: "below_threshold"},
		},
	}) {
		t.Fatal("skipped leaf-generation pack must not report compaction work")
	}
	if !compactStorageDidWork(CompactStorageStats{
		LeafGenerationPacks: []treedbdb.LeafGenerationPackRunOnceStats{
			{Ran: true},
		},
	}) {
		t.Fatal("executed leaf-generation pack must report compaction work")
	}
}

func makeMockStoragePlan(totalBytes, reclaimableBytes int64) CompactStorageStats {
	return CompactStorageStats{
		Before: []CompactStorageUsage{
			{Name: "index", Bytes: totalBytes / 3},
			{Name: "leaf_vlog", Bytes: totalBytes / 3},
			{Name: "value_vlog", Bytes: totalBytes - 2*(totalBytes/3)},
		},
		RemainingDebt: CompactStorageDebt{
			LeafGCGenerations: 1,
			LeafGCBytes:       reclaimableBytes,
		},
	}
}

func TestBackgroundStorageCompaction_ZeroWorkFixedPointAcross53IdleTicks(t *testing.T) {
	// Also verify edge cases of assessBgStorageDebt (empty DB and D >= P).
	emptyAssess := assessBgStorageDebt(CompactStorageStats{}, treedbdb.CollectionMaintenancePlan{})
	if emptyAssess.band != bgStorageBandConverged || emptyAssess.bloatRatio != 1.0 {
		t.Fatalf("empty DB assessment: got band=%d ratio=%v, want band=0 ratio=1.0", emptyAssess.band, emptyAssess.bloatRatio)
	}
	overAssess := assessBgStorageDebt(makeMockStoragePlan(10<<20, 12<<20), treedbdb.CollectionMaintenancePlan{})
	if overAssess.band != bgStorageBandBloated || overAssess.bloatRatio < defaultBgCompactBand2Ratio {
		t.Fatalf("D >= P assessment: got band=%d ratio=%v, want band=2", overAssess.band, overAssess.bloatRatio)
	}

	dir := t.TempDir()
	db, err := Open(Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	now := time.Unix(1_700_000_000, 0)
	var planCalls atomic.Int32
	var compactCalls atomic.Int32

	w := &db.bgStorageMaintain
	w.nowFn = func() time.Time { return now }
	w.planCoreFn = func(ctx context.Context, _ *DB, opts CompactStorageOptions) (CompactStorageStats, error) {
		planCalls.Add(1)
		// 100 MiB total, 1 MiB reclaimable (~1.01x, < 16 MiB) => Band 0 Converged.
		return makeMockStoragePlan(100<<20, 1<<20), nil
	}
	w.compactCoreFn = func(ctx context.Context, _ *DB, opts CompactStorageOptions) (CompactStorageStats, error) {
		compactCalls.Add(1)
		return CompactStorageStats{}, nil
	}

	for tick := 0; tick < 53; tick++ {
		now = now.Add(10 * time.Minute)
		compacted, err := w.runOnceMode(context.Background(), db, true)
		if err != nil {
			t.Fatalf("tick %d: %v", tick, err)
		}
		if compacted {
			t.Fatalf("tick %d: converged DB must not report compaction", tick)
		}
	}

	if got := planCalls.Load(); got != 1 {
		t.Fatalf("expected exactly 1 plan call across 53 idle ticks (0-I/O dirty gate), got %d", got)
	}
	if got := compactCalls.Load(); got != 0 {
		t.Fatalf("expected 0 compact calls across 53 idle ticks, got %d", got)
	}
	stats := db.Stats()
	if stats["treedb.bg_storage_compact.compactions"] != "0" {
		t.Fatalf("expected compactions=0, got %q", stats["treedb.bg_storage_compact.compactions"])
	}
	if stats["treedb.bg_storage_compact.band"] != "0" {
		t.Fatalf("expected band=0, got %q", stats["treedb.bg_storage_compact.band"])
	}
}

func TestBackgroundStorageCompaction_Band1QuickVsBand2Full(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	now := time.Unix(1_700_000_000, 0)
	var currentPlan CompactStorageStats
	var lastMode CompactStorageMode

	w := &db.bgStorageMaintain
	w.nowFn = func() time.Time { return now }
	w.planCoreFn = func(ctx context.Context, _ *DB, opts CompactStorageOptions) (CompactStorageStats, error) {
		return currentPlan, nil
	}
	w.compactCoreFn = func(ctx context.Context, _ *DB, opts CompactStorageOptions) (CompactStorageStats, error) {
		lastMode = opts.Mode
		return CompactStorageStats{
			LeafGenerationGC: treedbdb.LeafGenerationGCStats{
				GenerationsDeleted: 1,
				BytesDeleted:       currentPlan.RemainingDebt.LeafGCBytes,
			},
		}, nil
	}

	// Band 1 (Moderate): 100 MiB total, 12 MiB reclaimable (1.136x) -> Quick.
	currentPlan = makeMockStoragePlan(100<<20, 12<<20)
	compacted, err := w.runOnceMode(context.Background(), db, true)
	if err != nil || !compacted {
		t.Fatalf("Band 1 pass: compacted=%v err=%v", compacted, err)
	}
	if lastMode != CompactStorageQuick {
		t.Fatalf("Band 1 mode: got %q, want %q", lastMode, CompactStorageQuick)
	}
	if got := db.Stats()["treedb.bg_storage_compact.band"]; got != "1" {
		t.Fatalf("expected band=1, got %q", got)
	}

	// Band 2 (Bloated by ratio): 817 MiB total, 223 MiB reclaimable (1.375x) -> Full.
	now = now.Add(10 * time.Minute)
	currentPlan = makeMockStoragePlan(817<<20, 223<<20)
	compacted, err = w.runOnceMode(context.Background(), db, true)
	if err != nil || !compacted {
		t.Fatalf("Band 2 ratio pass: compacted=%v err=%v", compacted, err)
	}
	if lastMode != CompactStorageFull {
		t.Fatalf("Band 2 ratio mode: got %q, want %q", lastMode, CompactStorageFull)
	}
	if got := db.Stats()["treedb.bg_storage_compact.band"]; got != "2" {
		t.Fatalf("expected band=2, got %q", got)
	}

	// Band 2 (Bloated by absolute bytes): 2000 MiB total, 130 MiB reclaimable (1.069x, >= 128 MiB) -> Full.
	now = now.Add(10 * time.Minute)
	currentPlan = makeMockStoragePlan(2000<<20, 130<<20)
	compacted, err = w.runOnceMode(context.Background(), db, true)
	if err != nil || !compacted {
		t.Fatalf("Band 2 bytes pass: compacted=%v err=%v", compacted, err)
	}
	if lastMode != CompactStorageFull {
		t.Fatalf("Band 2 bytes mode: got %q, want %q", lastMode, CompactStorageFull)
	}
}

func TestBackgroundStorageCompaction_ContinuousWriteBacklogMaxDeferralBypass(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	now := time.Unix(1_700_000_000, 0)
	var currentPlan CompactStorageStats
	var compactCalls atomic.Int32
	var lastMode CompactStorageMode

	w := &db.bgStorageMaintain
	w.nowFn = func() time.Time { return now }
	w.maxBacklogDeferrals = 3
	w.maxBacklogDeferAge = 2 * time.Minute
	w.queueBacklogFn = func(_ *DB) int64 { return 64 << 10 } // continuous backlog > 0
	w.planCoreFn = func(ctx context.Context, _ *DB, opts CompactStorageOptions) (CompactStorageStats, error) {
		return currentPlan, nil
	}
	w.compactCoreFn = func(ctx context.Context, _ *DB, opts CompactStorageOptions) (CompactStorageStats, error) {
		compactCalls.Add(1)
		lastMode = opts.Mode
		return CompactStorageStats{
			LeafGenerationGC: treedbdb.LeafGenerationGCStats{
				GenerationsDeleted: 1,
				BytesDeleted:       currentPlan.RemainingDebt.LeafGCBytes,
			},
		}, nil
	}

	// Band 1 (Moderate): must defer politely even past deferral ceiling.
	currentPlan = makeMockStoragePlan(100<<20, 12<<20)
	for i := 0; i < 5; i++ {
		now = now.Add(time.Minute)
		compacted, err := w.runOnceMode(context.Background(), db, true)
		if err != nil || compacted {
			t.Fatalf("Band 1 under backlog tick %d: compacted=%v err=%v", i, compacted, err)
		}
	}
	if got := compactCalls.Load(); got != 0 {
		t.Fatalf("expected Band 1 to stay polite under continuous backlog, got %d compactions", got)
	}

	// Reset deferral state and switch to Band 2 (Bloated): first 3 ticks defer,
	// 4th tick bypasses backlog deferral and runs CompactStorageFull.
	w.stateMu.Lock()
	w.backlogDeferCount = 0
	w.backlogDeferSince = time.Time{}
	w.stateMu.Unlock()

	currentPlan = makeMockStoragePlan(817<<20, 223<<20)
	for i := 0; i < 3; i++ {
		now = now.Add(10 * time.Second)
		compacted, err := w.runOnceMode(context.Background(), db, true)
		if err != nil || compacted {
			t.Fatalf("Band 2 initial deferral %d: compacted=%v err=%v", i, compacted, err)
		}
	}
	if got := compactCalls.Load(); got != 0 {
		t.Fatalf("expected Band 2 to defer before ceiling, got %d compactions", got)
	}

	now = now.Add(10 * time.Second)
	compacted, err := w.runOnceMode(context.Background(), db, true)
	if err != nil || !compacted {
		t.Fatalf("Band 2 forced admission: compacted=%v err=%v", compacted, err)
	}
	if got := compactCalls.Load(); got != 1 || lastMode != CompactStorageFull {
		t.Fatalf("expected 1 CompactStorageFull forced pass, got calls=%d mode=%q", got, lastMode)
	}
}

func TestBackgroundStorageCompaction_DebouncedWriteVolumeKick(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	kicked := make(chan struct{}, 1)
	w := &db.bgStorageMaintain
	w.stateMu.Lock()
	w.writeKickThresholdBytes = 1024
	w.writeQuietWindow = 40 * time.Millisecond
	w.planCoreFn = func(ctx context.Context, _ *DB, opts CompactStorageOptions) (CompactStorageStats, error) {
		select {
		case kicked <- struct{}{}:
		default:
		}
		return makeMockStoragePlan(100<<20, 0), nil
	}
	w.stateMu.Unlock()

	// Write a burst exceeding 1024 bytes and checkpoint so published write bytes advance.
	val := bytes.Repeat([]byte("w"), 4096)
	for i := 0; i < 8; i++ {
		if err := db.Set([]byte(fmt.Sprintf("kick-%02d", i)), val); err != nil {
			t.Fatalf("Set: %v", err)
		}
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	select {
	case <-kicked:
	case <-time.After(3 * time.Second):
		t.Fatal("expected debounced write-volume kick to trigger after quiet window")
	}
}

func TestBackgroundStorageCompaction_IrreducibleDebtExponentialBackoff(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	now := time.Unix(1_700_000_000, 0)
	var planCalls atomic.Int32
	var compactCalls atomic.Int32
	reclaimSucceeds := false

	w := &db.bgStorageMaintain
	w.nowFn = func() time.Time { return now }
	w.planCoreFn = func(ctx context.Context, _ *DB, opts CompactStorageOptions) (CompactStorageStats, error) {
		planCalls.Add(1)
		return makeMockStoragePlan(800<<20, 200<<20), nil
	}
	w.compactCoreFn = func(ctx context.Context, _ *DB, opts CompactStorageOptions) (CompactStorageStats, error) {
		compactCalls.Add(1)
		if !reclaimSucceeds {
			// Simulate pinned snapshot/iterator: 0 work done, full debt remains.
			return CompactStorageStats{
				RemainingDebt: CompactStorageDebt{
					LeafGCGenerations: 1,
					LeafGCBytes:       200 << 20,
				},
			}, nil
		}
		return CompactStorageStats{
			LeafGenerationGC: treedbdb.LeafGenerationGCStats{
				GenerationsDeleted: 1,
				BytesDeleted:       200 << 20,
			},
		}, nil
	}

	// Pass 1 at t=0 -> no progress -> streak=1, backoff=10m (until t+10m).
	compacted, err := w.runOnceMode(context.Background(), db, true)
	if err != nil || compacted {
		t.Fatalf("pass 1: compacted=%v err=%v", compacted, err)
	}
	if compactCalls.Load() != 1 || w.compactions.Load() != 0 {
		t.Fatalf("pass 1: expected compactCalls=1 compactions=0, got calls=%d compactions=%d", compactCalls.Load(), w.compactions.Load())
	}
	if w.noProgressStreakAtomic.Load() != 1 || w.backoffUntilUnix.Load() != now.Add(10*time.Minute).Unix() {
		t.Fatalf("pass 1 backoff mismatch: streak=%d until=%d", w.noProgressStreakAtomic.Load(), w.backoffUntilUnix.Load())
	}

	// Tick at t+5m -> suppressed by 10m backoff (0 plans, 0 compactions).
	now = now.Add(5 * time.Minute)
	_, _ = w.runOnceMode(context.Background(), db, true)
	if planCalls.Load() != 1 || compactCalls.Load() != 1 {
		t.Fatalf("t+5m should be suppressed by backoff: plans=%d compacts=%d", planCalls.Load(), compactCalls.Load())
	}

	// Tick at t+10m -> backoff expired -> pass 2 fails -> streak=2, backoff=20m (until t+30m).
	now = now.Add(5 * time.Minute)
	_, _ = w.runOnceMode(context.Background(), db, true)
	if compactCalls.Load() != 2 || w.noProgressStreakAtomic.Load() != 2 || w.backoffUntilUnix.Load() != now.Add(20*time.Minute).Unix() {
		t.Fatalf("pass 2 backoff mismatch: calls=%d streak=%d until=%d", compactCalls.Load(), w.noProgressStreakAtomic.Load(), w.backoffUntilUnix.Load())
	}

	// Tick at t+25m -> suppressed by 20m backoff.
	now = now.Add(15 * time.Minute)
	_, _ = w.runOnceMode(context.Background(), db, true)
	if compactCalls.Load() != 2 {
		t.Fatalf("t+25m should be suppressed by 20m backoff: calls=%d", compactCalls.Load())
	}

	// Tick at t+30m -> pass 3 fails -> streak=3, backoff=40m.
	now = now.Add(5 * time.Minute)
	_, _ = w.runOnceMode(context.Background(), db, true)
	if compactCalls.Load() != 3 || w.noProgressStreakAtomic.Load() != 3 || w.backoffUntilUnix.Load() != now.Add(40*time.Minute).Unix() {
		t.Fatalf("pass 3 backoff mismatch: calls=%d streak=%d until=%d", compactCalls.Load(), w.noProgressStreakAtomic.Load(), w.backoffUntilUnix.Load())
	}

	// Tick at t+70m -> pin released, reclaim succeeds -> compactions=1, streak=0, backoff cleared.
	now = now.Add(40 * time.Minute)
	reclaimSucceeds = true
	compacted, err = w.runOnceMode(context.Background(), db, true)
	if err != nil || !compacted {
		t.Fatalf("pass 4 recovery: compacted=%v err=%v", compacted, err)
	}
	if w.compactions.Load() != 1 || w.noProgressStreakAtomic.Load() != 0 || w.backoffUntilUnix.Load() != 0 {
		t.Fatalf("recovery state mismatch: compactions=%d streak=%d until=%d", w.compactions.Load(), w.noProgressStreakAtomic.Load(), w.backoffUntilUnix.Load())
	}
}

func TestBackgroundStorageCompaction_CoordinatorHookSingleExecutor(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	var hookPlanCalls atomic.Int32
	var hookRunCalls atomic.Int32
	var coreCompactCalls atomic.Int32
	hookHasOverlay := true
	hookDidWork := true

	unreg := db.backend.RegisterStorageMaintenanceCoordinatorHook("test-coord", treedbdb.StorageMaintenanceCoordinatorHook{
		HasDirtyState: func() bool { return hookHasOverlay },
		PlanCollectionMaintenance: func(ctx context.Context) (treedbdb.CollectionMaintenancePlan, error) {
			hookPlanCalls.Add(1)
			return treedbdb.CollectionMaintenancePlan{
				HasPendingOverlays: hookHasOverlay,
				StructuralDebt:     hookHasOverlay,
			}, nil
		},
		RunCollectionMaintenance: func(ctx context.Context) (bool, error) {
			hookRunCalls.Add(1)
			return hookDidWork, nil
		},
	})
	defer unreg()

	w := &db.bgStorageMaintain
	w.planCoreFn = func(ctx context.Context, _ *DB, opts CompactStorageOptions) (CompactStorageStats, error) {
		return makeMockStoragePlan(100<<20, 0), nil
	}
	w.compactCoreFn = func(ctx context.Context, _ *DB, opts CompactStorageOptions) (CompactStorageStats, error) {
		coreCompactCalls.Add(1)
		return CompactStorageStats{}, nil
	}

	// Pass 1: collection has overlay work and returns didWork=true -> outer
	// controller runs collection hook AND single core CompactStorage pass.
	compacted, err := w.runOnceMode(context.Background(), db, true)
	if err != nil || !compacted {
		t.Fatalf("coord pass 1: compacted=%v err=%v", compacted, err)
	}
	if hookPlanCalls.Load() != 1 || hookRunCalls.Load() != 1 || coreCompactCalls.Load() != 1 {
		t.Fatalf("expected 1 plan, 1 hook run, 1 core compact; got plan=%d hook=%d core=%d",
			hookPlanCalls.Load(), hookRunCalls.Load(), coreCompactCalls.Load())
	}
	if w.compactions.Load() != 1 {
		t.Fatalf("expected compactions=1, got %d", w.compactions.Load())
	}

	// Pass 2: collection returns didWork=false and core returns 0 work ->
	// compactions MUST NOT increment!
	hookDidWork = false
	compacted, err = w.runOnceMode(context.Background(), db, true)
	if err != nil || compacted {
		t.Fatalf("coord pass 2 (0 work): compacted=%v err=%v", compacted, err)
	}
	if w.compactions.Load() != 1 {
		t.Fatalf("expected compactions to remain 1 on 0-work pass, got %d", w.compactions.Load())
	}
}

func TestBackgroundStorageCompaction_DebounceCoalescingAndMaxWaitCap(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	kicked := make(chan time.Time, 8)
	w := &db.bgStorageMaintain
	w.stateMu.Lock()
	w.writeKickThresholdBytes = 1024
	w.writeQuietWindow = 120 * time.Millisecond
	w.writeKickMaxWait = 250 * time.Millisecond
	w.planCoreFn = func(ctx context.Context, _ *DB, opts CompactStorageOptions) (CompactStorageStats, error) {
		select {
		case kicked <- time.Now():
		default:
		}
		return makeMockStoragePlan(100<<20, 0), nil
	}
	w.stateMu.Unlock()

	// Continuously write every 40ms (< 120ms quiet window) for up to 1s.
	// Without the max-wait cap, each write would postpone the debounce forever;
	// with writeKickMaxWait=250ms, the kick must still fire promptly.
	start := time.Now()
	val := bytes.Repeat([]byte("c"), 4096)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 15; i++ {
			select {
			case <-kicked:
				// Re-send so outer select observes it.
				kicked <- time.Now()
				return
			default:
			}
			_ = db.Set([]byte(fmt.Sprintf("periodic-%02d", i)), val)
			_ = db.Checkpoint()
			time.Sleep(40 * time.Millisecond)
		}
	}()

	select {
	case firedAt := <-kicked:
		if elapsed := firedAt.Sub(start); elapsed > 2*time.Second {
			t.Fatalf("debounce max-wait cap fired too late: %v", elapsed)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("periodic writes (< quietWindow) starved debounced write-volume kick")
	}
	<-done
}

func TestBackgroundStorageCompaction_CleanLatchInvalidatedByLateCoordinatorRegistration(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	var planCalls atomic.Int32
	w := &db.bgStorageMaintain
	w.stateMu.Lock()
	w.planCoreFn = func(ctx context.Context, _ *DB, opts CompactStorageOptions) (CompactStorageStats, error) {
		planCalls.Add(1)
		return makeMockStoragePlan(100<<20, 0), nil
	}
	w.stateMu.Unlock()

	// Tick 1 latches clean; tick 2 hits 0-I/O dirty gate (still 1 plan call).
	if _, err := w.runOnceMode(context.Background(), db, true); err != nil {
		t.Fatalf("tick 1: %v", err)
	}
	if _, err := w.runOnceMode(context.Background(), db, true); err != nil {
		t.Fatalf("tick 2: %v", err)
	}
	if got := planCalls.Load(); got != 1 {
		t.Fatalf("expected 1 plan call before late registration, got %d", got)
	}

	// Late registration of a coordinator hook must bump coordinatorEpoch and
	// invalidate the clean latch even with zero commits/flushes.
	var coordPlanCalls atomic.Int32
	unreg := db.backend.RegisterStorageMaintenanceCoordinatorHook("late-mgr", treedbdb.StorageMaintenanceCoordinatorHook{
		PlanCollectionMaintenance: func(ctx context.Context) (treedbdb.CollectionMaintenancePlan, error) {
			coordPlanCalls.Add(1)
			return treedbdb.CollectionMaintenancePlan{}, nil
		},
	})
	defer unreg()

	if _, err := w.runOnceMode(context.Background(), db, true); err != nil {
		t.Fatalf("tick 3 after late registration: %v", err)
	}
	if got := coordPlanCalls.Load(); got != 1 {
		t.Fatalf("expected late coordinator hook to be planned after registration, got %d calls", got)
	}
	if got := planCalls.Load(); got != 2 {
		t.Fatalf("expected clean latch invalidation to run core plan again, got %d calls", got)
	}
}

func TestBackgroundStorageCompaction_StructuralNoProgressAndIndependentCoreBackoff(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	now := time.Unix(1_700_000_000, 0)
	hookDidWork := false
	coreDebt := int64(0)

	unreg := db.backend.RegisterStorageMaintenanceCoordinatorHook("struct-test", treedbdb.StorageMaintenanceCoordinatorHook{
		PlanCollectionMaintenance: func(ctx context.Context) (treedbdb.CollectionMaintenancePlan, error) {
			return treedbdb.CollectionMaintenancePlan{
				HasPendingOverlays: true,
				StructuralDebt:     true,
			}, nil
		},
		RunCollectionMaintenance: func(ctx context.Context) (bool, error) {
			return hookDidWork, nil
		},
	})
	defer unreg()

	w := &db.bgStorageMaintain
	w.stateMu.Lock()
	w.nowFn = func() time.Time { return now }
	w.planCoreFn = func(ctx context.Context, _ *DB, opts CompactStorageOptions) (CompactStorageStats, error) {
		return makeMockStoragePlan(800<<20, coreDebt), nil
	}
	w.compactCoreFn = func(ctx context.Context, _ *DB, opts CompactStorageOptions) (CompactStorageStats, error) {
		// Core makes zero progress (pinned debt remains).
		return CompactStorageStats{
			RemainingDebt: CompactStorageDebt{
				LeafGCGenerations: 1,
				LeafGCBytes:       coreDebt,
			},
		}, nil
	}
	w.stateMu.Unlock()

	// Case 1: Structural-only debt with hookDidWork=false must arm backoff (no spin).
	if _, err := w.runOnceMode(context.Background(), db, true); err != nil {
		t.Fatalf("structural no-progress: %v", err)
	}
	if w.noProgressStreakAtomic.Load() != 1 || w.backoffUntilUnix.Load() == 0 {
		t.Fatalf("expected structural no-progress to arm backoff, got streak=%d until=%d",
			w.noProgressStreakAtomic.Load(), w.backoffUntilUnix.Load())
	}

	// Case 2: Folding an overlay (hookDidWork=true) must NOT clear backoff when
	// unrelated core debt (200 MiB) made zero progress!
	now = now.Add(15 * time.Minute)
	hookDidWork = true
	coreDebt = 200 << 20
	if _, err := w.runOnceMode(context.Background(), db, true); err != nil {
		t.Fatalf("overlay work with pinned core debt: %v", err)
	}
	if w.noProgressStreakAtomic.Load() != 2 || w.backoffUntilUnix.Load() != now.Add(20*time.Minute).Unix() {
		t.Fatalf("expected pinned core debt to advance backoff despite overlay work, got streak=%d until=%d",
			w.noProgressStreakAtomic.Load(), w.backoffUntilUnix.Load())
	}
}

func TestBackgroundStorageCompaction_E2E_COWIndexVacuumUnsupportedNoSpin(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Options{
		Dir:                                 dir,
		MemtableMode:                        "cow_btree",
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("Open cow_btree: %v", err)
	}
	defer func() { _ = db.Close() }()

	// Write and checkpoint real data, then verify CompactStoragePlan marks
	// index-vacuum as Unsupported (or NotRequired), never Planned, and autonomous
	// ticks converge to 0 compactions across idle ticks.
	val := bytes.Repeat([]byte("v"), 4096)
	for i := 0; i < 32; i++ {
		if err := db.Set([]byte(fmt.Sprintf("cow-%03d", i)), val); err != nil {
			t.Fatalf("Set: %v", err)
		}
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	plan, err := db.CompactStoragePlan(context.Background(), CompactStorageOptions{Mode: CompactStorageDefault})
	if err != nil {
		t.Fatalf("CompactStoragePlan: %v", err)
	}
	for _, ph := range plan.Phases {
		if ph.Name == "index-vacuum" && ph.Status == CompactStoragePhaseStatusPlanned {
			t.Fatalf("cow_btree CompactStoragePlan must not mark index-vacuum as Planned: %+v", ph)
		}
	}

	// Run 5 autonomous idle ticks: must converge cleanly with 0 spin.
	for i := 0; i < 5; i++ {
		compacted, err := db.bgStorageMaintain.runOnceMode(context.Background(), db, true)
		if err != nil {
			t.Fatalf("tick %d: %v", i, err)
		}
		if i > 0 && compacted {
			t.Fatalf("tick %d: cow_btree idle DB must not spin", i)
		}
	}
}

func TestBackgroundStorageCompactionDefersDuringBulkIngestAndResumesOnRelease(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	var planCalls atomic.Int32
	var compactCalls atomic.Int32
	compactDone := make(chan struct{}, 4)

	w := &db.bgStorageMaintain
	w.stateMu.Lock()
	w.writeKickThresholdBytes = 1024
	w.writeQuietWindow = 10 * time.Millisecond
	w.writeKickMaxWait = 20 * time.Millisecond
	w.planCoreFn = func(ctx context.Context, _ *DB, opts CompactStorageOptions) (CompactStorageStats, error) {
		planCalls.Add(1)
		return makeMockStoragePlan(100<<20, 40<<20), nil
	}
	w.compactCoreFn = func(ctx context.Context, _ *DB, opts CompactStorageOptions) (CompactStorageStats, error) {
		compactCalls.Add(1)
		select {
		case compactDone <- struct{}{}:
		default:
		}
		return CompactStorageStats{
			ValueLogGC: treedbdb.ValueLogGCStats{SegmentsDeleted: 1, BytesDeleted: 40 << 20},
		}, nil
	}
	w.stateMu.Unlock()

	releaseOuter := db.backend.BeginBulkIngest()
	releaseInner := db.backend.BeginBulkIngest()

	// Releasing inner scope leaves outer scope active; maintenance must stay deferred.
	releaseInner()
	releaseInner() // idempotent
	if !db.backend.BulkIngestActive() {
		t.Fatal("expected BulkIngestActive=true while outer scope is held")
	}

	// Autonomous ticks and write kicks must defer without planning or compacting.
	compacted, err := w.runOnceMode(context.Background(), db, true)
	if err != nil {
		t.Fatalf("autonomous runOnceMode during bulk ingest: %v", err)
	}
	if compacted {
		t.Fatal("expected autonomous runOnceMode to defer during bulk ingest")
	}
	if got := planCalls.Load(); got != 0 {
		t.Fatalf("expected 0 plan calls during bulk ingest, got %d", got)
	}
	if got := compactCalls.Load(); got != 0 {
		t.Fatalf("expected 0 compact calls during bulk ingest, got %d", got)
	}
	if got := db.Stats()["treedb.bg_storage_compact.bulk_ingest_skips_total"]; got != "1" {
		t.Fatalf("expected bulk_ingest_skips_total=1, got %q", got)
	}

	// Foreground write volume exceeding writeKickThresholdBytes must also defer
	// rather than firing maintenance while bulk ingest is active.
	w.noteWriteActivity(64<<10, true, db.backend)
	time.Sleep(50 * time.Millisecond)
	if got := planCalls.Load(); got != 0 || compactCalls.Load() != 0 {
		t.Fatalf("expected write kick deferred during bulk ingest, got plans=%d compacts=%d", planCalls.Load(), compactCalls.Load())
	}

	// Explicit/synchronous RunBackgroundStorageCompactionOnce remains unaffected
	// (matching forced VacuumIndexOnline behavior).
	compacted, err = db.RunBackgroundStorageCompactionOnce(context.Background())
	if err != nil {
		t.Fatalf("explicit RunBackgroundStorageCompactionOnce during bulk ingest: %v", err)
	}
	if !compacted {
		t.Fatal("expected explicit RunBackgroundStorageCompactionOnce to run during bulk ingest")
	}
	// Drain the channel signal from the explicit run.
	<-compactDone
	beforeReleaseCompacts := compactCalls.Load()

	// Record another deferred autonomous attempt so releasing the final scope
	// triggers an automatic follow-up kick without waiting for the 1h ticker.
	if _, err := w.runOnceMode(context.Background(), db, true); err != nil {
		t.Fatalf("second autonomous runOnceMode during bulk ingest: %v", err)
	}
	if compactCalls.Load() != beforeReleaseCompacts {
		t.Fatalf("expected no autonomous compact while outer scope still held")
	}

	releaseOuter()
	if db.backend.BulkIngestActive() {
		t.Fatal("expected BulkIngestActive=false after releasing outer scope")
	}

	select {
	case <-compactDone:
	case <-time.After(5 * time.Second):
		t.Fatalf("expected deferred background storage maintenance to resume promptly after bulk ingest ended (plans=%d compacts=%d)",
			planCalls.Load(), compactCalls.Load())
	}
	if got := compactCalls.Load(); got <= beforeReleaseCompacts {
		t.Fatalf("expected compact calls to advance after bulk ingest release, before=%d after=%d", beforeReleaseCompacts, got)
	}
}

func TestBackgroundStorageCompactionWaitIdleFencesInFlightMaintenanceAndRespectsCtx(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	started := make(chan struct{})
	releaseMaint := make(chan struct{})
	var runs atomic.Int32

	unreg := db.backend.RegisterStorageMaintenanceHook("fence-test-hook", func(ctx context.Context) (bool, error) {
		if runs.Add(1) == 1 {
			close(started)
			// Verify re-entrant WaitBackgroundStorageMaintenanceIdle inside the
			// maintenance hook context returns immediately without deadlocking.
			if err := db.backend.WaitBackgroundStorageMaintenanceIdle(ctx); err != nil {
				return false, fmt.Errorf("re-entrant WaitBackgroundStorageMaintenanceIdle failed: %w", err)
			}
			select {
			case <-releaseMaint:
			case <-ctx.Done():
				return false, ctx.Err()
			}
		}
		return true, nil
	})
	defer unreg()

	db.KickBackgroundStorageCompaction()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("in-flight maintenance hook did not start in time")
	}

	// Begin bulk ingest while maintenance is already mid-flight.
	releaseBulk := db.backend.BeginBulkIngest()
	defer releaseBulk()

	// WaitBackgroundStorageMaintenanceIdle must honor ctx cancellation.
	shortCtx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	if err := db.backend.WaitBackgroundStorageMaintenanceIdle(shortCtx); err == nil {
		t.Fatal("expected WaitBackgroundStorageMaintenanceIdle to fail with deadline exceeded while maintenance is in-flight")
	}

	// WaitBackgroundStorageMaintenanceIdle must block until in-flight cycle finishes.
	waitDone := make(chan error, 1)
	go func() {
		waitDone <- db.backend.WaitBackgroundStorageMaintenanceIdle(context.Background())
	}()

	select {
	case err := <-waitDone:
		t.Fatalf("WaitBackgroundStorageMaintenanceIdle returned prematurely while maintenance was in-flight: %v", err)
	case <-time.After(40 * time.Millisecond):
	}

	// Queue an extra kick before releasing maintenance; after release, BulkIngestActive
	// must keep the second cycle from running.
	db.KickBackgroundStorageCompaction()
	close(releaseMaint)

	select {
	case err := <-waitDone:
		if err != nil {
			t.Fatalf("WaitBackgroundStorageMaintenanceIdle after release: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("WaitBackgroundStorageMaintenanceIdle hung after maintenance finished")
	}

	// Wait briefly and verify no second maintenance hook run started while bulk ingest is active.
	time.Sleep(50 * time.Millisecond)
	if got := runs.Load(); got != 1 {
		t.Fatalf("expected exactly 1 maintenance hook run while bulk ingest held, got %d", got)
	}
}

func TestBackgroundStorageCompaction_SmallReclaimToBand0WithResidualDebtDoesNotBackoff(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: -1,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	w := &db.bgStorageMaintain
	now := time.Date(2026, 12, 13, 18, 0, 0, 0, time.UTC)
	compacted := false
	w.stateMu.Lock()
	w.nowFn = func() time.Time { return now }
	w.planCoreFn = func(ctx context.Context, _ *DB, opts CompactStorageOptions) (CompactStorageStats, error) {
		if !compacted {
			return CompactStorageStats{
				Before: []CompactStorageUsage{
					{Name: "index", Bytes: 524288},
					{Name: "leaf_vlog", Bytes: 271347},
				},
				RemainingDebt: CompactStorageDebt{
					LeafGCGenerations:   1,
					LeafGCBytes:         263038,
					LeafPackGenerations: 1,
					LeafPackBytes:       2785,
				},
			}, nil
		}
		return CompactStorageStats{
			Before: []CompactStorageUsage{
				{Name: "index", Bytes: 524288},
				{Name: "leaf_vlog", Bytes: 8309},
			},
			RemainingDebt: CompactStorageDebt{
				LeafPackGenerations: 1,
				LeafPackBytes:       2785,
			},
		}, nil
	}
	w.compactCoreFn = func(ctx context.Context, _ *DB, opts CompactStorageOptions) (CompactStorageStats, error) {
		compacted = true
		return CompactStorageStats{
			Before: []CompactStorageUsage{
				{Name: "index", Bytes: 524288},
				{Name: "leaf_vlog", Bytes: 271347},
			},
			After: []CompactStorageUsage{
				{Name: "index", Bytes: 524288},
				{Name: "leaf_vlog", Bytes: 8309},
			},
			LeafGenerationGC: treedbdb.LeafGenerationGCStats{
				GenerationsEligible: 1,
				GenerationsDeleted:  1,
				FilesDeleted:        1,
				BytesEligible:       263038,
				BytesDeleted:        263038,
			},
			Phases: []treedbdb.CompactStoragePhaseStats{
				{Name: "leaf-generation-pack-1", Status: CompactStoragePhaseStatusUnsupported, Skipped: true},
			},
			RemainingDebt: CompactStorageDebt{
				LeafPackGenerations: 1,
				LeafPackBytes:       2785,
			},
		}, nil
	}
	w.stateMu.Unlock()

	// Pass 1 reclaims 263 KiB (< 2 MiB defaultBgCompactMinProgressBytes) and
	// converges core storage to Band 0 despite 2.7 KiB of unsupported leaf-pack
	// debt. It must NOT engage backoff.
	didWork, err := w.runOnceMode(context.Background(), db, true)
	if err != nil || !didWork {
		t.Fatalf("pass 1: didWork=%v err=%v want true, nil", didWork, err)
	}
	if w.noProgressStreakAtomic.Load() != 0 || w.backoffUntilUnix.Load() != 0 {
		t.Fatalf("pass 1 unexpectedly armed backoff: streak=%d until=%d",
			w.noProgressStreakAtomic.Load(), w.backoffUntilUnix.Load())
	}

	// Pass 2 immediately observes Band 0 and arms the clean latch.
	didWork, err = w.runOnceMode(context.Background(), db, true)
	if err != nil || didWork {
		t.Fatalf("pass 2: didWork=%v err=%v want false, nil", didWork, err)
	}
	if got := bgStorageBand(w.lastBand.Load()); got != bgStorageBandConverged {
		t.Fatalf("pass 2 band=%d want %d (Band 0)", got, bgStorageBandConverged)
	}
	w.stateMu.Lock()
	latched := w.hasCleanLatch
	w.stateMu.Unlock()
	if !latched {
		t.Fatalf("expected clean latch armed after converging to Band 0")
	}
}
