package collections

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/snissn/gomap/TreeDB/internal/typedcolumn"
)

func ac3WaitUntil(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !cond() {
		t.Fatalf("timed out after %v waiting for %s", timeout, desc)
	}
}

func ac3ExpectedScoreStats(startIdx, count int) (sum, minVal, maxVal int64) {
	minVal = 1<<62 - 1
	maxVal = -(1 << 62)
	for i := 0; i < count; i++ {
		idx := startIdx + i
		score := int64((idx%100)+1) * 10
		sum += score
		if score < minVal {
			minVal = score
		}
		if score > maxVal {
			maxVal = score
		}
	}
	return sum, minVal, maxVal
}

func TestTypedColumnAutoConverge_AdaptiveTargetRowsTiers(t *testing.T) {
	cases := []struct {
		totalRows uint64
		minTarget int
		want      int
	}{
		{totalRows: 0, minTarget: 0, want: 256_000},
		{totalRows: 1, minTarget: -10, want: 256_000},
		{totalRows: 1_999_999, minTarget: 0, want: 256_000},
		{totalRows: 2_000_000, minTarget: 0, want: 512_000},
		{totalRows: 19_999_999, minTarget: 0, want: 512_000},
		{totalRows: 20_000_000, minTarget: 0, want: 1_000_000},
		{totalRows: 99_999_999, minTarget: 0, want: 1_000_000},
		{totalRows: 100_000_000, minTarget: 0, want: 2_000_000},
		{totalRows: 1_000_000_000, minTarget: 0, want: 2_000_000},
		// minTarget lower bound honored when larger than the tier target.
		{totalRows: 500_000, minTarget: 300_000, want: 300_000},
		{totalRows: 2_000_000, minTarget: 300_000, want: 512_000},
		{totalRows: 10_000_000, minTarget: 750_000, want: 750_000},
		{totalRows: 25_000_000, minTarget: 750_000, want: 1_000_000},
		{totalRows: 150_000_000, minTarget: 3_000_000, want: 3_000_000},
	}
	for _, tc := range cases {
		if got := AdaptiveTargetMergedPartRows(tc.totalRows, tc.minTarget); got != tc.want {
			t.Fatalf("AdaptiveTargetMergedPartRows(totalRows=%d, minTarget=%d)=%d want %d", tc.totalRows, tc.minTarget, got, tc.want)
		}
	}

	dir := t.TempDir()
	d, mgr := tieredCompactOpenDB(t, dir, true)
	defer func() {
		_ = mgr.Close()
		_ = d.Close()
	}()

	col := tieredCompactCreateCollection(t, mgr, "ac3_adaptive_target", tieredCompactTypedStorageConfig(nil))

	// Zero-value backward compatibility: AdaptiveTargetRows=false preserves
	// DefaultTargetMergedPartRows and leaves CurrentAdaptiveTargetRows=0.
	legacyCtrl, err := col.StartBackgroundColumnCompaction(context.Background(), BackgroundColumnCompactionConfig{
		PollInterval: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("StartBackgroundColumnCompaction(legacy): %v", err)
	}
	if legacyCtrl.cfg.TargetMergedPartRows != DefaultTargetMergedPartRows {
		legacyCtrl.Stop()
		t.Fatalf("legacy TargetMergedPartRows=%d want %d", legacyCtrl.cfg.TargetMergedPartRows, DefaultTargetMergedPartRows)
	}
	if got := legacyCtrl.Stats().CurrentAdaptiveTargetRows; got != 0 {
		legacyCtrl.Stop()
		t.Fatalf("legacy CurrentAdaptiveTargetRows=%d want 0", got)
	}
	legacyCtrl.Stop()

	// AdaptiveTargetRows=true with TargetMergedPartRows=0 must NOT clobber 0
	// with DefaultTargetMergedPartRows (128_000); tier 0 computes 256_000.
	var seenCycleTarget atomic.Int64
	ctrl, err := col.StartBackgroundColumnCompaction(context.Background(), BackgroundColumnCompactionConfig{
		L0CompactThresholdParts: 4,
		AdaptiveTargetRows:      true,
		TargetMergedPartRows:    0,
		PollInterval:            15 * time.Millisecond,
		OnCycleComplete: func(cycle BackgroundColumnCompactionCycleStats) {
			if cycle.CompactStats.Compacted {
				seenCycleTarget.Store(int64(cycle.AdaptiveTargetRows))
			}
		},
	})
	if err != nil {
		t.Fatalf("StartBackgroundColumnCompaction(adaptive): %v", err)
	}
	defer ctrl.Stop()

	if ctrl.cfg.TargetMergedPartRows != 0 {
		t.Fatalf("adaptive minTarget clobbered: got %d want 0", ctrl.cfg.TargetMergedPartRows)
	}
	if got := ctrl.Stats().CurrentAdaptiveTargetRows; got != 256_000 {
		t.Fatalf("initial CurrentAdaptiveTargetRows=%d want 256000", got)
	}

	for b := 0; b < 4; b++ {
		ids, docs := tieredCompactMakeBatch(b*30+1, 30)
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch(%d): %v", b, err)
		}
	}
	ctrl.Trigger()

	ac3WaitUntil(t, 10*time.Second, "adaptive background compaction", func() bool {
		return ctrl.Stats().CompactionsPerformed >= 1
	})
	st := ctrl.Stats()
	if st.CurrentAdaptiveTargetRows != 256_000 {
		t.Fatalf("CurrentAdaptiveTargetRows=%d want 256000", st.CurrentAdaptiveTargetRows)
	}
	if got := seenCycleTarget.Load(); got != 256_000 {
		t.Fatalf("cycle AdaptiveTargetRows=%d want 256000", got)
	}

	parts, err := col.InspectTypedColumnPartMetadata(context.Background())
	if err != nil {
		t.Fatalf("InspectTypedColumnPartMetadata: %v", err)
	}
	if len(parts) != 1 || parts[0].Rows != 120 {
		t.Fatalf("expected 1 merged part with 120 rows, got %+v", parts)
	}
	ctrl.Stop()

	// AdaptiveTargetRows=true with explicit minTarget=300_000 preserves the floor.
	minCtrl, err := col.StartBackgroundColumnCompaction(context.Background(), BackgroundColumnCompactionConfig{
		AdaptiveTargetRows:   true,
		TargetMergedPartRows: 300_000,
		PollInterval:         25 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("StartBackgroundColumnCompaction(adaptive minTarget): %v", err)
	}
	defer minCtrl.Stop()
	if minCtrl.cfg.TargetMergedPartRows != 300_000 {
		t.Fatalf("adaptive explicit minTarget=%d want 300000", minCtrl.cfg.TargetMergedPartRows)
	}
	if got := minCtrl.Stats().CurrentAdaptiveTargetRows; got != 300_000 {
		t.Fatalf("CurrentAdaptiveTargetRows with minTarget=%d want 300000", got)
	}
}

func TestTypedColumnAutoConverge_WriteThrottleAndIdleRampUp(t *testing.T) {
	// Verify default worker scaling formulas across GOMAXPROCS values.
	workerCases := []struct {
		procs      int
		wantActive int
		wantIdle   int
	}{
		{procs: 1, wantActive: 1, wantIdle: 1},
		{procs: 2, wantActive: 1, wantIdle: 1},
		{procs: 4, wantActive: 1, wantIdle: 2},
		{procs: 8, wantActive: 2, wantIdle: 4},
		{procs: 16, wantActive: 4, wantIdle: 8},
		{procs: 32, wantActive: 4, wantIdle: 16},
		{procs: 64, wantActive: 4, wantIdle: 32},
	}
	for _, tc := range workerCases {
		if got := defaultActiveWriteWindowWorkers(tc.procs); got != tc.wantActive {
			t.Fatalf("defaultActiveWriteWindowWorkers(%d)=%d want %d", tc.procs, got, tc.wantActive)
		}
		if got := defaultIdleWindowWorkers(tc.procs); got != tc.wantIdle {
			t.Fatalf("defaultIdleWindowWorkers(%d)=%d want %d", tc.procs, got, tc.wantIdle)
		}
	}

	// Nil receiver safety.
	var nilCtrl *BackgroundColumnCompactionController
	nilCtrl.NotifyWrite()
	if nilCtrl.IsWriteActive(time.Now()) {
		t.Fatal("nil controller must not report write active")
	}

	dir := t.TempDir()
	d, mgr := tieredCompactOpenDB(t, dir, true)
	defer func() {
		_ = mgr.Close()
		_ = d.Close()
	}()

	col := tieredCompactCreateCollection(t, mgr, "ac3_write_throttle", tieredCompactTypedStorageConfig(nil))

	var mu sync.Mutex
	var recordedWorkers []int
	const quiesce = 120 * time.Millisecond

	ctrl, err := col.StartBackgroundColumnCompaction(context.Background(), BackgroundColumnCompactionConfig{
		L0CompactThresholdParts:  3,
		TargetMergedPartRows:     1000,
		ActiveWriteWindowWorkers: 1,
		IdleWindowWorkers:        3,
		IdleQuiesceDelay:         quiesce,
		IdleTailMerge:            true,
		PollInterval:             15 * time.Millisecond,
		DisableEagerGC:           true,
		OnCycleComplete: func(cycle BackgroundColumnCompactionCycleStats) {
			if cycle.CompactStats.Compacted {
				mu.Lock()
				recordedWorkers = append(recordedWorkers, cycle.WindowWorkers)
				mu.Unlock()
			}
		},
	})
	if err != nil {
		t.Fatalf("StartBackgroundColumnCompaction: %v", err)
	}
	defer ctrl.Stop()

	// Before any write or NotifyWrite, controller is idle and selects IdleWindowWorkers.
	if ctrl.IsWriteActive(time.Now()) {
		t.Fatal("expected IsWriteActive=false before any NotifyWrite")
	}
	if got := ctrl.windowWorkersForNow(time.Now()); got != 3 {
		t.Fatalf("idle windowWorkers=%d want 3", got)
	}

	// Deterministic boundary checks on IsWriteActive(now).
	ctrl.NotifyWrite()
	tWrite := time.Unix(0, ctrl.lastWriteUnixNano.Load())
	if !ctrl.IsWriteActive(tWrite) {
		t.Fatal("expected IsWriteActive=true immediately after NotifyWrite")
	}
	if !ctrl.IsWriteActive(tWrite.Add(quiesce - time.Nanosecond)) {
		t.Fatal("expected IsWriteActive=true just before IdleQuiesceDelay")
	}
	if ctrl.IsWriteActive(tWrite.Add(quiesce)) {
		t.Fatal("expected IsWriteActive=false once elapsed == IdleQuiesceDelay")
	}
	if got := ctrl.windowWorkersForNow(tWrite); got != 1 {
		t.Fatalf("active windowWorkers=%d want 1", got)
	}
	if got := ctrl.windowWorkersForNow(tWrite.Add(quiesce)); got != 3 {
		t.Fatalf("post-quiesce windowWorkers=%d want 3", got)
	}

	// Phase 1: insert >= L0CompactThresholdParts (3) batches; InsertBatch marks
	// writes active automatically so compaction uses ActiveWriteWindowWorkers (1).
	for b := 0; b < 3; b++ {
		ids, docs := tieredCompactMakeBatch(b*25+1, 25)
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("phase1 InsertBatch(%d): %v", b, err)
		}
	}
	ctrl.Trigger()
	ac3WaitUntil(t, 10*time.Second, "active-write compaction cycle", func() bool {
		return ctrl.Stats().CompactionsPerformed >= 1
	})

	mu.Lock()
	if len(recordedWorkers) < 1 || recordedWorkers[0] != 1 {
		got := append([]int(nil), recordedWorkers...)
		mu.Unlock()
		t.Fatalf("phase1 recordedWorkers=%v want first cycle WindowWorkers=1", got)
	}
	phase1Count := len(recordedWorkers)
	mu.Unlock()

	// Phase 2: insert 1 more batch (below threshold 3); once writes quiesce past
	// IdleQuiesceDelay, idle tail compaction ramps up to IdleWindowWorkers (3).
	ids4, docs4 := tieredCompactMakeBatch(3*25+1, 25)
	if _, err := col.InsertBatch(ids4, docs4); err != nil {
		t.Fatalf("phase2 InsertBatch(3): %v", err)
	}
	ac3WaitUntil(t, 10*time.Second, "idle ramp-up compaction cycle", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(recordedWorkers) > phase1Count
	})

	mu.Lock()
	idleWorkers := recordedWorkers[phase1Count]
	mu.Unlock()
	if idleWorkers != 3 {
		t.Fatalf("phase2 idle WindowWorkers=%d want 3", idleWorkers)
	}
}

func TestTypedColumnAutoConverge_IdleTailMerge(t *testing.T) {
	t.Run("MergesSubThresholdTailPartsAfterQuiesceAndConverges", func(t *testing.T) {
		dir := t.TempDir()
		d, mgr := tieredCompactOpenDB(t, dir, true)
		defer func() {
			_ = mgr.Close()
			_ = d.Close()
		}()

		ctx := context.Background()
		const quiesce = 80 * time.Millisecond
		cfg := BackgroundColumnCompactionConfig{
			L0CompactThresholdParts: 4,
			TargetMergedPartRows:    500,
			IdleQuiesceDelay:        quiesce,
			IdleTailMerge:           true,
			PollInterval:            15 * time.Millisecond,
			DisableEagerGC:          true,
		}
		loadParts := func(t *testing.T, name string) *Collection {
			t.Helper()
			col := tieredCompactCreateCollection(t, mgr, name, tieredCompactTypedStorageConfig(nil))
			// Insert two L0 parts below the ordinary compaction threshold.
			for b := 0; b < 2; b++ {
				ids, docs := tieredCompactMakeBatch(b*20+1, 20)
				if _, err := col.InsertBatch(ids, docs); err != nil {
					t.Fatalf("InsertBatch(%d): %v", b, err)
				}
			}
			return col
		}
		checkMerged := func(t *testing.T, col *Collection) {
			t.Helper()
			parts, err := col.InspectTypedColumnPartMetadata(ctx)
			if err != nil {
				t.Fatalf("InspectTypedColumnPartMetadata: %v", err)
			}
			if len(parts) != 1 || parts[0].Rows != 40 {
				t.Fatalf("expected 1 merged ZSTD part with 40 rows after idle tail merge, got %+v", parts)
			}
			for colName, codec := range parts[0].ColumnCodecs {
				if codec != typedcolumn.CompressionZSTD {
					t.Fatalf("column %q codec=%v want ZSTD after idle tail merge", colName, codec)
				}
			}
		}

		t.Run("CycleBoundary", func(t *testing.T) {
			col := loadParts(t, "ac3_idle_tail_boundary")
			cycleCfg, err := normalizeBackgroundColumnCompactionConfig(col.currentMeta(), cfg)
			if err != nil {
				t.Fatalf("normalizeBackgroundColumnCompactionConfig: %v", err)
			}
			ctrl := &BackgroundColumnCompactionController{collection: col, cfg: cycleCfg, ctx: ctx}
			ctrl.NotifyWrite()
			lastWrite := time.Unix(0, ctrl.lastWriteUnixNano.Load())
			for _, elapsed := range []time.Duration{0, quiesce / 2, quiesce - time.Nanosecond} {
				ctrl.runCycleAt(lastWrite.Add(elapsed))
				if st := ctrl.Stats(); st.CompactionsPerformed != 0 || st.IdleTailMerges != 0 {
					t.Fatalf("idle tail merge fired %v after the last write: %+v", elapsed, st)
				}
			}

			ctrl.runCycleAt(lastWrite.Add(quiesce))
			if st := ctrl.Stats(); st.CompactionsPerformed != 1 || st.IdleTailMerges != 1 {
				t.Fatalf("expected one idle tail merge at the %v quiescence boundary: %+v", quiesce, st)
			}
			checkMerged(t, col)
		})

		t.Run("BackgroundWorker", func(t *testing.T) {
			col := loadParts(t, "ac3_idle_tail_multi")
			ctrl, err := col.StartBackgroundColumnCompaction(ctx, cfg)
			if err != nil {
				t.Fatalf("StartBackgroundColumnCompaction: %v", err)
			}
			defer ctrl.Stop()

			ac3WaitUntil(t, 10*time.Second, "idle tail merge of 2 sub-threshold parts", func() bool {
				st := ctrl.Stats()
				return st.IdleTailMerges >= 1 && st.CompactionsPerformed >= 1
			})
			checkMerged(t, col)

			// Wait across several more poll ticks to verify zero busy-looping once converged.
			beforeStable := ctrl.Stats()
			time.Sleep(100 * time.Millisecond)
			afterStable := ctrl.Stats()
			if afterStable.IdleTailMerges != beforeStable.IdleTailMerges || afterStable.CompactionsPerformed != beforeStable.CompactionsPerformed {
				t.Fatalf("idle tail merge spun after convergence: before=%+v after=%+v", beforeStable, afterStable)
			}
		})
	})

	t.Run("RecompressesSingleMinLZTailPartWithoutSpinning", func(t *testing.T) {
		dir := t.TempDir()
		d, mgr := tieredCompactOpenDB(t, dir, true)
		defer func() {
			_ = mgr.Close()
			_ = d.Close()
		}()

		col := tieredCompactCreateCollection(t, mgr, "ac3_idle_tail_single", tieredCompactTypedStorageConfig(nil))
		ids, docs := tieredCompactMakeBatch(1, 25)
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}

		ctrl, err := col.StartBackgroundColumnCompaction(context.Background(), BackgroundColumnCompactionConfig{
			L0CompactThresholdParts: 4,
			TargetMergedPartRows:    500,
			IdleQuiesceDelay:        40 * time.Millisecond,
			IdleTailMerge:           true,
			PollInterval:            15 * time.Millisecond,
			DisableEagerGC:          true,
		})
		if err != nil {
			t.Fatalf("StartBackgroundColumnCompaction: %v", err)
		}
		defer ctrl.Stop()

		ac3WaitUntil(t, 10*time.Second, "idle tail recompress of single MinLZ part", func() bool {
			return ctrl.Stats().IdleTailMerges >= 1
		})
		parts, err := col.InspectTypedColumnPartMetadata(context.Background())
		if err != nil {
			t.Fatalf("InspectTypedColumnPartMetadata: %v", err)
		}
		if len(parts) != 1 || parts[0].Rows != 25 {
			t.Fatalf("expected 1 part with 25 rows, got %+v", parts)
		}
		for colName, codec := range parts[0].ColumnCodecs {
			if codec != typedcolumn.CompressionZSTD {
				t.Fatalf("column %q codec=%v want ZSTD", colName, codec)
			}
		}

		beforeStable := ctrl.Stats()
		time.Sleep(100 * time.Millisecond)
		afterStable := ctrl.Stats()
		if afterStable.IdleTailMerges != beforeStable.IdleTailMerges {
			t.Fatalf("single-part idle tail spun after ZSTD convergence: before=%+v after=%+v", beforeStable, afterStable)
		}
	})

	t.Run("DoesNotSpinOnTwoZSTDPartsWhoseSumExceedsTarget", func(t *testing.T) {
		dir := t.TempDir()
		d, mgr := tieredCompactOpenDB(t, dir, true)
		defer func() {
			_ = mgr.Close()
			_ = d.Close()
		}()

		col := tieredCompactCreateCollection(t, mgr, "ac3_idle_tail_no_spin", tieredCompactTypedStorageConfig(nil))
		// Insert two 20-row MinLZ parts with TargetMergedPartRows=30 (20+20 > 30):
		// idle tail recompresses them to ZSTD once, then must NOT busy-loop.
		for b := 0; b < 2; b++ {
			ids, docs := tieredCompactMakeBatch(b*20+1, 20)
			if _, err := col.InsertBatch(ids, docs); err != nil {
				t.Fatalf("InsertBatch(%d): %v", b, err)
			}
		}

		ctrl, err := col.StartBackgroundColumnCompaction(context.Background(), BackgroundColumnCompactionConfig{
			L0CompactThresholdParts: 4,
			TargetMergedPartRows:    30,
			IdleQuiesceDelay:        40 * time.Millisecond,
			IdleTailMerge:           true,
			PollInterval:            15 * time.Millisecond,
			DisableEagerGC:          true,
		})
		if err != nil {
			t.Fatalf("StartBackgroundColumnCompaction: %v", err)
		}
		defer ctrl.Stop()

		ac3WaitUntil(t, 10*time.Second, "idle tail recompress of non-mergeable pair", func() bool {
			return ctrl.Stats().IdleTailMerges >= 1
		})
		parts, err := col.InspectTypedColumnPartMetadata(context.Background())
		if err != nil {
			t.Fatalf("InspectTypedColumnPartMetadata: %v", err)
		}
		if len(parts) != 2 {
			t.Fatalf("expected 2 non-mergeable ZSTD parts, got %d", len(parts))
		}
		for _, p := range parts {
			for colName, codec := range p.ColumnCodecs {
				if codec != typedcolumn.CompressionZSTD {
					t.Fatalf("part gen=%d col %q codec=%v want ZSTD", p.Generation, colName, codec)
				}
			}
		}

		beforeStable := ctrl.Stats()
		time.Sleep(100 * time.Millisecond)
		afterStable := ctrl.Stats()
		if afterStable.IdleTailMerges != beforeStable.IdleTailMerges || afterStable.Cycles != beforeStable.Cycles {
			t.Fatalf("idle tail spun on non-mergeable ZSTD parts: before=%+v after=%+v", beforeStable, afterStable)
		}
	})
}

func TestTypedColumnAutoConverge_AutoConsolidateRollupsAndReopenParity(t *testing.T) {
	t.Run("ActiveWriteThresholdGateAvoidsPrematureRollupThenConsolidates", func(t *testing.T) {
		dir := t.TempDir()
		d, mgr := tieredCompactOpenDB(t, dir, true)
		defer func() {
			_ = mgr.Close()
			_ = d.Close()
		}()

		col := tieredCompactCreateCollection(t, mgr, "ac3_rollup_gate", tieredCompactTypedStorageConfig(nil))

		const quiesce = 200 * time.Millisecond
		ctrl, err := col.StartBackgroundColumnCompaction(context.Background(), BackgroundColumnCompactionConfig{
			L0CompactThresholdParts:       20, // keep compaction off to isolate rollup gate
			TargetMergedPartRows:          500,
			IdleQuiesceDelay:              quiesce,
			IdleTailMerge:                 false,
			AutoConsolidateRollups:        true,
			AutoConsolidateRollupMinParts: 4,
			PollInterval:                  15 * time.Millisecond,
			DisableEagerGC:                true,
		})
		if err != nil {
			t.Fatalf("StartBackgroundColumnCompaction: %v", err)
		}
		defer ctrl.Stop()

		// Insert 3 parts (< AutoConsolidateRollupMinParts=4) while active.
		for b := 0; b < 3; b++ {
			ids, docs := tieredCompactMakeBatch(b*20+1, 20)
			if _, err := col.InsertBatch(ids, docs); err != nil {
				t.Fatalf("InsertBatch(%d): %v", b, err)
			}
			ctrl.NotifyWrite()
		}
		activeUntil := time.Now().Add(80 * time.Millisecond)
		for time.Now().Before(activeUntil) {
			ctrl.NotifyWrite()
			ctrl.Trigger()
			time.Sleep(15 * time.Millisecond)
		}
		if st := ctrl.Stats(); st.RollupConsolidations != 0 {
			t.Fatalf("rollup consolidation ran below active threshold (3 < 4): %+v", st)
		}

		// 4th part crosses AutoConsolidateRollupMinParts=4 even while writes stay active.
		ids4, docs4 := tieredCompactMakeBatch(3*20+1, 20)
		if _, err := col.InsertBatch(ids4, docs4); err != nil {
			t.Fatalf("InsertBatch(3): %v", err)
		}
		ctrl.NotifyWrite()
		ctrl.Trigger()

		ac3WaitUntil(t, 10*time.Second, "active-write TCMR rollup consolidation", func() bool {
			return ctrl.Stats().RollupConsolidations >= 1
		})

		view, closeView, err := col.prepareColumnPhysicalScanSnapshotView()
		if err != nil {
			t.Fatalf("prepareColumnPhysicalScanSnapshotView: %v", err)
		}
		rollupNames := make([]string, 0, len(view.AggregateRollups))
		for _, r := range view.AggregateRollups {
			rollupNames = append(rollupNames, r.Name)
		}
		closeView()
		for _, want := range []string{"auto_count_by_kind", "auto_count_by_service"} {
			if !slices.Contains(rollupNames, want) {
				t.Fatalf("missing consolidated TCMR rollup %q (got %v)", want, rollupNames)
			}
		}

		res, err := col.RunColumnPhysicalQuery(ColumnPhysicalQueryRequest{
			Kind:                  ColumnPhysicalQueryGroupCount,
			GroupColumn:           "kind",
			AggregateMetadataName: "auto_count_by_kind",
		})
		if err != nil {
			t.Fatalf("RunColumnPhysicalQuery(auto_count_by_kind): %v", err)
		}
		if res.Diagnostics.StorageSource != ColumnPhysicalQueryStorageSourceAggregateMetadata {
			t.Fatalf("StorageSource=%q want %q", res.Diagnostics.StorageSource, ColumnPhysicalQueryStorageSourceAggregateMetadata)
		}
		if res.Diagnostics.MetadataHits != 1 || res.Diagnostics.ScheduledGranules != 1 {
			t.Fatalf("MetadataHits=%d ScheduledGranules=%d want 1/1 (consolidated TCMR rollup)", res.Diagnostics.MetadataHits, res.Diagnostics.ScheduledGranules)
		}
		total := 0
		for _, g := range res.Groups {
			total += g.Count
		}
		if total != 80 {
			t.Fatalf("auto_count_by_kind total=%d want 80", total)
		}

		// Verify idempotency: no repeated rollups once all parts are covered.
		beforeStable := ctrl.Stats()
		time.Sleep(80 * time.Millisecond)
		afterStable := ctrl.Stats()
		if afterStable.RollupConsolidations != beforeStable.RollupConsolidations {
			t.Fatalf("rollup consolidation repeated after full coverage: before=%+v after=%+v", beforeStable, afterStable)
		}
	})

	t.Run("PostCompactionRollupConsolidationAndReopenParity", func(t *testing.T) {
		dir := t.TempDir()
		d, mgr := tieredCompactOpenDB(t, dir, true)
		closed := false
		defer func() {
			if !closed {
				_ = mgr.Close()
				_ = d.Close()
			}
		}()

		col := tieredCompactCreateCollection(t, mgr, "ac3_rollup_reopen", tieredCompactTypedStorageConfig(nil))

		// Insert 6 batches of 20 rows = 120 rows total.
		// TargetMergedPartRows=40 merges 6 L0 parts into 3 L1 ZSTD parts (40 rows each),
		// leaving >= 2 L1 parts so automatic post-compaction TCMR consolidation fires.
		const batchCount = 6
		const batchRows = 20
		const totalRows = batchCount * batchRows
		expectedSum, expectedMin, expectedMax := ac3ExpectedScoreStats(1, totalRows)

		ctrl, err := col.StartBackgroundColumnCompaction(context.Background(), BackgroundColumnCompactionConfig{
			L0CompactThresholdParts:       4,
			TargetMergedPartRows:          40,
			IdleQuiesceDelay:              60 * time.Millisecond,
			IdleTailMerge:                 true,
			AutoConsolidateRollups:        true,
			AutoConsolidateRollupMinParts: 20, // only post-compaction / idle trigger can fire
			PollInterval:                  15 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("StartBackgroundColumnCompaction: %v", err)
		}

		for b := 0; b < batchCount; b++ {
			ids, docs := tieredCompactMakeBatch(b*batchRows+1, batchRows)
			if _, err := col.InsertBatch(ids, docs); err != nil {
				ctrl.Stop()
				t.Fatalf("InsertBatch(%d): %v", b, err)
			}
			ctrl.NotifyWrite()
		}
		ctrl.Trigger()

		ac3WaitUntil(t, 15*time.Second, "compaction + automatic TCMR rollup convergence", func() bool {
			st := ctrl.Stats()
			if st.CompactionsPerformed < 1 || st.RollupConsolidations < 1 {
				return false
			}
			parts, pErr := col.InspectTypedColumnPartMetadata(context.Background())
			if pErr != nil || len(parts) != 3 {
				return false
			}
			for _, p := range parts {
				for _, codec := range p.ColumnCodecs {
					if codec != typedcolumn.CompressionZSTD {
						return false
					}
				}
			}
			view, closeView, vErr := col.prepareColumnPhysicalScanSnapshotView()
			if vErr != nil {
				return false
			}
			hasFullRollups := len(view.AggregateRollups) >= 2
			if hasFullRollups {
				for _, r := range view.AggregateRollups {
					if r.CoveredPartCount != 3 || r.CoveredRows != totalRows {
						hasFullRollups = false
						break
					}
				}
			}
			closeView()
			return hasFullRollups
		})

		st := ctrl.Stats()
		ctrl.Stop()
		if st.LastError != nil {
			t.Fatalf("unexpected background LastError: %v", st.LastError)
		}

		// Close and reopen DB from disk to verify durable TCMR rollup + data parity.
		if err := mgr.Close(); err != nil {
			t.Fatalf("mgr.Close: %v", err)
		}
		if err := d.Close(); err != nil {
			t.Fatalf("d.Close: %v", err)
		}
		closed = true

		reopenedDB, reopenedMgr := tieredCompactOpenDB(t, dir, false)
		defer func() {
			_ = reopenedMgr.Close()
			_ = reopenedDB.Close()
		}()
		reopenedCol, err := reopenedMgr.OpenCollection("ac3_rollup_reopen")
		if err != nil {
			t.Fatalf("OpenCollection after reopen: %v", err)
		}

		// Verify persisted TCMR rollups survived reopen.
		view, closeView, err := reopenedCol.prepareColumnPhysicalScanSnapshotView()
		if err != nil {
			t.Fatalf("prepareColumnPhysicalScanSnapshotView after reopen: %v", err)
		}
		rollupCount := len(view.AggregateRollups)
		closeView()
		if rollupCount < 2 {
			t.Fatalf("reopened AggregateRollups=%d want >= 2", rollupCount)
		}

		// Verify both auto_aggregate_metadata queries answer from 1 consolidated TCMR asset.
		for _, tc := range []struct {
			colName string
			aggName string
		}{
			{colName: "kind", aggName: "auto_count_by_kind"},
			{colName: "service", aggName: "auto_count_by_service"},
		} {
			qRes, qErr := reopenedCol.RunColumnPhysicalQuery(ColumnPhysicalQueryRequest{
				Kind:                  ColumnPhysicalQueryGroupCount,
				GroupColumn:           tc.colName,
				AggregateMetadataName: tc.aggName,
			})
			if qErr != nil {
				t.Fatalf("RunColumnPhysicalQuery(%s) after reopen: %v", tc.aggName, qErr)
			}
			if qRes.Diagnostics.StorageSource != ColumnPhysicalQueryStorageSourceAggregateMetadata {
				t.Fatalf("%s StorageSource=%q want %q", tc.aggName, qRes.Diagnostics.StorageSource, ColumnPhysicalQueryStorageSourceAggregateMetadata)
			}
			if qRes.Diagnostics.MetadataHits != 1 || qRes.Diagnostics.ScheduledGranules != 1 {
				t.Fatalf("%s MetadataHits=%d ScheduledGranules=%d want 1/1 after reopen", tc.aggName, qRes.Diagnostics.MetadataHits, qRes.Diagnostics.ScheduledGranules)
			}
			sum := 0
			for _, g := range qRes.Groups {
				sum += g.Count
			}
			if sum != totalRows {
				t.Fatalf("%s sum=%d want %d", tc.aggName, sum, totalRows)
			}
		}

		// Verify metadata aggregates and point reads after reopen.
		aggRes, err := reopenedCol.QueryColumnMetadataAggregates(context.Background(), []ColumnMetadataAggSpec{
			{Op: ColumnMetadataAggCountStar},
			{Op: ColumnMetadataAggSum, Column: "score"},
			{Op: ColumnMetadataAggMin, Column: "score"},
			{Op: ColumnMetadataAggMax, Column: "score"},
		})
		if err != nil {
			t.Fatalf("QueryColumnMetadataAggregates after reopen: %v", err)
		}
		if aggRes.Values[0].Int64 != totalRows ||
			aggRes.Values[1].Int64 != expectedSum ||
			aggRes.Values[2].Int64 != expectedMin ||
			aggRes.Values[3].Int64 != expectedMax {
			t.Fatalf("reopened metadata aggregates mismatch: got=%+v want count=%d sum=%d min=%d max=%d",
				aggRes.Values, totalRows, expectedSum, expectedMin, expectedMax)
		}
		for i := 1; i <= totalRows; i++ {
			id := []byte(fmt.Sprintf("row-%06d", i))
			doc, getErr := reopenedCol.Get(id)
			if getErr != nil || len(doc) == 0 {
				t.Fatalf("Get(%s) after reopen: len=%d err=%v", id, len(doc), getErr)
			}
		}
	})
}

func TestTypedColumnAutoConverge_AutomaticWriteActivityTracking(t *testing.T) {
	t.Run("InsertBatchUpdatesWriteActiveWithoutManualNotify", func(t *testing.T) {
		dir := t.TempDir()
		d, mgr := tieredCompactOpenDB(t, dir, true)
		defer func() {
			_ = mgr.Close()
			_ = d.Close()
		}()

		col := tieredCompactCreateCollection(t, mgr, "ac3_auto_write_active_direct", tieredCompactTypedStorageConfig(nil))
		const quiesce = 120 * time.Millisecond
		ctrl, err := col.StartBackgroundColumnCompaction(context.Background(), BackgroundColumnCompactionConfig{
			L0CompactThresholdParts: 10,
			IdleQuiesceDelay:        quiesce,
			PollInterval:            25 * time.Millisecond,
			DisableEagerGC:          true,
		})
		if err != nil {
			t.Fatalf("StartBackgroundColumnCompaction: %v", err)
		}
		defer ctrl.Stop()

		if ctrl.IsWriteActive(time.Now()) {
			t.Fatal("expected IsWriteActive=false before any InsertBatch")
		}

		ids, docs := tieredCompactMakeBatch(1, 10)
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}
		if !ctrl.IsWriteActive(time.Now()) {
			t.Fatal("expected ordinary InsertBatch to automatically mark controller write-active")
		}

		time.Sleep(quiesce + 30*time.Millisecond)
		if ctrl.IsWriteActive(time.Now()) {
			t.Fatal("expected IsWriteActive=false after IdleQuiesceDelay elapsed")
		}
	})

	t.Run("BufferedAppendsBelowThresholdKeepWriteActiveAndDeferIdleTail", func(t *testing.T) {
		dir := t.TempDir()
		d, mgr := tieredCompactOpenDB(t, dir, true)
		defer func() {
			_ = mgr.Close()
			_ = d.Close()
		}()

		cfg := tieredCompactTypedStorageConfig(&TypedColumnL0BufferConfig{
			Enabled:          true,
			WriteBufferRows:  200,
			WriteBufferBytes: 4 << 20,
		})
		col := tieredCompactCreateCollection(t, mgr, "ac3_auto_write_active_buffered", cfg)

		// Seed 2 flushed L0 parts on disk so IdleTailMerge has mergeable work ready.
		for b := 0; b < 2; b++ {
			ids, docs := tieredCompactMakeBatch(b*10+1, 10)
			if _, err := col.InsertBatch(ids, docs); err != nil {
				t.Fatalf("seed InsertBatch(%d): %v", b, err)
			}
		}

		const quiesce = 80 * time.Millisecond
		ctrl, err := col.StartBackgroundColumnCompaction(context.Background(), BackgroundColumnCompactionConfig{
			L0CompactThresholdParts: 4,
			TargetMergedPartRows:    500,
			IdleQuiesceDelay:        quiesce,
			IdleTailMerge:           true,
			PollInterval:            15 * time.Millisecond,
			DisableEagerGC:          true,
		})
		if err != nil {
			t.Fatalf("StartBackgroundColumnCompaction: %v", err)
		}
		defer ctrl.Stop()

		// Continuously append small buffered batches below WriteBufferRows across
		// a window longer than IdleQuiesceDelay without calling NotifyWrite manually.
		nextIdx := 100
		appended := 0
		activeUntil := time.Now().Add(quiesce + 60*time.Millisecond)
		for time.Now().Before(activeUntil) {
			ids, docs := tieredCompactMakeBatch(nextIdx, 2)
			nextIdx += 2
			res, err := col.InsertBatchColumnarBuffered(ids, docs)
			if err != nil {
				t.Fatalf("InsertBatchColumnarBuffered: %v", err)
			}
			if res.Flushed {
				t.Fatalf("unexpected flush below WriteBufferRows: %+v", res)
			}
			appended += 2
			ctrl.Trigger()
			time.Sleep(20 * time.Millisecond)
		}

		if !ctrl.IsWriteActive(time.Now()) {
			t.Fatal("expected sub-threshold InsertBatchColumnarBuffered appends to keep IsWriteActive=true")
		}
		if got := col.ColumnarBufferStats().BufferedRows; got != appended {
			t.Fatalf("BufferedRows=%d want %d (IdleTailMerge must not prematurely flush pending buffer during active buffered writes)", got, appended)
		}
		if st := ctrl.Stats(); st.IdleTailMerges != 0 || st.CompactionsPerformed != 0 {
			t.Fatalf("IdleTailMerge fired prematurely during active buffered writes: %+v", st)
		}

		// Stop appending -> once IdleQuiesceDelay elapses, idle tail merge runs cleanly.
		ac3WaitUntil(t, 10*time.Second, "post-quiesce idle tail merge", func() bool {
			return ctrl.Stats().IdleTailMerges >= 1
		})
	})
}

func TestTypedColumnAutoConverge_CrossHandleWriteActivityTracking(t *testing.T) {
	dir := t.TempDir()
	d, mgr := tieredCompactOpenDB(t, dir, true)
	defer func() {
		_ = mgr.Close()
		_ = d.Close()
	}()

	cfg := tieredCompactTypedStorageConfig(&TypedColumnL0BufferConfig{
		Enabled:          true,
		WriteBufferRows:  200,
		WriteBufferBytes: 4 << 20,
	})
	col1 := tieredCompactCreateCollection(t, mgr, "ac3_cross_handle_write_active", cfg)
	col2, err := mgr.OpenCollection("ac3_cross_handle_write_active")
	if err != nil {
		t.Fatalf("OpenCollection second handle: %v", err)
	}
	if col1 == col2 {
		t.Fatal("expected OpenCollection to return a distinct *Collection handle")
	}

	// Seed 2 flushed L0 parts so IdleTailMerge has mergeable work on disk.
	for b := 0; b < 2; b++ {
		ids, docs := tieredCompactMakeBatch(b*10+1, 10)
		if _, err := col1.InsertBatch(ids, docs); err != nil {
			t.Fatalf("seed InsertBatch(%d): %v", b, err)
		}
	}

	const quiesce = 100 * time.Millisecond
	ctrl, err := col1.StartBackgroundColumnCompaction(context.Background(), BackgroundColumnCompactionConfig{
		L0CompactThresholdParts: 4,
		TargetMergedPartRows:    500,
		IdleQuiesceDelay:        quiesce,
		IdleTailMerge:           true,
		PollInterval:            15 * time.Millisecond,
		DisableEagerGC:          true,
	})
	if err != nil {
		t.Fatalf("StartBackgroundColumnCompaction(col1): %v", err)
	}
	defer ctrl.Stop()

	// 1. Direct InsertBatch on sibling handle col2 updates col1's controller.
	idsDirect, docsDirect := tieredCompactMakeBatch(50, 5)
	if _, err := col2.InsertBatch(idsDirect, docsDirect); err != nil {
		t.Fatalf("col2.InsertBatch: %v", err)
	}
	if !ctrl.IsWriteActive(time.Now()) {
		t.Fatal("expected col2.InsertBatch to mark col1's background compaction controller write-active")
	}

	// 2. Sub-threshold buffered appends on sibling handle col2 keep col1's
	// controller write-active across > IdleQuiesceDelay and prevent premature
	// IdleTailMerge from flushing col2's pending buffer.
	nextIdx := 100
	appended := 0
	activeUntil := time.Now().Add(quiesce + 60*time.Millisecond)
	for time.Now().Before(activeUntil) {
		ids, docs := tieredCompactMakeBatch(nextIdx, 2)
		nextIdx += 2
		res, err := col2.InsertBatchColumnarBuffered(ids, docs)
		if err != nil {
			t.Fatalf("col2.InsertBatchColumnarBuffered: %v", err)
		}
		if res.Flushed {
			t.Fatalf("unexpected flush below WriteBufferRows on col2: %+v", res)
		}
		appended += 2
		ctrl.Trigger()
		time.Sleep(20 * time.Millisecond)
	}

	if !ctrl.IsWriteActive(time.Now()) {
		t.Fatal("expected sub-threshold col2.InsertBatchColumnarBuffered appends to keep col1's controller write-active")
	}
	if got := col1.ColumnarBufferStats().BufferedRows; got != appended {
		t.Fatalf("BufferedRows=%d want %d (IdleTailMerge must not prematurely flush pending buffer while col2 is writing)", got, appended)
	}
	if st := ctrl.Stats(); st.IdleTailMerges != 0 || st.CompactionsPerformed != 0 {
		t.Fatalf("IdleTailMerge fired prematurely while sibling handle col2 was writing: %+v", st)
	}

	// 3. Starting a replacement worker on col2 stops col1's worker cleanly and
	// preserves CompareAndDelete safety when stopping the old controller again.
	ctrl2, err := col2.StartBackgroundColumnCompaction(context.Background(), BackgroundColumnCompactionConfig{
		L0CompactThresholdParts: 4,
		TargetMergedPartRows:    500,
		IdleQuiesceDelay:        40 * time.Millisecond,
		IdleTailMerge:           true,
		PollInterval:            15 * time.Millisecond,
		DisableEagerGC:          true,
	})
	if err != nil {
		t.Fatalf("StartBackgroundColumnCompaction(col2 replacement): %v", err)
	}
	defer ctrl2.Stop()

	if ctrl.Stats().Running {
		t.Fatal("expected replacement controller on col2 to stop prior controller on col1")
	}
	// Stopping the old controller again must not evict ctrl2 from the registry.
	ctrl.Stop()
	idsCheck, docsCheck := tieredCompactMakeBatch(nextIdx, 2)
	if _, err := col1.InsertBatchColumnarBuffered(idsCheck, docsCheck); err != nil {
		t.Fatalf("col1.InsertBatchColumnarBuffered after replacement: %v", err)
	}
	if !ctrl2.IsWriteActive(time.Now()) {
		t.Fatal("expected col1 write to notify replacement controller ctrl2 after old ctrl.Stop()")
	}

	// Once writes quiesce, ctrl2 runs idle tail merge cleanly.
	ac3WaitUntil(t, 10*time.Second, "post-quiesce idle tail merge on replacement controller", func() bool {
		return ctrl2.Stats().IdleTailMerges >= 1
	})
}

func TestTypedColumnAutoConverge_IdleTailVectorColumnNoSpin(t *testing.T) {
	dir := t.TempDir()
	d, mgr := tieredCompactOpenDB(t, dir, true)
	defer func() {
		_ = mgr.Close()
		_ = d.Close()
	}()

	// Build a typed-column collection that includes a float32_vector column
	// alongside compressible scalar columns. Under DefaultCompressionOnlySupported,
	// vector columns intentionally retain CompressionNone even when L1 targets ZSTD.
	cfg := tieredCompactTypedStorageConfig(nil)
	vecCol := cfg.Columns[0]
	vecCol.Name = "embedding"
	vecCol.Path = "embedding"
	vecCol.ValueType = "float32_vector"
	vecCol.VectorDims = 4
	vecCol.Dictionary = false
	vecCol.Owner = TypedStorageOwnerColumnPart
	cfg.Columns = append(cfg.Columns, vecCol)

	col := tieredCompactCreateCollection(t, mgr, "ac3_idle_tail_vector_nospin", cfg)

	const rowCount = 20
	ids := make([][]byte, rowCount)
	docs := make([][]byte, rowCount)
	for i := 0; i < rowCount; i++ {
		id := fmt.Sprintf("vec-row-%06d", i+1)
		ids[i] = []byte(id)
		docs[i] = []byte(fmt.Sprintf(
			`{"_id":%q,"kind":"event","service":"vector-svc","message":"vector_nospin_payload_%02d","time_us":%d,"score":%d,"embedding":[0.1,0.2,0.3,0.4]}`,
			id, i%4, int64(1735000000000000+i*1000), int64((i+1)*10),
		))
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	ctrl, err := col.StartBackgroundColumnCompaction(context.Background(), BackgroundColumnCompactionConfig{
		L0CompactThresholdParts: 4,
		TargetMergedPartRows:    500,
		IdleQuiesceDelay:        40 * time.Millisecond,
		IdleTailMerge:           true,
		PollInterval:            15 * time.Millisecond,
		DisableEagerGC:          true,
	})
	if err != nil {
		t.Fatalf("StartBackgroundColumnCompaction: %v", err)
	}
	defer ctrl.Stop()

	// Idle tail should recompress the compressible scalar columns (MinLZ -> ZSTD)
	// exactly once while leaving the float32_vector column as CompressionNone.
	ac3WaitUntil(t, 10*time.Second, "idle tail recompress with vector column", func() bool {
		return ctrl.Stats().IdleTailMerges >= 1
	})

	parts, err := col.InspectTypedColumnPartMetadata(context.Background())
	if err != nil {
		t.Fatalf("InspectTypedColumnPartMetadata: %v", err)
	}
	if len(parts) != 1 || parts[0].Rows != rowCount {
		t.Fatalf("expected 1 part with %d rows, got %+v", rowCount, parts)
	}
	if got := parts[0].ColumnCodecs["embedding"]; got != typedcolumn.CompressionNone {
		t.Fatalf("vector column embedding codec=%v want CompressionNone", got)
	}
	for _, scalarCol := range []string{"kind", "service", "message", "time_us", "score"} {
		if got := parts[0].ColumnCodecs[scalarCol]; got != typedcolumn.CompressionZSTD {
			t.Fatalf("scalar column %q codec=%v want CompressionZSTD", scalarCol, got)
		}
	}

	// Verify zero spinning across several subsequent poll intervals.
	beforeStable := ctrl.Stats()
	time.Sleep(120 * time.Millisecond)
	afterStable := ctrl.Stats()
	if afterStable.IdleTailMerges != beforeStable.IdleTailMerges ||
		afterStable.CompactionsPerformed != beforeStable.CompactionsPerformed ||
		afterStable.Cycles != beforeStable.Cycles {
		t.Fatalf("idle tail spun on vector column with CompressionNone: before=%+v after=%+v", beforeStable, afterStable)
	}
}

func TestTypedColumnAutoConverge_StopAndCloseRaceClean(t *testing.T) {
	t.Run("ConcurrentWritesReadsAndExplicitStop", func(t *testing.T) {
		dir := t.TempDir()
		d, mgr := tieredCompactOpenDB(t, dir, true)
		defer func() {
			_ = mgr.Close()
			_ = d.Close()
		}()

		col := tieredCompactCreateCollection(t, mgr, "ac3_race_stop", tieredCompactTypedStorageConfig(nil))

		ctrl, err := col.StartBackgroundColumnCompaction(context.Background(), BackgroundColumnCompactionConfig{
			L0CompactThresholdParts:       3,
			AdaptiveTargetRows:            true,
			ActiveWriteWindowWorkers:      1,
			IdleWindowWorkers:             2,
			IdleQuiesceDelay:              20 * time.Millisecond,
			IdleTailMerge:                 true,
			AutoConsolidateRollups:        true,
			AutoConsolidateRollupMinParts: 3,
			PollInterval:                  5 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("StartBackgroundColumnCompaction: %v", err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		var committedRows atomic.Int64
		var wg sync.WaitGroup

		// Concurrent readers exercising Get, Stats, IsWriteActive, and aggregate queries.
		for r := 0; r < 2; r++ {
			wg.Add(1)
			go func(worker int) {
				defer wg.Done()
				iter := 0
				for ctx.Err() == nil {
					iter++
					_ = ctrl.Stats()
					_ = ctrl.IsWriteActive(time.Now())
					n := int(committedRows.Load())
					if n > 0 {
						id := []byte(fmt.Sprintf("row-%06d", ((iter*7+worker)%n)+1))
						_, _ = col.Get(id)
						if iter%5 == 0 {
							_, _ = col.RunColumnPhysicalQuery(ColumnPhysicalQueryRequest{
								Kind:                  ColumnPhysicalQueryGroupCount,
								GroupColumn:           "kind",
								AggregateMetadataName: "auto_count_by_kind",
							})
						}
					}
					time.Sleep(2 * time.Millisecond)
				}
			}(r)
		}

		// Concurrent writers + lock-free NotifyWrite/Trigger bursts.
		const totalBatches = 10
		const rowsPerBatch = 12
		for b := 0; b < totalBatches; b++ {
			ids, docs := tieredCompactMakeBatch(b*rowsPerBatch+1, rowsPerBatch)
			if _, err := col.InsertBatch(ids, docs); err != nil {
				cancel()
				wg.Wait()
				ctrl.Stop()
				t.Fatalf("InsertBatch(%d): %v", b, err)
			}
			committedRows.Store(int64((b + 1) * rowsPerBatch))
			ctrl.NotifyWrite()
			ctrl.Trigger()
			time.Sleep(8 * time.Millisecond)
		}

		// Let idle tail + rollup kick in briefly, then Stop() mid-flight (twice for idempotency).
		time.Sleep(30 * time.Millisecond)
		ctrl.Stop()
		ctrl.Stop()
		cancel()
		wg.Wait()

		st := ctrl.Stats()
		if st.Running {
			t.Fatalf("expected Running=false after Stop, got %+v", st)
		}
		if st.LastError != nil {
			t.Fatalf("expected clean LastError=nil after Stop, got %v", st.LastError)
		}
	})

	t.Run("CloseDBWhileWorkerActiveIsRaceAndErrorFree", func(t *testing.T) {
		dir := t.TempDir()
		d, mgr := tieredCompactOpenDB(t, dir, true)

		col := tieredCompactCreateCollection(t, mgr, "ac3_race_close", tieredCompactTypedStorageConfig(nil))

		ctrl, err := col.StartBackgroundColumnCompaction(context.Background(), BackgroundColumnCompactionConfig{
			L0CompactThresholdParts:       2,
			TargetMergedPartRows:          30,
			ActiveWriteWindowWorkers:      1,
			IdleWindowWorkers:             2,
			IdleQuiesceDelay:              15 * time.Millisecond,
			IdleTailMerge:                 true,
			AutoConsolidateRollups:        true,
			AutoConsolidateRollupMinParts: 2,
			PollInterval:                  5 * time.Millisecond,
		})
		if err != nil {
			_ = mgr.Close()
			_ = d.Close()
			t.Fatalf("StartBackgroundColumnCompaction: %v", err)
		}

		const totalRows = 80
		for b := 0; b < 8; b++ {
			ids, docs := tieredCompactMakeBatch(b*10+1, 10)
			if _, err := col.InsertBatch(ids, docs); err != nil {
				ctrl.Stop()
				_ = mgr.Close()
				_ = d.Close()
				t.Fatalf("InsertBatch(%d): %v", b, err)
			}
			ctrl.NotifyWrite()
			ctrl.Trigger()
		}

		// Close manager and DB directly WITHOUT calling ctrl.Stop() first; close
		// hooks must cancel & drain the worker cleanly without recording errors.
		if err := mgr.Close(); err != nil {
			t.Fatalf("mgr.Close while worker active: %v", err)
		}
		if err := d.Close(); err != nil {
			t.Fatalf("d.Close while worker active: %v", err)
		}

		st := ctrl.Stats()
		if st.Running {
			t.Fatalf("expected Running=false after DB Close, got %+v", st)
		}
		if st.LastError != nil {
			t.Fatalf("expected clean LastError=nil after DB Close, got %v", st.LastError)
		}

		// Reopen and verify all 80 rows survived intact.
		reopenedDB, reopenedMgr := tieredCompactOpenDB(t, dir, false)
		defer func() {
			_ = reopenedMgr.Close()
			_ = reopenedDB.Close()
		}()
		reopenedCol, err := reopenedMgr.OpenCollection("ac3_race_close")
		if err != nil {
			t.Fatalf("OpenCollection after reopen: %v", err)
		}
		for i := 1; i <= totalRows; i++ {
			id := []byte(fmt.Sprintf("row-%06d", i))
			doc, getErr := reopenedCol.Get(id)
			if getErr != nil || len(doc) == 0 {
				t.Fatalf("Get(%s) after reopen: len=%d err=%v", id, len(doc), getErr)
			}
		}
	})
}
