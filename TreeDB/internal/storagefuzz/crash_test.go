package storagefuzz_test

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/internal/commitlog"
	"github.com/snissn/gomap/TreeDB/internal/durabilitycut"
	"github.com/snissn/gomap/TreeDB/internal/powerlossoracle"
	"github.com/snissn/gomap/TreeDB/internal/powerlossreopen"
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
	"github.com/snissn/gomap/TreeDB/internal/storagefuzz"
	"github.com/snissn/gomap/TreeDB/page"
)

type crashProfileConfig struct {
	name             string
	profile          treedb.Profile
	journalLanes     int
	pointerThreshold int
	forcePointers    bool
	indexOuterLeaves bool
	flushThreshold   int64
}

func buildCrashOptions(dir string, cfg crashProfileConfig) treedb.Options {
	opts := treedb.OptionsFor(cfg.profile, dir)
	opts.ChunkSize = 64 * 1024
	opts.DisableBackgroundPrune = true
	opts.BackgroundCheckpointInterval = -1
	opts.WALMaxSegmentBytes = 64 * 1024
	if cfg.profile != treedb.ProfileNoWALFast {
		opts.CommandWALSegmentTargetBytes = 4096
		if cfg.journalLanes > 0 {
			opts.JournalLanes = cfg.journalLanes
		}
	}
	if cfg.pointerThreshold > 0 {
		opts.ValueLog.PointerThreshold = cfg.pointerThreshold
	}
	opts.ValueLog.ForcePointers = cfg.forcePointers
	opts.IndexOuterLeavesInValueLog = cfg.indexOuterLeaves
	if cfg.flushThreshold > 0 {
		opts.FlushThreshold = cfg.flushThreshold
	}
	return opts
}

func verifyResolvedProfile(t testing.TB, db *treedb.DB, profile treedb.Profile, label string) map[string]string {
	t.Helper()
	stats := db.Stats()
	if stats == nil {
		t.Fatalf("%s: db.Stats() returned nil", label)
	}
	if got := stats["treedb.profile.resolved"]; got != string(profile) {
		t.Fatalf("%s: treedb.profile.resolved=%q want %q", label, got, string(profile))
	}
	wantWAL := "true"
	if profile == treedb.ProfileNoWALFast {
		wantWAL = "false"
	}
	if got := stats["treedb.command_wal.enabled"]; got != wantWAL {
		t.Fatalf("%s: treedb.command_wal.enabled=%q want %q", label, got, wantWAL)
	}
	return stats
}

type recordedHistoryStep struct {
	label   string
	durable bool
	barrier bool
	apply   func(*storagefuzz.Model)
}

func buildHistoryOracle(committed []recordedHistoryStep, inFlight *recordedHistoryStep) *storagefuzz.HistoryOracle {
	o := storagefuzz.NewHistoryOracle()
	for _, step := range committed {
		if step.barrier {
			o.RecordBarrier(step.label)
		} else {
			o.RecordWrite(step.label, step.durable, step.apply)
		}
	}
	if inFlight != nil && !inFlight.barrier && inFlight.apply != nil {
		o.RecordInFlightWrite(inFlight.label, inFlight.apply)
	}
	return o
}

func cloneHistorySteps(steps []recordedHistoryStep) []recordedHistoryStep {
	out := make([]recordedHistoryStep, len(steps))
	copy(out, steps)
	return out
}

func crashEventBelongsToRoot(root string, event durabilitycut.Event) bool {
	cleanRoot := filepath.Clean(root)
	check := func(p string) bool {
		if p == "" {
			return false
		}
		cleanP := filepath.Clean(p)
		if cleanP == cleanRoot {
			return true
		}
		rel, err := filepath.Rel(cleanRoot, cleanP)
		if err != nil {
			return false
		}
		return rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
	}
	if check(event.Root) || check(event.Path) || check(event.OldPath) || check(event.NewPath) || check(event.CreatedDirectory) {
		return true
	}
	for _, p := range event.Paths {
		if check(p) {
			return true
		}
	}
	return false
}

type capturedCutSnapshot struct {
	point            durabilitycut.Point
	occurrence       int
	sealedAppliedLSN uint64
	model            *powerlossoracle.Model
	oracle           *storagefuzz.HistoryOracle
	event            durabilitycut.Event
}

func readMetaRecordAppliedLSN(event durabilitycut.Event) (uint64, bool) {
	if event.Resource != durabilitycut.ResourceMeta || event.Path == "" {
		return 0, false
	}
	if (event.Offset != 0 && event.Offset != page.PageSize) || event.Length != page.PageSize {
		return 0, false
	}
	f, err := os.Open(event.Path)
	if err != nil {
		return 0, false
	}
	defer f.Close()
	buf := make([]byte, page.PageSize)
	if _, err := f.ReadAt(buf, event.Offset); err != nil {
		return 0, false
	}
	if !page.VerifyChecksumNonMutating(buf) || page.DecodeHeader(buf).PageID != uint64(event.Offset/page.PageSize) {
		return 0, false
	}
	meta, err := page.DecodeDurableMetaV1(buf[page.PageHeaderSize:])
	if err != nil {
		return 0, false
	}
	if _, err := f.ReadAt(buf, int64(meta.RootRecordPageID)*page.PageSize); err != nil {
		return 0, false
	}
	rec, err := rootpublication.DecodeDurableRootRecordV1(buf, meta.RootRecordPageID, meta.RootRecordDigest)
	if err != nil {
		return 0, false
	}
	return rec.AppliedCommandLSN, true
}

func requireUnappliedCommandWALEvidence(
	t testing.TB,
	model *powerlossoracle.Model,
	sealedAppliedLSN uint64,
	rwRes *powerlossreopen.Result,
	label string,
) {
	t.Helper()
	var walRelPaths []string
	for _, p := range model.StablePaths() {
		slashed := filepath.ToSlash(p)
		if strings.HasPrefix(slashed, "wal/commit-") && strings.HasSuffix(slashed, ".log") {
			walRelPaths = append(walRelPaths, slashed)
		}
	}
	if len(walRelPaths) == 0 {
		t.Fatalf("%s (ro=true): ErrRecoveryRequired returned without any stable Command WAL segments in image", label)
	}
	inspectDir := t.TempDir()
	if err := model.MaterializeStable(inspectDir); err != nil {
		t.Fatalf("%s (ro=true): MaterializeStable for WAL inspection: %v", label, err)
	}
	var maxCommandLSN uint64
	for _, rel := range walRelPaths {
		segPath := filepath.Join(inspectDir, filepath.FromSlash(rel))
		r, err := commitlog.NewReader(segPath)
		if err != nil {
			continue
		}
		for {
			lsn, err := r.ReadValidatedCommandFrameLSN()
			if err != nil {
				if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, commitlog.ErrCorrupt) {
					break
				}
				break
			}
			if lsn > maxCommandLSN {
				maxCommandLSN = lsn
			}
		}
		_ = r.Close()
	}
	if maxCommandLSN <= sealedAppliedLSN {
		t.Fatalf("%s (ro=true): ErrRecoveryRequired returned without unapplied Command WAL frames (max_wal_lsn=%d sealed_applied_lsn=%d segments=%v)",
			label, maxCommandLSN, sealedAppliedLSN, walRelPaths)
	}
	if rwRes != nil {
		durableLSN, _ := strconv.ParseUint(rwRes.Stats["treedb.command_wal.durable_wal_lsn"], 10, 64)
		if rwRes.AppliedLSN <= sealedAppliedLSN && durableLSN <= sealedAppliedLSN {
			t.Fatalf("%s (ro=true): ErrRecoveryRequired lacks RW recovery evidence (rw_applied_lsn=%d rw_durable_wal_lsn=%d sealed_applied_lsn=%d max_wal_lsn=%d)",
				label, rwRes.AppliedLSN, durableLSN, sealedAppliedLSN, maxCommandLSN)
		}
	}
}

func validateStableReopen(
	t testing.TB,
	model *powerlossoracle.Model,
	opts treedb.Options,
	profile treedb.Profile,
	oracle *storagefuzz.HistoryOracle,
	readOnly bool,
	sealedAppliedLSN uint64,
	rwRes *powerlossreopen.Result,
	label string,
) powerlossreopen.Result {
	t.Helper()
	res, db, closeFn, err := powerlossreopen.Stable(model, opts, readOnly)
	if err != nil {
		t.Fatalf("%s (ro=%t): powerlossreopen.Stable error: %v", label, readOnly, err)
	}
	defer func() {
		if closeFn != nil {
			if cerr := closeFn(); cerr != nil {
				t.Errorf("%s (ro=%t): closeFn error: %v", label, readOnly, cerr)
			}
		}
	}()
	if res.Rejected || res.Err != nil {
		// On Command WAL profiles, a ReadOnly reopen intentionally fails closed
		// with ErrRecoveryRequired ONLY when the stable crash image genuinely
		// contains unapplied WAL frames beyond the sealed root's AppliedCommandLSN.
		if readOnly && profile != treedb.ProfileNoWALFast && errors.Is(res.Err, treedb.ErrRecoveryRequired) {
			requireUnappliedCommandWALEvidence(t, model, sealedAppliedLSN, rwRes, label)
			return res
		}
		t.Fatalf("%s (ro=%t): reopen rejected=%t err=%v", label, readOnly, res.Rejected, res.Err)
	}
	if db == nil {
		t.Fatalf("%s (ro=%t): reopen returned nil DB without error", label, readOnly)
	}
	verifyResolvedProfile(t, db, profile, fmt.Sprintf("%s(ro=%t)", label, readOnly))
	gotMap := dumpDBMap(t, db)
	if err := oracle.ValidateRecovered(gotMap, storagefuzz.RecoveryCrash); err != nil {
		t.Fatalf("%s (ro=%t): ValidateRecovered failed: %v", label, readOnly, err)
	}
	return res
}

func validateLaneTransitionReopen(
	t testing.TB,
	model *powerlossoracle.Model,
	baseOpts treedb.Options,
	profile treedb.Profile,
	oracle *storagefuzz.HistoryOracle,
	targetLanes int,
	label string,
) {
	t.Helper()
	opts := baseOpts
	opts.JournalLanes = targetLanes
	res, db, closeFn, err := powerlossreopen.Stable(model, opts, false)
	if err != nil {
		t.Fatalf("%s (lanes=%d): powerlossreopen.Stable error: %v", label, targetLanes, err)
	}
	defer func() {
		if closeFn != nil {
			if cerr := closeFn(); cerr != nil {
				t.Errorf("%s (lanes=%d): closeFn error: %v", label, targetLanes, cerr)
			}
		}
	}()
	if res.Rejected || res.Err != nil {
		t.Fatalf("%s (lanes=%d): reopen rejected=%t err=%v", label, targetLanes, res.Rejected, res.Err)
	}
	verifyResolvedProfile(t, db, profile, fmt.Sprintf("%s(lanes=%d)", label, targetLanes))
	gotMap := dumpDBMap(t, db)
	if err := oracle.ValidateRecovered(gotMap, storagefuzz.RecoveryCrash); err != nil {
		t.Fatalf("%s (lanes=%d): ValidateRecovered failed: %v", label, targetLanes, err)
	}

	// Verify post-recovery writes and Checkpoint succeed after lane count transition.
	postKey := []byte(fmt.Sprintf("post-lane-transition/%d", targetLanes))
	postVal := bytes.Repeat([]byte("L"), 256)
	if err := db.SetSync(postKey, postVal); err != nil {
		t.Fatalf("%s (lanes=%d): post-crash SetSync: %v", label, targetLanes, err)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("%s (lanes=%d): post-crash Checkpoint: %v", label, targetLanes, err)
	}
	got, err := db.Get(postKey)
	if err != nil || !bytes.Equal(got, postVal) {
		t.Fatalf("%s (lanes=%d): post-crash Get mismatch len=%d err=%v", label, targetLanes, len(got), err)
	}
}

func runModeledPowerLossProfile(t *testing.T, cfg crashProfileConfig, maxSamplesPerCut int) {
	t.Helper()
	t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_GC", "1")

	dir := t.TempDir()
	opts := buildCrashOptions(dir, cfg)

	// Step 1: Checked, closed, sealed seed.
	var committed []recordedHistoryStep
	seedDB, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("%s: open seed: %v", cfg.name, err)
	}
	verifyResolvedProfile(t, seedDB, cfg.profile, cfg.name+"/seed")

	seedItems := []struct {
		k string
		v []byte
	}{
		{"seed/empty", []byte{}},
		{"seed/inline", []byte("seed-inline-value")},
		{"seed/pointer", bytes.Repeat([]byte("S"), 1024)},
	}
	for _, item := range seedItems {
		k := []byte(item.k)
		v := append([]byte(nil), item.v...)
		if err := seedDB.SetSync(k, v); err != nil {
			_ = seedDB.Close()
			t.Fatalf("%s: seed SetSync(%q): %v", cfg.name, item.k, err)
		}
		committed = append(committed, recordedHistoryStep{
			label:   "seed/SetSync/" + item.k,
			durable: true,
			apply: func(m *storagefuzz.Model) {
				m.Set(k, v)
			},
		})
	}
	if err := seedDB.Checkpoint(); err != nil {
		_ = seedDB.Close()
		t.Fatalf("%s: seed Checkpoint: %v", cfg.name, err)
	}
	committed = append(committed, recordedHistoryStep{label: "seed/Checkpoint", barrier: true})

	seedAppliedLSN, _ := strconv.ParseUint(seedDB.Stats()["treedb.applied_command_lsn"], 10, 64)
	seedOracle := buildHistoryOracle(committed, nil)
	if err := seedOracle.ValidateRecovered(dumpDBMap(t, seedDB), storagefuzz.RecoveryClean); err != nil {
		_ = seedDB.Close()
		t.Fatalf("%s: seed live check failed: %v", cfg.name, err)
	}
	if err := seedDB.Close(); err != nil {
		t.Fatalf("%s: seed Close: %v", cfg.name, err)
	}
	committed = append(committed, recordedHistoryStep{label: "seed/Close", barrier: true})

	// Step 2: Reopen the seeded DB before installing durabilitycut so Open's
	// INIT.LOCK acquisition/release on Windows never races with overlay capture.
	db, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("%s: reopen for workload: %v", cfg.name, err)
	}
	verifyResolvedProfile(t, db, cfg.profile, cfg.name+"/workload")

	// Capture stable baseline after Open releases INIT.LOCK (and includes any
	// fresh WAL segment headers opened for this session).
	model, err := powerlossoracle.Capture(dir)
	if err != nil {
		_ = db.Close()
		t.Fatalf("%s: powerlossoracle.Capture(seed): %v", cfg.name, err)
	}

	// Step 3: Install serialized durabilitycut observer and execute workload.
	var (
		mu              sync.Mutex
		observing       = true
		inFlight        *recordedHistoryStep
		latestSealedLSN = seedAppliedLSN
		pendingMetaLSN  uint64
		countsByPoint   = make(map[durabilitycut.Point]int)
		samplesByPoint  = make(map[durabilitycut.Point][]capturedCutSnapshot)
	)

	requiredPoints := []durabilitycut.Point{
		durabilitycut.BeforeDependencyFileSync,
		durabilitycut.AfterDependencyFileSync,
		durabilitycut.BeforeIndexDataSync,
		durabilitycut.AfterIndexDataSync,
		durabilitycut.BeforePublicationSealWrite,
		durabilitycut.AfterPublicationSealWrite,
		durabilitycut.BeforeMetaWrite,
		durabilitycut.AfterMetaWrite,
		durabilitycut.BeforeMetaSync,
		durabilitycut.AfterMetaSync,
	}
	if cfg.profile != treedb.ProfileNoWALFast {
		requiredPoints = append(requiredPoints,
			durabilitycut.BeforeWALOrAssetUnlink,
			durabilitycut.AfterWALOrAssetUnlink,
		)
	}
	requiredSet := make(map[durabilitycut.Point]bool, len(requiredPoints))
	for _, p := range requiredPoints {
		requiredSet[p] = true
	}

	restore := durabilitycut.Install(func(event durabilitycut.Event) error {
		if !crashEventBelongsToRoot(dir, event) {
			return nil
		}
		mu.Lock()
		defer mu.Unlock()
		if !observing {
			return nil
		}
		if err := model.Observe(dir, event); err != nil {
			return err
		}
		if event.Point == durabilitycut.AfterMetaWrite {
			if lsn, ok := readMetaRecordAppliedLSN(event); ok {
				pendingMetaLSN = lsn
			}
		} else if event.Point == durabilitycut.AfterMetaSync {
			if pendingMetaLSN > latestSealedLSN {
				latestSealedLSN = pendingMetaLSN
			}
		}
		if event.Point == "" {
			return nil
		}
		occ := countsByPoint[event.Point]
		countsByPoint[event.Point] = occ + 1
		if requiredSet[event.Point] {
			snap := capturedCutSnapshot{
				point:            event.Point,
				occurrence:       occ,
				sealedAppliedLSN: latestSealedLSN,
				model:            model.Clone(),
				oracle:           buildHistoryOracle(committed, inFlight),
				event:            event,
			}
			cur := samplesByPoint[event.Point]
			if maxSamplesPerCut <= 0 || len(cur) < maxSamplesPerCut {
				samplesByPoint[event.Point] = append(cur, snap)
			} else {
				// Always keep the first and most recent occurrence so both early
				// and late phases (e.g. second checkpoint / tail) are covered.
				cur[len(cur)-1] = snap
				samplesByPoint[event.Point] = cur
			}
		}
		return nil
	})
	var deactivateOnce sync.Once
	deactivate := func() {
		deactivateOnce.Do(func() {
			mu.Lock()
			observing = false
			mu.Unlock()
			restore()
		})
	}
	defer func() {
		deactivate()
		if db != nil {
			_ = db.Close()
		}
	}()

	ordinaryDurable := cfg.profile == treedb.ProfileCommandWALDurable
	runWrite := func(label string, durable bool, apply func(*storagefuzz.Model), execFn func() error) {
		t.Helper()
		step := recordedHistoryStep{label: label, durable: durable, apply: apply}
		mu.Lock()
		inFlight = &step
		mu.Unlock()
		err := execFn()
		mu.Lock()
		inFlight = nil
		if err == nil {
			committed = append(committed, step)
		}
		mu.Unlock()
		if err != nil {
			deactivate()
			t.Fatalf("%s: %s: %v", cfg.name, label, err)
		}
	}
	runCheckpoint := func(label string) {
		t.Helper()
		if err := db.Checkpoint(); err != nil {
			deactivate()
			t.Fatalf("%s: %s: %v", cfg.name, label, err)
		}
		mu.Lock()
		committed = append(committed, recordedHistoryStep{label: label, barrier: true})
		mu.Unlock()
	}

	// Phase 1: Multi-value writes (inline, empty, pointer-backed, and 36 KiB fanout payload).
	for i := 0; i < 6; i++ {
		k := []byte(fmt.Sprintf("phase1/ptr/%02d", i))
		v := (storagefuzz.ValueDesc{
			Class:   storagefuzz.ValVLogMedium,
			Pattern: storagefuzz.ValPatternStructured,
			Seed:    uint16(100 + i),
			Length:  2048,
		}).Materialize()
		runWrite(fmt.Sprintf("phase1/Set/%02d", i), ordinaryDurable, func(m *storagefuzz.Model) {
			m.Set(k, v)
		}, func() error {
			return db.Set(k, v)
		})
	}

	// Large 36 KiB payload straddling the 32 KiB multi-lane fanout threshold.
	largeKey := []byte("phase1/large-36k")
	largeVal := (storagefuzz.ValueDesc{
		Class:   storagefuzz.ValLargeLaneFanout,
		Pattern: storagefuzz.ValPatternCompressible,
		Seed:    42,
		Length:  storagefuzz.LargeLaneFanoutValueBytes,
	}).Materialize()
	runWrite("phase1/Set/large-36k", ordinaryDurable, func(m *storagefuzz.Model) {
		m.Set(largeKey, largeVal)
	}, func() error {
		return db.Set(largeKey, largeVal)
	})

	// Phase 2: Atomic Batch.WriteSync with mixed Set/Delete/DeleteRange.
	batchOps := []storagefuzz.BatchOp{
		{
			Kind: storagefuzz.BatchSet,
			Key:  []byte("phase2/batch/inline"),
			Value: storagefuzz.ValueDesc{
				Class:   storagefuzz.ValInline,
				Pattern: storagefuzz.ValPatternStructured,
				Seed:    7,
				Length:  24,
			},
		},
		{
			Kind: storagefuzz.BatchSet,
			Key:  []byte("phase2/batch/pointer"),
			Value: storagefuzz.ValueDesc{
				Class:   storagefuzz.ValVLogMedium,
				Pattern: storagefuzz.ValPatternIncompressible,
				Seed:    8,
				Length:  2048,
			},
		},
		{
			Kind: storagefuzz.BatchDelete,
			Key:  []byte("phase1/ptr/00"),
		},
	}
	runWrite("phase2/Batch.WriteSync", true, func(m *storagefuzz.Model) {
		m.ApplyBatch(batchOps)
	}, func() error {
		b := db.NewBatch()
		defer b.Close()
		for _, sub := range batchOps {
			var bErr error
			switch sub.Kind {
			case storagefuzz.BatchSet:
				bErr = b.Set(sub.Key, sub.Value.Materialize())
			case storagefuzz.BatchDelete:
				bErr = b.Delete(sub.Key)
			}
			if bErr != nil {
				return bErr
			}
		}
		return b.WriteSync()
	})

	// Phase 3: Checkpoint #1 (publishes root & retires covered WAL segments).
	runCheckpoint("phase3/Checkpoint#1")

	// Phase 4: New tail after Checkpoint #1 (triggers fresh WAL tail + segment rotation).
	for i := 0; i < 4; i++ {
		k := []byte(fmt.Sprintf("phase4/tail/%02d", i))
		v := bytes.Repeat([]byte{byte('a' + i)}, 1536)
		runWrite(fmt.Sprintf("phase4/Set/%02d", i), ordinaryDurable, func(m *storagefuzz.Model) {
			m.Set(k, v)
		}, func() error {
			return db.Set(k, v)
		})
	}
	syncTailKey := []byte("phase4/tail/sync")
	syncTailVal := bytes.Repeat([]byte("Z"), 2048)
	runWrite("phase4/SetSync", true, func(m *storagefuzz.Model) {
		m.Set(syncTailKey, syncTailVal)
	}, func() error {
		return db.SetSync(syncTailKey, syncTailVal)
	})

	// Phase 5: Checkpoint #2 (second root publication + WAL unlink/retirement).
	runCheckpoint("phase5/Checkpoint#2")

	deactivate()
	if err := db.Close(); err != nil {
		t.Fatalf("%s: close workload DB: %v", cfg.name, err)
	}
	db = nil

	// Step 3: Assert every required named cut point was reached and validate fresh RO & RW reopens.
	for _, point := range requiredPoints {
		count := countsByPoint[point]
		if count == 0 {
			t.Fatalf("%s: required durabilitycut point %q was never reached", cfg.name, point)
		}
		samples := samplesByPoint[point]
		if len(samples) == 0 {
			t.Fatalf("%s: required durabilitycut point %q had 0 captured snapshots", cfg.name, point)
		}
		for _, snap := range samples {
			label := fmt.Sprintf("%s/%s#%d", cfg.name, point, snap.occurrence)
			// Fresh independent RW image first to provide post-recovery evidence.
			rwRes := validateStableReopen(t, snap.model, opts, cfg.profile, snap.oracle, false, snap.sealedAppliedLSN, nil, label)
			// Fresh independent RO image.
			validateStableReopen(t, snap.model, opts, cfg.profile, snap.oracle, true, snap.sealedAppliedLSN, &rwRes, label)
		}
	}

	// Step 4: Lane-count reopen transitions (4->1 and 1->8) on representative crash cuts.
	if cfg.profile != treedb.ProfileNoWALFast {
		targetLanes := 0
		if cfg.journalLanes == 4 {
			targetLanes = 1 // 4 -> 1
		} else if cfg.journalLanes == 1 {
			targetLanes = 8 // 1 -> 8
		}
		if targetLanes > 0 {
			transitionPoints := []durabilitycut.Point{
				durabilitycut.AfterDependencyFileSync,
				durabilitycut.AfterMetaSync,
			}
			for _, pt := range transitionPoints {
				samples := samplesByPoint[pt]
				snap := samples[len(samples)-1]
				label := fmt.Sprintf("%s/%s#%d/%dto%d", cfg.name, pt, snap.occurrence, cfg.journalLanes, targetLanes)
				validateLaneTransitionReopen(t, snap.model, opts, cfg.profile, snap.oracle, targetLanes, label)
			}
		}
	}
}

func downgradeSyncCutPoint(event durabilitycut.Event) durabilitycut.Event {
	switch event.Point {
	case durabilitycut.AfterDependencyFileSync:
		event.Point = durabilitycut.BeforeDependencyFileSync
	case durabilitycut.AfterNewFileDirectorySync:
		event.Point = durabilitycut.BeforeNewFileDirectorySync
	case durabilitycut.AfterIndexDataSync:
		event.Point = durabilitycut.BeforeIndexDataSync
	case durabilitycut.AfterMetaSync:
		event.Point = durabilitycut.BeforeMetaSync
	case durabilitycut.AfterDeletionDirectorySync:
		event.Point = durabilitycut.BeforeDeletionDirectorySync
	}
	return event
}

func pathWithinDir(root, path string) bool {
	if path == "" {
		return false
	}
	cleanRoot := filepath.Clean(root)
	cleanPath := filepath.Clean(path)
	if cleanPath == cleanRoot {
		return true
	}
	rel, err := filepath.Rel(cleanRoot, cleanPath)
	if err != nil {
		return false
	}
	return rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

func runModeledPartialWritebackVariants(t *testing.T) {
	t.Helper()
	t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_GC", "1")

	dir := t.TempDir()
	opts := treedb.OptionsFor(treedb.ProfileNoWALFast, dir)
	opts.ChunkSize = 64 * 1024
	opts.DisableBackgroundPrune = true
	opts.BackgroundCheckpointInterval = -1
	opts.IndexPrimaryDirectory = true
	opts.ValueLog.PointerThreshold = 1
	opts.ValueLog.ForcePointers = true
	opts.IndexOuterLeavesInValueLog = true

	// Step 1: Open, seed, and checkpoint before capturing baseline on the live
	// sealed generation (matching TestPowerLossOracleCounterexampleNewMetaMissingClosure)
	// so format.json is already stable and not replaced across a close/reopen.
	db, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("open variant seed: %v", err)
	}
	verifyResolvedProfile(t, db, treedb.ProfileNoWALFast, "variants/seed")
	seedKey := []byte("variant/seed")
	seedVal := []byte("seed-stable-value")
	if err := db.SetSync(seedKey, seedVal); err != nil {
		_ = db.Close()
		t.Fatalf("seed SetSync: %v", err)
	}
	if err := db.Checkpoint(); err != nil {
		_ = db.Close()
		t.Fatalf("seed Checkpoint: %v", err)
	}
	baseSeq, err := strconv.ParseUint(db.Stats()["treedb.commit_seq"], 10, 64)
	if err != nil || baseSeq == 0 {
		_ = db.Close()
		t.Fatalf("seed commit_seq=%q err=%v", db.Stats()["treedb.commit_seq"], err)
	}
	oldModel := storagefuzz.NewModel()
	oldModel.Set(seedKey, seedVal)

	baseline, err := powerlossoracle.Capture(dir)
	if err != nil {
		_ = db.Close()
		t.Fatalf("Capture baseline: %v", err)
	}

	// Step 2: Observe all intervening namespace/identity transitions in both
	// observed (real sync boundaries) and unsynced (stable held at baseline,
	// volatile + namespace/replacement history preserved) until AfterMetaWrite
	// on index.db.primary.
	observed := baseline.Clone()
	unsynced := baseline.Clone()
	cutErr := errors.New("storagefuzz: stop at AfterMetaWrite")
	targetPrimary := filepath.Clean(filepath.Join(dir, "index.db.primary"))
	var (
		mu             sync.Mutex
		observing      = true
		cutCaptured    = false
		metaEvent      durabilitycut.Event
		snapshot       *powerlossoracle.Model
		actualSnapshot *powerlossoracle.Model
		depPaths       = make(map[string]bool)
	)
	restore := durabilitycut.Install(func(event durabilitycut.Event) error {
		if !crashEventBelongsToRoot(dir, event) {
			return nil
		}
		mu.Lock()
		defer mu.Unlock()
		if !observing {
			return nil
		}
		targetMeta := event.Point == durabilitycut.AfterMetaWrite &&
			event.Resource == durabilitycut.ResourceMeta &&
			filepath.Clean(event.Path) == targetPrimary
		if cutCaptured {
			if targetMeta {
				return cutErr
			}
			return nil
		}
		if err := observed.Observe(dir, event); err != nil {
			return err
		}
		if err := unsynced.Observe(dir, downgradeSyncCutPoint(event)); err != nil {
			return err
		}
		if event.Point == durabilitycut.AfterDependencyFileSync {
			for _, p := range event.Paths {
				rel, relErr := filepath.Rel(dir, p)
				if relErr == nil {
					depPaths[filepath.ToSlash(rel)] = true
				}
			}
		}
		if targetMeta {
			actual := observed.Clone()
			captured := unsynced.Clone()
			if err := captured.UseObservedTrace(actual); err != nil {
				return err
			}
			metaEvent = event
			snapshot = captured
			actualSnapshot = actual
			cutCaptured = true
			return cutErr
		}
		return nil
	})
	var deactivateOnce sync.Once
	deactivate := func() {
		deactivateOnce.Do(func() {
			mu.Lock()
			observing = false
			mu.Unlock()
			restore()
		})
	}
	defer deactivate()

	newModel := oldModel.Clone()
	for i := 0; i < 64; i++ {
		k := []byte(fmt.Sprintf("variant/ptr/%03d", i))
		v := bytes.Repeat([]byte{byte(i + 1)}, 2048)
		newModel.Set(k, v)
		if err := db.Set(k, v); err != nil {
			deactivate()
			_ = db.Close()
			t.Fatalf("stage Set(%d): %v", i, err)
		}
	}
	cpErr := db.Checkpoint()
	deactivate()
	_ = db.Close()
	if !cutCaptured || snapshot == nil || actualSnapshot == nil ||
		(!errors.Is(cpErr, cutErr) && !errors.Is(cpErr, treedb.ErrRecoveryRequired)) {
		t.Fatalf("did not stop cleanly at AfterMetaWrite: captured=%t err=%v", cutCaptured, cpErr)
	}

	// Keep already-synced ancillary leaf_vlog JSON manifests intact in the partial-writeback model.
	for _, p := range snapshot.VolatilePaths() {
		if strings.HasPrefix(filepath.ToSlash(p), "leaf_vlog/") && strings.HasSuffix(p, ".json") {
			actualDirty, err := actualSnapshot.ChangedRanges(p)
			if err != nil || len(actualDirty) != 0 {
				t.Fatalf("ancillary manifest was not already synced at authority cut: path=%s dirty=%v err=%v", p, actualDirty, err)
			}
			if err := snapshot.SyncFile(p); err != nil {
				t.Fatalf("SyncFile(%s): %v", p, err)
			}
		}
	}

	relPrimary, err := filepath.Rel(dir, metaEvent.Path)
	if err != nil {
		t.Fatalf("Rel(meta): %v", err)
	}
	relPrimary = filepath.ToSlash(relPrimary)
	changed, err := snapshot.ChangedRanges(relPrimary)
	if err != nil || len(changed) == 0 {
		t.Fatalf("ChangedRanges(%s): ranges=%v err=%v", relPrimary, changed, err)
	}
	metaEnd := metaEvent.Offset + metaEvent.Length
	var metaChanged, indexChanged []powerlossoracle.ByteRange
	for _, r := range changed {
		start, end := r.Offset, r.Offset+r.Length
		if start < metaEvent.Offset {
			beforeEnd := min(end, metaEvent.Offset)
			if beforeEnd > start {
				indexChanged = append(indexChanged, powerlossoracle.ByteRange{Offset: start, Length: beforeEnd - start})
			}
		}
		inStart, inEnd := max(start, metaEvent.Offset), min(end, metaEnd)
		if inEnd > inStart {
			metaChanged = append(metaChanged, powerlossoracle.ByteRange{Offset: inStart, Length: inEnd - inStart})
		}
		if end > metaEnd {
			afterStart := max(start, metaEnd)
			if end > afterStart {
				indexChanged = append(indexChanged, powerlossoracle.ByteRange{Offset: afterStart, Length: end - afterStart})
			}
		}
	}
	if len(metaChanged) == 0 || len(indexChanged) == 0 {
		t.Fatalf("expected separated meta and index ranges: meta=%v index=%v", metaChanged, indexChanged)
	}

	stablePaths := make(map[string]bool)
	for _, p := range snapshot.StablePaths() {
		stablePaths[p] = true
	}
	dependencies := []powerlossoracle.DirtyResource{{
		Kind:   powerlossoracle.ResourceIndex,
		ID:     "primary-bank-gen2",
		Path:   relPrimary,
		Ranges: indexChanged,
	}}
	depOrd := map[powerlossoracle.ResourceKind]int{}
	for _, p := range snapshot.VolatilePaths() {
		slashed := filepath.ToSlash(p)
		var kind powerlossoracle.ResourceKind
		switch {
		case slashed == "index.db":
			kind = powerlossoracle.ResourceIndex
		case strings.Contains(slashed, "value_vlog/") && depPaths[slashed]:
			kind = powerlossoracle.ResourceValueLog
		case strings.Contains(slashed, "leaf_vlog/") && depPaths[slashed]:
			kind = powerlossoracle.ResourceOuterLeaf
		default:
			continue
		}
		ranges, rErr := snapshot.ChangedRanges(p)
		if rErr != nil || len(ranges) == 0 {
			continue
		}
		depOrd[kind]++
		res := powerlossoracle.DirtyResource{
			Kind:   kind,
			ID:     fmt.Sprintf("%s-gen2-%03d", kind, depOrd[kind]),
			Path:   slashed,
			Ranges: ranges,
		}
		if !stablePaths[slashed] {
			res.NewName = true
			res.NamespaceDirs = []string{filepath.ToSlash(filepath.Dir(p))}
		}
		dependencies = append(dependencies, res)
	}

	var tornRange powerlossoracle.ByteRange
	for _, r := range metaChanged {
		if r.Length >= 2 {
			tornRange = r
			break
		}
	}
	if tornRange.Length < 2 {
		t.Fatalf("metaChanged has no range >= 2 bytes for torn boundary: %v", metaChanged)
	}
	tornPersisted := tornRange.Length / 2
	targetMeta := powerlossoracle.DirtyResource{
		Kind:   powerlossoracle.ResourceIndex,
		ID:     "target-meta-gen2",
		Path:   relPrimary,
		Ranges: metaChanged,
		Torn: []powerlossoracle.TornBoundary{{
			ID:        "meta-half",
			Format:    powerlossoracle.FormatMeta,
			Offset:    tornRange.Offset,
			Length:    tornRange.Length,
			Persisted: tornPersisted,
		}},
	}

	requiredFamilies := []powerlossoracle.VariantFamily{
		powerlossoracle.VariantSyncedOnly,
		powerlossoracle.VariantTargetMetaOnly,
		powerlossoracle.VariantOneMissingDependency,
		powerlossoracle.VariantFullWriteback,
		powerlossoracle.VariantTornFormat,
	}
	spec := powerlossoracle.CutSpec{
		ID:               "storagefuzz-after-meta-write",
		Point:            powerlossoracle.AfterMetaWrite,
		Occurrence:       0,
		Model:            snapshot,
		TargetMeta:       &targetMeta,
		Dependencies:     dependencies,
		RequiredFamilies: requiredFamilies,
		ExpectedByFamily: map[powerlossoracle.VariantFamily]powerlossoracle.ExpectedResult{
			powerlossoracle.VariantSyncedOnly:           powerlossoracle.ExpectedOldRoot,
			powerlossoracle.VariantTargetMetaOnly:       powerlossoracle.ExpectedOldRoot,
			powerlossoracle.VariantOneMissingDependency: powerlossoracle.ExpectedOldRoot,
			powerlossoracle.VariantDataWithoutNamespace: powerlossoracle.ExpectedOldRoot,
			powerlossoracle.VariantNamespaceWithoutData: powerlossoracle.ExpectedOldRoot,
			powerlossoracle.VariantFullWriteback:        powerlossoracle.ExpectedNewRoot,
			powerlossoracle.VariantTornFormat:           powerlossoracle.ExpectedOldRoot,
		},
		MaxVariants: 32,
	}

	completeResources := func(gen string) []powerlossoracle.Resource {
		return []powerlossoracle.Resource{
			{Kind: powerlossoracle.ResourceIndex, ID: gen + "-index", Stable: true, Live: true},
			{Kind: powerlossoracle.ResourceFreelist, ID: gen + "-freelist", Stable: true, Live: true},
			{Kind: powerlossoracle.ResourceValueLog, ID: gen + "-vlog", Stable: true, Live: true},
			{Kind: powerlossoracle.ResourceOuterLeaf, ID: gen + "-leaf", Stable: true, Live: true},
			{Kind: powerlossoracle.ResourceAuxiliary, ID: gen + "-aux", Stable: true, Live: true},
			{Kind: powerlossoracle.ResourceDirectory, ID: gen + "-dir", Stable: true, Live: true},
			{Kind: powerlossoracle.ResourceSeal, ID: gen + "-seal", Stable: true, Live: true},
			{Kind: powerlossoracle.ResourceCommandWAL, ID: gen + "-wal", Stable: true, Live: true},
		}
	}

	visited := 0
	coverage, err := powerlossoracle.VisitVariants(spec, func(v powerlossoracle.Variant) error {
		visited++
		for _, ro := range []bool{true, false} {
			res, reopened, closeFn, reopenErr := powerlossreopen.Stable(v.Model, opts, ro)
			if reopenErr != nil {
				return fmt.Errorf("%s (ro=%t): powerlossreopen.Stable error: %w", v.ID, ro, reopenErr)
			}
			var gotMap map[string][]byte
			if !res.Rejected && res.Err == nil && reopened != nil {
				verifyResolvedProfile(t, reopened, treedb.ProfileNoWALFast, fmt.Sprintf("%s(ro=%t)", v.ID, ro))
				gotMap = dumpDBMap(t, reopened)
			}
			if closeFn != nil {
				if cerr := closeFn(); cerr != nil {
					return fmt.Errorf("%s (ro=%t): closeFn error: %w", v.ID, ro, cerr)
				}
			}
			if res.Rejected || res.Err != nil || reopened == nil {
				return fmt.Errorf("%s (ro=%t): reopen rejected=%t err=%v", v.ID, ro, res.Rejected, res.Err)
			}

			wantSeq := baseSeq
			latestSealed := baseSeq
			wantModel := oldModel
			gens := []powerlossoracle.Generation{{
				Sequence:    baseSeq,
				Recoverable: true,
				Resources:   completeResources("base"),
			}}
			switch v.Expected {
			case powerlossoracle.ExpectedOldRoot:
				wantSeq = baseSeq
				latestSealed = baseSeq
				wantModel = oldModel
			case powerlossoracle.ExpectedNewRoot:
				wantSeq = baseSeq + 1
				latestSealed = baseSeq + 1
				wantModel = newModel
				gens = append(gens, powerlossoracle.Generation{
					Sequence:    baseSeq + 1,
					Recoverable: true,
					Resources:   completeResources("new"),
				})
			default:
				return fmt.Errorf("%s (ro=%t): unexpected variant expectation %q", v.ID, ro, v.Expected)
			}
			if res.CommitSeq != wantSeq {
				return fmt.Errorf("%s (ro=%t): commit_seq=%d want %d (expected=%s)", v.ID, ro, res.CommitSeq, wantSeq, v.Expected)
			}
			if err := wantModel.EqualMap(gotMap); err != nil {
				return fmt.Errorf("%s (ro=%t): recovered map does not match %s: %w", v.ID, ro, v.Expected, err)
			}
			scenario := powerlossoracle.Scenario{
				Name:                 v.ID,
				Cut:                  powerlossoracle.AfterMetaWrite,
				Generations:          gens,
				LatestSealedSequence: latestSealed,
				SelectedSequence:     res.CommitSeq,
				OpenedSequence:       res.CommitSeq,
				OpenedAppliedLSN:     res.AppliedLSN,
				ReopenAttempted:      true,
				ReopenRejected:       res.Rejected,
			}
			if err := scenario.Validate(); err != nil {
				return fmt.Errorf("%s (ro=%t): Scenario.Validate: %w", v.ID, ro, err)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("VisitVariants failed: %v", err)
	}
	if visited == 0 || coverage.Generated != visited {
		t.Fatalf("VisitVariants visited=%d generated=%d", visited, coverage.Generated)
	}
	for _, fam := range requiredFamilies {
		if coverage.ByFamily[fam] == 0 {
			t.Fatalf("required variant family %s was not generated (coverage=%+v)", fam, coverage.ByFamily)
		}
	}
}

func runModeledStableChildFreshRoot(t *testing.T) {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("modeled generic parent-directory barriers are unavailable on Windows")
	}
	t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_GC", "1")

	parentDir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatalf("EvalSymlinks(TempDir): %v", err)
	}
	const childRel = "childdb"
	childDir := filepath.Join(parentDir, childRel)

	// Capture the empty parent directory BEFORE creating/sealing childDir so
	// the child-directory creation barrier is genuinely part of the modeled namespace.
	model, err := powerlossoracle.Capture(parentDir)
	if err != nil {
		t.Fatalf("Capture(parentDir): %v", err)
	}

	cfg := crashProfileConfig{
		name:             "stable-child/durable",
		profile:          treedb.ProfileCommandWALDurable,
		journalLanes:     1,
		pointerThreshold: 64,
		indexOuterLeaves: true,
	}
	opts := buildCrashOptions(childDir, cfg)

	cleanParent := filepath.Clean(parentDir)
	var (
		mu                    sync.Mutex
		observing             = true
		beforeChildDirBarrier *powerlossoracle.Model
		afterChildDirBarrier  *powerlossoracle.Model
	)
	restore := durabilitycut.Install(func(event durabilitycut.Event) error {
		if event.Path != "" && !pathWithinDir(parentDir, event.Path) {
			// Writable open conservatively repairs ancestors above the modeled
			// parent. That parent was captured as the stable oracle root, so its
			// own ancestor barriers are outside this crash image.
			return nil
		}
		if !crashEventBelongsToRoot(parentDir, event) {
			return nil
		}
		mu.Lock()
		defer mu.Unlock()
		if !observing {
			return nil
		}
		if err := model.Observe(parentDir, event); err != nil {
			return err
		}
		if event.Point == durabilitycut.BeforeNewFileDirectorySync && filepath.Clean(event.Path) == cleanParent && beforeChildDirBarrier == nil {
			beforeChildDirBarrier = model.Clone()
		}
		if event.Point == durabilitycut.AfterNewFileDirectorySync && filepath.Clean(event.Path) == cleanParent && afterChildDirBarrier == nil {
			afterChildDirBarrier = model.Clone()
		}
		return nil
	})
	var deactivateOnce sync.Once
	deactivate := func() {
		deactivateOnce.Do(func() {
			mu.Lock()
			observing = false
			mu.Unlock()
			restore()
		})
	}
	defer deactivate()

	db, err := treedb.Open(opts)
	if err != nil {
		deactivate()
		t.Fatalf("Open fresh child DB: %v", err)
	}
	verifyResolvedProfile(t, db, cfg.profile, cfg.name)
	mu.Lock()
	preBarrierSnap := beforeChildDirBarrier
	postBarrierSnap := afterChildDirBarrier
	mu.Unlock()
	deactivate()
	if err := db.Close(); err != nil {
		t.Fatalf("child Close: %v", err)
	}
	if preBarrierSnap == nil || postBarrierSnap == nil {
		t.Fatalf("fresh child DB did not exercise parent-directory creation barrier (before=%t after=%t)", preBarrierSnap != nil, postBarrierSnap != nil)
	}

	// Verify childdb is absent before the parent-directory barrier and present
	// after it, and that StableChild fails closed for RO and recovers cleanly
	// for RW at both cuts (matching TestPowerLossCertificationFreshFlat* semantics).
	checkBarrierCut := func(name string, snap *powerlossoracle.Model, wantChildDir bool) {
		t.Helper()
		img := t.TempDir()
		if err := snap.MaterializeStable(img); err != nil {
			t.Fatalf("%s: MaterializeStable: %v", name, err)
		}
		info, statErr := os.Stat(filepath.Join(img, childRel))
		if wantChildDir {
			if statErr != nil || !info.IsDir() {
				t.Fatalf("%s: expected child directory %q after parent-directory barrier (statErr=%v)", name, childRel, statErr)
			}
		} else if !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("%s: child directory %q unexpectedly durable before parent-directory barrier (statErr=%v)", name, childRel, statErr)
		}

		// ReadOnly reopen must reject uninitialized/absent child root.
		roRes, roDB, roClose, err := powerlossreopen.StableChild(snap, childRel, opts, true)
		if err != nil {
			t.Fatalf("%s: StableChild(ro=true) error: %v", name, err)
		}
		if roClose != nil {
			if cerr := roClose(); cerr != nil {
				t.Fatalf("%s: StableChild(ro=true) closeFn: %v", name, cerr)
			}
		}
		if !roRes.Rejected || roDB != nil {
			t.Fatalf("%s: StableChild(ro=true) unexpectedly succeeded on uninitialized child root", name)
		}

		// Writable reopen must recover cleanly and be durably writable.
		rwRes, rwDB, rwClose, err := powerlossreopen.StableChild(snap, childRel, opts, false)
		if err != nil {
			t.Fatalf("%s: StableChild(ro=false) error: %v", name, err)
		}
		if rwRes.Rejected || rwRes.Err != nil || rwDB == nil {
			_ = rwClose()
			t.Fatalf("%s: StableChild(ro=false) rejected=%t err=%v", name, rwRes.Rejected, rwRes.Err)
		}
		verifyResolvedProfile(t, rwDB, cfg.profile, name+"/rw")
		if err := storagefuzz.NewModel().EqualMap(dumpDBMap(t, rwDB)); err != nil {
			_ = rwClose()
			t.Fatalf("%s: StableChild(ro=false) expected empty fresh DB: %v", name, err)
		}
		k := []byte("child/recovered/" + name)
		v := bytes.Repeat([]byte("C"), 512)
		if err := rwDB.SetSync(k, v); err != nil {
			_ = rwClose()
			t.Fatalf("%s: recovered SetSync: %v", name, err)
		}
		if err := rwDB.Checkpoint(); err != nil {
			_ = rwClose()
			t.Fatalf("%s: recovered Checkpoint: %v", name, err)
		}
		got, err := rwDB.Get(k)
		if err != nil || !bytes.Equal(got, v) {
			_ = rwClose()
			t.Fatalf("%s: recovered Get mismatch len=%d err=%v", name, len(got), err)
		}
		if err := rwClose(); err != nil {
			t.Fatalf("%s: StableChild(ro=false) closeFn: %v", name, err)
		}
	}

	checkBarrierCut("before-parent-dir-sync", preBarrierSnap, false)
	checkBarrierCut("after-parent-dir-sync", postBarrierSnap, true)
}

func TestStorageCutMatrixSmoke(t *testing.T) {
	profiles := []crashProfileConfig{
		{
			name:             "command_wal_durable/lanes=1",
			profile:          treedb.ProfileCommandWALDurable,
			journalLanes:     1,
			pointerThreshold: 64,
			indexOuterLeaves: true,
		},
		{
			name:             "command_wal_relaxed/lanes=4",
			profile:          treedb.ProfileCommandWALRelaxed,
			journalLanes:     4,
			pointerThreshold: 64,
			indexOuterLeaves: true,
		},
		{
			name:             "no_wal_fast",
			profile:          treedb.ProfileNoWALFast,
			pointerThreshold: 64,
			indexOuterLeaves: true,
		},
	}

	for _, cfg := range profiles {
		cfg := cfg
		t.Run(cfg.name, func(t *testing.T) {
			runModeledPowerLossProfile(t, cfg, 1)
		})
	}

	t.Run("PartialWritebackVariants", func(t *testing.T) {
		runModeledPartialWritebackVariants(t)
	})

	t.Run("StableChildFreshRoot", func(t *testing.T) {
		runModeledStableChildFreshRoot(t)
	})
}

func TestStorageCutMatrix(t *testing.T) {
	if os.Getenv("TREEDB_STORAGEFUZZ_STRESS") != "1" {
		t.Skip("set TREEDB_STORAGEFUZZ_STRESS=1 to run the full modeled power-loss cut sweep")
	}

	profiles := []crashProfileConfig{
		{
			name:             "command_wal_durable/lanes=1/force_ptrs",
			profile:          treedb.ProfileCommandWALDurable,
			journalLanes:     1,
			pointerThreshold: 1,
			forcePointers:    true,
			indexOuterLeaves: true,
			flushThreshold:   32 << 10,
		},
		{
			name:             "command_wal_durable/lanes=4",
			profile:          treedb.ProfileCommandWALDurable,
			journalLanes:     4,
			pointerThreshold: 64,
			indexOuterLeaves: true,
			flushThreshold:   32 << 10,
		},
		{
			name:             "command_wal_relaxed/lanes=4/force_ptrs",
			profile:          treedb.ProfileCommandWALRelaxed,
			journalLanes:     4,
			pointerThreshold: 1,
			forcePointers:    true,
			indexOuterLeaves: true,
			flushThreshold:   32 << 10,
		},
		{
			name:             "no_wal_fast/force_ptrs",
			profile:          treedb.ProfileNoWALFast,
			pointerThreshold: 1,
			forcePointers:    true,
			indexOuterLeaves: true,
			flushThreshold:   32 << 10,
		},
	}

	for _, cfg := range profiles {
		cfg := cfg
		t.Run(cfg.name, func(t *testing.T) {
			runModeledPowerLossProfile(t, cfg, 8)
		})
	}
}

// -----------------------------------------------------------------------------
// Driver 3: Separate Damaged-Format Conformance Control
// -----------------------------------------------------------------------------

func encodeRawKVSetCommand(t testing.TB, key, val []byte, lsn uint64, durable bool) commitlog.CommandEnvelope {
	t.Helper()
	payload, err := commitlog.EncodeRawKVBatchPayload([]commitlog.RawKVOperation{{
		Op:    commitlog.RawKVOpSet,
		Key:   key,
		Value: val,
	}})
	if err != nil {
		t.Fatalf("EncodeRawKVBatchPayload: %v", err)
	}
	class := commitlog.CommandDurabilityRelaxed
	if durable {
		class = commitlog.CommandDurabilityDurable
	}
	return commitlog.CommandEnvelope{
		Version:         commitlog.CommandFrameVersionV2,
		LSN:             lsn,
		DurabilityClass: class,
		Kind:            commitlog.CommandKindRawKVBatch,
		Scope:           commitlog.CommandScopeRawKV,
		PayloadFormat:   commitlog.PayloadFormatRawKVBatchV1,
		Payload:         payload,
	}
}

func nextUnusedWALSeq(t testing.TB, walDir string, lane int) uint64 {
	t.Helper()
	entries, err := os.ReadDir(walDir)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("ReadDir(%s): %v", walDir, err)
	}
	var maxSeq uint64
	prefix := fmt.Sprintf("commit-l%d-", lane)
	for _, e := range entries {
		name := e.Name()
		if !strings.HasPrefix(name, prefix) || !strings.HasSuffix(name, ".log") {
			continue
		}
		numStr := strings.TrimSuffix(strings.TrimPrefix(name, prefix), ".log")
		seq, err := strconv.ParseUint(numStr, 10, 64)
		if err == nil && seq > maxSeq {
			maxSeq = seq
		}
	}
	return maxSeq + 1
}

// TestStorageDamagedFormat verifies format-aware corruption controls on sealed
// fixtures, explicitly separate from power-loss assertions.
func TestStorageDamagedFormat(t *testing.T) {
	t.Run("CoveredVsUncoveredTerminalExtent", func(t *testing.T) {
		dir := t.TempDir()
		segPath := filepath.Join(dir, commitlog.CommandSegmentName(0, 1))
		w, err := commitlog.NewWriter(segPath)
		if err != nil {
			t.Fatalf("NewWriter: %v", err)
		}
		env1 := encodeRawKVSetCommand(t, []byte("dmg/k1"), []byte("v1"), 1, true)
		if err := w.AppendCommand(env1); err != nil {
			_ = w.Close()
			t.Fatalf("AppendCommand(1): %v", err)
		}
		if err := w.Flush(); err != nil {
			_ = w.Close()
			t.Fatalf("Flush(1): %v", err)
		}
		info1, err := os.Stat(segPath)
		if err != nil {
			_ = w.Close()
			t.Fatalf("Stat(1): %v", err)
		}
		completeEnd := info1.Size()

		// Append a terminal relaxed frame (LSN=2) and truncate its final 6 bytes
		// to produce a recognizable incomplete terminal extent.
		env2 := encodeRawKVSetCommand(t, []byte("dmg/k2"), bytes.Repeat([]byte("T"), 256), 2, false)
		if err := w.AppendCommand(env2); err != nil {
			_ = w.Close()
			t.Fatalf("AppendCommand(2): %v", err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close writer: %v", err)
		}
		info2, err := os.Stat(segPath)
		if err != nil {
			t.Fatalf("Stat(2): %v", err)
		}
		if err := os.Truncate(segPath, info2.Size()-6); err != nil {
			t.Fatalf("Truncate torn tail: %v", err)
		}
		tornBytes, err := os.ReadFile(segPath)
		if err != nil {
			t.Fatalf("ReadFile(torn): %v", err)
		}

		// 1. Uncovered terminal extent (InitialLSN=1 < tailLSN=2) must fail closed
		// without mutating the on-disk segment.
		if p, err := commitlog.OpenCommandJournalPool(dir, commitlog.CommandJournalPoolOptions{
			CommandJournalOptions:           commitlog.CommandJournalOptions{InitialLSN: 1},
			Lanes:                           2,
			AllowCoveredActiveTerminalTails: true,
		}); err == nil {
			_ = p.Close()
			t.Fatalf("uncovered terminal extent unexpectedly succeeded")
		}
		afterUncovered, err := os.ReadFile(segPath)
		if err != nil || !bytes.Equal(afterUncovered, tornBytes) {
			t.Fatalf("uncovered terminal extent mutated segment on disk (err=%v)", err)
		}

		// 2. Covered terminal extent (InitialLSN=2 >= tailLSN=2) with
		// AllowCoveredActiveTerminalTails=true must repair in place to completeEnd.
		repaired, err := commitlog.OpenCommandJournalPool(dir, commitlog.CommandJournalPoolOptions{
			CommandJournalOptions:           commitlog.CommandJournalOptions{InitialLSN: 2},
			Lanes:                           2,
			AllowCoveredActiveTerminalTails: true,
		})
		if err != nil {
			t.Fatalf("covered terminal extent repair failed: %v", err)
		}
		infoAfter, err := os.Stat(segPath)
		if err != nil {
			_ = repaired.Close()
			t.Fatalf("Stat(repaired): %v", err)
		}
		if infoAfter.Size() != completeEnd {
			_ = repaired.Close()
			t.Fatalf("repaired size=%d want %d", infoAfter.Size(), completeEnd)
		}
		if err := repaired.Close(); err != nil {
			t.Fatalf("Close repaired pool: %v", err)
		}
	})

	t.Run("InteriorCorruptionFailsClosed", func(t *testing.T) {
		dir := t.TempDir()
		opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, dir)
		opts.DisableBackgroundPrune = true
		opts.BackgroundCheckpointInterval = -1

		// Build a sealed DB fixture.
		db, err := treedb.Open(opts)
		if err != nil {
			t.Fatalf("Open seed: %v", err)
		}
		if err := db.SetSync([]byte("sealed/base"), []byte("base-val")); err != nil {
			_ = db.Close()
			t.Fatalf("SetSync base: %v", err)
		}
		if err := db.Checkpoint(); err != nil {
			_ = db.Close()
			t.Fatalf("Checkpoint base: %v", err)
		}
		appliedLSN, err := strconv.ParseUint(db.Stats()["treedb.applied_command_lsn"], 10, 64)
		if err != nil {
			_ = db.Close()
			t.Fatalf("parse applied_command_lsn: %v", err)
		}
		if err := db.Close(); err != nil {
			t.Fatalf("Close seed: %v", err)
		}

		// Append two unapplied frames (LSN applied+1, applied+2) to a WAL segment,
		// then corrupt the payload of the INTERIOR frame (applied+1) while leaving
		// the subsequent frame (applied+2) intact.
		walDir := filepath.Join(dir, "wal")
		if err := os.MkdirAll(walDir, 0o755); err != nil {
			t.Fatalf("MkdirAll(wal): %v", err)
		}
		seq := nextUnusedWALSeq(t, walDir, 0)
		segPath := filepath.Join(walDir, commitlog.CommandSegmentName(0, seq))
		w, err := commitlog.NewWriter(segPath)
		if err != nil {
			t.Fatalf("NewWriter(%s): %v", segPath, err)
		}
		if err := w.AppendCommand(encodeRawKVSetCommand(t, []byte("interior/k1"), bytes.Repeat([]byte("A"), 128), appliedLSN+1, true)); err != nil {
			_ = w.Close()
			t.Fatalf("AppendCommand(1): %v", err)
		}
		if err := w.Flush(); err != nil {
			_ = w.Close()
			t.Fatalf("Flush(1): %v", err)
		}
		info1, err := os.Stat(segPath)
		if err != nil {
			_ = w.Close()
			t.Fatalf("Stat(1): %v", err)
		}
		if err := w.AppendCommand(encodeRawKVSetCommand(t, []byte("interior/k2"), []byte("intact-second-frame"), appliedLSN+2, true)); err != nil {
			_ = w.Close()
			t.Fatalf("AppendCommand(2): %v", err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close writer: %v", err)
		}

		raw, err := os.ReadFile(segPath)
		if err != nil {
			t.Fatalf("ReadFile: %v", err)
		}
		// Flip a byte inside frame 1's payload (well before info1.Size()).
		corruptIdx := info1.Size() - 16
		if corruptIdx < 8 {
			t.Fatalf("unexpected short frame 1 size=%d", info1.Size())
		}
		raw[corruptIdx] ^= 0xff
		if err := os.WriteFile(segPath, raw, 0o600); err != nil {
			t.Fatalf("WriteFile corrupted interior: %v", err)
		}

		// Public reopen must reject interior corruption rather than skipping frame 1
		// or silently discarding a durable interior frame.
		if reopened, openErr := treedb.Open(opts); openErr == nil {
			_ = reopened.Close()
			t.Fatalf("treedb.Open unexpectedly succeeded on interior-corrupted WAL segment")
		}
		after, err := os.ReadFile(segPath)
		if err != nil || !bytes.Equal(after, raw) {
			t.Fatalf("failed reopen mutated interior-corrupted segment (err=%v)", err)
		}
	})

	t.Run("IncompleteRelaxedSuffixOnRetiredLane", func(t *testing.T) {
		dir := t.TempDir()
		opts4 := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, dir)
		opts4.JournalLanes = 4
		opts4.DisableBackgroundPrune = true
		opts4.BackgroundCheckpointInterval = -1

		// Seal a 4-lane fixture.
		db, err := treedb.Open(opts4)
		if err != nil {
			t.Fatalf("Open 4-lane seed: %v", err)
		}
		if err := db.SetSync([]byte("retired/base"), []byte("base-ok")); err != nil {
			_ = db.Close()
			t.Fatalf("SetSync base: %v", err)
		}
		if err := db.Checkpoint(); err != nil {
			_ = db.Close()
			t.Fatalf("Checkpoint base: %v", err)
		}
		appliedLSN, err := strconv.ParseUint(db.Stats()["treedb.applied_command_lsn"], 10, 64)
		if err != nil {
			_ = db.Close()
			t.Fatalf("parse applied_command_lsn: %v", err)
		}
		if err := db.Close(); err != nil {
			t.Fatalf("Close 4-lane seed: %v", err)
		}

		walDir := filepath.Join(dir, "wal")
		if err := os.MkdirAll(walDir, 0o755); err != nil {
			t.Fatalf("MkdirAll(wal): %v", err)
		}

		// Lane 0: valid durable frame at appliedLSN+1.
		seq0 := nextUnusedWALSeq(t, walDir, 0)
		w0, err := commitlog.NewWriter(filepath.Join(walDir, commitlog.CommandSegmentName(0, seq0)))
		if err != nil {
			t.Fatalf("NewWriter lane 0: %v", err)
		}
		if err := w0.AppendCommand(encodeRawKVSetCommand(t, []byte("retired/lane0-ok"), []byte("v-lane0"), appliedLSN+1, true)); err != nil {
			_ = w0.Close()
			t.Fatalf("lane 0 append: %v", err)
		}
		if err := w0.Close(); err != nil {
			t.Fatalf("lane 0 close: %v", err)
		}

		// Lane 1 (will be retired on 4->1 reopen): valid relaxed frame at appliedLSN+2
		// followed by a truncated incomplete relaxed frame at appliedLSN+3.
		seq1 := nextUnusedWALSeq(t, walDir, 1)
		lane1Path := filepath.Join(walDir, commitlog.CommandSegmentName(1, seq1))
		w1, err := commitlog.NewWriter(lane1Path)
		if err != nil {
			t.Fatalf("NewWriter lane 1: %v", err)
		}
		if err := w1.AppendCommand(encodeRawKVSetCommand(t, []byte("retired/lane1-ok"), []byte("v-lane1"), appliedLSN+2, false)); err != nil {
			_ = w1.Close()
			t.Fatalf("lane 1 append valid: %v", err)
		}
		if err := w1.AppendCommand(encodeRawKVSetCommand(t, []byte("retired/lane1-torn"), bytes.Repeat([]byte("R"), 256), appliedLSN+3, false)); err != nil {
			_ = w1.Close()
			t.Fatalf("lane 1 append torn candidate: %v", err)
		}
		if err := w1.Close(); err != nil {
			t.Fatalf("lane 1 close: %v", err)
		}
		info1, err := os.Stat(lane1Path)
		if err != nil {
			t.Fatalf("Stat lane 1: %v", err)
		}
		if err := os.Truncate(lane1Path, info1.Size()-8); err != nil {
			t.Fatalf("Truncate lane 1 suffix: %v", err)
		}

		// Reopen with JournalLanes=1 (retiring lane 1): contiguous prefix
		// (base, lane0-ok, lane1-ok) must replay cleanly while the incomplete
		// relaxed suffix (lane1-torn) is discarded.
		opts1 := opts4
		opts1.JournalLanes = 1
		reopened, err := treedb.Open(opts1)
		if err != nil {
			t.Fatalf("reopen 4->1 with incomplete relaxed suffix on retired lane: %v", err)
		}
		defer func() {
			if reopened != nil {
				_ = reopened.Close()
			}
		}()

		wantPresent := map[string]string{
			"retired/base":     "base-ok",
			"retired/lane0-ok": "v-lane0",
			"retired/lane1-ok": "v-lane1",
		}
		gotMap := dumpDBMap(t, reopened)
		if len(gotMap) != len(wantPresent) {
			keys := make([]string, 0, len(gotMap))
			for k := range gotMap {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			t.Fatalf("recovered keys=%v want exact %v", keys, wantPresent)
		}
		for k, wv := range wantPresent {
			if gv, ok := gotMap[k]; !ok || string(gv) != wv {
				t.Fatalf("key %q got=%q (ok=%t) want %q", k, gv, ok, wv)
			}
		}
		if _, exists := gotMap["retired/lane1-torn"]; exists {
			t.Fatalf("incomplete relaxed suffix key retired/lane1-torn unexpectedly appeared")
		}

		// Post-recovery write + Checkpoint + reopen must succeed cleanly.
		if err := reopened.SetSync([]byte("retired/post"), []byte("after-repair")); err != nil {
			t.Fatalf("post-recovery SetSync: %v", err)
		}
		if err := reopened.Checkpoint(); err != nil {
			t.Fatalf("post-recovery Checkpoint: %v", err)
		}
		if err := reopened.Close(); err != nil {
			t.Fatalf("Close reopened: %v", err)
		}
		reopened = nil

		finalDB, err := treedb.Open(opts1)
		if err != nil {
			t.Fatalf("final reopen: %v", err)
		}
		defer finalDB.Close()
		gotPost, err := finalDB.Get([]byte("retired/post"))
		if err != nil || string(gotPost) != "after-repair" {
			t.Fatalf("final Get(retired/post)=%q err=%v want after-repair", gotPost, err)
		}
	})
}
