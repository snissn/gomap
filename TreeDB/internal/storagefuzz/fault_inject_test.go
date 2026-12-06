package storagefuzz_test

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/internal/durabilitycut"
	"github.com/snissn/gomap/TreeDB/internal/storagefuzz"
	"go.uber.org/goleak"
)

type faultTriggerKind uint8

const (
	faultTriggerSetSync faultTriggerKind = iota
	faultTriggerBatchWriteSync
	faultTriggerCheckpoint
)

type faultInjectCase struct {
	name              string
	profile           treedb.Profile
	memtableMode      string
	point             durabilitycut.Point
	resource          durabilitycut.Resource
	requirePathSubstr string
	trigger           faultTriggerKind
	injectedErr       error
	postMetaBoundary  bool
}

func eventHasPathSubstr(event durabilitycut.Event, substr string) bool {
	if substr == "" {
		return true
	}
	if strings.Contains(event.Path, substr) {
		return true
	}
	for _, p := range event.Paths {
		if strings.Contains(p, substr) {
			return true
		}
	}
	return false
}

func buildFaultInjectOptions(dir string, profile treedb.Profile, memtableMode string) treedb.Options {
	opts := treedb.OptionsFor(profile, dir)
	if memtableMode != "" {
		opts.MemtableMode = memtableMode
		if memtableMode == "cow_btree" || memtableMode == "cow_ordered" {
			opts.COWMemtableLimits = treedb.DefaultCOWMemtableLimits()
		}
	}
	opts.ChunkSize = 64 * 1024
	opts.DisableBackgroundPrune = true
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	opts.BackgroundIndexVacuumInterval = -1
	opts.BackgroundStorageCompactionInterval = -1
	opts.WALMaxSegmentBytes = 64 * 1024
	opts.ValueLog.PointerThreshold = 64
	opts.IndexOuterLeavesInValueLog = true
	opts.IndexInternalBaseDelta = false
	if profile != treedb.ProfileNoWALFast {
		opts.CommandWALSegmentTargetBytes = 16 * 1024
		opts.JournalLanes = 2
	}
	return opts
}

func openFaultInjectDB(t testing.TB, dir string, profile treedb.Profile, memtableMode, label string) *treedb.DB {
	t.Helper()
	opts := buildFaultInjectOptions(dir, profile, memtableMode)
	db, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("%s: treedb.Open(%s/%s): %v", label, profile, memtableMode, err)
	}
	closeOnFail := true
	defer func() {
		if closeOnFail {
			_ = db.Close()
		}
	}()
	stats := verifyResolvedProfile(t, db, profile, label)
	if memtableMode != "" {
		if got := stats["treedb.cache.memtable_mode"]; got != memtableMode {
			t.Fatalf("%s: treedb.cache.memtable_mode=%q want %q", label, got, memtableMode)
		}
	}
	closeOnFail = false
	return db
}

func runFaultInjectCase(t *testing.T, tc faultInjectCase, seed int64) {
	t.Helper()
	defer goleak.VerifyNone(t,
		goleak.IgnoreCurrent(),
		goleak.IgnoreAnyFunction("github.com/snissn/gomap/TreeDB/internal/memtable.(*HashSortedIndexer).sharedLoop"),
	)

	dir := t.TempDir()
	db := openFaultInjectDB(t, dir, tc.profile, tc.memtableMode, tc.name+"/init")
	defer func() {
		if db != nil {
			_ = db.Close()
		}
	}()

	oracle := storagefuzz.NewHistoryOracle()

	// 1. Seed a durable baseline spanning empty, inline, and value-log pointer keys.
	baseEmptyK := []byte("fault/base/empty")
	baseInlineK := []byte("fault/base/inline")
	baseInlineV := []byte(fmt.Sprintf("inline-seed-%d", seed))
	basePtrK := []byte("fault/base/ptr")
	basePtrV := (storagefuzz.ValueDesc{
		Class:   storagefuzz.ValVLogMedium,
		Pattern: storagefuzz.ValPatternStructured,
		Seed:    uint16(seed + 1),
		Length:  1024,
	}).Materialize()

	if err := db.SetSync(baseEmptyK, []byte{}); err != nil {
		t.Fatalf("%s: baseline SetSync(empty): %v", tc.name, err)
	}
	oracle.RecordSet(baseEmptyK, []byte{}, true)

	if err := db.SetSync(baseInlineK, baseInlineV); err != nil {
		t.Fatalf("%s: baseline SetSync(inline): %v", tc.name, err)
	}
	oracle.RecordSet(baseInlineK, baseInlineV, true)

	if err := db.SetSync(basePtrK, basePtrV); err != nil {
		t.Fatalf("%s: baseline SetSync(ptr): %v", tc.name, err)
	}
	oracle.RecordSet(basePtrK, basePtrV, true)

	if err := db.Checkpoint(); err != nil {
		t.Fatalf("%s: baseline Checkpoint: %v", tc.name, err)
	}
	oracle.RecordBarrier("baseline/Checkpoint")

	// For Checkpoint-triggered faults, stage dirty buffered mutations first so
	// Checkpoint actually flushes value-log, index, seal, and meta boundaries.
	if tc.trigger == faultTriggerCheckpoint {
		stagedPtrK := []byte("fault/staged/ptr")
		stagedPtrV := (storagefuzz.ValueDesc{
			Class:   storagefuzz.ValVLogMedium,
			Pattern: storagefuzz.ValPatternCompressible,
			Seed:    uint16(seed + 11),
			Length:  2048,
		}).Materialize()
		stagedInlineK := []byte("fault/staged/inline")
		stagedInlineV := []byte(fmt.Sprintf("staged-inline-%d", seed))

		if err := db.Set(stagedPtrK, stagedPtrV); err != nil {
			t.Fatalf("%s: pre-checkpoint Set(ptr): %v", tc.name, err)
		}
		durableByProfile := tc.profile == treedb.ProfileCommandWALDurable
		oracle.RecordSet(stagedPtrK, stagedPtrV, durableByProfile)

		if err := db.Set(stagedInlineK, stagedInlineV); err != nil {
			t.Fatalf("%s: pre-checkpoint Set(inline): %v", tc.name, err)
		}
		oracle.RecordSet(stagedInlineK, stagedInlineV, durableByProfile)
	}

	// 2. Install serialized process-global durabilitycut fault injector scoped
	// strictly to this test's root dir and expected resource/path.
	var injectedCount atomic.Int32
	restore := durabilitycut.Install(func(event durabilitycut.Event) error {
		if !crashEventBelongsToRoot(dir, event) {
			return nil
		}
		if event.Point != tc.point {
			return nil
		}
		if tc.resource != "" && event.Resource != tc.resource {
			return nil
		}
		if tc.requirePathSubstr != "" && !eventHasPathSubstr(event, tc.requirePathSubstr) {
			return nil
		}
		injectedCount.Add(1)
		return tc.injectedErr
	})
	restored := false
	uninstall := func() {
		if !restored {
			restored = true
			restore()
		}
	}
	defer uninstall()

	// 3. Execute the targeted operation and assert fail-closed error propagation.
	preWALAppend := tc.point == durabilitycut.BeforeDependencyAppend && tc.resource == durabilitycut.ResourceCommandWAL
	var opErr error
	switch tc.trigger {
	case faultTriggerSetSync:
		faultK := []byte("fault/target/setsync")
		faultV := (storagefuzz.ValueDesc{
			Class:   storagefuzz.ValVLogMedium,
			Pattern: storagefuzz.ValPatternIncompressible,
			Seed:    uint16(seed + 21),
			Length:  1536,
		}).Materialize()
		// When injecting BEFORE Command WAL append, no LSN/frame can be written
		// to the journal, so do NOT admit the failed key as an in-flight write.
		if !preWALAppend {
			oracle.RecordInFlightWrite("fault/SetSync", func(m *storagefuzz.Model) {
				m.Set(faultK, faultV)
			})
		}
		opErr = db.SetSync(faultK, faultV)

	case faultTriggerBatchWriteSync:
		k1 := []byte("fault/target/batch1")
		v1 := (storagefuzz.ValueDesc{
			Class:   storagefuzz.ValVLogMedium,
			Pattern: storagefuzz.ValPatternStructured,
			Seed:    uint16(seed + 31),
			Length:  1024,
		}).Materialize()
		k2 := []byte("fault/target/batch2")
		v2 := []byte("batch-inline-value")
		b := db.NewBatch()
		if err := b.Set(k1, v1); err != nil {
			_ = b.Close()
			t.Fatalf("%s: Batch.Set(k1): %v", tc.name, err)
		}
		if err := b.Set(k2, v2); err != nil {
			_ = b.Close()
			t.Fatalf("%s: Batch.Set(k2): %v", tc.name, err)
		}
		if err := b.Delete(baseInlineK); err != nil {
			_ = b.Close()
			t.Fatalf("%s: Batch.Delete: %v", tc.name, err)
		}
		oracle.RecordInFlightWrite("fault/Batch.WriteSync", func(m *storagefuzz.Model) {
			m.Set(k1, v1)
			m.Set(k2, v2)
			m.Delete(baseInlineK)
		})
		opErr = b.WriteSync()
		_ = b.Close()

	case faultTriggerCheckpoint:
		opErr = db.Checkpoint()
	}

	// Uninstall fault hook before closing/reopening so recovery runs cleanly.
	uninstall()

	if injectedCount.Load() == 0 {
		t.Fatalf("%s: targeted durabilitycut (%s, %s) did not fire (false green guard)", tc.name, tc.point, tc.resource)
	}
	if opErr == nil {
		t.Fatalf("%s: operation succeeded silently despite %d injected %v fault(s) at (%s, %s)",
			tc.name, injectedCount.Load(), tc.injectedErr, tc.point, tc.resource)
	}
	if !errors.Is(opErr, tc.injectedErr) {
		t.Fatalf("%s: operation error=%v does not wrap injected %v", tc.name, opErr, tc.injectedErr)
	}

	// Post-meta-write failure (BeforeMetaSync) leaves publication ambiguous and
	// MUST poison the handle with ErrRecoveryRequired, rejecting further writes.
	if tc.postMetaBoundary {
		if !errors.Is(opErr, treedb.ErrRecoveryRequired) {
			t.Fatalf("%s: post-meta fault error=%v, want ErrRecoveryRequired", tc.name, opErr)
		}
		if err := db.Set([]byte("fault/after-poison"), []byte("must-refuse")); !errors.Is(err, treedb.ErrRecoveryRequired) {
			t.Fatalf("%s: write after post-meta fault error=%v, want ErrRecoveryRequired", tc.name, err)
		}
	}

	// 4. Close the faulted DB handle cleanly. Only documented fail-closed
	// errors (ErrRecoveryRequired or the sticky injected error) are permitted.
	closeErr := db.Close()
	db = nil
	if closeErr != nil && !errors.Is(closeErr, treedb.ErrRecoveryRequired) && !errors.Is(closeErr, tc.injectedErr) {
		t.Fatalf("%s: Close after fault: %v", tc.name, closeErr)
	}

	// 5. Reopen without fault injection and verify HistoryOracle recovery:
	// - Pre-WAL-append injection must recover exact pre-fault state (RecoveryClean).
	// - Checkpoint fault followed by clean Close (closeErr == nil) must preserve
	//   all acknowledged staged writes (RecoveryClean).
	// - Other sync/poisoned-close boundaries must match a legal crash prefix (RecoveryCrash).
	reopened := openFaultInjectDB(t, dir, tc.profile, tc.memtableMode, tc.name+"/reopen1")
	defer func() {
		if reopened != nil {
			_ = reopened.Close()
		}
	}()
	reopenMap := dumpDBMap(t, reopened)
	recoveryMode := storagefuzz.RecoveryCrash
	if preWALAppend || (tc.trigger == faultTriggerCheckpoint && closeErr == nil) {
		recoveryMode = storagefuzz.RecoveryClean
	}
	if err := oracle.ValidateRecovered(reopenMap, recoveryMode); err != nil {
		t.Fatalf("%s: post-fault reopen ValidateRecovered(mode=%d) failed: %v", tc.name, recoveryMode, err)
	}

	// 6. Verify post-recovery writes + Checkpoint + clean reopen succeed.
	postModel := storagefuzz.NewModel()
	for k, v := range reopenMap {
		postModel.Set([]byte(k), v)
	}

	postInlineK := []byte("fault/post-recovery/inline")
	postInlineV := []byte("recovered-cleanly")
	postPtrK := []byte("fault/post-recovery/ptr")
	postPtrV := bytes.Repeat([]byte("R"), 2048)

	if err := reopened.SetSync(postInlineK, postInlineV); err != nil {
		t.Fatalf("%s: post-recovery SetSync(inline): %v", tc.name, err)
	}
	postModel.Set(postInlineK, postInlineV)

	if err := reopened.SetSync(postPtrK, postPtrV); err != nil {
		t.Fatalf("%s: post-recovery SetSync(ptr): %v", tc.name, err)
	}
	postModel.Set(postPtrK, postPtrV)

	if err := reopened.DeleteSync(baseEmptyK); err != nil {
		t.Fatalf("%s: post-recovery DeleteSync: %v", tc.name, err)
	}
	postModel.Delete(baseEmptyK)

	if err := reopened.Checkpoint(); err != nil {
		t.Fatalf("%s: post-recovery Checkpoint: %v", tc.name, err)
	}
	if err := postModel.EqualMap(dumpDBMap(t, reopened)); err != nil {
		t.Fatalf("%s: post-recovery live parity mismatch: %v", tc.name, err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatalf("%s: post-recovery Close: %v", tc.name, err)
	}
	reopened = nil

	finalDB := openFaultInjectDB(t, dir, tc.profile, tc.memtableMode, tc.name+"/final")
	defer func() {
		if finalDB != nil {
			_ = finalDB.Close()
		}
	}()
	if err := postModel.EqualMap(dumpDBMap(t, finalDB)); err != nil {
		t.Fatalf("%s: final clean reopen mismatch: %v", tc.name, err)
	}
	if err := finalDB.Close(); err != nil {
		t.Fatalf("%s: final Close: %v", tc.name, err)
	}
	finalDB = nil
}

func TestStorageFaultInjectSmoke(t *testing.T) {
	cases := []faultInjectCase{
		// Command WAL Durable: WAL sync, value-log append, index sync, publication seal, meta write/sync.
		{
			name:        "durable/wal_sync/ENOSPC",
			profile:     treedb.ProfileCommandWALDurable,
			point:       durabilitycut.BeforeDependencyFileSync,
			resource:    durabilitycut.ResourceCommandWAL,
			trigger:     faultTriggerSetSync,
			injectedErr: syscall.ENOSPC,
		},
		{
			name:        "durable/wal_append/EIO",
			profile:     treedb.ProfileCommandWALDurable,
			point:       durabilitycut.BeforeDependencyAppend,
			resource:    durabilitycut.ResourceCommandWAL,
			trigger:     faultTriggerSetSync,
			injectedErr: syscall.EIO,
		},
		{
			name:        "durable/outer_leaf_append/EIO",
			profile:     treedb.ProfileCommandWALDurable,
			point:       durabilitycut.BeforeDependencyAppend,
			resource:    durabilitycut.ResourceOuterLeaf,
			trigger:     faultTriggerCheckpoint,
			injectedErr: syscall.EIO,
		},
		{
			name:        "durable/index_sync/ENOSPC",
			profile:     treedb.ProfileCommandWALDurable,
			point:       durabilitycut.BeforeIndexDataSync,
			resource:    durabilitycut.ResourceIndex,
			trigger:     faultTriggerCheckpoint,
			injectedErr: syscall.ENOSPC,
		},
		{
			name:        "durable/seal_write/EIO",
			profile:     treedb.ProfileCommandWALDurable,
			point:       durabilitycut.BeforePublicationSealWrite,
			resource:    durabilitycut.ResourceSeal,
			trigger:     faultTriggerCheckpoint,
			injectedErr: syscall.EIO,
		},
		{
			name:        "durable/meta_write/ENOSPC",
			profile:     treedb.ProfileCommandWALDurable,
			point:       durabilitycut.BeforeMetaWrite,
			resource:    durabilitycut.ResourceMeta,
			trigger:     faultTriggerCheckpoint,
			injectedErr: syscall.ENOSPC,
		},
		{
			name:             "durable/meta_sync/EIO",
			profile:          treedb.ProfileCommandWALDurable,
			point:            durabilitycut.BeforeMetaSync,
			resource:         durabilitycut.ResourceMeta,
			trigger:          faultTriggerCheckpoint,
			injectedErr:      syscall.EIO,
			postMetaBoundary: true,
		},
		// Command WAL Relaxed: batch WriteSync WAL sync + checkpoint meta write.
		{
			name:        "relaxed/batch_wal_sync/ENOSPC",
			profile:     treedb.ProfileCommandWALRelaxed,
			point:       durabilitycut.BeforeDependencyFileSync,
			resource:    durabilitycut.ResourceCommandWAL,
			trigger:     faultTriggerBatchWriteSync,
			injectedErr: syscall.ENOSPC,
		},
		{
			name:        "relaxed/meta_write/EIO",
			profile:     treedb.ProfileCommandWALRelaxed,
			point:       durabilitycut.BeforeMetaWrite,
			resource:    durabilitycut.ResourceMeta,
			trigger:     faultTriggerCheckpoint,
			injectedErr: syscall.EIO,
		},
		// NoWALFast: grouped dependency sync carrying value_vlog path, meta write.
		{
			name:              "nowal_fast/dep_sync/ENOSPC",
			profile:           treedb.ProfileNoWALFast,
			point:             durabilitycut.BeforeDependencyFileSync,
			resource:          "",
			requirePathSubstr: "value_vlog",
			trigger:           faultTriggerCheckpoint,
			injectedErr:       syscall.ENOSPC,
		},
		{
			name:        "nowal_fast/meta_write/EIO",
			profile:     treedb.ProfileNoWALFast,
			point:       durabilitycut.BeforeMetaWrite,
			resource:    durabilitycut.ResourceMeta,
			trigger:     faultTriggerCheckpoint,
			injectedErr: syscall.EIO,
		},
		// COW B-Tree under Command WAL Durable.
		{
			name:         "cow_btree_durable/meta_write/ENOSPC",
			profile:      treedb.ProfileCommandWALDurable,
			memtableMode: "cow_btree",
			point:        durabilitycut.BeforeMetaWrite,
			resource:     durabilitycut.ResourceMeta,
			trigger:      faultTriggerCheckpoint,
			injectedErr:  syscall.ENOSPC,
		},
	}

	for i, tc := range cases {
		tc := tc
		seed := int64(643600 + i*17)
		t.Run(tc.name, func(t *testing.T) {
			runFaultInjectCase(t, tc, seed)
		})
	}
}

func TestStorageFaultInjectStress(t *testing.T) {
	if testing.Short() || os.Getenv("TREEDB_STORAGEFUZZ_STRESS") != "1" {
		t.Skip("skipping extended fault-injection matrix in short/non-stress mode (set TREEDB_STORAGEFUZZ_STRESS=1)")
	}

	profiles := []struct {
		name         string
		profile      treedb.Profile
		memtableMode string
	}{
		{"durable", treedb.ProfileCommandWALDurable, ""},
		{"relaxed", treedb.ProfileCommandWALRelaxed, ""},
		{"nowal_fast", treedb.ProfileNoWALFast, ""},
		{"cow_btree_durable", treedb.ProfileCommandWALDurable, "cow_btree"},
		{"cow_btree_nowal", treedb.ProfileNoWALFast, "cow_btree"},
	}

	faults := []struct {
		label string
		err   error
	}{
		{"ENOSPC", syscall.ENOSPC},
		{"EIO", syscall.EIO},
	}

	checkpointCuts := []struct {
		label    string
		point    durabilitycut.Point
		resource durabilitycut.Resource
		postMeta bool
	}{
		{"index_sync", durabilitycut.BeforeIndexDataSync, durabilitycut.ResourceIndex, false},
		{"seal_write", durabilitycut.BeforePublicationSealWrite, durabilitycut.ResourceSeal, false},
		{"meta_write", durabilitycut.BeforeMetaWrite, durabilitycut.ResourceMeta, false},
		{"meta_sync", durabilitycut.BeforeMetaSync, durabilitycut.ResourceMeta, true},
	}

	seed := int64(6436500)
	for _, prof := range profiles {
		for _, flt := range faults {
			// WAL-specific cuts for Command WAL profiles.
			if prof.profile != treedb.ProfileNoWALFast {
				for _, trig := range []struct {
					label   string
					trigger faultTriggerKind
				}{
					{"setsync", faultTriggerSetSync},
					{"batch_writesync", faultTriggerBatchWriteSync},
				} {
					seed++
					tc := faultInjectCase{
						name:         fmt.Sprintf("%s/wal_sync/%s/%s", prof.name, trig.label, flt.label),
						profile:      prof.profile,
						memtableMode: prof.memtableMode,
						point:        durabilitycut.BeforeDependencyFileSync,
						resource:     durabilitycut.ResourceCommandWAL,
						trigger:      trig.trigger,
						injectedErr:  flt.err,
					}
					t.Run(tc.name, func(t *testing.T) {
						runFaultInjectCase(t, tc, seed)
					})
				}
			}

			// Checkpoint persistence boundary cuts across all profiles.
			for _, cut := range checkpointCuts {
				seed++
				tc := faultInjectCase{
					name:             fmt.Sprintf("%s/%s/%s", prof.name, cut.label, flt.label),
					profile:          prof.profile,
					memtableMode:     prof.memtableMode,
					point:            cut.point,
					resource:         cut.resource,
					trigger:          faultTriggerCheckpoint,
					injectedErr:      flt.err,
					postMetaBoundary: cut.postMeta,
				}
				t.Run(tc.name, func(t *testing.T) {
					runFaultInjectCase(t, tc, seed)
				})
			}
		}
	}
}
