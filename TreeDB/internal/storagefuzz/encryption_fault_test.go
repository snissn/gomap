package storagefuzz_test

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"sync/atomic"
	"syscall"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/internal/durabilitycut"
	"github.com/snissn/gomap/TreeDB/internal/storagefuzz"
)

type encryptedFaultInjectCase struct {
	name              string
	profile           treedb.Profile
	memtableMode      string
	compression       treedb.ValueLogCompressionMode
	blockCodec        treedb.ValueLogBlockCodec
	forcePointers     bool
	point             durabilitycut.Point
	resource          durabilitycut.Resource
	requirePathSubstr string
	trigger           faultTriggerKind
	injectedErr       error
	postMetaBoundary  bool
}

func buildEncryptedFaultInjectOptions(dir string, tc encryptedFaultInjectCase, ring treedb.EncryptionKeyRing) treedb.Options {
	opts := buildFaultInjectOptions(dir, tc.profile, tc.memtableMode)
	opts.EncryptionKeyRing = ring
	opts.ValueLog.Compression = tc.compression
	if tc.compression == treedb.ValueLogCompressionBlock {
		opts.ValueLog.BlockCodec = tc.blockCodec
	}
	opts.ValueLog.ForcePointers = tc.forcePointers
	return opts
}

func openEncryptedFaultInjectDB(t testing.TB, dir string, tc encryptedFaultInjectCase, ring treedb.EncryptionKeyRing, label string) *treedb.DB {
	t.Helper()
	opts := buildEncryptedFaultInjectOptions(dir, tc, ring)
	db, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("%s: treedb.Open(%s): %v", label, tc.name, err)
	}
	closeOnFail := true
	defer func() {
		if closeOnFail {
			_ = db.Close()
		}
	}()
	stats := verifyResolvedProfile(t, db, tc.profile, label)
	if tc.memtableMode != "" {
		if got := stats["treedb.cache.memtable_mode"]; got != tc.memtableMode {
			t.Fatalf("%s: treedb.cache.memtable_mode=%q want %q", label, got, tc.memtableMode)
		}
	}
	closeOnFail = false
	return db
}

func runEncryptedFaultInjectCase(t *testing.T, tc encryptedFaultInjectCase, seed int64) {
	t.Helper()
	// Capture goleak baseline BEFORE opening any DB so leaked goroutines are
	// never masked.
	registerEncryptionGoLeakCheck(t)

	dir := t.TempDir()
	ring := newEncryptionTestKeyRing(t, 5, byte(0x42+(seed&0x3f)))

	db := openEncryptedFaultInjectDB(t, dir, tc, ring, tc.name+"/init")
	defer func() {
		if db != nil {
			_ = db.Close()
		}
	}()

	oracle := storagefuzz.NewHistoryOracle()

	// 1. Seed a durable encrypted baseline spanning empty, inline, and
	// value-log pointer keys.
	baseEmptyK := []byte("enc-fault/base/empty")
	baseInlineK := []byte("enc-fault/base/inline")
	baseInlineV := []byte(fmt.Sprintf("enc-inline-seed-%d", seed))
	basePtrK := []byte("enc-fault/base/ptr")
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

	// For Checkpoint-triggered faults, stage dirty buffered encrypted writes so
	// Checkpoint flushes value-log, outer-leaf, index, seal, and meta boundaries.
	if tc.trigger == faultTriggerCheckpoint {
		stagedPtrK := []byte("enc-fault/staged/ptr")
		stagedPtrV := (storagefuzz.ValueDesc{
			Class:   storagefuzz.ValVLogMedium,
			Pattern: storagefuzz.ValPatternCompressible,
			Seed:    uint16(seed + 11),
			Length:  2048,
		}).Materialize()
		stagedInlineK := []byte("enc-fault/staged/inline")
		stagedInlineV := []byte(fmt.Sprintf("enc-staged-inline-%d", seed))

		durableByProfile := tc.profile == treedb.ProfileCommandWALDurable
		if err := db.Set(stagedPtrK, stagedPtrV); err != nil {
			t.Fatalf("%s: pre-checkpoint Set(ptr): %v", tc.name, err)
		}
		oracle.RecordSet(stagedPtrK, stagedPtrV, durableByProfile)

		if err := db.Set(stagedInlineK, stagedInlineV); err != nil {
			t.Fatalf("%s: pre-checkpoint Set(inline): %v", tc.name, err)
		}
		oracle.RecordSet(stagedInlineK, stagedInlineV, durableByProfile)
	}

	// 2. Install process-global durabilitycut fault injector scoped strictly to
	// this test's directory and targeted cut point/resource.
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

	// 3. Execute the targeted encrypted operation and assert fail-closed
	// error propagation.
	preWALAppend := tc.point == durabilitycut.BeforeDependencyAppend && tc.resource == durabilitycut.ResourceCommandWAL
	var opErr error
	switch tc.trigger {
	case faultTriggerSetSync:
		faultK := []byte("enc-fault/target/setsync")
		faultV := (storagefuzz.ValueDesc{
			Class:   storagefuzz.ValVLogMedium,
			Pattern: storagefuzz.ValPatternIncompressible,
			Seed:    uint16(seed + 21),
			Length:  1536,
		}).Materialize()
		if !preWALAppend {
			oracle.RecordInFlightWrite("enc-fault/SetSync", func(m *storagefuzz.Model) {
				m.Set(faultK, faultV)
			})
		}
		opErr = db.SetSync(faultK, faultV)

	case faultTriggerBatchWriteSync:
		k1 := []byte("enc-fault/target/batch1")
		v1 := (storagefuzz.ValueDesc{
			Class:   storagefuzz.ValVLogMedium,
			Pattern: storagefuzz.ValPatternStructured,
			Seed:    uint16(seed + 31),
			Length:  1024,
		}).Materialize()
		k2 := []byte("enc-fault/target/batch2")
		v2 := []byte("enc-batch-inline-value")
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
		oracle.RecordInFlightWrite("enc-fault/Batch.WriteSync", func(m *storagefuzz.Model) {
			m.Set(k1, v1)
			m.Set(k2, v2)
			m.Delete(baseInlineK)
		})
		opErr = b.WriteSync()
		_ = b.Close()

	case faultTriggerCheckpoint:
		opErr = db.Checkpoint()
	}

	// Uninstall fault hook before closing/reopening so encrypted recovery runs cleanly.
	uninstall()

	if injectedCount.Load() == 0 {
		t.Fatalf("%s: targeted durabilitycut (%s, %s) did not fire (false green guard)", tc.name, tc.point, tc.resource)
	}
	if opErr == nil {
		t.Fatalf("%s: encrypted op succeeded silently despite %d injected %v fault(s) at (%s, %s)",
			tc.name, injectedCount.Load(), tc.injectedErr, tc.point, tc.resource)
	}
	if !errors.Is(opErr, tc.injectedErr) {
		t.Fatalf("%s: operation error=%v does not wrap injected %v", tc.name, opErr, tc.injectedErr)
	}

	// Post-meta-write failure (BeforeMetaSync / AfterMetaSync) leaves
	// publication ambiguous and MUST poison the handle with ErrRecoveryRequired,
	// rejecting further writes. Post-append WAL sync failure MUST also poison
	// the Command WAL handle against further writes.
	if tc.postMetaBoundary {
		if !errors.Is(opErr, treedb.ErrRecoveryRequired) {
			t.Fatalf("%s: post-meta fault error=%v, want ErrRecoveryRequired", tc.name, opErr)
		}
		if err := db.Set([]byte("enc-fault/after-poison"), []byte("must-refuse")); !errors.Is(err, treedb.ErrRecoveryRequired) {
			t.Fatalf("%s: write after post-meta fault error=%v, want ErrRecoveryRequired", tc.name, err)
		}
	} else if tc.point == durabilitycut.BeforeDependencyFileSync && tc.resource == durabilitycut.ResourceCommandWAL {
		if err := db.SetSync([]byte("enc-fault/after-wal-sync-poison"), []byte("must-refuse")); !errors.Is(err, treedb.ErrRecoveryRequired) {
			t.Fatalf("%s: write after post-append WAL sync fault error=%v, want ErrRecoveryRequired", tc.name, err)
		}
	}

	// 4. Close the faulted DB handle cleanly.
	closeErr := db.Close()
	db = nil
	if closeErr != nil && !errors.Is(closeErr, treedb.ErrRecoveryRequired) && !errors.Is(closeErr, tc.injectedErr) {
		t.Fatalf("%s: Close after fault: %v", tc.name, closeErr)
	}

	// 5. Reopen with matching key ring and verify HistoryOracle recovery.
	reopened := openEncryptedFaultInjectDB(t, dir, tc, ring, tc.name+"/reopen1")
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
		t.Fatalf("%s: post-fault encrypted reopen ValidateRecovered(mode=%d) failed: %v", tc.name, recoveryMode, err)
	}

	// 6. Verify healthy post-recovery encrypted writes + Checkpoint + reopen.
	postModel := storagefuzz.NewModel()
	for k, v := range reopenMap {
		postModel.Set([]byte(k), v)
	}

	const postRecoverySentinel = "ENC-FAULT-POST-RECOVERY-SENTINEL-"
	postInlineK := []byte("enc-fault/post-recovery/inline")
	postInlineV := []byte("enc-recovered-cleanly")
	postPtrK := []byte("enc-fault/post-recovery/ptr")
	postPtrV := bytes.Repeat([]byte(postRecoverySentinel), 64)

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

	finalDB := openEncryptedFaultInjectDB(t, dir, tc, ring, tc.name+"/final")
	defer func() {
		if finalDB != nil {
			_ = finalDB.Close()
		}
	}()
	if err := postModel.EqualMap(dumpDBMap(t, finalDB)); err != nil {
		t.Fatalf("%s: final encrypted reopen mismatch: %v", tc.name, err)
	}
	if err := finalDB.Close(); err != nil {
		t.Fatalf("%s: final Close: %v", tc.name, err)
	}
	finalDB = nil

	// Prove post-recovery writes are genuinely encrypted on disk (not plaintext):
	// zero plaintext sentinel in value_vlog + occupied encrypted frames, and
	// read-only reopen with nil keyring fails closed with ErrMissingKeyRing
	// (skip ReadOnly check for cow_btree which rejects ReadOnly).
	vlogChecked, vlogEncFrames := assertNoPlaintextInMatchingFiles(t, dir, "value_vlog", [][]byte{[]byte(postRecoverySentinel)})
	if vlogChecked == 0 || vlogEncFrames == 0 {
		t.Fatalf("%s: expected encrypted value_vlog frames after recovery (checked=%d encFrames=%d)", tc.name, vlogChecked, vlogEncFrames)
	}
	if tc.memtableMode != "cow_btree" {
		roNoKeyOpts := buildEncryptedFaultInjectOptions(dir, tc, nil)
		roNoKeyOpts.ReadOnly = true
		roDB, openErr := treedb.Open(roNoKeyOpts)
		if openErr != nil {
			if !errors.Is(openErr, treedb.ErrMissingKeyRing) {
				t.Fatalf("%s: post-recovery Open(nil keyring) err=%v want ErrMissingKeyRing", tc.name, openErr)
			}
		} else {
			_, getErr := roDB.Get(postPtrK)
			_ = roDB.Close()
			if !errors.Is(getErr, treedb.ErrMissingKeyRing) {
				t.Fatalf("%s: post-recovery Get(postPtrK, nil keyring) err=%v want ErrMissingKeyRing", tc.name, getErr)
			}
		}
	}
}

func TestStorageEncryptionFaultInjectSmoke(t *testing.T) {
	cases := []encryptedFaultInjectCase{
		{
			name:          "durable/off/wal_sync/ENOSPC",
			profile:       treedb.ProfileCommandWALDurable,
			compression:   treedb.ValueLogCompressionOff,
			forcePointers: true,
			point:         durabilitycut.BeforeDependencyFileSync,
			resource:      durabilitycut.ResourceCommandWAL,
			trigger:       faultTriggerSetSync,
			injectedErr:   syscall.ENOSPC,
		},
		{
			name:          "durable/off/wal_append/EIO",
			profile:       treedb.ProfileCommandWALDurable,
			compression:   treedb.ValueLogCompressionOff,
			forcePointers: true,
			point:         durabilitycut.BeforeDependencyAppend,
			resource:      durabilitycut.ResourceCommandWAL,
			trigger:       faultTriggerSetSync,
			injectedErr:   syscall.EIO,
		},
		{
			name:          "durable/zstd/outer_leaf_append/EIO",
			profile:       treedb.ProfileCommandWALDurable,
			compression:   treedb.ValueLogCompressionBlock,
			blockCodec:    treedb.ValueLogBlockZSTD,
			forcePointers: true,
			point:         durabilitycut.BeforeDependencyAppend,
			resource:      durabilitycut.ResourceOuterLeaf,
			trigger:       faultTriggerCheckpoint,
			injectedErr:   syscall.EIO,
		},
		{
			name:          "durable/zstd/index_sync/ENOSPC",
			profile:       treedb.ProfileCommandWALDurable,
			compression:   treedb.ValueLogCompressionBlock,
			blockCodec:    treedb.ValueLogBlockZSTD,
			forcePointers: true,
			point:         durabilitycut.BeforeIndexDataSync,
			resource:      durabilitycut.ResourceIndex,
			trigger:       faultTriggerCheckpoint,
			injectedErr:   syscall.ENOSPC,
		},
		{
			name:          "durable/lz4/seal_write/EIO",
			profile:       treedb.ProfileCommandWALDurable,
			compression:   treedb.ValueLogCompressionBlock,
			blockCodec:    treedb.ValueLogBlockLZ4,
			forcePointers: true,
			point:         durabilitycut.BeforePublicationSealWrite,
			resource:      durabilitycut.ResourceSeal,
			trigger:       faultTriggerCheckpoint,
			injectedErr:   syscall.EIO,
		},
		{
			name:          "durable/off/meta_write/ENOSPC",
			profile:       treedb.ProfileCommandWALDurable,
			compression:   treedb.ValueLogCompressionOff,
			forcePointers: true,
			point:         durabilitycut.BeforeMetaWrite,
			resource:      durabilitycut.ResourceMeta,
			trigger:       faultTriggerCheckpoint,
			injectedErr:   syscall.ENOSPC,
		},
		{
			name:             "durable/zstd/meta_sync/EIO",
			profile:          treedb.ProfileCommandWALDurable,
			compression:      treedb.ValueLogCompressionBlock,
			blockCodec:       treedb.ValueLogBlockZSTD,
			forcePointers:    true,
			point:            durabilitycut.BeforeMetaSync,
			resource:         durabilitycut.ResourceMeta,
			trigger:          faultTriggerCheckpoint,
			injectedErr:      syscall.EIO,
			postMetaBoundary: true,
		},
		{
			name:             "durable/lz4/after_meta_sync/EIO",
			profile:          treedb.ProfileCommandWALDurable,
			compression:      treedb.ValueLogCompressionBlock,
			blockCodec:       treedb.ValueLogBlockLZ4,
			forcePointers:    true,
			point:            durabilitycut.AfterMetaSync,
			resource:         durabilitycut.ResourceMeta,
			trigger:          faultTriggerCheckpoint,
			injectedErr:      syscall.EIO,
			postMetaBoundary: true,
		},
		{
			name:        "relaxed/dict/batch_wal_sync/ENOSPC",
			profile:     treedb.ProfileCommandWALRelaxed,
			compression: treedb.ValueLogCompressionDict,
			point:       durabilitycut.BeforeDependencyFileSync,
			resource:    durabilitycut.ResourceCommandWAL,
			trigger:     faultTriggerBatchWriteSync,
			injectedErr: syscall.ENOSPC,
		},
		{
			name:              "nowal_fast/zstd/dep_sync/ENOSPC",
			profile:           treedb.ProfileNoWALFast,
			compression:       treedb.ValueLogCompressionBlock,
			blockCodec:        treedb.ValueLogBlockZSTD,
			forcePointers:     true,
			point:             durabilitycut.BeforeDependencyFileSync,
			resource:          "",
			requirePathSubstr: "value_vlog",
			trigger:           faultTriggerCheckpoint,
			injectedErr:       syscall.ENOSPC,
		},
		{
			name:             "nowal_fast/off/meta_sync/ENOSPC",
			profile:          treedb.ProfileNoWALFast,
			compression:      treedb.ValueLogCompressionOff,
			forcePointers:    true,
			point:            durabilitycut.BeforeMetaSync,
			resource:         durabilitycut.ResourceMeta,
			trigger:          faultTriggerCheckpoint,
			injectedErr:      syscall.ENOSPC,
			postMetaBoundary: true,
		},
	}

	for i, tc := range cases {
		tc := tc
		seed := int64(65654000 + i*17)
		t.Run(tc.name, func(t *testing.T) {
			runEncryptedFaultInjectCase(t, tc, seed)
		})
	}
}

func TestStorageEncryptionFaultInjectStress(t *testing.T) {
	if testing.Short() || os.Getenv("TREEDB_STORAGEFUZZ_STRESS") != "1" {
		t.Skip("set TREEDB_STORAGEFUZZ_STRESS=1 to run encrypted fault-injection stress matrix")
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
	}

	codecs := []maintenanceCodecConfig{
		{
			name:          "off",
			compression:   treedb.ValueLogCompressionOff,
			forcePointers: true,
		},
		{
			name:          "snappy",
			compression:   treedb.ValueLogCompressionBlock,
			blockCodec:    treedb.ValueLogBlockSnappy,
			forcePointers: true,
		},
		{
			name:          "lz4",
			compression:   treedb.ValueLogCompressionBlock,
			blockCodec:    treedb.ValueLogBlockLZ4,
			forcePointers: true,
		},
		{
			name:          "zstd",
			compression:   treedb.ValueLogCompressionBlock,
			blockCodec:    treedb.ValueLogBlockZSTD,
			forcePointers: true,
		},
		{
			name:          "dict",
			compression:   treedb.ValueLogCompressionDict,
			forcePointers: false,
		},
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
		{"after_meta_sync", durabilitycut.AfterMetaSync, durabilitycut.ResourceMeta, true},
	}

	seed := int64(65655000)
	for _, prof := range profiles {
		for _, codec := range codecs {
			for _, flt := range faults {
				if prof.profile != treedb.ProfileNoWALFast {
					for _, trig := range []struct {
						label   string
						trigger faultTriggerKind
					}{
						{"setsync", faultTriggerSetSync},
						{"batch_writesync", faultTriggerBatchWriteSync},
					} {
						seed++
						s := seed
						tc := encryptedFaultInjectCase{
							name:          fmt.Sprintf("%s/%s/wal_sync/%s/%s", prof.name, codec.name, trig.label, flt.label),
							profile:       prof.profile,
							memtableMode:  prof.memtableMode,
							compression:   codec.compression,
							blockCodec:    codec.blockCodec,
							forcePointers: codec.forcePointers,
							point:         durabilitycut.BeforeDependencyFileSync,
							resource:      durabilitycut.ResourceCommandWAL,
							trigger:       trig.trigger,
							injectedErr:   flt.err,
						}
						t.Run(tc.name, func(t *testing.T) {
							runEncryptedFaultInjectCase(t, tc, s)
						})
					}
				}

				for _, cut := range checkpointCuts {
					seed++
					s := seed
					tc := encryptedFaultInjectCase{
						name:             fmt.Sprintf("%s/%s/%s/%s", prof.name, codec.name, cut.label, flt.label),
						profile:          prof.profile,
						memtableMode:     prof.memtableMode,
						compression:      codec.compression,
						blockCodec:       codec.blockCodec,
						forcePointers:    codec.forcePointers,
						point:            cut.point,
						resource:         cut.resource,
						trigger:          faultTriggerCheckpoint,
						injectedErr:      flt.err,
						postMetaBoundary: cut.postMeta,
					}
					t.Run(tc.name, func(t *testing.T) {
						runEncryptedFaultInjectCase(t, tc, s)
					})
				}
			}
		}
	}
}
