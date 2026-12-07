package storagefuzz_test

import (
	"bytes"
	"context"
	"crypto/cipher"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
	treedbdb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/crypto"
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
	"github.com/snissn/gomap/TreeDB/internal/storagefuzz"
	"github.com/snissn/gomap/TreeDB/page"
)

// =============================================================================
// Encrypted PITR Backup / Restore Fuzz
// =============================================================================

type encryptedPITRConfig struct {
	name          string
	profile       treedbdb.DurabilityProfile
	compression   treedbdb.ValueLogCompressionMode
	blockCodec    treedbdb.ValueLogBlockCodec
	forcePointers bool
	journalLanes  int
}

func openEncryptedPITRBackendDB(t testing.TB, dir string, cfg encryptedPITRConfig, ring crypto.KeyRing) *treedbdb.DB {
	t.Helper()
	fcfg, _, err := treedbdb.LoadFormatConfig(dir)
	if err != nil {
		t.Fatalf("LoadFormatConfig(%s): %v", dir, err)
	}
	if !slices.Contains(fcfg.RequiredFeatures, treedbdb.RequiredFeatureCommandWALV2) {
		fcfg.RequiredFeatures = append(fcfg.RequiredFeatures, treedbdb.RequiredFeatureCommandWALV2)
	}
	if cfg.profile != "" {
		fcfg.DurabilityProfile = cfg.profile
	}
	if err := treedbdb.SaveFormatConfig(dir, fcfg); err != nil {
		t.Fatalf("SaveFormatConfig(%s): %v", dir, err)
	}
	opts := treedbdb.Options{
		Dir:                    dir,
		DisableBackgroundPrune: true,
		ResolvedProfile:        cfg.profile,
		JournalLanes:           cfg.journalLanes,
		EncryptionKeyRing:      ring,
		ValueLog: treedbdb.ValueLogOptions{
			Compression:      cfg.compression,
			BlockCodec:       cfg.blockCodec,
			PointerThreshold: 64,
			ForcePointers:    cfg.forcePointers,
		},
	}
	if cfg.profile == treedbdb.ProfileCommandWALRelaxed {
		opts.Durability = treedbdb.DurabilityWALOnRelaxed
	}
	database, err := treedbdb.Open(opts)
	if err != nil {
		t.Fatalf("db.Open(%s, %s): %v", cfg.name, dir, err)
	}
	return database
}

func runEncryptedPITRScenario(t *testing.T, cfg encryptedPITRConfig, seed int64, steps int, runNegativeControls bool) {
	t.Helper()
	registerEncryptionGoLeakCheck(t)

	rng := rand.New(rand.NewSource(seed))
	srcDir := t.TempDir()
	ring := newEncryptionTestKeyRing(t, 1, byte(0x31+(seed&0x3f)))

	database := openEncryptedPITRBackendDB(t, srcDir, cfg, ring)
	t.Cleanup(func() {
		if database != nil {
			_ = database.Close()
		}
	})

	oracle := storagefuzz.NewHistoryOracle()
	modelsByLSN := map[uint64]*storagefuzz.Model{
		0: oracle.Current().Clone(),
	}
	lastRecordedLSN := uint64(0)

	recordLSNModel := func(step int, lsn uint64) {
		t.Helper()
		cur := oracle.Current().Clone()
		if existing, exists := modelsByLSN[lsn]; exists {
			if err := existing.EqualMap(cur.SnapshotMap()); err != nil {
				t.Fatalf("%s seed=%d step=%d conflicting model at duplicate LSN=%d: %v", cfg.name, seed, step, lsn, err)
			}
		} else {
			modelsByLSN[lsn] = cur
		}
		if lsn < lastRecordedLSN {
			t.Fatalf("%s seed=%d step=%d LSN regressed: got %d after %d", cfg.name, seed, step, lsn, lastRecordedLSN)
		}
		lastRecordedLSN = lsn
	}

	const (
		pitrWALNeedle  = "STORAGEFUZZ-ENC-PITR-WAL-SECRET-9C4D1E7A"
		pitrVLogNeedle = "STORAGEFUZZ-ENC-PITR-VLOG-SECRET-2B8F6A03"
	)

	const keySpace = 20
	keys := make([][]byte, keySpace)
	for i := range keys {
		keys[i] = []byte(fmt.Sprintf("enc-pitr/%02d/k%03d", i%4, i))
	}

	type pointerSetter interface {
		SetPointer(key []byte, ptr page.ValuePtr) error
	}
	setBatchValue := func(b interface{ Set(key, value []byte) error }, k, v []byte) error {
		if (cfg.forcePointers && len(v) > 0) || len(v) > 64 {
			ptrs, err := database.AppendValueLogValues([][]byte{v})
			if err != nil {
				return fmt.Errorf("AppendValueLogValues: %w", err)
			}
			pb, ok := b.(pointerSetter)
			if !ok {
				return fmt.Errorf("batch does not implement SetPointer")
			}
			return pb.SetPointer(k, ptrs[0])
		}
		return b.Set(k, v)
	}

	// Step 1: seed deterministic sentinel payloads into both WAL and value_vlog
	// so the non-plaintext archive witness has guaranteed encrypted frames.
	{
		sentinelKey := []byte("enc-pitr/sentinel/vlog")
		sentinelVal := bytes.Repeat([]byte(pitrVLogNeedle+"-"), 16)
		walSentinelKey := []byte("enc-pitr/sentinel/wal/" + pitrWALNeedle)
		walSentinelVal := []byte("wal-sentinel-val")

		b := database.NewBatch()
		if err := setBatchValue(b, sentinelKey, sentinelVal); err != nil {
			_ = b.Close()
			t.Fatalf("%s step=1 Set(sentinel): %v", cfg.name, err)
		}
		if err := setBatchValue(b, walSentinelKey, walSentinelVal); err != nil {
			_ = b.Close()
			t.Fatalf("%s step=1 Set(walSentinel): %v", cfg.name, err)
		}
		if err := b.WriteSync(); err != nil {
			_ = b.Close()
			t.Fatalf("%s step=1 WriteSync: %v", cfg.name, err)
		}
		if err := b.Close(); err != nil {
			t.Fatalf("%s step=1 Close: %v", cfg.name, err)
		}
		oracle.RecordSet(sentinelKey, sentinelVal, true)
		oracle.RecordSet(walSentinelKey, walSentinelVal, true)
		recordLSNModel(1, database.State().AppliedCommandLSN)
	}

	applyStepMutation := func(step int) uint64 {
		if rng.Intn(3) == 0 {
			k := keys[rng.Intn(len(keys))]
			v := (storagefuzz.ValueDesc{
				Class:   storagefuzz.ValVLogMedium,
				Pattern: storagefuzz.ValuePattern(rng.Intn(3)),
				Seed:    uint16(seed + int64(step*131)),
				Length:  uint32(256 + rng.Intn(768)),
			}).Materialize()
			b := database.NewBatch()
			if err := setBatchValue(b, k, v); err != nil {
				_ = b.Close()
				t.Fatalf("%s seed=%d step=%d SetValue: %v", cfg.name, seed, step, err)
			}
			if err := b.WriteSync(); err != nil {
				_ = b.Close()
				t.Fatalf("%s seed=%d step=%d WriteSync: %v", cfg.name, seed, step, err)
			}
			if err := b.Close(); err != nil {
				t.Fatalf("%s seed=%d step=%d Close: %v", cfg.name, seed, step, err)
			}
			oracle.RecordSet(k, v, true)
			lsn := database.State().AppliedCommandLSN
			recordLSNModel(step, lsn)
			return lsn
		}

		b := database.NewBatch()
		nSub := 1 + rng.Intn(4)
		ops := make([]storagefuzz.BatchOp, 0, nSub)
		for j := 0; j < nSub; j++ {
			k := keys[rng.Intn(len(keys))]
			roll := rng.Intn(10)
			switch {
			case roll < 6:
				cls := storagefuzz.ValVLogSmall
				length := uint32(96 + rng.Intn(256))
				switch rng.Intn(4) {
				case 0:
					cls = storagefuzz.ValEmpty
					length = 0
				case 1:
					cls = storagefuzz.ValInline
					length = uint32(1 + rng.Intn(32))
				}
				desc := storagefuzz.ValueDesc{
					Class:   cls,
					Pattern: storagefuzz.ValuePattern(rng.Intn(3)),
					Seed:    uint16(seed + int64(step*97+j)),
					Length:  length,
				}
				if err := setBatchValue(b, k, desc.Materialize()); err != nil {
					_ = b.Close()
					t.Fatalf("%s seed=%d step=%d Batch.Set: %v", cfg.name, seed, step, err)
				}
				ops = append(ops, storagefuzz.BatchOp{Kind: storagefuzz.BatchSet, Key: k, Value: desc})
			case roll < 9:
				if err := b.Delete(k); err != nil {
					_ = b.Close()
					t.Fatalf("%s seed=%d step=%d Batch.Delete: %v", cfg.name, seed, step, err)
				}
				ops = append(ops, storagefuzz.BatchOp{Kind: storagefuzz.BatchDelete, Key: k})
			default:
				a := keys[rng.Intn(len(keys))]
				c := keys[rng.Intn(len(keys))]
				if bytes.Compare(a, c) > 0 {
					a, c = c, a
				}
				if err := b.DeleteRange(a, c); err != nil {
					_ = b.Close()
					t.Fatalf("%s seed=%d step=%d Batch.DeleteRange: %v", cfg.name, seed, step, err)
				}
				ops = append(ops, storagefuzz.BatchOp{
					Kind:     storagefuzz.BatchDeleteRange,
					Start:    a,
					End:      c,
					HasStart: true,
					HasEnd:   true,
				})
			}
		}
		if err := b.WriteSync(); err != nil {
			_ = b.Close()
			t.Fatalf("%s seed=%d step=%d Batch.WriteSync: %v", cfg.name, seed, step, err)
		}
		if err := b.Close(); err != nil {
			t.Fatalf("%s seed=%d step=%d Batch.Close: %v", cfg.name, seed, step, err)
		}
		oracle.RecordBatch(ops, true)
		lsn := database.State().AppliedCommandLSN
		recordLSNModel(step, lsn)
		return lsn
	}

	openRestoredOpts := func(d string) treedbdb.Options {
		o := treedbdb.Options{
			Dir:                    d,
			DisableBackgroundPrune: true,
			ResolvedProfile:        cfg.profile,
			EncryptionKeyRing:      ring,
		}
		if cfg.profile == treedbdb.ProfileCommandWALRelaxed {
			o.Durability = treedbdb.DurabilityWALOnRelaxed
		}
		return o
	}

	verifyRestoreAt := func(archiveDir string, manifest treedbdb.PITRManifest, targetLSN uint64, label string) {
		t.Helper()
		restoreDir := filepath.Join(t.TempDir(), "enc-restore-"+label)
		wantLSN := targetLSN
		if wantLSN == 0 {
			wantLSN = manifest.MaxLSN
		}
		res, err := treedbdb.RestorePITRBackup(archiveDir, restoreDir, treedbdb.PITRRestoreOptions{
			TargetLSN:         targetLSN,
			EncryptionKeyRing: ring,
		})
		if wantLSN >= manifest.BaseLSN && !rootpublication.StableRelativeNamespaceSupported() {
			if !errors.Is(err, rootpublication.ErrNamespacePersistenceUnsupported) {
				t.Fatalf("%s/%s: expected ErrNamespacePersistenceUnsupported, got %v", cfg.name, label, err)
			}
			if _, statErr := os.Stat(restoreDir); !os.IsNotExist(statErr) {
				t.Fatalf("%s/%s: partial target state left behind on unsupported namespace: %v", cfg.name, label, statErr)
			}
			return
		}
		if err != nil {
			t.Fatalf("%s/%s: RestorePITRBackup(target=%d, base=%d, minWAL=%d, max=%d): %v",
				cfg.name, label, targetLSN, manifest.BaseLSN, manifest.MinWALLSN, manifest.MaxLSN, err)
		}
		if res.RestoredLSN != wantLSN {
			t.Fatalf("%s/%s: RestoredLSN=%d want %d", cfg.name, label, res.RestoredLSN, wantLSN)
		}

		wantModel, ok := modelsByLSN[wantLSN]
		if !ok {
			t.Fatalf("%s/%s: missing oracle model for LSN=%d", cfg.name, label, wantLSN)
		}

		restored, err := treedbdb.Open(openRestoredOpts(restoreDir))
		if err != nil {
			t.Fatalf("%s/%s: Open restored encrypted DB: %v", cfg.name, label, err)
		}
		t.Cleanup(func() {
			if restored != nil {
				_ = restored.Close()
			}
		})
		if gotLSN := restored.State().AppliedCommandLSN; gotLSN != wantLSN {
			t.Fatalf("%s/%s: restored AppliedCommandLSN=%d want %d", cfg.name, label, gotLSN, wantLSN)
		}
		if err := wantModel.EqualMap(dumpBackendDBMap(t, restored)); err != nil {
			t.Fatalf("%s/%s: restored state mismatch at LSN %d: %v", cfg.name, label, wantLSN, err)
		}

		// Verify post-restore encrypted writes + Checkpoint + reopen work cleanly.
		postModel := wantModel.Clone()
		postKey := []byte(fmt.Sprintf("enc-post-restore/%s/k1", label))
		postVal := bytes.Repeat([]byte("enc-post-restore-payload-"), 12)
		if err := restored.SetSync(postKey, postVal); err != nil {
			t.Fatalf("%s/%s: post-restore SetSync: %v", cfg.name, label, err)
		}
		postModel.Set(postKey, postVal)
		if err := restored.Checkpoint(); err != nil {
			t.Fatalf("%s/%s: post-restore Checkpoint: %v", cfg.name, label, err)
		}
		if err := restored.Close(); err != nil {
			t.Fatalf("%s/%s: post-restore Close: %v", cfg.name, label, err)
		}
		restored = nil

		reopened, err := treedbdb.Open(openRestoredOpts(restoreDir))
		if err != nil {
			t.Fatalf("%s/%s: post-restore reopen: %v", cfg.name, label, err)
		}
		t.Cleanup(func() {
			if reopened != nil {
				_ = reopened.Close()
			}
		})
		if err := postModel.EqualMap(dumpBackendDBMap(t, reopened)); err != nil {
			t.Fatalf("%s/%s: post-restore reopened mismatch: %v", cfg.name, label, err)
		}
		if err := reopened.Close(); err != nil {
			t.Fatalf("%s/%s: post-restore reopened Close: %v", cfg.name, label, err)
		}
		reopened = nil
	}

	type exportedArchive struct {
		dir      string
		manifest treedbdb.PITRManifest
	}
	var archives []exportedArchive

	for step := 2; step <= steps; step++ {
		applyStepMutation(step)

		if step%3 == 0 {
			if err := database.CheckpointWithoutCommandWALCleanup(); err != nil {
				t.Fatalf("%s seed=%d step=%d CheckpointWithoutCommandWALCleanup: %v", cfg.name, seed, step, err)
			}
			oracle.RecordBarrier(fmt.Sprintf("step=%d/Checkpoint", step))
		}

		if step == steps/2 || step == steps {
			archiveDir := filepath.Join(t.TempDir(), fmt.Sprintf("enc-pitr-arch-s%d-step%d", seed, step))
			manifest, err := treedbdb.ExportPITRBackup(database, archiveDir)
			if err != nil {
				t.Fatalf("%s seed=%d step=%d ExportPITRBackup: %v", cfg.name, seed, step, err)
			}
			wantMaxLSN := database.State().AppliedCommandLSN
			if manifest.MaxLSN != wantMaxLSN {
				t.Fatalf("%s seed=%d step=%d manifest.MaxLSN=%d want %d", cfg.name, seed, step, manifest.MaxLSN, wantMaxLSN)
			}
			if manifest.MinWALLSN != 1 {
				t.Fatalf("%s seed=%d step=%d manifest.MinWALLSN=%d want 1", cfg.name, seed, step, manifest.MinWALLSN)
			}
			if manifest.MaxLSN < 2 {
				t.Fatalf("%s seed=%d step=%d manifest.MaxLSN=%d want >= 2", cfg.name, seed, step, manifest.MaxLSN)
			}

			// Non-plaintext witness on archived encrypted WAL and value_vlog files.
			// Step 1 always appends a pointer-backed sentinel via AppendValueLogValues,
			// so a non-empty value_vlog entry MUST be present in manifest.Files.
			needles := [][]byte{[]byte(pitrWALNeedle), []byte(pitrVLogNeedle)}
			walChecked, walEncFrames := assertNoPlaintextInMatchingFiles(t, archiveDir, "wal", needles)
			if walChecked == 0 || walEncFrames == 0 {
				t.Fatalf("%s step=%d expected archived encrypted WAL files (checked=%d encFrames=%d)", cfg.name, step, walChecked, walEncFrames)
			}
			hasArchivedVLog := false
			for _, fe := range manifest.Files {
				if fe.Kind == "value_vlog" && fe.SizeBytes > 0 {
					hasArchivedVLog = true
					break
				}
			}
			if !hasArchivedVLog {
				t.Fatalf("%s step=%d manifest missing required non-empty value_vlog entry", cfg.name, step)
			}
			vlogChecked, vlogEncFrames := assertNoPlaintextInMatchingFiles(t, archiveDir, "value_vlog", needles)
			if vlogChecked == 0 || vlogEncFrames == 0 {
				t.Fatalf("%s step=%d expected archived encrypted value_vlog files (checked=%d encFrames=%d)", cfg.name, step, vlogChecked, vlogEncFrames)
			}

			archives = append(archives, exportedArchive{dir: archiveDir, manifest: manifest})
		}
	}

	if err := oracle.ValidateRecovered(dumpBackendDBMap(t, database), storagefuzz.RecoveryClean); err != nil {
		t.Fatalf("%s live DB mismatch after encrypted PITR exports: %v", cfg.name, err)
	}
	if err := database.Close(); err != nil {
		t.Fatalf("%s source DB Close: %v", cfg.name, err)
	}
	database = nil

	for idx, arch := range archives {
		m := arch.manifest
		targets := []uint64{1}
		if mid := m.MaxLSN / 2; mid > 1 && mid < m.MaxLSN {
			targets = append(targets, mid)
		}
		if m.BaseLSN > 0 && !slices.Contains(targets, m.BaseLSN) {
			targets = append(targets, m.BaseLSN)
		}
		targets = append(targets, 0) // latest (Manifest.MaxLSN)

		for _, target := range targets {
			verifyRestoreAt(arch.dir, m, target, fmt.Sprintf("a%d-lsn%d", idx, target))
		}
	}

	if runNegativeControls && len(archives) > 0 {
		last := archives[len(archives)-1]
		runEncryptedPITRFailClosedControls(t, last.dir, last.manifest, cfg.profile, ring)
	}
}

func runEncryptedPITRFailClosedControls(t *testing.T, archiveDir string, manifest treedbdb.PITRManifest, profile treedbdb.DurabilityProfile, validRing crypto.KeyRing) {
	t.Helper()

	wrongKeyRing := newEncryptionTestKeyRing(t, 1, 0xEE)
	wrongIDRing := newEncryptionTestKeyRing(t, 99, 0x31)

	rewindTarget := uint64(1)
	if manifest.MaxLSN > 2 {
		rewindTarget = manifest.MaxLSN / 2
	}

	assertNoTargetLeft := func(t *testing.T, targetDir string) {
		t.Helper()
		if _, statErr := os.Stat(targetDir); !os.IsNotExist(statErr) {
			t.Fatalf("partial target directory left behind at %s: %v", targetDir, statErr)
		}
	}

	t.Run("missing_keyring_fails_closed", func(t *testing.T) {
		targetDir := filepath.Join(t.TempDir(), "restore-missing-key")
		_, err := treedbdb.RestorePITRBackup(archiveDir, targetDir, treedbdb.PITRRestoreOptions{
			TargetLSN:         rewindTarget,
			EncryptionKeyRing: nil,
		})
		if !errors.Is(err, treedbdb.ErrPITRCorruptWAL) || !errors.Is(err, treedb.ErrMissingKeyRing) {
			t.Fatalf("RestorePITRBackup(nil keyring): err=%v want ErrPITRCorruptWAL wrapping ErrMissingKeyRing", err)
		}
		assertNoTargetLeft(t, targetDir)
	})

	t.Run("wrong_keyring_fails_closed", func(t *testing.T) {
		targetDir := filepath.Join(t.TempDir(), "restore-wrong-key")
		_, err := treedbdb.RestorePITRBackup(archiveDir, targetDir, treedbdb.PITRRestoreOptions{
			TargetLSN:         rewindTarget,
			EncryptionKeyRing: wrongKeyRing,
		})
		if !errors.Is(err, treedbdb.ErrPITRCorruptWAL) || !errors.Is(err, treedb.ErrAuthFailed) {
			t.Fatalf("RestorePITRBackup(wrong keyring): err=%v want ErrPITRCorruptWAL wrapping ErrAuthFailed", err)
		}
		assertNoTargetLeft(t, targetDir)
	})

	t.Run("unknown_key_id_fails_closed", func(t *testing.T) {
		targetDir := filepath.Join(t.TempDir(), "restore-unknown-key-id")
		_, err := treedbdb.RestorePITRBackup(archiveDir, targetDir, treedbdb.PITRRestoreOptions{
			TargetLSN:         rewindTarget,
			EncryptionKeyRing: wrongIDRing,
		})
		if !errors.Is(err, treedbdb.ErrPITRCorruptWAL) || !errors.Is(err, treedb.ErrEncryptionKeyNotFound) {
			t.Fatalf("RestorePITRBackup(unknown key ID): err=%v want ErrPITRCorruptWAL wrapping ErrEncryptionKeyNotFound", err)
		}
		assertNoTargetLeft(t, targetDir)
	})

	t.Run("tampered_encrypted_wal_fails_checksum", func(t *testing.T) {
		corruptDir := filepath.Join(t.TempDir(), "corrupt-enc-wal-checksum")
		copyEncDir(t, archiveDir, corruptDir)
		_ = flipByteInOccupiedWALFrame(t, corruptDir)

		targetDir := filepath.Join(t.TempDir(), "restore-tampered-wal-checksum")
		_, err := treedbdb.RestorePITRBackup(corruptDir, targetDir, treedbdb.PITRRestoreOptions{
			TargetLSN:         rewindTarget,
			EncryptionKeyRing: validRing,
		})
		if !errors.Is(err, treedbdb.ErrPITRChecksumMismatch) {
			t.Fatalf("RestorePITRBackup(tampered WAL): err=%v want ErrPITRChecksumMismatch", err)
		}
		assertNoTargetLeft(t, targetDir)
	})

	t.Run("tampered_encrypted_wal_aead_with_updated_manifest_fails_closed", func(t *testing.T) {
		corruptDir := filepath.Join(t.TempDir(), "corrupt-enc-wal-aead")
		copyEncDir(t, archiveDir, corruptDir)
		tamperedPath := flipByteInOccupiedWALFrame(t, corruptDir)
		updatePITRManifestFileHash(t, corruptDir, tamperedPath)

		targetDir := filepath.Join(t.TempDir(), "restore-tampered-wal-aead")
		_, err := treedbdb.RestorePITRBackup(corruptDir, targetDir, treedbdb.PITRRestoreOptions{
			TargetLSN:         rewindTarget,
			EncryptionKeyRing: validRing,
		})
		if !errors.Is(err, treedbdb.ErrPITRCorruptWAL) || !errors.Is(err, treedb.ErrAuthFailed) {
			t.Fatalf("RestorePITRBackup(AEAD-tampered WAL): err=%v want ErrPITRCorruptWAL wrapping ErrAuthFailed", err)
		}
		assertNoTargetLeft(t, targetDir)
	})

	t.Run("tampered_manifest_json_fails_closed", func(t *testing.T) {
		corruptDir := filepath.Join(t.TempDir(), "corrupt-manifest")
		copyEncDir(t, archiveDir, corruptDir)
		manifestPath := filepath.Join(corruptDir, "pitr_manifest.json")
		raw, err := os.ReadFile(manifestPath)
		if err != nil {
			t.Fatalf("ReadFile(manifest): %v", err)
		}
		if len(raw) < 4 {
			t.Fatalf("unexpectedly short manifest: %d bytes", len(raw))
		}
		raw[0] = '{'
		raw[1] = '!'
		if err := os.WriteFile(manifestPath, raw, 0o600); err != nil {
			t.Fatalf("WriteFile(corrupt manifest): %v", err)
		}

		targetDir := filepath.Join(t.TempDir(), "restore-corrupt-manifest")
		_, err = treedbdb.RestorePITRBackup(corruptDir, targetDir, treedbdb.PITRRestoreOptions{
			TargetLSN:         rewindTarget,
			EncryptionKeyRing: validRing,
		})
		if !errors.Is(err, treedbdb.ErrPITRInvalidArchive) {
			t.Fatalf("RestorePITRBackup(corrupt manifest): err=%v want ErrPITRInvalidArchive", err)
		}
		assertNoTargetLeft(t, targetDir)
	})

	// Require a non-empty value_vlog entry in manifest and verify both:
	// 1) Tampering an archived value_vlog without updating the manifest fails
	//    RestorePITRBackup directly with ErrPITRChecksumMismatch (no target published).
	// 2) Tampering an occupied value_vlog AEAD tag WITH a forged manifest SHA-256
	//    and recomputed outer record CRC32 fails closed with ErrAuthFailed on
	//    restore or value decryption.
	hasVLog := false
	for _, fe := range manifest.Files {
		if fe.Kind == "value_vlog" && fe.SizeBytes > 0 {
			hasVLog = true
			break
		}
	}
	if !hasVLog {
		t.Fatalf("manifest missing required non-empty value_vlog entry for AEAD tamper test")
	}
	t.Run("tampered_encrypted_vlog_fails_checksum", func(t *testing.T) {
		corruptDir := filepath.Join(t.TempDir(), "corrupt-enc-vlog-checksum")
		copyEncDir(t, archiveDir, corruptDir)
		_ = flipByteInOccupiedValueLogFrame(t, corruptDir)

		targetDir := filepath.Join(t.TempDir(), "restore-tampered-vlog-checksum")
		_, err := treedbdb.RestorePITRBackup(corruptDir, targetDir, treedbdb.PITRRestoreOptions{
			TargetLSN:         rewindTarget,
			EncryptionKeyRing: validRing,
		})
		if !errors.Is(err, treedbdb.ErrPITRChecksumMismatch) {
			t.Fatalf("RestorePITRBackup(tampered value_vlog): err=%v want ErrPITRChecksumMismatch", err)
		}
		assertNoTargetLeft(t, targetDir)
	})
	t.Run("tampered_encrypted_vlog_aead_with_forged_manifest_fails_auth", func(t *testing.T) {
		corruptDir := filepath.Join(t.TempDir(), "corrupt-enc-vlog-aead")
		copyEncDir(t, archiveDir, corruptDir)
		tamperedPath := flipByteInOccupiedValueLogFrame(t, corruptDir)
		updatePITRManifestFileHash(t, corruptDir, tamperedPath)

		targetDir := filepath.Join(t.TempDir(), "restore-tampered-vlog-aead")
		_, restoreErr := treedbdb.RestorePITRBackup(corruptDir, targetDir, treedbdb.PITRRestoreOptions{
			TargetLSN:         rewindTarget,
			EncryptionKeyRing: validRing,
		})
		if restoreErr != nil {
			if !errors.Is(restoreErr, treedb.ErrAuthFailed) {
				t.Fatalf("RestorePITRBackup(AEAD-tampered vlog): err=%v want ErrAuthFailed", restoreErr)
			}
			assertNoTargetLeft(t, targetDir)
			return
		}
		// When the archive manifest SHA-256 and outer record CRC32 are both forged,
		// RID header scanning does not decrypt payload bytes; opening and reading
		// values from the restored DB MUST still fail closed with ErrAuthFailed.
		tamperedOpenOpts := treedbdb.Options{
			Dir:                    targetDir,
			DisableBackgroundPrune: true,
			ResolvedProfile:        profile,
			EncryptionKeyRing:      validRing,
		}
		if profile == treedbdb.ProfileCommandWALRelaxed {
			tamperedOpenOpts.Durability = treedbdb.DurabilityWALOnRelaxed
		}
		d, openErr := treedbdb.Open(tamperedOpenOpts)
		if openErr != nil {
			if !errors.Is(openErr, treedb.ErrAuthFailed) {
				t.Fatalf("Open(tampered vlog): err=%v want ErrAuthFailed", openErr)
			}
			return
		}
		defer func() { _ = d.Close() }()
		it, itErr := d.Iterator(nil, nil)
		if itErr != nil {
			if !errors.Is(itErr, treedb.ErrAuthFailed) {
				t.Fatalf("Iterator(tampered vlog): err=%v want ErrAuthFailed", itErr)
			}
			return
		}
		var sawErr error
		for it.Valid() {
			if _, gerr := d.Get(it.Key()); gerr != nil {
				sawErr = gerr
				break
			}
			it.Next()
		}
		if sawErr == nil {
			sawErr = it.Error()
		}
		_ = it.Close()
		if !errors.Is(sawErr, treedb.ErrAuthFailed) {
			t.Fatalf("readback of AEAD-tampered archived value_vlog: err=%v want ErrAuthFailed", sawErr)
		}
	})
}

func updatePITRManifestFileHash(t testing.TB, archiveDir, modifiedAbsPath string) {
	t.Helper()
	rel, err := filepath.Rel(archiveDir, modifiedAbsPath)
	if err != nil {
		t.Fatalf("Rel(%s, %s): %v", archiveDir, modifiedAbsPath, err)
	}
	slashRel := filepath.ToSlash(rel)

	manifestPath := filepath.Join(archiveDir, "pitr_manifest.json")
	raw, err := os.ReadFile(manifestPath)
	if err != nil {
		t.Fatalf("ReadFile(manifest): %v", err)
	}
	var m treedbdb.PITRManifest
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatalf("Unmarshal(manifest): %v", err)
	}
	data, err := os.ReadFile(modifiedAbsPath)
	if err != nil {
		t.Fatalf("ReadFile(%s): %v", modifiedAbsPath, err)
	}
	sum := sha256.Sum256(data)
	updated := false
	for i := range m.Files {
		if m.Files[i].RelPath == slashRel {
			m.Files[i].SizeBytes = int64(len(data))
			m.Files[i].SHA256 = hex.EncodeToString(sum[:])
			updated = true
			break
		}
	}
	if !updated {
		t.Fatalf("manifest missing entry for %q", slashRel)
	}
	out, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		t.Fatalf("MarshalIndent(manifest): %v", err)
	}
	if err := os.WriteFile(manifestPath, out, 0o600); err != nil {
		t.Fatalf("WriteFile(manifest): %v", err)
	}
}

func TestStorageEncryptionPITRSmoke(t *testing.T) {
	cases := []encryptedPITRConfig{
		{
			name:          "durable_vlog_off_lane1",
			profile:       treedbdb.ProfileCommandWALDurable,
			compression:   treedbdb.ValueLogCompressionOff,
			forcePointers: true,
			journalLanes:  1,
		},
		{
			name:          "relaxed_vlog_block_zstd_lane2",
			profile:       treedbdb.ProfileCommandWALRelaxed,
			compression:   treedbdb.ValueLogCompressionBlock,
			blockCodec:    treedbdb.ValueLogBlockZSTD,
			forcePointers: true,
			journalLanes:  2,
		},
		{
			name:          "durable_vlog_auto_lane1",
			profile:       treedbdb.ProfileCommandWALDurable,
			compression:   treedbdb.ValueLogCompressionAuto,
			forcePointers: false,
			journalLanes:  1,
		},
	}

	for idx, cfg := range cases {
		cfg := cfg
		seed := int64(65650100 + idx*19)
		runNeg := idx == 0
		t.Run(cfg.name, func(t *testing.T) {
			runEncryptedPITRScenario(t, cfg, seed, 6, runNeg)
		})
	}
}

func TestStorageEncryptionPITRStress(t *testing.T) {
	if testing.Short() || os.Getenv("TREEDB_STORAGEFUZZ_STRESS") != "1" {
		t.Skip("set TREEDB_STORAGEFUZZ_STRESS=1 to run encrypted PITR stress suite")
	}

	cases := []encryptedPITRConfig{
		{
			name:          "durable_vlog_off_lane1",
			profile:       treedbdb.ProfileCommandWALDurable,
			compression:   treedbdb.ValueLogCompressionOff,
			forcePointers: true,
			journalLanes:  1,
		},
		{
			name:          "relaxed_vlog_snappy_lane2",
			profile:       treedbdb.ProfileCommandWALRelaxed,
			compression:   treedbdb.ValueLogCompressionBlock,
			blockCodec:    treedbdb.ValueLogBlockSnappy,
			forcePointers: true,
			journalLanes:  2,
		},
		{
			name:          "durable_vlog_lz4_lane2",
			profile:       treedbdb.ProfileCommandWALDurable,
			compression:   treedbdb.ValueLogCompressionBlock,
			blockCodec:    treedbdb.ValueLogBlockLZ4,
			forcePointers: true,
			journalLanes:  2,
		},
		{
			name:          "relaxed_vlog_zstd_lane2",
			profile:       treedbdb.ProfileCommandWALRelaxed,
			compression:   treedbdb.ValueLogCompressionBlock,
			blockCodec:    treedbdb.ValueLogBlockZSTD,
			forcePointers: true,
			journalLanes:  2,
		},
		{
			name:          "durable_vlog_auto_lane2",
			profile:       treedbdb.ProfileCommandWALDurable,
			compression:   treedbdb.ValueLogCompressionAuto,
			forcePointers: false,
			journalLanes:  2,
		},
	}

	for idx, cfg := range cases {
		cfg := cfg
		seed := int64(65651000 + idx*37)
		t.Run(cfg.name, func(t *testing.T) {
			runEncryptedPITRScenario(t, cfg, seed, 12, idx == 0 || idx == 3)
		})
	}
}

// =============================================================================
// Live Multi-Version KeyRing Rotation & Key Retirement Fuzz
// =============================================================================

// rotatableKeyRing is a lock-free thread-safe EncryptionKeyRing wrapper that
// supports live in-place rotation of the active key while preserving older keys
// for decryption.
type rotatableKeyRing struct {
	cur atomic.Pointer[treedb.StaticKeyRing]
}

func newRotatableKeyRing(initial *treedb.StaticKeyRing) *rotatableKeyRing {
	r := &rotatableKeyRing{}
	r.cur.Store(initial)
	return r
}

func (r *rotatableKeyRing) Rotate(next *treedb.StaticKeyRing) {
	r.cur.Store(next)
}

func (r *rotatableKeyRing) ActiveKey() (uint32, cipher.AEAD) {
	cur := r.cur.Load()
	if cur == nil {
		return 0, nil
	}
	return cur.ActiveKey()
}

func (r *rotatableKeyRing) KeyByID(keyID uint32) (cipher.AEAD, error) {
	cur := r.cur.Load()
	if cur == nil {
		return nil, crypto.ErrMissingKeyRing
	}
	return cur.KeyByID(keyID)
}

func makeRawAES256Key(seed byte) []byte {
	k := make([]byte, crypto.AES256KeySize)
	for i := range k {
		k[i] = seed ^ byte(i*29+7)
	}
	return k
}

type keyRotationConfig struct {
	name          string
	profile       treedb.Profile
	compression   treedb.ValueLogCompressionMode
	blockCodec    treedb.ValueLogBlockCodec
	forcePointers bool
	compactIndex  bool
}

func (c keyRotationConfig) buildOptions(dir string, ring treedb.EncryptionKeyRing) treedb.Options {
	opts := treedb.OptionsFor(c.profile, dir)
	opts.EncryptionKeyRing = ring
	opts.FlushThreshold = 32 << 10
	opts.MemtableShards = 2
	opts.ValueLog.PointerThreshold = 64
	opts.ValueLog.ForcePointers = c.forcePointers
	opts.ValueLog.Compression = c.compression
	if c.compression == treedb.ValueLogCompressionBlock {
		opts.ValueLog.BlockCodec = c.blockCodec
	}
	// Keep outer leaves inline in index.db so ValueLogRewriteOnline + ValueLogGC
	// evacuates 100% of key-v1 value_vlog segments cleanly before retiring v1.
	opts.IndexOuterLeavesInValueLog = false
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	opts.BackgroundIndexVacuumInterval = -1
	opts.BackgroundStorageCompactionInterval = -1
	return opts
}

func runEncryptedKeyRotationScenario(t *testing.T, cfg keyRotationConfig, seed int64, keyCount int) {
	t.Helper()
	registerEncryptionGoLeakCheck(t)

	dir := t.TempDir()
	k1 := makeRawAES256Key(byte(0x11 + (seed & 0x3f)))
	k2 := makeRawAES256Key(byte(0x71 + (seed & 0x3f)))

	ringV1, err := treedb.NewSingleKeyRing(1, k1)
	if err != nil {
		t.Fatalf("NewSingleKeyRing(v1): %v", err)
	}
	ringV12, err := treedb.NewStaticKeyRing(2, map[uint32][]byte{1: k1, 2: k2})
	if err != nil {
		t.Fatalf("NewStaticKeyRing(v12): %v", err)
	}
	ringV2, err := treedb.NewSingleKeyRing(2, k2)
	if err != nil {
		t.Fatalf("NewSingleKeyRing(v2): %v", err)
	}

	liveRing := newRotatableKeyRing(ringV1)
	opts := cfg.buildOptions(dir, liveRing)

	db, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("%s Open(v1): %v", cfg.name, err)
	}
	t.Cleanup(func() {
		if db != nil {
			_ = db.Close()
		}
	})

	model := storagefuzz.NewModel()
	makeVal := func(phase, idx int) []byte {
		return (storagefuzz.ValueDesc{
			Class:   storagefuzz.ValVLogMedium,
			Pattern: storagefuzz.ValuePattern((phase + idx) % 3),
			Seed:    uint16((int(seed) + phase*1009 + idx*37) & 0xffff),
			Length:  uint32(512 + (idx%5)*256),
		}).Materialize()
	}

	// Phase 1: Write initial dataset under active key v1.
	b1 := db.NewBatch()
	for i := 0; i < keyCount; i++ {
		k := []byte(fmt.Sprintf("rot/v1/k%04d", i))
		v := makeVal(1, i)
		if err := b1.Set(k, v); err != nil {
			_ = b1.Close()
			t.Fatalf("%s phase1 Set(%d): %v", cfg.name, i, err)
		}
		model.Set(k, v)
	}
	if err := b1.WriteSync(); err != nil {
		_ = b1.Close()
		t.Fatalf("%s phase1 WriteSync: %v", cfg.name, err)
	}
	if err := b1.Close(); err != nil {
		t.Fatalf("%s phase1 Batch.Close: %v", cfg.name, err)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("%s phase1 Checkpoint: %v", cfg.name, err)
	}

	// Phase 2: Live in-place rotation to active key v2 (retaining v1 for decrypt)
	// without closing the DB handle.
	liveRing.Rotate(ringV12)

	b2 := db.NewBatch()
	for i := 0; i < keyCount; i++ {
		switch {
		case i%4 == 0:
			// Delete a quarter of v1 keys under v2.
			k := []byte(fmt.Sprintf("rot/v1/k%04d", i))
			if err := b2.Delete(k); err != nil {
				_ = b2.Close()
				t.Fatalf("%s phase2 Delete(%d): %v", cfg.name, i, err)
			}
			model.Delete(k)
		case i%4 == 1:
			// Overwrite a quarter of v1 keys under v2.
			k := []byte(fmt.Sprintf("rot/v1/k%04d", i))
			v := makeVal(2, i)
			if err := b2.Set(k, v); err != nil {
				_ = b2.Close()
				t.Fatalf("%s phase2 Overwrite(%d): %v", cfg.name, i, err)
			}
			model.Set(k, v)
		}
		// Write fresh keys under v2.
		if i < keyCount/2 {
			kNew := []byte(fmt.Sprintf("rot/v2/k%04d", i))
			vNew := makeVal(3, i)
			if err := b2.Set(kNew, vNew); err != nil {
				_ = b2.Close()
				t.Fatalf("%s phase2 SetNew(%d): %v", cfg.name, i, err)
			}
			model.Set(kNew, vNew)
		}
	}
	if err := b2.WriteSync(); err != nil {
		_ = b2.Close()
		t.Fatalf("%s phase2 WriteSync: %v", cfg.name, err)
	}
	if err := b2.Close(); err != nil {
		t.Fatalf("%s phase2 Batch.Close: %v", cfg.name, err)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("%s phase2 Checkpoint: %v", cfg.name, err)
	}

	// Verify live parity across mixed v1+v2 encrypted segments before rewrite.
	if err := model.EqualMap(dumpDBMap(t, db)); err != nil {
		t.Fatalf("%s live mixed v1+v2 parity mismatch: %v", cfg.name, err)
	}

	// Close so all v1 value-log segments are sealed and eligible for online
	// rewrite + strict GC.
	if err := db.Close(); err != nil {
		t.Fatalf("%s pre-rewrite Close: %v", cfg.name, err)
	}
	db = nil

	// Negative & live-rotation witness BEFORE rewrite/GC:
	// 1. With {v2} alone: surviving v1 key (rot/v1/k0002) MUST fail closed with
	//    ErrEncryptionKeyNotFound, while fresh phase-2 key (rot/v2/k0000) MUST
	//    decrypt cleanly, proving the live writer switched to v2 immediately.
	// 2. With {v1} alone: fresh phase-2 key (rot/v2/k0000) MUST fail closed with
	//    ErrEncryptionKeyNotFound, proving phase-2 writes did NOT reuse v1.
	{
		v2OnlyOpts := cfg.buildOptions(dir, ringV2)
		v2OnlyOpts.ReadOnly = true
		roV2, openErr := treedb.Open(v2OnlyOpts)
		if openErr != nil {
			if !errors.Is(openErr, treedb.ErrEncryptionKeyNotFound) {
				t.Fatalf("%s unrewritten v1 DB Open(v2-only): err=%v want ErrEncryptionKeyNotFound", cfg.name, openErr)
			}
		} else {
			gotV1, getV1Err := roV2.Get([]byte("rot/v1/k0002"))
			if !errors.Is(getV1Err, treedb.ErrEncryptionKeyNotFound) {
				_ = roV2.Close()
				t.Fatalf("%s unrewritten v1 DB Get(v1-key, v2-only): got len=%d err=%v want ErrEncryptionKeyNotFound", cfg.name, len(gotV1), getV1Err)
			}
			gotV2, getV2Err := roV2.Get([]byte("rot/v2/k0000"))
			_ = roV2.Close()
			wantV2, ok := model.Get([]byte("rot/v2/k0000"))
			if !ok || getV2Err != nil || !bytes.Equal(gotV2, wantV2) {
				t.Fatalf("%s live-rotated phase-2 key Get(v2-only): err=%v len=%d want len=%d", cfg.name, getV2Err, len(gotV2), len(wantV2))
			}
		}

		v1OnlyOpts := cfg.buildOptions(dir, ringV1)
		v1OnlyOpts.ReadOnly = true
		roV1, openErr := treedb.Open(v1OnlyOpts)
		if openErr != nil {
			if !errors.Is(openErr, treedb.ErrEncryptionKeyNotFound) {
				t.Fatalf("%s mixed DB Open(v1-only): err=%v want ErrEncryptionKeyNotFound", cfg.name, openErr)
			}
		} else {
			gotV2, getErr := roV1.Get([]byte("rot/v2/k0000"))
			_ = roV1.Close()
			if !errors.Is(getErr, treedb.ErrEncryptionKeyNotFound) {
				t.Fatalf("%s live-rotated phase-2 key Get(v1-only): got len=%d err=%v want ErrEncryptionKeyNotFound", cfg.name, len(gotV2), getErr)
			}
		}
	}

	optsV12 := cfg.buildOptions(dir, ringV12)
	db, err = treedb.Open(optsV12)
	if err != nil {
		t.Fatalf("%s Reopen({v1,v2}): %v", cfg.name, err)
	}
	if err := model.EqualMap(dumpDBMap(t, db)); err != nil {
		t.Fatalf("%s reopen({v1,v2}) parity mismatch: %v", cfg.name, err)
	}

	// Record all pre-rewrite value_vlog segments (containing v1 ciphertext)
	// before Phase 3 so we can verify physical crypto-shredding after rewrite+GC.
	var preRewriteVLogPaths []string
	if walkErr := filepath.Walk(dir, func(p string, info os.FileInfo, wErr error) error {
		if wErr != nil || info == nil || info.IsDir() {
			return wErr
		}
		if filepath.Base(filepath.Dir(p)) == "value_vlog" &&
			len(info.Name()) > 10 &&
			info.Name()[:6] == "value-" &&
			filepath.Ext(info.Name()) == ".log" {
			preRewriteVLogPaths = append(preRewriteVLogPaths, p)
		}
		return nil
	}); walkErr != nil {
		t.Fatalf("%s walk pre-rewrite value_vlog: %v", cfg.name, walkErr)
	}
	if len(preRewriteVLogPaths) == 0 {
		t.Fatalf("%s expected >=1 pre-rewrite value_vlog segment before key rotation rewrite", cfg.name)
	}

	// Phase 3: Re-encrypt surviving v1 values under active key v2 via
	// ValueLogRewriteOnline(RotateActiveSegments: true) + Checkpoint + ValueLogGC
	// (+ optional CompactIndex).
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	rewriteStats, err := db.ValueLogRewriteOnline(ctx, treedb.ValueLogRewriteOnlineOptions{
		BatchSize:            32,
		SyncEachBatch:        true,
		RotateActiveSegments: true,
	})
	if err != nil {
		t.Fatalf("%s ValueLogRewriteOnline: %v", cfg.name, err)
	}
	if rewriteStats.RecordsCopied == 0 || rewriteStats.BytesAfter == 0 {
		t.Fatalf("%s ValueLogRewriteOnline did not rewrite records: stats=%+v", cfg.name, rewriteStats)
	}
	if cfg.compactIndex {
		if err := db.CompactIndex(); err != nil {
			t.Fatalf("%s CompactIndex: %v", cfg.name, err)
		}
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("%s post-rewrite Checkpoint #1: %v", cfg.name, err)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("%s post-rewrite Checkpoint #2: %v", cfg.name, err)
	}
	// Run strict ValueLogGC; because RotateActiveSegments sealed and rotated
	// active value-log lanes before rewrite, every pre-rewrite v1 segment must
	// be physically deleted from disk (crypto-shredding).
	gcStats, err := db.ValueLogGC(ctx, treedb.ValueLogGCOptions{Mode: treedb.ValueLogGCModeStrict})
	if err != nil {
		t.Fatalf("%s ValueLogGC: %v", cfg.name, err)
	}
	if gcStats.FailClosedToDryRun || gcStats.SegmentsDeleted != gcStats.SegmentsEligible {
		t.Fatalf("%s ValueLogGC did not delete all eligible segments or fell back to dry-run: %+v", cfg.name, gcStats)
	}
	if runtime.GOOS != "windows" {
		for _, oldSeg := range preRewriteVLogPaths {
			if _, statErr := os.Stat(oldSeg); !os.IsNotExist(statErr) {
				t.Fatalf("%s crypto-shredding failed: pre-rotation v1 segment %s still exists after RotateActiveSegments+ValueLogGC (statErr=%v, gcStats=%+v)", cfg.name, filepath.Base(oldSeg), statErr, gcStats)
			}
		}
	}
	if err := model.EqualMap(dumpDBMap(t, db)); err != nil {
		t.Fatalf("%s post-rewrite live parity mismatch: %v", cfg.name, err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("%s post-rewrite Close: %v", cfg.name, err)
	}
	db = nil

	// Phase 4: Reopen with {v1, v2} and verify full parity.
	dbV12, err := treedb.Open(optsV12)
	if err != nil {
		t.Fatalf("%s post-rewrite Reopen({v1,v2}): %v", cfg.name, err)
	}
	t.Cleanup(func() {
		if dbV12 != nil {
			_ = dbV12.Close()
		}
	})
	if err := model.EqualMap(dumpDBMap(t, dbV12)); err != nil {
		t.Fatalf("%s post-rewrite {v1,v2} parity mismatch: %v", cfg.name, err)
	}
	if err := dbV12.Close(); err != nil {
		t.Fatalf("%s post-rewrite {v1,v2} Close: %v", cfg.name, err)
	}
	dbV12 = nil

	// Phase 5: Retire v1 completely — reopen with {v2} alone and verify full
	// parity plus healthy post-retirement writes and reopen!
	optsV2 := cfg.buildOptions(dir, ringV2)
	dbV2, err := treedb.Open(optsV2)
	if err != nil {
		t.Fatalf("%s post-retirement Reopen({v2}-only): %v", cfg.name, err)
	}
	t.Cleanup(func() {
		if dbV2 != nil {
			_ = dbV2.Close()
		}
	})
	if err := model.EqualMap(dumpDBMap(t, dbV2)); err != nil {
		t.Fatalf("%s post-retirement {v2}-only parity mismatch: %v", cfg.name, err)
	}

	postKey := []byte("rot/v2/post-retirement")
	postVal := makeVal(9, 42)
	if err := dbV2.SetSync(postKey, postVal); err != nil {
		t.Fatalf("%s post-retirement SetSync: %v", cfg.name, err)
	}
	model.Set(postKey, postVal)
	if err := dbV2.Checkpoint(); err != nil {
		t.Fatalf("%s post-retirement Checkpoint: %v", cfg.name, err)
	}
	if err := dbV2.Close(); err != nil {
		t.Fatalf("%s post-retirement Close: %v", cfg.name, err)
	}
	dbV2 = nil

	finalDB, err := treedb.Open(optsV2)
	if err != nil {
		t.Fatalf("%s final {v2}-only Reopen: %v", cfg.name, err)
	}
	t.Cleanup(func() {
		if finalDB != nil {
			_ = finalDB.Close()
		}
	})
	if err := model.EqualMap(dumpDBMap(t, finalDB)); err != nil {
		t.Fatalf("%s final {v2}-only parity mismatch: %v", cfg.name, err)
	}
	if err := finalDB.Close(); err != nil {
		t.Fatalf("%s final {v2}-only Close: %v", cfg.name, err)
	}
	finalDB = nil

	// Post-retirement encryption proof: rewritten v1 keys must actually be
	// encrypted under v2 (NOT plaintext and NOT still v1), so reopening with
	// nil keyring fails with ErrMissingKeyRing and reopening with {v1}-only
	// fails with ErrEncryptionKeyNotFound.
	for _, check := range []struct {
		label   string
		ring    treedb.EncryptionKeyRing
		wantErr error
	}{
		{"nil_keyring", nil, treedb.ErrMissingKeyRing},
		{"retired_v1_only", ringV1, treedb.ErrEncryptionKeyNotFound},
	} {
		roOpts := cfg.buildOptions(dir, check.ring)
		roOpts.ReadOnly = true
		roDB, openErr := treedb.Open(roOpts)
		if openErr != nil {
			if !errors.Is(openErr, check.wantErr) {
				t.Fatalf("%s post-retirement Open(%s): err=%v want %v", cfg.name, check.label, openErr, check.wantErr)
			}
			continue
		}
		_, getErr := roDB.Get([]byte("rot/v1/k0002"))
		_ = roDB.Close()
		if !errors.Is(getErr, check.wantErr) {
			t.Fatalf("%s post-retirement Get(rot/v1/k0002, %s): err=%v want %v", cfg.name, check.label, getErr, check.wantErr)
		}
	}
}

func TestStorageEncryptionKeyRotationSmoke(t *testing.T) {
	cases := []keyRotationConfig{
		{
			name:          "relaxed_off",
			profile:       treedb.ProfileCommandWALRelaxed,
			compression:   treedb.ValueLogCompressionOff,
			forcePointers: true,
		},
		{
			name:          "durable_zstd",
			profile:       treedb.ProfileCommandWALDurable,
			compression:   treedb.ValueLogCompressionBlock,
			blockCodec:    treedb.ValueLogBlockZSTD,
			forcePointers: true,
		},
		{
			name:          "nowal_lz4_compact_index",
			profile:       treedb.ProfileNoWALFast,
			compression:   treedb.ValueLogCompressionBlock,
			blockCodec:    treedb.ValueLogBlockLZ4,
			forcePointers: true,
			compactIndex:  true,
		},
	}

	for idx, cfg := range cases {
		cfg := cfg
		seed := int64(65652000 + idx*23)
		t.Run(cfg.name, func(t *testing.T) {
			runEncryptedKeyRotationScenario(t, cfg, seed, 64)
		})
	}
}

func TestStorageEncryptionKeyRotationStress(t *testing.T) {
	if testing.Short() || os.Getenv("TREEDB_STORAGEFUZZ_STRESS") != "1" {
		t.Skip("set TREEDB_STORAGEFUZZ_STRESS=1 to run encrypted key rotation stress suite")
	}

	profiles := []treedb.Profile{
		treedb.ProfileCommandWALDurable,
		treedb.ProfileCommandWALRelaxed,
		treedb.ProfileNoWALFast,
	}
	codecs := allMaintenanceCodecConfigs()

	for pIdx, prof := range profiles {
		prof := prof
		for cIdx, codec := range codecs {
			codec := codec
			cfg := keyRotationConfig{
				name:          fmt.Sprintf("%s_%s", prof, codec.name),
				profile:       prof,
				compression:   codec.compression,
				blockCodec:    codec.blockCodec,
				forcePointers: true,
				compactIndex:  prof == treedb.ProfileNoWALFast,
			}
			seed := int64(65653000 + pIdx*100 + cIdx*7)
			t.Run(cfg.name, func(t *testing.T) {
				runEncryptedKeyRotationScenario(t, cfg, seed, 128)
			})
		}
	}
}
