package db

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
)

func writePITRTestBatch(t testing.TB, database *DB, sets map[string][]byte, deletes ...string) uint64 {
	t.Helper()
	b := database.NewBatch()
	for k, v := range sets {
		if err := b.Set([]byte(k), v); err != nil {
			t.Fatalf("Set(%q): %v", k, err)
		}
	}
	for _, k := range deletes {
		if err := b.Delete([]byte(k)); err != nil {
			t.Fatalf("Delete(%q): %v", k, err)
		}
	}
	if err := b.WriteSync(); err != nil {
		t.Fatalf("WriteSync: %v", err)
	}
	if err := b.Close(); err != nil {
		t.Fatalf("Close batch: %v", err)
	}
	return database.State().AppliedCommandLSN
}

func buildPITRFiveLSNDB(t testing.TB) (*DB, string, []byte) {
	t.Helper()
	dir := t.TempDir()
	cfg, _, err := LoadFormatConfig(dir)
	if err != nil {
		t.Fatalf("LoadFormatConfig: %v", err)
	}
	cfg.RequiredFeatures = appendRequiredFormatFeature(cfg.RequiredFeatures, RequiredFeatureCommandWALV1)
	if err := SaveFormatConfig(dir, cfg); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	opts := Options{
		Dir:                    dir,
		DisableBackgroundPrune: true,
	}
	database, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = database.Close() })

	largeVal := bytes.Repeat([]byte("large-pitr-payload-"), 16) // > 64 bytes -> value_vlog pointer
	lsn1 := writePITRTestBatch(t, database, map[string][]byte{
		"k1":      []byte("v1"),
		"mutable": []byte("at-lsn-1"),
		"to-del":  []byte("alive-at-1"),
	})
	lsn2 := writePITRTestBatch(t, database, map[string][]byte{
		"k2":      []byte("v2"),
		"large":   largeVal,
		"mutable": []byte("at-lsn-2"),
	})
	lsn3 := writePITRTestBatch(t, database, map[string][]byte{
		"k3":      []byte("v3"),
		"mutable": []byte("at-lsn-3"),
	}, "to-del")
	lsn4 := writePITRTestBatch(t, database, map[string][]byte{
		"k4": []byte("v4"),
	})
	lsn5 := writePITRTestBatch(t, database, map[string][]byte{
		"k5":      []byte("v5"),
		"mutable": []byte("at-lsn-5"),
	})
	if lsn1 != 1 || lsn2 != 2 || lsn3 != 3 || lsn4 != 4 || lsn5 != 5 {
		t.Fatalf("unexpected LSN progression: %d,%d,%d,%d,%d", lsn1, lsn2, lsn3, lsn4, lsn5)
	}
	return database, dir, largeVal
}

func TestPITRBackupRestoreIntermediateLSN(t *testing.T) {
	database, _, largeVal := buildPITRFiveLSNDB(t)

	archiveDir := filepath.Join(t.TempDir(), "pitr-archive")
	manifest, err := ExportPITRBackup(database, archiveDir)
	if err != nil {
		t.Fatalf("ExportPITRBackup: %v", err)
	}
	if manifest.MaxLSN != 5 {
		t.Fatalf("manifest.MaxLSN=%d want 5", manifest.MaxLSN)
	}
	if manifest.MinWALLSN != 1 {
		t.Fatalf("manifest.MinWALLSN=%d want 1", manifest.MinWALLSN)
	}
	if len(manifest.Files) == 0 {
		t.Fatalf("manifest.Files is empty")
	}

	restoreDir := filepath.Join(t.TempDir(), "restored-lsn-2")
	res, err := RestorePITRBackup(archiveDir, restoreDir, PITRRestoreOptions{TargetLSN: 2})
	if err != nil {
		t.Fatalf("RestorePITRBackup(TargetLSN=2): %v", err)
	}
	if res.RestoredLSN != 2 {
		t.Fatalf("RestoredLSN=%d want 2", res.RestoredLSN)
	}

	verifyLSN2 := func(label string) {
		t.Helper()
		reopened, err := Open(Options{Dir: restoreDir, DisableBackgroundPrune: true})
		if err != nil {
			t.Fatalf("%s Open restored DB: %v", label, err)
		}
		defer func() {
			if err := reopened.Close(); err != nil {
				t.Fatalf("%s Close restored DB: %v", label, err)
			}
		}()
		if got := reopened.State().AppliedCommandLSN; got != 2 {
			t.Fatalf("%s AppliedCommandLSN=%d want 2", label, got)
		}
		assertDBValue(t, reopened, "k1", "v1")
		assertDBValue(t, reopened, "k2", "v2")
		assertDBValue(t, reopened, "mutable", "at-lsn-2")
		assertDBValue(t, reopened, "to-del", "alive-at-1")
		gotLarge, err := reopened.Get([]byte("large"))
		if err != nil || !bytes.Equal(gotLarge, largeVal) {
			t.Fatalf("%s Get(large) len=%d err=%v want len=%d", label, len(gotLarge), err, len(largeVal))
		}
		for _, absent := range []string{"k3", "k4", "k5"} {
			got, err := reopened.Get([]byte(absent))
			if err != nil || got != nil {
				t.Fatalf("%s Get(%q)=%q err=%v want absent", label, absent, got, err)
			}
		}
	}

	verifyLSN2("initial-open")
	verifyLSN2("reopen")
}

func TestPITRBackupRestoreLatestLSN(t *testing.T) {
	database, _, largeVal := buildPITRFiveLSNDB(t)

	archiveDir := filepath.Join(t.TempDir(), "pitr-archive-latest")
	manifest, err := ExportPITRBackup(database, archiveDir)
	if err != nil {
		t.Fatalf("ExportPITRBackup: %v", err)
	}
	if manifest.MaxLSN != 5 {
		t.Fatalf("manifest.MaxLSN=%d want 5", manifest.MaxLSN)
	}

	restoreDir := filepath.Join(t.TempDir(), "restored-latest")
	res, err := RestorePITRBackup(archiveDir, restoreDir, PITRRestoreOptions{TargetLSN: 0})
	if !rootpublication.StableRelativeNamespaceSupported() {
		if !errors.Is(err, rootpublication.ErrNamespacePersistenceUnsupported) {
			t.Fatalf("RestorePITRBackup(latest) on unsupported namespace: err=%v want ErrNamespacePersistenceUnsupported", err)
		}
		if _, statErr := os.Stat(restoreDir); !os.IsNotExist(statErr) {
			t.Fatalf("partial target state left behind on unsupported namespace: %v", statErr)
		}
		return
	}
	if err != nil {
		t.Fatalf("RestorePITRBackup(latest): %v", err)
	}
	if res.RestoredLSN != 5 {
		t.Fatalf("RestoredLSN=%d want 5", res.RestoredLSN)
	}

	verifyLSN5 := func(label string) {
		t.Helper()
		reopened, err := Open(Options{Dir: restoreDir, DisableBackgroundPrune: true})
		if err != nil {
			t.Fatalf("%s Open restored DB: %v", label, err)
		}
		defer func() {
			if err := reopened.Close(); err != nil {
				t.Fatalf("%s Close restored DB: %v", label, err)
			}
		}()
		if got := reopened.State().AppliedCommandLSN; got != 5 {
			t.Fatalf("%s AppliedCommandLSN=%d want 5", label, got)
		}
		assertDBValue(t, reopened, "k1", "v1")
		assertDBValue(t, reopened, "k2", "v2")
		assertDBValue(t, reopened, "k3", "v3")
		assertDBValue(t, reopened, "k4", "v4")
		assertDBValue(t, reopened, "k5", "v5")
		assertDBValue(t, reopened, "mutable", "at-lsn-5")
		if got, err := reopened.Get([]byte("to-del")); err != nil || got != nil {
			t.Fatalf("%s Get(to-del)=%q err=%v want deleted", label, got, err)
		}
		gotLarge, err := reopened.Get([]byte("large"))
		if err != nil || !bytes.Equal(gotLarge, largeVal) {
			t.Fatalf("%s Get(large) len=%d err=%v want len=%d", label, len(gotLarge), err, len(largeVal))
		}
	}

	verifyLSN5("initial-open")
	verifyLSN5("reopen")
}

func TestPITRBackupRestoreFailClosed(t *testing.T) {
	database, _, _ := buildPITRFiveLSNDB(t)

	archiveDir := filepath.Join(t.TempDir(), "pitr-archive-failclosed")
	if _, err := ExportPITRBackup(database, archiveDir); err != nil {
		t.Fatalf("ExportPITRBackup: %v", err)
	}

	t.Run("non_empty_target_dir", func(t *testing.T) {
		nonEmpty := t.TempDir()
		sentinel := filepath.Join(nonEmpty, "keep.txt")
		if err := os.WriteFile(sentinel, []byte("untouched"), 0o600); err != nil {
			t.Fatal(err)
		}
		_, err := RestorePITRBackup(archiveDir, nonEmpty, PITRRestoreOptions{TargetLSN: 2})
		if !errors.Is(err, ErrPITRTargetNotEmpty) {
			t.Fatalf("err=%v want ErrPITRTargetNotEmpty", err)
		}
		got, err := os.ReadFile(sentinel)
		if err != nil || string(got) != "untouched" {
			t.Fatalf("sentinel modified: %q err=%v", got, err)
		}
	})

	t.Run("target_lsn_out_of_range", func(t *testing.T) {
		target := filepath.Join(t.TempDir(), "out-of-range")
		_, err := RestorePITRBackup(archiveDir, target, PITRRestoreOptions{TargetLSN: 99})
		if !errors.Is(err, ErrPITRTargetLSNOutOfRange) {
			t.Fatalf("err=%v want ErrPITRTargetLSNOutOfRange", err)
		}
		if _, statErr := os.Stat(target); !os.IsNotExist(statErr) {
			t.Fatalf("partial target state left behind: %v", statErr)
		}
	})

	t.Run("checksum_mismatch", func(t *testing.T) {
		corruptArchive := filepath.Join(t.TempDir(), "corrupt-checksum")
		copyDirForPITRTest(t, archiveDir, corruptArchive)
		indexPath := filepath.Join(corruptArchive, "index.db")
		data, err := os.ReadFile(indexPath)
		if err != nil {
			t.Fatal(err)
		}
		data[0] ^= 0xff
		if err := os.WriteFile(indexPath, data, 0o600); err != nil {
			t.Fatal(err)
		}
		target := filepath.Join(t.TempDir(), "target-checksum")
		_, err = RestorePITRBackup(corruptArchive, target, PITRRestoreOptions{TargetLSN: 0})
		if !errors.Is(err, ErrPITRChecksumMismatch) {
			t.Fatalf("err=%v want ErrPITRChecksumMismatch", err)
		}
		if _, statErr := os.Stat(target); !os.IsNotExist(statErr) {
			t.Fatalf("partial target state left behind: %v", statErr)
		}
	})

	t.Run("corrupt_wal_segment_with_updated_manifest_checksum", func(t *testing.T) {
		corruptArchive := filepath.Join(t.TempDir(), "corrupt-wal")
		copyDirForPITRTest(t, archiveDir, corruptArchive)
		manifestPath := filepath.Join(corruptArchive, pitrManifestFileName)
		raw, err := os.ReadFile(manifestPath)
		if err != nil {
			t.Fatal(err)
		}
		var m PITRManifest
		if err := json.Unmarshal(raw, &m); err != nil {
			t.Fatal(err)
		}
		corrupted := false
		for i := range m.Files {
			if strings.HasPrefix(m.Files[i].RelPath, "wal/") {
				walPath := filepath.Join(corruptArchive, filepath.FromSlash(m.Files[i].RelPath))
				walBytes, err := os.ReadFile(walPath)
				if err != nil {
					t.Fatal(err)
				}
				if len(walBytes) < 32 {
					continue
				}
				walBytes[len(walBytes)/2] ^= 0xa5
				if err := os.WriteFile(walPath, walBytes, 0o600); err != nil {
					t.Fatal(err)
				}
				sum := sha256.Sum256(walBytes)
				m.Files[i].SHA256 = hex.EncodeToString(sum[:])
				m.Files[i].SizeBytes = int64(len(walBytes))
				corrupted = true
				break
			}
		}
		if !corrupted {
			t.Fatal("no wal segment found in PITR archive")
		}
		updated, err := json.MarshalIndent(m, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(manifestPath, updated, 0o600); err != nil {
			t.Fatal(err)
		}

		target := filepath.Join(t.TempDir(), "target-corrupt-wal")
		_, err = RestorePITRBackup(corruptArchive, target, PITRRestoreOptions{TargetLSN: 2})
		if !errors.Is(err, ErrPITRCorruptWAL) {
			t.Fatalf("err=%v want ErrPITRCorruptWAL", err)
		}
		if _, statErr := os.Stat(target); !os.IsNotExist(statErr) {
			t.Fatalf("partial target state left behind: %v", statErr)
		}
	})

	t.Run("unmanifested_wal_segment_rejected", func(t *testing.T) {
		extraArchive := filepath.Join(t.TempDir(), "archive-extra-wal")
		copyDirForPITRTest(t, archiveDir, extraArchive)

		// Copy an existing WAL segment to an unmanifested filename in archiveDir/wal.
		walDir := filepath.Join(extraArchive, "wal")
		entries, err := os.ReadDir(walDir)
		if err != nil {
			t.Fatalf("ReadDir(wal): %v", err)
		}
		var sample []byte
		for _, e := range entries {
			if !e.IsDir() {
				sample, err = os.ReadFile(filepath.Join(walDir, e.Name()))
				if err != nil {
					t.Fatalf("ReadFile(%s): %v", e.Name(), err)
				}
				break
			}
		}
		if len(sample) == 0 {
			t.Fatal("no wal segment found in PITR archive")
		}
		extraWAL := filepath.Join(walDir, "commit-l255-009999.log")
		if err := os.WriteFile(extraWAL, sample, 0o600); err != nil {
			t.Fatalf("WriteFile(extraWAL): %v", err)
		}

		target := filepath.Join(t.TempDir(), "target-extra-wal")
		_, err = RestorePITRBackup(extraArchive, target, PITRRestoreOptions{TargetLSN: 0})
		if !errors.Is(err, ErrPITRInvalidArchive) {
			t.Fatalf("err=%v want ErrPITRInvalidArchive", err)
		}
		if _, statErr := os.Stat(target); !os.IsNotExist(statErr) {
			t.Fatalf("partial target state left behind: %v", statErr)
		}
	})
}

func TestPITRMaxLSN(t *testing.T) {
	frames := make([]commandWALV2PhysicalFrame, 2)
	frames[0].Envelope.LSN = 3
	frames[1].Envelope.LSN = 8
	if got := pitrMaxLSN(5, frames); got != 8 {
		t.Errorf("post-checkpoint WAL: got %d, want 8", got)
	}
	if got := pitrMaxLSN(10, frames); got != 10 {
		t.Errorf("covered WAL: got %d, want 10", got)
	}
	if got := pitrMaxLSN(10, nil); got != 10 {
		t.Errorf("no WAL: got %d, want 10", got)
	}
}

func TestPITRRestoreRejectsInconsistentMaxLSN(t *testing.T) {
	database, _, _ := buildPITRFiveLSNDB(t)
	archive := filepath.Join(t.TempDir(), "archive")
	original, err := ExportPITRBackup(database, archive)
	if err != nil {
		t.Fatal(err)
	}
	if original.MaxLSN != 5 || original.MinWALLSN != 1 {
		t.Fatalf("unexpected exported bounds: %+v", original)
	}

	for _, tc := range []struct {
		name            string
		maximum, target uint64
	}{
		{"understated_latest", 4, 0},
		{"overstated_latest", 6, 0},
		{"understated_prefix", 4, 2},
		{"overstated_prefix", 6, 2},
		{"understated_requested_above_manifest", 4, 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			manifest := original
			manifest.MaxLSN = tc.maximum
			raw, err := json.Marshal(manifest)
			if err != nil {
				t.Fatal(err)
			}
			manifestPath := filepath.Join(archive, pitrManifestFileName)
			if err := os.WriteFile(manifestPath, raw, 0o600); err != nil {
				t.Fatal(err)
			}
			parent := t.TempDir()
			_, err = RestorePITRBackup(archive, filepath.Join(parent, "restore"), PITRRestoreOptions{TargetLSN: tc.target})
			if !errors.Is(err, ErrPITRInvalidArchive) {
				t.Errorf("restore error = %v, want ErrPITRInvalidArchive", err)
			}
			if entries, err := os.ReadDir(parent); err != nil || len(entries) != 0 {
				t.Errorf("restore parent entries = %v, err = %v", entries, err)
			}
			if got, err := os.ReadFile(manifestPath); err != nil || !bytes.Equal(got, raw) {
				t.Errorf("manifest changed during restore, read error = %v", err)
			}
			if _, err := loadAndVerifyPITRArchive(archive); err != nil {
				t.Errorf("archive files after restore: %v", err)
			}
		})
	}
}

func TestPITRRestoreCheckpointWithoutWAL(t *testing.T) {
	// A database created without the command WAL still has a restorable physical checkpoint.
	database, err := Open(Options{Dir: t.TempDir(), DisableBackgroundPrune: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := database.Close(); err != nil {
			t.Error(err)
		}
	})
	writePITRTestBatch(t, database, map[string][]byte{"marker": []byte("checkpoint value")})
	archive := filepath.Join(t.TempDir(), "archive")
	manifest, err := ExportPITRBackup(database, archive)
	if err != nil {
		t.Fatal(err)
	}
	if manifest.BaseLSN != 0 || manifest.MaxLSN != 0 || manifest.MinWALLSN != 0 {
		t.Fatalf("expected checkpoint-only bounds, got base=%d max=%d minWAL=%d", manifest.BaseLSN, manifest.MaxLSN, manifest.MinWALLSN)
	}
	frames, err := scanAndValidatePITRWALEntries(archive, manifest.Files)
	if err != nil || len(frames) != 0 {
		t.Fatalf("checkpoint-only archive has %d WAL frames, err = %v", len(frames), err)
	}
	target := filepath.Join(t.TempDir(), "restored")
	result, err := RestorePITRBackup(archive, target, PITRRestoreOptions{})
	if !rootpublication.StableRelativeNamespaceSupported() {
		if !errors.Is(err, rootpublication.ErrNamespacePersistenceUnsupported) {
			t.Fatalf("restore error = %v, want unsupported namespace", err)
		}
		if _, statErr := os.Stat(target); !os.IsNotExist(statErr) {
			t.Fatalf("partial target state left behind: %v", statErr)
		}
		return
	}
	if err != nil {
		t.Fatal(err)
	}
	if result.RestoredLSN != manifest.BaseLSN || result.ReplayedFrames != 0 {
		t.Fatalf("restore = %+v", result)
	}
	reopened, err := Open(Options{Dir: target, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := reopened.Close(); err != nil {
			t.Error(err)
		}
	}()
	assertDBValue(t, reopened, "marker", "checkpoint value")
}

func copyDirForPITRTest(t testing.TB, src, dst string) {
	t.Helper()
	err := filepath.Walk(src, func(path string, info os.FileInfo, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		if info.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(target, data, 0o600)
	})
	if err != nil {
		t.Fatalf("copyDirForPITRTest: %v", err)
	}
}

func BenchmarkPITRExportRestore(b *testing.B) {
	database, _, _ := buildPITRFiveLSNDB(b)
	root := b.TempDir()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		archiveDir := filepath.Join(root, fmt.Sprintf("arch-%d", i))
		restoreDir := filepath.Join(root, fmt.Sprintf("rest-%d", i))
		if _, err := ExportPITRBackup(database, archiveDir); err != nil {
			b.Fatal(err)
		}
		if _, err := RestorePITRBackup(archiveDir, restoreDir, PITRRestoreOptions{TargetLSN: 3}); err != nil {
			b.Fatal(err)
		}
	}
}
