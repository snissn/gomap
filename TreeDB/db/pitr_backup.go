package db

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"time"

	"github.com/snissn/gomap/TreeDB/internal/commitlog"
	"github.com/snissn/gomap/TreeDB/internal/crypto"
	"github.com/snissn/gomap/TreeDB/page"
)

const (
	pitrManifestFileName      = "pitr_manifest.json"
	pitrManifestFormatVersion = 1
)

var (
	// ErrPITRInvalidArchive indicates a missing, malformed, or structurally
	// invalid PITR backup archive or manifest.
	ErrPITRInvalidArchive = errors.New("treedb: invalid pitr backup archive")
	// ErrPITRChecksumMismatch indicates an archived file failed size or SHA-256
	// verification.
	ErrPITRChecksumMismatch = errors.New("treedb: pitr backup checksum mismatch")
	// ErrPITRTargetNotEmpty indicates an export or restore target directory
	// already contains files.
	ErrPITRTargetNotEmpty = errors.New("treedb: pitr target directory is not empty")
	// ErrPITRTargetLSNOutOfRange indicates the requested TargetLSN cannot be
	// satisfied by the archived base snapshot and WAL lineage.
	ErrPITRTargetLSNOutOfRange = errors.New("treedb: pitr target lsn out of range")
	// ErrPITRCorruptWAL indicates a corrupt, truncated, or non-contiguous
	// Command WAL segment in the PITR archive.
	ErrPITRCorruptWAL = errors.New("treedb: pitr corrupt command wal")
)

// PITRFileEntry records one verified file in a PITR backup archive.
type PITRFileEntry struct {
	RelPath   string `json:"rel_path"`
	SizeBytes int64  `json:"size_bytes"`
	SHA256    string `json:"sha256"`
	Kind      string `json:"kind"`
}

// PITRManifest describes a consistent Point-In-Time Recovery backup archive.
type PITRManifest struct {
	FormatVersion     int             `json:"format_version"`
	BaseLSN           uint64          `json:"base_lsn"`
	MinWALLSN         uint64          `json:"min_wal_lsn"`
	MaxLSN            uint64          `json:"max_lsn"`
	CreatedAtUnixNano int64           `json:"created_at_unix_nano"`
	Files             []PITRFileEntry `json:"files"`
}

// PITRRestoreOptions configures RestorePITRBackup.
type PITRRestoreOptions struct {
	// TargetLSN stops Command WAL replay at this exact LSN (inclusive).
	// When 0, restore recovers to Manifest.MaxLSN (latest archived LSN).
	TargetLSN uint64
	// EncryptionKeyRing supplies the optional encryption key ring needed to
	// validate encrypted archived Command WAL segments and open the restored DB.
	EncryptionKeyRing crypto.KeyRing
}

// PITRRestoreResult summarizes a completed PITR restore.
type PITRRestoreResult struct {
	RestoredLSN    uint64
	BaseLSN        uint64
	ReplayedFrames int
	FilesRestored  int
}

// ExportPITRBackup exports a consistent base checkpoint/snapshot (index.db,
// optional primary.db, format.json, value_vlog/leaf_vlog segments, and Command
// WAL segments up to the current LSN) into archiveDir with SHA-256 checksums
// and a verified PITRManifest.
func ExportPITRBackup(db *DB, archiveDir string) (PITRManifest, error) {
	if db == nil {
		return PITRManifest{}, ErrClosed
	}
	if strings.TrimSpace(archiveDir) == "" {
		return PITRManifest{}, fmt.Errorf("%w: archive directory is required", ErrPITRInvalidArchive)
	}
	if err := ensurePITRTargetEmpty(archiveDir); err != nil {
		return PITRManifest{}, err
	}
	if err := db.CheckpointWithoutCommandWALCleanup(); err != nil {
		return PITRManifest{}, fmt.Errorf("treedb: pitr checkpoint: %w", err)
	}

	parentDir := filepath.Dir(filepath.Clean(archiveDir))
	if err := os.MkdirAll(parentDir, 0o755); err != nil {
		return PITRManifest{}, err
	}
	stageDir, err := os.MkdirTemp(parentDir, ".treedb-pitr-export-*")
	if err != nil {
		return PITRManifest{}, err
	}
	promoted := false
	defer func() {
		if !promoted {
			_ = os.RemoveAll(stageDir)
		}
	}()

	ctx := context.Background()
	cut, err := db.CapturePhysicalSnapshotCutV1(ctx)
	if err != nil {
		return PITRManifest{}, fmt.Errorf("treedb: pitr capture physical snapshot: %w", err)
	}
	defer func() { _ = cut.Close() }()

	baseLSN := cut.StateToken().AppliedCommandLSN
	var files []PITRFileEntry

	// 1. Export index.db (and primary.db if enabled) from the immutable cut.
	indexEntry, err := writePITRStreamFile(stageDir, "index.db", "index", func(w io.Writer) error {
		return cut.WriteToContext(ctx, w)
	})
	if err != nil {
		return PITRManifest{}, err
	}
	files = append(files, indexEntry)

	if cut.PrimarySizeBytes() > 0 {
		primaryEntry, err := writePITRStreamFile(stageDir, primaryIndexFileName, "primary", func(w io.Writer) error {
			return cut.WritePrimaryToContext(ctx, w)
		})
		if err != nil {
			return PITRManifest{}, err
		}
		files = append(files, primaryEntry)
	}

	// 2. Copy format.json if present.
	formatSrc := filepath.Join(db.dir, formatConfigFileName)
	if _, statErr := os.Stat(formatSrc); statErr == nil {
		entry, err := copyPITRFileWithHash(formatSrc, stageDir, formatConfigFileName, "format")
		if err != nil {
			return PITRManifest{}, err
		}
		files = append(files, entry)
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return PITRManifest{}, statErr
	}

	// 3 & 4. Capture Command WAL prefixes and their value_vlog/leaf_vlog
	// dependencies under one common storage barrier so concurrent writes cannot
	// emit a WAL frame referencing an uncopied value-log RID.
	layout := resolveStorageLayout(db.dir)
	walEntries, vlogEntries, err := exportPITRWALAndVLogUnderBarrier(ctx, db, layout, stageDir)
	if err != nil {
		return PITRManifest{}, err
	}
	files = append(files, vlogEntries...)
	files = append(files, walEntries...)

	// 5. Strictly validate the exported WAL segments and compute LSN bounds.
	walFrames, err := scanAndValidatePITRWALEntries(stageDir, walEntries, db.frameCipher)
	if err != nil {
		return PITRManifest{}, err
	}
	var minWALLSN, maxWALLSN uint64
	if len(walFrames) > 0 {
		minWALLSN = walFrames[0].Envelope.LSN
		maxWALLSN = walFrames[len(walFrames)-1].Envelope.LSN
	}
	// If WAL frames include historical frames at/below baseLSN that reference
	// value-log RIDs, verify those RIDs exist in the exported value-log segments
	// before advertising rewind support (MinWALLSN <= baseLSN). If an older
	// historical RID was already garbage-collected, restrict MinWALLSN to the
	// first frame after baseLSN (or 0 if none) so the manifest never advertises
	// an unrestorable rewind range.
	if minWALLSN > 0 && minWALLSN <= baseLSN {
		if ok, err := pitrHistoricalRIDsAvailable(stageDir, db, walFrames, baseLSN); err != nil {
			return PITRManifest{}, err
		} else if !ok {
			minWALLSN = 0
			for _, f := range walFrames {
				if f.Envelope.LSN > baseLSN {
					minWALLSN = f.Envelope.LSN
					break
				}
			}
		}
	}
	maxLSN := baseLSN
	if maxWALLSN > maxLSN {
		maxLSN = maxWALLSN
	}
	if maxLSN > baseLSN {
		if err := validatePITRWALCoverage(walFrames, baseLSN, maxLSN); err != nil {
			return PITRManifest{}, fmt.Errorf("treedb: pitr export WAL coverage gap after base LSN %d: %w", baseLSN, err)
		}
		if ok, err := pitrRangeRIDsAvailable(stageDir, db, walFrames, baseLSN+1, maxLSN); err != nil {
			return PITRManifest{}, err
		} else if !ok {
			return PITRManifest{}, fmt.Errorf("%w: post-base WAL range [%d..%d] references missing value-log RID", ErrPITRInvalidArchive, baseLSN+1, maxLSN)
		}
	}

	sort.Slice(files, func(i, j int) bool {
		return files[i].RelPath < files[j].RelPath
	})

	manifest := PITRManifest{
		FormatVersion:     pitrManifestFormatVersion,
		BaseLSN:           baseLSN,
		MinWALLSN:         minWALLSN,
		MaxLSN:            maxLSN,
		CreatedAtUnixNano: time.Now().UTC().UnixNano(),
		Files:             files,
	}
	rawManifest, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return PITRManifest{}, err
	}
	if err := writeFileSync(filepath.Join(stageDir, pitrManifestFileName), rawManifest, 0o600); err != nil {
		return PITRManifest{}, err
	}
	if err := syncDirTreeBottomUpPITR(stageDir); err != nil {
		return PITRManifest{}, err
	}
	if err := promotePITRStageDir(stageDir, archiveDir); err != nil {
		return PITRManifest{}, err
	}
	promoted = true
	return manifest, nil
}

// RestorePITRBackup validates the PITR archive manifest and file checksums
// without mutating archiveDir, restores into a fresh targetDir (failing closed
// if targetDir is non-empty), and replays Command WAL frames strictly up to
// opts.TargetLSN (or Manifest.MaxLSN when TargetLSN == 0).
func RestorePITRBackup(archiveDir, targetDir string, opts PITRRestoreOptions) (PITRRestoreResult, error) {
	if strings.TrimSpace(archiveDir) == "" || strings.TrimSpace(targetDir) == "" {
		return PITRRestoreResult{}, fmt.Errorf("%w: archive and target directories are required", ErrPITRInvalidArchive)
	}
	if err := ensurePITRTargetEmpty(targetDir); err != nil {
		return PITRRestoreResult{}, err
	}

	manifest, err := loadAndVerifyPITRArchive(archiveDir)
	if err != nil {
		return PITRRestoreResult{}, err
	}

	targetLSN := opts.TargetLSN
	if targetLSN == 0 {
		targetLSN = manifest.MaxLSN
	}
	if targetLSN > manifest.MaxLSN {
		return PITRRestoreResult{}, fmt.Errorf("%w: requested=%d max=%d", ErrPITRTargetLSNOutOfRange, targetLSN, manifest.MaxLSN)
	}
	if targetLSN < manifest.BaseLSN && manifest.MinWALLSN != 1 {
		return PITRRestoreResult{}, fmt.Errorf("%w: requested=%d below base=%d without complete WAL from LSN 1 (min_wal_lsn=%d)", ErrPITRTargetLSNOutOfRange, targetLSN, manifest.BaseLSN, manifest.MinWALLSN)
	}

	var restoreCipher *crypto.FrameCipher
	if opts.EncryptionKeyRing != nil {
		var cipherErr error
		restoreCipher, cipherErr = crypto.NewFrameCipher(opts.EncryptionKeyRing)
		if cipherErr != nil {
			return PITRRestoreResult{}, fmt.Errorf("treedb: pitr init encryption cipher: %w", cipherErr)
		}
	}
	// Strictly validate all archived WAL segments before mutating anything.
	walFrames, err := scanAndValidatePITRWALEntries(archiveDir, manifest.Files, restoreCipher)
	if err != nil {
		return PITRRestoreResult{}, err
	}
	if targetLSN != manifest.BaseLSN {
		if err := validatePITRWALCoverage(walFrames, manifest.BaseLSN, targetLSN); err != nil {
			return PITRRestoreResult{}, err
		}
	}

	parentDir := filepath.Dir(filepath.Clean(targetDir))
	if err := os.MkdirAll(parentDir, 0o755); err != nil {
		return PITRRestoreResult{}, err
	}
	stageDir, err := os.MkdirTemp(parentDir, ".treedb-pitr-restore-*")
	if err != nil {
		return PITRRestoreResult{}, err
	}
	promoted := false
	defer func() {
		if !promoted {
			_ = os.RemoveAll(stageDir)
		}
	}()

	// Copy format.json, value_vlog, and leaf_vlog into stageDir.
	// Copy index.db (and primary.db) only when restoring at or above BaseLSN;
	// when rewinding below BaseLSN, Open initializes a fresh index at LSN 0 and
	// replays WAL frames 1..targetLSN.
	copyIndex := targetLSN >= manifest.BaseLSN
	filesRestored := 0
	for _, entry := range manifest.Files {
		if entry.Kind == "wal" {
			continue
		}
		if !copyIndex && (entry.Kind == "index" || entry.Kind == "primary") {
			continue
		}
		srcPath := filepath.Join(archiveDir, filepath.FromSlash(entry.RelPath))
		dstPath := filepath.Join(stageDir, filepath.FromSlash(entry.RelPath))
		if err := copyPITRFileRaw(srcPath, dstPath); err != nil {
			return PITRRestoreResult{}, err
		}
		filesRestored++
	}

	// Rebind copied durable root/value-log physical identities before opening
	// the staged snapshot (matching Raft snapshot restore).
	if _, statErr := os.Stat(filepath.Join(stageDir, "index.db")); statErr == nil {
		if err := RebindDurableRootSnapshotLayoutWithContextV1(context.Background(), stageDir, ""); err != nil {
			return PITRRestoreResult{}, fmt.Errorf("treedb: pitr rebind staged snapshot: %w", err)
		}
	}

	// Preserve any persisted durability profile from archived format.json when
	// opening the staged database so profile-gated stores restore cleanly.
	openOpts := Options{
		Dir:                    stageDir,
		DisableBackgroundPrune: true,
	}
	if rawFmt, fmtErr := os.ReadFile(filepath.Join(stageDir, formatConfigFileName)); fmtErr == nil {
		var cfg FormatConfig
		if jErr := json.Unmarshal(rawFmt, &cfg); jErr != nil {
			return PITRRestoreResult{}, fmt.Errorf("treedb: pitr decode staged format.json: %w", jErr)
		}
		if cfg.DurabilityProfile != "" {
			applyResolvedDurabilityProfile(&openOpts, cfg.DurabilityProfile)
		}
	} else if !errors.Is(fmtErr, os.ErrNotExist) {
		return PITRRestoreResult{}, fmt.Errorf("treedb: pitr read staged format.json: %w", fmtErr)
	}
	// Open the staged DB and replay Command WAL frames up to targetLSN.
	openOpts.EncryptionKeyRing = opts.EncryptionKeyRing
	restoredDB, err := Open(openOpts)
	if err != nil {
		return PITRRestoreResult{}, fmt.Errorf("treedb: pitr open staged restore: %w", err)
	}

	replayed := 0
	if targetLSN != restoredDB.State().AppliedCommandLSN {
		replayed, err = replayPITRCommandWALFrames(restoredDB, stageDir, walFrames, targetLSN)
		if err != nil {
			_ = restoredDB.Close()
			return PITRRestoreResult{}, err
		}
	}
	if got := restoredDB.State().AppliedCommandLSN; got != targetLSN {
		_ = restoredDB.Close()
		return PITRRestoreResult{}, fmt.Errorf("%w: restored AppliedCommandLSN=%d want %d", ErrPITRCorruptWAL, got, targetLSN)
	}
	if err := restoredDB.Close(); err != nil {
		return PITRRestoreResult{}, fmt.Errorf("treedb: pitr close staged restore: %w", err)
	}

	if err := syncDirTreeBottomUpPITR(stageDir); err != nil {
		return PITRRestoreResult{}, err
	}
	if err := promotePITRStageDir(stageDir, targetDir); err != nil {
		return PITRRestoreResult{}, err
	}
	promoted = true
	return PITRRestoreResult{
		RestoredLSN:    targetLSN,
		BaseLSN:        manifest.BaseLSN,
		ReplayedFrames: replayed,
		FilesRestored:  filesRestored,
	}, nil
}

func ensurePITRTargetEmpty(dir string) error {
	info, err := os.Stat(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return fmt.Errorf("%w: %q exists and is not a directory", ErrPITRTargetNotEmpty, dir)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	if len(entries) != 0 {
		return fmt.Errorf("%w: %q contains %d entries", ErrPITRTargetNotEmpty, dir, len(entries))
	}
	return nil
}

func promotePITRStageDir(stageDir, targetDir string) error {
	// If targetDir exists as an empty directory, remove it right before rename
	// so os.Rename succeeds consistently across filesystems.
	if info, err := os.Stat(targetDir); err == nil && info.IsDir() {
		if err := os.Remove(targetDir); err != nil {
			return err
		}
	}
	if err := os.Rename(stageDir, targetDir); err != nil {
		return err
	}
	return syncDirPITR(filepath.Dir(filepath.Clean(targetDir)))
}

func writePITRStreamFile(rootDir, relPath, kind string, writeFn func(io.Writer) error) (PITRFileEntry, error) {
	dstPath := filepath.Join(rootDir, filepath.FromSlash(relPath))
	if err := os.MkdirAll(filepath.Dir(dstPath), 0o755); err != nil {
		return PITRFileEntry{}, err
	}
	f, err := os.OpenFile(dstPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return PITRFileEntry{}, err
	}
	hasher := sha256.New()
	cw := &countingWriter{w: io.MultiWriter(f, hasher)}
	if err := writeFn(cw); err != nil {
		_ = f.Close()
		return PITRFileEntry{}, err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return PITRFileEntry{}, err
	}
	if err := f.Close(); err != nil {
		return PITRFileEntry{}, err
	}
	return PITRFileEntry{
		RelPath:   relPath,
		SizeBytes: cw.n,
		SHA256:    hex.EncodeToString(hasher.Sum(nil)),
		Kind:      kind,
	}, nil
}

type countingWriter struct {
	w io.Writer
	n int64
}

func (c *countingWriter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	c.n += int64(n)
	return n, err
}

func copyPITRFileWithHash(srcPath, dstRoot, relPath, kind string) (PITRFileEntry, error) {
	src, err := os.Open(srcPath)
	if err != nil {
		return PITRFileEntry{}, err
	}
	defer func() { _ = src.Close() }()
	return writePITRStreamFile(dstRoot, relPath, kind, func(w io.Writer) error {
		_, err := io.Copy(w, src)
		return err
	})
}

func copyPITRFileRaw(srcPath, dstPath string) error {
	if err := os.MkdirAll(filepath.Dir(dstPath), 0o755); err != nil {
		return err
	}
	src, err := os.Open(srcPath)
	if err != nil {
		return err
	}
	defer func() { _ = src.Close() }()
	dst, err := os.OpenFile(dstPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	if _, err := io.Copy(dst, src); err != nil {
		_ = dst.Close()
		return err
	}
	if err := dst.Sync(); err != nil {
		_ = dst.Close()
		return err
	}
	return dst.Close()
}

func copyPITRSubdirFiles(srcDir, dstRoot, relPrefix, kind string) ([]PITRFileEntry, error) {
	entries, err := os.ReadDir(srcDir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out []PITRFileEntry
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if strings.HasPrefix(name, ".") || strings.HasSuffix(name, ".tmp") {
			continue
		}
		rel := path.Join(relPrefix, name)
		fe, err := copyPITRFileWithHash(filepath.Join(srcDir, name), dstRoot, rel, kind)
		if err != nil {
			return nil, err
		}
		out = append(out, fe)
	}
	return out, nil
}

func exportPITRWALAndVLogUnderBarrier(ctx context.Context, db *DB, layout storageLayout, stageDir string) ([]PITRFileEntry, []PITRFileEntry, error) {
	db.maintenanceMu.Lock()
	defer db.maintenanceMu.Unlock()
	db.teardownMu.RLock()
	defer db.teardownMu.RUnlock()
	unlockAdmission := db.lockCommandWALQuiescentAdmission()
	defer unlockAdmission()
	unlockPublish := db.lockCommandWALRawPublish()
	defer unlockPublish()
	db.writeMu.Lock()
	defer db.writeMu.Unlock()

	if db.closing.Load() {
		return nil, nil, ErrClosed
	}

	walEntries, err := exportPITRWALSegments(ctx, layout.walDir, stageDir)
	if err != nil {
		return nil, nil, err
	}

	var vlogEntries []PITRFileEntry
	for _, sub := range []struct {
		dir    string
		prefix string
		kind   string
	}{
		{dir: layout.valueVLogDir, prefix: "value_vlog", kind: "value_vlog"},
		{dir: layout.leafVLogDir, prefix: "leaf_vlog", kind: "leaf_vlog"},
	} {
		entries, err := copyPITRSubdirFiles(sub.dir, stageDir, sub.prefix, sub.kind)
		if err != nil {
			return nil, nil, err
		}
		vlogEntries = append(vlogEntries, entries...)
	}
	assetEntries, err := copyPITRTreeFiles(filepath.Join(db.dir, "column_assets"), stageDir, "column_assets", "column_asset")
	if err != nil {
		return nil, nil, err
	}
	vlogEntries = append(vlogEntries, assetEntries...)
	return walEntries, vlogEntries, nil
}

func exportPITRWALSegments(ctx context.Context, walDir, stageDir string) ([]PITRFileEntry, error) {
	entries, err := os.ReadDir(walDir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var names []string
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if commitlog.IsCommandSegmentName(name) {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	out := make([]PITRFileEntry, 0, len(names))
	for _, name := range names {
		srcPath := filepath.Join(walDir, name)
		file, err := os.Open(srcPath)
		if err != nil {
			return nil, err
		}
		prefix, capErr := commitlog.CaptureCommandWALSnapshotPrefix(file)
		if capErr != nil {
			_ = file.Close()
			return nil, fmt.Errorf("%w: capture %s: %v", ErrPITRCorruptWAL, name, capErr)
		}
		rel := path.Join("wal", name)
		fe, writeErr := writePITRStreamFile(stageDir, rel, "wal", func(w io.Writer) error {
			return prefix.WriteToContext(ctx, w)
		})
		closeErr := file.Close()
		if writeErr != nil {
			return nil, writeErr
		}
		if closeErr != nil {
			return nil, closeErr
		}
		out = append(out, fe)
	}
	return out, nil
}

func loadAndVerifyPITRArchive(archiveDir string) (PITRManifest, error) {
	manifestPath := filepath.Join(archiveDir, pitrManifestFileName)
	raw, err := os.ReadFile(manifestPath)
	if err != nil {
		return PITRManifest{}, fmt.Errorf("%w: read manifest: %v", ErrPITRInvalidArchive, err)
	}
	var manifest PITRManifest
	if err := json.Unmarshal(raw, &manifest); err != nil {
		return PITRManifest{}, fmt.Errorf("%w: decode manifest: %v", ErrPITRInvalidArchive, err)
	}
	if manifest.FormatVersion != pitrManifestFormatVersion {
		return PITRManifest{}, fmt.Errorf("%w: unsupported format version %d", ErrPITRInvalidArchive, manifest.FormatVersion)
	}
	if len(manifest.Files) == 0 {
		return PITRManifest{}, fmt.Errorf("%w: manifest contains no files", ErrPITRInvalidArchive)
	}
	seen := make(map[string]struct{}, len(manifest.Files))
	walManifestSet := make(map[string]struct{})
	hasIndex := false
	for _, entry := range manifest.Files {
		if err := validatePITRRelPath(entry.RelPath); err != nil {
			return PITRManifest{}, err
		}
		if _, dup := seen[entry.RelPath]; dup {
			return PITRManifest{}, fmt.Errorf("%w: duplicate manifest entry %q", ErrPITRInvalidArchive, entry.RelPath)
		}
		seen[entry.RelPath] = struct{}{}
		if entry.RelPath == "index.db" {
			hasIndex = true
		}
		inWALDir := path.Dir(entry.RelPath) == "wal"
		if entry.Kind == "wal" && !inWALDir {
			return PITRManifest{}, fmt.Errorf("%w: wal manifest entry %q outside wal/", ErrPITRInvalidArchive, entry.RelPath)
		}
		if entry.Kind != "wal" && inWALDir {
			return PITRManifest{}, fmt.Errorf("%w: non-wal manifest entry %q inside wal/", ErrPITRInvalidArchive, entry.RelPath)
		}
		if entry.Kind == "wal" {
			walManifestSet[entry.RelPath] = struct{}{}
		}
		fullPath := filepath.Join(archiveDir, filepath.FromSlash(entry.RelPath))
		if err := verifyPITRFileChecksum(fullPath, entry); err != nil {
			return PITRManifest{}, err
		}
	}
	if !hasIndex {
		return PITRManifest{}, fmt.Errorf("%w: manifest missing index.db", ErrPITRInvalidArchive)
	}
	// Fail closed on any extra or unmanifested entry in archiveDir/wal.
	walDir := filepath.Join(archiveDir, "wal")
	walDirEntries, err := os.ReadDir(walDir)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return PITRManifest{}, fmt.Errorf("%w: read wal dir: %v", ErrPITRInvalidArchive, err)
	}
	for _, entry := range walDirEntries {
		if entry.IsDir() {
			return PITRManifest{}, fmt.Errorf("%w: unexpected subdirectory %q in wal/", ErrPITRInvalidArchive, entry.Name())
		}
		rel := path.Join("wal", entry.Name())
		if _, ok := walManifestSet[rel]; !ok {
			return PITRManifest{}, fmt.Errorf("%w: unmanifested wal file %q", ErrPITRInvalidArchive, rel)
		}
	}
	return manifest, nil
}

func validatePITRRelPath(rel string) error {
	if rel == "" || strings.HasPrefix(rel, "/") || strings.Contains(rel, "\\") {
		return fmt.Errorf("%w: invalid relative path %q", ErrPITRInvalidArchive, rel)
	}
	cleaned := path.Clean(rel)
	if cleaned != rel || cleaned == "." || cleaned == ".." || strings.HasPrefix(cleaned, "../") {
		return fmt.Errorf("%w: unsafe relative path %q", ErrPITRInvalidArchive, rel)
	}
	return nil
}

func verifyPITRFileChecksum(fullPath string, entry PITRFileEntry) error {
	f, err := os.Open(fullPath)
	if err != nil {
		return fmt.Errorf("%w: open %q: %v", ErrPITRInvalidArchive, entry.RelPath, err)
	}
	defer func() { _ = f.Close() }()

	hasher := sha256.New()
	n, err := io.Copy(hasher, f)
	if err != nil {
		return fmt.Errorf("%w: read %q: %v", ErrPITRInvalidArchive, entry.RelPath, err)
	}
	if n != entry.SizeBytes {
		return fmt.Errorf("%w: %q size=%d want %d", ErrPITRChecksumMismatch, entry.RelPath, n, entry.SizeBytes)
	}
	gotHex := hex.EncodeToString(hasher.Sum(nil))
	if subtle.ConstantTimeCompare([]byte(gotHex), []byte(entry.SHA256)) != 1 {
		return fmt.Errorf("%w: %q sha256 mismatch", ErrPITRChecksumMismatch, entry.RelPath)
	}
	return nil
}

func scanAndValidatePITRWALEntries(archiveDir string, entries []PITRFileEntry, fc *crypto.FrameCipher) ([]commandWALV2PhysicalFrame, error) {
	segments := make([]logSegment, 0, len(entries))
	for _, entry := range entries {
		if entry.Kind != "wal" {
			continue
		}
		name := path.Base(entry.RelPath)
		lane, seq, valueLog, ok := parseLogSeq(name)
		if !ok || valueLog {
			return nil, fmt.Errorf("%w: unexpected non-command wal segment %q", ErrPITRCorruptWAL, name)
		}
		segments = append(segments, logSegment{
			seq:      seq,
			lane:     lane,
			path:     filepath.Join(archiveDir, filepath.FromSlash(entry.RelPath)),
			valueLog: false,
		})
	}
	sort.Slice(segments, func(i, j int) bool {
		if segments[i].lane != segments[j].lane {
			return segments[i].lane < segments[j].lane
		}
		return segments[i].seq < segments[j].seq
	})
	frames := make([]commandWALV2PhysicalFrame, 0, 64)
	for _, seg := range segments {
		if seg.valueLog {
			continue
		}
		if !isCommandWALLaneSegment(seg) {
			return nil, fmt.Errorf("%w: unexpected non-command wal segment %q", ErrPITRCorruptWAL, filepath.Base(seg.path))
		}
		reader, err := commitlog.NewReaderWithOptions(seg.path, commitlog.Options{
			Cipher:    fc,
			LaneID:    uint32(seg.lane),
			SegmentID: uint32(seg.seq),
		})
		if err != nil {
			return nil, fmt.Errorf("%w: open wal segment %q: %w", ErrPITRCorruptWAL, filepath.Base(seg.path), err)
		}
		var prevLSN uint64
		havePrev := false
		for {
			start, offErr := reader.Offset()
			if offErr != nil {
				_ = reader.Close()
				return nil, fmt.Errorf("%w: offset %q: %w", ErrPITRCorruptWAL, filepath.Base(seg.path), offErr)
			}
			env, readErr := reader.ReadCommandFrameV2()
			if errors.Is(readErr, io.EOF) {
				break
			}
			if readErr != nil {
				_ = reader.Close()
				return nil, fmt.Errorf("%w: read frame in %q at offset %d: %w", ErrPITRCorruptWAL, filepath.Base(seg.path), start, readErr)
			}
			if havePrev && env.LSN <= prevLSN {
				_ = reader.Close()
				return nil, fmt.Errorf("%w: non-monotonic LSN in %q: prev=%d cur=%d", ErrPITRCorruptWAL, filepath.Base(seg.path), prevLSN, env.LSN)
			}
			prevLSN = env.LSN
			havePrev = true
			end, offErr := reader.Offset()
			if offErr != nil {
				_ = reader.Close()
				return nil, fmt.Errorf("%w: end offset %q: %v", ErrPITRCorruptWAL, filepath.Base(seg.path), offErr)
			}
			frame, frameErr := commandWALV2FrameFromEnvelope(env, commandWALV2Coordinate{
				Lane:            seg.lane,
				SegmentSequence: seg.seq,
				StartOffset:     start,
				EndOffset:       end,
				SourceSegment:   seg.path,
			})
			if frameErr != nil {
				_ = reader.Close()
				return nil, fmt.Errorf("%w: decode frame lsn=%d: %v", ErrPITRCorruptWAL, env.LSN, frameErr)
			}
			frames = append(frames, frame)
		}
		if err := reader.Close(); err != nil {
			return nil, fmt.Errorf("%w: close wal segment %q: %v", ErrPITRCorruptWAL, filepath.Base(seg.path), err)
		}
	}
	sort.Slice(frames, func(i, j int) bool {
		return frames[i].Envelope.LSN < frames[j].Envelope.LSN
	})
	for i := 1; i < len(frames); i++ {
		if frames[i].Envelope.LSN == frames[i-1].Envelope.LSN {
			return nil, fmt.Errorf("%w: duplicate LSN %d across wal segments", ErrPITRCorruptWAL, frames[i].Envelope.LSN)
		}
	}
	return frames, nil
}

func validatePITRWALCoverage(frames []commandWALV2PhysicalFrame, baseLSN, targetLSN uint64) error {
	startLSN := baseLSN + 1
	if targetLSN < baseLSN {
		startLSN = 1
	}
	expected := startLSN
	for i := range frames {
		lsn := frames[i].Envelope.LSN
		if lsn < startLSN {
			continue
		}
		if lsn > targetLSN {
			break
		}
		if lsn != expected {
			return fmt.Errorf("%w: gap in command wal lineage: expected LSN %d got %d", ErrPITRCorruptWAL, expected, lsn)
		}
		expected++
	}
	if expected <= targetLSN {
		return fmt.Errorf("%w: command wal ends before target LSN %d (reached %d)", ErrPITRCorruptWAL, targetLSN, expected-1)
	}
	return nil
}

func replayPITRCommandWALFrames(database *DB, stageDir string, physicalFrames []commandWALV2PhysicalFrame, targetLSN uint64) (int, error) {
	applied := database.State().AppliedCommandLSN
	frames := make([]commandWALReplayFrame, 0, len(physicalFrames))
	needsRIDMap := false
	for i := range physicalFrames {
		lsn := physicalFrames[i].Envelope.LSN
		if lsn <= applied {
			continue
		}
		if lsn > targetLSN {
			break
		}
		if len(physicalFrames[i].RequiredRIDs) != 0 {
			needsRIDMap = true
		}
		frames = append(frames, commandWALReplayFrame{
			env:          physicalFrames[i].Envelope,
			requiredRIDs: physicalFrames[i].RequiredRIDs,
		})
	}
	if len(frames) == 0 {
		return 0, nil
	}

	vlogSegments, err := listValueLogSegments(stageDir)
	if err != nil {
		return 0, err
	}
	dictLookup := database.valueLogDictLookup
	if dictLookup == nil {
		dictLookup = database.LookupSystemDictBytes
	}
	var ridMap map[uint64]page.ValuePtr
	if needsRIDMap {
		ridMap, err = scanValueLogSegmentsWithCipher(vlogSegments, dictLookup, database.frameCipher)
		if err != nil {
			return 0, err
		}
	}

	pendingMaterializedRIDHighWater, err := commandWALReplayPendingMaterializedRIDHighWater(frames, applied)
	if err != nil {
		return 0, err
	}

	var inlineAppender *replayInlineAppender
	previousLeafPageLog := database.leafPageLog
	previousValueLogAppender := database.currentValueLogAppender()
	leafPageLogInstalled := false
	valueLogAppenderInstalled := false

	restoreLeafPageLog := func() {
		if leafPageLogInstalled {
			database.SetLeafPageLog(previousLeafPageLog)
			leafPageLogInstalled = false
		}
	}
	restoreValueLogAppender := func() {
		if valueLogAppenderInstalled {
			database.SetValueLogAppender(previousValueLogAppender)
			valueLogAppenderInstalled = false
		}
	}
	ensureReplayRIDMap := func() (map[uint64]page.ValuePtr, error) {
		if ridMap != nil {
			return ridMap, nil
		}
		var err error
		ridMap, err = scanValueLogSegmentsWithCipher(vlogSegments, dictLookup, database.frameCipher)
		if err != nil {
			return nil, err
		}
		return ridMap, nil
	}
	ensureReplayLogSupport := func() (map[uint64]page.ValuePtr, *replayInlineAppender, error) {
		if inlineAppender != nil {
			return ridMap, inlineAppender, nil
		}
		var err error
		ridMap, err = ensureReplayRIDMap()
		if err != nil {
			return nil, nil, err
		}
		inlineAppender, err = newReplayInlineAppender(database, vlogSegments, ridMap)
		if err != nil {
			return nil, nil, err
		}
		if pendingMaterializedRIDHighWater >= inlineAppender.nextRID {
			if pendingMaterializedRIDHighWater == ^uint64(0) {
				_ = inlineAppender.close()
				inlineAppender = nil
				return nil, nil, fmt.Errorf("value-log rid space exhausted")
			}
			inlineAppender.nextRID = pendingMaterializedRIDHighWater + 1
		}
		database.SetValueLogAppender(inlineAppender)
		valueLogAppenderInstalled = true
		database.SetLeafPageLog(replayInlineLeafPageLog{appender: inlineAppender})
		leafPageLogInstalled = true
		return ridMap, inlineAppender, nil
	}
	defer func() {
		if inlineAppender != nil {
			_ = inlineAppender.close()
		}
		restoreValueLogAppender()
		restoreLeafPageLog()
	}()

	needsLogSupport, err := commandWALReplayFramesNeedLogSupport(database, frames, applied)
	if err != nil {
		return 0, err
	}
	if needsLogSupport {
		if _, _, err := ensureReplayLogSupport(); err != nil {
			return 0, err
		}
	}

	replayed := 0
	for _, frame := range frames {
		if frame.env.LSN <= applied {
			continue
		}
		if frame.env.LSN > targetLSN {
			break
		}
		if frame.env.LSN != applied+1 {
			return replayed, fmt.Errorf("%w: current=%d next=%d", ErrPITRCorruptWAL, applied, frame.env.LSN)
		}
		if err := applyCommandWALFrame(database, frame.env, ridMap, inlineAppender, ensureReplayRIDMap, ensureReplayLogSupport); err != nil {
			return replayed, fmt.Errorf("treedb: pitr replay frame lsn=%d: %w", frame.env.LSN, err)
		}
		applied = frame.env.LSN
		replayed++
	}
	if inlineAppender != nil {
		if err := inlineAppender.syncIfDirty(); err != nil {
			return replayed, err
		}
		if err := inlineAppender.close(); err != nil {
			return replayed, err
		}
		inlineAppender = nil
		restoreValueLogAppender()
		restoreLeafPageLog()
	}
	return replayed, nil
}

func writeFileSync(path string, data []byte, perm os.FileMode) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, perm)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}

func syncDirPITR(dir string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	syncErr := d.Sync()
	closeErr := d.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}

func copyPITRTreeFiles(srcRoot, stageDir, relPrefix, kind string) ([]PITRFileEntry, error) {
	info, err := os.Stat(srcRoot)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if !info.IsDir() {
		return nil, nil
	}
	var relPaths []string
	err = filepath.WalkDir(srcRoot, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			return nil
		}
		rel, err := filepath.Rel(srcRoot, p)
		if err != nil {
			return err
		}
		relPaths = append(relPaths, rel)
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Strings(relPaths)
	out := make([]PITRFileEntry, 0, len(relPaths))
	for _, rel := range relPaths {
		srcPath := filepath.Join(srcRoot, rel)
		archiveRel := path.Join(relPrefix, filepath.ToSlash(rel))
		entry, err := copyPITRFileWithHash(srcPath, stageDir, archiveRel, kind)
		if err != nil {
			return nil, err
		}
		out = append(out, entry)
	}
	return out, nil
}

func syncDirTreeBottomUpPITR(root string) error {
	var dirs []string
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			dirs = append(dirs, p)
		}
		return nil
	})
	if err != nil {
		return err
	}
	sort.Slice(dirs, func(i, j int) bool {
		if len(dirs[i]) != len(dirs[j]) {
			return len(dirs[i]) > len(dirs[j])
		}
		return dirs[i] > dirs[j]
	})
	for _, dir := range dirs {
		if err := syncDirPITR(dir); err != nil {
			return err
		}
	}
	return nil
}

func pitrHistoricalRIDsAvailable(stageDir string, sourceDB *DB, frames []commandWALV2PhysicalFrame, baseLSN uint64) (bool, error) {
	return pitrRangeRIDsAvailable(stageDir, sourceDB, frames, 1, baseLSN)
}

func pitrRangeRIDsAvailable(stageDir string, sourceDB *DB, frames []commandWALV2PhysicalFrame, minLSN, maxLSN uint64) (bool, error) {
	needRIDs := make(map[uint64]struct{})
	for i := range frames {
		lsn := frames[i].Envelope.LSN
		if lsn < minLSN {
			continue
		}
		if lsn > maxLSN {
			break
		}
		for _, rid := range frames[i].RequiredRIDs {
			if rid != 0 {
				needRIDs[rid] = struct{}{}
			}
		}
	}
	if len(needRIDs) == 0 {
		return true, nil
	}
	vlogSegments, err := listValueLogSegments(stageDir)
	if err != nil {
		return false, err
	}
	if len(vlogSegments) == 0 {
		return false, nil
	}
	dictLookup := sourceDB.valueLogDictLookup
	if dictLookup == nil {
		dictLookup = sourceDB.LookupSystemDictBytes
	}
	ridMap, err := scanValueLogSegmentsWithCipher(vlogSegments, dictLookup, sourceDB.frameCipher)
	if err != nil {
		return false, err
	}
	for rid := range needRIDs {
		if _, ok := ridMap[rid]; !ok {
			return false, nil
		}
	}
	return true, nil
}
