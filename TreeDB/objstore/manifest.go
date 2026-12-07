package objstore

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/klauspost/compress/zstd"
	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/db"
)

const (
	// SnapshotManifestSchemaVersion is the current SnapshotManifest schema version.
	SnapshotManifestSchemaVersion = 1

	// DefaultManifestFileName is the pointer manifest filename published at <prefix>/manifest.json.
	DefaultManifestFileName = "manifest.json"

	// validityMarkerFileName is written inside localIndexDir ONLY after
	// treedb.Open succeeds so a stale or corrupt archive can never wedge future opens.
	validityMarkerFileName = ".objstore_valid.json"

	defaultMaxUnpackedMetaBytes int64 = 8 << 30 // 8 GiB safety cap
)

// RemoteObjectRef describes one immutable content-addressed remote segment or
// column asset referenced by a SnapshotManifest.
type RemoteObjectRef struct {
	Path            string `json:"path"`
	ObjectKey       string `json:"object_key"`
	Bytes           int64  `json:"bytes"`
	SHA256          string `json:"sha256"`
	ETag            string `json:"etag,omitempty"`
	ModTimeUnixNano int64  `json:"mod_time_unix_nano,omitempty"`

	// localInfo captures the os.FileInfo observed when this ref was published
	// in-process so same-process incremental publishes can verify os.SameFile.
	localInfo fs.FileInfo `json:"-"`
}

func remoteObjectRefMatchesLocal(prevRef RemoteObjectRef, info fs.FileInfo) bool {
	if info == nil || prevRef.Bytes != info.Size() {
		return false
	}
	if prevRef.ModTimeUnixNano == 0 || info.ModTime().UnixNano() != prevRef.ModTimeUnixNano {
		return false
	}
	if prevRef.localInfo != nil && !os.SameFile(prevRef.localInfo, info) {
		return false
	}
	return true
}

// SnapshotManifest is the atomic manifest published for a quiesced TreeDB
// snapshot. Its JSON fields are additive and compatible with TreeDB/readonly
// release/manifest.json conventions.
type SnapshotManifest struct {
	SchemaVersion      int               `json:"schema_version"`
	SnapshotID         string            `json:"snapshot_id"`
	CreatedAtUTC       string            `json:"created_at_utc"`
	MetaFile           string            `json:"meta_file"`
	MetaSHA256         string            `json:"meta_sha256"`
	MetaBytes          int64             `json:"meta_bytes"`
	BlockSize          int64             `json:"block_size"`
	RemoteSegments     []RemoteObjectRef `json:"remote_segments,omitempty"`
	RemoteColumnAssets []RemoteObjectRef `json:"remote_column_assets,omitempty"`
}

// PublishOptions configures PublishSnapshot.
type PublishOptions struct {
	// SnapshotID overrides the generated snapshot identifier. When empty, a
	// deterministic UTC timestamp + metadata-hash suffix is generated.
	SnapshotID string
	// BlockSize records the recommended Range block size in the manifest.
	// Defaults to DefaultBlockSize (128 KiB).
	BlockSize int64
	// VerifyPriorObjects forces PublishIncrementalSnapshot to Stat each reused
	// object key on the destination backend before skipping upload. Leave false
	// for zero-call O(delta) reuse when the destination guarantees retention of
	// objects referenced by prev's versioned manifest.
	VerifyPriorObjects bool
}

// OpenOptions configures OpenRemoteSnapshot, OpenHybridSnapshot, and OpenRemoteBackend.
type OpenOptions struct {
	// ManifestKey overrides the manifest key relative to prefix (default "manifest.json").
	ManifestKey string
	// RAMCache is an optional shared in-memory LRU cache. When nil, a new
	// SharedRangeBlockCache sized by RAMCacheBytes (or DefaultRAMCacheBytes) is created.
	RAMCache *SharedRangeBlockCache
	// RAMCacheBytes sets the RAM cache size when RAMCache is nil.
	RAMCacheBytes int64
	// DiskCache is an optional persistent CRC32C disk block cache.
	DiskCache *DiskRangeBlockCache
	// DisableDataCache disables both RAMCache and DiskCache (and suppresses
	// allocating a default SharedRangeBlockCache), enabling direct contiguous
	// Range GET pass-through on remote segments and column assets while keeping
	// local metadata (meta.tar.zst / split footers) hydrated.
	DisableDataCache bool
	// BlockSize overrides manifest.BlockSize when > 0.
	BlockSize int64
	// PrefetchBlocks configures sequential coalesced prefetching on misses.
	PrefetchBlocks int
	// PrefetchConcurrency bounds the number of concurrent HTTP Range GETs
	// issued by PrefetchRange and multi-block ReadAt calls on mounted remote
	// readers. Defaults to DefaultPrefetchConcurrency (8) when <= 0.
	PrefetchConcurrency int
	// DBOptions provides optional base treedb.Options. Dir, ReadOnly,
	// ValueLog.AllowHybridRemoteReadWrite, ValueLog.RemoteSegments, and
	// RemoteColumnAssets are always set by objstore.
	DBOptions *treedb.Options
}

// RemoteHandle owns an open read-only or hybrid read-write *treedb.DB backed
// by remote object storage.
type RemoteHandle struct {
	DB        *treedb.DB
	Manifest  *SnapshotManifest
	RAMCache  *SharedRangeBlockCache
	DiskCache *DiskRangeBlockCache
	Readers   []*CachedRangeReaderAt
	LocalDir  string

	readersMu          sync.RWMutex
	columnAssetReaders map[string]*CachedRangeReaderAt
	backend            Backend
	prefix             string
	readerOpts         RangeReaderOptions
}

// Close closes the underlying TreeDB instance and all remote readers.
func (h *RemoteHandle) Close() error {
	if h == nil {
		return nil
	}
	var err error
	if h.DB != nil {
		err = h.DB.Close()
		h.DB = nil
	}
	h.readersMu.Lock()
	readers := h.Readers
	h.readersMu.Unlock()
	for _, r := range readers {
		if r != nil {
			err = errors.Join(err, r.Close())
		}
	}
	return err
}

// Stats returns aggregated RangeReaderStats across all attached remote readers.
func (h *RemoteHandle) Stats() RangeReaderStats {
	if h == nil {
		return RangeReaderStats{}
	}
	h.readersMu.RLock()
	defer h.readersMu.RUnlock()
	return aggregateReaderStats(h.Readers)
}

// ResetStats resets RangeReaderStats counters on all attached remote readers.
func (h *RemoteHandle) ResetStats() {
	if h == nil {
		return
	}
	h.readersMu.RLock()
	defer h.readersMu.RUnlock()
	resetReaderStats(h.Readers)
}

// ColumnAssetReader returns the mounted CachedRangeReaderAt for a remote column
// asset relative path (for example "column_assets/orders/000001.tca").
func (h *RemoteHandle) ColumnAssetReader(relPath string) (*CachedRangeReaderAt, bool) {
	if h == nil {
		return nil, false
	}
	cleanRel, err := validateSafeRelPath(strings.TrimPrefix(strings.TrimSpace(relPath), "/"))
	if err != nil {
		return nil, false
	}
	h.readersMu.RLock()
	rd, ok := h.columnAssetReaders[cleanRel]
	h.readersMu.RUnlock()
	return rd, ok
}

// OpenRemoteAssetReader opens a CachedRangeReaderAt for ref using this handle's
// backend, prefix, cache, and DisableDataCache configuration, registering it so
// Stats, ResetStats, and Close include it.
func (h *RemoteHandle) OpenRemoteAssetReader(ref RemoteObjectRef) (*CachedRangeReaderAt, error) {
	if h == nil {
		return nil, errors.New("objstore: RemoteHandle is nil")
	}
	rd, err := OpenRemoteAssetReader(h.backend, h.prefix, ref, h.readerOpts)
	if err != nil {
		return nil, err
	}
	h.readersMu.Lock()
	h.Readers = append(h.Readers, rd)
	if cleanRel, relErr := validateSafeRelPath(strings.TrimPrefix(strings.TrimSpace(ref.Path), "/")); relErr == nil {
		if h.columnAssetReaders == nil {
			h.columnAssetReaders = make(map[string]*CachedRangeReaderAt)
		}
		if _, exists := h.columnAssetReaders[cleanRel]; !exists {
			h.columnAssetReaders[cleanRel] = rd
		}
	}
	h.readersMu.Unlock()
	return rd, nil
}

// RemoteBackendHandle owns an open read-only *db.DB backend (for direct
// TreeDB/collections consumers) backed by remote object storage.
type RemoteBackendHandle struct {
	Backend   *db.DB
	Manifest  *SnapshotManifest
	RAMCache  *SharedRangeBlockCache
	DiskCache *DiskRangeBlockCache
	Readers   []*CachedRangeReaderAt
	LocalDir  string
	closeFn   func() error

	readersMu          sync.RWMutex
	columnAssetReaders map[string]*CachedRangeReaderAt
	storageBackend     Backend
	prefix             string
	readerOpts         RangeReaderOptions
}

// Close closes the underlying backend DB and all remote readers.
func (h *RemoteBackendHandle) Close() error {
	if h == nil {
		return nil
	}
	var err error
	if h.closeFn != nil {
		err = h.closeFn()
		h.closeFn = nil
		h.Backend = nil
	} else if h.Backend != nil {
		err = h.Backend.Close()
		h.Backend = nil
	}
	h.readersMu.Lock()
	readers := h.Readers
	h.readersMu.Unlock()
	for _, r := range readers {
		if r != nil {
			err = errors.Join(err, r.Close())
		}
	}
	return err
}

// Stats returns aggregated RangeReaderStats across all attached remote readers.
func (h *RemoteBackendHandle) Stats() RangeReaderStats {
	if h == nil {
		return RangeReaderStats{}
	}
	h.readersMu.RLock()
	defer h.readersMu.RUnlock()
	return aggregateReaderStats(h.Readers)
}

// ResetStats resets RangeReaderStats counters on all attached remote readers.
func (h *RemoteBackendHandle) ResetStats() {
	if h == nil {
		return
	}
	h.readersMu.RLock()
	defer h.readersMu.RUnlock()
	resetReaderStats(h.Readers)
}

// ColumnAssetReader returns the mounted CachedRangeReaderAt for a remote column
// asset relative path.
func (h *RemoteBackendHandle) ColumnAssetReader(relPath string) (*CachedRangeReaderAt, bool) {
	if h == nil {
		return nil, false
	}
	cleanRel, err := validateSafeRelPath(strings.TrimPrefix(strings.TrimSpace(relPath), "/"))
	if err != nil {
		return nil, false
	}
	h.readersMu.RLock()
	rd, ok := h.columnAssetReaders[cleanRel]
	h.readersMu.RUnlock()
	return rd, ok
}

// OpenRemoteAssetReader opens a CachedRangeReaderAt for ref using this handle's
// backend, prefix, cache, and DisableDataCache configuration, registering it so
// Stats, ResetStats, and Close include it.
func (h *RemoteBackendHandle) OpenRemoteAssetReader(ref RemoteObjectRef) (*CachedRangeReaderAt, error) {
	if h == nil {
		return nil, errors.New("objstore: RemoteBackendHandle is nil")
	}
	rd, err := OpenRemoteAssetReader(h.storageBackend, h.prefix, ref, h.readerOpts)
	if err != nil {
		return nil, err
	}
	h.readersMu.Lock()
	h.Readers = append(h.Readers, rd)
	if cleanRel, relErr := validateSafeRelPath(strings.TrimPrefix(strings.TrimSpace(ref.Path), "/")); relErr == nil {
		if h.columnAssetReaders == nil {
			h.columnAssetReaders = make(map[string]*CachedRangeReaderAt)
		}
		if _, exists := h.columnAssetReaders[cleanRel]; !exists {
			h.columnAssetReaders[cleanRel] = rd
		}
	}
	h.readersMu.Unlock()
	return rd, nil
}

// OpenRemoteAssetReader creates a CachedRangeReaderAt for ref under prefix
// using backend and opts, sharing the same DisableDataCache, telemetry, and
// ETag/Content-Range verification path as mounted snapshot segments.
func OpenRemoteAssetReader(backend Backend, prefix string, ref RemoteObjectRef, opts RangeReaderOptions) (*CachedRangeReaderAt, error) {
	if backend == nil {
		return nil, errors.New("objstore: backend is nil")
	}
	if _, err := cleanObjectKey(ref.ObjectKey); err != nil {
		return nil, fmt.Errorf("objstore: invalid remote asset object_key %q: %w", ref.ObjectKey, err)
	}
	if opts.ETag == "" {
		opts.ETag = ref.ETag
	}
	return NewCachedRangeReaderAt(backend, joinPrefixKey(prefix, ref.ObjectKey), ref.SHA256, ref.Bytes, opts)
}

func aggregateReaderStats(readers []*CachedRangeReaderAt) RangeReaderStats {
	var total RangeReaderStats
	for _, r := range readers {
		if r == nil {
			continue
		}
		total.Add(r.Stats())
	}
	return total
}

func resetReaderStats(readers []*CachedRangeReaderAt) {
	for _, r := range readers {
		if r != nil {
			r.ResetStats()
		}
	}
}

type localValidityMarker struct {
	SnapshotID         string            `json:"snapshot_id"`
	MetaSHA256         string            `json:"meta_sha256"`
	ManifestSHA256     string            `json:"manifest_sha256"`
	Hybrid             bool              `json:"hybrid,omitempty"`
	RemoteSegments     []RemoteObjectRef `json:"remote_segments,omitempty"`
	RemoteColumnAssets []RemoteObjectRef `json:"remote_column_assets,omitempty"`
}

func joinPrefixKey(prefix string, parts ...string) string {
	cleanParts := make([]string, 0, len(parts)+1)
	p := strings.Trim(strings.ReplaceAll(strings.TrimSpace(prefix), "\\", "/"), "/")
	if p != "" {
		cleanParts = append(cleanParts, p)
	}
	for _, part := range parts {
		cp := strings.Trim(strings.ReplaceAll(strings.TrimSpace(part), "\\", "/"), "/")
		if cp != "" {
			cleanParts = append(cleanParts, cp)
		}
	}
	return path.Join(cleanParts...)
}

func sha256HexBytes(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func isRemoteSegmentRelPath(relSlash string) bool {
	if !strings.HasSuffix(relSlash, ".log") {
		return false
	}
	if !strings.HasPrefix(relSlash, "value_vlog/") && !strings.HasPrefix(relSlash, "leaf_vlog/") {
		return false
	}
	_, ok := treedb.ParseValueLogSegmentFileID(relSlash)
	return ok
}

func isRemoteColumnAssetRelPath(relSlash string) bool {
	return strings.HasPrefix(relSlash, "column_assets/") && strings.HasSuffix(relSlash, ".tca")
}

func validateSafeRelPath(rel string) (string, error) {
	trimmed := strings.TrimSpace(strings.ReplaceAll(rel, "\\", "/"))
	if trimmed == "" || strings.HasPrefix(trimmed, "/") {
		return "", fmt.Errorf("objstore: unsafe relative path %q", rel)
	}
	cleaned := path.Clean(trimmed)
	if cleaned == "." || cleaned == ".." || strings.HasPrefix(cleaned, "../") || strings.Contains(cleaned, "/../") || strings.HasPrefix(cleaned, "/") {
		return "", fmt.Errorf("objstore: unsafe relative path %q", rel)
	}
	return cleaned, nil
}

// SealedSegmentDelta describes the O(delta) diff of immutable remote segments
// and column assets in localDir relative to a previous SnapshotManifest.
type SealedSegmentDelta struct {
	// UnchangedSegments are segments whose relative path and exact byte length
	// match prev.RemoteSegments and can be reused without re-hashing or re-uploading.
	UnchangedSegments []RemoteObjectRef
	// NewSegments are DB-relative slash paths of newly sealed or grown .log segments.
	NewSegments []string
	// UnchangedColumnAssets are .tca assets whose relative path and exact byte
	// length match prev.RemoteColumnAssets and can be reused directly.
	UnchangedColumnAssets []RemoteObjectRef
	// NewColumnAssets are DB-relative slash paths of newly sealed or grown .tca assets.
	NewColumnAssets []string
}

// SealedSegmentsSince inspects localDir using filesystem metadata only (no file
// reads or SHA-256 hashing) and partitions remote .log and .tca files into
// unchanged entries from prev versus newly sealed/grown paths that require
// hashing and upload.
func SealedSegmentsSince(localDir string, prev *SnapshotManifest) (SealedSegmentDelta, error) {
	if strings.TrimSpace(localDir) == "" {
		return SealedSegmentDelta{}, errors.New("objstore: localDir is empty")
	}
	prevSegByPath := make(map[string]RemoteObjectRef)
	prevAssetByPath := make(map[string]RemoteObjectRef)
	if prev != nil {
		for _, ref := range prev.RemoteSegments {
			if isValidSHA256Hex(ref.SHA256) && ref.ObjectKey != "" {
				prevSegByPath[ref.Path] = ref
			}
		}
		for _, ref := range prev.RemoteColumnAssets {
			if isValidSHA256Hex(ref.SHA256) && ref.ObjectKey != "" {
				prevAssetByPath[ref.Path] = ref
			}
		}
	}

	var delta SealedSegmentDelta
	err := filepath.WalkDir(localDir, func(absPath string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if absPath == localDir {
			return nil
		}
		rel, err := filepath.Rel(localDir, absPath)
		if err != nil {
			return err
		}
		relSlash := filepath.ToSlash(rel)
		base := path.Base(relSlash)
		if entry.IsDir() {
			if relSlash == "wal" || strings.HasPrefix(relSlash, "wal/") {
				return filepath.SkipDir
			}
			return nil
		}
		if base == "LOCK" || base == "INIT.LOCK" || base == validityMarkerFileName || strings.HasSuffix(base, ".tmp") {
			return nil
		}
		if !entry.Type().IsRegular() {
			return nil
		}

		switch {
		case isRemoteSegmentRelPath(relSlash):
			info, err := entry.Info()
			if err != nil {
				return err
			}
			if prevRef, ok := prevSegByPath[relSlash]; ok && remoteObjectRefMatchesLocal(prevRef, info) {
				delta.UnchangedSegments = append(delta.UnchangedSegments, prevRef)
			} else {
				delta.NewSegments = append(delta.NewSegments, relSlash)
			}
		case isRemoteColumnAssetRelPath(relSlash):
			info, err := entry.Info()
			if err != nil {
				return err
			}
			if prevRef, ok := prevAssetByPath[relSlash]; ok && remoteObjectRefMatchesLocal(prevRef, info) {
				delta.UnchangedColumnAssets = append(delta.UnchangedColumnAssets, prevRef)
			} else {
				delta.NewColumnAssets = append(delta.NewColumnAssets, relSlash)
			}
		}
		return nil
	})
	if err != nil {
		return SealedSegmentDelta{}, fmt.Errorf("objstore: scan sealed segments in %q: %w", localDir, err)
	}

	sort.Slice(delta.UnchangedSegments, func(i, j int) bool { return delta.UnchangedSegments[i].Path < delta.UnchangedSegments[j].Path })
	sort.Strings(delta.NewSegments)
	sort.Slice(delta.UnchangedColumnAssets, func(i, j int) bool { return delta.UnchangedColumnAssets[i].Path < delta.UnchangedColumnAssets[j].Path })
	sort.Strings(delta.NewColumnAssets)
	return delta, nil
}

// PublishSnapshot checkpoints d (when non-nil), packages the full non-.log /
// non-.tca metadata tree of localDir into a deterministic .tar.zst archive,
// uploads immutable value_vlog/*.log, leaf_vlog/*.log, and column_assets/**/*.tca
// files under content-addressed object keys with Stat+size deduplication, and
// atomically publishes snapshots/<snapID>/manifest.json followed by manifest.json.
func PublishSnapshot(ctx context.Context, d *treedb.DB, localDir string, backend Backend, prefix string, opts PublishOptions) (*SnapshotManifest, error) {
	return PublishIncrementalSnapshot(ctx, d, localDir, backend, prefix, nil, opts)
}

// PublishIncrementalSnapshot runs d.Checkpoint() (when d is non-nil) and then,
// strictly outside Checkpoint()'s critical section, diffs localDir against prev
// so unchanged immutable .log/.tca files (matching path, byte size, mtime, and
// in-process file identity) reuse prev's recorded SHA-256 and ObjectKey without
// re-hashing or re-uploading. Unchecked reuse assumes the destination retains
// all objects referenced by prev's versioned manifest; callers targeting
// destinations that may prune referenced objects independently should pass
// prev == nil (or PublishSnapshot) or set opts.VerifyPriorObjects = true.
// Only newly sealed or grown segments/assets are hashed and uploaded (O(delta)),
// followed by the new metadata archive and manifests.
func PublishIncrementalSnapshot(ctx context.Context, d *treedb.DB, localDir string, backend Backend, prefix string, prev *SnapshotManifest, opts PublishOptions) (*SnapshotManifest, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(localDir) == "" {
		return nil, errors.New("objstore: localDir is empty")
	}
	if backend == nil {
		return nil, errors.New("objstore: backend is nil")
	}
	if d != nil {
		if err := d.Checkpoint(); err != nil {
			return nil, fmt.Errorf("objstore: checkpoint before publish: %w", err)
		}
	}

	blockSize := opts.BlockSize
	if blockSize <= 0 {
		blockSize = DefaultBlockSize
	}

	prevSegByPath := make(map[string]RemoteObjectRef)
	prevAssetByPath := make(map[string]RemoteObjectRef)
	if prev != nil && strings.TrimSpace(prev.SnapshotID) != "" {
		// Prove destination provenance: only reuse object refs from prev when
		// prev's versioned manifest exists at this exact backend + prefix AND
		// its contents (SnapshotID, MetaSHA256, and matching RemoteObjectRefs)
		// agree with prev. Fall back to normal hashing/uploading otherwise.
		prevVersionedKey := joinPrefixKey(prefix, "snapshots", prev.SnapshotID, DefaultManifestFileName)
		rawPrev, getErr := backend.Get(ctx, prevVersionedKey)
		if getErr == nil {
			var dstPrev SnapshotManifest
			if json.Unmarshal(rawPrev, &dstPrev) == nil &&
				dstPrev.SnapshotID == prev.SnapshotID &&
				dstPrev.MetaSHA256 == prev.MetaSHA256 {
				dstSegs := make(map[string]RemoteObjectRef, len(dstPrev.RemoteSegments))
				for _, ref := range dstPrev.RemoteSegments {
					dstSegs[ref.Path] = ref
				}
				dstAssets := make(map[string]RemoteObjectRef, len(dstPrev.RemoteColumnAssets))
				for _, ref := range dstPrev.RemoteColumnAssets {
					dstAssets[ref.Path] = ref
				}
				for _, ref := range prev.RemoteSegments {
					if dstRef, ok := dstSegs[ref.Path]; ok &&
						isValidSHA256Hex(ref.SHA256) && ref.ObjectKey != "" &&
						dstRef.ObjectKey == ref.ObjectKey && dstRef.SHA256 == ref.SHA256 && dstRef.Bytes == ref.Bytes {
						reused := ref
						reused.ETag = dstRef.ETag
						prevSegByPath[ref.Path] = reused
					}
				}
				for _, ref := range prev.RemoteColumnAssets {
					if dstRef, ok := dstAssets[ref.Path]; ok &&
						isValidSHA256Hex(ref.SHA256) && ref.ObjectKey != "" &&
						dstRef.ObjectKey == ref.ObjectKey && dstRef.SHA256 == ref.SHA256 && dstRef.Bytes == ref.Bytes {
						reused := ref
						reused.ETag = dstRef.ETag
						prevAssetByPath[ref.Path] = reused
					}
				}
			}
		} else if !errors.Is(getErr, ErrNotFound) {
			return nil, fmt.Errorf("objstore: verify prior snapshot %q: %w", prevVersionedKey, getErr)
		}
	}

	type walkedFile struct {
		relSlash string
		absPath  string
	}
	var (
		segmentFiles  []walkedFile
		colAssetFiles []walkedFile
		metaBytes     []byte
	)

	// Walk localDir and capture meta.tar.zst atomically. If background pruning
	// removes a leaf_vlog/ or value_vlog/ metadata file between WalkDir and
	// ReadFile, retry the walk + archive capture so we never publish a metadata
	// archive missing a generation manifest referenced by index.db.
	const maxMetaCaptureAttempts = 3
	for attempt := 0; attempt < maxMetaCaptureAttempts; attempt++ {
		var metaFiles []walkedFile
		segmentFiles = nil
		colAssetFiles = nil

		err := filepath.WalkDir(localDir, func(absPath string, entry fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			if absPath == localDir {
				return nil
			}
			rel, err := filepath.Rel(localDir, absPath)
			if err != nil {
				return err
			}
			relSlash := filepath.ToSlash(rel)
			base := path.Base(relSlash)

			if entry.IsDir() {
				if relSlash == "wal" || strings.HasPrefix(relSlash, "wal/") {
					return filepath.SkipDir
				}
				return nil
			}
			if base == "LOCK" || base == "INIT.LOCK" || base == validityMarkerFileName || strings.HasSuffix(base, ".tmp") {
				return nil
			}
			if !entry.Type().IsRegular() {
				return nil
			}

			wf := walkedFile{relSlash: relSlash, absPath: absPath}
			switch {
			case isRemoteSegmentRelPath(relSlash):
				segmentFiles = append(segmentFiles, wf)
			case isRemoteColumnAssetRelPath(relSlash):
				colAssetFiles = append(colAssetFiles, wf)
			default:
				metaFiles = append(metaFiles, wf)
			}
			return nil
		})
		if err != nil {
			return nil, fmt.Errorf("objstore: walk localDir %q: %w", localDir, err)
		}

		sort.Slice(metaFiles, func(i, j int) bool { return metaFiles[i].relSlash < metaFiles[j].relSlash })
		sort.Slice(segmentFiles, func(i, j int) bool { return segmentFiles[i].relSlash < segmentFiles[j].relSlash })
		sort.Slice(colAssetFiles, func(i, j int) bool { return colAssetFiles[i].relSlash < colAssetFiles[j].relSlash })

		// Build deterministic .tar.zst of all metadata files.
		var metaBuf bytes.Buffer
		zw, err := zstd.NewWriter(&metaBuf, zstd.WithEncoderLevel(zstd.SpeedDefault), zstd.WithEncoderConcurrency(1))
		if err != nil {
			return nil, fmt.Errorf("objstore: create zstd writer: %w", err)
		}
		tw := tar.NewWriter(zw)
		retryCapture := false
		for _, mf := range metaFiles {
			if err := ctx.Err(); err != nil {
				_ = tw.Close()
				_ = zw.Close()
				return nil, err
			}
			raw, err := os.ReadFile(mf.absPath)
			if err != nil {
				_ = tw.Close()
				_ = zw.Close()
				if errors.Is(err, os.ErrNotExist) &&
					(strings.HasPrefix(mf.relSlash, "leaf_vlog/") || strings.HasPrefix(mf.relSlash, "value_vlog/")) &&
					attempt+1 < maxMetaCaptureAttempts {
					retryCapture = true
					break
				}
				return nil, fmt.Errorf("objstore: read metadata file %q: %w", mf.relSlash, err)
			}
			hdr := &tar.Header{
				Typeflag: tar.TypeReg,
				Name:     mf.relSlash,
				Size:     int64(len(raw)),
				Mode:     0o644,
				ModTime:  time.Time{},
				Format:   tar.FormatPAX,
			}
			if err := tw.WriteHeader(hdr); err != nil {
				_ = tw.Close()
				_ = zw.Close()
				return nil, fmt.Errorf("objstore: tar header %q: %w", mf.relSlash, err)
			}
			if _, err := tw.Write(raw); err != nil {
				_ = tw.Close()
				_ = zw.Close()
				return nil, fmt.Errorf("objstore: tar write %q: %w", mf.relSlash, err)
			}
		}
		if retryCapture {
			continue
		}
		if err := tw.Close(); err != nil {
			_ = zw.Close()
			return nil, fmt.Errorf("objstore: close tar writer: %w", err)
		}
		if err := zw.Close(); err != nil {
			return nil, fmt.Errorf("objstore: close zstd writer: %w", err)
		}
		metaBytes = metaBuf.Bytes()
		break
	}
	metaSHA := sha256HexBytes(metaBytes)

	nowUTC := time.Now().UTC()
	snapID := strings.TrimSpace(opts.SnapshotID)
	if snapID == "" {
		snapID = fmt.Sprintf("%s-%s", nowUTC.Format("20060102T150405Z"), metaSHA[:12])
	}
	if _, err := validateSafeRelPath(snapID); err != nil || strings.Contains(snapID, "/") {
		return nil, fmt.Errorf("objstore: invalid snapshot_id %q", snapID)
	}

	uploadImmutable := func(files []walkedFile, prevByPath map[string]RemoteObjectRef) ([]RemoteObjectRef, error) {
		refs := make([]RemoteObjectRef, 0, len(files))
		for _, wf := range files {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			// Stat AFTER meta.tar.zst capture so any append-only growth
			// referenced by the captured metadata is guaranteed to be reflected
			// in info.Size() and info.ModTime().
			info, err := os.Stat(wf.absPath)
			if err != nil {
				return nil, fmt.Errorf("objstore: stat remote object %q: %w", wf.relSlash, err)
			}
			// O(delta) fast path: unchanged immutable segment/asset matches prev
			// path + exact byte length + file identity -> reuse prev ref with 0
			// file reads, 0 hashing, and (unless VerifyPriorObjects is set) 0
			// object-key network calls.
			if prevRef, ok := prevByPath[wf.relSlash]; ok && remoteObjectRefMatchesLocal(prevRef, info) {
				canReuse := true
				if opts.VerifyPriorObjects {
					fullPrevKey := joinPrefixKey(prefix, prevRef.ObjectKey)
					meta, statErr := backend.Stat(ctx, fullPrevKey)
					if statErr == nil && meta.Size == prevRef.Bytes {
						prevRef.ETag = meta.ETag
					} else if statErr != nil && !errors.Is(statErr, ErrNotFound) {
						return nil, fmt.Errorf("objstore: verify prior object %q: %w", fullPrevKey, statErr)
					} else {
						canReuse = false
					}
				}
				if canReuse {
					refs = append(refs, prevRef)
					continue
				}
			}

			// Read the file and verify pre/post stat consistency so we only
			// record ModTimeUnixNano/localInfo when the stat matches the exact
			// bytes hashed.
			var (
				raw       []byte
				stableRef bool
			)
			for readAttempt := 0; readAttempt < 2; readAttempt++ {
				if readAttempt > 0 {
					info, err = os.Stat(wf.absPath)
					if err != nil {
						return nil, fmt.Errorf("objstore: stat remote object %q: %w", wf.relSlash, err)
					}
				}
				raw, err = os.ReadFile(wf.absPath)
				if err != nil {
					return nil, fmt.Errorf("objstore: read remote object %q: %w", wf.relSlash, err)
				}
				postInfo, statPostErr := os.Stat(wf.absPath)
				if statPostErr == nil &&
					int64(len(raw)) == info.Size() &&
					postInfo.Size() == info.Size() &&
					postInfo.ModTime().Equal(info.ModTime()) &&
					os.SameFile(info, postInfo) {
					stableRef = true
					break
				}
			}
			sha := sha256HexBytes(raw)
			base := path.Base(wf.relSlash)
			objRelKey := fmt.Sprintf("objects/%s/%s/%s", sha[:2], sha, base)
			fullKey := joinPrefixKey(prefix, objRelKey)

			// Content-addressed + size deduplication: skip upload when already present.
			var etag string
			meta, statErr := backend.Stat(ctx, fullKey)
			if statErr == nil && meta.Size == int64(len(raw)) {
				etag = meta.ETag
			} else if statErr != nil && !errors.Is(statErr, ErrNotFound) {
				return nil, fmt.Errorf("objstore: stat %q: %w", fullKey, statErr)
			} else {
				if err := backend.Put(ctx, fullKey, raw, "application/octet-stream"); err != nil {
					return nil, fmt.Errorf("objstore: upload %q: %w", fullKey, err)
				}
				if postMeta, err := backend.Stat(ctx, fullKey); err == nil {
					etag = postMeta.ETag
				}
			}

			ref := RemoteObjectRef{
				Path:      wf.relSlash,
				ObjectKey: objRelKey,
				Bytes:     int64(len(raw)),
				SHA256:    sha,
				ETag:      etag,
			}
			if stableRef {
				ref.ModTimeUnixNano = info.ModTime().UnixNano()
				ref.localInfo = info
			}
			refs = append(refs, ref)
		}
		return refs, nil
	}

	remoteSegments, err := uploadImmutable(segmentFiles, prevSegByPath)
	if err != nil {
		return nil, err
	}
	remoteColAssets, err := uploadImmutable(colAssetFiles, prevAssetByPath)
	if err != nil {
		return nil, err
	}

	// If localDir was hydrated via OpenHybridSnapshot, carry forward its mounted
	// immutable remote segments and column assets from the proven prev manifest
	// (they do not exist as local files on disk in localDir). Every carried
	// reference MUST match the mounted base snapshot's exact object identity
	// (ObjectKey, Bytes, and SHA256) so an unrelated prev manifest with matching
	// segment filenames can never substitute different object contents.
	if marker, ok := readValidityMarker(localDir); ok && marker.Hybrid {
		carryForward := func(mountedRefs []RemoteObjectRef, localRefs []RemoteObjectRef, prevByPath map[string]RemoteObjectRef, kind string) ([]RemoteObjectRef, error) {
			if len(mountedRefs) == 0 {
				return localRefs, nil
			}
			present := make(map[string]struct{}, len(localRefs))
			for _, ref := range localRefs {
				present[ref.Path] = struct{}{}
			}
			for _, mountedRef := range mountedRefs {
				if _, ok := present[mountedRef.Path]; ok {
					continue
				}
				prevRef, ok := prevByPath[mountedRef.Path]
				if !ok {
					return nil, fmt.Errorf("objstore: hybrid publish requires prev manifest containing mounted remote %s %q", kind, mountedRef.Path)
				}
				if !strings.EqualFold(prevRef.SHA256, mountedRef.SHA256) ||
					prevRef.Bytes != mountedRef.Bytes ||
					prevRef.ObjectKey != mountedRef.ObjectKey {
					return nil, fmt.Errorf("objstore: hybrid publish prev manifest %s %q does not match mounted remote identity (prev sha256=%s bytes=%d key=%q; mounted sha256=%s bytes=%d key=%q)",
						kind, mountedRef.Path,
						prevRef.SHA256, prevRef.Bytes, prevRef.ObjectKey,
						mountedRef.SHA256, mountedRef.Bytes, mountedRef.ObjectKey)
				}
				if opts.VerifyPriorObjects {
					fullPrevKey := joinPrefixKey(prefix, prevRef.ObjectKey)
					meta, statErr := backend.Stat(ctx, fullPrevKey)
					if statErr != nil {
						return nil, fmt.Errorf("objstore: verify hybrid remote %s %q: %w", kind, fullPrevKey, statErr)
					}
					if meta.Size != prevRef.Bytes {
						return nil, fmt.Errorf("objstore: hybrid remote %s %q size mismatch: got %d want %d", kind, fullPrevKey, meta.Size, prevRef.Bytes)
					}
					prevRef.ETag = meta.ETag
				}
				localRefs = append(localRefs, prevRef)
			}
			sort.Slice(localRefs, func(i, j int) bool { return localRefs[i].Path < localRefs[j].Path })
			return localRefs, nil
		}
		remoteSegments, err = carryForward(marker.RemoteSegments, remoteSegments, prevSegByPath, "segment")
		if err != nil {
			return nil, err
		}
		remoteColAssets, err = carryForward(marker.RemoteColumnAssets, remoteColAssets, prevAssetByPath, "column asset")
		if err != nil {
			return nil, err
		}
	}

	metaRelKey := path.Join("snapshots", snapID, "meta.tar.zst")
	metaFullKey := joinPrefixKey(prefix, metaRelKey)
	if err := backend.Put(ctx, metaFullKey, metaBytes, "application/zstd"); err != nil {
		return nil, fmt.Errorf("objstore: upload metadata archive %q: %w", metaFullKey, err)
	}

	manifest := &SnapshotManifest{
		SchemaVersion:      SnapshotManifestSchemaVersion,
		SnapshotID:         snapID,
		CreatedAtUTC:       nowUTC.Format(time.RFC3339),
		MetaFile:           metaRelKey,
		MetaSHA256:         metaSHA,
		MetaBytes:          int64(len(metaBytes)),
		BlockSize:          blockSize,
		RemoteSegments:     remoteSegments,
		RemoteColumnAssets: remoteColAssets,
	}

	manifestJSON, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return nil, fmt.Errorf("objstore: marshal manifest: %w", err)
	}
	manifestJSON = append(manifestJSON, '\n')

	// Publish versioned snapshot manifest BEFORE updating the mutable pointer manifest.json.
	versionedKey := joinPrefixKey(prefix, "snapshots", snapID, DefaultManifestFileName)
	if err := backend.Put(ctx, versionedKey, manifestJSON, "application/json"); err != nil {
		return nil, fmt.Errorf("objstore: upload versioned manifest %q: %w", versionedKey, err)
	}
	pointerKey := joinPrefixKey(prefix, DefaultManifestFileName)
	if err := backend.Put(ctx, pointerKey, manifestJSON, "application/json"); err != nil {
		return nil, fmt.Errorf("objstore: upload pointer manifest %q: %w", pointerKey, err)
	}
	return manifest, nil
}

func validateManifest(m *SnapshotManifest) error {
	if m == nil {
		return errors.New("objstore: manifest is nil")
	}
	if m.SchemaVersion != SnapshotManifestSchemaVersion {
		return fmt.Errorf("objstore: unsupported manifest schema_version %d (want %d)", m.SchemaVersion, SnapshotManifestSchemaVersion)
	}
	if strings.TrimSpace(m.SnapshotID) == "" {
		return errors.New("objstore: manifest snapshot_id is empty")
	}
	if _, err := validateSafeRelPath(m.MetaFile); err != nil {
		return fmt.Errorf("objstore: invalid manifest meta_file: %w", err)
	}
	if !isValidSHA256Hex(m.MetaSHA256) {
		return fmt.Errorf("objstore: invalid manifest meta_sha256 %q", m.MetaSHA256)
	}
	if m.MetaBytes <= 0 {
		return fmt.Errorf("objstore: invalid manifest meta_bytes %d", m.MetaBytes)
	}

	seenSeg := make(map[string]struct{}, len(m.RemoteSegments))
	for _, seg := range m.RemoteSegments {
		cleanRel, err := validateSafeRelPath(seg.Path)
		if err != nil || !isRemoteSegmentRelPath(cleanRel) {
			return fmt.Errorf("objstore: invalid remote segment path %q", seg.Path)
		}
		if _, dup := seenSeg[cleanRel]; dup {
			return fmt.Errorf("objstore: duplicate remote segment path %q", cleanRel)
		}
		seenSeg[cleanRel] = struct{}{}
		if _, err := cleanObjectKey(seg.ObjectKey); err != nil {
			return fmt.Errorf("objstore: invalid remote segment object_key %q: %w", seg.ObjectKey, err)
		}
		if seg.Bytes < 0 {
			return fmt.Errorf("objstore: negative remote segment size %d for %q", seg.Bytes, seg.Path)
		}
		if !isValidSHA256Hex(seg.SHA256) {
			return fmt.Errorf("objstore: invalid remote segment sha256 %q for %q", seg.SHA256, seg.Path)
		}
	}

	seenAsset := make(map[string]struct{}, len(m.RemoteColumnAssets))
	for _, asset := range m.RemoteColumnAssets {
		cleanRel, err := validateSafeRelPath(asset.Path)
		if err != nil || !strings.HasPrefix(cleanRel, "column_assets/") {
			return fmt.Errorf("objstore: invalid remote column asset path %q", asset.Path)
		}
		if _, dup := seenAsset[cleanRel]; dup {
			return fmt.Errorf("objstore: duplicate remote column asset path %q", cleanRel)
		}
		seenAsset[cleanRel] = struct{}{}
		if _, err := cleanObjectKey(asset.ObjectKey); err != nil {
			return fmt.Errorf("objstore: invalid remote column asset object_key %q: %w", asset.ObjectKey, err)
		}
		if asset.Bytes < 0 {
			return fmt.Errorf("objstore: negative remote column asset size %d for %q", asset.Bytes, asset.Path)
		}
		if !isValidSHA256Hex(asset.SHA256) {
			return fmt.Errorf("objstore: invalid remote column asset sha256 %q for %q", asset.SHA256, asset.Path)
		}
	}
	return nil
}

func readValidityMarker(dir string) (localValidityMarker, bool) {
	raw, err := os.ReadFile(filepath.Join(dir, validityMarkerFileName))
	if err != nil {
		return localValidityMarker{}, false
	}
	var marker localValidityMarker
	if err := json.Unmarshal(raw, &marker); err != nil {
		return localValidityMarker{}, false
	}
	return marker, true
}

func writeValidityMarker(dir string, marker localValidityMarker) error {
	raw, err := json.MarshalIndent(marker, "", "  ")
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	tmp, err := os.CreateTemp(dir, ".objstore-valid-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if _, err := tmp.Write(raw); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, filepath.Join(dir, validityMarkerFileName)); err != nil {
		return err
	}
	cleanup = false
	return nil
}

func unpackMetaTarZst(metaArchive []byte, dstDir string) error {
	zr, err := zstd.NewReader(bytes.NewReader(metaArchive))
	if err != nil {
		return fmt.Errorf("objstore: open zstd metadata archive: %w", err)
	}
	defer zr.Close()

	tr := tar.NewReader(zr)
	var totalUnpacked int64
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fmt.Errorf("objstore: read metadata tar: %w", err)
		}
		cleanRel, err := validateSafeRelPath(hdr.Name)
		if err != nil {
			return fmt.Errorf("objstore: unsafe archive member %q: %w", hdr.Name, err)
		}
		target := filepath.Join(dstDir, filepath.FromSlash(cleanRel))
		switch hdr.Typeflag {
		case tar.TypeDir:
			if err := os.MkdirAll(target, 0o755); err != nil {
				return err
			}
		case tar.TypeReg, tar.TypeRegA:
			if hdr.Size < 0 || totalUnpacked+hdr.Size > defaultMaxUnpackedMetaBytes {
				return fmt.Errorf("objstore: archive member %q exceeds unpack limit", cleanRel)
			}
			if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
				return err
			}
			f, err := os.OpenFile(target, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
			if err != nil {
				return err
			}
			n, copyErr := io.Copy(f, io.LimitReader(tr, hdr.Size+1))
			closeErr := f.Close()
			if copyErr != nil || closeErr != nil {
				return fmt.Errorf("objstore: extract %q: %w", cleanRel, errors.Join(copyErr, closeErr))
			}
			if n != hdr.Size {
				return fmt.Errorf("objstore: extracted size mismatch for %q: got %d want %d", cleanRel, n, hdr.Size)
			}
			totalUnpacked += n
		default:
			return fmt.Errorf("objstore: unsupported archive member type %d for %q", hdr.Typeflag, cleanRel)
		}
	}
	return nil
}

type preparedRemoteOpen struct {
	cleanDir           string
	manifest           *SnapshotManifest
	marker             localValidityMarker
	needsMarker        bool
	ramCache           *SharedRangeBlockCache
	diskCache          *DiskRangeBlockCache
	readers            []*CachedRangeReaderAt
	columnAssetReaders map[string]*CachedRangeReaderAt
	backend            Backend
	prefix             string
	readerOpts         RangeReaderOptions
	dbOpts             treedb.Options
}

func (p *preparedRemoteOpen) closeReaders() {
	for _, r := range p.readers {
		if r != nil {
			_ = r.Close()
		}
	}
}

func prepareRemoteSnapshot(ctx context.Context, localIndexDir string, backend Backend, prefix string, opts OpenOptions, hybrid bool) (*preparedRemoteOpen, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(localIndexDir) == "" {
		return nil, errors.New("objstore: localIndexDir is empty")
	}
	if backend == nil {
		return nil, errors.New("objstore: backend is nil")
	}

	cleanLocalDir := filepath.Clean(localIndexDir)
	manifestRelKey := strings.TrimSpace(opts.ManifestKey)
	if manifestRelKey == "" {
		manifestRelKey = DefaultManifestFileName
	}
	manifestFullKey := joinPrefixKey(prefix, manifestRelKey)
	manifestRaw, err := backend.Get(ctx, manifestFullKey)
	if err != nil {
		return nil, fmt.Errorf("objstore: fetch manifest %q: %w", manifestFullKey, err)
	}
	manifestSHA := sha256HexBytes(manifestRaw)

	var manifest SnapshotManifest
	if err := json.Unmarshal(manifestRaw, &manifest); err != nil {
		return nil, fmt.Errorf("objstore: parse manifest %q: %w", manifestFullKey, err)
	}
	if err := validateManifest(&manifest); err != nil {
		return nil, err
	}
	wantMetaSHA := strings.ToLower(strings.TrimSpace(manifest.MetaSHA256))
	wantMarker := localValidityMarker{
		SnapshotID:     manifest.SnapshotID,
		MetaSHA256:     wantMetaSHA,
		ManifestSHA256: manifestSHA,
		Hybrid:         hybrid,
	}
	if hybrid {
		if len(manifest.RemoteSegments) > 0 {
			wantMarker.RemoteSegments = make([]RemoteObjectRef, 0, len(manifest.RemoteSegments))
			for _, seg := range manifest.RemoteSegments {
				wantMarker.RemoteSegments = append(wantMarker.RemoteSegments, RemoteObjectRef{
					Path:      seg.Path,
					ObjectKey: seg.ObjectKey,
					Bytes:     seg.Bytes,
					SHA256:    strings.ToLower(strings.TrimSpace(seg.SHA256)),
				})
			}
			sort.Slice(wantMarker.RemoteSegments, func(i, j int) bool {
				return wantMarker.RemoteSegments[i].Path < wantMarker.RemoteSegments[j].Path
			})
		}
		if len(manifest.RemoteColumnAssets) > 0 {
			wantMarker.RemoteColumnAssets = make([]RemoteObjectRef, 0, len(manifest.RemoteColumnAssets))
			for _, asset := range manifest.RemoteColumnAssets {
				wantMarker.RemoteColumnAssets = append(wantMarker.RemoteColumnAssets, RemoteObjectRef{
					Path:      asset.Path,
					ObjectKey: asset.ObjectKey,
					Bytes:     asset.Bytes,
					SHA256:    strings.ToLower(strings.TrimSpace(asset.SHA256)),
				})
			}
			sort.Slice(wantMarker.RemoteColumnAssets, func(i, j int) bool {
				return wantMarker.RemoteColumnAssets[i].Path < wantMarker.RemoteColumnAssets[j].Path
			})
		}
	}

	reusable := false
	needsMarker := true
	if existing, ok := readValidityMarker(cleanLocalDir); ok {
		sameSnapshot := existing.SnapshotID == wantMarker.SnapshotID &&
			strings.EqualFold(existing.MetaSHA256, wantMarker.MetaSHA256) &&
			strings.EqualFold(existing.ManifestSHA256, wantMarker.ManifestSHA256)
		if hybrid {
			if existing.Hybrid {
				if !sameSnapshot {
					return nil, fmt.Errorf("objstore: hybrid localDir %q already initialized for snapshot %q (cannot overwrite with %q)", cleanLocalDir, existing.SnapshotID, wantMarker.SnapshotID)
				}
				reusable = true
				needsMarker = false
			} else if sameSnapshot {
				// Upgrade an already-hydrated read-only snapshot directory to hybrid mode.
				reusable = true
				needsMarker = true
			}
		} else {
			if existing.Hybrid {
				return nil, fmt.Errorf("objstore: localIndexDir %q contains hybrid read-write state for snapshot %q (cannot open read-only in place)", cleanLocalDir, existing.SnapshotID)
			}
			if sameSnapshot {
				reusable = true
				needsMarker = false
			}
		}
	}

	if !reusable {
		// Remove any stale validity marker before staging new metadata.
		_ = os.Remove(filepath.Join(cleanLocalDir, validityMarkerFileName))

		metaFullKey := joinPrefixKey(prefix, manifest.MetaFile)
		metaRaw, err := backend.Get(ctx, metaFullKey)
		if err != nil {
			return nil, fmt.Errorf("objstore: fetch metadata archive %q: %w", metaFullKey, err)
		}
		if int64(len(metaRaw)) != manifest.MetaBytes {
			return nil, fmt.Errorf("objstore: metadata archive size mismatch: got %d want %d", len(metaRaw), manifest.MetaBytes)
		}
		gotMetaSHA := sha256HexBytes(metaRaw)
		if gotMetaSHA != wantMetaSHA {
			return nil, fmt.Errorf("objstore: metadata archive sha256 mismatch: got %s want %s", gotMetaSHA, wantMetaSHA)
		}

		parentDir := filepath.Dir(cleanLocalDir)
		if err := os.MkdirAll(parentDir, 0o755); err != nil {
			return nil, fmt.Errorf("objstore: ensure parent dir %q: %w", parentDir, err)
		}
		stageDir, err := os.MkdirTemp(parentDir, ".objstore-stage-*")
		if err != nil {
			return nil, fmt.Errorf("objstore: create staging dir: %w", err)
		}
		cleanupStage := true
		defer func() {
			if cleanupStage {
				_ = os.RemoveAll(stageDir)
			}
		}()

		if err := unpackMetaTarZst(metaRaw, stageDir); err != nil {
			return nil, err
		}

		remotePathSet := make(map[string]struct{}, len(manifest.RemoteSegments)+len(manifest.RemoteColumnAssets))
		for _, seg := range manifest.RemoteSegments {
			remotePathSet[seg.Path] = struct{}{}
		}
		for _, asset := range manifest.RemoteColumnAssets {
			remotePathSet[asset.Path] = struct{}{}
		}
		if err := db.RebindDurableRootSnapshotLayoutWithRemotePathsV1(ctx, stageDir, "", remotePathSet); err != nil {
			return nil, fmt.Errorf("objstore: rebind durable-root snapshot layout: %w", err)
		}

		// Replace cleanLocalDir with staged directory (validity marker is NOT written yet).
		if err := os.RemoveAll(cleanLocalDir); err != nil {
			return nil, fmt.Errorf("objstore: remove stale localIndexDir %q: %w", cleanLocalDir, err)
		}
		if err := os.Rename(stageDir, cleanLocalDir); err != nil {
			return nil, fmt.Errorf("objstore: install staged index dir %q: %w", cleanLocalDir, err)
		}
		cleanupStage = false
	}

	var (
		ramCache  *SharedRangeBlockCache
		diskCache *DiskRangeBlockCache
	)
	if !opts.DisableDataCache {
		ramCache = opts.RAMCache
		if ramCache == nil {
			ramCache = NewSharedRangeBlockCache(opts.RAMCacheBytes)
		}
		diskCache = opts.DiskCache
	}
	blockSize := opts.BlockSize
	if blockSize <= 0 {
		blockSize = manifest.BlockSize
	}
	if blockSize <= 0 {
		blockSize = DefaultBlockSize
	}

	baseReaderOpts := RangeReaderOptions{
		BlockSize:           blockSize,
		PrefetchBlocks:      opts.PrefetchBlocks,
		PrefetchConcurrency: opts.PrefetchConcurrency,
		RAMCache:            ramCache,
		DiskCache:           diskCache,
		DisableDataCache:    opts.DisableDataCache,
	}

	readers := make([]*CachedRangeReaderAt, 0, len(manifest.RemoteSegments)+len(manifest.RemoteColumnAssets))
	columnAssetReaders := make(map[string]*CachedRangeReaderAt, len(manifest.RemoteColumnAssets))
	remoteSegs := make([]treedb.RemoteValueLogSegment, 0, len(manifest.RemoteSegments))
	remoteColAssets := make([]treedb.RemoteColumnAsset, 0, len(manifest.RemoteColumnAssets))

	closeAll := func() {
		for _, r := range readers {
			if r != nil {
				_ = r.Close()
			}
		}
	}

	for _, seg := range manifest.RemoteSegments {
		segOpts := baseReaderOpts
		segOpts.ETag = seg.ETag
		rd, err := NewCachedRangeReaderAt(backend, joinPrefixKey(prefix, seg.ObjectKey), seg.SHA256, seg.Bytes, segOpts)
		if err != nil {
			closeAll()
			return nil, fmt.Errorf("objstore: create reader for segment %q: %w", seg.Path, err)
		}
		readers = append(readers, rd)
		remoteSegs = append(remoteSegs, treedb.RemoteValueLogSegment{
			Path:   seg.Path,
			Size:   seg.Bytes,
			Reader: rd,
			Closer: rd,
		})
	}

	for _, asset := range manifest.RemoteColumnAssets {
		assetOpts := baseReaderOpts
		assetOpts.ETag = asset.ETag
		rd, err := NewCachedRangeReaderAt(backend, joinPrefixKey(prefix, asset.ObjectKey), asset.SHA256, asset.Bytes, assetOpts)
		if err != nil {
			closeAll()
			return nil, fmt.Errorf("objstore: create reader for column asset %q: %w", asset.Path, err)
		}
		readers = append(readers, rd)
		if cleanRel, relErr := validateSafeRelPath(asset.Path); relErr == nil {
			columnAssetReaders[cleanRel] = rd
		}
		remoteColAssets = append(remoteColAssets, treedb.RemoteColumnAsset{
			Path:   asset.Path,
			Size:   asset.Bytes,
			Reader: rd,
			Closer: rd,
		})
	}

	var dbOpts treedb.Options
	if opts.DBOptions != nil {
		dbOpts = *opts.DBOptions
	}
	dbOpts.Dir = cleanLocalDir
	if hybrid {
		dbOpts.ReadOnly = false
		dbOpts.ValueLog.AllowHybridRemoteReadWrite = true
	} else {
		dbOpts.ReadOnly = true
	}
	dbOpts.ValueLog.RemoteSegments = remoteSegs
	dbOpts.RemoteColumnAssets = remoteColAssets

	return &preparedRemoteOpen{
		cleanDir:           cleanLocalDir,
		manifest:           &manifest,
		marker:             wantMarker,
		needsMarker:        needsMarker,
		ramCache:           ramCache,
		diskCache:          diskCache,
		readers:            readers,
		columnAssetReaders: columnAssetReaders,
		backend:            backend,
		prefix:             prefix,
		readerOpts:         baseReaderOpts,
		dbOpts:             dbOpts,
	}, nil
}

// OpenRemoteSnapshot downloads and verifies the snapshot metadata archive,
// rebinds durable-root identities with remote paths, wires both
// Options.ValueLog.RemoteSegments and Options.RemoteColumnAssets into
// treedb.Open(dbOpts), and writes the local validity marker ONLY after
// treedb.Open succeeds.
func OpenRemoteSnapshot(ctx context.Context, localIndexDir string, backend Backend, prefix string, opts OpenOptions) (*RemoteHandle, error) {
	prep, err := prepareRemoteSnapshot(ctx, localIndexDir, backend, prefix, opts, false)
	if err != nil {
		return nil, err
	}

	openedDB, err := treedb.Open(prep.dbOpts)
	if err != nil {
		prep.closeReaders()
		_ = os.Remove(filepath.Join(prep.cleanDir, validityMarkerFileName))
		return nil, fmt.Errorf("objstore: open remote snapshot: %w", err)
	}

	if prep.needsMarker {
		if err := writeValidityMarker(prep.cleanDir, prep.marker); err != nil {
			_ = openedDB.Close()
			prep.closeReaders()
			return nil, fmt.Errorf("objstore: write local validity marker: %w", err)
		}
	}

	return &RemoteHandle{
		DB:                 openedDB,
		Manifest:           prep.manifest,
		RAMCache:           prep.ramCache,
		DiskCache:          prep.diskCache,
		Readers:            prep.readers,
		LocalDir:           prep.cleanDir,
		columnAssetReaders: prep.columnAssetReaders,
		backend:            prep.backend,
		prefix:             prep.prefix,
		readerOpts:         prep.readerOpts,
	}, nil
}

// OpenHybridSnapshot hydrates manifest/root snapshot metadata into localDir,
// mounts remote immutable .log and .tca assets read-only via the shared RAM and
// optional disk range caches, and opens TreeDB in hybrid read-write mode
// (ReadOnly=false, ValueLog.AllowHybridRemoteReadWrite=true) so hot local writes
// persist in localDir while cold reads stream from object storage. Reopening
// localDir against the same snapshot preserves all local hot writes and WAL
// state; attempting to open a different snapshot into an already-initialized
// hybrid localDir fails closed without overwriting local data.
func OpenHybridSnapshot(ctx context.Context, localDir string, backend Backend, prefix string, opts OpenOptions) (*RemoteHandle, error) {
	prep, err := prepareRemoteSnapshot(ctx, localDir, backend, prefix, opts, true)
	if err != nil {
		return nil, err
	}

	openedDB, err := treedb.Open(prep.dbOpts)
	if err != nil {
		prep.closeReaders()
		if prep.needsMarker {
			_ = os.Remove(filepath.Join(prep.cleanDir, validityMarkerFileName))
		}
		return nil, fmt.Errorf("objstore: open hybrid snapshot: %w", err)
	}

	if prep.needsMarker {
		if err := writeValidityMarker(prep.cleanDir, prep.marker); err != nil {
			_ = openedDB.Close()
			prep.closeReaders()
			return nil, fmt.Errorf("objstore: write local validity marker: %w", err)
		}
	}

	return &RemoteHandle{
		DB:                 openedDB,
		Manifest:           prep.manifest,
		RAMCache:           prep.ramCache,
		DiskCache:          prep.diskCache,
		Readers:            prep.readers,
		LocalDir:           prep.cleanDir,
		columnAssetReaders: prep.columnAssetReaders,
		backend:            prep.backend,
		prefix:             prep.prefix,
		readerOpts:         prep.readerOpts,
	}, nil
}

// OpenRemoteBackend opens a read-only *db.DB backend (for direct
// TreeDB/collections consumers such as collections.NewCollectionManager) using
// the exact same manifest verification, durable-root rebind, RemoteSegments +
// RemoteColumnAssets wiring, and post-Open validity marker logic as
// OpenRemoteSnapshot.
func OpenRemoteBackend(ctx context.Context, localIndexDir string, backend Backend, prefix string, opts OpenOptions) (*RemoteBackendHandle, error) {
	prep, err := prepareRemoteSnapshot(ctx, localIndexDir, backend, prefix, opts, false)
	if err != nil {
		return nil, err
	}

	openedBackend, closeFn, err := treedb.OpenBackend(prep.dbOpts)
	if err != nil {
		prep.closeReaders()
		_ = os.Remove(filepath.Join(prep.cleanDir, validityMarkerFileName))
		return nil, fmt.Errorf("objstore: open remote backend snapshot: %w", err)
	}

	if prep.needsMarker {
		if err := writeValidityMarker(prep.cleanDir, prep.marker); err != nil {
			_ = closeFn()
			prep.closeReaders()
			return nil, fmt.Errorf("objstore: write local validity marker: %w", err)
		}
	}

	return &RemoteBackendHandle{
		Backend:            openedBackend,
		Manifest:           prep.manifest,
		RAMCache:           prep.ramCache,
		DiskCache:          prep.diskCache,
		Readers:            prep.readers,
		LocalDir:           prep.cleanDir,
		closeFn:            closeFn,
		columnAssetReaders: prep.columnAssetReaders,
		storageBackend:     prep.backend,
		prefix:             prep.prefix,
		readerOpts:         prep.readerOpts,
	}, nil
}
