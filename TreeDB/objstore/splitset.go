package objstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// SplitSetManifestSchemaVersion is the current SplitSetManifest schema version.
	SplitSetManifestSchemaVersion = 1

	// DefaultSplitSetFileName is the split-set manifest filename published at <prefix>/splitset.json.
	DefaultSplitSetFileName = "splitset.json"
)

// SplitDescriptor describes one immutable split within a SplitSetManifest.
type SplitDescriptor struct {
	SplitID      string            `json:"split_id"`
	Prefix       string            `json:"prefix"`
	ManifestKey  string            `json:"manifest_key,omitempty"`
	RowCount     uint64            `json:"row_count"`
	MinTimestamp int64             `json:"min_timestamp"`
	MaxTimestamp int64             `json:"max_timestamp"`
	Services     []string          `json:"services,omitempty"`
	TotalBytes   int64             `json:"total_bytes"`
	MetaBytes    int64             `json:"meta_bytes,omitempty"`
	Assets       []RemoteObjectRef `json:"assets,omitempty"`
	CustomMeta   map[string]string `json:"custom_meta,omitempty"`
}

// SplitSetManifest is the atomic top-level manifest coordinating N immutable
// splits stored under a shared object-storage prefix.
type SplitSetManifest struct {
	SchemaVersion int               `json:"schema_version"`
	SetID         string            `json:"set_id"`
	CreatedAtUTC  string            `json:"created_at_utc"`
	TotalRows     uint64            `json:"total_rows"`
	TotalBytes    int64             `json:"total_bytes"`
	Splits        []SplitDescriptor `json:"splits"`
}

// SplitSetOpenOptions configures OpenSplitSet.
type SplitSetOpenOptions struct {
	// ManifestKey overrides the split-set manifest key relative to prefix
	// (default "splitset.json").
	ManifestKey string
	// Concurrency controls parallel split open/hydration workers.
	// Defaults to runtime.GOMAXPROCS(0) when <= 0.
	Concurrency int
	// OpenSplits eagerly opens/hydrates every split in parallel during
	// OpenSplitSet. When false, splits are opened lazily via SplitEntry.Open.
	OpenSplits bool
	// OpenBackend opens snapshot splits via OpenRemoteBackend instead of
	// OpenRemoteSnapshot.
	OpenBackend bool
	// OpenOptions provides base OpenOptions forwarded to every split (including
	// DisableDataCache, RAMCache, DiskCache, BlockSize, PrefetchBlocks, and
	// DBOptions). When DisableDataCache is false and RAMCache is nil, a single
	// SharedRangeBlockCache is shared across all splits in the set.
	OpenOptions OpenOptions
}

// SplitFilter specifies metadata predicates for pruning splits before query fan-out.
type SplitFilter struct {
	// HasMinTimestamp enables lower-bound timestamp pruning even when
	// MinTimestamp == 0. Lower-bound pruning is also enabled whenever
	// MinTimestamp != 0. Splits with MaxTimestamp < MinTimestamp are pruned.
	HasMinTimestamp bool
	MinTimestamp    int64

	// HasMaxTimestamp enables upper-bound timestamp pruning even when
	// MaxTimestamp == 0. Upper-bound pruning is also enabled whenever
	// MaxTimestamp != 0. Splits with MinTimestamp > MaxTimestamp are pruned.
	HasMaxTimestamp bool
	MaxTimestamp    int64

	// Services, when non-empty, retains only splits whose Services metadata
	// contains at least one requested service. Splits with non-zero RowCount and
	// no Services metadata recorded are conservatively retained to avoid false
	// negatives; empty splits (RowCount == 0) with no Services are pruned.
	Services []string

	// CustomMeta, when non-empty, retains only splits whose CustomMeta contains
	// every specified key with the exact matching value.
	CustomMeta map[string]string
}

func cloneSplitSetManifest(m *SplitSetManifest) *SplitSetManifest {
	if m == nil {
		return nil
	}
	out := &SplitSetManifest{
		SchemaVersion: m.SchemaVersion,
		SetID:         m.SetID,
		CreatedAtUTC:  m.CreatedAtUTC,
		TotalRows:     m.TotalRows,
		TotalBytes:    m.TotalBytes,
		Splits:        make([]SplitDescriptor, len(m.Splits)),
	}
	for i, s := range m.Splits {
		cp := s
		if len(s.Services) > 0 {
			cp.Services = slices.Clone(s.Services)
		}
		if len(s.Assets) > 0 {
			cp.Assets = slices.Clone(s.Assets)
		}
		if len(s.CustomMeta) > 0 {
			cp.CustomMeta = maps.Clone(s.CustomMeta)
		}
		out.Splits[i] = cp
	}
	return out
}

func validateSplitSetManifest(m *SplitSetManifest) error {
	if m == nil {
		return errors.New("objstore: splitset manifest is nil")
	}
	if m.SchemaVersion != SplitSetManifestSchemaVersion {
		return fmt.Errorf("objstore: unsupported splitset schema_version %d (want %d)", m.SchemaVersion, SplitSetManifestSchemaVersion)
	}
	if strings.TrimSpace(m.SetID) == "" {
		return errors.New("objstore: splitset set_id is empty")
	}
	if _, err := validateSafeRelPath(m.SetID); err != nil || strings.Contains(m.SetID, "/") {
		return fmt.Errorf("objstore: invalid splitset set_id %q", m.SetID)
	}
	if m.TotalBytes < 0 {
		return fmt.Errorf("objstore: negative splitset total_bytes %d", m.TotalBytes)
	}

	seenSplit := make(map[string]struct{}, len(m.Splits))
	for _, s := range m.Splits {
		if strings.TrimSpace(s.SplitID) == "" {
			return errors.New("objstore: split_id is empty")
		}
		if _, err := validateSafeRelPath(s.SplitID); err != nil || strings.Contains(s.SplitID, "/") {
			return fmt.Errorf("objstore: invalid split_id %q", s.SplitID)
		}
		if _, dup := seenSplit[s.SplitID]; dup {
			return fmt.Errorf("objstore: duplicate split_id %q", s.SplitID)
		}
		seenSplit[s.SplitID] = struct{}{}

		if strings.TrimSpace(s.Prefix) != "" {
			if _, err := cleanObjectKey(s.Prefix); err != nil {
				return fmt.Errorf("objstore: invalid split %q prefix %q: %w", s.SplitID, s.Prefix, err)
			}
		}
		if strings.TrimSpace(s.ManifestKey) != "" {
			if _, err := validateSafeRelPath(s.ManifestKey); err != nil {
				return fmt.Errorf("objstore: invalid split %q manifest_key %q: %w", s.SplitID, s.ManifestKey, err)
			}
		}
		if (s.MinTimestamp != 0 || s.MaxTimestamp != 0) && s.MinTimestamp > s.MaxTimestamp {
			return fmt.Errorf("objstore: split %q min_timestamp (%d) > max_timestamp (%d)", s.SplitID, s.MinTimestamp, s.MaxTimestamp)
		}
		if s.TotalBytes < 0 {
			return fmt.Errorf("objstore: split %q negative total_bytes %d", s.SplitID, s.TotalBytes)
		}
		if s.MetaBytes < 0 {
			return fmt.Errorf("objstore: split %q negative meta_bytes %d", s.SplitID, s.MetaBytes)
		}

		seenAssets := make(map[string]struct{}, len(s.Assets))
		for _, asset := range s.Assets {
			if strings.TrimSpace(asset.Path) != "" {
				cleanRel, err := validateSafeRelPath(asset.Path)
				if err != nil {
					return fmt.Errorf("objstore: split %q invalid asset path %q: %w", s.SplitID, asset.Path, err)
				}
				if _, dup := seenAssets[cleanRel]; dup {
					return fmt.Errorf("objstore: split %q duplicate asset path %q", s.SplitID, cleanRel)
				}
				seenAssets[cleanRel] = struct{}{}
			}
			if _, err := cleanObjectKey(asset.ObjectKey); err != nil {
				return fmt.Errorf("objstore: split %q invalid asset object_key %q: %w", s.SplitID, asset.ObjectKey, err)
			}
			if asset.Bytes < 0 {
				return fmt.Errorf("objstore: split %q negative asset size %d for %q", s.SplitID, asset.Bytes, asset.ObjectKey)
			}
			if !isValidSHA256Hex(asset.SHA256) {
				return fmt.Errorf("objstore: split %q invalid asset sha256 %q for %q", s.SplitID, asset.SHA256, asset.ObjectKey)
			}
		}
	}
	return nil
}

// PublishSplitSetManifest validates and atomically publishes manifest to
// <prefix>/splitset.json. Missing SchemaVersion, CreatedAtUTC, SetID,
// TotalRows, and TotalBytes fields are populated automatically.
func PublishSplitSetManifest(ctx context.Context, backend Backend, prefix string, manifest *SplitSetManifest) (*SplitSetManifest, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if backend == nil {
		return nil, errors.New("objstore: backend is nil")
	}
	if manifest == nil {
		return nil, errors.New("objstore: splitset manifest is nil")
	}

	out := cloneSplitSetManifest(manifest)
	if out.SchemaVersion == 0 {
		out.SchemaVersion = SplitSetManifestSchemaVersion
	}
	nowUTC := time.Now().UTC()
	if strings.TrimSpace(out.CreatedAtUTC) == "" {
		out.CreatedAtUTC = nowUTC.Format(time.RFC3339)
	}
	if out.TotalRows == 0 && len(out.Splits) > 0 {
		var rows uint64
		for _, s := range out.Splits {
			rows += s.RowCount
		}
		out.TotalRows = rows
	}
	if out.TotalBytes == 0 && len(out.Splits) > 0 {
		var totalBytes int64
		for _, s := range out.Splits {
			totalBytes += s.TotalBytes
		}
		out.TotalBytes = totalBytes
	}
	if strings.TrimSpace(out.SetID) == "" {
		splitsRaw, err := json.Marshal(out.Splits)
		if err != nil {
			return nil, fmt.Errorf("objstore: marshal splits for set_id: %w", err)
		}
		out.SetID = fmt.Sprintf("%s-%s", nowUTC.Format("20060102T150405Z"), sha256HexBytes(splitsRaw)[:12])
	}

	if err := validateSplitSetManifest(out); err != nil {
		return nil, err
	}

	raw, err := json.MarshalIndent(out, "", "  ")
	if err != nil {
		return nil, fmt.Errorf("objstore: marshal splitset manifest: %w", err)
	}
	raw = append(raw, '\n')

	key := joinPrefixKey(prefix, DefaultSplitSetFileName)
	if err := backend.Put(ctx, key, raw, "application/json"); err != nil {
		return nil, fmt.Errorf("objstore: upload splitset manifest %q: %w", key, err)
	}
	return out, nil
}

// SplitEntry represents one split managed by a SplitSetHandle.
type SplitEntry struct {
	Descriptor SplitDescriptor
	LocalDir   string

	openMu       sync.Mutex
	mu           sync.RWMutex
	handle       *RemoteHandle
	backend      *RemoteBackendHandle
	assetReaders map[string]*CachedRangeReaderAt
	extraReaders []*CachedRangeReaderAt
	opened       bool
	closed       bool

	storageBackend Backend
	splitPrefix    string
	openOpts       OpenOptions
	openBackend    bool
}

// Handle returns the opened *RemoteHandle for this split, or nil if the split
// has not been opened, is asset-only, or was opened in backend mode.
func (e *SplitEntry) Handle() *RemoteHandle {
	if e == nil {
		return nil
	}
	e.mu.RLock()
	h := e.handle
	e.mu.RUnlock()
	return h
}

// BackendHandle returns the opened *RemoteBackendHandle for this split, or nil
// if the split has not been opened, is asset-only, or was opened in DB mode.
func (e *SplitEntry) BackendHandle() *RemoteBackendHandle {
	if e == nil {
		return nil
	}
	e.mu.RLock()
	h := e.backend
	e.mu.RUnlock()
	return h
}

func (e *SplitEntry) baseReaderOptions() RangeReaderOptions {
	blockSize := e.openOpts.BlockSize
	if blockSize <= 0 {
		blockSize = DefaultBlockSize
	}
	opts := RangeReaderOptions{
		BlockSize:        blockSize,
		PrefetchBlocks:   e.openOpts.PrefetchBlocks,
		DisableDataCache: e.openOpts.DisableDataCache,
	}
	if !e.openOpts.DisableDataCache {
		opts.RAMCache = e.openOpts.RAMCache
		opts.DiskCache = e.openOpts.DiskCache
	}
	return opts
}

// Open idempotently opens/hydrates this split's snapshot metadata and/or remote
// asset readers. Safe for concurrent callers.
func (e *SplitEntry) Open(ctx context.Context) error {
	if e == nil {
		return errors.New("objstore: SplitEntry is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	e.mu.RLock()
	if e.closed {
		e.mu.RUnlock()
		return os.ErrClosed
	}
	if e.opened {
		e.mu.RUnlock()
		return nil
	}
	e.mu.RUnlock()

	e.openMu.Lock()
	defer e.openMu.Unlock()

	e.mu.RLock()
	if e.closed {
		e.mu.RUnlock()
		return os.ErrClosed
	}
	if e.opened {
		e.mu.RUnlock()
		return nil
	}
	e.mu.RUnlock()

	var (
		remoteHandle  *RemoteHandle
		backendHandle *RemoteBackendHandle
		extraReaders  []*CachedRangeReaderAt
		assetReaders  = make(map[string]*CachedRangeReaderAt, len(e.Descriptor.Assets))
	)
	cleanup := func() {
		if remoteHandle != nil {
			_ = remoteHandle.Close()
		}
		if backendHandle != nil {
			_ = backendHandle.Close()
		}
		for _, rd := range extraReaders {
			if rd != nil {
				_ = rd.Close()
			}
		}
	}

	// Open TreeDB snapshot when ManifestKey is specified or when no standalone
	// Assets are declared (standard snapshot split).
	hasSnapshot := strings.TrimSpace(e.Descriptor.ManifestKey) != "" || len(e.Descriptor.Assets) == 0
	if hasSnapshot {
		if strings.TrimSpace(e.LocalDir) == "" {
			return fmt.Errorf("objstore: split %q requires localCacheDir to open snapshot metadata", e.Descriptor.SplitID)
		}
		splitOpts := e.openOpts
		splitOpts.ManifestKey = strings.TrimSpace(e.Descriptor.ManifestKey)
		if splitOpts.ManifestKey == "" {
			splitOpts.ManifestKey = DefaultManifestFileName
		}
		if e.openBackend {
			bh, err := OpenRemoteBackend(ctx, e.LocalDir, e.storageBackend, e.splitPrefix, splitOpts)
			if err != nil {
				return fmt.Errorf("objstore: open split %q backend: %w", e.Descriptor.SplitID, err)
			}
			backendHandle = bh
		} else {
			rh, err := OpenRemoteSnapshot(ctx, e.LocalDir, e.storageBackend, e.splitPrefix, splitOpts)
			if err != nil {
				return fmt.Errorf("objstore: open split %q snapshot: %w", e.Descriptor.SplitID, err)
			}
			remoteHandle = rh
		}
	}

	// Open readers for any declared split Assets not already mounted by the snapshot.
	readerOpts := e.baseReaderOptions()
	for _, asset := range e.Descriptor.Assets {
		cleanPath := ""
		if strings.TrimSpace(asset.Path) != "" {
			if p, err := validateSafeRelPath(strings.TrimPrefix(strings.TrimSpace(asset.Path), "/")); err == nil {
				cleanPath = p
			}
		}
		if cleanPath != "" {
			if remoteHandle != nil {
				if existing, ok := remoteHandle.ColumnAssetReader(cleanPath); ok {
					assetReaders[cleanPath] = existing
					assetReaders[asset.ObjectKey] = existing
					continue
				}
			}
			if backendHandle != nil {
				if existing, ok := backendHandle.ColumnAssetReader(cleanPath); ok {
					assetReaders[cleanPath] = existing
					assetReaders[asset.ObjectKey] = existing
					continue
				}
			}
		}
		rd, err := OpenRemoteAssetReader(e.storageBackend, e.splitPrefix, asset, readerOpts)
		if err != nil {
			cleanup()
			return fmt.Errorf("objstore: open split %q asset %q: %w", e.Descriptor.SplitID, asset.ObjectKey, err)
		}
		extraReaders = append(extraReaders, rd)
		if cleanPath != "" {
			assetReaders[cleanPath] = rd
		}
		assetReaders[asset.ObjectKey] = rd
	}

	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		cleanup()
		return os.ErrClosed
	}
	e.handle = remoteHandle
	e.backend = backendHandle
	if e.assetReaders == nil {
		e.assetReaders = assetReaders
	} else {
		for k, v := range assetReaders {
			e.assetReaders[k] = v
		}
	}
	e.extraReaders = append(e.extraReaders, extraReaders...)
	e.opened = true
	e.mu.Unlock()
	return nil
}

// AssetReader returns the CachedRangeReaderAt for a split asset by relative
// path or object key.
func (e *SplitEntry) AssetReader(relPath string) (*CachedRangeReaderAt, bool) {
	if e == nil {
		return nil, false
	}
	trimmed := strings.TrimPrefix(strings.TrimSpace(relPath), "/")
	cleanRel, err := validateSafeRelPath(trimmed)

	e.mu.RLock()
	defer e.mu.RUnlock()
	if err == nil {
		if rd, ok := e.assetReaders[cleanRel]; ok {
			return rd, true
		}
	}
	if rd, ok := e.assetReaders[trimmed]; ok {
		return rd, true
	}
	if e.handle != nil {
		if rd, ok := e.handle.ColumnAssetReader(trimmed); ok {
			return rd, true
		}
	}
	if e.backend != nil {
		if rd, ok := e.backend.ColumnAssetReader(trimmed); ok {
			return rd, true
		}
	}
	return nil, false
}

// OpenAssetReader opens a CachedRangeReaderAt for ref under this split's prefix
// and cache/DisableDataCache configuration, registering it so Stats, ResetStats,
// and Close include it.
func (e *SplitEntry) OpenAssetReader(ref RemoteObjectRef) (*CachedRangeReaderAt, error) {
	if e == nil {
		return nil, errors.New("objstore: SplitEntry is nil")
	}
	e.mu.RLock()
	if e.closed {
		e.mu.RUnlock()
		return nil, os.ErrClosed
	}
	e.mu.RUnlock()

	rd, err := OpenRemoteAssetReader(e.storageBackend, e.splitPrefix, ref, e.baseReaderOptions())
	if err != nil {
		return nil, err
	}

	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		_ = rd.Close()
		return nil, os.ErrClosed
	}
	e.extraReaders = append(e.extraReaders, rd)
	if e.assetReaders == nil {
		e.assetReaders = make(map[string]*CachedRangeReaderAt)
	}
	if cleanRel, relErr := validateSafeRelPath(strings.TrimPrefix(strings.TrimSpace(ref.Path), "/")); relErr == nil {
		if _, exists := e.assetReaders[cleanRel]; !exists {
			e.assetReaders[cleanRel] = rd
		}
	}
	if _, exists := e.assetReaders[ref.ObjectKey]; !exists {
		e.assetReaders[ref.ObjectKey] = rd
	}
	e.mu.Unlock()
	return rd, nil
}

// Stats returns aggregated RangeReaderStats across this split's snapshot handle
// and standalone asset readers.
func (e *SplitEntry) Stats() RangeReaderStats {
	if e == nil {
		return RangeReaderStats{}
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	var total RangeReaderStats
	if e.handle != nil {
		total.Add(e.handle.Stats())
	}
	if e.backend != nil {
		total.Add(e.backend.Stats())
	}
	total.Add(aggregateReaderStats(e.extraReaders))
	return total
}

// ResetStats resets telemetry counters across this split's snapshot handle and
// standalone asset readers.
func (e *SplitEntry) ResetStats() {
	if e == nil {
		return
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.handle != nil {
		e.handle.ResetStats()
	}
	if e.backend != nil {
		e.backend.ResetStats()
	}
	resetReaderStats(e.extraReaders)
}

// Close closes this split's snapshot handle and all standalone asset readers.
func (e *SplitEntry) Close() error {
	if e == nil {
		return nil
	}
	e.mu.Lock()
	e.closed = true
	rh := e.handle
	bh := e.backend
	extra := e.extraReaders
	e.handle = nil
	e.backend = nil
	e.extraReaders = nil
	e.assetReaders = nil
	e.mu.Unlock()

	var err error
	if rh != nil {
		err = errors.Join(err, rh.Close())
	}
	if bh != nil {
		err = errors.Join(err, bh.Close())
	}
	for _, rd := range extra {
		if rd != nil {
			err = errors.Join(err, rd.Close())
		}
	}
	return err
}

// SplitSetHandle coordinates metadata pruning, parallel query fan-out, and
// exact origin S3 telemetry across N immutable splits.
type SplitSetHandle struct {
	Manifest      *SplitSetManifest
	RAMCache      *SharedRangeBlockCache
	DiskCache     *DiskRangeBlockCache
	LocalCacheDir string

	splits    []*SplitEntry
	splitByID map[string]*SplitEntry
}

// OpenSplitSet downloads and verifies <prefix>/splitset.json, initializes
// SplitEntry handles (sharing one RAMCache across splits unless
// DisableDataCache is true), and optionally opens/hydrates all splits in
// parallel across opts.Concurrency workers when opts.OpenSplits is true.
func OpenSplitSet(ctx context.Context, localCacheDir string, backend Backend, prefix string, opts SplitSetOpenOptions) (*SplitSetHandle, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if backend == nil {
		return nil, errors.New("objstore: backend is nil")
	}

	manifestRelKey := strings.TrimSpace(opts.ManifestKey)
	if manifestRelKey == "" {
		manifestRelKey = DefaultSplitSetFileName
	}
	manifestFullKey := joinPrefixKey(prefix, manifestRelKey)
	raw, err := backend.Get(ctx, manifestFullKey)
	if err != nil {
		return nil, fmt.Errorf("objstore: fetch splitset manifest %q: %w", manifestFullKey, err)
	}

	var manifest SplitSetManifest
	if err := json.Unmarshal(raw, &manifest); err != nil {
		return nil, fmt.Errorf("objstore: parse splitset manifest %q: %w", manifestFullKey, err)
	}
	if err := validateSplitSetManifest(&manifest); err != nil {
		return nil, err
	}

	cleanCacheDir := ""
	if strings.TrimSpace(localCacheDir) != "" {
		cleanCacheDir = filepath.Clean(localCacheDir)
	}

	sharedOpenOpts := opts.OpenOptions
	var (
		ramCache  *SharedRangeBlockCache
		diskCache *DiskRangeBlockCache
	)
	if sharedOpenOpts.DisableDataCache {
		sharedOpenOpts.RAMCache = nil
		sharedOpenOpts.DiskCache = nil
	} else {
		ramCache = sharedOpenOpts.RAMCache
		if ramCache == nil {
			ramCache = NewSharedRangeBlockCache(sharedOpenOpts.RAMCacheBytes)
		}
		diskCache = sharedOpenOpts.DiskCache
		sharedOpenOpts.RAMCache = ramCache
		sharedOpenOpts.DiskCache = diskCache
	}

	splits := make([]*SplitEntry, len(manifest.Splits))
	splitByID := make(map[string]*SplitEntry, len(manifest.Splits))
	for i, desc := range manifest.Splits {
		splitLocalDir := ""
		if cleanCacheDir != "" {
			splitLocalDir = filepath.Join(cleanCacheDir, desc.SplitID)
		}
		splitPrefix := joinPrefixKey(prefix, desc.Prefix)
		entry := &SplitEntry{
			Descriptor:     desc,
			LocalDir:       splitLocalDir,
			storageBackend: backend,
			splitPrefix:    splitPrefix,
			openOpts:       sharedOpenOpts,
			openBackend:    opts.OpenBackend,
		}
		splits[i] = entry
		splitByID[desc.SplitID] = entry
	}

	h := &SplitSetHandle{
		Manifest:      &manifest,
		RAMCache:      ramCache,
		DiskCache:     diskCache,
		LocalCacheDir: cleanCacheDir,
		splits:        splits,
		splitByID:     splitByID,
	}

	if opts.OpenSplits && len(splits) > 0 {
		if err := h.ForEachSplitParallel(ctx, splits, opts.Concurrency, func(openCtx context.Context, entry *SplitEntry) error {
			return entry.Open(openCtx)
		}); err != nil {
			_ = h.Close()
			return nil, err
		}
	}

	return h, nil
}

// Splits returns all split entries in manifest order.
func (h *SplitSetHandle) Splits() []*SplitEntry {
	if h == nil {
		return nil
	}
	return slices.Clone(h.splits)
}

// SplitByID returns the split entry matching splitID.
func (h *SplitSetHandle) SplitByID(splitID string) (*SplitEntry, bool) {
	if h == nil {
		return nil, false
	}
	e, ok := h.splitByID[splitID]
	return e, ok
}

// PruneSplits returns the subset of splits in manifest order that satisfy
// filter's timestamp-overlap, service-membership, and custom-metadata predicates.
func (h *SplitSetHandle) PruneSplits(filter SplitFilter) []*SplitEntry {
	if h == nil || len(h.splits) == 0 {
		return nil
	}
	checkMinTS := filter.HasMinTimestamp || filter.MinTimestamp != 0
	checkMaxTS := filter.HasMaxTimestamp || filter.MaxTimestamp != 0

	var serviceSet map[string]struct{}
	if len(filter.Services) > 0 {
		serviceSet = make(map[string]struct{}, len(filter.Services))
		for _, svc := range filter.Services {
			serviceSet[svc] = struct{}{}
		}
	}

	matched := make([]*SplitEntry, 0, len(h.splits))
	for _, entry := range h.splits {
		d := entry.Descriptor
		if checkMinTS && d.MaxTimestamp < filter.MinTimestamp {
			continue
		}
		if checkMaxTS && d.MinTimestamp > filter.MaxTimestamp {
			continue
		}
		if len(serviceSet) > 0 {
			if len(d.Services) == 0 {
				if d.RowCount == 0 {
					continue
				}
			} else {
				found := false
				for _, svc := range d.Services {
					if _, ok := serviceSet[svc]; ok {
						found = true
						break
					}
				}
				if !found {
					continue
				}
			}
		}
		if len(filter.CustomMeta) > 0 {
			ok := true
			for k, want := range filter.CustomMeta {
				if got, exists := d.CustomMeta[k]; !exists || got != want {
					ok = false
					break
				}
			}
			if !ok {
				continue
			}
		}
		matched = append(matched, entry)
	}
	return matched
}

// ForEachSplitParallel executes fn concurrently across splits using up to
// concurrency worker goroutines (defaulting to runtime.GOMAXPROCS(0) when <= 0).
// If any invocation returns a non-nil error, the worker context is cancelled
// and the first error is returned after all active workers exit.
func (h *SplitSetHandle) ForEachSplitParallel(ctx context.Context, splits []*SplitEntry, concurrency int, fn func(context.Context, *SplitEntry) error) error {
	return ForEachSplitParallel(ctx, splits, concurrency, fn)
}

// ForEachSplitParallel executes fn concurrently across splits using up to
// concurrency worker goroutines (defaulting to runtime.GOMAXPROCS(0) when <= 0).
func ForEachSplitParallel(ctx context.Context, splits []*SplitEntry, concurrency int, fn func(context.Context, *SplitEntry) error) error {
	if len(splits) == 0 {
		return nil
	}
	if fn == nil {
		return errors.New("objstore: ForEachSplitParallel fn is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if concurrency <= 0 {
		concurrency = runtime.GOMAXPROCS(0)
	}
	if concurrency < 1 {
		concurrency = 1
	}
	if concurrency > len(splits) {
		concurrency = len(splits)
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		nextIdx  atomic.Int64
		errOnce  sync.Once
		firstErr error
		wg       sync.WaitGroup
	)

	for w := 0; w < concurrency; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				if runCtx.Err() != nil {
					return
				}
				idx := int(nextIdx.Add(1) - 1)
				if idx >= len(splits) {
					return
				}
				if err := fn(runCtx, splits[idx]); err != nil {
					errOnce.Do(func() {
						firstErr = err
						cancel()
					})
					return
				}
			}
		}()
	}

	wg.Wait()
	if firstErr != nil {
		return firstErr
	}
	return ctx.Err()
}

// Stats returns aggregated RangeReaderStats across all splits and assets in
// this SplitSetHandle.
func (h *SplitSetHandle) Stats() RangeReaderStats {
	if h == nil {
		return RangeReaderStats{}
	}
	var total RangeReaderStats
	for _, entry := range h.splits {
		total.Add(entry.Stats())
	}
	return total
}

// ResetStats resets telemetry counters across all splits and assets in this
// SplitSetHandle.
func (h *SplitSetHandle) ResetStats() {
	if h == nil {
		return
	}
	for _, entry := range h.splits {
		entry.ResetStats()
	}
}

// Close closes all opened splits and asset readers in this SplitSetHandle.
func (h *SplitSetHandle) Close() error {
	if h == nil {
		return nil
	}
	var err error
	for _, entry := range h.splits {
		if entry != nil {
			err = errors.Join(err, entry.Close())
		}
	}
	return err
}
