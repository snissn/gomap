package objstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
)

const defaultMirrorConcurrency = 8

// MirrorOptions configures MirrorSnapshot.
type MirrorOptions struct {
	// ManifestKey overrides the source manifest key relative to prefix
	// (defaults to "manifest.json").
	ManifestKey string
	// Concurrency bounds parallel object copies from src to dst.
	// Defaults to 8 when <= 0.
	Concurrency int
	// VerifyDestination, when true, reads and verifies SHA-256 of existing
	// destination objects before skipping them, and confirms Stat size after
	// every upload.
	VerifyDestination bool
}

// MirrorStats summarizes objects and bytes processed by MirrorSnapshot.
type MirrorStats struct {
	SnapshotID     string
	ObjectsCopied  int
	ObjectsSkipped int
	BytesCopied    int64
	LogicalBytes   int64
}

type mirrorObjectItem struct {
	relKey         string
	fullKey        string
	expectedBytes  int64
	expectedSHA256 string
	contentType    string
}

// MirrorSnapshot copies a validated snapshot and all immutable content-addressed
// objects referenced by its manifest (RemoteSegments, RemoteColumnAssets, and
// MetaFile) from src to dst under prefix. Objects already present on dst with a
// matching byte size (and matching SHA-256 when opts.VerifyDestination is true)
// are skipped. Downloaded bytes are verified against their expected byte length
// and SHA-256 before writing to dst. The immutable versioned manifest
// (snapshots/<snapshot_id>/manifest.json) and moving pointer manifest
// (manifest.json) are published on dst only after every referenced object and
// metadata archive are durably present on dst.
func MirrorSnapshot(ctx context.Context, src, dst Backend, prefix string, opts MirrorOptions) (*SnapshotManifest, MirrorStats, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, MirrorStats{}, err
	}
	if src == nil {
		return nil, MirrorStats{}, errors.New("objstore: source backend is nil")
	}
	if dst == nil {
		return nil, MirrorStats{}, errors.New("objstore: destination backend is nil")
	}

	manifestRelKey := strings.TrimSpace(opts.ManifestKey)
	if manifestRelKey == "" {
		manifestRelKey = DefaultManifestFileName
	}
	srcManifestKey := joinPrefixKey(prefix, manifestRelKey)
	manifestRaw, err := src.Get(ctx, srcManifestKey)
	if err != nil {
		return nil, MirrorStats{}, fmt.Errorf("objstore: mirror fetch source manifest %q: %w", srcManifestKey, err)
	}

	var manifest SnapshotManifest
	if err := json.Unmarshal(manifestRaw, &manifest); err != nil {
		return nil, MirrorStats{}, fmt.Errorf("objstore: mirror parse source manifest %q: %w", srcManifestKey, err)
	}
	if err := validateManifest(&manifest); err != nil {
		return nil, MirrorStats{}, err
	}

	stats := MirrorStats{
		SnapshotID: manifest.SnapshotID,
	}

	items := make([]mirrorObjectItem, 0, len(manifest.RemoteSegments)+len(manifest.RemoteColumnAssets)+1)
	seen := make(map[string]mirrorObjectItem, len(manifest.RemoteSegments)+len(manifest.RemoteColumnAssets)+1)

	addItem := func(relKey string, expectedBytes int64, expectedSHA256, contentType string) error {
		fullKey := joinPrefixKey(prefix, relKey)
		normSHA := strings.ToLower(strings.TrimSpace(expectedSHA256))
		if prev, dup := seen[fullKey]; dup {
			if prev.expectedBytes != expectedBytes || prev.expectedSHA256 != normSHA {
				return fmt.Errorf("objstore: conflicting manifest metadata for object %q", fullKey)
			}
			return nil
		}
		item := mirrorObjectItem{
			relKey:         relKey,
			fullKey:        fullKey,
			expectedBytes:  expectedBytes,
			expectedSHA256: normSHA,
			contentType:    contentType,
		}
		seen[fullKey] = item
		items = append(items, item)
		stats.LogicalBytes += expectedBytes
		return nil
	}

	for _, seg := range manifest.RemoteSegments {
		if err := addItem(seg.ObjectKey, seg.Bytes, seg.SHA256, "application/octet-stream"); err != nil {
			return nil, stats, err
		}
	}
	for _, asset := range manifest.RemoteColumnAssets {
		if err := addItem(asset.ObjectKey, asset.Bytes, asset.SHA256, "application/octet-stream"); err != nil {
			return nil, stats, err
		}
	}
	if err := addItem(manifest.MetaFile, manifest.MetaBytes, manifest.MetaSHA256, "application/zstd"); err != nil {
		return nil, stats, err
	}

	concurrency := opts.Concurrency
	if concurrency <= 0 {
		concurrency = defaultMirrorConcurrency
	}
	if concurrency > len(items) && len(items) > 0 {
		concurrency = len(items)
	}

	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		mu       sync.Mutex
		firstErr error
		dstETags = make(map[string]string, len(items))
	)
	setErr := func(err error) {
		mu.Lock()
		if firstErr == nil {
			firstErr = err
			cancel()
		}
		mu.Unlock()
	}

	jobs := make(chan mirrorObjectItem, len(items))
	for _, it := range items {
		jobs <- it
	}
	close(jobs)

	var wg sync.WaitGroup
	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for item := range jobs {
				if err := workCtx.Err(); err != nil {
					setErr(err)
					return
				}

				needCopy := true
				var dstETag string

				meta, statErr := dst.Stat(workCtx, item.fullKey)
				if statErr == nil && meta.Size == item.expectedBytes {
					needCopy = false
					dstETag = meta.ETag
					if opts.VerifyDestination {
						dstData, getErr := dst.Get(workCtx, item.fullKey)
						if getErr != nil {
							if errors.Is(getErr, ErrNotFound) {
								needCopy = true
								dstETag = ""
							} else {
								setErr(fmt.Errorf("objstore: mirror verify dst %q: %w", item.fullKey, getErr))
								return
							}
						} else if int64(len(dstData)) != item.expectedBytes || sha256HexBytes(dstData) != item.expectedSHA256 {
							needCopy = true
							dstETag = ""
						}
					}
				} else if statErr != nil && !errors.Is(statErr, ErrNotFound) {
					setErr(fmt.Errorf("objstore: mirror stat dst %q: %w", item.fullKey, statErr))
					return
				}

				if !needCopy {
					mu.Lock()
					stats.ObjectsSkipped++
					dstETags[item.fullKey] = dstETag
					mu.Unlock()
					continue
				}

				data, err := src.Get(workCtx, item.fullKey)
				if err != nil {
					setErr(fmt.Errorf("objstore: mirror fetch src %q: %w", item.fullKey, err))
					return
				}
				if int64(len(data)) != item.expectedBytes {
					setErr(fmt.Errorf("objstore: mirror size mismatch for %q: got %d want %d", item.fullKey, len(data), item.expectedBytes))
					return
				}
				gotSHA := sha256HexBytes(data)
				if gotSHA != item.expectedSHA256 {
					setErr(fmt.Errorf("objstore: mirror sha256 mismatch for %q: got %s want %s", item.fullKey, gotSHA, item.expectedSHA256))
					return
				}

				if err := dst.Put(workCtx, item.fullKey, data, item.contentType); err != nil {
					setErr(fmt.Errorf("objstore: mirror put dst %q: %w", item.fullKey, err))
					return
				}
				if postMeta, postErr := dst.Stat(workCtx, item.fullKey); postErr == nil {
					if opts.VerifyDestination && postMeta.Size != item.expectedBytes {
						setErr(fmt.Errorf("objstore: mirror post-put dst size mismatch for %q: got %d want %d", item.fullKey, postMeta.Size, item.expectedBytes))
						return
					}
					dstETag = postMeta.ETag
				} else if opts.VerifyDestination {
					setErr(fmt.Errorf("objstore: mirror post-put stat dst %q: %w", item.fullKey, postErr))
					return
				}

				mu.Lock()
				stats.ObjectsCopied++
				stats.BytesCopied += int64(len(data))
				dstETags[item.fullKey] = dstETag
				mu.Unlock()
			}
		}()
	}
	wg.Wait()

	if firstErr != nil {
		return nil, stats, firstErr
	}

	// Build destination manifest with destination-side ETags so Range GET ETag
	// pinning against dst matches dst's own ETag values.
	dstManifest := manifest
	if len(manifest.RemoteSegments) > 0 {
		dstManifest.RemoteSegments = make([]RemoteObjectRef, len(manifest.RemoteSegments))
		for i, seg := range manifest.RemoteSegments {
			seg.ETag = dstETags[joinPrefixKey(prefix, seg.ObjectKey)]
			dstManifest.RemoteSegments[i] = seg
		}
	}
	if len(manifest.RemoteColumnAssets) > 0 {
		dstManifest.RemoteColumnAssets = make([]RemoteObjectRef, len(manifest.RemoteColumnAssets))
		for i, asset := range manifest.RemoteColumnAssets {
			asset.ETag = dstETags[joinPrefixKey(prefix, asset.ObjectKey)]
			dstManifest.RemoteColumnAssets[i] = asset
		}
	}

	manifestJSON, err := json.MarshalIndent(&dstManifest, "", "  ")
	if err != nil {
		return nil, stats, fmt.Errorf("objstore: mirror marshal manifest: %w", err)
	}
	manifestJSON = append(manifestJSON, '\n')

	// Atomic cutover: publish versioned snapshot manifest BEFORE moving pointer manifest.json.
	versionedKey := joinPrefixKey(prefix, "snapshots", dstManifest.SnapshotID, DefaultManifestFileName)
	if err := dst.Put(ctx, versionedKey, manifestJSON, "application/json"); err != nil {
		return nil, stats, fmt.Errorf("objstore: mirror upload versioned manifest %q: %w", versionedKey, err)
	}
	pointerKey := joinPrefixKey(prefix, DefaultManifestFileName)
	if err := dst.Put(ctx, pointerKey, manifestJSON, "application/json"); err != nil {
		return nil, stats, fmt.Errorf("objstore: mirror upload pointer manifest %q: %w", pointerKey, err)
	}
	return &dstManifest, stats, nil
}
