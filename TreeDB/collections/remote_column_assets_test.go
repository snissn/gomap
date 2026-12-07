package collections

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/remotecolumn"
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
)

type countingRemoteColumnReader struct {
	data          []byte
	reads         atomic.Int64
	bytes         atomic.Int64
	prefetchCalls atomic.Int64
	prefetchBytes atomic.Int64
	closed        atomic.Int64
}

func (r *countingRemoteColumnReader) PrefetchRange(_ context.Context, offset, length int64) error {
	if offset < 0 || length < 0 {
		return os.ErrInvalid
	}
	r.prefetchCalls.Add(1)
	r.prefetchBytes.Add(length)
	return nil
}

func (r *countingRemoteColumnReader) ReadAt(p []byte, off int64) (int, error) {
	r.reads.Add(1)
	if off < 0 {
		return 0, os.ErrInvalid
	}
	if off >= int64(len(r.data)) {
		return 0, io.EOF
	}
	n := copy(p, r.data[off:])
	r.bytes.Add(int64(n))
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (r *countingRemoteColumnReader) Close() error {
	r.closed.Add(1)
	return nil
}

func TestReadOnlyRemoteColumnAssetsVectorSearch(t *testing.T) {
	const (
		docs = 64
		dims = 16
	)
	d, col, def := openColumnHNSWSearchPackRebuildBenchCollection2313(t, docs, dims, columnHNSWSearchPackRebuildBenchParams2313{
		m:              8,
		efConstruction: 32,
		efSearch:       32,
	})
	srcDir := d.Dir()

	if _, err := col.RebuildVectorIndex(def.Name); err != nil {
		_ = d.Close()
		t.Fatalf("RebuildVectorIndex: %v", err)
	}
	queryVec := vectorBenchmarkEmbedding(10, dims)
	baseline, err := col.SearchVectorIndex(VectorIndexSearchOptions{
		IndexName: def.Name,
		Query:     queryVec,
		TopK:      5,
	})
	if err != nil {
		_ = d.Close()
		t.Fatalf("baseline SearchVectorIndex: %v", err)
	}
	if len(baseline.Results) == 0 {
		_ = d.Close()
		t.Fatalf("expected non-empty baseline vector search results")
	}
	if err := d.Close(); err != nil {
		t.Fatalf("close source db: %v", err)
	}

	// Copy the DB directory into a fresh directory while omitting every file
	// under column_assets/ and every .log segment under value_vlog/ / leaf_vlog/,
	// serving them exclusively via io.ReaderAt.
	dstDir := t.TempDir()
	var (
		remoteColAssets  []backenddb.RemoteColumnAsset
		remoteColReaders []*countingRemoteColumnReader
		remoteVLogSegs   []backenddb.RemoteValueLogSegment
		remotePaths      []string
	)
	if err := filepath.WalkDir(srcDir, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(srcDir, path)
		if err != nil {
			return err
		}
		if rel == "." {
			return nil
		}
		slashRel := filepath.ToSlash(rel)
		if entry.IsDir() {
			if slashRel == "column_assets" || strings.HasPrefix(slashRel, "column_assets/") {
				return nil
			}
			return os.MkdirAll(filepath.Join(dstDir, rel), 0o755)
		}
		if strings.HasPrefix(slashRel, "column_assets/") {
			raw, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			reader := &countingRemoteColumnReader{data: raw}
			remoteColReaders = append(remoteColReaders, reader)
			remoteColAssets = append(remoteColAssets, backenddb.RemoteColumnAsset{
				Path:   slashRel,
				Size:   int64(len(raw)),
				Reader: reader,
				Closer: reader,
			})
			remotePaths = append(remotePaths, slashRel)
			return nil
		}
		if (strings.HasPrefix(slashRel, "value_vlog/") || strings.HasPrefix(slashRel, "leaf_vlog/")) && strings.HasSuffix(slashRel, ".log") {
			raw, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			reader := &countingRemoteColumnReader{data: raw}
			remoteVLogSegs = append(remoteVLogSegs, backenddb.RemoteValueLogSegment{
				Path:   slashRel,
				Size:   int64(len(raw)),
				Reader: reader,
				Closer: reader,
			})
			remotePaths = append(remotePaths, slashRel)
			return nil
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(dstDir, rel), raw, 0o600)
	}); err != nil {
		t.Fatalf("copy db without column_assets/vlog: %v", err)
	}
	if len(remoteColAssets) == 0 {
		t.Fatalf("expected at least one column_assets/ file in source DB")
	}
	if _, err := os.Stat(filepath.Join(dstDir, "column_assets")); !os.IsNotExist(err) {
		t.Fatalf("expected column_assets/ to be absent on disk in dstDir, got err=%v", err)
	}

	remotePathSet := make(map[string]struct{}, len(remotePaths))
	for _, p := range remotePaths {
		remotePathSet[p] = struct{}{}
	}
	if err := backenddb.RebindDurableRootSnapshotLayoutWithRemotePathsV1(context.Background(), dstDir, "", remotePathSet); err != nil {
		if !rootpublication.StableRelativeNamespaceSupported() && errors.Is(err, rootpublication.ErrNamespacePersistenceUnsupported) {
			t.Skipf("durable-root snapshot rebind requires durable rename and removal namespaces: %v", err)
		}
		t.Fatalf("RebindDurableRootSnapshotLayoutWithRemotePathsV1: %v", err)
	}

	// Verify RW open rejects RemoteColumnAssets.
	if rwDB, err := backenddb.Open(backenddb.Options{
		Dir:                dstDir,
		ReadOnly:           false,
		RemoteColumnAssets: remoteColAssets,
	}); err == nil {
		_ = rwDB.Close()
		t.Fatalf("expected non-ReadOnly Open with RemoteColumnAssets to fail")
	}

	// Open ReadOnly with RemoteColumnAssets + RemoteSegments and zero local
	// column_assets/ files.
	roDB, err := backenddb.Open(backenddb.Options{
		Dir:                dstDir,
		ReadOnly:           true,
		RemoteColumnAssets: remoteColAssets,
		ValueLog: backenddb.ValueLogOptions{
			RemoteSegments: remoteVLogSegs,
		},
	})
	if err != nil {
		t.Fatalf("ReadOnly Open with RemoteColumnAssets: %v", err)
	}
	roMgr := NewCollectionManager(roDB)
	roCol, err := roMgr.OpenCollection("docs")
	if err != nil {
		_ = roDB.Close()
		t.Fatalf("OpenCollection: %v", err)
	}
	got, err := roCol.SearchVectorIndex(VectorIndexSearchOptions{
		IndexName: def.Name,
		Query:     queryVec,
		TopK:      5,
	})
	if err != nil {
		_ = roDB.Close()
		t.Fatalf("remote SearchVectorIndex: %v", err)
	}
	if len(got.Results) != len(baseline.Results) {
		_ = roDB.Close()
		t.Fatalf("remote SearchVectorIndex len=%d, want %d", len(got.Results), len(baseline.Results))
	}
	for i := range baseline.Results {
		if !bytes.Equal(got.Results[i].ID, baseline.Results[i].ID) {
			_ = roDB.Close()
			t.Fatalf("result[%d] ID=%q, want %q", i, got.Results[i].ID, baseline.Results[i].ID)
		}
	}

	var (
		totalColReads    int64
		totalColPrefetch int64
	)
	for _, r := range remoteColReaders {
		totalColReads += r.reads.Load()
		totalColPrefetch += r.prefetchCalls.Load()
	}
	if totalColReads == 0 {
		_ = roDB.Close()
		t.Fatalf("expected remote column asset readers to serve at least one ReadAt call")
	}
	if totalColPrefetch == 0 {
		_ = roDB.Close()
		t.Fatalf("expected cold remote column_graph HNSW search pack open to invoke PrefetchRange")
	}

	doc, err := roCol.Get([]byte("doc-000010"))
	if err != nil {
		_ = roDB.Close()
		t.Fatalf("roCol.Get(doc-000010): %v", err)
	}
	if !bytes.Contains(doc, []byte(`"doc-000010"`)) {
		_ = roDB.Close()
		t.Fatalf("unexpected doc payload: %s", doc)
	}

	if err := roDB.Close(); err != nil {
		t.Fatalf("close roDB: %v", err)
	}
	for i, r := range remoteColReaders {
		if r.closed.Load() != 1 {
			t.Fatalf("remote column reader[%d] closed=%d, want 1", i, r.closed.Load())
		}
		absPath := filepath.Clean(filepath.Join(dstDir, filepath.FromSlash(remoteColAssets[i].Path)))
		if _, _, ok := remotecolumn.Lookup(absPath); ok {
			t.Fatalf("expected remotecolumn entry %q to be unregistered after Close", absPath)
		}
	}
}

func TestHybridRemoteReadWriteColumnAssetsAndVectorSearch(t *testing.T) {
	const (
		coldDocs = 64
		hotDocs  = 16
		dims     = 16
	)
	d, col, def := openColumnHNSWSearchPackRebuildBenchCollection2313(t, coldDocs, dims, columnHNSWSearchPackRebuildBenchParams2313{
		m:              8,
		efConstruction: 32,
		efSearch:       32,
	})
	srcDir := d.Dir()

	if _, err := col.RebuildVectorIndex(def.Name); err != nil {
		_ = d.Close()
		t.Fatalf("RebuildVectorIndex: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("close source db: %v", err)
	}

	// Copy the DB directory without column_assets/ files or value_vlog/leaf_vlog .log files.
	type capturedBlob struct {
		path string
		raw  []byte
	}
	dstDir := t.TempDir()
	var (
		capturedCol  []capturedBlob
		capturedVLog []capturedBlob
		remotePaths  = make(map[string]struct{})
	)
	maxRemoteTCAFileID := uint32(0)
	if err := filepath.WalkDir(srcDir, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(srcDir, path)
		if err != nil {
			return err
		}
		if rel == "." {
			return nil
		}
		slashRel := filepath.ToSlash(rel)
		if entry.IsDir() {
			if slashRel == "wal" {
				return filepath.SkipDir
			}
			if slashRel == "column_assets" || strings.HasPrefix(slashRel, "column_assets/") {
				return nil
			}
			return os.MkdirAll(filepath.Join(dstDir, rel), 0o755)
		}
		base := filepath.Base(slashRel)
		if base == "LOCK" || base == "INIT.LOCK" || strings.HasSuffix(base, ".tmp") {
			return nil
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if strings.HasPrefix(slashRel, "column_assets/") {
			capturedCol = append(capturedCol, capturedBlob{path: slashRel, raw: raw})
			remotePaths[slashRel] = struct{}{}
			if fid, ok := columnAssetReachabilitySegmentFileID(base); ok && fid < columnAssetDirectViewSegmentFileIDBase && fid > maxRemoteTCAFileID {
				maxRemoteTCAFileID = fid
			}
			return nil
		}
		if (strings.HasPrefix(slashRel, "value_vlog/") || strings.HasPrefix(slashRel, "leaf_vlog/")) && strings.HasSuffix(slashRel, ".log") {
			capturedVLog = append(capturedVLog, capturedBlob{path: slashRel, raw: raw})
			remotePaths[slashRel] = struct{}{}
			return nil
		}
		return os.WriteFile(filepath.Join(dstDir, rel), raw, 0o600)
	}); err != nil {
		t.Fatalf("copy db without column_assets/vlog: %v", err)
	}
	if len(capturedCol) == 0 {
		t.Fatalf("expected at least one remote column_assets/ file")
	}
	if err := backenddb.RebindDurableRootSnapshotLayoutWithRemotePathsV1(context.Background(), dstDir, "", remotePaths); err != nil {
		if !rootpublication.StableRelativeNamespaceSupported() && errors.Is(err, rootpublication.ErrNamespacePersistenceUnsupported) {
			t.Skipf("durable-root snapshot rebind requires durable rename and removal namespaces: %v", err)
		}
		t.Fatalf("RebindDurableRootSnapshotLayoutWithRemotePathsV1: %v", err)
	}

	makeRemoteAssets := func() ([]backenddb.RemoteColumnAsset, []*countingRemoteColumnReader, []backenddb.RemoteValueLogSegment) {
		colAssets := make([]backenddb.RemoteColumnAsset, 0, len(capturedCol))
		colReaders := make([]*countingRemoteColumnReader, 0, len(capturedCol))
		for _, c := range capturedCol {
			r := &countingRemoteColumnReader{data: c.raw}
			colReaders = append(colReaders, r)
			colAssets = append(colAssets, backenddb.RemoteColumnAsset{
				Path:   c.path,
				Size:   int64(len(c.raw)),
				Reader: r,
				Closer: r,
			})
		}
		vlogSegs := make([]backenddb.RemoteValueLogSegment, 0, len(capturedVLog))
		for _, v := range capturedVLog {
			r := &countingRemoteColumnReader{data: v.raw}
			vlogSegs = append(vlogSegs, backenddb.RemoteValueLogSegment{
				Path:   v.path,
				Size:   int64(len(v.raw)),
				Reader: r,
				Closer: r,
			})
		}
		return colAssets, colReaders, vlogSegs
	}

	// 1. Default fail-closed when AllowHybridRemoteReadWrite == false.
	{
		colAssets, _, vlogSegs := makeRemoteAssets()
		if badDB, err := backenddb.Open(backenddb.Options{
			Dir:                dstDir,
			ReadOnly:           false,
			RemoteColumnAssets: colAssets,
			ValueLog: backenddb.ValueLogOptions{
				RemoteSegments: vlogSegs,
			},
		}); err == nil {
			_ = badDB.Close()
			t.Fatalf("expected RW Open with AllowHybridRemoteReadWrite=false to fail closed")
		}
	}

	// 2. Hybrid RW open with AllowHybridRemoteReadWrite == true.
	colAssets1, colReaders1, vlogSegs1 := makeRemoteAssets()
	rwDB, err := backenddb.Open(backenddb.Options{
		Dir:                dstDir,
		ReadOnly:           false,
		RemoteColumnAssets: colAssets1,
		ValueLog: backenddb.ValueLogOptions{
			RemoteSegments:             vlogSegs1,
			AllowHybridRemoteReadWrite: true,
		},
	})
	if err != nil {
		t.Fatalf("Hybrid RW Open with RemoteColumnAssets: %v", err)
	}
	rwMgr := NewCollectionManager(rwDB)
	rwCol, err := rwMgr.OpenCollection("docs")
	if err != nil {
		_ = rwDB.Close()
		t.Fatalf("OpenCollection: %v", err)
	}

	// Insert new hot documents + vectors locally.
	hotIDs := make([][]byte, 0, hotDocs)
	hotPayloads := make([][]byte, 0, hotDocs)
	for i := 0; i < hotDocs; i++ {
		idx := coldDocs + i
		docID := fmt.Sprintf("doc-%06d", idx)
		raw, err := json.Marshal(map[string]any{
			"time_us":   int64(idx + 1),
			"kind":      "vector",
			"did":       docID,
			"embedding": vectorBenchmarkEmbedding(idx, dims),
		})
		if err != nil {
			_ = rwDB.Close()
			t.Fatalf("json.Marshal hot doc %q: %v", docID, err)
		}
		hotIDs = append(hotIDs, []byte(docID))
		hotPayloads = append(hotPayloads, raw)
	}
	if _, err := rwCol.InsertBatch(hotIDs, hotPayloads); err != nil {
		_ = rwDB.Close()
		t.Fatalf("InsertBatch hot docs: %v", err)
	}

	// Verify local .tca segment IDs allocated strictly above maxRemoteTCAFileID.
	var localTCACount int
	if err := filepath.WalkDir(filepath.Join(dstDir, "column_assets"), func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			if os.IsNotExist(walkErr) {
				return nil
			}
			return walkErr
		}
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".tca") {
			return nil
		}
		if fid, ok := columnAssetReachabilitySegmentFileID(entry.Name()); ok && fid < columnAssetDirectViewSegmentFileIDBase {
			localTCACount++
			if fid <= maxRemoteTCAFileID {
				t.Fatalf("local .tca segment %s (file_id=%d) did not start strictly above remote floor %d", path, fid, maxRemoteTCAFileID)
			}
		}
		return nil
	}); err != nil {
		_ = rwDB.Close()
		t.Fatalf("walk local column_assets: %v", err)
	}
	if localTCACount == 0 {
		_ = rwDB.Close()
		t.Fatalf("expected at least one newly created local .tca segment after hot InsertBatch")
	}

	// Verify Get across both cold remote and hot local documents.
	for _, id := range []string{"doc-000010", fmt.Sprintf("doc-%06d", coldDocs+5)} {
		doc, err := rwCol.Get([]byte(id))
		if err != nil {
			_ = rwDB.Close()
			t.Fatalf("Get(%s): %v", id, err)
		}
		if !bytes.Contains(doc, []byte(id)) {
			_ = rwDB.Close()
			t.Fatalf("Get(%s) payload mismatch: %s", id, doc)
		}
	}

	// Verify vector search hits both cold remote and hot local vectors after rebuild.
	if _, err := rwCol.RebuildVectorIndex(def.Name); err != nil {
		_ = rwDB.Close()
		t.Fatalf("RebuildVectorIndex hybrid: %v", err)
	}
	coldRes, err := rwCol.SearchVectorIndex(VectorIndexSearchOptions{
		IndexName: def.Name,
		Query:     vectorBenchmarkEmbedding(10, dims),
		TopK:      5,
	})
	if err != nil {
		_ = rwDB.Close()
		t.Fatalf("SearchVectorIndex cold query: %v", err)
	}
	if len(coldRes.Results) == 0 || !bytes.Equal(coldRes.Results[0].ID, []byte("doc-000010")) {
		_ = rwDB.Close()
		t.Fatalf("expected cold vector hit doc-000010, got %+v", coldRes.Results)
	}
	hotTargetID := fmt.Sprintf("doc-%06d", coldDocs+5)
	hotRes, err := rwCol.SearchVectorIndex(VectorIndexSearchOptions{
		IndexName: def.Name,
		Query:     vectorBenchmarkEmbedding(coldDocs+5, dims),
		TopK:      5,
	})
	if err != nil {
		_ = rwDB.Close()
		t.Fatalf("SearchVectorIndex hot query: %v", err)
	}
	if len(hotRes.Results) == 0 || !bytes.Equal(hotRes.Results[0].ID, []byte(hotTargetID)) {
		_ = rwDB.Close()
		t.Fatalf("expected hot vector hit %s, got %+v", hotTargetID, hotRes.Results)
	}

	// Run ColumnAssetGC & CompactStorage: must skip remote .tca segments and never delete or close them.
	ctx := context.Background()
	gcStats, err := rwCol.ColumnAssetGC(ctx, ColumnAssetGCOptions{})
	if err != nil {
		_ = rwDB.Close()
		t.Fatalf("ColumnAssetGC: %v", err)
	}
	if gcStats.Plan.Segments.Missing != 0 {
		_ = rwDB.Close()
		t.Fatalf("expected 0 missing segments in ColumnAssetGC plan, got %+v", gcStats.Plan.Segments)
	}
	if _, err := rwCol.CompactStorage(ctx, CompactStorageOptions{}); err != nil {
		_ = rwDB.Close()
		t.Fatalf("CompactStorage: %v", err)
	}
	for i, r := range colReaders1 {
		if r.closed.Load() != 0 {
			_ = rwDB.Close()
			t.Fatalf("remote column reader[%d] closed prematurely during maintenance", i)
		}
	}

	if err := rwDB.Close(); err != nil {
		t.Fatalf("Close hybrid RW #1: %v", err)
	}
	for i, r := range colReaders1 {
		if r.closed.Load() != 1 {
			t.Fatalf("remote column reader[%d] closed=%d after Close #1, want 1", i, r.closed.Load())
		}
		absPath := filepath.Clean(filepath.Join(dstDir, filepath.FromSlash(colAssets1[i].Path)))
		if _, _, ok := remotecolumn.Lookup(absPath); ok {
			t.Fatalf("expected remotecolumn entry %q unregistered after Close #1", absPath)
		}
	}

	// 3. Reopen cleanly in hybrid RW mode and verify both cold and hot data survive.
	colAssets2, colReaders2, vlogSegs2 := makeRemoteAssets()
	rwDB2, err := backenddb.Open(backenddb.Options{
		Dir:                dstDir,
		ReadOnly:           false,
		RemoteColumnAssets: colAssets2,
		ValueLog: backenddb.ValueLogOptions{
			RemoteSegments:             vlogSegs2,
			AllowHybridRemoteReadWrite: true,
		},
	})
	if err != nil {
		t.Fatalf("Hybrid RW Reopen #2: %v", err)
	}
	rwMgr2 := NewCollectionManager(rwDB2)
	rwCol2, err := rwMgr2.OpenCollection("docs")
	if err != nil {
		_ = rwDB2.Close()
		t.Fatalf("OpenCollection #2: %v", err)
	}
	for _, id := range []string{"doc-000010", hotTargetID} {
		doc, err := rwCol2.Get([]byte(id))
		if err != nil {
			_ = rwDB2.Close()
			t.Fatalf("reopen Get(%s): %v", id, err)
		}
		if !bytes.Contains(doc, []byte(id)) {
			_ = rwDB2.Close()
			t.Fatalf("reopen Get(%s) payload mismatch: %s", id, doc)
		}
	}
	hotRes2, err := rwCol2.SearchVectorIndex(VectorIndexSearchOptions{
		IndexName: def.Name,
		Query:     vectorBenchmarkEmbedding(coldDocs+5, dims),
		TopK:      5,
	})
	if err != nil {
		_ = rwDB2.Close()
		t.Fatalf("reopen SearchVectorIndex: %v", err)
	}
	if len(hotRes2.Results) == 0 || !bytes.Equal(hotRes2.Results[0].ID, []byte(hotTargetID)) {
		_ = rwDB2.Close()
		t.Fatalf("reopen expected hot vector hit %s, got %+v", hotTargetID, hotRes2.Results)
	}
	if err := rwDB2.Close(); err != nil {
		t.Fatalf("Close hybrid RW #2: %v", err)
	}
	for i, r := range colReaders2 {
		if r.closed.Load() != 1 {
			t.Fatalf("remote column reader[%d] closed=%d after Close #2, want 1", i, r.closed.Load())
		}
	}
}

func TestHybridRemoteColumnAssets_LocalShadowAndCachedAllocatorFloor(t *testing.T) {
	// Part 1: Warm the per-directory allocator cache, then mount its next FileID
	// remotely in the same process; nextColumnAssetSegmentFileIDCached must
	// revalidate against remotecolumn.Lookup and advance past it without collision.
	t.Run("cached-allocator-revalidates-against-newly-mounted-remote-id", func(t *testing.T) {
		rootDir := t.TempDir()
		ns, err := columnAssetManagerNamespaceForRoot(rootDir, "docs/column-assets")
		if err != nil {
			t.Fatalf("columnAssetManagerNamespaceForRoot: %v", err)
		}
		if err := ensureColumnAssetManagerNamespace(ns); err != nil {
			t.Fatalf("ensureColumnAssetManagerNamespace: %v", err)
		}
		cleanSegDir := filepath.Clean(ns.SegmentDir)
		cache := &columnAssetSegmentAllocationCache{}

		firstID, err := nextColumnAssetSegmentFileIDCached(ns, cleanSegDir, cache)
		if err != nil {
			t.Fatalf("initial nextColumnAssetSegmentFileIDCached: %v", err)
		}
		advanceColumnAssetSegmentFileIDCache(cleanSegDir, cache, firstID)
		cachedNextID := cache.nextFileID
		if cachedNextID <= firstID {
			t.Fatalf("expected cachedNextID (%d) > firstID (%d)", cachedNextID, firstID)
		}

		// Mount cachedNextID (and cachedNextID+1) remotely in the same process.
		p1 := filepath.Clean(filepath.Join(cleanSegDir, columnAssetSegmentFileName(cachedNextID)))
		p2 := filepath.Clean(filepath.Join(cleanSegDir, columnAssetSegmentFileName(cachedNextID+1)))
		unreg1 := remotecolumn.Register(p1, 16, bytes.NewReader(make([]byte, 16)), nil)
		defer func() { _ = unreg1() }()
		unreg2 := remotecolumn.Register(p2, 16, bytes.NewReader(make([]byte, 16)), nil)
		defer func() { _ = unreg2() }()

		gotID, err := nextColumnAssetSegmentFileIDCached(ns, cleanSegDir, cache)
		if err != nil {
			t.Fatalf("post-mount nextColumnAssetSegmentFileIDCached: %v", err)
		}
		if gotID <= cachedNextID+1 {
			t.Fatalf("cached allocator collided with mounted remote IDs: got %d, want > %d", gotID, cachedNextID+1)
		}
	})

	// Part 2: When a mounted remote .tca segment also has a local shadow file at
	// the exact same canonical path, reachability planning must still classify it
	// as ColumnAssetReachabilitySegmentRemoteImmutable (never eligible for GC/debt).
	t.Run("local-shadow-of-mounted-remote-segment-stays-remote-immutable", func(t *testing.T) {
		rootDir := t.TempDir()
		ns, err := columnAssetManagerNamespaceForRoot(rootDir, "docs/column-assets")
		if err != nil {
			t.Fatalf("columnAssetManagerNamespaceForRoot: %v", err)
		}
		if err := ensureColumnAssetManagerNamespace(ns); err != nil {
			t.Fatalf("ensureColumnAssetManagerNamespace: %v", err)
		}
		const segID uint32 = 7
		shadowPath := filepath.Clean(filepath.Join(ns.SegmentDir, columnAssetSegmentFileName(segID)))
		if err := os.WriteFile(shadowPath, []byte("local-shadow-bytes"), 0o600); err != nil {
			t.Fatalf("write local shadow file: %v", err)
		}
		remotePayload := bytes.Repeat([]byte("R"), 64)
		unreg := remotecolumn.Register(shadowPath, int64(len(remotePayload)), bytes.NewReader(remotePayload), nil)
		defer func() { _ = unreg() }()

		plan, err := buildColumnAssetReachabilityPlan(context.Background(), columnAssetReachabilityInput{
			rootDir:        rootDir,
			namespace:      "docs/column-assets",
			segmentDetails: true,
		})
		if err != nil {
			t.Fatalf("planColumnAssetReachability: %v", err)
		}
		if plan.Segments.RemoteImmutableSkipped != 1 || plan.Segments.BytesRemoteImmutableSkipped != int64(len(remotePayload)) {
			t.Fatalf("expected 1 remote-immutable skipped shadow segment (%d bytes), got %+v", len(remotePayload), plan.Segments)
		}
		if plan.Segments.Reclaimable != 0 || plan.Segments.Unknown != 0 || plan.Segments.Total != 0 {
			t.Fatalf("expected shadowed remote segment excluded from local reclaimable/unknown/total counts, got %+v", plan.Segments)
		}
		if len(plan.SegmentEntries) != 1 || plan.SegmentEntries[0].Status != ColumnAssetReachabilitySegmentRemoteImmutable {
			t.Fatalf("expected SegmentEntries[0].Status=%q, got %+v", ColumnAssetReachabilitySegmentRemoteImmutable, plan.SegmentEntries)
		}
	})
}
