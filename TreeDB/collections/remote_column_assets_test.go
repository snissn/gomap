package collections

import (
	"bytes"
	"context"
	"errors"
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
	data   []byte
	reads  atomic.Int64
	bytes  atomic.Int64
	closed atomic.Int64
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

	var totalColReads int64
	for _, r := range remoteColReaders {
		totalColReads += r.reads.Load()
	}
	if totalColReads == 0 {
		_ = roDB.Close()
		t.Fatalf("expected remote column asset readers to serve at least one ReadAt call")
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
