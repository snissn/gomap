package collections

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/remotecolumn"
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
)

type remoteSingleRowGetFixture struct {
	dstDir           string
	roDB             *backenddb.DB
	roCol            *Collection
	remoteColAssets  []backenddb.RemoteColumnAsset
	remoteColReaders []*countingRemoteColumnReader
	totalTCABytes    int64
	baselineDocs     map[string][]byte
}

func (f *remoteSingleRowGetFixture) resetReadCounters() {
	for _, r := range f.remoteColReaders {
		r.reads.Store(0)
		r.bytes.Store(0)
	}
}

func (f *remoteSingleRowGetFixture) totals() (reads int64, nbytes int64) {
	for _, r := range f.remoteColReaders {
		reads += r.reads.Load()
		nbytes += r.bytes.Load()
	}
	return reads, nbytes
}

func buildRemoteSingleRowGetFixture(tb testing.TB, docs, dims int, sampleIDs []string, mutateAssets func(assets []backenddb.RemoteColumnAsset, readers []*countingRemoteColumnReader)) *remoteSingleRowGetFixture {
	tb.Helper()
	d, col, _ := openColumnHNSWSearchPackRebuildBenchCollection2313(tb, docs, dims, columnHNSWSearchPackRebuildBenchParams2313{
		m:              8,
		efConstruction: 32,
		efSearch:       32,
	})
	if _, err := col.CompactStorage(context.Background(), CompactStorageOptions{}); err != nil {
		_ = d.Close()
		tb.Fatalf("CompactStorage: %v", err)
	}
	baselineDocs := make(map[string][]byte, len(sampleIDs))
	for _, id := range sampleIDs {
		doc, err := col.Get([]byte(id))
		if err != nil {
			_ = d.Close()
			tb.Fatalf("baseline col.Get(%q): %v", id, err)
		}
		baselineDocs[id] = bytes.Clone(doc)
	}
	srcDir := d.Dir()
	if err := d.Close(); err != nil {
		tb.Fatalf("close source db: %v", err)
	}

	dstDir := tb.TempDir()
	var (
		remoteColAssets  []backenddb.RemoteColumnAsset
		remoteColReaders []*countingRemoteColumnReader
		remoteVLogSegs   []backenddb.RemoteValueLogSegment
		remotePaths      []string
		totalTCABytes    int64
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
			totalTCABytes += int64(len(raw))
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
		tb.Fatalf("copy db without column_assets/vlog: %v", err)
	}
	if len(remoteColAssets) == 0 {
		tb.Fatalf("expected at least one remote column_assets/ file")
	}
	if mutateAssets != nil {
		mutateAssets(remoteColAssets, remoteColReaders)
	}

	remotePathSet := make(map[string]struct{}, len(remotePaths))
	for _, p := range remotePaths {
		remotePathSet[p] = struct{}{}
	}
	if err := backenddb.RebindDurableRootSnapshotLayoutWithRemotePathsV1(context.Background(), dstDir, "", remotePathSet); err != nil {
		if !rootpublication.StableRelativeNamespaceSupported() && errors.Is(err, rootpublication.ErrNamespacePersistenceUnsupported) {
			tb.Skipf("durable-root snapshot rebind requires durable rename and removal namespaces: %v", err)
		}
		tb.Fatalf("RebindDurableRootSnapshotLayoutWithRemotePathsV1: %v", err)
	}

	roDB, err := backenddb.Open(backenddb.Options{
		Dir:                dstDir,
		ReadOnly:           true,
		RemoteColumnAssets: remoteColAssets,
		ValueLog: backenddb.ValueLogOptions{
			RemoteSegments: remoteVLogSegs,
		},
	})
	if err != nil {
		tb.Fatalf("ReadOnly Open with RemoteColumnAssets: %v", err)
	}
	roMgr := NewCollectionManager(roDB)
	roCol, err := roMgr.OpenCollection("docs")
	if err != nil {
		_ = roDB.Close()
		tb.Fatalf("OpenCollection: %v", err)
	}
	return &remoteSingleRowGetFixture{
		dstDir:           dstDir,
		roDB:             roDB,
		roCol:            roCol,
		remoteColAssets:  remoteColAssets,
		remoteColReaders: remoteColReaders,
		totalTCABytes:    totalTCABytes,
		baselineDocs:     baselineDocs,
	}
}

func TestRemoteSingleRowGetParityAndReadAmplification(t *testing.T) {
	const (
		docs = 4096
		dims = 128
	)
	sampleIDs := []string{
		"doc-000000",
		"doc-000010",
		"doc-001024",
		"doc-002500",
		fmt.Sprintf("doc-%06d", docs-1),
	}
	fx := buildRemoteSingleRowGetFixture(t, docs, dims, sampleIDs, nil)

	// Cold first lookup: should read far less than the full ~2+ MB .tca part.
	fx.resetReadCounters()
	doc0, err := fx.roCol.Get([]byte(sampleIDs[0]))
	if err != nil {
		_ = fx.roDB.Close()
		t.Fatalf("cold roCol.Get(%q): %v", sampleIDs[0], err)
	}
	if !bytes.Equal(doc0, fx.baselineDocs[sampleIDs[0]]) {
		_ = fx.roDB.Close()
		t.Fatalf("cold doc mismatch:\n got: %s\nwant: %s", doc0, fx.baselineDocs[sampleIDs[0]])
	}
	coldReads, coldBytes := fx.totals()
	if coldReads == 0 {
		_ = fx.roDB.Close()
		t.Fatalf("expected remote ReadAt calls on cold Get")
	}
	if coldBytes >= fx.totalTCABytes/4 {
		_ = fx.roDB.Close()
		t.Fatalf("cold Get read %d bytes out of %d total .tca bytes (expected < %d); reads=%d",
			coldBytes, fx.totalTCABytes, fx.totalTCABytes/4, coldReads)
	}
	t.Logf("cold Get: reads=%d bytes=%d (total_tca=%d)", coldReads, coldBytes, fx.totalTCABytes)

	// Warm lookups on different rows: immutable layout/dict/header are cached,
	// so each lookup should touch only the targeted granule + single 512B vector row.
	for _, id := range sampleIDs[1:] {
		fx.resetReadCounters()
		got, err := fx.roCol.Get([]byte(id))
		if err != nil {
			_ = fx.roDB.Close()
			t.Fatalf("warm roCol.Get(%q): %v", id, err)
		}
		if !bytes.Equal(got, fx.baselineDocs[id]) {
			_ = fx.roDB.Close()
			t.Fatalf("warm doc(%q) mismatch:\n got: %s\nwant: %s", id, got, fx.baselineDocs[id])
		}
		warmReads, warmBytes := fx.totals()
		if warmBytes >= 128<<10 {
			_ = fx.roDB.Close()
			t.Fatalf("warm Get(%q) read %d bytes (want < 128 KiB); reads=%d total_tca=%d",
				id, warmBytes, warmReads, fx.totalTCABytes)
		}
		if warmReads > 6 {
			_ = fx.roDB.Close()
			t.Fatalf("warm Get(%q) issued %d ReadAt calls (want <= 6); bytes=%d", id, warmReads, warmBytes)
		}
		t.Logf("warm Get(%s): reads=%d bytes=%d", id, warmReads, warmBytes)
	}

	// Missing document should return (nil, nil).
	if got, err := fx.roCol.Get([]byte("doc-999999")); err != nil || got != nil {
		_ = fx.roDB.Close()
		t.Fatalf("expected (nil, nil) for missing doc, got (%q, %v)", got, err)
	}

	// Concurrent -race Get parity.
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < 16; i++ {
				id := sampleIDs[(worker+i)%len(sampleIDs)]
				got, err := fx.roCol.Get([]byte(id))
				if err != nil {
					errCh <- fmt.Errorf("worker %d Get(%q): %w", worker, id, err)
					return
				}
				if !bytes.Equal(got, fx.baselineDocs[id]) {
					errCh <- fmt.Errorf("worker %d Get(%q) mismatch", worker, id)
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		_ = fx.roDB.Close()
		t.Fatalf("concurrent Get failed: %v", err)
	}

	// Verify Close releases all remote leases and unregisters all entries.
	if err := fx.roDB.Close(); err != nil {
		t.Fatalf("close roDB: %v", err)
	}
	for i, r := range fx.remoteColReaders {
		if r.closed.Load() != 1 {
			t.Fatalf("remote reader[%d] closed=%d, want 1", i, r.closed.Load())
		}
		absPath := filepath.Clean(filepath.Join(fx.dstDir, filepath.FromSlash(fx.remoteColAssets[i].Path)))
		if _, _, ok := remotecolumn.Lookup(absPath); ok {
			t.Fatalf("expected remotecolumn entry %q unregistered after Close", absPath)
		}
	}
}

func TestRemoteSingleRowGetCorruptFailsClosed(t *testing.T) {
	const (
		docs = 256
		dims = 16
	)
	sampleIDs := []string{"doc-000010"}
	fx := buildRemoteSingleRowGetFixture(t, docs, dims, sampleIDs, func(_ []backenddb.RemoteColumnAsset, readers []*countingRemoteColumnReader) {
		tcimMagic := []byte{'T', 'C', 'I', 'M'}
		corrupted := false
		for _, r := range readers {
			if idx := bytes.Index(r.data, tcimMagic); idx >= 0 {
				buf := bytes.Clone(r.data)
				buf[idx] ^= 0xff
				r.data = buf
				corrupted = true
			}
		}
		if !corrupted {
			t.Fatalf("failed to locate TCIM magic in remote .tca assets")
		}
	})
	defer func() { _ = fx.roDB.Close() }()

	if _, err := fx.roCol.Get([]byte("doc-000010")); err == nil {
		t.Fatalf("expected corrupt remote TCIM part to fail closed on Get")
	}
}

func BenchmarkRemoteSingleRowGet(b *testing.B) {
	const (
		docs = 10_000
		dims = 128
	)
	ids := make([][]byte, 256)
	for i := range ids {
		ids[i] = []byte(fmt.Sprintf("doc-%06d", (i*37)%docs))
	}
	fx := buildRemoteSingleRowGetFixture(b, docs, dims, []string{string(ids[0])}, nil)
	defer func() { _ = fx.roDB.Close() }()

	// Warm immutable layout/dict/header caches with one lookup.
	if _, err := fx.roCol.Get(ids[0]); err != nil {
		b.Fatalf("warmup Get: %v", err)
	}

	fx.resetReadCounters()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		doc, err := fx.roCol.Get(ids[i%len(ids)])
		if err != nil {
			b.Fatalf("Get(%q): %v", ids[i%len(ids)], err)
		}
		if len(doc) == 0 {
			b.Fatalf("empty doc")
		}
	}
	b.StopTimer()
	reads, nbytes := fx.totals()
	b.ReportMetric(float64(reads)/float64(b.N), "readat_calls/op")
	b.ReportMetric(float64(nbytes)/float64(b.N), "readat_bytes/op")
	b.ReportMetric(float64(fx.totalTCABytes), "tca_total_bytes")
}
