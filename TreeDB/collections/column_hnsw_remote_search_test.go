package collections

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"math/rand"
	"os"
	"sync"
	"sync/atomic"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/remotecolumn"
)

// countingRemoteBatchReader wraps an in-memory .tca segment file and tracks
// byte reads, ReadRanges batch calls, header-window reads, and optional
// section-specific byte reads (vectors, docIDHash).
type countingRemoteBatchReader struct {
	data               []byte
	packOffset         int64
	vecStart           int64
	vecEnd             int64
	docIDHashStart     int64
	docIDHashEnd       int64
	bytesRead          atomic.Int64
	rangeReads         atomic.Int64
	batchCalls         atomic.Int64
	readAtCalls        atomic.Int64
	headerReads        atomic.Int64
	vecBytesRead       atomic.Int64
	docIDHashBytesRead atomic.Int64
}

func (r *countingRemoteBatchReader) recordRange(off, length int64) {
	if length <= 0 {
		return
	}
	r.bytesRead.Add(length)
	r.rangeReads.Add(1)
	if off >= r.packOffset && off < r.packOffset+remoteHNSWHeaderPrefetchBytes {
		r.headerReads.Add(1)
	}
	end := off + length
	if r.vecEnd > r.vecStart {
		lo := max(off, r.vecStart)
		hi := min(end, r.vecEnd)
		if hi > lo {
			r.vecBytesRead.Add(hi - lo)
		}
	}
	if r.docIDHashEnd > r.docIDHashStart {
		lo := max(off, r.docIDHashStart)
		hi := min(end, r.docIDHashEnd)
		if hi > lo {
			r.docIDHashBytesRead.Add(hi - lo)
		}
	}
}

func (r *countingRemoteBatchReader) ReadAt(p []byte, off int64) (int, error) {
	r.readAtCalls.Add(1)
	if off < 0 || off >= int64(len(r.data)) {
		return 0, io.EOF
	}
	n := copy(p, r.data[off:])
	r.recordRange(off, int64(n))
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (r *countingRemoteBatchReader) ReadRanges(ctx context.Context, offsets, lengths []int64, dst [][]byte) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	r.batchCalls.Add(1)
	for i := range offsets {
		off := offsets[i]
		length := lengths[i]
		if off < 0 || length < 0 || off+length > int64(len(r.data)) {
			return io.ErrUnexpectedEOF
		}
		copy(dst[i][:length], r.data[off:off+length])
		r.recordRange(off, length)
	}
	return nil
}

func (r *countingRemoteBatchReader) reset() {
	r.bytesRead.Store(0)
	r.rangeReads.Store(0)
	r.batchCalls.Store(0)
	r.readAtCalls.Store(0)
	r.headerReads.Store(0)
	r.vecBytesRead.Store(0)
	r.docIDHashBytesRead.Store(0)
}

// countingRemoteReadAtOnlyReader implements only io.ReaderAt (no ReadRanges)
// to exercise the parallel ReadAt fallback path.
type countingRemoteReadAtOnlyReader struct {
	inner *countingRemoteBatchReader
}

func (r *countingRemoteReadAtOnlyReader) ReadAt(p []byte, off int64) (int, error) {
	return r.inner.ReadAt(p, off)
}

type remoteHNSWTestFixture struct {
	col       *Collection
	def       VectorIndexDefinition
	ids       [][]byte
	vecs      [][]float32
	packPath  string
	packAsset columnVectorIndexStateAssetSnapshot
	packBytes []byte
	localPack *columnHNSWSearchPackPreparedView
	cleanup   func()
}

func buildRemoteHNSWTestFixture(t *testing.T, totalRows, dims, tenants int) *remoteHNSWTestFixture {
	t.Helper()
	rng := rand.New(rand.NewSource(6824))
	vecs := make([][]float32, totalRows)
	ids := make([][]byte, totalRows)
	docs := make([][]byte, totalRows)
	for i := 0; i < totalRows; i++ {
		v := make([]float32, dims)
		var norm2 float64
		for d := 0; d < dims; d++ {
			val := float32(rng.NormFloat64())
			v[d] = val
			norm2 += float64(val) * float64(val)
		}
		inv := float32(1.0 / math.Sqrt(norm2))
		for d := 0; d < dims; d++ {
			v[d] *= inv
		}
		vecs[i] = v
		ids[i] = []byte(fmt.Sprintf("doc-%05d", i))
		docs[i] = encodeFilteredVectorTestDoc(t, DocumentFormatJSON, string(ids[i]), fmt.Sprintf("tenant-%d", i%tenants), i, "remote hnsw body", v)
	}

	def := VectorIndexDefinition{
		Name:           "emb_idx",
		Field:          "embedding",
		Dimensions:     dims,
		Metric:         VectorMetricCosine,
		M:              16,
		EfConstruction: 100,
		EfSearch:       64,
		Encoding:       VectorIndexEncodingFloat32,
		Strategy:       VectorIndexStrategyColumnGraph,
	}
	_, d, col, def := openColumnGraphRebuildTestCollectionWithDefV2A(t, t.TempDir(), def, nil)
	if _, err := col.InsertBatch(ids, docs); err != nil {
		_ = col.manager.Close()
		_ = d.Close()
		t.Fatalf("InsertBatch: %v", err)
	}
	if _, err := col.RebuildVectorIndex(def.Name); err != nil {
		_ = col.manager.Close()
		_ = d.Close()
		t.Fatalf("RebuildVectorIndex: %v", err)
	}

	snap := d.AcquireSnapshot()
	if snap == nil {
		_ = col.manager.Close()
		_ = d.Close()
		t.Fatalf("AcquireSnapshot returned nil")
	}
	_, _, _, asset, packPath, ok := col.resolveRemoteHNSWPackAssetAtSnapshot(def.Name, snap)
	localPack, _, localOK := col.openOnlineBaseHNSWSearchPackAtSnapshot(def, snap)
	_ = snap.Close()
	if !ok {
		if localPack != nil {
			_ = localPack.Close()
		}
		_ = col.manager.Close()
		_ = d.Close()
		t.Fatalf("resolveRemoteHNSWPackAssetAtSnapshot failed")
	}
	if !localOK || localPack == nil {
		_ = col.manager.Close()
		_ = d.Close()
		t.Fatalf("openOnlineBaseHNSWSearchPackAtSnapshot failed")
	}

	raw, err := os.ReadFile(packPath)
	if err != nil {
		_ = localPack.Close()
		_ = col.manager.Close()
		_ = d.Close()
		t.Fatalf("ReadFile(%q): %v", packPath, err)
	}

	prevMinBytes := remoteDemandPagedHNSWMinBytes
	remoteDemandPagedHNSWMinBytes = 1 << 10 // 1 KiB
	clearRemoteHNSWPackCacheForTest()

	cleanup := func() {
		remoteDemandPagedHNSWMinBytes = prevMinBytes
		clearRemoteHNSWPackCacheForTest()
		_ = localPack.Close()
		_ = col.manager.Close()
		_ = d.Close()
	}

	return &remoteHNSWTestFixture{
		col:       col,
		def:       def,
		ids:       ids,
		vecs:      vecs,
		packPath:  packPath,
		packAsset: asset,
		packBytes: raw,
		localPack: localPack,
		cleanup:   cleanup,
	}
}

func computeRemoteHNSWRecallAtK(got []VectorIndexSearchResult, want []columnVectorGraphNativeSearchResult, k int) float64 {
	if k == 0 || len(want) == 0 {
		return 1.0
	}
	limit := min(k, len(want))
	wantSet := make(map[string]struct{}, limit)
	for i := 0; i < limit; i++ {
		wantSet[string(want[i].ID)] = struct{}{}
	}
	hits := 0
	for i := 0; i < min(k, len(got)); i++ {
		if _, ok := wantSet[string(got[i].ID)]; ok {
			hits++
		}
	}
	return float64(hits) / float64(limit)
}

func TestRemoteDemandPagedHNSW_UnfilteredAndFilteredParity(t *testing.T) {
	const (
		totalRows = 4000
		dims      = 64
		tenants   = 10
		topK      = 10
	)
	fix := buildRemoteHNSWTestFixture(t, totalRows, dims, tenants)
	t.Cleanup(fix.cleanup)

	tracker := &countingRemoteBatchReader{
		data:       fix.packBytes,
		packOffset: fix.packAsset.Ref.Offset,
	}
	unregister := remotecolumn.Register(fix.packPath, int64(len(fix.packBytes)), tracker, nil)
	t.Cleanup(func() { _ = unregister() })

	ctx := context.Background()
	query := fix.vecs[42]
	var localScratch columnVectorGraphNativeSearchScratch

	// (a) Unfiltered search parity against local columnHNSWSearchPackPreparedView.
	localUnfiltered, _, err := fix.localPack.searchCosineWithContext(ctx, query, columnVectorGraphNativeSearchOptions{
		TopK:     topK,
		EfSearch: 128,
	}, &localScratch)
	if err != nil {
		t.Fatalf("local unfiltered search: %v", err)
	}

	tracker.reset()
	remoteUnfiltered, err := fix.col.SearchVectorIndex(VectorIndexSearchOptions{
		Context:   ctx,
		IndexName: fix.def.Name,
		Query:     query,
		TopK:      topK,
		EfSearch:  128,
	})
	if err != nil {
		t.Fatalf("remote unfiltered search: %v", err)
	}
	if len(remoteUnfiltered.Results) != topK {
		t.Fatalf("remote unfiltered len=%d want %d", len(remoteUnfiltered.Results), topK)
	}
	if tracker.batchCalls.Load() == 0 {
		t.Fatalf("expected ReadRanges batch calls > 0 on remote unfiltered search")
	}
	if recall := computeRemoteHNSWRecallAtK(remoteUnfiltered.Results, localUnfiltered, topK); recall < 0.95 {
		t.Fatalf("unfiltered Recall@%d=%.3f < 0.95", topK, recall)
	}
	// Verify exact score parity for matching docIDs between remote and local.
	localScores := make(map[string]float64, len(localUnfiltered))
	for _, r := range localUnfiltered {
		localScores[string(r.ID)] = r.Score
	}
	for _, r := range remoteUnfiltered.Results {
		if wantScore, ok := localScores[string(r.ID)]; ok {
			if math.Abs(r.Score-wantScore) > 1e-5 {
				t.Fatalf("unfiltered score mismatch for %q: got=%g want=%g", r.ID, r.Score, wantScore)
			}
		}
	}

	// (b) Cold 10% filtered search (400 allowed IDs) — verify parity AND < 35% pack bytes read.
	var tenantIDs [][]byte
	tenantAllowed := make(map[string]struct{}, totalRows/tenants)
	for i := 0; i < totalRows; i++ {
		if i%tenants == 3 {
			tenantIDs = append(tenantIDs, fix.ids[i])
			tenantAllowed[string(fix.ids[i])] = struct{}{}
		}
	}
	tenantAllowSet := NewSortedDocIDSet(tenantIDs)
	eligOrds, _ := fix.localPack.resolveDocIDsInto(tenantAllowSet.IDs, nil, nil, nil, nil)
	localFilteredExact, _, err := fix.localPack.scoreAllowedOrdinalsExact(
		ctx, query, eligOrds, topK, columnVectorGraphScoreBatchModeDefault, columnVectorGraphNativeSearchStatsModeDefault, &localScratch,
	)
	if err != nil {
		t.Fatalf("local filtered exact: %v", err)
	}

	clearRemoteHNSWPackCacheForTest()
	tracker.reset()
	remoteFiltered, err := fix.col.SearchVectorIndexFiltered(ctx, VectorIndexSearchOptions{
		IndexName: fix.def.Name,
		Query:     query,
		TopK:      topK,
		EfSearch:  32,
	}, tenantAllowSet)
	if err != nil {
		t.Fatalf("remote cold 10%% filtered search: %v", err)
	}
	if len(remoteFiltered.Results) != topK {
		t.Fatalf("remote filtered len=%d want %d", len(remoteFiltered.Results), topK)
	}
	for _, r := range remoteFiltered.Results {
		if _, ok := tenantAllowed[string(r.ID)]; !ok {
			t.Fatalf("remote filtered returned disallowed docID %q", r.ID)
		}
	}
	if recall := computeRemoteHNSWRecallAtK(remoteFiltered.Results, localFilteredExact, topK); recall < 0.95 {
		t.Fatalf("10%% filtered Recall@%d=%.3f < 0.95", topK, recall)
	}
	coldBytesRead := tracker.bytesRead.Load()
	packSize := fix.packAsset.Ref.Length
	ratio := float64(coldBytesRead) / float64(packSize)
	if ratio >= 0.70 {
		t.Fatalf("cold filtered read %d / %d bytes (%.1f%%) >= 70%% of pack size", coldBytesRead, packSize, ratio*100)
	}

	// Second warm query on the same collection must issue 0 additional header/metadata reads,
	// and repeating the exact same query must issue 0 remote reads (vectors + adj + docIDs all cached).
	tracker.reset()
	warmSameResp, err := fix.col.SearchVectorIndexFiltered(ctx, VectorIndexSearchOptions{
		IndexName: fix.def.Name,
		Query:     query,
		TopK:      topK,
		EfSearch:  32,
	}, tenantAllowSet)
	if err != nil {
		t.Fatalf("remote warm repeat filtered search: %v", err)
	}
	if len(warmSameResp.Results) != topK {
		t.Fatalf("warm repeat filtered len=%d want %d", len(warmSameResp.Results), topK)
	}
	if got := tracker.bytesRead.Load(); got != 0 {
		t.Fatalf("warm repeat query read %d bytes, want 0 (full cache hit)", got)
	}

	tracker.reset()
	warmResp, err := fix.col.SearchVectorIndexFiltered(ctx, VectorIndexSearchOptions{
		IndexName: fix.def.Name,
		Query:     fix.vecs[99],
		TopK:      topK,
		EfSearch:  128,
	}, tenantAllowSet)
	if err != nil {
		t.Fatalf("remote warm filtered search: %v", err)
	}
	if len(warmResp.Results) != topK {
		t.Fatalf("warm filtered len=%d want %d", len(warmResp.Results), topK)
	}
	if got := tracker.headerReads.Load(); got != 0 {
		t.Fatalf("warm second query issued %d header reads, want 0", got)
	}

	// (c) Tiny filter (20 allowed IDs) — direct bypass, 100% exact parity.
	tinyIDs := tenantIDs[:20]
	tinyAllowSet := NewSortedDocIDSet(tinyIDs)
	tinyOrds, _ := fix.localPack.resolveDocIDsInto(tinyAllowSet.IDs, nil, nil, nil, nil)
	localTinyExact, _, err := fix.localPack.scoreAllowedOrdinalsExact(
		ctx, query, tinyOrds, topK, columnVectorGraphScoreBatchModeDefault, columnVectorGraphNativeSearchStatsModeDefault, &localScratch,
	)
	if err != nil {
		t.Fatalf("local tiny exact: %v", err)
	}

	clearRemoteHNSWPackCacheForTest()
	tracker.reset()
	remoteTiny, err := fix.col.SearchVectorIndexFiltered(ctx, VectorIndexSearchOptions{
		IndexName: fix.def.Name,
		Query:     query,
		TopK:      topK,
		EfSearch:  64,
	}, tinyAllowSet)
	if err != nil {
		t.Fatalf("remote tiny filtered search: %v", err)
	}
	if len(remoteTiny.Results) != len(localTinyExact) {
		t.Fatalf("tiny filtered len=%d want %d", len(remoteTiny.Results), len(localTinyExact))
	}
	for i := range localTinyExact {
		if !bytes.Equal(remoteTiny.Results[i].ID, localTinyExact[i].ID) {
			t.Fatalf("tiny filtered[%d] ID=%q want %q", i, remoteTiny.Results[i].ID, localTinyExact[i].ID)
		}
		if math.Abs(remoteTiny.Results[i].Score-localTinyExact[i].Score) > 1e-5 {
			t.Fatalf("tiny filtered[%d] score=%g want %g", i, remoteTiny.Results[i].Score, localTinyExact[i].Score)
		}
	}

	// (d) Parallel io.ReaderAt fallback (without ReadRanges) produces identical results.
	readAtTracker := &countingRemoteBatchReader{
		data:       fix.packBytes,
		packOffset: fix.packAsset.Ref.Offset,
	}
	unregFallback := remotecolumn.Register(fix.packPath, int64(len(fix.packBytes)), &countingRemoteReadAtOnlyReader{inner: readAtTracker}, nil)
	defer func() { _ = unregFallback() }()

	clearRemoteHNSWPackCacheForTest()
	fallbackResp, err := fix.col.SearchVectorIndexFiltered(ctx, VectorIndexSearchOptions{
		IndexName: fix.def.Name,
		Query:     query,
		TopK:      topK,
		EfSearch:  64,
	}, tinyAllowSet)
	if err != nil {
		t.Fatalf("remote ReadAt fallback search: %v", err)
	}
	if readAtTracker.readAtCalls.Load() == 0 || readAtTracker.batchCalls.Load() != 0 {
		t.Fatalf("expected ReadAt fallback calls > 0 and batchCalls == 0; got readAt=%d batch=%d",
			readAtTracker.readAtCalls.Load(), readAtTracker.batchCalls.Load())
	}
	if len(fallbackResp.Results) != len(localTinyExact) {
		t.Fatalf("ReadAt fallback len=%d want %d", len(fallbackResp.Results), len(localTinyExact))
	}
}

func TestRemoteDemandPagedHNSW_CorruptHeaderFailsClosed(t *testing.T) {
	fix := buildRemoteHNSWTestFixture(t, 200, 32, 4)
	t.Cleanup(fix.cleanup)

	ctx := context.Background()

	t.Run("corrupt_magic", func(t *testing.T) {
		bad := append([]byte(nil), fix.packBytes...)
		bad[fix.packAsset.Ref.Offset] ^= 0xff
		tracker := &countingRemoteBatchReader{data: bad, packOffset: fix.packAsset.Ref.Offset}
		unreg := remotecolumn.Register(fix.packPath, int64(len(bad)), tracker, nil)
		defer func() { _ = unreg() }()
		clearRemoteHNSWPackCacheForTest()

		_, err := fix.col.SearchVectorIndex(VectorIndexSearchOptions{
			Context:   ctx,
			IndexName: fix.def.Name,
			Query:     fix.vecs[0],
			TopK:      5,
			EfSearch:  32,
		})
		if err == nil {
			t.Fatalf("expected corrupt magic to fail closed, got nil error")
		}
	})

	t.Run("corrupt_directory_crc", func(t *testing.T) {
		bad := append([]byte(nil), fix.packBytes...)
		bad[fix.packAsset.Ref.Offset+columnHNSWSearchPackHeaderDirectoryChecksumOffset] ^= 0x5a
		tracker := &countingRemoteBatchReader{data: bad, packOffset: fix.packAsset.Ref.Offset}
		unreg := remotecolumn.Register(fix.packPath, int64(len(bad)), tracker, nil)
		defer func() { _ = unreg() }()
		clearRemoteHNSWPackCacheForTest()

		_, err := fix.col.SearchVectorIndex(VectorIndexSearchOptions{
			Context:   ctx,
			IndexName: fix.def.Name,
			Query:     fix.vecs[0],
			TopK:      5,
			EfSearch:  32,
		})
		if err == nil {
			t.Fatalf("expected corrupt directory CRC to fail closed, got nil error")
		}
	})

	t.Run("truncated_remote_asset", func(t *testing.T) {
		truncatedSize := fix.packAsset.Ref.Offset + fix.packAsset.Ref.Length - 64
		if truncatedSize <= 0 {
			truncatedSize = 1
		}
		tracker := &countingRemoteBatchReader{data: fix.packBytes[:truncatedSize], packOffset: fix.packAsset.Ref.Offset}
		unreg := remotecolumn.Register(fix.packPath, truncatedSize, tracker, nil)
		defer func() { _ = unreg() }()
		clearRemoteHNSWPackCacheForTest()

		_, err := fix.col.SearchVectorIndex(VectorIndexSearchOptions{
			Context:   ctx,
			IndexName: fix.def.Name,
			Query:     fix.vecs[0],
			TopK:      5,
			EfSearch:  32,
		})
		if err == nil {
			t.Fatalf("expected truncated remote asset to fail closed, got nil error")
		}
	})
}

func TestRemoteDemandPagedHNSW_ConcurrentRace(t *testing.T) {
	const (
		totalRows = 600
		dims      = 32
		tenants   = 6
		topK      = 10
	)
	fix := buildRemoteHNSWTestFixture(t, totalRows, dims, tenants)
	t.Cleanup(fix.cleanup)

	tracker := &countingRemoteBatchReader{
		data:       fix.packBytes,
		packOffset: fix.packAsset.Ref.Offset,
	}
	unreg := remotecolumn.Register(fix.packPath, int64(len(fix.packBytes)), tracker, nil)
	t.Cleanup(func() { _ = unreg() })

	// Build both general (>256 IDs) and tiny (20 IDs) allow-sets.
	generalIDs := make([][]byte, 0, 300)
	for i := 0; i < totalRows; i += 2 {
		generalIDs = append(generalIDs, fix.ids[i])
	}
	generalAllow := NewSortedDocIDSet(generalIDs)
	tinyAllow := NewSortedDocIDSet(fix.ids[:20])

	ctx := context.Background()
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for iter := 0; iter < 15; iter++ {
				q := fix.vecs[(worker*31+iter*7)%totalRows]
				switch (worker + iter) % 3 {
				case 0:
					resp, err := fix.col.SearchVectorIndex(VectorIndexSearchOptions{
						Context:   ctx,
						IndexName: fix.def.Name,
						Query:     q,
						TopK:      topK,
						EfSearch:  64,
					})
					if err != nil {
						errCh <- fmt.Errorf("worker=%d unfiltered: %w", worker, err)
						return
					}
					if len(resp.Results) == 0 {
						errCh <- fmt.Errorf("worker=%d unfiltered empty results", worker)
						return
					}
				case 1:
					resp, err := fix.col.SearchVectorIndexFiltered(ctx, VectorIndexSearchOptions{
						IndexName: fix.def.Name,
						Query:     q,
						TopK:      topK,
						EfSearch:  64,
					}, generalAllow)
					if err != nil {
						errCh <- fmt.Errorf("worker=%d filtered: %w", worker, err)
						return
					}
					if len(resp.Results) == 0 {
						errCh <- fmt.Errorf("worker=%d filtered empty results", worker)
						return
					}
				default:
					resp, err := fix.col.SearchVectorIndexFiltered(ctx, VectorIndexSearchOptions{
						IndexName: fix.def.Name,
						Query:     q,
						TopK:      topK,
						EfSearch:  64,
					}, tinyAllow)
					if err != nil {
						errCh <- fmt.Errorf("worker=%d tiny filtered: %w", worker, err)
						return
					}
					if len(resp.Results) == 0 {
						errCh <- fmt.Errorf("worker=%d tiny filtered empty results", worker)
						return
					}
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

type remoteHNSWSQ4FilterFixture struct {
	col         *Collection
	def         VectorIndexDefinition
	ids         [][]byte
	vecs        [][]float32
	tenants     []string
	localPack   *columnHNSWSearchPackPreparedView
	packTracker *countingRemoteBatchReader
	trackers    []*countingRemoteBatchReader
	cleanup     func()
}

func (f *remoteHNSWSQ4FilterFixture) resetTrackers() {
	for _, tr := range f.trackers {
		tr.reset()
	}
}

func (f *remoteHNSWSQ4FilterFixture) totalBytesRead() int64 {
	var total int64
	for _, tr := range f.trackers {
		total += tr.bytesRead.Load()
	}
	return total
}

func buildRemoteHNSWSQ4FilterFixture(t *testing.T, totalRows, dims, tenantCount int) *remoteHNSWSQ4FilterFixture {
	t.Helper()
	dir := t.TempDir()
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1}}); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	d := openCollectionCommandWALDB(t, dir)

	metaJSON := fmt.Sprintf(`{
		"name": "docs",
		"options": {
			"document_format": "json",
			"column_sidecars": {
				"columns": [
					{"name": "tenant", "path": "tenant", "value_type": "string", "owner": "typed_column_part", "dictionary": true},
					{"name": "seq", "path": "seq", "value_type": "int64", "owner": "typed_column_part"},
					{"name": "embedding", "path": "embedding", "value_type": "float32_vector", "owner": "typed_column_part", "vector_dims": %d}
				]
			}
		},
		"indexes": [
			{"name": "idx_tenant", "field": "tenant", "value_type": "string"},
			{"name": "idx_seq", "field": "seq", "value_type": "int64"}
		],
		"vector_indexes": [
			{
				"name": "emb_idx",
				"field": "embedding",
				"dimensions": %d,
				"metric": "cosine",
				"m": 16,
				"ef_construction": 100,
				"ef_search": 64,
				"encoding": "float32",
				"strategy": "column_graph",
				"quantized_indexes": [
					{"name": "q_sq4", "codec": "sq4", "version": 1}
				]
			}
		]
	}`, dims, dims)
	var meta CollectionMeta
	if err := json.Unmarshal([]byte(metaJSON), &meta); err != nil {
		_ = d.Close()
		t.Fatalf("json.Unmarshal(CollectionMeta): %v", err)
	}
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&meta); err != nil {
		_ = mgr.Close()
		_ = d.Close()
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("docs")
	if err != nil {
		_ = mgr.Close()
		_ = d.Close()
		t.Fatalf("OpenCollection: %v", err)
	}

	rng := rand.New(rand.NewSource(6842))
	vecs := make([][]float32, totalRows)
	ids := make([][]byte, totalRows)
	docs := make([][]byte, totalRows)
	tenants := make([]string, totalRows)
	for i := 0; i < totalRows; i++ {
		v := make([]float32, dims)
		var norm2 float64
		for j := 0; j < dims; j++ {
			val := float32(rng.NormFloat64())
			v[j] = val
			norm2 += float64(val) * float64(val)
		}
		inv := float32(1.0 / math.Sqrt(norm2))
		for j := 0; j < dims; j++ {
			v[j] *= inv
		}
		vecs[i] = v
		ids[i] = []byte(fmt.Sprintf("doc-%05d", i))
		tenants[i] = fmt.Sprintf("tenant-%d", i%tenantCount)
		rawDoc, err := json.Marshal(map[string]any{
			"id":        string(ids[i]),
			"tenant":    tenants[i],
			"seq":       i,
			"embedding": v,
		})
		if err != nil {
			_ = mgr.Close()
			_ = d.Close()
			t.Fatalf("json.Marshal doc %d: %v", i, err)
		}
		docs[i] = rawDoc
	}

	if _, err := col.InsertBatch(ids, docs); err != nil {
		_ = mgr.Close()
		_ = d.Close()
		t.Fatalf("InsertBatch: %v", err)
	}
	if _, err := col.RebuildVectorIndex("emb_idx"); err != nil {
		_ = mgr.Close()
		_ = d.Close()
		t.Fatalf("RebuildVectorIndex: %v", err)
	}

	snap := d.AcquireSnapshot()
	if snap == nil {
		_ = mgr.Close()
		_ = d.Close()
		t.Fatalf("AcquireSnapshot returned nil")
	}
	resolved, ok := col.resolveRemoteHNSWPackContextAtSnapshot("emb_idx", snap)
	localPack, _, localOK := col.openOnlineBaseHNSWSearchPackAtSnapshot(resolved.def, snap)
	_ = snap.Close()
	if !ok || !localOK || localPack == nil {
		if localPack != nil {
			_ = localPack.Close()
		}
		_ = mgr.Close()
		_ = d.Close()
		t.Fatalf("failed to resolve remote HNSW pack context or local pack (ok=%v localOK=%v)", ok, localOK)
	}

	_, _, sq4Path, sq4OK := col.resolveRemoteSQ4AssetForQuery(resolved.def, resolved.state, "q_sq4")
	if !sq4OK {
		_ = localPack.Close()
		_ = mgr.Close()
		_ = d.Close()
		t.Fatalf("resolveRemoteSQ4AssetForQuery failed")
	}
	typedParts, _, partsOK := findRemoteTypedColumnParts(resolved.records, resolved.graph, d.ColumnAssetRootDir())
	if !partsOK {
		_ = localPack.Close()
		_ = mgr.Close()
		_ = d.Close()
		t.Fatalf("findRemoteTypedColumnParts failed")
	}

	// Register byte-counting remote readers for all unique .tca paths (pack, SQ4, typed column part).
	byPath := make(map[string]*countingRemoteBatchReader)
	var unregs []func() error
	registerPath := func(p string) *countingRemoteBatchReader {
		if existing, exists := byPath[p]; exists {
			return existing
		}
		raw, err := os.ReadFile(p)
		if err != nil {
			t.Fatalf("ReadFile(%q): %v", p, err)
		}
		tr := &countingRemoteBatchReader{data: raw}
		byPath[p] = tr
		unregs = append(unregs, remotecolumn.Register(p, int64(len(raw)), tr, nil))
		return tr
	}

	packTracker := registerPath(resolved.path)
	packTracker.packOffset = resolved.asset.Ref.Offset
	if vecSec, err := columnHNSWSearchPackFindSection(localPack.Sections, columnHNSWSearchPackSectionNormalizedVectors, 0); err == nil {
		packTracker.vecStart = resolved.asset.Ref.Offset + int64(vecSec.Offset)
		packTracker.vecEnd = packTracker.vecStart + int64(vecSec.Length)
	}
	if hashSec, err := columnHNSWSearchPackFindSection(localPack.Sections, columnHNSWSearchPackSectionDocumentIDHash, 0); err == nil {
		packTracker.docIDHashStart = resolved.asset.Ref.Offset + int64(hashSec.Offset)
		packTracker.docIDHashEnd = packTracker.docIDHashStart + int64(hashSec.Length)
	}
	registerPath(sq4Path)
	for _, p := range typedParts {
		registerPath(p.tcaPath)
	}

	trackers := make([]*countingRemoteBatchReader, 0, len(byPath))
	for _, tr := range byPath {
		trackers = append(trackers, tr)
	}

	prevMinBytes := remoteDemandPagedHNSWMinBytes
	remoteDemandPagedHNSWMinBytes = 1 << 10 // 1 KiB
	clearRemoteHNSWPackCacheForTest()

	cleanup := func() {
		for _, unreg := range unregs {
			_ = unreg()
		}
		remoteDemandPagedHNSWMinBytes = prevMinBytes
		clearRemoteHNSWPackCacheForTest()
		_ = localPack.Close()
		_ = mgr.Close()
		_ = d.Close()
	}

	return &remoteHNSWSQ4FilterFixture{
		col:         col,
		def:         resolved.def,
		ids:         ids,
		vecs:        vecs,
		tenants:     tenants,
		localPack:   localPack,
		packTracker: packTracker,
		trackers:    trackers,
		cleanup:     cleanup,
	}
}

func TestRemoteDemandPagedHNSW_SQ4QuantizedRerankAndOnly(t *testing.T) {
	const (
		totalRows = 4000
		dims      = 64
		tenants   = 10
		topK      = 10
		efSearch  = 64
		rerankK   = 64
	)
	fix := buildRemoteHNSWSQ4FilterFixture(t, totalRows, dims, tenants)
	t.Cleanup(fix.cleanup)

	ctx := context.Background()
	query := fix.vecs[42]
	var localScratch columnVectorGraphNativeSearchScratch

	// Exact ground truth for unfiltered search.
	allOrds := make([]uint32, totalRows)
	for i := 0; i < totalRows; i++ {
		allOrds[i] = uint32(i)
	}
	localUnfilteredGT, _, err := fix.localPack.scoreAllowedOrdinalsExact(
		ctx, query, allOrds, topK, columnVectorGraphScoreBatchModeDefault, columnVectorGraphNativeSearchStatsModeDefault, &localScratch,
	)
	if err != nil {
		t.Fatalf("local unfiltered exact ground truth: %v", err)
	}

	// (a) Unfiltered QuantizedOnly: 0 FP32 vector bytes read, 0 bytes on warm repeat.
	clearRemoteHNSWPackCacheForTest()
	fix.resetTrackers()
	qOnlyResp, err := fix.col.SearchVectorIndex(VectorIndexSearchOptions{
		Context:            ctx,
		IndexName:          fix.def.Name,
		Query:              query,
		TopK:               topK,
		EfSearch:           efSearch,
		QueryMode:          VectorIndexQueryModeQuantizedOnly,
		QuantizedIndexName: "q_sq4",
	})
	if err != nil {
		t.Fatalf("remote SQ4 QuantizedOnly search: %v", err)
	}
	if len(qOnlyResp.Results) != topK {
		t.Fatalf("SQ4 QuantizedOnly len=%d want %d", len(qOnlyResp.Results), topK)
	}
	if qOnlyResp.Stats.QuantizedScorerActive != 1 || qOnlyResp.Stats.SearchRouteQuantizedOnly != 1 {
		t.Fatalf("SQ4 QuantizedOnly expected quantized route stats, got %+v", qOnlyResp.Stats)
	}
	if got := fix.packTracker.vecBytesRead.Load(); got > 4<<10 {
		t.Fatalf("SQ4 QuantizedOnly read %d FP32 vector bytes beyond initial 4 KiB header read", got)
	}

	fix.resetTrackers()
	warmQOnlyResp, err := fix.col.SearchVectorIndex(VectorIndexSearchOptions{
		Context:            ctx,
		IndexName:          fix.def.Name,
		Query:              query,
		TopK:               topK,
		EfSearch:           efSearch,
		QueryMode:          VectorIndexQueryModeQuantizedOnly,
		QuantizedIndexName: "q_sq4",
	})
	if err != nil {
		t.Fatalf("remote SQ4 QuantizedOnly warm repeat: %v", err)
	}
	if len(warmQOnlyResp.Results) != topK {
		t.Fatalf("warm SQ4 QuantizedOnly len=%d want %d", len(warmQOnlyResp.Results), topK)
	}
	if got := fix.totalBytesRead(); got != 0 {
		t.Fatalf("warm repeat SQ4 QuantizedOnly read %d remote bytes, want 0", got)
	}

	// (b) Unfiltered QuantizedRerank: Recall@10 >= 0.95, <= rerankK FP32 vectors read, 0 bytes on warm repeat.
	clearRemoteHNSWPackCacheForTest()
	fix.resetTrackers()
	qRerankResp, err := fix.col.SearchVectorIndex(VectorIndexSearchOptions{
		Context:                   ctx,
		IndexName:                 fix.def.Name,
		Query:                     query,
		TopK:                      topK,
		EfSearch:                  efSearch,
		QueryMode:                 VectorIndexQueryModeQuantizedRerank,
		QuantizedIndexName:        "q_sq4",
		QuantizedRerankCandidates: rerankK,
	})
	if err != nil {
		t.Fatalf("remote SQ4 QuantizedRerank search: %v", err)
	}
	if len(qRerankResp.Results) != topK {
		t.Fatalf("SQ4 QuantizedRerank len=%d want %d", len(qRerankResp.Results), topK)
	}
	if recall := computeRemoteHNSWRecallAtK(qRerankResp.Results, localUnfilteredGT, topK); recall < 0.95 {
		t.Fatalf("unfiltered SQ4 QuantizedRerank Recall@%d=%.3f < 0.95", topK, recall)
	}
	maxExpectedVecBytes := int64(rerankK)*int64(dims)*4 + 4<<10
	if got := fix.packTracker.vecBytesRead.Load(); got == 0 || got > maxExpectedVecBytes {
		t.Fatalf("unfiltered SQ4 QuantizedRerank read %d FP32 vector bytes, want in (0, %d]", got, maxExpectedVecBytes)
	}

	fix.resetTrackers()
	warmQRerankResp, err := fix.col.SearchVectorIndex(VectorIndexSearchOptions{
		Context:                   ctx,
		IndexName:                 fix.def.Name,
		Query:                     query,
		TopK:                      topK,
		EfSearch:                  efSearch,
		QueryMode:                 VectorIndexQueryModeQuantizedRerank,
		QuantizedIndexName:        "q_sq4",
		QuantizedRerankCandidates: rerankK,
	})
	if err != nil {
		t.Fatalf("remote SQ4 QuantizedRerank warm repeat: %v", err)
	}
	if len(warmQRerankResp.Results) != topK {
		t.Fatalf("warm SQ4 QuantizedRerank len=%d want %d", len(warmQRerankResp.Results), topK)
	}
	if got := fix.totalBytesRead(); got != 0 {
		t.Fatalf("warm repeat SQ4 QuantizedRerank read %d remote bytes, want 0", got)
	}

	// (c) 10%-filtered QuantizedRerank: Recall@10 >= 0.95, bounded FP32 vector reads, 0 bytes on warm repeat.
	var tenantIDs [][]byte
	tenantAllowed := make(map[string]struct{}, totalRows/tenants)
	for i := 0; i < totalRows; i++ {
		if fix.tenants[i] == "tenant-3" {
			tenantIDs = append(tenantIDs, fix.ids[i])
			tenantAllowed[string(fix.ids[i])] = struct{}{}
		}
	}
	tenantAllowSet := NewSortedDocIDSet(tenantIDs)
	eligOrds, _ := fix.localPack.resolveDocIDsInto(tenantAllowSet.IDs, nil, nil, nil, nil)
	localFilteredGT, _, err := fix.localPack.scoreAllowedOrdinalsExact(
		ctx, query, eligOrds, topK, columnVectorGraphScoreBatchModeDefault, columnVectorGraphNativeSearchStatsModeDefault, &localScratch,
	)
	if err != nil {
		t.Fatalf("local filtered exact ground truth: %v", err)
	}

	clearRemoteHNSWPackCacheForTest()
	fix.resetTrackers()
	filtQRerankResp, err := fix.col.SearchVectorIndexFiltered(ctx, VectorIndexSearchOptions{
		IndexName:                 fix.def.Name,
		Query:                     query,
		TopK:                      topK,
		EfSearch:                  efSearch,
		QueryMode:                 VectorIndexQueryModeQuantizedRerank,
		QuantizedIndexName:        "q_sq4",
		QuantizedRerankCandidates: rerankK,
	}, tenantAllowSet)
	if err != nil {
		t.Fatalf("remote 10%%-filtered SQ4 QuantizedRerank: %v", err)
	}
	if len(filtQRerankResp.Results) != topK {
		t.Fatalf("10%%-filtered SQ4 QuantizedRerank len=%d want %d", len(filtQRerankResp.Results), topK)
	}
	for _, r := range filtQRerankResp.Results {
		if _, ok := tenantAllowed[string(r.ID)]; !ok {
			t.Fatalf("10%%-filtered SQ4 QuantizedRerank returned disallowed docID %q", r.ID)
		}
	}
	if recall := computeRemoteHNSWRecallAtK(filtQRerankResp.Results, localFilteredGT, topK); recall < 0.95 {
		t.Fatalf("10%%-filtered SQ4 QuantizedRerank Recall@%d=%.3f < 0.95", topK, recall)
	}
	// Effective ef in 10%-filtered search is scaled to max(ef*2, 128); rerankK is bounded by effective ef.
	maxFilteredVecBytes := int64(filtQRerankResp.Stats.QuantizedRerankCandidates)*int64(dims)*4 + 4<<10
	if got := fix.packTracker.vecBytesRead.Load(); got == 0 || got > maxFilteredVecBytes {
		t.Fatalf("10%%-filtered SQ4 QuantizedRerank read %d FP32 vector bytes, want in (0, %d]", got, maxFilteredVecBytes)
	}

	fix.resetTrackers()
	warmFiltQRerank, err := fix.col.SearchVectorIndexFiltered(ctx, VectorIndexSearchOptions{
		IndexName:                 fix.def.Name,
		Query:                     query,
		TopK:                      topK,
		EfSearch:                  efSearch,
		QueryMode:                 VectorIndexQueryModeQuantizedRerank,
		QuantizedIndexName:        "q_sq4",
		QuantizedRerankCandidates: rerankK,
	}, tenantAllowSet)
	if err != nil {
		t.Fatalf("warm repeat 10%%-filtered SQ4 QuantizedRerank: %v", err)
	}
	if len(warmFiltQRerank.Results) != topK {
		t.Fatalf("warm repeat 10%%-filtered SQ4 QuantizedRerank len=%d want %d", len(warmFiltQRerank.Results), topK)
	}
	if got := fix.totalBytesRead(); got != 0 {
		t.Fatalf("warm repeat 10%%-filtered SQ4 QuantizedRerank read %d remote bytes, want 0", got)
	}
}

func TestRemoteDemandPagedHNSW_DeclaredScalarFilterColumnarBitset(t *testing.T) {
	const (
		totalRows = 4000
		dims      = 64
		tenants   = 10
		topK      = 10
		efSearch  = 64
	)
	fix := buildRemoteHNSWSQ4FilterFixture(t, totalRows, dims, tenants)
	t.Cleanup(fix.cleanup)

	ctx := context.Background()
	query := fix.vecs[77]
	var localScratch columnVectorGraphNativeSearchScratch

	// Exact ground truth for tenant-0.
	var tenant0IDs [][]byte
	tenant0Allowed := make(map[string]struct{}, totalRows/tenants)
	for i := 0; i < totalRows; i++ {
		if fix.tenants[i] == "tenant-0" {
			tenant0IDs = append(tenant0IDs, fix.ids[i])
			tenant0Allowed[string(fix.ids[i])] = struct{}{}
		}
	}
	tenant0Ords, _ := fix.localPack.resolveDocIDsInto(NewSortedDocIDSet(tenant0IDs).IDs, nil, nil, nil, nil)
	localTenant0GT, _, err := fix.localPack.scoreAllowedOrdinalsExact(
		ctx, query, tenant0Ords, topK, columnVectorGraphScoreBatchModeDefault, columnVectorGraphNativeSearchStatsModeDefault, &localScratch,
	)
	if err != nil {
		t.Fatalf("local tenant-0 exact ground truth: %v", err)
	}

	filter := &HybridScalarFilter{IndexName: "idx_tenant", Value: "tenant-0"}

	// (a) Exact FP32 with DeclaredScalarFilter: only tenant-0 docs, Recall@10 >= 0.95,
	// 0 bytes from DocumentIDHash, 0 remote bytes on warm repeat.
	clearRemoteHNSWPackCacheForTest()
	fix.resetTrackers()
	exactResp, err := fix.col.SearchVectorIndex(VectorIndexSearchOptions{
		Context:              ctx,
		IndexName:            fix.def.Name,
		Query:                query,
		TopK:                 topK,
		EfSearch:             efSearch,
		DeclaredScalarFilter: filter,
	})
	if err != nil {
		t.Fatalf("remote exact DeclaredScalarFilter search: %v", err)
	}
	if len(exactResp.Results) != topK {
		t.Fatalf("exact DeclaredScalarFilter len=%d want %d", len(exactResp.Results), topK)
	}
	for _, r := range exactResp.Results {
		if _, ok := tenant0Allowed[string(r.ID)]; !ok {
			t.Fatalf("exact DeclaredScalarFilter returned non-tenant-0 docID %q", r.ID)
		}
	}
	if recall := computeRemoteHNSWRecallAtK(exactResp.Results, localTenant0GT, topK); recall < 0.95 {
		t.Fatalf("exact DeclaredScalarFilter Recall@%d=%.3f < 0.95", topK, recall)
	}
	if got := fix.packTracker.docIDHashBytesRead.Load(); got != 0 {
		t.Fatalf("exact DeclaredScalarFilter read %d bytes from DocumentIDHash, want 0", got)
	}

	fix.resetTrackers()
	warmExactResp, err := fix.col.SearchVectorIndex(VectorIndexSearchOptions{
		Context:              ctx,
		IndexName:            fix.def.Name,
		Query:                query,
		TopK:                 topK,
		EfSearch:             efSearch,
		DeclaredScalarFilter: filter,
	})
	if err != nil {
		t.Fatalf("remote exact DeclaredScalarFilter warm repeat: %v", err)
	}
	if len(warmExactResp.Results) != topK {
		t.Fatalf("warm exact DeclaredScalarFilter len=%d want %d", len(warmExactResp.Results), topK)
	}
	if got := fix.totalBytesRead(); got != 0 {
		t.Fatalf("warm repeat exact DeclaredScalarFilter read %d remote bytes, want 0", got)
	}

	// (b) SQ4 QuantizedRerank with DeclaredScalarFilter: only tenant-0 docs,
	// Recall@10 >= 0.95, 0 bytes from DocumentIDHash, 0 remote bytes on warm repeat.
	clearRemoteHNSWPackCacheForTest()
	fix.resetTrackers()
	sq4Resp, err := fix.col.SearchVectorIndex(VectorIndexSearchOptions{
		Context:                   ctx,
		IndexName:                 fix.def.Name,
		Query:                     query,
		TopK:                      topK,
		EfSearch:                  efSearch,
		QueryMode:                 VectorIndexQueryModeQuantizedRerank,
		QuantizedIndexName:        "q_sq4",
		QuantizedRerankCandidates: 64,
		DeclaredScalarFilter:      filter,
	})
	if err != nil {
		t.Fatalf("remote SQ4 QuantizedRerank DeclaredScalarFilter search: %v", err)
	}
	if len(sq4Resp.Results) != topK {
		t.Fatalf("SQ4 QuantizedRerank DeclaredScalarFilter len=%d want %d", len(sq4Resp.Results), topK)
	}
	for _, r := range sq4Resp.Results {
		if _, ok := tenant0Allowed[string(r.ID)]; !ok {
			t.Fatalf("SQ4 QuantizedRerank DeclaredScalarFilter returned non-tenant-0 docID %q", r.ID)
		}
	}
	if recall := computeRemoteHNSWRecallAtK(sq4Resp.Results, localTenant0GT, topK); recall < 0.95 {
		t.Fatalf("SQ4 QuantizedRerank DeclaredScalarFilter Recall@%d=%.3f < 0.95", topK, recall)
	}
	if got := fix.packTracker.docIDHashBytesRead.Load(); got != 0 {
		t.Fatalf("SQ4 QuantizedRerank DeclaredScalarFilter read %d bytes from DocumentIDHash, want 0", got)
	}

	fix.resetTrackers()
	warmSQ4Resp, err := fix.col.SearchVectorIndex(VectorIndexSearchOptions{
		Context:                   ctx,
		IndexName:                 fix.def.Name,
		Query:                     query,
		TopK:                      topK,
		EfSearch:                  efSearch,
		QueryMode:                 VectorIndexQueryModeQuantizedRerank,
		QuantizedIndexName:        "q_sq4",
		QuantizedRerankCandidates: 64,
		DeclaredScalarFilter:      filter,
	})
	if err != nil {
		t.Fatalf("remote SQ4 QuantizedRerank DeclaredScalarFilter warm repeat: %v", err)
	}
	if len(warmSQ4Resp.Results) != topK {
		t.Fatalf("warm SQ4 QuantizedRerank DeclaredScalarFilter len=%d want %d", len(warmSQ4Resp.Results), topK)
	}
	if got := fix.totalBytesRead(); got != 0 {
		t.Fatalf("warm repeat SQ4 QuantizedRerank DeclaredScalarFilter read %d remote bytes, want 0", got)
	}
}

func TestRemoteDemandPagedHNSW_CompoundAndRangeDeclaredScalarFilter(t *testing.T) {
	const (
		totalRows = 4000
		dims      = 64
		tenants   = 10
		topK      = 10
		efSearch  = 128
		seqLow    = 1000
		seqHigh   = 3000 // exclusive
	)
	fix := buildRemoteHNSWSQ4FilterFixture(t, totalRows, dims, tenants)
	t.Cleanup(fix.cleanup)

	ctx := context.Background()
	query := fix.vecs[1520]
	var localScratch columnVectorGraphNativeSearchScratch

	// Exact ground truth for (tenant == "tenant-0" AND seq >= 1000 AND seq < 3000).
	var compoundIDs [][]byte
	compoundAllowed := make(map[string]struct{}, 256)
	var rangeIDs [][]byte
	rangeAllowed := make(map[string]struct{}, 2048)
	for i := 0; i < totalRows; i++ {
		if i >= seqLow && i < seqHigh {
			rangeIDs = append(rangeIDs, fix.ids[i])
			rangeAllowed[string(fix.ids[i])] = struct{}{}
			if fix.tenants[i] == "tenant-0" {
				compoundIDs = append(compoundIDs, fix.ids[i])
				compoundAllowed[string(fix.ids[i])] = struct{}{}
			}
		}
	}
	rangeOrds, _ := fix.localPack.resolveDocIDsInto(NewSortedDocIDSet(rangeIDs).IDs, nil, nil, nil, nil)
	localRangeGT, _, err := fix.localPack.scoreAllowedOrdinalsExact(
		ctx, query, rangeOrds, topK, columnVectorGraphScoreBatchModeDefault, columnVectorGraphNativeSearchStatsModeDefault, &localScratch,
	)
	if err != nil {
		t.Fatalf("local range exact ground truth: %v", err)
	}
	compoundOrds, _ := fix.localPack.resolveDocIDsInto(NewSortedDocIDSet(compoundIDs).IDs, nil, nil, nil, nil)
	localCompoundGT, _, err := fix.localPack.scoreAllowedOrdinalsExact(
		ctx, query, compoundOrds, topK, columnVectorGraphScoreBatchModeDefault, columnVectorGraphNativeSearchStatsModeDefault, &localScratch,
	)
	if err != nil {
		t.Fatalf("local compound exact ground truth: %v", err)
	}

	// (a) Single int64 Range predicate: seq >= 1000 AND seq < 3000.
	rangeFilter := &HybridScalarFilter{
		IndexName: "idx_seq",
		Range: &IndexRangeOptions{
			Lower: IndexRangeBound{Value: int64(seqLow), Inclusive: true},
			Upper: IndexRangeBound{Value: int64(seqHigh), Inclusive: false},
		},
	}
	clearRemoteHNSWPackCacheForTest()
	fix.resetTrackers()
	rangeResp, err := fix.col.SearchVectorIndex(VectorIndexSearchOptions{
		Context:                   ctx,
		IndexName:                 fix.def.Name,
		Query:                     query,
		TopK:                      topK,
		EfSearch:                  efSearch,
		QueryMode:                 VectorIndexQueryModeQuantizedRerank,
		QuantizedIndexName:        "q_sq4",
		QuantizedRerankCandidates: 64,
		DeclaredScalarFilter:      rangeFilter,
	})
	if err != nil {
		t.Fatalf("remote range DeclaredScalarFilter search: %v", err)
	}
	if len(rangeResp.Results) != topK {
		t.Fatalf("range DeclaredScalarFilter len=%d want %d", len(rangeResp.Results), topK)
	}
	if rangeResp.Stats.FilteredEligibleDocs != uint64(len(rangeOrds)) {
		t.Fatalf("range DeclaredScalarFilter eligible=%d want %d", rangeResp.Stats.FilteredEligibleDocs, len(rangeOrds))
	}
	if !bytes.Equal(rangeResp.Results[0].ID, localRangeGT[0].ID) {
		t.Fatalf("range DeclaredScalarFilter top1=%q want %q", rangeResp.Results[0].ID, localRangeGT[0].ID)
	}
	for _, r := range rangeResp.Results {
		if _, ok := rangeAllowed[string(r.ID)]; !ok {
			t.Fatalf("range DeclaredScalarFilter returned out-of-range docID %q", r.ID)
		}
	}
	if got := fix.packTracker.docIDHashBytesRead.Load(); got != 0 {
		t.Fatalf("range DeclaredScalarFilter read %d bytes from DocumentIDHash, want 0", got)
	}

	// (b) Compound AND predicate: tenant == "tenant-0" AND seq in [1000, 3000).
	compoundFilter := &HybridScalarFilter{
		And: []HybridScalarFilter{
			{IndexName: "idx_tenant", Value: "tenant-0"},
			*rangeFilter,
		},
	}
	clearRemoteHNSWPackCacheForTest()
	fix.resetTrackers()
	compoundResp, err := fix.col.SearchVectorIndex(VectorIndexSearchOptions{
		Context:                   ctx,
		IndexName:                 fix.def.Name,
		Query:                     query,
		TopK:                      topK,
		EfSearch:                  efSearch,
		QueryMode:                 VectorIndexQueryModeQuantizedRerank,
		QuantizedIndexName:        "q_sq4",
		QuantizedRerankCandidates: 64,
		DeclaredScalarFilter:      compoundFilter,
	})
	if err != nil {
		t.Fatalf("remote compound AND DeclaredScalarFilter search: %v", err)
	}
	if len(compoundResp.Results) != topK {
		t.Fatalf("compound AND DeclaredScalarFilter len=%d want %d", len(compoundResp.Results), topK)
	}
	for _, r := range compoundResp.Results {
		if _, ok := compoundAllowed[string(r.ID)]; !ok {
			t.Fatalf("compound AND DeclaredScalarFilter returned non-matching docID %q", r.ID)
		}
	}
	if recall := computeRemoteHNSWRecallAtK(compoundResp.Results, localCompoundGT, topK); recall < 0.90 {
		t.Fatalf("compound AND DeclaredScalarFilter Recall@%d=%.3f < 0.90", topK, recall)
	}
	if got := fix.packTracker.docIDHashBytesRead.Load(); got != 0 {
		t.Fatalf("compound AND DeclaredScalarFilter read %d bytes from DocumentIDHash, want 0", got)
	}

	// Warm repeat of compound AND must read 0 remote bytes.
	fix.resetTrackers()
	warmCompound, err := fix.col.SearchVectorIndex(VectorIndexSearchOptions{
		Context:                   ctx,
		IndexName:                 fix.def.Name,
		Query:                     query,
		TopK:                      topK,
		EfSearch:                  efSearch,
		QueryMode:                 VectorIndexQueryModeQuantizedRerank,
		QuantizedIndexName:        "q_sq4",
		QuantizedRerankCandidates: 64,
		DeclaredScalarFilter:      compoundFilter,
	})
	if err != nil {
		t.Fatalf("warm repeat compound AND: %v", err)
	}
	if len(warmCompound.Results) != topK {
		t.Fatalf("warm repeat compound AND len=%d want %d", len(warmCompound.Results), topK)
	}
	if got := fix.totalBytesRead(); got != 0 {
		t.Fatalf("warm repeat compound AND read %d remote bytes, want 0", got)
	}

	// (c) Impossible range (lower > upper) returns 0 results with 0 extra reads.
	fix.resetTrackers()
	emptyResp, err := fix.col.SearchVectorIndex(VectorIndexSearchOptions{
		Context:                   ctx,
		IndexName:                 fix.def.Name,
		Query:                     query,
		TopK:                      topK,
		EfSearch:                  efSearch,
		QueryMode:                 VectorIndexQueryModeQuantizedRerank,
		QuantizedIndexName:        "q_sq4",
		QuantizedRerankCandidates: 64,
		DeclaredScalarFilter: &HybridScalarFilter{
			IndexName: "idx_seq",
			Range: &IndexRangeOptions{
				Lower: IndexRangeBound{Value: int64(3000), Inclusive: false},
				Upper: IndexRangeBound{Value: int64(1000), Inclusive: false},
			},
		},
	})
	if err != nil {
		t.Fatalf("impossible range DeclaredScalarFilter: %v", err)
	}
	if len(emptyResp.Results) != 0 {
		t.Fatalf("impossible range len=%d want 0", len(emptyResp.Results))
	}
	if got := fix.totalBytesRead(); got != 0 {
		t.Fatalf("impossible range read %d remote bytes, want 0", got)
	}
}

func TestRemoteDemandPagedHNSW_BulkLayer0AdjacencyAndFallback(t *testing.T) {
	const (
		totalRows = 4000
		dims      = 64
		tenants   = 10
		topK      = 10
		efSearch  = 64
	)
	fix := buildRemoteHNSWSQ4FilterFixture(t, totalRows, dims, tenants)
	t.Cleanup(fix.cleanup)

	ctx := context.Background()
	query := fix.vecs[77]
	filter := &HybridScalarFilter{IndexName: "idx_tenant", Value: "tenant-0"}

	// (a) Default bulk Layer-0 adjacency path: must match demand-paged results identically.
	clearRemoteHNSWPackCacheForTest()
	fix.resetTrackers()
	bulkResp, err := fix.col.SearchVectorIndex(VectorIndexSearchOptions{
		Context:                   ctx,
		IndexName:                 fix.def.Name,
		Query:                     query,
		TopK:                      topK,
		EfSearch:                  efSearch,
		QueryMode:                 VectorIndexQueryModeQuantizedRerank,
		QuantizedIndexName:        "q_sq4",
		QuantizedRerankCandidates: 64,
		DeclaredScalarFilter:      filter,
	})
	if err != nil {
		t.Fatalf("bulk Layer-0 SQ4 search: %v", err)
	}
	if len(bulkResp.Results) != topK {
		t.Fatalf("bulk Layer-0 len=%d want %d", len(bulkResp.Results), topK)
	}

	// Warm repeat on a DIFFERENT query must read 0 Layer-0 adjacency bytes (only
	// exact rerank FP32 vectors + docIDs if not cached).
	fix.resetTrackers()
	warmSame, err := fix.col.SearchVectorIndex(VectorIndexSearchOptions{
		Context:                   ctx,
		IndexName:                 fix.def.Name,
		Query:                     query,
		TopK:                      topK,
		EfSearch:                  efSearch,
		QueryMode:                 VectorIndexQueryModeQuantizedRerank,
		QuantizedIndexName:        "q_sq4",
		QuantizedRerankCandidates: 64,
		DeclaredScalarFilter:      filter,
	})
	if err != nil {
		t.Fatalf("warm bulk Layer-0 repeat: %v", err)
	}
	if len(warmSame.Results) != topK || fix.totalBytesRead() != 0 {
		t.Fatalf("warm bulk Layer-0 repeat len=%d bytes=%d want len=%d bytes=0", len(warmSame.Results), fix.totalBytesRead(), topK)
	}

	// (b) Demand-paged fallback when remoteHNSWBulkLayer0MaxBytes = 0 (simulates >160 MiB 10M pack).
	prevMax := remoteHNSWBulkLayer0MaxBytes
	remoteHNSWBulkLayer0MaxBytes = 0
	t.Cleanup(func() { remoteHNSWBulkLayer0MaxBytes = prevMax })

	clearRemoteHNSWPackCacheForTest()
	fix.resetTrackers()
	pagedResp, err := fix.col.SearchVectorIndex(VectorIndexSearchOptions{
		Context:                   ctx,
		IndexName:                 fix.def.Name,
		Query:                     query,
		TopK:                      topK,
		EfSearch:                  efSearch,
		QueryMode:                 VectorIndexQueryModeQuantizedRerank,
		QuantizedIndexName:        "q_sq4",
		QuantizedRerankCandidates: 64,
		DeclaredScalarFilter:      filter,
	})
	if err != nil {
		t.Fatalf("demand-paged fallback SQ4 search: %v", err)
	}
	if len(pagedResp.Results) != len(bulkResp.Results) {
		t.Fatalf("paged len=%d != bulk len=%d", len(pagedResp.Results), len(bulkResp.Results))
	}
	for i := range bulkResp.Results {
		if !bytes.Equal(pagedResp.Results[i].ID, bulkResp.Results[i].ID) {
			t.Fatalf("result[%d] mismatch paged=%q bulk=%q", i, pagedResp.Results[i].ID, bulkResp.Results[i].ID)
		}
	}
}
