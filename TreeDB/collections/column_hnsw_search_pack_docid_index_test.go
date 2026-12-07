package collections

import (
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"math/rand"
	"slices"
	"sync"
	"testing"

	"github.com/snissn/gomap/TreeDB/internal/mappedresource"
)

func TestColumnHNSWSearchPackDocIDIndexEdgeCases(t *testing.T) {
	// Build a synthetic pack with unsorted docIDs, including a duplicate docID
	// ("dup-id") at two ordinals, and test both single-chunk and multi-chunk views.
	rawIDs := []string{"doc-003", "doc-001", "dup-id", "doc-004", "dup-id", "doc-002"}
	var idBytes []byte
	offsets := make([]uint64, len(rawIDs)+1)
	for i, s := range rawIDs {
		offsets[i] = uint64(len(idBytes))
		idBytes = append(idBytes, s...)
	}
	offsets[len(rawIDs)] = uint64(len(idBytes))

	docIDHash := buildColumnHNSWSearchPackDocIDHashTable(len(rawIDs), offsets, idBytes)

	makeSingleChunkPack := func() *columnHNSWSearchPackPreparedView {
		return &columnHNSWSearchPackPreparedView{
			Header:                 columnHNSWSearchPackHeader{Rows: len(rawIDs)},
			DocumentIDOffsets:      offsets,
			DocumentIDBytes:        idBytes,
			DocumentIDHash:         docIDHash,
			documentIDOffsetChunks: newColumnHNSWSearchPackPreparedChunks([][]uint64{offsets}),
			documentIDByteChunks:   newColumnHNSWSearchPackPreparedChunks([][]byte{idBytes}),
			documentIDHashChunks:   newColumnHNSWSearchPackPreparedChunks([][]uint64{docIDHash}),
		}
	}

	makeMultiChunkPack := func() *columnHNSWSearchPackPreparedView {
		// Split offsets and hash table into two chunks to force the non-single-chunk path.
		split := 3
		off1 := append([]uint64(nil), offsets[:split]...)
		off2 := append([]uint64(nil), offsets[split:]...)
		hSplit := len(docIDHash) / 2
		h1 := append([]uint64(nil), docIDHash[:hSplit]...)
		h2 := append([]uint64(nil), docIDHash[hSplit:]...)
		return &columnHNSWSearchPackPreparedView{
			Header:                 columnHNSWSearchPackHeader{Rows: len(rawIDs)},
			documentIDOffsetChunks: newColumnHNSWSearchPackPreparedChunks([][]uint64{off1, off2}),
			documentIDByteChunks:   newColumnHNSWSearchPackPreparedChunks([][]byte{idBytes}),
			documentIDHashChunks:   newColumnHNSWSearchPackPreparedChunks([][]uint64{h1, h2}),
		}
	}

	makeFallbackPack := func() *columnHNSWSearchPackPreparedView {
		// Synthetic pack without DocumentIDHash exercises the graceful fallback scan.
		return &columnHNSWSearchPackPreparedView{
			Header:                 columnHNSWSearchPackHeader{Rows: len(rawIDs)},
			DocumentIDOffsets:      offsets,
			DocumentIDBytes:        idBytes,
			documentIDOffsetChunks: newColumnHNSWSearchPackPreparedChunks([][]uint64{offsets}),
			documentIDByteChunks:   newColumnHNSWSearchPackPreparedChunks([][]byte{idBytes}),
		}
	}

	for _, tc := range []struct {
		name string
		pack *columnHNSWSearchPackPreparedView
	}{
		{"single_chunk", makeSingleChunkPack()},
		{"multi_chunk", makeMultiChunkPack()},
		{"fallback_no_hash", makeFallbackPack()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Unsorted allowIDs with duplicates and missing IDs.
			allow := [][]byte{
				[]byte("doc-004"),
				[]byte("missing-1"),
				[]byte("dup-id"),
				[]byte("doc-001"),
				[]byte("dup-id"), // duplicate in allowIDs
				[]byte("doc-004"),
				[]byte("missing-2"),
			}
			// Tombstone ordinal 2 (first "dup-id") and exclude "doc-001".
			tombstones := []uint64{1 << 2}
			excluded := map[string]struct{}{"doc-001": {}}

			ords, bits := tc.pack.resolveDocIDsInto(allow, tombstones, excluded, nil, nil)
			slices.Sort(ords)
			want := []uint32{3, 4} // ord 3 ("doc-004") and ord 4 (second "dup-id")
			if !slices.Equal(ords, want) {
				t.Fatalf("ordinals=%v want %v", ords, want)
			}
			for ord := 0; ord < len(rawIDs); ord++ {
				gotBit := onlineBitsetContains(bits, ord)
				wantBit := ord == 3 || ord == 4
				if gotBit != wantBit {
					t.Fatalf("bitmap[%d]=%v want %v", ord, gotBit, wantBit)
				}
			}
		})
	}
}

func TestSearchVectorIndexFilteredConcurrentPooledScratchIsolation(t *testing.T) {
	ctx := context.Background()
	const (
		totalRows = 400
		dims      = 32
		topK      = 10
	)
	rng := rand.New(rand.NewSource(9001))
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
		docs[i] = encodeFilteredVectorTestDoc(t, DocumentFormatJSON, string(ids[i]), fmt.Sprintf("b%d", i%8), i, "body", v)
	}

	def := VectorIndexDefinition{
		Name:           "emb_idx",
		Field:          "embedding",
		Dimensions:     dims,
		Metric:         VectorMetricCosine,
		M:              16,
		EfConstruction: 64,
		EfSearch:       64,
		Encoding:       VectorIndexEncodingFloat32,
		Strategy:       VectorIndexStrategyColumnGraph,
		QuantizedIndexes: []QuantizedVectorIndexDefinition{
			{Name: "scalar_u8", Codec: QuantizedVectorCodecScalarU8, Version: 1},
		},
	}
	_, d, col, def := openColumnGraphRebuildTestCollectionWithDefV2A(t, t.TempDir(), def, nil)
	defer func() {
		_ = col.manager.Close()
		_ = d.Close()
	}()
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if _, err := col.RebuildVectorIndex(def.Name); err != nil {
		t.Fatalf("RebuildVectorIndex: %v", err)
	}

	// Force lower exact threshold so concurrent goroutines exercise both
	// ExactBitmap and BitmapGatedHNSW routes simultaneously through the shared pool.
	prevThresh := filteredVectorExactBitmapThresholdForTest
	filteredVectorExactBitmapThresholdForTest = 40
	t.Cleanup(func() { filteredVectorExactBitmapThresholdForTest = prevThresh })

	// Create 8 disjoint bucket allow-sets (50 docs each) + 8 small subsets (20 docs each),
	// intentionally passing unsorted/duplicated IDs on half of them.
	type workerCase struct {
		allowSet SortedDocIDSet
		allowed  map[string]struct{}
		query    []float32
	}
	cases := make([]workerCase, 16)
	for w := 0; w < 16; w++ {
		bucket := w % 8
		small := w >= 8
		var subset [][]byte
		allowed := make(map[string]struct{})
		for i := 0; i < totalRows; i++ {
			if i%8 != bucket {
				continue
			}
			if small && len(subset) >= 20 {
				break
			}
			subset = append(subset, ids[i])
			allowed[string(ids[i])] = struct{}{}
		}
		var set SortedDocIDSet
		if w%2 == 0 {
			set = NewSortedDocIDSet(subset)
		} else {
			// Unsorted + duplicated IDs directly in SortedDocIDSet.IDs.
			unsorted := make([][]byte, 0, len(subset)+2)
			for i := len(subset) - 1; i >= 0; i-- {
				unsorted = append(unsorted, subset[i])
			}
			unsorted = append(unsorted, subset[0], []byte("nonexistent-doc"))
			set = SortedDocIDSet{IDs: unsorted}
		}
		cases[w] = workerCase{allowSet: set, allowed: allowed, query: vecs[(w*17)%totalRows]}
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 16)
	for w := 0; w < 16; w++ {
		tc := cases[w]
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for iter := 0; iter < 40; iter++ {
				resp, err := col.SearchVectorIndexFiltered(ctx, VectorIndexSearchOptions{
					IndexName:                 def.Name,
					Query:                     tc.query,
					TopK:                      topK,
					EfSearch:                  64,
					QueryMode:                 VectorIndexQueryModeQuantizedRerank,
					QuantizedIndexName:        "scalar_u8",
					QuantizedRerankCandidates: 32,
				}, tc.allowSet)
				if err != nil {
					errCh <- fmt.Errorf("worker %d iter %d: %w", worker, iter, err)
					return
				}
				if len(resp.Results) != topK {
					errCh <- fmt.Errorf("worker %d iter %d: len=%d want %d", worker, iter, len(resp.Results), topK)
					return
				}
				seen := make(map[string]struct{}, len(resp.Results))
				for _, r := range resp.Results {
					id := string(r.ID)
					if _, ok := tc.allowed[id]; !ok {
						errCh <- fmt.Errorf("worker %d iter %d: leaked disallowed doc %q", worker, iter, id)
						return
					}
					if _, dup := seen[id]; dup {
						errCh <- fmt.Errorf("worker %d iter %d: duplicate doc %q", worker, iter, id)
						return
					}
					seen[id] = struct{}{}
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func TestColumnHNSWSearchPackDocIDHashPersistedAndCorruptFailClosed(t *testing.T) {
	raw := testColumnHNSWSearchPackRaw2312(t)
	base := testColumnHNSWSearchPackInput2312().BaseIdentity

	view, _ := testColumnHNSWSearchPackPreparedViewFromBytes2314(t, raw, mappedresource.SourceHeapCopy, base)
	defer func() { _ = view.Close() }()

	wantCap := int(columnHNSWSearchPackDocIDHashTableCap(view.Header.Rows))
	if len(view.DocumentIDHash) != wantCap {
		t.Fatalf("DocumentIDHash len=%d want %d", len(view.DocumentIDHash), wantCap)
	}
	ords, bits := view.resolveDocIDsInto([][]byte{[]byte("doc-c"), []byte("missing"), []byte("doc-a")}, nil, nil, nil, nil)
	slices.Sort(ords)
	if !slices.Equal(ords, []uint32{0, 2}) {
		t.Fatalf("ordinals=%v want [0 2]", ords)
	}
	if !onlineBitsetContains(bits, 0) || onlineBitsetContains(bits, 1) || !onlineBitsetContains(bits, 2) {
		t.Fatalf("unexpected bitmap=%#x", bits)
	}

	// Corrupt hash section with an out-of-range ordinal -> must fail closed.
	badOrd := testColumnHNSWSearchPackMutateSectionPayload2312(raw, columnHNSWSearchPackSectionDocumentIDHash, 0, func(payload []byte) {
		binary.LittleEndian.PutUint64(payload[0:8], (uint64(1)<<32)|uint64(view.Header.Rows+5))
	})
	if _, err := decodeColumnHNSWSearchPack(badOrd, columnHNSWSearchPackDecodeOptions{ExpectedBaseIdentity: base}); err == nil {
		t.Fatal("expected out-of-range ordinal in document_id_hash to fail closed")
	}

	// Corrupt hash section with no empty slots -> must fail closed (prevents probe infinite loop).
	noEmpty := testColumnHNSWSearchPackMutateSectionPayload2312(raw, columnHNSWSearchPackSectionDocumentIDHash, 0, func(payload []byte) {
		for off := 0; off+8 <= len(payload); off += 8 {
			binary.LittleEndian.PutUint64(payload[off:off+8], (uint64(1)<<32)|1)
		}
	})
	if _, err := decodeColumnHNSWSearchPack(noEmpty, columnHNSWSearchPackDecodeOptions{ExpectedBaseIdentity: base}); err == nil {
		t.Fatal("expected full document_id_hash table with no empty slot to fail closed")
	}
}

func TestColumnHNSWSearchPackDocIDHashPersistedReopen(t *testing.T) {
	ctx := context.Background()
	const (
		totalRows = 160
		dims      = 32
		topK      = 8
	)
	rng := rand.New(rand.NewSource(4242))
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
		ids[i] = []byte(fmt.Sprintf("reopen-doc-%05d", i))
		docs[i] = encodeFilteredVectorTestDoc(t, DocumentFormatJSON, string(ids[i]), fmt.Sprintf("b%d", i%4), i, "body", v)
	}

	def := VectorIndexDefinition{
		Name:           "emb_reopen_idx",
		Field:          "embedding",
		Dimensions:     dims,
		Metric:         VectorMetricCosine,
		M:              16,
		EfConstruction: 64,
		EfSearch:       64,
		Encoding:       VectorIndexEncodingFloat32,
		Strategy:       VectorIndexStrategyColumnGraph,
		QuantizedIndexes: []QuantizedVectorIndexDefinition{
			{Name: "scalar_u8", Codec: QuantizedVectorCodecScalarU8, Version: 1},
		},
	}

	dir := t.TempDir()
	_, d1, col1, def := openColumnGraphRebuildTestCollectionWithDefV2A(t, dir, def, nil)
	if _, err := col1.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if _, err := col1.RebuildVectorIndex(def.Name); err != nil {
		t.Fatalf("RebuildVectorIndex: %v", err)
	}

	prevThresh := filteredVectorExactBitmapThresholdForTest
	filteredVectorExactBitmapThresholdForTest = 24
	t.Cleanup(func() { filteredVectorExactBitmapThresholdForTest = prevThresh })

	// Build both a small allow-set (ExactBitmap) and larger allow-set (BitmapGatedHNSW).
	var smallIDs, largeIDs [][]byte
	for i := 0; i < totalRows; i++ {
		if i%4 == 1 {
			largeIDs = append(largeIDs, ids[i])
			if len(smallIDs) < 16 {
				smallIDs = append(smallIDs, ids[i])
			}
		}
	}
	smallSet := NewSortedDocIDSet(smallIDs)
	largeSet := NewSortedDocIDSet(largeIDs)
	query := vecs[1]

	runSearch := func(c *Collection, mode VectorIndexQueryMode, qName string, allow SortedDocIDSet) []string {
		t.Helper()
		opts := VectorIndexSearchOptions{
			IndexName:          def.Name,
			Query:              query,
			TopK:               topK,
			EfSearch:           64,
			QueryMode:          mode,
			QuantizedIndexName: qName,
		}
		if mode == VectorIndexQueryModeQuantizedRerank {
			opts.QuantizedRerankCandidates = 32
		}
		resp, err := c.SearchVectorIndexFiltered(ctx, opts, allow)
		if err != nil {
			t.Fatalf("SearchVectorIndexFiltered(mode=%v, allow=%d): %v", mode, len(allow.IDs), err)
		}
		if len(resp.Results) != topK {
			t.Fatalf("SearchVectorIndexFiltered(mode=%v, allow=%d) len=%d want %d", mode, len(allow.IDs), len(resp.Results), topK)
		}
		out := make([]string, len(resp.Results))
		for i, r := range resp.Results {
			out[i] = string(r.ID)
		}
		return out
	}

	wantExactSmall := runSearch(col1, VectorIndexQueryModeExact, "", smallSet)
	wantExactLarge := runSearch(col1, VectorIndexQueryModeExact, "", largeSet)
	wantQuantLarge := runSearch(col1, VectorIndexQueryModeQuantizedRerank, "scalar_u8", largeSet)

	if err := col1.manager.Close(); err != nil {
		t.Fatalf("close manager before reopen: %v", err)
	}
	if err := d1.Close(); err != nil {
		t.Fatalf("close db before reopen: %v", err)
	}

	// Reopen from disk without rebuilding and verify the persisted document_id_hash
	// section loads cleanly and produces identical filtered ANN results.
	d2 := openCollectionCommandWALDB(t, dir)
	col2, err := NewCollectionManager(d2).OpenCollection("docs")
	if err != nil {
		_ = d2.Close()
		t.Fatalf("OpenCollection after reopen: %v", err)
	}
	defer func() {
		_ = col2.manager.Close()
		_ = d2.Close()
	}()

	gotExactSmall := runSearch(col2, VectorIndexQueryModeExact, "", smallSet)
	gotExactLarge := runSearch(col2, VectorIndexQueryModeExact, "", largeSet)
	gotQuantLarge := runSearch(col2, VectorIndexQueryModeQuantizedRerank, "scalar_u8", largeSet)

	if !slices.Equal(gotExactSmall, wantExactSmall) {
		t.Fatalf("reopen exact small mismatch: got=%v want=%v", gotExactSmall, wantExactSmall)
	}
	if !slices.Equal(gotExactLarge, wantExactLarge) {
		t.Fatalf("reopen exact large mismatch: got=%v want=%v", gotExactLarge, wantExactLarge)
	}
	if !slices.Equal(gotQuantLarge, wantQuantLarge) {
		t.Fatalf("reopen quantized large mismatch: got=%v want=%v", gotQuantLarge, wantQuantLarge)
	}

	// Verify the reopened cached search pack actually loaded the persisted
	// document_id_hash section with the expected capacity.
	searcher, err := col2.OpenVectorIndexSearcher(VectorIndexSearcherOptions{IndexName: def.Name})
	if err != nil {
		t.Fatalf("OpenVectorIndexSearcher after reopen: %v", err)
	}
	defer func() { _ = searcher.Close() }()
	pack, _, ok := searcher.hnswSearchPackSearchWithBufferRoute(columnVectorGraphNativeSearchQueryModeExact, columnVectorGraphNativeSearchStatsModeMinimal)
	if !ok || pack == nil {
		t.Fatal("expected prepared HNSW search pack after reopen")
	}
	wantCap := columnHNSWSearchPackDocIDHashTableCap(totalRows)
	gotCap := uint64(len(pack.DocumentIDHash))
	if gotCap == 0 {
		gotCap = uint64(pack.documentIDHashChunks.length)
	}
	if gotCap != wantCap {
		t.Fatalf("reopened pack document_id_hash cap=%d want %d", gotCap, wantCap)
	}
}
