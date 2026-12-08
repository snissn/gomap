package collections

import (
	"context"
	"fmt"
	"io"
	"math"
	"slices"
	"unsafe"

	internalcrc "github.com/snissn/gomap/TreeDB/internal/crc"
	"github.com/snissn/gomap/TreeDB/internal/quantizedasset"
	"github.com/snissn/gomap/TreeDB/internal/remotecolumn"
	"github.com/snissn/gomap/TreeDB/internal/typedcolumn"
	"github.com/snissn/gomap/TreeDB/internal/vectorops"
)

const (
	remoteHNSWSQ4ChunkBytes      = 2 << 20   // 2 MiB parallel burst chunks for remote SQ4 bulk load
	remoteHNSWSQ4LargeChunkBytes = 4 << 20   // 4 MiB chunks for >128 MiB SQ4 assets (e.g. 10M docs)
	remoteHNSWSQ4LargeThreshold  = 128 << 20 // 128 MiB threshold for 4 MiB burst chunks
	remoteHNSWSQ4MinRerankK      = 32
)

// remoteHNSWBulkLayer0MaxBytes caps eager parallel bulk prefetch of Layer-0
// adjacency during remote quantized search. Packs at or below this threshold
// (e.g. <= 1M-1.5M docs, ~100-128 MiB Layer-0) stream Layer-0 adjacency in
// parallel with SQ4 so traversal executes with 0 graph S3 GETs; larger packs
// (e.g. 10M docs) stay demand-paged per wavefront. Var for test override.
var remoteHNSWBulkLayer0MaxBytes int64 = 160 << 20

type remoteHNSWLayer0BulkEntry struct {
	ready  chan struct{}
	loaded bool
	err    error
}

type remoteHNSWSQ4CacheKey struct {
	quantizedName string
	ref           ColumnAssetRef
}

type remoteHNSWSQ4Asset struct {
	qdef         QuantizedVectorIndexDefinition
	prepared     *quantizedasset.Prepared
	rotationPlan *vectorops.FWHTRotationPlan
}

type remoteHNSWSQ4CacheEntry struct {
	ready    chan struct{}
	asset    *remoteHNSWSQ4Asset
	eligible bool
	err      error
}

// resolveRemoteSQ4AssetForQuery resolves an eligible SQ4 v1 quantized asset
// from the already-loaded snapshot state. Returns ok=false when the request is
// not an SQ4 v1 asset or cannot be mapped to a segment path, allowing clean
// fallback to the standard search path.
func (c *Collection) resolveRemoteSQ4AssetForQuery(
	def VectorIndexDefinition,
	state columnVectorIndexStateSnapshot,
	quantizedName string,
) (QuantizedVectorIndexDefinition, columnVectorGraphQuantizedAssetSet, string, bool) {
	qdef, ok := findQuantizedVectorIndex(def, quantizedName)
	if !ok || qdef.Codec != QuantizedVectorCodecSQ4 || qdef.Version != 1 {
		return QuantizedVectorIndexDefinition{}, columnVectorGraphQuantizedAssetSet{}, "", false
	}
	sets := columnVectorGraphQuantizedAssetSetsByName(state, def)
	qSet, ok := sets[qdef.Name]
	if !ok || !qSet.HasCodes {
		return QuantizedVectorIndexDefinition{}, columnVectorGraphQuantizedAssetSet{}, "", false
	}
	sq4Path, err := columnAssetSegmentPath(c.db.ColumnAssetRootDir(), qSet.Codes.Ref)
	if err != nil || sq4Path == "" {
		return QuantizedVectorIndexDefinition{}, columnVectorGraphQuantizedAssetSet{}, "", false
	}
	return qdef, qSet, sq4Path, true
}

// getOrLoadRemoteSQ4Asset bulk-loads and caches the compact SQ4 asset once per
// (quantizedName, ref) on the pack handle using singleflight with
// context.WithoutCancel and its own remotecolumn lease.
func (h *remoteHNSWPackHandle) getOrLoadRemoteSQ4Asset(
	ctx context.Context,
	sq4Path string,
	def VectorIndexDefinition,
	graph columnVectorGraphManifestSnapshot,
	qdef QuantizedVectorIndexDefinition,
	qSet columnVectorGraphQuantizedAssetSet,
) (*remoteHNSWSQ4Asset, bool, error) {
	key := remoteHNSWSQ4CacheKey{
		quantizedName: qdef.Name,
		ref:           qSet.Codes.Ref,
	}

	h.sq4Mu.Lock()
	entry, ok := h.sq4Cache[key]
	if !ok {
		entry = &remoteHNSWSQ4CacheEntry{ready: make(chan struct{})}
		h.sq4Cache[key] = entry
		loadCtx := context.WithoutCancel(ctx)
		go func() {
			var (
				loaded   *remoteHNSWSQ4Asset
				eligible bool
				err      error
			)
			lease, acquired := remotecolumn.Acquire(sq4Path)
			if !acquired || lease.Reader() == nil {
				if lease != nil {
					_ = lease.Release()
				}
				eligible = false
			} else {
				defer func() { _ = lease.Release() }()
				loaded, eligible, err = loadRemoteSQ4Asset(loadCtx, lease.Reader(), lease.Size(), h.header.Rows, def, graph, qdef, qSet)
			}
			entry.asset = loaded
			entry.eligible = eligible
			entry.err = err
			// Delete failed or ineligible entries BEFORE closing entry.ready
			// so newcomers never observe a stale failed entry.
			if err != nil || !eligible {
				h.sq4Mu.Lock()
				if h.sq4Cache[key] == entry {
					delete(h.sq4Cache, key)
				}
				h.sq4Mu.Unlock()
			}
			close(entry.ready)
		}()
	}
	h.sq4Mu.Unlock()

	select {
	case <-entry.ready:
		return entry.asset, entry.eligible, entry.err
	case <-ctx.Done():
		return nil, true, ctx.Err()
	}
}

func loadRemoteSQ4Asset(
	ctx context.Context,
	reader io.ReaderAt,
	remoteSize int64,
	expectedRows int,
	def VectorIndexDefinition,
	graph columnVectorGraphManifestSnapshot,
	qdef QuantizedVectorIndexDefinition,
	qSet columnVectorGraphQuantizedAssetSet,
) (*remoteHNSWSQ4Asset, bool, error) {
	ref := qSet.Codes.Ref
	if ref.Offset < 0 || ref.Length <= 0 || (remoteSize > 0 && ref.Offset > remoteSize-ref.Length) {
		return nil, true, fmt.Errorf("collections: remote sq4 asset %q range [%d,+%d) exceeds remote size=%d", qdef.Name, ref.Offset, ref.Length, remoteSize)
	}

	chunkBytes := int64(remoteHNSWSQ4ChunkBytes)
	if ref.Length > remoteHNSWSQ4LargeThreshold {
		chunkBytes = remoteHNSWSQ4LargeChunkBytes
	}
	raw := make([]byte, ref.Length)
	if ref.Length <= chunkBytes {
		if err := readRemoteRanges(ctx, reader, []int64{ref.Offset}, []int64{ref.Length}, [][]byte{raw}); err != nil {
			return nil, true, fmt.Errorf("collections: remote sq4 asset %q read: %w", qdef.Name, err)
		}
	} else {
		nChunks := int((ref.Length + chunkBytes - 1) / chunkBytes)
		offsets := make([]int64, nChunks)
		lengths := make([]int64, nChunks)
		dst := make([][]byte, nChunks)
		var pos int64
		for i := 0; i < nChunks; i++ {
			chunkLen := min(chunkBytes, ref.Length-pos)
			offsets[i] = ref.Offset + pos
			lengths[i] = chunkLen
			dst[i] = raw[pos : pos+chunkLen]
			pos += chunkLen
		}
		if err := readRemoteRanges(ctx, reader, offsets, lengths, dst); err != nil {
			return nil, true, fmt.Errorf("collections: remote sq4 asset %q chunked read: %w", qdef.Name, err)
		}
	}

	// Encrypted quantized assets fall back cleanly to the standard decrypt path.
	if hasColumnAssetEncryptedEnvelope(raw) {
		return nil, false, nil
	}

	if err := verifyColumnPhysicalAssetReadChecksum(raw, ref, true); err != nil {
		return nil, true, fmt.Errorf("collections: remote sq4 asset %q checksum: %w", qdef.Name, err)
	}

	codeImage, err := typedcolumn.ParseColumnPartImage(raw)
	if err != nil {
		return nil, true, fmt.Errorf("collections: remote sq4 asset %q parse image: %w", qdef.Name, err)
	}

	prepared, err := prepareColumnVectorGraphQuantizedAssetFromImages(def, graph, qdef, qSet, codeImage, typedcolumn.ColumnPartImage{})
	if err != nil {
		return nil, true, fmt.Errorf("collections: remote sq4 asset %q prepare: %w", qdef.Name, err)
	}
	if prepared.Rows() != expectedRows {
		return nil, true, fmt.Errorf("collections: remote sq4 asset %q rows=%d want %d", qdef.Name, prepared.Rows(), expectedRows)
	}
	rotPlan, err := vectorops.NewFWHTRotationPlan(def.Dimensions, vectorops.DefaultFWHTRotationSeed)
	if err != nil {
		return nil, true, fmt.Errorf("collections: remote sq4 asset %q rotation plan: %w", qdef.Name, err)
	}

	return &remoteHNSWSQ4Asset{
		qdef:         qdef,
		prepared:     prepared,
		rotationPlan: rotPlan,
	}, true, nil
}

func prepareRemoteSQ4Scorer(
	asset *remoteHNSWSQ4Asset,
	metric VectorMetric,
	dims int,
	normalizedQuery []float32,
) (columnVectorGraphSQ4QuantizedScorer, error) {
	if asset == nil || asset.prepared == nil {
		return columnVectorGraphSQ4QuantizedScorer{}, fmt.Errorf("%w: remote sq4 asset unavailable", ErrVectorIndexSearchUnavailable)
	}
	prepared := asset.prepared
	codeRows, ok := prepared.CodeRowView(quantizedasset.RolePackedCodes)
	if !ok {
		return columnVectorGraphSQ4QuantizedScorer{}, fmt.Errorf("%w: remote sq4 %q packed code row view unavailable", ErrVectorIndexSearchUnavailable, asset.qdef.Name)
	}
	packedBytes := vectorops.SQ4PackedBytes(dims)
	codePayload, ok := codeRows.PayloadBytes()
	if !ok || len(codePayload) != prepared.Rows()*packedBytes {
		return columnVectorGraphSQ4QuantizedScorer{}, fmt.Errorf("%w: remote sq4 %q code payload len=%d want %d", ErrVectorIndexSearchUnavailable, asset.qdef.Name, len(codePayload), prepared.Rows()*packedBytes)
	}
	scalePayload, ok := prepared.Float32Payload(quantizedasset.RoleStep)
	if !ok || len(scalePayload) != prepared.Rows()*4 {
		return columnVectorGraphSQ4QuantizedScorer{}, fmt.Errorf("%w: remote sq4 %q scale payload len=%d want %d", ErrVectorIndexSearchUnavailable, asset.qdef.Name, len(scalePayload), prepared.Rows()*4)
	}
	minPayload, ok := prepared.Float32Payload(quantizedasset.RoleLower)
	if !ok || len(minPayload) != prepared.Rows()*4 {
		return columnVectorGraphSQ4QuantizedScorer{}, fmt.Errorf("%w: remote sq4 %q min payload len=%d want %d", ErrVectorIndexSearchUnavailable, asset.qdef.Name, len(minPayload), prepared.Rows()*4)
	}

	if asset.rotationPlan == nil {
		return columnVectorGraphSQ4QuantizedScorer{}, fmt.Errorf("%w: remote sq4 %q rotation plan unavailable", ErrVectorIndexSearchUnavailable, asset.qdef.Name)
	}
	if len(normalizedQuery) != dims {
		return columnVectorGraphSQ4QuantizedScorer{}, fmt.Errorf("%w: remote sq4 %q query dims=%d want %d", ErrVectorIndexSearchUnavailable, asset.qdef.Name, len(normalizedQuery), dims)
	}
	rotatedQuery := make([]float32, dims)
	asset.rotationPlan.Rotate(rotatedQuery, normalizedQuery, nil)

	var (
		queryInt8 []int8
		qScale    float64
		qSum      float64
	)
	if metric != VectorMetricL2 {
		queryInt8 = make([]int8, dims)
		var qSumInt int64
		qScale, qSumInt = vectorops.QuantizeSQ4Int8Query(queryInt8, rotatedQuery)
		qSum = float64(qSumInt)
	}

	var scales []float32
	if quantizedHalfPrecisionHostLittleEndian && len(scalePayload) > 0 && len(scalePayload)%4 == 0 && uintptr(unsafe.Pointer(unsafe.SliceData(scalePayload)))%4 == 0 {
		scales = unsafe.Slice((*float32)(unsafe.Pointer(unsafe.SliceData(scalePayload))), len(scalePayload)/4)
	}
	var mins []float32
	if quantizedHalfPrecisionHostLittleEndian && len(minPayload) > 0 && len(minPayload)%4 == 0 && uintptr(unsafe.Pointer(unsafe.SliceData(minPayload)))%4 == 0 {
		mins = unsafe.Slice((*float32)(unsafe.Pointer(unsafe.SliceData(minPayload))), len(minPayload)/4)
	}

	scorer := columnVectorGraphSQ4QuantizedScorer{
		indexName:    asset.qdef.Name,
		metric:       metric,
		dims:         dims,
		packedBytes:  packedBytes,
		codeRows:     codeRows,
		codePayload:  codePayload,
		scalePayload: scalePayload,
		scales:       scales,
		minPayload:   minPayload,
		mins:         mins,
		query:        rotatedQuery,
		queryInt8:    queryInt8,
		qScale:       qScale,
		qSum:         qSum,
	}
	if err := scorer.validatePrepared(); err != nil {
		return columnVectorGraphSQ4QuantizedScorer{}, err
	}
	return scorer, nil
}

// ensureLayer0AdjacencyBulkLoaded singleflight-loads the entire Layer-0
// adjacency neighbor array in parallel 2 MiB chunks when its byte size fits
// within remoteHNSWBulkLayer0MaxBytes, verifying CRC32 and neighbor bounds.
// When loaded, fetchLayer0Neighbors serves directly from RAM with 0 remote GETs.
func (h *remoteHNSWPackHandle) ensureLayer0AdjacencyBulkLoaded(
	ctx context.Context,
	packPath string,
) (bool, error) {
	if h.layer0BulkNeighbors.Load() != nil {
		return true, nil
	}
	if len(h.adjNeighborSecs) == 0 {
		return false, nil
	}
	sec := h.adjNeighborSecs[0]
	if sec.Length == 0 || sec.Length > uint64(remoteHNSWBulkLayer0MaxBytes) || sec.Length%4 != 0 {
		return false, nil
	}

	h.layer0BulkMu.Lock()
	if h.layer0BulkNeighbors.Load() != nil {
		h.layer0BulkMu.Unlock()
		return true, nil
	}
	entry := h.layer0BulkEntry
	if entry == nil {
		entry = &remoteHNSWLayer0BulkEntry{ready: make(chan struct{})}
		h.layer0BulkEntry = entry
		loadCtx := context.WithoutCancel(ctx)
		go func() {
			var (
				loaded bool
				err    error
			)
			lease, acquired := remotecolumn.Acquire(packPath)
			if !acquired || lease.Reader() == nil {
				if lease != nil {
					_ = lease.Release()
				}
			} else {
				defer func() { _ = lease.Release() }()
				var neighbors []uint32
				neighbors, err = h.loadLayer0AdjacencyBulk(loadCtx, lease.Reader(), sec)
				if err == nil {
					h.layer0BulkNeighbors.Store(&neighbors)
					loaded = true
				}
			}
			entry.loaded = loaded
			entry.err = err
			if err != nil || !loaded {
				h.layer0BulkMu.Lock()
				if h.layer0BulkEntry == entry {
					h.layer0BulkEntry = nil
				}
				h.layer0BulkMu.Unlock()
			}
			close(entry.ready)
		}()
	}
	h.layer0BulkMu.Unlock()

	select {
	case <-entry.ready:
		return entry.loaded, entry.err
	case <-ctx.Done():
		return false, ctx.Err()
	}
}

func (h *remoteHNSWPackHandle) loadLayer0AdjacencyBulk(
	ctx context.Context,
	reader io.ReaderAt,
	sec columnHNSWSearchPackSection,
) ([]uint32, error) {
	raw := make([]byte, sec.Length)
	chunkBytes := int64(remoteHNSWSQ4ChunkBytes)
	base := h.baseOffset + int64(sec.Offset)
	if int64(len(raw)) <= chunkBytes {
		if err := readRemoteRanges(ctx, reader, []int64{base}, []int64{int64(len(raw))}, [][]byte{raw}); err != nil {
			return nil, fmt.Errorf("collections: remote hnsw layer-0 adjacency bulk read: %w", err)
		}
	} else {
		nChunks := int((int64(len(raw)) + chunkBytes - 1) / chunkBytes)
		offsets := make([]int64, nChunks)
		lengths := make([]int64, nChunks)
		dst := make([][]byte, nChunks)
		var pos int64
		for i := 0; i < nChunks; i++ {
			chunkLen := min(chunkBytes, int64(len(raw))-pos)
			offsets[i] = base + pos
			lengths[i] = chunkLen
			dst[i] = raw[pos : pos+chunkLen]
			pos += chunkLen
		}
		if err := readRemoteRanges(ctx, reader, offsets, lengths, dst); err != nil {
			return nil, fmt.Errorf("collections: remote hnsw layer-0 adjacency bulk chunked read: %w", err)
		}
	}
	if got := internalcrc.Checksum(raw); got != sec.Checksum {
		return nil, fmt.Errorf("collections: remote hnsw layer-0 adjacency checksum=%08x want %08x", got, sec.Checksum)
	}
	count := len(raw) / 4
	neighbors := make([]uint32, count)
	rows := uint32(h.header.Rows)
	for i := 0; i < count; i++ {
		u := uint32(raw[i*4]) | uint32(raw[i*4+1])<<8 | uint32(raw[i*4+2])<<16 | uint32(raw[i*4+3])<<24
		if u >= rows {
			return nil, fmt.Errorf("collections: remote hnsw layer-0 neighbor[%d]=%d outside rows=%d", i, u, rows)
		}
		neighbors[i] = u
	}
	return neighbors, nil
}

// searchWavefrontSQ4 traverses the remote HNSW pack fetching ONLY adjacency
// lists while scoring every node in RAM using the cached SQ4 asymmetric scorer
// (zero remote FP32 vector reads during traversal).
func (h *remoteHNSWPackHandle) searchWavefrontSQ4(
	ctx context.Context,
	reader io.ReaderAt,
	scorer *columnVectorGraphSQ4QuantizedScorer,
	ef int,
	waveWidth int,
	allowBitset []uint64,
) ([]remoteHNSWCandidate, VectorIndexSearchStats, error) {
	var stats VectorIndexSearchStats
	var qStats columnVectorGraphNativeSearchStats
	rows := h.header.Rows
	if rows == 0 || ef <= 0 {
		return nil, stats, nil
	}
	if ef > rows {
		ef = rows
	}
	if waveWidth < remoteHNSWWavefrontWidth {
		waveWidth = remoteHNSWWavefrontWidth
	}

	curr := uint32(h.header.EntryOrdinal)
	currScore, err := scorer.scoreOrdinal(int(curr), nil, &qStats)
	if err != nil {
		return nil, stats, err
	}
	stats.VisitedNodes++

	var scoreBuf []float64

	// Upper layers (maxLayer -> 1): demand-paged greedy descent with in-RAM SQ4 scoring.
	for layer := h.header.MaxLayer; layer >= 1; layer-- {
		for {
			if err := ctx.Err(); err != nil {
				return nil, stats, err
			}
			nbrs, err := h.fetchUpperLayerNeighbors(ctx, reader, layer, curr)
			if err != nil {
				return nil, stats, err
			}
			if len(nbrs) == 0 {
				break
			}
			stats.Edges += uint64(len(nbrs))
			stats.VisitedEdges += uint64(len(nbrs))

			scores, err := scorer.scoreRowIDsPrevalidated(nbrs, scoreBuf, nil, &qStats)
			if err != nil {
				return nil, stats, err
			}
			scoreBuf = scores

			improved := false
			best := curr
			bestScore := currScore
			for i, u := range nbrs {
				s := scores[i]
				stats.VisitedNodes++
				if s > bestScore || (s == bestScore && u < best) {
					best = u
					bestScore = s
					improved = true
				}
			}
			if !improved {
				break
			}
			curr = best
			currScore = bestScore
		}
	}

	// Layer 0: Wavefront-batched beam search with in-RAM SQ4 scoring.
	visited := make([]uint64, (rows+63)>>6)
	visited[curr>>6] |= uint64(1) << (curr & 63)

	candidates := make(remoteHNSWMaxHeap, 0, ef*2)
	results := make(remoteHNSWMinHeap, 0, ef+1)
	entryCand := remoteHNSWCandidate{ordinal: curr, score: currScore}
	remoteHeapPushMax(&candidates, entryCand)
	stats.Candidates++
	if allowBitset == nil || onlineBitsetContains(allowBitset, int(curr)) {
		remoteHeapPushMin(&results, entryCand)
	}

	waveOrds := make([]uint32, 0, waveWidth)
	unvisited := make([]uint32, 0, waveWidth*h.header.M*2)

	for len(candidates) > 0 {
		if err := ctx.Err(); err != nil {
			return nil, stats, err
		}
		waveOrds = waveOrds[:0]
		for len(waveOrds) < waveWidth && len(candidates) > 0 {
			if len(results) >= ef && !remoteCandidateBetter(candidates[0], results[0]) {
				break
			}
			popped := remoteHeapPopMax(&candidates)
			waveOrds = append(waveOrds, popped.ordinal)
		}
		if len(waveOrds) == 0 {
			break
		}

		nbrLists, err := h.fetchLayer0Neighbors(ctx, reader, waveOrds)
		if err != nil {
			return nil, stats, err
		}

		unvisited = unvisited[:0]
		for _, nbrs := range nbrLists {
			stats.Edges += uint64(len(nbrs))
			stats.VisitedEdges += uint64(len(nbrs))
			for _, u := range nbrs {
				w := u >> 6
				b := uint64(1) << (u & 63)
				if visited[w]&b != 0 {
					continue
				}
				visited[w] |= b
				unvisited = append(unvisited, u)
			}
		}
		if len(unvisited) == 0 {
			continue
		}

		scores, err := scorer.scoreRowIDsPrevalidated(unvisited, scoreBuf, nil, &qStats)
		if err != nil {
			return nil, stats, err
		}
		scoreBuf = scores

		for i, u := range unvisited {
			s := scores[i]
			stats.VisitedNodes++
			stats.Candidates++
			cand := remoteHNSWCandidate{ordinal: u, score: s}
			if allowBitset == nil {
				if len(results) < ef {
					remoteHeapPushMin(&results, cand)
					remoteHeapPushMax(&candidates, cand)
				} else if remoteCandidateBetter(cand, results[0]) {
					results[0] = cand
					remoteHeapFixMin(&results, 0)
					remoteHeapPushMax(&candidates, cand)
				}
			} else {
				eligible := onlineBitsetContains(allowBitset, int(u))
				if eligible {
					if len(results) < ef {
						remoteHeapPushMin(&results, cand)
						remoteHeapPushMax(&candidates, cand)
					} else if remoteCandidateBetter(cand, results[0]) {
						results[0] = cand
						remoteHeapFixMin(&results, 0)
						remoteHeapPushMax(&candidates, cand)
					}
				} else if len(results) < ef || remoteCandidateBetter(cand, results[0]) {
					remoteHeapPushMax(&candidates, cand)
				}
			}
		}
	}

	sorted := make([]remoteHNSWCandidate, len(results))
	copy(sorted, results)
	slices.SortFunc(sorted, func(a, b remoteHNSWCandidate) int {
		if remoteCandidateBetter(a, b) {
			return -1
		}
		if remoteCandidateBetter(b, a) {
			return 1
		}
		return 0
	})

	stats.QuantizedScorerActive = 1
	stats.QuantizedScoreCalls = qStats.QuantizedScoreCalls
	stats.QuantizedCodeBytesRead = qStats.QuantizedCodeBytesRead
	return sorted, stats, nil
}

func remoteSQ4RerankLimit(opts VectorIndexSearchOptions, ef int, candidateCount int) int {
	rerankK := max(opts.QuantizedRerankCandidates, ef, opts.TopK, remoteHNSWSQ4MinRerankK)
	if rerankK > candidateCount {
		rerankK = candidateCount
	}
	return rerankK
}

func (h *remoteHNSWPackHandle) finalizeSQ4Candidates(
	ctx context.Context,
	reader io.ReaderAt,
	queryMode columnVectorGraphNativeSearchQueryMode,
	normalizedQuery []float32,
	opts VectorIndexSearchOptions,
	ef int,
	candidates []remoteHNSWCandidate,
	allowSet *SortedDocIDSet,
	stats *VectorIndexSearchStats,
) ([]VectorIndexSearchResult, error) {
	if queryMode == columnVectorGraphNativeSearchQueryModeQuantizedOnly {
		stats.SearchRouteQuantizedOnly = 1
	} else {
		stats.SearchRouteQuantizedRerank = 1
	}
	if len(candidates) == 0 {
		return nil, nil
	}

	var ranked []remoteHNSWCandidate
	if queryMode == columnVectorGraphNativeSearchQueryModeQuantizedRerank {
		rerankK := remoteSQ4RerankLimit(opts, ef, len(candidates))
		rerankOrds := make([]uint32, rerankK)
		for i := 0; i < rerankK; i++ {
			rerankOrds[i] = candidates[i].ordinal
		}
		// Fetch ONLY those rerankK exact FP32 vectors in 1 parallel ReadRanges call.
		vecs, err := h.fetchVectors(ctx, reader, rerankOrds)
		if err != nil {
			return nil, err
		}
		stats.QuantizedRerankCandidates = uint64(rerankK)
		stats.QuantizedRerankExactScoreCalls = uint64(rerankK)
		stats.ExactRerankScoreCalls = uint64(rerankK)
		ranked = make([]remoteHNSWCandidate, 0, rerankK)
		for i, ord := range rerankOrds {
			score := scoreRemoteHNSWVector(h.header.Metric, normalizedQuery, vecs[i])
			if math.IsNaN(score) || math.IsInf(score, 0) {
				continue
			}
			ranked = append(ranked, remoteHNSWCandidate{ordinal: ord, score: score})
		}
		slices.SortFunc(ranked, func(a, b remoteHNSWCandidate) int {
			if remoteCandidateBetter(a, b) {
				return -1
			}
			if remoteCandidateBetter(b, a) {
				return 1
			}
			return 0
		})
	} else {
		ranked = candidates
	}

	if len(ranked) == 0 {
		return nil, nil
	}

	if allowSet == nil {
		if len(ranked) > opts.TopK {
			ranked = ranked[:opts.TopK]
		}
		ords := make([]uint32, len(ranked))
		for i, c := range ranked {
			ords[i] = c.ordinal
		}
		docIDs, err := h.fetchDocIDs(ctx, reader, ords)
		if err != nil {
			return nil, err
		}
		out := make([]VectorIndexSearchResult, len(ranked))
		for i, c := range ranked {
			out[i] = VectorIndexSearchResult{
				ID:      docIDs[i],
				Ordinal: int(c.ordinal),
				Score:   c.score,
			}
		}
		return out, nil
	}

	// Verify exact docID membership against allowSet to eliminate any theoretical
	// 2^-32 tag collision from SectionDocumentIDHash.
	materializeCount := max(opts.TopK*2, 32)
	if materializeCount > len(ranked) {
		materializeCount = len(ranked)
	}
	ords := make([]uint32, materializeCount)
	for i := 0; i < materializeCount; i++ {
		ords[i] = ranked[i].ordinal
	}
	docIDs, err := h.fetchDocIDs(ctx, reader, ords)
	if err != nil {
		return nil, err
	}
	normalizedAllow := normalizeSortedDocIDSet(*allowSet)
	out := make([]VectorIndexSearchResult, 0, min(opts.TopK, materializeCount))
	for i := 0; i < materializeCount && len(out) < opts.TopK; i++ {
		if !sortedDocIDSetContains(normalizedAllow, docIDs[i]) {
			continue
		}
		out = append(out, VectorIndexSearchResult{
			ID:      docIDs[i],
			Ordinal: int(ranked[i].ordinal),
			Score:   ranked[i].score,
		})
	}
	return out, nil
}

func (h *remoteHNSWPackHandle) searchUnfilteredSQ4(
	ctx context.Context,
	reader io.ReaderAt,
	scorer *columnVectorGraphSQ4QuantizedScorer,
	queryMode columnVectorGraphNativeSearchQueryMode,
	normalizedQuery []float32,
	opts VectorIndexSearchOptions,
) ([]VectorIndexSearchResult, VectorIndexSearchStats, error) {
	ef := opts.EfSearch
	if ef <= 0 {
		ef = h.header.EfSearch
	}
	if ef < opts.TopK {
		ef = opts.TopK
	}
	if queryMode == columnVectorGraphNativeSearchQueryModeQuantizedRerank && opts.QuantizedRerankCandidates > ef {
		ef = opts.QuantizedRerankCandidates
	}
	if ef > h.header.Rows {
		ef = h.header.Rows
	}
	candidates, stats, err := h.searchWavefrontSQ4(ctx, reader, scorer, ef, remoteHNSWWavefrontWidth, nil)
	if err != nil {
		return nil, stats, err
	}
	out, err := h.finalizeSQ4Candidates(ctx, reader, queryMode, normalizedQuery, opts, ef, candidates, nil, &stats)
	return out, stats, err
}

func (h *remoteHNSWPackHandle) searchFilteredBitsetSQ4(
	ctx context.Context,
	reader io.ReaderAt,
	scorer *columnVectorGraphSQ4QuantizedScorer,
	queryMode columnVectorGraphNativeSearchQueryMode,
	normalizedQuery []float32,
	opts VectorIndexSearchOptions,
	allowBitset []uint64,
	eligibleCount int,
	allowSet *SortedDocIDSet,
) ([]VectorIndexSearchResult, VectorIndexSearchStats, error) {
	var stats VectorIndexSearchStats
	rows := h.header.Rows
	stats.FilteredTotalLiveVectors = uint64(rows)
	stats.FilteredEligibleDocs = uint64(eligibleCount)
	if queryMode == columnVectorGraphNativeSearchQueryModeQuantizedOnly {
		stats.SearchRouteQuantizedOnly = 1
	} else {
		stats.SearchRouteQuantizedRerank = 1
	}
	if eligibleCount == 0 {
		stats.FilteredRoute = FilteredVectorRouteExactBitmap
		stats.QuantizedScorerActive = 1
		return nil, stats, nil
	}

	ef := opts.EfSearch
	if ef <= 0 {
		ef = h.header.EfSearch
	}
	if ef < opts.TopK {
		ef = opts.TopK
	}
	if queryMode == columnVectorGraphNativeSearchQueryModeQuantizedRerank && opts.QuantizedRerankCandidates > ef {
		ef = opts.QuantizedRerankCandidates
	}
	selectivity := float64(eligibleCount) / float64(rows)
	if selectivity <= filteredVectorBitmapGatedMaxSelect {
		ef = max(ef, min(max(ef*2, 128), 512))
	}
	if ef > rows {
		ef = rows
	}

	waveWidth := remoteHNSWWavefrontWidth
	if selectivity > 0 {
		adaptive := int(float64(remoteHNSWWavefrontWidth) / selectivity)
		if adaptive < remoteHNSWWavefrontWidth {
			adaptive = remoteHNSWWavefrontWidth
		}
		if adaptive > remoteHNSWMaxFilteredWavefrontWidth {
			adaptive = remoteHNSWMaxFilteredWavefrontWidth
		}
		waveWidth = adaptive
	}

	candidates, waveStats, err := h.searchWavefrontSQ4(ctx, reader, scorer, ef, waveWidth, allowBitset)
	if err != nil {
		return nil, stats, err
	}
	stats = waveStats
	stats.FilteredRoute = FilteredVectorRouteBitmapGatedHNSW
	stats.FilteredEligibleDocs = uint64(eligibleCount)
	stats.FilteredTotalLiveVectors = uint64(rows)
	stats.FilteredEffectiveEfSearch = uint64(ef)

	out, err := h.finalizeSQ4Candidates(ctx, reader, queryMode, normalizedQuery, opts, ef, candidates, allowSet, &stats)
	return out, stats, err
}

func (h *remoteHNSWPackHandle) searchFilteredSQ4(
	ctx context.Context,
	reader io.ReaderAt,
	scorer *columnVectorGraphSQ4QuantizedScorer,
	queryMode columnVectorGraphNativeSearchQueryMode,
	normalizedQuery []float32,
	opts VectorIndexSearchOptions,
	allowSet SortedDocIDSet,
) ([]VectorIndexSearchResult, VectorIndexSearchStats, error) {
	var stats VectorIndexSearchStats
	stats.FilteredTotalLiveVectors = uint64(h.header.Rows)
	if queryMode == columnVectorGraphNativeSearchQueryModeQuantizedOnly {
		stats.SearchRouteQuantizedOnly = 1
	} else {
		stats.SearchRouteQuantizedRerank = 1
	}
	if len(allowSet.IDs) == 0 {
		stats.FilteredRoute = FilteredVectorRouteExactBitmap
		stats.QuantizedScorerActive = 1
		return nil, stats, nil
	}

	if len(allowSet.IDs) <= remoteHNSWTinyFilterMaxIDs {
		return h.searchTinyFilterDirectSQ4(ctx, reader, scorer, queryMode, normalizedQuery, opts, allowSet)
	}

	allowBitset, eligibleCount, err := h.buildAllowBitsetFromDocIDHash(ctx, reader, allowSet)
	if err != nil {
		return nil, stats, err
	}
	return h.searchFilteredBitsetSQ4(ctx, reader, scorer, queryMode, normalizedQuery, opts, allowBitset, eligibleCount, &allowSet)
}

func (h *remoteHNSWPackHandle) searchTinyFilterDirectSQ4(
	ctx context.Context,
	reader io.ReaderAt,
	scorer *columnVectorGraphSQ4QuantizedScorer,
	queryMode columnVectorGraphNativeSearchQueryMode,
	normalizedQuery []float32,
	opts VectorIndexSearchOptions,
	allowSet SortedDocIDSet,
) ([]VectorIndexSearchResult, VectorIndexSearchStats, error) {
	var stats VectorIndexSearchStats
	stats.FilteredRoute = FilteredVectorRouteExactBitmap
	stats.FilteredTotalLiveVectors = uint64(h.header.Rows)
	if queryMode == columnVectorGraphNativeSearchQueryModeQuantizedOnly {
		stats.SearchRouteQuantizedOnly = 1
	} else {
		stats.SearchRouteQuantizedRerank = 1
	}
	stats.QuantizedScorerActive = 1

	verifiedOrds, verifiedIDs, err := h.resolveTinyFilterOrdinals(ctx, reader, allowSet)
	if err != nil {
		return nil, stats, err
	}
	stats.FilteredEligibleDocs = uint64(len(verifiedOrds))
	if len(verifiedOrds) == 0 {
		return nil, stats, nil
	}

	var qStats columnVectorGraphNativeSearchStats
	scores, err := scorer.scoreRowIDsPrevalidated(verifiedOrds, nil, nil, &qStats)
	if err != nil {
		return nil, stats, err
	}
	stats.QuantizedScoreCalls = qStats.QuantizedScoreCalls
	stats.QuantizedCodeBytesRead = qStats.QuantizedCodeBytesRead
	stats.Candidates = uint64(len(verifiedOrds))
	stats.VisitedNodes = uint64(len(verifiedOrds))

	type verifiedCand struct {
		ord   uint32
		id    []byte
		score float64
	}
	cands := make([]verifiedCand, len(verifiedOrds))
	for i, ord := range verifiedOrds {
		cands[i] = verifiedCand{ord: ord, id: verifiedIDs[i], score: scores[i]}
	}
	slices.SortFunc(cands, func(a, b verifiedCand) int {
		if a.score != b.score {
			if a.score > b.score {
				return -1
			}
			return 1
		}
		if a.ord < b.ord {
			return -1
		}
		if a.ord > b.ord {
			return 1
		}
		return 0
	})

	if queryMode == columnVectorGraphNativeSearchQueryModeQuantizedRerank {
		ef := opts.EfSearch
		if ef <= 0 {
			ef = h.header.EfSearch
		}
		rerankK := remoteSQ4RerankLimit(opts, ef, len(cands))
		rerankOrds := make([]uint32, rerankK)
		for i := 0; i < rerankK; i++ {
			rerankOrds[i] = cands[i].ord
		}
		vecs, err := h.fetchVectors(ctx, reader, rerankOrds)
		if err != nil {
			return nil, stats, err
		}
		stats.QuantizedRerankCandidates = uint64(rerankK)
		stats.QuantizedRerankExactScoreCalls = uint64(rerankK)
		stats.ExactRerankScoreCalls = uint64(rerankK)
		reranked := make([]verifiedCand, 0, rerankK)
		for i := 0; i < rerankK; i++ {
			s := scoreRemoteHNSWVector(h.header.Metric, normalizedQuery, vecs[i])
			if math.IsNaN(s) || math.IsInf(s, 0) {
				continue
			}
			reranked = append(reranked, verifiedCand{ord: cands[i].ord, id: cands[i].id, score: s})
		}
		slices.SortFunc(reranked, func(a, b verifiedCand) int {
			if a.score != b.score {
				if a.score > b.score {
					return -1
				}
				return 1
			}
			if a.ord < b.ord {
				return -1
			}
			if a.ord > b.ord {
				return 1
			}
			return 0
		})
		cands = reranked
	}

	if len(cands) > opts.TopK {
		cands = cands[:opts.TopK]
	}
	out := make([]VectorIndexSearchResult, len(cands))
	for i, c := range cands {
		out[i] = VectorIndexSearchResult{
			ID:      c.id,
			Ordinal: int(c.ord),
			Score:   c.score,
		}
	}
	return out, stats, nil
}

// Direct heap helpers avoid interface boxing on container/heap in the hot SQ4 loop.
func remoteHeapPushMax(h *remoteHNSWMaxHeap, x remoteHNSWCandidate) {
	*h = append(*h, x)
	i := len(*h) - 1
	for i > 0 {
		p := (i - 1) >> 1
		if !remoteCandidateBetter((*h)[i], (*h)[p]) {
			break
		}
		(*h)[i], (*h)[p] = (*h)[p], (*h)[i]
		i = p
	}
}

func remoteHeapPopMax(h *remoteHNSWMaxHeap) remoteHNSWCandidate {
	s := *h
	top := s[0]
	n := len(s) - 1
	s[0] = s[n]
	s = s[:n]
	*h = s
	i := 0
	for {
		l := 2*i + 1
		if l >= n {
			break
		}
		best := l
		if r := l + 1; r < n && remoteCandidateBetter(s[r], s[l]) {
			best = r
		}
		if !remoteCandidateBetter(s[best], s[i]) {
			break
		}
		s[i], s[best] = s[best], s[i]
		i = best
	}
	return top
}

func remoteHeapPushMin(h *remoteHNSWMinHeap, x remoteHNSWCandidate) {
	*h = append(*h, x)
	i := len(*h) - 1
	for i > 0 {
		p := (i - 1) >> 1
		if !remoteCandidateBetter((*h)[p], (*h)[i]) {
			break
		}
		(*h)[i], (*h)[p] = (*h)[p], (*h)[i]
		i = p
	}
}

func remoteHeapFixMin(h *remoteHNSWMinHeap, i int) {
	s := *h
	n := len(s)
	for {
		l := 2*i + 1
		if l >= n {
			break
		}
		worst := l
		if r := l + 1; r < n && remoteCandidateBetter(s[l], s[r]) {
			worst = r
		}
		if !remoteCandidateBetter(s[i], s[worst]) {
			break
		}
		s[i], s[worst] = s[worst], s[i]
		i = worst
	}
}
