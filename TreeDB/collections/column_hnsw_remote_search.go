package collections

import (
	"bytes"
	"container/heap"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"sync"
	"sync/atomic"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	internalcrc "github.com/snissn/gomap/TreeDB/internal/crc"
	"github.com/snissn/gomap/TreeDB/internal/remotecolumn"
)

// remoteColumnBatchRangeReader is an optional duck-typed interface that a
// remotecolumn.Lease.Reader() may implement to coalesce or execute multiple
// byte-range reads in parallel using pure stdlib types.
type remoteColumnBatchRangeReader interface {
	ReadRanges(ctx context.Context, offsets, lengths []int64, dst [][]byte) error
}

// remoteDemandPagedHNSWMinBytes is the minimum hnsw_search_pack_v1 byte length
// required before activating demand-paged remote HNSW traversal. Overridable
// in package tests.
var remoteDemandPagedHNSWMinBytes int64 = 8 << 20 // 8 MiB

const (
	remoteHNSWHeaderPrefetchBytes = 4096
	remoteHNSWFallbackConcurrency = 16
	remoteHNSWTinyFilterMaxIDs    = 256
	remoteHNSWHashProbeWindow     = 8
	remoteHNSWWavefrontWidth      = 8
	remoteHNSWMaxCachedVectors    = 32768
	remoteHNSWMaxCachedAdj0       = 32768
	remoteHNSWMaxCachedHandles    = 64
)

type remoteHNSWPackCacheKey struct {
	collection *Collection
	indexName  string
	ref        ColumnAssetRef
}

type remoteHNSWPackCacheEntry struct {
	ready    chan struct{}
	handle   *remoteHNSWPackHandle
	eligible bool
	err      error
}

var (
	remoteHNSWPackCacheMu sync.Mutex
	remoteHNSWPackCache   = make(map[remoteHNSWPackCacheKey]*remoteHNSWPackCacheEntry)
)

func clearRemoteHNSWPackCacheForTest() {
	remoteHNSWPackCacheMu.Lock()
	clear(remoteHNSWPackCache)
	remoteHNSWPackCacheMu.Unlock()
}

type remoteHNSWPackHandle struct {
	path       string
	baseOffset int64
	assetLen   int64

	header   columnHNSWSearchPackHeader
	sections []columnHNSWSearchPackSection

	vectorsSec      columnHNSWSearchPackSection
	adjOffsetSecs   []columnHNSWSearchPackSection
	adjNeighborSecs []columnHNSWSearchPackSection
	docIDOffsetsSec columnHNSWSearchPackSection
	docIDBytesSec   columnHNSWSearchPackSection
	docIDHashSec    columnHNSWSearchPackSection
	hasDocIDHash    bool

	// Pre-fetched immutable graph metadata (Step 2).
	upperAdjOffsets   [][]uint64 // indexed by layer [1..AdjacencyLayerCount-1]
	upperAdjNeighbors [][]uint32 // indexed by layer [1..AdjacencyLayerCount-1]
	layer0Offsets     []uint64   // length rows+1

	// Lazily loaded docIDHash table for general filtered search (> 256 IDs).
	docIDHashMu sync.Mutex
	docIDHash   []uint64

	// Bounded per-ordinal vector and layer-0 adjacency caches.
	cacheMu   sync.RWMutex
	vecCache  map[uint32][]float32
	adj0Cache map[uint32][]uint32
}

func readRemoteAtExact(ctx context.Context, r io.ReaderAt, buf []byte, off int64) error {
	if len(buf) == 0 {
		return nil
	}
	read := 0
	for read < len(buf) {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		n, err := r.ReadAt(buf[read:], off+int64(read))
		read += n
		if read == len(buf) {
			return nil
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return io.ErrUnexpectedEOF
			}
			return err
		}
		if n == 0 {
			return io.ErrUnexpectedEOF
		}
	}
	return nil
}

func readRemoteRanges(ctx context.Context, reader io.ReaderAt, offsets, lengths []int64, dst [][]byte) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	n := len(offsets)
	if n == 0 {
		return nil
	}
	if len(lengths) != n || len(dst) != n {
		return errors.New("collections: remote range read slice length mismatch")
	}
	if batchReader, ok := reader.(remoteColumnBatchRangeReader); ok {
		return batchReader.ReadRanges(ctx, offsets, lengths, dst)
	}
	if n == 1 {
		if lengths[0] < 0 || int64(len(dst[0])) < lengths[0] {
			return errors.New("collections: remote range read buffer too small")
		}
		return readRemoteAtExact(ctx, reader, dst[0][:lengths[0]], offsets[0])
	}
	workers := remoteHNSWFallbackConcurrency
	if n < workers {
		workers = n
	}
	var (
		nextIdx  atomic.Int64
		firstErr error
		errOnce  sync.Once
		wg       sync.WaitGroup
	)
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func() {
			defer wg.Done()
			for {
				idx := int(nextIdx.Add(1) - 1)
				if idx >= n {
					return
				}
				if err := ctx.Err(); err != nil {
					errOnce.Do(func() { firstErr = err })
					return
				}
				if lengths[idx] < 0 || int64(len(dst[idx])) < lengths[idx] {
					errOnce.Do(func() { firstErr = errors.New("collections: remote range read buffer too small") })
					return
				}
				if err := readRemoteAtExact(ctx, reader, dst[idx][:lengths[idx]], offsets[idx]); err != nil {
					errOnce.Do(func() { firstErr = err })
					return
				}
			}
		}()
	}
	wg.Wait()
	return firstErr
}

// hasCachedPreparedVectorSearch reports whether the full-pack prepared search
// view is already resident in c.vectorBufferedSearch for the current DB state.
func (c *Collection) hasCachedPreparedVectorSearch(opts VectorIndexSearchOptions, queryMode columnVectorGraphNativeSearchQueryMode) bool {
	if c == nil || c.db == nil {
		return false
	}
	commitSeq, systemRoot := dbCommitSeqAndSystemRoot(c.db)
	if commitSeq == 0 || systemRoot == 0 {
		return false
	}
	slot := collectionVectorIndexPreparedSearchCacheSlotForOptions(opts, queryMode)
	c.vectorBufferedSearchMu.RLock()
	entry := c.vectorBufferedSearch[slot]
	hit := entry != nil &&
		!entry.building &&
		entry.err == nil &&
		entry.prepared != nil &&
		entry.commitSeq == commitSeq &&
		entry.systemRoot == systemRoot
	c.vectorBufferedSearchMu.RUnlock()
	return hit
}

// trySearchVectorIndexRemoteDemandPaged attempts to serve an exact unfiltered
// or filtered column_graph search over a large remote hnsw_search_pack_v1
// asset using demand-paged Range reads. It returns handled=false when the
// request is not eligible (local asset, already cached in RAM, below min size,
// encrypted, v4 topology-only, quantized, or non-loaded), and returns
// handled=true with an error if an eligible remote pack fails validation or I/O.
func (c *Collection) trySearchVectorIndexRemoteDemandPaged(
	ctx context.Context,
	opts VectorIndexSearchOptions,
	allowSet *SortedDocIDSet,
) (VectorIndexSearchResponse, bool, error) {
	var resp VectorIndexSearchResponse
	if c == nil || c.db == nil {
		return resp, false, nil
	}
	if ctx == nil {
		ctx = opts.Context
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return resp, false, nil
	}
	if opts.QueryMode != "" && opts.QueryMode != VectorIndexQueryModeExact {
		return resp, false, nil
	}
	if opts.QuantizedIndexName != "" || opts.QuantizedRerankCandidates != 0 {
		return resp, false, nil
	}
	statsMode, err := columnVectorGraphNativeSearchStatsModeFromPublic(opts.StatsMode)
	if err != nil || !columnHNSWSearchPackStatsModeSupportedForSearch(statsMode) {
		return resp, false, nil
	}
	queryMode, err := normalizeVectorIndexSearchQueryMode(opts.QueryMode, opts.QuantizedIndexName, opts.QuantizedRerankCandidates, opts.TopK)
	if err != nil || queryMode != columnVectorGraphNativeSearchQueryModeExact {
		return resp, false, nil
	}
	if !opts.IncludeDocuments && documentFetchOptionsHasProjection(opts.DocumentFetchOptions) {
		return resp, false, nil
	}
	// Preserve the warm in-RAM full-pack fast path when already cached.
	if c.hasCachedPreparedVectorSearch(opts, queryMode) {
		return resp, false, nil
	}

	snap := c.db.AcquireSnapshot()
	if snap == nil {
		return resp, false, nil
	}
	def, status, graph, asset, path, ok := c.resolveRemoteHNSWPackAssetAtSnapshot(opts.IndexName, snap)
	_ = snap.Close()
	if !ok {
		return resp, false, nil
	}
	if asset.Ref.Length < remoteDemandPagedHNSWMinBytes {
		return resp, false, nil
	}
	if asset.AssetID == columnVectorIndexStateHNSWTopologyPackAssetID || asset.PhysicalEncoding == columnVectorIndexStateEncodingHNSWSearchPackV2 {
		return resp, false, nil
	}

	lease, acquired := remotecolumn.Acquire(path)
	if !acquired {
		return resp, false, nil
	}
	defer func() { _ = lease.Release() }()

	reader := lease.Reader()
	if reader == nil {
		return resp, false, nil
	}

	resp = VectorIndexSearchResponse{
		IndexName: def.Name,
		Strategy:  def.Strategy,
		Path:      VectorIndexSearchPathColumnGraphNativeReader,
		Status:    status,
	}

	preloadDocIDHash := allowSet != nil && len(allowSet.IDs) > remoteHNSWTinyFilterMaxIDs
	handle, eligible, err := c.getOrOpenRemoteHNSWPackHandle(ctx, reader, path, def, graph, asset, preloadDocIDHash)
	if !eligible {
		return VectorIndexSearchResponse{}, false, nil
	}
	if err != nil {
		return resp, true, err
	}

	// If filtered search is requested on a pack without DocumentIDHash, fall back
	// cleanly to the standard path.
	if allowSet != nil && !handle.hasDocIDHash {
		return VectorIndexSearchResponse{}, false, nil
	}

	// Validate query vector and metric.
	if len(opts.Query) == 0 {
		return resp, true, errors.New("collections: vector query cannot be empty")
	}
	if len(opts.Query) != handle.header.Dimensions {
		return resp, true, fmt.Errorf("collections: vector query dimension=%d want %d", len(opts.Query), handle.header.Dimensions)
	}
	normalizedQuery, err := prepareRemoteHNSWQuery(handle.header.Metric, opts.Query)
	if err != nil {
		return resp, true, err
	}

	if opts.TopK == 0 || handle.header.Rows == 0 {
		resp.Stats.SearchRouteHNSWSearchPack = 1
		resp.Stats.HNSWSearchPackActive = 1
		if allowSet != nil {
			resp.Stats.FilteredRoute = FilteredVectorRouteExactBitmap
			resp.Stats.FilteredTotalLiveVectors = uint64(handle.header.Rows)
		}
		return resp, true, nil
	}

	var (
		results []VectorIndexSearchResult
		stats   VectorIndexSearchStats
	)
	if allowSet != nil {
		results, stats, err = handle.searchFiltered(ctx, reader, normalizedQuery, opts, *allowSet)
	} else {
		results, stats, err = handle.searchUnfiltered(ctx, reader, normalizedQuery, opts)
	}
	if err != nil {
		return resp, true, err
	}

	if opts.IncludeDocuments && len(results) > 0 {
		if err := c.populateFilteredVectorResultDocuments(ctx, nil, results, opts.DocumentFetchOptions); err != nil {
			return resp, true, err
		}
	}

	resp.Results = results
	resp.Stats = stats
	resp.Stats.SearchRouteHNSWSearchPack = 1
	resp.Stats.HNSWSearchPackActive = 1
	markVectorIndexSearchResponseOwnedResultAllocs(&resp)
	return resp, true, nil
}

func (c *Collection) resolveRemoteHNSWPackAssetAtSnapshot(
	indexName string,
	snap *backenddb.Snapshot,
) (VectorIndexDefinition, VectorIndexStatus, columnVectorGraphManifestSnapshot, columnVectorIndexStateAssetSnapshot, string, bool) {
	var (
		zeroDef    VectorIndexDefinition
		zeroStatus VectorIndexStatus
		zeroGraph  columnVectorGraphManifestSnapshot
		zeroAsset  columnVectorIndexStateAssetSnapshot
	)
	status, stErr := c.columnGraphVectorIndexStatusAtSnapshot(indexName, snap)
	if stErr != nil || !status.Loaded || isOnlineVectorFailClosedReason(status.Reason) {
		return zeroDef, zeroStatus, zeroGraph, zeroAsset, "", false
	}
	catalog, err := c.catalogForSnapshot(snap)
	if err != nil || catalog == nil {
		return zeroDef, zeroStatus, zeroGraph, zeroAsset, "", false
	}
	def, ok := findVectorIndex(catalog.meta.VectorIndexes, indexName)
	if !ok || def.Strategy != VectorIndexStrategyColumnGraph {
		return zeroDef, zeroStatus, zeroGraph, zeroAsset, "", false
	}
	if _, err := normalizeVectorMetric(def.Metric); err != nil {
		return zeroDef, zeroStatus, zeroGraph, zeroAsset, "", false
	}
	rootID := catalog.rootID(collectionColumnManifestRootName(catalog.meta.Name))
	if rootID == 0 {
		return zeroDef, zeroStatus, zeroGraph, zeroAsset, "", false
	}
	records, err := loadColumnManifestRecordsFromRoot(snap, rootID)
	if err != nil {
		return zeroDef, zeroStatus, zeroGraph, zeroAsset, "", false
	}
	graphRec, ok := findColumnVectorGraphManifestRecord(records, def.Name)
	if !ok {
		return zeroDef, zeroStatus, zeroGraph, zeroAsset, "", false
	}
	graph, err := decodeColumnVectorGraphManifestRecord(graphRec.value)
	if err != nil || !columnVectorGraphDefinitionParametersMatch(&graph, &def) {
		return zeroDef, zeroStatus, zeroGraph, zeroAsset, "", false
	}
	stateRec, ok := findColumnVectorIndexStateRecord(records, def.Name)
	if !ok {
		return zeroDef, zeroStatus, zeroGraph, zeroAsset, "", false
	}
	state, err := decodeColumnVectorIndexStateRecord(stateRec.value)
	if err != nil {
		return zeroDef, zeroStatus, zeroGraph, zeroAsset, "", false
	}
	if state.BaseManifestGeneration != graph.BaseManifestGeneration ||
		state.BaseManifestChecksum != graph.BaseManifestChecksum ||
		state.BaseSchemaHash != graph.BaseSchemaHash {
		return zeroDef, zeroStatus, zeroGraph, zeroAsset, "", false
	}
	asset, found, err := findColumnHNSWSearchPackStateAsset(state)
	if err != nil || !found {
		return zeroDef, zeroStatus, zeroGraph, zeroAsset, "", false
	}
	path, err := columnAssetSegmentPath(c.db.ColumnAssetRootDir(), asset.Ref)
	if err != nil || path == "" {
		return zeroDef, zeroStatus, zeroGraph, zeroAsset, "", false
	}
	return def, status, graph, asset, path, true
}

func (c *Collection) getOrOpenRemoteHNSWPackHandle(
	ctx context.Context,
	reader io.ReaderAt,
	path string,
	def VectorIndexDefinition,
	graph columnVectorGraphManifestSnapshot,
	asset columnVectorIndexStateAssetSnapshot,
	preloadDocIDHash bool,
) (*remoteHNSWPackHandle, bool, error) {
	key := remoteHNSWPackCacheKey{
		collection: c,
		indexName:  def.Name,
		ref:        asset.Ref,
	}

	remoteHNSWPackCacheMu.Lock()
	if entry, ok := remoteHNSWPackCache[key]; ok {
		remoteHNSWPackCacheMu.Unlock()
		select {
		case <-entry.ready:
			return entry.handle, entry.eligible, entry.err
		case <-ctx.Done():
			return nil, true, ctx.Err()
		}
	}
	if len(remoteHNSWPackCache) >= remoteHNSWMaxCachedHandles {
		clear(remoteHNSWPackCache)
	}
	entry := &remoteHNSWPackCacheEntry{ready: make(chan struct{})}
	remoteHNSWPackCache[key] = entry
	remoteHNSWPackCacheMu.Unlock()

	handle, eligible, err := openRemoteHNSWPackHandle(ctx, reader, path, def, graph, asset, preloadDocIDHash)
	entry.handle = handle
	entry.eligible = eligible
	entry.err = err
	close(entry.ready)

	if err != nil || !eligible {
		remoteHNSWPackCacheMu.Lock()
		if remoteHNSWPackCache[key] == entry {
			delete(remoteHNSWPackCache, key)
		}
		remoteHNSWPackCacheMu.Unlock()
	}
	return handle, eligible, err
}

// openRemoteHNSWPackHandle performs Step 1 (4 KiB Header + Section Directory
// Range GET + CRC32 validation) and Step 2 (1 parallel burst for upper layers
// + layer-0 offsets + optional docIDHash).
func openRemoteHNSWPackHandle(
	ctx context.Context,
	reader io.ReaderAt,
	path string,
	def VectorIndexDefinition,
	graph columnVectorGraphManifestSnapshot,
	asset columnVectorIndexStateAssetSnapshot,
	preloadDocIDHash bool,
) (*remoteHNSWPackHandle, bool, error) {
	if asset.Ref.Length <= 0 {
		return nil, false, nil
	}

	// Step 1: Read first min(4096, asset.Ref.Length) bytes.
	initLen := int64(remoteHNSWHeaderPrefetchBytes)
	if asset.Ref.Length < initLen {
		initLen = asset.Ref.Length
	}
	initBuf := make([]byte, initLen)
	if err := readRemoteRanges(ctx, reader, []int64{asset.Ref.Offset}, []int64{initLen}, [][]byte{initBuf}); err != nil {
		return nil, true, fmt.Errorf("collections: remote hnsw pack header read: %w", err)
	}

	// Encrypted assets fall back cleanly to the standard full-pack decrypt path.
	if hasColumnAssetEncryptedEnvelope(initBuf) {
		return nil, false, nil
	}

	if len(initBuf) < columnHNSWSearchPackHeaderSize {
		return nil, true, fmt.Errorf("collections: truncated remote hnsw_search_pack_v1 header bytes=%d", len(initBuf))
	}
	if !bytes.Equal(initBuf[:8], columnHNSWSearchPackMagic[:]) {
		return nil, true, fmt.Errorf("collections: bad remote hnsw_search_pack_v1 magic=%q", string(initBuf[:8]))
	}

	version := hnswPackU16(initBuf, columnHNSWSearchPackHeaderVersionOffset)
	if version == columnHNSWSearchPackVersionV4 {
		// Topology-only external-vector pack: fall back cleanly.
		return nil, false, nil
	}
	headerSize := columnHNSWSearchPackHeaderSize
	switch version {
	case columnHNSWSearchPackVersionV1:
	case columnHNSWSearchPackVersionV2, columnHNSWSearchPackVersionV3, columnHNSWSearchPackVersionV5, columnHNSWSearchPackVersionV6, columnHNSWSearchPackVersionV7:
		headerSize = columnHNSWSearchPackHeaderSizeV2
	default:
		return nil, true, fmt.Errorf("collections: unsupported remote hnsw_search_pack_v1 version=%d", version)
	}
	if len(initBuf) < headerSize {
		return nil, true, fmt.Errorf("collections: truncated remote hnsw_search_pack_v1 header bytes=%d want %d", len(initBuf), headerSize)
	}
	if got := hnswPackU16(initBuf, columnHNSWSearchPackHeaderHeaderSizeOffset); got != uint16(headerSize) {
		return nil, true, fmt.Errorf("collections: remote hnsw_search_pack_v1 header_size=%d want %d", got, headerSize)
	}
	if got := hnswPackU16(initBuf, columnHNSWSearchPackHeaderSectionEntrySizeOffset); got != columnHNSWSearchPackSectionEntrySize {
		return nil, true, fmt.Errorf("collections: remote hnsw_search_pack_v1 section_entry_size=%d want %d", got, columnHNSWSearchPackSectionEntrySize)
	}
	flags := hnswPackU16(initBuf, columnHNSWSearchPackHeaderFlagsOffset)
	if flags&columnHNSWSearchPackFlagExternalNormalizedVectors != 0 {
		return nil, false, nil
	}
	if flags != 0 {
		return nil, true, fmt.Errorf("collections: remote hnsw_search_pack_v1 unsupported flags=0x%x", flags)
	}

	totalLength := hnswPackU64(initBuf, columnHNSWSearchPackHeaderTotalLengthOffset)
	if totalLength != uint64(asset.Ref.Length) {
		return nil, true, fmt.Errorf("collections: remote hnsw_search_pack_v1 total_length=%d want %d", totalLength, asset.Ref.Length)
	}

	rows64 := hnswPackU64(initBuf, columnHNSWSearchPackHeaderRowsOffset)
	dims32 := hnswPackU32(initBuf, columnHNSWSearchPackHeaderDimensionsOffset)
	stride32 := hnswPackU32(initBuf, columnHNSWSearchPackHeaderVectorStrideOffset)
	maxLayer32 := hnswPackU32(initBuf, columnHNSWSearchPackHeaderMaxLayerOffset)
	layerCount32 := hnswPackU32(initBuf, columnHNSWSearchPackHeaderAdjacencyLayerCount)
	if rows64 > columnHNSWSearchPackMaxRowsDefault || rows64 > uint64(math.MaxInt) {
		return nil, true, fmt.Errorf("collections: remote hnsw_search_pack_v1 rows=%d exceeds cap", rows64)
	}
	if dims32 == 0 || dims32 > columnHNSWSearchPackMaxDimensionsDefault || uint64(dims32) > uint64(math.MaxInt) {
		return nil, true, fmt.Errorf("collections: remote hnsw_search_pack_v1 dimensions=%d invalid", dims32)
	}
	if stride32 < dims32 || stride32 > columnHNSWSearchPackMaxVectorStrideDefault || (uint64(stride32)*4)%uint64(columnHNSWSearchPackVectorSectionAlignment) != 0 {
		return nil, true, fmt.Errorf("collections: remote hnsw_search_pack_v1 stride=%d invalid for dims=%d", stride32, dims32)
	}
	if layerCount32 > columnHNSWSearchPackMaxLayersDefault || uint64(layerCount32) > uint64(math.MaxInt) {
		return nil, true, fmt.Errorf("collections: remote hnsw_search_pack_v1 layer_count=%d exceeds cap", layerCount32)
	}
	decodedMetric, err := columnHNSWSearchPackMetricDecode(hnswPackU16(initBuf, columnHNSWSearchPackHeaderMetricOffset))
	if err != nil {
		return nil, true, err
	}
	if encoding := hnswPackU16(initBuf, columnHNSWSearchPackHeaderEncodingOffset); encoding != columnHNSWSearchPackEncodingFloat32 {
		return nil, true, fmt.Errorf("collections: remote hnsw_search_pack_v1 encoding=%d want float32", encoding)
	}
	m32 := hnswPackU32(initBuf, columnHNSWSearchPackHeaderMOffset)
	efConst32 := hnswPackU32(initBuf, columnHNSWSearchPackHeaderEfConstructionOffset)
	efSearch32 := hnswPackU32(initBuf, columnHNSWSearchPackHeaderEfSearchOffset)
	if m32 == 0 || efConst32 == 0 || efSearch32 == 0 {
		return nil, true, errors.New("collections: remote hnsw_search_pack_v1 graph parameters must be positive")
	}

	entryOrdinal64 := hnswPackU64(initBuf, columnHNSWSearchPackHeaderEntryOrdinalOffset)
	if rows64 == 0 {
		if layerCount32 != 0 || maxLayer32 != columnHNSWSearchPackNoMaxLayer || entryOrdinal64 != columnHNSWSearchPackNoEntryOrdinal {
			return nil, true, errors.New("collections: remote hnsw_search_pack_v1 empty pack sentinels invalid")
		}
	} else {
		if entryOrdinal64 >= rows64 {
			return nil, true, fmt.Errorf("collections: remote hnsw_search_pack_v1 entry_ordinal=%d outside rows=%d", entryOrdinal64, rows64)
		}
		if maxLayer32 == columnHNSWSearchPackNoMaxLayer || maxLayer32+1 != layerCount32 {
			return nil, true, fmt.Errorf("collections: remote hnsw_search_pack_v1 max_layer=%d layer_count=%d mismatch", maxLayer32, layerCount32)
		}
	}

	baseIdentity := columnHNSWSearchPackBaseIdentity{
		ManifestGeneration: hnswPackU64(initBuf, columnHNSWSearchPackHeaderBaseGenerationOffset),
		ManifestChecksum:   hnswPackU64(initBuf, columnHNSWSearchPackHeaderBaseChecksumOffset),
		SchemaHash:         hnswPackU64(initBuf, columnHNSWSearchPackHeaderBaseSchemaHashOffset),
	}
	if version != columnHNSWSearchPackVersionV7 {
		wantIdentity := columnHNSWSearchPackBaseIdentity{
			ManifestGeneration: graph.BaseManifestGeneration,
			ManifestChecksum:   graph.BaseManifestChecksum,
			SchemaHash:         graph.BaseSchemaHash,
		}
		if err := validateColumnHNSWSearchPackExpectedBaseIdentity(baseIdentity, wantIdentity); err != nil {
			return nil, true, err
		}
	}

	directoryOffset := hnswPackU64(initBuf, columnHNSWSearchPackHeaderDirectoryOffsetOffset)
	directoryLength := hnswPackU64(initBuf, columnHNSWSearchPackHeaderDirectoryLengthOffset)
	dataOffset := hnswPackU64(initBuf, columnHNSWSearchPackHeaderDataOffsetOffset)
	dataLength := hnswPackU64(initBuf, columnHNSWSearchPackHeaderDataLengthOffset)
	sectionCount32 := hnswPackU32(initBuf, columnHNSWSearchPackHeaderSectionCountOffset)

	expectedSectionCount := uint32(8 + 2*layerCount32)
	if version == columnHNSWSearchPackVersionV7 {
		expectedSectionCount -= 4
	}
	if version == columnHNSWSearchPackVersionV3 {
		expectedSectionCount += 2
	}
	if columnHNSWSearchPackHasDocIDHash(version) {
		expectedSectionCount++
	}
	if sectionCount32 != expectedSectionCount {
		return nil, true, fmt.Errorf("collections: remote hnsw_search_pack_v1 section_count=%d want %d", sectionCount32, expectedSectionCount)
	}
	if directoryOffset != uint64(headerSize) || directoryLength != uint64(sectionCount32)*columnHNSWSearchPackSectionEntrySize {
		return nil, true, fmt.Errorf("collections: remote hnsw_search_pack_v1 corrupt directory offset=%d length=%d", directoryOffset, directoryLength)
	}
	if dataOffset < directoryOffset+directoryLength || dataOffset > totalLength || dataLength != totalLength-dataOffset {
		return nil, true, fmt.Errorf("collections: remote hnsw_search_pack_v1 corrupt data region offset=%d length=%d total=%d", dataOffset, dataLength, totalLength)
	}

	var directory []byte
	dirEnd := directoryOffset + directoryLength
	if dirEnd <= uint64(len(initBuf)) {
		directory = initBuf[directoryOffset:dirEnd]
	} else {
		directory = make([]byte, directoryLength)
		if err := readRemoteRanges(ctx, reader, []int64{asset.Ref.Offset + int64(directoryOffset)}, []int64{int64(directoryLength)}, [][]byte{directory}); err != nil {
			return nil, true, fmt.Errorf("collections: remote hnsw pack directory read: %w", err)
		}
	}
	wantDirCRC := hnswPackU32(initBuf, columnHNSWSearchPackHeaderDirectoryChecksumOffset)
	if gotDirCRC := internalcrc.Checksum(directory); gotDirCRC != wantDirCRC {
		return nil, true, fmt.Errorf("collections: remote hnsw_search_pack_v1 directory checksum=%08x want %08x", gotDirCRC, wantDirCRC)
	}

	sections := make([]columnHNSWSearchPackSection, int(sectionCount32))
	seen := make(map[columnHNSWSearchPackSectionKey]struct{}, len(sections))
	ranges := make([]columnHNSWSearchPackSectionRange, 0, len(sections))
	for i := range sections {
		sec, err := decodeColumnHNSWSearchPackSectionEntry(directory[i*columnHNSWSearchPackSectionEntrySize:])
		if err != nil {
			return nil, true, fmt.Errorf("collections: remote hnsw_search_pack_v1 section[%d]: %w", i, err)
		}
		if sec.Kind == 0 || sec.Alignment == 0 || !columnHNSWSearchPackKnownSection(sec.Kind) {
			return nil, true, fmt.Errorf("collections: remote hnsw_search_pack_v1 section[%d] invalid kind=%d alignment=%d", i, sec.Kind, sec.Alignment)
		}
		if sec.Offset < dataOffset || sec.Offset > totalLength || sec.Length > totalLength-sec.Offset {
			return nil, true, fmt.Errorf("collections: remote hnsw_search_pack_v1 section %s[%d] out of bounds", sec.Kind, sec.Index)
		}
		if sec.Offset%uint64(sec.Alignment) != 0 {
			return nil, true, fmt.Errorf("collections: remote hnsw_search_pack_v1 section %s[%d] misaligned", sec.Kind, sec.Index)
		}
		if err := validateColumnHNSWSearchPackSectionAlignment(sec.Kind, sec.Alignment); err != nil {
			return nil, true, err
		}
		skey := columnHNSWSearchPackSectionKey{kind: sec.Kind, index: sec.Index}
		if _, dup := seen[skey]; dup {
			return nil, true, fmt.Errorf("collections: remote hnsw_search_pack_v1 duplicate section %s[%d]", sec.Kind, sec.Index)
		}
		seen[skey] = struct{}{}
		sections[i] = sec
		ranges = append(ranges, columnHNSWSearchPackSectionRange{start: sec.Offset, end: sec.Offset + sec.Length, section: sec})
	}
	slices.SortFunc(ranges, func(a, b columnHNSWSearchPackSectionRange) int {
		if a.start < b.start {
			return -1
		}
		if a.start > b.start {
			return 1
		}
		return 0
	})
	for i := 1; i < len(ranges); i++ {
		if ranges[i].start < ranges[i-1].end {
			return nil, true, fmt.Errorf("collections: remote hnsw_search_pack_v1 overlapping sections %s[%d] and %s[%d]", ranges[i-1].section.Kind, ranges[i-1].section.Index, ranges[i].section.Kind, ranges[i].section.Index)
		}
	}

	header := columnHNSWSearchPackHeader{
		Version:                version,
		Metric:                 decodedMetric,
		Rows:                   int(rows64),
		Dimensions:             int(dims32),
		VectorStride:           int(stride32),
		M:                      int(m32),
		EfConstruction:         int(efConst32),
		EfSearch:               int(efSearch32),
		EntryOrdinal:           int(entryOrdinal64),
		MaxLayer:               int(maxLayer32),
		AdjacencyLayerCount:    int(layerCount32),
		BaseManifestGeneration: baseIdentity.ManifestGeneration,
		BaseManifestChecksum:   baseIdentity.ManifestChecksum,
		BaseSchemaHash:         baseIdentity.SchemaHash,
		HasAuxiliaryNavigation: version == columnHNSWSearchPackVersionV3,
		TotalLength:            totalLength,
		DataOffset:             dataOffset,
		DataLength:             dataLength,
	}
	if rows64 == 0 {
		header.EntryOrdinal = -1
		header.MaxLayer = -1
	}

	if header.Rows != graph.RowCount || header.Dimensions != def.Dimensions || header.M != def.M || header.EfConstruction != def.EfConstruction || header.EfSearch != def.EfSearch {
		return nil, true, fmt.Errorf("collections: remote hnsw_search_pack_v1 header rows/dims/M/ef=(%d,%d,%d,%d,%d) want (%d,%d,%d,%d,%d)",
			header.Rows, header.Dimensions, header.M, header.EfConstruction, header.EfSearch,
			graph.RowCount, def.Dimensions, def.M, def.EfConstruction, def.EfSearch)
	}

	vectorCount, ok := checkedHNSWPackMulOK(rows64, uint64(stride32))
	if !ok {
		return nil, true, errors.New("collections: remote hnsw_search_pack_v1 vector count overflow")
	}
	vectorsSec, err := columnHNSWSearchPackRequireSection(sections, columnHNSWSearchPackSectionNormalizedVectors, 0, vectorCount, 4)
	if err != nil {
		return nil, true, err
	}
	docIDOffsetsSec, err := columnHNSWSearchPackRequireSection(sections, columnHNSWSearchPackSectionDocumentIDOffsets, 0, rows64+1, 8)
	if err != nil {
		return nil, true, err
	}
	docIDBytesSec, err := columnHNSWSearchPackFindSection(sections, columnHNSWSearchPackSectionDocumentIDBytes, 0)
	if err != nil {
		return nil, true, err
	}
	if docIDBytesSec.Count != docIDBytesSec.Length {
		return nil, true, errors.New("collections: remote hnsw_search_pack_v1 document_id_bytes count mismatch")
	}

	adjOffsetSecs := make([]columnHNSWSearchPackSection, header.AdjacencyLayerCount)
	adjNeighborSecs := make([]columnHNSWSearchPackSection, header.AdjacencyLayerCount)
	for layer := 0; layer < header.AdjacencyLayerCount; layer++ {
		offSec, err := columnHNSWSearchPackRequireSection(sections, columnHNSWSearchPackSectionAdjacencyOffsets, uint16(layer), rows64+1, 8)
		if err != nil {
			return nil, true, err
		}
		nbrSec, err := columnHNSWSearchPackFindSection(sections, columnHNSWSearchPackSectionAdjacencyNeighbors, uint16(layer))
		if err != nil {
			return nil, true, err
		}
		if nbrSec.Length%4 != 0 || nbrSec.Count != nbrSec.Length/4 || nbrSec.Count > columnHNSWSearchPackMaxNeighborsDefault {
			return nil, true, fmt.Errorf("collections: remote hnsw_search_pack_v1 adjacency layer=%d neighbors shape invalid", layer)
		}
		adjOffsetSecs[layer] = offSec
		adjNeighborSecs[layer] = nbrSec
	}

	var docIDHashSec columnHNSWSearchPackSection
	hasDocIDHash := false
	if columnHNSWSearchPackHasDocIDHash(version) {
		wantCap := columnHNSWSearchPackDocIDHashTableCap(header.Rows)
		sec, err := columnHNSWSearchPackRequireSection(sections, columnHNSWSearchPackSectionDocumentIDHash, 0, wantCap, 8)
		if err != nil {
			return nil, true, err
		}
		docIDHashSec = sec
		hasDocIDHash = true
	}

	handle := &remoteHNSWPackHandle{
		path:            path,
		baseOffset:      asset.Ref.Offset,
		assetLen:        asset.Ref.Length,
		header:          header,
		sections:        sections,
		vectorsSec:      vectorsSec,
		adjOffsetSecs:   adjOffsetSecs,
		adjNeighborSecs: adjNeighborSecs,
		docIDOffsetsSec: docIDOffsetsSec,
		docIDBytesSec:   docIDBytesSec,
		docIDHashSec:    docIDHashSec,
		hasDocIDHash:    hasDocIDHash,
		vecCache:        make(map[uint32][]float32),
		adj0Cache:       make(map[uint32][]uint32),
	}

	if header.Rows == 0 {
		return handle, true, nil
	}

	// Step 2: Prefetch layer-0 offsets + upper layers (L >= 1) + optional
	// docIDHash in ONE parallel ReadRanges burst.
	type prefetchItem struct {
		kind  string
		layer int
		sec   columnHNSWSearchPackSection
		buf   []byte
	}
	var items []prefetchItem
	items = append(items, prefetchItem{
		kind:  "adj_off_0",
		layer: 0,
		sec:   adjOffsetSecs[0],
		buf:   make([]byte, adjOffsetSecs[0].Length),
	})
	for layer := 1; layer < header.AdjacencyLayerCount; layer++ {
		items = append(items, prefetchItem{
			kind:  "adj_off",
			layer: layer,
			sec:   adjOffsetSecs[layer],
			buf:   make([]byte, adjOffsetSecs[layer].Length),
		})
		if adjNeighborSecs[layer].Length > 0 {
			items = append(items, prefetchItem{
				kind:  "adj_nbr",
				layer: layer,
				sec:   adjNeighborSecs[layer],
				buf:   make([]byte, adjNeighborSecs[layer].Length),
			})
		}
	}
	if preloadDocIDHash && hasDocIDHash && docIDHashSec.Length > 0 {
		items = append(items, prefetchItem{
			kind: "docid_hash",
			sec:  docIDHashSec,
			buf:  make([]byte, docIDHashSec.Length),
		})
	}

	offsets := make([]int64, len(items))
	lengths := make([]int64, len(items))
	dst := make([][]byte, len(items))
	for i := range items {
		offsets[i] = asset.Ref.Offset + int64(items[i].sec.Offset)
		lengths[i] = int64(items[i].sec.Length)
		dst[i] = items[i].buf
	}
	if err := readRemoteRanges(ctx, reader, offsets, lengths, dst); err != nil {
		return nil, true, fmt.Errorf("collections: remote hnsw pack metadata prefetch: %w", err)
	}

	handle.upperAdjOffsets = make([][]uint64, header.AdjacencyLayerCount)
	handle.upperAdjNeighbors = make([][]uint32, header.AdjacencyLayerCount)
	for _, item := range items {
		if got := internalcrc.Checksum(item.buf); got != item.sec.Checksum {
			return nil, true, fmt.Errorf("collections: remote hnsw_search_pack_v1 section %s[%d] checksum=%08x want %08x", item.sec.Kind, item.sec.Index, got, item.sec.Checksum)
		}
		switch item.kind {
		case "adj_off_0":
			handle.layer0Offsets = decodeUint64SliceLE(item.buf)
		case "adj_off":
			handle.upperAdjOffsets[item.layer] = decodeUint64SliceLE(item.buf)
		case "adj_nbr":
			handle.upperAdjNeighbors[item.layer] = decodeUint32SliceLE(item.buf)
		case "docid_hash":
			table := decodeUint64SliceLE(item.buf)
			if err := validateColumnHNSWSearchPackDocIDHashWithContext(ctx, rows64, table); err != nil {
				return nil, true, err
			}
			handle.docIDHash = table
		}
	}

	// Validate layer-0 offsets monotonicity and neighbor count bound.
	if len(handle.layer0Offsets) != header.Rows+1 || handle.layer0Offsets[0] != 0 || handle.layer0Offsets[header.Rows] != adjNeighborSecs[0].Count {
		return nil, true, errors.New("collections: remote hnsw_search_pack_v1 layer-0 offsets invalid")
	}
	for i := 1; i < len(handle.layer0Offsets); i++ {
		if handle.layer0Offsets[i] < handle.layer0Offsets[i-1] {
			return nil, true, fmt.Errorf("collections: remote hnsw_search_pack_v1 layer-0 offsets not monotonic at row=%d", i-1)
		}
	}
	for layer := 1; layer < header.AdjacencyLayerCount; layer++ {
		if err := validateColumnHNSWSearchPackAdjacency(layer, rows64, handle.upperAdjOffsets[layer], handle.upperAdjNeighbors[layer]); err != nil {
			return nil, true, err
		}
	}

	return handle, true, nil
}

func (h *remoteHNSWPackHandle) ensureDocIDHashLoaded(ctx context.Context, reader io.ReaderAt) ([]uint64, error) {
	if !h.hasDocIDHash || h.docIDHashSec.Length == 0 {
		return nil, nil
	}
	h.docIDHashMu.Lock()
	defer h.docIDHashMu.Unlock()
	if len(h.docIDHash) > 0 {
		return h.docIDHash, nil
	}
	buf := make([]byte, h.docIDHashSec.Length)
	if err := readRemoteRanges(ctx, reader, []int64{h.baseOffset + int64(h.docIDHashSec.Offset)}, []int64{int64(h.docIDHashSec.Length)}, [][]byte{buf}); err != nil {
		return nil, fmt.Errorf("collections: remote hnsw pack document_id_hash read: %w", err)
	}
	if got := internalcrc.Checksum(buf); got != h.docIDHashSec.Checksum {
		return nil, fmt.Errorf("collections: remote hnsw_search_pack_v1 document_id_hash checksum=%08x want %08x", got, h.docIDHashSec.Checksum)
	}
	table := decodeUint64SliceLE(buf)
	if err := validateColumnHNSWSearchPackDocIDHashWithContext(ctx, uint64(h.header.Rows), table); err != nil {
		return nil, err
	}
	h.docIDHash = table
	return table, nil
}

func prepareRemoteHNSWQuery(metric VectorMetric, query []float32) ([]float32, error) {
	dims := len(query)
	out := make([]float32, dims)
	if metric == VectorMetricCosine {
		invNorm, err := columnVectorGraphInvNorm(query)
		if err != nil {
			return nil, fmt.Errorf("collections: cosine vector query: %w", err)
		}
		for i, v := range query {
			out[i] = v * invNorm
		}
		return out, nil
	}
	if err := validateFloat32Vector(query); err != nil {
		return nil, fmt.Errorf("collections: vector query: %w", err)
	}
	copy(out, query)
	return out, nil
}

func scoreRemoteHNSWVector(metric VectorMetric, normalizedQuery, vec []float32) float64 {
	if metric == VectorMetricL2 {
		return -columnVectorGraphNativeL2SquaredFloat64(normalizedQuery, vec)
	}
	score := float64(vectorDotProductFloat32(normalizedQuery, vec))
	if metric == VectorMetricInnerProduct && (math.IsNaN(score) || math.IsInf(score, 0)) {
		score = columnVectorGraphNativeDotProductFloat64(normalizedQuery, vec)
	}
	return score
}

func (h *remoteHNSWPackHandle) fetchVectors(ctx context.Context, reader io.ReaderAt, ords []uint32) ([][]float32, error) {
	out := make([][]float32, len(ords))
	if len(ords) == 0 {
		return out, nil
	}

	var missPositions []int
	var uniqueMissing []uint32
	seenMissing := make(map[uint32]int)

	h.cacheMu.RLock()
	for i, ord := range ords {
		if vec, ok := h.vecCache[ord]; ok {
			out[i] = vec
			continue
		}
		missPositions = append(missPositions, i)
		if _, exists := seenMissing[ord]; !exists {
			seenMissing[ord] = len(uniqueMissing)
			uniqueMissing = append(uniqueMissing, ord)
		}
	}
	h.cacheMu.RUnlock()

	if len(uniqueMissing) == 0 {
		return out, nil
	}

	dims := h.header.Dimensions
	strideBytes := int64(h.header.VectorStride) * 4
	vecBytes := int64(dims) * 4
	secBase := h.baseOffset + int64(h.vectorsSec.Offset)

	offsets := make([]int64, len(uniqueMissing))
	lengths := make([]int64, len(uniqueMissing))
	dst := make([][]byte, len(uniqueMissing))
	slab := make([]byte, int64(len(uniqueMissing))*vecBytes)
	for i, ord := range uniqueMissing {
		if int(ord) >= h.header.Rows {
			return nil, fmt.Errorf("collections: remote hnsw vector ordinal=%d outside rows=%d", ord, h.header.Rows)
		}
		offsets[i] = secBase + int64(ord)*strideBytes
		lengths[i] = vecBytes
		dst[i] = slab[int64(i)*vecBytes : int64(i+1)*vecBytes]
	}

	if err := readRemoteRanges(ctx, reader, offsets, lengths, dst); err != nil {
		return nil, fmt.Errorf("collections: remote hnsw vector batch read: %w", err)
	}

	fetched := make([][]float32, len(uniqueMissing))
	for i := range uniqueMissing {
		vec := decodeFloat32SliceLE(dst[i])
		for d, v := range vec {
			if math.IsNaN(float64(v)) || math.IsInf(float64(v), 0) {
				return nil, fmt.Errorf("collections: remote hnsw vector ordinal=%d dim=%d is not finite", uniqueMissing[i], d)
			}
		}
		fetched[i] = vec
	}

	h.cacheMu.Lock()
	if len(h.vecCache)+len(uniqueMissing) > remoteHNSWMaxCachedVectors {
		clear(h.vecCache)
	}
	for i, ord := range uniqueMissing {
		h.vecCache[ord] = fetched[i]
	}
	h.cacheMu.Unlock()

	for _, pos := range missPositions {
		ord := ords[pos]
		out[pos] = fetched[seenMissing[ord]]
	}
	return out, nil
}

func (h *remoteHNSWPackHandle) fetchLayer0Neighbors(ctx context.Context, reader io.ReaderAt, ords []uint32) ([][]uint32, error) {
	out := make([][]uint32, len(ords))
	if len(ords) == 0 {
		return out, nil
	}

	var missPositions []int
	var uniqueMissing []uint32
	seenMissing := make(map[uint32]int)

	h.cacheMu.RLock()
	for i, ord := range ords {
		if int(ord) >= h.header.Rows {
			h.cacheMu.RUnlock()
			return nil, fmt.Errorf("collections: remote hnsw layer-0 ordinal=%d outside rows=%d", ord, h.header.Rows)
		}
		if h.layer0Offsets[ord] == h.layer0Offsets[ord+1] {
			continue
		}
		if nbrs, ok := h.adj0Cache[ord]; ok {
			out[i] = nbrs
			continue
		}
		missPositions = append(missPositions, i)
		if _, exists := seenMissing[ord]; !exists {
			seenMissing[ord] = len(uniqueMissing)
			uniqueMissing = append(uniqueMissing, ord)
		}
	}
	h.cacheMu.RUnlock()

	if len(uniqueMissing) == 0 {
		return out, nil
	}

	secBase := h.baseOffset + int64(h.adjNeighborSecs[0].Offset)
	offsets := make([]int64, len(uniqueMissing))
	lengths := make([]int64, len(uniqueMissing))
	dst := make([][]byte, len(uniqueMissing))
	for i, ord := range uniqueMissing {
		start := h.layer0Offsets[ord]
		end := h.layer0Offsets[ord+1]
		byteLen := int64(end-start) * 4
		offsets[i] = secBase + int64(start)*4
		lengths[i] = byteLen
		dst[i] = make([]byte, byteLen)
	}

	if err := readRemoteRanges(ctx, reader, offsets, lengths, dst); err != nil {
		return nil, fmt.Errorf("collections: remote hnsw layer-0 adjacency batch read: %w", err)
	}

	rowsU32 := uint32(h.header.Rows)
	fetched := make([][]uint32, len(uniqueMissing))
	for i := range uniqueMissing {
		nbrs := decodeUint32SliceLE(dst[i])
		for _, nbr := range nbrs {
			if nbr >= rowsU32 {
				return nil, fmt.Errorf("collections: remote hnsw layer-0 neighbor=%d outside rows=%d", nbr, rowsU32)
			}
		}
		fetched[i] = nbrs
	}

	h.cacheMu.Lock()
	if len(h.adj0Cache)+len(uniqueMissing) > remoteHNSWMaxCachedAdj0 {
		clear(h.adj0Cache)
	}
	for i, ord := range uniqueMissing {
		h.adj0Cache[ord] = fetched[i]
	}
	h.cacheMu.Unlock()

	for _, pos := range missPositions {
		ord := ords[pos]
		out[pos] = fetched[seenMissing[ord]]
	}
	return out, nil
}

func (h *remoteHNSWPackHandle) fetchDocIDs(ctx context.Context, reader io.ReaderAt, ords []uint32) ([][]byte, error) {
	if len(ords) == 0 {
		return nil, nil
	}
	offBase := h.baseOffset + int64(h.docIDOffsetsSec.Offset)
	offsets := make([]int64, len(ords))
	lengths := make([]int64, len(ords))
	offDst := make([][]byte, len(ords))
	slab := make([]byte, len(ords)*16)
	for i, ord := range ords {
		if int(ord) >= h.header.Rows {
			return nil, fmt.Errorf("collections: remote hnsw docID ordinal=%d outside rows=%d", ord, h.header.Rows)
		}
		offsets[i] = offBase + int64(ord)*8
		lengths[i] = 16
		offDst[i] = slab[i*16 : (i+1)*16]
	}
	if err := readRemoteRanges(ctx, reader, offsets, lengths, offDst); err != nil {
		return nil, fmt.Errorf("collections: remote hnsw docID offsets read: %w", err)
	}

	bytesBase := h.baseOffset + int64(h.docIDBytesSec.Offset)
	byteOffsets := make([]int64, len(ords))
	byteLengths := make([]int64, len(ords))
	idDst := make([][]byte, len(ords))
	for i := range ords {
		start := binary.LittleEndian.Uint64(offDst[i][:8])
		end := binary.LittleEndian.Uint64(offDst[i][8:16])
		if end < start || end > h.docIDBytesSec.Length {
			return nil, fmt.Errorf("collections: remote hnsw docID ordinal=%d invalid bounds [%d,%d)", ords[i], start, end)
		}
		byteOffsets[i] = bytesBase + int64(start)
		byteLengths[i] = int64(end - start)
		idDst[i] = make([]byte, end-start)
	}
	if err := readRemoteRanges(ctx, reader, byteOffsets, byteLengths, idDst); err != nil {
		return nil, fmt.Errorf("collections: remote hnsw docID bytes read: %w", err)
	}
	return idDst, nil
}

type remoteHNSWCandidate struct {
	ordinal uint32
	score   float64
}

func remoteCandidateBetter(a, b remoteHNSWCandidate) bool {
	if a.score != b.score {
		return a.score > b.score
	}
	return a.ordinal < b.ordinal
}

// max-heap: best candidate at index 0.
type remoteHNSWMaxHeap []remoteHNSWCandidate

func (h remoteHNSWMaxHeap) Len() int           { return len(h) }
func (h remoteHNSWMaxHeap) Less(i, j int) bool { return remoteCandidateBetter(h[i], h[j]) }
func (h remoteHNSWMaxHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *remoteHNSWMaxHeap) Push(x any)        { *h = append(*h, x.(remoteHNSWCandidate)) }
func (h *remoteHNSWMaxHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	*h = old[:n-1]
	return item
}

// min-heap: worst candidate at index 0.
type remoteHNSWMinHeap []remoteHNSWCandidate

func (h remoteHNSWMinHeap) Len() int           { return len(h) }
func (h remoteHNSWMinHeap) Less(i, j int) bool { return remoteCandidateBetter(h[j], h[i]) }
func (h remoteHNSWMinHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *remoteHNSWMinHeap) Push(x any)        { *h = append(*h, x.(remoteHNSWCandidate)) }
func (h *remoteHNSWMinHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	*h = old[:n-1]
	return item
}

func (h *remoteHNSWPackHandle) searchWavefront(
	ctx context.Context,
	reader io.ReaderAt,
	normalizedQuery []float32,
	ef int,
	allowBitset []uint64,
) ([]remoteHNSWCandidate, VectorIndexSearchStats, error) {
	var stats VectorIndexSearchStats
	rows := h.header.Rows
	if rows == 0 || ef <= 0 {
		return nil, stats, nil
	}
	if ef > rows {
		ef = rows
	}

	curr := uint32(h.header.EntryOrdinal)
	entryVecs, err := h.fetchVectors(ctx, reader, []uint32{curr})
	if err != nil {
		return nil, stats, err
	}
	currScore := scoreRemoteHNSWVector(h.header.Metric, normalizedQuery, entryVecs[0])
	stats.VisitedNodes++

	// Upper layers (maxLayer -> 1): greedy descent.
	for layer := h.header.MaxLayer; layer >= 1; layer-- {
		offsets := h.upperAdjOffsets[layer]
		neighbors := h.upperAdjNeighbors[layer]
		for {
			if err := ctx.Err(); err != nil {
				return nil, stats, err
			}
			start, end := offsets[curr], offsets[curr+1]
			if start >= end {
				break
			}
			nbrs := neighbors[start:end]
			stats.Edges += uint64(len(nbrs))
			stats.VisitedEdges += uint64(len(nbrs))

			vecs, err := h.fetchVectors(ctx, reader, nbrs)
			if err != nil {
				return nil, stats, err
			}
			improved := false
			best := curr
			bestScore := currScore
			for i, u := range nbrs {
				s := scoreRemoteHNSWVector(h.header.Metric, normalizedQuery, vecs[i])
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

	// Layer 0: Wavefront-batched beam search.
	visited := make([]uint64, (rows+63)>>6)
	visited[curr>>6] |= uint64(1) << (curr & 63)

	candidates := make(remoteHNSWMaxHeap, 0, ef*2)
	results := make(remoteHNSWMinHeap, 0, ef+1)
	entryCand := remoteHNSWCandidate{ordinal: curr, score: currScore}
	heap.Push(&candidates, entryCand)
	stats.Candidates++
	if allowBitset == nil || onlineBitsetContains(allowBitset, int(curr)) {
		heap.Push(&results, entryCand)
	}

	waveOrds := make([]uint32, 0, remoteHNSWWavefrontWidth)
	unvisited := make([]uint32, 0, remoteHNSWWavefrontWidth*h.header.M*2)

	for len(candidates) > 0 {
		if err := ctx.Err(); err != nil {
			return nil, stats, err
		}
		waveOrds = waveOrds[:0]
		for len(waveOrds) < remoteHNSWWavefrontWidth && len(candidates) > 0 {
			if len(results) >= ef && !remoteCandidateBetter(candidates[0], results[0]) {
				break
			}
			popped := heap.Pop(&candidates).(remoteHNSWCandidate)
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

		vecs, err := h.fetchVectors(ctx, reader, unvisited)
		if err != nil {
			return nil, stats, err
		}

		for i, u := range unvisited {
			s := scoreRemoteHNSWVector(h.header.Metric, normalizedQuery, vecs[i])
			stats.VisitedNodes++
			stats.Candidates++
			cand := remoteHNSWCandidate{ordinal: u, score: s}
			if allowBitset == nil {
				if len(results) < ef {
					heap.Push(&results, cand)
					heap.Push(&candidates, cand)
				} else if remoteCandidateBetter(cand, results[0]) {
					results[0] = cand
					heap.Fix(&results, 0)
					heap.Push(&candidates, cand)
				}
			} else {
				eligible := onlineBitsetContains(allowBitset, int(u))
				if eligible {
					if len(results) < ef {
						heap.Push(&results, cand)
						heap.Push(&candidates, cand)
					} else if remoteCandidateBetter(cand, results[0]) {
						results[0] = cand
						heap.Fix(&results, 0)
						heap.Push(&candidates, cand)
					}
				} else if len(results) < ef || remoteCandidateBetter(cand, results[0]) {
					// Keep disallowed nodes on the frontier for graph connectivity.
					heap.Push(&candidates, cand)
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
	return sorted, stats, nil
}

func (h *remoteHNSWPackHandle) searchUnfiltered(
	ctx context.Context,
	reader io.ReaderAt,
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
	candidates, stats, err := h.searchWavefront(ctx, reader, normalizedQuery, ef, nil)
	if err != nil {
		return nil, stats, err
	}
	if len(candidates) > opts.TopK {
		candidates = candidates[:opts.TopK]
	}
	if len(candidates) == 0 {
		return nil, stats, nil
	}
	ords := make([]uint32, len(candidates))
	for i, c := range candidates {
		ords[i] = c.ordinal
	}
	docIDs, err := h.fetchDocIDs(ctx, reader, ords)
	if err != nil {
		return nil, stats, err
	}
	out := make([]VectorIndexSearchResult, len(candidates))
	for i, c := range candidates {
		out[i] = VectorIndexSearchResult{
			ID:      docIDs[i],
			Ordinal: int(c.ordinal),
			Score:   c.score,
		}
	}
	return out, stats, nil
}

func (h *remoteHNSWPackHandle) searchFiltered(
	ctx context.Context,
	reader io.ReaderAt,
	normalizedQuery []float32,
	opts VectorIndexSearchOptions,
	allowSet SortedDocIDSet,
) ([]VectorIndexSearchResult, VectorIndexSearchStats, error) {
	var stats VectorIndexSearchStats
	stats.FilteredTotalLiveVectors = uint64(h.header.Rows)
	if len(allowSet.IDs) == 0 {
		stats.FilteredRoute = FilteredVectorRouteExactBitmap
		return nil, stats, nil
	}

	// Step 3a: Tiny filter direct bypass (<= 256 allowed IDs) — ZERO graph traversal.
	if len(allowSet.IDs) <= remoteHNSWTinyFilterMaxIDs {
		return h.searchTinyFilterDirect(ctx, reader, normalizedQuery, opts, allowSet)
	}

	// Step 3b: General filter (> 256 allowed IDs) — lazily load docIDHash table
	// once and build compact allowBitset in RAM.
	table, err := h.ensureDocIDHashLoaded(ctx, reader)
	if err != nil {
		return nil, stats, err
	}
	if len(table) == 0 || (len(table)&(len(table)-1)) != 0 {
		return nil, stats, errors.New("collections: remote hnsw document_id_hash table invalid")
	}

	rows := h.header.Rows
	allowBitset := make([]uint64, (rows+63)>>6)
	mask := uint64(len(table) - 1)
	eligibleCount := 0
	for _, id := range allowSet.IDs {
		hv := hashDocIDBytes(id)
		tag := hv >> 32
		pos := hv & mask
		for {
			entry := table[pos]
			if entry == 0 {
				break
			}
			if (entry >> 32) == tag {
				ord := uint32(entry) - 1
				if int(ord) < rows {
					w := ord >> 6
					b := uint64(1) << (ord & 63)
					if allowBitset[w]&b == 0 {
						allowBitset[w] |= b
						eligibleCount++
					}
				}
			}
			pos = (pos + 1) & mask
		}
	}

	stats.FilteredEligibleDocs = uint64(eligibleCount)
	if eligibleCount == 0 {
		stats.FilteredRoute = FilteredVectorRouteExactBitmap
		return nil, stats, nil
	}

	ef := opts.EfSearch
	if ef <= 0 {
		ef = h.header.EfSearch
	}
	if ef < opts.TopK {
		ef = opts.TopK
	}
	if ef > rows {
		ef = rows
	}

	candidates, waveStats, err := h.searchWavefront(ctx, reader, normalizedQuery, ef, allowBitset)
	if err != nil {
		return nil, stats, err
	}
	stats = waveStats
	stats.FilteredRoute = FilteredVectorRouteBitmapGatedHNSW
	stats.FilteredEligibleDocs = uint64(eligibleCount)
	stats.FilteredTotalLiveVectors = uint64(rows)
	stats.FilteredEffectiveEfSearch = uint64(ef)

	if len(candidates) == 0 {
		return nil, stats, nil
	}

	// Step 5: Materialize top max(TopK*2, 32) candidates and verify exact docID
	// membership against allowSet to eliminate any theoretical 2^-32 tag collision.
	materializeCount := max(opts.TopK*2, 32)
	if materializeCount > len(candidates) {
		materializeCount = len(candidates)
	}
	ords := make([]uint32, materializeCount)
	for i := 0; i < materializeCount; i++ {
		ords[i] = candidates[i].ordinal
	}
	docIDs, err := h.fetchDocIDs(ctx, reader, ords)
	if err != nil {
		return nil, stats, err
	}

	normalizedAllow := normalizeSortedDocIDSet(allowSet)
	out := make([]VectorIndexSearchResult, 0, min(opts.TopK, materializeCount))
	for i := 0; i < materializeCount && len(out) < opts.TopK; i++ {
		if !sortedDocIDSetContains(normalizedAllow, docIDs[i]) {
			continue
		}
		out = append(out, VectorIndexSearchResult{
			ID:      docIDs[i],
			Ordinal: int(candidates[i].ordinal),
			Score:   candidates[i].score,
		})
	}
	return out, stats, nil
}

// searchTinyFilterDirect handles filtered search with <= 256 allowed IDs by
// probing 8-slot windows in SectionDocumentIDHash, verifying exact docIDs, and
// scoring ONLY those exact vectors with zero HNSW graph traversal.
func (h *remoteHNSWPackHandle) searchTinyFilterDirect(
	ctx context.Context,
	reader io.ReaderAt,
	normalizedQuery []float32,
	opts VectorIndexSearchOptions,
	allowSet SortedDocIDSet,
) ([]VectorIndexSearchResult, VectorIndexSearchStats, error) {
	var stats VectorIndexSearchStats
	stats.FilteredRoute = FilteredVectorRouteExactBitmap
	stats.FilteredTotalLiveVectors = uint64(h.header.Rows)

	normalizedAllow := normalizeSortedDocIDSet(allowSet)
	if len(normalizedAllow.IDs) == 0 {
		return nil, stats, nil
	}

	tableCap := h.docIDHashSec.Count
	if tableCap == 0 || (tableCap&(tableCap-1)) != 0 {
		return nil, stats, errors.New("collections: remote hnsw document_id_hash capacity invalid")
	}
	mask := tableCap - 1
	rows := h.header.Rows

	var candOrds []uint32
	seenCand := make(map[uint32]struct{}, len(normalizedAllow.IDs))

	// If docIDHash is already cached in RAM, probe directly with 0 Range GETs.
	h.docIDHashMu.Lock()
	cachedTable := h.docIDHash
	h.docIDHashMu.Unlock()

	if len(cachedTable) == int(tableCap) {
		for _, id := range normalizedAllow.IDs {
			hv := hashDocIDBytes(id)
			tag := hv >> 32
			pos := hv & mask
			for {
				entry := cachedTable[pos]
				if entry == 0 {
					break
				}
				if (entry >> 32) == tag {
					ord := uint32(entry) - 1
					if int(ord) < rows {
						if _, dup := seenCand[ord]; !dup {
							seenCand[ord] = struct{}{}
							candOrds = append(candOrds, ord)
						}
					}
				}
				pos = (pos + 1) & mask
			}
		}
	} else {
		// Remote 8-slot probe windows in 1 parallel ReadRanges call (with
		// follow-up only for rare > 8-slot linear probe chains).
		type probeState struct {
			tag      uint64
			nextSlot uint64
			probed   uint64
		}
		active := make([]probeState, len(normalizedAllow.IDs))
		for i, id := range normalizedAllow.IDs {
			hv := hashDocIDBytes(id)
			active[i] = probeState{
				tag:      hv >> 32,
				nextSlot: hv & mask,
			}
		}
		hashSecBase := h.baseOffset + int64(h.docIDHashSec.Offset)
		for len(active) > 0 {
			type rangeRef struct {
				probeIdx int
				part     int // 0 = main, 1 = wrap-around
			}
			var (
				offsets []int64
				lengths []int64
				dst     [][]byte
				refs    []rangeRef
			)
			for i, ps := range active {
				win := uint64(remoteHNSWHashProbeWindow)
				if remaining := tableCap - ps.probed; win > remaining {
					win = remaining
				}
				first := win
				if ps.nextSlot+first > tableCap {
					first = tableCap - ps.nextSlot
				}
				offsets = append(offsets, hashSecBase+int64(ps.nextSlot)*8)
				lengths = append(lengths, int64(first)*8)
				dst = append(dst, make([]byte, first*8))
				refs = append(refs, rangeRef{probeIdx: i, part: 0})
				if second := win - first; second > 0 {
					offsets = append(offsets, hashSecBase)
					lengths = append(lengths, int64(second)*8)
					dst = append(dst, make([]byte, second*8))
					refs = append(refs, rangeRef{probeIdx: i, part: 1})
				}
			}
			if err := readRemoteRanges(ctx, reader, offsets, lengths, dst); err != nil {
				return nil, stats, fmt.Errorf("collections: remote hnsw tiny-filter hash probe read: %w", err)
			}

			done := make([]bool, len(active))
			slotsRead := make([]uint64, len(active))
			for rIdx, ref := range refs {
				ps := active[ref.probeIdx]
				if done[ref.probeIdx] {
					continue
				}
				raw := dst[rIdx]
				count := uint64(len(raw) / 8)
				for s := uint64(0); s < count; s++ {
					entry := binary.LittleEndian.Uint64(raw[s*8:])
					if entry == 0 {
						done[ref.probeIdx] = true
						break
					}
					if (entry >> 32) == ps.tag {
						ord := uint32(entry) - 1
						if int(ord) < rows {
							if _, dup := seenCand[ord]; !dup {
								seenCand[ord] = struct{}{}
								candOrds = append(candOrds, ord)
							}
						}
					}
				}
				slotsRead[ref.probeIdx] += count
			}

			nextActive := active[:0]
			for i, ps := range active {
				if done[i] {
					continue
				}
				ps.probed += slotsRead[i]
				if ps.probed >= tableCap {
					continue
				}
				ps.nextSlot = (ps.nextSlot + slotsRead[i]) & mask
				nextActive = append(nextActive, ps)
			}
			active = nextActive
		}
	}

	if len(candOrds) == 0 {
		return nil, stats, nil
	}

	// Verify exact docIDBytes in 1 parallel offset read + 1 parallel bytes read.
	docIDs, err := h.fetchDocIDs(ctx, reader, candOrds)
	if err != nil {
		return nil, stats, err
	}
	verifiedOrds := make([]uint32, 0, len(candOrds))
	verifiedIDs := make([][]byte, 0, len(candOrds))
	for i, ord := range candOrds {
		if sortedDocIDSetContains(normalizedAllow, docIDs[i]) {
			verifiedOrds = append(verifiedOrds, ord)
			verifiedIDs = append(verifiedIDs, docIDs[i])
		}
	}
	stats.FilteredEligibleDocs = uint64(len(verifiedOrds))
	if len(verifiedOrds) == 0 {
		return nil, stats, nil
	}

	// Fetch ONLY the exact verified vectors in 1 parallel ReadRanges call.
	vecs, err := h.fetchVectors(ctx, reader, verifiedOrds)
	if err != nil {
		return nil, stats, err
	}

	scored := make([]VectorIndexSearchResult, 0, len(verifiedOrds))
	for i, ord := range verifiedOrds {
		score := scoreRemoteHNSWVector(h.header.Metric, normalizedQuery, vecs[i])
		if math.IsNaN(score) || math.IsInf(score, 0) {
			continue
		}
		scored = append(scored, VectorIndexSearchResult{
			ID:      verifiedIDs[i],
			Ordinal: int(ord),
			Score:   score,
		})
	}
	slices.SortFunc(scored, func(a, b VectorIndexSearchResult) int {
		if a.Score != b.Score {
			if a.Score > b.Score {
				return -1
			}
			return 1
		}
		if a.Ordinal < b.Ordinal {
			return -1
		}
		if a.Ordinal > b.Ordinal {
			return 1
		}
		return 0
	})
	if len(scored) > opts.TopK {
		scored = scored[:opts.TopK]
	}
	stats.Candidates = uint64(len(verifiedOrds))
	stats.VisitedNodes = uint64(len(verifiedOrds))
	return scored, stats, nil
}
