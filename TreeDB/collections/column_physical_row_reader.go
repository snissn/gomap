package collections

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"strconv"
	"unsafe"

	"github.com/snissn/gomap/TreeDB/internal/workstats"
)

const defaultColumnPhysicalRowReaderMaxDecodedBlocks = 4

var errColumnPhysicalRowOrdinalOutOfBounds = errors.New("physical column row ordinal outside row_count")

var columnPhysicalNativeLittleEndian = func() bool {
	var value uint16 = 1
	return *(*byte)(unsafe.Pointer(&value)) == 1
}()

type columnPhysicalRowReaderOptions struct {
	operationLocal    bool
	ProjectedColumns  []string
	MaxDecodedBlocks  int
	RequireInsertOnly bool
}

type columnPhysicalRowReaderStats struct {
	Rows                   int
	Granules               int
	OpenGranulesRead       int
	OpenPhysicalBytesRead  int64
	OpenSegmentCacheHits   uint64
	OpenSegmentCacheMisses uint64

	RowFetches             uint64
	BatchFetches           uint64
	RowsFetched            uint64
	CacheHits              uint64
	CacheMisses            uint64
	DecodedBlocks          uint64
	BlockEvictions         uint64
	GranulesTouched        uint64
	PhysicalBytesRead      int64
	ResidentBytes          int64
	MaxResidentBytes       int64
	SegmentFileCacheHits   uint64
	SegmentFileCacheMisses uint64
}

type columnPhysicalFixedIDBlockCacheKey struct {
	generation        uint64
	partID            uint64
	appliedCommandLSN uint64
	schemaHash        uint64
	operation         ColumnPublishOperation
	fileID            uint32
	refOffset         int64
	refLength         int64
	refChecksum       uint32
	rawPtr            uintptr
	blockIdx          int
	compStart         int64
	compLen           int64
}

type columnPhysicalFixedIDBlockCache struct {
	valid   bool
	key     columnPhysicalFixedIDBlockCacheKey
	buf     []byte
	data    []byte
	decodes uint64
}

func (c *columnPhysicalFixedIDBlockCache) lookup(key columnPhysicalFixedIDBlockCacheKey, expectedBytes int) ([]byte, bool) {
	if c == nil || !c.valid || c.key != key || len(c.data) != expectedBytes {
		return nil, false
	}
	return c.data, true
}

func (c *columnPhysicalFixedIDBlockCache) decode(key columnPhysicalFixedIDBlockCacheKey, compressed []byte, expectedBytes int) ([]byte, error) {
	decoded, err := decompressColumnPhysicalFixedIDBlockZSTDReuse(&c.buf, compressed, expectedBytes)
	if err != nil {
		c.valid = false
		c.data = nil
		return nil, err
	}
	c.key = key
	c.data = decoded
	c.valid = true
	c.decodes++
	return decoded, nil
}

type columnPhysicalRowReaderScratch struct {
	Values            []columnDeclaredValue
	Float32Values     []float32
	Uint32Values      []uint32
	Bytes             []byte
	fixedIDBlockCache columnPhysicalFixedIDBlockCache
}

// columnPhysicalRowReader is a bounded, row-oriented physical column reader.
// It is intentionally generic column-store machinery: callers fetch projected
// rows by ordinal and provide worker-local scratch. Returned IDs alias cached
// asset bytes or scratch for encoded row-ID ranges; returned values and
// vector/adjacency slices alias scratch and are invalid after the next fetch
// using the same scratch or after reader close.
//
// The reader is not concurrency-safe. Parallel consumers must use independent
// readers or add synchronization above this internal contract.
type columnPhysicalRowReader struct {
	view       columnPhysicalScanSnapshotView
	projection columnPhysicalScanProjection
	readCache  columnPhysicalAssetReadCache
	closeView  func()
	ranges     []columnPhysicalRowReaderRange
	totalRows  int
	maxBlocks  int
	blocks     map[int]*columnPhysicalRowReaderBlock
	lru        []int
	// lastRangeIndex/lastBlock are a one-entry hot path over the existing bounded
	// block cache. They avoid repeating binary range lookup and map/LRU work
	// when graph/native readers fetch many rows from the same physical granule.
	lastRangeIndex int
	lastBlock      *columnPhysicalRowReaderBlock
	closed         bool
	stats          columnPhysicalRowReaderStats
}

type columnPhysicalRowReaderRange struct {
	assetOrdinal int
	ref          ColumnAssetRef
	startOrdinal int
	rowCount     int
	version      uint16
	header       columnPhysicalAssetScanHeader
	rowsOffset   int
}

type columnPhysicalRowReaderBlock struct {
	assetOrdinal  int
	raw           []byte
	version       uint16
	header        columnPhysicalAssetScanHeader
	rowOffsets    []int
	rowEncoding   string
	fixedIDStart  int
	fixedIDWidth  int
	denseIDBase   uint64
	fixedIDBlocks columnPhysicalAssetFixedIDBlocksMeta
	refFileID     uint32
	refOffset     int64
	refLength     int64
	refChecksum   uint32
	residentBytes int64
}

func (b *columnPhysicalRowReaderBlock) rowCount() int {
	if b == nil {
		return 0
	}
	if isColumnPhysicalAssetEncodedIDVersion(b.version) {
		return b.header.RowCount
	}
	return len(b.rowOffsets)
}

type columnPhysicalAssetReaderRowIndex struct {
	offsets       []int
	rowEncoding   string
	fixedIDStart  int
	fixedIDWidth  int
	denseIDBase   uint64
	fixedIDBlocks columnPhysicalAssetFixedIDBlocksMeta
}

type columnPhysicalRowReaderRow struct {
	Preserved         *columnRowCoordinates
	Generation        uint64
	PartID            uint64
	AppliedCommandLSN uint64
	Operation         ColumnPublishOperation
	Ordinal           int
	RowIndex          int
	ID                []byte
	Values            []columnDeclaredValue
	Deleted           bool
}

func (c *Collection) openColumnPhysicalRowReader(opts columnPhysicalRowReaderOptions) (*columnPhysicalRowReader, error) {
	view, closeView, err := c.prepareColumnPhysicalScanSnapshotView()
	if err != nil {
		if closeView != nil {
			closeView()
		}
		return nil, err
	}
	return newColumnPhysicalRowReaderFromSnapshotViewWithClose(view, opts, closeView)
}

func newColumnPhysicalRowReaderFromSnapshotView(view columnPhysicalScanSnapshotView, opts columnPhysicalRowReaderOptions) (*columnPhysicalRowReader, error) {
	return newColumnPhysicalRowReaderFromSnapshotViewWithClose(view, opts, nil)
}

func newColumnPhysicalRowReaderFromSnapshotViewWithClose(view columnPhysicalScanSnapshotView, opts columnPhysicalRowReaderOptions, closeView func()) (_ *columnPhysicalRowReader, err error) {
	cleanupCloseView := closeView
	if cleanupCloseView != nil {
		defer func() {
			if err != nil && cleanupCloseView != nil {
				cleanupCloseView()
			}
		}()
	}
	cfg := view.Config
	if !view.ColumnStoreEnabled || !cfg.Enabled {
		return nil, errors.New("collections: physical column row reader requires enabled column_store")
	}
	if cfg.ActiveManifest == nil {
		return nil, errors.New("collections: physical column row reader requires active column manifest")
	}
	if opts.RequireInsertOnly && view.MutationParts != 0 {
		return nil, errColumnPhysicalQueryNeedsVisibility
	}
	if opts.MaxDecodedBlocks < 0 {
		return nil, errors.New("collections: physical column row reader max decoded blocks cannot be negative")
	}
	maxBlocks := opts.MaxDecodedBlocks
	if maxBlocks == 0 {
		maxBlocks = defaultColumnPhysicalRowReaderMaxDecodedBlocks
	}
	projection, err := newColumnPhysicalScanProjection(cfg, opts.ProjectedColumns)
	if err != nil {
		return nil, err
	}
	readCache, err := newColumnPhysicalAssetReadCache(view.ColumnAssetRootDir, view.AssetNamespace)
	if err != nil {
		return nil, err
	}
	readCache.operationLocal = opts.operationLocal
	reader := &columnPhysicalRowReader{
		view:           view,
		projection:     projection,
		readCache:      readCache,
		closeView:      closeView,
		maxBlocks:      maxBlocks,
		blocks:         make(map[int]*columnPhysicalRowReaderBlock, maxBlocks),
		lastRangeIndex: -1,
		stats: columnPhysicalRowReaderStats{
			Granules: len(view.AssetRefs),
		},
	}
	cleanupCloseView = nil
	if err := reader.buildOrdinalRanges(); err != nil {
		_ = reader.Close()
		return nil, err
	}
	return reader, nil
}

func (r *columnPhysicalRowReader) Close() error {
	if r == nil || r.closed {
		return nil
	}
	r.closed = true
	var closeErr error
	if err := r.readCache.close(); err != nil {
		closeErr = err
	}
	for key := range r.blocks {
		delete(r.blocks, key)
	}
	r.lru = r.lru[:0]
	r.lastRangeIndex = -1
	r.lastBlock = nil
	r.stats.ResidentBytes = 0
	if r.closeView != nil {
		r.closeView()
		r.closeView = nil
	}
	return closeErr
}

func (r *columnPhysicalRowReader) RowCount() int {
	if r == nil {
		return 0
	}
	return r.totalRows
}

func (r *columnPhysicalRowReader) Stats() columnPhysicalRowReaderStats {
	if r == nil {
		return columnPhysicalRowReaderStats{}
	}
	stats := r.stats
	stats.SegmentFileCacheHits = r.readCache.hits
	stats.SegmentFileCacheMisses = r.readCache.misses
	return stats
}

func (r *columnPhysicalRowReader) FetchRow(ordinal int, scratch *columnPhysicalRowReaderScratch) (columnPhysicalRowReaderRow, error) {
	if r == nil {
		return columnPhysicalRowReaderRow{}, errors.New("collections: nil physical column row reader")
	}
	if r.closed {
		return columnPhysicalRowReaderRow{}, errors.New("collections: physical column row reader is closed")
	}
	if scratch == nil {
		return columnPhysicalRowReaderRow{}, errors.New("collections: physical column row reader requires caller-owned scratch")
	}
	r.stats.RowFetches++
	row, err := r.fetchRow(ordinal, scratch)
	if err != nil {
		return columnPhysicalRowReaderRow{}, err
	}
	r.stats.RowsFetched++
	return row, nil
}

func (r *columnPhysicalRowReader) FetchBatch(ordinals []int, scratch *columnPhysicalRowReaderScratch, visitor func(columnPhysicalRowReaderRow) error) error {
	if r == nil {
		return errors.New("collections: nil physical column row reader")
	}
	if r.closed {
		return errors.New("collections: physical column row reader is closed")
	}
	if scratch == nil {
		return errors.New("collections: physical column row reader requires caller-owned scratch")
	}
	if visitor == nil {
		return errors.New("collections: physical column row reader batch visitor is nil")
	}
	r.stats.BatchFetches++
	for _, ordinal := range ordinals {
		row, err := r.fetchRow(ordinal, scratch)
		if err != nil {
			return err
		}
		r.stats.RowsFetched++
		if err := visitor(row); err != nil {
			return err
		}
	}
	return nil
}

func (r *columnPhysicalRowReader) buildOrdinalRanges() error {
	if len(r.view.AssetRefs) == 0 {
		r.stats.Rows = 0
		return nil
	}
	ranges := make([]columnPhysicalRowReaderRange, 0, len(r.view.AssetRefs))
	var rawScratch []byte
	totalRows := 0
	for assetOrdinal, assetRef := range r.view.AssetRefs {
		ref := assetRef.Ref
		raw, err := r.readCache.read(ref, rawScratch)
		r.stats.OpenSegmentCacheHits = r.readCache.hits
		r.stats.OpenSegmentCacheMisses = r.readCache.misses
		if err != nil {
			return fmt.Errorf("collections: physical column row reader open read generation=%d part_id=%d: %w", ref.Generation, ref.PartID, err)
		}
		rawScratch = raw
		r.stats.OpenGranulesRead++
		r.stats.OpenPhysicalBytesRead += int64(len(raw))
		header, version, rowsOffset, err := parseColumnPhysicalAssetScanHeader(raw, ref, r.view.CollectionName, &r.view.Config, assetRef.Reason)
		if err != nil {
			return fmt.Errorf("collections: physical column row reader open decode generation=%d part_id=%d: %w", ref.Generation, ref.PartID, err)
		}
		if header.RowCount > maxCollectionInt-totalRows {
			return errors.New("collections: physical column row reader row count overflows int")
		}
		header = cloneColumnPhysicalAssetScanHeader(header)
		ranges = append(ranges, columnPhysicalRowReaderRange{
			assetOrdinal: assetOrdinal,
			ref:          ref,
			startOrdinal: totalRows,
			rowCount:     header.RowCount,
			version:      version,
			header:       header,
			rowsOffset:   rowsOffset,
		})
		totalRows += header.RowCount
	}
	r.ranges = ranges
	r.totalRows = totalRows
	r.stats.Rows = totalRows
	return nil
}

func (r *columnPhysicalRowReader) fetchRow(ordinal int, scratch *columnPhysicalRowReaderScratch) (columnPhysicalRowReaderRow, error) {
	rangeIdx := r.rangeIndexForOrdinal(ordinal)
	if rangeIdx < 0 {
		return columnPhysicalRowReaderRow{}, fmt.Errorf("collections: physical column row ordinal=%d outside row_count=%d: %w", ordinal, r.totalRows, errColumnPhysicalRowOrdinalOutOfBounds)
	}
	rowRange := r.ranges[rangeIdx]
	block, err := r.loadBlock(rowRange)
	if err != nil {
		return columnPhysicalRowReaderRow{}, err
	}
	rowIndex := ordinal - rowRange.startOrdinal
	if rowIndex < 0 || rowIndex >= block.rowCount() {
		return columnPhysicalRowReaderRow{}, fmt.Errorf("collections: physical column row index=%d outside block rows=%d", rowIndex, block.rowCount())
	}
	return r.decodeRowFromBlock(block, ordinal, rowIndex, scratch)
}

func (r *columnPhysicalRowReader) rangeIndexForOrdinal(ordinal int) int {
	if ordinal < 0 || ordinal >= r.totalRows {
		return -1
	}
	if r.lastRangeIndex >= 0 && r.lastRangeIndex < len(r.ranges) {
		rowRange := r.ranges[r.lastRangeIndex]
		if ordinal >= rowRange.startOrdinal && ordinal < rowRange.startOrdinal+rowRange.rowCount {
			return r.lastRangeIndex
		}
	}
	if len(r.ranges) == 1 {
		// Single-range readers are common for column_graph assets; skip binary
		// search entirely after the bounds check above.
		r.lastRangeIndex = 0
		return 0
	}
	lo, hi := 0, len(r.ranges)
	for lo < hi {
		mid := lo + (hi-lo)/2
		rowRange := r.ranges[mid]
		if ordinal < rowRange.startOrdinal {
			hi = mid
			continue
		}
		if ordinal >= rowRange.startOrdinal+rowRange.rowCount {
			lo = mid + 1
			continue
		}
		r.lastRangeIndex = mid
		return mid
	}
	return -1
}

func (r *columnPhysicalRowReader) loadBlock(rowRange columnPhysicalRowReaderRange) (*columnPhysicalRowReaderBlock, error) {
	assetOrdinal := rowRange.assetOrdinal
	if block := r.lastBlock; block != nil && block.assetOrdinal == assetOrdinal {
		r.stats.CacheHits++
		// lastBlock matches only when this block was the previous access, so it
		// is already at the LRU tail. Interleaved access changes lastBlock and
		// falls through to the map path, which refreshes LRU with touchBlock.
		return block, nil
	}
	if block := r.blocks[assetOrdinal]; block != nil {
		r.stats.CacheHits++
		r.touchBlock(assetOrdinal)
		r.lastBlock = block
		return block, nil
	}
	r.stats.CacheMisses++
	if assetOrdinal < 0 || assetOrdinal >= len(r.view.AssetRefs) {
		return nil, fmt.Errorf("collections: physical column row reader asset ordinal=%d outside refs=%d", assetOrdinal, len(r.view.AssetRefs))
	}
	var dst []byte
	if rowRange.ref.Length >= 0 && rowRange.ref.Length <= int64(maxCollectionInt) {
		dst = make([]byte, int(rowRange.ref.Length))
	}
	// Cached blocks must own stable bytes. The asset read cache reuses scratch
	// for syscall reads, so storing that scratch would let later cache misses
	// corrupt already-indexed row offsets. Malformed lengths skip the owned
	// destination and are rejected by the read/index checks below.
	raw, err := r.readCache.read(rowRange.ref, dst)
	if err != nil {
		return nil, fmt.Errorf("collections: physical column row reader read generation=%d part_id=%d: %w", rowRange.ref.Generation, rowRange.ref.PartID, err)
	}
	if dst != nil {
		if len(raw) != len(dst) {
			return nil, fmt.Errorf("collections: physical column row reader read generation=%d part_id=%d length=%d want %d", rowRange.ref.Generation, rowRange.ref.PartID, len(raw), len(dst))
		}
		if len(raw) > 0 && &raw[0] != &dst[0] {
			copy(dst, raw)
			raw = dst
		}
	}
	header, version, rowsOffset, err := parseColumnPhysicalAssetScanHeader(raw, rowRange.ref, r.view.CollectionName, &r.view.Config, r.view.AssetRefs[assetOrdinal].Reason)
	if err != nil {
		return nil, fmt.Errorf("collections: physical column row reader header generation=%d part_id=%d: %w", rowRange.ref.Generation, rowRange.ref.PartID, err)
	}
	rowIndex, err := r.readCache.indexRows(raw, rowRange.ref, version, rowsOffset, header, &r.view.Config)
	if err != nil {
		return nil, fmt.Errorf("collections: physical column row reader index generation=%d part_id=%d: %w", rowRange.ref.Generation, rowRange.ref.PartID, err)
	}
	block := &columnPhysicalRowReaderBlock{
		assetOrdinal:  assetOrdinal,
		raw:           raw,
		version:       version,
		header:        header,
		rowOffsets:    rowIndex.offsets,
		rowEncoding:   rowIndex.rowEncoding,
		fixedIDStart:  rowIndex.fixedIDStart,
		fixedIDWidth:  rowIndex.fixedIDWidth,
		denseIDBase:   rowIndex.denseIDBase,
		fixedIDBlocks: rowIndex.fixedIDBlocks,
		refFileID:     rowRange.ref.FileID,
		refOffset:     rowRange.ref.Offset,
		refLength:     rowRange.ref.Length,
		refChecksum:   rowRange.ref.Checksum,
	}
	block.residentBytes = int64(len(block.raw)) + int64(len(block.rowOffsets))*int64(strconv.IntSize/8) + int64(len(block.fixedIDBlocks.BlockEndOffsets))*8
	if err := r.evictBlocksForInsert(); err != nil {
		return nil, err
	}
	r.blocks[assetOrdinal] = block
	r.lru = append(r.lru, assetOrdinal)
	r.lastBlock = block
	r.stats.DecodedBlocks++
	r.stats.GranulesTouched++
	r.stats.PhysicalBytesRead += int64(len(raw))
	r.stats.ResidentBytes += block.residentBytes
	if r.stats.ResidentBytes > r.stats.MaxResidentBytes {
		r.stats.MaxResidentBytes = r.stats.ResidentBytes
	}
	return block, nil
}

func (r *columnPhysicalRowReader) touchBlock(assetOrdinal int) {
	for i, existing := range r.lru {
		if existing != assetOrdinal {
			continue
		}
		copy(r.lru[i:], r.lru[i+1:])
		r.lru[len(r.lru)-1] = assetOrdinal
		return
	}
	panic(fmt.Sprintf("collections: physical column row reader LRU missing cached asset ordinal=%d", assetOrdinal))
}

func (r *columnPhysicalRowReader) evictBlocksForInsert() error {
	for len(r.blocks) >= r.maxBlocks {
		if len(r.lru) == 0 {
			return fmt.Errorf("collections: physical column row reader LRU empty with %d cached blocks and max=%d", len(r.blocks), r.maxBlocks)
		}
		evict := r.lru[0]
		block := r.blocks[evict]
		if block == nil {
			return fmt.Errorf("collections: physical column row reader LRU references missing cached asset ordinal=%d", evict)
		}
		copy(r.lru, r.lru[1:])
		r.lru = r.lru[:len(r.lru)-1]
		delete(r.blocks, evict)
		if r.lastBlock == block {
			r.lastBlock = nil
		}
		r.stats.ResidentBytes -= block.residentBytes
		if r.stats.ResidentBytes < 0 {
			r.stats.ResidentBytes = 0
		}
		r.stats.BlockEvictions++
	}
	return nil
}

func cloneColumnPhysicalAssetScanHeader(header columnPhysicalAssetScanHeader) columnPhysicalAssetScanHeader {
	header.Collection = append([]byte(nil), header.Collection...)
	header.Namespace = append([]byte(nil), header.Namespace...)
	return header
}

func (r *columnPhysicalRowReader) decodeRowFromBlock(block *columnPhysicalRowReaderBlock, ordinal, rowIndex int, scratch *columnPhysicalRowReaderScratch) (columnPhysicalRowReaderRow, error) {
	if isColumnPhysicalAssetEncodedIDVersion(block.version) {
		switch block.rowEncoding {
		case columnPhysicalAssetRowEncodingFixedID:
			return r.decodeFixedIDRowFromBlock(block, ordinal, rowIndex, scratch)
		case columnPhysicalAssetRowEncodingDenseIDRange:
			return r.decodeDenseIDRangeRowFromBlock(block, ordinal, rowIndex, scratch)
		case columnPhysicalAssetRowEncodingFixedIDBlocksZSTD:
			return r.decodeFixedIDBlocksZSTDRowFromBlock(block, ordinal, rowIndex, scratch)
		default:
			return columnPhysicalRowReaderRow{}, fmt.Errorf("unsupported column physical asset row encoding %q", block.rowEncoding)
		}
	}
	cur := manifestCursor{raw: block.raw, pos: block.rowOffsets[rowIndex]}
	id := cur.bytesView()
	deleted := cur.bool()
	var preserved *columnRowCoordinates
	if block.version == columnPhysicalAssetVersionV9 {
		preserved = readColumnPreservedRow(&cur, id, block.header.Generation, block.header.AppliedCommandLSN, block.header.Operation, deleted)
	}
	if cur.err != nil {
		return columnPhysicalRowReaderRow{}, cur.err
	}
	scratch.Values = scratch.Values[:0]
	scratch.Float32Values = scratch.Float32Values[:0]
	scratch.Uint32Values = scratch.Uint32Values[:0]
	scratch.Bytes = scratch.Bytes[:0]
	if deleted {
		if block.header.Operation != ColumnPublishOperationDelete {
			return columnPhysicalRowReaderRow{}, fmt.Errorf("column physical asset %s row[%d] is marked deleted", block.header.Operation, rowIndex)
		}
	} else {
		if block.header.Operation == ColumnPublishOperationDelete {
			return columnPhysicalRowReaderRow{}, fmt.Errorf("column physical asset delete row[%d] is not marked deleted", rowIndex)
		}
		if cap(scratch.Values) < r.projection.count {
			scratch.Values = make([]columnDeclaredValue, r.projection.count)
		} else {
			scratch.Values = scratch.Values[:r.projection.count]
			clear(scratch.Values)
		}
		if err := readColumnPhysicalRowValuesIntoScratch(&cur, block.version, &r.view.Config, r.projection, scratch); err != nil {
			return columnPhysicalRowReaderRow{}, fmt.Errorf("row[%d]: %w", rowIndex, err)
		}
	}
	if cur.err != nil {
		return columnPhysicalRowReaderRow{}, cur.err
	}
	return columnPhysicalRowReaderRow{
		Preserved:         preserved,
		Generation:        block.header.Generation,
		PartID:            block.header.PartID,
		AppliedCommandLSN: block.header.AppliedCommandLSN,
		Operation:         block.header.Operation,
		Ordinal:           ordinal,
		RowIndex:          rowIndex,
		ID:                id,
		Values:            scratch.Values,
		Deleted:           deleted,
	}, nil
}

func (r *columnPhysicalRowReader) decodeFixedIDRowFromBlock(block *columnPhysicalRowReaderBlock, ordinal, rowIndex int, scratch *columnPhysicalRowReaderScratch) (columnPhysicalRowReaderRow, error) {
	if block.header.Operation != ColumnPublishOperationInsert && block.header.Operation != ColumnPublishOperationUpdate && block.header.Operation != ColumnPublishOperationDelete {
		return columnPhysicalRowReaderRow{}, fmt.Errorf("unsupported column physical asset operation %q", block.header.Operation)
	}
	if block.header.ColumnCount != 0 {
		return columnPhysicalRowReaderRow{}, fmt.Errorf("column physical asset row encoding %q requires zero columns", columnPhysicalAssetRowEncodingFixedID)
	}
	if rowIndex < 0 || rowIndex >= block.header.RowCount || block.fixedIDWidth <= 0 {
		return columnPhysicalRowReaderRow{}, fmt.Errorf("column physical asset fixed row[%d] outside row_count=%d", rowIndex, block.header.RowCount)
	}
	start := block.fixedIDStart + rowIndex*block.fixedIDWidth
	end := start + block.fixedIDWidth
	if start < block.fixedIDStart || start > end || end > len(block.raw) {
		return columnPhysicalRowReaderRow{}, fmt.Errorf("column physical asset fixed row[%d] offset range [%d,%d) outside len=%d", rowIndex, start, end, len(block.raw))
	}
	scratch.Values = scratch.Values[:0]
	scratch.Float32Values = scratch.Float32Values[:0]
	scratch.Uint32Values = scratch.Uint32Values[:0]
	scratch.Bytes = scratch.Bytes[:0]
	return columnPhysicalRowReaderRow{
		Generation:        block.header.Generation,
		PartID:            block.header.PartID,
		AppliedCommandLSN: block.header.AppliedCommandLSN,
		Operation:         block.header.Operation,
		Ordinal:           ordinal,
		RowIndex:          rowIndex,
		ID:                block.raw[start:end],
		Values:            scratch.Values,
		Deleted:           block.header.Operation == ColumnPublishOperationDelete,
	}, nil
}

func (r *columnPhysicalRowReader) decodeDenseIDRangeRowFromBlock(block *columnPhysicalRowReaderBlock, ordinal, rowIndex int, scratch *columnPhysicalRowReaderScratch) (columnPhysicalRowReaderRow, error) {
	if block.header.Operation != ColumnPublishOperationInsert && block.header.Operation != ColumnPublishOperationUpdate && block.header.Operation != ColumnPublishOperationDelete {
		return columnPhysicalRowReaderRow{}, fmt.Errorf("unsupported column physical asset operation %q", block.header.Operation)
	}
	if block.header.ColumnCount != 0 {
		return columnPhysicalRowReaderRow{}, fmt.Errorf("column physical asset row encoding %q requires zero columns", columnPhysicalAssetRowEncodingDenseIDRange)
	}
	if block.version < columnPhysicalAssetVersionV8 {
		return columnPhysicalRowReaderRow{}, fmt.Errorf("column physical asset row encoding %q requires version >= %d", columnPhysicalAssetRowEncodingDenseIDRange, columnPhysicalAssetVersionV8)
	}
	if rowIndex < 0 || rowIndex >= block.header.RowCount || block.denseIDBase > ^uint64(0)-uint64(rowIndex) {
		return columnPhysicalRowReaderRow{}, fmt.Errorf("column physical asset dense row[%d] outside row_count=%d", rowIndex, block.header.RowCount)
	}
	scratch.Values = scratch.Values[:0]
	scratch.Float32Values = scratch.Float32Values[:0]
	scratch.Uint32Values = scratch.Uint32Values[:0]
	if cap(scratch.Bytes) < 8 {
		scratch.Bytes = make([]byte, 8)
	} else {
		scratch.Bytes = scratch.Bytes[:8]
	}
	binary.BigEndian.PutUint64(scratch.Bytes, block.denseIDBase+uint64(rowIndex))
	return columnPhysicalRowReaderRow{
		Generation:        block.header.Generation,
		PartID:            block.header.PartID,
		AppliedCommandLSN: block.header.AppliedCommandLSN,
		Operation:         block.header.Operation,
		Ordinal:           ordinal,
		RowIndex:          rowIndex,
		ID:                scratch.Bytes,
		Values:            scratch.Values,
		Deleted:           block.header.Operation == ColumnPublishOperationDelete,
	}, nil
}

func (r *columnPhysicalRowReader) decodeFixedIDBlocksZSTDRowFromBlock(block *columnPhysicalRowReaderBlock, ordinal, rowIndex int, scratch *columnPhysicalRowReaderScratch) (columnPhysicalRowReaderRow, error) {
	if block.header.Operation != ColumnPublishOperationInsert && block.header.Operation != ColumnPublishOperationUpdate && block.header.Operation != ColumnPublishOperationDelete {
		return columnPhysicalRowReaderRow{}, fmt.Errorf("unsupported column physical asset operation %q", block.header.Operation)
	}
	if block.header.ColumnCount != 0 {
		return columnPhysicalRowReaderRow{}, fmt.Errorf("column physical asset row encoding %q requires zero columns", columnPhysicalAssetRowEncodingFixedIDBlocksZSTD)
	}
	if block.version < columnPhysicalAssetVersionV10 {
		return columnPhysicalRowReaderRow{}, fmt.Errorf("column physical asset row encoding %q requires version >= %d", columnPhysicalAssetRowEncodingFixedIDBlocksZSTD, columnPhysicalAssetVersionV10)
	}
	meta := block.fixedIDBlocks
	if rowIndex < 0 || rowIndex >= block.header.RowCount || meta.BlockRows <= 0 || meta.IDWidth <= 0 {
		return columnPhysicalRowReaderRow{}, fmt.Errorf("column physical asset fixed id block row[%d] outside row_count=%d", rowIndex, block.header.RowCount)
	}
	blockIdx := rowIndex / meta.BlockRows
	inBlock := rowIndex % meta.BlockRows
	startOff, endOff, _, blkRows, expectedBytes, err := meta.blockRange(blockIdx)
	if err != nil {
		return columnPhysicalRowReaderRow{}, err
	}
	if inBlock < 0 || inBlock >= blkRows {
		return columnPhysicalRowReaderRow{}, fmt.Errorf("column physical asset fixed id block[%d] row[%d] outside block rows=%d", blockIdx, rowIndex, blkRows)
	}
	compStart := meta.PayloadStart + int(startOff)
	compEnd := meta.PayloadStart + int(endOff)
	if compStart < meta.PayloadStart || compStart >= compEnd || compEnd > len(block.raw) {
		return columnPhysicalRowReaderRow{}, fmt.Errorf("column physical asset fixed id block[%d] range [%d,%d) outside len=%d", blockIdx, compStart, compEnd, len(block.raw))
	}
	scratch.Values = scratch.Values[:0]
	scratch.Float32Values = scratch.Float32Values[:0]
	scratch.Uint32Values = scratch.Uint32Values[:0]
	var rawPtr uintptr
	if len(block.raw) > 0 {
		rawPtr = uintptr(unsafe.Pointer(unsafe.SliceData(block.raw)))
	}
	cacheKey := columnPhysicalFixedIDBlockCacheKey{
		generation:        block.header.Generation,
		partID:            block.header.PartID,
		appliedCommandLSN: block.header.AppliedCommandLSN,
		schemaHash:        block.header.SchemaHash,
		operation:         block.header.Operation,
		fileID:            block.refFileID,
		refOffset:         block.refOffset,
		refLength:         block.refLength,
		refChecksum:       block.refChecksum,
		rawPtr:            rawPtr,
		blockIdx:          blockIdx,
		compStart:         int64(compStart),
		compLen:           int64(compEnd - compStart),
	}
	decoded, hit := scratch.fixedIDBlockCache.lookup(cacheKey, expectedBytes)
	if !hit {
		decoded, err = scratch.fixedIDBlockCache.decode(cacheKey, block.raw[compStart:compEnd], expectedBytes)
		if err != nil {
			return columnPhysicalRowReaderRow{}, fmt.Errorf("column physical asset fixed id block[%d] row[%d]: %w", blockIdx, rowIndex, err)
		}
	}
	idStart := inBlock * meta.IDWidth
	return columnPhysicalRowReaderRow{
		Generation:        block.header.Generation,
		PartID:            block.header.PartID,
		AppliedCommandLSN: block.header.AppliedCommandLSN,
		Operation:         block.header.Operation,
		Ordinal:           ordinal,
		RowIndex:          rowIndex,
		ID:                decoded[idStart : idStart+meta.IDWidth : idStart+meta.IDWidth],
		Values:            scratch.Values,
		Deleted:           block.header.Operation == ColumnPublishOperationDelete,
	}, nil
}

// The caller has parsed and validated the header against its captured schema.
// Only a successful checksum-verified read of this exact ref can reuse structural offsets.
func (c *columnPhysicalAssetReadCache) indexRows(raw []byte, ref ColumnAssetRef, version uint16, rowsOffset int, header columnPhysicalAssetScanHeader, cfg *ColumnStoreConfig) (columnPhysicalAssetReaderRowIndex, error) {
	eligible := c != nil && !c.operationLocal && c.hasVerifiedRowIndexKey && c.verifiedRowIndexRef == ref && (c.readIntegrity == ColumnAssetReadIntegrityVerify || c.readIntegrity == ColumnAssetReadIntegrityCachedVerify) && version < columnPhysicalAssetVersionV7
	if c != nil {
		c.hasVerifiedRowIndexKey = false
	}
	if eligible {
		if memo := lookupColumnAssetRowIndex(c.verifiedRowIndexKey, version, rowsOffset, header); memo != nil {
			return columnPhysicalAssetReaderRowIndex{offsets: memo.offsets}, nil
		}
	}
	rowIndex, err := indexColumnPhysicalAssetReaderRows(raw, version, rowsOffset, header, cfg)
	if err != nil || !eligible {
		return rowIndex, err
	}
	memo := storeColumnAssetRowIndex(c.verifiedRowIndexKey, &columnAssetVerifiedRowIndex{version: version, rowsOffset: rowsOffset, schemaHash: header.SchemaHash, operation: header.Operation, offsets: rowIndex.offsets})
	rowIndex.offsets = memo.offsets
	return rowIndex, nil
}

func indexColumnPhysicalAssetReaderRows(raw []byte, version uint16, rowsOffset int, header columnPhysicalAssetScanHeader, cfg *ColumnStoreConfig) (columnPhysicalAssetReaderRowIndex, error) {
	var visited uint64
	if version < columnPhysicalAssetVersionV7 {
		workstats.RowIndexCache.Builds.Add(1)
		defer func() { workstats.RowIndexCache.RowsVisited.Add(visited) }()
	}
	if rowsOffset < 0 || rowsOffset > len(raw) {
		return columnPhysicalAssetReaderRowIndex{}, fmt.Errorf("column physical asset invalid rows offset=%d len=%d", rowsOffset, len(raw))
	}
	if isColumnPhysicalAssetEncodedIDVersion(version) {
		return indexColumnPhysicalAssetReaderFixedIDRows(raw, version, rowsOffset, header)
	}
	offsets := make([]int, header.RowCount)
	cur := manifestCursor{raw: raw, pos: rowsOffset}
	for rowIdx := 0; rowIdx < header.RowCount; rowIdx++ {
		visited++
		offsets[rowIdx] = cur.pos
		id := cur.bytesView()
		deleted := cur.bool()
		if version == columnPhysicalAssetVersionV9 {
			_ = readColumnPreservedRow(&cur, id, header.Generation, header.AppliedCommandLSN, header.Operation, deleted)
		}
		if cur.err != nil {
			return columnPhysicalAssetReaderRowIndex{}, cur.err
		}
		if deleted {
			if header.Operation != ColumnPublishOperationDelete {
				return columnPhysicalAssetReaderRowIndex{}, fmt.Errorf("column physical asset %s row[%d] is marked deleted", header.Operation, rowIdx)
			}
			continue
		}
		if header.Operation == ColumnPublishOperationDelete {
			return columnPhysicalAssetReaderRowIndex{}, fmt.Errorf("column physical asset delete row[%d] is not marked deleted", rowIdx)
		}
		if err := skipColumnPhysicalRowValues(&cur, version, cfg); err != nil {
			return columnPhysicalAssetReaderRowIndex{}, fmt.Errorf("row[%d]: %w", rowIdx, err)
		}
	}
	if cur.err != nil {
		return columnPhysicalAssetReaderRowIndex{}, cur.err
	}
	if cur.pos != len(raw) {
		return columnPhysicalAssetReaderRowIndex{}, errors.New("trailing bytes in column physical asset")
	}
	return columnPhysicalAssetReaderRowIndex{offsets: offsets}, nil
}

func indexColumnPhysicalAssetReaderFixedIDRows(raw []byte, version uint16, rowsOffset int, header columnPhysicalAssetScanHeader) (columnPhysicalAssetReaderRowIndex, error) {
	cur := manifestCursor{raw: raw, pos: rowsOffset}
	rowEncoding := cur.string()
	if cur.err != nil {
		return columnPhysicalAssetReaderRowIndex{}, cur.err
	}
	if err := validateColumnPhysicalAssetEncodedIDVersionEncoding(version, rowEncoding); err != nil {
		return columnPhysicalAssetReaderRowIndex{}, err
	}
	if header.ColumnCount != 0 {
		return columnPhysicalAssetReaderRowIndex{}, fmt.Errorf("column physical asset row encoding %q requires zero columns", rowEncoding)
	}
	if header.Operation != ColumnPublishOperationInsert && header.Operation != ColumnPublishOperationUpdate && header.Operation != ColumnPublishOperationDelete {
		return columnPhysicalAssetReaderRowIndex{}, fmt.Errorf("unsupported column physical asset operation %q", header.Operation)
	}
	switch rowEncoding {
	case columnPhysicalAssetRowEncodingFixedID:
		idWidth64 := cur.u64()
		if cur.err != nil {
			return columnPhysicalAssetReaderRowIndex{}, cur.err
		}
		if idWidth64 == 0 || idWidth64 > uint64(maxCollectionInt) {
			return columnPhysicalAssetReaderRowIndex{}, fmt.Errorf("column physical asset fixed id width=%d invalid", idWidth64)
		}
		idWidth := int(idWidth64)
		fixedStart := cur.pos
		if header.RowCount > 0 && idWidth64 > uint64(maxCollectionInt)/uint64(header.RowCount) {
			return columnPhysicalAssetReaderRowIndex{}, errors.New("short column physical asset fixed row id block")
		}
		needBytes := header.RowCount * idWidth
		if fixedStart > len(raw) || len(raw)-fixedStart < needBytes {
			return columnPhysicalAssetReaderRowIndex{}, errors.New("short column physical asset fixed row id block")
		}
		if cur.err != nil {
			return columnPhysicalAssetReaderRowIndex{}, cur.err
		}
		if fixedStart+needBytes != len(raw) {
			return columnPhysicalAssetReaderRowIndex{}, errors.New("trailing bytes in column physical asset")
		}
		return columnPhysicalAssetReaderRowIndex{
			rowEncoding:  rowEncoding,
			fixedIDStart: fixedStart,
			fixedIDWidth: idWidth,
		}, nil
	case columnPhysicalAssetRowEncodingDenseIDRange:
		baseID := cur.u64()
		if cur.err != nil {
			return columnPhysicalAssetReaderRowIndex{}, cur.err
		}
		if header.RowCount > 0 && baseID > ^uint64(0)-uint64(header.RowCount-1) {
			return columnPhysicalAssetReaderRowIndex{}, errors.New("column physical asset dense id range overflows uint64")
		}
		if cur.pos != len(raw) {
			return columnPhysicalAssetReaderRowIndex{}, errors.New("trailing bytes in column physical asset")
		}
		return columnPhysicalAssetReaderRowIndex{
			rowEncoding:  rowEncoding,
			fixedIDWidth: 8,
			denseIDBase:  baseID,
		}, nil
	case columnPhysicalAssetRowEncodingFixedIDBlocksZSTD:
		meta, _, err := parseColumnPhysicalAssetFixedIDBlocksMeta(&cur, header.RowCount, int64(len(raw)))
		if err != nil {
			return columnPhysicalAssetReaderRowIndex{}, err
		}
		return columnPhysicalAssetReaderRowIndex{
			rowEncoding:   rowEncoding,
			fixedIDWidth:  meta.IDWidth,
			fixedIDBlocks: meta,
		}, nil
	default:
		return columnPhysicalAssetReaderRowIndex{}, fmt.Errorf("unsupported column physical asset row encoding %q", rowEncoding)
	}
}

func skipColumnPhysicalRowValues(cur *manifestCursor, version uint16, cfg *ColumnStoreConfig) error {
	for colIdx, col := range cfg.Columns {
		if version == columnPhysicalAssetVersionV9 && !columnMetadataStoredColumn(col) {
			continue
		}
		typeBytes := cur.stringBytes()
		if cur.err != nil {
			return cur.err
		}
		if !columnPhysicalBytesEqualString(typeBytes, string(col.ValueType)) {
			return fmt.Errorf("column[%d] type=%q want %q", colIdx, string(typeBytes), col.ValueType)
		}
		null := cur.bool()
		if cur.err != nil {
			return cur.err
		}
		present := cur.bool()
		if cur.err != nil {
			return cur.err
		}
		if !present {
			if !null {
				return fmt.Errorf("column[%d] absent value is not null", colIdx)
			}
			if !col.Nullable {
				return fmt.Errorf("column[%d] is absent but column is not nullable", colIdx)
			}
			continue
		}
		if null {
			if !col.Nullable {
				return fmt.Errorf("column[%d] is null but column is not nullable", colIdx)
			}
			continue
		}
		if err := skipColumnPhysicalValue(cur, col); err != nil {
			return fmt.Errorf("column[%d]: %w", colIdx, err)
		}
	}
	return nil
}

func skipColumnPhysicalValue(cur *manifestCursor, col ColumnStoreColumn) error {
	switch col.ValueType {
	case ColumnStoreValueBool:
		_ = cur.bool()
	case ColumnStoreValueInt64:
		_ = cur.u64()
	case ColumnStoreValueFloat32:
		_ = cur.u32()
	case ColumnStoreValueDouble:
		_ = cur.u64()
	case ColumnStoreValueString:
		_ = cur.stringBytes()
	case ColumnStoreValueInt8, ColumnStoreValueUint8:
		_ = cur.u8()
	case ColumnStoreValueInt16, ColumnStoreValueUint16, ColumnStoreValueFloat16, ColumnStoreValueBFloat16:
		_ = cur.u16()
	case ColumnStoreValueInt32, ColumnStoreValueUint32:
		_ = cur.u32()
	case ColumnStoreValueUint64:
		_ = cur.u64()
	case ColumnStoreValueFloat32Vector:
		n := cur.skipUint32Slice()
		if cur.err != nil {
			return cur.err
		}
		if n != uint64(columnStoreFloat32VectorElementsPerRow(col)) {
			return fmt.Errorf("float32_vector length=%d want vector_dims=%d", n, columnStoreFloat32VectorElementsPerRow(col))
		}
	case ColumnStoreValueUint8Vector, ColumnStoreValueInt8Vector, ColumnStoreValueUint16Vector, ColumnStoreValueInt16Vector, ColumnStoreValueUint32Vector, ColumnStoreValueInt32Vector, ColumnStoreValueUint64Vector, ColumnStoreValueInt64Vector, ColumnStoreValueFloat16Vector, ColumnStoreValueBFloat16Vector, ColumnStoreValueFloat64Vector:
		cur.skipDenseNumericVectorBytesWithExpectedLength(col)
	case ColumnStoreValueUint32List:
		_ = cur.skipUint32Slice()
	case ColumnStoreValueAdjacencyList:
		_ = cur.skipUint32Slice()
	default:
		return fmt.Errorf("unsupported column physical value type %q", col.ValueType)
	}
	return cur.err
}

func readColumnPhysicalRowValuesIntoScratch(cur *manifestCursor, version uint16, cfg *ColumnStoreConfig, projection columnPhysicalScanProjection, scratch *columnPhysicalRowReaderScratch) error {
	rowValues := scratch.Values
	for colIdx, col := range cfg.Columns {
		if version == columnPhysicalAssetVersionV9 && !columnMetadataStoredColumn(col) {
			if output := projection.outputByColumn[colIdx]; output >= 0 {
				rowValues[output] = columnDeclaredValue{}
			}
			continue
		}
		typeBytes := cur.stringBytes()
		if cur.err != nil {
			return cur.err
		}
		if !columnPhysicalBytesEqualString(typeBytes, string(col.ValueType)) {
			return fmt.Errorf("column[%d] type=%q want %q", colIdx, string(typeBytes), col.ValueType)
		}
		null := cur.bool()
		if cur.err != nil {
			return cur.err
		}
		present := cur.bool()
		if cur.err != nil {
			return cur.err
		}
		outputIdx := projection.outputByColumn[colIdx]
		selected := outputIdx >= 0
		if selected {
			rowValues[outputIdx] = columnDeclaredValue{
				Type:    col.ValueType,
				Present: present,
				Null:    null,
			}
		}
		if !present {
			if !null {
				return fmt.Errorf("column[%d] absent value is not null", colIdx)
			}
			if !col.Nullable {
				return fmt.Errorf("column[%d] is absent but column is not nullable", colIdx)
			}
			continue
		}
		if null {
			if !col.Nullable {
				return fmt.Errorf("column[%d] is null but column is not nullable", colIdx)
			}
			continue
		}
		if !selected {
			if err := skipColumnPhysicalValue(cur, col); err != nil {
				return fmt.Errorf("column[%d]: %w", colIdx, err)
			}
			continue
		}
		if err := readSelectedColumnPhysicalValueIntoScratch(cur, col, &rowValues[outputIdx], scratch); err != nil {
			return fmt.Errorf("column[%d]: %w", colIdx, err)
		}
	}
	return nil
}

func readSelectedColumnPhysicalValueIntoScratch(cur *manifestCursor, col ColumnStoreColumn, value *columnDeclaredValue, scratch *columnPhysicalRowReaderScratch) error {
	switch col.ValueType {
	case ColumnStoreValueBool:
		value.Bool = cur.bool()
	case ColumnStoreValueInt64:
		value.Int64 = int64(cur.u64())
	case ColumnStoreValueFloat32:
		value.Float32 = math.Float32frombits(cur.u32())
	case ColumnStoreValueDouble:
		value.Double = math.Float64frombits(cur.u64())
	case ColumnStoreValueString:
		value.StringBytes = cur.stringBytes()
	case ColumnStoreValueInt8:
		value.Int8 = int8(cur.u8())
	case ColumnStoreValueUint8:
		value.Uint8 = cur.u8()
	case ColumnStoreValueInt16:
		value.Int16 = int16(cur.u16())
	case ColumnStoreValueUint16:
		value.Uint16 = cur.u16()
	case ColumnStoreValueInt32:
		value.Int32 = int32(cur.u32())
	case ColumnStoreValueUint32:
		value.Uint32 = cur.u32()
	case ColumnStoreValueUint64:
		value.Uint64 = cur.u64()
	case ColumnStoreValueFloat16:
		value.Float16 = cur.u16()
	case ColumnStoreValueBFloat16:
		value.BFloat16 = cur.u16()
	case ColumnStoreValueFloat32Vector:
		start := len(scratch.Float32Values)
		var err error
		scratch.Float32Values, err = cur.appendFloat32SliceWithExpectedLengthAndEncoding(scratch.Float32Values, columnStoreFloat32VectorElementsPerRow(col), col.FixedWidthEncoding)
		if err != nil {
			return err
		}
		value.Float32Vector = scratch.Float32Values[start:]
	case ColumnStoreValueUint8Vector, ColumnStoreValueInt8Vector, ColumnStoreValueUint16Vector, ColumnStoreValueInt16Vector, ColumnStoreValueUint32Vector, ColumnStoreValueInt32Vector, ColumnStoreValueUint64Vector, ColumnStoreValueInt64Vector, ColumnStoreValueFloat16Vector, ColumnStoreValueBFloat16Vector, ColumnStoreValueFloat64Vector:
		start := len(scratch.Bytes)
		var err error
		scratch.Bytes, err = cur.appendDenseNumericVectorBytesWithExpectedLength(scratch.Bytes, col)
		if err != nil {
			return err
		}
		value.DenseNumericVector = scratch.Bytes[start:]
	case ColumnStoreValueUint32List:
		start := len(scratch.Uint32Values)
		var err error
		scratch.Uint32Values, err = cur.appendUint32SliceWithEncoding(scratch.Uint32Values, col.FixedWidthEncoding)
		if err != nil {
			return err
		}
		value.Uint32List = scratch.Uint32Values[start:]
	case ColumnStoreValueAdjacencyList:
		start := len(scratch.Uint32Values)
		var err error
		scratch.Uint32Values, err = cur.appendUint32SliceWithEncoding(scratch.Uint32Values, col.FixedWidthEncoding)
		if err != nil {
			return err
		}
		value.AdjacencyList = scratch.Uint32Values[start:]
	default:
		return fmt.Errorf("unsupported column physical value type %q", col.ValueType)
	}
	return cur.err
}

func (c *manifestCursor) appendFloat32SliceWithExpectedLength(dst []float32, expected int) ([]float32, error) {
	return c.appendFloat32SliceWithExpectedLengthAndEncoding(dst, expected, ColumnFixedWidthEncodingDefault)
}

func (c *manifestCursor) appendFloat32SliceWithExpectedLengthAndEncoding(dst []float32, expected int, encoding ColumnFixedWidthEncoding) ([]float32, error) {
	n := c.u64()
	if c.err != nil {
		return dst, c.err
	}
	if expected < 0 || n != uint64(expected) {
		c.err = fmt.Errorf("collections: float32_vector length=%d want vector_dims=%d", n, expected)
		return dst, c.err
	}
	byteLen, ok := c.fixedWidthSliceByteLen(n, 4, "float32_vector")
	if !ok {
		return dst, c.err
	}
	littleEndian, err := columnFixedWidthEncodingIsLittleEndian(encoding)
	if err != nil {
		c.err = fmt.Errorf("collections: unsupported fixed_width_encoding %q", encoding)
		return dst, c.err
	}
	base := len(dst)
	need := base + int(n)
	if cap(dst) < need {
		next := make([]float32, need)
		copy(next, dst)
		dst = next
	} else {
		dst = dst[:need]
	}
	// Keep cursor state out of the per-element loop; vector search decodes
	// these fixed-width slices for every candidate row fetch.
	pos := c.pos
	end := pos + int(byteLen)
	raw := c.raw
	if pos < end {
		_ = raw[end-1] // BCE: prove the full [pos, end) range before the loop.
	}
	if littleEndian && columnPhysicalNativeLittleEndian {
		columnPhysicalCopyLittleEndianFloat32Bytes(dst[base:need], raw[pos:end])
		c.pos = end
		return dst, nil
	}
	i := base
	if littleEndian {
		for ; i+4 <= need; i += 4 {
			_ = raw[pos+15] // BCE: each unrolled iteration reads exactly 16 bytes.
			dst[i] = math.Float32frombits(uint32(raw[pos]) | uint32(raw[pos+1])<<8 | uint32(raw[pos+2])<<16 | uint32(raw[pos+3])<<24)
			dst[i+1] = math.Float32frombits(uint32(raw[pos+4]) | uint32(raw[pos+5])<<8 | uint32(raw[pos+6])<<16 | uint32(raw[pos+7])<<24)
			dst[i+2] = math.Float32frombits(uint32(raw[pos+8]) | uint32(raw[pos+9])<<8 | uint32(raw[pos+10])<<16 | uint32(raw[pos+11])<<24)
			dst[i+3] = math.Float32frombits(uint32(raw[pos+12]) | uint32(raw[pos+13])<<8 | uint32(raw[pos+14])<<16 | uint32(raw[pos+15])<<24)
			pos += 16
		}
		for ; i < need; i++ {
			dst[i] = math.Float32frombits(uint32(raw[pos]) | uint32(raw[pos+1])<<8 | uint32(raw[pos+2])<<16 | uint32(raw[pos+3])<<24)
			pos += 4
		}
	} else {
		for ; i+4 <= need; i += 4 {
			_ = raw[pos+15] // BCE: each unrolled iteration reads exactly 16 bytes.
			dst[i] = math.Float32frombits(uint32(raw[pos])<<24 | uint32(raw[pos+1])<<16 | uint32(raw[pos+2])<<8 | uint32(raw[pos+3]))
			dst[i+1] = math.Float32frombits(uint32(raw[pos+4])<<24 | uint32(raw[pos+5])<<16 | uint32(raw[pos+6])<<8 | uint32(raw[pos+7]))
			dst[i+2] = math.Float32frombits(uint32(raw[pos+8])<<24 | uint32(raw[pos+9])<<16 | uint32(raw[pos+10])<<8 | uint32(raw[pos+11]))
			dst[i+3] = math.Float32frombits(uint32(raw[pos+12])<<24 | uint32(raw[pos+13])<<16 | uint32(raw[pos+14])<<8 | uint32(raw[pos+15]))
			pos += 16
		}
		for ; i < need; i++ {
			dst[i] = math.Float32frombits(uint32(raw[pos])<<24 | uint32(raw[pos+1])<<16 | uint32(raw[pos+2])<<8 | uint32(raw[pos+3]))
			pos += 4
		}
	}
	c.pos = end
	return dst, nil
}

func columnPhysicalCopyLittleEndianFloat32Bytes(dst []float32, raw []byte) {
	dstByteLen := len(dst) * 4
	if len(raw) != dstByteLen {
		panic("collections: invalid little-endian float32_vector direct-copy length")
	}
	if dstByteLen == 0 {
		return
	}
	// raw may be byte-unaligned inside a manifest row. Copying into the aligned
	// scratch []float32 backing store avoids per-element byte assembly without
	// changing the row reader's scratch-aliasing contract.
	dstBytes := unsafe.Slice((*byte)(unsafe.Pointer(unsafe.SliceData(dst))), dstByteLen)
	copy(dstBytes, raw)
}

func (c *manifestCursor) appendDenseNumericVectorBytesWithExpectedLength(dst []byte, col ColumnStoreColumn) ([]byte, error) {
	value := c.denseNumericVectorBytesViewWithExpectedLength(col)
	if c.err != nil {
		return dst, c.err
	}
	base := len(dst)
	need := base + len(value)
	if cap(dst) < need {
		next := make([]byte, need)
		copy(next, dst)
		dst = next
	} else {
		dst = dst[:need]
	}
	copy(dst[base:], value)
	return dst, nil
}

func (c *manifestCursor) appendUint32Slice(dst []uint32) ([]uint32, error) {
	return c.appendUint32SliceWithEncoding(dst, ColumnFixedWidthEncodingDefault)
}

func (c *manifestCursor) appendUint32SliceWithEncoding(dst []uint32, encoding ColumnFixedWidthEncoding) ([]uint32, error) {
	n := c.u64()
	if c.err != nil {
		return dst, c.err
	}
	byteLen, ok := c.fixedWidthSliceByteLen(n, 4, "uint32 slice")
	if !ok {
		return dst, c.err
	}
	littleEndian, err := columnFixedWidthEncodingIsLittleEndian(encoding)
	if err != nil {
		c.err = fmt.Errorf("collections: unsupported fixed_width_encoding %q", encoding)
		return dst, c.err
	}
	base := len(dst)
	need := base + int(n)
	if cap(dst) < need {
		next := make([]uint32, need)
		copy(next, dst)
		dst = next
	} else {
		dst = dst[:need]
	}
	pos := c.pos
	end := pos + int(byteLen)
	raw := c.raw
	if pos < end {
		_ = raw[end-1]
	}
	if littleEndian && columnPhysicalNativeLittleEndian {
		dstBytes := unsafe.Slice((*byte)(unsafe.Pointer(unsafe.SliceData(dst[base:need]))), int(byteLen))
		copy(dstBytes, raw[pos:end])
		c.pos = end
		return dst, nil
	}
	i := base
	if littleEndian {
		for ; i < need; i++ {
			dst[i] = uint32(raw[pos]) | uint32(raw[pos+1])<<8 | uint32(raw[pos+2])<<16 | uint32(raw[pos+3])<<24
			pos += 4
		}
	} else {
		for ; i+4 <= need; i += 4 {
			_ = raw[pos+15]
			dst[i] = uint32(raw[pos])<<24 | uint32(raw[pos+1])<<16 | uint32(raw[pos+2])<<8 | uint32(raw[pos+3])
			dst[i+1] = uint32(raw[pos+4])<<24 | uint32(raw[pos+5])<<16 | uint32(raw[pos+6])<<8 | uint32(raw[pos+7])
			dst[i+2] = uint32(raw[pos+8])<<24 | uint32(raw[pos+9])<<16 | uint32(raw[pos+10])<<8 | uint32(raw[pos+11])
			dst[i+3] = uint32(raw[pos+12])<<24 | uint32(raw[pos+13])<<16 | uint32(raw[pos+14])<<8 | uint32(raw[pos+15])
			pos += 16
		}
		for ; i < need; i++ {
			dst[i] = uint32(raw[pos])<<24 | uint32(raw[pos+1])<<16 | uint32(raw[pos+2])<<8 | uint32(raw[pos+3])
			pos += 4
		}
	}
	c.pos = end
	return dst, nil
}
