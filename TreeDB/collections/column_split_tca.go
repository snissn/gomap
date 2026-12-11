package collections

import (
	"bufio"
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/snissn/gomap/TreeDB/internal/crc"
)

const (
	columnSplitFormatVersion         uint32 = 1
	columnSplitFlagMask              uint32 = 0
	columnSplitHeaderSize                   = 16
	columnSplitTrailerSize                  = 24
	columnSplitDefaultBlockRows             = 4096
	columnSplitMaxBlockRows                 = 1 << 20
	columnSplitInitialTailReadBytes         = 64 << 10
	columnSplitBatchMaxGap           uint64 = 64 << 10
	columnSplitBatchMaxChunk         uint64 = 4 << 20
	columnSplitMaxParallelReads             = 16
	columnSplitDefaultMaxRLERuns            = 256 << 10
	columnSplitMaxRLEDenseBuckets    uint32 = 1_000_000
	columnSplitMaxEncodedFooterBytes uint64 = 64 << 20
	columnSplitMaxEncodedBlockBytes  uint64 = 64 << 20

	colSplitFooterFlagDict            uint8 = 1 << 0
	colSplitFooterFlagRLE             uint8 = 1 << 1
	colSplitFooterFlagPartitionRanges uint8 = 1 << 2
	colSplitFooterFlagDictUint8Bounds uint8 = 1 << 3
	colSplitFooterFlagBucketDiv       uint8 = 1 << 4

	colSplitStrEncPlain          byte = 0
	colSplitStrEncLowerHexNibble byte = 1
)

var (
	columnSplitMagic = [4]byte{'T', '3', 'C', 'S'}

	// ErrColumnSplitCorrupt reports that an immutable ColumnSplit (.tcs) asset
	// failed magic, version, bounds, codec, or CRC32C validation.
	ErrColumnSplitCorrupt = errors.New("collections: corrupt column split asset")

	lowerHexDecodeLUT = func() [256]byte {
		var lut [256]byte
		for i := range lut {
			lut[i] = 0xFF
		}
		for c := byte('0'); c <= '9'; c++ {
			lut[c] = c - '0'
		}
		for c := byte('a'); c <= 'f'; c++ {
			lut[c] = 10 + (c - 'a')
		}
		return lut
	}()
)

const lowerHexDigits = "0123456789abcdef"

// ColumnSplitType identifies the physical encoding of a column in a ColumnSplit
// (T3CS) immutable asset.
type ColumnSplitType uint8

const (
	// ColumnSplitInt64 stores delta+zigzag varint int64 blocks with AutoCodec,
	// per-block [min, max] zone maps, and optional bucketized RLE runs.
	ColumnSplitInt64 ColumnSplitType = 1
	// ColumnSplitUint8 stores packed uint8 blocks with AutoCodec, per-block
	// [min, max] bounds, and optional footer RLE runs.
	ColumnSplitUint8 ColumnSplitType = 2
	// ColumnSplitDictString stores per-split sorted dictionary strings with
	// 1/2/4-byte ID blocks, AutoCodec, per-block ID zone maps, optional footer
	// RLE runs, optional partition ranges, and optional companion uint8 bounds.
	ColumnSplitDictString ColumnSplitType = 3
	// ColumnSplitString stores length-prefixed UTF-8 string blocks with
	// AutoCodec and optional automatic lower-hex nibble packing.
	ColumnSplitString ColumnSplitType = 4
	// ColumnSplitBytes stores length-prefixed binary blocks with AutoCodec and
	// optional automatic lower-hex nibble packing.
	ColumnSplitBytes ColumnSplitType = 5
	// ColumnSplitStringMap stores per-block key-interned map[string]string
	// blocks with AutoCodec.
	ColumnSplitStringMap ColumnSplitType = 6
)

func (t ColumnSplitType) String() string {
	switch t {
	case ColumnSplitInt64:
		return "int64"
	case ColumnSplitUint8:
		return "uint8"
	case ColumnSplitDictString:
		return "dict_string"
	case ColumnSplitString:
		return "string"
	case ColumnSplitBytes:
		return "bytes"
	case ColumnSplitStringMap:
		return "string_map"
	default:
		return fmt.Sprintf("column_split_type_%d", t)
	}
}

func (t ColumnSplitType) valid() bool {
	return t >= ColumnSplitInt64 && t <= ColumnSplitStringMap
}

// ColumnSplitColumnSpec declares one column in a ColumnSplit schema.
type ColumnSplitColumnSpec struct {
	Name string
	Type ColumnSplitType

	// CodecProfile overrides ColumnSplitWriterOptions.CodecProfile when
	// HasCodecProfile is true (or when CodecProfile != AutoCodecBalanced).
	CodecProfile    AutoCodecProfile
	HasCodecProfile bool
	// CodecOptions overrides AutoCodec admission thresholds for this column.
	CodecOptions *AutoCodecOptions

	// BucketDiv, when > 0 on a ColumnSplitInt64 column (for example 60e9 for
	// 1-minute nanosecond buckets), builds bucketized []TextV3DocRun in the
	// footer using BaseBucket + uint32(floorDiv(v, BucketDiv) - BaseBucket).
	BucketDiv int64

	// BuildRLE records footer []TextV3DocRun for ColumnSplitDictString or
	// ColumnSplitUint8 columns, enabling zero-ReadAt TextV3Reader.GroupByCountRLE
	// and GroupByCountRLEPair queries.
	BuildRLE bool

	// MaxRLERuns caps the number of footer RLE runs emitted for this column.
	// When 0, defaults to 262,144 runs; if exceeded, RLE runs are omitted.
	MaxRLERuns int

	// BuildPartitionRanges emits per-dictionary-value docID bounds (and optional
	// PartitionKeyColumn int64 bounds) in the footer for ColumnSplitDictString.
	BuildPartitionRanges bool
	// PartitionKeyColumn optionally names a ColumnSplitInt64 column in the same
	// split whose per-partition [MinKey, MaxKey] bounds are recorded in
	// PartitionRanges.
	PartitionKeyColumn string

	// BoundsUint8Column optionally names a ColumnSplitUint8 column in the same
	// split to record per-dict-ID [Min, Max] uint8 bounds (for example
	// SeverityText -> SeverityNumber) in the footer.
	BoundsUint8Column string

	// DisableHexPack disables automatic lower-hex nibble packing on
	// ColumnSplitString and ColumnSplitBytes blocks.
	DisableHexPack bool
}

// ColumnSplitWriterOptions configures a ColumnSplitWriter.
type ColumnSplitWriterOptions struct {
	Schema       []ColumnSplitColumnSpec
	BlockRows    int
	CodecProfile AutoCodecProfile
	CodecOptions *AutoCodecOptions
}

// ColumnSplitColumnWriteStats reports per-column encoding telemetry from
// ColumnSplitWriter.Finish.
type ColumnSplitColumnWriteStats struct {
	Name            string
	Type            ColumnSplitType
	RawBytes        int64
	EncodedBytes    int64
	BlockCount      int
	CodecCounts     [3]int
	HexPackedBlocks int
	DictSize        int
	RLERunCount     int
}

// ColumnSplitWriteStats reports asset-wide encoding telemetry from
// ColumnSplitWriter.Finish.
type ColumnSplitWriteStats struct {
	RowCount        uint32
	TotalBytes      int64
	FooterBytes     int64
	RawBlockBytes   int64
	CodecCounts     [3]int
	HexPackedBlocks int
	ColumnStats     []ColumnSplitColumnWriteStats
}

// ColumnSplitBlockMeta describes one encoded block within a column.
type ColumnSplitBlockMeta struct {
	Offset    uint64
	Length    uint32
	RawLen    uint32
	Codec     AutoBlockCodec
	CRC32C    uint32
	MinInt64  int64
	MaxInt64  int64
	MinUint8  uint8
	MaxUint8  uint8
	MinDictID uint32
	MaxDictID uint32
}

// ColumnSplitPartitionRange records the inclusive docID span and optional int64
// key bounds observed for a dictionary value within the split.
type ColumnSplitPartitionRange struct {
	Value        string
	DictID       uint32
	MinDoc       uint32
	MaxDoc       uint32
	MinKey       int64
	MaxKey       int64
	HasKeyBounds bool
}

// ColumnSplitUint8Range records inclusive [Min, Max] bounds of a companion
// uint8 column observed for a dictionary ID.
type ColumnSplitUint8Range struct {
	Min   uint8
	Max   uint8
	Valid bool
}

// ColumnSplitDocRange represents a half-open docID range [Lo, Hi).
type ColumnSplitDocRange struct {
	Lo uint32
	Hi uint32
}

// ColumnSplitColumnMeta describes one column's immutable footer metadata.
type ColumnSplitColumnMeta struct {
	Name              string
	Type              ColumnSplitType
	Dict              []string
	DictIDWidth       uint8
	Blocks            []ColumnSplitBlockMeta
	BucketDiv         int64
	BaseBucket        int64
	NumBuckets        uint32
	HasRLE            bool
	RLERuns           []TextV3DocRun
	PartitionRanges   []ColumnSplitPartitionRange
	BoundsUint8Column string
	DictUint8Bounds   []ColumnSplitUint8Range
}

type columnSplitColBuilder struct {
	spec        ColumnSplitColumnSpec
	codecOpts   AutoCodecOptions
	int64Vals   []int64
	uint8Vals   []uint8
	dictIDs     []uint32
	dictList    []string
	dictMap     map[string]uint32
	stringVals  []string
	bytesVals   [][]byte
	mapKeys     []string
	mapVals     []string
	mapRowEnds  []uint32
	partKeyIdx  int
	boundsU8Idx int
}

// ColumnSplitWriter builds an immutable ColumnSplit (T3CS) asset backed by
// shared AutoCodec block encoding, per-block zone maps, and optional footer RLE
// and partition range tables.
type ColumnSplitWriter struct {
	blockRows int
	cols      []columnSplitColBuilder
	colByName map[string]int
}

// NewColumnSplitWriter constructs a ColumnSplitWriter from opts.
func NewColumnSplitWriter(opts ColumnSplitWriterOptions) (*ColumnSplitWriter, error) {
	if len(opts.Schema) == 0 {
		return nil, errors.New("collections: ColumnSplit schema must declare at least one column")
	}
	blockRows := opts.BlockRows
	if blockRows <= 0 {
		blockRows = columnSplitDefaultBlockRows
	}
	if blockRows > columnSplitMaxBlockRows {
		return nil, fmt.Errorf("collections: ColumnSplit blockRows %d exceeds max %d", blockRows, columnSplitMaxBlockRows)
	}

	baseCodecOpts := AutoCodecOptions{Profile: opts.CodecProfile}
	if opts.CodecOptions != nil {
		baseCodecOpts = *opts.CodecOptions
	}
	if _, err := toInternalAutoCodecProfile(baseCodecOpts.Profile); err != nil {
		return nil, err
	}

	cols := make([]columnSplitColBuilder, len(opts.Schema))
	colByName := make(map[string]int, len(opts.Schema))
	for i, spec := range opts.Schema {
		if spec.Name == "" {
			return nil, fmt.Errorf("collections: ColumnSplit column %d has empty name", i)
		}
		if _, dup := colByName[spec.Name]; dup {
			return nil, fmt.Errorf("collections: duplicate ColumnSplit column %q", spec.Name)
		}
		if !spec.Type.valid() {
			return nil, fmt.Errorf("collections: column %q has unsupported ColumnSplitType %d", spec.Name, spec.Type)
		}
		if spec.BucketDiv < 0 {
			return nil, fmt.Errorf("collections: column %q has negative BucketDiv %d", spec.Name, spec.BucketDiv)
		}
		if spec.BucketDiv > 0 && spec.Type != ColumnSplitInt64 {
			return nil, fmt.Errorf("collections: column %q BucketDiv requires ColumnSplitInt64, got %s", spec.Name, spec.Type)
		}
		if spec.BuildPartitionRanges && spec.Type != ColumnSplitDictString {
			return nil, fmt.Errorf("collections: column %q BuildPartitionRanges requires ColumnSplitDictString, got %s", spec.Name, spec.Type)
		}
		if spec.BoundsUint8Column != "" && spec.Type != ColumnSplitDictString {
			return nil, fmt.Errorf("collections: column %q BoundsUint8Column requires ColumnSplitDictString, got %s", spec.Name, spec.Type)
		}

		cOpts := baseCodecOpts
		if spec.CodecOptions != nil {
			cOpts = *spec.CodecOptions
		} else if spec.HasCodecProfile || spec.CodecProfile != AutoCodecBalanced {
			cOpts.Profile = spec.CodecProfile
		}
		if _, err := toInternalAutoCodecProfile(cOpts.Profile); err != nil {
			return nil, fmt.Errorf("collections: column %q: %w", spec.Name, err)
		}

		b := columnSplitColBuilder{
			spec:        spec,
			codecOpts:   cOpts,
			partKeyIdx:  -1,
			boundsU8Idx: -1,
		}
		if spec.Type == ColumnSplitDictString {
			b.dictMap = make(map[string]uint32)
		}
		cols[i] = b
		colByName[spec.Name] = i
	}

	// Resolve cross-column references (PartitionKeyColumn, BoundsUint8Column).
	for i := range cols {
		spec := cols[i].spec
		if spec.PartitionKeyColumn != "" {
			idx, ok := colByName[spec.PartitionKeyColumn]
			if !ok {
				return nil, fmt.Errorf("collections: column %q references unknown PartitionKeyColumn %q", spec.Name, spec.PartitionKeyColumn)
			}
			if cols[idx].spec.Type != ColumnSplitInt64 {
				return nil, fmt.Errorf("collections: column %q PartitionKeyColumn %q must be int64, got %s", spec.Name, spec.PartitionKeyColumn, cols[idx].spec.Type)
			}
			cols[i].partKeyIdx = idx
		}
		if spec.BoundsUint8Column != "" {
			idx, ok := colByName[spec.BoundsUint8Column]
			if !ok {
				return nil, fmt.Errorf("collections: column %q references unknown BoundsUint8Column %q", spec.Name, spec.BoundsUint8Column)
			}
			if cols[idx].spec.Type != ColumnSplitUint8 {
				return nil, fmt.Errorf("collections: column %q BoundsUint8Column %q must be uint8, got %s", spec.Name, spec.BoundsUint8Column, cols[idx].spec.Type)
			}
			cols[i].boundsU8Idx = idx
		}
	}

	return &ColumnSplitWriter{
		blockRows: blockRows,
		cols:      cols,
		colByName: colByName,
	}, nil
}

// ColumnIndex returns the column ordinal for name.
func (w *ColumnSplitWriter) ColumnIndex(name string) (int, bool) {
	if w == nil {
		return -1, false
	}
	idx, ok := w.colByName[name]
	return idx, ok
}

func (w *ColumnSplitWriter) colAt(idx int, want ColumnSplitType) (*columnSplitColBuilder, error) {
	if w == nil {
		return nil, errors.New("collections: nil ColumnSplitWriter")
	}
	if idx < 0 || idx >= len(w.cols) {
		return nil, fmt.Errorf("collections: ColumnSplit column index %d out of range [0, %d)", idx, len(w.cols))
	}
	c := &w.cols[idx]
	if c.spec.Type != want {
		return nil, fmt.Errorf("collections: ColumnSplit column %q has type %s, expected %s", c.spec.Name, c.spec.Type, want)
	}
	return c, nil
}

// AppendInt64 appends int64 values to column colIdx.
func (w *ColumnSplitWriter) AppendInt64(colIdx int, vals []int64) error {
	c, err := w.colAt(colIdx, ColumnSplitInt64)
	if err != nil {
		return err
	}
	c.int64Vals = append(c.int64Vals, vals...)
	return nil
}

// AppendInt64ByName appends int64 values to the named column.
func (w *ColumnSplitWriter) AppendInt64ByName(name string, vals []int64) error {
	idx, ok := w.ColumnIndex(name)
	if !ok {
		return fmt.Errorf("collections: unknown ColumnSplit column %q", name)
	}
	return w.AppendInt64(idx, vals)
}

// AppendUint8 appends uint8 values to column colIdx.
func (w *ColumnSplitWriter) AppendUint8(colIdx int, vals []uint8) error {
	c, err := w.colAt(colIdx, ColumnSplitUint8)
	if err != nil {
		return err
	}
	c.uint8Vals = append(c.uint8Vals, vals...)
	return nil
}

// AppendUint8ByName appends uint8 values to the named column.
func (w *ColumnSplitWriter) AppendUint8ByName(name string, vals []uint8) error {
	idx, ok := w.ColumnIndex(name)
	if !ok {
		return fmt.Errorf("collections: unknown ColumnSplit column %q", name)
	}
	return w.AppendUint8(idx, vals)
}

// AppendDictString appends dictionary-encoded string values to column colIdx.
func (w *ColumnSplitWriter) AppendDictString(colIdx int, vals []string) error {
	c, err := w.colAt(colIdx, ColumnSplitDictString)
	if err != nil {
		return err
	}
	if cap(c.dictIDs)-len(c.dictIDs) < len(vals) {
		grow := make([]uint32, len(c.dictIDs), len(c.dictIDs)+len(vals))
		copy(grow, c.dictIDs)
		c.dictIDs = grow
	}
	for _, s := range vals {
		id, ok := c.dictMap[s]
		if !ok {
			if uint64(len(c.dictList)) >= uint64(math.MaxUint32) {
				return fmt.Errorf("collections: ColumnSplit dict column %q exceeds max uint32 entries", c.spec.Name)
			}
			id = uint32(len(c.dictList))
			c.dictMap[s] = id
			c.dictList = append(c.dictList, s)
		}
		c.dictIDs = append(c.dictIDs, id)
	}
	return nil
}

// AppendDictStringByName appends dictionary-encoded string values to the named column.
func (w *ColumnSplitWriter) AppendDictStringByName(name string, vals []string) error {
	idx, ok := w.ColumnIndex(name)
	if !ok {
		return fmt.Errorf("collections: unknown ColumnSplit column %q", name)
	}
	return w.AppendDictString(idx, vals)
}

// AppendString appends string values to column colIdx.
func (w *ColumnSplitWriter) AppendString(colIdx int, vals []string) error {
	c, err := w.colAt(colIdx, ColumnSplitString)
	if err != nil {
		return err
	}
	c.stringVals = append(c.stringVals, vals...)
	return nil
}

// AppendStringByName appends string values to the named column.
func (w *ColumnSplitWriter) AppendStringByName(name string, vals []string) error {
	idx, ok := w.ColumnIndex(name)
	if !ok {
		return fmt.Errorf("collections: unknown ColumnSplit column %q", name)
	}
	return w.AppendString(idx, vals)
}

// AppendBytes appends byte-slice values to column colIdx.
func (w *ColumnSplitWriter) AppendBytes(colIdx int, vals [][]byte) error {
	c, err := w.colAt(colIdx, ColumnSplitBytes)
	if err != nil {
		return err
	}
	c.bytesVals = append(c.bytesVals, vals...)
	return nil
}

// AppendBytesByName appends byte-slice values to the named column.
func (w *ColumnSplitWriter) AppendBytesByName(name string, vals [][]byte) error {
	idx, ok := w.ColumnIndex(name)
	if !ok {
		return fmt.Errorf("collections: unknown ColumnSplit column %q", name)
	}
	return w.AppendBytes(idx, vals)
}

// AppendStringMap appends map[string]string values to column colIdx.
func (w *ColumnSplitWriter) AppendStringMap(colIdx int, vals []map[string]string) error {
	c, err := w.colAt(colIdx, ColumnSplitStringMap)
	if err != nil {
		return err
	}
	if len(vals) == 0 {
		return nil
	}
	var totalEntries uint64
	for _, m := range vals {
		totalEntries += uint64(len(m))
	}
	if uint64(len(c.mapKeys))+totalEntries > uint64(math.MaxUint32) {
		return fmt.Errorf("collections: ColumnSplit string_map column %q exceeds max uint32 entries", c.spec.Name)
	}
	c.mapRowEnds = slices.Grow(c.mapRowEnds, len(vals))
	if totalEntries > 0 {
		c.mapKeys = slices.Grow(c.mapKeys, int(totalEntries))
		c.mapVals = slices.Grow(c.mapVals, int(totalEntries))
	}
	for _, m := range vals {
		for k, v := range m {
			c.mapKeys = append(c.mapKeys, k)
			c.mapVals = append(c.mapVals, v)
		}
		c.mapRowEnds = append(c.mapRowEnds, uint32(len(c.mapKeys)))
	}
	return nil
}

// AppendStringMapPairs appends flat key/value string-map rows to column colIdx.
// keys and vals must have identical length, and rowEnds must contain one
// monotonic non-decreasing end offset per appended row terminating at len(keys).
// Duplicate keys within a row resolve with last-write-wins semantics during Finish.
func (w *ColumnSplitWriter) AppendStringMapPairs(colIdx int, keys, vals []string, rowEnds []uint32) error {
	c, err := w.colAt(colIdx, ColumnSplitStringMap)
	if err != nil {
		return err
	}
	if len(keys) != len(vals) {
		return fmt.Errorf("collections: ColumnSplit string_map column %q keys len %d != vals len %d", c.spec.Name, len(keys), len(vals))
	}
	if len(rowEnds) == 0 {
		if len(keys) != 0 {
			return fmt.Errorf("collections: ColumnSplit string_map column %q got %d pairs with empty rowEnds", c.spec.Name, len(keys))
		}
		return nil
	}
	if uint64(len(keys)) > uint64(math.MaxUint32) {
		return fmt.Errorf("collections: ColumnSplit string_map column %q batch exceeds max uint32 entries", c.spec.Name)
	}
	var prev uint32
	for i, end := range rowEnds {
		if end < prev {
			return fmt.Errorf("collections: ColumnSplit string_map column %q non-monotonic rowEnds[%d]=%d < %d", c.spec.Name, i, end, prev)
		}
		prev = end
	}
	if uint64(prev) != uint64(len(keys)) {
		return fmt.Errorf("collections: ColumnSplit string_map column %q final rowEnd %d != len(keys) %d", c.spec.Name, prev, len(keys))
	}
	base := uint64(len(c.mapKeys))
	if base+uint64(len(keys)) > uint64(math.MaxUint32) {
		return fmt.Errorf("collections: ColumnSplit string_map column %q exceeds max uint32 entries", c.spec.Name)
	}
	if len(keys) > 0 {
		c.mapKeys = append(c.mapKeys, keys...)
		c.mapVals = append(c.mapVals, vals...)
	}
	c.mapRowEnds = slices.Grow(c.mapRowEnds, len(rowEnds))
	base32 := uint32(base)
	if base32 == 0 {
		c.mapRowEnds = append(c.mapRowEnds, rowEnds...)
	} else {
		for _, end := range rowEnds {
			c.mapRowEnds = append(c.mapRowEnds, base32+end)
		}
	}
	return nil
}

// AppendStringMapByName appends map[string]string values to the named column.
func (w *ColumnSplitWriter) AppendStringMapByName(name string, vals []map[string]string) error {
	idx, ok := w.ColumnIndex(name)
	if !ok {
		return fmt.Errorf("collections: unknown ColumnSplit column %q", name)
	}
	return w.AppendStringMap(idx, vals)
}

// AddRow atomically validates and appends a single row across all schema
// columns in schema order. If any cell fails validation, no column buffers or
// dictionaries are mutated.
func (w *ColumnSplitWriter) AddRow(values []any) error {
	if w == nil {
		return errors.New("collections: nil ColumnSplitWriter")
	}
	if len(values) != len(w.cols) {
		return fmt.Errorf("collections: AddRow got %d values, want %d", len(values), len(w.cols))
	}
	// Pass 1: validate every cell before mutating any column buffer or dictionary.
	for i := range w.cols {
		c := &w.cols[i]
		v := values[i]
		switch c.spec.Type {
		case ColumnSplitInt64:
			switch v.(type) {
			case nil, int64, int, int32:
			default:
				return fmt.Errorf("collections: column %q expects int64, got %T", c.spec.Name, v)
			}
		case ColumnSplitUint8:
			switch v.(type) {
			case nil, uint8:
			default:
				return fmt.Errorf("collections: column %q expects uint8, got %T", c.spec.Name, v)
			}
		case ColumnSplitDictString:
			var sv string
			switch x := v.(type) {
			case nil:
				sv = ""
			case string:
				sv = x
			default:
				return fmt.Errorf("collections: column %q expects string, got %T", c.spec.Name, v)
			}
			if _, ok := c.dictMap[sv]; !ok && uint64(len(c.dictList)) >= uint64(math.MaxUint32) {
				return fmt.Errorf("collections: ColumnSplit dict column %q exceeds max uint32 entries", c.spec.Name)
			}
		case ColumnSplitString:
			switch v.(type) {
			case nil, string:
			default:
				return fmt.Errorf("collections: column %q expects string, got %T", c.spec.Name, v)
			}
		case ColumnSplitBytes:
			switch v.(type) {
			case nil, []byte:
			default:
				return fmt.Errorf("collections: column %q expects []byte, got %T", c.spec.Name, v)
			}
		case ColumnSplitStringMap:
			switch x := v.(type) {
			case nil:
			case map[string]string:
				if uint64(len(c.mapKeys))+uint64(len(x)) > uint64(math.MaxUint32) {
					return fmt.Errorf("collections: ColumnSplit string_map column %q exceeds max uint32 entries", c.spec.Name)
				}
			default:
				return fmt.Errorf("collections: column %q expects map[string]string, got %T", c.spec.Name, v)
			}
		}
	}

	// Pass 2: all cells validated; commit atomically across every column.
	for i := range w.cols {
		c := &w.cols[i]
		v := values[i]
		switch c.spec.Type {
		case ColumnSplitInt64:
			var iv int64
			switch x := v.(type) {
			case int64:
				iv = x
			case int:
				iv = int64(x)
			case int32:
				iv = int64(x)
			}
			c.int64Vals = append(c.int64Vals, iv)
		case ColumnSplitUint8:
			var uv uint8
			if x, ok := v.(uint8); ok {
				uv = x
			}
			c.uint8Vals = append(c.uint8Vals, uv)
		case ColumnSplitDictString:
			var sv string
			if x, ok := v.(string); ok {
				sv = x
			}
			id, ok := c.dictMap[sv]
			if !ok {
				id = uint32(len(c.dictList))
				c.dictMap[sv] = id
				c.dictList = append(c.dictList, sv)
			}
			c.dictIDs = append(c.dictIDs, id)
		case ColumnSplitString:
			var sv string
			if x, ok := v.(string); ok {
				sv = x
			}
			c.stringVals = append(c.stringVals, sv)
		case ColumnSplitBytes:
			var bv []byte
			if x, ok := v.([]byte); ok {
				bv = x
			}
			c.bytesVals = append(c.bytesVals, bv)
		case ColumnSplitStringMap:
			if mv, ok := v.(map[string]string); ok {
				for k, val := range mv {
					c.mapKeys = append(c.mapKeys, k)
					c.mapVals = append(c.mapVals, val)
				}
			}
			c.mapRowEnds = append(c.mapRowEnds, uint32(len(c.mapKeys)))
		}
	}
	return nil
}

func (c *columnSplitColBuilder) rowLen() int {
	switch c.spec.Type {
	case ColumnSplitInt64:
		return len(c.int64Vals)
	case ColumnSplitUint8:
		return len(c.uint8Vals)
	case ColumnSplitDictString:
		return len(c.dictIDs)
	case ColumnSplitString:
		return len(c.stringVals)
	case ColumnSplitBytes:
		return len(c.bytesVals)
	case ColumnSplitStringMap:
		return len(c.mapRowEnds)
	default:
		return 0
	}
}

// WriteTo implements io.WriterTo, serializing the complete ColumnSplit asset to out.
func (w *ColumnSplitWriter) WriteTo(out io.Writer) (int64, error) {
	st, err := w.Finish(out)
	return st.TotalBytes, err
}

// Finish serializes all columns via AutoCodec, writes the CRC32C-protected
// footer and 24-byte trailer to out, and returns write telemetry.
func (w *ColumnSplitWriter) Finish(out io.Writer) (ColumnSplitWriteStats, error) {
	var stats ColumnSplitWriteStats
	if w == nil {
		return stats, errors.New("collections: nil ColumnSplitWriter")
	}
	if out == nil {
		return stats, errors.New("collections: nil output writer")
	}

	// Verify all columns share the same row count and fit in uint32.
	rowCountInt := w.cols[0].rowLen()
	for i := 1; i < len(w.cols); i++ {
		if n := w.cols[i].rowLen(); n != rowCountInt {
			return stats, fmt.Errorf("collections: ColumnSplit column %q has %d rows, want %d (matching %q)",
				w.cols[i].spec.Name, n, rowCountInt, w.cols[0].spec.Name)
		}
	}
	if uint64(rowCountInt) > uint64(math.MaxUint32) {
		return stats, fmt.Errorf("collections: ColumnSplit row count %d exceeds uint32 max", rowCountInt)
	}
	rowCount := uint32(rowCountInt)
	numBlocks := columnSplitNumBlocks(rowCount, w.blockRows)

	bw := bufio.NewWriterSize(out, 256<<10)
	var written uint64
	writeBytes := func(p []byte) error {
		if len(p) == 0 {
			return nil
		}
		n, err := bw.Write(p)
		written += uint64(n)
		return err
	}

	// 1. 16-byte Header.
	var hdr [columnSplitHeaderSize]byte
	copy(hdr[0:4], columnSplitMagic[:])
	binary.LittleEndian.PutUint32(hdr[4:8], columnSplitFormatVersion)
	binary.LittleEndian.PutUint32(hdr[8:12], 0) // flags
	binary.LittleEndian.PutUint32(hdr[12:16], 0)
	if err := writeBytes(hdr[:]); err != nil {
		stats.TotalBytes = int64(written)
		return stats, err
	}

	colMetas := make([]ColumnSplitColumnMeta, len(w.cols))
	colStats := make([]ColumnSplitColumnWriteStats, len(w.cols))

	var rawScratch []byte
	var compScratch []byte
	var mapKeysScratch []string
	var mapKeyIDsScratch map[string]uint32
	type mapEntryPair struct {
		keyID   uint32
		origIdx uint32
		val     string
	}
	var mapEntriesScratch []mapEntryPair

	// 2. Encode and stream blocks column-by-column.
	for ci := range w.cols {
		cb := &w.cols[ci]
		meta := ColumnSplitColumnMeta{
			Name:   cb.spec.Name,
			Type:   cb.spec.Type,
			Blocks: make([]ColumnSplitBlockMeta, 0, numBlocks),
		}
		cs := ColumnSplitColumnWriteStats{
			Name:       cb.spec.Name,
			Type:       cb.spec.Type,
			BlockCount: numBlocks,
		}

		maxRLERuns := cb.spec.MaxRLERuns
		if maxRLERuns <= 0 {
			maxRLERuns = columnSplitDefaultMaxRLERuns
		}

		switch cb.spec.Type {
		case ColumnSplitInt64:
			vals := cb.int64Vals
			for b := 0; b < numBlocks; b++ {
				start := b * w.blockRows
				end := start + w.blockRows
				if end > rowCountInt {
					end = rowCountInt
				}
				slice := vals[start:end]
				minV, maxV := slice[0], slice[0]
				rawScratch = rawScratch[:0]
				rawScratch = binary.AppendUvarint(rawScratch, zigzagEncode64(slice[0]))
				prev := slice[0]
				for j := 1; j < len(slice); j++ {
					v := slice[j]
					if v < minV {
						minV = v
					}
					if v > maxV {
						maxV = v
					}
					delta := int64(uint64(v) - uint64(prev))
					rawScratch = binary.AppendUvarint(rawScratch, zigzagEncode64(delta))
					prev = v
				}
				codec, encoded, err := encodeColumnSplitAutoBlock(compScratch[:0], rawScratch, cb.codecOpts)
				if err != nil {
					stats.TotalBytes = int64(written)
					return stats, fmt.Errorf("collections: encode int64 column %q block %d: %w", cb.spec.Name, b, err)
				}
				compScratch = encoded
				off := written
				if err := writeBytes(encoded); err != nil {
					stats.TotalBytes = int64(written)
					return stats, err
				}
				meta.Blocks = append(meta.Blocks, ColumnSplitBlockMeta{
					Offset:   off,
					Length:   uint32(len(encoded)),
					RawLen:   uint32(len(rawScratch)),
					Codec:    codec,
					CRC32C:   crc.ChecksumCastagnoli(encoded),
					MinInt64: minV,
					MaxInt64: maxV,
				})
				cs.RawBytes += int64(len(rawScratch))
				cs.EncodedBytes += int64(len(encoded))
				cs.CodecCounts[codec]++
			}

			if cb.spec.BucketDiv > 0 && rowCountInt > 0 {
				meta.BucketDiv = cb.spec.BucketDiv
				minB := floorDiv64(vals[0], cb.spec.BucketDiv)
				maxB := minB
				for j := 1; j < rowCountInt; j++ {
					bk := floorDiv64(vals[j], cb.spec.BucketDiv)
					if bk < minB {
						minB = bk
					}
					if bk > maxB {
						maxB = bk
					}
				}
				span := uint64(maxB) - uint64(minB)
				if span < uint64(columnSplitMaxRLEDenseBuckets) {
					meta.BaseBucket = minB
					meta.NumBuckets = uint32(span + 1)
					runs := make([]TextV3DocRun, 0, 64)
					curBucket := uint32(uint64(floorDiv64(vals[0], cb.spec.BucketDiv)) - uint64(minB))
					exceeded := false
					for j := 1; j < rowCountInt; j++ {
						bk := uint32(uint64(floorDiv64(vals[j], cb.spec.BucketDiv)) - uint64(minB))
						if bk != curBucket {
							runs = append(runs, TextV3DocRun{Bucket: curBucket, EndDoc: uint32(j)})
							if len(runs) >= maxRLERuns {
								exceeded = true
								break
							}
							curBucket = bk
						}
					}
					if !exceeded {
						runs = append(runs, TextV3DocRun{Bucket: curBucket, EndDoc: rowCount})
						meta.HasRLE = true
						meta.RLERuns = runs
						cs.RLERunCount = len(runs)
					} else {
						meta.NumBuckets = 0
					}
				}
			}

		case ColumnSplitUint8:
			vals := cb.uint8Vals
			for b := 0; b < numBlocks; b++ {
				start := b * w.blockRows
				end := start + w.blockRows
				if end > rowCountInt {
					end = rowCountInt
				}
				slice := vals[start:end]
				minV, maxV := slice[0], slice[0]
				for j := 1; j < len(slice); j++ {
					v := slice[j]
					if v < minV {
						minV = v
					}
					if v > maxV {
						maxV = v
					}
				}
				codec, encoded, err := encodeColumnSplitAutoBlock(compScratch[:0], slice, cb.codecOpts)
				if err != nil {
					stats.TotalBytes = int64(written)
					return stats, fmt.Errorf("collections: encode uint8 column %q block %d: %w", cb.spec.Name, b, err)
				}
				compScratch = encoded
				off := written
				if err := writeBytes(encoded); err != nil {
					stats.TotalBytes = int64(written)
					return stats, err
				}
				meta.Blocks = append(meta.Blocks, ColumnSplitBlockMeta{
					Offset:   off,
					Length:   uint32(len(encoded)),
					RawLen:   uint32(len(slice)),
					Codec:    codec,
					CRC32C:   crc.ChecksumCastagnoli(encoded),
					MinUint8: minV,
					MaxUint8: maxV,
				})
				cs.RawBytes += int64(len(slice))
				cs.EncodedBytes += int64(len(encoded))
				cs.CodecCounts[codec]++
			}

			if cb.spec.BuildRLE && rowCountInt > 0 {
				var maxVal uint8
				runs := make([]TextV3DocRun, 0, 64)
				cur := vals[0]
				maxVal = cur
				exceeded := false
				for j := 1; j < rowCountInt; j++ {
					v := vals[j]
					if v > maxVal {
						maxVal = v
					}
					if v != cur {
						runs = append(runs, TextV3DocRun{Bucket: uint32(cur), EndDoc: uint32(j)})
						if len(runs) >= maxRLERuns {
							exceeded = true
							break
						}
						cur = v
					}
				}
				if !exceeded {
					runs = append(runs, TextV3DocRun{Bucket: uint32(cur), EndDoc: rowCount})
					meta.HasRLE = true
					meta.NumBuckets = uint32(maxVal) + 1
					meta.RLERuns = runs
					cs.RLERunCount = len(runs)
				}
			}

		case ColumnSplitDictString:
			// Canonicalize dictionary into lexicographical order and remap IDs.
			dictLen := len(cb.dictList)
			sortedDict := make([]string, dictLen)
			type dictOrderEntry struct {
				val   string
				oldID uint32
			}
			order := make([]dictOrderEntry, dictLen)
			for oldID, s := range cb.dictList {
				order[oldID] = dictOrderEntry{val: s, oldID: uint32(oldID)}
			}
			slices.SortFunc(order, func(a, b dictOrderEntry) int {
				return cmp.Compare(a.val, b.val)
			})
			remap := make([]uint32, dictLen)
			for newID, e := range order {
				sortedDict[newID] = e.val
				remap[e.oldID] = uint32(newID)
			}

			remappedIDs := make([]uint32, len(cb.dictIDs))
			for j, oldID := range cb.dictIDs {
				remappedIDs[j] = remap[oldID]
			}

			var idWidth uint8 = 1
			switch {
			case dictLen <= 256:
				idWidth = 1
			case dictLen <= 65536:
				idWidth = 2
			default:
				idWidth = 4
			}
			meta.Dict = sortedDict
			meta.DictIDWidth = idWidth
			cs.DictSize = dictLen

			for b := 0; b < numBlocks; b++ {
				start := b * w.blockRows
				end := start + w.blockRows
				if end > rowCountInt {
					end = rowCountInt
				}
				slice := remappedIDs[start:end]
				minID, maxID := slice[0], slice[0]
				needBytes := len(slice) * int(idWidth)
				if cap(rawScratch) < needBytes {
					rawScratch = make([]byte, needBytes)
				} else {
					rawScratch = rawScratch[:needBytes]
				}
				switch idWidth {
				case 1:
					for j, id := range slice {
						if id < minID {
							minID = id
						}
						if id > maxID {
							maxID = id
						}
						rawScratch[j] = byte(id)
					}
				case 2:
					for j, id := range slice {
						if id < minID {
							minID = id
						}
						if id > maxID {
							maxID = id
						}
						binary.LittleEndian.PutUint16(rawScratch[j*2:], uint16(id))
					}
				case 4:
					for j, id := range slice {
						if id < minID {
							minID = id
						}
						if id > maxID {
							maxID = id
						}
						binary.LittleEndian.PutUint32(rawScratch[j*4:], id)
					}
				}
				codec, encoded, err := encodeColumnSplitAutoBlock(compScratch[:0], rawScratch, cb.codecOpts)
				if err != nil {
					stats.TotalBytes = int64(written)
					return stats, fmt.Errorf("collections: encode dict column %q block %d: %w", cb.spec.Name, b, err)
				}
				compScratch = encoded
				off := written
				if err := writeBytes(encoded); err != nil {
					stats.TotalBytes = int64(written)
					return stats, err
				}
				meta.Blocks = append(meta.Blocks, ColumnSplitBlockMeta{
					Offset:    off,
					Length:    uint32(len(encoded)),
					RawLen:    uint32(len(rawScratch)),
					Codec:     codec,
					CRC32C:    crc.ChecksumCastagnoli(encoded),
					MinDictID: minID,
					MaxDictID: maxID,
				})
				cs.RawBytes += int64(len(rawScratch))
				cs.EncodedBytes += int64(len(encoded))
				cs.CodecCounts[codec]++
			}

			if cb.spec.BuildRLE && rowCountInt > 0 {
				runs := make([]TextV3DocRun, 0, min(dictLen*2, 1024))
				cur := remappedIDs[0]
				exceeded := false
				for j := 1; j < rowCountInt; j++ {
					id := remappedIDs[j]
					if id != cur {
						runs = append(runs, TextV3DocRun{Bucket: cur, EndDoc: uint32(j)})
						if len(runs) >= maxRLERuns {
							exceeded = true
							break
						}
						cur = id
					}
				}
				if !exceeded {
					runs = append(runs, TextV3DocRun{Bucket: cur, EndDoc: rowCount})
					meta.HasRLE = true
					meta.NumBuckets = uint32(dictLen)
					meta.RLERuns = runs
					cs.RLERunCount = len(runs)
				}
			}

			if cb.spec.BuildPartitionRanges && rowCountInt > 0 && dictLen > 0 {
				hasKey := cb.partKeyIdx >= 0
				var keyVals []int64
				if hasKey {
					keyVals = w.cols[cb.partKeyIdx].int64Vals
				}
				seen := make([]bool, dictLen)
				ranges := make([]ColumnSplitPartitionRange, dictLen)
				for j := 0; j < rowCountInt; j++ {
					id := remappedIDs[j]
					doc := uint32(j)
					if !seen[id] {
						seen[id] = true
						pr := ColumnSplitPartitionRange{
							Value:        sortedDict[id],
							DictID:       id,
							MinDoc:       doc,
							MaxDoc:       doc,
							HasKeyBounds: hasKey,
						}
						if hasKey {
							pr.MinKey = keyVals[j]
							pr.MaxKey = keyVals[j]
						}
						ranges[id] = pr
					} else {
						pr := &ranges[id]
						if doc > pr.MaxDoc {
							pr.MaxDoc = doc
						}
						if hasKey {
							kv := keyVals[j]
							if kv < pr.MinKey {
								pr.MinKey = kv
							}
							if kv > pr.MaxKey {
								pr.MaxKey = kv
							}
						}
					}
				}
				outRanges := make([]ColumnSplitPartitionRange, 0, dictLen)
				for id := 0; id < dictLen; id++ {
					if seen[id] {
						outRanges = append(outRanges, ranges[id])
					}
				}
				meta.PartitionRanges = outRanges
			}

			if cb.boundsU8Idx >= 0 && dictLen > 0 && rowCountInt > 0 {
				u8Vals := w.cols[cb.boundsU8Idx].uint8Vals
				bounds := make([]ColumnSplitUint8Range, dictLen)
				for j := 0; j < rowCountInt; j++ {
					id := remappedIDs[j]
					v := u8Vals[j]
					b := &bounds[id]
					if !b.Valid {
						b.Valid = true
						b.Min = v
						b.Max = v
					} else {
						if v < b.Min {
							b.Min = v
						}
						if v > b.Max {
							b.Max = v
						}
					}
				}
				meta.BoundsUint8Column = cb.spec.BoundsUint8Column
				meta.DictUint8Bounds = bounds
			}

		case ColumnSplitString:
			vals := cb.stringVals
			for b := 0; b < numBlocks; b++ {
				start := b * w.blockRows
				end := start + w.blockRows
				if end > rowCountInt {
					end = rowCountInt
				}
				slice := vals[start:end]
				rawScratch = rawScratch[:0]
				if !cb.spec.DisableHexPack && isLowerHexEvenStrings(slice) {
					rawScratch = append(rawScratch, colSplitStrEncLowerHexNibble)
					for _, s := range slice {
						packedLen := len(s) / 2
						rawScratch = binary.AppendUvarint(rawScratch, uint64(packedLen))
						rawScratch = appendLowerHexPackedString(rawScratch, s)
					}
					cs.HexPackedBlocks++
				} else {
					rawScratch = append(rawScratch, colSplitStrEncPlain)
					for _, s := range slice {
						rawScratch = binary.AppendUvarint(rawScratch, uint64(len(s)))
						rawScratch = append(rawScratch, s...)
					}
				}
				codec, encoded, err := encodeColumnSplitAutoBlock(compScratch[:0], rawScratch, cb.codecOpts)
				if err != nil {
					stats.TotalBytes = int64(written)
					return stats, fmt.Errorf("collections: encode string column %q block %d: %w", cb.spec.Name, b, err)
				}
				compScratch = encoded
				off := written
				if err := writeBytes(encoded); err != nil {
					stats.TotalBytes = int64(written)
					return stats, err
				}
				meta.Blocks = append(meta.Blocks, ColumnSplitBlockMeta{
					Offset: off,
					Length: uint32(len(encoded)),
					RawLen: uint32(len(rawScratch)),
					Codec:  codec,
					CRC32C: crc.ChecksumCastagnoli(encoded),
				})
				cs.RawBytes += int64(len(rawScratch))
				cs.EncodedBytes += int64(len(encoded))
				cs.CodecCounts[codec]++
			}

		case ColumnSplitBytes:
			vals := cb.bytesVals
			for b := 0; b < numBlocks; b++ {
				start := b * w.blockRows
				end := start + w.blockRows
				if end > rowCountInt {
					end = rowCountInt
				}
				slice := vals[start:end]
				rawScratch = rawScratch[:0]
				if !cb.spec.DisableHexPack && isLowerHexEvenBytes(slice) {
					rawScratch = append(rawScratch, colSplitStrEncLowerHexNibble)
					for _, bv := range slice {
						packedLen := len(bv) / 2
						rawScratch = binary.AppendUvarint(rawScratch, uint64(packedLen))
						rawScratch = appendLowerHexPackedBytes(rawScratch, bv)
					}
					cs.HexPackedBlocks++
				} else {
					rawScratch = append(rawScratch, colSplitStrEncPlain)
					for _, bv := range slice {
						rawScratch = binary.AppendUvarint(rawScratch, uint64(len(bv)))
						rawScratch = append(rawScratch, bv...)
					}
				}
				codec, encoded, err := encodeColumnSplitAutoBlock(compScratch[:0], rawScratch, cb.codecOpts)
				if err != nil {
					stats.TotalBytes = int64(written)
					return stats, fmt.Errorf("collections: encode bytes column %q block %d: %w", cb.spec.Name, b, err)
				}
				compScratch = encoded
				off := written
				if err := writeBytes(encoded); err != nil {
					stats.TotalBytes = int64(written)
					return stats, err
				}
				meta.Blocks = append(meta.Blocks, ColumnSplitBlockMeta{
					Offset: off,
					Length: uint32(len(encoded)),
					RawLen: uint32(len(rawScratch)),
					Codec:  codec,
					CRC32C: crc.ChecksumCastagnoli(encoded),
				})
				cs.RawBytes += int64(len(rawScratch))
				cs.EncodedBytes += int64(len(encoded))
				cs.CodecCounts[codec]++
			}

		case ColumnSplitStringMap:
			if mapKeyIDsScratch == nil {
				mapKeyIDsScratch = make(map[string]uint32, 64)
			}
			for b := 0; b < numBlocks; b++ {
				start := b * w.blockRows
				end := start + w.blockRows
				if end > rowCountInt {
					end = rowCountInt
				}
				var blockPairStart uint32
				if start > 0 {
					blockPairStart = cb.mapRowEnds[start-1]
				}
				blockPairEnd := cb.mapRowEnds[end-1]

				clear(mapKeyIDsScratch)
				mapKeysScratch = mapKeysScratch[:0]
				for _, k := range cb.mapKeys[blockPairStart:blockPairEnd] {
					if _, ok := mapKeyIDsScratch[k]; !ok {
						mapKeyIDsScratch[k] = 0
						mapKeysScratch = append(mapKeysScratch, k)
					}
				}
				slices.Sort(mapKeysScratch)
				for idx, k := range mapKeysScratch {
					mapKeyIDsScratch[k] = uint32(idx)
				}

				rawScratch = rawScratch[:0]
				rawScratch = binary.AppendUvarint(rawScratch, uint64(len(mapKeysScratch)))
				for _, k := range mapKeysScratch {
					rawScratch = binary.AppendUvarint(rawScratch, uint64(len(k)))
					rawScratch = append(rawScratch, k...)
				}
				prevEnd := blockPairStart
				for r := start; r < end; r++ {
					rowEnd := cb.mapRowEnds[r]
					if rowEnd == prevEnd {
						rawScratch = binary.AppendUvarint(rawScratch, 0)
						continue
					}
					rowKeys := cb.mapKeys[prevEnd:rowEnd]
					rowVals := cb.mapVals[prevEnd:rowEnd]
					prevEnd = rowEnd
					if len(rowKeys) == 1 {
						rawScratch = binary.AppendUvarint(rawScratch, 1)
						rawScratch = binary.AppendUvarint(rawScratch, uint64(mapKeyIDsScratch[rowKeys[0]]))
						rawScratch = binary.AppendUvarint(rawScratch, uint64(len(rowVals[0])))
						rawScratch = append(rawScratch, rowVals[0]...)
						continue
					}
					mapEntriesScratch = mapEntriesScratch[:0]
					for j, k := range rowKeys {
						mapEntriesScratch = append(mapEntriesScratch, mapEntryPair{
							keyID:   mapKeyIDsScratch[k],
							origIdx: uint32(j),
							val:     rowVals[j],
						})
					}
					if len(mapEntriesScratch) <= 16 {
						for i := 1; i < len(mapEntriesScratch); i++ {
							cur := mapEntriesScratch[i]
							j := i - 1
							for j >= 0 && (mapEntriesScratch[j].keyID > cur.keyID || (mapEntriesScratch[j].keyID == cur.keyID && mapEntriesScratch[j].origIdx > cur.origIdx)) {
								mapEntriesScratch[j+1] = mapEntriesScratch[j]
								j--
							}
							mapEntriesScratch[j+1] = cur
						}
					} else {
						slices.SortFunc(mapEntriesScratch, func(a, b mapEntryPair) int {
							if c := cmp.Compare(a.keyID, b.keyID); c != 0 {
								return c
							}
							return cmp.Compare(a.origIdx, b.origIdx)
						})
					}
					// Deduplicate consecutive equal keyIDs, keeping the last (max origIdx) value.
					outIdx := 0
					for i := 1; i < len(mapEntriesScratch); i++ {
						if mapEntriesScratch[i].keyID == mapEntriesScratch[outIdx].keyID {
							mapEntriesScratch[outIdx] = mapEntriesScratch[i]
						} else {
							outIdx++
							mapEntriesScratch[outIdx] = mapEntriesScratch[i]
						}
					}
					mapEntriesScratch = mapEntriesScratch[:outIdx+1]
					rawScratch = binary.AppendUvarint(rawScratch, uint64(len(mapEntriesScratch)))
					for _, e := range mapEntriesScratch {
						rawScratch = binary.AppendUvarint(rawScratch, uint64(e.keyID))
						rawScratch = binary.AppendUvarint(rawScratch, uint64(len(e.val)))
						rawScratch = append(rawScratch, e.val...)
					}
				}
				codec, encoded, err := encodeColumnSplitAutoBlock(compScratch[:0], rawScratch, cb.codecOpts)
				if err != nil {
					stats.TotalBytes = int64(written)
					return stats, fmt.Errorf("collections: encode string_map column %q block %d: %w", cb.spec.Name, b, err)
				}
				compScratch = encoded
				off := written
				if err := writeBytes(encoded); err != nil {
					stats.TotalBytes = int64(written)
					return stats, err
				}
				meta.Blocks = append(meta.Blocks, ColumnSplitBlockMeta{
					Offset: off,
					Length: uint32(len(encoded)),
					RawLen: uint32(len(rawScratch)),
					Codec:  codec,
					CRC32C: crc.ChecksumCastagnoli(encoded),
				})
				cs.RawBytes += int64(len(rawScratch))
				cs.EncodedBytes += int64(len(encoded))
				cs.CodecCounts[codec]++
			}
		}

		colMetas[ci] = meta
		colStats[ci] = cs
		stats.RawBlockBytes += cs.RawBytes
		stats.HexPackedBlocks += cs.HexPackedBlocks
		for c := 0; c < 3; c++ {
			stats.CodecCounts[c] += cs.CodecCounts[c]
		}
	}

	// 3. Encode CRC32C-protected Footer (AutoCodec-encoded binary payload).
	footerOff := written
	rawFooter := encodeColumnSplitFooterRaw(rowCount, uint32(w.blockRows), colMetas)
	if len(rawFooter) > DefaultAutoCodecMaxDecodeBytes {
		stats.TotalBytes = int64(written)
		return stats, fmt.Errorf("collections: ColumnSplit footer raw size %d exceeds max %d", len(rawFooter), DefaultAutoCodecMaxDecodeBytes)
	}
	footerCodec, footerPayload, err := EncodeAutoBlock(compScratch[:0], rawFooter, AutoCodecOptions{Profile: AutoCodecBalanced})
	if err != nil {
		stats.TotalBytes = int64(written)
		return stats, fmt.Errorf("collections: encode ColumnSplit footer: %w", err)
	}
	footerEnvelope := make([]byte, 0, 5+len(footerPayload))
	footerEnvelope = append(footerEnvelope, byte(footerCodec))
	footerEnvelope = binary.LittleEndian.AppendUint32(footerEnvelope, uint32(len(rawFooter)))
	footerEnvelope = append(footerEnvelope, footerPayload...)
	if uint64(len(footerEnvelope)) > columnSplitMaxEncodedFooterBytes {
		stats.TotalBytes = int64(written)
		return stats, fmt.Errorf("collections: ColumnSplit footer encoded size %d exceeds max %d", len(footerEnvelope), columnSplitMaxEncodedFooterBytes)
	}
	footerCRC := crc.ChecksumCastagnoli(footerEnvelope)
	if err := writeBytes(footerEnvelope); err != nil {
		stats.TotalBytes = int64(written)
		return stats, err
	}

	// 4. Fixed 24-byte Trailer matching TextV3 (T3IX) hygiene.
	var trailer [columnSplitTrailerSize]byte
	binary.LittleEndian.PutUint64(trailer[0:8], footerOff)
	binary.LittleEndian.PutUint32(trailer[8:12], uint32(len(footerEnvelope)))
	binary.LittleEndian.PutUint32(trailer[12:16], footerCRC)
	copy(trailer[20:24], columnSplitMagic[:])
	var crcInput [20]byte
	copy(crcInput[0:16], trailer[0:16])
	copy(crcInput[16:20], trailer[20:24])
	trailerCRC := crc.ChecksumCastagnoli(crcInput[:])
	binary.LittleEndian.PutUint32(trailer[16:20], trailerCRC)
	if err := writeBytes(trailer[:]); err != nil {
		stats.TotalBytes = int64(written)
		return stats, err
	}

	if err := bw.Flush(); err != nil {
		stats.TotalBytes = int64(written)
		return stats, err
	}

	stats.RowCount = rowCount
	stats.TotalBytes = int64(written)
	stats.FooterBytes = int64(len(footerEnvelope))
	stats.ColumnStats = colStats
	return stats, nil
}

func encodeColumnSplitFooterRaw(rowCount, blockRows uint32, cols []ColumnSplitColumnMeta) []byte {
	buf := make([]byte, 0, 4096)
	buf = binary.LittleEndian.AppendUint32(buf, columnSplitFormatVersion)
	buf = binary.LittleEndian.AppendUint32(buf, 0) // flags
	buf = binary.LittleEndian.AppendUint32(buf, rowCount)
	buf = binary.LittleEndian.AppendUint32(buf, blockRows)
	buf = binary.LittleEndian.AppendUint32(buf, uint32(len(cols)))

	for i := range cols {
		c := &cols[i]
		buf = binary.AppendUvarint(buf, uint64(len(c.Name)))
		buf = append(buf, c.Name...)
		buf = append(buf, byte(c.Type))

		var cFlags uint8
		if c.Type == ColumnSplitDictString {
			cFlags |= colSplitFooterFlagDict
		}
		if c.HasRLE {
			cFlags |= colSplitFooterFlagRLE
		}
		if len(c.PartitionRanges) > 0 {
			cFlags |= colSplitFooterFlagPartitionRanges
		}
		if len(c.DictUint8Bounds) > 0 {
			cFlags |= colSplitFooterFlagDictUint8Bounds
		}
		if c.BucketDiv > 0 {
			cFlags |= colSplitFooterFlagBucketDiv
		}
		buf = append(buf, cFlags)

		if cFlags&colSplitFooterFlagDict != 0 {
			buf = append(buf, c.DictIDWidth)
			buf = binary.AppendUvarint(buf, uint64(len(c.Dict)))
			for _, s := range c.Dict {
				buf = binary.AppendUvarint(buf, uint64(len(s)))
				buf = append(buf, s...)
			}
		}
		if cFlags&colSplitFooterFlagBucketDiv != 0 {
			buf = binary.LittleEndian.AppendUint64(buf, uint64(c.BucketDiv))
			buf = binary.LittleEndian.AppendUint64(buf, uint64(c.BaseBucket))
		}

		buf = binary.AppendUvarint(buf, uint64(len(c.Blocks)))
		for _, blk := range c.Blocks {
			buf = binary.AppendUvarint(buf, blk.Offset)
			buf = binary.AppendUvarint(buf, uint64(blk.Length))
			buf = binary.AppendUvarint(buf, uint64(blk.RawLen))
			buf = append(buf, byte(blk.Codec))
			buf = binary.LittleEndian.AppendUint32(buf, blk.CRC32C)
			switch c.Type {
			case ColumnSplitInt64:
				buf = binary.LittleEndian.AppendUint64(buf, uint64(blk.MinInt64))
				buf = binary.LittleEndian.AppendUint64(buf, uint64(blk.MaxInt64))
			case ColumnSplitUint8:
				buf = append(buf, blk.MinUint8, blk.MaxUint8)
			case ColumnSplitDictString:
				buf = binary.AppendUvarint(buf, uint64(blk.MinDictID))
				buf = binary.AppendUvarint(buf, uint64(blk.MaxDictID))
			}
		}

		if cFlags&colSplitFooterFlagRLE != 0 {
			buf = binary.LittleEndian.AppendUint32(buf, c.NumBuckets)
			buf = binary.AppendUvarint(buf, uint64(len(c.RLERuns)))
			var prevEnd uint32
			for _, run := range c.RLERuns {
				buf = binary.AppendUvarint(buf, uint64(run.EndDoc-prevEnd))
				buf = binary.AppendUvarint(buf, uint64(run.Bucket))
				prevEnd = run.EndDoc
			}
		}

		if cFlags&colSplitFooterFlagPartitionRanges != 0 {
			buf = binary.AppendUvarint(buf, uint64(len(c.PartitionRanges)))
			for _, pr := range c.PartitionRanges {
				buf = binary.AppendUvarint(buf, uint64(pr.DictID))
				buf = binary.AppendUvarint(buf, uint64(pr.MinDoc))
				buf = binary.AppendUvarint(buf, uint64(pr.MaxDoc))
				if pr.HasKeyBounds {
					buf = append(buf, 1)
					buf = binary.LittleEndian.AppendUint64(buf, uint64(pr.MinKey))
					buf = binary.LittleEndian.AppendUint64(buf, uint64(pr.MaxKey))
				} else {
					buf = append(buf, 0)
				}
			}
		}

		if cFlags&colSplitFooterFlagDictUint8Bounds != 0 {
			buf = binary.AppendUvarint(buf, uint64(len(c.BoundsUint8Column)))
			buf = append(buf, c.BoundsUint8Column...)
			for _, ub := range c.DictUint8Bounds {
				if ub.Valid {
					buf = append(buf, 1, ub.Min, ub.Max)
				} else {
					buf = append(buf, 0)
				}
			}
		}
	}

	return buf
}

// ColumnSplitReader reads an immutable ColumnSplit (T3CS) asset over any
// io.ReaderAt (local file, mmap, or cold S3 Range GET adapter).
// ColumnSplitReader is immutable after OpenColumnSplitReader and safe for
// concurrent use.
type ColumnSplitReader struct {
	ra        io.ReaderAt
	size      uint64
	footerOff uint64
	rowCount  uint32
	blockRows int
	cols      []ColumnSplitColumnMeta
	colByName map[string]int
	dictIndex []map[string]uint32
	partIndex []map[string]ColumnSplitPartitionRange
}

// OpenColumnSplitReader validates the trailer, CRC32C-protected footer, and
// section/block bounds of a ColumnSplit asset. When the footer fits within the
// trailing 64 KiB, open completes in a single io.ReaderAt call.
func OpenColumnSplitReader(ra io.ReaderAt, size int64) (*ColumnSplitReader, error) {
	if ra == nil {
		return nil, fmt.Errorf("%w: nil ReaderAt", ErrColumnSplitCorrupt)
	}
	if size < columnSplitHeaderSize+columnSplitTrailerSize {
		return nil, fmt.Errorf("%w: size %d too small", ErrColumnSplitCorrupt, size)
	}
	usize := uint64(size)

	tailLen := usize
	if tailLen > columnSplitInitialTailReadBytes {
		tailLen = columnSplitInitialTailReadBytes
	}
	tailOff := usize - tailLen
	tailBuf := make([]byte, tailLen)
	if err := readFullAt(ra, tailBuf, int64(tailOff)); err != nil {
		return nil, fmt.Errorf("%w: read tail: %v", ErrColumnSplitCorrupt, err)
	}

	// Validate header directly when the entire asset fits in the initial tail read.
	if tailOff == 0 {
		if [4]byte(tailBuf[0:4]) != columnSplitMagic {
			return nil, fmt.Errorf("%w: invalid header magic", ErrColumnSplitCorrupt)
		}
		if v := binary.LittleEndian.Uint32(tailBuf[4:8]); v != columnSplitFormatVersion {
			return nil, fmt.Errorf("%w: unsupported header version %d", ErrColumnSplitCorrupt, v)
		}
		if f := binary.LittleEndian.Uint32(tailBuf[8:12]); f&^columnSplitFlagMask != 0 {
			return nil, fmt.Errorf("%w: unknown header flags 0x%x", ErrColumnSplitCorrupt, f)
		}
		if binary.LittleEndian.Uint32(tailBuf[12:16]) != 0 {
			return nil, fmt.Errorf("%w: non-zero reserved header field", ErrColumnSplitCorrupt)
		}
	}

	// Validate 24-byte trailer.
	trailer := tailBuf[len(tailBuf)-columnSplitTrailerSize:]
	if [4]byte(trailer[20:24]) != columnSplitMagic {
		return nil, fmt.Errorf("%w: invalid trailer magic", ErrColumnSplitCorrupt)
	}
	var crcInput [20]byte
	copy(crcInput[0:16], trailer[0:16])
	copy(crcInput[16:20], trailer[20:24])
	wantTrailerCRC := binary.LittleEndian.Uint32(trailer[16:20])
	if got := crc.ChecksumCastagnoli(crcInput[:]); got != wantTrailerCRC {
		return nil, fmt.Errorf("%w: trailer CRC32C mismatch (got 0x%08x want 0x%08x)", ErrColumnSplitCorrupt, got, wantTrailerCRC)
	}

	footerOff := binary.LittleEndian.Uint64(trailer[0:8])
	footerLen := uint64(binary.LittleEndian.Uint32(trailer[8:12]))
	wantFooterCRC := binary.LittleEndian.Uint32(trailer[12:16])

	trailerOff := usize - columnSplitTrailerSize
	if footerOff < columnSplitHeaderSize || footerOff > trailerOff || footerLen > trailerOff-footerOff || footerOff+footerLen != trailerOff {
		return nil, fmt.Errorf("%w: footer bounds [%d, %d) invalid for file size %d", ErrColumnSplitCorrupt, footerOff, footerOff+footerLen, usize)
	}
	if footerLen < 5 {
		return nil, fmt.Errorf("%w: footer envelope truncated (%d bytes)", ErrColumnSplitCorrupt, footerLen)
	}
	if footerLen > columnSplitMaxEncodedFooterBytes {
		return nil, fmt.Errorf("%w: footer encoded length %d exceeds cap %d", ErrColumnSplitCorrupt, footerLen, columnSplitMaxEncodedFooterBytes)
	}

	var footerBuf []byte
	if footerOff >= tailOff {
		rel := footerOff - tailOff
		footerBuf = tailBuf[rel : rel+footerLen]
	} else {
		footerBuf = make([]byte, footerLen)
		if err := readFullAt(ra, footerBuf, int64(footerOff)); err != nil {
			return nil, fmt.Errorf("%w: read footer: %v", ErrColumnSplitCorrupt, err)
		}
	}
	if got := crc.ChecksumCastagnoli(footerBuf); got != wantFooterCRC {
		return nil, fmt.Errorf("%w: footer CRC32C mismatch (got 0x%08x want 0x%08x)", ErrColumnSplitCorrupt, got, wantFooterCRC)
	}

	footerCodec := AutoBlockCodec(footerBuf[0])
	footerRawLen := binary.LittleEndian.Uint32(footerBuf[1:5])
	if int(footerRawLen) > DefaultAutoCodecMaxDecodeBytes {
		return nil, fmt.Errorf("%w: footer raw length %d exceeds cap %d", ErrColumnSplitCorrupt, footerRawLen, DefaultAutoCodecMaxDecodeBytes)
	}
	rawFooter, err := DecodeAutoBlock(nil, footerCodec, int(footerRawLen), footerBuf[5:], DefaultAutoCodecMaxDecodeBytes)
	if err != nil {
		return nil, fmt.Errorf("%w: decode footer: %v", ErrColumnSplitCorrupt, err)
	}

	return parseColumnSplitFooter(ra, usize, footerOff, rawFooter)
}

func parseColumnSplitFooter(ra io.ReaderAt, fileSize, footerOff uint64, raw []byte) (*ColumnSplitReader, error) {
	if len(raw) < 20 {
		return nil, fmt.Errorf("%w: truncated footer header (%d bytes)", ErrColumnSplitCorrupt, len(raw))
	}
	fVer := binary.LittleEndian.Uint32(raw[0:4])
	if fVer != columnSplitFormatVersion {
		return nil, fmt.Errorf("%w: unsupported footer version %d", ErrColumnSplitCorrupt, fVer)
	}
	fFlags := binary.LittleEndian.Uint32(raw[4:8])
	if fFlags&^columnSplitFlagMask != 0 {
		return nil, fmt.Errorf("%w: unknown footer flags 0x%x", ErrColumnSplitCorrupt, fFlags)
	}
	rowCount := binary.LittleEndian.Uint32(raw[8:12])
	blockRowsU32 := binary.LittleEndian.Uint32(raw[12:16])
	if blockRowsU32 == 0 || blockRowsU32 > columnSplitMaxBlockRows {
		return nil, fmt.Errorf("%w: invalid blockRows %d", ErrColumnSplitCorrupt, blockRowsU32)
	}
	blockRows := int(blockRowsU32)
	numColsU32 := binary.LittleEndian.Uint32(raw[16:20])
	if numColsU32 == 0 || numColsU32 > 65536 {
		return nil, fmt.Errorf("%w: invalid numCols %d", ErrColumnSplitCorrupt, numColsU32)
	}
	numCols := int(numColsU32)
	wantBlocks := columnSplitNumBlocks(rowCount, blockRows)

	off := 20
	readUvarint := func() (uint64, error) {
		if off >= len(raw) {
			return 0, fmt.Errorf("%w: unexpected EOF reading uvarint", ErrColumnSplitCorrupt)
		}
		v, n := binary.Uvarint(raw[off:])
		if n <= 0 {
			return 0, fmt.Errorf("%w: invalid uvarint at offset %d", ErrColumnSplitCorrupt, off)
		}
		off += n
		return v, nil
	}
	readByte := func() (byte, error) {
		if off >= len(raw) {
			return 0, fmt.Errorf("%w: unexpected EOF reading byte", ErrColumnSplitCorrupt)
		}
		b := raw[off]
		off++
		return b, nil
	}
	readUint32 := func() (uint32, error) {
		if off+4 > len(raw) {
			return 0, fmt.Errorf("%w: unexpected EOF reading uint32", ErrColumnSplitCorrupt)
		}
		v := binary.LittleEndian.Uint32(raw[off : off+4])
		off += 4
		return v, nil
	}
	readUint64 := func() (uint64, error) {
		if off+8 > len(raw) {
			return 0, fmt.Errorf("%w: unexpected EOF reading uint64", ErrColumnSplitCorrupt)
		}
		v := binary.LittleEndian.Uint64(raw[off : off+8])
		off += 8
		return v, nil
	}
	readString := func() (string, error) {
		n, err := readUvarint()
		if err != nil {
			return "", err
		}
		if n > uint64(len(raw)-off) {
			return "", fmt.Errorf("%w: string length %d exceeds remaining footer %d", ErrColumnSplitCorrupt, n, len(raw)-off)
		}
		s := string(raw[off : off+int(n)])
		off += int(n)
		return s, nil
	}

	cols := make([]ColumnSplitColumnMeta, numCols)
	colByName := make(map[string]int, numCols)
	dictIndex := make([]map[string]uint32, numCols)
	partIndex := make([]map[string]ColumnSplitPartitionRange, numCols)

	const knownColFlags = colSplitFooterFlagDict | colSplitFooterFlagRLE | colSplitFooterFlagPartitionRanges | colSplitFooterFlagDictUint8Bounds | colSplitFooterFlagBucketDiv

	for ci := 0; ci < numCols; ci++ {
		name, err := readString()
		if err != nil {
			return nil, err
		}
		if name == "" {
			return nil, fmt.Errorf("%w: empty column name at index %d", ErrColumnSplitCorrupt, ci)
		}
		if _, dup := colByName[name]; dup {
			return nil, fmt.Errorf("%w: duplicate column name %q", ErrColumnSplitCorrupt, name)
		}
		ctByte, err := readByte()
		if err != nil {
			return nil, err
		}
		ct := ColumnSplitType(ctByte)
		if !ct.valid() {
			return nil, fmt.Errorf("%w: invalid column type %d for %q", ErrColumnSplitCorrupt, ctByte, name)
		}
		cFlags, err := readByte()
		if err != nil {
			return nil, err
		}
		if cFlags&^knownColFlags != 0 {
			return nil, fmt.Errorf("%w: unknown column flags 0x%x for %q", ErrColumnSplitCorrupt, cFlags, name)
		}

		cm := ColumnSplitColumnMeta{
			Name: name,
			Type: ct,
		}

		if cFlags&colSplitFooterFlagDict != 0 {
			if ct != ColumnSplitDictString {
				return nil, fmt.Errorf("%w: dict flag set on non-dict column %q", ErrColumnSplitCorrupt, name)
			}
			wByte, err := readByte()
			if err != nil {
				return nil, err
			}
			if wByte != 1 && wByte != 2 && wByte != 4 {
				return nil, fmt.Errorf("%w: invalid dict id width %d for %q", ErrColumnSplitCorrupt, wByte, name)
			}
			dictLenU, err := readUvarint()
			if err != nil {
				return nil, err
			}
			if dictLenU > uint64(len(raw)-off) {
				return nil, fmt.Errorf("%w: dict len %d exceeds footer bounds for %q", ErrColumnSplitCorrupt, dictLenU, name)
			}
			switch wByte {
			case 1:
				if dictLenU > 256 {
					return nil, fmt.Errorf("%w: dict len %d exceeds 1-byte id width for %q", ErrColumnSplitCorrupt, dictLenU, name)
				}
			case 2:
				if dictLenU > 65536 {
					return nil, fmt.Errorf("%w: dict len %d exceeds 2-byte id width for %q", ErrColumnSplitCorrupt, dictLenU, name)
				}
			}
			dict := make([]string, int(dictLenU))
			dIdx := make(map[string]uint32, int(dictLenU))
			for j := 0; j < int(dictLenU); j++ {
				s, err := readString()
				if err != nil {
					return nil, err
				}
				dict[j] = s
				dIdx[s] = uint32(j)
			}
			cm.Dict = dict
			cm.DictIDWidth = wByte
			dictIndex[ci] = dIdx
		} else if ct == ColumnSplitDictString {
			return nil, fmt.Errorf("%w: dict column %q missing dict flag", ErrColumnSplitCorrupt, name)
		}

		if cFlags&colSplitFooterFlagBucketDiv != 0 {
			if ct != ColumnSplitInt64 {
				return nil, fmt.Errorf("%w: bucketDiv flag set on non-int64 column %q", ErrColumnSplitCorrupt, name)
			}
			bDivU, err := readUint64()
			if err != nil {
				return nil, err
			}
			baseBU, err := readUint64()
			if err != nil {
				return nil, err
			}
			if int64(bDivU) <= 0 {
				return nil, fmt.Errorf("%w: non-positive bucketDiv %d for %q", ErrColumnSplitCorrupt, int64(bDivU), name)
			}
			cm.BucketDiv = int64(bDivU)
			cm.BaseBucket = int64(baseBU)
		}

		nbU, err := readUvarint()
		if err != nil {
			return nil, err
		}
		if nbU != uint64(wantBlocks) {
			return nil, fmt.Errorf("%w: column %q block count %d != expected %d", ErrColumnSplitCorrupt, name, nbU, wantBlocks)
		}
		// Each block meta requires at least 3 uvarints (3B) + codec (1B) + crc32c (4B) = 8B,
		// plus type-specific zone-map bytes. Check before allocating to prevent OOM on corrupt footers.
		minBlockMetaBytes := uint64(8)
		switch ct {
		case ColumnSplitInt64:
			minBlockMetaBytes += 16
		case ColumnSplitUint8, ColumnSplitDictString:
			minBlockMetaBytes += 2
		}
		if uint64(wantBlocks) > uint64(len(raw)-off)/minBlockMetaBytes {
			return nil, fmt.Errorf("%w: column %q block count %d exceeds remaining footer bounds (%d bytes)", ErrColumnSplitCorrupt, name, wantBlocks, len(raw)-off)
		}
		blocks := make([]ColumnSplitBlockMeta, wantBlocks)
		for b := 0; b < wantBlocks; b++ {
			bOff, err := readUvarint()
			if err != nil {
				return nil, err
			}
			bLen, err := readUvarint()
			if err != nil {
				return nil, err
			}
			bRaw, err := readUvarint()
			if err != nil {
				return nil, err
			}
			codecByte, err := readByte()
			if err != nil {
				return nil, err
			}
			blkCRC, err := readUint32()
			if err != nil {
				return nil, err
			}
			codec := AutoBlockCodec(codecByte)
			if _, err := toInternalAutoBlockCodec(codec); err != nil {
				return nil, fmt.Errorf("%w: column %q block %d invalid codec %d", ErrColumnSplitCorrupt, name, b, codecByte)
			}
			if bOff < columnSplitHeaderSize || bOff > footerOff || bLen > footerOff-bOff {
				return nil, fmt.Errorf("%w: column %q block %d bounds [%d, %d) outside data section [16, %d)", ErrColumnSplitCorrupt, name, b, bOff, bOff+bLen, footerOff)
			}
			if bLen > columnSplitMaxEncodedBlockBytes || bRaw > uint64(DefaultAutoCodecMaxDecodeBytes) {
				return nil, fmt.Errorf("%w: column %q block %d sizes len=%d raw=%d exceed caps", ErrColumnSplitCorrupt, name, b, bLen, bRaw)
			}
			bm := ColumnSplitBlockMeta{
				Offset: bOff,
				Length: uint32(bLen),
				RawLen: uint32(bRaw),
				Codec:  codec,
				CRC32C: blkCRC,
			}
			switch ct {
			case ColumnSplitInt64:
				minU, err := readUint64()
				if err != nil {
					return nil, err
				}
				maxU, err := readUint64()
				if err != nil {
					return nil, err
				}
				if int64(minU) > int64(maxU) {
					return nil, fmt.Errorf("%w: column %q block %d min %d > max %d", ErrColumnSplitCorrupt, name, b, int64(minU), int64(maxU))
				}
				bm.MinInt64 = int64(minU)
				bm.MaxInt64 = int64(maxU)
			case ColumnSplitUint8:
				minB, err := readByte()
				if err != nil {
					return nil, err
				}
				maxB, err := readByte()
				if err != nil {
					return nil, err
				}
				if minB > maxB {
					return nil, fmt.Errorf("%w: column %q block %d min %d > max %d", ErrColumnSplitCorrupt, name, b, minB, maxB)
				}
				bm.MinUint8 = minB
				bm.MaxUint8 = maxB
			case ColumnSplitDictString:
				minID, err := readUvarint()
				if err != nil {
					return nil, err
				}
				maxID, err := readUvarint()
				if err != nil {
					return nil, err
				}
				if minID > maxID || maxID >= uint64(len(cm.Dict)) {
					return nil, fmt.Errorf("%w: column %q block %d invalid dict bounds [%d, %d] (dictLen=%d)", ErrColumnSplitCorrupt, name, b, minID, maxID, len(cm.Dict))
				}
				bm.MinDictID = uint32(minID)
				bm.MaxDictID = uint32(maxID)
			}
			blocks[b] = bm
		}
		cm.Blocks = blocks

		if cFlags&colSplitFooterFlagRLE != 0 {
			numBuckets, err := readUint32()
			if err != nil {
				return nil, err
			}
			switch ct {
			case ColumnSplitInt64:
				if numBuckets > columnSplitMaxRLEDenseBuckets {
					return nil, fmt.Errorf("%w: column %q RLE numBuckets %d exceeds dense cap %d", ErrColumnSplitCorrupt, name, numBuckets, columnSplitMaxRLEDenseBuckets)
				}
			case ColumnSplitUint8:
				if numBuckets > 256 {
					return nil, fmt.Errorf("%w: column %q uint8 RLE numBuckets %d exceeds 256", ErrColumnSplitCorrupt, name, numBuckets)
				}
			case ColumnSplitDictString:
				if uint64(numBuckets) > uint64(len(cm.Dict)) {
					return nil, fmt.Errorf("%w: column %q dict RLE numBuckets %d exceeds dict len %d", ErrColumnSplitCorrupt, name, numBuckets, len(cm.Dict))
				}
			}
			numRunsU, err := readUvarint()
			if err != nil {
				return nil, err
			}
			// Each RLE run encodes at least 2 bytes (deltaEnd uvarint + bucket uvarint).
			if numRunsU > uint64(len(raw)-off)/2 {
				return nil, fmt.Errorf("%w: column %q RLE run count %d exceeds footer bounds", ErrColumnSplitCorrupt, name, numRunsU)
			}
			runs := make([]TextV3DocRun, int(numRunsU))
			var prevEnd uint64
			for r := 0; r < int(numRunsU); r++ {
				deltaEnd, err := readUvarint()
				if err != nil {
					return nil, err
				}
				if deltaEnd == 0 || deltaEnd > uint64(rowCount)-prevEnd {
					return nil, fmt.Errorf("%w: column %q RLE run %d invalid EndDoc delta %d (prev=%d rowCount=%d)", ErrColumnSplitCorrupt, name, r, deltaEnd, prevEnd, rowCount)
				}
				prevEnd += deltaEnd
				bucket, err := readUvarint()
				if err != nil {
					return nil, err
				}
				if bucket >= uint64(numBuckets) {
					return nil, fmt.Errorf("%w: column %q RLE run %d bucket %d >= numBuckets %d", ErrColumnSplitCorrupt, name, r, bucket, numBuckets)
				}
				runs[r] = TextV3DocRun{
					Bucket: uint32(bucket),
					EndDoc: uint32(prevEnd),
				}
			}
			if rowCount > 0 && prevEnd != uint64(rowCount) {
				return nil, fmt.Errorf("%w: column %q RLE runs cover %d rows, want %d", ErrColumnSplitCorrupt, name, prevEnd, rowCount)
			}
			cm.HasRLE = true
			cm.NumBuckets = numBuckets
			cm.RLERuns = runs
		}

		if cFlags&colSplitFooterFlagPartitionRanges != 0 {
			if ct != ColumnSplitDictString {
				return nil, fmt.Errorf("%w: partition ranges on non-dict column %q", ErrColumnSplitCorrupt, name)
			}
			numRangesU, err := readUvarint()
			if err != nil {
				return nil, err
			}
			// Each partition range requires at least 4 bytes (dictID + minDoc + maxDoc + hasKeyBounds).
			if numRangesU > uint64(len(cm.Dict)) || numRangesU > uint64(len(raw)-off)/4 {
				return nil, fmt.Errorf("%w: column %q partition range count %d exceeds bounds (dict=%d rem=%d)", ErrColumnSplitCorrupt, name, numRangesU, len(cm.Dict), len(raw)-off)
			}
			ranges := make([]ColumnSplitPartitionRange, int(numRangesU))
			pIdx := make(map[string]ColumnSplitPartitionRange, int(numRangesU))
			for r := 0; r < int(numRangesU); r++ {
				dictID, err := readUvarint()
				if err != nil {
					return nil, err
				}
				if dictID >= uint64(len(cm.Dict)) {
					return nil, fmt.Errorf("%w: column %q partition range dictID %d out of range", ErrColumnSplitCorrupt, name, dictID)
				}
				minDoc, err := readUvarint()
				if err != nil {
					return nil, err
				}
				maxDoc, err := readUvarint()
				if err != nil {
					return nil, err
				}
				if minDoc > maxDoc || maxDoc >= uint64(rowCount) {
					return nil, fmt.Errorf("%w: column %q partition range [%d, %d] invalid for rowCount %d", ErrColumnSplitCorrupt, name, minDoc, maxDoc, rowCount)
				}
				hasKeyB, err := readByte()
				if err != nil {
					return nil, err
				}
				if hasKeyB > 1 {
					return nil, fmt.Errorf("%w: column %q invalid partition hasKeyBounds %d", ErrColumnSplitCorrupt, name, hasKeyB)
				}
				pr := ColumnSplitPartitionRange{
					Value:        cm.Dict[dictID],
					DictID:       uint32(dictID),
					MinDoc:       uint32(minDoc),
					MaxDoc:       uint32(maxDoc),
					HasKeyBounds: hasKeyB == 1,
				}
				if pr.HasKeyBounds {
					minKU, err := readUint64()
					if err != nil {
						return nil, err
					}
					maxKU, err := readUint64()
					if err != nil {
						return nil, err
					}
					if int64(minKU) > int64(maxKU) {
						return nil, fmt.Errorf("%w: column %q partition key min %d > max %d", ErrColumnSplitCorrupt, name, int64(minKU), int64(maxKU))
					}
					pr.MinKey = int64(minKU)
					pr.MaxKey = int64(maxKU)
				}
				ranges[r] = pr
				pIdx[pr.Value] = pr
			}
			cm.PartitionRanges = ranges
			partIndex[ci] = pIdx
		}

		if cFlags&colSplitFooterFlagDictUint8Bounds != 0 {
			if ct != ColumnSplitDictString {
				return nil, fmt.Errorf("%w: dict uint8 bounds on non-dict column %q", ErrColumnSplitCorrupt, name)
			}
			bColName, err := readString()
			if err != nil {
				return nil, err
			}
			bounds := make([]ColumnSplitUint8Range, len(cm.Dict))
			for d := range bounds {
				vb, err := readByte()
				if err != nil {
					return nil, err
				}
				if vb > 1 {
					return nil, fmt.Errorf("%w: invalid uint8 bound validity byte %d", ErrColumnSplitCorrupt, vb)
				}
				if vb == 1 {
					mn, err := readByte()
					if err != nil {
						return nil, err
					}
					mx, err := readByte()
					if err != nil {
						return nil, err
					}
					if mn > mx {
						return nil, fmt.Errorf("%w: dict uint8 bound min %d > max %d", ErrColumnSplitCorrupt, mn, mx)
					}
					bounds[d] = ColumnSplitUint8Range{Min: mn, Max: mx, Valid: true}
				}
			}
			cm.BoundsUint8Column = bColName
			cm.DictUint8Bounds = bounds
		}

		cols[ci] = cm
		colByName[name] = ci
	}

	if off != len(raw) {
		return nil, fmt.Errorf("%w: %d trailing bytes in footer", ErrColumnSplitCorrupt, len(raw)-off)
	}

	return &ColumnSplitReader{
		ra:        ra,
		size:      fileSize,
		footerOff: footerOff,
		rowCount:  rowCount,
		blockRows: blockRows,
		cols:      cols,
		colByName: colByName,
		dictIndex: dictIndex,
		partIndex: partIndex,
	}, nil
}

// RowCount returns the number of rows in the split.
func (r *ColumnSplitReader) RowCount() uint32 {
	if r == nil {
		return 0
	}
	return r.rowCount
}

// BlockRows returns the configured number of rows per block.
func (r *ColumnSplitReader) BlockRows() int {
	if r == nil {
		return 0
	}
	return r.blockRows
}

// NumBlocks returns the number of blocks per column.
func (r *ColumnSplitReader) NumBlocks() int {
	if r == nil {
		return 0
	}
	return columnSplitNumBlocks(r.rowCount, r.blockRows)
}

// ColumnCount returns the number of columns in this split asset.
func (r *ColumnSplitReader) ColumnCount() int {
	if r == nil {
		return 0
	}
	return len(r.cols)
}

// ColumnIndex returns the column ordinal for name.
func (r *ColumnSplitReader) ColumnIndex(name string) (int, bool) {
	if r == nil {
		return -1, false
	}
	idx, ok := r.colByName[name]
	return idx, ok
}

// ColumnMeta returns a read-only pointer to column colIdx's footer metadata.
func (r *ColumnSplitReader) ColumnMeta(colIdx int) (*ColumnSplitColumnMeta, bool) {
	if r == nil || colIdx < 0 || colIdx >= len(r.cols) {
		return nil, false
	}
	return &r.cols[colIdx], true
}

// ColumnMetaByName returns a read-only pointer to the named column's footer metadata.
func (r *ColumnSplitReader) ColumnMetaByName(name string) (*ColumnSplitColumnMeta, bool) {
	idx, ok := r.ColumnIndex(name)
	if !ok {
		return nil, false
	}
	return &r.cols[idx], true
}

// DictValues returns the immutable dictionary slice for a ColumnSplitDictString column.
func (r *ColumnSplitReader) DictValues(colName string) ([]string, bool) {
	idx, ok := r.ColumnIndex(colName)
	if !ok || r.cols[idx].Type != ColumnSplitDictString {
		return nil, false
	}
	return r.cols[idx].Dict, true
}

// DictLookup resolves val to its dictionary ID for a ColumnSplitDictString column.
func (r *ColumnSplitReader) DictLookup(colName, val string) (uint32, bool) {
	idx, ok := r.ColumnIndex(colName)
	if !ok || r.cols[idx].Type != ColumnSplitDictString || r.dictIndex[idx] == nil {
		return 0, false
	}
	id, exists := r.dictIndex[idx][val]
	return id, exists
}

// RLERuns returns the immutable footer []TextV3DocRun slice, bucket count, and
// int64 base bucket (non-zero for bucketized Int64 columns) for direct use with
// TextV3Reader.GroupByCountRLE and GroupByCountRLEPair with zero ReadAt calls.
// Callers must not mutate the returned slice.
func (r *ColumnSplitReader) RLERuns(colName string) (runs []TextV3DocRun, numBuckets int, baseBucket int64, ok bool) {
	idx, exists := r.ColumnIndex(colName)
	if !exists || !r.cols[idx].HasRLE {
		return nil, 0, 0, false
	}
	c := &r.cols[idx]
	return c.RLERuns, int(c.NumBuckets), c.BaseBucket, true
}

// PartitionRange returns the footer PartitionRange for value in a
// ColumnSplitDictString column.
func (r *ColumnSplitReader) PartitionRange(colName, value string) (ColumnSplitPartitionRange, bool) {
	idx, ok := r.ColumnIndex(colName)
	if !ok || r.partIndex[idx] == nil {
		return ColumnSplitPartitionRange{}, false
	}
	pr, exists := r.partIndex[idx][value]
	return pr, exists
}

// BuildMonotonicSlices inspects per-block [MinInt64, MaxInt64] zone maps (zero
// ReadAt calls) and returns coalesced half-open [Lo, Hi) docID ranges covering
// all blocks that overlap [minVal, maxVal].
func (r *ColumnSplitReader) BuildMonotonicSlices(colName string, minVal, maxVal int64, hasMin, hasMax bool) ([]ColumnSplitDocRange, error) {
	if r == nil {
		return nil, fmt.Errorf("%w: nil reader", ErrColumnSplitCorrupt)
	}
	return r.BuildMonotonicSlicesInRange(colName, 0, r.rowCount, minVal, maxVal, hasMin, hasMax)
}

// BuildMonotonicSlicesInRange restricts BuildMonotonicSlices to [lo, hi).
func (r *ColumnSplitReader) BuildMonotonicSlicesInRange(colName string, lo, hi uint32, minVal, maxVal int64, hasMin, hasMax bool) ([]ColumnSplitDocRange, error) {
	if r == nil {
		return nil, fmt.Errorf("%w: nil reader", ErrColumnSplitCorrupt)
	}
	idx, ok := r.ColumnIndex(colName)
	if !ok {
		return nil, fmt.Errorf("collections: unknown ColumnSplit column %q", colName)
	}
	c := &r.cols[idx]
	if c.Type != ColumnSplitInt64 {
		return nil, fmt.Errorf("collections: BuildMonotonicSlices requires int64 column, %q is %s", colName, c.Type)
	}
	if hi > r.rowCount {
		hi = r.rowCount
	}
	if lo >= hi || (hasMin && hasMax && minVal > maxVal) {
		return nil, nil
	}
	firstBlock := int(lo) / r.blockRows
	lastBlock := int(hi-1) / r.blockRows
	var out []ColumnSplitDocRange
	for b := firstBlock; b <= lastBlock; b++ {
		bm := c.Blocks[b]
		if hasMin && bm.MaxInt64 < minVal {
			continue
		}
		if hasMax && bm.MinInt64 > maxVal {
			continue
		}
		bLoU := uint64(b) * uint64(r.blockRows)
		bHiU := bLoU + uint64(r.blockRows)
		if bLoU < uint64(lo) {
			bLoU = uint64(lo)
		}
		if bHiU > uint64(hi) {
			bHiU = uint64(hi)
		}
		bLo, bHi := uint32(bLoU), uint32(bHiU)
		if len(out) > 0 && out[len(out)-1].Hi == bLo {
			out[len(out)-1].Hi = bHi
		} else {
			out = append(out, ColumnSplitDocRange{Lo: bLo, Hi: bHi})
		}
	}
	return out, nil
}

// TightenDocRangeInt64 narrows half-open docID range [lo, hi) using only the
// footer's per-block [MinInt64, MaxInt64] zone maps (zero ReadAt calls).
func (r *ColumnSplitReader) TightenDocRangeInt64(colName string, lo, hi uint32, minVal, maxVal int64, hasMin, hasMax bool) (uint32, uint32, bool, error) {
	if r == nil {
		return 0, 0, false, fmt.Errorf("%w: nil reader", ErrColumnSplitCorrupt)
	}
	idx, ok := r.ColumnIndex(colName)
	if !ok {
		return 0, 0, false, fmt.Errorf("collections: unknown ColumnSplit column %q", colName)
	}
	c := &r.cols[idx]
	if c.Type != ColumnSplitInt64 {
		return 0, 0, false, fmt.Errorf("collections: TightenDocRangeInt64 requires int64 column, %q is %s", colName, c.Type)
	}
	if hi > r.rowCount {
		hi = r.rowCount
	}
	if lo >= hi || (hasMin && hasMax && minVal > maxVal) {
		return lo, lo, false, nil
	}
	firstBlock := int(lo) / r.blockRows
	lastBlock := int(hi-1) / r.blockRows

	matchFirst := -1
	for b := firstBlock; b <= lastBlock; b++ {
		bm := c.Blocks[b]
		if hasMin && bm.MaxInt64 < minVal {
			continue
		}
		if hasMax && bm.MinInt64 > maxVal {
			continue
		}
		matchFirst = b
		break
	}
	if matchFirst < 0 {
		return lo, lo, false, nil
	}
	matchLast := matchFirst
	for b := lastBlock; b > matchFirst; b-- {
		bm := c.Blocks[b]
		if hasMin && bm.MaxInt64 < minVal {
			continue
		}
		if hasMax && bm.MinInt64 > maxVal {
			continue
		}
		matchLast = b
		break
	}

	newLoU := uint64(matchFirst) * uint64(r.blockRows)
	if newLoU < uint64(lo) {
		newLoU = uint64(lo)
	}
	newHiU := uint64(matchLast+1) * uint64(r.blockRows)
	if newHiU > uint64(hi) {
		newHiU = uint64(hi)
	}
	newLo, newHi := uint32(newLoU), uint32(newHiU)
	if newLo >= newHi {
		return lo, lo, false, nil
	}
	return newLo, newHi, true, nil
}

// TightenDocRangeUint8 narrows half-open docID range [lo, hi) using only the
// footer's per-block [MinUint8, MaxUint8] zone maps (zero ReadAt calls).
func (r *ColumnSplitReader) TightenDocRangeUint8(colName string, lo, hi uint32, minVal, maxVal uint8, hasMin, hasMax bool) (uint32, uint32, bool, error) {
	if r == nil {
		return 0, 0, false, fmt.Errorf("%w: nil reader", ErrColumnSplitCorrupt)
	}
	idx, ok := r.ColumnIndex(colName)
	if !ok {
		return 0, 0, false, fmt.Errorf("collections: unknown ColumnSplit column %q", colName)
	}
	c := &r.cols[idx]
	if c.Type != ColumnSplitUint8 {
		return 0, 0, false, fmt.Errorf("collections: TightenDocRangeUint8 requires uint8 column, %q is %s", colName, c.Type)
	}
	if hi > r.rowCount {
		hi = r.rowCount
	}
	if lo >= hi || (hasMin && hasMax && minVal > maxVal) {
		return lo, lo, false, nil
	}
	firstBlock := int(lo) / r.blockRows
	lastBlock := int(hi-1) / r.blockRows

	matchFirst := -1
	for b := firstBlock; b <= lastBlock; b++ {
		bm := c.Blocks[b]
		if hasMin && bm.MaxUint8 < minVal {
			continue
		}
		if hasMax && bm.MinUint8 > maxVal {
			continue
		}
		matchFirst = b
		break
	}
	if matchFirst < 0 {
		return lo, lo, false, nil
	}
	matchLast := matchFirst
	for b := lastBlock; b > matchFirst; b-- {
		bm := c.Blocks[b]
		if hasMin && bm.MaxUint8 < minVal {
			continue
		}
		if hasMax && bm.MinUint8 > maxVal {
			continue
		}
		matchLast = b
		break
	}

	newLoU := uint64(matchFirst) * uint64(r.blockRows)
	if newLoU < uint64(lo) {
		newLoU = uint64(lo)
	}
	newHiU := uint64(matchLast+1) * uint64(r.blockRows)
	if newHiU > uint64(hi) {
		newHiU = uint64(hi)
	}
	newLo, newHi := uint32(newLoU), uint32(newHiU)
	if newLo >= newHi {
		return lo, lo, false, nil
	}
	return newLo, newHi, true, nil
}

// TightenDocRangeDict narrows half-open docID range [lo, hi) for exact
// equality on a ColumnSplitDictString column using PartitionRanges (if built)
// and per-block [MinDictID, MaxDictID] zone maps (zero ReadAt calls).
func (r *ColumnSplitReader) TightenDocRangeDict(colName string, lo, hi uint32, dictID uint32) (uint32, uint32, bool, error) {
	if r == nil {
		return 0, 0, false, fmt.Errorf("%w: nil reader", ErrColumnSplitCorrupt)
	}
	idx, ok := r.ColumnIndex(colName)
	if !ok {
		return 0, 0, false, fmt.Errorf("collections: unknown ColumnSplit column %q", colName)
	}
	c := &r.cols[idx]
	if c.Type != ColumnSplitDictString {
		return 0, 0, false, fmt.Errorf("collections: TightenDocRangeDict requires dict_string column, %q is %s", colName, c.Type)
	}
	if hi > r.rowCount {
		hi = r.rowCount
	}
	if lo >= hi || int(dictID) >= len(c.Dict) {
		return lo, lo, false, nil
	}

	if r.partIndex[idx] != nil {
		pr, exists := r.partIndex[idx][c.Dict[dictID]]
		if !exists {
			return lo, lo, false, nil
		}
		if pr.MinDoc > lo {
			lo = pr.MinDoc
		}
		if pr.MaxDoc+1 < hi {
			hi = pr.MaxDoc + 1
		}
		if lo >= hi {
			return lo, lo, false, nil
		}
	}

	firstBlock := int(lo) / r.blockRows
	lastBlock := int(hi-1) / r.blockRows
	matchFirst := -1
	for b := firstBlock; b <= lastBlock; b++ {
		bm := c.Blocks[b]
		if dictID < bm.MinDictID || dictID > bm.MaxDictID {
			continue
		}
		matchFirst = b
		break
	}
	if matchFirst < 0 {
		return lo, lo, false, nil
	}
	matchLast := matchFirst
	for b := lastBlock; b > matchFirst; b-- {
		bm := c.Blocks[b]
		if dictID < bm.MinDictID || dictID > bm.MaxDictID {
			continue
		}
		matchLast = b
		break
	}

	newLoU := uint64(matchFirst) * uint64(r.blockRows)
	if newLoU < uint64(lo) {
		newLoU = uint64(lo)
	}
	newHiU := uint64(matchLast+1) * uint64(r.blockRows)
	if newHiU > uint64(hi) {
		newHiU = uint64(hi)
	}
	newLo, newHi := uint32(newLoU), uint32(newHiU)
	if newLo >= newHi {
		return lo, lo, false, nil
	}
	return newLo, newHi, true, nil
}

// NewSession allocates a reusable per-query ColumnSplitSession with an
// independent decoded-block cache. Sessions are not safe for concurrent use by
// multiple goroutines; create one session per query goroutine (sharing the same
// immutable *ColumnSplitReader).
func (r *ColumnSplitReader) NewSession() *ColumnSplitSession {
	if r == nil {
		return nil
	}
	numCols := len(r.cols)
	numBlocks := r.NumBlocks()
	s := &ColumnSplitSession{
		r:       r,
		i64Cols: make([][][]int64, numCols),
		u8Cols:  make([][][]uint8, numCols),
		u32Cols: make([][][]uint32, numCols),
		binCols: make([][]*columnSplitBytesBlock, numCols),
		mapCols: make([][][]map[string]string, numCols),
	}
	for ci := range r.cols {
		switch r.cols[ci].Type {
		case ColumnSplitInt64:
			s.i64Cols[ci] = make([][]int64, numBlocks)
		case ColumnSplitUint8:
			s.u8Cols[ci] = make([][]uint8, numBlocks)
		case ColumnSplitDictString:
			s.u32Cols[ci] = make([][]uint32, numBlocks)
		case ColumnSplitString, ColumnSplitBytes:
			s.binCols[ci] = make([]*columnSplitBytesBlock, numBlocks)
		case ColumnSplitStringMap:
			s.mapCols[ci] = make([][]map[string]string, numBlocks)
		}
	}
	return s
}

type columnSplitBytesBlock struct {
	data    []byte
	strData string
	offsets []uint32
}

// ColumnSplitSession provides per-query decoded block caching, coalesced
// parallel block prefetch, and zero-allocation typed point getters over an
// immutable ColumnSplitReader.
type ColumnSplitSession struct {
	r       *ColumnSplitReader
	i64Cols [][][]int64
	u8Cols  [][][]uint8
	u32Cols [][][]uint32
	binCols [][]*columnSplitBytesBlock
	mapCols [][][]map[string]string

	rawScratch []byte
}

// Reader returns the underlying *ColumnSplitReader.
func (s *ColumnSplitSession) Reader() *ColumnSplitReader {
	if s == nil {
		return nil
	}
	return s.r
}

// Reset clears cached decoded blocks while retaining outer column tables for
// reuse across queries.
func (s *ColumnSplitSession) Reset() {
	if s == nil {
		return
	}
	for ci := range s.i64Cols {
		clear(s.i64Cols[ci])
	}
	for ci := range s.u8Cols {
		clear(s.u8Cols[ci])
	}
	for ci := range s.u32Cols {
		clear(s.u32Cols[ci])
	}
	for ci := range s.binCols {
		clear(s.binCols[ci])
	}
	for ci := range s.mapCols {
		clear(s.mapCols[ci])
	}
}

// RLERuns delegates to the underlying reader's RLERuns.
func (s *ColumnSplitSession) RLERuns(colName string) ([]TextV3DocRun, int, int64, bool) {
	if s == nil || s.r == nil {
		return nil, 0, 0, false
	}
	return s.r.RLERuns(colName)
}

// BuildMonotonicSlices delegates to the underlying reader.
func (s *ColumnSplitSession) BuildMonotonicSlices(colName string, minVal, maxVal int64, hasMin, hasMax bool) ([]ColumnSplitDocRange, error) {
	if s == nil || s.r == nil {
		return nil, fmt.Errorf("%w: nil session", ErrColumnSplitCorrupt)
	}
	return s.r.BuildMonotonicSlices(colName, minVal, maxVal, hasMin, hasMax)
}

// TightenDocRangeInt64 delegates to the underlying reader.
func (s *ColumnSplitSession) TightenDocRangeInt64(colName string, lo, hi uint32, minVal, maxVal int64, hasMin, hasMax bool) (uint32, uint32, bool, error) {
	if s == nil || s.r == nil {
		return 0, 0, false, fmt.Errorf("%w: nil session", ErrColumnSplitCorrupt)
	}
	return s.r.TightenDocRangeInt64(colName, lo, hi, minVal, maxVal, hasMin, hasMax)
}

// TightenDocRangeUint8 delegates to the underlying reader.
func (s *ColumnSplitSession) TightenDocRangeUint8(colName string, lo, hi uint32, minVal, maxVal uint8, hasMin, hasMax bool) (uint32, uint32, bool, error) {
	if s == nil || s.r == nil {
		return 0, 0, false, fmt.Errorf("%w: nil session", ErrColumnSplitCorrupt)
	}
	return s.r.TightenDocRangeUint8(colName, lo, hi, minVal, maxVal, hasMin, hasMax)
}

// TightenDocRangeDict delegates to the underlying reader.
func (s *ColumnSplitSession) TightenDocRangeDict(colName string, lo, hi uint32, dictID uint32) (uint32, uint32, bool, error) {
	if s == nil || s.r == nil {
		return 0, 0, false, fmt.Errorf("%w: nil session", ErrColumnSplitCorrupt)
	}
	return s.r.TightenDocRangeDict(colName, lo, hi, dictID)
}

func (s *ColumnSplitSession) isBlockCached(colIdx, blockIdx int) bool {
	switch s.r.cols[colIdx].Type {
	case ColumnSplitInt64:
		return s.i64Cols[colIdx][blockIdx] != nil
	case ColumnSplitUint8:
		return s.u8Cols[colIdx][blockIdx] != nil
	case ColumnSplitDictString:
		return s.u32Cols[colIdx][blockIdx] != nil
	case ColumnSplitString, ColumnSplitBytes:
		return s.binCols[colIdx][blockIdx] != nil
	case ColumnSplitStringMap:
		return s.mapCols[colIdx][blockIdx] != nil
	default:
		return false
	}
}

func (r *ColumnSplitReader) blockRowCount(blockIdx int) int {
	start := blockIdx * r.blockRows
	rem := int(r.rowCount) - start
	if rem > r.blockRows {
		return r.blockRows
	}
	return rem
}

type columnSplitBlockRef struct {
	colIdx   int
	blockIdx int
	offset   uint64
	length   uint32
}

// PrefetchColumnBlocks coalesces and fetches the requested uncached blocks of
// colName in parallel, decoding them into this session's block cache.
func (s *ColumnSplitSession) PrefetchColumnBlocks(colName string, blockIndices []int) error {
	if s == nil || s.r == nil {
		return fmt.Errorf("%w: nil session", ErrColumnSplitCorrupt)
	}
	if len(blockIndices) == 0 {
		return nil
	}
	colIdx, ok := s.r.ColumnIndex(colName)
	if !ok {
		return fmt.Errorf("collections: unknown ColumnSplit column %q", colName)
	}
	return s.prefetchBlockRefs(colIdx, blockIndices)
}

// PrefetchDocIDs coalesces and fetches all uncached blocks needed to read
// docIDs across all specified colNames in a single parallel batch.
func (s *ColumnSplitSession) PrefetchDocIDs(colNames []string, docIDs []uint32) error {
	if s == nil || s.r == nil {
		return fmt.Errorf("%w: nil session", ErrColumnSplitCorrupt)
	}
	if len(colNames) == 0 || len(docIDs) == 0 {
		return nil
	}
	colIndices := make([]int, len(colNames))
	for i, name := range colNames {
		idx, ok := s.r.ColumnIndex(name)
		if !ok {
			return fmt.Errorf("collections: unknown ColumnSplit column %q", name)
		}
		colIndices[i] = idx
	}

	numBlocks := s.r.NumBlocks()
	blockSet := make([]int, 0, min(len(docIDs), numBlocks))
	seenBlock := make(map[int]struct{}, min(len(docIDs), numBlocks))
	for _, docID := range docIDs {
		if docID >= s.r.rowCount {
			return fmt.Errorf("collections: docID %d out of range [0, %d)", docID, s.r.rowCount)
		}
		b := int(docID) / s.r.blockRows
		if _, exists := seenBlock[b]; !exists {
			seenBlock[b] = struct{}{}
			blockSet = append(blockSet, b)
		}
	}

	refs := make([]columnSplitBlockRef, 0, len(colIndices)*len(blockSet))
	for _, ci := range colIndices {
		c := &s.r.cols[ci]
		for _, b := range blockSet {
			if s.isBlockCached(ci, b) {
				continue
			}
			bm := c.Blocks[b]
			refs = append(refs, columnSplitBlockRef{
				colIdx:   ci,
				blockIdx: b,
				offset:   bm.Offset,
				length:   bm.Length,
			})
		}
	}
	return s.fetchAndDecodeRefs(refs)
}

func (s *ColumnSplitSession) prefetchBlockRefs(colIdx int, blockIndices []int) error {
	c := &s.r.cols[colIdx]
	numBlocks := len(c.Blocks)
	refs := make([]columnSplitBlockRef, 0, len(blockIndices))
	for _, b := range blockIndices {
		if b < 0 || b >= numBlocks {
			return fmt.Errorf("collections: column %q block index %d out of range [0, %d)", c.Name, b, numBlocks)
		}
		if s.isBlockCached(colIdx, b) {
			continue
		}
		bm := c.Blocks[b]
		refs = append(refs, columnSplitBlockRef{
			colIdx:   colIdx,
			blockIdx: b,
			offset:   bm.Offset,
			length:   bm.Length,
		})
	}
	return s.fetchAndDecodeRefs(refs)
}

type decodedColumnSplitBlock struct {
	ref  columnSplitBlockRef
	i64  []int64
	u8   []uint8
	u32  []uint32
	bin  *columnSplitBytesBlock
	maps []map[string]string
}

func (s *ColumnSplitSession) fetchAndDecodeRefs(refs []columnSplitBlockRef) error {
	if len(refs) == 0 {
		return nil
	}
	// Sort by file offset and deduplicate identical (colIdx, blockIdx) entries.
	slices.SortFunc(refs, func(a, b columnSplitBlockRef) int {
		if c := cmp.Compare(a.offset, b.offset); c != 0 {
			return c
		}
		if c := cmp.Compare(a.colIdx, b.colIdx); c != 0 {
			return c
		}
		return cmp.Compare(a.blockIdx, b.blockIdx)
	})
	dedup := refs[:0]
	for i := range refs {
		if i > 0 && refs[i].colIdx == refs[i-1].colIdx && refs[i].blockIdx == refs[i-1].blockIdx {
			continue
		}
		dedup = append(dedup, refs[i])
	}
	refs = dedup

	type batchGroup struct {
		off      uint64
		end      uint64
		startIdx int
		endIdx   int
	}
	groups := make([]batchGroup, 0, len(refs))
	for gStart := 0; gStart < len(refs); {
		groupOff := refs[gStart].offset
		groupEnd := groupOff + uint64(refs[gStart].length)
		gEnd := gStart + 1
		for gEnd < len(refs) {
			nextOff := refs[gEnd].offset
			nextEnd := nextOff + uint64(refs[gEnd].length)
			if nextOff > groupEnd && nextOff-groupEnd > columnSplitBatchMaxGap {
				break
			}
			candEnd := groupEnd
			if nextEnd > candEnd {
				candEnd = nextEnd
			}
			if candEnd-groupOff > columnSplitBatchMaxChunk {
				break
			}
			groupEnd = candEnd
			gEnd++
		}
		groups = append(groups, batchGroup{
			off:      groupOff,
			end:      groupEnd,
			startIdx: gStart,
			endIdx:   gEnd,
		})
		gStart = gEnd
	}

	decoded := make([]decodedColumnSplitBlock, len(refs))
	groupErrs := make([]error, len(groups))

	runParallelColumnSplit(len(groups), columnSplitMaxParallelReads, func(g int) {
		grp := groups[g]
		spanLen := grp.end - grp.off
		if spanLen > columnSplitMaxEncodedBlockBytes {
			groupErrs[g] = fmt.Errorf("%w: coalesced column block span %d exceeds cap %d", ErrColumnSplitCorrupt, spanLen, columnSplitMaxEncodedBlockBytes)
			return
		}
		buf := make([]byte, spanLen)
		if err := readFullAt(s.r.ra, buf, int64(grp.off)); err != nil {
			groupErrs[g] = fmt.Errorf("%w: read coalesced column blocks: %v", ErrColumnSplitCorrupt, err)
			return
		}
		var rawBuf []byte
		for i := grp.startIdx; i < grp.endIdx; i++ {
			ref := refs[i]
			relOff := ref.offset - grp.off
			payload := buf[relOff : relOff+uint64(ref.length)]
			blk, nextRaw, err := s.r.decodeBlockPayload(ref.colIdx, ref.blockIdx, payload, rawBuf)
			rawBuf = nextRaw
			if err != nil {
				groupErrs[g] = err
				return
			}
			blk.ref = ref
			decoded[i] = blk
		}
	})

	for _, err := range groupErrs {
		if err != nil {
			return err
		}
	}

	for i := range decoded {
		d := &decoded[i]
		ci, bi := d.ref.colIdx, d.ref.blockIdx
		switch s.r.cols[ci].Type {
		case ColumnSplitInt64:
			s.i64Cols[ci][bi] = d.i64
		case ColumnSplitUint8:
			s.u8Cols[ci][bi] = d.u8
		case ColumnSplitDictString:
			s.u32Cols[ci][bi] = d.u32
		case ColumnSplitString, ColumnSplitBytes:
			s.binCols[ci][bi] = d.bin
		case ColumnSplitStringMap:
			s.mapCols[ci][bi] = d.maps
		}
	}
	return nil
}

func (s *ColumnSplitSession) loadSingleBlock(colIdx, blockIdx int) error {
	c := &s.r.cols[colIdx]
	bm := c.Blocks[blockIdx]
	if uint64(bm.Length) > columnSplitMaxEncodedBlockBytes {
		return fmt.Errorf("%w: column %q block %d encoded length %d exceeds cap %d", ErrColumnSplitCorrupt, c.Name, blockIdx, bm.Length, columnSplitMaxEncodedBlockBytes)
	}
	payload := make([]byte, bm.Length)
	if err := readFullAt(s.r.ra, payload, int64(bm.Offset)); err != nil {
		return fmt.Errorf("%w: read column %q block %d: %v", ErrColumnSplitCorrupt, c.Name, blockIdx, err)
	}
	d, nextRaw, err := s.r.decodeBlockPayload(colIdx, blockIdx, payload, s.rawScratch)
	s.rawScratch = nextRaw
	if err != nil {
		return err
	}
	switch c.Type {
	case ColumnSplitInt64:
		s.i64Cols[colIdx][blockIdx] = d.i64
	case ColumnSplitUint8:
		s.u8Cols[colIdx][blockIdx] = d.u8
	case ColumnSplitDictString:
		s.u32Cols[colIdx][blockIdx] = d.u32
	case ColumnSplitString, ColumnSplitBytes:
		s.binCols[colIdx][blockIdx] = d.bin
	case ColumnSplitStringMap:
		s.mapCols[colIdx][blockIdx] = d.maps
	}
	return nil
}

func (r *ColumnSplitReader) decodeBlockPayload(colIdx, blockIdx int, payload, rawScratch []byte) (decodedColumnSplitBlock, []byte, error) {
	var out decodedColumnSplitBlock
	c := &r.cols[colIdx]
	bm := c.Blocks[blockIdx]
	rowsInBlock := r.blockRowCount(blockIdx)

	if got := crc.ChecksumCastagnoli(payload); got != bm.CRC32C {
		return out, rawScratch, fmt.Errorf("%w: column %q block %d CRC32C mismatch (got 0x%08x want 0x%08x)", ErrColumnSplitCorrupt, c.Name, blockIdx, got, bm.CRC32C)
	}

	raw, err := DecodeAutoBlock(rawScratch[:0], bm.Codec, int(bm.RawLen), payload, DefaultAutoCodecMaxDecodeBytes)
	if err != nil {
		return out, rawScratch, fmt.Errorf("%w: decode column %q block %d: %v", ErrColumnSplitCorrupt, c.Name, blockIdx, err)
	}
	rawScratch = raw

	switch c.Type {
	case ColumnSplitInt64:
		vals := make([]int64, rowsInBlock)
		off := 0
		if rowsInBlock > 0 {
			u, n := binary.Uvarint(raw[off:])
			if n <= 0 {
				return out, rawScratch, fmt.Errorf("%w: column %q block %d truncated int64[0]", ErrColumnSplitCorrupt, c.Name, blockIdx)
			}
			off += n
			cur := zigzagDecode64(u)
			vals[0] = cur
			for j := 1; j < rowsInBlock; j++ {
				u, n := binary.Uvarint(raw[off:])
				if n <= 0 {
					return out, rawScratch, fmt.Errorf("%w: column %q block %d truncated int64[%d]", ErrColumnSplitCorrupt, c.Name, blockIdx, j)
				}
				off += n
				delta := zigzagDecode64(u)
				cur = int64(uint64(cur) + uint64(delta))
				vals[j] = cur
			}
		}
		if off != len(raw) {
			return out, rawScratch, fmt.Errorf("%w: column %q block %d has %d trailing bytes", ErrColumnSplitCorrupt, c.Name, blockIdx, len(raw)-off)
		}
		out.i64 = vals

	case ColumnSplitUint8:
		if len(raw) != rowsInBlock {
			return out, rawScratch, fmt.Errorf("%w: column %q block %d uint8 len %d != %d", ErrColumnSplitCorrupt, c.Name, blockIdx, len(raw), rowsInBlock)
		}
		vals := make([]uint8, rowsInBlock)
		copy(vals, raw)
		out.u8 = vals

	case ColumnSplitDictString:
		wantLen := rowsInBlock * int(c.DictIDWidth)
		if len(raw) != wantLen {
			return out, rawScratch, fmt.Errorf("%w: column %q block %d dict len %d != %d", ErrColumnSplitCorrupt, c.Name, blockIdx, len(raw), wantLen)
		}
		vals := make([]uint32, rowsInBlock)
		dictLen := uint32(len(c.Dict))
		switch c.DictIDWidth {
		case 1:
			for j, b := range raw {
				id := uint32(b)
				if id >= dictLen {
					return out, rawScratch, fmt.Errorf("%w: column %q block %d dict id %d >= %d", ErrColumnSplitCorrupt, c.Name, blockIdx, id, dictLen)
				}
				vals[j] = id
			}
		case 2:
			for j := 0; j < rowsInBlock; j++ {
				id := uint32(binary.LittleEndian.Uint16(raw[j*2:]))
				if id >= dictLen {
					return out, rawScratch, fmt.Errorf("%w: column %q block %d dict id %d >= %d", ErrColumnSplitCorrupt, c.Name, blockIdx, id, dictLen)
				}
				vals[j] = id
			}
		case 4:
			for j := 0; j < rowsInBlock; j++ {
				id := binary.LittleEndian.Uint32(raw[j*4:])
				if id >= dictLen {
					return out, rawScratch, fmt.Errorf("%w: column %q block %d dict id %d >= %d", ErrColumnSplitCorrupt, c.Name, blockIdx, id, dictLen)
				}
				vals[j] = id
			}
		default:
			return out, rawScratch, fmt.Errorf("%w: column %q unsupported dict width %d", ErrColumnSplitCorrupt, c.Name, c.DictIDWidth)
		}
		out.u32 = vals

	case ColumnSplitString, ColumnSplitBytes:
		if len(raw) < 1 {
			return out, rawScratch, fmt.Errorf("%w: column %q block %d empty string/bytes payload", ErrColumnSplitCorrupt, c.Name, blockIdx)
		}
		encMode := raw[0]
		off := 1
		offsets := make([]uint32, rowsInBlock+1)
		switch encMode {
		case colSplitStrEncPlain:
			// Pre-size output buffer to remaining bytes (upper bound) to avoid repeated growth.
			data := make([]byte, 0, len(raw)-1)
			for j := 0; j < rowsInBlock; j++ {
				ln, n := binary.Uvarint(raw[off:])
				if n <= 0 || ln > uint64(len(raw)-off-n) {
					return out, rawScratch, fmt.Errorf("%w: column %q block %d truncated entry %d", ErrColumnSplitCorrupt, c.Name, blockIdx, j)
				}
				off += n
				data = append(data, raw[off:off+int(ln)]...)
				off += int(ln)
				offsets[j+1] = uint32(len(data))
			}
			if off != len(raw) {
				return out, rawScratch, fmt.Errorf("%w: column %q block %d has %d trailing bytes", ErrColumnSplitCorrupt, c.Name, blockIdx, len(raw)-off)
			}
			blk := &columnSplitBytesBlock{
				data:    data,
				offsets: offsets,
			}
			if c.Type == ColumnSplitString {
				blk.strData = string(data)
			}
			out.bin = blk

		case colSplitStrEncLowerHexNibble:
			data := make([]byte, 0, (len(raw)-1)*2)
			for j := 0; j < rowsInBlock; j++ {
				packedLen, n := binary.Uvarint(raw[off:])
				if n <= 0 || packedLen > uint64(len(raw)-off-n) {
					return out, rawScratch, fmt.Errorf("%w: column %q block %d truncated hex entry %d", ErrColumnSplitCorrupt, c.Name, blockIdx, j)
				}
				off += n
				packed := raw[off : off+int(packedLen)]
				off += int(packedLen)
				for _, b := range packed {
					data = append(data, lowerHexDigits[b>>4], lowerHexDigits[b&0x0F])
				}
				offsets[j+1] = uint32(len(data))
			}
			if off != len(raw) {
				return out, rawScratch, fmt.Errorf("%w: column %q block %d has %d trailing bytes", ErrColumnSplitCorrupt, c.Name, blockIdx, len(raw)-off)
			}
			blk := &columnSplitBytesBlock{
				data:    data,
				offsets: offsets,
			}
			if c.Type == ColumnSplitString {
				blk.strData = string(data)
			}
			out.bin = blk

		default:
			return out, rawScratch, fmt.Errorf("%w: column %q block %d unknown string encoding mode %d", ErrColumnSplitCorrupt, c.Name, blockIdx, encMode)
		}

	case ColumnSplitStringMap:
		off := 0
		numKeysU, n := binary.Uvarint(raw[off:])
		if n <= 0 || numKeysU > uint64(len(raw)-off-n) {
			return out, rawScratch, fmt.Errorf("%w: column %q block %d invalid map key count", ErrColumnSplitCorrupt, c.Name, blockIdx)
		}
		off += n
		keys := make([]string, int(numKeysU))
		for k := 0; k < int(numKeysU); k++ {
			kLen, kn := binary.Uvarint(raw[off:])
			if kn <= 0 || kLen > uint64(len(raw)-off-kn) {
				return out, rawScratch, fmt.Errorf("%w: column %q block %d truncated map key %d", ErrColumnSplitCorrupt, c.Name, blockIdx, k)
			}
			off += kn
			keys[k] = string(raw[off : off+int(kLen)])
			off += int(kLen)
		}
		mapsOut := make([]map[string]string, rowsInBlock)
		for j := 0; j < rowsInBlock; j++ {
			entryCount, en := binary.Uvarint(raw[off:])
			if en <= 0 || entryCount > uint64(len(raw)-off-en) {
				return out, rawScratch, fmt.Errorf("%w: column %q block %d truncated map row %d", ErrColumnSplitCorrupt, c.Name, blockIdx, j)
			}
			off += en
			if entryCount == 0 {
				continue
			}
			m := make(map[string]string, int(entryCount))
			for e := 0; e < int(entryCount); e++ {
				keyID, kn := binary.Uvarint(raw[off:])
				if kn <= 0 || keyID >= numKeysU {
					return out, rawScratch, fmt.Errorf("%w: column %q block %d invalid map keyID %d", ErrColumnSplitCorrupt, c.Name, blockIdx, keyID)
				}
				off += kn
				vLen, vn := binary.Uvarint(raw[off:])
				if vn <= 0 || vLen > uint64(len(raw)-off-vn) {
					return out, rawScratch, fmt.Errorf("%w: column %q block %d truncated map value", ErrColumnSplitCorrupt, c.Name, blockIdx)
				}
				off += vn
				m[keys[keyID]] = string(raw[off : off+int(vLen)])
				off += int(vLen)
			}
			mapsOut[j] = m
		}
		if off != len(raw) {
			return out, rawScratch, fmt.Errorf("%w: column %q block %d has %d trailing bytes", ErrColumnSplitCorrupt, c.Name, blockIdx, len(raw)-off)
		}
		out.maps = mapsOut
	}

	return out, rawScratch, nil
}

// Int64Block returns the decoded []int64 slice for block blockIdx of colIdx.
func (s *ColumnSplitSession) Int64Block(colIdx, blockIdx int) ([]int64, error) {
	if s == nil || s.r == nil {
		return nil, fmt.Errorf("%w: nil session", ErrColumnSplitCorrupt)
	}
	if colIdx < 0 || colIdx >= len(s.r.cols) || s.r.cols[colIdx].Type != ColumnSplitInt64 {
		return nil, fmt.Errorf("collections: column index %d is not int64", colIdx)
	}
	if blockIdx < 0 || blockIdx >= len(s.i64Cols[colIdx]) {
		return nil, fmt.Errorf("collections: block index %d out of range", blockIdx)
	}
	if blk := s.i64Cols[colIdx][blockIdx]; blk != nil {
		return blk, nil
	}
	if err := s.loadSingleBlock(colIdx, blockIdx); err != nil {
		return nil, err
	}
	return s.i64Cols[colIdx][blockIdx], nil
}

// Uint8Block returns the decoded []uint8 slice for block blockIdx of colIdx.
func (s *ColumnSplitSession) Uint8Block(colIdx, blockIdx int) ([]uint8, error) {
	if s == nil || s.r == nil {
		return nil, fmt.Errorf("%w: nil session", ErrColumnSplitCorrupt)
	}
	if colIdx < 0 || colIdx >= len(s.r.cols) || s.r.cols[colIdx].Type != ColumnSplitUint8 {
		return nil, fmt.Errorf("collections: column index %d is not uint8", colIdx)
	}
	if blockIdx < 0 || blockIdx >= len(s.u8Cols[colIdx]) {
		return nil, fmt.Errorf("collections: block index %d out of range", blockIdx)
	}
	if blk := s.u8Cols[colIdx][blockIdx]; blk != nil {
		return blk, nil
	}
	if err := s.loadSingleBlock(colIdx, blockIdx); err != nil {
		return nil, err
	}
	return s.u8Cols[colIdx][blockIdx], nil
}

// DictIDBlock returns the decoded []uint32 dictionary-ID slice for block
// blockIdx of colIdx.
func (s *ColumnSplitSession) DictIDBlock(colIdx, blockIdx int) ([]uint32, error) {
	if s == nil || s.r == nil {
		return nil, fmt.Errorf("%w: nil session", ErrColumnSplitCorrupt)
	}
	if colIdx < 0 || colIdx >= len(s.r.cols) || s.r.cols[colIdx].Type != ColumnSplitDictString {
		return nil, fmt.Errorf("collections: column index %d is not dict_string", colIdx)
	}
	if blockIdx < 0 || blockIdx >= len(s.u32Cols[colIdx]) {
		return nil, fmt.Errorf("collections: block index %d out of range", blockIdx)
	}
	if blk := s.u32Cols[colIdx][blockIdx]; blk != nil {
		return blk, nil
	}
	if err := s.loadSingleBlock(colIdx, blockIdx); err != nil {
		return nil, err
	}
	return s.u32Cols[colIdx][blockIdx], nil
}

// Int64At returns the int64 value at (colIdx, docID) with zero allocations once
// the block is cached.
func (s *ColumnSplitSession) Int64At(colIdx int, docID uint32) (int64, error) {
	if s == nil || s.r == nil {
		return 0, fmt.Errorf("%w: nil session", ErrColumnSplitCorrupt)
	}
	if docID >= s.r.rowCount {
		return 0, fmt.Errorf("collections: docID %d out of range [0, %d)", docID, s.r.rowCount)
	}
	blockIdx := int(docID) / s.r.blockRows
	rowInBlock := int(docID) % s.r.blockRows
	blk, err := s.Int64Block(colIdx, blockIdx)
	if err != nil {
		return 0, err
	}
	return blk[rowInBlock], nil
}

// Int64 returns the int64 value for colName at docID.
func (s *ColumnSplitSession) Int64(colName string, docID uint32) (int64, error) {
	if s == nil || s.r == nil {
		return 0, fmt.Errorf("%w: nil session", ErrColumnSplitCorrupt)
	}
	idx, ok := s.r.ColumnIndex(colName)
	if !ok {
		return 0, fmt.Errorf("collections: unknown ColumnSplit column %q", colName)
	}
	return s.Int64At(idx, docID)
}

// Uint8At returns the uint8 value at (colIdx, docID) with zero allocations once
// the block is cached.
func (s *ColumnSplitSession) Uint8At(colIdx int, docID uint32) (uint8, error) {
	if s == nil || s.r == nil {
		return 0, fmt.Errorf("%w: nil session", ErrColumnSplitCorrupt)
	}
	if docID >= s.r.rowCount {
		return 0, fmt.Errorf("collections: docID %d out of range [0, %d)", docID, s.r.rowCount)
	}
	blockIdx := int(docID) / s.r.blockRows
	rowInBlock := int(docID) % s.r.blockRows
	blk, err := s.Uint8Block(colIdx, blockIdx)
	if err != nil {
		return 0, err
	}
	return blk[rowInBlock], nil
}

// Uint8 returns the uint8 value for colName at docID.
func (s *ColumnSplitSession) Uint8(colName string, docID uint32) (uint8, error) {
	if s == nil || s.r == nil {
		return 0, fmt.Errorf("%w: nil session", ErrColumnSplitCorrupt)
	}
	idx, ok := s.r.ColumnIndex(colName)
	if !ok {
		return 0, fmt.Errorf("collections: unknown ColumnSplit column %q", colName)
	}
	return s.Uint8At(idx, docID)
}

// DictIDAt returns the dictionary ID at (colIdx, docID) with zero allocations
// once the block is cached.
func (s *ColumnSplitSession) DictIDAt(colIdx int, docID uint32) (uint32, error) {
	if s == nil || s.r == nil {
		return 0, fmt.Errorf("%w: nil session", ErrColumnSplitCorrupt)
	}
	if docID >= s.r.rowCount {
		return 0, fmt.Errorf("collections: docID %d out of range [0, %d)", docID, s.r.rowCount)
	}
	blockIdx := int(docID) / s.r.blockRows
	rowInBlock := int(docID) % s.r.blockRows
	blk, err := s.DictIDBlock(colIdx, blockIdx)
	if err != nil {
		return 0, err
	}
	return blk[rowInBlock], nil
}

// DictID returns the dictionary ID for colName at docID.
func (s *ColumnSplitSession) DictID(colName string, docID uint32) (uint32, error) {
	if s == nil || s.r == nil {
		return 0, fmt.Errorf("%w: nil session", ErrColumnSplitCorrupt)
	}
	idx, ok := s.r.ColumnIndex(colName)
	if !ok {
		return 0, fmt.Errorf("collections: unknown ColumnSplit column %q", colName)
	}
	return s.DictIDAt(idx, docID)
}

// StringAt returns the string value at (colIdx, docID) for either
// ColumnSplitString or ColumnSplitDictString with zero allocations once the
// block is cached.
func (s *ColumnSplitSession) StringAt(colIdx int, docID uint32) (string, error) {
	if s == nil || s.r == nil {
		return "", fmt.Errorf("%w: nil session", ErrColumnSplitCorrupt)
	}
	if colIdx < 0 || colIdx >= len(s.r.cols) {
		return "", fmt.Errorf("collections: column index %d out of range", colIdx)
	}
	if docID >= s.r.rowCount {
		return "", fmt.Errorf("collections: docID %d out of range [0, %d)", docID, s.r.rowCount)
	}
	c := &s.r.cols[colIdx]
	switch c.Type {
	case ColumnSplitDictString:
		id, err := s.DictIDAt(colIdx, docID)
		if err != nil {
			return "", err
		}
		return c.Dict[id], nil
	case ColumnSplitString:
		blockIdx := int(docID) / s.r.blockRows
		rowInBlock := int(docID) % s.r.blockRows
		blk := s.binCols[colIdx][blockIdx]
		if blk == nil {
			if err := s.loadSingleBlock(colIdx, blockIdx); err != nil {
				return "", err
			}
			blk = s.binCols[colIdx][blockIdx]
		}
		return blk.strData[blk.offsets[rowInBlock]:blk.offsets[rowInBlock+1]], nil
	default:
		return "", fmt.Errorf("collections: column %q has type %s, expected string or dict_string", c.Name, c.Type)
	}
}

// String returns the string value for colName at docID (works for both
// ColumnSplitString and ColumnSplitDictString).
func (s *ColumnSplitSession) String(colName string, docID uint32) (string, error) {
	if s == nil || s.r == nil {
		return "", fmt.Errorf("%w: nil session", ErrColumnSplitCorrupt)
	}
	idx, ok := s.r.ColumnIndex(colName)
	if !ok {
		return "", fmt.Errorf("collections: unknown ColumnSplit column %q", colName)
	}
	return s.StringAt(idx, docID)
}

// BytesAt returns the byte slice at (colIdx, docID) for ColumnSplitBytes or
// ColumnSplitString with zero allocations once the block is cached. Callers
// must treat the returned slice as read-only.
func (s *ColumnSplitSession) BytesAt(colIdx int, docID uint32) ([]byte, error) {
	if s == nil || s.r == nil {
		return nil, fmt.Errorf("%w: nil session", ErrColumnSplitCorrupt)
	}
	if colIdx < 0 || colIdx >= len(s.r.cols) {
		return nil, fmt.Errorf("collections: column index %d out of range", colIdx)
	}
	if docID >= s.r.rowCount {
		return nil, fmt.Errorf("collections: docID %d out of range [0, %d)", docID, s.r.rowCount)
	}
	c := &s.r.cols[colIdx]
	if c.Type != ColumnSplitBytes && c.Type != ColumnSplitString {
		return nil, fmt.Errorf("collections: column %q has type %s, expected bytes or string", c.Name, c.Type)
	}
	blockIdx := int(docID) / s.r.blockRows
	rowInBlock := int(docID) % s.r.blockRows
	blk := s.binCols[colIdx][blockIdx]
	if blk == nil {
		if err := s.loadSingleBlock(colIdx, blockIdx); err != nil {
			return nil, err
		}
		blk = s.binCols[colIdx][blockIdx]
	}
	return blk.data[blk.offsets[rowInBlock]:blk.offsets[rowInBlock+1]], nil
}

// Bytes returns the byte slice for colName at docID.
func (s *ColumnSplitSession) Bytes(colName string, docID uint32) ([]byte, error) {
	if s == nil || s.r == nil {
		return nil, fmt.Errorf("%w: nil session", ErrColumnSplitCorrupt)
	}
	idx, ok := s.r.ColumnIndex(colName)
	if !ok {
		return nil, fmt.Errorf("collections: unknown ColumnSplit column %q", colName)
	}
	return s.BytesAt(idx, docID)
}

// StringMapAt returns the map[string]string value at (colIdx, docID) with zero
// allocations once the block is cached. Callers must treat the returned map as
// read-only.
func (s *ColumnSplitSession) StringMapAt(colIdx int, docID uint32) (map[string]string, error) {
	if s == nil || s.r == nil {
		return nil, fmt.Errorf("%w: nil session", ErrColumnSplitCorrupt)
	}
	if colIdx < 0 || colIdx >= len(s.r.cols) || s.r.cols[colIdx].Type != ColumnSplitStringMap {
		return nil, fmt.Errorf("collections: column index %d is not string_map", colIdx)
	}
	if docID >= s.r.rowCount {
		return nil, fmt.Errorf("collections: docID %d out of range [0, %d)", docID, s.r.rowCount)
	}
	blockIdx := int(docID) / s.r.blockRows
	rowInBlock := int(docID) % s.r.blockRows
	blk := s.mapCols[colIdx][blockIdx]
	if blk == nil {
		if err := s.loadSingleBlock(colIdx, blockIdx); err != nil {
			return nil, err
		}
		blk = s.mapCols[colIdx][blockIdx]
	}
	return blk[rowInBlock], nil
}

// StringMap returns the map[string]string value for colName at docID.
func (s *ColumnSplitSession) StringMap(colName string, docID uint32) (map[string]string, error) {
	if s == nil || s.r == nil {
		return nil, fmt.Errorf("%w: nil session", ErrColumnSplitCorrupt)
	}
	idx, ok := s.r.ColumnIndex(colName)
	if !ok {
		return nil, fmt.Errorf("collections: unknown ColumnSplit column %q", colName)
	}
	return s.StringMapAt(idx, docID)
}

// --- Internal helpers ---

func encodeColumnSplitAutoBlock(dst, raw []byte, opts AutoCodecOptions) (AutoBlockCodec, []byte, error) {
	if len(raw) > DefaultAutoCodecMaxDecodeBytes {
		return AutoBlockCodecRaw, nil, fmt.Errorf("collections: block raw size %d exceeds decode cap %d", len(raw), DefaultAutoCodecMaxDecodeBytes)
	}
	codec, encoded, err := EncodeAutoBlock(dst, raw, opts)
	if err != nil {
		return AutoBlockCodecRaw, nil, err
	}
	if uint64(len(encoded)) > columnSplitMaxEncodedBlockBytes {
		return AutoBlockCodecRaw, nil, fmt.Errorf("collections: encoded block size %d exceeds cap %d", len(encoded), columnSplitMaxEncodedBlockBytes)
	}
	return codec, encoded, nil
}

func columnSplitNumBlocks(rowCount uint32, blockRows int) int {
	if rowCount == 0 {
		return 0
	}
	return int((uint64(rowCount) + uint64(blockRows) - 1) / uint64(blockRows))
}

func zigzagEncode64(v int64) uint64 {
	return uint64((v << 1) ^ (v >> 63))
}

func zigzagDecode64(u uint64) int64 {
	return int64((u >> 1) ^ -(u & 1))
}

func floorDiv64(v, d int64) int64 {
	q := v / d
	r := v % d
	if r < 0 {
		q--
	}
	return q
}

func isLowerHexEvenStrings(vals []string) bool {
	hasNonEmpty := false
	for _, s := range vals {
		if len(s) == 0 {
			continue
		}
		if len(s)&1 != 0 {
			return false
		}
		hasNonEmpty = true
		for i := 0; i < len(s); i++ {
			if lowerHexDecodeLUT[s[i]] == 0xFF {
				return false
			}
		}
	}
	return hasNonEmpty
}

func isLowerHexEvenBytes(vals [][]byte) bool {
	hasNonEmpty := false
	for _, bv := range vals {
		if len(bv) == 0 {
			continue
		}
		if len(bv)&1 != 0 {
			return false
		}
		hasNonEmpty = true
		for i := 0; i < len(bv); i++ {
			if lowerHexDecodeLUT[bv[i]] == 0xFF {
				return false
			}
		}
	}
	return hasNonEmpty
}

func appendLowerHexPackedString(dst []byte, s string) []byte {
	n := len(s) / 2
	dst = slices.Grow(dst, n)
	for i := 0; i < len(s); i += 2 {
		hi := lowerHexDecodeLUT[s[i]]
		lo := lowerHexDecodeLUT[s[i+1]]
		dst = append(dst, (hi<<4)|lo)
	}
	return dst
}

func appendLowerHexPackedBytes(dst, src []byte) []byte {
	n := len(src) / 2
	dst = slices.Grow(dst, n)
	for i := 0; i < len(src); i += 2 {
		hi := lowerHexDecodeLUT[src[i]]
		lo := lowerHexDecodeLUT[src[i+1]]
		dst = append(dst, (hi<<4)|lo)
	}
	return dst
}

func runParallelColumnSplit(n int, maxWorkers int, fn func(idx int)) {
	if n <= 0 {
		return
	}
	if n == 1 || maxWorkers <= 1 {
		for i := 0; i < n; i++ {
			fn(i)
		}
		return
	}
	workers := n
	if workers > maxWorkers {
		workers = maxWorkers
	}
	var next atomic.Int64
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func() {
			defer wg.Done()
			for {
				idx := int(next.Add(1) - 1)
				if idx >= n {
					return
				}
				fn(idx)
			}
		}()
	}
	wg.Wait()
}
