package collections

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math/bits"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/buger/jsonparser"
	"github.com/minio/minlz"
	"github.com/pierrec/lz4/v4"
	"github.com/snissn/compress/s2"
	"github.com/snissn/compress/zstd"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/jsonsimd"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/page"
	"github.com/tidwall/gjson"
)

const columnRetainedSemanticStreamV1BlockRows = 2048
const maxColumnRetainedSemanticStreamV1CompressedRawBlockBytes = 512 << 20
const columnRetainedSemanticStreamV1ZSTDWindowSize = 1 << 20

// zstdDecodeFastSlack is the trailing capacity slack (>= zstd's
// compressedBlockOverAlloc = 32 B) needed so zstd.DecodeAll selects its fast
// unrolled assembly path instead of the bounds-exact _safe_ fallback.
const zstdDecodeFastSlack = 32
const columnRetainedSemanticStreamV1RawBlockScratchMaxRetainedBytes = 8 << 20
const columnRetainedSemanticStreamV1RawBlockScratchPoolSlots = 16
const columnRetainedSemanticStreamV1ZSTDScratchMaxRetainedBytes = 4 << 20
const columnRetainedSemanticStreamV2BlockKeySize = 8
const preparedSemanticStreamEncoderReserveBytes = 8 << 20
const preparedSemanticStreamBatchReserveBytes = 1 << 20
const preparedSemanticStreamBatchHeaderBytesPerRow = 128
const preparedSemanticStreamMaxCursorDepth = 16
const preparedSemanticStreamMaxCursorDescriptors = 1024
const preparedSemanticStreamMaxBlockPaths = 1024
const preparedSemanticStreamMaxKeyBytes = 256
const preparedSemanticStreamMaxPathBytes = 512
const preparedSemanticStreamMaxInternedSegments = 2048
const preparedSemanticStreamMaxInternedKeyBytes = 512 << 10
const preparedSemanticStreamMaxBlockEntries = 128 << 10
const preparedSemanticStreamMaxEntryHeaderBytes = 16 << 20
const defaultColumnRetainedSemanticStreamV1DecodeCacheBlocks = 16
const minColumnRetainedSemanticStreamV1DecodeCacheRows = 64
const minColumnRetainedSemanticStreamV1DecodeCacheRowsPerBlock = 512

var (
	// Side-root retained blocks are stored either as a decoded semantic-stream
	// block (`crss1blk\0`) or as a compressed stored-block wrapper
	// (`crss1zst\0`, `crss1lz4\0`, `crss1snp\0`, or `crss1mlz\0`).
	// The wrapper payload is: magic, uvarint decoded crss1blk byte length, and
	// the compressed payload containing that complete raw crss1blk block.
	columnRetainedSemanticStreamV1BlockMagic       = []byte("crss1blk\x00")
	columnRetainedSemanticStreamV1BlockZSTDMagic   = []byte("crss1zst\x00")
	columnRetainedSemanticStreamV1BlockLZ4Magic    = []byte("crss1lz4\x00")
	columnRetainedSemanticStreamV1BlockSnappyMagic = []byte("crss1snp\x00")
	columnRetainedSemanticStreamV1BlockMinLZMagic  = []byte("crss1mlz\x00")
	columnRetainedSemanticStreamV1LocatorMagic     = []byte("crss1loc\x00")
	columnRetainedSemanticStreamV2LocatorMagic     = []byte("crss2loc\x00")
)

var columnRetainedSemanticStreamV1RawBlockScratchPool = make(chan []byte, columnRetainedSemanticStreamV1RawBlockScratchPoolSlots)
var columnRetainedSemanticStreamV1ZSTDScratchPool = make(chan []byte, columnRetainedSemanticStreamV1RawBlockScratchPoolSlots)
var columnRetainedSemanticStreamV1ZSTDEncoderPool = make(chan *zstd.Encoder, max(columnRetainedSemanticStreamV1RawBlockScratchPoolSlots, min(runtime.GOMAXPROCS(0), 32)))
var columnRetainedSemanticStreamV1ZSTDDecoderPool = make(chan *zstd.Decoder, max(columnRetainedSemanticStreamV1RawBlockScratchPoolSlots, min(runtime.GOMAXPROCS(0), 32)))
var columnRetainedSemanticStreamV1LZ4CompressorPool = make(chan *lz4.Compressor, max(columnRetainedSemanticStreamV1RawBlockScratchPoolSlots, min(runtime.GOMAXPROCS(0), 32)))

// Size-classed slab pools (1x and 1.5x steps from 256 to 262144) avoid
// cross-size misses between fixed-row prepared blocks, tail blocks, and
// compaction/row-hybrid merge workers while bounding excess capacity <= 33%.
var columnDeclaredValueSlabBucketCaps = [...]int{
	256, 384, 512, 768, 1024, 1536, 2048, 3072,
	4096, 6144, 8192, 12288, 16384, 24576, 32768, 49152,
	65536, 98304, 131072, 196608, 262144,
}
var columnDeclaredValueSlabPools [len(columnDeclaredValueSlabBucketCaps)]sync.Pool

// Power-of-2 pools for prepared semantic-stream per-path rawValues ([][]byte)
// and rows ([]uint64) across capacities 8..8192 (indices 0..10).
const (
	semanticStreamSlicePoolMinCap   = 8
	semanticStreamSlicePoolMaxCap   = 8192
	semanticStreamSlicePoolMinShift = 3
	semanticStreamSlicePoolBuckets  = 11
)

var (
	semanticStreamRawValuesPools [semanticStreamSlicePoolBuckets]sync.Pool
	semanticStreamRowsPools      [semanticStreamSlicePoolBuckets]sync.Pool
)

type columnRetainedSemanticStreamSpan struct {
	start uint32
	end   uint32
}

const columnRetainedSemanticStreamEmptyObjectSpanStart = ^uint32(0)

var columnRetainedSemanticStreamEmptyObjectBytes = []byte("{}")

type columnRetainedSemanticStreamPath struct {
	segments                []string
	rows                    []uint64
	rawValues               [][]byte
	rawSpans                []columnRetainedSemanticStreamSpan
	rawValueBytes           int
	valueLengthUvarintBytes int
}

type columnRetainedSemanticStreamStreams struct {
	byKey                map[string]*columnRetainedSemanticStreamPath
	root                 columnRetainedSemanticStreamPathNode
	sourceDocs           [][]byte
	quota                *preparedSemanticStreamBlockQuota
	localScratch         bool
	maxPaths             int // zero on the ordinary path
	maxPathBytes         int
	maxEntries           int
	maxEntryHeaderBytes  int64
	entries              int
	entryHeaderBytes     int64
	peakEntryHeaderBytes int64
	err                  error
}

const columnRetainedSemanticStreamV1TrieLinearLimit = 16

type columnRetainedSemanticStreamPathChild struct {
	key   string
	child *columnRetainedSemanticStreamPathNode
}

type columnRetainedSemanticStreamPathChildren struct {
	entries []columnRetainedSemanticStreamPathChild
	byKey   map[string]columnRetainedSemanticStreamPathChild
}

type columnRetainedSemanticStreamPathNode struct {
	children *columnRetainedSemanticStreamPathChildren
	stream   *columnRetainedSemanticStreamPath
}

func (n *columnRetainedSemanticStreamPathNode) lookupBytesHint(key []byte, hint int) (*columnRetainedSemanticStreamPathNode, string, int) {
	if n == nil || n.children == nil {
		return nil, "", -1
	}
	c := n.children
	if c.byKey != nil {
		if entry, ok := c.byKey[string(key)]; ok {
			return entry.child, entry.key, -1
		}
		return nil, "", -1
	}
	entries := c.entries
	klen := len(key)
	if hint >= 0 && hint < len(entries) {
		k := entries[hint].key
		if len(k) == klen && (klen == 0 || k[0] == key[0]) && k == string(key) {
			return entries[hint].child, k, hint
		}
	}
	if klen == 0 {
		for i := range entries {
			if len(entries[i].key) == 0 {
				return entries[i].child, entries[i].key, i
			}
		}
		return nil, "", -1
	}
	b0 := key[0]
	for i := range entries {
		k := entries[i].key
		if len(k) == klen && k[0] == b0 && k == string(key) {
			return entries[i].child, k, i
		}
	}
	return nil, "", -1
}

func (n *columnRetainedSemanticStreamPathNode) lookupString(segment string) *columnRetainedSemanticStreamPathNode {
	if n == nil || n.children == nil {
		return nil
	}
	c := n.children
	if c.byKey != nil {
		return c.byKey[segment].child
	}
	for i := range c.entries {
		if c.entries[i].key == segment {
			return c.entries[i].child
		}
	}
	return nil
}

// Each prepared worker owns a disjoint portion of the request's preparation
// credit. Growth is charged before allocation; old slice backing is released
// only after the replacement has been installed.
type preparedSemanticStreamBlockQuota struct {
	limit int64
	used  int64
}

func (q *preparedSemanticStreamBlockQuota) reserve(n int64) bool {
	if q == nil {
		return true
	}
	if n < 0 || n > q.limit-q.used {
		return false
	}
	q.used += n
	return true
}

func (q *preparedSemanticStreamBlockQuota) release(n int64) {
	if q == nil {
		return
	}
	if n < 0 || n > q.used {
		panic("collections: prepared stream quota release exceeds charge")
	}
	q.used -= n
}

// A Swiss-map insertion can briefly retain old and replacement groups. The
// prepared path charges 1 KiB per new entry (including an empty-map group),
// well above the pointer/string map group and control-byte backing in Go 1.26.
const preparedSemanticStreamMapEntryReserveBytes = 1 << 10

func (s *columnRetainedSemanticStreamStreams) reservePathBytes(n int64) bool {
	if s.quota.reserve(n) {
		return true
	}
	s.err = fmt.Errorf("%w: retained path growth exceeds block credit", ErrPreparedInsertResourceLimit)
	return false
}

func newColumnRetainedSemanticStreamStreams() *columnRetainedSemanticStreamStreams {
	return &columnRetainedSemanticStreamStreams{
		byKey: make(map[string]*columnRetainedSemanticStreamPath),
	}
}

func (s *columnRetainedSemanticStreamStreams) getOrAddChild(parent *columnRetainedSemanticStreamPathNode, segment string) *columnRetainedSemanticStreamPathNode {
	if child := parent.lookupString(segment); child != nil {
		return child
	}
	if s.maxPaths > 0 && len(s.byKey) >= s.maxPaths {
		s.err = fmt.Errorf("%w: retained block has more than %d paths", ErrPreparedInsertResourceLimit, s.maxPaths)
		return nil
	}
	if parent.children == nil {
		if !s.reservePathBytes(preparedSemanticStreamMapEntryReserveBytes) {
			return nil
		}
		parent.children = &columnRetainedSemanticStreamPathChildren{}
	}
	if !s.reservePathBytes(preparedSemanticStreamMapEntryReserveBytes + int64(unsafe.Sizeof(columnRetainedSemanticStreamPathNode{}))) {
		return nil
	}
	child := &columnRetainedSemanticStreamPathNode{}
	c := parent.children
	if c.byKey != nil {
		c.byKey[segment] = columnRetainedSemanticStreamPathChild{key: segment, child: child}
		return child
	}
	c.entries = append(c.entries, columnRetainedSemanticStreamPathChild{key: segment, child: child})
	if len(c.entries) > columnRetainedSemanticStreamV1TrieLinearLimit {
		c.byKey = make(map[string]columnRetainedSemanticStreamPathChild, len(c.entries)*2)
		for _, entry := range c.entries {
			c.byKey[entry.key] = entry
		}
		c.entries = nil
	}
	return child
}

func (s *columnRetainedSemanticStreamStreams) ensureStream(node *columnRetainedSemanticStreamPathNode, path []string, streamEntryCapacity int, useSpans bool) *columnRetainedSemanticStreamPath {
	pathBytes := 0
	if s.maxPathBytes > 0 || s.quota != nil {
		for _, segment := range path {
			pathBytes += columnRetainedSemanticStreamDecimalSize(len(segment)) + 2 + len(segment)
			if s.maxPathBytes > 0 && pathBytes > s.maxPathBytes {
				s.err = fmt.Errorf("%w: retained path exceeds %d bytes", ErrPreparedInsertResourceLimit, s.maxPathBytes)
				return nil
			}
		}
	}
	if s.maxPaths > 0 && len(s.byKey) >= s.maxPaths {
		s.err = fmt.Errorf("%w: retained block has more than %d paths", ErrPreparedInsertResourceLimit, s.maxPaths)
		return nil
	}
	// The joined key and copied segment headers are private to this path.
	if s.quota != nil && !s.reservePathBytes(preparedSemanticStreamMapEntryReserveBytes+2*int64(pathBytes)+int64(len(path))*int64(unsafe.Sizeof(""))+int64(unsafe.Sizeof(columnRetainedSemanticStreamPath{}))) {
		return nil
	}
	key := columnRetainedSemanticStreamPathKey(path)
	stream := s.byKey[key]
	if stream == nil {
		stream = &columnRetainedSemanticStreamPath{
			segments: append([]string(nil), path...),
		}
		if useSpans {
			stream.rawSpans = make([]columnRetainedSemanticStreamSpan, 0, streamEntryCapacity)
		} else {
			stream.rawValues = make([][]byte, 0, streamEntryCapacity)
		}
		s.byKey[key] = stream
	}
	node.stream = stream
	return stream
}

func (s *columnRetainedSemanticStreamStreams) appendAtNode(node *columnRetainedSemanticStreamPathNode, path []string, row uint64, raw []byte, streamEntryCapacity int) {
	if s.err != nil {
		return
	}
	if s.maxEntries > 0 && s.entries >= s.maxEntries {
		s.err = fmt.Errorf("%w: retained block has more than %d entries", ErrPreparedInsertResourceLimit, s.maxEntries)
		return
	}
	stream := node.stream
	if stream == nil {
		stream = s.ensureStream(node, path, streamEntryCapacity, false)
		if stream == nil {
			return
		}
	}
	if s.maxEntries > 0 {
		s.appendPreparedValue(stream, row, raw)
	} else {
		if len(stream.rawSpans) > 0 {
			stream.materializeSpans(s.sourceDocs)
		}
		stream.appendValue(row, raw)
	}
}

func (s *columnRetainedSemanticStreamStreams) appendSpanAtNode(node *columnRetainedSemanticStreamPathNode, path []string, row uint64, start, end uint32, streamEntryCapacity int) {
	if s.err != nil {
		return
	}
	stream := node.stream
	if stream == nil {
		stream = s.ensureStream(node, path, streamEntryCapacity, true)
		if stream == nil {
			return
		}
	}
	stream.appendSpan(row, start, end, s.sourceDocs)
}

func (s *columnRetainedSemanticStreamStreams) appendValue(path []string, row uint64, raw []byte, streamEntryCapacity int) {
	if s.err != nil {
		return
	}
	if s.maxEntries > 0 && s.entries >= s.maxEntries {
		s.err = fmt.Errorf("%w: retained block has more than %d entries", ErrPreparedInsertResourceLimit, s.maxEntries)
		return
	}
	if s.maxPathBytes > 0 {
		pathBytes := 0
		for _, segment := range path {
			pathBytes += columnRetainedSemanticStreamDecimalSize(len(segment)) + 2 + len(segment)
			if pathBytes > s.maxPathBytes {
				s.err = fmt.Errorf("%w: retained path exceeds %d bytes", ErrPreparedInsertResourceLimit, s.maxPathBytes)
				return
			}
		}
	}
	current := &s.root
	for _, segment := range path {
		if child := current.lookupString(segment); child != nil {
			current = child
			continue
		}
		child := s.getOrAddChild(current, segment)
		if child == nil {
			return
		}
		current = child
	}
	s.appendAtNode(current, path, row, raw, streamEntryCapacity)
}

// Reserve the new backing while the old slice still exists. Explicit growth
// makes both retained capacity and the copy-time peak predictable.
func (s *columnRetainedSemanticStreamStreams) reserveEntryHeaderGrowth(oldCap, newCap, elementBytes int) bool {
	allocation := int64(newCap) * int64(elementBytes)
	peak := s.entryHeaderBytes + allocation
	if s.maxEntryHeaderBytes > 0 && peak > s.maxEntryHeaderBytes {
		s.err = fmt.Errorf("%w: retained entry headers need %d bytes, maximum %d", ErrPreparedInsertResourceLimit, peak, s.maxEntryHeaderBytes)
		return false
	}
	if !s.reservePathBytes(allocation) {
		return false
	}
	if peak > s.peakEntryHeaderBytes {
		s.peakEntryHeaderBytes = peak
	}
	s.entryHeaderBytes += int64(newCap-oldCap) * int64(elementBytes)
	return true
}

func semanticStreamPow2PoolIndex(n int) (int, bool) {
	if n < semanticStreamSlicePoolMinCap || n > semanticStreamSlicePoolMaxCap || n&(n-1) != 0 {
		return 0, false
	}
	return bits.TrailingZeros(uint(n)) - semanticStreamSlicePoolMinShift, true
}

func acquireSemanticStreamRawValues(length, capacity int, localScratch bool) [][]byte {
	if !localScratch {
		if idx, ok := semanticStreamPow2PoolIndex(capacity); ok {
			if raw := semanticStreamRawValuesPools[idx].Get(); raw != nil {
				holder := raw.(*[][]byte)
				if cap(*holder) == capacity {
					return (*holder)[:length]
				}
			}
		}
	}
	return make([][]byte, length, capacity)
}

func releaseSemanticStreamRawValues(s [][]byte) {
	if idx, ok := semanticStreamPow2PoolIndex(cap(s)); ok {
		full := s[:cap(s)]
		clear(full)
		empty := full[:0]
		semanticStreamRawValuesPools[idx].Put(&empty)
	}
}

func acquireSemanticStreamRows(length, capacity int, localScratch bool) []uint64 {
	if !localScratch {
		if idx, ok := semanticStreamPow2PoolIndex(capacity); ok {
			if raw := semanticStreamRowsPools[idx].Get(); raw != nil {
				holder := raw.(*[]uint64)
				if cap(*holder) == capacity {
					return (*holder)[:length]
				}
			}
		}
	}
	return make([]uint64, length, capacity)
}

func releaseSemanticStreamRows(s []uint64) {
	if idx, ok := semanticStreamPow2PoolIndex(cap(s)); ok {
		empty := s[:0]
		semanticStreamRowsPools[idx].Put(&empty)
	}
}

func (s *columnRetainedSemanticStreamStreams) release() {
	if s == nil || s.localScratch {
		return
	}
	for _, stream := range s.byKey {
		if stream.rawValues != nil {
			releaseSemanticStreamRawValues(stream.rawValues)
			stream.rawValues = nil
		}
		if stream.rows != nil {
			releaseSemanticStreamRows(stream.rows)
			stream.rows = nil
		}
	}
}

func (s *columnRetainedSemanticStreamStreams) appendPreparedValue(p *columnRetainedSemanticStreamPath, row uint64, raw []byte) {
	if len(p.rawValues) == cap(p.rawValues) {
		oldCap := cap(p.rawValues)
		newCap := max(1, 2*oldCap)
		if newCap > s.maxEntries {
			newCap = s.maxEntries
		}
		if !s.reserveEntryHeaderGrowth(oldCap, newCap, int(unsafe.Sizeof([]byte{}))) {
			return
		}
		old := p.rawValues
		grown := acquireSemanticStreamRawValues(len(old), newCap, s.localScratch)
		copy(grown, old)
		p.rawValues = grown
		if !s.localScratch {
			releaseSemanticStreamRawValues(old)
		}
		s.quota.release(int64(oldCap) * int64(unsafe.Sizeof([]byte{})))
	}
	if p.rows != nil {
		if len(p.rows) == cap(p.rows) {
			oldCap := cap(p.rows)
			newCap := max(1, 2*oldCap)
			if newCap > s.maxEntries {
				newCap = s.maxEntries
			}
			if !s.reserveEntryHeaderGrowth(oldCap, newCap, int(unsafe.Sizeof(uint64(0)))) {
				return
			}
			old := p.rows
			grown := acquireSemanticStreamRows(len(old), newCap, s.localScratch)
			copy(grown, old)
			p.rows = grown
			if !s.localScratch {
				releaseSemanticStreamRows(old)
			}
			s.quota.release(int64(oldCap) * int64(unsafe.Sizeof(uint64(0))))
		}
		p.rows = append(p.rows, row)
	} else if row != uint64(len(p.rawValues)) {
		capacity := cap(p.rawValues)
		if !s.reserveEntryHeaderGrowth(0, capacity, int(unsafe.Sizeof(uint64(0)))) {
			return
		}
		p.rows = acquireSemanticStreamRows(len(p.rawValues), capacity, s.localScratch)
		for i := range p.rawValues {
			p.rows[i] = uint64(i)
		}
		p.rows = append(p.rows, row)
	}
	p.rawValueBytes += len(raw)
	p.valueLengthUvarintBytes += columnRetainedSemanticStreamV1UvarintSize(uint64(len(raw)))
	p.rawValues = append(p.rawValues, raw)
	s.entries++
}

func (p *columnRetainedSemanticStreamPath) materializeSpans(sourceDocs [][]byte) {
	if len(p.rawSpans) == 0 {
		return
	}
	values := make([][]byte, len(p.rawSpans), max(len(p.rawSpans), cap(p.rawSpans)))
	for i, span := range p.rawSpans {
		if span.start == columnRetainedSemanticStreamEmptyObjectSpanStart {
			values[i] = columnRetainedSemanticStreamEmptyObjectBytes
		} else {
			values[i] = sourceDocs[p.rowAt(i)][span.start:span.end]
		}
	}
	p.rawValues = values
	p.rawSpans = nil
}

func (p *columnRetainedSemanticStreamPath) appendSpan(row uint64, start, end uint32, sourceDocs [][]byte) {
	if len(p.rawValues) > 0 {
		var raw []byte
		if start == columnRetainedSemanticStreamEmptyObjectSpanStart {
			raw = columnRetainedSemanticStreamEmptyObjectBytes
		} else {
			raw = sourceDocs[row][start:end]
		}
		p.appendValue(row, raw)
		return
	}
	n := len(p.rawSpans)
	if p.rows != nil {
		p.rows = append(p.rows, row)
	} else if row != uint64(n) {
		p.rows = make([]uint64, n, cap(p.rawSpans))
		for i := range n {
			p.rows[i] = uint64(i)
		}
		p.rows = append(p.rows, row)
	}
	rawLen := int(end - start)
	if start == columnRetainedSemanticStreamEmptyObjectSpanStart {
		rawLen = len(columnRetainedSemanticStreamEmptyObjectBytes)
	}
	p.rawValueBytes += rawLen
	p.valueLengthUvarintBytes += columnRetainedSemanticStreamV1UvarintSize(uint64(rawLen))
	p.rawSpans = append(p.rawSpans, columnRetainedSemanticStreamSpan{start: start, end: end})
}

func (p *columnRetainedSemanticStreamPath) appendValue(row uint64, raw []byte) {
	if p.rows != nil {
		p.rows = append(p.rows, row)
	} else if row != uint64(len(p.rawValues)) {
		p.rows = make([]uint64, len(p.rawValues), cap(p.rawValues))
		for i := range p.rawValues {
			p.rows[i] = uint64(i)
		}
		p.rows = append(p.rows, row)
	}
	p.rawValueBytes += len(raw)
	p.valueLengthUvarintBytes += columnRetainedSemanticStreamV1UvarintSize(uint64(len(raw)))
	p.rawValues = append(p.rawValues, raw)
}

func (p *columnRetainedSemanticStreamPath) entryCount() int {
	if len(p.rawSpans) > 0 {
		return len(p.rawSpans)
	}
	return len(p.rawValues)
}

func (p *columnRetainedSemanticStreamPath) rowAt(idx int) uint64 {
	if p.rows == nil {
		return uint64(idx)
	}
	return p.rows[idx]
}

type columnRetainedSemanticStreamV1DecodedBlock struct {
	rows [][]byte
}

type columnRetainedSemanticStreamV1StoredBlockEncoder struct {
	localScratch    bool
	codec           ColumnStoreTypedColumnCompression
	enc             *zstd.Encoder
	lz4Comp         *lz4.Compressor
	rawBlockScratch []byte
	zstdScratch     []byte
	outputBudget    int64 // prepared-only raw/compressed/wrapper peak; workspace is reserved separately
}

type columnRetainedSemanticStreamV1PreparedBlock struct {
	start                      int
	rows                       int
	blockKey                   []byte
	block                      []byte
	locators                   [][]byte
	declared                   []columnDeclaredRow
	declaredValues             []columnDeclaredValue
	declaredStringBackingBytes int64
	metrics                    columnRetainedSemanticStreamV1PrepareMetrics
}

type columnRetainedSemanticStreamV1PrepareMetrics struct {
	WorkerCount        int
	DeclaredRowPrepare time.Duration
	BlockPrepareWall   time.Duration
	BlockCollect       time.Duration
	BlockEncoderSetup  time.Duration
	BlockRawEncode     time.Duration
	BlockStoredEncode  time.Duration
	BlockFinalize      time.Duration
	TableBuild         time.Duration
}

func (m *columnRetainedSemanticStreamV1PrepareMetrics) add(other columnRetainedSemanticStreamV1PrepareMetrics) {
	if m == nil {
		return
	}
	if other.WorkerCount > m.WorkerCount {
		m.WorkerCount = other.WorkerCount
	}
	m.DeclaredRowPrepare += other.DeclaredRowPrepare
	m.BlockPrepareWall += other.BlockPrepareWall
	m.BlockCollect += other.BlockCollect
	m.BlockEncoderSetup += other.BlockEncoderSetup
	m.BlockRawEncode += other.BlockRawEncode
	m.BlockStoredEncode += other.BlockStoredEncode
	m.BlockFinalize += other.BlockFinalize
	m.TableBuild += other.TableBuild
}

type columnRetainedSemanticStreamV1RootFastPathEntry struct {
	key     string
	indexes []int
}

type columnRetainedSemanticStreamV1RootFastPathPlan struct {
	declaredEntries             []columnRetainedSemanticStreamV1RootFastPathEntry
	declaredColumnIndexesByPath map[string][]int
	declaredRowsReady           bool
}

func (p *columnRetainedSemanticStreamV1RootFastPathPlan) lookupDeclaredBytes(key []byte) []int {
	if p.declaredColumnIndexesByPath != nil {
		return p.declaredColumnIndexesByPath[string(key)]
	}
	n := len(key)
	if n == 0 {
		for i := range p.declaredEntries {
			if len(p.declaredEntries[i].key) == 0 {
				return p.declaredEntries[i].indexes
			}
		}
		return nil
	}
	b0 := key[0]
	for i := range p.declaredEntries {
		k := p.declaredEntries[i].key
		if len(k) == n && k[0] == b0 && k == string(key) {
			return p.declaredEntries[i].indexes
		}
	}
	return nil
}

type columnRetainedSemanticStreamV1RetainedSkipChild struct {
	key   string
	child *columnRetainedSemanticStreamV1RetainedSkipTrie
}

type columnRetainedSemanticStreamV1RetainedSkipTrie struct {
	terminal bool
	entries  []columnRetainedSemanticStreamV1RetainedSkipChild
	children map[string]*columnRetainedSemanticStreamV1RetainedSkipTrie
}

func (t *columnRetainedSemanticStreamV1RetainedSkipTrie) hasChildren() bool {
	return t != nil && (len(t.entries) > 0 || len(t.children) > 0)
}

func (t *columnRetainedSemanticStreamV1RetainedSkipTrie) lookupBytes(key []byte) *columnRetainedSemanticStreamV1RetainedSkipTrie {
	if t == nil {
		return nil
	}
	if t.children != nil {
		return t.children[string(key)]
	}
	n := len(key)
	if n == 0 {
		for i := range t.entries {
			if len(t.entries[i].key) == 0 {
				return t.entries[i].child
			}
		}
		return nil
	}
	b0 := key[0]
	for i := range t.entries {
		k := t.entries[i].key
		if len(k) == n && k[0] == b0 && k == string(key) {
			return t.entries[i].child
		}
	}
	return nil
}

func (t *columnRetainedSemanticStreamV1RetainedSkipTrie) getOrAddChild(segment string) *columnRetainedSemanticStreamV1RetainedSkipTrie {
	if t.children != nil {
		child := t.children[segment]
		if child == nil {
			child = &columnRetainedSemanticStreamV1RetainedSkipTrie{}
			t.children[segment] = child
		}
		return child
	}
	for i := range t.entries {
		if t.entries[i].key == segment {
			return t.entries[i].child
		}
	}
	child := &columnRetainedSemanticStreamV1RetainedSkipTrie{}
	t.entries = append(t.entries, columnRetainedSemanticStreamV1RetainedSkipChild{key: segment, child: child})
	if len(t.entries) > columnRetainedSemanticStreamV1TrieLinearLimit {
		t.children = make(map[string]*columnRetainedSemanticStreamV1RetainedSkipTrie, len(t.entries)*2)
		for _, entry := range t.entries {
			t.children[entry.key] = entry.child
		}
		t.entries = nil
	}
	return child
}

type columnRetainedSemanticStreamV1DeclaredPathChild struct {
	key   string
	child *columnRetainedSemanticStreamV1DeclaredPathTrie
}

type columnRetainedSemanticStreamV1DeclaredPathTrie struct {
	columnIndexes []int
	entries       []columnRetainedSemanticStreamV1DeclaredPathChild
	children      map[string]*columnRetainedSemanticStreamV1DeclaredPathTrie
}

func (t *columnRetainedSemanticStreamV1DeclaredPathTrie) hasChildren() bool {
	return t != nil && (len(t.entries) > 0 || len(t.children) > 0)
}

func (t *columnRetainedSemanticStreamV1DeclaredPathTrie) lookupBytes(key []byte) *columnRetainedSemanticStreamV1DeclaredPathTrie {
	if t == nil {
		return nil
	}
	if t.children != nil {
		return t.children[string(key)]
	}
	n := len(key)
	if n == 0 {
		for i := range t.entries {
			if len(t.entries[i].key) == 0 {
				return t.entries[i].child
			}
		}
		return nil
	}
	b0 := key[0]
	for i := range t.entries {
		k := t.entries[i].key
		if len(k) == n && k[0] == b0 && k == string(key) {
			return t.entries[i].child
		}
	}
	return nil
}

func (t *columnRetainedSemanticStreamV1DeclaredPathTrie) getOrAddChild(segment string) *columnRetainedSemanticStreamV1DeclaredPathTrie {
	if t.children != nil {
		child := t.children[segment]
		if child == nil {
			child = &columnRetainedSemanticStreamV1DeclaredPathTrie{}
			t.children[segment] = child
		}
		return child
	}
	for i := range t.entries {
		if t.entries[i].key == segment {
			return t.entries[i].child
		}
	}
	child := &columnRetainedSemanticStreamV1DeclaredPathTrie{}
	t.entries = append(t.entries, columnRetainedSemanticStreamV1DeclaredPathChild{key: segment, child: child})
	if len(t.entries) > columnRetainedSemanticStreamV1TrieLinearLimit {
		t.children = make(map[string]*columnRetainedSemanticStreamV1DeclaredPathTrie, len(t.entries)*2)
		for _, entry := range t.entries {
			t.children[entry.key] = entry.child
		}
		t.entries = nil
	}
	return child
}

type columnRetainedSemanticStreamV1PathSegmentInterner struct {
	values    []string
	segments  map[string]string
	quota     *preparedSemanticStreamBlockQuota
	maxValues int
	maxBytes  int
	usedBytes int
	err       error
}

const columnRetainedSemanticStreamV1PathSegmentInternerLinearLimit = 16

func (i *columnRetainedSemanticStreamV1PathSegmentInterner) intern(key []byte) string {
	if i == nil {
		return string(key)
	}
	if i.err != nil {
		return ""
	}
	if len(key) == 0 {
		return ""
	}
	if i.segments != nil {
		if value, ok := i.segments[string(key)]; ok {
			return value
		}
		if !i.admit(key, len(i.segments)) {
			return ""
		}
		value := string(key)
		i.segments[value] = value
		return value
	}
	for _, value := range i.values {
		if columnRetainedSemanticStreamV1StringBytesEqual(value, key) {
			return value
		}
	}
	if !i.admit(key, len(i.values)) {
		return ""
	}
	value := string(key)
	i.values = append(i.values, value)
	if len(i.values) > columnRetainedSemanticStreamV1PathSegmentInternerLinearLimit {
		i.segments = make(map[string]string, len(i.values)*2)
		for _, value := range i.values {
			i.segments[value] = value
		}
		i.values = nil
	}
	return value
}

func (i *columnRetainedSemanticStreamV1PathSegmentInterner) admit(key []byte, values int) bool {
	if i.maxValues > 0 && values >= i.maxValues || i.maxBytes > 0 && len(key) > i.maxBytes-i.usedBytes {
		i.err = fmt.Errorf("%w: retained path interner exceeds prepared key budget", ErrPreparedInsertResourceLimit)
		return false
	}
	// One cloned key, an old/new []string growth or Swiss-map group, and the
	// first map conversion are all covered before string(key) allocates.
	if !i.quota.reserve(int64(len(key)) + preparedSemanticStreamMapEntryReserveBytes) {
		i.err = fmt.Errorf("%w: retained path interner exceeds block credit", ErrPreparedInsertResourceLimit)
		return false
	}
	i.usedBytes += len(key)
	return true
}

func columnRetainedSemanticStreamV1StringBytesEqual(value string, key []byte) bool {
	if len(value) != len(key) {
		return false
	}
	if len(key) > 0 && value[0] != key[0] {
		return false
	}
	return value == string(key)
}

type columnRetainedSemanticStreamV1DecodeCache struct {
	blocks        map[string]*columnRetainedSemanticStreamV1DecodedBlock
	order         []string
	maxBlocks     int
	allowedBlocks map[string]struct{}
}

// ColumnRetainedSemanticStreamV1StorageAccounting reports the retained-payload
// bytes produced by the semantic-stream-v1 InsertBatch encoding.
type ColumnRetainedSemanticStreamV1StorageAccounting struct {
	Rows                int
	PrimaryLocatorBytes int64
	BlockBytes          int64
	BlockCount          int
	TotalBytes          int64
}

// ColumnRetainedSemanticStreamV1BlockLayoutAudit reports exact raw byte
// attribution for semantic-stream-v1 side-root blocks plus payload-only codec
// oracles. It intentionally excludes value-log frame/index overhead.
type ColumnRetainedSemanticStreamV1BlockLayoutAudit struct {
	Rows                 int                                            `json:"rows,omitempty"`
	BlockRows            int                                            `json:"block_rows"`
	BlockCount           int                                            `json:"block_count"`
	PrimaryLocatorBytes  int64                                          `json:"primary_locator_bytes,omitempty"`
	StoredBlockBytes     int64                                          `json:"stored_block_bytes,omitempty"`
	RawBlockBytes        int64                                          `json:"raw_block_bytes"`
	BlockHeaderBytes     int64                                          `json:"block_header_bytes"`
	PathStreamCount      int64                                          `json:"path_stream_count"`
	ValueCount           int64                                          `json:"value_count"`
	PathMetadataBytes    int64                                          `json:"path_metadata_bytes"`
	EntryMetadataBytes   int64                                          `json:"entry_metadata_bytes"`
	ScalarValueBytes     int64                                          `json:"scalar_value_bytes"`
	BlockCodecStats      []ColumnRetainedSemanticStreamV1CodecStat      `json:"block_codec_stats,omitempty"`
	Paths                []ColumnRetainedSemanticStreamV1PathLayoutStat `json:"paths,omitempty"`
	PathsTruncated       bool                                           `json:"paths_truncated,omitempty"`
	PathZSTDInputBytes   int64                                          `json:"path_zstd_input_bytes,omitempty"`
	PathZSTDEncodedBytes int64                                          `json:"path_zstd_encoded_bytes,omitempty"`
}

type ColumnRetainedSemanticStreamV1CodecStat struct {
	Codec             string  `json:"codec"`
	Blocks            int     `json:"blocks"`
	RawBytes          int64   `json:"raw_bytes"`
	EncodedBytes      int64   `json:"encoded_bytes,omitempty"`
	StoredBytes       int64   `json:"stored_bytes"`
	KeptBlocks        int     `json:"kept_blocks,omitempty"`
	RawFallbackBlocks int     `json:"raw_fallback_blocks,omitempty"`
	EncodeErrors      int     `json:"encode_errors,omitempty"`
	EncodedToRawRatio float64 `json:"encoded_to_raw_ratio,omitempty"`
	StoredToRawRatio  float64 `json:"stored_to_raw_ratio,omitempty"`
}

type ColumnRetainedSemanticStreamV1PathLayoutStat struct {
	Path                string  `json:"path"`
	Blocks              int64   `json:"blocks"`
	Occurrences         int64   `json:"occurrences"`
	TotalBytes          int64   `json:"total_bytes"`
	PathMetadataBytes   int64   `json:"path_metadata_bytes"`
	EntryMetadataBytes  int64   `json:"entry_metadata_bytes"`
	ScalarValueBytes    int64   `json:"scalar_value_bytes"`
	MaxScalarValueBytes int     `json:"max_scalar_value_bytes,omitempty"`
	ZSTDBytes           int64   `json:"zstd_bytes,omitempty"`
	ZSTDToTotalRatio    float64 `json:"zstd_to_total_ratio,omitempty"`
}

// ColumnRetainedSemanticStreamV1StorageAccountingFromJSONDocuments applies the
// same retained-payload transform used by InsertBatch and returns the encoded
// primary retained bytes plus side-root block bytes.
func ColumnRetainedSemanticStreamV1StorageAccountingFromJSONDocuments(cfg ColumnStoreConfig, documents [][]byte) (ColumnRetainedSemanticStreamV1StorageAccounting, error) {
	if !columnStoreRetainedPayloadUsesSemanticStreamV1(&cfg) {
		return ColumnRetainedSemanticStreamV1StorageAccounting{}, fmt.Errorf("collections: semantic-stream-v1 accounting requires retained encoding %q", ColumnRetainedPayloadEncodingSemanticStreamV1)
	}
	prepared, err := prepareColumnRetainedPayloadInsertBatchStorageDocuments(cfg, documents, nil)
	if err != nil {
		return ColumnRetainedSemanticStreamV1StorageAccounting{}, err
	}
	if prepared.semanticStreamBlocks != nil {
		defer resetCollectionRunTable(prepared.semanticStreamBlocks)
	}

	var out ColumnRetainedSemanticStreamV1StorageAccounting
	out.Rows = len(documents)
	for _, document := range prepared.documents {
		if _, _, ok, err := parseColumnRetainedSemanticStreamV1Locator(document); err != nil {
			return ColumnRetainedSemanticStreamV1StorageAccounting{}, err
		} else if ok {
			out.PrimaryLocatorBytes += int64(len(document))
		}
	}
	if prepared.semanticStreamBlocks != nil {
		iter := prepared.semanticStreamBlocks.NewIterator(nil, nil)
		defer func() { _ = iter.Close() }()
		for ; iter.Valid(); iter.Next() {
			out.BlockCount++
			out.BlockBytes += int64(len(iter.UnsafeValue()))
		}
		if err := iter.Error(); err != nil {
			return ColumnRetainedSemanticStreamV1StorageAccounting{}, err
		}
	}
	out.TotalBytes = out.PrimaryLocatorBytes + out.BlockBytes
	return out, nil
}

// ColumnRetainedSemanticStreamV1BlockLayoutAuditFromJSONDocuments applies the
// InsertBatch semantic-stream-v1 transform and audits the resulting side-root
// block layout. maxPaths limits emitted path rows; zero emits all paths.
func ColumnRetainedSemanticStreamV1BlockLayoutAuditFromJSONDocuments(cfg ColumnStoreConfig, documents [][]byte, maxPaths int) (ColumnRetainedSemanticStreamV1BlockLayoutAudit, error) {
	if !columnStoreRetainedPayloadUsesSemanticStreamV1(&cfg) {
		return ColumnRetainedSemanticStreamV1BlockLayoutAudit{}, fmt.Errorf("collections: semantic-stream-v1 block layout audit requires retained encoding %q", ColumnRetainedPayloadEncodingSemanticStreamV1)
	}
	prepared, err := prepareColumnRetainedPayloadInsertBatchStorageDocuments(cfg, documents, nil)
	if err != nil {
		return ColumnRetainedSemanticStreamV1BlockLayoutAudit{}, err
	}
	if prepared.semanticStreamBlocks != nil {
		defer resetCollectionRunTable(prepared.semanticStreamBlocks)
	}

	collector, err := newColumnRetainedSemanticStreamV1BlockLayoutCollector()
	if err != nil {
		return ColumnRetainedSemanticStreamV1BlockLayoutAudit{}, err
	}
	defer collector.close()
	for _, document := range prepared.documents {
		if _, _, ok, err := parseColumnRetainedSemanticStreamV1Locator(document); err != nil {
			return ColumnRetainedSemanticStreamV1BlockLayoutAudit{}, err
		} else if ok {
			collector.primaryLocatorBytes += int64(len(document))
		}
	}
	if prepared.semanticStreamBlocks != nil {
		iter := prepared.semanticStreamBlocks.NewIterator(nil, nil)
		defer func() { _ = iter.Close() }()
		for ; iter.Valid(); iter.Next() {
			if err := collector.addBlock(iter.UnsafeValue()); err != nil {
				return ColumnRetainedSemanticStreamV1BlockLayoutAudit{}, err
			}
		}
		if err := iter.Error(); err != nil {
			return ColumnRetainedSemanticStreamV1BlockLayoutAudit{}, err
		}
	}
	return collector.result(len(documents), maxPaths)
}

func (c *Collection) auditRetainedSemanticStreamV1BlockLayoutAtSnapshot(snap *backenddb.Snapshot, catalog *collectionCatalog, maxPaths int) (ColumnRetainedSemanticStreamV1BlockLayoutAudit, map[string]struct{}, error) {
	collector, err := newColumnRetainedSemanticStreamV1BlockLayoutCollector()
	if err != nil {
		return ColumnRetainedSemanticStreamV1BlockLayoutAudit{}, nil, err
	}
	defer collector.close()
	rootName := collectionRetainedSemanticStreamRootName(catalog.meta.Name)
	it, err := collectionIteratorAtCatalogRoot(snap, catalog, rootName, nil, nil, false)
	if err != nil {
		return ColumnRetainedSemanticStreamV1BlockLayoutAudit{}, nil, err
	}
	if it != nil {
		defer func() { _ = it.Close() }()
		for ; it.Valid(); it.Next() {
			if it.IsDeleted() {
				continue
			}
			block := it.ValueCopy(nil)
			if err := it.Error(); err != nil {
				return ColumnRetainedSemanticStreamV1BlockLayoutAudit{}, nil, fmt.Errorf("collections: semantic-stream-v1 block layout audit read %x: %w", it.UnsafeKey(), err)
			}
			if !it.Valid() {
				return ColumnRetainedSemanticStreamV1BlockLayoutAudit{}, nil, fmt.Errorf("collections: semantic-stream-v1 block layout audit iterator invalid after reading %x", it.UnsafeKey())
			}
			if err := collector.addBlock(block); err != nil {
				return ColumnRetainedSemanticStreamV1BlockLayoutAudit{}, nil, fmt.Errorf("collections: semantic-stream-v1 block layout audit %x: %w", it.UnsafeKey(), err)
			}
		}
		if err := it.Error(); err != nil {
			return ColumnRetainedSemanticStreamV1BlockLayoutAudit{}, nil, err
		}
	}
	paths := make(map[string]struct{}, len(collector.paths))
	for path := range collector.paths {
		paths[path] = struct{}{}
	}
	out, err := collector.result(0, maxPaths)
	if err != nil {
		return ColumnRetainedSemanticStreamV1BlockLayoutAudit{}, nil, err
	}
	return out, paths, nil
}

func (c *Collection) auditRetainedSemanticStreamV1BlockLayoutPathsAtSnapshot(snap *backenddb.Snapshot, catalog *collectionCatalog, blockRows map[string]uint64) (map[string]struct{}, error) {
	collector := newColumnRetainedSemanticStreamV1PathCollector()
	defer collector.close()
	rootName := collectionRetainedSemanticStreamRootName(catalog.meta.Name)
	keys := make([]string, 0, len(blockRows))
	for key := range blockRows {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		blockKey := []byte(key)
		block, found, err := collectionGetAppendAtCatalogRoot(snap, catalog, rootName, blockKey, nil)
		if err != nil {
			return nil, fmt.Errorf("collections: semantic-stream-v1 sampled block layout audit read %x: %w", blockKey, err)
		}
		if !found {
			return nil, fmt.Errorf("collections: semantic-stream-v1 retained block %x missing", blockKey)
		}
		if err := collector.addBlock(block); err != nil {
			return nil, fmt.Errorf("collections: semantic-stream-v1 sampled block layout audit %x: %w", blockKey, err)
		}
	}
	paths := make(map[string]struct{}, len(collector.paths))
	for pathKey := range collector.paths {
		paths[pathKey] = struct{}{}
	}
	return paths, nil
}

type semanticStreamBlockIDAllocatorState struct {
	mu     sync.Mutex
	seeded atomic.Bool
	next   atomic.Uint64
}

type columnRetainedSemanticStreamBlockIDAllocator func(count int) (uint64, error)

func (c *Collection) semanticStreamBlockIDState() *semanticStreamBlockIDAllocatorState {
	if c == nil {
		return nil
	}
	if c.writeDomain != nil && c.writeDomain.schemaCoordinator != nil {
		return &c.writeDomain.schemaCoordinator.semanticStreamBlockIDs
	}
	if c.nativeSchemaCoordinator != nil {
		return &c.nativeSchemaCoordinator.semanticStreamBlockIDs
	}
	if coord := collectionSchemaCoordinatorForDBCollection(c.db, c.name); coord != nil {
		return &coord.semanticStreamBlockIDs
	}
	return &c.semanticStreamBlockIDFallback
}

func (c *Collection) semanticStreamBlockIDAllocator(snap *backenddb.Snapshot, catalog *collectionCatalog) columnRetainedSemanticStreamBlockIDAllocator {
	if c == nil {
		return nil
	}
	return func(count int) (uint64, error) {
		return c.allocateSemanticStreamBlockIDs(snap, catalog, count)
	}
}

func (c *Collection) allocateSemanticStreamBlockIDs(snap *backenddb.Snapshot, catalog *collectionCatalog, count int) (uint64, error) {
	if count <= 0 {
		return 0, nil
	}
	state := c.semanticStreamBlockIDState()
	if state == nil {
		return 0, nil
	}
	if err := c.ensureSemanticStreamBlockIDSeeded(state, snap, catalog); err != nil {
		return 0, err
	}
	end := state.next.Add(uint64(count))
	return end - uint64(count) + 1, nil
}

func (c *Collection) ensureSemanticStreamBlockIDSeeded(state *semanticStreamBlockIDAllocatorState, snap *backenddb.Snapshot, catalog *collectionCatalog) error {
	if c == nil || state == nil || state.seeded.Load() {
		return nil
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.seeded.Load() {
		return nil
	}
	var ownedSnap *backenddb.Snapshot
	if snap == nil || catalog == nil {
		if c.db == nil {
			state.seeded.Store(true)
			return nil
		}
		ownedSnap = c.db.AcquireSnapshot()
		if ownedSnap == nil {
			return backenddb.ErrClosed
		}
		defer func() { _ = ownedSnap.Close() }()
		var err error
		catalog, err = c.catalogForSnapshot(ownedSnap)
		if err != nil {
			return err
		}
		if catalog == nil {
			return errCollectionNotFound
		}
		snap = ownedSnap
	}
	var maxID uint64
	rootName := collectionRetainedSemanticStreamRootName(catalog.meta.Name)
	it, err := collectionReverseIteratorAtCatalogRoot(snap, catalog, rootName, nil, nil, true)
	if err != nil {
		return err
	}
	if it != nil {
		defer func() { _ = it.Close() }()
		for ; it.Valid(); it.Next() {
			key := it.UnsafeKey()
			if len(key) == columnRetainedSemanticStreamV2BlockKeySize {
				maxID = binary.BigEndian.Uint64(key)
				break
			}
		}
		if err := it.Error(); err != nil {
			return err
		}
	}
	state.next.Store(maxID)
	state.seeded.Store(true)
	return nil
}

func prepareColumnRetainedPayloadInsertBatchStorageDocuments(cfg ColumnStoreConfig, documents [][]byte, fallback templateV1Resolver) (columnRetainedPayloadStorageDocuments, error) {
	return prepareColumnRetainedPayloadInsertBatchStorageDocumentsWithIDsAndAllocator(cfg, nil, documents, fallback, nil)
}

func prepareColumnRetainedPayloadInsertBatchStorageDocumentsWithIDs(cfg ColumnStoreConfig, ids, documents [][]byte, fallback templateV1Resolver) (columnRetainedPayloadStorageDocuments, error) {
	return prepareColumnRetainedPayloadInsertBatchStorageDocumentsWithIDsAndAllocator(cfg, ids, documents, fallback, nil)
}

func prepareColumnRetainedPayloadInsertBatchStorageDocumentsWithIDsAndAllocator(cfg ColumnStoreConfig, ids, documents [][]byte, fallback templateV1Resolver, alloc columnRetainedSemanticStreamBlockIDAllocator) (columnRetainedPayloadStorageDocuments, error) {
	if cfg.RetainedPayload == ColumnRetainedPayloadNonColumn &&
		columnRetainedPayloadEffectiveEncoding(&cfg) == ColumnRetainedPayloadEncodingSemanticStreamV1 {
		return prepareColumnRetainedSemanticStreamV1StorageDocumentsWithIDsBudgetAndAllocator(cfg, ids, documents, 0, alloc)
	}
	return prepareColumnRetainedPayloadStorageDocuments(cfg, documents, fallback)
}

func prepareColumnRetainedSemanticStreamV1StorageDocuments(cfg ColumnStoreConfig, documents [][]byte) (columnRetainedPayloadStorageDocuments, error) {
	return prepareColumnRetainedSemanticStreamV1StorageDocumentsWithIDs(cfg, nil, documents)
}

func prepareColumnRetainedSemanticStreamV1StorageDocumentsWithIDs(cfg ColumnStoreConfig, ids, documents [][]byte) (columnRetainedPayloadStorageDocuments, error) {
	return prepareColumnRetainedSemanticStreamV1StorageDocumentsWithIDsBudget(cfg, ids, documents, 0)
}

// The budgeted variant is used only by the owned prepared-insert API. The
// ordinary insert path keeps its existing worker and allocation behavior.
func prepareColumnRetainedSemanticStreamV1StorageDocumentsWithIDsBudget(cfg ColumnStoreConfig, ids, documents [][]byte, maxOwnedBytes int64) (columnRetainedPayloadStorageDocuments, error) {
	return prepareColumnRetainedSemanticStreamV1StorageDocumentsWithIDsBudgetAndAllocator(cfg, ids, documents, maxOwnedBytes, nil)
}

func prepareColumnRetainedSemanticStreamV1StorageDocumentsWithIDsBudgetAndAllocator(cfg ColumnStoreConfig, ids, documents [][]byte, maxOwnedBytes int64, alloc columnRetainedSemanticStreamBlockIDAllocator) (columnRetainedPayloadStorageDocuments, error) {
	return prepareColumnRetainedSemanticStreamV1StorageDocumentsWithIDsConstructionWithAllocator(cfg, ids, documents, maxOwnedBytes, false, alloc)
}

// Partition the original preparation credit before either collection or encoding.
// Local native construction owns each block serially under one receipt.
func columnRetainedSemanticStreamV1BlockBudgets(ids, documents [][]byte, maxOwnedBytes int64, localScratch bool) ([]int64, error) {
	var blockBudgets []int64
	if maxOwnedBytes > 0 {
		blockCount := (len(documents) + columnRetainedSemanticStreamV1BlockRows - 1) / columnRetainedSemanticStreamV1BlockRows
		blockBudgets = make([]int64, blockCount)
		// Reserve both retained output and transient encoder space before any
		// block worker starts. The input itself is charged by the caller.
		remaining := maxOwnedBytes - preparedInsertInputBytes(ids, documents) - int64(len(documents))*preparedSemanticStreamBatchHeaderBytesPerRow - preparedSemanticStreamBatchReserveBytes
		if remaining <= 0 {
			return nil, fmt.Errorf("%w: insufficient semantic preparation budget", ErrPreparedInsertResourceLimit)
		}
		for blockIdx := range blockBudgets {
			// Workers may run concurrently, so partition the available credit
			// instead of granting each worker the full request limit. The
			// block itself checks its source-derived fixed reserve before work.
			budget := remaining / int64(len(blockBudgets)-blockIdx)
			if localScratch {
				budget = remaining
			}
			if budget <= 0 {
				return nil, fmt.Errorf("%w: no credit for retained block %d", ErrPreparedInsertResourceLimit, blockIdx)
			}
			blockBudgets[blockIdx] = budget
			if !localScratch {
				remaining -= budget
			}
		}
	}
	return blockBudgets, nil
}

// Captured native construction uses the identical format and encoder policy,
// but owns scratch locally and runs blocks serially under one original receipt.
func prepareColumnRetainedSemanticStreamV1StorageDocumentsWithIDsConstruction(cfg ColumnStoreConfig, ids, documents [][]byte, maxOwnedBytes int64, localScratch bool) (columnRetainedPayloadStorageDocuments, error) {
	return prepareColumnRetainedSemanticStreamV1StorageDocumentsWithIDsConstructionWithAllocator(cfg, ids, documents, maxOwnedBytes, localScratch, nil)
}

func prepareColumnRetainedSemanticStreamV1StorageDocumentsWithIDsConstructionWithAllocator(cfg ColumnStoreConfig, ids, documents [][]byte, maxOwnedBytes int64, localScratch bool, alloc columnRetainedSemanticStreamBlockIDAllocator) (columnRetainedPayloadStorageDocuments, error) {
	return prepareColumnRetainedSemanticStreamV1StorageDocumentsWithIDsConstructionWithAllocatorAndWorkers(cfg, ids, documents, maxOwnedBytes, localScratch, 0, alloc)
}

type columnRetainedSemanticStreamV1PrepareOptions struct {
	trustedValidJSON       bool
	allProjectedDeclared   bool
	preDecodedDeclaredRows []columnDeclaredRow
	preDecodedValueSlabs   [][]columnDeclaredValue
}

func prepareColumnRetainedSemanticStreamV1StorageDocumentsWithIDsConstructionWithAllocatorAndWorkers(cfg ColumnStoreConfig, ids, documents [][]byte, maxOwnedBytes int64, localScratch bool, maxWorkers int, alloc columnRetainedSemanticStreamBlockIDAllocator) (columnRetainedPayloadStorageDocuments, error) {
	return prepareColumnRetainedSemanticStreamV1StorageDocumentsWithIDsConstructionOptions(
		cfg, ids, documents, maxOwnedBytes, localScratch, maxWorkers, alloc, columnRetainedSemanticStreamV1PrepareOptions{},
	)
}

func encodeColumnRetainedSemanticStreamV1EmptyRawBlock(rows int) []byte {
	out := make([]byte, 0, len(columnRetainedSemanticStreamV1BlockMagic)+binary.MaxVarintLen64+1)
	out = append(out, columnRetainedSemanticStreamV1BlockMagic...)
	out = binary.AppendUvarint(out, uint64(rows))
	out = append(out, 0)
	return out
}

func prepareColumnRetainedSemanticStreamV1EmptyBlocksWithPreDecoded(
	ids [][]byte,
	localScratch bool,
	alloc columnRetainedSemanticStreamBlockIDAllocator,
	opts columnRetainedSemanticStreamV1PrepareOptions,
) (columnRetainedPayloadStorageDocuments, error) {
	rowCount := len(ids)
	out := columnRetainedPayloadStorageDocuments{
		documents:          make([][]byte, rowCount),
		declaredRows:       opts.preDecodedDeclaredRows,
		declaredValueSlabs: opts.preDecodedValueSlabs,
		declaredRowsReady:  true,
	}
	if rowCount == 0 {
		return out, nil
	}
	blockCount := (rowCount + columnRetainedSemanticStreamV1BlockRows - 1) / columnRetainedSemanticStreamV1BlockRows
	var firstBlockID uint64
	if !localScratch || alloc != nil {
		if alloc != nil {
			var err error
			firstBlockID, err = alloc(blockCount)
			if err != nil {
				return columnRetainedPayloadStorageDocuments{}, err
			}
		} else {
			firstBlockID = 1
		}
	}
	tableStart := time.Now()
	blockTable := newCollectionRunTable(blockCount)
	var fullEmptyBlock []byte
	for blockIdx := 0; blockIdx < blockCount; blockIdx++ {
		start := blockIdx * columnRetainedSemanticStreamV1BlockRows
		end := start + columnRetainedSemanticStreamV1BlockRows
		if end > rowCount {
			end = rowCount
		}
		rows := end - start
		var block []byte
		if rows == columnRetainedSemanticStreamV1BlockRows {
			if fullEmptyBlock == nil {
				fullEmptyBlock = encodeColumnRetainedSemanticStreamV1EmptyRawBlock(rows)
			}
			block = fullEmptyBlock
		} else {
			block = encodeColumnRetainedSemanticStreamV1EmptyRawBlock(rows)
		}
		var blockKey []byte
		var locatorArena []byte
		if firstBlockID != 0 {
			blockKey = make([]byte, columnRetainedSemanticStreamV2BlockKeySize)
			binary.BigEndian.PutUint64(blockKey, firstBlockID+uint64(blockIdx))
			locatorArena = make([]byte, 0, columnRetainedSemanticStreamV2LocatorBlockArenaCapacity(rows))
		} else {
			sum := sha256.Sum256(block)
			blockKey = append([]byte(nil), sum[:]...)
			locatorArena = make([]byte, 0, columnRetainedSemanticStreamV1LocatorBlockArenaCapacity(rows))
		}
		for row := 0; row < rows; row++ {
			locStart := len(locatorArena)
			locatorArena = appendColumnRetainedSemanticStreamV1Locator(locatorArena, blockKey, uint64(row))
			out.documents[start+row] = locatorArena[locStart:len(locatorArena):len(locatorArena)]
		}
		if localScratch {
			blockTable.(*memtable.AppendOnly).SetEntryBorrowValue(blockKey, block, page.ValuePtr{}, 0)
		} else {
			setCollectionRunValue(blockTable, blockKey, block)
		}
	}
	blockTable.Freeze()
	out.semanticStreamBlocks = blockTable
	out.semanticStreamPrepareMetrics = columnRetainedSemanticStreamV1PrepareMetrics{
		WorkerCount: 1,
		TableBuild:  time.Since(tableStart),
	}
	return out, nil
}

func prepareColumnRetainedSemanticStreamV1StorageDocumentsWithIDsConstructionOptions(cfg ColumnStoreConfig, ids, documents [][]byte, maxOwnedBytes int64, localScratch bool, maxWorkers int, alloc columnRetainedSemanticStreamBlockIDAllocator, opts columnRetainedSemanticStreamV1PrepareOptions) (columnRetainedPayloadStorageDocuments, error) {
	hasPreDecoded := len(opts.preDecodedDeclaredRows) > 0 && len(opts.preDecodedDeclaredRows) == len(ids)
	if hasPreDecoded && opts.allProjectedDeclared && maxOwnedBytes == 0 {
		return prepareColumnRetainedSemanticStreamV1EmptyBlocksWithPreDecoded(ids, localScratch, alloc, opts)
	}
	blockBudgets, err := columnRetainedSemanticStreamV1BlockBudgets(ids, documents, maxOwnedBytes, localScratch)
	if err != nil {
		return columnRetainedPayloadStorageDocuments{}, err
	}
	out := columnRetainedPayloadStorageDocuments{
		documents: make([][]byte, len(documents)),
	}
	if len(documents) == 0 {
		return out, nil
	}
	var metrics columnRetainedSemanticStreamV1PrepareMetrics
	rootPlan, useRootFastPath := columnRetainedSemanticStreamV1RootFastPathPlanForConfig(cfg, ids, len(documents))
	declaredPathTrie, useSemanticParserDeclaredRows := columnRetainedSemanticStreamV1DeclaredPathTrieForConfig(cfg, ids, len(documents))
	if blockBudgets != nil {
		// The fallback below extracts the entire declared batch before the
		// bounded block cursor runs. Never enter it from the prepared lane,
		// including when this helper is called without the public API guard.
		if !useSemanticParserDeclaredRows {
			return columnRetainedPayloadStorageDocuments{}, fmt.Errorf("%w: prepared declared rows require the bounded semantic cursor", ErrPreparedInsertIneligible)
		}
		// The structural cursor enforces prepared-only depth and descriptor
		// limits. The root fast path can recurse through arbitrary nested JSON.
		useRootFastPath = false
	}
	if hasPreDecoded && len(opts.preDecodedDeclaredRows) == len(documents) {
		out.declaredRows = opts.preDecodedDeclaredRows
		out.declaredValueSlabs = opts.preDecodedValueSlabs
		out.declaredRowsReady = true
		rootPlan.declaredRowsReady = false
		useSemanticParserDeclaredRows = false
		declaredPathTrie = nil
	} else if useRootFastPath && rootPlan.declaredRowsReady {
		out.declaredRows = make([]columnDeclaredRow, len(documents))
		out.declaredRowsReady = true
		useSemanticParserDeclaredRows = false
	} else if useSemanticParserDeclaredRows {
		out.declaredRows = make([]columnDeclaredRow, len(documents))
		out.declaredRowsReady = true
	} else if ids != nil && len(ids) == len(documents) {
		// Keep semantic-stream retained encoding unchanged while preparing
		// declared rows early enough for column publish to reuse them.
		declaredStart := time.Now()
		rows, err := prepareColumnRetainedSemanticStreamV1DeclaredRowsFromJSONDocuments(cfg, ids, documents)
		if err != nil {
			return columnRetainedPayloadStorageDocuments{}, err
		}
		metrics.DeclaredRowPrepare = time.Since(declaredStart)
		out.declaredRows = rows
		out.declaredRowsReady = true
	}
	retainedSkipTrie := columnRetainedSemanticStreamV1RetainedSkipTrieForConfig(cfg)
	blockCount := (len(documents) + columnRetainedSemanticStreamV1BlockRows - 1) / columnRetainedSemanticStreamV1BlockRows
	workers := columnRetainedSemanticStreamV1PrepareWorkers(blockCount)
	if maxWorkers > 0 && workers > maxWorkers {
		workers = maxWorkers
	}
	if localScratch {
		workers = 1
	}
	var firstBlockID uint64
	if !localScratch || alloc != nil {
		if alloc != nil {
			firstBlockID, err = alloc(blockCount)
			if err != nil {
				return columnRetainedPayloadStorageDocuments{}, err
			}
		} else {
			firstBlockID = 1
		}
	}
	var perm []int
	if !localScratch && len(documents) > columnRetainedSemanticStreamV1BlockRows {
		perm = columnRetainedSemanticStreamV1ClusterPermutation(cfg, documents, workers)
	}
	preparedBlocks := make([]columnRetainedSemanticStreamV1PreparedBlock, blockCount)
	prepareBlock := func(blockIdx int) error {
		start := blockIdx * columnRetainedSemanticStreamV1BlockRows
		end := start + columnRetainedSemanticStreamV1BlockRows
		if end > len(documents) {
			end = len(documents)
		}
		var blockID uint64
		if firstBlockID != 0 {
			blockID = firstBlockID + uint64(blockIdx)
		}
		blockIDs := ids
		blockDocs := documents
		blockStart := start
		blockEnd := end
		if perm != nil {
			rows := end - start
			blockDocs = make([][]byte, rows)
			if ids != nil {
				blockIDs = make([][]byte, rows)
				for r := 0; r < rows; r++ {
					origIdx := perm[start+r]
					blockIDs[r] = ids[origIdx]
					blockDocs[r] = documents[origIdx]
				}
			} else {
				for r := 0; r < rows; r++ {
					blockDocs[r] = documents[perm[start+r]]
				}
			}
			blockStart = 0
			blockEnd = rows
		}
		prepared, err := prepareColumnRetainedSemanticStreamV1StorageBlockWithIDsConstructionAndBlockIDTrusted(
			cfg,
			blockIDs,
			blockDocs,
			blockStart,
			blockEnd,
			rootPlan,
			useRootFastPath,
			retainedSkipTrie,
			declaredPathTrie,
			useSemanticParserDeclaredRows,
			func() int64 {
				if blockBudgets != nil {
					return blockBudgets[blockIdx]
				}
				return 0
			}(),
			localScratch,
			blockID,
			opts.trustedValidJSON,
		)
		if err != nil {
			return err
		}
		prepared.start = start
		preparedBlocks[blockIdx] = prepared
		return nil
	}
	metrics.WorkerCount = workers
	blockPrepareStart := time.Now()
	if workers > 1 {
		if err := columnRetainedSemanticStreamV1RunPrepareWorkers(blockCount, workers, prepareBlock); err != nil {
			return columnRetainedPayloadStorageDocuments{}, err
		}
	} else {
		for blockIdx := 0; blockIdx < blockCount; blockIdx++ {
			if err := prepareBlock(blockIdx); err != nil {
				return columnRetainedPayloadStorageDocuments{}, err
			}
		}
	}
	metrics.BlockPrepareWall = time.Since(blockPrepareStart)
	for blockIdx := range preparedBlocks {
		metrics.add(preparedBlocks[blockIdx].metrics)
	}
	tableStart := time.Now()
	blockTable := newCollectionRunTable(blockCount)
	for blockIdx := range preparedBlocks {
		prepared := preparedBlocks[blockIdx]
		out.declaredStringBackingBytes += prepared.declaredStringBackingBytes
		if perm == nil {
			copy(out.documents[prepared.start:prepared.start+prepared.rows], prepared.locators)
			if len(prepared.declared) > 0 {
				copy(out.declaredRows[prepared.start:prepared.start+prepared.rows], prepared.declared)
				if len(prepared.declaredValues) > 0 {
					out.declaredValueSlabs = append(out.declaredValueSlabs, prepared.declaredValues)
				}
			}
		} else {
			for r := 0; r < prepared.rows; r++ {
				out.documents[perm[prepared.start+r]] = prepared.locators[r]
			}
			if len(prepared.declared) > 0 {
				for r := 0; r < prepared.rows; r++ {
					out.declaredRows[perm[prepared.start+r]] = prepared.declared[r]
				}
				if len(prepared.declaredValues) > 0 {
					out.declaredValueSlabs = append(out.declaredValueSlabs, prepared.declaredValues)
				}
			}
		}
		if localScratch {
			// The immutable encoded block already belongs to this construction
			// receipt. Borrow it instead of introducing a pooled value arena.
			blockTable.(*memtable.AppendOnly).SetEntryBorrowValue(prepared.blockKey, prepared.block, page.ValuePtr{}, 0)
		} else {
			setCollectionRunValue(blockTable, prepared.blockKey, prepared.block)
		}
	}
	blockTable.Freeze()
	out.semanticStreamBlocks = blockTable
	metrics.TableBuild = time.Since(tableStart)
	out.semanticStreamPrepareMetrics = metrics
	return out, nil
}

func columnRetainedSemanticStreamV1PrepareWorkers(blocks int) int {
	if blocks < 2 {
		return 1
	}
	procs := runtime.GOMAXPROCS(0)
	if procs <= 1 {
		return 1
	}
	workers := min(blocks, procs)
	if workers < 2 {
		return 1
	}
	return workers
}

func columnRetainedSemanticStreamV1RunPrepareWorkers(blocks, workers int, runBlock func(blockIdx int) error) error {
	jobs := make(chan int)
	errs := make(chan error, workers)
	var wg sync.WaitGroup
	for worker := 0; worker < workers; worker++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for blockIdx := range jobs {
				if err := runBlock(blockIdx); err != nil {
					select {
					case errs <- err:
					default:
					}
				}
			}
		}()
	}
	for blockIdx := 0; blockIdx < blocks; blockIdx++ {
		jobs <- blockIdx
	}
	close(jobs)
	wg.Wait()
	select {
	case err := <-errs:
		return err
	default:
		return nil
	}
}

// Reserve the buffers whose maximum size follows directly from the admitted
// source and the prepared cursor's structural ceilings. The remaining block
// credit is debited at each new map/path/string and entry-header growth.
func preparedSemanticStreamBlockFixedReserve(ids, documents [][]byte, columns int) int64 {
	var sourceBytes, idBytes int64
	maxDocumentBytes := 0
	for i, document := range documents {
		sourceBytes += int64(len(document))
		idBytes += int64(len(ids[i]))
		maxDocumentBytes = max(maxDocumentBytes, len(document))
	}
	// Pinned snissn/compress SpeedFastest uses 64 KiB blocks. The extra
	// fourteen bytes cover its CRC-free frame header in MaxEncodedSize.
	const zstdAccountingBlockBytes = 1 << 16
	rawMaximum := sourceBytes +
		int64(preparedSemanticStreamMaxBlockPaths*preparedSemanticStreamMaxPathBytes) +
		int64(preparedSemanticStreamMaxBlockEntries*7) + 64
	compressedMaximum := rawMaximum + 3*(rawMaximum/zstdAccountingBlockBytes+1) + 14
	rawCapacity := rawMaximum + int64(columnRetainedSemanticStreamV1RawBlockScratchGrowthSlack(int(rawMaximum)))
	// A pooled raw buffer (at most 8 MiB) can coexist with a new raw buffer;
	// an append-grown compressed output can hold old and replacement backing.
	// Go 1.26 grows byte slices to at most twice the requested length before
	// allocator rounding (at most 32 KiB for small objects, one 8 KiB page
	// for large ones). Allow three encoded maxima plus 64 KiB of rounding and
	// the exact stored wrapper while both raw buffers coexist.
	outputPeak := int64(columnRetainedSemanticStreamV1RawBlockScratchMaxRetainedBytes) +
		rawCapacity + 4*compressedMaximum + 64<<10 +
		int64(len(columnRetainedSemanticStreamV1BlockZSTDMagic)+binary.MaxVarintLen64)
	// Cursor descriptor slices can hold old and replacement backing. Nested
	// object collector slices total at most one document's descriptor count.
	cursorPeak := int64(preparedSemanticStreamMaxCursorDescriptors) *
		(4*int64(unsafe.Sizeof(columnRetainedSemanticStreamV1JSONCursorNode{})) +
			4*int64(unsafe.Sizeof(columnRetainedSemanticStreamV1JSONCursorMember{})) + 256)
	declaredValueCap := columnDeclaredValueSlabAllocCap(len(documents) * columns)
	declaredPeak := int64(len(documents))*int64(unsafe.Sizeof(columnDeclaredRow{})) +
		int64(declaredValueCap)*int64(unsafe.Sizeof(columnDeclaredValue{})) +
		idBytes + 2*int64(maxDocumentBytes)
	locatorPeak := int64(columnRetainedSemanticStreamV1LocatorBlockArenaCapacity(len(documents))) +
		int64(len(documents))*int64(unsafe.Sizeof([]byte{})) + sha256.Size
	keysAndSmallObjects := int64(preparedSemanticStreamMaxBlockPaths)*2*int64(unsafe.Sizeof("")) +
		2*preparedSemanticStreamMaxKeyBytes + 4<<10
	return outputPeak + cursorPeak + declaredPeak + locatorPeak + keysAndSmallObjects + preparedSemanticStreamEncoderReserveBytes
}

func prepareColumnRetainedSemanticStreamV1StorageBlockWithIDs(
	cfg ColumnStoreConfig,
	ids, documents [][]byte,
	start, end int,
	rootPlan columnRetainedSemanticStreamV1RootFastPathPlan,
	useRootFastPath bool,
	retainedSkipTrie *columnRetainedSemanticStreamV1RetainedSkipTrie,
	declaredPathTrie *columnRetainedSemanticStreamV1DeclaredPathTrie,
	useSemanticParserDeclaredRows bool,
	blockBudget int64,
) (columnRetainedSemanticStreamV1PreparedBlock, error) {
	return prepareColumnRetainedSemanticStreamV1StorageBlockWithIDsConstruction(cfg, ids, documents, start, end, rootPlan, useRootFastPath, retainedSkipTrie, declaredPathTrie, useSemanticParserDeclaredRows, blockBudget, false)
}

func prepareColumnRetainedSemanticStreamV1StorageBlockWithIDsConstruction(
	cfg ColumnStoreConfig, ids, documents [][]byte, start, end int,
	rootPlan columnRetainedSemanticStreamV1RootFastPathPlan, useRootFastPath bool,
	retainedSkipTrie *columnRetainedSemanticStreamV1RetainedSkipTrie,
	declaredPathTrie *columnRetainedSemanticStreamV1DeclaredPathTrie,
	useSemanticParserDeclaredRows bool, blockBudget int64, localScratch bool,
) (columnRetainedSemanticStreamV1PreparedBlock, error) {
	return prepareColumnRetainedSemanticStreamV1StorageBlockWithIDsConstructionAndBlockID(
		cfg, ids, documents, start, end, rootPlan, useRootFastPath,
		retainedSkipTrie, declaredPathTrie, useSemanticParserDeclaredRows, blockBudget, localScratch, 0,
	)
}

func prepareColumnRetainedSemanticStreamV1StorageBlockWithIDsConstructionAndBlockID(
	cfg ColumnStoreConfig, ids, documents [][]byte, start, end int,
	rootPlan columnRetainedSemanticStreamV1RootFastPathPlan, useRootFastPath bool,
	retainedSkipTrie *columnRetainedSemanticStreamV1RetainedSkipTrie,
	declaredPathTrie *columnRetainedSemanticStreamV1DeclaredPathTrie,
	useSemanticParserDeclaredRows bool, blockBudget int64, localScratch bool, blockID uint64,
) (columnRetainedSemanticStreamV1PreparedBlock, error) {
	return prepareColumnRetainedSemanticStreamV1StorageBlockWithIDsConstructionAndBlockIDTrusted(
		cfg, ids, documents, start, end, rootPlan, useRootFastPath,
		retainedSkipTrie, declaredPathTrie, useSemanticParserDeclaredRows, blockBudget, localScratch, blockID, false,
	)
}

func prepareColumnRetainedSemanticStreamV1StorageBlockWithIDsConstructionAndBlockIDTrusted(
	cfg ColumnStoreConfig, ids, documents [][]byte, start, end int,
	rootPlan columnRetainedSemanticStreamV1RootFastPathPlan, useRootFastPath bool,
	retainedSkipTrie *columnRetainedSemanticStreamV1RetainedSkipTrie,
	declaredPathTrie *columnRetainedSemanticStreamV1DeclaredPathTrie,
	useSemanticParserDeclaredRows bool, blockBudget int64, localScratch bool, blockID uint64,
	trustedValidJSON bool,
) (columnRetainedSemanticStreamV1PreparedBlock, error) {
	prepared, streams, checkedRawHint, err := collectColumnRetainedSemanticStreamV1StorageBlockWithIDsConstructionTrusted(
		cfg, ids, documents, start, end, rootPlan, useRootFastPath,
		retainedSkipTrie, declaredPathTrie, useSemanticParserDeclaredRows, blockBudget, localScratch, trustedValidJSON,
	)
	if err != nil {
		return columnRetainedSemanticStreamV1PreparedBlock{}, err
	}
	defer streams.release()
	rows := prepared.rows
	encoderStart := time.Now()
	storedBlockEncoder, err := newColumnRetainedSemanticStreamV1StoredBlockEncoderForCompression(cfg.TypedColumnSectionCompression, localScratch)
	if err != nil {
		return columnRetainedSemanticStreamV1PreparedBlock{}, err
	}
	if blockBudget > 0 {
		// Reuse a pooled buffer whenever its capacity fits within a bounded
		// window of this block's hint and budget; rare uncompressed fallbacks
		// copy out if the pooled buffer is oversized.
		maxReuseCap := max(2*(checkedRawHint+columnRetainedSemanticStreamV1RawBlockScratchGrowthSlack(checkedRawHint)), checkedRawHint+(256<<10))
		if cap(storedBlockEncoder.rawBlockScratch) > maxReuseCap || int64(cap(storedBlockEncoder.rawBlockScratch)) > blockBudget/2 {
			putColumnRetainedSemanticStreamV1RawBlockScratch(storedBlockEncoder.rawBlockScratch)
			storedBlockEncoder.rawBlockScratch = nil
		}
		storedBlockEncoder.outputBudget = blockBudget
	}
	prepared.metrics.BlockEncoderSetup = time.Since(encoderStart)
	defer storedBlockEncoder.close()
	block, rawEncode, storedEncode, err := encodeColumnRetainedSemanticStreamV1BlockFromStreamsWithEncoderMeasured(rows, streams, storedBlockEncoder)
	if err != nil {
		return columnRetainedSemanticStreamV1PreparedBlock{}, err
	}
	prepared.metrics.BlockRawEncode = rawEncode
	prepared.metrics.BlockStoredEncode = storedEncode
	finalizeStart := time.Now()
	var blockKey []byte
	var locatorArena []byte
	if blockID != 0 {
		blockKey = make([]byte, columnRetainedSemanticStreamV2BlockKeySize)
		binary.BigEndian.PutUint64(blockKey, blockID)
		locatorArena = make([]byte, 0, columnRetainedSemanticStreamV2LocatorBlockArenaCapacity(rows))
	} else {
		sum := sha256.Sum256(block)
		blockKey = append([]byte(nil), sum[:]...)
		locatorArena = make([]byte, 0, columnRetainedSemanticStreamV1LocatorBlockArenaCapacity(rows))
	}
	locators := make([][]byte, rows)
	for row := 0; row < rows; row++ {
		locatorStart := len(locatorArena)
		locatorArena = appendColumnRetainedSemanticStreamV1Locator(locatorArena, blockKey, uint64(row))
		locators[row] = locatorArena[locatorStart:len(locatorArena):len(locatorArena)]
	}
	prepared.metrics.BlockFinalize = time.Since(finalizeStart)
	prepared.blockKey = blockKey
	prepared.block = block
	prepared.locators = locators
	if blockBudget > 0 && preparedSemanticStreamBlockBackingBytes(prepared) > blockBudget-preparedSemanticStreamEncoderReserveBytes {
		return columnRetainedSemanticStreamV1PreparedBlock{}, fmt.Errorf("%w: retained block %d exceeds output budget", ErrPreparedInsertResourceLimit, start)
	}
	return prepared, nil
}

// Collect through the original parser, declared extraction, emission quotas and
// raw-size guard. Callers either encode this collected block or discard it before
// releasing the same receipt; collection never constructs an encoded carrier.
func collectColumnRetainedSemanticStreamV1StorageBlockWithIDsConstruction(
	cfg ColumnStoreConfig, ids, documents [][]byte, start, end int,
	rootPlan columnRetainedSemanticStreamV1RootFastPathPlan, useRootFastPath bool,
	retainedSkipTrie *columnRetainedSemanticStreamV1RetainedSkipTrie,
	declaredPathTrie *columnRetainedSemanticStreamV1DeclaredPathTrie,
	useSemanticParserDeclaredRows bool, blockBudget int64, localScratch bool,
) (columnRetainedSemanticStreamV1PreparedBlock, *columnRetainedSemanticStreamStreams, int, error) {
	return collectColumnRetainedSemanticStreamV1StorageBlockWithIDsConstructionTrusted(
		cfg, ids, documents, start, end, rootPlan, useRootFastPath,
		retainedSkipTrie, declaredPathTrie, useSemanticParserDeclaredRows, blockBudget, localScratch, false,
	)
}

func collectColumnRetainedSemanticStreamV1StorageBlockWithIDsConstructionTrusted(
	cfg ColumnStoreConfig, ids, documents [][]byte, start, end int,
	rootPlan columnRetainedSemanticStreamV1RootFastPathPlan, useRootFastPath bool,
	retainedSkipTrie *columnRetainedSemanticStreamV1RetainedSkipTrie,
	declaredPathTrie *columnRetainedSemanticStreamV1DeclaredPathTrie,
	useSemanticParserDeclaredRows bool, blockBudget int64, localScratch bool,
	trustedValidJSON bool,
) (columnRetainedSemanticStreamV1PreparedBlock, *columnRetainedSemanticStreamStreams, int, error) {
	rows := end - start
	var quota *preparedSemanticStreamBlockQuota
	if blockBudget > 0 {
		fixed := preparedSemanticStreamBlockFixedReserve(ids[start:end], documents[start:end], len(cfg.Columns))
		if localScratch {
			fixed -= columnRetainedSemanticStreamV1RawBlockScratchMaxRetainedBytes
		}
		if fixed > blockBudget {
			return columnRetainedSemanticStreamV1PreparedBlock{}, nil, 0, fmt.Errorf("%w: retained block fixed reserve %d exceeds credit %d", ErrPreparedInsertResourceLimit, fixed, blockBudget)
		}
		quota = &preparedSemanticStreamBlockQuota{limit: blockBudget - fixed}
	}
	streamEntryCapacity := rows
	if blockBudget > 0 {
		// A rare path in a prepared batch must not reserve all 4096 rows.
		// Growth then tracks values actually seen for that path.
		streamEntryCapacity = 0
	}
	var metrics columnRetainedSemanticStreamV1PrepareMetrics
	streams := newColumnRetainedSemanticStreamStreams()
	streams.localScratch = localScratch
	streamsReturned := false
	defer func() {
		if !streamsReturned {
			streams.release()
		}
	}()
	if blockBudget > 0 {
		streams.quota = quota
		streams.maxPaths = preparedSemanticStreamMaxBlockPaths
		streams.maxPathBytes = preparedSemanticStreamMaxPathBytes
		streams.maxEntries = preparedSemanticStreamMaxBlockEntries
		streams.maxEntryHeaderBytes = preparedSemanticStreamMaxEntryHeaderBytes
	} else {
		streams.sourceDocs = documents[start:end]
	}
	pathInterner := &columnRetainedSemanticStreamV1PathSegmentInterner{}
	if blockBudget > 0 {
		pathInterner.quota = quota
		pathInterner.maxValues = preparedSemanticStreamMaxInternedSegments
		pathInterner.maxBytes = preparedSemanticStreamMaxInternedKeyBytes
	}
	// Only generic retained JSON needs the structural cursor. Keep the root
	// object fast path allocation-free.
	var jsonCursor *columnRetainedSemanticStreamV1JSONCursor
	var declaredStringInterner *columnDeclaredStringInterner
	var declaredRows []columnDeclaredRow
	var declaredValues []columnDeclaredValue
	var declaredRowIDBytes []byte
	if rootPlan.declaredRowsReady || useSemanticParserDeclaredRows {
		declaredStringInterner = acquireColumnDeclaredStringInterner(quota)
		defer declaredStringInterner.release()
		declaredRows = make([]columnDeclaredRow, rows)
		if !localScratch {
			declaredValues = acquireColumnDeclaredValueSlab(rows * len(cfg.Columns))
		} else {
			declaredValues = make([]columnDeclaredValue, rows*len(cfg.Columns))
		}
		declaredRowIDBytes = make([]byte, 0, columnRetainedSemanticStreamV1DeclaredRowIDArenaCapacity(ids[start:end]))
	}
	collectStart := time.Now()
	for row, i := 0, start; i < end; row, i = row+1, i+1 {
		if useRootFastPath {
			var declaredValuesDest []columnDeclaredValue
			if rootPlan.declaredRowsReady {
				valuesStart := row * len(cfg.Columns)
				declaredValuesDest = declaredValues[valuesStart : valuesStart+len(cfg.Columns) : valuesStart+len(cfg.Columns)]
			}
			values, err := collectColumnRetainedSemanticStreamV1RootFastPathDocumentTrusted(cfg, rootPlan, documents[i], uint64(row), streamEntryCapacity, streams, pathInterner, declaredValuesDest, declaredStringInterner, trustedValidJSON)
			if err != nil {
				return columnRetainedSemanticStreamV1PreparedBlock{}, nil, 0, fmt.Errorf("collections: semantic-stream-v1 retained row %d: %w", row, err)
			}
			if rootPlan.declaredRowsReady {
				idStart := len(declaredRowIDBytes)
				declaredRowIDBytes = append(declaredRowIDBytes, ids[i]...)
				declaredRows[row] = columnDeclaredRow{
					ID:     declaredRowIDBytes[idStart:len(declaredRowIDBytes):len(declaredRowIDBytes)],
					Values: values,
				}
			}
			continue
		}
		var declaredValuesDest []columnDeclaredValue
		if useSemanticParserDeclaredRows {
			valuesStart := row * len(cfg.Columns)
			declaredValuesDest = declaredValues[valuesStart : valuesStart+len(cfg.Columns) : valuesStart+len(cfg.Columns)]
		}
		if jsonCursor == nil {
			jsonCursor = &columnRetainedSemanticStreamV1JSONCursor{}
			if blockBudget > 0 {
				jsonCursor.maxDepth = preparedSemanticStreamMaxCursorDepth
				jsonCursor.maxDescriptors = preparedSemanticStreamMaxCursorDescriptors
				jsonCursor.maxKeyBytes = preparedSemanticStreamMaxKeyBytes
			}
		}
		values, err := collectColumnRetainedSemanticStreamV1JSONCursorDocument(cfg, retainedSkipTrie, documents[i], uint64(row), streamEntryCapacity, streams, pathInterner, declaredPathTrie, declaredValuesDest, declaredStringInterner, jsonCursor)
		if errors.Is(err, errColumnRetainedSemanticStreamV1JSONCursorDepth) || errors.Is(err, errColumnRetainedSemanticStreamV1JSONCursorScratch) {
			if blockBudget > 0 && !json.Valid(documents[i]) {
				if gjson.ValidBytes(documents[i]) {
					return columnRetainedSemanticStreamV1PreparedBlock{}, nil, 0, fmt.Errorf("%w: retained JSON row %d exceeds decoder nesting limit: %v", ErrPreparedInsertResourceLimit, row, err)
				}
				return columnRetainedSemanticStreamV1PreparedBlock{}, nil, 0, fmt.Errorf("collections: semantic-stream-v1 retained row %d: collections: invalid JSON document for column retained payload: invalid JSON", row)
			}
			// Bounded cursor parse errors occur before retained emission, so this
			// fallback cannot leave a partial stream behind. Hand deeper or wider
			// valid documents within the batch byte/admission budget to the
			// established collector while keeping streams/interner quotas and
			// block path/entry/output budgets strictly enforced.
			prevMaxPathBytes := streams.maxPathBytes
			if errors.Is(err, errColumnRetainedSemanticStreamV1JSONCursorDepth) {
				streams.maxPathBytes = 0
			}
			values, err = collectColumnRetainedSemanticStreamV1RetainedJSONParserDocumentTrusted(cfg, retainedSkipTrie, documents[i], uint64(row), streamEntryCapacity, streams, pathInterner, declaredPathTrie, declaredValuesDest, declaredStringInterner, trustedValidJSON)
			streams.maxPathBytes = prevMaxPathBytes
		}
		if err != nil {
			return columnRetainedSemanticStreamV1PreparedBlock{}, nil, 0, fmt.Errorf("collections: semantic-stream-v1 retained row %d: %w", row, err)
		}
		if useSemanticParserDeclaredRows {
			idStart := len(declaredRowIDBytes)
			declaredRowIDBytes = append(declaredRowIDBytes, ids[i]...)
			declaredRows[row] = columnDeclaredRow{
				ID:     declaredRowIDBytes[idStart:len(declaredRowIDBytes):len(declaredRowIDBytes)],
				Values: values,
			}
		}
	}
	metrics.BlockCollect = time.Since(collectStart)
	checkedRawHint := 0
	if blockBudget > 0 {
		// The raw and stored forms coexist while the block encoder runs.
		// Check the raw size before the encoder can allocate its raw buffer.
		keys := make([]string, 0, len(streams.byKey))
		for key := range streams.byKey {
			keys = append(keys, key)
		}
		// The encoder may coexist with raw, compressed, and copied output.
		checkedRawHint = columnRetainedSemanticStreamV1RawBlockSizeHint(rows, keys, streams)
		if int64(checkedRawHint) > (blockBudget-preparedSemanticStreamEncoderReserveBytes)/3 {
			return columnRetainedSemanticStreamV1PreparedBlock{}, nil, 0, fmt.Errorf("%w: retained block %d exceeds raw encoding budget", ErrPreparedInsertResourceLimit, start)
		}
	}
	streamsReturned = true
	return columnRetainedSemanticStreamV1PreparedBlock{
		start:                      start,
		rows:                       rows,
		declared:                   declaredRows,
		declaredValues:             declaredValues,
		declaredStringBackingBytes: declaredStringInterner.ownedStringBytes(),
		metrics:                    metrics,
	}, streams, checkedRawHint, nil
}

func preparedSemanticStreamBlockBackingBytes(block columnRetainedSemanticStreamV1PreparedBlock) int64 {
	bytes := int64(cap(block.block)+cap(block.blockKey)+cap(block.locators)*int(unsafe.Sizeof([]byte{}))+cap(block.declared)*int(unsafe.Sizeof(columnDeclaredRow{}))) + block.declaredStringBackingBytes
	for _, locator := range block.locators {
		bytes = saturatingAddNonNegativeInt64(bytes, int64(len(locator)))
	}
	for _, row := range block.declared {
		bytes = saturatingAddNonNegativeInt64(bytes, int64(cap(row.ID)+cap(row.Values)*int(unsafe.Sizeof(columnDeclaredValue{}))))
		for _, value := range row.Values {
			bytes = saturatingAddNonNegativeInt64(bytes, int64(cap(value.Float32Vector)*4+cap(value.DenseNumericVector)+cap(value.Uint32List)*4+cap(value.AdjacencyList)*4+cap(value.Bytes)+cap(value.StringBytes)))
		}
	}
	if tail := preparedDeclaredValueSlabTailBytes([][]columnDeclaredValue{block.declaredValues}); tail > 0 {
		bytes = saturatingAddNonNegativeInt64(bytes, tail)
	}
	return bytes
}

func prepareColumnRetainedSemanticStreamV1DeclaredRowsFromJSONDocuments(cfg ColumnStoreConfig, ids, documents [][]byte) ([]columnDeclaredRow, error) {
	docs := make([]columnWriteDocument, len(documents))
	for i := range documents {
		docs[i] = columnWriteDocument{ID: ids[i], Document: documents[i]}
	}
	rows, err := extractColumnDeclaredRowsFromJSONDocuments(cfg, docs)
	if err != nil {
		return nil, fmt.Errorf("collections: semantic-stream-v1 retained prepared declared rows: %w", err)
	}
	return rows, nil
}

func columnRetainedSemanticStreamV1DeclaredRowIDArenaCapacity(ids [][]byte) int {
	capacity := 0
	for _, id := range ids {
		capacity += len(id)
	}
	return capacity
}

func columnRetainedSemanticStreamV1RootFastPathPlanForConfig(cfg ColumnStoreConfig, ids [][]byte, documentCount int) (columnRetainedSemanticStreamV1RootFastPathPlan, bool) {
	plan := columnRetainedSemanticStreamV1RootFastPathPlan{
		declaredRowsReady: ids != nil && len(ids) == documentCount,
	}
	for colIdx, col := range cfg.Columns {
		if col.Path == "" || strings.Contains(col.Path, ".") {
			return columnRetainedSemanticStreamV1RootFastPathPlan{}, false
		}
		if plan.declaredColumnIndexesByPath != nil {
			plan.declaredColumnIndexesByPath[col.Path] = append(plan.declaredColumnIndexesByPath[col.Path], colIdx)
		} else {
			found := false
			for i := range plan.declaredEntries {
				if plan.declaredEntries[i].key == col.Path {
					plan.declaredEntries[i].indexes = append(plan.declaredEntries[i].indexes, colIdx)
					found = true
					break
				}
			}
			if !found {
				plan.declaredEntries = append(plan.declaredEntries, columnRetainedSemanticStreamV1RootFastPathEntry{
					key:     col.Path,
					indexes: []int{colIdx},
				})
				if len(plan.declaredEntries) > columnRetainedSemanticStreamV1TrieLinearLimit {
					plan.declaredColumnIndexesByPath = make(map[string][]int, len(plan.declaredEntries)*2)
					for _, entry := range plan.declaredEntries {
						plan.declaredColumnIndexesByPath[entry.key] = entry.indexes
					}
					plan.declaredEntries = nil
				}
			}
		}
		if !columnDeclaredJSONParserValueSupported(col.ValueType) {
			plan.declaredRowsReady = false
		}
	}
	return plan, true
}

func columnRetainedSemanticStreamV1RetainedSkipTrieForConfig(cfg ColumnStoreConfig) *columnRetainedSemanticStreamV1RetainedSkipTrie {
	root := &columnRetainedSemanticStreamV1RetainedSkipTrie{}
	for _, col := range cfg.Columns {
		if col.Path == "" {
			continue
		}
		current := root
		for _, segment := range strings.Split(col.Path, ".") {
			current = current.getOrAddChild(segment)
		}
		current.terminal = true
	}
	return root
}

func columnRetainedSemanticStreamV1DeclaredPathTrieForConfig(cfg ColumnStoreConfig, ids [][]byte, documentCount int) (*columnRetainedSemanticStreamV1DeclaredPathTrie, bool) {
	if ids == nil || len(ids) != documentCount {
		return nil, false
	}
	root := &columnRetainedSemanticStreamV1DeclaredPathTrie{}
	for colIdx, col := range cfg.Columns {
		if col.Path == "" || !columnDeclaredJSONParserValueSupported(col.ValueType) {
			return nil, false
		}
		current := root
		for _, segment := range strings.Split(col.Path, ".") {
			current = current.getOrAddChild(segment)
		}
		current.columnIndexes = append(current.columnIndexes, colIdx)
	}
	return root, true
}

func collectColumnRetainedSemanticStreamV1RootFastPathDocument(cfg ColumnStoreConfig, plan columnRetainedSemanticStreamV1RootFastPathPlan, document []byte, row uint64, streamEntryCapacity int, streams *columnRetainedSemanticStreamStreams, pathInterner *columnRetainedSemanticStreamV1PathSegmentInterner, declaredValues []columnDeclaredValue, declaredStringInterner *columnDeclaredStringInterner) ([]columnDeclaredValue, error) {
	return collectColumnRetainedSemanticStreamV1RootFastPathDocumentTrusted(cfg, plan, document, row, streamEntryCapacity, streams, pathInterner, declaredValues, declaredStringInterner, false)
}

func collectColumnRetainedSemanticStreamV1RootFastPathDocumentTrusted(cfg ColumnStoreConfig, plan columnRetainedSemanticStreamV1RootFastPathPlan, document []byte, row uint64, streamEntryCapacity int, streams *columnRetainedSemanticStreamStreams, pathInterner *columnRetainedSemanticStreamV1PathSegmentInterner, declaredValues []columnDeclaredValue, declaredStringInterner *columnDeclaredStringInterner, trustedValidJSON bool) ([]columnDeclaredValue, error) {
	if !trustedValidJSON && !gjson.ValidBytes(document) {
		return nil, errors.New("invalid JSON: invalid JSON")
	}
	if !jsonDocumentLooksObject(document) {
		return nil, errors.New("semantic-stream-v1 retained root must be a JSON object")
	}
	var stackValues [8]jsonParserIndexValue
	var valuesRaw []jsonParserIndexValue
	if plan.declaredRowsReady {
		if len(cfg.Columns) > len(stackValues) {
			valuesRaw = make([]jsonParserIndexValue, len(cfg.Columns))
		} else {
			valuesRaw = stackValues[:len(cfg.Columns)]
		}
	}
	type retainedRootValue struct {
		path      string
		raw       []byte
		valueType jsonparser.ValueType
	}
	var retainedRootValueStack [8]retainedRootValue
	retainedRootValues := retainedRootValueStack[:0]
	err := jsonparser.ObjectEach(document, func(key, value []byte, dataType jsonparser.ValueType, valueEndOffset int) error {
		if indexes := plan.lookupDeclaredBytes(key); len(indexes) > 0 {
			if plan.declaredRowsReady {
				for _, colIdx := range indexes {
					valuesRaw[colIdx] = jsonParserIndexValue{raw: value, valueType: dataType}
				}
			}
			return nil
		}
		path := pathInterner.intern(key)
		raw, err := columnRetainedSemanticStreamV1JSONParserRawValue(document, value, dataType, valueEndOffset)
		if err != nil {
			return err
		}
		for i := range retainedRootValues {
			if retainedRootValues[i].path == path {
				retainedRootValues[i].raw = raw
				retainedRootValues[i].valueType = dataType
				return nil
			}
		}
		retainedRootValues = append(retainedRootValues, retainedRootValue{path: path, raw: raw, valueType: dataType})
		return nil
	})
	if err != nil {
		return nil, err
	}
	if len(retainedRootValues) > 0 {
		slices.SortFunc(retainedRootValues, func(a, b retainedRootValue) int {
			return strings.Compare(a.path, b.path)
		})
		var pathStack [8]string
		for _, value := range retainedRootValues {
			path := append(pathStack[:0], value.path)
			if err := collectColumnRetainedSemanticStreamJSONParserPaths(value.raw, value.valueType, path, row, streamEntryCapacity, streams, pathInterner); err != nil {
				return nil, err
			}
		}
	}
	if !plan.declaredRowsReady {
		return nil, nil
	}
	values := declaredValues
	if values == nil && len(cfg.Columns) == 0 {
		values = make([]columnDeclaredValue, 0)
	}
	if len(values) != len(cfg.Columns) {
		values = make([]columnDeclaredValue, len(cfg.Columns))
	}
	var scratch []byte
	for colIdx, col := range cfg.Columns {
		var stringInterner *columnDeclaredStringInterner
		if col.ValueType == ColumnStoreValueString && col.Dictionary {
			stringInterner = declaredStringInterner
		}
		value, err := convertColumnDeclaredJSONParserValueWithStringInterner(col, valuesRaw[colIdx], &scratch, stringInterner)
		if err != nil {
			if errors.Is(err, ErrPreparedInsertResourceLimit) {
				return nil, err
			}
			return nil, fmt.Errorf("%w: column[%d] %q: %v", ErrColumnDeclaredValueUnsupported, colIdx, col.Name, err)
		}
		values[colIdx] = value
	}
	return values, nil
}

func columnRetainedSemanticStreamV1JSONParserRawValue(source []byte, value []byte, dataType jsonparser.ValueType, valueEndOffset int) ([]byte, error) {
	switch dataType {
	case jsonparser.String:
		if raw, ok := columnRetainedSemanticStreamV1JSONParserQuotedString(source, value, valueEndOffset); ok {
			return raw, nil
		}
		out := make([]byte, 0, len(value)+2)
		out = append(out, '"')
		out = append(out, value...)
		out = append(out, '"')
		return out, nil
	case jsonparser.Number, jsonparser.Object, jsonparser.Array, jsonparser.Boolean, jsonparser.Null:
		return value, nil
	default:
		return nil, fmt.Errorf("unsupported semantic-stream-v1 retained value type %s", dataType)
	}
}

func columnRetainedSemanticStreamV1JSONParserQuotedString(source []byte, value []byte, valueEndOffset int) ([]byte, bool) {
	valueStartOffset := valueEndOffset - len(value) - 2
	if valueStartOffset < 0 || valueEndOffset > len(source) || valueStartOffset >= valueEndOffset {
		return nil, false
	}
	if source[valueStartOffset] != '"' || source[valueEndOffset-1] != '"' {
		return nil, false
	}
	return source[valueStartOffset:valueEndOffset], true
}

func encodeColumnRetainedSemanticStreamV1Locator(blockKey []byte, row uint64) []byte {
	capHint := columnRetainedSemanticStreamV1LocatorLen(row)
	if len(blockKey) == columnRetainedSemanticStreamV2BlockKeySize {
		capHint = columnRetainedSemanticStreamV2LocatorLen(row)
	}
	return appendColumnRetainedSemanticStreamV1Locator(make([]byte, 0, capHint), blockKey, row)
}

func appendColumnRetainedSemanticStreamV1Locator(out []byte, blockKey []byte, row uint64) []byte {
	if len(blockKey) == columnRetainedSemanticStreamV2BlockKeySize {
		out = append(out, columnRetainedSemanticStreamV2LocatorMagic...)
	} else {
		out = append(out, columnRetainedSemanticStreamV1LocatorMagic...)
	}
	out = append(out, blockKey...)
	return binary.AppendUvarint(out, row)
}

func columnRetainedSemanticStreamV1LocatorBlockArenaCapacity(rows int) int {
	capacity := 0
	for row := 0; row < rows; row++ {
		capacity += columnRetainedSemanticStreamV1LocatorLen(uint64(row))
	}
	return capacity
}

func columnRetainedSemanticStreamV1LocatorLen(row uint64) int {
	return len(columnRetainedSemanticStreamV1LocatorMagic) + sha256.Size + columnRetainedSemanticStreamV1UvarintSize(row)
}

func columnRetainedSemanticStreamV2LocatorBlockArenaCapacity(rows int) int {
	capacity := 0
	for row := 0; row < rows; row++ {
		capacity += columnRetainedSemanticStreamV2LocatorLen(uint64(row))
	}
	return capacity
}

func columnRetainedSemanticStreamV2LocatorLen(row uint64) int {
	return len(columnRetainedSemanticStreamV2LocatorMagic) + columnRetainedSemanticStreamV2BlockKeySize + columnRetainedSemanticStreamV1UvarintSize(row)
}

func parseColumnRetainedSemanticStreamV1Locator(raw []byte) ([]byte, uint64, bool, error) {
	if bytes.HasPrefix(raw, columnRetainedSemanticStreamV2LocatorMagic) {
		rest := raw[len(columnRetainedSemanticStreamV2LocatorMagic):]
		if len(rest) < columnRetainedSemanticStreamV2BlockKeySize+1 {
			return nil, 0, true, errors.New("collections: malformed semantic-stream-v2 retained locator")
		}
		blockKey := append([]byte(nil), rest[:columnRetainedSemanticStreamV2BlockKeySize]...)
		row, n := binary.Uvarint(rest[columnRetainedSemanticStreamV2BlockKeySize:])
		if n <= 0 || columnRetainedSemanticStreamV2BlockKeySize+n != len(rest) {
			return nil, 0, true, errors.New("collections: malformed semantic-stream-v2 retained locator row")
		}
		return blockKey, row, true, nil
	}
	if !bytes.HasPrefix(raw, columnRetainedSemanticStreamV1LocatorMagic) {
		return nil, 0, false, nil
	}
	rest := raw[len(columnRetainedSemanticStreamV1LocatorMagic):]
	if len(rest) < sha256.Size+1 {
		return nil, 0, true, errors.New("collections: malformed semantic-stream-v1 retained locator")
	}
	blockKey := append([]byte(nil), rest[:sha256.Size]...)
	row, n := binary.Uvarint(rest[sha256.Size:])
	if n <= 0 || sha256.Size+n != len(rest) {
		return nil, 0, true, errors.New("collections: malformed semantic-stream-v1 retained locator row")
	}
	return blockKey, row, true, nil
}

func appendColumnRetainedSemanticStreamV1ReclaimDeltas(
	db *backenddb.DB,
	snap *backenddb.Snapshot,
	catalog *collectionCatalog,
	meta CollectionMeta,
	removedDocumentIDs [][]byte,
	removedPrimaryValues [][]byte,
	replacementPrimaryValues [][]byte,
	rootNames *[]string,
	baseRootIDs map[string]uint64,
	policies *[]backenddb.OrderedRootStoragePolicy,
	deltaTables *[]memtable.Table,
) error {
	deleteKeys, err := columnRetainedSemanticStreamV1ReclaimDeleteKeys(snap, catalog, meta, removedDocumentIDs, removedPrimaryValues, replacementPrimaryValues)
	if err != nil || len(deleteKeys) == 0 {
		return err
	}
	rootName := collectionRetainedSemanticStreamRootName(meta.Name)
	baseRootID := catalog.rootID(rootName)
	if baseRootID == 0 && len(catalog.overlayRootIDs(rootName)) == 0 {
		return nil
	}
	policy, err := collectionRootStoragePolicyForDB(db, meta, rootName)
	if err != nil {
		return err
	}
	*rootNames = append(*rootNames, rootName)
	baseRootIDs[rootName] = baseRootID
	*policies = append(*policies, policy)
	*deltaTables = append(*deltaTables, buildDeleteRootDeltaTable(deleteKeys))
	return nil
}

func appendColumnRetainedSemanticStreamV1BlockDeltas(
	db *backenddb.DB,
	catalog *collectionCatalog,
	meta CollectionMeta,
	blockTable memtable.Table,
	rootNames *[]string,
	baseRootIDs map[string]uint64,
	policies *[]backenddb.OrderedRootStoragePolicy,
	deltaTables *[]memtable.Table,
) error {
	if blockTable == nil ||
		blockTable.Len() == 0 ||
		rootNames == nil ||
		baseRootIDs == nil ||
		policies == nil ||
		deltaTables == nil {
		return nil
	}
	rootName := collectionRetainedSemanticStreamRootName(meta.Name)
	policy, err := collectionRootStoragePolicyForDB(db, meta, rootName)
	if err != nil {
		return err
	}
	*rootNames = append(*rootNames, rootName)
	baseRootIDs[rootName] = catalog.rootID(rootName)
	*policies = append(*policies, policy)
	*deltaTables = append(*deltaTables, blockTable)
	return nil
}

func columnRetainedSemanticStreamV1ReclaimDeleteKeys(
	snap *backenddb.Snapshot,
	catalog *collectionCatalog,
	meta CollectionMeta,
	removedDocumentIDs [][]byte,
	removedPrimaryValues [][]byte,
	replacementPrimaryValues [][]byte,
) ([][]byte, error) {
	if !columnStoreRetainedPayloadUsesSemanticStreamV1(meta.Options.ColumnStore) ||
		len(removedDocumentIDs) == 0 ||
		len(removedPrimaryValues) == 0 {
		return nil, nil
	}
	candidates, err := columnRetainedSemanticStreamV1BlockKeysFromValues(removedPrimaryValues)
	if err != nil || len(candidates) == 0 {
		return nil, err
	}
	replacementLive, err := columnRetainedSemanticStreamV1BlockKeysFromValues(replacementPrimaryValues)
	if err != nil {
		return nil, err
	}
	for key := range replacementLive {
		delete(candidates, key)
	}
	if len(candidates) == 0 {
		return nil, nil
	}
	live, err := columnRetainedSemanticStreamV1LiveCandidateBlocks(snap, catalog, meta, candidates, removedDocumentIDs)
	if err != nil {
		return nil, err
	}
	for key := range live {
		delete(candidates, key)
	}
	if len(candidates) == 0 {
		return nil, nil
	}
	deleteKeys := make([][]byte, 0, len(candidates))
	for _, key := range candidates {
		deleteKeys = append(deleteKeys, key)
	}
	slices.SortFunc(deleteKeys, bytes.Compare)
	return deleteKeys, nil
}

func columnRetainedSemanticStreamV1BlockKeysFromValues(values [][]byte) (map[string][]byte, error) {
	if len(values) == 0 {
		return nil, nil
	}
	out := make(map[string][]byte)
	for _, value := range values {
		blockKey, _, ok, err := parseColumnRetainedSemanticStreamV1Locator(value)
		if err != nil {
			return nil, err
		}
		if !ok {
			continue
		}
		out[string(blockKey)] = blockKey
	}
	if len(out) == 0 {
		return nil, nil
	}
	return out, nil
}

func columnRetainedSemanticStreamV1LiveCandidateBlocks(snap *backenddb.Snapshot, catalog *collectionCatalog, meta CollectionMeta, candidates map[string][]byte, removedDocumentIDs [][]byte) (map[string]struct{}, error) {
	if len(candidates) == 0 {
		return nil, nil
	}
	removed := make(map[string]struct{}, len(removedDocumentIDs))
	for _, id := range removedDocumentIDs {
		removed[string(id)] = struct{}{}
	}
	primaryRootName := collectionPrimaryRootName(meta.Name)
	it, err := collectionIteratorAtCatalogRoot(snap, catalog, primaryRootName, nil, nil, false)
	if err != nil || it == nil {
		return nil, err
	}
	defer func() { _ = it.Close() }()
	live := make(map[string]struct{})
	for ; it.Valid(); it.Next() {
		key := it.UnsafeKey()
		if _, skip := removed[string(key)]; skip {
			continue
		}
		value, _, flags := it.UnsafeEntry()
		if flags&node.FlagTombstone != 0 {
			continue
		}
		if flags&node.FlagPointer != 0 {
			resolved, found, err := collectionGetAppendAtCatalogRoot(snap, catalog, primaryRootName, key, nil)
			if err != nil {
				return nil, err
			}
			if !found {
				continue
			}
			value = resolved
		}
		blockKey, _, ok, err := parseColumnRetainedSemanticStreamV1Locator(value)
		if err != nil {
			return nil, err
		}
		if !ok {
			continue
		}
		if _, candidate := candidates[string(blockKey)]; candidate {
			live[string(blockKey)] = struct{}{}
			if len(live) == len(candidates) {
				break
			}
		}
	}
	if err := it.Error(); err != nil {
		return nil, err
	}
	if len(live) == 0 {
		return nil, nil
	}
	return live, nil
}

func columnRetainedSemanticStreamV1PrimaryValueForReclaim(snap *backenddb.Snapshot, catalog *collectionCatalog, primaryRootName string, documentID []byte, entry node.LeafEntry) ([]byte, bool, error) {
	value := entry.Value
	if entry.Flags&node.FlagPointer != 0 {
		resolved, found, err := collectionGetAppendAtCatalogRoot(snap, catalog, primaryRootName, documentID, nil)
		if err != nil || !found {
			return nil, false, err
		}
		value = resolved
	}
	if _, _, ok, err := parseColumnRetainedSemanticStreamV1Locator(value); err != nil || !ok {
		return nil, ok, err
	}
	return bytes.Clone(value), true, nil
}

func resolveColumnRetainedPayloadAtSnapshot(snap *backenddb.Snapshot, catalog *collectionCatalog, cfg ColumnStoreConfig, retained []byte) ([]byte, error) {
	return resolveColumnRetainedPayloadAtSnapshotWithCache(snap, catalog, cfg, retained, nil)
}

func resolveColumnRetainedPayloadObjectAtSnapshot(snap *backenddb.Snapshot, catalog *collectionCatalog, cfg ColumnStoreConfig, retained []byte) (map[string]any, bool, error) {
	if !columnStoreRetainedPayloadUsesSemanticStreamV1(&cfg) {
		return nil, false, nil
	}
	blockKey, row, ok, err := parseColumnRetainedSemanticStreamV1Locator(retained)
	if err != nil || !ok {
		return nil, false, err
	}
	if snap == nil || catalog == nil {
		return nil, false, errors.New("collections: semantic-stream-v1 retained payload requires snapshot catalog")
	}
	block, found, err := collectionGetAppendAtCatalogRoot(snap, catalog, collectionRetainedSemanticStreamRootName(catalog.meta.Name), blockKey, nil)
	if err != nil {
		return nil, false, err
	}
	if !found {
		return nil, false, fmt.Errorf("collections: semantic-stream-v1 retained block %x missing", blockKey)
	}
	obj, err := decodeColumnRetainedSemanticStreamV1BlockRowObject(block, row)
	if err != nil {
		return nil, false, err
	}
	return obj, true, nil
}

func resolveColumnRetainedPayloadAtSnapshotWithCache(snap *backenddb.Snapshot, catalog *collectionCatalog, cfg ColumnStoreConfig, retained []byte, cache *columnRetainedSemanticStreamV1DecodeCache) ([]byte, error) {
	if !columnStoreRetainedPayloadUsesSemanticStreamV1(&cfg) {
		return retained, nil
	}
	blockKey, row, ok, err := parseColumnRetainedSemanticStreamV1Locator(retained)
	if err != nil || !ok {
		return retained, err
	}
	if snap == nil || catalog == nil {
		return nil, errors.New("collections: semantic-stream-v1 retained payload requires snapshot catalog")
	}
	if cache != nil {
		return cache.rowJSONAtSnapshot(snap, catalog, blockKey, row)
	}
	block, found, err := collectionGetAppendAtCatalogRoot(snap, catalog, collectionRetainedSemanticStreamRootName(catalog.meta.Name), blockKey, nil)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, fmt.Errorf("collections: semantic-stream-v1 retained block %x missing", blockKey)
	}
	return decodeColumnRetainedSemanticStreamV1BlockRowJSON(block, row)
}

func newColumnRetainedSemanticStreamV1DecodeCache() *columnRetainedSemanticStreamV1DecodeCache {
	return newColumnRetainedSemanticStreamV1DecodeCacheWithMaxBlocks(defaultColumnRetainedSemanticStreamV1DecodeCacheBlocks)
}

func newColumnRetainedSemanticStreamV1DecodeCacheWithMaxBlocks(maxBlocks int) *columnRetainedSemanticStreamV1DecodeCache {
	if maxBlocks <= 0 {
		return nil
	}
	return &columnRetainedSemanticStreamV1DecodeCache{
		blocks:    make(map[string]*columnRetainedSemanticStreamV1DecodedBlock, maxBlocks),
		maxBlocks: maxBlocks,
	}
}

func newColumnRetainedSemanticStreamV1DecodeCacheForDocumentRecords(cfg *ColumnStoreConfig, records []DocumentRecord) *columnRetainedSemanticStreamV1DecodeCache {
	if !columnStoreRetainedPayloadUsesSemanticStreamV1(cfg) || len(records) < minColumnRetainedSemanticStreamV1DecodeCacheRows {
		return nil
	}
	counts := make(map[string]int)
	for _, record := range records {
		blockKey, _, ok, err := parseColumnRetainedSemanticStreamV1Locator(record.Document)
		if err != nil || !ok {
			continue
		}
		counts[string(blockKey)]++
	}
	allowed := make(map[string]struct{})
	for blockKey, count := range counts {
		if count >= minColumnRetainedSemanticStreamV1DecodeCacheRowsPerBlock {
			allowed[blockKey] = struct{}{}
		}
	}
	if len(allowed) == 0 {
		return nil
	}
	cache := newColumnRetainedSemanticStreamV1DecodeCache()
	cache.allowedBlocks = allowed
	return cache
}

func (c *columnRetainedSemanticStreamV1DecodeCache) rowJSONAtSnapshot(snap *backenddb.Snapshot, catalog *collectionCatalog, blockKey []byte, row uint64) ([]byte, error) {
	if c == nil {
		return nil, errors.New("collections: semantic-stream-v1 retained decode cache is nil")
	}
	cacheKey := string(blockKey)
	if !c.shouldCacheBlock(cacheKey) {
		block, found, err := collectionGetAppendAtCatalogRoot(snap, catalog, collectionRetainedSemanticStreamRootName(catalog.meta.Name), blockKey, nil)
		if err != nil {
			return nil, err
		}
		if !found {
			return nil, fmt.Errorf("collections: semantic-stream-v1 retained block %x missing", blockKey)
		}
		return decodeColumnRetainedSemanticStreamV1BlockRowJSON(block, row)
	}
	decoded := c.blocks[cacheKey]
	if decoded == nil {
		block, found, err := collectionGetAppendAtCatalogRoot(snap, catalog, collectionRetainedSemanticStreamRootName(catalog.meta.Name), blockKey, nil)
		if err != nil {
			return nil, err
		}
		if !found {
			return nil, fmt.Errorf("collections: semantic-stream-v1 retained block %x missing", blockKey)
		}
		rows, err := decodeColumnRetainedSemanticStreamV1BlockRowsJSON(block)
		if err != nil {
			return nil, err
		}
		decoded = &columnRetainedSemanticStreamV1DecodedBlock{rows: rows}
		c.store(cacheKey, decoded)
	}
	return decoded.rowJSON(row)
}

func (c *columnRetainedSemanticStreamV1DecodeCache) shouldCacheBlock(cacheKey string) bool {
	if c == nil {
		return false
	}
	if len(c.allowedBlocks) == 0 {
		return true
	}
	_, ok := c.allowedBlocks[cacheKey]
	return ok
}

func (c *columnRetainedSemanticStreamV1DecodeCache) store(cacheKey string, decoded *columnRetainedSemanticStreamV1DecodedBlock) {
	if c == nil || c.maxBlocks <= 0 || decoded == nil {
		return
	}
	if _, exists := c.blocks[cacheKey]; !exists {
		c.order = append(c.order, cacheKey)
	}
	c.blocks[cacheKey] = decoded
	for len(c.order) > c.maxBlocks {
		evict := c.order[0]
		copy(c.order, c.order[1:])
		c.order = c.order[:len(c.order)-1]
		delete(c.blocks, evict)
	}
}

func (b *columnRetainedSemanticStreamV1DecodedBlock) rowJSON(row uint64) ([]byte, error) {
	if b == nil {
		return nil, errors.New("collections: semantic-stream-v1 retained decoded block is nil")
	}
	if row >= uint64(len(b.rows)) {
		return nil, fmt.Errorf("collections: semantic-stream-v1 row %d outside block rows %d", row, len(b.rows))
	}
	return bytes.Clone(b.rows[int(row)]), nil
}

func validateColumnRetainedSemanticStreamV1LocatorAtSnapshot(snap *backenddb.Snapshot, catalog *collectionCatalog, retained []byte, blockRows map[string]uint64) (bool, error) {
	blockKey, row, ok, err := parseColumnRetainedSemanticStreamV1Locator(retained)
	if err != nil || !ok {
		return ok, err
	}
	if snap == nil || catalog == nil {
		return true, errors.New("collections: semantic-stream-v1 retained payload requires snapshot catalog")
	}
	cacheKey := string(blockKey)
	rows, cached := blockRows[cacheKey]
	if !cached {
		block, found, err := collectionGetAppendAtCatalogRoot(snap, catalog, collectionRetainedSemanticStreamRootName(catalog.meta.Name), blockKey, nil)
		if err != nil {
			return true, err
		}
		if !found {
			return true, fmt.Errorf("collections: semantic-stream-v1 retained block %x missing", blockKey)
		}
		rows, err = columnRetainedSemanticStreamV1BlockRowCount(block)
		if err != nil {
			return true, err
		}
		if blockRows != nil {
			blockRows[cacheKey] = rows
		}
	}
	if row >= rows {
		return true, fmt.Errorf("collections: semantic-stream-v1 row %d outside block rows %d", row, rows)
	}
	return true, nil
}

func columnRetainedSemanticStreamV1BlockRowCount(block []byte) (uint64, error) {
	raw, err := decodeColumnRetainedSemanticStreamV1StoredBlock(block)
	if err != nil {
		return 0, err
	}
	off := len(columnRetainedSemanticStreamV1BlockMagic)
	rows, _, err := readColumnRetainedSemanticStreamV1Uvarint(raw, off, "row count")
	if err != nil {
		return 0, err
	}
	if err := validateColumnRetainedSemanticStreamV1BlockRows(rows); err != nil {
		return 0, err
	}
	return rows, nil
}

func validateColumnRetainedSemanticStreamV1BlockRows(rows uint64) error {
	if rows == 0 {
		return errors.New("collections: malformed semantic-stream-v1 retained block zero rows")
	}
	if rows > columnRetainedSemanticStreamV1BlockRows {
		return fmt.Errorf("collections: semantic-stream-v1 retained block row count %d exceeds max %d", rows, columnRetainedSemanticStreamV1BlockRows)
	}
	return nil
}

func columnRetainedSemanticStreamV1EntryRow(last, delta, entryOrdinal, rows uint64) (uint64, error) {
	entryRow := delta
	if entryOrdinal != 0 {
		if delta > ^uint64(0)-last {
			return 0, errors.New("collections: malformed semantic-stream-v1 retained block row delta overflow")
		}
		entryRow = last + delta
	}
	if entryRow >= rows {
		return 0, fmt.Errorf("collections: semantic-stream-v1 entry row %d outside block rows %d", entryRow, rows)
	}
	return entryRow, nil
}

func encodeColumnRetainedSemanticStreamV1Block(documents [][]byte) ([]byte, error) {
	raw, err := encodeColumnRetainedSemanticStreamV1RawBlock(documents)
	if err != nil {
		return nil, err
	}
	return encodeColumnRetainedSemanticStreamV1StoredBlock(raw)
}

func encodeColumnRetainedSemanticStreamV1RawBlock(documents [][]byte) ([]byte, error) {
	streams := newColumnRetainedSemanticStreamStreams()
	for row, document := range documents {
		trimmed := bytes.TrimSpace(document)
		if len(trimmed) == 0 {
			trimmed = []byte("{}")
		}
		var root json.RawMessage
		if err := json.Unmarshal(trimmed, &root); err != nil {
			return nil, fmt.Errorf("collections: semantic-stream-v1 retained row %d: %w", row, err)
		}
		if err := collectColumnRetainedSemanticStreamPaths(root, nil, uint64(row), streams); err != nil {
			return nil, fmt.Errorf("collections: semantic-stream-v1 retained row %d: %w", row, err)
		}
	}
	return encodeColumnRetainedSemanticStreamV1RawBlockFromStreams(len(documents), streams)
}

func encodeColumnRetainedSemanticStreamV1BlockFromStreams(rows int, streams *columnRetainedSemanticStreamStreams) ([]byte, error) {
	return encodeColumnRetainedSemanticStreamV1BlockFromStreamsWithEncoder(rows, streams, nil)
}

func encodeColumnRetainedSemanticStreamV1BlockFromStreamsWithEncoder(rows int, streams *columnRetainedSemanticStreamStreams, encoder *columnRetainedSemanticStreamV1StoredBlockEncoder) ([]byte, error) {
	block, _, _, err := encodeColumnRetainedSemanticStreamV1BlockFromStreamsWithEncoderMeasured(rows, streams, encoder)
	return block, err
}

func encodeColumnRetainedSemanticStreamV1BlockFromStreamsWithEncoderMeasured(rows int, streams *columnRetainedSemanticStreamStreams, encoder *columnRetainedSemanticStreamV1StoredBlockEncoder) ([]byte, time.Duration, time.Duration, error) {
	if encoder != nil {
		return encoder.encodeStreamsWithRawLimitMeasured(rows, streams, maxColumnRetainedSemanticStreamV1CompressedRawBlockBytes)
	}
	rawStart := time.Now()
	raw, err := encodeColumnRetainedSemanticStreamV1RawBlockFromStreams(rows, streams)
	if err != nil {
		return nil, time.Since(rawStart), 0, err
	}
	rawDuration := time.Since(rawStart)
	storedStart := time.Now()
	block, err := encodeColumnRetainedSemanticStreamV1StoredBlock(raw)
	return block, rawDuration, time.Since(storedStart), err
}

func encodeColumnRetainedSemanticStreamV1RawBlockFromStreams(rows int, streams *columnRetainedSemanticStreamStreams) ([]byte, error) {
	return encodeColumnRetainedSemanticStreamV1RawBlockFromStreamsInto(rows, streams, nil)
}

func encodeColumnRetainedSemanticStreamV1RawBlockFromStreamsInto(rows int, streams *columnRetainedSemanticStreamStreams, dst []byte) ([]byte, error) {
	if rows <= 0 {
		return nil, errors.New("collections: semantic-stream-v1 retained block requires at least one row")
	}
	if err := validateColumnRetainedSemanticStreamV1BlockRows(uint64(rows)); err != nil {
		return nil, err
	}
	keys := make([]string, 0, len(streams.byKey))
	for key := range streams.byKey {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	sizeHint := columnRetainedSemanticStreamV1RawBlockSizeHint(rows, keys, streams)
	out := dst[:0]
	if cap(out) < sizeHint {
		capacity := sizeHint
		if dst != nil {
			capacity += columnRetainedSemanticStreamV1RawBlockScratchGrowthSlack(sizeHint)
		}
		out = make([]byte, 0, capacity)
	}
	out = append(out, columnRetainedSemanticStreamV1BlockMagic...)
	out = binary.AppendUvarint(out, uint64(rows))
	out = binary.AppendUvarint(out, uint64(len(keys)))
	for _, key := range keys {
		stream := streams.byKey[key]
		out = binary.AppendUvarint(out, uint64(len(stream.segments)))
		for _, segment := range stream.segments {
			out = binary.AppendUvarint(out, uint64(len(segment)))
			out = append(out, segment...)
		}
		out = binary.AppendUvarint(out, uint64(stream.entryCount()))
		var last uint64
		if len(stream.rawSpans) > 0 {
			sourceDocs := streams.sourceDocs
			for i, span := range stream.rawSpans {
				row := stream.rowAt(i)
				if i == 0 {
					out = binary.AppendUvarint(out, row)
				} else {
					out = binary.AppendUvarint(out, row-last)
				}
				last = row
				var raw []byte
				if span.start == columnRetainedSemanticStreamEmptyObjectSpanStart {
					raw = columnRetainedSemanticStreamEmptyObjectBytes
				} else {
					raw = sourceDocs[row][span.start:span.end]
				}
				out = binary.AppendUvarint(out, uint64(len(raw)))
				out = append(out, raw...)
			}
		} else {
			for i, raw := range stream.rawValues {
				row := stream.rowAt(i)
				if i == 0 {
					out = binary.AppendUvarint(out, row)
				} else {
					out = binary.AppendUvarint(out, row-last)
				}
				last = row
				out = binary.AppendUvarint(out, uint64(len(raw)))
				out = append(out, raw...)
			}
		}
	}
	return out, nil
}

func columnRetainedSemanticStreamV1RawBlockSizeHint(rows int, keys []string, streams *columnRetainedSemanticStreamStreams) int {
	size := len(columnRetainedSemanticStreamV1BlockMagic) +
		columnRetainedSemanticStreamV1UvarintSize(uint64(rows)) +
		columnRetainedSemanticStreamV1UvarintSize(uint64(len(keys)))
	for _, key := range keys {
		stream := streams.byKey[key]
		size += columnRetainedSemanticStreamV1UvarintSize(uint64(len(stream.segments)))
		for _, segment := range stream.segments {
			size += columnRetainedSemanticStreamV1UvarintSize(uint64(len(segment))) + len(segment)
		}
		entryCount := stream.entryCount()
		size += columnRetainedSemanticStreamV1UvarintSize(uint64(entryCount))
		// Row deltas are bounded by the per-block row count. At 4096 rows this is
		// at most two bytes per entry, and value-length uvarint bytes are tracked
		// when entries are appended.
		size += entryCount*2 + stream.valueLengthUvarintBytes + stream.rawValueBytes
	}
	return size
}

func columnRetainedSemanticStreamV1RawBlockScratchGrowthSlack(sizeHint int) int {
	const maxSlack = 64 << 10
	slack := sizeHint / 16
	if slack > maxSlack {
		return maxSlack
	}
	return slack
}

func encodeColumnRetainedSemanticStreamV1StoredBlock(raw []byte) ([]byte, error) {
	return encodeColumnRetainedSemanticStreamV1StoredBlockWithRawLimit(raw, maxColumnRetainedSemanticStreamV1CompressedRawBlockBytes)
}

func encodeColumnRetainedSemanticStreamV1StoredBlockWithRawLimit(raw []byte, compressedRawLimit int) ([]byte, error) {
	encoder, err := newColumnRetainedSemanticStreamV1StoredBlockEncoder()
	if err != nil {
		return nil, err
	}
	defer encoder.close()
	return encoder.encodeWithRawLimit(raw, compressedRawLimit)
}

func newColumnRetainedSemanticStreamV1StoredBlockEncoder() (*columnRetainedSemanticStreamV1StoredBlockEncoder, error) {
	return newColumnRetainedSemanticStreamV1StoredBlockEncoderConstruction(false)
}

const columnDeclaredValueSlabPoolMaxElements = 262144

func columnDeclaredValueSlabBucketForSize(n int) (int, int, bool) {
	if n <= 0 || n > columnDeclaredValueSlabPoolMaxElements {
		return 0, 0, false
	}
	for i, capLimit := range columnDeclaredValueSlabBucketCaps {
		if n <= capLimit {
			return i, capLimit, true
		}
	}
	return 0, 0, false
}

func columnDeclaredValueSlabBucketForCap(c int) (int, bool) {
	if c < columnDeclaredValueSlabBucketCaps[0] || c > columnDeclaredValueSlabPoolMaxElements {
		return 0, false
	}
	for i, capLimit := range columnDeclaredValueSlabBucketCaps {
		if c == capLimit {
			return i, true
		}
		if c < capLimit {
			return 0, false
		}
	}
	return 0, false
}

func columnDeclaredValueSlabAllocCap(n int) int {
	if n <= 0 {
		return 0
	}
	if _, allocCap, ok := columnDeclaredValueSlabBucketForSize(n); ok {
		return allocCap
	}
	return n
}

func preparedDeclaredValueSlabTailBytes(slabs [][]columnDeclaredValue) int64 {
	var tail int64
	elemBytes := int64(unsafe.Sizeof(columnDeclaredValue{}))
	for _, slab := range slabs {
		if extra := cap(slab) - len(slab); extra > 0 {
			tail = saturatingAddNonNegativeInt64(tail, int64(extra)*elemBytes)
		}
	}
	return tail
}

func acquireColumnDeclaredValueSlab(n int) []columnDeclaredValue {
	if n <= 0 {
		return nil
	}
	if idx, allocCap, ok := columnDeclaredValueSlabBucketForSize(n); ok {
		if raw := columnDeclaredValueSlabPools[idx].Get(); raw != nil {
			holder := raw.(*[]columnDeclaredValue)
			pooled := *holder
			if cap(pooled) >= n {
				return pooled[:n]
			}
		}
		return make([]columnDeclaredValue, n, allocCap)
	}
	return make([]columnDeclaredValue, n)
}

func acquireColumnDeclaredValueSlabLoose(n int) []columnDeclaredValue {
	return acquireColumnDeclaredValueSlab(n)
}

func releaseColumnDeclaredValueSlabs(slabs [][]columnDeclaredValue) {
	for _, slab := range slabs {
		if len(slab) == 0 {
			continue
		}
		idx, ok := columnDeclaredValueSlabBucketForCap(cap(slab))
		if !ok {
			continue
		}
		clear(slab)
		s := slab[:0]
		columnDeclaredValueSlabPools[idx].Put(&s)
	}
}

func newColumnRetainedSemanticStreamV1StoredBlockEncoderConstruction(localScratch bool) (*columnRetainedSemanticStreamV1StoredBlockEncoder, error) {
	return newColumnRetainedSemanticStreamV1StoredBlockEncoderForCompression(ColumnStoreTypedColumnCompressionZSTD, localScratch)
}

func resolveColumnRetainedSemanticStreamV1BlockCodec(compression ColumnStoreTypedColumnCompression) ColumnStoreTypedColumnCompression {
	switch compression {
	case ColumnStoreTypedColumnCompressionNone, ColumnStoreTypedColumnCompressionLZ4, ColumnStoreTypedColumnCompressionSnappy, ColumnStoreTypedColumnCompressionZSTD, TypedColumnCompressionMinLZ:
		return compression
	default:
		return ColumnStoreTypedColumnCompressionZSTD
	}
}

func newColumnRetainedSemanticStreamV1StoredBlockEncoderForCompression(compression ColumnStoreTypedColumnCompression, localScratch bool) (*columnRetainedSemanticStreamV1StoredBlockEncoder, error) {
	codec := resolveColumnRetainedSemanticStreamV1BlockCodec(compression)
	var enc *zstd.Encoder
	var lz4Comp *lz4.Compressor
	switch codec {
	case ColumnStoreTypedColumnCompressionZSTD:
		if !localScratch {
			select {
			case enc = <-columnRetainedSemanticStreamV1ZSTDEncoderPool:
			default:
			}
		}
		if enc == nil {
			var err error
			enc, err = zstd.NewWriter(nil,
				zstd.WithEncoderLevel(zstd.SpeedFastest),
				zstd.WithEncoderCRC(false),
				zstd.WithEncoderConcurrency(1),
				zstd.WithWindowSize(columnRetainedSemanticStreamV1ZSTDWindowSize),
				zstd.WithLowerEncoderMem(true),
			)
			if err != nil {
				return nil, fmt.Errorf("collections: create semantic-stream-v1 retained block zstd encoder: %w", err)
			}
		}
	case ColumnStoreTypedColumnCompressionLZ4:
		if !localScratch {
			select {
			case lz4Comp = <-columnRetainedSemanticStreamV1LZ4CompressorPool:
			default:
			}
		}
		if lz4Comp == nil {
			lz4Comp = &lz4.Compressor{}
		}
	}
	var scratch []byte
	var zstdScratch []byte
	if !localScratch {
		scratch = getColumnRetainedSemanticStreamV1RawBlockScratch()
		if enc != nil {
			zstdScratch = getColumnRetainedSemanticStreamV1ZSTDScratch()
		}
	}
	return &columnRetainedSemanticStreamV1StoredBlockEncoder{
		codec:           codec,
		enc:             enc,
		lz4Comp:         lz4Comp,
		rawBlockScratch: scratch,
		zstdScratch:     zstdScratch,
		localScratch:    localScratch,
	}, nil
}

func (e *columnRetainedSemanticStreamV1StoredBlockEncoder) close() {
	if e == nil {
		return
	}
	// The pool has bounded slots of at most 8 MiB. Bounded callers charge that
	// fixed idle pool separately from the request's in-use scratch; raw block
	// fallbacks transfer ownership to the returned block and clear this field.
	if !e.localScratch {
		putColumnRetainedSemanticStreamV1RawBlockScratch(e.rawBlockScratch)
		putColumnRetainedSemanticStreamV1ZSTDScratch(e.zstdScratch)
	}
	e.rawBlockScratch = nil
	e.zstdScratch = nil
	if e.lz4Comp != nil {
		if !e.localScratch {
			select {
			case columnRetainedSemanticStreamV1LZ4CompressorPool <- e.lz4Comp:
				e.lz4Comp = nil
			default:
			}
		}
		e.lz4Comp = nil
	}
	if e.enc != nil {
		if !e.localScratch {
			select {
			case columnRetainedSemanticStreamV1ZSTDEncoderPool <- e.enc:
				e.enc = nil
				return
			default:
			}
		}
		e.enc.Close()
		e.enc = nil
	}
}

func getColumnRetainedSemanticStreamV1RawBlockScratch() []byte {
	select {
	case pooled := <-columnRetainedSemanticStreamV1RawBlockScratchPool:
		if cap(pooled) <= columnRetainedSemanticStreamV1RawBlockScratchMaxRetainedBytes {
			return pooled[:0]
		}
	default:
	}
	return nil
}

func putColumnRetainedSemanticStreamV1RawBlockScratch(scratch []byte) {
	if scratch == nil || cap(scratch) == 0 || cap(scratch) > columnRetainedSemanticStreamV1RawBlockScratchMaxRetainedBytes {
		return
	}
	select {
	case columnRetainedSemanticStreamV1RawBlockScratchPool <- scratch[:0]:
	default:
	}
}

func getColumnRetainedSemanticStreamV1ZSTDScratch() []byte {
	select {
	case pooled := <-columnRetainedSemanticStreamV1ZSTDScratchPool:
		if cap(pooled) <= columnRetainedSemanticStreamV1ZSTDScratchMaxRetainedBytes {
			return pooled[:0]
		}
	default:
	}
	return nil
}

func putColumnRetainedSemanticStreamV1ZSTDScratch(scratch []byte) {
	if scratch == nil || cap(scratch) == 0 || cap(scratch) > columnRetainedSemanticStreamV1ZSTDScratchMaxRetainedBytes {
		return
	}
	select {
	case columnRetainedSemanticStreamV1ZSTDScratchPool <- scratch[:0]:
	default:
	}
}

func (e *columnRetainedSemanticStreamV1StoredBlockEncoder) encodeStreamsWithRawLimit(rows int, streams *columnRetainedSemanticStreamStreams, compressedRawLimit int) ([]byte, error) {
	block, _, _, err := e.encodeStreamsWithRawLimitMeasured(rows, streams, compressedRawLimit)
	return block, err
}

func (e *columnRetainedSemanticStreamV1StoredBlockEncoder) encodeStreamsWithRawLimitMeasured(rows int, streams *columnRetainedSemanticStreamStreams, compressedRawLimit int) ([]byte, time.Duration, time.Duration, error) {
	rawStart := time.Now()
	if e.outputBudget > 0 {
		// The raw builder allocates from sizeHint before the stored-block
		// encoder sees the result. Count a pooled old scratch and its replacement
		// together when growth is necessary.
		keys := make([]string, 0, len(streams.byKey))
		for key := range streams.byKey {
			keys = append(keys, key)
		}
		sizeHint := columnRetainedSemanticStreamV1RawBlockSizeHint(rows, keys, streams)
		rawCapacity := cap(e.rawBlockScratch)
		oldCapacity := 0
		if rawCapacity < sizeHint {
			oldCapacity = rawCapacity
			rawCapacity = sizeHint + columnRetainedSemanticStreamV1RawBlockScratchGrowthSlack(sizeHint)
		}
		if int64(rawCapacity+oldCapacity+cap(keys)*int(unsafe.Sizeof(""))) > e.outputBudget {
			return nil, time.Since(rawStart), 0, fmt.Errorf("%w: retained raw block scratch exceeds encoding budget %d", ErrPreparedInsertResourceLimit, e.outputBudget)
		}
	}
	raw, err := encodeColumnRetainedSemanticStreamV1RawBlockFromStreamsInto(rows, streams, e.rawBlockScratch)
	if err != nil {
		return nil, time.Since(rawStart), 0, err
	}
	rawDuration := time.Since(rawStart)
	storedStart := time.Now()
	block, err := e.encodeWithRawLimitBudget(raw, compressedRawLimit, e.outputBudget)
	if err != nil {
		return nil, rawDuration, time.Since(storedStart), err
	}
	if columnRetainedSemanticStreamSlicesShareStart(block, raw) {
		if e.outputBudget > 0 {
			// The prepared block takes ownership of the raw buffer. Keeping a
			// scratch copy would add a second raw-sized allocation to the peak.
			e.rawBlockScratch = nil
			return block, rawDuration, time.Since(storedStart), nil
		}
		block = append([]byte(nil), block...)
	}
	storedDuration := time.Since(storedStart)
	e.retainRawBlockScratch(raw)
	return block, rawDuration, storedDuration, nil
}

func (e *columnRetainedSemanticStreamV1StoredBlockEncoder) retainRawBlockScratch(raw []byte) {
	if cap(raw) > columnRetainedSemanticStreamV1RawBlockScratchMaxRetainedBytes {
		e.rawBlockScratch = nil
		return
	}
	e.rawBlockScratch = raw[:0]
}

func columnRetainedSemanticStreamSlicesShareStart(a, b []byte) bool {
	return len(a) > 0 && len(b) > 0 && &a[0] == &b[0]
}

func (e *columnRetainedSemanticStreamV1StoredBlockEncoder) encodeWithRawLimit(raw []byte, compressedRawLimit int) ([]byte, error) {
	return e.encodeWithRawLimitBudget(raw, compressedRawLimit, 0)
}

// The prepared variant reserves the worst-case zstd output and wrapper before
// EncodeAll. The ordinary path keeps its historical allocation behavior.
func (e *columnRetainedSemanticStreamV1StoredBlockEncoder) encodeWithRawLimitBudget(raw []byte, compressedRawLimit int, outputBudget int64) ([]byte, error) {
	if !bytes.HasPrefix(raw, columnRetainedSemanticStreamV1BlockMagic) {
		return nil, errors.New("collections: retained block is not semantic-stream-v1 encoded")
	}
	if outputBudget > 0 && int64(cap(raw)) > outputBudget {
		return nil, fmt.Errorf("%w: retained block raw capacity %d exceeds encoding budget %d", ErrPreparedInsertResourceLimit, cap(raw), outputBudget)
	}
	if compressedRawLimit > 0 && len(raw) > compressedRawLimit {
		return raw, nil
	}
	if e == nil {
		return nil, errors.New("collections: semantic-stream-v1 retained block encoder is nil")
	}
	codec := resolveColumnRetainedSemanticStreamV1BlockCodec(e.codec)
	switch codec {
	case ColumnStoreTypedColumnCompressionNone:
		return raw, nil
	case ColumnStoreTypedColumnCompressionLZ4:
		if e.lz4Comp == nil {
			return nil, errors.New("collections: semantic-stream-v1 retained block lz4 encoder is closed")
		}
		maximumCompressed := lz4.CompressBlockBound(len(raw))
		if outputBudget > 0 {
			wrapperMaximum := len(columnRetainedSemanticStreamV1BlockLZ4Magic) + binary.MaxVarintLen64 + maximumCompressed
			peak := int64(cap(raw)) + int64(maximumCompressed) + 64<<10 + int64(wrapperMaximum)
			if peak > outputBudget {
				return nil, fmt.Errorf("%w: retained block output peak %d exceeds encoding budget %d", ErrPreparedInsertResourceLimit, peak, outputBudget)
			}
		}
		var rawLengthHeader [binary.MaxVarintLen64]byte
		headerLen := len(columnRetainedSemanticStreamV1BlockLZ4Magic) + binary.PutUvarint(rawLengthHeader[:], uint64(len(raw)))
		buf := make([]byte, headerLen+maximumCompressed)
		copy(buf, columnRetainedSemanticStreamV1BlockLZ4Magic)
		copy(buf[len(columnRetainedSemanticStreamV1BlockLZ4Magic):], rawLengthHeader[:headerLen-len(columnRetainedSemanticStreamV1BlockLZ4Magic)])
		n, err := e.lz4Comp.CompressBlock(raw, buf[headerLen:])
		if err != nil || n <= 0 || headerLen+n >= len(raw) {
			return raw, nil
		}
		return buf[:headerLen+n], nil
	case ColumnStoreTypedColumnCompressionSnappy:
		maximumCompressed := s2.MaxEncodedLen(len(raw))
		if maximumCompressed < 0 {
			return raw, nil
		}
		if outputBudget > 0 {
			wrapperMaximum := len(columnRetainedSemanticStreamV1BlockSnappyMagic) + binary.MaxVarintLen64 + maximumCompressed
			peak := int64(cap(raw)) + int64(maximumCompressed) + 64<<10 + int64(wrapperMaximum)
			if peak > outputBudget {
				return nil, fmt.Errorf("%w: retained block output peak %d exceeds encoding budget %d", ErrPreparedInsertResourceLimit, peak, outputBudget)
			}
		}
		var rawLengthHeader [binary.MaxVarintLen64]byte
		headerLen := len(columnRetainedSemanticStreamV1BlockSnappyMagic) + binary.PutUvarint(rawLengthHeader[:], uint64(len(raw)))
		buf := make([]byte, headerLen+maximumCompressed)
		copy(buf, columnRetainedSemanticStreamV1BlockSnappyMagic)
		copy(buf[len(columnRetainedSemanticStreamV1BlockSnappyMagic):], rawLengthHeader[:headerLen-len(columnRetainedSemanticStreamV1BlockSnappyMagic)])
		compressed := s2.EncodeSnappy(buf[headerLen:], raw)
		if headerLen+len(compressed) >= len(raw) {
			return raw, nil
		}
		return buf[:headerLen+len(compressed)], nil
	case TypedColumnCompressionMinLZ:
		maximumCompressed := minlz.MaxEncodedLen(len(raw))
		if maximumCompressed < 0 {
			return raw, nil
		}
		if outputBudget > 0 {
			wrapperMaximum := len(columnRetainedSemanticStreamV1BlockMinLZMagic) + binary.MaxVarintLen64 + maximumCompressed
			peak := int64(cap(raw)) + int64(maximumCompressed) + 64<<10 + int64(wrapperMaximum)
			if peak > outputBudget {
				return nil, fmt.Errorf("%w: retained block output peak %d exceeds encoding budget %d", ErrPreparedInsertResourceLimit, peak, outputBudget)
			}
		}
		var rawLengthHeader [binary.MaxVarintLen64]byte
		headerLen := len(columnRetainedSemanticStreamV1BlockMinLZMagic) + binary.PutUvarint(rawLengthHeader[:], uint64(len(raw)))
		buf := make([]byte, headerLen+maximumCompressed)
		copy(buf, columnRetainedSemanticStreamV1BlockMinLZMagic)
		copy(buf[len(columnRetainedSemanticStreamV1BlockMinLZMagic):], rawLengthHeader[:headerLen-len(columnRetainedSemanticStreamV1BlockMinLZMagic)])
		compressed, err := minlz.Encode(buf[headerLen:], raw, minlz.LevelFastestSIMD)
		if err != nil || headerLen+len(compressed) >= len(raw) {
			return raw, nil
		}
		return buf[:headerLen+len(compressed)], nil
	}
	if e.enc == nil {
		return nil, errors.New("collections: semantic-stream-v1 retained block zstd encoder is closed")
	}
	var dst []byte
	if outputBudget > 0 {
		maximumCompressed := e.enc.MaxEncodedSize(len(raw))
		wrapperMaximum := len(columnRetainedSemanticStreamV1BlockZSTDMagic) + binary.MaxVarintLen64 + maximumCompressed
		peak := int64(cap(raw)) + 3*int64(maximumCompressed) + 64<<10 + int64(wrapperMaximum)
		if peak > outputBudget {
			return nil, fmt.Errorf("%w: retained block output peak %d exceeds encoding budget %d", ErrPreparedInsertResourceLimit, peak, outputBudget)
		}
		if cap(e.zstdScratch) <= 2*maximumCompressed+64<<10 {
			dst = e.zstdScratch[:0]
		}
	} else {
		dst = e.zstdScratch[:0]
	}
	compressed := e.enc.EncodeAll(raw, dst)
	if cap(compressed) <= columnRetainedSemanticStreamV1ZSTDScratchMaxRetainedBytes {
		e.zstdScratch = compressed[:0]
	}
	var rawLengthHeader [binary.MaxVarintLen64]byte
	storedLength := len(columnRetainedSemanticStreamV1BlockZSTDMagic) + binary.PutUvarint(rawLengthHeader[:], uint64(len(raw))) + len(compressed)
	if storedLength >= len(raw) {
		return raw, nil
	}
	out := make([]byte, 0, storedLength)
	out = append(out, columnRetainedSemanticStreamV1BlockZSTDMagic...)
	out = binary.AppendUvarint(out, uint64(len(raw)))
	out = append(out, compressed...)
	return out, nil
}

func columnRetainedSemanticStreamV1CompressedBlockMagic(block []byte) ([]byte, bool) {
	switch {
	case bytes.HasPrefix(block, columnRetainedSemanticStreamV1BlockZSTDMagic):
		return columnRetainedSemanticStreamV1BlockZSTDMagic, true
	case bytes.HasPrefix(block, columnRetainedSemanticStreamV1BlockLZ4Magic):
		return columnRetainedSemanticStreamV1BlockLZ4Magic, true
	case bytes.HasPrefix(block, columnRetainedSemanticStreamV1BlockSnappyMagic):
		return columnRetainedSemanticStreamV1BlockSnappyMagic, true
	case bytes.HasPrefix(block, columnRetainedSemanticStreamV1BlockMinLZMagic):
		return columnRetainedSemanticStreamV1BlockMinLZMagic, true
	default:
		return nil, false
	}
}

func decodeColumnRetainedSemanticStreamV1StoredBlock(block []byte) ([]byte, error) {
	raw, _, err := decodeColumnRetainedSemanticStreamV1StoredBlockInto(block, nil)
	return raw, err
}

func decodeColumnRetainedSemanticStreamV1StoredBlockInto(block []byte, scratch []byte) ([]byte, bool, error) {
	if bytes.HasPrefix(block, columnRetainedSemanticStreamV1BlockMagic) {
		return block, false, nil
	}
	magic, ok := columnRetainedSemanticStreamV1CompressedBlockMagic(block)
	if !ok {
		return nil, false, errors.New("collections: retained block is not semantic-stream-v1 encoded")
	}
	off := len(magic)
	rawBytes, n, err := readColumnRetainedSemanticStreamV1Uvarint(block, off, "zstd raw block length")
	if err != nil {
		return nil, false, err
	}
	off += n
	if rawBytes == 0 {
		return nil, false, errors.New("collections: malformed semantic-stream-v1 retained block zero zstd raw length")
	}
	if rawBytes > maxColumnRetainedSemanticStreamV1CompressedRawBlockBytes {
		return nil, false, fmt.Errorf("collections: semantic-stream-v1 retained block zstd raw length %d exceeds max %d", rawBytes, maxColumnRetainedSemanticStreamV1CompressedRawBlockBytes)
	}
	if off >= len(block) {
		return nil, false, errors.New("collections: truncated semantic-stream-v1 retained block zstd payload")
	}
	var raw []byte
	switch {
	case bytes.Equal(magic, columnRetainedSemanticStreamV1BlockLZ4Magic):
		var dst []byte
		if cap(scratch) >= int(rawBytes) {
			dst = scratch[:int(rawBytes)]
		} else {
			dst = make([]byte, int(rawBytes))
		}
		decodedLen, err := lz4.UncompressBlock(block[off:], dst)
		if err != nil {
			return nil, false, fmt.Errorf("collections: decode semantic-stream-v1 retained block lz4 payload: %w", err)
		}
		if decodedLen != int(rawBytes) {
			return nil, false, fmt.Errorf("collections: semantic-stream-v1 retained block lz4 decoded length=%d want=%d", decodedLen, rawBytes)
		}
		raw = dst
	case bytes.Equal(magic, columnRetainedSemanticStreamV1BlockSnappyMagic):
		decodedLen, err := s2.DecodedLen(block[off:])
		if err != nil {
			return nil, false, fmt.Errorf("collections: decode semantic-stream-v1 retained block snappy length: %w", err)
		}
		if decodedLen != int(rawBytes) {
			return nil, false, fmt.Errorf("collections: semantic-stream-v1 retained block snappy decoded length=%d want=%d", decodedLen, rawBytes)
		}
		var dst []byte
		if cap(scratch) >= int(rawBytes) {
			dst = scratch[:int(rawBytes)]
		} else {
			dst = make([]byte, int(rawBytes))
		}
		raw, err = s2.Decode(dst, block[off:])
		if err != nil {
			return nil, false, fmt.Errorf("collections: decode semantic-stream-v1 retained block snappy payload: %w", err)
		}
	case bytes.Equal(magic, columnRetainedSemanticStreamV1BlockMinLZMagic):
		isMLZ, decodedLen, err := minlz.IsMinLZ(block[off:])
		if err != nil {
			return nil, false, fmt.Errorf("collections: decode semantic-stream-v1 retained block minlz length: %w", err)
		}
		if !isMLZ {
			return nil, false, errors.New("collections: semantic-stream-v1 retained block minlz payload is not valid minlz")
		}
		if decodedLen != int(rawBytes) {
			return nil, false, fmt.Errorf("collections: semantic-stream-v1 retained block minlz decoded length=%d want=%d", decodedLen, rawBytes)
		}
		var dst []byte
		if cap(scratch) >= int(rawBytes) {
			dst = scratch[:int(rawBytes)]
		} else {
			dst = make([]byte, int(rawBytes))
		}
		raw, err = minlz.Decode(dst, block[off:])
		if err != nil {
			return nil, false, fmt.Errorf("collections: decode semantic-stream-v1 retained block minlz payload: %w", err)
		}
		if len(raw) != int(rawBytes) {
			return nil, false, fmt.Errorf("collections: semantic-stream-v1 retained block minlz decoded length=%d want=%d", len(raw), rawBytes)
		}
	default:
		dec, err := getColumnRetainedSemanticStreamV1ZSTDDecoder()
		if err != nil {
			return nil, false, fmt.Errorf("collections: create semantic-stream-v1 retained block zstd decoder: %w", err)
		}
		// +zstdDecodeFastSlack (+32 B) exits zstd's bounds-exact _safe_ asm fallback.
		needCap := int(rawBytes) + zstdDecodeFastSlack
		var dst []byte
		if cap(scratch) >= needCap {
			dst = scratch[:0]
		} else {
			dst = make([]byte, 0, needCap)
		}
		raw, err = dec.DecodeAll(block[off:], dst)
		if err != nil {
			dec.Close()
			return nil, false, fmt.Errorf("collections: decode semantic-stream-v1 retained block zstd payload: %w", err)
		}
		putColumnRetainedSemanticStreamV1ZSTDDecoder(dec)
		if len(raw) != int(rawBytes) {
			return nil, false, fmt.Errorf("collections: semantic-stream-v1 retained block zstd decoded length=%d want=%d", len(raw), rawBytes)
		}
	}
	if !bytes.HasPrefix(raw, columnRetainedSemanticStreamV1BlockMagic) {
		return nil, false, errors.New("collections: semantic-stream-v1 retained block zstd payload decoded to invalid block")
	}
	return raw, true, nil
}

func getColumnRetainedSemanticStreamV1ZSTDDecoder() (*zstd.Decoder, error) {
	select {
	case dec := <-columnRetainedSemanticStreamV1ZSTDDecoderPool:
		return dec, nil
	default:
	}
	return zstd.NewReader(nil,
		zstd.WithDecoderConcurrency(1),
		zstd.WithDecoderMaxMemory(maxColumnRetainedSemanticStreamV1CompressedRawBlockBytes),
		zstd.WithDecodeAllCapLimit(true),
	)
}

func putColumnRetainedSemanticStreamV1ZSTDDecoder(dec *zstd.Decoder) {
	if dec == nil {
		return
	}
	select {
	case columnRetainedSemanticStreamV1ZSTDDecoderPool <- dec:
	default:
		dec.Close()
	}
}

func collectColumnRetainedSemanticStreamPaths(raw json.RawMessage, path []string, row uint64, streams *columnRetainedSemanticStreamStreams) error {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		trimmed = []byte("null")
	}
	switch trimmed[0] {
	case '{':
		var obj map[string]json.RawMessage
		if err := json.Unmarshal(trimmed, &obj); err != nil {
			return err
		}
		if len(obj) == 0 && len(path) > 0 {
			appendColumnRetainedSemanticStreamValue(path, row, trimmed, streams)
			return nil
		}
		keys := make([]string, 0, len(obj))
		for key := range obj {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		for _, key := range keys {
			nextPath := append(append([]string(nil), path...), key)
			if err := collectColumnRetainedSemanticStreamPaths(obj[key], nextPath, row, streams); err != nil {
				return err
			}
		}
	case '[':
		if len(path) == 0 {
			return errors.New("semantic-stream-v1 retained root must be a JSON object")
		}
		appendColumnRetainedSemanticStreamValue(path, row, trimmed, streams)
	default:
		if len(path) == 0 {
			return errors.New("semantic-stream-v1 retained root must be a JSON object")
		}
		appendColumnRetainedSemanticStreamValue(path, row, trimmed, streams)
	}
	return nil
}

func collectColumnRetainedSemanticStreamV1RetainedJSONParserDocument(cfg ColumnStoreConfig, skip *columnRetainedSemanticStreamV1RetainedSkipTrie, document []byte, row uint64, streamEntryCapacity int, streams *columnRetainedSemanticStreamStreams, pathInterner *columnRetainedSemanticStreamV1PathSegmentInterner, declared *columnRetainedSemanticStreamV1DeclaredPathTrie, declaredValues []columnDeclaredValue, declaredStringInterner *columnDeclaredStringInterner) ([]columnDeclaredValue, error) {
	return collectColumnRetainedSemanticStreamV1RetainedJSONParserDocumentTrusted(cfg, skip, document, row, streamEntryCapacity, streams, pathInterner, declared, declaredValues, declaredStringInterner, false)
}

func collectColumnRetainedSemanticStreamV1RetainedJSONParserDocumentTrusted(cfg ColumnStoreConfig, skip *columnRetainedSemanticStreamV1RetainedSkipTrie, document []byte, row uint64, streamEntryCapacity int, streams *columnRetainedSemanticStreamStreams, pathInterner *columnRetainedSemanticStreamV1PathSegmentInterner, declared *columnRetainedSemanticStreamV1DeclaredPathTrie, declaredValues []columnDeclaredValue, declaredStringInterner *columnDeclaredStringInterner, trustedValidJSON bool) ([]columnDeclaredValue, error) {
	if cfg.RetainedPayload != ColumnRetainedPayloadNonColumn {
		return nil, fmt.Errorf("collections: retained payload policy %q cannot produce object payload", cfg.RetainedPayload)
	}
	if !trustedValidJSON && !gjson.ValidBytes(document) {
		return nil, errors.New("collections: invalid JSON document for column retained payload: invalid JSON")
	}
	if !jsonDocumentLooksObject(document) {
		return nil, errors.New("collections: column retained payload root must be a JSON object")
	}
	var valuesRaw []jsonParserIndexValue
	if declared != nil {
		var stackValues [8]jsonParserIndexValue
		valuesRaw = stackValues[:]
		if len(cfg.Columns) > len(stackValues) {
			valuesRaw = make([]jsonParserIndexValue, len(cfg.Columns))
		} else {
			valuesRaw = valuesRaw[:len(cfg.Columns)]
		}
	}
	if err := collectColumnRetainedSemanticStreamJSONParserObjectPathsWithSkip(document, nil, row, streamEntryCapacity, skip, streams, pathInterner, declared, valuesRaw); err != nil {
		return nil, err
	}
	if pathInterner != nil && pathInterner.err != nil {
		return nil, pathInterner.err
	}
	if streams != nil && streams.err != nil {
		return nil, streams.err
	}
	if declared == nil {
		return nil, nil
	}
	values := declaredValues
	if values == nil && len(cfg.Columns) == 0 {
		values = make([]columnDeclaredValue, 0)
	}
	if len(values) != len(cfg.Columns) {
		values = make([]columnDeclaredValue, len(cfg.Columns))
	}
	var scratch []byte
	for colIdx, col := range cfg.Columns {
		var stringInterner *columnDeclaredStringInterner
		if col.ValueType == ColumnStoreValueString && col.Dictionary {
			stringInterner = declaredStringInterner
		}
		value, err := convertColumnDeclaredJSONParserValueWithStringInterner(col, valuesRaw[colIdx], &scratch, stringInterner)
		if err != nil {
			if errors.Is(err, ErrPreparedInsertResourceLimit) {
				return nil, err
			}
			return nil, fmt.Errorf("%w: column[%d] %q: %v", ErrColumnDeclaredValueUnsupported, colIdx, col.Name, err)
		}
		values[colIdx] = value
	}
	return values, nil
}

func collectColumnRetainedSemanticStreamJSONParserPaths(raw []byte, dataType jsonparser.ValueType, path []string, row uint64, streamEntryCapacity int, streams *columnRetainedSemanticStreamStreams, pathInterner *columnRetainedSemanticStreamV1PathSegmentInterner) error {
	switch dataType {
	case jsonparser.Object:
		return collectColumnRetainedSemanticStreamJSONParserObjectPaths(raw, path, row, streamEntryCapacity, streams, pathInterner)
	case jsonparser.Array, jsonparser.String, jsonparser.Number, jsonparser.Boolean, jsonparser.Null:
		if len(path) == 0 {
			return errors.New("semantic-stream-v1 retained root must be a JSON object")
		}
		appendColumnRetainedSemanticStreamValueNoCopy(path, row, raw, streamEntryCapacity, streams)
		if streams != nil && streams.err != nil {
			return streams.err
		}
		return nil
	default:
		return fmt.Errorf("unsupported semantic-stream-v1 retained value type %s", dataType)
	}
}

func collectColumnRetainedSemanticStreamJSONParserObjectPaths(raw []byte, path []string, row uint64, streamEntryCapacity int, streams *columnRetainedSemanticStreamStreams, pathInterner *columnRetainedSemanticStreamV1PathSegmentInterner) error {
	type retainedObjectValue struct {
		path      string
		raw       []byte
		valueType jsonparser.ValueType
	}
	var retainedObjectValueStack [8]retainedObjectValue
	retainedObjectValues := retainedObjectValueStack[:0]
	if err := jsonparser.ObjectEach(raw, func(key, value []byte, dataType jsonparser.ValueType, valueEndOffset int) error {
		valueRaw, err := columnRetainedSemanticStreamV1JSONParserRawValue(raw, value, dataType, valueEndOffset)
		if err != nil {
			return err
		}
		valuePath := pathInterner.intern(key)
		if pathInterner != nil && pathInterner.err != nil {
			return pathInterner.err
		}
		for i := range retainedObjectValues {
			if retainedObjectValues[i].path == valuePath {
				retainedObjectValues[i] = retainedObjectValue{path: valuePath, raw: valueRaw, valueType: dataType}
				return nil
			}
		}
		retainedObjectValues = append(retainedObjectValues, retainedObjectValue{path: valuePath, raw: valueRaw, valueType: dataType})
		return nil
	}); err != nil {
		return err
	}
	if len(retainedObjectValues) == 0 {
		if len(path) > 0 {
			trimmed := bytes.TrimSpace(raw)
			if len(trimmed) == 0 {
				trimmed = []byte("{}")
			}
			appendColumnRetainedSemanticStreamValueNoCopy(path, row, trimmed, streamEntryCapacity, streams)
		}
		return nil
	}
	slices.SortFunc(retainedObjectValues, func(a, b retainedObjectValue) int {
		return strings.Compare(a.path, b.path)
	})
	var pathStack [8]string
	for _, value := range retainedObjectValues {
		var nextPath []string
		if len(path) == 0 && cap(path) == 0 {
			nextPath = append(pathStack[:0], value.path)
		} else {
			nextPath = append(path, value.path)
		}
		if err := collectColumnRetainedSemanticStreamJSONParserPaths(value.raw, value.valueType, nextPath, row, streamEntryCapacity, streams, pathInterner); err != nil {
			return err
		}
	}
	return nil
}

func collectColumnRetainedSemanticStreamJSONParserObjectPathsWithSkip(raw []byte, path []string, row uint64, streamEntryCapacity int, skip *columnRetainedSemanticStreamV1RetainedSkipTrie, streams *columnRetainedSemanticStreamStreams, pathInterner *columnRetainedSemanticStreamV1PathSegmentInterner, declared *columnRetainedSemanticStreamV1DeclaredPathTrie, declaredValues []jsonParserIndexValue) error {
	type retainedObjectValue struct {
		path         string
		raw          []byte
		declaredRaw  []byte
		valueType    jsonparser.ValueType
		skip         *columnRetainedSemanticStreamV1RetainedSkipTrie
		skipTerminal bool
		declared     *columnRetainedSemanticStreamV1DeclaredPathTrie
	}
	var retainedObjectValueStack [8]retainedObjectValue
	retainedObjectValues := retainedObjectValueStack[:0]
	if err := jsonparser.ObjectEach(raw, func(key, value []byte, dataType jsonparser.ValueType, valueEndOffset int) error {
		var childSkip *columnRetainedSemanticStreamV1RetainedSkipTrie
		if skip != nil {
			childSkip = skip.lookupBytes(key)
		}
		var childDeclared *columnRetainedSemanticStreamV1DeclaredPathTrie
		if declared != nil {
			childDeclared = declared.lookupBytes(key)
		}
		if childSkip != nil && childSkip.terminal && childDeclared == nil {
			return nil
		}
		if childSkip != nil && childSkip.terminal && childDeclared != nil && !childDeclared.hasChildren() {
			valueRaw := jsonParserIndexValue{raw: value, valueType: dataType}
			for _, colIdx := range childDeclared.columnIndexes {
				declaredValues[colIdx] = valueRaw
			}
			return nil
		}
		valuePath := pathInterner.intern(key)
		if pathInterner != nil && pathInterner.err != nil {
			return pathInterner.err
		}
		nextValue := retainedObjectValue{
			path:         valuePath,
			declaredRaw:  value,
			valueType:    dataType,
			declared:     childDeclared,
			skipTerminal: childSkip != nil && childSkip.terminal,
		}
		valueRaw, err := columnRetainedSemanticStreamV1JSONParserRawValue(raw, value, dataType, valueEndOffset)
		if err != nil {
			return err
		}
		nextValue.raw = valueRaw
		if childSkip != nil && childSkip.hasChildren() && dataType == jsonparser.Object {
			nextValue.skip = childSkip
		}
		for i := range retainedObjectValues {
			if retainedObjectValues[i].path == valuePath {
				retainedObjectValues[i] = nextValue
				return nil
			}
		}
		retainedObjectValues = append(retainedObjectValues, nextValue)
		return nil
	}); err != nil {
		return err
	}
	if len(retainedObjectValues) == 0 {
		if len(path) > 0 {
			appendColumnRetainedSemanticStreamValueNoCopy(path, row, []byte("{}"), streamEntryCapacity, streams)
		}
		return nil
	}
	slices.SortFunc(retainedObjectValues, func(a, b retainedObjectValue) int {
		return strings.Compare(a.path, b.path)
	})
	var pathStack [8]string
	retainedAny := false
	for _, value := range retainedObjectValues {
		var nextPath []string
		if len(path) == 0 && cap(path) == 0 {
			nextPath = append(pathStack[:0], value.path)
		} else {
			nextPath = append(path, value.path)
		}
		if value.declared != nil {
			if len(value.declared.columnIndexes) > 0 {
				for _, colIdx := range value.declared.columnIndexes {
					declaredValues[colIdx] = jsonParserIndexValue{raw: value.declaredRaw, valueType: value.valueType}
				}
			}
			if value.skipTerminal {
				if value.declared.hasChildren() && value.valueType == jsonparser.Object {
					if err := collectColumnRetainedSemanticStreamJSONParserDeclaredPaths(value.raw, value.declared, declaredValues); err != nil {
						return err
					}
				}
				continue
			}
		}
		if value.skip != nil {
			retainedAny = true
			if err := collectColumnRetainedSemanticStreamJSONParserObjectPathsWithSkip(value.raw, nextPath, row, streamEntryCapacity, value.skip, streams, pathInterner, value.declared, declaredValues); err != nil {
				return err
			}
			continue
		}
		if value.declared != nil && value.declared.hasChildren() && value.valueType == jsonparser.Object {
			retainedAny = true
			if err := collectColumnRetainedSemanticStreamJSONParserObjectPathsWithSkip(value.raw, nextPath, row, streamEntryCapacity, nil, streams, pathInterner, value.declared, declaredValues); err != nil {
				return err
			}
			continue
		}
		retainedAny = true
		if err := collectColumnRetainedSemanticStreamJSONParserPaths(value.raw, value.valueType, nextPath, row, streamEntryCapacity, streams, pathInterner); err != nil {
			return err
		}
	}
	if !retainedAny && len(path) > 0 {
		appendColumnRetainedSemanticStreamValueNoCopy(path, row, []byte("{}"), streamEntryCapacity, streams)
	}
	return nil
}

func collectColumnRetainedSemanticStreamJSONParserDeclaredPaths(raw []byte, declared *columnRetainedSemanticStreamV1DeclaredPathTrie, declaredValues []jsonParserIndexValue) error {
	if !declared.hasChildren() {
		return nil
	}
	type declaredObjectValue struct {
		raw       []byte
		valueType jsonparser.ValueType
		declared  *columnRetainedSemanticStreamV1DeclaredPathTrie
	}
	var stack [8]declaredObjectValue
	values := stack[:0]
	if err := jsonparser.ObjectEach(raw, func(key, value []byte, dataType jsonparser.ValueType, _ int) error {
		child := declared.lookupBytes(key)
		if child == nil {
			return nil
		}
		nextValue := declaredObjectValue{raw: value, valueType: dataType, declared: child}
		for i := range values {
			if values[i].declared == child {
				values[i] = nextValue
				return nil
			}
		}
		values = append(values, nextValue)
		return nil
	}); err != nil {
		return err
	}
	for _, value := range values {
		if len(value.declared.columnIndexes) > 0 {
			for _, colIdx := range value.declared.columnIndexes {
				declaredValues[colIdx] = jsonParserIndexValue{raw: value.raw, valueType: value.valueType}
			}
		}
		if value.declared.hasChildren() && value.valueType == jsonparser.Object {
			if err := collectColumnRetainedSemanticStreamJSONParserDeclaredPaths(value.raw, value.declared, declaredValues); err != nil {
				return err
			}
		}
	}
	return nil
}

func collectColumnRetainedSemanticStreamObjectPaths(obj map[string]any, path []string, row uint64, streams *columnRetainedSemanticStreamStreams) error {
	if len(obj) == 0 {
		if len(path) > 0 {
			return appendColumnRetainedSemanticStreamJSONValue(path, row, obj, streams)
		}
		return nil
	}
	keys := make([]string, 0, len(obj))
	for key := range obj {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	var pathStack [8]string
	for _, key := range keys {
		var nextPath []string
		if len(path) == 0 && cap(path) == 0 {
			nextPath = append(pathStack[:0], key)
		} else {
			nextPath = append(path, key)
		}
		if err := collectColumnRetainedSemanticStreamAnyPaths(obj[key], nextPath, row, streams); err != nil {
			return err
		}
	}
	return nil
}

func collectColumnRetainedSemanticStreamAnyPaths(value any, path []string, row uint64, streams *columnRetainedSemanticStreamStreams) error {
	switch typed := value.(type) {
	case map[string]any:
		return collectColumnRetainedSemanticStreamObjectPaths(typed, path, row, streams)
	default:
		return appendColumnRetainedSemanticStreamJSONValue(path, row, typed, streams)
	}
}

func appendColumnRetainedSemanticStreamJSONValue(path []string, row uint64, value any, streams *columnRetainedSemanticStreamStreams) error {
	raw, err := json.Marshal(value)
	if err != nil {
		return fmt.Errorf("collections: encode semantic-stream-v1 retained value: %w", err)
	}
	appendColumnRetainedSemanticStreamValue(path, row, raw, streams)
	return nil
}

func appendColumnRetainedSemanticStreamValue(path []string, row uint64, raw []byte, streams *columnRetainedSemanticStreamStreams) {
	appendColumnRetainedSemanticStreamValueWithOwnership(path, row, append([]byte(nil), raw...), 0, streams)
}

func appendColumnRetainedSemanticStreamValueNoCopy(path []string, row uint64, raw []byte, streamEntryCapacity int, streams *columnRetainedSemanticStreamStreams) {
	appendColumnRetainedSemanticStreamValueWithOwnership(path, row, raw, streamEntryCapacity, streams)
}

func appendColumnRetainedSemanticStreamValueWithOwnership(path []string, row uint64, raw []byte, streamEntryCapacity int, streams *columnRetainedSemanticStreamStreams) {
	streams.appendValue(path, row, raw, streamEntryCapacity)
}

func columnRetainedSemanticStreamPathKey(path []string) string {
	capacity := 0
	for _, segment := range path {
		capacity += columnRetainedSemanticStreamDecimalSize(len(segment)) + 1 + len(segment) + 1
	}
	out := make([]byte, 0, capacity)
	for _, segment := range path {
		out = strconv.AppendInt(out, int64(len(segment)), 10)
		out = append(out, ':')
		out = append(out, segment...)
		out = append(out, 0)
	}
	return string(out)
}

func columnRetainedSemanticStreamDecimalSize(n int) int {
	if n < 10 {
		return 1
	}
	size := 0
	for n > 0 {
		size++
		n /= 10
	}
	return size
}

func columnRetainedSemanticStreamV1UvarintSize(v uint64) int {
	size := 1
	for v >= 0x80 {
		size++
		v >>= 7
	}
	return size
}

func decodeColumnRetainedSemanticStreamV1BlockRowJSON(block []byte, row uint64) ([]byte, error) {
	obj, err := decodeColumnRetainedSemanticStreamV1BlockRowObject(block, row)
	if err != nil {
		return nil, err
	}
	out, err := json.Marshal(obj)
	if err != nil {
		return nil, fmt.Errorf("collections: encode semantic-stream-v1 retained row: %w", err)
	}
	return out, nil
}

func decodeColumnRetainedSemanticStreamV1BlockRowsJSON(block []byte) ([][]byte, error) {
	raw, err := decodeColumnRetainedSemanticStreamV1StoredBlock(block)
	if err != nil {
		return nil, err
	}
	reader := bytes.NewReader(raw[len(columnRetainedSemanticStreamV1BlockMagic):])
	rows, err := binary.ReadUvarint(reader)
	if err != nil {
		return nil, errors.New("collections: malformed semantic-stream-v1 retained block row count")
	}
	if rows == 0 {
		return nil, errors.New("collections: malformed semantic-stream-v1 retained block zero rows")
	}
	if rows > uint64(int(^uint(0)>>1)) {
		return nil, errors.New("collections: semantic-stream-v1 retained block row count too large")
	}
	if err := validateColumnRetainedSemanticStreamV1BlockRows(rows); err != nil {
		return nil, err
	}
	pathCount, err := binary.ReadUvarint(reader)
	if err != nil {
		return nil, errors.New("collections: malformed semantic-stream-v1 retained block path count")
	}
	objects := make([]map[string]any, int(rows))
	for pathOrdinal := uint64(0); pathOrdinal < pathCount; pathOrdinal++ {
		path, err := readColumnRetainedSemanticStreamV1Path(reader)
		if err != nil {
			return nil, err
		}
		entryCount, err := binary.ReadUvarint(reader)
		if err != nil {
			return nil, errors.New("collections: malformed semantic-stream-v1 retained block entry count")
		}
		var last uint64
		for entryOrdinal := uint64(0); entryOrdinal < entryCount; entryOrdinal++ {
			delta, err := binary.ReadUvarint(reader)
			if err != nil {
				return nil, errors.New("collections: malformed semantic-stream-v1 retained block row delta")
			}
			entryRow, err := columnRetainedSemanticStreamV1EntryRow(last, delta, entryOrdinal, rows)
			if err != nil {
				return nil, err
			}
			last = entryRow
			valueLen, err := binary.ReadUvarint(reader)
			if err != nil {
				return nil, errors.New("collections: malformed semantic-stream-v1 retained block value length")
			}
			if valueLen > uint64(reader.Len()) {
				return nil, errors.New("collections: truncated semantic-stream-v1 retained block value")
			}
			value := make([]byte, int(valueLen))
			if _, err := reader.Read(value); err != nil {
				return nil, err
			}
			decoded := json.RawMessage(value)
			if !json.Valid(decoded) {
				return nil, errors.New("collections: decode semantic-stream-v1 retained value: invalid JSON")
			}
			obj := objects[int(entryRow)]
			if obj == nil {
				obj = make(map[string]any)
				objects[int(entryRow)] = obj
			}
			if err := setColumnRetainedSemanticStreamPathValue(obj, path, decoded); err != nil {
				return nil, err
			}
		}
	}
	if reader.Len() != 0 {
		return nil, errors.New("collections: trailing semantic-stream-v1 retained block bytes")
	}
	out := make([][]byte, len(objects))
	for i, obj := range objects {
		if obj == nil {
			obj = make(map[string]any)
		}
		rowJSON, err := json.Marshal(obj)
		if err != nil {
			return nil, fmt.Errorf("collections: encode semantic-stream-v1 retained row: %w", err)
		}
		out[i] = rowJSON
	}
	return out, nil
}

func decodeColumnRetainedSemanticStreamV1BlockRowObject(block []byte, row uint64) (map[string]any, error) {
	scratch := getColumnRetainedSemanticStreamV1RawBlockScratch()
	raw, ownsRaw, err := decodeColumnRetainedSemanticStreamV1StoredBlockInto(block, scratch)
	if err != nil {
		putColumnRetainedSemanticStreamV1RawBlockScratch(scratch)
		return nil, err
	}
	if ownsRaw {
		defer putColumnRetainedSemanticStreamV1RawBlockScratch(raw)
	} else {
		putColumnRetainedSemanticStreamV1RawBlockScratch(scratch)
	}
	data := raw[len(columnRetainedSemanticStreamV1BlockMagic):]
	off := 0
	rows, n := binary.Uvarint(data[off:])
	if n <= 0 {
		return nil, errors.New("collections: malformed semantic-stream-v1 retained block row count")
	}
	off += n
	if err := validateColumnRetainedSemanticStreamV1BlockRows(rows); err != nil {
		return nil, err
	}
	if row >= rows {
		return nil, fmt.Errorf("collections: semantic-stream-v1 row %d outside block rows %d", row, rows)
	}
	pathCount, n := binary.Uvarint(data[off:])
	if n <= 0 {
		return nil, errors.New("collections: malformed semantic-stream-v1 retained block path count")
	}
	off += n
	obj := make(map[string]any, 4)
	nData := len(data)
	for pathOrdinal := uint64(0); pathOrdinal < pathCount; pathOrdinal++ {
		pathStart := off
		nextOff, err := skipColumnRetainedSemanticStreamV1PathSlice(data, off)
		if err != nil {
			return nil, err
		}
		off = nextOff
		entryCount, n := binary.Uvarint(data[off:])
		if n <= 0 {
			return nil, errors.New("collections: malformed semantic-stream-v1 retained block entry count")
		}
		off += n
		var last uint64
		var decodedPath []string
		for entryOrdinal := uint64(0); entryOrdinal < entryCount; entryOrdinal++ {
			var delta uint64
			var valueLen uint64
			if off+2 <= nData {
				b0 := data[off]
				b1 := data[off+1]
				if b0 < 0x80 && b1 < 0x80 {
					delta = uint64(b0)
					valueLen = uint64(b1)
					off += 2
					goto haveEntryHeader
				}
			}
			if off < nData && data[off] < 0x80 {
				delta = uint64(data[off])
				off++
			} else {
				var n int
				delta, n = binary.Uvarint(data[off:])
				if n <= 0 {
					return nil, errors.New("collections: malformed semantic-stream-v1 retained block row delta")
				}
				off += n
			}
			if off < nData && data[off] < 0x80 {
				valueLen = uint64(data[off])
				off++
			} else {
				var n int
				valueLen, n = binary.Uvarint(data[off:])
				if n <= 0 {
					return nil, errors.New("collections: malformed semantic-stream-v1 retained block value length")
				}
				off += n
			}
		haveEntryHeader:
			var entryRow uint64
			if entryOrdinal == 0 {
				entryRow = delta
			} else {
				if delta > ^uint64(0)-last {
					return nil, errors.New("collections: malformed semantic-stream-v1 retained block row delta overflow")
				}
				entryRow = last + delta
			}
			if entryRow >= rows {
				return nil, fmt.Errorf("collections: semantic-stream-v1 entry row %d outside block rows %d", entryRow, rows)
			}
			last = entryRow
			if valueLen > uint64(nData-off) {
				return nil, errors.New("collections: truncated semantic-stream-v1 retained block value")
			}
			valStart := off
			off += int(valueLen)
			if entryRow != row {
				continue
			}
			value := data[valStart:off]
			if !json.Valid(value) {
				return nil, errors.New("collections: decode semantic-stream-v1 retained value: invalid JSON")
			}
			if decodedPath == nil {
				decodedPath, err = readColumnRetainedSemanticStreamV1PathSlice(data, pathStart)
				if err != nil {
					return nil, err
				}
			}
			var decoded any
			if bytes.Equal(bytes.TrimSpace(value), columnRetainedSemanticStreamEmptyObjectBytes) {
				decoded = make(map[string]any)
			} else {
				decoded = json.RawMessage(append([]byte(nil), value...))
			}
			if err := setColumnRetainedSemanticStreamPathValue(obj, decodedPath, decoded); err != nil {
				return nil, err
			}
		}
	}
	if off != len(data) {
		return nil, errors.New("collections: trailing semantic-stream-v1 retained block bytes")
	}
	return obj, nil
}

func skipColumnRetainedSemanticStreamV1PathSlice(data []byte, off int) (int, error) {
	segmentCount, n := binary.Uvarint(data[off:])
	if n <= 0 {
		return 0, errors.New("collections: malformed semantic-stream-v1 retained block path segment count")
	}
	off += n
	if segmentCount > uint64(int(^uint(0)>>1)) {
		return 0, errors.New("collections: semantic-stream-v1 retained block path too large")
	}
	for i := uint64(0); i < segmentCount; i++ {
		segmentLen, n := binary.Uvarint(data[off:])
		if n <= 0 {
			return 0, errors.New("collections: malformed semantic-stream-v1 retained block path segment length")
		}
		off += n
		if segmentLen > uint64(len(data)-off) {
			return 0, errors.New("collections: truncated semantic-stream-v1 retained block path segment")
		}
		off += int(segmentLen)
	}
	return off, nil
}

func readColumnRetainedSemanticStreamV1PathSlice(data []byte, off int) ([]string, error) {
	segmentCount, n := binary.Uvarint(data[off:])
	if n <= 0 {
		return nil, errors.New("collections: malformed semantic-stream-v1 retained block path segment count")
	}
	off += n
	if segmentCount > uint64(int(^uint(0)>>1)) {
		return nil, errors.New("collections: semantic-stream-v1 retained block path too large")
	}
	path := make([]string, int(segmentCount))
	for i := range path {
		segmentLen, n := binary.Uvarint(data[off:])
		if n <= 0 {
			return nil, errors.New("collections: malformed semantic-stream-v1 retained block path segment length")
		}
		off += n
		if segmentLen > uint64(len(data)-off) {
			return nil, errors.New("collections: truncated semantic-stream-v1 retained block path segment")
		}
		path[i] = string(data[off : off+int(segmentLen)])
		off += int(segmentLen)
	}
	return path, nil
}

func readColumnRetainedSemanticStreamV1Path(reader *bytes.Reader) ([]string, error) {
	segmentCount, err := binary.ReadUvarint(reader)
	if err != nil {
		return nil, errors.New("collections: malformed semantic-stream-v1 retained block path segment count")
	}
	if segmentCount > uint64(int(^uint(0)>>1)) {
		return nil, errors.New("collections: semantic-stream-v1 retained block path too large")
	}
	path := make([]string, int(segmentCount))
	for i := range path {
		segmentLen, err := binary.ReadUvarint(reader)
		if err != nil {
			return nil, errors.New("collections: malformed semantic-stream-v1 retained block path segment length")
		}
		if segmentLen > uint64(reader.Len()) {
			return nil, errors.New("collections: truncated semantic-stream-v1 retained block path segment")
		}
		buf := make([]byte, int(segmentLen))
		if _, err := reader.Read(buf); err != nil {
			return nil, err
		}
		path[i] = string(buf)
	}
	return path, nil
}

func setColumnRetainedSemanticStreamPathValue(root map[string]any, path []string, value any) error {
	if len(path) == 0 {
		return errors.New("collections: semantic-stream-v1 retained value has empty object path")
	}
	current := root
	for _, segment := range path[:len(path)-1] {
		next, ok := current[segment]
		if !ok {
			child := make(map[string]any)
			current[segment] = child
			current = child
			continue
		}
		child, ok := next.(map[string]any)
		if !ok {
			return fmt.Errorf("collections: semantic-stream-v1 retained path conflict at %q", segment)
		}
		current = child
	}
	current[path[len(path)-1]] = value
	return nil
}

type columnRetainedSemanticStreamV1BlockLayoutCollector struct {
	primaryLocatorBytes int64
	storedBlockBytes    int64
	blockHeaderBytes    int64
	rawBlockBytes       int64
	pathMetadataBytes   int64
	entryMetadataBytes  int64
	scalarValueBytes    int64
	pathStreamCount     int64
	valueCount          int64
	blockCount          int
	codecs              map[string]*ColumnRetainedSemanticStreamV1CodecStat
	paths               map[string]*columnRetainedSemanticStreamV1PathLayoutCollector
	zstdEncoder         *zstd.Encoder
	pathOnly            bool
}

type columnRetainedSemanticStreamV1PathLayoutCollector struct {
	stat        ColumnRetainedSemanticStreamV1PathLayoutStat
	zstdCounter columnRetainedPayloadCountingWriter
	zstdWriter  *zstd.Encoder
}

func newColumnRetainedSemanticStreamV1BlockLayoutCollector() (*columnRetainedSemanticStreamV1BlockLayoutCollector, error) {
	enc, err := zstd.NewWriter(nil,
		zstd.WithEncoderLevel(zstd.SpeedFastest),
		zstd.WithEncoderCRC(false),
		zstd.WithEncoderConcurrency(1),
	)
	if err != nil {
		return nil, fmt.Errorf("collections: create semantic-stream-v1 block zstd oracle: %w", err)
	}
	return &columnRetainedSemanticStreamV1BlockLayoutCollector{
		codecs: map[string]*ColumnRetainedSemanticStreamV1CodecStat{
			"snappy": {Codec: "snappy"},
			"lz4":    {Codec: "lz4"},
			"zstd":   {Codec: "zstd"},
		},
		paths:       make(map[string]*columnRetainedSemanticStreamV1PathLayoutCollector),
		zstdEncoder: enc,
	}, nil
}

func newColumnRetainedSemanticStreamV1PathCollector() *columnRetainedSemanticStreamV1BlockLayoutCollector {
	return &columnRetainedSemanticStreamV1BlockLayoutCollector{
		paths:    make(map[string]*columnRetainedSemanticStreamV1PathLayoutCollector),
		pathOnly: true,
	}
}

func (c *columnRetainedSemanticStreamV1BlockLayoutCollector) close() {
	if c == nil {
		return
	}
	if c.zstdEncoder != nil {
		c.zstdEncoder.Close()
		c.zstdEncoder = nil
	}
	for _, stream := range c.paths {
		if stream.zstdWriter != nil {
			_ = stream.zstdWriter.Close()
			stream.zstdWriter = nil
		}
	}
}

func (c *columnRetainedSemanticStreamV1BlockLayoutCollector) addBlock(block []byte) error {
	if c == nil {
		return nil
	}
	raw, err := decodeColumnRetainedSemanticStreamV1StoredBlock(block)
	if err != nil {
		return err
	}
	off := len(columnRetainedSemanticStreamV1BlockMagic)
	rows, n, err := readColumnRetainedSemanticStreamV1Uvarint(raw, off, "row count")
	if err != nil {
		return err
	}
	off += n
	if err := validateColumnRetainedSemanticStreamV1BlockRows(rows); err != nil {
		return err
	}
	pathCount, n, err := readColumnRetainedSemanticStreamV1Uvarint(raw, off, "path count")
	if err != nil {
		return err
	}
	off += n
	blockHeaderBytes := off

	if !c.pathOnly {
		c.blockCount++
		c.storedBlockBytes += int64(len(block))
		c.rawBlockBytes += int64(len(raw))
		c.blockHeaderBytes += int64(blockHeaderBytes)
		c.observeBlockCodec("snappy", raw)
		c.observeBlockCodec("lz4", raw)
		c.observeBlockCodec("zstd", raw)
	}

	for pathOrdinal := uint64(0); pathOrdinal < pathCount; pathOrdinal++ {
		pathStart := off
		segmentCount, n, err := readColumnRetainedSemanticStreamV1Uvarint(raw, off, "path segment count")
		if err != nil {
			return err
		}
		off += n
		if segmentCount > uint64(int(^uint(0)>>1)) {
			return errors.New("collections: semantic-stream-v1 retained block path too large")
		}
		if segmentCount > uint64(len(raw)-off) {
			return errors.New("collections: semantic-stream-v1 retained block path segment count exceeds remaining bytes")
		}
		segments := make([]string, 0, segmentCount)
		for segmentOrdinal := uint64(0); segmentOrdinal < segmentCount; segmentOrdinal++ {
			segmentLen, n, err := readColumnRetainedSemanticStreamV1Uvarint(raw, off, "path segment length")
			if err != nil {
				return err
			}
			off += n
			if segmentLen > uint64(len(raw)-off) {
				return errors.New("collections: truncated semantic-stream-v1 retained block path segment")
			}
			segment := string(raw[off : off+int(segmentLen)])
			segments = append(segments, segment)
			off += int(segmentLen)
		}
		pathMetadataBytes := off - pathStart
		entryCount, n, err := readColumnRetainedSemanticStreamV1Uvarint(raw, off, "entry count")
		if err != nil {
			return err
		}
		off += n
		entryMetadataBytes := n
		var scalarValueBytes int64
		var maxScalarValueBytes int
		var last uint64
		for entryOrdinal := uint64(0); entryOrdinal < entryCount; entryOrdinal++ {
			var delta uint64
			if delta, n, err = readColumnRetainedSemanticStreamV1Uvarint(raw, off, "row delta"); err != nil {
				return err
			}
			off += n
			entryMetadataBytes += n
			entryRow, err := columnRetainedSemanticStreamV1EntryRow(last, delta, entryOrdinal, rows)
			if err != nil {
				return err
			}
			last = entryRow
			valueLen, n, err := readColumnRetainedSemanticStreamV1Uvarint(raw, off, "value length")
			if err != nil {
				return err
			}
			off += n
			entryMetadataBytes += n
			if valueLen > uint64(len(raw)-off) {
				return errors.New("collections: truncated semantic-stream-v1 retained block value")
			}
			scalarValueBytes += int64(valueLen)
			if int(valueLen) > maxScalarValueBytes {
				maxScalarValueBytes = int(valueLen)
			}
			off += int(valueLen)
		}
		pathRaw := raw[pathStart:off]
		path := strings.Join(segments, ".")
		pathKey := columnRetainedSemanticStreamPathKey(segments)
		if err := c.observePath(pathKey, path, int64(pathMetadataBytes), int64(entryMetadataBytes), scalarValueBytes, int64(entryCount), maxScalarValueBytes, pathRaw); err != nil {
			return err
		}
	}
	if off != len(raw) {
		return errors.New("collections: trailing semantic-stream-v1 retained block bytes")
	}
	return nil
}

func (c *columnRetainedSemanticStreamV1BlockLayoutCollector) observeBlockCodec(codec string, raw []byte) {
	stat := c.codecs[codec]
	if stat == nil {
		stat = &ColumnRetainedSemanticStreamV1CodecStat{Codec: codec}
		c.codecs[codec] = stat
	}
	stat.Blocks++
	stat.RawBytes += int64(len(raw))
	encodedBytes, ok := c.encodeBlockCodec(codec, raw)
	if !ok {
		stat.EncodeErrors++
		stat.StoredBytes += int64(len(raw))
		stat.RawFallbackBlocks++
		return
	}
	stat.EncodedBytes += int64(encodedBytes)
	if encodedBytes > 0 && encodedBytes < len(raw) {
		stat.StoredBytes += int64(encodedBytes)
		stat.KeptBlocks++
	} else {
		stat.StoredBytes += int64(len(raw))
		stat.RawFallbackBlocks++
	}
}

func (c *columnRetainedSemanticStreamV1BlockLayoutCollector) encodeBlockCodec(codec string, raw []byte) (int, bool) {
	switch codec {
	case "snappy":
		return len(s2.EncodeSnappy(nil, raw)), true
	case "lz4":
		dst := make([]byte, len(raw))
		n, err := lz4.CompressBlock(raw, dst, nil)
		if err != nil {
			return 0, false
		}
		return n, true
	case "zstd":
		if c.zstdEncoder == nil {
			return 0, false
		}
		return len(c.zstdEncoder.EncodeAll(raw, nil)), true
	default:
		return 0, false
	}
}

func (c *columnRetainedSemanticStreamV1BlockLayoutCollector) observePath(pathKey, path string, pathMetadataBytes, entryMetadataBytes, scalarValueBytes, occurrences int64, maxScalarValueBytes int, raw []byte) error {
	stream := c.paths[pathKey]
	if stream == nil {
		stream = &columnRetainedSemanticStreamV1PathLayoutCollector{
			stat: ColumnRetainedSemanticStreamV1PathLayoutStat{Path: path},
		}
		if !c.pathOnly {
			zstdWriter, err := zstd.NewWriter(&stream.zstdCounter,
				zstd.WithEncoderLevel(zstd.SpeedFastest),
				zstd.WithEncoderCRC(false),
				zstd.WithEncoderConcurrency(1),
			)
			if err != nil {
				return fmt.Errorf("collections: create semantic-stream-v1 path zstd oracle for path %q: %w", path, err)
			}
			stream.zstdWriter = zstdWriter
		}
		c.paths[pathKey] = stream
	}
	if c.pathOnly {
		return nil
	}
	stream.stat.Blocks++
	stream.stat.Occurrences += occurrences
	stream.stat.PathMetadataBytes += pathMetadataBytes
	stream.stat.EntryMetadataBytes += entryMetadataBytes
	stream.stat.ScalarValueBytes += scalarValueBytes
	stream.stat.TotalBytes += int64(len(raw))
	if maxScalarValueBytes > stream.stat.MaxScalarValueBytes {
		stream.stat.MaxScalarValueBytes = maxScalarValueBytes
	}
	if _, err := stream.zstdWriter.Write(raw); err != nil {
		return fmt.Errorf("collections: write semantic-stream-v1 path zstd oracle for path %q: %w", path, err)
	}
	c.pathMetadataBytes += pathMetadataBytes
	c.entryMetadataBytes += entryMetadataBytes
	c.scalarValueBytes += scalarValueBytes
	c.pathStreamCount++
	c.valueCount += occurrences
	return nil
}

func (c *columnRetainedSemanticStreamV1BlockLayoutCollector) result(rows, maxPaths int) (ColumnRetainedSemanticStreamV1BlockLayoutAudit, error) {
	out := ColumnRetainedSemanticStreamV1BlockLayoutAudit{
		Rows:                rows,
		BlockRows:           columnRetainedSemanticStreamV1BlockRows,
		BlockCount:          c.blockCount,
		PrimaryLocatorBytes: c.primaryLocatorBytes,
		StoredBlockBytes:    c.storedBlockBytes,
		RawBlockBytes:       c.rawBlockBytes,
		BlockHeaderBytes:    c.blockHeaderBytes,
		PathStreamCount:     c.pathStreamCount,
		ValueCount:          c.valueCount,
		PathMetadataBytes:   c.pathMetadataBytes,
		EntryMetadataBytes:  c.entryMetadataBytes,
		ScalarValueBytes:    c.scalarValueBytes,
	}
	codecNames := []string{"snappy", "lz4", "zstd"}
	for _, name := range codecNames {
		stat := c.codecs[name]
		if stat == nil {
			continue
		}
		stat.EncodedToRawRatio = columnRetainedPayloadAuditRatio(stat.EncodedBytes, stat.RawBytes)
		stat.StoredToRawRatio = columnRetainedPayloadAuditRatio(stat.StoredBytes, stat.RawBytes)
		out.BlockCodecStats = append(out.BlockCodecStats, *stat)
	}
	type pathLayoutResult struct {
		key  string
		stat ColumnRetainedSemanticStreamV1PathLayoutStat
	}
	paths := make([]pathLayoutResult, 0, len(c.paths))
	for pathKey, stream := range c.paths {
		if stream.zstdWriter != nil {
			if err := stream.zstdWriter.Close(); err != nil {
				return ColumnRetainedSemanticStreamV1BlockLayoutAudit{}, fmt.Errorf("collections: close semantic-stream-v1 path zstd oracle for path %q: %w", stream.stat.Path, err)
			}
			stream.zstdWriter = nil
		}
		stat := stream.stat
		stat.ZSTDBytes = stream.zstdCounter.n
		stat.ZSTDToTotalRatio = columnRetainedPayloadAuditRatio(stat.ZSTDBytes, stat.TotalBytes)
		out.PathZSTDInputBytes += stat.TotalBytes
		out.PathZSTDEncodedBytes += stat.ZSTDBytes
		paths = append(paths, pathLayoutResult{key: pathKey, stat: stat})
	}
	slices.SortFunc(paths, func(a, b pathLayoutResult) int {
		if a.stat.TotalBytes != b.stat.TotalBytes {
			if a.stat.TotalBytes > b.stat.TotalBytes {
				return -1
			}
			return 1
		}
		if a.stat.Occurrences != b.stat.Occurrences {
			if a.stat.Occurrences > b.stat.Occurrences {
				return -1
			}
			return 1
		}
		if a.stat.Path != b.stat.Path {
			return strings.Compare(a.stat.Path, b.stat.Path)
		}
		return strings.Compare(a.key, b.key)
	})
	outPaths := make([]ColumnRetainedSemanticStreamV1PathLayoutStat, 0, len(paths))
	for _, path := range paths {
		outPaths = append(outPaths, path.stat)
	}
	if maxPaths > 0 && len(paths) > maxPaths {
		out.Paths = outPaths[:maxPaths]
		out.PathsTruncated = true
	} else {
		out.Paths = outPaths
	}
	if c.zstdEncoder != nil {
		c.zstdEncoder.Close()
		c.zstdEncoder = nil
	}
	if out.RawBlockBytes != out.BlockHeaderBytes+out.PathMetadataBytes+out.EntryMetadataBytes+out.ScalarValueBytes {
		return ColumnRetainedSemanticStreamV1BlockLayoutAudit{}, errors.New("collections: semantic-stream-v1 block layout byte accounting mismatch")
	}
	return out, nil
}

func readColumnRetainedSemanticStreamV1Uvarint(block []byte, off int, context string) (uint64, int, error) {
	if off < 0 || off >= len(block) {
		return 0, 0, fmt.Errorf("collections: malformed semantic-stream-v1 retained block %s", context)
	}
	value, n := binary.Uvarint(block[off:])
	if n <= 0 {
		return 0, 0, fmt.Errorf("collections: malformed semantic-stream-v1 retained block %s", context)
	}
	return value, n, nil
}

const (
	columnRetainedSemanticStreamClusterSampleRows        = 256
	columnRetainedSemanticStreamClusterMaxDictDistinct   = 64
	columnRetainedSemanticStreamClusterMaxShapeDepth     = 3
	columnRetainedSemanticStreamClusterMaxDictValueBytes = 128
)

type columnRetainedSemanticStreamClusterDictChild struct {
	key   string
	child *columnRetainedSemanticStreamClusterDictTrie
}

type columnRetainedSemanticStreamClusterDictTrie struct {
	colOrdinal int // -1 if non-terminal
	entries    []columnRetainedSemanticStreamClusterDictChild
	children   map[string]*columnRetainedSemanticStreamClusterDictTrie
}

func (t *columnRetainedSemanticStreamClusterDictTrie) hasChildren() bool {
	return t != nil && (len(t.entries) > 0 || len(t.children) > 0)
}

func (t *columnRetainedSemanticStreamClusterDictTrie) lookupBytes(key []byte) *columnRetainedSemanticStreamClusterDictTrie {
	if t == nil {
		return nil
	}
	if t.children != nil {
		return t.children[string(key)]
	}
	n := len(key)
	if n == 0 {
		for i := range t.entries {
			if len(t.entries[i].key) == 0 {
				return t.entries[i].child
			}
		}
		return nil
	}
	b0 := key[0]
	for i := range t.entries {
		k := t.entries[i].key
		if len(k) == n && k[0] == b0 && k == string(key) {
			return t.entries[i].child
		}
	}
	return nil
}

func (t *columnRetainedSemanticStreamClusterDictTrie) getOrAddChild(segment string) *columnRetainedSemanticStreamClusterDictTrie {
	if t.children != nil {
		child := t.children[segment]
		if child == nil {
			child = &columnRetainedSemanticStreamClusterDictTrie{colOrdinal: -1}
			t.children[segment] = child
		}
		return child
	}
	for i := range t.entries {
		if t.entries[i].key == segment {
			return t.entries[i].child
		}
	}
	child := &columnRetainedSemanticStreamClusterDictTrie{colOrdinal: -1}
	t.entries = append(t.entries, columnRetainedSemanticStreamClusterDictChild{key: segment, child: child})
	if len(t.entries) > columnRetainedSemanticStreamV1TrieLinearLimit {
		t.children = make(map[string]*columnRetainedSemanticStreamClusterDictTrie, len(t.entries)*2)
		for _, entry := range t.entries {
			t.children[entry.key] = entry.child
		}
		t.entries = nil
	}
	return child
}

func columnRetainedSemanticStreamV1BuildClusterDictTrie(cfg ColumnStoreConfig, documents [][]byte) *columnRetainedSemanticStreamClusterDictTrie {
	var candidatePaths []string
	for _, col := range cfg.Columns {
		if col.Path == "" || !col.Dictionary || col.ValueType != ColumnStoreValueString {
			continue
		}
		candidatePaths = append(candidatePaths, col.Path)
	}
	if len(candidatePaths) == 0 || len(documents) == 0 {
		return nil
	}
	candidateTrie := &columnRetainedSemanticStreamClusterDictTrie{colOrdinal: -1}
	for ord, path := range candidatePaths {
		cur := candidateTrie
		for _, segment := range strings.Split(path, ".") {
			cur = cur.getOrAddChild(segment)
		}
		cur.colOrdinal = ord
	}
	seen := make([]map[string]struct{}, len(candidatePaths))
	for i := range seen {
		seen[i] = make(map[string]struct{}, 16)
	}
	overflowed := make([]bool, len(candidatePaths))
	sampleCount := min(len(documents), columnRetainedSemanticStreamClusterSampleRows)
	for s := 0; s < sampleCount; s++ {
		idx := (s * len(documents)) / sampleCount
		columnRetainedSemanticStreamV1SampleClusterDictValues(documents[idx], candidateTrie, seen, overflowed)
	}
	finalTrie := &columnRetainedSemanticStreamClusterDictTrie{colOrdinal: -1}
	kept := 0
	for ord, path := range candidatePaths {
		if overflowed[ord] || len(seen[ord]) > columnRetainedSemanticStreamClusterMaxDictDistinct {
			continue
		}
		cur := finalTrie
		for _, segment := range strings.Split(path, ".") {
			cur = cur.getOrAddChild(segment)
		}
		cur.colOrdinal = kept
		kept++
	}
	if kept == 0 {
		return nil
	}
	return finalTrie
}

func columnRetainedSemanticStreamV1SampleClusterDictValues(doc []byte, dictTrie *columnRetainedSemanticStreamClusterDictTrie, seen []map[string]struct{}, overflowed []bool) {
	columnRetainedSemanticStreamV1ScanJSONCluster(doc, dictTrie, false, func(ord int, val []byte) {
		if overflowed[ord] {
			return
		}
		if len(val) > columnRetainedSemanticStreamClusterMaxDictValueBytes {
			overflowed[ord] = true
			return
		}
		m := seen[ord]
		if _, ok := m[string(val)]; !ok {
			if len(m) >= columnRetainedSemanticStreamClusterMaxDictDistinct {
				overflowed[ord] = true
				return
			}
			m[string(val)] = struct{}{}
		}
	})
}

func columnRetainedSemanticStreamV1ClusterPermutation(cfg ColumnStoreConfig, documents [][]byte, workers int) []int {
	n := len(documents)
	if n <= columnRetainedSemanticStreamV1BlockRows {
		return nil
	}
	dictTrie := columnRetainedSemanticStreamV1BuildClusterDictTrie(cfg, documents)
	keys := make([]uint64, n)
	if workers > 1 {
		chunkSize := (n + workers - 1) / workers
		var wg sync.WaitGroup
		for w := 0; w < workers; w++ {
			start := w * chunkSize
			if start >= n {
				break
			}
			end := start + chunkSize
			if end > n {
				end = n
			}
			wg.Add(1)
			go func(start, end int) {
				defer wg.Done()
				for i := start; i < end; i++ {
					keys[i] = columnRetainedSemanticStreamV1ClusterKey(documents[i], dictTrie)
				}
			}(start, end)
		}
		wg.Wait()
	} else {
		for i := 0; i < n; i++ {
			keys[i] = columnRetainedSemanticStreamV1ClusterKey(documents[i], dictTrie)
		}
	}
	firstKey := keys[0]
	homogeneous := true
	for i := 1; i < n; i++ {
		if keys[i] != firstKey {
			homogeneous = false
			break
		}
	}
	if homogeneous {
		return nil
	}
	perm := make([]int, n)
	for i := range perm {
		perm[i] = i
	}
	slices.SortStableFunc(perm, func(a, b int) int {
		ka, kb := keys[a], keys[b]
		if ka < kb {
			return -1
		}
		if ka > kb {
			return 1
		}
		return 0
	})
	return perm
}

func columnRetainedSemanticStreamV1ClusterKey(doc []byte, dictTrie *columnRetainedSemanticStreamClusterDictTrie) uint64 {
	return columnRetainedSemanticStreamV1ScanJSONCluster(doc, dictTrie, true, nil)
}

func columnRetainedSemanticStreamV1Mix64(x uint64) uint64 {
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}

func columnRetainedSemanticStreamV1HashPathBytes(seed uint64, b []byte) uint64 {
	h := seed
	for _, c := range b {
		h ^= uint64(c)
		h *= 1099511628211
	}
	return h
}

func columnRetainedSemanticStreamV1SkipWS(doc []byte, pos int) int {
	for pos < len(doc) {
		switch doc[pos] {
		case ' ', '\t', '\n', '\r':
			pos++
		default:
			return pos
		}
	}
	return pos
}

func columnRetainedSemanticStreamV1ScanJSONString(doc []byte, pos int) (start, end, next int, ok bool) {
	if pos >= len(doc) || doc[pos] != '"' {
		return 0, 0, pos, false
	}
	pos++
	start = pos
	for pos < len(doc) {
		pos = jsonsimd.ScanStringEnd(doc, pos)
		if pos >= len(doc) {
			break
		}
		c := doc[pos]
		if c == '"' {
			return start, pos, pos + 1, true
		}
		if c == '\\' {
			pos += 2
			continue
		}
		pos++
	}
	return 0, 0, len(doc), false
}

func columnRetainedSemanticStreamV1SkipJSONValue(doc []byte, pos int) int {
	pos = columnRetainedSemanticStreamV1SkipWS(doc, pos)
	if pos >= len(doc) {
		return pos
	}
	switch doc[pos] {
	case '"':
		_, _, next, _ := columnRetainedSemanticStreamV1ScanJSONString(doc, pos)
		return next
	case '{', '[':
		depth := 0
		for pos < len(doc) {
			c := doc[pos]
			if c == '"' {
				_, _, next, ok := columnRetainedSemanticStreamV1ScanJSONString(doc, pos)
				if !ok {
					return len(doc)
				}
				pos = next
				continue
			}
			if c == '{' || c == '[' {
				depth++
			} else if c == '}' || c == ']' {
				depth--
				if depth == 0 {
					return pos + 1
				}
			}
			pos++
		}
		return len(doc)
	default:
		for pos < len(doc) {
			switch doc[pos] {
			case ',', '}', ']', ' ', '\t', '\n', '\r':
				return pos
			}
			pos++
		}
		return pos
	}
}

// Zero-allocation single-pass JSON structural + low-cardinality dictionary scanner.
func columnRetainedSemanticStreamV1ScanJSONCluster(
	doc []byte,
	dictTrie *columnRetainedSemanticStreamClusterDictTrie,
	computeShape bool,
	onDictSample func(ord int, val []byte),
) uint64 {
	pos := columnRetainedSemanticStreamV1SkipWS(doc, 0)
	if pos >= len(doc) || doc[pos] != '{' {
		return 0
	}
	pos++

	type frame struct {
		pathHash uint64
		dictNode *columnRetainedSemanticStreamClusterDictTrie
		depth    int
	}
	var stack [8]frame
	sp := 0
	stack[0] = frame{
		pathHash: 14695981039346656037,
		dictNode: dictTrie,
		depth:    1,
	}

	var shapeXor, shapeSum uint64
	var dictXor, dictSum uint64
	var hasDict bool

	for sp >= 0 && pos < len(doc) {
		pos = columnRetainedSemanticStreamV1SkipWS(doc, pos)
		if pos >= len(doc) {
			break
		}
		if doc[pos] == '}' {
			pos++
			sp--
			if sp >= 0 {
				pos = columnRetainedSemanticStreamV1SkipWS(doc, pos)
				if pos < len(doc) && doc[pos] == ',' {
					pos++
				}
			}
			continue
		}
		if doc[pos] == ',' {
			pos++
			continue
		}
		kStart, kEnd, nextPos, ok := columnRetainedSemanticStreamV1ScanJSONString(doc, pos)
		if !ok {
			break
		}
		keyBytes := doc[kStart:kEnd]
		pos = columnRetainedSemanticStreamV1SkipWS(doc, nextPos)
		if pos >= len(doc) || doc[pos] != ':' {
			break
		}
		pos = columnRetainedSemanticStreamV1SkipWS(doc, pos+1)
		if pos >= len(doc) {
			break
		}

		cur := stack[sp]
		var childDict *columnRetainedSemanticStreamClusterDictTrie
		if cur.dictNode != nil {
			childDict = cur.dictNode.lookupBytes(keyBytes)
		}

		valByte := doc[pos]
		var pathHash uint64
		if computeShape && cur.depth <= columnRetainedSemanticStreamClusterMaxShapeDepth {
			pathHash = columnRetainedSemanticStreamV1HashPathBytes(cur.pathHash, keyBytes)
			kindByte := byte('0')
			switch valByte {
			case '{', '[', '"', 't', 'f', 'n':
				kindByte = valByte
			}
			entryHash := columnRetainedSemanticStreamV1Mix64(pathHash ^ (uint64(kindByte) * 0x9e3779b97f4a7c15))
			shapeXor ^= entryHash
			shapeSum += entryHash
		}

		switch valByte {
		case '{':
			descendShape := computeShape && cur.depth < columnRetainedSemanticStreamClusterMaxShapeDepth
			descendDict := childDict != nil && childDict.hasChildren()
			if (descendShape || descendDict) && sp+1 < len(stack) {
				if pathHash == 0 {
					pathHash = columnRetainedSemanticStreamV1HashPathBytes(cur.pathHash, keyBytes)
				}
				sp++
				stack[sp] = frame{
					pathHash: pathHash*1099511628211 ^ '.',
					dictNode: childDict,
					depth:    cur.depth + 1,
				}
				pos++
				continue
			}
			pos = columnRetainedSemanticStreamV1SkipJSONValue(doc, pos)
		case '"':
			vStart, vEnd, vNext, vOK := columnRetainedSemanticStreamV1ScanJSONString(doc, pos)
			if !vOK {
				return 0
			}
			if childDict != nil && childDict.colOrdinal >= 0 {
				valBytes := doc[vStart:vEnd]
				if onDictSample != nil {
					onDictSample(childDict.colOrdinal, valBytes)
				} else if len(valBytes) <= columnRetainedSemanticStreamClusterMaxDictValueBytes {
					dh := columnRetainedSemanticStreamV1Mix64(
						columnRetainedSemanticStreamV1HashPathBytes(
							uint64(childDict.colOrdinal+1)*0x9e3779b97f4a7c15,
							valBytes,
						),
					)
					dictXor ^= dh
					dictSum += dh
					hasDict = true
				}
			}
			pos = vNext
		default:
			pos = columnRetainedSemanticStreamV1SkipJSONValue(doc, pos)
		}

		pos = columnRetainedSemanticStreamV1SkipWS(doc, pos)
		if pos < len(doc) && doc[pos] == ',' {
			pos++
		}
	}

	if !computeShape {
		return 0
	}
	shapeHash32 := uint32(columnRetainedSemanticStreamV1Mix64(shapeXor ^ shapeSum))
	var dictHash32 uint32
	if hasDict {
		dictHash32 = uint32(columnRetainedSemanticStreamV1Mix64(dictXor ^ dictSum))
	}
	return (uint64(dictHash32) << 32) | uint64(shapeHash32)
}
