package collections

import (
	"encoding/binary"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"unsafe"
)

const (
	columnBlockCacheEnvMB = "TREEDB_COLUMN_BLOCK_CACHE_MB"

	defaultColumnBlockCacheMaxBytes64 int64 = 512 << 20 // 512 MiB on 64-bit
	defaultColumnBlockCacheMaxBytes32 int64 = 64 << 20  // 64 MiB on 32-bit

	columnBlockCacheEntryOverheadBytes int64 = 128
	columnBlockCacheMapEntryBytes      int64 = 48

	columnBlockCacheNoIdx             int32 = -1
	columnBlockCacheInternPruneThresh int32 = 4096
)

const (
	columnBlockDictModeForward      uint8 = 1 << 0
	columnBlockDictModeReverse      uint8 = 1 << 1
	columnBlockDictModeValuesByCode uint8 = 1 << 2
)

type columnBlockCacheKind uint8

const (
	columnBlockCacheKindDict columnBlockCacheKind = iota + 1
	columnBlockCacheKindGranule
)

// columnBlockPartKey uniquely identifies an immutable, checksum-verified
// typed_column_part image slice within a column asset segment.
type columnBlockPartKey struct {
	rootDir          string
	namespace        string
	fileID           uint32
	offset           int64
	length           int64
	verifiedChecksum uint32
}

func columnBlockPartKeyForRef(rootDir string, ref ColumnAssetRef) (columnBlockPartKey, bool) {
	if rootDir == "" || ref.Namespace == "" || ref.FileID == 0 || ref.Length <= 0 || ref.Offset < 0 || ref.Checksum == 0 {
		return columnBlockPartKey{}, false
	}
	return columnBlockPartKey{
		rootDir:          filepath.Clean(rootDir),
		namespace:        ref.Namespace,
		fileID:           ref.FileID,
		offset:           ref.Offset,
		length:           ref.Length,
		verifiedChecksum: ref.Checksum,
	}, true
}

func columnBlockPartKeyForCleanRoot(cleanRootDir string, ref ColumnAssetRef) (columnBlockPartKey, bool) {
	if cleanRootDir == "" || ref.Namespace == "" || ref.FileID == 0 || ref.Length <= 0 || ref.Offset < 0 || ref.Checksum == 0 {
		return columnBlockPartKey{}, false
	}
	return columnBlockPartKey{
		rootDir:          cleanRootDir,
		namespace:        ref.Namespace,
		fileID:           ref.FileID,
		offset:           ref.Offset,
		length:           ref.Length,
		verifiedChecksum: ref.Checksum,
	}, true
}

func columnBlockDictModeMask(mode typedColumnAdapterDictionaryMode) uint8 {
	var mask uint8
	if mode.Forward {
		mask |= columnBlockDictModeForward
	}
	if mode.Reverse {
		mask |= columnBlockDictModeReverse
	}
	if mode.ValuesByCode {
		mask |= columnBlockDictModeValuesByCode
	}
	return mask
}

// columnBlockStringInterner maps small cardinality metadata strings (rootDir,
// namespace, column name) to dense monotonic uint32 IDs so cache keys and shard
// index maps remain 100% pointer-free (noscan for Go's GC). Reads are lock-free
// and unreferenced strings are reclaimed on invalidation, Clear, and eviction
// pruning.
type columnBlockStringInterner struct {
	mu     sync.Mutex
	m      atomic.Pointer[map[string]uint32]
	count  atomic.Int32
	nextID uint32 // guarded by mu; monotonic, 0 is reserved (invalid)
}

func (in *columnBlockStringInterner) len() int {
	return int(in.count.Load())
}

func (in *columnBlockStringInterner) lookup(s string) (uint32, bool) {
	cur := in.m.Load()
	if cur == nil {
		return 0, false
	}
	id, ok := (*cur)[s]
	return id, ok
}

func (in *columnBlockStringInterner) intern(s string) uint32 {
	if cur := in.m.Load(); cur != nil {
		if id, ok := (*cur)[s]; ok {
			return id
		}
	}
	in.mu.Lock()
	defer in.mu.Unlock()
	cur := in.m.Load()
	if cur != nil {
		if id, ok := (*cur)[s]; ok {
			return id
		}
	}
	n := 0
	if cur != nil {
		n = len(*cur)
	}
	next := make(map[string]uint32, n+1)
	if cur != nil {
		for k, v := range *cur {
			next[k] = v
		}
	}
	in.nextID++
	if in.nextID == 0 {
		in.nextID = 1
	}
	owned := strings.Clone(s)
	id := in.nextID
	next[owned] = id
	in.m.Store(&next)
	in.count.Store(int32(len(next)))
	return id
}

func (in *columnBlockStringInterner) delete(s string, expectedID uint32) {
	in.mu.Lock()
	defer in.mu.Unlock()
	cur := in.m.Load()
	if cur == nil {
		return
	}
	id, ok := (*cur)[s]
	if !ok || id != expectedID {
		return
	}
	if len(*cur) == 1 {
		in.m.Store(nil)
		in.count.Store(0)
		return
	}
	next := make(map[string]uint32, len(*cur)-1)
	for k, v := range *cur {
		if k != s {
			next[k] = v
		}
	}
	in.m.Store(&next)
	in.count.Store(int32(len(next)))
}

func (in *columnBlockStringInterner) clear() {
	in.mu.Lock()
	defer in.mu.Unlock()
	in.m.Store(nil)
	in.count.Store(0)
}

func (in *columnBlockStringInterner) prune(inUse map[uint32]struct{}) {
	in.mu.Lock()
	defer in.mu.Unlock()
	cur := in.m.Load()
	if cur == nil || len(*cur) == 0 {
		return
	}
	kept := 0
	for _, id := range *cur {
		if _, ok := inUse[id]; ok {
			kept++
		}
	}
	if kept == len(*cur) {
		return
	}
	if kept == 0 {
		in.m.Store(nil)
		in.count.Store(0)
		return
	}
	next := make(map[string]uint32, kept)
	for k, id := range *cur {
		if _, ok := inUse[id]; ok {
			next[k] = id
		}
	}
	in.m.Store(&next)
	in.count.Store(int32(len(next)))
}

// columnBlockCompactPartKey is a pointer-free representation of
// columnBlockPartKey using interned rootID and namespaceID.
type columnBlockCompactPartKey struct {
	rootID           uint32
	namespaceID      uint32
	fileID           uint32
	verifiedChecksum uint32
	offset           int64
	length           int64
}

// columnBlockCompactKey is a 100% pointer-free cache key so Go allocates
// shard maps (map[columnBlockCompactKey]int32) and arena slot slices in
// noscan spans that the GC never traverses.
type columnBlockCompactKey struct {
	part       columnBlockCompactPartKey
	colID      uint32
	granuleIdx int32
	kind       columnBlockCacheKind
	dictMode   uint8
}

func hashColumnBlockPartPrefix(part columnBlockCompactPartKey) uint64 {
	h := uint64(part.rootID)<<32 | uint64(part.namespaceID)
	h ^= uint64(part.fileID)<<32 | uint64(part.verifiedChecksum)
	h *= 0x9e3779b97f4a7c15
	h ^= uint64(part.offset)
	h *= 0xbf58476d1ce4e5b9
	h ^= uint64(part.length)
	h *= 0x94d049bb133111eb
	return h
}

func hashColumnBlockCompactKeyWithPartPrefix(partHash uint64, k columnBlockCompactKey) uint64 {
	h := partHash
	h ^= uint64(k.colID)<<32 | uint64(uint32(k.granuleIdx))
	h *= 0x9e3779b97f4a7c15
	h ^= uint64(k.kind)<<8 | uint64(k.dictMode)
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	h *= 0x94d049bb133111eb
	h ^= h >> 31
	return h
}

func hashColumnBlockCompactKey(k columnBlockCompactKey) uint64 {
	return hashColumnBlockCompactKeyWithPartPrefix(hashColumnBlockPartPrefix(k.part), k)
}

// columnBlockCachedDict holds immutable, strictly read-only decoded per-column
// dictionary representations for a verified typed_column_part. Callers must
// never mutate any returned slice or map.
//
// Dictionary values are ALWAYS stored in pointer-free flat form
// (dictArena + dictOffsets, or dictOffsets64 when totalBytes > 4 GiB) with
// zero []string headers so Go's GC never scans per-entry string headers.
type columnBlockCachedDict struct {
	dictArena     []byte
	dictOffsets   []uint32 // len == N+1 when flat and totalBytes <= MaxUint32
	dictOffsets64 []uint64 // len == N+1 when flat and totalBytes > MaxUint32
	forward       map[string]int64
	reverse       map[int64]string
	approxBytes   int64
	allASCII      bool
}

func (d *columnBlockCachedDict) count() int {
	if d == nil {
		return 0
	}
	if len(d.dictOffsets) > 1 {
		return len(d.dictOffsets) - 1
	}
	if len(d.dictOffsets64) > 1 {
		return len(d.dictOffsets64) - 1
	}
	return 0
}

func (d *columnBlockCachedDict) valueAt(code int) (string, bool) {
	if d == nil || code < 0 {
		return "", false
	}
	if len(d.dictOffsets) > 1 {
		if code >= len(d.dictOffsets)-1 {
			return "", false
		}
		start, end := d.dictOffsets[code], d.dictOffsets[code+1]
		if start == end {
			return "", true
		}
		return unsafe.String(&d.dictArena[start], int(end-start)), true
	}
	if len(d.dictOffsets64) > 1 {
		if code >= len(d.dictOffsets64)-1 {
			return "", false
		}
		start, end := d.dictOffsets64[code], d.dictOffsets64[code+1]
		if start == end {
			return "", true
		}
		return unsafe.String(&d.dictArena[start], int(end-start)), true
	}
	return "", false
}

func (d *columnBlockCachedDict) bytesAt(code int) ([]byte, bool) {
	if d == nil || code < 0 {
		return nil, false
	}
	if len(d.dictOffsets) > 1 {
		if code >= len(d.dictOffsets)-1 {
			return nil, false
		}
		start, end := d.dictOffsets[code], d.dictOffsets[code+1]
		if start == end {
			return nil, true
		}
		return d.dictArena[start:end:end], true
	}
	if len(d.dictOffsets64) > 1 {
		if code >= len(d.dictOffsets64)-1 {
			return nil, false
		}
		start, end := d.dictOffsets64[code], d.dictOffsets64[code+1]
		if start == end {
			return nil, true
		}
		return d.dictArena[start:end:end], true
	}
	return nil, false
}

// materializeProjectedSlices fills worker-local reusable []string and [][]byte
// slices from the cached flat arena without copying any string bytes.
func (d *columnBlockCachedDict) materializeProjectedSlices(
	prevDict []string,
	prevDictBytes [][]byte,
) ([]string, [][]byte, []byte, []uint32) {
	if d == nil {
		return nil, nil, nil, nil
	}
	if len(d.dictOffsets) > 1 {
		n := len(d.dictOffsets) - 1
		dict := prevDict
		if cap(dict) < n {
			dict = make([]string, n)
		} else {
			dict = dict[:n]
		}
		dictBytes := prevDictBytes
		if cap(dictBytes) < n {
			dictBytes = make([][]byte, n)
		} else {
			dictBytes = dictBytes[:n]
		}
		arena := d.dictArena
		if len(arena) == 0 {
			clear(dict)
			clear(dictBytes)
			return dict, dictBytes, arena, d.dictOffsets
		}
		offsets := d.dictOffsets[:n+1]
		_ = dict[n-1]
		_ = dictBytes[n-1]
		_ = offsets[n]
		start := offsets[0]
		for code := 0; code < n; code++ {
			end := offsets[code+1]
			if start < end {
				dictBytes[code] = arena[start:end:end]
				dict[code] = unsafe.String(&arena[start], int(end-start))
			} else {
				dictBytes[code] = nil
				dict[code] = ""
			}
			start = end
		}
		return dict, dictBytes, arena, d.dictOffsets
	}
	if len(d.dictOffsets64) > 1 {
		n := len(d.dictOffsets64) - 1
		dict := prevDict
		if cap(dict) < n {
			dict = make([]string, n)
		} else {
			dict = dict[:n]
		}
		dictBytes := prevDictBytes
		if cap(dictBytes) < n {
			dictBytes = make([][]byte, n)
		} else {
			dictBytes = dictBytes[:n]
		}
		arena := d.dictArena
		if len(arena) == 0 {
			clear(dict)
			clear(dictBytes)
			return dict, dictBytes, arena, nil
		}
		offsets := d.dictOffsets64[:n+1]
		start := offsets[0]
		for code := range dictBytes {
			end := offsets[code+1]
			if start < end {
				dictBytes[code] = arena[start:end:end]
				dict[code] = unsafe.String(&arena[start], int(end-start))
			} else {
				dictBytes[code] = nil
				dict[code] = ""
			}
			start = end
		}
		return dict, dictBytes, arena, nil
	}
	return nil, nil, nil, nil
}

// materializeProjectedBytesSlice fills a worker-local reusable [][]byte slice
// from the cached flat arena without copying string bytes and without
// materializing a redundant []string slice.
func (d *columnBlockCachedDict) materializeProjectedBytesSlice(
	prevDictBytes [][]byte,
) ([][]byte, []byte, []uint32) {
	if d == nil {
		return nil, nil, nil
	}
	if len(d.dictOffsets) > 1 {
		n := len(d.dictOffsets) - 1
		dictBytes := prevDictBytes
		if cap(dictBytes) < n {
			dictBytes = make([][]byte, n)
		} else {
			dictBytes = dictBytes[:n]
		}
		arena := d.dictArena
		if len(arena) == 0 {
			clear(dictBytes)
			return dictBytes, arena, d.dictOffsets
		}
		offsets := d.dictOffsets[:n+1]
		_ = dictBytes[n-1]
		_ = offsets[n]
		start := offsets[0]
		for code := 0; code < n; code++ {
			end := offsets[code+1]
			if start < end {
				dictBytes[code] = arena[start:end:end]
			} else {
				dictBytes[code] = nil
			}
			start = end
		}
		return dictBytes, arena, d.dictOffsets
	}
	if len(d.dictOffsets64) > 1 {
		n := len(d.dictOffsets64) - 1
		dictBytes := prevDictBytes
		if cap(dictBytes) < n {
			dictBytes = make([][]byte, n)
		} else {
			dictBytes = dictBytes[:n]
		}
		arena := d.dictArena
		if len(arena) == 0 {
			clear(dictBytes)
			return dictBytes, arena, nil
		}
		offsets := d.dictOffsets64[:n+1]
		start := offsets[0]
		for code := range dictBytes {
			end := offsets[code+1]
			if start < end {
				dictBytes[code] = arena[start:end:end]
			} else {
				dictBytes[code] = nil
			}
			start = end
		}
		return dictBytes, arena, nil
	}
	return nil, nil, nil
}

// materializeProjectedStringSlice fills a worker-local reusable []string slice
// from the cached flat arena without copying string bytes and without
// materializing a redundant [][]byte slice.
func (d *columnBlockCachedDict) materializeProjectedStringSlice(
	prevDict []string,
) ([]string, []byte, []uint32) {
	if d == nil {
		return nil, nil, nil
	}
	if len(d.dictOffsets) > 1 {
		n := len(d.dictOffsets) - 1
		dict := prevDict
		if cap(dict) < n {
			dict = make([]string, n)
		} else {
			dict = dict[:n]
		}
		arena := d.dictArena
		if len(arena) == 0 {
			clear(dict)
			return dict, arena, d.dictOffsets
		}
		offsets := d.dictOffsets[:n+1]
		_ = dict[n-1]
		_ = offsets[n]
		start := offsets[0]
		for code := 0; code < n; code++ {
			end := offsets[code+1]
			if start < end {
				dict[code] = unsafe.String(&arena[start], int(end-start))
			} else {
				dict[code] = ""
			}
			start = end
		}
		return dict, arena, d.dictOffsets
	}
	if len(d.dictOffsets64) > 1 {
		n := len(d.dictOffsets64) - 1
		dict := prevDict
		if cap(dict) < n {
			dict = make([]string, n)
		} else {
			dict = dict[:n]
		}
		arena := d.dictArena
		if len(arena) == 0 {
			clear(dict)
			return dict, arena, nil
		}
		offsets := d.dictOffsets64[:n+1]
		start := offsets[0]
		for code := range dict {
			end := offsets[code+1]
			if start < end {
				dict[code] = unsafe.String(&arena[start], int(end-start))
			} else {
				dict[code] = ""
			}
			start = end
		}
		return dict, arena, nil
	}
	return nil, nil, nil
}

// buildForwardMap constructs a forward lookup map directly from the cached
// flat representation, avoiding redundant section decompression when upgrading
// a cached ValuesByCode entry to ValuesByCode|Forward.
func (d *columnBlockCachedDict) buildForwardMap() map[string]int64 {
	if d == nil {
		return nil
	}
	if d.forward != nil {
		return d.forward
	}
	n := d.count()
	if n == 0 {
		return nil
	}
	fwd := make(map[string]int64, n)
	if len(d.dictOffsets) > 1 {
		arena := d.dictArena
		offsets := d.dictOffsets[:n+1]
		start := offsets[0]
		for i := 0; i < n; i++ {
			end := offsets[i+1]
			var s string
			if start < end {
				s = unsafe.String(&arena[start], int(end-start))
			}
			fwd[s] = int64(i)
			start = end
		}
		return fwd
	}
	if len(d.dictOffsets64) > 1 {
		arena := d.dictArena
		offsets := d.dictOffsets64[:n+1]
		start := offsets[0]
		for i := 0; i < n; i++ {
			end := offsets[i+1]
			var s string
			if start < end {
				s = unsafe.String(&arena[start], int(end-start))
			}
			fwd[s] = int64(i)
			start = end
		}
		return fwd
	}
	return fwd
}

// columnBlockBytesAllASCII reports whether every byte in data is 7-bit ASCII
// (< 0x80) using an 8-byte SWAR scan (unrolled 4x to 32 bytes per iteration).
func columnBlockBytesAllASCII(data []byte) bool {
	const hiBitMask = uint64(0x8080808080808080)
	i := 0
	for ; i+32 <= len(data); i += 32 {
		w := binary.LittleEndian.Uint64(data[i:i+8]) |
			binary.LittleEndian.Uint64(data[i+8:i+16]) |
			binary.LittleEndian.Uint64(data[i+16:i+24]) |
			binary.LittleEndian.Uint64(data[i+24:i+32])
		if w&hiBitMask != 0 {
			return false
		}
	}
	for ; i+8 <= len(data); i += 8 {
		if binary.LittleEndian.Uint64(data[i:i+8])&hiBitMask != 0 {
			return false
		}
	}
	for ; i < len(data); i++ {
		if data[i] >= 0x80 {
			return false
		}
	}
	return true
}

// newColumnBlockCachedDictFromFlat admits an already-decoded immutable flat
// dictionary into the block cache with zero byte copying and zero per-entry
// GC pointers (when forward and reverse are nil).
func newColumnBlockCachedDictFromFlat(
	arena []byte,
	offsets []uint32,
	fallbackValuesByCode []string,
	forward map[string]int64,
	reverse map[int64]string,
) *columnBlockCachedDict {
	return newColumnBlockCachedDictFromFlatWithASCII(
		arena,
		offsets,
		len(offsets) > 1 && columnBlockBytesAllASCII(arena),
		fallbackValuesByCode,
		forward,
		reverse,
	)
}

func newColumnBlockCachedDictFromFlatWithASCII(
	arena []byte,
	offsets []uint32,
	allASCII bool,
	fallbackValuesByCode []string,
	forward map[string]int64,
	reverse map[int64]string,
) *columnBlockCachedDict {
	d := &columnBlockCachedDict{
		forward: forward,
		reverse: reverse,
	}
	approx := columnBlockCacheEntryOverheadBytes
	hasByCode := false

	if len(offsets) > 1 {
		hasByCode = true
		if len(arena) > 0 {
			d.dictArena = arena[:len(arena):len(arena)]
		}
		d.dictOffsets = offsets[:len(offsets):len(offsets)]
		d.allASCII = allASCII
		approx += int64(len(d.dictArena)) + int64(len(d.dictOffsets))*4
	} else if len(fallbackValuesByCode) > 0 {
		hasByCode = true
		n := len(fallbackValuesByCode)
		var totalBytes uint64
		for _, s := range fallbackValuesByCode {
			totalBytes += uint64(len(s))
		}
		var flatArena []byte
		if totalBytes > 0 {
			flatArena = make([]byte, totalBytes)
		}
		if totalBytes <= math.MaxUint32 {
			flatOffsets := make([]uint32, n+1)
			var pos uint64
			for code, s := range fallbackValuesByCode {
				flatOffsets[code] = uint32(pos)
				if len(s) > 0 {
					copy(flatArena[pos:pos+uint64(len(s))], s)
					pos += uint64(len(s))
				}
			}
			flatOffsets[n] = uint32(pos)
			if len(flatArena) > 0 {
				d.dictArena = flatArena[:len(flatArena):len(flatArena)]
			}
			d.dictOffsets = flatOffsets[:len(flatOffsets):len(flatOffsets)]
			d.allASCII = columnBlockBytesAllASCII(d.dictArena)
			approx += int64(len(d.dictArena)) + int64(len(d.dictOffsets))*4
		} else {
			flatOffsets := make([]uint64, n+1)
			var pos uint64
			for code, s := range fallbackValuesByCode {
				flatOffsets[code] = pos
				if len(s) > 0 {
					copy(flatArena[pos:pos+uint64(len(s))], s)
					pos += uint64(len(s))
				}
			}
			flatOffsets[n] = pos
			if len(flatArena) > 0 {
				d.dictArena = flatArena[:len(flatArena):len(flatArena)]
			}
			d.dictOffsets64 = flatOffsets[:len(flatOffsets):len(flatOffsets)]
			d.allASCII = columnBlockBytesAllASCII(d.dictArena)
			approx += int64(len(d.dictArena)) + int64(len(d.dictOffsets64))*8
		}
	}

	if len(forward) > 0 {
		approx += int64(len(forward)) * columnBlockCacheMapEntryBytes
		if !hasByCode {
			for k := range forward {
				approx += int64(len(k))
			}
		}
	}
	if len(reverse) > 0 {
		approx += int64(len(reverse)) * columnBlockCacheMapEntryBytes
		if !hasByCode && len(forward) == 0 {
			for _, v := range reverse {
				approx += int64(len(v))
			}
		}
	}
	if approx < columnBlockCacheEntryOverheadBytes {
		approx = columnBlockCacheEntryOverheadBytes
	}
	d.approxBytes = approx
	return d
}

// newColumnBlockCachedDictFromExisting upgrades an existing cached flat dict
// with a forward/reverse map while reusing its flat arena and offsets zero-copy.
func newColumnBlockCachedDictFromExisting(
	base *columnBlockCachedDict,
	forward map[string]int64,
	reverse map[int64]string,
) *columnBlockCachedDict {
	if base == nil {
		return newColumnBlockCachedDictFromFlat(nil, nil, nil, forward, reverse)
	}
	if len(base.dictOffsets) > 1 {
		return newColumnBlockCachedDictFromFlatWithASCII(base.dictArena, base.dictOffsets, base.allASCII, nil, forward, reverse)
	}
	d := &columnBlockCachedDict{
		dictArena:     base.dictArena,
		dictOffsets64: base.dictOffsets64,
		forward:       forward,
		reverse:       reverse,
		allASCII:      base.allASCII,
	}
	approx := columnBlockCacheEntryOverheadBytes
	hasByCode := len(d.dictOffsets64) > 1
	if hasByCode {
		approx += int64(len(d.dictArena)) + int64(len(d.dictOffsets64))*8
	}
	if len(forward) > 0 {
		approx += int64(len(forward)) * columnBlockCacheMapEntryBytes
		if !hasByCode {
			for k := range forward {
				approx += int64(len(k))
			}
		}
	}
	if len(reverse) > 0 {
		approx += int64(len(reverse)) * columnBlockCacheMapEntryBytes
		if !hasByCode && len(forward) == 0 {
			for _, v := range reverse {
				approx += int64(len(v))
			}
		}
	}
	if approx < columnBlockCacheEntryOverheadBytes {
		approx = columnBlockCacheEntryOverheadBytes
	}
	d.approxBytes = approx
	return d
}

func newColumnBlockCachedDict(
	valuesByCode []string,
	forward map[string]int64,
	reverse map[int64]string,
) *columnBlockCachedDict {
	return newColumnBlockCachedDictFromFlat(nil, nil, valuesByCode, forward, reverse)
}

// columnBlockCachedGranule holds immutable, strictly read-only decoded values
// for a single granule of a projected column. Callers must never mutate any
// slice held by this struct.
type columnBlockCachedGranule struct {
	kind        ProjectedColumnKind
	rows        int
	int64s      []int64
	float64s    []float64
	bools       []bool
	valid       []bool // nil when every row in the granule is valid
	missing     []bool // nil when no row in the granule is missing
	approxBytes int64
}

func newColumnBlockCachedInt64Granule(values []int64, valid, missing []bool) *columnBlockCachedGranule {
	g := &columnBlockCachedGranule{
		kind: ProjectedColumnInt64,
		rows: len(values),
	}
	approx := columnBlockCacheEntryOverheadBytes
	if n := len(values); n > 0 {
		g.int64s = values[:n:n]
		approx += int64(cap(g.int64s)) * 8
	}
	if n := len(valid); n > 0 {
		g.valid = valid[:n:n]
		approx += int64(cap(g.valid))
	}
	if n := len(missing); n > 0 {
		g.missing = missing[:n:n]
		approx += int64(cap(g.missing))
	}
	g.approxBytes = approx
	return g
}

func newColumnBlockCachedFloat64Granule(values []float64, valid, missing []bool) *columnBlockCachedGranule {
	g := &columnBlockCachedGranule{
		kind: ProjectedColumnFloat64,
		rows: len(values),
	}
	approx := columnBlockCacheEntryOverheadBytes
	if n := len(values); n > 0 {
		g.float64s = values[:n:n]
		approx += int64(cap(g.float64s)) * 8
	}
	if n := len(valid); n > 0 {
		g.valid = valid[:n:n]
		approx += int64(cap(g.valid))
	}
	if n := len(missing); n > 0 {
		g.missing = missing[:n:n]
		approx += int64(cap(g.missing))
	}
	g.approxBytes = approx
	return g
}

func newColumnBlockCachedBoolGranule(values []bool, valid, missing []bool) *columnBlockCachedGranule {
	g := &columnBlockCachedGranule{
		kind: ProjectedColumnBool,
		rows: len(values),
	}
	approx := columnBlockCacheEntryOverheadBytes
	if n := len(values); n > 0 {
		g.bools = values[:n:n]
		approx += int64(cap(g.bools))
	}
	if n := len(valid); n > 0 {
		g.valid = valid[:n:n]
		approx += int64(cap(g.valid))
	}
	if n := len(missing); n > 0 {
		g.missing = missing[:n:n]
		approx += int64(cap(g.missing))
	}
	g.approxBytes = approx
	return g
}

// columnBlockCacheSlot is 100% pointer-free metadata for a single arena slot
// forming an intrusive doubly-linked LRU list (or free list when !inUse).
// Because it contains zero pointers, Go allocates the slots slice in a noscan
// span and LRU updates emit zero GC write barriers.
type columnBlockCacheSlot struct {
	key   columnBlockCompactKey
	bytes int64
	prev  int32 // -1 = none
	next  int32 // -1 = none (also free-list next when !inUse)
	inUse bool
}

type columnBlockCachePayload struct {
	dict    *columnBlockCachedDict
	granule *columnBlockCachedGranule
}

type columnBlockCacheShard struct {
	mu            sync.Mutex
	entries       map[columnBlockCompactKey]int32 // noscan map (0 pointers)
	slots         []columnBlockCacheSlot          // noscan arena (0 pointers)
	payloads      []columnBlockCachePayload       // parallel payload pointers (cleared on evict/free)
	head          int32                           // MRU slot index, or -1
	tail          int32                           // LRU slot index, or -1
	freeHead      int32                           // free-list head slot index, or -1
	usedBytes     int64
	dictHits      uint64
	dictMisses    uint64
	granuleHits   uint64
	granuleMisses uint64
	_             [64]byte // prevent false sharing between adjacent shards
}

func (s *columnBlockCacheShard) allocSlotLocked() int32 {
	if s.freeHead != columnBlockCacheNoIdx {
		idx := s.freeHead
		s.freeHead = s.slots[idx].next
		s.slots[idx] = columnBlockCacheSlot{
			prev:  columnBlockCacheNoIdx,
			next:  columnBlockCacheNoIdx,
			inUse: true,
		}
		return idx
	}
	idx := int32(len(s.slots))
	s.slots = append(s.slots, columnBlockCacheSlot{
		prev:  columnBlockCacheNoIdx,
		next:  columnBlockCacheNoIdx,
		inUse: true,
	})
	s.payloads = append(s.payloads, columnBlockCachePayload{})
	return idx
}

func (s *columnBlockCacheShard) freeSlotLocked(idx int32) {
	s.payloads[idx] = columnBlockCachePayload{}
	s.slots[idx] = columnBlockCacheSlot{
		prev:  columnBlockCacheNoIdx,
		next:  s.freeHead,
		inUse: false,
	}
	s.freeHead = idx
}

func (s *columnBlockCacheShard) pushFrontLocked(idx int32) {
	s.slots[idx].prev = columnBlockCacheNoIdx
	s.slots[idx].next = s.head
	if s.head != columnBlockCacheNoIdx {
		s.slots[s.head].prev = idx
	} else {
		s.tail = idx
	}
	s.head = idx
}

func (s *columnBlockCacheShard) removeLocked(idx int32) {
	prev := s.slots[idx].prev
	next := s.slots[idx].next
	if prev != columnBlockCacheNoIdx {
		s.slots[prev].next = next
	} else {
		s.head = next
	}
	if next != columnBlockCacheNoIdx {
		s.slots[next].prev = prev
	} else {
		s.tail = prev
	}
	s.slots[idx].prev = columnBlockCacheNoIdx
	s.slots[idx].next = columnBlockCacheNoIdx
}

func (s *columnBlockCacheShard) moveToFrontLocked(idx int32) {
	if s.head == idx {
		return
	}
	s.removeLocked(idx)
	s.pushFrontLocked(idx)
}

type columnBlockCacheStats struct {
	Hits             uint64
	Misses           uint64
	DictHits         uint64
	DictMisses       uint64
	GranuleHits      uint64
	GranuleMisses    uint64
	Evictions        uint64
	Invalidations    uint64
	RejectedOversize uint64
	ActiveEntries    int
	UsedBytes        int64
	MaxBytes         int64
}

// columnBlockCache is a concurrency-safe, sharded, strictly byte-bounded LRU
// cache for immutable verified column-part artifacts (per-column decoded
// dictionaries and decoded column granules).
type columnBlockCache struct {
	shards    []columnBlockCacheShard
	shardMask uint64
	maxBytes  int64

	roots       columnBlockStringInterner
	namespaces  columnBlockStringInterner
	cols        columnBlockStringInterner
	pruneMu     sync.RWMutex
	pruneNeeded atomic.Bool

	usedBytes        atomic.Int64
	evictHand        atomic.Uint64
	closed           atomic.Bool
	dictMisses       atomic.Uint64
	granuleMisses    atomic.Uint64
	evictions        atomic.Uint64
	invalidations    atomic.Uint64
	rejectedOversize atomic.Uint64
}

func defaultColumnBlockCacheMaxBytes() int64 {
	if strconv.IntSize >= 64 {
		return defaultColumnBlockCacheMaxBytes64
	}
	return defaultColumnBlockCacheMaxBytes32
}

func columnBlockCacheMaxBytesFromEnv() int64 {
	raw := strings.TrimSpace(os.Getenv(columnBlockCacheEnvMB))
	if raw == "" {
		return defaultColumnBlockCacheMaxBytes()
	}
	mb, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || mb < 0 {
		return defaultColumnBlockCacheMaxBytes()
	}
	if mb == 0 {
		return 0
	}
	const maxMB = math.MaxInt64 >> 20
	if mb > maxMB {
		mb = maxMB
	}
	return mb << 20
}

func columnBlockCacheShardCount(maxBytes int64) int {
	switch {
	case maxBytes >= 64<<20:
		return 64
	case maxBytes >= 16<<20:
		return 16
	case maxBytes >= 1<<20:
		return 4
	default:
		return 1
	}
}

func newColumnBlockCache(maxBytes int64) *columnBlockCache {
	if maxBytes < 0 {
		maxBytes = 0
	}
	shardCount := columnBlockCacheShardCount(maxBytes)
	shards := make([]columnBlockCacheShard, shardCount)
	for i := range shards {
		shards[i].entries = make(map[columnBlockCompactKey]int32)
		shards[i].head = columnBlockCacheNoIdx
		shards[i].tail = columnBlockCacheNoIdx
		shards[i].freeHead = columnBlockCacheNoIdx
	}
	return &columnBlockCache{
		shards:    shards,
		shardMask: uint64(shardCount - 1),
		maxBytes:  maxBytes,
	}
}

var globalColumnBlockCache atomic.Pointer[columnBlockCache]

func init() {
	globalColumnBlockCache.Store(newColumnBlockCache(columnBlockCacheMaxBytesFromEnv()))
}

func activeColumnBlockCache() *columnBlockCache {
	c := globalColumnBlockCache.Load()
	if c == nil || c.maxBytes <= 0 || c.closed.Load() {
		return nil
	}
	return c
}

func setGlobalColumnBlockCacheForTest(cache *columnBlockCache) func() {
	prev := globalColumnBlockCache.Swap(cache)
	return func() {
		globalColumnBlockCache.Store(prev)
	}
}

func (c *columnBlockCache) enabled() bool {
	return c != nil && c.maxBytes > 0 && !c.closed.Load()
}

func (c *columnBlockCache) internPartKey(part columnBlockPartKey) columnBlockCompactPartKey {
	return columnBlockCompactPartKey{
		rootID:           c.roots.intern(part.rootDir),
		namespaceID:      c.namespaces.intern(part.namespace),
		fileID:           part.fileID,
		verifiedChecksum: part.verifiedChecksum,
		offset:           part.offset,
		length:           part.length,
	}
}

func (c *columnBlockCache) lookupPartKey(part columnBlockPartKey) (columnBlockCompactPartKey, bool) {
	rootID, ok := c.roots.lookup(part.rootDir)
	if !ok {
		return columnBlockCompactPartKey{}, false
	}
	nsID, ok := c.namespaces.lookup(part.namespace)
	if !ok {
		return columnBlockCompactPartKey{}, false
	}
	return columnBlockCompactPartKey{
		rootID:           rootID,
		namespaceID:      nsID,
		fileID:           part.fileID,
		verifiedChecksum: part.verifiedChecksum,
		offset:           part.offset,
		length:           part.length,
	}, true
}

func (c *columnBlockCache) internCol(colName string) uint32 {
	return c.cols.intern(colName)
}

func (c *columnBlockCache) shardIndexCompact(key columnBlockCompactKey) int {
	if len(c.shards) == 1 {
		return 0
	}
	return int(hashColumnBlockCompactKey(key) & c.shardMask)
}

func (c *columnBlockCache) lookupDictCompact(key columnBlockCompactKey, recordHit bool) (*columnBlockCachedDict, bool) {
	if !c.enabled() {
		return nil, false
	}
	shard := &c.shards[c.shardIndexCompact(key)]
	shard.mu.Lock()
	idx, ok := shard.entries[key]
	var dict *columnBlockCachedDict
	if ok {
		shard.moveToFrontLocked(idx)
		dict = shard.payloads[idx].dict
		if dict != nil && recordHit {
			shard.dictHits++
		}
	}
	shard.mu.Unlock()
	if dict == nil {
		return nil, false
	}
	return dict, true
}

func (c *columnBlockCache) shardIndexCompactWithPartHash(partHash uint64, key columnBlockCompactKey) int {
	if len(c.shards) == 1 {
		return 0
	}
	return int(hashColumnBlockCompactKeyWithPartPrefix(partHash, key) & c.shardMask)
}

func (c *columnBlockCache) getGranuleCompactWithPartHash(partHash uint64, key columnBlockCompactKey) (*columnBlockCachedGranule, bool) {
	shard := &c.shards[c.shardIndexCompactWithPartHash(partHash, key)]
	shard.mu.Lock()
	idx, ok := shard.entries[key]
	if ok {
		shard.moveToFrontLocked(idx)
		granule := shard.payloads[idx].granule
		if granule != nil {
			shard.granuleHits++
			shard.mu.Unlock()
			return granule, true
		}
	}
	shard.granuleMisses++
	shard.mu.Unlock()
	return nil, false
}

func (c *columnBlockCache) getGranuleCompact(key columnBlockCompactKey) (*columnBlockCachedGranule, bool) {
	if !c.enabled() || key.granuleIdx < 0 {
		return nil, false
	}
	return c.getGranuleCompactWithPartHash(hashColumnBlockPartPrefix(key.part), key)
}

func (c *columnBlockCache) getDict(part columnBlockPartKey, colName string, mode uint8) (*columnBlockCachedDict, bool) {
	if !c.enabled() || mode == 0 {
		return nil, false
	}
	compactPart, ok := c.lookupPartKey(part)
	if !ok {
		c.dictMisses.Add(1)
		return nil, false
	}
	colID, ok := c.cols.lookup(colName)
	if !ok {
		c.dictMisses.Add(1)
		return nil, false
	}
	return c.getDictCompact(compactPart, colID, mode)
}

func (c *columnBlockCache) getDictCompact(compactPart columnBlockCompactPartKey, colID uint32, mode uint8) (*columnBlockCachedDict, bool) {
	if !c.enabled() || mode == 0 {
		return nil, false
	}
	key := columnBlockCompactKey{
		part:     compactPart,
		colID:    colID,
		kind:     columnBlockCacheKindDict,
		dictMode: mode,
	}
	if dict, ok := c.lookupDictCompact(key, true); ok {
		return dict, true
	}
	// If only ValuesByCode or only Forward was requested, reuse an already-cached
	// ValuesByCode|Forward superset entry to avoid redundant decompression.
	if mode == columnBlockDictModeValuesByCode || mode == columnBlockDictModeForward {
		supersetKey := key
		supersetKey.dictMode = columnBlockDictModeValuesByCode | columnBlockDictModeForward
		if dict, ok := c.lookupDictCompact(supersetKey, true); ok {
			return dict, true
		}
	}
	c.dictMisses.Add(1)
	return nil, false
}

// lookupDictFlatForUpgrade checks if a flat ValuesByCode entry is already
// cached for (part, colName) so a caller needing Forward can build the map
// in memory without re-decompressing the dictionary section.
func (c *columnBlockCache) lookupDictFlatForUpgrade(part columnBlockPartKey, colName string) (*columnBlockCachedDict, bool) {
	if !c.enabled() {
		return nil, false
	}
	compactPart, ok := c.lookupPartKey(part)
	if !ok {
		return nil, false
	}
	colID, ok := c.cols.lookup(colName)
	if !ok {
		return nil, false
	}
	return c.lookupDictFlatForUpgradeCompact(compactPart, colID)
}

func (c *columnBlockCache) lookupDictFlatForUpgradeCompact(compactPart columnBlockCompactPartKey, colID uint32) (*columnBlockCachedDict, bool) {
	if !c.enabled() {
		return nil, false
	}
	key := columnBlockCompactKey{
		part:     compactPart,
		colID:    colID,
		kind:     columnBlockCacheKindDict,
		dictMode: columnBlockDictModeValuesByCode,
	}
	return c.lookupDictCompact(key, false)
}

func (c *columnBlockCache) putDict(part columnBlockPartKey, colName string, mode uint8, dict *columnBlockCachedDict) bool {
	if !c.enabled() || dict == nil || mode == 0 {
		return false
	}
	c.pruneMu.RLock()
	ok := c.putDictCompact(c.internPartKey(part), c.internCol(colName), mode, dict)
	c.pruneMu.RUnlock()
	c.maybePruneUnusedInterners()
	return ok
}

func (c *columnBlockCache) putDictCompact(compactPart columnBlockCompactPartKey, colID uint32, mode uint8, dict *columnBlockCachedDict) bool {
	if !c.enabled() || dict == nil || mode == 0 {
		return false
	}
	key := columnBlockCompactKey{
		part:     compactPart,
		colID:    colID,
		kind:     columnBlockCacheKindDict,
		dictMode: mode,
	}
	return c.putEntryCompact(key, dict, nil, dict.approxBytes)
}

func (c *columnBlockCache) getGranule(part columnBlockPartKey, colName string, granuleIdx int32) (*columnBlockCachedGranule, bool) {
	if !c.enabled() || granuleIdx < 0 {
		return nil, false
	}
	compactPart, ok := c.lookupPartKey(part)
	if !ok {
		c.granuleMisses.Add(1)
		return nil, false
	}
	colID, ok := c.cols.lookup(colName)
	if !ok {
		c.granuleMisses.Add(1)
		return nil, false
	}
	key := columnBlockCompactKey{
		part:       compactPart,
		colID:      colID,
		kind:       columnBlockCacheKindGranule,
		granuleIdx: granuleIdx,
	}
	return c.getGranuleCompact(key)
}

func (c *columnBlockCache) putGranule(part columnBlockPartKey, colName string, granuleIdx int32, granule *columnBlockCachedGranule) bool {
	if !c.enabled() || granule == nil || granuleIdx < 0 {
		return false
	}
	c.pruneMu.RLock()
	key := columnBlockCompactKey{
		part:       c.internPartKey(part),
		colID:      c.internCol(colName),
		kind:       columnBlockCacheKindGranule,
		granuleIdx: granuleIdx,
	}
	ok := c.putGranuleCompact(key, granule)
	c.pruneMu.RUnlock()
	c.maybePruneUnusedInterners()
	return ok
}

func (c *columnBlockCache) putGranuleCompact(key columnBlockCompactKey, granule *columnBlockCachedGranule) bool {
	if !c.enabled() || granule == nil || key.granuleIdx < 0 {
		return false
	}
	return c.putEntryCompact(key, nil, granule, granule.approxBytes)
}

func (c *columnBlockCache) putEntryCompact(
	key columnBlockCompactKey,
	dict *columnBlockCachedDict,
	granule *columnBlockCachedGranule,
	entryBytes int64,
) bool {
	if !c.enabled() || entryBytes <= 0 {
		return false
	}
	if entryBytes > c.maxBytes {
		c.rejectedOversize.Add(1)
		return false
	}

	targetIdx := c.shardIndexCompact(key)
	target := &c.shards[targetIdx]

	// Fast path: key already exists and fits within its existing byte slot.
	target.mu.Lock()
	if c.closed.Load() {
		target.mu.Unlock()
		return false
	}
	if idx, exists := target.entries[key]; exists {
		oldBytes := target.slots[idx].bytes
		if entryBytes <= oldBytes {
			delta := entryBytes - oldBytes
			target.payloads[idx] = columnBlockCachePayload{dict: dict, granule: granule}
			target.slots[idx].bytes = entryBytes
			target.usedBytes += delta
			c.usedBytes.Add(delta)
			target.moveToFrontLocked(idx)
			target.mu.Unlock()
			return true
		}
		// Remove old smaller entry before reserving space for the larger one.
		target.removeLocked(idx)
		delete(target.entries, key)
		target.freeSlotLocked(idx)
		target.usedBytes -= oldBytes
		c.usedBytes.Add(-oldBytes)
	}
	target.mu.Unlock()

	if !c.reserveBytes(entryBytes, targetIdx) {
		return false
	}

	target.mu.Lock()
	if c.closed.Load() {
		target.mu.Unlock()
		c.usedBytes.Add(-entryBytes)
		return false
	}
	if idx, exists := target.entries[key]; exists {
		// Another goroutine inserted the same key concurrently.
		oldBytes := target.slots[idx].bytes
		target.payloads[idx] = columnBlockCachePayload{dict: dict, granule: granule}
		target.slots[idx].bytes = entryBytes
		target.usedBytes += entryBytes - oldBytes
		// entryBytes was already added by reserveBytes; release oldBytes.
		c.usedBytes.Add(-oldBytes)
		target.moveToFrontLocked(idx)
		target.mu.Unlock()
		return true
	}
	idx := target.allocSlotLocked()
	target.slots[idx].key = key
	target.slots[idx].bytes = entryBytes
	target.payloads[idx] = columnBlockCachePayload{dict: dict, granule: granule}
	target.pushFrontLocked(idx)
	target.entries[key] = idx
	target.usedBytes += entryBytes
	target.mu.Unlock()
	return true
}

func (c *columnBlockCache) reserveBytes(need int64, preferredShard int) bool {
	maxPasses := len(c.shards)*2 + 4
	for pass := 0; pass < maxPasses; pass++ {
		if c.closed.Load() {
			return false
		}
		cur := c.usedBytes.Load()
		if cur+need <= c.maxBytes {
			if c.usedBytes.CompareAndSwap(cur, cur+need) {
				return true
			}
			continue
		}
		toFree := (cur + need) - c.maxBytes
		freed := c.evictBytes(toFree, preferredShard)
		if freed == 0 {
			// Recheck once in case concurrent eviction/invalidation freed space.
			cur = c.usedBytes.Load()
			if cur+need <= c.maxBytes && c.usedBytes.CompareAndSwap(cur, cur+need) {
				return true
			}
			return false
		}
	}
	return false
}

func (c *columnBlockCache) evictBytes(targetBytes int64, preferredShard int) int64 {
	var totalFreed int64
	n := len(c.shards)
	// Try preferred shard first, then sweep remaining shards round-robin.
	for attempt := 0; attempt < n && totalFreed < targetBytes; attempt++ {
		var idx int
		if attempt == 0 {
			idx = preferredShard
		} else {
			idx = int(c.evictHand.Add(1) & c.shardMask)
		}
		shard := &c.shards[idx]
		shard.mu.Lock()
		var shardFreed int64
		var shardEvicts uint64
		for shard.tail != columnBlockCacheNoIdx && totalFreed+shardFreed < targetBytes {
			victimIdx := shard.tail
			victimKey := shard.slots[victimIdx].key
			victimBytes := shard.slots[victimIdx].bytes
			shard.removeLocked(victimIdx)
			delete(shard.entries, victimKey)
			shard.freeSlotLocked(victimIdx)
			shard.usedBytes -= victimBytes
			shardFreed += victimBytes
			shardEvicts++
		}
		shard.mu.Unlock()
		if shardFreed > 0 {
			c.usedBytes.Add(-shardFreed)
			c.evictions.Add(shardEvicts)
			totalFreed += shardFreed
		}
	}
	if totalFreed > 0 && (c.roots.count.Load() > columnBlockCacheInternPruneThresh ||
		c.namespaces.count.Load() > columnBlockCacheInternPruneThresh ||
		c.cols.count.Load() > columnBlockCacheInternPruneThresh) {
		c.pruneNeeded.Store(true)
	}
	return totalFreed
}

// maybePruneUnusedInterners opportunistically prunes unreferenced interned
// metadata strings once no goroutine holds in-flight interned IDs for a
// pending insertion.
func (c *columnBlockCache) maybePruneUnusedInterners() {
	if c == nil || !c.pruneNeeded.Load() {
		return
	}
	if !c.pruneMu.TryLock() {
		return
	}
	c.pruneNeeded.Store(false)
	c.pruneUnusedInterners()
	c.pruneMu.Unlock()
}

// pruneUnusedInterners removes interned metadata strings that are no longer
// referenced by any active cache entry across all shards. Monotonic IDs ensure
// newly interned strings never alias any historical ID.
func (c *columnBlockCache) pruneUnusedInterners() {
	if c == nil {
		return
	}
	activeRoots := make(map[uint32]struct{})
	activeNamespaces := make(map[uint32]struct{})
	activeCols := make(map[uint32]struct{})
	for i := range c.shards {
		shard := &c.shards[i]
		shard.mu.Lock()
		for k := range shard.entries {
			activeRoots[k.part.rootID] = struct{}{}
			activeNamespaces[k.part.namespaceID] = struct{}{}
			activeCols[k.colID] = struct{}{}
		}
		shard.mu.Unlock()
	}
	c.roots.prune(activeRoots)
	c.namespaces.prune(activeNamespaces)
	c.cols.prune(activeCols)
}

func (c *columnBlockCache) InvalidateSegment(rootDir, namespace string, fileID uint32) int {
	if c == nil || rootDir == "" || namespace == "" || fileID == 0 {
		return 0
	}
	rootID, ok := c.roots.lookup(filepath.Clean(rootDir))
	if !ok {
		return 0
	}
	nsID, ok := c.namespaces.lookup(namespace)
	if !ok {
		return 0
	}
	return c.invalidateMatching(func(k columnBlockCompactKey) bool {
		return k.part.rootID == rootID && k.part.namespaceID == nsID && k.part.fileID == fileID
	})
}

func (c *columnBlockCache) InvalidateNamespace(rootDir, namespace string) int {
	if c == nil || rootDir == "" || namespace == "" {
		return 0
	}
	rootID, ok := c.roots.lookup(filepath.Clean(rootDir))
	if !ok {
		return 0
	}
	nsID, ok := c.namespaces.lookup(namespace)
	if !ok {
		return 0
	}
	nsStillUsed := false
	removed := c.invalidateMatching(func(k columnBlockCompactKey) bool {
		if k.part.rootID == rootID && k.part.namespaceID == nsID {
			return true
		}
		if k.part.namespaceID == nsID {
			nsStillUsed = true
		}
		return false
	})
	if !nsStillUsed {
		c.namespaces.delete(namespace, nsID)
	}
	return removed
}

func (c *columnBlockCache) InvalidateRoot(rootDir string) int {
	if c == nil || rootDir == "" {
		return 0
	}
	cleanRoot := filepath.Clean(rootDir)
	rootID, ok := c.roots.lookup(cleanRoot)
	if !ok {
		return 0
	}
	removed := c.invalidateMatching(func(k columnBlockCompactKey) bool {
		return k.part.rootID == rootID
	})
	c.roots.delete(cleanRoot, rootID)
	return removed
}

func (c *columnBlockCache) invalidateMatching(match func(columnBlockCompactKey) bool) int {
	totalRemoved := 0
	for i := range c.shards {
		shard := &c.shards[i]
		shard.mu.Lock()
		var freed int64
		removed := 0
		for k, idx := range shard.entries {
			if match(k) {
				entryBytes := shard.slots[idx].bytes
				shard.removeLocked(idx)
				delete(shard.entries, k)
				shard.freeSlotLocked(idx)
				shard.usedBytes -= entryBytes
				freed += entryBytes
				removed++
			}
		}
		shard.mu.Unlock()
		if freed > 0 {
			c.usedBytes.Add(-freed)
		}
		if removed > 0 {
			c.invalidations.Add(uint64(removed))
			totalRemoved += removed
		}
	}
	return totalRemoved
}

func (c *columnBlockCache) Clear() {
	if c == nil {
		return
	}
	for i := range c.shards {
		shard := &c.shards[i]
		shard.mu.Lock()
		freed := shard.usedBytes
		removed := len(shard.entries)
		clear(shard.entries)
		shard.slots = nil
		shard.payloads = nil
		shard.head = columnBlockCacheNoIdx
		shard.tail = columnBlockCacheNoIdx
		shard.freeHead = columnBlockCacheNoIdx
		shard.usedBytes = 0
		shard.mu.Unlock()
		if freed > 0 {
			c.usedBytes.Add(-freed)
		}
		if removed > 0 {
			c.invalidations.Add(uint64(removed))
		}
	}
	c.roots.clear()
	c.namespaces.clear()
	c.cols.clear()
}

func (c *columnBlockCache) Close() {
	if c == nil {
		return
	}
	c.closed.Store(true)
	c.Clear()
}

func (c *columnBlockCache) Stats() columnBlockCacheStats {
	if c == nil {
		return columnBlockCacheStats{}
	}
	active := 0
	var dictHits, dictMisses, granuleHits, granuleMisses uint64
	for i := range c.shards {
		shard := &c.shards[i]
		shard.mu.Lock()
		active += len(shard.entries)
		dictHits += shard.dictHits
		dictMisses += shard.dictMisses
		granuleHits += shard.granuleHits
		granuleMisses += shard.granuleMisses
		shard.mu.Unlock()
	}
	dictMisses += c.dictMisses.Load()
	granuleMisses += c.granuleMisses.Load()
	return columnBlockCacheStats{
		Hits:             dictHits + granuleHits,
		Misses:           dictMisses + granuleMisses,
		DictHits:         dictHits,
		DictMisses:       dictMisses,
		GranuleHits:      granuleHits,
		GranuleMisses:    granuleMisses,
		Evictions:        c.evictions.Load(),
		Invalidations:    c.invalidations.Load(),
		RejectedOversize: c.rejectedOversize.Load(),
		ActiveEntries:    active,
		UsedBytes:        c.usedBytes.Load(),
		MaxBytes:         c.maxBytes,
	}
}

func invalidateGlobalColumnBlockCacheSegment(rootDir, namespace string, fileID uint32) int {
	return globalColumnBlockCache.Load().InvalidateSegment(rootDir, namespace, fileID)
}

func invalidateGlobalColumnBlockCacheNamespace(rootDir, namespace string) int {
	return globalColumnBlockCache.Load().InvalidateNamespace(rootDir, namespace)
}

func invalidateGlobalColumnBlockCacheRoot(rootDir string) int {
	return globalColumnBlockCache.Load().InvalidateRoot(rootDir)
}

func closeGlobalColumnBlockCache() {
	globalColumnBlockCache.Load().Close()
}
