package valuelog

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"math/bits"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/minio/minlz"
	"github.com/pierrec/lz4/v4"
	"github.com/snissn/compress/s2"
	"github.com/snissn/compress/zstd"
	"github.com/snissn/gomap/TreeDB/internal/crc"
	"github.com/snissn/gomap/TreeDB/internal/crypto"
	"github.com/snissn/gomap/TreeDB/page"
	templ "github.com/snissn/gomap/TreeDB/template"
)

var (
	ErrCOWReadCapacity    = errors.New("valuelog: COW read capacity unavailable")
	ErrCOWReadUnsupported = errors.New("valuelog: unsupported COW record shape")
	ErrCOWDecoderClosed   = errors.New("valuelog: COW decoder closed")
)

// COWReadLimits must contain positive, finite caller-owned limits. These reads
// never consult the mutable process-wide record-size limit.
type COWReadLimits struct {
	MaxRecordBytes, MaxRawBytes, MaxValueBytes uint64
}

// cowMetadataDigest binds a COWRecordShape to the exact header+prefix bytes
// validated during inspection using a pure-Go 128-bit multiply-mix hash.
// Staying pure-Go avoids assembly/interface escape paths so stack-allocated
// inspect buffers remain zero-allocation while beating SHA-256 on both small
// and large grouped prefixes.
type cowMetadataDigest struct {
	lo, hi uint64
	length uint32
}

const (
	cowMetaSeed0  = 0xa0761d6478bd642f
	cowMetaSeed1  = 0xe7037ed1a0b428db
	cowMetaPrime0 = 0x8ebc6af09c88c6e3
	cowMetaPrime1 = 0x589965cc75374cc3
	cowMetaPrime2 = 0x1d8e4e27c47d124f
)

func cowMetaMixWord(s0, s1, m uint64) (uint64, uint64) {
	hi, lo := bits.Mul64(s0^m, cowMetaPrime0)
	return lo ^ s1, hi ^ m
}

func cowMetaFinalize(s0, s1, tail, total uint64) cowMetadataDigest {
	s0, s1 = cowMetaMixWord(s0, s1, tail^(total<<56))
	hi0, lo0 := bits.Mul64(s0^cowMetaPrime1, s1^cowMetaPrime2)
	hi1, lo1 := bits.Mul64(lo0^total, hi0^cowMetaSeed0)
	return cowMetadataDigest{
		lo:     lo0 ^ hi1,
		hi:     hi0 ^ lo1,
		length: uint32(total),
	}
}

func cowMetadataDigestSlice(b []byte) cowMetadataDigest {
	s0, s1 := uint64(cowMetaSeed0), uint64(cowMetaSeed1)
	total := uint64(len(b))
	for len(b) >= 8 {
		s0, s1 = cowMetaMixWord(s0, s1, binary.LittleEndian.Uint64(b[:8]))
		b = b[8:]
	}
	var tail uint64
	for i := 0; i < len(b); i++ {
		tail |= uint64(b[i]) << (uint(i) * 8)
	}
	return cowMetaFinalize(s0, s1, tail, total)
}

func cowMetadataDigestParts(header, prefix []byte) cowMetadataDigest {
	s0, s1 := uint64(cowMetaSeed0), uint64(cowMetaSeed1)
	total := uint64(len(header) + len(prefix))
	for len(header) >= 8 {
		s0, s1 = cowMetaMixWord(s0, s1, binary.LittleEndian.Uint64(header[:8]))
		header = header[8:]
	}
	var buf [8]byte
	n := copy(buf[:], header)
	if n > 0 && len(prefix) > 0 {
		m := copy(buf[n:], prefix)
		n += m
		prefix = prefix[m:]
		if n == 8 {
			s0, s1 = cowMetaMixWord(s0, s1, binary.LittleEndian.Uint64(buf[:]))
			n = 0
		}
	}
	for len(prefix) >= 8 {
		s0, s1 = cowMetaMixWord(s0, s1, binary.LittleEndian.Uint64(prefix[:8]))
		prefix = prefix[8:]
	}
	if len(prefix) > 0 {
		n += copy(buf[n:], prefix)
	}
	var tail uint64
	for i := 0; i < n; i++ {
		tail |= uint64(buf[i]) << (uint(i) * 8)
	}
	return cowMetaFinalize(s0, s1, tail, total)
}

// COWRecordShape binds admitted storage to one pointer and its exact record
// metadata. RecordBytes includes the CRC and record header. DictID is the
// encoded header ID; it is a decoder dependency only when Compressed is true.
// Shapes are obtained through InspectCOWRecord and must not be modified.
type COWRecordShape struct {
	RecordBytes, RawBytes, ValueBytes uint64
	DictID                            uint64
	Compressed                        bool
	Encrypted                         bool
	Codec                             BlockCodec
	ptr                               page.ValuePtr
	limits                            COWReadLimits
	frame                             FrameHeader
	metadata                          cowMetadataDigest
	prefix, valueStart                uint32
	valid                             bool
	leaf                              bool
}

// PayloadBytes is the exact caller-owned input scratch capacity needed by Read,
// including the CRC and record header as well as the payload body.
func (s COWRecordShape) PayloadBytes() uint64 {
	if !s.valid || s.RecordBytes < HeaderSize {
		return 0
	}
	return s.RecordBytes
}

// COWDecodeFunc must use dst as its only output backing, return exactly len(dst)
// bytes, and resolve dependencies from its retained owner, without global codec
// caches. Read passes dst with length and capacity equal to checked RawBytes.
type COWDecodeFunc func(frame FrameHeader, payload, dst []byte) ([]byte, error)

const cowMaxPrefix = FrameHeaderSize + MaxFrameK*8 + (MaxFrameK+1)*4

func cowReadHeader(f *os.File, ptr page.ValuePtr, header []byte, limits COWReadLimits, leaf bool) (uint32, error) {
	if err := cowCheckReadSource(f, ptr, limits, leaf); err != nil {
		return 0, err
	}
	if _, err := f.ReadAt(header, int64(ptr.Offset-4)); err != nil {
		return 0, err
	}
	return cowCheckReadHeader(ptr, header, limits)
}

func cowCheckReadSource(f *os.File, ptr page.ValuePtr, limits COWReadLimits, leaf bool) error {
	if f == nil || ptr.Offset < 4 || ptr.Offset-4 > math.MaxInt64 || isLeafLogFileID(ptr.FileID) != leaf || (leaf && !allowsCompactLeafLogPayload(ptr.FileID, f.Name())) {
		return ErrCOWReadUnsupported
	}
	maxInt := uint64(^uint(0) >> 1)
	if limits.MaxRecordBytes == 0 || limits.MaxRawBytes == 0 || limits.MaxValueBytes == 0 ||
		limits.MaxRecordBytes > maxInt || limits.MaxRawBytes > maxInt || limits.MaxValueBytes > maxInt {
		return ErrCOWReadCapacity
	}
	return nil
}

func cowCheckReadHeader(ptr page.ValuePtr, header []byte, limits COWReadLimits) (uint32, error) {
	if header[4] != Version || header[5]&^recordFlagGrouped != 0 || header[6] != 0 || header[7] != 0 {
		return 0, ErrCorrupt
	}
	n := binary.LittleEndian.Uint32(header[16:20])
	if uint64(n)+HeaderSize > limits.MaxRecordBytes || uint64(n)+headerWithoutCRC > math.MaxUint32 {
		return 0, ErrCOWReadCapacity
	}
	if ptr.Offset-4 > math.MaxInt64-uint64(HeaderSize)-uint64(n) ||
		!page.ValuePtrRecordLengthHintMatches(ptr, uint32(headerWithoutCRC)+n) {
		return 0, ErrCorrupt
	}
	return n, nil
}

func cowShapeCore(header, prefix []byte, n uint32, ptr page.ValuePtr, limits COWReadLimits) (COWRecordShape, error) {
	s := COWRecordShape{RecordBytes: uint64(n) + HeaderSize, ptr: ptr, limits: limits, valid: true}
	grouped := header[5]&recordFlagGrouped != 0
	if grouped != page.ValuePtrIsGrouped(ptr) {
		return COWRecordShape{}, ErrCorrupt
	}
	if !grouped {
		if binary.LittleEndian.Uint64(header[8:16]) == 0 {
			return COWRecordShape{}, ErrCorrupt
		}
		s.RawBytes, s.ValueBytes = uint64(n), uint64(n)
	} else {
		if binary.LittleEndian.Uint64(header[8:16]) != 0 || len(prefix) < FrameHeaderSize || prefix[0] != FrameVersion ||
			prefix[1]&^frameFlagEncoded != 0 || prefix[2] == 0 {
			return COWRecordShape{}, ErrCorrupt
		}
		k := int(prefix[2])
		p := FrameHeaderSize + k*8 + (k+1)*4
		if uint64(p) > uint64(n) || len(prefix) != p || int(page.ValuePtrSubIndex(ptr)) >= k {
			return COWRecordShape{}, ErrCorrupt
		}
		s.frame = FrameHeader{Version: prefix[0], Flags: prefix[1], K: prefix[2], Reserved: prefix[3], DictID: binary.LittleEndian.Uint64(prefix[4:12])}
		s.DictID, s.Compressed, s.Encrypted = s.frame.DictID, s.frame.Flags&FrameFlagCompressed != 0, s.frame.Flags&FrameFlagEncrypted != 0
		if s.frame.Reserved != 0 {
			if !s.Compressed || s.DictID != 0 || BlockCodec(s.frame.Reserved) > BlockCodecMinLZ {
				return COWRecordShape{}, ErrCOWReadUnsupported
			}
			s.Codec = BlockCodec(s.frame.Reserved)
		}
		for i := 0; i < k; i++ {
			if binary.LittleEndian.Uint64(prefix[FrameHeaderSize+i*8:]) == 0 {
				return COWRecordShape{}, ErrCorrupt
			}
		}
		off := FrameHeaderSize + k*8
		var prev, start, end uint32
		for i := 0; i <= k; i++ {
			cur := binary.LittleEndian.Uint32(prefix[off+i*4:])
			if cur < prev || (i == 0 && cur != 0) {
				return COWRecordShape{}, ErrCorrupt
			}
			if i == int(page.ValuePtrSubIndex(ptr)) {
				start = cur
			}
			if i == int(page.ValuePtrSubIndex(ptr))+1 {
				end = cur
			}
			prev = cur
		}
		s.RawBytes, s.ValueBytes = uint64(prev), uint64(end-start)
		s.prefix, s.valueStart = uint32(p), start
		if (!s.Compressed && !s.Encrypted && uint64(p)+s.RawBytes != uint64(n)) || ((s.Compressed || s.Encrypted) && uint32(p) == n) {
			return COWRecordShape{}, ErrCorrupt
		}
	}
	if s.RawBytes > limits.MaxRawBytes || s.ValueBytes > limits.MaxValueBytes {
		return COWRecordShape{}, ErrCOWReadCapacity
	}
	return s, nil
}

func cowShape(header, prefix, metadata []byte, n uint32, ptr page.ValuePtr, limits COWReadLimits) (COWRecordShape, error) {
	s, err := cowShapeCore(header, prefix, n, ptr, limits)
	if err != nil {
		return COWRecordShape{}, err
	}
	if metadata != nil {
		// Leaf inspection and full reads already own this exact contiguous
		// window. Hash only the validated header/prefix, never trailing values.
		s.metadata = cowMetadataDigestSlice(metadata[:HeaderSize+len(prefix)])
	} else {
		// Ordinary inspection admits its header and prefix separately. Keep
		// that envelope and hash without a second maximum-sized copy.
		s.metadata = cowMetadataDigestParts(header, prefix)
	}
	return s, nil
}

// InspectCOWRecord uses fixed-size metadata. Before inspection the caller must
// admit the separate buffers reported by COWInspectionMetadataAllocationSizes;
// Windows and race instrumentation make those buffers escape through ReadAt.
// The caller must already own the open registered file and producer visibility;
// no refresh, sync or cache is performed. Raw template/compact-leaf payloads are
// refused here. Compressed payloads can only be checked for those encodings
// after admitted decoding.
func InspectCOWRecord(f *os.File, ptr page.ValuePtr, limits COWReadLimits) (COWRecordShape, error) {
	return inspectCOWRecord(f, ptr, limits, false)
}

// InspectCOWLeafRecord is the explicit bounded external-leaf sibling. The
// caller must own the registered leaf file with its canonical native path and
// the inspection metadata admission. Its existing namespace authority is
// checked here. Leaves are at most one page, grouped raw bytes at most 255
// pages, and stored records at most 2MiB, in addition to the caller's limits.
func InspectCOWLeafRecord(f *os.File, ptr page.ValuePtr, limits COWReadLimits) (COWRecordShape, error) {
	limits = cowLeafReadLimits(limits)
	if err := cowCheckReadSource(f, ptr, limits, true); err != nil {
		return COWRecordShape{}, err
	}
	return inspectCOWLeafReadAt(f, ptr, limits)
}

// InspectCOWRecord uses the registered segment's verified readable mapping
// when available. The caller retains the File and producer visibility for
// the entire inspection and admits metadata scratch for a positional fallback.
func (f *File) InspectCOWRecord(ptr page.ValuePtr, limits COWReadLimits) (COWRecordShape, error) {
	return f.inspectCOWRecord(ptr, limits, false)
}

// InspectCOWRecordInto inspects a value-log record and returns the verified
// mapped slice when memory-mapped, or — when unmapped and readScratch is large
// enough to hold the hinted record length — reads the entire record in one
// positional ReadAt into readScratch so ReadCOWRecordFromInputAndCache /
// AppendCOWRecordFromInputAndCache can verify and decode it without a second
// ReadAt syscall. The returned fromMmap flag distinguishes a mapped slice from
// a readScratch slice.
func (f *File) InspectCOWRecordInto(ptr page.ValuePtr, limits COWReadLimits, readScratch []byte) (COWRecordShape, []byte, bool, error) {
	if f == nil || f.ID != ptr.FileID {
		return COWRecordShape{}, nil, false, ErrCOWReadUnsupported
	}
	if err := f.cowCheckReadSource(ptr, limits, false); err != nil {
		return COWRecordShape{}, nil, false, err
	}
	data, verifiedSize := f.cowLoadMappedData()
	recordLen := page.ValuePtrRecordLength(ptr)
	recordBytes := uint64(recordLen) + 4
	if recordLen == 0 {
		recordBytes = HeaderSize
		if header := f.cowMappedSliceFromData(data, verifiedSize, ptr, limits, recordBytes); header != nil {
			n, err := cowCheckReadHeader(ptr, header, limits)
			if err != nil {
				f.recordPinnedMmapReadHit(ptr.Offset)
				return COWRecordShape{}, nil, false, err
			}
			recordBytes += uint64(n)
		} else {
			recordBytes = 0
		}
	}
	if input := f.cowMappedSliceFromData(data, verifiedSize, ptr, limits, recordBytes); input != nil {
		f.recordPinnedMmapReadHit(ptr.Offset)
		shape, err := inspectCOWMetadataCore(f.File, ptr, limits, input, false, false)
		if err != nil {
			return COWRecordShape{}, nil, false, err
		}
		return shape, input, true, nil
	}
	f.mmapReadFallbackReadAt.Add(1)
	if len(readScratch) >= HeaderSize+cowMaxPrefix && recordLen > 0 && recordBytes >= HeaderSize && recordBytes <= limits.MaxRecordBytes && recordBytes <= uint64(len(readScratch)) {
		available, readErr := f.readAt(readScratch[:int(recordBytes)], int64(ptr.Offset-4))
		if readErr != nil && readErr != io.EOF {
			return COWRecordShape{}, nil, false, readErr
		}
		var shape COWRecordShape
		var err error
		if f.File == nil && f.remote != nil {
			shape, err = inspectCOWMetadataCoreRemote(f.remote, ptr, limits, readScratch[:available], false, false)
		} else {
			shape, err = inspectCOWMetadataCore(f.File, ptr, limits, readScratch[:available], false, false)
		}
		if err != nil {
			return COWRecordShape{}, nil, false, err
		}
		if uint64(available) >= shape.RecordBytes && shape.RecordBytes == recordBytes {
			return shape, readScratch[:int(shape.RecordBytes)], false, nil
		}
		return shape, nil, false, nil
	}
	if f.File == nil && f.remote != nil {
		shape, err := inspectCOWRecordRemote(f.remote, ptr, limits, false)
		return shape, nil, false, err
	}
	shape, err := inspectCOWRecord(f.File, ptr, limits, false)
	return shape, nil, false, err
}

// InspectCOWLeafRecord also enforces the canonical external-leaf source and
// the bounded external-leaf size limits.
func (f *File) InspectCOWLeafRecord(ptr page.ValuePtr, limits COWReadLimits) (COWRecordShape, error) {
	return f.inspectCOWRecord(ptr, cowLeafReadLimits(limits), true)
}

type mmapReadHitShard struct {
	count     atomic.Uint64
	crcChecks atomic.Uint64
	_         [48]byte
}

func (f *File) recordMmapReadHit(offset uint64) {
	// Spread concurrent readers across 16 cache-line-padded shards using a
	// cheap multiplicative mix of the record offset.
	idx := ((offset * 0x9e3779b97f4a7c15) >> 60) & 15
	f.mmapReadHitShards[idx].count.Add(1)
}

func (f *File) recordPinnedMmapReadHit(offset uint64) {
	f.recordMmapReadHit(offset)
}

func (f *File) totalMmapReadHits() uint64 {
	total := f.mmapReadHits.Load()
	for i := range f.mmapReadHitShards {
		total += f.mmapReadHitShards[i].count.Load()
	}
	return total
}

// InspectCOWLeafRecordPinned inspects a pinned external-leaf segment before
// cache lookup while returning the verified mapped record slice when available.
// It runs all source, header, frame, prefix, compact-leaf, and limit checks
// identically to InspectCOWLeafRecord, but avoids computing the metadata digest
// and stripes mmap hit accounting across 16 cache-line-padded shards on mapped
// borrows because the caller passes the exact returned slice directly to
// ReadCOWLeafPageMapped within the same snapshot read pin. When unmapped (e.g.,
// Windows or fault injection), it delegates to inspectCOWLeafReadAt and returns
// a nil slice.
func (f *File) InspectCOWLeafRecordPinned(ptr page.ValuePtr, limits COWReadLimits) (COWRecordShape, []byte, error) {
	shape, input, _, err := f.InspectCOWLeafRecordPinnedInto(ptr, limits, nil)
	return shape, input, err
}

// InspectCOWLeafRecordPinnedInto is like InspectCOWLeafRecordPinned, but when
// the segment is not memory-mapped and readScratch is large enough to hold the
// hinted record length, it reads the entire record in one positional ReadAt so
// the caller can verify and decode it via ReadCOWLeafPageBuffered without a
// second ReadAt syscall. The returned fromMmap boolean distinguishes a mapped
// slice (for ReadCOWLeafPageMapped) from a readScratch slice (for
// ReadCOWLeafPageBuffered).
func (f *File) InspectCOWLeafRecordPinnedInto(ptr page.ValuePtr, limits COWReadLimits, readScratch []byte) (COWRecordShape, []byte, bool, error) {
	limits = cowLeafReadLimits(limits)
	if f == nil || f.ID != ptr.FileID {
		return COWRecordShape{}, nil, false, ErrCOWReadUnsupported
	}
	if err := f.cowCheckReadSource(ptr, limits, true); err != nil {
		return COWRecordShape{}, nil, false, err
	}
	data, verifiedSize := f.cowLoadMappedData()
	recordLen := page.ValuePtrRecordLength(ptr)
	recordBytes := uint64(recordLen) + 4
	if recordLen == 0 {
		recordBytes = HeaderSize
		if header := f.cowMappedSliceFromData(data, verifiedSize, ptr, limits, recordBytes); header != nil {
			n, err := cowCheckReadHeader(ptr, header, limits)
			if err != nil {
				f.recordPinnedMmapReadHit(ptr.Offset)
				return COWRecordShape{}, nil, false, err
			}
			recordBytes += uint64(n)
		} else {
			recordBytes = 0
		}
	}
	if input := f.cowMappedSliceFromData(data, verifiedSize, ptr, limits, recordBytes); input != nil {
		f.recordPinnedMmapReadHit(ptr.Offset)
		shape, err := inspectCOWMetadataCore(f.File, ptr, limits, input, true, false)
		if err != nil {
			return COWRecordShape{}, nil, false, err
		}
		return shape, input, true, nil
	}
	f.mmapReadFallbackReadAt.Add(1)
	if len(readScratch) >= HeaderSize+cowMaxPrefix {
		readN := len(readScratch)
		if recordLen > 0 {
			if recordBytes >= HeaderSize && recordBytes <= limits.MaxRecordBytes && recordBytes <= uint64(len(readScratch)) {
				readN = int(recordBytes)
			} else {
				readN = 0
			}
		}
		if readN > 0 {
			available, readErr := f.readAt(readScratch[:readN], int64(ptr.Offset-4))
			if readErr != nil && readErr != io.EOF {
				return COWRecordShape{}, nil, false, readErr
			}
			var shape COWRecordShape
			var err error
			if f.File == nil && f.remote != nil {
				shape, err = inspectCOWMetadataCoreRemote(f.remote, ptr, limits, readScratch[:available], true, false)
			} else {
				shape, err = inspectCOWMetadataCore(f.File, ptr, limits, readScratch[:available], true, false)
			}
			if err != nil {
				return COWRecordShape{}, nil, false, err
			}
			if uint64(available) >= shape.RecordBytes && (recordLen == 0 || shape.RecordBytes == recordBytes) {
				return shape, readScratch[:int(shape.RecordBytes)], false, nil
			}
			return shape, nil, false, nil
		}
	}
	var shape COWRecordShape
	var err error
	if f.File == nil && f.remote != nil {
		shape, err = inspectCOWRecordRemote(f.remote, ptr, limits, true)
	} else {
		shape, err = inspectCOWLeafReadAt(f.File, ptr, limits)
	}
	if err != nil {
		return COWRecordShape{}, nil, false, err
	}
	return shape, nil, false, nil
}

// ValidateCachedCOWLeafShape checks whether a previously inspected, full-CRC
// verified external-leaf shape from the same pinned segment identity satisfies
// ptr and caller limits without rereading segment metadata. Any mismatch
// returns false so the caller falls back to InspectCOWLeafRecordPinned for
// canonical error reporting.
func (f *File) ValidateCachedCOWLeafShape(ptr page.ValuePtr, shape COWRecordShape, limits COWReadLimits) bool {
	limits = cowLeafReadLimits(limits)
	if f == nil || f.ID != ptr.FileID {
		return false
	}
	if f.cowCheckReadSource(ptr, limits, true) != nil {
		return false
	}
	if !shape.valid || !shape.leaf || shape.ptr != ptr {
		return false
	}
	return shape.RecordBytes <= limits.MaxRecordBytes &&
		shape.RawBytes <= limits.MaxRawBytes &&
		shape.ValueBytes <= limits.MaxValueBytes
}

func (f *File) cowAllowsCompactLeafPayload() bool {
	if f.compactLeafPayloadAllowedSet {
		return f.compactLeafPayloadAllowed
	}
	name := f.Path
	if name == "" && f.File != nil {
		name = f.File.Name()
	}
	return allowsCompactLeafLogPayload(f.ID, name)
}

func (f *File) cowCheckReadSource(ptr page.ValuePtr, limits COWReadLimits, leaf bool) error {
	if f.readerAt() == nil || ptr.Offset < 4 || ptr.Offset-4 > math.MaxInt64 || isLeafLogFileID(ptr.FileID) != leaf || (leaf && !f.cowAllowsCompactLeafPayload()) {
		return ErrCOWReadUnsupported
	}
	maxInt := uint64(^uint(0) >> 1)
	if limits.MaxRecordBytes == 0 || limits.MaxRawBytes == 0 || limits.MaxValueBytes == 0 ||
		limits.MaxRecordBytes > maxInt || limits.MaxRawBytes > maxInt || limits.MaxValueBytes > maxInt {
		return ErrCOWReadCapacity
	}
	return nil
}

func (f *File) cowLoadMappedData() ([]byte, int64) {
	if runtime.GOOS == "windows" {
		return nil, 0
	}
	data, _ := f.mmapData.Load().([]byte)
	if data == nil && f.tryEnableSealedLazyMmap() {
		data, _ = f.mmapData.Load().([]byte)
	}
	if data == nil {
		return nil, 0
	}
	return data, f.verifiedFileSize.Load()
}

func (f *File) cowMappedSliceFromData(data []byte, verifiedSize int64, ptr page.ValuePtr, limits COWReadLimits, recordBytes uint64) []byte {
	if data == nil || recordBytes < HeaderSize || recordBytes > limits.MaxRecordBytes ||
		recordBytes-4 > math.MaxUint32 || ptr.Offset-4 > math.MaxInt64-recordBytes ||
		!page.ValuePtrRecordLengthHintMatches(ptr, uint32(recordBytes-4)) {
		return nil
	}
	start, end := int64(ptr.Offset-4), int64(ptr.Offset-4+recordBytes)
	if start >= 0 && end <= int64(len(data)) {
		if end <= verifiedSize {
			return data[start:end:end]
		}
		if end <= f.verifiedFileSize.Load() {
			return data[start:end:end]
		}
		return nil
	}
	// A writable mapping can reserve address space past the verified EOF.
	if remapped, ok := f.ensureMmapRangeReadable(data, start, end); ok && end <= f.verifiedFileSize.Load() {
		return remapped[start:end:end]
	}
	return nil
}

func (f *File) inspectCOWRecord(ptr page.ValuePtr, limits COWReadLimits, leaf bool) (COWRecordShape, error) {
	if f == nil || f.ID != ptr.FileID {
		return COWRecordShape{}, ErrCOWReadUnsupported
	}
	if err := f.cowCheckReadSource(ptr, limits, leaf); err != nil {
		return COWRecordShape{}, err
	}
	// A full mapped record covers a selected raw value's prefix even when
	// it sits beyond the fixed metadata window. The parser verifies the hint.
	data, verifiedSize := f.cowLoadMappedData()
	recordLen := page.ValuePtrRecordLength(ptr)
	recordBytes := uint64(recordLen) + 4
	if recordLen == 0 {
		recordBytes = HeaderSize
		if header := f.cowMappedSliceFromData(data, verifiedSize, ptr, limits, recordBytes); header != nil {
			n, err := cowCheckReadHeader(ptr, header, limits)
			if err != nil {
				f.recordMmapReadHit(ptr.Offset)
				return COWRecordShape{}, err
			}
			recordBytes += uint64(n)
		} else {
			recordBytes = 0
		}
	}
	if input := f.cowMappedSliceFromData(data, verifiedSize, ptr, limits, recordBytes); input != nil {
		f.recordMmapReadHit(ptr.Offset)
		return inspectCOWMetadata(f.File, ptr, limits, input, leaf)
	}
	f.mmapReadFallbackReadAt.Add(1)
	if f.File == nil && f.remote != nil {
		return inspectCOWRecordRemote(f.remote, ptr, limits, leaf)
	}
	if leaf {
		return inspectCOWLeafReadAt(f.File, ptr, limits)
	}
	return inspectCOWRecord(f.File, ptr, limits, false)
}

// The caller has validated the source and holds the containing File's read
// pin. Remap and demotion keep old views owned by that File, so even a replaced
// mapping stays live until the borrow ends.
func (f *File) cowMappedRecordRange(ptr page.ValuePtr, limits COWReadLimits, recordBytes uint64) []byte {
	if runtime.GOOS == "windows" || recordBytes < HeaderSize || recordBytes > limits.MaxRecordBytes ||
		recordBytes-4 > math.MaxUint32 || ptr.Offset-4 > math.MaxInt64-recordBytes ||
		!page.ValuePtrRecordLengthHintMatches(ptr, uint32(recordBytes-4)) {
		return nil
	}
	data, _ := f.mmapData.Load().([]byte)
	if data == nil && f.tryEnableSealedLazyMmap() {
		data, _ = f.mmapData.Load().([]byte)
	}
	if data == nil {
		return nil
	}
	start, end := int64(ptr.Offset-4), int64(ptr.Offset-4+recordBytes)
	// A writable mapping can reserve address space past the verified EOF.
	if data, ok := f.ensureMmapRangeReadable(data, start, end); ok && end <= f.verifiedFileSize.Load() {
		return data[start:end:end]
	}
	return nil
}

func cowLeafReadLimits(limits COWReadLimits) COWReadLimits {
	limits.MaxRecordBytes = min(limits.MaxRecordBytes, 2<<20)
	limits.MaxRawBytes = min(limits.MaxRawBytes, MaxFrameK*page.PageSize)
	limits.MaxValueBytes = min(limits.MaxValueBytes, page.PageSize)
	return limits
}

// One fixed metadata window replaces the separate header/frame/offset reads.
// Only its checked prefix is interpreted; bytes from a following record grant
// no authority. EOF beyond that prefix is harmless, but missing metadata and
// other read errors retain the ordinary inspector's failure behavior. This
// buffer fits within the existing separately rounded inspection envelope.
func inspectCOWLeafReadAt(f *os.File, ptr page.ValuePtr, limits COWReadLimits) (COWRecordShape, error) {
	var metadata [HeaderSize + cowMaxPrefix]byte
	available, readErr := f.ReadAt(metadata[:], int64(ptr.Offset-4))
	if readErr != nil && readErr != io.EOF {
		return COWRecordShape{}, readErr
	}
	return inspectCOWMetadata(f, ptr, limits, metadata[:available], true)
}

func inspectCOWMetadata(f *os.File, ptr page.ValuePtr, limits COWReadLimits, metadata []byte, leaf bool) (COWRecordShape, error) {
	return inspectCOWMetadataCore(f, ptr, limits, metadata, leaf, true)
}

func inspectCOWMetadataCore(f *os.File, ptr page.ValuePtr, limits COWReadLimits, metadata []byte, leaf, computeDigest bool) (COWRecordShape, error) {
	if len(metadata) < HeaderSize {
		return COWRecordShape{}, io.EOF
	}
	header := metadata[:HeaderSize]
	n, err := cowCheckReadHeader(ptr, header, limits)
	if err != nil {
		return COWRecordShape{}, err
	}
	p := 0
	if header[5]&recordFlagGrouped != 0 {
		if n < FrameHeaderSize {
			return COWRecordShape{}, ErrCorrupt
		}
		if len(metadata) < HeaderSize+FrameHeaderSize {
			return COWRecordShape{}, io.EOF
		}
		k := int(metadata[HeaderSize+2])
		if k == 0 {
			return COWRecordShape{}, ErrCorrupt
		}
		p = FrameHeaderSize + k*8 + (k+1)*4
		if uint64(p) > uint64(n) {
			return COWRecordShape{}, ErrCorrupt
		}
		if len(metadata) < HeaderSize+p {
			return COWRecordShape{}, io.EOF
		}
	}
	var s COWRecordShape
	if computeDigest {
		s, err = cowShape(header, metadata[HeaderSize:HeaderSize+p], metadata[:HeaderSize+p], n, ptr, limits)
	} else {
		s, err = cowShapeCore(header, metadata[HeaderSize:HeaderSize+p], n, ptr, limits)
	}
	if err != nil {
		return COWRecordShape{}, err
	}
	return inspectCOWValuePrefix(f, ptr, s, leaf, metadata)
}

func inspectCOWRecord(f *os.File, ptr page.ValuePtr, limits COWReadLimits, leaf bool) (COWRecordShape, error) {
	if err := cowCheckReadSource(f, ptr, limits, leaf); err != nil {
		return COWRecordShape{}, err
	}
	var metadata [HeaderSize + cowMaxPrefix]byte
	available, readErr := f.ReadAt(metadata[:], int64(ptr.Offset-4))
	if readErr != nil && readErr != io.EOF {
		return COWRecordShape{}, readErr
	}
	return inspectCOWMetadata(f, ptr, limits, metadata[:available], leaf)
}

func inspectCOWValuePrefix(f *os.File, ptr page.ValuePtr, s COWRecordShape, leaf bool, metadata []byte) (COWRecordShape, error) {
	if !s.Compressed && !s.Encrypted {
		var valuePrefix [compactLeafPagePayloadHeaderSize]byte
		v := min(uint64(len(valuePrefix)), s.ValueBytes)
		start := uint64(HeaderSize) + uint64(s.prefix) + uint64(s.valueStart)
		if start+v <= uint64(len(metadata)) {
			copy(valuePrefix[:int(v)], metadata[start:start+v])
		} else {
			if _, err := f.ReadAt(valuePrefix[:int(v)], int64(ptr.Offset-4)+int64(start)); err != nil {
				return COWRecordShape{}, err
			}
		}
		if templ.IsEncodedPayload(valuePrefix[:int(v)]) || (!leaf && HasCompactLeafLogPayload(valuePrefix[:int(v)])) {
			return COWRecordShape{}, ErrCOWReadUnsupported
		}
		if leaf {
			if HasCompactLeafLogPayload(valuePrefix[:int(v)]) {
				prefixLen := uint64(binary.LittleEndian.Uint16(valuePrefix[len(compactLeafPagePayloadMagic):]))
				suffixLen := uint64(binary.LittleEndian.Uint16(valuePrefix[len(compactLeafPagePayloadMagic)+2:]))
				compactLen := uint64(compactLeafPagePayloadHeaderSize) + prefixLen + suffixLen
				if prefixLen < page.PageHeaderSize || prefixLen+suffixLen > page.PageSize || compactLen > page.PageSize || compactLen != s.ValueBytes {
					return COWRecordShape{}, ErrCorrupt
				}
			} else if s.ValueBytes != page.PageSize {
				return COWRecordShape{}, ErrCorrupt
			}
		}
	}
	s.leaf = leaf
	return s, nil
}

// ReadCOWRecord allocates no backing storage. Scratch buffers must be disjoint,
// exclusively owned during the call, and already admitted. Returned bytes
// alias outputScratch; both payloadScratch and rawScratch may remain referenced
// by the decoder owner and must stay admitted through its final reference.
// The file must stay immutable, physically pinned and producer-visible. A
// shape is revalidated against the full input before any decoder is called.
func ReadCOWRecord(f *os.File, ptr page.ValuePtr, shape COWRecordShape, verifyCRC bool, payloadScratch, rawScratch, outputScratch []byte, decode COWDecodeFunc) ([]byte, error) {
	return readCOWRecord(f, ptr, shape, verifyCRC, payloadScratch, rawScratch, outputScratch, decode, false)
}

// ReadCOWLeafPage expands a compact leaf into the pre-admitted pageDst. Its
// capacity must be at least page.PageSize before any read/decode. Returned
// bytes are exactly one page and alias pageDst. No materialization fallback or
// global codec cache is used. The retained file has the canonical native path
// required by InspectCOWLeafRecord. As for ReadCOWRecord, scratch must be
// disjoint, exclusively owned and admitted. Compact bytes borrow input/raw
// scratch only until synchronous expansion directly into pageDst completes.
func ReadCOWLeafPage(f *os.File, ptr page.ValuePtr, shape COWRecordShape, verifyCRC bool, payloadScratch, rawScratch, pageDst []byte, decode COWDecodeFunc) ([]byte, error) {
	if !cowLeafPageFits(shape, pageDst) {
		return nil, ErrCOWReadCapacity
	}
	value, err := readCOWRecordValue(f, ptr, shape, verifyCRC, payloadScratch, rawScratch, decode, true)
	if err != nil {
		return nil, err
	}
	return materializeCOWLeafPage(value, pageDst)
}

// ReadCOWLeafPage reads and verifies the entire record from the exact managed
// segment when its map covers the admitted range. The caller holds the segment
// and its producer visibility through materialization. The map is local to the
// read. Decoder input stays in admitted scratch because a decoder may keep an
// input alias. When no mapping is available, the original positional read
// preserves the same validation and error precedence.
func (f *File) ReadCOWLeafPage(ptr page.ValuePtr, shape COWRecordShape, payloadScratch, rawScratch, pageDst []byte, decode COWDecodeFunc) ([]byte, error) {
	if !cowLeafPageFits(shape, pageDst) {
		return nil, ErrCOWReadCapacity
	}
	value, err := f.readCOWRecordValue(ptr, shape, payloadScratch, rawScratch, decode, true)
	if err != nil {
		return nil, err
	}
	return materializeCOWLeafPage(value, pageDst)
}

// ReadCOWLeafPageMapped decodes and verifies a leaf page directly from the
// mapped slice returned by InspectCOWLeafRecordPinned within the same snapshot
// read pin. It preserves scratch-capacity checks, full CRC32 verification,
// non-digest shape validation, and copying compressed input into caller-owned
// payloadScratch (decoderInput) before invoking decode.
func (f *File) ReadCOWLeafPageMapped(ptr page.ValuePtr, shape COWRecordShape, mappedInput, payloadScratch, rawScratch, pageDst []byte, decode COWDecodeFunc) ([]byte, error) {
	return f.readCOWLeafPageFromInput(ptr, shape, mappedInput, true, payloadScratch, rawScratch, pageDst, decode)
}

// ReadCOWLeafPageBuffered decodes and verifies a leaf page directly from a
// single-ReadAt buffer returned by InspectCOWLeafRecordPinnedInto. It performs
// the exact same scratch, limit, CRC32, and shape validation as
// ReadCOWLeafPageMapped without recording an mmap read hit.
func (f *File) ReadCOWLeafPageBuffered(ptr page.ValuePtr, shape COWRecordShape, bufferedInput, payloadScratch, rawScratch, pageDst []byte, decode COWDecodeFunc) ([]byte, error) {
	return f.readCOWLeafPageFromInput(ptr, shape, bufferedInput, false, payloadScratch, rawScratch, pageDst, decode)
}

func (f *File) readCOWLeafPageFromInput(ptr page.ValuePtr, shape COWRecordShape, recordInput []byte, fromMmap bool, payloadScratch, rawScratch, pageDst []byte, decode COWDecodeFunc) ([]byte, error) {
	if !cowLeafPageFits(shape, pageDst) || !cowRecordScratchFits(ptr, shape, payloadScratch, rawScratch, true) {
		return nil, ErrCOWReadCapacity
	}
	if f == nil || f.ID != ptr.FileID {
		return nil, ErrCOWReadUnsupported
	}
	if err := f.cowCheckReadSource(ptr, shape.limits, true); err != nil {
		return nil, err
	}
	if recordInput == nil {
		return f.ReadCOWLeafPage(ptr, shape, payloadScratch, rawScratch, pageDst, decode)
	}
	if uint64(len(recordInput)) != shape.RecordBytes {
		return nil, ErrCorrupt
	}
	if fromMmap {
		f.recordPinnedMmapReadHit(ptr.Offset)
	}
	skipDigest := shape.metadata == (cowMetadataDigest{})
	value, err := decodeCOWRecordInput(ptr, shape, true, true, skipDigest, recordInput, nil, payloadScratch, rawScratch, decode, f.cipher)
	if err != nil {
		return nil, err
	}
	return materializeCOWLeafPage(value, pageDst)
}

// CopyVerifiedCOWGroupedValueCached copies a verified COW grouped value from
// this pinned segment's decoded grouped-frame cache when its COW certificate
// satisfies ptr, limits (including dictionary credit dominance), and checkShape.
// checkShape runs while holding the cache slot's RLock and MUST be lock-free
// and non-blocking. When useDst && requireDstCap is true, a hit requires
// cap(dst) >= len(value) so callers with pre-admitted scratch never grow under
// the slot lock. Any miss or policy mismatch returns hit=false so the caller
// runs canonical inspection and verification.
func (f *File) CopyVerifiedCOWGroupedValueCached(
	ptr page.ValuePtr,
	limits COWReadLimits,
	checkShape func(COWRecordShape) bool,
	dst []byte,
	useDst bool,
	requireDstCap bool,
) ([]byte, bool) {
	if f == nil || f.ID != ptr.FileID || !page.ValuePtrIsGrouped(ptr) || f.closed.Load() {
		return nil, false
	}
	cache := f.groupedFrameCache.Load()
	if cache == nil {
		return nil, false
	}
	if err := f.cowCheckReadSource(ptr, limits, false); err != nil {
		return nil, false
	}
	return cache.readCOWVerified(ptr, limits, checkShape, dst, useDst, requireDstCap)
}

// ReadCOWRecord verifies a managed value and copies it into admitted output
// scratch while the caller retains the exact registered segment.
func (f *File) ReadCOWRecord(ptr page.ValuePtr, shape COWRecordShape, payloadScratch, rawScratch, outputScratch []byte, decode COWDecodeFunc) ([]byte, error) {
	if uint64(cap(outputScratch)) < shape.ValueBytes {
		return nil, ErrCOWReadCapacity
	}
	value, err := f.readCOWRecordValue(ptr, shape, payloadScratch, rawScratch, decode, false)
	if err != nil {
		return nil, err
	}
	out := outputScratch[:int(shape.ValueBytes):int(shape.ValueBytes)]
	copy(out, value)
	return out, nil
}

// ReadCOWRecordAndCache is like ReadCOWRecord, and on a verified grouped
// compressed value record admits a cache-owned copy of the decoded raw frame
// into this segment's bounded grouped-frame cache with a COW certificate.
func (f *File) ReadCOWRecordAndCache(ptr page.ValuePtr, shape COWRecordShape, payloadScratch, rawScratch, outputScratch []byte, decode COWDecodeFunc) ([]byte, error) {
	if uint64(cap(outputScratch)) < shape.ValueBytes {
		return nil, ErrCOWReadCapacity
	}
	value, err := f.readCOWRecordValueAndCache(ptr, shape, payloadScratch, rawScratch, decode)
	if err != nil {
		return nil, err
	}
	out := outputScratch[:int(shape.ValueBytes):int(shape.ValueBytes)]
	copy(out, value)
	return out, nil
}

// AppendCOWRecord verifies a managed value and appends it into caller-owned
// storage. As with ReadCOWRecord, the mapping never escapes the call.
func (f *File) AppendCOWRecord(ptr page.ValuePtr, shape COWRecordShape, payloadScratch, rawScratch, dst []byte, decode COWDecodeFunc) ([]byte, error) {
	value, err := f.readCOWRecordValue(ptr, shape, payloadScratch, rawScratch, decode, false)
	if err != nil {
		return dst, err
	}
	return append(dst, value...), nil
}

// ReadCOWRecordFromInputAndCache verifies and decodes a value directly from
// the mapped or single-ReadAt buffered slice returned by InspectCOWRecordInto,
// and caches decoded grouped compressed frames identically to
// ReadCOWRecordAndCache. When recordInput is nil, it delegates to
// ReadCOWRecordAndCache.
func (f *File) ReadCOWRecordFromInputAndCache(ptr page.ValuePtr, shape COWRecordShape, recordInput []byte, fromMmap bool, payloadScratch, rawScratch, outputScratch []byte, decode COWDecodeFunc) ([]byte, error) {
	if recordInput == nil {
		return f.ReadCOWRecordAndCache(ptr, shape, payloadScratch, rawScratch, outputScratch, decode)
	}
	if uint64(cap(outputScratch)) < shape.ValueBytes {
		return nil, ErrCOWReadCapacity
	}
	value, err := f.readCOWRecordValueFromInputAndCache(ptr, shape, recordInput, fromMmap, payloadScratch, rawScratch, decode)
	if err != nil {
		return nil, err
	}
	out := outputScratch[:int(shape.ValueBytes):int(shape.ValueBytes)]
	copy(out, value)
	return out, nil
}

// AppendCOWRecordAndCache is like AppendCOWRecord, and on a verified grouped
// compressed value record admits a cache-owned copy of the decoded raw frame
// into this segment's bounded grouped-frame cache with a COW certificate.
func (f *File) AppendCOWRecordAndCache(ptr page.ValuePtr, shape COWRecordShape, payloadScratch, rawScratch, dst []byte, decode COWDecodeFunc) ([]byte, error) {
	value, err := f.readCOWRecordValueAndCache(ptr, shape, payloadScratch, rawScratch, decode)
	if err != nil {
		return dst, err
	}
	return append(dst, value...), nil
}

// AppendCOWRecordFromInputAndCache is the append sibling of
// ReadCOWRecordFromInputAndCache.
func (f *File) AppendCOWRecordFromInputAndCache(ptr page.ValuePtr, shape COWRecordShape, recordInput []byte, fromMmap bool, payloadScratch, rawScratch, dst []byte, decode COWDecodeFunc) ([]byte, error) {
	if recordInput == nil {
		return f.AppendCOWRecordAndCache(ptr, shape, payloadScratch, rawScratch, dst, decode)
	}
	value, err := f.readCOWRecordValueFromInputAndCache(ptr, shape, recordInput, fromMmap, payloadScratch, rawScratch, decode)
	if err != nil {
		return dst, err
	}
	return append(dst, value...), nil
}

func (f *File) cacheDecodedCOWGroupedFrame(ptr page.ValuePtr, shape COWRecordShape, verifiedInput, rawScratch []byte) {
	if shape.Compressed && page.ValuePtrIsGrouped(ptr) && shape.frame.K > 0 && f.groupedFrameCacheAllowsRaw(int(shape.RawBytes)) {
		k := int(shape.frame.K)
		offStart := HeaderSize + FrameHeaderSize + k*8
		offEnd := offStart + (k+1)*4
		if len(verifiedInput) >= offEnd && uint64(cap(rawScratch)) >= shape.RawBytes {
			var offsets [MaxFrameK + 1]uint32
			for i := 0; i <= k; i++ {
				offsets[i] = binary.LittleEndian.Uint32(verifiedInput[offStart+i*4:])
			}
			rawLen := int(shape.RawBytes)
			rawCopy := f.takeDecodeScratch(rawLen)
			rawCopy = rawCopy[:rawLen]
			copy(rawCopy, rawScratch[:rawLen])
			if !f.groupedFrameCacheStoreCOWVerified(int64(ptr.Offset-4), shape, offsets, rawCopy, true) {
				f.releaseDecodeScratch(rawCopy)
			}
		}
	}
}

func (f *File) readCOWRecordValueFromInputAndCache(ptr page.ValuePtr, shape COWRecordShape, recordInput []byte, fromMmap bool, payloadScratch, rawScratch []byte, decode COWDecodeFunc) ([]byte, error) {
	if !cowRecordScratchFits(ptr, shape, payloadScratch, rawScratch, false) {
		return nil, ErrCOWReadCapacity
	}
	if f == nil || f.ID != ptr.FileID {
		return nil, ErrCOWReadUnsupported
	}
	if err := f.cowCheckReadSource(ptr, shape.limits, false); err != nil {
		return nil, err
	}
	if uint64(len(recordInput)) != shape.RecordBytes {
		return nil, ErrCorrupt
	}
	var decoderInput []byte
	if fromMmap {
		f.recordPinnedMmapReadHit(ptr.Offset)
		decoderInput = payloadScratch
	}
	skipDigest := shape.metadata == (cowMetadataDigest{})
	value, err := decodeCOWRecordInput(ptr, shape, true, false, skipDigest, recordInput, nil, decoderInput, rawScratch, decode, f.cipher)
	if err != nil {
		return nil, err
	}
	f.cacheDecodedCOWGroupedFrame(ptr, shape, recordInput, rawScratch)
	return value, nil
}

func (f *File) readCOWRecordValueAndCache(ptr page.ValuePtr, shape COWRecordShape, payloadScratch, rawScratch []byte, decode COWDecodeFunc) ([]byte, error) {
	if !cowRecordScratchFits(ptr, shape, payloadScratch, rawScratch, false) {
		return nil, ErrCOWReadCapacity
	}
	if f == nil || f.ID != ptr.FileID {
		return nil, ErrCOWReadUnsupported
	}
	if err := f.cowCheckReadSource(ptr, shape.limits, false); err != nil {
		return nil, err
	}
	var verifiedInput []byte
	var value []byte
	var err error
	if input := f.cowMappedRecordRange(ptr, shape.limits, shape.RecordBytes); input != nil {
		f.recordPinnedMmapReadHit(ptr.Offset)
		value, err = decodeCOWRecordInput(ptr, shape, true, false, false, input, nil, payloadScratch, rawScratch, decode, f.cipher)
		verifiedInput = input
	} else {
		f.mmapReadFallbackReadAt.Add(1)
		inputBuf := payloadScratch[:int(shape.RecordBytes):int(shape.RecordBytes)]
		readBytes, readErr := f.readAt(inputBuf, int64(ptr.Offset-4))
		value, err = decodeCOWRecordInput(ptr, shape, true, false, false, inputBuf[:readBytes:readBytes], readErr, nil, rawScratch, decode, f.cipher)
		verifiedInput = inputBuf[:readBytes]
	}
	if err != nil {
		return nil, err
	}
	f.cacheDecodedCOWGroupedFrame(ptr, shape, verifiedInput, rawScratch)
	return value, nil
}

func (f *File) readCOWRecordValue(ptr page.ValuePtr, shape COWRecordShape, payloadScratch, rawScratch []byte, decode COWDecodeFunc, leaf bool) ([]byte, error) {
	if !cowRecordScratchFits(ptr, shape, payloadScratch, rawScratch, leaf) {
		return nil, ErrCOWReadCapacity
	}
	if f == nil || f.ID != ptr.FileID {
		return nil, ErrCOWReadUnsupported
	}
	if err := f.cowCheckReadSource(ptr, shape.limits, leaf); err != nil {
		return nil, err
	}
	if input := f.cowMappedRecordRange(ptr, shape.limits, shape.RecordBytes); input != nil {
		f.recordMmapReadHit(ptr.Offset)
		return decodeCOWRecordInput(ptr, shape, true, leaf, false, input, nil, payloadScratch, rawScratch, decode, f.cipher)
	}
	f.mmapReadFallbackReadAt.Add(1)
	if f.File == nil && f.remote != nil {
		return readCOWRecordAtRemote(f.remote, ptr, shape, true, leaf, payloadScratch, rawScratch, decode, f.cipher)
	}
	return readCOWRecordAtCipher(f.File, ptr, shape, true, leaf, payloadScratch, rawScratch, decode, f.cipher)
}

func inspectCOWRecordRemote(r *remoteSegmentSource, ptr page.ValuePtr, limits COWReadLimits, leaf bool) (COWRecordShape, error) {
	if r == nil || r.reader == nil {
		return COWRecordShape{}, ErrCOWReadUnsupported
	}
	var metadata [HeaderSize + cowMaxPrefix]byte
	available, readErr := r.ReadAt(metadata[:], int64(ptr.Offset-4))
	if readErr != nil && readErr != io.EOF {
		return COWRecordShape{}, readErr
	}
	return inspectCOWMetadataCoreRemote(r, ptr, limits, metadata[:available], leaf, true)
}

func inspectCOWMetadataCoreRemote(r *remoteSegmentSource, ptr page.ValuePtr, limits COWReadLimits, metadata []byte, leaf, computeDigest bool) (COWRecordShape, error) {
	if r == nil || r.reader == nil {
		return COWRecordShape{}, ErrCOWReadUnsupported
	}
	available := len(metadata)
	if available < HeaderSize {
		return COWRecordShape{}, io.EOF
	}
	header := metadata[:HeaderSize]
	n, err := cowCheckReadHeader(ptr, header, limits)
	if err != nil {
		return COWRecordShape{}, err
	}
	p := 0
	if header[5]&recordFlagGrouped != 0 {
		if n < FrameHeaderSize {
			return COWRecordShape{}, ErrCorrupt
		}
		if available < HeaderSize+FrameHeaderSize {
			return COWRecordShape{}, io.EOF
		}
		k := int(metadata[HeaderSize+2])
		if k == 0 {
			return COWRecordShape{}, ErrCorrupt
		}
		p = FrameHeaderSize + k*8 + (k+1)*4
		if uint64(p) > uint64(n) {
			return COWRecordShape{}, ErrCorrupt
		}
		if available < HeaderSize+p {
			return COWRecordShape{}, io.EOF
		}
	}
	var s COWRecordShape
	if computeDigest {
		s, err = cowShape(header, metadata[HeaderSize:HeaderSize+p], metadata[:HeaderSize+p], n, ptr, limits)
	} else {
		s, err = cowShapeCore(header, metadata[HeaderSize:HeaderSize+p], n, ptr, limits)
	}
	if err != nil {
		return COWRecordShape{}, err
	}
	if !s.Compressed && !s.Encrypted {
		var valuePrefix [compactLeafPagePayloadHeaderSize]byte
		v := min(uint64(len(valuePrefix)), s.ValueBytes)
		start := uint64(HeaderSize) + uint64(s.prefix) + uint64(s.valueStart)
		if start+v <= uint64(available) {
			copy(valuePrefix[:int(v)], metadata[start:start+v])
		} else {
			if _, err := r.ReadAt(valuePrefix[:int(v)], int64(ptr.Offset-4)+int64(start)); err != nil {
				return COWRecordShape{}, err
			}
		}
		if templ.IsEncodedPayload(valuePrefix[:int(v)]) || (!leaf && HasCompactLeafLogPayload(valuePrefix[:int(v)])) {
			return COWRecordShape{}, ErrCOWReadUnsupported
		}
		if leaf {
			if HasCompactLeafLogPayload(valuePrefix[:int(v)]) {
				prefixLen := uint64(binary.LittleEndian.Uint16(valuePrefix[len(compactLeafPagePayloadMagic):]))
				suffixLen := uint64(binary.LittleEndian.Uint16(valuePrefix[len(compactLeafPagePayloadMagic)+2:]))
				compactLen := uint64(compactLeafPagePayloadHeaderSize) + prefixLen + suffixLen
				if prefixLen < page.PageHeaderSize || prefixLen+suffixLen > page.PageSize || compactLen > page.PageSize || compactLen != s.ValueBytes {
					return COWRecordShape{}, ErrCorrupt
				}
			} else if s.ValueBytes != page.PageSize {
				return COWRecordShape{}, ErrCorrupt
			}
		}
	}
	s.leaf = leaf
	return s, nil
}

func readCOWRecordAtRemote(r *remoteSegmentSource, ptr page.ValuePtr, shape COWRecordShape, verifyCRC, leaf bool, payloadScratch, rawScratch []byte, decode COWDecodeFunc, fc *crypto.FrameCipher) ([]byte, error) {
	input := payloadScratch[:int(shape.RecordBytes):int(shape.RecordBytes)]
	readBytes, readErr := r.ReadAt(input, int64(ptr.Offset-4))
	return decodeCOWRecordInput(ptr, shape, verifyCRC, leaf, false, input[:readBytes:readBytes], readErr, nil, rawScratch, decode, fc)
}

func cowLeafPageFits(shape COWRecordShape, pageDst []byte) bool {
	return cap(pageDst) >= page.PageSize && shape.ValueBytes <= page.PageSize && shape.RawBytes <= MaxFrameK*page.PageSize && shape.RecordBytes <= 2<<20
}

func materializeCOWLeafPage(value, pageDst []byte) ([]byte, error) {
	out, _, compact, err := decodeCompactLeafLogPayloadTo(value, pageDst[:page.PageSize:page.PageSize])
	if err != nil {
		return nil, err
	}
	if !compact {
		if len(value) != page.PageSize {
			return nil, ErrCorrupt
		}
		out = pageDst[:page.PageSize:page.PageSize]
		copy(out, value)
	}
	if len(out) != page.PageSize || unsafe.SliceData(out) != unsafe.SliceData(pageDst) {
		return nil, ErrCorrupt
	}
	return out, nil
}

// AppendCOWRecord appends one fully revalidated, verified and decoded value to
// caller-owned dst. It retains neither dst nor a decoder alias. Input/raw
// scratch must be disjoint from dst. Scratch and the exact file must remain
// admitted, exclusively owned and pinned
// until this synchronous copy completes, as for ReadCOWRecord. Unlike a borrowed
// read, no separately admitted value-output scratch is needed.
func AppendCOWRecord(f *os.File, ptr page.ValuePtr, shape COWRecordShape, verifyCRC bool, payloadScratch, rawScratch, dst []byte, decode COWDecodeFunc) ([]byte, error) {
	value, err := readCOWRecordValue(f, ptr, shape, verifyCRC, payloadScratch, rawScratch, decode, false)
	if err != nil {
		return dst, err
	}
	return append(dst, value...), nil
}

func readCOWRecord(f *os.File, ptr page.ValuePtr, shape COWRecordShape, verifyCRC bool, payloadScratch, rawScratch, outputScratch []byte, decode COWDecodeFunc, leaf bool) ([]byte, error) {
	if uint64(cap(outputScratch)) < shape.ValueBytes {
		return nil, ErrCOWReadCapacity
	}
	value, err := readCOWRecordValue(f, ptr, shape, verifyCRC, payloadScratch, rawScratch, decode, leaf)
	if err != nil {
		return nil, err
	}
	out := outputScratch[:int(shape.ValueBytes):int(shape.ValueBytes)]
	copy(out, value)
	return out, nil
}

// The selected bytes borrow only this synchronous reader's admitted input/raw
// owner. Wrappers must finish copying before releasing that owner's mutex; this
// private helper never publishes an alias to an API caller.
func readCOWRecordValue(f *os.File, ptr page.ValuePtr, shape COWRecordShape, verifyCRC bool, payloadScratch, rawScratch []byte, decode COWDecodeFunc, leaf bool) ([]byte, error) {
	if !cowRecordScratchFits(ptr, shape, payloadScratch, rawScratch, leaf) {
		return nil, ErrCOWReadCapacity
	}
	if err := cowCheckReadSource(f, ptr, shape.limits, leaf); err != nil {
		return nil, err
	}
	return readCOWRecordAt(f, ptr, shape, verifyCRC, leaf, payloadScratch, rawScratch, decode)
}

func cowRecordScratchFits(ptr page.ValuePtr, shape COWRecordShape, payloadScratch, rawScratch []byte, leaf bool) bool {
	return shape.valid && shape.leaf == leaf && shape.ptr == ptr && shape.RecordBytes >= HeaderSize &&
		uint64(cap(payloadScratch)) >= shape.RecordBytes &&
		(!shape.Compressed || uint64(cap(rawScratch)) >= shape.RawBytes)
}

func readCOWRecordAt(f *os.File, ptr page.ValuePtr, shape COWRecordShape, verifyCRC, leaf bool, payloadScratch, rawScratch []byte, decode COWDecodeFunc) ([]byte, error) {
	return readCOWRecordAtCipher(f, ptr, shape, verifyCRC, leaf, payloadScratch, rawScratch, decode, nil)
}

func readCOWRecordAtCipher(f *os.File, ptr page.ValuePtr, shape COWRecordShape, verifyCRC, leaf bool, payloadScratch, rawScratch []byte, decode COWDecodeFunc, fc *crypto.FrameCipher) ([]byte, error) {
	input := payloadScratch[:int(shape.RecordBytes):int(shape.RecordBytes)]
	readBytes, readErr := f.ReadAt(input, int64(ptr.Offset-4))
	return decodeCOWRecordInput(ptr, shape, verifyCRC, leaf, false, input[:readBytes:readBytes], readErr, nil, rawScratch, decode, fc)
}

func decodeCOWRecordInput(ptr page.ValuePtr, shape COWRecordShape, verifyCRC, leaf, skipMetadataDigest bool, input []byte, readErr error, decoderInput, rawScratch []byte, decode COWDecodeFunc, fc *crypto.FrameCipher) ([]byte, error) {
	// Input already owns the entire admitted record. Preserve the old header
	// validation precedence even if a single read encounters a truncated body:
	// a short header returns its I/O error, while a complete invalid header
	// wins over the body's I/O error.
	if len(input) < HeaderSize {
		return nil, readErr
	}
	header := input[:HeaderSize:HeaderSize]
	n, err := cowCheckReadHeader(ptr, header, shape.limits)
	if err != nil {
		return nil, err
	}
	if uint64(n)+HeaderSize != shape.RecordBytes {
		return nil, ErrCorrupt
	}
	if readErr != nil {
		return nil, readErr
	}
	payload := input[HeaderSize:]
	p := 0
	if header[5]&recordFlagGrouped != 0 {
		if len(payload) < FrameHeaderSize {
			return nil, ErrCorrupt
		}
		p = FrameHeaderSize + int(payload[2])*8 + (int(payload[2])+1)*4
		if p > len(payload) {
			return nil, ErrCorrupt
		}
	}
	var actual COWRecordShape
	if skipMetadataDigest {
		actual, err = cowShapeCore(header, payload[:p], n, ptr, shape.limits)
	} else {
		actual, err = cowShape(header, payload[:p], input[:HeaderSize+p], n, ptr, shape.limits)
	}
	if err != nil {
		return nil, err
	}
	actual.leaf = leaf
	if actual != shape {
		return nil, ErrCorrupt
	}
	if verifyCRC && crc.Checksum(input[4:]) != binary.LittleEndian.Uint32(header[:4]) {
		return nil, ErrCorrupt
	}
	raw := payload[p:]
	var decScratch []byte
	if shape.Encrypted {
		if fc == nil {
			return nil, crypto.ErrMissingKeyRing
		}
		var aadBuf [16]byte
		aad := crypto.AppendValueLogAAD(aadBuf[:0], ptr.FileID, ptr.Offset-4)
		if !shape.Compressed {
			var openDst []byte
			if uint64(cap(rawScratch)) >= shape.RawBytes {
				openDst = rawScratch[:0:int(shape.RawBytes)]
			}
			plain, openErr := fc.OpenFrame(openDst, raw, aad)
			if openErr != nil {
				return nil, openErr
			}
			if uint64(len(plain)) != shape.RawBytes {
				return nil, ErrCorrupt
			}
			raw = plain
		} else {
			decScratch = fc.GetScratch(len(raw))
			plain, openErr := fc.OpenFrame(decScratch[:0], raw, aad)
			if openErr != nil {
				fc.PutScratch(decScratch)
				return nil, openErr
			}
			decScratch = plain
			raw = plain
		}
	}
	if shape.Compressed {
		if decode == nil {
			if decScratch != nil {
				fc.PutScratch(decScratch)
			}
			return nil, ErrMissingDict
		}
		if decoderInput != nil && !shape.Encrypted {
			staged := decoderInput[:len(raw):len(raw)]
			copy(staged, raw)
			raw = staged
		}
		dst := rawScratch[:int(shape.RawBytes):int(shape.RawBytes)]
		frame := shape.frame
		frame.Flags &^= FrameFlagEncrypted
		raw, err = decode(frame, raw, dst)
		if decScratch != nil {
			fc.PutScratch(decScratch)
		}
		if err != nil {
			return nil, err
		}
		if uint64(len(raw)) != shape.RawBytes || (len(raw) > 0 && unsafe.SliceData(raw) != unsafe.SliceData(dst)) {
			return nil, ErrCorrupt
		}
	}
	value := raw[int(shape.valueStart):int(uint64(shape.valueStart)+shape.ValueBytes)]
	if templ.IsEncodedPayload(value) || (!leaf && HasCompactLeafLogPayload(value)) {
		return nil, ErrCOWReadUnsupported
	}
	return value, nil
}

// COWDecoderAllocationSizes reports separately rounded raw retained capacities
// BEFORE constructor allocation. Original definition bytes belong to the
// caller's existing read owner; DefinitionCopy accounts for zstd's parse copy.
// This intentionally loose envelope is pinned to snissn/compress 87fb149e4721,
// 64-bit Go, nil reader, concurrency=1 and stateless DecodeAll only. It covers
// retained owner storage, not process RSS or transient GC allocation peaks.
type COWDecoderAllocationSizes struct {
	OwnerWrapper, DefinitionCopy, RawBacking, InputBacking, SequenceBacking uint64
	FixedAllocationBytes                                                    uint64
	FixedAllocationCount                                                    int
}

// COWZSTDWindowCap returns the tight Zstd decoder max-window allowance for a
// bounded COW frame with decoded capacity rawCap.
//
// Single-segment Zstd frames advertise window = max(rawLen, 1024). Non-single-
// segment frames emitted by valuelog's streaming and <=1024B encoders (whose
// encoder window ceiling is 1 MiB) advertise
// window = min(1 MiB, max(1<<bits.Len64(rawLen), 1024)), reaching 2*rawLen at
// powers of two (e.g. 2048 at 1024B, 32 KiB at 16 KiB, 256 KiB at 128 KiB).
// This bound is monotone in rawCap so cached decoders sized for cap(raw) cover
// every frame with RawBytes <= cap(raw).
func COWZSTDWindowCap(rawCap uint64) uint64 {
	const (
		minWindow     = 2048
		encoderMaxWin = 1 << 20
	)
	if rawCap >= encoderMaxWin {
		return rawCap
	}
	win := uint64(1) << bits.Len64(rawCap)
	if win > encoderMaxWin {
		win = encoderMaxWin
	}
	return max(rawCap, win, minWindow)
}

func COWDecoderRetentionSizes(definitionBytes, rawCap, inputCap, windowCap uint64) (COWDecoderAllocationSizes, error) {
	if unsafe.Sizeof(uintptr(0)) != 8 || definitionBytes > math.MaxInt32 || rawCap == 0 || rawCap > math.MaxUint32 || inputCap == 0 || inputCap > math.MaxUint32 || windowCap < 1024 || windowCap > math.MaxUint32 {
		return COWDecoderAllocationSizes{}, ErrCOWReadCapacity
	}
	// Block/literal buffers <=128KiB+17; Huff tables <=2048 uint16;
	// dictionary/frame FSE tables have fixed arrays. Include the 24-byte
	// max-sequence array even though synchronous DecodeAll avoids that branch.
	// Generic synchronous sequence decoding may grow output by one <=128KiB
	// block before a later size/error check. Include Go 1.26 slice growth and
	// rounding in the retained replacement backing's conservative envelope.
	return COWDecoderAllocationSizes{OwnerWrapper: uint64(unsafe.Sizeof(COWDecoder{})), DefinitionCopy: definitionBytes, RawBacking: 2*max(rawCap, windowCap) + 512<<10, InputBacking: inputCap,
		SequenceBacking: 24 * (0x7f00 + 0xffff), FixedAllocationBytes: 256 << 10, FixedAllocationCount: 64}, nil
}

// COWDecoder owns parsed dictionary and decode workspace; it never consults
// gomap's global dict/no-dict codec caches. Existing library Huff/FSE pools own
// ephemeral scratch after return; the envelope covers scratch while this
// decoder prolongs references. The reservation lasts through final Close.
type COWDecoder struct {
	mu                           sync.Mutex
	decoder                      *zstd.Decoder
	blockCodec                   BlockCodec
	blockOnly, closed            bool
	producerID, rawCap, inputCap uint64
}

// COWBlockDecoderRetentionSizes describes allocation-free Snappy/LZ4/MinLZ
// decode into caller-owned scratch. These codecs retain no dictionary or zstd state.
func COWBlockDecoderRetentionSizes(codec BlockCodec, rawCap, inputCap uint64) (COWDecoderAllocationSizes, error) {
	if (codec != BlockCodecSnappy && codec != BlockCodecLZ4 && codec != BlockCodecMinLZ) || rawCap == 0 || rawCap > math.MaxUint32 || inputCap == 0 || inputCap > math.MaxUint32 {
		return COWDecoderAllocationSizes{}, ErrCOWReadCapacity
	}
	return COWDecoderAllocationSizes{OwnerWrapper: uint64(unsafe.Sizeof(COWDecoder{})), RawBacking: rawCap, InputBacking: inputCap}, nil
}

// NewCOWBlockDecoder owns only finite native block scratch. The actual encoded
// codec must match on every Decode; dictionary/zstd records cannot use it.
func NewCOWBlockDecoder(codec BlockCodec, rawCap, inputCap uint64, admit func(COWDecoderAllocationSizes) error) (*COWDecoder, error) {
	sizes, err := COWBlockDecoderRetentionSizes(codec, rawCap, inputCap)
	if err != nil {
		return nil, err
	}
	if admit == nil {
		return nil, ErrCOWReadCapacity
	}
	if err := admit(sizes); err != nil {
		return nil, err
	}
	return &COWDecoder{blockOnly: true, blockCodec: codec, rawCap: rawCap, inputCap: inputCap}, nil
}

// NewCOWDecoder validates exact owned-definition provenance before admission.
// No-dictionary owners use producerID=0 and an empty definition. Admission is
// mandatory and must reserve every reported constituent before returning nil.
// inputCap bounds the full backing allocation containing payload, including any
// enclosing record header. InputBacking and RawBacking reserve caller storage
// this decoder can prolong after a read's other owners drop their references.
func NewCOWDecoder(producerID uint64, definition []byte, rawCap, inputCap, windowCap uint64, admit func(COWDecoderAllocationSizes) error) (*COWDecoder, error) {
	if producerID != 0 {
		if len(definition) == 0 {
			return nil, ErrMissingDict
		}
		digest := sha256.Sum256(definition)
		if binary.BigEndian.Uint64(digest[:8]) != producerID {
			return nil, ErrCorrupt
		}
	} else if len(definition) != 0 {
		return nil, ErrCorrupt
	}
	sizes, err := COWDecoderRetentionSizes(uint64(len(definition)), rawCap, inputCap, windowCap)
	if err != nil {
		return nil, err
	}
	if admit == nil {
		return nil, ErrCOWReadCapacity
	}
	if err := admit(sizes); err != nil {
		return nil, err
	}
	var dec *zstd.Decoder
	if producerID == 0 {
		dec, err = zstd.NewReader(nil, zstd.WithDecoderConcurrency(1), zstd.WithDecoderLowmem(true), zstd.WithDecodeAllCapLimit(true), zstd.WithDecoderMaxMemory(max(rawCap, windowCap, 1024)), zstd.WithDecoderMaxWindow(windowCap))
	} else {
		dec, err = zstd.NewReader(nil, zstd.WithDecoderDicts(definition), zstd.WithDecoderConcurrency(1), zstd.WithDecoderLowmem(true), zstd.WithDecodeAllCapLimit(true), zstd.WithDecoderMaxMemory(max(rawCap, windowCap, 1024)), zstd.WithDecoderMaxWindow(windowCap))
	}
	if err != nil {
		return nil, err
	}
	return &COWDecoder{decoder: dec, producerID: producerID, rawCap: rawCap, inputCap: inputCap}, nil
}

// Decode checks the producer ID before selecting any codec. dst's length is
// the exact admitted raw length, and its capacity is clipped to that length.
// The caller must ensure the full backing allocations containing payload and
// dst fit inputCap and rawCap, respectively, and stay admitted through this
// decoder's last reference. Close must follow the caller's reader/lifecycle drain.
func (d *COWDecoder) Decode(frame FrameHeader, payload, dst []byte) ([]byte, error) {
	if d == nil {
		return nil, ErrCOWDecoderClosed
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed || d.decoder == nil && !d.blockOnly {
		return nil, ErrCOWDecoderClosed
	}
	if frame.DictID != d.producerID {
		return nil, ErrMissingDict
	}
	if uint64(len(payload)) > d.inputCap {
		return nil, ErrCOWReadCapacity
	}
	if frame.Version != FrameVersion || frame.Flags&FrameFlagCompressed == 0 || frame.Flags&^frameFlagEncoded != 0 || frame.K == 0 || uint64(len(dst)) > d.rawCap {
		return nil, ErrCorrupt
	}
	if frame.DictID != 0 && frame.Reserved != 0 {
		return nil, ErrCorrupt
	}
	if d.blockOnly && (frame.DictID != 0 || BlockCodec(frame.Reserved) != d.blockCodec) {
		return nil, ErrCorrupt
	}
	need := len(dst)
	fastCap := need
	if cap(dst) >= need+zstdDecodeFastSlack {
		fastCap = need + zstdDecodeFastSlack
	}
	dstFast := dst[:0:fastCap]
	dst = dst[:need:need]
	var out []byte
	var err error
	switch BlockCodec(frame.Reserved) {
	case BlockCodecNone, BlockCodecZSTD:
		out, err = d.decoder.DecodeAll(payload, dstFast)
		if err == nil && len(out) == need {
			out = out[:need:need]
		}
	case BlockCodecZSTDByteSplit4:
		out, err = decodeByteSplit4PayloadWithDecoder(d.decoder, payload, uint32(need), dst)
	case BlockCodecSnappy:
		var n int
		n, err = s2.DecodedLen(payload)
		if err == nil && n != need {
			return nil, ErrCorrupt
		}
		if err == nil {
			out, err = s2.Decode(dst, payload)
		}
	case BlockCodecLZ4:
		var n int
		n, err = lz4.UncompressBlock(payload, dst)
		if err == nil {
			out = dst[:n]
		}
	case BlockCodecMinLZ:
		var isMLZ bool
		var n int
		isMLZ, n, err = minlz.IsMinLZ(payload)
		if err != nil || !isMLZ || n != need {
			return nil, ErrCorrupt
		}
		out, err = minlz.Decode(dst, payload)
		if err != nil {
			return nil, ErrCorrupt
		}
	default:
		return nil, ErrCOWReadUnsupported
	}
	if err != nil {
		return nil, err
	}
	if len(out) != need || (need > 0 && unsafe.SliceData(out) != unsafe.SliceData(dst)) {
		return nil, ErrCorrupt
	}
	return out, nil
}

// Close waits for an active Decode and clears this owner's references. The
// caller must prevent new readers and drain queued reads before calling Close,
// then release its reservation after the final owner reference disappears.
func (d *COWDecoder) Close() {
	if d == nil {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.decoder != nil {
		d.decoder.Close()
		d.decoder = nil
	}
	d.closed = true
	d.producerID, d.rawCap, d.inputCap = 0, 0, 0
}
