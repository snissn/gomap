package readonly

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/bits"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	"github.com/minio/minlz"
	"github.com/pierrec/lz4/v4"
	"github.com/snissn/compress/s2"
	"github.com/snissn/compress/zstd"
	"github.com/snissn/gomap/TreeDB/internal/crc"
	"github.com/snissn/gomap/TreeDB/internal/limits"
	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/page"
)

const (
	vlogVersion          = 1
	vlogHeaderSize       = 4 + 1 + 1 + 2 + 8 + 4
	vlogHeaderWithoutCRC = vlogHeaderSize - 4
	recordFlagGrouped    = byte(1 << 0)

	frameVersion        = 1
	frameHeaderSize     = 12
	maxFrameK           = 255
	frameFlagCompressed = byte(1 << 0)

	blockCodecSnappy         = uint8(1)
	blockCodecLZ4            = uint8(2)
	blockCodecZSTD           = uint8(3)
	blockCodecZSTDByteSplit4 = uint8(4)
	blockCodecMinLZ          = uint8(5)

	byteSplit4FlagRot1     = byte(1 << 4)
	byteSplit4ReservedMask = byte(0xE0)

	laneBits              = 8
	seqBits               = 31 - laneBits
	maxLaneID             = (1 << laneBits) - 1
	maxSegmentSeq         = (1 << seqBits) - 1
	reservedLeafLogLaneID = maxLaneID

	compactLeafPayloadHeaderSize = 8 + 4
)

var (
	compactLeafPayloadMagic = [8]byte{0x8a, 'L', 'F', 'P', 'G', 0x01, 0x91, 0x3c}

	ErrCorrupt        = errors.New("readonly: corrupt value-log record")
	ErrRecordTooLarge = errors.New("readonly: value-log record too large")
	ErrSegmentMissing = errors.New("readonly: value-log segment not found")
	ErrMissingDict    = errors.New("readonly: missing compression dictionary")
)

// ParseSegmentFileID parses a value-log or leaf-log filename (or relative/full
// path ending in "value-l<lane>-<seq>.log") into its canonical FileID.
func ParseSegmentFileID(pathOrName string) (uint32, bool) {
	base := filepath.Base(strings.TrimSpace(pathOrName))
	if !strings.HasPrefix(base, "value-l") || !strings.HasSuffix(base, ".log") {
		return 0, false
	}
	body := strings.TrimSuffix(strings.TrimPrefix(base, "value-l"), ".log")
	dash := strings.IndexByte(body, '-')
	if dash <= 0 || dash >= len(body)-1 {
		return 0, false
	}
	lane64, err := strconv.ParseUint(body[:dash], 10, 32)
	if err != nil || lane64 > maxLaneID {
		return 0, false
	}
	seq64, err := strconv.ParseUint(body[dash+1:], 10, 32)
	if err != nil || seq64 == 0 || seq64 > maxSegmentSeq {
		return 0, false
	}
	segID := (uint32(lane64) << seqBits) | uint32(seq64)
	return page.ValueLogFileID(segID), true
}

func decodeFileID(fileID uint32) (lane uint32, seq uint32) {
	seg := page.ValueLogSegmentID(fileID)
	return seg >> seqBits, seg & maxSegmentSeq
}

type remoteReaderAt struct {
	r io.ReaderAt
}

func (rr remoteReaderAt) ReadAt(p []byte, off int64) (int, error) {
	n, err := rr.r.ReadAt(p, off)
	if err == io.EOF && n == len(p) {
		return n, nil
	}
	return n, err
}

const (
	defaultFrameCacheMaxBytes       = 4 << 20 // 4 MiB store-wide decoded grouped-frame budget
	cachedGroupedFrameOverheadBytes = (maxFrameK+1)*4 + 128
)

type frameCacheKey struct {
	fileID uint32
	start  int64
}

type cachedGroupedFrame struct {
	verified bool
	k        int
	charged  int
	offsets  [maxFrameK + 1]uint32
	raw      []byte
}

type vlogSegment struct {
	fileID           uint32
	path             string
	size             int64
	reader           io.ReaderAt
	closer           io.Closer
	allowCompactLeaf bool
}

type vlogStore struct {
	verifyChecksums bool
	dictLookup      func(dictID uint64) ([]byte, error)

	mu       sync.RWMutex
	closed   bool
	segments map[uint32]*vlogSegment

	cacheMu       sync.Mutex
	cacheMaxBytes int
	cacheBytes    int
	cacheEntries  map[frameCacheKey]*cachedGroupedFrame
	cacheOrder    []frameCacheKey

	zstdDecPool sync.Pool

	dictMu       sync.RWMutex
	dictDecoders map[uint64]*sync.Pool
}

func newVLogStore(verifyChecksums bool) *vlogStore {
	return &vlogStore{
		verifyChecksums: verifyChecksums,
		segments:        make(map[uint32]*vlogSegment),
		cacheMaxBytes:   defaultFrameCacheMaxBytes,
		cacheEntries:    make(map[frameCacheKey]*cachedGroupedFrame),
		dictDecoders:    make(map[uint64]*sync.Pool),
	}
}

func (s *vlogStore) setDictLookup(fn func(dictID uint64) ([]byte, error)) {
	s.dictLookup = fn
}

func (s *vlogStore) scanLocalDir(dir string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		fileID, ok := ParseSegmentFileID(entry.Name())
		if !ok {
			continue
		}
		fullPath := filepath.Join(dir, entry.Name())
		f, err := os.Open(fullPath)
		if err != nil {
			return err
		}
		info, err := f.Stat()
		if err != nil {
			_ = f.Close()
			return err
		}
		lane, _ := decodeFileID(fileID)
		seg := &vlogSegment{
			fileID:           fileID,
			path:             fullPath,
			size:             info.Size(),
			reader:           f,
			closer:           f,
			allowCompactLeaf: allowsCompactLeafPayload(lane, fullPath),
		}
		if err := s.registerSegment(seg); err != nil {
			_ = f.Close()
			return err
		}
	}
	return nil
}

func (s *vlogStore) registerRemote(seg RemoteSegment) error {
	fileID := seg.FileID
	if fileID == 0 {
		parsed, ok := ParseSegmentFileID(seg.Path)
		if !ok {
			return fmt.Errorf("readonly: invalid remote segment path %q", seg.Path)
		}
		fileID = parsed
	}
	if seg.Reader == nil {
		return fmt.Errorf("readonly: remote segment %d (%q) has nil Reader", fileID, seg.Path)
	}
	if seg.Size < 0 {
		return fmt.Errorf("readonly: remote segment %d (%q) has negative size %d", fileID, seg.Path, seg.Size)
	}
	lane, _ := decodeFileID(fileID)
	return s.registerSegment(&vlogSegment{
		fileID:           fileID,
		path:             seg.Path,
		size:             seg.Size,
		reader:           remoteReaderAt{r: seg.Reader},
		closer:           seg.Closer,
		allowCompactLeaf: allowsCompactLeafPayload(lane, seg.Path),
	})
}

func allowsCompactLeafPayload(lane uint32, segPath string) bool {
	if lane != reservedLeafLogLaneID {
		return false
	}
	parent := filepath.Base(filepath.Dir(filepath.FromSlash(segPath)))
	return parent == "leaf_vlog"
}

func (s *vlogStore) hasSegmentWithMinSize(fileID uint32, minBytes uint64) bool {
	s.mu.RLock()
	seg, ok := s.segments[fileID]
	s.mu.RUnlock()
	if !ok || seg == nil {
		return false
	}
	if seg.size < 0 {
		return false
	}
	return uint64(seg.size) >= minBytes
}

func (s *vlogStore) registerSegment(seg *vlogSegment) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	if _, exists := s.segments[seg.fileID]; exists {
		return fmt.Errorf("readonly: duplicate value-log segment fileID %d (%q)", seg.fileID, seg.path)
	}
	s.segments[seg.fileID] = seg
	return nil
}

func (s *vlogStore) close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	segs := make([]*vlogSegment, 0, len(s.segments))
	for _, seg := range s.segments {
		segs = append(segs, seg)
	}
	s.segments = nil
	s.mu.Unlock()

	s.cacheMu.Lock()
	s.cacheEntries = nil
	s.cacheOrder = nil
	s.cacheBytes = 0
	s.cacheMu.Unlock()

	var errs []error
	for _, seg := range segs {
		if seg.closer != nil {
			if err := seg.closer.Close(); err != nil {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}

func (s *vlogStore) ReadChecksumEnabled() bool {
	return s.verifyChecksums
}

func (s *vlogStore) Read(ptr page.ValuePtr) ([]byte, error) {
	val, _, err := s.readTo(ptr, nil, true)
	return val, err
}

func (s *vlogStore) ReadUnsafe(ptr page.ValuePtr) ([]byte, error) {
	val, _, err := s.readTo(ptr, nil, true)
	return val, err
}

func (s *vlogStore) ReadUnsafeTo(ptr page.ValuePtr, dst []byte) ([]byte, bool, error) {
	return s.readTo(ptr, dst, false)
}

func (s *vlogStore) ReadUnsafeAppend(ptr page.ValuePtr, dst []byte) ([]byte, error) {
	val, _, err := s.readTo(ptr, nil, false)
	if err != nil {
		return nil, err
	}
	return append(dst, val...), nil
}

func (s *vlogStore) getSegment(fileID uint32) (*vlogSegment, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, ErrClosed
	}
	seg, ok := s.segments[fileID]
	if !ok || seg == nil {
		return nil, fmt.Errorf("%w: fileID=%d", ErrSegmentMissing, fileID)
	}
	return seg, nil
}

func (s *vlogStore) readTo(ptr page.ValuePtr, dst []byte, forceCopy bool) ([]byte, bool, error) {
	if ptr.Offset < 4 {
		return nil, false, ErrCorrupt
	}
	seg, err := s.getSegment(ptr.FileID)
	if err != nil {
		return nil, false, err
	}
	start := int64(ptr.Offset - 4)

	if page.ValuePtrIsGrouped(ptr) {
		subIndex := int(page.ValuePtrSubIndex(ptr))
		if out, usedDst, hit := s.readFromCache(seg, start, subIndex, dst, forceCopy); hit {
			return out, usedDst, nil
		}
	}

	var hdr [vlogHeaderSize]byte
	if _, err := seg.reader.ReadAt(hdr[:], start); err != nil {
		return nil, false, err
	}
	if hdr[4] != vlogVersion {
		return nil, false, ErrCorrupt
	}
	flags := hdr[5]
	if flags&^recordFlagGrouped != 0 {
		return nil, false, ErrCorrupt
	}
	valueLen := binary.LittleEndian.Uint32(hdr[16:20])
	if limits.MaxRecordSize > 0 && int64(vlogHeaderSize)+int64(valueLen) > limits.MaxRecordSize {
		return nil, false, ErrRecordTooLarge
	}
	expectedLen := uint32(vlogHeaderWithoutCRC) + valueLen
	if !page.ValuePtrRecordLengthHintMatches(ptr, expectedLen) {
		return nil, false, ErrCorrupt
	}

	payload := make([]byte, valueLen)
	if valueLen > 0 {
		if _, err := seg.reader.ReadAt(payload, start+vlogHeaderSize); err != nil {
			return nil, false, err
		}
	}
	if s.verifyChecksums {
		wantCRC := binary.LittleEndian.Uint32(hdr[0:4])
		if crc.ChecksumParts(hdr[4:], payload) != wantCRC {
			return nil, false, ErrCorrupt
		}
	}

	if flags&recordFlagGrouped == 0 {
		if binary.LittleEndian.Uint64(hdr[8:16]) == 0 {
			return nil, false, ErrCorrupt
		}
		return finalizeValue(seg.allowCompactLeaf, payload, dst, forceCopy)
	}

	subIndex := int(page.ValuePtrSubIndex(ptr))
	raw, offsets, k, err := s.decodeGroupedBody(payload)
	if err != nil {
		return nil, false, err
	}
	if subIndex < 0 || subIndex >= k {
		return nil, false, ErrCorrupt
	}

	s.putCachedFrame(seg.fileID, start, s.verifyChecksums, k, offsets, raw)

	val := raw[offsets[subIndex]:offsets[subIndex+1]]
	return finalizeValue(seg.allowCompactLeaf, val, dst, true)
}

func (s *vlogStore) putCachedFrame(fileID uint32, start int64, verified bool, k int, offsets [maxFrameK + 1]uint32, raw []byte) {
	charge := cap(raw) + cachedGroupedFrameOverheadBytes
	s.cacheMu.Lock()
	defer s.cacheMu.Unlock()
	if s.cacheEntries == nil || s.cacheMaxBytes <= 0 || charge > s.cacheMaxBytes {
		return
	}
	key := frameCacheKey{fileID: fileID, start: start}
	if prev, ok := s.cacheEntries[key]; ok {
		s.cacheBytes -= prev.charged
		prev.verified = verified
		prev.k = k
		prev.charged = charge
		prev.offsets = offsets
		prev.raw = raw
		s.cacheBytes += charge
		s.evictCacheLocked(key)
		return
	}
	for s.cacheBytes+charge > s.cacheMaxBytes && len(s.cacheOrder) > 0 {
		evictKey := s.cacheOrder[0]
		s.cacheOrder[0] = frameCacheKey{}
		s.cacheOrder = s.cacheOrder[1:]
		if evicted, exists := s.cacheEntries[evictKey]; exists {
			s.cacheBytes -= evicted.charged
			delete(s.cacheEntries, evictKey)
		}
	}
	if len(s.cacheOrder) == 0 && cap(s.cacheOrder) > 64 {
		s.cacheOrder = nil
	}
	if s.cacheBytes+charge > s.cacheMaxBytes {
		return
	}
	s.cacheEntries[key] = &cachedGroupedFrame{
		verified: verified,
		k:        k,
		charged:  charge,
		offsets:  offsets,
		raw:      raw,
	}
	s.cacheOrder = append(s.cacheOrder, key)
	s.cacheBytes += charge
}

func (s *vlogStore) evictCacheLocked(keep frameCacheKey) {
	for s.cacheBytes > s.cacheMaxBytes && len(s.cacheOrder) > 0 {
		evictKey := s.cacheOrder[0]
		s.cacheOrder[0] = frameCacheKey{}
		s.cacheOrder = s.cacheOrder[1:]
		if evictKey == keep {
			continue
		}
		if evicted, exists := s.cacheEntries[evictKey]; exists {
			s.cacheBytes -= evicted.charged
			delete(s.cacheEntries, evictKey)
		}
	}
	if len(s.cacheOrder) == 0 && cap(s.cacheOrder) > 64 {
		s.cacheOrder = nil
	}
}

func (s *vlogStore) readFromCache(seg *vlogSegment, start int64, subIndex int, dst []byte, forceCopy bool) ([]byte, bool, bool) {
	s.cacheMu.Lock()
	if s.cacheEntries == nil {
		s.cacheMu.Unlock()
		return nil, false, false
	}
	c, ok := s.cacheEntries[frameCacheKey{fileID: seg.fileID, start: start}]
	if !ok {
		s.cacheMu.Unlock()
		return nil, false, false
	}
	if s.verifyChecksums && !c.verified {
		s.cacheMu.Unlock()
		return nil, false, false
	}
	if subIndex < 0 || subIndex >= c.k {
		s.cacheMu.Unlock()
		return nil, false, false
	}
	val := c.raw[c.offsets[subIndex]:c.offsets[subIndex+1]]
	s.cacheMu.Unlock()
	out, usedDst, err := finalizeValue(seg.allowCompactLeaf, val, dst, true)
	if err != nil {
		return nil, false, false
	}
	return out, usedDst, true
}

func (s *vlogStore) decodeGroupedBody(body []byte) ([]byte, [maxFrameK + 1]uint32, int, error) {
	var offsets [maxFrameK + 1]uint32
	if len(body) < frameHeaderSize || body[0] != frameVersion {
		return nil, offsets, 0, ErrCorrupt
	}
	frameFlags := body[1]
	k := int(body[2])
	if k <= 0 || k > maxFrameK {
		return nil, offsets, 0, ErrCorrupt
	}
	codecID := body[3]
	dictID := binary.LittleEndian.Uint64(body[4:12])

	ridBytes := k * 8
	offsetBytes := (k + 1) * 4
	headerEnd := frameHeaderSize + ridBytes + offsetBytes
	if len(body) < headerEnd {
		return nil, offsets, 0, ErrCorrupt
	}

	off := frameHeaderSize
	for i := 0; i < k; i++ {
		if binary.LittleEndian.Uint64(body[off:off+8]) == 0 {
			return nil, offsets, 0, ErrCorrupt
		}
		off += 8
	}

	prev := uint32(0)
	for i := 0; i <= k; i++ {
		cur := binary.LittleEndian.Uint32(body[off : off+4])
		if cur < prev {
			return nil, offsets, 0, ErrCorrupt
		}
		offsets[i] = cur
		prev = cur
		off += 4
	}
	rawLen := offsets[k]
	if limits.MaxRecordSize > 0 && int64(rawLen) > limits.MaxRecordSize {
		return nil, offsets, 0, ErrRecordTooLarge
	}

	framePayload := body[headerEnd:]
	if len(framePayload) == 0 && rawLen != 0 {
		return nil, offsets, 0, ErrCorrupt
	}
	if frameFlags&frameFlagCompressed == 0 {
		if uint32(len(framePayload)) != rawLen {
			return nil, offsets, 0, ErrCorrupt
		}
		return framePayload, offsets, k, nil
	}

	raw, err := s.decompressFrame(codecID, dictID, framePayload, rawLen)
	if err != nil {
		return nil, offsets, 0, err
	}
	return raw, offsets, k, nil
}

func (s *vlogStore) decompressFrame(codecID uint8, dictID uint64, payload []byte, rawLen uint32) ([]byte, error) {
	if rawLen == 0 {
		if len(payload) != 0 {
			return nil, ErrCorrupt
		}
		return nil, nil
	}
	if dictID != 0 {
		pool, err := s.getDictDecoderPool(dictID)
		if err != nil {
			return nil, err
		}
		dec := pool.Get().(*zstd.Decoder)
		out, err := dec.DecodeAll(payload, make([]byte, 0, int(rawLen)))
		pool.Put(dec)
		if err != nil {
			return nil, err
		}
		if uint32(len(out)) != rawLen {
			return nil, ErrCorrupt
		}
		return out, nil
	}

	switch codecID {
	case blockCodecSnappy:
		decodedLen, err := s2.DecodedLen(payload)
		if err != nil {
			return nil, err
		}
		if decodedLen != int(rawLen) {
			return nil, ErrCorrupt
		}
		out, err := s2.Decode(make([]byte, int(rawLen)), payload)
		if err != nil {
			return nil, err
		}
		if uint32(len(out)) != rawLen {
			return nil, ErrCorrupt
		}
		return out, nil
	case blockCodecLZ4:
		out := make([]byte, int(rawLen))
		n, err := lz4.UncompressBlock(payload, out)
		if err != nil {
			return nil, err
		}
		if n != int(rawLen) {
			return nil, ErrCorrupt
		}
		return out[:n], nil
	case blockCodecZSTD:
		dec, err := s.getZstdDecoder()
		if err != nil {
			return nil, err
		}
		out, err := dec.DecodeAll(payload, make([]byte, 0, int(rawLen)))
		s.zstdDecPool.Put(dec)
		if err != nil {
			return nil, err
		}
		if uint32(len(out)) != rawLen {
			return nil, ErrCorrupt
		}
		return out, nil
	case blockCodecZSTDByteSplit4:
		return s.decompressByteSplit4Frame(payload, rawLen)
	case blockCodecMinLZ:
		need := int(rawLen)
		isMLZ, decodedLen, err := minlz.IsMinLZ(payload)
		if err != nil || !isMLZ || decodedLen != need {
			return nil, ErrCorrupt
		}
		out, err := minlz.Decode(make([]byte, need), payload)
		if err != nil {
			return nil, ErrCorrupt
		}
		if uint32(len(out)) != rawLen {
			return nil, ErrCorrupt
		}
		return out, nil
	default:
		return nil, fmt.Errorf("readonly: unsupported value-log block codec id %d", codecID)
	}
}

func (s *vlogStore) decompressByteSplit4Frame(payload []byte, rawLen uint32) ([]byte, error) {
	n := int(rawLen)
	if n < 4 || len(payload) < 1 {
		return nil, ErrCorrupt
	}
	flags := payload[0]
	if flags&byteSplit4ReservedMask != 0 {
		return nil, ErrCorrupt
	}
	planeMask := flags & 0x0F
	rot1 := flags&byteSplit4FlagRot1 != 0

	elems := n >> 2
	tail := n & 3
	pos := 1

	var planes [4][]byte
	compPlanes := bits.OnesCount8(planeMask)
	var dec *zstd.Decoder
	var decBuf []byte
	if compPlanes > 0 {
		var err error
		dec, err = s.getZstdDecoder()
		if err != nil {
			return nil, err
		}
		defer s.zstdDecPool.Put(dec)
		decBuf = make([]byte, 0, compPlanes*elems)
	}

	decOff := 0
	for p := 0; p < 4; p++ {
		if planeMask&(1<<uint(p)) != 0 {
			if pos+4 > len(payload) {
				return nil, ErrCorrupt
			}
			compLen := binary.LittleEndian.Uint32(payload[pos : pos+4])
			pos += 4
			if uint64(compLen) > uint64(len(payload)-pos) {
				return nil, ErrCorrupt
			}
			planeOut, err := dec.DecodeAll(payload[pos:pos+int(compLen)], decBuf[decOff:decOff:decOff+elems])
			if err != nil {
				return nil, err
			}
			if len(planeOut) != elems {
				return nil, ErrCorrupt
			}
			planes[p] = planeOut
			decOff += elems
			pos += int(compLen)
		} else {
			if elems > len(payload)-pos {
				return nil, ErrCorrupt
			}
			planes[p] = payload[pos : pos+elems]
			pos += elems
		}
	}

	if pos+tail != len(payload) {
		return nil, ErrCorrupt
	}

	out := make([]byte, n)
	p0, p1, p2, p3 := planes[0], planes[1], planes[2], planes[3]
	if rot1 {
		for i := 0; i < elems; i++ {
			u := uint32(p0[i])<<24 | uint32(p1[i])<<16 | uint32(p2[i])<<8 | uint32(p3[i])
			u = bits.RotateLeft32(u, -1)
			off := i << 2
			binary.LittleEndian.PutUint32(out[off:off+4], u)
		}
	} else {
		for i := 0; i < elems; i++ {
			off := i << 2
			out[off] = p3[i]
			out[off+1] = p2[i]
			out[off+2] = p1[i]
			out[off+3] = p0[i]
		}
	}
	if tail > 0 {
		copy(out[n-tail:], payload[pos:])
	}
	return out, nil
}

func (s *vlogStore) getZstdDecoder() (*zstd.Decoder, error) {
	if v := s.zstdDecPool.Get(); v != nil {
		if dec, ok := v.(*zstd.Decoder); ok && dec != nil {
			return dec, nil
		}
	}
	return zstd.NewReader(nil, zstd.WithDecoderConcurrency(1), zstd.WithDecodeAllCapLimit(true))
}

func (s *vlogStore) getDictDecoderPool(dictID uint64) (*sync.Pool, error) {
	s.dictMu.RLock()
	pool, ok := s.dictDecoders[dictID]
	s.dictMu.RUnlock()
	if ok {
		return pool, nil
	}
	if s.dictLookup == nil {
		return nil, fmt.Errorf("%w: dictID=%d", ErrMissingDict, dictID)
	}
	dictBytes, err := s.dictLookup(dictID)
	if err != nil {
		return nil, err
	}
	if len(dictBytes) == 0 {
		return nil, fmt.Errorf("%w: dictID=%d", ErrMissingDict, dictID)
	}
	dictCopy := append([]byte(nil), dictBytes...)
	// Validate the dictionary once eagerly so decode errors surface cleanly.
	probe, err := zstd.NewReader(nil, zstd.WithDecoderDicts(dictCopy), zstd.WithDecoderConcurrency(1), zstd.WithDecodeAllCapLimit(true))
	if err != nil {
		return nil, err
	}
	newPool := &sync.Pool{
		New: func() any {
			d, err := zstd.NewReader(nil, zstd.WithDecoderDicts(dictCopy), zstd.WithDecoderConcurrency(1), zstd.WithDecodeAllCapLimit(true))
			if err != nil {
				return nil
			}
			return d
		},
	}
	newPool.Put(probe)

	s.dictMu.Lock()
	if existing, exists := s.dictDecoders[dictID]; exists {
		s.dictMu.Unlock()
		return existing, nil
	}
	s.dictDecoders[dictID] = newPool
	s.dictMu.Unlock()
	return newPool, nil
}

func finalizeValue(allowCompactLeaf bool, val []byte, dst []byte, copyResult bool) ([]byte, bool, error) {
	if allowCompactLeaf && hasCompactLeafPayload(val) {
		return decodeCompactLeafPayload(val, dst)
	}
	if isTemplateEncodedPayload(val) {
		return nil, false, ErrUnsupportedTemplatePayload
	}
	if cap(dst) >= len(val) && dst != nil {
		out := dst[:len(val)]
		copy(out, val)
		return out, true, nil
	}
	if copyResult {
		if len(val) == 0 {
			return []byte{}, false, nil
		}
		out := make([]byte, len(val))
		copy(out, val)
		return out, false, nil
	}
	return val, false, nil
}

func hasCompactLeafPayload(payload []byte) bool {
	return len(payload) >= compactLeafPayloadHeaderSize &&
		bytes.Equal(payload[:len(compactLeafPayloadMagic)], compactLeafPayloadMagic[:])
}

// isTemplateEncodedPayload mirrors TreeDB/template.IsEncodedPayload without
// importing the template package.
func isTemplateEncodedPayload(payload []byte) bool {
	const (
		templateMagic0      = 'T'
		templateMagic1      = 'M'
		templateVersion     = 1
		templateFlagEncoded = 1 << 0
		templateHeaderBytes = 4
	)
	return len(payload) >= templateHeaderBytes &&
		payload[0] == templateMagic0 &&
		payload[1] == templateMagic1 &&
		payload[2] == templateVersion &&
		payload[3]&templateFlagEncoded != 0
}

func decodeCompactLeafPayload(payload, dst []byte) ([]byte, bool, error) {
	prefixLen := int(binary.LittleEndian.Uint16(payload[8:10]))
	suffixLen := int(binary.LittleEndian.Uint16(payload[10:12]))
	compactLen := compactLeafPayloadHeaderSize + prefixLen + suffixLen
	if prefixLen < node.NodeHeaderSize || prefixLen+suffixLen > page.PageSize || compactLen > page.PageSize || compactLen != len(payload) {
		return nil, false, ErrCorrupt
	}
	var out []byte
	usedDst := false
	if cap(dst) >= page.PageSize {
		out = dst[:page.PageSize]
		usedDst = true
	} else {
		out = make([]byte, page.PageSize)
	}
	copy(out[:prefixLen], payload[compactLeafPayloadHeaderSize:compactLeafPayloadHeaderSize+prefixLen])
	clear(out[prefixLen : page.PageSize-suffixLen])
	copy(out[page.PageSize-suffixLen:], payload[compactLeafPayloadHeaderSize+prefixLen:])
	return out, usedDst, nil
}
