package valuelog

import (
	"encoding/binary"
	"math/bits"
	"sync"

	"github.com/snissn/compress/zstd"
)

var (
	byteSplit4ZstdEncoderPool   sync.Pool
	byteSplit4DecodeScratchPool sync.Pool
)

const byteSplit4DecodeScratchMaxCap = 256 << 10

func getByteSplit4DecodeScratch(minCap int) (*[]byte, []byte) {
	if minCap <= byteSplit4DecodeScratchMaxCap {
		if v := byteSplit4DecodeScratchPool.Get(); v != nil {
			if bp, ok := v.(*[]byte); ok && bp != nil {
				buf := *bp
				if cap(buf) < minCap {
					buf = make([]byte, 0, minCap)
				}
				return bp, buf[:0]
			}
		}
		buf := make([]byte, 0, minCap)
		bp := &buf
		return bp, buf
	}
	return nil, make([]byte, 0, minCap)
}

func putByteSplit4DecodeScratchPtr(bp *[]byte, buf *[]byte) {
	if bp == nil || buf == nil || cap(*buf) > byteSplit4DecodeScratchMaxCap {
		return
	}
	*bp = (*buf)[:0]
	byteSplit4DecodeScratchPool.Put(bp)
}

func getByteSplit4ZstdEncoder() (*zstd.Encoder, error) {
	if v := byteSplit4ZstdEncoderPool.Get(); v != nil {
		if enc, ok := v.(*zstd.Encoder); ok && enc != nil {
			return enc, nil
		}
	}
	return zstd.NewWriter(nil,
		zstd.WithEncoderLevel(zstd.SpeedDefault),
		zstd.WithWindowSize(64<<10),
		zstd.WithEncoderConcurrency(1),
		zstd.WithEncoderCRC(false),
	)
}

func putByteSplit4ZstdEncoder(enc *zstd.Encoder) {
	if enc == nil {
		return
	}
	byteSplit4ZstdEncoderPool.Put(enc)
}

const (
	// byteSplit4MinBytes is the minimum payload length considered for automatic
	// 4-byte lane byte-plane splitting (e.g. float32 embeddings, int32/uint32 arrays).
	byteSplit4MinBytes = 256

	// byteSplit4FlagRot1 indicates each little-endian uint32 element was rotated
	// left by 1 bit before MSB-first byte-plane splitting so all 8 IEEE-754
	// float32 exponent bits land in plane 0.
	byteSplit4FlagRot1 byte = 1 << 4

	byteSplit4ReservedMask byte = 0xE0 // bits 5..7 must be 0
	byteSplit4MinPlaneSave      = 8
)

type byteSplit4Mode uint8

const (
	byteSplit4None byteSplit4Mode = iota
	byteSplit4MSB                 // MSB-first [b3, b2, b1, b0], no bit rotation
	byteSplit4Rot1                // bits.RotateLeft32(u, 1) then MSB-first [p3, p2, p1, p0]
)

// detectByteSplit4Mode runs an O(1), zero-allocation heuristic (~35ns) over 32
// evenly-spaced 4-byte words to detect IEEE-754 float32 embedding vectors,
// BF16/FP16-origin float32 arrays, and structured 32-bit integer arrays.
// Text/ASCII/JSON/leaf payloads are rejected immediately.
func detectByteSplit4Mode(raw []byte) byteSplit4Mode {
	n := len(raw)
	if n < byteSplit4MinBytes || n&3 != 0 {
		return byteSplit4None
	}
	elems := n >> 2
	const samples = 32
	stride := elems / samples
	if stride < 1 {
		stride = 1
	}

	firstHi := raw[3]
	var asciiBytes, expRange, lowZero, hiConst int
	for s := 0; s < samples; s++ {
		off := (s * stride) << 2
		b0 := raw[off]
		b1 := raw[off+1]
		b2 := raw[off+2]
		b3 := raw[off+3]

		if isPrintableASCIIOrWS(b0) {
			asciiBytes++
		}
		if isPrintableASCIIOrWS(b1) {
			asciiBytes++
		}
		if isPrintableASCIIOrWS(b2) {
			asciiBytes++
		}
		if isPrintableASCIIOrWS(b3) {
			asciiBytes++
		}

		if b3 == firstHi {
			hiConst++
		}
		if b0 == 0 && b1 == 0 {
			lowZero++
		} else if b0 == 0 {
			// Count FP16-origin or 8-bit zero-tailed float32 as well when paired with float exponent.
			u := uint32(b0) | uint32(b1)<<8 | uint32(b2)<<16 | uint32(b3)<<24
			exp := (u >> 23) & 0xFF
			if exp >= 100 && exp <= 145 {
				lowZero++
			}
		}

		u := uint32(b0) | uint32(b1)<<8 | uint32(b2)<<16 | uint32(b3)<<24
		exp := (u >> 23) & 0xFF
		if exp >= 100 && exp <= 145 {
			expRange++
		}
	}

	// Reject ASCII text / JSON / source code immediately.
	if asciiBytes >= 96 {
		return byteSplit4None
	}
	// BF16/FP16-origin float32 vectors: keep zero low planes intact without bit rotation.
	if lowZero >= 24 {
		return byteSplit4MSB
	}
	// Full-precision IEEE-754 float32 embeddings: rotate sign bit to LSB so all 8
	// exponent bits occupy plane 0.
	if expRange >= 24 {
		return byteSplit4Rot1
	}
	// Structured int32/uint32 arrays (constant high byte such as 0x00 or 0xFF).
	if hiConst >= 24 {
		return byteSplit4MSB
	}
	return byteSplit4None
}

func isPrintableASCIIOrWS(b byte) bool {
	return (b >= 0x20 && b <= 0x7E) || b == '\n' || b == '\r' || b == '\t'
}

func splitBytes4MSB(raw, dst []byte, rot1 bool) []byte {
	n := len(raw)
	elems := n >> 2
	splitLen := elems << 2
	if cap(dst) < splitLen {
		dst = make([]byte, splitLen)
	} else {
		dst = dst[:splitLen]
	}
	p0 := dst[0:elems]
	p1 := dst[elems : 2*elems]
	p2 := dst[2*elems : 3*elems]
	p3 := dst[3*elems : 4*elems]
	if rot1 {
		for i := 0; i < elems; i++ {
			off := i << 2
			u := binary.LittleEndian.Uint32(raw[off : off+4])
			u = bits.RotateLeft32(u, 1)
			p0[i] = byte(u >> 24)
			p1[i] = byte(u >> 16)
			p2[i] = byte(u >> 8)
			p3[i] = byte(u)
		}
	} else {
		for i := 0; i < elems; i++ {
			off := i << 2
			p0[i] = raw[off+3]
			p1[i] = raw[off+2]
			p2[i] = raw[off+1]
			p3[i] = raw[off]
		}
	}
	return dst
}

func unsplitBytes4MSB(p0, p1, p2, p3, dst []byte, rot1 bool) {
	elems := len(p0)
	if rot1 {
		for i := 0; i < elems; i++ {
			u := uint32(p0[i])<<24 | uint32(p1[i])<<16 | uint32(p2[i])<<8 | uint32(p3[i])
			u = bits.RotateLeft32(u, -1)
			off := i << 2
			binary.LittleEndian.PutUint32(dst[off:off+4], u)
		}
	} else {
		for i := 0; i < elems; i++ {
			off := i << 2
			dst[off] = p3[i]
			dst[off+1] = p2[i]
			dst[off+2] = p1[i]
			dst[off+3] = p0[i]
		}
	}
}

// encodeByteSplit4PayloadWithScratch encodes raw using 4-lane MSB-first byte-plane
// splitting and per-plane ZSTD compression. Incompressible planes are stored raw
// with zero expansion and zero decode CPU.
func encodeByteSplit4PayloadWithScratch(raw, dst []byte, rot1 bool, scratch *blockCodecScratch) ([]byte, error) {
	n := len(raw)
	if n < 4 {
		return nil, errEncodedTooLarge
	}
	elems := n >> 2
	tail := n & 3

	var planesBuf []byte
	var compScratch []byte
	if scratch != nil {
		planesBuf = splitBytes4MSB(raw, scratch.splitScratch[:0], rot1)
		scratch.splitScratch = planesBuf[:0]
		compScratch = scratch.planeScratch[:0]
	} else {
		planesBuf = splitBytes4MSB(raw, nil, rot1)
	}

	enc, err := getByteSplit4ZstdEncoder()
	if err != nil {
		return nil, err
	}
	defer putByteSplit4ZstdEncoder(enc)

	out := dst[:0]
	if cap(out) < 1+n {
		out = make([]byte, 0, 1+n)
	}
	out = append(out, 0) // placeholder for flags byte

	var flags byte
	if rot1 {
		flags |= byteSplit4FlagRot1
	}

	for p := 0; p < 4; p++ {
		plane := planesBuf[p*elems : (p+1)*elems]
		// For rotated full-precision float32 vectors, low mantissa planes (p>=2)
		// are typically uniform random noise; skip zstd if a 16-byte sample has
		// no repeated byte values.
		if rot1 && p >= 2 && isHighEntropyPlaneSample(plane) {
			out = append(out, plane...)
			continue
		}
		comp := enc.EncodeAll(plane, compScratch[:0])
		compScratch = comp[:0]
		if len(comp)+4+byteSplit4MinPlaneSave < elems {
			flags |= 1 << uint(p)
			var lenBuf [4]byte
			binary.LittleEndian.PutUint32(lenBuf[:], uint32(len(comp)))
			out = append(out, lenBuf[:]...)
			out = append(out, comp...)
		} else {
			out = append(out, plane...)
		}
	}
	if scratch != nil {
		scratch.planeScratch = compScratch[:0]
	}
	if tail > 0 {
		out = append(out, raw[n-tail:]...)
	}

	if flags&0x0F == 0 || len(out) >= n {
		return nil, errEncodedTooLarge
	}
	out[0] = flags
	return out, nil
}

func decodeByteSplit4Payload(payload []byte, rawLen uint32, dst []byte) ([]byte, error) {
	dec, err := getNoDictDecoder()
	if err != nil {
		return nil, err
	}
	defer putNoDictDecoder(dec)
	return decodeByteSplit4PayloadWithDecoder(dec, payload, rawLen, dst)
}

func decodeByteSplit4PayloadWithDecoder(dec *zstd.Decoder, payload []byte, rawLen uint32, dst []byte) ([]byte, error) {
	n := int(rawLen)
	if n == 0 {
		if len(payload) != 0 {
			return nil, ErrCorrupt
		}
		return dst[:0], nil
	}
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
	// Count compressed planes so we reuse a single contiguous scratch buffer
	// only for the planes that actually need decompression.
	compPlanes := bits.OnesCount8(planeMask)
	var (
		decBuf   []byte
		decBufBP *[]byte
	)
	if compPlanes > 0 {
		// +zstdDecodeFastSlack (+32 B) ensures even the final compressed plane
		// exits zstd's bounds-exact _safe_ asm fallback.
		decBufBP, decBuf = getByteSplit4DecodeScratch(compPlanes*elems + zstdDecodeFastSlack)
		defer putByteSplit4DecodeScratchPtr(decBufBP, &decBuf)
	}

	for p := 0; p < 4; p++ {
		if planeMask&(1<<uint(p)) != 0 {
			if pos+4 > len(payload) {
				return nil, ErrCorrupt
			}
			compLen := int(binary.LittleEndian.Uint32(payload[pos : pos+4]))
			pos += 4
			if compLen < 0 || pos+compLen > len(payload) {
				return nil, ErrCorrupt
			}
			start := len(decBuf)
			var err error
			decBuf, err = dec.DecodeAll(payload[pos:pos+compLen], decBuf)
			if err != nil {
				return nil, err
			}
			if len(decBuf)-start != elems {
				return nil, ErrCorrupt
			}
			planes[p] = decBuf[start : start+elems]
			pos += compLen
		} else {
			if pos+elems > len(payload) {
				return nil, ErrCorrupt
			}
			planes[p] = payload[pos : pos+elems]
			pos += elems
		}
	}

	if pos+tail != len(payload) {
		return nil, ErrCorrupt
	}

	if cap(dst) < n {
		dst = make([]byte, n)
	} else {
		dst = dst[:n]
	}
	unsplitBytes4MSB(planes[0], planes[1], planes[2], planes[3], dst, rot1)
	if tail > 0 {
		copy(dst[n-tail:], payload[pos:])
	}
	return dst, nil
}

func isHighEntropyPlaneSample(plane []byte) bool {
	n := len(plane)
	if n < 32 {
		return false
	}
	stride := n / 16
	var seen [4]uint64
	unique := 0
	for i := 0; i < 16; i++ {
		b := plane[i*stride]
		mask := uint64(1) << (b & 63)
		word := b >> 6
		if seen[word]&mask == 0 {
			seen[word] |= mask
			unique++
		}
	}
	return unique >= 15
}
