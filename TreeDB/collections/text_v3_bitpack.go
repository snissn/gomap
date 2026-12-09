package collections

import (
	"encoding/binary"
	"fmt"
	"math/bits"
)

const (
	textV3BlockSize        = 128
	textV3BlockModeUvarint = 0xFF
)

// encodeTextV3DocBlock encodes a strictly increasing slice of 1..128 docIDs
// using delta encoding + either bitpacking (mode 0..32) or uvarint (mode 0xFF),
// choosing whichever representation is smaller.
func encodeTextV3DocBlock(dst []byte, docIDs []uint32, prevMaxDoc uint32, isFirstBlock bool) []byte {
	n := len(docIDs)
	if n == 0 || n > textV3BlockSize {
		panic(fmt.Sprintf("collections: invalid text-v3 doc block len %d", n))
	}

	var deltas [textV3BlockSize]uint32
	base := uint32(0)
	if !isFirstBlock {
		base = prevMaxDoc + 1
	}
	deltas[0] = docIDs[0] - base
	maxDelta := deltas[0]
	for i := 1; i < n; i++ {
		d := docIDs[i] - docIDs[i-1] - 1
		deltas[i] = d
		if d > maxDelta {
			maxDelta = d
		}
	}

	bitWidth := bits.Len32(maxDelta) // 0..32
	bitpackedBytes := 1 + (n*bitWidth+7)/8

	uvarintBytes := 1
	for i := 0; i < n; i++ {
		uvarintBytes += uvarintLen32(deltas[i])
	}

	if bitpackedBytes <= uvarintBytes {
		dst = append(dst, byte(bitWidth))
		if bitWidth == 0 {
			return dst
		}
		payloadLen := (n*bitWidth + 7) / 8
		start := len(dst)
		dst = growBytesZeroed(dst, payloadLen)
		packBits32(dst[start:start+payloadLen], deltas[:n], bitWidth)
		return dst
	}

	dst = append(dst, textV3BlockModeUvarint)
	for i := 0; i < n; i++ {
		dst = binary.AppendUvarint(dst, uint64(deltas[i]))
	}
	return dst
}

// decodeTextV3DocBlock decodes a single 1..128 doc block into out[:docCount].
func decodeTextV3DocBlock(src []byte, docCount int, prevMaxDoc uint32, isFirstBlock bool, out *[textV3BlockSize]uint32) error {
	if docCount <= 0 || docCount > textV3BlockSize {
		return fmt.Errorf("%w: invalid posting block docCount %d", ErrTextV3Corrupt, docCount)
	}
	if len(src) < 1 {
		return fmt.Errorf("%w: empty posting block payload", ErrTextV3Corrupt)
	}
	if !isFirstBlock && prevMaxDoc == ^uint32(0) {
		return fmt.Errorf("%w: posting block follows max uint32 docID", ErrTextV3Corrupt)
	}
	base := uint32(0)
	if !isFirstBlock {
		base = prevMaxDoc + 1
	}

	mode := src[0]
	payload := src[1:]

	if mode == textV3BlockModeUvarint {
		off := 0
		var cur uint32
		for i := 0; i < docCount; i++ {
			d, nextOff := readUvarint32(payload, off)
			if nextOff < 0 {
				return fmt.Errorf("%w: corrupt uvarint delta in posting block", ErrTextV3Corrupt)
			}
			off = nextOff
			if i == 0 {
				if uint64(base)+uint64(d) > uint64(^uint32(0)) {
					return fmt.Errorf("%w: docID overflow in posting block", ErrTextV3Corrupt)
				}
				cur = base + d
			} else {
				if uint64(cur)+uint64(d)+1 > uint64(^uint32(0)) {
					return fmt.Errorf("%w: docID overflow in posting block", ErrTextV3Corrupt)
				}
				cur += d + 1
			}
			out[i] = cur
		}
		if off != len(payload) {
			return fmt.Errorf("%w: trailing bytes in uvarint posting block", ErrTextV3Corrupt)
		}
		return nil
	}

	if mode > 32 {
		return fmt.Errorf("%w: unknown posting block mode %d", ErrTextV3Corrupt, mode)
	}
	bitWidth := int(mode)
	expectedLen := (docCount*bitWidth + 7) / 8
	if len(payload) != expectedLen {
		return fmt.Errorf("%w: bitpacked posting block len=%d want=%d", ErrTextV3Corrupt, len(payload), expectedLen)
	}

	if bitWidth == 0 {
		if uint64(base)+uint64(docCount-1) > uint64(^uint32(0)) {
			return fmt.Errorf("%w: docID overflow in bitwidth-0 posting block", ErrTextV3Corrupt)
		}
		for i := 0; i < docCount; i++ {
			out[i] = base + uint32(i)
		}
		return nil
	}

	var cur uint32
	var acc uint64
	accBits := 0
	byteIdx := 0
	mask := (uint64(1) << bitWidth) - 1
	for i := 0; i < docCount; i++ {
		for accBits < bitWidth {
			acc |= uint64(payload[byteIdx]) << accBits
			byteIdx++
			accBits += 8
		}
		d := uint32(acc & mask)
		acc >>= bitWidth
		accBits -= bitWidth
		if i == 0 {
			if uint64(base)+uint64(d) > uint64(^uint32(0)) {
				return fmt.Errorf("%w: docID overflow in bitpacked posting block", ErrTextV3Corrupt)
			}
			cur = base + d
		} else {
			if uint64(cur)+uint64(d)+1 > uint64(^uint32(0)) {
				return fmt.Errorf("%w: docID overflow in bitpacked posting block", ErrTextV3Corrupt)
			}
			cur += d + 1
		}
		out[i] = cur
	}
	return nil
}

func packBits32(dst []byte, vals []uint32, bitWidth int) {
	var acc uint64
	accBits := 0
	byteIdx := 0
	for _, v := range vals {
		acc |= uint64(v) << accBits
		accBits += bitWidth
		for accBits >= 8 {
			dst[byteIdx] = byte(acc)
			byteIdx++
			acc >>= 8
			accBits -= 8
		}
	}
	if accBits > 0 {
		dst[byteIdx] = byte(acc)
	}
}

func uvarintLen32(v uint32) int {
	switch {
	case v < 1<<7:
		return 1
	case v < 1<<14:
		return 2
	case v < 1<<21:
		return 3
	case v < 1<<28:
		return 4
	default:
		return 5
	}
}

func growBytesZeroed(b []byte, n int) []byte {
	if n == 0 {
		return b
	}
	oldLen := len(b)
	if cap(b)-oldLen >= n {
		b = b[:oldLen+n]
		clear(b[oldLen:])
		return b
	}
	newCap := cap(b) * 2
	if newCap < oldLen+n {
		newCap = oldLen + n
	}
	out := make([]byte, oldLen+n, newCap)
	copy(out, b)
	return out
}

// readUvarint32 decodes an unsigned varint fitting in uint32 at buf[off].
// Returns (value, nextOff) on success, or (0, -1) if truncated, malformed,
// or overflowing uint32. The 1-byte fast path (< 0x80) is kept small so Go
// inlines it into hot doc-block and position decoding loops.
func readUvarint32(buf []byte, off int) (uint32, int) {
	if uint(off) < uint(len(buf)) {
		if b := buf[off]; b < 0x80 {
			return uint32(b), off + 1
		}
	}
	return readUvarint32Slow(buf, off)
}

func readUvarint32Slow(buf []byte, off int) (uint32, int) {
	if off < 0 || off >= len(buf) {
		return 0, -1
	}
	v, n := binary.Uvarint(buf[off:])
	if n <= 0 || v > uint64(^uint32(0)) {
		return 0, -1
	}
	return uint32(v), off + n
}
