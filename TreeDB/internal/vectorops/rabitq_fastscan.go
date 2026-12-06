package vectorops

import "math"

const (
	// RaBitQFastScanBlockWidth is the number of 1-bit RaBitQ code vectors packed
	// into one transposed FastScan block.
	RaBitQFastScanBlockWidth = 32
	// RaBitQFastScanLUTEntryBytes is the size in bytes of one 4-bit nibble lookup
	// table (16 uint8 entries).
	RaBitQFastScanLUTEntryBytes = 16
)

// RaBitQFastScanImplementation identifies the active 32-vector transposed
// FastScan backend selected for this build and CPU.
func RaBitQFastScanImplementation() string { return rabitqFastScanImplementation }

// RaBitQFastScanNumNibbles returns the number of 4-bit nibble groups covering
// codeDims padded bits.
func RaBitQFastScanNumNibbles(codeDims int) int {
	if codeDims <= 0 {
		return 0
	}
	return (codeDims + 3) / 4
}

// RaBitQFastScanBlockBytes returns the byte size of one 32-vector transposed
// FastScan block for codes of width codeBytes.
func RaBitQFastScanBlockBytes(codeBytes int) int {
	if codeBytes <= 0 {
		return 0
	}
	return codeBytes * RaBitQFastScanBlockWidth
}

// BuildRaBitQFastScanQueryLUT builds the 4-bit nibble uint8 lookup table for a
// rotated query vector.
//
// Each 4-bit nibble group g covers rotatedQuery[4*g : 4*g+4] (zero-padded if
// len(rotatedQuery) is not a multiple of 4). For each 4-bit code nibble nib in
// [0..15], bit k selects +rotatedQuery[4*g+k] when set and -rotatedQuery[4*g+k]
// when clear.
//
// The returned (scale, offset) satisfy:
//
//	weightedSignDot(code, rotatedQuery) ≈ float64(sum_g dst[g*16+nib_g])*scale + offset
//
// Scale is chosen so every LUT entry fits in [0..255] AND the worst-case sum
// across all numNibbles groups is strictly guaranteed <= math.MaxUint16 (65535),
// preventing uint16 accumulator overflow at arbitrary dimensions (including
// dim=1536 / codeDims=2048 / numNibbles=512).
//
// Caller must provide len(dst) >= RaBitQFastScanNumNibbles(len(rotatedQuery))*16.
// Zero allocations.
func BuildRaBitQFastScanQueryLUT(dst []uint8, rotatedQuery []float32) (scale float64, offset float64) {
	dims := len(rotatedQuery)
	if dims == 0 {
		return 0, 0
	}
	numNibbles := (dims + 3) / 4
	need := numNibbles * RaBitQFastScanLUTEntryBytes
	if len(dst) < need {
		return 0, 0
	}

	var maxSpan float64
	var totalSpan float64
	for g := 0; g < numNibbles; g++ {
		base := g * 4
		var l1 float64
		for k := 0; k < 4 && base+k < dims; k++ {
			v := math.Abs(float64(rotatedQuery[base+k]))
			if math.IsNaN(v) || math.IsInf(v, 0) {
				clear(dst[:need])
				return 0, 0
			}
			l1 += v
		}
		span := 2 * l1
		if span > maxSpan {
			maxSpan = span
		}
		totalSpan += span
	}

	if totalSpan <= 0 || maxSpan <= 0 {
		clear(dst[:need])
		return 0, 0
	}

	// Choose global scale so:
	//  1. Every LUT entry round((val - min_g) / scale) <= 255.
	//  2. The sum of max entries across all numNibbles groups is <= 65535,
	//     accounting for up to +0.5 rounding per nibble group.
	scale = maxSpan / 255.0
	if numNibbles < math.MaxUint16 {
		sumBudget := float64(math.MaxUint16 - numNibbles)
		if sumScale := totalSpan / sumBudget; sumScale > scale {
			scale = sumScale
		}
	} else {
		clear(dst[:need])
		return 0, 0
	}
	invScale := 1.0 / scale
	offset = -0.5 * totalSpan

	for g := 0; g < numNibbles; g++ {
		base := g * 4
		var w0, w1, w2, w3 float64
		if base < dims {
			w0 = float64(rotatedQuery[base])
		}
		if base+1 < dims {
			w1 = float64(rotatedQuery[base+1])
		}
		if base+2 < dims {
			w2 = float64(rotatedQuery[base+2])
		}
		if base+3 < dims {
			w3 = float64(rotatedQuery[base+3])
		}
		minG := -(math.Abs(w0) + math.Abs(w1) + math.Abs(w2) + math.Abs(w3))
		lut := dst[g*RaBitQFastScanLUTEntryBytes : (g+1)*RaBitQFastScanLUTEntryBytes]
		for nib := 0; nib < 16; nib++ {
			var val float64
			if nib&1 != 0 {
				val += w0
			} else {
				val -= w0
			}
			if nib&2 != 0 {
				val += w1
			} else {
				val -= w1
			}
			if nib&4 != 0 {
				val += w2
			} else {
				val -= w2
			}
			if nib&8 != 0 {
				val += w3
			} else {
				val -= w3
			}
			q := int(math.Round((val - minG) * invScale))
			if q < 0 {
				q = 0
			} else if q > 255 {
				q = 255
			}
			lut[nib] = uint8(q)
		}
	}
	return scale, offset
}

// PackRaBitQFastScanBlock32 transposes up to 32 1-bit RaBitQ code vectors
// (each of length codeBytes) into a single contiguous FastScan block in dst.
//
// Layout: for each source byte b in [0..codeBytes-1] and vector slot v in
// [0..31], dst[b*32+v] = codes[v][b] (or 0 when v >= len(codes)).
// Thus the low nibbles of dst[b*32 : b*32+32] are nibble group 2*b for all 32
// vectors, and the high nibbles are nibble group 2*b+1 for all 32 vectors.
func PackRaBitQFastScanBlock32(dst []byte, codes [][]byte, codeBytes int) {
	if codeBytes <= 0 {
		return
	}
	need := codeBytes * RaBitQFastScanBlockWidth
	if len(dst) < need {
		return
	}
	clear(dst[:need])
	n := len(codes)
	if n > RaBitQFastScanBlockWidth {
		n = RaBitQFastScanBlockWidth
	}
	for v := 0; v < n; v++ {
		code := codes[v]
		if len(code) < codeBytes {
			continue
		}
		for b := 0; b < codeBytes; b++ {
			dst[b*RaBitQFastScanBlockWidth+v] = code[b]
		}
	}
}

// PackRaBitQFastScanBlock32Flat transposes count (1..32) contiguous row-major
// 1-bit code vectors from flatCodes (stride codeBytes) into dst without
// allocating a [][]byte slice.
func PackRaBitQFastScanBlock32Flat(dst []byte, flatCodes []byte, codeBytes int, count int) {
	if codeBytes <= 0 || count <= 0 {
		return
	}
	need := codeBytes * RaBitQFastScanBlockWidth
	if len(dst) < need {
		return
	}
	if count > RaBitQFastScanBlockWidth {
		count = RaBitQFastScanBlockWidth
	}
	if len(flatCodes) < count*codeBytes {
		clear(dst[:need])
		return
	}
	if count == RaBitQFastScanBlockWidth && codeBytes >= 8 {
		var offsets [RaBitQFastScanBlockWidth]int
		for v := 0; v < RaBitQFastScanBlockWidth; v++ {
			offsets[v] = v * codeBytes
		}
		rabitqFastScanPack32IndexedDispatch(dst[:need], flatCodes, &offsets, codeBytes)
		return
	}
	if count < RaBitQFastScanBlockWidth {
		clear(dst[:need])
	}
	for b := 0; b < codeBytes; b++ {
		dstRow := dst[b*RaBitQFastScanBlockWidth:]
		for v := 0; v < count; v++ {
			dstRow[v] = flatCodes[v*codeBytes+b]
		}
	}
}

// PackRaBitQFastScanBlock32Indexed gathers and transposes up to 32 arbitrary
// 1-bit code vectors from flatCodes (located at byteOffsets[v]) into a single
// FastScan block in dst.
//
// For v >= len(byteOffsets), the contents of lane v in dst are unspecified
// (callers scoring via RaBitQFastScanBlock32 should only read out[0:len(byteOffsets)]).
// Returns false without modifying dst if arguments or any byte offset are out of bounds.
func PackRaBitQFastScanBlock32Indexed(dst []byte, flatCodes []byte, byteOffsets []int, codeBytes int) bool {
	count := len(byteOffsets)
	if codeBytes <= 0 || count <= 0 || count > RaBitQFastScanBlockWidth {
		return false
	}
	need := codeBytes * RaBitQFastScanBlockWidth
	if len(dst) < need || len(flatCodes) < codeBytes {
		return false
	}
	maxOff := len(flatCodes) - codeBytes
	var offsets [RaBitQFastScanBlockWidth]int
	for v := 0; v < count; v++ {
		off := byteOffsets[v]
		if off < 0 || off > maxOff {
			return false
		}
		offsets[v] = off
	}
	if count < RaBitQFastScanBlockWidth {
		pad := offsets[0]
		for v := count; v < RaBitQFastScanBlockWidth; v++ {
			offsets[v] = pad
		}
	}
	rabitqFastScanPack32IndexedDispatch(dst[:need], flatCodes, &offsets, codeBytes)
	return true
}

func rabitqFastScanPack32IndexedGeneric(dst []byte, flatCodes []byte, offsets *[RaBitQFastScanBlockWidth]int, codeBytes int) {
	for v := 0; v < RaBitQFastScanBlockWidth; v++ {
		off := offsets[v]
		code := flatCodes[off : off+codeBytes]
		b := 0
		for ; b+4 <= codeBytes; b += 4 {
			base := b * RaBitQFastScanBlockWidth
			dst[base+v] = code[b]
			dst[base+RaBitQFastScanBlockWidth+v] = code[b+1]
			dst[base+2*RaBitQFastScanBlockWidth+v] = code[b+2]
			dst[base+3*RaBitQFastScanBlockWidth+v] = code[b+3]
		}
		for ; b < codeBytes; b++ {
			dst[b*RaBitQFastScanBlockWidth+v] = code[b]
		}
	}
}

// RaBitQFastScanBlock32 scores 32 transposed 1-bit RaBitQ vectors in block
// against the 4-bit query lookup table lut (numNibbles * 16 bytes) and writes
// the exact uint16 accumulated scores into out[0..31].
func RaBitQFastScanBlock32(block []byte, lut []uint8, numNibbles int, out *[32]uint16) {
	if out == nil {
		return
	}
	if numNibbles <= 0 {
		*out = [32]uint16{}
		return
	}
	needBlock := ((numNibbles + 1) / 2) * RaBitQFastScanBlockWidth
	needLUT := numNibbles * RaBitQFastScanLUTEntryBytes
	if len(block) < needBlock || len(lut) < needLUT {
		*out = [32]uint16{}
		return
	}
	rabitqFastScanBlock32Dispatch(block[:needBlock], lut[:needLUT], numNibbles, out)
}

func rabitqFastScanBlock32Generic(block []byte, lut []uint8, numNibbles int, out *[32]uint16) {
	var acc [32]uint16
	fullBytes := numNibbles / 2
	for b := 0; b < fullBytes; b++ {
		src := block[b*32 : b*32+32]
		lutLo := lut[(2*b)*16 : (2*b+1)*16]
		lutHi := lut[(2*b+1)*16 : (2*b+2)*16]
		for v := 0; v < 32; v++ {
			c := src[v]
			acc[v] += uint16(lutLo[c&0x0f]) + uint16(lutHi[c>>4])
		}
	}
	if numNibbles&1 != 0 {
		src := block[fullBytes*32 : fullBytes*32+32]
		lutLo := lut[(numNibbles-1)*16 : numNibbles*16]
		for v := 0; v < 32; v++ {
			acc[v] += uint16(lutLo[src[v]&0x0f])
		}
	}
	*out = acc
}

type rabitqFastScanVariantForTest struct {
	name string
	fn   func(block []byte, lut []uint8, numNibbles int, out *[32]uint16)
}
