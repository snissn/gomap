package pco

import (
	"encoding/binary"
	"errors"
	"math"
	"math/bits"
	"slices"
)

const (
	maxBins        = 256
	maxANSTableLog = 12
	maxANSTableLen = 1 << maxANSTableLog
	ansStreams     = 4
)

// binSpec describes one PCO quantization bin.
type binSpec struct {
	lower      uint64
	upper      uint64 // inclusive upper bound used during encoder partitioning
	count      uint32 // exact element count during encoding
	weight     uint16 // normalized tANS weight (>= 1, sum == 1<<tableLog)
	offsetBits uint8  // 0..64 (or 0..32 for 32-bit streams)
}

// ansDecodeNode is an 8-byte aligned tANS decoder state transition entry.
type ansDecodeNode struct {
	nextStateBase uint16
	symbol        uint8
	bitsToRead    uint8
	offsetBits    uint8
	_             [3]byte
}

// ansEncodeSymbol holds precomputed encoding parameters for one bin symbol.
type ansEncodeSymbol struct {
	weight    uint16
	cumWeight uint16
	maxBits   uint8
	threshold uint16 // weight << maxBits (in [L, 2L))
}

// ansScratch holds reusable buffers for zero-alloc encoding and decoding.
type ansScratch struct {
	bins       []binSpec
	binLowers  [maxBins]uint64
	binOffBits [maxBins]uint8
	binWeights [maxBins]uint16
	symbols    []uint8
	offsets    []uint64
	ansTable   [maxANSTableLen]ansDecodeNode
	encTable   [maxANSTableLen]uint16
	encSymbols [maxBins]ansEncodeSymbol
	spreadSyms [maxANSTableLen]uint8
	symPos     [maxBins]uint16
	sample64   []uint64
	ansBuf     []byte
	offsetBuf  []byte
	binMins    [maxBins]uint64
	binMaxs    [maxBins]uint64
	binCounts  [maxBins]uint32
}

// partitionBins64 builds up to maxBins optimal bins covering all values in src.
// Returns the active bins sorted by lower bound.
func partitionBins64(sc *ansScratch, src []uint64, maxBits uint8) []binSpec {
	n := len(src)
	if n == 0 {
		return nil
	}
	// 1. Find exact global min and max, and collect a sample up to 512 values.
	minV := src[0]
	maxV := src[0]
	for _, v := range src[1:] {
		if v < minV {
			minV = v
		}
		if v > maxV {
			maxV = v
		}
	}
	if minV == maxV {
		sc.bins = append(sc.bins[:0], binSpec{
			lower:      minV,
			upper:      minV,
			count:      uint32(n),
			offsetBits: 0,
		})
		return sc.bins
	}

	// Build sorted sample containing global min and max.
	const maxSample = 512
	sample := sc.sample64[:0]
	if n <= maxSample {
		sample = append(sample, src...)
	} else {
		sample = append(sample, minV, maxV)
		step := n / (maxSample - 2)
		if step < 1 {
			step = 1
		}
		for i := 0; i < n && len(sample) < maxSample; i += step {
			sample = append(sample, src[i])
		}
	}
	slices.Sort(sample)
	sc.sample64 = sample

	// 2. Construct initial fine-grained bins from the sorted sample.
	// Give exact high-frequency spikes dedicated 0-bit bins, and split remaining
	// sample points into ~128 initial quantile bins.
	const targetInitBins = 128
	bins := sc.bins[:0]
	sn := len(sample)
	spikeThresh := sn / 32
	if spikeThresh < 4 {
		spikeThresh = 4
	}
	chunkSize := sn / targetInitBins
	if chunkSize < 1 {
		chunkSize = 1
	}

	for i := 0; i < sn; {
		// Check for a run of identical values.
		j := i + 1
		for j < sn && sample[j] == sample[i] {
			j++
		}
		runLen := j - i
		if runLen >= spikeThresh {
			bins = append(bins, binSpec{
				lower:      sample[i],
				upper:      sample[i],
				count:      uint32(runLen),
				offsetBits: 0,
			})
			i = j
			continue
		}
		// Group non-spike values up to chunkSize, stopping before a spike.
		end := i + chunkSize
		if end > sn {
			end = sn
		}
		// Don't split identical values across bin boundaries.
		for end < sn && sample[end] == sample[end-1] {
			end++
		}
		// Trim trailing spike if one starts inside [i, end).
		lo := sample[i]
		hi := sample[end-1]
		bins = append(bins, binSpec{
			lower:      lo,
			upper:      hi,
			count:      uint32(end - i),
			offsetBits: offsetBitsForRange(lo, hi, maxBits),
		})
		i = end
	}

	// 3. Greedy adjacent-bin merge using estimated total bit cost.
	// Bin header metadata costs ~80 bits per bin.
	const binMetaBits = 80.0
	scale := float64(n) / float64(sn)
	logN := math.Log2(float64(n))

	binCost := func(count uint32, ob uint8) float64 {
		c := float64(count) * scale
		if c < 1 {
			c = 1
		}
		return c*(logN-math.Log2(c)+float64(ob)) + binMetaBits
	}

	for len(bins) > 1 {
		bestIdx := -1
		bestDelta := math.Inf(1)
		for i := 0; i < len(bins)-1; i++ {
			a := bins[i]
			b := bins[i+1]
			mergedOB := offsetBitsForRange(a.lower, b.upper, maxBits)
			mergedCount := a.count + b.count
			delta := binCost(mergedCount, mergedOB) - (binCost(a.count, a.offsetBits) + binCost(b.count, b.offsetBits))
			if delta < bestDelta {
				bestDelta = delta
				bestIdx = i
			}
		}
		if len(bins) <= maxBins && bestDelta >= 0 {
			break
		}
		a := bins[bestIdx]
		b := bins[bestIdx+1]
		bins[bestIdx] = binSpec{
			lower:      a.lower,
			upper:      b.upper,
			count:      a.count + b.count,
			offsetBits: offsetBitsForRange(a.lower, b.upper, maxBits),
		}
		copy(bins[bestIdx+1:], bins[bestIdx+2:])
		bins = bins[:len(bins)-1]
	}

	// 4. Assign all n values to bins, compute exact counts and tight [min, max] per bin.
	numBins := len(bins)
	for i := 0; i < numBins; i++ {
		sc.binLowers[i] = bins[i].lower
		sc.binCounts[i] = 0
		sc.binMins[i] = math.MaxUint64
		sc.binMaxs[i] = 0
	}
	if cap(sc.symbols) < n {
		sc.symbols = make([]uint8, n)
	} else {
		sc.symbols = sc.symbols[:n]
	}
	if cap(sc.offsets) < n {
		sc.offsets = make([]uint64, n)
	} else {
		sc.offsets = sc.offsets[:n]
	}

	for i, v := range src {
		// Binary search largest bin index with lower <= v.
		lo, hi := 0, numBins-1
		for lo < hi {
			mid := (lo + hi + 1) >> 1
			if sc.binLowers[mid] <= v {
				lo = mid
			} else {
				hi = mid - 1
			}
		}
		sc.symbols[i] = uint8(lo)
		sc.binCounts[lo]++
		if v < sc.binMins[lo] {
			sc.binMins[lo] = v
		}
		if v > sc.binMaxs[lo] {
			sc.binMaxs[lo] = v
		}
	}

	// 5. Compact out empty bins and tighten lower/offsetBits.
	var remap [maxBins]uint8
	active := bins[:0]
	for i := 0; i < numBins; i++ {
		cnt := sc.binCounts[i]
		if cnt == 0 {
			continue
		}
		newIdx := len(active)
		remap[i] = uint8(newIdx)
		bMin := sc.binMins[i]
		bMax := sc.binMaxs[i]
		active = append(active, binSpec{
			lower:      bMin,
			upper:      bMax,
			count:      cnt,
			offsetBits: offsetBitsForRange(bMin, bMax, maxBits),
		})
	}
	for i := range active {
		sc.binLowers[i] = active[i].lower
		sc.binOffBits[i] = active[i].offsetBits
	}
	if len(active) != numBins {
		for i := 0; i < n; i++ {
			s := remap[sc.symbols[i]]
			sc.symbols[i] = s
			sc.offsets[i] = src[i] - sc.binLowers[s]
		}
	} else {
		for i := 0; i < n; i++ {
			s := sc.symbols[i]
			sc.offsets[i] = src[i] - sc.binLowers[s]
		}
	}

	sc.bins = active
	return active
}

func offsetBitsForRange(lo, hi uint64, maxBits uint8) uint8 {
	if hi <= lo {
		return 0
	}
	span := hi - lo
	ob := uint8(bits.Len64(span))
	if ob > maxBits {
		ob = maxBits
	}
	return ob
}

// chooseTableLogAndWeights selects tableLog in [1..maxANSTableLog] and assigns
// integer weights >= 1 summing to 1<<tableLog.
func chooseTableLogAndWeights(bins []binSpec, totalCount int) uint8 {
	numBins := len(bins)
	if numBins <= 1 {
		return 0
	}
	minLog := uint8(bits.Len(uint(numBins - 1)))
	if minLog < 4 {
		minLog = 4
	}
	targetLog := uint8(bits.Len(uint(totalCount)))
	if targetLog > maxANSTableLog {
		targetLog = maxANSTableLog
	}
	if targetLog > minLog+4 {
		targetLog = minLog + 4
	}
	if targetLog > maxANSTableLog {
		targetLog = maxANSTableLog
	}
	if targetLog < minLog {
		targetLog = minLog
	}
	tableSize := 1 << targetLog

	// Proportional initial weights (each >= 1).
	sum := 0
	for i := range bins {
		w := int(math.Round(float64(bins[i].count) * float64(tableSize) / float64(totalCount)))
		if w < 1 {
			w = 1
		}
		bins[i].weight = uint16(w)
		sum += w
	}

	// Adjust sum to match tableSize exactly by nudging bins with minimal KL error.
	for sum > tableSize {
		best := -1
		bestCost := math.Inf(1)
		for i := range bins {
			if bins[i].weight <= 1 {
				continue
			}
			w := float64(bins[i].weight)
			c := float64(bins[i].count)
			cost := c * math.Log2(w/(w-1))
			if cost < bestCost {
				bestCost = cost
				best = i
			}
		}
		bins[best].weight--
		sum--
	}
	for sum < tableSize {
		best := -1
		bestGain := math.Inf(-1)
		for i := range bins {
			w := float64(bins[i].weight)
			c := float64(bins[i].count)
			gain := c * math.Log2((w+1)/w)
			if gain > bestGain {
				bestGain = gain
				best = i
			}
		}
		bins[best].weight++
		sum++
	}
	return targetLog
}

// buildANSTables constructs both the tANS decode table and its exact inverse
// encode table for a given tableLog and bin weights.
func buildANSTables(sc *ansScratch, numBins int, tableLog uint8, buildEncode bool) {
	tableSize := 1 << tableLog
	mask := tableSize - 1
	step := (tableSize >> 1) + (tableSize >> 3) + 3

	// Deterministic symbol spread across all tableSize slots.
	pos := 0
	for s := 0; s < numBins; s++ {
		w := int(sc.binWeights[s])
		for k := 0; k < w; k++ {
			sc.spreadSyms[pos] = uint8(s)
			pos = (pos + step) & mask
		}
	}

	var cum uint16
	for s := 0; s < numBins; s++ {
		w := sc.binWeights[s]
		sc.symPos[s] = w
		if buildEncode {
			m := uint8(bits.Len16(w) - 1)
			maxBits := tableLog - m
			sc.encSymbols[s] = ansEncodeSymbol{
				weight:    w,
				cumWeight: cum,
				maxBits:   maxBits,
				threshold: w << maxBits,
			}
		}
		cum += w
	}

	for slot := 0; slot < tableSize; slot++ {
		s := sc.spreadSyms[slot]
		x := sc.symPos[s]
		sc.symPos[s] = x + 1
		k := tableLog - uint8(bits.Len16(x)-1)
		nextBase := (x << k) - uint16(tableSize)
		sc.ansTable[slot] = ansDecodeNode{
			nextStateBase: nextBase,
			symbol:        s,
			bitsToRead:    k,
			offsetBits:    sc.binOffBits[s],
		}
		if buildEncode {
			es := sc.encSymbols[s]
			sc.encTable[es.cumWeight+(x-es.weight)] = uint16(slot)
		}
	}
}

// encodeLatentStream64 encodes a slice of n unsigned 64-bit latents (after
// optional delta transform of width maxBits = 32 or 64) and appends the
// self-contained stream bytes to dst.
func encodeLatentStream64(dst []byte, sc *ansScratch, latents []uint64, maxBits uint8) []byte {
	n := len(latents)
	order := chooseDeltaOrderForWidth(latents, maxBits)
	var seeds [maxDeltaOrder]uint64
	if order > 0 {
		seeds = encodeDeltaForWidth(latents, order, maxBits)
	}
	seedCount := int(order)
	if seedCount > n {
		seedCount = n
	}
	body := latents[seedCount:]
	m := len(body)

	var bins []binSpec
	var tableLog uint8
	if m > 0 {
		bins = partitionBins64(sc, body, maxBits)
		if len(bins) >= 2 {
			tableLog = chooseTableLogAndWeights(bins, m)
			for i := range bins {
				sc.binWeights[i] = bins[i].weight
			}
			buildANSTables(sc, len(bins), tableLog, true)
		}
	}

	// Stream header byte: bits 0..1 = deltaOrder, bits 2..5 = tableLog, bits 6..7 = 0.
	dst = append(dst, (order&0x3)|((tableLog&0xF)<<2))

	// Seeds (if deltaOrder > 0).
	for i := 0; i < seedCount; i++ {
		dst = binary.AppendUvarint(dst, seeds[i])
	}

	// Number of bins.
	dst = binary.AppendUvarint(dst, uint64(len(bins)))
	if len(bins) == 0 {
		return dst
	}

	if len(bins) == 1 {
		b := bins[0]
		dst = binary.AppendUvarint(dst, b.lower)
		dst = append(dst, b.offsetBits)
		if b.offsetBits > 0 {
			var ow bitWriter
			ow.reset(sc.offsetBuf)
			for i := 0; i < m; i++ {
				ow.writeBits(sc.offsets[i], b.offsetBits)
			}
			offBytes, _ := ow.finish()
			sc.offsetBuf = offBytes
			dst = append(dst, offBytes...)
		}
		return dst
	}

	// Multi-bin metadata: weight, lower, offsetBits per bin.
	for i := range bins {
		dst = binary.AppendUvarint(dst, uint64(bins[i].weight))
		dst = binary.AppendUvarint(dst, bins[i].lower)
		dst = append(dst, bins[i].offsetBits)
	}

	// 4-stream interleaved tANS encode in reverse order (i = m-1 down to 0).
	tableSize := uint16(1) << tableLog
	var states [ansStreams]uint16
	var aw ansBitWriter
	aw.reset(sc.ansBuf)

	syms := sc.symbols[:m]
	for i := m - 1; i >= 0; i-- {
		streamIdx := i & 3
		s := syms[i]
		es := sc.encSymbols[s]
		x := tableSize + states[streamIdx]
		nb := es.maxBits
		if x < es.threshold {
			nb--
		}
		if nb > 0 {
			aw.writeBits(uint64(x), nb)
		}
		x >>= nb
		states[streamIdx] = sc.encTable[es.cumWeight+(x-es.weight)]
	}
	ansBytes, ansBitLen := aw.finish()
	sc.ansBuf = ansBytes

	// Pack offsets forward LSB-first.
	var ow bitWriter
	ow.reset(sc.offsetBuf)
	offs := sc.offsets[:m]
	for i := 0; i < m; i++ {
		ob := sc.binOffBits[syms[i]]
		if ob > 0 {
			ow.writeBits(offs[i], ob)
		}
	}
	offBytes, offBitLen := ow.finish()
	sc.offsetBuf = offBytes

	// 4 initial decoder states (uint16 LE).
	for k := 0; k < ansStreams; k++ {
		dst = binary.LittleEndian.AppendUint16(dst, states[k])
	}
	dst = binary.AppendUvarint(dst, ansBitLen)
	dst = append(dst, ansBytes...)
	dst = binary.AppendUvarint(dst, offBitLen)
	dst = append(dst, offBytes...)
	return dst
}

// encodeClassicRawStream64 writes a guaranteed-bounded 1-bin fallback stream
// (deltaOrder=0, tableLog=0, numBins=1, offsetBits=maxBits) so compression
// never expands incompressible data beyond ~20 bytes.
func encodeClassicRawStream64(dst []byte, sc *ansScratch, latents []uint64, maxBits uint8) []byte {
	dst = append(dst, 0) // deltaOrder=0, tableLog=0
	if len(latents) == 0 {
		return binary.AppendUvarint(dst, 0)
	}
	dst = binary.AppendUvarint(dst, 1) // numBins=1
	dst = binary.AppendUvarint(dst, 0) // lower=0
	dst = append(dst, maxBits)         // offsetBits=maxBits
	if maxBits == 64 {
		for _, v := range latents {
			dst = binary.LittleEndian.AppendUint64(dst, v)
		}
		return dst
	}
	if maxBits == 32 {
		for _, v := range latents {
			dst = binary.LittleEndian.AppendUint32(dst, uint32(v))
		}
		return dst
	}
	var ow bitWriter
	ow.reset(sc.offsetBuf)
	for _, v := range latents {
		ow.writeBits(v, maxBits)
	}
	offBytes, _ := ow.finish()
	sc.offsetBuf = offBytes
	return append(dst, offBytes...)
}

// decodeLatentStream64 decodes one self-contained latent stream of n values
// (width maxBits = 32 or 64) into dst[:n], returning bytes consumed from src.
func decodeLatentStream64(dst []uint64, sc *ansScratch, src []byte, n int, maxBits uint8) (int, error) {
	if len(src) < 1 {
		return 0, errStreamTruncated()
	}
	pos := 0
	hdr := src[pos]
	pos++
	if hdr&0xC0 != 0 {
		return 0, errInvalidStreamFlags()
	}
	deltaOrder := hdr & 0x03
	tableLog := (hdr >> 2) & 0x0F
	if tableLog > maxANSTableLog {
		return 0, errInvalidTableLog()
	}

	var maxVal uint64
	if maxBits == 64 {
		maxVal = math.MaxUint64
	} else {
		maxVal = (uint64(1) << maxBits) - 1
	}

	seedCount := int(deltaOrder)
	if seedCount > n {
		seedCount = n
	}
	var seeds [maxDeltaOrder]uint64
	for i := 0; i < seedCount; i++ {
		v, read := binary.Uvarint(src[pos:])
		if read <= 0 {
			return 0, errStreamTruncated()
		}
		if v > maxVal {
			return 0, errValueOutOfRange()
		}
		seeds[i] = v
		pos += read
	}

	numBinsU64, read := binary.Uvarint(src[pos:])
	if read <= 0 {
		return 0, errStreamTruncated()
	}
	pos += read

	m := n - seedCount
	if m == 0 {
		if numBinsU64 != 0 || tableLog != 0 {
			return 0, errInvalidBinCount()
		}
		decodeDeltaForWidth(dst[:n], seeds, deltaOrder, maxBits)
		return pos, nil
	}
	if numBinsU64 == 0 || numBinsU64 > maxBins {
		return 0, errInvalidBinCount()
	}
	numBins := int(numBinsU64)
	body := dst[seedCount:n]

	// Single-bin fast path (no tANS stream).
	if numBins == 1 {
		if tableLog != 0 {
			return 0, errInvalidTableLog()
		}
		lower, read := binary.Uvarint(src[pos:])
		if read <= 0 {
			return 0, errStreamTruncated()
		}
		if lower > maxVal {
			return 0, errValueOutOfRange()
		}
		pos += read
		if pos >= len(src) {
			return 0, errStreamTruncated()
		}
		ob := src[pos]
		pos++
		if ob > maxBits {
			return 0, errInvalidOffsetBits()
		}
		if ob == 0 {
			for i := range body {
				body[i] = lower
			}
			decodeDeltaForWidth(dst[:n], seeds, deltaOrder, maxBits)
			return pos, nil
		}
		totalBits := uint64(m) * uint64(ob)
		byteLen := int((totalBits + 7) >> 3)
		if pos+byteLen > len(src) {
			return 0, errStreamTruncated()
		}
		offSlice := src[pos : pos+byteLen]
		pos += byteLen
		if ob == 64 && lower == 0 {
			for i := range body {
				body[i] = binary.LittleEndian.Uint64(offSlice[i*8:])
			}
		} else if ob == 32 && lower == 0 {
			for i := range body {
				body[i] = uint64(binary.LittleEndian.Uint32(offSlice[i*4:]))
			}
		} else {
			or, err := initBitReader(offSlice, totalBits)
			if err != nil {
				return 0, err
			}
			for i := range body {
				off, err := or.readBits(ob)
				if err != nil {
					return 0, err
				}
				body[i] = lower + off
			}
			if err := or.finish(); err != nil {
				return 0, err
			}
		}
		decodeDeltaForWidth(dst[:n], seeds, deltaOrder, maxBits)
		return pos, nil
	}

	// Multi-bin 4-stream interleaved tANS decode.
	if tableLog == 0 {
		return 0, errInvalidTableLog()
	}
	tableSize := 1 << tableLog
	if numBins > tableSize {
		return 0, errInvalidBinCount()
	}

	weightSum := 0
	for i := 0; i < numBins; i++ {
		w, r1 := binary.Uvarint(src[pos:])
		if r1 <= 0 {
			return 0, errStreamTruncated()
		}
		pos += r1
		if w == 0 || w > uint64(tableSize) {
			return 0, errInvalidBinWeights()
		}
		lower, r2 := binary.Uvarint(src[pos:])
		if r2 <= 0 {
			return 0, errStreamTruncated()
		}
		if lower > maxVal {
			return 0, errValueOutOfRange()
		}
		pos += r2
		if pos >= len(src) {
			return 0, errStreamTruncated()
		}
		ob := src[pos]
		pos++
		if ob > maxBits {
			return 0, errInvalidOffsetBits()
		}
		sc.binWeights[i] = uint16(w)
		sc.binLowers[i] = lower
		sc.binOffBits[i] = ob
		weightSum += int(w)
	}
	if weightSum != tableSize {
		return 0, errInvalidBinWeights()
	}

	buildANSTables(sc, numBins, tableLog, false)

	// Read 4 initial tANS states.
	if pos+ansStreams*2 > len(src) {
		return 0, errStreamTruncated()
	}
	s0 := binary.LittleEndian.Uint16(src[pos:])
	s1 := binary.LittleEndian.Uint16(src[pos+2:])
	s2 := binary.LittleEndian.Uint16(src[pos+4:])
	s3 := binary.LittleEndian.Uint16(src[pos+6:])
	pos += ansStreams * 2
	if int(s0) >= tableSize || int(s1) >= tableSize || int(s2) >= tableSize || int(s3) >= tableSize {
		return 0, errInvalidANSState()
	}

	// Read ANS bitstream header and slice.
	ansBitLen, read := binary.Uvarint(src[pos:])
	if read <= 0 {
		return 0, errStreamTruncated()
	}
	pos += read
	if ansBitLen > uint64(m)*uint64(tableLog) {
		return 0, errANSLengthMismatch()
	}
	ansByteLen := int((ansBitLen + 7) >> 3)
	if pos+ansByteLen > len(src) {
		return 0, errStreamTruncated()
	}
	ar, err := initANSBitReader(src[pos:pos+ansByteLen], ansBitLen)
	if err != nil {
		return 0, err
	}
	pos += ansByteLen

	// Read offset bitstream header and slice.
	offBitLen, read := binary.Uvarint(src[pos:])
	if read <= 0 {
		return 0, errStreamTruncated()
	}
	pos += read
	if offBitLen > uint64(m)*uint64(maxBits) {
		return 0, errOffsetLengthMismatch()
	}
	offByteLen := int((offBitLen + 7) >> 3)
	if pos+offByteLen > len(src) {
		return 0, errStreamTruncated()
	}
	or, err := initBitReader(src[pos:pos+offByteLen], offBitLen)
	if err != nil {
		return 0, err
	}
	pos += offByteLen

	// 4-way interleaved tANS + batched offset decode hot loop.
	table := sc.ansTable[:tableSize]
	lowers := &sc.binLowers
	i := 0
	for ; i+3 < m; i += 4 {
		n0 := table[s0]
		n1 := table[s1]
		n2 := table[s2]
		n3 := table[s3]

		// Refill ANS reader once for all 4 symbols (4 * max 12 = 48 bits <= 56).
		if ar.nbits < 48 {
			ar.refill()
		}
		needANS := uint(n0.bitsToRead) + uint(n1.bitsToRead) + uint(n2.bitsToRead) + uint(n3.bitsToRead)
		if ar.nbits < needANS {
			return 0, errANSTruncated()
		}
		b0 := uint16(ar.acc & ((uint64(1) << n0.bitsToRead) - 1))
		ar.acc >>= n0.bitsToRead
		b1 := uint16(ar.acc & ((uint64(1) << n1.bitsToRead) - 1))
		ar.acc >>= n1.bitsToRead
		b2 := uint16(ar.acc & ((uint64(1) << n2.bitsToRead) - 1))
		ar.acc >>= n2.bitsToRead
		b3 := uint16(ar.acc & ((uint64(1) << n3.bitsToRead) - 1))
		ar.acc >>= n3.bitsToRead
		ar.nbits -= needANS

		s0 = n0.nextStateBase + b0
		s1 = n1.nextStateBase + b1
		s2 = n2.nextStateBase + b2
		s3 = n3.nextStateBase + b3

		// Sparse zero-offset fast path: skip bitReader completely if all 4 have 0 offset bits.
		if (n0.offsetBits | n1.offsetBits | n2.offsetBits | n3.offsetBits) == 0 {
			body[i] = lowers[n0.symbol]
			body[i+1] = lowers[n1.symbol]
			body[i+2] = lowers[n2.symbol]
			body[i+3] = lowers[n3.symbol]
			continue
		}
		o0, err := or.readBits(n0.offsetBits)
		if err != nil {
			return 0, err
		}
		o1, err := or.readBits(n1.offsetBits)
		if err != nil {
			return 0, err
		}
		o2, err := or.readBits(n2.offsetBits)
		if err != nil {
			return 0, err
		}
		o3, err := or.readBits(n3.offsetBits)
		if err != nil {
			return 0, err
		}
		body[i] = lowers[n0.symbol] + o0
		body[i+1] = lowers[n1.symbol] + o1
		body[i+2] = lowers[n2.symbol] + o2
		body[i+3] = lowers[n3.symbol] + o3
	}

	// Tail (< 4 remaining values).
	states := [ansStreams]uint16{s0, s1, s2, s3}
	for ; i < m; i++ {
		streamIdx := i & 3
		node := table[states[streamIdx]]
		b, err := ar.readBits(node.bitsToRead)
		if err != nil {
			return 0, err
		}
		states[streamIdx] = node.nextStateBase + b
		var off uint64
		if node.offsetBits > 0 {
			off, err = or.readBits(node.offsetBits)
			if err != nil {
				return 0, err
			}
		}
		body[i] = lowers[node.symbol] + off
	}

	if err := ar.finish(); err != nil {
		return 0, err
	}
	if err := or.finish(); err != nil {
		return 0, err
	}
	if states[0] != 0 || states[1] != 0 || states[2] != 0 || states[3] != 0 {
		return 0, errInvalidANSFinalState()
	}

	decodeDeltaForWidth(dst[:n], seeds, deltaOrder, maxBits)
	return pos, nil
}

//go:noinline
func errStreamTruncated() error { return errors.New("pco: stream truncated") }

//go:noinline
func errInvalidStreamFlags() error { return errors.New("pco: invalid stream header flags") }

//go:noinline
func errInvalidTableLog() error { return errors.New("pco: invalid ans table log") }

//go:noinline
func errInvalidBinCount() error { return errors.New("pco: invalid bin count") }

//go:noinline
func errInvalidBinWeights() error { return errors.New("pco: invalid bin weights") }

//go:noinline
func errInvalidOffsetBits() error { return errors.New("pco: invalid bin offset bits") }

//go:noinline
func errValueOutOfRange() error { return errors.New("pco: latent value out of range") }

//go:noinline
func errInvalidANSState() error { return errors.New("pco: invalid initial ans state") }

//go:noinline
func errInvalidANSFinalState() error { return errors.New("pco: non-zero final ans state") }
