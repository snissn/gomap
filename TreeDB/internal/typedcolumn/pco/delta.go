package pco

import "math/bits"

const maxDeltaOrder = 3

// chooseDeltaOrderForWidth selects consecutive delta order 0..3 for width 32 or 64.
func chooseDeltaOrderForWidth(values []uint64, maxBits uint8) uint8 {
	if maxBits == 32 {
		n := len(values)
		if n < 8 {
			return 0
		}
		sampleLen := n
		if sampleLen > 256 {
			sampleLen = 256
		}
		var buf [256]uint32
		for i := 0; i < sampleLen; i++ {
			buf[i] = uint32(values[i])
		}
		return chooseDeltaOrder32(buf[:sampleLen])
	}
	return chooseDeltaOrder64(values)
}

func encodeDeltaForWidth(values []uint64, order uint8, maxBits uint8) [maxDeltaOrder]uint64 {
	if maxBits == 32 {
		var seeds [maxDeltaOrder]uint64
		n := len(values)
		if order == 0 || n == 0 {
			return seeds
		}
		for o := 0; o < int(order) && o < n; o++ {
			seeds[o] = uint64(uint32(values[o]))
			for i := n - 1; i > o; i-- {
				values[i] = uint64(uint32(values[i]) - uint32(values[i-1]))
			}
		}
		for i := int(order); i < n; i++ {
			values[i] = uint64(uint32(values[i]) ^ signBit32)
		}
		return seeds
	}
	return encodeDelta64(values, order)
}

func decodeDeltaForWidth(values []uint64, seeds [maxDeltaOrder]uint64, order uint8, maxBits uint8) {
	if maxBits == 32 {
		n := len(values)
		if order == 0 || n == 0 {
			return
		}
		seedCount := int(order)
		if seedCount > n {
			seedCount = n
		}
		for i := 0; i < seedCount; i++ {
			values[i] = uint64(uint32(seeds[i]))
		}
		for i := seedCount; i < n; i++ {
			values[i] = uint64(uint32(values[i]) ^ signBit32)
		}
		for o := int(order) - 1; o >= 0; o-- {
			if o+1 >= n {
				continue
			}
			prefixSum64Mod32(values[o:])
		}
		return
	}
	decodeDelta64(values, seeds, order)
}

func prefixSum64Mod32(s []uint64) {
	n := len(s)
	if n <= 1 {
		return
	}
	acc := uint32(s[0])
	i := 1
	for ; i+3 < n; i += 4 {
		v0 := uint32(s[i])
		v1 := uint32(s[i+1])
		v2 := uint32(s[i+2])
		v3 := uint32(s[i+3])
		p0 := v0
		p1 := v0 + v1
		p2 := p1 + v2
		p3 := p2 + v3
		s[i] = uint64(acc + p0)
		s[i+1] = uint64(acc + p1)
		s[i+2] = uint64(acc + p2)
		s[i+3] = uint64(acc + p3)
		acc += p3
	}
	for ; i < n; i++ {
		acc += uint32(s[i])
		s[i] = uint64(acc)
	}
}

// chooseDeltaOrder64 selects consecutive delta order 0..3 on a contiguous
// sample of latents by estimating per-value centered bit-width.
func chooseDeltaOrder64(values []uint64) uint8 {
	n := len(values)
	if n < 8 {
		return 0
	}
	sampleLen := n
	if sampleLen > 256 {
		sampleLen = 256
	}
	var buf [256]uint64
	copy(buf[:sampleLen], values[:sampleLen])

	bestOrder := uint8(0)
	bestCost := estimateCenteredBits64(buf[:sampleLen])
	if bestCost == 0 {
		return 0
	}

	for order := uint8(1); order <= maxDeltaOrder; order++ {
		if sampleLen <= int(order)+2 {
			break
		}
		// Backward single-pass difference in-place.
		for i := sampleLen - 1; i >= int(order); i-- {
			buf[i] -= buf[i-1]
		}
		cost := estimateCenteredBits64(buf[order:sampleLen])
		// Require a meaningful (>3%) reduction to prefer higher delta order.
		if cost*100 < bestCost*97 {
			bestCost = cost
			bestOrder = order
		}
	}
	return bestOrder
}

func chooseDeltaOrder32(values []uint32) uint8 {
	n := len(values)
	if n < 8 {
		return 0
	}
	sampleLen := n
	if sampleLen > 256 {
		sampleLen = 256
	}
	var buf [256]uint32
	copy(buf[:sampleLen], values[:sampleLen])

	bestOrder := uint8(0)
	bestCost := estimateCenteredBits32(buf[:sampleLen])
	if bestCost == 0 {
		return 0
	}

	for order := uint8(1); order <= maxDeltaOrder; order++ {
		if sampleLen <= int(order)+2 {
			break
		}
		for i := sampleLen - 1; i >= int(order); i-- {
			buf[i] -= buf[i-1]
		}
		cost := estimateCenteredBits32(buf[order:sampleLen])
		if cost*100 < bestCost*97 {
			bestCost = cost
			bestOrder = order
		}
	}
	return bestOrder
}

// estimateCenteredBits64 estimates the average bit-width needed to encode
// values relative to their median/mean center (handling wrapping signed deltas).
func estimateCenteredBits64(values []uint64) uint64 {
	if len(values) == 0 {
		return 0
	}
	// Use values[0] as reference to keep wrapping differences centered near 0.
	ref := values[0]
	var sum uint64
	for _, v := range values {
		d := int64(v - ref)
		if d < 0 {
			d = -d
		}
		sum += uint64(bits.Len64(uint64(d)))
	}
	return (sum << 4) / uint64(len(values))
}

func estimateCenteredBits32(values []uint32) uint64 {
	if len(values) == 0 {
		return 0
	}
	ref := values[0]
	var sum uint64
	for _, v := range values {
		d := int32(v - ref)
		if d < 0 {
			d = -d
		}
		sum += uint64(bits.Len32(uint32(d)))
	}
	return (sum << 4) / uint64(len(values))
}

// encodeDelta64 applies consecutive delta encoding of the given order (1..3)
// in-place via backward single-pass differencing. It returns the extracted
// seeds (length = min(len(values), order)) and maps values[seedCount:] to
// order-preserving unsigned latents via XOR with signBit64.
func encodeDelta64(values []uint64, order uint8) [maxDeltaOrder]uint64 {
	var seeds [maxDeltaOrder]uint64
	n := len(values)
	if order == 0 || n == 0 {
		return seeds
	}
	for o := 0; o < int(order) && o < n; o++ {
		seeds[o] = values[o]
		for i := n - 1; i > o; i-- {
			values[i] -= values[i-1]
		}
	}
	for i := int(order); i < n; i++ {
		values[i] ^= signBit64
	}
	return seeds
}

func encodeDelta32(values []uint32, order uint8) [maxDeltaOrder]uint32 {
	var seeds [maxDeltaOrder]uint32
	n := len(values)
	if order == 0 || n == 0 {
		return seeds
	}
	for o := 0; o < int(order) && o < n; o++ {
		seeds[o] = values[o]
		for i := n - 1; i > o; i-- {
			values[i] -= values[i-1]
		}
	}
	for i := int(order); i < n; i++ {
		values[i] ^= signBit32
	}
	return seeds
}

// decodeDelta64 restores consecutive delta-encoded values in-place using a
// 4-way unrolled prefix sum. On entry, values[order:n] hold the order-preserving
// unsigned delta latents (XORed with signBit64), and seeds[0:min(n,order)] hold
// the initial seed states.
func decodeDelta64(values []uint64, seeds [maxDeltaOrder]uint64, order uint8) {
	n := len(values)
	if order == 0 || n == 0 {
		return
	}
	seedCount := int(order)
	if seedCount > n {
		seedCount = n
	}
	for i := 0; i < seedCount; i++ {
		values[i] = seeds[i]
	}
	for i := seedCount; i < n; i++ {
		values[i] ^= signBit64
	}
	// Apply prefix sum passes from highest order down to 1.
	for o := int(order) - 1; o >= 0; o-- {
		if o+1 >= n {
			continue
		}
		prefixSum64(values[o:])
	}
}

func decodeDelta32(values []uint32, seeds [maxDeltaOrder]uint32, order uint8) {
	n := len(values)
	if order == 0 || n == 0 {
		return
	}
	seedCount := int(order)
	if seedCount > n {
		seedCount = n
	}
	for i := 0; i < seedCount; i++ {
		values[i] = seeds[i]
	}
	for i := seedCount; i < n; i++ {
		values[i] ^= signBit32
	}
	for o := int(order) - 1; o >= 0; o-- {
		if o+1 >= n {
			continue
		}
		prefixSum32(values[o:])
	}
}

// prefixSum64 computes in-place inclusive prefix sums using 4-way grouped
// parallel accumulation to break loop-carried latency chains.
func prefixSum64(s []uint64) {
	n := len(s)
	if n <= 1 {
		return
	}
	acc := s[0]
	i := 1
	for ; i+3 < n; i += 4 {
		v0 := s[i]
		v1 := s[i+1]
		v2 := s[i+2]
		v3 := s[i+3]
		p0 := v0
		p1 := v0 + v1
		p2 := p1 + v2
		p3 := p2 + v3
		s[i] = acc + p0
		s[i+1] = acc + p1
		s[i+2] = acc + p2
		s[i+3] = acc + p3
		acc += p3
	}
	for ; i < n; i++ {
		acc += s[i]
		s[i] = acc
	}
}

// prefixSum32 computes in-place inclusive prefix sums using 4-way grouped
// parallel accumulation.
func prefixSum32(s []uint32) {
	n := len(s)
	if n <= 1 {
		return
	}
	acc := s[0]
	i := 1
	for ; i+3 < n; i += 4 {
		v0 := s[i]
		v1 := s[i+1]
		v2 := s[i+2]
		v3 := s[i+3]
		p0 := v0
		p1 := v0 + v1
		p2 := p1 + v2
		p3 := p2 + v3
		s[i] = acc + p0
		s[i+1] = acc + p1
		s[i+2] = acc + p2
		s[i+3] = acc + p3
		acc += p3
	}
	for ; i < n; i++ {
		acc += s[i]
		s[i] = acc
	}
}
