package vectorops

import (
	"errors"
	"fmt"
	"hash/fnv"
	"math"
	"math/bits"
	"sync"
)

const (
	// FWHTRotationName is the canonical rotation identifier recorded in SQ4
	// quantized asset metadata and schema hashes.
	FWHTRotationName = "dc_preserving_perm_fwht2_exact_v1"

	// DefaultFWHTRotationSeed is the deterministic default seed for the 2-round
	// exact-dimension orthogonal FWHT rotation used by SQ4 quantization.
	// ASCII "sq4fwht\x01".
	DefaultFWHTRotationSeed uint64 = 0x7371346677687401

	// fwhtMaxEqualBlockLen caps the block size when decomposing dimensions with
	// a large power-of-2 divisor (e.g., 768 -> 3x256, 1536 -> 6x256) so each
	// FWHT block stays L1-resident and fast while the cross-block permutation
	// mixes all blocks between rounds.
	fwhtMaxEqualBlockLen = 256

	// fwhtMinEqualBlockLen is the minimum power-of-2 divisor for equal-block
	// decomposition (e.g., 192 -> 3x64, 384 -> 3x128, 768 -> 3x256).
	fwhtMinEqualBlockLen = 64

	// fwhtStackScratchLimit is the max dimension using a stack-allocated
	// scratch buffer inside Rotate/InverseRotate when the caller does not
	// supply a temporary buffer (2048 * 4 = 8 KiB on stack, 0 heap allocs).
	fwhtStackScratchLimit = 2048
)

var (
	// ErrInvalidFWHTDimensions reports a non-positive vector dimension.
	ErrInvalidFWHTDimensions = errors.New("vectorops: fwht rotation dimensions must be positive")
)

var fwhtScratchPool = sync.Pool{
	New: func() any {
		return new([]float32)
	},
}

// SQ4FWHTConfig describes the durable codec config identity for FWHT-rotated
// asymmetric SQ4 quantization.
type SQ4FWHTConfig struct {
	Seed uint64
}

// DefaultSQ4FWHTConfig returns the stable default SQ4 FWHT rotation config.
func DefaultSQ4FWHTConfig() SQ4FWHTConfig {
	return SQ4FWHTConfig{Seed: DefaultFWHTRotationSeed}
}

// CanonicalBytes returns the stable ASCII representation of the SQ4 FWHT
// rotation configuration used for manifest config comparison and schema hashing.
func (c SQ4FWHTConfig) CanonicalBytes() []byte {
	return []byte(fmt.Sprintf(
		"codec=sq4\nversion=1\nquantizer=asymmetric_minmax\nrotation=%s\nseed=0x%016x\n",
		FWHTRotationName,
		c.Seed,
	))
}

// Hash64 returns the FNV-1a 64-bit hash of CanonicalBytes.
func (c SQ4FWHTConfig) Hash64() uint64 {
	h := fnv.New64a()
	_, _ = h.Write(c.CanonicalBytes())
	return h.Sum64()
}

// FWHTRotationPlan is an immutable, goroutine-safe plan for a 2-round
// exact-dimension, DC-preserving orthogonal Fast Walsh-Hadamard Transform:
//
//	Q = H · P · S · H
//
// where:
//   - H is a block-diagonal normalized Walsh-Hadamard transform over a
//     power-of-2 partition of [0, D) (symmetric and orthogonal: H^T = H, H^2 = I),
//   - S is a diagonal ±1 sign-flip matrix with S[blockStart] = +1 on each
//     block's DC bin and deterministic random ±1 on all AC bins (orthogonal),
//   - P is a deterministic cross-block permutation on [0, D) that fixes each
//     block's DC bin and randomly permutes all AC bins across all blocks
//     (orthogonal).
//
// Because every factor is strictly orthogonal, Q^T Q = I_D for any dimension
// D >= 1 with zero padding bytes, preserving exact inner products and exact
// L2 distances. Moreover, Q · 1 = 1 (exact DC preservation), so any constant
// mean shift μ·1 is preserved intact and absorbed for free by asymmetric
// [min, max] SQ4 quantization while sparse high-magnitude outlier dimensions
// are spread uniformly across all D coordinates.
type FWHTRotationPlan struct {
	dims             int
	seed             uint64
	blocks           []int
	perm             []int
	combinedScale    []float32 // s[perm[i]] / sqrt(blockLen(perm[i]) * blockLen(i))
	combinedScale64  []float64 // float64 copy for overflow-free fallback on large finite vectors
	safeF32LimitBits uint32    // max |x| float32 bits guaranteed not to overflow unnormalized f32 FWHT
}

// NewFWHTRotationPlan builds a deterministic, immutable 2-round exact-dimension
// DC-preserving orthogonal FWHT rotation plan for dims >= 1.
func NewFWHTRotationPlan(dims int, seed uint64) (*FWHTRotationPlan, error) {
	if dims <= 0 {
		return nil, fmt.Errorf("%w: got %d", ErrInvalidFWHTDimensions, dims)
	}
	blocks := fwhtBlockDecomposition(dims)
	rng := fwhtSplitMix64{state: fwhtRotationSeed(seed, dims)}

	blockLenOf := make([]int, dims)
	isDC := make([]bool, dims)
	acIndices := make([]int, 0, dims-len(blocks))
	off := 0
	for _, blk := range blocks {
		isDC[off] = true
		for i := 0; i < blk; i++ {
			blockLenOf[off+i] = blk
			if i > 0 {
				acIndices = append(acIndices, off+i)
			}
		}
		off += blk
	}

	signs := make([]float64, dims)
	for i := 0; i < dims; i++ {
		if isDC[i] {
			signs[i] = 1.0
		} else if rng.next()&1 == 0 {
			signs[i] = 1.0
		} else {
			signs[i] = -1.0
		}
	}

	// Build permutation P that fixes each block's DC bin and randomly permutes
	// all AC bins across all blocks via Fisher-Yates.
	perm := make([]int, dims)
	for i := 0; i < dims; i++ {
		perm[i] = i
	}
	for i := len(acIndices) - 1; i > 0; i-- {
		j := int(rng.next() % uint64(i+1))
		ai, aj := acIndices[i], acIndices[j]
		perm[ai], perm[aj] = perm[aj], perm[ai]
	}

	combinedScale := make([]float32, dims)
	combinedScale64 := make([]float64, dims)
	maxBlockLen := 1
	for _, blk := range blocks {
		if blk > maxBlockLen {
			maxBlockLen = blk
		}
	}
	for i := 0; i < dims; i++ {
		srcIdx := perm[i]
		denom := math.Sqrt(float64(blockLenOf[srcIdx]) * float64(blockLenOf[i]))
		s64 := signs[srcIdx] / denom
		combinedScale64[i] = s64
		combinedScale[i] = float32(s64)
	}
	// Unnormalized butterfly sums amplify magnitude by at most maxBlockLen.
	// Guard with a 4x safety margin so neither Round 1 nor Round 2 can overflow
	// float32; inputs exceeding this threshold use the exact float64 fallback.
	safeF32Limit := float32(math.MaxFloat32 / (4.0 * float64(maxBlockLen)))

	return &FWHTRotationPlan{
		dims:             dims,
		seed:             seed,
		blocks:           blocks,
		perm:             perm,
		combinedScale:    combinedScale,
		combinedScale64:  combinedScale64,
		safeF32LimitBits: math.Float32bits(safeF32Limit),
	}, nil
}

// Dimensions returns the exact vector dimension D of the plan.
func (p *FWHTRotationPlan) Dimensions() int {
	if p == nil {
		return 0
	}
	return p.dims
}

// Seed returns the deterministic seed used to construct the plan.
func (p *FWHTRotationPlan) Seed() uint64 {
	if p == nil {
		return 0
	}
	return p.seed
}

// Blocks returns a copy of the power-of-2 block lengths covering [0, D).
func (p *FWHTRotationPlan) Blocks() []int {
	if p == nil {
		return nil
	}
	out := make([]int, len(p.blocks))
	copy(out, p.blocks)
	return out
}

// Rotate computes dst = Q * src where Q = H * P * S * H.
// dst and src may alias. tmp is optional scratch of length >= D; when nil or
// too short, Rotate uses a tiered stack buffer for D <= 2048 (0 heap allocs)
// and a pooled buffer for larger D.
func (p *FWHTRotationPlan) Rotate(dst, src, tmp []float32) {
	if p == nil {
		panic("vectorops: nil FWHTRotationPlan")
	}
	n := p.dims
	if len(dst) < n || len(src) < n {
		panic("vectorops: FWHTRotationPlan.Rotate slice shorter than dimensions")
	}
	dst = dst[:n]
	src = src[:n]

	if fwhtNeedsFloat64(src, p.safeF32LimitBits) {
		p.rotateFloat64(dst, src)
		return
	}

	if len(tmp) >= n {
		p.rotateCore(dst, src, tmp[:n])
		return
	}
	switch {
	case n <= 256:
		var stackBuf [256]float32
		p.rotateCore(dst, src, stackBuf[:n])
		return
	case n <= 1024:
		var stackBuf [1024]float32
		p.rotateCore(dst, src, stackBuf[:n])
		return
	case n <= fwhtStackScratchLimit:
		var stackBuf [fwhtStackScratchLimit]float32
		p.rotateCore(dst, src, stackBuf[:n])
		return
	}
	pooledPtr := fwhtScratchPool.Get().(*[]float32)
	buf := *pooledPtr
	if cap(buf) < n {
		buf = make([]float32, n)
	} else {
		buf = buf[:n]
	}
	p.rotateCore(dst, src, buf)
	*pooledPtr = buf
	fwhtScratchPool.Put(pooledPtr)
}

func (p *FWHTRotationPlan) rotateCore(dst, src, tmp []float32) {
	n := p.dims
	// Round 1: tmp = H_raw(src)
	copy(tmp, src)
	off := 0
	for _, blk := range p.blocks {
		fwhtInPlaceFloat32(tmp[off : off+blk])
		off += blk
	}

	// Cross-block AC permutation P + sign flip S + fused 1/sqrt(L_src * L_dst)
	perm := p.perm
	scale := p.combinedScale
	_ = dst[n-1]
	_ = perm[n-1]
	_ = scale[n-1]
	for i := 0; i < n; i++ {
		dst[i] = tmp[perm[i]] * scale[i]
	}

	// Round 2: dst = H_raw(dst) = H * P * S * H * src
	off = 0
	for _, blk := range p.blocks {
		fwhtInPlaceFloat32(dst[off : off+blk])
		off += blk
	}
}

// RotateInPlace overwrites v[:D] with Q * v[:D] using zero heap allocations
// for all D <= 2048.
func (p *FWHTRotationPlan) RotateInPlace(v []float32) {
	p.Rotate(v, v, nil)
}

// InverseRotate computes dst = Q^T * src where Q^T = H * S * P^{-1} * H.
// dst and src may alias. tmp is optional scratch of length >= D.
func (p *FWHTRotationPlan) InverseRotate(dst, src, tmp []float32) {
	if p == nil {
		panic("vectorops: nil FWHTRotationPlan")
	}
	n := p.dims
	if len(dst) < n || len(src) < n {
		panic("vectorops: FWHTRotationPlan.InverseRotate slice shorter than dimensions")
	}
	dst = dst[:n]
	src = src[:n]

	if fwhtNeedsFloat64(src, p.safeF32LimitBits) {
		p.inverseRotateFloat64(dst, src)
		return
	}

	if len(tmp) >= n {
		p.inverseRotateCore(dst, src, tmp[:n])
		return
	}
	switch {
	case n <= 256:
		var stackBuf [256]float32
		p.inverseRotateCore(dst, src, stackBuf[:n])
		return
	case n <= 1024:
		var stackBuf [1024]float32
		p.inverseRotateCore(dst, src, stackBuf[:n])
		return
	case n <= fwhtStackScratchLimit:
		var stackBuf [fwhtStackScratchLimit]float32
		p.inverseRotateCore(dst, src, stackBuf[:n])
		return
	}
	pooledPtr := fwhtScratchPool.Get().(*[]float32)
	buf := *pooledPtr
	if cap(buf) < n {
		buf = make([]float32, n)
	} else {
		buf = buf[:n]
	}
	p.inverseRotateCore(dst, src, buf)
	*pooledPtr = buf
	fwhtScratchPool.Put(pooledPtr)
}

func (p *FWHTRotationPlan) inverseRotateCore(dst, src, tmp []float32) {
	n := p.dims
	// Step 1: tmp = H_raw(src)
	copy(tmp, src)
	off := 0
	for _, blk := range p.blocks {
		fwhtInPlaceFloat32(tmp[off : off+blk])
		off += blk
	}

	// Step 2: dst = S * P^{-1} * H * src (with fused 1/sqrt(L_src * L_dst))
	perm := p.perm
	scale := p.combinedScale
	_ = tmp[n-1]
	_ = perm[n-1]
	_ = scale[n-1]
	_ = dst[n-1]
	for i := 0; i < n; i++ {
		dst[perm[i]] = tmp[i] * scale[i]
	}

	// Step 3: dst = H_raw(dst) = H * S * P^{-1} * H * src
	off = 0
	for _, blk := range p.blocks {
		fwhtInPlaceFloat32(dst[off : off+blk])
		off += blk
	}
}

// InverseRotateInPlace overwrites v[:D] with Q^T * v[:D] using zero heap
// allocations for all D <= 2048.
func (p *FWHTRotationPlan) InverseRotateInPlace(v []float32) {
	p.InverseRotate(v, v, nil)
}

func fwhtNeedsFloat64(src []float32, limitBits uint32) bool {
	n := len(src)
	i := 0
	for ; i+3 < n; i += 4 {
		b0 := math.Float32bits(src[i]) & 0x7fffffff
		b1 := math.Float32bits(src[i+1]) & 0x7fffffff
		b2 := math.Float32bits(src[i+2]) & 0x7fffffff
		b3 := math.Float32bits(src[i+3]) & 0x7fffffff
		if b0 > limitBits || b1 > limitBits || b2 > limitBits || b3 > limitBits {
			return true
		}
	}
	for ; i < n; i++ {
		if math.Float32bits(src[i])&0x7fffffff > limitBits {
			return true
		}
	}
	return false
}

func (p *FWHTRotationPlan) rotateFloat64(dst, src []float32) {
	n := p.dims
	var tmp64, out64 []float64
	if n <= fwhtStackScratchLimit {
		var tmpBuf [fwhtStackScratchLimit]float64
		var outBuf [fwhtStackScratchLimit]float64
		tmp64 = tmpBuf[:n]
		out64 = outBuf[:n]
	} else {
		tmp64 = make([]float64, n)
		out64 = make([]float64, n)
	}
	for i := 0; i < n; i++ {
		tmp64[i] = float64(src[i])
	}
	off := 0
	for _, blk := range p.blocks {
		fwhtInPlaceFloat64(tmp64[off : off+blk])
		off += blk
	}
	perm := p.perm
	scale := p.combinedScale64
	for i := 0; i < n; i++ {
		out64[i] = tmp64[perm[i]] * scale[i]
	}
	off = 0
	for _, blk := range p.blocks {
		fwhtInPlaceFloat64(out64[off : off+blk])
		off += blk
	}
	for i := 0; i < n; i++ {
		dst[i] = float32(out64[i])
	}
}

func (p *FWHTRotationPlan) inverseRotateFloat64(dst, src []float32) {
	n := p.dims
	var tmp64, out64 []float64
	if n <= fwhtStackScratchLimit {
		var tmpBuf [fwhtStackScratchLimit]float64
		var outBuf [fwhtStackScratchLimit]float64
		tmp64 = tmpBuf[:n]
		out64 = outBuf[:n]
	} else {
		tmp64 = make([]float64, n)
		out64 = make([]float64, n)
	}
	for i := 0; i < n; i++ {
		tmp64[i] = float64(src[i])
	}
	off := 0
	for _, blk := range p.blocks {
		fwhtInPlaceFloat64(tmp64[off : off+blk])
		off += blk
	}
	perm := p.perm
	scale := p.combinedScale64
	for i := 0; i < n; i++ {
		out64[perm[i]] = tmp64[i] * scale[i]
	}
	off = 0
	for _, blk := range p.blocks {
		fwhtInPlaceFloat64(out64[off : off+blk])
		off += blk
	}
	for i := 0; i < n; i++ {
		dst[i] = float32(out64[i])
	}
}

func fwhtInPlaceFloat64(v []float64) {
	n := len(v)
	if n <= 1 {
		return
	}
	for width := 1; width < n; width <<= 1 {
		step := width << 1
		for start := 0; start < n; start += step {
			lo := v[start : start+width]
			hi := v[start+width : start+step]
			_ = lo[width-1]
			_ = hi[width-1]
			for i := 0; i < width; i++ {
				a := lo[i]
				b := hi[i]
				lo[i] = a + b
				hi[i] = a - b
			}
		}
	}
}

// fwhtBlockDecomposition partitions [0, dims) into power-of-2 block lengths:
//   - Pure powers of 2 -> single block [dims]
//   - Multiples of a power of 2 >= 64 -> equal blocks of min(lowBit, 256)
//     (e.g., 192 -> 3x64, 384 -> 3x128, 768 -> 3x256, 1536 -> 6x256)
//   - All other dimensions -> greedy largest power-of-2 blocks covering [0, dims)
//     (e.g., 7 -> [4,2,1], 33 -> [32,1], 777 -> [512,256,8,1])
func fwhtBlockDecomposition(dims int) []int {
	if dims&(dims-1) == 0 {
		return []int{dims}
	}
	lowBit := dims & -dims
	if lowBit >= fwhtMinEqualBlockLen {
		blk := lowBit
		if blk > fwhtMaxEqualBlockLen {
			blk = fwhtMaxEqualBlockLen
		}
		count := dims / blk
		blocks := make([]int, count)
		for i := range blocks {
			blocks[i] = blk
		}
		return blocks
	}
	blocks := make([]int, 0, bits.OnesCount(uint(dims)))
	for rem := dims; rem > 0; {
		blk := 1 << (bits.Len(uint(rem)) - 1)
		blocks = append(blocks, blk)
		rem -= blk
	}
	return blocks
}

// fwhtInPlaceFloat32 computes the unnormalized in-place Walsh-Hadamard
// transform on a power-of-2 length float32 slice.
func fwhtInPlaceFloat32(v []float32) {
	n := len(v)
	if n <= 1 {
		return
	}
	if n == 2 {
		a, b := v[0], v[1]
		v[0] = a + b
		v[1] = a - b
		return
	}

	// Combined radix-4 stage for width=1 and width=2 (halves memory traffic).
	for i := 0; i < n; i += 4 {
		x0, x1, x2, x3 := v[i], v[i+1], v[i+2], v[i+3]
		a0, a1 := x0+x1, x0-x1
		a2, a3 := x2+x3, x2-x3
		v[i] = a0 + a2
		v[i+1] = a1 + a3
		v[i+2] = a0 - a2
		v[i+3] = a1 - a3
	}

	// Combined radix-4 stages for (width, 2*width) while 4*width <= n.
	// Cuts memory loads/stores and loop overhead in half vs radix-2.
	width := 4
	for ; width<<2 <= n; width <<= 2 {
		step := width << 2
		for start := 0; start < n; start += step {
			s0 := v[start : start+width]
			s1 := v[start+width : start+2*width]
			s2 := v[start+2*width : start+3*width]
			s3 := v[start+3*width : start+step]
			_ = s0[width-1]
			_ = s1[width-1]
			_ = s2[width-1]
			_ = s3[width-1]
			for i := 0; i < width; i++ {
				x0, x1, x2, x3 := s0[i], s1[i], s2[i], s3[i]
				a0, a1 := x0+x1, x0-x1
				a2, a3 := x2+x3, x2-x3
				s0[i] = a0 + a2
				s1[i] = a1 + a3
				s2[i] = a0 - a2
				s3[i] = a1 - a3
			}
		}
	}

	// Optional final radix-2 stage when log2(n) is odd (e.g., n=8, 32, 128, 512).
	if width < n {
		step := width << 1
		for start := 0; start < n; start += step {
			lo := v[start : start+width]
			hi := v[start+width : start+step]
			_ = lo[width-1]
			_ = hi[width-1]
			for i := 0; i < width; i++ {
				a := lo[i]
				b := hi[i]
				lo[i] = a + b
				hi[i] = a - b
			}
		}
	}
}

type fwhtSplitMix64 struct{ state uint64 }

func (s *fwhtSplitMix64) next() uint64 {
	s.state += 0x9e3779b97f4a7c15
	z := s.state
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}

func fwhtRotationSeed(seed uint64, dims int) uint64 {
	z := seed ^ 0x51a7c3d9e1b4f205
	z ^= uint64(dims) * 0x9e3779b97f4a7c15
	z ^= bits.RotateLeft64(uint64(dims)*0xbf58476d1ce4e5b9, 23)
	return z
}
