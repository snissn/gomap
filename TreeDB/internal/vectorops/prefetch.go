//go:build (amd64 || arm64) && !purego

package vectorops

import "unsafe"

// PrefetchT0 issues a hardware prefetch hint (PREFETCHT0 on amd64,
// PRFM PLDL1KEEP on arm64) for the cache line containing ptr.
//
//go:noescape
func PrefetchT0(ptr unsafe.Pointer)

// PrefetchRangeT0 issues hardware prefetch hints in 64-byte cache-line
// strides covering [ptr, ptr+n).
//
//go:noescape
func PrefetchRangeT0(ptr unsafe.Pointer, n int)

// PrefetchBytes prefetches the cache lines backing b into L1/L2 cache.
func PrefetchBytes(b []byte) {
	if len(b) == 0 {
		return
	}
	PrefetchRangeT0(unsafe.Pointer(&b[0]), len(b))
}

// PrefetchUint32Slice prefetches the cache lines backing s into L1/L2 cache.
func PrefetchUint32Slice(s []uint32) {
	if len(s) == 0 {
		return
	}
	PrefetchRangeT0(unsafe.Pointer(&s[0]), len(s)*4)
}
