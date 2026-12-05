//go:build amd64 && !purego && !noasm

package jsonsimd

import "github.com/klauspost/cpuid/v2"

var useAVX2 = cpuid.CPU.Supports(cpuid.AVX2)

//go:noescape
func scanStringEndAVX2(ptr *byte, n int) int

// ScanStringEnd scans b starting at start (inside a JSON string, after the
// opening '"') and returns the index of the first byte equal to '"', '\\', or
// < 0x20, or len(b) if none is found.
func ScanStringEnd(b []byte, start int) int {
	if start < 0 {
		start = 0
	}
	if start >= len(b) {
		return len(b)
	}
	if useAVX2 && len(b)-start >= 16 {
		return start + scanStringEndAVX2(&b[start], len(b)-start)
	}
	return scanStringEndScalar(b, start)
}
