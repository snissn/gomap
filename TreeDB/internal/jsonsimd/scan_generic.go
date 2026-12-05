//go:build (!amd64 && !arm64) || purego || noasm

package jsonsimd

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
	return scanStringEndScalar(b, start)
}
