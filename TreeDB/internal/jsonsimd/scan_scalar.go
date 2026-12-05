package jsonsimd

// scanStringEndScalar is the scalar reference implementation of ScanStringEnd.
// It scans b starting at start and returns the index of the first byte that is
// '"', '\\', or < 0x20, or len(b) if none is found.
func scanStringEndScalar(b []byte, start int) int {
	for i := start; i < len(b); i++ {
		c := b[i]
		if c == '"' || c == '\\' || c < 0x20 {
			return i
		}
	}
	return len(b)
}
