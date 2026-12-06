package vectorops

const dotInt8MaxChunkDims = 65536

// DotInt8 computes the exact signed integer dot product over the shared prefix
// of a and b, returning the result in int64 without intermediate overflow.
func DotInt8(a, b []int8) int64 {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	if n == 0 {
		return 0
	}
	return dotInt8(a[:n], b[:n])
}

// DotInt8Implementation identifies the active DotInt8 backend.
func DotInt8Implementation() string { return dotInt8Implementation }

// DotInt8OptimizedAvailable reports whether this build includes a platform SIMD
// backend for DotInt8.
func DotInt8OptimizedAvailable() bool { return dotInt8OptimizedAvailable }

func dotInt8Scalar(a, b []int8) int64 {
	var sum int64
	for i, v := range a {
		sum += int64(v) * int64(b[i])
	}
	return sum
}
