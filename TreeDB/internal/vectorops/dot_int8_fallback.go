//go:build purego || (!amd64 && !arm64)

package vectorops

const (
	dotInt8Implementation     = "scalar_portable"
	dotInt8OptimizedAvailable = false
)

func dotInt8(a, b []int8) int64 {
	return dotInt8Scalar(a, b)
}
