//go:build !linux && !darwin

package collections

func detectHostMemoryBytes() int64 {
	return 0
}
