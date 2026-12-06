//go:build arm64 && !purego

package vectorops

import "golang.org/x/sys/cpu"

var (
	dotInt8ARM64SDOTAvailable = cpu.ARM64.HasASIMDDP
	dotInt8Implementation     = dotInt8ImplementationARM64()
)

const dotInt8OptimizedAvailable = true

func dotInt8ImplementationARM64() string {
	if dotInt8ARM64SDOTAvailable {
		return "arm64_sdot"
	}
	return "arm64_neon"
}

const dotInt8ARM64MinDims = 16

func dotInt8(a, b []int8) int64 {
	if len(a) < dotInt8ARM64MinDims {
		return dotInt8Scalar(a, b)
	}
	var sum int64
	if dotInt8ARM64SDOTAvailable {
		for len(a) >= dotInt8ARM64MinDims {
			chunk := len(a)
			if chunk > dotInt8MaxChunkDims {
				chunk = dotInt8MaxChunkDims
			}
			sum += dotInt8ARM64SDOT(a[:chunk], b[:chunk])
			a = a[chunk:]
			b = b[chunk:]
		}
		if len(a) > 0 {
			sum += dotInt8Scalar(a, b)
		}
		return sum
	}
	for len(a) >= dotInt8ARM64MinDims {
		chunk := len(a)
		if chunk > dotInt8MaxChunkDims {
			chunk = dotInt8MaxChunkDims
		}
		sum += dotInt8ARM64NEON(a[:chunk], b[:chunk])
		a = a[chunk:]
		b = b[chunk:]
	}
	if len(a) > 0 {
		sum += dotInt8Scalar(a, b)
	}
	return sum
}

func dotInt8ARM64SDOT(a, b []int8) int64
func dotInt8ARM64NEON(a, b []int8) int64
