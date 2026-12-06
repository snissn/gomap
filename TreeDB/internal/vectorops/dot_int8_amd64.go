//go:build amd64 && !purego

package vectorops

import "golang.org/x/sys/cpu"

var (
	dotInt8AMD64AVX512VNNIAvailable = cpu.X86.HasAVX2 && cpu.X86.HasAVX512F && cpu.X86.HasAVX512BW && cpu.X86.HasAVX512DQ && cpu.X86.HasAVX512VL && cpu.X86.HasAVX512VNNI
	dotInt8AMD64AVX2Available       = cpu.X86.HasAVX2
	dotInt8Implementation           = dotInt8ImplementationAMD64()
	dotInt8OptimizedAvailable       = dotInt8AMD64AVX512VNNIAvailable || dotInt8AMD64AVX2Available
)

func dotInt8ImplementationAMD64() string {
	if dotInt8AMD64AVX512VNNIAvailable {
		return "amd64_avx512_vnni"
	}
	if dotInt8AMD64AVX2Available {
		return "amd64_avx2"
	}
	return "scalar_portable"
}

const (
	dotInt8AMD64MinDims           = 16
	dotInt8AMD64AVX512VNNIMinDims = 32
)

func dotInt8(a, b []int8) int64 {
	if len(a) < dotInt8AMD64MinDims || !dotInt8OptimizedAvailable {
		return dotInt8Scalar(a, b)
	}
	var sum int64
	if dotInt8AMD64AVX512VNNIAvailable && len(a) >= dotInt8AMD64AVX512VNNIMinDims {
		for len(a) >= dotInt8AMD64AVX512VNNIMinDims {
			chunk := len(a)
			if chunk > dotInt8MaxChunkDims {
				chunk = dotInt8MaxChunkDims
			}
			sum += dotInt8AMD64AVX512VNNI(a[:chunk], b[:chunk])
			a = a[chunk:]
			b = b[chunk:]
		}
		if len(a) > 0 {
			sum += dotInt8Scalar(a, b)
		}
		return sum
	}
	for len(a) >= dotInt8AMD64MinDims {
		chunk := len(a)
		if chunk > dotInt8MaxChunkDims {
			chunk = dotInt8MaxChunkDims
		}
		sum += dotInt8AMD64AVX2(a[:chunk], b[:chunk])
		a = a[chunk:]
		b = b[chunk:]
	}
	if len(a) > 0 {
		sum += dotInt8Scalar(a, b)
	}
	return sum
}

func dotInt8AMD64AVX2(a, b []int8) int64
func dotInt8AMD64AVX512VNNI(a, b []int8) int64
