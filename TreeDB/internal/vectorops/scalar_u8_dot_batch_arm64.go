//go:build arm64 && !purego

package vectorops

import (
	"runtime"

	"golang.org/x/sys/cpu"
)

// All Apple Silicon (darwin/arm64) CPUs implement ARMv8.4-A+ including
// FEAT_DotProd (SDOT), even when golang.org/x/sys/cpu does not populate
// cpu.ARM64.HasASIMDDP on darwin/arm64.
var dotScalarU8CenteredIndexedARM64SDOTAvailable = cpu.ARM64.HasASIMDDP || runtime.GOOS == "darwin"

var scalarU8DotBatchImplementation = scalarU8DotBatchImplementationARM64()

func scalarU8DotBatchImplementationARM64() string {
	if dotScalarU8CenteredIndexedARM64SDOTAvailable {
		return "indexed_arm64_sdot"
	}
	return "indexed_arm64_neon"
}

const scalarU8DotBatchOptimizedAvailable = true

const (
	dotScalarU8CenteredIndexedARM64MinDims = 16
	dotScalarU8CenteredIndexedARM64MinRows = 1
	// The bounded int32-accumulation kernel sums at most ceil(dims/32) products
	// per vector lane. Each q*row product is bounded by 255*255, so this conservative
	// limit keeps per-lane raw sums below int32 max while covering TreeDB's common
	// 128/256/768-dimensional vector-search shapes.
	dotScalarU8CenteredIndexedARM64Int32MaxDims = 32768
)

func dotScalarU8CenteredIndexedOptimizedEligible(rows, dims int) bool {
	return rows >= dotScalarU8CenteredIndexedARM64MinRows && dims >= dotScalarU8CenteredIndexedARM64MinDims
}

func dotScalarU8CenteredIndexedPreparedByteEligible(dims int) bool {
	return dotScalarU8CenteredIndexedARM64SDOTAvailable && dims >= dotScalarU8CenteredIndexedARM64MinDims && dims <= dotScalarU8CenteredIndexedARM64Int32MaxDims
}

func dotScalarU8CenteredIndexedPreparedByte(dst []int64, codes []byte, queryHalf []int8, rowByteSums []uint32, rowIDs []uint32, dims int, rows int, querySum int64) {
	dotScalarU8CenteredIndexedARM64SDOT(dst, codes, queryHalf, rowByteSums, rowIDs, dims, rows, querySum)
}

func scalarU8CenteredDot(query ScalarU8CenteredQuery, row []byte) int64 {
	dims := len(row)
	if dims < dotScalarU8CenteredIndexedARM64MinDims || dims > dotScalarU8CenteredIndexedARM64Int32MaxDims {
		return scalarU8CenteredDotScalar(query, row)
	}
	return scalarU8CenteredDotARM64Int32(row, query.values, query.CenteredSum())
}

// DotScalarU8CenteredIndexed writes integer dot products for row-major scalar_u8
// code rows selected by rowIDs against a pre-centered scalar_u8 query. Supported
// arm64 builds use a NEON-backed indexed-row kernel for sufficiently large
// tiles. Tiny/short shapes use the portable scalar fallback. Invalid shapes
// leave dst unchanged and return Invalid=true.
func DotScalarU8CenteredIndexed(dst []int64, codes []byte, query ScalarU8CenteredQuery, rowIDs []uint32, dims int) ScalarU8DotBatchStatus {
	rows := dotScalarU8CenteredIndexedRows(dst, rowIDs)
	if rows == 0 {
		return ScalarU8DotBatchStatus{}
	}
	if !dotScalarU8CenteredIndexedShapeOK(codes, query, rowIDs, dims, rows) {
		return scalarU8DotBatchInvalidStatus()
	}
	if !dotScalarU8CenteredIndexedOptimizedEligible(rows, dims) {
		dotScalarU8CenteredIndexedScalar(dst, codes, query, rowIDs, dims, rows)
		return scalarU8DotBatchStatus(rows, false)
	}
	queryValues := query.values[:dims]
	querySum := query.CenteredSum()
	if dims <= dotScalarU8CenteredIndexedARM64Int32MaxDims {
		if dotScalarU8CenteredIndexedARM64SDOTAvailable && rows >= 4 {
			dotScalarU8CenteredIndexedARM64SDOTInt16(dst, codes, queryValues, rowIDs, dims, rows, querySum)
		} else {
			dotScalarU8CenteredIndexedARM64Int32(dst, codes, queryValues, rowIDs, dims, rows, querySum)
		}
	} else {
		dotScalarU8CenteredIndexedARM64(dst, codes, queryValues, rowIDs, dims, rows, querySum)
	}
	return scalarU8DotBatchStatus(rows, true)
}

// DotScalarU8CenteredIndexedPrevalidated is the trusted-call variant of
// DotScalarU8CenteredIndexed for hot paths that already proved every row ID is
// within the row-major code payload. It still validates the basic slice/query
// shape but deliberately skips the per-call rowID bounds scan.
func DotScalarU8CenteredIndexedPrevalidated(dst []int64, codes []byte, query ScalarU8CenteredQuery, rowIDs []uint32, dims int) ScalarU8DotBatchStatus {
	rows := dotScalarU8CenteredIndexedRows(dst, rowIDs)
	if rows == 0 {
		return ScalarU8DotBatchStatus{}
	}
	if !dotScalarU8CenteredIndexedBasicShapeOK(codes, query, dims, rows) {
		return scalarU8DotBatchInvalidStatus()
	}
	if !dotScalarU8CenteredIndexedOptimizedEligible(rows, dims) {
		dotScalarU8CenteredIndexedScalar(dst, codes, query, rowIDs, dims, rows)
		return scalarU8DotBatchStatus(rows, false)
	}
	queryValues := query.values[:dims]
	querySum := query.CenteredSum()
	if dims <= dotScalarU8CenteredIndexedARM64Int32MaxDims {
		if dotScalarU8CenteredIndexedARM64SDOTAvailable && rows >= 4 {
			dotScalarU8CenteredIndexedARM64SDOTInt16(dst, codes, queryValues, rowIDs, dims, rows, querySum)
		} else {
			dotScalarU8CenteredIndexedARM64Int32(dst, codes, queryValues, rowIDs, dims, rows, querySum)
		}
	} else {
		dotScalarU8CenteredIndexedARM64(dst, codes, queryValues, rowIDs, dims, rows, querySum)
	}
	return scalarU8DotBatchStatus(rows, true)
}

// dotScalarU8CenteredIndexedARM64 computes rows indexed scalar_u8 centered dot
// products. The Go wrapper must validate all slice lengths, row IDs, dims, and
// rows before calling. querySum is sum(query[:dims]); the kernel computes
// sum(q*(2*row-255)) as 2*sum(q*row)-255*querySum.
func dotScalarU8CenteredIndexedARM64(dst []int64, codes []byte, query []ScalarU8CenteredCode, rowIDs []uint32, dims int, rows int, querySum int64)

// dotScalarU8CenteredIndexedARM64Int32 computes rows indexed scalar_u8 centered
// dot products for bounded dimensions whose per-lane int32 partial sums cannot
// overflow. The Go wrapper must validate all slice lengths, row IDs, dims, and
// rows before calling.
func dotScalarU8CenteredIndexedARM64Int32(dst []int64, codes []byte, query []ScalarU8CenteredCode, rowIDs []uint32, dims int, rows int, querySum int64)

// dotScalarU8CenteredIndexedARM64SDOT computes exact centered scalar_u8 dots
// using ARMv8.2-A SDOT with XOR 0x80 bias correction and precomputed row byte
// sums.
func dotScalarU8CenteredIndexedARM64SDOT(dst []int64, codes []byte, queryHalf []int8, rowByteSums []uint32, rowIDs []uint32, dims int, rows int, querySum int64)

// dotScalarU8CenteredIndexedARM64SDOTInt16 computes exact centered scalar_u8
// indexed batch dots directly from int16 centered queries using ARMv8.2-A SDOT
// without requiring precomputed rowByteSums.
func dotScalarU8CenteredIndexedARM64SDOTInt16(dst []int64, codes []byte, query []ScalarU8CenteredCode, rowIDs []uint32, dims int, rows int, querySum int64)

func scalarU8CenteredDotARM64Int32(row []byte, query []ScalarU8CenteredCode, querySum int64) int64
