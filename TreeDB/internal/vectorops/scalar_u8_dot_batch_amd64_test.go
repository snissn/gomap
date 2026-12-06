//go:build amd64 && !purego

package vectorops

import (
	"fmt"
	"testing"
	"unsafe"

	"golang.org/x/sys/cpu"
)

func TestScalarU8DotBatchAMD64Dispatch2702(t *testing.T) {
	want := "indexed_amd64_sse2"
	switch {
	case cpu.X86.HasAVX2 && cpu.X86.HasAVX512F && cpu.X86.HasAVX512BW && cpu.X86.HasAVX512DQ && cpu.X86.HasAVX512VL && cpu.X86.HasAVX512VNNI:
		want = "indexed_amd64_avx512_vnni"
	case cpu.X86.HasAVX2:
		want = "indexed_amd64_avx2"
	}
	if got := ScalarU8DotBatchImplementation(); got != want {
		t.Fatalf("ScalarU8DotBatchImplementation()=%q want %q", got, want)
	}
}

func TestDotScalarU8CenteredIndexedAMD64AVX512VNNIParity4225(t *testing.T) {
	if !dotScalarU8CenteredIndexedAMD64AVX512VNNIAvailable {
		t.Skip("AVX-512 VNNI unavailable")
	}

	for _, dims := range []int{32, 64, 65, 128, 129, 256, 257, 768, 769, 1536, 1537} {
		for _, rows := range []int{1, 2, 3, 4, 5, 6, 7, 8, 17} {
			name := fmt.Sprintf("dims=%d/rows=%d", dims, rows)
			t.Run(name, func(t *testing.T) {
				const baseRows = 53
				codes := scalarU8DotBatchTestCodes(baseRows, dims)
				query := scalarU8DotBatchTestQuery(t, dims, 59)
				rowIDs := scalarU8DotBatchTestRowIDs(rows, baseRows)
				got := make([]int64, rows)
				want := make([]int64, rows)

				dotScalarU8CenteredIndexedAMD64AVX512VNNI(got, codes, query.values, rowIDs, dims, rows, query.CenteredSum())
				dotScalarU8CenteredIndexedScalar(want, codes, query, rowIDs, dims, rows)
				assertInt64SliceExact(t, got, want)
			})
		}
	}
}

func TestDotScalarU8CenteredIndexedAMD64AVX512VNNIMaxSIMDDimsFourRowBoundary4225(t *testing.T) {
	if !dotScalarU8CenteredIndexedAMD64AVX512VNNIAvailable {
		t.Skip("AVX-512 VNNI unavailable")
	}

	const dims = dotScalarU8CenteredIndexedAMD64MaxSIMDDims
	queryCodes := make([]byte, dims)
	for i := range queryCodes {
		queryCodes[i] = 255
	}
	query, _, ok := PrepareScalarU8CenteredQuery(make([]ScalarU8CenteredCode, 0, dims), queryCodes, dims)
	if !ok {
		t.Fatal("PrepareScalarU8CenteredQuery rejected max SIMD dimensions")
	}

	for _, rows := range []int{4, 5} {
		t.Run(fmt.Sprintf("rows=%d", rows), func(t *testing.T) {
			codes := make([]byte, rows*dims)
			for row := 0; row < rows; row += 2 {
				for i := row * dims; i < (row+1)*dims; i++ {
					codes[i] = 255
				}
			}
			rowIDs := scalarU8DotBatchTestRowIDs(rows, rows)
			got := make([]int64, rows)
			want := make([]int64, rows)
			dotScalarU8CenteredIndexedAMD64AVX512VNNI(got, codes, query.values, rowIDs, dims, rows, query.CenteredSum())
			dotScalarU8CenteredIndexedScalar(want, codes, query, rowIDs, dims, rows)
			assertInt64SliceExact(t, got, want)
		})
	}
}

func TestDotScalarU8CenteredIndexedAMD64AVX512VNNIZeroAllocs4225(t *testing.T) {
	if !dotScalarU8CenteredIndexedAMD64AVX512VNNIAvailable {
		t.Skip("AVX-512 VNNI unavailable")
	}

	const (
		dims     = 768
		rows     = 17
		baseRows = 53
	)
	codes := scalarU8DotBatchTestCodes(baseRows, dims)
	query := scalarU8DotBatchTestQuery(t, dims, 61)
	rowIDs := scalarU8DotBatchTestRowIDs(rows, baseRows)
	dst := make([]int64, rows)
	allocs := testing.AllocsPerRun(1000, func() {
		dotScalarU8CenteredIndexedAMD64AVX512VNNI(dst, codes, query.values, rowIDs, dims, rows, query.CenteredSum())
		scalarU8DotBatchIntSink += dst[0]
	})
	if allocs != 0 {
		t.Fatalf("AVX-512 VNNI allocs/run=%v want 0", allocs)
	}
}

func BenchmarkDotScalarU8CenteredIndexedAMD64AVX512VNNIRandomWorkingSet4225(b *testing.B) {
	if !dotScalarU8CenteredIndexedAMD64AVX512VNNIAvailable {
		b.Skip("AVX-512 VNNI unavailable")
	}

	const (
		dims      = 768
		baseRows  = 1 << 16 // 48 MiB, four times this host's last-level cache.
		tileCount = 1 << 12
	)
	codes := scalarU8DotBatchTestCodes(baseRows, dims)
	query := scalarU8DotBatchTestQuery(b, dims, 67)
	for _, rows := range []int{4, 8, 16, 32} {
		b.Run(fmt.Sprintf("dims=%d/rows=%d/working_set=48MiB", dims, rows), func(b *testing.B) {
			rowIDs := make([]uint32, tileCount*rows)
			state := uint32(0x6d2b79f5)
			for i := range rowIDs {
				state = state*1664525 + 1013904223
				rowIDs[i] = state & (baseRows - 1)
			}
			dst := make([]int64, rows)
			b.ReportAllocs()
			b.SetBytes(int64(rows * dims))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				start := (i & (tileCount - 1)) * rows
				tile := rowIDs[start : start+rows]
				dotScalarU8CenteredIndexedAMD64AVX512VNNI(dst, codes, query.values, tile, dims, rows, query.CenteredSum())
				scalarU8DotBatchIntSink += dst[0]
			}
		})
	}
}

func TestDotScalarU8CenteredIndexedAMD64AVX512VNNIPreparedByteParity(t *testing.T) {
	if !dotScalarU8CenteredIndexedAMD64AVX512VNNIAvailable {
		t.Skip("AVX-512 VNNI unavailable")
	}
	for _, dims := range []int{64, 65, 100, 128, 256, 300, 384, 768, 1000, 1536} {
		if !DotScalarU8CenteredIndexedPreparedByteEligible(dims) {
			t.Fatalf("DotScalarU8CenteredIndexedPreparedByteEligible(%d)=false want true on AVX-512 VNNI", dims)
		}
		for _, rows := range []int{1, 2, 3, 4, 5, 6, 7, 8, 17} {
			t.Run(fmt.Sprintf("dims=%d/rows=%d", dims, rows), func(t *testing.T) {
				const baseRows = 53
				codes := scalarU8DotBatchTestCodes(baseRows, dims)
				query := scalarU8DotBatchTestQuery(t, dims, 71)
				queryHalf := scalarU8DotBatchQueryHalf(query)
				rowSums := scalarU8DotBatchRowSums(codes, dims)
				rowIDs := scalarU8DotBatchTestRowIDs(rows, baseRows)
				got := make([]int64, rows)
				want := make([]int64, rows)
				dotScalarU8CenteredIndexedPreparedByte(got, codes, queryHalf, rowSums, rowIDs, dims, rows, query.CenteredSum())
				dotScalarU8CenteredIndexedScalar(want, codes, query, rowIDs, dims, rows)
				assertInt64SliceExact(t, got, want)
			})
		}
	}
}

func TestScalarU8CenteredDotAMD64KernelsParity(t *testing.T) {
	for _, dims := range []int{16, 17, 31, 32, 33, 64, 65, 100, 300, 384, 768, 1000, 1536} {
		t.Run(fmt.Sprintf("dims=%d", dims), func(t *testing.T) {
			row := scalarU8DotBatchTestCodes(1, dims)
			query := scalarU8DotBatchTestQuery(t, dims, 83)
			want := scalarU8CenteredDotScalar(query, row)
			if got := scalarU8CenteredDotAMD64SSE2(row, query.values, query.CenteredSum()); got != want {
				t.Fatalf("SSE2 dims=%d got=%d want=%d", dims, got, want)
			}
			if dotScalarU8CenteredIndexedAMD64AVX2Available {
				if got := scalarU8CenteredDotAMD64AVX2(row, query.values, query.CenteredSum()); got != want {
					t.Fatalf("AVX2 dims=%d got=%d want=%d", dims, got, want)
				}
			}
			if dotScalarU8CenteredIndexedAMD64AVX512VNNIAvailable {
				if got := scalarU8CenteredDotAMD64AVX512VNNI(row, query.values, query.CenteredSum()); got != want {
					t.Fatalf("AVX512VNNI dims=%d got=%d want=%d", dims, got, want)
				}
			}
		})
	}
}

func TestDotScalarU8CenteredIndexedAMD64AVX512VNNIPreparedByteAllCodePairs(t *testing.T) {
	if !dotScalarU8CenteredIndexedAMD64AVX512VNNIAvailable {
		t.Skip("AVX-512 VNNI unavailable")
	}
	const dims = 256
	codes := make([]byte, dims)
	for i := range codes {
		codes[i] = byte(i)
	}
	queryCodes := make([]byte, dims)
	rowSums := scalarU8DotBatchRowSums(codes, dims)
	rowIDs := []uint32{0}
	for queryCode := 0; queryCode < 256; queryCode++ {
		for i := range queryCodes {
			queryCodes[i] = byte(queryCode)
		}
		query, _, ok := PrepareScalarU8CenteredQuery(make([]ScalarU8CenteredCode, 0, dims), queryCodes, dims)
		if !ok {
			t.Fatalf("query code=%d rejected", queryCode)
		}
		got, want := make([]int64, 1), make([]int64, 1)
		dotScalarU8CenteredIndexedPreparedByte(got, codes, scalarU8DotBatchQueryHalf(query), rowSums, rowIDs, dims, 1, query.CenteredSum())
		dotScalarU8CenteredIndexedScalar(want, codes, query, rowIDs, dims, 1)
		assertInt64SliceExact(t, got, want)
	}
}

func TestDotScalarU8CenteredIndexedAMD64AVX512VNNIPreparedByteMaxSIMDDims(t *testing.T) {
	if !dotScalarU8CenteredIndexedAMD64AVX512VNNIAvailable {
		t.Skip("AVX-512 VNNI unavailable")
	}

	const (
		dims = dotScalarU8CenteredIndexedAMD64MaxSIMDDims
		rows = 5
	)
	codes := make([]byte, rows*dims)
	for row := 0; row < rows; row += 2 {
		for i := row * dims; i < (row+1)*dims; i++ {
			codes[i] = 255
		}
	}
	rowSums := scalarU8DotBatchRowSums(codes, dims)
	rowIDs := scalarU8DotBatchTestRowIDs(rows, rows)
	for _, queryCode := range []byte{0, 255} {
		queryCodes := make([]byte, dims)
		for i := range queryCodes {
			queryCodes[i] = queryCode
		}
		query, _, ok := PrepareScalarU8CenteredQuery(make([]ScalarU8CenteredCode, 0, dims), queryCodes, dims)
		if !ok {
			t.Fatalf("max-dimension query code=%d rejected", queryCode)
		}
		got := make([]int64, rows)
		want := make([]int64, rows)
		dotScalarU8CenteredIndexedPreparedByte(got, codes, scalarU8DotBatchQueryHalf(query), rowSums, rowIDs, dims, rows, query.CenteredSum())
		dotScalarU8CenteredIndexedScalar(want, codes, query, rowIDs, dims, rows)
		assertInt64SliceExact(t, got, want)
	}
}

func BenchmarkDotScalarU8CenteredIndexedAMD64AVX512VNNIPreparedByte(b *testing.B) {
	if !dotScalarU8CenteredIndexedAMD64AVX512VNNIAvailable {
		b.Skip("AVX-512 VNNI unavailable")
	}
	for _, dims := range []int{128, 256, 768, 1536} {
		for _, rows := range []int{1, 2, 3, 4, 8, 16, 64} {
			b.Run(fmt.Sprintf("dims=%d/rows=%d/indexed", dims, rows), func(b *testing.B) {
				baseRows := rows*3 + 17
				codes := scalarU8DotBatchTestCodes(baseRows, dims)
				query := scalarU8DotBatchTestQuery(b, dims, 71)
				queryHalf := scalarU8DotBatchQueryHalf(query)
				rowSums := scalarU8DotBatchRowSums(codes, dims)
				rowIDs := scalarU8DotBatchTestRowIDs(rows, baseRows)
				dst := make([]int64, rows)
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					dotScalarU8CenteredIndexedPreparedByte(dst, codes, queryHalf, rowSums, rowIDs, dims, rows, query.CenteredSum())
					scalarU8DotBatchIntSink += dst[0]
				}
			})
		}
	}
}

func BenchmarkDotScalarU8CenteredIndexedAMD64AVX512VNNIPreparedByteRandomWorkingSet(b *testing.B) {
	if !dotScalarU8CenteredIndexedAMD64AVX512VNNIAvailable {
		b.Skip("AVX-512 VNNI unavailable")
	}
	const (
		dims      = 768
		baseRows  = 1 << 16
		tileCount = 1 << 12
	)
	codes := scalarU8DotBatchTestCodes(baseRows, dims)
	query := scalarU8DotBatchTestQuery(b, dims, 71)
	queryHalf := scalarU8DotBatchQueryHalf(query)
	rowSums := scalarU8DotBatchRowSums(codes, dims)
	for _, rows := range []int{4, 8, 16, 32} {
		b.Run(fmt.Sprintf("dims=%d/rows=%d/working_set=48MiB", dims, rows), func(b *testing.B) {
			rowIDs := make([]uint32, tileCount*rows)
			state := uint32(0x6d2b79f5)
			for i := range rowIDs {
				state = state*1664525 + 1013904223
				rowIDs[i] = state & (baseRows - 1)
			}
			dst := make([]int64, rows)
			b.ReportAllocs()
			b.SetBytes(int64(rows * dims))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				start := (i & (tileCount - 1)) * rows
				dotScalarU8CenteredIndexedPreparedByte(dst, codes, queryHalf, rowSums, rowIDs[start:start+rows], dims, rows, query.CenteredSum())
				scalarU8DotBatchIntSink += dst[0]
			}
		})
	}
}

func BenchmarkDotScalarU8CenteredIndexedAMD64AVX512VNNIPreparedByteAlignment4234(b *testing.B) {
	if !dotScalarU8CenteredIndexedAMD64AVX512VNNIAvailable {
		b.Skip("AVX-512 VNNI unavailable")
	}
	const (
		dims      = 768
		baseRows  = 1 << 16
		rows      = 16
		tileCount = 1 << 12
	)
	baseCodes := scalarU8DotBatchTestCodes(baseRows, dims)
	query := scalarU8DotBatchTestQuery(b, dims, 71)
	queryHalf := scalarU8DotBatchQueryHalf(query)
	rowIDs := make([]uint32, tileCount*rows)
	state := uint32(0x6d2b79f5)
	for i := range rowIDs {
		state = state*1664525 + 1013904223
		rowIDs[i] = state & (baseRows - 1)
	}
	for _, targetMod64 := range []int{48, 0} {
		storage := make([]byte, len(baseCodes)+63)
		baseMod64 := int(uintptr(unsafe.Pointer(unsafe.SliceData(storage))) % 64)
		start := (targetMod64 - baseMod64 + 64) % 64
		codes := storage[start : start+len(baseCodes)]
		copy(codes, baseCodes)
		rowSums := scalarU8DotBatchRowSums(codes, dims)
		b.Run(fmt.Sprintf("payload_mod64=%d", targetMod64), func(b *testing.B) {
			dst := make([]int64, rows)
			b.ReportAllocs()
			b.SetBytes(rows * dims)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				start := (i & (tileCount - 1)) * rows
				dotScalarU8CenteredIndexedPreparedByte(dst, codes, queryHalf, rowSums, rowIDs[start:start+rows], dims, rows, query.CenteredSum())
				scalarU8DotBatchIntSink += dst[0]
			}
		})
	}
}
