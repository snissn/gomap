//go:build arm64 && !purego

package vectorops

import (
	"fmt"
	"math/rand"
	"runtime"
	"testing"

	"golang.org/x/sys/cpu"
)

func TestSDOTCPUFeatureDetectionARM64(t *testing.T) {
	want := cpu.ARM64.HasASIMDDP || runtime.GOOS == "darwin"
	if sq4Int8ARM64SDOTAvailable != want {
		t.Fatalf("sq4Int8ARM64SDOTAvailable=%v != want=%v", sq4Int8ARM64SDOTAvailable, want)
	}
	if dotScalarU8CenteredIndexedARM64SDOTAvailable != want {
		t.Fatalf("dotScalarU8CenteredIndexedARM64SDOTAvailable=%v != want=%v", dotScalarU8CenteredIndexedARM64SDOTAvailable, want)
	}
	if runtime.GOOS == "darwin" && !sq4Int8ARM64SDOTAvailable {
		t.Fatalf("expected SDOT available on darwin/arm64 (Apple Silicon)")
	}
	t.Logf("GOOS=%s GOARCH=%s cpu.ARM64.HasASIMDDP=%v sdotAvailable=%v", runtime.GOOS, runtime.GOARCH, cpu.ARM64.HasASIMDDP, sq4Int8ARM64SDOTAvailable)
}

func TestSDOTSQ4Int8QueryARM64Parity(t *testing.T) {
	if !sq4Int8ARM64SDOTAvailable {
		t.Skip("ARM64 SDOT (ASIMDDP) unavailable")
	}

	dimsList := []int{32, 64, 96, 128, 160, 256, 384, 768, 1536, 4096}
	rng := rand.New(rand.NewSource(20260409))

	for _, dims := range dimsList {
		t.Run(fmt.Sprintf("dims_%d", dims), func(t *testing.T) {
			packedLen := SQ4PackedBytes(dims)
			rows := make([][]byte, 4)
			for r := 0; r < 4; r++ {
				rows[r] = make([]byte, packedLen)
				for j := 0; j < packedLen; j++ {
					rows[r][j] = byte(rng.Intn(16)) | (byte(rng.Intn(16)) << 4)
				}
			}
			q := make([]int8, dims)
			for i := range q {
				q[i] = int8(rng.Intn(256) - 128) // full [-128..127]
			}

			for r := 0; r < 4; r++ {
				want := dotSQ4Int8QueryScalar(rows[r], q, dims)
				gotNEON := dotSQ4Int8QueryARM64(&rows[r][0], &q[0], dims)
				gotSDOT := dotSQ4Int8QueryARM64SDOT(&rows[r][0], &q[0], dims)
				if gotNEON != want {
					t.Fatalf("row=%d dims=%d NEON=%d want=%d", r, dims, gotNEON, want)
				}
				if gotSDOT != want {
					t.Fatalf("row=%d dims=%d SDOT=%d want=%d", r, dims, gotSDOT, want)
				}
			}

			wantB4 := dotSQ4Int8QueryBatch4Scalar(rows[0], rows[1], rows[2], rows[3], q, dims)
			var gotNEONB4, gotSDOTB4 [4]int64
			dotSQ4Int8QueryBatch4ARM64(&rows[0][0], &rows[1][0], &rows[2][0], &rows[3][0], &q[0], dims, &gotNEONB4[0])
			dotSQ4Int8QueryBatch4ARM64SDOT(&rows[0][0], &rows[1][0], &rows[2][0], &rows[3][0], &q[0], dims, &gotSDOTB4[0])
			if gotNEONB4 != wantB4 {
				t.Fatalf("batch4 dims=%d NEON=%v want=%v", dims, gotNEONB4, wantB4)
			}
			if gotSDOTB4 != wantB4 {
				t.Fatalf("batch4 dims=%d SDOT=%v want=%v", dims, gotSDOTB4, wantB4)
			}
		})
	}

	// Non-multiple-of-32 dims through public wrappers (exercises SDOT + scalar tail).
	for _, dims := range []int{0, 1, 15, 31, 33, 63, 65, 95, 97, 127, 769, 1537} {
		packedLen := SQ4PackedBytes(dims)
		rows := make([][]byte, 4)
		for r := 0; r < 4; r++ {
			rows[r] = make([]byte, packedLen)
			for j := 0; j < packedLen; j++ {
				rows[r][j] = byte(rng.Intn(16)) | (byte(rng.Intn(16)) << 4)
			}
		}
		q := make([]int8, dims)
		for i := range q {
			q[i] = int8(rng.Intn(256) - 128)
		}
		for r := 0; r < 4; r++ {
			got := DotSQ4Int8Query(rows[r], q, dims)
			want := dotSQ4Int8QueryScalar(rows[r], q, dims)
			if got != want {
				t.Fatalf("public single dims=%d row=%d got=%d want=%d", dims, r, got, want)
			}
		}
		gotB4 := DotSQ4Int8QueryBatch4(rows[0], rows[1], rows[2], rows[3], q, dims)
		wantB4 := dotSQ4Int8QueryBatch4Scalar(rows[0], rows[1], rows[2], rows[3], q, dims)
		if gotB4 != wantB4 {
			t.Fatalf("public batch4 dims=%d got=%v want=%v", dims, gotB4, wantB4)
		}
	}
}

func TestSDOTScalarU8CenteredARM64Parity(t *testing.T) {
	if !dotScalarU8CenteredIndexedARM64SDOTAvailable {
		t.Skip("ARM64 SDOT (ASIMDDP) unavailable")
	}

	for _, dims := range []int{16, 17, 31, 32, 33, 47, 48, 63, 64, 65, 100, 128, 300, 384, 768, 1000, 1536} {
		for _, rows := range []int{1, 2, 3, 4, 5, 6, 7, 8, 17} {
			const baseRows = 53
			codes := scalarU8DotBatchTestCodes(baseRows, dims)
			query := scalarU8DotBatchTestQuery(t, dims, 73)
			rowIDs := scalarU8DotBatchTestRowIDs(rows, baseRows)

			want := make([]int64, rows)
			gotNEON := make([]int64, rows)
			gotSDOT := make([]int64, rows)
			dotScalarU8CenteredIndexedScalar(want, codes, query, rowIDs, dims, rows)
			dotScalarU8CenteredIndexedARM64Int32(gotNEON, codes, query.values[:dims], rowIDs, dims, rows, query.CenteredSum())
			dotScalarU8CenteredIndexedARM64SDOTInt16(gotSDOT, codes, query.values[:dims], rowIDs, dims, rows, query.CenteredSum())
			assertInt64SliceExact(t, gotNEON, want)
			assertInt64SliceExact(t, gotSDOT, want)
		}

		// Indexed batch with mixed even/odd centered int16 query values.
		vals := make([]ScalarU8CenteredCode, dims)
		var qSum int64
		for i := range vals {
			v := ScalarU8CenteredCode(((i * 37) % 511) - 255) // covers both even and odd in [-255, 255]
			vals[i] = v
			qSum += int64(v)
		}
		qMixed, _, ok := PrepareScalarU8CenteredQueryFromCentered(vals, dims, qSum)
		if !ok {
			t.Fatalf("PrepareScalarU8CenteredQueryFromCentered dims=%d failed", dims)
		}
		codes5 := scalarU8DotBatchTestCodes(5, dims)
		rowIDs5 := []uint32{0, 1, 2, 3, 4}
		want5 := make([]int64, 5)
		got5 := make([]int64, 5)
		dotScalarU8CenteredIndexedScalar(want5, codes5, qMixed, rowIDs5, dims, 5)
		dotScalarU8CenteredIndexedARM64SDOTInt16(got5, codes5, qMixed.values, rowIDs5, dims, 5, qMixed.CenteredSum())
		assertInt64SliceExact(t, got5, want5)
	}

	// Extreme saturation boundary at max int32 dims (32768).
	const maxDims = dotScalarU8CenteredIndexedARM64Int32MaxDims
	qPosCodes := make([]byte, maxDims)
	qNegCodes := make([]byte, maxDims)
	for i := 0; i < maxDims; i++ {
		qPosCodes[i] = 255
		qNegCodes[i] = 0
	}
	scratch := make([]ScalarU8CenteredCode, 0, maxDims)
	qPos, _, ok := PrepareScalarU8CenteredQuery(scratch, qPosCodes, maxDims)
	if !ok {
		t.Fatalf("PrepareScalarU8CenteredQuery pos maxDims failed")
	}
	scratchNeg := make([]ScalarU8CenteredCode, 0, maxDims)
	qNeg, _, ok := PrepareScalarU8CenteredQuery(scratchNeg, qNegCodes, maxDims)
	if !ok {
		t.Fatalf("PrepareScalarU8CenteredQuery neg maxDims failed")
	}
	codes := make([]byte, 4*maxDims)
	for i := 0; i < maxDims; i++ {
		codes[i] = 255
		codes[maxDims+i] = 0
		codes[2*maxDims+i] = 255
		codes[3*maxDims+i] = 0
	}
	rowIDs := []uint32{0, 1, 2, 3}
	wantPos := []int64{int64(65025 * maxDims), -int64(65025 * maxDims), int64(65025 * maxDims), -int64(65025 * maxDims)}
	gotPos := make([]int64, 4)
	dotScalarU8CenteredIndexedARM64SDOTInt16(gotPos, codes, qPos.values, rowIDs, maxDims, 4, qPos.CenteredSum())
	assertInt64SliceExact(t, gotPos, wantPos)

	wantNeg := []int64{-int64(65025 * maxDims), int64(65025 * maxDims), -int64(65025 * maxDims), int64(65025 * maxDims)}
	gotNeg := make([]int64, 4)
	dotScalarU8CenteredIndexedARM64SDOTInt16(gotNeg, codes, qNeg.values, rowIDs, maxDims, 4, qNeg.CenteredSum())
	assertInt64SliceExact(t, gotNeg, wantNeg)
}

func BenchmarkDotSQ4Int8QueryARM64_SDOT_vs_NEON(b *testing.B) {
	for _, dims := range []int{128, 768, 1536} {
		packed := make([]byte, SQ4PackedBytes(dims))
		q := make([]int8, dims)
		for i := range packed {
			packed[i] = byte((i*37)&0x0f) | byte(((i*53)&0x0f)<<4)
		}
		for i := range q {
			q[i] = int8((i % 251) - 125)
		}
		b.Run(fmt.Sprintf("impl=neon/dims_%d", dims), func(b *testing.B) {
			var sink int64
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				sink += dotSQ4Int8QueryARM64(&packed[0], &q[0], dims)
			}
			_ = sink
		})
		if sq4Int8ARM64SDOTAvailable {
			b.Run(fmt.Sprintf("impl=sdot/dims_%d", dims), func(b *testing.B) {
				var sink int64
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					sink += dotSQ4Int8QueryARM64SDOT(&packed[0], &q[0], dims)
				}
				_ = sink
			})
		}
	}
}

func BenchmarkDotSQ4Int8QueryBatch4ARM64_SDOT_vs_NEON(b *testing.B) {
	for _, dims := range []int{128, 768, 1536} {
		packedLen := SQ4PackedBytes(dims)
		p0 := make([]byte, packedLen)
		p1 := make([]byte, packedLen)
		p2 := make([]byte, packedLen)
		p3 := make([]byte, packedLen)
		q := make([]int8, dims)
		for i := 0; i < packedLen; i++ {
			p0[i] = byte((i*37)&0x0f) | byte(((i*53)&0x0f)<<4)
			p1[i] = byte((i*17)&0x0f) | byte(((i*71)&0x0f)<<4)
			p2[i] = byte((i*29)&0x0f) | byte(((i*43)&0x0f)<<4)
			p3[i] = byte((i*61)&0x0f) | byte(((i*19)&0x0f)<<4)
		}
		for i := range q {
			q[i] = int8((i % 251) - 125)
		}
		b.Run(fmt.Sprintf("impl=neon/dims_%d", dims), func(b *testing.B) {
			var out [4]int64
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				dotSQ4Int8QueryBatch4ARM64(&p0[0], &p1[0], &p2[0], &p3[0], &q[0], dims, &out[0])
			}
			_ = out
		})
		if sq4Int8ARM64SDOTAvailable {
			b.Run(fmt.Sprintf("impl=sdot/dims_%d", dims), func(b *testing.B) {
				var out [4]int64
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					dotSQ4Int8QueryBatch4ARM64SDOT(&p0[0], &p1[0], &p2[0], &p3[0], &q[0], dims, &out[0])
				}
				_ = out
			})
		}
	}
}

func BenchmarkDotScalarU8CenteredIndexedARM64_SDOT_vs_NEON(b *testing.B) {
	for _, dims := range []int{128, 768, 1536} {
		const rows = 64
		const baseRows = rows*3 + 17
		codes := scalarU8DotBatchTestCodes(baseRows, dims)
		query := scalarU8DotBatchTestQuery(b, dims, 43)
		rowIDs := scalarU8DotBatchTestRowIDs(rows, baseRows)
		dst := make([]int64, rows)
		qSum := query.CenteredSum()

		b.Run(fmt.Sprintf("impl=neon/dims_%d/rows_%d", dims, rows), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(rows * dims))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				dotScalarU8CenteredIndexedARM64Int32(dst, codes, query.values[:dims], rowIDs, dims, rows, qSum)
			}
		})
		if dotScalarU8CenteredIndexedARM64SDOTAvailable {
			b.Run(fmt.Sprintf("impl=sdot_i16/dims_%d/rows_%d", dims, rows), func(b *testing.B) {
				b.ReportAllocs()
				b.SetBytes(int64(rows * dims))
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					dotScalarU8CenteredIndexedARM64SDOTInt16(dst, codes, query.values[:dims], rowIDs, dims, rows, qSum)
				}
			})

			queryHalf := scalarU8DotBatchQueryHalf(query)
			rowSums := scalarU8DotBatchRowSums(codes, dims)
			b.Run(fmt.Sprintf("impl=sdot_prepared/dims_%d/rows_%d", dims, rows), func(b *testing.B) {
				b.ReportAllocs()
				b.SetBytes(int64(rows * dims))
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					dotScalarU8CenteredIndexedARM64SDOT(dst, codes, queryHalf, rowSums, rowIDs, dims, rows, qSum)
				}
			})
		}
	}
}
