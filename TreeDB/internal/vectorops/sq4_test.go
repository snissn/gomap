package vectorops

import (
	"fmt"
	"math"
	"math/rand"
	"testing"
)

func TestFloat32ToSQ4ZeroAndOddDims(t *testing.T) {
	for _, dims := range []int{0, 1, 2, 3, 7, 15, 16, 33, 128, 384} {
		zeros := make([]float32, dims)
		dst := make([]byte, SQ4PackedBytes(dims))
		for i := range dst {
			dst[i] = 0xff
		}
		scale := Float32ToSQ4(dst, zeros)
		if scale != 0 {
			t.Fatalf("dims=%d zero vector scale=%v want 0", dims, scale)
		}
		for i := 0; i < dims; i++ {
			b := dst[i/2]
			var nib byte
			if i&1 == 0 {
				nib = b & 0x0f
			} else {
				nib = b >> 4
			}
			if nib != SQ4ZeroCode {
				t.Fatalf("dims=%d zero vector dim %d code=%d want %d", dims, i, nib, SQ4ZeroCode)
			}
		}
		if dims&1 != 0 {
			if hi := dst[dims/2] >> 4; hi != 0 {
				t.Fatalf("dims=%d unused high nibble=%d want 0", dims, hi)
			}
		}
	}
}

func TestSQ4DotAndL2AccuracyAndBatch4Parity(t *testing.T) {
	rng := rand.New(rand.NewSource(6529))
	for _, dims := range []int{1, 2, 3, 7, 15, 16, 31, 64, 127, 128, 384} {
		query := make([]float32, dims)
		var qSum float64
		for i := range query {
			query[i] = float32(rng.NormFloat64())
			qSum += float64(query[i])
		}

		var codes [4][]byte
		var scales [4]float64
		var exactDots [4]float64
		var exactL2s [4]float64
		for r := 0; r < 4; r++ {
			v := make([]float32, dims)
			for i := range v {
				v[i] = float32(rng.NormFloat64())
			}
			codes[r] = make([]byte, SQ4PackedBytes(dims))
			scales[r] = float64(Float32ToSQ4(codes[r], v))
			if dims&1 != 0 && codes[r][dims/2]>>4 != 0 {
				t.Fatalf("dims=%d row=%d unused high nibble non-zero", dims, r)
			}
			// Reference exact FP64 dot & L2 against reconstructed nibbles.
			var dot, l2 float64
			for i := 0; i < dims; i++ {
				b := codes[r][i/2]
				var nib byte
				if i&1 == 0 {
					nib = b & 0x0f
				} else {
					nib = b >> 4
				}
				if nib > 14 {
					t.Fatalf("dims=%d row=%d dim=%d nibble=%d > 14", dims, r, i, nib)
				}
				recon := scales[r] * (float64(nib) - 7.0)
				dot += recon * float64(query[i])
				diff := recon - float64(query[i])
				l2 += diff * diff
			}
			exactDots[r] = dot
			exactL2s[r] = l2

			gotDot := scales[r] * DotSQ4Float32(codes[r], dims, query, qSum)
			if math.Abs(gotDot-dot) > 1e-9*(1+math.Abs(dot)) {
				t.Fatalf("dims=%d row=%d DotSQ4Float32=%v want %v", dims, r, gotDot, dot)
			}
			gotL2 := L2SquaredSQ4Float32(codes[r], dims, scales[r], query)
			if math.Abs(gotL2-l2) > 1e-9*(1+math.Abs(l2)) {
				t.Fatalf("dims=%d row=%d L2SquaredSQ4Float32=%v want %v", dims, r, gotL2, l2)
			}
		}

		batchDots := DotSQ4Float32Batch4(codes[0], codes[1], codes[2], codes[3], dims, query)
		batchL2s := L2SquaredSQ4Float32Batch4(codes[0], codes[1], codes[2], codes[3], dims, scales[0], scales[1], scales[2], scales[3], query)
		for r := 0; r < 4; r++ {
			gotDot := scales[r] * batchDots[r]
			if math.Abs(gotDot-exactDots[r]) > 1e-9*(1+math.Abs(exactDots[r])) {
				t.Fatalf("dims=%d row=%d DotSQ4Float32Batch4=%v want %v", dims, r, gotDot, exactDots[r])
			}
			if math.Abs(batchL2s[r]-exactL2s[r]) > 1e-9*(1+math.Abs(exactL2s[r])) {
				t.Fatalf("dims=%d row=%d L2SquaredSQ4Float32Batch4=%v want %v", dims, r, batchL2s[r], exactL2s[r])
			}
		}
	}
}

func TestFastScanSQ4Block32BitExactParityAndAccuracy(t *testing.T) {
	rng := rand.New(rand.NewSource(652901))
	for _, dims := range []int{1, 2, 3, 7, 15, 16, 31, 32, 33, 128, 384, 768, 1536} {
		query := make([]float32, dims)
		var qSum float64
		for i := range query {
			query[i] = float32(rng.NormFloat64())
			qSum += float64(query[i])
		}
		lut := make([]byte, SQ4LUTBytes(dims))
		lutScale, lutBias := QuantizeQueryLUTSQ4(lut, query)

		for _, nVec := range []int{1, 17, 32} {
			codes := make([][]byte, nVec)
			scales := make([]float64, nVec)
			for v := 0; v < nVec; v++ {
				vec := make([]float32, dims)
				for i := range vec {
					vec[i] = float32(rng.NormFloat64())
				}
				codes[v] = make([]byte, SQ4PackedBytes(dims))
				scales[v] = float64(Float32ToSQ4(codes[v], vec))
			}

			block := make([]byte, SQ4FastScanBlock32Bytes(dims))
			PackSQ4FastScanBlock32(block, codes, dims)

			var got, want [32]uint16
			FastScanSQ4Block32(block, lut, dims, &got)
			fastScanSQ4Block32Scalar(block, lut, dims, &want)

			if got != want {
				t.Fatalf("dims=%d nVec=%d FastScanSQ4Block32 SIMD != scalar:\ngot:  %v\nwant: %v", dims, nVec, got, want)
			}

			// Verify reconstructed FastScan dot closely matches exact DotSQ4Float32.
			for v := 0; v < nVec; v++ {
				exactRaw := DotSQ4Float32(codes[v], dims, query, qSum)
				approxRaw := float64(got[v])*lutScale + lutBias
				maxErr := float64(dims)*0.5*lutScale + 1e-6
				if math.Abs(approxRaw-exactRaw) > maxErr {
					t.Fatalf("dims=%d v=%d approxRaw=%v exactRaw=%v err=%v > maxErr=%v", dims, v, approxRaw, exactRaw, math.Abs(approxRaw-exactRaw), maxErr)
				}
			}
		}
	}
}

func TestFastScanSQ4Block32ZeroAllocs(t *testing.T) {
	dims := 384
	rng := rand.New(rand.NewSource(42))
	query := make([]float32, dims)
	for i := range query {
		query[i] = float32(rng.NormFloat64())
	}
	lut := make([]byte, SQ4LUTBytes(dims))
	QuantizeQueryLUTSQ4(lut, query)
	codes := make([][]byte, 32)
	for v := 0; v < 32; v++ {
		vec := make([]float32, dims)
		for i := range vec {
			vec[i] = float32(rng.NormFloat64())
		}
		codes[v] = make([]byte, SQ4PackedBytes(dims))
		Float32ToSQ4(codes[v], vec)
	}
	block := make([]byte, SQ4FastScanBlock32Bytes(dims))
	PackSQ4FastScanBlock32(block, codes, dims)

	var out [32]uint16
	allocs := testing.AllocsPerRun(200, func() {
		FastScanSQ4Block32(block, lut, dims, &out)
	})
	if allocs != 0 {
		t.Fatalf("FastScanSQ4Block32 allocs/op=%v want 0", allocs)
	}
}

func BenchmarkFastScanSQ4Block32(b *testing.B) {
	rng := rand.New(rand.NewSource(99))
	for _, dims := range []int{128, 384, 768} {
		query := make([]float32, dims)
		for i := range query {
			query[i] = float32(rng.NormFloat64())
		}
		lut := make([]byte, SQ4LUTBytes(dims))
		QuantizeQueryLUTSQ4(lut, query)
		codes := make([][]byte, 32)
		for v := 0; v < 32; v++ {
			vec := make([]float32, dims)
			for i := range vec {
				vec[i] = float32(rng.NormFloat64())
			}
			codes[v] = make([]byte, SQ4PackedBytes(dims))
			Float32ToSQ4(codes[v], vec)
		}
		block := make([]byte, SQ4FastScanBlock32Bytes(dims))
		PackSQ4FastScanBlock32(block, codes, dims)

		b.Run(fmt.Sprintf("dims=%d/SIMD", dims), func(b *testing.B) {
			var out [32]uint16
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				FastScanSQ4Block32(block, lut, dims, &out)
			}
		})
		b.Run(fmt.Sprintf("dims=%d/Scalar", dims), func(b *testing.B) {
			var out [32]uint16
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				fastScanSQ4Block32Scalar(block, lut, dims, &out)
			}
		})
	}
}

func TestSQ4DotAndL2SIMDvsScalarParity(t *testing.T) {
	rng := rand.New(rand.NewSource(652902))
	dimsList := []int{0, 1, 2, 3, 7, 8, 15, 16, 31, 32, 64, 127, 128, 768, 1536}
	for _, dims := range dimsList {
		query := make([]float32, dims)
		var qSum float64
		for i := range query {
			query[i] = float32(rng.NormFloat64() * 3.5)
			qSum += float64(query[i])
		}

		var codes [4][]byte
		var scales [4]float64
		for r := 0; r < 4; r++ {
			v := make([]float32, dims)
			switch r {
			case 0:
				// Normal Gaussian vector
				for i := range v {
					v[i] = float32(rng.NormFloat64())
				}
			case 1:
				// Zero vector (scale == 0)
			case 2:
				// All-negative vector
				for i := range v {
					v[i] = -float32(rng.Float64()*10.0 + 0.1)
				}
			case 3:
				// Alternating extremes (nibbles 0 and 14)
				for i := range v {
					if i&1 == 0 {
						v[i] = 7.0
					} else {
						v[i] = -7.0
					}
				}
			}
			codes[r] = make([]byte, SQ4PackedBytes(dims))
			scales[r] = float64(Float32ToSQ4(codes[r], v))

			gotDot := DotSQ4Float32(codes[r], dims, query, qSum)
			wantDot := dotSQ4Float32Scalar(codes[r], dims, query, qSum)
			if math.Abs(gotDot-wantDot) > 1e-9*(1+math.Abs(wantDot)) {
				t.Fatalf("dims=%d row=%d DotSQ4Float32 SIMD=%v scalar=%v", dims, r, gotDot, wantDot)
			}

			gotL2 := L2SquaredSQ4Float32(codes[r], dims, scales[r], query)
			wantL2 := l2SquaredSQ4Float32Scalar(codes[r], dims, scales[r], query)
			if math.Abs(gotL2-wantL2) > 1e-9*(1+math.Abs(wantL2)) {
				t.Fatalf("dims=%d row=%d L2SquaredSQ4Float32 SIMD=%v scalar=%v", dims, r, gotL2, wantL2)
			}
		}

		gotBatchDot := DotSQ4Float32Batch4(codes[0], codes[1], codes[2], codes[3], dims, query)
		wantBatchDot := dotSQ4Float32Batch4Scalar(codes[0], codes[1], codes[2], codes[3], dims, query)
		gotBatchL2 := L2SquaredSQ4Float32Batch4(codes[0], codes[1], codes[2], codes[3], dims, scales[0], scales[1], scales[2], scales[3], query)
		wantBatchL2 := l2SquaredSQ4Float32Batch4Scalar(codes[0], codes[1], codes[2], codes[3], dims, scales[0], scales[1], scales[2], scales[3], query)
		for r := 0; r < 4; r++ {
			if math.Abs(gotBatchDot[r]-wantBatchDot[r]) > 1e-9*(1+math.Abs(wantBatchDot[r])) {
				t.Fatalf("dims=%d row=%d DotSQ4Float32Batch4 SIMD=%v scalar=%v", dims, r, gotBatchDot[r], wantBatchDot[r])
			}
			if math.Abs(gotBatchL2[r]-wantBatchL2[r]) > 1e-9*(1+math.Abs(wantBatchL2[r])) {
				t.Fatalf("dims=%d row=%d L2SquaredSQ4Float32Batch4 SIMD=%v scalar=%v", dims, r, gotBatchL2[r], wantBatchL2[r])
			}
		}
	}
}

func TestSQ4DotAndL2ZeroAllocs(t *testing.T) {
	const dims = 768
	rng := rand.New(rand.NewSource(777))
	query := make([]float32, dims)
	var qSum float64
	for i := range query {
		query[i] = float32(rng.NormFloat64())
		qSum += float64(query[i])
	}
	var codes [4][]byte
	var scales [4]float64
	for r := 0; r < 4; r++ {
		vec := make([]float32, dims)
		for i := range vec {
			vec[i] = float32(rng.NormFloat64())
		}
		codes[r] = make([]byte, SQ4PackedBytes(dims))
		scales[r] = float64(Float32ToSQ4(codes[r], vec))
	}

	if allocs := testing.AllocsPerRun(200, func() {
		_ = DotSQ4Float32(codes[0], dims, query, qSum)
	}); allocs != 0 {
		t.Fatalf("DotSQ4Float32 allocs/op=%v want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(200, func() {
		_ = DotSQ4Float32Batch4(codes[0], codes[1], codes[2], codes[3], dims, query)
	}); allocs != 0 {
		t.Fatalf("DotSQ4Float32Batch4 allocs/op=%v want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(200, func() {
		_ = L2SquaredSQ4Float32(codes[0], dims, scales[0], query)
	}); allocs != 0 {
		t.Fatalf("L2SquaredSQ4Float32 allocs/op=%v want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(200, func() {
		_ = L2SquaredSQ4Float32Batch4(codes[0], codes[1], codes[2], codes[3], dims, scales[0], scales[1], scales[2], scales[3], query)
	}); allocs != 0 {
		t.Fatalf("L2SquaredSQ4Float32Batch4 allocs/op=%v want 0", allocs)
	}
}

func BenchmarkDotSQ4Float32(b *testing.B) {
	rng := rand.New(rand.NewSource(101))
	for _, dims := range []int{128, 384, 768} {
		query := make([]float32, dims)
		var qSum float64
		for i := range query {
			query[i] = float32(rng.NormFloat64())
			qSum += float64(query[i])
		}
		var codes [4][]byte
		var scales [4]float64
		for r := 0; r < 4; r++ {
			vec := make([]float32, dims)
			for i := range vec {
				vec[i] = float32(rng.NormFloat64())
			}
			codes[r] = make([]byte, SQ4PackedBytes(dims))
			scales[r] = float64(Float32ToSQ4(codes[r], vec))
		}
		b.Run(fmt.Sprintf("dims=%d/Single", dims), func(b *testing.B) {
			var sink float64
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				sink += DotSQ4Float32(codes[0], dims, query, qSum)
			}
			if sink == math.MaxFloat64 {
				b.Fatal(sink)
			}
		})
		b.Run(fmt.Sprintf("dims=%d/SingleScalar", dims), func(b *testing.B) {
			var sink float64
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				sink += dotSQ4Float32Scalar(codes[0], dims, query, qSum)
			}
			if sink == math.MaxFloat64 {
				b.Fatal(sink)
			}
		})
		b.Run(fmt.Sprintf("dims=%d/Batch4", dims), func(b *testing.B) {
			var sink float64
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				res := DotSQ4Float32Batch4(codes[0], codes[1], codes[2], codes[3], dims, query)
				sink += res[0] + res[1] + res[2] + res[3]
			}
			if sink == math.MaxFloat64 {
				b.Fatal(sink)
			}
		})
		b.Run(fmt.Sprintf("dims=%d/Batch4Scalar", dims), func(b *testing.B) {
			var sink float64
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				res := dotSQ4Float32Batch4Scalar(codes[0], codes[1], codes[2], codes[3], dims, query)
				sink += res[0] + res[1] + res[2] + res[3]
			}
			if sink == math.MaxFloat64 {
				b.Fatal(sink)
			}
		})
		b.Run(fmt.Sprintf("dims=%d/L2Single", dims), func(b *testing.B) {
			var sink float64
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				sink += L2SquaredSQ4Float32(codes[0], dims, scales[0], query)
			}
			if sink == math.MaxFloat64 {
				b.Fatal(sink)
			}
		})
		b.Run(fmt.Sprintf("dims=%d/L2Batch4", dims), func(b *testing.B) {
			var sink float64
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				res := L2SquaredSQ4Float32Batch4(codes[0], codes[1], codes[2], codes[3], dims, scales[0], scales[1], scales[2], scales[3], query)
				sink += res[0] + res[1] + res[2] + res[3]
			}
			if sink == math.MaxFloat64 {
				b.Fatal(sink)
			}
		})
	}
}
