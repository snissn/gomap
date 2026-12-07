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

func TestFloat32ToSQ4AsymmetricConstantAndOddDims(t *testing.T) {
	t.Parallel()

	for _, dims := range []int{0, 1, 2, 7, 15, 16, 33, 64} {
		// All-zero vector.
		zeros := make([]float32, dims)
		dst := make([]byte, SQ4PackedBytes(dims))
		minV, scale := Float32ToSQ4Asymmetric(dst, zeros)
		if minV != 0 || scale != 0 {
			t.Fatalf("dims=%d zero vector got (min=%v, scale=%v) want (0, 0)", dims, minV, scale)
		}
		for i, b := range dst {
			if b != 0 {
				t.Fatalf("dims=%d zero vector byte %d = 0x%02x want 0", dims, i, b)
			}
		}

		// Non-zero constant vector -> exact reconstruction min + 0*0 == c.
		if dims > 0 {
			constVec := make([]float32, dims)
			for i := range constVec {
				constVec[i] = 3.25
			}
			minV, scale = Float32ToSQ4Asymmetric(dst, constVec)
			if minV != 3.25 || scale != 0 {
				t.Fatalf("dims=%d const vector got (min=%v, scale=%v) want (3.25, 0)", dims, minV, scale)
			}
			for i, b := range dst {
				if b != 0 {
					t.Fatalf("dims=%d const vector byte %d = 0x%02x want 0", dims, i, b)
				}
			}
			q := make([]float32, dims)
			var qSum float64
			for i := range q {
				q[i] = float32(i + 1)
				qSum += float64(q[i])
			}
			gotDot := DotSQ4AsymmetricFloat32(dst, dims, float64(minV), float64(scale), q, qSum)
			wantDot := 3.25 * qSum
			if math.Abs(gotDot-wantDot) > 1e-9 {
				t.Fatalf("dims=%d const dot=%v want %v", dims, gotDot, wantDot)
			}
			gotL2 := L2SquaredSQ4AsymmetricFloat32(dst, dims, float64(minV), float64(scale), constVec)
			if gotL2 != 0 {
				t.Fatalf("dims=%d const self L2=%v want 0", dims, gotL2)
			}
		}
	}

	// Odd dims high-nibble zero padding + skewed positive range [10, 11].
	src := []float32{10.0, 10.5, 11.0, 10.25, 10.75}
	dst := make([]byte, SQ4PackedBytes(len(src)))
	minV, scale := Float32ToSQ4Asymmetric(dst, src)
	if minV != 10.0 || math.Abs(float64(scale)-1.0/15.0) > 1e-6 {
		t.Fatalf("skewed got (min=%v, scale=%v) want (10, 1/15)", minV, scale)
	}
	if dst[len(dst)-1]>>4 != 0 {
		t.Fatalf("odd dims unused high nibble = %d want 0", dst[len(dst)-1]>>4)
	}
	// Verify much lower reconstruction error than symmetric SQ4 on skewed positive vector.
	var asymMSE, symMSE float64
	symDst := make([]byte, SQ4PackedBytes(len(src)))
	symScale := Float32ToSQ4(symDst, src)
	for i, v := range src {
		var aNib, sNib byte
		if i&1 == 0 {
			aNib = dst[i/2] & 0x0f
			sNib = symDst[i/2] & 0x0f
		} else {
			aNib = dst[i/2] >> 4
			sNib = symDst[i/2] >> 4
		}
		aRec := float64(minV) + float64(scale)*float64(aNib)
		sRec := float64(symScale) * (float64(sNib) - 7.0)
		asymMSE += (aRec - float64(v)) * (aRec - float64(v))
		symMSE += (sRec - float64(v)) * (sRec - float64(v))
	}
	if asymMSE >= symMSE*0.05 {
		t.Fatalf("expected asymmetric MSE (%g) << symmetric MSE (%g)", asymMSE, symMSE)
	}
}

func TestSQ4AsymmetricDotAndL2Parity(t *testing.T) {
	t.Parallel()

	rng := rand.New(rand.NewSource(6541))
	for _, dims := range []int{1, 7, 8, 15, 16, 31, 32, 33, 64, 127, 128, 768} {
		query := make([]float32, dims)
		var qSum float64
		for i := range query {
			query[i] = float32(rng.NormFloat64()*2.0 + 1.5)
			qSum += float64(query[i])
		}
		var codes [4][]byte
		var mins, scales [4]float64
		var wantDots, wantL2s [4]float64
		for r := 0; r < 4; r++ {
			vec := make([]float32, dims)
			shift := float64(r) * 3.0
			for i := range vec {
				vec[i] = float32(rng.NormFloat64() + shift)
			}
			codes[r] = make([]byte, SQ4PackedBytes(dims))
			m, s := Float32ToSQ4Asymmetric(codes[r], vec)
			mins[r], scales[r] = float64(m), float64(s)
			// Reference directly from nibbles.
			var dot, l2 float64
			for i := 0; i < dims; i++ {
				var nib byte
				if i&1 == 0 {
					nib = codes[r][i/2] & 0x0f
				} else {
					nib = codes[r][i/2] >> 4
				}
				rec := mins[r] + scales[r]*float64(nib)
				q := float64(query[i])
				dot += rec * q
				d := rec - q
				l2 += d * d
			}
			wantDots[r] = dot
			wantL2s[r] = l2

			gotDot := DotSQ4AsymmetricFloat32(codes[r], dims, mins[r], scales[r], query, qSum)
			if math.Abs(gotDot-dot) > 1e-9*(math.Abs(dot)+1.0) {
				t.Fatalf("dims=%d row=%d DotSQ4AsymmetricFloat32=%v want %v", dims, r, gotDot, dot)
			}
			gotL2 := L2SquaredSQ4AsymmetricFloat32(codes[r], dims, mins[r], scales[r], query)
			if math.Abs(gotL2-l2) > 1e-11*(l2+1.0) {
				t.Fatalf("dims=%d row=%d L2SquaredSQ4AsymmetricFloat32=%v want %v", dims, r, gotL2, l2)
			}
		}
		gotB4 := L2SquaredSQ4AsymmetricFloat32Batch4(codes[0], codes[1], codes[2], codes[3], dims, mins[0], mins[1], mins[2], mins[3], scales[0], scales[1], scales[2], scales[3], query)
		for r := 0; r < 4; r++ {
			if math.Abs(gotB4[r]-wantL2s[r]) > 1e-11*(wantL2s[r]+1.0) {
				t.Fatalf("dims=%d row=%d Batch4=%v want %v", dims, r, gotB4[r], wantL2s[r])
			}
		}
	}
}

func sq4AsymmetricRawMinMaxMSE(src []float32) float64 {
	found := false
	var minV, maxV float32
	for _, v := range src {
		f := float64(v)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			continue
		}
		if !found {
			minV, maxV = v, v
			found = true
			continue
		}
		if v < minV {
			minV = v
		}
		if v > maxV {
			maxV = v
		}
	}
	if !found || maxV <= minV {
		return 0
	}
	scale := float32((float64(maxV) - float64(minV)) / float64(SQ4AsymmetricMaxCode))
	if scale <= 0 {
		return 0
	}
	return sq4AsymmetricMSE(src, minV, scale, true)
}

func sq4AsymmetricDecodedMSEAndCosine(src []float32, code []byte, minV, scale float32) (mse, cos float64) {
	var dot, normX, normR float64
	for i, v := range src {
		f := float64(v)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			continue
		}
		var nib byte
		if i&1 == 0 {
			nib = code[i/2] & 0x0f
		} else {
			nib = code[i/2] >> 4
		}
		rec := float64(minV) + float64(scale)*float64(nib)
		d := f - rec
		mse += d * d
		dot += f * rec
		normX += f * f
		normR += rec * rec
	}
	if normX > 0 && normR > 0 {
		cos = dot / (math.Sqrt(normX) * math.Sqrt(normR))
	}
	return mse, cos
}

func TestFloat32ToSQ4AsymmetricClippedMSEAndEdgeCases(t *testing.T) {
	t.Parallel()

	normalize := func(v []float32) {
		var sum float64
		for _, x := range v {
			sum += float64(x) * float64(x)
		}
		if sum == 0 {
			return
		}
		inv := float32(1.0 / math.Sqrt(sum))
		for i := range v {
			v[i] *= inv
		}
	}

	t.Run("heavy_tailed_768d_outliers", func(t *testing.T) {
		rng := rand.New(rand.NewSource(202607))
		const dims = 768
		const nVecs = 64
		dst := make([]byte, SQ4PackedBytes(dims))

		var rawMSESum, clippedMSESum float64
		for n := 0; n < nVecs; n++ {
			v := make([]float32, dims)
			for i := range v {
				v[i] = float32(rng.NormFloat64())
			}
			// Inject 3 transformer-style outlier dims at ~10x bulk std.
			v[0] = 10.0
			v[1] = -9.5
			v[17] = 8.5
			normalize(v)

			rawMSE := sq4AsymmetricRawMinMaxMSE(v)
			minV, scale := Float32ToSQ4Asymmetric(dst, v)
			clippedMSE, cos := sq4AsymmetricDecodedMSEAndCosine(v, dst, minV, scale)
			if clippedMSE > rawMSE+1e-12 {
				t.Fatalf("vec %d clipped MSE (%g) > raw MSE (%g)", n, clippedMSE, rawMSE)
			}
			if cos < 0.94 {
				t.Fatalf("vec %d low cosine similarity %v", n, cos)
			}
			rawMSESum += rawMSE
			clippedMSESum += clippedMSE
		}
		ratio := rawMSESum / clippedMSESum
		t.Logf("heavy-tailed 768D avg MSE: raw=%.6f clipped=%.6f (%.2fx reduction)", rawMSESum/nVecs, clippedMSESum/nVecs, ratio)
		if ratio < 1.25 {
			t.Fatalf("expected >=1.25x MSE reduction on heavy-tailed 768D vectors, got %.3fx", ratio)
		}
	})

	t.Run("one_sided_positive_outlier_768d", func(t *testing.T) {
		rng := rand.New(rand.NewSource(202608))
		const dims = 768
		v := make([]float32, dims)
		for i := range v {
			v[i] = float32(rng.NormFloat64())
		}
		v[0] = 12.0
		normalize(v)

		rawMSE := sq4AsymmetricRawMinMaxMSE(v)
		dst := make([]byte, SQ4PackedBytes(dims))
		minV, scale := Float32ToSQ4Asymmetric(dst, v)
		clippedMSE, _ := sq4AsymmetricDecodedMSEAndCosine(v, dst, minV, scale)
		ratio := rawMSE / clippedMSE
		t.Logf("one-sided outlier 768D MSE: raw=%.6f clipped=%.6f (%.2fx reduction)", rawMSE, clippedMSE, ratio)
		if ratio < 1.15 {
			t.Fatalf("expected >=1.15x MSE reduction on one-sided outlier 768D vector, got %.3fx", ratio)
		}
	})

	t.Run("relu_skewed_768d", func(t *testing.T) {
		rng := rand.New(rand.NewSource(202609))
		const dims = 768
		v := make([]float32, dims)
		for i := range v {
			x := rng.NormFloat64()
			if x > 0 {
				v[i] = float32(x)
			}
		}
		v[5] = 10.0
		normalize(v)

		rawMSE := sq4AsymmetricRawMinMaxMSE(v)
		dst := make([]byte, SQ4PackedBytes(dims))
		minV, scale := Float32ToSQ4Asymmetric(dst, v)
		clippedMSE, _ := sq4AsymmetricDecodedMSEAndCosine(v, dst, minV, scale)
		if clippedMSE >= rawMSE {
			t.Fatalf("ReLU-skewed clipped MSE (%g) >= raw MSE (%g)", clippedMSE, rawMSE)
		}
	})

	t.Run("pure_gaussian_and_uniform_768d", func(t *testing.T) {
		rng := rand.New(rand.NewSource(202610))
		const dims = 768
		dst := make([]byte, SQ4PackedBytes(dims))

		gauss := make([]float32, dims)
		for i := range gauss {
			gauss[i] = float32(rng.NormFloat64())
		}
		normalize(gauss)
		rawGauss := sq4AsymmetricRawMinMaxMSE(gauss)
		mG, sG := Float32ToSQ4Asymmetric(dst, gauss)
		clipGauss, _ := sq4AsymmetricDecodedMSEAndCosine(gauss, dst, mG, sG)
		if rawGauss/clipGauss < 1.15 {
			t.Fatalf("Gaussian 768D expected >=1.15x MSE reduction, got %.3fx", rawGauss/clipGauss)
		}

		unif := make([]float32, dims)
		for i := range unif {
			unif[i] = float32(rng.Float64()*2.0 - 1.0)
		}
		rawUnif := sq4AsymmetricRawMinMaxMSE(unif)
		mU, sU := Float32ToSQ4Asymmetric(dst, unif)
		clipUnif, _ := sq4AsymmetricDecodedMSEAndCosine(unif, dst, mU, sU)
		if clipUnif > rawUnif+1e-12 {
			t.Fatalf("Uniform 768D clipped MSE (%g) > raw MSE (%g)", clipUnif, rawUnif)
		}
	})

	t.Run("binary_constant_small_dims_and_non_finite", func(t *testing.T) {
		// Binary {-1, +1} at 768D must retain exact zero MSE.
		const dims = 768
		bin := make([]float32, dims)
		for i := range bin {
			if i&1 == 0 {
				bin[i] = -1.0
			} else {
				bin[i] = 1.0
			}
		}
		dst := make([]byte, SQ4PackedBytes(dims))
		mB, sB := Float32ToSQ4Asymmetric(dst, bin)
		mseB, _ := sq4AsymmetricDecodedMSEAndCosine(bin, dst, mB, sB)
		if mseB > 1e-9 {
			t.Fatalf("binary 768D MSE=%g want ~0", mseB)
		}

		// Small dims (< 64) must keep exact [min, max] endpoint mapping.
		small := make([]float32, 32)
		for i := range small {
			small[i] = float32(i) * 0.01
		}
		small[0] = -10.0
		small[31] = 10.0
		smallDst := make([]byte, SQ4PackedBytes(len(small)))
		mS, sS := Float32ToSQ4Asymmetric(smallDst, small)
		if mS != -10.0 || math.Abs(float64(sS)-20.0/15.0) > 1e-6 {
			t.Fatalf("small dims=32 got (min=%v, scale=%v) want (-10, 20/15)", mS, sS)
		}

		// Non-finite elements (NaN, +Inf, -Inf) in 768D vector must not poison min/scale.
		nonFin := make([]float32, dims)
		for i := range nonFin {
			nonFin[i] = float32(i%16) * 0.1
		}
		nonFin[0] = float32(math.NaN())
		nonFin[1] = float32(math.Inf(1))
		nonFin[2] = float32(math.Inf(-1))
		mNF, sNF := Float32ToSQ4Asymmetric(dst, nonFin)
		if math.IsNaN(float64(mNF)) || math.IsInf(float64(mNF), 0) || math.IsNaN(float64(sNF)) || math.IsInf(float64(sNF), 0) || sNF <= 0 {
			t.Fatalf("non-finite 768D produced invalid (min=%v, scale=%v)", mNF, sNF)
		}
		if dst[0]&0x0f != 0 {
			t.Fatalf("NaN dim 0 code=%d want 0", dst[0]&0x0f)
		}
		if dst[0]>>4 != SQ4AsymmetricMaxCode {
			t.Fatalf("+Inf dim 1 code=%d want %d", dst[0]>>4, SQ4AsymmetricMaxCode)
		}
		if dst[1]&0x0f != 0 {
			t.Fatalf("-Inf dim 2 code=%d want 0", dst[1]&0x0f)
		}
	})
}

func TestFloat32ToSQ4AsymmetricZeroAllocs(t *testing.T) {
	const dims = 768
	rng := rand.New(rand.NewSource(202611))
	vec := make([]float32, dims)
	for i := range vec {
		vec[i] = float32(rng.NormFloat64())
	}
	vec[0] = 10.0
	vec[1] = -10.0
	dst := make([]byte, SQ4PackedBytes(dims))

	allocs := testing.AllocsPerRun(200, func() {
		_, _ = Float32ToSQ4Asymmetric(dst, vec)
	})
	if allocs != 0 {
		t.Fatalf("Float32ToSQ4Asymmetric allocs/op=%v want 0", allocs)
	}
}

func BenchmarkFloat32ToSQ4Asymmetric(b *testing.B) {
	rng := rand.New(rand.NewSource(202612))
	for _, dims := range []int{128, 768, 1536} {
		vec := make([]float32, dims)
		for i := range vec {
			vec[i] = float32(rng.NormFloat64())
		}
		vec[0] = 10.0
		vec[1] = -9.5
		dst := make([]byte, SQ4PackedBytes(dims))
		b.Run(fmt.Sprintf("dims=%d", dims), func(b *testing.B) {
			var sink float32
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				m, s := Float32ToSQ4Asymmetric(dst, vec)
				sink += m + s
			}
			if sink == math.MaxFloat32 {
				b.Fatal(sink)
			}
		})
	}
}
