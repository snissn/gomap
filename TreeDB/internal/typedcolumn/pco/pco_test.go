package pco

import (
	"encoding/binary"
	"math"
	"math/rand"
	"testing"

	"github.com/snissn/compress/zstd"
)

func TestLatentBijections(t *testing.T) {
	// Float64 exact bit preservation and strict ordering.
	f64Ordered := []float64{
		math.Inf(-1),
		-1e300,
		-1.5,
		-math.SmallestNonzeroFloat64,
		math.Copysign(0, -1), // -0.0
		0.0,                  // +0.0
		math.SmallestNonzeroFloat64,
		1.5,
		1e300,
		math.Inf(1),
	}
	for i, v := range f64Ordered {
		u := float64ToLatent(v)
		got := latentToFloat64(u)
		if math.Float64bits(got) != math.Float64bits(v) {
			t.Fatalf("f64[%d] bits=%x want=%x", i, math.Float64bits(got), math.Float64bits(v))
		}
		if i > 0 && float64ToLatent(f64Ordered[i-1]) >= u {
			t.Fatalf("f64 ordering broken between %v and %v", f64Ordered[i-1], v)
		}
	}
	// Exact NaN payload preservation (positive & negative quiet/signaling NaNs).
	nan64Bits := []uint64{
		0x7FF8000000000001,
		0x7FF0000000000001,
		0x7FFFFFFFFFFFFFFF,
		0xFFF8000012345678,
		0xFFF0000000000001,
		0xFFFFFFFFFFFFFFFF,
	}
	for _, bits := range nan64Bits {
		v := math.Float64frombits(bits)
		got := latentToFloat64(float64ToLatent(v))
		if math.Float64bits(got) != bits {
			t.Fatalf("nan64 bits=%016x want=%016x", math.Float64bits(got), bits)
		}
	}

	// Float32 exact bit preservation and strict ordering.
	f32Ordered := []float32{
		float32(math.Inf(-1)),
		-1e30,
		-1.5,
		-math.SmallestNonzeroFloat32,
		float32(math.Copysign(0, -1)),
		0.0,
		math.SmallestNonzeroFloat32,
		1.5,
		1e30,
		float32(math.Inf(1)),
	}
	for i, v := range f32Ordered {
		u := float32ToLatent(v)
		got := latentToFloat32(u)
		if math.Float32bits(got) != math.Float32bits(v) {
			t.Fatalf("f32[%d] bits=%x want=%x", i, math.Float32bits(got), math.Float32bits(v))
		}
		if i > 0 && float32ToLatent(f32Ordered[i-1]) >= u {
			t.Fatalf("f32 ordering broken between %v and %v", f32Ordered[i-1], v)
		}
	}
	nan32Bits := []uint32{0x7FC00001, 0x7F800001, 0x7FFFFFFF, 0xFFC01234, 0xFFFFFFFF}
	for _, bits := range nan32Bits {
		v := math.Float32frombits(bits)
		got := latentToFloat32(float32ToLatent(v))
		if math.Float32bits(got) != bits {
			t.Fatalf("nan32 bits=%08x want=%08x", math.Float32bits(got), bits)
		}
	}

	// Int64 / Int32 ordering.
	if int64ToLatent(math.MinInt64) != 0 || int64ToLatent(math.MaxInt64) != math.MaxUint64 {
		t.Fatalf("int64 latent bounds mismatch")
	}
	if int32ToLatent(math.MinInt32) != 0 || int32ToLatent(math.MaxInt32) != math.MaxUint32 {
		t.Fatalf("int32 latent bounds mismatch")
	}
}

func TestFastDivExact(t *testing.T) {
	divisors64 := []uint64{
		2, 3, 4, 5, 7, 10, 16, 60, 100, 1000, 3600, 86400, 1_000_000, 1_000_000_000,
		(1 << 32) - 1, (1 << 32) + 1, (1 << 63) - 1, 1 << 63, (1 << 63) + 1, math.MaxUint64,
	}
	rng := rand.New(rand.NewSource(42))
	for _, d := range divisors64 {
		fd := newFastDiv64(d)
		xs := []uint64{0, 1, d - 1, d, d + 1, math.MaxUint64 - 1, math.MaxUint64}
		for i := 0; i < 64; i++ {
			xs = append(xs, rng.Uint64())
		}
		for _, x := range xs {
			q, r := fd.divMod(x)
			if q != x/d || r != x%d {
				t.Fatalf("fastDiv64(%d).divMod(%d) = (%d,%d), want (%d,%d)", d, x, q, r, x/d, x%d)
			}
		}
	}

	divisors32 := []uint32{2, 3, 4, 5, 7, 10, 60, 100, 1000, 86400, (1 << 31) - 1, 1 << 31, (1 << 31) + 1, math.MaxUint32}
	for _, d := range divisors32 {
		fd := newFastDiv32(d)
		xs := []uint32{0, 1, d - 1, d, d + 1, math.MaxUint32 - 1, math.MaxUint32}
		for i := 0; i < 64; i++ {
			xs = append(xs, rng.Uint32())
		}
		for _, x := range xs {
			q, r := fd.divMod(x)
			if q != x/d || r != x%d {
				t.Fatalf("fastDiv32(%d).divMod(%d) = (%d,%d), want (%d,%d)", d, x, q, r, x/d, x%d)
			}
		}
	}
}

func TestRoundTripInt64Distributions(t *testing.T) {
	rng := rand.New(rand.NewSource(101))
	const n = 8192

	cases := map[string][]int64{
		"empty": {},
		"one":   {42},
		"two":   {math.MinInt64, math.MaxInt64},
		"five":  {-100, -50, 0, 50, 100},
		"constant": func() []int64 {
			out := make([]int64, n)
			for i := range out {
				out[i] = -987654321
			}
			return out
		}(),
		"uniform": func() []int64 {
			out := make([]int64, n)
			for i := range out {
				out[i] = int64(rng.Uint64())
			}
			return out
		}(),
		"sparse": func() []int64 {
			out := make([]int64, n)
			for i := range out {
				if rng.Intn(20) == 0 {
					out[i] = rng.Int63n(100000) - 50000
				}
			}
			return out
		}(),
		"geometric": func() []int64 {
			out := make([]int64, n)
			for i := range out {
				out[i] = int64(math.Floor(-math.Log(rng.Float64()+1e-9) * 100))
			}
			return out
		}(),
		"timestamps_ms": func() []int64 {
			out := make([]int64, n)
			ts := int64(1700000000000)
			for i := range out {
				ts += 1000 + int64(rng.Intn(17)-8)
				out[i] = ts
			}
			return out
		}(),
		"timestamps_mult1000": func() []int64 {
			out := make([]int64, n)
			ts := int64(1700000000) * 1000
			for i := range out {
				ts += int64(1+rng.Intn(5)) * 1000
				out[i] = ts
			}
			return out
		}(),
		"walk": func() []int64 {
			out := make([]int64, n)
			v := int64(100000)
			for i := range out {
				v += int64(rng.Intn(21) - 10)
				out[i] = v
			}
			return out
		}(),
		"cosine": func() []int64 {
			out := make([]int64, n)
			for i := range out {
				out[i] = int64(math.Round(math.Cos(float64(i)*0.02) * 1e6))
			}
			return out
		}(),
		"extremes": func() []int64 {
			out := make([]int64, 129)
			for i := range out {
				switch i % 4 {
				case 0:
					out[i] = math.MinInt64
				case 1:
					out[i] = math.MaxInt64
				case 2:
					out[i] = 0
				case 3:
					out[i] = -1
				}
			}
			return out
		}(),
	}

	var encSc, decSc Scratch
	for name, vals := range cases {
		t.Run(name, func(t *testing.T) {
			enc, err := CompressInt64(nil, vals, &encSc)
			if err != nil {
				t.Fatalf("CompressInt64: %v", err)
			}
			if len(enc) > MaxEncodedBytes(len(vals), 8) {
				t.Fatalf("encoded len %d exceeds MaxEncodedBytes %d", len(enc), MaxEncodedBytes(len(vals), 8))
			}
			got, err := DecompressInt64(nil, enc, len(vals), &decSc)
			if err != nil {
				t.Fatalf("DecompressInt64: %v", err)
			}
			if len(got) != len(vals) {
				t.Fatalf("len=%d want=%d", len(got), len(vals))
			}
			for i := range vals {
				if got[i] != vals[i] {
					t.Fatalf("row %d got=%d want=%d", i, got[i], vals[i])
				}
			}
		})
	}
}

func TestRoundTripFloat64Distributions(t *testing.T) {
	rng := rand.New(rand.NewSource(202))
	const n = 8192

	cases := map[string][]float64{
		"empty": {},
		"special": {
			math.Inf(-1),
			math.Copysign(0, -1),
			0.0,
			math.Inf(1),
			math.Float64frombits(0x7FF8000012345678),
			math.Float64frombits(0xFFF80000ABCDEF01),
			math.Float64frombits(0x7FF0000000000001),
			-math.SmallestNonzeroFloat64,
			math.SmallestNonzeroFloat64,
		},
		"constant": func() []float64 {
			out := make([]float64, n)
			for i := range out {
				out[i] = 3.141592653589793
			}
			return out
		}(),
		"decimal_cents": func() []float64 {
			out := make([]float64, n)
			for i := range out {
				cents := rng.Intn(100000) - 50000
				out[i] = float64(cents) * 0.01
			}
			// Inject special values to prove bit-exactness even in FloatMult mode!
			out[0] = math.Copysign(0, -1)
			out[1] = math.Float64frombits(0x7FF80000CAFEBABE)
			out[2] = math.Inf(-1)
			out[3] = math.Inf(1)
			return out
		}(),
		"f64_from_f32": func() []float64 {
			out := make([]float64, n)
			for i := range out {
				out[i] = float64(float32(rng.NormFloat64() * 100.0))
			}
			out[0] = math.Copysign(0, -1)
			out[1] = math.Float64frombits(0xFFF8000000001234)
			return out
		}(),
		"cosine": func() []float64 {
			out := make([]float64, n)
			for i := range out {
				out[i] = math.Cos(float64(i) * 0.01)
			}
			return out
		}(),
		"walk": func() []float64 {
			out := make([]float64, n)
			v := 100.0
			for i := range out {
				v += (rng.Float64() - 0.5) * 0.1
				out[i] = v
			}
			return out
		}(),
	}

	var encSc, decSc Scratch
	for name, vals := range cases {
		t.Run(name, func(t *testing.T) {
			enc, err := CompressFloat64(nil, vals, &encSc)
			if err != nil {
				t.Fatalf("CompressFloat64: %v", err)
			}
			got, err := DecompressFloat64(nil, enc, len(vals), &decSc)
			if err != nil {
				t.Fatalf("DecompressFloat64: %v", err)
			}
			if len(got) != len(vals) {
				t.Fatalf("len=%d want=%d", len(got), len(vals))
			}
			for i := range vals {
				if math.Float64bits(got[i]) != math.Float64bits(vals[i]) {
					t.Fatalf("row %d bits=%016x want=%016x", i, math.Float64bits(got[i]), math.Float64bits(vals[i]))
				}
			}
		})
	}
}

func TestRoundTripAllSixTypes(t *testing.T) {
	rng := rand.New(rand.NewSource(303))
	const n = 4097 // odd length to exercise tail handling

	// uint64
	u64 := make([]uint64, n)
	for i := range u64 {
		u64[i] = uint64(i)*1000 + uint64(rng.Intn(7))
	}
	u64[0] = 0
	u64[n-1] = math.MaxUint64
	enc, err := CompressUint64(nil, u64, nil)
	if err != nil {
		t.Fatalf("CompressUint64: %v", err)
	}
	gotU64, err := DecompressUint64(nil, enc, n, nil)
	if err != nil {
		t.Fatalf("DecompressUint64: %v", err)
	}
	for i := range u64 {
		if gotU64[i] != u64[i] {
			t.Fatalf("uint64[%d]=%d want=%d", i, gotU64[i], u64[i])
		}
	}

	// int32
	i32 := make([]int32, n)
	for i := range i32 {
		i32[i] = int32(i*100 - 200000)
	}
	i32[0] = math.MinInt32
	i32[1] = math.MaxInt32
	enc, err = CompressInt32(nil, i32, nil)
	if err != nil {
		t.Fatalf("CompressInt32: %v", err)
	}
	gotI32, err := DecompressInt32(nil, enc, n, nil)
	if err != nil {
		t.Fatalf("DecompressInt32: %v", err)
	}
	for i := range i32 {
		if gotI32[i] != i32[i] {
			t.Fatalf("int32[%d]=%d want=%d", i, gotI32[i], i32[i])
		}
	}

	// uint32
	u32 := make([]uint32, n)
	for i := range u32 {
		u32[i] = uint32(rng.Intn(1000)) * 60
	}
	u32[0] = 0
	u32[1] = math.MaxUint32
	enc, err = CompressUint32(nil, u32, nil)
	if err != nil {
		t.Fatalf("CompressUint32: %v", err)
	}
	gotU32, err := DecompressUint32(nil, enc, n, nil)
	if err != nil {
		t.Fatalf("DecompressUint32: %v", err)
	}
	for i := range u32 {
		if gotU32[i] != u32[i] {
			t.Fatalf("uint32[%d]=%d want=%d", i, gotU32[i], u32[i])
		}
	}

	// float32 (decimal + special NaN/-0.0)
	f32 := make([]float32, n)
	for i := range f32 {
		f32[i] = float32(rng.Intn(10000)-5000) * 0.01
	}
	f32[0] = float32(math.Copysign(0, -1))
	f32[1] = math.Float32frombits(0x7FC01234)
	f32[2] = float32(math.Inf(-1))
	f32[3] = float32(math.Inf(1))
	enc, err = CompressFloat32(nil, f32, nil)
	if err != nil {
		t.Fatalf("CompressFloat32: %v", err)
	}
	gotF32, err := DecompressFloat32(nil, enc, n, nil)
	if err != nil {
		t.Fatalf("DecompressFloat32: %v", err)
	}
	for i := range f32 {
		if math.Float32bits(gotF32[i]) != math.Float32bits(f32[i]) {
			t.Fatalf("float32[%d]=%08x want=%08x", i, math.Float32bits(gotF32[i]), math.Float32bits(f32[i]))
		}
	}
}

func TestCorruptAndHostileInputsFailClosed(t *testing.T) {
	vals := make([]int64, 256)
	for i := range vals {
		vals[i] = int64(i*7 + (i % 13))
	}
	valid, err := CompressInt64(nil, vals, nil)
	if err != nil {
		t.Fatalf("CompressInt64: %v", err)
	}

	// Wrong dtype decode.
	if _, err := DecompressUint64(nil, valid, len(vals), nil); err == nil {
		t.Fatal("expected error decoding int64 payload as uint64")
	}
	if _, err := DecompressFloat64(nil, valid, len(vals), nil); err == nil {
		t.Fatal("expected error decoding int64 payload as float64")
	}

	// Wrong row count.
	if _, err := DecompressInt64(nil, valid, len(vals)-1, nil); err == nil {
		t.Fatal("expected error on row count mismatch")
	}
	if _, err := DecompressInt64(nil, valid, MaxRows+1, nil); err == nil {
		t.Fatal("expected error exceeding MaxRows")
	}

	// Trailing byte.
	withTrailing := append(append([]byte(nil), valid...), 0x00)
	if _, err := DecompressInt64(nil, withTrailing, len(vals), nil); err == nil {
		t.Fatal("expected error on trailing byte")
	}

	// Truncated at every prefix.
	for cut := 0; cut < len(valid); cut++ {
		if _, err := DecompressInt64(nil, valid[:cut], len(vals), nil); err == nil {
			t.Fatalf("expected error on truncated payload len=%d (full=%d)", cut, len(valid))
		}
	}

	// Bad version.
	badVer := append([]byte(nil), valid...)
	badVer[0] = 99
	if _, err := DecompressInt64(nil, badVer, len(vals), nil); err == nil {
		t.Fatal("expected error on bad version")
	}

	// Reserved header bits set.
	badFlags := append([]byte(nil), valid...)
	badFlags[1] |= 0x80
	if _, err := DecompressInt64(nil, badFlags, len(vals), nil); err == nil {
		t.Fatal("expected error on reserved header flags")
	}

	// Hostile fuzzed byte slices must never panic.
	rng := rand.New(rand.NewSource(999))
	for i := 0; i < 200; i++ {
		buf := make([]byte, rng.Intn(64))
		rng.Read(buf)
		_, _ = DecompressInt64(nil, buf, 16, nil)
		_, _ = DecompressFloat64(nil, buf, 16, nil)
		_, _ = DecompressInt32(nil, buf, 16, nil)
		_, _ = DecompressFloat32(nil, buf, 16, nil)
	}
}

func BenchmarkPCOVsZSTD(b *testing.B) {
	const n = 8192
	rng := rand.New(rand.NewSource(777))

	// 1. Timestamps (ms with small jitter)
	ts := make([]int64, n)
	cur := int64(1700000000000)
	for i := range ts {
		cur += 1000 + int64(rng.Intn(17)-8)
		ts[i] = cur
	}

	// 2. Decimal prices (float64 cents)
	prices := make([]float64, n)
	for i := range prices {
		prices[i] = float64(rng.Intn(50000)) * 0.01
	}

	// 3. Widened float32 stored as float64
	f64From32 := make([]float64, n)
	for i := range f64From32 {
		f64From32[i] = float64(float32(math.Sin(float64(i)*0.01)*100.0 + rng.NormFloat64()*0.5))
	}

	// 4. Cosine wave (float64)
	cosine := make([]float64, n)
	for i := range cosine {
		cosine[i] = math.Cos(float64(i) * 0.01)
	}

	zEnc, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedDefault), zstd.WithEncoderConcurrency(1), zstd.WithEncoderCRC(false))
	if err != nil {
		b.Fatal(err)
	}
	defer zEnc.Close()
	zDec, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1))
	if err != nil {
		b.Fatal(err)
	}
	defer zDec.Close()

	benchInt64 := func(name string, vals []int64) {
		rawBytes := make([]byte, len(vals)*8)
		for i, v := range vals {
			binary.LittleEndian.PutUint64(rawBytes[i*8:], uint64(v))
		}
		var sc Scratch
		pcoEnc, err := CompressInt64(nil, vals, &sc)
		if err != nil {
			b.Fatal(err)
		}
		zstdEnc := zEnc.EncodeAll(rawBytes, nil)

		b.Run(name+"/PCO_Encode", func(b *testing.B) {
			b.SetBytes(int64(len(rawBytes)))
			var dst []byte
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				dst, err = CompressInt64(dst[:0], vals, &sc)
				if err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(len(rawBytes))/float64(len(pcoEnc)), "ratio")
		})
		b.Run(name+"/PCO_Decode", func(b *testing.B) {
			b.SetBytes(int64(len(rawBytes)))
			out := make([]int64, len(vals))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				out, err = DecompressInt64(out[:0], pcoEnc, len(vals), &sc)
				if err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(len(rawBytes))/float64(len(pcoEnc)), "ratio")
		})
		b.Run(name+"/RawZSTD_Encode", func(b *testing.B) {
			b.SetBytes(int64(len(rawBytes)))
			var dst []byte
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				dst = zEnc.EncodeAll(rawBytes, dst[:0])
			}
			b.ReportMetric(float64(len(rawBytes))/float64(len(zstdEnc)), "ratio")
		})
		b.Run(name+"/RawZSTD_Decode", func(b *testing.B) {
			b.SetBytes(int64(len(rawBytes)))
			dst := make([]byte, 0, len(rawBytes))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				dst, err = zDec.DecodeAll(zstdEnc, dst[:0])
				if err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(len(rawBytes))/float64(len(zstdEnc)), "ratio")
		})
	}

	benchFloat64 := func(name string, vals []float64) {
		rawBytes := make([]byte, len(vals)*8)
		for i, v := range vals {
			binary.LittleEndian.PutUint64(rawBytes[i*8:], math.Float64bits(v))
		}
		var sc Scratch
		pcoEnc, err := CompressFloat64(nil, vals, &sc)
		if err != nil {
			b.Fatal(err)
		}
		zstdEnc := zEnc.EncodeAll(rawBytes, nil)

		b.Run(name+"/PCO_Encode", func(b *testing.B) {
			b.SetBytes(int64(len(rawBytes)))
			var dst []byte
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				dst, err = CompressFloat64(dst[:0], vals, &sc)
				if err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(len(rawBytes))/float64(len(pcoEnc)), "ratio")
		})
		b.Run(name+"/PCO_Decode", func(b *testing.B) {
			b.SetBytes(int64(len(rawBytes)))
			out := make([]float64, len(vals))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				out, err = DecompressFloat64(out[:0], pcoEnc, len(vals), &sc)
				if err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(len(rawBytes))/float64(len(pcoEnc)), "ratio")
		})
		b.Run(name+"/RawZSTD_Encode", func(b *testing.B) {
			b.SetBytes(int64(len(rawBytes)))
			var dst []byte
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				dst = zEnc.EncodeAll(rawBytes, dst[:0])
			}
			b.ReportMetric(float64(len(rawBytes))/float64(len(zstdEnc)), "ratio")
		})
		b.Run(name+"/RawZSTD_Decode", func(b *testing.B) {
			b.SetBytes(int64(len(rawBytes)))
			dst := make([]byte, 0, len(rawBytes))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				dst, err = zDec.DecodeAll(zstdEnc, dst[:0])
				if err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(len(rawBytes))/float64(len(zstdEnc)), "ratio")
		})
	}

	benchInt64("timestamps_ms", ts)
	benchFloat64("decimal_prices", prices)
	benchFloat64("f64_from_f32", f64From32)
	benchFloat64("cosine", cosine)
}
