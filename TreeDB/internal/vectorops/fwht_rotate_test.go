package vectorops

import (
	"math"
	"math/rand"
	"sort"
	"sync"
	"testing"
)

func TestFWHTBlockDecomposition(t *testing.T) {
	cases := []struct {
		dims int
		want []int
	}{
		{1, []int{1}},
		{7, []int{4, 2, 1}},
		{33, []int{32, 1}},
		{64, []int{64}},
		{128, []int{128}},
		{192, []int{64, 64, 64}},
		{384, []int{128, 128, 128}},
		{512, []int{512}},
		{768, []int{256, 256, 256}},
		{1024, []int{1024}},
		{1536, []int{256, 256, 256, 256, 256, 256}},
		{777, []int{512, 256, 8, 1}},
	}
	for _, tc := range cases {
		plan, err := NewFWHTRotationPlan(tc.dims, DefaultFWHTRotationSeed)
		if err != nil {
			t.Fatalf("NewFWHTRotationPlan(%d): %v", tc.dims, err)
		}
		got := plan.Blocks()
		if len(got) != len(tc.want) {
			t.Fatalf("dims=%d blocks=%v want %v", tc.dims, got, tc.want)
		}
		sum := 0
		for i := range got {
			if got[i] != tc.want[i] {
				t.Fatalf("dims=%d blocks=%v want %v", tc.dims, got, tc.want)
			}
			if got[i]&(got[i]-1) != 0 || got[i] <= 0 {
				t.Fatalf("dims=%d block[%d]=%d not power of two", tc.dims, i, got[i])
			}
			sum += got[i]
		}
		if sum != tc.dims {
			t.Fatalf("dims=%d sum(blocks)=%d want %d", tc.dims, sum, tc.dims)
		}
	}

	if _, err := NewFWHTRotationPlan(0, DefaultFWHTRotationSeed); err == nil {
		t.Fatal("expected error for dims=0")
	}
	if _, err := NewFWHTRotationPlan(-5, DefaultFWHTRotationSeed); err == nil {
		t.Fatal("expected error for dims=-5")
	}
}

func TestFWHTRotationExactIsometryAndInverse(t *testing.T) {
	dimsList := []int{1, 7, 64, 128, 192, 384, 512, 768, 1024, 1536, 777, 2500}
	rng := rand.New(rand.NewSource(42))

	dot64 := func(a, b []float32) float64 {
		var s float64
		for i := range a {
			s += float64(a[i]) * float64(b[i])
		}
		return s
	}
	l2Sq64 := func(a, b []float32) float64 {
		var s float64
		for i := range a {
			d := float64(a[i]) - float64(b[i])
			s += d * d
		}
		return s
	}

	for _, dims := range dimsList {
		plan, err := NewFWHTRotationPlan(dims, DefaultFWHTRotationSeed)
		if err != nil {
			t.Fatalf("NewFWHTRotationPlan(%d): %v", dims, err)
		}
		x := make([]float32, dims)
		y := make([]float32, dims)
		for i := 0; i < dims; i++ {
			x[i] = float32(rng.NormFloat64())
			y[i] = float32(rng.NormFloat64())
		}
		// Inject a huge outlier to verify exact preservation under extreme range.
		x[0] = 35.0
		if dims > 1 {
			y[dims-1] = -28.0
		}

		qx := make([]float32, dims)
		qy := make([]float32, dims)
		plan.Rotate(qx, x, nil)
		plan.Rotate(qy, y, nil)

		origDot := dot64(x, y)
		rotDot := dot64(qx, qy)
		dotScale := math.Max(1.0, math.Sqrt(dot64(x, x)*dot64(y, y)))
		if math.Abs(origDot-rotDot) > 1e-4*dotScale {
			t.Fatalf("dims=%d inner product mismatch: orig=%v rot=%v diff=%v", dims, origDot, rotDot, math.Abs(origDot-rotDot))
		}

		origL2 := math.Sqrt(l2Sq64(x, y))
		rotL2 := math.Sqrt(l2Sq64(qx, qy))
		l2Scale := math.Max(1.0, origL2)
		if math.Abs(origL2-rotL2) > 1e-4*l2Scale {
			t.Fatalf("dims=%d L2 mismatch: orig=%v rot=%v diff=%v", dims, origL2, rotL2, math.Abs(origL2-rotL2))
		}

		origNorm := math.Sqrt(dot64(x, x))
		rotNorm := math.Sqrt(dot64(qx, qx))
		if math.Abs(origNorm-rotNorm) > 1e-4*math.Max(1.0, origNorm) {
			t.Fatalf("dims=%d norm mismatch: orig=%v rot=%v", dims, origNorm, rotNorm)
		}

		// Verify RotateInPlace matches out-of-place Rotate.
		inPlace := append([]float32(nil), x...)
		plan.RotateInPlace(inPlace)
		for i := range qx {
			if inPlace[i] != qx[i] {
				t.Fatalf("dims=%d RotateInPlace[%d]=%v != Rotate[%d]=%v", dims, i, inPlace[i], i, qx[i])
			}
		}

		// Verify Q^T (Q x) == x.
		rec := make([]float32, dims)
		plan.InverseRotate(rec, qx, nil)
		maxErr := 0.0
		for i := range x {
			if d := math.Abs(float64(rec[i]) - float64(x[i])); d > maxErr {
				maxErr = d
			}
		}
		if maxErr > 1e-3*math.Max(1.0, origNorm) {
			t.Fatalf("dims=%d Q^T(Qx) maxErr=%v too large", dims, maxErr)
		}

		// Verify InverseRotateInPlace matches out-of-place InverseRotate.
		inPlaceInv := append([]float32(nil), qx...)
		plan.InverseRotateInPlace(inPlaceInv)
		for i := range rec {
			if inPlaceInv[i] != rec[i] {
				t.Fatalf("dims=%d InverseRotateInPlace[%d]=%v != InverseRotate[%d]=%v", dims, i, inPlaceInv[i], i, rec[i])
			}
		}

		// Verify exact DC preservation: Q * (c * 1) == c * 1.
		ones := make([]float32, dims)
		for i := range ones {
			ones[i] = 1.5
		}
		qOnes := make([]float32, dims)
		plan.Rotate(qOnes, ones, nil)
		for i := range qOnes {
			if math.Abs(float64(qOnes[i])-1.5) > 1e-4 {
				t.Fatalf("dims=%d DC preservation failed at [%d]: got=%v want=1.5", dims, i, qOnes[i])
			}
		}
	}
}

func TestSQ4RotatedEncodeDecodeRoundTrip(t *testing.T) {
	const dims = 768
	plan, err := NewFWHTRotationPlan(dims, DefaultFWHTRotationSeed)
	if err != nil {
		t.Fatalf("NewFWHTRotationPlan: %v", err)
	}
	rng := rand.New(rand.NewSource(12345))
	v := make([]float32, dims)
	var normSq float64
	for i := range v {
		val := rng.NormFloat64()
		if i == 17 || i == 311 || i == 612 {
			val *= 25.0 // transformer-style outlier dimensions
		}
		v[i] = float32(val)
		normSq += val * val
	}
	invNorm := float32(1.0 / math.Sqrt(normSq))
	for i := range v {
		v[i] *= invNorm
	}

	packed := SQ4PackedBytes(dims)
	codeRot := make([]byte, packed)
	minRot, scaleRot := Float32ToSQ4AsymmetricRotated(codeRot, v, plan, nil, nil)
	recRot := make([]float32, dims)
	SQ4AsymmetricToFloat32Rotated(recRot, codeRot, minRot, scaleRot, plan, nil)

	codeUnrot := make([]byte, packed)
	minUnrot, scaleUnrot := Float32ToSQ4Asymmetric(codeUnrot, v)
	recUnrot := make([]float32, dims)
	SQ4AsymmetricToFloat32(recUnrot, codeUnrot, minUnrot, scaleUnrot)

	mse := func(a, b []float32) float64 {
		var s float64
		for i := range a {
			d := float64(a[i]) - float64(b[i])
			s += d * d
		}
		return s / float64(len(a))
	}
	cosSim := func(a, b []float32) float64 {
		var dot, na, nb float64
		for i := range a {
			dot += float64(a[i]) * float64(b[i])
			na += float64(a[i]) * float64(a[i])
			nb += float64(b[i]) * float64(b[i])
		}
		return dot / (math.Sqrt(na) * math.Sqrt(nb))
	}

	mseRot := mse(v, recRot)
	mseUnrot := mse(v, recUnrot)
	cosRot := cosSim(v, recRot)
	cosUnrot := cosSim(v, recUnrot)
	t.Logf("768D outlier vector: rotated SQ4 mse=%.6e cos=%.5f | unrotated SQ4 mse=%.6e cos=%.5f", mseRot, cosRot, mseUnrot, cosUnrot)
	if cosRot < 0.99 {
		t.Fatalf("rotated SQ4 Decode(Encode(v)) cosine=%.5f < 0.99", cosRot)
	}
	if mseRot >= mseUnrot*0.35 {
		t.Fatalf("expected rotated SQ4 MSE (%.6e) to be substantially lower than unrotated SQ4 MSE (%.6e)", mseRot, mseUnrot)
	}
}

func TestSQ4RotatedHeavyTailed768DRecallImprovement(t *testing.T) {
	const (
		dims       = 768
		numDocs    = 600
		numQueries = 25
		topK       = 10
	)
	plan, err := NewFWHTRotationPlan(dims, DefaultFWHTRotationSeed)
	if err != nil {
		t.Fatalf("NewFWHTRotationPlan: %v", err)
	}
	rng := rand.New(rand.NewSource(777))

	// Generate clustered 768D unit vectors with realistic transformer-style
	// outlier spikes (a few coordinates with 15x-30x larger magnitude).
	const numClusters = 20
	centers := make([][]float32, numClusters)
	for c := 0; c < numClusters; c++ {
		vec := make([]float32, dims)
		for d := 0; d < dims; d++ {
			vec[d] = float32(rng.NormFloat64())
		}
		centers[c] = vec
	}
	outlierDims := []int{13, 147, 389, 601}
	makeVec := func(cluster int, noise float64) []float32 {
		vec := make([]float32, dims)
		var normSq float64
		for d := 0; d < dims; d++ {
			v := float64(centers[cluster][d]) + noise*rng.NormFloat64()
			vec[d] = float32(v)
		}
		// Realistic transformer-style shared outlier dimensions with large
		// magnitude (+35 / -35) that stretch the per-vector [min, max] span
		// without carrying discriminative cluster separation.
		vec[outlierDims[0]] += float32(35.0 + 1.5*rng.NormFloat64())
		vec[outlierDims[1]] += float32(-32.0 + 1.5*rng.NormFloat64())
		vec[outlierDims[2]] += float32(28.0 + 1.5*rng.NormFloat64())
		vec[outlierDims[3]] += float32(-25.0 + 1.5*rng.NormFloat64())
		for d := 0; d < dims; d++ {
			normSq += float64(vec[d]) * float64(vec[d])
		}
		inv := float32(1.0 / math.Sqrt(normSq))
		for d := 0; d < dims; d++ {
			vec[d] *= inv
		}
		return vec
	}

	docs := make([][]float32, numDocs)
	for i := 0; i < numDocs; i++ {
		docs[i] = makeVec(i%numClusters, 1.35)
	}
	queries := make([][]float32, numQueries)
	for i := 0; i < numQueries; i++ {
		queries[i] = makeVec(i%numClusters, 1.15)
	}

	packed := SQ4PackedBytes(dims)
	unrotCodes := make([][]byte, numDocs)
	unrotMins := make([]float32, numDocs)
	unrotScales := make([]float32, numDocs)
	rotCodes := make([][]byte, numDocs)
	rotMins := make([]float32, numDocs)
	rotScales := make([]float32, numDocs)
	rotScratch := make([]float32, dims)
	tmpScratch := make([]float32, dims)

	for i, doc := range docs {
		unrotCodes[i] = make([]byte, packed)
		unrotMins[i], unrotScales[i] = Float32ToSQ4Asymmetric(unrotCodes[i], doc)
		rotCodes[i] = make([]byte, packed)
		rotMins[i], rotScales[i] = Float32ToSQ4AsymmetricRotated(rotCodes[i], doc, plan, rotScratch, tmpScratch)
	}

	type scored struct {
		id    int
		score float64
	}
	topKSet := func(scores []float64) map[int]struct{} {
		items := make([]scored, len(scores))
		for i, s := range scores {
			items[i] = scored{id: i, score: s}
		}
		sort.Slice(items, func(i, j int) bool {
			if items[i].score != items[j].score {
				return items[i].score > items[j].score
			}
			return items[i].id < items[j].id
		})
		out := make(map[int]struct{}, topK)
		for i := 0; i < topK; i++ {
			out[items[i].id] = struct{}{}
		}
		return out
	}

	var unrotRecall, rotRecall float64
	qInt8 := make([]int8, dims)
	qRot := make([]float32, dims)
	for _, q := range queries {
		gtScores := make([]float64, numDocs)
		for i, doc := range docs {
			var dot float64
			for d := 0; d < dims; d++ {
				dot += float64(doc[d]) * float64(q[d])
			}
			gtScores[i] = dot
		}
		gt := topKSet(gtScores)

		// Unrotated SQ4 scoring
		qScale, qSumInt := QuantizeSQ4Int8Query(qInt8, q)
		qSum := float64(qSumInt)
		unrotScores := make([]float64, numDocs)
		for i := 0; i < numDocs; i++ {
			rawDot := DotSQ4Int8Query(unrotCodes[i], qInt8, dims)
			unrotScores[i] = (float64(unrotScales[i])*float64(rawDot) + float64(unrotMins[i])*qSum) * qScale
		}
		gotUnrot := topKSet(unrotScores)

		// FWHT-rotated SQ4 scoring
		plan.Rotate(qRot, q, tmpScratch)
		qScaleRot, qSumIntRot := QuantizeSQ4Int8Query(qInt8, qRot)
		qSumRot := float64(qSumIntRot)
		rotScores := make([]float64, numDocs)
		for i := 0; i < numDocs; i++ {
			rawDot := DotSQ4Int8Query(rotCodes[i], qInt8, dims)
			rotScores[i] = (float64(rotScales[i])*float64(rawDot) + float64(rotMins[i])*qSumRot) * qScaleRot
		}
		gotRot := topKSet(rotScores)

		var uHits, rHits int
		for id := range gotUnrot {
			if _, ok := gt[id]; ok {
				uHits++
			}
		}
		for id := range gotRot {
			if _, ok := gt[id]; ok {
				rHits++
			}
		}
		unrotRecall += float64(uHits) / float64(topK)
		rotRecall += float64(rHits) / float64(topK)
	}
	unrotRecall /= float64(numQueries)
	rotRecall /= float64(numQueries)
	t.Logf("Heavy-tailed 768D SQ4 Recall@10: unrotated=%.4f, FWHT-rotated=%.4f (gain=+%.4f)", unrotRecall, rotRecall, rotRecall-unrotRecall)
	if rotRecall < unrotRecall+0.10 {
		t.Fatalf("expected FWHT-rotated SQ4 Recall@10 (%.4f) to beat unrotated SQ4 (%.4f) by at least +0.10", rotRecall, unrotRecall)
	}
	if rotRecall < 0.80 {
		t.Fatalf("expected FWHT-rotated SQ4 Recall@10 >= 0.80, got %.4f", rotRecall)
	}
}

func TestFWHTRotateZeroAllocsAndConcurrentRace(t *testing.T) {
	for _, dims := range []int{768, 1536} {
		plan, err := NewFWHTRotationPlan(dims, DefaultFWHTRotationSeed)
		if err != nil {
			t.Fatalf("NewFWHTRotationPlan(%d): %v", dims, err)
		}
		v := make([]float32, dims)
		for i := range v {
			v[i] = float32(i%17-8) * 0.1
		}
		allocs := testing.AllocsPerRun(100, func() {
			plan.RotateInPlace(v)
		})
		if allocs != 0 {
			t.Fatalf("dims=%d RotateInPlace allocs/op=%v want 0", dims, allocs)
		}
	}

	plan, err := NewFWHTRotationPlan(768, DefaultFWHTRotationSeed)
	if err != nil {
		t.Fatalf("NewFWHTRotationPlan(768): %v", err)
	}
	base := make([]float32, 768)
	for i := range base {
		base[i] = float32(math.Sin(float64(i)))
	}
	want := append([]float32(nil), base...)
	plan.RotateInPlace(want)

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			buf := make([]float32, 768)
			for iter := 0; iter < 50; iter++ {
				copy(buf, base)
				plan.RotateInPlace(buf)
				for i := range want {
					if buf[i] != want[i] {
						t.Errorf("concurrent RotateInPlace mismatch at %d: got %v want %v", i, buf[i], want[i])
						return
					}
				}
			}
		}()
	}
	wg.Wait()
}

func TestFWHTRotationLargeFiniteNoOverflow(t *testing.T) {
	for _, dims := range []int{64, 768} {
		plan, err := NewFWHTRotationPlan(dims, DefaultFWHTRotationSeed)
		if err != nil {
			t.Fatalf("NewFWHTRotationPlan(%d): %v", dims, err)
		}
		for _, val := range []float32{1e37, 1e38} {
			// Constant vector c*1: DC-preserving Q*1 == 1 must leave every coordinate
			// finite and equal to val, and SQ4 must encode (val, 0) rather than (0, 0).
			src := make([]float32, dims)
			for i := range src {
				src[i] = val
			}
			rot := make([]float32, dims)
			plan.Rotate(rot, src, nil)
			for i, got := range rot {
				if math.IsNaN(float64(got)) || math.IsInf(float64(got), 0) {
					t.Fatalf("dims=%d val=%g rot[%d]=%v overflowed", dims, val, i, got)
				}
				if math.Abs(float64(got)-float64(val)) > 1e-5*float64(val) {
					t.Fatalf("dims=%d val=%g rot[%d]=%g want %g", dims, val, i, got, val)
				}
			}

			// In-place forward + inverse round-trip.
			inPlace := append([]float32(nil), src...)
			plan.RotateInPlace(inPlace)
			plan.InverseRotateInPlace(inPlace)
			for i, got := range inPlace {
				if math.IsNaN(float64(got)) || math.IsInf(float64(got), 0) {
					t.Fatalf("dims=%d val=%g roundtrip[%d]=%v overflowed", dims, val, i, got)
				}
				if math.Abs(float64(got)-float64(val)) > 1e-5*float64(val) {
					t.Fatalf("dims=%d val=%g roundtrip[%d]=%g want %g", dims, val, i, got, val)
				}
			}

			// SQ4 encode must preserve (val, 0), not collapse to (0, 0).
			code := make([]byte, SQ4PackedBytes(dims))
			minVal, scale := Float32ToSQ4AsymmetricRotated(code, src, plan, nil, nil)
			if minVal != val || scale != 0 {
				t.Fatalf("dims=%d val=%g SQ4 encoded (min=%g, scale=%g) want (%g, 0)", dims, val, minVal, scale, val)
			}
		}

		// Alternating ±1e37 vector must stay finite and satisfy Q^T(Qx) ≈ x.
		alt := make([]float32, dims)
		for i := range alt {
			if i%2 == 0 {
				alt[i] = 1e37
			} else {
				alt[i] = -1e37
			}
		}
		rot := make([]float32, dims)
		plan.Rotate(rot, alt, nil)
		for i, got := range rot {
			if math.IsNaN(float64(got)) || math.IsInf(float64(got), 0) {
				t.Fatalf("dims=%d alternating 1e37 rot[%d]=%v overflowed", dims, i, got)
			}
		}
		rec := make([]float32, dims)
		plan.InverseRotate(rec, rot, nil)
		for i, got := range rec {
			if math.IsNaN(float64(got)) || math.IsInf(float64(got), 0) {
				t.Fatalf("dims=%d alternating 1e37 rec[%d]=%v overflowed", dims, i, got)
			}
			if math.Abs(float64(got)-float64(alt[i])) > 1e-4*1e37 {
				t.Fatalf("dims=%d alternating 1e37 rec[%d]=%g want %g", dims, i, got, alt[i])
			}
		}
	}
}

func BenchmarkFWHTRotate768D(b *testing.B) {
	plan, err := NewFWHTRotationPlan(768, DefaultFWHTRotationSeed)
	if err != nil {
		b.Fatal(err)
	}
	v := make([]float32, 768)
	for i := range v {
		v[i] = float32(i%13-6) * 0.05
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		plan.RotateInPlace(v)
	}
}

func BenchmarkFWHTRotate1536D(b *testing.B) {
	plan, err := NewFWHTRotationPlan(1536, DefaultFWHTRotationSeed)
	if err != nil {
		b.Fatal(err)
	}
	v := make([]float32, 1536)
	for i := range v {
		v[i] = float32(i%13-6) * 0.05
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		plan.RotateInPlace(v)
	}
}
