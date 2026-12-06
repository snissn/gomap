package collections

import (
	"context"
	"math/rand"
	"testing"
)

func TestColumnHNSWNextCandidateSeedBitsetParity(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	for _, rowCount := range []int{0, 1, 2, 63, 64, 65, 127, 128, 129, 513} {
		words := (rowCount + 63) >> 6
		visitBits := make([]uint64, words)
		visitMarks := make([]uint16, rowCount)
		const epoch = uint16(7)

		for i := 0; i < rowCount; i++ {
			if rng.Intn(3) != 0 {
				visitBits[i>>6] |= uint64(1) << (uint(i) & 63)
				visitMarks[i] = epoch
			}
		}

		for start := -2; start <= rowCount+2; start++ {
			wantSeed, wantOK := columnHNSWSearchPackNextCandidateSeed(start, rowCount, visitMarks, epoch)
			gotSeed, gotOK := columnHNSWSearchPackNextCandidateSeedBitset(start, rowCount, visitBits)
			if gotSeed != wantSeed || gotOK != wantOK {
				t.Fatalf("rowCount=%d start=%d: bitset=(%d,%v) want=(%d,%v)", rowCount, start, gotSeed, gotOK, wantSeed, wantOK)
			}
			gotCtxSeed, gotCtxOK, err := columnHNSWSearchPackNextCandidateSeedBitsetWithContext(context.Background(), start, rowCount, visitBits)
			if err != nil || gotCtxSeed != wantSeed || gotCtxOK != wantOK {
				t.Fatalf("rowCount=%d start=%d ctx: bitset=(%d,%v,%v) want=(%d,%v,nil)", rowCount, start, gotCtxSeed, gotCtxOK, err, wantSeed, wantOK)
			}
		}

		// Canceled context must fail closed when scanning unvisited rows.
		if rowCount > 0 {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			if _, _, err := columnHNSWSearchPackNextCandidateSeedBitsetWithContext(ctx, 0, rowCount, visitBits); err == nil {
				t.Fatalf("rowCount=%d: expected context cancellation error", rowCount)
			}
		}
	}
}

func TestColumnHNSWFrontierAndTopHeapsTieBreaking(t *testing.T) {
	var s columnVectorGraphNativeSearchScratch
	rng := rand.New(rand.NewSource(99))

	// Generate candidates with intentional score ties to verify lower-ordinal preference.
	const n = 200
	candidates := make([]columnVectorGraphSearchCandidate, n)
	for i := 0; i < n; i++ {
		score := float64(rng.Intn(25)) * 0.25
		candidates[i] = columnVectorGraphSearchCandidate{ordinal: i, score: score}
	}

	// Verify frontier max-heap pops in strict columnVectorGraphSearchCandidateBetter order.
	s.frontier = make([]columnVectorGraphSearchCandidate, 0, n)
	for _, c := range candidates {
		s.pushFrontier(c)
	}
	var prev columnVectorGraphSearchCandidate
	for i := 0; i < n; i++ {
		got, ok := s.popFrontier()
		if !ok {
			t.Fatalf("popFrontier failed at %d", i)
		}
		if i > 0 && columnVectorGraphSearchCandidateBetter(got, prev) {
			t.Fatalf("frontier out of order at %d: prev=%+v got=%+v", i, prev, got)
		}
		prev = got
	}
	if _, ok := s.popFrontier(); ok {
		t.Fatal("expected empty frontier")
	}

	// Verify insertTop + retainTopBestFirst matches full sort for multiple limits.
	for _, ef := range []int{1, 4, 10, 32, 128} {
		s.top = s.top[:0]
		for _, c := range candidates {
			s.insertTop(ef, c)
		}
		if len(s.top) != ef {
			t.Fatalf("ef=%d: len(top)=%d", ef, len(s.top))
		}
		// Copy all candidates and sort by exact comparator for oracle.
		oracle := append([]columnVectorGraphSearchCandidate(nil), candidates...)
		s2 := columnVectorGraphNativeSearchScratch{top: oracle}
		s2.sortTopBestFirst()

		topK := min(10, ef)
		s.retainTopBestFirst(topK)
		if len(s.top) != topK {
			t.Fatalf("ef=%d topK=%d: len(top)=%d", ef, topK, len(s.top))
		}
		for i := 0; i < topK; i++ {
			if s.top[i] != s2.top[i] {
				t.Fatalf("ef=%d topK=%d idx=%d: got=%+v want=%+v", ef, topK, i, s.top[i], s2.top[i])
			}
		}
	}
}
