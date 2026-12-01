package typedcolumn

import "testing"

func TestCountBitRangeWordBoundaries(t *testing.T) {
	for _, card := range []int{0, 1, 2, 63, 64, 65, 127, 128, 129} {
		groups := 5
		totalBits := groups * card
		words := make([]uint64, (totalBits+63)/64+1)
		expected := make([]int, groups)
		for g := 0; g < groups; g++ {
			for v := 0; v < card; v++ {
				if (g+v*3)%5 == 0 || v == 0 || v == card-1 {
					cell := g*card + v
					words[cell/64] |= uint64(1) << uint(cell%64)
					expected[g]++
				}
			}
		}
		for g := 0; g < groups; g++ {
			got := countBitRange(words, g*card, card)
			if got != expected[g] {
				t.Fatalf("card=%d group=%d got=%d want=%d", card, g, got, expected[g])
			}
		}
	}
}
