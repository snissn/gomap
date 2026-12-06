package typedcolumn

import (
	"encoding/binary"
	"math/rand"
	"slices"
	"strings"
	"testing"
)

func TestNextMatchedDirectBatchMaskedMatchesScalar(t *testing.T) {
	rng := rand.New(rand.NewSource(73))

	makePart := func(vals, abs []byte, target uint8, singleCode bool) queryReadyDirectPredicatePart {
		table := new([256]bool)
		table[target] = true
		return queryReadyDirectPredicatePart{
			column: QueryReadyExecutionColumnView{
				kind:      QueryReadyExecutionColumnCode,
				codeWidth: 1,
				rows:      len(vals),
				values:    vals,
				absent:    abs,
			},
			allowed8:   table,
			singleCode: singleCode,
			targetCode: target,
		}
	}

	collect2 := func(start, rows, limit int, p0, p1 *queryReadyDirectPredicatePart) []int {
		dst := make([]int, limit)
		var out []int
		for cursor := start; cursor < rows; {
			next, n := nextMatchedDirectBatch2(cursor, rows, p0, p1, dst)
			if n == 0 {
				if next != rows {
					t.Fatalf("batch2 zero matches did not advance: next=%d rows=%d", next, rows)
				}
				break
			}
			out = append(out, dst[:n]...)
			if next <= cursor {
				t.Fatalf("batch2 cursor stalled: cursor=%d next=%d", cursor, next)
			}
			cursor = next
		}
		return out
	}

	collect3 := func(start, rows, limit int, p0, p1, p2 *queryReadyDirectPredicatePart) []int {
		dst := make([]int, limit)
		var out []int
		for cursor := start; cursor < rows; {
			next, n := nextMatchedDirectBatch3(cursor, rows, p0, p1, p2, dst)
			if n == 0 {
				if next != rows {
					t.Fatalf("batch3 zero matches did not advance: next=%d rows=%d", next, rows)
				}
				break
			}
			out = append(out, dst[:n]...)
			if next <= cursor {
				t.Fatalf("batch3 cursor stalled: cursor=%d next=%d", cursor, next)
			}
			cursor = next
		}
		return out
	}

	for _, rows := range []int{1, 7, 15, 16, 31, 32, 33, 64, 131, 513} {
		v0 := make([]byte, rows)
		v1 := make([]byte, rows)
		v2 := make([]byte, rows)
		abs0 := make([]byte, (rows+7)>>3)
		abs1 := make([]byte, (rows+7)>>3)
		abs2 := make([]byte, (rows+7)>>3)
		for i := 0; i < rows; i++ {
			v0[i] = byte(rng.Intn(3))
			v1[i] = byte(rng.Intn(3))
			v2[i] = byte(rng.Intn(2))
			if rng.Intn(5) == 0 {
				abs0[i>>3] |= 1 << uint(i&7)
			}
			if rng.Intn(5) == 0 {
				abs1[i>>3] |= 1 << uint(i&7)
			}
			if rng.Intn(5) == 0 {
				abs2[i>>3] |= 1 << uint(i&7)
			}
		}

		for _, limit := range []int{1, 15, 16, 31, 32, 64, 256} {
			for _, start := range []int{0, 1, 7, 8, 15, 17, 31} {
				if start >= rows {
					continue
				}
				// 2-col masked
				p0Fast := makePart(v0, abs0, 1, true)
				p1Fast := makePart(v1, abs1, 2, true)
				p0Ref := makePart(v0, abs0, 1, false)
				p1Ref := makePart(v1, abs1, 2, false)
				got2 := collect2(start, rows, limit, &p0Fast, &p1Fast)
				want2 := collect2(start, rows, limit, &p0Ref, &p1Ref)
				if !slices.Equal(got2, want2) {
					t.Fatalf("nextMatchedDirectBatch2 masked mismatch rows=%d start=%d limit=%d: got %d want %d", rows, start, limit, len(got2), len(want2))
				}

				// 3-col masked
				p2Fast := makePart(v2, abs2, 0, true)
				p2Ref := makePart(v2, abs2, 0, false)
				got3 := collect3(start, rows, limit, &p0Fast, &p1Fast, &p2Fast)
				want3 := collect3(start, rows, limit, &p0Ref, &p1Ref, &p2Ref)
				if !slices.Equal(got3, want3) {
					t.Fatalf("nextMatchedDirectBatch3 masked mismatch rows=%d start=%d limit=%d: got %d want %d", rows, start, limit, len(got3), len(want3))
				}
			}
		}
	}
}

func TestTranslateDirectBatchWidthsAlignmentAndErrors(t *testing.T) {
	rng := rand.New(rand.NewSource(74))
	const rows = 512
	const dictLen = 300

	translation := make([]int, dictLen)
	for i := range translation {
		translation[i] = i*3 + 7
	}

	for _, codeWidth := range []int{1, 2, 4} {
		for _, unaligned := range []bool{false, true} {
			if codeWidth == 1 && unaligned {
				continue
			}
			// Allocate with +1 byte padding when testing unaligned slice starts.
			pad := 0
			if unaligned {
				pad = 1
			}
			raw := make([]byte, rows*codeWidth+pad)
			vals := raw[pad:]
			maxCode := dictLen
			if codeWidth == 1 {
				maxCode = 200
			}
			for r := 0; r < rows; r++ {
				code := rng.Intn(maxCode)
				switch codeWidth {
				case 1:
					vals[r] = byte(code)
				case 2:
					binary.LittleEndian.PutUint16(vals[r*2:], uint16(code))
				case 4:
					binary.LittleEndian.PutUint32(vals[r*4:], uint32(code))
				}
			}

			for _, withAbsent := range []bool{false, true} {
				var abs []byte
				if withAbsent {
					abs = make([]byte, (rows+7)>>3)
					for r := 0; r < rows; r++ {
						if rng.Intn(5) == 0 {
							abs[r>>3] |= 1 << uint(r&7)
						}
					}
				}
				col := QueryReadyExecutionColumnView{
					kind:      QueryReadyExecutionColumnCode,
					codeWidth: codeWidth,
					rows:      rows,
					values:    vals,
					absent:    abs,
				}
				const emptyGlobal = 999999

				for _, batchLen := range []int{0, 1, 2, 3, 4, 5, 7, 8, 9, 15, 16, 17, 256} {
					batch := make([]int, batchLen)
					want := make([]int, batchLen)
					wantTr := 0
					for i := 0; i < batchLen; i++ {
						r := rng.Intn(rows)
						batch[i] = r
						if len(abs) != 0 && abs[r>>3]&(1<<uint(r&7)) != 0 {
							want[i] = emptyGlobal
							continue
						}
						var local int
						switch codeWidth {
						case 1:
							local = int(vals[r])
						case 2:
							local = int(binary.LittleEndian.Uint16(vals[r*2:]))
						case 4:
							local = int(binary.LittleEndian.Uint32(vals[r*4:]))
						}
						want[i] = translation[local]
						wantTr++
					}
					dst := make([]int, batchLen)
					gotTr, err := translateDirectBatch(batch, rows, col, translation, emptyGlobal, dst, "test")
					if err != nil {
						t.Fatalf("width=%d unaligned=%v absent=%v len=%d unexpected err: %v", codeWidth, unaligned, withAbsent, batchLen, err)
					}
					if gotTr != wantTr || !slices.Equal(dst, want) {
						t.Fatalf("width=%d unaligned=%v absent=%v len=%d mismatch: gotTr=%d wantTr=%d", codeWidth, unaligned, withAbsent, batchLen, gotTr, wantTr)
					}
				}

				// Error: out-of-range local code in 4-element group.
				badBatch := []int{0, 1, 2, 3, 4}
				badTrans := translation[:50]
				// Ensure row 2 has local code >= 50 and is not absent.
				if len(abs) != 0 {
					abs[2>>3] &^= 1 << uint(2&7)
				}
				switch codeWidth {
				case 1:
					vals[2] = 77
				case 2:
					binary.LittleEndian.PutUint16(vals[2*2:], 77)
				case 4:
					binary.LittleEndian.PutUint32(vals[2*4:], 77)
				}
				dst := make([]int, len(badBatch))
				if _, err := translateDirectBatch(badBatch, rows, col, badTrans, emptyGlobal, dst, "test"); err == nil || !strings.Contains(err.Error(), "outside domain") {
					t.Fatalf("width=%d unaligned=%v absent=%v expected outside-domain error, got %v", codeWidth, unaligned, withAbsent, err)
				}

				// Error: negative translation entry.
				negTrans := slices.Clone(translation)
				negTrans[77] = -1
				if _, err := translateDirectBatch(badBatch, rows, col, negTrans, emptyGlobal, dst, "test"); err == nil || !strings.Contains(err.Error(), "code=77 outside domain") {
					t.Fatalf("width=%d unaligned=%v absent=%v expected code=77 outside domain, got %v", codeWidth, unaligned, withAbsent, err)
				}

				// Error: absent row with emptyGlobal < 0.
				if len(abs) != 0 {
					abs[1>>3] |= 1 << uint(1&7)
					if _, err := translateDirectBatch(badBatch, rows, col, translation, -1, dst, "test"); err == nil || !strings.Contains(err.Error(), "has no empty domain") {
						t.Fatalf("width=%d unaligned=%v expected no empty domain error, got %v", codeWidth, unaligned, err)
					}
				}
			}
		}
	}
}

var benchTypedColSink int

func BenchmarkNextMatchedDirectBatchMasked(b *testing.B) {
	const rows = 65536
	rng := rand.New(rand.NewSource(102))
	v0 := make([]byte, rows)
	v1 := make([]byte, rows)
	v2 := make([]byte, rows)
	abs0 := make([]byte, (rows+7)>>3)
	abs1 := make([]byte, (rows+7)>>3)
	abs2 := make([]byte, (rows+7)>>3)
	for i := 0; i < rows; i++ {
		v0[i] = byte(rng.Intn(8))
		v1[i] = byte(rng.Intn(8))
		v2[i] = byte(rng.Intn(4))
		if rng.Intn(20) == 0 {
			abs0[i>>3] |= 1 << uint(i&7)
		}
		if rng.Intn(20) == 0 {
			abs1[i>>3] |= 1 << uint(i&7)
		}
		if rng.Intn(20) == 0 {
			abs2[i>>3] |= 1 << uint(i&7)
		}
	}
	makePart := func(vals, abs []byte, target uint8) queryReadyDirectPredicatePart {
		table := new([256]bool)
		table[target] = true
		return queryReadyDirectPredicatePart{
			column: QueryReadyExecutionColumnView{
				kind:      QueryReadyExecutionColumnCode,
				codeWidth: 1,
				rows:      rows,
				values:    vals,
				absent:    abs,
			},
			allowed8:   table,
			singleCode: true,
			targetCode: target,
		}
	}
	p0 := makePart(v0, abs0, 1)
	p1 := makePart(v1, abs1, 2)
	p2 := makePart(v2, abs2, 0)
	var dst [256]int

	b.Run("Batch2/Masked", func(b *testing.B) {
		b.SetBytes(rows * 2)
		var acc int
		for i := 0; i < b.N; i++ {
			for cur := 0; cur < rows; {
				next, n := nextMatchedDirectBatch2(cur, rows, &p0, &p1, dst[:])
				acc += n
				cur = next
			}
		}
		benchTypedColSink = acc
	})
	b.Run("Batch3/Masked", func(b *testing.B) {
		b.SetBytes(rows * 3)
		var acc int
		for i := 0; i < b.N; i++ {
			for cur := 0; cur < rows; {
				next, n := nextMatchedDirectBatch3(cur, rows, &p0, &p1, &p2, dst[:])
				acc += n
				cur = next
			}
		}
		benchTypedColSink = acc
	})
}

func BenchmarkTranslateDirectBatch(b *testing.B) {
	const (
		rows      = 65536
		batchSize = 256
		dictLen   = 262144 // 256k realistic Bluesky did translation table
	)
	rng := rand.New(rand.NewSource(103))
	translation := make([]int, dictLen)
	for i := range translation {
		translation[i] = i ^ 0x5A5A
	}
	const numBatches = 64
	batches := make([][]int, numBatches)
	for bIdx := 0; bIdx < numBatches; bIdx++ {
		batch := make([]int, batchSize)
		base := bIdx * (rows / numBatches)
		for i := range batch {
			batch[i] = (base + i*4) % rows
		}
		batches[bIdx] = batch
	}
	abs := make([]byte, (rows+7)>>3)
	for i := 0; i < rows; i++ {
		if rng.Intn(50) == 0 {
			abs[i>>3] |= 1 << uint(i&7)
		}
	}
	dst := make([]int, batchSize)

	for _, codeWidth := range []int{1, 2, 4} {
		vals := make([]byte, rows*codeWidth)
		for r := 0; r < rows; r++ {
			switch codeWidth {
			case 1:
				vals[r] = byte(rng.Intn(256))
			case 2:
				binary.LittleEndian.PutUint16(vals[r*2:], uint16(rng.Intn(65536)))
			case 4:
				binary.LittleEndian.PutUint32(vals[r*4:], uint32(rng.Intn(dictLen)))
			}
		}
		for _, withAbsent := range []bool{false, true} {
			col := QueryReadyExecutionColumnView{
				kind:      QueryReadyExecutionColumnCode,
				codeWidth: codeWidth,
				rows:      rows,
				values:    vals,
			}
			name := "noAbsent"
			if withAbsent {
				col.absent = abs
				name = "withAbsent"
			}
			b.Run("w"+string(rune('0'+codeWidth))+"/"+name, func(b *testing.B) {
				b.SetBytes(int64(batchSize * codeWidth))
				var acc int
				for i := 0; i < b.N; i++ {
					tr, err := translateDirectBatch(batches[i&(numBatches-1)], rows, col, translation, 0, dst, "bench")
					if err != nil {
						b.Fatal(err)
					}
					acc += tr + dst[0]
				}
				benchTypedColSink = acc
			})
		}
	}
}
