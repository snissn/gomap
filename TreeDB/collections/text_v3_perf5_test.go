package collections

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/snissn/gomap/TreeDB/internal/crc"
)

type textV3Perf5CountingReaderAt struct {
	data    []byte
	reads   atomic.Int64
	posMin  uint64
	posMax  uint64
	posRead atomic.Int64
}

func (c *textV3Perf5CountingReaderAt) ReadAt(p []byte, off int64) (int, error) {
	c.reads.Add(1)
	if c.posMax > c.posMin && off >= 0 {
		uoff := uint64(off)
		uend := uoff + uint64(len(p))
		if uoff < c.posMax && uend > c.posMin {
			c.posRead.Add(1)
		}
	}
	if off < 0 || off >= int64(len(c.data)) {
		return 0, io.EOF
	}
	n := copy(p, c.data[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func buildTextV3Perf5Corpus(t *testing.T, numDocs int, opts TextV3WriterOptions) (*TextV3Reader, []byte) {
	t.Helper()
	w := NewTextV3Writer(opts)
	for doc := 0; doc < numDocs; doc++ {
		var parts []string
		// Common terms (~50% and ~25% density) to exercise dense bitset paths.
		if doc%2 == 0 {
			parts = append(parts, "commoneven")
		}
		if doc%3 == 0 {
			parts = append(parts, "commonthree")
		}
		if doc%4 == 0 {
			parts = append(parts, "commonfour")
		}
		if doc%5 == 0 {
			parts = append(parts, "alpha", "beta")
		}
		if doc%7 == 0 {
			parts = append(parts, "gamma", "delta")
		}
		if doc%11 == 0 {
			parts = append(parts, "quick", "brown", "fox", "jumps")
		} else if doc%13 == 0 {
			// Contains the same tokens out of phrase order.
			parts = append(parts, "jumps", "quick", "extra", "brown", "extra", "fox")
		}
		if doc%17 == 0 {
			parts = append(parts, "to", "be", "or", "not", "to", "be")
		}
		if doc%19 == 0 {
			parts = append(parts, fmt.Sprintf("pref%02d", doc%10))
		}
		if len(parts) == 0 {
			parts = append(parts, "filler")
		}
		if err := w.AddDocument(uint32(doc), strings.Join(parts, " ")); err != nil {
			t.Fatalf("AddDocument(%d): %v", doc, err)
		}
	}
	var buf bytes.Buffer
	if _, err := w.WriteTo(&buf); err != nil {
		t.Fatalf("WriteTo: %v", err)
	}
	data := buf.Bytes()
	r, err := OpenTextV3Reader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatalf("OpenTextV3Reader: %v", err)
	}
	return r, data
}

func TestTextV3GroupByDenseU8AndPairAndRLEParity(t *testing.T) {
	const numDocs = 600
	r, _ := buildTextV3Perf5Corpus(t, numDocs, TextV3WriterOptions{
		Analyzer:       TextAnalyzerSplitByNonAlpha,
		StorePositions: true,
	})

	// Build flatU8 with non-zero base and some bucket values >= numBuckets.
	const baseU8 uint32 = 37
	flatU8 := make([]uint8, numDocs-int(baseU8)-19)
	for i := range flatU8 {
		flatU8[i] = uint8((i*7 + 3) % 12) // values 0..11; test numBuckets=10 to verify out-of-range skip
	}

	// Build flatA/flatB with distinct bases for DenseU8Pair.
	const baseA uint32 = 15
	const baseB uint32 = 42
	flatA := make([]uint8, numDocs-int(baseA)-10)
	for i := range flatA {
		flatA[i] = uint8((i*3 + 1) % 6) // 0..5, test nA=5
	}
	flatB := make([]uint8, numDocs-int(baseB)-25)
	for i := range flatB {
		flatB[i] = uint8((i*5 + 2) % 9) // 0..8, test nB=8
	}

	// Build RLE runs covering [0, numDocs-11) with varying run lengths (including sub-word and multi-word runs).
	var runs []TextV3DocRun
	runEnds := []uint32{5, 17, 64, 65, 128, 200, 203, 350, 444, 512, uint32(numDocs - 11)}
	for i, end := range runEnds {
		runs = append(runs, TextV3DocRun{
			Bucket: uint32(i % 7), // 0..6, test numBuckets=6 to verify bucket >= numBuckets skip
			EndDoc: end,
		})
	}
	rleBucketForDoc := func(doc uint32) (uint32, bool) {
		var prev uint32
		for _, run := range runs {
			if doc >= prev && doc < run.EndDoc {
				return run.Bucket, true
			}
			prev = run.EndDoc
		}
		return 0, false
	}

	exprs := []struct {
		name string
		expr TextV3Expr
	}{
		{"MatchAll", TextV3MatchAll()},
		{"Term_dense", TextV3Term("commoneven")},
		{"Term_sparse", TextV3Term("gamma")},
		{"AND_dense", TextV3And(TextV3Term("commoneven"), TextV3Term("commonthree"))},
		{"AND_sparse", TextV3And(TextV3Term("alpha"), TextV3Term("gamma"))},
		{"OR_2", TextV3Or(TextV3Term("alpha"), TextV3Term("gamma"))},
		{"OR_many_bitset", TextV3Or(TextV3Term("commoneven"), TextV3Term("commonthree"), TextV3Term("commonfour"), TextV3Term("alpha"))},
		{"NOT", TextV3Not(TextV3Term("commoneven"), TextV3Term("commonthree"))},
		{"MinMatch2_dense", TextV3MinMatch(2, TextV3Term("commoneven"), TextV3Term("commonthree"), TextV3Term("commonfour"))},
		{"MinMatch2_sparse", TextV3MinMatch(2, TextV3Term("alpha"), TextV3Term("gamma"), TextV3Term("jumps"))},
		{"Phrase_exact", TextV3Phrase([]string{"quick", "brown", "fox"}, 0)},
		{"Phrase_slop", TextV3Phrase([]string{"quick", "brown", "fox"}, 3)},
		{"Phrase_repeated", TextV3Phrase([]string{"to", "be", "or", "not", "to", "be"}, 0)},
		{"Prefix", TextV3Prefix("pref")},
		{"Empty", TextV3Term("nonexistent_term_xyz")},
	}

	optCases := []struct {
		name string
		opts TextV3ExecOptions
	}{
		{"unbounded", TextV3ExecOptions{}},
		{"min_max", TextV3ExecOptions{MinDoc: 50, MaxDoc: 480, HasMaxDoc: true}},
		{"filter", TextV3ExecOptions{Filter: func(doc uint32) bool { return doc%3 != 1 }}},
		{"min_max_filter", TextV3ExecOptions{MinDoc: 20, MaxDoc: 520, HasMaxDoc: true, Filter: func(doc uint32) bool { return doc%2 == 0 }}},
		{"empty_range", TextV3ExecOptions{MinDoc: 300, MaxDoc: 300, HasMaxDoc: true}},
	}

	for _, ec := range exprs {
		for _, oc := range optCases {
			t.Run(ec.name+"/"+oc.name, func(t *testing.T) {
				// 1. DenseU8 parity
				const numBucketsU8 = 10
				wantU8Map, err := r.GroupByCount(ec.expr, oc.opts, func(doc uint32) (uint32, bool) {
					if doc < baseU8 || doc-baseU8 >= uint32(len(flatU8)) {
						return 0, false
					}
					b := uint32(flatU8[doc-baseU8])
					if b >= numBucketsU8 {
						return 0, false
					}
					return b, true
				})
				if err != nil {
					t.Fatalf("GroupByCount(U8 ref): %v", err)
				}
				gotU8, err := r.GroupByCountDenseU8(ec.expr, oc.opts, numBucketsU8, flatU8, baseU8)
				if err != nil {
					t.Fatalf("GroupByCountDenseU8: %v", err)
				}
				if len(gotU8) != numBucketsU8 {
					t.Fatalf("gotU8 len=%d want=%d", len(gotU8), numBucketsU8)
				}
				for b := 0; b < numBucketsU8; b++ {
					if gotU8[b] != wantU8Map[uint32(b)] {
						t.Fatalf("DenseU8 bucket %d = %d, want %d", b, gotU8[b], wantU8Map[uint32(b)])
					}
				}

				// 2. DenseU8Pair parity
				const nA, nB = 5, 8
				wantPairMap, err := r.GroupByCount(ec.expr, oc.opts, func(doc uint32) (uint32, bool) {
					if doc < baseA || doc-baseA >= uint32(len(flatA)) {
						return 0, false
					}
					if doc < baseB || doc-baseB >= uint32(len(flatB)) {
						return 0, false
					}
					a := uint32(flatA[doc-baseA])
					b := uint32(flatB[doc-baseB])
					if a >= nA || b >= nB {
						return 0, false
					}
					return a*nB + b, true
				})
				if err != nil {
					t.Fatalf("GroupByCount(Pair ref): %v", err)
				}
				gotPair, err := r.GroupByCountDenseU8Pair(ec.expr, oc.opts, nA, nB, flatA, baseA, flatB, baseB)
				if err != nil {
					t.Fatalf("GroupByCountDenseU8Pair: %v", err)
				}
				if len(gotPair) != nA*nB {
					t.Fatalf("gotPair len=%d want=%d", len(gotPair), nA*nB)
				}
				for idx := 0; idx < nA*nB; idx++ {
					if gotPair[idx] != wantPairMap[uint32(idx)] {
						t.Fatalf("DenseU8Pair idx %d = %d, want %d", idx, gotPair[idx], wantPairMap[uint32(idx)])
					}
				}

				// 3. RLE parity
				const numBucketsRLE = 6
				wantRLEMap, err := r.GroupByCount(ec.expr, oc.opts, func(doc uint32) (uint32, bool) {
					b, ok := rleBucketForDoc(doc)
					if !ok || b >= numBucketsRLE {
						return 0, false
					}
					return b, true
				})
				if err != nil {
					t.Fatalf("GroupByCount(RLE ref): %v", err)
				}
				gotRLE, err := r.GroupByCountRLE(ec.expr, oc.opts, numBucketsRLE, runs)
				if err != nil {
					t.Fatalf("GroupByCountRLE: %v", err)
				}
				if len(gotRLE) != numBucketsRLE {
					t.Fatalf("gotRLE len=%d want=%d", len(gotRLE), numBucketsRLE)
				}
				for b := 0; b < numBucketsRLE; b++ {
					if gotRLE[b] != wantRLEMap[uint32(b)] {
						t.Fatalf("RLE bucket %d = %d, want %d", b, gotRLE[b], wantRLEMap[uint32(b)])
					}
				}
			})
		}
	}

	// Verify >256 buckets heap path for DenseU8Pair and RLE, plus validation errors.
	bigFlatA := make([]uint8, numDocs)
	bigFlatB := make([]uint8, numDocs)
	for i := 0; i < numDocs; i++ {
		bigFlatA[i] = uint8(i % 20)
		bigFlatB[i] = uint8(i % 20)
	}
	gotBigPair, err := r.GroupByCountDenseU8Pair(TextV3MatchAll(), TextV3ExecOptions{}, 20, 20, bigFlatA, 0, bigFlatB, 0)
	if err != nil || len(gotBigPair) != 400 {
		t.Fatalf("GroupByCountDenseU8Pair(>256): len=%d err=%v", len(gotBigPair), err)
	}
	var sumBig uint64
	for _, c := range gotBigPair {
		sumBig += c
	}
	if sumBig != numDocs {
		t.Fatalf("sumBig=%d want=%d", sumBig, numDocs)
	}

	if _, err := r.GroupByCountDenseU8(TextV3MatchAll(), TextV3ExecOptions{}, -1, flatU8, 0); err == nil {
		t.Fatal("expected error for negative numBuckets in GroupByCountDenseU8")
	}
	if _, err := r.GroupByCountDenseU8Pair(TextV3MatchAll(), TextV3ExecOptions{}, -1, 2, flatA, 0, flatB, 0); err == nil {
		t.Fatal("expected error for negative nA in GroupByCountDenseU8Pair")
	}
	if _, err := r.GroupByCountRLE(TextV3MatchAll(), TextV3ExecOptions{}, 5, []TextV3DocRun{{0, 10}, {1, 10}}); err == nil {
		t.Fatal("expected error for non-strictly-increasing EndDoc in GroupByCountRLE")
	}
}

func TestTextV3ProgressiveRarestPairPhrase(t *testing.T) {
	w := NewTextV3Writer(TextV3WriterOptions{
		Analyzer:       TextAnalyzerSplitByNonAlpha,
		StorePositions: true,
	})

	// Build a corpus where:
	// - "common" appears in almost every doc (high DocFreq)
	// - "rare1" and "rare2" appear in docs 10, 20, 30, 40
	//   - In docs 10, 20, 30: "rare1" and "rare2" are far apart (fail rarest-pair distance check)
	//   - In doc 40: "common rare1 middle rare2 tail" matches 4-term phrase
	// - "norel1" and "norel2" appear in docs 50, 60 with "common" but NEVER at distance 1
	// - 8-term phrase matches in doc 70
	// - repeated-term phrase "to be or not to be" matches in docs 80, 81
	for d := 0; d < 100; d++ {
		var text string
		switch d {
		case 10, 20, 30:
			text = "common rare1 x y z w rare2 common"
		case 40:
			text = "common rare1 middle rare2 tail"
		case 50, 60:
			text = "common norel1 a b c d e norel2"
		case 70:
			text = "one two three four five six seven eight"
		case 71:
			text = "one two three four five six eight seven"
		case 80:
			text = "hamlet to be or not to be end"
		case 81:
			text = "to be or not to be"
		case 82:
			text = "to be or not to x be"
		default:
			text = fmt.Sprintf("common middle tail doc_%d", d)
		}
		if err := w.AddDocument(uint32(d), text); err != nil {
			t.Fatalf("AddDocument(%d): %v", d, err)
		}
	}

	var buf bytes.Buffer
	if _, err := w.WriteTo(&buf); err != nil {
		t.Fatalf("WriteTo: %v", err)
	}
	data := buf.Bytes()

	cra := &textV3Perf5CountingReaderAt{data: data}
	r, err := OpenTextV3Reader(cra, int64(len(data)))
	if err != nil {
		t.Fatalf("OpenTextV3Reader: %v", err)
	}
	cra.posMin = r.positionsOff
	cra.posMax = r.positionsOff + r.positionsLen

	// 1. Empty posting intersection -> 0 position reads!
	cra.posRead.Store(0)
	cnt, err := r.Count(TextV3Phrase([]string{"rare1", "norel1", "common"}, 0))
	if err != nil {
		t.Fatalf("Count empty phrase: %v", err)
	}
	if cnt != 0 {
		t.Fatalf("expected 0 matches, got %d", cnt)
	}
	if got := cra.posRead.Load(); got != 0 {
		t.Fatalf("expected 0 position ReadAt calls for empty intersection, got %d", got)
	}

	// 2. Non-empty posting intersection, but rarest pair ("norel1", "norel2") fails distance check:
	//    Stage 2 ("common") must NOT be fetched (so only the 2 rarest terms are read).
	//    Verify exact count = 0 for both standalone Count and AND(Phrase, Term).
	for _, tc := range []struct {
		name string
		expr TextV3Expr
	}{
		{"standalone", TextV3Phrase([]string{"common", "norel1", "norel2"}, 0)},
		{"and_phrase", TextV3And(TextV3Term("common"), TextV3Phrase([]string{"common", "norel1", "norel2"}, 0))},
	} {
		cra.posRead.Store(0)
		gotCnt, err := r.Count(tc.expr)
		if err != nil {
			t.Fatalf("Count(%s): %v", tc.name, err)
		}
		if gotCnt != 0 {
			t.Fatalf("Count(%s) = %d, want 0", tc.name, gotCnt)
		}
		// "norel1" and "norel2" are adjacent in sorted lexicon so ReadPositionsBatch coalesces them into 1 ReadAt
		// (or at most 2 if uncoalesced); "common" is far away and must NOT be read.
		if got := cra.posRead.Load(); got == 0 || got > 2 {
			t.Fatalf("%s: expected 1..2 position ReadAt calls (rarest pair only), got %d", tc.name, got)
		}
	}

	// 3. 3-term, 4-term, 8-term, slop>0, and repeated-term phrases match exact docs.
	cases := []struct {
		name string
		expr TextV3Expr
		want []uint32
	}{
		{"4term_exact", TextV3Phrase([]string{"common", "rare1", "middle", "rare2"}, 0), []uint32{40}},
		{"3term_slop4", TextV3Phrase([]string{"common", "rare1", "rare2"}, 4), []uint32{10, 20, 30, 40}},
		{"3term_slop1", TextV3Phrase([]string{"common", "rare1", "rare2"}, 1), []uint32{40}},
		{"8term_exact", TextV3Phrase([]string{"one", "two", "three", "four", "five", "six", "seven", "eight"}, 0), []uint32{70}},
		{"repeated_exact", TextV3Phrase([]string{"to", "be", "or", "not", "to", "be"}, 0), []uint32{80, 81}},
		{"repeated_slop1", TextV3Phrase([]string{"to", "be", "or", "not", "to", "be"}, 1), []uint32{80, 81, 82}},
		{"or_phrases", TextV3Or(TextV3Phrase([]string{"common", "rare1", "middle", "rare2"}, 0), TextV3Phrase([]string{"to", "be", "or", "not", "to", "be"}, 0)), []uint32{40, 80, 81}},
		{"and_phrase_term", TextV3And(TextV3Term("hamlet"), TextV3Phrase([]string{"to", "be", "or", "not", "to", "be"}, 0)), []uint32{80}},
	}
	for _, tc := range cases {
		var got []uint32
		if err := r.ForEach(tc.expr, TextV3ExecOptions{}, func(docID uint32) bool {
			got = append(got, docID)
			return true
		}); err != nil {
			t.Fatalf("ForEach(%s): %v", tc.name, err)
		}
		if !slices.Equal(got, tc.want) {
			t.Fatalf("ForEach(%s) = %v, want %v", tc.name, got, tc.want)
		}
		cnt, err := r.Count(tc.expr)
		if err != nil {
			t.Fatalf("Count(%s): %v", tc.name, err)
		}
		if cnt != uint64(len(tc.want)) {
			t.Fatalf("Count(%s) = %d, want %d", tc.name, cnt, len(tc.want))
		}
	}

	// 4. Early-stop onMatch returning false (ForEach and CollectLimit).
	var early []uint32
	if err := r.ForEach(TextV3Phrase([]string{"to", "be", "or", "not", "to", "be"}, 1), TextV3ExecOptions{}, func(docID uint32) bool {
		early = append(early, docID)
		return len(early) < 2
	}); err != nil {
		t.Fatalf("ForEach early stop: %v", err)
	}
	if !slices.Equal(early, []uint32{80, 81}) {
		t.Fatalf("ForEach early stop = %v, want [80 81]", early)
	}
	lim, err := r.CollectLimit(TextV3Phrase([]string{"to", "be", "or", "not", "to", "be"}, 1), TextV3ExecOptions{}, 2)
	if err != nil {
		t.Fatalf("CollectLimit: %v", err)
	}
	if !slices.Equal(lim, []uint32{80, 81}) {
		t.Fatalf("CollectLimit = %v, want [80 81]", lim)
	}
}

func TestTextV3MinLZCompressionRoundTripAndGuards(t *testing.T) {
	// 1. Mutual exclusivity in writer.
	wBadLex := NewTextV3Writer(TextV3WriterOptions{CompressLexicon: true, CompressLexiconMinLZ: true})
	var tmp bytes.Buffer
	if _, err := wBadLex.WriteTo(&tmp); err == nil {
		t.Fatal("expected error when both CompressLexicon and CompressLexiconMinLZ are true")
	}
	wBadPos := NewTextV3Writer(TextV3WriterOptions{StorePositions: true, CompressPositions: true, CompressPositionsMinLZ: true})
	if _, err := wBadPos.WriteTo(&tmp); err == nil {
		t.Fatal("expected error when both CompressPositions and CompressPositionsMinLZ are true")
	}

	// 2. Round-trip across raw, MinLZ lexicon only, MinLZ positions only, and both MinLZ.
	configs := []struct {
		name string
		opts TextV3WriterOptions
	}{
		{"raw", TextV3WriterOptions{Analyzer: TextAnalyzerSplitByNonAlpha, StorePositions: true}},
		{"minlz_lex", TextV3WriterOptions{Analyzer: TextAnalyzerSplitByNonAlpha, StorePositions: true, CompressLexiconMinLZ: true}},
		{"minlz_pos", TextV3WriterOptions{Analyzer: TextAnalyzerSplitByNonAlpha, StorePositions: true, CompressPositionsMinLZ: true}},
		{"minlz_both", TextV3WriterOptions{Analyzer: TextAnalyzerSplitByNonAlpha, StorePositions: true, CompressLexiconMinLZ: true, CompressPositionsMinLZ: true}},
	}

	var rawSize, bothSize int
	var bothData []byte
	for _, cfg := range configs {
		t.Run(cfg.name, func(t *testing.T) {
			r, data := buildTextV3Perf5Corpus(t, 400, cfg.opts)
			if cfg.name == "raw" {
				rawSize = len(data)
			}
			if cfg.name == "minlz_both" {
				bothSize = len(data)
				bothData = data
			}
			if cfg.opts.CompressLexiconMinLZ && !r.hasMinLZLexicon() {
				t.Fatal("expected hasMinLZLexicon() == true")
			}
			if cfg.opts.CompressPositionsMinLZ && !r.hasMinLZPositions() {
				t.Fatal("expected hasMinLZPositions() == true")
			}

			// Verify term lookup, batch lookup, prefix scan, and phrase matching.
			infos, found, err := r.LookupTermsBatch([]string{"commoneven", "quick", "brown", "fox", "missing_term"})
			if err != nil {
				t.Fatalf("LookupTermsBatch: %v", err)
			}
			for i := 0; i < 4; i++ {
				if !found[i] || infos[i].DocFreq == 0 {
					t.Fatalf("term %d not found", i)
				}
			}
			if found[4] {
				t.Fatal("missing_term unexpectedly found")
			}

			cnt, err := r.Count(TextV3Phrase([]string{"quick", "brown", "fox", "jumps"}, 0))
			if err != nil {
				t.Fatalf("Count phrase: %v", err)
			}
			want := uint64((400 + 10) / 11) // docs 0, 11, 22, ..., 396 -> 37 docs
			if cnt != want {
				t.Fatalf("Count phrase = %d, want %d", cnt, want)
			}

			prefCnt, err := r.Count(TextV3Prefix("pref"))
			if err != nil {
				t.Fatalf("Count prefix: %v", err)
			}
			wantPref := uint64((400 + 18) / 19)
			if prefCnt != wantPref {
				t.Fatalf("Count prefix = %d, want %d", prefCnt, wantPref)
			}
		})
	}
	if bothSize >= rawSize {
		t.Fatalf("expected minlz_both (%d B) < raw (%d B)", bothSize, rawSize)
	}

	// 3. Corrupt MinLZ lexicon block fails closed with ErrTextV3Corrupt.
	rBoth, err := OpenTextV3Reader(bytes.NewReader(bothData), int64(len(bothData)))
	if err != nil {
		t.Fatalf("OpenTextV3Reader(bothData): %v", err)
	}
	corruptLex := slices.Clone(bothData)
	corruptLex[rBoth.lexiconOff] ^= 0xFF
	corruptLex[rBoth.lexiconOff+1] ^= 0xAA
	rCorruptLex, err := OpenTextV3Reader(bytes.NewReader(corruptLex), int64(len(corruptLex)))
	if err != nil {
		t.Fatalf("OpenTextV3Reader(corruptLex): %v", err)
	}
	if _, _, err := rCorruptLex.LookupTerm("commoneven"); !errors.Is(err, ErrTextV3Corrupt) {
		t.Fatalf("expected ErrTextV3Corrupt on corrupt MinLZ lexicon, got %v", err)
	}

	// 4. Corrupt MinLZ positions payload & wrong codec tag fail closed with ErrTextV3Corrupt.
	infoCommon, ok, err := rBoth.LookupTerm("commoneven")
	if err != nil || !ok {
		t.Fatalf("LookupTerm(commoneven): ok=%v err=%v", ok, err)
	}
	corruptPos := slices.Clone(bothData)
	// Flip codec tag to ZSTD (1), which is invalid under textV3FlagMinLZPositions.
	corruptPos[infoCommon.PositionsOff] = textV3PosCodecZSTD
	rWrongCodec, err := OpenTextV3Reader(bytes.NewReader(corruptPos), int64(len(corruptPos)))
	if err != nil {
		t.Fatalf("OpenTextV3Reader(wrongCodec): %v", err)
	}
	if _, err := rWrongCodec.ReadPositions(infoCommon); !errors.Is(err, ErrTextV3Corrupt) {
		t.Fatalf("expected ErrTextV3Corrupt for ZSTD codec tag under MinLZ flag, got %v", err)
	}

	// Corrupt MinLZ bytes under codec tag 2.
	corruptPos2 := slices.Clone(bothData)
	if corruptPos2[infoCommon.PositionsOff] == textV3PosCodecMinLZ && infoCommon.PositionsLen > 4 {
		corruptPos2[infoCommon.PositionsOff+1] ^= 0xFF
		corruptPos2[infoCommon.PositionsOff+2] ^= 0xAA
		rBadMLZ, err := OpenTextV3Reader(bytes.NewReader(corruptPos2), int64(len(corruptPos2)))
		if err != nil {
			t.Fatalf("OpenTextV3Reader(corruptPos2): %v", err)
		}
		if _, err := rBadMLZ.ReadPositions(infoCommon); !errors.Is(err, ErrTextV3Corrupt) {
			t.Fatalf("expected ErrTextV3Corrupt for corrupt MinLZ positions, got %v", err)
		}
	}

	// 5. Header/footer mutually exclusive flags rejected fail-closed by OpenTextV3Reader.
	rewriteFlags := func(base []byte, newFlags uint32) []byte {
		out := slices.Clone(base)
		binary.LittleEndian.PutUint32(out[8:12], newFlags)
		trOff := len(out) - textV3TrailerSize
		footerOff := binary.LittleEndian.Uint64(out[trOff : trOff+8])
		footerLen := binary.LittleEndian.Uint32(out[trOff+8 : trOff+12])
		binary.LittleEndian.PutUint32(out[footerOff+4:footerOff+8], newFlags)
		fCRC := crc.Checksum(out[footerOff : footerOff+uint64(footerLen)])
		binary.LittleEndian.PutUint32(out[trOff+12:trOff+16], fCRC)
		var trCRCInput [20]byte
		copy(trCRCInput[0:16], out[trOff:trOff+16])
		copy(trCRCInput[16:20], out[trOff+20:trOff+24])
		binary.LittleEndian.PutUint32(out[trOff+16:trOff+20], crc.Checksum(trCRCInput[:]))
		return out
	}

	badFlagCombos := []uint32{
		rBoth.flags | textV3FlagZSTDLexicon,
		rBoth.flags | textV3FlagZSTDPositions,
		textV3FlagMinLZPositions, // without textV3FlagHasPositions
	}
	for _, bf := range badFlagCombos {
		mut := rewriteFlags(bothData, bf)
		if _, err := OpenTextV3Reader(bytes.NewReader(mut), int64(len(mut))); !errors.Is(err, ErrTextV3Corrupt) {
			t.Fatalf("expected ErrTextV3Corrupt for invalid flags 0x%x, got %v", bf, err)
		}
	}

	// 6. Oversize decode cap guard in textV3EncodePositionsPayloadMinLZ & textV3MinLZDecompress.
	rawPayload := bytes.Repeat([]byte("abcd"), 64) // 256 bytes (>= 128)
	encRaw, _, err := textV3EncodePositionsPayloadMinLZ(nil, nil, rawPayload, 100)
	if err != nil {
		t.Fatalf("textV3EncodePositionsPayloadMinLZ(cap=100): %v", err)
	}
	if len(encRaw) != 1+len(rawPayload) || encRaw[0] != textV3PosCodecRaw {
		t.Fatalf("expected raw fallback when len(raw) > maxDecodeBytes, got tag=%d len=%d", encRaw[0], len(encRaw))
	}
	if _, err := textV3MinLZDecompress(nil, []byte{0xFF, 0xFF, 0xFF, 0xFF, 0x01}); err == nil {
		t.Fatal("expected error from textV3MinLZDecompress on invalid/oversize header")
	}
}

func TestTextV3ForEachPhraseEarlyStopStreaming(t *testing.T) {
	const numDocs = 1024
	w := NewTextV3Writer(TextV3WriterOptions{
		Analyzer:       TextAnalyzerSplitByNonAlpha,
		StorePositions: true,
	})
	for d := 0; d < numDocs; d++ {
		if err := w.AddDocument(uint32(d), "alpha beta gamma"); err != nil {
			t.Fatalf("AddDocument(%d): %v", d, err)
		}
	}
	var buf bytes.Buffer
	if _, err := w.WriteTo(&buf); err != nil {
		t.Fatalf("WriteTo: %v", err)
	}
	data := buf.Bytes()
	r, err := OpenTextV3Reader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatalf("OpenTextV3Reader: %v", err)
	}

	expr := TextV3Phrase([]string{"alpha", "beta", "gamma"}, 0)

	// 1. ForEach returning false on the first match stops immediately at doc 0.
	var got []uint32
	if err := r.ForEach(expr, TextV3ExecOptions{}, func(docID uint32) bool {
		got = append(got, docID)
		return false
	}); err != nil {
		t.Fatalf("ForEach early stop: %v", err)
	}
	if !slices.Equal(got, []uint32{0}) {
		t.Fatalf("ForEach early stop = %v, want [0]", got)
	}

	// 2. ForEach with MinDoc > 0 and early stop advances directly and stops on first match.
	got = got[:0]
	if err := r.ForEach(expr, TextV3ExecOptions{MinDoc: 512}, func(docID uint32) bool {
		got = append(got, docID)
		return false
	}); err != nil {
		t.Fatalf("ForEach(MinDoc=512) early stop: %v", err)
	}
	if !slices.Equal(got, []uint32{512}) {
		t.Fatalf("ForEach(MinDoc=512) early stop = %v, want [512]", got)
	}

	// 3. Verify streaming iterator stops at docIndex 0 without intersecting remaining docs.
	plan, err := r.planExpr(expr)
	if err != nil {
		t.Fatalf("planExpr: %v", err)
	}
	it, err := r.materializePlan(plan, false)
	if err != nil {
		t.Fatalf("materializePlan: %v", err)
	}
	pit, ok := it.(*textV3PhraseIter)
	if !ok {
		t.Fatalf("expected *textV3PhraseIter, got %T", it)
	}
	doc, ok := pit.Next()
	if !ok || doc != 0 {
		t.Fatalf("pit.Next() = (%d, %v), want (0, true)", doc, ok)
	}
	if idx := pit.postings[pit.order[0]].DocIndex(); idx != 0 {
		t.Fatalf("streaming phrase iterator advanced driver to DocIndex=%d, want 0", idx)
	}
}
