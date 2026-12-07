package collections

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
)

type countingReaderAt struct {
	data  []byte
	reads atomic.Int64
}

func (c *countingReaderAt) ReadAt(p []byte, off int64) (int, error) {
	c.reads.Add(1)
	if off < 0 || off > int64(len(c.data)) {
		return 0, io.EOF
	}
	n := copy(p, c.data[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func buildTextV3Bytes(t *testing.T, w *TextV3Writer) []byte {
	t.Helper()
	var buf bytes.Buffer
	n, err := w.WriteTo(&buf)
	if err != nil {
		t.Fatalf("WriteTo: %v", err)
	}
	if n != int64(buf.Len()) {
		t.Fatalf("WriteTo returned %d, buf.Len()=%d", n, buf.Len())
	}
	return buf.Bytes()
}

func TestTextV3EmptyAndNoTokenDocs(t *testing.T) {
	for _, storePos := range []bool{false, true} {
		t.Run(fmt.Sprintf("pos=%v", storePos), func(t *testing.T) {
			w := NewTextV3Writer(TextV3WriterOptions{
				Analyzer:       TextAnalyzerSplitByNonAlpha,
				StorePositions: storePos,
			})
			if err := w.AddDocument(0, "   !!! ___ "); err != nil {
				t.Fatalf("AddDocument: %v", err)
			}
			data := buildTextV3Bytes(t, w)
			r, err := OpenTextV3Reader(bytes.NewReader(data), int64(len(data)))
			if err != nil {
				t.Fatalf("OpenTextV3Reader: %v", err)
			}
			if r.DocCount() != 1 || r.TermCount() != 0 || r.HasPositions() != storePos {
				t.Fatalf("docCount=%d termCount=%d hasPos=%v", r.DocCount(), r.TermCount(), r.HasPositions())
			}
			if _, ok, err := r.LookupTerm("any"); err != nil || ok {
				t.Fatalf("LookupTerm=%v,%v want false,nil", ok, err)
			}
			var count int
			if err := r.ScanLexiconAll(func(TextV3TermInfo) (bool, error) {
				count++
				return true, nil
			}); err != nil || count != 0 {
				t.Fatalf("ScanLexiconAll count=%d err=%v", count, err)
			}
		})
	}
}

func TestTextV3DocIDValidationAndAddTokens(t *testing.T) {
	w := NewTextV3Writer(TextV3WriterOptions{StorePositions: true})
	if err := w.AddTokens(5, nil); err == nil {
		t.Fatal("expected error for non-zero initial sparse docID")
	}
	if err := w.AddDocument(1, "sparse"); err == nil {
		t.Fatal("expected error for non-zero initial sparse docID in AddDocument")
	}
	if err := w.AddTokens(0, []TextToken{
		{Term: "beta", Position: 4},
		{Term: "", Position: 1},
		{Term: "beta", Position: 2}, // unsorted positions must be sorted
		{Term: "beta", Position: 2}, // duplicate position allowed
		{Term: "alpha", Position: 0},
	}); err != nil {
		t.Fatalf("AddTokens(0): %v", err)
	}
	if err := w.AddTokens(0, nil); err == nil {
		t.Fatal("expected error for duplicate docID")
	}
	if err := w.AddTokens(2, nil); err == nil {
		t.Fatal("expected error for sparse gap docID")
	}
	if err := w.AddDocument(3, "gap"); err == nil {
		t.Fatal("expected error for sparse gap docID in AddDocument")
	}
	if err := w.AddTokens(1, []TextToken{{Term: "neg", Position: -1}}); err == nil {
		t.Fatal("expected error for negative position")
	}
	if err := w.AddDocument(1, "gamma"); err != nil {
		t.Fatalf("AddDocument(1): %v", err)
	}
	if err := w.AddTokens(0, nil); err == nil {
		t.Fatal("expected error for decreasing docID")
	}

	data := buildTextV3Bytes(t, w)
	r, err := OpenTextV3Reader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatalf("OpenTextV3Reader: %v", err)
	}
	info, ok, err := r.LookupTerm("beta")
	if err != nil || !ok {
		t.Fatalf("LookupTerm(beta): ok=%v err=%v", ok, err)
	}
	posIter, err := r.ReadPositions(info)
	if err != nil {
		t.Fatalf("ReadPositions: %v", err)
	}
	pos, ok := posIter.NextPositions()
	if !ok || !slices.Equal(pos, []uint32{2, 2, 4}) {
		t.Fatalf("positions=%v ok=%v want [2 2 4]", pos, ok)
	}
}

func TestTextV3BitpackAndUvarintBlocks(t *testing.T) {
	cases := []struct {
		name   string
		docIDs []uint32
	}{
		{
			name:   "single_zero",
			docIDs: []uint32{0},
		},
		{
			name: "consecutive_260",
			docIDs: func() []uint32 {
				out := make([]uint32, 260)
				for i := range out {
					out[i] = uint32(i)
				}
				return out
			}(),
		},
		{
			name: "strided_500",
			docIDs: func() []uint32 {
				out := make([]uint32, 500)
				for i := range out {
					out[i] = uint32(i*7 + 3)
				}
				return out
			}(),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w := NewTextV3Writer(TextV3WriterOptions{StorePositions: false})
			maxID := tc.docIDs[len(tc.docIDs)-1]
			idx := 0
			for d := uint32(0); d <= maxID; d++ {
				if idx < len(tc.docIDs) && tc.docIDs[idx] == d {
					if err := w.AddTokens(d, []TextToken{{Term: "t", Position: 0}}); err != nil {
						t.Fatalf("AddTokens(%d): %v", d, err)
					}
					idx++
				} else {
					if err := w.AddTokens(d, nil); err != nil {
						t.Fatalf("AddTokens(%d): %v", d, err)
					}
				}
			}
			data := buildTextV3Bytes(t, w)
			r, err := OpenTextV3Reader(bytes.NewReader(data), int64(len(data)))
			if err != nil {
				t.Fatalf("OpenTextV3Reader: %v", err)
			}
			info, ok, err := r.LookupTerm("t")
			if err != nil || !ok {
				t.Fatalf("LookupTerm: ok=%v err=%v", ok, err)
			}
			if info.DocFreq != uint32(len(tc.docIDs)) {
				t.Fatalf("DocFreq=%d want %d", info.DocFreq, len(tc.docIDs))
			}

			// Full Next() scan + DocID()/DocIndex() + Reset()
			it, err := r.ReadPostings(info)
			if err != nil {
				t.Fatalf("ReadPostings: %v", err)
			}
			for pass := 0; pass < 2; pass++ {
				var got []uint32
				for i := 0; ; i++ {
					doc, ok := it.Next()
					if !ok {
						break
					}
					if it.DocID() != doc || it.DocIndex() != i {
						t.Fatalf("pass=%d i=%d DocID=%d DocIndex=%d want %d,%d", pass, i, it.DocID(), it.DocIndex(), doc, i)
					}
					got = append(got, doc)
				}
				if it.Err() != nil {
					t.Fatalf("iter Err: %v", it.Err())
				}
				if !slices.Equal(got, tc.docIDs) {
					t.Fatalf("pass=%d got len=%d want len=%d", pass, len(got), len(tc.docIDs))
				}
				it.Reset()
			}

			// Advance() skipping across blocks
			for _, step := range []int{0, 1, 7, 127, 128, 129, len(tc.docIDs) - 1} {
				if step >= len(tc.docIDs) {
					continue
				}
				it.Reset()
				target := tc.docIDs[step]
				got, ok := it.Advance(target)
				if !ok || got != target || it.DocIndex() != step {
					t.Fatalf("Advance(%d) = %d,%v idx=%d want %d,true idx=%d", target, got, ok, it.DocIndex(), target, step)
				}
				// Advancing to <= current stays at current.
				got2, ok2 := it.Advance(target)
				if !ok2 || got2 != target {
					t.Fatalf("idempotent Advance(%d) = %d,%v", target, got2, ok2)
				}
			}
			// Advance past maxDoc exhausts.
			if tc.docIDs[len(tc.docIDs)-1] < math.MaxUint32 {
				it.Reset()
				if _, ok := it.Advance(tc.docIDs[len(tc.docIDs)-1] + 1); ok {
					t.Fatal("expected Advance past maxDoc to return false")
				}
			}
		})
	}

	// Directly test huge-gap uvarint fallback and high uint32 boundary in the block codec.
	codecCases := []struct {
		name   string
		docIDs []uint32
	}{
		{
			name: "outlier_uvarint_fallback",
			docIDs: func() []uint32 {
				out := make([]uint32, textV3BlockSize)
				for i := 0; i < 64; i++ {
					out[i] = uint32(i)
				}
				out[64] = 1 << 29
				for i := 65; i < textV3BlockSize; i++ {
					out[i] = out[i-1] + 1
				}
				return out
			}(),
		},
		{
			name:   "high_uint32",
			docIDs: []uint32{math.MaxUint32 - 5, math.MaxUint32 - 2, math.MaxUint32},
		},
	}
	for _, tc := range codecCases {
		t.Run("codec_"+tc.name, func(t *testing.T) {
			enc := encodeTextV3DocBlock(nil, tc.docIDs, 0, true)
			var dec [textV3BlockSize]uint32
			if err := decodeTextV3DocBlock(enc, len(tc.docIDs), 0, true, &dec); err != nil {
				t.Fatalf("decodeTextV3DocBlock: %v", err)
			}
			if !slices.Equal(dec[:len(tc.docIDs)], tc.docIDs) {
				t.Fatalf("decoded mismatch for %s", tc.name)
			}
		})
	}
}

func TestTextV3LexiconBlocksPrefixAndRangeGETCounts(t *testing.T) {
	// Build an index with 5000 unique terms and enough postings so the file
	// exceeds 64 KiB and exercises cold Range GETs for lexicon, postings, and positions.
	w := NewTextV3Writer(TextV3WriterOptions{
		Analyzer:       TextAnalyzerSplitByNonAlpha,
		StorePositions: true,
	})
	const numDocs = 400
	const numTerms = 4000
	for d := uint32(0); d < numDocs; d++ {
		toks := make([]TextToken, 0, 12)
		for k := 0; k < 10; k++ {
			termIdx := (int(d)*10 + k) % numTerms
			toks = append(toks, TextToken{
				Term:     fmt.Sprintf("cat_%02d_term_%04d", termIdx%20, termIdx),
				Position: k * 2,
			})
		}
		toks = append(toks, TextToken{Term: "common", Position: 100})
		if err := w.AddTokens(d, toks); err != nil {
			t.Fatalf("AddTokens(%d): %v", d, err)
		}
	}

	data := buildTextV3Bytes(t, w)
	if len(data) <= textV3InitialTailReadBytes {
		t.Fatalf("expected asset > %d bytes to test cold Range GETs, got %d", textV3InitialTailReadBytes, len(data))
	}

	cra := &countingReaderAt{data: data}
	r, err := OpenTextV3Reader(cra, int64(len(data)))
	if err != nil {
		t.Fatalf("OpenTextV3Reader: %v", err)
	}
	if r.DocCount() != numDocs || r.TermCount() != numTerms+1 || !r.HasPositions() {
		t.Fatalf("counts: doc=%d term=%d hasPos=%v", r.DocCount(), r.TermCount(), r.HasPositions())
	}

	// Verify LookupTerm does <= 1 Range GET, ReadPostings does 1 Range GET, ReadPositions does 1 Range GET.
	cra.reads.Store(0)
	info, ok, err := r.LookupTerm("common")
	if err != nil || !ok {
		t.Fatalf("LookupTerm(common): ok=%v err=%v", ok, err)
	}
	if reads := cra.reads.Load(); reads > 1 {
		t.Fatalf("LookupTerm performed %d ReadAt calls, want <= 1", reads)
	}
	if info.DocFreq != numDocs {
		t.Fatalf("common DocFreq=%d want %d", info.DocFreq, numDocs)
	}

	cra.reads.Store(0)
	pIter, err := r.ReadPostings(info)
	if err != nil {
		t.Fatalf("ReadPostings: %v", err)
	}
	if reads := cra.reads.Load(); reads != 1 {
		t.Fatalf("ReadPostings performed %d ReadAt calls, want 1", reads)
	}
	if pIter.DocCount() != numDocs {
		t.Fatalf("DocCount=%d want %d", pIter.DocCount(), numDocs)
	}

	cra.reads.Store(0)
	posIter, err := r.ReadPositions(info)
	if err != nil {
		t.Fatalf("ReadPositions: %v", err)
	}
	if reads := cra.reads.Load(); reads != 1 {
		t.Fatalf("ReadPositions performed %d ReadAt calls, want 1", reads)
	}
	// SeekDoc across 128-doc block boundaries: block 2, block 0, block 3.
	for _, idx := range []int{257, 0, 399, 128, 129} {
		pos, err := posIter.SeekDoc(idx)
		if err != nil {
			t.Fatalf("SeekDoc(%d): %v", idx, err)
		}
		if !slices.Equal(pos, []uint32{100}) {
			t.Fatalf("SeekDoc(%d)=%v want [100]", idx, pos)
		}
	}

	// Verify ScanLexiconPrefix across multiple 64-term blocks.
	var prefixTerms []string
	if err := r.ScanLexiconPrefix("cat_05_", func(ti TextV3TermInfo) (bool, error) {
		prefixTerms = append(prefixTerms, ti.Term)
		return true, nil
	}); err != nil {
		t.Fatalf("ScanLexiconPrefix: %v", err)
	}
	if len(prefixTerms) != numTerms/20 {
		t.Fatalf("prefixTerms=%d want %d", len(prefixTerms), numTerms/20)
	}

	// Verify ScanLexiconAll returns all terms in strictly sorted order.
	var allCount int
	var prev string
	if err := r.ScanLexiconAll(func(ti TextV3TermInfo) (bool, error) {
		if allCount > 0 && ti.Term <= prev {
			t.Fatalf("lexicon unsorted: %q after %q", ti.Term, prev)
		}
		prev = ti.Term
		allCount++
		return true, nil
	}); err != nil {
		t.Fatalf("ScanLexiconAll: %v", err)
	}
	if allCount != numTerms+1 {
		t.Fatalf("ScanLexiconAll=%d want %d", allCount, numTerms+1)
	}
}

func TestTextV3CoalescedLexiconScanReadAtCounts(t *testing.T) {
	// Build a multi-hundred-block uncached lexicon (16,000 terms = 250 blocks of 64)
	// so total lexicon size > 64 KiB (not cached in tail) and <= 4 MiB.
	const numTerms = 16000
	const numCategories = 20
	w := NewTextV3Writer(TextV3WriterOptions{StorePositions: false})
	toks := make([]TextToken, 0, numTerms)
	for i := 0; i < numTerms; i++ {
		toks = append(toks, TextToken{
			Term:     fmt.Sprintf("cat_%02d_term_%05d", i%numCategories, i),
			Position: i,
		})
	}
	if err := w.AddTokens(0, toks); err != nil {
		t.Fatalf("AddTokens: %v", err)
	}
	data := buildTextV3Bytes(t, w)

	cra := &countingReaderAt{data: data}
	r, err := OpenTextV3Reader(cra, int64(len(data)))
	if err != nil {
		t.Fatalf("OpenTextV3Reader: %v", err)
	}
	if r.cachedLexicon != nil {
		t.Fatalf("expected uncached lexicon for coalesced ReadAt test (lexiconLen=%d)", r.lexiconLen)
	}
	if len(r.lexBlocks) < 200 {
		t.Fatalf("expected >= 200 lexicon blocks, got %d", len(r.lexBlocks))
	}

	// 1. ScanLexiconAll across 250 blocks must issue exactly 1 coalesced ReadAt.
	cra.reads.Store(0)
	var allCount int
	var prev string
	if err := r.ScanLexiconAll(func(ti TextV3TermInfo) (bool, error) {
		if allCount > 0 && ti.Term <= prev {
			t.Fatalf("unsorted lexicon: %q after %q", ti.Term, prev)
		}
		prev = ti.Term
		allCount++
		return true, nil
	}); err != nil {
		t.Fatalf("ScanLexiconAll: %v", err)
	}
	if allCount != numTerms {
		t.Fatalf("ScanLexiconAll count=%d want %d", allCount, numTerms)
	}
	if reads := cra.reads.Load(); reads != 1 {
		t.Fatalf("ScanLexiconAll across %d blocks issued %d ReadAt calls, want 1", len(r.lexBlocks), reads)
	}

	// 2. ScanLexiconPrefix over a multi-block prefix span (800 terms = ~13 blocks)
	// must issue exactly 1 coalesced ReadAt.
	cra.reads.Store(0)
	var prefixCount int
	if err := r.ScanLexiconPrefix("cat_07_", func(ti TextV3TermInfo) (bool, error) {
		prefixCount++
		return true, nil
	}); err != nil {
		t.Fatalf("ScanLexiconPrefix: %v", err)
	}
	if prefixCount != numTerms/numCategories {
		t.Fatalf("ScanLexiconPrefix count=%d want %d", prefixCount, numTerms/numCategories)
	}
	if reads := cra.reads.Load(); reads != 1 {
		t.Fatalf("ScanLexiconPrefix across multi-block span issued %d ReadAt calls, want 1", reads)
	}

	// 3. ScanLexiconPrefix before the first term issues 0 ReadAt calls.
	cra.reads.Store(0)
	var beforeCount int
	if err := r.ScanLexiconPrefix("aaa_", func(TextV3TermInfo) (bool, error) {
		beforeCount++
		return true, nil
	}); err != nil {
		t.Fatalf("ScanLexiconPrefix(aaa_): %v", err)
	}
	if beforeCount != 0 || cra.reads.Load() != 0 {
		t.Fatalf("before-first prefix count=%d reads=%d want 0,0", beforeCount, cra.reads.Load())
	}

	// 4. Multi-chunk coalescing with a smaller chunk limit stops cleanly on early exit.
	cra.reads.Store(0)
	var blocksVisited int
	if err := r.scanLexiconBlockRange(0, len(r.lexBlocks), 16<<10, func(b int, blockBytes []byte) (bool, error) {
		blocksVisited++
		return blocksVisited < 5, nil
	}); err != nil {
		t.Fatalf("scanLexiconBlockRange early stop: %v", err)
	}
	if blocksVisited != 5 || cra.reads.Load() != 1 {
		t.Fatalf("early-stop blocksVisited=%d reads=%d want 5,1", blocksVisited, cra.reads.Load())
	}

	// 5. Full scan with 16 KiB chunk limit splits into multiple chunks (far fewer than 250 blocks).
	cra.reads.Store(0)
	blocksVisited = 0
	if err := r.scanLexiconBlockRange(0, len(r.lexBlocks), 16<<10, func(b int, blockBytes []byte) (bool, error) {
		blocksVisited++
		return true, nil
	}); err != nil {
		t.Fatalf("scanLexiconBlockRange multi-chunk: %v", err)
	}
	if blocksVisited != len(r.lexBlocks) {
		t.Fatalf("blocksVisited=%d want %d", blocksVisited, len(r.lexBlocks))
	}
	if reads := cra.reads.Load(); reads <= 1 || reads >= int64(len(r.lexBlocks)/4) {
		t.Fatalf("multi-chunk reads=%d want >1 and << %d", reads, len(r.lexBlocks))
	}
}

func TestTextV3SmallAssetZeroRangeGETLookup(t *testing.T) {
	w := NewTextV3Writer(TextV3WriterOptions{Analyzer: TextAnalyzerSplitByNonAlpha})
	for i := uint32(0); i < 10; i++ {
		if err := w.AddDocument(i, fmt.Sprintf("alpha_beta_%d gamma", i)); err != nil {
			t.Fatalf("AddDocument: %v", err)
		}
	}
	data := buildTextV3Bytes(t, w)
	cra := &countingReaderAt{data: data}
	r, err := OpenTextV3Reader(cra, int64(len(data)))
	if err != nil {
		t.Fatalf("OpenTextV3Reader: %v", err)
	}
	if reads := cra.reads.Load(); reads != 1 {
		t.Fatalf("OpenTextV3Reader on small asset did %d ReadAt calls, want 1", reads)
	}
	cra.reads.Store(0)
	info, ok, err := r.LookupTerm("beta")
	if err != nil || !ok || info.DocFreq != 10 {
		t.Fatalf("LookupTerm(beta)=%+v,%v,%v", info, ok, err)
	}
	if reads := cra.reads.Load(); reads != 0 {
		t.Fatalf("LookupTerm on small cached-lexicon asset did %d ReadAt calls, want 0", reads)
	}
}

func TestTextV3MatchPhraseAndSlop(t *testing.T) {
	w := NewTextV3Writer(TextV3WriterOptions{
		Analyzer:       TextAnalyzerSplitByNonAlpha,
		StorePositions: true,
	})
	docs := []string{
		"quick brown fox jumps over the lazy dog",       // 0: exact "quick brown fox"
		"quick red brown fox jumps",                     // 1: slop 1 for "quick brown fox"
		"fox brown quick",                               // 2: wrong order
		"to be or not to be that is the question",       // 3: repeated terms
		"quick brown something else fox",                // 4: slop 2 for "quick brown fox"
		"padding quick brown fox again quick brown fox", // 5: exact "quick brown fox"
	}
	for i, d := range docs {
		if err := w.AddDocument(uint32(i), d); err != nil {
			t.Fatalf("AddDocument(%d): %v", i, err)
		}
	}
	// Add 300 filler docs with "quick" and "fox" to test multi-block skipping.
	for i := 6; i < 306; i++ {
		if err := w.AddDocument(uint32(i), "quick filler fox"); err != nil {
			t.Fatalf("AddDocument(%d): %v", i, err)
		}
	}
	if err := w.AddDocument(306, "late quick brown fox"); err != nil {
		t.Fatalf("AddDocument(306): %v", err)
	}

	data := buildTextV3Bytes(t, w)
	r, err := OpenTextV3Reader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatalf("OpenTextV3Reader: %v", err)
	}

	runPhrase := func(terms []string, slop int) []uint32 {
		postings := make([]*TextV3PostingIter, len(terms))
		positions := make([]*TextV3PositionIter, len(terms))
		for i, term := range terms {
			info, ok, err := r.LookupTerm(term)
			if err != nil || !ok {
				t.Fatalf("LookupTerm(%q): ok=%v err=%v", term, ok, err)
			}
			p, err := r.ReadPostings(info)
			if err != nil {
				t.Fatalf("ReadPostings(%q): %v", term, err)
			}
			pos, err := r.ReadPositions(info)
			if err != nil {
				t.Fatalf("ReadPositions(%q): %v", term, err)
			}
			postings[i] = p
			positions[i] = pos
		}
		var matches []uint32
		if err := MatchPhrase(postings, positions, slop, func(docID uint32) bool {
			matches = append(matches, docID)
			return true
		}); err != nil {
			t.Fatalf("MatchPhrase(%v, slop=%d): %v", terms, slop, err)
		}
		return matches
	}

	if got := runPhrase([]string{"quick", "brown", "fox"}, 0); !slices.Equal(got, []uint32{0, 5, 306}) {
		t.Fatalf("exact phrase=%v want [0 5 306]", got)
	}
	if got := runPhrase([]string{"quick", "brown", "fox"}, 1); !slices.Equal(got, []uint32{0, 1, 5, 306}) {
		t.Fatalf("slop=1 phrase=%v want [0 1 5 306]", got)
	}
	if got := runPhrase([]string{"quick", "brown", "fox"}, 2); !slices.Equal(got, []uint32{0, 1, 4, 5, 306}) {
		t.Fatalf("slop=2 phrase=%v want [0 1 4 5 306]", got)
	}
	if got := runPhrase([]string{"to", "be", "or", "not", "to", "be"}, 0); !slices.Equal(got, []uint32{3}) {
		t.Fatalf("repeated-term phrase=%v want [3]", got)
	}
	if got := runPhrase([]string{"lazy"}, 0); !slices.Equal(got, []uint32{0}) {
		t.Fatalf("single-term phrase=%v want [0]", got)
	}
}

func TestTextV3MatchPhraseSlopLinearTimeNoBacktracking(t *testing.T) {
	// Regression test for combinatorial backtracking: 50 repeated "a" tokens,
	// filler, and a trailing "b" with maxSlop=50.
	w := NewTextV3Writer(TextV3WriterOptions{
		Analyzer:       TextAnalyzerSplitByNonAlpha,
		StorePositions: true,
	})
	// Doc 0: 50 "a"s, then 55 "x"s, then "b" -> shortest span for 6-term phrase
	// ("a","a","a","a","a","b") starts at pos 45..49 and hits "b" at pos 105:
	// span = 105 - 45 = 60, gap = 60 - 5 = 55 > 50 (non-match, worst-case scan!).
	var doc0 []TextToken
	pos := 0
	for i := 0; i < 50; i++ {
		doc0 = append(doc0, TextToken{Term: "a", Position: pos})
		pos++
	}
	for i := 0; i < 55; i++ {
		doc0 = append(doc0, TextToken{Term: "x", Position: pos})
		pos++
	}
	doc0 = append(doc0, TextToken{Term: "b", Position: pos})
	if err := w.AddTokens(0, doc0); err != nil {
		t.Fatalf("AddTokens(0): %v", err)
	}

	// Doc 1: 50 "a"s, then 50 "x"s, then "b" -> shortest span starts at pos 45..49
	// and hits "b" at pos 100: gap = (100 - 45) - 5 = 50 <= 50 (exact boundary match!).
	var doc1 []TextToken
	pos = 0
	for i := 0; i < 50; i++ {
		doc1 = append(doc1, TextToken{Term: "a", Position: pos})
		pos++
	}
	for i := 0; i < 50; i++ {
		doc1 = append(doc1, TextToken{Term: "x", Position: pos})
		pos++
	}
	doc1 = append(doc1, TextToken{Term: "b", Position: pos})
	if err := w.AddTokens(1, doc1); err != nil {
		t.Fatalf("AddTokens(1): %v", err)
	}

	data := buildTextV3Bytes(t, w)
	r, err := OpenTextV3Reader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatalf("OpenTextV3Reader: %v", err)
	}

	terms := []string{"a", "a", "a", "a", "a", "b"}
	postings := make([]*TextV3PostingIter, len(terms))
	positions := make([]*TextV3PositionIter, len(terms))
	for i, term := range terms {
		info, ok, err := r.LookupTerm(term)
		if err != nil || !ok {
			t.Fatalf("LookupTerm(%q): ok=%v err=%v", term, ok, err)
		}
		p, err := r.ReadPostings(info)
		if err != nil {
			t.Fatalf("ReadPostings(%q): %v", term, err)
		}
		pi, err := r.ReadPositions(info)
		if err != nil {
			t.Fatalf("ReadPositions(%q): %v", term, err)
		}
		postings[i] = p
		positions[i] = pi
	}

	var matches []uint32
	if err := MatchPhrase(postings, positions, 50, func(docID uint32) bool {
		matches = append(matches, docID)
		return true
	}); err != nil {
		t.Fatalf("MatchPhrase: %v", err)
	}
	if !slices.Equal(matches, []uint32{1}) {
		t.Fatalf("matches=%v want [1]", matches)
	}
}

func TestTextV3FailClosedCorruption(t *testing.T) {
	w := NewTextV3Writer(TextV3WriterOptions{
		Analyzer:       TextAnalyzerSplitByNonAlpha,
		StorePositions: true,
	})
	for i := uint32(0); i < 20; i++ {
		if err := w.AddDocument(i, fmt.Sprintf("hello world doc_%d", i)); err != nil {
			t.Fatalf("AddDocument: %v", err)
		}
	}
	valid := buildTextV3Bytes(t, w)

	mutate := func(fn func(b []byte)) []byte {
		cp := append([]byte(nil), valid...)
		fn(cp)
		return cp
	}

	cases := []struct {
		name string
		data []byte
	}{
		{"truncated_tiny", valid[:10]},
		{"bad_header_magic", mutate(func(b []byte) { b[0] ^= 0xFF })},
		{"bad_version", mutate(func(b []byte) { b[4] = 99 })},
		{"unknown_flags", mutate(func(b []byte) { b[8] |= 0x80 })},
		{"nonzero_reserved", mutate(func(b []byte) { b[12] = 1 })},
		{"bad_trailer_magic", mutate(func(b []byte) { b[len(b)-1] ^= 0xFF })},
		{"corrupt_trailer_crc", mutate(func(b []byte) { b[len(b)-6] ^= 0x01 })},
		{"corrupt_footer_crc", mutate(func(b []byte) { b[len(b)-textV3TrailerSize-1] ^= 0x01 })},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := OpenTextV3Reader(bytes.NewReader(tc.data), int64(len(tc.data)))
			if err == nil || !errors.Is(err, ErrTextV3Corrupt) {
				t.Fatalf("OpenTextV3Reader err=%v want ErrTextV3Corrupt", err)
			}
		})
	}

	// Corrupt posting block payload -> ReadPostings or Next fails closed.
	corruptPostings := mutate(func(b []byte) {
		// Flip a byte inside the postings section right after the 16-byte header.
		b[textV3HeaderSize] ^= 0xFF
	})
	r, err := OpenTextV3Reader(bytes.NewReader(corruptPostings), int64(len(corruptPostings)))
	if err != nil {
		t.Fatalf("OpenTextV3Reader(corruptPostings): %v", err)
	}
	var firstTerm TextV3TermInfo
	_ = r.ScanLexiconAll(func(ti TextV3TermInfo) (bool, error) {
		firstTerm = ti
		return false, nil
	})
	if _, err := r.ReadPostings(firstTerm); err == nil || !errors.Is(err, ErrTextV3Corrupt) {
		t.Fatalf("ReadPostings on corrupt postings err=%v want ErrTextV3Corrupt", err)
	}
}

func TestTextV3ConcurrentReads(t *testing.T) {
	w := NewTextV3Writer(TextV3WriterOptions{
		Analyzer:       TextAnalyzerSplitByNonAlpha,
		StorePositions: true,
	})
	for i := uint32(0); i < 300; i++ {
		if err := w.AddDocument(i, fmt.Sprintf("alpha beta gamma_%d delta", i%50)); err != nil {
			t.Fatalf("AddDocument: %v", err)
		}
	}
	data := buildTextV3Bytes(t, w)
	r, err := OpenTextV3Reader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatalf("OpenTextV3Reader: %v", err)
	}

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for iter := 0; iter < 50; iter++ {
				infoA, ok, err := r.LookupTerm("alpha")
				if err != nil || !ok {
					t.Errorf("LookupTerm(alpha): %v %v", ok, err)
					return
				}
				infoB, ok, err := r.LookupTerm("beta")
				if err != nil || !ok {
					t.Errorf("LookupTerm(beta): %v %v", ok, err)
					return
				}
				pA, err := r.ReadPostings(infoA)
				if err != nil {
					t.Errorf("ReadPostings(alpha): %v", err)
					return
				}
				pB, err := r.ReadPostings(infoB)
				if err != nil {
					t.Errorf("ReadPostings(beta): %v", err)
					return
				}
				posA, err := r.ReadPositions(infoA)
				if err != nil {
					t.Errorf("ReadPositions(alpha): %v", err)
					return
				}
				posB, err := r.ReadPositions(infoB)
				if err != nil {
					t.Errorf("ReadPositions(beta): %v", err)
					return
				}
				var count int
				if err := MatchPhrase([]*TextV3PostingIter{pA, pB}, []*TextV3PositionIter{posA, posB}, 0, func(uint32) bool {
					count++
					return true
				}); err != nil {
					t.Errorf("MatchPhrase: %v", err)
					return
				}
				if count != 300 {
					t.Errorf("MatchPhrase count=%d want 300", count)
					return
				}
			}
		}(g)
	}
	wg.Wait()
}

func BenchmarkTextV3ReadAndScanPostings(b *testing.B) {
	w := NewTextV3Writer(TextV3WriterOptions{
		Analyzer:       TextAnalyzerSplitByNonAlpha,
		StorePositions: true,
	})
	for i := uint32(0); i < 10000; i++ {
		if err := w.AddTokens(i, []TextToken{
			{Term: "common", Position: 0},
			{Term: fmt.Sprintf("bucket%d", i%100), Position: 1},
		}); err != nil {
			b.Fatal(err)
		}
	}
	var buf bytes.Buffer
	if _, err := w.WriteTo(&buf); err != nil {
		b.Fatal(err)
	}
	data := buf.Bytes()
	r, err := OpenTextV3Reader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		b.Fatal(err)
	}
	info, ok, err := r.LookupTerm("common")
	if err != nil || !ok {
		b.Fatal("LookupTerm(common) failed")
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		it, err := r.ReadPostings(info)
		if err != nil {
			b.Fatal(err)
		}
		var sum uint32
		for {
			doc, ok := it.Next()
			if !ok {
				break
			}
			sum += doc
		}
		if sum == 0 {
			b.Fatal("unexpected zero sum")
		}
	}
}
