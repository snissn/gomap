package collections

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/snissn/gomap/TreeDB/internal/crc"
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
	if blocksVisited != 5 || cra.reads.Load() < 1 || cra.reads.Load() > textV3LexiconScanMaxPrefetch {
		t.Fatalf("early-stop blocksVisited=%d reads=%d want 5,[1..%d]", blocksVisited, cra.reads.Load(), textV3LexiconScanMaxPrefetch)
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

type delayedReaderAt struct {
	ra          io.ReaderAt
	delay       time.Duration
	reads       atomic.Int64
	inFlight    atomic.Int64
	maxInFlight atomic.Int64
}

func (d *delayedReaderAt) ReadAt(p []byte, off int64) (int, error) {
	d.reads.Add(1)
	cur := d.inFlight.Add(1)
	for {
		prev := d.maxInFlight.Load()
		if cur <= prev || d.maxInFlight.CompareAndSwap(prev, cur) {
			break
		}
	}
	time.Sleep(d.delay)
	defer d.inFlight.Add(-1)
	return d.ra.ReadAt(p, off)
}

func TestTextV3ZSTDRoundTripAndSizeReduction(t *testing.T) {
	build := func(opts TextV3WriterOptions) []byte {
		w := NewTextV3Writer(opts)
		for docID := uint32(0); docID < 1200; docID++ {
			line := fmt.Sprintf(
				"service_alpha_%03d endpoint_v1_%03d error timeout connection reset retry payload_%04d common_a common_b common_c",
				docID%300,
				docID%400,
				docID%600,
			)
			if err := w.AddDocument(docID, line); err != nil {
				t.Fatalf("AddDocument(%d): %v", docID, err)
			}
		}
		return buildTextV3Bytes(t, w)
	}

	rawBytes := build(TextV3WriterOptions{
		Analyzer:       TextAnalyzerSplitByNonAlpha,
		StorePositions: true,
	})
	zstdBytes := build(TextV3WriterOptions{
		Analyzer:          TextAnalyzerSplitByNonAlpha,
		StorePositions:    true,
		CompressLexicon:   true,
		CompressPositions: true,
	})

	rRaw, err := OpenTextV3Reader(bytes.NewReader(rawBytes), int64(len(rawBytes)))
	if err != nil {
		t.Fatalf("OpenTextV3Reader(raw): %v", err)
	}
	rZ, err := OpenTextV3Reader(bytes.NewReader(zstdBytes), int64(len(zstdBytes)))
	if err != nil {
		t.Fatalf("OpenTextV3Reader(zstd): %v", err)
	}

	if rZ.lexBlockSize != textV3LexiconBlockSizeZSTD {
		t.Fatalf("zstd lexBlockSize=%d want %d", rZ.lexBlockSize, textV3LexiconBlockSizeZSTD)
	}
	if rZ.lexiconLen >= rRaw.lexiconLen {
		t.Fatalf("expected ZSTD lexicon reduction: zstd=%d raw=%d", rZ.lexiconLen, rRaw.lexiconLen)
	}
	if rZ.positionsLen >= rRaw.positionsLen {
		t.Fatalf("expected ZSTD positions reduction: zstd=%d raw=%d", rZ.positionsLen, rRaw.positionsLen)
	}
	if len(zstdBytes) >= len(rawBytes) {
		t.Fatalf("expected overall ZSTD size reduction: zstd=%d raw=%d", len(zstdBytes), len(rawBytes))
	}

	// Verify exact lexicon parity via ScanLexiconAll and ScanLexiconPrefix.
	var rawTerms, zstdTerms []TextV3TermInfo
	if err := rRaw.ScanLexiconAll(func(ti TextV3TermInfo) (bool, error) {
		rawTerms = append(rawTerms, ti)
		return true, nil
	}); err != nil {
		t.Fatalf("raw ScanLexiconAll: %v", err)
	}
	if err := rZ.ScanLexiconAll(func(ti TextV3TermInfo) (bool, error) {
		zstdTerms = append(zstdTerms, ti)
		return true, nil
	}); err != nil {
		t.Fatalf("zstd ScanLexiconAll: %v", err)
	}
	if len(rawTerms) != len(zstdTerms) {
		t.Fatalf("term count mismatch: zstd=%d raw=%d", len(zstdTerms), len(rawTerms))
	}
	for i := range rawTerms {
		if rawTerms[i].Term != zstdTerms[i].Term || rawTerms[i].DocFreq != zstdTerms[i].DocFreq {
			t.Fatalf("term[%d] mismatch: zstd=%+v raw=%+v", i, zstdTerms[i], rawTerms[i])
		}
	}

	// Verify postings + positions exact parity across both large (zstd-compressed)
	// and small (raw codec=0) position payloads.
	sampleTerms := []string{"common", "error", "timeout", "service", "payload", "007", "0001", "nonexistentterm"}
	infosRaw, foundRaw, err := rRaw.LookupTermsBatch(sampleTerms)
	if err != nil {
		t.Fatalf("rRaw.LookupTermsBatch: %v", err)
	}
	infosZ, foundZ, err := rZ.LookupTermsBatch(sampleTerms)
	if err != nil {
		t.Fatalf("rZ.LookupTermsBatch: %v", err)
	}
	if !slices.Equal(foundRaw, foundZ) {
		t.Fatalf("LookupTermsBatch found mismatch: zstd=%v raw=%v", foundZ, foundRaw)
	}

	var validRaw, validZ []TextV3TermInfo
	for i := range sampleTerms {
		if !foundRaw[i] {
			continue
		}
		validRaw = append(validRaw, infosRaw[i])
		validZ = append(validZ, infosZ[i])
	}
	pRaw, err := rRaw.ReadPostingsBatch(validRaw)
	if err != nil {
		t.Fatalf("rRaw.ReadPostingsBatch: %v", err)
	}
	pZ, err := rZ.ReadPostingsBatch(validZ)
	if err != nil {
		t.Fatalf("rZ.ReadPostingsBatch: %v", err)
	}
	posRaw, err := rRaw.ReadPositionsBatch(validRaw)
	if err != nil {
		t.Fatalf("rRaw.ReadPositionsBatch: %v", err)
	}
	posZ, err := rZ.ReadPositionsBatch(validZ)
	if err != nil {
		t.Fatalf("rZ.ReadPositionsBatch: %v", err)
	}
	for i := range validRaw {
		for docIdx := 0; ; docIdx++ {
			d1, ok1 := pRaw[i].Next()
			d2, ok2 := pZ[i].Next()
			if ok1 != ok2 || d1 != d2 {
				t.Fatalf("term %q posting[%d]: zstd=(%d,%v) raw=(%d,%v)", validRaw[i].Term, docIdx, d2, ok2, d1, ok1)
			}
			if !ok1 {
				break
			}
			l1, err1 := posRaw[i].SeekDoc(docIdx)
			l2, err2 := posZ[i].SeekDoc(docIdx)
			if err1 != nil || err2 != nil || !slices.Equal(l1, l2) {
				t.Fatalf("term %q pos[%d]: zstd=(%v,%v) raw=(%v,%v)", validRaw[i].Term, docIdx, l2, err2, l1, err1)
			}
		}
	}

	// Verify custom LexiconBlockTerms and invalid LexiconBlockTerms validation.
	customBytes := build(TextV3WriterOptions{
		Analyzer:          TextAnalyzerSplitByNonAlpha,
		StorePositions:    true,
		CompressLexicon:   true,
		LexiconBlockTerms: 128,
	})
	rCustom, err := OpenTextV3Reader(bytes.NewReader(customBytes), int64(len(customBytes)))
	if err != nil {
		t.Fatalf("OpenTextV3Reader(custom): %v", err)
	}
	if rCustom.lexBlockSize != 128 {
		t.Fatalf("custom lexBlockSize=%d want 128", rCustom.lexBlockSize)
	}
	wBad := NewTextV3Writer(TextV3WriterOptions{LexiconBlockTerms: 70000})
	if _, err := wBad.WriteTo(&bytes.Buffer{}); err == nil {
		t.Fatal("expected error for LexiconBlockTerms > 65535")
	}

	// Concurrent reads on ZSTD reader under -race.
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for iter := 0; iter < 15; iter++ {
				in, fn, err := rZ.LookupTermsBatch([]string{"common", "error", "timeout", "connection"})
				if err != nil {
					t.Errorf("LookupTermsBatch: %v", err)
					return
				}
				for _, ok := range fn {
					if !ok {
						t.Errorf("expected all terms found")
						return
					}
				}
				if _, err := rZ.ReadPostingsBatch(in); err != nil {
					t.Errorf("ReadPostingsBatch: %v", err)
					return
				}
				if _, err := rZ.ReadPositionsBatch(in); err != nil {
					t.Errorf("ReadPositionsBatch: %v", err)
					return
				}
			}
		}()
	}
	wg.Wait()
}

func TestTextV3ZSTDCorruptFailClosed(t *testing.T) {
	w := NewTextV3Writer(TextV3WriterOptions{
		Analyzer:          TextAnalyzerSplitByNonAlpha,
		StorePositions:    true,
		CompressLexicon:   true,
		CompressPositions: true,
	})
	for docID := uint32(0); docID < 300; docID++ {
		if err := w.AddDocument(docID, fmt.Sprintf("alpha beta gamma_%03d delta epsilon", docID%40)); err != nil {
			t.Fatalf("AddDocument: %v", err)
		}
	}
	valid := buildTextV3Bytes(t, w)
	rValid, err := OpenTextV3Reader(bytes.NewReader(valid), int64(len(valid)))
	if err != nil {
		t.Fatalf("OpenTextV3Reader: %v", err)
	}
	alphaInfo, ok, err := rValid.LookupTerm("alpha")
	if err != nil || !ok {
		t.Fatalf("LookupTerm(alpha): ok=%v err=%v", ok, err)
	}
	if valid[alphaInfo.PositionsOff] != textV3PosCodecZSTD {
		t.Fatalf("expected alpha positions to use ZSTD codec tag, got %d", valid[alphaInfo.PositionsOff])
	}

	// 1. Corrupt ZSTD lexicon block -> LookupTerm & ScanLexiconAll fail closed.
	corruptLex := append([]byte(nil), valid...)
	corruptLex[rValid.lexiconOff+2] ^= 0xFF
	rCorruptLex, err := OpenTextV3Reader(bytes.NewReader(corruptLex), int64(len(corruptLex)))
	if err != nil {
		t.Fatalf("OpenTextV3Reader(corruptLex): %v", err)
	}
	if _, _, err := rCorruptLex.LookupTerm("alpha"); !errors.Is(err, ErrTextV3Corrupt) {
		t.Fatalf("LookupTerm on corrupt ZSTD lexicon err=%v want ErrTextV3Corrupt", err)
	}
	if err := rCorruptLex.ScanLexiconAll(func(TextV3TermInfo) (bool, error) { return true, nil }); !errors.Is(err, ErrTextV3Corrupt) {
		t.Fatalf("ScanLexiconAll on corrupt ZSTD lexicon err=%v want ErrTextV3Corrupt", err)
	}

	// 2. Corrupt ZSTD positions payload -> ReadPositions & ReadPositionsBatch fail closed.
	corruptPos := append([]byte(nil), valid...)
	corruptPos[alphaInfo.PositionsOff+3] ^= 0xFF
	rCorruptPos, err := OpenTextV3Reader(bytes.NewReader(corruptPos), int64(len(corruptPos)))
	if err != nil {
		t.Fatalf("OpenTextV3Reader(corruptPos): %v", err)
	}
	if _, err := rCorruptPos.ReadPositions(alphaInfo); !errors.Is(err, ErrTextV3Corrupt) {
		t.Fatalf("ReadPositions on corrupt ZSTD positions err=%v want ErrTextV3Corrupt", err)
	}
	if _, err := rCorruptPos.ReadPositionsBatch([]TextV3TermInfo{alphaInfo}); !errors.Is(err, ErrTextV3Corrupt) {
		t.Fatalf("ReadPositionsBatch on corrupt ZSTD positions err=%v want ErrTextV3Corrupt", err)
	}

	// 3. Unknown positions codec tag -> ReadPositions fails closed.
	badCodec := append([]byte(nil), valid...)
	badCodec[alphaInfo.PositionsOff] = 9
	rBadCodec, err := OpenTextV3Reader(bytes.NewReader(badCodec), int64(len(badCodec)))
	if err != nil {
		t.Fatalf("OpenTextV3Reader(badCodec): %v", err)
	}
	if _, err := rBadCodec.ReadPositions(alphaInfo); !errors.Is(err, ErrTextV3Corrupt) {
		t.Fatalf("ReadPositions on unknown codec tag err=%v want ErrTextV3Corrupt", err)
	}

	// 4. textV3FlagZSTDPositions without textV3FlagHasPositions -> OpenTextV3Reader fails closed.
	wNoPos := NewTextV3Writer(TextV3WriterOptions{Analyzer: TextAnalyzerSplitByNonAlpha})
	if err := wNoPos.AddDocument(0, "hello world"); err != nil {
		t.Fatalf("AddDocument: %v", err)
	}
	noPosBytes := buildTextV3Bytes(t, wNoPos)
	// Patch flags in both header and footer and recompute footer + trailer CRCs.
	trailerOff := len(noPosBytes) - textV3TrailerSize
	footerOff := int(binary.LittleEndian.Uint64(noPosBytes[trailerOff : trailerOff+8]))
	footerLen := int(binary.LittleEndian.Uint32(noPosBytes[trailerOff+8 : trailerOff+12]))
	binary.LittleEndian.PutUint32(noPosBytes[8:12], textV3FlagZSTDPositions)
	binary.LittleEndian.PutUint32(noPosBytes[footerOff+4:footerOff+8], textV3FlagZSTDPositions)
	fCRC := crc.ChecksumCastagnoli(noPosBytes[footerOff : footerOff+footerLen])
	binary.LittleEndian.PutUint32(noPosBytes[trailerOff+12:trailerOff+16], fCRC)
	var crcIn [20]byte
	copy(crcIn[0:16], noPosBytes[trailerOff:trailerOff+16])
	copy(crcIn[16:20], noPosBytes[trailerOff+20:trailerOff+24])
	tCRC := crc.ChecksumCastagnoli(crcIn[:])
	binary.LittleEndian.PutUint32(noPosBytes[trailerOff+16:trailerOff+20], tCRC)
	if _, err := OpenTextV3Reader(bytes.NewReader(noPosBytes), int64(len(noPosBytes))); !errors.Is(err, ErrTextV3Corrupt) {
		t.Fatalf("OpenTextV3Reader(zstdPositions without hasPositions) err=%v want ErrTextV3Corrupt", err)
	}
}

func TestTextV3PositionsZSTDMaxDecodeCapFallback(t *testing.T) {
	// Highly compressible payload >= 128 bytes.
	raw := bytes.Repeat([]byte("abcd0123"), 64) // 512 bytes

	// When len(raw) <= maxDecodeBytes, codec tag must be ZSTD (1).
	enc, comp, err := textV3EncodePositionsPayload(nil, nil, raw, len(raw))
	if err != nil {
		t.Fatalf("textV3EncodePositionsPayload(<=cap): %v", err)
	}
	if len(enc) < 2 || enc[0] != textV3PosCodecZSTD {
		t.Fatalf("expected ZSTD codec tag (%d) for len=%d <= cap, got tag=%d", textV3PosCodecZSTD, len(raw), enc[0])
	}
	dec, err := textV3ZSTDDecompress(nil, enc[1:])
	if err != nil || !bytes.Equal(dec, raw) {
		t.Fatalf("decompress mismatch: err=%v equal=%v", err, bytes.Equal(dec, raw))
	}

	// When len(raw) > maxDecodeBytes, must fall back to raw codec tag (0)
	// so the reader's WithDecoderMaxMemory cap never rejects a valid asset.
	encFallback, _, err := textV3EncodePositionsPayload(nil, comp, raw, len(raw)-1)
	if err != nil {
		t.Fatalf("textV3EncodePositionsPayload(>cap): %v", err)
	}
	if len(encFallback) != 1+len(raw) || encFallback[0] != textV3PosCodecRaw {
		t.Fatalf("expected raw codec tag (%d) and len %d for len=%d > cap, got tag=%d len=%d",
			textV3PosCodecRaw, 1+len(raw), len(raw), encFallback[0], len(encFallback))
	}
	if !bytes.Equal(encFallback[1:], raw) {
		t.Fatal("raw fallback payload bytes mismatch")
	}
}

func TestTextV3ParallelBatchReadsLatencyAndRace(t *testing.T) {
	// Build an index with 6 target terms separated by >96 KiB of filler postings,
	// positions, and lexicon blocks so batch reads cannot coalesce into a single
	// ReadAt and must issue parallel disjoint ReadAt calls.
	for _, compress := range []bool{false, true} {
		t.Run(fmt.Sprintf("zstd=%v", compress), func(t *testing.T) {
			w := NewTextV3Writer(TextV3WriterOptions{
				Analyzer:          TextAnalyzerSplitByNonAlpha,
				StorePositions:    true,
				CompressLexicon:   compress,
				CompressPositions: compress,
				LexiconBlockTerms: 16,
			})
			targetTerms := []string{"aa_target", "ee_target", "ii_target", "mm_target", "qq_target", "uu_target"}
			// Add enough unique high-entropy filler terms between targets so that
			// even under ZSTD compression, the gap between adjacent target lexicon
			// blocks, postings ranges, and positions ranges exceeds 64 KiB.
			const numDocs = 2000
			for docID := uint32(0); docID < numDocs; docID++ {
				toks := make([]TextToken, 0, 24)
				pos := 0
				for _, tgt := range targetTerms {
					if docID%4 == 0 {
						toks = append(toks, TextToken{Term: tgt, Position: pos})
						pos++
					}
				}
				for b, prefix := range []string{"bb", "ff", "jj", "nn", "rr"} {
					for k := 0; k < 4; k++ {
						h := uint64(docID*4+uint32(k))*0x9e3779b97f4a7c15 ^ uint64(b+1)*0xbf58476d1ce4e5b9
						term := fmt.Sprintf("%s_%016x_%06d", prefix, h, docID*4+uint32(k))
						toks = append(toks, TextToken{Term: term, Position: pos})
						pos++
					}
				}
				if err := w.AddTokens(docID, toks); err != nil {
					t.Fatalf("AddTokens(%d): %v", docID, err)
				}
			}
			data := buildTextV3Bytes(t, w)

			const perReadDelay = 10 * time.Millisecond
			dra := &delayedReaderAt{
				ra:    bytes.NewReader(data),
				delay: perReadDelay,
			}
			r, err := OpenTextV3Reader(dra, int64(len(data)))
			if err != nil {
				t.Fatalf("OpenTextV3Reader: %v", err)
			}
			// Ensure lexicon is uncached so LookupTermsBatch exercises parallel ReadAt.
			if r.cachedLexicon != nil {
				t.Fatalf("expected uncached lexicon for >64KiB asset (lexiconLen=%d)", r.lexiconLen)
			}

			// 1. Parallel LookupTermsBatch
			dra.reads.Store(0)
			dra.maxInFlight.Store(0)
			start := time.Now()
			infos, found, err := r.LookupTermsBatch(targetTerms)
			lexElapsed := time.Since(start)
			if err != nil {
				t.Fatalf("LookupTermsBatch: %v", err)
			}
			for i, ok := range found {
				if !ok {
					t.Fatalf("term %q not found", targetTerms[i])
				}
			}
			if dra.reads.Load() < 2 {
				t.Fatalf("expected >=2 disjoint lexicon ReadAt calls, got %d", dra.reads.Load())
			}
			if dra.maxInFlight.Load() < 2 {
				t.Fatalf("expected parallel lexicon ReadAt (maxInFlight >= 2), got %d", dra.maxInFlight.Load())
			}
			t.Logf("zstd=%v LookupTermsBatch: reads=%d maxInFlight=%d elapsed=%v", compress, dra.reads.Load(), dra.maxInFlight.Load(), lexElapsed)

			// 2. Parallel ReadPostingsBatch
			dra.reads.Store(0)
			dra.maxInFlight.Store(0)
			start = time.Now()
			pits, err := r.ReadPostingsBatch(infos)
			postElapsed := time.Since(start)
			if err != nil {
				t.Fatalf("ReadPostingsBatch: %v", err)
			}
			if dra.reads.Load() < 2 {
				t.Fatalf("expected >=2 disjoint postings ReadAt calls, got %d", dra.reads.Load())
			}
			if dra.maxInFlight.Load() < 2 {
				t.Fatalf("expected parallel postings ReadAt (maxInFlight >= 2), got %d", dra.maxInFlight.Load())
			}
			for i, pit := range pits {
				if pit.DocCount() != numDocs/4 {
					t.Fatalf("term %q docCount=%d want %d", targetTerms[i], pit.DocCount(), numDocs/4)
				}
			}
			t.Logf("zstd=%v ReadPostingsBatch: reads=%d maxInFlight=%d elapsed=%v", compress, dra.reads.Load(), dra.maxInFlight.Load(), postElapsed)

			// 3. Parallel ReadPositionsBatch
			dra.reads.Store(0)
			dra.maxInFlight.Store(0)
			start = time.Now()
			posIters, err := r.ReadPositionsBatch(infos)
			posElapsed := time.Since(start)
			if err != nil {
				t.Fatalf("ReadPositionsBatch: %v", err)
			}
			if dra.reads.Load() < 2 {
				t.Fatalf("expected >=2 disjoint positions ReadAt calls, got %d", dra.reads.Load())
			}
			if dra.maxInFlight.Load() < 2 {
				t.Fatalf("expected parallel positions ReadAt (maxInFlight >= 2), got %d", dra.maxInFlight.Load())
			}
			for i, posIt := range posIters {
				p, err := posIt.SeekDoc(0)
				if err != nil || len(p) != 1 || p[0] != uint32(i) {
					t.Fatalf("term %q pos[0]=%v err=%v want [%d]", targetTerms[i], p, err, i)
				}
			}
			t.Logf("zstd=%v ReadPositionsBatch: reads=%d maxInFlight=%d elapsed=%v", compress, dra.reads.Load(), dra.maxInFlight.Load(), posElapsed)

			// 4. Concurrent callers under -race (with fast reader).
			rFast, err := OpenTextV3Reader(bytes.NewReader(data), int64(len(data)))
			if err != nil {
				t.Fatalf("OpenTextV3Reader(fast): %v", err)
			}
			var wg sync.WaitGroup
			for g := 0; g < 6; g++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for iter := 0; iter < 10; iter++ {
						in, _, err := rFast.LookupTermsBatch(targetTerms)
						if err != nil {
							t.Errorf("LookupTermsBatch: %v", err)
							return
						}
						if _, err := rFast.ReadPostingsBatch(in); err != nil {
							t.Errorf("ReadPostingsBatch: %v", err)
							return
						}
						if _, err := rFast.ReadPositionsBatch(in); err != nil {
							t.Errorf("ReadPositionsBatch: %v", err)
							return
						}
					}
				}()
			}
			wg.Wait()
		})
	}
}

func TestTextV3FooterHotTermsZeroReadAt(t *testing.T) {
	w := NewTextV3Writer(TextV3WriterOptions{
		Analyzer:          TextAnalyzerSplitByNonAlpha,
		StorePositions:    true,
		CompressLexicon:   true,
		CompressPositions: true,
		FooterMinDocFreq:  40,
		FooterMaxHotTerms: 12,
	})

	const numDocs = 200
	// 15 hot terms with DocFreq >= 40 (top 12 should be embedded in footer,
	// bottom 3 evicted by FooterMaxHotTerms and still resolved via lexicon).
	hotTerms := make([]string, 15)
	hotDF := make([]uint32, 15)
	for i := range hotTerms {
		hotTerms[i] = fmt.Sprintf("hot_term_%02d", i)
		hotDF[i] = uint32(40 + i*10) // 40, 50, ..., 180
	}

	// Add enough unique rare terms so the lexicon exceeds 64 KiB and is NOT
	// cached in the initial tail read (cachedLexicon == nil).
	for d := 0; d < numDocs; d++ {
		var toks []TextToken
		pos := 0
		for i, term := range hotTerms {
			if uint32(d) < hotDF[i] {
				toks = append(toks, TextToken{Term: term, Position: pos})
				pos++
			}
		}
		for r := 0; r < 60; r++ {
			toks = append(toks, TextToken{
				Term:     fmt.Sprintf("rare_lexicon_padding_term_%04d_%02d", d, r),
				Position: pos,
			})
			pos++
		}
		if err := w.AddTokens(uint32(d), toks); err != nil {
			t.Fatalf("AddTokens(%d): %v", d, err)
		}
	}

	data := buildTextV3Bytes(t, w)
	cra := &countingReaderAt{data: data}
	r, err := OpenTextV3Reader(cra, int64(len(data)))
	if err != nil {
		t.Fatalf("OpenTextV3Reader: %v", err)
	}
	if r.cachedLexicon != nil {
		t.Fatalf("expected cachedLexicon == nil for large lexicon (lexiconLen=%d)", r.lexiconLen)
	}
	if (r.flags & textV3FlagFooterHotTerms) == 0 {
		t.Fatalf("expected textV3FlagFooterHotTerms flag to be set")
	}
	if len(r.hotTerms) != 12 {
		t.Fatalf("len(hotTerms)=%d want 12", len(r.hotTerms))
	}

	// Top 12 hot terms (indices 3..14, DF 70..180) must resolve with 0 ReadAt calls.
	cra.reads.Store(0)
	topHot := hotTerms[3:]
	for i, term := range topHot {
		info, ok, err := r.LookupTerm(term)
		if err != nil || !ok {
			t.Fatalf("LookupTerm(%q) = (%v, %v), want found", term, ok, err)
		}
		if info.DocFreq != hotDF[i+3] {
			t.Fatalf("LookupTerm(%q) DocFreq=%d want %d", term, info.DocFreq, hotDF[i+3])
		}
		cnt, err := r.Count(TextV3Term(term))
		if err != nil || cnt != uint64(hotDF[i+3]) {
			t.Fatalf("Count(%q) = (%d, %v) want %d", term, cnt, err, hotDF[i+3])
		}
	}
	infos, found, err := r.LookupTermsBatch(topHot)
	if err != nil {
		t.Fatalf("LookupTermsBatch(topHot): %v", err)
	}
	for i, term := range topHot {
		if !found[i] || infos[i].DocFreq != hotDF[i+3] {
			t.Fatalf("LookupTermsBatch[%d](%q) found=%v df=%d want true,%d", i, term, found[i], infos[i].DocFreq, hotDF[i+3])
		}
	}
	if got := cra.reads.Load(); got != 0 {
		t.Fatalf("expected 0 ReadAt calls for footer hot terms, got %d", got)
	}

	// Evicted hot terms (indices 0..2) and rare terms must still resolve accurately via lexicon.
	for i := 0; i < 3; i++ {
		cra.reads.Store(0)
		info, ok, err := r.LookupTerm(hotTerms[i])
		if err != nil || !ok || info.DocFreq != hotDF[i] {
			t.Fatalf("evicted hot term %q: ok=%v df=%d err=%v want true,%d,nil", hotTerms[i], ok, info.DocFreq, err, hotDF[i])
		}
		if cra.reads.Load() == 0 {
			t.Fatalf("expected lexicon ReadAt for evicted term %q", hotTerms[i])
		}
	}

	rareTerm := "rare_lexicon_padding_term_0123_45"
	cra.reads.Store(0)
	rareInfo, ok, err := r.LookupTerm(rareTerm)
	if err != nil || !ok || rareInfo.DocFreq != 1 {
		t.Fatalf("rare term %q: ok=%v df=%d err=%v want true,1,nil", rareTerm, ok, rareInfo.DocFreq, err)
	}
	if cra.reads.Load() == 0 {
		t.Fatalf("expected lexicon ReadAt for rare term %q", rareTerm)
	}

	// Mixed LookupTermsBatch (hot + rare + missing).
	mixInfos, mixFound, err := r.LookupTermsBatch([]string{topHot[0], rareTerm, "no_such_term_xyz", topHot[5]})
	if err != nil {
		t.Fatalf("LookupTermsBatch(mixed): %v", err)
	}
	if !mixFound[0] || mixInfos[0].DocFreq != hotDF[3] ||
		!mixFound[1] || mixInfos[1].DocFreq != 1 ||
		mixFound[2] ||
		!mixFound[3] || mixInfos[3].DocFreq != hotDF[8] {
		t.Fatalf("unexpected mixed LookupTermsBatch results: found=%v infos=%+v", mixFound, mixInfos)
	}

	// Threshold above max DocFreq: no hot terms embedded, opens and reads cleanly.
	wNone := NewTextV3Writer(TextV3WriterOptions{FooterMinDocFreq: 999999})
	if err := wNone.AddDocument(0, "alpha beta"); err != nil {
		t.Fatalf("AddDocument: %v", err)
	}
	noneData := buildTextV3Bytes(t, wNone)
	rNone, err := OpenTextV3Reader(bytes.NewReader(noneData), int64(len(noneData)))
	if err != nil {
		t.Fatalf("OpenTextV3Reader(none): %v", err)
	}
	if (rNone.flags & textV3FlagFooterHotTerms) != 0 {
		t.Fatalf("expected textV3FlagFooterHotTerms clear when no term meets threshold")
	}
}

type regionCountingReaderAt struct {
	data     []byte
	posStart uint64
	posEnd   uint64
	posReads atomic.Int64
	allReads atomic.Int64
}

func (c *regionCountingReaderAt) ReadAt(p []byte, off int64) (int, error) {
	c.allReads.Add(1)
	uoff := uint64(off)
	uend := uoff + uint64(len(p))
	if c.posEnd > c.posStart && uoff < c.posEnd && uend > c.posStart {
		c.posReads.Add(1)
	}
	if off < 0 || off > int64(len(c.data)) {
		return 0, io.EOF
	}
	n := copy(p, c.data[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func TestTextV3PosBlockSkipAndPostingsFirstPhrase(t *testing.T) {
	for _, zstdPos := range []bool{false, true} {
		t.Run(fmt.Sprintf("zstd=%v", zstdPos), func(t *testing.T) {
			w := NewTextV3Writer(TextV3WriterOptions{
				Analyzer:          TextAnalyzerSplitByNonAlpha,
				StorePositions:    true,
				CompressPositions: zstdPos,
			})

			const numDocs = 400 // 4 blocks (128, 128, 128, 16) with multiple 16-doc sub-blocks
			oracleA := make([][]uint32, numDocs)
			oracleB := make([][]uint32, numDocs)
			var wantExact, wantSlop2 uint64

			for d := 0; d < numDocs; d++ {
				var toks []TextToken
				// Varied multi-tf positions for hot_a and hot_b.
				base := d % 7
				aPos := []uint32{uint32(base), uint32(base + 5), uint32(base + 12 + (d % 3))}
				var bPos []uint32
				switch d % 5 {
				case 0:
					// Exact phrase: hot_a at base, hot_b at base+1
					bPos = []uint32{uint32(base + 1), uint32(base + 20)}
					wantExact++
					wantSlop2++
				case 1:
					// Slop 2 phrase: hot_a at base+5, hot_b at base+8 (gap = 2)
					bPos = []uint32{uint32(base + 8)}
					wantSlop2++
				default:
					// Non-matching positions
					bPos = []uint32{uint32(base + 30), uint32(base + 40)}
				}
				oracleA[d] = aPos
				oracleB[d] = bPos
				for _, p := range aPos {
					toks = append(toks, TextToken{Term: "hot_a", Position: int(p)})
				}
				for _, p := range bPos {
					toks = append(toks, TextToken{Term: "hot_b", Position: int(p)})
				}
				// Disjoint terms for 0-candidate postings-first phrase test.
				if d%2 == 0 {
					toks = append(toks, TextToken{Term: "disjoint_even", Position: 100})
				} else {
					toks = append(toks, TextToken{Term: "disjoint_odd", Position: 101})
				}
				if err := w.AddTokens(uint32(d), toks); err != nil {
					t.Fatalf("AddTokens(%d): %v", d, err)
				}
			}

			data := buildTextV3Bytes(t, w)
			rc := &regionCountingReaderAt{data: data}
			r, err := OpenTextV3Reader(rc, int64(len(data)))
			if err != nil {
				t.Fatalf("OpenTextV3Reader: %v", err)
			}
			if (r.flags & textV3FlagPosBlockSkip) == 0 {
				t.Fatalf("expected textV3FlagPosBlockSkip flag set when StorePositions=true")
			}
			rc.posStart = r.positionsOff
			rc.posEnd = r.positionsOff + r.positionsLen

			// 1. Empty-intersection phrase must issue 0 position ReadAt calls on both
			// direct and lazy-iterator paths.
			rc.posReads.Store(0)
			cnt, err := r.Count(TextV3Phrase([]string{"disjoint_even", "disjoint_odd"}, 0))
			if err != nil || cnt != 0 {
				t.Fatalf("Count(disjoint phrase) = (%d, %v) want 0, nil", cnt, err)
			}
			if got := rc.posReads.Load(); got != 0 {
				t.Fatalf("expected 0 position ReadAt calls for empty-intersection direct phrase, got %d", got)
			}

			rc.posReads.Store(0)
			cnt, err = r.CountWithOptions(TextV3Phrase([]string{"disjoint_even", "disjoint_odd"}, 2), TextV3ExecOptions{MinDoc: 1})
			if err != nil || cnt != 0 {
				t.Fatalf("CountWithOptions(disjoint phrase) = (%d, %v) want 0, nil", cnt, err)
			}
			if got := rc.posReads.Load(); got != 0 {
				t.Fatalf("expected 0 position ReadAt calls for empty-intersection lazy phrase iter, got %d", got)
			}

			rc.posReads.Store(0)
			cnt, err = r.Count(TextV3And(TextV3Term("hot_a"), TextV3Phrase([]string{"disjoint_even", "disjoint_odd"}, 0)))
			if err != nil || cnt != 0 {
				t.Fatalf("Count(AND disjoint phrase) = (%d, %v) want 0, nil", cnt, err)
			}
			if got := rc.posReads.Load(); got != 0 {
				t.Fatalf("expected 0 position ReadAt calls for AND(term, empty phrase), got %d", got)
			}

			// 2. Multi-block and sub-block SeekDoc parity with brute-force oracle.
			infoA, ok, err := r.LookupTerm("hot_a")
			if err != nil || !ok {
				t.Fatalf("LookupTerm(hot_a): ok=%v err=%v", ok, err)
			}
			posIt, err := r.ReadPositions(infoA)
			if err != nil {
				t.Fatalf("ReadPositions(hot_a): %v", err)
			}
			probeOrder := []int{
				0, 15, 16, 17, 31, 32, 47, 48, 63, 64, 111, 112, 127,
				128, 129, 143, 144, 255, 256, 383, 384, 399,
				// Backward & intra-sub-block jumps
				399, 384, 200, 199, 127, 17, 16, 15, 1, 0,
				// Sequential across sub-block boundary
				14, 15, 16, 17, 31, 32, 33,
			}
			for _, docIdx := range probeOrder {
				got, err := posIt.SeekDoc(docIdx)
				if err != nil {
					t.Fatalf("SeekDoc(%d): %v", docIdx, err)
				}
				if !slices.Equal(got, oracleA[docIdx]) {
					t.Fatalf("SeekDoc(%d)=%v want %v", docIdx, got, oracleA[docIdx])
				}
			}
			// Full sequential scan parity.
			posIt.Reset()
			for d := 0; d < numDocs; d++ {
				got, ok := posIt.NextPositions()
				if !ok {
					t.Fatalf("NextPositions(%d) stopped early: err=%v", d, posIt.Err())
				}
				if !slices.Equal(got, oracleA[d]) {
					t.Fatalf("NextPositions(%d)=%v want %v", d, got, oracleA[d])
				}
			}

			// 3. Phrase query parity (slop=0 and slop=2) and streaming early-stop
			// verification (CollectLimit(limit=1) stops on doc 0 without scanning
			// later posting blocks).
			gotExact, err := r.Count(TextV3Phrase([]string{"hot_a", "hot_b"}, 0))
			if err != nil || gotExact != wantExact {
				t.Fatalf("Count(exact phrase)=%d err=%v want %d", gotExact, err, wantExact)
			}
			gotSlop2, err := r.Count(TextV3Phrase([]string{"hot_a", "hot_b"}, 2))
			if err != nil || gotSlop2 != wantSlop2 {
				t.Fatalf("Count(slop2 phrase)=%d err=%v want %d", gotSlop2, err, wantSlop2)
			}
			lim1, err := r.CollectLimit(TextV3Phrase([]string{"hot_a", "hot_b"}, 0), TextV3ExecOptions{}, 1)
			if err != nil || !slices.Equal(lim1, []uint32{0}) {
				t.Fatalf("CollectLimit(phrase, 1)=%v err=%v want [0]", lim1, err)
			}
			// Verify directly via textV3PhraseIter that stopping after doc 0 leaves
			// posting iterators on block 0 (docIndex == 0), proving no full-list
			// buffering or scan occurred.
			infoB, ok, err := r.LookupTerm("hot_b")
			if err != nil || !ok {
				t.Fatalf("LookupTerm(hot_b): ok=%v err=%v", ok, err)
			}
			pits, err := r.ReadPostingsBatch([]TextV3TermInfo{infoA, infoB})
			if err != nil {
				t.Fatalf("ReadPostingsBatch: %v", err)
			}
			lazyIt := newTextV3LazyPhraseIter(r, []TextV3TermInfo{infoA, infoB}, pits, 0)
			firstDoc, ok := lazyIt.Next()
			if !ok || firstDoc != 0 || lazyIt.Err() != nil {
				t.Fatalf("lazyIt.Next()=(%d, %v, %v) want (0, true, nil)", firstDoc, ok, lazyIt.Err())
			}
			if pits[0].DocIndex() != 0 || pits[1].DocIndex() != 0 {
				t.Fatalf("early-stop scanned past doc 0: docIndices=(%d, %d)", pits[0].DocIndex(), pits[1].DocIndex())
			}
		})
	}

	// 4. Fail-closed: textV3FlagPosBlockSkip without textV3FlagHasPositions must fail.
	wNoPos := NewTextV3Writer(TextV3WriterOptions{StorePositions: false})
	if err := wNoPos.AddDocument(0, "alpha beta"); err != nil {
		t.Fatalf("AddDocument: %v", err)
	}
	noPosBytes := buildTextV3Bytes(t, wNoPos)
	footerOff := binary.LittleEndian.Uint64(noPosBytes[len(noPosBytes)-textV3TrailerSize:])
	footerLen := uint64(binary.LittleEndian.Uint32(noPosBytes[len(noPosBytes)-textV3TrailerSize+8:]))
	binary.LittleEndian.PutUint32(noPosBytes[8:12], textV3FlagPosBlockSkip)
	binary.LittleEndian.PutUint32(noPosBytes[footerOff+4:footerOff+8], textV3FlagPosBlockSkip)
	newFooterCRC := crc.ChecksumCastagnoli(noPosBytes[footerOff : footerOff+footerLen])
	binary.LittleEndian.PutUint32(noPosBytes[len(noPosBytes)-textV3TrailerSize+12:], newFooterCRC)
	var crcIn [20]byte
	copy(crcIn[0:16], noPosBytes[len(noPosBytes)-textV3TrailerSize:len(noPosBytes)-textV3TrailerSize+16])
	copy(crcIn[16:20], noPosBytes[len(noPosBytes)-4:])
	binary.LittleEndian.PutUint32(noPosBytes[len(noPosBytes)-textV3TrailerSize+16:], crc.ChecksumCastagnoli(crcIn[:]))
	if _, err := OpenTextV3Reader(bytes.NewReader(noPosBytes), int64(len(noPosBytes))); !errors.Is(err, ErrTextV3Corrupt) {
		t.Fatalf("expected ErrTextV3Corrupt for posBlockSkip without hasPositions, got %v", err)
	}
}

func TestTextV3ParallelScanLexiconAll(t *testing.T) {
	w := NewTextV3Writer(TextV3WriterOptions{
		Analyzer:        TextAnalyzerSplitByNonAlpha,
		StorePositions:  false,
		CompressLexicon: false,
	})

	const numTerms = 12000
	wantTerms := make([]string, numTerms)
	toks := make([]TextToken, numTerms)
	for i := 0; i < numTerms; i++ {
		term := fmt.Sprintf("lex_parallel_scan_term_%06d", i)
		wantTerms[i] = term
		toks[i] = TextToken{Term: term, Position: i}
	}
	if err := w.AddTokens(0, toks); err != nil {
		t.Fatalf("AddTokens: %v", err)
	}
	data := buildTextV3Bytes(t, w)

	dra := &delayedReaderAt{ra: bytes.NewReader(data), delay: 2 * time.Millisecond}
	r, err := OpenTextV3Reader(dra, int64(len(data)))
	if err != nil {
		t.Fatalf("OpenTextV3Reader: %v", err)
	}
	if r.cachedLexicon != nil {
		t.Fatalf("expected cachedLexicon == nil (lexiconLen=%d)", r.lexiconLen)
	}

	// 1. Force multi-chunk parallel scan via 32 KiB chunk limit (~8+ chunks) and
	// verify concurrent prefetching + exact ascending order.
	dra.reads.Store(0)
	dra.maxInFlight.Store(0)
	var gotTerms []string
	err = r.scanLexiconBlockRange(0, len(r.lexBlocks), 32<<10, func(b int, blockBytes []byte) (bool, error) {
		return true, r.decodeLexiconBlock(blockBytes, r.lexBlocks[b].termCount, func(info TextV3TermInfo) (bool, error) {
			gotTerms = append(gotTerms, info.Term)
			return true, nil
		})
	})
	if err != nil {
		t.Fatalf("scanLexiconBlockRange: %v", err)
	}
	if !slices.Equal(gotTerms, wantTerms) {
		t.Fatalf("scanLexiconBlockRange got %d terms, want %d (exact ascending order mismatch)", len(gotTerms), len(wantTerms))
	}
	if dra.maxInFlight.Load() < 2 {
		t.Fatalf("expected concurrent chunk prefetching (maxInFlight >= 2), got %d (reads=%d)", dra.maxInFlight.Load(), dra.reads.Load())
	}

	// 2. Early-stop cancellation must stop cleanly with exact prefix of terms.
	var stoppedTerms []string
	const stopAfter = 500
	err = r.scanLexiconBlockRange(0, len(r.lexBlocks), 32<<10, func(b int, blockBytes []byte) (bool, error) {
		stop := false
		decErr := r.decodeLexiconBlock(blockBytes, r.lexBlocks[b].termCount, func(info TextV3TermInfo) (bool, error) {
			stoppedTerms = append(stoppedTerms, info.Term)
			if len(stoppedTerms) >= stopAfter {
				stop = true
				return false, nil
			}
			return true, nil
		})
		return !stop, decErr
	})
	if err != nil {
		t.Fatalf("scanLexiconBlockRange(early stop): %v", err)
	}
	if !slices.Equal(stoppedTerms, wantTerms[:stopAfter]) {
		t.Fatalf("early stop got %d terms, want exact first %d terms", len(stoppedTerms), stopAfter)
	}

	// 3. Concurrent ScanLexiconAll callers under -race.
	rFast, err := OpenTextV3Reader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatalf("OpenTextV3Reader(fast): %v", err)
	}
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var count int
			if err := rFast.ScanLexiconAll(func(TextV3TermInfo) (bool, error) {
				count++
				return true, nil
			}); err != nil {
				t.Errorf("ScanLexiconAll: %v", err)
				return
			}
			if count != numTerms {
				t.Errorf("ScanLexiconAll count=%d want %d", count, numTerms)
			}
		}()
	}
	wg.Wait()
}

func pqopt3BuildTextV3ViaOracle(t *testing.T, opts TextV3WriterOptions, docs []string) []byte {
	t.Helper()
	w := NewTextV3Writer(opts)
	for i, doc := range docs {
		var toks []TextToken
		err := AnalyzeTextToSinkWithOptions(opts.Analyzer, opts.AnalyzerOptions, doc, TextTokenSinkFunc(func(tok TextToken) error {
			toks = append(toks, tok)
			return nil
		}))
		if err != nil {
			t.Fatalf("oracle AnalyzeTextToSinkWithOptions(%d): %v", i, err)
		}
		if err := w.AddTokens(uint32(i), toks); err != nil {
			t.Fatalf("oracle AddTokens(%d): %v", i, err)
		}
	}
	return buildTextV3Bytes(t, w)
}

func TestTextV3Writer_SplitByNonAlphaWireParity(t *testing.T) {
	baseDocs := []string{
		"",
		"   !!! ___ --- /// ",
		"GET /api/v1/Orders?id=42 HTTP_500 status=200 latency_ms=17",
		"ÜBER_Straße 東京2026 café Αθήνα-2026 İSTANBUL ȺBC",
		"repeat alpha beta repeat gamma repeat delta alpha repeat",
		"short_ok superlongoversizedtoken1234567890 after_gap",
		"αβγδεζηθικλμνξοπρστυφχψω next_after_unicode_oversized",
		"bad\xff\xfeutf8_boundary_ok",
		"12345678 exact8ch ninechars ok",
	}
	// Add enough distinct terms to span multiple 64 KiB termArena chunks so we verify
	// chunk growth never invalidates previously interned string headers.
	docs := make([]string, 0, len(baseDocs)+600)
	docs = append(docs, baseDocs...)
	for i := 0; i < 600; i++ {
		docs = append(docs, fmt.Sprintf("Doc-%04d arena_term_%05d_alpha arena_term_%05d_beta café_%04d 東京%04d", i, i*2, i*2+1, i, i))
	}

	cases := []struct {
		name string
		opts TextV3WriterOptions
	}{
		{
			name: "no_positions",
			opts: TextV3WriterOptions{
				Analyzer:       TextAnalyzerSplitByNonAlpha,
				StorePositions: false,
			},
		},
		{
			name: "with_positions_raw",
			opts: TextV3WriterOptions{
				Analyzer:       TextAnalyzerSplitByNonAlpha,
				StorePositions: true,
			},
		},
		{
			name: "bitpack256_lexfilter_minlz",
			opts: TextV3WriterOptions{
				Analyzer:                    TextAnalyzerSplitByNonAlpha,
				StorePositions:              true,
				CompressPositionsBitPack256: true,
				BuildLexiconBlockFilter:     true,
				CompressLexiconMinLZ:        true,
				FooterMinDocFreq:            5,
			},
		},
		{
			name: "max_token_bytes_8",
			opts: TextV3WriterOptions{
				Analyzer:        TextAnalyzerSplitByNonAlpha,
				AnalyzerOptions: &TextAnalyzerOptions{MaxTokenBytes: 8},
				StorePositions:  true,
			},
		},
		{
			name: "max_token_bytes_1",
			opts: TextV3WriterOptions{
				Analyzer:        TextAnalyzerSplitByNonAlpha,
				AnalyzerOptions: &TextAnalyzerOptions{MaxTokenBytes: 1},
				StorePositions:  true,
			},
		},
		{
			name: "with_stopwords",
			opts: TextV3WriterOptions{
				Analyzer:        TextAnalyzerSplitByNonAlpha,
				AnalyzerOptions: &TextAnalyzerOptions{StopWords: []string{"alpha", "repeat"}},
				StorePositions:  true,
			},
		},
		{
			name: "with_english_stemmer",
			opts: TextV3WriterOptions{
				Analyzer:        TextAnalyzerSplitByNonAlpha,
				AnalyzerOptions: &TextAnalyzerOptions{Stemmer: TextStemmerEnglish},
				StorePositions:  true,
			},
		},
		{
			name: "simple_analyzer",
			opts: TextV3WriterOptions{
				Analyzer:       TextAnalyzerSimple,
				StorePositions: true,
			},
		},
		{
			name: "code_analyzer",
			opts: TextV3WriterOptions{
				Analyzer:       TextAnalyzerCode,
				StorePositions: true,
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w := NewTextV3Writer(tc.opts)
			for i, doc := range docs {
				if err := w.AddDocument(uint32(i), doc); err != nil {
					t.Fatalf("AddDocument(%d): %v", i, err)
				}
			}
			got := buildTextV3Bytes(t, w)
			want := pqopt3BuildTextV3ViaOracle(t, tc.opts, docs)
			if !bytes.Equal(got, want) {
				t.Fatalf("T3IX wire bytes differ from oracle (got %d B, want %d B)", len(got), len(want))
			}
			// Verify repeated WriteTo is also bit-identical.
			got2 := buildTextV3Bytes(t, w)
			if !bytes.Equal(got, got2) {
				t.Fatalf("repeated WriteTo produced different bytes")
			}
			// Verify reader decodes cleanly.
			r, err := OpenTextV3Reader(bytes.NewReader(got), int64(len(got)))
			if err != nil {
				t.Fatalf("OpenTextV3Reader: %v", err)
			}
			if r.DocCount() != uint32(len(docs)) {
				t.Fatalf("DocCount=%d want %d", r.DocCount(), len(docs))
			}
		})
	}

	// Verify invalid AnalyzerOptions fail without mutating writer state.
	wBad := NewTextV3Writer(TextV3WriterOptions{
		Analyzer:        TextAnalyzerSplitByNonAlpha,
		AnalyzerOptions: &TextAnalyzerOptions{MaxTokenBytes: -1},
		StorePositions:  true,
	})
	if err := wBad.AddDocument(0, "hello"); err == nil {
		t.Fatal("expected error for negative MaxTokenBytes")
	}

	// Verify mid-batch invalid position in AddTokens rolls back atomically (no phantom terms).
	wAtom := NewTextV3Writer(TextV3WriterOptions{
		Analyzer:       TextAnalyzerSplitByNonAlpha,
		StorePositions: true,
	})
	if err := wAtom.AddTokens(0, []TextToken{
		{Term: "phantom_term", Position: 0},
		{Term: "bad_pos", Position: -1},
	}); err == nil {
		t.Fatal("expected error for negative token position")
	}
	if err := wAtom.AddDocument(0, "real_term"); err != nil {
		t.Fatalf("AddDocument(0) after failed AddTokens: %v", err)
	}
	atomBytes := buildTextV3Bytes(t, wAtom)
	rAtom, err := OpenTextV3Reader(bytes.NewReader(atomBytes), int64(len(atomBytes)))
	if err != nil {
		t.Fatalf("OpenTextV3Reader(atom): %v", err)
	}
	if _, ok, err := rAtom.LookupTerm("phantom_term"); err != nil || ok {
		t.Fatalf("phantom_term leaked after failed AddTokens: ok=%v err=%v", ok, err)
	}
	if info, ok, err := rAtom.LookupTerm("real"); err != nil || !ok || info.DocFreq != 1 {
		t.Fatalf("LookupTerm(real): info=%+v ok=%v err=%v", info, ok, err)
	}
}

func BenchmarkTextV3Writer_AddDocument(b *testing.B) {
	const numDocs = 10000
	docs := make([]string, numDocs)
	services := []string{"api-gateway", "auth-service", "checkout", "inventory", "payments", "search"}
	for i := 0; i < numDocs; i++ {
		docs[i] = fmt.Sprintf(
			"GET /api/v1/orders/%d status=%d latency_ms=%d upstream=%s trace=abcd%04x msg=request_completed_ok user=café_%d",
			i%512, 200+(i%5)*100, i%250, services[i%len(services)], i%256, i%128,
		)
	}

	b.Run("AddDocumentOnly", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			w := NewTextV3Writer(TextV3WriterOptions{
				Analyzer:                    TextAnalyzerSplitByNonAlpha,
				StorePositions:              true,
				CompressPositionsBitPack256: true,
				BuildLexiconBlockFilter:     true,
			})
			for d := 0; d < numDocs; d++ {
				if err := w.AddDocument(uint32(d), docs[d]); err != nil {
					b.Fatal(err)
				}
			}
		}
		b.StopTimer()
		if elapsed := b.Elapsed().Seconds(); elapsed > 0 {
			b.ReportMetric(float64(numDocs*b.N)/elapsed, "docs/s")
		}
	})

	b.Run("AddDocumentAndWriteTo", func(b *testing.B) {
		var buf bytes.Buffer
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			w := NewTextV3Writer(TextV3WriterOptions{
				Analyzer:                    TextAnalyzerSplitByNonAlpha,
				StorePositions:              true,
				CompressPositionsBitPack256: true,
				BuildLexiconBlockFilter:     true,
			})
			for d := 0; d < numDocs; d++ {
				if err := w.AddDocument(uint32(d), docs[d]); err != nil {
					b.Fatal(err)
				}
			}
			buf.Reset()
			if _, err := w.WriteTo(&buf); err != nil {
				b.Fatal(err)
			}
		}
		b.StopTimer()
		if elapsed := b.Elapsed().Seconds(); elapsed > 0 {
			b.ReportMetric(float64(numDocs*b.N)/elapsed, "docs/s")
		}
	})
}
