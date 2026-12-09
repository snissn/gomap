package collections

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"slices"
	"sync/atomic"
	"testing"
)

type textV3Perf7RangeTrackingReaderAt struct {
	ra       io.ReaderAt
	reads    atomic.Int64
	posReads atomic.Int64
	posStart int64
	posEnd   int64
	lexReads atomic.Int64
	lexStart int64
	lexEnd   int64
}

func (c *textV3Perf7RangeTrackingReaderAt) ReadAt(p []byte, off int64) (int, error) {
	c.reads.Add(1)
	end := off + int64(len(p))
	if c.posEnd > c.posStart && off < c.posEnd && end > c.posStart {
		c.posReads.Add(1)
	}
	if c.lexEnd > c.lexStart && off < c.lexEnd && end > c.lexStart {
		c.lexReads.Add(1)
	}
	return c.ra.ReadAt(p, off)
}

func (c *textV3Perf7RangeTrackingReaderAt) reset() {
	c.reads.Store(0)
	c.posReads.Store(0)
	c.lexReads.Store(0)
}

func TestTextV3Perf7_ReadUvarint32AndSeekDocParity(t *testing.T) {
	// 1. Direct unit tests for readUvarint32 across 1-byte .. 5-byte varints & error cases.
	vals := []uint32{
		0, 1, 2, 63, 127,
		128, 129, 255, 1000, 16383,
		16384, 16385, 65535, 100000, (1 << 21) - 1,
		1 << 21, (1 << 28) - 1, 1 << 28, math.MaxUint32 - 1, math.MaxUint32,
	}
	var encoded []byte
	for _, want := range vals {
		encoded = binary.AppendUvarint(encoded, uint64(want))
	}
	off := 0
	for i, want := range vals {
		got, nextOff := readUvarint32(encoded, off)
		if nextOff < 0 || got != want {
			t.Fatalf("readUvarint32[%d] got=(%d, %d) want=(%d, >0)", i, got, nextOff, want)
		}
		off = nextOff
	}
	if off != len(encoded) {
		t.Fatalf("readUvarint32 consumed %d bytes, want %d", off, len(encoded))
	}

	// Error cases: empty, negative off, truncated multi-byte, uint32 overflow.
	if _, n := readUvarint32(nil, 0); n >= 0 {
		t.Fatalf("expected error on nil slice")
	}
	if _, n := readUvarint32(encoded, -1); n >= 0 {
		t.Fatalf("expected error on negative offset")
	}
	if _, n := readUvarint32([]byte{0x80}, 0); n >= 0 {
		t.Fatalf("expected error on truncated varint")
	}
	overflowBuf := binary.AppendUvarint(nil, uint64(math.MaxUint32)+1)
	if _, n := readUvarint32(overflowBuf, 0); n >= 0 {
		t.Fatalf("expected error on uint32 overflow")
	}

	// 2. decodeTextV3DocBlock uvarint mode with 1-byte and multi-byte docID deltas.
	docIDs := []uint32{5, 6, 10, 200, 201, 20000, 20005, 500000, 500001}
	uvarPayload := []byte{textV3BlockModeUvarint}
	for i, d := range docIDs {
		if i == 0 {
			uvarPayload = binary.AppendUvarint(uvarPayload, uint64(d))
		} else {
			uvarPayload = binary.AppendUvarint(uvarPayload, uint64(d-docIDs[i-1]-1))
		}
	}
	var decoded [textV3BlockSize]uint32
	if err := decodeTextV3DocBlock(uvarPayload, len(docIDs), 0, true, &decoded); err != nil {
		t.Fatalf("decodeTextV3DocBlock: %v", err)
	}
	if !slices.Equal(decoded[:len(docIDs)], docIDs) {
		t.Fatalf("decodeTextV3DocBlock got %v want %v", decoded[:len(docIDs)], docIDs)
	}

	// 3. TextV3PositionIter.SeekDoc sequential, repeated, skip, and backward seeks
	// with multi-byte position deltas (>= 128, >= 16384) across block & sub-block boundaries.
	const numDocs = 300 // spans >2 blocks of 128 docs and many 16-doc sub-blocks
	wantPos := make([][]uint32, numDocs)
	for _, chunked := range []bool{false, true} {
		var buf bytes.Buffer
		w := NewTextV3Writer(TextV3WriterOptions{
			StorePositions:                true,
			CompressPositionsChunkedMinLZ: chunked,
		})
		for doc := 0; doc < numDocs; doc++ {
			var toks []TextToken
			var posList []uint32
			base := doc % 5
			p0 := base
			toks = append(toks, TextToken{Term: "target", Position: p0})
			posList = append(posList, uint32(p0))
			if doc%3 == 0 {
				p1 := p0 + 130 // 2-byte delta (>= 128)
				toks = append(toks, TextToken{Term: "target", Position: p1})
				posList = append(posList, uint32(p1))
			}
			if doc%7 == 0 {
				last := int(posList[len(posList)-1])
				p2 := last + 20000 // 3-byte delta (>= 16384)
				toks = append(toks, TextToken{Term: "target", Position: p2})
				posList = append(posList, uint32(p2))
			}
			if doc%11 == 0 {
				last := int(posList[len(posList)-1])
				p3 := last + 1 // 1-byte delta
				toks = append(toks, TextToken{Term: "target", Position: p3})
				posList = append(posList, uint32(p3))
			}
			wantPos[doc] = posList
			if err := w.AddTokens(uint32(doc), toks); err != nil {
				t.Fatalf("AddDocument(%d): %v", doc, err)
			}
		}
		if _, err := w.WriteTo(&buf); err != nil {
			t.Fatalf("WriteTo: %v", err)
		}
		raw := buf.Bytes()
		r, err := OpenTextV3Reader(bytes.NewReader(raw), int64(len(raw)))
		if err != nil {
			t.Fatalf("OpenTextV3Reader: %v", err)
		}
		info, ok, err := r.LookupTerm("target")
		if err != nil || !ok {
			t.Fatalf("LookupTerm(target): ok=%v err=%v", ok, err)
		}
		posIter, err := r.ReadPositions(info)
		if err != nil {
			t.Fatalf("ReadPositions: %v", err)
		}

		// Full sequential scan (exercises sequential shortcut on every intra-block doc).
		for doc := 0; doc < numDocs; doc++ {
			got, err := posIter.SeekDoc(doc)
			if err != nil {
				t.Fatalf("chunked=%v seq SeekDoc(%d): %v", chunked, doc, err)
			}
			if !slices.Equal(got, wantPos[doc]) {
				t.Fatalf("chunked=%v seq SeekDoc(%d) = %v want %v", chunked, doc, got, wantPos[doc])
			}
			// Re-seek same doc.
			got2, err := posIter.SeekDoc(doc)
			if err != nil || !slices.Equal(got2, wantPos[doc]) {
				t.Fatalf("chunked=%v same SeekDoc(%d) = %v,%v want %v", chunked, doc, got2, err, wantPos[doc])
			}
		}

		// Non-sequential forward skips + backward seeks + sequential after seek.
		probeOrder := []int{0, 15, 16, 17, 127, 128, 129, 255, 256, 299, 5, 6, 7, 140, 141, 200, 201, 0, 1}
		for _, doc := range probeOrder {
			got, err := posIter.SeekDoc(doc)
			if err != nil {
				t.Fatalf("chunked=%v probe SeekDoc(%d): %v", chunked, doc, err)
			}
			if !slices.Equal(got, wantPos[doc]) {
				t.Fatalf("chunked=%v probe SeekDoc(%d) = %v want %v", chunked, doc, got, wantPos[doc])
			}
		}

		// Reset + NextPositions parity.
		posIter.Reset()
		for doc := 0; doc < numDocs; doc++ {
			got, ok := posIter.NextPositions()
			if !ok {
				t.Fatalf("chunked=%v NextPositions(%d) returned ok=false err=%v", chunked, doc, posIter.Err())
			}
			if !slices.Equal(got, wantPos[doc]) {
				t.Fatalf("chunked=%v NextPositions(%d) = %v want %v", chunked, doc, got, wantPos[doc])
			}
		}
		if _, ok := posIter.NextPositions(); ok {
			t.Fatalf("chunked=%v expected NextPositions EOF", chunked)
		}
	}
}

func TestTextV3Perf7_PhraseAndOrPushdownParity(t *testing.T) {
	const numDocs = 2000
	var buf bytes.Buffer
	w := NewTextV3Writer(TextV3WriterOptions{
		StorePositions:                true,
		CompressLexiconMinLZ:          true,
		CompressPositionsChunkedMinLZ: true,
		FooterMinDocFreq:              16,
	})

	for doc := 0; doc < numDocs; doc++ {
		var words []string
		// Phrase "credit card" appears in ~20% of docs; reversed "card credit" in another ~20%.
		if doc%5 == 0 {
			words = append(words, "credit", "card")
		} else if doc%5 == 1 {
			words = append(words, "card", "x", "credit")
		}
		// 3-term phrase "payment gateway timeout" in ~10% of docs; non-adjacent in ~10%.
		if doc%10 == 0 {
			words = append(words, "payment", "gateway", "timeout")
		} else if doc%10 == 2 {
			words = append(words, "payment", "other", "gateway", "other", "timeout")
		}
		// Repeated-term phrase "echo echo".
		if doc%13 == 0 {
			words = append(words, "echo", "echo")
		} else if doc%13 == 1 {
			words = append(words, "echo", "gap", "echo")
		}
		// Sibling AND/OR terms.
		if doc%3 == 0 {
			words = append(words, "charge")
		}
		if doc%4 == 0 {
			words = append(words, "approved")
		}
		// "coverall" covers every doc that contains "credit" (for 0-position-read OR test).
		if doc%5 == 0 || doc%5 == 1 || doc%7 == 0 {
			words = append(words, "coverall")
		}
		// "disjoint" never co-occurs with "credit" (for 0-position-read AND test).
		if doc%5 == 3 {
			words = append(words, "disjoint")
		}
		if len(words) == 0 {
			words = []string{"filler"}
		}
		if err := w.AddTokens(uint32(doc), makeTextV3Perf6Tokens(words)); err != nil {
			t.Fatalf("AddDocument(%d): %v", doc, err)
		}
	}
	if _, err := w.WriteTo(&buf); err != nil {
		t.Fatalf("WriteTo: %v", err)
	}
	raw := buf.Bytes()
	tracker := &textV3Perf7RangeTrackingReaderAt{ra: bytes.NewReader(raw)}
	r, err := OpenTextV3Reader(tracker, int64(len(raw)))
	if err != nil {
		t.Fatalf("OpenTextV3Reader: %v", err)
	}
	tracker.posStart = int64(r.positionsOff)
	tracker.posEnd = int64(r.lexiconOff)

	// Build RLE and dense U8 grouping columns for GroupByCount* parity.
	const nA, nB = 5, 4
	flatA := make([]uint8, numDocs)
	flatB := make([]uint8, numDocs)
	var runsA, runsB []TextV3DocRun
	for doc := 0; doc < numDocs; {
		end := doc + 53
		if end > numDocs {
			end = numDocs
		}
		b := uint32((doc / 53) % nA)
		for d := doc; d < end; d++ {
			flatA[d] = uint8(b)
		}
		runsA = append(runsA, TextV3DocRun{EndDoc: uint32(end), Bucket: b})
		doc = end
	}
	for doc := 0; doc < numDocs; {
		end := doc + 71
		if end > numDocs {
			end = numDocs
		}
		b := uint32((doc / 71) % nB)
		for d := doc; d < end; d++ {
			flatB[d] = uint8(b)
		}
		runsB = append(runsB, TextV3DocRun{EndDoc: uint32(end), Bucket: b})
		doc = end
	}

	exprs := []struct {
		name string
		expr TextV3Expr
	}{
		{"and_phrase2_term", TextV3And(TextV3Phrase([]string{"credit", "card"}, 0), TextV3Term("charge"))},
		{"and_phrase2_2terms", TextV3And(TextV3Phrase([]string{"credit", "card"}, 0), TextV3Term("charge"), TextV3Term("approved"))},
		{"and_phrase3_term", TextV3And(TextV3Phrase([]string{"payment", "gateway", "timeout"}, 0), TextV3Term("charge"))},
		{"and_phrase3_slop2_term", TextV3And(TextV3Phrase([]string{"payment", "gateway", "timeout"}, 2), TextV3Term("approved"))},
		{"and_repeated_phrase_term", TextV3And(TextV3Phrase([]string{"echo", "echo"}, 0), TextV3Term("charge"))},
		{"and_phrase_same_term", TextV3And(TextV3Phrase([]string{"credit", "card"}, 0), TextV3Term("credit"))},
		{"and_phrase_empty_intersection", TextV3And(TextV3Phrase([]string{"credit", "card"}, 0), TextV3Term("disjoint"))},
		{"or_phrase2_term", TextV3Or(TextV3Phrase([]string{"credit", "card"}, 0), TextV3Term("charge"))},
		{"or_phrase2_2terms", TextV3Or(TextV3Phrase([]string{"credit", "card"}, 0), TextV3Term("charge"), TextV3Term("approved"))},
		{"or_phrase3_term", TextV3Or(TextV3Phrase([]string{"payment", "gateway", "timeout"}, 0), TextV3Term("approved"))},
		{"or_phrase_all_covered", TextV3Or(TextV3Phrase([]string{"credit", "card"}, 0), TextV3Term("coverall"))},
		{"or_repeated_phrase_term", TextV3Or(TextV3Phrase([]string{"echo", "echo"}, 0), TextV3Term("approved"))},
	}

	optCases := []struct {
		name string
		opts TextV3ExecOptions
	}{
		{"full", TextV3ExecOptions{}},
		{"range", TextV3ExecOptions{MinDoc: 137, MaxDoc: 1511}},
		{"filter", TextV3ExecOptions{MinDoc: 50, MaxDoc: 1800, Filter: func(d uint32) bool { return d%2 == 0 }}},
	}

	for _, ec := range exprs {
		for _, oc := range optCases {
			oracleDocs, err := collectTextV3Perf6Docs(r, ec.expr, oc.opts)
			if err != nil {
				t.Fatalf("%s/%s ForEach: %v", ec.name, oc.name, err)
			}
			gotCount, err := r.CountWithOptions(ec.expr, oc.opts)
			if err != nil {
				t.Fatalf("%s/%s CountWithOptions: %v", ec.name, oc.name, err)
			}
			if gotCount != uint64(len(oracleDocs)) {
				t.Fatalf("%s/%s CountWithOptions=%d want %d", ec.name, oc.name, gotCount, len(oracleDocs))
			}

			// Verify GroupByCountRLE, GroupByCountRLEPair, GroupByCountDenseU8, GroupByCountDenseU8Pair parity.
			wantA := make([]uint64, nA)
			wantPair := make([]uint64, nA*nB)
			for _, d := range oracleDocs {
				wantA[flatA[d]]++
				wantPair[int(flatA[d])*nB+int(flatB[d])]++
			}
			gotRLE, err := r.GroupByCountRLE(ec.expr, oc.opts, nA, runsA)
			if err != nil || !slices.Equal(gotRLE, wantA) {
				t.Fatalf("%s/%s GroupByCountRLE got=%v err=%v want=%v", ec.name, oc.name, gotRLE, err, wantA)
			}
			gotRLEPair, err := r.GroupByCountRLEPair(ec.expr, oc.opts, nA, nB, runsA, runsB)
			if err != nil || !slices.Equal(gotRLEPair, wantPair) {
				t.Fatalf("%s/%s GroupByCountRLEPair got=%v err=%v want=%v", ec.name, oc.name, gotRLEPair, err, wantPair)
			}
			gotU8, err := r.GroupByCountDenseU8(ec.expr, oc.opts, nA, flatA, 0)
			if err != nil || !slices.Equal(gotU8, wantA) {
				t.Fatalf("%s/%s GroupByCountDenseU8 got=%v err=%v want=%v", ec.name, oc.name, gotU8, err, wantA)
			}
			gotU8Pair, err := r.GroupByCountDenseU8Pair(ec.expr, oc.opts, nA, nB, flatA, 0, flatB, 0)
			if err != nil || !slices.Equal(gotU8Pair, wantPair) {
				t.Fatalf("%s/%s GroupByCountDenseU8Pair got=%v err=%v want=%v", ec.name, oc.name, gotU8Pair, err, wantPair)
			}
		}
	}

	// Assert 0 position ReadAt calls on empty AND intersection.
	tracker.reset()
	cnt, err := r.CountWithOptions(TextV3And(TextV3Phrase([]string{"credit", "card"}, 0), TextV3Term("disjoint")), TextV3ExecOptions{})
	if err != nil || cnt != 0 {
		t.Fatalf("empty AND intersection count=%d err=%v", cnt, err)
	}
	if posReads := tracker.posReads.Load(); posReads != 0 {
		t.Fatalf("empty AND intersection did %d position ReadAt calls, want 0", posReads)
	}

	// Assert 0 position ReadAt calls on all-covered OR(Phrase, Term).
	tracker.reset()
	cnt, err = r.CountWithOptions(TextV3Or(TextV3Phrase([]string{"credit", "card"}, 0), TextV3Term("coverall")), TextV3ExecOptions{})
	if err != nil {
		t.Fatalf("all-covered OR count err=%v", err)
	}
	if posReads := tracker.posReads.Load(); posReads != 0 {
		t.Fatalf("all-covered OR(Phrase, Term) did %d position ReadAt calls, want 0", posReads)
	}
}

func TestTextV3Perf7_DenseAndBitsetParity(t *testing.T) {
	// 300k docs, 4 dense terms with rarestDF = 33,334 (~11.1% < docCount/8,
	// >= 32768 and >= docCount/256), directly exercising the Perf7 dense-AND
	// pooled bitset threshold.
	const numDocs = 300000
	if !shouldUseDenseAndBitset(numDocs, 4, 33334) {
		t.Fatalf("expected shouldUseDenseAndBitset(300000, 4, 33334) == true")
	}
	if shouldUseDenseAndBitset(numDocs, 4, 10000) {
		t.Fatalf("expected shouldUseDenseAndBitset(300000, 4, 10000) == false (sparse < 32768)")
	}
	if shouldUseDenseAndBitset(numDocs, 2, 33334) {
		t.Fatalf("expected shouldUseDenseAndBitset(300000, 2, 33334) == false (only 2 terms < docCount/8)")
	}

	var buf bytes.Buffer
	w := NewTextV3Writer(TextV3WriterOptions{
		StorePositions: false,
	})
	tokBuf := make([]TextToken, 0, 5)
	for doc := 0; doc < numDocs; doc++ {
		tokBuf = tokBuf[:0]
		if doc%9 == 0 { // 33,334 docs (~11.1% < 12.5%, >= 32768)
			tokBuf = append(tokBuf, TextToken{Term: "d0", Position: len(tokBuf)})
		}
		if doc%5 == 0 { // 60,000 docs
			tokBuf = append(tokBuf, TextToken{Term: "d1", Position: len(tokBuf)})
		}
		if doc%4 == 0 { // 75,000 docs
			tokBuf = append(tokBuf, TextToken{Term: "d2", Position: len(tokBuf)})
		}
		if doc%3 == 0 { // 100,000 docs
			tokBuf = append(tokBuf, TextToken{Term: "d3", Position: len(tokBuf)})
		}
		if doc%100 == 0 { // 3,000 docs (sparse < 32768)
			tokBuf = append(tokBuf, TextToken{Term: "sparse0", Position: len(tokBuf)})
		}
		if err := w.AddTokens(uint32(doc), tokBuf); err != nil {
			t.Fatalf("AddDocument(%d): %v", doc, err)
		}
	}
	if _, err := w.WriteTo(&buf); err != nil {
		t.Fatalf("WriteTo: %v", err)
	}
	raw := buf.Bytes()
	r, err := OpenTextV3Reader(bytes.NewReader(raw), int64(len(raw)))
	if err != nil {
		t.Fatalf("OpenTextV3Reader: %v", err)
	}

	denseExpr := TextV3And(TextV3Term("d0"), TextV3Term("d1"), TextV3Term("d2"), TextV3Term("d3"))
	sparseExpr := TextV3And(TextV3Term("sparse0"), TextV3Term("d1"), TextV3Term("d2"), TextV3Term("d3"))

	ranges := []struct {
		name string
		opts TextV3ExecOptions
	}{
		{"full", TextV3ExecOptions{}},
		{"word_aligned", TextV3ExecOptions{MinDoc: 64, MaxDoc: 192000}},
		{"unaligned_mid", TextV3ExecOptions{MinDoc: 13, MaxDoc: 299987}},
		{"single_hit", TextV3ExecOptions{MinDoc: 180, MaxDoc: 181}},
		{"empty_subrange", TextV3ExecOptions{MinDoc: 1, MaxDoc: 179}},
		{"tail", TextV3ExecOptions{MinDoc: 299000}},
	}

	countMultiples := func(mod uint32, opts TextV3ExecOptions) uint64 {
		lo := opts.MinDoc
		hi := uint32(numDocs)
		if opts.hasUpperBound() && opts.MaxDoc < hi {
			hi = opts.MaxDoc
		}
		if lo >= hi {
			return 0
		}
		first := ((lo + mod - 1) / mod) * mod
		if first >= hi {
			return 0
		}
		return uint64((hi-1-first)/mod) + 1
	}

	for _, rc := range ranges {
		gotDense, err := r.CountWithOptions(denseExpr, rc.opts)
		if err != nil {
			t.Fatalf("dense %s: %v", rc.name, err)
		}
		wantDense := countMultiples(180, rc.opts)
		if gotDense != wantDense {
			t.Fatalf("dense %s got=%d want=%d", rc.name, gotDense, wantDense)
		}

		oracleDocs, err := collectTextV3Perf6Docs(r, denseExpr, rc.opts)
		if err != nil {
			t.Fatalf("dense ForEach %s: %v", rc.name, err)
		}
		if gotDense != uint64(len(oracleDocs)) {
			t.Fatalf("dense %s CountWithOptions=%d != ForEach=%d", rc.name, gotDense, len(oracleDocs))
		}

		gotSparse, err := r.CountWithOptions(sparseExpr, rc.opts)
		if err != nil {
			t.Fatalf("sparse %s: %v", rc.name, err)
		}
		wantSparse := countMultiples(300, rc.opts)
		if gotSparse != wantSparse {
			t.Fatalf("sparse %s got=%d want=%d", rc.name, gotSparse, wantSparse)
		}
	}
}

func TestTextV3Perf7_LookupTermsBatchCoalesce(t *testing.T) {
	// Build a corpus with 2048 distinct terms (32 raw lexicon blocks of 64 terms each),
	// with FooterMinDocFreq high so no terms are cached in hotTerms.
	const numTerms = 2048
	var buf bytes.Buffer
	w := NewTextV3Writer(TextV3WriterOptions{
		StorePositions:   false,
		FooterMinDocFreq: 1 << 30,
	})
	for i := 0; i < numTerms; i++ {
		term := fmt.Sprintf("tok_%05d", i)
		if err := w.AddTokens(uint32(i), []TextToken{{Term: term, Position: 0}}); err != nil {
			t.Fatalf("AddDocument(%d): %v", i, err)
		}
	}
	if _, err := w.WriteTo(&buf); err != nil {
		t.Fatalf("WriteTo: %v", err)
	}
	raw := buf.Bytes()
	tracker := &textV3Perf7RangeTrackingReaderAt{ra: bytes.NewReader(raw)}
	r, err := OpenTextV3Reader(tracker, int64(len(raw)))
	if err != nil {
		t.Fatalf("OpenTextV3Reader: %v", err)
	}
	// Force uncached lexicon so LookupTermsBatch exercises ReadAt coalescing.
	r.cachedLexicon = nil
	tracker.lexStart = int64(r.lexiconOff)
	tracker.lexEnd = int64(len(raw))

	if len(r.lexBlocks) < 10 {
		t.Fatalf("expected >=10 lexicon blocks, got %d", len(r.lexBlocks))
	}

	// Pick 6 terms from 6 distinct non-footer lexicon blocks whose byte gaps are <= 64 KiB.
	queryTerms := []string{
		"tok_00010", // block 0
		"tok_00150", // block 2
		"tok_00300", // block 4
		"tok_00500", // block 7
		"tok_00700", // block 10
		"tok_00900", // block 14
		"tok_missing",
	}

	tracker.reset()
	batchInfos, batchFound, err := r.LookupTermsBatch(queryTerms)
	if err != nil {
		t.Fatalf("LookupTermsBatch: %v", err)
	}
	batchReads := tracker.lexReads.Load()

	// Compare parity with single LookupTerm calls.
	for i, term := range queryTerms {
		wantInfo, wantFound, err := r.LookupTerm(term)
		if err != nil {
			t.Fatalf("LookupTerm(%q): %v", term, err)
		}
		if batchFound[i] != wantFound || batchInfos[i] != wantInfo {
			t.Fatalf("LookupTermsBatch[%d](%q) = (%+v,%v) want (%+v,%v)", i, term, batchInfos[i], batchFound[i], wantInfo, wantFound)
		}
	}

	// All 6 distinct blocks are within 64 KiB gap of each other -> coalesced into 1 ReadAt!
	if batchReads != 1 {
		t.Fatalf("LookupTermsBatch across 6 nearby lexicon blocks did %d ReadAt calls, want 1", batchReads)
	}
}

func BenchmarkTextV3Perf7_DenseAnd4Terms(b *testing.B) {
	const numDocs = 300000
	var buf bytes.Buffer
	w := NewTextV3Writer(TextV3WriterOptions{StorePositions: false})
	tokBuf := make([]TextToken, 0, 4)
	for doc := 0; doc < numDocs; doc++ {
		tokBuf = tokBuf[:0]
		if doc%9 == 0 {
			tokBuf = append(tokBuf, TextToken{Term: "d0", Position: len(tokBuf)})
		}
		if doc%5 == 0 {
			tokBuf = append(tokBuf, TextToken{Term: "d1", Position: len(tokBuf)})
		}
		if doc%4 == 0 {
			tokBuf = append(tokBuf, TextToken{Term: "d2", Position: len(tokBuf)})
		}
		if doc%3 == 0 {
			tokBuf = append(tokBuf, TextToken{Term: "d3", Position: len(tokBuf)})
		}
		if err := w.AddTokens(uint32(doc), tokBuf); err != nil {
			b.Fatal(err)
		}
	}
	if _, err := w.WriteTo(&buf); err != nil {
		b.Fatal(err)
	}
	raw := buf.Bytes()
	r, err := OpenTextV3Reader(bytes.NewReader(raw), int64(len(raw)))
	if err != nil {
		b.Fatal(err)
	}
	expr := TextV3And(TextV3Term("d0"), TextV3Term("d1"), TextV3Term("d2"), TextV3Term("d3"))

	b.Run("PooledBitsetAnd", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			cnt, err := r.CountWithOptions(expr, TextV3ExecOptions{})
			if err != nil || cnt == 0 {
				b.Fatalf("cnt=%d err=%v", cnt, err)
			}
		}
	})

	b.Run("ScalarAdvanceForEach", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			var cnt uint64
			err := r.ForEach(expr, TextV3ExecOptions{}, func(uint32) bool {
				cnt++
				return true
			})
			if err != nil || cnt == 0 {
				b.Fatalf("cnt=%d err=%v", cnt, err)
			}
		}
	})
}

func BenchmarkTextV3Perf7_SeekDoc(b *testing.B) {
	const numDocs = 20000
	var buf bytes.Buffer
	w := NewTextV3Writer(TextV3WriterOptions{
		StorePositions:                true,
		CompressPositionsChunkedMinLZ: true,
	})
	for doc := 0; doc < numDocs; doc++ {
		toks := []TextToken{
			{Term: "t", Position: 2},
			{Term: "t", Position: 15},
			{Term: "t", Position: 42},
			{Term: "t", Position: 110},
		}
		if err := w.AddTokens(uint32(doc), toks); err != nil {
			b.Fatal(err)
		}
	}
	if _, err := w.WriteTo(&buf); err != nil {
		b.Fatal(err)
	}
	raw := buf.Bytes()
	r, err := OpenTextV3Reader(bytes.NewReader(raw), int64(len(raw)))
	if err != nil {
		b.Fatal(err)
	}
	info, ok, err := r.LookupTerm("t")
	if err != nil || !ok {
		b.Fatal(err)
	}
	posIter, err := r.ReadPositions(info)
	if err != nil {
		b.Fatal(err)
	}

	b.Run("Sequential", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			posIter.Reset()
			for doc := 0; doc < numDocs; doc++ {
				if _, err := posIter.SeekDoc(doc); err != nil {
					b.Fatal(err)
				}
			}
		}
	})

	b.Run("SkipBy3", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			posIter.Reset()
			for doc := 0; doc < numDocs; doc += 3 {
				if _, err := posIter.SeekDoc(doc); err != nil {
					b.Fatal(err)
				}
			}
		}
	})
}
