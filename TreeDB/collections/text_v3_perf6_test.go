package collections

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/snissn/gomap/TreeDB/internal/crc"
)

type textV3Perf6CountingReaderAt struct {
	ra    io.ReaderAt
	reads atomic.Int64
	bytes atomic.Int64
}

func (c *textV3Perf6CountingReaderAt) ReadAt(p []byte, off int64) (int, error) {
	c.reads.Add(1)
	n, err := c.ra.ReadAt(p, off)
	c.bytes.Add(int64(n))
	return n, err
}

func (c *textV3Perf6CountingReaderAt) reset() {
	c.reads.Store(0)
	c.bytes.Store(0)
}

func makeTextV3Perf6Tokens(words []string) []TextToken {
	out := make([]TextToken, len(words))
	for i, w := range words {
		out[i] = TextToken{Term: w, Position: i}
	}
	return out
}

func collectTextV3Perf6Docs(r *TextV3Reader, expr TextV3Expr, opts TextV3ExecOptions) ([]uint32, error) {
	var docs []uint32
	err := r.ForEach(expr, opts, func(docID uint32) bool {
		docs = append(docs, docID)
		return true
	})
	return docs, err
}

func TestTextV3GroupByCountRLEPairParity(t *testing.T) {
	const numDocs = 2500
	r, _ := buildTextV3Perf5Corpus(t, numDocs, TextV3WriterOptions{
		StorePositions:                true,
		CompressLexiconMinLZ:          true,
		CompressPositionsChunkedMinLZ: true,
		FooterMinDocFreq:              16,
	})

	// Build two RLE-clustered grouping columns with misaligned run boundaries,
	// including occasional out-of-range bucket IDs to verify safe skipping.
	const nA, nB = 5, 7
	bucketA := make([]uint32, numDocs)
	bucketB := make([]uint32, numDocs)
	var runsA, runsB []TextV3DocRun

	for doc := 0; doc < numDocs; {
		runLen := 37 + (doc*13)%97
		end := doc + runLen
		if end > numDocs {
			end = numDocs
		}
		b := uint32((doc / 41) % (nA + 1)) // includes nA (out-of-range)
		for d := doc; d < end; d++ {
			bucketA[d] = b
		}
		runsA = append(runsA, TextV3DocRun{EndDoc: uint32(end), Bucket: b})
		doc = end
	}
	for doc := 0; doc < numDocs; {
		runLen := 29 + (doc*17)%113
		end := doc + runLen
		if end > numDocs {
			end = numDocs
		}
		b := uint32((doc / 31) % (nB + 1)) // includes nB (out-of-range)
		for d := doc; d < end; d++ {
			bucketB[d] = b
		}
		runsB = append(runsB, TextV3DocRun{EndDoc: uint32(end), Bucket: b})
		doc = end
	}

	exprs := []struct {
		name string
		expr TextV3Expr
	}{
		{"MatchAll", TextV3MatchAll()},
		{"Term_common", TextV3Term("error")},
		{"Term_rare", TextV3Term("payment")},
		{"Term_missing", TextV3Term("nonexistent_token_xyz")},
		{"AND", TextV3And(TextV3Term("failed"), TextV3Term("order"))},
		{"OR", TextV3Or(TextV3Term("payment"), TextV3Term("timeout"))},
		{"AND_NOT", TextV3Not(TextV3Term("service"), TextV3Term("info"))},
		{"MinMatch", TextV3MinMatch(2, TextV3Term("error"), TextV3Term("failed"), TextV3Term("order"), TextV3Term("timeout"))},
		{"Phrase_exact", TextV3Phrase([]string{"failed", "to", "place", "order"}, 0)},
		{"Phrase_slop", TextV3Phrase([]string{"failed", "place", "order"}, 2)},
		{"Prefix", TextV3Prefix("pay")},
	}

	optCases := []struct {
		name string
		opts TextV3ExecOptions
	}{
		{"full", TextV3ExecOptions{}},
		{"range", TextV3ExecOptions{MinDoc: 130, MaxDoc: 1890}},
		{"filter", TextV3ExecOptions{Filter: func(docID uint32) bool { return docID%3 != 0 }}},
		{"range_and_filter", TextV3ExecOptions{MinDoc: 200, MaxDoc: 1400, Filter: func(docID uint32) bool { return docID%5 == 2 }}},
	}

	for _, ec := range exprs {
		for _, oc := range optCases {
			refMap, err := r.GroupByCount(ec.expr, oc.opts, func(docID uint32) (uint32, bool) {
				a := bucketA[docID]
				b := bucketB[docID]
				if a >= nA || b >= nB {
					return 0, false
				}
				return a*nB + b, true
			})
			if err != nil {
				t.Fatalf("%s/%s: GroupByCount err: %v", ec.name, oc.name, err)
			}
			got, err := r.GroupByCountRLEPair(ec.expr, oc.opts, nA, nB, runsA, runsB)
			if err != nil {
				t.Fatalf("%s/%s: GroupByCountRLEPair err: %v", ec.name, oc.name, err)
			}
			if len(got) != nA*nB {
				t.Fatalf("%s/%s: len=%d want %d", ec.name, oc.name, len(got), nA*nB)
			}
			for bucket, c := range got {
				want := refMap[uint32(bucket)]
				if c != want {
					t.Fatalf("%s/%s: bucket %d got=%d want=%d", ec.name, oc.name, bucket, c, want)
				}
			}
		}
	}

	// Verify heap-allocated bucket array (nA*nB > 256) and truncated runsA/runsB.
	shortRunsA := []TextV3DocRun{{EndDoc: 500, Bucket: 10}, {EndDoc: 1200, Bucket: 17}}
	shortRunsB := []TextV3DocRun{{EndDoc: 700, Bucket: 3}, {EndDoc: 1000, Bucket: 15}}
	gotHeap, err := r.GroupByCountRLEPair(TextV3Term("error"), TextV3ExecOptions{}, 20, 20, shortRunsA, shortRunsB)
	if err != nil {
		t.Fatalf("heap GroupByCountRLEPair err: %v", err)
	}
	refHeap, err := r.GroupByCount(TextV3Term("error"), TextV3ExecOptions{MaxDoc: 1000}, func(docID uint32) (uint32, bool) {
		var a, b uint32
		if docID < 500 {
			a = 10
		} else {
			a = 17
		}
		if docID < 700 {
			b = 3
		} else {
			b = 15
		}
		return a*20 + b, true
	})
	if err != nil {
		t.Fatalf("heap ref err: %v", err)
	}
	for k, c := range gotHeap {
		if c != refHeap[uint32(k)] {
			t.Fatalf("heap bucket %d got=%d want=%d", k, c, refHeap[uint32(k)])
		}
	}

	// Validation error cases.
	var nilReader *TextV3Reader
	if _, err := nilReader.GroupByCountRLEPair(TextV3MatchAll(), TextV3ExecOptions{}, 2, 2, runsA, runsB); !errors.Is(err, ErrTextV3Corrupt) {
		t.Fatalf("nil reader: got %v want ErrTextV3Corrupt", err)
	}
	if _, err := r.GroupByCountRLEPair(TextV3MatchAll(), TextV3ExecOptions{}, -1, 2, runsA, runsB); err == nil {
		t.Fatalf("negative nA should fail")
	}
	if _, err := r.GroupByCountRLEPair(TextV3MatchAll(), TextV3ExecOptions{}, 2, -1, runsA, runsB); err == nil {
		t.Fatalf("negative nB should fail")
	}
	if _, err := r.GroupByCountRLEPair(TextV3MatchAll(), TextV3ExecOptions{}, 2, 2, []TextV3DocRun{{EndDoc: 10, Bucket: 0}, {EndDoc: 10, Bucket: 1}}, runsB); err == nil {
		t.Fatalf("non-monotonic runsA should fail")
	}
	if _, err := r.GroupByCountRLEPair(TextV3MatchAll(), TextV3ExecOptions{}, 2, 2, runsA, []TextV3DocRun{{EndDoc: 10, Bucket: 0}, {EndDoc: 5, Bucket: 1}}); err == nil {
		t.Fatalf("non-monotonic runsB should fail")
	}
}

func TestTextV3ChunkedMinLZPositionsRoundTripAndSparseReads(t *testing.T) {
	// Build a corpus with:
	// - "small": df = 1500 (< 4096, 1 chunk)
	// - "edge4096": df = 4096 (exact 1 chunk boundary)
	// - "edge4097": df = 4097 (exact 2 chunk boundary)
	// - "huge": df = 16384 (4 chunks) with ~16 positions per doc so its compressed
	//   positions payload exceeds 256 KiB and exercises the 2-phase sparse Range ReadAt path!
	const numDocs = 16384
	w := NewTextV3Writer(TextV3WriterOptions{
		StorePositions:                true,
		CompressPositionsChunkedMinLZ: true,
		CompressLexiconMinLZ:          true,
		FooterMinDocFreq:              64,
	})
	wRaw := NewTextV3Writer(TextV3WriterOptions{
		StorePositions: true,
	})

	var hugeTokens [24]TextToken
	var rng uint64 = 0x9e3779b97f4a7c15
	for d := 0; d < numDocs; d++ {
		toks := hugeTokens[:0]
		// Give "huge" high-entropy pseudo-random position deltas so its compressed
		// chunked payload exceeds 256 KiB across 16384 docs and exercises the 2-phase
		// sparse Range ReadAt path.
		pos := 0
		for rep := 0; rep < 12; rep++ {
			rng = rng*6364136223846793005 + 1442695040888963407
			delta := 1 + int((rng>>32)&0x3fff)
			pos += delta
			toks = append(toks, TextToken{Term: "huge", Position: pos})
		}
		if d < 1500 {
			toks = append(toks, TextToken{Term: "small", Position: pos + 1})
		}
		if d < 4096 {
			toks = append(toks, TextToken{Term: "edge4096", Position: pos + 2})
		}
		if d < 4097 {
			toks = append(toks, TextToken{Term: "edge4097", Position: pos + 3})
		}
		if err := w.AddTokens(uint32(d), toks); err != nil {
			t.Fatalf("AddTokens chunked doc %d: %v", d, err)
		}
		if err := wRaw.AddTokens(uint32(d), toks); err != nil {
			t.Fatalf("AddTokens raw doc %d: %v", d, err)
		}
	}

	var bufChunked, bufRaw bytes.Buffer
	if _, err := w.WriteTo(&bufChunked); err != nil {
		t.Fatalf("WriteTo chunked: %v", err)
	}
	if _, err := wRaw.WriteTo(&bufRaw); err != nil {
		t.Fatalf("WriteTo raw: %v", err)
	}

	cra := &textV3Perf6CountingReaderAt{ra: bytes.NewReader(bufChunked.Bytes())}
	rChunked, err := OpenTextV3Reader(cra, int64(bufChunked.Len()))
	if err != nil {
		t.Fatalf("OpenTextV3Reader chunked: %v", err)
	}
	if !rChunked.hasChunkedMinLZPositions() {
		t.Fatalf("expected hasChunkedMinLZPositions() == true")
	}
	rRaw, err := OpenTextV3Reader(bytes.NewReader(bufRaw.Bytes()), int64(bufRaw.Len()))
	if err != nil {
		t.Fatalf("OpenTextV3Reader raw: %v", err)
	}

	// 1. Full ReadPositions parity for small, edge4096, edge4097, huge.
	for _, term := range []string{"small", "edge4096", "edge4097", "huge"} {
		infoC, ok, err := rChunked.LookupTerm(term)
		if err != nil || !ok {
			t.Fatalf("LookupTerm chunked %q: ok=%v err=%v", term, ok, err)
		}
		infoR, ok, err := rRaw.LookupTerm(term)
		if err != nil || !ok {
			t.Fatalf("LookupTerm raw %q: ok=%v err=%v", term, ok, err)
		}
		itC, err := rChunked.ReadPositions(infoC)
		if err != nil {
			t.Fatalf("ReadPositions chunked %q: %v", term, err)
		}
		itR, err := rRaw.ReadPositions(infoR)
		if err != nil {
			t.Fatalf("ReadPositions raw %q: %v", term, err)
		}
		wantChunks := (int(infoC.DocFreq) + textV3PosChunkDocs - 1) / textV3PosChunkDocs
		if itC.loadedChunkCount() != wantChunks {
			t.Fatalf("%q: loadedChunkCount=%d want %d", term, itC.loadedChunkCount(), wantChunks)
		}
		// Spot check boundaries & sequential NextPositions.
		checkDocs := []int{0, 1, 15, 16, 127, 128, int(infoC.DocFreq) - 1}
		if infoC.DocFreq > 4096 {
			checkDocs = append(checkDocs, 4095, 4096, 8191, 8192)
		}
		for _, di := range checkDocs {
			if di >= int(infoC.DocFreq) {
				continue
			}
			pC, err := itC.SeekDoc(di)
			if err != nil {
				t.Fatalf("%q SeekDoc(%d) chunked: %v", term, di, err)
			}
			pR, err := itR.SeekDoc(di)
			if err != nil {
				t.Fatalf("%q SeekDoc(%d) raw: %v", term, di, err)
			}
			if !slices.Equal(pC, pR) {
				t.Fatalf("%q doc %d pos mismatch: got %v want %v", term, di, pC, pR)
			}
		}
	}

	// 2. Sparse ReadPositionsForDocIndices on "huge": prove reduced bytes read & chunks decoded.
	hugeInfo, ok, err := rChunked.LookupTerm("huge")
	if err != nil || !ok {
		t.Fatalf("LookupTerm huge: ok=%v err=%v", ok, err)
	}
	t.Logf("huge term: df=%d chunkedPosLen=%d bytes", hugeInfo.DocFreq, hugeInfo.PositionsLen)
	if uint64(hugeInfo.PositionsLen) <= textV3PosChunkFullReadMaxBytes {
		t.Fatalf("test setup error: huge PositionsLen=%d must be > %d to test 2-phase sparse reads", hugeInfo.PositionsLen, textV3PosChunkFullReadMaxBytes)
	}
	hugeRawInfo, _, _ := rRaw.LookupTerm("huge")
	hugeRawIt, err := rRaw.ReadPositions(hugeRawInfo)
	if err != nil {
		t.Fatalf("ReadPositions huge raw: %v", err)
	}

	// Request only 3 docs all inside chunk 2 (indices 8192..12287), i.e., 1 of 4 chunks (25% < 75%).
	sparseIndices := []int{8200, 9500, 12287}
	cra.reset()
	sparseIt, err := rChunked.ReadPositionsForDocIndices(hugeInfo, sparseIndices)
	if err != nil {
		t.Fatalf("ReadPositionsForDocIndices sparse: %v", err)
	}
	bytesReadSparse := cra.bytes.Load()
	if sparseIt.loadedChunkCount() != 1 {
		t.Fatalf("sparse loadedChunkCount=%d want 1", sparseIt.loadedChunkCount())
	}
	if bytesReadSparse >= int64(hugeInfo.PositionsLen)/2 {
		t.Fatalf("expected sparse read bytes (%d) < half of full PositionsLen (%d)", bytesReadSparse, hugeInfo.PositionsLen)
	}
	for _, di := range sparseIndices {
		got, err := sparseIt.SeekDoc(di)
		if err != nil {
			t.Fatalf("sparse SeekDoc(%d): %v", di, err)
		}
		want, err := hugeRawIt.SeekDoc(di)
		if err != nil {
			t.Fatalf("raw SeekDoc(%d): %v", di, err)
		}
		if !slices.Equal(got, want) {
			t.Fatalf("sparse doc %d mismatch: got %v want %v", di, got, want)
		}
	}
	// Seeking an unloaded chunk must fail cleanly.
	if _, err := sparseIt.SeekDoc(10); err == nil {
		t.Fatalf("SeekDoc on unloaded chunk 0 should return error")
	}

	// 3. Small/dense full-read path (edge4097 <= 256 KiB): 1 ReadAt, but ONLY chunk 1 decoded!
	e4097Info, _, _ := rChunked.LookupTerm("edge4097")
	cra.reset()
	e4097It, err := rChunked.ReadPositionsForDocIndices(e4097Info, []int{4096})
	if err != nil {
		t.Fatalf("ReadPositionsForDocIndices edge4097: %v", err)
	}
	if cra.reads.Load() != 1 {
		t.Fatalf("small term ReadPositionsForDocIndices reads=%d want 1", cra.reads.Load())
	}
	if e4097It.loadedChunkCount() != 1 {
		t.Fatalf("small term loadedChunkCount=%d want 1 (only chunk 1 decoded)", e4097It.loadedChunkCount())
	}
	if _, err := e4097It.SeekDoc(4096); err != nil {
		t.Fatalf("edge4097 SeekDoc(4096): %v", err)
	}

	// 4. Empty docIndices performs 0 ReadAt calls.
	cra.reset()
	emptyIt, err := rChunked.ReadPositionsForDocIndices(hugeInfo, nil)
	if err != nil {
		t.Fatalf("ReadPositionsForDocIndices empty: %v", err)
	}
	if cra.reads.Load() != 0 || emptyIt.loadedChunkCount() != 0 {
		t.Fatalf("empty docIndices: reads=%d loaded=%d want 0, 0", cra.reads.Load(), emptyIt.loadedChunkCount())
	}

	// 5. Backward compatibility: ReadPositionsForDocIndices / Batch on raw asset.
	rawSparseIt, err := rRaw.ReadPositionsForDocIndices(hugeRawInfo, sparseIndices)
	if err != nil {
		t.Fatalf("raw ReadPositionsForDocIndices: %v", err)
	}
	for _, di := range sparseIndices {
		p1, err := rawSparseIt.SeekDoc(di)
		if err != nil {
			t.Fatalf("rawSparseIt SeekDoc(%d): %v", di, err)
		}
		p2, _ := hugeRawIt.SeekDoc(di)
		if !slices.Equal(p1, p2) {
			t.Fatalf("raw backward-compat mismatch at %d", di)
		}
	}
}

func TestTextV3Adaptive1RTTAnd2RTTPhraseParity(t *testing.T) {
	// Construct a corpus with 6000 docs (crossing 4096-doc chunk boundary) containing:
	// - Dense 4-term phrase ("failed to place order"): rarest term "place" has df ~600,
	//   and candDocs ~500 (>= rarestDF/4), exercising the 1-RTT path!
	// - Sparse 4-term phrase ("rare_a common_x common_y rare_b"): rarest term "rare_a"
	//   has df ~400, but candDocs ~40 (< rarestDF/4), exercising the 2-RTT rarest-pair path!
	// - Repeated-term phrase ("echo to echo") in both dense & sparse regimes.
	const numDocs = 6000
	docs := make([][]string, numDocs)
	for d := 0; d < numDocs; d++ {
		var toks []string
		toks = append(toks, "common_x", "to", "common_y", "pad1", "pad2")
		if d%10 == 0 { // 600 docs have "place"
			if d%12 == 0 {
				// Exact dense phrase match
				toks = append(toks, "failed", "to", "place", "order")
			} else if d%5 == 0 {
				// Slop=1 match
				toks = append(toks, "failed", "now", "to", "place", "order")
			} else {
				// Non-phrase co-occurrence
				toks = append(toks, "order", "place", "failed")
			}
		}
		if d%15 == 0 { // 400 docs have "rare_a"
			toks = append(toks, "rare_a")
		}
		if d%150 == 0 { // 40 docs have both "rare_a" and "rare_b" (40 < 400/4 -> 2-RTT!)
			if d%300 == 0 {
				toks = append(toks, "rare_a", "common_x", "common_y", "rare_b")
			} else {
				toks = append(toks, "rare_b", "rare_a")
			}
		}
		if d%25 == 0 { // Repeated term phrase
			if d%50 == 0 {
				toks = append(toks, "echo", "to", "echo")
			} else {
				toks = append(toks, "echo", "pad1", "pad2", "to", "echo")
			}
		}
		docs[d] = toks
	}

	buildReader := func(opts TextV3WriterOptions) *TextV3Reader {
		w := NewTextV3Writer(opts)
		for d, toks := range docs {
			if err := w.AddTokens(uint32(d), makeTextV3Perf6Tokens(toks)); err != nil {
				t.Fatalf("AddTokens %d: %v", d, err)
			}
		}
		var buf bytes.Buffer
		if _, err := w.WriteTo(&buf); err != nil {
			t.Fatalf("WriteTo: %v", err)
		}
		r, err := OpenTextV3Reader(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
		if err != nil {
			t.Fatalf("OpenTextV3Reader: %v", err)
		}
		return r
	}

	rRaw := buildReader(TextV3WriterOptions{StorePositions: true})
	rZSTD := buildReader(TextV3WriterOptions{StorePositions: true, CompressPositions: true})
	rMinLZ := buildReader(TextV3WriterOptions{StorePositions: true, CompressPositionsMinLZ: true})
	rChunked := buildReader(TextV3WriterOptions{StorePositions: true, CompressPositionsChunkedMinLZ: true, CompressLexiconMinLZ: true})

	queries := []struct {
		name string
		expr TextV3Expr
		opts TextV3ExecOptions
	}{
		{"dense_4term_slop0", TextV3Phrase([]string{"failed", "to", "place", "order"}, 0), TextV3ExecOptions{}},
		{"dense_4term_slop1", TextV3Phrase([]string{"failed", "to", "place", "order"}, 1), TextV3ExecOptions{}},
		{"dense_4term_range", TextV3Phrase([]string{"failed", "to", "place", "order"}, 0), TextV3ExecOptions{MinDoc: 1000, MaxDoc: 5000}},
		{"sparse_4term_slop0", TextV3Phrase([]string{"rare_a", "common_x", "common_y", "rare_b"}, 0), TextV3ExecOptions{}},
		{"sparse_4term_slop2", TextV3Phrase([]string{"rare_a", "common_x", "common_y", "rare_b"}, 2), TextV3ExecOptions{}},
		{"repeated_term_slop0", TextV3Phrase([]string{"echo", "to", "echo"}, 0), TextV3ExecOptions{}},
		{"repeated_term_slop2", TextV3Phrase([]string{"echo", "to", "echo"}, 2), TextV3ExecOptions{}},
		{"two_term_slop0", TextV3Phrase([]string{"place", "order"}, 0), TextV3ExecOptions{}},
		{"two_term_repeated", TextV3Phrase([]string{"echo", "echo"}, 2), TextV3ExecOptions{}},
	}

	for _, q := range queries {
		wantDocs, err := collectTextV3Perf6Docs(rRaw, q.expr, q.opts)
		if err != nil {
			t.Fatalf("%s raw err: %v", q.name, err)
		}
		for _, tc := range []struct {
			label string
			r     *TextV3Reader
		}{
			{"zstd", rZSTD},
			{"minlz", rMinLZ},
			{"chunked_minlz", rChunked},
		} {
			gotDocs, err := collectTextV3Perf6Docs(tc.r, q.expr, q.opts)
			if err != nil {
				t.Fatalf("%s %s err: %v", q.name, tc.label, err)
			}
			if !slices.Equal(gotDocs, wantDocs) {
				t.Fatalf("%s %s mismatch: got %d docs want %d docs", q.name, tc.label, len(gotDocs), len(wantDocs))
			}
		}
	}
}

func TestTextV3ChunkedMinLZPositionsCorruptAndGuards(t *testing.T) {
	// 1. Writer mutual exclusivity guards.
	for _, opts := range []TextV3WriterOptions{
		{StorePositions: true, CompressPositions: true, CompressPositionsChunkedMinLZ: true},
		{StorePositions: true, CompressPositionsMinLZ: true, CompressPositionsChunkedMinLZ: true},
		{StorePositions: true, CompressPositions: true, CompressPositionsMinLZ: true, CompressPositionsChunkedMinLZ: true},
	} {
		w := NewTextV3Writer(opts)
		_ = w.AddTokens(0, makeTextV3Perf6Tokens([]string{"alpha", "beta"}))
		var buf bytes.Buffer
		if _, err := w.WriteTo(&buf); err == nil {
			t.Fatalf("expected mutually exclusive options %+v to fail", opts)
		}
	}

	// Build a valid chunked MinLZ asset with 2 chunks (4500 docs) so we can mutate it.
	w := NewTextV3Writer(TextV3WriterOptions{
		StorePositions:                true,
		CompressPositionsChunkedMinLZ: true,
	})
	for d := 0; d < 4500; d++ {
		if err := w.AddTokens(uint32(d), makeTextV3Perf6Tokens([]string{"alpha", "beta", "alpha"})); err != nil {
			t.Fatalf("AddTokens %d: %v", d, err)
		}
	}
	var buf bytes.Buffer
	if _, err := w.WriteTo(&buf); err != nil {
		t.Fatalf("WriteTo: %v", err)
	}
	valid := buf.Bytes()

	rValid, err := OpenTextV3Reader(bytes.NewReader(valid), int64(len(valid)))
	if err != nil {
		t.Fatalf("OpenTextV3Reader valid: %v", err)
	}
	alphaInfo, ok, err := rValid.LookupTerm("alpha")
	if err != nil || !ok {
		t.Fatalf("LookupTerm alpha: ok=%v err=%v", ok, err)
	}

	// Helper to re-sign footer CRC after mutating header+footer flags.
	resignFlags := func(base []byte, newFlags uint32) []byte {
		out := append([]byte(nil), base...)
		binary.LittleEndian.PutUint32(out[8:12], newFlags)
		// Trailer is last 24 bytes: footerOff (8), footerLen (4), footerCRC (4), magic+ver...
		// Locate footerOff from trailer.
		trailerOff := len(out) - textV3TrailerSize
		footerOff := int(binary.LittleEndian.Uint64(out[trailerOff : trailerOff+8]))
		footerLen := int(binary.LittleEndian.Uint32(out[trailerOff+8 : trailerOff+12]))
		// Footer starts with version (4) + flags (4).
		binary.LittleEndian.PutUint32(out[footerOff+4:footerOff+8], newFlags)
		sum := crc.Checksum(out[footerOff : footerOff+footerLen])
		binary.LittleEndian.PutUint32(out[trailerOff+12:trailerOff+16], sum)
		return out
	}

	// 2. Reader rejects invalid flag combinations.
	for _, badFlags := range []uint32{
		textV3FlagChunkedMinLZPositions, // without hasPositions
		textV3FlagHasPositions | textV3FlagPosBlockSkip | textV3FlagZSTDPositions | textV3FlagChunkedMinLZPositions,
		textV3FlagHasPositions | textV3FlagPosBlockSkip | textV3FlagMinLZPositions | textV3FlagChunkedMinLZPositions,
	} {
		mut := resignFlags(valid, badFlags)
		if _, err := OpenTextV3Reader(bytes.NewReader(mut), int64(len(mut))); !errors.Is(err, ErrTextV3Corrupt) {
			t.Fatalf("flags=0x%x: got %v want ErrTextV3Corrupt", badFlags, err)
		}
	}

	// 3. Corrupt outer codec tag -> ErrTextV3Corrupt.
	mutOuter := append([]byte(nil), valid...)
	mutOuter[alphaInfo.PositionsOff] = 99
	rMutOuter, err := OpenTextV3Reader(bytes.NewReader(mutOuter), int64(len(mutOuter)))
	if err != nil {
		t.Fatalf("OpenTextV3Reader mutOuter: %v", err)
	}
	if _, err := rMutOuter.ReadPositions(alphaInfo); !errors.Is(err, ErrTextV3Corrupt) {
		t.Fatalf("corrupt outer tag ReadPositions: got %v want ErrTextV3Corrupt", err)
	}
	if _, err := rMutOuter.ReadPositionsForDocIndices(alphaInfo, []int{0}); !errors.Is(err, ErrTextV3Corrupt) {
		t.Fatalf("corrupt outer tag ReadPositionsForDocIndices: got %v want ErrTextV3Corrupt", err)
	}

	// 4. Corrupt numChunks -> ErrTextV3Corrupt.
	mutNumChunks := append([]byte(nil), valid...)
	binary.LittleEndian.PutUint32(mutNumChunks[alphaInfo.PositionsOff+1:alphaInfo.PositionsOff+5], 99)
	rMutNC, _ := OpenTextV3Reader(bytes.NewReader(mutNumChunks), int64(len(mutNumChunks)))
	if _, err := rMutNC.ReadPositionsForDocIndices(alphaInfo, []int{0}); !errors.Is(err, ErrTextV3Corrupt) {
		t.Fatalf("corrupt numChunks: got %v want ErrTextV3Corrupt", err)
	}

	// 5. Corrupt chunkEndOffsets (non-monotonic) -> ErrTextV3Corrupt.
	mutEndOff := append([]byte(nil), valid...)
	binary.LittleEndian.PutUint32(mutEndOff[alphaInfo.PositionsOff+5:alphaInfo.PositionsOff+9], 0)
	rMutEO, _ := OpenTextV3Reader(bytes.NewReader(mutEndOff), int64(len(mutEndOff)))
	if _, err := rMutEO.ReadPositionsForDocIndices(alphaInfo, []int{0}); !errors.Is(err, ErrTextV3Corrupt) {
		t.Fatalf("corrupt chunkEndOffsets: got %v want ErrTextV3Corrupt", err)
	}

	// 6. Corrupt per-chunk codec tag & corrupt MinLZ payload -> ErrTextV3Corrupt.
	dataBase := alphaInfo.PositionsOff + 1 + 4 + 2*4
	mutChunkTag := append([]byte(nil), valid...)
	mutChunkTag[dataBase] = 77
	rMutCT, _ := OpenTextV3Reader(bytes.NewReader(mutChunkTag), int64(len(mutChunkTag)))
	if _, err := rMutCT.ReadPositionsForDocIndices(alphaInfo, []int{0}); !errors.Is(err, ErrTextV3Corrupt) {
		t.Fatalf("corrupt per-chunk codec tag: got %v want ErrTextV3Corrupt", err)
	}

	mutChunkPayload := append([]byte(nil), valid...)
	if mutChunkPayload[dataBase] == textV3PosCodecMinLZ {
		// Flip bytes inside MinLZ stream.
		for j := dataBase + 1; j < dataBase+16 && int(j) < len(mutChunkPayload); j++ {
			mutChunkPayload[j] ^= 0xFF
		}
		rMutCP, _ := OpenTextV3Reader(bytes.NewReader(mutChunkPayload), int64(len(mutChunkPayload)))
		if _, err := rMutCP.ReadPositionsForDocIndices(alphaInfo, []int{0}); !errors.Is(err, ErrTextV3Corrupt) {
			t.Fatalf("corrupt minlz chunk payload: got %v want ErrTextV3Corrupt", err)
		}
	}

	// 7. Out-of-range docIndex and mismatched batch lengths return errors cleanly.
	if _, err := rValid.ReadPositionsForDocIndices(alphaInfo, []int{int(alphaInfo.DocFreq)}); err == nil || !strings.Contains(err.Error(), "out of range") {
		t.Fatalf("out-of-range docIndex: got %v", err)
	}
	if _, err := rValid.ReadPositionsBatchForDocIndices([]TextV3TermInfo{alphaInfo}, [][]int{{0}, {1}}); err == nil {
		t.Fatalf("mismatched batch lengths should fail")
	}
}

func TestTextV3EmptyDocIndicesUnloadedIteratorNoPanic(t *testing.T) {
	modes := []struct {
		name string
		opts TextV3WriterOptions
	}{
		{"raw", TextV3WriterOptions{StorePositions: true}},
		{"zstd", TextV3WriterOptions{StorePositions: true, CompressPositions: true}},
		{"minlz", TextV3WriterOptions{StorePositions: true, CompressPositionsMinLZ: true}},
		{"chunked_minlz", TextV3WriterOptions{StorePositions: true, CompressPositionsChunkedMinLZ: true}},
	}

	for _, m := range modes {
		t.Run(m.name, func(t *testing.T) {
			w := NewTextV3Writer(m.opts)
			for d := 0; d < 64; d++ {
				if err := w.AddTokens(uint32(d), makeTextV3Perf6Tokens([]string{"alpha", "beta", "alpha"})); err != nil {
					t.Fatalf("AddTokens %d: %v", d, err)
				}
			}
			var buf bytes.Buffer
			if _, err := w.WriteTo(&buf); err != nil {
				t.Fatalf("WriteTo: %v", err)
			}
			cra := &textV3Perf6CountingReaderAt{ra: bytes.NewReader(buf.Bytes())}
			r, err := OpenTextV3Reader(cra, int64(buf.Len()))
			if err != nil {
				t.Fatalf("OpenTextV3Reader: %v", err)
			}
			info, ok, err := r.LookupTerm("alpha")
			if err != nil || !ok {
				t.Fatalf("LookupTerm alpha: ok=%v err=%v", ok, err)
			}

			cra.reset()
			it, err := r.ReadPositionsForDocIndices(info, nil)
			if err != nil {
				t.Fatalf("ReadPositionsForDocIndices(nil): %v", err)
			}
			if cra.reads.Load() != 0 {
				t.Fatalf("expected 0 ReadAt calls for empty docIndices, got %d", cra.reads.Load())
			}
			if _, err := it.SeekDoc(0); err == nil {
				t.Fatalf("SeekDoc(0) on unloaded iterator should return error")
			}
			if pos, ok := it.NextPositions(); ok || pos != nil || it.Err() == nil {
				t.Fatalf("NextPositions() on unloaded iterator: got pos=%v ok=%v err=%v, want nil/false/non-nil err", pos, ok, it.Err())
			}

			// Also verify ReadPositionsBatchForDocIndices with an empty slice.
			cra.reset()
			iters, err := r.ReadPositionsBatchForDocIndices([]TextV3TermInfo{info}, [][]int{{}})
			if err != nil {
				t.Fatalf("ReadPositionsBatchForDocIndices(empty): %v", err)
			}
			if cra.reads.Load() != 0 {
				t.Fatalf("expected 0 ReadAt calls for batch empty docIndices, got %d", cra.reads.Load())
			}
			if _, err := iters[0].SeekDoc(0); err == nil {
				t.Fatalf("batch SeekDoc(0) on unloaded iterator should return error")
			}
			if pos, ok := iters[0].NextPositions(); ok || pos != nil || iters[0].Err() == nil {
				t.Fatalf("batch NextPositions() on unloaded iterator: got pos=%v ok=%v err=%v", pos, ok, iters[0].Err())
			}
		})
	}
}
