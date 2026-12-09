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

	"github.com/snissn/gomap/TreeDB/internal/crc"
)

type bp256CountingReaderAt struct {
	ra       io.ReaderAt
	reads    atomic.Int64
	bytes    atomic.Int64
	posReads atomic.Int64
	posBytes atomic.Int64
	posStart int64
	posEnd   int64
}

func (c *bp256CountingReaderAt) ReadAt(p []byte, off int64) (int, error) {
	n, err := c.ra.ReadAt(p, off)
	c.reads.Add(1)
	c.bytes.Add(int64(n))
	end := off + int64(len(p))
	if c.posEnd > c.posStart && off < c.posEnd && end > c.posStart {
		c.posReads.Add(1)
		c.posBytes.Add(int64(n))
	}
	return n, err
}

func (c *bp256CountingReaderAt) reset() {
	c.reads.Store(0)
	c.bytes.Store(0)
	c.posReads.Store(0)
	c.posBytes.Store(0)
}

func bp256EvalDocs(r *TextV3Reader, expr TextV3Expr) ([]uint32, error) {
	var out []uint32
	err := r.ForEach(expr, TextV3ExecOptions{}, func(docID uint32) bool {
		out = append(out, docID)
		return true
	})
	return out, err
}

func buildTextV3AssetWithTokens(t testing.TB, opts TextV3WriterOptions, docs [][]TextToken) []byte {
	t.Helper()
	w := NewTextV3Writer(opts)
	for docID, toks := range docs {
		if err := w.AddTokens(uint32(docID), toks); err != nil {
			t.Fatalf("AddTokens(%d): %v", docID, err)
		}
	}
	var buf bytes.Buffer
	if _, err := w.WriteTo(&buf); err != nil {
		t.Fatalf("WriteTo: %v", err)
	}
	return buf.Bytes()
}

func TestTextV3BitPack256ParityAndEdgeCases(t *testing.T) {
	// 1. Direct chunk-level & term-level parity across:
	//    - countBits == 0, posBits == 0 (all positions 0 -> 2-byte [0, 0] chunk)
	//    - countBits == 0, posBits in 1..32 (including > 1<<20 and MaxUint32)
	//    - countBits > 0 with duplicate positions (delta == 0 preserved losslessly)
	//    - huge repeat counts (> 1000)
	//    - boundary doc counts: 1, 255, 256, 257, 512, 4096, 10000
	t.Run("BoundaryAndExtremePositions", func(t *testing.T) {
		const numDocs = 10000
		docs := make([][]TextToken, numDocs)
		for d := 0; d < numDocs; d++ {
			var toks []TextToken
			// Term with countBits == 0, posBits == 0 across 10000 docs.
			toks = append(toks, TextToken{Term: "pos_zero", Position: 0})
			// Single-doc term (numChunks == 1 -> hdrLen == 5).
			if d == 42 {
				toks = append(toks, TextToken{Term: "single_doc", Position: 7})
			}
			// Boundary chunk sizes: 255, 256, 257, 512, 4096.
			if d < 255 {
				toks = append(toks, TextToken{Term: "c255", Position: d % 64})
			}
			if d < 256 {
				toks = append(toks, TextToken{Term: "c256", Position: (d * 3) % 128})
			}
			if d < 257 {
				toks = append(toks, TextToken{Term: "c257", Position: d + 10})
			}
			if d < 512 {
				toks = append(toks, TextToken{Term: "c512", Position: (d % 17) + 1})
				if d%11 == 0 {
					// Multi-pos with duplicate position (delta == 0) in chunk 0 & chunk 1.
					toks = append(toks, TextToken{Term: "c512", Position: (d % 17) + 1})
					toks = append(toks, TextToken{Term: "c512", Position: (d % 17) + 50})
				}
			}
			if d < 4096 {
				toks = append(toks, TextToken{Term: "c4096", Position: d * 2})
			}
			// Huge positions (> 1<<20, posBits 21..32, including MaxUint32 in countBits==0 and countBits>0).
			if d < 300 {
				p := (1 << 20) + d*7777
				if d == 255 {
					p = math.MaxUint32
				}
				toks = append(toks, TextToken{Term: "huge_single", Position: p})
				toks = append(toks, TextToken{Term: "huge_multi", Position: p})
				if d%5 == 0 {
					// Duplicate huge position (delta == 0).
					toks = append(toks, TextToken{Term: "huge_multi", Position: p})
				}
				if d == 10 {
					// Huge delta up to MaxUint32.
					toks = append(toks, TextToken{Term: "huge_multi", Position: math.MaxUint32})
				}
			}
			// Huge repeat counts (> 1000) in a single doc, plus duplicate zeros.
			if d == 0 || d == 1 || d == 256 {
				nRep := 1200
				if d == 1 {
					nRep = 1
				}
				for r := 0; r < nRep; r++ {
					pos := r * 3
					if r%7 == 0 {
						pos = (r / 7) * 21 // intentional duplicates
					}
					if d == 256 {
						pos = 0 // countBits > 0, posBits == 0 chunk!
					}
					toks = append(toks, TextToken{Term: "huge_repeat", Position: pos})
				}
			}
			docs[d] = toks
		}

		rawBytes := buildTextV3AssetWithTokens(t, TextV3WriterOptions{StorePositions: true}, docs)
		cmlzBytes := buildTextV3AssetWithTokens(t, TextV3WriterOptions{StorePositions: true, CompressPositionsChunkedMinLZ: true}, docs)
		bpBytes := buildTextV3AssetWithTokens(t, TextV3WriterOptions{StorePositions: true, CompressPositionsBitPack256: true}, docs)

		rRaw, err := OpenTextV3Reader(bytes.NewReader(rawBytes), int64(len(rawBytes)))
		if err != nil {
			t.Fatalf("open raw: %v", err)
		}
		rCMLZ, err := OpenTextV3Reader(bytes.NewReader(cmlzBytes), int64(len(cmlzBytes)))
		if err != nil {
			t.Fatalf("open chunked minlz: %v", err)
		}
		rBP, err := OpenTextV3Reader(bytes.NewReader(bpBytes), int64(len(bpBytes)))
		if err != nil {
			t.Fatalf("open bitpack256: %v", err)
		}

		if !rBP.hasBitPack256Positions() {
			t.Fatalf("expected hasBitPack256Positions() == true")
		}
		if rBP.hasPosBlockSkip() {
			t.Fatalf("expected hasPosBlockSkip() == false when BitPack256 is enabled")
		}
		if !rBP.hasCompressedPositions() {
			t.Fatalf("expected hasCompressedPositions() == true")
		}

		// Verify small-term inline optimization (numChunks == 1 -> hdrLen == 5).
		for _, smallTerm := range []string{"single_doc", "c255", "c256"} {
			info, ok, err := rBP.LookupTerm(smallTerm)
			if err != nil || !ok {
				t.Fatalf("LookupTerm(%q): ok=%v err=%v", smallTerm, ok, err)
			}
			// Check raw header bytes in bpBytes: [codec=4][numChunks=1 (4B)][countBits][posBits]...
			hdr := bpBytes[info.PositionsOff : info.PositionsOff+5]
			if hdr[0] != textV3PosCodecBitPack256 || binary.LittleEndian.Uint32(hdr[1:5]) != 1 {
				t.Fatalf("term %q: unexpected inline header %v", smallTerm, hdr)
			}
			if smallTerm == "single_doc" {
				// 5B header + 2B chunk hdr + 1B payload (pos=7 -> 3 bits -> 1 byte) = 8 bytes!
				if info.PositionsLen != 8 {
					t.Fatalf("single_doc PositionsLen=%d want 8 (5B inline header + 2B chunk hdr + 1B pos)", info.PositionsLen)
				}
			}
		}

		// Verify pos_zero chunk is 2 bytes [0, 0] per chunk.
		{
			info, ok, err := rBP.LookupTerm("pos_zero")
			if err != nil || !ok {
				t.Fatalf("LookupTerm(pos_zero): ok=%v err=%v", ok, err)
			}
			numChunks := (numDocs + textV3PosBitPackChunkDocs - 1) / textV3PosBitPackChunkDocs
			wantLen := uint32(5 + numChunks*4 + numChunks*2)
			if info.PositionsLen != wantLen {
				t.Fatalf("pos_zero PositionsLen=%d want %d (2-byte [0,0] chunks)", info.PositionsLen, wantLen)
			}
		}

		terms := []string{"pos_zero", "single_doc", "c255", "c256", "c257", "c512", "c4096", "huge_single", "huge_multi", "huge_repeat"}
		for _, term := range terms {
			infoRaw, ok1, err := rRaw.LookupTerm(term)
			if err != nil || !ok1 {
				t.Fatalf("raw LookupTerm(%q): %v %v", term, ok1, err)
			}
			infoCMLZ, ok2, err := rCMLZ.LookupTerm(term)
			if err != nil || !ok2 {
				t.Fatalf("cmlz LookupTerm(%q): %v %v", term, ok2, err)
			}
			infoBP, ok3, err := rBP.LookupTerm(term)
			if err != nil || !ok3 {
				t.Fatalf("bp LookupTerm(%q): %v %v", term, ok3, err)
			}
			if infoRaw.DocFreq != infoBP.DocFreq || infoCMLZ.DocFreq != infoBP.DocFreq {
				t.Fatalf("term %q DocFreq mismatch: raw=%d cmlz=%d bp=%d", term, infoRaw.DocFreq, infoCMLZ.DocFreq, infoBP.DocFreq)
			}

			itRaw, err := rRaw.ReadPositions(infoRaw)
			if err != nil {
				t.Fatalf("raw ReadPositions(%q): %v", term, err)
			}
			itCMLZ, err := rCMLZ.ReadPositions(infoCMLZ)
			if err != nil {
				t.Fatalf("cmlz ReadPositions(%q): %v", term, err)
			}
			itBP, err := rBP.ReadPositions(infoBP)
			if err != nil {
				t.Fatalf("bp ReadPositions(%q): %v", term, err)
			}

			// Sequential NextPositions parity.
			for d := 0; d < int(infoBP.DocFreq); d++ {
				pRaw, okR := itRaw.NextPositions()
				pCMLZ, okC := itCMLZ.NextPositions()
				pBP, okB := itBP.NextPositions()
				if !okR || !okC || !okB {
					t.Fatalf("term %q doc %d NextPositions ok=(%v,%v,%v)", term, d, okR, okC, okB)
				}
				if !slices.Equal(pRaw, pBP) || !slices.Equal(pCMLZ, pBP) {
					t.Fatalf("term %q doc %d positions mismatch:\nraw =%v\ncmlz=%v\nbp  =%v", term, d, pRaw, pCMLZ, pBP)
				}
			}

			// Random / backward SeekDoc parity via ReadPositionsForDocIndices.
			var sample []int
			for d := 0; d < int(infoBP.DocFreq); d += max(1, int(infoBP.DocFreq)/13) {
				sample = append(sample, d)
			}
			if last := int(infoBP.DocFreq) - 1; len(sample) == 0 || sample[len(sample)-1] != last {
				sample = append(sample, last)
			}
			sparseBP, err := rBP.ReadPositionsForDocIndices(infoBP, sample)
			if err != nil {
				t.Fatalf("bp ReadPositionsForDocIndices(%q): %v", term, err)
			}
			// Check backward, repeated, and forward seeks.
			for i := len(sample) - 1; i >= 0; i-- {
				d := sample[i]
				want, err := itRaw.SeekDoc(d)
				if err != nil {
					t.Fatalf("raw SeekDoc(%q, %d): %v", term, d, err)
				}
				got, err := sparseBP.SeekDoc(d)
				if err != nil {
					t.Fatalf("bp SeekDoc(%q, %d): %v", term, d, err)
				}
				if !slices.Equal(want, got) {
					t.Fatalf("term %q sparse SeekDoc(%d) mismatch: got=%v want=%v", term, d, got, want)
				}
			}
		}
	})

	// 2. Full query execution parity: repeated-term phrases ("to be or not to be"),
	//    slop > 0, AND(phrase, term), OR(phrase, term), and 8-term phrases.
	t.Run("PhraseAndBooleanQueryParity", func(t *testing.T) {
		const numDocs = 2048
		docs := make([][]TextToken, numDocs)
		for d := 0; d < numDocs; d++ {
			var words []string
			switch d % 8 {
			case 0:
				words = append(words, "to", "be", "or", "not", "to", "be", "charge")
			case 1:
				words = append(words, "to", "be", "gap", "or", "not", "to", "be")
			case 2:
				words = append(words, "post", "to", "email", "service", "expected", "200", "got", "500")
			case 3:
				words = append(words, "post", "to", "email", "service", "x", "expected", "200", "got", "500")
			case 4:
				words = append(words, "failed", "to", "place", "order", "charge")
			case 5:
				words = append(words, "failed", "to", "place", "order")
			case 6:
				words = append(words, "order", "place", "to", "failed", "charge")
			case 7:
				words = append(words, "charge", "filler")
			}
			if d%3 == 0 {
				// Extra duplicate occurrences to exercise countBits > 0 chunks.
				words = append(words, "to", "order", "charge")
			}
			toks := make([]TextToken, len(words))
			for i, w := range words {
				toks[i] = TextToken{Term: w, Position: i}
			}
			docs[d] = toks
		}

		rawBytes := buildTextV3AssetWithTokens(t, TextV3WriterOptions{StorePositions: true}, docs)
		cmlzBytes := buildTextV3AssetWithTokens(t, TextV3WriterOptions{StorePositions: true, CompressPositionsChunkedMinLZ: true}, docs)
		bpBytes := buildTextV3AssetWithTokens(t, TextV3WriterOptions{StorePositions: true, CompressPositionsBitPack256: true}, docs)

		rRaw, err := OpenTextV3Reader(bytes.NewReader(rawBytes), int64(len(rawBytes)))
		if err != nil {
			t.Fatalf("open raw: %v", err)
		}
		rCMLZ, err := OpenTextV3Reader(bytes.NewReader(cmlzBytes), int64(len(cmlzBytes)))
		if err != nil {
			t.Fatalf("open cmlz: %v", err)
		}
		rBP, err := OpenTextV3Reader(bytes.NewReader(bpBytes), int64(len(bpBytes)))
		if err != nil {
			t.Fatalf("open bp: %v", err)
		}

		queries := []struct {
			name string
			expr TextV3Expr
		}{
			{"repeated_phrase_exact", TextV3Phrase([]string{"to", "be", "or", "not", "to", "be"}, 0)},
			{"repeated_phrase_slop2", TextV3Phrase([]string{"to", "be", "or", "not", "to", "be"}, 2)},
			{"eight_term_phrase_exact", TextV3Phrase([]string{"post", "to", "email", "service", "expected", "200", "got", "500"}, 0)},
			{"eight_term_phrase_slop1", TextV3Phrase([]string{"post", "to", "email", "service", "expected", "200", "got", "500"}, 1)},
			{"q11_phrase", TextV3Phrase([]string{"failed", "to", "place", "order"}, 0)},
			{"q15_and_phrase_term", TextV3And(TextV3Phrase([]string{"failed", "to", "place", "order"}, 0), TextV3Term("charge"))},
			{"q14_or_phrase_term", TextV3Or(TextV3Phrase([]string{"failed", "to", "place", "order"}, 0), TextV3Term("charge"))},
		}

		for _, q := range queries {
			wantRaw, err := bp256EvalDocs(rRaw, q.expr)
			if err != nil {
				t.Fatalf("raw Eval(%s): %v", q.name, err)
			}
			wantCMLZ, err := bp256EvalDocs(rCMLZ, q.expr)
			if err != nil {
				t.Fatalf("cmlz Eval(%s): %v", q.name, err)
			}
			gotBP, err := bp256EvalDocs(rBP, q.expr)
			if err != nil {
				t.Fatalf("bp Eval(%s): %v", q.name, err)
			}
			if !slices.Equal(wantRaw, gotBP) || !slices.Equal(wantCMLZ, gotBP) {
				t.Fatalf("query %s mismatch: raw=%d cmlz=%d bp=%d", q.name, len(wantRaw), len(wantCMLZ), len(gotBP))
			}
			if len(gotBP) == 0 {
				t.Fatalf("query %s unexpectedly matched 0 docs", q.name)
			}
		}
	})

	// 3. >75% chunk coverage 1-GET full-payload shortcut on >256 KiB term.
	t.Run("DenseCoverageSingleGETShortcut", func(t *testing.T) {
		// Create a term whose BitPack256 payload exceeds 256 KiB (e.g., 16,384 docs * 10 positions * ~16 bits = ~328 KiB).
		const numDocs = 16384
		w := NewTextV3Writer(TextV3WriterOptions{
			StorePositions:              true,
			CompressPositionsBitPack256: true,
		})
		for d := 0; d < numDocs; d++ {
			toks := make([]TextToken, 10)
			for p := 0; p < 10; p++ {
				toks[p] = TextToken{Term: "dense", Position: p*5000 + (d % 1000)}
			}
			if err := w.AddTokens(uint32(d), toks); err != nil {
				t.Fatalf("AddTokens(%d): %v", d, err)
			}
		}
		var buf bytes.Buffer
		if _, err := w.WriteTo(&buf); err != nil {
			t.Fatalf("WriteTo: %v", err)
		}
		raw := buf.Bytes()
		tracker := &bp256CountingReaderAt{ra: bytes.NewReader(raw)}
		r, err := OpenTextV3Reader(tracker, int64(len(raw)))
		if err != nil {
			t.Fatalf("OpenTextV3Reader: %v", err)
		}
		info, ok, err := r.LookupTerm("dense")
		if err != nil || !ok {
			t.Fatalf("LookupTerm(dense): ok=%v err=%v", ok, err)
		}
		if uint64(info.PositionsLen) <= textV3PosChunkFullReadMaxBytes {
			t.Fatalf("expected dense PositionsLen > %d, got %d", textV3PosChunkFullReadMaxBytes, info.PositionsLen)
		}

		// Select 1 doc from 80% of chunks (>75% coverage).
		numChunks := (numDocs + textV3PosBitPackChunkDocs - 1) / textV3PosBitPackChunkDocs
		var docIndices []int
		for c := 0; c < (numChunks*4)/5; c++ {
			docIndices = append(docIndices, c*textV3PosBitPackChunkDocs+7)
		}
		tracker.reset()
		it, err := r.ReadPositionsForDocIndices(info, docIndices)
		if err != nil {
			t.Fatalf("ReadPositionsForDocIndices: %v", err)
		}
		if gotReads := tracker.reads.Load(); gotReads != 1 {
			t.Fatalf("expected 1 ReadAt for >75%% chunk coverage, got %d", gotReads)
		}
		for _, di := range docIndices {
			pos, err := it.SeekDoc(di)
			if err != nil {
				t.Fatalf("SeekDoc(%d): %v", di, err)
			}
			if len(pos) != 10 || pos[0] != uint32(di%1000) {
				t.Fatalf("SeekDoc(%d) unexpected positions %v", di, pos)
			}
		}
	})

	// 4. Writer mutual exclusion & OpenTextV3Reader flag guards.
	t.Run("FlagGuards", func(t *testing.T) {
		badOpts := []TextV3WriterOptions{
			{StorePositions: true, CompressPositions: true, CompressPositionsBitPack256: true},
			{StorePositions: true, CompressPositionsMinLZ: true, CompressPositionsBitPack256: true},
			{StorePositions: true, CompressPositionsChunkedMinLZ: true, CompressPositionsBitPack256: true},
		}
		for i, opts := range badOpts {
			w := NewTextV3Writer(opts)
			_ = w.AddTokens(0, []TextToken{{Term: "a", Position: 0}})
			var buf bytes.Buffer
			if _, err := w.WriteTo(&buf); err == nil {
				t.Fatalf("badOpts[%d]: expected WriteTo error for mutually exclusive position modes", i)
			}
		}

		// Build a valid BitPack256 asset and mutate header+footer flags to test OpenTextV3Reader rejection.
		valid := buildTextV3AssetWithTokens(t, TextV3WriterOptions{
			StorePositions:              true,
			CompressPositionsBitPack256: true,
		}, [][]TextToken{{{Term: "hello", Position: 3}}})

		rewriteFlags := func(src []byte, newFlags uint32) []byte {
			out := append([]byte(nil), src...)
			binary.LittleEndian.PutUint32(out[8:12], newFlags)
			trailerOff := len(out) - textV3TrailerSize
			footerOff := int(binary.LittleEndian.Uint64(out[trailerOff : trailerOff+8]))
			footerLen := int(binary.LittleEndian.Uint32(out[trailerOff+8 : trailerOff+12]))
			binary.LittleEndian.PutUint32(out[footerOff+4:footerOff+8], newFlags)
			newFooterCRC := crc.ChecksumCastagnoli(out[footerOff : footerOff+footerLen])
			binary.LittleEndian.PutUint32(out[trailerOff+12:trailerOff+16], newFooterCRC)
			var crcIn [20]byte
			copy(crcIn[0:16], out[trailerOff:trailerOff+16])
			copy(crcIn[16:20], out[trailerOff+20:trailerOff+24])
			newTrailerCRC := crc.ChecksumCastagnoli(crcIn[:])
			binary.LittleEndian.PutUint32(out[trailerOff+16:trailerOff+20], newTrailerCRC)
			return out
		}

		invalidFlagCombos := []struct {
			name  string
			flags uint32
		}{
			{"without_has_positions", textV3FlagBitPack256Positions},
			{"with_zstd", textV3FlagHasPositions | textV3FlagBitPack256Positions | textV3FlagZSTDPositions},
			{"with_minlz", textV3FlagHasPositions | textV3FlagBitPack256Positions | textV3FlagMinLZPositions},
			{"with_chunked_minlz", textV3FlagHasPositions | textV3FlagBitPack256Positions | textV3FlagChunkedMinLZPositions},
			{"with_pos_block_skip", textV3FlagHasPositions | textV3FlagBitPack256Positions | textV3FlagPosBlockSkip},
		}
		for _, tc := range invalidFlagCombos {
			mut := rewriteFlags(valid, tc.flags)
			if _, err := OpenTextV3Reader(bytes.NewReader(mut), int64(len(mut))); !errors.Is(err, ErrTextV3Corrupt) {
				t.Fatalf("flag combo %s: expected ErrTextV3Corrupt, got %v", tc.name, err)
			}
		}
	})
}

func TestTextV3BitPack256SelectiveSkippingByteReduction(t *testing.T) {
	// 65,536-doc corpus (16 x 4096-doc chunks for ChunkedMinLZ; 256 x 256-doc chunks for BitPack256).
	// Each doc contains the 4-term phrase "failed to place order" at varied pseudo-random positions
	// so both codecs exceed the 256 KiB full-read threshold and exercise selective chunk skipping.
	// A selective AND term "charge" matches 2.00% of docs (1,312 / 65,536) in 8 scattered bursts of
	// 164 docs spaced every 8,192 docs (each burst fits inside 1 BitPack256 chunk and leaves a
	// >64 KiB gap between needed 256-doc chunks, while hitting half of ChunkedMinLZ's 4096-doc chunks).
	const numDocs = 65536
	const strideDocs = 8192
	const burstDocs = 164 // 8 * 164 = 1,312 / 65,536 = 2.00%

	build := func(bitPack bool) []byte {
		w := NewTextV3Writer(TextV3WriterOptions{
			StorePositions:                true,
			CompressPositionsChunkedMinLZ: !bitPack,
			CompressPositionsBitPack256:   bitPack,
			FooterMinDocFreq:              1024,
		})
		for d := 0; d < numDocs; d++ {
			// Deterministic high-entropy pseudo-random positions per doc so MinLZ
			// cannot collapse constant synthetic deltas.
			h := uint32(d)*2654435761 ^ uint32(d>>7)
			pos := int(h & 0x3FF) // 0..1023
			toks := make([]TextToken, 0, 29)
			for r := 0; r < 7; r++ {
				h = h*1664525 + 1013904223
				pos += 5 + int((h>>16)&0x1FF)
				toks = append(toks,
					TextToken{Term: "failed", Position: pos},
					TextToken{Term: "to", Position: pos + 1},
					TextToken{Term: "place", Position: pos + 2},
					TextToken{Term: "order", Position: pos + 3},
				)
			}
			inStride := d % strideDocs
			if inStride < burstDocs {
				toks = append(toks, TextToken{Term: "charge", Position: pos + 10})
			}
			if err := w.AddTokens(uint32(d), toks); err != nil {
				t.Fatalf("AddTokens(%d): %v", d, err)
			}
		}
		var buf bytes.Buffer
		if _, err := w.WriteTo(&buf); err != nil {
			t.Fatalf("WriteTo: %v", err)
		}
		return buf.Bytes()
	}

	cmlzRaw := build(false)
	bpRaw := build(true)

	cmlzTracker := &bp256CountingReaderAt{ra: bytes.NewReader(cmlzRaw)}
	rCMLZ, err := OpenTextV3Reader(cmlzTracker, int64(len(cmlzRaw)))
	if err != nil {
		t.Fatalf("open cmlz: %v", err)
	}
	cmlzTracker.posStart = int64(rCMLZ.positionsOff)
	cmlzTracker.posEnd = int64(rCMLZ.lexiconOff)

	bpTracker := &bp256CountingReaderAt{ra: bytes.NewReader(bpRaw)}
	rBP, err := OpenTextV3Reader(bpTracker, int64(len(bpRaw)))
	if err != nil {
		t.Fatalf("open bp: %v", err)
	}
	bpTracker.posStart = int64(rBP.positionsOff)
	bpTracker.posEnd = int64(rBP.lexiconOff)

	query := TextV3And(TextV3Phrase([]string{"failed", "to", "place", "order"}, 0), TextV3Term("charge"))

	cmlzTracker.reset()
	gotCMLZCount, err := rCMLZ.CountWithOptions(query, TextV3ExecOptions{})
	if err != nil {
		t.Fatalf("cmlz CountWithOptions: %v", err)
	}
	cmlzPosBytes := cmlzTracker.posBytes.Load()

	bpTracker.reset()
	gotBPCount, err := rBP.CountWithOptions(query, TextV3ExecOptions{})
	if err != nil {
		t.Fatalf("bp CountWithOptions: %v", err)
	}
	bpPosBytes := bpTracker.posBytes.Load()

	wantMatches := uint64((numDocs / strideDocs) * burstDocs)
	if gotCMLZCount != wantMatches || gotBPCount != wantMatches {
		t.Fatalf("match mismatch: cmlz=%d bp=%d want=%d", gotCMLZCount, gotBPCount, wantMatches)
	}
	if bpPosBytes <= 0 || cmlzPosBytes <= 0 {
		t.Fatalf("expected positive position reads: cmlz=%d bp=%d", cmlzPosBytes, bpPosBytes)
	}
	ratio := float64(cmlzPosBytes) / float64(bpPosBytes)
	t.Logf("65536-doc 2%% AND phrase selective skipping: ChunkedMinLZ=%d B, BitPack256=%d B (%.2fx fewer position bytes)", cmlzPosBytes, bpPosBytes, ratio)
	if ratio < 5.0 {
		t.Fatalf("expected BitPack256 to read >= 5x fewer position bytes than ChunkedMinLZ, got %.2fx (cmlz=%d bp=%d)", ratio, cmlzPosBytes, bpPosBytes)
	}
}

func TestTextV3BitPack256CorruptAndRace(t *testing.T) {
	t.Run("CorruptHeadersAndChunks", func(t *testing.T) {
		// 1. Truncated term header.
		if _, _, err := parseTextV3BitPack256Header([]byte{textV3PosCodecBitPack256, 1, 0, 0}, 10, 10); !errors.Is(err, ErrTextV3Corrupt) {
			t.Fatalf("truncated header: got %v, want ErrTextV3Corrupt", err)
		}
		// 2. Wrong codec tag.
		if _, _, err := parseTextV3BitPack256Header([]byte{textV3PosCodecChunkedMinLZ, 1, 0, 0, 0, 0, 0}, 10, 7); !errors.Is(err, ErrTextV3Corrupt) {
			t.Fatalf("wrong codec tag: got %v, want ErrTextV3Corrupt", err)
		}
		// 3. numChunks mismatch.
		if _, _, err := parseTextV3BitPack256Header([]byte{textV3PosCodecBitPack256, 2, 0, 0, 0, 0, 0}, 10, 7); !errors.Is(err, ErrTextV3Corrupt) {
			t.Fatalf("numChunks mismatch: got %v, want ErrTextV3Corrupt", err)
		}
		// 4. Non-monotonic chunkEndOffs.
		hdrNonMono := make([]byte, 5+8)
		hdrNonMono[0] = textV3PosCodecBitPack256
		binary.LittleEndian.PutUint32(hdrNonMono[1:5], 2)
		binary.LittleEndian.PutUint32(hdrNonMono[5:9], 10)
		binary.LittleEndian.PutUint32(hdrNonMono[9:13], 10) // not strictly increasing
		if _, _, err := parseTextV3BitPack256Header(hdrNonMono, 300, 13+10); !errors.Is(err, ErrTextV3Corrupt) {
			t.Fatalf("non-monotonic chunkEndOffs: got %v, want ErrTextV3Corrupt", err)
		}
		// 5. Final chunkEndOff != dataLen.
		hdrBadFinal := make([]byte, 5+8)
		hdrBadFinal[0] = textV3PosCodecBitPack256
		binary.LittleEndian.PutUint32(hdrBadFinal[1:5], 2)
		binary.LittleEndian.PutUint32(hdrBadFinal[5:9], 4)
		binary.LittleEndian.PutUint32(hdrBadFinal[9:13], 8)
		if _, _, err := parseTextV3BitPack256Header(hdrBadFinal, 300, 13+12); !errors.Is(err, ErrTextV3Corrupt) {
			t.Fatalf("bad final end offset: got %v, want ErrTextV3Corrupt", err)
		}
		// 6. Truncated chunk header (< 2 bytes).
		if _, err := decodeTextV3BitPack256Chunk([]byte{0}, 1); !errors.Is(err, ErrTextV3Corrupt) {
			t.Fatalf("truncated chunk header: got %v, want ErrTextV3Corrupt", err)
		}
		// 7. Invalid countBits > 32 or posBits > 32.
		if _, err := decodeTextV3BitPack256Chunk([]byte{33, 0}, 1); !errors.Is(err, ErrTextV3Corrupt) {
			t.Fatalf("countBits > 32: got %v, want ErrTextV3Corrupt", err)
		}
		if _, err := decodeTextV3BitPack256Chunk([]byte{0, 33}, 1); !errors.Is(err, ErrTextV3Corrupt) {
			t.Fatalf("posBits > 32: got %v, want ErrTextV3Corrupt", err)
		}
		// 8. Truncated payload for countBits == 0.
		if _, err := decodeTextV3BitPack256Chunk([]byte{0, 8, 1, 2}, 4); !errors.Is(err, ErrTextV3Corrupt) {
			t.Fatalf("truncated countBits==0 payload: got %v, want ErrTextV3Corrupt", err)
		}
		// 9. Truncated counts for countBits > 0.
		if _, err := decodeTextV3BitPack256Chunk([]byte{8, 8, 1}, 4); !errors.Is(err, ErrTextV3Corrupt) {
			t.Fatalf("truncated counts payload: got %v, want ErrTextV3Corrupt", err)
		}
		// 10. Truncated positions for countBits > 0.
		if _, err := decodeTextV3BitPack256Chunk([]byte{8, 8, 1, 0, 10}, 2); !errors.Is(err, ErrTextV3Corrupt) {
			// counts: doc0=2, doc1=1 => totalPos=3 => need 3 bytes of positions, only 1 given.
			t.Fatalf("truncated positions payload: got %v, want ErrTextV3Corrupt", err)
		}
		// 11. uint32 position overflow during prefix sum.
		overChunk := make([]byte, 2+1+8)
		overChunk[0] = 1  // countBits = 1
		overChunk[1] = 32 // posBits = 32
		overChunk[2] = 1  // doc0 count = 1 + 1 = 2
		binary.LittleEndian.PutUint32(overChunk[3:7], math.MaxUint32)
		binary.LittleEndian.PutUint32(overChunk[7:11], 1) // MaxUint32 + 1 overflows uint32!
		ch, err := decodeTextV3BitPack256Chunk(overChunk, 1)
		if err != nil {
			t.Fatalf("unexpected chunk header error: %v", err)
		}
		it := &TextV3PositionIter{
			chunked:        true,
			bitPack256:     true,
			bpDecodedChunk: -1,
			numChunks:      1,
			docCount:       1,
			bpChunks:       []textV3BitPack256Chunk{ch},
			curBlock:       -1,
			curInBlock:     -1,
			curDocIndex:    -1,
		}
		if _, err := it.SeekDoc(0); !errors.Is(err, ErrTextV3Corrupt) {
			t.Fatalf("position overflow: got %v, want ErrTextV3Corrupt", err)
		}
	})

	t.Run("ConcurrentReadsRace", func(t *testing.T) {
		const numDocs = 2048
		docs := make([][]TextToken, numDocs)
		for d := 0; d < numDocs; d++ {
			toks := []TextToken{
				{Term: "failed", Position: d % 10},
				{Term: "to", Position: (d % 10) + 1},
				{Term: "place", Position: (d % 10) + 2},
				{Term: "order", Position: (d % 10) + 3},
			}
			if d%4 == 0 {
				toks = append(toks, TextToken{Term: "order", Position: (d % 10) + 10})
			}
			docs[d] = toks
		}
		raw := buildTextV3AssetWithTokens(t, TextV3WriterOptions{
			StorePositions:              true,
			CompressPositionsBitPack256: true,
		}, docs)
		r, err := OpenTextV3Reader(bytes.NewReader(raw), int64(len(raw)))
		if err != nil {
			t.Fatalf("OpenTextV3Reader: %v", err)
		}

		q := TextV3Phrase([]string{"failed", "to", "place", "order"}, 0)
		var wg sync.WaitGroup
		errs := make(chan error, 16)
		for g := 0; g < 16; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for iter := 0; iter < 5; iter++ {
					got, err := bp256EvalDocs(r, q)
					if err != nil {
						errs <- err
						return
					}
					if len(got) != numDocs {
						errs <- fmt.Errorf("got %d matches want %d", len(got), numDocs)
						return
					}
				}
			}()
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Fatalf("concurrent race error: %v", err)
		}
	})
}

func BenchmarkTextV3BitPack256VsChunkedMinLZ(b *testing.B) {
	const numDocs = 65536
	buildCorpus := func(multiPos bool, bitPack bool) ([]byte, *TextV3Reader) {
		w := NewTextV3Writer(TextV3WriterOptions{
			StorePositions:                true,
			CompressPositionsChunkedMinLZ: !bitPack,
			CompressPositionsBitPack256:   bitPack,
			FooterMinDocFreq:              1024,
		})
		for d := 0; d < numDocs; d++ {
			base := (d * 13) % 64
			toks := []TextToken{
				{Term: "failed", Position: base},
				{Term: "to", Position: base + 1},
				{Term: "place", Position: base + 2},
				{Term: "order", Position: base + 3},
			}
			if multiPos && d%4 == 0 {
				toks = append(toks,
					TextToken{Term: "failed", Position: base + 20},
					TextToken{Term: "order", Position: base + 23},
				)
			}
			if d%16 == 0 {
				toks = append(toks, TextToken{Term: "charge", Position: base + 30})
			}
			if err := w.AddTokens(uint32(d), toks); err != nil {
				b.Fatalf("AddTokens(%d): %v", d, err)
			}
		}
		var buf bytes.Buffer
		if _, err := w.WriteTo(&buf); err != nil {
			b.Fatalf("WriteTo: %v", err)
		}
		raw := buf.Bytes()
		r, err := OpenTextV3Reader(bytes.NewReader(raw), int64(len(raw)))
		if err != nil {
			b.Fatalf("OpenTextV3Reader: %v", err)
		}
		return raw, r
	}

	for _, codec := range []struct {
		name    string
		bitPack bool
	}{
		{"ChunkedMinLZ", false},
		{"BitPack256", true},
	} {
		_, rSingle := buildCorpus(false, codec.bitPack)
		_, rMulti := buildCorpus(true, codec.bitPack)

		b.Run("SeekDoc_SinglePos/"+codec.name, func(b *testing.B) {
			info, ok, err := rSingle.LookupTerm("failed")
			if err != nil || !ok {
				b.Fatalf("LookupTerm: %v %v", ok, err)
			}
			it, err := rSingle.ReadPositions(info)
			if err != nil {
				b.Fatalf("ReadPositions: %v", err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			var sink uint32
			for i := 0; i < b.N; i++ {
				pos, err := it.SeekDoc(i & (numDocs - 1))
				if err != nil {
					b.Fatal(err)
				}
				sink += pos[0]
			}
			_ = sink
			b.ReportMetric(float64(rSingle.positionsLen), "pos_bytes")
		})

		b.Run("SeekDoc_MultiPos/"+codec.name, func(b *testing.B) {
			info, ok, err := rMulti.LookupTerm("failed")
			if err != nil || !ok {
				b.Fatalf("LookupTerm: %v %v", ok, err)
			}
			it, err := rMulti.ReadPositions(info)
			if err != nil {
				b.Fatalf("ReadPositions: %v", err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			var sink uint32
			for i := 0; i < b.N; i++ {
				pos, err := it.SeekDoc(i & (numDocs - 1))
				if err != nil {
					b.Fatal(err)
				}
				sink += pos[0]
			}
			_ = sink
			b.ReportMetric(float64(rMulti.positionsLen), "pos_bytes")
		})

		b.Run("PhraseEval_Q11/"+codec.name, func(b *testing.B) {
			q := TextV3Phrase([]string{"failed", "to", "place", "order"}, 0)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				got, err := rSingle.CountWithOptions(q, TextV3ExecOptions{})
				if err != nil {
					b.Fatal(err)
				}
				if got != numDocs {
					b.Fatalf("got %d want %d", got, numDocs)
				}
			}
			b.ReportMetric(float64(rSingle.positionsLen), "pos_bytes")
		})

		b.Run("PhraseAndEval_Q15/"+codec.name, func(b *testing.B) {
			q := TextV3And(TextV3Phrase([]string{"failed", "to", "place", "order"}, 0), TextV3Term("charge"))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				got, err := rSingle.CountWithOptions(q, TextV3ExecOptions{})
				if err != nil {
					b.Fatal(err)
				}
				if got != numDocs/16 {
					b.Fatalf("got %d want %d", got, numDocs/16)
				}
			}
			b.ReportMetric(float64(rSingle.positionsLen), "pos_bytes")
		})
	}
}
