package zlite

import (
	"encoding/binary"
	"math/bits"

	"github.com/snissn/compress/huff0"
)

// Encode compresses src using Proposal B (ZLite) with optional dictionary dict.
// The output overwrites dst from index 0 (reusing dst's backing array when its
// capacity is sufficient) and is returned. Passing dict == nil performs
// dictionary-free ZLite compression.
func Encode(dst, src []byte, dict *Dict) []byte {
	sc := getScratch()
	out := EncodeWithScratch(dst, src, dict, sc)
	putScratch(sc)
	return out
}

// EncodeWithScratch is identical to Encode but uses the caller-provided Scratch
// to achieve zero heap allocations in steady-state encoding loops.
func EncodeWithScratch(dst, src []byte, dict *Dict, sc *Scratch) []byte {
	dst = dst[:0]
	rawLen := len(src)

	// Tiny or oversized blocks emit directly as raw.
	if rawLen < 16 || rawLen > MaxBlockSize {
		return appendRawBlock(dst, src)
	}

	if sc == nil {
		sc = &Scratch{}
	}

	// Stage 1: Fast LZ77 split into literal stream (sc.litBuf) + byte-aligned
	// token stream (sc.seqBuf).
	if cap(sc.litBuf) < rawLen {
		sc.litBuf = make([]byte, 0, rawLen)
	}
	sc.litBuf = sc.litBuf[:0]
	if cap(sc.seqBuf) < rawLen/2+64 {
		sc.seqBuf = make([]byte, 0, rawLen/2+64)
	}
	sc.seqBuf = sc.seqBuf[:0]

	encodeLZ77(src, dict, sc)

	lits := sc.litBuf
	seqs := sc.seqBuf
	litLen := len(lits)

	// Stage 2: Optionally compress literals with <=8-bit 4X Huffman.
	mode := byte(modeSplitRawLit)
	litPayload := lits

	if dict != nil && dict.hasHuff && litLen >= minDictHuffLitLen {
		if compLit, ok := compressLitsDictHuff4X(lits, dict, sc); ok && len(compLit)+2 < litLen {
			mode = modeSplitDictHuff4X
			litPayload = compLit
		}
	} else if dict == nil && litLen >= minInlineHuffLitLen {
		if compLit, ok := compressLitsInlineHuff4X(lits, sc); ok && len(compLit)+2 < litLen {
			mode = modeSplitInlineHuff4X
			litPayload = compLit
		}
	}

	// Stage 3: Emit header + litPayload + seqs, falling back to raw if no savings.
	var hdrBuf [1 + 3*binary.MaxVarintLen64]byte
	flags := mode
	if dict != nil {
		flags |= flagHasDict
	}
	hdrLen := 1
	hdrBuf[0] = flags
	hdrLen += binary.PutUvarint(hdrBuf[hdrLen:], uint64(rawLen))
	hdrLen += binary.PutUvarint(hdrBuf[hdrLen:], uint64(litLen))
	if mode != modeSplitRawLit {
		hdrLen += binary.PutUvarint(hdrBuf[hdrLen:], uint64(len(litPayload)))
	}

	totalLen := hdrLen + len(litPayload) + len(seqs)
	if totalLen >= rawLen {
		return appendRawBlock(dst, src)
	}

	if cap(dst) < totalLen {
		dst = make([]byte, 0, totalLen)
	}
	dst = append(dst, hdrBuf[:hdrLen]...)
	dst = append(dst, litPayload...)
	dst = append(dst, seqs...)
	return dst
}

func appendRawBlock(dst, src []byte) []byte {
	var hdr [1 + binary.MaxVarintLen64]byte
	hdr[0] = modeRaw
	n := 1 + binary.PutUvarint(hdr[1:], uint64(len(src)))
	need := n + len(src)
	if cap(dst) < need {
		dst = make([]byte, 0, need)
	}
	dst = append(dst, hdr[:n]...)
	dst = append(dst, src...)
	return dst
}

func compressLitsDictHuff4X(lits []byte, dict *Dict, sc *Scratch) ([]byte, bool) {
	hs := sc.huffEnc
	if hs == nil {
		hs = &huff0.Scratch{}
		sc.huffEnc = hs
	}
	if sc.huffEncDict != dict {
		hs.TransferCTable(dict.huffTemplate)
		sc.huffEncDict = dict
	}
	hs.TableLog = huffTableLog
	hs.Reuse = huff0.ReusePolicyMust
	hs.WantLogLess = 0
	out, reused, err := huff0.Compress4X(lits, hs)
	if err != nil || !reused || len(out) >= len(lits) {
		return nil, false
	}
	return out, true
}

func compressLitsInlineHuff4X(lits []byte, sc *Scratch) ([]byte, bool) {
	hs := sc.huffEnc
	if hs == nil {
		hs = &huff0.Scratch{}
		sc.huffEnc = hs
	}
	sc.huffEncDict = nil
	hs.TableLog = huffTableLog
	hs.Reuse = huff0.ReusePolicyNone
	hs.WantLogLess = 0
	out, _, err := huff0.Compress4X(lits, hs)
	if err != nil || len(out) >= len(lits) {
		return nil, false
	}
	return out, true
}

// encodeLZ77 splits src into sc.litBuf (literal bytes) and sc.seqBuf (1-byte
// byte-aligned repeat-offset LZ77 tokens).
func encodeLZ77(src []byte, dict *Dict, sc *Scratch) {
	srcLen := len(src)
	if srcLen < minMatch+1 {
		sc.litBuf = append(sc.litBuf, src...)
		return
	}

	genHi := sc.nextGen()
	table := &sc.table
	lits := sc.litBuf
	seqs := sc.seqBuf

	var dictHist []byte
	var dictHistLen int
	var dictTable *[dictTableSize][4]uint32
	if dict != nil && len(dict.hist) >= minMatch {
		dictHist = dict.hist
		dictHistLen = len(dictHist)
		dictTable = &dict.table
	}

	rep0 := initRep0
	rep1 := initRep1

	nextEmit := 0
	s := 0
	sLimit := srcLen - minMatch

	for s <= sLimit {
		cv := load32(src, s)

		// Fast repeat-offset 0 / 1 check (1-byte token when it hits!).
		if s > 0 && rep0 <= s && load32(src, s-rep0) == cv {
			cand := s - rep0
			ml := minMatch + extendMatch(src[s+minMatch:], src[cand+minMatch:])
			ll := s - nextEmit
			if ll > 0 {
				lits = append(lits, src[nextEmit:s]...)
			}
			seqs = appendSeq(seqs, ll, ml, rep0, &rep0, &rep1)
			s += ml
			nextEmit = s
			if s <= sLimit {
				h := hash4(load32(src, s-2)) & encTableMask
				table[h] = genHi | uint64(s-2)
			}
			continue
		}
		if s > 0 && rep1 <= s && load32(src, s-rep1) == cv {
			cand := s - rep1
			ml := minMatch + extendMatch(src[s+minMatch:], src[cand+minMatch:])
			ll := s - nextEmit
			if ll > 0 {
				lits = append(lits, src[nextEmit:s]...)
			}
			seqs = appendSeq(seqs, ll, ml, rep1, &rep0, &rep1)
			s += ml
			nextEmit = s
			if s <= sLimit {
				h := hash4(load32(src, s-2)) & encTableMask
				table[h] = genHi | uint64(s-2)
			}
			continue
		}

		// Local hash probe.
		h := hash4(cv)
		encSlot := h & encTableMask
		entry := table[encSlot]
		table[encSlot] = genHi | uint64(s)

		bestLen := 0
		bestOff := 0
		bestStart := s

		if entry>>32 == uint64(sc.gen) {
			cand := int(uint32(entry))
			off := s - cand
			if off > 0 && off <= MaxOffset && load32(src, cand) == cv {
				// Extend backward into unmatched literals.
				ms, mc := s, cand
				for ms > nextEmit && mc > 0 && src[ms-1] == src[mc-1] {
					ms--
					mc--
				}
				ml := (s - ms) + minMatch + extendMatch(src[s+minMatch:], src[cand+minMatch:])
				bestLen = ml
				bestOff = off
				bestStart = ms
			}
		}

		// Dictionary 4-way associative probe (when no local match or local match is short).
		if dictTable != nil && bestLen < 24 {
			bucket := dictTable[h&dictTableMask]
			for k := 0; k < 4; k++ {
				pos1 := bucket[k]
				if pos1 == 0 {
					break
				}
				dPos := int(pos1 - 1)
				if load32(dictHist, dPos) != cv {
					continue
				}
				off := (dictHistLen - dPos) + s
				if off > MaxOffset {
					continue
				}
				ms, md := s, dPos
				for ms > nextEmit && md > 0 && src[ms-1] == dictHist[md-1] {
					ms--
					md--
				}
				ml := (s - ms) + minMatch + extendMatch(src[s+minMatch:], dictHist[dPos+minMatch:])
				if ml > bestLen {
					bestLen = ml
					bestOff = off
					bestStart = ms
				}
			}
		}

		if bestLen < minMatch {
			// Skip-step acceleration through incompressible literal runs.
			s += 1 + (s-nextEmit)>>6
			continue
		}

		// Emit literals preceding the match + sequence token.
		ll := bestStart - nextEmit
		if ll > 0 {
			lits = append(lits, src[nextEmit:bestStart]...)
		}
		seqs = appendSeq(seqs, ll, bestLen, bestOff, &rep0, &rep1)

		s = bestStart + bestLen
		nextEmit = s

		// Seed local hash table near the end of the match for chained matches.
		if s <= sLimit && s >= 2 {
			p := s - 2
			table[hash4(load32(src, p))&encTableMask] = genHi | uint64(p)
		}
	}

	// Trailing literals (implicitly decoded after the last sequence token).
	if nextEmit < srcLen {
		lits = append(lits, src[nextEmit:]...)
	}

	sc.litBuf = lits
	sc.seqBuf = seqs
}

// extendMatch returns the number of matching leading bytes between a and b.
func extendMatch(a, b []byte) int {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	i := 0
	for i+8 <= n {
		diff := load64(a, i) ^ load64(b, i)
		if diff != 0 {
			return i + bits.TrailingZeros64(diff)>>3
		}
		i += 8
	}
	for i < n && a[i] == b[i] {
		i++
	}
	return i
}

// appendSeq encodes one byte-aligned sequence token:
//
//	[litLen:3][matchLen:2][offsetMode:3]
//
// followed by optional extended litLen, optional extended matchLen, and 0..3 offset bytes.
func appendSeq(dst []byte, ll, ml, off int, rep0, rep1 *int) []byte {
	var litCode byte
	if ll < 7 {
		litCode = byte(ll)
	} else {
		litCode = 7
	}

	ml4 := ml - minMatch
	var matchCode byte
	if ml4 < 3 {
		matchCode = byte(ml4)
	} else {
		matchCode = 3
	}

	var offMode byte
	switch {
	case off == *rep0:
		offMode = offModeRep0
	case off == *rep1:
		offMode = offModeRep1
		*rep1 = *rep0
		*rep0 = off
	case off <= 1024:
		offMode = offModeShort + byte((off-1)>>8)
		*rep1 = *rep0
		*rep0 = off
	case off <= 65536:
		offMode = offMode16
		*rep1 = *rep0
		*rep0 = off
	default:
		offMode = offMode24
		*rep1 = *rep0
		*rep0 = off
	}

	dst = append(dst, (litCode<<5)|(matchCode<<3)|offMode)

	if litCode == 7 {
		ext := ll - 7
		if ext < 255 {
			dst = append(dst, byte(ext))
		} else {
			dst = append(dst, 255)
			dst = appendUvarint(dst, uint64(ext-255))
		}
	}

	if matchCode == 3 {
		ext := ml4 - 3
		if ext < 255 {
			dst = append(dst, byte(ext))
		} else {
			dst = append(dst, 255)
			dst = appendUvarint(dst, uint64(ext-255))
		}
	}

	switch offMode {
	case offModeRep0, offModeRep1:
		// 0 extra bytes
	case offMode16:
		v := uint16(off - 1)
		dst = append(dst, byte(v), byte(v>>8))
	case offMode24:
		v := uint32(off - 1)
		dst = append(dst, byte(v), byte(v>>8), byte(v>>16))
	default:
		// offModeShort..offModeShort+3 (10-bit offset)
		dst = append(dst, byte(off-1))
	}

	return dst
}
