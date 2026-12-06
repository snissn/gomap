package zlite

import (
	"encoding/binary"

	"github.com/snissn/compress/huff0"
)

// Decode decompresses a ZLite-encoded block produced by Encode using the same
// optional dictionary dict. The decoded payload overwrites dst from index 0
// (reusing dst's backing array when its capacity is sufficient).
//
// Decode is strictly fail-closed on truncated, corrupt, or overflowing inputs
// and never panics.
func Decode(dst, src []byte, dict *Dict) ([]byte, error) {
	sc := getScratch()
	out, err := DecodeWithScratch(dst, src, dict, sc)
	putScratch(sc)
	return out, err
}

// DecodeWithScratch is identical to Decode but uses the caller-provided Scratch
// to achieve zero heap allocations in steady-state decoding loops (when dst has
// sufficient capacity).
func DecodeWithScratch(dst, src []byte, dict *Dict, sc *Scratch) ([]byte, error) {
	if len(src) < 2 {
		return nil, ErrCorrupt
	}

	flags := src[0]
	if flags&^byte(flagMask) != 0 {
		return nil, ErrCorrupt
	}
	mode := flags & modeMask
	hasDictFlag := (flags & flagHasDict) != 0

	if hasDictFlag && dict == nil {
		return nil, ErrMissingDict
	}
	if mode == modeSplitDictHuff4X && (dict == nil || !dict.hasHuff) {
		return nil, ErrMissingDict
	}

	pos := 1
	rawLenU64, n, ok := readUvarint(src[pos:])
	if !ok {
		return nil, ErrCorrupt
	}
	pos += n

	// Fast path: raw uncompressed block. Raw blocks carry no expansion ratio,
	// so any size whose payload is actually present in src is safe to decode
	// (matching Encode's raw fallback for inputs > MaxBlockSize).
	if mode == modeRaw {
		if rawLenU64 != uint64(len(src)-pos) {
			if rawLenU64 > MaxBlockSize {
				return nil, ErrBlockTooLarge
			}
			return nil, ErrCorrupt
		}
		rawLen := int(rawLenU64)
		if cap(dst) < rawLen {
			dst = make([]byte, rawLen)
		} else {
			dst = dst[:rawLen]
		}
		copy(dst, src[pos:])
		return dst, nil
	}

	if rawLenU64 > MaxBlockSize {
		return nil, ErrBlockTooLarge
	}
	rawLen := int(rawLenU64)

	// Read literal stream length.
	litLenU64, n, ok := readUvarint(src[pos:])
	if !ok || litLenU64 > rawLenU64 {
		return nil, ErrCorrupt
	}
	pos += n
	litLen := int(litLenU64)

	// Stage 1: Obtain decoded literals slice (zero-copy for raw literals,
	// ASM-backed <=8-bit 4X Huffman decode for compressed literals).
	var lits []byte
	var seq []byte

	switch mode {
	case modeSplitRawLit:
		if len(src)-pos < litLen {
			return nil, ErrCorrupt
		}
		lits = src[pos : pos+litLen]
		seq = src[pos+litLen:]

	case modeSplitDictHuff4X:
		litCompLenU64, n, ok := readUvarint(src[pos:])
		if !ok || litCompLenU64 > uint64(len(src)-pos-n) {
			return nil, ErrCorrupt
		}
		pos += n
		litCompLen := int(litCompLenU64)
		litComp := src[pos : pos+litCompLen]
		seq = src[pos+litCompLen:]

		if litLen == 0 {
			if litCompLen != 0 {
				return nil, ErrCorrupt
			}
			lits = nil
		} else {
			if sc == nil {
				sc = &Scratch{}
			}
			if cap(sc.litBuf) < litLen {
				sc.litBuf = make([]byte, litLen)
			}
			// huff0.Decoder.Decompress4X requires cap(dst) == exact decoded length.
			var err error
			lits, err = dict.huffDec.Decompress4X(sc.litBuf[:0:litLen], litComp)
			if err != nil || len(lits) != litLen {
				return nil, ErrCorrupt
			}
		}

	case modeSplitInlineHuff4X:
		litCompLenU64, n, ok := readUvarint(src[pos:])
		if !ok || litCompLenU64 > uint64(len(src)-pos-n) {
			return nil, ErrCorrupt
		}
		pos += n
		litCompLen := int(litCompLenU64)
		litComp := src[pos : pos+litCompLen]
		seq = src[pos+litCompLen:]

		if litLen == 0 {
			if litCompLen != 0 {
				return nil, ErrCorrupt
			}
			lits = nil
		} else {
			if sc == nil {
				sc = &Scratch{}
			}
			if sc.huffDec == nil {
				sc.huffDec = &huff0.Scratch{}
			}
			sc.huffDec.MaxDecodedSize = litLen
			huffSc, remain, err := huff0.ReadTable(litComp, sc.huffDec)
			if err != nil {
				return nil, ErrCorrupt
			}
			sc.huffDec = huffSc
			if cap(sc.litBuf) < litLen {
				sc.litBuf = make([]byte, litLen)
			}
			lits, err = huffSc.Decoder().Decompress4X(sc.litBuf[:0:litLen], remain)
			if err != nil || len(lits) != litLen {
				return nil, ErrCorrupt
			}
		}

	default:
		return nil, ErrCorrupt
	}

	// Stage 2: Execute byte-aligned LZ77 sequence stream (zero FSE!).
	var out []byte
	if cap(dst) < rawLen {
		out = make([]byte, rawLen)
	} else {
		out = dst[:rawLen]
	}

	var hist []byte
	var histLen int
	if dict != nil {
		hist = dict.hist
		histLen = len(hist)
	}

	rep0 := initRep0
	rep1 := initRep1
	outPos := 0
	litPos := 0
	seqPos := 0
	seqLen := len(seq)

	for seqPos < seqLen {
		tok := seq[seqPos]
		seqPos++

		// Decode literal length.
		ll := int(tok >> 5)
		if ll == 7 {
			if seqPos >= seqLen {
				return nil, ErrCorrupt
			}
			b := seq[seqPos]
			seqPos++
			ll += int(b)
			if b == 255 {
				ext, n, ok := readUvarint(seq[seqPos:])
				if !ok || ext > uint64(rawLen) {
					return nil, ErrCorrupt
				}
				seqPos += n
				ll += int(ext)
			}
		}

		// Decode match length.
		ml := int((tok>>3)&3) + minMatch
		if ml == 7 {
			if seqPos >= seqLen {
				return nil, ErrCorrupt
			}
			b := seq[seqPos]
			seqPos++
			ml += int(b)
			if b == 255 {
				ext, n, ok := readUvarint(seq[seqPos:])
				if !ok || ext > uint64(rawLen) {
					return nil, ErrCorrupt
				}
				seqPos += n
				ml += int(ext)
			}
		}

		// Decode offset.
		var off int
		offMode := tok & 7
		switch offMode {
		case offModeRep0:
			off = rep0
		case offModeRep1:
			off = rep1
			rep1 = rep0
			rep0 = off
		case offMode16:
			if seqPos+2 > seqLen {
				return nil, ErrCorrupt
			}
			off = int(binary.LittleEndian.Uint16(seq[seqPos:])) + 1
			seqPos += 2
			rep1 = rep0
			rep0 = off
		case offMode24:
			if seqPos+3 > seqLen {
				return nil, ErrCorrupt
			}
			off = (int(seq[seqPos]) | int(seq[seqPos+1])<<8 | int(seq[seqPos+2])<<16) + 1
			seqPos += 3
			rep1 = rep0
			rep0 = off
		default:
			// offModeShort..offModeShort+3: 10-bit offset 1..1024.
			if seqPos >= seqLen {
				return nil, ErrCorrupt
			}
			off = (int(offMode-offModeShort)<<8 | int(seq[seqPos])) + 1
			seqPos++
			rep1 = rep0
			rep0 = off
		}

		// Bounds-check literals and copy.
		if ll > litLen-litPos || ll > rawLen-outPos {
			return nil, ErrCorrupt
		}
		if ll > 0 {
			if ll <= 16 && outPos+16 <= rawLen && litPos+16 <= litLen {
				binary.LittleEndian.PutUint64(out[outPos:], binary.LittleEndian.Uint64(lits[litPos:]))
				if ll > 8 {
					binary.LittleEndian.PutUint64(out[outPos+8:], binary.LittleEndian.Uint64(lits[litPos+8:]))
				}
			} else {
				copy(out[outPos:outPos+ll], lits[litPos:litPos+ll])
			}
			outPos += ll
			litPos += ll
		}

		// Bounds-check match and copy.
		if ml > rawLen-outPos {
			return nil, ErrCorrupt
		}
		if off <= 0 || off > outPos+histLen {
			return nil, ErrCorrupt
		}

		if off <= outPos {
			// Local match inside out.
			srcPos := outPos - off
			if off >= 8 {
				if ml <= 16 && outPos+16 <= rawLen {
					binary.LittleEndian.PutUint64(out[outPos:], binary.LittleEndian.Uint64(out[srcPos:]))
					if ml > 8 {
						binary.LittleEndian.PutUint64(out[outPos+8:], binary.LittleEndian.Uint64(out[srcPos+8:]))
					}
				} else if off >= ml {
					copy(out[outPos:outPos+ml], out[srcPos:srcPos+ml])
				} else {
					rem := ml
					d, s := outPos, srcPos
					for rem >= 8 {
						binary.LittleEndian.PutUint64(out[d:], binary.LittleEndian.Uint64(out[s:]))
						d += 8
						s += 8
						rem -= 8
					}
					for rem > 0 {
						out[d] = out[s]
						d++
						s++
						rem--
					}
				}
			} else if off == 1 {
				b := out[srcPos]
				if ml >= 8 {
					v := uint64(b) * 0x0101010101010101
					rem := ml
					d := outPos
					for rem >= 8 {
						binary.LittleEndian.PutUint64(out[d:], v)
						d += 8
						rem -= 8
					}
					for rem > 0 {
						out[d] = b
						d++
						rem--
					}
				} else {
					for i := 0; i < ml; i++ {
						out[outPos+i] = b
					}
				}
			} else {
				for i := 0; i < ml; i++ {
					out[outPos+i] = out[srcPos+i]
				}
			}
		} else {
			// Dictionary match (starts in dict.hist, optionally continues into out[0:]).
			dictOff := off - outPos
			fromDict := ml
			if fromDict > dictOff {
				fromDict = dictOff
			}
			dStart := histLen - dictOff
			if fromDict <= 16 && outPos+16 <= rawLen && dStart+16 <= len(dict.histPadded) {
				binary.LittleEndian.PutUint64(out[outPos:], binary.LittleEndian.Uint64(dict.histPadded[dStart:]))
				if fromDict > 8 {
					binary.LittleEndian.PutUint64(out[outPos+8:], binary.LittleEndian.Uint64(dict.histPadded[dStart+8:]))
				}
			} else {
				copy(out[outPos:outPos+fromDict], hist[dStart:dStart+fromDict])
			}
			if fromDict < ml {
				rem := ml - fromDict
				dstStart := outPos + fromDict
				if off >= rem {
					copy(out[dstStart:dstStart+rem], out[:rem])
				} else {
					for i := 0; i < rem; i++ {
						out[dstStart+i] = out[i]
					}
				}
			}
		}
		outPos += ml
	}

	// Trailing literals must match remaining output length exactly.
	rem := litLen - litPos
	if rem != rawLen-outPos {
		return nil, ErrCorrupt
	}
	if rem > 0 {
		copy(out[outPos:], lits[litPos:])
	}

	return out, nil
}
