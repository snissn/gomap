package zlite

import (
	"errors"

	"github.com/snissn/compress/huff0"
)

// Dict holds a trained, immutable ZLite dictionary:
//   - Raw history tail (up to 64 KiB, padded with 16 zero bytes for fast loads)
//   - Pre-built 2-way associative hash table over the history (0-ns per-block setup)
//   - Pre-baked <=8-bit L1-hot huff0 CTable + stateless *huff0.Decoder
//
// Dict is immutable after creation and safe for concurrent use by any number of
// encoder and decoder goroutines.
type Dict struct {
	// hist is the raw history bytes (length <= MaxDictHistory).
	// histPadded has 16 extra zero bytes appended so 8B/16B match comparisons
	// never need bounds checks near the end of the history.
	hist       []byte
	histPadded []byte

	// 4-way associative hash table: stores 1-based positions into hist (0 = empty).
	// Slot 0 holds the most recent (closest to end of hist, smallest offset) position.
	table [dictTableSize][4]uint32

	// Pre-baked <=8-bit Huffman table (nil if corpus literals were incompressible).
	huffTableBytes []byte
	huffTemplate   *huff0.Scratch
	huffDec        *huff0.Decoder
	hasHuff        bool
}

// HistoryLen returns the raw history byte length of the dictionary.
func (d *Dict) HistoryLen() int {
	if d == nil {
		return 0
	}
	return len(d.hist)
}

// HasHuffman reports whether the dictionary carries a pre-baked <=8-bit Huffman table.
func (d *Dict) HasHuffman() bool {
	return d != nil && d.hasHuff
}

// TrainDict builds a ZLite dictionary from representative corpus samples.
// maxHistory controls the raw history size (clamped to [0, MaxDictHistory];
// values <= 0 default to MaxDictHistory).
func TrainDict(samples [][]byte, maxHistory int) (*Dict, error) {
	if maxHistory <= 0 || maxHistory > MaxDictHistory {
		maxHistory = MaxDictHistory
	}

	hist := buildDictHistory(samples, maxHistory)

	// Build a preliminary Dict with history + hash table so we can run the real
	// LZ77 matcher over training samples to collect the post-LZ77 literal histogram.
	d := &Dict{}
	d.initHistory(hist)

	// Collect post-LZ77 residual literal histogram across up to 256 samples.
	var litCount [256]uint32
	var rawSeen [256]bool
	sc := &Scratch{}
	step := 1
	if len(samples) > 256 {
		step = len(samples) / 256
	}
	totalLits := 0
	for i := 0; i < len(samples); i += step {
		s := samples[i]
		if len(s) == 0 {
			continue
		}
		for _, b := range s {
			rawSeen[b] = true
		}
		sc.litBuf = sc.litBuf[:0]
		sc.seqBuf = sc.seqBuf[:0]
		encodeLZ77(s, d, sc)
		for _, b := range sc.litBuf {
			litCount[b]++
		}
		totalLits += len(sc.litBuf)
	}

	// If LZ77 left very few literals, fall back to raw sample bytes.
	if totalLits < 256 {
		for i := 0; i < len(samples); i += step {
			for _, b := range samples[i] {
				litCount[b]++
				totalLits++
			}
		}
	}

	if totalLits >= 64 {
		// Smooth seen bytes and printable ASCII so a rare byte in a live record
		// does not force fallback to raw literals.
		for b := 0; b < 256; b++ {
			if rawSeen[b] && litCount[b] == 0 {
				litCount[b] = 1
			}
		}
		for b := byte(0x20); b <= 0x7E; b++ {
			if litCount[b] == 0 {
				litCount[b] = 1
			}
		}
		for _, b := range []byte{'\t', '\n', '\r'} {
			if litCount[b] == 0 {
				litCount[b] = 1
			}
		}

		hs := &huff0.Scratch{TableLog: huffTableLog}
		if err := hs.BuildCTable(&litCount); err == nil {
			if tblBytes, err := hs.AppendTable(nil); err == nil && len(tblBytes) > 0 {
				if err := d.initHuffman(tblBytes); err != nil {
					return nil, err
				}
			}
		}
	}

	return d, nil
}

// buildDictHistory constructs a history buffer up to maxHistory bytes from
// full, unchopped representative samples so long cross-record JSON/KV schema
// templates remain intact for long LZ77 matches.
func buildDictHistory(samples [][]byte, maxHistory int) []byte {
	if maxHistory == 0 || len(samples) == 0 {
		return nil
	}

	totalBytes := 0
	nonEmpty := 0
	for _, s := range samples {
		if len(s) > 0 {
			totalBytes += len(s)
			nonEmpty++
		}
	}
	if nonEmpty == 0 {
		return nil
	}

	out := make([]byte, 0, min(totalBytes, maxHistory))
	if totalBytes <= maxHistory {
		for _, s := range samples {
			if len(s) > 0 {
				out = append(out, s...)
			}
		}
		return out
	}

	// Strided sampling across the corpus for broad schema coverage while keeping
	// complete records intact at the tail (smallest LZ77 offsets).
	avgLen := max(1, totalBytes/nonEmpty)
	targetCount := max(1, maxHistory/avgLen)
	stride := max(1, len(samples)/targetCount)
	for offset := 0; offset < stride && len(out) < maxHistory; offset++ {
		for i := offset; i < len(samples) && len(out) < maxHistory; i += stride {
			s := samples[i]
			if len(s) == 0 {
				continue
			}
			rem := maxHistory - len(out)
			if len(s) > rem {
				out = append(out, s[len(s)-rem:]...)
			} else {
				out = append(out, s...)
			}
		}
	}
	return out
}

func (d *Dict) initHistory(hist []byte) {
	if len(hist) > MaxDictHistory {
		hist = hist[len(hist)-MaxDictHistory:]
	}
	d.histPadded = make([]byte, len(hist)+16)
	copy(d.histPadded, hist)
	d.hist = d.histPadded[:len(hist)]

	// Populate 4-way associative hash table forward so later positions (closer
	// to the end of hist, hence smaller offsets!) occupy slot 0.
	if len(d.hist) >= minMatch {
		limit := len(d.hist) - minMatch
		for i := 0; i <= limit; i++ {
			h := hash4(load32(d.hist, i)) & dictTableMask
			d.table[h][3] = d.table[h][2]
			d.table[h][2] = d.table[h][1]
			d.table[h][1] = d.table[h][0]
			d.table[h][0] = uint32(i + 1)
		}
	}
}

func (d *Dict) initHuffman(tblBytes []byte) error {
	cp := make([]byte, len(tblBytes))
	copy(cp, tblBytes)

	decScratch, remain, err := huff0.ReadTable(cp, nil)
	if err != nil {
		return err
	}
	if len(remain) != 0 {
		return ErrInvalidDict
	}
	d.huffTableBytes = cp
	d.huffTemplate = decScratch
	d.huffDec = decScratch.Decoder()
	d.hasHuff = true
	return nil
}

// MarshalBinary serializes the dictionary into a compact portable byte slice
// suitable for storage in TreeDB / dictdb.
func (d *Dict) MarshalBinary() ([]byte, error) {
	if d == nil {
		return nil, errors.New("zlite: cannot marshal nil Dict")
	}
	out := make([]byte, 0, 4+1+10+len(d.hist)+len(d.huffTableBytes))
	out = append(out, dictMagic...)
	var flags byte
	if d.hasHuff {
		flags |= 1
	}
	out = append(out, flags)
	out = appendUvarint(out, uint64(len(d.hist)))
	out = appendUvarint(out, uint64(len(d.huffTableBytes)))
	out = append(out, d.hist...)
	out = append(out, d.huffTableBytes...)
	return out, nil
}

// UnmarshalDict reconstructs an immutable Dict from bytes produced by MarshalBinary.
func UnmarshalDict(data []byte) (*Dict, error) {
	if len(data) < 5 || string(data[:4]) != dictMagic {
		return nil, ErrInvalidDict
	}
	flags := data[4]
	if flags&^byte(1) != 0 {
		return nil, ErrInvalidDict
	}
	pos := 5

	histLen, n, ok := readUvarint(data[pos:])
	if !ok || histLen > MaxDictHistory {
		return nil, ErrInvalidDict
	}
	pos += n

	huffLen, n, ok := readUvarint(data[pos:])
	if !ok || huffLen > 1024 {
		return nil, ErrInvalidDict
	}
	pos += n

	if uint64(len(data)-pos) != histLen+huffLen {
		return nil, ErrInvalidDict
	}

	d := &Dict{}
	d.initHistory(data[pos : pos+int(histLen)])
	pos += int(histLen)

	if flags&1 != 0 {
		if huffLen == 0 {
			return nil, ErrInvalidDict
		}
		if err := d.initHuffman(data[pos : pos+int(huffLen)]); err != nil {
			return nil, ErrInvalidDict
		}
	} else if huffLen != 0 {
		return nil, ErrInvalidDict
	}

	return d, nil
}
