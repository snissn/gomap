package typedcolumn

import (
	"encoding/binary"
	"errors"
	"fmt"
	"sort"
)

// FSSTEscape is the reserved escape code (255) followed by one literal byte.
const FSSTEscape byte = 255

// FSSTMaxSymbols is the maximum number of 1..8-byte symbols in an FSST table.
const FSSTMaxSymbols = 255

// FSSTTable holds up to 255 variable-length (1..8 byte) compression symbols
// (Boncz, Neumann, Leis, VLDB 2020). Code c < Count expands to Symbols[c][:Lens[c]];
// code 255 escapes the next literal byte.
type FSSTTable struct {
	Count   uint8
	Lens    [FSSTMaxSymbols]uint8
	Symbols [FSSTMaxSymbols][8]byte
}

// FSSTEncodeIndex is a compact (~0.5 KiB) first-byte lookup index for fast
// longest-match FSST encoding.
type FSSTEncodeIndex struct {
	start [256]uint8
	cnt   [256]uint8
	ids   [FSSTMaxSymbols]uint8
}

// BuildIndex builds a reusable encode index from t, grouping symbols by their
// first byte ordered longest-first.
func (t *FSSTTable) BuildIndex() FSSTEncodeIndex {
	var ix FSSTEncodeIndex
	if t == nil || t.Count == 0 {
		return ix
	}
	var buckets [256][]uint8
	for id := 0; id < int(t.Count); id++ {
		if t.Lens[id] == 0 || t.Lens[id] > 8 {
			continue
		}
		b0 := t.Symbols[id][0]
		buckets[b0] = append(buckets[b0], uint8(id))
	}
	pos := 0
	for b0 := 0; b0 < 256; b0++ {
		grp := buckets[b0]
		if len(grp) == 0 {
			continue
		}
		sort.Slice(grp, func(i, j int) bool {
			li, lj := t.Lens[grp[i]], t.Lens[grp[j]]
			if li != lj {
				return li > lj
			}
			return grp[i] < grp[j]
		})
		ix.start[b0] = uint8(pos)
		ix.cnt[b0] = uint8(len(grp))
		for _, id := range grp {
			ix.ids[pos] = id
			pos++
		}
	}
	return ix
}

// TrainFSST trains an FSSTTable on a slice of sample strings (capped at 256 KiB
// total sample bytes) using multi-generation greedy symbol selection.
func TrainFSST(samples [][]byte) FSSTTable {
	const maxSampleBytes = 256 << 10
	sampled := make([][]byte, 0, len(samples))
	totalBytes := 0
	for _, s := range samples {
		if len(s) == 0 {
			continue
		}
		if totalBytes+len(s) > maxSampleBytes {
			if totalBytes == 0 {
				sampled = append(sampled, s[:maxSampleBytes])
				totalBytes = maxSampleBytes
			}
			break
		}
		sampled = append(sampled, s)
		totalBytes += len(s)
	}
	if totalBytes == 0 {
		return FSSTTable{}
	}

	type symKey struct {
		len uint8
		buf [8]byte
	}
	var tbl FSSTTable

	// 5 generations of greedy symbol refinement (standard FSST training schedule).
	const generations = 5
	for gen := 0; gen < generations; gen++ {
		ix := tbl.BuildIndex()
		counts := make(map[symKey]int, 1024)

		for _, s := range sampled {
			i := 0
			var prevKey symKey
			hasPrev := false
			for i < len(s) {
				var cur symKey
				if id, l, ok := matchFSSTSymbol(&tbl, &ix, s[i:]); ok {
					cur.len = l
					copy(cur.buf[:], tbl.Symbols[id][:l])
					i += int(l)
				} else {
					cur.len = 1
					cur.buf[0] = s[i]
					i++
				}
				counts[cur]++
				if hasPrev && int(prevKey.len)+int(cur.len) <= 8 {
					var merged symKey
					merged.len = prevKey.len + cur.len
					copy(merged.buf[:prevKey.len], prevKey.buf[:prevKey.len])
					copy(merged.buf[prevKey.len:merged.len], cur.buf[:cur.len])
					counts[merged]++
				}
				prevKey = cur
				hasPrev = true
			}
		}

		type scoredSym struct {
			key   symKey
			gain  int
			count int
		}
		cands := make([]scoredSym, 0, len(counts))
		for k, cnt := range counts {
			gain := cnt * int(k.len)
			if k.len == 1 {
				// Single-byte symbol saves 1 byte vs 2-byte escape sequence.
				gain = cnt
			}
			if gain > 0 {
				cands = append(cands, scoredSym{key: k, gain: gain, count: cnt})
			}
		}
		sort.Slice(cands, func(i, j int) bool {
			if cands[i].gain != cands[j].gain {
				return cands[i].gain > cands[j].gain
			}
			if cands[i].key.len != cands[j].key.len {
				return cands[i].key.len > cands[j].key.len
			}
			for b := 0; b < 8; b++ {
				if cands[i].key.buf[b] != cands[j].key.buf[b] {
					return cands[i].key.buf[b] < cands[j].key.buf[b]
				}
			}
			return false
		})

		limit := FSSTMaxSymbols
		if len(cands) < limit {
			limit = len(cands)
		}
		var next FSSTTable
		next.Count = uint8(limit)
		for idx := 0; idx < limit; idx++ {
			next.Lens[idx] = cands[idx].key.len
			next.Symbols[idx] = cands[idx].key.buf
		}
		tbl = next
	}
	return tbl
}

func matchFSSTSymbol(t *FSSTTable, ix *FSSTEncodeIndex, rem []byte) (uint8, uint8, bool) {
	if len(rem) == 0 {
		return 0, 0, false
	}
	b0 := rem[0]
	cnt := int(ix.cnt[b0])
	if cnt == 0 {
		return 0, 0, false
	}
	start := int(ix.start[b0])
	remLen := len(rem)
	for j := 0; j < cnt; j++ {
		id := ix.ids[start+j]
		l := int(t.Lens[id])
		if l > remLen {
			continue
		}
		sym := &t.Symbols[id]
		matched := true
		for k := 1; k < l; k++ {
			if rem[k] != sym[k] {
				matched = false
				break
			}
		}
		if matched {
			return id, uint8(l), true
		}
	}
	return 0, 0, false
}

// EncodeInto compresses src using t and ix, appending to dst and returning the
// extended slice. Worst-case output length is 2*len(src).
func (t *FSSTTable) EncodeInto(ix *FSSTEncodeIndex, dst, src []byte) []byte {
	if len(src) == 0 {
		return dst
	}
	need := len(dst) + len(src)*2
	if cap(dst) < need {
		grown := make([]byte, len(dst), need)
		copy(grown, dst)
		dst = grown
	}
	i := 0
	for i < len(src) {
		if id, l, ok := matchFSSTSymbol(t, ix, src[i:]); ok {
			dst = append(dst, id)
			i += int(l)
		} else {
			dst = append(dst, FSSTEscape, src[i])
			i++
		}
	}
	return dst
}

// DecodeInto expands FSST-encoded bytes src using t, appending to dst.
// Returns an error on truncated escape sequences or out-of-range symbol codes.
func (t *FSSTTable) DecodeInto(dst, src []byte) ([]byte, error) {
	if len(src) == 0 {
		return dst, nil
	}
	// Pre-size conservatively (2x) and leave 8-byte tail slack for word copies.
	need := len(dst) + len(src)*2 + 8
	if cap(dst) < need {
		grown := make([]byte, len(dst), need)
		copy(grown, dst)
		dst = grown
	}
	count := t.Count
	i := 0
	for i < len(src) {
		code := src[i]
		i++
		if code == FSSTEscape {
			if i >= len(src) {
				return nil, errors.New("typedcolumn: fsst truncated escape sequence")
			}
			dst = append(dst, src[i])
			i++
			continue
		}
		if code >= count {
			return nil, fmt.Errorf("typedcolumn: fsst code=%d out of range count=%d", code, count)
		}
		l := int(t.Lens[code])
		if l == 0 || l > 8 {
			return nil, fmt.Errorf("typedcolumn: invalid fsst symbol[%d] len=%d", code, l)
		}
		dst = append(dst, t.Symbols[code][:l]...)
	}
	return dst, nil
}

// MarshalBinary serializes FSSTTable compactly: [count:1][lens:count][packed symbols].
func (t *FSSTTable) MarshalBinary() []byte {
	totalSymBytes := 0
	for i := 0; i < int(t.Count); i++ {
		totalSymBytes += int(t.Lens[i])
	}
	out := make([]byte, 0, 1+int(t.Count)+totalSymBytes)
	out = append(out, t.Count)
	for i := 0; i < int(t.Count); i++ {
		out = append(out, t.Lens[i])
	}
	for i := 0; i < int(t.Count); i++ {
		out = append(out, t.Symbols[i][:t.Lens[i]]...)
	}
	return out
}

// UnmarshalFSSTTable decodes a serialized FSSTTable, failing closed on corruption.
func UnmarshalFSSTTable(data []byte) (FSSTTable, error) {
	if len(data) < 1 {
		return FSSTTable{}, errors.New("typedcolumn: empty fsst table")
	}
	count := int(data[0])
	if count > FSSTMaxSymbols {
		return FSSTTable{}, fmt.Errorf("typedcolumn: fsst table count=%d exceeds max=%d", count, FSSTMaxSymbols)
	}
	if len(data) < 1+count {
		return FSSTTable{}, errors.New("typedcolumn: truncated fsst table lengths")
	}
	var tbl FSSTTable
	tbl.Count = uint8(count)
	off := 1 + count
	for i := 0; i < count; i++ {
		l := data[1+i]
		if l == 0 || l > 8 {
			return FSSTTable{}, fmt.Errorf("typedcolumn: invalid fsst symbol[%d] len=%d", i, l)
		}
		if off+int(l) > len(data) {
			return FSSTTable{}, errors.New("typedcolumn: truncated fsst table symbols")
		}
		tbl.Lens[i] = l
		copy(tbl.Symbols[i][:l], data[off:off+int(l)])
		off += int(l)
	}
	if off != len(data) {
		return FSSTTable{}, fmt.Errorf("typedcolumn: trailing fsst table bytes=%d", len(data)-off)
	}
	return tbl, nil
}

// DecodeFastInto expands src using 8-byte little-endian word stores into a
// pre-sized buffer for maximum decode throughput.
func (t *FSSTTable) DecodeFastInto(dst, src []byte) ([]byte, error) {
	if len(src) == 0 {
		return dst, nil
	}
	count := t.Count
	// Compute exact expanded length first to allocate once with 8-byte slack.
	expanded := 0
	for i := 0; i < len(src); {
		c := src[i]
		i++
		if c == FSSTEscape {
			if i >= len(src) {
				return nil, errors.New("typedcolumn: fsst truncated escape sequence")
			}
			expanded++
			i++
			continue
		}
		if c >= count {
			return nil, fmt.Errorf("typedcolumn: fsst code=%d out of range count=%d", c, count)
		}
		l := int(t.Lens[c])
		if l == 0 || l > 8 {
			return nil, fmt.Errorf("typedcolumn: invalid fsst symbol[%d] len=%d", c, l)
		}
		expanded += l
	}
	base := len(dst)
	need := base + expanded + 8
	if cap(dst) < need {
		grown := make([]byte, base, need)
		copy(grown, dst)
		dst = grown
	}
	buf := dst[:need]
	pos := base
	for i := 0; i < len(src); {
		c := src[i]
		i++
		if c == FSSTEscape {
			buf[pos] = src[i]
			pos++
			i++
			continue
		}
		word := binary.LittleEndian.Uint64(t.Symbols[c][:])
		binary.LittleEndian.PutUint64(buf[pos:pos+8], word)
		pos += int(t.Lens[c])
	}
	return buf[:base+expanded], nil
}
