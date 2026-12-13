package query

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"math"
	"math/bits"
	"sync"
	"sync/atomic"
	"unicode/utf8"
	"unsafe"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/zeebo/xxh3"
)

// clickBenchURLHostPattern is the exact ClickBench Q28 host-extraction regex.
const clickBenchURLHostPattern = `^https?://(?:www\.)?([^/]+)/.*$`

// isClickBenchURLHostRegexp reports whether (pat, replBytes) matches the exact
// Q28 URL-host extraction regex with capture group 1 replacement (`\1`,
// translated by translateSQLRegexpRepl to `${1}`).
func isClickBenchURLHostRegexp(pat string, replBytes []byte) bool {
	return pat == clickBenchURLHostPattern && len(replBytes) == 4 &&
		replBytes[0] == '$' && replBytes[1] == '{' && replBytes[2] == '1' && replBytes[3] == '}'
}

// extractURLHostBytes implements the exact byte-for-byte semantics of:
//
//	regexp.MustCompile(`^https?://(?:www\.)?([^/]+)/.*$`).ReplaceAll(src, []byte(`${1}`))
//
// returning (hostSubslice, true) when src matches, or (nil, false) when src
// does not match (in which case REGEXP_REPLACE returns src unchanged).
//
// Edge-case invariants preserved identically to Go's RE2 engine:
//   - Anchored at start (^) and end ($) of input without (?m) or (?s).
//   - Scheme must be exact lowercase "http://" or "https://".
//   - Mandatory '/' after non-empty host: "http://example.com" (no '/') and
//     "http:///path" (empty host) do not match.
//   - Greedy optional "(?:www\.)?" backtracks when stripping "www." would leave
//     an empty host: "http://www./path" matches with host "www.", while
//     "http://www.a/path" matches with host "a".
//   - Negated class [^/] matches '\n', whereas '.' in ".*$" does NOT match
//     '\n': "http://a\nb/c" matches with host "a\nb", while "http://a/b\nc"
//     does not match.
//   - UTF-8 and arbitrary non-ASCII bytes are preserved byte-for-byte.
func extractURLHostBytes(src []byte) ([]byte, bool) {
	// Shortest possible match is "http://a/" (9 bytes).
	if len(src) < 9 {
		return nil, false
	}
	if src[0] != 'h' || src[1] != 't' || src[2] != 't' || src[3] != 'p' {
		return nil, false
	}
	pos := 4
	if src[pos] == 's' {
		pos++
	}
	if pos+3 >= len(src) || src[pos] != ':' || src[pos+1] != '/' || src[pos+2] != '/' {
		return nil, false
	}
	pos += 3

	// Find the first '/' after scheme://. Because [^/]+ cannot cross '/',
	// the literal '/' in ([^/]+)/ must match this first '/'.
	relSlash := bytes.IndexByte(src[pos:], '/')
	if relSlash <= 0 {
		return nil, false
	}
	slashPos := pos + relSlash

	// RE2 '.' without (?s) matches every rune except '\n', and '$' without (?m)
	// matches only end-of-text. Any '\n' after the first '/' prevents a match.
	if bytes.IndexByte(src[slashPos+1:], '\n') >= 0 {
		return nil, false
	}

	// Optional greedy "(?:www\.)?": only strip "www." when at least one byte
	// remains before '/' so ([^/]+) still matches non-empty.
	if relSlash > 4 && src[pos] == 'w' && src[pos+1] == 'w' && src[pos+2] == 'w' && src[pos+3] == '.' {
		pos += 4
	}
	return src[pos:slashPos], true
}

// evalFastURLHostRegexpReplace evaluates REGEXP_REPLACE for the compiled Q28
// URL-host specialization while honoring ByteArena memory limits identically
// to replaceAllRegexpBounded.
func evalFastURLHostRegexpReplace(src []byte, arena *ByteArena) (Value, error) {
	host, matched := extractURLHostBytes(src)
	if !matched {
		return StringBytesValue(src), nil
	}
	if arena != nil {
		out, err := arena.CopyBytes(host)
		if err != nil {
			return Value{}, err
		}
		return StringBytesValue(out), nil
	}
	return StringBytesValue(bytes.Clone(host)), nil
}

// ============================================================================
// Dictionary Column Access Helpers (supports Flat DictArena+DictOffsets,
// DictBytes, and Dict slices)
// ============================================================================

func isDictStringColumn(col *collections.ProjectedColumnSlice, rows int) bool {
	return col.Kind == collections.ProjectedColumnString &&
		(col.DictBytes != nil || len(col.DictOffsets) > 1 || col.Dict != nil) &&
		len(col.DictCodes) == rows
}

func dictColumnLen(col *collections.ProjectedColumnSlice) int {
	if col.DictBytes != nil {
		return len(col.DictBytes)
	}
	if len(col.DictOffsets) > 1 {
		return len(col.DictOffsets) - 1
	}
	return len(col.Dict)
}

func dictColumnBytesAt(col *collections.ProjectedColumnSlice, code int) []byte {
	if col.DictBytes != nil {
		return col.DictBytes[code]
	}
	if len(col.DictOffsets) > 1 {
		return col.DictArena[col.DictOffsets[code]:col.DictOffsets[code+1]]
	}
	return []byte(col.Dict[code])
}

// isAllASCIIBytes32 reports whether every byte in b is < utf8.RuneSelf (0x80)
// using a 32-byte-unrolled SWAR OR-reduction scan.
func isAllASCIIBytes32(b []byte) bool {
	n := len(b)
	i := 0
	for ; i+32 <= n; i += 32 {
		w := binary.LittleEndian.Uint64(b[i:i+8]) |
			binary.LittleEndian.Uint64(b[i+8:i+16]) |
			binary.LittleEndian.Uint64(b[i+16:i+24]) |
			binary.LittleEndian.Uint64(b[i+24:i+32])
		if w&swarHighBitMask != 0 {
			return false
		}
	}
	for ; i+8 <= n; i += 8 {
		if binary.LittleEndian.Uint64(b[i:i+8])&swarHighBitMask != 0 {
			return false
		}
	}
	for ; i < n; i++ {
		if b[i] >= utf8.RuneSelf {
			return false
		}
	}
	return true
}

// dictRuneCountBytes returns the exact same rune count as utf8.RuneCount(b),
// using a 32-byte-unrolled SWAR ASCII fast path before falling back to
// utf8.RuneCount on the first non-ASCII block.
func dictRuneCountBytes(b []byte) int {
	n := len(b)
	i := 0
	for ; i+32 <= n; i += 32 {
		w := binary.LittleEndian.Uint64(b[i:i+8]) |
			binary.LittleEndian.Uint64(b[i+8:i+16]) |
			binary.LittleEndian.Uint64(b[i+16:i+24]) |
			binary.LittleEndian.Uint64(b[i+24:i+32])
		if w&swarHighBitMask != 0 {
			return i + utf8.RuneCount(b[i:])
		}
	}
	for ; i+8 <= n; i += 8 {
		if binary.LittleEndian.Uint64(b[i:i+8])&swarHighBitMask != 0 {
			return i + utf8.RuneCount(b[i:])
		}
	}
	for ; i < n; i++ {
		if b[i] >= utf8.RuneSelf {
			return i + utf8.RuneCount(b[i:])
		}
	}
	return n
}

func dictRuneCountString(s string) int {
	if len(s) == 0 {
		return 0
	}
	return dictRuneCountBytes(unsafe.Slice(unsafe.StringData(s), len(s)))
}

func dictColumnRuneLenAt(col *collections.ProjectedColumnSlice, code int) int64 {
	if col.DictAllASCII {
		if len(col.DictOffsets) > 1 {
			return int64(col.DictOffsets[code+1] - col.DictOffsets[code])
		}
		if col.DictBytes != nil {
			return int64(len(col.DictBytes[code]))
		}
		return int64(len(col.Dict[code]))
	}
	if col.DictBytes != nil {
		return int64(dictRuneCountBytes(col.DictBytes[code]))
	}
	if len(col.DictOffsets) > 1 {
		return int64(dictRuneCountBytes(col.DictArena[col.DictOffsets[code]:col.DictOffsets[code+1]]))
	}
	return int64(dictRuneCountString(col.Dict[code]))
}

// dictColumnRuneLenMemoAt returns the rune length of col's dictionary entry at
// code. When col.DictAllASCII is true, it returns the exact rune length in O(1)
// directly from DictOffsets/DictBytes/Dict with zero byte scanning and zero
// memo cache usage. Otherwise it uses a lazy per-part []uint32 cache encoded as
// (runeLen + 1) so the zero value represents an uncomputed entry (eliminating
// any -1 init loop and halving cache memory compared to []int64).
func dictColumnRuneLenMemoAt(col *collections.ProjectedColumnSlice, code int, cache []uint32) int64 {
	if col.DictAllASCII {
		if len(col.DictOffsets) > 1 {
			return int64(col.DictOffsets[code+1] - col.DictOffsets[code])
		}
		if col.DictBytes != nil {
			return int64(len(col.DictBytes[code]))
		}
		return int64(len(col.Dict[code]))
	}
	if uint(code) < uint(len(cache)) {
		if v := cache[code]; v != 0 {
			return int64(v - 1)
		}
		var l int64
		if col.DictBytes != nil {
			l = int64(dictRuneCountBytes(col.DictBytes[code]))
		} else if len(col.DictOffsets) > 1 {
			l = int64(dictRuneCountBytes(col.DictArena[col.DictOffsets[code]:col.DictOffsets[code+1]]))
		} else {
			l = int64(dictRuneCountString(col.Dict[code]))
		}
		if uint64(l) < math.MaxUint32 {
			cache[code] = uint32(l + 1)
		}
		return l
	}
	return dictColumnRuneLenAt(col, code)
}

func evalDictLikeEntry(b []byte, p *columnarFastPred) bool {
	var m bool
	if p.caseInsensitive {
		m = matchSQLLike(b, p.likePattern, true)
	} else {
		switch p.likeFast {
		case likeFastMatchAll:
			m = true
		case likeFastExact:
			m = bytes.Equal(b, p.likeNeedle)
		case likeFastPrefix:
			m = bytes.HasPrefix(b, p.likeNeedle)
		case likeFastSuffix:
			m = bytes.HasSuffix(b, p.likeNeedle)
		case likeFastContains:
			m = bytes.Contains(b, p.likeNeedle)
		default:
			m = matchSQLLike(b, p.likePattern, false)
		}
	}
	if p.negated {
		m = !m
	}
	return m
}

// buildDictPredLUT evaluates a single dictionary string predicate once per
// unique dictionary entry in col, writing 0/1 match flags into lut and
// returning the number of matching dictionary entries.
func buildDictPredLUT(col *collections.ProjectedColumnSlice, p *columnarFastPred, lut []uint8) int {
	dictLen := dictColumnLen(col)
	if dictLen == 0 {
		return 0
	}
	// Contiguous-arena SIMD fast paths when DictArena + DictOffsets are present.
	if len(col.DictOffsets) == dictLen+1 {
		if p.kind == colPredDictLike && !p.caseInsensitive {
			if p.likeFast == likeFastContains {
				evalDictContainsContiguous(col.DictArena, col.DictOffsets, p.likeNeedle, p.negated, nil, lut)
				return countNonZeroBytes(lut[:dictLen])
			}
			if p.likeFast == likeFastGeneral && len(p.prefilterLiteral) >= 2 {
				evalDictContainsContiguous(col.DictArena, col.DictOffsets, p.prefilterLiteral, p.negated, func(b []byte) bool {
					return matchSQLLike(b, p.likePattern, false)
				}, lut)
				return countNonZeroBytes(lut[:dictLen])
			}
		}
		if p.kind == colPredDictMultiLike {
			evalDictMultiLikeContiguous(col.DictArena, col.DictOffsets, p.acNeedles, p.ac, p.negated, lut)
			return countNonZeroBytes(lut[:dictLen])
		}
	}

	hits := 0
	if col.DictBytes != nil {
		for code, b := range col.DictBytes {
			var m bool
			switch p.kind {
			case colPredDictEq:
				m = bytes.Equal(b, p.strVal)
			case colPredDictNeq:
				m = !bytes.Equal(b, p.strVal)
			case colPredDictIn:
				_, m = p.strSet[string(b)]
				if p.negated {
					m = !m
				}
			case colPredDictMultiLike:
				for _, needle := range p.acNeedles {
					if bytes.Contains(b, needle) {
						m = true
						break
					}
				}
				if p.negated {
					m = !m
				}
			case colPredDictLike:
				m = evalDictLikeEntry(b, p)
			}
			if m {
				lut[code] = 1
				hits++
			} else {
				lut[code] = 0
			}
		}
		return hits
	}

	if len(col.DictOffsets) == dictLen+1 {
		arena := col.DictArena
		offs := col.DictOffsets
		for code := 0; code < dictLen; code++ {
			b := arena[offs[code]:offs[code+1]]
			var m bool
			switch p.kind {
			case colPredDictEq:
				m = bytes.Equal(b, p.strVal)
			case colPredDictNeq:
				m = !bytes.Equal(b, p.strVal)
			case colPredDictIn:
				_, m = p.strSet[string(b)]
				if p.negated {
					m = !m
				}
			case colPredDictMultiLike:
				for _, needle := range p.acNeedles {
					if bytes.Contains(b, needle) {
						m = true
						break
					}
				}
				if p.negated {
					m = !m
				}
			case colPredDictLike:
				m = evalDictLikeEntry(b, p)
			}
			if m {
				lut[code] = 1
				hits++
			} else {
				lut[code] = 0
			}
		}
		return hits
	}

	// Dict ([]string) fallback when DictBytes is absent.
	strVal := string(p.strVal)
	for code, s := range col.Dict {
		var m bool
		switch p.kind {
		case colPredDictEq:
			m = s == strVal
		case colPredDictNeq:
			m = s != strVal
		case colPredDictIn:
			_, m = p.strSet[s]
			if p.negated {
				m = !m
			}
		case colPredDictMultiLike:
			b := []byte(s)
			for _, needle := range p.acNeedles {
				if bytes.Contains(b, needle) {
					m = true
					break
				}
			}
			if p.negated {
				m = !m
			}
		case colPredDictLike:
			m = evalDictLikeEntry([]byte(s), p)
		}
		if m {
			lut[code] = 1
			hits++
		} else {
			lut[code] = 0
		}
	}
	return hits
}

func countNonZeroBytes(b []byte) int {
	if bytes.IndexByte(b, 1) < 0 {
		return 0
	}
	n := 0
	for _, v := range b {
		if v != 0 {
			n++
		}
	}
	return n
}

func isDictPredKind(k columnarFastPredKind) bool {
	return k == colPredDictLike || k == colPredDictMultiLike || k == colPredDictEq || k == colPredDictNeq || k == colPredDictIn
}

func validateDictFilterBatch(batch *collections.ProjectedColumnBatch, preds []columnarFastPred, semantics NullSemantics) bool {
	n := batch.Rows
	for i := range preds {
		p := &preds[i]
		if p.slotIdx < 0 || p.slotIdx >= len(batch.Columns) {
			return false
		}
		col := &batch.Columns[p.slotIdx]
		if (col.Valid != nil || col.Missing != nil) && semantics != NullSemanticsSQL {
			return false
		}
		if isDictPredKind(p.kind) {
			if !isDictStringColumn(col, n) {
				return false
			}
		} else {
			if col.Kind != collections.ProjectedColumnInt64 || len(col.Int64s) != n {
				return false
			}
		}
	}
	return true
}

// buildAllDictPredLUTs builds dictionary LUTs for all string predicates in preds.
// Returns (luts, bestOrder, impossible). If impossible is true, at least one
// conjunct matched 0 dictionary entries so zero rows in batch can match.
func buildAllDictPredLUTs(
	batch *collections.ProjectedColumnBatch,
	preds []columnarFastPred,
	lutScratch *[]uint8,
) (luts [][]uint8, order []int, impossible bool) {
	luts = make([][]uint8, len(preds))
	var stackOrder [8]int
	if len(preds) <= len(stackOrder) {
		order = stackOrder[:len(preds)]
	} else {
		order = make([]int, len(preds))
	}
	for i := range preds {
		order[i] = i
	}

	bestDictIdx := -1
	bestDictRatio := 2.0
	for i := range preds {
		p := &preds[i]
		if !isDictPredKind(p.kind) {
			continue
		}
		col := &batch.Columns[p.slotIdx]
		dLen := dictColumnLen(col)
		if dLen == 0 {
			return nil, nil, true
		}
		var lut []uint8
		if len(preds) == 1 && lutScratch != nil {
			if cap(*lutScratch) < dLen {
				*lutScratch = make([]uint8, dLen)
			} else {
				*lutScratch = (*lutScratch)[:dLen]
			}
			lut = *lutScratch
		} else {
			lut = make([]uint8, dLen)
		}
		hits := buildDictPredLUT(col, p, lut)
		if hits == 0 {
			return nil, nil, true
		}
		luts[i] = lut
		if len(preds) > 1 {
			ratio := float64(hits) / float64(dLen)
			if ratio < bestDictRatio {
				bestDictRatio = ratio
				bestDictIdx = i
			}
		}
	}

	// If a multi-predicate conjunction contains a selective dictionary predicate
	// (especially when preds[0] is a loose predicate like `SearchPhrase <> ''`),
	// seed the row mask from the most selective dictionary predicate first.
	if len(preds) > 1 && bestDictIdx > 0 {
		// Prefer promoting bestDictIdx when preds[0] is also a dict predicate (and less selective)
		// or when bestDictIdx matches <= 25% of dictionary entries.
		if isDictPredKind(preds[0].kind) || bestDictRatio <= 0.25 {
			order[0], order[bestDictIdx] = order[bestDictIdx], order[0]
		}
	}
	return luts, order, false
}

// evalColumnarDictFilterMask evaluates preds directly over batch's typed slices
// and per-part dictionary LUTs (supporting both DictBytes and Dict), with
// zero-match short-circuiting and selectivity-ordered seeding.
func evalColumnarDictFilterMask(
	batch *collections.ProjectedColumnBatch,
	preds []columnarFastPred,
	dstRows []int,
	lutScratch *[]uint8,
	semantics NullSemantics,
) ([]int, bool) {
	n := batch.Rows
	if n == 0 {
		return dstRows[:0], true
	}
	if !validateDictFilterBatch(batch, preds, semantics) {
		return nil, false
	}
	luts, order, impossible := buildAllDictPredLUTs(batch, preds, lutScratch)
	if impossible {
		return dstRows[:0], true
	}

	out := dstRows[:0]
	vis := batch.Visible
	p0Idx := order[0]
	p0 := &preds[p0Idx]
	col0 := &batch.Columns[p0.slotIdx]
	nullable0 := col0.Valid != nil || col0.Missing != nil

	switch p0.kind {
	case colPredIntEq:
		v, vals := p0.intVal, col0.Int64s
		if !nullable0 {
			for r := 0; r < n; r++ {
				if (vis == nil || vis[r]) && vals[r] == v {
					out = append(out, r)
				}
			}
		} else {
			for r := 0; r < n; r++ {
				if (vis == nil || vis[r]) && !columnarRowIsNullOrMissing(col0, r) && vals[r] == v {
					out = append(out, r)
				}
			}
		}
	case colPredIntNeq:
		v, vals := p0.intVal, col0.Int64s
		if !nullable0 {
			for r := 0; r < n; r++ {
				if (vis == nil || vis[r]) && vals[r] != v {
					out = append(out, r)
				}
			}
		} else {
			for r := 0; r < n; r++ {
				if (vis == nil || vis[r]) && !columnarRowIsNullOrMissing(col0, r) && vals[r] != v {
					out = append(out, r)
				}
			}
		}
	case colPredIntLt:
		v, vals := p0.intVal, col0.Int64s
		if !nullable0 {
			for r := 0; r < n; r++ {
				if (vis == nil || vis[r]) && vals[r] < v {
					out = append(out, r)
				}
			}
		} else {
			for r := 0; r < n; r++ {
				if (vis == nil || vis[r]) && !columnarRowIsNullOrMissing(col0, r) && vals[r] < v {
					out = append(out, r)
				}
			}
		}
	case colPredIntLte:
		v, vals := p0.intVal, col0.Int64s
		if !nullable0 {
			for r := 0; r < n; r++ {
				if (vis == nil || vis[r]) && vals[r] <= v {
					out = append(out, r)
				}
			}
		} else {
			for r := 0; r < n; r++ {
				if (vis == nil || vis[r]) && !columnarRowIsNullOrMissing(col0, r) && vals[r] <= v {
					out = append(out, r)
				}
			}
		}
	case colPredIntGt:
		v, vals := p0.intVal, col0.Int64s
		if !nullable0 {
			for r := 0; r < n; r++ {
				if (vis == nil || vis[r]) && vals[r] > v {
					out = append(out, r)
				}
			}
		} else {
			for r := 0; r < n; r++ {
				if (vis == nil || vis[r]) && !columnarRowIsNullOrMissing(col0, r) && vals[r] > v {
					out = append(out, r)
				}
			}
		}
	case colPredIntGte:
		v, vals := p0.intVal, col0.Int64s
		if !nullable0 {
			for r := 0; r < n; r++ {
				if (vis == nil || vis[r]) && vals[r] >= v {
					out = append(out, r)
				}
			}
		} else {
			for r := 0; r < n; r++ {
				if (vis == nil || vis[r]) && !columnarRowIsNullOrMissing(col0, r) && vals[r] >= v {
					out = append(out, r)
				}
			}
		}
	case colPredIntIn:
		set, neg, vals := p0.intSet, p0.negated, col0.Int64s
		for r := 0; r < n; r++ {
			if (vis != nil && !vis[r]) || (nullable0 && columnarRowIsNullOrMissing(col0, r)) {
				continue
			}
			_, ok := set[vals[r]]
			if ok != neg {
				out = append(out, r)
			}
		}
	case colPredDictLike, colPredDictMultiLike, colPredDictEq, colPredDictNeq, colPredDictIn:
		codes, lut := col0.DictCodes, luts[p0Idx]
		uLutLen := uint64(len(lut))
		if !nullable0 && vis == nil {
			for r, c := range codes {
				if uint64(c) < uLutLen && lut[c] != 0 {
					out = append(out, r)
				}
			}
		} else if !nullable0 {
			for r := 0; r < n; r++ {
				if !vis[r] {
					continue
				}
				c := codes[r]
				if uint64(c) < uLutLen && lut[c] != 0 {
					out = append(out, r)
				}
			}
		} else {
			for r := 0; r < n; r++ {
				if (vis != nil && !vis[r]) || columnarRowIsNullOrMissing(col0, r) {
					continue
				}
				c := codes[r]
				if uint64(c) < uLutLen && lut[c] != 0 {
					out = append(out, r)
				}
			}
		}
	}

	// Refine surviving rows by remaining conjuncts in-place.
	for oi := 1; oi < len(order) && len(out) > 0; oi++ {
		pi := order[oi]
		p := &preds[pi]
		col := &batch.Columns[p.slotIdx]
		nullable := col.Valid != nil || col.Missing != nil
		w := 0
		switch p.kind {
		case colPredIntEq:
			v, vals := p.intVal, col.Int64s
			for _, r := range out {
				if (!nullable || !columnarRowIsNullOrMissing(col, r)) && vals[r] == v {
					out[w] = r
					w++
				}
			}
		case colPredIntNeq:
			v, vals := p.intVal, col.Int64s
			for _, r := range out {
				if (!nullable || !columnarRowIsNullOrMissing(col, r)) && vals[r] != v {
					out[w] = r
					w++
				}
			}
		case colPredIntLt:
			v, vals := p.intVal, col.Int64s
			for _, r := range out {
				if (!nullable || !columnarRowIsNullOrMissing(col, r)) && vals[r] < v {
					out[w] = r
					w++
				}
			}
		case colPredIntLte:
			v, vals := p.intVal, col.Int64s
			for _, r := range out {
				if (!nullable || !columnarRowIsNullOrMissing(col, r)) && vals[r] <= v {
					out[w] = r
					w++
				}
			}
		case colPredIntGt:
			v, vals := p.intVal, col.Int64s
			for _, r := range out {
				if (!nullable || !columnarRowIsNullOrMissing(col, r)) && vals[r] > v {
					out[w] = r
					w++
				}
			}
		case colPredIntGte:
			v, vals := p.intVal, col.Int64s
			for _, r := range out {
				if (!nullable || !columnarRowIsNullOrMissing(col, r)) && vals[r] >= v {
					out[w] = r
					w++
				}
			}
		case colPredIntIn:
			set, neg, vals := p.intSet, p.negated, col.Int64s
			for _, r := range out {
				if nullable && columnarRowIsNullOrMissing(col, r) {
					continue
				}
				_, ok := set[vals[r]]
				if ok != neg {
					out[w] = r
					w++
				}
			}
		case colPredDictLike, colPredDictMultiLike, colPredDictEq, colPredDictNeq, colPredDictIn:
			codes, lut := col.DictCodes, luts[pi]
			uLutLen := uint64(len(lut))
			if !nullable {
				for _, r := range out {
					c := codes[r]
					if uint64(c) < uLutLen && lut[c] != 0 {
						out[w] = r
						w++
					}
				}
			} else {
				for _, r := range out {
					if columnarRowIsNullOrMissing(col, r) {
						continue
					}
					c := codes[r]
					if uint64(c) < uLutLen && lut[c] != 0 {
						out[w] = r
						w++
					}
				}
			}
		}
		out = out[:w]
	}

	return out, true
}

// countColumnarDictFilterMatches counts rows matching preds without allocating
// a matched-row index slice for single-predicate filters (e.g. Q1, Q20).
func countColumnarDictFilterMatches(
	batch *collections.ProjectedColumnBatch,
	preds []columnarFastPred,
	selScratch *[]int,
	lutScratch *[]uint8,
	semantics NullSemantics,
) (int64, bool) {
	n := batch.Rows
	if n == 0 {
		return 0, true
	}
	if len(preds) == 1 {
		if !validateDictFilterBatch(batch, preds, semantics) {
			return 0, false
		}
		p0 := &preds[0]
		col0 := &batch.Columns[p0.slotIdx]
		vis := batch.Visible
		nullable0 := col0.Valid != nil || col0.Missing != nil
		if isDictPredKind(p0.kind) {
			dLen := dictColumnLen(col0)
			if dLen == 0 {
				return 0, true
			}
			var lut []uint8
			if lutScratch != nil {
				if cap(*lutScratch) < dLen {
					*lutScratch = make([]uint8, dLen)
				} else {
					*lutScratch = (*lutScratch)[:dLen]
				}
				lut = *lutScratch
			} else {
				lut = make([]uint8, dLen)
			}
			if buildDictPredLUT(col0, p0, lut) == 0 {
				return 0, true
			}
			codes := col0.DictCodes
			uLutLen := uint64(len(lut))
			var cnt int64
			if !nullable0 && vis == nil {
				for _, c := range codes {
					if uint64(c) < uLutLen {
						cnt += int64(lut[c])
					}
				}
				return cnt, true
			}
			if !nullable0 {
				for r := 0; r < n; r++ {
					if vis[r] {
						if c := codes[r]; uint64(c) < uLutLen {
							cnt += int64(lut[c])
						}
					}
				}
				return cnt, true
			}
			for r := 0; r < n; r++ {
				if (vis != nil && !vis[r]) || columnarRowIsNullOrMissing(col0, r) {
					continue
				}
				if c := codes[r]; uint64(c) < uLutLen {
					cnt += int64(lut[c])
				}
			}
			return cnt, true
		}
		// Single int64 predicate count without row-index staging.
		vals := col0.Int64s
		var cnt int64
		switch p0.kind {
		case colPredIntEq:
			v := p0.intVal
			for r := 0; r < n; r++ {
				if (vis == nil || vis[r]) && (!nullable0 || !columnarRowIsNullOrMissing(col0, r)) && vals[r] == v {
					cnt++
				}
			}
			return cnt, true
		case colPredIntNeq:
			v := p0.intVal
			if !nullable0 && vis == nil {
				for _, x := range vals {
					if x != v {
						cnt++
					}
				}
				return cnt, true
			}
			for r := 0; r < n; r++ {
				if (vis == nil || vis[r]) && (!nullable0 || !columnarRowIsNullOrMissing(col0, r)) && vals[r] != v {
					cnt++
				}
			}
			return cnt, true
		case colPredIntLt:
			v := p0.intVal
			for r := 0; r < n; r++ {
				if (vis == nil || vis[r]) && (!nullable0 || !columnarRowIsNullOrMissing(col0, r)) && vals[r] < v {
					cnt++
				}
			}
			return cnt, true
		case colPredIntLte:
			v := p0.intVal
			for r := 0; r < n; r++ {
				if (vis == nil || vis[r]) && (!nullable0 || !columnarRowIsNullOrMissing(col0, r)) && vals[r] <= v {
					cnt++
				}
			}
			return cnt, true
		case colPredIntGt:
			v := p0.intVal
			for r := 0; r < n; r++ {
				if (vis == nil || vis[r]) && (!nullable0 || !columnarRowIsNullOrMissing(col0, r)) && vals[r] > v {
					cnt++
				}
			}
			return cnt, true
		case colPredIntGte:
			v := p0.intVal
			for r := 0; r < n; r++ {
				if (vis == nil || vis[r]) && (!nullable0 || !columnarRowIsNullOrMissing(col0, r)) && vals[r] >= v {
					cnt++
				}
			}
			return cnt, true
		case colPredIntIn:
			set, neg := p0.intSet, p0.negated
			for r := 0; r < n; r++ {
				if (vis != nil && !vis[r]) || (nullable0 && columnarRowIsNullOrMissing(col0, r)) {
					continue
				}
				_, ok := set[vals[r]]
				if ok != neg {
					cnt++
				}
			}
			return cnt, true
		}
	}

	var buf []int
	if selScratch != nil {
		buf = (*selScratch)[:0]
	}
	matched, ok := evalColumnarDictFilterMask(batch, preds, buf, lutScratch, semantics)
	if !ok {
		return 0, false
	}
	if selScratch != nil {
		*selScratch = matched[:0]
	}
	return int64(len(matched)), true
}

// ============================================================================
// Per-Part Dictionary-Level length(col) & REGEXP_REPLACE Group-By (Q27, Q28)
// ============================================================================

type dictEvalKeyKind uint8

const (
	dictEvalKeyGlobal dictEvalKeyKind = iota
	dictEvalKeyField
	dictEvalKeyRegexpReplace
)

type dictEvalAggKind uint8

const (
	dictEvalAggCountStar dictEvalAggKind = iota
	dictEvalAggLength
	dictEvalAggSameDictField
	dictEvalAggInt64Field
)

type dictEvalAggSpec struct {
	op      AggOp
	kind    dictEvalAggKind
	colSlot int // -1 for CountStar
}

type columnarDictEvalPlan struct {
	keyKind     dictEvalKeyKind
	keySlot     int           // -1 for global
	keyExpr     *CompiledExpr // non-nil for dictEvalKeyRegexpReplace
	aggs        []dictEvalAggSpec
	sameColOnly bool // true when key is a dict col and every agg depends only on keySlot or COUNT(*)
	hasLenAgg   bool
}

// extractDirectLengthSlot recognizes `LENGTH(Field(slot))` on a top-level slot.
func extractDirectLengthSlot(ce *CompiledExpr) (int, bool) {
	if ce == nil || ce.kind != ExprFunc || ce.fn != fnLength || len(ce.args) != 1 {
		return -1, false
	}
	arg := ce.args[0]
	if arg == nil || arg.kind != ExprFieldRef || arg.slotIdx < 0 || len(arg.subPath) != 0 {
		return -1, false
	}
	return arg.slotIdx, true
}

// extractDirectConstRegexpReplace recognizes `REGEXP_REPLACE(Field(slot), constPat, constRepl)`.
func extractDirectConstRegexpReplace(ce *CompiledExpr) (int, bool) {
	if ce == nil || ce.kind != ExprFunc || ce.fn != fnRegexpReplace || len(ce.args) != 3 {
		return -1, false
	}
	if ce.re == nil || !ce.hasConstRepl {
		return -1, false
	}
	arg := ce.args[0]
	if arg == nil || arg.kind != ExprFieldRef || arg.slotIdx < 0 || len(arg.subPath) != 0 {
		return -1, false
	}
	return arg.slotIdx, true
}

// compileColumnarDictEvalPlan compiles a dictionary-level evaluation plan for
// queries with length(dictCol) aggregates (e.g. Q27) and/or REGEXP_REPLACE(dictCol, ...)
// group keys (e.g. Q28). Returns (plan, false) for queries that don't use any
// dictionary-eval features so existing fast paths run unchanged.
func (cp *CompiledPlan) compileColumnarDictEvalPlan() (columnarDictEvalPlan, bool) {
	if len(cp.preProject) != 0 || len(cp.groupAggs) == 0 || len(cp.groupKeys) > 1 {
		return columnarDictEvalPlan{}, false
	}
	var p columnarDictEvalPlan
	p.keySlot = -1
	usesDictFeature := false

	if len(cp.groupKeys) == 0 {
		p.keyKind = dictEvalKeyGlobal
	} else {
		ke := cp.groupKeys[0].expr
		if ke == nil {
			return columnarDictEvalPlan{}, false
		}
		if ke.kind == ExprFieldRef && ke.slotIdx >= 0 && len(ke.subPath) == 0 {
			p.keyKind = dictEvalKeyField
			p.keySlot = ke.slotIdx
		} else if slot, ok := extractDirectConstRegexpReplace(ke); ok {
			p.keyKind = dictEvalKeyRegexpReplace
			p.keySlot = slot
			p.keyExpr = ke
			usesDictFeature = true
		} else {
			return columnarDictEvalPlan{}, false
		}
	}

	p.aggs = make([]dictEvalAggSpec, len(cp.groupAggs))
	p.sameColOnly = p.keySlot >= 0
	for i, a := range cp.groupAggs {
		switch a.op {
		case AggCountStar:
			p.aggs[i] = dictEvalAggSpec{op: AggCountStar, kind: dictEvalAggCountStar, colSlot: -1}
		case AggCount, AggSum, AggAvg, AggMin, AggMax:
			if slot, ok := extractDirectLengthSlot(a.expr); ok {
				p.aggs[i] = dictEvalAggSpec{op: a.op, kind: dictEvalAggLength, colSlot: slot}
				p.hasLenAgg = true
				usesDictFeature = true
				if slot != p.keySlot {
					p.sameColOnly = false
				}
				continue
			}
			if a.expr != nil && a.expr.kind == ExprFieldRef && a.expr.slotIdx >= 0 && len(a.expr.subPath) == 0 {
				slot := a.expr.slotIdx
				if slot == p.keySlot && (a.op == AggCount || a.op == AggMin || a.op == AggMax) {
					p.aggs[i] = dictEvalAggSpec{op: a.op, kind: dictEvalAggSameDictField, colSlot: slot}
					continue
				}
				// Plain int64 field agg (e.g. mixed with length(dictCol) agg).
				p.aggs[i] = dictEvalAggSpec{op: a.op, kind: dictEvalAggInt64Field, colSlot: slot}
				p.sameColOnly = false
				continue
			}
			return columnarDictEvalPlan{}, false
		default:
			return columnarDictEvalPlan{}, false
		}
	}

	// Only activate this plan when at least one dictionary-eval feature is used
	// (REGEXP_REPLACE key, length(col) agg, or same-column string MIN/MAX on a dict key).
	if !usesDictFeature {
		hasSameDictAgg := false
		if p.keyKind == dictEvalKeyField {
			for _, a := range p.aggs {
				if a.kind == dictEvalAggSameDictField {
					hasSameDictAgg = true
					break
				}
			}
		}
		if !hasSameDictAgg {
			return columnarDictEvalPlan{}, false
		}
	}
	return p, true
}

// accumulateColumnarDictEvalPart dispatches batch to the appropriate
// dictionary-level evaluation path for plan. Returns (true, err) if handled,
// or (false, nil) to fall back to generic row evaluation.
func accumulateColumnarDictEvalPart(
	ctx context.Context,
	batch *collections.ProjectedColumnBatch,
	plan columnarDictEvalPlan,
	filtered bool,
	matched []int,
	tbl *arenaGroupTable,
	scratch *ExecutorScratch,
) (bool, error) {
	if batch.Rows == 0 || (filtered && len(matched) == 0) {
		return true, nil
	}
	switch plan.keyKind {
	case dictEvalKeyGlobal:
		return accumulateGlobalDictLenPart(ctx, batch, plan, filtered, matched, tbl)
	case dictEvalKeyRegexpReplace:
		if !plan.sameColOnly {
			return false, nil
		}
		return accumulateSameDictColPart(ctx, batch, plan, filtered, matched, tbl, scratch)
	case dictEvalKeyField:
		if plan.keySlot < 0 || plan.keySlot >= len(batch.Columns) {
			return false, nil
		}
		keyCol := &batch.Columns[plan.keySlot]
		if keyCol.Kind == collections.ProjectedColumnString && isDictStringColumn(keyCol, batch.Rows) {
			if plan.sameColOnly {
				return accumulateSameDictColPart(ctx, batch, plan, filtered, matched, tbl, scratch)
			}
			return accumulateDictKeyDictLenPart(ctx, batch, plan, filtered, matched, tbl, scratch)
		}
		if keyCol.Kind == collections.ProjectedColumnInt64 && len(keyCol.Int64s) == batch.Rows {
			return accumulateInt64KeyDictLenPart(ctx, batch, plan, filtered, matched, tbl, scratch)
		}
		return false, nil
	default:
		return false, nil
	}
}

// sameDictLocalGroupTable is a flat, pointer-free open-addressed byte-arena
// pre-aggregator for per-part dictionary transforms (e.g. REGEXP_REPLACE)
// where many dictionary entries collapse to fewer output group keys.
// Storing only primitive slices eliminates GC scanning and reduces calls into
// the worker's arenaGroupTable by the dictionary-to-output collapse ratio.
type sameDictLocalGroupTable struct {
	tags        []uint8
	slotIdx     []int32
	keyHashes   []uint64
	keyOff      []uint32
	keyLen      []uint32
	keyArena    []byte
	aggs        []fastIntAggAccum
	minMaxCodes []int32 // winning dict code per (group, agg) for string MIN/MAX (-1 = unset)
	numAggs     int
	hasStrExt   bool
	limit       int
}

var sameDictLocalGroupTablePool sync.Pool // *sameDictLocalGroupTable

func acquireSameDictLocalGroupTable(initCap int, numAggs int, hasStrExt bool) *sameDictLocalGroupTable {
	if p := sameDictLocalGroupTablePool.Get(); p != nil {
		t := p.(*sameDictLocalGroupTable)
		clear(t.tags)
		t.keyHashes = t.keyHashes[:0]
		t.keyOff = t.keyOff[:0]
		t.keyLen = t.keyLen[:0]
		t.keyArena = t.keyArena[:0]
		t.aggs = t.aggs[:0]
		t.minMaxCodes = t.minMaxCodes[:0]
		t.numAggs = numAggs
		t.hasStrExt = hasStrExt
		return t
	}
	if initCap < 64 {
		initCap = 64
	}
	c := 64
	for c < initCap {
		c <<= 1
	}
	return &sameDictLocalGroupTable{
		tags:      make([]uint8, c),
		slotIdx:   make([]int32, c),
		numAggs:   numAggs,
		hasStrExt: hasStrExt,
		limit:     (c * 7) / 10,
	}
}

func releaseSameDictLocalGroupTable(t *sameDictLocalGroupTable) {
	if t == nil || t.approxBytes() > maxPooledColumnarSlabBytes {
		return
	}
	t.keyHashes = t.keyHashes[:0]
	t.keyOff = t.keyOff[:0]
	t.keyLen = t.keyLen[:0]
	t.keyArena = t.keyArena[:0]
	t.aggs = t.aggs[:0]
	t.minMaxCodes = t.minMaxCodes[:0]
	sameDictLocalGroupTablePool.Put(t)
}

func (t *sameDictLocalGroupTable) approxBytes() int64 {
	return int64(len(t.tags))*5 +
		int64(cap(t.keyHashes))*8 +
		int64(cap(t.keyOff))*4 +
		int64(cap(t.keyLen))*4 +
		int64(cap(t.keyArena)) +
		int64(cap(t.aggs))*32 +
		int64(cap(t.minMaxCodes))*4
}

func (t *sameDictLocalGroupTable) grow() {
	newCap := len(t.tags) * 2
	newTags := make([]uint8, newCap)
	newSlot := make([]int32, newCap)
	mask := uint64(newCap - 1)
	for i, h := range t.keyHashes {
		tag := uint8(h>>56) | 1
		pos := h & mask
		for newTags[pos] != 0 {
			pos = (pos + 1) & mask
		}
		newTags[pos] = tag
		newSlot[pos] = int32(i)
	}
	t.tags = newTags
	t.slotIdx = newSlot
	t.limit = (newCap * 7) / 10
}

func (t *sameDictLocalGroupTable) keyBytes(idx int) []byte {
	off := t.keyOff[idx]
	return t.keyArena[off : off+t.keyLen[idx]]
}

func (t *sameDictLocalGroupTable) projectedBytesAfterInsert(addLen int) int64 {
	tagsLen := int64(len(t.tags))
	if len(t.keyHashes) >= t.limit {
		tagsLen *= 2
	}
	hashesCap := int64(cap(t.keyHashes))
	if len(t.keyHashes)+1 > cap(t.keyHashes) {
		hashesCap = max(hashesCap*2, int64(len(t.keyHashes)+1))
	}
	offCap := int64(cap(t.keyOff))
	if len(t.keyOff)+1 > cap(t.keyOff) {
		offCap = max(offCap*2, int64(len(t.keyOff)+1))
	}
	lenCap := int64(cap(t.keyLen))
	if len(t.keyLen)+1 > cap(t.keyLen) {
		lenCap = max(lenCap*2, int64(len(t.keyLen)+1))
	}
	arenaCap := int64(cap(t.keyArena))
	needArena := int64(len(t.keyArena)) + int64(addLen)
	if needArena > arenaCap {
		arenaCap = max(arenaCap*2, needArena)
	}
	aggsCap := int64(cap(t.aggs))
	if t.numAggs > 0 && len(t.aggs)+t.numAggs > cap(t.aggs) {
		aggsCap = max(aggsCap*2, int64(len(t.aggs)+t.numAggs))
	}
	mmCap := int64(cap(t.minMaxCodes))
	if t.hasStrExt && t.numAggs > 0 && len(t.minMaxCodes)+t.numAggs > cap(t.minMaxCodes) {
		mmCap = max(mmCap*2, int64(len(t.minMaxCodes)+t.numAggs))
	}
	return tagsLen*5 + hashesCap*8 + offCap*4 + lenCap*4 + arenaCap + aggsCap*32 + mmCap*4
}

func (t *sameDictLocalGroupTable) findOrInsertBytes(b []byte, h uint64, tbl *arenaGroupTable) (int, bool, error) {
	tag := uint8(h>>56) | 1
	tags := t.tags
	slotIdx := t.slotIdx
	keyHashes := t.keyHashes
	keyLen := t.keyLen
	keyOff := t.keyOff
	keyArena := t.keyArena
	blen := uint32(len(b))
	mask := uint64(len(tags) - 1)
	pos := h & mask
	for {
		tg := tags[pos]
		if tg == 0 {
			break
		}
		if tg == tag {
			idx := int(slotIdx[pos])
			if keyHashes[idx] == h && keyLen[idx] == blen {
				off := keyOff[idx]
				if fastBytesEqualSameLen(keyArena[off:off+blen], b) {
					return idx, true, nil
				}
			}
		}
		pos = (pos + 1) & mask
	}

	if uint64(len(keyArena))+uint64(len(b)) > math.MaxUint32 {
		return -1, false, nil
	}
	if tbl != nil && tbl.maxMemBytes > 0 {
		if err := tbl.checkMemory(t.projectedBytesAfterInsert(len(b))); err != nil {
			return -1, true, err
		}
	}

	if len(t.keyHashes) >= t.limit {
		t.grow()
		tags = t.tags
		slotIdx = t.slotIdx
		mask = uint64(len(tags) - 1)
		pos = h & mask
		for tags[pos] != 0 {
			pos = (pos + 1) & mask
		}
	}

	idx := len(t.keyHashes)
	tags[pos] = tag
	slotIdx[pos] = int32(idx)
	t.keyHashes = append(t.keyHashes, h)
	off := uint32(len(t.keyArena))
	t.keyArena = append(t.keyArena, b...)
	t.keyOff = append(t.keyOff, off)
	t.keyLen = append(t.keyLen, blen)
	if t.numAggs > 0 {
		need := len(t.aggs) + t.numAggs
		if cap(t.aggs) >= need {
			oldLen := len(t.aggs)
			t.aggs = t.aggs[:need]
			clear(t.aggs[oldLen:need])
		} else {
			newCap := cap(t.aggs) * 2
			if newCap < need {
				newCap = need
			}
			grown := make([]fastIntAggAccum, need, newCap)
			copy(grown, t.aggs)
			t.aggs = grown
		}
		if t.hasStrExt {
			oldLen := len(t.minMaxCodes)
			needMM := oldLen + t.numAggs
			if cap(t.minMaxCodes) >= needMM {
				t.minMaxCodes = t.minMaxCodes[:needMM]
			} else {
				newCap := cap(t.minMaxCodes) * 2
				if newCap < needMM {
					newCap = needMM
				}
				grown := make([]int32, needMM, newCap)
				copy(grown, t.minMaxCodes)
				t.minMaxCodes = grown
			}
			for i := oldLen; i < needMM; i++ {
				t.minMaxCodes[i] = -1
			}
		}
	}
	return idx, true, nil
}

// accumulateSameDictColPart executes GROUP BY col or GROUP BY REGEXP_REPLACE(col, ...)
// when every aggregate depends only on col (e.g. ClickBench Q28:
// REGEXP_REPLACE(Referer, ...) AS k, AVG(length(Referer)), COUNT(*), MIN(Referer)).
//
// Row loop does only codeCounts[code]++ (zero regex, zero utf8.RuneCount, zero
// string hashing, zero tuple materialization); expressions and group-table updates
// run ONCE per unique active dictionary entry per part.
func accumulateSameDictColPart(
	ctx context.Context,
	batch *collections.ProjectedColumnBatch,
	plan columnarDictEvalPlan,
	filtered bool,
	matched []int,
	tbl *arenaGroupTable,
	scratch *ExecutorScratch,
) (bool, error) {
	if plan.keySlot < 0 || plan.keySlot >= len(batch.Columns) {
		return false, nil
	}
	keyCol := &batch.Columns[plan.keySlot]
	if !isDictStringColumn(keyCol, batch.Rows) {
		return false, nil
	}
	if keyCol.Missing != nil && tbl.semantics != NullSemanticsSQL {
		return false, nil
	}
	dictLen := dictColumnLen(keyCol)
	if tbl.maxMemBytes > 0 && int64(dictLen)*8 > tbl.maxMemBytes/2 {
		return false, nil
	}

	codeCounts := acquireInt64Slab(dictLen)
	defer releaseInt64Slab(codeCounts)
	codes := keyCol.DictCodes
	uDict := uint64(dictLen)
	keyNullable := keyCol.Valid != nil || keyCol.Missing != nil
	var nullRows int64

	if filtered {
		if !keyNullable {
			for _, r := range matched {
				c := codes[r]
				if uint64(c) < uDict {
					codeCounts[c]++
				} else {
					nullRows++
				}
			}
		} else {
			for _, r := range matched {
				if columnarRowIsNullOrMissing(keyCol, r) {
					nullRows++
					continue
				}
				c := codes[r]
				if uint64(c) < uDict {
					codeCounts[c]++
				} else {
					nullRows++
				}
			}
		}
	} else {
		vis := batch.Visible
		if !keyNullable && vis == nil {
			for _, c := range codes {
				if uint64(c) < uDict {
					codeCounts[c]++
				} else {
					nullRows++
				}
			}
		} else {
			for r := 0; r < batch.Rows; r++ {
				if vis != nil && !vis[r] {
					continue
				}
				if keyNullable && columnarRowIsNullOrMissing(keyCol, r) {
					nullRows++
					continue
				}
				c := codes[r]
				if uint64(c) < uDict {
					codeCounts[c]++
				} else {
					nullRows++
				}
			}
		}
	}

	numAggs := len(plan.aggs)
	isRegexp := plan.keyKind == dictEvalKeyRegexpReplace
	isFastURLHost := isRegexp && plan.keyExpr.fastURLHostExtract
	dictBytes := keyCol.DictBytes
	dictOffsets := keyCol.DictOffsets
	dictArena := keyCol.DictArena
	hasFlat := len(dictOffsets) > 1
	allASCII := plan.hasLenAgg && keyCol.DictAllASCII

	if isRegexp {
		hasStrExt := false
		for _, a := range plan.aggs {
			if a.kind == dictEvalAggSameDictField && (a.op == AggMin || a.op == AggMax) {
				hasStrExt = true
				break
			}
		}
		local := acquireSameDictLocalGroupTable(256, numAggs, hasStrExt)
		defer releaseSameDictLocalGroupTable(local)
		if tbl.maxMemBytes > 0 {
			if err := tbl.checkMemory(local.approxBytes()); err != nil {
				return false, nil
			}
		}

		for ci, cnt := range codeCounts {
			if cnt == 0 {
				continue
			}
			if ci&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return true, err
				}
			}
			var rawBytes []byte
			if hasFlat {
				rawBytes = dictArena[dictOffsets[ci]:dictOffsets[ci+1]]
			} else if dictBytes != nil {
				rawBytes = dictBytes[ci]
			} else {
				rawBytes = []byte(keyCol.Dict[ci])
			}

			var keyBytes []byte
			if isFastURLHost {
				if host, ok := extractURLHostBytes(rawBytes); ok {
					keyBytes = host
				} else {
					keyBytes = rawBytes
				}
			} else {
				out, err := replaceAllRegexpBounded(plan.keyExpr.re, plan.keyExpr.reMode, rawBytes, plan.keyExpr.replBytes, &scratch.RowArena)
				if err != nil {
					scratch.RowArena.Reset()
					return true, err
				}
				keyBytes = out
			}

			var runeLen int64
			if plan.hasLenAgg {
				if allASCII {
					runeLen = int64(len(rawBytes))
				} else {
					runeLen = int64(dictRuneCountBytes(rawBytes))
				}
			}

			kh := xxh3.Hash(keyBytes)
			gi, fits, err := local.findOrInsertBytes(keyBytes, kh, tbl)
			if err != nil {
				if !isFastURLHost {
					scratch.RowArena.Reset()
				}
				return true, err
			}
			if !fits {
				// Fallback for an entry that would overflow uint32 local arena: write directly to tbl.
				scratch.GroupKeys[0] = StringBytesValue(keyBytes)
				entryIdx, err := tbl.findOrCreateGroupWithHash(kh^0x9e3779b97f4a7c15, scratch.GroupKeys)
				if err != nil {
					if !isFastURLHost {
						scratch.RowArena.Reset()
					}
					return true, err
				}
				aggBase := entryIdx * numAggs
				for ai, a := range plan.aggs {
					st := &tbl.aggs[aggBase+ai]
					switch a.kind {
					case dictEvalAggCountStar:
						st.count += cnt
					case dictEvalAggSameDictField:
						switch a.op {
						case AggCount:
							st.count += cnt
						case AggMin, AggMax:
							if err := tbl.updateAggState(st, StringBytesValue(rawBytes)); err != nil {
								if !isFastURLHost {
									scratch.RowArena.Reset()
								}
								return true, err
							}
						}
					case dictEvalAggLength:
						switch a.op {
						case AggCount:
							st.count += cnt
						case AggSum, AggAvg:
							hi, lo := bits.Mul64(uint64(runeLen), uint64(cnt))
							acc := fastIntAggAccum{count: cnt, sumLo: lo, sumHi: int64(hi)}
							if err := acc.applyToArenaState(tbl, st, a.op); err != nil {
								if !isFastURLHost {
									scratch.RowArena.Reset()
								}
								return true, err
							}
						case AggMin, AggMax:
							if err := tbl.updateAggState(st, Int64Value(runeLen)); err != nil {
								if !isFastURLHost {
									scratch.RowArena.Reset()
								}
								return true, err
							}
						}
					}
				}
				if !isFastURLHost {
					scratch.RowArena.Reset()
				}
				continue
			}

			lBase := gi * numAggs
			for ai, a := range plan.aggs {
				acc := &local.aggs[lBase+ai]
				switch a.kind {
				case dictEvalAggCountStar:
					acc.count += cnt
				case dictEvalAggSameDictField:
					switch a.op {
					case AggCount:
						acc.count += cnt
					case AggMin:
						best := local.minMaxCodes[lBase+ai]
						if best < 0 {
							local.minMaxCodes[lBase+ai] = int32(ci)
						} else {
							var bestBytes []byte
							if hasFlat {
								bestBytes = dictArena[dictOffsets[best]:dictOffsets[best+1]]
							} else if dictBytes != nil {
								bestBytes = dictBytes[best]
							} else {
								bestBytes = []byte(keyCol.Dict[best])
							}
							if bytes.Compare(rawBytes, bestBytes) < 0 {
								local.minMaxCodes[lBase+ai] = int32(ci)
							}
						}
					case AggMax:
						best := local.minMaxCodes[lBase+ai]
						if best < 0 {
							local.minMaxCodes[lBase+ai] = int32(ci)
						} else {
							var bestBytes []byte
							if hasFlat {
								bestBytes = dictArena[dictOffsets[best]:dictOffsets[best+1]]
							} else if dictBytes != nil {
								bestBytes = dictBytes[best]
							} else {
								bestBytes = []byte(keyCol.Dict[best])
							}
							if bytes.Compare(rawBytes, bestBytes) > 0 {
								local.minMaxCodes[lBase+ai] = int32(ci)
							}
						}
					}
				case dictEvalAggLength:
					switch a.op {
					case AggCount:
						acc.count += cnt
					case AggSum, AggAvg:
						hi, lo := bits.Mul64(uint64(runeLen), uint64(cnt))
						delta := fastIntAggAccum{count: cnt, sumLo: lo, sumHi: int64(hi)}
						acc.mergeInt(&delta, a.op)
					case AggMin:
						if acc.count == 0 || runeLen < acc.ext {
							acc.ext = runeLen
						}
						acc.count += cnt
					case AggMax:
						if acc.count == 0 || runeLen > acc.ext {
							acc.ext = runeLen
						}
						acc.count += cnt
					}
				}
			}
			if !isFastURLHost {
				scratch.RowArena.Reset()
			}
		}

		// Flush unique per-part output groups into worker's arenaGroupTable.
		// Keep local workspace bytes reserved against the query memory budget
		// throughout the flush so combined (tbl + local) memory never exceeds maxMemBytes.
		localBytes := local.approxBytes()
		if tbl.maxMemBytes > 0 && tbl.sharedMem != nil && localBytes > 0 {
			if tbl.sharedMem.Add(localBytes) > tbl.maxMemBytes {
				tbl.sharedMem.Add(-localBytes)
				return true, ErrMemoryLimitExceeded
			}
			defer tbl.sharedMem.Add(-localBytes)
		}
		// When sharedMem == nil, tbl.checkMemory only sees tbl.memoryUsed(), so pass localBytes explicitly.
		unsharedLocalBytes := int64(0)
		if tbl.sharedMem == nil {
			unsharedLocalBytes = localBytes
		}
		for gi, kh := range local.keyHashes {
			if gi&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return true, err
				}
			}
			kb := local.keyBytes(gi)
			if tbl.maxMemBytes > 0 {
				if err := tbl.checkMemory(unsharedLocalBytes + int64(len(kb))); err != nil {
					return true, err
				}
			}
			scratch.GroupKeys[0] = StringBytesValue(kb)
			entryIdx, err := tbl.findOrCreateGroupWithHash(kh^0x9e3779b97f4a7c15, scratch.GroupKeys)
			if err != nil {
				return true, err
			}
			aggBase := entryIdx * numAggs
			lBase := gi * numAggs
			for ai, a := range plan.aggs {
				st := &tbl.aggs[aggBase+ai]
				switch a.kind {
				case dictEvalAggCountStar:
					st.count += local.aggs[lBase+ai].count
				case dictEvalAggSameDictField:
					switch a.op {
					case AggCount:
						st.count += local.aggs[lBase+ai].count
					case AggMin, AggMax:
						if best := local.minMaxCodes[lBase+ai]; best >= 0 {
							var raw []byte
							if hasFlat {
								raw = dictArena[dictOffsets[best]:dictOffsets[best+1]]
							} else if dictBytes != nil {
								raw = dictBytes[best]
							} else {
								raw = []byte(keyCol.Dict[best])
							}
							if tbl.maxMemBytes > 0 {
								if err := tbl.checkMemory(unsharedLocalBytes + int64(len(raw))); err != nil {
									return true, err
								}
							}
							if err := tbl.updateAggState(st, StringBytesValue(raw)); err != nil {
								return true, err
							}
						}
					}
				case dictEvalAggLength:
					switch a.op {
					case AggCount:
						st.count += local.aggs[lBase+ai].count
					case AggSum, AggAvg, AggMin, AggMax:
						if err := local.aggs[lBase+ai].applyToArenaState(tbl, st, a.op); err != nil {
							return true, err
						}
					}
				}
			}
			if tbl.maxMemBytes > 0 && unsharedLocalBytes > 0 {
				if err := tbl.checkMemory(unsharedLocalBytes); err != nil {
					return true, err
				}
			}
			if tbl.sharedMem != nil && tbl.memoryUsed() > tbl.accountedBytes {
				if err := tbl.commitMemory(); err != nil {
					return true, err
				}
			}
		}
	} else {
		for ci, cnt := range codeCounts {
			if cnt == 0 {
				continue
			}
			if ci&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return true, err
				}
			}
			var rawBytes []byte
			if hasFlat {
				rawBytes = dictArena[dictOffsets[ci]:dictOffsets[ci+1]]
			} else if dictBytes != nil {
				rawBytes = dictBytes[ci]
			} else {
				rawBytes = []byte(keyCol.Dict[ci])
			}

			scratch.GroupKeys[0] = StringBytesValue(rawBytes)
			entryIdx, err := tbl.findOrCreateGroup(scratch.GroupKeys)
			if err != nil {
				return true, err
			}

			var runeLen int64
			if plan.hasLenAgg {
				if allASCII {
					runeLen = int64(len(rawBytes))
				} else {
					runeLen = int64(dictRuneCountBytes(rawBytes))
				}
			}

			aggBase := entryIdx * numAggs
			for ai, a := range plan.aggs {
				st := &tbl.aggs[aggBase+ai]
				switch a.kind {
				case dictEvalAggCountStar:
					st.count += cnt
				case dictEvalAggSameDictField:
					switch a.op {
					case AggCount:
						st.count += cnt
					case AggMin, AggMax:
						if err := tbl.updateAggState(st, StringBytesValue(rawBytes)); err != nil {
							return true, err
						}
					}
				case dictEvalAggLength:
					switch a.op {
					case AggCount:
						st.count += cnt
					case AggSum, AggAvg:
						hi, lo := bits.Mul64(uint64(runeLen), uint64(cnt))
						acc := fastIntAggAccum{count: cnt, sumLo: lo, sumHi: int64(hi)}
						if err := acc.applyToArenaState(tbl, st, a.op); err != nil {
							return true, err
						}
					case AggMin, AggMax:
						if err := tbl.updateAggState(st, Int64Value(runeLen)); err != nil {
							return true, err
						}
					}
				}
			}
			if tbl.sharedMem != nil && tbl.memoryUsed() > tbl.accountedBytes {
				if err := tbl.commitMemory(); err != nil {
					return true, err
				}
			}
		}
	}

	if nullRows > 0 {
		scratch.GroupKeys[0] = NullValue()
		entryIdx, err := tbl.findOrCreateGroup(scratch.GroupKeys)
		if err != nil {
			return true, err
		}
		aggBase := entryIdx * numAggs
		for ai, a := range plan.aggs {
			if a.kind == dictEvalAggCountStar {
				tbl.aggs[aggBase+ai].count += nullRows
			}
		}
		if tbl.sharedMem != nil && tbl.memoryUsed() > tbl.accountedBytes {
			if err := tbl.commitMemory(); err != nil {
				return true, err
			}
		}
	}
	return true, nil
}

// prepareDictLenCaches validates all aggregate columns in plan against batch
// and acquires pooled lazy []uint32 rune-length caches (encoded as runeLen+1
// so 0 means uncomputed — zero GC pointers, pooled across parts).
// Callers must invoke releaseDictLenCaches(plan.aggs, caches) when done.
func prepareDictLenCaches(
	batch *collections.ProjectedColumnBatch,
	plan columnarDictEvalPlan,
	maxMem int64,
) ([][]uint32, bool) {
	n := batch.Rows
	caches := make([][]uint32, len(plan.aggs))
	var totalBytes int64
	for i, a := range plan.aggs {
		switch a.kind {
		case dictEvalAggCountStar:
			continue
		case dictEvalAggLength:
			if a.colSlot < 0 || a.colSlot >= len(batch.Columns) {
				releaseDictLenCaches(plan.aggs[:i], caches[:i])
				return nil, false
			}
			col := &batch.Columns[a.colSlot]
			if !isDictStringColumn(col, n) {
				releaseDictLenCaches(plan.aggs[:i], caches[:i])
				return nil, false
			}
			// O(1) rune length via DictOffsets/DictBytes/Dict when DictAllASCII is set:
			// zero memo slab allocation and zero byte scanning.
			if col.DictAllASCII {
				continue
			}
			// Share a single cache slice when multiple aggregates reference the same dict slot
			// (linear scan over the tiny aggs slice avoids a heap map allocation per part).
			var shared []uint32
			for prev := 0; prev < i; prev++ {
				if plan.aggs[prev].kind == dictEvalAggLength && plan.aggs[prev].colSlot == a.colSlot {
					shared = caches[prev]
					break
				}
			}
			if shared != nil {
				caches[i] = shared
				continue
			}
			dLen := dictColumnLen(col)
			totalBytes += int64(dLen) * 4
			if maxMem > 0 && totalBytes > maxMem/2 {
				releaseDictLenCaches(plan.aggs[:i], caches[:i])
				return nil, false
			}
			caches[i] = acquireUint32Slab(dLen)
		case dictEvalAggInt64Field:
			if a.colSlot < 0 || a.colSlot >= len(batch.Columns) {
				releaseDictLenCaches(plan.aggs[:i], caches[:i])
				return nil, false
			}
			col := &batch.Columns[a.colSlot]
			if col.Kind != collections.ProjectedColumnInt64 || len(col.Int64s) != n {
				releaseDictLenCaches(plan.aggs[:i], caches[:i])
				return nil, false
			}
		default:
			releaseDictLenCaches(plan.aggs[:i], caches[:i])
			return nil, false
		}
	}
	return caches, true
}

func releaseDictLenCaches(aggs []dictEvalAggSpec, caches [][]uint32) {
	for i, a := range aggs {
		if a.kind != dictEvalAggLength || caches[i] == nil {
			continue
		}
		// Release each unique slot slice exactly once.
		dup := false
		for prev := 0; prev < i; prev++ {
			if aggs[prev].kind == dictEvalAggLength && aggs[prev].colSlot == a.colSlot {
				dup = true
				break
			}
		}
		if !dup {
			releaseUint32Slab(caches[i])
		}
	}
}

func updateDictLenAggsRow(
	batch *collections.ProjectedColumnBatch,
	aggs []dictEvalAggSpec,
	lenCaches [][]uint32,
	dst []fastIntAggAccum,
	r int,
) {
	for ai, a := range aggs {
		acc := &dst[ai]
		switch a.kind {
		case dictEvalAggCountStar:
			acc.count++
		case dictEvalAggLength:
			col := &batch.Columns[a.colSlot]
			if (col.Missing != nil && col.Missing[r]) || (col.Valid != nil && !col.Valid[r]) {
				continue
			}
			c := col.DictCodes[r]
			if uint64(c) >= uint64(dictColumnLen(col)) {
				continue
			}
			if a.op == AggCount {
				acc.count++
				continue
			}
			v := dictColumnRuneLenMemoAt(col, int(c), lenCaches[ai])
			switch a.op {
			case AggSum, AggAvg:
				acc.addInt(v)
			case AggMin:
				if acc.count == 0 || v < acc.ext {
					acc.ext = v
				}
				acc.count++
			case AggMax:
				if acc.count == 0 || v > acc.ext {
					acc.ext = v
				}
				acc.count++
			}
		case dictEvalAggInt64Field:
			col := &batch.Columns[a.colSlot]
			if (col.Missing != nil && col.Missing[r]) || (col.Valid != nil && !col.Valid[r]) {
				continue
			}
			switch a.op {
			case AggCount:
				acc.count++
			case AggSum, AggAvg:
				acc.addInt(col.Int64s[r])
			case AggMin:
				v := col.Int64s[r]
				if acc.count == 0 || v < acc.ext {
					acc.ext = v
				}
				acc.count++
			case AggMax:
				v := col.Int64s[r]
				if acc.count == 0 || v > acc.ext {
					acc.ext = v
				}
				acc.count++
			}
		}
	}
}

// accumulateGlobalDictLenPart executes unfiltered or fast-filtered global
// aggregates involving length(dictCol) (e.g. SELECT AVG(length(URL)) FROM hits).
func accumulateGlobalDictLenPart(
	ctx context.Context,
	batch *collections.ProjectedColumnBatch,
	plan columnarDictEvalPlan,
	filtered bool,
	matched []int,
	tbl *arenaGroupTable,
) (bool, error) {
	numAggs := len(plan.aggs)

	// Fast dictionary-level batch path when all aggregates reference at most one
	// dictionary column via length(col) (plus optional COUNT(*)): count code
	// frequencies in a tight row loop and evaluate rune lengths ONCE per unique
	// active dictionary entry instead of once per row.
	singleSlot := -1
	canBatchDict := true
	for _, a := range plan.aggs {
		switch a.kind {
		case dictEvalAggCountStar:
		case dictEvalAggLength:
			if singleSlot < 0 {
				singleSlot = a.colSlot
			} else if singleSlot != a.colSlot {
				canBatchDict = false
			}
		default:
			canBatchDict = false
		}
	}
	if canBatchDict && singleSlot >= 0 && singleSlot < len(batch.Columns) {
		col := &batch.Columns[singleSlot]
		if isDictStringColumn(col, batch.Rows) {
			dictLen := dictColumnLen(col)
			if tbl.maxMemBytes <= 0 || int64(dictLen)*8 <= tbl.maxMemBytes/2 {
				codeCounts := acquireInt64Slab(dictLen)
				defer releaseInt64Slab(codeCounts)
				codes := col.DictCodes
				uDict := uint64(dictLen)
				nullable := col.Valid != nil || col.Missing != nil
				var rowsSeen int64
				if filtered {
					rowsSeen = int64(len(matched))
					if !nullable {
						for _, r := range matched {
							if c := codes[r]; uint64(c) < uDict {
								codeCounts[c]++
							}
						}
					} else {
						for _, r := range matched {
							if columnarRowIsNullOrMissing(col, r) {
								continue
							}
							if c := codes[r]; uint64(c) < uDict {
								codeCounts[c]++
							}
						}
					}
				} else {
					vis := batch.Visible
					if !nullable && vis == nil {
						rowsSeen = int64(batch.Rows)
						for _, c := range codes {
							if uint64(c) < uDict {
								codeCounts[c]++
							}
						}
					} else {
						for r := 0; r < batch.Rows; r++ {
							if vis != nil && !vis[r] {
								continue
							}
							rowsSeen++
							if nullable && columnarRowIsNullOrMissing(col, r) {
								continue
							}
							if c := codes[r]; uint64(c) < uDict {
								codeCounts[c]++
							}
						}
					}
				}
				if rowsSeen == 0 {
					return true, nil
				}
				partAggs := make([]fastIntAggAccum, numAggs)
				for ai, a := range plan.aggs {
					if a.kind == dictEvalAggCountStar {
						partAggs[ai].count = rowsSeen
					}
				}
				dictBytes := col.DictBytes
				dictOffsets := col.DictOffsets
				dictArena := col.DictArena
				hasFlat := len(dictOffsets) > 1
				allASCII := col.DictAllASCII
				for ci, cnt := range codeCounts {
					if cnt == 0 {
						continue
					}
					if ci&1023 == 0 {
						if err := ctx.Err(); err != nil {
							return true, err
						}
					}
					var runeLen int64
					if allASCII {
						if hasFlat {
							runeLen = int64(dictOffsets[ci+1] - dictOffsets[ci])
						} else if dictBytes != nil {
							runeLen = int64(len(dictBytes[ci]))
						} else {
							runeLen = int64(len(col.Dict[ci]))
						}
					} else if hasFlat {
						runeLen = int64(dictRuneCountBytes(dictArena[dictOffsets[ci]:dictOffsets[ci+1]]))
					} else if dictBytes != nil {
						runeLen = int64(dictRuneCountBytes(dictBytes[ci]))
					} else {
						runeLen = int64(dictRuneCountString(col.Dict[ci]))
					}
					for ai, a := range plan.aggs {
						if a.kind != dictEvalAggLength {
							continue
						}
						acc := &partAggs[ai]
						switch a.op {
						case AggCount:
							acc.count += cnt
						case AggSum, AggAvg:
							hi, lo := bits.Mul64(uint64(runeLen), uint64(cnt))
							delta := fastIntAggAccum{count: cnt, sumLo: lo, sumHi: int64(hi)}
							acc.mergeInt(&delta, a.op)
						case AggMin:
							if acc.count == 0 || runeLen < acc.ext {
								acc.ext = runeLen
							}
							acc.count += cnt
						case AggMax:
							if acc.count == 0 || runeLen > acc.ext {
								acc.ext = runeLen
							}
							acc.count += cnt
						}
					}
				}
				entryIdx, err := tbl.findOrCreateGroupWithHash(0, nil)
				if err != nil {
					return true, err
				}
				aggBase := entryIdx * numAggs
				for ai, a := range plan.aggs {
					if err := partAggs[ai].applyToArenaState(tbl, &tbl.aggs[aggBase+ai], a.op); err != nil {
						return true, err
					}
				}
				if tbl.sharedMem != nil && tbl.memoryUsed() > tbl.accountedBytes {
					if err := tbl.commitMemory(); err != nil {
						return true, err
					}
				}
				return true, nil
			}
		}
	}

	lenCaches, ok := prepareDictLenCaches(batch, plan, tbl.maxMemBytes)
	if !ok {
		return false, nil
	}
	defer releaseDictLenCaches(plan.aggs, lenCaches)
	partAggs := make([]fastIntAggAccum, numAggs)
	var rowsSeen int64

	if filtered {
		rowsSeen = int64(len(matched))
		for i, r := range matched {
			if i&4095 == 0 {
				if err := ctx.Err(); err != nil {
					return true, err
				}
			}
			updateDictLenAggsRow(batch, plan.aggs, lenCaches, partAggs, r)
		}
	} else {
		vis := batch.Visible
		for r := 0; r < batch.Rows; r++ {
			if r&4095 == 0 {
				if err := ctx.Err(); err != nil {
					return true, err
				}
			}
			if vis != nil && !vis[r] {
				continue
			}
			rowsSeen++
			updateDictLenAggsRow(batch, plan.aggs, lenCaches, partAggs, r)
		}
	}
	if rowsSeen == 0 {
		return true, nil
	}
	entryIdx, err := tbl.findOrCreateGroupWithHash(0, nil)
	if err != nil {
		return true, err
	}
	aggBase := entryIdx * numAggs
	for ai, a := range plan.aggs {
		if err := partAggs[ai].applyToArenaState(tbl, &tbl.aggs[aggBase+ai], a.op); err != nil {
			return true, err
		}
	}
	if tbl.sharedMem != nil && tbl.memoryUsed() > tbl.accountedBytes {
		if err := tbl.commitMemory(); err != nil {
			return true, err
		}
	}
	return true, nil
}

// accumulateInt64KeyDictLenPart executes GROUP BY <int64Key> with length(dictCol)
// and/or int64/COUNT(*) aggregates (e.g. ClickBench Q27:
// SELECT CounterID, AVG(length(URL)), COUNT(*) FROM hits WHERE URL <> ” GROUP BY CounterID).
func accumulateInt64KeyDictLenPart(
	ctx context.Context,
	batch *collections.ProjectedColumnBatch,
	plan columnarDictEvalPlan,
	filtered bool,
	matched []int,
	tbl *arenaGroupTable,
	scratch *ExecutorScratch,
) (bool, error) {
	keyCol := &batch.Columns[plan.keySlot]
	if keyCol.Missing != nil && tbl.semantics != NullSemanticsSQL {
		return false, nil
	}
	lenCaches, ok := prepareDictLenCaches(batch, plan, tbl.maxMemBytes)
	if !ok {
		return false, nil
	}
	defer releaseDictLenCaches(plan.aggs, lenCaches)

	numAggs := len(plan.aggs)
	local := acquireInt64TagGroupTable(256, numAggs)
	defer releaseInt64TagGroupTable(local)
	if tbl.maxMemBytes > 0 {
		if err := tbl.checkMemory(local.approxBytes()); err != nil {
			return false, nil
		}
	}
	keys := keyCol.Int64s
	keyNullable := keyCol.Valid != nil || keyCol.Missing != nil
	var hasNullKey bool
	var nullAggs []fastIntAggAccum

	// Specialized tight inner loop for GROUP BY <non-null int64Key> with
	// AVG(length(non-null dictCol)) and COUNT(*).
	if !keyNullable && numAggs == 2 &&
		plan.aggs[0].kind == dictEvalAggLength && plan.aggs[0].op == AggAvg &&
		plan.aggs[1].kind == dictEvalAggCountStar {
		argCol := &batch.Columns[plan.aggs[0].colSlot]
		if argCol.Valid == nil && argCol.Missing == nil {
			codes := argCol.DictCodes
			cache := lenCaches[0]
			uDict := uint64(dictColumnLen(argCol))
			dictBytes := argCol.DictBytes
			dictOffsets := argCol.DictOffsets
			dictArena := argCol.DictArena
			hasFlat := len(dictOffsets) > 1
			allASCII := argCol.DictAllASCII
			maxMem := tbl.maxMemBytes
			if filtered {
				for i, r := range matched {
					if i&4095 == 0 {
						if err := ctx.Err(); err != nil {
							return true, err
						}
					}
					prevLen := len(local.keys)
					gi := local.findOrInsert(keys[r])
					if maxMem > 0 && len(local.keys) > prevLen && (len(local.keys)&63 == 0 || len(local.keys) == 1) {
						if err := tbl.checkMemory(local.approxBytes()); err != nil {
							return true, err
						}
					}
					base := gi * 2
					if c := codes[r]; uint64(c) < uDict {
						var l int64
						if allASCII {
							if hasFlat {
								l = int64(dictOffsets[c+1] - dictOffsets[c])
							} else if dictBytes != nil {
								l = int64(len(dictBytes[c]))
							} else {
								l = int64(len(argCol.Dict[c]))
							}
						} else if v := cache[c]; v != 0 {
							l = int64(v - 1)
						} else {
							if hasFlat {
								l = int64(dictRuneCountBytes(dictArena[dictOffsets[c]:dictOffsets[c+1]]))
							} else if dictBytes != nil {
								l = int64(dictRuneCountBytes(dictBytes[c]))
							} else {
								l = int64(dictRuneCountString(argCol.Dict[c]))
							}
							if uint64(l) < math.MaxUint32 {
								cache[c] = uint32(l + 1)
							}
						}
						local.aggs[base].addInt(l)
					}
					local.aggs[base+1].count++
				}
			} else {
				vis := batch.Visible
				for r := 0; r < batch.Rows; r++ {
					if r&4095 == 0 {
						if err := ctx.Err(); err != nil {
							return true, err
						}
					}
					if vis != nil && !vis[r] {
						continue
					}
					prevLen := len(local.keys)
					gi := local.findOrInsert(keys[r])
					if maxMem > 0 && len(local.keys) > prevLen && (len(local.keys)&63 == 0 || len(local.keys) == 1) {
						if err := tbl.checkMemory(local.approxBytes()); err != nil {
							return true, err
						}
					}
					base := gi * 2
					if c := codes[r]; uint64(c) < uDict {
						var l int64
						if allASCII {
							if hasFlat {
								l = int64(dictOffsets[c+1] - dictOffsets[c])
							} else if dictBytes != nil {
								l = int64(len(dictBytes[c]))
							} else {
								l = int64(len(argCol.Dict[c]))
							}
						} else if v := cache[c]; v != 0 {
							l = int64(v - 1)
						} else {
							if hasFlat {
								l = int64(dictRuneCountBytes(dictArena[dictOffsets[c]:dictOffsets[c+1]]))
							} else if dictBytes != nil {
								l = int64(dictRuneCountBytes(dictBytes[c]))
							} else {
								l = int64(dictRuneCountString(argCol.Dict[c]))
							}
							if uint64(l) < math.MaxUint32 {
								cache[c] = uint32(l + 1)
							}
						}
						local.aggs[base].addInt(l)
					}
					local.aggs[base+1].count++
				}
			}
			return flushInt64TagLocalToArena(local, false, nil, plan.aggs, tbl, scratch)
		}
	}

	updateRow := func(r int) error {
		if keyNullable && columnarRowIsNullOrMissing(keyCol, r) {
			if !hasNullKey {
				hasNullKey = true
				nullAggs = make([]fastIntAggAccum, numAggs)
			}
			updateDictLenAggsRow(batch, plan.aggs, lenCaches, nullAggs, r)
			return nil
		}
		prevLen := len(local.keys)
		gi := local.findOrInsert(keys[r])
		if tbl.maxMemBytes > 0 && len(local.keys) > prevLen && (len(local.keys)&63 == 0 || len(local.keys) == 1) {
			if err := tbl.checkMemory(local.approxBytes()); err != nil {
				return err
			}
		}
		base := gi * numAggs
		updateDictLenAggsRow(batch, plan.aggs, lenCaches, local.aggs[base:base+numAggs], r)
		return nil
	}

	if filtered {
		for i, r := range matched {
			if i&4095 == 0 {
				if err := ctx.Err(); err != nil {
					return true, err
				}
			}
			if err := updateRow(r); err != nil {
				return true, err
			}
		}
	} else {
		vis := batch.Visible
		for r := 0; r < batch.Rows; r++ {
			if r&4095 == 0 {
				if err := ctx.Err(); err != nil {
					return true, err
				}
			}
			if vis != nil && !vis[r] {
				continue
			}
			if err := updateRow(r); err != nil {
				return true, err
			}
		}
	}
	return flushInt64TagLocalToArena(local, hasNullKey, nullAggs, plan.aggs, tbl, scratch)
}

func flushInt64TagLocalToArena(
	local *int64TagGroupTable,
	hasNullKey bool,
	nullAggs []fastIntAggAccum,
	aggs []dictEvalAggSpec,
	tbl *arenaGroupTable,
	scratch *ExecutorScratch,
) (bool, error) {
	numAggs := len(aggs)
	for i, k := range local.keys {
		scratch.GroupKeys[0] = Int64Value(k)
		entryIdx, err := tbl.findOrCreateGroup(scratch.GroupKeys)
		if err != nil {
			return true, err
		}
		aggBase := entryIdx * numAggs
		lBase := i * numAggs
		for ai, a := range aggs {
			if err := local.aggs[lBase+ai].applyToArenaState(tbl, &tbl.aggs[aggBase+ai], a.op); err != nil {
				return true, err
			}
		}
	}
	if hasNullKey {
		scratch.GroupKeys[0] = NullValue()
		entryIdx, err := tbl.findOrCreateGroup(scratch.GroupKeys)
		if err != nil {
			return true, err
		}
		aggBase := entryIdx * numAggs
		for ai, a := range aggs {
			if err := nullAggs[ai].applyToArenaState(tbl, &tbl.aggs[aggBase+ai], a.op); err != nil {
				return true, err
			}
		}
	}
	if tbl.sharedMem != nil && tbl.memoryUsed() > tbl.accountedBytes {
		if err := tbl.commitMemory(); err != nil {
			return true, err
		}
	}
	return true, nil
}

// accumulateDictKeyDictLenPart executes GROUP BY <dictKey> with length(otherDictCol)
// and/or int64/COUNT(*) aggregates using O(1) dictionary-code direct indexing.
func accumulateDictKeyDictLenPart(
	ctx context.Context,
	batch *collections.ProjectedColumnBatch,
	plan columnarDictEvalPlan,
	filtered bool,
	matched []int,
	tbl *arenaGroupTable,
	scratch *ExecutorScratch,
) (bool, error) {
	keyCol := &batch.Columns[plan.keySlot]
	if keyCol.Missing != nil && tbl.semantics != NullSemanticsSQL {
		return false, nil
	}
	// If any agg is SameDictField alongside another column, keep fallback simple.
	for _, a := range plan.aggs {
		if a.kind == dictEvalAggSameDictField {
			return false, nil
		}
	}
	lenCaches, ok := prepareDictLenCaches(batch, plan, tbl.maxMemBytes)
	if !ok {
		return false, nil
	}
	defer releaseDictLenCaches(plan.aggs, lenCaches)
	dictLen := dictColumnLen(keyCol)
	numAggs := len(plan.aggs)
	if tbl.maxMemBytes > 0 && int64(dictLen)*(int64(numAggs)*32+1) > tbl.maxMemBytes/2 {
		return false, nil
	}
	active := acquireUint8Slab(dictLen)
	defer releaseUint8Slab(active)
	partAggs := acquireFastIntAggSlab(dictLen * numAggs)
	defer releaseFastIntAggSlab(partAggs)
	codes := keyCol.DictCodes
	uDict := uint64(dictLen)
	keyNullable := keyCol.Valid != nil || keyCol.Missing != nil
	var hasNullKey bool
	var nullAggs []fastIntAggAccum

	updateRow := func(r int) {
		if keyNullable && columnarRowIsNullOrMissing(keyCol, r) {
			if !hasNullKey {
				hasNullKey = true
				nullAggs = make([]fastIntAggAccum, numAggs)
			}
			updateDictLenAggsRow(batch, plan.aggs, lenCaches, nullAggs, r)
			return
		}
		c := codes[r]
		if uint64(c) >= uDict {
			if !hasNullKey {
				hasNullKey = true
				nullAggs = make([]fastIntAggAccum, numAggs)
			}
			updateDictLenAggsRow(batch, plan.aggs, lenCaches, nullAggs, r)
			return
		}
		ci := int(c)
		active[ci] = 1
		base := ci * numAggs
		updateDictLenAggsRow(batch, plan.aggs, lenCaches, partAggs[base:base+numAggs], r)
	}

	if filtered {
		for i, r := range matched {
			if i&4095 == 0 {
				if err := ctx.Err(); err != nil {
					return true, err
				}
			}
			updateRow(r)
		}
	} else {
		vis := batch.Visible
		for r := 0; r < batch.Rows; r++ {
			if r&4095 == 0 {
				if err := ctx.Err(); err != nil {
					return true, err
				}
			}
			if vis != nil && !vis[r] {
				continue
			}
			updateRow(r)
		}
	}

	for ci := 0; ci < dictLen; ci++ {
		if active[ci] == 0 {
			continue
		}
		scratch.GroupKeys[0] = StringBytesValue(dictColumnBytesAt(keyCol, ci))
		entryIdx, err := tbl.findOrCreateGroup(scratch.GroupKeys)
		if err != nil {
			return true, err
		}
		aggBase := entryIdx * numAggs
		pBase := ci * numAggs
		for ai, a := range plan.aggs {
			if err := partAggs[pBase+ai].applyToArenaState(tbl, &tbl.aggs[aggBase+ai], a.op); err != nil {
				return true, err
			}
		}
	}
	if hasNullKey {
		scratch.GroupKeys[0] = NullValue()
		entryIdx, err := tbl.findOrCreateGroup(scratch.GroupKeys)
		if err != nil {
			return true, err
		}
		aggBase := entryIdx * numAggs
		for ai, a := range plan.aggs {
			if err := nullAggs[ai].applyToArenaState(tbl, &tbl.aggs[aggBase+ai], a.op); err != nil {
				return true, err
			}
		}
	}
	if tbl.sharedMem != nil && tbl.memoryUsed() > tbl.accountedBytes {
		if err := tbl.commitMemory(); err != nil {
			return true, err
		}
	}
	return true, nil
}

// ============================================================================
// Dictionary-Unique Global COUNT(DISTINCT stringCol) Fast Path (ClickBench Q5)
// ============================================================================

// bytesOpenSet is a flat, pointer-free open-addressed byte-arena set for
// high-cardinality string distinct counting without Go map[string]struct{} or
// per-string heap allocations (0 GC pointers).
// Callers route shards via top 6 bits (h >> 58), so bytesOpenSet uses bits
// 50..57 for its 1-byte fingerprint tag and low bits for its bucket index,
// keeping shard, tag, and bucket bits completely independent.
type bytesOpenSet struct {
	tags    []uint8
	slotIdx []int32
	hashes  []uint64
	offs    []uint64
	lens    []uint32
	arena   []byte
	limit   int
}

func newBytesOpenSet(initCap int) *bytesOpenSet {
	if initCap < 64 {
		initCap = 64
	}
	c := 64
	for c < initCap {
		c <<= 1
	}
	return &bytesOpenSet{
		tags:    make([]uint8, c),
		slotIdx: make([]int32, c),
		limit:   (c * 7) / 10,
	}
}

func (s *bytesOpenSet) len() int {
	return len(s.hashes)
}

func (s *bytesOpenSet) approxBytes() int64 {
	return int64(len(s.tags))*5 +
		int64(cap(s.hashes))*8 +
		int64(cap(s.offs))*8 +
		int64(cap(s.lens))*4 +
		int64(cap(s.arena))
}

func (s *bytesOpenSet) grow() {
	newCap := len(s.tags) * 2
	newTags := make([]uint8, newCap)
	newSlot := make([]int32, newCap)
	mask := uint64(newCap - 1)
	for i, h := range s.hashes {
		tag := uint8(h>>50) | 1
		pos := h & mask
		for newTags[pos] != 0 {
			pos = (pos + 1) & mask
		}
		newTags[pos] = tag
		newSlot[pos] = int32(i)
	}
	s.tags = newTags
	s.slotIdx = newSlot
	s.limit = (newCap * 7) / 10
}

func (s *bytesOpenSet) insertWithHash(b []byte, h uint64) bool {
	inserted, _ := s.insertWithHashBudget(b, h, 0, nil, nil)
	return inserted
}

// projectedBytesAfterInsert estimates the minimum approxBytes() after inserting
// one new entry of byte length addLen, used to reject oversized allocations
// before copying into s.arena or growing the hash table.
func (s *bytesOpenSet) projectedBytesAfterInsert(addLen int) int64 {
	tagsLen := int64(len(s.tags))
	if len(s.hashes) >= s.limit {
		tagsLen *= 2
	}
	hashesCap := int64(cap(s.hashes))
	if len(s.hashes)+1 > cap(s.hashes) {
		hashesCap = max(hashesCap*2, int64(len(s.hashes)+1))
	}
	offsCap := int64(cap(s.offs))
	if len(s.offs)+1 > cap(s.offs) {
		offsCap = max(offsCap*2, int64(len(s.offs)+1))
	}
	lensCap := int64(cap(s.lens))
	if len(s.lens)+1 > cap(s.lens) {
		lensCap = max(lensCap*2, int64(len(s.lens)+1))
	}
	arenaCap := int64(cap(s.arena))
	needArena := int64(len(s.arena)) + int64(addLen)
	if needArena > arenaCap {
		arenaCap = max(arenaCap*2, needArena)
	}
	return tagsLen*5 + hashesCap*8 + offsCap*8 + lensCap*4 + arenaCap
}

func (s *bytesOpenSet) insertWithHashBudget(
	b []byte,
	h uint64,
	maxMem int64,
	distinctMem *atomic.Int64,
	shardMem *int64,
) (bool, error) {
	tag := uint8(h>>50) | 1
	tags := s.tags
	slotIdx := s.slotIdx
	hashes := s.hashes
	offs := s.offs
	lens := s.lens
	arena := s.arena
	blen := uint32(len(b))
	mask := uint64(len(tags) - 1)
	pos := h & mask
	for {
		tg := tags[pos]
		if tg == 0 {
			break
		}
		if tg == tag {
			idx := int(slotIdx[pos])
			if hashes[idx] == h && lens[idx] == blen {
				off := offs[idx]
				if fastBytesEqualSameLen(arena[off:off+uint64(blen)], b) {
					// Duplicate: never grow or allocate on existing keys.
					return false, nil
				}
			}
		}
		pos = (pos + 1) & mask
	}

	// Pre-check memory budget BEFORE growing the table or copying b into arena.
	if maxMem > 0 && distinctMem != nil && shardMem != nil {
		prevBytes := *shardMem
		projBytes := s.projectedBytesAfterInsert(len(b))
		if projBytes > prevBytes {
			if distinctMem.Load()+(projBytes-prevBytes) > maxMem {
				return false, ErrMemoryLimitExceeded
			}
		}
	}

	if len(s.hashes) >= s.limit {
		s.grow()
		tags = s.tags
		slotIdx = s.slotIdx
		mask = uint64(len(tags) - 1)
		pos = h & mask
		for tags[pos] != 0 {
			pos = (pos + 1) & mask
		}
	}

	idx := len(s.hashes)
	tags[pos] = tag
	slotIdx[pos] = int32(idx)
	s.hashes = append(s.hashes, h)
	off := uint64(len(s.arena))
	s.arena = append(s.arena, b...)
	s.offs = append(s.offs, off)
	s.lens = append(s.lens, blen)

	if distinctMem != nil && shardMem != nil {
		curBytes := s.approxBytes()
		if curBytes > *shardMem {
			delta := curBytes - *shardMem
			if distinctMem.Add(delta) > maxMem && maxMem > 0 {
				distinctMem.Add(-delta)
				return false, ErrMemoryLimitExceeded
			}
			*shardMem = curBytes
		}
	}
	return true, nil
}

type hashedBytesItem struct {
	b []byte
	h uint64
}

func stringAsReadOnlyBytes(s string) []byte {
	if len(s) == 0 {
		return nil
	}
	return unsafe.Slice(unsafe.StringData(s), len(s))
}

// tryExecColumnarGlobalStringCountDistinct executes unfiltered or fast-filtered
// `SELECT COUNT(DISTINCT stringCol) FROM ...` directly over dictionary codes:
// marks a compact per-part []uint8 seenCode bitmap (respecting batch.Visible
// and NULL/Missing), short-circuits empty string "" via a single atomic.Bool,
// and inserts only live unique dictionary strings into a 64-shard flat,
// pointer-free open-addressed byte-arena set with full MaxMemoryBytes and
// MaxScanDocs enforcement.
func (cp *CompiledPlan) tryExecColumnarGlobalStringCountDistinct(
	ctx context.Context,
	workers int,
	maxMem int64,
	maxScan int64,
	stats *ExecutionStats,
) ([]Row, bool, error) {
	if len(cp.groupKeys) != 0 || len(cp.preProject) != 0 || len(cp.groupAggs) != 1 {
		return nil, false, nil
	}
	agg := cp.groupAggs[0]
	if agg.op != AggCountDistinct || agg.fastKind != aggFastField || agg.fastSlot < 0 || agg.fastSlot >= len(cp.columnarFields) {
		return nil, false, nil
	}

	var (
		fastFilter    []columnarFastPred
		hasFastFilter bool
		zonePreds     []collections.ColumnZonePredicate
	)
	if cp.filterExpr != nil {
		fastFilter, hasFastFilter = compileColumnarFastFilter(cp.filterExpr)
		if !hasFastFilter {
			return nil, false, nil
		}
		zonePreds = cp.extractColumnarZonePredicates()
	}

	colSlot := agg.fastSlot
	const (
		numShards          = 64
		maxShardFlushBatch = 256
	)
	chunkCap := maxShardFlushBatch
	if maxMem > 0 {
		// Bound worst-case retained staging buffers to <= 1/4 of maxMem.
		perShardCap := (maxMem / 4) / (int64(max(workers, 1)) * int64(numShards) * 32)
		if perShardCap < 0 {
			perShardCap = 0
		}
		if perShardCap < int64(chunkCap) {
			chunkCap = int(perShardCap)
		}
	}

	var (
		scanCount        atomic.Int64
		distinctMem      atomic.Int64
		hasEmpty         atomic.Bool
		fallbackNeeded   atomic.Bool
		shardMu          [numShards]sync.Mutex
		shards           [numShards]*bytesOpenSet
		shardMem         [numShards]int64
		workerSeen       = make([][]uint8, workers)
		workerSelRows    = make([][]int, workers)
		workerLutScratch = make([][]uint8, workers)
		workerByteBufs   = make([][numShards][]hashedBytesItem, workers)
	)

	flushShardItems := func(s uint64, buf []hashedBytesItem) error {
		if len(buf) == 0 {
			return nil
		}
		shardMu[s].Lock()
		set := shards[s]
		if set == nil {
			set = newBytesOpenSet(64)
			initBytes := set.approxBytes()
			if distinctMem.Add(initBytes) > maxMem && maxMem > 0 {
				distinctMem.Add(-initBytes)
				shardMu[s].Unlock()
				return ErrMemoryLimitExceeded
			}
			shards[s] = set
			shardMem[s] = initBytes
		}
		for _, item := range buf {
			if _, err := set.insertWithHashBudget(item.b, item.h, maxMem, &distinctMem, &shardMem[s]); err != nil {
				shardMu[s].Unlock()
				return err
			}
		}
		shardMu[s].Unlock()
		return nil
	}

	scanStats, err := cp.col.ScanProjectedColumnsParallel(ctx, cp.columnarFields, collections.ColumnarBatchScanOptions{
		Workers:                       workers,
		ZonePredicates:                zonePreds,
		SkipStringDictMaterialization: true,
		SkipDictBytesMaterialization:  true,
	}, func(workerID int, batch *collections.ProjectedColumnBatch) error {
		if fallbackNeeded.Load() {
			return collections.ErrColumnQueryPlanUnsupported
		}
		if colSlot >= len(batch.Columns) || batch.Columns[colSlot].Kind != collections.ProjectedColumnString {
			fallbackNeeded.Store(true)
			return collections.ErrColumnQueryPlanUnsupported
		}
		col := &batch.Columns[colSlot]
		vis := batch.Visible
		visCount := int64(batch.Rows)
		if vis != nil {
			visCount = 0
			for _, v := range vis {
				if v {
					visCount++
				}
			}
		}
		if n := scanCount.Add(visCount); maxScan > 0 && n > maxScan {
			return ErrScanLimitExceeded
		}
		if batch.Rows == 0 {
			return nil
		}

		var matched []int
		if hasFastFilter {
			var selIn []int
			var lutPtr *[]uint8
			if workerID >= 0 && workerID < len(workerSelRows) {
				selIn = workerSelRows[workerID][:0]
				lutPtr = &workerLutScratch[workerID]
			}
			var ok bool
			matched, ok = evalColumnarDictFilterMask(batch, fastFilter, selIn, lutPtr, cp.opts.NullSemantics)
			if !ok {
				fallbackNeeded.Store(true)
				return collections.ErrColumnQueryPlanUnsupported
			}
			if workerID >= 0 && workerID < len(workerSelRows) {
				workerSelRows[workerID] = matched[:0]
			}
			if len(matched) == 0 {
				return nil
			}
		}

		nullable := col.Valid != nil || col.Missing != nil

		// Primary fast path: dictionary-encoded string column.
		if isDictStringColumn(col, batch.Rows) {
			dictLen := dictColumnLen(col)
			if dictLen == 0 {
				return nil
			}
			if maxMem > 0 && int64(dictLen) > maxMem/2 {
				fallbackNeeded.Store(true)
				return collections.ErrColumnQueryPlanUnsupported
			}
			var seen []uint8
			if workerID >= 0 && workerID < len(workerSeen) {
				if cap(workerSeen[workerID]) < dictLen {
					workerSeen[workerID] = make([]uint8, dictLen)
				} else {
					workerSeen[workerID] = workerSeen[workerID][:dictLen]
					clear(workerSeen[workerID])
				}
				seen = workerSeen[workerID]
			} else {
				seen = make([]uint8, dictLen)
			}

			codes := col.DictCodes
			uDict := uint64(dictLen)
			if hasFastFilter {
				if !nullable {
					for _, r := range matched {
						if uc := uint64(codes[r]); uc < uDict {
							seen[uc] = 1
						}
					}
				} else {
					for _, r := range matched {
						if columnarRowIsNullOrMissing(col, r) {
							continue
						}
						if uc := uint64(codes[r]); uc < uDict {
							seen[uc] = 1
						}
					}
				}
			} else if !nullable && vis == nil {
				for _, c := range codes {
					if uc := uint64(c); uc < uDict {
						seen[uc] = 1
					}
				}
			} else {
				for r := 0; r < batch.Rows; r++ {
					if (vis != nil && !vis[r]) || (nullable && columnarRowIsNullOrMissing(col, r)) {
						continue
					}
					if uc := uint64(codes[r]); uc < uDict {
						seen[uc] = 1
					}
				}
			}

			if col.DictBytes != nil || len(col.DictOffsets) > 1 {
				var localBufPtr *[numShards][]hashedBytesItem
				var fallbackBuf [numShards][]hashedBytesItem
				var fallbackAllocBytes int64
				if chunkCap > 0 {
					if workerID >= 0 && workerID < len(workerByteBufs) {
						localBufPtr = &workerByteBufs[workerID]
						for s := range localBufPtr {
							localBufPtr[s] = localBufPtr[s][:0]
						}
					} else {
						localBufPtr = &fallbackBuf
						defer func() {
							if fallbackAllocBytes > 0 {
								distinctMem.Add(-fallbackAllocBytes)
							}
						}()
					}
				}
				dictBytes := col.DictBytes
				dictArena := col.DictArena
				dictOffsets := col.DictOffsets
				hasFlat := len(dictOffsets) > 1
				for ci, flag := range seen {
					if flag == 0 {
						continue
					}
					if ci&1023 == 0 {
						if err := ctx.Err(); err != nil {
							return err
						}
					}
					var b []byte
					if hasFlat {
						b = dictArena[dictOffsets[ci]:dictOffsets[ci+1]]
					} else {
						b = dictBytes[ci]
					}
					if len(b) == 0 {
						hasEmpty.Store(true)
						continue
					}
					h := xxh3.Hash(b)
					s := (h >> 58) & (numShards - 1)
					if chunkCap == 0 {
						single := [1]hashedBytesItem{{b: b, h: h}}
						if err := flushShardItems(s, single[:]); err != nil {
							return err
						}
						continue
					}
					if cap(localBufPtr[s]) == 0 {
						bufBytes := int64(chunkCap) * 32
						if maxMem > 0 && distinctMem.Add(bufBytes) > maxMem {
							distinctMem.Add(-bufBytes)
							return ErrMemoryLimitExceeded
						}
						if localBufPtr == &fallbackBuf {
							fallbackAllocBytes += bufBytes
						}
						localBufPtr[s] = make([]hashedBytesItem, 0, chunkCap)
					}
					localBufPtr[s] = append(localBufPtr[s], hashedBytesItem{b: b, h: h})
					if len(localBufPtr[s]) >= chunkCap {
						if err := flushShardItems(s, localBufPtr[s]); err != nil {
							return err
						}
						localBufPtr[s] = localBufPtr[s][:0]
					}
				}
				if chunkCap > 0 {
					for s := uint64(0); s < numShards; s++ {
						if err := flushShardItems(s, localBufPtr[s]); err != nil {
							return err
						}
						localBufPtr[s] = localBufPtr[s][:0]
					}
				}
				return nil
			}

			// Dict ([]string) path.
			var itemBuf [numShards][]hashedBytesItem
			for ci, flag := range seen {
				if flag == 0 {
					continue
				}
				if ci&1023 == 0 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
				v := col.Dict[ci]
				if len(v) == 0 {
					hasEmpty.Store(true)
					continue
				}
				b := stringAsReadOnlyBytes(v)
				h := xxh3.Hash(b)
				s := (h >> 58) & (numShards - 1)
				if chunkCap == 0 {
					single := [1]hashedBytesItem{{b: b, h: h}}
					if err := flushShardItems(s, single[:]); err != nil {
						return err
					}
					continue
				}
				itemBuf[s] = append(itemBuf[s], hashedBytesItem{b: b, h: h})
				if len(itemBuf[s]) >= chunkCap {
					if err := flushShardItems(s, itemBuf[s]); err != nil {
						return err
					}
					itemBuf[s] = itemBuf[s][:0]
				}
			}
			if chunkCap > 0 {
				for s := uint64(0); s < numShards; s++ {
					if err := flushShardItems(s, itemBuf[s]); err != nil {
						return err
					}
				}
			}
			return nil
		}

		// Plain (non-dictionary) ProjectedColumnString path.
		if len(col.Strings) != batch.Rows {
			fallbackNeeded.Store(true)
			return collections.ErrColumnQueryPlanUnsupported
		}
		var itemBuf [numShards][]hashedBytesItem
		addPlainRow := func(r int) error {
			if nullable && columnarRowIsNullOrMissing(col, r) {
				return nil
			}
			v := col.Strings[r]
			if len(v) == 0 {
				hasEmpty.Store(true)
				return nil
			}
			b := stringAsReadOnlyBytes(v)
			h := xxh3.Hash(b)
			s := (h >> 58) & (numShards - 1)
			if chunkCap == 0 {
				single := [1]hashedBytesItem{{b: b, h: h}}
				return flushShardItems(s, single[:])
			}
			itemBuf[s] = append(itemBuf[s], hashedBytesItem{b: b, h: h})
			if len(itemBuf[s]) >= chunkCap {
				if err := flushShardItems(s, itemBuf[s]); err != nil {
					return err
				}
				itemBuf[s] = itemBuf[s][:0]
			}
			return nil
		}
		if hasFastFilter {
			for i, r := range matched {
				if i&4095 == 0 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
				if err := addPlainRow(r); err != nil {
					return err
				}
			}
		} else {
			for r := 0; r < batch.Rows; r++ {
				if r&4095 == 0 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
				if vis != nil && !vis[r] {
					continue
				}
				if err := addPlainRow(r); err != nil {
					return err
				}
			}
		}
		if chunkCap > 0 {
			for s := uint64(0); s < numShards; s++ {
				if err := flushShardItems(s, itemBuf[s]); err != nil {
					return err
				}
			}
		}
		return nil
	})
	if err != nil {
		if errors.Is(err, collections.ErrColumnQueryPlanUnsupported) || fallbackNeeded.Load() {
			return nil, false, nil
		}
		return nil, true, err
	}

	var total int64
	for i := range shards {
		if shards[i] != nil {
			total += int64(shards[i].len())
		}
	}
	if hasEmpty.Load() {
		total++
	}
	stats.RowsExamined = scanCount.Load()
	stats.PrimaryDocsRead = 0
	stats.FullDocsMaterialized = 0
	recordColumnarScanStats(stats, scanStats)
	stats.GroupsCreated = 1
	stats.MemoryBytesUsed = distinctMem.Load()
	rows, err := cp.finalizeGroupedTuples(ctx, [][]Value{{Int64Value(total)}}, stats)
	return rows, true, err
}
