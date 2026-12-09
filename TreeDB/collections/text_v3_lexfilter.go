package collections

import (
	"encoding/binary"
	"fmt"
	"regexp/syntax"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"unicode/utf8"

	"github.com/minio/minlz"
)

const (
	// textV3LexBlockFilterBytes is the fixed uncompressed size in bytes of a
	// per-lexicon-block filter:
	//   [0..7]   uint64 LE charMask
	//   [8..15]  uint64 LE bigramBloom
	//   [16..23] uint64 LE trigramBloom
	textV3LexBlockFilterBytes = 24

	// textV3LexFilterHeaderBytes is the 5-byte section header:
	//   [0]    codec (0=raw, 2=minlz)
	//   [1..4] rawLen (uint32 LE)
	textV3LexFilterHeaderBytes = 5
)

var textV3LexCharBit = func() [256]uint64 {
	var tbl [256]uint64
	for i := 0; i < 256; i++ {
		b := byte(i)
		switch {
		case b >= 'a' && b <= 'z':
			tbl[i] = uint64(1) << (b - 'a')
		case b >= '0' && b <= '9':
			tbl[i] = uint64(1) << (26 + b - '0')
		case b == '-':
			tbl[i] = uint64(1) << 36
		case b == '_':
			tbl[i] = uint64(1) << 37
		case b == '.':
			tbl[i] = uint64(1) << 38
		case b == '/':
			tbl[i] = uint64(1) << 39
		default:
			tbl[i] = uint64(1) << 40
		}
	}
	return tbl
}()

type textV3LexBlockFilter struct {
	charMask     uint64
	bigramBloom  uint64
	trigramBloom uint64
}

type textV3LexBlockQueryFilter struct {
	charMask    uint64
	bigramMask  uint64
	trigramMask uint64
}

func textV3BigramBits(b0, b1 byte) uint64 {
	x := uint64(b0) | (uint64(b1) << 8)
	h := (x + 0x9e3779b97f4a7c15) * 0xbf58476d1ce4e5b9
	h ^= h >> 30
	h *= 0x94d049bb133111eb
	h ^= h >> 31
	return (uint64(1) << (h & 63)) | (uint64(1) << ((h >> 32) & 63))
}

func textV3TrigramBits(b0, b1, b2 byte) uint64 {
	x := uint64(b0) | (uint64(b1) << 8) | (uint64(b2) << 16)
	h := (x + 0x9e3779b97f4a7c15) * 0xbf58476d1ce4e5b9
	h ^= h >> 30
	h *= 0x94d049bb133111eb
	h ^= h >> 31
	return (uint64(1) << (h & 63)) | (uint64(1) << ((h >> 32) & 63))
}

func (f *textV3LexBlockFilter) addTerm(term string) {
	n := len(term)
	for i := 0; i < n; i++ {
		f.charMask |= textV3LexCharBit[term[i]]
	}
	for i := 0; i+1 < n; i++ {
		f.bigramBloom |= textV3BigramBits(term[i], term[i+1])
	}
	for i := 0; i+2 < n; i++ {
		f.trigramBloom |= textV3TrigramBits(term[i], term[i+1], term[i+2])
	}
}

func (f textV3LexBlockFilter) mayMatch(q textV3LexBlockQueryFilter) bool {
	return (f.charMask&q.charMask) == q.charMask &&
		(f.bigramBloom&q.bigramMask) == q.bigramMask &&
		(f.trigramBloom&q.trigramMask) == q.trigramMask
}

func buildTextV3LexBlockQueryFilter(requiredLiterals []string) textV3LexBlockQueryFilter {
	var q textV3LexBlockQueryFilter
	for _, lit := range requiredLiterals {
		n := len(lit)
		for i := 0; i < n; i++ {
			q.charMask |= textV3LexCharBit[lit[i]]
		}
		for i := 0; i+1 < n; i++ {
			q.bigramMask |= textV3BigramBits(lit[i], lit[i+1])
		}
		for i := 0; i+2 < n; i++ {
			q.trigramMask |= textV3TrigramBits(lit[i], lit[i+1], lit[i+2])
		}
	}
	return q
}

func (q textV3LexBlockQueryFilter) isZero() bool {
	return q.charMask == 0 && q.bigramMask == 0 && q.trigramMask == 0
}

func encodeTextV3LexBlockFilters(filters []textV3LexBlockFilter) ([]byte, error) {
	rawLen64 := uint64(len(filters)) * textV3LexBlockFilterBytes
	if rawLen64 > textV3ZSTDMaxDecodeBytes || rawLen64 > uint64(^uint32(0)) {
		return nil, fmt.Errorf("collections: lex-filter section raw size %d exceeds decode cap %d", rawLen64, textV3ZSTDMaxDecodeBytes)
	}
	rawLen := int(rawLen64)
	raw := make([]byte, rawLen)
	for i, f := range filters {
		base := i * textV3LexBlockFilterBytes
		binary.LittleEndian.PutUint64(raw[base:base+8], f.charMask)
		binary.LittleEndian.PutUint64(raw[base+8:base+16], f.bigramBloom)
		binary.LittleEndian.PutUint64(raw[base+16:base+24], f.trigramBloom)
	}

	codec := textV3PosCodecRaw
	payload := raw
	maxBlock := textV3ZSTDMaxDecodeBytes
	if minlz.MaxBlockSize < maxBlock {
		maxBlock = minlz.MaxBlockSize
	}
	if rawLen >= textV3PositionsZSTDMinBytes && rawLen <= maxBlock {
		comp, err := textV3MinLZCompress(nil, raw)
		if err != nil {
			return nil, fmt.Errorf("collections: minlz compress lex-filter section: %w", err)
		}
		if len(comp) < len(raw) {
			codec = textV3PosCodecMinLZ
			payload = comp
		}
	}

	out := make([]byte, textV3LexFilterHeaderBytes+len(payload))
	out[0] = codec
	binary.LittleEndian.PutUint32(out[1:5], uint32(rawLen))
	copy(out[5:], payload)
	return out, nil
}

func decodeTextV3LexBlockFilters(sec []byte, numLexBlocks int) ([]textV3LexBlockFilter, error) {
	if len(sec) < textV3LexFilterHeaderBytes {
		return nil, fmt.Errorf("%w: truncated lex-filter header (%d bytes)", ErrTextV3Corrupt, len(sec))
	}
	codec := sec[0]
	rawLen := uint64(binary.LittleEndian.Uint32(sec[1:5]))
	wantRawLen := uint64(numLexBlocks) * textV3LexBlockFilterBytes
	if rawLen != wantRawLen {
		return nil, fmt.Errorf("%w: lex-filter rawLen %d != expected %d", ErrTextV3Corrupt, rawLen, wantRawLen)
	}
	if rawLen > textV3ZSTDMaxDecodeBytes {
		return nil, fmt.Errorf("%w: lex-filter rawLen %d exceeds decode cap %d", ErrTextV3Corrupt, rawLen, textV3ZSTDMaxDecodeBytes)
	}

	payload := sec[textV3LexFilterHeaderBytes:]
	var raw []byte
	switch codec {
	case textV3PosCodecRaw:
		if uint64(len(payload)) != rawLen {
			return nil, fmt.Errorf("%w: lex-filter raw payload len %d != %d", ErrTextV3Corrupt, len(payload), rawLen)
		}
		raw = payload
	case textV3PosCodecMinLZ:
		var err error
		raw, err = textV3MinLZDecompress(nil, payload)
		if err != nil {
			return nil, fmt.Errorf("%w: decompress lex-filter section: %v", ErrTextV3Corrupt, err)
		}
		if uint64(len(raw)) != rawLen {
			return nil, fmt.Errorf("%w: lex-filter decompressed len %d != %d", ErrTextV3Corrupt, len(raw), rawLen)
		}
	default:
		return nil, fmt.Errorf("%w: unknown lex-filter codec %d", ErrTextV3Corrupt, codec)
	}

	filters := make([]textV3LexBlockFilter, numLexBlocks)
	for i := 0; i < numLexBlocks; i++ {
		base := i * textV3LexBlockFilterBytes
		filters[i] = textV3LexBlockFilter{
			charMask:     binary.LittleEndian.Uint64(raw[base : base+8]),
			bigramBloom:  binary.LittleEndian.Uint64(raw[base+8 : base+16]),
			trigramBloom: binary.LittleEndian.Uint64(raw[base+16 : base+24]),
		}
	}
	return filters, nil
}

// extractSyntaxRequiredLiterals extracts literal substrings that MUST appear in
// every string matched by re, guaranteeing zero false negatives. It skips
// OpAlternate, OpQuest, OpStar, OpRepeat(min==0), and FoldCase conservatively
// and never merges literals across dropped or optional subnodes.
func extractSyntaxRequiredLiterals(re *syntax.Regexp) []string {
	if re == nil {
		return nil
	}
	return appendSyntaxRequiredLiterals(nil, re)
}

func extractExactSyntaxLiteral(re *syntax.Regexp) (string, bool) {
	if re == nil {
		return "", false
	}
	switch re.Op {
	case syntax.OpEmptyMatch:
		return "", true
	case syntax.OpLiteral:
		if re.Flags&syntax.FoldCase != 0 || slices.Contains(re.Rune, utf8.RuneError) {
			return "", false
		}
		return string(re.Rune), true
	case syntax.OpCapture:
		if len(re.Sub) != 1 {
			return "", false
		}
		return extractExactSyntaxLiteral(re.Sub[0])
	case syntax.OpConcat:
		var b strings.Builder
		for _, sub := range re.Sub {
			lit, ok := extractExactSyntaxLiteral(sub)
			if !ok {
				return "", false
			}
			b.WriteString(lit)
		}
		return b.String(), true
	default:
		return "", false
	}
}

func appendSyntaxRequiredLiterals(dst []string, re *syntax.Regexp) []string {
	if re == nil {
		return dst
	}
	switch re.Op {
	case syntax.OpLiteral:
		if re.Flags&syntax.FoldCase != 0 || len(re.Rune) == 0 {
			return dst
		}
		// Treat utf8.RuneError (U+FFFD) as a non-literal break because Go's
		// regexp engine matches U+FFFD against arbitrary invalid UTF-8 bytes
		// rather than only the 3-byte UTF-8 encoding of U+FFFD.
		segStart := 0
		for i, r := range re.Rune {
			if r == utf8.RuneError {
				if i > segStart {
					dst = append(dst, string(re.Rune[segStart:i]))
				}
				segStart = i + 1
			}
		}
		if segStart < len(re.Rune) {
			dst = append(dst, string(re.Rune[segStart:]))
		}
		return dst
	case syntax.OpCapture:
		if len(re.Sub) != 1 {
			return dst
		}
		return appendSyntaxRequiredLiterals(dst, re.Sub[0])
	case syntax.OpPlus:
		if len(re.Sub) != 1 {
			return dst
		}
		return appendSyntaxRequiredLiterals(dst, re.Sub[0])
	case syntax.OpRepeat:
		if re.Min < 1 || len(re.Sub) != 1 {
			return dst
		}
		return appendSyntaxRequiredLiterals(dst, re.Sub[0])
	case syntax.OpConcat:
		var run strings.Builder
		flush := func() {
			if run.Len() > 0 {
				dst = append(dst, run.String())
				run.Reset()
			}
		}
		for _, sub := range re.Sub {
			if lit, ok := extractExactSyntaxLiteral(sub); ok {
				run.WriteString(lit)
				continue
			}
			flush()
			dst = appendSyntaxRequiredLiterals(dst, sub)
		}
		flush()
		return dst
	default:
		// OpAlternate, OpQuest, OpStar, OpCharClass, OpAnyChar*, anchors, etc.
		return dst
	}
}

func (r *TextV3Reader) hasLexBlockFilter() bool {
	return r != nil && (r.flags&textV3FlagLexBlockFilter) != 0 && r.lexFilterLen > 0
}

func (r *TextV3Reader) loadLexBlockFilters() ([]textV3LexBlockFilter, error) {
	if !r.hasLexBlockFilter() {
		return nil, nil
	}
	r.lexFilterOnce.Do(func() {
		sec := r.cachedLexFilter
		if sec == nil {
			if r.lexFilterLen > textV3ZSTDMaxDecodeBytes+textV3LexFilterHeaderBytes {
				r.lexFilterLoadErr = fmt.Errorf("%w: lex-filter section size %d exceeds decode cap", ErrTextV3Corrupt, r.lexFilterLen)
				return
			}
			sec = make([]byte, r.lexFilterLen)
			if err := readFullAt(r.ra, sec, int64(r.lexFilterOff)); err != nil {
				r.lexFilterLoadErr = fmt.Errorf("%w: read lex-filter section: %v", ErrTextV3Corrupt, err)
				return
			}
		}
		r.lexFilters, r.lexFilterLoadErr = decodeTextV3LexBlockFilters(sec, len(r.lexBlocks))
	})
	return r.lexFilters, r.lexFilterLoadErr
}

// ScanLexiconFiltered invokes fn in sorted order for every term starting with
// prefix (or all terms when prefix == "") inside lexicon blocks whose
// per-block charmask+bigram+trigram bloom filter matches all requiredLiterals.
// When the asset has no lexicon block filter or requiredLiterals yields an
// empty mask, it falls back to ScanLexiconPrefix / ScanLexiconAll.
func (r *TextV3Reader) ScanLexiconFiltered(prefix string, requiredLiterals []string, fn func(TextV3TermInfo) (bool, error)) error {
	if r == nil || fn == nil || len(r.lexBlocks) == 0 {
		return nil
	}
	qf := buildTextV3LexBlockQueryFilter(requiredLiterals)
	if !r.hasLexBlockFilter() || qf.isZero() {
		if prefix != "" {
			return r.ScanLexiconPrefix(prefix, fn)
		}
		return r.ScanLexiconAll(fn)
	}

	filters, err := r.loadLexBlockFilters()
	if err != nil {
		return err
	}

	startBlock := 0
	endBlock := len(r.lexBlocks)
	if prefix != "" {
		var ok bool
		startBlock, endBlock, ok = r.lexiconPrefixBlockRange(prefix)
		if !ok {
			return nil
		}
	}

	var matchBlocks []int
	for b := startBlock; b < endBlock; b++ {
		if filters[b].mayMatch(qf) {
			matchBlocks = append(matchBlocks, b)
		}
	}
	if len(matchBlocks) == 0 {
		return nil
	}

	return r.scanLexiconBlockRangeFiltered(matchBlocks, textV3PostingsBatchMaxGap, textV3LexiconScanChunkBytes, func(b int, blockBytes []byte) (bool, error) {
		stop := false
		err := r.decodeLexiconBlock(blockBytes, r.lexBlocks[b].termCount, func(info TextV3TermInfo) (bool, error) {
			if prefix != "" {
				if info.Term < prefix {
					return true, nil
				}
				if !strings.HasPrefix(info.Term, prefix) {
					stop = true
					return false, nil
				}
			}
			cont, cbErr := fn(info)
			if cbErr != nil {
				return false, cbErr
			}
			if !cont {
				stop = true
				return false, nil
			}
			return true, nil
		})
		if err != nil {
			return false, err
		}
		return !stop, nil
	})
}

func (r *TextV3Reader) scanLexiconBlockRangeFiltered(matchBlocks []int, maxGap uint64, chunkLimit uint64, onBlock func(blockIdx int, blockBytes []byte) (bool, error)) error {
	if len(matchBlocks) == 0 {
		return nil
	}
	if r.cachedLexicon != nil {
		for _, b := range matchBlocks {
			lm := r.lexBlocks[b]
			cont, err := onBlock(b, r.cachedLexicon[lm.blockOff:lm.blockOff+uint64(lm.blockLen)])
			if err != nil {
				return err
			}
			if !cont {
				return nil
			}
		}
		return nil
	}

	type lexFilteredGroup struct {
		startIdx int
		endIdx   int
		startOff uint64
		endOff   uint64
	}
	groups := make([]lexFilteredGroup, 0, 4)
	for i := 0; i < len(matchBlocks); {
		first := r.lexBlocks[matchBlocks[i]]
		gStartOff := first.blockOff
		gEndOff := gStartOff + uint64(first.blockLen)
		j := i + 1
		for j < len(matchBlocks) {
			next := r.lexBlocks[matchBlocks[j]]
			if next.blockOff < gEndOff {
				break
			}
			if next.blockOff-gEndOff > maxGap {
				break
			}
			nextEndOff := next.blockOff + uint64(next.blockLen)
			if chunkLimit > 0 && nextEndOff-gStartOff > chunkLimit {
				break
			}
			gEndOff = nextEndOff
			j++
		}
		groups = append(groups, lexFilteredGroup{
			startIdx: i,
			endIdx:   j,
			startOff: gStartOff,
			endOff:   gEndOff,
		})
		i = j
	}
	if len(groups) == 0 {
		return nil
	}

	if len(groups) == 1 {
		g := groups[0]
		buf := make([]byte, g.endOff-g.startOff)
		if err := readFullAt(r.ra, buf, int64(r.lexiconOff+g.startOff)); err != nil {
			return fmt.Errorf("%w: read filtered lexicon blocks: %v", ErrTextV3Corrupt, err)
		}
		for idx := g.startIdx; idx < g.endIdx; idx++ {
			b := matchBlocks[idx]
			lm := r.lexBlocks[b]
			rel := int(lm.blockOff - g.startOff)
			cont, err := onBlock(b, buf[rel:rel+int(lm.blockLen)])
			if err != nil {
				return err
			}
			if !cont {
				return nil
			}
		}
		return nil
	}

	type groupResult struct {
		buf []byte
		err error
	}
	results := make([]chan groupResult, len(groups))
	var stop atomic.Bool
	var wg sync.WaitGroup
	launch := func(idx int) {
		ch := make(chan groupResult, 1)
		results[idx] = ch
		wg.Add(1)
		go func(g lexFilteredGroup) {
			defer wg.Done()
			if stop.Load() {
				ch <- groupResult{}
				return
			}
			buf := make([]byte, g.endOff-g.startOff)
			err := readFullAt(r.ra, buf, int64(r.lexiconOff+g.startOff))
			if err != nil {
				err = fmt.Errorf("%w: read filtered lexicon blocks: %v", ErrTextV3Corrupt, err)
			}
			ch <- groupResult{buf: buf, err: err}
		}(groups[idx])
	}

	prefetch := textV3MaxParallelReads
	if prefetch > len(groups) {
		prefetch = len(groups)
	}
	nextLaunch := 0
	for nextLaunch < prefetch {
		launch(nextLaunch)
		nextLaunch++
	}
	defer func() {
		stop.Store(true)
		wg.Wait()
	}()

	for gi, g := range groups {
		res := <-results[gi]
		results[gi] = nil
		if res.err != nil {
			return res.err
		}
		for idx := g.startIdx; idx < g.endIdx; idx++ {
			b := matchBlocks[idx]
			lm := r.lexBlocks[b]
			rel := int(lm.blockOff - g.startOff)
			cont, err := onBlock(b, res.buf[rel:rel+int(lm.blockLen)])
			if err != nil {
				return err
			}
			if !cont {
				return nil
			}
		}
		if nextLaunch < len(groups) {
			launch(nextLaunch)
			nextLaunch++
		}
	}
	return nil
}
