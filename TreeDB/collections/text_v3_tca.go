package collections

import (
	"bufio"
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"unicode"
	"unicode/utf8"
	"unsafe"

	"github.com/minio/minlz"
	"github.com/snissn/compress/zstd"
	"github.com/snissn/gomap/TreeDB/internal/crc"
)

const (
	textV3FormatVersion             uint32 = 1
	textV3FlagHasPositions          uint32 = 1 << 0
	textV3FlagZSTDLexicon           uint32 = 1 << 1
	textV3FlagZSTDPositions         uint32 = 1 << 2
	textV3FlagFooterHotTerms        uint32 = 1 << 3
	textV3FlagPosBlockSkip          uint32 = 1 << 4
	textV3FlagMinLZLexicon          uint32 = 1 << 5
	textV3FlagMinLZPositions        uint32 = 1 << 6
	textV3FlagChunkedMinLZPositions uint32 = 1 << 7
	textV3FlagLexBlockFilter        uint32 = 1 << 8
	textV3FlagBitPack256Positions   uint32 = 1 << 9
	textV3FlagMask                  uint32 = textV3FlagHasPositions | textV3FlagZSTDLexicon | textV3FlagZSTDPositions | textV3FlagFooterHotTerms | textV3FlagPosBlockSkip | textV3FlagMinLZLexicon | textV3FlagMinLZPositions | textV3FlagChunkedMinLZPositions | textV3FlagLexBlockFilter | textV3FlagBitPack256Positions
	textV3HeaderSize                       = 16
	textV3TrailerSize                      = 24
	textV3LexiconBlockSize                 = 64
	textV3LexiconBlockSizeZSTD             = 256
	textV3PostingBlockMetaSize             = 9
	textV3InitialTailReadBytes             = 64 << 10
	textV3LexiconScanChunkBytes            = 8 << 20
	textV3LexiconScanMaxPrefetch           = 4
	textV3PosSubBlockSize                  = 16
	textV3DefaultFooterMaxHotTerms         = 16384
	textV3PostingsBatchMaxGap       uint64 = 64 << 10
	textV3PostingsBatchMaxChunk     uint64 = 4 << 20
	textV3PositionsZSTDMinBytes            = 128
	textV3PosCodecRaw               byte   = 0
	textV3PosCodecZSTD              byte   = 1
	textV3PosCodecMinLZ             byte   = 2
	textV3PosCodecChunkedMinLZ      byte   = 3
	textV3PosCodecBitPack256        byte   = 4
	textV3PosChunkDocs                     = 4096
	textV3PosChunkFullReadMaxBytes  uint64 = 256 << 10
	textV3PosChunkGapBytes          uint64 = 64 << 10
	textV3MaxParallelReads                 = 16
	textV3ZSTDMaxDecodeBytes               = 256 << 20
	textV3TermArenaChunkSize               = 64 << 10
)

var textV3SplitByNonAlphaASCII = func() [128]byte {
	var lut [128]byte
	for b := byte('0'); b <= '9'; b++ {
		lut[b] = b
	}
	for b := byte('a'); b <= 'z'; b++ {
		lut[b] = b
	}
	for b := byte('A'); b <= 'Z'; b++ {
		lut[b] = b + ('a' - 'A')
	}
	return lut
}()

var (
	textV3Magic = [4]byte{'T', '3', 'I', 'X'}

	// ErrTextV3Corrupt reports that a text-v3 columnar inverted-index asset failed
	// magic, version, bounds, or checksum validation.
	ErrTextV3Corrupt = errors.New("collections: corrupt text-v3 index")

	textV3ZSTDEncPool = sync.Pool{
		New: func() any {
			enc, err := zstd.NewWriter(nil,
				zstd.WithEncoderLevel(zstd.SpeedDefault),
				zstd.WithEncoderConcurrency(1),
			)
			if err != nil {
				return err
			}
			return enc
		},
	}

	textV3ZSTDDecPool = sync.Pool{
		New: func() any {
			dec, err := zstd.NewReader(nil,
				zstd.WithDecoderConcurrency(1),
				zstd.WithDecoderMaxMemory(textV3ZSTDMaxDecodeBytes),
			)
			if err != nil {
				return err
			}
			return dec
		},
	}
)

func textV3ZSTDCompress(dst, src []byte) ([]byte, error) {
	v := textV3ZSTDEncPool.Get()
	if err, ok := v.(error); ok {
		return nil, err
	}
	enc := v.(*zstd.Encoder)
	out := enc.EncodeAll(src, dst)
	textV3ZSTDEncPool.Put(enc)
	return out, nil
}

func textV3ZSTDDecompress(dst, src []byte) ([]byte, error) {
	v := textV3ZSTDDecPool.Get()
	if err, ok := v.(error); ok {
		return nil, err
	}
	dec := v.(*zstd.Decoder)
	out, err := dec.DecodeAll(src, dst)
	textV3ZSTDDecPool.Put(dec)
	if err != nil {
		return nil, err
	}
	return out, nil
}

// textV3EncodePositionsPayload wraps a term's raw position payload with the
// 1-byte codec tag (0=raw, 1=zstd). Payloads smaller than 128 bytes or larger
// than maxDecodeBytes (the reader's ZSTD WithDecoderMaxMemory cap) are stored
// with raw codec tag 0 so the reader never rejects a valid asset.
func textV3EncodePositionsPayload(dst, compBuf, raw []byte, maxDecodeBytes int) ([]byte, []byte, error) {
	if len(raw) >= textV3PositionsZSTDMinBytes && len(raw) <= maxDecodeBytes {
		var err error
		compBuf, err = textV3ZSTDCompress(compBuf[:0], raw)
		if err != nil {
			return nil, compBuf, err
		}
		if len(compBuf) < len(raw) {
			dst = append(dst[:0], textV3PosCodecZSTD)
			dst = append(dst, compBuf...)
			return dst, compBuf, nil
		}
	}
	dst = append(dst[:0], textV3PosCodecRaw)
	dst = append(dst, raw...)
	return dst, compBuf, nil
}

func textV3MinLZCompressLevel(dst, src []byte, level int) ([]byte, error) {
	maxLen := minlz.MaxEncodedLen(len(src))
	if maxLen < 0 {
		return nil, fmt.Errorf("minlz input size %d exceeds max block size %d", len(src), minlz.MaxBlockSize)
	}
	if cap(dst) < maxLen {
		dst = make([]byte, maxLen)
	} else {
		dst = dst[:maxLen]
	}
	return minlz.Encode(dst, src, level)
}

func textV3MinLZCompress(dst, src []byte) ([]byte, error) {
	return textV3MinLZCompressLevel(dst, src, minlz.LevelFastestSIMD)
}

func textV3MinLZDecompress(dst, src []byte) ([]byte, error) {
	isMLZ, decodedLen, err := minlz.IsMinLZ(src)
	if err != nil {
		return nil, err
	}
	if !isMLZ {
		return nil, errors.New("payload is not valid minlz")
	}
	if decodedLen < 0 || decodedLen > textV3ZSTDMaxDecodeBytes {
		return nil, fmt.Errorf("minlz decoded size %d exceeds decode cap %d", decodedLen, textV3ZSTDMaxDecodeBytes)
	}
	if cap(dst) < decodedLen {
		dst = make([]byte, decodedLen)
	} else {
		dst = dst[:decodedLen]
	}
	out, err := minlz.Decode(dst, src)
	if err != nil {
		return nil, err
	}
	if len(out) != decodedLen {
		return nil, fmt.Errorf("minlz decoded size %d != header %d", len(out), decodedLen)
	}
	return out, nil
}

// textV3EncodePositionsPayloadMinLZ wraps a term's raw position payload with
// the 1-byte codec tag (0=raw, 2=minlz). Payloads smaller than 128 bytes or
// larger than min(maxDecodeBytes, minlz.MaxBlockSize) are stored with raw codec
// tag 0 so the reader never rejects a valid asset.
func textV3EncodePositionsPayloadMinLZ(dst, compBuf, raw []byte, maxDecodeBytes int) ([]byte, []byte, error) {
	maxBlock := maxDecodeBytes
	if minlz.MaxBlockSize < maxBlock {
		maxBlock = minlz.MaxBlockSize
	}
	if len(raw) >= textV3PositionsZSTDMinBytes && len(raw) <= maxBlock {
		var err error
		compBuf, err = textV3MinLZCompress(compBuf[:0], raw)
		if err != nil {
			return nil, compBuf, err
		}
		if len(compBuf) < len(raw) {
			dst = append(dst[:0], textV3PosCodecMinLZ)
			dst = append(dst, compBuf...)
			return dst, compBuf, nil
		}
	}
	dst = append(dst[:0], textV3PosCodecRaw)
	dst = append(dst, raw...)
	return dst, compBuf, nil
}

// textV3EncodePositionsChunkMinLZ wraps a single position chunk with its 1-byte
// per-chunk codec tag (0=raw, 2=minlz using LevelBalancedSIMD). Chunks smaller
// than 128 bytes, larger than min(maxDecodeBytes, minlz.MaxBlockSize), or
// incompressible fall back to raw tag 0.
func textV3EncodePositionsChunkMinLZ(dst, compBuf, raw []byte, maxDecodeBytes int) ([]byte, []byte, error) {
	maxBlock := maxDecodeBytes
	if minlz.MaxBlockSize < maxBlock {
		maxBlock = minlz.MaxBlockSize
	}
	if len(raw) >= textV3PositionsZSTDMinBytes && len(raw) <= maxBlock {
		var err error
		compBuf, err = textV3MinLZCompressLevel(compBuf[:0], raw, minlz.LevelBalancedSIMD)
		if err != nil {
			return nil, compBuf, err
		}
		if len(compBuf) < len(raw) {
			dst = append(dst[:0], textV3PosCodecMinLZ)
			dst = append(dst, compBuf...)
			return dst, compBuf, nil
		}
	}
	dst = append(dst[:0], textV3PosCodecRaw)
	dst = append(dst, raw...)
	return dst, compBuf, nil
}

func runParallelTextV3(n int, maxWorkers int, fn func(idx int)) {
	if n <= 0 {
		return
	}
	if n == 1 || maxWorkers <= 1 {
		for i := 0; i < n; i++ {
			fn(i)
		}
		return
	}
	workers := n
	if workers > maxWorkers {
		workers = maxWorkers
	}
	var next atomic.Int64
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func() {
			defer wg.Done()
			for {
				idx := int(next.Add(1) - 1)
				if idx >= n {
					return
				}
				fn(idx)
			}
		}()
	}
	wg.Wait()
}

// TextV3WriterOptions configures a TextV3Writer.
type TextV3WriterOptions struct {
	// Analyzer selects the text analyzer used by AddDocument. The zero value
	// normalizes to TextAnalyzerSimple (consistent with TextIndexDefinition);
	// pass TextAnalyzerSplitByNonAlpha for ClickHouse/Lucene tokenization.
	Analyzer        TextAnalyzer
	AnalyzerOptions *TextAnalyzerOptions
	// StorePositions records per-document token positions in a contiguous
	// positions section aligned with the 128-doc posting blocks.
	StorePositions bool
	// CompressLexicon enables ZSTD compression for each front-coded lexicon
	// block (sets header flag textV3FlagZSTDLexicon). Mutually exclusive with
	// CompressLexiconMinLZ.
	CompressLexicon bool
	// CompressLexiconMinLZ enables MinLZ compression for each front-coded
	// lexicon block (sets header flag textV3FlagMinLZLexicon). Mutually
	// exclusive with CompressLexicon.
	CompressLexiconMinLZ bool
	// CompressPositions enables ZSTD compression for per-term contiguous
	// position payloads of length >= 128 bytes (sets header flag
	// textV3FlagZSTDPositions). Ignored when StorePositions is false. Mutually
	// exclusive with CompressPositionsMinLZ.
	CompressPositions bool
	// CompressPositionsMinLZ enables MinLZ compression for per-term contiguous
	// position payloads of length >= 128 bytes (sets header flag
	// textV3FlagMinLZPositions). Ignored when StorePositions is false. Mutually
	// exclusive with CompressPositions and CompressPositionsChunkedMinLZ.
	CompressPositionsMinLZ bool
	// CompressPositionsChunkedMinLZ enables chunked MinLZ compression for
	// per-term contiguous position payloads, splitting each term into 4096-doc
	// chunks compressed independently with minlz.LevelBalancedSIMD (sets header
	// flag textV3FlagChunkedMinLZPositions). Ignored when StorePositions is
	// false. Mutually exclusive with CompressPositions,
	// CompressPositionsMinLZ, and CompressPositionsBitPack256.
	CompressPositionsChunkedMinLZ bool
	// CompressPositionsBitPack256 enables compact 256-doc BitPacked position
	// chunks with zero LZ decompression CPU and O(1) direct random access for
	// single-position chunks (sets header flag textV3FlagBitPack256Positions,
	// without textV3FlagPosBlockSkip). Ignored when StorePositions is false.
	// Mutually exclusive with CompressPositions, CompressPositionsMinLZ, and
	// CompressPositionsChunkedMinLZ.
	CompressPositionsBitPack256 bool
	// LexiconBlockTerms configures the maximum number of terms per lexicon block
	// (1..65535). When 0, defaults to 256 if CompressLexicon or
	// CompressLexiconMinLZ is true, or 64 otherwise.
	LexiconBlockTerms int
	// FooterMinDocFreq embeds a ZSTD-compressed hot-term lexicon table inside
	// the T3IX footer for terms with DocFreq >= FooterMinDocFreq (sets header
	// flag textV3FlagFooterHotTerms when at least one term qualifies). When 0
	// (default), no hot-term table is embedded.
	FooterMinDocFreq uint32
	// FooterMaxHotTerms caps the number of terms embedded in the footer hot-term
	// table when FooterMinDocFreq > 0 (keeping the highest-DocFreq terms first).
	// When 0, defaults to 16384.
	FooterMaxHotTerms int
	// BuildLexiconBlockFilter writes a compact 24-byte-per-block character-mask
	// and bigram/trigram bloom filter section (sets header flag
	// textV3FlagLexBlockFilter when at least one lexicon block exists) so infix,
	// suffix, and regexp lexicon scans can skip non-matching blocks.
	BuildLexiconBlockFilter bool
}

type textV3DocPosNode struct {
	pos  uint32
	next int32
}

type textV3TermBuilder struct {
	term      string
	docIDs    []uint32
	posCounts []uint32
	positions []uint32

	// Transient per-document staging state, valid only while docStamp == w.curDocStamp.
	docStamp    uint64
	docFirstPos uint32
	docPosHead  int32
	docPosTail  int32
	docPosCount uint32
}

// TextV3Writer builds an immutable columnar inverted-index (.tca) asset.
type TextV3Writer struct {
	opts         TextV3WriterOptions
	termMap      map[string]uint32
	termBuilders []textV3TermBuilder
	docCount     uint32

	// Chunked (never-reallocating) byte arena backing interned term strings.
	termArena [][]byte

	// Reusable per-document scratch buffers to eliminate per-doc/per-token allocations.
	tokBuf      []byte
	curDocStamp uint64
	docTermIDs  []uint32
	docPosNodes []textV3DocPosNode
}

// NewTextV3Writer creates a new builder for a text-v3 columnar inverted-index asset.
func NewTextV3Writer(opts TextV3WriterOptions) *TextV3Writer {
	return &TextV3Writer{
		opts:    opts,
		termMap: make(map[string]uint32),
	}
}

// AddDocument analyzes text with the writer's configured analyzer and indexes
// its tokens for docID. Document IDs must be dense sequential ordinals starting
// at 0 (0, 1, 2, ...) matching the columnar split row ordinals.
func (w *TextV3Writer) AddDocument(docID uint32, text string) error {
	if w == nil {
		return errors.New("collections: nil TextV3Writer")
	}
	if err := w.validateDocID(docID); err != nil {
		return err
	}

	if w.opts.Analyzer == TextAnalyzerSplitByNonAlpha {
		maxTokenBytes := DefaultSimpleTextMaxTokenBytes
		useFast := true
		if w.opts.AnalyzerOptions != nil {
			var stemmer string
			var stopWords map[string]struct{}
			var err error
			maxTokenBytes, stemmer, stopWords, err = resolveTextAnalyzerOptionsCached(TextAnalyzerSplitByNonAlpha, w.opts.AnalyzerOptions)
			if err != nil {
				return err
			}
			useFast = stemmer == "" && len(stopWords) == 0
		}
		if useFast {
			prevTerms := len(w.termBuilders)
			stamp := w.beginDocStaging()
			if err := w.addDocumentSplitByNonAlpha(text, maxTokenBytes, stamp); err != nil {
				w.rollbackDocStaging(prevTerms)
				return err
			}
			w.commitDocScratch(docID)
			return nil
		}
	}

	prevTerms := len(w.termBuilders)
	stamp := w.beginDocStaging()
	var sinkErr error
	err := AnalyzeTextToSinkWithOptions(w.opts.Analyzer, w.opts.AnalyzerOptions, text, TextTokenSinkFunc(func(tok TextToken) error {
		if tok.Term == "" {
			return nil
		}
		if w.opts.StorePositions {
			if tok.Position < 0 || uint64(tok.Position) > uint64(^uint32(0)) {
				sinkErr = fmt.Errorf("collections: invalid token position %d", tok.Position)
				return sinkErr
			}
		}
		if err := w.stageTermString(tok.Term, uint32(tok.Position), stamp); err != nil {
			sinkErr = err
			return err
		}
		return nil
	}))
	if err != nil {
		w.rollbackDocStaging(prevTerms)
		return err
	}
	if sinkErr != nil {
		w.rollbackDocStaging(prevTerms)
		return sinkErr
	}

	w.commitDocScratch(docID)
	return nil
}

// AddTokens indexes pre-analyzed tokens for docID. Document IDs must be dense
// sequential ordinals starting at 0 (0, 1, 2, ...) matching the columnar split
// row ordinals.
func (w *TextV3Writer) AddTokens(docID uint32, tokens []TextToken) error {
	if w == nil {
		return errors.New("collections: nil TextV3Writer")
	}
	if err := w.validateDocID(docID); err != nil {
		return err
	}
	if w.opts.StorePositions {
		for _, tok := range tokens {
			if tok.Term == "" {
				continue
			}
			if tok.Position < 0 || uint64(tok.Position) > uint64(^uint32(0)) {
				return fmt.Errorf("collections: invalid token position %d", tok.Position)
			}
		}
	}

	prevTerms := len(w.termBuilders)
	stamp := w.beginDocStaging()
	for _, tok := range tokens {
		if tok.Term == "" {
			continue
		}
		if err := w.stageTermString(tok.Term, uint32(tok.Position), stamp); err != nil {
			w.rollbackDocStaging(prevTerms)
			return err
		}
	}

	w.commitDocScratch(docID)
	return nil
}

func (w *TextV3Writer) validateDocID(docID uint32) error {
	if w.docCount == ^uint32(0) {
		return errors.New("collections: text-v3 docCount overflow")
	}
	if docID != w.docCount {
		return fmt.Errorf("collections: text-v3 docID %d must equal next dense ordinal %d", docID, w.docCount)
	}
	return nil
}

func (w *TextV3Writer) beginDocStaging() uint64 {
	w.curDocStamp++
	w.docTermIDs = w.docTermIDs[:0]
	w.docPosNodes = w.docPosNodes[:0]
	return w.curDocStamp
}

func (w *TextV3Writer) rollbackDocStaging(prevTerms int) {
	for i := prevTerms; i < len(w.termBuilders); i++ {
		delete(w.termMap, w.termBuilders[i].term)
	}
	clear(w.termBuilders[prevTerms:])
	w.termBuilders = w.termBuilders[:prevTerms]
	w.docTermIDs = w.docTermIDs[:0]
	w.docPosNodes = w.docPosNodes[:0]
}

func (w *TextV3Writer) internTermBytes(b []byte) string {
	if len(b) == 0 {
		return ""
	}
	n := len(b)
	if len(w.termArena) == 0 || cap(w.termArena[len(w.termArena)-1])-len(w.termArena[len(w.termArena)-1]) < n {
		chunkSize := textV3TermArenaChunkSize
		if n > chunkSize {
			chunkSize = n
		}
		w.termArena = append(w.termArena, make([]byte, 0, chunkSize))
	}
	last := len(w.termArena) - 1
	chunk := w.termArena[last]
	off := len(chunk)
	chunk = append(chunk, b...)
	w.termArena[last] = chunk
	return unsafe.String(&chunk[off], n)
}

func (w *TextV3Writer) internTermString(s string) string {
	if len(s) == 0 {
		return ""
	}
	n := len(s)
	if len(w.termArena) == 0 || cap(w.termArena[len(w.termArena)-1])-len(w.termArena[len(w.termArena)-1]) < n {
		chunkSize := textV3TermArenaChunkSize
		if n > chunkSize {
			chunkSize = n
		}
		w.termArena = append(w.termArena, make([]byte, 0, chunkSize))
	}
	last := len(w.termArena) - 1
	chunk := w.termArena[last]
	off := len(chunk)
	chunk = append(chunk, s...)
	w.termArena[last] = chunk
	return unsafe.String(&chunk[off], n)
}

func (w *TextV3Writer) stageTermID(id uint32, pos uint32, stamp uint64) error {
	tb := &w.termBuilders[id]
	if tb.docStamp != stamp {
		tb.docStamp = stamp
		w.docTermIDs = append(w.docTermIDs, id)
		if w.opts.StorePositions {
			tb.docFirstPos = pos
			tb.docPosHead = -1
			tb.docPosTail = -1
			tb.docPosCount = 1
		}
		return nil
	}
	if !w.opts.StorePositions {
		return nil
	}
	if len(w.docPosNodes) >= math.MaxInt32 {
		return errors.New("collections: text-v3 per-document positions overflow")
	}
	nodeIdx := int32(len(w.docPosNodes))
	w.docPosNodes = append(w.docPosNodes, textV3DocPosNode{pos: pos, next: -1})
	if tb.docPosHead < 0 {
		tb.docPosHead = nodeIdx
	} else {
		w.docPosNodes[tb.docPosTail].next = nodeIdx
	}
	tb.docPosTail = nodeIdx
	tb.docPosCount++
	return nil
}

func (w *TextV3Writer) stageTermBytes(tok []byte, pos uint32, stamp uint64) error {
	id, ok := w.termMap[string(tok)]
	if !ok {
		if uint64(len(w.termBuilders)) >= uint64(^uint32(0)) {
			return errors.New("collections: text-v3 term count overflow")
		}
		interned := w.internTermBytes(tok)
		id = uint32(len(w.termBuilders))
		w.termBuilders = append(w.termBuilders, textV3TermBuilder{term: interned})
		w.termMap[interned] = id
	}
	return w.stageTermID(id, pos, stamp)
}

func (w *TextV3Writer) stageTermString(term string, pos uint32, stamp uint64) error {
	id, ok := w.termMap[term]
	if !ok {
		if uint64(len(w.termBuilders)) >= uint64(^uint32(0)) {
			return errors.New("collections: text-v3 term count overflow")
		}
		interned := w.internTermString(term)
		id = uint32(len(w.termBuilders))
		w.termBuilders = append(w.termBuilders, textV3TermBuilder{term: interned})
		w.termMap[interned] = id
	}
	return w.stageTermID(id, pos, stamp)
}

func (w *TextV3Writer) flushSplitToken(tok []byte, oversized bool, position int, storePos bool, stamp uint64) (int, error) {
	if oversized {
		return position + 1, nil
	}
	if len(tok) == 0 {
		return position, nil
	}
	if storePos && uint64(position) > uint64(^uint32(0)) {
		return position, fmt.Errorf("collections: invalid token position %d", position)
	}
	if err := w.stageTermBytes(tok, uint32(position), stamp); err != nil {
		return position, err
	}
	return position + 1, nil
}

func (w *TextV3Writer) addDocumentSplitByNonAlpha(text string, maxTokenBytes int, stamp uint64) error {
	if maxTokenBytes <= 0 {
		maxTokenBytes = DefaultSimpleTextMaxTokenBytes
	}
	storePos := w.opts.StorePositions
	tokBuf := w.tokBuf[:0]
	inToken := false
	oversized := false
	position := 0

	for i := 0; i < len(text); {
		b := text[i]
		if b < utf8.RuneSelf {
			if lb := textV3SplitByNonAlphaASCII[b]; lb != 0 {
				inToken = true
				if !oversized {
					if len(tokBuf)+1 > maxTokenBytes {
						oversized = true
						tokBuf = tokBuf[:0]
					} else {
						tokBuf = append(tokBuf, lb)
					}
				}
				i++
				continue
			}
			if inToken {
				var err error
				position, err = w.flushSplitToken(tokBuf, oversized, position, storePos, stamp)
				if err != nil {
					w.tokBuf = tokBuf[:0]
					return err
				}
				oversized = false
				tokBuf = tokBuf[:0]
				inToken = false
			}
			i++
			continue
		}
		r, size := utf8.DecodeRuneInString(text[i:])
		if splitByNonAlphaTokenRune(r) {
			inToken = true
			if !oversized {
				lr := unicode.ToLower(r)
				width := utf8.RuneLen(lr)
				if len(tokBuf)+width > maxTokenBytes {
					oversized = true
					tokBuf = tokBuf[:0]
				} else {
					tokBuf = utf8.AppendRune(tokBuf, lr)
				}
			}
			i += size
			continue
		}
		if inToken {
			var err error
			position, err = w.flushSplitToken(tokBuf, oversized, position, storePos, stamp)
			if err != nil {
				w.tokBuf = tokBuf[:0]
				return err
			}
			oversized = false
			tokBuf = tokBuf[:0]
			inToken = false
		}
		i += size
	}
	if inToken {
		var err error
		if _, err = w.flushSplitToken(tokBuf, oversized, position, storePos, stamp); err != nil {
			w.tokBuf = tokBuf[:0]
			return err
		}
	}
	w.tokBuf = tokBuf[:0]
	return nil
}

func (w *TextV3Writer) commitDocScratch(docID uint32) {
	w.docCount++
	storePos := w.opts.StorePositions
	for _, id := range w.docTermIDs {
		tb := &w.termBuilders[id]
		tb.docIDs = append(tb.docIDs, docID)
		if !storePos {
			continue
		}
		cnt := tb.docPosCount
		tb.posCounts = append(tb.posCounts, cnt)
		if cnt == 1 {
			tb.positions = append(tb.positions, tb.docFirstPos)
			continue
		}
		startIdx := len(tb.positions)
		tb.positions = append(tb.positions, tb.docFirstPos)
		prev := tb.docFirstPos
		sorted := true
		for idx := tb.docPosHead; idx >= 0; idx = w.docPosNodes[idx].next {
			p := w.docPosNodes[idx].pos
			if p < prev {
				sorted = false
			}
			prev = p
			tb.positions = append(tb.positions, p)
		}
		if !sorted {
			slices.Sort(tb.positions[startIdx:])
		}
	}
}

type textV3LexBlockMeta struct {
	firstTerm string
	blockOff  uint64 // offset relative to lexiconSectionOff
	blockLen  uint32
	termCount uint16
}

// TextV3TermInfo holds the lexicon metadata for a single indexed term.
type TextV3TermInfo struct {
	Term         string
	DocFreq      uint32
	PostingsOff  uint64
	PostingsLen  uint32
	PositionsOff uint64
	PositionsLen uint32
}

// WriteTo serializes the complete text-v3 columnar inverted-index asset to w.
func (w *TextV3Writer) WriteTo(out io.Writer) (int64, error) {
	if w == nil {
		return 0, errors.New("collections: nil TextV3Writer")
	}
	if out == nil {
		return 0, errors.New("collections: nil io.Writer")
	}

	if w.opts.LexiconBlockTerms < 0 || w.opts.LexiconBlockTerms > 65535 {
		return 0, fmt.Errorf("collections: invalid LexiconBlockTerms %d (must be 0..65535)", w.opts.LexiconBlockTerms)
	}
	if w.opts.FooterMaxHotTerms < 0 {
		return 0, fmt.Errorf("collections: invalid FooterMaxHotTerms %d (must be >= 0)", w.opts.FooterMaxHotTerms)
	}
	if w.opts.CompressLexicon && w.opts.CompressLexiconMinLZ {
		return 0, errors.New("collections: CompressLexicon and CompressLexiconMinLZ are mutually exclusive")
	}
	posCompressModes := 0
	if w.opts.CompressPositions {
		posCompressModes++
	}
	if w.opts.CompressPositionsMinLZ {
		posCompressModes++
	}
	if w.opts.CompressPositionsChunkedMinLZ {
		posCompressModes++
	}
	if w.opts.CompressPositionsBitPack256 {
		posCompressModes++
	}
	if posCompressModes > 1 {
		return 0, errors.New("collections: CompressPositions, CompressPositionsMinLZ, CompressPositionsChunkedMinLZ, and CompressPositionsBitPack256 are mutually exclusive")
	}
	lexBlockSize := w.opts.LexiconBlockTerms
	if lexBlockSize == 0 {
		if w.opts.CompressLexicon || w.opts.CompressLexiconMinLZ {
			lexBlockSize = textV3LexiconBlockSizeZSTD
		} else {
			lexBlockSize = textV3LexiconBlockSize
		}
	}

	hasHotTerms := false
	if w.opts.FooterMinDocFreq > 0 {
		for i := range w.termBuilders {
			if uint32(len(w.termBuilders[i].docIDs)) >= w.opts.FooterMinDocFreq {
				hasHotTerms = true
				break
			}
		}
	}

	bw := bufio.NewWriterSize(out, 64<<10)
	var written uint64
	writeBytes := func(p []byte) error {
		n, err := bw.Write(p)
		written += uint64(n)
		return err
	}

	// 1. Header (16 bytes)
	var flags uint32
	if w.opts.StorePositions {
		flags |= textV3FlagHasPositions
		if w.opts.CompressPositionsBitPack256 {
			flags |= textV3FlagBitPack256Positions
		} else {
			flags |= textV3FlagPosBlockSkip
			if w.opts.CompressPositions {
				flags |= textV3FlagZSTDPositions
			} else if w.opts.CompressPositionsMinLZ {
				flags |= textV3FlagMinLZPositions
			} else if w.opts.CompressPositionsChunkedMinLZ {
				flags |= textV3FlagChunkedMinLZPositions
			}
		}
	}
	if w.opts.CompressLexicon {
		flags |= textV3FlagZSTDLexicon
	} else if w.opts.CompressLexiconMinLZ {
		flags |= textV3FlagMinLZLexicon
	}
	if hasHotTerms {
		flags |= textV3FlagFooterHotTerms
	}
	hasLexFilter := w.opts.BuildLexiconBlockFilter && len(w.termBuilders) > 0
	if hasLexFilter {
		flags |= textV3FlagLexBlockFilter
	}
	var hdr [textV3HeaderSize]byte
	copy(hdr[0:4], textV3Magic[:])
	binary.LittleEndian.PutUint32(hdr[4:8], textV3FormatVersion)
	binary.LittleEndian.PutUint32(hdr[8:12], flags)
	binary.LittleEndian.PutUint32(hdr[12:16], 0)
	if err := writeBytes(hdr[:]); err != nil {
		return int64(written), err
	}

	// Sort terms in lexicographical byte order.
	sortedIDs := make([]uint32, len(w.termBuilders))
	for i := range sortedIDs {
		sortedIDs[i] = uint32(i)
	}
	slices.SortFunc(sortedIDs, func(a, b uint32) int {
		return cmp.Compare(w.termBuilders[a].term, w.termBuilders[b].term)
	})

	termInfos := make([]TextV3TermInfo, len(sortedIDs))

	// 2. Contiguous Postings Section
	postingsSectionOff := written
	var termBuf []byte
	var blockBuf []byte
	var blockMetas []struct {
		maxDoc   uint32
		docCount uint8
		byteLen  uint32
	}
	for i, id := range sortedIDs {
		tb := &w.termBuilders[id]
		term := tb.term
		docIDs := tb.docIDs
		numBlocks := (len(docIDs) + textV3BlockSize - 1) / textV3BlockSize
		blockMetas = blockMetas[:0]
		blockBuf = blockBuf[:0]

		var prevMaxDoc uint32
		for b := 0; b < numBlocks; b++ {
			start := b * textV3BlockSize
			end := start + textV3BlockSize
			if end > len(docIDs) {
				end = len(docIDs)
			}
			chunk := docIDs[start:end]
			before := len(blockBuf)
			blockBuf = encodeTextV3DocBlock(blockBuf, chunk, prevMaxDoc, b == 0)
			encodedLen := len(blockBuf) - before
			blockMetas = append(blockMetas, struct {
				maxDoc   uint32
				docCount uint8
				byteLen  uint32
			}{
				maxDoc:   chunk[len(chunk)-1],
				docCount: uint8(len(chunk)),
				byteLen:  uint32(encodedLen),
			})
			prevMaxDoc = chunk[len(chunk)-1]
		}

		headerLen := 4 + numBlocks*textV3PostingBlockMetaSize
		totalLen := headerLen + len(blockBuf)
		if uint64(totalLen) > uint64(^uint32(0)) {
			return int64(written), fmt.Errorf("collections: postings for term %q exceed 4GiB", term)
		}
		termBuf = termBuf[:0]
		termBuf = binary.LittleEndian.AppendUint32(termBuf, uint32(numBlocks))
		for _, bm := range blockMetas {
			termBuf = binary.LittleEndian.AppendUint32(termBuf, bm.maxDoc)
			termBuf = append(termBuf, bm.docCount)
			termBuf = binary.LittleEndian.AppendUint32(termBuf, bm.byteLen)
		}
		termBuf = append(termBuf, blockBuf...)

		termInfos[i] = TextV3TermInfo{
			Term:        term,
			DocFreq:     uint32(len(docIDs)),
			PostingsOff: written,
			PostingsLen: uint32(len(termBuf)),
		}
		if err := writeBytes(termBuf); err != nil {
			return int64(written), err
		}
	}
	postingsSectionLen := written - postingsSectionOff

	// 3. Contiguous Positions Section (optional, aligned to 128-doc blocks)
	positionsSectionOff := written
	var compBuf []byte
	if w.opts.StorePositions {
		var posBlockLens []uint32
		var posOut []byte
		var chunkOut []byte
		var chunkPayloads []byte
		var chunkEndOffsets []uint32
		var bpDeltaScratch []uint32

		encodePosRange := func(tb *textV3TermBuilder, docStart, docEnd int, posCursor int) ([]byte, int, error) {
			rangeDocs := docEnd - docStart
			numBlocks := (rangeDocs + textV3BlockSize - 1) / textV3BlockSize
			posBlockLens = posBlockLens[:0]
			blockBuf = blockBuf[:0]
			for b := 0; b < numBlocks; b++ {
				start := docStart + b*textV3BlockSize
				end := start + textV3BlockSize
				if end > docEnd {
					end = docEnd
				}
				blockDocs := end - start
				numSub := (blockDocs + textV3PosSubBlockSize - 1) / textV3PosSubBlockSize
				subHeaderBytes := (numSub - 1) * 4

				before := len(blockBuf)
				for s := 0; s < subHeaderBytes; s++ {
					blockBuf = append(blockBuf, 0)
				}
				dataStart := len(blockBuf)
				for d := start; d < end; d++ {
					dInBlock := d - start
					if dInBlock > 0 && dInBlock%textV3PosSubBlockSize == 0 {
						subIdx := dInBlock/textV3PosSubBlockSize - 1
						binary.LittleEndian.PutUint32(
							blockBuf[before+subIdx*4:before+(subIdx+1)*4],
							uint32(len(blockBuf)-dataStart),
						)
					}
					tf := int(tb.posCounts[d])
					blockBuf = binary.AppendUvarint(blockBuf, uint64(tf))
					var prevPos uint32
					for p := 0; p < tf; p++ {
						pos := tb.positions[posCursor]
						posCursor++
						if p == 0 {
							blockBuf = binary.AppendUvarint(blockBuf, uint64(pos))
						} else {
							blockBuf = binary.AppendUvarint(blockBuf, uint64(pos-prevPos))
						}
						prevPos = pos
					}
				}
				posBlockLens = append(posBlockLens, uint32(len(blockBuf)-before))
			}
			totalLen := 4 + numBlocks*4 + len(blockBuf)
			if uint64(totalLen) > uint64(^uint32(0)) {
				return nil, posCursor, errors.New("exceeds 4GiB")
			}
			termBuf = termBuf[:0]
			termBuf = binary.LittleEndian.AppendUint32(termBuf, uint32(numBlocks))
			for _, bl := range posBlockLens {
				termBuf = binary.LittleEndian.AppendUint32(termBuf, bl)
			}
			termBuf = append(termBuf, blockBuf...)
			return termBuf, posCursor, nil
		}

		for i, id := range sortedIDs {
			tb := &w.termBuilders[id]
			term := tb.term
			docCount := len(tb.docIDs)
			var payload []byte

			if w.opts.CompressPositionsBitPack256 {
				var err error
				posOut, chunkPayloads, chunkEndOffsets, bpDeltaScratch, err = encodeTextV3BitPack256Term(
					posOut, chunkPayloads, chunkEndOffsets, bpDeltaScratch, tb,
				)
				if err != nil {
					return int64(written), fmt.Errorf("collections: bitpack256 positions for term %q: %w", term, err)
				}
				payload = posOut
			} else if w.opts.CompressPositionsChunkedMinLZ {
				numChunks := (docCount + textV3PosChunkDocs - 1) / textV3PosChunkDocs
				chunkEndOffsets = chunkEndOffsets[:0]
				chunkPayloads = chunkPayloads[:0]
				posCursor := 0
				for c := 0; c < numChunks; c++ {
					cStart := c * textV3PosChunkDocs
					cEnd := cStart + textV3PosChunkDocs
					if cEnd > docCount {
						cEnd = docCount
					}
					var rawChunk []byte
					var err error
					rawChunk, posCursor, err = encodePosRange(tb, cStart, cEnd, posCursor)
					if err != nil {
						return int64(written), fmt.Errorf("collections: positions for term %q exceed 4GiB", term)
					}
					chunkOut, compBuf, err = textV3EncodePositionsChunkMinLZ(chunkOut, compBuf, rawChunk, textV3ZSTDMaxDecodeBytes)
					if err != nil {
						return int64(written), fmt.Errorf("collections: chunked minlz compress positions for term %q chunk %d: %w", term, c, err)
					}
					chunkPayloads = append(chunkPayloads, chunkOut...)
					if uint64(len(chunkPayloads)) > uint64(^uint32(0)) {
						return int64(written), fmt.Errorf("collections: positions for term %q exceed 4GiB", term)
					}
					chunkEndOffsets = append(chunkEndOffsets, uint32(len(chunkPayloads)))
				}
				totalLen := 1 + 4 + uint64(numChunks)*4 + uint64(len(chunkPayloads))
				if totalLen > uint64(^uint32(0)) {
					return int64(written), fmt.Errorf("collections: positions for term %q exceed 4GiB", term)
				}
				posOut = posOut[:0]
				posOut = append(posOut, textV3PosCodecChunkedMinLZ)
				posOut = binary.LittleEndian.AppendUint32(posOut, uint32(numChunks))
				for _, endOff := range chunkEndOffsets {
					posOut = binary.LittleEndian.AppendUint32(posOut, endOff)
				}
				posOut = append(posOut, chunkPayloads...)
				payload = posOut
			} else {
				var err error
				rawTerm, _, err := encodePosRange(tb, 0, docCount, 0)
				if err != nil {
					return int64(written), fmt.Errorf("collections: positions for term %q exceed 4GiB", term)
				}
				payload = rawTerm
				if w.opts.CompressPositions || w.opts.CompressPositionsMinLZ {
					if w.opts.CompressPositions {
						posOut, compBuf, err = textV3EncodePositionsPayload(posOut, compBuf, rawTerm, textV3ZSTDMaxDecodeBytes)
						if err != nil {
							return int64(written), fmt.Errorf("collections: zstd compress positions for term %q: %w", term, err)
						}
					} else {
						posOut, compBuf, err = textV3EncodePositionsPayloadMinLZ(posOut, compBuf, rawTerm, textV3ZSTDMaxDecodeBytes)
						if err != nil {
							return int64(written), fmt.Errorf("collections: minlz compress positions for term %q: %w", term, err)
						}
					}
					if uint64(len(posOut)) > uint64(^uint32(0)) {
						return int64(written), fmt.Errorf("collections: positions for term %q exceed 4GiB", term)
					}
					payload = posOut
				}
			}

			termInfos[i].PositionsOff = written
			termInfos[i].PositionsLen = uint32(len(payload))
			if err := writeBytes(payload); err != nil {
				return int64(written), err
			}
		}
	}
	positionsSectionLen := written - positionsSectionOff

	// 4. Block-Indexed Front-Coded Sorted Lexicon
	lexiconSectionOff := written
	numLexBlocks := (len(termInfos) + lexBlockSize - 1) / lexBlockSize
	lexBlockMetas := make([]textV3LexBlockMeta, 0, numLexBlocks)
	var lexBlockFilters []textV3LexBlockFilter
	if hasLexFilter {
		lexBlockFilters = make([]textV3LexBlockFilter, 0, numLexBlocks)
	}
	var lexBuf []byte

	for b := 0; b < numLexBlocks; b++ {
		start := b * lexBlockSize
		end := start + lexBlockSize
		if end > len(termInfos) {
			end = len(termInfos)
		}
		blockOff := written - lexiconSectionOff
		count := end - start
		lexBuf = lexBuf[:0]
		lexBuf = binary.LittleEndian.AppendUint16(lexBuf, uint16(count))

		var blkFilter textV3LexBlockFilter
		var prevTerm string
		for j := start; j < end; j++ {
			info := termInfos[j]
			if hasLexFilter {
				blkFilter.addTerm(info.Term)
			}
			shared := 0
			if j > start {
				shared = commonPrefixLen(prevTerm, info.Term)
			}
			suffix := info.Term[shared:]
			lexBuf = binary.AppendUvarint(lexBuf, uint64(shared))
			lexBuf = binary.AppendUvarint(lexBuf, uint64(len(suffix)))
			lexBuf = append(lexBuf, suffix...)
			lexBuf = binary.AppendUvarint(lexBuf, uint64(info.DocFreq))
			lexBuf = binary.AppendUvarint(lexBuf, info.PostingsOff)
			lexBuf = binary.AppendUvarint(lexBuf, uint64(info.PostingsLen))
			if w.opts.StorePositions {
				lexBuf = binary.AppendUvarint(lexBuf, info.PositionsOff)
				lexBuf = binary.AppendUvarint(lexBuf, uint64(info.PositionsLen))
			}
			prevTerm = info.Term
		}
		outLex := lexBuf
		if w.opts.CompressLexicon {
			if len(lexBuf) > textV3ZSTDMaxDecodeBytes {
				return int64(written), fmt.Errorf("collections: lexicon block %d uncompressed size %d exceeds ZSTD decode cap %d", b, len(lexBuf), textV3ZSTDMaxDecodeBytes)
			}
			var err error
			compBuf, err = textV3ZSTDCompress(compBuf[:0], lexBuf)
			if err != nil {
				return int64(written), fmt.Errorf("collections: zstd compress lexicon block %d: %w", b, err)
			}
			outLex = compBuf
		} else if w.opts.CompressLexiconMinLZ {
			if len(lexBuf) > textV3ZSTDMaxDecodeBytes || len(lexBuf) > minlz.MaxBlockSize {
				return int64(written), fmt.Errorf("collections: lexicon block %d uncompressed size %d exceeds MinLZ block cap", b, len(lexBuf))
			}
			var err error
			compBuf, err = textV3MinLZCompress(compBuf[:0], lexBuf)
			if err != nil {
				return int64(written), fmt.Errorf("collections: minlz compress lexicon block %d: %w", b, err)
			}
			outLex = compBuf
		}
		if uint64(len(outLex)) > uint64(^uint32(0)) {
			return int64(written), errors.New("collections: lexicon block exceeds 4GiB")
		}
		if err := writeBytes(outLex); err != nil {
			return int64(written), err
		}
		lexBlockMetas = append(lexBlockMetas, textV3LexBlockMeta{
			firstTerm: termInfos[start].Term,
			blockOff:  blockOff,
			blockLen:  uint32(len(outLex)),
			termCount: uint16(count),
		})
		if hasLexFilter {
			lexBlockFilters = append(lexBlockFilters, blkFilter)
		}
	}
	lexiconSectionLen := written - lexiconSectionOff

	// 4b. Optional Per-Lexicon-Block Filter Section
	lexFilterSectionOff := written
	var lexFilterSectionLen uint64
	if hasLexFilter {
		filterBytes, err := encodeTextV3LexBlockFilters(lexBlockFilters)
		if err != nil {
			return int64(written), err
		}
		if err := writeBytes(filterBytes); err != nil {
			return int64(written), err
		}
		lexFilterSectionLen = written - lexFilterSectionOff
	}

	// 5. Footer
	footerOff := written
	var footerBuf []byte
	footerBuf = binary.LittleEndian.AppendUint32(footerBuf, textV3FormatVersion)
	footerBuf = binary.LittleEndian.AppendUint32(footerBuf, flags)
	footerBuf = binary.LittleEndian.AppendUint32(footerBuf, w.docCount)
	footerBuf = binary.LittleEndian.AppendUint32(footerBuf, uint32(len(termInfos)))
	footerBuf = binary.LittleEndian.AppendUint64(footerBuf, postingsSectionOff)
	footerBuf = binary.LittleEndian.AppendUint64(footerBuf, postingsSectionLen)
	footerBuf = binary.LittleEndian.AppendUint64(footerBuf, positionsSectionOff)
	footerBuf = binary.LittleEndian.AppendUint64(footerBuf, positionsSectionLen)
	footerBuf = binary.LittleEndian.AppendUint64(footerBuf, lexiconSectionOff)
	footerBuf = binary.LittleEndian.AppendUint64(footerBuf, lexiconSectionLen)
	footerBuf = binary.LittleEndian.AppendUint32(footerBuf, uint32(lexBlockSize))
	footerBuf = binary.LittleEndian.AppendUint32(footerBuf, uint32(len(lexBlockMetas)))
	for _, lm := range lexBlockMetas {
		footerBuf = binary.AppendUvarint(footerBuf, uint64(len(lm.firstTerm)))
		footerBuf = append(footerBuf, lm.firstTerm...)
		footerBuf = binary.AppendUvarint(footerBuf, lm.blockOff)
		footerBuf = binary.AppendUvarint(footerBuf, uint64(lm.blockLen))
		footerBuf = binary.AppendUvarint(footerBuf, uint64(lm.termCount))
	}
	if hasHotTerms {
		hot := make([]TextV3TermInfo, 0)
		for _, info := range termInfos {
			if info.DocFreq >= w.opts.FooterMinDocFreq {
				hot = append(hot, info)
			}
		}
		maxHot := w.opts.FooterMaxHotTerms
		if maxHot == 0 {
			maxHot = textV3DefaultFooterMaxHotTerms
		}
		if len(hot) > maxHot {
			sort.Slice(hot, func(i, j int) bool {
				if hot[i].DocFreq != hot[j].DocFreq {
					return hot[i].DocFreq > hot[j].DocFreq
				}
				return hot[i].Term < hot[j].Term
			})
			hot = hot[:maxHot]
			sort.Slice(hot, func(i, j int) bool {
				return hot[i].Term < hot[j].Term
			})
		}

		var hotBuf []byte
		hotBuf = binary.LittleEndian.AppendUint32(hotBuf, uint32(len(hot)))
		var prevTerm string
		for j, info := range hot {
			shared := 0
			if j > 0 {
				shared = commonPrefixLen(prevTerm, info.Term)
			}
			suffix := info.Term[shared:]
			hotBuf = binary.AppendUvarint(hotBuf, uint64(shared))
			hotBuf = binary.AppendUvarint(hotBuf, uint64(len(suffix)))
			hotBuf = append(hotBuf, suffix...)
			hotBuf = binary.AppendUvarint(hotBuf, uint64(info.DocFreq))
			hotBuf = binary.AppendUvarint(hotBuf, info.PostingsOff)
			hotBuf = binary.AppendUvarint(hotBuf, uint64(info.PostingsLen))
			if w.opts.StorePositions {
				hotBuf = binary.AppendUvarint(hotBuf, info.PositionsOff)
				hotBuf = binary.AppendUvarint(hotBuf, uint64(info.PositionsLen))
			}
			prevTerm = info.Term
		}
		if len(hotBuf) > textV3ZSTDMaxDecodeBytes {
			return int64(written), fmt.Errorf("collections: footer hot-term table uncompressed size %d exceeds ZSTD decode cap %d", len(hotBuf), textV3ZSTDMaxDecodeBytes)
		}
		var err error
		compBuf, err = textV3ZSTDCompress(compBuf[:0], hotBuf)
		if err != nil {
			return int64(written), fmt.Errorf("collections: zstd compress footer hot-term table: %w", err)
		}
		if uint64(len(compBuf)) > uint64(^uint32(0)) {
			return int64(written), errors.New("collections: footer hot-term table exceeds 4GiB")
		}
		footerBuf = binary.LittleEndian.AppendUint32(footerBuf, uint32(len(compBuf)))
		footerBuf = append(footerBuf, compBuf...)
	}
	if hasLexFilter {
		footerBuf = binary.LittleEndian.AppendUint64(footerBuf, lexFilterSectionOff)
		footerBuf = binary.LittleEndian.AppendUint64(footerBuf, lexFilterSectionLen)
	}
	if uint64(len(footerBuf)) > uint64(^uint32(0)) {
		return int64(written), errors.New("collections: text-v3 footer exceeds 4GiB")
	}
	footerCRC := crc.ChecksumCastagnoli(footerBuf)
	if err := writeBytes(footerBuf); err != nil {
		return int64(written), err
	}

	// 6. Fixed 24-byte Trailer
	var trailer [textV3TrailerSize]byte
	binary.LittleEndian.PutUint64(trailer[0:8], footerOff)
	binary.LittleEndian.PutUint32(trailer[8:12], uint32(len(footerBuf)))
	binary.LittleEndian.PutUint32(trailer[12:16], footerCRC)
	copy(trailer[20:24], textV3Magic[:])
	// Trailer CRC covers bytes [0:16] + magic [20:24].
	var crcInput [20]byte
	copy(crcInput[0:16], trailer[0:16])
	copy(crcInput[16:20], trailer[20:24])
	trailerCRC := crc.ChecksumCastagnoli(crcInput[:])
	binary.LittleEndian.PutUint32(trailer[16:20], trailerCRC)
	if err := writeBytes(trailer[:]); err != nil {
		return int64(written), err
	}

	if err := bw.Flush(); err != nil {
		return int64(written), err
	}
	return int64(written), nil
}

func commonPrefixLen(a, b string) int {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	i := 0
	for i < n && a[i] == b[i] {
		i++
	}
	return i
}

// TextV3Reader reads an immutable text-v3 columnar inverted-index (.tca) asset
// over any io.ReaderAt (local file, mmap, or cold S3 Range GET adapter).
// TextV3Reader is immutable after OpenTextV3Reader and safe for concurrent use.
type TextV3Reader struct {
	ra           io.ReaderAt
	size         uint64
	flags        uint32
	docCount     uint32
	termCount    uint32
	postingsOff  uint64
	postingsLen  uint64
	positionsOff uint64
	positionsLen uint64
	lexiconOff   uint64
	lexiconLen   uint64
	lexBlockSize uint32
	lexBlocks    []textV3LexBlockMeta
	// hotTerms holds the optional ZSTD-compressed hot-term lexicon table decoded
	// once from the footer at OpenTextV3Reader for 0-ReadAt lookups.
	hotTerms map[string]TextV3TermInfo
	// cachedLexicon is populated when the entire lexicon section fit inside the
	// initial tail read buffer, enabling 0-Range-GET LookupTerm calls.
	cachedLexicon []byte
	// Optional per-lexicon-block filter section metadata and lazy decoded cache.
	lexFilterOff     uint64
	lexFilterLen     uint64
	cachedLexFilter  []byte
	lexFilterOnce    sync.Once
	lexFilters       []textV3LexBlockFilter
	lexFilterLoadErr error
}

// OpenTextV3Reader validates the header, trailer, and CRC32C-protected footer
// of a text-v3 asset and caches the sparse lexicon block index in memory.
func OpenTextV3Reader(ra io.ReaderAt, size int64) (*TextV3Reader, error) {
	if ra == nil {
		return nil, fmt.Errorf("%w: nil ReaderAt", ErrTextV3Corrupt)
	}
	if size < textV3HeaderSize+textV3TrailerSize {
		return nil, fmt.Errorf("%w: size %d too small", ErrTextV3Corrupt, size)
	}
	usize := uint64(size)

	// Read trailing window (up to 64 KiB). For small splits this reads the
	// entire file in a single Range GET.
	tailLen := usize
	if tailLen > textV3InitialTailReadBytes {
		tailLen = textV3InitialTailReadBytes
	}
	tailOff := usize - tailLen
	tailBuf := make([]byte, tailLen)
	if err := readFullAt(ra, tailBuf, int64(tailOff)); err != nil {
		return nil, fmt.Errorf("%w: read tail: %v", ErrTextV3Corrupt, err)
	}

	// Validate 16-byte header at offset 0.
	var hdrBuf [textV3HeaderSize]byte
	if tailOff == 0 {
		copy(hdrBuf[:], tailBuf[:textV3HeaderSize])
	} else {
		if err := readFullAt(ra, hdrBuf[:], 0); err != nil {
			return nil, fmt.Errorf("%w: read header: %v", ErrTextV3Corrupt, err)
		}
	}
	if [4]byte(hdrBuf[0:4]) != textV3Magic {
		return nil, fmt.Errorf("%w: invalid header magic", ErrTextV3Corrupt)
	}
	hdrVersion := binary.LittleEndian.Uint32(hdrBuf[4:8])
	if hdrVersion != textV3FormatVersion {
		return nil, fmt.Errorf("%w: unsupported version %d", ErrTextV3Corrupt, hdrVersion)
	}
	hdrFlags := binary.LittleEndian.Uint32(hdrBuf[8:12])
	if hdrFlags&^textV3FlagMask != 0 {
		return nil, fmt.Errorf("%w: unknown flags 0x%x", ErrTextV3Corrupt, hdrFlags)
	}
	if binary.LittleEndian.Uint32(hdrBuf[12:16]) != 0 {
		return nil, fmt.Errorf("%w: non-zero reserved header field", ErrTextV3Corrupt)
	}

	// Validate 24-byte trailer.
	trailer := tailBuf[len(tailBuf)-textV3TrailerSize:]
	if [4]byte(trailer[20:24]) != textV3Magic {
		return nil, fmt.Errorf("%w: invalid trailer magic", ErrTextV3Corrupt)
	}
	var crcInput [20]byte
	copy(crcInput[0:16], trailer[0:16])
	copy(crcInput[16:20], trailer[20:24])
	wantTrailerCRC := binary.LittleEndian.Uint32(trailer[16:20])
	if got := crc.ChecksumCastagnoli(crcInput[:]); got != wantTrailerCRC {
		return nil, fmt.Errorf("%w: trailer CRC32C mismatch (got 0x%08x want 0x%08x)", ErrTextV3Corrupt, got, wantTrailerCRC)
	}

	footerOff := binary.LittleEndian.Uint64(trailer[0:8])
	footerLen := uint64(binary.LittleEndian.Uint32(trailer[8:12]))
	wantFooterCRC := binary.LittleEndian.Uint32(trailer[12:16])

	trailerOff := usize - textV3TrailerSize
	if footerOff < textV3HeaderSize || footerOff > trailerOff || footerLen > trailerOff-footerOff || footerOff+footerLen != trailerOff {
		return nil, fmt.Errorf("%w: footer bounds [%d, %d) invalid for file size %d", ErrTextV3Corrupt, footerOff, footerOff+footerLen, usize)
	}

	// Extract or read footer bytes.
	var footerBuf []byte
	if footerOff >= tailOff {
		rel := footerOff - tailOff
		footerBuf = tailBuf[rel : rel+footerLen]
	} else {
		footerBuf = make([]byte, footerLen)
		if err := readFullAt(ra, footerBuf, int64(footerOff)); err != nil {
			return nil, fmt.Errorf("%w: read footer: %v", ErrTextV3Corrupt, err)
		}
	}
	if got := crc.ChecksumCastagnoli(footerBuf); got != wantFooterCRC {
		return nil, fmt.Errorf("%w: footer CRC32C mismatch (got 0x%08x want 0x%08x)", ErrTextV3Corrupt, got, wantFooterCRC)
	}

	// Parse fixed footer header (72 bytes).
	const minFooterLen = 4 + 4 + 4 + 4 + 8*6 + 4 + 4
	if len(footerBuf) < minFooterLen {
		return nil, fmt.Errorf("%w: truncated footer (%d bytes)", ErrTextV3Corrupt, len(footerBuf))
	}
	fVer := binary.LittleEndian.Uint32(footerBuf[0:4])
	fFlags := binary.LittleEndian.Uint32(footerBuf[4:8])
	if fVer != hdrVersion || fFlags != hdrFlags {
		return nil, fmt.Errorf("%w: header/footer version or flags mismatch", ErrTextV3Corrupt)
	}
	docCount := binary.LittleEndian.Uint32(footerBuf[8:12])
	termCount := binary.LittleEndian.Uint32(footerBuf[12:16])
	postingsOff := binary.LittleEndian.Uint64(footerBuf[16:24])
	postingsLen := binary.LittleEndian.Uint64(footerBuf[24:32])
	positionsOff := binary.LittleEndian.Uint64(footerBuf[32:40])
	positionsLen := binary.LittleEndian.Uint64(footerBuf[40:48])
	lexiconOff := binary.LittleEndian.Uint64(footerBuf[48:56])
	lexiconLen := binary.LittleEndian.Uint64(footerBuf[56:64])
	lexBlockSize := binary.LittleEndian.Uint32(footerBuf[64:68])
	numLexBlocks := binary.LittleEndian.Uint32(footerBuf[68:72])

	// Validate section layout.
	if postingsOff != textV3HeaderSize || postingsLen > footerOff-postingsOff {
		return nil, fmt.Errorf("%w: invalid postings section bounds", ErrTextV3Corrupt)
	}
	if positionsOff != postingsOff+postingsLen || positionsLen > footerOff-positionsOff {
		return nil, fmt.Errorf("%w: invalid positions section bounds", ErrTextV3Corrupt)
	}
	if (fFlags&textV3FlagHasPositions) == 0 && positionsLen != 0 {
		return nil, fmt.Errorf("%w: non-empty positions section without positions flag", ErrTextV3Corrupt)
	}
	if (fFlags&textV3FlagHasPositions) == 0 && (fFlags&textV3FlagZSTDPositions) != 0 {
		return nil, fmt.Errorf("%w: zstd positions flag set without positions flag", ErrTextV3Corrupt)
	}
	if (fFlags&textV3FlagHasPositions) == 0 && (fFlags&textV3FlagMinLZPositions) != 0 {
		return nil, fmt.Errorf("%w: minlz positions flag set without positions flag", ErrTextV3Corrupt)
	}
	if (fFlags&textV3FlagHasPositions) == 0 && (fFlags&textV3FlagChunkedMinLZPositions) != 0 {
		return nil, fmt.Errorf("%w: chunked minlz positions flag set without positions flag", ErrTextV3Corrupt)
	}
	if (fFlags&textV3FlagHasPositions) == 0 && (fFlags&textV3FlagBitPack256Positions) != 0 {
		return nil, fmt.Errorf("%w: bitpack256 positions flag set without positions flag", ErrTextV3Corrupt)
	}
	if (fFlags&textV3FlagZSTDLexicon) != 0 && (fFlags&textV3FlagMinLZLexicon) != 0 {
		return nil, fmt.Errorf("%w: zstd and minlz lexicon flags are mutually exclusive", ErrTextV3Corrupt)
	}
	{
		posFlags := 0
		if (fFlags & textV3FlagZSTDPositions) != 0 {
			posFlags++
		}
		if (fFlags & textV3FlagMinLZPositions) != 0 {
			posFlags++
		}
		if (fFlags & textV3FlagChunkedMinLZPositions) != 0 {
			posFlags++
		}
		if (fFlags & textV3FlagBitPack256Positions) != 0 {
			posFlags++
		}
		if posFlags > 1 {
			return nil, fmt.Errorf("%w: zstd, minlz, chunked minlz, and bitpack256 positions flags are mutually exclusive", ErrTextV3Corrupt)
		}
	}
	if (fFlags&textV3FlagBitPack256Positions) != 0 && (fFlags&textV3FlagPosBlockSkip) != 0 {
		return nil, fmt.Errorf("%w: bitpack256 positions and pos block skip flags are mutually exclusive", ErrTextV3Corrupt)
	}
	if (fFlags&textV3FlagHasPositions) == 0 && (fFlags&textV3FlagPosBlockSkip) != 0 {
		return nil, fmt.Errorf("%w: pos block skip flag set without positions flag", ErrTextV3Corrupt)
	}
	if lexiconOff != positionsOff+positionsLen || lexiconLen > footerOff-lexiconOff {
		return nil, fmt.Errorf("%w: invalid lexicon section bounds", ErrTextV3Corrupt)
	}
	if (fFlags&textV3FlagLexBlockFilter) == 0 && lexiconOff+lexiconLen != footerOff {
		return nil, fmt.Errorf("%w: invalid lexicon section bounds", ErrTextV3Corrupt)
	}
	if lexBlockSize == 0 || lexBlockSize > 65535 {
		return nil, fmt.Errorf("%w: invalid lexicon block size %d", ErrTextV3Corrupt, lexBlockSize)
	}
	if termCount == 0 && numLexBlocks != 0 {
		return nil, fmt.Errorf("%w: non-zero lexicon blocks for empty index", ErrTextV3Corrupt)
	}
	if termCount > 0 && (numLexBlocks == 0 || numLexBlocks > termCount) {
		return nil, fmt.Errorf("%w: invalid lexicon block count %d for %d terms", ErrTextV3Corrupt, numLexBlocks, termCount)
	}

	// Parse sparse lexicon block index.
	off := minFooterLen
	lexBlocks := make([]textV3LexBlockMeta, numLexBlocks)
	var sumTerms uint64
	for i := uint32(0); i < numLexBlocks; i++ {
		tlen, n := binary.Uvarint(footerBuf[off:])
		if n <= 0 || tlen > uint64(len(footerBuf)-off-n) {
			return nil, fmt.Errorf("%w: corrupt lexicon block %d term len", ErrTextV3Corrupt, i)
		}
		off += n
		firstTerm := string(footerBuf[off : off+int(tlen)])
		off += int(tlen)
		if i > 0 && firstTerm <= lexBlocks[i-1].firstTerm {
			return nil, fmt.Errorf("%w: unsorted lexicon block index", ErrTextV3Corrupt)
		}

		bOff, n := binary.Uvarint(footerBuf[off:])
		if n <= 0 {
			return nil, fmt.Errorf("%w: corrupt lexicon block %d offset", ErrTextV3Corrupt, i)
		}
		off += n
		bLen, n := binary.Uvarint(footerBuf[off:])
		if n <= 0 || bLen == 0 || bLen > uint64(^uint32(0)) {
			return nil, fmt.Errorf("%w: corrupt lexicon block %d len", ErrTextV3Corrupt, i)
		}
		off += n
		tCount, n := binary.Uvarint(footerBuf[off:])
		if n <= 0 || tCount == 0 || tCount > uint64(lexBlockSize) {
			return nil, fmt.Errorf("%w: corrupt lexicon block %d term count", ErrTextV3Corrupt, i)
		}
		off += n

		if bOff > lexiconLen || bLen > lexiconLen-bOff {
			return nil, fmt.Errorf("%w: lexicon block %d out of section bounds", ErrTextV3Corrupt, i)
		}
		sumTerms += tCount
		lexBlocks[i] = textV3LexBlockMeta{
			firstTerm: firstTerm,
			blockOff:  bOff,
			blockLen:  uint32(bLen),
			termCount: uint16(tCount),
		}
	}
	var hotTerms map[string]TextV3TermInfo
	if (fFlags & textV3FlagFooterHotTerms) != 0 {
		if len(footerBuf)-off < 4 {
			return nil, fmt.Errorf("%w: truncated footer hot-term length", ErrTextV3Corrupt)
		}
		hotCompLen := binary.LittleEndian.Uint32(footerBuf[off : off+4])
		off += 4
		if uint64(hotCompLen) > uint64(len(footerBuf)-off) {
			return nil, fmt.Errorf("%w: truncated footer hot-term payload", ErrTextV3Corrupt)
		}
		hotRaw, err := textV3ZSTDDecompress(nil, footerBuf[off:off+int(hotCompLen)])
		if err != nil {
			return nil, fmt.Errorf("%w: decompress footer hot-term table: %v", ErrTextV3Corrupt, err)
		}
		off += int(hotCompLen)

		if len(hotRaw) < 4 {
			return nil, fmt.Errorf("%w: truncated footer hot-term count", ErrTextV3Corrupt)
		}
		hotCount := binary.LittleEndian.Uint32(hotRaw[0:4])
		if hotCount > termCount {
			return nil, fmt.Errorf("%w: footer hot-term count %d > termCount %d", ErrTextV3Corrupt, hotCount, termCount)
		}
		hotTerms = make(map[string]TextV3TermInfo, hotCount)
		hOff := 4
		hasPos := (fFlags & textV3FlagHasPositions) != 0
		var termBuf []byte
		var prevTerm string
		for i := uint32(0); i < hotCount; i++ {
			shared, n := binary.Uvarint(hotRaw[hOff:])
			if n <= 0 || shared > uint64(len(termBuf)) {
				return nil, fmt.Errorf("%w: corrupt footer hot-term shared prefix len", ErrTextV3Corrupt)
			}
			hOff += n
			suffixLen, n := binary.Uvarint(hotRaw[hOff:])
			if n <= 0 || suffixLen > uint64(len(hotRaw)-hOff-n) {
				return nil, fmt.Errorf("%w: corrupt footer hot-term suffix len", ErrTextV3Corrupt)
			}
			hOff += n
			termBuf = append(termBuf[:int(shared)], hotRaw[hOff:hOff+int(suffixLen)]...)
			hOff += int(suffixLen)

			docFreq, n := binary.Uvarint(hotRaw[hOff:])
			if n <= 0 || docFreq == 0 || docFreq > uint64(^uint32(0)) {
				return nil, fmt.Errorf("%w: corrupt footer hot-term docFreq", ErrTextV3Corrupt)
			}
			hOff += n
			postOff, n := binary.Uvarint(hotRaw[hOff:])
			if n <= 0 {
				return nil, fmt.Errorf("%w: corrupt footer hot-term postingsOff", ErrTextV3Corrupt)
			}
			hOff += n
			postLen, n := binary.Uvarint(hotRaw[hOff:])
			if n <= 0 || postLen > uint64(^uint32(0)) {
				return nil, fmt.Errorf("%w: corrupt footer hot-term postingsLen", ErrTextV3Corrupt)
			}
			hOff += n

			var posOff, posLen uint64
			if hasPos {
				posOff, n = binary.Uvarint(hotRaw[hOff:])
				if n <= 0 {
					return nil, fmt.Errorf("%w: corrupt footer hot-term positionsOff", ErrTextV3Corrupt)
				}
				hOff += n
				posLen, n = binary.Uvarint(hotRaw[hOff:])
				if n <= 0 || posLen > uint64(^uint32(0)) {
					return nil, fmt.Errorf("%w: corrupt footer hot-term positionsLen", ErrTextV3Corrupt)
				}
				hOff += n
			}

			term := string(termBuf)
			if i > 0 && term <= prevTerm {
				return nil, fmt.Errorf("%w: unsorted terms in footer hot-term table", ErrTextV3Corrupt)
			}
			prevTerm = term

			info := TextV3TermInfo{
				Term:         term,
				DocFreq:      uint32(docFreq),
				PostingsOff:  postOff,
				PostingsLen:  uint32(postLen),
				PositionsOff: posOff,
				PositionsLen: uint32(posLen),
			}
			if info.PostingsOff < postingsOff ||
				info.PostingsOff > postingsOff+postingsLen ||
				uint64(info.PostingsLen) > (postingsOff+postingsLen)-info.PostingsOff {
				return nil, fmt.Errorf("%w: footer hot-term %q postings out of bounds", ErrTextV3Corrupt, info.Term)
			}
			if hasPos {
				if info.PositionsOff < positionsOff ||
					info.PositionsOff > positionsOff+positionsLen ||
					uint64(info.PositionsLen) > (positionsOff+positionsLen)-info.PositionsOff {
					return nil, fmt.Errorf("%w: footer hot-term %q positions out of bounds", ErrTextV3Corrupt, info.Term)
				}
			}
			hotTerms[term] = info
		}
		if hOff != len(hotRaw) {
			return nil, fmt.Errorf("%w: trailing bytes in footer hot-term table", ErrTextV3Corrupt)
		}
	}
	var lexFilterOff, lexFilterLen uint64
	if (fFlags & textV3FlagLexBlockFilter) != 0 {
		if len(footerBuf)-off < 16 {
			return nil, fmt.Errorf("%w: truncated footer lex-filter bounds", ErrTextV3Corrupt)
		}
		lexFilterOff = binary.LittleEndian.Uint64(footerBuf[off : off+8])
		lexFilterLen = binary.LittleEndian.Uint64(footerBuf[off+8 : off+16])
		off += 16
		if lexFilterOff != lexiconOff+lexiconLen || lexFilterLen > footerOff-lexFilterOff || lexFilterOff+lexFilterLen != footerOff {
			return nil, fmt.Errorf("%w: invalid lex-filter section bounds", ErrTextV3Corrupt)
		}
		if numLexBlocks == 0 {
			if lexFilterLen != 0 {
				return nil, fmt.Errorf("%w: non-empty lex-filter section for empty lexicon", ErrTextV3Corrupt)
			}
		} else if lexFilterLen < textV3LexFilterHeaderBytes {
			return nil, fmt.Errorf("%w: truncated lex-filter section (%d bytes)", ErrTextV3Corrupt, lexFilterLen)
		}
	}

	if off != len(footerBuf) {
		return nil, fmt.Errorf("%w: trailing bytes in footer", ErrTextV3Corrupt)
	}
	if sumTerms != uint64(termCount) {
		return nil, fmt.Errorf("%w: lexicon block term sum %d != termCount %d", ErrTextV3Corrupt, sumTerms, termCount)
	}

	var cachedLex []byte
	if lexiconLen > 0 && lexiconOff >= tailOff {
		rel := lexiconOff - tailOff
		cachedLex = make([]byte, lexiconLen)
		copy(cachedLex, tailBuf[rel:rel+lexiconLen])
	}
	var cachedLexFilter []byte
	if lexFilterLen > 0 && lexFilterOff >= tailOff {
		rel := lexFilterOff - tailOff
		cachedLexFilter = make([]byte, lexFilterLen)
		copy(cachedLexFilter, tailBuf[rel:rel+lexFilterLen])
	}

	return &TextV3Reader{
		ra:              ra,
		size:            usize,
		flags:           fFlags,
		docCount:        docCount,
		termCount:       termCount,
		postingsOff:     postingsOff,
		postingsLen:     postingsLen,
		positionsOff:    positionsOff,
		positionsLen:    positionsLen,
		lexiconOff:      lexiconOff,
		lexiconLen:      lexiconLen,
		lexBlockSize:    lexBlockSize,
		lexBlocks:       lexBlocks,
		hotTerms:        hotTerms,
		cachedLexicon:   cachedLex,
		lexFilterOff:    lexFilterOff,
		lexFilterLen:    lexFilterLen,
		cachedLexFilter: cachedLexFilter,
	}, nil
}

// DocCount returns the number of documents indexed in this asset.
func (r *TextV3Reader) DocCount() uint32 {
	if r == nil {
		return 0
	}
	return r.docCount
}

// TermCount returns the number of unique terms in this asset.
func (r *TextV3Reader) TermCount() uint32 {
	if r == nil {
		return 0
	}
	return r.termCount
}

// HasPositions reports whether this asset contains a positions section.
func (r *TextV3Reader) HasPositions() bool {
	if r == nil {
		return false
	}
	return (r.flags & textV3FlagHasPositions) != 0
}

func (r *TextV3Reader) hasZSTDLexicon() bool {
	return r != nil && (r.flags&textV3FlagZSTDLexicon) != 0
}

func (r *TextV3Reader) hasMinLZLexicon() bool {
	return r != nil && (r.flags&textV3FlagMinLZLexicon) != 0
}

func (r *TextV3Reader) hasCompressedLexicon() bool {
	return r != nil && (r.flags&(textV3FlagZSTDLexicon|textV3FlagMinLZLexicon)) != 0
}

func (r *TextV3Reader) hasZSTDPositions() bool {
	return r != nil && (r.flags&textV3FlagZSTDPositions) != 0
}

func (r *TextV3Reader) hasMinLZPositions() bool {
	return r != nil && (r.flags&textV3FlagMinLZPositions) != 0
}

func (r *TextV3Reader) hasChunkedMinLZPositions() bool {
	return r != nil && (r.flags&textV3FlagChunkedMinLZPositions) != 0
}

func (r *TextV3Reader) hasBitPack256Positions() bool {
	return r != nil && (r.flags&textV3FlagBitPack256Positions) != 0
}

func (r *TextV3Reader) hasChunkedPositions() bool {
	return r != nil && (r.flags&(textV3FlagChunkedMinLZPositions|textV3FlagBitPack256Positions)) != 0
}

func (r *TextV3Reader) hasCompressedPositions() bool {
	return r != nil && (r.flags&(textV3FlagZSTDPositions|textV3FlagMinLZPositions|textV3FlagChunkedMinLZPositions|textV3FlagBitPack256Positions)) != 0
}

func (r *TextV3Reader) hasPosBlockSkip() bool {
	return r != nil && (r.flags&textV3FlagPosBlockSkip) != 0
}

// LookupTerm looks up exact term metadata in the block-indexed front-coded lexicon.
// Performs 0 Range GETs if the term is in the footer hot-term table or the lexicon
// fit in the footer tail read, or at most 1 Range GET otherwise.
func (r *TextV3Reader) LookupTerm(term string) (TextV3TermInfo, bool, error) {
	if r == nil || len(r.lexBlocks) == 0 {
		return TextV3TermInfo{}, false, nil
	}
	if r.hotTerms != nil {
		if info, ok := r.hotTerms[term]; ok {
			return info, true, nil
		}
	}
	// Find the last block with firstTerm <= term.
	idx := sort.Search(len(r.lexBlocks), func(i int) bool {
		return r.lexBlocks[i].firstTerm > term
	}) - 1
	if idx < 0 {
		return TextV3TermInfo{}, false, nil
	}

	blockBytes, err := r.readLexiconBlockBytes(idx)
	if err != nil {
		return TextV3TermInfo{}, false, err
	}

	var found TextV3TermInfo
	var ok bool
	err = r.decodeLexiconBlock(blockBytes, r.lexBlocks[idx].termCount, func(info TextV3TermInfo) (bool, error) {
		if info.Term == term {
			found = info
			ok = true
			return false, nil
		}
		if info.Term > term {
			return false, nil
		}
		return true, nil
	})
	if err != nil {
		return TextV3TermInfo{}, false, err
	}
	return found, ok, nil
}

// LookupTermsBatch looks up exact term metadata for multiple terms in one batch.
// When the lexicon is not cached in memory, distinct target lexicon blocks are
// coalesced (gaps <= 64 KiB, chunks <= 4 MiB) and fetched concurrently with
// bounded concurrency (up to 8 parallel ReadAt calls). Returns parallel slices
// (infos, found) in the exact order of terms.
func (r *TextV3Reader) LookupTermsBatch(terms []string) ([]TextV3TermInfo, []bool, error) {
	if len(terms) == 0 {
		return nil, nil, nil
	}
	infos := make([]TextV3TermInfo, len(terms))
	found := make([]bool, len(terms))
	if r == nil || len(r.lexBlocks) == 0 {
		return infos, found, nil
	}
	if len(terms) == 1 {
		if terms[0] == "" {
			return infos, found, nil
		}
		info, ok, err := r.LookupTerm(terms[0])
		if err != nil {
			return nil, nil, err
		}
		infos[0] = info
		found[0] = ok
		return infos, found, nil
	}

	type termReq struct {
		blockIdx int
		origIdx  int
		term     string
	}
	reqs := make([]termReq, 0, len(terms))
	for i, term := range terms {
		if term == "" {
			continue
		}
		if r.hotTerms != nil {
			if info, ok := r.hotTerms[term]; ok {
				infos[i] = info
				found[i] = true
				continue
			}
		}
		idx := sort.Search(len(r.lexBlocks), func(j int) bool {
			return r.lexBlocks[j].firstTerm > term
		}) - 1
		if idx < 0 {
			continue
		}
		reqs = append(reqs, termReq{blockIdx: idx, origIdx: i, term: term})
	}
	if len(reqs) == 0 {
		return infos, found, nil
	}

	sort.Slice(reqs, func(i, j int) bool {
		if reqs[i].blockIdx != reqs[j].blockIdx {
			return reqs[i].blockIdx < reqs[j].blockIdx
		}
		return reqs[i].term < reqs[j].term
	})

	type blockTask struct {
		blockIdx int
		reqStart int
		reqEnd   int
	}
	tasks := make([]blockTask, 0, len(reqs))
	for i := 0; i < len(reqs); {
		j := i + 1
		for j < len(reqs) && reqs[j].blockIdx == reqs[i].blockIdx {
			j++
		}
		tasks = append(tasks, blockTask{blockIdx: reqs[i].blockIdx, reqStart: i, reqEnd: j})
		i = j
	}

	matchBlock := func(task blockTask, blockBytes []byte) error {
		ri := task.reqStart
		return r.decodeLexiconBlock(blockBytes, r.lexBlocks[task.blockIdx].termCount, func(info TextV3TermInfo) (bool, error) {
			for ri < task.reqEnd && reqs[ri].term < info.Term {
				ri++
			}
			for ri < task.reqEnd && reqs[ri].term == info.Term {
				infos[reqs[ri].origIdx] = info
				found[reqs[ri].origIdx] = true
				ri++
			}
			return ri < task.reqEnd, nil
		})
	}

	if r.cachedLexicon != nil {
		if r.hasCompressedLexicon() && len(tasks) > 1 {
			taskErrs := make([]error, len(tasks))
			runParallelTextV3(len(tasks), textV3MaxParallelReads, func(tIdx int) {
				task := tasks[tIdx]
				lm := r.lexBlocks[task.blockIdx]
				taskErrs[tIdx] = matchBlock(task, r.cachedLexicon[lm.blockOff:lm.blockOff+uint64(lm.blockLen)])
			})
			for _, err := range taskErrs {
				if err != nil {
					return nil, nil, err
				}
			}
			return infos, found, nil
		}
		for _, task := range tasks {
			lm := r.lexBlocks[task.blockIdx]
			if err := matchBlock(task, r.cachedLexicon[lm.blockOff:lm.blockOff+uint64(lm.blockLen)]); err != nil {
				return nil, nil, err
			}
		}
		return infos, found, nil
	}

	// Coalesce nearby lexicon blocks and fetch disjoint chunks concurrently.
	type blockGroup struct {
		off      uint64
		end      uint64
		startIdx int
		endIdx   int
	}
	groups := make([]blockGroup, 0, len(tasks))
	for gStart := 0; gStart < len(tasks); {
		lm0 := r.lexBlocks[tasks[gStart].blockIdx]
		groupOff := lm0.blockOff
		groupEnd := groupOff + uint64(lm0.blockLen)
		gEnd := gStart + 1
		for gEnd < len(tasks) {
			lmN := r.lexBlocks[tasks[gEnd].blockIdx]
			nextOff := lmN.blockOff
			nextEnd := nextOff + uint64(lmN.blockLen)
			if nextOff > groupEnd && nextOff-groupEnd > textV3PostingsBatchMaxGap {
				break
			}
			candEnd := groupEnd
			if nextEnd > candEnd {
				candEnd = nextEnd
			}
			if candEnd-groupOff > textV3PostingsBatchMaxChunk {
				break
			}
			groupEnd = candEnd
			gEnd++
		}
		groups = append(groups, blockGroup{
			off:      groupOff,
			end:      groupEnd,
			startIdx: gStart,
			endIdx:   gEnd,
		})
		gStart = gEnd
	}

	groupErrs := make([]error, len(groups))
	runParallelTextV3(len(groups), textV3MaxParallelReads, func(g int) {
		grp := groups[g]
		buf := make([]byte, grp.end-grp.off)
		if err := readFullAt(r.ra, buf, int64(r.lexiconOff+grp.off)); err != nil {
			groupErrs[g] = fmt.Errorf("%w: read lexicon batch: %v", ErrTextV3Corrupt, err)
			return
		}
		for tIdx := grp.startIdx; tIdx < grp.endIdx; tIdx++ {
			task := tasks[tIdx]
			lm := r.lexBlocks[task.blockIdx]
			relOff := lm.blockOff - grp.off
			if err := matchBlock(task, buf[relOff:relOff+uint64(lm.blockLen)]); err != nil {
				groupErrs[g] = err
				return
			}
		}
	})
	for _, err := range groupErrs {
		if err != nil {
			return nil, nil, err
		}
	}
	return infos, found, nil
}

func (r *TextV3Reader) lexiconPrefixBlockRange(prefix string) (startBlock, endBlock int, ok bool) {
	// Start at the last block whose firstTerm <= prefix (or block 0 if block 0
	// already starts with prefix).
	startBlock = sort.Search(len(r.lexBlocks), func(i int) bool {
		return r.lexBlocks[i].firstTerm > prefix
	}) - 1
	if startBlock < 0 {
		if !strings.HasPrefix(r.lexBlocks[0].firstTerm, prefix) && r.lexBlocks[0].firstTerm > prefix {
			return 0, 0, false
		}
		startBlock = 0
	}

	// End at the first block after startBlock whose firstTerm is strictly past
	// the prefix range.
	endBlock = startBlock + 1 + sort.Search(len(r.lexBlocks)-(startBlock+1), func(i int) bool {
		ft := r.lexBlocks[startBlock+1+i].firstTerm
		return ft > prefix && !strings.HasPrefix(ft, prefix)
	})
	return startBlock, endBlock, true
}

// ScanLexiconPrefix invokes fn in sorted order for every term starting with prefix.
// Contiguous matching lexicon blocks are fetched in coalesced chunks (up to 8 MiB
// per ReadAt, prefetching up to 4 chunks concurrently when spanning multiple
// chunks) rather than one ReadAt per lexicon block.
func (r *TextV3Reader) ScanLexiconPrefix(prefix string, fn func(TextV3TermInfo) (bool, error)) error {
	if r == nil || fn == nil {
		return nil
	}
	if len(r.lexBlocks) == 0 {
		return nil
	}
	if prefix == "" {
		return r.ScanLexiconAll(fn)
	}

	startBlock, endBlock, ok := r.lexiconPrefixBlockRange(prefix)
	if !ok {
		return nil
	}

	return r.scanLexiconBlockRange(startBlock, endBlock, textV3LexiconScanChunkBytes, func(b int, blockBytes []byte) (bool, error) {
		stop := false
		err := r.decodeLexiconBlock(blockBytes, r.lexBlocks[b].termCount, func(info TextV3TermInfo) (bool, error) {
			if info.Term < prefix {
				return true, nil
			}
			if !strings.HasPrefix(info.Term, prefix) {
				stop = true
				return false, nil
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

// ScanLexiconAll invokes fn in sorted order for every term in the lexicon.
// Contiguous lexicon blocks are fetched in coalesced chunks (up to 8 MiB per
// ReadAt, prefetching up to 4 chunks concurrently when spanning multiple chunks)
// rather than one ReadAt per lexicon block.
func (r *TextV3Reader) ScanLexiconAll(fn func(TextV3TermInfo) (bool, error)) error {
	if r == nil || fn == nil || len(r.lexBlocks) == 0 {
		return nil
	}
	return r.scanLexiconBlockRange(0, len(r.lexBlocks), textV3LexiconScanChunkBytes, func(b int, blockBytes []byte) (bool, error) {
		stop := false
		err := r.decodeLexiconBlock(blockBytes, r.lexBlocks[b].termCount, func(info TextV3TermInfo) (bool, error) {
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

func (r *TextV3Reader) scanLexiconBlockRange(startBlock, endBlock int, chunkLimit uint64, onBlock func(blockIdx int, blockBytes []byte) (bool, error)) error {
	if startBlock < 0 || endBlock > len(r.lexBlocks) || startBlock >= endBlock {
		return nil
	}
	if r.cachedLexicon != nil {
		for b := startBlock; b < endBlock; b++ {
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

	type lexScanChunk struct {
		startBlock int
		endBlock   int
		startOff   uint64
		endOff     uint64
	}
	chunks := make([]lexScanChunk, 0, 4)
	for b := startBlock; b < endBlock; {
		batchStartOff := r.lexBlocks[b].blockOff
		batchEndOff := batchStartOff + uint64(r.lexBlocks[b].blockLen)
		batchEnd := b + 1
		for batchEnd < endBlock {
			next := r.lexBlocks[batchEnd]
			if next.blockOff != batchEndOff {
				break
			}
			nextEndOff := next.blockOff + uint64(next.blockLen)
			if chunkLimit > 0 && nextEndOff-batchStartOff > chunkLimit {
				break
			}
			batchEndOff = nextEndOff
			batchEnd++
		}
		chunks = append(chunks, lexScanChunk{
			startBlock: b,
			endBlock:   batchEnd,
			startOff:   batchStartOff,
			endOff:     batchEndOff,
		})
		b = batchEnd
	}
	if len(chunks) == 0 {
		return nil
	}
	if len(chunks) == 1 {
		c := chunks[0]
		chunkBuf := make([]byte, c.endOff-c.startOff)
		if err := readFullAt(r.ra, chunkBuf, int64(r.lexiconOff+c.startOff)); err != nil {
			return fmt.Errorf("%w: read lexicon blocks [%d,%d): %v", ErrTextV3Corrupt, c.startBlock, c.endBlock, err)
		}
		for k := c.startBlock; k < c.endBlock; k++ {
			lm := r.lexBlocks[k]
			rel := int(lm.blockOff - c.startOff)
			cont, err := onBlock(k, chunkBuf[rel:rel+int(lm.blockLen)])
			if err != nil {
				return err
			}
			if !cont {
				return nil
			}
		}
		return nil
	}

	// Prefetch up to textV3LexiconScanMaxPrefetch chunks concurrently while
	// delivering blocks to onBlock in exact ascending order with clean early-stop
	// cancellation.
	type chunkResult struct {
		buf []byte
		err error
	}
	results := make([]chan chunkResult, len(chunks))
	var stop atomic.Bool
	var wg sync.WaitGroup
	launch := func(idx int) {
		ch := make(chan chunkResult, 1)
		results[idx] = ch
		wg.Add(1)
		go func(c lexScanChunk) {
			defer wg.Done()
			if stop.Load() {
				ch <- chunkResult{}
				return
			}
			buf := make([]byte, c.endOff-c.startOff)
			err := readFullAt(r.ra, buf, int64(r.lexiconOff+c.startOff))
			if err != nil {
				err = fmt.Errorf("%w: read lexicon blocks [%d,%d): %v", ErrTextV3Corrupt, c.startBlock, c.endBlock, err)
			}
			ch <- chunkResult{buf: buf, err: err}
		}(chunks[idx])
	}

	prefetch := textV3LexiconScanMaxPrefetch
	if prefetch > len(chunks) {
		prefetch = len(chunks)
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

	for ci, c := range chunks {
		res := <-results[ci]
		results[ci] = nil
		if res.err != nil {
			return res.err
		}
		for k := c.startBlock; k < c.endBlock; k++ {
			lm := r.lexBlocks[k]
			rel := int(lm.blockOff - c.startOff)
			cont, err := onBlock(k, res.buf[rel:rel+int(lm.blockLen)])
			if err != nil {
				return err
			}
			if !cont {
				return nil
			}
		}
		if nextLaunch < len(chunks) && !stop.Load() {
			launch(nextLaunch)
			nextLaunch++
		}
	}
	return nil
}

func (r *TextV3Reader) readLexiconBlockBytes(blockIdx int) ([]byte, error) {
	lm := r.lexBlocks[blockIdx]
	if r.cachedLexicon != nil {
		return r.cachedLexicon[lm.blockOff : lm.blockOff+uint64(lm.blockLen)], nil
	}
	buf := make([]byte, lm.blockLen)
	if err := readFullAt(r.ra, buf, int64(r.lexiconOff+lm.blockOff)); err != nil {
		return nil, fmt.Errorf("%w: read lexicon block %d: %v", ErrTextV3Corrupt, blockIdx, err)
	}
	return buf, nil
}

func (r *TextV3Reader) decodeLexiconBlock(buf []byte, expectedCount uint16, fn func(TextV3TermInfo) (bool, error)) error {
	if r.hasZSTDLexicon() {
		decoded, err := textV3ZSTDDecompress(nil, buf)
		if err != nil {
			return fmt.Errorf("%w: decompress lexicon block: %v", ErrTextV3Corrupt, err)
		}
		buf = decoded
	} else if r.hasMinLZLexicon() {
		decoded, err := textV3MinLZDecompress(nil, buf)
		if err != nil {
			return fmt.Errorf("%w: decompress minlz lexicon block: %v", ErrTextV3Corrupt, err)
		}
		buf = decoded
	}
	if len(buf) < 2 {
		return fmt.Errorf("%w: truncated lexicon block", ErrTextV3Corrupt)
	}
	count := binary.LittleEndian.Uint16(buf[0:2])
	if count != expectedCount {
		return fmt.Errorf("%w: lexicon block count %d != expected %d", ErrTextV3Corrupt, count, expectedCount)
	}
	off := 2
	hasPos := r.HasPositions()
	var termBuf []byte
	var prevTerm string

	for i := uint16(0); i < count; i++ {
		shared, n := binary.Uvarint(buf[off:])
		if n <= 0 || shared > uint64(len(termBuf)) {
			return fmt.Errorf("%w: corrupt lexicon shared prefix len", ErrTextV3Corrupt)
		}
		off += n
		suffixLen, n := binary.Uvarint(buf[off:])
		if n <= 0 || suffixLen > uint64(len(buf)-off-n) {
			return fmt.Errorf("%w: corrupt lexicon suffix len", ErrTextV3Corrupt)
		}
		off += n
		termBuf = append(termBuf[:int(shared)], buf[off:off+int(suffixLen)]...)
		off += int(suffixLen)

		docFreq, n := binary.Uvarint(buf[off:])
		if n <= 0 || docFreq == 0 || docFreq > uint64(^uint32(0)) {
			return fmt.Errorf("%w: corrupt lexicon docFreq", ErrTextV3Corrupt)
		}
		off += n
		postOff, n := binary.Uvarint(buf[off:])
		if n <= 0 {
			return fmt.Errorf("%w: corrupt lexicon postingsOff", ErrTextV3Corrupt)
		}
		off += n
		postLen, n := binary.Uvarint(buf[off:])
		if n <= 0 || postLen > uint64(^uint32(0)) {
			return fmt.Errorf("%w: corrupt lexicon postingsLen", ErrTextV3Corrupt)
		}
		off += n

		var posOff, posLen uint64
		if hasPos {
			posOff, n = binary.Uvarint(buf[off:])
			if n <= 0 {
				return fmt.Errorf("%w: corrupt lexicon positionsOff", ErrTextV3Corrupt)
			}
			off += n
			posLen, n = binary.Uvarint(buf[off:])
			if n <= 0 || posLen > uint64(^uint32(0)) {
				return fmt.Errorf("%w: corrupt lexicon positionsLen", ErrTextV3Corrupt)
			}
			off += n
		}

		term := string(termBuf)
		if i > 0 && term <= prevTerm {
			return fmt.Errorf("%w: unsorted terms in lexicon block", ErrTextV3Corrupt)
		}
		prevTerm = term

		info := TextV3TermInfo{
			Term:         term,
			DocFreq:      uint32(docFreq),
			PostingsOff:  postOff,
			PostingsLen:  uint32(postLen),
			PositionsOff: posOff,
			PositionsLen: uint32(posLen),
		}
		if err := r.validateTermInfoBounds(info); err != nil {
			return err
		}
		cont, err := fn(info)
		if err != nil || !cont {
			return err
		}
	}
	if off != len(buf) {
		return fmt.Errorf("%w: trailing bytes in lexicon block", ErrTextV3Corrupt)
	}
	return nil
}

func (r *TextV3Reader) validateTermInfoBounds(info TextV3TermInfo) error {
	if info.PostingsOff < r.postingsOff ||
		info.PostingsOff > r.postingsOff+r.postingsLen ||
		uint64(info.PostingsLen) > (r.postingsOff+r.postingsLen)-info.PostingsOff {
		return fmt.Errorf("%w: term %q postings [%d,+%d) out of bounds", ErrTextV3Corrupt, info.Term, info.PostingsOff, info.PostingsLen)
	}
	if r.HasPositions() {
		if info.PositionsOff < r.positionsOff ||
			info.PositionsOff > r.positionsOff+r.positionsLen ||
			uint64(info.PositionsLen) > (r.positionsOff+r.positionsLen)-info.PositionsOff {
			return fmt.Errorf("%w: term %q positions [%d,+%d) out of bounds", ErrTextV3Corrupt, info.Term, info.PositionsOff, info.PositionsLen)
		}
	}
	return nil
}

// ReadPostings fetches the entire contiguous postings slice for info in a single
// ReadAt call and returns an iterator with block-level skip support.
func (r *TextV3Reader) ReadPostings(info TextV3TermInfo) (*TextV3PostingIter, error) {
	if r == nil {
		return nil, fmt.Errorf("%w: nil reader", ErrTextV3Corrupt)
	}
	if err := r.validateTermInfoBounds(info); err != nil {
		return nil, err
	}
	if info.PostingsLen < 4 {
		return nil, fmt.Errorf("%w: postings slice too small (%d bytes)", ErrTextV3Corrupt, info.PostingsLen)
	}

	raw := make([]byte, info.PostingsLen)
	if err := readFullAt(r.ra, raw, int64(info.PostingsOff)); err != nil {
		return nil, fmt.Errorf("%w: read postings: %v", ErrTextV3Corrupt, err)
	}
	return r.parsePostingsIter(raw, info)
}

// ReadPostingsBatch fetches postings for multiple terms by coalescing nearby
// byte ranges (gaps <= 64 KiB, chunks <= 4 MiB) into a minimal number of ReadAt
// calls, fetching disjoint chunks concurrently (bounded concurrency up to 8),
// and returning iterators in the exact original infos order.
func (r *TextV3Reader) ReadPostingsBatch(infos []TextV3TermInfo) ([]*TextV3PostingIter, error) {
	if r == nil {
		return nil, fmt.Errorf("%w: nil reader", ErrTextV3Corrupt)
	}
	if len(infos) == 0 {
		return nil, nil
	}

	type indexedTerm struct {
		origIdx int
		info    TextV3TermInfo
	}

	out := make([]*TextV3PostingIter, len(infos))
	sorted := make([]indexedTerm, 0, len(infos))
	for i, info := range infos {
		if info.DocFreq == 0 && info.PostingsLen == 0 {
			continue
		}
		if err := r.validateTermInfoBounds(info); err != nil {
			return nil, err
		}
		if info.PostingsLen < 4 {
			return nil, fmt.Errorf("%w: postings slice too small (%d bytes)", ErrTextV3Corrupt, info.PostingsLen)
		}
		sorted = append(sorted, indexedTerm{origIdx: i, info: info})
	}
	if len(sorted) == 0 {
		return out, nil
	}

	sort.Slice(sorted, func(i, j int) bool {
		if sorted[i].info.PostingsOff != sorted[j].info.PostingsOff {
			return sorted[i].info.PostingsOff < sorted[j].info.PostingsOff
		}
		return sorted[i].info.PostingsLen < sorted[j].info.PostingsLen
	})

	type batchGroup struct {
		off      uint64
		end      uint64
		startIdx int
		endIdx   int
	}
	groups := make([]batchGroup, 0, len(sorted))
	for gStart := 0; gStart < len(sorted); {
		groupOff := sorted[gStart].info.PostingsOff
		groupEnd := groupOff + uint64(sorted[gStart].info.PostingsLen)
		gEnd := gStart + 1

		for gEnd < len(sorted) {
			nextOff := sorted[gEnd].info.PostingsOff
			nextEnd := nextOff + uint64(sorted[gEnd].info.PostingsLen)
			if nextOff > groupEnd && nextOff-groupEnd > textV3PostingsBatchMaxGap {
				break
			}
			candEnd := groupEnd
			if nextEnd > candEnd {
				candEnd = nextEnd
			}
			if candEnd-groupOff > textV3PostingsBatchMaxChunk {
				break
			}
			groupEnd = candEnd
			gEnd++
		}
		groups = append(groups, batchGroup{
			off:      groupOff,
			end:      groupEnd,
			startIdx: gStart,
			endIdx:   gEnd,
		})
		gStart = gEnd
	}

	groupErrs := make([]error, len(groups))
	runParallelTextV3(len(groups), textV3MaxParallelReads, func(g int) {
		grp := groups[g]
		buf := make([]byte, grp.end-grp.off)
		if err := readFullAt(r.ra, buf, int64(grp.off)); err != nil {
			groupErrs[g] = fmt.Errorf("%w: read postings batch: %v", ErrTextV3Corrupt, err)
			return
		}
		for i := grp.startIdx; i < grp.endIdx; i++ {
			item := sorted[i]
			relOff := item.info.PostingsOff - grp.off
			slice := buf[relOff : relOff+uint64(item.info.PostingsLen)]
			it, err := r.parsePostingsIter(slice, item.info)
			if err != nil {
				groupErrs[g] = err
				return
			}
			out[item.origIdx] = it
		}
	})
	for _, err := range groupErrs {
		if err != nil {
			return nil, err
		}
	}

	return out, nil
}

func (r *TextV3Reader) parsePostingsIter(raw []byte, info TextV3TermInfo) (*TextV3PostingIter, error) {
	if len(raw) < 4 {
		return nil, fmt.Errorf("%w: postings slice too small (%d bytes)", ErrTextV3Corrupt, len(raw))
	}

	numBlocks := int(binary.LittleEndian.Uint32(raw[0:4]))
	if numBlocks <= 0 {
		return nil, fmt.Errorf("%w: postings numBlocks=%d", ErrTextV3Corrupt, numBlocks)
	}
	headerSize := 4 + uint64(numBlocks)*textV3PostingBlockMetaSize
	if headerSize > uint64(len(raw)) {
		return nil, fmt.Errorf("%w: postings block table truncated", ErrTextV3Corrupt)
	}

	// Validate block table metadata and payload bounds eagerly (fail-closed).
	var totalDocs uint64
	var totalPayload uint64
	var prevMaxDoc uint32
	for b := 0; b < numBlocks; b++ {
		metaOff := 4 + b*textV3PostingBlockMetaSize
		maxDoc := binary.LittleEndian.Uint32(raw[metaOff : metaOff+4])
		docCount := raw[metaOff+4]
		byteLen := binary.LittleEndian.Uint32(raw[metaOff+5 : metaOff+9])
		if docCount == 0 || docCount > textV3BlockSize {
			return nil, fmt.Errorf("%w: invalid posting block %d docCount %d", ErrTextV3Corrupt, b, docCount)
		}
		if b > 0 && maxDoc <= prevMaxDoc {
			return nil, fmt.Errorf("%w: non-increasing posting block maxDoc", ErrTextV3Corrupt)
		}
		if maxDoc >= r.docCount {
			return nil, fmt.Errorf("%w: posting block %d maxDoc %d >= docCount %d", ErrTextV3Corrupt, b, maxDoc, r.docCount)
		}
		if byteLen == 0 {
			return nil, fmt.Errorf("%w: empty posting block %d payload", ErrTextV3Corrupt, b)
		}
		prevMaxDoc = maxDoc
		totalDocs += uint64(docCount)
		totalPayload += uint64(byteLen)
	}
	if totalDocs != uint64(info.DocFreq) {
		return nil, fmt.Errorf("%w: posting block doc sum %d != docFreq %d", ErrTextV3Corrupt, totalDocs, info.DocFreq)
	}
	if headerSize+totalPayload != uint64(len(raw)) {
		return nil, fmt.Errorf("%w: posting payload len mismatch", ErrTextV3Corrupt)
	}

	return &TextV3PostingIter{
		raw:          raw,
		numBlocks:    numBlocks,
		docCount:     info.DocFreq,
		dataStartOff: int(headerSize),
		blockIdx:     -1,
		inBlockIdx:   -1,
		docIndex:     -1,
	}, nil
}

// TextV3PostingIter iterates over a term's sorted uint32 docIDs with 128-doc
// block skipping via Advance.
type TextV3PostingIter struct {
	raw          []byte
	numBlocks    int
	docCount     uint32
	dataStartOff int

	blockIdx     int // -1 before start
	blockDataOff int // byte offset of blockIdx's payload in raw
	blockDocBase int // cumulative doc index before blockIdx
	blockLen     int // decoded doc count in current block
	inBlockIdx   int // index within decoded block
	decoded      [textV3BlockSize]uint32

	curDoc    uint32
	docIndex  int // 0-based ordinal within term, -1 if not valid
	valid     bool
	exhausted bool
	err       error
}

func (it *TextV3PostingIter) blockMeta(b int) (maxDoc uint32, docCount int, byteLen int) {
	metaOff := 4 + b*textV3PostingBlockMetaSize
	maxDoc = binary.LittleEndian.Uint32(it.raw[metaOff : metaOff+4])
	docCount = int(it.raw[metaOff+4])
	byteLen = int(binary.LittleEndian.Uint32(it.raw[metaOff+5 : metaOff+9]))
	return maxDoc, docCount, byteLen
}

func (it *TextV3PostingIter) loadBlock(targetBlock int, dataOff int, docBase int) bool {
	maxDoc, count, byteLen := it.blockMeta(targetBlock)
	var prevMaxDoc uint32
	if targetBlock > 0 {
		prevMaxDoc, _, _ = it.blockMeta(targetBlock - 1)
	}
	payload := it.raw[dataOff : dataOff+byteLen]
	if err := decodeTextV3DocBlock(payload, count, prevMaxDoc, targetBlock == 0, &it.decoded); err != nil {
		it.err = err
		it.valid = false
		it.exhausted = true
		return false
	}
	if it.decoded[count-1] != maxDoc {
		it.err = fmt.Errorf("%w: decoded block maxDoc %d != header maxDoc %d", ErrTextV3Corrupt, it.decoded[count-1], maxDoc)
		it.valid = false
		it.exhausted = true
		return false
	}
	it.blockIdx = targetBlock
	it.blockDataOff = dataOff
	it.blockDocBase = docBase
	it.blockLen = count
	it.inBlockIdx = 0
	return true
}

// Next advances to the next docID in the posting list.
func (it *TextV3PostingIter) Next() (uint32, bool) {
	if it == nil || it.exhausted {
		return 0, false
	}
	if it.blockIdx < 0 {
		if !it.loadBlock(0, it.dataStartOff, 0) {
			return 0, false
		}
		it.curDoc = it.decoded[0]
		it.docIndex = 0
		it.valid = true
		return it.curDoc, true
	}

	nextInBlock := it.inBlockIdx + 1
	if nextInBlock < it.blockLen {
		it.inBlockIdx = nextInBlock
		it.curDoc = it.decoded[nextInBlock]
		it.docIndex = it.blockDocBase + nextInBlock
		it.valid = true
		return it.curDoc, true
	}

	nextBlock := it.blockIdx + 1
	if nextBlock >= it.numBlocks {
		it.valid = false
		it.exhausted = true
		it.curDoc = 0
		it.docIndex = -1
		return 0, false
	}
	_, curCount, curByteLen := it.blockMeta(it.blockIdx)
	if !it.loadBlock(nextBlock, it.blockDataOff+curByteLen, it.blockDocBase+curCount) {
		return 0, false
	}
	it.curDoc = it.decoded[0]
	it.docIndex = it.blockDocBase
	it.valid = true
	return it.curDoc, true
}

// Advance seeks to the first docID >= target, skipping whole 128-doc blocks
// whose maxDoc < target without decoding them.
func (it *TextV3PostingIter) Advance(target uint32) (uint32, bool) {
	if it == nil || it.exhausted {
		return 0, false
	}
	if it.valid && it.curDoc >= target {
		return it.curDoc, true
	}

	// If currently inside a block whose maxDoc >= target, binary search inside it.
	if it.blockIdx >= 0 {
		curMaxDoc, _, _ := it.blockMeta(it.blockIdx)
		if curMaxDoc >= target {
			lo := it.inBlockIdx + 1
			hi := it.blockLen
			for lo < hi {
				mid := lo + (hi-lo)/2
				if it.decoded[mid] < target {
					lo = mid + 1
				} else {
					hi = mid
				}
			}
			if lo < it.blockLen {
				it.inBlockIdx = lo
				it.curDoc = it.decoded[lo]
				it.docIndex = it.blockDocBase + lo
				it.valid = true
				return it.curDoc, true
			}
		}
	}

	// Find the first block after current block whose maxDoc >= target.
	startBlock := 0
	dataOff := it.dataStartOff
	docBase := 0
	if it.blockIdx >= 0 {
		_, curCount, curByteLen := it.blockMeta(it.blockIdx)
		startBlock = it.blockIdx + 1
		dataOff = it.blockDataOff + curByteLen
		docBase = it.blockDocBase + curCount
	}

	// Binary search block table for first block >= startBlock with maxDoc >= target.
	lo := startBlock
	hi := it.numBlocks
	for lo < hi {
		mid := lo + (hi-lo)/2
		maxDoc, _, _ := it.blockMeta(mid)
		if maxDoc < target {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo >= it.numBlocks {
		it.valid = false
		it.exhausted = true
		it.curDoc = 0
		it.docIndex = -1
		return 0, false
	}

	// Accumulate dataOff and docBase for skipped blocks [startBlock, lo).
	for b := startBlock; b < lo; b++ {
		_, c, bl := it.blockMeta(b)
		dataOff += bl
		docBase += c
	}

	if !it.loadBlock(lo, dataOff, docBase) {
		return 0, false
	}

	// Binary search inside decoded block for first docID >= target.
	blo := 0
	bhi := it.blockLen
	for blo < bhi {
		mid := blo + (bhi-blo)/2
		if it.decoded[mid] < target {
			blo = mid + 1
		} else {
			bhi = mid
		}
	}
	if blo >= it.blockLen {
		// Should not happen if header maxDoc >= target, fail closed.
		it.valid = false
		it.exhausted = true
		it.curDoc = 0
		it.docIndex = -1
		return 0, false
	}
	it.inBlockIdx = blo
	it.curDoc = it.decoded[blo]
	it.docIndex = it.blockDocBase + blo
	it.valid = true
	return it.curDoc, true
}

// DocID returns the current docID, or 0 if the iterator is not positioned.
func (it *TextV3PostingIter) DocID() uint32 {
	if it == nil || !it.valid {
		return 0
	}
	return it.curDoc
}

// DocIndex returns the 0-based ordinal of the current document within this
// term's posting list, or -1 if the iterator is not positioned.
func (it *TextV3PostingIter) DocIndex() int {
	if it == nil || !it.valid {
		return -1
	}
	return it.docIndex
}

// DocCount returns the total number of documents in this posting list.
func (it *TextV3PostingIter) DocCount() uint32 {
	if it == nil {
		return 0
	}
	return it.docCount
}

// Err returns any corruption error encountered while decoding a posting block.
func (it *TextV3PostingIter) Err() error {
	if it == nil {
		return nil
	}
	return it.err
}

// Reset rewinds the iterator to before the first document without re-reading
// from the underlying io.ReaderAt.
func (it *TextV3PostingIter) Reset() {
	if it == nil {
		return
	}
	it.blockIdx = -1
	it.blockDataOff = 0
	it.blockDocBase = 0
	it.blockLen = 0
	it.inBlockIdx = -1
	it.curDoc = 0
	it.docIndex = -1
	it.valid = false
	it.exhausted = false
	it.err = nil
}

// setBitset decodes all posting blocks directly into words in a tight loop
// without per-document iterator state updates or interface dispatch.
func (it *TextV3PostingIter) setBitset(words []uint64) error {
	if it == nil {
		return nil
	}
	dataOff := it.dataStartOff
	var decoded [textV3BlockSize]uint32
	var prevMaxDoc uint32
	for b := 0; b < it.numBlocks; b++ {
		maxDoc, count, byteLen := it.blockMeta(b)
		payload := it.raw[dataOff : dataOff+byteLen]
		if err := decodeTextV3DocBlock(payload, count, prevMaxDoc, b == 0, &decoded); err != nil {
			return err
		}
		if decoded[count-1] != maxDoc {
			return fmt.Errorf("%w: decoded block maxDoc %d != header maxDoc %d", ErrTextV3Corrupt, decoded[count-1], maxDoc)
		}
		for _, doc := range decoded[:count] {
			words[doc>>6] |= uint64(1) << (doc & 63)
		}
		dataOff += byteLen
		prevMaxDoc = maxDoc
	}
	return nil
}

// addMinMatch2Bitsets updates bit-sliced occurrence bitsets (seen1, seen2) for
// all docIDs in this posting list: bits already set in seen1 are promoted to
// seen2, and all docIDs are recorded in seen1.
func (it *TextV3PostingIter) addMinMatch2Bitsets(seen1, seen2 []uint64) error {
	if it == nil {
		return nil
	}
	dataOff := it.dataStartOff
	var decoded [textV3BlockSize]uint32
	var prevMaxDoc uint32
	for b := 0; b < it.numBlocks; b++ {
		maxDoc, count, byteLen := it.blockMeta(b)
		payload := it.raw[dataOff : dataOff+byteLen]
		if err := decodeTextV3DocBlock(payload, count, prevMaxDoc, b == 0, &decoded); err != nil {
			return err
		}
		if decoded[count-1] != maxDoc {
			return fmt.Errorf("%w: decoded block maxDoc %d != header maxDoc %d", ErrTextV3Corrupt, decoded[count-1], maxDoc)
		}
		for _, doc := range decoded[:count] {
			wIdx := doc >> 6
			bit := uint64(1) << (doc & 63)
			if seen1[wIdx]&bit != 0 {
				seen2[wIdx] |= bit
			} else {
				seen1[wIdx] |= bit
			}
		}
		dataOff += byteLen
		prevMaxDoc = maxDoc
	}
	return nil
}

// ReadPositions fetches the entire contiguous positions slice for info in a
// single ReadAt call and returns an iterator aligned with the posting blocks.
func (r *TextV3Reader) ReadPositions(info TextV3TermInfo) (*TextV3PositionIter, error) {
	if r == nil {
		return nil, fmt.Errorf("%w: nil reader", ErrTextV3Corrupt)
	}
	if !r.HasPositions() {
		return nil, errors.New("collections: text-v3 index was built without positions")
	}
	if err := r.validateTermInfoBounds(info); err != nil {
		return nil, err
	}
	if info.PositionsLen == 0 || (!r.hasCompressedPositions() && info.PositionsLen < 4) {
		return nil, fmt.Errorf("%w: positions slice too small (%d bytes)", ErrTextV3Corrupt, info.PositionsLen)
	}

	raw := make([]byte, info.PositionsLen)
	if err := readFullAt(r.ra, raw, int64(info.PositionsOff)); err != nil {
		return nil, fmt.Errorf("%w: read positions: %v", ErrTextV3Corrupt, err)
	}
	return r.parsePositionsIter(raw, info)
}

// ReadPositionsBatch fetches positions for multiple terms by coalescing nearby
// byte ranges (gaps <= 64 KiB, chunks <= 4 MiB) into a minimal number of ReadAt
// calls, fetching disjoint chunks concurrently (bounded concurrency up to 8),
// and returning iterators in the exact original infos order.
func (r *TextV3Reader) ReadPositionsBatch(infos []TextV3TermInfo) ([]*TextV3PositionIter, error) {
	if r == nil {
		return nil, fmt.Errorf("%w: nil reader", ErrTextV3Corrupt)
	}
	if !r.HasPositions() {
		return nil, errors.New("collections: text-v3 index was built without positions")
	}
	if len(infos) == 0 {
		return nil, nil
	}

	type indexedTerm struct {
		origIdx int
		info    TextV3TermInfo
	}

	out := make([]*TextV3PositionIter, len(infos))
	sorted := make([]indexedTerm, 0, len(infos))
	for i, info := range infos {
		if info.DocFreq == 0 && info.PositionsLen == 0 {
			continue
		}
		if err := r.validateTermInfoBounds(info); err != nil {
			return nil, err
		}
		if info.PositionsLen == 0 || (!r.hasCompressedPositions() && info.PositionsLen < 4) {
			return nil, fmt.Errorf("%w: positions slice too small (%d bytes)", ErrTextV3Corrupt, info.PositionsLen)
		}
		sorted = append(sorted, indexedTerm{origIdx: i, info: info})
	}
	if len(sorted) == 0 {
		return out, nil
	}

	sort.Slice(sorted, func(i, j int) bool {
		if sorted[i].info.PositionsOff != sorted[j].info.PositionsOff {
			return sorted[i].info.PositionsOff < sorted[j].info.PositionsOff
		}
		return sorted[i].info.PositionsLen < sorted[j].info.PositionsLen
	})

	type batchGroup struct {
		off      uint64
		end      uint64
		startIdx int
		endIdx   int
	}
	groups := make([]batchGroup, 0, len(sorted))
	for gStart := 0; gStart < len(sorted); {
		groupOff := sorted[gStart].info.PositionsOff
		groupEnd := groupOff + uint64(sorted[gStart].info.PositionsLen)
		gEnd := gStart + 1

		for gEnd < len(sorted) {
			nextOff := sorted[gEnd].info.PositionsOff
			nextEnd := nextOff + uint64(sorted[gEnd].info.PositionsLen)
			if nextOff > groupEnd && nextOff-groupEnd > textV3PostingsBatchMaxGap {
				break
			}
			candEnd := groupEnd
			if nextEnd > candEnd {
				candEnd = nextEnd
			}
			if candEnd-groupOff > textV3PostingsBatchMaxChunk {
				break
			}
			groupEnd = candEnd
			gEnd++
		}
		groups = append(groups, batchGroup{
			off:      groupOff,
			end:      groupEnd,
			startIdx: gStart,
			endIdx:   gEnd,
		})
		gStart = gEnd
	}

	groupErrs := make([]error, len(groups))
	runParallelTextV3(len(groups), textV3MaxParallelReads, func(g int) {
		grp := groups[g]
		buf := make([]byte, grp.end-grp.off)
		if err := readFullAt(r.ra, buf, int64(grp.off)); err != nil {
			groupErrs[g] = fmt.Errorf("%w: read positions batch: %v", ErrTextV3Corrupt, err)
			return
		}
		for i := grp.startIdx; i < grp.endIdx; i++ {
			item := sorted[i]
			relOff := item.info.PositionsOff - grp.off
			slice := buf[relOff : relOff+uint64(item.info.PositionsLen)]
			it, err := r.parsePositionsIter(slice, item.info)
			if err != nil {
				groupErrs[g] = err
				return
			}
			out[item.origIdx] = it
		}
	})
	for _, err := range groupErrs {
		if err != nil {
			return nil, err
		}
	}

	return out, nil
}

// ReadPositionsForDocIndices fetches positions for info, reading and
// decompressing only the 4096-doc chunks referenced by sortedDocIndices when
// the asset uses chunked MinLZ positions. For non-chunked assets (raw, ZSTD,
// or whole-MinLZ), it falls back to ReadPositions when sortedDocIndices is
// non-empty.
func (r *TextV3Reader) ReadPositionsForDocIndices(info TextV3TermInfo, sortedDocIndices []int) (*TextV3PositionIter, error) {
	if r == nil {
		return nil, fmt.Errorf("%w: nil reader", ErrTextV3Corrupt)
	}
	if !r.HasPositions() {
		return nil, errors.New("collections: text-v3 index was built without positions")
	}
	if info.DocFreq == 0 && info.PositionsLen == 0 {
		if len(sortedDocIndices) > 0 {
			return nil, fmt.Errorf("collections: position docIndex %d out of range [0, 0)", sortedDocIndices[0])
		}
		return &TextV3PositionIter{curBlock: -1, curInBlock: -1, curDocIndex: -1}, nil
	}
	iters, err := r.ReadPositionsBatchForDocIndices([]TextV3TermInfo{info}, [][]int{sortedDocIndices})
	if err != nil {
		return nil, err
	}
	return iters[0], nil
}

// ReadPositionsBatchForDocIndices fetches positions for multiple terms in
// parallel. When the asset uses chunked MinLZ positions:
//   - Terms with PositionsLen <= 256 KiB or >= 75% of chunks needed are fetched
//     in 1 coalesced ReadAt, and only the chunks referenced by sortedDocIndices
//     are decompressed.
//   - Larger terms (> 256 KiB) needing < 75% of chunks fetch only their small
//     chunk-offset header first, then coalesce and fetch only the needed chunk
//     byte spans (within 64 KiB gap) in parallel, decompressing only those chunks.
//
// For non-chunked assets, it delegates to ReadPositionsBatch for terms with
// non-empty sortedDocIndices.
func (r *TextV3Reader) ReadPositionsBatchForDocIndices(infos []TextV3TermInfo, sortedDocIndices [][]int) ([]*TextV3PositionIter, error) {
	if r == nil {
		return nil, fmt.Errorf("%w: nil reader", ErrTextV3Corrupt)
	}
	if !r.HasPositions() {
		return nil, errors.New("collections: text-v3 index was built without positions")
	}
	if len(infos) == 0 {
		return nil, nil
	}
	if sortedDocIndices != nil && len(sortedDocIndices) != len(infos) {
		return nil, fmt.Errorf("collections: ReadPositionsBatchForDocIndices infos len %d != sortedDocIndices len %d", len(infos), len(sortedDocIndices))
	}
	if sortedDocIndices == nil {
		return r.ReadPositionsBatch(infos)
	}
	if !r.hasChunkedPositions() {
		// Backward-compatible path for raw / ZSTD / whole-MinLZ assets.
		out := make([]*TextV3PositionIter, len(infos))
		needInfos := make([]TextV3TermInfo, 0, len(infos))
		needSlots := make([]int, 0, len(infos))
		for i, info := range infos {
			if info.DocFreq == 0 && info.PositionsLen == 0 {
				if len(sortedDocIndices[i]) > 0 {
					return nil, fmt.Errorf("collections: position docIndex %d out of range [0, 0)", sortedDocIndices[i][0])
				}
				continue
			}
			if err := r.validateTermInfoBounds(info); err != nil {
				return nil, err
			}
			if len(sortedDocIndices[i]) == 0 {
				out[i] = &TextV3PositionIter{
					docCount:        info.DocFreq,
					hasSubBlockSkip: r.hasPosBlockSkip(),
					unloaded:        true,
					curBlock:        -1,
					curInBlock:      -1,
					curDocIndex:     -1,
				}
				continue
			}
			needInfos = append(needInfos, info)
			needSlots = append(needSlots, i)
		}
		if len(needInfos) == 0 {
			return out, nil
		}
		fetched, err := r.ReadPositionsBatch(needInfos)
		if err != nil {
			return nil, err
		}
		for j, slot := range needSlots {
			out[slot] = fetched[j]
		}
		return out, nil
	}

	isBitPack256 := r.hasBitPack256Positions()
	chunkDocs := textV3PosChunkDocs
	if isBitPack256 {
		chunkDocs = textV3PosBitPackChunkDocs
	}

	type termPlan struct {
		origIdx         int
		info            TextV3TermInfo
		numChunks       int
		hdrLen          uint64
		neededChunks    []int
		fullRead        bool
		readOff         uint64
		readLen         uint64
		chunkEndOffsets []uint32
		chunks          []*textV3PosChunk
		bpChunks        []textV3BitPack256Chunk
	}

	out := make([]*TextV3PositionIter, len(infos))
	plans := make([]termPlan, 0, len(infos))
	for i, info := range infos {
		if info.DocFreq == 0 && info.PositionsLen == 0 {
			if len(sortedDocIndices[i]) > 0 {
				return nil, fmt.Errorf("collections: position docIndex %d out of range [0, 0)", sortedDocIndices[i][0])
			}
			continue
		}
		if err := r.validateTermInfoBounds(info); err != nil {
			return nil, err
		}
		numChunks := (int(info.DocFreq) + chunkDocs - 1) / chunkDocs
		var hdrLen uint64
		if isBitPack256 {
			hdrLen = textV3BitPack256HeaderLen(numChunks)
		} else {
			hdrLen = uint64(1) + 4 + uint64(numChunks)*4
		}
		if uint64(info.PositionsLen) <= hdrLen {
			return nil, fmt.Errorf("%w: chunked positions slice too small (%d bytes for %d chunks)", ErrTextV3Corrupt, info.PositionsLen, numChunks)
		}
		needed, err := collectTextV3NeededChunksForSize(sortedDocIndices[i], info.DocFreq, chunkDocs)
		if err != nil {
			return nil, err
		}
		if len(needed) == 0 {
			it := &TextV3PositionIter{
				chunked:         true,
				bitPack256:      isBitPack256,
				bpDecodedChunk:  -1,
				numChunks:       numChunks,
				docCount:        info.DocFreq,
				hasSubBlockSkip: r.hasPosBlockSkip(),
				curBlock:        -1,
				curInBlock:      -1,
				curDocIndex:     -1,
			}
			if isBitPack256 {
				it.bpChunks = make([]textV3BitPack256Chunk, numChunks)
			} else {
				it.chunks = make([]*textV3PosChunk, numChunks)
			}
			out[i] = it
			continue
		}
		useFull := uint64(info.PositionsLen) <= textV3PosChunkFullReadMaxBytes || len(needed)*4 >= numChunks*3
		readLen := hdrLen
		if useFull {
			readLen = uint64(info.PositionsLen)
		}
		plan := termPlan{
			origIdx:      i,
			info:         info,
			numChunks:    numChunks,
			hdrLen:       hdrLen,
			neededChunks: needed,
			fullRead:     useFull,
			readOff:      info.PositionsOff,
			readLen:      readLen,
		}
		if isBitPack256 {
			plan.bpChunks = make([]textV3BitPack256Chunk, numChunks)
		} else {
			plan.chunks = make([]*textV3PosChunk, numChunks)
		}
		plans = append(plans, plan)
	}
	if len(plans) == 0 {
		return out, nil
	}

	// Phase 1: Coalesce and fetch full payloads (for small/dense terms) and
	// compact chunk-offset headers (for large sparse terms) in parallel.
	order := make([]int, len(plans))
	for i := range order {
		order[i] = i
	}
	sort.Slice(order, func(i, j int) bool {
		pi, pj := &plans[order[i]], &plans[order[j]]
		if pi.readOff != pj.readOff {
			return pi.readOff < pj.readOff
		}
		return pi.readLen < pj.readLen
	})

	type batchGroup struct {
		off      uint64
		end      uint64
		startIdx int
		endIdx   int
	}
	groups := make([]batchGroup, 0, len(order))
	for gStart := 0; gStart < len(order); {
		p0 := &plans[order[gStart]]
		groupOff := p0.readOff
		groupEnd := groupOff + p0.readLen
		gEnd := gStart + 1
		for gEnd < len(order) {
			pn := &plans[order[gEnd]]
			nextOff := pn.readOff
			nextEnd := nextOff + pn.readLen
			if nextOff > groupEnd && nextOff-groupEnd > textV3PosChunkGapBytes {
				break
			}
			candEnd := groupEnd
			if nextEnd > candEnd {
				candEnd = nextEnd
			}
			if candEnd-groupOff > textV3PostingsBatchMaxChunk {
				break
			}
			groupEnd = candEnd
			gEnd++
		}
		groups = append(groups, batchGroup{off: groupOff, end: groupEnd, startIdx: gStart, endIdx: gEnd})
		gStart = gEnd
	}

	hasSubBlockSkip := r.hasPosBlockSkip()
	groupErrs := make([]error, len(groups))
	runParallelTextV3(len(groups), textV3MaxParallelReads, func(g int) {
		grp := groups[g]
		buf := make([]byte, grp.end-grp.off)
		if err := readFullAt(r.ra, buf, int64(grp.off)); err != nil {
			groupErrs[g] = fmt.Errorf("%w: read chunked positions phase1: %v", ErrTextV3Corrupt, err)
			return
		}
		for i := grp.startIdx; i < grp.endIdx; i++ {
			p := &plans[order[i]]
			relOff := p.readOff - grp.off
			slice := buf[relOff : relOff+p.readLen]
			var endOffsets []uint32
			var dataBase int
			var err error
			if isBitPack256 {
				var hdrLenU64 uint64
				endOffsets, hdrLenU64, err = parseTextV3BitPack256Header(slice, p.info.DocFreq, p.info.PositionsLen)
				dataBase = int(hdrLenU64)
			} else {
				endOffsets, err = parseTextV3PosChunkHeader(slice, p.info.DocFreq, p.info.PositionsLen)
				dataBase = int(p.hdrLen)
			}
			if err != nil {
				groupErrs[g] = err
				return
			}
			if p.fullRead {
				for _, c := range p.neededChunks {
					cStart := 0
					if c > 0 {
						cStart = int(endOffsets[c-1])
					}
					cEnd := int(endOffsets[c])
					if isBitPack256 {
						ch, err := decodeTextV3BitPack256Chunk(slice[dataBase+cStart:dataBase+cEnd], textV3PosChunkDocCountForSize(p.info.DocFreq, c, chunkDocs))
						if err != nil {
							groupErrs[g] = err
							return
						}
						p.bpChunks[c] = ch
					} else {
						ch, err := decodeTextV3PosChunk(slice[dataBase+cStart:dataBase+cEnd], textV3PosChunkDocCountForSize(p.info.DocFreq, c, chunkDocs), hasSubBlockSkip)
						if err != nil {
							groupErrs[g] = err
							return
						}
						p.chunks[c] = ch
					}
				}
			} else {
				p.chunkEndOffsets = endOffsets
			}
		}
	})
	for _, err := range groupErrs {
		if err != nil {
			return nil, err
		}
	}

	// Phase 2: For large sparse terms, coalesce only the needed chunk byte spans
	// (within 64 KiB gap) across all sparse terms and fetch + decode in parallel.
	type chunkSpan struct {
		planIdx  int
		chunkIdx int
		absOff   uint64
		absEnd   uint64
	}
	var spans []chunkSpan
	for pi := range plans {
		p := &plans[pi]
		if p.fullRead {
			continue
		}
		dataBase := p.info.PositionsOff + p.hdrLen
		for _, c := range p.neededChunks {
			var cStart uint64
			if c > 0 {
				cStart = uint64(p.chunkEndOffsets[c-1])
			}
			cEnd := uint64(p.chunkEndOffsets[c])
			spans = append(spans, chunkSpan{
				planIdx:  pi,
				chunkIdx: c,
				absOff:   dataBase + cStart,
				absEnd:   dataBase + cEnd,
			})
		}
	}
	if len(spans) > 0 {
		sort.Slice(spans, func(i, j int) bool {
			if spans[i].absOff != spans[j].absOff {
				return spans[i].absOff < spans[j].absOff
			}
			return spans[i].absEnd < spans[j].absEnd
		})
		spanGroups := make([]batchGroup, 0, len(spans))
		for gStart := 0; gStart < len(spans); {
			groupOff := spans[gStart].absOff
			groupEnd := spans[gStart].absEnd
			gEnd := gStart + 1
			for gEnd < len(spans) {
				nextOff := spans[gEnd].absOff
				nextEnd := spans[gEnd].absEnd
				if nextOff > groupEnd && nextOff-groupEnd > textV3PosChunkGapBytes {
					break
				}
				candEnd := groupEnd
				if nextEnd > candEnd {
					candEnd = nextEnd
				}
				if candEnd-groupOff > textV3PostingsBatchMaxChunk {
					break
				}
				groupEnd = candEnd
				gEnd++
			}
			spanGroups = append(spanGroups, batchGroup{off: groupOff, end: groupEnd, startIdx: gStart, endIdx: gEnd})
			gStart = gEnd
		}
		spanErrs := make([]error, len(spanGroups))
		runParallelTextV3(len(spanGroups), textV3MaxParallelReads, func(g int) {
			grp := spanGroups[g]
			buf := make([]byte, grp.end-grp.off)
			if err := readFullAt(r.ra, buf, int64(grp.off)); err != nil {
				spanErrs[g] = fmt.Errorf("%w: read chunked positions phase2: %v", ErrTextV3Corrupt, err)
				return
			}
			for i := grp.startIdx; i < grp.endIdx; i++ {
				sp := spans[i]
				p := &plans[sp.planIdx]
				relOff := sp.absOff - grp.off
				relEnd := sp.absEnd - grp.off
				if isBitPack256 {
					ch, err := decodeTextV3BitPack256Chunk(buf[relOff:relEnd], textV3PosChunkDocCountForSize(p.info.DocFreq, sp.chunkIdx, chunkDocs))
					if err != nil {
						spanErrs[g] = err
						return
					}
					p.bpChunks[sp.chunkIdx] = ch
				} else {
					ch, err := decodeTextV3PosChunk(buf[relOff:relEnd], textV3PosChunkDocCountForSize(p.info.DocFreq, sp.chunkIdx, chunkDocs), hasSubBlockSkip)
					if err != nil {
						spanErrs[g] = err
						return
					}
					p.chunks[sp.chunkIdx] = ch
				}
			}
		})
		for _, err := range spanErrs {
			if err != nil {
				return nil, err
			}
		}
	}

	for pi := range plans {
		p := &plans[pi]
		out[p.origIdx] = &TextV3PositionIter{
			chunked:         true,
			bitPack256:      isBitPack256,
			bpDecodedChunk:  -1,
			numChunks:       p.numChunks,
			docCount:        p.info.DocFreq,
			hasSubBlockSkip: hasSubBlockSkip,
			chunks:          p.chunks,
			bpChunks:        p.bpChunks,
			curBlock:        -1,
			curInBlock:      -1,
			curDocIndex:     -1,
		}
	}
	return out, nil
}

func collectTextV3NeededChunks(docIndices []int, docFreq uint32) ([]int, error) {
	return collectTextV3NeededChunksForSize(docIndices, docFreq, textV3PosChunkDocs)
}

func collectTextV3NeededChunksForSize(docIndices []int, docFreq uint32, chunkDocs int) ([]int, error) {
	if len(docIndices) == 0 {
		return nil, nil
	}
	needed := make([]int, 0, min(len(docIndices), 64))
	prevDoc := -1
	prevChunk := -1
	unsorted := false
	for _, docIdx := range docIndices {
		if docIdx < 0 || uint32(docIdx) >= docFreq {
			return nil, fmt.Errorf("collections: position docIndex %d out of range [0, %d)", docIdx, docFreq)
		}
		if docIdx < prevDoc {
			unsorted = true
		}
		prevDoc = docIdx
		c := docIdx / chunkDocs
		if c != prevChunk {
			needed = append(needed, c)
			prevChunk = c
		}
	}
	if unsorted && len(needed) > 1 {
		sort.Ints(needed)
		w := 1
		for i := 1; i < len(needed); i++ {
			if needed[i] != needed[w-1] {
				needed[w] = needed[i]
				w++
			}
		}
		needed = needed[:w]
	}
	return needed, nil
}

func textV3PosChunkDocCount(docFreq uint32, chunkIdx int) uint32 {
	return textV3PosChunkDocCountForSize(docFreq, chunkIdx, textV3PosChunkDocs)
}

func textV3PosChunkDocCountForSize(docFreq uint32, chunkIdx int, chunkDocs int) uint32 {
	rem := int(docFreq) - chunkIdx*chunkDocs
	if rem > chunkDocs {
		return uint32(chunkDocs)
	}
	if rem < 0 {
		return 0
	}
	return uint32(rem)
}

func parseTextV3PosChunkHeader(hdr []byte, docFreq uint32, totalPosLen uint32) ([]uint32, error) {
	expectedChunks := (int(docFreq) + textV3PosChunkDocs - 1) / textV3PosChunkDocs
	if expectedChunks <= 0 {
		return nil, fmt.Errorf("%w: chunked positions empty docFreq", ErrTextV3Corrupt)
	}
	hdrLen := uint64(1) + 4 + uint64(expectedChunks)*4
	if uint64(len(hdr)) < hdrLen || uint64(totalPosLen) <= hdrLen {
		return nil, fmt.Errorf("%w: chunked positions header truncated", ErrTextV3Corrupt)
	}
	if hdr[0] != textV3PosCodecChunkedMinLZ {
		return nil, fmt.Errorf("%w: unknown chunked positions codec tag %d", ErrTextV3Corrupt, hdr[0])
	}
	numChunks := int(binary.LittleEndian.Uint32(hdr[1:5]))
	if numChunks != expectedChunks {
		return nil, fmt.Errorf("%w: chunked positions numChunks=%d want=%d", ErrTextV3Corrupt, numChunks, expectedChunks)
	}
	dataLen := uint64(totalPosLen) - hdrLen
	endOffsets := make([]uint32, numChunks)
	var prev uint32
	for c := 0; c < numChunks; c++ {
		off := binary.LittleEndian.Uint32(hdr[5+c*4 : 9+c*4])
		if off <= prev || uint64(off) > dataLen {
			return nil, fmt.Errorf("%w: chunked positions chunk %d end offset %d invalid (prev=%d dataLen=%d)", ErrTextV3Corrupt, c, off, prev, dataLen)
		}
		endOffsets[c] = off
		prev = off
	}
	if uint64(prev) != dataLen {
		return nil, fmt.Errorf("%w: chunked positions final end offset %d != dataLen %d", ErrTextV3Corrupt, prev, dataLen)
	}
	return endOffsets, nil
}

func decodeTextV3PosChunk(chunkBytes []byte, chunkDocs uint32, hasSubBlockSkip bool) (*textV3PosChunk, error) {
	if len(chunkBytes) < 1 {
		return nil, fmt.Errorf("%w: chunked position chunk missing codec tag", ErrTextV3Corrupt)
	}
	var raw []byte
	switch chunkBytes[0] {
	case textV3PosCodecRaw:
		raw = chunkBytes[1:]
	case textV3PosCodecMinLZ:
		decoded, err := textV3MinLZDecompress(nil, chunkBytes[1:])
		if err != nil {
			return nil, fmt.Errorf("%w: decompress chunked minlz positions: %v", ErrTextV3Corrupt, err)
		}
		raw = decoded
	default:
		return nil, fmt.Errorf("%w: unknown chunked position chunk codec tag %d", ErrTextV3Corrupt, chunkBytes[0])
	}
	numBlocks, blockOffsets, err := parseTextV3PosRawBlocks(raw, chunkDocs, hasSubBlockSkip)
	if err != nil {
		return nil, err
	}
	return &textV3PosChunk{
		raw:          raw,
		numBlocks:    numBlocks,
		docCount:     chunkDocs,
		blockOffsets: blockOffsets,
	}, nil
}

func parseTextV3PosRawBlocks(raw []byte, docCount uint32, hasSubBlockSkip bool) (int, []int, error) {
	if len(raw) < 4 {
		return 0, nil, fmt.Errorf("%w: positions slice too small (%d bytes)", ErrTextV3Corrupt, len(raw))
	}

	numBlocks := int(binary.LittleEndian.Uint32(raw[0:4]))
	expectedBlocks := (int(docCount) + textV3BlockSize - 1) / textV3BlockSize
	if numBlocks <= 0 || numBlocks != expectedBlocks {
		return 0, nil, fmt.Errorf("%w: positions numBlocks=%d want=%d", ErrTextV3Corrupt, numBlocks, expectedBlocks)
	}
	headerSize := 4 + uint64(numBlocks)*4
	if headerSize > uint64(len(raw)) {
		return 0, nil, fmt.Errorf("%w: positions block table truncated", ErrTextV3Corrupt)
	}

	blockOffsets := make([]int, numBlocks+1)
	curOff := int(headerSize)
	blockOffsets[0] = curOff
	for b := 0; b < numBlocks; b++ {
		bl := binary.LittleEndian.Uint32(raw[4+b*4 : 8+b*4])
		if bl == 0 || uint64(curOff)+uint64(bl) > uint64(len(raw)) {
			return 0, nil, fmt.Errorf("%w: positions block %d length out of bounds", ErrTextV3Corrupt, b)
		}
		curOff += int(bl)
		blockOffsets[b+1] = curOff
	}
	if curOff != len(raw) {
		return 0, nil, fmt.Errorf("%w: positions payload len mismatch", ErrTextV3Corrupt)
	}

	if hasSubBlockSkip {
		for b := 0; b < numBlocks; b++ {
			blockStart := blockOffsets[b]
			blockEnd := blockOffsets[b+1]
			blockDocs := textV3BlockSize
			if b == numBlocks-1 {
				rem := int(docCount) - b*textV3BlockSize
				if rem < blockDocs {
					blockDocs = rem
				}
			}
			numSub := (blockDocs + textV3PosSubBlockSize - 1) / textV3PosSubBlockSize
			subHeaderBytes := (numSub - 1) * 4
			if blockStart+subHeaderBytes >= blockEnd {
				return 0, nil, fmt.Errorf("%w: positions block %d sub-block header truncated", ErrTextV3Corrupt, b)
			}
			dataLen := uint64(blockEnd - (blockStart + subHeaderBytes))
			var prevSub uint32
			for s := 0; s < numSub-1; s++ {
				subOff := binary.LittleEndian.Uint32(raw[blockStart+s*4 : blockStart+(s+1)*4])
				if subOff == 0 || uint64(subOff) >= dataLen || (s > 0 && subOff <= prevSub) {
					return 0, nil, fmt.Errorf("%w: positions block %d sub-block offset %d invalid", ErrTextV3Corrupt, b, s)
				}
				prevSub = subOff
			}
		}
	}
	return numBlocks, blockOffsets, nil
}

func (r *TextV3Reader) parsePositionsIter(raw []byte, info TextV3TermInfo) (*TextV3PositionIter, error) {
	if r.hasBitPack256Positions() {
		endOffsets, hdrLen, err := parseTextV3BitPack256Header(raw, info.DocFreq, uint32(len(raw)))
		if err != nil {
			return nil, err
		}
		numChunks := len(endOffsets)
		dataBase := int(hdrLen)
		bpChunks := make([]textV3BitPack256Chunk, numChunks)
		for c := 0; c < numChunks; c++ {
			cStart := 0
			if c > 0 {
				cStart = int(endOffsets[c-1])
			}
			cEnd := int(endOffsets[c])
			ch, err := decodeTextV3BitPack256Chunk(raw[dataBase+cStart:dataBase+cEnd], textV3PosChunkDocCountForSize(info.DocFreq, c, textV3PosBitPackChunkDocs))
			if err != nil {
				return nil, err
			}
			bpChunks[c] = ch
		}
		return &TextV3PositionIter{
			chunked:        true,
			bitPack256:     true,
			bpDecodedChunk: -1,
			numChunks:      numChunks,
			docCount:       info.DocFreq,
			bpChunks:       bpChunks,
			curBlock:       -1,
			curInBlock:     -1,
			curDocIndex:    -1,
		}, nil
	}
	if r.hasChunkedMinLZPositions() {
		endOffsets, err := parseTextV3PosChunkHeader(raw, info.DocFreq, uint32(len(raw)))
		if err != nil {
			return nil, err
		}
		numChunks := len(endOffsets)
		dataBase := 1 + 4 + numChunks*4
		hasSubBlockSkip := r.hasPosBlockSkip()
		chunks := make([]*textV3PosChunk, numChunks)
		for c := 0; c < numChunks; c++ {
			cStart := 0
			if c > 0 {
				cStart = int(endOffsets[c-1])
			}
			cEnd := int(endOffsets[c])
			ch, err := decodeTextV3PosChunk(raw[dataBase+cStart:dataBase+cEnd], textV3PosChunkDocCount(info.DocFreq, c), hasSubBlockSkip)
			if err != nil {
				return nil, err
			}
			chunks[c] = ch
		}
		return &TextV3PositionIter{
			chunked:         true,
			numChunks:       numChunks,
			docCount:        info.DocFreq,
			hasSubBlockSkip: hasSubBlockSkip,
			chunks:          chunks,
			curBlock:        -1,
			curInBlock:      -1,
			curDocIndex:     -1,
		}, nil
	}
	if r.hasZSTDPositions() {
		if len(raw) < 1 {
			return nil, fmt.Errorf("%w: positions slice missing codec tag", ErrTextV3Corrupt)
		}
		switch raw[0] {
		case textV3PosCodecRaw:
			raw = raw[1:]
		case textV3PosCodecZSTD:
			decoded, err := textV3ZSTDDecompress(nil, raw[1:])
			if err != nil {
				return nil, fmt.Errorf("%w: decompress positions: %v", ErrTextV3Corrupt, err)
			}
			raw = decoded
		default:
			return nil, fmt.Errorf("%w: unknown positions codec tag %d", ErrTextV3Corrupt, raw[0])
		}
	} else if r.hasMinLZPositions() {
		if len(raw) < 1 {
			return nil, fmt.Errorf("%w: positions slice missing codec tag", ErrTextV3Corrupt)
		}
		switch raw[0] {
		case textV3PosCodecRaw:
			raw = raw[1:]
		case textV3PosCodecMinLZ:
			decoded, err := textV3MinLZDecompress(nil, raw[1:])
			if err != nil {
				return nil, fmt.Errorf("%w: decompress minlz positions: %v", ErrTextV3Corrupt, err)
			}
			raw = decoded
		default:
			return nil, fmt.Errorf("%w: unknown minlz positions codec tag %d", ErrTextV3Corrupt, raw[0])
		}
	}

	hasSubBlockSkip := r.hasPosBlockSkip()
	numBlocks, blockOffsets, err := parseTextV3PosRawBlocks(raw, info.DocFreq, hasSubBlockSkip)
	if err != nil {
		return nil, err
	}

	return &TextV3PositionIter{
		raw:             raw,
		numBlocks:       numBlocks,
		docCount:        info.DocFreq,
		blockOffsets:    blockOffsets,
		hasSubBlockSkip: hasSubBlockSkip,
		curBlock:        -1,
		curInBlock:      -1,
		curDocIndex:     -1,
	}, nil
}

type textV3PosChunk struct {
	raw          []byte
	numBlocks    int
	docCount     uint32
	blockOffsets []int
}

// TextV3PositionIter iterates or seeks per-document token positions for a term,
// aligned with the 128-doc posting blocks.
type TextV3PositionIter struct {
	raw             []byte
	numBlocks       int
	docCount        uint32
	blockOffsets    []int
	hasSubBlockSkip bool

	unloaded   bool
	chunked    bool
	bitPack256 bool
	numChunks  int
	chunks     []*textV3PosChunk
	bpChunks   []textV3BitPack256Chunk

	// Reusable BitPack256 decoding scratch (0 heap allocs per SeekDoc).
	singlePosBuf   [1]uint32
	bpDecodedChunk int
	bpDocOffs      []uint32
	bpPositions    []uint32

	curRaw      []byte
	curBlockEnd int
	curBlock    int
	curInBlock  int
	curByteOff  int // byte offset right after curInBlock in curBlock
	curDocIndex int
	buf         []uint32
	err         error
}

func (it *TextV3PositionIter) loadedChunkCount() int {
	if it == nil || !it.chunked {
		return 0
	}
	n := 0
	if it.bitPack256 {
		for i := range it.bpChunks {
			if it.bpChunks[i].docCount > 0 {
				n++
			}
		}
		return n
	}
	for _, ch := range it.chunks {
		if ch != nil {
			n++
		}
	}
	return n
}

// DocCount returns the total number of documents in this positions stream.
func (it *TextV3PositionIter) DocCount() uint32 {
	if it == nil {
		return 0
	}
	return it.docCount
}

// Err returns any corruption error encountered while decoding positions.
func (it *TextV3PositionIter) Err() error {
	if it == nil {
		return nil
	}
	return it.err
}

// Reset rewinds the position iterator to before the first document.
func (it *TextV3PositionIter) Reset() {
	if it == nil {
		return
	}
	it.curRaw = nil
	it.curBlockEnd = 0
	it.curBlock = -1
	it.curInBlock = -1
	it.curByteOff = 0
	it.curDocIndex = -1
	it.buf = it.buf[:0]
	it.err = nil
}

// NextPositions advances to the next document's positions in order.
// The returned slice is owned by the iterator and overwritten on the next call.
func (it *TextV3PositionIter) NextPositions() ([]uint32, bool) {
	if it == nil || it.err != nil {
		return nil, false
	}
	nextDoc := it.curDocIndex + 1
	if nextDoc < 0 || uint32(nextDoc) >= it.docCount {
		return nil, false
	}
	pos, err := it.SeekDoc(nextDoc)
	if err != nil {
		it.err = err
		return nil, false
	}
	return pos, true
}

// SeekDoc jumps directly to the positions of the docIndexInTerm-th document
// (0-based) in this term's posting list without decoding earlier 128-doc blocks.
// The returned slice is owned by the iterator and overwritten on the next call.
func (it *TextV3PositionIter) SeekDoc(docIndexInTerm int) ([]uint32, error) {
	if it == nil {
		return nil, fmt.Errorf("%w: nil position iterator", ErrTextV3Corrupt)
	}
	if docIndexInTerm < 0 || uint32(docIndexInTerm) >= it.docCount {
		return nil, fmt.Errorf("collections: position docIndex %d out of range [0, %d)", docIndexInTerm, it.docCount)
	}

	if it.bitPack256 {
		return it.seekDocBitPack256(docIndexInTerm)
	}

	if it.curBlock >= 0 {
		if docIndexInTerm == it.curDocIndex {
			return it.buf, nil
		}
		// Sequential shortcut: immediately following doc in the same already-resolved
		// block skips chunk/block/sub-block lookup completely and decodes straight
		// from it.curByteOff.
		if docIndexInTerm == it.curDocIndex+1 && it.curInBlock+1 < textV3BlockSize {
			blockSlice := it.curRaw[:it.curBlockEnd]
			off := it.curByteOff
			tf, nextOff := readUvarint32(blockSlice, off)
			if nextOff < 0 || tf == 0 || uint64(tf) > uint64(it.curBlockEnd-nextOff) {
				return nil, fmt.Errorf("%w: corrupt position tf at doc %d", ErrTextV3Corrupt, docIndexInTerm)
			}
			off = nextOff
			buf := it.buf[:0]
			var prev uint32
			for p := uint32(0); p < tf; p++ {
				v, pn := readUvarint32(blockSlice, off)
				if pn < 0 {
					return nil, fmt.Errorf("%w: corrupt position delta at doc %d", ErrTextV3Corrupt, docIndexInTerm)
				}
				off = pn
				if p == 0 {
					prev = v
				} else {
					if uint64(prev)+uint64(v) > uint64(^uint32(0)) {
						return nil, fmt.Errorf("%w: position overflow at doc %d", ErrTextV3Corrupt, docIndexInTerm)
					}
					prev += v
				}
				buf = append(buf, prev)
			}
			it.buf = buf
			it.curInBlock++
			it.curByteOff = off
			it.curDocIndex = docIndexInTerm
			return buf, nil
		}
	}

	targetBlock := docIndexInTerm / textV3BlockSize
	targetInBlock := docIndexInTerm % textV3BlockSize

	var raw []byte
	var blockStart, blockEnd int
	var blockDocs int
	if it.chunked {
		chunkIdx := docIndexInTerm / textV3PosChunkDocs
		if chunkIdx < 0 || chunkIdx >= len(it.chunks) || it.chunks[chunkIdx] == nil {
			return nil, fmt.Errorf("collections: position chunk %d for docIndex %d was not loaded", chunkIdx, docIndexInTerm)
		}
		ch := it.chunks[chunkIdx]
		inChunkDoc := docIndexInTerm % textV3PosChunkDocs
		localBlock := inChunkDoc / textV3BlockSize
		raw = ch.raw
		blockStart = ch.blockOffsets[localBlock]
		blockEnd = ch.blockOffsets[localBlock+1]
		blockDocs = textV3BlockSize
		if localBlock == ch.numBlocks-1 {
			rem := int(ch.docCount) - localBlock*textV3BlockSize
			if rem < blockDocs {
				blockDocs = rem
			}
		}
	} else {
		if it.unloaded || targetBlock < 0 || targetBlock+1 >= len(it.blockOffsets) {
			return nil, fmt.Errorf("collections: positions for docIndex %d were not loaded", docIndexInTerm)
		}
		raw = it.raw
		blockStart = it.blockOffsets[targetBlock]
		blockEnd = it.blockOffsets[targetBlock+1]
		blockDocs = textV3BlockSize
		if targetBlock == it.numBlocks-1 {
			rem := int(it.docCount) - targetBlock*textV3BlockSize
			if rem < blockDocs {
				blockDocs = rem
			}
		}
	}

	var off int
	var startInBlock int
	if it.hasSubBlockSkip {
		numSub := (blockDocs + textV3PosSubBlockSize - 1) / textV3PosSubBlockSize
		subHeaderBytes := (numSub - 1) * 4
		dataStart := blockStart + subHeaderBytes
		targetSub := targetInBlock / textV3PosSubBlockSize
		if targetBlock == it.curBlock && targetInBlock > it.curInBlock && targetSub == it.curInBlock/textV3PosSubBlockSize {
			off = it.curByteOff
			startInBlock = it.curInBlock + 1
		} else {
			if targetSub == 0 {
				off = dataStart
			} else {
				subRel := int(binary.LittleEndian.Uint32(raw[blockStart+(targetSub-1)*4 : blockStart+targetSub*4]))
				off = dataStart + subRel
			}
			startInBlock = targetSub * textV3PosSubBlockSize
		}
	} else if targetBlock == it.curBlock && targetInBlock > it.curInBlock {
		off = it.curByteOff
		startInBlock = it.curInBlock + 1
	} else {
		off = blockStart
		startInBlock = 0
	}

	blockSlice := raw[:blockEnd]
	// Skip entries [startInBlock, targetInBlock) without allocating.
	for i := startInBlock; i < targetInBlock; i++ {
		tf, nextOff := readUvarint32(blockSlice, off)
		if nextOff < 0 || tf == 0 || uint64(tf) > uint64(blockEnd-nextOff) {
			return nil, fmt.Errorf("%w: corrupt position tf in block %d", ErrTextV3Corrupt, targetBlock)
		}
		off = nextOff
		for p := uint32(0); p < tf; p++ {
			if off < blockEnd && blockSlice[off] < 0x80 {
				off++
				continue
			}
			_, pn := readUvarint32Slow(blockSlice, off)
			if pn < 0 {
				return nil, fmt.Errorf("%w: corrupt position delta in block %d", ErrTextV3Corrupt, targetBlock)
			}
			off = pn
		}
	}

	// Decode targetInBlock.
	tf, nextOff := readUvarint32(blockSlice, off)
	if nextOff < 0 || tf == 0 || uint64(tf) > uint64(blockEnd-nextOff) {
		return nil, fmt.Errorf("%w: corrupt position tf at doc %d", ErrTextV3Corrupt, docIndexInTerm)
	}
	off = nextOff

	buf := it.buf[:0]
	var prev uint32
	for p := uint32(0); p < tf; p++ {
		v, pn := readUvarint32(blockSlice, off)
		if pn < 0 {
			return nil, fmt.Errorf("%w: corrupt position delta at doc %d", ErrTextV3Corrupt, docIndexInTerm)
		}
		off = pn
		if p == 0 {
			prev = v
		} else {
			if uint64(prev)+uint64(v) > uint64(^uint32(0)) {
				return nil, fmt.Errorf("%w: position overflow at doc %d", ErrTextV3Corrupt, docIndexInTerm)
			}
			prev += v
		}
		buf = append(buf, prev)
	}

	it.buf = buf
	it.curRaw = raw
	it.curBlockEnd = blockEnd
	it.curBlock = targetBlock
	it.curInBlock = targetInBlock
	it.curByteOff = off
	it.curDocIndex = docIndexInTerm
	return buf, nil
}

func readFullAt(ra io.ReaderAt, buf []byte, off int64) error {
	if len(buf) == 0 {
		return nil
	}
	n, err := ra.ReadAt(buf, off)
	if n == len(buf) && (err == nil || errors.Is(err, io.EOF)) {
		return nil
	}
	if err != nil {
		return err
	}
	return io.ErrUnexpectedEOF
}
