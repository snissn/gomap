package collections

import (
	"errors"
	"fmt"
	"hash/maphash"
	"slices"
	"strings"
	"sync"
	"unicode"
	"unicode/utf8"
	"unsafe"

	"github.com/snissn/gomap/TreeDB/internal/memtable"
)

type cachedTextAnalyzerOptionsEntry struct {
	analyzer               TextAnalyzer
	maxTokenBytes          int
	stemmer                string
	rawStopWords           []string
	effectiveMaxTokenBytes int
	stopWordSet            map[string]struct{}
}

const maxCachedTextAnalyzerOptionsEntries = 64

var (
	textAnalyzerOptionsCacheSeed = maphash.MakeSeed()
	textAnalyzerOptionsCacheMu   sync.RWMutex
	textAnalyzerOptionsCache     = make(map[uint64][]cachedTextAnalyzerOptionsEntry)
	textAnalyzerOptionsCacheSize int
)

func hashTextAnalyzerOptionsKey(analyzer TextAnalyzer, maxTokenBytes int, stemmer string, stopWords []string) uint64 {
	var h maphash.Hash
	h.SetSeed(textAnalyzerOptionsCacheSeed)
	_, _ = h.WriteString(string(analyzer))
	_ = h.WriteByte(0)
	_, _ = h.WriteString(stemmer)
	_ = h.WriteByte(0)
	var buf [8]byte
	v := uint64(maxTokenBytes)
	buf[0] = byte(v)
	buf[1] = byte(v >> 8)
	buf[2] = byte(v >> 16)
	buf[3] = byte(v >> 24)
	buf[4] = byte(v >> 32)
	buf[5] = byte(v >> 40)
	buf[6] = byte(v >> 48)
	buf[7] = byte(v >> 56)
	_, _ = h.Write(buf[:])
	for _, w := range stopWords {
		_, _ = h.WriteString(w)
		_ = h.WriteByte(0)
	}
	return h.Sum64()
}

func resolveTextAnalyzerOptionsCached(analyzer TextAnalyzer, options *TextAnalyzerOptions) (int, string, map[string]struct{}, error) {
	if options == nil {
		return DefaultSimpleTextMaxTokenBytes, "", nil, nil
	}
	stemmer, err := normalizeTextStemmer(options.Stemmer)
	if err != nil {
		return 0, "", nil, fmt.Errorf("%w: text analyzer stemmer %q is not implemented", ErrTextIndexUnavailable, options.Stemmer)
	}
	if len(options.Synonyms) != 0 {
		return 0, "", nil, fmt.Errorf("%w: text analyzer synonyms are not implemented", ErrTextIndexUnavailable)
	}
	if err := validateSimpleTextMaxTokenBytes(options.MaxTokenBytes); err != nil {
		return 0, "", nil, err
	}
	if len(options.StopWords) == 0 {
		return effectiveSimpleTextMaxTokenBytes(options), stemmer, nil, nil
	}
	key := hashTextAnalyzerOptionsKey(analyzer, options.MaxTokenBytes, stemmer, options.StopWords)
	textAnalyzerOptionsCacheMu.RLock()
	for _, entry := range textAnalyzerOptionsCache[key] {
		if entry.analyzer == analyzer && entry.maxTokenBytes == options.MaxTokenBytes && entry.stemmer == stemmer && slices.Equal(entry.rawStopWords, options.StopWords) {
			textAnalyzerOptionsCacheMu.RUnlock()
			return entry.effectiveMaxTokenBytes, entry.stemmer, entry.stopWordSet, nil
		}
	}
	textAnalyzerOptionsCacheMu.RUnlock()

	normalizedOptions, err := normalizeTextAnalyzerOptions(analyzer, options)
	if err != nil {
		return 0, "", nil, err
	}
	effectiveMax := effectiveSimpleTextMaxTokenBytes(normalizedOptions)
	stopWords := textAnalyzerStopWordSet(normalizedOptions)
	rawCopy := append([]string(nil), options.StopWords...)

	textAnalyzerOptionsCacheMu.Lock()
	if textAnalyzerOptionsCacheSize >= maxCachedTextAnalyzerOptionsEntries {
		clear(textAnalyzerOptionsCache)
		textAnalyzerOptionsCacheSize = 0
	}
	bucket := textAnalyzerOptionsCache[key]
	found := false
	for _, entry := range bucket {
		if entry.analyzer == analyzer && entry.maxTokenBytes == options.MaxTokenBytes && entry.stemmer == stemmer && slices.Equal(entry.rawStopWords, rawCopy) {
			found = true
			break
		}
	}
	if !found {
		textAnalyzerOptionsCache[key] = append(bucket, cachedTextAnalyzerOptionsEntry{
			analyzer:               analyzer,
			maxTokenBytes:          options.MaxTokenBytes,
			stemmer:                stemmer,
			rawStopWords:           rawCopy,
			effectiveMaxTokenBytes: effectiveMax,
			stopWordSet:            stopWords,
		})
		textAnalyzerOptionsCacheSize++
	}
	textAnalyzerOptionsCacheMu.Unlock()
	return effectiveMax, stemmer, stopWords, nil
}

// TextToken is one analyzed token. Position is zero-based token order; offsets
// are byte offsets in the source string.
type TextToken struct {
	Term        string
	Position    int
	StartOffset int
	EndOffset   int
}

// TextTokenSink receives analyzed tokens from AnalyzeTextToSink. Implementations
// must not retain mutable scratch owned by the analyzer; TextToken values are
// self-contained.
type TextTokenSink interface {
	AddTextToken(TextToken) error
}

// TextTokenSinkFunc adapts a function to TextTokenSink.
type TextTokenSinkFunc func(TextToken) error

func (f TextTokenSinkFunc) AddTextToken(token TextToken) error {
	if f == nil {
		return errors.New("collections: text analyzer sink function is nil")
	}
	return f(token)
}

// AnalyzeText runs a named collection text analyzer over text. The simple
// analyzer lowercases Unicode letters and treats Unicode letters, Unicode
// digits, and '_' as token characters so code-ish identifiers such as
// "HTTP_500" remain searchable without stemming.
func AnalyzeText(analyzer TextAnalyzer, text string) ([]TextToken, error) {
	return AnalyzeTextWithOptions(analyzer, nil, text)
}

// AnalyzeTextWithOptions runs a named collection text analyzer with persisted
// analyzer options. It is intended for callers that need the same token stream
// used by text-index write and search paths.
func AnalyzeTextWithOptions(analyzer TextAnalyzer, options *TextAnalyzerOptions, text string) ([]TextToken, error) {
	var tokens []TextToken
	if err := AnalyzeTextToSinkWithOptions(analyzer, options, text, TextTokenSinkFunc(func(token TextToken) error {
		tokens = append(tokens, token)
		return nil
	})); err != nil {
		return nil, err
	}
	if tokens == nil {
		return []TextToken{}, nil
	}
	return tokens, nil
}

// AnalyzeTextToSink streams tokens from a named analyzer directly into sink. It
// avoids allocating the intermediate []TextToken used by AnalyzeText and is the
// preferred API for write-path collectors.
func AnalyzeTextToSink(analyzer TextAnalyzer, text string, sink TextTokenSink) error {
	return AnalyzeTextToSinkWithOptions(analyzer, nil, text, sink)
}

// AnalyzeTextToSinkWithOptions streams tokens using persisted analyzer options.
// Stopword filtering preserves original token positions so phrase/proximity
// matching can still account for gaps introduced by removed terms.
func AnalyzeTextToSinkWithOptions(analyzer TextAnalyzer, options *TextAnalyzerOptions, text string, sink TextTokenSink) error {
	if sink == nil {
		return errors.New("collections: text analyzer sink is nil")
	}
	// Capture the private capability before the stopword wrapper: stopped
	// tokens allocate normalizer backing too. Reuse the sink's existing
	// callback, without a closure or a second owner/lease.
	var admit func(uint64) error
	if owner, ok := sink.(textNormalizerAdmissionSink); ok {
		admit = owner.textNormalizerAdmission()
	}
	normalized, err := normalizeTextAnalyzer(analyzer)
	if err != nil {
		return err
	}
	if normalized == TextAnalyzerTrigram {
		if _, err := normalizeTextAnalyzerOptions(normalized, options); err != nil {
			return err
		}
		return analyzeTrigramTextToSink(text, sink)
	}
	if admit != nil {
		words, err := nativeTextStopWords(normalized, options, admit)
		if err != nil {
			return err
		}
		var stemmer string
		if options != nil && options.Stemmer != "" {
			stemmer, err = normalizeTextStemmer(options.Stemmer)
			if err != nil {
				return fmt.Errorf("%w: text analyzer stemmer %q is not implemented", ErrTextIndexUnavailable, options.Stemmer)
			}
		}
		if stemmer == TextStemmerEnglish {
			if err = admit(memtable.COWAllocationCharge(uint64(unsafe.Sizeof(textEnglishStemmerSink{})))); err != nil {
				return err
			}
			sink = textEnglishStemmerSink{sink: sink, admit: admit}
		}
		if len(words) > 0 {
			if err = admit(memtable.COWAllocationCharge(uint64(unsafe.Sizeof(nativeTextStopFilter{})))); err != nil {
				return err
			}
			sink = nativeTextStopFilter{sink: sink, words: words}
		}
		switch normalized {
		case TextAnalyzerSimple:
			return analyzeSimpleTextToSinkAdmitted(text, effectiveSimpleTextMaxTokenBytes(options), sink, admit)
		case TextAnalyzerCode:
			return analyzeCodeTextToSinkAdmitted(text, effectiveSimpleTextMaxTokenBytes(options), sink, admit)
		case TextAnalyzerSplitByNonAlpha:
			return analyzeSplitByNonAlphaTextToSinkAdmitted(text, effectiveSimpleTextMaxTokenBytes(options), sink, admit)
		default:
			return fmt.Errorf("unsupported analyzer %q", normalized)
		}
	}
	effectiveMaxTokenBytes, stemmer, stopWords, err := resolveTextAnalyzerOptionsCached(normalized, options)
	if err != nil {
		return err
	}
	if stemmer == TextStemmerEnglish {
		sink = textEnglishStemmerSink{sink: sink}
	}
	if len(stopWords) != 0 {
		sink = textStopWordFilterSink{sink: sink, stopWords: stopWords}
	}
	switch normalized {
	case TextAnalyzerSimple:
		return analyzeSimpleTextToSinkAdmitted(text, effectiveMaxTokenBytes, sink, admit)
	case TextAnalyzerCode:
		return analyzeCodeTextToSinkAdmitted(text, effectiveMaxTokenBytes, sink, admit)
	case TextAnalyzerSplitByNonAlpha:
		return analyzeSplitByNonAlphaTextToSinkAdmitted(text, effectiveMaxTokenBytes, sink, admit)
	default:
		return fmt.Errorf("unsupported analyzer %q", normalized)
	}
}

// Only internal sinks can opt in. A nil callback keeps legacy Builder growth.
type textNormalizerAdmissionSink interface {
	textNormalizerAdmission() func(uint64) error
}

type textStopWordFilterSink struct {
	sink      TextTokenSink
	stopWords map[string]struct{}
}

func (s textStopWordFilterSink) AddTextToken(token TextToken) error {
	if _, skip := s.stopWords[token.Term]; skip {
		return nil
	}
	return s.sink.AddTextToken(token)
}

type textEnglishStemmerSink struct {
	sink  TextTokenSink
	admit func(uint64) error
}

func (s textEnglishStemmerSink) AddTextToken(token TextToken) error {
	stemmed, err := stemEnglishAdmitted(token.Term, s.admit)
	if err != nil {
		return err
	}
	token.Term = stemmed
	return s.sink.AddTextToken(token)
}

func analyzeTrigramTextToSink(text string, sink TextTokenSink) error {
	if text == "" {
		return nil
	}
	hasUpperASCII := false
	hasNonASCII := false
	for i := 0; i < len(text); i++ {
		b := text[i]
		if b >= utf8.RuneSelf {
			hasNonASCII = true
			break
		}
		if b >= 'A' && b <= 'Z' {
			hasUpperASCII = true
		}
	}
	if !hasNonASCII {
		if len(text) < 3 {
			return nil
		}
		lower := text
		if hasUpperASCII {
			lower = strings.ToLower(text)
		}
		for i := 0; i+3 <= len(lower); i++ {
			if err := sink.AddTextToken(TextToken{
				Term:        lower[i : i+3],
				Position:    i,
				StartOffset: i,
				EndOffset:   i + 3,
			}); err != nil {
				return err
			}
		}
		return nil
	}

	lower := strings.ToLower(text)
	var lowerStarts [3]int
	var srcStarts [3]int
	count := 0
	pos := 0
	si := 0
	li := 0
	for si < len(text) && li < len(lower) {
		var sWidth, lWidth int
		if text[si] < utf8.RuneSelf {
			sWidth = 1
		} else {
			_, sWidth = utf8.DecodeRuneInString(text[si:])
		}
		if lower[li] < utf8.RuneSelf {
			lWidth = 1
		} else {
			_, lWidth = utf8.DecodeRuneInString(lower[li:])
		}
		if count < 3 {
			srcStarts[count] = si
			lowerStarts[count] = li
			count++
		} else {
			srcStarts[0] = srcStarts[1]
			srcStarts[1] = srcStarts[2]
			srcStarts[2] = si
			lowerStarts[0] = lowerStarts[1]
			lowerStarts[1] = lowerStarts[2]
			lowerStarts[2] = li
		}
		sEnd := si + sWidth
		lEnd := li + lWidth
		if count == 3 {
			if err := sink.AddTextToken(TextToken{
				Term:        lower[lowerStarts[0]:lEnd],
				Position:    pos,
				StartOffset: srcStarts[0],
				EndOffset:   sEnd,
			}); err != nil {
				return err
			}
			pos++
		}
		si = sEnd
		li = lEnd
	}
	return nil
}

func analyzeCodeTextToSinkAdmitted(text string, maxTokenBytes int, sink TextTokenSink, admit func(uint64) error) error {
	if maxTokenBytes <= 0 {
		maxTokenBytes = DefaultSimpleTextMaxTokenBytes
	}
	var builder strings.Builder
	start := -1
	position := 0
	oversized := false
	flush := func(end int) error {
		if start < 0 {
			return nil
		}
		if oversized {
			position++
			oversized = false
			builder.Reset()
			start = -1
			return nil
		}
		term := builder.String()
		if term != "" {
			if err := sink.AddTextToken(TextToken{
				Term:        term,
				Position:    position,
				StartOffset: start,
				EndOffset:   end,
			}); err != nil {
				return err
			}
			position++
		}
		builder.Reset()
		start = -1
		return nil
	}
	var prevRune rune
	prevValid := false
	for i := 0; i < len(text); {
		r, size := utf8.DecodeRuneInString(text[i:])
		if !simpleTextTokenRune(r) || r == '_' {
			if err := flush(i); err != nil {
				return err
			}
			prevValid = false
			i += size
			continue
		}
		// Split on camelCase transitions:
		// 1) lower -> Upper (e.g. "fooBar" -> "foo", "bar")
		// 2) acronym -> Word (e.g. "HTTPRequest" -> "http", "request"), while keeping
		//    short plurals like "IDs" / "PRs" intact.
		if start >= 0 && prevValid && unicode.IsUpper(r) {
			if unicode.IsLower(prevRune) {
				if err := flush(i); err != nil {
					return err
				}
			} else if unicode.IsUpper(prevRune) && i+size < len(text) {
				nextRune, nextSize := utf8.DecodeRuneInString(text[i+size:])
				if unicode.IsLower(nextRune) {
					// Avoid splitting short plural suffixes like "IDs" or "PRs" where only a single trailing 's' follows.
					isTrailingPluralS := nextRune == 's' && (i+size+nextSize >= len(text) || func() bool {
						after, _ := utf8.DecodeRuneInString(text[i+size+nextSize:])
						return !simpleTextTokenRune(after) || after == '_'
					}())
					if !isTrailingPluralS {
						if err := flush(i); err != nil {
							return err
						}
					}
				}
			}
		}
		if start < 0 {
			start = i
		}
		prevRune = r
		prevValid = true
		if oversized {
			i += size
			continue
		}
		lr := unicode.ToLower(r)
		width := utf8.RuneLen(lr)
		if builder.Len()+width > maxTokenBytes {
			oversized = true
			builder.Reset()
			i += size
			continue
		}
		if admit != nil {
			if err := growTextNormalizer(&builder, lr, admit); err != nil {
				return err
			}
		}
		builder.WriteRune(lr)
		i += size
	}
	return flush(len(text))
}

func analyzeSimpleTextToSink(text string, sink TextTokenSink) error {
	return analyzeSimpleTextToSinkAdmitted(text, DefaultSimpleTextMaxTokenBytes, sink, nil)
}

func simpleTextHasOversizedToken(text string, maxTokenBytes int) bool {
	if maxTokenBytes <= 0 {
		maxTokenBytes = DefaultSimpleTextMaxTokenBytes
	}
	tokenBytes := 0
	for _, r := range text {
		if simpleTextTokenRune(r) {
			tokenBytes += utf8.RuneLen(unicode.ToLower(r))
			if tokenBytes > maxTokenBytes {
				return true
			}
			continue
		}
		tokenBytes = 0
	}
	return false
}

// textNormalizerGrowthCharge checks the Go 1.26 Builder.Grow allocation target
// 2*cap+width before any growth. Q covers allocator rounding for the complete new
// backing; obsolete cohorts are never subtracted. Width is the encoded rune size.
func textNormalizerGrowthCharge(length, capacity, width int) (uint64, error) {
	maxInt := int(^uint(0) >> 1)
	if length < 0 || capacity < length || width < 1 || width > utf8.UTFMax || length > maxInt-width {
		return 0, memtable.ErrCOWCapacity
	}
	if capacity-length >= width {
		return 0, nil
	}
	if capacity > (maxInt-width)/2 {
		return 0, memtable.ErrCOWCapacity
	}
	charge := memtable.COWAllocationCharge(uint64(2*capacity + width))
	if charge == ^uint64(0) {
		return 0, memtable.ErrCOWCapacity
	}
	return charge, nil
}

func growTextNormalizer(builder *strings.Builder, r rune, admit func(uint64) error) error {
	width := utf8.RuneLen(r)
	charge, err := textNormalizerGrowthCharge(builder.Len(), builder.Cap(), width)
	if err != nil || charge == 0 {
		return err
	}
	if err := admit(charge); err != nil {
		return err
	}
	// Go 1.26 WriteRune uses utf8.AppendRune's exact-width append. Grow
	// guarantees that width free, so the following WriteRune cannot allocate.
	// Do not observe/charge capacity afterward.
	builder.Grow(width)
	return nil
}

func analyzeSimpleTextToSinkAdmitted(text string, maxTokenBytes int, sink TextTokenSink, admit func(uint64) error) error {
	if maxTokenBytes <= 0 {
		maxTokenBytes = DefaultSimpleTextMaxTokenBytes
	}
	var builder strings.Builder
	start := -1
	position := 0
	oversized := false
	flush := func(end int) error {
		if start < 0 {
			return nil
		}
		if oversized {
			position++
			oversized = false
			builder.Reset()
			start = -1
			return nil
		}
		term := builder.String()
		if term != "" {
			if err := sink.AddTextToken(TextToken{
				Term:        term,
				Position:    position,
				StartOffset: start,
				EndOffset:   end,
			}); err != nil {
				return err
			}
			position++
		}
		builder.Reset()
		start = -1
		return nil
	}
	for offset, r := range text {
		if simpleTextTokenRune(r) {
			if start < 0 {
				start = offset
			}
			if oversized {
				continue
			}
			r = unicode.ToLower(r)
			width := utf8.RuneLen(r)
			if builder.Len()+width > maxTokenBytes {
				oversized = true
				builder.Reset()
				continue
			}
			if admit != nil {
				if err := growTextNormalizer(&builder, r, admit); err != nil {
					return err
				}
			}
			builder.WriteRune(r)
			continue
		}
		if err := flush(offset); err != nil {
			return err
		}
	}
	return flush(len(text))
}

func simpleTextTokenRune(r rune) bool {
	return r == '_' || unicode.IsLetter(r) || unicode.IsDigit(r)
}

func splitByNonAlphaTokenRune(r rune) bool {
	return unicode.IsLetter(r) || unicode.IsDigit(r)
}

func analyzeSplitByNonAlphaTextToSinkAdmitted(text string, maxTokenBytes int, sink TextTokenSink, admit func(uint64) error) error {
	if maxTokenBytes <= 0 {
		maxTokenBytes = DefaultSimpleTextMaxTokenBytes
	}
	var builder strings.Builder
	start := -1
	position := 0
	oversized := false
	flush := func(end int) error {
		if start < 0 {
			return nil
		}
		if oversized {
			position++
			oversized = false
			builder.Reset()
			start = -1
			return nil
		}
		term := builder.String()
		if term != "" {
			if err := sink.AddTextToken(TextToken{
				Term:        term,
				Position:    position,
				StartOffset: start,
				EndOffset:   end,
			}); err != nil {
				return err
			}
			position++
		}
		builder.Reset()
		start = -1
		return nil
	}
	for i := 0; i < len(text); {
		b := text[i]
		if b < utf8.RuneSelf {
			if (b >= 'a' && b <= 'z') || (b >= '0' && b <= '9') {
				if start < 0 {
					start = i
				}
				if !oversized {
					if builder.Len()+1 > maxTokenBytes {
						oversized = true
						builder.Reset()
					} else {
						if admit != nil {
							if err := growTextNormalizer(&builder, rune(b), admit); err != nil {
								return err
							}
						}
						builder.WriteByte(b)
					}
				}
				i++
				continue
			}
			if b >= 'A' && b <= 'Z' {
				if start < 0 {
					start = i
				}
				if !oversized {
					lb := b + ('a' - 'A')
					if builder.Len()+1 > maxTokenBytes {
						oversized = true
						builder.Reset()
					} else {
						if admit != nil {
							if err := growTextNormalizer(&builder, rune(lb), admit); err != nil {
								return err
							}
						}
						builder.WriteByte(lb)
					}
				}
				i++
				continue
			}
			if err := flush(i); err != nil {
				return err
			}
			i++
			continue
		}
		r, size := utf8.DecodeRuneInString(text[i:])
		if splitByNonAlphaTokenRune(r) {
			if start < 0 {
				start = i
			}
			if !oversized {
				lr := unicode.ToLower(r)
				width := utf8.RuneLen(lr)
				if builder.Len()+width > maxTokenBytes {
					oversized = true
					builder.Reset()
				} else {
					if admit != nil {
						if err := growTextNormalizer(&builder, lr, admit); err != nil {
							return err
						}
					}
					builder.WriteRune(lr)
				}
			}
			i += size
			continue
		}
		if err := flush(i); err != nil {
			return err
		}
		i += size
	}
	return flush(len(text))
}
