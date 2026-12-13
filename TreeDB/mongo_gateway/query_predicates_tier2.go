package mongogateway

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/big"
	"math/bits"
	"regexp"
	"regexp/syntax"
	"strings"
	"sync"
	"unicode/utf8"
	"unsafe"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/mongo_gateway/wire"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

const (
	mongoQueryMaxRegexPatternBytes = 1024
	mongoQueryMaxRegexOptionsBytes = 16
	mongoQueryMaxElemMatchDepth    = 8
	mongoQueryMaxTypeChoices       = 64
	mongoQueryMaxAllElements       = 256

	regexCacheShardCount = 16
	regexCacheShardCap   = 64
)

const (
	regexFlagI uint8 = 1 << iota
	regexFlagM
	regexFlagS
)

type regexCacheKey struct {
	flags   uint8
	pattern string
}

type compiledRegexEntry struct {
	re                *regexp.Regexp
	pattern           string
	flags             uint8
	pureLiteralPrefix bool
	hasPrefix         bool
	prefixLower       string
	prefixLowerBytes  []byte
	prefixUpper       string
	prefixHasUpper    bool
	prefixLowerRaw    bson.RawValue
	prefixUpperRaw    bson.RawValue
	inlineBuf         [96]byte
}

func (e *compiledRegexEntry) ready() bool {
	return e != nil && (e.pureLiteralPrefix || e.re != nil)
}

func (e *compiledRegexEntry) matchString(s string) bool {
	if e == nil {
		return false
	}
	if e.pureLiteralPrefix {
		return strings.HasPrefix(s, e.prefixLower)
	}
	return e.re != nil && e.re.MatchString(s)
}

// extractPureLiteralAnchoredPrefix recognizes case-sensitive single-line
// anchored literal prefixes (^<ascii-literal>) containing zero regex
// metacharacters, where strings.HasPrefix is 100% equivalent to RE2.
func extractPureLiteralAnchoredPrefix(pattern string, flags uint8) (string, bool) {
	if flags&(regexFlagI|regexFlagM) != 0 || len(pattern) < 2 || pattern[0] != '^' {
		return "", false
	}
	for i := 1; i < len(pattern); i++ {
		b := pattern[i]
		if b < 0x20 || b > 0x7e {
			return "", false
		}
		switch b {
		case '\\', '.', '+', '*', '?', '(', ')', '|', '[', ']', '{', '}', '^', '$':
			return "", false
		}
	}
	return pattern[1:], true
}

type regexCacheShard struct {
	mu      sync.RWMutex
	entries map[regexCacheKey]*compiledRegexEntry
	ring    []regexCacheKey
	next    int
}

var mongoRegexCache [regexCacheShardCount]regexCacheShard

func hashRegexCacheKey(flags uint8, pattern string) uint32 {
	var h uint32 = 2166136261
	h ^= uint32(flags)
	h *= 16777619
	for i := 0; i < len(pattern); i++ {
		h ^= uint32(pattern[i])
		h *= 16777619
	}
	return h
}

func parseRegexOptions(options string) (uint8, error) {
	if len(options) > mongoQueryMaxRegexOptionsBytes {
		return 0, fmt.Errorf("Mongo gateway $regex $options exceeds %d bytes", mongoQueryMaxRegexOptionsBytes)
	}
	var flags uint8
	for i := 0; i < len(options); i++ {
		switch options[i] {
		case 'i':
			flags |= regexFlagI
		case 'm':
			flags |= regexFlagM
		case 's':
			flags |= regexFlagS
		default:
			return 0, fmt.Errorf("Mongo gateway $regex does not support option %q", string(options[i]))
		}
	}
	return flags, nil
}

func compileCachedRegex(pattern, options string) (*compiledRegexEntry, error) {
	if len(pattern) > mongoQueryMaxRegexPatternBytes {
		return nil, fmt.Errorf("Mongo gateway $regex pattern exceeds %d bytes", mongoQueryMaxRegexPatternBytes)
	}
	flags, err := parseRegexOptions(options)
	if err != nil {
		return nil, err
	}
	if prefix, ok := extractPureLiteralAnchoredPrefix(pattern, flags); ok {
		entry := &compiledRegexEntry{
			flags:             flags,
			pureLiteralPrefix: true,
			hasPrefix:         true,
		}
		// Pure literal anchored prefixes are printable ASCII (0x20..0x7e), so
		// nextUTF8PrefixBound always succeeds by incrementing the last byte.
		rawElemLen := 4 + len(prefix) + 1
		if len(pattern)+2*rawElemLen <= len(entry.inlineBuf) {
			buf := entry.inlineBuf[:0]
			patStart := len(buf)
			buf = append(buf, pattern...)
			entry.pattern = unsafe.String(unsafe.SliceData(buf[patStart:]), len(pattern))

			loStart := len(buf)
			buf = bsoncore.AppendString(buf, prefix)
			loSlice := buf[loStart:len(buf):len(buf)]
			entry.prefixLowerRaw = bson.RawValue{Type: bson.TypeString, Value: loSlice}
			entry.prefixLowerBytes = loSlice[4 : 4+len(prefix)]
			entry.prefixLower = unsafe.String(unsafe.SliceData(entry.prefixLowerBytes), len(prefix))

			hiStart := len(buf)
			buf = bsoncore.AppendString(buf, prefix)
			hiSlice := buf[hiStart:len(buf):len(buf)]
			hiSlice[4+len(prefix)-1]++
			entry.prefixHasUpper = true
			entry.prefixUpperRaw = bson.RawValue{Type: bson.TypeString, Value: hiSlice}
			entry.prefixUpper = unsafe.String(unsafe.SliceData(hiSlice[4:]), len(prefix))
		} else {
			ownedPattern := strings.Clone(pattern)
			ownedPrefix := ownedPattern[1:]
			entry.pattern = ownedPattern
			entry.prefixLower = ownedPrefix
			loSlice := bsoncore.AppendString(nil, ownedPrefix)
			entry.prefixLowerRaw = bson.RawValue{Type: bson.TypeString, Value: loSlice}
			entry.prefixLowerBytes = loSlice[4 : 4+len(ownedPrefix)]
			if upper, hasUpper := nextUTF8PrefixBound(ownedPrefix); hasUpper {
				entry.prefixUpper = upper
				entry.prefixHasUpper = true
				entry.prefixUpperRaw = bson.RawValue{
					Type:  bson.TypeString,
					Value: bsoncore.AppendString(nil, upper),
				}
			}
		}
		return entry, nil
	}
	shard := &mongoRegexCache[hashRegexCacheKey(flags, pattern)&(regexCacheShardCount-1)]
	lookupKey := regexCacheKey{flags: flags, pattern: pattern}

	shard.mu.RLock()
	if shard.entries != nil {
		if entry, ok := shard.entries[lookupKey]; ok {
			shard.mu.RUnlock()
			return entry, nil
		}
	}
	shard.mu.RUnlock()

	expr := pattern
	if flags != 0 {
		var flagBuf [6]byte
		n := 0
		flagBuf[n] = '('
		n++
		flagBuf[n] = '?'
		n++
		if flags&regexFlagI != 0 {
			flagBuf[n] = 'i'
			n++
		}
		if flags&regexFlagM != 0 {
			flagBuf[n] = 'm'
			n++
		}
		if flags&regexFlagS != 0 {
			flagBuf[n] = 's'
			n++
		}
		flagBuf[n] = ')'
		n++
		expr = string(flagBuf[:n]) + pattern
	}
	re, err := regexp.Compile(expr)
	if err != nil {
		return nil, fmt.Errorf("Mongo gateway invalid $regex pattern: %w", err)
	}

	ownedPattern := strings.Clone(pattern)
	entry := &compiledRegexEntry{
		re:      re,
		pattern: ownedPattern,
		flags:   flags,
	}
	if prefix, ok := extractAnchoredRegexPrefix(ownedPattern, flags); ok {
		entry.hasPrefix = true
		entry.prefixLower = prefix
		loSlice := bsoncore.AppendString(nil, prefix)
		entry.prefixLowerRaw = bson.RawValue{
			Type:  bson.TypeString,
			Value: loSlice,
		}
		entry.prefixLowerBytes = loSlice[4 : 4+len(prefix)]
		if upper, hasUpper := nextUTF8PrefixBound(prefix); hasUpper {
			entry.prefixUpper = upper
			entry.prefixHasUpper = true
			entry.prefixUpperRaw = bson.RawValue{
				Type:  bson.TypeString,
				Value: bsoncore.AppendString(nil, upper),
			}
		}
	}

	storeKey := regexCacheKey{flags: flags, pattern: ownedPattern}
	shard.mu.Lock()
	if shard.entries == nil {
		shard.entries = make(map[regexCacheKey]*compiledRegexEntry, regexCacheShardCap)
		shard.ring = make([]regexCacheKey, 0, regexCacheShardCap)
	}
	if existing, ok := shard.entries[storeKey]; ok {
		shard.mu.Unlock()
		return existing, nil
	}
	if len(shard.ring) < regexCacheShardCap {
		shard.ring = append(shard.ring, storeKey)
	} else {
		evict := shard.ring[shard.next]
		delete(shard.entries, evict)
		shard.ring[shard.next] = storeKey
		shard.next = (shard.next + 1) % regexCacheShardCap
	}
	shard.entries[storeKey] = entry
	shard.mu.Unlock()
	return entry, nil
}

// extractAnchoredRegexPrefix extracts a leading case-sensitive literal prefix
// from an anchored (^...) RE2 pattern suitable for a secondary index range
// scan [prefix, nextUTF8PrefixBound(prefix)). Returns ("", false) whenever the
// pattern is case-insensitive, multiline, unanchored, or starts with a
// non-literal construct.
func extractAnchoredRegexPrefix(pattern string, flags uint8) (string, bool) {
	if flags&(regexFlagI|regexFlagM) != 0 || pattern == "" {
		return "", false
	}
	re, err := syntax.Parse(pattern, syntax.Perl)
	if err != nil {
		return "", false
	}
	re = re.Simplify()
	re = unwrapSyntaxCapture(re)
	if re == nil || re.Op != syntax.OpConcat || len(re.Sub) < 2 {
		return "", false
	}
	first := unwrapSyntaxCapture(re.Sub[0])
	if first == nil || first.Op != syntax.OpBeginText {
		return "", false
	}
	var b strings.Builder
	for _, sub := range re.Sub[1:] {
		if !appendLeadingSyntaxLiteral(&b, sub) {
			break
		}
	}
	if b.Len() == 0 {
		return "", false
	}
	return b.String(), true
}

func unwrapSyntaxCapture(re *syntax.Regexp) *syntax.Regexp {
	for re != nil && re.Op == syntax.OpCapture && len(re.Sub) == 1 {
		re = re.Sub[0]
	}
	return re
}

func appendLeadingSyntaxLiteral(b *strings.Builder, sub *syntax.Regexp) bool {
	if sub == nil {
		return false
	}
	switch sub.Op {
	case syntax.OpLiteral:
		if sub.Flags&syntax.FoldCase != 0 {
			return false
		}
		for _, r := range sub.Rune {
			b.WriteRune(r)
		}
		return true
	case syntax.OpEmptyMatch, syntax.OpBeginText:
		return true
	case syntax.OpCapture:
		if len(sub.Sub) != 1 {
			return false
		}
		return appendLeadingSyntaxLiteral(b, sub.Sub[0])
	case syntax.OpConcat:
		for _, child := range sub.Sub {
			if !appendLeadingSyntaxLiteral(b, child) {
				return false
			}
		}
		return true
	case syntax.OpPlus:
		if len(sub.Sub) == 1 {
			appendLeadingSyntaxLiteral(b, sub.Sub[0])
		}
		return false
	default:
		return false
	}
}

// nextUTF8PrefixBound returns the lexicographically smallest valid UTF-8
// string strictly greater than every string having prefix. Returns ("", false)
// only if prefix consists exclusively of utf8.MaxRune code points.
func nextUTF8PrefixBound(prefix string) (string, bool) {
	for len(prefix) > 0 {
		r, size := utf8.DecodeLastRuneInString(prefix)
		if r == utf8.RuneError && size == 1 {
			b := prefix[len(prefix)-1]
			if b < 0xff {
				return prefix[:len(prefix)-1] + string(b+1), true
			}
			prefix = prefix[:len(prefix)-1]
			continue
		}
		if r < utf8.MaxRune {
			nextR := r + 1
			if nextR >= 0xD800 && nextR <= 0xDFFF {
				nextR = 0xE000
			}
			return prefix[:len(prefix)-size] + string(nextR), true
		}
		prefix = prefix[:len(prefix)-size]
	}
	return "", false
}

type findTier2Spec struct {
	regex          *compiledRegexEntry
	elemMatch      *findElemMatchSpec
	size           int64
	typeMask       uint32
	allItems       []findAllItem
	allPureStrings bool
	modDiv         int64
	modRem         int64
}

func allItemsArePureStrings(items []findAllItem) bool {
	if len(items) == 0 || len(items) > 64 {
		return false
	}
	for i := range items {
		if items[i].kind != findAllItemValue || items[i].value.Type != bson.TypeString || len(items[i].value.Value) < 5 {
			return false
		}
	}
	return true
}

type findElemMatchSpec struct {
	isScalar       bool
	scalarPreds    []findPredicate
	strRangeFast   bool
	strRangeEmpty  bool
	strRangeHasLo  bool
	strRangeLoInc  bool
	strRangeLo     []byte
	strRangeHasHi  bool
	strRangeHiInc  bool
	strRangeHi     []byte
	docPlan        findPlan
	docSinglePass  bool
	docAllPredMask uint64
}

func initElemMatchStringRangeFast(spec *findElemMatchSpec) {
	if spec == nil || !spec.isScalar || len(spec.scalarPreds) == 0 {
		return
	}
	var lo, hi []byte
	var hasLo, loInc, hasHi, hiInc bool
	for i := range spec.scalarPreds {
		p := &spec.scalarPreds[i]
		if p.negate || len(p.values) != 1 || p.values[0].Type != bson.TypeString {
			return
		}
		s, ok := rawValueStringBytes(p.values[0])
		if !ok {
			return
		}
		sCopy := bytes.Clone(s)
		switch p.op {
		case findPredicateEq:
			if !hasLo || bytes.Compare(sCopy, lo) > 0 {
				lo, loInc, hasLo = sCopy, true, true
			}
			if !hasHi || bytes.Compare(sCopy, hi) < 0 {
				hi, hiInc, hasHi = sCopy, true, true
			}
		case findPredicateGT:
			if !hasLo {
				lo, loInc, hasLo = sCopy, false, true
			} else if cmp := bytes.Compare(sCopy, lo); cmp > 0 || (cmp == 0 && loInc) {
				lo, loInc = sCopy, false
			}
		case findPredicateGTE:
			if !hasLo || bytes.Compare(sCopy, lo) > 0 {
				lo, loInc, hasLo = sCopy, true, true
			}
		case findPredicateLT:
			if !hasHi {
				hi, hiInc, hasHi = sCopy, false, true
			} else if cmp := bytes.Compare(sCopy, hi); cmp < 0 || (cmp == 0 && hiInc) {
				hi, hiInc = sCopy, false
			}
		case findPredicateLTE:
			if !hasHi || bytes.Compare(sCopy, hi) < 0 {
				hi, hiInc, hasHi = sCopy, true, true
			}
		default:
			return
		}
	}
	spec.strRangeFast = true
	spec.strRangeHasLo = hasLo
	spec.strRangeLoInc = loInc
	spec.strRangeLo = lo
	spec.strRangeHasHi = hasHi
	spec.strRangeHiInc = hiInc
	spec.strRangeHi = hi
	if hasLo && hasHi {
		cmp := bytes.Compare(lo, hi)
		if cmp > 0 || (cmp == 0 && (!loInc || !hiInc)) {
			spec.strRangeEmpty = true
		}
	}
}

type findAllItemKind uint8

const (
	findAllItemValue findAllItemKind = iota + 1
	findAllItemElemMatch
	findAllItemRegex
)

type findAllItem struct {
	kind      findAllItemKind
	value     bson.RawValue
	elemMatch *findElemMatchSpec
	regex     *compiledRegexEntry
}

func predicateHasRegexPrefixRange(pred findPredicate) bool {
	return !pred.negate && pred.op == findPredicateRegex && pred.tier2 != nil && pred.tier2.regex != nil && pred.tier2.regex.hasPrefix
}

func regexPrefixIndexRangeBounds(pred findPredicate, valueType collections.IndexValueType) (lower indexRangeCandidateBound, upper indexRangeCandidateBound, hasUpper bool, ok bool) {
	if !predicateHasRegexPrefixRange(pred) {
		return indexRangeCandidateBound{}, indexRangeCandidateBound{}, false, false
	}
	entry := pred.tier2.regex
	switch valueType {
	case collections.IndexValueString:
		lower = indexRangeCandidateBound{value: entry.prefixLower, inclusive: true, set: true}
		if entry.prefixHasUpper {
			upper = indexRangeCandidateBound{value: entry.prefixUpper, inclusive: false, set: true}
			hasUpper = true
		}
		return lower, upper, hasUpper, true
	case collections.IndexValueBSONOrderedV2:
		lower = indexRangeCandidateBound{value: entry.prefixLowerRaw, inclusive: true, set: true}
		if entry.prefixHasUpper {
			upper = indexRangeCandidateBound{value: entry.prefixUpperRaw, inclusive: false, set: true}
			hasUpper = true
		}
		return lower, upper, hasUpper, true
	default:
		return indexRangeCandidateBound{}, indexRangeCandidateBound{}, false, false
	}
}

func cloneFindTier2Spec(in *findTier2Spec) *findTier2Spec {
	if in == nil {
		return nil
	}
	out := *in
	if in.elemMatch != nil {
		out.elemMatch = cloneFindElemMatchSpec(in.elemMatch)
	}
	if len(in.allItems) > 0 {
		out.allItems = make([]findAllItem, len(in.allItems))
		for i, item := range in.allItems {
			out.allItems[i] = item
			if item.kind == findAllItemValue {
				out.allItems[i].value.Value = bytes.Clone(item.value.Value)
			}
			if item.elemMatch != nil {
				out.allItems[i].elemMatch = cloneFindElemMatchSpec(item.elemMatch)
			}
		}
	}
	return &out
}

func cloneFindElemMatchSpec(in *findElemMatchSpec) *findElemMatchSpec {
	if in == nil {
		return nil
	}
	out := &findElemMatchSpec{
		isScalar:       in.isScalar,
		strRangeFast:   in.strRangeFast,
		strRangeEmpty:  in.strRangeEmpty,
		strRangeHasLo:  in.strRangeHasLo,
		strRangeLoInc:  in.strRangeLoInc,
		strRangeLo:     bytes.Clone(in.strRangeLo),
		strRangeHasHi:  in.strRangeHasHi,
		strRangeHiInc:  in.strRangeHiInc,
		strRangeHi:     bytes.Clone(in.strRangeHi),
		docSinglePass:  in.docSinglePass,
		docAllPredMask: in.docAllPredMask,
	}
	if in.isScalar {
		out.scalarPreds = cloneFindPredicatesForCursor(in.scalarPreds)
	} else {
		out.docPlan = cloneFindPlanForCursor(in.docPlan)
	}
	return out
}

func findTier2SpecRetainedBytes(spec *findTier2Spec, addString func(string)) int {
	if spec == nil {
		return 0
	}
	total := int(unsafe.Sizeof(findTier2Spec{}))
	if spec.regex != nil {
		total += int(unsafe.Sizeof(compiledRegexEntry{}))
		addString(spec.regex.pattern)
		addString(spec.regex.prefixLower)
		addString(spec.regex.prefixUpper)
		total += len(spec.regex.prefixLowerRaw.Value) + len(spec.regex.prefixUpperRaw.Value)
	}
	if spec.elemMatch != nil {
		total += findElemMatchSpecRetainedBytes(spec.elemMatch, addString)
	}
	if len(spec.allItems) > 0 {
		total += len(spec.allItems) * int(unsafe.Sizeof(findAllItem{}))
		for _, item := range spec.allItems {
			total += len(item.value.Value)
			if item.elemMatch != nil {
				total += findElemMatchSpecRetainedBytes(item.elemMatch, addString)
			}
			if item.regex != nil {
				addString(item.regex.pattern)
			}
		}
	}
	return total
}

func findElemMatchSpecRetainedBytes(spec *findElemMatchSpec, addString func(string)) int {
	if spec == nil {
		return 0
	}
	total := int(unsafe.Sizeof(findElemMatchSpec{}))
	total += len(spec.strRangeLo) + len(spec.strRangeHi)
	if spec.isScalar {
		total += findPredicatesRetainedBytes(spec.scalarPreds, addString)
	} else {
		total += findPlanCursorRetainedBytes(spec.docPlan)
	}
	return total
}

func parseSizeOperand(value bson.RawValue) (int64, error) {
	switch value.Type {
	case bson.TypeInt32:
		v, ok := value.Int32OK()
		if !ok || v < 0 {
			return 0, errors.New("Mongo gateway $size must be a non-negative integer")
		}
		return int64(v), nil
	case bson.TypeInt64:
		v, ok := value.Int64OK()
		if !ok || v < 0 {
			return 0, errors.New("Mongo gateway $size must be a non-negative integer")
		}
		return v, nil
	case bson.TypeDouble:
		v, ok := value.DoubleOK()
		if !ok {
			return 0, errors.New("Mongo gateway $size must be a non-negative integer")
		}
		intVal, exact := exactInt64FromFloat64(v)
		if !exact || intVal < 0 {
			return 0, errors.New("Mongo gateway $size must be a non-negative integer")
		}
		return intVal, nil
	default:
		return 0, errors.New("Mongo gateway $size must be a non-negative integer")
	}
}

func bsonTypeMaskForCode(code int64) (uint32, bool) {
	switch code {
	case 1: // double
		return 1 << uint(bson.TypeDouble), true
	case 2: // string
		return 1 << uint(bson.TypeString), true
	case 3: // object
		return 1 << uint(bson.TypeEmbeddedDocument), true
	case 4: // array
		return 1 << uint(bson.TypeArray), true
	case 5: // binData
		return 1 << uint(bson.TypeBinary), true
	case 7: // objectId
		return 1 << uint(bson.TypeObjectID), true
	case 8: // bool
		return 1 << uint(bson.TypeBoolean), true
	case 9: // date
		return 1 << uint(bson.TypeDateTime), true
	case 10: // null
		return 1 << uint(bson.TypeNull), true
	case 11: // regex
		return 1 << uint(bson.TypeRegex), true
	case 16: // int
		return 1 << uint(bson.TypeInt32), true
	case 17: // timestamp
		return 1 << uint(bson.TypeTimestamp), true
	case 18: // long
		return 1 << uint(bson.TypeInt64), true
	case 19: // decimal
		return 1 << uint(bson.TypeDecimal128), true
	default:
		return 0, false
	}
}

func bsonTypeMaskForAlias(alias string) (uint32, bool) {
	switch alias {
	case "double":
		return 1 << uint(bson.TypeDouble), true
	case "string":
		return 1 << uint(bson.TypeString), true
	case "object":
		return 1 << uint(bson.TypeEmbeddedDocument), true
	case "array":
		return 1 << uint(bson.TypeArray), true
	case "binData":
		return 1 << uint(bson.TypeBinary), true
	case "objectId":
		return 1 << uint(bson.TypeObjectID), true
	case "bool":
		return 1 << uint(bson.TypeBoolean), true
	case "date":
		return 1 << uint(bson.TypeDateTime), true
	case "null":
		return 1 << uint(bson.TypeNull), true
	case "regex":
		return 1 << uint(bson.TypeRegex), true
	case "int":
		return 1 << uint(bson.TypeInt32), true
	case "timestamp":
		return 1 << uint(bson.TypeTimestamp), true
	case "long":
		return 1 << uint(bson.TypeInt64), true
	case "decimal":
		return 1 << uint(bson.TypeDecimal128), true
	case "number":
		return (1 << uint(bson.TypeDouble)) |
			(1 << uint(bson.TypeInt32)) |
			(1 << uint(bson.TypeInt64)) |
			(1 << uint(bson.TypeDecimal128)), true
	default:
		return 0, false
	}
}

func parseSingleTypeMask(value bson.RawValue) (uint32, error) {
	switch value.Type {
	case bson.TypeString:
		alias, ok := value.StringValueOK()
		if !ok {
			return 0, errors.New("Mongo gateway $type alias must be a valid string")
		}
		mask, ok := bsonTypeMaskForAlias(alias)
		if !ok {
			return 0, fmt.Errorf("Mongo gateway $type does not support alias %q", alias)
		}
		return mask, nil
	case bson.TypeInt32:
		code, ok := value.Int32OK()
		if !ok {
			return 0, errors.New("Mongo gateway $type code must be a valid integer")
		}
		mask, ok := bsonTypeMaskForCode(int64(code))
		if !ok {
			return 0, fmt.Errorf("Mongo gateway $type does not support code %d", code)
		}
		return mask, nil
	case bson.TypeInt64:
		code, ok := value.Int64OK()
		if !ok {
			return 0, errors.New("Mongo gateway $type code must be a valid integer")
		}
		mask, ok := bsonTypeMaskForCode(code)
		if !ok {
			return 0, fmt.Errorf("Mongo gateway $type does not support code %d", code)
		}
		return mask, nil
	case bson.TypeDouble:
		v, ok := value.DoubleOK()
		if !ok {
			return 0, errors.New("Mongo gateway $type code must be a valid integer")
		}
		code, exact := exactInt64FromFloat64(v)
		if !exact {
			return 0, errors.New("Mongo gateway $type code must be an integer")
		}
		mask, ok := bsonTypeMaskForCode(code)
		if !ok {
			return 0, fmt.Errorf("Mongo gateway $type does not support code %d", code)
		}
		return mask, nil
	default:
		return 0, errors.New("Mongo gateway $type operand must be a type code, alias, or non-empty array")
	}
}

func parseTypeOperand(value bson.RawValue) (uint32, error) {
	if arr, ok := value.ArrayOK(); ok {
		values, err := boundedBSONArrayValues(arr, mongoQueryMaxTypeChoices, "$type")
		if err != nil {
			return 0, err
		}
		if len(values) == 0 {
			return 0, errors.New("Mongo gateway $type array must not be empty")
		}
		var mask uint32
		for _, item := range values {
			itemMask, err := parseSingleTypeMask(item)
			if err != nil {
				return 0, err
			}
			mask |= itemMask
		}
		return mask, nil
	}
	return parseSingleTypeMask(value)
}

func truncateRawNumberToInt64(value bson.RawValue) (int64, bool) {
	switch value.Type {
	case bson.TypeInt32:
		v, ok := value.Int32OK()
		return int64(v), ok
	case bson.TypeInt64:
		return value.Int64OK()
	case bson.TypeDouble:
		v, ok := value.DoubleOK()
		if !ok || math.IsNaN(v) || math.IsInf(v, 0) {
			return 0, false
		}
		tr := math.Trunc(v)
		const minInt64AsFloat64 = -9223372036854775808.0
		const maxInt64PlusOneAsFloat64 = 9223372036854775808.0
		if tr < minInt64AsFloat64 || tr >= maxInt64PlusOneAsFloat64 {
			return 0, false
		}
		return int64(tr), true
	case bson.TypeDecimal128:
		v, ok := value.Decimal128OK()
		if !ok || v.IsNaN() || v.IsInf() != 0 {
			return 0, false
		}
		rat, ok := decimal128Rat(v)
		if !ok {
			return 0, false
		}
		quot := new(big.Int).Quo(rat.Num(), rat.Denom())
		if !quot.IsInt64() {
			return 0, false
		}
		return quot.Int64(), true
	default:
		return 0, false
	}
}

func parseModOperand(value bson.RawValue) (int64, int64, error) {
	arr, ok := value.ArrayOK()
	if !ok {
		return 0, 0, errors.New("Mongo gateway $mod operand must be a 2-element array")
	}
	values, err := boundedBSONArrayValues(arr, 2, "$mod")
	if err != nil {
		return 0, 0, errors.New("Mongo gateway $mod operand must be a 2-element array")
	}
	if len(values) != 2 {
		return 0, 0, errors.New("Mongo gateway $mod operand must be a 2-element array")
	}
	divisor, ok := truncateRawNumberToInt64(values[0])
	if !ok {
		return 0, 0, errors.New("Mongo gateway $mod divisor must be a finite numeric value")
	}
	if divisor == 0 {
		return 0, 0, errors.New("Mongo gateway $mod divisor cannot be 0")
	}
	remainder, ok := truncateRawNumberToInt64(values[1])
	if !ok {
		return 0, 0, errors.New("Mongo gateway $mod remainder must be a finite numeric value")
	}
	return divisor, remainder, nil
}

func parseElemMatchSpec(value bson.RawValue, budget *findPredicateParseBudget, depth int) (*findElemMatchSpec, error) {
	if depth > mongoQueryMaxElemMatchDepth {
		return nil, fmt.Errorf("Mongo gateway $elemMatch nesting exceeds %d levels", mongoQueryMaxElemMatchDepth)
	}
	doc, ok := value.DocumentOK()
	if !ok {
		return nil, errors.New("Mongo gateway $elemMatch operand must be a document")
	}
	sawFieldOp := false
	sawBoolOp := false
	sawNonOp := false
	count := 0
	err := forEachBoundedBSONDocumentElement(doc, mongoQueryMaxBooleanPredicates, errFindPredicateCap, func(elem bson.RawElement) error {
		key, err := bsoncore.Element(elem).KeyBytesErr()
		if err != nil {
			return err
		}
		count++
		if len(key) > 0 && key[0] == '$' {
			switch string(key) {
			case "$and", "$or", "$nor":
				sawBoolOp = true
			default:
				sawFieldOp = true
			}
		} else {
			sawNonOp = true
		}
		if sawFieldOp && (sawNonOp || sawBoolOp) {
			return errors.New("Mongo gateway $elemMatch cannot mix element operators and document predicates")
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if count == 0 {
		return nil, errors.New("Mongo gateway $elemMatch operand must not be empty")
	}
	if sawFieldOp {
		preds, _, err := appendOperatorDocumentPredicates(nil, nil, "", doc, budget, depth, true)
		if err != nil {
			return nil, err
		}
		if err := budget.consume(len(preds)); err != nil {
			return nil, err
		}
		spec := &findElemMatchSpec{
			isScalar:    true,
			scalarPreds: preds,
		}
		initElemMatchStringRangeFast(spec)
		return spec, nil
	}
	preds, orBranches, norBranches, err := parseFindFilterWithBudget(wire.Document(doc), budget, depth)
	if err != nil {
		return nil, err
	}
	spec := &findElemMatchSpec{
		isScalar: false,
		docPlan: findPlan{
			predicates:  preds,
			orBranches:  orBranches,
			norBranches: norBranches,
		},
	}
	if len(preds) >= 1 && len(preds) <= 64 {
		allTopLevel := true
		for i := range preds {
			if preds[i].field == "" || strings.IndexByte(preds[i].field, '.') >= 0 {
				allTopLevel = false
				break
			}
		}
		if allTopLevel {
			spec.docSinglePass = true
			if len(preds) == 64 {
				spec.docAllPredMask = ^uint64(0)
			} else {
				spec.docAllPredMask = (uint64(1) << uint(len(preds))) - 1
			}
		}
	}
	return spec, nil
}

func parseAllOperand(value bson.RawValue, budget *findPredicateParseBudget, depth int) ([]findAllItem, error) {
	arr, ok := value.ArrayOK()
	if !ok {
		return nil, errors.New("Mongo gateway $all operand must be an array")
	}
	values, err := boundedBSONArrayValues(arr, mongoQueryMaxAllElements, "$all")
	if err != nil {
		return nil, err
	}
	if len(values) == 0 {
		return nil, nil
	}
	items := make([]findAllItem, 0, len(values))
	sawElemMatch := false
	sawNonElemMatch := false
	for _, elem := range values {
		if elem.Type == bson.TypeRegex {
			pattern, options, ok := elem.RegexOK()
			if !ok {
				return nil, errors.New("Mongo gateway invalid BSON regex in $all")
			}
			entry, err := compileCachedRegex(pattern, options)
			if err != nil {
				return nil, err
			}
			if sawElemMatch {
				return nil, errors.New("Mongo gateway $all cannot mix $elemMatch with non-$elemMatch elements")
			}
			sawNonElemMatch = true
			items = append(items, findAllItem{kind: findAllItemRegex, regex: entry})
			continue
		}
		if doc, ok := elem.DocumentOK(); ok {
			isOpDoc, opCount, err := operatorDocument(doc)
			if err != nil {
				return nil, err
			}
			if isOpDoc {
				if opCount != 1 {
					return nil, errors.New("Mongo gateway $all operator element only supports $elemMatch")
				}
				var elemMatchVal bson.RawValue
				var opName string
				err := forEachBoundedBSONDocumentElement(doc, 1, errFindPredicateCap, func(e bson.RawElement) error {
					var keyErr error
					opName, keyErr = e.KeyErr()
					if keyErr != nil {
						return keyErr
					}
					elemMatchVal = e.Value()
					return nil
				})
				if err != nil {
					return nil, err
				}
				if opName != "$elemMatch" {
					return nil, fmt.Errorf("Mongo gateway $all does not support operator %q", opName)
				}
				spec, err := parseElemMatchSpec(elemMatchVal, budget, depth+1)
				if err != nil {
					return nil, err
				}
				if sawNonElemMatch {
					return nil, errors.New("Mongo gateway $all cannot mix $elemMatch with non-$elemMatch elements")
				}
				sawElemMatch = true
				items = append(items, findAllItem{kind: findAllItemElemMatch, elemMatch: spec})
				continue
			}
		}
		if sawElemMatch {
			return nil, errors.New("Mongo gateway $all cannot mix $elemMatch with non-$elemMatch elements")
		}
		sawNonElemMatch = true
		items = append(items, findAllItem{kind: findAllItemValue, value: elem})
	}
	return items, nil
}

// predicateUsesDirectFieldLookup reports whether the predicate operates on the
// field's direct value (preserving BSON arrays without flattening their
// elements as separate top-level candidates).
func predicateUsesDirectFieldLookup(op findPredicateOp) bool {
	switch op {
	case findPredicateElemMatch, findPredicateSize, findPredicateAll:
		return true
	default:
		return false
	}
}

func lookupDocumentDirectValues(doc wire.Document, field string) ([]bson.RawValue, bool, error) {
	return appendDocumentDirectValues(nil, doc, field)
}

func appendDocumentDirectValues(dst []bson.RawValue, doc wire.Document, field string) ([]bson.RawValue, bool, error) {
	if field == "" {
		return dst, false, nil
	}
	if strings.IndexByte(field, '.') < 0 {
		value, ok := lookupTopLevelRawValue(bson.Raw(doc), field)
		if !ok {
			return dst, false, nil
		}
		return append(dst, value), true, nil
	}
	var partBuf [8]string
	parts := splitPathInto(field, partBuf[:0])
	return appendDirectRawValuesForParts(dst, bson.Raw(doc), parts)
}

func appendDirectRawValuesForParts(dst []bson.RawValue, current bson.Raw, parts []string) ([]bson.RawValue, bool, error) {
	if len(parts) == 0 {
		return dst, false, nil
	}
	value, ok := lookupTopLevelRawValue(current, parts[0])
	if !ok {
		return dst, false, nil
	}
	if len(parts) == 1 {
		return append(dst, value), true, nil
	}
	return appendDirectRawValueDescendants(dst, value, parts[1:])
}

func appendDirectRawValueDescendants(dst []bson.RawValue, value bson.RawValue, parts []string) ([]bson.RawValue, bool, error) {
	if value.Type == bson.TypeEmbeddedDocument {
		return appendDirectRawValuesForParts(dst, bson.Raw(value.Value), parts)
	}
	if value.Type != bson.TypeArray {
		return dst, false, nil
	}
	contents, ok := rawBSONContainerContents(value)
	if !ok {
		return dst, false, errors.New("Mongo gateway invalid BSON array")
	}
	if index, ok := dottedArrayIndex(parts[0]); ok {
		cur := 0
		for len(contents) != 0 {
			elem, next, ok := bsoncore.ReadElement(contents)
			if !ok {
				return dst, false, errors.New("Mongo gateway invalid BSON array")
			}
			if cur == index {
				rawVal, err := elem.ValueErr()
				if err != nil {
					return dst, false, err
				}
				elemVal := bson.RawValue{Type: bson.Type(rawVal.Type), Value: rawVal.Data}
				if len(parts) == 1 {
					return append(dst, elemVal), true, nil
				}
				return appendDirectRawValueDescendants(dst, elemVal, parts[1:])
			}
			cur++
			contents = next
		}
		return dst, false, nil
	}
	startLen := len(dst)
	for len(contents) != 0 {
		elem, next, ok := bsoncore.ReadElement(contents)
		if !ok {
			return dst, false, errors.New("Mongo gateway invalid BSON array")
		}
		rawVal, err := elem.ValueErr()
		if err != nil {
			return dst, false, err
		}
		if bson.Type(rawVal.Type) == bson.TypeEmbeddedDocument {
			dst, _, err = appendDirectRawValuesForParts(dst, bson.Raw(rawVal.Data), parts)
			if err != nil {
				return dst, false, err
			}
		}
		contents = next
	}
	if len(dst) == startLen {
		return dst, false, nil
	}
	return dst, true, nil
}

func valueMatchesTier2Predicate(value bson.RawValue, pred findPredicate, remainingDecimal128Normalizations *int) (bool, error) {
	spec := pred.tier2
	if spec == nil {
		return false, errors.New("Mongo gateway internal missing Tier 2 predicate spec")
	}
	switch pred.op {
	case findPredicateRegex:
		return valueMatchesCompiledRegex(value, spec.regex), nil

	case findPredicateSize:
		return valueMatchesSize(value, spec.size)

	case findPredicateType:
		if value.Type >= 32 {
			return false, nil
		}
		return (spec.typeMask & (1 << uint(value.Type))) != 0, nil

	case findPredicateMod:
		return valueMatchesMod(value, spec.modDiv, spec.modRem)

	case findPredicateElemMatch:
		return valueMatchesElemMatch(value, spec.elemMatch, remainingDecimal128Normalizations)

	case findPredicateAll:
		return valueMatchesAllSpec(value, spec, remainingDecimal128Normalizations)

	default:
		return false, errors.New("Mongo gateway internal unknown Tier 2 predicate")
	}
}

func valueMatchesSize(value bson.RawValue, want int64) (bool, error) {
	if value.Type != bson.TypeArray {
		return false, nil
	}
	contents, ok := rawBSONContainerContents(value)
	if !ok {
		return false, errors.New("Mongo gateway invalid BSON array")
	}
	var count int64
	for len(contents) != 0 {
		if len(contents) < 2 {
			return false, errors.New("Mongo gateway invalid BSON array")
		}
		t := bson.Type(contents[0])
		rem := contents[1:]
		// Fast inline skip for short array index keys ("0".."99").
		var nul int
		if rem[0] == 0 {
			nul = 0
		} else if len(rem) > 1 && rem[1] == 0 {
			nul = 1
		} else if len(rem) > 2 && rem[2] == 0 {
			nul = 2
		} else {
			nul = bytes.IndexByte(rem, 0)
			if nul < 0 {
				return false, errors.New("Mongo gateway invalid BSON array")
			}
		}
		valRem := rem[nul+1:]
		vlen, ok := rawBSONValueLenFast(t, valRem)
		if !ok {
			return false, errors.New("Mongo gateway invalid BSON array")
		}
		count++
		if count > want {
			return false, nil
		}
		contents = valRem[vlen:]
	}
	return count == want, nil
}

func valueMatchesMod(value bson.RawValue, divisor, remainder int64) (bool, error) {
	switch value.Type {
	case bson.TypeInt32:
		v, ok := value.Int32OK()
		if !ok {
			return false, nil
		}
		return int64ModMatches(int64(v), divisor, remainder), nil
	case bson.TypeInt64:
		v, ok := value.Int64OK()
		if !ok {
			return false, nil
		}
		return int64ModMatches(v, divisor, remainder), nil
	case bson.TypeDouble:
		v, ok := value.DoubleOK()
		if !ok || math.IsNaN(v) || math.IsInf(v, 0) {
			return false, nil
		}
		tr := math.Trunc(v)
		const minInt64AsFloat64 = -9223372036854775808.0
		const maxInt64PlusOneAsFloat64 = 9223372036854775808.0
		if tr < minInt64AsFloat64 || tr >= maxInt64PlusOneAsFloat64 {
			return false, nil
		}
		return int64ModMatches(int64(tr), divisor, remainder), nil
	case bson.TypeDecimal128:
		v, ok := value.Decimal128OK()
		if !ok || v.IsNaN() || v.IsInf() != 0 {
			return false, nil
		}
		rat, ok := decimal128Rat(v)
		if !ok {
			return false, nil
		}
		quot := new(big.Int).Quo(rat.Num(), rat.Denom())
		if !quot.IsInt64() {
			return false, nil
		}
		return int64ModMatches(quot.Int64(), divisor, remainder), nil
	default:
		return false, nil
	}
}

func int64ModMatches(v, divisor, remainder int64) bool {
	if divisor == 1 || divisor == -1 {
		return remainder == 0
	}
	return v%divisor == remainder
}

// readRawBSONElement decodes the next BSON element from a document or array
// payload (without the 4-byte length header or trailing NUL) in a single pass
// without heap allocations.
func readRawBSONElement(rem []byte) (t bson.Type, key []byte, valData []byte, next []byte, ok bool) {
	if len(rem) < 2 {
		return 0, nil, nil, nil, false
	}
	t = bson.Type(rem[0])
	rem = rem[1:]
	var nul int
	if rem[0] == 0 {
		nul = 0
	} else if len(rem) > 1 && rem[1] == 0 {
		nul = 1
	} else {
		nul = bytes.IndexByte(rem, 0)
		if nul < 0 {
			return 0, nil, nil, nil, false
		}
	}
	key = rem[:nul]
	rem = rem[nul+1:]

	switch t {
	case bson.TypeString, bson.TypeJavaScript, bson.TypeSymbol:
		if len(rem) < 5 {
			return 0, nil, nil, nil, false
		}
		n := int(int32(binary.LittleEndian.Uint32(rem[:4])))
		if n < 1 || 4+n > len(rem) || rem[4+n-1] != 0 {
			return 0, nil, nil, nil, false
		}
		return t, key, rem[:4+n], rem[4+n:], true
	case bson.TypeEmbeddedDocument, bson.TypeArray:
		if len(rem) < 5 {
			return 0, nil, nil, nil, false
		}
		n := int(int32(binary.LittleEndian.Uint32(rem[:4])))
		if n < 5 || n > len(rem) || rem[n-1] != 0 {
			return 0, nil, nil, nil, false
		}
		return t, key, rem[:n], rem[n:], true
	case bson.TypeInt32:
		if len(rem) < 4 {
			return 0, nil, nil, nil, false
		}
		return t, key, rem[:4], rem[4:], true
	case bson.TypeInt64, bson.TypeDouble, bson.TypeDateTime, bson.TypeTimestamp:
		if len(rem) < 8 {
			return 0, nil, nil, nil, false
		}
		return t, key, rem[:8], rem[8:], true
	case bson.TypeBoolean:
		if len(rem) < 1 {
			return 0, nil, nil, nil, false
		}
		return t, key, rem[:1], rem[1:], true
	case bson.TypeNull, bson.TypeUndefined, bson.TypeMinKey, bson.TypeMaxKey:
		return t, key, nil, rem, true
	case bson.TypeObjectID:
		if len(rem) < 12 {
			return 0, nil, nil, nil, false
		}
		return t, key, rem[:12], rem[12:], true
	case bson.TypeDecimal128:
		if len(rem) < 16 {
			return 0, nil, nil, nil, false
		}
		return t, key, rem[:16], rem[16:], true
	default:
		val, tail, valid := bsoncore.ReadValue(rem, bsoncore.Type(t))
		if !valid {
			return 0, nil, nil, nil, false
		}
		return t, key, val.Data, tail, true
	}
}

// matchScalarPredicateFast evaluates common scalar equality/range predicates
// directly on raw BSON bytes without convertToCoreValue/NaN/rank dispatch.
// Returns handled=false for complex types (Double/Decimal128/etc.) or ops so
// the caller falls back to valueMatchesPredicateWithBudget.
func matchScalarPredicateFast(item bson.RawValue, pred *findPredicate) (matched bool, handled bool) {
	switch pred.op {
	case findPredicateEq, findPredicateNE, findPredicateGT, findPredicateGTE, findPredicateLT, findPredicateLTE:
	default:
		return false, false
	}
	if len(pred.values) != 1 {
		return false, false
	}
	target := pred.values[0]
	switch target.Type {
	case bson.TypeString:
		if item.Type != bson.TypeString {
			return pred.op == findPredicateNE, true
		}
		if len(item.Value) < 5 || len(target.Value) < 5 {
			return false, false
		}
		a := item.Value[4 : len(item.Value)-1]
		b := target.Value[4 : len(target.Value)-1]
		switch pred.op {
		case findPredicateEq:
			return bytes.Equal(a, b), true
		case findPredicateNE:
			return !bytes.Equal(a, b), true
		case findPredicateGT:
			return bytes.Compare(a, b) > 0, true
		case findPredicateGTE:
			return bytes.Compare(a, b) >= 0, true
		case findPredicateLT:
			return bytes.Compare(a, b) < 0, true
		default:
			return bytes.Compare(a, b) <= 0, true
		}
	case bson.TypeInt32, bson.TypeInt64:
		var rhs int64
		if target.Type == bson.TypeInt32 {
			if len(target.Value) < 4 {
				return false, false
			}
			rhs = int64(int32(binary.LittleEndian.Uint32(target.Value[:4])))
		} else {
			if len(target.Value) < 8 {
				return false, false
			}
			rhs = int64(binary.LittleEndian.Uint64(target.Value[:8]))
		}
		var lhs int64
		switch item.Type {
		case bson.TypeInt32:
			if len(item.Value) < 4 {
				return false, false
			}
			lhs = int64(int32(binary.LittleEndian.Uint32(item.Value[:4])))
		case bson.TypeInt64:
			if len(item.Value) < 8 {
				return false, false
			}
			lhs = int64(binary.LittleEndian.Uint64(item.Value[:8]))
		case bson.TypeDouble, bson.TypeDecimal128:
			return false, false
		default:
			return pred.op == findPredicateNE, true
		}
		switch pred.op {
		case findPredicateEq:
			return lhs == rhs, true
		case findPredicateNE:
			return lhs != rhs, true
		case findPredicateGT:
			return lhs > rhs, true
		case findPredicateGTE:
			return lhs >= rhs, true
		case findPredicateLT:
			return lhs < rhs, true
		default:
			return lhs <= rhs, true
		}
	case bson.TypeBoolean:
		if item.Type != bson.TypeBoolean {
			return pred.op == findPredicateNE, true
		}
		if len(item.Value) < 1 || len(target.Value) < 1 {
			return false, false
		}
		lhs := item.Value[0] != 0
		rhs := target.Value[0] != 0
		switch pred.op {
		case findPredicateEq:
			return lhs == rhs, true
		case findPredicateNE:
			return lhs != rhs, true
		case findPredicateGT:
			return lhs && !rhs, true
		case findPredicateGTE:
			return lhs || !rhs, true
		case findPredicateLT:
			return !lhs && rhs, true
		default:
			return !lhs || rhs, true
		}
	default:
		return false, false
	}
}

func matchElemMatchDocSinglePass(doc []byte, spec *findElemMatchSpec, remainingDecimal128Normalizations *int) (bool, error) {
	if len(doc) < 5 {
		return documentMatchesPlanWithBudget(wire.Document(doc), spec.docPlan, remainingDecimal128Normalizations)
	}
	size := int(int32(binary.LittleEndian.Uint32(doc[:4])))
	if size < 5 || size > len(doc) || doc[size-1] != 0 {
		return documentMatchesPlanWithBudget(wire.Document(doc), spec.docPlan, remainingDecimal128Normalizations)
	}

	preds := spec.docPlan.predicates
	allMask := spec.docAllPredMask
	var seen uint64
	rem := doc[4 : size-1]

	for len(rem) > 0 {
		t, keyBytes, valData, next, ok := readRawBSONElement(rem)
		if !ok {
			return documentMatchesPlanWithBudget(wire.Document(doc), spec.docPlan, remainingDecimal128Normalizations)
		}
		rem = next

		var matchBits uint64
		for u := allMask &^ seen; u != 0; {
			i := bits.TrailingZeros64(u)
			u &= u - 1
			field := preds[i].field
			if len(keyBytes) == len(field) && string(keyBytes) == field {
				matchBits |= uint64(1) << uint(i)
			}
		}
		if matchBits == 0 {
			continue
		}

		seen |= matchBits
		val := bson.RawValue{Type: t, Value: valData}
		for m := matchBits; m != 0; {
			i := bits.TrailingZeros64(m)
			m &= m - 1
			pred := &preds[i]
			if t == bson.TypeArray && predicateRejectsArrayTraversal(*pred) {
				return false, fmt.Errorf("Mongo gateway %s predicate does not support array path %q", findPredicateName(*pred), pred.field)
			}
			var matched bool
			var err error
			if t != bson.TypeArray {
				if fastMatch, handled := matchScalarPredicateFast(val, pred); handled {
					matched = fastMatch
				} else {
					matched, err = valueMatchesPredicateWithBudget(val, *pred, remainingDecimal128Normalizations)
				}
			} else {
				matched, err = topLevelValueMatchesPredicateWithBudget(val, *pred, remainingDecimal128Normalizations)
			}
			if err != nil {
				return false, err
			}
			if matched == pred.negate {
				return false, nil
			}
		}
		if seen == allMask {
			break
		}
	}

	for u := allMask &^ seen; u != 0; {
		i := bits.TrailingZeros64(u)
		u &= u - 1
		pred := preds[i]
		if missingValueMatchesPredicate(pred) == pred.negate {
			return false, nil
		}
	}

	if len(spec.docPlan.orBranches) != 0 {
		orMatched := false
		for _, branch := range spec.docPlan.orBranches {
			branchMatch, err := documentMatchesPredicatesWithBudget(wire.Document(doc), branch, remainingDecimal128Normalizations)
			if err != nil {
				return false, err
			}
			if branchMatch {
				orMatched = true
				break
			}
		}
		if !orMatched {
			return false, nil
		}
	}
	for _, branch := range spec.docPlan.norBranches {
		branchMatch, err := documentMatchesPredicatesWithBudget(wire.Document(doc), branch, remainingDecimal128Normalizations)
		if err != nil {
			return false, err
		}
		if branchMatch {
			return false, nil
		}
	}
	return true, nil
}

func valueMatchesElemMatch(value bson.RawValue, spec *findElemMatchSpec, remainingDecimal128Normalizations *int) (bool, error) {
	if spec == nil || value.Type != bson.TypeArray {
		return false, nil
	}
	contents, ok := rawBSONContainerContents(value)
	if !ok {
		return false, errors.New("Mongo gateway invalid BSON array")
	}
	if spec.strRangeFast {
		for len(contents) != 0 {
			t := bson.Type(contents[0])
			rem := contents[1:]
			nul := -1
			for i := 0; i < len(rem) && i < 8; i++ {
				if rem[i] == 0 {
					nul = i
					break
				}
			}
			if nul < 0 {
				nul = bytes.IndexByte(rem, 0)
				if nul < 0 {
					return false, errors.New("Mongo gateway invalid BSON array")
				}
			}
			rem = rem[nul+1:]
			vlen, ok := rawBSONValueLenFast(t, rem)
			if !ok {
				return false, errors.New("Mongo gateway invalid BSON array")
			}
			if !spec.strRangeEmpty && t == bson.TypeString {
				s := rem[4 : vlen-1]
				okLo := !spec.strRangeHasLo
				if !okLo {
					cmp := bytes.Compare(s, spec.strRangeLo)
					okLo = cmp > 0 || (cmp == 0 && spec.strRangeLoInc)
				}
				if okLo {
					okHi := !spec.strRangeHasHi
					if !okHi {
						cmp := bytes.Compare(s, spec.strRangeHi)
						okHi = cmp < 0 || (cmp == 0 && spec.strRangeHiInc)
					}
					if okHi {
						return true, nil
					}
				}
			}
			contents = rem[vlen:]
		}
		return false, nil
	}
	for len(contents) != 0 {
		t, _, valData, next, ok := readRawBSONElement(contents)
		if !ok {
			return false, errors.New("Mongo gateway invalid BSON array")
		}
		if spec.isScalar {
			item := bson.RawValue{Type: t, Value: valData}
			matched, err := scalarValueMatchesElemPredicates(item, spec.scalarPreds, remainingDecimal128Normalizations)
			if err != nil {
				return false, err
			}
			if matched {
				return true, nil
			}
		} else if t == bson.TypeEmbeddedDocument {
			var matched bool
			var err error
			if spec.docSinglePass {
				matched, err = matchElemMatchDocSinglePass(valData, spec, remainingDecimal128Normalizations)
			} else {
				matched, err = documentMatchesPlanWithBudget(wire.Document(valData), spec.docPlan, remainingDecimal128Normalizations)
			}
			if err != nil {
				return false, err
			}
			if matched {
				return true, nil
			}
		}
		contents = next
	}
	return false, nil
}

func scalarValueMatchesElemPredicates(item bson.RawValue, preds []findPredicate, remainingDecimal128Normalizations *int) (bool, error) {
	for i := range preds {
		pred := &preds[i]
		var matched bool
		var err error
		if pred.op == findPredicateType && item.Type == bson.TypeArray {
			matched, err = arrayOrElementMatchesType(item, pred.tier2.typeMask)
		} else if fastMatch, handled := matchScalarPredicateFast(item, pred); handled {
			matched = fastMatch
		} else {
			matched, err = valueMatchesPredicateWithBudget(item, *pred, remainingDecimal128Normalizations)
		}
		if err != nil {
			return false, err
		}
		if matched == pred.negate {
			return false, nil
		}
	}
	return true, nil
}

func arrayOrElementMatchesType(arrayVal bson.RawValue, mask uint32) (bool, error) {
	if (mask & (1 << uint(bson.TypeArray))) != 0 {
		return true, nil
	}
	contents, ok := rawBSONContainerContents(arrayVal)
	if !ok {
		return false, errors.New("Mongo gateway invalid BSON array")
	}
	for len(contents) != 0 {
		elem, next, ok := bsoncore.ReadElement(contents)
		if !ok {
			return false, errors.New("Mongo gateway invalid BSON array")
		}
		rawVal, err := elem.ValueErr()
		if err != nil {
			return false, err
		}
		if rawVal.Type < 32 && (mask&(1<<uint(rawVal.Type))) != 0 {
			return true, nil
		}
		contents = next
	}
	return false, nil
}

func valueMatchesAllSpec(value bson.RawValue, spec *findTier2Spec, remainingDecimal128Normalizations *int) (bool, error) {
	if spec == nil {
		return false, errors.New("Mongo gateway internal missing Tier 2 predicate spec")
	}
	if spec.allPureStrings && value.Type == bson.TypeArray {
		return valueMatchesAllPureStringsArray(value, spec.allItems)
	}
	return valueMatchesAll(value, spec.allItems, remainingDecimal128Normalizations)
}

func valueMatchesAllPureStringsArray(value bson.RawValue, items []findAllItem) (bool, error) {
	contents, ok := rawBSONContainerContents(value)
	if !ok {
		return false, errors.New("Mongo gateway invalid BSON array")
	}
	nItems := len(items)
	var wantMask uint64
	if nItems == 64 {
		wantMask = ^uint64(0)
	} else {
		wantMask = (uint64(1) << uint(nItems)) - 1
	}
	var matchedMask uint64
	for len(contents) != 0 {
		if len(contents) < 2 {
			return false, errors.New("Mongo gateway invalid BSON array")
		}
		t := bson.Type(contents[0])
		rem := contents[1:]
		var nul int
		if rem[0] == 0 {
			nul = 0
		} else if len(rem) > 1 && rem[1] == 0 {
			nul = 1
		} else if len(rem) > 2 && rem[2] == 0 {
			nul = 2
		} else {
			nul = bytes.IndexByte(rem, 0)
			if nul < 0 {
				return false, errors.New("Mongo gateway invalid BSON array")
			}
		}
		valRem := rem[nul+1:]
		vlen, ok := rawBSONValueLenFast(t, valRem)
		if !ok {
			return false, errors.New("Mongo gateway invalid BSON array")
		}
		if t == bson.TypeString {
			elemBytes := valRem[:vlen]
			for j := range items {
				bit := uint64(1) << uint(j)
				if matchedMask&bit != 0 {
					continue
				}
				if bytes.Equal(elemBytes, items[j].value.Value) {
					matchedMask |= bit
					if matchedMask == wantMask {
						return true, nil
					}
				}
			}
		}
		contents = valRem[vlen:]
	}
	return matchedMask == wantMask, nil
}

func valueMatchesAll(value bson.RawValue, items []findAllItem, remainingDecimal128Normalizations *int) (bool, error) {
	var one [1]bson.RawValue
	one[0] = value
	return valuesMatchAll(one[:], items, remainingDecimal128Normalizations)
}

// valuesMatchAll evaluates MongoDB $all as an AND of independent requirements
// across all values resolved along a path (including dotted paths that traverse
// arrays of documents), while keeping each resolved value's own array boundary
// intact so nested arrays are not doubly flattened.
func valuesMatchAll(values []bson.RawValue, items []findAllItem, remainingDecimal128Normalizations *int) (bool, error) {
	if len(items) == 0 || len(values) == 0 {
		return false, nil
	}
	for _, req := range items {
		matched := false
		for _, value := range values {
			ok, err := valueMatchesAllItem(value, req, remainingDecimal128Normalizations)
			if err != nil {
				return false, err
			}
			if ok {
				matched = true
				break
			}
		}
		if !matched {
			return false, nil
		}
	}
	return true, nil
}

func valueMatchesAllItem(value bson.RawValue, req findAllItem, remainingDecimal128Normalizations *int) (bool, error) {
	if value.Type != bson.TypeArray {
		switch req.kind {
		case findAllItemElemMatch:
			return false, nil
		case findAllItemRegex:
			return valueMatchesCompiledRegex(value, req.regex), nil
		case findAllItemValue:
			return rawValuesEqualModeBudget(value, req.value, false, remainingDecimal128Normalizations)
		default:
			return false, nil
		}
	}

	switch req.kind {
	case findAllItemElemMatch:
		return valueMatchesElemMatch(value, req.elemMatch, remainingDecimal128Normalizations)
	case findAllItemRegex:
		contents, ok := rawBSONContainerContents(value)
		if !ok {
			return false, errors.New("Mongo gateway invalid BSON array")
		}
		for len(contents) != 0 {
			elem, next, ok := bsoncore.ReadElement(contents)
			if !ok {
				return false, errors.New("Mongo gateway invalid BSON array")
			}
			rawVal, err := elem.ValueErr()
			if err != nil {
				return false, err
			}
			elemVal := bson.RawValue{Type: bson.Type(rawVal.Type), Value: rawVal.Data}
			if valueMatchesCompiledRegex(elemVal, req.regex) {
				return true, nil
			}
			contents = next
		}
		return false, nil
	case findAllItemValue:
		eqSelf, err := rawValuesEqualModeBudget(value, req.value, false, remainingDecimal128Normalizations)
		if err != nil || eqSelf {
			return eqSelf, err
		}
		contents, ok := rawBSONContainerContents(value)
		if !ok {
			return false, errors.New("Mongo gateway invalid BSON array")
		}
		for len(contents) != 0 {
			elem, next, ok := bsoncore.ReadElement(contents)
			if !ok {
				return false, errors.New("Mongo gateway invalid BSON array")
			}
			rawVal, err := elem.ValueErr()
			if err != nil {
				return false, err
			}
			elemVal := bson.RawValue{Type: bson.Type(rawVal.Type), Value: rawVal.Data}
			eq, err := rawValuesEqualModeBudget(elemVal, req.value, false, remainingDecimal128Normalizations)
			if err != nil || eq {
				return eq, err
			}
			contents = next
		}
		return false, nil
	default:
		return false, nil
	}
}

func valueMatchesCompiledRegex(value bson.RawValue, entry *compiledRegexEntry) bool {
	if entry == nil {
		return false
	}
	switch value.Type {
	case bson.TypeString:
		rawStr, ok := rawValueStringBytes(value)
		if !ok {
			return false
		}
		if entry.pureLiteralPrefix {
			return bytes.HasPrefix(rawStr, entry.prefixLowerBytes)
		}
		return entry.re != nil && entry.re.Match(rawStr)
	case bson.TypeRegex:
		pattern, options, ok := value.RegexOK()
		if !ok || pattern != entry.pattern {
			return false
		}
		storedFlags, err := parseRegexOptions(options)
		if err != nil {
			return false
		}
		return storedFlags == entry.flags
	default:
		return false
	}
}
