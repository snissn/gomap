package collections

import (
	"bytes"
	"container/list"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/bits"
	"regexp"
	"regexp/syntax"
	"strings"
	"sync"

	"github.com/buger/jsonparser"
	"github.com/snissn/gomap/TreeDB/internal/jsonsimd"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

const (
	documentFilterMaxDepth           = 16
	documentFilterMaxPredicates      = 1024
	documentFilterMaxValues          = 4096
	documentFilterMaxLogicalBranches = 256
	documentFilterMaxRegexPatternLen = 4096
	documentFilterRegexCacheCapacity = 512
)

// IsEmpty reports whether the filter has no predicates and no logical combinators.
func (f DocumentFilter) IsEmpty() bool {
	return len(f.Predicates) == 0 && len(f.Or) == 0 && len(f.Nor) == 0 && f.Not == nil
}

func (f DocumentFilter) hasLogicalCombinators() bool {
	return len(f.Or) > 0 || len(f.Nor) > 0 || f.Not != nil
}

// Validate checks filter structure, operator operands, regex compilation, and
// safety limits before any collection scan or mutation executes.
func (f DocumentFilter) Validate() error {
	_, err := compileDocumentFilter(f)
	return err
}

// filterTypeMask is a compact bitmask of canonical BSON/JSON types for $type.
type filterTypeMask uint32

const (
	filterTypeDouble filterTypeMask = 1 << iota
	filterTypeString
	filterTypeObject
	filterTypeArray
	filterTypeBinData
	filterTypeObjectID
	filterTypeBool
	filterTypeDate
	filterTypeNull
	filterTypeRegex
	filterTypeInt
	filterTypeTimestamp
	filterTypeLong
	filterTypeDecimal

	filterTypeNumber = filterTypeDouble | filterTypeInt | filterTypeLong | filterTypeDecimal
)

func parseFilterTypeValue(v FieldValue) (filterTypeMask, error) {
	switch v.Kind {
	case FieldValueString:
		switch v.Str {
		case "double":
			return filterTypeDouble, nil
		case "string":
			return filterTypeString, nil
		case "object":
			return filterTypeObject, nil
		case "array":
			return filterTypeArray, nil
		case "binData":
			return filterTypeBinData, nil
		case "objectId":
			return filterTypeObjectID, nil
		case "bool":
			return filterTypeBool, nil
		case "date":
			return filterTypeDate, nil
		case "null":
			return filterTypeNull, nil
		case "regex":
			return filterTypeRegex, nil
		case "int":
			return filterTypeInt, nil
		case "timestamp":
			return filterTypeTimestamp, nil
		case "long":
			return filterTypeLong, nil
		case "decimal":
			return filterTypeDecimal, nil
		case "number":
			return filterTypeNumber, nil
		default:
			return 0, fmt.Errorf("collections: unsupported $type name %q", v.Str)
		}
	case FieldValueInt32, FieldValueInt64:
		switch v.Int64 {
		case 1:
			return filterTypeDouble, nil
		case 2:
			return filterTypeString, nil
		case 3:
			return filterTypeObject, nil
		case 4:
			return filterTypeArray, nil
		case 5:
			return filterTypeBinData, nil
		case 7:
			return filterTypeObjectID, nil
		case 8:
			return filterTypeBool, nil
		case 9:
			return filterTypeDate, nil
		case 10:
			return filterTypeNull, nil
		case 11:
			return filterTypeRegex, nil
		case 16:
			return filterTypeInt, nil
		case 17:
			return filterTypeTimestamp, nil
		case 18:
			return filterTypeLong, nil
		case 19:
			return filterTypeDecimal, nil
		default:
			return 0, fmt.Errorf("collections: unsupported $type code %d", v.Int64)
		}
	default:
		return 0, fmt.Errorf("collections: $type operand must be a type name or integer code, got kind %d", v.Kind)
	}
}

func bsonTypeToFilterTypeMask(t bsoncore.Type) filterTypeMask {
	switch t {
	case bsoncore.TypeDouble:
		return filterTypeDouble
	case bsoncore.TypeString:
		return filterTypeString
	case bsoncore.TypeEmbeddedDocument:
		return filterTypeObject
	case bsoncore.TypeArray:
		return filterTypeArray
	case bsoncore.TypeBinary:
		return filterTypeBinData
	case bsoncore.TypeObjectID:
		return filterTypeObjectID
	case bsoncore.TypeBoolean:
		return filterTypeBool
	case bsoncore.TypeDateTime:
		return filterTypeDate
	case bsoncore.TypeNull:
		return filterTypeNull
	case bsoncore.TypeRegex:
		return filterTypeRegex
	case bsoncore.TypeInt32:
		return filterTypeInt
	case bsoncore.TypeTimestamp:
		return filterTypeTimestamp
	case bsoncore.TypeInt64:
		return filterTypeLong
	case bsoncore.TypeDecimal128:
		return filterTypeDecimal
	default:
		return 0
	}
}

func jsonValueToFilterTypeMask(raw []byte, dt jsonparser.ValueType) filterTypeMask {
	switch dt {
	case jsonparser.String:
		return filterTypeString
	case jsonparser.Object:
		return filterTypeObject
	case jsonparser.Array:
		return filterTypeArray
	case jsonparser.Boolean:
		return filterTypeBool
	case jsonparser.Null:
		return filterTypeNull
	case jsonparser.Number:
		if bytes.IndexAny(raw, ".eE") >= 0 {
			return filterTypeDouble
		}
		if iv, ok := parseInt64Bytes(raw); ok {
			if iv >= math.MinInt32 && iv <= math.MaxInt32 {
				return filterTypeInt
			}
			return filterTypeLong
		}
		return filterTypeDouble
	default:
		return 0
	}
}

type regexCacheKey struct {
	pattern string
	options string
}

type regexCacheEntry struct {
	key regexCacheKey
	re  *regexp.Regexp
}

type filterRegexLRUCache struct {
	mu       sync.Mutex
	capacity int
	items    map[regexCacheKey]*list.Element
	order    *list.List
}

var globalFilterRegexCache = &filterRegexLRUCache{
	capacity: documentFilterRegexCacheCapacity,
	items:    make(map[regexCacheKey]*list.Element, 64),
	order:    list.New(),
}

func normalizeFilterRegexOptions(options string) (string, error) {
	if options == "" {
		return "", nil
	}
	var hasI, hasM, hasS bool
	for i := 0; i < len(options); i++ {
		switch options[i] {
		case 'i':
			hasI = true
		case 'm':
			hasM = true
		case 's':
			hasS = true
		default:
			return "", fmt.Errorf("collections: unsupported $regex option %q (supported: i, m, s)", options[i])
		}
	}
	var buf [3]byte
	n := 0
	if hasI {
		buf[n] = 'i'
		n++
	}
	if hasM {
		buf[n] = 'm'
		n++
	}
	if hasS {
		buf[n] = 's'
		n++
	}
	return string(buf[:n]), nil
}

func compileFilterRegex(pattern, options string) (*regexp.Regexp, error) {
	if len(pattern) > documentFilterMaxRegexPatternLen {
		return nil, fmt.Errorf("collections: $regex pattern length %d exceeds max %d", len(pattern), documentFilterMaxRegexPatternLen)
	}
	normOpts, err := normalizeFilterRegexOptions(options)
	if err != nil {
		return nil, err
	}
	key := regexCacheKey{pattern: pattern, options: normOpts}
	if re := globalFilterRegexCache.get(key); re != nil {
		return re, nil
	}
	expr := pattern
	if normOpts != "" {
		expr = "(?" + normOpts + ")" + pattern
	}
	re, err := regexp.Compile(expr)
	if err != nil {
		return nil, fmt.Errorf("collections: invalid $regex pattern %q: %w", pattern, err)
	}
	globalFilterRegexCache.put(key, re)
	return re, nil
}

func (c *filterRegexLRUCache) get(key regexCacheKey) *regexp.Regexp {
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.items[key]; ok {
		c.order.MoveToFront(el)
		return el.Value.(*regexCacheEntry).re
	}
	return nil
}

func (c *filterRegexLRUCache) put(key regexCacheKey, re *regexp.Regexp) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.items[key]; ok {
		c.order.MoveToFront(el)
		el.Value.(*regexCacheEntry).re = re
		return
	}
	el := c.order.PushFront(&regexCacheEntry{key: key, re: re})
	c.items[key] = el
	for len(c.items) > c.capacity {
		back := c.order.Back()
		if back == nil {
			break
		}
		entry := back.Value.(*regexCacheEntry)
		delete(c.items, entry.key)
		c.order.Remove(back)
	}
}

// extractPureLiteralAnchoredRegexPrefix recognizes case-sensitive single-line
// anchored literal prefixes (^<ascii-literal>) containing zero regex
// metacharacters, where bytes.HasPrefix is 100% equivalent to RE2.
func extractPureLiteralAnchoredRegexPrefix(pattern, options string) (string, bool) {
	if len(pattern) < 2 || len(pattern) > documentFilterMaxRegexPatternLen || pattern[0] != '^' {
		return "", false
	}
	if options != "" {
		normOpts, err := normalizeFilterRegexOptions(options)
		if err != nil || strings.ContainsAny(normOpts, "im") {
			return "", false
		}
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

// extractAnchoredRegexPrefix extracts a sound [lower, upper) byte-prefix range
// for case-sensitive anchored $regex predicates (e.g. "^foo.*", "^foo[0-9]+", "^foo?").
func extractAnchoredRegexPrefix(pattern, options string) (lower string, upper string, hasUpper bool, ok bool) {
	if strings.ContainsAny(options, "im") {
		return "", "", false, false
	}
	if prefix, litOK := extractPureLiteralAnchoredRegexPrefix(pattern, options); litOK {
		upper, hasUpper = nextPrefixString(prefix)
		return prefix, upper, hasUpper, true
	}
	if _, err := compileFilterRegex(pattern, options); err != nil {
		return "", "", false, false
	}
	re, err := syntax.Parse(pattern, syntax.Perl)
	if err != nil {
		return "", "", false, false
	}
	re = re.Simplify()
	prefix := extractAnchoredSyntaxPrefix(re)
	if prefix == "" {
		return "", "", false, false
	}
	upper, hasUpper = nextPrefixString(prefix)
	return prefix, upper, hasUpper, true
}

func extractAnchoredSyntaxPrefix(re *syntax.Regexp) string {
	var b strings.Builder
	seenBegin := false
	var walk func(n *syntax.Regexp) bool
	walk = func(n *syntax.Regexp) bool {
		if n == nil {
			return false
		}
		switch n.Op {
		case syntax.OpConcat:
			for _, sub := range n.Sub {
				if !walk(sub) {
					return false
				}
			}
			return true
		case syntax.OpCapture:
			if len(n.Sub) != 1 {
				return false
			}
			return walk(n.Sub[0])
		case syntax.OpBeginText:
			seenBegin = true
			return true
		case syntax.OpEmptyMatch:
			return true
		case syntax.OpLiteral:
			if !seenBegin || n.Flags&syntax.FoldCase != 0 {
				return false
			}
			for _, r := range n.Rune {
				b.WriteRune(r)
			}
			return true
		default:
			return false
		}
	}
	walk(re)
	if !seenBegin {
		return ""
	}
	return b.String()
}

func nextPrefixString(prefix string) (string, bool) {
	b := []byte(prefix)
	for i := len(b) - 1; i >= 0; i-- {
		if b[i] < 0xff {
			b[i]++
			return string(b[:i+1]), true
		}
	}
	return "", false
}

type compiledFieldPredicate struct {
	field                 string
	inlineSegs            [4]string
	inlineSegLen          uint8
	segs                  []string
	op                    FilterOp
	value                 FieldValue
	values                []FieldValue
	existsVal             bool
	sizeVal               int
	typeMask              filterTypeMask
	re                    *regexp.Regexp
	regexLiteralPrefix    []byte
	hasRegexLiteralPrefix bool
	elemMatch             *compiledDocumentFilter
	allPureStrings        bool
	elemStrRangeFast      bool
	elemStrRangeEmpty     bool
	elemStrRangeHasLo     bool
	elemStrRangeLoInc     bool
	elemStrRangeLo        string
	elemStrRangeHasHi     bool
	elemStrRangeHiInc     bool
	elemStrRangeHi        string
	modDivisor            int64
	modRemainder          int64
}

func compiledFieldValuesArePureStrings(vals []FieldValue) bool {
	if len(vals) == 0 || len(vals) > 64 {
		return false
	}
	for i := range vals {
		if vals[i].Kind != FieldValueString {
			return false
		}
	}
	return true
}

func initCompiledElemMatchStringRange(dst *compiledFieldPredicate, sub *compiledDocumentFilter) {
	if sub == nil || sub.requiresDocument || len(sub.or) > 0 || len(sub.nor) > 0 || sub.not != nil || len(sub.predicates) == 0 {
		return
	}
	var hasLo, loInc, hasHi, hiInc bool
	var lo, hi string
	for i := range sub.predicates {
		p := &sub.predicates[i]
		if p.field != "" || p.value.Kind != FieldValueString {
			return
		}
		s := p.value.Str
		switch p.op {
		case FilterOpGte:
			if !hasLo || s > lo {
				lo, hasLo, loInc = s, true, true
			}
		case FilterOpGt:
			if !hasLo || s > lo || (s == lo && loInc) {
				lo, hasLo, loInc = s, true, false
			}
		case FilterOpLte:
			if !hasHi || s < hi {
				hi, hasHi, hiInc = s, true, true
			}
		case FilterOpLt:
			if !hasHi || s < hi || (s == hi && hiInc) {
				hi, hasHi, hiInc = s, true, false
			}
		default:
			return
		}
	}
	if !hasLo && !hasHi {
		return
	}
	dst.elemStrRangeFast = true
	dst.elemStrRangeHasLo, dst.elemStrRangeLoInc, dst.elemStrRangeLo = hasLo, loInc, lo
	dst.elemStrRangeHasHi, dst.elemStrRangeHiInc, dst.elemStrRangeHi = hasHi, hiInc, hi
	if hasLo && hasHi {
		if lo > hi || (lo == hi && (!loInc || !hiInc)) {
			dst.elemStrRangeEmpty = true
		}
	}
}

func compiledPredicateEvalCost(op FilterOp) uint8 {
	switch op {
	case FilterOpAll, FilterOpElemMatch:
		return 2
	case FilterOpSize, FilterOpRegex:
		return 1
	default:
		return 0
	}
}

// reorderCompiledTopLevelPredicates groups single-segment predicates by field
// and orders cheap scalar groups (e.g. $mod, $eq, ranges) before expensive
// array/regex groups ($size, $all, $elemMatch, $regex), keeping intra-field
// predicates contiguous and ordered by op cost.
func reorderCompiledTopLevelPredicates(preds []compiledFieldPredicate) {
	n := len(preds)
	if n <= 1 || n > 16 {
		return
	}
	for i := range preds {
		if !preds[i].isSingleSegment() {
			return
		}
	}
	type fieldGroup struct {
		field   string
		maxCost uint8
	}
	var groups [16]fieldGroup
	nGroups := 0
	for i := range preds {
		f := preds[i].field
		c := compiledPredicateEvalCost(preds[i].op)
		found := -1
		for g := 0; g < nGroups; g++ {
			if groups[g].field == f {
				found = g
				break
			}
		}
		if found >= 0 {
			if c > groups[found].maxCost {
				groups[found].maxCost = c
			}
		} else {
			groups[nGroups] = fieldGroup{field: f, maxCost: c}
			nGroups++
		}
	}
	alreadyOrdered := true
	for g := 1; g < nGroups; g++ {
		if groups[g].maxCost < groups[g-1].maxCost {
			alreadyOrdered = false
			break
		}
	}
	if alreadyOrdered {
		for i := 1; i < n; i++ {
			if preds[i].field == preds[i-1].field {
				if compiledPredicateEvalCost(preds[i].op) < compiledPredicateEvalCost(preds[i-1].op) {
					alreadyOrdered = false
					break
				}
			} else {
				for j := 0; j < i-1; j++ {
					if preds[j].field == preds[i].field {
						alreadyOrdered = false
						break
					}
				}
				if !alreadyOrdered {
					break
				}
			}
		}
	}
	if alreadyOrdered {
		return
	}
	for g := 1; g < nGroups; g++ {
		cur := groups[g]
		j := g - 1
		for j >= 0 && groups[j].maxCost > cur.maxCost {
			groups[j+1] = groups[j]
			j--
		}
		groups[j+1] = cur
	}
	var tmp [16]compiledFieldPredicate
	out := tmp[:0]
	for g := 0; g < nGroups; g++ {
		f := groups[g].field
		start := len(out)
		for i := range preds {
			if preds[i].field == f {
				out = append(out, preds[i])
			}
		}
		for i := start + 1; i < len(out); i++ {
			cur := out[i]
			curCost := compiledPredicateEvalCost(cur.op)
			j := i - 1
			for j >= start && compiledPredicateEvalCost(out[j].op) > curCost {
				out[j+1] = out[j]
				j--
			}
			out[j+1] = cur
		}
	}
	copy(preds, out)
}

func (p *compiledFieldPredicate) pathSegments() []string {
	if p.segs != nil {
		return p.segs
	}
	if p.inlineSegLen == 0 {
		return nil
	}
	return p.inlineSegs[:p.inlineSegLen]
}

func (p *compiledFieldPredicate) firstSegment() string {
	if p.segs != nil {
		return p.segs[0]
	}
	return p.inlineSegs[0]
}

func (p *compiledFieldPredicate) isSingleSegment() bool {
	return p.segs == nil && p.inlineSegLen == 1
}

type compiledDocumentFilter struct {
	predicates       []compiledFieldPredicate
	or               []*compiledDocumentFilter
	nor              []*compiledDocumentFilter
	not              *compiledDocumentFilter
	requiresDocument bool
	jsonSinglePass   bool
	jsonAllPredMask  uint64
	jsonScalarFast   bool
}

func compileDocumentFilter(f DocumentFilter) (*compiledDocumentFilter, error) {
	return compileDocumentFilterDepth(f, 0, false)
}

func compileDocumentFilterDepth(f DocumentFilter, depth int, allowEmptyField bool) (*compiledDocumentFilter, error) {
	if depth > documentFilterMaxDepth {
		return nil, fmt.Errorf("collections: document filter exceeds max nesting depth %d", documentFilterMaxDepth)
	}
	if len(f.Predicates) > documentFilterMaxPredicates {
		return nil, fmt.Errorf("collections: document filter exceeds max %d predicates", documentFilterMaxPredicates)
	}
	if len(f.Or) > documentFilterMaxLogicalBranches {
		return nil, fmt.Errorf("collections: document filter $or exceeds max %d branches", documentFilterMaxLogicalBranches)
	}
	if len(f.Nor) > documentFilterMaxLogicalBranches {
		return nil, fmt.Errorf("collections: document filter $nor exceeds max %d branches", documentFilterMaxLogicalBranches)
	}

	cf := &compiledDocumentFilter{}
	if len(f.Predicates) > 0 {
		cf.predicates = make([]compiledFieldPredicate, len(f.Predicates))
		for i := range f.Predicates {
			src := &f.Predicates[i]
			if src.Field == "" {
				if !allowEmptyField {
					return nil, fmt.Errorf("collections: filter predicate[%d] field cannot be empty", i)
				}
			} else {
				if err := validateMutationPath(src.Field); err != nil {
					return nil, fmt.Errorf("collections: invalid filter field %q: %w", src.Field, err)
				}
			}
			dst := &cf.predicates[i]
			dst.field = src.Field
			if src.Field != "" {
				cf.requiresDocument = true
				n := 0
				rem := src.Field
				for {
					dot := strings.IndexByte(rem, '.')
					if dot < 0 {
						if n < len(dst.inlineSegs) {
							dst.inlineSegs[n] = rem
							n++
						} else {
							dst.segs = strings.Split(src.Field, ".")
						}
						break
					}
					if n < len(dst.inlineSegs) {
						dst.inlineSegs[n] = rem[:dot]
						n++
						rem = rem[dot+1:]
					} else {
						dst.segs = strings.Split(src.Field, ".")
						break
					}
				}
				if dst.segs == nil {
					dst.inlineSegLen = uint8(n)
				}
			}
			dst.op = src.Op
			dst.value = src.Value
			dst.values = src.Values

			switch src.Op {
			case FilterOpEq, FilterOpNe, FilterOpGt, FilterOpGte, FilterOpLt, FilterOpLte:
			case FilterOpIn, FilterOpNin, FilterOpAll:
				if len(src.Values) > documentFilterMaxValues {
					return nil, fmt.Errorf("collections: filter predicate[%d] values count %d exceeds max %d", i, len(src.Values), documentFilterMaxValues)
				}
				if src.Op == FilterOpAll {
					dst.allPureStrings = compiledFieldValuesArePureStrings(src.Values)
				}
			case FilterOpExists:
				if src.Value.Kind != FieldValueBool {
					return nil, fmt.Errorf("collections: $exists predicate[%d] requires bool operand", i)
				}
				dst.existsVal = src.Value.Bool
			case FilterOpRegex:
				if src.Value.Kind != FieldValueString {
					return nil, fmt.Errorf("collections: $regex predicate[%d] requires string pattern", i)
				}
				if prefix, ok := extractPureLiteralAnchoredRegexPrefix(src.Value.Str, src.RegexOptions); ok {
					dst.hasRegexLiteralPrefix = true
					dst.regexLiteralPrefix = []byte(prefix)
				} else {
					re, err := compileFilterRegex(src.Value.Str, src.RegexOptions)
					if err != nil {
						return nil, err
					}
					dst.re = re
				}
			case FilterOpElemMatch:
				if src.ElemMatch == nil {
					return nil, fmt.Errorf("collections: $elemMatch predicate[%d] requires non-nil sub-filter", i)
				}
				sub, err := compileDocumentFilterDepth(*src.ElemMatch, depth+1, true)
				if err != nil {
					return nil, err
				}
				dst.elemMatch = sub
				initCompiledElemMatchStringRange(dst, sub)
			case FilterOpSize:
				if src.Value.Kind != FieldValueInt32 && src.Value.Kind != FieldValueInt64 {
					return nil, fmt.Errorf("collections: $size predicate[%d] requires integer operand", i)
				}
				if src.Value.Int64 < 0 || src.Value.Int64 > math.MaxInt {
					return nil, fmt.Errorf("collections: $size predicate[%d] requires non-negative integer, got %d", i, src.Value.Int64)
				}
				dst.sizeVal = int(src.Value.Int64)
			case FilterOpType:
				if len(src.Values) > 0 {
					if len(src.Values) > documentFilterMaxValues {
						return nil, fmt.Errorf("collections: $type predicate[%d] exceeds max %d types", i, documentFilterMaxValues)
					}
					var mask filterTypeMask
					for _, tv := range src.Values {
						m, err := parseFilterTypeValue(tv)
						if err != nil {
							return nil, err
						}
						mask |= m
					}
					dst.typeMask = mask
				} else {
					m, err := parseFilterTypeValue(src.Value)
					if err != nil {
						return nil, err
					}
					dst.typeMask = m
				}
			case FilterOpMod:
				if src.ModDivisor == 0 {
					return nil, fmt.Errorf("collections: $mod predicate[%d] divisor cannot be zero", i)
				}
				dst.modDivisor = src.ModDivisor
				dst.modRemainder = src.ModRemainder
			default:
				return nil, fmt.Errorf("collections: unsupported filter op %d", src.Op)
			}
		}
	}

	reorderCompiledTopLevelPredicates(cf.predicates)
	if len(cf.predicates) >= 1 && len(cf.predicates) <= 64 {
		allTopLevel := true
		for i := range cf.predicates {
			if !cf.predicates[i].isSingleSegment() {
				allTopLevel = false
				break
			}
		}
		if allTopLevel {
			cf.jsonSinglePass = true
			if len(cf.predicates) == 64 {
				cf.jsonAllPredMask = ^uint64(0)
			} else {
				cf.jsonAllPredMask = (uint64(1) << uint(len(cf.predicates))) - 1
			}
		}
	}

	if len(f.Or) > 0 {
		cf.or = make([]*compiledDocumentFilter, len(f.Or))
		for i := range f.Or {
			sub, err := compileDocumentFilterDepth(f.Or[i], depth+1, allowEmptyField)
			if err != nil {
				return nil, err
			}
			if sub.requiresDocument {
				cf.requiresDocument = true
			}
			cf.or[i] = sub
		}
	}
	if len(f.Nor) > 0 {
		cf.nor = make([]*compiledDocumentFilter, len(f.Nor))
		for i := range f.Nor {
			sub, err := compileDocumentFilterDepth(f.Nor[i], depth+1, allowEmptyField)
			if err != nil {
				return nil, err
			}
			if sub.requiresDocument {
				cf.requiresDocument = true
			}
			cf.nor[i] = sub
		}
	}
	if f.Not != nil {
		sub, err := compileDocumentFilterDepth(*f.Not, depth+1, allowEmptyField)
		if err != nil {
			return nil, err
		}
		if sub.requiresDocument {
			cf.requiresDocument = true
		}
		cf.not = sub
	}
	if len(cf.predicates) >= 1 && !cf.requiresDocument && len(cf.or) == 0 && len(cf.nor) == 0 && cf.not == nil {
		cf.jsonScalarFast = true
	}
	return cf, nil
}

func (p *compiledFieldPredicate) matchesMissingField() bool {
	switch p.op {
	case FilterOpExists:
		return !p.existsVal
	case FilterOpEq:
		return isNullFieldValue(p.value)
	case FilterOpNe:
		return !isNullFieldValue(p.value)
	case FilterOpIn:
		for _, candidate := range p.values {
			if isNullFieldValue(candidate) {
				return true
			}
		}
		return false
	case FilterOpNin:
		for _, candidate := range p.values {
			if isNullFieldValue(candidate) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

// --- Compiled BSON Evaluation ---

func bsonCoreValueLenFast(t bsoncore.Type, rem []byte) (int, bool) {
	switch t {
	case bsoncore.TypeInt32:
		if len(rem) < 4 {
			return 0, false
		}
		return 4, true
	case bsoncore.TypeInt64, bsoncore.TypeDouble, bsoncore.TypeDateTime, bsoncore.TypeTimestamp:
		if len(rem) < 8 {
			return 0, false
		}
		return 8, true
	case bsoncore.TypeString, bsoncore.TypeJavaScript, bsoncore.TypeSymbol:
		if len(rem) < 5 {
			return 0, false
		}
		n := int(int32(binary.LittleEndian.Uint32(rem[:4])))
		if n < 1 || 4+n > len(rem) || rem[4+n-1] != 0 {
			return 0, false
		}
		return 4 + n, true
	case bsoncore.TypeEmbeddedDocument, bsoncore.TypeArray:
		if len(rem) < 5 {
			return 0, false
		}
		n := int(int32(binary.LittleEndian.Uint32(rem[:4])))
		if n < 5 || n > len(rem) || rem[n-1] != 0 {
			return 0, false
		}
		return n, true
	case bsoncore.TypeBoolean:
		if len(rem) < 1 {
			return 0, false
		}
		return 1, true
	case bsoncore.TypeNull, bsoncore.TypeUndefined, bsoncore.TypeMinKey, bsoncore.TypeMaxKey:
		return 0, true
	case bsoncore.TypeObjectID:
		if len(rem) < 12 {
			return 0, false
		}
		return 12, true
	case bsoncore.TypeBinary:
		if len(rem) < 5 {
			return 0, false
		}
		n := int(int32(binary.LittleEndian.Uint32(rem[:4])))
		if n < 0 || 5+n > len(rem) {
			return 0, false
		}
		return 5 + n, true
	case bsoncore.TypeDecimal128:
		if len(rem) < 16 {
			return 0, false
		}
		return 16, true
	default:
		_, tail, ok := bsoncore.ReadValue(rem, t)
		if !ok {
			return 0, false
		}
		return len(rem) - len(tail), true
	}
}

func lookupTopLevelBSONCoreValue(doc bsoncore.Document, field string) (bsoncore.Value, bool) {
	if len(doc) < 5 || strings.IndexByte(field, 0) >= 0 {
		return bsoncore.Value{}, false
	}
	docLen := int(int32(binary.LittleEndian.Uint32(doc[:4])))
	if docLen < 5 || docLen > len(doc) || doc[docLen-1] != 0 {
		return bsoncore.Value{}, false
	}
	rem := []byte(doc[4 : docLen-1])
	flen := len(field)
	var firstByte byte
	if flen > 0 {
		firstByte = field[0]
	}
	for len(rem) > 0 {
		if len(rem) < 2 {
			return bsoncore.Value{}, false
		}
		t := bsoncore.Type(rem[0])
		rem = rem[1:]
		nul := -1
		if flen > 0 && len(rem) > flen && rem[0] == firstByte && rem[flen] == 0 && string(rem[:flen]) == field {
			nul = flen
		} else {
			lim := len(rem)
			if lim > 12 {
				lim = 12
			}
			for j := 0; j < lim; j++ {
				if rem[j] == 0 {
					nul = j
					break
				}
			}
			if nul < 0 {
				nul = bytes.IndexByte(rem, 0)
				if nul < 0 {
					return bsoncore.Value{}, false
				}
			}
		}
		keyBytes := rem[:nul]
		valRem := rem[nul+1:]
		vlen, ok := bsonCoreValueLenFast(t, valRem)
		if !ok {
			return bsoncore.Value{}, false
		}
		if len(keyBytes) == flen && (flen == 0 || (keyBytes[0] == firstByte && string(keyBytes) == field)) {
			return bsoncore.Value{Type: t, Data: valRem[:vlen]}, true
		}
		rem = valRem[vlen:]
	}
	return bsoncore.Value{}, false
}

func (cf *compiledDocumentFilter) matchBSON(doc bsoncore.Document) (bool, error) {
	var lastField string
	var lastVal bsoncore.Value
	var lastFound bool
	for i := range cf.predicates {
		p := &cf.predicates[i]
		var val bsoncore.Value
		var found bool
		if p.isSingleSegment() {
			if i > 0 && p.field == lastField {
				val, found = lastVal, lastFound
			} else {
				val, found = lookupTopLevelBSONCoreValue(doc, p.field)
				lastField, lastVal, lastFound = p.field, val, found
			}
		} else {
			val, found = lookupBSONPathSegs(doc, p.pathSegments())
		}
		if !found {
			if !p.matchesMissingField() {
				return false, nil
			}
			continue
		}
		ok, err := p.matchBSONValue(val)
		if err != nil || !ok {
			return false, err
		}
	}
	if len(cf.or) > 0 {
		matchedAny := false
		for _, sub := range cf.or {
			ok, err := sub.matchBSON(doc)
			if err != nil {
				return false, err
			}
			if ok {
				matchedAny = true
				break
			}
		}
		if !matchedAny {
			return false, nil
		}
	}
	if len(cf.nor) > 0 {
		for _, sub := range cf.nor {
			ok, err := sub.matchBSON(doc)
			if err != nil {
				return false, err
			}
			if ok {
				return false, nil
			}
		}
	}
	if cf.not != nil {
		ok, err := cf.not.matchBSON(doc)
		if err != nil {
			return false, err
		}
		if ok {
			return false, nil
		}
	}
	return true, nil
}

func (cf *compiledDocumentFilter) matchBSONElement(elem bsoncore.Value) (bool, error) {
	isDoc := elem.Type == bsoncore.TypeEmbeddedDocument
	if cf.requiresDocument && !isDoc {
		return false, nil
	}
	var subDoc bsoncore.Document
	if isDoc {
		subDoc = bsoncore.Document(elem.Data)
	}
	for i := range cf.predicates {
		p := &cf.predicates[i]
		if p.field == "" {
			ok, err := p.matchBSONValue(elem)
			if err != nil || !ok {
				return false, err
			}
			continue
		}
		if !isDoc {
			if !p.matchesMissingField() {
				return false, nil
			}
			continue
		}
		val, found := lookupBSONPathSegs(subDoc, p.pathSegments())
		if !found {
			if !p.matchesMissingField() {
				return false, nil
			}
			continue
		}
		ok, err := p.matchBSONValue(val)
		if err != nil || !ok {
			return false, err
		}
	}
	if len(cf.or) > 0 {
		matchedAny := false
		for _, sub := range cf.or {
			ok, err := sub.matchBSONElement(elem)
			if err != nil {
				return false, err
			}
			if ok {
				matchedAny = true
				break
			}
		}
		if !matchedAny {
			return false, nil
		}
	}
	if len(cf.nor) > 0 {
		for _, sub := range cf.nor {
			ok, err := sub.matchBSONElement(elem)
			if err != nil {
				return false, err
			}
			if ok {
				return false, nil
			}
		}
	}
	if cf.not != nil {
		ok, err := cf.not.matchBSONElement(elem)
		if err != nil {
			return false, err
		}
		if ok {
			return false, nil
		}
	}
	return true, nil
}

func bsonArrayContentsFast(arr []byte) ([]byte, bool) {
	if len(arr) < 5 {
		return nil, false
	}
	n := int(int32(binary.LittleEndian.Uint32(arr[:4])))
	if n < 5 || n > len(arr) || arr[n-1] != 0 {
		return nil, false
	}
	return arr[4 : n-1], true
}

func bsonArrayMatchesSizeFast(arr []byte, want int) (bool, error) {
	rem, ok := bsonArrayContentsFast(arr)
	if !ok {
		return false, errors.New("collections: malformed BSON array")
	}
	count := 0
	for len(rem) > 0 {
		if len(rem) < 2 {
			return false, errors.New("collections: malformed BSON array")
		}
		t := bsoncore.Type(rem[0])
		rem = rem[1:]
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
				return false, errors.New("collections: malformed BSON array")
			}
		}
		valRem := rem[nul+1:]
		vlen, ok := bsonCoreValueLenFast(t, valRem)
		if !ok {
			return false, errors.New("collections: malformed BSON array")
		}
		count++
		if count > want {
			return false, nil
		}
		rem = valRem[vlen:]
	}
	return count == want, nil
}

func bsonArrayMatchesAllPureStringsFast(arr []byte, targets []FieldValue) (bool, error) {
	rem, ok := bsonArrayContentsFast(arr)
	if !ok {
		return false, errors.New("collections: malformed BSON array")
	}
	n := len(targets)
	var wantMask uint64
	if n == 64 {
		wantMask = ^uint64(0)
	} else {
		wantMask = (uint64(1) << uint(n)) - 1
	}
	var matchedMask uint64
	for len(rem) > 0 {
		if len(rem) < 2 {
			return false, errors.New("collections: malformed BSON array")
		}
		t := bsoncore.Type(rem[0])
		rem = rem[1:]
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
				return false, errors.New("collections: malformed BSON array")
			}
		}
		valRem := rem[nul+1:]
		vlen, ok := bsonCoreValueLenFast(t, valRem)
		if !ok {
			return false, errors.New("collections: malformed BSON array")
		}
		if t == bsoncore.TypeString {
			sb := valRem[4 : vlen-1]
			for j := range targets {
				bit := uint64(1) << uint(j)
				if matchedMask&bit != 0 {
					continue
				}
				if len(sb) == len(targets[j].Str) && string(sb) == targets[j].Str {
					matchedMask |= bit
					if matchedMask == wantMask {
						return true, nil
					}
				}
			}
		}
		rem = valRem[vlen:]
	}
	return matchedMask == wantMask, nil
}

func (p *compiledFieldPredicate) matchBSONArrayElemStrRangeFast(arr []byte) (bool, error) {
	rem, ok := bsonArrayContentsFast(arr)
	if !ok {
		return false, errors.New("collections: malformed BSON array")
	}
	for len(rem) > 0 {
		if len(rem) < 2 {
			return false, errors.New("collections: malformed BSON array")
		}
		t := bsoncore.Type(rem[0])
		rem = rem[1:]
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
				return false, errors.New("collections: malformed BSON array")
			}
		}
		valRem := rem[nul+1:]
		vlen, ok := bsonCoreValueLenFast(t, valRem)
		if !ok {
			return false, errors.New("collections: malformed BSON array")
		}
		if t == bsoncore.TypeString {
			if !p.elemStrRangeEmpty {
				s := string(valRem[4 : vlen-1])
				okLo := !p.elemStrRangeHasLo || (p.elemStrRangeLoInc && s >= p.elemStrRangeLo) || (!p.elemStrRangeLoInc && s > p.elemStrRangeLo)
				if okLo {
					okHi := !p.elemStrRangeHasHi || (p.elemStrRangeHiInc && s <= p.elemStrRangeHi) || (!p.elemStrRangeHiInc && s < p.elemStrRangeHi)
					if okHi {
						return true, nil
					}
				}
			}
		} else if t == bsoncore.TypeArray {
			ok, err := p.elemMatch.matchBSONElement(bsoncore.Value{Type: t, Data: valRem[:vlen]})
			if err != nil || ok {
				return ok, err
			}
		}
		rem = valRem[vlen:]
	}
	return false, nil
}

func lookupBSONPathSegs(doc bsoncore.Document, segs []string) (bsoncore.Value, bool) {
	if len(segs) == 0 {
		return bsoncore.Value{}, false
	}
	if len(segs) == 1 {
		return lookupTopLevelBSONCoreValue(doc, segs[0])
	}
	val, err := doc.LookupErr(segs...)
	if err != nil || val.Type == 0 {
		return bsoncore.Value{}, false
	}
	return val, true
}

func iterateBSONArray(data []byte, fn func(bsoncore.Value) (bool, error)) error {
	if len(data) < 5 {
		return nil
	}
	rem := data[4:]
	for len(rem) > 1 {
		if rem[0] == 0 {
			break
		}
		el, next, ok := bsoncore.ReadElement(rem)
		if !ok {
			return errors.New("collections: malformed BSON array element")
		}
		rem = next
		cont, err := fn(el.Value())
		if err != nil {
			return err
		}
		if !cont {
			return nil
		}
	}
	return nil
}

func bsonStringBytes(val bsoncore.Value) ([]byte, bool) {
	if val.Type != bsoncore.TypeString || len(val.Data) < 5 {
		return nil, false
	}
	n := int(uint32(val.Data[0]) | uint32(val.Data[1])<<8 | uint32(val.Data[2])<<16 | uint32(val.Data[3])<<24)
	if n < 1 || 4+n > len(val.Data) {
		return nil, false
	}
	return val.Data[4 : 4+n-1], true
}

func bsonNumericModMatch(val bsoncore.Value, divisor, remainder int64) bool {
	switch val.Type {
	case bsoncore.TypeInt32:
		v, ok := val.Int32OK()
		return ok && int64(v)%divisor == remainder
	case bsoncore.TypeInt64:
		v, ok := val.Int64OK()
		return ok && v%divisor == remainder
	case bsoncore.TypeDouble:
		v, ok := val.DoubleOK()
		if !ok || math.IsNaN(v) || math.IsInf(v, 0) {
			return false
		}
		tr := math.Trunc(v)
		if tr < -9223372036854775808.0 || tr >= 9223372036854775808.0 {
			return false
		}
		return int64(tr)%divisor == remainder
	default:
		return false
	}
}

func compareBytesString(b []byte, s string) int {
	if string(b) == s {
		return 0
	}
	if string(b) < s {
		return -1
	}
	return 1
}

func bsonValueCompareStringFast(val bsoncore.Value, target FieldValue) (int, bool) {
	if val.Type != bsoncore.TypeString || target.Kind != FieldValueString {
		return 0, false
	}
	b, ok := bsonStringBytes(val)
	if !ok {
		return 0, false
	}
	return compareBytesString(b, target.Str), true
}

func compareBSONValueWithFieldValueFast(val bsoncore.Value, target FieldValue) (int, error) {
	if cmp, ok := bsonValueCompareStringFast(val, target); ok {
		return cmp, nil
	}
	return compareBSONValueWithFieldValue(val, target)
}

func (p *compiledFieldPredicate) matchBSONScalar(val bsoncore.Value) (bool, error) {
	switch p.op {
	case FilterOpEq:
		cmp, err := compareBSONValueWithFieldValueFast(val, p.value)
		return err == nil && cmp == 0, nil
	case FilterOpNe:
		cmp, err := compareBSONValueWithFieldValueFast(val, p.value)
		return err != nil || cmp != 0, nil
	case FilterOpGt:
		cmp, err := compareBSONValueWithFieldValueFast(val, p.value)
		return err == nil && cmp > 0, nil
	case FilterOpGte:
		cmp, err := compareBSONValueWithFieldValueFast(val, p.value)
		return err == nil && cmp >= 0, nil
	case FilterOpLt:
		cmp, err := compareBSONValueWithFieldValueFast(val, p.value)
		return err == nil && cmp < 0, nil
	case FilterOpLte:
		cmp, err := compareBSONValueWithFieldValueFast(val, p.value)
		return err == nil && cmp <= 0, nil
	case FilterOpIn:
		for _, candidate := range p.values {
			cmp, err := compareBSONValueWithFieldValueFast(val, candidate)
			if err == nil && cmp == 0 {
				return true, nil
			}
		}
		return false, nil
	case FilterOpNin:
		for _, candidate := range p.values {
			cmp, err := compareBSONValueWithFieldValueFast(val, candidate)
			if err == nil && cmp == 0 {
				return false, nil
			}
		}
		return true, nil
	case FilterOpRegex:
		b, ok := bsonStringBytes(val)
		return ok && p.matchRegexBytes(b), nil
	case FilterOpMod:
		return bsonNumericModMatch(val, p.modDivisor, p.modRemainder), nil
	case FilterOpType:
		return (bsonTypeToFilterTypeMask(val.Type) & p.typeMask) != 0, nil
	default:
		return false, fmt.Errorf("collections: unsupported filter op %d", p.op)
	}
}

func (p *compiledFieldPredicate) matchBSONValue(val bsoncore.Value) (bool, error) {
	switch p.op {
	case FilterOpExists:
		return p.existsVal, nil
	case FilterOpSize:
		if val.Type != bsoncore.TypeArray {
			return false, nil
		}
		return bsonArrayMatchesSizeFast(val.Data, p.sizeVal)
	case FilterOpElemMatch:
		if val.Type != bsoncore.TypeArray {
			return false, nil
		}
		if p.elemStrRangeFast {
			return p.matchBSONArrayElemStrRangeFast(val.Data)
		}
		matched := false
		if err := iterateBSONArray(val.Data, func(el bsoncore.Value) (bool, error) {
			ok, err := p.elemMatch.matchBSONElement(el)
			if err != nil {
				return false, err
			}
			if ok {
				matched = true
				return false, nil
			}
			return true, nil
		}); err != nil {
			return false, err
		}
		return matched, nil
	case FilterOpAll:
		if len(p.values) == 0 {
			return false, nil
		}
		if val.Type != bsoncore.TypeArray {
			if len(p.values) == 1 {
				cmp, err := compareBSONValueWithFieldValueFast(val, p.values[0])
				return err == nil && cmp == 0, nil
			}
			return false, nil
		}
		if p.allPureStrings {
			return bsonArrayMatchesAllPureStringsFast(val.Data, p.values)
		}
		for _, target := range p.values {
			found := false
			if err := iterateBSONArray(val.Data, func(el bsoncore.Value) (bool, error) {
				cmp, err := compareBSONValueWithFieldValueFast(el, target)
				if err == nil && cmp == 0 {
					found = true
					return false, nil
				}
				return true, nil
			}); err != nil {
				return false, err
			}
			if !found {
				return false, nil
			}
		}
		return true, nil
	case FilterOpType:
		if (bsonTypeToFilterTypeMask(val.Type) & p.typeMask) != 0 {
			return true, nil
		}
		if val.Type != bsoncore.TypeArray {
			return false, nil
		}
		matched := false
		if err := iterateBSONArray(val.Data, func(el bsoncore.Value) (bool, error) {
			if (bsonTypeToFilterTypeMask(el.Type) & p.typeMask) != 0 {
				matched = true
				return false, nil
			}
			return true, nil
		}); err != nil {
			return false, err
		}
		return matched, nil
	case FilterOpNe:
		if val.Type != bsoncore.TypeArray {
			return p.matchBSONScalar(val)
		}
		hasEq := false
		if err := iterateBSONArray(val.Data, func(el bsoncore.Value) (bool, error) {
			cmp, err := compareBSONValueWithFieldValueFast(el, p.value)
			if err == nil && cmp == 0 {
				hasEq = true
				return false, nil
			}
			return true, nil
		}); err != nil {
			return false, err
		}
		return !hasEq, nil
	case FilterOpNin:
		if val.Type != bsoncore.TypeArray {
			return p.matchBSONScalar(val)
		}
		hasIn := false
		if err := iterateBSONArray(val.Data, func(el bsoncore.Value) (bool, error) {
			for _, candidate := range p.values {
				cmp, err := compareBSONValueWithFieldValueFast(el, candidate)
				if err == nil && cmp == 0 {
					hasIn = true
					return false, nil
				}
			}
			return true, nil
		}); err != nil {
			return false, err
		}
		return !hasIn, nil
	default:
		if val.Type != bsoncore.TypeArray {
			return p.matchBSONScalar(val)
		}
		matched := false
		if err := iterateBSONArray(val.Data, func(el bsoncore.Value) (bool, error) {
			ok, err := p.matchBSONScalar(el)
			if err != nil {
				return false, err
			}
			if ok {
				matched = true
				return false, nil
			}
			return true, nil
		}); err != nil {
			return false, err
		}
		return matched, nil
	}
}

// --- Compiled JSON / Template-V1 Evaluation ---

func filterSkipJSONWhitespace(raw []byte, pos int) int {
	for pos < len(raw) {
		switch raw[pos] {
		case ' ', '\t', '\r', '\n':
			pos++
		default:
			return pos
		}
	}
	return pos
}

// scanJSONStringEnd scans a JSON string starting right after the opening '"'.
// It returns the index right after the closing '"', or -1 if malformed.
func filterScanJSONStringEnd(raw []byte, pos int) (int, bool) {
	hasEscape := false
	for i := pos; i < len(raw); {
		i = jsonsimd.ScanStringEnd(raw, i)
		if i >= len(raw) {
			break
		}
		c := raw[i]
		if c == '"' {
			return i + 1, hasEscape
		}
		if c == '\\' {
			hasEscape = true
			i += 2
			if i > len(raw) {
				return -1, true
			}
			continue
		}
		i++
	}
	return -1, hasEscape
}

func filterScanJSONBlockEnd(raw []byte, start int, openCh, closeCh byte) int {
	depth := 0
	inStr := false
	for i := start; i < len(raw); i++ {
		c := raw[i]
		if inStr {
			if c == '\\' {
				i++
				continue
			}
			if c == '"' {
				inStr = false
			}
			continue
		}
		switch c {
		case '"':
			inStr = true
		case openCh:
			depth++
		case closeCh:
			depth--
			if depth == 0 {
				return i + 1
			}
		}
	}
	return -1
}

func filterScanJSONPrimitiveEnd(raw []byte, pos int) int {
	for pos < len(raw) {
		switch raw[pos] {
		case ' ', '\t', '\r', '\n', ',', '}', ']':
			return pos
		default:
			pos++
		}
	}
	return pos
}

func filterSkipJSONValue(raw []byte, pos int) int {
	if pos >= len(raw) {
		return -1
	}
	switch raw[pos] {
	case '"':
		end, _ := filterScanJSONStringEnd(raw, pos+1)
		return end
	case '{':
		return filterScanJSONBlockEnd(raw, pos, '{', '}')
	case '[':
		return filterScanJSONBlockEnd(raw, pos, '[', ']')
	case 't':
		if pos+4 <= len(raw) && raw[pos+1] == 'r' && raw[pos+2] == 'u' && raw[pos+3] == 'e' {
			return pos + 4
		}
		return -1
	case 'f':
		if pos+5 <= len(raw) && raw[pos+1] == 'a' && raw[pos+2] == 'l' && raw[pos+3] == 's' && raw[pos+4] == 'e' {
			return pos + 5
		}
		return -1
	case 'n':
		if pos+4 <= len(raw) && raw[pos+1] == 'u' && raw[pos+2] == 'l' && raw[pos+3] == 'l' {
			return pos + 4
		}
		return -1
	case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		return filterScanJSONPrimitiveEnd(raw, pos+1)
	default:
		return -1
	}
}

func filterParseJSONValueAt(raw []byte, pos int) ([]byte, jsonparser.ValueType, int, bool) {
	if pos >= len(raw) {
		return nil, jsonparser.NotExist, -1, false
	}
	switch raw[pos] {
	case '"':
		end, _ := filterScanJSONStringEnd(raw, pos+1)
		if end < 0 {
			return nil, jsonparser.Unknown, -1, false
		}
		return raw[pos+1 : end-1], jsonparser.String, end, true
	case '{':
		end := filterScanJSONBlockEnd(raw, pos, '{', '}')
		if end < 0 {
			return nil, jsonparser.Unknown, -1, false
		}
		return raw[pos:end], jsonparser.Object, end, true
	case '[':
		end := filterScanJSONBlockEnd(raw, pos, '[', ']')
		if end < 0 {
			return nil, jsonparser.Unknown, -1, false
		}
		return raw[pos:end], jsonparser.Array, end, true
	case 't':
		if pos+4 <= len(raw) && raw[pos+1] == 'r' && raw[pos+2] == 'u' && raw[pos+3] == 'e' {
			return raw[pos : pos+4], jsonparser.Boolean, pos + 4, true
		}
		return nil, jsonparser.Unknown, -1, false
	case 'f':
		if pos+5 <= len(raw) && raw[pos+1] == 'a' && raw[pos+2] == 'l' && raw[pos+3] == 's' && raw[pos+4] == 'e' {
			return raw[pos : pos+5], jsonparser.Boolean, pos + 5, true
		}
		return nil, jsonparser.Unknown, -1, false
	case 'n':
		if pos+4 <= len(raw) && raw[pos+1] == 'u' && raw[pos+2] == 'l' && raw[pos+3] == 'l' {
			return raw[pos : pos+4], jsonparser.Null, pos + 4, true
		}
		return nil, jsonparser.Unknown, -1, false
	case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		end := filterScanJSONPrimitiveEnd(raw, pos+1)
		return raw[pos:end], jsonparser.Number, end, true
	default:
		return nil, jsonparser.Unknown, -1, false
	}
}

func startJSONArrayScan(raw []byte) (int, bool) {
	pos := filterSkipJSONWhitespace(raw, 0)
	if pos >= len(raw) || raw[pos] != '[' {
		return -1, false
	}
	return filterSkipJSONWhitespace(raw, pos+1), true
}

// nextJSONArrayElement advances through a JSON array starting at pos (first
// non-whitespace byte of the next element or ']').
func nextJSONArrayElement(raw []byte, pos int) (elRaw []byte, elDT jsonparser.ValueType, nextPos int, done bool, ok bool) {
	if pos >= len(raw) {
		return nil, jsonparser.NotExist, -1, false, false
	}
	if raw[pos] == ']' {
		return nil, jsonparser.NotExist, pos + 1, true, true
	}
	val, dt, end, parsed := filterParseJSONValueAt(raw, pos)
	if !parsed {
		return nil, jsonparser.Unknown, -1, false, false
	}
	after := filterSkipJSONWhitespace(raw, end)
	if after >= len(raw) {
		return nil, jsonparser.Unknown, -1, false, false
	}
	switch raw[after] {
	case ',':
		return val, dt, filterSkipJSONWhitespace(raw, after+1), false, true
	case ']':
		return val, dt, after, false, true
	default:
		return nil, jsonparser.Unknown, -1, false, false
	}
}

func filterSkipRemainingJSONObject(raw []byte, pos int) int {
	depth := 1
	inStr := false
	for i := pos; i < len(raw); i++ {
		c := raw[i]
		if inStr {
			if c == '\\' {
				i++
				continue
			}
			if c == '"' {
				inStr = false
			}
			continue
		}
		switch c {
		case '"':
			inStr = true
		case '{':
			depth++
		case '}':
			depth--
			if depth == 0 {
				return i + 1
			}
		}
	}
	return -1
}

// matchJSONPredicatesSinglePass evaluates cf.predicates in a single pass over a
// top-level JSON object. It returns handled=false when raw is not a valid JSON
// object so the caller can fall back to per-predicate jsonparser.Get for exact
// error/missing-field parity.
func (cf *compiledDocumentFilter) matchJSONPredicatesSinglePass(raw []byte) (matched bool, handled bool, err error) {
	pos := filterSkipJSONWhitespace(raw, 0)
	if pos >= len(raw) || raw[pos] != '{' {
		return false, false, nil
	}
	m, _, ok, err := cf.matchJSONObjectAt(raw, pos, false)
	return m, ok, err
}

// matchJSONObjectAt evaluates cf.predicates in-place on a JSON object starting
// at raw[pos] == '{'. When needEnd is true and the object does not match, it
// skips to the byte right after the closing '}' and returns it in nextPos so
// array scanners never scan the object twice. When matched is true, nextPos is
// unused (-1).
func (cf *compiledDocumentFilter) matchJSONObjectAt(raw []byte, pos int, needEnd bool) (matched bool, nextPos int, handled bool, err error) {
	pos = filterSkipJSONWhitespace(raw, pos+1)
	if pos >= len(raw) {
		return false, -1, false, nil
	}

	var seen uint64
	allMask := cf.jsonAllPredMask
	var keyUnescBuf [128]byte

	if raw[pos] != '}' {
		for {
			if pos >= len(raw) || raw[pos] != '"' {
				return false, -1, false, nil
			}
			keyStart := pos + 1
			keyEnd, keyEsc := filterScanJSONStringEnd(raw, keyStart)
			if keyEnd < 0 {
				return false, -1, false, nil
			}
			key := raw[keyStart : keyEnd-1]
			if keyEsc {
				var uErr error
				key, uErr = jsonparser.Unescape(key, keyUnescBuf[:0])
				if uErr != nil {
					return false, -1, false, nil
				}
			}

			pos = filterSkipJSONWhitespace(raw, keyEnd)
			if pos >= len(raw) || raw[pos] != ':' {
				return false, -1, false, nil
			}
			pos = filterSkipJSONWhitespace(raw, pos+1)
			if pos >= len(raw) {
				return false, -1, false, nil
			}

			// Find whether any unseen predicate references this top-level key.
			var matchBits uint64
			unseen := allMask &^ seen
			for u := unseen; u != 0; {
				i := bits.TrailingZeros64(u)
				u &= u - 1
				first := cf.predicates[i].firstSegment()
				if len(key) == len(first) && string(key) == first {
					matchBits |= uint64(1) << uint(i)
				}
			}

			if matchBits == 0 {
				next := filterSkipJSONValue(raw, pos)
				if next < 0 {
					return false, -1, false, nil
				}
				pos = next
			} else {
				// Streaming fast path when a single unseen top-level $elemMatch
				// predicate is the last remaining predicate on this object: avoid
				// scanning the entire array upfront with filterScanJSONBlockEnd.
				if !needEnd && (seen|matchBits) == allMask && (matchBits&(matchBits-1)) == 0 {
					idx := bits.TrailingZeros64(matchBits)
					p := &cf.predicates[idx]
					if p.isSingleSegment() && p.op == FilterOpElemMatch && raw[pos] == '[' {
						emMatch, emHandled, emErr := p.elemMatch.matchJSONElemMatchArrayAt(raw, pos)
						if emHandled {
							return emMatch, -1, true, emErr
						}
						return false, -1, false, nil
					}
				}

				// Fast path for a single unseen single-segment predicate matching a
				// JSON string value: reuse key/string escape bit from scan so
				// compareJSONScalarWithFieldValue skips bytes.IndexByte('\\').
				if (matchBits&(matchBits-1)) == 0 && raw[pos] == '"' {
					idx := bits.TrailingZeros64(matchBits)
					p := &cf.predicates[idx]
					if p.isSingleSegment() {
						valEnd, valEsc := filterScanJSONStringEnd(raw, pos+1)
						if valEnd < 0 {
							return false, -1, false, nil
						}
						seen |= matchBits
						ok, mErr := p.matchJSONStringValueFast(raw[pos+1:valEnd-1], valEsc)
						if mErr != nil {
							return false, -1, true, mErr
						}
						if !ok {
							if needEnd {
								end := filterSkipRemainingJSONObject(raw, valEnd)
								if end < 0 {
									return false, -1, false, nil
								}
								return false, end, true, nil
							}
							return false, -1, true, nil
						}
						if seen == allMask {
							return true, -1, true, nil
						}
						pos = valEnd
						goto advanceField
					}
				}

				val, dt, valEnd, parsed := filterParseJSONValueAt(raw, pos)
				if !parsed {
					return false, -1, false, nil
				}
				pos = valEnd
				seen |= matchBits
				for m := matchBits; m != 0; {
					i := bits.TrailingZeros64(m)
					m &= m - 1
					ok, mErr := cf.predicates[i].matchJSONValue(val, dt)
					if mErr != nil {
						return false, -1, true, mErr
					}
					if !ok {
						if needEnd {
							end := filterSkipRemainingJSONObject(raw, pos)
							if end < 0 {
								return false, -1, false, nil
							}
							return false, end, true, nil
						}
						return false, -1, true, nil
					}
				}
				if seen == allMask {
					return true, -1, true, nil
				}
			}

		advanceField:
			pos = filterSkipJSONWhitespace(raw, pos)
			if pos >= len(raw) {
				return false, -1, false, nil
			}
			if raw[pos] == ',' {
				pos = filterSkipJSONWhitespace(raw, pos+1)
				continue
			}
			if raw[pos] == '}' {
				break
			}
			return false, -1, false, nil
		}
	}

	unseen := allMask &^ seen
	for unseen != 0 {
		i := bits.TrailingZeros64(unseen)
		unseen &= unseen - 1
		if !cf.predicates[i].matchesMissingField() {
			return false, pos + 1, true, nil
		}
	}
	return true, pos + 1, true, nil
}

// matchJSONElemMatchArrayAt streams a JSON array starting at raw[pos] == '['
// and evaluates cf against each element in-place, stopping on the first match
// without pre-scanning the entire array or each object element twice.
func (cf *compiledDocumentFilter) matchJSONElemMatchArrayAt(raw []byte, pos int) (matched bool, handled bool, err error) {
	pos = filterSkipJSONWhitespace(raw, pos+1)
	if pos >= len(raw) {
		return false, false, nil
	}
	if raw[pos] == ']' {
		return false, true, nil
	}
	objFast := cf.jsonSinglePass && len(cf.or) == 0 && len(cf.nor) == 0 && cf.not == nil
	for {
		if pos >= len(raw) {
			return false, false, nil
		}
		var nextPos int
		if cf.jsonScalarFast {
			if raw[pos] == '"' {
				end, hasEsc := filterScanJSONStringEnd(raw, pos+1)
				if end < 0 {
					return false, false, nil
				}
				elRaw := raw[pos+1 : end-1]
				allOK := true
				for i := range cf.predicates {
					ok, mErr := cf.predicates[i].matchJSONStringValueFast(elRaw, hasEsc)
					if mErr != nil {
						return false, true, mErr
					}
					if !ok {
						allOK = false
						break
					}
				}
				if allOK {
					return true, true, nil
				}
				nextPos = end
			} else {
				elRaw, elDT, end, parsed := filterParseJSONValueAt(raw, pos)
				if !parsed {
					return false, false, nil
				}
				allOK := true
				for i := range cf.predicates {
					ok, mErr := cf.predicates[i].matchJSONValue(elRaw, elDT)
					if mErr != nil {
						return false, true, mErr
					}
					if !ok {
						allOK = false
						break
					}
				}
				if allOK {
					return true, true, nil
				}
				nextPos = end
			}
		} else if objFast && raw[pos] == '{' {
			m, end, ok, mErr := cf.matchJSONObjectAt(raw, pos, true)
			if mErr != nil {
				return false, true, mErr
			}
			if !ok {
				return false, false, nil
			}
			if m {
				return true, true, nil
			}
			nextPos = end
		} else if cf.requiresDocument && raw[pos] != '{' {
			end := filterSkipJSONValue(raw, pos)
			if end < 0 {
				return false, false, nil
			}
			nextPos = end
		} else {
			elRaw, elDT, end, parsed := filterParseJSONValueAt(raw, pos)
			if !parsed {
				return false, false, nil
			}
			m, mErr := cf.matchJSONElement(elRaw, elDT)
			if mErr != nil {
				return false, true, mErr
			}
			if m {
				return true, true, nil
			}
			nextPos = end
		}

		after := filterSkipJSONWhitespace(raw, nextPos)
		if after >= len(raw) {
			return false, false, nil
		}
		if raw[after] == ',' {
			pos = filterSkipJSONWhitespace(raw, after+1)
			continue
		}
		if raw[after] == ']' {
			return false, true, nil
		}
		return false, false, nil
	}
}

func (cf *compiledDocumentFilter) matchJSON(raw []byte) (bool, error) {
	if cf.jsonSinglePass {
		matched, handled, err := cf.matchJSONPredicatesSinglePass(raw)
		if handled {
			if err != nil || !matched {
				return false, err
			}
			goto checkLogical
		}
	}
	for i := range cf.predicates {
		p := &cf.predicates[i]
		val, dt, _, err := jsonparser.Get(raw, p.pathSegments()...)
		if err != nil {
			if errors.Is(err, jsonparser.KeyPathNotFoundError) {
				if !p.matchesMissingField() {
					return false, nil
				}
				continue
			}
			return false, err
		}
		ok, err := p.matchJSONValue(val, dt)
		if err != nil || !ok {
			return false, err
		}
	}
checkLogical:
	if len(cf.or) > 0 {
		matchedAny := false
		for _, sub := range cf.or {
			ok, err := sub.matchJSON(raw)
			if err != nil {
				return false, err
			}
			if ok {
				matchedAny = true
				break
			}
		}
		if !matchedAny {
			return false, nil
		}
	}
	if len(cf.nor) > 0 {
		for _, sub := range cf.nor {
			ok, err := sub.matchJSON(raw)
			if err != nil {
				return false, err
			}
			if ok {
				return false, nil
			}
		}
	}
	if cf.not != nil {
		ok, err := cf.not.matchJSON(raw)
		if err != nil {
			return false, err
		}
		if ok {
			return false, nil
		}
	}
	return true, nil
}

func (cf *compiledDocumentFilter) matchJSONElement(elemRaw []byte, elemDT jsonparser.ValueType) (bool, error) {
	isObj := elemDT == jsonparser.Object
	if cf.requiresDocument && !isObj {
		return false, nil
	}
	if isObj && cf.jsonSinglePass {
		matched, handled, err := cf.matchJSONPredicatesSinglePass(elemRaw)
		if handled {
			if err != nil || !matched {
				return false, err
			}
			goto checkElemLogical
		}
	}
	for i := range cf.predicates {
		p := &cf.predicates[i]
		if p.field == "" {
			ok, err := p.matchJSONValue(elemRaw, elemDT)
			if err != nil || !ok {
				return false, err
			}
			continue
		}
		if !isObj {
			if !p.matchesMissingField() {
				return false, nil
			}
			continue
		}
		val, dt, _, err := jsonparser.Get(elemRaw, p.pathSegments()...)
		if err != nil {
			if errors.Is(err, jsonparser.KeyPathNotFoundError) {
				if !p.matchesMissingField() {
					return false, nil
				}
				continue
			}
			return false, err
		}
		ok, err := p.matchJSONValue(val, dt)
		if err != nil || !ok {
			return false, err
		}
	}
checkElemLogical:
	if len(cf.or) > 0 {
		matchedAny := false
		for _, sub := range cf.or {
			ok, err := sub.matchJSONElement(elemRaw, elemDT)
			if err != nil {
				return false, err
			}
			if ok {
				matchedAny = true
				break
			}
		}
		if !matchedAny {
			return false, nil
		}
	}
	if len(cf.nor) > 0 {
		for _, sub := range cf.nor {
			ok, err := sub.matchJSONElement(elemRaw, elemDT)
			if err != nil {
				return false, err
			}
			if ok {
				return false, nil
			}
		}
	}
	if cf.not != nil {
		ok, err := cf.not.matchJSONElement(elemRaw, elemDT)
		if err != nil {
			return false, err
		}
		if ok {
			return false, nil
		}
	}
	return true, nil
}

func (p *compiledFieldPredicate) matchRegexBytes(b []byte) bool {
	if p.hasRegexLiteralPrefix {
		return bytes.HasPrefix(b, p.regexLiteralPrefix)
	}
	return p.re != nil && p.re.Match(b)
}

func jsonStringMatchesRegexPred(raw []byte, p *compiledFieldPredicate) bool {
	if bytes.IndexByte(raw, '\\') < 0 {
		return p.matchRegexBytes(raw)
	}
	var stackBuf [128]byte
	unesc, err := jsonparser.Unescape(raw, stackBuf[:0])
	if err != nil {
		return false
	}
	return p.matchRegexBytes(unesc)
}

func jsonNumericModMatch(raw []byte, divisor, remainder int64) bool {
	if iv, ok := parseInt64Bytes(raw); ok {
		return iv%divisor == remainder
	}
	fv, err := parseFloat64Bytes(raw)
	if err != nil {
		return false
	}
	tr := math.Trunc(fv)
	if tr < -9223372036854775808.0 || tr >= 9223372036854775808.0 {
		return false
	}
	return int64(tr)%divisor == remainder
}

func compareJSONStringWithFieldValue(raw []byte, hasEsc bool, target FieldValue) (int, bool) {
	if target.Kind == FieldValueRawBSON {
		norm, ok := normalizeScalarFieldValue(target)
		if !ok {
			return 0, false
		}
		target = norm
	}
	if target.Kind != FieldValueString {
		return 0, false
	}
	if !hasEsc {
		return compareBytesString(raw, target.Str), true
	}
	var stackBuf [128]byte
	unesc, err := jsonparser.Unescape(raw, stackBuf[:0])
	if err != nil {
		return 0, false
	}
	return compareBytesString(unesc, target.Str), true
}

func (p *compiledFieldPredicate) matchJSONStringValueFast(raw []byte, hasEsc bool) (bool, error) {
	switch p.op {
	case FilterOpEq:
		cmp, ok := compareJSONStringWithFieldValue(raw, hasEsc, p.value)
		return ok && cmp == 0, nil
	case FilterOpNe:
		cmp, ok := compareJSONStringWithFieldValue(raw, hasEsc, p.value)
		return !ok || cmp != 0, nil
	case FilterOpGt:
		cmp, ok := compareJSONStringWithFieldValue(raw, hasEsc, p.value)
		return ok && cmp > 0, nil
	case FilterOpGte:
		cmp, ok := compareJSONStringWithFieldValue(raw, hasEsc, p.value)
		return ok && cmp >= 0, nil
	case FilterOpLt:
		cmp, ok := compareJSONStringWithFieldValue(raw, hasEsc, p.value)
		return ok && cmp < 0, nil
	case FilterOpLte:
		cmp, ok := compareJSONStringWithFieldValue(raw, hasEsc, p.value)
		return ok && cmp <= 0, nil
	case FilterOpIn:
		for _, candidate := range p.values {
			cmp, ok := compareJSONStringWithFieldValue(raw, hasEsc, candidate)
			if ok && cmp == 0 {
				return true, nil
			}
		}
		return false, nil
	case FilterOpNin:
		for _, candidate := range p.values {
			cmp, ok := compareJSONStringWithFieldValue(raw, hasEsc, candidate)
			if ok && cmp == 0 {
				return false, nil
			}
		}
		return true, nil
	case FilterOpRegex:
		if !hasEsc {
			return p.matchRegexBytes(raw), nil
		}
		return jsonStringMatchesRegexPred(raw, p), nil
	case FilterOpExists:
		return p.existsVal, nil
	case FilterOpType:
		return (filterTypeString & p.typeMask) != 0, nil
	default:
		return p.matchJSONValue(raw, jsonparser.String)
	}
}

func compareJSONScalarWithFieldValue(raw []byte, dt jsonparser.ValueType, target FieldValue) (int, bool) {
	switch dt {
	case jsonparser.String:
		return compareJSONStringWithFieldValue(raw, bytes.IndexByte(raw, '\\') >= 0, target)
	case jsonparser.Number:
		if target.Kind == FieldValueInt64 || target.Kind == FieldValueInt32 {
			if iv, ok := parseInt64Bytes(raw); ok {
				if iv < target.Int64 {
					return -1, true
				}
				if iv > target.Int64 {
					return 1, true
				}
				return 0, true
			}
		}
	case jsonparser.Boolean:
		if target.Kind == FieldValueBool {
			var b bool
			if len(raw) == 4 && raw[0] == 't' {
				b = true
			} else if len(raw) == 5 && raw[0] == 'f' {
				b = false
			} else {
				goto generic
			}
			if b == target.Bool {
				return 0, true
			}
			if !b {
				return -1, true
			}
			return 1, true
		}
	case jsonparser.Null:
		if target.Kind == FieldValueNull {
			return 0, true
		}
		if target.Kind != FieldValueRawBSON {
			return 0, false
		}
	}
generic:
	fv, ok := jsonRawToFieldValue(raw, dt)
	if !ok {
		return 0, false
	}
	fvRank, fvRankOK := fieldValueBSONRankOf(fv)
	tRank, tRankOK := fieldValueBSONRankOf(target)
	if !fvRankOK || !tRankOK || fvRank != tRank {
		return 0, false
	}
	return compareFieldValues(fv, target), true
}

func (p *compiledFieldPredicate) matchJSONScalar(raw []byte, dt jsonparser.ValueType) (bool, error) {
	switch p.op {
	case FilterOpEq:
		cmp, ok := compareJSONScalarWithFieldValue(raw, dt, p.value)
		return ok && cmp == 0, nil
	case FilterOpNe:
		cmp, ok := compareJSONScalarWithFieldValue(raw, dt, p.value)
		return !ok || cmp != 0, nil
	case FilterOpGt:
		cmp, ok := compareJSONScalarWithFieldValue(raw, dt, p.value)
		return ok && cmp > 0, nil
	case FilterOpGte:
		cmp, ok := compareJSONScalarWithFieldValue(raw, dt, p.value)
		return ok && cmp >= 0, nil
	case FilterOpLt:
		cmp, ok := compareJSONScalarWithFieldValue(raw, dt, p.value)
		return ok && cmp < 0, nil
	case FilterOpLte:
		cmp, ok := compareJSONScalarWithFieldValue(raw, dt, p.value)
		return ok && cmp <= 0, nil
	case FilterOpIn:
		for _, candidate := range p.values {
			cmp, ok := compareJSONScalarWithFieldValue(raw, dt, candidate)
			if ok && cmp == 0 {
				return true, nil
			}
		}
		return false, nil
	case FilterOpNin:
		for _, candidate := range p.values {
			cmp, ok := compareJSONScalarWithFieldValue(raw, dt, candidate)
			if ok && cmp == 0 {
				return false, nil
			}
		}
		return true, nil
	case FilterOpRegex:
		if dt != jsonparser.String {
			return false, nil
		}
		return jsonStringMatchesRegexPred(raw, p), nil
	case FilterOpMod:
		if dt != jsonparser.Number {
			return false, nil
		}
		return jsonNumericModMatch(raw, p.modDivisor, p.modRemainder), nil
	case FilterOpType:
		return (jsonValueToFilterTypeMask(raw, dt) & p.typeMask) != 0, nil
	default:
		return false, fmt.Errorf("collections: unsupported filter op %d", p.op)
	}
}

func (p *compiledFieldPredicate) matchJSONValue(raw []byte, dt jsonparser.ValueType) (bool, error) {
	switch p.op {
	case FilterOpExists:
		return p.existsVal, nil
	case FilterOpSize:
		if dt != jsonparser.Array {
			return false, nil
		}
		if pos, ok := startJSONArrayScan(raw); ok {
			count := 0
			valid := true
			for {
				_, _, nextPos, done, elemOK := nextJSONArrayElement(raw, pos)
				if !elemOK {
					valid = false
					break
				}
				if done {
					break
				}
				count++
				if count > p.sizeVal {
					return false, nil
				}
				pos = nextPos
			}
			if valid {
				return count == p.sizeVal, nil
			}
		}
		count := 0
		_, err := jsonparser.ArrayEach(raw, func(_ []byte, _ jsonparser.ValueType, _ int, _ error) {
			count++
		})
		if err != nil {
			return false, err
		}
		return count == p.sizeVal, nil
	case FilterOpElemMatch:
		if dt != jsonparser.Array {
			return false, nil
		}
		pos := filterSkipJSONWhitespace(raw, 0)
		if pos < len(raw) && raw[pos] == '[' {
			if m, handled, err := p.elemMatch.matchJSONElemMatchArrayAt(raw, pos); handled {
				return m, err
			}
		}
		matched := false
		var matchErr error
		_, err := jsonparser.ArrayEach(raw, func(elRaw []byte, elDT jsonparser.ValueType, _ int, _ error) {
			if matched || matchErr != nil {
				return
			}
			ok, err := p.elemMatch.matchJSONElement(elRaw, elDT)
			if err != nil {
				matchErr = err
				return
			}
			if ok {
				matched = true
			}
		})
		if matchErr != nil {
			return false, matchErr
		}
		if err != nil {
			return false, err
		}
		return matched, nil
	case FilterOpAll:
		if len(p.values) == 0 {
			return false, nil
		}
		if dt != jsonparser.Array {
			if len(p.values) == 1 {
				cmp, ok := compareJSONScalarWithFieldValue(raw, dt, p.values[0])
				return ok && cmp == 0, nil
			}
			return false, nil
		}
		if len(p.values) <= 64 {
			if pos, ok := startJSONArrayScan(raw); ok {
				var wantMask uint64
				if len(p.values) == 64 {
					wantMask = ^uint64(0)
				} else {
					wantMask = (uint64(1) << uint(len(p.values))) - 1
				}
				var foundMask uint64
				valid := true
				for {
					elRaw, elDT, nextPos, done, elemOK := nextJSONArrayElement(raw, pos)
					if !elemOK {
						valid = false
						break
					}
					if done {
						break
					}
					for rem := wantMask &^ foundMask; rem != 0; {
						idx := bits.TrailingZeros64(rem)
						rem &= rem - 1
						cmp, eqOK := compareJSONScalarWithFieldValue(elRaw, elDT, p.values[idx])
						if eqOK && cmp == 0 {
							foundMask |= uint64(1) << uint(idx)
						}
					}
					if foundMask == wantMask {
						return true, nil
					}
					pos = nextPos
				}
				if valid {
					return foundMask == wantMask, nil
				}
			}
		}
		for _, target := range p.values {
			found := false
			_, err := jsonparser.ArrayEach(raw, func(elRaw []byte, elDT jsonparser.ValueType, _ int, _ error) {
				if found {
					return
				}
				cmp, ok := compareJSONScalarWithFieldValue(elRaw, elDT, target)
				if ok && cmp == 0 {
					found = true
				}
			})
			if err != nil {
				return false, err
			}
			if !found {
				return false, nil
			}
		}
		return true, nil
	case FilterOpType:
		if (jsonValueToFilterTypeMask(raw, dt) & p.typeMask) != 0 {
			return true, nil
		}
		if dt != jsonparser.Array {
			return false, nil
		}
		if pos, ok := startJSONArrayScan(raw); ok {
			valid := true
			for {
				elRaw, elDT, nextPos, done, elemOK := nextJSONArrayElement(raw, pos)
				if !elemOK {
					valid = false
					break
				}
				if done {
					return false, nil
				}
				if (jsonValueToFilterTypeMask(elRaw, elDT) & p.typeMask) != 0 {
					return true, nil
				}
				pos = nextPos
			}
			if valid {
				return false, nil
			}
		}
		matched := false
		_, err := jsonparser.ArrayEach(raw, func(elRaw []byte, elDT jsonparser.ValueType, _ int, _ error) {
			if matched {
				return
			}
			if (jsonValueToFilterTypeMask(elRaw, elDT) & p.typeMask) != 0 {
				matched = true
			}
		})
		if err != nil {
			return false, err
		}
		return matched, nil
	case FilterOpNe:
		if dt != jsonparser.Array {
			return p.matchJSONScalar(raw, dt)
		}
		if pos, ok := startJSONArrayScan(raw); ok {
			valid := true
			for {
				elRaw, elDT, nextPos, done, elemOK := nextJSONArrayElement(raw, pos)
				if !elemOK {
					valid = false
					break
				}
				if done {
					return true, nil
				}
				cmp, eqOK := compareJSONScalarWithFieldValue(elRaw, elDT, p.value)
				if eqOK && cmp == 0 {
					return false, nil
				}
				pos = nextPos
			}
			if valid {
				return true, nil
			}
		}
		hasEq := false
		_, err := jsonparser.ArrayEach(raw, func(elRaw []byte, elDT jsonparser.ValueType, _ int, _ error) {
			if hasEq {
				return
			}
			cmp, ok := compareJSONScalarWithFieldValue(elRaw, elDT, p.value)
			if ok && cmp == 0 {
				hasEq = true
			}
		})
		if err != nil {
			return false, err
		}
		return !hasEq, nil
	case FilterOpNin:
		if dt != jsonparser.Array {
			return p.matchJSONScalar(raw, dt)
		}
		if pos, ok := startJSONArrayScan(raw); ok {
			valid := true
			for {
				elRaw, elDT, nextPos, done, elemOK := nextJSONArrayElement(raw, pos)
				if !elemOK {
					valid = false
					break
				}
				if done {
					return true, nil
				}
				for _, candidate := range p.values {
					cmp, eqOK := compareJSONScalarWithFieldValue(elRaw, elDT, candidate)
					if eqOK && cmp == 0 {
						return false, nil
					}
				}
				pos = nextPos
			}
			if valid {
				return true, nil
			}
		}
		hasIn := false
		_, err := jsonparser.ArrayEach(raw, func(elRaw []byte, elDT jsonparser.ValueType, _ int, _ error) {
			if hasIn {
				return
			}
			for _, candidate := range p.values {
				cmp, ok := compareJSONScalarWithFieldValue(elRaw, elDT, candidate)
				if ok && cmp == 0 {
					hasIn = true
					return
				}
			}
		})
		if err != nil {
			return false, err
		}
		return !hasIn, nil
	default:
		if dt != jsonparser.Array {
			return p.matchJSONScalar(raw, dt)
		}
		if pos, ok := startJSONArrayScan(raw); ok {
			valid := true
			for {
				elRaw, elDT, nextPos, done, elemOK := nextJSONArrayElement(raw, pos)
				if !elemOK {
					valid = false
					break
				}
				if done {
					return false, nil
				}
				m, err := p.matchJSONScalar(elRaw, elDT)
				if err != nil {
					return false, err
				}
				if m {
					return true, nil
				}
				pos = nextPos
			}
			if valid {
				return false, nil
			}
		}
		matched := false
		var matchErr error
		_, err := jsonparser.ArrayEach(raw, func(elRaw []byte, elDT jsonparser.ValueType, _ int, _ error) {
			if matched || matchErr != nil {
				return
			}
			ok, err := p.matchJSONScalar(elRaw, elDT)
			if err != nil {
				matchErr = err
				return
			}
			if ok {
				matched = true
			}
		})
		if matchErr != nil {
			return false, matchErr
		}
		if err != nil {
			return false, err
		}
		return matched, nil
	}
}

func matchCompiledStoredDocumentFilter(format DocumentFormat, current []byte, compiled *compiledDocumentFilter, mat *StoredDocumentJSONMaterializer, jsonScratch *[]byte) (bool, error) {
	if compiled == nil {
		return true, nil
	}
	switch format {
	case DocumentFormatBSON:
		return compiled.matchBSON(bsoncore.Document(current))
	case DocumentFormatTemplateV1:
		if mat == nil {
			return false, errors.New("collections: missing template-v1 materializer")
		}
		if mat.columnReconstructed && !hasTemplateV1Magic(current, templateV1StoredMagic) {
			return compiled.matchJSON(current)
		}
		if hasTemplateV1Magic(current, templateV1StoredMagic) {
			if mat.nativeRead != nil {
				root, err := parseTemplateV1StoredDocument(current)
				if err != nil {
					return false, err
				}
				return compiled.matchTemplateV1NativeRead(mat.nativeRead, root)
			}
			if mat.templateResolver != nil {
				endForegroundRead := noCollectionForegroundReadEnd
				if mat.beginForegroundRead != nil {
					endForegroundRead = mat.beginForegroundRead()
				}
				defer endForegroundRead()
				root, err := parseTemplateV1StoredDocument(current)
				if err != nil {
					return false, err
				}
				return compiled.matchTemplateV1(root, mat.templateResolver)
			}
		}
		raw, err := mat.MaterializeJSONInto((*jsonScratch)[:0], current)
		if err != nil {
			return false, err
		}
		*jsonScratch = raw
		return compiled.matchJSON(raw)
	default:
		return compiled.matchJSON(current)
	}
}
