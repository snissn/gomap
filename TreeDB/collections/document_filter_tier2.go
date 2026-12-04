package collections

import (
	"bytes"
	"container/list"
	"errors"
	"fmt"
	"math"
	"regexp"
	"regexp/syntax"
	"strings"
	"sync"

	"github.com/buger/jsonparser"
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

// extractAnchoredRegexPrefix extracts a sound [lower, upper) byte-prefix range
// for case-sensitive anchored $regex predicates (e.g. "^foo.*", "^foo[0-9]+", "^foo?").
func extractAnchoredRegexPrefix(pattern, options string) (lower string, upper string, hasUpper bool, ok bool) {
	if strings.ContainsAny(options, "im") {
		return "", "", false, false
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
	field        string
	inlineSegs   [4]string
	inlineSegLen uint8
	segs         []string
	op           FilterOp
	value        FieldValue
	values       []FieldValue
	existsVal    bool
	sizeVal      int
	typeMask     filterTypeMask
	re           *regexp.Regexp
	elemMatch    *compiledDocumentFilter
	modDivisor   int64
	modRemainder int64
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

type compiledDocumentFilter struct {
	predicates       []compiledFieldPredicate
	or               []*compiledDocumentFilter
	nor              []*compiledDocumentFilter
	not              *compiledDocumentFilter
	requiresDocument bool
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
			case FilterOpExists:
				if src.Value.Kind != FieldValueBool {
					return nil, fmt.Errorf("collections: $exists predicate[%d] requires bool operand", i)
				}
				dst.existsVal = src.Value.Bool
			case FilterOpRegex:
				if src.Value.Kind != FieldValueString {
					return nil, fmt.Errorf("collections: $regex predicate[%d] requires string pattern", i)
				}
				re, err := compileFilterRegex(src.Value.Str, src.RegexOptions)
				if err != nil {
					return nil, err
				}
				dst.re = re
			case FilterOpElemMatch:
				if src.ElemMatch == nil {
					return nil, fmt.Errorf("collections: $elemMatch predicate[%d] requires non-nil sub-filter", i)
				}
				sub, err := compileDocumentFilterDepth(*src.ElemMatch, depth+1, true)
				if err != nil {
					return nil, err
				}
				dst.elemMatch = sub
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

func (cf *compiledDocumentFilter) matchBSON(doc bsoncore.Document) (bool, error) {
	for i := range cf.predicates {
		p := &cf.predicates[i]
		val, found := lookupBSONPathSegs(doc, p.pathSegments())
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

func lookupBSONPathSegs(doc bsoncore.Document, segs []string) (bsoncore.Value, bool) {
	if len(segs) == 0 {
		return bsoncore.Value{}, false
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
		return ok && p.re.Match(b), nil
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
		count := 0
		if err := iterateBSONArray(val.Data, func(_ bsoncore.Value) (bool, error) {
			count++
			return count <= p.sizeVal, nil
		}); err != nil {
			return false, err
		}
		return count == p.sizeVal, nil
	case FilterOpElemMatch:
		if val.Type != bsoncore.TypeArray {
			return false, nil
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

func (cf *compiledDocumentFilter) matchJSON(raw []byte) (bool, error) {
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

func jsonStringMatchesRegex(raw []byte, re *regexp.Regexp) bool {
	if bytes.IndexByte(raw, '\\') < 0 {
		return re.Match(raw)
	}
	var stackBuf [128]byte
	unesc, err := jsonparser.Unescape(raw, stackBuf[:0])
	if err != nil {
		return false
	}
	return re.Match(unesc)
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

func compareJSONScalarWithFieldValue(raw []byte, dt jsonparser.ValueType, target FieldValue) (int, bool) {
	if dt == jsonparser.String {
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
		if bytes.IndexByte(raw, '\\') < 0 {
			return compareBytesString(raw, target.Str), true
		}
		var stackBuf [128]byte
		unesc, err := jsonparser.Unescape(raw, stackBuf[:0])
		if err != nil {
			return 0, false
		}
		return compareBytesString(unesc, target.Str), true
	}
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
		return jsonStringMatchesRegex(raw, p.re), nil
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
