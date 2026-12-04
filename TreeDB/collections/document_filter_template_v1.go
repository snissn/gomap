package collections

import (
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"unicode/utf8"

	"github.com/buger/jsonparser"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
)

const templateV1MaxExactFloat64Int = 1 << 53

// templateV1LookupCache is a stack-allocated 2-slot cache of resolved templates
// passed by pointer through direct TD1D filter evaluation. Slot 0 keeps the
// root document template hot while slot 1 caches the most recent nested object
// template (for example, repeated $elemMatch element objects) with zero heap
// allocations.
type templateV1LookupCache struct {
	id0      uint64
	tpl0     *templateV1Template
	invalid0 bool
	id1      uint64
	tpl1     *templateV1Template
	invalid1 bool
	admit    func(uint64) error
}

func (c *templateV1LookupCache) admitBytes(n int) error {
	if c == nil || c.admit == nil || n <= 0 {
		return nil
	}
	return c.admit(memtable.COWAllocationCharge(uint64(n)))
}

func templateV1HasInvalidUTF8Field(fields []string) bool {
	for _, f := range fields {
		if !utf8.ValidString(f) {
			return true
		}
	}
	return false
}

func (c *templateV1LookupCache) lookup(id uint64, resolver templateV1Resolver) (*templateV1Template, error) {
	tpl, _, err := c.lookupWithFlags(id, resolver)
	return tpl, err
}

func (c *templateV1LookupCache) lookupWithFlags(id uint64, resolver templateV1Resolver) (*templateV1Template, bool, error) {
	if c != nil {
		if c.tpl0 != nil && c.id0 == id {
			return c.tpl0, c.invalid0, nil
		}
		if c.tpl1 != nil && c.id1 == id {
			return c.tpl1, c.invalid1, nil
		}
	}
	if resolver == nil {
		return nil, false, errTemplateV1MissingResolver
	}
	tpl, err := resolver.lookupTemplateV1(id)
	if err != nil {
		return nil, false, err
	}
	hasInvalid := templateV1HasInvalidUTF8Field(tpl.fields)
	if c != nil {
		if c.tpl0 == nil {
			c.id0 = id
			c.tpl0 = tpl
			c.invalid0 = hasInvalid
		} else {
			c.id1 = id
			c.tpl1 = tpl
			c.invalid1 = hasInvalid
		}
	}
	return tpl, hasInvalid, nil
}

func (cf *compiledDocumentFilter) matchTemplateV1(root templateV1ObjectRef, resolver templateV1Resolver) (bool, error) {
	var cache templateV1LookupCache
	return cf.matchTemplateV1Cached(root, resolver, &cache)
}

func (cf *compiledDocumentFilter) matchTemplateV1NativeRead(r *NativeJSONRead, root templateV1ObjectRef) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.capture == nil || r.closing || r.failure != nil {
		return false, backenddb.ErrClosed
	}
	lease, err := r.capture.NativeAllocator().AdmitNativeBytes(0)
	if err != nil {
		return false, err
	}
	defer lease.Close()
	var charge uint64
	admit := func(n uint64) error {
		if n > ^uint64(0)-charge {
			return memtable.ErrCOWCapacity
		}
		if err := lease.Resize(charge + n); err != nil {
			return err
		}
		charge += n
		return nil
	}
	cache := templateV1LookupCache{admit: admit}
	wrapped := &nativeCachedTemplateResolver{read: r, admit: admit}
	return cf.matchTemplateV1Cached(root, wrapped, &cache)
}

func (cf *compiledDocumentFilter) matchTemplateV1Cached(root templateV1ObjectRef, resolver templateV1Resolver, cache *templateV1LookupCache) (bool, error) {
	for i := range cf.predicates {
		p := &cf.predicates[i]
		val, found, err := lookupTemplateV1PathSegs(root, p.pathSegments(), resolver, cache)
		if err != nil {
			return false, err
		}
		if !found {
			if !p.matchesMissingField() {
				return false, nil
			}
			continue
		}
		ok, err := p.matchTemplateV1Value(val, resolver, cache)
		if err != nil || !ok {
			return false, err
		}
	}
	if len(cf.or) > 0 {
		matchedAny := false
		for _, sub := range cf.or {
			ok, err := sub.matchTemplateV1Cached(root, resolver, cache)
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
			ok, err := sub.matchTemplateV1Cached(root, resolver, cache)
			if err != nil {
				return false, err
			}
			if ok {
				return false, nil
			}
		}
	}
	if cf.not != nil {
		ok, err := cf.not.matchTemplateV1Cached(root, resolver, cache)
		if err != nil {
			return false, err
		}
		if ok {
			return false, nil
		}
	}
	return true, nil
}

func (cf *compiledDocumentFilter) matchTemplateV1Element(elemRaw []byte, resolver templateV1Resolver, cache *templateV1LookupCache) (bool, error) {
	isObj := len(elemRaw) > 0 && (elemRaw[0] == templateV1KindObject || elemRaw[0] == templateV1KindSlottedObject)
	if cf.requiresDocument && !isObj {
		return false, nil
	}
	var obj templateV1ObjectRef
	objParsed := false
	for i := range cf.predicates {
		p := &cf.predicates[i]
		if p.field == "" {
			ok, err := p.matchTemplateV1Value(elemRaw, resolver, cache)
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
		if !objParsed {
			var err error
			obj, err = templateV1ObjectValue(elemRaw)
			if err != nil {
				return false, err
			}
			objParsed = true
		}
		val, found, err := lookupTemplateV1PathSegs(obj, p.pathSegments(), resolver, cache)
		if err != nil {
			return false, err
		}
		if !found {
			if !p.matchesMissingField() {
				return false, nil
			}
			continue
		}
		ok, err := p.matchTemplateV1Value(val, resolver, cache)
		if err != nil || !ok {
			return false, err
		}
	}
	if len(cf.or) > 0 {
		matchedAny := false
		for _, sub := range cf.or {
			ok, err := sub.matchTemplateV1Element(elemRaw, resolver, cache)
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
			ok, err := sub.matchTemplateV1Element(elemRaw, resolver, cache)
			if err != nil {
				return false, err
			}
			if ok {
				return false, nil
			}
		}
	}
	if cf.not != nil {
		ok, err := cf.not.matchTemplateV1Element(elemRaw, resolver, cache)
		if err != nil {
			return false, err
		}
		if ok {
			return false, nil
		}
	}
	return true, nil
}

func lookupTemplateV1ObjectField(obj templateV1ObjectRef, field string, resolver templateV1Resolver, cache *templateV1LookupCache) ([]byte, bool, error) {
	tpl, hasInvalidUTF8, err := cache.lookupWithFlags(obj.templateID, resolver)
	if err != nil {
		return nil, false, err
	}
	var ord int
	if !hasInvalidUTF8 {
		ord = sort.SearchStrings(tpl.fields, field)
		if ord >= len(tpl.fields) || tpl.fields[ord] != field {
			return nil, false, nil
		}
	} else {
		ord = -1
		if utf8.ValidString(field) {
			for i, candidate := range tpl.fields {
				if utf8.ValidString(candidate) {
					if candidate == field {
						ord = i
						break
					}
					continue
				}
				norm, normErr := normalizeTemplateV1UTF8String(candidate, cache)
				if normErr != nil {
					return nil, false, normErr
				}
				if compareBytesToString(norm, field) == 0 {
					ord = i
					break
				}
			}
		}
		if ord < 0 {
			return nil, false, nil
		}
	}
	if obj.slotted {
		table, fieldValues, err := td1sSplitSlottedBody(obj.values, obj.wide, len(tpl.fields))
		if err != nil {
			return nil, false, err
		}
		start, end, err := td1sSlotRange(table, fieldValues, obj.wide, len(tpl.fields), ord)
		if err != nil {
			return nil, false, err
		}
		return fieldValues[start:end:end], true, nil
	}
	pos := 0
	for i := 0; i <= ord; i++ {
		start := pos
		if err := skipTemplateV1ValueCached(obj.values, &pos, resolver, cache); err != nil {
			return nil, false, err
		}
		if i == ord {
			return obj.values[start:pos:pos], true, nil
		}
	}
	return nil, false, nil
}

func parseTemplateV1BracketArrayIndex(seg string) (uint64, bool) {
	if len(seg) < 3 || seg[0] != '[' || seg[len(seg)-1] != ']' {
		return 0, false
	}
	idx, err := strconv.Atoi(seg[1 : len(seg)-1])
	if err != nil || idx < 0 {
		return 0, false
	}
	return uint64(idx), true
}

func lookupTemplateV1PathSegs(root templateV1ObjectRef, segs []string, resolver templateV1Resolver, cache *templateV1LookupCache) ([]byte, bool, error) {
	if len(segs) == 0 {
		return nil, false, nil
	}
	val, found, err := lookupTemplateV1ObjectField(root, segs[0], resolver, cache)
	if err != nil || !found {
		return nil, found, err
	}
	for i := 1; i < len(segs); i++ {
		if len(val) == 0 {
			return nil, false, errors.New("collections: malformed template-v1 value")
		}
		switch val[0] {
		case templateV1KindObject, templateV1KindSlottedObject:
			obj, err := templateV1ObjectValue(val)
			if err != nil {
				return nil, false, err
			}
			val, found, err = lookupTemplateV1ObjectField(obj, segs[i], resolver, cache)
			if err != nil || !found {
				return nil, found, err
			}
		case templateV1KindArray:
			idx, ok := parseTemplateV1BracketArrayIndex(segs[i])
			if !ok {
				return nil, false, nil
			}
			count, pos, err := readTemplateV1ArrayHeader(val)
			if err != nil {
				return nil, false, err
			}
			if idx >= count {
				return nil, false, nil
			}
			var elemStart int
			for j := uint64(0); j <= idx; j++ {
				elemStart = pos
				if err := skipTemplateV1ValueCached(val, &pos, resolver, cache); err != nil {
					return nil, false, err
				}
			}
			val = val[elemStart:pos:pos]
		default:
			return nil, false, nil
		}
	}
	return val, true, nil
}

func readTemplateV1ArrayHeader(raw []byte) (count uint64, pos int, err error) {
	if len(raw) < 2 || raw[0] != templateV1KindArray {
		return 0, 0, errors.New("collections: malformed template-v1 array")
	}
	pos = 1
	if raw[1] < 0x80 {
		count = uint64(raw[1])
		pos = 2
	} else {
		count, err = readTemplateV1Uvarint(raw, &pos)
		if err != nil {
			return 0, 0, err
		}
	}
	if err := validateTemplateV1ArrayCount(raw, &pos, count); err != nil {
		return 0, 0, err
	}
	return count, pos, nil
}

func readTemplateV1LengthPrefixedPayload(raw []byte) ([]byte, error) {
	if len(raw) < 2 {
		return nil, errors.New("collections: malformed template-v1 string")
	}
	pos := 1
	var n uint64
	if raw[1] < 0x80 {
		n = uint64(raw[1])
		pos = 2
	} else {
		var err error
		n, err = readTemplateV1Uvarint(raw, &pos)
		if err != nil {
			return nil, err
		}
	}
	if n > uint64(len(raw)-pos) || pos+int(n) != len(raw) {
		return nil, errors.New("collections: malformed template-v1 string")
	}
	return raw[pos:], nil
}

func skipTemplateV1ValueCached(raw []byte, pos *int, resolver templateV1Resolver, cache *templateV1LookupCache) error {
	if pos == nil || *pos >= len(raw) {
		return errors.New("collections: malformed template-v1 value")
	}
	p := *pos
	kind := raw[p]
	p++
	switch kind {
	case templateV1KindNull, templateV1KindFalse, templateV1KindTrue:
		*pos = p
		return nil
	case templateV1KindFloat64, templateV1KindInt64, templateV1KindUint64:
		if len(raw)-p < 8 {
			return errors.New("collections: malformed template-v1 number")
		}
		*pos = p + 8
		return nil
	case templateV1KindJSONNumber:
		*pos = p
		_, err := readTemplateV1JSONNumberBytes(raw, pos)
		return err
	case templateV1KindString, templateV1KindBytes:
		var n uint64
		if p < len(raw) && raw[p] < 0x80 {
			n = uint64(raw[p])
			p++
		} else {
			*pos = p
			var err error
			n, err = readTemplateV1Uvarint(raw, pos)
			if err != nil {
				return err
			}
			p = *pos
		}
		if n > uint64(len(raw)-p) {
			return errors.New("collections: malformed template-v1 string")
		}
		*pos = p + int(n)
		return nil
	case templateV1KindArray:
		var count uint64
		if p < len(raw) && raw[p] < 0x80 {
			count = uint64(raw[p])
			p++
			*pos = p
		} else {
			*pos = p
			var err error
			count, err = readTemplateV1Uvarint(raw, pos)
			if err != nil {
				return err
			}
		}
		if err := validateTemplateV1ArrayCount(raw, pos, count); err != nil {
			return err
		}
		for i := uint64(0); i < count; i++ {
			if err := skipTemplateV1ValueCached(raw, pos, resolver, cache); err != nil {
				return err
			}
		}
		return nil
	case templateV1KindObject:
		var id uint64
		if p < len(raw) && raw[p] > 0 && raw[p] < 0x80 {
			id = uint64(raw[p])
			p++
			*pos = p
		} else {
			*pos = p
			var err error
			id, err = readTemplateV1TemplateID(raw, pos)
			if err != nil {
				return fmt.Errorf("collections: malformed template-v1 object: %w", err)
			}
		}
		tpl, err := cache.lookup(id, resolver)
		if err != nil {
			return err
		}
		for range tpl.fields {
			if err := skipTemplateV1ValueCached(raw, pos, resolver, cache); err != nil {
				return err
			}
		}
		return nil
	case templateV1KindSlottedObject:
		*pos = p
		_, err := td1sReadStoredSlottedObject(raw, pos)
		return err
	default:
		return fmt.Errorf("collections: unknown template-v1 value kind %d", kind)
	}
}

func compareBytesToString(b []byte, s string) int {
	n := len(b)
	if len(s) < n {
		n = len(s)
	}
	for i := 0; i < n; i++ {
		if b[i] != s[i] {
			if b[i] < s[i] {
				return -1
			}
			return 1
		}
	}
	if len(b) < len(s) {
		return -1
	}
	if len(b) > len(s) {
		return 1
	}
	return 0
}

func compareTemplateV1FieldValue(fv FieldValue, target FieldValue) (int, bool) {
	fvRank, fvRankOK := fieldValueBSONRankOf(fv)
	tRank, tRankOK := fieldValueBSONRankOf(target)
	if !fvRankOK || !tRankOK || fvRank != tRank {
		return 0, false
	}
	return compareFieldValues(fv, target), true
}

func compareTemplateV1StringBytesWithFieldValue(strBytes []byte, target FieldValue) (int, bool) {
	if target.Kind == FieldValueString {
		return compareBytesToString(strBytes, target.Str), true
	}
	norm, ok := normalizeScalarFieldValue(target)
	if !ok || norm.Kind != FieldValueString {
		return 0, false
	}
	return compareBytesToString(strBytes, norm.Str), true
}

func normalizeTemplateV1UTF8Bytes(raw []byte, cache *templateV1LookupCache) ([]byte, error) {
	if utf8.Valid(raw) {
		return raw, nil
	}
	// Match appendJSONQuotedBytes: each invalid UTF-8 byte (RuneError with size 1)
	// becomes one U+FFFD replacement character (3 bytes, +2 bytes delta).
	outLen := len(raw)
	for i := 0; i < len(raw); {
		if raw[i] < utf8.RuneSelf {
			i++
			continue
		}
		c, size := utf8.DecodeRune(raw[i:])
		if c == utf8.RuneError && size == 1 {
			outLen += 2
			i++
			continue
		}
		i += size
	}
	if err := cache.admitBytes(outLen); err != nil {
		return nil, err
	}
	out := make([]byte, 0, outLen)
	start := 0
	for i := 0; i < len(raw); {
		if raw[i] < utf8.RuneSelf {
			i++
			continue
		}
		c, size := utf8.DecodeRune(raw[i:])
		if c == utf8.RuneError && size == 1 {
			if start < i {
				out = append(out, raw[start:i]...)
			}
			out = utf8.AppendRune(out, utf8.RuneError)
			i++
			start = i
			continue
		}
		i += size
	}
	if start < len(raw) {
		out = append(out, raw[start:]...)
	}
	return out, nil
}

func normalizeTemplateV1UTF8String(s string, cache *templateV1LookupCache) ([]byte, error) {
	outLen := len(s)
	for i := 0; i < len(s); {
		if s[i] < utf8.RuneSelf {
			i++
			continue
		}
		c, size := utf8.DecodeRuneInString(s[i:])
		if c == utf8.RuneError && size == 1 {
			outLen += 2
			i++
			continue
		}
		i += size
	}
	if err := cache.admitBytes(outLen); err != nil {
		return nil, err
	}
	out := make([]byte, 0, outLen)
	start := 0
	for i := 0; i < len(s); {
		if s[i] < utf8.RuneSelf {
			i++
			continue
		}
		c, size := utf8.DecodeRuneInString(s[i:])
		if c == utf8.RuneError && size == 1 {
			if start < i {
				out = append(out, s[start:i]...)
			}
			out = utf8.AppendRune(out, utf8.RuneError)
			i++
			start = i
			continue
		}
		i += size
	}
	if start < len(s) {
		out = append(out, s[start:]...)
	}
	return out, nil
}

func compareTemplateV1JSONNumberBytesWithFieldValue(numBytes []byte, target FieldValue) (int, bool) {
	if iv, ok := parseInt64Bytes(numBytes); ok {
		return compareTemplateV1FieldValue(FieldInt64(iv), target)
	}
	fv, err := parseFloat64Bytes(numBytes)
	if err != nil {
		return 0, false
	}
	return compareTemplateV1FieldValue(FieldFloat64(fv), target)
}

func templateV1JSONNumberBytesModMatch(numBytes []byte, divisor, remainder int64) bool {
	if iv, ok := parseInt64Bytes(numBytes); ok {
		return iv%divisor == remainder
	}
	fv, err := parseFloat64Bytes(numBytes)
	if err != nil {
		return false
	}
	tr := math.Trunc(fv)
	if tr < -9223372036854775808.0 || tr >= 9223372036854775808.0 {
		return false
	}
	return int64(tr)%divisor == remainder
}

func compareTemplateV1ScalarWithFieldValue(raw []byte, target FieldValue, cache *templateV1LookupCache) (int, bool, error) {
	if len(raw) == 0 {
		return 0, false, errors.New("collections: malformed template-v1 value")
	}
	switch raw[0] {
	case templateV1KindNull:
		cmp, ok := compareTemplateV1FieldValue(FieldNull(), target)
		return cmp, ok, nil
	case templateV1KindFalse:
		cmp, ok := compareTemplateV1FieldValue(FieldBool(false), target)
		return cmp, ok, nil
	case templateV1KindTrue:
		cmp, ok := compareTemplateV1FieldValue(FieldBool(true), target)
		return cmp, ok, nil
	case templateV1KindString:
		strBytes, err := readTemplateV1LengthPrefixedPayload(raw)
		if err != nil {
			return 0, false, err
		}
		strBytes, err = normalizeTemplateV1UTF8Bytes(strBytes, cache)
		if err != nil {
			return 0, false, err
		}
		cmp, ok := compareTemplateV1StringBytesWithFieldValue(strBytes, target)
		return cmp, ok, nil
	case templateV1KindBytes:
		payload, err := readTemplateV1LengthPrefixedPayload(raw)
		if err != nil {
			return 0, false, err
		}
		encLen := base64.StdEncoding.EncodedLen(len(payload))
		var stackBuf [128]byte
		var b64 []byte
		if encLen <= len(stackBuf) {
			b64 = stackBuf[:encLen]
		} else {
			if err := cache.admitBytes(encLen); err != nil {
				return 0, false, err
			}
			b64 = make([]byte, encLen)
		}
		base64.StdEncoding.Encode(b64, payload)
		cmp, ok := compareTemplateV1StringBytesWithFieldValue(b64, target)
		return cmp, ok, nil
	case templateV1KindInt64:
		if len(raw) != 9 {
			return 0, false, errors.New("collections: malformed template-v1 int64")
		}
		iv := int64(binary.LittleEndian.Uint64(raw[1:9]))
		cmp, ok := compareTemplateV1FieldValue(FieldInt64(iv), target)
		return cmp, ok, nil
	case templateV1KindUint64:
		if len(raw) != 9 {
			return 0, false, errors.New("collections: malformed template-v1 uint64")
		}
		uv := binary.LittleEndian.Uint64(raw[1:9])
		if uv <= math.MaxInt64 {
			cmp, ok := compareTemplateV1FieldValue(FieldInt64(int64(uv)), target)
			return cmp, ok, nil
		}
		cmp, ok := compareTemplateV1FieldValue(FieldFloat64(float64(uv)), target)
		return cmp, ok, nil
	case templateV1KindFloat64:
		if len(raw) != 9 {
			return 0, false, errors.New("collections: malformed template-v1 number")
		}
		fv := math.Float64frombits(binary.BigEndian.Uint64(raw[1:9]))
		if math.IsInf(fv, 0) || math.IsNaN(fv) {
			return 0, false, fmt.Errorf("collections: unsupported template-v1 float64 value %v", fv)
		}
		if math.Abs(fv) > templateV1MaxExactFloat64Int {
			var numBuf [64]byte
			numBytes, err := appendTemplateV1Float64JSON(numBuf[:0], fv)
			if err != nil {
				return 0, false, err
			}
			cmp, ok := compareTemplateV1JSONNumberBytesWithFieldValue(numBytes, target)
			return cmp, ok, nil
		}
		cmp, ok := compareTemplateV1FieldValue(FieldFloat64(fv), target)
		return cmp, ok, nil
	case templateV1KindJSONNumber:
		pos := 1
		numBytes, err := readTemplateV1JSONNumberBytes(raw, &pos)
		if err != nil {
			return 0, false, err
		}
		cmp, ok := compareTemplateV1JSONNumberBytesWithFieldValue(numBytes, target)
		return cmp, ok, nil
	case templateV1KindObject, templateV1KindSlottedObject, templateV1KindArray:
		return 0, false, nil
	default:
		return 0, false, fmt.Errorf("collections: unknown template-v1 value kind %d", raw[0])
	}
}

func templateV1ScalarMatchesAny(raw []byte, candidates []FieldValue, cache *templateV1LookupCache) (bool, error) {
	if len(raw) == 0 {
		return false, errors.New("collections: malformed template-v1 value")
	}
	if raw[0] == templateV1KindString {
		strBytes, err := readTemplateV1LengthPrefixedPayload(raw)
		if err != nil {
			return false, err
		}
		strBytes, err = normalizeTemplateV1UTF8Bytes(strBytes, cache)
		if err != nil {
			return false, err
		}
		for _, candidate := range candidates {
			if candidate.Kind == FieldValueString {
				if string(strBytes) == candidate.Str {
					return true, nil
				}
				continue
			}
			if cmp, ok := compareTemplateV1StringBytesWithFieldValue(strBytes, candidate); ok && cmp == 0 {
				return true, nil
			}
		}
		return false, nil
	}
	for _, candidate := range candidates {
		cmp, ok, err := compareTemplateV1ScalarWithFieldValue(raw, candidate, cache)
		if err != nil {
			return false, err
		}
		if ok && cmp == 0 {
			return true, nil
		}
	}
	return false, nil
}

func templateV1ValueToFilterTypeMask(raw []byte) (filterTypeMask, error) {
	if len(raw) == 0 {
		return 0, errors.New("collections: malformed template-v1 value")
	}
	switch raw[0] {
	case templateV1KindNull:
		return filterTypeNull, nil
	case templateV1KindFalse, templateV1KindTrue:
		return filterTypeBool, nil
	case templateV1KindString, templateV1KindBytes:
		return filterTypeString, nil
	case templateV1KindObject, templateV1KindSlottedObject:
		return filterTypeObject, nil
	case templateV1KindArray:
		return filterTypeArray, nil
	case templateV1KindInt64:
		if len(raw) != 9 {
			return 0, errors.New("collections: malformed template-v1 int64")
		}
		iv := int64(binary.LittleEndian.Uint64(raw[1:9]))
		if iv >= math.MinInt32 && iv <= math.MaxInt32 {
			return filterTypeInt, nil
		}
		return filterTypeLong, nil
	case templateV1KindUint64:
		if len(raw) != 9 {
			return 0, errors.New("collections: malformed template-v1 uint64")
		}
		uv := binary.LittleEndian.Uint64(raw[1:9])
		if uv <= math.MaxInt32 {
			return filterTypeInt, nil
		}
		if uv <= math.MaxInt64 {
			return filterTypeLong, nil
		}
		return filterTypeDouble, nil
	case templateV1KindFloat64:
		if len(raw) != 9 {
			return 0, errors.New("collections: malformed template-v1 number")
		}
		fv := math.Float64frombits(binary.BigEndian.Uint64(raw[1:9]))
		if math.IsInf(fv, 0) || math.IsNaN(fv) {
			return 0, fmt.Errorf("collections: unsupported template-v1 float64 value %v", fv)
		}
		if math.Abs(fv) > templateV1MaxExactFloat64Int {
			var numBuf [64]byte
			numBytes, err := appendTemplateV1Float64JSON(numBuf[:0], fv)
			if err != nil {
				return 0, err
			}
			return jsonValueToFilterTypeMask(numBytes, jsonparser.Number), nil
		}
		// Match appendTemplateV1Float64JSON -> jsonValueToFilterTypeMask:
		// finite integral floats in [-2^53, 2^53] format without a decimal point
		// or exponent and parse as int64 (int if within int32 range, else long).
		if math.Trunc(fv) == fv {
			iv := int64(fv)
			if iv >= math.MinInt32 && iv <= math.MaxInt32 {
				return filterTypeInt, nil
			}
			return filterTypeLong, nil
		}
		return filterTypeDouble, nil
	case templateV1KindJSONNumber:
		pos := 1
		numBytes, err := readTemplateV1JSONNumberBytes(raw, &pos)
		if err != nil {
			return 0, err
		}
		return jsonValueToFilterTypeMask(numBytes, jsonparser.Number), nil
	default:
		return 0, fmt.Errorf("collections: unknown template-v1 value kind %d", raw[0])
	}
}

func templateV1NumericModMatch(raw []byte, divisor, remainder int64) (bool, error) {
	if len(raw) == 0 {
		return false, errors.New("collections: malformed template-v1 value")
	}
	switch raw[0] {
	case templateV1KindInt64:
		if len(raw) != 9 {
			return false, errors.New("collections: malformed template-v1 int64")
		}
		iv := int64(binary.LittleEndian.Uint64(raw[1:9]))
		return iv%divisor == remainder, nil
	case templateV1KindUint64:
		if len(raw) != 9 {
			return false, errors.New("collections: malformed template-v1 uint64")
		}
		uv := binary.LittleEndian.Uint64(raw[1:9])
		if uv > math.MaxInt64 {
			return false, nil
		}
		return int64(uv)%divisor == remainder, nil
	case templateV1KindFloat64:
		if len(raw) != 9 {
			return false, errors.New("collections: malformed template-v1 number")
		}
		fv := math.Float64frombits(binary.BigEndian.Uint64(raw[1:9]))
		if math.IsInf(fv, 0) || math.IsNaN(fv) {
			return false, fmt.Errorf("collections: unsupported template-v1 float64 value %v", fv)
		}
		if math.Abs(fv) > templateV1MaxExactFloat64Int {
			var numBuf [64]byte
			numBytes, err := appendTemplateV1Float64JSON(numBuf[:0], fv)
			if err != nil {
				return false, err
			}
			return templateV1JSONNumberBytesModMatch(numBytes, divisor, remainder), nil
		}
		tr := math.Trunc(fv)
		return int64(tr)%divisor == remainder, nil
	case templateV1KindJSONNumber:
		pos := 1
		numBytes, err := readTemplateV1JSONNumberBytes(raw, &pos)
		if err != nil {
			return false, err
		}
		return templateV1JSONNumberBytesModMatch(numBytes, divisor, remainder), nil
	default:
		return false, nil
	}
}

func (p *compiledFieldPredicate) matchTemplateV1Scalar(raw []byte, cache *templateV1LookupCache) (bool, error) {
	switch p.op {
	case FilterOpEq:
		cmp, ok, err := compareTemplateV1ScalarWithFieldValue(raw, p.value, cache)
		return err == nil && ok && cmp == 0, err
	case FilterOpNe:
		cmp, ok, err := compareTemplateV1ScalarWithFieldValue(raw, p.value, cache)
		if err != nil {
			return false, err
		}
		return !ok || cmp != 0, nil
	case FilterOpGt:
		cmp, ok, err := compareTemplateV1ScalarWithFieldValue(raw, p.value, cache)
		return err == nil && ok && cmp > 0, err
	case FilterOpGte:
		cmp, ok, err := compareTemplateV1ScalarWithFieldValue(raw, p.value, cache)
		return err == nil && ok && cmp >= 0, err
	case FilterOpLt:
		cmp, ok, err := compareTemplateV1ScalarWithFieldValue(raw, p.value, cache)
		return err == nil && ok && cmp < 0, err
	case FilterOpLte:
		cmp, ok, err := compareTemplateV1ScalarWithFieldValue(raw, p.value, cache)
		return err == nil && ok && cmp <= 0, err
	case FilterOpIn:
		return templateV1ScalarMatchesAny(raw, p.values, cache)
	case FilterOpNin:
		matched, err := templateV1ScalarMatchesAny(raw, p.values, cache)
		if err != nil {
			return false, err
		}
		return !matched, nil
	case FilterOpRegex:
		if len(raw) == 0 {
			return false, errors.New("collections: malformed template-v1 value")
		}
		switch raw[0] {
		case templateV1KindString:
			strBytes, err := readTemplateV1LengthPrefixedPayload(raw)
			if err != nil {
				return false, err
			}
			strBytes, err = normalizeTemplateV1UTF8Bytes(strBytes, cache)
			if err != nil {
				return false, err
			}
			return p.re.Match(strBytes), nil
		case templateV1KindBytes:
			payload, err := readTemplateV1LengthPrefixedPayload(raw)
			if err != nil {
				return false, err
			}
			encLen := base64.StdEncoding.EncodedLen(len(payload))
			var stackBuf [128]byte
			var b64 []byte
			if encLen <= len(stackBuf) {
				b64 = stackBuf[:encLen]
			} else {
				if err := cache.admitBytes(encLen); err != nil {
					return false, err
				}
				b64 = make([]byte, encLen)
			}
			base64.StdEncoding.Encode(b64, payload)
			return p.re.Match(b64), nil
		default:
			return false, nil
		}
	case FilterOpMod:
		return templateV1NumericModMatch(raw, p.modDivisor, p.modRemainder)
	case FilterOpType:
		mask, err := templateV1ValueToFilterTypeMask(raw)
		if err != nil {
			return false, err
		}
		return (mask & p.typeMask) != 0, nil
	default:
		return false, fmt.Errorf("collections: unsupported filter op %d", p.op)
	}
}

func (p *compiledFieldPredicate) matchTemplateV1Value(raw []byte, resolver templateV1Resolver, cache *templateV1LookupCache) (bool, error) {
	if len(raw) == 0 {
		return false, errors.New("collections: malformed template-v1 value")
	}
	isArr := raw[0] == templateV1KindArray
	switch p.op {
	case FilterOpExists:
		return p.existsVal, nil
	case FilterOpSize:
		if !isArr {
			return false, nil
		}
		count, _, err := readTemplateV1ArrayHeader(raw)
		if err != nil {
			return false, err
		}
		return count == uint64(p.sizeVal), nil
	case FilterOpElemMatch:
		if !isArr {
			return false, nil
		}
		count, pos, err := readTemplateV1ArrayHeader(raw)
		if err != nil {
			return false, err
		}
		for i := uint64(0); i < count; i++ {
			start := pos
			if err := skipTemplateV1ValueCached(raw, &pos, resolver, cache); err != nil {
				return false, err
			}
			ok, err := p.elemMatch.matchTemplateV1Element(raw[start:pos:pos], resolver, cache)
			if err != nil {
				return false, err
			}
			if ok {
				return true, nil
			}
		}
		return false, nil
	case FilterOpAll:
		if len(p.values) == 0 {
			return false, nil
		}
		if !isArr {
			if len(p.values) == 1 {
				cmp, ok, err := compareTemplateV1ScalarWithFieldValue(raw, p.values[0], cache)
				return err == nil && ok && cmp == 0, err
			}
			return false, nil
		}
		count, startPos, err := readTemplateV1ArrayHeader(raw)
		if err != nil {
			return false, err
		}
		for _, target := range p.values {
			found := false
			pos := startPos
			for i := uint64(0); i < count; i++ {
				elemStart := pos
				if err := skipTemplateV1ValueCached(raw, &pos, resolver, cache); err != nil {
					return false, err
				}
				cmp, ok, err := compareTemplateV1ScalarWithFieldValue(raw[elemStart:pos:pos], target, cache)
				if err != nil {
					return false, err
				}
				if ok && cmp == 0 {
					found = true
					break
				}
			}
			if !found {
				return false, nil
			}
		}
		return true, nil
	case FilterOpType:
		mask, err := templateV1ValueToFilterTypeMask(raw)
		if err != nil {
			return false, err
		}
		if (mask & p.typeMask) != 0 {
			return true, nil
		}
		if !isArr {
			return false, nil
		}
		count, pos, err := readTemplateV1ArrayHeader(raw)
		if err != nil {
			return false, err
		}
		for i := uint64(0); i < count; i++ {
			start := pos
			if err := skipTemplateV1ValueCached(raw, &pos, resolver, cache); err != nil {
				return false, err
			}
			elMask, err := templateV1ValueToFilterTypeMask(raw[start:pos:pos])
			if err != nil {
				return false, err
			}
			if (elMask & p.typeMask) != 0 {
				return true, nil
			}
		}
		return false, nil
	case FilterOpNe:
		if !isArr {
			return p.matchTemplateV1Scalar(raw, cache)
		}
		count, pos, err := readTemplateV1ArrayHeader(raw)
		if err != nil {
			return false, err
		}
		for i := uint64(0); i < count; i++ {
			start := pos
			if err := skipTemplateV1ValueCached(raw, &pos, resolver, cache); err != nil {
				return false, err
			}
			cmp, ok, err := compareTemplateV1ScalarWithFieldValue(raw[start:pos:pos], p.value, cache)
			if err != nil {
				return false, err
			}
			if ok && cmp == 0 {
				return false, nil
			}
		}
		return true, nil
	case FilterOpNin:
		if !isArr {
			return p.matchTemplateV1Scalar(raw, cache)
		}
		count, pos, err := readTemplateV1ArrayHeader(raw)
		if err != nil {
			return false, err
		}
		for i := uint64(0); i < count; i++ {
			start := pos
			if err := skipTemplateV1ValueCached(raw, &pos, resolver, cache); err != nil {
				return false, err
			}
			matched, err := templateV1ScalarMatchesAny(raw[start:pos:pos], p.values, cache)
			if err != nil {
				return false, err
			}
			if matched {
				return false, nil
			}
		}
		return true, nil
	default:
		if !isArr {
			return p.matchTemplateV1Scalar(raw, cache)
		}
		count, pos, err := readTemplateV1ArrayHeader(raw)
		if err != nil {
			return false, err
		}
		for i := uint64(0); i < count; i++ {
			start := pos
			if err := skipTemplateV1ValueCached(raw, &pos, resolver, cache); err != nil {
				return false, err
			}
			ok, err := p.matchTemplateV1Scalar(raw[start:pos:pos], cache)
			if err != nil {
				return false, err
			}
			if ok {
				return true, nil
			}
		}
		return false, nil
	}
}
