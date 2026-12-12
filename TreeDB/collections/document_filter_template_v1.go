package collections

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/buger/jsonparser"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
)

const templateV1MaxExactFloat64Int = 1 << 53

// templateV1LookupCache is a stack-allocated 4-slot cache of resolved templates
// passed by pointer through direct TD1D filter evaluation. Slot 0 keeps the
// root document template hot while slots 1..3 cache recent nested object
// templates (for example, repeated $elemMatch element objects and nested
// sub-objects) with zero heap allocations.
type templateV1LookupCache struct {
	id0   uint64
	tpl0  *templateV1Template
	id1   uint64
	tpl1  *templateV1Template
	id2   uint64
	tpl2  *templateV1Template
	id3   uint64
	tpl3  *templateV1Template
	next  uint8
	admit func(uint64) error
}

func (c *templateV1LookupCache) admitBytes(n int) error {
	if c == nil || c.admit == nil || n <= 0 {
		return nil
	}
	return c.admit(memtable.COWAllocationCharge(uint64(n)))
}

func isASCIIString(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] >= utf8.RuneSelf {
			return false
		}
	}
	return true
}

func (c *templateV1LookupCache) lookup(id uint64, resolver templateV1Resolver) (*templateV1Template, error) {
	if c != nil {
		if c.tpl0 != nil && c.id0 == id {
			return c.tpl0, nil
		}
		if c.tpl1 != nil && c.id1 == id {
			return c.tpl1, nil
		}
		if c.tpl2 != nil && c.id2 == id {
			return c.tpl2, nil
		}
		if c.tpl3 != nil && c.id3 == id {
			return c.tpl3, nil
		}
	}
	if resolver == nil {
		return nil, errTemplateV1MissingResolver
	}
	tpl, err := resolver.lookupTemplateV1(id)
	if err != nil {
		return nil, err
	}
	if c != nil {
		if c.tpl0 == nil {
			c.id0 = id
			c.tpl0 = tpl
		} else {
			switch c.next {
			case 0:
				c.id1 = id
				c.tpl1 = tpl
				c.next = 1
			case 1:
				c.id2 = id
				c.tpl2 = tpl
				c.next = 2
			default:
				c.id3 = id
				c.tpl3 = tpl
				c.next = 0
			}
		}
	}
	return tpl, nil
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
		var (
			val   []byte
			found bool
			err   error
		)
		if p.isSingleSegment() {
			val, found, err = lookupTemplateV1ObjectField(root, p.firstSegment(), resolver, cache)
		} else {
			val, found, err = lookupTemplateV1PathSegs(root, p.pathSegments(), resolver, cache)
		}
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

func matchTemplateV1ElemPredicateValue(p *compiledFieldPredicate, val []byte, resolver templateV1Resolver, cache *templateV1LookupCache) (bool, error) {
	if !p.isSingleSegment() {
		subVal, found, err := lookupTemplateV1SubPath(val, p.pathSegments()[1:], resolver, cache)
		if err != nil {
			return false, err
		}
		if !found {
			return p.matchesMissingField(), nil
		}
		val = subVal
	}
	return p.matchTemplateV1Value(val, resolver, cache)
}

func (cf *compiledDocumentFilter) matchTemplateV1ArrayElemMatch(raw []byte, pos int, count uint64, resolver templateV1Resolver, cache *templateV1LookupCache) (bool, error) {
	const maxFastPreds = 16
	if len(cf.or) == 0 && len(cf.nor) == 0 && cf.not == nil && len(cf.predicates) > 0 {
		allField := true
		allScalar := true
		for i := range cf.predicates {
			if cf.predicates[i].field == "" {
				allField = false
			} else {
				allScalar = false
			}
		}
		if allScalar {
			for i := uint64(0); i < count; i++ {
				start := pos
				if err := skipTemplateV1ValueCached(raw, &pos, resolver, cache); err != nil {
					return false, err
				}
				elem := raw[start:pos:pos]
				matched := true
				for j := range cf.predicates {
					ok, err := cf.predicates[j].matchTemplateV1Value(elem, resolver, cache)
					if err != nil {
						return false, err
					}
					if !ok {
						matched = false
						break
					}
				}
				if matched {
					return true, nil
				}
			}
			return false, nil
		}
		if allField && len(cf.predicates) <= maxFastPreds {
			var (
				cachedTplID   uint64
				cachedTpl     *templateV1Template
				cachedOrds    [maxFastPreds]int
				cachedMissing bool
				cachedMaxOrd  int
				cachedMask    uint64
				cachedUseMask bool
			)
			for i := uint64(0); i < count; i++ {
				if pos >= len(raw) {
					return false, errors.New("collections: malformed template-v1 value")
				}
				kind := raw[pos]
				if kind != templateV1KindObject && kind != templateV1KindSlottedObject {
					if err := skipTemplateV1ValueCached(raw, &pos, resolver, cache); err != nil {
						return false, err
					}
					if !cf.requiresDocument {
						allMatchMissing := true
						for j := range cf.predicates {
							if !cf.predicates[j].matchesMissingField() {
								allMatchMissing = false
								break
							}
						}
						if allMatchMissing {
							return true, nil
						}
					}
					continue
				}
				var (
					templateID uint64
					slottedObj templateV1ObjectRef
					isSlotted  bool
				)
				if kind == templateV1KindSlottedObject {
					pos++
					var err error
					slottedObj, err = td1sReadStoredSlottedObject(raw, &pos)
					if err != nil {
						return false, err
					}
					templateID = slottedObj.templateID
					isSlotted = true
				} else {
					pPos := pos + 1
					if pPos < len(raw) && raw[pPos] > 0 && raw[pPos] < 0x80 {
						templateID = uint64(raw[pPos])
						pos = pPos + 1
					} else {
						pos = pPos
						var err error
						templateID, err = readTemplateV1TemplateID(raw, &pos)
						if err != nil {
							return false, fmt.Errorf("collections: malformed template-v1 object: %w", err)
						}
					}
				}
				if cachedTpl == nil || cachedTplID != templateID {
					tpl, err := cache.lookup(templateID, resolver)
					if err != nil {
						return false, err
					}
					cachedTplID = templateID
					cachedTpl = tpl
					cachedMissing = false
					cachedMaxOrd = -1
					cachedMask = 0
					cachedUseMask = len(tpl.fields) <= 64
					for j := range cf.predicates {
						p := &cf.predicates[j]
						ord, err := findTemplateV1FieldOrdinal(tpl.fields, p.firstSegment(), cache)
						if err != nil {
							return false, err
						}
						cachedOrds[j] = ord
						if ord < 0 {
							if !p.matchesMissingField() {
								cachedMissing = true
							}
						} else {
							if ord > cachedMaxOrd {
								cachedMaxOrd = ord
							}
							if cachedUseMask {
								cachedMask |= uint64(1) << uint(ord)
							}
						}
					}
				}
				fieldCount := len(cachedTpl.fields)
				if isSlotted {
					if cachedMissing {
						continue
					}
					if cachedMaxOrd < 0 {
						return true, nil
					}
					table, fieldValues, err := td1sSplitSlottedBody(slottedObj.values, slottedObj.wide, fieldCount)
					if err != nil {
						return false, err
					}
					matched := true
					for j := range cf.predicates {
						ord := cachedOrds[j]
						if ord < 0 {
							continue
						}
						start, end, err := td1sSlotRange(table, fieldValues, slottedObj.wide, fieldCount, ord)
						if err != nil {
							return false, err
						}
						ok, err := matchTemplateV1ElemPredicateValue(&cf.predicates[j], fieldValues[start:end:end], resolver, cache)
						if err != nil {
							return false, err
						}
						if !ok {
							matched = false
							break
						}
					}
					if matched {
						return true, nil
					}
					continue
				}
				// Unslotted templateV1KindObject: single-pass streaming evaluation.
				if cachedMissing {
					for fIdx := 0; fIdx < fieldCount; fIdx++ {
						if err := skipTemplateV1ValueCached(raw, &pos, resolver, cache); err != nil {
							return false, err
						}
					}
					continue
				}
				if cachedMaxOrd < 0 {
					return true, nil
				}
				matched := true
				for fIdx := 0; fIdx < fieldCount; fIdx++ {
					need := matched && fIdx <= cachedMaxOrd
					if need && cachedUseMask {
						need = (cachedMask & (uint64(1) << uint(fIdx))) != 0
					}
					if !need {
						if err := skipTemplateV1ValueCached(raw, &pos, resolver, cache); err != nil {
							return false, err
						}
						continue
					}
					valStart := pos
					if err := skipTemplateV1ValueCached(raw, &pos, resolver, cache); err != nil {
						return false, err
					}
					val := raw[valStart:pos:pos]
					for j := range cf.predicates {
						if cachedOrds[j] != fIdx {
							continue
						}
						ok, err := matchTemplateV1ElemPredicateValue(&cf.predicates[j], val, resolver, cache)
						if err != nil {
							return false, err
						}
						if !ok {
							matched = false
							break
						}
					}
					if matched && fIdx == cachedMaxOrd {
						return true, nil
					}
				}
				if matched {
					return true, nil
				}
			}
			return false, nil
		}
	}
	for i := uint64(0); i < count; i++ {
		start := pos
		if err := skipTemplateV1ValueCached(raw, &pos, resolver, cache); err != nil {
			return false, err
		}
		ok, err := cf.matchTemplateV1Element(raw[start:pos:pos], resolver, cache)
		if err != nil {
			return false, err
		}
		if ok {
			return true, nil
		}
	}
	return false, nil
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

func findTemplateV1FieldOrdinal(fields []string, field string, cache *templateV1LookupCache) (int, error) {
	if !isASCIIString(field) {
		if !utf8.ValidString(field) {
			return -1, nil
		}
		if strings.Contains(field, "\ufffd") {
			for i, candidate := range fields {
				if utf8.ValidString(candidate) {
					if candidate == field {
						return i, nil
					}
					continue
				}
				norm, normErr := normalizeTemplateV1UTF8String(candidate, cache)
				if normErr != nil {
					return -1, normErr
				}
				if string(norm) == field {
					return i, nil
				}
			}
			return -1, nil
		}
	}
	if len(fields) <= 4 {
		for i := 0; i < len(fields); i++ {
			if fields[i] == field {
				return i, nil
			}
		}
		return -1, nil
	}
	lo, hi := 0, len(fields)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if fields[mid] < field {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo < len(fields) && fields[lo] == field {
		return lo, nil
	}
	return -1, nil
}

func lookupTemplateV1ObjectField(obj templateV1ObjectRef, field string, resolver templateV1Resolver, cache *templateV1LookupCache) ([]byte, bool, error) {
	tpl, err := cache.lookup(obj.templateID, resolver)
	if err != nil {
		return nil, false, err
	}
	ord, err := findTemplateV1FieldOrdinal(tpl.fields, field, cache)
	if err != nil || ord < 0 {
		return nil, false, err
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
	if len(segs) == 1 {
		return val, true, nil
	}
	return lookupTemplateV1SubPath(val, segs[1:], resolver, cache)
}

func lookupTemplateV1SubPath(val []byte, segs []string, resolver templateV1Resolver, cache *templateV1LookupCache) ([]byte, bool, error) {
	for i := 0; i < len(segs); i++ {
		if len(val) == 0 {
			return nil, false, errors.New("collections: malformed template-v1 value")
		}
		switch val[0] {
		case templateV1KindObject:
			var obj templateV1ObjectRef
			if len(val) > 1 && val[1] > 0 && val[1] < 0x80 {
				obj = templateV1ObjectRef{templateID: uint64(val[1]), values: val[2:]}
			} else {
				var err error
				obj, err = templateV1ObjectValue(val)
				if err != nil {
					return nil, false, err
				}
			}
			var found bool
			var err error
			val, found, err = lookupTemplateV1ObjectField(obj, segs[i], resolver, cache)
			if err != nil || !found {
				return nil, found, err
			}
		case templateV1KindSlottedObject:
			obj, err := templateV1ObjectValue(val)
			if err != nil {
				return nil, false, err
			}
			var found bool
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
		if n == 0 {
			return errors.New("collections: empty template-v1 JSON number")
		}
		if n > uint64(len(raw)-p) {
			return errors.New("collections: malformed template-v1 JSON number")
		}
		numBytes := raw[p : p+int(n)]
		*pos = p + int(n)
		if !isFastValidTemplateV1JSONInt(numBytes) && !isValidTemplateV1JSONNumber(numBytes) {
			return fmt.Errorf("collections: invalid template-v1 JSON number %q", string(numBytes))
		}
		return nil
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

func isFastValidTemplateV1JSONInt(b []byte) bool {
	if len(b) == 0 {
		return false
	}
	i := 0
	if b[0] == '-' {
		i = 1
		if i == len(b) {
			return false
		}
	}
	if b[i] == '0' {
		return i+1 == len(b)
	}
	if b[i] < '1' || b[i] > '9' {
		return false
	}
	for i++; i < len(b); i++ {
		if b[i] < '0' || b[i] > '9' {
			return false
		}
	}
	return true
}

func parseTemplateV1StrictJSONInt64(b []byte) (int64, bool) {
	if len(b) == 0 || len(b) > 20 {
		return 0, false
	}
	i := 0
	neg := false
	if b[0] == '-' {
		neg = true
		i = 1
		if i == len(b) {
			return 0, false
		}
	}
	if b[i] == '0' {
		if i+1 == len(b) {
			return 0, true
		}
		return 0, false
	}
	if b[i] < '1' || b[i] > '9' {
		return 0, false
	}
	var acc uint64
	const maxPos = uint64(math.MaxInt64)
	const maxNeg = uint64(math.MaxInt64) + 1
	limit := maxPos
	if neg {
		limit = maxNeg
	}
	for ; i < len(b); i++ {
		c := b[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		d := uint64(c - '0')
		if acc > (limit-d)/10 {
			return 0, false
		}
		acc = acc*10 + d
	}
	if neg {
		if acc == maxNeg {
			return math.MinInt64, true
		}
		return -int64(acc), true
	}
	return int64(acc), true
}

func compareBytesToString(b []byte, s string) int {
	if string(b) == s {
		return 0
	}
	if string(b) < s {
		return -1
	}
	return 1
}

func compareTemplateV1Int64WithFieldValue(iv int64, target FieldValue) (int, bool) {
	switch target.Kind {
	case FieldValueInt64, FieldValueInt32:
		if iv < target.Int64 {
			return -1, true
		}
		if iv > target.Int64 {
			return 1, true
		}
		return 0, true
	case FieldValueString, FieldValueBool, FieldValueNull, FieldValueBytes, FieldValueObjectID, FieldValueDateTime:
		return 0, false
	default:
		return compareTemplateV1FieldValue(FieldInt64(iv), target)
	}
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
	if iv, ok := parseTemplateV1StrictJSONInt64(numBytes); ok {
		return compareTemplateV1Int64WithFieldValue(iv, target)
	}
	if iv, ok := parseInt64Bytes(numBytes); ok {
		return compareTemplateV1Int64WithFieldValue(iv, target)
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
		if target.Kind == FieldValueNull {
			return 0, true, nil
		}
		if target.Kind != FieldValueRawBSON {
			return 0, false, nil
		}
		cmp, ok := compareTemplateV1FieldValue(FieldNull(), target)
		return cmp, ok, nil
	case templateV1KindFalse:
		if target.Kind == FieldValueBool {
			if !target.Bool {
				return 0, true, nil
			}
			return -1, true, nil
		}
		if target.Kind != FieldValueRawBSON {
			return 0, false, nil
		}
		cmp, ok := compareTemplateV1FieldValue(FieldBool(false), target)
		return cmp, ok, nil
	case templateV1KindTrue:
		if target.Kind == FieldValueBool {
			if target.Bool {
				return 0, true, nil
			}
			return 1, true, nil
		}
		if target.Kind != FieldValueRawBSON {
			return 0, false, nil
		}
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
		norm, ok := normalizeScalarFieldValue(target)
		if !ok || norm.Kind != FieldValueBytes {
			return 0, false, nil
		}
		return bytes.Compare(payload, norm.Bytes), true, nil
	case templateV1KindInt64:
		if len(raw) != 9 {
			return 0, false, errors.New("collections: malformed template-v1 int64")
		}
		iv := int64(binary.LittleEndian.Uint64(raw[1:9]))
		cmp, ok := compareTemplateV1Int64WithFieldValue(iv, target)
		return cmp, ok, nil
	case templateV1KindUint64:
		if len(raw) != 9 {
			return 0, false, errors.New("collections: malformed template-v1 uint64")
		}
		uv := binary.LittleEndian.Uint64(raw[1:9])
		if uv <= math.MaxInt64 {
			cmp, ok := compareTemplateV1Int64WithFieldValue(int64(uv), target)
			return cmp, ok, nil
		}
		norm, ok := normalizeScalarFieldValue(target)
		if !ok {
			return 0, false, nil
		}
		switch norm.Kind {
		case FieldValueInt32, FieldValueInt64:
			return lmCompareInt64Uint64(norm.Int64, uv) * -1, true, nil
		case FieldValueFloat64:
			if math.IsNaN(norm.Float64) {
				return 1, true, nil
			}
			return lmCompareUint64Float64(uv, norm.Float64), true, nil
		default:
			cmp, ok := compareTemplateV1FieldValue(FieldFloat64(float64(uv)), target)
			return cmp, ok, nil
		}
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
		if len(raw) < 2 {
			return 0, false, errors.New("collections: malformed template-v1 JSON number")
		}
		var (
			n   uint64
			pos int
		)
		if raw[1] < 0x80 {
			n = uint64(raw[1])
			pos = 2
		} else {
			pos = 1
			var err error
			n, err = readTemplateV1Uvarint(raw, &pos)
			if err != nil {
				return 0, false, err
			}
		}
		if n == 0 {
			return 0, false, errors.New("collections: empty template-v1 JSON number")
		}
		if n > uint64(len(raw)-pos) {
			return 0, false, errors.New("collections: malformed template-v1 JSON number")
		}
		numBytes := raw[pos : pos+int(n)]
		if iv, ok := parseTemplateV1StrictJSONInt64(numBytes); ok {
			cmp, matched := compareTemplateV1Int64WithFieldValue(iv, target)
			return cmp, matched, nil
		}
		if !isValidTemplateV1JSONNumber(numBytes) {
			return 0, false, fmt.Errorf("collections: invalid template-v1 JSON number %q", string(numBytes))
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
	case templateV1KindString:
		return filterTypeString, nil
	case templateV1KindBytes:
		return filterTypeBinData, nil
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
		if len(raw) > 0 && raw[0] == templateV1KindString && p.value.Kind == FieldValueString {
			strBytes, err := readTemplateV1LengthPrefixedPayload(raw)
			if err != nil {
				return false, err
			}
			if string(strBytes) == p.value.Str {
				if isASCIIString(p.value.Str) || utf8.ValidString(p.value.Str) {
					return true, nil
				}
			} else if isASCIIString(p.value.Str) || !strings.Contains(p.value.Str, "\ufffd") {
				return false, nil
			}
			strBytes, err = normalizeTemplateV1UTF8Bytes(strBytes, cache)
			if err != nil {
				return false, err
			}
			return string(strBytes) == p.value.Str, nil
		}
		cmp, ok, err := compareTemplateV1ScalarWithFieldValue(raw, p.value, cache)
		return err == nil && ok && cmp == 0, err
	case FilterOpNe:
		if len(raw) > 0 && raw[0] == templateV1KindString && p.value.Kind == FieldValueString {
			strBytes, err := readTemplateV1LengthPrefixedPayload(raw)
			if err != nil {
				return false, err
			}
			if string(strBytes) == p.value.Str {
				if isASCIIString(p.value.Str) || utf8.ValidString(p.value.Str) {
					return false, nil
				}
			} else if isASCIIString(p.value.Str) || !strings.Contains(p.value.Str, "\ufffd") {
				return true, nil
			}
			strBytes, err = normalizeTemplateV1UTF8Bytes(strBytes, cache)
			if err != nil {
				return false, err
			}
			return string(strBytes) != p.value.Str, nil
		}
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
			return p.matchRegexBytes(strBytes), nil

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
		if count == 0 {
			return false, nil
		}
		return p.elemMatch.matchTemplateV1ArrayElemMatch(raw, pos, count, resolver, cache)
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
