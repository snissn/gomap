package query

import (
	"fmt"
	"strconv"
	"strings"
	"unsafe"
)

// evalJSONBBinaryOp evaluates PostgreSQL 17 JSONB containment, existence,
// path-deletion, and concatenation operators (@>, <@, ?, ?|, ?&, #-, ||).
func evalJSONBBinaryOp(op BinaryOp, lv, rv Value, arena *ByteArena) (Value, error) {
	if lv.IsNullOrMissing() || rv.IsNullOrMissing() {
		return NullValue(), nil
	}

	budget := newJSONBMemBudget(arena)
	left, err := parseJSONBArgNode(lv, budget, 0)
	if err != nil {
		return Value{}, fmt.Errorf("jsonb operator %s: %w", op, err)
	}

	switch op {
	case OpJSONBContains:
		right, err := parseJSONBArgNode(rv, budget, 0)
		if err != nil {
			return Value{}, fmt.Errorf("jsonb operator %s: %w", op, err)
		}
		return BoolValue(jsonbContainsNode(left, right, true)), nil

	case OpJSONBContainedBy:
		right, err := parseJSONBArgNode(rv, budget, 0)
		if err != nil {
			return Value{}, fmt.Errorf("jsonb operator %s: %w", op, err)
		}
		return BoolValue(jsonbContainsNode(right, left, true)), nil

	case OpJSONBExists:
		key, ok, err := scalarValueAsString(rv, arena)
		if err != nil {
			return Value{}, fmt.Errorf("jsonb operator ?: %w", err)
		}
		if !ok {
			return Value{}, fmt.Errorf("jsonb operator ? requires text key, got %s", rv.Kind)
		}
		return BoolValue(jsonbNodeHasKey(left, key)), nil

	case OpJSONBExistsAny, OpJSONBExistsAll:
		keys, err := parseJSONBExistsKeys(rv, arena, budget)
		if err != nil {
			return Value{}, fmt.Errorf("jsonb operator %s: %w", op, err)
		}
		if len(keys) == 0 {
			// PG17: ?| with empty array is false; ?& with empty array is vacuously true.
			return BoolValue(op == OpJSONBExistsAll), nil
		}
		keySet := buildJSONBKeySet(left)
		if op == OpJSONBExistsAny {
			for _, k := range keys {
				if k.isNull {
					continue
				}
				if _, ok := keySet[k.val]; ok {
					return BoolValue(true), nil
				}
			}
			return BoolValue(false), nil
		}
		for _, k := range keys {
			if k.isNull {
				continue
			}
			if _, ok := keySet[k.val]; !ok {
				return BoolValue(false), nil
			}
		}
		return BoolValue(true), nil

	case OpJSONBDeletePath:
		path, err := parsePGTextArrayPath(rv, arena, budget)
		if err != nil {
			return Value{}, fmt.Errorf("jsonb operator #-: %w", err)
		}
		out := left
		if len(path) > 0 {
			out, err = jsonbDeletePath(left, path, 0)
			if err != nil {
				return Value{}, fmt.Errorf("jsonb operator #-: %w", err)
			}
		}
		res, err := serializeJSONBNode(out, arena, budget)
		if err != nil {
			return Value{}, fmt.Errorf("jsonb operator #-: %w", err)
		}
		return res, nil

	case OpJSONBConcat:
		right, err := parseJSONBArgNode(rv, budget, 0)
		if err != nil {
			return Value{}, fmt.Errorf("jsonb operator ||: %w", err)
		}
		out, err := jsonbConcatNodes(left, right, budget)
		if err != nil {
			return Value{}, fmt.Errorf("jsonb operator ||: %w", err)
		}
		if jsonbNodeHeight(out) > maxJSONBDepth {
			return Value{}, fmt.Errorf("jsonb operator ||: json nesting depth exceeds maximum %d", maxJSONBDepth)
		}
		res, err := serializeJSONBNode(out, arena, budget)
		if err != nil {
			return Value{}, fmt.Errorf("jsonb operator ||: %w", err)
		}
		return res, nil

	default:
		return NullValue(), nil
	}
}

func isJSONBScalarKind(k jsonbNodeKind) bool {
	return k == jsonbNull || k == jsonbBool || k == jsonbNumber || k == jsonbString
}

func jsonbScalarEqual(a, b jsonbNode) bool {
	if a.kind != b.kind {
		return false
	}
	switch a.kind {
	case jsonbNull:
		return true
	case jsonbBool:
		return a.bval == b.bval
	case jsonbString:
		return a.str == b.str
	case jsonbNumber:
		return jsonbNumberEqual(a.str, b.str)
	default:
		return false
	}
}

// canonicalJSONNumber normalizes a valid RFC 8259 JSON number string into
// (neg, significantDigits, exponent) so PostgreSQL numeric equality holds
// exactly (e.g. 1 == 1.0 == 1e0, -0 == 0, 100 == 1e2) without float64 loss.
func canonicalJSONNumber(s string) (neg bool, sig string, exp int64, ok bool) {
	if s == "" {
		return false, "", 0, false
	}
	if s[0] == '-' {
		neg = true
		s = s[1:]
	}
	var expVal int64
	if eIdx := strings.IndexAny(s, "eE"); eIdx >= 0 {
		parsedExp, err := strconv.ParseInt(s[eIdx+1:], 10, 64)
		if err != nil {
			return false, "", 0, false
		}
		expVal = parsedExp
		s = s[:eIdx]
	}
	var digits string
	if dotIdx := strings.IndexByte(s, '.'); dotIdx >= 0 {
		fracLen := int64(len(s) - dotIdx - 1)
		expVal -= fracLen
		digits = s[:dotIdx] + s[dotIdx+1:]
	} else {
		digits = s
	}
	digits = strings.TrimLeft(digits, "0")
	if digits == "" {
		return false, "0", 0, true
	}
	trimmed := strings.TrimRight(digits, "0")
	expVal += int64(len(digits) - len(trimmed))
	return neg, trimmed, expVal, true
}

func jsonbNumberEqual(a, b string) bool {
	if a == b {
		return true
	}
	aNeg, aSig, aExp, aOK := canonicalJSONNumber(a)
	bNeg, bSig, bExp, bOK := canonicalJSONNumber(b)
	if !aOK || !bOK {
		return a == b
	}
	return aNeg == bNeg && aSig == bSig && aExp == bExp
}

// jsonbContainsNode implements PG17 jsonb @> containment semantics.
// At top level, a jsonb array contains a raw scalar if any direct element
// equals that scalar; nested containment requires matching container kinds.
func jsonbContainsNode(left, right jsonbNode, topLevel bool) bool {
	if topLevel && left.kind == jsonbArray && isJSONBScalarKind(right.kind) {
		for _, le := range left.elems {
			if jsonbScalarEqual(le, right) {
				return true
			}
		}
		return false
	}
	if left.kind != right.kind {
		return false
	}
	switch left.kind {
	case jsonbNull, jsonbBool, jsonbString, jsonbNumber:
		return jsonbScalarEqual(left, right)
	case jsonbArray:
		for _, re := range right.elems {
			matched := false
			for _, le := range left.elems {
				if jsonbContainsNode(le, re, false) {
					matched = true
					break
				}
			}
			if !matched {
				return false
			}
		}
		return true
	case jsonbObject:
		if len(right.keys) == 0 {
			return true
		}
		if len(left.keys) < len(right.keys) {
			return false
		}
		if len(left.keys) > 8 && len(right.keys) > 1 {
			idxByKey := make(map[string]int, len(left.keys))
			for i, k := range left.keys {
				idxByKey[k] = i
			}
			for i, rk := range right.keys {
				li, exists := idxByKey[rk]
				if !exists || !jsonbContainsNode(left.vals[li], right.vals[i], false) {
					return false
				}
			}
			return true
		}
		for i, rk := range right.keys {
			found := false
			for j, lk := range left.keys {
				if lk == rk {
					if !jsonbContainsNode(left.vals[j], right.vals[i], false) {
						return false
					}
					found = true
					break
				}
			}
			if !found {
				return false
			}
		}
		return true
	default:
		return false
	}
}

func jsonbNodeHasKey(doc jsonbNode, key string) bool {
	switch doc.kind {
	case jsonbObject:
		for _, k := range doc.keys {
			if k == key {
				return true
			}
		}
		return false
	case jsonbArray:
		for _, e := range doc.elems {
			if e.kind == jsonbString && e.str == key {
				return true
			}
		}
		return false
	case jsonbString:
		return doc.str == key
	default:
		return false
	}
}

func buildJSONBKeySet(doc jsonbNode) map[string]struct{} {
	switch doc.kind {
	case jsonbObject:
		m := make(map[string]struct{}, len(doc.keys))
		for _, k := range doc.keys {
			m[k] = struct{}{}
		}
		return m
	case jsonbArray:
		m := make(map[string]struct{}, len(doc.elems))
		for _, e := range doc.elems {
			if e.kind == jsonbString {
				m[e.str] = struct{}{}
			}
		}
		return m
	case jsonbString:
		return map[string]struct{}{doc.str: {}}
	default:
		return nil
	}
}

type jsonbExistsKeyElem struct {
	val    string
	isNull bool
}

// parseJSONBExistsKeys parses a text[] operand for ?| and ?&, preserving SQL
// NULL array elements so ?| can skip them and ?& can return false.
func parseJSONBExistsKeys(v Value, arena *ByteArena, budget *jsonbMemBudget) ([]jsonbExistsKeyElem, error) {
	if v.Kind == KindArray {
		out := make([]jsonbExistsKeyElem, len(v.Elems))
		for i, e := range v.Elems {
			if e.IsNullOrMissing() {
				out[i] = jsonbExistsKeyElem{isNull: true}
				continue
			}
			s, _, err := scalarValueAsString(e, arena)
			if err != nil {
				return nil, err
			}
			if len(s) > maxScalarStringBytes {
				return nil, fmt.Errorf("array element length %d exceeds maximum %d bytes", len(s), maxScalarStringBytes)
			}
			if err := budget.charge(int64(len(s))); err != nil {
				return nil, err
			}
			out[i] = jsonbExistsKeyElem{val: string(append([]byte(nil), s...))}
		}
		return out, nil
	}
	s, ok, err := scalarValueAsString(v, arena)
	if err != nil || !ok {
		return nil, fmt.Errorf("expected text array, got %s", v.Kind)
	}
	if len(s) > maxScalarStringBytes {
		return nil, fmt.Errorf("array literal length %d exceeds maximum %d bytes", len(s), maxScalarStringBytes)
	}
	if err := budget.charge(int64(len(s))); err != nil {
		return nil, err
	}
	s = strings.TrimSpace(s)
	if len(s) < 2 || s[0] != '{' || s[len(s)-1] != '}' {
		return nil, fmt.Errorf("malformed array literal: %q", s)
	}
	inner := strings.TrimFunc(s[1:len(s)-1], func(r rune) bool { return r < 128 && isPGArrayWhitespace(byte(r)) })
	if inner == "" {
		return nil, nil
	}
	var out []jsonbExistsKeyElem
	for i := 0; i < len(inner); {
		for i < len(inner) && isPGArrayWhitespace(inner[i]) {
			i++
		}
		if i < len(inner) && inner[i] == '"' {
			i++
			var elem []byte
			closed := false
			for i < len(inner) {
				if inner[i] == '\\' && i+1 < len(inner) {
					elem = append(elem, inner[i+1])
					i += 2
					continue
				}
				if inner[i] == '"' {
					closed = true
					i++
					break
				}
				elem = append(elem, inner[i])
				i++
			}
			if !closed {
				return nil, fmt.Errorf("malformed array literal: unterminated quote")
			}
			out = append(out, jsonbExistsKeyElem{val: string(elem)})
			for i < len(inner) && isPGArrayWhitespace(inner[i]) {
				i++
			}
			if i < len(inner) {
				if inner[i] != ',' {
					return nil, fmt.Errorf("malformed array literal: expected ','")
				}
				i++
				if i == len(inner) {
					return nil, fmt.Errorf("malformed array literal: trailing comma")
				}
			}
			continue
		}
		var elem []byte
		hasEsc := false
		lastNonSpace := 0
		for i < len(inner) && inner[i] != ',' {
			if inner[i] == '\\' {
				if i+1 >= len(inner) {
					return nil, fmt.Errorf("malformed array literal: trailing backslash")
				}
				hasEsc = true
				elem = append(elem, inner[i+1])
				lastNonSpace = len(elem)
				i += 2
				continue
			}
			c := inner[i]
			elem = append(elem, c)
			if !isPGArrayWhitespace(c) {
				lastNonSpace = len(elem)
			}
			i++
		}
		elem = elem[:lastNonSpace]
		if !hasEsc && len(elem) == 0 {
			return nil, fmt.Errorf("malformed array literal: empty unquoted element")
		}
		if !hasEsc && strings.EqualFold(string(elem), "NULL") {
			out = append(out, jsonbExistsKeyElem{isNull: true})
		} else {
			out = append(out, jsonbExistsKeyElem{val: string(elem)})
		}
		if i < len(inner) && inner[i] == ',' {
			i++
			if i == len(inner) {
				return nil, fmt.Errorf("malformed array literal: trailing comma")
			}
		}
	}
	return out, nil
}

func jsonbDeletePath(cur jsonbNode, path []string, depth int) (jsonbNode, error) {
	if len(path) == 0 || depth > maxJSONBDepth {
		return cur, nil
	}
	switch cur.kind {
	case jsonbObject:
		foundIdx := -1
		for i, k := range cur.keys {
			if k == path[0] {
				foundIdx = i
				break
			}
		}
		if foundIdx < 0 {
			return cur, nil
		}
		if len(path) == 1 {
			newKeys := make([]string, 0, len(cur.keys)-1)
			newVals := make([]jsonbNode, 0, len(cur.vals)-1)
			newKeys = append(newKeys, cur.keys[:foundIdx]...)
			newKeys = append(newKeys, cur.keys[foundIdx+1:]...)
			newVals = append(newVals, cur.vals[:foundIdx]...)
			newVals = append(newVals, cur.vals[foundIdx+1:]...)
			return jsonbNode{kind: jsonbObject, keys: newKeys, vals: newVals}, nil
		}
		updated, err := jsonbDeletePath(cur.vals[foundIdx], path[1:], depth+1)
		if err != nil {
			return jsonbNode{}, err
		}
		newVals := append([]jsonbNode(nil), cur.vals...)
		newVals[foundIdx] = updated
		return jsonbNode{kind: jsonbObject, keys: cur.keys, vals: newVals}, nil

	case jsonbArray:
		idx64, err := strconv.ParseInt(strings.TrimSpace(path[0]), 10, 64)
		if err != nil {
			return jsonbNode{}, fmt.Errorf("invalid input syntax for type integer: %q", path[0])
		}
		if idx64 < 0 {
			idx64 += int64(len(cur.elems))
		}
		if idx64 < 0 || idx64 >= int64(len(cur.elems)) {
			return cur, nil
		}
		idx := int(idx64)
		if len(path) == 1 {
			newElems := make([]jsonbNode, 0, len(cur.elems)-1)
			newElems = append(newElems, cur.elems[:idx]...)
			newElems = append(newElems, cur.elems[idx+1:]...)
			return jsonbNode{kind: jsonbArray, elems: newElems}, nil
		}
		updated, err := jsonbDeletePath(cur.elems[idx], path[1:], depth+1)
		if err != nil {
			return jsonbNode{}, err
		}
		newElems := append([]jsonbNode(nil), cur.elems...)
		newElems[idx] = updated
		return jsonbNode{kind: jsonbArray, elems: newElems}, nil

	default:
		return cur, nil
	}
}

func jsonbConcatNodes(left, right jsonbNode, budget *jsonbMemBudget) (jsonbNode, error) {
	const nodeSize = int64(unsafe.Sizeof(jsonbNode{}))
	switch {
	case left.kind == jsonbObject && right.kind == jsonbObject:
		if err := budget.charge(int64(len(left.keys)+len(right.keys)) * (nodeSize + 16)); err != nil {
			return jsonbNode{}, err
		}
		keys := make([]string, len(left.keys), len(left.keys)+len(right.keys))
		vals := make([]jsonbNode, len(left.vals), len(left.vals)+len(right.vals))
		copy(keys, left.keys)
		copy(vals, left.vals)
		keyPos := make(map[string]int, len(keys))
		for i, k := range keys {
			keyPos[k] = i
		}
		for i, k := range right.keys {
			if idx, exists := keyPos[k]; exists {
				vals[idx] = right.vals[i]
				continue
			}
			keyPos[k] = len(keys)
			keys = append(keys, k)
			vals = append(vals, right.vals[i])
		}
		return jsonbNode{kind: jsonbObject, keys: keys, vals: vals}, nil

	case left.kind == jsonbArray && right.kind == jsonbArray:
		total := len(left.elems) + len(right.elems)
		if err := budget.charge(int64(total) * nodeSize); err != nil {
			return jsonbNode{}, err
		}
		elems := make([]jsonbNode, 0, total)
		elems = append(elems, left.elems...)
		elems = append(elems, right.elems...)
		return jsonbNode{kind: jsonbArray, elems: elems}, nil

	case left.kind == jsonbArray:
		total := len(left.elems) + 1
		if err := budget.charge(int64(total) * nodeSize); err != nil {
			return jsonbNode{}, err
		}
		elems := make([]jsonbNode, 0, total)
		elems = append(elems, left.elems...)
		elems = append(elems, right)
		return jsonbNode{kind: jsonbArray, elems: elems}, nil

	case right.kind == jsonbArray:
		total := len(right.elems) + 1
		if err := budget.charge(int64(total) * nodeSize); err != nil {
			return jsonbNode{}, err
		}
		elems := make([]jsonbNode, 0, total)
		elems = append(elems, left)
		elems = append(elems, right.elems...)
		return jsonbNode{kind: jsonbArray, elems: elems}, nil

	default:
		if err := budget.charge(2 * nodeSize); err != nil {
			return jsonbNode{}, err
		}
		return jsonbNode{kind: jsonbArray, elems: []jsonbNode{left, right}}, nil
	}
}
