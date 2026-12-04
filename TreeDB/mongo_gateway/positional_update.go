package mongogateway

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"strings"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/mongo_gateway/wire"
	"github.com/snissn/gomap/TreeDB/tree"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

type positionalKind uint8

const (
	positionalNone  positionalKind = iota
	positionalFirst                // $
	positionalAll                  // $[]
)

type positionalOpKind uint8

const (
	positionalOpSet positionalOpKind = iota + 1
	positionalOpInc
	positionalOpUnset
)

type positionalUpdateOp struct {
	op        positionalOpKind
	rawPath   string
	arrayPath []string
	arrayKey  string // strings.Join(arrayPath, ".")
	kind      positionalKind
	subPath   []string
	value     bson.RawValue
}

type positionalElemMatchPredicate struct {
	field       string
	scalarPreds []findPredicate // when $elemMatch has scalar operators like {$gt: 5}
	docPlan     findPlan        // when $elemMatch has document field predicates like {sku: "a", qty: {$gte: 2}}
	isScalar    bool
}

// parsePositionalPath classifies a mutation path as non-positional or valid single-level $ / $[].
func parsePositionalPath(path string) (arrayPath []string, kind positionalKind, subPath []string, err error) {
	if path == "" || strings.HasPrefix(path, ".") || strings.HasSuffix(path, ".") || strings.Contains(path, "..") {
		return nil, positionalNone, nil, errors.New("Mongo gateway update path must contain non-empty segments")
	}
	segments := strings.Split(path, ".")
	if len(segments) > mongoMutationMaxPathDepth {
		return nil, positionalNone, nil, fmt.Errorf("Mongo gateway update path exceeds %d components", mongoMutationMaxPathDepth)
	}
	posIdx := -1
	for i, seg := range segments {
		if i == 0 && seg == "_id" {
			return nil, positionalNone, nil, errors.New("Mongo gateway update cannot modify _id")
		}
		if i > 0 && mongoMutationDecimalPathSegment(seg) {
			return nil, positionalNone, nil, errors.New("Mongo gateway update does not support numeric array-index paths")
		}
		if seg == "$" || seg == "$[]" {
			if i == 0 {
				return nil, positionalNone, nil, errors.New("Mongo gateway update positional operator cannot be the root segment")
			}
			if posIdx >= 0 {
				return nil, positionalNone, nil, errors.New("Mongo gateway update does not support nested positional paths")
			}
			posIdx = i
			if seg == "$" {
				kind = positionalFirst
			} else {
				kind = positionalAll
			}
			continue
		}
		if strings.HasPrefix(seg, "$") {
			return nil, positionalNone, nil, errors.New("Mongo gateway update does not support filtered positional operators or array filters")
		}
	}
	if posIdx < 0 {
		return nil, positionalNone, nil, nil
	}
	return segments[:posIdx], kind, segments[posIdx+1:], nil
}

// extractPositionalElemMatchFromFilter splits top-level $elemMatch predicates out of an update
// filter document so the remaining filter can still be parsed by parseFindPlan.
func extractPositionalElemMatchFromFilter(filter wire.Document) (wire.Document, []positionalElemMatchPredicate, error) {
	elems, err := bson.Raw(filter).Elements()
	if err != nil {
		return filter, nil, err
	}
	var (
		preds     []positionalElemMatchPredicate
		hasAny    bool
		remaining = bson.D{}
	)
	for _, elem := range elems {
		key := elem.Key()
		val := elem.Value()
		if !strings.HasPrefix(key, "$") && val.Type == bson.TypeEmbeddedDocument {
			subDoc := val.Document()
			subElems, err := subDoc.Elements()
			if err == nil && len(subElems) == 1 && subElems[0].Key() == "$elemMatch" {
				emDoc, ok := subElems[0].Value().DocumentOK()
				if !ok {
					return nil, nil, fmt.Errorf("Mongo gateway $elemMatch on %q must be a document", key)
				}
				pred, err := parsePositionalElemMatchPredicate(key, wire.Document(emDoc))
				if err != nil {
					return nil, nil, err
				}
				preds = append(preds, pred)
				hasAny = true
				continue
			}
		}
		remaining = append(remaining, bson.E{Key: key, Value: val})
	}
	if !hasAny {
		return filter, nil, nil
	}
	remDoc, err := marshalDocument(remaining)
	if err != nil {
		return nil, nil, err
	}
	return remDoc, preds, nil
}

func isScalarElemMatchOperator(op string) bool {
	switch op {
	case "$eq", "$ne", "$gt", "$gte", "$lt", "$lte", "$in", "$nin", "$exists", "$regex", "$options", "$size", "$not":
		return true
	default:
		return false
	}
}

func parsePositionalElemMatchPredicate(field string, condDoc wire.Document) (positionalElemMatchPredicate, error) {
	elems, err := bson.Raw(condDoc).Elements()
	if err != nil {
		return positionalElemMatchPredicate{}, err
	}
	if len(elems) == 0 {
		return positionalElemMatchPredicate{}, fmt.Errorf("Mongo gateway $elemMatch on %q cannot be empty", field)
	}
	allScalarOp := true
	for _, e := range elems {
		if !isScalarElemMatchOperator(e.Key()) {
			allScalarOp = false
			break
		}
	}
	if allScalarOp {
		// Scalar element operators like {$gt: 5, $lt: 10}: wrap as {"_v": condDoc} and parse via parseFindFilter.
		wrapped, err := marshalDocument(bson.D{{Key: "_v", Value: bson.RawValue{Type: bson.TypeEmbeddedDocument, Value: condDoc}}})
		if err != nil {
			return positionalElemMatchPredicate{}, err
		}
		preds, orB, norB, err := parseFindFilter(wrapped)
		if err != nil {
			return positionalElemMatchPredicate{}, err
		}
		if len(orB) > 0 || len(norB) > 0 {
			return positionalElemMatchPredicate{}, fmt.Errorf("Mongo gateway $elemMatch on %q does not support $or/$nor inside scalar predicate", field)
		}
		return positionalElemMatchPredicate{
			field:       field,
			scalarPreds: preds,
			isScalar:    true,
		}, nil
	}
	plan, err := parseFindPlan(nil, condDoc)
	if err != nil {
		return positionalElemMatchPredicate{}, err
	}
	return positionalElemMatchPredicate{
		field:   field,
		docPlan: plan,
	}, nil
}

func validatePositionalUpdateAgainstFilter(mutation mongoMutation, plan findPlan, elemMatchPreds []positionalElemMatchPredicate, upsert bool) error {
	if upsert && len(elemMatchPreds) > 0 {
		return errors.New("Mongo gateway update does not support $elemMatch with upsert")
	}
	for _, op := range mutation.positional {
		if upsert {
			return errors.New("Mongo gateway update does not support positional '$' or '$[]' operators on upsert")
		}
		if op.kind == positionalFirst {
			if !filterHasArrayPredicateForPath(op.arrayKey, plan, elemMatchPreds) {
				return fmt.Errorf("Mongo gateway positional '$' operator on %q requires a matching array predicate in the query filter", op.rawPath)
			}
		}
	}
	return nil
}

func filterHasArrayPredicateForPath(arrayKey string, plan findPlan, elemMatchPreds []positionalElemMatchPredicate) bool {
	for _, em := range elemMatchPreds {
		if em.field == arrayKey {
			return true
		}
	}
	prefix := arrayKey + "."
	for _, p := range plan.predicates {
		onArray := p.field == arrayKey || strings.HasPrefix(p.field, prefix)
		if onArray && (p.negate || p.op == findPredicateNE || p.op == findPredicateNIN) {
			continue
		}
		if onArray {
			return true
		}
	}
	return false
}

func documentMatchesPositionalElemMatch(doc wire.Document, preds []positionalElemMatchPredicate) (bool, error) {
	for _, em := range preds {
		arrVal, ok := lookupRawBSONPath(doc, strings.Split(em.field, "."))
		if !ok || arrVal.Type != bson.TypeArray {
			return false, nil
		}
		idx, err := findFirstMatchingElemMatchIndex(arrVal, em)
		if err != nil {
			return false, err
		}
		if idx < 0 {
			return false, nil
		}
	}
	return true, nil
}

func findFirstMatchingElemMatchIndex(arrVal bson.RawValue, em positionalElemMatchPredicate) (int, error) {
	contents, ok := rawBSONContainerContents(arrVal)
	if !ok {
		return -1, errors.New("Mongo gateway malformed BSON array")
	}
	remainingDec := mongoQueryMaxDecimal128Normalizations
	idx := 0
	for len(contents) > 0 {
		elem, next, ok := bsoncore.ReadElement(contents)
		if !ok {
			return -1, errors.New("Mongo gateway malformed BSON array element")
		}
		rv, err := elem.ValueErr()
		if err != nil {
			return -1, err
		}
		val := bson.RawValue{Type: bson.Type(rv.Type), Value: rv.Data}
		matched, err := elemValueMatchesElemMatch(val, em, &remainingDec)
		if err != nil {
			return -1, err
		}
		if matched {
			return idx, nil
		}
		contents = next
		idx++
	}
	return -1, nil
}

func elemValueMatchesElemMatch(val bson.RawValue, em positionalElemMatchPredicate, remainingDec *int) (bool, error) {
	if em.isScalar {
		for _, p := range em.scalarPreds {
			m, err := valueMatchesPredicateWithBudget(val, p, remainingDec)
			if err != nil {
				return false, err
			}
			if m == p.negate {
				return false, nil
			}
		}
		return true, nil
	}
	if val.Type != bson.TypeEmbeddedDocument {
		return false, nil
	}
	return documentMatchesPlan(wire.Document(val.Value), em.docPlan)
}

func findFirstMatchingArrayIndexForOp(arrVal bson.RawValue, arrayKey string, plan findPlan, elemMatchPreds []positionalElemMatchPredicate) (int, error) {
	var matchingEM []positionalElemMatchPredicate
	for _, em := range elemMatchPreds {
		if em.field == arrayKey {
			matchingEM = append(matchingEM, em)
		}
	}
	prefix := arrayKey + "."
	var scalarPreds []findPredicate
	var subDocPreds []findPredicate
	for _, p := range plan.predicates {
		if p.field == arrayKey {
			scalarPreds = append(scalarPreds, p)
		} else if strings.HasPrefix(p.field, prefix) {
			cp := p
			cp.field = strings.TrimPrefix(p.field, prefix)
			subDocPreds = append(subDocPreds, cp)
		}
	}

	contents, ok := rawBSONContainerContents(arrVal)
	if !ok {
		return -1, errors.New("Mongo gateway malformed BSON array")
	}
	remainingDec := mongoQueryMaxDecimal128Normalizations
	idx := 0
	for len(contents) > 0 {
		elem, next, ok := bsoncore.ReadElement(contents)
		if !ok {
			return -1, errors.New("Mongo gateway malformed BSON array element")
		}
		rv, err := elem.ValueErr()
		if err != nil {
			return -1, err
		}
		val := bson.RawValue{Type: bson.Type(rv.Type), Value: rv.Data}

		allMatch := true
		for _, em := range matchingEM {
			m, err := elemValueMatchesElemMatch(val, em, &remainingDec)
			if err != nil {
				return -1, err
			}
			if !m {
				allMatch = false
				break
			}
		}
		if allMatch && len(scalarPreds) > 0 {
			for _, p := range scalarPreds {
				m, err := valueMatchesPredicateWithBudget(val, p, &remainingDec)
				if err != nil {
					return -1, err
				}
				if m == p.negate {
					allMatch = false
					break
				}
			}
		}
		if allMatch && len(subDocPreds) > 0 {
			if val.Type != bson.TypeEmbeddedDocument {
				allMatch = false
			} else {
				m, err := documentMatchesPredicatesWithBudget(wire.Document(val.Value), subDocPreds, &remainingDec)
				if err != nil {
					return -1, err
				}
				if !m {
					allMatch = false
				}
			}
		}
		if allMatch {
			return idx, nil
		}
		contents = next
		idx++
	}
	return -1, nil
}

func lookupRawBSONPath(doc wire.Document, parts []string) (bson.RawValue, bool) {
	cur := bson.Raw(doc)
	for i, part := range parts {
		v := cur.Lookup(part)
		if v.IsZero() {
			return bson.RawValue{}, false
		}
		if i == len(parts)-1 {
			return v, true
		}
		sub, ok := v.DocumentOK()
		if !ok {
			return bson.RawValue{}, false
		}
		cur = sub
	}
	return bson.RawValue{}, false
}

// applyMongoMutationWithContext applies both regular and positional ($/$[]) modifiers
// onto a COW copy of doc (never mutating borrowed stored BSON bytes).
func applyMongoMutationWithContext(
	doc wire.Document,
	mutation mongoMutation,
	upsertInsert bool,
	plan findPlan,
	elemMatchPreds []positionalElemMatchPredicate,
) (wire.Document, bool, error) {
	if len(mutation.positional) == 0 {
		return applyMongoMutationWithOptions(doc, mutation, upsertInsert)
	}
	if upsertInsert {
		return nil, false, errors.New("Mongo gateway update does not support positional '$' or '$[]' operators on upsert")
	}

	// Resolve positional '$' match indices ONCE per arrayKey against the original
	// pre-mutation document so multiple ops targeting the same array (e.g. mutating
	// the matched field and another field) all apply to the exact same element.
	var resolvedMatchIdx map[string]int
	for _, op := range mutation.positional {
		if op.kind != positionalFirst {
			continue
		}
		if _, already := resolvedMatchIdx[op.arrayKey]; already {
			continue
		}
		arrVal, ok := lookupRawBSONPath(doc, op.arrayPath)
		if !ok {
			return nil, false, fmt.Errorf("Mongo gateway positional '$' target array %q not found", op.arrayKey)
		}
		if arrVal.Type != bson.TypeArray {
			return nil, false, fmt.Errorf("Mongo gateway positional update target %q must be an array", op.arrayKey)
		}
		idx, err := findFirstMatchingArrayIndexForOp(arrVal, op.arrayKey, plan, elemMatchPreds)
		if err != nil {
			return nil, false, err
		}
		if idx < 0 {
			return nil, false, fmt.Errorf("Mongo gateway positional '$' operator did not match any element in %q", op.arrayKey)
		}
		if resolvedMatchIdx == nil {
			resolvedMatchIdx = make(map[string]int, 2)
		}
		resolvedMatchIdx[op.arrayKey] = idx
	}

	cur := doc
	totalChanged := false

	// Apply regular modifiers first if any exist.
	if hasNonPositionalModifiers(mutation) {
		reg := mutation
		reg.positional = nil
		var err error
		var changed bool
		cur, changed, err = applyMongoMutationWithOptions(cur, reg, upsertInsert)
		if err != nil {
			return nil, false, err
		}
		if changed {
			totalChanged = true
		}
	}

	// Apply positional operations directly on raw bsoncore bytes (COW immutable).
	for _, op := range mutation.positional {
		matchIdx := -1
		if op.kind == positionalFirst {
			matchIdx = resolvedMatchIdx[op.arrayKey]
		}
		next, changed, err := applySinglePositionalOpRawBSON(cur, op, matchIdx)
		if err != nil {
			return nil, false, err
		}
		cur = next
		if changed {
			totalChanged = true
		}
	}
	return finalizeMongoMutationResult(cur, totalChanged, nil)
}

func hasNonPositionalModifiers(m mongoMutation) bool {
	return m.replace != nil ||
		len(m.set) > 0 || len(m.setOnInsert) > 0 || len(m.inc) > 0 ||
		len(m.min) > 0 || len(m.max) > 0 || len(m.mul) > 0 ||
		len(m.currentDate) > 0 || len(m.rename) > 0 || len(m.pop) > 0 ||
		len(m.unset) > 0 || len(m.push) > 0 || len(m.addToSet) > 0 ||
		len(m.pull) > 0 || len(m.pullAll) > 0
}

func applySinglePositionalOpRawBSON(
	doc wire.Document,
	op positionalUpdateOp,
	matchIdx int,
) (wire.Document, bool, error) {
	dst := make([]byte, 0, len(doc)+64)
	out, found, changed, err := rewriteRawBSONForPositional(dst, doc, op.arrayPath, op, matchIdx)
	if err != nil {
		return nil, false, err
	}
	if !found {
		if op.kind == positionalFirst {
			return nil, false, fmt.Errorf("Mongo gateway positional '$' target array %q not found", op.arrayKey)
		}
		return nil, false, fmt.Errorf("Mongo gateway positional '$[]' target array %q not found", op.arrayKey)
	}
	return wire.Document(out), changed, nil
}

func rewriteRawBSONForPositional(
	dst []byte,
	doc []byte,
	remainingPath []string,
	op positionalUpdateOp,
	matchIdx int,
) ([]byte, bool, bool, error) {
	contents, ok := rawBSONContainerContents(bson.RawValue{Type: bson.TypeEmbeddedDocument, Value: doc})
	if !ok {
		return nil, false, false, errors.New("Mongo gateway malformed BSON document")
	}
	targetKey := remainingPath[0]
	idx, out := bsoncore.AppendDocumentStart(dst)
	found := false
	changed := false

	for len(contents) > 0 {
		elem, next, ok := bsoncore.ReadElement(contents)
		if !ok {
			return nil, false, false, errors.New("Mongo gateway malformed BSON element")
		}
		key := elem.Key()
		if key != targetKey {
			out = append(out, elem...)
			contents = next
			continue
		}
		found = true
		rv, err := elem.ValueErr()
		if err != nil {
			return nil, false, false, err
		}
		val := bson.RawValue{Type: bson.Type(rv.Type), Value: rv.Data}
		if len(remainingPath) > 1 {
			if val.Type != bson.TypeEmbeddedDocument {
				return nil, false, false, fmt.Errorf("Mongo gateway cannot traverse non-document field %q", targetKey)
			}
			subOut, subFound, subChanged, err := rewriteRawBSONForPositional(nil, val.Value, remainingPath[1:], op, matchIdx)
			if err != nil {
				return nil, false, false, err
			}
			found = subFound
			if subChanged {
				changed = true
				out = bsoncore.AppendDocumentElement(out, key, subOut)
			} else {
				out = append(out, elem...)
			}
		} else {
			if val.Type != bson.TypeArray {
				return nil, false, false, fmt.Errorf("Mongo gateway positional update target %q must be an array", op.arrayKey)
			}
			newArr, arrChanged, err := rewriteRawBSONArrayForPositional(val, op, matchIdx)
			if err != nil {
				return nil, false, false, err
			}
			if arrChanged {
				changed = true
				out = bsoncore.AppendArrayElement(out, key, newArr)
			} else {
				out = append(out, elem...)
			}
		}
		contents = next
	}

	var err error
	out, err = bsoncore.AppendDocumentEnd(out, idx)
	if err != nil {
		return nil, false, false, err
	}
	return out, found, changed, nil
}

func rewriteRawBSONArrayForPositional(
	arrVal bson.RawValue,
	op positionalUpdateOp,
	matchIdx int,
) ([]byte, bool, error) {
	if op.kind == positionalFirst && matchIdx < 0 {
		return nil, false, fmt.Errorf("Mongo gateway positional '$' operator did not match any element in %q", op.arrayKey)
	}

	contents, ok := rawBSONContainerContents(arrVal)
	if !ok {
		return nil, false, errors.New("Mongo gateway malformed BSON array")
	}

	arrStart, out := bsoncore.AppendArrayStart(make([]byte, 0, len(arrVal.Value)+32))
	changed := false
	elemIdx := 0

	for len(contents) > 0 {
		elem, next, ok := bsoncore.ReadElement(contents)
		if !ok {
			return nil, false, errors.New("Mongo gateway malformed BSON array element")
		}
		shouldUpdate := op.kind == positionalAll || elemIdx == matchIdx
		if !shouldUpdate {
			out = append(out, elem...)
			contents = next
			elemIdx++
			continue
		}

		rv, err := elem.ValueErr()
		if err != nil {
			return nil, false, err
		}
		curVal := bson.RawValue{Type: bson.Type(rv.Type), Value: rv.Data}
		elemKey := elem.Key()

		if len(op.subPath) == 0 {
			newVal, elemChanged, err := applyPositionalOpToScalarElement(curVal, op)
			if err != nil {
				return nil, false, err
			}
			const maxPositionalBSONBytes = 16 * 1024 * 1024
			if elemChanged {
				changed = true
				if len(out)+1+len(elemKey)+1+len(newVal.Value)+1 > maxPositionalBSONBytes {
					return nil, false, fmt.Errorf("Mongo gateway positional update %q exceeds maximum BSON document size (%d bytes)", op.rawPath, maxPositionalBSONBytes)
				}
				out = bsoncore.AppendValueElement(out, elemKey, bsoncore.Value{
					Type: bsoncore.Type(newVal.Type),
					Data: newVal.Value,
				})
			} else {
				if len(out)+len(elem)+1 > maxPositionalBSONBytes {
					return nil, false, fmt.Errorf("Mongo gateway positional update %q exceeds maximum BSON document size (%d bytes)", op.rawPath, maxPositionalBSONBytes)
				}
				out = append(out, elem...)
			}
		} else {
			const maxPositionalBSONBytes = 16 * 1024 * 1024
			if curVal.Type != bson.TypeEmbeddedDocument {
				return nil, false, fmt.Errorf("Mongo gateway positional update %q requires array elements to be documents", op.rawPath)
			}
			newDoc, docChanged, err := rewriteRawBSONSubDoc(curVal.Value, op.subPath, op)
			if err != nil {
				return nil, false, err
			}
			if docChanged {
				changed = true
				if len(out)+1+len(elemKey)+1+len(newDoc)+1 > maxPositionalBSONBytes {
					return nil, false, fmt.Errorf("Mongo gateway positional update %q exceeds maximum BSON document size (%d bytes)", op.rawPath, maxPositionalBSONBytes)
				}
				out = bsoncore.AppendDocumentElement(out, elemKey, newDoc)
			} else {
				if len(out)+len(elem)+1 > maxPositionalBSONBytes {
					return nil, false, fmt.Errorf("Mongo gateway positional update %q exceeds maximum BSON document size (%d bytes)", op.rawPath, maxPositionalBSONBytes)
				}
				out = append(out, elem...)
			}
		}

		contents = next
		elemIdx++
	}

	var err error
	out, err = bsoncore.AppendArrayEnd(out, arrStart)
	if err != nil {
		return nil, false, err
	}
	return out, changed, nil
}

func applyPositionalOpToScalarElement(curVal bson.RawValue, op positionalUpdateOp) (bson.RawValue, bool, error) {
	switch op.op {
	case positionalOpSet:
		if curVal.Type == op.value.Type && bytes.Equal(curVal.Value, op.value.Value) {
			return curVal, false, nil
		}
		return op.value, true, nil
	case positionalOpUnset:
		if curVal.Type == bson.TypeNull {
			return curVal, false, nil
		}
		return bson.RawValue{Type: bson.TypeNull}, true, nil
	case positionalOpInc:
		sumVal, err := addRawBSONNumeric(curVal, op.value, op.rawPath)
		if err != nil {
			return bson.RawValue{}, false, err
		}
		changed := curVal.Type != sumVal.Type || !bytes.Equal(curVal.Value, sumVal.Value)
		return sumVal, changed, nil
	default:
		return bson.RawValue{}, false, fmt.Errorf("Mongo gateway unsupported positional operator on %q", op.rawPath)
	}
}

func rewriteRawBSONSubDoc(doc []byte, path []string, op positionalUpdateOp) ([]byte, bool, error) {
	contents, ok := rawBSONContainerContents(bson.RawValue{Type: bson.TypeEmbeddedDocument, Value: doc})
	if !ok {
		return nil, false, errors.New("Mongo gateway malformed BSON embedded document")
	}
	target := path[0]
	isLeaf := len(path) == 1

	idx, out := bsoncore.AppendDocumentStart(make([]byte, 0, len(doc)+32))
	found := false
	changed := false

	for len(contents) > 0 {
		elem, next, ok := bsoncore.ReadElement(contents)
		if !ok {
			return nil, false, errors.New("Mongo gateway malformed BSON element")
		}
		if elem.Key() != target {
			out = append(out, elem...)
			contents = next
			continue
		}
		found = true
		rv, err := elem.ValueErr()
		if err != nil {
			return nil, false, err
		}
		curVal := bson.RawValue{Type: bson.Type(rv.Type), Value: rv.Data}
		if isLeaf {
			switch op.op {
			case positionalOpSet:
				if curVal.Type == op.value.Type && bytes.Equal(curVal.Value, op.value.Value) {
					out = append(out, elem...)
				} else {
					changed = true
					out = bsoncore.AppendValueElement(out, target, bsoncore.Value{
						Type: bsoncore.Type(op.value.Type),
						Data: op.value.Value,
					})
				}
			case positionalOpUnset:
				// Omit element.
				changed = true
			case positionalOpInc:
				sumVal, err := addRawBSONNumeric(curVal, op.value, op.rawPath)
				if err != nil {
					return nil, false, err
				}
				if curVal.Type == sumVal.Type && bytes.Equal(curVal.Value, sumVal.Value) {
					out = append(out, elem...)
				} else {
					changed = true
					out = bsoncore.AppendValueElement(out, target, bsoncore.Value{
						Type: bsoncore.Type(sumVal.Type),
						Data: sumVal.Value,
					})
				}
			}
		} else {
			if curVal.Type != bson.TypeEmbeddedDocument {
				if op.op == positionalOpUnset {
					out = append(out, elem...)
				} else {
					return nil, false, fmt.Errorf("Mongo gateway cannot traverse non-document field %q", target)
				}
			} else {
				subDoc, subChanged, err := rewriteRawBSONSubDoc(curVal.Value, path[1:], op)
				if err != nil {
					return nil, false, err
				}
				if subChanged {
					changed = true
					out = bsoncore.AppendDocumentElement(out, target, subDoc)
				} else {
					out = append(out, elem...)
				}
			}
		}
		contents = next
	}

	if !found && op.op != positionalOpUnset {
		// Create missing leaf (or nested sub-docs) for $set or $inc.
		changed = true
		out = appendNestedMissingRawBSONField(out, path, op.value)
	}

	var err error
	out, err = bsoncore.AppendDocumentEnd(out, idx)
	if err != nil {
		return nil, false, err
	}
	return out, changed, nil
}

func appendNestedMissingRawBSONField(dst []byte, path []string, val bson.RawValue) []byte {
	if len(path) == 1 {
		return bsoncore.AppendValueElement(dst, path[0], bsoncore.Value{
			Type: bsoncore.Type(val.Type),
			Data: val.Value,
		})
	}
	subIdx, b := bsoncore.AppendDocumentElementStart(dst, path[0])
	b = appendNestedMissingRawBSONField(b, path[1:], val)
	b, _ = bsoncore.AppendDocumentEnd(b, subIdx)
	return b
}

func addRawBSONNumeric(curVal, delta bson.RawValue, fieldPath string) (bson.RawValue, error) {
	if !mongoMutationNumeric(curVal) {
		return bson.RawValue{}, fmt.Errorf("Mongo gateway $inc cannot apply to non-numeric element at %q", fieldPath)
	}
	if curVal.Type == bson.TypeDouble || delta.Type == bson.TypeDouble {
		cf, ok := bsonNumericToFloat64(curVal)
		if !ok {
			return bson.RawValue{}, fmt.Errorf("Mongo gateway $inc cannot convert current value at %q to float64", fieldPath)
		}
		df, ok := bsonNumericToFloat64(delta)
		if !ok {
			return bson.RawValue{}, fmt.Errorf("Mongo gateway $inc cannot convert delta at %q to float64", fieldPath)
		}
		sum := cf + df
		return bson.RawValue{Type: bson.TypeDouble, Value: bsoncore.AppendDouble(nil, sum)}, nil
	}
	ci, ok := strictBSONInt64(curVal)
	if !ok {
		return bson.RawValue{}, fmt.Errorf("Mongo gateway $inc cannot convert current value at %q to int64", fieldPath)
	}
	di, ok := strictBSONInt64(delta)
	if !ok {
		return bson.RawValue{}, fmt.Errorf("Mongo gateway $inc cannot convert delta at %q to int64", fieldPath)
	}
	if (di > 0 && ci > math.MaxInt64-di) || (di < 0 && ci < math.MinInt64-di) {
		return bson.RawValue{}, fmt.Errorf("Mongo gateway $inc integer overflow on %q", fieldPath)
	}
	sum := ci + di
	if curVal.Type == bson.TypeInt32 && delta.Type == bson.TypeInt32 && sum >= math.MinInt32 && sum <= math.MaxInt32 {
		return bson.RawValue{Type: bson.TypeInt32, Value: bsoncore.AppendInt32(nil, int32(sum))}, nil
	}
	return bson.RawValue{Type: bson.TypeInt64, Value: bsoncore.AppendInt64(nil, sum)}, nil
}

// runPositionalElemMatchUpdateOne executes an updateOne whose filter includes $elemMatch predicates.
func (s *Server) runPositionalElemMatchUpdateOne(col *collections.Collection, update mongoUpdateItem) (bool, bool, error) {
	for attempt := 0; attempt < mongoFilterWriteMaxAttempts; attempt++ {
		key, found, err := s.selectPositionalElemMatchWriteKey(col, update)
		if err != nil || !found {
			return false, false, err
		}
		materializer, err := storedDocumentMaterializerForCollection(col)
		if err != nil {
			return false, false, err
		}
		if update.budget != nil {
			if err := update.budget.checkDeadline(); err != nil {
				_ = materializer.Close()
				return false, false, err
			}
		}
		predicateMatched := false
		matched, modified, err := col.Update(key, func(stored []byte) ([]byte, bool, error) {
			predicateMatched = false
			raw, err := storedDocumentToBSON(col, materializer, stored)
			if err != nil {
				return nil, false, err
			}
			m1, err := documentMatchesPlan(raw, update.plan)
			if err != nil || !m1 {
				return nil, false, err
			}
			m2, err := documentMatchesPositionalElemMatch(raw, update.elemMatchPreds)
			if err != nil || !m2 {
				return nil, false, err
			}
			predicateMatched = true
			update.key = key
			return applyMongoUpdateToStoredDocument(col, materializer, update, stored)
		})
		_ = materializer.Close()
		if !matched {
			predicateMatched = false
		}
		if err != nil || predicateMatched {
			return matched, modified, err
		}
		update.budget.refundTargetKey(len(key))
	}
	return false, false, fmt.Errorf("Mongo gateway filter write exceeded %d predicate-drift retries", mongoFilterWriteMaxAttempts)
}

func (s *Server) selectPositionalElemMatchWriteKey(col *collections.Collection, update mongoUpdateItem) ([]byte, bool, error) {
	materializer, err := storedDocumentMaterializerForCollection(col)
	if err != nil {
		return nil, false, err
	}
	defer materializer.Close()
	var key []byte
	if exactID, ok := planExactIDKey(update.plan); ok {
		if err := update.budget.charge(); err != nil {
			return nil, false, err
		}
		raw, err := col.Get(exactID)
		if err != nil {
			if errors.Is(err, tree.ErrKeyNotFound) {
				return nil, false, nil
			}
			return nil, false, err
		}
		if len(raw) == 0 {
			return nil, false, nil
		}
		doc, err := storedDocumentToBSON(col, materializer, raw)
		if err != nil {
			return nil, false, err
		}
		m1, err := documentMatchesPlan(doc, update.plan)
		if err != nil || !m1 {
			return nil, false, err
		}
		m2, err := documentMatchesPositionalElemMatch(doc, update.elemMatchPreds)
		if err != nil || !m2 {
			return nil, false, err
		}
		if err := update.budget.reserveTargetKey(len(exactID)); err != nil {
			return nil, false, err
		}
		return exactID, true, nil
	}
	limit := s.maxFindScanDocuments()
	if update.budget != nil && mongoWriteScanLookahead(update.budget.examinedRemaining) < limit {
		limit = mongoWriteScanLookahead(update.budget.examinedRemaining)
	}
	truncated, err := col.ScanDocumentsFunc(limit, func(record collections.DocumentRecord) (bool, error) {
		if err := update.budget.charge(); err != nil {
			return false, err
		}
		doc, err := storedDocumentToBSON(col, materializer, record.Document)
		if err != nil {
			return false, err
		}
		m1, err := documentMatchesPlan(doc, update.plan)
		if err != nil || !m1 {
			return err == nil, err
		}
		m2, err := documentMatchesPositionalElemMatch(doc, update.elemMatchPreds)
		if err != nil || !m2 {
			return err == nil, err
		}
		id := bson.Raw(doc).Lookup("_id")
		if id.IsZero() {
			return false, errors.New("Mongo gateway selected document has no _id")
		}
		key, err = encodePrimaryKey(id)
		if err == nil {
			err = update.budget.reserveTargetKey(len(key))
		}
		return false, err
	})
	if err != nil {
		return nil, false, err
	}
	if truncated {
		return nil, false, fmt.Errorf("Mongo gateway filter write requires a bounded scan and exceeded %d documents", s.maxFindScanDocuments())
	}
	return key, len(key) != 0, nil
}

func (s *Server) runPositionalElemMatchUpdateMany(col *collections.Collection, update mongoUpdateItem) (int32, int32, bool, error) {
	materializer, err := storedDocumentMaterializerForCollection(col)
	if err != nil {
		return 0, 0, false, err
	}
	defer materializer.Close()
	var keys [][]byte
	if _, ok := planExactIDKey(update.plan); ok {
		k, found, err := s.selectPositionalElemMatchWriteKey(col, update)
		if err != nil {
			return 0, 0, false, err
		}
		if !found {
			return 0, 0, false, nil
		}
		keys = [][]byte{k}
	} else {
		limit := s.maxFindScanDocuments()
		if update.budget != nil && mongoWriteScanLookahead(update.budget.examinedRemaining) < limit {
			limit = mongoWriteScanLookahead(update.budget.examinedRemaining)
		}
		truncated, err := col.ScanDocumentsFunc(limit, func(record collections.DocumentRecord) (bool, error) {
			if err := update.budget.charge(); err != nil {
				return false, err
			}
			doc, err := storedDocumentToBSON(col, materializer, record.Document)
			if err != nil {
				return false, err
			}
			m1, err := documentMatchesPlan(doc, update.plan)
			if err != nil || !m1 {
				return err == nil, err
			}
			m2, err := documentMatchesPositionalElemMatch(doc, update.elemMatchPreds)
			if err != nil || !m2 {
				return err == nil, err
			}
			id := bson.Raw(doc).Lookup("_id")
			if id.IsZero() {
				return false, errors.New("Mongo gateway selected document has no _id")
			}
			key, err := encodePrimaryKey(id)
			if err != nil {
				return false, err
			}
			if err := update.budget.reserveTargetKey(len(key)); err != nil {
				return false, err
			}
			keys = append(keys, key)
			return true, nil
		})
		if err != nil {
			return 0, 0, false, err
		}
		if truncated {
			return 0, 0, false, fmt.Errorf("Mongo gateway multi update requires a bounded scan and exceeded %d documents", s.maxFindScanDocuments())
		}
	}
	var matched, modified int32
	for _, key := range keys {
		item := update
		item.multi, item.exactID, item.key = false, false, key
		if update.budget != nil {
			if err := update.budget.checkDeadline(); err != nil {
				return matched, modified, false, err
			}
		}
		predicateMatched := false
		matchedOne, modifiedOne, err := col.Update(key, func(stored []byte) ([]byte, bool, error) {
			predicateMatched = false
			raw, err := storedDocumentToBSON(col, materializer, stored)
			if err != nil {
				return nil, false, err
			}
			m1, err := documentMatchesPlan(raw, update.plan)
			if err != nil || !m1 {
				return nil, false, err
			}
			m2, err := documentMatchesPositionalElemMatch(raw, update.elemMatchPreds)
			if err != nil || !m2 {
				return nil, false, err
			}
			predicateMatched = true
			return applyMongoUpdateToStoredDocument(col, materializer, item, stored)
		})
		if err != nil {
			return matched, modified, false, err
		}
		if !matchedOne {
			predicateMatched = false
		}
		if predicateMatched {
			matched++
		}
		if modifiedOne {
			modified++
		}
	}
	return matched, modified, false, nil
}

func planExactIDKey(plan findPlan) ([]byte, bool) {
	if len(plan.orBranches) > 0 {
		return nil, false
	}
	for _, pred := range plan.predicates {
		if !pred.negate && pred.field == "_id" && pred.op == findPredicateEq && len(pred.values) == 1 {
			if key, err := encodePrimaryKey(pred.values[0]); err == nil && len(key) > 0 {
				return key, true
			}
		}
	}
	return nil, false
}

func updateDocumentHasPositionalOp(updateDoc wire.Document) bool {
	elems, err := bson.Raw(updateDoc).Elements()
	if err != nil {
		return false
	}
	for _, opElem := range elems {
		if !strings.HasPrefix(opElem.Key(), "$") {
			continue
		}
		fieldsDoc, ok := opElem.Value().DocumentOK()
		if !ok {
			continue
		}
		fElems, err := fieldsDoc.Elements()
		if err != nil {
			continue
		}
		for _, fe := range fElems {
			if _, kind, _, err := parsePositionalPath(fe.Key()); err == nil && kind != positionalNone {
				return true
			}
		}
	}
	return false
}
