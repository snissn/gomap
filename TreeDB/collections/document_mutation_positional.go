package collections

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"

	"github.com/buger/jsonparser"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

type positionalKind uint8

const (
	positionalNone  positionalKind = iota
	positionalFirst                // $
	positionalAll                  // $[]
)

const maxPositionalBSONBytes = 16 * 1024 * 1024

type parsedPositionalMutationOp struct {
	op        FieldMutation
	arrayPath []string
	arrayKey  string
	kind      positionalKind
	subPath   []string
}

// mutationHasPositionalOps reports whether any operation in mut uses a
// positional array operator ($ or $[]). Zero allocations on non-positional paths.
func mutationHasPositionalOps(mut DocumentMutation) bool {
	for i := range mut.Ops {
		if strings.Contains(mut.Ops[i].Path, ".$") {
			return true
		}
	}
	return false
}

// parsePositionalMutationPath validates path structure and classifies it as
// non-positional or single-level positional ($ or $[]).
func parsePositionalMutationPath(path string) (arrayPath []string, kind positionalKind, subPath []string, err error) {
	if path == "" {
		return nil, positionalNone, nil, errors.New("path cannot be empty")
	}
	if path[0] == '.' {
		return nil, positionalNone, nil, errors.New("empty path segment")
	}
	if path[len(path)-1] == '.' {
		return nil, positionalNone, nil, errors.New("trailing dot in path")
	}

	// Fast zero-allocation scan for non-positional paths.
	if !strings.Contains(path, "$") {
		if err := validateMutationPath(path); err != nil {
			return nil, positionalNone, nil, err
		}
		return nil, positionalNone, nil, nil
	}

	segments := strings.Split(path, ".")
	if len(segments) > documentMutationMaxPathDepth {
		return nil, positionalNone, nil, fmt.Errorf("path exceeds max depth %d", documentMutationMaxPathDepth)
	}
	posIdx := -1
	for i, seg := range segments {
		if seg == "" {
			return nil, positionalNone, nil, errors.New("empty path segment")
		}
		if seg == "$" || seg == "$[]" {
			if i == 0 {
				return nil, positionalNone, nil, errors.New("positional operator cannot be the root segment")
			}
			if posIdx >= 0 {
				return nil, positionalNone, nil, errors.New("multiple positional operators in path are not supported")
			}
			posIdx = i
			if seg == "$" {
				kind = positionalFirst
			} else {
				kind = positionalAll
			}
			continue
		}
		if seg[0] == '$' {
			return nil, positionalNone, nil, errors.New("path segment cannot start with '$'")
		}
	}
	if posIdx < 0 {
		return nil, positionalNone, nil, nil
	}
	return segments[:posIdx], kind, segments[posIdx+1:], nil
}

// validateMutationOpPath validates a mutation operator's target path, allowing
// single-level positional $ and $[] operators on $set, $inc, and $unset.
func validateMutationOpPath(op FieldMutationOp, path string) error {
	_, kind, _, err := parsePositionalMutationPath(path)
	if err != nil {
		return err
	}
	if kind != positionalNone {
		switch op {
		case FieldOpSet, FieldOpInc, FieldOpUnset:
		default:
			token := "$"
			if kind == positionalAll {
				token = "$[]"
			}
			return fmt.Errorf("positional %q operator is only supported for $set, $inc, and $unset", token)
		}
	}
	return nil
}

func isPositiveArrayElementFilterOp(op FilterOp) bool {
	switch op {
	case FilterOpEq, FilterOpGt, FilterOpGte, FilterOpLt, FilterOpLte,
		FilterOpIn, FilterOpRegex, FilterOpElemMatch, FilterOpType,
		FilterOpAll, FilterOpMod:
		return true
	default:
		return false
	}
}

func filterHasArrayPredicateForPath(arrayKey string, filter DocumentFilter) bool {
	prefix := arrayKey + "."
	for i := range filter.Predicates {
		p := &filter.Predicates[i]
		if !isPositiveArrayElementFilterOp(p.Op) {
			continue
		}
		if p.Field == arrayKey || strings.HasPrefix(p.Field, prefix) {
			return true
		}
	}
	return false
}

// validatePositionalMutationAgainstFilter verifies filter-dependent constraints
// for positional updates (rejecting positional upserts and requiring a positive
// array predicate for positional '$').
func validatePositionalMutationAgainstFilter(mut DocumentMutation, filter *DocumentFilter, upsert bool) error {
	if !mutationHasPositionalOps(mut) {
		return nil
	}
	if upsert {
		return errors.New("collections: positional '$' or '$[]' operators are not supported on upsert")
	}
	for i := range mut.Ops {
		op := &mut.Ops[i]
		arrayPath, kind, _, err := parsePositionalMutationPath(op.Path)
		if err != nil {
			return fmt.Errorf("collections: mutation op[%d] path %q: %w", i, op.Path, err)
		}
		if kind == positionalFirst {
			arrayKey := strings.Join(arrayPath, ".")
			if filter == nil || !filterHasArrayPredicateForPath(arrayKey, *filter) {
				return fmt.Errorf("collections: positional '$' operator on %q requires a matching array predicate in the filter", op.Path)
			}
		}
	}
	return nil
}

func parseOrderedPositionalMutationOps(mut DocumentMutation) ([]parsedPositionalMutationOp, error) {
	ordered := make([]parsedPositionalMutationOp, len(mut.Ops))
	for i := range mut.Ops {
		op := mut.Ops[i]
		arrayPath, kind, subPath, pErr := parsePositionalMutationPath(op.Path)
		if pErr != nil {
			return nil, fmt.Errorf("collections: mutation op[%d] path %q: %w", i, op.Path, pErr)
		}
		var arrayKey string
		if kind != positionalNone {
			arrayKey = strings.Join(arrayPath, ".")
		}
		ordered[i] = parsedPositionalMutationOp{
			op:        op,
			arrayPath: arrayPath,
			arrayKey:  arrayKey,
			kind:      kind,
			subPath:   subPath,
		}
	}
	return ordered, nil
}

func (c *Collection) mutatePositionalDocument(id []byte, format DocumentFormat, mut DocumentMutation) (MutateResult, error) {
	var mat *StoredDocumentJSONMaterializer
	if format == DocumentFormatTemplateV1 {
		var err error
		mat, err = c.NewStoredDocumentJSONMaterializer()
		if err != nil {
			return MutateResult{}, err
		}
		defer func() { _ = mat.Close() }()
	}
	var jsonScratch []byte
	matched, modified, err := c.updateWithChangeOpUnchecked(id, func(current []byte) ([]byte, bool, error) {
		return applyStoredDocumentMutationWithFilter(format, current, nil, mut, mat, &jsonScratch)
	}, ChangeOpUpdate, nil)
	if err != nil {
		return MutateResult{}, err
	}
	if !matched {
		return MutateResult{}, nil
	}
	res := MutateResult{MatchedCount: 1}
	if modified {
		res.ModifiedCount = 1
	}
	return res, nil
}

func applyStoredDocumentMutationWithFilter(
	format DocumentFormat,
	current []byte,
	compiledFilter *compiledDocumentFilter,
	mut DocumentMutation,
	mat *StoredDocumentJSONMaterializer,
	jsonScratch *[]byte,
) ([]byte, bool, error) {
	if !mutationHasPositionalOps(mut) {
		return applyStoredDocumentMutation(format, current, mut, mat, jsonScratch)
	}
	switch format {
	case DocumentFormatBSON:
		return applyDocumentMutationBSONWithFilter(current, compiledFilter, mut)
	case DocumentFormatTemplateV1:
		if mat == nil {
			return nil, false, errors.New("collections: missing template-v1 materializer")
		}
		raw, err := mat.MaterializeJSONInto((*jsonScratch)[:0], current)
		if err != nil {
			return nil, false, err
		}
		*jsonScratch = raw
		updatedJSON, changed, err := applyDocumentMutationJSONWithFilter(raw, compiledFilter, mut)
		if err != nil || !changed {
			return nil, false, err
		}
		encoded, err := EncodeTemplateV1DocumentJSON(updatedJSON)
		if err != nil {
			return nil, false, err
		}
		return encoded, true, nil
	default:
		return applyDocumentMutationJSONWithFilter(current, compiledFilter, mut)
	}
}

// --- BSON Positional Execution ---

func fieldValueToBSONCoreValue(v FieldValue) (bsoncore.Value, error) {
	if typ, raw, ok := encodeFieldValueToBSONRawValue(v); ok {
		return bsoncore.Value{Type: bsoncore.Type(typ), Data: raw}, nil
	}
	if v.Kind == FieldValueRawJSON {
		var anyVal any
		if err := bson.UnmarshalExtJSON(v.Bytes, false, &anyVal); err != nil {
			return bsoncore.Value{}, err
		}
		t, raw, err := bson.MarshalValue(anyVal)
		if err != nil {
			return bsoncore.Value{}, err
		}
		return bsoncore.Value{Type: bsoncore.Type(t), Data: raw}, nil
	}
	return bsoncore.Value{}, fmt.Errorf("collections: unsupported FieldValue kind %d for BSON", v.Kind)
}

func bsonElemMatchesCompiledPredicate(el bsoncore.Value, p *compiledFieldPredicate) (bool, error) {
	switch p.op {
	case FilterOpElemMatch:
		if p.elemMatch == nil {
			return false, nil
		}
		return p.elemMatch.matchBSONElement(el)
	case FilterOpAll:
		for _, target := range p.values {
			cmp, err := compareBSONValueWithFieldValueFast(el, target)
			if err == nil && cmp == 0 {
				return true, nil
			}
		}
		return false, nil
	default:
		return p.matchBSONScalar(el)
	}
}

func findFirstMatchingBSONArrayIndex(arrData []byte, arrayPath []string, arrayKey string, cf *compiledDocumentFilter) (int, error) {
	if cf == nil {
		return -1, fmt.Errorf("collections: positional '$' operator on %q requires a matching array predicate in the filter", arrayKey)
	}
	prefix := arrayKey + "."
	var directPreds []*compiledFieldPredicate
	type subPred struct {
		pred    *compiledFieldPredicate
		subSegs []string
	}
	var subPreds []subPred
	for i := range cf.predicates {
		p := &cf.predicates[i]
		if !isPositiveArrayElementFilterOp(p.op) {
			continue
		}
		if p.field == arrayKey {
			directPreds = append(directPreds, p)
		} else if strings.HasPrefix(p.field, prefix) {
			segs := p.pathSegments()
			if len(segs) > len(arrayPath) {
				subPreds = append(subPreds, subPred{pred: p, subSegs: segs[len(arrayPath):]})
			}
		}
	}
	if len(directPreds) == 0 && len(subPreds) == 0 {
		return -1, fmt.Errorf("collections: positional '$' operator on %q requires a matching array predicate in the filter", arrayKey)
	}

	foundIdx := -1
	elemIdx := 0
	err := iterateBSONArray(arrData, func(el bsoncore.Value) (bool, error) {
		allMatch := true
		for _, p := range directPreds {
			ok, err := bsonElemMatchesCompiledPredicate(el, p)
			if err != nil {
				return false, err
			}
			if !ok {
				allMatch = false
				break
			}
		}
		if allMatch && len(subPreds) > 0 {
			if el.Type != bsoncore.TypeEmbeddedDocument {
				allMatch = false
			} else {
				subDoc := bsoncore.Document(el.Data)
				for _, sp := range subPreds {
					val, ok := lookupBSONPathSegs(subDoc, sp.subSegs)
					if !ok {
						if !sp.pred.matchesMissingField() {
							allMatch = false
							break
						}
						continue
					}
					m, err := sp.pred.matchBSONValue(val)
					if err != nil {
						return false, err
					}
					if !m {
						allMatch = false
						break
					}
				}
			}
		}
		if allMatch {
			foundIdx = elemIdx
			return false, nil
		}
		elemIdx++
		return true, nil
	})
	if err != nil {
		return -1, err
	}
	return foundIdx, nil
}

func applyDocumentMutationBSONWithFilter(current []byte, compiledFilter *compiledDocumentFilter, mut DocumentMutation) ([]byte, bool, error) {
	if !mutationHasPositionalOps(mut) {
		return applyDocumentMutationBSON(current, mut)
	}
	if err := bsoncore.Document(current).Validate(); err != nil {
		return nil, false, err
	}
	orderedOps, err := parseOrderedPositionalMutationOps(mut)
	if err != nil {
		return nil, false, err
	}

	// Resolve positional '$' indices ONCE per arrayKey against the pre-mutation document.
	var resolvedMatchIdx map[string]int
	origDoc := bsoncore.Document(current)
	for i := range orderedOps {
		op := &orderedOps[i]
		if op.kind != positionalFirst {
			continue
		}
		if _, already := resolvedMatchIdx[op.arrayKey]; already {
			continue
		}
		arrVal, ok := lookupBSONPathSegs(origDoc, op.arrayPath)
		if !ok {
			return nil, false, fmt.Errorf("collections: positional '$' target array %q not found", op.arrayKey)
		}
		if arrVal.Type != bsoncore.TypeArray {
			return nil, false, fmt.Errorf("collections: positional update target %q must be an array", op.arrayKey)
		}
		idx, err := findFirstMatchingBSONArrayIndex(arrVal.Data, op.arrayPath, op.arrayKey, compiledFilter)
		if err != nil {
			return nil, false, err
		}
		if idx < 0 {
			return nil, false, fmt.Errorf("collections: positional '$' operator did not match any element in %q", op.arrayKey)
		}
		if resolvedMatchIdx == nil {
			resolvedMatchIdx = make(map[string]int, 2)
		}
		resolvedMatchIdx[op.arrayKey] = idx
	}

	cur := current
	totalChanged := false

	for i := 0; i < len(orderedOps); {
		if orderedOps[i].kind == positionalNone {
			j := i + 1
			for j < len(orderedOps) && orderedOps[j].kind == positionalNone {
				j++
			}
			next, changed, err := applyDocumentMutationBSON(cur, DocumentMutation{Ops: mut.Ops[i:j], Now: mut.Now})
			if err != nil {
				return nil, false, err
			}
			if changed {
				cur = next
				totalChanged = true
			}
			i = j
			continue
		}
		op := &orderedOps[i]
		matchIdx := -1
		if op.kind == positionalFirst {
			matchIdx = resolvedMatchIdx[op.arrayKey]
		}
		next, changed, err := applySinglePositionalOpBSON(cur, op, matchIdx)
		if err != nil {
			return nil, false, err
		}
		if changed {
			cur = next
			totalChanged = true
		}
		i++
	}

	if !totalChanged {
		return nil, false, nil
	}
	return cur, true, nil
}

func applySinglePositionalOpBSON(doc []byte, op *parsedPositionalMutationOp, matchIdx int) ([]byte, bool, error) {
	var encodedVal bsoncore.Value
	if op.op.Op == FieldOpSet || op.op.Op == FieldOpInc {
		var err error
		encodedVal, err = fieldValueToBSONCoreValue(op.op.Value)
		if err != nil {
			return nil, false, err
		}
	}
	out, found, changed, err := rewriteBSONDocForPositional(doc, op.arrayPath, op, encodedVal, matchIdx)
	if err != nil {
		return nil, false, err
	}
	if !found {
		if op.kind == positionalFirst {
			return nil, false, fmt.Errorf("collections: positional '$' target array %q not found", op.arrayKey)
		}
		if op.op.Op == FieldOpUnset {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("collections: positional '$[]' target array %q not found", op.arrayKey)
	}
	if !changed {
		return nil, false, nil
	}
	return out, true, nil
}

func rewriteBSONDocForPositional(
	doc []byte,
	remainingPath []string,
	op *parsedPositionalMutationOp,
	encodedVal bsoncore.Value,
	matchIdx int,
) ([]byte, bool, bool, error) {
	if len(doc) < 5 {
		return nil, false, false, errors.New("collections: malformed BSON document")
	}
	contents := doc[4 : len(doc)-1]
	targetKey := remainingPath[0]

	idx, out := bsoncore.AppendDocumentStart(make([]byte, 0, len(doc)+32))
	found := false
	changed := false

	for len(contents) > 0 {
		elem, next, ok := bsoncore.ReadElement(contents)
		if !ok {
			return nil, false, false, errors.New("collections: malformed BSON element")
		}
		contents = next
		key := elem.Key()
		if key != targetKey {
			out = append(out, elem...)
			continue
		}
		found = true
		val := elem.Value()
		if len(remainingPath) > 1 {
			if val.Type != bsoncore.TypeEmbeddedDocument {
				return nil, false, false, fmt.Errorf("collections: cannot traverse non-document field %q", targetKey)
			}
			subOut, subFound, subChanged, err := rewriteBSONDocForPositional(val.Data, remainingPath[1:], op, encodedVal, matchIdx)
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
			if val.Type != bsoncore.TypeArray {
				return nil, false, false, fmt.Errorf("collections: positional update target %q must be an array", op.arrayKey)
			}
			newArr, arrChanged, err := rewriteBSONArrayForPositional(val.Data, op, encodedVal, matchIdx)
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
	}

	var err error
	out, err = bsoncore.AppendDocumentEnd(out, idx)
	if err != nil {
		return nil, false, false, err
	}
	if len(out) > maxPositionalBSONBytes {
		return nil, false, false, fmt.Errorf("collections: positional update %q exceeds maximum BSON document size (%d bytes)", op.op.Path, maxPositionalBSONBytes)
	}
	return out, found, changed, nil
}

func rewriteBSONArrayForPositional(
	arrData []byte,
	op *parsedPositionalMutationOp,
	encodedVal bsoncore.Value,
	matchIdx int,
) ([]byte, bool, error) {
	if op.kind == positionalFirst && matchIdx < 0 {
		return nil, false, fmt.Errorf("collections: positional '$' operator did not match any element in %q", op.arrayKey)
	}
	if len(arrData) < 5 {
		return nil, false, errors.New("collections: malformed BSON array")
	}
	contents := arrData[4 : len(arrData)-1]

	arrStart, out := bsoncore.AppendArrayStart(make([]byte, 0, len(arrData)+32))
	changed := false
	elemIdx := 0

	for len(contents) > 0 {
		elem, next, ok := bsoncore.ReadElement(contents)
		if !ok {
			return nil, false, errors.New("collections: malformed BSON array element")
		}
		contents = next

		shouldUpdate := op.kind == positionalAll || elemIdx == matchIdx
		if !shouldUpdate {
			out = append(out, elem...)
			elemIdx++
			continue
		}

		curVal := elem.Value()
		elemKey := elem.Key()

		if len(op.subPath) == 0 {
			switch op.op.Op {
			case FieldOpSet:
				if curVal.Type == encodedVal.Type && bytes.Equal(curVal.Data, encodedVal.Data) {
					out = append(out, elem...)
				} else {
					changed = true
					out = bsoncore.AppendValueElement(out, elemKey, encodedVal)
				}
			case FieldOpUnset:
				if curVal.Type == bsoncore.TypeNull {
					out = append(out, elem...)
				} else {
					changed = true
					out = bsoncore.AppendNullElement(out, elemKey)
				}
			case FieldOpInc:
				var elemChanged bool
				var err error
				out, elemChanged, err = appendBSONIncElement(out, elemKey, curVal, op.op.Value)
				if err != nil {
					return nil, false, err
				}
				if elemChanged {
					changed = true
				}
			}
		} else {
			if curVal.Type != bsoncore.TypeEmbeddedDocument {
				return nil, false, fmt.Errorf("collections: positional update %q requires array elements to be documents", op.op.Path)
			}
			newDoc, docChanged, err := rewriteBSONSubDocForPositional(curVal.Data, op.subPath, op, encodedVal)
			if err != nil {
				return nil, false, err
			}
			if docChanged {
				changed = true
				out = bsoncore.AppendDocumentElement(out, elemKey, newDoc)
			} else {
				out = append(out, elem...)
			}
		}

		if len(out) > maxPositionalBSONBytes {
			return nil, false, fmt.Errorf("collections: positional update %q exceeds maximum BSON document size (%d bytes)", op.op.Path, maxPositionalBSONBytes)
		}
		elemIdx++
	}

	if op.kind == positionalFirst && matchIdx >= elemIdx {
		return nil, false, fmt.Errorf("collections: positional '$' operator did not match any element in %q", op.arrayKey)
	}

	var err error
	out, err = bsoncore.AppendArrayEnd(out, arrStart)
	if err != nil {
		return nil, false, err
	}
	return out, changed, nil
}

func rewriteBSONSubDocForPositional(
	doc []byte,
	path []string,
	op *parsedPositionalMutationOp,
	encodedVal bsoncore.Value,
) ([]byte, bool, error) {
	if len(doc) < 5 {
		return nil, false, errors.New("collections: malformed BSON embedded document")
	}
	contents := doc[4 : len(doc)-1]
	target := path[0]
	isLeaf := len(path) == 1

	idx, out := bsoncore.AppendDocumentStart(make([]byte, 0, len(doc)+32))
	found := false
	changed := false

	for len(contents) > 0 {
		elem, next, ok := bsoncore.ReadElement(contents)
		if !ok {
			return nil, false, errors.New("collections: malformed BSON element")
		}
		contents = next
		if elem.Key() != target {
			out = append(out, elem...)
			continue
		}
		found = true
		curVal := elem.Value()
		if isLeaf {
			switch op.op.Op {
			case FieldOpSet:
				if curVal.Type == encodedVal.Type && bytes.Equal(curVal.Data, encodedVal.Data) {
					out = append(out, elem...)
				} else {
					changed = true
					out = bsoncore.AppendValueElement(out, target, encodedVal)
				}
			case FieldOpUnset:
				changed = true
			case FieldOpInc:
				var elemChanged bool
				var err error
				out, elemChanged, err = appendBSONIncElement(out, target, curVal, op.op.Value)
				if err != nil {
					return nil, false, err
				}
				if elemChanged {
					changed = true
				}
			}
		} else {
			if curVal.Type != bsoncore.TypeEmbeddedDocument {
				if op.op.Op == FieldOpUnset {
					out = append(out, elem...)
				} else {
					return nil, false, fmt.Errorf("collections: cannot traverse non-document field %q", target)
				}
			} else {
				subDoc, subChanged, err := rewriteBSONSubDocForPositional(curVal.Data, path[1:], op, encodedVal)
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
	}

	if !found && op.op.Op != FieldOpUnset {
		changed = true
		out = appendNestedMissingBSONCoreField(out, path, encodedVal)
	}

	var err error
	out, err = bsoncore.AppendDocumentEnd(out, idx)
	if err != nil {
		return nil, false, err
	}
	return out, changed, nil
}

func appendNestedMissingBSONCoreField(dst []byte, path []string, val bsoncore.Value) []byte {
	if len(path) == 1 {
		return bsoncore.AppendValueElement(dst, path[0], val)
	}
	subIdx, b := bsoncore.AppendDocumentElementStart(dst, path[0])
	b = appendNestedMissingBSONCoreField(b, path[1:], val)
	b, _ = bsoncore.AppendDocumentEnd(b, subIdx)
	return b
}

// --- JSON / Template-V1 Positional Execution ---

func jsonElemMatchesCompiledPredicate(elRaw []byte, elDT jsonparser.ValueType, p *compiledFieldPredicate) (bool, error) {
	switch p.op {
	case FilterOpElemMatch:
		if p.elemMatch == nil {
			return false, nil
		}
		return p.elemMatch.matchJSONElement(elRaw, elDT)
	case FilterOpAll:
		for _, target := range p.values {
			cmp, ok := compareJSONScalarWithFieldValue(elRaw, elDT, target)
			if ok && cmp == 0 {
				return true, nil
			}
		}
		return false, nil
	default:
		return p.matchJSONScalar(elRaw, elDT)
	}
}

func findFirstMatchingJSONArrayIndex(arrRaw []byte, arrayPath []string, arrayKey string, cf *compiledDocumentFilter) (int, error) {
	if cf == nil {
		return -1, fmt.Errorf("collections: positional '$' operator on %q requires a matching array predicate in the filter", arrayKey)
	}
	prefix := arrayKey + "."
	var directPreds []*compiledFieldPredicate
	type subPred struct {
		pred    *compiledFieldPredicate
		subSegs []string
	}
	var subPreds []subPred
	for i := range cf.predicates {
		p := &cf.predicates[i]
		if !isPositiveArrayElementFilterOp(p.op) {
			continue
		}
		if p.field == arrayKey {
			directPreds = append(directPreds, p)
		} else if strings.HasPrefix(p.field, prefix) {
			segs := p.pathSegments()
			if len(segs) > len(arrayPath) {
				subPreds = append(subPreds, subPred{pred: p, subSegs: segs[len(arrayPath):]})
			}
		}
	}
	if len(directPreds) == 0 && len(subPreds) == 0 {
		return -1, fmt.Errorf("collections: positional '$' operator on %q requires a matching array predicate in the filter", arrayKey)
	}

	foundIdx := -1
	elemIdx := 0
	var matchErr error
	_, err := jsonparser.ArrayEach(arrRaw, func(elRaw []byte, elDT jsonparser.ValueType, _ int, _ error) {
		if foundIdx >= 0 || matchErr != nil {
			return
		}
		allMatch := true
		for _, p := range directPreds {
			ok, err := jsonElemMatchesCompiledPredicate(elRaw, elDT, p)
			if err != nil {
				matchErr = err
				return
			}
			if !ok {
				allMatch = false
				break
			}
		}
		if allMatch && len(subPreds) > 0 {
			if elDT != jsonparser.Object {
				allMatch = false
			} else {
				for _, sp := range subPreds {
					val, dt, _, getErr := jsonparser.Get(elRaw, sp.subSegs...)
					if getErr != nil {
						if errors.Is(getErr, jsonparser.KeyPathNotFoundError) {
							if !sp.pred.matchesMissingField() {
								allMatch = false
								break
							}
							continue
						}
						matchErr = getErr
						return
					}
					m, err := sp.pred.matchJSONValue(val, dt)
					if err != nil {
						matchErr = err
						return
					}
					if !m {
						allMatch = false
						break
					}
				}
			}
		}
		if allMatch {
			foundIdx = elemIdx
			return
		}
		elemIdx++
	})
	if matchErr != nil {
		return -1, matchErr
	}
	if err != nil {
		return -1, err
	}
	return foundIdx, nil
}

func applyDocumentMutationJSONWithFilter(current []byte, compiledFilter *compiledDocumentFilter, mut DocumentMutation) ([]byte, bool, error) {
	if !mutationHasPositionalOps(mut) {
		return applyDocumentMutationJSON(current, mut)
	}
	orderedOps, err := parseOrderedPositionalMutationOps(mut)
	if err != nil {
		return nil, false, err
	}

	// Resolve positional '$' indices ONCE per arrayKey against the pre-mutation JSON document.
	var resolvedMatchIdx map[string]int
	for i := range orderedOps {
		op := &orderedOps[i]
		if op.kind != positionalFirst {
			continue
		}
		if _, already := resolvedMatchIdx[op.arrayKey]; already {
			continue
		}
		arrRaw, dt, _, getErr := jsonparser.Get(current, op.arrayPath...)
		if getErr != nil {
			if errors.Is(getErr, jsonparser.KeyPathNotFoundError) {
				return nil, false, fmt.Errorf("collections: positional '$' target array %q not found", op.arrayKey)
			}
			return nil, false, getErr
		}
		if dt != jsonparser.Array {
			return nil, false, fmt.Errorf("collections: positional update target %q must be an array", op.arrayKey)
		}
		idx, err := findFirstMatchingJSONArrayIndex(arrRaw, op.arrayPath, op.arrayKey, compiledFilter)
		if err != nil {
			return nil, false, err
		}
		if idx < 0 {
			return nil, false, fmt.Errorf("collections: positional '$' operator did not match any element in %q", op.arrayKey)
		}
		if resolvedMatchIdx == nil {
			resolvedMatchIdx = make(map[string]int, 2)
		}
		resolvedMatchIdx[op.arrayKey] = idx
	}

	cur := current
	totalChanged := false

	for i := 0; i < len(orderedOps); {
		if orderedOps[i].kind == positionalNone {
			j := i + 1
			for j < len(orderedOps) && orderedOps[j].kind == positionalNone {
				j++
			}
			next, changed, err := applyDocumentMutationJSON(cur, DocumentMutation{Ops: mut.Ops[i:j], Now: mut.Now})
			if err != nil {
				return nil, false, err
			}
			if changed {
				cur = next
				totalChanged = true
			}
			i = j
			continue
		}

		j := i + 1
		for j < len(orderedOps) && orderedOps[j].kind != positionalNone {
			j++
		}
		dec := json.NewDecoder(bytes.NewReader(cur))
		dec.UseNumber()
		var root map[string]any
		if err := dec.Decode(&root); err != nil {
			return nil, false, err
		}
		if root == nil {
			return nil, false, errors.New("collections: JSON document must be an object")
		}
		runChanged := false
		for k := i; k < j; k++ {
			op := &orderedOps[k]
			matchIdx := -1
			if op.kind == positionalFirst {
				matchIdx = resolvedMatchIdx[op.arrayKey]
			}
			changed, err := applySinglePositionalOpJSONMap(root, op, matchIdx)
			if err != nil {
				return nil, false, err
			}
			if changed {
				runChanged = true
			}
		}
		if runChanged {
			out, err := json.Marshal(root)
			if err != nil {
				return nil, false, err
			}
			cur = out
			totalChanged = true
		}
		i = j
	}

	if !totalChanged {
		return nil, false, nil
	}
	return cur, true, nil
}

func applySinglePositionalOpJSONMap(root map[string]any, op *parsedPositionalMutationOp, matchIdx int) (bool, error) {
	// Navigate intermediate objects to reach the parent of arrayPath[last].
	parent := root
	for i := 0; i < len(op.arrayPath)-1; i++ {
		seg := op.arrayPath[i]
		v, ok := parent[seg]
		if !ok {
			if op.kind == positionalFirst {
				return false, fmt.Errorf("collections: positional '$' target array %q not found", op.arrayKey)
			}
			if op.op.Op == FieldOpUnset {
				return false, nil
			}
			return false, fmt.Errorf("collections: positional '$[]' target array %q not found", op.arrayKey)
		}
		child, ok := v.(map[string]any)
		if !ok {
			return false, fmt.Errorf("collections: cannot traverse non-document field %q", seg)
		}
		parent = child
	}

	arrField := op.arrayPath[len(op.arrayPath)-1]
	rawArr, ok := parent[arrField]
	if !ok {
		if op.kind == positionalFirst {
			return false, fmt.Errorf("collections: positional '$' target array %q not found", op.arrayKey)
		}
		if op.op.Op == FieldOpUnset {
			return false, nil
		}
		return false, fmt.Errorf("collections: positional '$[]' target array %q not found", op.arrayKey)
	}
	arr, ok := rawArr.([]any)
	if !ok {
		return false, fmt.Errorf("collections: positional update target %q must be an array", op.arrayKey)
	}

	if op.kind == positionalFirst {
		if matchIdx < 0 || matchIdx >= len(arr) {
			return false, fmt.Errorf("collections: positional '$' operator did not match any element in %q", op.arrayKey)
		}
	}

	changed := false
	for elemIdx := range arr {
		if op.kind == positionalFirst && elemIdx != matchIdx {
			continue
		}
		if len(op.subPath) == 0 {
			nextVal, elemChanged, err := applyPositionalOpToJSONScalar(arr[elemIdx], &op.op)
			if err != nil {
				return false, err
			}
			if elemChanged {
				arr[elemIdx] = nextVal
				changed = true
			}
		} else {
			subMap, ok := arr[elemIdx].(map[string]any)
			if !ok {
				return false, fmt.Errorf("collections: positional update %q requires array elements to be documents", op.op.Path)
			}
			subChanged, err := applyPositionalOpToJSONSubDoc(subMap, op.subPath, &op.op)
			if err != nil {
				return false, err
			}
			if subChanged {
				changed = true
			}
		}
	}
	if changed {
		parent[arrField] = arr
	}
	return changed, nil
}

func applyPositionalOpToJSONScalar(cur any, op *FieldMutation) (any, bool, error) {
	switch op.Op {
	case FieldOpSet:
		nextVal, err := fieldValueToJSONAny(op.Value)
		if err != nil {
			return nil, false, err
		}
		if jsonValuesEqual(cur, nextVal) {
			return cur, false, nil
		}
		return nextVal, true, nil
	case FieldOpUnset:
		if cur == nil {
			return cur, false, nil
		}
		return nil, true, nil
	case FieldOpInc:
		curFV, ok := jsonAnyToFieldValue(cur)
		if !ok || (curFV.Kind != FieldValueInt32 && curFV.Kind != FieldValueInt64 && curFV.Kind != FieldValueFloat64) {
			return nil, false, fmt.Errorf("collections: cannot apply $inc to non-numeric JSON element in %q", op.Path)
		}
		if (curFV.Kind == FieldValueInt32 || curFV.Kind == FieldValueInt64) && (op.Value.Kind == FieldValueInt32 || op.Value.Kind == FieldValueInt64) {
			d := op.Value.Int64
			if d == 0 {
				return cur, false, nil
			}
			if (d > 0 && curFV.Int64 > math.MaxInt64-d) || (d < 0 && curFV.Int64 < math.MinInt64-d) {
				return nil, false, errors.New("collections: JSON $inc int64 overflow")
			}
			return curFV.Int64 + d, true, nil
		}
		cf := curFV.Float64
		if curFV.Kind != FieldValueFloat64 {
			cf = float64(curFV.Int64)
		}
		df := op.Value.Float64
		if op.Value.Kind != FieldValueFloat64 {
			df = float64(op.Value.Int64)
		}
		if df == 0 {
			return cur, false, nil
		}
		next := cf + df
		if math.IsNaN(next) || math.IsInf(next, 0) {
			return nil, false, errors.New("collections: JSON $inc float64 overflow")
		}
		return next, true, nil
	default:
		return nil, false, fmt.Errorf("collections: unsupported positional op %d on %q", op.Op, op.Path)
	}
}

func applyPositionalOpToJSONSubDoc(subDoc map[string]any, subPath []string, op *FieldMutation) (bool, error) {
	switch op.Op {
	case FieldOpSet:
		nextVal, err := fieldValueToJSONAny(op.Value)
		if err != nil {
			return false, err
		}
		if existing, found := getJSONMapPath(subDoc, subPath); found && jsonValuesEqual(existing, nextVal) {
			return false, nil
		}
		return setJSONMapPath(subDoc, subPath, nextVal)
	case FieldOpUnset:
		return unsetJSONMapPathLocal(subDoc, subPath), nil
	case FieldOpInc:
		cur, found := getJSONMapPath(subDoc, subPath)
		if !found {
			nextVal, err := fieldValueToJSONAny(op.Value)
			if err != nil {
				return false, err
			}
			return setJSONMapPath(subDoc, subPath, nextVal)
		}
		nextVal, changed, err := applyPositionalOpToJSONScalar(cur, op)
		if err != nil || !changed {
			return false, err
		}
		return setJSONMapPath(subDoc, subPath, nextVal)
	default:
		return false, fmt.Errorf("collections: unsupported positional op %d on %q", op.Op, op.Path)
	}
}

func unsetJSONMapPathLocal(root map[string]any, segs []string) bool {
	cur := root
	for i := 0; i < len(segs)-1; i++ {
		v, ok := cur[segs[i]]
		if !ok {
			return false
		}
		next, ok := v.(map[string]any)
		if !ok {
			return false
		}
		cur = next
	}
	leaf := segs[len(segs)-1]
	if _, ok := cur[leaf]; !ok {
		return false
	}
	delete(cur, leaf)
	return true
}
