package mongogateway

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"

	"github.com/buger/jsonparser"
	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/mongo_gateway/wire"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// tryExecuteTemplateV1Find executes a findPlan against a DocumentFormatTemplateV1
// collection by materializing each TemplateV1 record into a reused scratch JSON
// buffer and evaluating the Mongo filter predicates directly on the ExtJSON
// bytes without calling bson.UnmarshalExtJSON on non-matching (or skipped)
// documents. Only matching documents that survive skip/limit (when unsorted)
// are transcoded to BSON.
//
// Returns (resultSet, true, err) if handled (or if an execution error occurred),
// or (findResultSet{}, false, nil) to fall back seamlessly to executeFindWithView.
func (s *Server) tryExecuteTemplateV1Find(
	col *collections.Collection,
	meta collections.CollectionMeta,
	plan findPlan,
) (findResultSet, bool, error) {
	if col == nil || meta.Options.DocumentFormat != collections.DocumentFormatTemplateV1 {
		return findResultSet{}, false, nil
	}
	if plan.stats != nil || plan.hint.present {
		return findResultSet{}, false, nil
	}
	plan = finalizeFindPlan(plan)
	// Yield to executeFindWithView whenever an index or direct _id lookup can
	// satisfy the query (single-field, compound, or $or index union).
	if findPlanHasDirectCandidate(meta, plan.predicates) {
		return findResultSet{}, false, nil
	}
	if len(plan.orBranches) > 0 && len(meta.Indexes) > 0 {
		allBranchesIndexed := true
		for _, br := range plan.orBranches {
			if !findPlanHasDirectCandidate(meta, br) {
				allBranchesIndexed = false
				break
			}
		}
		if allBranchesIndexed {
			return findResultSet{}, false, nil
		}
	}
	if !canEvalExtJSONPlan(plan) {
		return findResultSet{}, false, nil
	}

	ctx := plan.ctx
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return findResultSet{}, true, err
	}

	maxDocuments := s.maxFindScanDocuments()
	initCap := 0
	if plan.limit > 0 {
		initCap = min(int(plan.limit), 64)
	}
	docs := make([]wire.Document, 0, initCap)

	materializer, err := col.NewStoredDocumentJSONMaterializer()
	if err != nil {
		return findResultSet{}, true, err
	}
	defer func() {
		if materializer != nil {
			_ = materializer.Close()
		}
	}()

	var jsonScratch []byte
	hasCtx := ctx.Done() != nil

	for attempt := 0; ; attempt++ {
		docs = docs[:0]
		matched := 0
		examined := 0
		materializeFailed := false

		truncated, err := col.ScanBorrowedDocumentsFunc(maxDocuments, func(record collections.BorrowedDocumentRecord) (bool, error) {
			if hasCtx && examined&63 == 0 {
				if err := ctx.Err(); err != nil {
					return false, err
				}
			}
			examined++

			jsonBytes, err := materializer.MaterializeJSONInto(jsonScratch[:0], record.Document)
			if err != nil {
				materializeFailed = true
				return false, err
			}
			jsonScratch = jsonBytes

			var raw bson.Raw
			var ok bool
			if bytes.Contains(jsonBytes, []byte("\"$numberDecimal\"")) {
				if err := bson.UnmarshalExtJSON(jsonBytes, true, &raw); err != nil {
					return false, err
				}
				ok, err = documentMatchesPlan(wire.Document(raw), plan)
			} else {
				ok, err = matchExtJSONPlan(jsonBytes, plan)
			}
			if err != nil {
				return false, err
			}
			if !ok {
				return true, nil
			}

			if plan.sort.field == "" && matched < int(plan.skip) {
				matched++
				return true, nil
			}

			if raw == nil {
				if err := bson.UnmarshalExtJSON(jsonBytes, true, &raw); err != nil {
					return false, err
				}
			}
			docs = append(docs, wire.Document(raw))
			matched++

			if plan.sort.field == "" && plan.limit > 0 && len(docs) >= int(plan.limit) {
				return false, nil
			}
			return true, nil
		})
		if err != nil {
			if materializeFailed && attempt < maxBorrowedScanMaterializerRetries {
				fresh, freshErr := col.NewStoredDocumentJSONMaterializer()
				if freshErr == nil {
					_ = materializer.Close()
					materializer = fresh
					continue
				}
			}
			return findResultSet{}, true, err
		}
		if truncated {
			return findResultSet{}, true, fmt.Errorf("%w: Mongo gateway find requires a bounded scan and exceeded %d documents", errMongoFindScanCapExceeded, maxDocuments)
		}
		break
	}

	if plan.sort.field != "" {
		if err := validateFindSortDocuments(docs, plan.sort); err != nil {
			return findResultSet{}, true, err
		}
		sort.SliceStable(docs, func(i, j int) bool {
			return compareDocumentsForFindSort(docs[i], docs[j], plan.sort) < 0
		})
		if plan.skip > 0 {
			if int(plan.skip) >= len(docs) {
				docs = nil
			} else {
				docs = docs[plan.skip:]
			}
		}
		if plan.limit > 0 && int(plan.limit) < len(docs) {
			docs = docs[:plan.limit]
		}
	}

	return findResultSet{docs: docs, projection: plan.projection}, true, nil
}

func canEvalExtJSONPlan(plan findPlan) bool {
	if !canEvalExtJSONPredicates(plan.predicates) {
		return false
	}
	for _, br := range plan.orBranches {
		if !canEvalExtJSONPredicates(br) {
			return false
		}
	}
	for _, br := range plan.norBranches {
		if !canEvalExtJSONPredicates(br) {
			return false
		}
	}
	return true
}

func canEvalExtJSONPredicates(preds []findPredicate) bool {
	for _, p := range preds {
		if !canEvalExtJSONPredicate(p) {
			return false
		}
	}
	return true
}

func canEvalExtJSONPredicate(pred findPredicate) bool {
	// Dotted paths may traverse array elements (e.g. {events: [{kind: "click"}]}).
	// Fall back to the BSON evaluator for dotted paths to preserve exact MongoDB
	// array-element traversal semantics while keeping top-level fields and
	// $elemMatch on the fast path.
	if strings.Contains(pred.field, ".") {
		return false
	}
	switch pred.op {
	case findPredicateEq, findPredicateNE, findPredicateGT, findPredicateGTE, findPredicateLT, findPredicateLTE:
		return len(pred.values) == 1 && isSupportedExtJSONScalarBSON(pred.values[0])
	case findPredicateIn, findPredicateNIN:
		for _, v := range pred.values {
			if !isSupportedExtJSONScalarBSON(v) {
				return false
			}
		}
		return true
	case findPredicateExists:
		return len(pred.values) == 1 && pred.values[0].Type == bson.TypeBoolean
	case findPredicateRegex:
		return pred.tier2 != nil && pred.tier2.regex != nil && pred.tier2.regex.re != nil
	case findPredicateSize:
		return pred.tier2 != nil
	case findPredicateType:
		return pred.tier2 != nil && pred.tier2.typeMask != 0
	case findPredicateAll:
		if pred.tier2 == nil || len(pred.tier2.allItems) == 0 {
			return false
		}
		for _, item := range pred.tier2.allItems {
			if item.kind != findAllItemValue || !isSupportedExtJSONScalarBSON(item.value) {
				return false
			}
		}
		return true
	case findPredicateMod:
		return pred.tier2 != nil && pred.tier2.modDiv != 0
	case findPredicateElemMatch:
		if pred.tier2 == nil || pred.tier2.elemMatch == nil {
			return false
		}
		em := pred.tier2.elemMatch
		if em.isScalar {
			return canEvalExtJSONPredicates(em.scalarPreds)
		}
		return canEvalExtJSONPlan(em.docPlan)
	default:
		return false
	}
}

func isSupportedExtJSONScalarBSON(v bson.RawValue) bool {
	switch v.Type {
	case bson.TypeNull, bson.TypeBoolean, bson.TypeInt32, bson.TypeInt64, bson.TypeString:
		return true
	case bson.TypeDouble:
		f, ok := v.DoubleOK()
		return ok && !math.IsNaN(f) && !math.IsInf(f, 0)
	default:
		return false
	}
}

func matchExtJSONPlan(doc []byte, plan findPlan) (bool, error) {
	ok, err := matchExtJSONPredicates(doc, plan.predicates)
	if err != nil || !ok {
		return false, err
	}
	if len(plan.orBranches) > 0 {
		anyMatched := false
		for _, br := range plan.orBranches {
			m, err := matchExtJSONPredicates(doc, br)
			if err != nil {
				return false, err
			}
			if m {
				anyMatched = true
				break
			}
		}
		if !anyMatched {
			return false, nil
		}
	}
	for _, br := range plan.norBranches {
		m, err := matchExtJSONPredicates(doc, br)
		if err != nil {
			return false, err
		}
		if m {
			return false, nil
		}
	}
	return true, nil
}

func matchExtJSONPredicates(doc []byte, preds []findPredicate) (bool, error) {
	for i := range preds {
		m, err := matchExtJSONPredicate(doc, preds[i])
		if err != nil {
			return false, err
		}
		if !m {
			return false, nil
		}
	}
	return true, nil
}

// extJSONVal represents an unwrapped ExtJSON value.
type extJSONVal struct {
	bsonType bson.Type
	strVal   string
	intVal   int64
	floatVal float64
	boolVal  bool
	isNum    bool
	isInt    bool
	raw      []byte
	dt       jsonparser.ValueType
}

func parseExtJSONValue(raw []byte, dt jsonparser.ValueType) extJSONVal {
	switch dt {
	case jsonparser.String:
		s, err := jsonparser.ParseString(raw)
		if err != nil {
			s = string(raw)
		}
		return extJSONVal{bsonType: bson.TypeString, strVal: s, raw: raw, dt: dt}
	case jsonparser.Boolean:
		b := len(raw) == 4 && raw[0] == 't'
		return extJSONVal{bsonType: bson.TypeBoolean, boolVal: b, raw: raw, dt: dt}
	case jsonparser.Null:
		return extJSONVal{bsonType: bson.TypeNull, raw: raw, dt: dt}
	case jsonparser.Array:
		return extJSONVal{bsonType: bson.TypeArray, raw: raw, dt: dt}
	case jsonparser.Number:
		if bytes.IndexAny(raw, ".eE") < 0 {
			if iv, err := strconv.ParseInt(string(raw), 10, 64); err == nil {
				bt := bson.TypeInt64
				if iv >= math.MinInt32 && iv <= math.MaxInt32 {
					bt = bson.TypeInt32
				}
				return extJSONVal{bsonType: bt, intVal: iv, floatVal: float64(iv), isNum: true, isInt: true, raw: raw, dt: dt}
			}
		}
		if fv, err := strconv.ParseFloat(string(raw), 64); err == nil {
			return extJSONVal{bsonType: bson.TypeDouble, floatVal: fv, isNum: true, raw: raw, dt: dt}
		}
		return extJSONVal{bsonType: bson.TypeDouble, raw: raw, dt: dt}
	case jsonparser.Object:
		// Check for Canonical Extended JSON wrapper objects:
		// {"$numberInt":"..."}, {"$numberLong":"..."}, {"$numberDouble":"..."},
		// {"$date":...}, {"$oid":"..."}, {"$binary":...}, {"$timestamp":...},
		// {"$regularExpression":...}, {"$numberDecimal":"..."}.
		if len(raw) > 4 && bytes.IndexByte(raw, '$') >= 0 {
			if v, ok := tryUnwrapCanonicalExtJSONObject(raw); ok {
				return v
			}
		}
		return extJSONVal{bsonType: bson.TypeEmbeddedDocument, raw: raw, dt: dt}
	default:
		return extJSONVal{raw: raw, dt: dt}
	}
}

func tryUnwrapCanonicalExtJSONObject(raw []byte) (extJSONVal, bool) {
	var keyCount int
	var onlyKey []byte
	var onlyVal []byte
	var onlyDT jsonparser.ValueType
	err := jsonparser.ObjectEach(raw, func(key []byte, value []byte, dataType jsonparser.ValueType, offset int) error {
		keyCount++
		if keyCount == 1 {
			onlyKey = key
			onlyVal = value
			onlyDT = dataType
		}
		return nil
	})
	if err != nil || keyCount != 1 || len(onlyKey) < 2 || onlyKey[0] != '$' {
		return extJSONVal{}, false
	}
	switch string(onlyKey) {
	case "$numberInt":
		if onlyDT == jsonparser.String {
			if iv, err := strconv.ParseInt(string(onlyVal), 10, 64); err == nil {
				return extJSONVal{bsonType: bson.TypeInt32, intVal: iv, floatVal: float64(iv), isNum: true, isInt: true, raw: raw, dt: jsonparser.Object}, true
			}
		}
	case "$numberLong":
		if onlyDT == jsonparser.String {
			if iv, err := strconv.ParseInt(string(onlyVal), 10, 64); err == nil {
				return extJSONVal{bsonType: bson.TypeInt64, intVal: iv, floatVal: float64(iv), isNum: true, isInt: true, raw: raw, dt: jsonparser.Object}, true
			}
		}
	case "$numberDouble":
		if onlyDT == jsonparser.String {
			if fv, err := strconv.ParseFloat(string(onlyVal), 64); err == nil {
				return extJSONVal{bsonType: bson.TypeDouble, floatVal: fv, isNum: true, raw: raw, dt: jsonparser.Object}, true
			}
		}
	case "$oid":
		return extJSONVal{bsonType: bson.TypeObjectID, raw: raw, dt: jsonparser.Object}, true
	case "$date":
		return extJSONVal{bsonType: bson.TypeDateTime, raw: raw, dt: jsonparser.Object}, true
	case "$binary":
		return extJSONVal{bsonType: bson.TypeBinary, raw: raw, dt: jsonparser.Object}, true
	case "$timestamp":
		return extJSONVal{bsonType: bson.TypeTimestamp, raw: raw, dt: jsonparser.Object}, true
	case "$regularExpression":
		return extJSONVal{bsonType: bson.TypeRegex, raw: raw, dt: jsonparser.Object}, true
	case "$numberDecimal":
		return extJSONVal{bsonType: bson.TypeDecimal128, raw: raw, dt: jsonparser.Object}, true
	}
	return extJSONVal{}, false
}

func lookupExtJSONField(doc []byte, field string) ([]byte, jsonparser.ValueType, bool) {
	if field == "" {
		return doc, jsonparser.Object, true
	}
	if !strings.Contains(field, ".") {
		raw, dt, _, err := jsonparser.Get(doc, field)
		if err != nil {
			return nil, jsonparser.NotExist, false
		}
		return raw, dt, true
	}
	parts := strings.Split(field, ".")
	raw, dt, _, err := jsonparser.Get(doc, parts...)
	if err != nil {
		return nil, jsonparser.NotExist, false
	}
	return raw, dt, true
}

func matchExtJSONPredicate(doc []byte, pred findPredicate) (bool, error) {
	m, err := matchExtJSONPredicatePositive(doc, pred)
	if err != nil {
		return false, err
	}
	if pred.negate {
		return !m, nil
	}
	return m, nil
}

func matchExtJSONPredicatePositive(doc []byte, pred findPredicate) (bool, error) {
	raw, dt, exists := lookupExtJSONField(doc, pred.field)

	if pred.op == findPredicateExists {
		want, _ := pred.values[0].BooleanOK()
		return exists == want, nil
	}

	if !exists {
		return missingValueMatchesPredicate(pred), nil
	}

	val := parseExtJSONValue(raw, dt)
	return matchExtJSONValueAgainstPredicate(val, pred, true)
}

func matchExtJSONValueAgainstPredicate(val extJSONVal, pred findPredicate, allowArrayTraverse bool) (bool, error) {
	switch pred.op {
	case findPredicateExists:
		want, _ := pred.values[0].BooleanOK()
		return want, nil
	case findPredicateSize:
		if val.bsonType != bson.TypeArray {
			return false, nil
		}
		var count int64
		_, err := jsonparser.ArrayEach(val.raw, func(_ []byte, _ jsonparser.ValueType, _ int, _ error) {
			count++
		})
		if err != nil {
			return false, nil
		}
		return count == pred.tier2.size, nil

	case findPredicateType:
		mask := pred.tier2.typeMask
		if (uint32(1)<<uint(val.bsonType))&mask != 0 {
			return true, nil
		}
		if val.bsonType == bson.TypeArray {
			matched := false
			_, _ = jsonparser.ArrayEach(val.raw, func(elRaw []byte, elDT jsonparser.ValueType, _ int, _ error) {
				if matched {
					return
				}
				el := parseExtJSONValue(elRaw, elDT)
				if (uint32(1)<<uint(el.bsonType))&mask != 0 {
					matched = true
				}
			})
			return matched, nil
		}
		return false, nil

	case findPredicateAll:
		if val.bsonType != bson.TypeArray {
			for _, item := range pred.tier2.allItems {
				if !extJSONScalarEqualsBSON(val, item.value) {
					return false, nil
				}
			}
			return true, nil
		}
		for _, item := range pred.tier2.allItems {
			found := false
			_, _ = jsonparser.ArrayEach(val.raw, func(elRaw []byte, elDT jsonparser.ValueType, _ int, _ error) {
				if found {
					return
				}
				el := parseExtJSONValue(elRaw, elDT)
				if extJSONScalarEqualsBSON(el, item.value) {
					found = true
				}
			})
			if !found {
				return false, nil
			}
		}
		return true, nil

	case findPredicateElemMatch:
		if val.bsonType != bson.TypeArray {
			return false, nil
		}
		em := pred.tier2.elemMatch
		matched := false
		var matchErr error
		_, _ = jsonparser.ArrayEach(val.raw, func(elRaw []byte, elDT jsonparser.ValueType, _ int, _ error) {
			if matched || matchErr != nil {
				return
			}
			if em.isScalar {
				el := parseExtJSONValue(elRaw, elDT)
				allOK := true
				for _, sp := range em.scalarPreds {
					m, err := matchExtJSONValueAgainstPredicate(el, sp, false)
					if err != nil {
						matchErr = err
						return
					}
					if sp.negate {
						m = !m
					}
					if !m {
						allOK = false
						break
					}
				}
				if allOK {
					matched = true
				}
				return
			}
			if elDT != jsonparser.Object || parseExtJSONValue(elRaw, elDT).bsonType != bson.TypeEmbeddedDocument {
				return
			}
			m, err := matchExtJSONPlan(elRaw, em.docPlan)
			if err != nil {
				matchErr = err
				return
			}
			if m {
				matched = true
			}
		})
		return matched, matchErr

	case findPredicateMod:
		if allowArrayTraverse && val.bsonType == bson.TypeArray {
			matched := false
			_, _ = jsonparser.ArrayEach(val.raw, func(elRaw []byte, elDT jsonparser.ValueType, _ int, _ error) {
				if matched {
					return
				}
				if extJSONValMatchesMod(parseExtJSONValue(elRaw, elDT), pred.tier2.modDiv, pred.tier2.modRem) {
					matched = true
				}
			})
			return matched, nil
		}
		return extJSONValMatchesMod(val, pred.tier2.modDiv, pred.tier2.modRem), nil

	case findPredicateRegex:
		re := pred.tier2.regex.re
		if val.bsonType == bson.TypeString {
			return re.MatchString(val.strVal), nil
		}
		if allowArrayTraverse && val.bsonType == bson.TypeArray {
			matched := false
			_, _ = jsonparser.ArrayEach(val.raw, func(elRaw []byte, elDT jsonparser.ValueType, _ int, _ error) {
				if matched {
					return
				}
				el := parseExtJSONValue(elRaw, elDT)
				if el.bsonType == bson.TypeString && re.MatchString(el.strVal) {
					matched = true
				}
			})
			return matched, nil
		}
		return false, nil

	case findPredicateEq:
		if allowArrayTraverse && val.bsonType == bson.TypeArray {
			matched := false
			_, _ = jsonparser.ArrayEach(val.raw, func(elRaw []byte, elDT jsonparser.ValueType, _ int, _ error) {
				if matched {
					return
				}
				if extJSONScalarEqualsBSON(parseExtJSONValue(elRaw, elDT), pred.values[0]) {
					matched = true
				}
			})
			return matched, nil
		}
		return extJSONScalarEqualsBSON(val, pred.values[0]), nil

	case findPredicateNE:
		if allowArrayTraverse && val.bsonType == bson.TypeArray {
			matched := false
			_, _ = jsonparser.ArrayEach(val.raw, func(elRaw []byte, elDT jsonparser.ValueType, _ int, _ error) {
				if matched {
					return
				}
				if extJSONScalarEqualsBSON(parseExtJSONValue(elRaw, elDT), pred.values[0]) {
					matched = true
				}
			})
			return !matched, nil
		}
		return !extJSONScalarEqualsBSON(val, pred.values[0]), nil

	case findPredicateIn:
		if allowArrayTraverse && val.bsonType == bson.TypeArray {
			matched := false
			_, _ = jsonparser.ArrayEach(val.raw, func(elRaw []byte, elDT jsonparser.ValueType, _ int, _ error) {
				if matched {
					return
				}
				el := parseExtJSONValue(elRaw, elDT)
				for _, target := range pred.values {
					if extJSONScalarEqualsBSON(el, target) {
						matched = true
						return
					}
				}
			})
			return matched, nil
		}
		for _, target := range pred.values {
			if extJSONScalarEqualsBSON(val, target) {
				return true, nil
			}
		}
		return false, nil

	case findPredicateNIN:
		if allowArrayTraverse && val.bsonType == bson.TypeArray {
			matched := false
			_, _ = jsonparser.ArrayEach(val.raw, func(elRaw []byte, elDT jsonparser.ValueType, _ int, _ error) {
				if matched {
					return
				}
				el := parseExtJSONValue(elRaw, elDT)
				for _, target := range pred.values {
					if extJSONScalarEqualsBSON(el, target) {
						matched = true
						return
					}
				}
			})
			return !matched, nil
		}
		for _, target := range pred.values {
			if extJSONScalarEqualsBSON(val, target) {
				return false, nil
			}
		}
		return true, nil

	case findPredicateGT, findPredicateGTE, findPredicateLT, findPredicateLTE:
		if allowArrayTraverse && val.bsonType == bson.TypeArray {
			matched := false
			_, _ = jsonparser.ArrayEach(val.raw, func(elRaw []byte, elDT jsonparser.ValueType, _ int, _ error) {
				if matched {
					return
				}
				if extJSONScalarCompareBSON(parseExtJSONValue(elRaw, elDT), pred.values[0], pred.op) {
					matched = true
				}
			})
			return matched, nil
		}
		return extJSONScalarCompareBSON(val, pred.values[0], pred.op), nil

	default:
		return false, nil
	}
}

func extJSONValMatchesMod(val extJSONVal, div, rem int64) bool {
	if !val.isNum || div == 0 {
		return false
	}
	var iv int64
	if val.isInt {
		iv = val.intVal
	} else {
		if math.IsNaN(val.floatVal) || math.IsInf(val.floatVal, 0) {
			return false
		}
		const minInt64Float = -9223372036854775808.0 // -2^63 (exact in float64)
		const maxInt64Float = 9223372036854775808.0  //  2^63 (exact in float64; exclusive upper bound)
		trunc := math.Trunc(val.floatVal)
		if trunc < minInt64Float || trunc >= maxInt64Float {
			return false
		}
		iv = int64(trunc)
	}
	return iv%div == rem
}

func extJSONScalarEqualsBSON(val extJSONVal, target bson.RawValue) bool {
	switch target.Type {
	case bson.TypeNull:
		return val.bsonType == bson.TypeNull
	case bson.TypeBoolean:
		b, _ := target.BooleanOK()
		return val.bsonType == bson.TypeBoolean && val.boolVal == b
	case bson.TypeString:
		s, _ := target.StringValueOK()
		return val.bsonType == bson.TypeString && val.strVal == s
	case bson.TypeInt32:
		n, _ := target.Int32OK()
		if !val.isNum || (!val.isInt && math.IsNaN(val.floatVal)) {
			return false
		}
		if val.isInt {
			return val.intVal == int64(n)
		}
		return cmpInt64Float64(int64(n), val.floatVal) == 0
	case bson.TypeInt64:
		n, _ := target.Int64OK()
		if !val.isNum || (!val.isInt && math.IsNaN(val.floatVal)) {
			return false
		}
		if val.isInt {
			return val.intVal == n
		}
		return cmpInt64Float64(n, val.floatVal) == 0
	case bson.TypeDouble:
		f, _ := target.DoubleOK()
		if !val.isNum || math.IsNaN(f) || (!val.isInt && math.IsNaN(val.floatVal)) {
			return false
		}
		if val.isInt {
			return cmpInt64Float64(val.intVal, f) == 0
		}
		return val.floatVal == f
	default:
		return false
	}
}

func extJSONScalarCompareBSON(val extJSONVal, target bson.RawValue, op findPredicateOp) bool {
	var cmp int
	switch target.Type {
	case bson.TypeNull:
		if val.bsonType != bson.TypeNull {
			return false
		}
		cmp = 0
	case bson.TypeString:
		if val.bsonType != bson.TypeString {
			return false
		}
		s, _ := target.StringValueOK()
		cmp = strings.Compare(val.strVal, s)
	case bson.TypeBoolean:
		if val.bsonType != bson.TypeBoolean {
			return false
		}
		b, _ := target.BooleanOK()
		switch {
		case val.boolVal == b:
			cmp = 0
		case !val.boolVal && b:
			cmp = -1
		default:
			cmp = 1
		}
	case bson.TypeInt32, bson.TypeInt64, bson.TypeDouble:
		if !val.isNum || (!val.isInt && math.IsNaN(val.floatVal)) {
			return false
		}
		switch target.Type {
		case bson.TypeInt32:
			tn, _ := target.Int32OK()
			if val.isInt {
				cmp = cmpInt64(val.intVal, int64(tn))
			} else {
				cmp = -cmpInt64Float64(int64(tn), val.floatVal)
			}
		case bson.TypeInt64:
			tn, _ := target.Int64OK()
			if val.isInt {
				cmp = cmpInt64(val.intVal, tn)
			} else {
				cmp = -cmpInt64Float64(tn, val.floatVal)
			}
		case bson.TypeDouble:
			tf, _ := target.DoubleOK()
			if val.isInt {
				cmp = cmpInt64Float64(val.intVal, tf)
			} else {
				cmp = cmpFloat64(val.floatVal, tf)
			}
		}
	default:
		return false
	}
	switch op {
	case findPredicateGT:
		return cmp > 0
	case findPredicateGTE:
		return cmp >= 0
	case findPredicateLT:
		return cmp < 0
	case findPredicateLTE:
		return cmp <= 0
	default:
		return false
	}
}

func cmpInt64(a, b int64) int {
	if a < b {
		return -1
	}
	if a > b {
		return 1
	}
	return 0
}

func cmpFloat64(a, b float64) int {
	if a < b {
		return -1
	}
	if a > b {
		return 1
	}
	return 0
}

// cmpInt64Float64 compares an exact int64 against a finite float64 without
// lossy float64(int64) rounding (e.g. int64(2^53+1) > float64(2^53)).
func cmpInt64Float64(i int64, f float64) int {
	const minInt64Float = -9223372036854775808.0 // -2^63 (exact in float64)
	const maxInt64Float = 9223372036854775808.0  //  2^63 (exact in float64; strictly > math.MaxInt64)
	if f < minInt64Float {
		return 1
	}
	if f >= maxInt64Float {
		return -1
	}
	trunc := math.Trunc(f)
	fi := int64(trunc)
	if i < fi {
		return -1
	}
	if i > fi {
		return 1
	}
	if f > trunc {
		return -1
	}
	if f < trunc {
		return 1
	}
	return 0
}
