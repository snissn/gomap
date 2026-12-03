package mongogateway

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

type mongoMutationCurrentDateField struct {
	name      string
	timestamp bool
}

type mongoMutationRenameField struct {
	from string
	to   string
}

type mongoMutationPopField struct {
	name  string
	first bool // true => -1 (remove first), false => +1 (remove last)
}

func parseMongoCurrentDateSpec(name string, value bson.RawValue) (mongoMutationCurrentDateField, error) {
	switch value.Type {
	case bson.TypeBoolean:
		b, ok := value.BooleanOK()
		if !ok || !b {
			return mongoMutationCurrentDateField{}, fmt.Errorf("Mongo gateway $currentDate field %q boolean must be true", name)
		}
		return mongoMutationCurrentDateField{name: name, timestamp: false}, nil
	case bson.TypeEmbeddedDocument:
		doc, ok := value.DocumentOK()
		if !ok {
			return mongoMutationCurrentDateField{}, fmt.Errorf("Mongo gateway $currentDate field %q must be true or {$type: ...}", name)
		}
		elems, err := doc.Elements()
		if err != nil || len(elems) != 1 || elems[0].Key() != "$type" {
			return mongoMutationCurrentDateField{}, fmt.Errorf("Mongo gateway $currentDate field %q must specify {$type: \"date\"|\"timestamp\"}", name)
		}
		typeSpec, ok := elems[0].Value().StringValueOK()
		if !ok {
			return mongoMutationCurrentDateField{}, fmt.Errorf("Mongo gateway $currentDate $type for %q must be a string", name)
		}
		switch typeSpec {
		case "date":
			return mongoMutationCurrentDateField{name: name, timestamp: false}, nil
		case "timestamp":
			return mongoMutationCurrentDateField{name: name, timestamp: true}, nil
		default:
			return mongoMutationCurrentDateField{}, fmt.Errorf("Mongo gateway $currentDate unsupported $type %q", typeSpec)
		}
	default:
		return mongoMutationCurrentDateField{}, fmt.Errorf("Mongo gateway $currentDate field %q must be true or {$type: ...}", name)
	}
}

func parseMongoPopSpec(name string, value bson.RawValue) (mongoMutationPopField, error) {
	v, ok := strictBSONInt64(value)
	if !ok || (v != -1 && v != 1) {
		return mongoMutationPopField{}, fmt.Errorf("Mongo gateway $pop field %q must be -1 or 1", name)
	}
	return mongoMutationPopField{name: name, first: v == -1}, nil
}

func parseMongoPullSpec(name string, value bson.RawValue) (bson.RawValue, error) {
	if value.Type == bson.TypeEmbeddedDocument {
		return bson.RawValue{}, fmt.Errorf("Mongo gateway $pull field %q does not support document/predicate condition operands", name)
	}
	return value, nil
}

func parseMongoPullAllSpec(name string, value bson.RawValue) ([]bson.RawValue, error) {
	arr, ok := value.ArrayOK()
	if !ok {
		return nil, fmt.Errorf("Mongo gateway $pullAll field %q must be an array", name)
	}
	vals, err := arr.Values()
	if err != nil {
		return nil, err
	}
	if len(vals) > mongoMutationMaxEachValues {
		return nil, fmt.Errorf("Mongo gateway $pullAll field %q exceeds %d elements", name, mongoMutationMaxEachValues)
	}
	return vals, nil
}

func mongoMutationGetPath(doc bson.D, parts []string) (any, bool, error) {
	cur := doc
	for i := 0; i < len(parts); i++ {
		part := parts[i]
		found := false
		for _, elem := range cur {
			if elem.Key != part {
				continue
			}
			found = true
			if i == len(parts)-1 {
				return elem.Value, true, nil
			}
			sub, ok := elem.Value.(bson.D)
			if !ok {
				return nil, false, fmt.Errorf("Mongo gateway cannot traverse non-document field %q", strings.Join(parts[:i+1], "."))
			}
			cur = sub
			break
		}
		if !found {
			return nil, false, nil
		}
	}
	return nil, false, nil
}

// isMongoMinMaxSupportedScalar returns true only for BSON scalar types that
// compareRawValues compares semantically rather than by raw encoded bytes.
func isMongoMinMaxSupportedScalar(t bson.Type) bool {
	switch t {
	case bson.TypeNull, bson.TypeInt32, bson.TypeInt64, bson.TypeDouble, bson.TypeDecimal128,
		bson.TypeString, bson.TypeBoolean, bson.TypeObjectID, bson.TypeDateTime, bson.TypeTimestamp:
		return true
	default:
		return false
	}
}

func mongoMutationMinMaxPath(doc bson.D, parts []string, operand bson.RawValue, isMax bool) (bson.D, bool, error) {
	existing, exists, err := mongoMutationGetPath(doc, parts)
	if err != nil {
		return nil, false, err
	}
	decodedOp, err := mongoMutationDecodeValue(operand)
	if err != nil {
		return nil, false, err
	}
	if !exists {
		return mongoMutationSetPath(doc, parts, decodedOp)
	}
	rawExisting, err := marshalSingleBSONValue(existing)
	if err != nil {
		return nil, false, err
	}
	cmp := compareRawValues(operand, rawExisting)
	shouldReplace := (!isMax && cmp < 0) || (isMax && cmp > 0)
	if !shouldReplace {
		return doc, false, nil
	}
	return mongoMutationSetPath(doc, parts, decodedOp)
}

func marshalSingleBSONValue(v any) (bson.RawValue, error) {
	raw, err := bson.Marshal(bson.D{{Key: "v", Value: v}})
	if err != nil {
		return bson.RawValue{}, err
	}
	return bson.Raw(raw).Lookup("v"), nil
}

func checkedMulInt64(a, b int64) (int64, bool) {
	if a == 0 || b == 0 {
		return 0, true
	}
	if (a == math.MinInt64 && b == -1) || (b == math.MinInt64 && a == -1) {
		return 0, false
	}
	p := a * b
	if p/a != b {
		return 0, false
	}
	return p, true
}

func mongoMutationMulPath(doc bson.D, parts []string, operand bson.RawValue) (bson.D, bool, error) {
	existing, exists, err := mongoMutationGetPath(doc, parts)
	if err != nil {
		return nil, false, err
	}
	if !exists {
		var zero any
		switch operand.Type {
		case bson.TypeInt32:
			zero = int32(0)
		case bson.TypeInt64:
			zero = int64(0)
		case bson.TypeDouble:
			zero = float64(0)
		default:
			return nil, false, errors.New("Mongo gateway $mul requires numeric operand")
		}
		return mongoMutationSetPath(doc, parts, zero)
	}
	var product any
	switch cur := existing.(type) {
	case int32:
		switch operand.Type {
		case bson.TypeInt32:
			op, _ := operand.Int32OK()
			p := int64(cur) * int64(op)
			if p >= -1<<31 && p <= 1<<31-1 {
				product = int32(p)
			} else {
				product = p
			}
		case bson.TypeInt64:
			op, _ := operand.Int64OK()
			p, ok := checkedMulInt64(int64(cur), op)
			if !ok {
				return nil, false, fmt.Errorf("Mongo gateway $mul integer overflow on field %q", strings.Join(parts, "."))
			}
			product = p
		case bson.TypeDouble:
			op, _ := operand.DoubleOK()
			product = float64(cur) * op
		default:
			return nil, false, errors.New("Mongo gateway $mul requires numeric operand")
		}
	case int64:
		switch operand.Type {
		case bson.TypeInt32:
			op, _ := operand.Int32OK()
			p, ok := checkedMulInt64(cur, int64(op))
			if !ok {
				return nil, false, fmt.Errorf("Mongo gateway $mul integer overflow on field %q", strings.Join(parts, "."))
			}
			product = p
		case bson.TypeInt64:
			op, _ := operand.Int64OK()
			p, ok := checkedMulInt64(cur, op)
			if !ok {
				return nil, false, fmt.Errorf("Mongo gateway $mul integer overflow on field %q", strings.Join(parts, "."))
			}
			product = p
		case bson.TypeDouble:
			op, _ := operand.DoubleOK()
			product = float64(cur) * op
		default:
			return nil, false, errors.New("Mongo gateway $mul requires numeric operand")
		}
	case float64:
		switch operand.Type {
		case bson.TypeInt32:
			op, _ := operand.Int32OK()
			product = cur * float64(op)
		case bson.TypeInt64:
			op, _ := operand.Int64OK()
			product = cur * float64(op)
		case bson.TypeDouble:
			op, _ := operand.DoubleOK()
			product = cur * op
		default:
			return nil, false, errors.New("Mongo gateway $mul requires numeric operand")
		}
	default:
		return nil, false, fmt.Errorf("Mongo gateway $mul cannot apply to non-numeric field %q", strings.Join(parts, "."))
	}
	return mongoMutationSetPath(doc, parts, product)
}

func mongoMutationCurrentDatePath(doc bson.D, field mongoMutationCurrentDateField, now time.Time) (bson.D, bool, error) {
	var val any
	if field.timestamp {
		val = bson.Timestamp{T: uint32(now.Unix()), I: 1}
	} else {
		val = bson.NewDateTimeFromTime(now)
	}
	return mongoMutationSetPath(doc, strings.Split(field.name, "."), val)
}

func mongoMutationRenamePath(doc bson.D, from, to string) (bson.D, bool, error) {
	fromParts := strings.Split(from, ".")
	val, exists, err := mongoMutationGetPath(doc, fromParts)
	if err != nil {
		return nil, false, err
	}
	if !exists {
		return doc, false, nil
	}
	doc, removed, err := mongoMutationUnsetPath(doc, fromParts)
	if err != nil {
		return nil, false, err
	}
	doc, setChanged, err := mongoMutationSetPath(doc, strings.Split(to, "."), val)
	if err != nil {
		return nil, false, err
	}
	return doc, removed || setChanged, nil
}

func mongoMutationPopPath(doc bson.D, field mongoMutationPopField) (bson.D, bool, error) {
	parts := strings.Split(field.name, ".")
	existing, exists, err := mongoMutationGetPath(doc, parts)
	if err != nil {
		return nil, false, err
	}
	if !exists {
		return doc, false, nil
	}
	arr, ok := existing.(bson.A)
	if !ok {
		return nil, false, fmt.Errorf("Mongo gateway $pop target %q is not an array", field.name)
	}
	if len(arr) == 0 {
		return doc, false, nil
	}
	next := make(bson.A, len(arr)-1)
	if field.first {
		copy(next, arr[1:])
	} else {
		copy(next, arr[:len(arr)-1])
	}
	return mongoMutationSetPath(doc, parts, next)
}

func mongoMutationPullDecimalComparisonWork(existing, targets []bson.RawValue, limit int) (int, bool) {
	for _, values := range [][]bson.RawValue{existing, targets} {
		for _, value := range values {
			if mongoMutationRawValueDecimal128NormalizationLeaves(value) == maxInt {
				return 0, false
			}
		}
	}
	remaining := limit
	for _, elem := range existing {
		for _, target := range targets {
			if elem.Type == target.Type && bytes.Equal(elem.Value, target.Value) {
				break
			}
			equal, err := rawValuesEqualModeBudget(elem, target, true, &remaining)
			if err != nil {
				return limit - remaining, false
			}
			if equal {
				break
			}
		}
	}
	return limit - remaining, true
}

func mongoMutationPullComparisonBytes(existing, targets []bson.RawValue, limit uint64) (uint64, bool) {
	if len(existing) == 0 || len(targets) == 0 {
		return 0, true
	}
	var existingBytes, targetBytes uint64
	for _, value := range existing {
		existingBytes += uint64(len(value.Value) + 1)
	}
	for _, value := range targets {
		targetBytes += uint64(len(value.Value) + 1)
	}
	targetCount := uint64(len(targets))
	existingCount := uint64(len(existing))
	if existingBytes > limit/targetCount {
		return 0, false
	}
	used := targetCount * existingBytes
	if targetBytes > (limit-used)/existingCount {
		return 0, false
	}
	used += existingCount * targetBytes
	return used, true
}

func validateMongoMutationPullBudget(doc bson.Raw, pullFields, pullAllFields []mongoMutationArrayField) error {
	if len(pullFields) == 0 && len(pullAllFields) == 0 {
		return nil
	}
	remaining := mongoMutationMaxAddToSetComparisons
	remainingBytes := mongoMutationMaxAddToSetComparisonBytes
	remainingDecimalComparisons := mongoMutationMaxAddToSetDecimalComparisons
	checkGroup := func(op string, fields []mongoMutationArrayField) error {
		for _, field := range fields {
			existingValues, err := mongoMutationRawArrayPathValues(doc, strings.Split(field.name, "."))
			if err != nil {
				return err
			}
			existing := len(existingValues)
			values := len(field.values)
			if existing != 0 && values > remaining/existing {
				return fmt.Errorf("Mongo gateway %s exceeds %d equality comparisons", op, mongoMutationMaxAddToSetComparisons)
			}
			comparisonBytes, ok := mongoMutationPullComparisonBytes(existingValues, field.values, remainingBytes)
			if !ok {
				return fmt.Errorf("Mongo gateway %s exceeds %d comparison bytes", op, mongoMutationMaxAddToSetComparisonBytes)
			}
			decimalComparisons, ok := mongoMutationPullDecimalComparisonWork(existingValues, field.values, remainingDecimalComparisons)
			if !ok {
				return fmt.Errorf("Mongo gateway %s exceeds %d Decimal128 comparisons", op, mongoMutationMaxAddToSetDecimalComparisons)
			}
			remaining -= existing * values
			remainingBytes -= comparisonBytes
			remainingDecimalComparisons -= decimalComparisons
		}
		return nil
	}
	if err := checkGroup("$pull", pullFields); err != nil {
		return err
	}
	return checkGroup("$pullAll", pullAllFields)
}

func mongoMutationPullPath(doc bson.D, name string, targets []bson.RawValue) (bson.D, bool, error) {
	parts := strings.Split(name, ".")
	existing, exists, err := mongoMutationGetPath(doc, parts)
	if err != nil {
		return nil, false, err
	}
	if !exists {
		return doc, false, nil
	}
	arr, ok := existing.(bson.A)
	if !ok {
		return nil, false, fmt.Errorf("Mongo gateway $pull/$pullAll target %q is not an array", name)
	}
	if len(arr) == 0 || len(targets) == 0 {
		return doc, false, nil
	}
	next := make(bson.A, 0, len(arr))
	removed := false
	for _, elem := range arr {
		rawElem, err := marshalSingleBSONValue(elem)
		if err != nil {
			return nil, false, err
		}
		matched := false
		for _, target := range targets {
			if (rawElem.Type == target.Type && bytes.Equal(rawElem.Value, target.Value)) || rawValuesEqual(rawElem, target) {
				matched = true
				break
			}
		}
		if matched {
			removed = true
			continue
		}
		next = append(next, elem)
	}
	if !removed {
		return doc, false, nil
	}
	return mongoMutationSetPath(doc, parts, next)
}
