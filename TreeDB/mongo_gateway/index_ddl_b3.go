package mongogateway

import (
	"errors"
	"fmt"
	"math"
	"reflect"
	"strings"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/mongo_gateway/wire"
	"go.mongodb.org/mongo-driver/v2/bson"
)

const treeDBIndexTypeText = "text"

func isTextIndexKey(value bson.RawValue) bool {
	s, ok := value.StringValueOK()
	return ok && strings.EqualFold(strings.TrimSpace(s), treeDBIndexTypeText)
}

func isAllTextIndexKeys(elements []bson.RawElement) bool {
	if len(elements) == 0 {
		return false
	}
	for _, el := range elements {
		v, err := el.ValueErr()
		if err != nil || !isTextIndexKey(v) {
			return false
		}
	}
	return true
}

func mongoScalarValueFromRaw(raw bson.RawValue) (any, error) {
	switch raw.Type {
	case bson.TypeString:
		return raw.StringValue(), nil
	case bson.TypeBoolean:
		return raw.Boolean(), nil
	case bson.TypeInt32:
		return int64(raw.Int32()), nil
	case bson.TypeInt64:
		return raw.Int64(), nil
	case bson.TypeDouble:
		f := raw.Double()
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return nil, errors.New("partialFilterExpression numeric value must be finite")
		}
		return f, nil
	case bson.TypeNull:
		return nil, nil
	default:
		return nil, fmt.Errorf("partialFilterExpression unsupported value type %s", raw.Type)
	}
}

func parseMongoPartialFilterExpression(doc wire.Document) (*collections.IndexPartialFilter, error) {
	rawVal := bson.Raw(doc).Lookup("partialFilterExpression")
	if rawVal.IsZero() {
		return nil, nil
	}
	filterDoc, ok := rawVal.DocumentOK()
	if !ok {
		return nil, errors.New("Mongo gateway createIndexes partialFilterExpression must be a document")
	}
	elements, err := filterDoc.Elements()
	if err != nil {
		return nil, err
	}
	if len(elements) == 0 {
		return nil, errors.New("Mongo gateway createIndexes partialFilterExpression cannot be empty")
	}
	conds := make([]collections.IndexPartialCondition, 0, len(elements))
	for _, el := range elements {
		field, err := el.KeyErr()
		if err != nil {
			return nil, err
		}
		if field == "" || strings.HasPrefix(field, "$") {
			return nil, fmt.Errorf("Mongo gateway createIndexes partialFilterExpression unsupported top-level key %q", field)
		}
		val, err := el.ValueErr()
		if err != nil {
			return nil, err
		}
		if subDoc, ok := val.DocumentOK(); ok {
			subElems, err := subDoc.Elements()
			if err != nil {
				return nil, err
			}
			if len(subElems) == 0 {
				return nil, fmt.Errorf("Mongo gateway createIndexes partialFilterExpression for field %q cannot be empty", field)
			}
			for _, subEl := range subElems {
				opName, err := subEl.KeyErr()
				if err != nil {
					return nil, err
				}
				opVal, err := subEl.ValueErr()
				if err != nil {
					return nil, err
				}
				switch opName {
				case "$eq":
					v, err := mongoScalarValueFromRaw(opVal)
					if err != nil {
						return nil, err
					}
					conds = append(conds, collections.IndexPartialCondition{Field: field, Op: collections.IndexPartialOpEq, Value: v})
				case "$ne":
					v, err := mongoScalarValueFromRaw(opVal)
					if err != nil {
						return nil, err
					}
					conds = append(conds, collections.IndexPartialCondition{Field: field, Op: collections.IndexPartialOpNe, Value: v})
				case "$gt":
					v, err := mongoScalarValueFromRaw(opVal)
					if err != nil {
						return nil, err
					}
					conds = append(conds, collections.IndexPartialCondition{Field: field, Op: collections.IndexPartialOpGt, Value: v})
				case "$gte":
					v, err := mongoScalarValueFromRaw(opVal)
					if err != nil {
						return nil, err
					}
					conds = append(conds, collections.IndexPartialCondition{Field: field, Op: collections.IndexPartialOpGte, Value: v})
				case "$lt":
					v, err := mongoScalarValueFromRaw(opVal)
					if err != nil {
						return nil, err
					}
					conds = append(conds, collections.IndexPartialCondition{Field: field, Op: collections.IndexPartialOpLt, Value: v})
				case "$lte":
					v, err := mongoScalarValueFromRaw(opVal)
					if err != nil {
						return nil, err
					}
					conds = append(conds, collections.IndexPartialCondition{Field: field, Op: collections.IndexPartialOpLte, Value: v})
				case "$in":
					arr, ok := opVal.ArrayOK()
					if !ok {
						return nil, fmt.Errorf("Mongo gateway createIndexes partialFilterExpression %s.$in must be an array", field)
					}
					arrVals, err := arr.Values()
					if err != nil {
						return nil, err
					}
					vals := make([]any, 0, len(arrVals))
					for _, av := range arrVals {
						v, err := mongoScalarValueFromRaw(av)
						if err != nil {
							return nil, err
						}
						vals = append(vals, v)
					}
					conds = append(conds, collections.IndexPartialCondition{Field: field, Op: collections.IndexPartialOpIn, Values: vals})
				case "$exists":
					b, ok := opVal.BooleanOK()
					if !ok {
						return nil, fmt.Errorf("Mongo gateway createIndexes partialFilterExpression %s.$exists must be a boolean", field)
					}
					conds = append(conds, collections.IndexPartialCondition{Field: field, Op: collections.IndexPartialOpExists, Value: b})
				default:
					return nil, fmt.Errorf("Mongo gateway createIndexes partialFilterExpression operator %q is unsupported", opName)
				}
			}
		} else {
			v, err := mongoScalarValueFromRaw(val)
			if err != nil {
				return nil, err
			}
			conds = append(conds, collections.IndexPartialCondition{Field: field, Op: collections.IndexPartialOpEq, Value: v})
		}
	}
	return &collections.IndexPartialFilter{Conditions: conds}, nil
}

func formatMongoPartialFilterExpression(filter *collections.IndexPartialFilter) bson.D {
	if filter == nil || len(filter.Conditions) == 0 {
		return nil
	}
	out := make(bson.D, 0, len(filter.Conditions))
	fieldIdx := make(map[string]int, len(filter.Conditions))
	for _, c := range filter.Conditions {
		var opElem bson.E
		switch c.Op {
		case collections.IndexPartialOpEq:
			opElem = bson.E{Key: "$eq", Value: c.Value}
		case collections.IndexPartialOpNe:
			opElem = bson.E{Key: "$ne", Value: c.Value}
		case collections.IndexPartialOpGt:
			opElem = bson.E{Key: "$gt", Value: c.Value}
		case collections.IndexPartialOpGte:
			opElem = bson.E{Key: "$gte", Value: c.Value}
		case collections.IndexPartialOpLt:
			opElem = bson.E{Key: "$lt", Value: c.Value}
		case collections.IndexPartialOpLte:
			opElem = bson.E{Key: "$lte", Value: c.Value}
		case collections.IndexPartialOpIn:
			arr := make(bson.A, len(c.Values))
			copy(arr, c.Values)
			opElem = bson.E{Key: "$in", Value: arr}
		case collections.IndexPartialOpExists:
			opElem = bson.E{Key: "$exists", Value: c.Value}
		default:
			continue
		}
		if idx, exists := fieldIdx[c.Field]; exists {
			ops := out[idx].Value.(bson.D)
			out[idx].Value = append(ops, opElem)
		} else {
			fieldIdx[c.Field] = len(out)
			out = append(out, bson.E{Key: c.Field, Value: bson.D{opElem}})
		}
	}
	return out
}

func parseOptionalExpireAfterSeconds(doc wire.Document) (*int64, error) {
	rawVal := bson.Raw(doc).Lookup("expireAfterSeconds")
	if rawVal.IsZero() {
		return nil, nil
	}
	var secs int64
	switch rawVal.Type {
	case bson.TypeInt32:
		secs = int64(rawVal.Int32())
	case bson.TypeInt64:
		secs = rawVal.Int64()
	case bson.TypeDouble:
		f := rawVal.Double()
		if math.IsNaN(f) || math.IsInf(f, 0) || math.Trunc(f) != f {
			return nil, errors.New("Mongo gateway createIndexes expireAfterSeconds must be an integer")
		}
		secs = int64(f)
	default:
		return nil, errors.New("Mongo gateway createIndexes expireAfterSeconds must be an integer")
	}
	if secs < 0 {
		return nil, errors.New("Mongo gateway createIndexes expireAfterSeconds must be non-negative")
	}
	return &secs, nil
}

func sameExpireAfterSeconds(left, right *int64) bool {
	if left == nil && right == nil {
		return true
	}
	if left == nil || right == nil {
		return false
	}
	return *left == *right
}

func sameIndexPartialFilter(left, right *collections.IndexPartialFilter) bool {
	if left == nil && right == nil {
		return true
	}
	if left == nil || right == nil {
		return false
	}
	normLeft, errLeft := collections.NormalizeIndexPartialFilter(left)
	normRight, errRight := collections.NormalizeIndexPartialFilter(right)
	if errLeft != nil || errRight != nil {
		return reflect.DeepEqual(left.Conditions, right.Conditions)
	}
	return reflect.DeepEqual(normLeft.Conditions, normRight.Conditions)
}

func parseCreateTextIndexDefinition(doc wire.Document, elements []bson.RawElement, name string, namePresent bool) (createIndexDefinition, error) {
	if len(elements) == 0 {
		return createIndexDefinition{}, errors.New("Mongo gateway createIndexes text index requires at least one key field")
	}
	for _, option := range []string{"unique", "sparse", "partialFilterExpression", "expireAfterSeconds", "treedbValueType"} {
		if !bson.Raw(doc).Lookup(option).IsZero() {
			return createIndexDefinition{}, fmt.Errorf("Mongo gateway createIndexes text index does not support option %q", option)
		}
	}
	weights := make(map[string]float64)
	if wVal := bson.Raw(doc).Lookup("weights"); !wVal.IsZero() {
		wDoc, ok := wVal.DocumentOK()
		if !ok {
			return createIndexDefinition{}, errors.New("Mongo gateway createIndexes text index weights must be a document")
		}
		wElems, err := wDoc.Elements()
		if err != nil {
			return createIndexDefinition{}, err
		}
		for _, we := range wElems {
			k, err := we.KeyErr()
			if err != nil {
				return createIndexDefinition{}, err
			}
			v, err := we.ValueErr()
			if err != nil {
				return createIndexDefinition{}, err
			}
			var wf float64
			switch v.Type {
			case bson.TypeInt32:
				wf = float64(v.Int32())
			case bson.TypeInt64:
				wf = float64(v.Int64())
			case bson.TypeDouble:
				wf = v.Double()
			default:
				return createIndexDefinition{}, fmt.Errorf("Mongo gateway createIndexes text index weight for %q must be numeric", k)
			}
			if math.IsNaN(wf) || math.IsInf(wf, 0) || wf <= 0 {
				return createIndexDefinition{}, fmt.Errorf("Mongo gateway createIndexes text index weight for %q must be positive", k)
			}
			weights[k] = wf
		}
	}
	storePositions, err := optionalBoolField(doc, "storePositions")
	if err != nil {
		return createIndexDefinition{}, err
	}
	fields := make([]collections.TextIndexField, 0, len(elements))
	nameParts := make([]string, 0, len(elements))
	seen := make(map[string]struct{}, len(elements))
	for _, el := range elements {
		f, err := el.KeyErr()
		if err != nil {
			return createIndexDefinition{}, err
		}
		if f == "" || f == "_id" {
			return createIndexDefinition{}, fmt.Errorf("Mongo gateway createIndexes text index invalid field %q", f)
		}
		if _, dup := seen[f]; dup {
			return createIndexDefinition{}, fmt.Errorf("Mongo gateway createIndexes text index duplicates field %q", f)
		}
		seen[f] = struct{}{}
		v, err := el.ValueErr()
		if err != nil {
			return createIndexDefinition{}, err
		}
		if !isTextIndexKey(v) {
			return createIndexDefinition{}, fmt.Errorf("Mongo gateway createIndexes text index field %q requires key value %q", f, treeDBIndexTypeText)
		}
		weight := 1.0
		if w, ok := weights[f]; ok {
			weight = w
		}
		fields = append(fields, collections.TextIndexField{
			Field:  f,
			Weight: weight,
		})
		nameParts = append(nameParts, f+"_text")
	}
	if !namePresent {
		name = strings.Join(nameParts, "_")
	}
	return createIndexDefinition{
		text: true,
		textDef: collections.TextIndexDefinition{
			Name:           name,
			Version:        collections.TextIndexVersionV2,
			Fields:         fields,
			StorePositions: storePositions,
		},
	}, nil
}

func findTextIndexDefinition(indexes []collections.TextIndexDefinition, name string) (collections.TextIndexDefinition, bool) {
	for _, idx := range indexes {
		if idx.Name == name {
			return idx, true
		}
	}
	return collections.TextIndexDefinition{}, false
}

func sameTextIndexDefinition(left, right collections.TextIndexDefinition) bool {
	if left.Name != right.Name || left.StorePositions != right.StorePositions || len(left.Fields) != len(right.Fields) {
		return false
	}
	for i := range left.Fields {
		lw := left.Fields[i].Weight
		if lw == 0 {
			lw = 1
		}
		rw := right.Fields[i].Weight
		if rw == 0 {
			rw = 1
		}
		if left.Fields[i].Field != right.Fields[i].Field || lw != rw {
			return false
		}
	}
	return true
}

func dedupeIdenticalTextIndexDefinitions(defs []collections.TextIndexDefinition) []collections.TextIndexDefinition {
	if len(defs) <= 1 {
		return defs
	}
	out := make([]collections.TextIndexDefinition, 0, len(defs))
	for _, def := range defs {
		dup := false
		for _, existing := range out {
			if existing.Name == def.Name && sameTextIndexDefinition(existing, def) {
				dup = true
				break
			}
		}
		if !dup {
			out = append(out, def)
		}
	}
	return out
}

func validateCreateIndexesTextDuplicates(defs []collections.TextIndexDefinition) error {
	seen := make(map[string]collections.TextIndexDefinition, len(defs))
	for _, def := range defs {
		if prev, ok := seen[def.Name]; ok && !sameTextIndexDefinition(prev, def) {
			return fmt.Errorf("Mongo gateway createIndexes index %q has conflicting text definitions", def.Name)
		}
		seen[def.Name] = def
	}
	return nil
}

func validateCreateIndexesTextCrossKindNames(meta collections.CollectionMeta, scalarDefs []collections.IndexDefinition, vectorDefs []collections.VectorIndexDefinition, textDefs []collections.TextIndexDefinition) error {
	for _, tdef := range textDefs {
		if _, ok := findIndexDefinition(meta.Indexes, tdef.Name); ok {
			return fmt.Errorf("index name %q already exists as a scalar index", tdef.Name)
		}
		if _, ok := findVectorIndexDefinition(meta.VectorIndexes, tdef.Name); ok {
			return fmt.Errorf("index name %q already exists as a vector index", tdef.Name)
		}
		for _, sdef := range scalarDefs {
			if sdef.Name == tdef.Name {
				return fmt.Errorf("index name %q conflicts between scalar and text indexes", tdef.Name)
			}
		}
		for _, vdef := range vectorDefs {
			if vdef.Name == tdef.Name {
				return fmt.Errorf("index name %q conflicts between vector and text indexes", tdef.Name)
			}
		}
	}
	for _, sdef := range scalarDefs {
		if _, ok := findTextIndexDefinition(meta.TextIndexes, sdef.Name); ok {
			return fmt.Errorf("index name %q already exists as a text index", sdef.Name)
		}
	}
	for _, vdef := range vectorDefs {
		if _, ok := findTextIndexDefinition(meta.TextIndexes, vdef.Name); ok {
			return fmt.Errorf("index name %q already exists as a text index", vdef.Name)
		}
	}
	return nil
}

func mongoTextIndexDocument(idx collections.TextIndexDefinition) bson.D {
	key := make(bson.D, 0, len(idx.Fields))
	weights := make(bson.D, 0, len(idx.Fields))
	for _, f := range idx.Fields {
		key = append(key, bson.E{Key: f.Field, Value: treeDBIndexTypeText})
		w := f.Weight
		if w == 0 {
			w = 1
		}
		weights = append(weights, bson.E{Key: f.Field, Value: w})
	}
	doc := bson.D{
		{Key: "v", Value: int32(2)},
		{Key: "key", Value: key},
		{Key: "name", Value: idx.Name},
		{Key: treeDBIndexTypeField, Value: treeDBIndexTypeText},
		{Key: "weights", Value: weights},
	}
	if idx.StorePositions {
		doc = append(doc, bson.E{Key: "storePositions", Value: true})
	}
	return doc
}
