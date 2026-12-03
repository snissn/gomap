package collections

import (
	"time"
)

// documentMutationToTemplateV1Patches converts a DocumentMutation into
// TemplateV1FieldPatches when every operation is directly supported by the
// zero-JSON slotted TD1D patch engine ($set, $unset, $inc, $min, $max, $mul,
// $currentDate, and $setOnInsert which is a no-op on existing docs).
func documentMutationToTemplateV1Patches(mut DocumentMutation) ([]TemplateV1FieldPatch, bool) {
	patches := make([]TemplateV1FieldPatch, 0, len(mut.Ops))
	var now time.Time
	for i := range mut.Ops {
		op := &mut.Ops[i]
		switch op.Op {
		case FieldOpSetOnInsert:
			// Applies only during upsert insert, never on existing documents.
			continue
		case FieldOpSet:
			pv, ok := fieldValueToTemplateV1PatchValue(op.Value)
			if !ok {
				return nil, false
			}
			patches = append(patches, TemplateV1FieldPatch{Path: op.Path, Op: TemplateV1PatchSet, Value: pv})
		case FieldOpUnset:
			patches = append(patches, PatchUnset(op.Path))
		case FieldOpInc:
			pv, ok := fieldValueToTemplateV1NumericPatchValue(op.Value)
			if !ok {
				return nil, false
			}
			patches = append(patches, TemplateV1FieldPatch{Path: op.Path, Op: TemplateV1PatchInc, Value: pv})
		case FieldOpMul:
			pv, ok := fieldValueToTemplateV1NumericPatchValue(op.Value)
			if !ok {
				return nil, false
			}
			patches = append(patches, TemplateV1FieldPatch{Path: op.Path, Op: TemplateV1PatchMul, Value: pv})
		case FieldOpMin:
			pv, ok := fieldValueToTemplateV1PatchValue(op.Value)
			if !ok {
				return nil, false
			}
			patches = append(patches, TemplateV1FieldPatch{Path: op.Path, Op: TemplateV1PatchMin, Value: pv})
		case FieldOpMax:
			pv, ok := fieldValueToTemplateV1PatchValue(op.Value)
			if !ok {
				return nil, false
			}
			patches = append(patches, TemplateV1FieldPatch{Path: op.Path, Op: TemplateV1PatchMax, Value: pv})
		case FieldOpCurrentDate:
			if now.IsZero() {
				now = mut.nowUTC()
			}
			var pv TemplateV1PatchValue
			if op.CurrentDateTimestamp {
				pv = TemplateV1PatchValue{Kind: TemplateV1PatchValueInt64, Int64: now.Unix()}
			} else {
				pv = TemplateV1PatchValue{Kind: TemplateV1PatchValueString, Str: now.Format(time.RFC3339Nano)}
			}
			patches = append(patches, TemplateV1FieldPatch{Path: op.Path, Op: TemplateV1PatchCurrentDate, Value: pv})
		default:
			return nil, false
		}
	}
	if len(patches) == 0 {
		return nil, false
	}
	return patches, true
}

func fieldValueToTemplateV1NumericPatchValue(v FieldValue) (TemplateV1PatchValue, bool) {
	switch v.Kind {
	case FieldValueInt32, FieldValueInt64:
		return TemplateV1PatchValue{Kind: TemplateV1PatchValueInt64, Int64: v.Int64}, true
	case FieldValueFloat64:
		return TemplateV1PatchValue{Kind: TemplateV1PatchValueFloat64, Float64: v.Float64}, true
	default:
		return TemplateV1PatchValue{}, false
	}
}

func fieldValueToTemplateV1PatchValue(v FieldValue) (TemplateV1PatchValue, bool) {
	switch v.Kind {
	case FieldValueNull:
		return TemplateV1PatchValue{Kind: TemplateV1PatchValueNull}, true
	case FieldValueBool:
		return TemplateV1PatchValue{Kind: TemplateV1PatchValueBool, Bool: v.Bool}, true
	case FieldValueInt32, FieldValueInt64:
		return TemplateV1PatchValue{Kind: TemplateV1PatchValueInt64, Int64: v.Int64}, true
	case FieldValueFloat64:
		return TemplateV1PatchValue{Kind: TemplateV1PatchValueFloat64, Float64: v.Float64}, true
	case FieldValueString:
		return TemplateV1PatchValue{Kind: TemplateV1PatchValueString, Str: v.Str}, true
	case FieldValueDateTime:
		return TemplateV1PatchValue{Kind: TemplateV1PatchValueString, Str: time.UnixMilli(v.Int64).UTC().Format(time.RFC3339Nano)}, true
	case FieldValueRawJSON:
		return TemplateV1PatchValue{Kind: TemplateV1PatchValueRawJSON, RawJSON: v.Bytes}, true
	default:
		return TemplateV1PatchValue{}, false
	}
}

func (c *Collection) mutateTemplateV1GeneralDocument(id []byte, mut DocumentMutation, opts MutateOptions) (MutateResult, error) {
	mat, err := c.NewStoredDocumentJSONMaterializer()
	if err != nil {
		return MutateResult{}, err
	}
	defer func() { _ = mat.Close() }()

	var jsonScratch []byte
	matched, modified, err := c.Update(id, func(current []byte) ([]byte, bool, error) {
		raw, err := mat.MaterializeJSONInto(jsonScratch[:0], current)
		if err != nil {
			return nil, false, err
		}
		jsonScratch = raw
		updatedJSON, changed, err := applyDocumentMutationJSON(raw, mut)
		if err != nil || !changed {
			return nil, false, err
		}
		encoded, err := EncodeTemplateV1DocumentJSON(updatedJSON)
		if err != nil {
			return nil, false, err
		}
		return encoded, true, nil
	})
	if err != nil {
		return MutateResult{}, err
	}
	if matched {
		res := MutateResult{MatchedCount: 1}
		if modified {
			res.ModifiedCount = 1
		}
		return res, nil
	}
	if !opts.Upsert {
		return MutateResult{}, nil
	}
	return c.upsertMutatedDocument(id, DocumentFormatTemplateV1, nil, mut, opts)
}
