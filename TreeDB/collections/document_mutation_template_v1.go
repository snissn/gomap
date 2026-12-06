package collections

import (
	"math"
	"strings"
	"time"
)

func hasDotSegmentPrefix(a, b string) bool {
	return len(b) > len(a) && strings.HasPrefix(b, a) && b[len(a)] == '.'
}

func hasDuplicateOrConflictingMutationPaths(ops []FieldMutation) bool {
	for i := range ops {
		if ops[i].Op == FieldOpSetOnInsert {
			continue
		}
		pi := ops[i].Path
		for j := i + 1; j < len(ops); j++ {
			if ops[j].Op == FieldOpSetOnInsert {
				continue
			}
			pj := ops[j].Path
			if pi == pj || hasDotSegmentPrefix(pi, pj) || hasDotSegmentPrefix(pj, pi) {
				return true
			}
		}
	}
	return false
}

func isValidTemplateV1MutationPath(path string) bool {
	if path == "" || strings.IndexByte(path, '\\') >= 0 {
		return false
	}
	start := 0
	for {
		dot := strings.IndexByte(path[start:], '.')
		var seg string
		if dot < 0 {
			seg = path[start:]
		} else {
			seg = path[start : start+dot]
		}
		if err := validateTemplateV1FieldName(seg); err != nil {
			return false
		}
		if dot < 0 {
			return true
		}
		start += dot + 1
	}
}

// documentMutationToTemplateV1Patches converts a DocumentMutation into
// TemplateV1FieldPatches when every operation is directly supported by the
// zero-JSON slotted TD1D patch engine ($set, $unset, $inc, $min, $max, $mul,
// $currentDate, and $setOnInsert which is a no-op on existing docs).
func documentMutationToTemplateV1Patches(mut DocumentMutation) ([]TemplateV1FieldPatch, bool) {
	if hasDuplicateOrConflictingMutationPaths(mut.Ops) {
		return nil, false
	}
	patches := make([]TemplateV1FieldPatch, 0, len(mut.Ops))
	var now time.Time
	for i := range mut.Ops {
		op := &mut.Ops[i]
		if op.Op == FieldOpSetOnInsert {
			// Applies only during upsert insert, never on existing documents.
			continue
		}
		if !isValidTemplateV1MutationPath(op.Path) {
			return nil, false
		}
		switch op.Op {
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
			if op.Value.Kind == FieldValueRawJSON {
				return nil, false
			}
			pv, ok := fieldValueToTemplateV1PatchValue(op.Value)
			if !ok {
				return nil, false
			}
			patches = append(patches, TemplateV1FieldPatch{Path: op.Path, Op: TemplateV1PatchMin, Value: pv})
		case FieldOpMax:
			if op.Value.Kind == FieldValueRawJSON {
				return nil, false
			}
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
		if math.IsNaN(v.Float64) || math.IsInf(v.Float64, 0) {
			return TemplateV1PatchValue{}, false
		}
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
		if math.IsNaN(v.Float64) || math.IsInf(v.Float64, 0) {
			return TemplateV1PatchValue{}, false
		}
		return TemplateV1PatchValue{Kind: TemplateV1PatchValueFloat64, Float64: v.Float64}, true
	case FieldValueString:
		return TemplateV1PatchValue{Kind: TemplateV1PatchValueString, Str: v.Str}, true
	case FieldValueDateTime:
		return TemplateV1PatchValue{Kind: TemplateV1PatchValueString, Str: time.UnixMilli(v.Int64).UTC().Format(time.RFC3339Nano)}, true
	case FieldValueTimestamp:
		return TemplateV1PatchValue{Kind: TemplateV1PatchValueInt64, Int64: int64(v.TimestampT)}, true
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
	matched, modified, err := c.updateWithChangeOpUnchecked(id, func(current []byte) ([]byte, bool, error) {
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
	}, ChangeOpUpdate, nil)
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
