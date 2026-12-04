package collections

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/buger/jsonparser"
)

var jsonMutationBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, 1024)
		return &b
	},
}

func getJSONMutationBuf(hint int) *[]byte {
	bp := jsonMutationBufPool.Get().(*[]byte)
	if cap(*bp) < hint {
		*bp = make([]byte, 0, hint)
	}
	*bp = (*bp)[:0]
	return bp
}

func putJSONMutationBuf(bp *[]byte) {
	if bp == nil {
		return
	}
	if cap(*bp) <= 256<<10 {
		*bp = (*bp)[:0]
		jsonMutationBufPool.Put(bp)
	}
}

func normalizeFieldValueForJSONComparison(v FieldValue) (FieldValue, bool) {
	switch v.Kind {
	case FieldValueNull, FieldValueBool, FieldValueInt32, FieldValueInt64, FieldValueFloat64, FieldValueString:
		return v, true
	case FieldValueDateTime:
		return FieldString(time.UnixMilli(v.Int64).UTC().Format(time.RFC3339Nano)), true
	case FieldValueTimestamp:
		return FieldInt64(int64(v.TimestampT)), true
	case FieldValueRawJSON:
		trimmed := bytes.TrimSpace(v.Bytes)
		if len(trimmed) == 0 || !json.Valid(trimmed) {
			return FieldValue{}, false
		}
		dec := json.NewDecoder(bytes.NewReader(trimmed))
		dec.UseNumber()
		var out any
		if err := dec.Decode(&out); err != nil {
			return FieldValue{}, false
		}
		return jsonAnyToFieldValue(out)
	default:
		return FieldValue{}, false
	}
}

func appendJSONFieldValue(dst []byte, v FieldValue) ([]byte, error) {
	switch v.Kind {
	case FieldValueNull:
		return append(dst, "null"...), nil
	case FieldValueBool:
		if v.Bool {
			return append(dst, "true"...), nil
		}
		return append(dst, "false"...), nil
	case FieldValueInt32, FieldValueInt64:
		return strconv.AppendInt(dst, v.Int64, 10), nil
	case FieldValueFloat64:
		if math.IsNaN(v.Float64) || math.IsInf(v.Float64, 0) {
			return dst, errors.New("collections: JSON float64 cannot be NaN or Inf")
		}
		return formatFloat64JSON(dst, v.Float64), nil
	case FieldValueString:
		return appendJSONQuotedString(dst, v.Str), nil
	case FieldValueDateTime:
		return appendJSONQuotedString(dst, time.UnixMilli(v.Int64).UTC().Format(time.RFC3339Nano)), nil
	case FieldValueTimestamp:
		return strconv.AppendUint(dst, uint64(v.TimestampT), 10), nil
	case FieldValueRawJSON:
		trimmed := bytes.TrimSpace(v.Bytes)
		if len(trimmed) == 0 || !json.Valid(trimmed) {
			return dst, errors.New("collections: invalid raw JSON value")
		}
		return append(dst, trimmed...), nil
	default:
		return dst, fmt.Errorf("collections: unsupported FieldValue kind %d for JSON", v.Kind)
	}
}

// applyDocumentMutationJSON applies mut to a JSON document. Hot top-level
// scalar mutations ($set, $unset, $inc, $min, $max, $mul, $currentDate) execute
// via a zero-map buger/jsonparser byte-splicer into pooled scratch buffers;
// dotted paths, $rename, and array operators use the structured JSON path.
func applyDocumentMutationJSON(current []byte, mut DocumentMutation) ([]byte, bool, error) {
	if fastOut, fastChanged, fastHandled, err := tryFastTopLevelJSONMutation(current, mut); fastHandled || err != nil {
		return fastOut, fastChanged, err
	}
	return applyGeneralJSONMutation(current, mut)
}

func hasDuplicateMutationPaths(ops []FieldMutation) bool {
	if len(ops) <= 8 {
		for i := range ops {
			if ops[i].Op == FieldOpSetOnInsert {
				continue
			}
			for j := i + 1; j < len(ops); j++ {
				if ops[j].Op == FieldOpSetOnInsert {
					continue
				}
				if ops[i].Path == ops[j].Path {
					return true
				}
			}
		}
		return false
	}
	seen := make(map[string]struct{}, len(ops))
	for i := range ops {
		if ops[i].Op == FieldOpSetOnInsert {
			continue
		}
		if _, dup := seen[ops[i].Path]; dup {
			return true
		}
		seen[ops[i].Path] = struct{}{}
	}
	return false
}

func tryFastTopLevelJSONMutation(current []byte, mut DocumentMutation) ([]byte, bool, bool, error) {
	if hasDuplicateMutationPaths(mut.Ops) {
		return nil, false, false, nil
	}
	for i := range mut.Ops {
		op := &mut.Ops[i]
		if op.Op == FieldOpSetOnInsert {
			continue
		}
		if strings.ContainsRune(op.Path, '.') {
			return nil, false, false, nil
		}
		switch op.Op {
		case FieldOpSet, FieldOpUnset, FieldOpInc, FieldOpMin, FieldOpMax, FieldOpMul, FieldOpCurrentDate:
		default:
			return nil, false, false, nil
		}
	}
	now := mut.nowUTC()
	var seenInline [8]bool
	seen := seenInline[:0]
	if len(mut.Ops) <= len(seenInline) {
		seen = seenInline[:len(mut.Ops)]
	} else {
		seen = make([]bool, len(mut.Ops))
	}

	bp := getJSONMutationBuf(len(current) + 64)
	defer putJSONMutationBuf(bp)

	dst := append(*bp, '{')
	first := true
	changed := false
	var dupTarget bool
	var parseErr error

	err := jsonparser.ObjectEach(current, func(key []byte, value []byte, dataType jsonparser.ValueType, offset int) error {
		matchedIdx := -1
		for i := range mut.Ops {
			if mut.Ops[i].Op == FieldOpSetOnInsert {
				continue
			}
			if len(mut.Ops[i].Path) == len(key) && string(key) == mut.Ops[i].Path {
				if matchedIdx >= 0 {
					dupTarget = true
					return errStopJSONFastPath
				}
				matchedIdx = i
			}
		}
		if matchedIdx < 0 {
			if !first {
				dst = append(dst, ',')
			}
			first = false
			dst = appendJSONQuotedString(dst, string(key))
			dst = append(dst, ':')
			if dataType == jsonparser.String {
				dst = append(dst, '"')
				dst = append(dst, value...)
				dst = append(dst, '"')
			} else {
				dst = append(dst, value...)
			}
			return nil
		}
		seen[matchedIdx] = true
		op := &mut.Ops[matchedIdx]
		if op.Op == FieldOpUnset {
			changed = true
			return nil
		}
		var newVal []byte
		var opChanged bool
		var opErr error
		newVal, opChanged, opErr = evalJSONFastOp(value, dataType, op, now)
		if opErr != nil {
			parseErr = opErr
			return opErr
		}
		if opChanged {
			changed = true
		}
		if !first {
			dst = append(dst, ',')
		}
		first = false
		dst = appendJSONQuotedString(dst, string(key))
		dst = append(dst, ':')
		if opChanged {
			dst = append(dst, newVal...)
		} else if dataType == jsonparser.String {
			dst = append(dst, '"')
			dst = append(dst, value...)
			dst = append(dst, '"')
		} else {
			dst = append(dst, value...)
		}
		return nil
	})
	if dupTarget {
		return nil, false, false, nil
	}
	if parseErr != nil {
		return nil, false, true, parseErr
	}
	if err != nil {
		return nil, false, true, err
	}

	// Append newly created fields (not present in current).
	for i := range mut.Ops {
		op := &mut.Ops[i]
		if op.Op == FieldOpSetOnInsert || seen[i] || op.Op == FieldOpUnset {
			continue
		}
		var valBytes []byte
		var valErr error
		switch op.Op {
		case FieldOpSet, FieldOpInc, FieldOpMin, FieldOpMax:
			valBytes, valErr = appendJSONFieldValue(nil, op.Value)
		case FieldOpMul:
			valBytes = []byte{'0'}
		case FieldOpCurrentDate:
			if op.CurrentDateTimestamp {
				valBytes = strconv.AppendInt(nil, now.Unix(), 10)
			} else {
				valBytes = appendJSONQuotedString(nil, now.Format(time.RFC3339Nano))
			}
		}
		if valErr != nil {
			return nil, false, true, valErr
		}
		if !first {
			dst = append(dst, ',')
		}
		first = false
		dst = appendJSONQuotedString(dst, op.Path)
		dst = append(dst, ':')
		dst = append(dst, valBytes...)
		changed = true
	}

	if !changed {
		return nil, false, true, nil
	}
	dst = append(dst, '}')
	*bp = dst
	return bytes.Clone(dst), true, true, nil
}

var errStopJSONFastPath = errors.New("stop json fast path")

func evalJSONFastOp(raw []byte, dt jsonparser.ValueType, op *FieldMutation, now time.Time) ([]byte, bool, error) {
	switch op.Op {
	case FieldOpSet:
		enc, err := appendJSONFieldValue(nil, op.Value)
		if err != nil {
			return nil, false, err
		}
		if dt == jsonparser.String {
			switch op.Value.Kind {
			case FieldValueString:
				if unesc, uerr := jsonparser.Unescape(raw, nil); uerr == nil && string(unesc) == op.Value.Str {
					return nil, false, nil
				}
			case FieldValueDateTime:
				want := time.UnixMilli(op.Value.Int64).UTC().Format(time.RFC3339Nano)
				if unesc, uerr := jsonparser.Unescape(raw, nil); uerr == nil && string(unesc) == want {
					return nil, false, nil
				}
			case FieldValueRawJSON:
				if len(enc) >= 2 && enc[0] == '"' {
					var want string
					if json.Unmarshal(enc, &want) == nil {
						if unesc, uerr := jsonparser.Unescape(raw, nil); uerr == nil && string(unesc) == want {
							return nil, false, nil
						}
					}
				}
			}
		} else if len(enc) == 0 || enc[0] != '"' {
			if bytes.Equal(bytes.TrimSpace(raw), enc) {
				return nil, false, nil
			}
		}
		return enc, true, nil
	case FieldOpCurrentDate:
		if op.CurrentDateTimestamp {
			enc := strconv.AppendInt(nil, now.Unix(), 10)
			if dt == jsonparser.Number && bytes.Equal(raw, enc) {
				return nil, false, nil
			}
			return enc, true, nil
		}
		s := now.Format(time.RFC3339Nano)
		if dt == jsonparser.String && string(raw) == s {
			return nil, false, nil
		}
		return appendJSONQuotedString(nil, s), true, nil
	case FieldOpInc:
		if dt != jsonparser.Number {
			return nil, false, fmt.Errorf("collections: cannot apply $inc to non-numeric JSON field %q", op.Path)
		}
		if op.Value.Kind == FieldValueInt32 || op.Value.Kind == FieldValueInt64 {
			d := op.Value.Int64
			if d == 0 {
				return nil, false, nil
			}
			if cur, ok := parseInt64Bytes(raw); ok {
				if (d > 0 && cur > math.MaxInt64-d) || (d < 0 && cur < math.MinInt64-d) {
					return nil, false, errors.New("collections: JSON $inc int64 overflow")
				}
				return strconv.AppendInt(nil, cur+d, 10), true, nil
			}
			curF, err := parseFloat64Bytes(raw)
			if err != nil {
				return nil, false, err
			}
			nextF := curF + float64(d)
			if math.IsNaN(nextF) || math.IsInf(nextF, 0) {
				return nil, false, errors.New("collections: JSON $inc float64 overflow")
			}
			return formatFloat64JSON(nil, nextF), true, nil
		}
		if op.Value.Float64 == 0 {
			return nil, false, nil
		}
		curF, err := parseFloat64Bytes(raw)
		if err != nil {
			return nil, false, err
		}
		nextF := curF + op.Value.Float64
		if math.IsNaN(nextF) || math.IsInf(nextF, 0) {
			return nil, false, errors.New("collections: JSON $inc float64 overflow")
		}
		return formatFloat64JSON(nil, nextF), true, nil
	case FieldOpMul:
		if dt != jsonparser.Number {
			return nil, false, fmt.Errorf("collections: cannot apply $mul to non-numeric JSON field %q", op.Path)
		}
		if op.Value.Kind == FieldValueInt32 || op.Value.Kind == FieldValueInt64 {
			if cur, ok := parseInt64Bytes(raw); ok {
				next, ok := checkedMulInt64Patch(cur, op.Value.Int64)
				if !ok {
					return nil, false, errors.New("collections: JSON $mul int64 overflow")
				}
				if next == cur {
					return nil, false, nil
				}
				return strconv.AppendInt(nil, next, 10), true, nil
			}
			curF, err := parseFloat64Bytes(raw)
			if err != nil {
				return nil, false, err
			}
			nextF := curF * float64(op.Value.Int64)
			if math.IsNaN(nextF) || math.IsInf(nextF, 0) {
				return nil, false, errors.New("collections: JSON $mul float64 overflow")
			}
			if nextF == curF {
				return nil, false, nil
			}
			return formatFloat64JSON(nil, nextF), true, nil
		}
		curF, err := parseFloat64Bytes(raw)
		if err != nil {
			return nil, false, err
		}
		nextF := curF * op.Value.Float64
		if math.IsNaN(nextF) || math.IsInf(nextF, 0) {
			return nil, false, errors.New("collections: JSON $mul float64 overflow")
		}
		if nextF == curF {
			return nil, false, nil
		}
		return formatFloat64JSON(nil, nextF), true, nil
	case FieldOpMin, FieldOpMax:
		curFV, ok := jsonRawToFieldValue(raw, dt)
		if !ok {
			return nil, false, fmt.Errorf("collections: unsupported JSON $min/$max existing field %q", op.Path)
		}
		tgtFV, ok := normalizeFieldValueForJSONComparison(op.Value)
		if !ok {
			return nil, false, fmt.Errorf("collections: unsupported JSON $min/$max operand kind %d", op.Value.Kind)
		}
		cmp := compareFieldValues(curFV, tgtFV)
		replace := (op.Op == FieldOpMin && cmp > 0) || (op.Op == FieldOpMax && cmp < 0)
		if !replace {
			return nil, false, nil
		}
		enc, err := appendJSONFieldValue(nil, op.Value)
		return enc, true, err
	default:
		return nil, false, fmt.Errorf("collections: unsupported JSON fast op %d", op.Op)
	}
}

func jsonRawToFieldValue(raw []byte, dt jsonparser.ValueType) (FieldValue, bool) {
	switch dt {
	case jsonparser.Null:
		return FieldNull(), true
	case jsonparser.Boolean:
		b, err := jsonparser.ParseBoolean(raw)
		if err != nil {
			return FieldValue{}, false
		}
		return FieldBool(b), true
	case jsonparser.Number:
		if i, ok := parseInt64Bytes(raw); ok {
			return FieldInt64(i), true
		}
		f, err := parseFloat64Bytes(raw)
		if err != nil {
			return FieldValue{}, false
		}
		return FieldFloat64(f), true
	case jsonparser.String:
		unesc, err := jsonparser.Unescape(raw, nil)
		if err != nil {
			return FieldValue{}, false
		}
		return FieldString(string(unesc)), true
	default:
		return FieldValue{}, false
	}
}

func applyGeneralJSONMutation(current []byte, mut DocumentMutation) ([]byte, bool, error) {
	dec := json.NewDecoder(bytes.NewReader(current))
	dec.UseNumber()
	var root map[string]any
	if err := dec.Decode(&root); err != nil {
		return nil, false, err
	}
	if root == nil {
		root = make(map[string]any)
	}
	now := mut.nowUTC()
	changed := false
	for i := range mut.Ops {
		op := &mut.Ops[i]
		if op.Op == FieldOpSetOnInsert {
			continue
		}
		opChanged, err := applyJSONMapMutationOp(root, op, now)
		if err != nil {
			return nil, false, err
		}
		if opChanged {
			changed = true
		}
	}
	if !changed {
		return nil, false, nil
	}
	out, err := json.Marshal(root)
	if err != nil {
		return nil, false, err
	}
	return out, true, nil
}

func fieldValueToJSONAny(v FieldValue) (any, error) {
	switch v.Kind {
	case FieldValueNull:
		return nil, nil
	case FieldValueBool:
		return v.Bool, nil
	case FieldValueInt32, FieldValueInt64:
		return v.Int64, nil
	case FieldValueFloat64:
		return v.Float64, nil
	case FieldValueString:
		return v.Str, nil
	case FieldValueDateTime:
		return time.UnixMilli(v.Int64).UTC().Format(time.RFC3339Nano), nil
	case FieldValueTimestamp:
		return int64(v.TimestampT), nil
	case FieldValueRawJSON:
		dec := json.NewDecoder(bytes.NewReader(v.Bytes))
		dec.UseNumber()
		var out any
		if err := dec.Decode(&out); err != nil {
			return nil, err
		}
		return out, nil
	default:
		return nil, fmt.Errorf("collections: unsupported FieldValue kind %d for JSON", v.Kind)
	}
}

func jsonAnyToFieldValue(v any) (FieldValue, bool) {
	switch x := v.(type) {
	case nil:
		return FieldNull(), true
	case bool:
		return FieldBool(x), true
	case int64:
		return FieldInt64(x), true
	case int32:
		return FieldInt32(x), true
	case float64:
		return FieldFloat64(x), true
	case json.Number:
		if i, err := x.Int64(); err == nil {
			return FieldInt64(i), true
		}
		if f, err := x.Float64(); err == nil {
			return FieldFloat64(f), true
		}
		return FieldValue{}, false
	case string:
		return FieldString(x), true
	default:
		return FieldValue{}, false
	}
}

func applyJSONMapMutationOp(root map[string]any, op *FieldMutation, now time.Time) (bool, error) {
	if op.Op == FieldOpRename {
		srcSegs := strings.Split(op.Path, ".")
		val, found := getJSONMapPath(root, srcSegs)
		if !found {
			return false, nil
		}
		unsetJSONMapPath(root, srcSegs)
		if _, err := setJSONMapPath(root, strings.Split(op.TargetPath, "."), val); err != nil {
			return false, err
		}
		return true, nil
	}
	segs := strings.Split(op.Path, ".")
	switch op.Op {
	case FieldOpUnset:
		return unsetJSONMapPath(root, segs), nil
	case FieldOpSet:
		av, err := fieldValueToJSONAny(op.Value)
		if err != nil {
			return false, err
		}
		return setJSONMapPath(root, segs, av)
	case FieldOpCurrentDate:
		if op.CurrentDateTimestamp {
			return setJSONMapPath(root, segs, now.Unix())
		}
		return setJSONMapPath(root, segs, now.Format(time.RFC3339Nano))
	case FieldOpInc:
		cur, found := getJSONMapPath(root, segs)
		if !found {
			av, err := fieldValueToJSONAny(op.Value)
			if err != nil {
				return false, err
			}
			return setJSONMapPath(root, segs, av)
		}
		curFV, ok := jsonAnyToFieldValue(cur)
		if !ok || (curFV.Kind != FieldValueInt32 && curFV.Kind != FieldValueInt64 && curFV.Kind != FieldValueFloat64) {
			return false, fmt.Errorf("collections: cannot apply $inc to non-numeric JSON field %q", op.Path)
		}
		if (curFV.Kind == FieldValueInt32 || curFV.Kind == FieldValueInt64) && (op.Value.Kind == FieldValueInt32 || op.Value.Kind == FieldValueInt64) {
			d := op.Value.Int64
			if d == 0 {
				return false, nil
			}
			if (d > 0 && curFV.Int64 > math.MaxInt64-d) || (d < 0 && curFV.Int64 < math.MinInt64-d) {
				return false, errors.New("collections: JSON $inc int64 overflow")
			}
			return setJSONMapPath(root, segs, curFV.Int64+d)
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
			return false, nil
		}
		next := cf + df
		if math.IsNaN(next) || math.IsInf(next, 0) {
			return false, errors.New("collections: JSON $inc float64 overflow")
		}
		return setJSONMapPath(root, segs, next)
	case FieldOpMul:
		cur, found := getJSONMapPath(root, segs)
		if !found {
			return setJSONMapPath(root, segs, int64(0))
		}
		curFV, ok := jsonAnyToFieldValue(cur)
		if !ok || (curFV.Kind != FieldValueInt32 && curFV.Kind != FieldValueInt64 && curFV.Kind != FieldValueFloat64) {
			return false, fmt.Errorf("collections: cannot apply $mul to non-numeric JSON field %q", op.Path)
		}
		if (curFV.Kind == FieldValueInt32 || curFV.Kind == FieldValueInt64) && (op.Value.Kind == FieldValueInt32 || op.Value.Kind == FieldValueInt64) {
			prod, ok := checkedMulInt64Patch(curFV.Int64, op.Value.Int64)
			if !ok {
				return false, errors.New("collections: JSON $mul int64 overflow")
			}
			if prod == curFV.Int64 {
				return false, nil
			}
			return setJSONMapPath(root, segs, prod)
		}
		cf := curFV.Float64
		if curFV.Kind != FieldValueFloat64 {
			cf = float64(curFV.Int64)
		}
		ff := op.Value.Float64
		if op.Value.Kind != FieldValueFloat64 {
			ff = float64(op.Value.Int64)
		}
		next := cf * ff
		if math.IsNaN(next) || math.IsInf(next, 0) {
			return false, errors.New("collections: JSON $mul float64 overflow")
		}
		if next == cf {
			return false, nil
		}
		return setJSONMapPath(root, segs, next)
	case FieldOpMin, FieldOpMax:
		cur, found := getJSONMapPath(root, segs)
		if !found {
			av, err := fieldValueToJSONAny(op.Value)
			if err != nil {
				return false, err
			}
			return setJSONMapPath(root, segs, av)
		}
		curFV, ok := jsonAnyToFieldValue(cur)
		if !ok {
			return false, fmt.Errorf("collections: unsupported JSON $min/$max field %q", op.Path)
		}
		tgtFV, ok := normalizeFieldValueForJSONComparison(op.Value)
		if !ok {
			return false, fmt.Errorf("collections: unsupported JSON $min/$max operand kind %d", op.Value.Kind)
		}
		cmp := compareFieldValues(curFV, tgtFV)
		if (op.Op == FieldOpMin && cmp > 0) || (op.Op == FieldOpMax && cmp < 0) {
			av, err := fieldValueToJSONAny(op.Value)
			if err != nil {
				return false, err
			}
			return setJSONMapPath(root, segs, av)
		}
		return false, nil
	case FieldOpPush, FieldOpAddToSet, FieldOpPop, FieldOpPull, FieldOpPullAll:
		return applyJSONMapArrayOp(root, segs, op)
	default:
		return false, fmt.Errorf("collections: unsupported mutation op %d", op.Op)
	}
}

func applyJSONMapArrayOp(root map[string]any, segs []string, op *FieldMutation) (bool, error) {
	cur, found := getJSONMapPath(root, segs)
	arr := []any{}
	if found {
		sl, ok := cur.([]any)
		if !ok {
			return false, fmt.Errorf("collections: JSON field %q is not an array", op.Path)
		}
		arr = make([]any, len(sl))
		copy(arr, sl)
	}
	switch op.Op {
	case FieldOpPush:
		var items []any
		if op.HasEach {
			items = make([]any, 0, len(op.Values))
			for _, fv := range op.Values {
				av, err := fieldValueToJSONAny(fv)
				if err != nil {
					return false, err
				}
				items = append(items, av)
			}
		} else {
			av, err := fieldValueToJSONAny(op.Value)
			if err != nil {
				return false, err
			}
			items = []any{av}
		}
		if op.Position != nil {
			pos := *op.Position
			if pos > len(arr) {
				pos = len(arr)
			}
			next := make([]any, 0, len(arr)+len(items))
			next = append(next, arr[:pos]...)
			next = append(next, items...)
			next = append(next, arr[pos:]...)
			arr = next
		} else {
			arr = append(arr, items...)
		}
		if op.Slice != nil {
			sl := *op.Slice
			if sl == 0 {
				arr = []any{}
			} else if sl > 0 && len(arr) > sl {
				arr = arr[:sl]
			} else if sl < 0 && sl > -len(arr) {
				arr = arr[len(arr)+sl:]
			}
		}
		return setJSONMapPath(root, segs, arr)
	case FieldOpAddToSet:
		var items []FieldValue
		if op.HasEach {
			items = op.Values
		} else {
			items = []FieldValue{op.Value}
		}
		if len(arr)*len(items) > documentMutationMaxComparisonWork {
			return false, errors.New("collections: $addToSet exceeded comparison work budget")
		}
		added := false
		for _, fv := range items {
			av, err := fieldValueToJSONAny(fv)
			if err != nil {
				return false, err
			}
			exists := false
			for _, existing := range arr {
				if jsonValuesEqual(existing, av) {
					exists = true
					break
				}
			}
			if !exists {
				arr = append(arr, av)
				added = true
			}
		}
		if !added && found {
			return false, nil
		}
		return setJSONMapPath(root, segs, arr)
	case FieldOpPop:
		if !found || len(arr) == 0 {
			return false, nil
		}
		if op.PopDirection < 0 {
			arr = arr[1:]
		} else {
			arr = arr[:len(arr)-1]
		}
		return setJSONMapPath(root, segs, arr)
	case FieldOpPull, FieldOpPullAll:
		if !found || len(arr) == 0 {
			return false, nil
		}
		var targets []any
		if op.Op == FieldOpPull {
			av, err := fieldValueToJSONAny(op.Value)
			if err != nil {
				return false, err
			}
			targets = []any{av}
		} else {
			targets = make([]any, 0, len(op.Values))
			for _, fv := range op.Values {
				av, err := fieldValueToJSONAny(fv)
				if err != nil {
					return false, err
				}
				targets = append(targets, av)
			}
		}
		if len(arr)*len(targets) > documentMutationMaxComparisonWork {
			return false, errors.New("collections: $pull/$pullAll exceeded comparison work budget")
		}
		dst := make([]any, 0, len(arr))
		removed := false
		for _, el := range arr {
			match := false
			for _, tgt := range targets {
				if jsonValuesEqual(el, tgt) {
					match = true
					break
				}
			}
			if match {
				removed = true
			} else {
				dst = append(dst, el)
			}
		}
		if !removed {
			return false, nil
		}
		return setJSONMapPath(root, segs, dst)
	}
	return false, nil
}

func jsonValuesEqual(a, b any) bool {
	af, aok := jsonAnyToFieldValue(a)
	bf, bok := jsonAnyToFieldValue(b)
	if aok && bok {
		return compareFieldValues(af, bf) == 0
	}
	ba, errA := json.Marshal(a)
	bb, errB := json.Marshal(b)
	if errA != nil || errB != nil {
		return false
	}
	return bytes.Equal(ba, bb)
}

func getJSONMapPath(root map[string]any, segs []string) (any, bool) {
	cur := root
	for i, seg := range segs {
		v, ok := cur[seg]
		if !ok {
			return nil, false
		}
		if i == len(segs)-1 {
			return v, true
		}
		next, ok := v.(map[string]any)
		if !ok {
			return nil, false
		}
		cur = next
	}
	return nil, false
}

func setJSONMapPath(root map[string]any, segs []string, val any) (bool, error) {
	cur := root
	for i := 0; i < len(segs)-1; i++ {
		seg := segs[i]
		v, ok := cur[seg]
		if !ok {
			child := make(map[string]any)
			cur[seg] = child
			cur = child
			continue
		}
		child, ok := v.(map[string]any)
		if !ok {
			return false, fmt.Errorf("collections: cannot traverse non-object JSON field %q", seg)
		}
		cur = child
	}
	last := segs[len(segs)-1]
	if prev, ok := cur[last]; ok && jsonValuesEqual(prev, val) {
		return false, nil
	}
	cur[last] = val
	return true, nil
}

func unsetJSONMapPath(root map[string]any, segs []string) bool {
	cur := root
	for i := 0; i < len(segs)-1; i++ {
		v, ok := cur[segs[i]]
		if !ok {
			return false
		}
		child, ok := v.(map[string]any)
		if !ok {
			return false
		}
		cur = child
	}
	last := segs[len(segs)-1]
	if _, ok := cur[last]; !ok {
		return false
	}
	delete(cur, last)
	return true
}

func buildJSONUpsertDocument(id []byte, mut DocumentMutation, opts MutateOptions) ([]byte, error) {
	root := make(map[string]any, len(mut.Ops)+len(opts.UpsertFilterFields)+1)
	if opts.UpsertIDValue != nil {
		av, err := fieldValueToJSONAny(*opts.UpsertIDValue)
		if err != nil {
			return nil, err
		}
		root["_id"] = av
	} else {
		root["_id"] = decodeIDForUpsert(id)
	}
	for _, p := range opts.UpsertFilterFields {
		if p.Op != FilterOpEq || p.Field == "_id" {
			continue
		}
		av, err := fieldValueToJSONAny(p.Value)
		if err != nil {
			return nil, err
		}
		if _, err := setJSONMapPath(root, strings.Split(p.Field, "."), av); err != nil {
			return nil, err
		}
	}
	now := mut.nowUTC()
	for i := range mut.Ops {
		op := &mut.Ops[i]
		if op.Op == FieldOpSetOnInsert {
			if op.Path == "_id" {
				continue
			}
			av, err := fieldValueToJSONAny(op.Value)
			if err != nil {
				return nil, err
			}
			if _, err := setJSONMapPath(root, strings.Split(op.Path, "."), av); err != nil {
				return nil, err
			}
			continue
		}
		if _, err := applyJSONMapMutationOp(root, op, now); err != nil {
			return nil, err
		}
	}
	return json.Marshal(root)
}

func matchJSONDocumentFilter(raw []byte, filter DocumentFilter) (bool, error) {
	for _, p := range filter.Predicates {
		var segs []string
		if strings.ContainsRune(p.Field, '.') {
			segs = strings.Split(p.Field, ".")
		} else {
			segs = []string{p.Field}
		}
		val, dt, _, err := jsonparser.Get(raw, segs...)
		if err != nil {
			if errors.Is(err, jsonparser.KeyPathNotFoundError) {
				if predicateMatchesMissingField(p) {
					continue
				}
				return false, nil
			}
			return false, err
		}
		fv, ok := jsonRawToFieldValue(val, dt)
		if !ok {
			return false, nil
		}
		fvRank, fvRankOK := fieldValueBSONRankOf(fv)
		if !fvRankOK {
			return false, nil
		}
		if p.Op == FilterOpIn {
			matched := false
			for _, candidate := range p.Values {
				cRank, cRankOK := fieldValueBSONRankOf(candidate)
				if cRankOK && cRank == fvRank && compareFieldValues(fv, candidate) == 0 {
					matched = true
					break
				}
			}
			if !matched {
				return false, nil
			}
			continue
		}
		tRank, tRankOK := fieldValueBSONRankOf(p.Value)
		if !tRankOK || fvRank != tRank {
			return false, nil
		}
		cmp := compareFieldValues(fv, p.Value)
		switch p.Op {
		case FilterOpEq:
			if cmp != 0 {
				return false, nil
			}
		case FilterOpGt:
			if cmp <= 0 {
				return false, nil
			}
		case FilterOpGte:
			if cmp < 0 {
				return false, nil
			}
		case FilterOpLt:
			if cmp >= 0 {
				return false, nil
			}
		case FilterOpLte:
			if cmp > 0 {
				return false, nil
			}
		default:
			return false, fmt.Errorf("collections: unsupported filter op %d", p.Op)
		}
	}
	return true, nil
}

func extractJSONSortField(raw []byte, field string) (FieldValue, bool) {
	var segs []string
	if strings.ContainsRune(field, '.') {
		segs = strings.Split(field, ".")
	} else {
		segs = []string{field}
	}
	val, dt, _, err := jsonparser.Get(raw, segs...)
	if err != nil {
		return FieldValue{}, false
	}
	return jsonRawToFieldValue(val, dt)
}

func projectMutationJSONDocument(raw []byte, fields []string) ([]byte, error) {
	if len(fields) == 0 {
		return bytes.Clone(raw), nil
	}
	want := make(map[string]struct{}, len(fields)+1)
	want["_id"] = struct{}{}
	for _, f := range fields {
		want[f] = struct{}{}
	}
	dst := make([]byte, 0, len(raw))
	dst = append(dst, '{')
	first := true
	err := jsonparser.ObjectEach(raw, func(key []byte, value []byte, dataType jsonparser.ValueType, offset int) error {
		if _, ok := want[string(key)]; !ok {
			return nil
		}
		if !first {
			dst = append(dst, ',')
		}
		first = false
		dst = appendJSONQuotedString(dst, string(key))
		dst = append(dst, ':')
		if dataType == jsonparser.String {
			dst = append(dst, '"')
			dst = append(dst, value...)
			dst = append(dst, '"')
		} else {
			dst = append(dst, value...)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	dst = append(dst, '}')
	return dst, nil
}
