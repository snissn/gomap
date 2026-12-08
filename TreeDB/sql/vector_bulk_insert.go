package sql

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/query"
)

type bulkVectorFieldSpec struct {
	name       string
	isString   bool
	vectorDims int
	stmtColIdx int
}

// tryExecBulkVectorInsert executes multi-row INSERT statements against eligible
// ENGINE = vector collections via Wave 6 direct-binary BulkInsertFloat32Vectors
// or BulkInsertTypedBatch, bypassing per-row JSON vector formatting and parsing.
//
// It returns (rowsAffected, true, err) when the statement is handled by the
// bulk vector fast path (including fail-closed validation errors), or
// (0, false, nil) to fall back cleanly to the standard INSERT path.
func tryExecBulkVectorInsert(
	ctx context.Context,
	mgr *collections.CollectionManager,
	col *collections.Collection,
	meta collections.CollectionMeta,
	format collections.DocumentFormat,
	stmt *InsertStmt,
	params []ParamValue,
	idColIdx int,
	docColIdx int,
) (int64, bool, error) {
	n := len(stmt.Rows)
	if n < 2 || n > collections.DefaultTypedBulkInsertBatchSize || docColIdx >= 0 || meta.Options.Engine != collections.EngineVector || format != collections.DocumentFormatJSON || col.RLSEnabled() {
		return 0, false, nil
	}

	layout, err := collections.ResolveTypedStorageLayout(meta)
	if err != nil || !layout.Enabled || len(layout.Fields) == 0 || layout.RetainedPayload != collections.ColumnRetainedPayloadNonColumn {
		return 0, false, nil
	}
	if col.StorageLayoutSummary().RetainedPayloadEncoding != collections.ColumnRetainedPayloadEncodingJSON {
		return 0, false, nil
	}

	enumCols, err := loadTableEnumColumnsCtx(ctx, mgr, stmt.Table)
	if err != nil {
		return 0, true, err
	}
	if len(enumCols) > 0 {
		return 0, false, nil
	}

	fields, ok := planBulkVectorFields(meta, layout, stmt.Columns)
	if !ok {
		return 0, false, nil
	}

	// Ensure all rows match the target column count; otherwise defer to the
	// standard path for uniform arity/null error handling.
	for _, row := range stmt.Rows {
		if len(row) != len(stmt.Columns) {
			return 0, false, nil
		}
	}

	// Identify any extra non-typed retained columns (e.g. `id` on
	// cosine_normalized_f32_v1 tables, or auxiliary non-indexed fields).
	typedColSet := make([]bool, len(stmt.Columns))
	for _, f := range fields {
		typedColSet[f.stmtColIdx] = true
	}
	var extraCols []int
	retainedIDColIdx := -1
	for ci, name := range stmt.Columns {
		if ci == idColIdx || typedColSet[ci] {
			continue
		}
		if strings.Contains(name, ".") {
			return 0, false, nil
		}
		if name == "id" {
			retainedIDColIdx = ci
		}
		extraCols = append(extraCols, ci)
	}

	// Allocate contiguous typed column buffers once for the entire batch.
	ids := make([][]byte, n)
	typedCols := make([]collections.TypedColumnBatch, len(fields))
	singleVecDims := 0
	vectorBytesPerRow := 0
	for fi, f := range fields {
		typedCols[fi].Name = f.name
		if f.isString {
			typedCols[fi].Strings = make([]string, n)
		} else {
			if n > int(^uint(0)>>1)/f.vectorDims {
				return 0, false, nil
			}
			typedCols[fi].Float32VectorsFlat = make([]float32, n*f.vectorDims)
			singleVecDims = f.vectorDims
			vectorBytesPerRow += f.vectorDims * 4
		}
	}

	// Only allocate per-row retained JSON when extra columns exist that cannot
	// be represented by BulkInsertTypedBatch's automatic `{"id":"..."}` builder.
	needCustomRetained := len(extraCols) > 0
	if len(extraCols) == 1 && retainedIDColIdx >= 0 && idColIdx < 0 {
		// Optimistically defer retained allocation if `id` is always a UTF-8
		// string matching ids[ri]; switch to custom retained if any row has a
		// numeric `id`.
		needCustomRetained = false
	}
	var retained [][]byte
	if needCustomRetained {
		retained = make([][]byte, n)
	}

	for ri, row := range stmt.Rows {
		if err := ctx.Err(); err != nil {
			return 0, true, err
		}

		// 1. Resolve document ID.
		var rowID []byte
		var retainedIDVal query.Value
		hasRetainedIDVal := false
		if retainedIDColIdx >= 0 {
			v, err := evalDMLExprWithMgr(row[retainedIDColIdx], params, mgr)
			if err != nil {
				return 0, true, err
			}
			retainedIDVal = v
			hasRetainedIDVal = true
		}

		if idColIdx >= 0 {
			iv, err := evalDMLExprWithMgr(row[idColIdx], params, mgr)
			if err != nil {
				return 0, true, err
			}
			rowID, err = queryValueToIDBytes(iv)
			if err != nil {
				return 0, true, err
			}
		} else if hasRetainedIDVal && retainedIDVal.Kind == query.KindString {
			if s := retainedIDVal.AsString(); s != "" {
				rowID = []byte(s)
			}
		}
		if len(rowID) == 0 {
			rowID = nextAutoRowID()
		}
		if !utf8.Valid(rowID) {
			return 0, false, nil
		}
		ids[ri] = rowID

		// 2. Extract declared typed columns directly into contiguous buffers.
		for fi, f := range fields {
			expr := row[f.stmtColIdx]
			if f.isString {
				v, err := evalDMLExprWithMgr(expr, params, mgr)
				if err != nil {
					return 0, true, err
				}
				if v.Kind != query.KindString {
					return 0, false, nil
				}
				s := v.AsString()
				if !utf8.ValidString(s) {
					return 0, false, nil
				}
				typedCols[fi].Strings[ri] = s
				continue
			}

			dst := typedCols[fi].Float32VectorsFlat[ri*f.vectorDims : (ri+1)*f.vectorDims]
			if err := extractFloat32VectorInto(dst, expr, params, mgr, f.name); err != nil {
				return 0, true, err
			}
		}

		// 3. Build retained JSON only for non-typed extra columns when needed.
		if len(extraCols) > 0 {
			if !needCustomRetained {
				// Single extra column is `id` and idColIdx < 0. If it's a
				// non-empty string matching rowID, BulkInsertTypedBatch's
				// automatic `{"id":"..."}` matches identically.
				if !hasRetainedIDVal || retainedIDVal.Kind != query.KindString || retainedIDVal.AsString() != string(rowID) {
					needCustomRetained = true
					retained = make([][]byte, n)
					for prev := 0; prev < ri; prev++ {
						rb, mErr := json.Marshal(map[string]any{"id": string(ids[prev])})
						if mErr != nil {
							return 0, true, mErr
						}
						retained[prev] = rb
					}
				}
			}
			if needCustomRetained {
				docMap := make(map[string]any, len(extraCols)+1)
				for _, ci := range extraCols {
					var v query.Value
					if ci == retainedIDColIdx && hasRetainedIDVal {
						v = retainedIDVal
					} else {
						var evalErr error
						v, evalErr = evalDMLExprWithMgr(row[ci], params, mgr)
						if evalErr != nil {
							return 0, true, evalErr
						}
					}
					docMap[stmt.Columns[ci]] = queryValueToGo(v)
				}
				if rawID, exists := docMap["id"]; !exists || rawID == nil {
					docMap["id"] = string(rowID)
				} else if s, ok := rawID.(string); ok && s != string(rowID) {
					// Retained "id" differs from explicit _id; fall back to
					// standard path which permits divergent _id and doc.id.
					return 0, false, nil
				}
				rb, mErr := json.Marshal(docMap)
				if mErr != nil {
					return 0, true, mErr
				}
				retained[ri] = rb
			}
		}
	}

	// Preserve SQL statement atomicity: only use BulkInsertTypedBatch when the
	// entire statement fits in a single atomic chunk (matching BulkInsertTypedBatch's
	// exact chunk byte budget). Multi-chunk statements fall back cleanly to the
	// standard single-batch insert path.
	totalChunkBytes := 0
	for ri, id := range ids {
		rowBytes := 32 + len(id) + vectorBytesPerRow
		if retained != nil {
			rowBytes += len(retained[ri])
		} else {
			rowBytes += len(id) + 10
		}
		for _, tc := range typedCols {
			if tc.Strings != nil {
				rowBytes += len(tc.Strings[ri]) + 4
			}
		}
		totalChunkBytes += rowBytes
		if totalChunkBytes > collections.DefaultTypedBulkInsertMaxChunkBytes {
			return 0, false, nil
		}
	}

	opts := collections.TypedBulkInsertOptions{
		BatchSize:      collections.DefaultTypedBulkInsertBatchSize,
		MaxChunkBytes:  collections.DefaultTypedBulkInsertMaxChunkBytes,
		SkipFinalFlush: true,
	}
	if retained == nil && len(typedCols) == 1 && typedCols[0].Float32VectorsFlat != nil {
		if _, _, err := col.BulkInsertFloat32Vectors(ids, typedCols[0].Name, typedCols[0].Float32VectorsFlat, singleVecDims, opts); err != nil {
			return 0, true, err
		}
		return int64(n), true, nil
	}
	if _, _, err := col.BulkInsertTypedBatch(ids, retained, typedCols, opts); err != nil {
		return 0, true, err
	}
	return int64(n), true, nil
}

func planBulkVectorFields(meta collections.CollectionMeta, layout collections.TypedStorageLayout, stmtCols []string) ([]bulkVectorFieldSpec, bool) {
	colIdxByName := make(map[string]int, len(stmtCols))
	for i, name := range stmtCols {
		colIdxByName[name] = i
	}

	fields := make([]bulkVectorFieldSpec, 0, len(layout.Fields))
	stringFieldSet := make(map[string]struct{})
	vectorFieldDims := make(map[string]int)

	for _, f := range layout.Fields {
		if f.Nullable || f.Name == "" || f.Path != f.Name || f.Name == "id" || f.Path == "id" || !utf8.ValidString(f.Name) {
			return nil, false
		}
		stmtIdx, present := colIdxByName[f.Name]
		if !present {
			return nil, false
		}
		switch string(f.ValueType) {
		case "string":
			if f.Owner != collections.TypedStorageOwnerRowAsset {
				return nil, false
			}
			stringFieldSet[f.Path] = struct{}{}
			fields = append(fields, bulkVectorFieldSpec{
				name:       f.Name,
				isString:   true,
				stmtColIdx: stmtIdx,
			})
		case "float32_vector":
			if f.Owner != collections.TypedStorageOwnerColumnPart || f.VectorDims <= 0 {
				return nil, false
			}
			vectorFieldDims[f.Path] = f.VectorDims
			fields = append(fields, bulkVectorFieldSpec{
				name:       f.Name,
				vectorDims: f.VectorDims,
				stmtColIdx: stmtIdx,
			})
		default:
			return nil, false
		}
	}

	if len(vectorFieldDims) == 0 {
		return nil, false
	}

	// Verify secondary, text, and vector indexes are compatible with
	// Collection.BulkInsertTypedBatch's fail-closed metadata checks.
	for _, idx := range meta.Indexes {
		if idx.ValueType != collections.IndexValueString || idx.MultiKey || len(idx.Components) != 0 {
			return nil, false
		}
		if _, ok := stringFieldSet[idx.Field]; !ok {
			return nil, false
		}
	}
	for _, tidx := range meta.TextIndexes {
		for _, tf := range tidx.Fields {
			if _, ok := stringFieldSet[tf.Field]; !ok {
				return nil, false
			}
		}
	}
	for _, vidx := range meta.VectorIndexes {
		if vidx.Strategy != collections.VectorIndexStrategyColumnGraph {
			return nil, false
		}
		dims, ok := vectorFieldDims[vidx.Field]
		if !ok || dims != vidx.Dimensions {
			return nil, false
		}
	}

	return fields, true
}

func extractFloat32VectorInto(dst []float32, expr Expr, params []ParamValue, mgr *collections.CollectionManager, colName string) error {
	// Zero-boxing hot path for bound []float32 parameters.
	if pe, ok := expr.(*ParamExpr); ok {
		if pe.Index < 0 || pe.Index >= len(params) {
			return fmt.Errorf("%w: parameter index %d out of range", ErrSyntax, pe.Index+1)
		}
		if params[pe.Index].IsVec {
			vec := params[pe.Index].Vec
			if vec == nil {
				return fmt.Errorf("treedb/sql: vector column %q requires non-null vector", colName)
			}
			if len(vec) != len(dst) {
				return fmt.Errorf("treedb/sql: vector column %q dimension mismatch: got %d want %d", colName, len(vec), len(dst))
			}
			copy(dst, vec)
			return nil
		}
	}

	// Direct extraction for ARRAY[...] literal expressions.
	if ae, ok := expr.(*ArrayExpr); ok {
		if len(ae.Elements) != len(dst) {
			return fmt.Errorf("treedb/sql: vector column %q dimension mismatch: got %d want %d", colName, len(ae.Elements), len(dst))
		}
		for i, elem := range ae.Elements {
			v, err := evalDMLExprWithMgr(elem, params, mgr)
			if err != nil {
				return err
			}
			f, err := queryValueToFiniteFloat32(v, colName, i)
			if err != nil {
				return err
			}
			dst[i] = f
		}
		return nil
	}

	v, err := evalDMLExprWithMgr(expr, params, mgr)
	if err != nil {
		return err
	}
	switch v.Kind {
	case query.KindArray:
		if len(v.Elems) != len(dst) {
			return fmt.Errorf("treedb/sql: vector column %q dimension mismatch: got %d want %d", colName, len(v.Elems), len(dst))
		}
		for i, elem := range v.Elems {
			f, err := queryValueToFiniteFloat32(elem, colName, i)
			if err != nil {
				return err
			}
			dst[i] = f
		}
		return nil
	case query.KindString:
		return parseVectorLiteralInto(dst, v.AsString(), colName)
	default:
		return fmt.Errorf("treedb/sql: vector column %q requires float vector", colName)
	}
}

func queryValueToFiniteFloat32(v query.Value, colName string, idx int) (float32, error) {
	var f float64
	switch v.Kind {
	case query.KindFloat64:
		f = v.F64
	case query.KindInt64:
		f = float64(v.I64)
	case query.KindUint64:
		f = float64(v.U64)
	default:
		return 0, fmt.Errorf("treedb/sql: vector column %q element %d is not numeric", colName, idx)
	}
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return 0, fmt.Errorf("treedb/sql: vector column %q element %d must be finite", colName, idx)
	}
	f32 := float32(f)
	if math.IsInf(float64(f32), 0) || math.IsNaN(float64(f32)) {
		return 0, fmt.Errorf("treedb/sql: vector column %q element %d overflows float32", colName, idx)
	}
	return f32, nil
}

func parseVectorLiteralInto(dst []float32, raw, colName string) error {
	s := strings.TrimSpace(raw)
	if len(s) < 2 || s[0] != '[' || s[len(s)-1] != ']' {
		return fmt.Errorf("treedb/sql: vector column %q invalid vector literal", colName)
	}
	inner := strings.TrimSpace(s[1 : len(s)-1])
	if inner == "" {
		return fmt.Errorf("treedb/sql: vector column %q dimension mismatch: got 0 want %d", colName, len(dst))
	}
	parts := strings.Split(inner, ",")
	if len(parts) != len(dst) {
		return fmt.Errorf("treedb/sql: vector column %q dimension mismatch: got %d want %d", colName, len(parts), len(dst))
	}
	for i, p := range parts {
		f, err := strconv.ParseFloat(strings.TrimSpace(p), 32)
		if err != nil {
			return fmt.Errorf("treedb/sql: vector column %q element %d invalid float: %w", colName, i, err)
		}
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return fmt.Errorf("treedb/sql: vector column %q element %d must be finite", colName, i)
		}
		dst[i] = float32(f)
	}
	return nil
}
