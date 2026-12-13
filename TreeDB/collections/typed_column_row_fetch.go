package collections

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"

	"github.com/snissn/gomap/TreeDB/internal/typedcolumn"
)

// ErrColumnPartNotFound is returned by FetchProjectedColumnRows when a
// requested (Generation, PartID) typed_column_part is no longer present in the
// active collection manifest (for example, after a concurrent compaction).
var ErrColumnPartNotFound = errors.New("collections: typed column part not found in active manifest")

// ErrColumnRowFetchMemoryLimitExceeded is returned by FetchProjectedColumnRows
// when retained materialized column buffers exceed ColumnarRowFetchOptions.MaxMemoryBytes.
var ErrColumnRowFetchMemoryLimitExceeded = errors.New("collections: targeted column row fetch exceeded memory limit")

// ColumnarPartRowRequest specifies the physical row indices to materialize from
// a single typed_column_part identified by (Generation, PartID).
type ColumnarPartRowRequest struct {
	Generation uint64
	PartID     uint64
	Rows       []int
}

// ColumnarPartRowBatch holds the materialized column slices for a single
// ColumnarPartRowRequest, aligned 1:1 with the caller's request.Rows slice.
// All returned slices and strings are owned copies safe to retain after
// FetchProjectedColumnRows returns.
type ColumnarPartRowBatch struct {
	Generation uint64
	PartID     uint64
	Rows       int
	Columns    []ProjectedColumnSlice
}

// ColumnarRowFetchOptions controls targeted multi-column row materialization.
type ColumnarRowFetchOptions struct {
	ReadIntegrity  ColumnAssetReadIntegrity
	MaxMemoryBytes int64
}

// ColumnarRowFetchStats summarizes a completed targeted multi-column row fetch.
type ColumnarRowFetchStats struct {
	PartsFetched    int64
	RowsFetched     int64
	GranulesDecoded int64
	BytesAllocated  int64
}

type columnarPartKey struct {
	generation uint64
	partID     uint64
}

// FetchProjectedColumnRows materializes only the requested columns for the
// requested (Generation, PartID, rowIdx) coordinates directly from
// typed_column_part assets, decoding only the granules/blocks that cover the
// requested rows.
func (c *Collection) FetchProjectedColumnRows(
	ctx context.Context,
	columnNames []string,
	requests []ColumnarPartRowRequest,
	opts ColumnarRowFetchOptions,
) ([]ColumnarPartRowBatch, ColumnarRowFetchStats, error) {
	if c == nil {
		return nil, ColumnarRowFetchStats{}, errCollectionNil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, ColumnarRowFetchStats{}, err
	}
	if len(requests) == 0 {
		return nil, ColumnarRowFetchStats{}, nil
	}
	if len(columnNames) == 0 {
		out := make([]ColumnarPartRowBatch, len(requests))
		for i, req := range requests {
			out[i] = ColumnarPartRowBatch{
				Generation: req.Generation,
				PartID:     req.PartID,
				Rows:       len(req.Rows),
			}
		}
		return out, ColumnarRowFetchStats{}, nil
	}
	if c.RLSEnabled() {
		_, _, bypass, err := c.ResolveRLSPrincipal(ctx)
		if err != nil {
			return nil, ColumnarRowFetchStats{}, err
		}
		if !bypass {
			return nil, ColumnarRowFetchStats{}, fmt.Errorf("%w: targeted column row fetch is disabled when RLS is enforced", ErrColumnQueryPlanUnsupported)
		}
	}

	view, closeView, err := c.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(ctx, columnManifestScanNoSidecars())
	if closeView != nil {
		defer closeView()
	}
	if err != nil {
		if strings.Contains(err.Error(), "requires active column manifest") {
			return nil, ColumnarRowFetchStats{}, fmt.Errorf("%w: %v", ErrColumnQueryPlanUnsupported, err)
		}
		return nil, ColumnarRowFetchStats{}, err
	}
	if !view.ColumnStoreEnabled {
		return nil, ColumnarRowFetchStats{}, fmt.Errorf("%w: typed storage not enabled", ErrColumnQueryPlanUnsupported)
	}
	if len(view.TypedColumnPartRefs) == 0 {
		return nil, ColumnarRowFetchStats{}, fmt.Errorf("%w: no typed_column_part assets in manifest", ErrColumnPartNotFound)
	}

	fields := columnStoreTypedColumnPartFields(view.FullConfig)
	fieldByName := make(map[string]TypedStorageField, len(fields)*2)
	for _, f := range fields {
		if f.Name != "" {
			fieldByName[f.Name] = f
		}
		if f.Path != "" {
			fieldByName[f.Path] = f
		}
	}
	resolvedNames := make([]string, len(columnNames))
	resolvedFields := make([]TypedStorageField, len(columnNames))
	dictModes := make(map[string]typedColumnAdapterDictionaryMode, len(columnNames))
	for i, name := range columnNames {
		f, ok := fieldByName[name]
		if !ok {
			return nil, ColumnarRowFetchStats{}, fmt.Errorf("%w: column %q not declared in typed storage", ErrColumnQueryPlanUnsupported, name)
		}
		if !ColumnarProjectedScanSupportsType(f.ValueType) {
			return nil, ColumnarRowFetchStats{}, fmt.Errorf("%w: column %q value_type %q unsupported for columnar projection", ErrColumnQueryPlanUnsupported, name, f.ValueType)
		}
		colName := f.Name
		if colName == "" {
			colName = f.Path
		}
		resolvedNames[i] = colName
		resolvedFields[i] = f
		if projectedColumnKindForValueType(f.ValueType) == ProjectedColumnString {
			dictModes[colName] = typedColumnAdapterDictionaryMode{ValuesByCode: true}
		}
	}

	typedRefByKey := make(map[columnarPartKey]columnManifestAssetRefForScan, len(view.TypedColumnPartRefs))
	for _, ref := range view.TypedColumnPartRefs {
		typedRefByKey[columnarPartKey{
			generation: ref.Ref.Generation,
			partID:     ref.Ref.PartID,
		}] = ref
	}

	readIntegrity := opts.ReadIntegrity
	if readIntegrity == "" {
		readIntegrity = ColumnAssetReadIntegrityCachedVerify
	}
	rc, err := newColumnPhysicalAssetReadCacheForView(view, readIntegrity)
	if err != nil {
		return nil, ColumnarRowFetchStats{}, err
	}
	rc.returnViews = true
	defer func() { _ = rc.close() }()

	adapterOpts := typedColumnAdapterOptions{
		Fields:          fields,
		SchemaVersion:   uint32(view.FullConfig.SchemaHash),
		DictionaryModes: dictModes,
	}

	out := make([]ColumnarPartRowBatch, len(requests))
	var stats ColumnarRowFetchStats
	var rawScratch []byte
	scanDst := make(map[string][]int64, len(resolvedNames))
	var scanColNames []string
	var retainedBytes int64
	chargeMem := func(delta int64) error {
		if delta <= 0 {
			return nil
		}
		retainedBytes += delta
		stats.BytesAllocated = retainedBytes
		if opts.MaxMemoryBytes > 0 && retainedBytes > opts.MaxMemoryBytes {
			return ErrColumnRowFetchMemoryLimitExceeded
		}
		return nil
	}

	for reqIdx, req := range requests {
		if err := ctx.Err(); err != nil {
			return nil, stats, err
		}
		if len(req.Rows) == 0 {
			out[reqIdx] = ColumnarPartRowBatch{
				Generation: req.Generation,
				PartID:     req.PartID,
				Rows:       0,
				Columns:    make([]ProjectedColumnSlice, len(resolvedNames)),
			}
			continue
		}

		typedRef, ok := typedRefByKey[columnarPartKey{
			generation: req.Generation,
			partID:     req.PartID,
		}]
		if !ok {
			return nil, stats, fmt.Errorf("%w: generation=%d part_id=%d", ErrColumnPartNotFound, req.Generation, req.PartID)
		}

		raw, err := rc.read(typedRef.Ref, rawScratch)
		if err != nil {
			return nil, stats, fmt.Errorf("collections: targeted row fetch read generation=%d part_id=%d: %w", req.Generation, req.PartID, err)
		}
		rawScratch = raw

		part, rowCount, _, err := typedColumnAdapterParseProjectedPartWithLocators(adapterOpts, raw, false)
		if err != nil {
			return nil, stats, fmt.Errorf("collections: targeted row fetch parse generation=%d part_id=%d: %w", req.Generation, req.PartID, err)
		}

		sortedRows, remap, err := normalizeRequestedPartRows(req.Rows, rowCount)
		if err != nil {
			return nil, stats, fmt.Errorf("collections: targeted row fetch generation=%d part_id=%d: %w", req.Generation, req.PartID, err)
		}

		cols, partGranules, err := decodeTypedColumnSelectedRows(part, resolvedNames, resolvedFields, sortedRows, scanDst, &scanColNames, chargeMem)
		if err != nil {
			if errors.Is(err, ErrColumnRowFetchMemoryLimitExceeded) {
				return nil, stats, err
			}
			return nil, stats, fmt.Errorf("collections: targeted row fetch decode generation=%d part_id=%d: %w", req.Generation, req.PartID, err)
		}
		if remap != nil {
			for ci := range cols {
				before := projectedColumnSliceApproxBytes(cols[ci])
				remapped := remapProjectedColumnSlice(cols[ci], remap)
				after := projectedColumnSliceApproxBytes(remapped)
				if after > before {
					if err := chargeMem(after - before); err != nil {
						return nil, stats, err
					}
				}
				cols[ci] = remapped
			}
		}

		out[reqIdx] = ColumnarPartRowBatch{
			Generation: req.Generation,
			PartID:     req.PartID,
			Rows:       len(req.Rows),
			Columns:    cols,
		}
		stats.PartsFetched++
		stats.RowsFetched += int64(len(req.Rows))
		stats.GranulesDecoded += int64(partGranules)
	}

	return out, stats, nil
}

// normalizeRequestedPartRows validates row indices against rowCount and returns
// strictly increasing unique row indices. If reqRows is already strictly
// increasing, remap is nil and sortedRows aliases reqRows. Otherwise remap[i]
// gives the index in sortedRows corresponding to reqRows[i].
func normalizeRequestedPartRows(reqRows []int, rowCount int) (sortedRows []int, remap []int, err error) {
	strictlyInc := true
	prev := -1
	for i, r := range reqRows {
		if r < 0 || r >= rowCount {
			return nil, nil, fmt.Errorf("row[%d]=%d outside part rows=%d", i, r, rowCount)
		}
		if r <= prev {
			strictlyInc = false
		}
		prev = r
	}
	if strictlyInc {
		return reqRows, nil, nil
	}

	type rowPos struct {
		row int
		pos int
	}
	pairs := make([]rowPos, len(reqRows))
	for i, r := range reqRows {
		pairs[i] = rowPos{row: r, pos: i}
	}
	sort.Slice(pairs, func(i, j int) bool {
		if pairs[i].row != pairs[j].row {
			return pairs[i].row < pairs[j].row
		}
		return pairs[i].pos < pairs[j].pos
	})
	sortedRows = make([]int, 0, len(reqRows))
	remap = make([]int, len(reqRows))
	for _, p := range pairs {
		if len(sortedRows) == 0 || sortedRows[len(sortedRows)-1] != p.row {
			sortedRows = append(sortedRows, p.row)
		}
		remap[p.pos] = len(sortedRows) - 1
	}
	return sortedRows, remap, nil
}

func decodeTypedColumnSelectedRows(
	part *typedColumnAdapterPart,
	names []string,
	fields []TypedStorageField,
	sortedRows []int,
	scanDst map[string][]int64,
	scanColNames *[]string,
	chargeMem func(int64) error,
) ([]ProjectedColumnSlice, int, error) {
	scanner := part.Part.NewScanner()
	nRows := len(sortedRows)

	batchNames := (*scanColNames)[:0]
	seenBatch := make(map[string]struct{}, len(names))
	addBatchName := func(colName string) {
		if _, ok := seenBatch[colName]; ok {
			return
		}
		seenBatch[colName] = struct{}{}
		batchNames = append(batchNames, colName)
	}
	for i, name := range names {
		field := fields[i]
		if field.Nullable {
			continue
		}
		col, ok := part.columnByName(name)
		if !ok {
			return nil, 0, fmt.Errorf("missing column %q", name)
		}
		switch field.ValueType {
		case ColumnStoreValueInt64, ColumnStoreValueBool:
			addBatchName(col.Definition.Name)
		case ColumnStoreValueDouble, ColumnStoreValueFloat32:
			if col.Definition.Type == typedcolumn.ColumnTypeInt64 {
				addBatchName(col.Definition.Name)
			}
		case ColumnStoreValueString:
			if field.Dictionary && col.Definition.Encoding == typedcolumn.EncodingLowCardinalityUint32 {
				addBatchName(col.Definition.Name)
			}
		}
	}
	*scanColNames = batchNames

	var scanned typedcolumn.ProjectedScanResult
	maxGranules := 0
	if len(batchNames) > 0 {
		var err error
		scanned, err = scanner.ScanProjectedRowsInto(scanDst, batchNames, sortedRows)
		if err != nil {
			return nil, 0, err
		}
		if scanned.Diagnostics.GranulesDecoded > maxGranules {
			maxGranules = scanned.Diagnostics.GranulesDecoded
		}
	}

	cols := make([]ProjectedColumnSlice, len(names))
	for i, name := range names {
		field := fields[i]
		col, ok := part.columnByName(name)
		if !ok {
			return nil, 0, fmt.Errorf("missing column %q", name)
		}
		dst := ProjectedColumnSlice{
			Name: name,
			Kind: projectedColumnKindForValueType(field.ValueType),
		}

		if !field.Nullable {
			switch field.ValueType {
			case ColumnStoreValueInt64:
				raw := scanned.Columns[col.Definition.Name]
				if err := chargeMem(int64(len(raw)) * 8); err != nil {
					return nil, 0, err
				}
				ints := make([]int64, len(raw))
				copy(ints, raw)
				dst.Int64s = ints
				cols[i] = dst
				continue

			case ColumnStoreValueDouble:
				if col.Definition.Type == typedcolumn.ColumnTypeInt64 {
					raw := scanned.Columns[col.Definition.Name]
					if err := chargeMem(int64(len(raw)) * 8); err != nil {
						return nil, 0, err
					}
					flts := make([]float64, len(raw))
					for r, v := range raw {
						flts[r] = math.Float64frombits(uint64(v))
					}
					dst.Float64s = flts
					cols[i] = dst
					continue
				}
				if col.Definition.Type == typedcolumn.ColumnTypeFloat64 && col.Definition.Encoding == typedcolumn.EncodingRawFloat64 {
					if err := chargeMem(int64(nRows) * 8); err != nil {
						return nil, 0, err
					}
					flts, granules, err := decodeSelectedFloat64Column(part.Part, col.Definition.Name, sortedRows)
					if err != nil {
						return nil, 0, err
					}
					if granules > maxGranules {
						maxGranules = granules
					}
					dst.Float64s = flts
					cols[i] = dst
					continue
				}

			case ColumnStoreValueFloat32:
				if col.Definition.Type == typedcolumn.ColumnTypeInt64 {
					raw := scanned.Columns[col.Definition.Name]
					if err := chargeMem(int64(len(raw)) * 8); err != nil {
						return nil, 0, err
					}
					flts := make([]float64, len(raw))
					for r, v := range raw {
						if v < 0 || v > int64(^uint32(0)) {
							return nil, 0, fmt.Errorf("float32 encoded bits %d outside uint32", v)
						}
						flts[r] = float64(math.Float32frombits(uint32(v)))
					}
					dst.Float64s = flts
					cols[i] = dst
					continue
				}
				if col.Definition.Type == typedcolumn.ColumnTypeFloat32 && col.Definition.Encoding == typedcolumn.EncodingRawFloat32 {
					if err := chargeMem(int64(nRows) * 8); err != nil {
						return nil, 0, err
					}
					flts, granules, err := decodeSelectedFloat32Column(part.Part, col.Definition.Name, sortedRows)
					if err != nil {
						return nil, 0, err
					}
					if granules > maxGranules {
						maxGranules = granules
					}
					dst.Float64s = flts
					cols[i] = dst
					continue
				}

			case ColumnStoreValueBool:
				raw := scanned.Columns[col.Definition.Name]
				if err := chargeMem(int64(len(raw))); err != nil {
					return nil, 0, err
				}
				bools := make([]bool, len(raw))
				for r, v := range raw {
					bools[r] = v != 0
				}
				dst.Bools = bools
				cols[i] = dst
				continue

			case ColumnStoreValueString:
				if field.Dictionary && col.Definition.Encoding == typedcolumn.EncodingLowCardinalityUint32 {
					if len(col.DictionaryValuesByCode) > 0 {
						rawCodes := scanned.Columns[col.Definition.Name]
						if err := chargeMem(int64(len(rawCodes)) * 16); err != nil {
							return nil, 0, err
						}
						strs := make([]string, len(rawCodes))
						var valid []bool
						for r, code := range rawCodes {
							if code >= 0 && int(code) < len(col.DictionaryValuesByCode) {
								s := col.DictionaryValuesByCode[code]
								if err := chargeMem(int64(len(s))); err != nil {
									return nil, 0, err
								}
								strs[r] = strings.Clone(s)
							} else {
								if valid == nil {
									if err := chargeMem(int64(len(rawCodes))); err != nil {
										return nil, 0, err
									}
									valid = make([]bool, len(rawCodes))
									for k := 0; k < r; k++ {
										valid[k] = true
									}
								}
							}
							if valid != nil && code >= 0 && int(code) < len(col.DictionaryValuesByCode) {
								valid[r] = true
							}
						}
						dst.Strings = strs
						dst.Valid = valid
						cols[i] = dst
						continue
					}
				}
				if col.Definition.Encoding == typedcolumn.EncodingRawBytesOffsets {
					bc, err := part.Part.BytesColumn(col.Definition.Name, nil, nil)
					if err != nil {
						return nil, 0, err
					}
					if err := chargeMem(int64(nRows) * 16); err != nil {
						return nil, 0, err
					}
					strs := make([]string, nRows)
					for r, rowIdx := range sortedRows {
						rowBytes, err := bc.Row(rowIdx)
						if err != nil {
							return nil, 0, err
						}
						if err := chargeMem(int64(len(rowBytes))); err != nil {
							return nil, 0, err
						}
						strs[r] = string(rowBytes)
					}
					dst.Strings = strs
					cols[i] = dst
					continue
				}

			case ColumnStoreValueBytes:
				bc, err := part.Part.BytesColumn(col.Definition.Name, nil, nil)
				if err != nil {
					return nil, 0, err
				}
				if err := chargeMem(int64(nRows) * 24); err != nil {
					return nil, 0, err
				}
				outBytes := make([][]byte, nRows)
				for r, rowIdx := range sortedRows {
					rowBytes, err := bc.Row(rowIdx)
					if err != nil {
						return nil, 0, err
					}
					if err := chargeMem(int64(len(rowBytes))); err != nil {
						return nil, 0, err
					}
					outBytes[r] = bytes.Clone(rowBytes)
				}
				dst.Bytes = outBytes
				cols[i] = dst
				continue
			}
		}

		if field.Nullable {
			partCol, pOK := part.Part.Columns[col.Definition.Name]
			if pOK && partCol.Definition.Encoding == typedcolumn.EncodingNullableInt64 {
				slice, granules, handled, err := decodeSelectedNullableInt64Column(col, partCol, field, sortedRows, chargeMem)
				if err != nil {
					return nil, 0, err
				}
				if handled {
					if granules > maxGranules {
						maxGranules = granules
					}
					cols[i] = slice
					continue
				}
			}
		}

		// Granule-targeted scalar path for narrow integer / primitive scalar columns.
		if !field.Nullable && typedColumnAdapterPrimitiveScalarColumnType(col.Definition.Type) {
			vals, diag, err := part.scanColumnValuesRows(col.Definition.Name, sortedRows)
			if err != nil {
				return nil, 0, err
			}
			if diag.GranulesDecoded > maxGranules {
				maxGranules = diag.GranulesDecoded
			}
			slice, err := declaredValuesToProjectedSlice(name, field, vals)
			if err != nil {
				return nil, 0, err
			}
			if err := chargeMem(projectedColumnSliceApproxBytes(slice)); err != nil {
				return nil, 0, err
			}
			cols[i] = slice
			continue
		}

		// Generic fallback for any remaining nullable or alternative encodings.
		allVals, err := part.scanColumnValues(col.Definition.Name)
		if err != nil {
			return nil, 0, err
		}
		selVals := make([]columnDeclaredValue, nRows)
		for r, rowIdx := range sortedRows {
			if rowIdx < 0 || rowIdx >= len(allVals) {
				return nil, 0, fmt.Errorf("column %q row %d out of range [0,%d)", name, rowIdx, len(allVals))
			}
			selVals[r] = allVals[rowIdx]
		}
		slice, err := declaredValuesToProjectedSlice(name, field, selVals)
		if err != nil {
			return nil, 0, err
		}
		if err := chargeMem(projectedColumnSliceApproxBytes(slice)); err != nil {
			return nil, 0, err
		}
		cols[i] = slice
	}

	return cols, maxGranules, nil
}

func decodeSelectedFloat64Column(part *typedcolumn.ColumnPart, colName string, sortedRows []int) ([]float64, int, error) {
	partCol, ok := part.Columns[colName]
	if !ok {
		return nil, 0, fmt.Errorf("collections: typed-column adapter missing column %q", colName)
	}
	out := make([]float64, len(sortedRows))
	var reader typedcolumn.GranuleReader
	var blockScratch []float64
	rowPos := 0
	granules := 0
	for blockIdx, block := range partCol.Blocks {
		first := block.Descriptor.FirstRow
		limit := first + block.Descriptor.RowCount
		start := rowPos
		for rowPos < len(sortedRows) && sortedRows[rowPos] < limit {
			if sortedRows[rowPos] < first {
				return nil, 0, fmt.Errorf("collections: row %d before block %d first row %d", sortedRows[rowPos], blockIdx, first)
			}
			rowPos++
		}
		if start == rowPos {
			continue
		}
		values, err := reader.DecodeFloat64Into(blockScratch[:0], block.Granule)
		if err != nil {
			return nil, 0, fmt.Errorf("collections: native float64 column %q block %d: %w", colName, blockIdx, err)
		}
		blockScratch = values
		if len(values) != block.Descriptor.RowCount {
			return nil, 0, fmt.Errorf("collections: native float64 column %q block %d decoded rows=%d want %d", colName, blockIdx, len(values), block.Descriptor.RowCount)
		}
		for k := start; k < rowPos; k++ {
			out[k] = values[sortedRows[k]-first]
		}
		granules += block.Descriptor.LastGranule - block.Descriptor.FirstGranule + 1
	}
	if rowPos != len(sortedRows) {
		return nil, 0, fmt.Errorf("collections: %d rows outside float64 column %q blocks", len(sortedRows)-rowPos, colName)
	}
	return out, granules, nil
}

func decodeSelectedFloat32Column(part *typedcolumn.ColumnPart, colName string, sortedRows []int) ([]float64, int, error) {
	partCol, ok := part.Columns[colName]
	if !ok {
		return nil, 0, fmt.Errorf("collections: typed-column adapter missing column %q", colName)
	}
	out := make([]float64, len(sortedRows))
	var reader typedcolumn.GranuleReader
	var blockScratch []float32
	rowPos := 0
	granules := 0
	for blockIdx, block := range partCol.Blocks {
		first := block.Descriptor.FirstRow
		limit := first + block.Descriptor.RowCount
		start := rowPos
		for rowPos < len(sortedRows) && sortedRows[rowPos] < limit {
			if sortedRows[rowPos] < first {
				return nil, 0, fmt.Errorf("collections: row %d before block %d first row %d", sortedRows[rowPos], blockIdx, first)
			}
			rowPos++
		}
		if start == rowPos {
			continue
		}
		values, err := reader.DecodeFloat32Into(blockScratch[:0], block.Granule)
		if err != nil {
			return nil, 0, fmt.Errorf("collections: native float32 column %q block %d: %w", colName, blockIdx, err)
		}
		blockScratch = values
		if len(values) != block.Descriptor.RowCount {
			return nil, 0, fmt.Errorf("collections: native float32 column %q block %d decoded rows=%d want %d", colName, blockIdx, len(values), block.Descriptor.RowCount)
		}
		for k := start; k < rowPos; k++ {
			out[k] = float64(values[sortedRows[k]-first])
		}
		granules += block.Descriptor.LastGranule - block.Descriptor.FirstGranule + 1
	}
	if rowPos != len(sortedRows) {
		return nil, 0, fmt.Errorf("collections: %d rows outside float32 column %q blocks", len(sortedRows)-rowPos, colName)
	}
	return out, granules, nil
}

func decodeSelectedNullableInt64Column(
	col typedColumnAdapterColumn,
	partCol typedcolumn.ColumnPartColumn,
	field TypedStorageField,
	sortedRows []int,
	chargeMem func(int64) error,
) (ProjectedColumnSlice, int, bool, error) {
	nRows := len(sortedRows)
	dst := ProjectedColumnSlice{
		Name: col.Definition.Name,
		Kind: projectedColumnKindForValueType(field.ValueType),
	}
	if field.Name != "" {
		dst.Name = field.Name
	} else if field.Path != "" {
		dst.Name = field.Path
	}

	var ints []int64
	var flts []float64
	var bools []bool
	var strs []string

	switch field.ValueType {
	case ColumnStoreValueInt64:
		if err := chargeMem(int64(nRows) * 8); err != nil {
			return ProjectedColumnSlice{}, 0, false, err
		}
		ints = make([]int64, nRows)
	case ColumnStoreValueDouble, ColumnStoreValueFloat32:
		if err := chargeMem(int64(nRows) * 8); err != nil {
			return ProjectedColumnSlice{}, 0, false, err
		}
		flts = make([]float64, nRows)
	case ColumnStoreValueBool:
		if err := chargeMem(int64(nRows)); err != nil {
			return ProjectedColumnSlice{}, 0, false, err
		}
		bools = make([]bool, nRows)
	case ColumnStoreValueString:
		if !field.Dictionary || len(col.DictionaryValuesByCode) == 0 {
			return ProjectedColumnSlice{}, 0, false, nil
		}
		if err := chargeMem(int64(nRows) * 16); err != nil {
			return ProjectedColumnSlice{}, 0, false, err
		}
		strs = make([]string, nRows)
	default:
		return ProjectedColumnSlice{}, 0, false, nil
	}

	valid := make([]bool, nRows)
	missing := make([]bool, nRows)
	allValid := true
	anyMissing := false
	isF32 := field.ValueType == ColumnStoreValueFloat32

	var nScratch typedColumnAdapterNullableScanScratch
	rowPos := 0
	granules := 0
	for blockIdx, block := range partCol.Blocks {
		first := block.Descriptor.FirstRow
		limit := first + block.Descriptor.RowCount
		start := rowPos
		for rowPos < nRows && sortedRows[rowPos] < limit {
			if sortedRows[rowPos] < first {
				return ProjectedColumnSlice{}, 0, false, fmt.Errorf("collections: row %d before nullable block %d first row %d", sortedRows[rowPos], blockIdx, first)
			}
			rowPos++
		}
		if start == rowPos {
			continue
		}
		dVals, dNulls, dDefs, err := nScratch.reader.DecodeNullableInt64Into(nScratch.values[:0], nScratch.nulls[:0], nScratch.defaults[:0], block.Granule)
		if err != nil {
			return ProjectedColumnSlice{}, 0, false, fmt.Errorf("collections: nullable column %q block %d: %w", col.Definition.Name, blockIdx, err)
		}
		nScratch.values, nScratch.nulls, nScratch.defaults = dVals, dNulls, dDefs
		if len(dVals) != block.Descriptor.RowCount {
			return ProjectedColumnSlice{}, 0, false, fmt.Errorf("collections: nullable column %q block %d decoded rows=%d want %d", col.Definition.Name, blockIdx, len(dVals), block.Descriptor.RowCount)
		}
		for k := start; k < rowPos; k++ {
			j := sortedRows[k] - first
			if dDefs[j] {
				allValid = false
				anyMissing = true
				missing[k] = true
				continue
			}
			if dNulls[j] {
				allValid = false
				continue
			}
			raw := dVals[j]
			switch field.ValueType {
			case ColumnStoreValueInt64:
				valid[k] = true
				ints[k] = raw
			case ColumnStoreValueDouble, ColumnStoreValueFloat32:
				valid[k] = true
				if isF32 {
					flts[k] = float64(math.Float32frombits(uint32(raw)))
				} else {
					flts[k] = math.Float64frombits(uint64(raw))
				}
			case ColumnStoreValueBool:
				valid[k] = true
				bools[k] = raw != 0
			case ColumnStoreValueString:
				if raw >= 0 && int(raw) < len(col.DictionaryValuesByCode) {
					s := col.DictionaryValuesByCode[raw]
					if err := chargeMem(int64(len(s))); err != nil {
						return ProjectedColumnSlice{}, 0, false, err
					}
					valid[k] = true
					strs[k] = strings.Clone(s)
				} else {
					allValid = false
				}
			}
		}
		granules += block.Descriptor.LastGranule - block.Descriptor.FirstGranule + 1
	}
	if rowPos != nRows {
		return ProjectedColumnSlice{}, 0, false, fmt.Errorf("collections: %d rows outside nullable column %q blocks", nRows-rowPos, col.Definition.Name)
	}

	dst.Int64s = ints
	dst.Float64s = flts
	dst.Bools = bools
	dst.Strings = strs
	if !allValid {
		if err := chargeMem(int64(nRows)); err != nil {
			return ProjectedColumnSlice{}, 0, false, err
		}
		dst.Valid = valid
	}
	if anyMissing {
		if err := chargeMem(int64(nRows)); err != nil {
			return ProjectedColumnSlice{}, 0, false, err
		}
		dst.Missing = missing
	}
	return dst, granules, true, nil
}

func projectedColumnSliceApproxBytes(s ProjectedColumnSlice) int64 {
	var total int64
	total += int64(len(s.Int64s)) * 8
	total += int64(len(s.Float64s)) * 8
	total += int64(len(s.Bools))
	total += int64(len(s.Valid))
	total += int64(len(s.Missing))
	if len(s.Strings) > 0 {
		total += int64(len(s.Strings)) * 16
		for _, v := range s.Strings {
			total += int64(len(v))
		}
	}
	if len(s.Bytes) > 0 {
		total += int64(len(s.Bytes)) * 24
		for _, v := range s.Bytes {
			total += int64(len(v))
		}
	}
	return total
}

func declaredValuesToProjectedSlice(name string, field TypedStorageField, vals []columnDeclaredValue) (ProjectedColumnSlice, error) {
	n := len(vals)
	dst := ProjectedColumnSlice{
		Name: name,
		Kind: projectedColumnKindForValueType(field.ValueType),
	}
	valid := make([]bool, n)
	missing := make([]bool, n)
	allValid := true
	anyMissing := false

	switch field.ValueType {
	case ColumnStoreValueInt64, ColumnStoreValueInt32, ColumnStoreValueInt16, ColumnStoreValueInt8,
		ColumnStoreValueUint64, ColumnStoreValueUint32, ColumnStoreValueUint16, ColumnStoreValueUint8:
		ints := make([]int64, n)
		for r, v := range vals {
			if !v.Present {
				allValid = false
				anyMissing = true
				missing[r] = true
				continue
			}
			if v.Null {
				allValid = false
				continue
			}
			valid[r] = true
			switch field.ValueType {
			case ColumnStoreValueInt64:
				ints[r] = v.Int64
			case ColumnStoreValueInt32:
				ints[r] = int64(v.Int32)
			case ColumnStoreValueInt16:
				ints[r] = int64(v.Int16)
			case ColumnStoreValueInt8:
				ints[r] = int64(v.Int8)
			case ColumnStoreValueUint64:
				if v.Uint64 > math.MaxInt64 {
					return ProjectedColumnSlice{}, fmt.Errorf("%w: uint64 value %d in column %q exceeds int64 range", ErrColumnQueryPlanUnsupported, v.Uint64, name)
				}
				ints[r] = int64(v.Uint64)
			case ColumnStoreValueUint32:
				ints[r] = int64(v.Uint32)
			case ColumnStoreValueUint16:
				ints[r] = int64(v.Uint16)
			case ColumnStoreValueUint8:
				ints[r] = int64(v.Uint8)
			}
		}
		dst.Kind = ProjectedColumnInt64
		dst.Int64s = ints

	case ColumnStoreValueDouble, ColumnStoreValueFloat32:
		flts := make([]float64, n)
		for r, v := range vals {
			if !v.Present {
				allValid = false
				anyMissing = true
				missing[r] = true
				continue
			}
			if v.Null {
				allValid = false
				continue
			}
			valid[r] = true
			if field.ValueType == ColumnStoreValueFloat32 {
				flts[r] = float64(v.Float32)
			} else {
				flts[r] = v.Double
			}
		}
		dst.Kind = ProjectedColumnFloat64
		dst.Float64s = flts

	case ColumnStoreValueBool:
		bools := make([]bool, n)
		for r, v := range vals {
			if !v.Present {
				allValid = false
				anyMissing = true
				missing[r] = true
				continue
			}
			if v.Null {
				allValid = false
				continue
			}
			valid[r] = true
			bools[r] = v.Bool
		}
		dst.Kind = ProjectedColumnBool
		dst.Bools = bools

	case ColumnStoreValueString:
		strs := make([]string, n)
		for r, v := range vals {
			if !v.Present {
				allValid = false
				anyMissing = true
				missing[r] = true
				continue
			}
			if v.Null {
				allValid = false
				continue
			}
			valid[r] = true
			strs[r] = strings.Clone(v.String)
		}
		dst.Kind = ProjectedColumnString
		dst.Strings = strs

	case ColumnStoreValueBytes:
		bs := make([][]byte, n)
		for r, v := range vals {
			if !v.Present {
				allValid = false
				anyMissing = true
				missing[r] = true
				continue
			}
			if v.Null {
				allValid = false
				continue
			}
			valid[r] = true
			bs[r] = bytes.Clone(v.Bytes)
		}
		dst.Kind = ProjectedColumnBytes
		dst.Bytes = bs

	default:
		return ProjectedColumnSlice{}, fmt.Errorf("%w: unsupported value_type %q for column %q", ErrColumnQueryPlanUnsupported, field.ValueType, name)
	}

	if !allValid {
		dst.Valid = valid
	}
	if anyMissing {
		dst.Missing = missing
	}
	return dst, nil
}

func remapProjectedColumnSlice(src ProjectedColumnSlice, remap []int) ProjectedColumnSlice {
	n := len(remap)
	out := ProjectedColumnSlice{
		Name: src.Name,
		Kind: src.Kind,
	}
	if src.Int64s != nil {
		out.Int64s = make([]int64, n)
		for i, idx := range remap {
			out.Int64s[i] = src.Int64s[idx]
		}
	}
	if src.Float64s != nil {
		out.Float64s = make([]float64, n)
		for i, idx := range remap {
			out.Float64s[i] = src.Float64s[idx]
		}
	}
	if src.Bools != nil {
		out.Bools = make([]bool, n)
		for i, idx := range remap {
			out.Bools[i] = src.Bools[idx]
		}
	}
	if src.Strings != nil {
		out.Strings = make([]string, n)
		for i, idx := range remap {
			out.Strings[i] = src.Strings[idx]
		}
	}
	if src.Bytes != nil {
		out.Bytes = make([][]byte, n)
		for i, idx := range remap {
			out.Bytes[i] = src.Bytes[idx]
		}
	}
	if src.Valid != nil {
		out.Valid = make([]bool, n)
		for i, idx := range remap {
			out.Valid[i] = src.Valid[idx]
		}
	}
	if src.Missing != nil {
		out.Missing = make([]bool, n)
		for i, idx := range remap {
			out.Missing[i] = src.Missing[idx]
		}
	}
	return out
}
