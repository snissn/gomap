package collections

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"slices"

	"github.com/snissn/gomap/TreeDB/internal/typedcolumn"
)

func typedColumnValuesByCodeDictionaryModes(fields []TypedStorageField) map[string]typedColumnAdapterDictionaryMode {
	modes := make(map[string]typedColumnAdapterDictionaryMode)
	for _, field := range fields {
		if field.ValueType != "string" {
			continue
		}
		name := field.Name
		if name == "" {
			name = field.Path
		}
		if name == "" {
			continue
		}
		modes[name] = typedColumnAdapterDictionaryMode{ValuesByCode: true}
	}
	if len(modes) == 0 {
		return nil
	}
	return modes
}

type typedColumnCompactKind uint8

const (
	typedColumnCompactKindNone typedColumnCompactKind = iota
	typedColumnCompactKindNullableScalar
	typedColumnCompactKindDenseScalar
	typedColumnCompactKindRawFloat32Vector
	typedColumnCompactKindFallback
)

type typedColumnCompactScalarType uint8

const (
	typedColumnCompactScalarUnknown typedColumnCompactScalarType = iota
	typedColumnCompactScalarBool
	typedColumnCompactScalarInt64
	typedColumnCompactScalarFloat32
	typedColumnCompactScalarDouble
	typedColumnCompactScalarString
)

func typedColumnCompactScalarTypeFor(valueType string) typedColumnCompactScalarType {
	switch valueType {
	case "bool":
		return typedColumnCompactScalarBool
	case "int64":
		return typedColumnCompactScalarInt64
	case "float32":
		return typedColumnCompactScalarFloat32
	case "double":
		return typedColumnCompactScalarDouble
	case "string":
		return typedColumnCompactScalarString
	default:
		return typedColumnCompactScalarUnknown
	}
}

type typedColumnCompactColumn struct {
	kind         typedColumnCompactKind
	scalarType   typedColumnCompactScalarType
	valueType    string
	template     columnDeclaredValue
	colName      string
	int64Vals    []int64
	nulls        []bool
	defaults     []bool
	dictByCode   []string
	revDict      map[int64]string
	rawFloat32   typedcolumn.ColumnPartColumn
	fallbackVals []columnDeclaredValue
}

// typedColumnCompactPart holds a reusable, pointer-free columnar decode of a
// typed-column part for bulk row materialization (such as insert-only merge).
// Scalar columns are kept in noscan []int64 / []bool arrays and decoded
// directly into destination row slabs without intermediate []columnDeclaredValue
// allocations or per-row map lookups.
type typedColumnCompactPart struct {
	rows              int
	primaryIDs        []int64
	rowByPrimaryID    []int
	hasRowByPrimaryID bool
	columns           []typedColumnCompactColumn
	nullableScratch   typedColumnAdapterNullableScanScratch
}

func (d *typedColumnCompactPart) resetRefs() {
	d.rows = 0
	d.primaryIDs = nil
	d.hasRowByPrimaryID = false
	for i := range d.columns {
		c := &d.columns[i]
		c.kind = typedColumnCompactKindNone
		c.dictByCode = nil
		c.revDict = nil
		c.rawFloat32 = typedcolumn.ColumnPartColumn{}
		c.fallbackVals = nil
	}
}

func (d *typedColumnCompactPart) decodeFromPart(part *typedColumnAdapterPart, borrowMapped bool) error {
	if part == nil || part.Part == nil {
		return errors.New("collections: nil typed-column adapter part")
	}
	ids, err := part.scanInt64ColumnValues(typedColumnAdapterPrimaryIDColumn)
	if err != nil {
		return err
	}
	rows := len(ids)
	d.rows = rows
	d.primaryIDs = ids

	identity := true
	for row, id := range ids {
		if id != int64(row) {
			identity = false
			break
		}
	}
	if identity {
		d.hasRowByPrimaryID = false
	} else {
		if cap(d.rowByPrimaryID) < rows {
			d.rowByPrimaryID = make([]int, rows)
		} else {
			d.rowByPrimaryID = d.rowByPrimaryID[:rows]
		}
		for i := range d.rowByPrimaryID {
			d.rowByPrimaryID[i] = -1
		}
		for partRow, primaryID := range ids {
			if primaryID < 0 || primaryID >= int64(rows) {
				return fmt.Errorf("collections: typed-column reconstruction primary_id=%d outside rows=%d", primaryID, rows)
			}
			idx := int(primaryID)
			if d.rowByPrimaryID[idx] >= 0 {
				return fmt.Errorf("collections: typed-column reconstruction duplicate primary_id=%d", primaryID)
			}
			d.rowByPrimaryID[idx] = partRow
		}
		for primaryID, partRow := range d.rowByPrimaryID {
			if partRow < 0 {
				return fmt.Errorf("collections: typed-column reconstruction missing primary_id=%d", primaryID)
			}
		}
		d.hasRowByPrimaryID = true
	}

	numCols := len(part.Columns)
	if cap(d.columns) < numCols {
		prev := d.columns
		d.columns = make([]typedColumnCompactColumn, numCols)
		copy(d.columns, prev)
	} else {
		d.columns = d.columns[:numCols]
	}

	for i, col := range part.Columns {
		c := &d.columns[i]
		c.colName = col.Definition.Name
		c.valueType = string(col.Field.ValueType)
		c.scalarType = typedColumnCompactScalarTypeFor(c.valueType)
		c.template = columnDeclaredValue{Type: col.Field.ValueType}
		c.dictByCode = nil
		c.revDict = nil
		c.rawFloat32 = typedcolumn.ColumnPartColumn{}
		c.fallbackVals = nil

		if col.Field.Nullable {
			partCol, ok := part.Part.Columns[col.Definition.Name]
			if !ok {
				return fmt.Errorf("collections: typed-column adapter missing column %q", col.Definition.Name)
			}
			if partCol.Definition.Encoding != typedcolumn.EncodingNullableInt64 {
				return fmt.Errorf("collections: typed-column adapter nullable column %q encoding=%s want %s", col.Definition.Name, partCol.Definition.Encoding, typedcolumn.EncodingNullableInt64)
			}
			if cap(c.int64Vals) < rows {
				c.int64Vals = make([]int64, rows)
			} else {
				c.int64Vals = c.int64Vals[:rows]
			}
			if cap(c.nulls) < rows {
				c.nulls = make([]bool, rows)
			} else {
				c.nulls = c.nulls[:rows]
			}
			if cap(c.defaults) < rows {
				c.defaults = make([]bool, rows)
			} else {
				c.defaults = c.defaults[:rows]
			}
			for blockIdx, block := range partCol.Blocks {
				decodedValues, decodedNulls, decodedDefaults, err := d.nullableScratch.reader.DecodeNullableInt64Into(
					d.nullableScratch.values[:0],
					d.nullableScratch.nulls[:0],
					d.nullableScratch.defaults[:0],
					block.Granule,
				)
				if err != nil {
					return fmt.Errorf("collections: typed-column adapter nullable column %q block %d: %w", col.Definition.Name, blockIdx, err)
				}
				d.nullableScratch.values = decodedValues
				d.nullableScratch.nulls = decodedNulls
				d.nullableScratch.defaults = decodedDefaults
				blockRows := block.Descriptor.RowCount
				if len(decodedValues) != blockRows || len(decodedNulls) != blockRows || len(decodedDefaults) != blockRows {
					return fmt.Errorf("collections: typed-column adapter nullable column %q block %d decoded rows mismatch", col.Definition.Name, blockIdx)
				}
				first := block.Descriptor.FirstRow
				if first < 0 || first+blockRows > rows {
					return fmt.Errorf("collections: typed-column adapter nullable column %q block %d rows %d..%d outside rows=%d", col.Definition.Name, blockIdx, first, first+blockRows, rows)
				}
				copy(c.int64Vals[first:first+blockRows], decodedValues)
				copy(c.nulls[first:first+blockRows], decodedNulls)
				copy(c.defaults[first:first+blockRows], decodedDefaults)
			}
			c.dictByCode = col.DictionaryValuesByCode
			c.revDict = col.ReverseDictionary
			c.kind = typedColumnCompactKindNullableScalar
			continue
		}

		if c.valueType == "float32_vector" && col.Definition.Encoding == typedcolumn.EncodingRawFloat32Vector && col.Definition.Compression == typedcolumn.CompressionNone {
			raw, ok := part.Part.Columns[col.Definition.Name]
			if !ok {
				return fmt.Errorf("collections: point reconstruction missing vector column %q", col.Definition.Name)
			}
			if err := validateTypedColumnPointFloat32(raw, part.Part.Descriptor.RowCount); err != nil {
				return err
			}
			if !borrowMapped {
				raw.Blocks = slices.Clone(raw.Blocks)
				for j := range raw.Blocks {
					raw.Blocks[j].Granule.Payload = bytes.Clone(raw.Blocks[j].Granule.Payload)
				}
			}
			c.rawFloat32 = raw
			c.kind = typedColumnCompactKindRawFloat32Vector
			continue
		}

		if isTypedColumnCompactDenseScalar(col) {
			scan, err := part.Part.NewScanner().ScanProjected([]string{col.Definition.Name})
			if err != nil {
				return err
			}
			encoded := scan.Columns[col.Definition.Name]
			if len(encoded) != rows {
				return fmt.Errorf("collections: typed-column adapter column %q rows=%d want %d", col.Definition.Name, len(encoded), rows)
			}
			c.int64Vals = encoded
			c.dictByCode = col.DictionaryValuesByCode
			c.revDict = col.ReverseDictionary
			c.kind = typedColumnCompactKindDenseScalar
			continue
		}

		vals, err := part.scanColumnValues(col.Definition.Name)
		if err != nil {
			return err
		}
		if len(vals) != rows {
			return fmt.Errorf("collections: typed-column adapter column %q rows=%d want %d", col.Definition.Name, len(vals), rows)
		}
		c.fallbackVals = vals
		c.kind = typedColumnCompactKindFallback
	}
	return nil
}

func isTypedColumnCompactDenseScalar(col typedColumnAdapterColumn) bool {
	if typedColumnAdapterPrimitiveScalarColumnType(col.Definition.Type) {
		return false
	}
	switch string(col.Field.ValueType) {
	case "bool", "int64", "string":
		return true
	case "float32":
		return col.Definition.Type != typedcolumn.ColumnTypeFloat32
	case "double":
		return col.Definition.Type != typedcolumn.ColumnTypeFloat64
	default:
		return false
	}
}

func (d *typedColumnCompactPart) resolveRow(rowIdx int) (int, error) {
	if rowIdx < 0 || rowIdx >= d.rows {
		return 0, fmt.Errorf("collections: typed-column reconstruction row_index=%d outside typed_column_part rows=%d", rowIdx, d.rows)
	}
	if d.hasRowByPrimaryID {
		partRow := d.rowByPrimaryID[rowIdx]
		if partRow < 0 {
			return 0, fmt.Errorf("collections: typed-column reconstruction missing locator for row_index=%d", rowIdx)
		}
		return partRow, nil
	}
	if d.primaryIDs[rowIdx] != int64(rowIdx) {
		return 0, fmt.Errorf("collections: typed-column reconstruction locator=%d want row_index=%d", d.primaryIDs[rowIdx], rowIdx)
	}
	return rowIdx, nil
}

func (d *typedColumnCompactPart) writeValueAt(colIdx, partRow int, dst *columnDeclaredValue) error {
	c := &d.columns[colIdx]
	switch c.kind {
	case typedColumnCompactKindNullableScalar:
		if c.nulls[partRow] {
			*dst = columnDeclaredValue{Type: c.template.Type, Present: true, Null: true}
			return nil
		}
		if c.defaults[partRow] {
			*dst = columnDeclaredValue{Type: c.template.Type, Present: false, Null: true}
			return nil
		}
		return writeTypedColumnCompactScalarValue(c, c.int64Vals[partRow], partRow, dst)
	case typedColumnCompactKindDenseScalar:
		return writeTypedColumnCompactScalarValue(c, c.int64Vals[partRow], partRow, dst)
	case typedColumnCompactKindRawFloat32Vector:
		vector, err := typedColumnPointFloat32Vector(c.rawFloat32, partRow)
		if err != nil {
			return err
		}
		*dst = columnDeclaredValue{Type: c.template.Type, Present: true, Float32Vector: vector}
		return nil
	case typedColumnCompactKindFallback:
		cloneColumnDeclaredValueInto(dst, c.fallbackVals[partRow])
		return nil
	default:
		*dst = columnDeclaredValue{}
		return nil
	}
}

func writeTypedColumnCompactScalarValue(c *typedColumnCompactColumn, raw int64, partRow int, dst *columnDeclaredValue) error {
	vt := c.template.Type
	switch c.scalarType {
	case typedColumnCompactScalarBool:
		if uint64(raw) > 1 {
			return fmt.Errorf("collections: typed-column adapter row %d column %q: bool encoded value %d outside 0/1", partRow, c.colName, raw)
		}
		*dst = columnDeclaredValue{Type: vt, Present: true, Bool: raw != 0}
	case typedColumnCompactScalarInt64:
		*dst = columnDeclaredValue{Type: vt, Present: true, Int64: raw}
	case typedColumnCompactScalarFloat32:
		if uint64(raw) > uint64(^uint32(0)) {
			return fmt.Errorf("collections: typed-column adapter row %d column %q: float32 encoded bits %d outside uint32", partRow, c.colName, raw)
		}
		*dst = columnDeclaredValue{Type: vt, Present: true, Float32: math.Float32frombits(uint32(raw))}
	case typedColumnCompactScalarDouble:
		*dst = columnDeclaredValue{Type: vt, Present: true, Double: math.Float64frombits(uint64(raw))}
	case typedColumnCompactScalarString:
		if len(c.dictByCode) > 0 {
			if uint64(raw) >= uint64(len(c.dictByCode)) {
				return fmt.Errorf("collections: typed-column adapter row %d column %q: missing dictionary value for code %d", partRow, c.colName, raw)
			}
			*dst = columnDeclaredValue{Type: vt, Present: true, String: c.dictByCode[raw]}
		} else {
			text, ok := c.revDict[raw]
			if !ok {
				return fmt.Errorf("collections: typed-column adapter row %d column %q: missing dictionary value for code %d", partRow, c.colName, raw)
			}
			*dst = columnDeclaredValue{Type: vt, Present: true, String: text}
		}
	default:
		return fmt.Errorf("collections: typed-column adapter row %d column %q: %w: %s", partRow, c.colName, errTypedColumnAdapterUnsupportedType, c.valueType)
	}
	return nil
}

// writeColumnRangeZeroed bulk-writes rowCount logical rows starting at startRow
// for column colIdx into a pre-zeroed row-major destination slab dst with stride
// dstStride and column offset dstColIdx. Because dst is guaranteed pre-zeroed
// (e.g. freshly acquired from acquireColumnDeclaredValueSlabLoose), only the
// non-zero fields of each columnDeclaredValue are written, and all column kind /
// scalar type / dictionary dispatch is hoisted out of the per-row loop.
func (d *typedColumnCompactPart) writeColumnRangeZeroed(colIdx, startRow, rowCount int, dst []columnDeclaredValue, dstColIdx, dstStride int) error {
	if rowCount == 0 {
		return nil
	}
	if rowCount < 0 || startRow < 0 || startRow+rowCount > d.rows {
		return fmt.Errorf("collections: typed-column reconstruction row range [%d,%d) outside typed_column_part rows=%d", startRow, startRow+rowCount, d.rows)
	}
	if colIdx < 0 || colIdx >= len(d.columns) {
		return fmt.Errorf("collections: typed-column reconstruction column=%d outside columns=%d", colIdx, len(d.columns))
	}
	if dstStride <= 0 || dstColIdx < 0 || dstColIdx >= dstStride {
		return fmt.Errorf("collections: typed-column reconstruction invalid destination layout col=%d stride=%d", dstColIdx, dstStride)
	}
	lastDstIdx := (rowCount-1)*dstStride + dstColIdx
	if lastDstIdx >= len(dst) {
		return fmt.Errorf("collections: typed-column reconstruction destination len=%d need > %d", len(dst), lastDstIdx)
	}

	c := &d.columns[colIdx]
	var rowMap []int
	if d.hasRowByPrimaryID {
		rowMap = d.rowByPrimaryID[startRow : startRow+rowCount]
	}

	switch c.kind {
	case typedColumnCompactKindDenseScalar:
		return writeTypedColumnCompactDenseScalarRangeZeroed(c, rowMap, startRow, rowCount, dst, dstColIdx, dstStride)
	case typedColumnCompactKindNullableScalar:
		return writeTypedColumnCompactNullableScalarRangeZeroed(c, rowMap, startRow, rowCount, dst, dstColIdx, dstStride)
	case typedColumnCompactKindRawFloat32Vector:
		vt := c.template.Type
		dstOff := dstColIdx
		if rowMap == nil {
			for i := 0; i < rowCount; i++ {
				vector, err := typedColumnPointFloat32Vector(c.rawFloat32, startRow+i)
				if err != nil {
					return err
				}
				cell := &dst[dstOff]
				cell.Type = vt
				cell.Present = true
				cell.Float32Vector = vector
				dstOff += dstStride
			}
		} else {
			for _, partRow := range rowMap {
				vector, err := typedColumnPointFloat32Vector(c.rawFloat32, partRow)
				if err != nil {
					return err
				}
				cell := &dst[dstOff]
				cell.Type = vt
				cell.Present = true
				cell.Float32Vector = vector
				dstOff += dstStride
			}
		}
		return nil
	case typedColumnCompactKindFallback:
		fallback := c.fallbackVals
		dstOff := dstColIdx
		if rowMap == nil {
			for i := 0; i < rowCount; i++ {
				cloneColumnDeclaredValueInto(&dst[dstOff], fallback[startRow+i])
				dstOff += dstStride
			}
		} else {
			for _, partRow := range rowMap {
				cloneColumnDeclaredValueInto(&dst[dstOff], fallback[partRow])
				dstOff += dstStride
			}
		}
		return nil
	default:
		// dst is already zeroed.
		return nil
	}
}

func writeTypedColumnCompactDenseScalarRangeZeroed(c *typedColumnCompactColumn, rowMap []int, startRow, rowCount int, dst []columnDeclaredValue, dstColIdx, dstStride int) error {
	vt := c.template.Type
	dstOff := dstColIdx
	if rowMap == nil {
		vals := c.int64Vals[startRow : startRow+rowCount]
		switch c.scalarType {
		case typedColumnCompactScalarInt64:
			for _, raw := range vals {
				cell := &dst[dstOff]
				cell.Type = vt
				cell.Present = true
				cell.Int64 = raw
				dstOff += dstStride
			}
			return nil
		case typedColumnCompactScalarString:
			if len(c.dictByCode) > 0 {
				dict := c.dictByCode
				dictLen := uint64(len(dict))
				for i, raw := range vals {
					if uint64(raw) >= dictLen {
						return fmt.Errorf("collections: typed-column adapter row %d column %q: missing dictionary value for code %d", startRow+i, c.colName, raw)
					}
					cell := &dst[dstOff]
					cell.Type = vt
					cell.Present = true
					cell.String = dict[raw]
					dstOff += dstStride
				}
				return nil
			}
			revDict := c.revDict
			for i, raw := range vals {
				text, ok := revDict[raw]
				if !ok {
					return fmt.Errorf("collections: typed-column adapter row %d column %q: missing dictionary value for code %d", startRow+i, c.colName, raw)
				}
				cell := &dst[dstOff]
				cell.Type = vt
				cell.Present = true
				cell.String = text
				dstOff += dstStride
			}
			return nil
		case typedColumnCompactScalarBool:
			for i, raw := range vals {
				if uint64(raw) > 1 {
					return fmt.Errorf("collections: typed-column adapter row %d column %q: bool encoded value %d outside 0/1", startRow+i, c.colName, raw)
				}
				cell := &dst[dstOff]
				cell.Type = vt
				cell.Present = true
				cell.Bool = raw != 0
				dstOff += dstStride
			}
			return nil
		case typedColumnCompactScalarDouble:
			for _, raw := range vals {
				cell := &dst[dstOff]
				cell.Type = vt
				cell.Present = true
				cell.Double = math.Float64frombits(uint64(raw))
				dstOff += dstStride
			}
			return nil
		case typedColumnCompactScalarFloat32:
			const maxU32 = uint64(^uint32(0))
			for i, raw := range vals {
				if uint64(raw) > maxU32 {
					return fmt.Errorf("collections: typed-column adapter row %d column %q: float32 encoded bits %d outside uint32", startRow+i, c.colName, raw)
				}
				cell := &dst[dstOff]
				cell.Type = vt
				cell.Present = true
				cell.Float32 = math.Float32frombits(uint32(raw))
				dstOff += dstStride
			}
			return nil
		default:
			return fmt.Errorf("collections: typed-column adapter row %d column %q: %w: %s", startRow, c.colName, errTypedColumnAdapterUnsupportedType, c.valueType)
		}
	}

	vals := c.int64Vals
	switch c.scalarType {
	case typedColumnCompactScalarInt64:
		for _, partRow := range rowMap {
			cell := &dst[dstOff]
			cell.Type = vt
			cell.Present = true
			cell.Int64 = vals[partRow]
			dstOff += dstStride
		}
		return nil
	case typedColumnCompactScalarString:
		if len(c.dictByCode) > 0 {
			dict := c.dictByCode
			dictLen := uint64(len(dict))
			for _, partRow := range rowMap {
				raw := vals[partRow]
				if uint64(raw) >= dictLen {
					return fmt.Errorf("collections: typed-column adapter row %d column %q: missing dictionary value for code %d", partRow, c.colName, raw)
				}
				cell := &dst[dstOff]
				cell.Type = vt
				cell.Present = true
				cell.String = dict[raw]
				dstOff += dstStride
			}
			return nil
		}
		revDict := c.revDict
		for _, partRow := range rowMap {
			raw := vals[partRow]
			text, ok := revDict[raw]
			if !ok {
				return fmt.Errorf("collections: typed-column adapter row %d column %q: missing dictionary value for code %d", partRow, c.colName, raw)
			}
			cell := &dst[dstOff]
			cell.Type = vt
			cell.Present = true
			cell.String = text
			dstOff += dstStride
		}
		return nil
	case typedColumnCompactScalarBool:
		for _, partRow := range rowMap {
			raw := vals[partRow]
			if uint64(raw) > 1 {
				return fmt.Errorf("collections: typed-column adapter row %d column %q: bool encoded value %d outside 0/1", partRow, c.colName, raw)
			}
			cell := &dst[dstOff]
			cell.Type = vt
			cell.Present = true
			cell.Bool = raw != 0
			dstOff += dstStride
		}
		return nil
	case typedColumnCompactScalarDouble:
		for _, partRow := range rowMap {
			cell := &dst[dstOff]
			cell.Type = vt
			cell.Present = true
			cell.Double = math.Float64frombits(uint64(vals[partRow]))
			dstOff += dstStride
		}
		return nil
	case typedColumnCompactScalarFloat32:
		const maxU32 = uint64(^uint32(0))
		for _, partRow := range rowMap {
			raw := vals[partRow]
			if uint64(raw) > maxU32 {
				return fmt.Errorf("collections: typed-column adapter row %d column %q: float32 encoded bits %d outside uint32", partRow, c.colName, raw)
			}
			cell := &dst[dstOff]
			cell.Type = vt
			cell.Present = true
			cell.Float32 = math.Float32frombits(uint32(raw))
			dstOff += dstStride
		}
		return nil
	default:
		return fmt.Errorf("collections: typed-column adapter row %d column %q: %w: %s", rowMap[0], c.colName, errTypedColumnAdapterUnsupportedType, c.valueType)
	}
}

func writeTypedColumnCompactNullableScalarRangeZeroed(c *typedColumnCompactColumn, rowMap []int, startRow, rowCount int, dst []columnDeclaredValue, dstColIdx, dstStride int) error {
	vt := c.template.Type
	dstOff := dstColIdx
	if rowMap == nil {
		vals := c.int64Vals[startRow : startRow+rowCount]
		nulls := c.nulls[startRow : startRow+rowCount]
		defaults := c.defaults[startRow : startRow+rowCount]
		switch c.scalarType {
		case typedColumnCompactScalarInt64:
			for i, raw := range vals {
				cell := &dst[dstOff]
				cell.Type = vt
				if nulls[i] {
					cell.Present = true
					cell.Null = true
				} else if defaults[i] {
					cell.Null = true
				} else {
					cell.Present = true
					cell.Int64 = raw
				}
				dstOff += dstStride
			}
			return nil
		case typedColumnCompactScalarString:
			if len(c.dictByCode) > 0 {
				dict := c.dictByCode
				dictLen := uint64(len(dict))
				for i, raw := range vals {
					cell := &dst[dstOff]
					cell.Type = vt
					if nulls[i] {
						cell.Present = true
						cell.Null = true
					} else if defaults[i] {
						cell.Null = true
					} else {
						if uint64(raw) >= dictLen {
							return fmt.Errorf("collections: typed-column adapter row %d column %q: missing dictionary value for code %d", startRow+i, c.colName, raw)
						}
						cell.Present = true
						cell.String = dict[raw]
					}
					dstOff += dstStride
				}
				return nil
			}
			revDict := c.revDict
			for i, raw := range vals {
				cell := &dst[dstOff]
				cell.Type = vt
				if nulls[i] {
					cell.Present = true
					cell.Null = true
				} else if defaults[i] {
					cell.Null = true
				} else {
					text, ok := revDict[raw]
					if !ok {
						return fmt.Errorf("collections: typed-column adapter row %d column %q: missing dictionary value for code %d", startRow+i, c.colName, raw)
					}
					cell.Present = true
					cell.String = text
				}
				dstOff += dstStride
			}
			return nil
		case typedColumnCompactScalarBool:
			for i, raw := range vals {
				cell := &dst[dstOff]
				cell.Type = vt
				if nulls[i] {
					cell.Present = true
					cell.Null = true
				} else if defaults[i] {
					cell.Null = true
				} else {
					if uint64(raw) > 1 {
						return fmt.Errorf("collections: typed-column adapter row %d column %q: bool encoded value %d outside 0/1", startRow+i, c.colName, raw)
					}
					cell.Present = true
					cell.Bool = raw != 0
				}
				dstOff += dstStride
			}
			return nil
		case typedColumnCompactScalarDouble:
			for i, raw := range vals {
				cell := &dst[dstOff]
				cell.Type = vt
				if nulls[i] {
					cell.Present = true
					cell.Null = true
				} else if defaults[i] {
					cell.Null = true
				} else {
					cell.Present = true
					cell.Double = math.Float64frombits(uint64(raw))
				}
				dstOff += dstStride
			}
			return nil
		case typedColumnCompactScalarFloat32:
			const maxU32 = uint64(^uint32(0))
			for i, raw := range vals {
				cell := &dst[dstOff]
				cell.Type = vt
				if nulls[i] {
					cell.Present = true
					cell.Null = true
				} else if defaults[i] {
					cell.Null = true
				} else {
					if uint64(raw) > maxU32 {
						return fmt.Errorf("collections: typed-column adapter row %d column %q: float32 encoded bits %d outside uint32", startRow+i, c.colName, raw)
					}
					cell.Present = true
					cell.Float32 = math.Float32frombits(uint32(raw))
				}
				dstOff += dstStride
			}
			return nil
		default:
			for i := range vals {
				cell := &dst[dstOff]
				cell.Type = vt
				if nulls[i] {
					cell.Present = true
					cell.Null = true
				} else if defaults[i] {
					cell.Null = true
				} else {
					return fmt.Errorf("collections: typed-column adapter row %d column %q: %w: %s", startRow+i, c.colName, errTypedColumnAdapterUnsupportedType, c.valueType)
				}
				dstOff += dstStride
			}
			return nil
		}
	}

	vals := c.int64Vals
	nulls := c.nulls
	defaults := c.defaults
	switch c.scalarType {
	case typedColumnCompactScalarInt64:
		for _, partRow := range rowMap {
			cell := &dst[dstOff]
			cell.Type = vt
			if nulls[partRow] {
				cell.Present = true
				cell.Null = true
			} else if defaults[partRow] {
				cell.Null = true
			} else {
				cell.Present = true
				cell.Int64 = vals[partRow]
			}
			dstOff += dstStride
		}
		return nil
	case typedColumnCompactScalarString:
		if len(c.dictByCode) > 0 {
			dict := c.dictByCode
			dictLen := uint64(len(dict))
			for _, partRow := range rowMap {
				cell := &dst[dstOff]
				cell.Type = vt
				if nulls[partRow] {
					cell.Present = true
					cell.Null = true
				} else if defaults[partRow] {
					cell.Null = true
				} else {
					raw := vals[partRow]
					if uint64(raw) >= dictLen {
						return fmt.Errorf("collections: typed-column adapter row %d column %q: missing dictionary value for code %d", partRow, c.colName, raw)
					}
					cell.Present = true
					cell.String = dict[raw]
				}
				dstOff += dstStride
			}
			return nil
		}
		revDict := c.revDict
		for _, partRow := range rowMap {
			cell := &dst[dstOff]
			cell.Type = vt
			if nulls[partRow] {
				cell.Present = true
				cell.Null = true
			} else if defaults[partRow] {
				cell.Null = true
			} else {
				raw := vals[partRow]
				text, ok := revDict[raw]
				if !ok {
					return fmt.Errorf("collections: typed-column adapter row %d column %q: missing dictionary value for code %d", partRow, c.colName, raw)
				}
				cell.Present = true
				cell.String = text
			}
			dstOff += dstStride
		}
		return nil
	case typedColumnCompactScalarBool:
		for _, partRow := range rowMap {
			cell := &dst[dstOff]
			cell.Type = vt
			if nulls[partRow] {
				cell.Present = true
				cell.Null = true
			} else if defaults[partRow] {
				cell.Null = true
			} else {
				raw := vals[partRow]
				if uint64(raw) > 1 {
					return fmt.Errorf("collections: typed-column adapter row %d column %q: bool encoded value %d outside 0/1", partRow, c.colName, raw)
				}
				cell.Present = true
				cell.Bool = raw != 0
			}
			dstOff += dstStride
		}
		return nil
	case typedColumnCompactScalarDouble:
		for _, partRow := range rowMap {
			cell := &dst[dstOff]
			cell.Type = vt
			if nulls[partRow] {
				cell.Present = true
				cell.Null = true
			} else if defaults[partRow] {
				cell.Null = true
			} else {
				cell.Present = true
				cell.Double = math.Float64frombits(uint64(vals[partRow]))
			}
			dstOff += dstStride
		}
		return nil
	case typedColumnCompactScalarFloat32:
		const maxU32 = uint64(^uint32(0))
		for _, partRow := range rowMap {
			cell := &dst[dstOff]
			cell.Type = vt
			if nulls[partRow] {
				cell.Present = true
				cell.Null = true
			} else if defaults[partRow] {
				cell.Null = true
			} else {
				raw := vals[partRow]
				if uint64(raw) > maxU32 {
					return fmt.Errorf("collections: typed-column adapter row %d column %q: float32 encoded bits %d outside uint32", partRow, c.colName, raw)
				}
				cell.Present = true
				cell.Float32 = math.Float32frombits(uint32(raw))
			}
			dstOff += dstStride
		}
		return nil
	default:
		for _, partRow := range rowMap {
			cell := &dst[dstOff]
			cell.Type = vt
			if nulls[partRow] {
				cell.Present = true
				cell.Null = true
			} else if defaults[partRow] {
				cell.Null = true
			} else {
				return fmt.Errorf("collections: typed-column adapter row %d column %q: %w: %s", partRow, c.colName, errTypedColumnAdapterUnsupportedType, c.valueType)
			}
			dstOff += dstStride
		}
		return nil
	}
}

func cloneColumnDeclaredValueInto(dst *columnDeclaredValue, src columnDeclaredValue) {
	*dst = src
	if src.Float32Vector != nil {
		dst.Float32Vector = append([]float32(nil), src.Float32Vector...)
	}
	if src.DenseNumericVector != nil {
		dst.DenseNumericVector = append([]byte(nil), src.DenseNumericVector...)
	}
	if src.Uint32List != nil {
		dst.Uint32List = append([]uint32(nil), src.Uint32List...)
	}
	if src.AdjacencyList != nil {
		dst.AdjacencyList = append([]uint32(nil), src.AdjacencyList...)
	}
	if src.Bytes != nil {
		dst.Bytes = append([]byte(nil), src.Bytes...)
	}
	if src.StringBytes != nil {
		dst.String = string(src.StringBytes)
		dst.StringBytes = nil
	}
}
