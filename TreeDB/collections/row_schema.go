package collections

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
)

// RowColumnType declares the strict column type of a RowSchema column.
type RowColumnType string

const (
	RowColInt64         RowColumnType = "int64"
	RowColUint64        RowColumnType = "uint64"
	RowColFloat64       RowColumnType = "float64"
	RowColBool          RowColumnType = "bool"
	RowColString        RowColumnType = "string"
	RowColBytes         RowColumnType = "bytes"
	RowColJSON          RowColumnType = "json"
	RowColFloat32Vector RowColumnType = "float32_vector"
)

// RowColumnDef defines one column in a strict RowSchema.
type RowColumnDef struct {
	Name             string        `json:"name"`
	Type             RowColumnType `json:"type"`
	Nullable         bool          `json:"nullable,omitempty"`
	PrimaryKey       bool          `json:"primary_key,omitempty"`
	AutoIncrement    bool          `json:"auto_increment,omitempty"`
	ArrayElementType string        `json:"array_element_type,omitempty"`
	GeneratedExpr    string        `json:"generated_expr,omitempty"`
}

// RowCheckConstraint declares a durable SQL CHECK (<expr>) constraint on a RowSchema.
type RowCheckConstraint struct {
	Name string `json:"name,omitempty"`
	Expr string `json:"expr"`
}

// RowForeignKeyConstraint declares a durable SQL FOREIGN KEY constraint on a RowSchema.
type RowForeignKeyConstraint struct {
	Name              string   `json:"name,omitempty"`
	Columns           []string `json:"columns"`
	RefTable          string   `json:"ref_table"`
	RefColumns        []string `json:"ref_columns"`
	OnDelete          string   `json:"on_delete,omitempty"`
	OnUpdate          string   `json:"on_update,omitempty"`
	Deferrable        bool     `json:"deferrable,omitempty"`
	InitiallyDeferred bool     `json:"initially_deferred,omitempty"`
}

// RowSchema defines an immutable, strict column schema for EngineRow and
// EngineHybrid collections backed by native binary TD1D storage.
type RowSchema struct {
	Columns []RowColumnDef `json:"columns"`
	// OrderedPrimaryKeyIDs records that every row's primary _id bytes are
	// canonically encoded from the declared PrimaryKey column via
	// EncodeRowPrimaryKeyID. When true, InsertRowBatch and PatchRow enforce
	// this invariant fail-closed so SQL/query planners may safely push
	// PRIMARY KEY equality, range, and ORDER BY predicates directly to _id.
	OrderedPrimaryKeyIDs bool                      `json:"ordered_primary_key_ids,omitempty"`
	TypedColumnOrderBy   []string                  `json:"typed_column_order_by,omitempty"`
	CheckConstraints     []RowCheckConstraint      `json:"check_constraints,omitempty"`
	ForeignKeys          []RowForeignKeyConstraint `json:"foreign_keys,omitempty"`
}

const rowPKLowerHexDigits = "0123456789abcdef"

func encodeOrderedUint64HexInto(buf *[16]byte, u uint64) {
	for i := 15; i >= 0; i-- {
		buf[i] = rowPKLowerHexDigits[u&0xf]
		u >>= 4
	}
}

func encodeOrderedUint64Hex(u uint64) []byte {
	var buf [16]byte
	encodeOrderedUint64HexInto(&buf, u)
	return buf[:]
}

func orderedFloat64Bits(f float64) uint64 {
	if f == 0 {
		f = 0 // canonicalize -0.0 to +0.0 so SQL-equal zeroes map to one ID
	}
	bits := math.Float64bits(f)
	if bits&(uint64(1)<<63) != 0 {
		return ^bits
	}
	return bits ^ (uint64(1) << 63)
}

func appendEncodedRowPrimaryKeyID(dst []byte, col RowColumnDef, v RowValue) ([]byte, error) {
	label := "ID column"
	if col.PrimaryKey {
		label = "PRIMARY KEY column"
	}
	if v.IsNull {
		return dst, fmt.Errorf("collections: %s %q cannot be NULL", label, col.Name)
	}
	switch col.Type {
	case RowColInt64:
		var buf [16]byte
		encodeOrderedUint64HexInto(&buf, uint64(v.Int64)^(uint64(1)<<63))
		return append(dst, buf[:]...), nil
	case RowColUint64:
		var buf [16]byte
		encodeOrderedUint64HexInto(&buf, v.Uint64)
		return append(dst, buf[:]...), nil
	case RowColString:
		if len(v.String) == 0 {
			return dst, fmt.Errorf("collections: %s %q cannot be empty", label, col.Name)
		}
		return append(dst, v.String...), nil
	case RowColBytes:
		if len(v.Bytes) == 0 {
			return dst, fmt.Errorf("collections: %s %q cannot be empty", label, col.Name)
		}
		return append(dst, v.Bytes...), nil
	case RowColFloat64:
		if math.IsNaN(v.Float64) || math.IsInf(v.Float64, 0) {
			return dst, fmt.Errorf("collections: %s %q cannot be NaN or Inf", label, col.Name)
		}
		var buf [16]byte
		encodeOrderedUint64HexInto(&buf, orderedFloat64Bits(v.Float64))
		return append(dst, buf[:]...), nil
	case RowColBool:
		if v.Bool {
			return append(dst, "true"...), nil
		}
		return append(dst, "false"...), nil
	default:
		return dst, fmt.Errorf("collections: %s %q of type %s cannot be converted to row ID", label, col.Name, col.Type)
	}
}

func equalEncodedRowPrimaryKeyID(id []byte, col RowColumnDef, v RowValue) (bool, error) {
	label := "ID column"
	if col.PrimaryKey {
		label = "PRIMARY KEY column"
	}
	if v.IsNull {
		return false, fmt.Errorf("collections: %s %q cannot be NULL", label, col.Name)
	}
	switch col.Type {
	case RowColInt64:
		var buf [16]byte
		encodeOrderedUint64HexInto(&buf, uint64(v.Int64)^(uint64(1)<<63))
		return bytes.Equal(id, buf[:]), nil
	case RowColUint64:
		var buf [16]byte
		encodeOrderedUint64HexInto(&buf, v.Uint64)
		return bytes.Equal(id, buf[:]), nil
	case RowColString:
		if len(v.String) == 0 {
			return false, fmt.Errorf("collections: %s %q cannot be empty", label, col.Name)
		}
		return len(id) == len(v.String) && string(id) == v.String, nil
	case RowColBytes:
		if len(v.Bytes) == 0 {
			return false, fmt.Errorf("collections: %s %q cannot be empty", label, col.Name)
		}
		return bytes.Equal(id, v.Bytes), nil
	case RowColFloat64:
		if math.IsNaN(v.Float64) || math.IsInf(v.Float64, 0) {
			return false, fmt.Errorf("collections: %s %q cannot be NaN or Inf", label, col.Name)
		}
		var buf [16]byte
		encodeOrderedUint64HexInto(&buf, orderedFloat64Bits(v.Float64))
		return bytes.Equal(id, buf[:]), nil
	case RowColBool:
		if v.Bool {
			return string(id) == "true", nil
		}
		return string(id) == "false", nil
	default:
		return false, fmt.Errorf("collections: %s %q of type %s cannot be converted to row ID", label, col.Name, col.Type)
	}
}

// EncodeRowPrimaryKeyID encodes a non-null RowSchema primary key (or declared
// _id) value into canonical, UTF-8-safe, byte-order-preserving _id bytes.
//
// Numeric types (int64, uint64, float64) use fixed-width 16-byte lowercase
// ASCII hex with order-preserving bit transforms so primary B+Tree byte order
// matches exact SQL numeric order without a redundant secondary index.
func EncodeRowPrimaryKeyID(col RowColumnDef, v RowValue) ([]byte, error) {
	label := "ID column"
	if col.PrimaryKey {
		label = "PRIMARY KEY column"
	}
	if v.IsNull {
		return nil, fmt.Errorf("collections: %s %q cannot be NULL", label, col.Name)
	}
	switch col.Type {
	case RowColInt64:
		return encodeOrderedUint64Hex(uint64(v.Int64) ^ (uint64(1) << 63)), nil
	case RowColUint64:
		return encodeOrderedUint64Hex(v.Uint64), nil
	case RowColString:
		if len(v.String) == 0 {
			return nil, fmt.Errorf("collections: %s %q cannot be empty", label, col.Name)
		}
		return []byte(v.String), nil
	case RowColBytes:
		if len(v.Bytes) == 0 {
			return nil, fmt.Errorf("collections: %s %q cannot be empty", label, col.Name)
		}
		return append([]byte(nil), v.Bytes...), nil
	case RowColFloat64:
		if math.IsNaN(v.Float64) || math.IsInf(v.Float64, 0) {
			return nil, fmt.Errorf("collections: %s %q cannot be NaN or Inf", label, col.Name)
		}
		f := v.Float64
		if f == 0 {
			f = 0 // canonicalize -0.0 to +0.0 so SQL-equal zeroes map to one ID
		}
		bits := math.Float64bits(f)
		if bits&(uint64(1)<<63) != 0 {
			bits = ^bits
		} else {
			bits ^= uint64(1) << 63
		}
		return encodeOrderedUint64Hex(bits), nil
	case RowColBool:
		if v.Bool {
			return []byte("true"), nil
		}
		return []byte("false"), nil
	default:
		return nil, fmt.Errorf("collections: %s %q of type %s cannot be converted to row ID", label, col.Name, col.Type)
	}
}

// RowValue is a value-typed, zero-boxing typed cell value for RowSchema APIs.
// For RowColJSON columns, Bytes holds raw UTF-8 JSON bytes (or String when
// Bytes is nil and String is non-empty).
type RowValue struct {
	IsNull        bool
	Int64         int64
	Uint64        uint64
	Float64       float64
	Bool          bool
	String        string
	Bytes         []byte
	Float32Vector []float32
}

// RowNull returns a NULL RowValue.
func RowNull() RowValue { return RowValue{IsNull: true} }

// RowInt64 returns an int64 RowValue.
func RowInt64(v int64) RowValue { return RowValue{Int64: v} }

// RowUint64 returns a uint64 RowValue.
func RowUint64(v uint64) RowValue { return RowValue{Uint64: v} }

// RowFloat64 returns a float64 RowValue.
func RowFloat64(v float64) RowValue { return RowValue{Float64: v} }

// RowBool returns a bool RowValue.
func RowBool(v bool) RowValue { return RowValue{Bool: v} }

// RowString returns a string RowValue.
func RowString(v string) RowValue { return RowValue{String: v} }

// RowBytes returns a raw binary []byte RowValue.
func RowBytes(v []byte) RowValue { return RowValue{Bytes: v} }

// RowJSON returns a raw JSON []byte RowValue.
func RowJSON(v []byte) RowValue { return RowValue{Bytes: v} }

// RowFloat32Vector returns a float32 vector RowValue.
func RowFloat32Vector(v []float32) RowValue { return RowValue{Float32Vector: v} }

// RowFieldPatch describes one typed column update for Collection.PatchRow.
type RowFieldPatch struct {
	Column string
	Value  RowValue
}

// InsertBatchStats reports summary metrics for a typed InsertRowBatch call.
type InsertBatchStats struct {
	Rows int
	// StoredBytes is the total encoded TD1D bytes written on warm template-reuse
	// batches, or the total encoded TD1I/TD1H input-envelope bytes on initial
	// cold template-learning batches.
	StoredBytes    int64
	TemplateReused bool
}

// ValidateRowSchema validates schema fail-closed.
func ValidateRowSchema(schema *RowSchema) error {
	if schema == nil {
		return nil
	}
	if len(schema.Columns) == 0 {
		return errors.New("collections: row_schema requires at least one column")
	}
	seen := make(map[string]struct{}, len(schema.Columns))
	pkCount := 0
	pkIdx := -1
	for i, col := range schema.Columns {
		if col.Name == "" {
			return fmt.Errorf("collections: row_schema column[%d] name cannot be empty", i)
		}
		if strings.IndexByte(col.Name, '.') >= 0 {
			return fmt.Errorf("collections: row_schema column %q cannot contain '.'", col.Name)
		}
		if strings.IndexByte(col.Name, 0) >= 0 {
			return fmt.Errorf("collections: row_schema column %q cannot contain NUL byte", col.Name)
		}
		if err := validateTemplateV1FieldName(col.Name); err != nil {
			return fmt.Errorf("collections: row_schema column %q: %w", col.Name, err)
		}
		if _, dup := seen[col.Name]; dup {
			return fmt.Errorf("collections: row_schema duplicate column name %q", col.Name)
		}
		seen[col.Name] = struct{}{}
		switch col.Type {
		case RowColInt64, RowColUint64, RowColFloat64, RowColBool, RowColString, RowColBytes, RowColJSON, RowColFloat32Vector:
		default:
			return fmt.Errorf("collections: row_schema column %q has unsupported type %q", col.Name, col.Type)
		}
		if col.ArrayElementType != "" && col.Type != RowColJSON {
			return fmt.Errorf("collections: row_schema array column %q requires json storage type (got %q)", col.Name, col.Type)
		}
		if col.PrimaryKey {
			pkCount++
			pkIdx = i
			if pkCount > 1 {
				return fmt.Errorf("collections: row_schema allows at most one primary_key column (second: %q)", col.Name)
			}
			if col.Nullable {
				return fmt.Errorf("collections: row_schema primary_key column %q cannot be nullable", col.Name)
			}
		}
		if col.AutoIncrement {
			if col.Type != RowColInt64 && col.Type != RowColUint64 {
				return fmt.Errorf("collections: row_schema auto_increment column %q requires integer type (got %q)", col.Name, col.Type)
			}
			if col.Nullable {
				return fmt.Errorf("collections: row_schema auto_increment column %q cannot be nullable", col.Name)
			}
		}
		if col.GeneratedExpr != "" {
			if strings.TrimSpace(col.GeneratedExpr) == "" {
				return fmt.Errorf("collections: row_schema generated column %q expression cannot be empty", col.Name)
			}
			if col.AutoIncrement {
				return fmt.Errorf("collections: row_schema column %q cannot be both auto_increment and generated", col.Name)
			}
		}
	}
	if schema.OrderedPrimaryKeyIDs {
		if pkIdx < 0 {
			return errors.New("collections: row_schema ordered_primary_key_ids requires a primary_key column")
		}
		pkCol := schema.Columns[pkIdx]
		if pkCol.Name == "_id" {
			return errors.New("collections: row_schema ordered_primary_key_ids cannot be set when primary_key column is \"_id\"")
		}
		switch pkCol.Type {
		case RowColInt64, RowColUint64, RowColFloat64, RowColBool, RowColString, RowColBytes:
		default:
			return fmt.Errorf("collections: row_schema ordered_primary_key_ids unsupported on primary_key column %q of type %s", pkCol.Name, pkCol.Type)
		}
	}
	if len(schema.TypedColumnOrderBy) > 0 {
		if err := validateOrderByColumnsForRowSchema(schema, seen); err != nil {
			return err
		}
	}
	if len(schema.CheckConstraints) > 0 || len(schema.ForeignKeys) > 0 {
		seenConstraints := make(map[string]struct{}, len(schema.CheckConstraints)+len(schema.ForeignKeys))
		for i, cc := range schema.CheckConstraints {
			if strings.TrimSpace(cc.Expr) == "" {
				return fmt.Errorf("collections: row_schema check_constraints[%d] expr cannot be empty", i)
			}
			if cc.Name != "" {
				if _, dup := seenConstraints[cc.Name]; dup {
					return fmt.Errorf("collections: row_schema duplicate constraint name %q", cc.Name)
				}
				seenConstraints[cc.Name] = struct{}{}
			}
		}
		for i, fk := range schema.ForeignKeys {
			if fk.Name != "" {
				if _, dup := seenConstraints[fk.Name]; dup {
					return fmt.Errorf("collections: row_schema duplicate constraint name %q", fk.Name)
				}
				seenConstraints[fk.Name] = struct{}{}
			}
			if len(fk.Columns) == 0 {
				return fmt.Errorf("collections: row_schema foreign_keys[%d] requires at least one column", i)
			}
			if strings.TrimSpace(fk.RefTable) == "" {
				return fmt.Errorf("collections: row_schema foreign_keys[%d] ref_table cannot be empty", i)
			}
			if len(fk.RefColumns) != len(fk.Columns) {
				return fmt.Errorf("collections: row_schema foreign_keys[%d] ref_columns length %d does not match columns length %d", i, len(fk.RefColumns), len(fk.Columns))
			}
			seenFKCols := make(map[string]struct{}, len(fk.Columns))
			for _, colName := range fk.Columns {
				if _, ok := seen[colName]; !ok {
					return fmt.Errorf("collections: row_schema foreign_keys[%d] references unknown column %q", i, colName)
				}
				if _, dup := seenFKCols[colName]; dup {
					return fmt.Errorf("collections: row_schema foreign_keys[%d] duplicate column %q", i, colName)
				}
				seenFKCols[colName] = struct{}{}
			}
			for _, refCol := range fk.RefColumns {
				if strings.TrimSpace(refCol) == "" {
					return fmt.Errorf("collections: row_schema foreign_keys[%d] ref_columns cannot contain empty name", i)
				}
			}
			if !isValidRowFKAction(fk.OnDelete) {
				return fmt.Errorf("collections: row_schema foreign_keys[%d] unsupported on_delete action %q", i, fk.OnDelete)
			}
			if !isValidRowFKAction(fk.OnUpdate) {
				return fmt.Errorf("collections: row_schema foreign_keys[%d] unsupported on_update action %q", i, fk.OnUpdate)
			}
			if fk.InitiallyDeferred && !fk.Deferrable {
				return fmt.Errorf("collections: row_schema foreign_keys[%d] initially_deferred requires deferrable", i)
			}
		}
	}
	return nil
}

func isValidRowFKAction(action string) bool {
	switch action {
	case "", "NO ACTION", "RESTRICT", "CASCADE", "SET NULL":
		return true
	default:
		return false
	}
}

func copyRowSchema(s *RowSchema) *RowSchema {
	if s == nil {
		return nil
	}
	out := &RowSchema{
		Columns:              slices.Clone(s.Columns),
		OrderedPrimaryKeyIDs: s.OrderedPrimaryKeyIDs,
	}
	if len(s.TypedColumnOrderBy) > 0 {
		out.TypedColumnOrderBy = slices.Clone(s.TypedColumnOrderBy)
	}
	if len(s.CheckConstraints) > 0 {
		out.CheckConstraints = slices.Clone(s.CheckConstraints)
	}
	if len(s.ForeignKeys) > 0 {
		out.ForeignKeys = make([]RowForeignKeyConstraint, len(s.ForeignKeys))
		for i, fk := range s.ForeignKeys {
			fk.Columns = slices.Clone(fk.Columns)
			fk.RefColumns = slices.Clone(fk.RefColumns)
			out.ForeignKeys[i] = fk
		}
	}
	return out
}

func rowSchemaEqual(a, b *RowSchema) bool {
	if a == nil || b == nil {
		return a == b
	}
	if a.OrderedPrimaryKeyIDs != b.OrderedPrimaryKeyIDs {
		return false
	}
	if !slices.Equal(a.TypedColumnOrderBy, b.TypedColumnOrderBy) {
		return false
	}
	if len(a.Columns) != len(b.Columns) {
		return false
	}
	for i := range a.Columns {
		if a.Columns[i] != b.Columns[i] {
			return false
		}
	}
	if len(a.CheckConstraints) != len(b.CheckConstraints) {
		return false
	}
	for i := range a.CheckConstraints {
		if a.CheckConstraints[i] != b.CheckConstraints[i] {
			return false
		}
	}
	if len(a.ForeignKeys) != len(b.ForeignKeys) {
		return false
	}
	for i := range a.ForeignKeys {
		af, bf := a.ForeignKeys[i], b.ForeignKeys[i]
		if af.Name != bf.Name ||
			af.RefTable != bf.RefTable ||
			af.OnDelete != bf.OnDelete ||
			af.OnUpdate != bf.OnUpdate ||
			af.Deferrable != bf.Deferrable ||
			af.InitiallyDeferred != bf.InitiallyDeferred ||
			!slices.Equal(af.Columns, bf.Columns) ||
			!slices.Equal(af.RefColumns, bf.RefColumns) {
			return false
		}
	}
	return true
}

type compiledRowSchema struct {
	schema         RowSchema
	sortedFields   []string
	sortedToCol    []int
	colToSorted    []int
	colByName      map[string]int
	pkColIdx       int
	hasJSONColumn  bool
	templateRecord templateV1Record
	templateHash   [32]byte
}

func compileRowSchema(schema *RowSchema) (*compiledRowSchema, error) {
	if schema == nil {
		return nil, errors.New("collections: collection has no row_schema configured")
	}
	if err := ValidateRowSchema(schema); err != nil {
		return nil, err
	}
	n := len(schema.Columns)
	cols := slices.Clone(schema.Columns)
	colByName := make(map[string]int, n)
	sortedIdx := make([]int, n)
	hasJSON := false
	pkColIdx := -1
	for i, col := range cols {
		colByName[col.Name] = i
		sortedIdx[i] = i
		if col.Type == RowColJSON {
			hasJSON = true
		}
		if col.PrimaryKey {
			pkColIdx = i
		}
	}
	sort.Slice(sortedIdx, func(i, j int) bool {
		return cols[sortedIdx[i]].Name < cols[sortedIdx[j]].Name
	})
	sortedFields := make([]string, n)
	colToSorted := make([]int, n)
	for slotIdx, colIdx := range sortedIdx {
		sortedFields[slotIdx] = cols[colIdx].Name
		colToSorted[colIdx] = slotIdx
	}
	rec, err := buildTemplateV1Record(sortedFields)
	if err != nil {
		return nil, err
	}
	return &compiledRowSchema{
		schema:         *copyRowSchema(&RowSchema{Columns: cols, OrderedPrimaryKeyIDs: schema.OrderedPrimaryKeyIDs, TypedColumnOrderBy: schema.TypedColumnOrderBy, CheckConstraints: schema.CheckConstraints, ForeignKeys: schema.ForeignKeys}),
		sortedFields:   sortedFields,
		sortedToCol:    sortedIdx,
		colToSorted:    colToSorted,
		colByName:      colByName,
		pkColIdx:       pkColIdx,
		hasJSONColumn:  hasJSON,
		templateRecord: rec,
		templateHash:   rec.hash,
	}, nil
}

func (c *Collection) storeRowTemplateID(id uint64) {
	if c == nil || id == 0 {
		return
	}
	c.rowTemplateID.Store(id)
	if rtc := c.rowTemplateCache; rtc != nil {
		rtc.rowTemplateID.Store(id)
	}
}

func (c *Collection) storeCompiledRowSchema(compiled *compiledRowSchema) {
	if c == nil || compiled == nil {
		return
	}
	c.rowSchemaCompiled.Store(compiled)
	if rtc := c.rowTemplateCache; rtc != nil {
		rtc.rowSchemaCompiled.Store(compiled)
	}
}

func (c *Collection) compiledRowSchema() (*compiledRowSchema, error) {
	if c == nil {
		return nil, errCollectionNil
	}
	if compiled := c.rowSchemaCompiled.Load(); compiled != nil {
		return compiled, nil
	}
	meta := c.currentMeta()
	if meta.Options.RowSchema == nil {
		return nil, errors.New("collections: collection does not declare a row_schema")
	}
	compiled, err := compileRowSchema(meta.Options.RowSchema)
	if err != nil {
		return nil, err
	}
	c.storeCompiledRowSchema(compiled)
	return compiled, nil
}

func validateRowColumnValue(col RowColumnDef, v RowValue) error {
	if v.IsNull {
		if !col.Nullable {
			return fmt.Errorf("collections: row_schema column %q is NOT NULL", col.Name)
		}
		return nil
	}
	switch col.Type {
	case RowColInt64:
		if v.Uint64 != 0 || v.Float64 != 0 || v.Bool || v.String != "" || v.Bytes != nil || v.Float32Vector != nil {
			return fmt.Errorf("collections: row_schema column %q expects int64 value", col.Name)
		}
		return nil
	case RowColUint64:
		if v.Int64 != 0 || v.Float64 != 0 || v.Bool || v.String != "" || v.Bytes != nil || v.Float32Vector != nil {
			return fmt.Errorf("collections: row_schema column %q expects uint64 value", col.Name)
		}
		return nil
	case RowColFloat64:
		if v.Int64 != 0 || v.Uint64 != 0 || v.Bool || v.String != "" || v.Bytes != nil || v.Float32Vector != nil {
			return fmt.Errorf("collections: row_schema column %q expects float64 value", col.Name)
		}
		if math.IsNaN(v.Float64) || math.IsInf(v.Float64, 0) {
			return fmt.Errorf("collections: row_schema column %q float64 must be finite", col.Name)
		}
		return nil
	case RowColBool:
		if v.Int64 != 0 || v.Uint64 != 0 || v.Float64 != 0 || v.String != "" || v.Bytes != nil || v.Float32Vector != nil {
			return fmt.Errorf("collections: row_schema column %q expects bool value", col.Name)
		}
		return nil
	case RowColString:
		if v.Int64 != 0 || v.Uint64 != 0 || v.Float64 != 0 || v.Bool || v.Bytes != nil || v.Float32Vector != nil {
			return fmt.Errorf("collections: row_schema column %q expects string value", col.Name)
		}
		return nil
	case RowColBytes:
		if v.Int64 != 0 || v.Uint64 != 0 || v.Float64 != 0 || v.Bool || v.String != "" || v.Float32Vector != nil {
			return fmt.Errorf("collections: row_schema column %q expects bytes value", col.Name)
		}
		return nil
	case RowColJSON:
		if v.Int64 != 0 || v.Uint64 != 0 || v.Float64 != 0 || v.Bool || v.Float32Vector != nil {
			return fmt.Errorf("collections: row_schema column %q expects json value", col.Name)
		}
		raw := rowValueJSONBytes(v)
		trimmed := bytes.TrimSpace(raw)
		if len(trimmed) == 0 || !json.Valid(trimmed) {
			return fmt.Errorf("collections: row_schema column %q has invalid JSON payload", col.Name)
		}
		if bytes.Equal(trimmed, []byte("null")) && !col.Nullable {
			return fmt.Errorf("collections: row_schema column %q is NOT NULL", col.Name)
		}
		return nil
	case RowColFloat32Vector:
		if v.Int64 != 0 || v.Uint64 != 0 || v.Float64 != 0 || v.Bool || v.String != "" || v.Bytes != nil {
			return fmt.Errorf("collections: row_schema column %q expects float32_vector value", col.Name)
		}
		if len(v.Float32Vector) == 0 {
			return fmt.Errorf("collections: row_schema column %q float32_vector cannot be empty", col.Name)
		}
		for i, elem := range v.Float32Vector {
			f := float64(elem)
			if math.IsNaN(f) || math.IsInf(f, 0) {
				return fmt.Errorf("collections: row_schema column %q float32_vector[%d] must be finite", col.Name, i)
			}
		}
		return nil
	default:
		return fmt.Errorf("collections: row_schema unsupported column type %q", col.Type)
	}
}

func rowValueJSONBytes(v RowValue) []byte {
	if len(v.Bytes) > 0 {
		return v.Bytes
	}
	if len(v.String) > 0 {
		return []byte(v.String)
	}
	return v.Bytes
}

func appendEncodedRowColumnValue(dst []byte, col RowColumnDef, v RowValue, state *templateV1BuildState) ([]byte, error) {
	if v.IsNull {
		return append(dst, templateV1KindNull), nil
	}
	switch col.Type {
	case RowColInt64:
		var buf [9]byte
		buf[0] = templateV1KindInt64
		binary.LittleEndian.PutUint64(buf[1:], uint64(v.Int64))
		return append(dst, buf[:]...), nil
	case RowColUint64:
		var buf [9]byte
		buf[0] = templateV1KindUint64
		binary.LittleEndian.PutUint64(buf[1:], v.Uint64)
		return append(dst, buf[:]...), nil
	case RowColFloat64:
		var buf [9]byte
		buf[0] = templateV1KindFloat64
		binary.BigEndian.PutUint64(buf[1:], math.Float64bits(v.Float64))
		return append(dst, buf[:]...), nil
	case RowColBool:
		if v.Bool {
			return append(dst, templateV1KindTrue), nil
		}
		return append(dst, templateV1KindFalse), nil
	case RowColString:
		dst = append(dst, templateV1KindString)
		dst = appendTemplateV1Uvarint(dst, uint64(len(v.String)))
		return append(dst, v.String...), nil
	case RowColBytes:
		dst = append(dst, templateV1KindBytes)
		dst = appendTemplateV1Uvarint(dst, uint64(len(v.Bytes)))
		return append(dst, v.Bytes...), nil
	case RowColFloat32Vector:
		dst = append(dst, templateV1KindArray)
		dst = appendTemplateV1Uvarint(dst, uint64(len(v.Float32Vector)))
		var buf [9]byte
		buf[0] = templateV1KindFloat64
		for _, elem := range v.Float32Vector {
			binary.BigEndian.PutUint64(buf[1:], math.Float64bits(float64(elem)))
			dst = append(dst, buf[:]...)
		}
		return dst, nil
	case RowColJSON:
		raw := rowValueJSONBytes(v)
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.UseNumber()
		var parsed any
		if err := dec.Decode(&parsed); err != nil {
			return nil, fmt.Errorf("collections: row_schema json column %q decode: %w", col.Name, err)
		}
		return state.appendValue(dst, parsed)
	default:
		return nil, fmt.Errorf("collections: row_schema unsupported column type %q", col.Type)
	}
}

func estimateRowEncodedSize(compiled *compiledRowSchema, row []RowValue) int {
	n := 32 + len(compiled.schema.Columns)*4
	for i, col := range compiled.schema.Columns {
		v := row[i]
		if v.IsNull {
			n++
			continue
		}
		switch col.Type {
		case RowColInt64, RowColUint64, RowColFloat64:
			n += 9
		case RowColBool:
			n++
		case RowColString:
			n += 5 + len(v.String)
		case RowColBytes:
			n += 5 + len(v.Bytes)
		case RowColFloat32Vector:
			n += 5 + len(v.Float32Vector)*9
		case RowColJSON:
			n += 16 + len(v.Bytes) + len(v.String)
		}
	}
	return n
}

var rowGetBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, 8192)
		return &b
	},
}

// InsertRowBatch validates every row against the collection's RowSchema
// fail-closed, encodes rows directly to native slotted TD1D binary format
// (using native 8-byte LE int64/uint64 and raw binary bytes with zero JSON
// parsing and zero base64 encoding), and publishes atomically through the
// collection's standard insert/index/sidecar/Command-WAL path.
func (c *Collection) InsertRowBatch(ids [][]byte, rows [][]RowValue) (InsertBatchStats, error) {
	if c.RLSEnabled() {
		return InsertBatchStats{}, ErrRLSMissingPrincipal
	}
	return c.insertRowBatchUnchecked(ids, rows)
}

// InsertRowBatchContext inserts typed RowSchema rows while enforcing Row-Level
// Security. When RLS is enabled, an AllowBypass principal is required.
func (c *Collection) InsertRowBatchContext(ctx context.Context, ids [][]byte, rows [][]RowValue) (InsertBatchStats, error) {
	if c == nil {
		return InsertBatchStats{}, errCollectionNil
	}
	if !c.RLSEnabled() {
		return c.insertRowBatchUnchecked(ids, rows)
	}
	if err := ctx.Err(); err != nil {
		return InsertBatchStats{}, err
	}
	_, _, bypass, err := c.ResolveRLSPrincipal(ctx)
	if err != nil {
		return InsertBatchStats{}, err
	}
	if !bypass {
		return InsertBatchStats{}, fmt.Errorf("%w: InsertRowBatchContext on RLS-enabled collection requires AllowBypass principal", ErrRLSDenied)
	}
	return c.insertRowBatchUnchecked(ids, rows)
}

func validateRowBatchAndEstimateSize(compiled *compiledRowSchema, ids [][]byte, rows [][]RowValue) (int, error) {
	numCols := len(compiled.schema.Columns)
	totalEst := 0
	for rowIdx, row := range rows {
		if len(ids[rowIdx]) == 0 {
			return 0, fmt.Errorf("collections: InsertRowBatch row[%d] has empty id", rowIdx)
		}
		if len(row) != numCols {
			return 0, fmt.Errorf("collections: InsertRowBatch row[%d] has %d columns, want %d", rowIdx, len(row), numCols)
		}
		for colIdx, col := range compiled.schema.Columns {
			if err := validateRowColumnValue(col, row[colIdx]); err != nil {
				return 0, fmt.Errorf("row[%d]: %w", rowIdx, err)
			}
		}
		if compiled.schema.OrderedPrimaryKeyIDs && compiled.pkColIdx >= 0 {
			pkCol := compiled.schema.Columns[compiled.pkColIdx]
			match, err := equalEncodedRowPrimaryKeyID(ids[rowIdx], pkCol, row[compiled.pkColIdx])
			if err != nil {
				return 0, fmt.Errorf("row[%d]: %w", rowIdx, err)
			}
			if !match {
				expectedID, _ := EncodeRowPrimaryKeyID(pkCol, row[compiled.pkColIdx])
				return 0, fmt.Errorf("collections: InsertRowBatch row[%d] id %q conflicts with ordered_primary_key_ids encoding %q for column %q", rowIdx, string(ids[rowIdx]), string(expectedID), pkCol.Name)
			}
		}
		totalEst += estimateRowEncodedSize(compiled, row)
	}
	return totalEst, nil
}

func encodeSlottedTD1DRows(compiled *compiledRowSchema, tid uint64, rows [][]RowValue, order []int, totalEst int) ([][]byte, int64, error) {
	numCols := len(compiled.schema.Columns)
	docs := make([][]byte, len(rows))
	arena := make([]byte, 0, totalEst)

	var hdrBuf [16]byte
	hdr := append(hdrBuf[:0], templateV1StoredMagic...)
	hdr = append(hdr, td1sSlottedRootSentinel)
	hdr = appendTemplateV1Uvarint(hdr, tid)

	var stackOffsets [32]int
	var offsets []int
	if numCols-1 <= len(stackOffsets) {
		offsets = stackOffsets[:numCols-1]
	} else {
		offsets = make([]int, numCols-1)
	}
	valBuf := make([]byte, 0, totalEst/len(rows)+64)

	var storedBytes int64
	var err error
	for dstIdx := range rows {
		srcIdx := dstIdx
		if order != nil {
			srcIdx = order[dstIdx]
		}
		row := rows[srcIdx]
		valBuf = valBuf[:0]
		for slotIdx := 0; slotIdx < numCols; slotIdx++ {
			if slotIdx > 0 {
				offsets[slotIdx-1] = len(valBuf)
			}
			colIdx := compiled.sortedToCol[slotIdx]
			valBuf, err = appendEncodedRowColumnValue(valBuf, compiled.schema.Columns[colIdx], row[colIdx], nil)
			if err != nil {
				return nil, 0, err
			}
		}
		docStart := len(arena)
		arena = append(arena, hdr...)
		arena = td1sAppendSlottedPayload(arena, numCols, offsets, valBuf)
		docs[dstIdx] = arena[docStart:len(arena):len(arena)]
		storedBytes += int64(len(docs[dstIdx]))
	}
	return docs, storedBytes, nil
}

type ingestPrebuiltRowSchemaBatch struct {
	meta        CollectionMeta
	compiled    *compiledRowSchema
	templateID  uint64
	ids         [][]byte
	docs        [][]byte
	storedBytes int64
}

const (
	rowSchemaPrebuiltMinChunkSize = 4 << 10
	rowSchemaPrebuiltChunkSize    = 512 << 10
)

// rowSchemaDirectEncoder streams validated RowSchema rows directly into
// chunked, never-reallocating slotted TD1D buffers without materializing a
// per-batch [][]RowValue array.
type rowSchemaDirectEncoder struct {
	meta         CollectionMeta
	compiled     *compiledRowSchema
	templateID   uint64
	hdrBuf       [16]byte
	hdrLen       int
	initChunkCap int
	maxChunkCap  int
	offsets      []int
	valBuf       []byte
	docBuf       []byte
	curChunk     []byte
	ids          [][]byte
	docs         [][]byte
	storedBytes  int64
	presorted    bool
}

func (e *rowSchemaDirectEncoder) init(meta CollectionMeta, compiled *compiledRowSchema, tid uint64, batchSize int, targetBatchBytes int64) {
	if e.compiled == compiled && e.templateID == tid && e.hdrLen > 0 {
		return
	}
	e.meta = preparedInsertSchemaMeta(meta)
	e.compiled = compiled
	e.templateID = tid
	hdr := append(e.hdrBuf[:0], templateV1StoredMagic...)
	hdr = append(hdr, td1sSlottedRootSentinel)
	hdr = appendTemplateV1Uvarint(hdr, tid)
	e.hdrLen = len(hdr)

	maxChunk := rowSchemaPrebuiltChunkSize
	if targetBatchBytes > 0 && targetBatchBytes < int64(maxChunk) {
		maxChunk = int(targetBatchBytes)
	}
	initChunk := maxChunk
	if batchSize > 0 {
		const estRowBytes = 128
		if batchSize < maxChunk/estRowBytes {
			initChunk = batchSize * estRowBytes
		}
	}
	if maxChunk < rowSchemaPrebuiltMinChunkSize {
		maxChunk = rowSchemaPrebuiltMinChunkSize
	}
	if initChunk < 1 {
		initChunk = rowSchemaPrebuiltMinChunkSize
	}
	if initChunk > maxChunk {
		initChunk = maxChunk
	}
	e.initChunkCap = initChunk
	e.maxChunkCap = maxChunk

	numCols := len(compiled.schema.Columns)
	if numCols > 1 {
		if cap(e.offsets) < numCols-1 {
			e.offsets = make([]int, numCols-1)
		} else {
			e.offsets = e.offsets[:numCols-1]
		}
	} else {
		e.offsets = e.offsets[:0]
	}
	if len(e.ids) == 0 {
		e.presorted = true
	}
}

func (e *rowSchemaDirectEncoder) len() int {
	return len(e.ids)
}

func (e *rowSchemaDirectEncoder) appendRow(id []byte, row []RowValue) (int64, error) {
	compiled := e.compiled
	numCols := len(compiled.schema.Columns)
	rowIdx := len(e.ids)
	if len(id) == 0 {
		return 0, fmt.Errorf("collections: InsertRowBatch row[%d] has empty id", rowIdx)
	}
	if len(row) != numCols {
		return 0, fmt.Errorf("collections: InsertRowBatch row[%d] has %d columns, want %d", rowIdx, len(row), numCols)
	}
	for colIdx, col := range compiled.schema.Columns {
		if err := validateRowColumnValue(col, row[colIdx]); err != nil {
			return 0, fmt.Errorf("row[%d]: %w", rowIdx, err)
		}
	}
	if compiled.schema.OrderedPrimaryKeyIDs && compiled.pkColIdx >= 0 {
		pkCol := compiled.schema.Columns[compiled.pkColIdx]
		match, err := equalEncodedRowPrimaryKeyID(id, pkCol, row[compiled.pkColIdx])
		if err != nil {
			return 0, fmt.Errorf("row[%d]: %w", rowIdx, err)
		}
		if !match {
			expectedID, _ := EncodeRowPrimaryKeyID(pkCol, row[compiled.pkColIdx])
			return 0, fmt.Errorf("collections: InsertRowBatch row[%d] id %q conflicts with ordered_primary_key_ids encoding %q for column %q", rowIdx, string(id), string(expectedID), pkCol.Name)
		}
	}

	valBuf := e.valBuf[:0]
	var err error
	for slotIdx := 0; slotIdx < numCols; slotIdx++ {
		if slotIdx > 0 {
			e.offsets[slotIdx-1] = len(valBuf)
		}
		colIdx := compiled.sortedToCol[slotIdx]
		valBuf, err = appendEncodedRowColumnValue(valBuf, compiled.schema.Columns[colIdx], row[colIdx], nil)
		if err != nil {
			return 0, err
		}
	}
	e.valBuf = valBuf

	docBuf := append(e.docBuf[:0], e.hdrBuf[:e.hdrLen]...)
	docBuf = td1sAppendSlottedPayload(docBuf, numCols, e.offsets, valBuf)
	e.docBuf = docBuf

	docLen := len(docBuf)
	cur := e.curChunk
	if cap(cur)-len(cur) < docLen {
		sz := e.initChunkCap
		if sz <= 0 {
			sz = rowSchemaPrebuiltChunkSize
		}
		if cap(cur) > 0 {
			grown := cap(cur) * 2
			if grown > sz {
				sz = grown
			}
		}
		maxCap := e.maxChunkCap
		if maxCap <= 0 {
			maxCap = rowSchemaPrebuiltChunkSize
		}
		if sz > maxCap {
			sz = maxCap
		}
		if docLen > sz {
			sz = docLen
		}
		cur = make([]byte, 0, sz)
	}
	start := len(cur)
	end := start + docLen
	cur = cur[:end]
	copy(cur[start:end], docBuf)
	e.curChunk = cur
	doc := cur[start:end:end]

	if rowIdx > 0 && e.presorted {
		cmp := bytes.Compare(e.ids[rowIdx-1], id)
		if cmp == 0 {
			return 0, ErrDuplicateDocumentID
		}
		if cmp > 0 {
			e.presorted = false
		}
	}
	e.ids = append(e.ids, id)
	e.docs = append(e.docs, doc)
	e.storedBytes += int64(docLen)
	return int64(docLen), nil
}

func (e *rowSchemaDirectEncoder) finish() (*ingestPrebuiltRowSchemaBatch, error) {
	if len(e.ids) == 0 {
		return nil, nil
	}
	ids := e.ids
	docs := e.docs
	storedBytes := e.storedBytes
	presorted := e.presorted
	e.ids = nil
	e.docs = nil
	e.curChunk = nil
	e.storedBytes = 0
	e.presorted = true

	if !presorted {
		order := make([]int, len(ids))
		for i := range order {
			order[i] = i
		}
		slices.SortFunc(order, func(a, b int) int {
			return bytes.Compare(ids[a], ids[b])
		})
		for i := 1; i < len(order); i++ {
			if bytes.Equal(ids[order[i-1]], ids[order[i]]) {
				return nil, ErrDuplicateDocumentID
			}
		}
		sortedIDs := make([][]byte, len(ids))
		sortedDocs := make([][]byte, len(docs))
		for i, srcIdx := range order {
			sortedIDs[i] = ids[srcIdx]
			sortedDocs[i] = docs[srcIdx]
		}
		ids = sortedIDs
		docs = sortedDocs
	}
	return &ingestPrebuiltRowSchemaBatch{
		meta:        e.meta,
		compiled:    e.compiled,
		templateID:  e.templateID,
		ids:         ids,
		docs:        docs,
		storedBytes: storedBytes,
	}, nil
}

func mergePrebuiltRowSchemaBatches(batches []*ingestPrebuiltRowSchemaBatch) (*ingestPrebuiltRowSchemaBatch, error) {
	if len(batches) == 0 {
		return nil, nil
	}
	if len(batches) == 1 {
		return batches[0], nil
	}
	totalRows := 0
	var totalStored int64
	nonEmpty := make([]*ingestPrebuiltRowSchemaBatch, 0, len(batches))
	for _, b := range batches {
		if b == nil || len(b.ids) == 0 {
			continue
		}
		nonEmpty = append(nonEmpty, b)
		totalRows += len(b.ids)
		totalStored += b.storedBytes
	}
	if len(nonEmpty) == 0 {
		return nil, nil
	}
	if len(nonEmpty) == 1 {
		return nonEmpty[0], nil
	}

	slices.SortFunc(nonEmpty, func(a, b *ingestPrebuiltRowSchemaBatch) int {
		return bytes.Compare(a.ids[0], b.ids[0])
	})
	disjoint := true
	for i := 1; i < len(nonEmpty); i++ {
		prev := nonEmpty[i-1]
		cur := nonEmpty[i]
		cmp := bytes.Compare(prev.ids[len(prev.ids)-1], cur.ids[0])
		if cmp == 0 {
			return nil, ErrDuplicateDocumentID
		}
		if cmp > 0 {
			disjoint = false
			break
		}
	}

	mergedIDs := make([][]byte, 0, totalRows)
	mergedDocs := make([][]byte, 0, totalRows)
	if disjoint {
		for _, b := range nonEmpty {
			mergedIDs = append(mergedIDs, b.ids...)
			mergedDocs = append(mergedDocs, b.docs...)
		}
	} else {
		// O(N log K) binary min-heap k-way merge over K pre-sorted batches.
		type mergeCursor struct {
			b   *ingestPrebuiltRowSchemaBatch
			idx int
		}
		h := make([]mergeCursor, len(nonEmpty))
		for i, b := range nonEmpty {
			h[i] = mergeCursor{b: b, idx: 0}
		}
		siftDown := func(i int) {
			n := len(h)
			for {
				left := 2*i + 1
				if left >= n {
					break
				}
				smallest := left
				if right := left + 1; right < n && bytes.Compare(h[right].b.ids[h[right].idx], h[left].b.ids[h[left].idx]) < 0 {
					smallest = right
				}
				if bytes.Compare(h[i].b.ids[h[i].idx], h[smallest].b.ids[h[smallest].idx]) <= 0 {
					break
				}
				h[i], h[smallest] = h[smallest], h[i]
				i = smallest
			}
		}
		for i := len(h)/2 - 1; i >= 0; i-- {
			siftDown(i)
		}
		var prevID []byte
		for len(h) > 0 {
			top := &h[0]
			id := top.b.ids[top.idx]
			if prevID != nil && bytes.Equal(prevID, id) {
				return nil, ErrDuplicateDocumentID
			}
			prevID = id
			mergedIDs = append(mergedIDs, id)
			mergedDocs = append(mergedDocs, top.b.docs[top.idx])
			top.idx++
			if top.idx >= len(top.b.ids) {
				last := len(h) - 1
				h[0] = h[last]
				h = h[:last]
				if len(h) > 0 {
					siftDown(0)
				}
			} else {
				siftDown(0)
			}
		}
	}

	first := nonEmpty[0]
	return &ingestPrebuiltRowSchemaBatch{
		meta:        first.meta,
		compiled:    first.compiled,
		templateID:  first.templateID,
		ids:         mergedIDs,
		docs:        mergedDocs,
		storedBytes: totalStored,
	}, nil
}

func (c *Collection) canPrebuildRowSchemaBatch(meta CollectionMeta, compiled *compiledRowSchema) bool {
	if c == nil || c.db == nil || c.nativeJSON != nil {
		return false
	}
	if meta.Options.RowSchema == nil || compiled == nil || compiled.hasJSONColumn {
		return false
	}
	if normalizedDocumentFormat(meta.Options.DocumentFormat) != DocumentFormatTemplateV1 {
		return false
	}
	if columnStoreWriteEnabled(meta) {
		return false
	}
	if len(meta.Indexes) != 0 || len(meta.TextIndexes) != 0 || len(meta.VectorIndexes) != 0 {
		return false
	}
	if c.RLSEnabled() {
		return false
	}
	if len(meta.Options.RowSchema.CheckConstraints) != 0 || len(meta.Options.RowSchema.ForeignKeys) != 0 {
		return false
	}
	if c.manager != nil && c.manager.changeStreamEnabled() {
		return false
	}
	return true
}

func (c *Collection) warmRowTemplateIDFromStore(compiled *compiledRowSchema) uint64 {
	if c == nil || compiled == nil {
		return 0
	}
	if tid := c.rowTemplateID.Load(); tid != 0 {
		return tid
	}
	if c.db == nil || c.nativeJSON != nil {
		return 0
	}
	snap := c.db.AcquireSnapshot()
	if snap == nil {
		return 0
	}
	defer func() { _ = snap.Close() }()
	catalog, err := c.catalogForSnapshot(snap)
	if err != nil || catalog == nil {
		return 0
	}
	var resolver templateV1Resolver
	if rootID := catalog.rootID(collectionTemplateRootName(catalog.meta.Name)); rootID != 0 {
		resolver = &templateV1SnapshotResolver{
			snap:   snap,
			rootID: rootID,
		}
	}
	if c.writeDomain != nil {
		runs, _, _, runErr := cloneBufferedTemplateV1RunsWithGeneration(c.writeDomain, catalog.meta.Name)
		if runErr == nil && len(runs) > 0 {
			defer resetCollectionTables(runs)
			resolver = &templateV1BufferedRunsResolver{
				runs:     runs,
				fallback: resolver,
			}
		}
	}
	if resolver == nil {
		return 0
	}
	tpl, err := resolver.lookupTemplateV1ByHash(compiled.templateHash)
	if err != nil || tpl == nil || tpl.id == 0 {
		return 0
	}
	c.storeRowTemplateID(tpl.id)
	return tpl.id
}

func (c *Collection) preparePrebuiltRowSchemaBatch(
	meta CollectionMeta,
	compiled *compiledRowSchema,
	tid uint64,
	ids [][]byte,
	rows [][]RowValue,
) (*ingestPrebuiltRowSchemaBatch, error) {
	if c == nil {
		return nil, errCollectionNil
	}
	if compiled == nil || tid == 0 || compiled.hasJSONColumn {
		return nil, ErrPreparedInsertIneligible
	}
	if len(ids) != len(rows) {
		return nil, fmt.Errorf("collections: InsertRowBatch ids len=%d != rows len=%d", len(ids), len(rows))
	}
	if len(rows) == 0 {
		return nil, nil
	}

	totalEst, err := validateRowBatchAndEstimateSize(compiled, ids, rows)
	if err != nil {
		return nil, err
	}

	presorted := true
	for i := 1; i < len(ids); i++ {
		cmp := bytes.Compare(ids[i-1], ids[i])
		if cmp == 0 {
			return nil, ErrDuplicateDocumentID
		}
		if cmp > 0 {
			presorted = false
			break
		}
	}
	var order []int
	var sortedIDs [][]byte
	if presorted {
		sortedIDs = ids
	} else {
		order = make([]int, len(ids))
		for i := range order {
			order[i] = i
		}
		slices.SortFunc(order, func(a, b int) int {
			return bytes.Compare(ids[a], ids[b])
		})
		for i := 1; i < len(order); i++ {
			if bytes.Equal(ids[order[i-1]], ids[order[i]]) {
				return nil, ErrDuplicateDocumentID
			}
		}
		sortedIDs = make([][]byte, len(ids))
		for i, srcIdx := range order {
			sortedIDs[i] = ids[srcIdx]
		}
	}

	docs, storedBytes, err := encodeSlottedTD1DRows(compiled, tid, rows, order, totalEst)
	if err != nil {
		return nil, err
	}
	return &ingestPrebuiltRowSchemaBatch{
		meta:        preparedInsertSchemaMeta(meta),
		compiled:    compiled,
		templateID:  tid,
		ids:         sortedIDs,
		docs:        docs,
		storedBytes: storedBytes,
	}, nil
}

func decodePrebuiltRowSchemaBatchToRows(prebuilt *ingestPrebuiltRowSchemaBatch) ([][]RowValue, error) {
	if prebuilt == nil || prebuilt.compiled == nil {
		return nil, errors.New("collections: prebuilt row schema batch is nil")
	}
	numRows := len(prebuilt.docs)
	numCols := len(prebuilt.compiled.schema.Columns)
	backing := make([]RowValue, numRows*numCols)
	rows := make([][]RowValue, numRows)
	for i, raw := range prebuilt.docs {
		root, err := parseTemplateV1StoredDocument(raw)
		if err != nil {
			return nil, err
		}
		dst := backing[i*numCols : (i+1)*numCols : (i+1)*numCols]
		if err := decodeCanonicalTD1DRow(prebuilt.compiled, root, nil, dst); err != nil {
			return nil, err
		}
		rows[i] = dst
	}
	return rows, nil
}

func (c *Collection) commitPrebuiltRowSchemaBatch(ctx context.Context, prebuilt *ingestPrebuiltRowSchemaBatch) (InsertBatchStats, bool, error) {
	if c == nil {
		return InsertBatchStats{}, false, errCollectionNil
	}
	if prebuilt == nil || len(prebuilt.ids) == 0 {
		return InsertBatchStats{}, false, nil
	}
	if err := ctx.Err(); err != nil {
		return InsertBatchStats{}, false, err
	}
	if hookPtr := ingestRowSchemaTestBeforeCommitHook.Load(); hookPtr != nil && *hookPtr != nil {
		(*hookPtr)()
	}

	unlockSchema := c.lockCollectionSchemaRead()
	meta := c.currentMeta()
	liveCompiled, compErr := c.compiledRowSchema()
	eligible := compErr == nil &&
		c.canPrebuildRowSchemaBatch(meta, liveCompiled) &&
		sameCollectionMeta(preparedInsertSchemaMeta(meta), prebuilt.meta) &&
		prebuilt.templateID != 0 &&
		c.rowTemplateID.Load() == prebuilt.templateID &&
		liveCompiled.templateHash == prebuilt.compiled.templateHash &&
		rowSchemaEqual(&liveCompiled.schema, &prebuilt.compiled.schema)
	if !eligible {
		unlockSchema()
		ingestRowSchemaTestFallbackCommits.Add(1)
		rows, decErr := decodePrebuiltRowSchemaBatchToRows(prebuilt)
		if decErr != nil {
			return InsertBatchStats{}, true, decErr
		}
		stats, insErr := c.InsertRowBatchContext(ctx, prebuilt.ids, rows)
		return stats, true, insErr
	}

	defer unlockSchema()
	admissionState := c.lockCollectionCommandWALAdmission()
	admission := &admissionState
	defer admission.unlock()
	enc := &TemplateV1Encoder{
		ids:      map[[32]byte]uint64{prebuilt.compiled.templateHash: prebuilt.templateID},
		scope:    templateV1EncoderScopeForCollection(c),
		hasScope: true,
	}
	_, err := c.insertBatchWithCommandWALIntentSchemaLocked(prebuilt.ids, prebuilt.docs, false, enc, nil, insertBatchExecutionOptions{
		admission:        admission,
		returnResultIDs:  false,
		trustedRowSchema: true,
	})
	err = c.invalidateVectorIndexCoverageOnAcceptedMutation(err)
	if err != nil {
		return InsertBatchStats{}, false, err
	}
	return InsertBatchStats{
		Rows:           len(prebuilt.ids),
		StoredBytes:    prebuilt.storedBytes,
		TemplateReused: true,
	}, false, nil
}

func (c *Collection) insertRowBatchUnchecked(ids [][]byte, rows [][]RowValue) (InsertBatchStats, error) {
	if c == nil {
		return InsertBatchStats{}, errCollectionNil
	}
	if len(ids) != len(rows) {
		return InsertBatchStats{}, fmt.Errorf("collections: InsertRowBatch ids len=%d != rows len=%d", len(ids), len(rows))
	}
	compiled, err := c.compiledRowSchema()
	if err != nil {
		return InsertBatchStats{}, err
	}
	if len(rows) == 0 {
		return InsertBatchStats{}, nil
	}

	totalEst, err := validateRowBatchAndEstimateSize(compiled, ids, rows)
	if err != nil {
		return InsertBatchStats{}, err
	}

	tid := c.rowTemplateID.Load()
	if tid != 0 && !compiled.hasJSONColumn {
		// Fast path: directly emit slotted TD1D for every row into one contiguous
		// arena slice (zero JSON, zero TD1H conversion, zero per-row allocs).
		docs, storedBytes, err := encodeSlottedTD1DRows(compiled, tid, rows, nil, totalEst)
		if err != nil {
			return InsertBatchStats{}, err
		}

		enc := &TemplateV1Encoder{
			ids:      map[[32]byte]uint64{compiled.templateHash: tid},
			scope:    templateV1EncoderScopeForCollection(c),
			hasScope: true,
		}
		if _, err := c.insertBatchWithTemplateV1EncoderTrusted(ids, docs, enc, true); err != nil {
			return InsertBatchStats{}, err
		}
		return InsertBatchStats{
			Rows:           len(rows),
			StoredBytes:    storedBytes,
			TemplateReused: true,
		}, nil
	}

	// Cold / JSON-column path: emit TD1I+TD1H for row 0 (and any row introducing
	// nested JSON templates), TD1H for remaining rows, and learn the numeric ID.
	numCols := len(compiled.schema.Columns)
	docs := make([][]byte, len(rows))
	var storedBytes int64
	enc := &TemplateV1Encoder{}
	arena := make([]byte, 0, totalEst+len(compiled.templateRecord.raw)+64)
	valBuf := make([]byte, 0, totalEst/len(rows)+64)
	for rowIdx, row := range rows {
		var state templateV1BuildState
		state.addRecord(compiled.templateRecord)
		valBuf = valBuf[:0]
		valBuf = append(valBuf, templateV1InsertDocumentMagic...)
		valBuf = append(valBuf, compiled.templateHash[:]...)
		for slotIdx := 0; slotIdx < numCols; slotIdx++ {
			colIdx := compiled.sortedToCol[slotIdx]
			valBuf, err = appendEncodedRowColumnValue(valBuf, compiled.schema.Columns[colIdx], row[colIdx], &state)
			if err != nil {
				return InsertBatchStats{}, err
			}
		}
		docBytes, err := encodeTemplateV1RootWithRecords(valBuf, &state, enc.includeTemplateV1Record)
		if err != nil {
			return InsertBatchStats{}, err
		}
		docStart := len(arena)
		arena = append(arena, docBytes...)
		docs[rowIdx] = arena[docStart:len(arena):len(arena)]
		storedBytes += int64(len(docs[rowIdx]))
	}

	if _, err := c.insertBatchWithTemplateV1EncoderTrusted(ids, docs, enc, true); err != nil {
		return InsertBatchStats{}, err
	}
	if learnedID := enc.ids[compiled.templateHash]; learnedID != 0 {
		c.storeRowTemplateID(learnedID)
	}
	return InsertBatchStats{
		Rows:           len(rows),
		StoredBytes:    storedBytes,
		TemplateReused: false,
	}, nil
}

// GetRow reads the stored TD1D row identified by id directly into dst[:len(schema.Columns)]
// with zero JSON decoding and zero map allocations. Missing rows return (dst[:0], false, nil).
// Returned []byte slices are copied so the caller owns them safely after GetRow returns.
func (c *Collection) GetRow(id []byte, dst []RowValue) ([]RowValue, bool, error) {
	if c.RLSEnabled() {
		return dst[:0], false, ErrRLSMissingPrincipal
	}
	if c == nil {
		return dst[:0], false, errCollectionNil
	}
	compiled, err := c.compiledRowSchema()
	if err != nil {
		return dst[:0], false, err
	}
	bufPtr := rowGetBufPool.Get().(*[]byte)
	raw, found, err := c.GetInto(id, (*bufPtr)[:0])
	if cap(raw) <= 1<<20 {
		*bufPtr = raw[:0]
	}
	defer rowGetBufPool.Put(bufPtr)
	if err != nil || !found {
		return dst[:0], false, err
	}

	root, err := parseTemplateV1StoredDocument(raw)
	if err != nil {
		return dst[:0], false, err
	}

	numCols := len(compiled.schema.Columns)
	if cap(dst) < numCols {
		dst = make([]RowValue, numCols)
	} else {
		dst = dst[:numCols]
	}

	cachedTID := c.rowTemplateID.Load()
	if cachedTID != 0 && root.templateID == cachedTID && !compiled.hasJSONColumn {
		if err := decodeCanonicalTD1DRow(compiled, root, nil, dst); err != nil {
			return dst[:0], false, err
		}
		return dst, true, nil
	}

	mat, err := c.NewStoredDocumentJSONMaterializer()
	if err != nil {
		return dst[:0], false, err
	}
	defer func() { _ = mat.Close() }()
	resolver := mat.activeTemplateV1Resolver()
	if resolver == nil {
		return dst[:0], false, errTemplateV1MissingResolver
	}
	tpl, err := resolver.lookupTemplateV1(root.templateID)
	if err != nil {
		return dst[:0], false, err
	}
	if tpl.hash == compiled.templateHash {
		c.storeRowTemplateID(root.templateID)
		if err := decodeCanonicalTD1DRow(compiled, root, resolver, dst); err != nil {
			return dst[:0], false, err
		}
		return dst, true, nil
	}

	// General fallback for rows inserted via JSON with omitted nullable columns.
	for i := range dst {
		dst[i] = RowValue{IsNull: true}
	}
	var fieldValues []byte
	if root.slotted {
		_, fieldValues, err = td1sSplitSlottedBody(root.values, root.wide, len(tpl.fields))
		if err != nil {
			return dst[:0], false, err
		}
	} else {
		fieldValues = root.values
	}
	pos := 0
	for _, fieldName := range tpl.fields {
		colIdx, ok := compiled.colByName[fieldName]
		if !ok {
			if err := skipTemplateV1Value(fieldValues, &pos, resolver); err != nil {
				return dst[:0], false, err
			}
			continue
		}
		val, err := decodeTD1DValueIntoRowValue(compiled.schema.Columns[colIdx], fieldValues, &pos, resolver)
		if err != nil {
			return dst[:0], false, err
		}
		dst[colIdx] = val
	}
	if pos != len(fieldValues) {
		return dst[:0], false, errors.New("collections: trailing template-v1 row bytes")
	}
	return dst, true, nil
}

func decodeCanonicalTD1DRow(compiled *compiledRowSchema, root templateV1ObjectRef, resolver templateV1Resolver, dst []RowValue) error {
	numCols := len(compiled.schema.Columns)
	fieldValues := root.values
	if root.slotted {
		var err error
		_, fieldValues, err = td1sSplitSlottedBody(root.values, root.wide, numCols)
		if err != nil {
			return err
		}
	}
	pos := 0
	for slotIdx := 0; slotIdx < numCols; slotIdx++ {
		colIdx := compiled.sortedToCol[slotIdx]
		val, err := decodeTD1DValueIntoRowValue(compiled.schema.Columns[colIdx], fieldValues, &pos, resolver)
		if err != nil {
			return err
		}
		dst[colIdx] = val
	}
	if pos != len(fieldValues) {
		return errors.New("collections: trailing template-v1 row bytes")
	}
	return nil
}

func decodeTD1DValueIntoRowValue(col RowColumnDef, raw []byte, pos *int, resolver templateV1Resolver) (RowValue, error) {
	if *pos >= len(raw) {
		return RowValue{}, errors.New("collections: malformed template-v1 value")
	}
	start := *pos
	kind := raw[start]
	if kind == templateV1KindNull {
		*pos = start + 1
		return RowValue{IsNull: true}, nil
	}
	switch col.Type {
	case RowColInt64:
		switch kind {
		case templateV1KindInt64:
			if len(raw)-start < 9 {
				return RowValue{}, errors.New("collections: malformed template-v1 int64")
			}
			v := int64(binary.LittleEndian.Uint64(raw[start+1 : start+9]))
			*pos = start + 9
			return RowValue{Int64: v}, nil
		case templateV1KindJSONNumber:
			*pos = start + 1
			nb, err := readTemplateV1JSONNumberBytes(raw, pos)
			if err != nil {
				return RowValue{}, err
			}
			v, ok := parseInt64Bytes(nb)
			if !ok {
				return RowValue{}, fmt.Errorf("collections: row_schema column %q value %q is not int64", col.Name, string(nb))
			}
			return RowValue{Int64: v}, nil
		case templateV1KindFloat64:
			if len(raw)-start < 9 {
				return RowValue{}, errors.New("collections: malformed template-v1 float64")
			}
			f := math.Float64frombits(binary.BigEndian.Uint64(raw[start+1 : start+9]))
			*pos = start + 9
			v, err := exactFloat64AsInt64(f)
			if err != nil {
				return RowValue{}, err
			}
			return RowValue{Int64: v}, nil
		default:
			return RowValue{}, fmt.Errorf("collections: row_schema column %q expected int64, got td1d kind %d", col.Name, kind)
		}
	case RowColUint64:
		switch kind {
		case templateV1KindUint64:
			if len(raw)-start < 9 {
				return RowValue{}, errors.New("collections: malformed template-v1 uint64")
			}
			v := binary.LittleEndian.Uint64(raw[start+1 : start+9])
			*pos = start + 9
			return RowValue{Uint64: v}, nil
		case templateV1KindInt64:
			if len(raw)-start < 9 {
				return RowValue{}, errors.New("collections: malformed template-v1 int64")
			}
			iv := int64(binary.LittleEndian.Uint64(raw[start+1 : start+9]))
			*pos = start + 9
			if iv < 0 {
				return RowValue{}, fmt.Errorf("collections: row_schema column %q negative value %d for uint64", col.Name, iv)
			}
			return RowValue{Uint64: uint64(iv)}, nil
		case templateV1KindJSONNumber:
			*pos = start + 1
			nb, err := readTemplateV1JSONNumberBytes(raw, pos)
			if err != nil {
				return RowValue{}, err
			}
			u, err := strconv.ParseUint(string(nb), 10, 64)
			if err != nil {
				return RowValue{}, fmt.Errorf("collections: row_schema column %q value %q is not uint64", col.Name, string(nb))
			}
			return RowValue{Uint64: u}, nil
		default:
			return RowValue{}, fmt.Errorf("collections: row_schema column %q expected uint64, got td1d kind %d", col.Name, kind)
		}
	case RowColFloat64:
		switch kind {
		case templateV1KindFloat64:
			if len(raw)-start < 9 {
				return RowValue{}, errors.New("collections: malformed template-v1 float64")
			}
			f := math.Float64frombits(binary.BigEndian.Uint64(raw[start+1 : start+9]))
			*pos = start + 9
			return RowValue{Float64: f}, nil
		case templateV1KindInt64:
			if len(raw)-start < 9 {
				return RowValue{}, errors.New("collections: malformed template-v1 int64")
			}
			iv := int64(binary.LittleEndian.Uint64(raw[start+1 : start+9]))
			*pos = start + 9
			return RowValue{Float64: float64(iv)}, nil
		case templateV1KindUint64:
			if len(raw)-start < 9 {
				return RowValue{}, errors.New("collections: malformed template-v1 uint64")
			}
			uv := binary.LittleEndian.Uint64(raw[start+1 : start+9])
			*pos = start + 9
			return RowValue{Float64: float64(uv)}, nil
		case templateV1KindJSONNumber:
			*pos = start + 1
			nb, err := readTemplateV1JSONNumberBytes(raw, pos)
			if err != nil {
				return RowValue{}, err
			}
			f, err := strconv.ParseFloat(string(nb), 64)
			if err != nil {
				return RowValue{}, err
			}
			return RowValue{Float64: f}, nil
		default:
			return RowValue{}, fmt.Errorf("collections: row_schema column %q expected float64, got td1d kind %d", col.Name, kind)
		}
	case RowColBool:
		switch kind {
		case templateV1KindFalse:
			*pos = start + 1
			return RowValue{Bool: false}, nil
		case templateV1KindTrue:
			*pos = start + 1
			return RowValue{Bool: true}, nil
		default:
			return RowValue{}, fmt.Errorf("collections: row_schema column %q expected bool, got td1d kind %d", col.Name, kind)
		}
	case RowColString:
		if kind != templateV1KindString {
			return RowValue{}, fmt.Errorf("collections: row_schema column %q expected string, got td1d kind %d", col.Name, kind)
		}
		*pos = start + 1
		n, err := readTemplateV1Uvarint(raw, pos)
		if err != nil || n > uint64(len(raw)-*pos) {
			return RowValue{}, errors.New("collections: malformed template-v1 string")
		}
		end := *pos + int(n)
		s := string(raw[*pos:end])
		*pos = end
		return RowValue{String: s}, nil
	case RowColBytes:
		switch kind {
		case templateV1KindBytes:
			*pos = start + 1
			n, err := readTemplateV1Uvarint(raw, pos)
			if err != nil || n > uint64(len(raw)-*pos) {
				return RowValue{}, errors.New("collections: malformed template-v1 bytes")
			}
			end := *pos + int(n)
			var out []byte
			if n == 0 {
				out = []byte{}
			} else {
				out = make([]byte, int(n))
				copy(out, raw[*pos:end])
			}
			*pos = end
			return RowValue{Bytes: out}, nil
		case templateV1KindString:
			// Interoperability for rows inserted via JSON base64 strings.
			*pos = start + 1
			n, err := readTemplateV1Uvarint(raw, pos)
			if err != nil || n > uint64(len(raw)-*pos) {
				return RowValue{}, errors.New("collections: malformed template-v1 bytes string")
			}
			end := *pos + int(n)
			b64 := raw[*pos:end]
			*pos = end
			decoded := make([]byte, base64.StdEncoding.DecodedLen(len(b64)))
			dn, err := base64.StdEncoding.Decode(decoded, b64)
			if err != nil {
				return RowValue{}, fmt.Errorf("collections: row_schema bytes column %q base64 decode: %w", col.Name, err)
			}
			return RowValue{Bytes: decoded[:dn]}, nil
		default:
			return RowValue{}, fmt.Errorf("collections: row_schema column %q expected bytes, got td1d kind %d", col.Name, kind)
		}
	case RowColFloat32Vector:
		if kind != templateV1KindArray {
			return RowValue{}, fmt.Errorf("collections: row_schema column %q expected float32_vector array, got td1d kind %d", col.Name, kind)
		}
		*pos = start + 1
		count, err := readTemplateV1Uvarint(raw, pos)
		if err != nil {
			return RowValue{}, err
		}
		if err := validateTemplateV1ArrayCount(raw, pos, count); err != nil {
			return RowValue{}, err
		}
		vec := make([]float32, int(count))
		for i := uint64(0); i < count; i++ {
			if *pos >= len(raw) {
				return RowValue{}, errors.New("collections: malformed template-v1 vector element")
			}
			ek := raw[*pos]
			*pos++
			switch ek {
			case templateV1KindFloat64:
				if len(raw)-*pos < 8 {
					return RowValue{}, errors.New("collections: malformed template-v1 vector float64")
				}
				vec[i] = float32(math.Float64frombits(binary.BigEndian.Uint64(raw[*pos : *pos+8])))
				*pos += 8
			case templateV1KindInt64:
				if len(raw)-*pos < 8 {
					return RowValue{}, errors.New("collections: malformed template-v1 vector int64")
				}
				vec[i] = float32(int64(binary.LittleEndian.Uint64(raw[*pos : *pos+8])))
				*pos += 8
			case templateV1KindUint64:
				if len(raw)-*pos < 8 {
					return RowValue{}, errors.New("collections: malformed template-v1 vector uint64")
				}
				vec[i] = float32(binary.LittleEndian.Uint64(raw[*pos : *pos+8]))
				*pos += 8
			case templateV1KindJSONNumber:
				nb, err := readTemplateV1JSONNumberBytes(raw, pos)
				if err != nil {
					return RowValue{}, err
				}
				f, err := strconv.ParseFloat(string(nb), 32)
				if err != nil {
					return RowValue{}, err
				}
				vec[i] = float32(f)
			default:
				return RowValue{}, fmt.Errorf("collections: row_schema vector element kind %d", ek)
			}
		}
		return RowValue{Float32Vector: vec}, nil
	case RowColJSON:
		jsonBytes, err := appendTemplateV1ValueJSON(nil, raw, pos, resolver)
		if err != nil {
			return RowValue{}, err
		}
		return RowValue{Bytes: jsonBytes}, nil
	default:
		return RowValue{}, fmt.Errorf("collections: row_schema unsupported column type %q", col.Type)
	}
}

// PatchRow validates every patched column name, type, and nullability against
// the collection's RowSchema fail-closed, converts them into typed
// TemplateV1FieldPatch values, and applies them via byte-splice patching
// (updating secondary indexes and Command-WAL durability atomically).
func (c *Collection) PatchRow(id []byte, patches []RowFieldPatch) (modified bool, stats TemplateV1PatchStats, err error) {
	if c.RLSEnabled() {
		return false, TemplateV1PatchStats{}, ErrRLSMissingPrincipal
	}
	if c == nil {
		return false, TemplateV1PatchStats{}, errCollectionNil
	}
	if len(id) == 0 {
		return false, TemplateV1PatchStats{}, errors.New("collections: document id cannot be empty")
	}
	compiled, err := c.compiledRowSchema()
	if err != nil {
		return false, TemplateV1PatchStats{}, err
	}
	if len(patches) == 0 {
		return false, TemplateV1PatchStats{UnchangedNoOp: 1}, nil
	}

	var inline [8]TemplateV1FieldPatch
	var fieldPatches []TemplateV1FieldPatch
	if len(patches) <= len(inline) {
		fieldPatches = inline[:0]
	} else {
		fieldPatches = make([]TemplateV1FieldPatch, 0, len(patches))
	}

	var seenMask uint64
	var seenMap map[int]struct{}
	useMask := len(compiled.schema.Columns) <= 64
	if !useMask {
		seenMap = make(map[int]struct{}, len(patches))
	}

	for _, patch := range patches {
		colIdx, ok := compiled.colByName[patch.Column]
		if !ok {
			return false, TemplateV1PatchStats{}, fmt.Errorf("collections: row_schema unknown column %q", patch.Column)
		}
		if useMask {
			bit := uint64(1) << uint(colIdx)
			if seenMask&bit != 0 {
				return false, TemplateV1PatchStats{}, fmt.Errorf("collections: duplicate PatchRow column %q", patch.Column)
			}
			seenMask |= bit
		} else {
			if _, dup := seenMap[colIdx]; dup {
				return false, TemplateV1PatchStats{}, fmt.Errorf("collections: duplicate PatchRow column %q", patch.Column)
			}
			seenMap[colIdx] = struct{}{}
		}
		col := compiled.schema.Columns[colIdx]
		if compiled.schema.OrderedPrimaryKeyIDs && col.PrimaryKey {
			return false, TemplateV1PatchStats{}, fmt.Errorf("collections: cannot PatchRow primary_key column %q when ordered_primary_key_ids is enabled", col.Name)
		}
		if err := validateRowColumnValue(col, patch.Value); err != nil {
			return false, TemplateV1PatchStats{}, err
		}
		fp, err := rowFieldPatchToTemplateV1Patch(col, patch.Value)
		if err != nil {
			return false, TemplateV1PatchStats{}, err
		}
		fieldPatches = append(fieldPatches, fp)
	}

	_, modified, stats, err = c.updateTemplateV1PatchValidated(id, fieldPatches, true)
	return modified, stats, err
}

func escapeRowSchemaPatchPath(name string) string {
	if strings.IndexByte(name, '\\') < 0 && strings.IndexByte(name, '.') < 0 {
		return name
	}
	var b strings.Builder
	b.Grow(len(name) + 4)
	for i := 0; i < len(name); i++ {
		if name[i] == '\\' || name[i] == '.' {
			b.WriteByte('\\')
		}
		b.WriteByte(name[i])
	}
	return b.String()
}

func rowFieldPatchToTemplateV1Patch(col RowColumnDef, v RowValue) (TemplateV1FieldPatch, error) {
	path := escapeRowSchemaPatchPath(col.Name)
	if v.IsNull {
		return PatchSetNull(path), nil
	}
	switch col.Type {
	case RowColInt64:
		return PatchSetInt64(path, v.Int64), nil
	case RowColUint64:
		return PatchSetUint64(path, v.Uint64), nil
	case RowColFloat64:
		return PatchSetFloat64(path, v.Float64), nil
	case RowColBool:
		return PatchSetBool(path, v.Bool), nil
	case RowColString:
		return PatchSetString(path, v.String), nil
	case RowColBytes:
		return PatchSetBytes(path, v.Bytes), nil
	case RowColJSON:
		return PatchSetRawJSON(path, rowValueJSONBytes(v)), nil
	case RowColFloat32Vector:
		return PatchSetFloat32Vector(path, v.Float32Vector), nil
	default:
		return TemplateV1FieldPatch{}, fmt.Errorf("collections: row_schema unsupported column type %q", col.Type)
	}
}

// validateTemplateV1DocumentsAgainstRowSchema validates prepared TD1D documents
// against schema fail-closed (no unknown fields, all NOT NULL columns present
// and non-null, and every field value kind compatible with declared column type).
func validateTemplateV1DocumentsAgainstRowSchema(documents [][]byte, schema *RowSchema, compiled *compiledRowSchema, resolver templateV1Resolver) error {
	if schema == nil || len(documents) == 0 {
		return nil
	}
	if resolver == nil {
		return errTemplateV1MissingResolver
	}
	var err error
	if compiled == nil {
		compiled, err = compileRowSchema(schema)
		if err != nil {
			return err
		}
	}
	numCols := len(compiled.schema.Columns)
	var lastID uint64
	var lastTpl *templateV1Template
	var lastSlotToCol []int

	for docIdx, doc := range documents {
		root, err := parseTemplateV1StoredDocument(doc)
		if err != nil {
			return err
		}
		if lastTpl == nil || root.templateID != lastID {
			tpl, err := resolver.lookupTemplateV1(root.templateID)
			if err != nil {
				return err
			}
			slotToCol := make([]int, len(tpl.fields))
			present := make([]bool, numCols)
			for i, f := range tpl.fields {
				colIdx, ok := compiled.colByName[f]
				if !ok {
					return fmt.Errorf("collections: row_schema document[%d] contains undeclared field %q", docIdx, f)
				}
				slotToCol[i] = colIdx
				present[colIdx] = true
			}
			for colIdx, col := range compiled.schema.Columns {
				if !present[colIdx] && !col.Nullable {
					return fmt.Errorf("collections: row_schema document[%d] missing required NOT NULL column %q", docIdx, col.Name)
				}
			}
			lastID = root.templateID
			lastTpl = tpl
			lastSlotToCol = slotToCol
		}
		fieldValues := root.values
		if root.slotted {
			_, fieldValues, err = td1sSplitSlottedBody(root.values, root.wide, len(lastTpl.fields))
			if err != nil {
				return err
			}
		}
		pos := 0
		needsBytesRewrite := false
		for _, colIdx := range lastSlotToCol {
			col := compiled.schema.Columns[colIdx]
			if pos < len(fieldValues) && rowSchemaSlotNeedsCanonicalize(col.Type, fieldValues[pos]) {
				needsBytesRewrite = true
			}
			if err := validateTD1DValueAgainstRowColumn(col, fieldValues, &pos, resolver); err != nil {
				return fmt.Errorf("collections: row_schema document[%d] column %q: %w", docIdx, col.Name, err)
			}
		}
		if pos != len(fieldValues) {
			return errors.New("collections: trailing template-v1 bytes")
		}
		if needsBytesRewrite {
			rewritten, err := canonicalizeRowSchemaBytesSlots(root, lastSlotToCol, compiled, fieldValues, resolver)
			if err != nil {
				return fmt.Errorf("collections: row_schema document[%d]: %w", docIdx, err)
			}
			documents[docIdx] = rewritten
		}
	}
	return nil
}

func validateTD1DValueAgainstRowColumn(col RowColumnDef, raw []byte, pos *int, resolver templateV1Resolver) error {
	if *pos >= len(raw) {
		return errors.New("malformed template-v1 value")
	}
	start := *pos
	kind := raw[start]
	if kind == templateV1KindNull {
		*pos = start + 1
		if !col.Nullable {
			return errors.New("column is NOT NULL")
		}
		return nil
	}
	switch col.Type {
	case RowColInt64:
		switch kind {
		case templateV1KindInt64:
			if len(raw)-start < 9 {
				return errors.New("malformed int64")
			}
			*pos = start + 9
			return nil
		case templateV1KindJSONNumber:
			*pos = start + 1
			nb, err := readTemplateV1JSONNumberBytes(raw, pos)
			if err != nil {
				return err
			}
			if _, ok := parseInt64Bytes(nb); !ok {
				return fmt.Errorf("value %q is not a valid int64", string(nb))
			}
			return nil
		case templateV1KindFloat64:
			if len(raw)-start < 9 {
				return errors.New("malformed float64")
			}
			f := math.Float64frombits(binary.BigEndian.Uint64(raw[start+1 : start+9]))
			*pos = start + 9
			if _, err := exactFloat64AsInt64(f); err != nil {
				return err
			}
			return nil
		default:
			return fmt.Errorf("expected int64, got kind %d", kind)
		}
	case RowColUint64:
		switch kind {
		case templateV1KindUint64:
			if len(raw)-start < 9 {
				return errors.New("malformed uint64")
			}
			*pos = start + 9
			return nil
		case templateV1KindInt64:
			if len(raw)-start < 9 {
				return errors.New("malformed int64")
			}
			iv := int64(binary.LittleEndian.Uint64(raw[start+1 : start+9]))
			*pos = start + 9
			if iv < 0 {
				return errors.New("uint64 cannot be negative")
			}
			return nil
		case templateV1KindJSONNumber:
			*pos = start + 1
			nb, err := readTemplateV1JSONNumberBytes(raw, pos)
			if err != nil {
				return err
			}
			if _, err := strconv.ParseUint(string(nb), 10, 64); err != nil {
				return fmt.Errorf("value %q is not a valid uint64", string(nb))
			}
			return nil
		default:
			return fmt.Errorf("expected uint64, got kind %d", kind)
		}
	case RowColFloat64:
		switch kind {
		case templateV1KindFloat64:
			if len(raw)-start < 9 {
				return errors.New("malformed float64")
			}
			f := math.Float64frombits(binary.BigEndian.Uint64(raw[start+1 : start+9]))
			*pos = start + 9
			if math.IsNaN(f) || math.IsInf(f, 0) {
				return errors.New("float64 must be finite")
			}
			return nil
		case templateV1KindInt64, templateV1KindUint64:
			if len(raw)-start < 9 {
				return errors.New("malformed integer")
			}
			*pos = start + 9
			return nil
		case templateV1KindJSONNumber:
			*pos = start + 1
			nb, err := readTemplateV1JSONNumberBytes(raw, pos)
			if err != nil {
				return err
			}
			f, err := strconv.ParseFloat(string(nb), 64)
			if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
				return fmt.Errorf("value %q is not a finite float64", string(nb))
			}
			return nil
		default:
			return fmt.Errorf("expected float64, got kind %d", kind)
		}
	case RowColBool:
		if kind != templateV1KindFalse && kind != templateV1KindTrue {
			return fmt.Errorf("expected bool, got kind %d", kind)
		}
		*pos = start + 1
		return nil
	case RowColString:
		if kind != templateV1KindString {
			return fmt.Errorf("expected string, got kind %d", kind)
		}
		*pos = start + 1
		n, err := readTemplateV1Uvarint(raw, pos)
		if err != nil || n > uint64(len(raw)-*pos) {
			return errors.New("malformed string")
		}
		*pos += int(n)
		return nil
	case RowColBytes:
		switch kind {
		case templateV1KindBytes:
			*pos = start + 1
			n, err := readTemplateV1Uvarint(raw, pos)
			if err != nil || n > uint64(len(raw)-*pos) {
				return errors.New("malformed bytes")
			}
			*pos += int(n)
			return nil
		case templateV1KindString:
			*pos = start + 1
			n, err := readTemplateV1Uvarint(raw, pos)
			if err != nil || n > uint64(len(raw)-*pos) {
				return errors.New("malformed bytes string")
			}
			b64 := raw[*pos : *pos+int(n)]
			*pos += int(n)
			buf := make([]byte, base64.StdEncoding.DecodedLen(len(b64)))
			if _, err := base64.StdEncoding.Decode(buf, b64); err != nil {
				return fmt.Errorf("expected bytes or valid base64 string: %w", err)
			}
			return nil
		default:
			return fmt.Errorf("expected bytes, got kind %d", kind)
		}
	case RowColFloat32Vector:
		if kind != templateV1KindArray {
			return fmt.Errorf("expected float32_vector array, got kind %d", kind)
		}
		*pos = start + 1
		count, err := readTemplateV1Uvarint(raw, pos)
		if err != nil {
			return err
		}
		if count == 0 {
			return errors.New("float32_vector cannot be empty")
		}
		if err := validateTemplateV1ArrayCount(raw, pos, count); err != nil {
			return err
		}
		for i := uint64(0); i < count; i++ {
			if *pos >= len(raw) {
				return errors.New("malformed vector element")
			}
			ek := raw[*pos]
			*pos++
			switch ek {
			case templateV1KindFloat64:
				if len(raw)-*pos < 8 {
					return errors.New("malformed vector float64")
				}
				f := math.Float64frombits(binary.BigEndian.Uint64(raw[*pos : *pos+8]))
				*pos += 8
				if math.IsNaN(f) || math.IsInf(f, 0) || math.Abs(f) > math.MaxFloat32 {
					return fmt.Errorf("vector[%d] out of finite float32 range", i)
				}
			case templateV1KindInt64, templateV1KindUint64:
				if len(raw)-*pos < 8 {
					return errors.New("malformed vector integer")
				}
				*pos += 8
			case templateV1KindJSONNumber:
				nb, err := readTemplateV1JSONNumberBytes(raw, pos)
				if err != nil {
					return err
				}
				f, err := strconv.ParseFloat(string(nb), 32)
				if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
					return fmt.Errorf("vector[%d] invalid float32", i)
				}
			default:
				return fmt.Errorf("vector[%d] expected numeric element, got kind %d", i, ek)
			}
		}
		return nil
	case RowColJSON:
		return skipTemplateV1Value(raw, pos, resolver)
	default:
		return fmt.Errorf("unsupported column type %q", col.Type)
	}
}

func validateRawJSONFloat32Vector(raw []byte) error {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '[' || !json.Valid(trimmed) {
		return errors.New("expected non-empty JSON array of finite float32 elements")
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	var elems []any
	if err := dec.Decode(&elems); err != nil {
		return fmt.Errorf("invalid float32_vector JSON: %w", err)
	}
	if len(elems) == 0 {
		return errors.New("float32_vector cannot be empty")
	}
	for i, elem := range elems {
		num, ok := elem.(json.Number)
		if !ok {
			return fmt.Errorf("float32_vector[%d] must be a number", i)
		}
		f, err := strconv.ParseFloat(num.String(), 32)
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
			return fmt.Errorf("float32_vector[%d] out of finite float32 range", i)
		}
	}
	return nil
}

func validateTemplateV1PatchesAgainstRowSchema(patches []TemplateV1FieldPatch, schema *RowSchema) error {
	if schema == nil || len(patches) == 0 {
		return nil
	}
	colByName := make(map[string]RowColumnDef, len(schema.Columns))
	for _, col := range schema.Columns {
		colByName[col.Name] = col
	}
	var inlineSegs [8]string
	for _, p := range patches {
		segs, _, err := splitPatchPathZeroAlloc(p.Path, &inlineSegs)
		if err != nil {
			return err
		}
		if len(segs) > 1 {
			top := segs[0]
			col, ok := colByName[top]
			if !ok {
				return fmt.Errorf("collections: row_schema unknown column %q", top)
			}
			if col.Type != RowColJSON {
				return fmt.Errorf("collections: row_schema nested path %q only allowed on json columns", p.Path)
			}
			continue
		}
		col, ok := colByName[segs[0]]
		if !ok {
			return fmt.Errorf("collections: row_schema unknown column %q", p.Path)
		}
		switch p.Op {
		case TemplateV1PatchUnset:
			if !col.Nullable {
				return fmt.Errorf("collections: row_schema cannot unset NOT NULL column %q", col.Name)
			}
		case TemplateV1PatchInc, TemplateV1PatchMul:
			switch col.Type {
			case RowColInt64:
				if p.Value.Kind != TemplateV1PatchValueInt64 {
					return fmt.Errorf("collections: row_schema numeric op on int64 column %q requires integer operand", col.Name)
				}
			case RowColUint64:
				if p.Value.Kind != TemplateV1PatchValueInt64 && p.Value.Kind != TemplateV1PatchValueUint64 {
					return fmt.Errorf("collections: row_schema numeric op on uint64 column %q requires integer operand", col.Name)
				}
				if p.Op == TemplateV1PatchMul && p.Value.Kind == TemplateV1PatchValueInt64 && p.Value.Int64 < 0 {
					return fmt.Errorf("collections: row_schema $mul on uint64 column %q requires non-negative integer operand", col.Name)
				}
			case RowColFloat64:
				switch p.Value.Kind {
				case TemplateV1PatchValueInt64, TemplateV1PatchValueUint64:
				case TemplateV1PatchValueFloat64:
					if math.IsNaN(p.Value.Float64) || math.IsInf(p.Value.Float64, 0) {
						return fmt.Errorf("collections: row_schema column %q float64 must be finite", col.Name)
					}
				default:
					return fmt.Errorf("collections: row_schema numeric op on float64 column %q requires numeric operand", col.Name)
				}
			default:
				return fmt.Errorf("collections: row_schema numeric op not allowed on %s column %q", col.Type, col.Name)
			}
		case TemplateV1PatchCurrentDate:
			switch col.Type {
			case RowColString:
				if p.Value.Kind != TemplateV1PatchValueString {
					return fmt.Errorf("collections: row_schema $currentDate on string column %q requires string value", col.Name)
				}
			case RowColJSON:
				if p.Value.Kind != TemplateV1PatchValueString && p.Value.Kind != TemplateV1PatchValueInt64 {
					return fmt.Errorf("collections: row_schema $currentDate on json column %q requires string or int64 value", col.Name)
				}
			default:
				return fmt.Errorf("collections: row_schema $currentDate not allowed on %s column %q", col.Type, col.Name)
			}
		case TemplateV1PatchSet, TemplateV1PatchMin, TemplateV1PatchMax:
			if p.Value.Kind == TemplateV1PatchValueNull {
				if !col.Nullable {
					return fmt.Errorf("collections: row_schema column %q is NOT NULL", col.Name)
				}
				continue
			}
			switch col.Type {
			case RowColInt64:
				switch p.Value.Kind {
				case TemplateV1PatchValueInt64:
				case TemplateV1PatchValueJSONNumber:
					if _, ok := parseInt64Bytes([]byte(p.Value.Str)); !ok {
						return fmt.Errorf("collections: row_schema column %q requires int64", col.Name)
					}
				default:
					return fmt.Errorf("collections: row_schema column %q requires int64", col.Name)
				}
			case RowColUint64:
				switch p.Value.Kind {
				case TemplateV1PatchValueUint64:
				case TemplateV1PatchValueInt64:
					if p.Value.Int64 < 0 {
						return fmt.Errorf("collections: row_schema column %q requires non-negative uint64", col.Name)
					}
				case TemplateV1PatchValueJSONNumber:
					if _, err := strconv.ParseUint(p.Value.Str, 10, 64); err != nil {
						return fmt.Errorf("collections: row_schema column %q requires uint64", col.Name)
					}
				default:
					return fmt.Errorf("collections: row_schema column %q requires uint64", col.Name)
				}
			case RowColFloat64:
				switch p.Value.Kind {
				case TemplateV1PatchValueInt64, TemplateV1PatchValueUint64:
				case TemplateV1PatchValueFloat64:
					if math.IsNaN(p.Value.Float64) || math.IsInf(p.Value.Float64, 0) {
						return fmt.Errorf("collections: row_schema column %q float64 must be finite", col.Name)
					}
				case TemplateV1PatchValueJSONNumber:
					f, err := strconv.ParseFloat(p.Value.Str, 64)
					if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
						return fmt.Errorf("collections: row_schema column %q requires finite float64", col.Name)
					}
				default:
					return fmt.Errorf("collections: row_schema column %q requires float64", col.Name)
				}
			case RowColBool:
				if p.Value.Kind != TemplateV1PatchValueBool {
					return fmt.Errorf("collections: row_schema column %q requires bool", col.Name)
				}
			case RowColString:
				if p.Value.Kind != TemplateV1PatchValueString {
					return fmt.Errorf("collections: row_schema column %q requires string", col.Name)
				}
			case RowColBytes:
				switch p.Value.Kind {
				case TemplateV1PatchValueBytes:
				case TemplateV1PatchValueString:
					if _, err := base64.StdEncoding.DecodeString(p.Value.Str); err != nil {
						return fmt.Errorf("collections: row_schema column %q requires bytes or valid base64 string: %w", col.Name, err)
					}
				default:
					return fmt.Errorf("collections: row_schema column %q requires bytes", col.Name)
				}
			case RowColFloat32Vector:
				switch p.Value.Kind {
				case TemplateV1PatchValueFloat32Vector:
					if len(p.Value.Float32Vector) == 0 {
						return fmt.Errorf("collections: row_schema column %q float32_vector cannot be empty", col.Name)
					}
					for i, elem := range p.Value.Float32Vector {
						f := float64(elem)
						if math.IsNaN(f) || math.IsInf(f, 0) {
							return fmt.Errorf("collections: row_schema column %q float32_vector[%d] must be finite", col.Name, i)
						}
					}
				case TemplateV1PatchValueRawJSON:
					if err := validateRawJSONFloat32Vector(p.Value.RawJSON); err != nil {
						return fmt.Errorf("collections: row_schema column %q: %w", col.Name, err)
					}
				default:
					return fmt.Errorf("collections: row_schema column %q requires float32_vector", col.Name)
				}
			case RowColJSON:
				if p.Value.Kind == TemplateV1PatchValueRawJSON {
					trimmed := bytes.TrimSpace(p.Value.RawJSON)
					if len(trimmed) == 0 || !json.Valid(trimmed) {
						return fmt.Errorf("collections: row_schema column %q has invalid JSON payload", col.Name)
					}
					if bytes.Equal(trimmed, []byte("null")) && !col.Nullable {
						return fmt.Errorf("collections: row_schema column %q is NOT NULL", col.Name)
					}
				}
			}
		}
	}
	return nil
}

func validateDocumentMutationAgainstRowSchema(mut DocumentMutation, schema *RowSchema) error {
	if schema == nil {
		return nil
	}
	colByName := make(map[string]RowColumnDef, len(schema.Columns))
	for _, col := range schema.Columns {
		colByName[col.Name] = col
	}
	checkPath := func(path string) (RowColumnDef, bool, error) {
		if dot := strings.IndexByte(path, '.'); dot >= 0 {
			top := path[:dot]
			col, ok := colByName[top]
			if !ok {
				return RowColumnDef{}, false, fmt.Errorf("collections: row_schema unknown column %q", top)
			}
			if col.Type != RowColJSON {
				return RowColumnDef{}, false, fmt.Errorf("collections: row_schema nested path %q only allowed on json columns", path)
			}
			return col, true, nil
		}
		col, ok := colByName[path]
		if !ok {
			return RowColumnDef{}, false, fmt.Errorf("collections: row_schema unknown column %q", path)
		}
		return col, false, nil
	}
	for _, op := range mut.Ops {
		if op.Op == FieldOpRename {
			return errors.New("collections: row_schema does not allow $rename")
		}
		col, nested, err := checkPath(op.Path)
		if err != nil {
			return err
		}
		if nested {
			continue
		}
		switch op.Op {
		case FieldOpUnset:
			if !col.Nullable {
				return fmt.Errorf("collections: row_schema cannot unset NOT NULL column %q", col.Name)
			}
		case FieldOpCurrentDate:
			if op.CurrentDateTimestamp {
				if col.Type != RowColJSON {
					return fmt.Errorf("collections: row_schema $currentDate timestamp not allowed on %s column %q", col.Type, col.Name)
				}
			} else if col.Type != RowColString && col.Type != RowColJSON {
				return fmt.Errorf("collections: row_schema $currentDate not allowed on %s column %q", col.Type, col.Name)
			}
		case FieldOpSet, FieldOpSetOnInsert, FieldOpMin, FieldOpMax:
			if op.Value.Kind == FieldValueNull {
				if !col.Nullable {
					return fmt.Errorf("collections: row_schema column %q is NOT NULL", col.Name)
				}
				continue
			}
			switch col.Type {
			case RowColInt64:
				if op.Value.Kind != FieldValueInt64 && op.Value.Kind != FieldValueInt32 {
					return fmt.Errorf("collections: row_schema column %q requires int64", col.Name)
				}
			case RowColUint64:
				if (op.Value.Kind != FieldValueInt64 && op.Value.Kind != FieldValueInt32) || op.Value.Int64 < 0 {
					return fmt.Errorf("collections: row_schema column %q requires non-negative uint64", col.Name)
				}
			case RowColFloat64:
				switch op.Value.Kind {
				case FieldValueInt64, FieldValueInt32:
				case FieldValueFloat64:
					if math.IsNaN(op.Value.Float64) || math.IsInf(op.Value.Float64, 0) {
						return fmt.Errorf("collections: row_schema column %q float64 must be finite", col.Name)
					}
				default:
					return fmt.Errorf("collections: row_schema column %q requires float64", col.Name)
				}
			case RowColBool:
				if op.Value.Kind != FieldValueBool {
					return fmt.Errorf("collections: row_schema column %q requires bool", col.Name)
				}
			case RowColString:
				if op.Value.Kind != FieldValueString {
					return fmt.Errorf("collections: row_schema column %q requires string", col.Name)
				}
			case RowColBytes:
				switch op.Value.Kind {
				case FieldValueBytes:
				case FieldValueString:
					if _, err := base64.StdEncoding.DecodeString(op.Value.Str); err != nil {
						return fmt.Errorf("collections: row_schema column %q requires bytes or valid base64 string: %w", col.Name, err)
					}
				default:
					return fmt.Errorf("collections: row_schema column %q requires bytes", col.Name)
				}
			case RowColFloat32Vector:
				if op.Value.Kind != FieldValueRawJSON {
					return fmt.Errorf("collections: row_schema column %q requires float32_vector", col.Name)
				}
				if err := validateRawJSONFloat32Vector(op.Value.Bytes); err != nil {
					return fmt.Errorf("collections: row_schema column %q: %w", col.Name, err)
				}
			case RowColJSON:
				if op.Value.Kind == FieldValueRawJSON {
					trimmed := bytes.TrimSpace(op.Value.Bytes)
					if len(trimmed) == 0 || !json.Valid(trimmed) {
						return fmt.Errorf("collections: row_schema column %q has invalid JSON payload", col.Name)
					}
					if bytes.Equal(trimmed, []byte("null")) && !col.Nullable {
						return fmt.Errorf("collections: row_schema column %q is NOT NULL", col.Name)
					}
				}
			}
		case FieldOpInc, FieldOpMul:
			switch col.Type {
			case RowColInt64:
				if op.Value.Kind != FieldValueInt64 && op.Value.Kind != FieldValueInt32 {
					return fmt.Errorf("collections: row_schema numeric op on int64 column %q requires integer operand", col.Name)
				}
			case RowColUint64:
				if op.Value.Kind != FieldValueInt64 && op.Value.Kind != FieldValueInt32 {
					return fmt.Errorf("collections: row_schema numeric op on uint64 column %q requires integer operand", col.Name)
				}
				if op.Op == FieldOpMul && op.Value.Int64 < 0 {
					return fmt.Errorf("collections: row_schema $mul on uint64 column %q requires non-negative integer operand", col.Name)
				}
			case RowColFloat64:
				switch op.Value.Kind {
				case FieldValueInt64, FieldValueInt32:
				case FieldValueFloat64:
					if math.IsNaN(op.Value.Float64) || math.IsInf(op.Value.Float64, 0) {
						return fmt.Errorf("collections: row_schema column %q float64 must be finite", col.Name)
					}
				default:
					return fmt.Errorf("collections: row_schema numeric op on float64 column %q requires numeric operand", col.Name)
				}
			default:
				return fmt.Errorf("collections: row_schema numeric op not allowed on %s column %q", col.Type, col.Name)
			}
		case FieldOpPush, FieldOpAddToSet, FieldOpPop, FieldOpPull, FieldOpPullAll:
			if col.Type != RowColJSON {
				return fmt.Errorf("collections: row_schema array op not allowed on %s column %q", col.Type, col.Name)
			}
		}
	}
	return nil
}

// canonicalizeRowSchemaBytesSlots rewrites any base64-encoded templateV1KindString
// slot belonging to a RowColBytes column into canonical templateV1KindBytes so
// stored documents and secondary/unique index keys are identical regardless of
// whether rows were inserted via InsertRowBatch or JSON/template-v1 APIs.
func canonicalizeRowSchemaBytesSlots(root templateV1ObjectRef, slotToCol []int, compiled *compiledRowSchema, fieldValues []byte, resolver templateV1Resolver) ([]byte, error) {
	fieldCount := len(slotToCol)
	var offsets []int
	if root.slotted && fieldCount > 1 {
		offsets = make([]int, fieldCount-1)
	}
	valBuf := make([]byte, 0, len(fieldValues))
	pos := 0
	for slotIdx, colIdx := range slotToCol {
		if root.slotted && slotIdx > 0 {
			offsets[slotIdx-1] = len(valBuf)
		}
		start := pos
		col := compiled.schema.Columns[colIdx]
		if start < len(fieldValues) && rowSchemaSlotNeedsCanonicalize(col.Type, fieldValues[start]) {
			kind := fieldValues[start]
			switch col.Type {
			case RowColBytes:
				pos++
				n, err := readTemplateV1Uvarint(fieldValues, &pos)
				if err != nil || n > uint64(len(fieldValues)-pos) {
					return nil, errors.New("malformed template-v1 base64 bytes string")
				}
				b64 := fieldValues[pos : pos+int(n)]
				pos += int(n)
				decoded := make([]byte, base64.StdEncoding.DecodedLen(len(b64)))
				decN, err := base64.StdEncoding.Decode(decoded, b64)
				if err != nil {
					return nil, fmt.Errorf("column %q invalid base64: %w", col.Name, err)
				}
				valBuf = append(valBuf, templateV1KindBytes)
				valBuf = appendTemplateV1Uvarint(valBuf, uint64(decN))
				valBuf = append(valBuf, decoded[:decN]...)
				continue
			case RowColInt64:
				var iv int64
				switch kind {
				case templateV1KindJSONNumber:
					pos++
					nb, err := readTemplateV1JSONNumberBytes(fieldValues, &pos)
					if err != nil {
						return nil, err
					}
					parsed, ok := parseInt64Bytes(nb)
					if !ok {
						return nil, fmt.Errorf("column %q value %q is not a valid int64", col.Name, string(nb))
					}
					iv = parsed
				case templateV1KindFloat64:
					if len(fieldValues)-start < 9 {
						return nil, errors.New("malformed template-v1 float64")
					}
					f := math.Float64frombits(binary.BigEndian.Uint64(fieldValues[start+1 : start+9]))
					pos = start + 9
					parsed, err := exactFloat64AsInt64(f)
					if err != nil {
						return nil, fmt.Errorf("column %q: %w", col.Name, err)
					}
					iv = parsed
				}
				var buf [9]byte
				buf[0] = templateV1KindInt64
				binary.LittleEndian.PutUint64(buf[1:], uint64(iv))
				valBuf = append(valBuf, buf[:]...)
				continue
			case RowColUint64:
				var uv uint64
				switch kind {
				case templateV1KindJSONNumber:
					pos++
					nb, err := readTemplateV1JSONNumberBytes(fieldValues, &pos)
					if err != nil {
						return nil, err
					}
					parsed, err := strconv.ParseUint(string(nb), 10, 64)
					if err != nil {
						return nil, fmt.Errorf("column %q value %q is not a valid uint64", col.Name, string(nb))
					}
					uv = parsed
				case templateV1KindInt64:
					if len(fieldValues)-start < 9 {
						return nil, errors.New("malformed template-v1 int64")
					}
					iv := int64(binary.LittleEndian.Uint64(fieldValues[start+1 : start+9]))
					pos = start + 9
					if iv < 0 {
						return nil, fmt.Errorf("column %q negative int64 %d out of uint64 range", col.Name, iv)
					}
					uv = uint64(iv)
				case templateV1KindFloat64:
					if len(fieldValues)-start < 9 {
						return nil, errors.New("malformed template-v1 float64")
					}
					f := math.Float64frombits(binary.BigEndian.Uint64(fieldValues[start+1 : start+9]))
					pos = start + 9
					parsed, err := exactFloat64AsUint64(f)
					if err != nil {
						return nil, fmt.Errorf("column %q: %w", col.Name, err)
					}
					uv = parsed
				}
				var buf [9]byte
				buf[0] = templateV1KindUint64
				binary.LittleEndian.PutUint64(buf[1:], uv)
				valBuf = append(valBuf, buf[:]...)
				continue
			}
		}
		if err := skipTemplateV1Value(fieldValues, &pos, resolver); err != nil {
			return nil, err
		}
		valBuf = append(valBuf, fieldValues[start:pos]...)
	}
	out := make([]byte, 0, len(templateV1StoredMagic)+16+len(valBuf))
	out = append(out, templateV1StoredMagic...)
	if root.slotted {
		out = append(out, td1sSlottedRootSentinel)
		out = appendTemplateV1Uvarint(out, root.templateID)
		out = td1sAppendSlottedPayload(out, fieldCount, offsets, valBuf)
	} else {
		out = appendTemplateV1Uvarint(out, root.templateID)
		out = append(out, valBuf...)
	}
	return out, nil
}

func rowSchemaPatchNeedsCanonicalize(colType RowColumnType, v TemplateV1PatchValue) bool {
	switch colType {
	case RowColBytes:
		return v.Kind == TemplateV1PatchValueString
	case RowColInt64:
		return v.Kind == TemplateV1PatchValueJSONNumber || v.Kind == TemplateV1PatchValueFloat64
	case RowColUint64:
		return v.Kind == TemplateV1PatchValueJSONNumber || v.Kind == TemplateV1PatchValueFloat64 || v.Kind == TemplateV1PatchValueInt64
	default:
		return false
	}
}

// canonicalizeRowSchemaBytesPatches rewrites validated $set patches targeting
// RowColBytes (base64 strings) and RowColInt64/RowColUint64 (JSON numbers,
// exact floats, signed ints) to native PatchSetBytes/PatchSetInt64/PatchSetUint64
// so native template-v1 splices always store and index canonical TD1D values.
func canonicalizeRowSchemaBytesPatches(patches []TemplateV1FieldPatch, schema *RowSchema) ([]TemplateV1FieldPatch, error) {
	if schema == nil || len(patches) == 0 {
		return patches, nil
	}
	needsClone := false
	for i := range patches {
		p := patches[i]
		if p.Op != TemplateV1PatchSet {
			continue
		}
		var inlineSegs [8]string
		segs, _, segErr := splitPatchPathZeroAlloc(p.Path, &inlineSegs)
		if segErr != nil || len(segs) != 1 {
			continue
		}
		colName := segs[0]
		for _, col := range schema.Columns {
			if col.Name == colName && rowSchemaPatchNeedsCanonicalize(col.Type, p.Value) {
				needsClone = true
				break
			}
		}
		if needsClone {
			break
		}
	}
	if !needsClone {
		return patches, nil
	}
	out := make([]TemplateV1FieldPatch, len(patches))
	copy(out, patches)
	for i := range out {
		p := out[i]
		if p.Op != TemplateV1PatchSet {
			continue
		}
		var colType RowColumnType
		matched := false
		var inlineSegs [8]string
		segs, _, segErr := splitPatchPathZeroAlloc(p.Path, &inlineSegs)
		if segErr != nil || len(segs) != 1 {
			continue
		}
		colName := segs[0]
		for _, col := range schema.Columns {
			if col.Name == colName && rowSchemaPatchNeedsCanonicalize(col.Type, p.Value) {
				colType = col.Type
				matched = true
				break
			}
		}
		if !matched {
			continue
		}
		switch colType {
		case RowColBytes:
			decoded, err := base64.StdEncoding.DecodeString(p.Value.Str)
			if err != nil {
				return nil, fmt.Errorf("collections: row_schema patch column %q invalid base64: %w", p.Path, err)
			}
			out[i] = PatchSetBytes(p.Path, decoded)
		case RowColInt64:
			switch p.Value.Kind {
			case TemplateV1PatchValueJSONNumber:
				if !isValidTemplateV1JSONNumber(p.Value.Str) {
					return nil, fmt.Errorf("collections: row_schema patch column %q invalid JSON number %q", p.Path, p.Value.Str)
				}
				iv, ok := parseInt64Bytes([]byte(p.Value.Str))
				if !ok {
					iv, ok = exactJSONNumberInt64([]byte(p.Value.Str))
				}
				if !ok {
					return nil, fmt.Errorf("collections: row_schema patch column %q invalid int64 %q", p.Path, p.Value.Str)
				}
				out[i] = PatchSetInt64(p.Path, iv)
			case TemplateV1PatchValueFloat64:
				iv, err := exactFloat64AsInt64(p.Value.Float64)
				if err != nil {
					return nil, fmt.Errorf("collections: row_schema patch column %q: %w", p.Path, err)
				}
				out[i] = PatchSetInt64(p.Path, iv)
			}
		case RowColUint64:
			switch p.Value.Kind {
			case TemplateV1PatchValueJSONNumber:
				if !isValidTemplateV1JSONNumber(p.Value.Str) {
					return nil, fmt.Errorf("collections: row_schema patch column %q invalid JSON number %q", p.Path, p.Value.Str)
				}
				uv, err := strconv.ParseUint(p.Value.Str, 10, 64)
				if err != nil {
					var ok bool
					uv, ok = exactJSONNumberUint64([]byte(p.Value.Str))
					if !ok {
						return nil, fmt.Errorf("collections: row_schema patch column %q invalid uint64 %q", p.Path, p.Value.Str)
					}
				}
				out[i] = PatchSetUint64(p.Path, uv)
			case TemplateV1PatchValueInt64:
				if p.Value.Int64 < 0 {
					return nil, fmt.Errorf("collections: row_schema patch column %q negative int64 %d out of uint64 range", p.Path, p.Value.Int64)
				}
				out[i] = PatchSetUint64(p.Path, uint64(p.Value.Int64))
			case TemplateV1PatchValueFloat64:
				uv, err := exactFloat64AsUint64(p.Value.Float64)
				if err != nil {
					return nil, fmt.Errorf("collections: row_schema patch column %q: %w", p.Path, err)
				}
				out[i] = PatchSetUint64(p.Path, uv)
			}
		}
	}
	return out, nil
}

func rowSchemaSlotNeedsCanonicalize(colType RowColumnType, kind byte) bool {
	switch colType {
	case RowColBytes:
		return kind == templateV1KindString
	case RowColInt64:
		return kind == templateV1KindJSONNumber || kind == templateV1KindFloat64
	case RowColUint64:
		return kind == templateV1KindJSONNumber || kind == templateV1KindFloat64 || kind == templateV1KindInt64
	default:
		return false
	}
}
