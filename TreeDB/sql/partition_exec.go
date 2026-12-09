package sql

import (
	"context"
	"database/sql/driver"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/fnv"
	"math"
	"sort"
	"strings"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/query"
)

func lookupPartitionedParent(mgr *collections.CollectionManager, table string) (*TablePartitionMeta, bool, error) {
	meta, ok, err := LookupTablePartitionMeta(mgr, table)
	if err != nil || !ok || meta == nil || meta.Spec == nil {
		return nil, false, err
	}
	return meta, true, nil
}

func isPartitionedParentTable(mgr *collections.CollectionManager, table string) bool {
	_, ok, err := lookupPartitionedParent(mgr, table)
	return err == nil && ok
}

func selectInvolvesPartitionedParent(mgr *collections.CollectionManager, sel *SelectStmt) (bool, error) {
	if sel == nil {
		return false, nil
	}
	if sel.From.Name != "" {
		if _, ok, err := lookupPartitionedParent(mgr, sel.From.Name); err != nil {
			return false, err
		} else if ok {
			return true, nil
		}
	}
	if sel.Join != nil && sel.Join.Table != "" {
		if _, ok, err := lookupPartitionedParent(mgr, sel.Join.Table); err != nil {
			return false, err
		} else if ok {
			return true, nil
		}
	}
	return false, nil
}

func rejectSubPartitioning(mgr *collections.CollectionManager, parentMeta *TablePartitionMeta) error {
	if parentMeta == nil {
		return nil
	}
	for _, child := range parentMeta.Children {
		cMeta, ok, err := LookupTablePartitionMeta(mgr, child.Name)
		if err != nil {
			return err
		}
		if ok && cMeta != nil && cMeta.Spec != nil {
			return fmt.Errorf("%w: multi-level sub-partitioning on %q is not supported", ErrUnsupportedSQL, child.Name)
		}
	}
	return nil
}

func rowValueToPartitionDatum(rv collections.RowValue, colType collections.RowColumnType) (PartitionBoundDatum, error) {
	if rv.IsNull {
		return PartitionBoundDatum{Kind: PartitionBoundNull}, nil
	}
	switch colType {
	case collections.RowColInt64:
		return PartitionBoundDatum{Kind: PartitionBoundValue, ValueType: "INT", IntVal: rv.Int64}, nil
	case collections.RowColUint64:
		return PartitionBoundDatum{Kind: PartitionBoundValue, ValueType: "UINT", UintVal: rv.Uint64}, nil
	case collections.RowColFloat64:
		return PartitionBoundDatum{Kind: PartitionBoundValue, ValueType: "FLOAT", FloatVal: rv.Float64}, nil
	case collections.RowColBool:
		return PartitionBoundDatum{Kind: PartitionBoundValue, ValueType: "BOOL", BoolVal: rv.Bool}, nil
	case collections.RowColString:
		return PartitionBoundDatum{Kind: PartitionBoundValue, ValueType: "STRING", StrVal: rv.String}, nil
	case collections.RowColBytes:
		return PartitionBoundDatum{Kind: PartitionBoundValue, ValueType: "STRING", StrVal: string(rv.Bytes)}, nil
	default:
		return PartitionBoundDatum{}, fmt.Errorf("%w: unsupported partition key column type %q", ErrUnsupportedSQL, colType)
	}
}

func queryValueToPartitionDatum(v query.Value, colName string, colType collections.RowColumnType) (PartitionBoundDatum, error) {
	switch v.Kind {
	case query.KindNull:
		return PartitionBoundDatum{Kind: PartitionBoundNull}, nil
	case query.KindInt64:
		return coercePartitionBoundDatum(PartitionBoundDatum{Kind: PartitionBoundValue, ValueType: "INT", IntVal: v.I64}, colName, colType)
	case query.KindUint64:
		return coercePartitionBoundDatum(PartitionBoundDatum{Kind: PartitionBoundValue, ValueType: "UINT", UintVal: v.U64}, colName, colType)
	case query.KindFloat64:
		return coercePartitionBoundDatum(PartitionBoundDatum{Kind: PartitionBoundValue, ValueType: "FLOAT", FloatVal: v.F64}, colName, colType)
	case query.KindBool:
		return coercePartitionBoundDatum(PartitionBoundDatum{Kind: PartitionBoundValue, ValueType: "BOOL", BoolVal: v.Bool}, colName, colType)
	case query.KindString:
		return coercePartitionBoundDatum(PartitionBoundDatum{Kind: PartitionBoundValue, ValueType: "STRING", StrVal: v.AsString()}, colName, colType)
	case query.KindBytes:
		return coercePartitionBoundDatum(PartitionBoundDatum{Kind: PartitionBoundValue, ValueType: "STRING", StrVal: string(v.Bytes)}, colName, colType)
	default:
		return PartitionBoundDatum{}, fmt.Errorf("%w: unsupported partition key value kind %v", ErrUnsupportedSQL, v.Kind)
	}
}

func hashPartitionTuple(datums []PartitionBoundDatum, colTypes []collections.RowColumnType) uint64 {
	h := fnv.New64a()
	var buf [8]byte
	for i, d := range datums {
		if d.Kind == PartitionBoundNull {
			_, _ = h.Write([]byte{0})
			continue
		}
		_, _ = h.Write([]byte{1})
		switch colTypes[i] {
		case collections.RowColInt64:
			binary.LittleEndian.PutUint64(buf[:], uint64(d.IntVal))
			_, _ = h.Write(buf[:])
		case collections.RowColUint64:
			binary.LittleEndian.PutUint64(buf[:], d.UintVal)
			_, _ = h.Write(buf[:])
		case collections.RowColFloat64:
			f := d.FloatVal
			if f == 0 {
				f = 0 // normalize -0.0 to +0.0
			}
			binary.LittleEndian.PutUint64(buf[:], math.Float64bits(f))
			_, _ = h.Write(buf[:])
		case collections.RowColBool:
			if d.BoolVal {
				_, _ = h.Write([]byte{1})
			} else {
				_, _ = h.Write([]byte{0})
			}
		default:
			binary.LittleEndian.PutUint64(buf[:], uint64(len(d.StrVal)))
			_, _ = h.Write(buf[:])
			_, _ = h.Write([]byte(d.StrVal))
		}
	}
	return h.Sum64()
}

func matchNonDefaultPartitionBound(spec *PartitionSpec, bound PartitionBoundSpec, keyDatums []PartitionBoundDatum, colTypes []collections.RowColumnType) bool {
	if bound.IsDefault {
		return false
	}
	switch spec.Strategy {
	case PartitionStrategyRange:
		for _, d := range keyDatums {
			if d.Kind == PartitionBoundNull {
				return false
			}
		}
		return compareRangeTuples(keyDatums, bound.From, colTypes) >= 0 &&
			compareRangeTuples(keyDatums, bound.To, colTypes) < 0

	case PartitionStrategyList:
		if len(keyDatums) != 1 {
			return false
		}
		for _, lv := range bound.ListValues {
			if comparePartitionDatum(keyDatums[0], lv, colTypes[0]) == 0 {
				return true
			}
		}
		return false

	case PartitionStrategyHash:
		if bound.Modulus <= 0 {
			return false
		}
		h := hashPartitionTuple(keyDatums, colTypes)
		return int64(h%uint64(bound.Modulus)) == bound.Remainder
	}
	return false
}

func routeRowToPartition(parentMeta *TablePartitionMeta, keyDatums []PartitionBoundDatum, colTypes []collections.RowColumnType) (string, bool) {
	var defaultChild string
	for _, c := range parentMeta.Children {
		if c.Bound.IsDefault {
			defaultChild = c.Name
			continue
		}
		if matchNonDefaultPartitionBound(parentMeta.Spec, c.Bound, keyDatums, colTypes) {
			return c.Name, true
		}
	}
	if defaultChild != "" {
		return defaultChild, true
	}
	return "", false
}

// --- Partition Pruning ---

func matchIdentColumn(e Expr, colName, tableName, tableAlias string) bool {
	id, ok := e.(*IdentExpr)
	if !ok {
		return false
	}
	if len(id.Parts) == 1 {
		return id.Parts[0] == colName
	}
	if len(id.Parts) == 2 && id.Parts[1] == colName {
		q := id.Parts[0]
		return q == tableName || (tableAlias != "" && q == tableAlias) || q == bareTableQualifier(tableName)
	}
	return false
}

func evalConstPartitionDatum(e Expr, params []ParamValue, colName string, colType collections.RowColumnType) (PartitionBoundDatum, bool) {
	if e == nil {
		return PartitionBoundDatum{}, false
	}
	// Only evaluate pure constant expressions (no column references / subqueries).
	v, err := evalDMLExpr(e, params)
	if err != nil {
		return PartitionBoundDatum{}, false
	}
	// Avoid lossy numeric coercion that could round a pruning boundary and drop
	// matching rows (e.g. int64 > 2^53 coerced to float64, or fractional float
	// coerced to int64, or NaN).
	switch colType {
	case collections.RowColFloat64:
		switch v.Kind {
		case query.KindInt64:
			if int64(float64(v.I64)) != v.I64 {
				return PartitionBoundDatum{}, false
			}
		case query.KindUint64:
			if uint64(float64(v.U64)) != v.U64 {
				return PartitionBoundDatum{}, false
			}
		case query.KindFloat64:
			if math.IsNaN(v.F64) {
				return PartitionBoundDatum{}, false
			}
		}
	case collections.RowColInt64, collections.RowColUint64:
		if v.Kind == query.KindFloat64 {
			return PartitionBoundDatum{}, false
		}
	}
	d, err := queryValueToPartitionDatum(v, colName, colType)
	if err != nil {
		return PartitionBoundDatum{}, false
	}
	return d, true
}

func flipCompareOp(op query.BinaryOp) (query.BinaryOp, bool) {
	switch op {
	case query.OpEq:
		return query.OpEq, true
	case query.OpLt:
		return query.OpGt, true
	case query.OpLte:
		return query.OpGte, true
	case query.OpGt:
		return query.OpLt, true
	case query.OpGte:
		return query.OpLte, true
	default:
		return 0, false
	}
}

func prunePartitions(
	parentMeta *TablePartitionMeta,
	colTypes []collections.RowColumnType,
	tableName, tableAlias string,
	where Expr,
	params []ParamValue,
) []PartitionChildEntry {
	if parentMeta == nil || parentMeta.Spec == nil || where == nil || len(parentMeta.Children) == 0 {
		return parentMeta.Children
	}
	spec := parentMeta.Spec
	conjuncts := splitAndConjuncts(where)
	nCols := len(spec.Columns)

	// Extract exact equality / IS NULL values per partition key column,
	// plus IN-lists and range bounds on column 0.
	eqVals := make([]PartitionBoundDatum, nCols)
	hasEq := make([]bool, nCols)
	var (
		col0InVals   []PartitionBoundDatum
		hasCol0In    bool
		hasLo, hasHi bool
		hiInc        bool
		loVal, hiVal PartitionBoundDatum
		col0IsNull   bool
	)

	tightenLo := func(d PartitionBoundDatum) {
		if d.Kind == PartitionBoundNull {
			return
		}
		if !hasLo {
			hasLo, loVal = true, d
			return
		}
		if comparePartitionDatum(d, loVal, colTypes[0]) > 0 {
			loVal = d
		}
	}
	tightenHi := func(d PartitionBoundDatum, incl bool) {
		if d.Kind == PartitionBoundNull {
			return
		}
		if !hasHi {
			hasHi, hiVal, hiInc = true, d, incl
			return
		}
		c := comparePartitionDatum(d, hiVal, colTypes[0])
		if c < 0 || (c == 0 && !incl) {
			hiVal, hiInc = d, incl
		}
	}

	for _, conj := range conjuncts {
		switch e := conj.(type) {
		case *UnaryExpr:
			if e.Op == query.OpIsNull {
				for ci, colName := range spec.Columns {
					if matchIdentColumn(e.Child, colName, tableName, tableAlias) {
						hasEq[ci] = true
						eqVals[ci] = PartitionBoundDatum{Kind: PartitionBoundNull}
						if ci == 0 {
							col0IsNull = true
						}
					}
				}
			}
		case *BinaryExpr:
			op := e.Op
			colExpr, valExpr := e.Left, e.Right
			matchedCol := -1
			for ci, colName := range spec.Columns {
				if matchIdentColumn(colExpr, colName, tableName, tableAlias) {
					matchedCol = ci
					break
				}
			}
			if matchedCol < 0 {
				if flipped, ok := flipCompareOp(op); ok {
					for ci, colName := range spec.Columns {
						if matchIdentColumn(e.Right, colName, tableName, tableAlias) {
							matchedCol = ci
							op = flipped
							valExpr = e.Left
							break
						}
					}
				}
			}
			if matchedCol < 0 {
				continue
			}
			d, ok := evalConstPartitionDatum(valExpr, params, spec.Columns[matchedCol], colTypes[matchedCol])
			if !ok || d.Kind == PartitionBoundNull {
				continue
			}
			switch op {
			case query.OpEq:
				hasEq[matchedCol] = true
				eqVals[matchedCol] = d
				if matchedCol == 0 {
					tightenLo(d)
					tightenHi(d, true)
				}
			case query.OpGte:
				if matchedCol == 0 {
					tightenLo(d)
				}
			case query.OpGt:
				if matchedCol == 0 {
					tightenLo(d)
				}
			case query.OpLte:
				if matchedCol == 0 {
					tightenHi(d, true)
				}
			case query.OpLt:
				if matchedCol == 0 {
					tightenHi(d, false)
				}
			}
		case *BetweenExpr:
			if e.Negated || !matchIdentColumn(e.Child, spec.Columns[0], tableName, tableAlias) {
				continue
			}
			lo, ok1 := evalConstPartitionDatum(e.Low, params, spec.Columns[0], colTypes[0])
			hi, ok2 := evalConstPartitionDatum(e.High, params, spec.Columns[0], colTypes[0])
			if ok1 && ok2 && lo.Kind != PartitionBoundNull && hi.Kind != PartitionBoundNull {
				tightenLo(lo)
				tightenHi(hi, true)
			}
		case *InExpr:
			if e.Negated || nCols != 1 || !matchIdentColumn(e.Child, spec.Columns[0], tableName, tableAlias) {
				continue
			}
			vals := make([]PartitionBoundDatum, 0, len(e.List))
			allConst := true
			for _, item := range e.List {
				d, ok := evalConstPartitionDatum(item, params, spec.Columns[0], colTypes[0])
				if !ok {
					allConst = false
					break
				}
				if d.Kind != PartitionBoundNull {
					vals = append(vals, d)
				}
			}
			if allConst && len(vals) > 0 && !hasCol0In {
				col0InVals = vals
				hasCol0In = true
			}
		}
	}

	// Exact tuple match (all partition columns constrained by = or IS NULL).
	allEq := true
	for _, ok := range hasEq {
		if !ok {
			allEq = false
			break
		}
	}
	if allEq {
		name, ok := routeRowToPartition(parentMeta, eqVals, colTypes)
		if !ok {
			return nil
		}
		for _, c := range parentMeta.Children {
			if c.Name == name {
				return []PartitionChildEntry{c}
			}
		}
		return nil
	}

	// Single-column IN-list pruning (LIST, HASH, or RANGE).
	if hasCol0In && nCols == 1 {
		keep := make(map[string]bool, len(col0InVals))
		for _, v := range col0InVals {
			if name, ok := routeRowToPartition(parentMeta, []PartitionBoundDatum{v}, colTypes); ok {
				keep[name] = true
			}
		}
		out := make([]PartitionChildEntry, 0, len(keep))
		for _, c := range parentMeta.Children {
			if keep[c.Name] {
				out = append(out, c)
			}
		}
		return out
	}

	// RANGE bound pruning on column 0.
	if spec.Strategy == PartitionStrategyRange {
		if col0IsNull {
			var out []PartitionChildEntry
			for _, c := range parentMeta.Children {
				if c.Bound.IsDefault {
					out = append(out, c)
				}
			}
			return out
		}
		if hasLo || hasHi {
			out := make([]PartitionChildEntry, 0, len(parentMeta.Children))
			for _, c := range parentMeta.Children {
				if c.Bound.IsDefault {
					out = append(out, c)
					continue
				}
				if hasLo {
					cmpToLo := comparePartitionDatum(c.Bound.To[0], loVal, colTypes[0])
					if nCols == 1 {
						if cmpToLo <= 0 {
							continue
						}
					} else if cmpToLo < 0 {
						continue
					}
				}
				if hasHi {
					cmpFromHi := comparePartitionDatum(c.Bound.From[0], hiVal, colTypes[0])
					if nCols == 1 {
						if (hiInc && cmpFromHi > 0) || (!hiInc && cmpFromHi >= 0) {
							continue
						}
					} else if cmpFromHi > 0 {
						continue
					}
				}
				out = append(out, c)
			}
			return out
		}
	}

	return parentMeta.Children
}

// --- SELECT Expansion ---

func buildEmptyPartitionParentMemTable(meta collections.CollectionMeta, name, alias string) *memTable {
	schemaColNames := collectionDeclaredColumnNames(meta)
	if len(schemaColNames) == 0 {
		tbl := newMemTable([]string{"_id", "_doc"})
		return tbl.cloneWithAlias(alias, name)
	}
	hasID, hasDoc := false, false
	for _, cn := range schemaColNames {
		if cn == "_id" {
			hasID = true
		} else if cn == "_doc" {
			hasDoc = true
		}
	}
	cols := make([]string, 0, len(schemaColNames)+2)
	if !hasID {
		cols = append(cols, "_id")
	}
	cols = append(cols, schemaColNames...)
	docColIdx := -1
	if !hasDoc {
		docColIdx = len(cols)
		cols = append(cols, "_doc")
	}
	tbl := newMemTable(cols)
	if docColIdx >= 0 {
		tbl.hidden = make([]bool, len(cols))
		tbl.hidden[docColIdx] = true
	}
	markMemTablePGArrayCols(tbl, meta.Options.RowSchema)
	return tbl.cloneWithAlias(alias, name)
}

func (ec *extendedExecCtx) loadPartitionedTableSource(
	parentCol *collections.Collection,
	partMeta *TablePartitionMeta,
	name, alias string,
	where Expr,
) (*memTable, error) {
	if err := rejectSubPartitioning(ec.mgr, partMeta); err != nil {
		return nil, err
	}
	parentMeta := parentCol.Meta()
	base := buildEmptyPartitionParentMemTable(parentMeta, name, alias)
	base.databaseName = DatabaseNameFromContext(ec.ctx)
	base.sessionLookup = SessionParamLookupFromContext(ec.ctx)

	children := partMeta.Children
	if where != nil && len(children) > 0 {
		colTypes, err := partitionKeyColumnTypes(partMeta.Spec, parentMeta)
		if err != nil {
			return nil, err
		}
		children = prunePartitions(partMeta, colTypes, name, alias, where, ec.params)
	}
	for _, child := range children {
		if err := ec.ctx.Err(); err != nil {
			return nil, err
		}
		childCol, err := ec.mgr.OpenCollection(child.Name)
		if err != nil {
			if errors.Is(err, collections.ErrCollectionNotFound) && ec.loadTable != nil {
				childTbl, lErr := ec.loadTable(ec.ctx, nil, child.Name, alias, ec.budget)
				if lErr != nil {
					return nil, lErr
				}
				if err := appendAlignedMemTableRows(base, childTbl, ec.budget); err != nil {
					return nil, err
				}
				continue
			}
			return nil, err
		}
		var childTbl *memTable
		if ec.loadTable != nil {
			childTbl, err = ec.loadTable(ec.ctx, childCol, child.Name, alias, ec.budget)
		} else {
			childTbl, err = ec.loadCollectionToMemTable(childCol, child.Name, alias)
		}
		if err != nil {
			return nil, err
		}
		if err := appendAlignedMemTableRows(base, childTbl, ec.budget); err != nil {
			return nil, err
		}
	}
	return base, nil
}

func appendAlignedMemTableRows(dst, src *memTable, budget *memBudget) error {
	if src == nil || len(src.rows) == 0 {
		return nil
	}
	sameLayout := len(dst.columns) == len(src.columns)
	if sameLayout {
		for i := range dst.columns {
			if dst.columns[i] != src.columns[i] {
				sameLayout = false
				break
			}
		}
	}
	var slotMap []int
	if !sameLayout {
		slotMap = make([]int, len(dst.columns))
		for i, colName := range dst.columns {
			if idx, ok := src.colIndex[colName]; ok {
				slotMap[i] = idx
			} else {
				slotMap[i] = -1
			}
		}
	}
	for _, r := range src.rows {
		var row []query.Value
		if sameLayout {
			row = r
		} else {
			row = make([]query.Value, len(dst.columns))
			for i, si := range slotMap {
				if si >= 0 && si < len(r) {
					row[i] = r[si]
				} else {
					row[i] = query.NullValue()
				}
			}
		}
		if err := budget.addValues(row); err != nil {
			return err
		}
		dst.rows = append(dst.rows, row)
	}
	return nil
}

// --- INSERT Routing ---

type partitionInsertBatch struct {
	child   string
	ids     [][]byte
	rows    [][]collections.RowValue
	rowIdxs []int
}

func planPartitionedInsert(
	ctx context.Context,
	mgr *collections.CollectionManager,
	partMeta *TablePartitionMeta,
	stmt *InsertStmt,
	selectColCount int,
	params []ParamValue,
) (*collections.Collection, collections.CollectionMeta, [][]byte, [][]collections.RowValue, []partitionInsertBatch, error) {
	if err := rejectSubPartitioning(mgr, partMeta); err != nil {
		return nil, collections.CollectionMeta{}, nil, nil, nil, err
	}
	if stmt.OnConflict != nil {
		return nil, collections.CollectionMeta{}, nil, nil, nil, fmt.Errorf("%w: INSERT ... ON CONFLICT on partitioned table %q is not supported", ErrUnsupportedSQL, stmt.Table)
	}
	parentCol, err := mgr.OpenCollection(stmt.Table)
	if err != nil {
		return nil, collections.CollectionMeta{}, nil, nil, nil, err
	}
	parentMeta := parentCol.Meta()
	if parentMeta.Options.RowSchema == nil {
		return nil, parentMeta, nil, nil, nil, fmt.Errorf("%w: partitioned table %q requires a strict row schema", ErrUnsupportedSQL, stmt.Table)
	}
	effectiveStmt := stmt
	if len(stmt.Columns) == 0 {
		schemaCols := DeclaredSchemaColumns(parentMeta)
		if len(schemaCols) == 0 {
			return nil, parentMeta, nil, nil, nil, fmt.Errorf("treedb/sql: positional INSERT INTO %q requires declared schema columns; specify an explicit column list", stmt.Table)
		}
		if selectColCount >= 0 && selectColCount > len(schemaCols) {
			return nil, parentMeta, nil, nil, nil, fmt.Errorf("treedb/sql: INSERT into %q has more expressions (%d) than target columns (%d)", stmt.Table, selectColCount, len(schemaCols))
		}
		for _, row := range stmt.Rows {
			if len(row) > len(schemaCols) {
				return nil, parentMeta, nil, nil, nil, fmt.Errorf("treedb/sql: INSERT into %q has more expressions (%d) than target columns (%d)", stmt.Table, len(row), len(schemaCols))
			}
		}
		copied := *stmt
		copied.Columns = schemaCols
		effectiveStmt = &copied
	} else if selectColCount >= 0 && selectColCount != len(stmt.Columns) {
		return nil, parentMeta, nil, nil, nil, fmt.Errorf("%w: INSERT SELECT column count %d does not match target column count %d", ErrSyntax, selectColCount, len(stmt.Columns))
	}
	idColIdx, docColIdx, err := resolveInsertColumnLayout(parentMeta, effectiveStmt)
	if err != nil {
		return nil, parentMeta, nil, nil, nil, err
	}
	if docColIdx >= 0 {
		return nil, parentMeta, nil, nil, nil, fmt.Errorf("%w: raw %q document insert is not supported on strict row-schema table %q; insert declared columns instead", ErrUnsupportedSQL, effectiveStmt.Columns[docColIdx], effectiveStmt.Table)
	}
	if len(effectiveStmt.Rows) == 0 {
		return parentCol, parentMeta, nil, nil, nil, nil
	}
	schema := parentMeta.Options.RowSchema
	ids, rowValues, err := prepareInsertRowSchema(ctx, mgr, parentCol, schema, effectiveStmt, params, idColIdx)
	if err != nil {
		return nil, parentMeta, nil, nil, nil, err
	}

	colIdx := make(map[string]int, len(schema.Columns))
	for i, c := range schema.Columns {
		colIdx[c.Name] = i
	}
	keyIdxs := make([]int, len(partMeta.Spec.Columns))
	colTypes := make([]collections.RowColumnType, len(partMeta.Spec.Columns))
	for i, colName := range partMeta.Spec.Columns {
		idx, ok := colIdx[colName]
		if !ok {
			return nil, parentMeta, nil, nil, nil, partErr("42703", "column %q named in partition key does not exist", colName)
		}
		keyIdxs[i] = idx
		colTypes[i] = schema.Columns[idx].Type
	}

	byChild := make(map[string]*partitionInsertBatch)
	var childOrder []string
	keyDatums := make([]PartitionBoundDatum, len(keyIdxs))
	for ri, rvRow := range rowValues {
		for ki, si := range keyIdxs {
			d, err := rowValueToPartitionDatum(rvRow[si], colTypes[ki])
			if err != nil {
				return nil, parentMeta, nil, nil, nil, err
			}
			keyDatums[ki] = d
		}
		childName, ok := routeRowToPartition(partMeta, keyDatums, colTypes)
		if !ok {
			return nil, parentMeta, nil, nil, nil, partErr("23514", "no partition of relation %q found for row", partMeta.Table)
		}
		b := byChild[childName]
		if b == nil {
			b = &partitionInsertBatch{child: childName}
			byChild[childName] = b
			childOrder = append(childOrder, childName)
		}
		b.ids = append(b.ids, ids[ri])
		b.rows = append(b.rows, rvRow)
		b.rowIdxs = append(b.rowIdxs, ri)
	}

	batches := make([]partitionInsertBatch, len(childOrder))
	for i, name := range childOrder {
		batches[i] = *byChild[name]
	}
	return parentCol, parentMeta, ids, rowValues, batches, nil
}

func execPartitionedInsert(
	ctx context.Context,
	mgr *collections.CollectionManager,
	partMeta *TablePartitionMeta,
	stmt *InsertStmt,
	selectColCount int,
	params []ParamValue,
) (int64, error) {
	_, _, _, rowValues, batches, err := planPartitionedInsert(ctx, mgr, partMeta, stmt, selectColCount, params)
	if err != nil || len(batches) == 0 {
		return 0, err
	}
	// Lock children in deterministic sorted order to avoid lock-order deadlocks.
	sortedNames := make([]string, len(batches))
	for i, b := range batches {
		sortedNames[i] = b.child
	}
	sort.Strings(sortedNames)
	unlocks := make([]func(), 0, len(sortedNames))
	defer func() {
		for i := len(unlocks) - 1; i >= 0; i-- {
			unlocks[i]()
		}
	}()
	for _, name := range sortedNames {
		u, err := acquireTableReadLock(ctx, mgr, name)
		if err != nil {
			return 0, err
		}
		unlocks = append(unlocks, u)
	}
	for _, b := range batches {
		childCol, err := mgr.OpenCollection(b.child)
		if err != nil {
			return 0, err
		}
		if _, err := childCol.InsertRowBatch(b.ids, b.rows); err != nil {
			return 0, err
		}
	}
	return int64(len(rowValues)), nil
}

func execPartitionedInsertReturning(
	ctx context.Context,
	mgr *collections.CollectionManager,
	partMeta *TablePartitionMeta,
	stmt *InsertStmt,
	selectColCount int,
	params []ParamValue,
	qOpts query.QueryOptions,
) (driver.Rows, error) {
	budget := newMemBudget(qOpts)
	_, parentMeta, ids, rowValues, batches, err := planPartitionedInsert(ctx, mgr, partMeta, stmt, selectColCount, params)
	if err != nil {
		return nil, err
	}
	if err := prevalidateReturningProjection(parentMeta, stmt.Table, DatabaseNameFromContext(ctx), stmt.Returning, params); err != nil {
		return nil, err
	}
	src, err := buildReturningMemTableFromRowSchema(stmt.Table, parentMeta.Options.RowSchema, ids, rowValues, DatabaseNameFromContext(ctx), budget)
	if err != nil {
		return nil, err
	}
	src.sessionLookup = SessionParamLookupFromContext(ctx)
	rows, err := projectReturningMemTable(src, stmt.Returning, params, budget)
	if err != nil {
		return nil, err
	}
	for _, b := range batches {
		u, err := acquireTableWriteLock(ctx, mgr, b.child)
		if err != nil {
			return nil, err
		}
		childCol, openErr := mgr.OpenCollection(b.child)
		if openErr != nil {
			u()
			return nil, openErr
		}
		_, insErr := childCol.InsertRowBatch(b.ids, b.rows)
		u()
		if insErr != nil {
			return nil, insErr
		}
	}
	return rows, nil
}

func buildChildLiteralInsertStmt(parentMeta collections.CollectionMeta, orig *InsertStmt, childName string, ids [][]byte, rowValues [][]collections.RowValue) *InsertStmt {
	schema := parentMeta.Options.RowSchema
	hasDeclaredID, hasPK := false, false
	for _, c := range schema.Columns {
		if c.Name == "_id" {
			hasDeclaredID = true
		}
		if c.PrimaryKey {
			hasPK = true
		}
	}
	includeExplicitID := !hasDeclaredID && !hasPK && len(ids) == len(rowValues)
	cols := make([]string, 0, len(schema.Columns)+1)
	if includeExplicitID {
		cols = append(cols, "_id")
	}
	for _, c := range schema.Columns {
		if c.GeneratedExpr != "" {
			continue
		}
		cols = append(cols, c.Name)
	}
	qRows := make([][]query.Value, len(rowValues))
	for ri, rvRow := range rowValues {
		qr := make([]query.Value, 0, len(cols))
		if includeExplicitID {
			qr = append(qr, query.BytesValue(ids[ri]))
		}
		for ci, c := range schema.Columns {
			if c.GeneratedExpr != "" {
				continue
			}
			if c.Type == collections.RowColJSON && c.ArrayElementType == "" && !rvRow[ci].IsNull {
				qr = append(qr, query.StringValue(string(rvRow[ci].Bytes)))
			} else {
				qr = append(qr, rowValueToQueryValue(c, rvRow[ci]))
			}
		}
		qRows[ri] = qr
	}
	copied := *orig
	copied.Table = childName
	copied.Columns = cols
	copied.Select = nil
	copied.Rows = valuesToLiteralExprRows(qRows)
	copied.Returning = nil
	copied.NumParam = 0
	return &copied
}

func withPartitionTxSavepoint(
	ctx context.Context,
	conn *sqlConn,
	tx *collections.Transaction,
	stagedTemplateJSON *map[string]map[string][]byte,
	fn func() error,
) error {
	const spName = "__treedb_part_stmt_sp"
	if conn != nil && conn.activeTx != nil {
		if _, err := conn.execSQLSavepointControl(ctx, sqlTxnControlSavepoint, spName, nil); err != nil {
			return err
		}
		if err := fn(); err != nil {
			_, _ = conn.execSQLSavepointControl(ctx, sqlTxnControlRollbackToSavepoint, spName, nil)
			_, _ = conn.execSQLSavepointControl(ctx, sqlTxnControlReleaseSavepoint, spName, nil)
			return err
		}
		_, _ = conn.execSQLSavepointControl(ctx, sqlTxnControlReleaseSavepoint, spName, nil)
		return nil
	}
	if tx == nil {
		return fn()
	}
	var savedStaged map[string]map[string][]byte
	if stagedTemplateJSON != nil {
		savedStaged = cloneStagedTemplateJSON(*stagedTemplateJSON)
	}
	if err := tx.Savepoint(spName); err != nil {
		return err
	}
	if err := fn(); err != nil {
		_ = tx.RollbackToSavepoint(spName)
		_ = tx.ReleaseSavepoint(spName)
		if stagedTemplateJSON != nil {
			*stagedTemplateJSON = savedStaged
		}
		return err
	}
	_ = tx.ReleaseSavepoint(spName)
	return nil
}

func execPartitionedInsertInTx(
	ctx context.Context,
	conn *sqlConn,
	mgr *collections.CollectionManager,
	tx *collections.Transaction,
	stagedTemplateJSON *map[string]map[string][]byte,
	partMeta *TablePartitionMeta,
	stmt *InsertStmt,
	params []ParamValue,
	selectColCount int,
) (int64, error) {
	_, parentMeta, _, _, batches, err := planPartitionedInsert(ctx, mgr, partMeta, stmt, selectColCount, params)
	if err != nil || len(batches) == 0 {
		return 0, err
	}
	var total int64
	err = withPartitionTxSavepoint(ctx, conn, tx, stagedTemplateJSON, func() error {
		for _, b := range batches {
			childStmt := buildChildLiteralInsertStmt(parentMeta, stmt, b.child, b.ids, b.rows)
			n, iErr := execInsertInTx(ctx, conn, mgr, tx, stagedTemplateJSON, childStmt, nil, -1)
			if iErr != nil {
				return iErr
			}
			total += n
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	return total, nil
}

func (c *sqlConn) execPartitionedInsertReturningInTx(
	ctx context.Context,
	partMeta *TablePartitionMeta,
	stmt *InsertStmt,
	selectColCount int,
	params []ParamValue,
) (driver.Rows, error) {
	budget := newMemBudget(c.connector.cfg.queryOpts)
	_, parentMeta, ids, rowValues, batches, err := planPartitionedInsert(ctx, c.connector.mgr, partMeta, stmt, selectColCount, params)
	if err != nil {
		return nil, err
	}
	if err := prevalidateReturningProjection(parentMeta, stmt.Table, DatabaseNameFromContext(ctx), stmt.Returning, params); err != nil {
		return nil, err
	}
	src, err := buildReturningMemTableFromRowSchema(stmt.Table, parentMeta.Options.RowSchema, ids, rowValues, DatabaseNameFromContext(ctx), budget)
	if err != nil {
		return nil, err
	}
	src.sessionLookup = SessionParamLookupFromContext(ctx)
	rows, err := projectReturningMemTable(src, stmt.Returning, params, budget)
	if err != nil {
		return nil, err
	}
	err = withPartitionTxSavepoint(ctx, c, c.activeTx, &c.stagedTemplateJSON, func() error {
		for _, b := range batches {
			childStmt := buildChildLiteralInsertStmt(parentMeta, stmt, b.child, b.ids, b.rows)
			if _, iErr := execInsertInTx(ctx, c, c.connector.mgr, c.activeTx, &c.stagedTemplateJSON, childStmt, nil, -1); iErr != nil {
				return iErr
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return rows, nil
}

// --- UPDATE Expansion & Cross-Partition Guard ---

func updateTouchesPartitionKey(spec *PartitionSpec, schema *collections.RowSchema, assignments []Assignment) bool {
	if spec == nil {
		return false
	}
	var genKeyExprs []Expr
	if schema != nil {
		for _, k := range spec.Columns {
			if sc, ok := rowSchemaColumnByName(schema, k); ok && sc.GeneratedExpr != "" {
				if expr, err := parseGeneratedExprCached(sc.GeneratedExpr); err == nil {
					genKeyExprs = append(genKeyExprs, expr)
				}
			}
		}
	}
	for _, a := range assignments {
		top := a.Column
		if dot := strings.IndexByte(a.Column, '.'); dot >= 0 {
			top = a.Column[:dot]
		}
		for _, k := range spec.Columns {
			if a.Column == k || top == k {
				return true
			}
		}
		for _, expr := range genKeyExprs {
			if exprReferencesColumn("", top, expr) {
				return true
			}
		}
	}
	return false
}

func rewriteChildUpdateStmt(stmt *UpdateStmt, childName string) UpdateStmt {
	copied := *stmt
	copied.Table = childName
	if copied.Alias == "" {
		copied.Alias = stmt.Table
	}
	return copied
}

func rewriteChildDeleteStmt(stmt *DeleteStmt, childName string) DeleteStmt {
	copied := *stmt
	copied.Table = childName
	if copied.Alias == "" {
		copied.Alias = stmt.Table
	}
	return copied
}

func preflightPartitionedUpdateNoMove(
	ctx context.Context,
	mgr *collections.CollectionManager,
	partMeta *TablePartitionMeta,
	colTypes []collections.RowColumnType,
	stmt *UpdateStmt,
	params []ParamValue,
	qOpts query.QueryOptions,
	children []PartitionChildEntry,
	tx *collections.Transaction,
	staged map[string]map[string][]byte,
	txLoadTable extendedTableLoader,
) error {
	var parentSchema *collections.RowSchema
	if tx != nil {
		if pm, pErr := tx.Meta(stmt.Table); pErr == nil {
			parentSchema = pm.Options.RowSchema
		}
	} else if mgr != nil {
		if pc, pErr := mgr.OpenCollection(stmt.Table); pErr == nil {
			parentSchema = pc.Meta().Options.RowSchema
		}
	}
	if !updateTouchesPartitionKey(partMeta.Spec, parentSchema, stmt.Assignments) {
		return nil
	}
	budget := newMemBudget(qOpts)
	for _, child := range children {
		if err := ctx.Err(); err != nil {
			return err
		}
		var (
			childCol *collections.Collection
			meta     collections.CollectionMeta
			err      error
		)
		if tx != nil {
			meta, err = tx.Meta(child.Name)
			if err != nil {
				return err
			}
			childCol = openCollectionOptionalInTx(mgr, tx, child.Name)
		} else {
			childCol, err = mgr.OpenCollection(child.Name)
			if err != nil {
				return err
			}
			meta = childCol.Meta()
		}
		schema := meta.Options.RowSchema
		format := normalizeDocFormat(meta.Options.DocumentFormat)
		if childCol != nil {
			format = normalizeDocFormat(childCol.StorageLayoutSummary().DocumentFormat)
		}
		childStmt := rewriteChildUpdateStmt(stmt, child.Name)

		var (
			matchedIDs [][]byte
			perRowOps  [][]compiledUpdateOp
			sharedOps  []compiledUpdateOp
		)
		if stmt.From != nil {
			joinRes, err := evalMultiDMLJoin(ctx, mgr, childStmt.Table, childStmt.Alias, childStmt.From, childStmt.FromJoins, childStmt.Where, params, qOpts, budget, txLoadTable)
			if err != nil {
				return err
			}
			perRowOps, err = evalMultiUpdateOps(joinRes, childStmt.Assignments, params, schema)
			if err != nil {
				return err
			}
			matchedIDs = joinRes.matchedIDs
		} else {
			sharedOps, err = compileUpdateOps(childStmt.Assignments, params, schema)
			if err != nil {
				return err
			}
			if pointID, ok, err := extractPointIDPredicateForSchema(childStmt.Where, params, schema, childStmt.Table, dmlTargetAlias(childStmt.Table, childStmt.Alias)); err != nil {
				return err
			} else if ok {
				matchedIDs = [][]byte{pointID}
			} else if tx != nil {
				matchedIDs, err = resolveMatchingIDsInTx(ctx, childCol, mgr, tx, staged, childStmt.Table, childStmt.Alias, childStmt.Where, params, qOpts)
				if err != nil {
					return err
				}
			} else {
				matchedIDs, err = resolveMatchingIDs(ctx, childCol, mgr, childStmt.Table, childStmt.Alias, childStmt.Where, params, qOpts)
				if err != nil {
					return err
				}
			}
		}
		if len(matchedIDs) == 0 {
			continue
		}

		var (
			postIDs  [][]byte
			postDocs [][]byte
		)
		for i, id := range matchedIDs {
			var (
				cur   []byte
				found bool
			)
			if tx != nil {
				cur, found, err = tx.GetInto(child.Name, id, nil)
			} else {
				cur, found, err = childCol.GetInto(id, nil)
			}
			if err != nil {
				return err
			}
			if !found {
				continue
			}
			ops := sharedOps
			if perRowOps != nil {
				ops = perRowOps[i]
			}
			var stagedRaw []byte
			var hasStaged bool
			if staged != nil {
				if m := staged[child.Name]; m != nil {
					stagedRaw, hasStaged = m[string(id)]
				}
			}
			repl, _, changed, err := patchDocBytesWithGeneratedCols(ctx, mgr, childCol, childCol.Meta().Options.RowSchema, child.Name, id, format, cur, stagedRaw, hasStaged, ops)
			if err != nil {
				return err
			}
			post := cur
			if changed {
				post = repl
			}
			postIDs = append(postIDs, id)
			postDocs = append(postDocs, post)
		}
		if len(postIDs) == 0 {
			continue
		}
		postTbl, err := buildReturningMemTableFromStoredDocs(ctx, childCol, meta, child.Name, postIDs, postDocs, format, budget)
		if err != nil {
			return err
		}
		keyDatums := make([]PartitionBoundDatum, len(partMeta.Spec.Columns))
		for _, row := range postTbl.rows {
			for ki, colName := range partMeta.Spec.Columns {
				slot, ok := postTbl.colIndex[colName]
				var qv query.Value
				if ok && slot < len(row) {
					qv = row[slot]
				} else {
					qv = query.NullValue()
				}
				d, err := queryValueToPartitionDatum(qv, colName, colTypes[ki])
				if err != nil {
					return err
				}
				keyDatums[ki] = d
			}
			targetChild, ok := routeRowToPartition(partMeta, keyDatums, colTypes)
			if !ok {
				return partErr("23514", "no partition of relation %q found for row", partMeta.Table)
			}
			if targetChild != child.Name {
				return fmt.Errorf("%w: moving row across partitions on UPDATE of %q is not supported", ErrUnsupportedSQL, partMeta.Table)
			}
		}
	}
	return nil
}

func selectPartitionChildrenForDML(
	mgr *collections.CollectionManager,
	partMeta *TablePartitionMeta,
	table, alias string,
	where Expr,
	hasMultiTable bool,
	params []ParamValue,
) (collections.CollectionMeta, []collections.RowColumnType, []PartitionChildEntry, error) {
	if err := rejectSubPartitioning(mgr, partMeta); err != nil {
		return collections.CollectionMeta{}, nil, nil, err
	}
	parentCol, err := mgr.OpenCollection(table)
	if err != nil {
		return collections.CollectionMeta{}, nil, nil, err
	}
	parentMeta := parentCol.Meta()
	colTypes, err := partitionKeyColumnTypes(partMeta.Spec, parentMeta)
	if err != nil {
		return parentMeta, nil, nil, err
	}
	children := partMeta.Children
	if !hasMultiTable && where != nil && len(children) > 0 {
		children = prunePartitions(partMeta, colTypes, table, alias, where, params)
	}
	return parentMeta, colTypes, children, nil
}

func multiDMLReferencesTable(table string, fromRef *TableRef, joins []*JoinClause) bool {
	if fromRef != nil && fromRef.Name == table {
		return true
	}
	for _, j := range joins {
		if j != nil && j.Table == table {
			return true
		}
	}
	return false
}

func validatePartitionedUpdateStmt(parentMeta collections.CollectionMeta, stmt *UpdateStmt, params []ParamValue) error {
	if stmt.From != nil {
		if multiDMLReferencesTable(stmt.Table, stmt.From, stmt.FromJoins) {
			return fmt.Errorf("%w: self-referencing UPDATE ... FROM on partitioned table %q is not supported", ErrUnsupportedSQL, stmt.Table)
		}
		return nil
	}
	_, err := compileUpdateOps(stmt.Assignments, params, parentMeta.Options.RowSchema)
	return err
}

func execPartitionedUpdate(
	ctx context.Context,
	mgr *collections.CollectionManager,
	partMeta *TablePartitionMeta,
	stmt *UpdateStmt,
	params []ParamValue,
	qOpts query.QueryOptions,
	chunkSize int,
) (int64, UpdateStats, error) {
	var stats UpdateStats
	parentMeta, colTypes, children, err := selectPartitionChildrenForDML(mgr, partMeta, stmt.Table, stmt.Alias, stmt.Where, stmt.From != nil, params)
	if err != nil {
		return 0, stats, err
	}
	if err := validatePartitionedUpdateStmt(parentMeta, stmt, params); err != nil {
		return 0, stats, err
	}
	if len(children) == 0 {
		return 0, stats, nil
	}
	if err := preflightPartitionedUpdateNoMove(ctx, mgr, partMeta, colTypes, stmt, params, qOpts, children, nil, nil, nil); err != nil {
		return 0, stats, err
	}
	var total int64
	for _, child := range children {
		childStmt := rewriteChildUpdateStmt(stmt, child.Name)
		n, st, err := ExecUpdate(ctx, mgr, &childStmt, params, qOpts, chunkSize)
		stats.add(st)
		total += n
		if err != nil {
			return total, stats, err
		}
	}
	return total, stats, nil
}

func execPartitionedUpdateReturning(
	ctx context.Context,
	mgr *collections.CollectionManager,
	partMeta *TablePartitionMeta,
	stmt *UpdateStmt,
	params []ParamValue,
	qOpts query.QueryOptions,
	chunkSize int,
) (driver.Rows, UpdateStats, error) {
	var stats UpdateStats
	parentMeta, colTypes, children, err := selectPartitionChildrenForDML(mgr, partMeta, stmt.Table, stmt.Alias, stmt.Where, stmt.From != nil, params)
	if err != nil {
		return nil, stats, err
	}
	if err := validatePartitionedUpdateStmt(parentMeta, stmt, params); err != nil {
		return nil, stats, err
	}
	if err := preflightPartitionedUpdateNoMove(ctx, mgr, partMeta, colTypes, stmt, params, qOpts, children, nil, nil, nil); err != nil {
		return nil, stats, err
	}
	rows, err := collectPartitionReturningRows(ctx, parentMeta, stmt.Table, stmt.Alias, stmt.Returning, params, qOpts, children, func(childName string) (driver.Rows, error) {
		childStmt := rewriteChildUpdateStmt(stmt, childName)
		r, st, rErr := execUpdateReturning(ctx, mgr, &childStmt, params, qOpts, chunkSize)
		stats.add(st)
		return r, rErr
	})
	return rows, stats, err
}

func execPartitionedUpdateInTx(
	ctx context.Context,
	conn *sqlConn,
	mgr *collections.CollectionManager,
	tx *collections.Transaction,
	stagedTemplateJSON *map[string]map[string][]byte,
	partMeta *TablePartitionMeta,
	stmt *UpdateStmt,
	params []ParamValue,
	qOpts query.QueryOptions,
) (int64, error) {
	parentMeta, colTypes, children, err := selectPartitionChildrenForDML(mgr, partMeta, stmt.Table, stmt.Alias, stmt.Where, stmt.From != nil, params)
	if err != nil {
		return 0, err
	}
	if err := validatePartitionedUpdateStmt(parentMeta, stmt, params); err != nil {
		return 0, err
	}
	if len(children) == 0 {
		return 0, nil
	}
	var staged map[string]map[string][]byte
	if stagedTemplateJSON != nil {
		staged = *stagedTemplateJSON
	}
	var loader extendedTableLoader
	if conn != nil {
		loader = conn.txTableLoader()
	}
	if err := preflightPartitionedUpdateNoMove(ctx, mgr, partMeta, colTypes, stmt, params, qOpts, children, tx, staged, loader); err != nil {
		return 0, err
	}
	var total int64
	if err := withPartitionTxSavepoint(ctx, conn, tx, stagedTemplateJSON, func() error {
		for _, child := range children {
			childStmt := rewriteChildUpdateStmt(stmt, child.Name)
			n, uErr := execUpdateInTx(ctx, conn, mgr, tx, stagedTemplateJSON, &childStmt, params, qOpts)
			if uErr != nil {
				return uErr
			}
			total += n
		}
		return nil
	}); err != nil {
		return 0, err
	}
	return total, nil
}

func (c *sqlConn) execPartitionedUpdateReturningInTx(
	ctx context.Context,
	partMeta *TablePartitionMeta,
	stmt *UpdateStmt,
	params []ParamValue,
) (driver.Rows, error) {
	parentMeta, colTypes, children, err := selectPartitionChildrenForDML(c.connector.mgr, partMeta, stmt.Table, stmt.Alias, stmt.Where, stmt.From != nil, params)
	if err != nil {
		return nil, err
	}
	if err := validatePartitionedUpdateStmt(parentMeta, stmt, params); err != nil {
		return nil, err
	}
	if err := preflightPartitionedUpdateNoMove(ctx, c.connector.mgr, partMeta, colTypes, stmt, params, c.connector.cfg.queryOpts, children, c.activeTx, c.stagedTemplateJSON, c.txTableLoader()); err != nil {
		return nil, err
	}
	var out driver.Rows
	if err := withPartitionTxSavepoint(ctx, c, c.activeTx, &c.stagedTemplateJSON, func() error {
		var rErr error
		out, rErr = collectPartitionReturningRows(ctx, parentMeta, stmt.Table, stmt.Alias, stmt.Returning, params, c.connector.cfg.queryOpts, children, func(childName string) (driver.Rows, error) {
			childStmt := rewriteChildUpdateStmt(stmt, childName)
			return c.execUpdateReturningInTx(ctx, &childStmt, params)
		})
		return rErr
	}); err != nil {
		return nil, err
	}
	return out, nil
}

// --- DELETE Expansion ---

func execPartitionedDelete(
	ctx context.Context,
	mgr *collections.CollectionManager,
	partMeta *TablePartitionMeta,
	stmt *DeleteStmt,
	params []ParamValue,
	qOpts query.QueryOptions,
	chunkSize int,
) (int64, error) {
	if stmt.Using != nil && multiDMLReferencesTable(stmt.Table, stmt.Using, stmt.UsingJoins) {
		return 0, fmt.Errorf("%w: self-referencing DELETE ... USING on partitioned table %q is not supported", ErrUnsupportedSQL, stmt.Table)
	}
	_, _, children, err := selectPartitionChildrenForDML(mgr, partMeta, stmt.Table, stmt.Alias, stmt.Where, stmt.Using != nil, params)
	if err != nil || len(children) == 0 {
		return 0, err
	}
	var total int64
	for _, child := range children {
		childStmt := rewriteChildDeleteStmt(stmt, child.Name)
		n, err := ExecDelete(ctx, mgr, &childStmt, params, qOpts, chunkSize)
		total += n
		if err != nil {
			return total, err
		}
	}
	return total, nil
}

func execPartitionedDeleteReturning(
	ctx context.Context,
	mgr *collections.CollectionManager,
	partMeta *TablePartitionMeta,
	stmt *DeleteStmt,
	params []ParamValue,
	qOpts query.QueryOptions,
	chunkSize int,
) (driver.Rows, error) {
	if stmt.Using != nil && multiDMLReferencesTable(stmt.Table, stmt.Using, stmt.UsingJoins) {
		return nil, fmt.Errorf("%w: self-referencing DELETE ... USING on partitioned table %q is not supported", ErrUnsupportedSQL, stmt.Table)
	}
	parentMeta, _, children, err := selectPartitionChildrenForDML(mgr, partMeta, stmt.Table, stmt.Alias, stmt.Where, stmt.Using != nil, params)
	if err != nil {
		return nil, err
	}
	return collectPartitionReturningRows(ctx, parentMeta, stmt.Table, stmt.Alias, stmt.Returning, params, qOpts, children, func(childName string) (driver.Rows, error) {
		childStmt := rewriteChildDeleteStmt(stmt, childName)
		return execDeleteReturning(ctx, mgr, &childStmt, params, qOpts, chunkSize)
	})
}

func execPartitionedDeleteInTx(
	ctx context.Context,
	conn *sqlConn,
	mgr *collections.CollectionManager,
	tx *collections.Transaction,
	stagedTemplateJSON *map[string]map[string][]byte,
	partMeta *TablePartitionMeta,
	stmt *DeleteStmt,
	params []ParamValue,
	qOpts query.QueryOptions,
) (int64, error) {
	if stmt.Using != nil && multiDMLReferencesTable(stmt.Table, stmt.Using, stmt.UsingJoins) {
		return 0, fmt.Errorf("%w: self-referencing DELETE ... USING on partitioned table %q is not supported", ErrUnsupportedSQL, stmt.Table)
	}
	_, _, children, err := selectPartitionChildrenForDML(mgr, partMeta, stmt.Table, stmt.Alias, stmt.Where, stmt.Using != nil, params)
	if err != nil || len(children) == 0 {
		return 0, err
	}
	var total int64
	if err := withPartitionTxSavepoint(ctx, conn, tx, stagedTemplateJSON, func() error {
		for _, child := range children {
			childStmt := rewriteChildDeleteStmt(stmt, child.Name)
			n, dErr := execDeleteInTx(ctx, conn, mgr, tx, stagedTemplateJSON, &childStmt, params, qOpts)
			if dErr != nil {
				return dErr
			}
			total += n
		}
		return nil
	}); err != nil {
		return 0, err
	}
	return total, nil
}

func (c *sqlConn) execPartitionedDeleteReturningInTx(
	ctx context.Context,
	partMeta *TablePartitionMeta,
	stmt *DeleteStmt,
	params []ParamValue,
) (driver.Rows, error) {
	if stmt.Using != nil && multiDMLReferencesTable(stmt.Table, stmt.Using, stmt.UsingJoins) {
		return nil, fmt.Errorf("%w: self-referencing DELETE ... USING on partitioned table %q is not supported", ErrUnsupportedSQL, stmt.Table)
	}
	parentMeta, _, children, err := selectPartitionChildrenForDML(c.connector.mgr, partMeta, stmt.Table, stmt.Alias, stmt.Where, stmt.Using != nil, params)
	if err != nil {
		return nil, err
	}
	var out driver.Rows
	if err := withPartitionTxSavepoint(ctx, c, c.activeTx, &c.stagedTemplateJSON, func() error {
		var rErr error
		out, rErr = collectPartitionReturningRows(ctx, parentMeta, stmt.Table, stmt.Alias, stmt.Returning, params, c.connector.cfg.queryOpts, children, func(childName string) (driver.Rows, error) {
			childStmt := rewriteChildDeleteStmt(stmt, childName)
			return c.execDeleteReturningInTx(ctx, &childStmt, params)
		})
		return rErr
	}); err != nil {
		return nil, err
	}
	return out, nil
}

func collectPartitionReturningRows(
	ctx context.Context,
	parentMeta collections.CollectionMeta,
	table, alias string,
	returning []SelectItem,
	params []ParamValue,
	qOpts query.QueryOptions,
	children []PartitionChildEntry,
	runChild func(childName string) (driver.Rows, error),
) (driver.Rows, error) {
	var (
		outCols []string
		outRows [][]query.Value
	)
	for _, child := range children {
		r, err := runChild(child.Name)
		if err != nil {
			return nil, err
		}
		cols, rows, err := drainReturningMemTableRows(r)
		if err != nil {
			return nil, err
		}
		if len(outCols) == 0 {
			outCols = cols
		}
		outRows = append(outRows, rows...)
	}
	if len(outCols) == 0 {
		return emptyPartitionReturningRows(ctx, parentMeta, table, alias, returning, params, qOpts)
	}
	if err := newMemBudget(qOpts).checkResultRows(outRows); err != nil {
		return nil, err
	}
	return &memTableRows{cols: outCols, rows: outRows}, nil
}

func (c *sqlConn) txTableLoader() extendedTableLoader {
	if c == nil || c.activeTx == nil {
		return nil
	}
	opts := c.connector.cfg.queryOpts
	return func(loadCtx context.Context, col *collections.Collection, name, alias string, budget *memBudget) (*memTable, error) {
		return loadCollectionToMemTableInTx(loadCtx, col, c.activeTx, c.stagedTemplateJSON, name, alias, opts, budget)
	}
}

func drainReturningMemTableRows(r driver.Rows) ([]string, [][]query.Value, error) {
	if r == nil {
		return nil, nil, nil
	}
	defer func() { _ = r.Close() }()
	if mt, ok := r.(*memTableRows); ok {
		return mt.cols, mt.rows, nil
	}
	return r.Columns(), nil, fmt.Errorf("%w: unexpected RETURNING rows type %T", ErrUnsupportedSQL, r)
}

func emptyPartitionReturningRows(
	ctx context.Context,
	parentMeta collections.CollectionMeta,
	table, alias string,
	returning []SelectItem,
	params []ParamValue,
	qOpts query.QueryOptions,
) (driver.Rows, error) {
	budget := newMemBudget(qOpts)
	src := buildEmptyReturningMemTable(parentMeta, table, DatabaseNameFromContext(ctx))
	registerReturningTableAlias(src, alias)
	src.sessionLookup = SessionParamLookupFromContext(ctx)
	return projectReturningMemTable(src, returning, params, budget)
}
