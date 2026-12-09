package sql

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/snissn/gomap/TreeDB/collections"
)

const reservedPartitionsCollection = "_treedb_sql_partitions"

// PartitionStrategy identifies the PostgreSQL declarative partitioning strategy.
type PartitionStrategy string

const (
	PartitionStrategyRange PartitionStrategy = "RANGE"
	PartitionStrategyList  PartitionStrategy = "LIST"
	PartitionStrategyHash  PartitionStrategy = "HASH"
)

// PartitionSpec describes PARTITION BY {RANGE | LIST | HASH} (col [, ...]).
type PartitionSpec struct {
	Strategy PartitionStrategy `json:"strategy"`
	Columns  []string          `json:"columns"`
}

// PartitionBoundKind classifies one datum in a RANGE or LIST partition bound.
type PartitionBoundKind string

const (
	PartitionBoundValue    PartitionBoundKind = "VALUE"
	PartitionBoundNull     PartitionBoundKind = "NULL"
	PartitionBoundMinValue PartitionBoundKind = "MINVALUE"
	PartitionBoundMaxValue PartitionBoundKind = "MAXVALUE"
)

// PartitionBoundDatum holds one literal or special bound datum.
type PartitionBoundDatum struct {
	Kind      PartitionBoundKind `json:"kind"`
	ValueType string             `json:"value_type,omitempty"` // "INT", "UINT", "FLOAT", "STRING", "BOOL"
	CastTypes []string           `json:"cast_types,omitempty"` // optional typed-literal prefix / ::type casts
	IntVal    int64              `json:"int_val,omitempty"`
	UintVal   uint64             `json:"uint_val,omitempty"`
	FloatVal  float64            `json:"float_val,omitempty"`
	StrVal    string             `json:"str_val,omitempty"`
	BoolVal   bool               `json:"bool_val,omitempty"`
}

// PartitionBoundSpec describes FOR VALUES ... or DEFAULT on a child partition.
type PartitionBoundSpec struct {
	Strategy   PartitionStrategy     `json:"strategy,omitempty"`
	IsDefault  bool                  `json:"is_default,omitempty"`
	ListValues []PartitionBoundDatum `json:"list_values,omitempty"`
	From       []PartitionBoundDatum `json:"from,omitempty"`
	To         []PartitionBoundDatum `json:"to,omitempty"`
	Modulus    int64                 `json:"modulus,omitempty"`
	Remainder  int64                 `json:"remainder,omitempty"`
}

// PartitionOfSpec describes PARTITION OF parent {FOR VALUES ... | DEFAULT}.
type PartitionOfSpec struct {
	Parent string             `json:"parent"`
	Bound  PartitionBoundSpec `json:"bound"`
}

// PartitionChildEntry records one child partition attached to a parent table.
type PartitionChildEntry struct {
	Name  string             `json:"name"`
	Bound PartitionBoundSpec `json:"bound"`
}

// TablePartitionMeta is the persisted partition catalog entry for a table.
type TablePartitionMeta struct {
	Table    string                `json:"table"`
	Spec     *PartitionSpec        `json:"spec,omitempty"`
	Parent   string                `json:"parent,omitempty"`
	Bound    *PartitionBoundSpec   `json:"bound,omitempty"`
	Children []PartitionChildEntry `json:"children,omitempty"`
}

func partErr(code, format string, a ...any) error {
	return &SQLStateError{Code: code, Message: fmt.Sprintf(format, a...)}
}

func (p *parser) parseCreateTableLeadingPartition(stmt *CreateTableStmt) error {
	p.advance() // consume PARTITION
	if p.isIdentWord("OF") {
		p.advance()
		parent, err := p.parseTableName()
		if err != nil {
			return err
		}
		if p.cur.Kind == TokLParen {
			return fmt.Errorf("%w: CREATE TABLE ... PARTITION OF column options and table constraints are not supported", ErrUnsupportedSQL)
		}
		bound, err := p.parsePartitionBoundSpec()
		if err != nil {
			return err
		}
		stmt.PartitionOf = &PartitionOfSpec{Parent: parent, Bound: bound}
		return nil
	}
	if p.cur.Kind == TokBy {
		spec, err := p.parsePartitionByAfterKeyword()
		if err != nil {
			return err
		}
		stmt.PartitionBy = spec
		return nil
	}
	return fmt.Errorf("%w: expected OF or BY after PARTITION at offset %d", ErrSyntax, p.cur.Pos)
}

func (p *parser) parseCreateTablePartitionBy(stmt *CreateTableStmt) error {
	if stmt.PartitionBy != nil {
		return fmt.Errorf("%w: duplicate PARTITION BY clause in CREATE TABLE", ErrSyntax)
	}
	p.advance() // consume PARTITION
	spec, err := p.parsePartitionByAfterKeyword()
	if err != nil {
		return err
	}
	stmt.PartitionBy = spec
	return nil
}

func (p *parser) parsePartitionByAfterKeyword() (*PartitionSpec, error) {
	if _, err := p.expect(TokBy); err != nil {
		return nil, err
	}
	var strategy PartitionStrategy
	switch {
	case p.cur.Kind == TokRange:
		strategy = PartitionStrategyRange
	case p.isIdentWord("LIST"):
		strategy = PartitionStrategyList
	case p.isIdentWord("HASH"):
		strategy = PartitionStrategyHash
	default:
		return nil, fmt.Errorf("%w: unrecognized partitioning strategy %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
	}
	p.advance()
	if _, err := p.expect(TokLParen); err != nil {
		return nil, err
	}
	if p.cur.Kind == TokRParen {
		return nil, fmt.Errorf("%w: PARTITION BY column list cannot be empty", ErrSyntax)
	}
	var cols []string
	for {
		if p.cur.Kind == TokLParen {
			return nil, fmt.Errorf("%w: expression partition keys are not supported", ErrUnsupportedSQL)
		}
		col, err := p.expectIdent()
		if err != nil {
			return nil, err
		}
		if p.cur.Kind == TokLParen {
			return nil, fmt.Errorf("%w: expression partition keys are not supported", ErrUnsupportedSQL)
		}
		if p.cur.Kind != TokComma && p.cur.Kind != TokRParen {
			return nil, fmt.Errorf("%w: partition key expressions, collations, and operator classes are not supported", ErrUnsupportedSQL)
		}
		cols = append(cols, col)
		if p.cur.Kind != TokComma {
			break
		}
		p.advance()
	}
	if _, err := p.expect(TokRParen); err != nil {
		return nil, err
	}
	return &PartitionSpec{Strategy: strategy, Columns: cols}, nil
}

func (p *parser) parsePartitionBoundSpec() (PartitionBoundSpec, error) {
	if p.isIdentWord("DEFAULT") {
		p.advance()
		return PartitionBoundSpec{IsDefault: true}, nil
	}
	if !p.isIdentWord("FOR") {
		return PartitionBoundSpec{}, fmt.Errorf("%w: expected FOR VALUES or DEFAULT in PARTITION OF at offset %d", ErrSyntax, p.cur.Pos)
	}
	p.advance()
	if _, err := p.expect(TokValues); err != nil {
		return PartitionBoundSpec{}, err
	}
	switch p.cur.Kind {
	case TokIn:
		p.advance()
		vals, err := p.parsePartitionBoundList(false)
		return PartitionBoundSpec{Strategy: PartitionStrategyList, ListValues: vals}, err
	case TokFrom:
		p.advance()
		fromVals, err := p.parsePartitionBoundList(true)
		if err != nil {
			return PartitionBoundSpec{}, err
		}
		if !p.isIdentWord("TO") {
			return PartitionBoundSpec{}, fmt.Errorf("%w: expected TO after FROM (...) in partition bound at offset %d", ErrSyntax, p.cur.Pos)
		}
		p.advance()
		toVals, err := p.parsePartitionBoundList(true)
		return PartitionBoundSpec{Strategy: PartitionStrategyRange, From: fromVals, To: toVals}, err
	case TokWith:
		p.advance()
		return p.parseHashPartitionBound()
	default:
		return PartitionBoundSpec{}, fmt.Errorf("%w: expected IN, FROM, or WITH after FOR VALUES at offset %d", ErrSyntax, p.cur.Pos)
	}
}

func (p *parser) parsePartitionBoundList(allowMinMax bool) ([]PartitionBoundDatum, error) {
	if _, err := p.expect(TokLParen); err != nil {
		return nil, err
	}
	if p.cur.Kind == TokRParen {
		return nil, fmt.Errorf("%w: partition bound value list cannot be empty", ErrSyntax)
	}
	var out []PartitionBoundDatum
	for {
		d, err := p.parsePartitionBoundDatum(allowMinMax)
		if err != nil {
			return nil, err
		}
		out = append(out, d)
		if p.cur.Kind != TokComma {
			break
		}
		p.advance()
	}
	_, err := p.expect(TokRParen)
	return out, err
}

func (p *parser) parsePartitionBoundDatum(allowMinMax bool) (PartitionBoundDatum, error) {
	if p.isIdentWord("MINVALUE") || p.isIdentWord("MAXVALUE") {
		isMin := p.isIdentWord("MINVALUE")
		p.advance()
		if !allowMinMax {
			if isMin {
				return PartitionBoundDatum{}, partErr("42P17", "cannot specify MINVALUE in list partition bound")
			}
			return PartitionBoundDatum{}, partErr("42P17", "cannot specify MAXVALUE in list partition bound")
		}
		if isMin {
			return PartitionBoundDatum{Kind: PartitionBoundMinValue}, nil
		}
		return PartitionBoundDatum{Kind: PartitionBoundMaxValue}, nil
	}
	if p.cur.Kind == TokNull {
		p.advance()
		if allowMinMax {
			return PartitionBoundDatum{}, partErr("42P17", "cannot specify NULL in range bound")
		}
		return PartitionBoundDatum{Kind: PartitionBoundNull}, nil
	}

	var d PartitionBoundDatum
	neg, hasSign := p.cur.Kind == TokMinus, p.cur.Kind == TokMinus || p.cur.Kind == TokPlus
	if hasSign {
		p.advance()
	}
	switch {
	case p.cur.Kind == TokInt:
		raw := p.cur.Raw
		if neg {
			raw = "-" + raw
		}
		if v, err := strconv.ParseInt(raw, 10, 64); err == nil {
			p.advance()
			d = PartitionBoundDatum{Kind: PartitionBoundValue, ValueType: "INT", IntVal: v}
		} else if !neg {
			u, uerr := strconv.ParseUint(raw, 10, 64)
			if uerr != nil {
				return PartitionBoundDatum{}, fmt.Errorf("%w: invalid integer literal %q in partition bound", ErrSyntax, raw)
			}
			p.advance()
			d = PartitionBoundDatum{Kind: PartitionBoundValue, ValueType: "UINT", UintVal: u}
		} else {
			return PartitionBoundDatum{}, fmt.Errorf("%w: invalid integer literal %q in partition bound", ErrSyntax, raw)
		}
	case p.cur.Kind == TokFloat:
		raw := p.cur.Raw
		if neg {
			raw = "-" + raw
		}
		f, err := strconv.ParseFloat(raw, 64)
		if err != nil {
			return PartitionBoundDatum{}, fmt.Errorf("%w: invalid float literal %q in partition bound", ErrSyntax, raw)
		}
		p.advance()
		d = PartitionBoundDatum{Kind: PartitionBoundValue, ValueType: "FLOAT", FloatVal: f}
	case hasSign:
		return PartitionBoundDatum{}, fmt.Errorf("%w: non-literal expressions in partition bounds are not supported", ErrUnsupportedSQL)
	case p.cur.Kind == TokString || (p.cur.Kind == TokIdent && p.peekToken().Kind == TokString):
		var prefixType string
		if p.cur.Kind == TokIdent {
			prefixType = strings.ToUpper(p.cur.Raw)
			p.advance() // consume typed literal prefix (e.g. DATE '2020-01-01', INTEGER '01')
		}
		s, err := decodeSQLStringToken(p.cur)
		if err != nil {
			return PartitionBoundDatum{}, err
		}
		p.advance()
		d = PartitionBoundDatum{Kind: PartitionBoundValue, ValueType: "STRING", StrVal: s}
		if prefixType != "" {
			d.CastTypes = []string{prefixType}
		}
	case p.cur.Kind == TokTrue || p.cur.Kind == TokFalse:
		d = PartitionBoundDatum{Kind: PartitionBoundValue, ValueType: "BOOL", BoolVal: p.cur.Kind == TokTrue}
		p.advance()
	default:
		return PartitionBoundDatum{}, fmt.Errorf("%w: non-literal expressions in partition bounds are not supported", ErrUnsupportedSQL)
	}

	for p.cur.Kind == TokDoubleColon {
		p.advance()
		castType, err := p.parseCastTypeName()
		if err != nil {
			return PartitionBoundDatum{}, err
		}
		d.CastTypes = append(d.CastTypes, castType)
	}
	if p.cur.Kind != TokComma && p.cur.Kind != TokRParen {
		return PartitionBoundDatum{}, fmt.Errorf("%w: non-literal expressions in partition bounds are not supported", ErrUnsupportedSQL)
	}
	return d, nil
}

func (p *parser) parseHashPartitionBound() (PartitionBoundSpec, error) {
	if _, err := p.expect(TokLParen); err != nil {
		return PartitionBoundSpec{}, err
	}
	var hasMod, hasRem bool
	var mod, rem int64
	for {
		isMod, isRem := p.isIdentWord("MODULUS"), p.isIdentWord("REMAINDER")
		if !isMod && !isRem {
			return PartitionBoundSpec{}, fmt.Errorf("%w: unrecognized hash partition bound option %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
		}
		if (isMod && hasMod) || (isRem && hasRem) {
			return PartitionBoundSpec{}, fmt.Errorf("%w: duplicate %s in hash partition bound", ErrSyntax, strings.ToUpper(p.cur.Raw))
		}
		p.advance()
		v, err := p.parseSignedInt64()
		if err != nil {
			return PartitionBoundSpec{}, err
		}
		if isMod {
			mod, hasMod = v, true
		} else {
			rem, hasRem = v, true
		}
		if p.cur.Kind != TokComma {
			break
		}
		p.advance()
	}
	if _, err := p.expect(TokRParen); err != nil {
		return PartitionBoundSpec{}, err
	}
	if !hasMod || !hasRem {
		return PartitionBoundSpec{}, fmt.Errorf("%w: hash partition bound requires both MODULUS and REMAINDER", ErrSyntax)
	}
	return PartitionBoundSpec{Strategy: PartitionStrategyHash, Modulus: mod, Remainder: rem}, nil
}

func (p *parser) parseSignedInt64() (int64, error) {
	neg := p.cur.Kind == TokMinus
	if neg || p.cur.Kind == TokPlus {
		p.advance()
	}
	if p.cur.Kind != TokInt {
		return 0, fmt.Errorf("%w: expected integer literal, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
	}
	raw := p.cur.Raw
	if neg {
		raw = "-" + raw
	}
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%w: invalid integer literal %q", ErrSyntax, raw)
	}
	p.advance()
	return v, nil
}

func validatePartitionBySpec(spec *PartitionSpec, cols []ColumnDef, mapped []mappedSQLColumnType, colIdx map[string]int, hasPK bool, pkCol string) error {
	if spec == nil {
		return nil
	}
	if spec.Strategy == PartitionStrategyList && len(spec.Columns) > 1 {
		return partErr("0A000", `cannot use "list" partition strategy with more than one column`)
	}
	for _, colName := range spec.Columns {
		idx, ok := colIdx[colName]
		if !ok {
			return partErr("42703", "column %q named in partition key does not exist", colName)
		}
		if mapped[idx].isJSON || mapped[idx].isVector {
			return fmt.Errorf("%w: column %q of type %s cannot be used in PARTITION BY", ErrUnsupportedSQL, colName, cols[idx].TypeName)
		}
		if hasPK && colName != pkCol {
			return partErr("0A000", "unique constraint on partitioned table must include all partitioning columns")
		}
	}
	return nil
}

var rowColTypeToSQL = map[collections.RowColumnType]string{
	collections.RowColInt64:         "BIGINT",
	collections.RowColUint64:        "UINT64",
	collections.RowColFloat64:       "DOUBLE PRECISION",
	collections.RowColBool:          "BOOLEAN",
	collections.RowColString:        "TEXT",
	collections.RowColBytes:         "BYTEA",
	collections.RowColJSON:          "JSONB",
	collections.RowColFloat32Vector: "VECTOR",
}

func preparePartitionOfStmt(mgr *collections.CollectionManager, stmt *CreateTableStmt) (*CreateTableStmt, error) {
	po := stmt.PartitionOf
	if isReservedInternalCollection(po.Parent) {
		return nil, &pgUndefinedRelationError{name: po.Parent}
	}
	parentCol, err := mgr.OpenCollection(po.Parent)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			return nil, &pgUndefinedRelationError{name: po.Parent}
		}
		return nil, err
	}
	parentPart, ok, err := LookupTablePartitionMeta(mgr, po.Parent)
	if err != nil {
		return nil, err
	}
	if !ok || parentPart.Spec == nil {
		return nil, partErr("42809", "%q is not partitioned", po.Parent)
	}
	parentMeta := parentCol.Meta()
	if parentMeta.Options.RowSchema == nil {
		return nil, fmt.Errorf("%w: PARTITION OF requires a parent table with a strict row schema", ErrUnsupportedSQL)
	}
	skipOverlap := false
	if stmt.IfNotExists {
		if exists, err := tableExists(mgr, stmt.Name); err != nil {
			return nil, err
		} else if exists {
			skipOverlap = true
		}
	}
	if _, err := normalizeAndValidatePartitionBound(stmt.Name, parentPart.Spec, parentMeta, po.Bound, parentPart.Children, skipOverlap); err != nil {
		return nil, err
	}
	vecDimsByCol := make(map[string]int)
	if layout, layoutErr := collections.ResolveTypedStorageLayout(parentMeta); layoutErr == nil {
		for _, f := range layout.Fields {
			if f.VectorDims > 0 {
				if f.Name != "" {
					vecDimsByCol[f.Name] = f.VectorDims
				}
				if f.Path != "" {
					vecDimsByCol[f.Path] = f.VectorDims
				}
			}
		}
	}
	if parentMeta.Options.ColumnSidecars != nil {
		for _, c := range parentMeta.Options.ColumnSidecars.Columns {
			if c.VectorDims > 0 {
				if c.Name != "" {
					vecDimsByCol[c.Name] = c.VectorDims
				}
				if c.Path != "" {
					vecDimsByCol[c.Path] = c.VectorDims
				}
			}
		}
	}
	inherited := make([]ColumnDef, len(parentMeta.Options.RowSchema.Columns))
	for i, c := range parentMeta.Options.RowSchema.Columns {
		tname := rowColTypeToSQL[c.Type]
		if c.ArrayElementType != "" {
			tname = c.ArrayElementType + "[]"
		} else if tname == "" {
			tname = "TEXT"
		}
		var genExpr string
		if c.GeneratedExpr != "" {
			genExpr = rebindCheckExprSQL(c.GeneratedExpr, stmt.PartitionOf.Parent)
		}
		inherited[i] = ColumnDef{Name: c.Name, TypeName: tname, VectorDims: vecDimsByCol[c.Name], Nullable: c.Nullable, PrimaryKey: c.PrimaryKey, AutoIncrement: c.AutoIncrement, GeneratedExpr: genExpr}
	}
	eff := *stmt
	eff.Columns = inherited
	if !eff.HasEngine {
		if eng := collections.InferCollectionEngine(parentMeta); eng != "" {
			eff.Engine = string(eng)
			eff.HasEngine = true
		}
	}
	if len(parentMeta.Options.RowSchema.CheckConstraints) > 0 {
		checks := make([]CheckConstraintDef, len(parentMeta.Options.RowSchema.CheckConstraints))
		for i, rc := range parentMeta.Options.RowSchema.CheckConstraints {
			checks[i] = CheckConstraintDef{Name: rc.Name, ExprSQL: rc.Expr}
		}
		eff.Checks = checks
	}
	if len(parentMeta.Options.RowSchema.ForeignKeys) > 0 {
		fks := make([]ForeignKeyConstraintDef, len(parentMeta.Options.RowSchema.ForeignKeys))
		for i, rf := range parentMeta.Options.RowSchema.ForeignKeys {
			fks[i] = ForeignKeyConstraintDef{
				Name:              rf.Name,
				Columns:           append([]string(nil), rf.Columns...),
				RefTable:          rf.RefTable,
				RefColumns:        append([]string(nil), rf.RefColumns...),
				OnDelete:          rf.OnDelete,
				OnUpdate:          rf.OnUpdate,
				Deferrable:        rf.Deferrable,
				InitiallyDeferred: rf.InitiallyDeferred,
			}
		}
		eff.ForeignKeys = fks
	}
	return &eff, nil
}

func partitionKeyColumnTypes(spec *PartitionSpec, parentMeta collections.CollectionMeta) ([]collections.RowColumnType, error) {
	if parentMeta.Options.RowSchema == nil {
		return nil, fmt.Errorf("%w: partitioned parent table %q has no row schema", ErrUnsupportedSQL, parentMeta.Name)
	}
	byName := make(map[string]collections.RowColumnType, len(parentMeta.Options.RowSchema.Columns))
	for _, c := range parentMeta.Options.RowSchema.Columns {
		byName[c.Name] = c.Type
	}
	types := make([]collections.RowColumnType, len(spec.Columns))
	for i, name := range spec.Columns {
		t, ok := byName[name]
		if !ok {
			return nil, partErr("42703", "column %q named in partition key does not exist", name)
		}
		types[i] = t
	}
	return types, nil
}

func normalizeAndValidatePartitionBound(childName string, parentSpec *PartitionSpec, parentMeta collections.CollectionMeta, raw PartitionBoundSpec, existing []PartitionChildEntry, skipOverlap bool) (PartitionBoundSpec, error) {
	if raw.IsDefault {
		if parentSpec.Strategy == PartitionStrategyHash {
			return PartitionBoundSpec{}, partErr("42P17", "a hash-partitioned table may not have a default partition")
		}
		if !skipOverlap {
			for _, c := range existing {
				if c.Bound.IsDefault {
					return PartitionBoundSpec{}, partErr("42P17", "partition %q conflicts with existing default partition %q", childName, c.Name)
				}
			}
		}
		return PartitionBoundSpec{Strategy: parentSpec.Strategy, IsDefault: true}, nil
	}
	if raw.Strategy != parentSpec.Strategy {
		return PartitionBoundSpec{}, partErr("42P17", "invalid bound specification for a %s partition", strings.ToLower(string(parentSpec.Strategy)))
	}
	colTypes, err := partitionKeyColumnTypes(parentSpec, parentMeta)
	if err != nil {
		return PartitionBoundSpec{}, err
	}

	switch parentSpec.Strategy {
	case PartitionStrategyList:
		var norm []PartitionBoundDatum
		for _, d := range raw.ListValues {
			cd, err := coercePartitionBoundDatum(d, parentSpec.Columns[0], colTypes[0])
			if err != nil {
				return PartitionBoundSpec{}, err
			}
			dup := false
			for _, prev := range norm {
				if comparePartitionDatum(prev, cd, colTypes[0]) == 0 {
					dup = true
					break
				}
			}
			if !dup {
				norm = append(norm, cd)
			}
		}
		if !skipOverlap {
			for _, c := range existing {
				if c.Bound.IsDefault {
					continue
				}
				for _, nv := range norm {
					for _, ev := range c.Bound.ListValues {
						if comparePartitionDatum(nv, ev, colTypes[0]) == 0 {
							return PartitionBoundSpec{}, partErr("42P17", "partition %q would overlap partition %q", childName, c.Name)
						}
					}
				}
			}
		}
		return PartitionBoundSpec{Strategy: PartitionStrategyList, ListValues: norm}, nil

	case PartitionStrategyRange:
		if len(raw.From) != len(parentSpec.Columns) {
			return PartitionBoundSpec{}, partErr("42P17", "FROM must specify exactly one value per partitioning column")
		}
		if len(raw.To) != len(parentSpec.Columns) {
			return PartitionBoundSpec{}, partErr("42P17", "TO must specify exactly one value per partitioning column")
		}
		normFrom := make([]PartitionBoundDatum, len(raw.From))
		normTo := make([]PartitionBoundDatum, len(raw.To))
		for i := range raw.From {
			if normFrom[i], err = coercePartitionBoundDatum(raw.From[i], parentSpec.Columns[i], colTypes[i]); err != nil {
				return PartitionBoundSpec{}, err
			}
			if normTo[i], err = coercePartitionBoundDatum(raw.To[i], parentSpec.Columns[i], colTypes[i]); err != nil {
				return PartitionBoundSpec{}, err
			}
		}
		if compareRangeTuples(normFrom, normTo, colTypes) >= 0 {
			return PartitionBoundSpec{}, partErr("42P17", "empty range bound specified for partition %q", childName)
		}
		if !skipOverlap {
			for _, c := range existing {
				if !c.Bound.IsDefault && compareRangeTuples(normFrom, c.Bound.To, colTypes) < 0 && compareRangeTuples(c.Bound.From, normTo, colTypes) < 0 {
					return PartitionBoundSpec{}, partErr("42P17", "partition %q would overlap partition %q", childName, c.Name)
				}
			}
		}
		return PartitionBoundSpec{Strategy: PartitionStrategyRange, From: normFrom, To: normTo}, nil

	case PartitionStrategyHash:
		if raw.Modulus <= 0 {
			return PartitionBoundSpec{}, partErr("42P17", "modulus for hash partition must be an integer value greater than zero")
		}
		if raw.Remainder < 0 {
			return PartitionBoundSpec{}, partErr("42P17", "remainder for hash partition must be an integer value greater than or equal to zero")
		}
		if raw.Remainder >= raw.Modulus {
			return PartitionBoundSpec{}, partErr("42P17", "remainder for hash partition must be less than modulus")
		}
		if !skipOverlap {
			for _, c := range existing {
				smallM, largeM := min(raw.Modulus, c.Bound.Modulus), max(raw.Modulus, c.Bound.Modulus)
				if largeM%smallM != 0 {
					return PartitionBoundSpec{}, partErr("42P17", "every hash partition modulus must be a factor of the next larger modulus")
				}
				if raw.Remainder%smallM == c.Bound.Remainder%smallM {
					return PartitionBoundSpec{}, partErr("42P17", "partition %q would overlap partition %q", childName, c.Name)
				}
			}
		}
		return PartitionBoundSpec{Strategy: PartitionStrategyHash, Modulus: raw.Modulus, Remainder: raw.Remainder}, nil
	}
	return PartitionBoundSpec{}, fmt.Errorf("%w: unsupported partition strategy %q", ErrUnsupportedSQL, parentSpec.Strategy)
}

func coercePartitionBoundDatum(d PartitionBoundDatum, colName string, colType collections.RowColumnType) (PartitionBoundDatum, error) {
	if d.Kind != PartitionBoundValue {
		return d, nil
	}
	if len(d.CastTypes) > 0 {
		casts := d.CastTypes
		d.CastTypes = nil
		for _, ct := range casts {
			upperCT := strings.ToUpper(strings.TrimSpace(ct))
			if upperCT == "CHAR" || upperCT == "CHARACTER" || upperCT == "BPCHAR" {
				return PartitionBoundDatum{}, fmt.Errorf("%w: unsupported cast type %q in partition bound", ErrUnsupportedSQL, ct)
			}
			mc, err := mapSQLColumnType(ColumnDef{Name: colName, TypeName: ct})
			if err != nil || mc.isJSON || mc.isVector {
				return PartitionBoundDatum{}, fmt.Errorf("%w: unsupported cast type %q in partition bound", ErrUnsupportedSQL, ct)
			}
			d, err = coercePartitionBoundDatum(d, colName, mc.rowType)
			if err != nil {
				return PartitionBoundDatum{}, err
			}
		}
	}
	switch colType {
	case collections.RowColInt64:
		switch d.ValueType {
		case "INT":
			return d, nil
		case "UINT":
			return PartitionBoundDatum{}, partErr("22003", "value %d is out of range for column %q", d.UintVal, colName)
		case "STRING":
			v, err := strconv.ParseInt(strings.TrimSpace(d.StrVal), 10, 64)
			if err != nil {
				return PartitionBoundDatum{}, partErr("22P02", "invalid input syntax for type bigint: %q", d.StrVal)
			}
			return PartitionBoundDatum{Kind: PartitionBoundValue, ValueType: "INT", IntVal: v}, nil
		}
		return PartitionBoundDatum{}, partErr("42804", "specified value cannot be cast to type bigint for column %q", colName)
	case collections.RowColUint64:
		switch d.ValueType {
		case "UINT":
			return d, nil
		case "INT":
			if d.IntVal < 0 {
				return PartitionBoundDatum{}, partErr("22003", "value %d is out of range for column %q", d.IntVal, colName)
			}
			return PartitionBoundDatum{Kind: PartitionBoundValue, ValueType: "UINT", UintVal: uint64(d.IntVal)}, nil
		case "STRING":
			s := strings.TrimSpace(d.StrVal)
			if strings.HasPrefix(s, "-") {
				return PartitionBoundDatum{}, partErr("22003", "value %q is out of range for column %q", s, colName)
			}
			u, err := strconv.ParseUint(s, 10, 64)
			if err != nil {
				return PartitionBoundDatum{}, partErr("22P02", "invalid input syntax for type uint64: %q", d.StrVal)
			}
			return PartitionBoundDatum{Kind: PartitionBoundValue, ValueType: "UINT", UintVal: u}, nil
		}
		return PartitionBoundDatum{}, partErr("42804", "specified value cannot be cast to type uint64 for column %q", colName)
	case collections.RowColFloat64:
		switch d.ValueType {
		case "FLOAT":
			return d, nil
		case "INT":
			return PartitionBoundDatum{Kind: PartitionBoundValue, ValueType: "FLOAT", FloatVal: float64(d.IntVal)}, nil
		case "UINT":
			return PartitionBoundDatum{Kind: PartitionBoundValue, ValueType: "FLOAT", FloatVal: float64(d.UintVal)}, nil
		case "STRING":
			f, err := strconv.ParseFloat(strings.TrimSpace(d.StrVal), 64)
			if err != nil {
				return PartitionBoundDatum{}, partErr("22P02", "invalid input syntax for type double precision: %q", d.StrVal)
			}
			return PartitionBoundDatum{Kind: PartitionBoundValue, ValueType: "FLOAT", FloatVal: f}, nil
		}
		return PartitionBoundDatum{}, partErr("42804", "specified value cannot be cast to type double precision for column %q", colName)
	case collections.RowColBool:
		if d.ValueType == "BOOL" {
			return d, nil
		}
		if d.ValueType == "STRING" {
			switch strings.ToLower(strings.TrimSpace(d.StrVal)) {
			case "true", "t", "1", "yes", "on":
				return PartitionBoundDatum{Kind: PartitionBoundValue, ValueType: "BOOL", BoolVal: true}, nil
			case "false", "f", "0", "no", "off":
				return PartitionBoundDatum{Kind: PartitionBoundValue, ValueType: "BOOL", BoolVal: false}, nil
			}
			return PartitionBoundDatum{}, partErr("22P02", "invalid input syntax for type boolean: %q", d.StrVal)
		}
		return PartitionBoundDatum{}, partErr("42804", "specified value cannot be cast to type boolean for column %q", colName)
	case collections.RowColString, collections.RowColBytes:
		switch d.ValueType {
		case "STRING":
			return d, nil
		case "INT":
			return PartitionBoundDatum{Kind: PartitionBoundValue, ValueType: "STRING", StrVal: strconv.FormatInt(d.IntVal, 10)}, nil
		case "UINT":
			return PartitionBoundDatum{Kind: PartitionBoundValue, ValueType: "STRING", StrVal: strconv.FormatUint(d.UintVal, 10)}, nil
		case "FLOAT":
			return PartitionBoundDatum{Kind: PartitionBoundValue, ValueType: "STRING", StrVal: strconv.FormatFloat(d.FloatVal, 'g', -1, 64)}, nil
		case "BOOL":
			return PartitionBoundDatum{Kind: PartitionBoundValue, ValueType: "STRING", StrVal: strconv.FormatBool(d.BoolVal)}, nil
		}
		return PartitionBoundDatum{}, partErr("42804", "specified value cannot be cast to type text for column %q", colName)
	}
	return PartitionBoundDatum{}, fmt.Errorf("%w: unsupported partition key column type %q for column %q", ErrUnsupportedSQL, colType, colName)
}

func comparePartitionDatum(a, b PartitionBoundDatum, colType collections.RowColumnType) int {
	if a.Kind == b.Kind && a.Kind != PartitionBoundValue {
		return 0
	}
	if a.Kind == PartitionBoundMinValue || b.Kind == PartitionBoundMaxValue || a.Kind == PartitionBoundNull {
		return -1
	}
	if a.Kind == PartitionBoundMaxValue || b.Kind == PartitionBoundMinValue || b.Kind == PartitionBoundNull {
		return 1
	}
	switch colType {
	case collections.RowColInt64:
		return cmp.Compare(a.IntVal, b.IntVal)
	case collections.RowColUint64:
		return cmp.Compare(a.UintVal, b.UintVal)
	case collections.RowColFloat64:
		return cmp.Compare(a.FloatVal, b.FloatVal)
	case collections.RowColBool:
		if a.BoolVal == b.BoolVal {
			return 0
		}
		if !a.BoolVal {
			return -1
		}
		return 1
	default:
		return strings.Compare(a.StrVal, b.StrVal)
	}
}

func compareRangeTuples(a, b []PartitionBoundDatum, colTypes []collections.RowColumnType) int {
	for i := range colTypes {
		if c := comparePartitionDatum(a[i], b[i], colTypes[i]); c != 0 {
			return c
		}
		if a[i].Kind == PartitionBoundMinValue || a[i].Kind == PartitionBoundMaxValue {
			return 0
		}
	}
	return 0
}

// LookupTablePartitionMeta returns the persisted partition metadata for table.
func LookupTablePartitionMeta(mgr *collections.CollectionManager, table string) (*TablePartitionMeta, bool, error) {
	if mgr == nil || table == "" || isReservedInternalCollection(table) {
		return nil, false, nil
	}
	col, err := mgr.OpenCollection(reservedPartitionsCollection)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			return nil, false, nil
		}
		return nil, false, err
	}
	return readPartitionMetaFromCol(col, table)
}

func openOrCreatePartitionsCollection(mgr *collections.CollectionManager) (*collections.Collection, error) {
	col, err := mgr.OpenCollection(reservedPartitionsCollection)
	if errors.Is(err, collections.ErrCollectionNotFound) {
		meta := collections.CollectionMeta{
			Name:    reservedPartitionsCollection,
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		}
		if _, _, err = mgr.CreateCollectionWithStatus(meta); err != nil {
			return nil, err
		}
		col, err = mgr.OpenCollection(reservedPartitionsCollection)
	}
	return col, err
}

func readPartitionMetaFromCol(col *collections.Collection, table string) (*TablePartitionMeta, bool, error) {
	raw, err := col.Get([]byte(table))
	if err != nil || len(raw) == 0 {
		return nil, false, err
	}
	var rec TablePartitionMeta
	if err := json.Unmarshal(raw, &rec); err != nil {
		return nil, false, fmt.Errorf("treedb/sql: corrupt partition metadata for %q: %w", table, err)
	}
	return &rec, true, nil
}

func writePartitionMetaToCol(col *collections.Collection, rec *TablePartitionMeta) error {
	payload, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	id := []byte(rec.Table)
	existing, err := col.Get(id)
	if err != nil {
		return err
	}
	if len(existing) > 0 {
		if matched, err := col.Replace(id, payload); err != nil || matched {
			return err
		}
	}
	_, err = col.InsertBatch([][]byte{id}, [][]byte{payload})
	return err
}

func persistCreateTablePartitionMeta(ctx context.Context, mgr *collections.CollectionManager, stmt *CreateTableStmt) error {
	unlock, err := acquireTableWriteLock(ctx, mgr, reservedPartitionsCollection)
	if err != nil {
		return err
	}
	defer unlock()
	col, err := openOrCreatePartitionsCollection(mgr)
	if err != nil {
		return err
	}
	rec := &TablePartitionMeta{Table: stmt.Name}
	if stmt.PartitionBy != nil {
		specCopy := *stmt.PartitionBy
		specCopy.Columns = append([]string(nil), stmt.PartitionBy.Columns...)
		rec.Spec = &specCopy
	}
	if stmt.PartitionOf != nil {
		parentName := stmt.PartitionOf.Parent
		parentCol, err := mgr.OpenCollection(parentName)
		if err != nil {
			if errors.Is(err, collections.ErrCollectionNotFound) {
				return &pgUndefinedRelationError{name: parentName}
			}
			return err
		}
		parentRec, ok, err := readPartitionMetaFromCol(col, parentName)
		if err != nil {
			return err
		}
		if !ok || parentRec.Spec == nil {
			return partErr("42809", "%q is not partitioned", parentName)
		}
		normBound, err := normalizeAndValidatePartitionBound(stmt.Name, parentRec.Spec, parentCol.Meta(), stmt.PartitionOf.Bound, parentRec.Children, false)
		if err != nil {
			return err
		}
		rec.Parent, rec.Bound = parentName, &normBound
		parentRec.Children = append(parentRec.Children, PartitionChildEntry{Name: stmt.Name, Bound: normBound})
		if err := writePartitionMetaToCol(col, parentRec); err != nil {
			return err
		}
	}
	return writePartitionMetaToCol(col, rec)
}

func rejectAlterOnPartitionedTable(mgr *collections.CollectionManager, table string) error {
	if partMeta, ok, err := LookupTablePartitionMeta(mgr, table); err != nil {
		return err
	} else if ok && partMeta != nil {
		return fmt.Errorf("%w: ALTER TABLE is not supported on partitioned tables or partitions", ErrUnsupportedSQL)
	}
	return nil
}

func cleanupDroppedTablePartitionMeta(ctx context.Context, mgr *collections.CollectionManager, table string) {
	unlock, err := acquireTableWriteLock(ctx, mgr, reservedPartitionsCollection)
	if err != nil {
		return
	}
	defer unlock()
	col, err := mgr.OpenCollection(reservedPartitionsCollection)
	if err != nil {
		return
	}
	rec, ok, err := readPartitionMetaFromCol(col, table)
	if err != nil || !ok {
		return
	}
	if rec.Parent != "" {
		if parentRec, pOK, pErr := readPartitionMetaFromCol(col, rec.Parent); pErr == nil && pOK {
			filtered := parentRec.Children[:0]
			for _, c := range parentRec.Children {
				if c.Name != table {
					filtered = append(filtered, c)
				}
			}
			parentRec.Children = filtered
			_ = writePartitionMetaToCol(col, parentRec)
		}
	}
	for _, child := range rec.Children {
		if childRec, cOK, cErr := readPartitionMetaFromCol(col, child.Name); cErr == nil && cOK {
			childRec.Parent, childRec.Bound = "", nil
			if childRec.Spec == nil && len(childRec.Children) == 0 {
				_ = col.Delete([]byte(child.Name))
			} else {
				_ = writePartitionMetaToCol(col, childRec)
			}
		}
	}
	_ = col.Delete([]byte(table))
}
