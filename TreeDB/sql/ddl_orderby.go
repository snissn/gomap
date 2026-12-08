package sql

import (
	"context"
	"database/sql/driver"
	"fmt"
	"io"
	"slices"
	"strings"

	"github.com/snissn/gomap/TreeDB/collections"
)

// ShowCreateTableStmt represents SHOW CREATE TABLE <name>.
type ShowCreateTableStmt struct {
	Table string
}

func (*ShowCreateTableStmt) stmtNode() {}

func (p *parser) parseShowCreateTable() (*ShowCreateTableStmt, error) {
	p.advance() // consume CREATE
	if !p.isIdentWord("TABLE") {
		return nil, fmt.Errorf("%w: expected TABLE after SHOW CREATE, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
	}
	p.advance() // consume TABLE
	name, err := p.parseTableName()
	if err != nil {
		return nil, err
	}
	return &ShowCreateTableStmt{Table: name}, nil
}

// parseCreateTableOrderBy parses optional CREATE TABLE ... ORDER BY (col1, col2, ...)
// or single-column ORDER BY col1.
func (p *parser) parseCreateTableOrderBy(stmt *CreateTableStmt) error {
	if len(stmt.OrderBy) > 0 {
		return fmt.Errorf("%w: duplicate ORDER BY clause in CREATE TABLE", ErrSyntax)
	}
	p.advance() // consume ORDER
	if _, err := p.expect(TokBy); err != nil {
		return err
	}
	var cols []string
	if p.cur.Kind == TokLParen {
		p.advance()
		if p.cur.Kind == TokRParen {
			return fmt.Errorf("%w: ORDER BY column list cannot be empty in CREATE TABLE", ErrSyntax)
		}
		for {
			col, err := p.expectIdent()
			if err != nil {
				return err
			}
			cols = append(cols, col)
			if p.cur.Kind == TokComma {
				p.advance()
				continue
			}
			break
		}
		if _, err := p.expect(TokRParen); err != nil {
			return err
		}
	} else {
		col, err := p.expectIdent()
		if err != nil {
			return err
		}
		cols = append(cols, col)
	}
	stmt.OrderBy = cols
	return nil
}

// parseSQLCreateTableEngine parses the CREATE TABLE ENGINE = ... clause,
// accepting the SQL alias "column_shredded" for collections.EngineColumn in
// addition to all standard collection engine names.
func parseSQLCreateTableEngine(raw string) (collections.CollectionEngine, error) {
	if strings.EqualFold(strings.TrimSpace(raw), "column_shredded") {
		return collections.EngineColumn, nil
	}
	return collections.ParseCollectionEngine(raw)
}

func validateCreateTableOrderBy(
	stmt *CreateTableStmt,
	engine collections.CollectionEngine,
	colIdxByName map[string]int,
	mappedCols []mappedSQLColumnType,
) error {
	if stmt == nil || len(stmt.OrderBy) == 0 {
		return nil
	}
	if engine == collections.EngineDocument {
		return fmt.Errorf("treedb/sql: ORDER BY is not supported on ENGINE = document")
	}
	if len(stmt.Columns) == 0 {
		return fmt.Errorf("treedb/sql: ORDER BY requires declared table columns")
	}
	seen := make(map[string]struct{}, len(stmt.OrderBy))
	for _, colName := range stmt.OrderBy {
		if strings.TrimSpace(colName) == "" {
			return fmt.Errorf("treedb/sql: ORDER BY column name cannot be empty")
		}
		idx, ok := colIdxByName[colName]
		if !ok {
			return fmt.Errorf("treedb/sql: ORDER BY references unknown column %q in table %q", colName, stmt.Name)
		}
		if _, dup := seen[colName]; dup {
			return fmt.Errorf("treedb/sql: duplicate ORDER BY column %q in table %q", colName, stmt.Name)
		}
		seen[colName] = struct{}{}
		mc := mappedCols[idx]
		if mc.isJSON || mc.isVector || mc.arrayElemType != "" {
			return fmt.Errorf("treedb/sql: ORDER BY column %q of type %s is not orderable", colName, stmt.Columns[idx].TypeName)
		}
		switch mc.rowType {
		case collections.RowColInt64, collections.RowColUint64, collections.RowColFloat64, collections.RowColString, collections.RowColBool:
		default:
			return fmt.Errorf("treedb/sql: ORDER BY column %q of type %s is not orderable", colName, stmt.Columns[idx].TypeName)
		}
	}
	return nil
}

// applyCreateTableOrderBySortKey wires CREATE TABLE ... ORDER BY (col1, col2, ...)
// directly into cfg.SortKey so typed-column part publication and compaction
// physically sort parts by the declared ORDER BY key whenever all ORDER BY
// columns are supported by typed-column part sort keys (non-null bool/int64/string,
// up to 8 columns). Rejects conflicting ORDER BY and WITH (sort_key = ...).
func applyCreateTableOrderBySortKey(orderBy []string, cfg *collections.EnginePresetConfig) error {
	if len(orderBy) == 0 || cfg == nil {
		return nil
	}
	if len(cfg.SortKey) > 0 {
		return fmt.Errorf("treedb/sql: cannot combine CREATE TABLE ORDER BY with WITH (sort_key = ...)")
	}
	if len(cfg.Columns) == 0 || len(orderBy) > 8 {
		return nil
	}
	colIdx := make(map[string]int, len(cfg.Columns))
	for i, c := range cfg.Columns {
		colIdx[c.Name] = i
	}
	sortKeys := make([]collections.ColumnSortKey, 0, len(orderBy))
	for _, name := range orderBy {
		idx, ok := colIdx[name]
		if !ok {
			return nil
		}
		col := cfg.Columns[idx]
		if col.Nullable {
			return nil
		}
		switch string(col.ValueType) {
		case "bool", "int64", "string":
		default:
			return nil
		}
		sortKeys = append(sortKeys, collections.ColumnSortKey{Column: name})
	}
	cfg.SortKey = sortKeys
	return nil
}

func applyCreateTableOrderByOptions(opts *collections.CollectionOptions, orderBy []string) {
	if opts == nil || len(orderBy) == 0 {
		return
	}
	cloned := slices.Clone(orderBy)
	opts.TypedColumnOrderBy = &cloned
	if opts.RowSchema != nil {
		opts.RowSchema.TypedColumnOrderBy = slices.Clone(orderBy)
	}
}

func formatSQLColumnTypeForShowCreate(rowType collections.RowColumnType, arrayElem string) string {
	if arrayElem != "" {
		return strings.ToUpper(arrayElem) + "[]"
	}
	switch rowType {
	case collections.RowColInt64:
		return "BIGINT"
	case collections.RowColUint64:
		return "UBIGINT"
	case collections.RowColFloat64:
		return "DOUBLE"
	case collections.RowColBool:
		return "BOOLEAN"
	case collections.RowColString:
		return "TEXT"
	case collections.RowColBytes:
		return "BYTEA"
	case collections.RowColJSON:
		return "JSONB"
	case collections.RowColFloat32Vector:
		return "VECTOR"
	default:
		return strings.ToUpper(string(rowType))
	}
}

func formatTypedStorageValueTypeForShowCreate(vt string, vectorDims int) string {
	switch vt {
	case "int64", "int32", "int16", "int8":
		return "BIGINT"
	case "uint64", "uint32", "uint16", "uint8":
		return "UBIGINT"
	case "double", "float32":
		return "DOUBLE"
	case "bool":
		return "BOOLEAN"
	case "string":
		return "TEXT"
	case "bytes":
		return "BYTEA"
	case "float32_vector":
		if vectorDims > 0 {
			return fmt.Sprintf("VECTOR(%d)", vectorDims)
		}
		return "VECTOR"
	default:
		return strings.ToUpper(vt)
	}
}

func quoteShowCreateIdent(name string) string {
	if name == "" {
		return `""`
	}
	needsQuote := false
	for i := 0; i < len(name); i++ {
		c := name[i]
		isAlpha := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_'
		isDigit := c >= '0' && c <= '9'
		if i == 0 && !isAlpha {
			needsQuote = true
			break
		}
		if !isAlpha && !isDigit {
			needsQuote = true
			break
		}
	}
	if !needsQuote && lookupKeyword(strings.ToUpper(name)) != TokIdent {
		needsQuote = true
	}
	if !needsQuote {
		return name
	}
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

func quoteShowCreateTableName(name string) string {
	if !strings.Contains(name, ".") {
		return quoteShowCreateIdent(name)
	}
	parts := strings.Split(name, ".")
	for i, part := range parts {
		parts[i] = quoteShowCreateIdent(part)
	}
	return strings.Join(parts, ".")
}

// FormatShowCreateTable reconstructs a canonical CREATE TABLE DDL statement
// from persisted CollectionMeta, including ENGINE = ... and ORDER BY (...).
func FormatShowCreateTable(meta collections.CollectionMeta) string {
	var b strings.Builder
	b.WriteString("CREATE TABLE ")
	b.WriteString(quoteShowCreateTableName(meta.Name))

	layout, layoutErr := collections.ResolveTypedStorageLayout(meta)
	var vectorDimsByCol map[string]int
	if layoutErr == nil && len(layout.Fields) > 0 {
		for _, field := range layout.Fields {
			if field.VectorDims > 0 {
				if vectorDimsByCol == nil {
					vectorDimsByCol = make(map[string]int)
				}
				vectorDimsByCol[field.Name] = field.VectorDims
			}
		}
	}

	var colDefs []string
	if meta.Options.RowSchema != nil && len(meta.Options.RowSchema.Columns) > 0 {
		for _, col := range meta.Options.RowSchema.Columns {
			typeStr := formatSQLColumnTypeForShowCreate(col.Type, col.ArrayElementType)
			if col.AutoIncrement && col.Type == collections.RowColInt64 {
				typeStr = "BIGSERIAL"
			} else if col.Type == collections.RowColFloat32Vector {
				if dim := vectorDimsByCol[col.Name]; dim > 0 {
					typeStr = fmt.Sprintf("VECTOR(%d)", dim)
				}
			}
			def := quoteShowCreateIdent(col.Name) + " " + typeStr
			if !col.Nullable && !col.AutoIncrement {
				def += " NOT NULL"
			}
			if col.PrimaryKey {
				def += " PRIMARY KEY"
			}
			colDefs = append(colDefs, def)
		}
		for _, cc := range meta.Options.RowSchema.CheckConstraints {
			var cb strings.Builder
			if cc.Name != "" {
				cb.WriteString("CONSTRAINT ")
				cb.WriteString(quoteShowCreateIdent(cc.Name))
				cb.WriteByte(' ')
			}
			cb.WriteString("CHECK (")
			cb.WriteString(cc.Expr)
			cb.WriteByte(')')
			colDefs = append(colDefs, cb.String())
		}
		for _, fk := range meta.Options.RowSchema.ForeignKeys {
			var fb strings.Builder
			if fk.Name != "" {
				fb.WriteString("CONSTRAINT ")
				fb.WriteString(quoteShowCreateIdent(fk.Name))
				fb.WriteByte(' ')
			}
			qCols := make([]string, len(fk.Columns))
			for i, c := range fk.Columns {
				qCols[i] = quoteShowCreateIdent(c)
			}
			qRefCols := make([]string, len(fk.RefColumns))
			for i, c := range fk.RefColumns {
				qRefCols[i] = quoteShowCreateIdent(c)
			}
			fb.WriteString("FOREIGN KEY (")
			fb.WriteString(strings.Join(qCols, ", "))
			fb.WriteString(") REFERENCES ")
			fb.WriteString(quoteShowCreateTableName(fk.RefTable))
			fb.WriteString(" (")
			fb.WriteString(strings.Join(qRefCols, ", "))
			fb.WriteByte(')')
			if fk.OnDelete != "" {
				fb.WriteString(" ON DELETE ")
				fb.WriteString(fk.OnDelete)
			}
			if fk.OnUpdate != "" {
				fb.WriteString(" ON UPDATE ")
				fb.WriteString(fk.OnUpdate)
			}
			if fk.Deferrable {
				fb.WriteString(" DEFERRABLE")
				if fk.InitiallyDeferred {
					fb.WriteString(" INITIALLY DEFERRED")
				}
			}
			colDefs = append(colDefs, fb.String())
		}
	} else if layoutErr == nil && len(layout.Fields) > 0 {
		for _, field := range layout.Fields {
			def := quoteShowCreateIdent(field.Name) + " " + formatTypedStorageValueTypeForShowCreate(string(field.ValueType), field.VectorDims)
			if !field.Nullable {
				def += " NOT NULL"
			}
			colDefs = append(colDefs, def)
		}
	}
	if len(colDefs) > 0 {
		b.WriteString(" (")
		b.WriteString(strings.Join(colDefs, ", "))
		b.WriteString(")")
	}

	eng := collections.InferCollectionEngine(meta)
	if eng != "" {
		b.WriteString(" ENGINE = ")
		b.WriteString(string(eng))
	}

	orderBy := collections.CollectionOrderByColumns(meta)
	if len(orderBy) > 0 {
		quoted := make([]string, len(orderBy))
		for i, c := range orderBy {
			quoted[i] = quoteShowCreateIdent(c)
		}
		b.WriteString(" ORDER BY (")
		b.WriteString(strings.Join(quoted, ", "))
		b.WriteString(")")
	}

	return b.String()
}

type showCreateTableRows struct {
	table     string
	createDDL string
	done      bool
}

func (r *showCreateTableRows) Columns() []string { return []string{"Table", "Create Table"} }
func (r *showCreateTableRows) Close() error      { return nil }
func (r *showCreateTableRows) Next(dest []driver.Value) error {
	if r.done {
		return io.EOF
	}
	r.done = true
	dest[0] = r.table
	dest[1] = r.createDDL
	return nil
}

func execShowCreateTableInTx(ctx context.Context, mgr *collections.CollectionManager, tx *collections.Transaction, table string) (driver.Rows, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if tx != nil && tx.HasStagedDDL() {
		for _, st := range tx.StagedDDLCollections() {
			if st.Name != table {
				continue
			}
			if st.StagedDropped {
				return nil, fmt.Errorf("treedb/sql: table %q does not exist", table)
			}
			return &showCreateTableRows{
				table:     st.Meta.Name,
				createDDL: FormatShowCreateTable(st.Meta),
			}, nil
		}
	}
	return execShowCreateTable(ctx, mgr, table)
}

func execShowCreateTable(ctx context.Context, mgr *collections.CollectionManager, table string) (driver.Rows, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if mgr == nil {
		return nil, fmt.Errorf("treedb/sql: nil CollectionManager")
	}
	col, err := mgr.OpenCollection(table)
	if err != nil {
		return nil, fmt.Errorf("treedb/sql: table %q does not exist: %w", table, err)
	}
	meta := col.Meta()
	return &showCreateTableRows{
		table:     meta.Name,
		createDDL: FormatShowCreateTable(meta),
	}, nil
}
