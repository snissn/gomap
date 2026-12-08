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

func applyCreateTableOrderByOptions(opts *collections.CollectionOptions, orderBy []string) {
	if opts == nil || len(orderBy) == 0 {
		return
	}
	if opts.ColumnStore != nil {
		opts.ColumnStore.ColumnStoreOrderBy = slices.Clone(orderBy)
	}
	if opts.ColumnSidecars != nil {
		opts.ColumnSidecars.ColumnStoreOrderBy = slices.Clone(orderBy)
	}
	if opts.RowSchema != nil {
		opts.RowSchema.ColumnStoreOrderBy = slices.Clone(orderBy)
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

func formatColumnStoreValueTypeForShowCreate(vt collections.ColumnStoreValueType, vectorDims int) string {
	switch vt {
	case collections.ColumnStoreValueInt64, collections.ColumnStoreValueInt32, collections.ColumnStoreValueInt16, collections.ColumnStoreValueInt8:
		return "BIGINT"
	case collections.ColumnStoreValueUint64, collections.ColumnStoreValueUint32, collections.ColumnStoreValueUint16, collections.ColumnStoreValueUint8:
		return "UBIGINT"
	case collections.ColumnStoreValueDouble, collections.ColumnStoreValueFloat32:
		return "DOUBLE"
	case collections.ColumnStoreValueBool:
		return "BOOLEAN"
	case collections.ColumnStoreValueString:
		return "TEXT"
	case collections.ColumnStoreValueBytes:
		return "BYTEA"
	case collections.ColumnStoreValueFloat32Vector:
		if vectorDims > 0 {
			return fmt.Sprintf("VECTOR(%d)", vectorDims)
		}
		return "VECTOR"
	default:
		return strings.ToUpper(string(vt))
	}
}

// FormatShowCreateTable reconstructs a canonical CREATE TABLE DDL statement
// from persisted CollectionMeta, including ENGINE = ... and ORDER BY (...).
func FormatShowCreateTable(meta collections.CollectionMeta) string {
	var b strings.Builder
	b.WriteString("CREATE TABLE ")
	b.WriteString(meta.Name)

	var colDefs []string
	if meta.Options.RowSchema != nil && len(meta.Options.RowSchema.Columns) > 0 {
		for _, col := range meta.Options.RowSchema.Columns {
			def := col.Name + " " + formatSQLColumnTypeForShowCreate(col.Type, col.ArrayElementType)
			if !col.Nullable {
				def += " NOT NULL"
			}
			if col.PrimaryKey {
				def += " PRIMARY KEY"
			}
			colDefs = append(colDefs, def)
		}
	} else if meta.Options.ColumnStore != nil && len(meta.Options.ColumnStore.Columns) > 0 {
		for _, col := range meta.Options.ColumnStore.Columns {
			def := col.Name + " " + formatColumnStoreValueTypeForShowCreate(col.ValueType, col.VectorDims)
			if !col.Nullable {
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
		b.WriteString(" ORDER BY (")
		b.WriteString(strings.Join(orderBy, ", "))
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
