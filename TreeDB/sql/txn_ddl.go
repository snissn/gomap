package sql

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/query"
	"go.mongodb.org/mongo-driver/v2/bson"
)

type txDDLOpKind uint8

const (
	txDDLOpCreateIndex txDDLOpKind = iota + 1
	txDDLOpDropIndex
)

type txDDLOp struct {
	kind      txDDLOpKind
	table     string
	createIdx *CreateIndexStmt
	dropIdx   *DropIndexStmt
}

func cloneStringBoolMap(src map[string]bool) map[string]bool {
	if len(src) == 0 {
		return nil
	}
	dst := make(map[string]bool, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

func openCollectionOptionalInTx(mgr *collections.CollectionManager, tx *collections.Transaction, name string) *collections.Collection {
	if mgr == nil || name == "" {
		return nil
	}
	if tx != nil && tx.IsStagedCreated(name) {
		return nil
	}
	col, err := mgr.OpenCollection(name)
	if err != nil {
		return nil
	}
	return col
}

func docFormatForTx(col *collections.Collection, meta collections.CollectionMeta) collections.DocumentFormat {
	if col != nil {
		return normalizeDocFormat(col.StorageLayoutSummary().DocumentFormat)
	}
	return normalizeDocFormat(fallbackStorageLayoutSummary(meta).DocumentFormat)
}

func extractDocFieldsWithoutColForTx(
	docFmt collections.DocumentFormat,
	doc []byte,
	paths []string,
	rowSchema *collections.RowSchema,
	out []query.Value,
) error {
	for i := range out {
		out[i] = query.MissingValue()
	}
	if len(paths) == 0 {
		return nil
	}
	if docFmt == collections.DocumentFormatBSON {
		var docD bson.D
		if err := bson.Unmarshal(doc, &docD); err != nil {
			return err
		}
		for i, path := range paths {
			v, err := lookupBSONPathValue(docD, path)
			if err != nil {
				return err
			}
			out[i] = v
		}
		return nil
	}
	return extractJSONFieldsForTx(doc, paths, rowSchema, out)
}

func listTablesInTx(ctx context.Context, mgr *collections.CollectionManager, tx *collections.Transaction) ([]TableInfo, error) {
	base, err := ListTables(ctx, mgr)
	if err != nil {
		return nil, err
	}
	if tx == nil || !tx.HasStagedDDL() {
		return base, nil
	}
	staged := tx.StagedDDLCollections()
	byName := make(map[string]TableInfo, len(base)+len(staged))
	for _, info := range base {
		byName[info.Name] = info
	}
	for _, st := range staged {
		if st.StagedDropped {
			delete(byName, st.Name)
			continue
		}
		summary := fallbackStorageLayoutSummary(st.Meta)
		byName[st.Name] = TableInfo{
			Name:              st.Name,
			Engine:            collections.InferCollectionEngine(st.Meta),
			PrimaryLayout:     summary.PrimaryLayout,
			DocumentFormat:    summary.DocumentFormat,
			HasColumnSidecars: summary.HasColumnSidecars,
			IndexCount:        int64(len(st.Meta.Indexes) + len(st.Meta.TextIndexes) + len(st.Meta.VectorIndexes)),
		}
	}
	out := make([]TableInfo, 0, len(byName))
	for _, info := range byName {
		out = append(out, info)
	}
	slices.SortFunc(out, func(a, b TableInfo) int {
		return strings.Compare(a.Name, b.Name)
	})
	return out, nil
}

func cleanupRolledBackSerialSequences(mgr *collections.CollectionManager, tx *collections.Transaction) {
	if mgr == nil || tx == nil || !tx.HasStagedDDL() {
		return
	}
	for _, st := range tx.StagedDDLCollections() {
		if st.StagedCreated && !st.ExistedInSnap {
			resetTableSerialSequences(mgr, st.Name)
		}
	}
}

func (c *sqlConn) execCreateTableInTx(ctx context.Context, stmt *CreateTableStmt, params []ParamValue) (driver.Result, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if stmt == nil {
		return nil, fmt.Errorf("%w: nil CREATE TABLE statement", ErrSyntax)
	}
	if err := collections.ValidateCollectionName(stmt.Name); err != nil {
		return nil, err
	}
	if isReservedInternalCollection(stmt.Name) {
		return nil, fmt.Errorf("treedb/sql: table name %q is reserved for internal SQL views", stmt.Name)
	}
	if stmt.AsSelect != nil {
		return c.execCreateTableAsSelectInTx(ctx, stmt, params)
	}
	if stmt.IfNotExists && len(stmt.Likes) > 0 {
		exists, err := c.activeTx.CollectionExistsInTx(stmt.Name)
		if err != nil {
			return nil, err
		}
		if exists {
			return driver.RowsAffected(0), nil
		}
	}

	meta, engine, err := buildCreateTableMetaWithTxAndCatalog(ctx, c.connector.mgr, c.activeTx, stmt, false, c.txIndexCatalogMetas)
	if err != nil {
		return nil, err
	}
	if meta.Options.ColumnSidecars != nil || engine == collections.EngineColumn || engine == collections.EngineVector {
		if layout, layoutErr := collections.ResolveTypedStorageLayout(meta); layoutErr == nil && layout.Enabled {
			return nil, fmt.Errorf("%w: transactional CREATE TABLE with ENGINE = %s is not supported", ErrTransactionsUnsupported, engine)
		}
		if meta.Options.ColumnSidecars != nil {
			return nil, fmt.Errorf("%w: transactional CREATE TABLE with column sidecars is not supported", ErrTransactionsUnsupported)
		}
	}

	exists, err := c.activeTx.CollectionExistsInTx(stmt.Name)
	if err != nil {
		return nil, err
	}
	if exists {
		if stmt.IfNotExists {
			return driver.RowsAffected(0), nil
		}
		return nil, fmt.Errorf("treedb/sql: table %q already exists", stmt.Name)
	}

	if err := c.activeTx.StageCreateCollection(meta); err != nil {
		return nil, err
	}
	colBindings, err := collectCreateTableUserTypes(ctx, c.connector.mgr, stmt)
	if err != nil {
		return nil, err
	}
	if c.txTypeBindings == nil {
		c.txTypeBindings = make(map[string]map[string]string)
	}
	c.txTypeBindings[stmt.Name] = colBindings
	if stmt.Temporary {
		if c.txTempTables == nil {
			c.txTempTables = make(map[string]bool)
		}
		c.txTempTables[stmt.Name] = true
	} else {
		delete(c.txTempTables, stmt.Name)
	}
	return driver.RowsAffected(0), nil
}

func (c *sqlConn) execCreateTableAsSelectInTx(ctx context.Context, stmt *CreateTableStmt, params []ParamValue) (driver.Result, error) {
	if stmt.AsSelect.Explain {
		return nil, fmt.Errorf("%w: EXPLAIN is not allowed in CREATE TABLE ... AS SELECT", ErrUnsupportedSQL)
	}
	if _, isView, err := lookupView(ctx, c.connector.mgr, stmt.Name); err != nil {
		return nil, err
	} else if isView {
		return nil, fmt.Errorf("treedb/sql: cannot create table %q: a view with the same name already exists", stmt.Name)
	}
	exists, err := c.activeTx.CollectionExistsInTx(stmt.Name)
	if err != nil {
		return nil, err
	}
	if exists {
		if stmt.IfNotExists {
			return driver.RowsAffected(0), nil
		}
		return nil, fmt.Errorf("treedb/sql: table %q already exists", stmt.Name)
	}

	var (
		cols      []string
		projTypes []string
		rows      [][]query.Value
	)
	if stmt.WithNoData {
		cols, projTypes, err = inferCTASProjectionSchema(ctx, c.connector.mgr, stmt.AsSelect, params, nil, nil)
		if err != nil {
			return nil, err
		}
	} else {
		var rowsDriver driver.Rows
		if stmt.AsSelect.HasExtended || stmt.AsSelect.From.Name == "" || stmt.AsSelect.Join != nil || len(stmt.AsSelect.ExtraJoins) > 0 || stmt.AsSelect.Unnest != nil ||
			resolvesToVirtualCatalog(ctx, c.connector.mgr, stmt.AsSelect.From.Name) ||
			(stmt.AsSelect.Join != nil && resolvesToVirtualCatalog(ctx, c.connector.mgr, stmt.AsSelect.Join.Table)) {
			rowsDriver, err = c.execExtendedSelectInTx(ctx, stmt.AsSelect, params)
		} else {
			col := openCollectionOptionalInTx(c.connector.mgr, c.activeTx, stmt.AsSelect.From.Name)
			cs, res, sErr := executeSelectInTx(ctx, col, c.connector.mgr, c.activeTx, c.stagedTemplateJSON, stmt.AsSelect, params, c.connector.cfg.queryOpts)
			if sErr != nil {
				return nil, sErr
			}
			rowsDriver = newQueryRows(cs, res)
		}
		if err != nil {
			return nil, err
		}
		cols = append([]string(nil), rowsDriver.Columns()...)
		_, rows, err = drainDriverRowsToQueryValues(rowsDriver)
		if err != nil {
			return nil, err
		}
	}
	colDefs, colNames, mixedTypes, err := inferCTASColumns(cols, projTypes, rows, stmt.Name)
	if err != nil {
		return nil, err
	}
	createStmt := *stmt
	createStmt.AsSelect = nil
	createStmt.WithNoData = false
	createStmt.Columns = colDefs
	if !createStmt.HasEngine && mixedTypes {
		createStmt.Engine = "document"
		createStmt.HasEngine = true
	}
	meta, _, err := buildCreateTableMeta(ctx, c.connector.mgr, &createStmt, true)
	if err != nil {
		return nil, err
	}
	if err := c.activeTx.StageCreateCollection(meta); err != nil {
		return nil, err
	}
	colBindings, err := collectCreateTableUserTypes(ctx, c.connector.mgr, stmt)
	if err != nil {
		return nil, err
	}
	if c.txTypeBindings == nil {
		c.txTypeBindings = make(map[string]map[string]string)
	}
	c.txTypeBindings[stmt.Name] = colBindings
	if stmt.Temporary {
		if c.txTempTables == nil {
			c.txTempTables = make(map[string]bool)
		}
		c.txTempTables[stmt.Name] = true
	}
	if stmt.WithNoData || len(rows) == 0 {
		return driver.RowsAffected(0), nil
	}
	insStmt := &InsertStmt{
		Table:   stmt.Name,
		Columns: colNames,
		Rows:    valuesToLiteralExprRows(rows),
	}
	n, err := execInsertInTx(ctx, c, c.connector.mgr, c.activeTx, &c.stagedTemplateJSON, insStmt, nil, -1)
	if err != nil {
		_ = c.activeTx.StageDropCollection(stmt.Name)
		delete(c.txTempTables, stmt.Name)
		return nil, err
	}
	return driver.RowsAffected(n), nil
}

func (c *sqlConn) execDropTableInTx(ctx context.Context, stmt *DropTableStmt) (driver.Result, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if stmt == nil {
		return nil, fmt.Errorf("%w: nil DROP TABLE statement", ErrSyntax)
	}
	if isReservedInternalCollection(stmt.Name) {
		return nil, fmt.Errorf("treedb/sql: cannot drop reserved collection %q", stmt.Name)
	}
	exists, err := c.activeTx.CollectionExistsInTx(stmt.Name)
	if err != nil {
		return nil, err
	}
	if !exists {
		if stmt.IfExists {
			return driver.RowsAffected(0), nil
		}
		return nil, fmt.Errorf("%w: table %q does not exist", collections.ErrCollectionNotFound, stmt.Name)
	}
	if err := checkNoIncomingForeignKeysInTx(c.connector.mgr, c.activeTx, stmt.Name, "drop"); err != nil {
		return nil, err
	}
	if partMeta, ok, err := LookupTablePartitionMeta(c.connector.mgr, stmt.Name); err != nil {
		return nil, err
	} else if ok && partMeta != nil {
		return nil, fmt.Errorf("%w: dropping a partitioned table or partition is not supported inside a transaction", ErrTransactionsUnsupported)
	}
	if err := c.activeTx.StageDropCollection(stmt.Name); err != nil {
		if stmt.IfExists && errors.Is(err, collections.ErrCollectionNotFound) {
			return driver.RowsAffected(0), nil
		}
		return nil, err
	}
	delete(c.stagedTemplateJSON, stmt.Name)
	delete(c.txTempTables, stmt.Name)
	if c.txTypeBindings == nil {
		c.txTypeBindings = make(map[string]map[string]string)
	}
	c.txTypeBindings[stmt.Name] = nil
	return driver.RowsAffected(0), nil
}

func (c *sqlConn) execCreateIndexInTx(ctx context.Context, stmt *CreateIndexStmt) (driver.Result, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if stmt == nil {
		return nil, fmt.Errorf("%w: nil CREATE INDEX statement", ErrSyntax)
	}
	if isReservedInternalCollection(stmt.Table) {
		return nil, fmt.Errorf("treedb/sql: cannot create index on reserved collection %q", stmt.Table)
	}
	if stmt.Concurrently {
		return nil, fmt.Errorf("%w: CREATE INDEX CONCURRENTLY cannot run inside a transaction block", ErrUnsupportedSQL)
	}
	meta, err := c.activeTx.Meta(stmt.Table)
	if err != nil {
		return nil, err
	}
	if stmt, err = c.withDefaultIndexNameInTx(stmt, meta); err != nil {
		return nil, err
	}
	newMeta, alreadyExists, err := stageCreateIndexOnMeta(meta, stmt)
	if err != nil {
		return nil, err
	}
	if alreadyExists {
		return driver.RowsAffected(0), nil
	}
	// If UNIQUE B-tree index, validate uniqueness against current tx RYOW rows now
	// so duplicate-key errors surface immediately on CREATE UNIQUE INDEX.
	if stmt.Kind == IndexKindBTree && stmt.Unique && len(newMeta.Indexes) > 0 {
		newDef := newMeta.Indexes[len(newMeta.Indexes)-1]
		if err := validateUniqueIndexInTx(ctx, c.connector.mgr, c.activeTx, c.stagedTemplateJSON, stmt.Table, newMeta, newDef); err != nil {
			return nil, err
		}
	}
	if err := c.activeTx.StageIndexMeta(stmt.Table, newMeta); err != nil {
		return nil, err
	}
	c.txDDLOps = append(c.txDDLOps, txDDLOp{
		kind:      txDDLOpCreateIndex,
		table:     stmt.Table,
		createIdx: stmt,
	})
	return driver.RowsAffected(0), nil
}

func validateUniqueIndexInTx(
	ctx context.Context,
	mgr *collections.CollectionManager,
	tx *collections.Transaction,
	stagedTemplateJSON map[string]map[string][]byte,
	table string,
	meta collections.CollectionMeta,
	def collections.IndexDefinition,
) error {
	col := openCollectionOptionalInTx(mgr, tx, table)
	docFmt := docFormatForTx(col, meta)
	var mat *collections.StoredDocumentJSONMaterializer
	if docFmt == collections.DocumentFormatTemplateV1 && col != nil {
		var err error
		mat, err = col.NewStoredDocumentJSONMaterializer()
		if err != nil {
			return err
		}
		defer func() { _ = mat.Close() }()
	}
	var matBuf []byte
	seen := make(map[string]struct{})
	indexNames := []string{def.Name}
	_, err := tx.Scan(table, math.MaxInt, func(rec collections.DocumentRecord) (bool, error) {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		var rawJSON []byte
		if docFmt == collections.DocumentFormatTemplateV1 {
			if stagedRaw, ok := lookupStagedTemplateJSON(stagedTemplateJSON, table, rec.ID); ok {
				rawJSON = stagedRaw
			} else if len(rec.Document) > 0 && rec.Document[0] != '{' && mat != nil {
				var mErr error
				matBuf, mErr = mat.MaterializeJSONInto(matBuf[:0], rec.Document)
				if mErr != nil {
					return false, mErr
				}
				rawJSON = matBuf
			}
		}
		perIdxKeys, kErr := collections.ExtractIndexKeysForDocument(meta, indexNames, rec.Document, rawJSON)
		if kErr != nil {
			return false, kErr
		}
		for _, idxKeys := range perIdxKeys {
			for _, k := range idxKeys {
				ks := string(k)
				if _, dup := seen[ks]; dup {
					return false, fmt.Errorf("%w: duplicate key value violates unique index %q", collections.ErrUniqueIndexConflict, def.Name)
				}
				seen[ks] = struct{}{}
			}
		}
		return true, nil
	})
	return err
}

func (c *sqlConn) execDropIndexInTx(ctx context.Context, stmt *DropIndexStmt) (driver.Result, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if stmt == nil {
		return nil, fmt.Errorf("%w: nil DROP INDEX statement", ErrSyntax)
	}
	if stmt.Table == "" || len(stmt.ExtraNames) > 0 {
		return c.execDropIndexByNameInTx(ctx, stmt)
	}
	if isReservedInternalCollection(stmt.Table) {
		return nil, fmt.Errorf("treedb/sql: cannot drop index on reserved collection %q", stmt.Table)
	}
	meta, err := c.activeTx.Meta(stmt.Table)
	if err != nil {
		if stmt.IfExists && errors.Is(err, collections.ErrCollectionNotFound) {
			return driver.RowsAffected(0), nil
		}
		return nil, err
	}
	newMeta, dropped, err := stageDropIndexOnMeta(meta, stmt)
	if err != nil {
		return nil, err
	}
	if !dropped {
		return driver.RowsAffected(0), nil
	}
	if err := c.activeTx.StageIndexMeta(stmt.Table, newMeta); err != nil {
		return nil, err
	}
	c.txDDLOps = append(c.txDDLOps, txDDLOp{
		kind:    txDDLOpDropIndex,
		table:   stmt.Table,
		dropIdx: stmt,
	})
	return driver.RowsAffected(0), nil
}

func (c *sqlConn) execAlterTableAddColumnInTx(ctx context.Context, stmt *AlterTableAddColumnStmt) (driver.Result, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if stmt == nil {
		return nil, fmt.Errorf("%w: nil ALTER TABLE statement", ErrSyntax)
	}
	if isReservedInternalCollection(stmt.Table) {
		return nil, fmt.Errorf("treedb/sql: cannot alter reserved collection %q", stmt.Table)
	}
	if err := rejectAlterOnPartitionedTable(c.connector.mgr, stmt.Table); err != nil {
		return nil, err
	}
	colDef := stmt.Column
	if colDef.Name == "" || colDef.Name == "_doc" || colDef.Name == "_score" {
		return nil, fmt.Errorf("treedb/sql: invalid or reserved column name %q", colDef.Name)
	}
	if strings.ContainsAny(colDef.Name, ".\\\x00") {
		return nil, fmt.Errorf("treedb/sql: column name %q cannot contain '.', '\\', or NUL characters", colDef.Name)
	}
	mc, err := mapSQLColumnTypeWithMgr(c.connector.mgr, colDef)
	if err != nil {
		return nil, err
	}
	colUT, isUserType, uErr := lookupUserTypeForColumnDef(c.connector.mgr, colDef)
	if uErr != nil {
		return nil, uErr
	}
	if colDef.Name == "_id" && (mc.rowType != collections.RowColString || mc.isJSON || mc.isVector) {
		return nil, fmt.Errorf("treedb/sql: declared column %q must have type TEXT (got %s)", colDef.Name, colDef.TypeName)
	}

	meta, err := c.activeTx.Meta(stmt.Table)
	if err != nil {
		return nil, err
	}
	engine := collections.InferCollectionEngine(meta)
	if meta.Options.ColumnSidecars != nil || len(meta.VectorIndexes) > 0 || engine == collections.EngineColumn || engine == collections.EngineVector {
		return nil, fmt.Errorf("%w: ALTER TABLE ADD COLUMN is not supported on typed column tables or tables with column sidecars or vector indexes", ErrUnsupportedSQL)
	}

	// Document collection without strict RowSchema: update DeclaredColumns.
	// Explicitly empty ENGINE = row tables promote to a strict RowSchema on first ADD COLUMN.
	rowSchema := meta.Options.RowSchema
	if rowSchema == nil {
		if isExplicitZeroColumnTable(meta) && engine == collections.EngineRow {
			rowSchema = &collections.RowSchema{}
		} else {
			if colDef.Name == "_id" {
				return nil, fmt.Errorf("treedb/sql: declared column \"_id\" is only supported on tables with a strict row schema (ENGINE = row or template_v1 ENGINE = hybrid)")
			}
			if colDef.AutoIncrement {
				return nil, fmt.Errorf("treedb/sql: SERIAL/auto-increment constraint on column %q is not supported on ENGINE = document (use ENGINE = row or template_v1 ENGINE = hybrid)", colDef.Name)
			}
			if colDef.GeneratedExpr != "" {
				return nil, fmt.Errorf("treedb/sql: GENERATED ALWAYS AS (...) STORED column %q is not supported on ENGINE = document (use ENGINE = row or template_v1 ENGINE = hybrid)", colDef.Name)
			}
			if !colDef.Nullable {
				return nil, fmt.Errorf("treedb/sql: NOT NULL constraint on column %q is not supported on ENGINE = document (use ENGINE = row or template_v1 ENGINE = hybrid)", colDef.Name)
			}
			var existingDeclared []string
			if meta.Options.DeclaredColumns != nil {
				existingDeclared = *meta.Options.DeclaredColumns
			}
			for _, existing := range existingDeclared {
				if existing == colDef.Name {
					return nil, fmt.Errorf("treedb/sql: duplicate column %q in table %q", colDef.Name, stmt.Table)
				}
			}
			if isUserType && colUT.Kind == UserTypeDomain {
				docNonEmpty := false
				if _, sErr := c.activeTx.Scan(stmt.Table, 1, func(_ collections.DocumentRecord) (bool, error) {
					docNonEmpty = true
					return false, nil
				}); sErr != nil {
					return nil, sErr
				}
				if docNonEmpty {
					if _, dErr := evalDomainDefaultQueryValueAndValidate(colUT, c.connector.mgr); dErr != nil {
						return nil, dErr
					}
				}
			}
			extended := make([]string, len(existingDeclared)+1)
			copy(extended, existingDeclared)
			extended[len(existingDeclared)] = colDef.Name
			newMeta := meta
			newMeta.Options.DeclaredColumns = &extended
			if err := c.activeTx.StageAlterMeta(stmt.Table, newMeta); err != nil {
				return nil, err
			}
			if isUserType {
				if c.txTypeBindings == nil {
					c.txTypeBindings = make(map[string]map[string]string)
				}
				if c.txTypeBindings[stmt.Table] == nil {
					existingBindings, _ := loadTableColumnBindingsCtx(ctx, c.connector.mgr, stmt.Table)
					cp := make(map[string]string, len(existingBindings)+1)
					for k, v := range existingBindings {
						cp[k] = v
					}
					c.txTypeBindings[stmt.Table] = cp
				}
				c.txTypeBindings[stmt.Table][colDef.Name] = colUT.Name
			}
			return driver.RowsAffected(0), nil
		}
	}

	if engine == collections.EngineRow && mc.isVector && colDef.VectorDims > 0 {
		return nil, fmt.Errorf("%w: fixed-dimension VECTOR(%d) on column %q is not supported by ENGINE = row", ErrUnsupportedSQL, colDef.VectorDims, colDef.Name)
	}
	for _, existing := range rowSchema.Columns {
		if existing.Name == colDef.Name {
			return nil, fmt.Errorf("treedb/sql: duplicate column %q in table %q", colDef.Name, stmt.Table)
		}
		if colDef.Name == "_id" && existing.PrimaryKey && existing.Name != "_id" {
			return nil, fmt.Errorf("treedb/sql: declared column \"_id\" cannot be combined with separate PRIMARY KEY column %q", existing.Name)
		}
	}

	nonEmpty := false
	if _, err := c.activeTx.Scan(stmt.Table, 1, func(_ collections.DocumentRecord) (bool, error) {
		nonEmpty = true
		return false, nil
	}); err != nil {
		return nil, err
	}
	if !colDef.Nullable && !colDef.AutoIncrement && colDef.GeneratedExpr == "" && nonEmpty {
		return nil, fmt.Errorf("treedb/sql: cannot add NOT NULL column %q without default to non-empty table %q", colDef.Name, stmt.Table)
	}

	oldCols := rowSchema.Columns
	newCols := make([]collections.RowColumnDef, len(oldCols)+1)
	copy(newCols, oldCols)
	newCols[len(oldCols)] = collections.RowColumnDef{
		Name:             colDef.Name,
		Type:             mc.rowType,
		Nullable:         colDef.Nullable,
		AutoIncrement:    colDef.AutoIncrement,
		ArrayElementType: mc.arrayElemType,
		GeneratedExpr:    colDef.GeneratedExpr,
	}
	newSchema := &collections.RowSchema{
		Columns:              newCols,
		OrderedPrimaryKeyIDs: rowSchema.OrderedPrimaryKeyIDs,
		CheckConstraints:     slices.Clone(rowSchema.CheckConstraints),
		ForeignKeys:          slices.Clone(rowSchema.ForeignKeys),
	}
	if err := collections.ValidateRowSchema(newSchema); err != nil {
		return nil, err
	}
	if err := validateRowSchemaGeneratedCols(stmt.Table, newSchema); err != nil {
		return nil, err
	}

	newMeta := meta
	newMeta.Options.RowSchema = newSchema
	if meta.Options.DeclaredColumns != nil {
		extended := append(append([]string(nil), (*meta.Options.DeclaredColumns)...), colDef.Name)
		newMeta.Options.DeclaredColumns = &extended
	}

	var domainBackfillRV collections.RowValue
	hasDomainBackfill := false
	if nonEmpty && isUserType && colUT.Kind == UserTypeDomain {
		rv, dErr := evalDomainDefaultAndValidate(colUT, newCols[len(oldCols)], c.connector.mgr)
		if dErr != nil {
			return nil, dErr
		}
		domainBackfillRV = rv
		hasDomainBackfill = true
	}

	// If non-empty and the new column has a computed value (_id, SERIAL, generated, or domain default),
	// materialize the updated rows into the tx write-set so RYOW sees them immediately.
	if nonEmpty && (colDef.Name == "_id" || colDef.AutoIncrement || colDef.GeneratedExpr != "" || (hasDomainBackfill && !domainBackfillRV.IsNull)) {
		col := openCollectionOptionalInTx(c.connector.mgr, c.activeTx, stmt.Table)
		format := docFormatForTx(col, meta)
		ids, oldRows, err := extractRowSchemaValuesFromTx(ctx, col, c.activeTx, c.stagedTemplateJSON, stmt.Table, meta)
		if err != nil {
			return nil, err
		}
		var backfillEnumUT *persistedUserType
		if colDef.GeneratedExpr != "" {
			if targetUT, isUserType, uErr := lookupUserTypeForColumnDef(c.connector.mgr, colDef); uErr != nil {
				return nil, uErr
			} else if isUserType && targetUT.Kind == UserTypeEnum {
				backfillEnumUT = targetUT
			}
		}
		newRows := make([][]collections.RowValue, len(oldRows))
		for rIdx, oldRow := range oldRows {
			rv := make([]collections.RowValue, len(newCols))
			copy(rv, oldRow)
			if colDef.Name == "_id" {
				rv[len(oldCols)] = collections.RowString(string(ids[rIdx]))
			} else if colDef.AutoIncrement {
				rv[len(oldCols)] = collections.RowInt64(int64(rIdx + 1))
			} else if colDef.GeneratedExpr != "" {
				gv, gErr := evalGeneratedColForBackfill(stmt.Table, newSchema, len(oldCols), rv)
				if gErr != nil {
					return nil, gErr
				}
				if backfillEnumUT != nil {
					if vErr := validateRowValueForEnum(backfillEnumUT, gv); vErr != nil {
						return nil, vErr
					}
				}
				rv[len(oldCols)] = gv
			} else {
				rv[len(oldCols)] = domainBackfillRV
			}
			newRows[rIdx] = rv
		}
		docs, rawJSONs, err := encodeRowSchemaValuesForTx(newSchema, newRows, format)
		if err != nil {
			return nil, err
		}
		recs := make([]collections.DocumentRecord, len(ids))
		for i := range ids {
			recs[i] = collections.DocumentRecord{ID: ids[i], Document: docs[i]}
		}
		if err := c.activeTx.StageReplaceAllDocuments(stmt.Table, recs); err != nil {
			return nil, err
		}
		if format == collections.DocumentFormatTemplateV1 {
			for i := range ids {
				if len(rawJSONs) > i {
					setStagedTemplateJSON(&c.stagedTemplateJSON, stmt.Table, ids[i], rawJSONs[i])
				}
			}
		}
	}

	if err := c.activeTx.StageAlterMeta(stmt.Table, newMeta); err != nil {
		return nil, err
	}
	if isUserType {
		if c.txTypeBindings == nil {
			c.txTypeBindings = make(map[string]map[string]string)
		}
		if c.txTypeBindings[stmt.Table] == nil {
			existingBindings, _ := loadTableColumnBindingsCtx(ctx, c.connector.mgr, stmt.Table)
			cp := make(map[string]string, len(existingBindings)+1)
			for k, v := range existingBindings {
				cp[k] = v
			}
			c.txTypeBindings[stmt.Table] = cp
		}
		c.txTypeBindings[stmt.Table][colDef.Name] = colUT.Name
	}
	return driver.RowsAffected(0), nil
}

func (c *sqlConn) execAlterTableInTx(ctx context.Context, stmt *AlterTableStmt) (driver.Result, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if stmt == nil || len(stmt.Actions) == 0 {
		return nil, fmt.Errorf("%w: empty ALTER TABLE statement", ErrSyntax)
	}
	if isReservedInternalCollection(stmt.Table) {
		return nil, fmt.Errorf("treedb/sql: cannot alter reserved collection %q", stmt.Table)
	}
	if isPartitionAlterStmt(stmt) {
		return nil, fmt.Errorf("%w: partitioned table DDL is not supported inside a transaction", ErrTransactionsUnsupported)
	}
	if err := rejectAlterOnPartitionedTable(c.connector.mgr, stmt.Table); err != nil {
		return nil, err
	}
	meta, err := c.activeTx.Meta(stmt.Table)
	if err != nil {
		return nil, err
	}
	engine := collections.InferCollectionEngine(meta)
	if meta.Options.ColumnSidecars != nil || len(meta.VectorIndexes) > 0 || engine == collections.EngineColumn || engine == collections.EngineVector {
		return nil, fmt.Errorf("%w: ALTER TABLE is not supported on typed column tables or tables with column sidecars or vector indexes", ErrUnsupportedSQL)
	}
	if meta.Options.RowSchema == nil {
		return nil, fmt.Errorf("%w: ALTER TABLE DROP/ALTER COLUMN requires a strict row schema (ENGINE = row or hybrid)", ErrUnsupportedSQL)
	}

	oldCols := meta.Options.RowSchema.Columns
	plan := make([]alterColPlan, len(oldCols))
	for i, col := range oldCols {
		plan[i] = alterColPlan{def: col, src: i, usingIdx: -1}
	}
	newChecks := slices.Clone(meta.Options.RowSchema.CheckConstraints)
	newFKs := slices.Clone(meta.Options.RowSchema.ForeignKeys)
	var addedChecks []collections.RowCheckConstraint
	var addedFKs []collections.RowForeignKeyConstraint
	var usings []Expr
	dropIdx := map[string]bool{}
	for _, act := range stmt.Actions {
		switch act.Kind {
		case AlterActionAddCheck:
			colByName := make(map[string]int, len(plan))
			for pi, p := range plan {
				colByName[p.def.Name] = pi
			}
			cc := act.Check
			expr := cc.Expr
			if expr == nil {
				var err error
				expr, err = parseCheckExprCached(cc.ExprSQL)
				if err != nil {
					return nil, err
				}
			}
			if err := validateCheckExprAST(stmt.Table, colByName, expr); err != nil {
				return nil, err
			}
			usedNames := make(map[string]struct{}, len(newChecks)+len(newFKs))
			for _, existing := range newChecks {
				if existing.Name != "" {
					usedNames[existing.Name] = struct{}{}
				}
			}
			for _, existing := range newFKs {
				if existing.Name != "" {
					usedNames[existing.Name] = struct{}{}
				}
			}
			cname := cc.Name
			if cname != "" {
				if _, dup := usedNames[cname]; dup {
					return nil, fmt.Errorf("treedb/sql: duplicate constraint name %q on table %q", cname, stmt.Table)
				}
			} else {
				cname = allocateConstraintName(usedNames, fmt.Sprintf("%s_check", stmt.Table))
			}
			rc := collections.RowCheckConstraint{Name: cname, Expr: cc.ExprSQL}
			newChecks = append(newChecks, rc)
			addedChecks = append(addedChecks, rc)
			continue
		case AlterActionAddForeignKey:
			colByName := make(map[string]int, len(plan))
			curCols := make([]collections.RowColumnDef, len(plan))
			for pi, p := range plan {
				colByName[p.def.Name] = pi
				curCols[pi] = p.def
			}
			usedNames := make(map[string]struct{}, len(newChecks)+len(newFKs))
			for _, existing := range newChecks {
				if existing.Name != "" {
					usedNames[existing.Name] = struct{}{}
				}
			}
			for _, existing := range newFKs {
				if existing.Name != "" {
					usedNames[existing.Name] = struct{}{}
				}
			}
			selfSchema := &collections.RowSchema{Columns: curCols, OrderedPrimaryKeyIDs: meta.Options.RowSchema.OrderedPrimaryKeyIDs}
			rfk, err := resolveForeignKeyDef(c.connector.mgr, c.activeTx, stmt.Table, selfSchema, colByName, usedNames, *act.ForeignKey)
			if err != nil {
				return nil, err
			}
			newFKs = append(newFKs, rfk)
			addedFKs = append(addedFKs, rfk)
			continue
		case AlterActionDropConstraint:
			found := false
			for ci, existing := range newChecks {
				if existing.Name == act.ConstraintName {
					newChecks = append(newChecks[:ci], newChecks[ci+1:]...)
					found = true
					break
				}
			}
			if !found {
				for fi, existing := range newFKs {
					if existing.Name == act.ConstraintName {
						newFKs = append(newFKs[:fi], newFKs[fi+1:]...)
						found = true
						break
					}
				}
			}
			if !found && !act.IfExists {
				return nil, fmt.Errorf("treedb/sql: constraint %q of table %q does not exist", act.ConstraintName, stmt.Table)
			}
			continue
		}
		i := alterFindColumn(plan, act.Column)
		if i < 0 {
			if act.Kind == AlterActionDropColumn && act.IfExists {
				continue
			}
			return nil, fmt.Errorf("treedb/sql: column %q of table %q does not exist", act.Column, stmt.Table)
		}
		colPlan := &plan[i]
		switch act.Kind {
		case AlterActionDropColumn:
			if colPlan.def.PrimaryKey || colPlan.def.Name == "_id" {
				return nil, fmt.Errorf("%w: cannot drop primary key column %q", ErrUnsupportedSQL, colPlan.def.Name)
			}
			if err := checkAlterDropColumnGeneratedDeps(stmt.Table, plan, colPlan.def.Name); err != nil {
				return nil, err
			}
			if err := checkColumnNotReferencedByIncomingFKInTx(c.connector.mgr, c.activeTx, stmt.Table, colPlan.def.Name); err != nil {
				return nil, err
			}
			if tix := alterTextIndexOnColumn(meta, colPlan.def.Name); tix != "" {
				return nil, fmt.Errorf("%w: cannot drop column %q used by text index %q", ErrUnsupportedSQL, colPlan.def.Name, tix)
			}
			for _, ix := range alterIndexesOnColumn(meta, colPlan.def.Name) {
				if !act.Cascade {
					return nil, fmt.Errorf("treedb/sql: cannot drop column %q because index %q depends on it (use CASCADE)", colPlan.def.Name, ix)
				}
				dropIdx[ix] = true
			}
			plan = append(plan[:i], plan[i+1:]...)
		case AlterActionSetDefault:
			if colPlan.def.GeneratedExpr != "" {
				return nil, errGeneratedAlterDefault(colPlan.def.Name)
			}
			return nil, fmt.Errorf("%w: ALTER COLUMN SET DEFAULT is not supported (column defaults are not persisted)", ErrUnsupportedSQL)
		case AlterActionDropDefault:
			if colPlan.def.GeneratedExpr != "" {
				return nil, errGeneratedAlterDefault(colPlan.def.Name)
			}
		case AlterActionSetNotNull:
			colPlan.def.Nullable = false
		case AlterActionDropNotNull:
			if colPlan.def.PrimaryKey {
				return nil, fmt.Errorf("treedb/sql: cannot drop NOT NULL on primary key column %q", colPlan.def.Name)
			}
			colPlan.def.Nullable = true
		case AlterActionSetType:
			if err := checkAlterColumnTypeGeneratedDeps(stmt.Table, plan, colPlan.def.Name); err != nil {
				return nil, err
			}
			if colPlan.def.PrimaryKey || colPlan.def.Name == "_id" {
				return nil, fmt.Errorf("%w: cannot change the type of primary key column %q", ErrUnsupportedSQL, colPlan.def.Name)
			}
			if tix := alterTextIndexOnColumn(meta, colPlan.def.Name); tix != "" {
				return nil, fmt.Errorf("%w: cannot change type of column %q used by text index %q", ErrUnsupportedSQL, colPlan.def.Name, tix)
			}
			if colPlan.retyped {
				return nil, fmt.Errorf("%w: column %q type changed more than once in one ALTER TABLE", ErrUnsupportedSQL, colPlan.def.Name)
			}
			if len(alterIndexesOnColumn(meta, colPlan.def.Name)) > 0 {
				return nil, fmt.Errorf("%w: cannot change type of indexed column %q (drop the index first)", ErrUnsupportedSQL, colPlan.def.Name)
			}
			mc, mErr := mapSQLColumnType(ColumnDef{Name: colPlan.def.Name, TypeName: act.TypeName, VectorDims: act.VectorDims})
			if mErr != nil {
				return nil, mErr
			}
			if mc.isVector || colPlan.def.Type == collections.RowColFloat32Vector {
				return nil, fmt.Errorf("%w: ALTER COLUMN TYPE involving vector columns is not supported", ErrUnsupportedSQL)
			}
			if mc.arrayElemType != "" || colPlan.def.ArrayElementType != "" {
				return nil, fmt.Errorf("%w: ALTER COLUMN TYPE involving array columns is not supported", ErrUnsupportedSQL)
			}
			if colPlan.def.AutoIncrement && mc.rowType != collections.RowColInt64 {
				return nil, fmt.Errorf("%w: SERIAL column %q can only change to an integer type", ErrUnsupportedSQL, colPlan.def.Name)
			}
			if act.Using == nil && mc.rowType != colPlan.def.Type && !alterCanImplicitCast(colPlan.def.Type, mc.rowType) {
				return nil, fmt.Errorf("treedb/sql: column %q cannot be cast to type %s automatically; specify USING", colPlan.def.Name, act.TypeName)
			}
			if mc.rowType != colPlan.def.Type || act.Using != nil {
				colPlan.retyped = true
				colPlan.def.Type = mc.rowType
				if act.Using != nil {
					colPlan.usingIdx = len(usings)
					usings = append(usings, act.Using)
				}
			}
		}
	}
	origTypes := make(map[string]collections.RowColumnType, len(oldCols))
	for _, oc := range oldCols {
		origTypes[oc.Name] = oc.Type
	}
	for _, u := range usings {
		if err := alterValidateUsing(u, stmt.Table, origTypes); err != nil {
			return nil, err
		}
		if exprNeedsExtended(u) || containsAggregate(u) {
			return nil, fmt.Errorf("%w: ALTER COLUMN TYPE USING supports only scalar expressions over the table's columns", ErrUnsupportedSQL)
		}
	}
	if len(plan) == 0 {
		return nil, fmt.Errorf("treedb/sql: cannot drop all columns of table %q", stmt.Table)
	}

	newCols := make([]collections.RowColumnDef, len(plan))
	newColByName := make(map[string]int, len(plan))
	hasRetyped := false
	for i, p := range plan {
		newCols[i] = p.def
		newColByName[p.def.Name] = i
		if p.retyped {
			hasRetyped = true
		}
	}
	for _, cc := range newChecks {
		expr, err := parseCheckExprCached(cc.Expr)
		if err != nil {
			return nil, err
		}
		if err := validateCheckExprAST(stmt.Table, newColByName, expr); err != nil {
			return nil, err
		}
	}
	newSchema := &collections.RowSchema{
		Columns:              newCols,
		OrderedPrimaryKeyIDs: meta.Options.RowSchema.OrderedPrimaryKeyIDs,
		CheckConstraints:     newChecks,
		ForeignKeys:          newFKs,
	}
	if err := collections.ValidateRowSchema(newSchema); err != nil {
		return nil, err
	}

	// Read current RYOW rows (and evaluate USING expressions if present).
	items := make([]SelectItem, 0, 1+len(oldCols)+len(usings))
	items = append(items, SelectItem{Expr: &IdentExpr{Parts: []string{"_id"}}})
	for _, oc := range oldCols {
		items = append(items, SelectItem{Expr: &IdentExpr{Parts: []string{oc.Name}}})
	}
	for _, u := range usings {
		items = append(items, SelectItem{Expr: u})
	}
	sel := &SelectStmt{Select: items, From: TableRef{Name: stmt.Table}}
	col := openCollectionOptionalInTx(c.connector.mgr, c.activeTx, stmt.Table)
	_, res, err := executeSelectInTx(ctx, col, c.connector.mgr, c.activeTx, c.stagedTemplateJSON, sel, nil, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
	if err != nil {
		return nil, err
	}
	ids := make([][]byte, len(res.Rows))
	newRows := make([][]collections.RowValue, len(res.Rows))
	for rIdx, r := range res.Rows {
		ids[rIdx] = []byte(r.Values[0].AsString())
		out := make([]collections.RowValue, len(plan))
		for j, p := range plan {
			v := r.Values[1+p.src]
			var rv collections.RowValue
			var cErr error
			switch {
			case p.usingIdx >= 0:
				rv, cErr = alterStrictRowValue(r.Values[1+len(oldCols)+p.usingIdx], p.def.Type)
			case p.retyped:
				rv, cErr = alterImplicitCast(v, p.def.Type)
			default:
				rv, cErr = queryValueToRowValueForCol(v, p.def)
			}
			if cErr != nil {
				return nil, fmt.Errorf("treedb/sql: column %q: %w", p.def.Name, cErr)
			}
			if rv.IsNull && !p.def.Nullable {
				return nil, fmt.Errorf("treedb/sql: column %q of table %q contains null values", p.def.Name, stmt.Table)
			}
			out[j] = rv
		}
		newRows[rIdx] = out
	}

	checksToValidate := addedChecks
	if hasRetyped {
		checksToValidate = newChecks
	}
	if len(checksToValidate) > 0 {
		checkSchema := &collections.RowSchema{Columns: newCols, CheckConstraints: checksToValidate}
		for _, rv := range newRows {
			if err := validateCheckConstraintsOnRowValues(stmt.Table, checkSchema, rv); err != nil {
				return nil, err
			}
		}
	}
	if len(addedFKs) > 0 {
		// Validate existing rows immediately (even for DEFERRABLE INITIALLY DEFERRED FKs).
		// For self-referencing FKs, validate against newRows directly so column rewrites
		// in the same ALTER TABLE statement are reflected.
		var selfTuples [][]query.Value
		for _, fk := range addedFKs {
			if fk.RefTable == stmt.Table {
				if selfTuples == nil {
					selfTuples = make([][]query.Value, len(newRows))
					for i, rv := range newRows {
						selfTuples[i] = rowValuesToQueryTuple(newSchema, rv)
					}
				}
				for _, tuple := range selfTuples {
					vals, hasNull := extractColsFromTuple(newSchema, tuple, fk.Columns)
					if hasNull {
						continue
					}
					matched := false
					for _, rt := range selfTuples {
						rVals, rNull := extractColsFromTuple(newSchema, rt, fk.RefColumns)
						if !rNull && tuplesMatchOnCols(rVals, vals) {
							matched = true
							break
						}
					}
					if !matched {
						return nil, fmt.Errorf("%w %q on table %q: key is not present in table %q", ErrForeignKeyViolation, fk.Name, stmt.Table, fk.RefTable)
					}
				}
				continue
			}
			for _, rv := range newRows {
				tuple := rowValuesToQueryTuple(newSchema, rv)
				vals, hasNull := extractColsFromTuple(newSchema, tuple, fk.Columns)
				if hasNull {
					continue
				}
				exists, err := txParentRowExists(ctx, c.connector.mgr, c.activeTx, c.stagedTemplateJSON, fk.RefTable, fk.RefColumns, vals)
				if err != nil {
					return nil, err
				}
				if !exists {
					return nil, fmt.Errorf("%w %q on table %q: key is not present in table %q", ErrForeignKeyViolation, fk.Name, stmt.Table, fk.RefTable)
				}
			}
		}
	}

	format := docFormatForTx(col, meta)
	docs, rawJSONs, err := encodeRowSchemaValuesForTx(newSchema, newRows, format)
	if err != nil {
		return nil, err
	}
	recs := make([]collections.DocumentRecord, len(ids))
	for i := range ids {
		recs[i] = collections.DocumentRecord{ID: ids[i], Document: docs[i]}
	}

	newMeta := meta
	newMeta.Options.RowSchema = newSchema
	if meta.Options.DeclaredColumns != nil && len(*meta.Options.DeclaredColumns) > 0 {
		declared := make([]string, len(newCols))
		for i, nc := range newCols {
			declared[i] = nc.Name
		}
		newMeta.Options.DeclaredColumns = &declared
	}
	newMeta.Indexes = nil
	for _, ix := range meta.Indexes {
		if !dropIdx[ix.Name] {
			newMeta.Indexes = append(newMeta.Indexes, ix)
		}
	}

	if err := c.activeTx.StageReplaceAllDocuments(stmt.Table, recs); err != nil {
		return nil, err
	}
	if format == collections.DocumentFormatTemplateV1 {
		delete(c.stagedTemplateJSON, stmt.Table)
		for i := range ids {
			if len(rawJSONs) > i {
				setStagedTemplateJSON(&c.stagedTemplateJSON, stmt.Table, ids[i], rawJSONs[i])
			}
		}
	}
	if err := c.activeTx.StageAlterMeta(stmt.Table, newMeta); err != nil {
		return nil, err
	}
	return driver.RowsAffected(0), nil
}

// extractRowSchemaValuesFromTx reads all visible rows in table from tx and
// converts them into RowValues conforming to meta.Options.RowSchema.
func extractRowSchemaValuesFromTx(
	ctx context.Context,
	col *collections.Collection,
	tx *collections.Transaction,
	stagedTemplateJSON map[string]map[string][]byte,
	table string,
	meta collections.CollectionMeta,
) ([][]byte, [][]collections.RowValue, error) {
	schema := meta.Options.RowSchema
	paths := make([]string, len(schema.Columns))
	for i, sc := range schema.Columns {
		paths[i] = sc.Name
	}
	docFmt := docFormatForTx(col, meta)
	var proj *collections.RowFieldProjector
	if col != nil && len(paths) > 0 {
		var err error
		proj, err = col.NewRowFieldProjector(paths, collections.RowFieldProjectorOptions{})
		if err != nil {
			return nil, nil, err
		}
		defer func() { _ = proj.Close() }()
	}
	scalars := make([]collections.ProjectedScalar, len(paths))
	tuple := make([]query.Value, len(paths))

	var ids [][]byte
	var rows [][]collections.RowValue
	_, err := tx.Scan(table, math.MaxInt, func(rec collections.DocumentRecord) (bool, error) {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if docFmt == collections.DocumentFormatTemplateV1 {
			if stagedRaw, ok := lookupStagedTemplateJSON(stagedTemplateJSON, table, rec.ID); ok {
				if err := extractJSONFieldsForTx(stagedRaw, paths, schema, tuple); err != nil {
					return false, err
				}
			} else if proj != nil {
				if _, err := proj.Extract(rec.Document, scalars); err != nil {
					return false, err
				}
				if err := fillTupleFromScalarsForTx(col, docFmt, rec.Document, paths, scalars, tuple); err != nil {
					return false, err
				}
			} else {
				if err := extractDocFieldsWithoutColForTx(docFmt, rec.Document, paths, schema, tuple); err != nil {
					return false, err
				}
			}
		} else if proj != nil {
			if _, err := proj.Extract(rec.Document, scalars); err != nil {
				return false, err
			}
			if err := fillTupleFromScalarsForTx(col, docFmt, rec.Document, paths, scalars, tuple); err != nil {
				return false, err
			}
		} else {
			if err := extractDocFieldsWithoutColForTx(docFmt, rec.Document, paths, schema, tuple); err != nil {
				return false, err
			}
		}
		rvRow := make([]collections.RowValue, len(schema.Columns))
		for ci, sc := range schema.Columns {
			if sc.Name == "_id" && tuple[ci].IsNullOrMissing() {
				rvRow[ci] = collections.RowString(string(rec.ID))
				continue
			}
			rv, cErr := queryValueToRowValueForCol(tuple[ci], sc)
			if cErr != nil {
				return false, cErr
			}
			rvRow[ci] = rv
		}
		ids = append(ids, append([]byte(nil), rec.ID...))
		rows = append(rows, rvRow)
		return true, nil
	})
	if err != nil {
		return nil, nil, err
	}
	return ids, rows, nil
}

// commitActiveTx commits the connection's active transaction, handling both
// pure-DML transactions (fast path) and transactions containing staged DDL.
func (c *sqlConn) commitActiveTx(ctx context.Context, tx *collections.Transaction) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := c.validateDeferredFKChecksInTx(ctx, tx, nil); err != nil {
		if c.connector != nil {
			cleanupRolledBackSerialSequences(c.connector.mgr, tx)
		}
		unlockRead := c.detachTxDDLUnlock()
		c.clearActiveTx(tx)
		defer releaseTxDDLUnlock(unlockRead)
		_ = tx.Abort()
		return err
	}
	ddlOps := c.txDDLOps
	tempTables := c.txTempTables
	typeBindings := c.txTypeBindings
	stagedTemplateJSON := c.stagedTemplateJSON
	unlockRead := c.detachTxDDLUnlock()
	c.clearActiveTx(tx)

	if !tx.HasStagedDDL() && len(ddlOps) == 0 {
		defer releaseTxDDLUnlock(unlockRead)
		if err := ctx.Err(); err != nil {
			_ = tx.Abort()
			return err
		}
		if err := tx.Commit(ctx); err != nil {
			_ = tx.Abort()
			return err
		}
		return nil
	}

	// Release shared DDL read lock before acquiring exclusive DDL barrier lock
	// so concurrent transactions can never deadlock on lock upgrade.
	releaseTxDDLUnlock(unlockRead)
	return c.commitActiveTxWithDDL(ctx, tx, ddlOps, tempTables, typeBindings, stagedTemplateJSON)
}

func (c *sqlConn) commitActiveTxWithDDL(
	ctx context.Context,
	tx *collections.Transaction,
	ddlOps []txDDLOp,
	tempTables map[string]bool,
	typeBindings map[string]map[string]string,
	stagedTemplateJSON map[string]map[string][]byte,
) error {
	mgr := c.connector.mgr
	if err := ctx.Err(); err != nil {
		cleanupRolledBackSerialSequences(mgr, tx)
		_ = tx.Abort()
		return err
	}

	unlockBarrier, err := acquireTableWriteLock(ctx, mgr, txDDLBarrierLockKey)
	if err != nil {
		cleanupRolledBackSerialSequences(mgr, tx)
		_ = tx.Abort()
		return err
	}
	defer unlockBarrier()

	stagedList := tx.StagedDDLCollections()

	// Pre-flight validation before mutating CollectionManager:
	// 1. Validate MVCC conflicts on non-DDL touched collections.
	if err := tx.Validate(ctx); err != nil {
		cleanupRolledBackSerialSequences(mgr, tx)
		_ = tx.Abort()
		return err
	}
	// 2. Verify catalog preconditions for every staged DDL collection.
	for _, st := range stagedList {
		if st.StagedCreated && !st.ExistedInSnap {
			exists, eErr := tableExists(mgr, st.Name)
			if eErr != nil {
				cleanupRolledBackSerialSequences(mgr, tx)
				_ = tx.Abort()
				return eErr
			}
			if exists {
				cleanupRolledBackSerialSequences(mgr, tx)
				_ = tx.Abort()
				return fmt.Errorf("treedb/sql: table %q already exists", st.Name)
			}
		} else if st.ExistedInSnap {
			if err := tx.CheckCollectionUnchanged(st.Name); err != nil {
				cleanupRolledBackSerialSequences(mgr, tx)
				_ = tx.Abort()
				return err
			}
		}
	}

	droppedSet := make(map[string]bool)
	earlyPhaseSet := make(map[string]bool)
	for _, st := range stagedList {
		if st.StagedDropped {
			droppedSet[st.Name] = true
			continue
		}
		if st.StagedCreated || (st.SchemaAltered && st.ExistedInSnap) {
			earlyPhaseSet[st.Name] = true
		}
	}

	if err := validateReferencedUserTypesExist(mgr, typeBindings, droppedSet); err != nil {
		cleanupRolledBackSerialSequences(mgr, tx)
		_ = tx.Abort()
		return err
	}

	// 3. Re-validate pending UNIQUE B-tree indexes on existing non-dropped,
	// non-early-phase tables against final RYOW state before Phase 1/4 so
	// duplicates inserted after CREATE UNIQUE INDEX cannot commit partially.
	validatedUnique := make(map[string]bool)
	for _, op := range ddlOps {
		if op.kind != txDDLOpCreateIndex || op.createIdx == nil || op.createIdx.Kind != IndexKindBTree || !op.createIdx.Unique {
			continue
		}
		if droppedSet[op.table] || earlyPhaseSet[op.table] {
			continue
		}
		meta, mErr := tx.Meta(op.table)
		if mErr != nil {
			cleanupRolledBackSerialSequences(mgr, tx)
			_ = tx.Abort()
			return mErr
		}
		for _, def := range meta.Indexes {
			if def.Name != op.createIdx.Name || !def.Unique {
				continue
			}
			key := op.table + "\x00" + def.Name
			if validatedUnique[key] {
				break
			}
			if vErr := validateUniqueIndexInTx(ctx, mgr, tx, stagedTemplateJSON, op.table, meta, def); vErr != nil {
				cleanupRolledBackSerialSequences(mgr, tx)
				_ = tx.Abort()
				return vErr
			}
			validatedUnique[key] = true
			break
		}
	}

	var undoFns []func()
	var cleanupBackups []string
	var newTempOwners []struct {
		name  string
		token uint64
	}
	runUndo := func() {
		for i := len(undoFns) - 1; i >= 0; i-- {
			undoFns[i]()
		}
		for _, st := range stagedList {
			if st.StagedCreated && !st.ExistedInSnap {
				resetTableSerialSequences(mgr, st.Name)
			}
		}
		_ = tx.Abort()
	}

	// Track tables whose final schema+indexes were already published in Phases 1-3
	// so Phase 5 skips redundant index DDL on them.
	publishedInEarlyPhase := make(map[string]bool, len(stagedList))

	// Phase 1: Create newly created tables (not previously in snapshot) and bind
	// them to tx so Phase 4 (tx.Commit) atomically populates their staged rows.
	for _, st := range stagedList {
		if !st.StagedCreated || st.ExistedInSnap {
			continue
		}
		_, existed, cErr := mgr.CreateCollectionWithStatus(st.Meta)
		if cErr != nil {
			runUndo()
			return cErr
		}
		if existed {
			runUndo()
			return fmt.Errorf("treedb/sql: table %q already exists", st.Name)
		}
		tblName := st.Name
		undoFns = append(undoFns, func() {
			_, _ = mgr.DropCollection(tblName)
		})
		if tempTables[tblName] {
			token := nextTempOwnerSeq.Add(1)
			key := makeTableLockKey(mgr, tblName)
			tempTableOwnerMu.Lock()
			tempTableOwners[key] = token
			tempTableOwnerMu.Unlock()
			newTempOwners = append(newTempOwners, struct {
				name  string
				token uint64
			}{name: tblName, token: token})
			undoFns = append(undoFns, func() {
				tempTableOwnerMu.Lock()
				if tempTableOwners[key] == token {
					delete(tempTableOwners, key)
				}
				tempTableOwnerMu.Unlock()
			})
		}
		if bErr := tx.BindCreatedCollection(tblName); bErr != nil {
			runUndo()
			return bErr
		}
		publishedInEarlyPhase[tblName] = true
	}

	// Phase 2 & 3: Handle dropped-and-recreated tables (StagedCreated && ExistedInSnap)
	// and schema-altered existing tables (SchemaAltered && ExistedInSnap && !StagedDropped).
	// Stage final schema+rows into a temporary collection, move original to a backup
	// name for atomic undo, and rename the replacement into place.
	for _, st := range stagedList {
		if st.StagedDropped {
			continue
		}
		isRecreate := st.StagedCreated && st.ExistedInSnap
		isSchemaAlter := st.SchemaAltered && st.ExistedInSnap && !st.StagedCreated
		if !isRecreate && !isSchemaAlter {
			continue
		}
		tblName := st.Name
		var origCol *collections.Collection
		var policy collections.RLSPolicy
		if !isRecreate {
			origCol = openCollectionOptionalInTx(mgr, tx, tblName)
			if origCol != nil {
				policy = origCol.RLSPolicy()
			}
		}
		backupName, swapErr := stageAndSwapTxTable(ctx, mgr, tx, stagedTemplateJSON, origCol, tblName, st.Meta, policy)
		if swapErr != nil {
			runUndo()
			return swapErr
		}
		cleanupBackups = append(cleanupBackups, backupName)
		undoFns = append(undoFns, func() {
			_ = mgr.RenameCollection(backupName, tblName, true)
		})
		tx.ClearCollectionForCommit(tblName)
		publishedInEarlyPhase[tblName] = true
	}

	// Phase 4: Commit all remaining DML writes (newly created tables + untouched
	// existing tables + index-only-altered tables) via standard MVCC tx.Commit.
	if err := tx.Commit(ctx); err != nil {
		runUndo()
		return err
	}

	// Phase 4 succeeded: always clean up backup collections and register
	// committed temp table ownership even if Phase 5 or Phase 6 fails.
	defer func() {
		for _, bName := range cleanupBackups {
			_, _ = mgr.DropCollection(bName)
		}
		for _, nt := range newTempOwners {
			c.trackTempTable(nt.name, nt.token)
		}
	}()

	// Phase 5: Apply index-only DDL ops on existing non-altered, non-dropped tables.
	// Because Phase 4 already committed all staged DML, CreateIndex backfills
	// both pre-existing and newly inserted rows.
	for _, op := range ddlOps {
		if droppedSet[op.table] || publishedInEarlyPhase[op.table] {
			continue
		}
		switch op.kind {
		case txDDLOpCreateIndex:
			if err := execCreateIndexWithBarrier(ctx, mgr, op.createIdx, false); err != nil {
				return err
			}
		case txDDLOpDropIndex:
			if err := execDropIndexWithBarrier(ctx, mgr, op.dropIdx, false); err != nil {
				return err
			}
		}
	}

	// Phase 6: Drop tables staged for deletion.
	for _, st := range stagedList {
		if !st.StagedDropped || !st.ExistedInSnap {
			continue
		}
		dropped, dErr := mgr.DropCollection(st.Name)
		if dErr != nil {
			return dErr
		}
		if dropped {
			resetTableSerialSequences(mgr, st.Name)
			_ = deleteTableColumnUserTypes(ctx, mgr, st.Name)
			tempTableOwnerMu.Lock()
			delete(tempTableOwners, makeTableLockKey(mgr, st.Name))
			tempTableOwnerMu.Unlock()
		}
		c.untrackTempTable(st.Name)
	}

	for tbl, cols := range typeBindings {
		if droppedSet[tbl] || len(cols) == 0 {
			_ = deleteTableColumnUserTypes(ctx, mgr, tbl)
			continue
		}
		if err := persistTableColumnBindingsMap(ctx, mgr, tbl, cols); err != nil {
			return err
		}
	}

	return nil
}

// stageAndSwapTxTable stages the final schema + RYOW rows of table into a
// temporary collection, moves the live table to a backup name, and renames the
// temporary collection into place. Returns the backup collection name so the
// caller can restore it on undo or drop it on final commit.
func stageAndSwapTxTable(
	ctx context.Context,
	mgr *collections.CollectionManager,
	tx *collections.Transaction,
	stagedTemplateJSON map[string]map[string][]byte,
	origCol *collections.Collection,
	table string,
	finalMeta collections.CollectionMeta,
	policy collections.RLSPolicy,
) (string, error) {
	var tempName string
	for attempt := 0; attempt < 32; attempt++ {
		cand := fmt.Sprintf("__treedb_sql_alter_%d_%d", time.Now().UnixNano(), alterTempSeq.Add(1))
		tempMeta := finalMeta
		tempMeta.Name = cand
		_, existed, cErr := mgr.CreateCollectionWithStatus(tempMeta)
		if cErr != nil {
			return "", cErr
		}
		if !existed {
			tempName = cand
			break
		}
	}
	if tempName == "" {
		return "", fmt.Errorf("treedb/sql: failed to allocate staging collection for transactional DDL on %q", table)
	}
	swapped := false
	defer func() {
		if !swapped {
			_, _ = mgr.DropCollection(tempName)
		}
	}()

	tempCol, err := mgr.OpenCollection(tempName)
	if err != nil {
		return "", err
	}
	if policy.Enabled {
		tempCol.SetRLSPolicy(policy)
	}

	if finalMeta.Options.RowSchema != nil {
		ids, rows, err := extractRowSchemaValuesFromTx(ctx, origCol, tx, stagedTemplateJSON, table, finalMeta)
		if err != nil {
			return "", err
		}
		const chunkSize = 1024
		for start := 0; start < len(ids); start += chunkSize {
			if err := ctx.Err(); err != nil {
				return "", err
			}
			end := min(start+chunkSize, len(ids))
			if _, err := tempCol.InsertRowBatchContext(ctx, ids[start:end], rows[start:end]); err != nil {
				return "", err
			}
		}
	} else {
		format := docFormatForTx(origCol, finalMeta)
		var mat *collections.StoredDocumentJSONMaterializer
		if format == collections.DocumentFormatTemplateV1 && origCol != nil {
			mat, err = origCol.NewStoredDocumentJSONMaterializer()
			if err != nil {
				return "", err
			}
			defer func() { _ = mat.Close() }()
		}
		var savedIDs [][]byte
		var savedDocs [][]byte
		_, err := tx.Scan(table, math.MaxInt, func(rec collections.DocumentRecord) (bool, error) {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			rawDoc := rec.Document
			if format == collections.DocumentFormatTemplateV1 {
				if stagedRaw, ok := lookupStagedTemplateJSON(stagedTemplateJSON, table, rec.ID); ok {
					var enc collections.TemplateV1Encoder
					encoded, encErr := enc.EncodeDocumentJSON(stagedRaw)
					if encErr != nil {
						return false, encErr
					}
					rawDoc = encoded
				} else if mat != nil {
					env, envErr := mat.StoredDocumentTemplateV1IngestEnvelope(rawDoc)
					if envErr != nil {
						return false, envErr
					}
					rawDoc = env
				}
			}
			savedIDs = append(savedIDs, append([]byte(nil), rec.ID...))
			savedDocs = append(savedDocs, append([]byte(nil), rawDoc...))
			return true, nil
		})
		if err != nil {
			return "", err
		}
		const chunkSize = 1024
		for start := 0; start < len(savedIDs); start += chunkSize {
			if err := ctx.Err(); err != nil {
				return "", err
			}
			end := min(start+chunkSize, len(savedIDs))
			if _, err := tempCol.InsertBatchContext(ctx, savedIDs[start:end], savedDocs[start:end]); err != nil {
				return "", err
			}
		}
	}

	backupName := fmt.Sprintf("__treedb_sql_alter_bak_%d_%d", time.Now().UnixNano(), alterTempSeq.Add(1))
	if err := mgr.RenameCollection(table, backupName, false); err != nil {
		if errors.Is(err, collections.ErrRenameCollectionUnsupported) {
			return "", fmt.Errorf("%w: %v", ErrUnsupportedSQL, err)
		}
		return "", err
	}
	if err := mgr.RenameCollection(tempName, table, true); err != nil {
		_ = mgr.RenameCollection(backupName, table, true)
		if errors.Is(err, collections.ErrRenameCollectionUnsupported) {
			return "", fmt.Errorf("%w: %v", ErrUnsupportedSQL, err)
		}
		return "", err
	}
	swapped = true
	if policy.Enabled {
		if newCol, oErr := mgr.OpenCollection(table); oErr == nil {
			newCol.SetRLSPolicy(policy)
		}
	}
	return backupName, nil
}
