package sql

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/query"
)

// reservedTypesCollection persists user-defined SQL types (ENUM and composite)
// and table-column user-type bindings across DB restarts.
//
// Document key layout inside _treedb_sql_types (DocumentFormatJSON):
//   - "type:<canonical_name>" -> persistedUserType JSON
//   - "col:<table_name>"      -> persistedTableTypeBindings JSON
const (
	reservedTypesCollection = "_treedb_sql_types"
	typeLookupPrefix        = "\x00pgtype\x00"
	typeTxColLookupPrefix   = "\x00pgtype_txcol\x00"

	typeSQLStateInvalidTextRepresentation = "22P02"
	typeSQLStateDuplicateColumn           = "42701"
	typeSQLStateDependentObjects          = "2BP01"
)

// UserTypeKind identifies a user-defined PostgreSQL type kind.
type UserTypeKind string

const (
	UserTypeEnum      UserTypeKind = "enum"
	UserTypeComposite UserTypeKind = "composite"
	UserTypeDomain    UserTypeKind = "domain"
)

// CompositeFieldDef declares one attribute of a composite type.
type CompositeFieldDef struct {
	Name       string `json:"name"`
	TypeName   string `json:"type_name"`
	VectorDims int    `json:"vector_dims,omitempty"`
}

// CreateTypeStmt represents CREATE TYPE [schema.]name AS ENUM (...) or AS (...).
type CreateTypeStmt struct {
	Name       string
	Kind       UserTypeKind
	EnumLabels []string
	Fields     []CompositeFieldDef
}

func (*CreateTypeStmt) stmtNode() {}

// DropTypeStmt represents DROP TYPE [IF EXISTS] name [, ...] [CASCADE | RESTRICT].
type DropTypeStmt struct {
	Names    []string
	IfExists bool
	Cascade  bool
}

func (*DropTypeStmt) stmtNode() {}

type persistedUserType struct {
	Name           string                 `json:"name"`
	Kind           UserTypeKind           `json:"kind"`
	EnumLabels     []string               `json:"enum_labels,omitempty"`
	Fields         []CompositeFieldDef    `json:"fields,omitempty"`
	BaseType       string                 `json:"base_type,omitempty"`
	BaseVectorDims int                    `json:"base_vector_dims,omitempty"`
	StorageType    string                 `json:"storage_type,omitempty"`
	NotNull        bool                   `json:"not_null,omitempty"`
	DefaultExpr    string                 `json:"default_expr,omitempty"`
	DomainChecks   []persistedDomainCheck `json:"domain_checks,omitempty"`
	resolvedParent *persistedUserType     `json:"-"`
}

type persistedTableTypeBindings struct {
	Table   string            `json:"table"`
	Columns map[string]string `json:"columns"` // column name -> canonical user type name
}

func typeErr(code, format string, a ...any) error {
	return &SQLStateError{Code: code, Message: fmt.Sprintf(format, a...)}
}

func normalizeUserTypeName(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	if strings.HasPrefix(s, "public.") && len(s) > len("public.") {
		return s[len("public."):]
	}
	return s
}

func (p *parser) parseUserTypeName() (string, error) {
	first, err := p.expectIdent()
	if err != nil {
		return "", err
	}
	if p.cur.Kind != TokDot {
		if first == "" {
			return "", fmt.Errorf("%w: type name cannot be empty", ErrSyntax)
		}
		return normalizeUserTypeName(first), nil
	}
	p.advance()
	second, err := p.expectIdent()
	if err != nil {
		return "", err
	}
	if first == "" || second == "" {
		return "", fmt.Errorf("%w: schema-qualified type name cannot have empty parts", ErrSyntax)
	}
	if p.cur.Kind == TokDot {
		return "", fmt.Errorf("%w: improper qualified type name (too many dotted names)", ErrSyntax)
	}
	if strings.EqualFold(first, "public") {
		return normalizeUserTypeName(second), nil
	}
	return normalizeUserTypeName(first + "." + second), nil
}

// parseCreateType parses CREATE TYPE [schema.]name AS ENUM (...) | AS (...). Cursor is on TYPE.
func (p *parser) parseCreateType() (Stmt, error) {
	p.advance() // consume TYPE
	name, err := p.parseUserTypeName()
	if err != nil {
		return nil, err
	}
	if p.cur.Kind == TokEOF || p.cur.Kind == TokSemicolon {
		return nil, fmt.Errorf("%w: shell types (CREATE TYPE without AS) are not supported", ErrUnsupportedSQL)
	}
	if p.cur.Kind == TokLParen {
		return nil, fmt.Errorf("%w: base C-language types (CREATE TYPE name (...)) are not supported", ErrUnsupportedSQL)
	}
	if p.cur.Kind != TokAs {
		return nil, fmt.Errorf("%w: expected AS after CREATE TYPE %s, got %q at offset %d", ErrSyntax, name, p.cur.Raw, p.cur.Pos)
	}
	p.advance() // consume AS

	if p.isIdentWord("ENUM") {
		p.advance()
		if _, err := p.expect(TokLParen); err != nil {
			return nil, err
		}
		var labels []string
		if p.cur.Kind != TokRParen {
			for {
				if p.cur.Kind != TokString {
					return nil, fmt.Errorf("%w: expected string literal enum label, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
				}
				lbl, err := decodeSQLStringToken(p.cur)
				if err != nil {
					return nil, err
				}
				p.advance()
				labels = append(labels, lbl)
				if p.cur.Kind != TokComma {
					break
				}
				p.advance()
			}
		}
		if _, err := p.expect(TokRParen); err != nil {
			return nil, err
		}
		return &CreateTypeStmt{Name: name, Kind: UserTypeEnum, EnumLabels: labels}, nil
	}

	if p.isIdentWord("RANGE") {
		return nil, fmt.Errorf("%w: range types (CREATE TYPE ... AS RANGE) are not supported", ErrUnsupportedSQL)
	}

	if p.cur.Kind == TokLParen {
		p.advance()
		var fields []CompositeFieldDef
		if p.cur.Kind != TokRParen {
			for {
				fname, err := p.expectIdent()
				if err != nil {
					return nil, err
				}
				typeName, vecDims, err := p.parseSQLColumnType()
				if err != nil {
					return nil, err
				}
				if p.isIdentWord("COLLATE") {
					if _, err := p.parseCollateClause(); err != nil {
						return nil, err
					}
				}
				fields = append(fields, CompositeFieldDef{Name: fname, TypeName: typeName, VectorDims: vecDims})
				if p.cur.Kind != TokComma {
					break
				}
				p.advance()
			}
		}
		if _, err := p.expect(TokRParen); err != nil {
			return nil, err
		}
		return &CreateTypeStmt{Name: name, Kind: UserTypeComposite, Fields: fields}, nil
	}

	if p.cur.Kind == TokEOF {
		return nil, fmt.Errorf("%w: unexpected EOF after CREATE TYPE %s AS", ErrSyntax, name)
	}
	return nil, fmt.Errorf("%w: CREATE TYPE ... AS %s is not supported", ErrUnsupportedSQL, strings.ToUpper(p.cur.Raw))
}

// parseDropType parses DROP TYPE [IF EXISTS] name [, ...] [CASCADE | RESTRICT]. Cursor is on TYPE.
func (p *parser) parseDropType() (Stmt, error) {
	p.advance() // consume TYPE
	stmt := &DropTypeStmt{}
	if p.isIdentWord("IF") {
		p.advance()
		if p.cur.Kind != TokExists {
			return nil, fmt.Errorf("%w: expected EXISTS after IF, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
		}
		p.advance()
		stmt.IfExists = true
	}
	for {
		name, err := p.parseUserTypeName()
		if err != nil {
			return nil, err
		}
		stmt.Names = append(stmt.Names, name)
		if p.cur.Kind != TokComma {
			break
		}
		p.advance()
	}
	if p.isIdentWord("CASCADE") {
		p.advance()
		stmt.Cascade = true
	} else if p.isIdentWord("RESTRICT") {
		p.advance()
	}
	return stmt, nil
}

func openOrCreateTypesCollection(mgr *collections.CollectionManager) (*collections.Collection, error) {
	col, err := mgr.OpenCollection(reservedTypesCollection)
	if !errors.Is(err, collections.ErrCollectionNotFound) {
		return col, err
	}
	meta := collections.CollectionMeta{
		Name:    reservedTypesCollection,
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}
	if _, _, err = mgr.CreateCollectionWithStatus(meta); err != nil {
		return nil, err
	}
	return mgr.OpenCollection(reservedTypesCollection)
}

func putTypesDoc(col *collections.Collection, id, payload []byte) error {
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

func scanAllTypesDocs(col *collections.Collection) ([]collections.DocumentRecord, error) {
	var out []collections.DocumentRecord
	var afterID []byte
	for {
		var lastID []byte
		more, err := col.ScanDocumentsAfterFunc(afterID, 256, func(rec collections.DocumentRecord) (bool, error) {
			idCopy := append([]byte(nil), rec.ID...)
			out = append(out, collections.DocumentRecord{ID: idCopy, Document: append([]byte(nil), rec.Document...)})
			lastID = idCopy
			return true, nil
		})
		if err != nil {
			return nil, err
		}
		if !more || len(lastID) == 0 {
			break
		}
		afterID = lastID
	}
	return out, nil
}

func lookupUserType(mgr *collections.CollectionManager, rawName string) (*persistedUserType, bool, error) {
	name := normalizeUserTypeName(rawName)
	if mgr == nil || name == "" {
		return nil, false, nil
	}
	col, err := mgr.OpenCollection(reservedTypesCollection)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			return nil, false, nil
		}
		return nil, false, err
	}
	raw, err := col.Get([]byte("type:" + name))
	if err != nil || len(raw) == 0 {
		return nil, false, err
	}
	var ut persistedUserType
	if err := json.Unmarshal(raw, &ut); err != nil {
		return nil, false, fmt.Errorf("treedb/sql: corrupt user type metadata for %q: %w", name, err)
	}
	if ut.Kind == UserTypeDomain {
		resolveDomainParentsInCollection(col, &ut, 0)
	}
	return &ut, true, nil
}

// ExecCreateType executes CREATE TYPE for ENUM and composite types.
func ExecCreateType(ctx context.Context, mgr *collections.CollectionManager, stmt *CreateTypeStmt) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if mgr == nil {
		return errors.New("treedb/sql: nil CollectionManager")
	}
	if stmt == nil {
		return fmt.Errorf("%w: nil CREATE TYPE statement", ErrSyntax)
	}
	name := normalizeUserTypeName(stmt.Name)
	if name == "" {
		return fmt.Errorf("%w: type name cannot be empty", ErrSyntax)
	}
	if strings.HasPrefix(name, "pg_catalog.") {
		return typeErr(sqlStateReservedName, "permission denied to create %q", name)
	}

	unlock, err := acquireTableWriteLock(ctx, mgr, reservedTypesCollection)
	if err != nil {
		return err
	}
	defer unlock()

	col, err := openOrCreateTypesCollection(mgr)
	if err != nil {
		return err
	}
	docID := []byte("type:" + name)
	if existing, err := col.Get(docID); err != nil {
		return err
	} else if len(existing) > 0 {
		return typeErr(sqlStateDuplicateObject, "type %q already exists", name)
	}

	rec := persistedUserType{Name: name, Kind: stmt.Kind}
	switch stmt.Kind {
	case UserTypeEnum:
		seen := make(map[string]struct{}, len(stmt.EnumLabels))
		for _, lbl := range stmt.EnumLabels {
			if _, dup := seen[lbl]; dup {
				return typeErr(sqlStateDuplicateObject, "enum label %q used more than once", lbl)
			}
			seen[lbl] = struct{}{}
		}
		rec.EnumLabels = append([]string(nil), stmt.EnumLabels...)
	case UserTypeComposite:
		seen := make(map[string]struct{}, len(stmt.Fields))
		for _, f := range stmt.Fields {
			lower := strings.ToLower(f.Name)
			if _, dup := seen[lower]; dup {
				return typeErr(typeSQLStateDuplicateColumn, "column name %q specified more than once", f.Name)
			}
			seen[lower] = struct{}{}
			if _, err := mapSQLColumnType(ColumnDef{Name: f.Name, TypeName: f.TypeName, VectorDims: f.VectorDims}); err != nil {
				ftName := normalizeUserTypeName(f.TypeName)
				if rawFT, gErr := col.Get([]byte("type:" + ftName)); gErr != nil {
					return gErr
				} else if len(rawFT) == 0 {
					return typeErr(sqlStateUndefinedObject, "type %q does not exist", ftName)
				}
			}
		}
		rec.Fields = append([]CompositeFieldDef(nil), stmt.Fields...)
	default:
		return fmt.Errorf("%w: unsupported CREATE TYPE kind %q", ErrUnsupportedSQL, stmt.Kind)
	}

	payload, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	return putTypesDoc(col, docID, payload)
}

// ExecDropType executes DROP TYPE [IF EXISTS] name [, ...] [CASCADE | RESTRICT].
func ExecDropType(ctx context.Context, mgr *collections.CollectionManager, stmt *DropTypeStmt) error {
	if stmt == nil || len(stmt.Names) == 0 {
		return fmt.Errorf("%w: nil or empty DROP TYPE statement", ErrSyntax)
	}
	return execDropUserTypes(ctx, mgr, stmt.Names, stmt.IfExists, stmt.Cascade, false)
}

func execDropUserTypes(ctx context.Context, mgr *collections.CollectionManager, names []string, ifExists, cascade, requireDomain bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if mgr == nil {
		return errors.New("treedb/sql: nil CollectionManager")
	}
	if len(names) == 0 {
		return fmt.Errorf("%w: nil or empty DROP TYPE statement", ErrSyntax)
	}

	unlockBarrier, err := acquireTableWriteLock(ctx, mgr, txDDLBarrierLockKey)
	if err != nil {
		return err
	}
	barrierLocked := true
	defer func() {
		if barrierLocked && unlockBarrier != nil {
			unlockBarrier()
		}
	}()

	unlock, err := acquireTableWriteLock(ctx, mgr, reservedTypesCollection)
	if err != nil {
		return err
	}
	locked := true
	defer func() {
		if locked && unlock != nil {
			unlock()
		}
	}()

	col, err := mgr.OpenCollection(reservedTypesCollection)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			if ifExists {
				return nil
			}
			return typeErr(sqlStateUndefinedObject, "type %q does not exist", normalizeUserTypeName(names[0]))
		}
		return err
	}

	dropSet := make(map[string]struct{}, len(names))
	var toDrop []string
	for _, rawName := range names {
		name := normalizeUserTypeName(rawName)
		if _, seen := dropSet[name]; seen {
			continue
		}
		raw, err := col.Get([]byte("type:" + name))
		if err != nil {
			return err
		}
		if len(raw) == 0 {
			if ifExists {
				continue
			}
			return typeErr(sqlStateUndefinedObject, "type %q does not exist", name)
		}
		if requireDomain {
			var ut persistedUserType
			if json.Unmarshal(raw, &ut) == nil && ut.Kind != UserTypeDomain {
				return typeErr(typeSQLStateWrongObjectType, "%q is not a domain", name)
			}
		}
		dropSet[name] = struct{}{}
		toDrop = append(toDrop, name)
	}
	if len(toDrop) == 0 {
		return nil
	}

	docs, err := scanAllTypesDocs(col)
	if err != nil {
		return err
	}
	allTypes := make(map[string]*persistedUserType)
	var allBindings []*persistedTableTypeBindings
	for _, d := range docs {
		switch idStr := string(d.ID); {
		case strings.HasPrefix(idStr, "type:"):
			var ut persistedUserType
			if json.Unmarshal(d.Document, &ut) == nil {
				allTypes[ut.Name] = &ut
			}
		case strings.HasPrefix(idStr, "col:"):
			var b persistedTableTypeBindings
			if json.Unmarshal(d.Document, &b) == nil {
				allBindings = append(allBindings, &b)
			}
		}
	}

	// Enforce RESTRICT or transitively expand CASCADE across dependent composite types and domains.
	for added := true; added; {
		added = false
		for tName, ut := range allTypes {
			if _, dropping := dropSet[tName]; dropping {
				continue
			}
			switch ut.Kind {
			case UserTypeComposite:
				for _, f := range ut.Fields {
					if dep := normalizeUserTypeName(f.TypeName); func() bool { _, ok := dropSet[dep]; return ok }() {
						if !cascade {
							return typeErr(typeSQLStateDependentObjects, "cannot drop type %s because other objects depend on it", dep)
						}
						dropSet[tName] = struct{}{}
						toDrop = append(toDrop, tName)
						added = true
						break
					}
				}
			case UserTypeDomain:
				if dep := normalizeUserTypeName(ut.BaseType); func() bool { _, ok := dropSet[dep]; return ok }() {
					if !cascade {
						return typeErr(typeSQLStateDependentObjects, "cannot drop type %s because other objects depend on it", dep)
					}
					dropSet[tName] = struct{}{}
					toDrop = append(toDrop, tName)
					added = true
				}
			}
		}
	}

	var deleteBindingTables []string
	tableColsToDrop := make(map[string][]string)
	for _, b := range allBindings {
		exists, tErr := tableExists(mgr, b.Table)
		if tErr != nil {
			return tErr
		}
		if !exists {
			deleteBindingTables = append(deleteBindingTables, b.Table)
			continue
		}
		for colName, typeName := range b.Columns {
			if _, dropping := dropSet[typeName]; dropping {
				if !cascade {
					return typeErr(typeSQLStateDependentObjects, "cannot drop type %s because other objects depend on it", typeName)
				}
				tableColsToDrop[b.Table] = append(tableColsToDrop[b.Table], colName)
			}
		}
	}

	if len(tableColsToDrop) > 0 {
		// Release the types catalog and DDL barrier locks before invoking
		// ALTER TABLE DROP COLUMN (which acquires txDDLBarrierLockKey itself).
		locked = false
		unlock()
		barrierLocked = false
		unlockBarrier()
		for tbl, colNames := range tableColsToDrop {
			actions := make([]AlterTableAction, len(colNames))
			for i, colName := range colNames {
				actions[i] = AlterTableAction{
					Kind:     AlterActionDropColumn,
					Column:   colName,
					IfExists: true,
					Cascade:  true,
				}
			}
			if err := ExecAlterTable(ctx, mgr, &AlterTableStmt{Table: tbl, Actions: actions}); err != nil {
				return err
			}
		}
		var bErr, lErr error
		unlockBarrier, bErr = acquireTableWriteLock(ctx, mgr, txDDLBarrierLockKey)
		if bErr != nil {
			return bErr
		}
		barrierLocked = true
		unlock, lErr = acquireTableWriteLock(ctx, mgr, reservedTypesCollection)
		if lErr != nil {
			return lErr
		}
		locked = true
		col, err = mgr.OpenCollection(reservedTypesCollection)
		if err != nil {
			if errors.Is(err, collections.ErrCollectionNotFound) {
				return nil
			}
			return err
		}
	}

	for _, tbl := range deleteBindingTables {
		if err := col.Delete([]byte("col:" + tbl)); err != nil {
			return err
		}
	}
	for _, name := range toDrop {
		if err := col.Delete([]byte("type:" + name)); err != nil {
			return err
		}
	}
	return nil
}

// mapSQLColumnTypeWithMgr resolves built-in SQL column types first and falls
// back to registered user-defined ENUM/composite types in _treedb_sql_types.
func mapSQLColumnTypeWithMgr(mgr *collections.CollectionManager, col ColumnDef) (mappedSQLColumnType, error) {
	mc, err := mapSQLColumnType(col)
	if err == nil || mgr == nil {
		return mc, err
	}
	ut, ok, lErr := lookupUserType(mgr, col.TypeName)
	if lErr != nil {
		return mappedSQLColumnType{}, lErr
	}
	if ok && (ut.Kind == UserTypeEnum || ut.Kind == UserTypeComposite) {
		return mapSQLColumnType(ColumnDef{TypeName: "TEXT"})
	}
	if ok && ut.Kind == UserTypeDomain {
		st := ut.StorageType
		if st == "" {
			st = ut.BaseType
		}
		return mapSQLColumnType(ColumnDef{TypeName: st, VectorDims: ut.BaseVectorDims})
	}
	return mappedSQLColumnType{}, err
}

func recordCreateTableUserTypes(ctx context.Context, mgr *collections.CollectionManager, stmt *CreateTableStmt) error {
	bindings, err := collectCreateTableUserTypes(ctx, mgr, stmt)
	if err != nil || len(bindings) == 0 {
		return err
	}
	return persistTableColumnBindingsMap(ctx, mgr, stmt.Name, bindings)
}

func collectCreateTableUserTypes(ctx context.Context, mgr *collections.CollectionManager, stmt *CreateTableStmt) (map[string]string, error) {
	if mgr == nil || stmt == nil {
		return nil, nil
	}
	var bindings map[string]string
	for _, lc := range stmt.Likes {
		srcBindings, err := loadTableColumnBindingsCtx(ctx, mgr, lc.SourceTable)
		if err != nil {
			return nil, err
		}
		for colName, typeName := range srcBindings {
			if bindings == nil {
				bindings = make(map[string]string)
			}
			bindings[colName] = typeName
		}
	}
	explicit, err := collectColumnUserTypes(mgr, stmt.Columns)
	if err != nil {
		return nil, err
	}
	for colName, typeName := range explicit {
		if bindings == nil {
			bindings = make(map[string]string)
		}
		bindings[colName] = typeName
	}
	return bindings, nil
}

func validateReferencedUserTypesExist(mgr *collections.CollectionManager, typeBindings map[string]map[string]string, droppedSet map[string]bool) error {
	if mgr == nil || len(typeBindings) == 0 {
		return nil
	}
	checked := make(map[string]bool)
	for tbl, cols := range typeBindings {
		if droppedSet[tbl] || len(cols) == 0 {
			continue
		}
		for _, typeName := range cols {
			if checked[typeName] {
				continue
			}
			_, ok, err := lookupUserType(mgr, typeName)
			if err != nil {
				return err
			}
			if !ok {
				return typeErr(sqlStateUndefinedObject, "type %q does not exist", typeName)
			}
			checked[typeName] = true
		}
	}
	return nil
}

func loadTableColumnBindingsCtx(ctx context.Context, mgr *collections.CollectionManager, tableName string) (map[string]string, error) {
	if mgr == nil || tableName == "" {
		return nil, nil
	}
	if lookup := SessionParamLookupFromContext(ctx); lookup != nil {
		if raw, ok := lookup(typeTxColLookupPrefix + tableName); ok {
			if raw == "" {
				return nil, nil
			}
			var colMap map[string]string
			_ = json.Unmarshal([]byte(raw), &colMap)
			return colMap, nil
		}
	}
	col, err := mgr.OpenCollection(reservedTypesCollection)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			return nil, nil
		}
		return nil, err
	}
	raw, err := col.Get([]byte("col:" + tableName))
	if err != nil || len(raw) == 0 {
		return nil, err
	}
	var b persistedTableTypeBindings
	if json.Unmarshal(raw, &b) != nil || len(b.Columns) == 0 {
		return nil, nil
	}
	return b.Columns, nil
}

func recordTableColumnUserTypes(ctx context.Context, mgr *collections.CollectionManager, tableName string, cols []ColumnDef) error {
	return persistTableColumnUserTypes(ctx, mgr, tableName, cols, false)
}

func addTableColumnUserType(ctx context.Context, mgr *collections.CollectionManager, tableName string, colDef ColumnDef) error {
	return persistTableColumnUserTypes(ctx, mgr, tableName, []ColumnDef{colDef}, true)
}

func persistTableColumnUserTypes(ctx context.Context, mgr *collections.CollectionManager, tableName string, cols []ColumnDef, merge bool) error {
	if mgr == nil || len(cols) == 0 {
		return nil
	}
	bindings := make(map[string]string)
	for _, col := range cols {
		if _, err := mapSQLColumnType(col); err == nil {
			continue
		}
		ut, ok, err := lookupUserType(mgr, col.TypeName)
		if err != nil {
			return err
		}
		if ok {
			bindings[col.Name] = ut.Name
		}
	}
	if len(bindings) == 0 {
		return nil
	}
	unlock, err := acquireTableWriteLock(ctx, mgr, reservedTypesCollection)
	if err != nil {
		return err
	}
	defer unlock()
	col, err := openOrCreateTypesCollection(mgr)
	if err != nil {
		return err
	}
	id := []byte("col:" + tableName)
	rec := persistedTableTypeBindings{Table: tableName, Columns: bindings}
	if merge {
		if raw, err := col.Get(id); err != nil {
			return err
		} else if len(raw) > 0 {
			var existing persistedTableTypeBindings
			if json.Unmarshal(raw, &existing) == nil && existing.Columns != nil {
				for k, v := range bindings {
					existing.Columns[k] = v
				}
				rec.Columns = existing.Columns
			}
		}
	}
	payload, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	return putTypesDoc(col, id, payload)
}

func deleteTableColumnUserTypes(ctx context.Context, mgr *collections.CollectionManager, tableName string) error {
	if mgr == nil || tableName == "" {
		return nil
	}
	col, err := mgr.OpenCollection(reservedTypesCollection)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			return nil
		}
		return err
	}
	unlock, err := acquireTableWriteLock(ctx, mgr, reservedTypesCollection)
	if err != nil {
		return err
	}
	defer unlock()
	return col.Delete([]byte("col:" + tableName))
}

func lookupUserTypeForColumnDef(mgr *collections.CollectionManager, col ColumnDef) (*persistedUserType, bool, error) {
	if _, err := mapSQLColumnType(col); err == nil {
		return nil, false, nil
	}
	return lookupUserType(mgr, col.TypeName)
}

func collectColumnUserTypes(mgr *collections.CollectionManager, cols []ColumnDef) (map[string]string, error) {
	if mgr == nil || len(cols) == 0 {
		return nil, nil
	}
	var bindings map[string]string
	for _, col := range cols {
		ut, ok, err := lookupUserTypeForColumnDef(mgr, col)
		if err != nil {
			return nil, err
		}
		if ok {
			if bindings == nil {
				bindings = make(map[string]string)
			}
			bindings[col.Name] = ut.Name
		}
	}
	return bindings, nil
}

func cloneTxTypeBindings(src map[string]map[string]string) map[string]map[string]string {
	if len(src) == 0 {
		return nil
	}
	dst := make(map[string]map[string]string, len(src))
	for tbl, cols := range src {
		if cols == nil {
			dst[tbl] = nil
			continue
		}
		cp := make(map[string]string, len(cols))
		for k, v := range cols {
			cp[k] = v
		}
		dst[tbl] = cp
	}
	return dst
}

func persistTableColumnBindingsMap(ctx context.Context, mgr *collections.CollectionManager, tableName string, bindings map[string]string) error {
	if mgr == nil || tableName == "" {
		return nil
	}
	if len(bindings) == 0 {
		return deleteTableColumnUserTypes(ctx, mgr, tableName)
	}
	unlock, err := acquireTableWriteLock(ctx, mgr, reservedTypesCollection)
	if err != nil {
		return err
	}
	defer unlock()
	col, err := openOrCreateTypesCollection(mgr)
	if err != nil {
		return err
	}
	payload, err := json.Marshal(persistedTableTypeBindings{Table: tableName, Columns: bindings})
	if err != nil {
		return err
	}
	return putTypesDoc(col, []byte("col:"+tableName), payload)
}

func updateTableColumnUserTypesAfterAlter(ctx context.Context, mgr *collections.CollectionManager, tableName string, dropped []string, retyped map[string]string) error {
	if mgr == nil || tableName == "" || (len(dropped) == 0 && len(retyped) == 0) {
		return nil
	}
	unlock, err := acquireTableWriteLock(ctx, mgr, reservedTypesCollection)
	if err != nil {
		return err
	}
	defer unlock()
	col, err := mgr.OpenCollection(reservedTypesCollection)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			hasNew := false
			for _, tn := range retyped {
				if tn != "" {
					hasNew = true
					break
				}
			}
			if !hasNew {
				return nil
			}
			col, err = openOrCreateTypesCollection(mgr)
		}
		if err != nil {
			return err
		}
	}
	id := []byte("col:" + tableName)
	b := persistedTableTypeBindings{Table: tableName, Columns: make(map[string]string)}
	if raw, err := col.Get(id); err != nil {
		return err
	} else if len(raw) > 0 {
		_ = json.Unmarshal(raw, &b)
		if b.Columns == nil {
			b.Columns = make(map[string]string)
		}
	}
	for _, colName := range dropped {
		delete(b.Columns, colName)
	}
	for colName, typeName := range retyped {
		if typeName == "" {
			delete(b.Columns, colName)
		} else {
			b.Columns[colName] = typeName
		}
	}
	if len(b.Columns) == 0 {
		return col.Delete(id)
	}
	payload, err := json.Marshal(b)
	if err != nil {
		return err
	}
	return putTypesDoc(col, id, payload)
}

func loadTableEnumColumns(mgr *collections.CollectionManager, tableName string) (map[string]*persistedUserType, error) {
	return loadTableEnumColumnsCtx(context.Background(), mgr, tableName)
}

func loadTableEnumColumnsCtx(ctx context.Context, mgr *collections.CollectionManager, tableName string) (map[string]*persistedUserType, error) {
	if mgr == nil || tableName == "" {
		return nil, nil
	}
	var colMap map[string]string
	if lookup := SessionParamLookupFromContext(ctx); lookup != nil {
		if raw, ok := lookup(typeTxColLookupPrefix + tableName); ok {
			if raw == "" {
				return nil, nil
			}
			_ = json.Unmarshal([]byte(raw), &colMap)
		}
	}
	col, err := mgr.OpenCollection(reservedTypesCollection)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			return nil, nil
		}
		return nil, err
	}
	if colMap == nil {
		raw, err := col.Get([]byte("col:" + tableName))
		if err != nil || len(raw) == 0 {
			return nil, err
		}
		var b persistedTableTypeBindings
		if json.Unmarshal(raw, &b) != nil || len(b.Columns) == 0 {
			return nil, nil
		}
		colMap = b.Columns
	}
	var out map[string]*persistedUserType
	for colName, typeName := range colMap {
		tRaw, err := col.Get([]byte("type:" + typeName))
		if err != nil {
			return nil, err
		}
		if len(tRaw) == 0 {
			continue
		}
		var ut persistedUserType
		if err := json.Unmarshal(tRaw, &ut); err != nil {
			return nil, err
		}
		if ut.Kind == UserTypeEnum || ut.Kind == UserTypeDomain {
			if ut.Kind == UserTypeDomain {
				resolveDomainParentsInCollection(col, &ut, 0)
			}
			if out == nil {
				out = make(map[string]*persistedUserType)
			}
			out[colName] = &ut
		}
	}
	return out, nil
}

// withTypeSession attaches a user-type lookup hook to ctx's session param lookup.
func (c *sqlConn) withTypeSession(ctx context.Context) context.Context {
	mgr := c.connector.mgr
	prev := SessionParamLookupFromContext(ctx)
	return WithSessionParamLookup(ctx, func(key string) (string, bool) {
		if strings.HasPrefix(key, typeLookupPrefix) {
			ut, ok, err := lookupUserType(mgr, key[len(typeLookupPrefix):])
			if err != nil || !ok {
				return "", false
			}
			b, err := json.Marshal(ut)
			if err != nil {
				return "", false
			}
			return string(b), true
		}
		if strings.HasPrefix(key, typeTxColLookupPrefix) && c.activeTx != nil && c.txTypeBindings != nil {
			tbl := key[len(typeTxColLookupPrefix):]
			if cols, ok := c.txTypeBindings[tbl]; ok {
				if len(cols) == 0 {
					return "", true
				}
				b, err := json.Marshal(cols)
				if err != nil {
					return "", false
				}
				return string(b), true
			}
		}
		if prev != nil {
			return prev(key)
		}
		return "", false
	})
}

func lookupUserTypeFromSession(sessionLookup func(string) (string, bool), rawName string) (*persistedUserType, bool) {
	name := normalizeUserTypeName(rawName)
	if sessionLookup == nil || name == "" {
		return nil, false
	}
	raw, ok := sessionLookup(typeLookupPrefix + name)
	if !ok || raw == "" {
		return nil, false
	}
	var ut persistedUserType
	if json.Unmarshal([]byte(raw), &ut) != nil {
		return nil, false
	}
	return &ut, true
}

func formatValueForEnumError(v query.Value) string {
	switch v.Kind {
	case query.KindString:
		return v.AsString()
	case query.KindInt64:
		return strconv.FormatInt(v.I64, 10)
	case query.KindUint64:
		return strconv.FormatUint(v.U64, 10)
	case query.KindFloat64:
		return strconv.FormatFloat(v.F64, 'g', -1, 64)
	case query.KindBool:
		return strconv.FormatBool(v.Bool)
	default:
		return fmt.Sprintf("%v", v)
	}
}

func enumHasLabel(ut *persistedUserType, val string) bool {
	for _, lbl := range ut.EnumLabels {
		if lbl == val {
			return true
		}
	}
	return false
}

func evalUserTypeCastValue(v query.Value, ut *persistedUserType) (query.Value, error) {
	return evalUserTypeCastValueRec(v, ut, nil, 0)
}

func validateRowValueForEnum(ut *persistedUserType, rv collections.RowValue) error {
	if ut == nil {
		return nil
	}
	if ut.Kind == UserTypeDomain {
		return validateRowValueForDomain(ut, rv)
	}
	if ut.Kind != UserTypeEnum || rv.IsNull || enumHasLabel(ut, rv.String) {
		return nil
	}
	return typeErr(typeSQLStateInvalidTextRepresentation, "invalid input value for enum %s: %q", ut.Name, rv.String)
}

func validateUpdateOpsEnumColumns(ctx context.Context, mgr *collections.CollectionManager, table string, ops []compiledUpdateOp) error {
	if mgr == nil || table == "" || len(ops) == 0 {
		return nil
	}
	enumCols, err := loadTableEnumColumnsCtx(ctx, mgr, table)
	if err != nil || len(enumCols) == 0 {
		return err
	}
	for i := range ops {
		if ops[i].Kind == updateOpInc {
			continue
		}
		if ut, ok := enumCols[ops[i].Path]; ok {
			coerced, err := evalUserTypeCastValue(ops[i].Val, ut)
			if err != nil {
				return err
			}
			ops[i].Val = coerced
		}
	}
	return nil
}

func evalSQLCastExprValueWithLookup(innerAST Expr, v query.Value, targetType string, sessionLookup func(string) (string, bool)) (query.Value, error) {
	res, err := evalSQLCastExprValue(innerAST, v, targetType)
	if err == nil {
		return res, nil
	}
	if ut, ok := lookupUserTypeFromSession(sessionLookup, targetType); ok {
		return evalUserTypeCastValueRec(v, ut, func(name string) (*persistedUserType, bool) {
			return lookupUserTypeFromSession(sessionLookup, name)
		}, 0)
	}
	return query.Value{}, err
}

func evalSQLCastExprValueWithMgr(innerAST Expr, v query.Value, targetType string, mgr *collections.CollectionManager) (query.Value, error) {
	res, err := evalSQLCastExprValue(innerAST, v, targetType)
	if err == nil {
		return res, nil
	}
	if ut, ok, lErr := lookupUserType(mgr, targetType); lErr != nil {
		return query.Value{}, lErr
	} else if ok {
		return evalUserTypeCastValueRec(v, ut, nil, 0)
	}
	return query.Value{}, err
}

func lowerSQLCastExprWithLookup(innerAST Expr, inner *query.Expr, targetType string, sessionLookup func(string) (string, bool)) (*query.Expr, error) {
	expr, err := lowerSQLCastExpr(innerAST, inner, targetType)
	if err == nil {
		return expr, nil
	}
	if ut, ok := lookupUserTypeFromSession(sessionLookup, targetType); ok {
		parentLookup := func(name string) (*persistedUserType, bool) {
			return lookupUserTypeFromSession(sessionLookup, name)
		}
		if inner != nil && inner.Kind == query.ExprLiteral {
			v, err := evalUserTypeCastValueRec(inner.Lit, ut, parentLookup, 0)
			if err != nil {
				return nil, err
			}
			return query.Lit(v), nil
		}
		utCopy := *ut
		return query.CallCustom("CAST_USER_TYPE", func(args []query.Value) (query.Value, error) {
			if len(args) != 1 {
				return query.NullValue(), nil
			}
			return evalUserTypeCastValueRec(args[0], &utCopy, parentLookup, 0)
		}, inner), nil
	}
	return nil, err
}
