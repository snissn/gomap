package sql

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/query"
)

const (
	domainSQLStateNotNullViolation = "23502"
	domainSQLStateCheckViolation   = "23514"
	typeSQLStateWrongObjectType    = "42809"
	typeSQLStateInvalidParamValue  = "22023"
	maxDomainChainDepth            = 16
)

type persistedDomainCheck struct {
	Name    string `json:"name,omitempty"`
	ExprSQL string `json:"expr_sql"`
}

// CreateDomainStmt represents:
//
//	CREATE DOMAIN [schema.]name [AS] base_type
//	  [COLLATE collation]
//	  [DEFAULT expr]
//	  [[CONSTRAINT name] {NOT NULL | NULL | CHECK (expr)}] ...
type CreateDomainStmt struct {
	Name        string
	BaseType    string
	StorageType string
	VectorDims  int
	NotNull     bool
	HasNull     bool
	DefaultExpr string
	DefaultAST  Expr
	Checks      []CheckConstraintDef
}

func (*CreateDomainStmt) stmtNode() {}

// DropDomainStmt represents DROP DOMAIN [IF EXISTS] name [, ...] [CASCADE | RESTRICT].
type DropDomainStmt struct {
	Names    []string
	IfExists bool
	Cascade  bool
}

func (*DropDomainStmt) stmtNode() {}

// AlterTypeAddValueStmt represents:
//
//	ALTER TYPE [schema.]name ADD VALUE [IF NOT EXISTS] 'label' [{BEFORE | AFTER} 'existing']
type AlterTypeAddValueStmt struct {
	Name        string
	IfNotExists bool
	NewValue    string
	Position    string // "", "BEFORE", "AFTER"
	Neighbor    string
}

func (*AlterTypeAddValueStmt) stmtNode() {}

// parseCollateClause parses "COLLATE [schema.]collation" with cursor on COLLATE.
// Accepts "C", "POSIX", and "default" (optionally qualified with pg_catalog. or public.);
// fails closed with ErrUnsupportedSQL for any other collation.
func (p *parser) parseCollateClause() (string, error) {
	p.advance() // consume COLLATE
	first, err := p.expectIdent()
	if err != nil {
		return "", err
	}
	schema := ""
	name := first
	if p.cur.Kind == TokDot {
		p.advance()
		second, err := p.expectIdent()
		if err != nil {
			return "", err
		}
		if p.cur.Kind == TokDot {
			return "", fmt.Errorf("%w: improper qualified collation name at offset %d", ErrSyntax, p.cur.Pos)
		}
		schema = strings.ToLower(first)
		name = second
	}
	if schema != "" && schema != "pg_catalog" && schema != "public" {
		return "", fmt.Errorf("%w: collation %q is not supported", ErrUnsupportedSQL, schema+"."+name)
	}
	if name == "C" || name == "POSIX" || strings.EqualFold(name, "default") {
		return name, nil
	}
	return "", fmt.Errorf("%w: collation %q is not supported (only \"C\", \"POSIX\", and \"default\" are supported)", ErrUnsupportedSQL, name)
}

// parseCreateDomain parses CREATE DOMAIN [schema.]name [AS] base_type ... Cursor is on DOMAIN.
func (p *parser) parseCreateDomain() (Stmt, error) {
	p.advance() // consume DOMAIN
	name, err := p.parseUserTypeName()
	if err != nil {
		return nil, err
	}
	if p.cur.Kind == TokAs {
		p.advance()
	}
	typeStart := p.cur.Pos
	storageType, vecDims, err := p.parseSQLColumnType()
	if err != nil {
		return nil, err
	}
	typeEnd := len(p.lex.src)
	if p.cur.Kind != TokEOF {
		typeEnd = p.cur.Pos
	}
	baseType := storageType
	rawType := strings.TrimSpace(p.lex.src[typeStart:typeEnd])
	if vecDims == 0 && strings.ContainsRune(rawType, '(') {
		tp := &parser{lex: NewLexer(rawType)}
		tp.advance()
		if ct, cErr := tp.parseCastTypeName(); cErr == nil && tp.cur.Kind == TokEOF {
			baseType = ct
		}
	}
	stmt := &CreateDomainStmt{
		Name:        name,
		BaseType:    baseType,
		StorageType: storageType,
		VectorDims:  vecDims,
	}
	for {
		if p.cur.Kind == TokEOF || p.cur.Kind == TokSemicolon {
			break
		}
		if p.isIdentWord("COLLATE") {
			if _, err := p.parseCollateClause(); err != nil {
				return nil, err
			}
			continue
		}
		if p.isIdentWord("DEFAULT") {
			if stmt.DefaultExpr != "" {
				return nil, fmt.Errorf("%w: multiple default values specified for domain %q", ErrSyntax, name)
			}
			p.advance() // consume DEFAULT
			startPos := p.cur.Pos
			expr, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			if p.maxParamIdx > 0 {
				return nil, fmt.Errorf("%w: domain DEFAULT expression cannot contain parameters", ErrUnsupportedSQL)
			}
			endPos := len(p.lex.src)
			if p.cur.Kind != TokEOF {
				endPos = p.cur.Pos
			}
			stmt.DefaultExpr = strings.TrimSpace(p.lex.src[startPos:endPos])
			stmt.DefaultAST = expr
			continue
		}
		var constraintName string
		if p.isIdentWord("CONSTRAINT") {
			p.advance()
			cname, err := p.expectIdent()
			if err != nil {
				return nil, err
			}
			constraintName = cname
		}
		if p.cur.Kind == TokNot {
			p.advance()
			if _, err := p.expect(TokNull); err != nil {
				return nil, err
			}
			if stmt.HasNull {
				return nil, fmt.Errorf("%w: conflicting NULL/NOT NULL declarations for domain %q", ErrSyntax, name)
			}
			stmt.NotNull = true
			continue
		}
		if p.cur.Kind == TokNull {
			if constraintName != "" {
				return nil, fmt.Errorf("%w: unexpected NULL after CONSTRAINT %q at offset %d", ErrSyntax, constraintName, p.cur.Pos)
			}
			p.advance()
			if stmt.NotNull {
				return nil, fmt.Errorf("%w: conflicting NULL/NOT NULL declarations for domain %q", ErrSyntax, name)
			}
			stmt.HasNull = true
			continue
		}
		if p.isIdentWord("CHECK") {
			cc, err := p.parseCheckConstraint(constraintName)
			if err != nil {
				return nil, err
			}
			stmt.Checks = append(stmt.Checks, cc)
			continue
		}
		if constraintName != "" {
			return nil, fmt.Errorf("%w: expected NOT NULL or CHECK after CONSTRAINT %q, got %q at offset %d", ErrSyntax, constraintName, p.cur.Raw, p.cur.Pos)
		}
		break
	}
	return stmt, nil
}

// parseDropDomain parses DROP DOMAIN [IF EXISTS] name [, ...] [CASCADE | RESTRICT]. Cursor is on DOMAIN.
func (p *parser) parseDropDomain() (Stmt, error) {
	p.advance() // consume DOMAIN
	stmt := &DropDomainStmt{}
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

// parseAlterType parses ALTER TYPE [schema.]name ADD VALUE [IF NOT EXISTS] 'label' [{BEFORE | AFTER} 'existing'].
// Cursor is on TYPE.
func (p *parser) parseAlterType() (Stmt, error) {
	p.advance() // consume TYPE
	name, err := p.parseUserTypeName()
	if err != nil {
		return nil, err
	}
	if p.cur.Kind == TokEOF || p.cur.Kind == TokSemicolon {
		return nil, fmt.Errorf("%w: unexpected EOF after ALTER TYPE %s", ErrSyntax, name)
	}
	if p.cur.Kind != TokAdd {
		return nil, fmt.Errorf("%w: ALTER TYPE %s %s is not supported", ErrUnsupportedSQL, name, strings.ToUpper(p.cur.Raw))
	}
	p.advance() // consume ADD
	if !p.isIdentWord("VALUE") {
		return nil, fmt.Errorf("%w: ALTER TYPE ... ADD %s is not supported", ErrUnsupportedSQL, strings.ToUpper(p.cur.Raw))
	}
	p.advance() // consume VALUE
	ifNotExists, err := p.parseIfNotExists()
	if err != nil {
		return nil, err
	}
	if p.cur.Kind != TokString {
		return nil, fmt.Errorf("%w: expected string literal enum label, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
	}
	newVal, err := decodeSQLStringToken(p.cur)
	if err != nil {
		return nil, err
	}
	p.advance()
	stmt := &AlterTypeAddValueStmt{
		Name:        name,
		IfNotExists: ifNotExists,
		NewValue:    newVal,
	}
	if p.isIdentWord("BEFORE") || p.isIdentWord("AFTER") {
		stmt.Position = strings.ToUpper(p.cur.Raw)
		p.advance()
		if p.cur.Kind != TokString {
			return nil, fmt.Errorf("%w: expected string literal after %s, got %q at offset %d", ErrSyntax, stmt.Position, p.cur.Raw, p.cur.Pos)
		}
		neighbor, err := decodeSQLStringToken(p.cur)
		if err != nil {
			return nil, err
		}
		p.advance()
		stmt.Neighbor = neighbor
	}
	return stmt, nil
}

func normalizeDomainValueIdents(e Expr) {
	if e == nil {
		return
	}
	switch n := e.(type) {
	case *IdentExpr:
		if len(n.Parts) == 1 && strings.EqualFold(n.Parts[0], "value") {
			n.Parts[0] = "value"
		}
	case *UnaryExpr:
		normalizeDomainValueIdents(n.Child)
	case *BinaryExpr:
		normalizeDomainValueIdents(n.Left)
		normalizeDomainValueIdents(n.Right)
	case *FuncExpr:
		for _, a := range n.Args {
			normalizeDomainValueIdents(a)
		}
	case *CastExpr:
		normalizeDomainValueIdents(n.Expr)
	case *BetweenExpr:
		normalizeDomainValueIdents(n.Child)
		normalizeDomainValueIdents(n.Low)
		normalizeDomainValueIdents(n.High)
	case *InExpr:
		normalizeDomainValueIdents(n.Child)
		for _, item := range n.List {
			normalizeDomainValueIdents(item)
		}
	case *LikeExpr:
		normalizeDomainValueIdents(n.Child)
		normalizeDomainValueIdents(n.Pattern)
	case *CaseExpr:
		normalizeDomainValueIdents(n.Operand)
		for _, w := range n.Whens {
			normalizeDomainValueIdents(w.Cond)
			normalizeDomainValueIdents(w.Result)
		}
		normalizeDomainValueIdents(n.Else)
	case *ArrayExpr:
		for _, el := range n.Elements {
			normalizeDomainValueIdents(el)
		}
	case *JSONPathExpr:
		normalizeDomainValueIdents(n.Target)
	case *SubscriptExpr:
		normalizeDomainValueIdents(n.Target)
		normalizeDomainValueIdents(n.Index)
	}
}

var domainCheckExprASTCache sync.Map

// parseDomainCheckExprCached parses a domain CHECK expression into an immutable
// AST with VALUE identifiers normalized once before storing in the cache.
func parseDomainCheckExprCached(exprSQL string) (Expr, error) {
	if cached, ok := domainCheckExprASTCache.Load(exprSQL); ok {
		return cached.(Expr), nil
	}
	p := &parser{lex: NewLexer(exprSQL)}
	p.advance()
	expr, err := p.parseExpr()
	if err != nil {
		return nil, fmt.Errorf("treedb/sql: invalid domain CHECK expression %q: %w", exprSQL, err)
	}
	if p.cur.Kind != TokEOF {
		return nil, fmt.Errorf("%w: unexpected trailing token %q in domain CHECK expression %q", ErrSyntax, p.cur.Raw, exprSQL)
	}
	normalizeDomainValueIdents(expr)
	domainCheckExprASTCache.Store(exprSQL, expr)
	return expr, nil
}

func domainCheckMemTable() *memTable {
	return &memTable{
		columns:  []string{"value"},
		colIndex: map[string]int{"value": 0, "VALUE": 0},
	}
}

func evalDomainCheckExpr(exprSQL string, v query.Value) (query.Value, error) {
	expr, err := parseDomainCheckExprCached(exprSQL)
	if err != nil {
		return query.Value{}, err
	}
	ce, err := compileMemExpr(expr, domainCheckMemTable(), nil)
	if err != nil {
		return query.Value{}, err
	}
	return ce.eval([]query.Value{v})
}

// ExecCreateDomain executes CREATE DOMAIN and persists the domain in _treedb_sql_types.
func ExecCreateDomain(ctx context.Context, mgr *collections.CollectionManager, stmt *CreateDomainStmt) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if mgr == nil {
		return errors.New("treedb/sql: nil CollectionManager")
	}
	if stmt == nil {
		return fmt.Errorf("%w: nil CREATE DOMAIN statement", ErrSyntax)
	}
	name := normalizeUserTypeName(stmt.Name)
	if name == "" {
		return fmt.Errorf("%w: domain name cannot be empty", ErrSyntax)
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

	storageType := stmt.StorageType
	if storageType == "" {
		storageType = stmt.BaseType
	}
	if _, err := mapSQLColumnType(ColumnDef{TypeName: storageType, VectorDims: stmt.VectorDims}); err != nil {
		baseName := normalizeUserTypeName(stmt.BaseType)
		rawBase, gErr := col.Get([]byte("type:" + baseName))
		if gErr != nil {
			return gErr
		}
		if len(rawBase) == 0 {
			return typeErr(sqlStateUndefinedObject, "type %q does not exist", baseName)
		}
		var baseUT persistedUserType
		if err := json.Unmarshal(rawBase, &baseUT); err != nil {
			return fmt.Errorf("treedb/sql: corrupt user type metadata for %q: %w", baseName, err)
		}
		if baseUT.Kind == UserTypeDomain && baseUT.StorageType != "" {
			storageType = baseUT.StorageType
		} else {
			storageType = "TEXT"
		}
	}

	shortName := name
	if idx := strings.LastIndexByte(shortName, '.'); idx >= 0 {
		shortName = shortName[idx+1:]
	}
	var checks []persistedDomainCheck
	for i, cc := range stmt.Checks {
		cname := cc.Name
		if cname == "" {
			if i == 0 {
				cname = shortName + "_check"
			} else {
				cname = fmt.Sprintf("%s_check%d", shortName, i)
			}
		}
		expr, pErr := parseDomainCheckExprCached(cc.ExprSQL)
		if pErr != nil {
			return pErr
		}
		if _, err := compileMemExpr(expr, domainCheckMemTable(), nil); err != nil {
			return err
		}
		checks = append(checks, persistedDomainCheck{Name: cname, ExprSQL: cc.ExprSQL})
	}

	if stmt.DefaultExpr != "" {
		if stmt.DefaultAST != nil {
			if _, err := evalDMLExprWithMgr(stmt.DefaultAST, nil, mgr); err != nil {
				return err
			}
		}
	}

	rec := persistedUserType{
		Name:           name,
		Kind:           UserTypeDomain,
		BaseType:       stmt.BaseType,
		BaseVectorDims: stmt.VectorDims,
		StorageType:    storageType,
		NotNull:        stmt.NotNull,
		DefaultExpr:    stmt.DefaultExpr,
		DomainChecks:   checks,
	}
	payload, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	return putTypesDoc(col, docID, payload)
}

// ExecDropDomain executes DROP DOMAIN [IF EXISTS] name [, ...] [CASCADE | RESTRICT].
func ExecDropDomain(ctx context.Context, mgr *collections.CollectionManager, stmt *DropDomainStmt) error {
	if stmt == nil || len(stmt.Names) == 0 {
		return fmt.Errorf("%w: nil or empty DROP DOMAIN statement", ErrSyntax)
	}
	return execDropUserTypes(ctx, mgr, stmt.Names, stmt.IfExists, stmt.Cascade, true)
}

// ExecAlterTypeAddValue executes ALTER TYPE enum_name ADD VALUE [IF NOT EXISTS] 'label' [{BEFORE | AFTER} 'existing'].
func ExecAlterTypeAddValue(ctx context.Context, mgr *collections.CollectionManager, stmt *AlterTypeAddValueStmt) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if mgr == nil {
		return errors.New("treedb/sql: nil CollectionManager")
	}
	if stmt == nil {
		return fmt.Errorf("%w: nil ALTER TYPE statement", ErrSyntax)
	}
	name := normalizeUserTypeName(stmt.Name)
	if name == "" {
		return fmt.Errorf("%w: type name cannot be empty", ErrSyntax)
	}

	unlock, err := acquireTableWriteLock(ctx, mgr, reservedTypesCollection)
	if err != nil {
		return err
	}
	defer unlock()

	col, err := mgr.OpenCollection(reservedTypesCollection)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			return typeErr(sqlStateUndefinedObject, "type %q does not exist", name)
		}
		return err
	}
	docID := []byte("type:" + name)
	raw, err := col.Get(docID)
	if err != nil {
		return err
	}
	if len(raw) == 0 {
		return typeErr(sqlStateUndefinedObject, "type %q does not exist", name)
	}
	var ut persistedUserType
	if err := json.Unmarshal(raw, &ut); err != nil {
		return fmt.Errorf("treedb/sql: corrupt user type metadata for %q: %w", name, err)
	}
	if ut.Kind != UserTypeEnum {
		return typeErr(typeSQLStateWrongObjectType, "type %q is not an enum", name)
	}
	if enumHasLabel(&ut, stmt.NewValue) {
		if stmt.IfNotExists {
			return nil
		}
		return typeErr(sqlStateDuplicateObject, "enum label %q already exists", stmt.NewValue)
	}

	if stmt.Position == "" {
		ut.EnumLabels = append(ut.EnumLabels, stmt.NewValue)
	} else {
		idx := -1
		for i, lbl := range ut.EnumLabels {
			if lbl == stmt.Neighbor {
				idx = i
				break
			}
		}
		if idx < 0 {
			return typeErr(typeSQLStateInvalidParamValue, "%q is not an existing enum label", stmt.Neighbor)
		}
		if stmt.Position == "AFTER" {
			idx++
		}
		ut.EnumLabels = append(ut.EnumLabels, "")
		copy(ut.EnumLabels[idx+1:], ut.EnumLabels[idx:])
		ut.EnumLabels[idx] = stmt.NewValue
	}

	payload, err := json.Marshal(ut)
	if err != nil {
		return err
	}
	return putTypesDoc(col, docID, payload)
}

func resolveDomainParentsInCollection(col *collections.Collection, ut *persistedUserType, depth int) {
	if col == nil || ut == nil || ut.Kind != UserTypeDomain || depth >= maxDomainChainDepth {
		return
	}
	if _, err := mapSQLColumnType(ColumnDef{TypeName: ut.BaseType, VectorDims: ut.BaseVectorDims}); err == nil {
		return
	}
	baseName := normalizeUserTypeName(ut.BaseType)
	raw, err := col.Get([]byte("type:" + baseName))
	if err != nil || len(raw) == 0 {
		return
	}
	var parent persistedUserType
	if json.Unmarshal(raw, &parent) != nil {
		return
	}
	resolveDomainParentsInCollection(col, &parent, depth+1)
	ut.resolvedParent = &parent
}

func evalDomainCastValue(v query.Value, ut *persistedUserType, lookupParent func(string) (*persistedUserType, bool), depth int) (query.Value, error) {
	if depth >= maxDomainChainDepth {
		return query.Value{}, fmt.Errorf("treedb/sql: domain %q recursion depth exceeded", ut.Name)
	}
	// 1. Cast / validate against base type (built-in or parent user type).
	var parent *persistedUserType
	if ut.resolvedParent != nil {
		parent = ut.resolvedParent
	} else if lookupParent != nil {
		if p, ok := lookupParent(ut.BaseType); ok {
			parent = p
		}
	}
	if parent != nil {
		var err error
		v, err = evalUserTypeCastValueRec(v, parent, lookupParent, depth+1)
		if err != nil {
			return query.Value{}, err
		}
	} else if !v.IsNullOrMissing() {
		upperBase := strings.ToUpper(strings.TrimSpace(ut.BaseType))
		if (upperBase == "JSON" || upperBase == "JSONB") && (v.Kind == query.KindObject || v.Kind == query.KindArray) {
			// Already a structured JSON object/array; preserve it rather than stringifying via TEXT cast.
		} else {
			targetType := ut.BaseType
			if norm, nErr := normalizeCastTargetType(ut.BaseType); nErr == nil {
				targetType = norm
			}
			var err error
			v, err = evalSQLCastValue(v, targetType)
			if err != nil {
				return query.Value{}, err
			}
		}
	} else {
		v = query.NullValue()
	}

	// 2. Enforce domain NOT NULL (SQLSTATE 23502).
	if ut.NotNull && v.IsNullOrMissing() {
		return query.Value{}, typeErr(domainSQLStateNotNullViolation, "domain %s does not allow null values", ut.Name)
	}

	// 3. Enforce domain CHECK constraints using SQL 3VL (SQLSTATE 23514).
	for _, chk := range ut.DomainChecks {
		res, err := evalDomainCheckExpr(chk.ExprSQL, v)
		if err != nil {
			return query.Value{}, err
		}
		if res.IsNullOrMissing() {
			continue // SQL 3VL: NULL passes CHECK
		}
		if res.Kind == query.KindBool {
			if !res.Bool {
				return query.Value{}, typeErr(domainSQLStateCheckViolation, "value for domain %s violates check constraint %q", ut.Name, chk.Name)
			}
			continue
		}
		return query.Value{}, typeErr(domainSQLStateCheckViolation, "value for domain %s violates check constraint %q: CHECK expression did not evaluate to boolean", ut.Name, chk.Name)
	}
	return v, nil
}

func evalUserTypeCastValueRec(v query.Value, ut *persistedUserType, lookupParent func(string) (*persistedUserType, bool), depth int) (query.Value, error) {
	if ut.Kind == UserTypeDomain {
		return evalDomainCastValue(v, ut, lookupParent, depth)
	}
	if v.IsNullOrMissing() {
		return query.NullValue(), nil
	}
	switch ut.Kind {
	case UserTypeEnum:
		if v.Kind != query.KindString {
			return query.Value{}, typeErr(typeSQLStateInvalidTextRepresentation, "invalid input value for enum %s: %q", ut.Name, formatValueForEnumError(v))
		}
		s := v.AsString()
		if !enumHasLabel(ut, s) {
			return query.Value{}, typeErr(typeSQLStateInvalidTextRepresentation, "invalid input value for enum %s: %q", ut.Name, s)
		}
		return query.StringValue(s), nil
	case UserTypeComposite:
		if v.Kind == query.KindString {
			return v, nil
		}
		return evalSQLCastValue(v, "TEXT")
	default:
		return query.Value{}, fmt.Errorf("%w: unsupported cast target type %q", ErrUnsupportedSQL, ut.Name)
	}
}

func domainStorageColumnDef(ut *persistedUserType) collections.RowColumnDef {
	st := ut.StorageType
	if st == "" {
		st = ut.BaseType
	}
	mc, err := mapSQLColumnType(ColumnDef{TypeName: st, VectorDims: ut.BaseVectorDims})
	if err != nil {
		return collections.RowColumnDef{Type: collections.RowColString}
	}
	return collections.RowColumnDef{
		Type:             mc.rowType,
		ArrayElementType: mc.arrayElemType,
	}
}

func validateRowValueForDomain(ut *persistedUserType, rv collections.RowValue) error {
	_, err := coerceRowValueForDomain(ut, domainStorageColumnDef(ut), rv)
	return err
}

func coerceRowValueForDomain(ut *persistedUserType, sc collections.RowColumnDef, rv collections.RowValue) (collections.RowValue, error) {
	if ut == nil || ut.Kind != UserTypeDomain {
		return rv, nil
	}
	var qv query.Value
	if rv.IsNull {
		qv = query.NullValue()
	} else {
		qv = rowValueToQueryValue(sc, rv)
	}
	coerced, err := evalDomainCastValue(qv, ut, nil, 0)
	if err != nil {
		return collections.RowValue{}, err
	}
	if coerced.IsNullOrMissing() {
		return collections.RowNull(), nil
	}
	return queryValueToRowValueForCol(coerced, sc)
}

func effectiveDomainDefaultExpr(ut *persistedUserType) string {
	for cur, depth := ut, 0; cur != nil && depth < maxDomainChainDepth; cur, depth = cur.resolvedParent, depth+1 {
		if cur.DefaultExpr != "" {
			return cur.DefaultExpr
		}
	}
	return ""
}

func hasEffectiveDomainDefault(enumCols map[string]*persistedUserType, colName string) bool {
	ut, ok := enumCols[colName]
	return ok && ut != nil && ut.Kind == UserTypeDomain && effectiveDomainDefaultExpr(ut) != ""
}

func applyIncToQueryValue(cur query.Value, op compiledUpdateOp) query.Value {
	if cur.IsNullOrMissing() {
		return query.NullValue()
	}
	if op.IsFloat {
		var base float64
		switch cur.Kind {
		case query.KindFloat64:
			base = cur.F64
		case query.KindInt64:
			base = float64(cur.I64)
		case query.KindUint64:
			base = float64(cur.U64)
		default:
			return cur
		}
		return query.Float64Value(base + op.DeltaF64)
	}
	if op.IsUint {
		if cur.Kind == query.KindInt64 {
			if op.DeltaNeg {
				return query.Int64Value(cur.I64 - int64(op.DeltaU64))
			}
			return query.Int64Value(cur.I64 + int64(op.DeltaU64))
		}
		if cur.Kind == query.KindUint64 {
			if op.DeltaNeg {
				return query.Uint64Value(cur.U64 - op.DeltaU64)
			}
			return query.Uint64Value(cur.U64 + op.DeltaU64)
		}
		return cur
	}
	switch cur.Kind {
	case query.KindInt64:
		return query.Int64Value(cur.I64 + op.DeltaI64)
	case query.KindUint64:
		return query.Int64Value(int64(cur.U64) + op.DeltaI64)
	case query.KindFloat64:
		return query.Float64Value(cur.F64 + float64(op.DeltaI64))
	default:
		return cur
	}
}

func validateDomainIncOpsOnRows(ctx context.Context, mgr *collections.CollectionManager, col *collections.Collection, table string, ids [][]byte, ops []compiledUpdateOp) error {
	if mgr == nil || col == nil || len(ids) == 0 || len(ops) == 0 {
		return nil
	}
	enumCols, err := loadTableEnumColumnsCtx(ctx, mgr, table)
	if err != nil || len(enumCols) == 0 {
		return err
	}
	type incCheck struct {
		op compiledUpdateOp
		ut *persistedUserType
	}
	var checks []incCheck
	for _, op := range ops {
		if op.Kind != updateOpInc {
			continue
		}
		if ut, ok := enumCols[op.Path]; ok && ut.Kind == UserTypeDomain {
			checks = append(checks, incCheck{op: op, ut: ut})
		}
	}
	if len(checks) == 0 {
		return nil
	}
	idVals := make([]query.Value, len(ids))
	for i, id := range ids {
		idVals[i] = query.StringValue(string(id))
	}
	postProj := make([]query.NamedExpr, len(checks))
	for i, ck := range checks {
		postProj[i] = query.NamedExpr{Name: ck.op.Path, Expr: query.Field(ck.op.Path)}
	}
	cp, err := query.Compile(col, mgr, query.QueryPlan{
		CollectionName: table,
		Filter:         query.In(query.Field("_id"), idVals...),
		PostProject:    postProj,
	}, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
	if err != nil {
		return err
	}
	res, err := cp.Execute(ctx)
	if err != nil {
		return err
	}
	for _, row := range res.Rows {
		for i, ck := range checks {
			nextVal := applyIncToQueryValue(row.Values[i], ck.op)
			if _, err := evalUserTypeCastValue(nextVal, ck.ut); err != nil {
				return err
			}
		}
	}
	return nil
}

func evalDomainDefaultQueryValueAndValidate(ut *persistedUserType, mgr *collections.CollectionManager) (query.Value, error) {
	defSQL := effectiveDomainDefaultExpr(ut)
	var v query.Value
	if defSQL == "" {
		v = query.NullValue()
	} else {
		expr, err := parseCheckExprCached(defSQL)
		if err != nil {
			return query.Value{}, err
		}
		v, err = evalDMLExprWithMgr(expr, nil, mgr)
		if err != nil {
			return query.Value{}, err
		}
	}
	return evalDomainCastValue(v, ut, nil, 0)
}

func evalDomainDefaultAndValidate(ut *persistedUserType, sc collections.RowColumnDef, mgr *collections.CollectionManager) (collections.RowValue, error) {
	defSQL := effectiveDomainDefaultExpr(ut)
	if defSQL == "" {
		rv := collections.RowNull()
		if err := validateRowValueForDomain(ut, rv); err != nil {
			return collections.RowValue{}, err
		}
		return rv, nil
	}
	expr, err := parseCheckExprCached(defSQL)
	if err != nil {
		return collections.RowValue{}, err
	}
	rv, err := evalExprToRowValueWithMgr(expr, nil, sc, mgr)
	if err != nil {
		return collections.RowValue{}, err
	}
	rv, err = coerceRowValueForDomain(ut, sc, rv)
	if err != nil {
		return collections.RowValue{}, err
	}
	return rv, nil
}

func coerceJSONDocUserTypeValue(ut *persistedUserType, val any, present bool, mgr *collections.CollectionManager) (any, bool, error) {
	if ut == nil {
		return val, false, nil
	}
	if ut.Kind == UserTypeEnum {
		if !present || val == nil {
			return val, false, nil
		}
		s, ok := val.(string)
		if !ok || !enumHasLabel(ut, s) {
			return nil, false, typeErr(typeSQLStateInvalidTextRepresentation, "invalid input value for enum %s: %q", ut.Name, fmt.Sprintf("%v", val))
		}
		return val, false, nil
	}
	if ut.Kind == UserTypeDomain {
		if !present {
			v, err := evalDomainDefaultQueryValueAndValidate(ut, mgr)
			if err != nil {
				return nil, false, err
			}
			if v.IsNullOrMissing() {
				return nil, false, nil
			}
			return queryValueToGo(v), true, nil
		}
		var qv query.Value
		if val == nil {
			qv = query.NullValue()
		} else {
			qv = goAnyToQueryValue(val)
		}
		coerced, err := evalDomainCastValue(qv, ut, nil, 0)
		if err != nil {
			return nil, false, err
		}
		if coerced.IsNullOrMissing() {
			return nil, false, nil
		}
		return queryValueToGo(coerced), true, nil
	}
	return val, false, nil
}

func goAnyToQueryValue(v any) query.Value {
	switch x := v.(type) {
	case nil:
		return query.NullValue()
	case bool:
		return query.BoolValue(x)
	case string:
		return query.StringValue(x)
	case float64:
		if float64(int64(x)) == x {
			return query.Int64Value(int64(x))
		}
		return query.Float64Value(x)
	case int64:
		return query.Int64Value(x)
	case int:
		return query.Int64Value(int64(x))
	case json.Number:
		if i, err := x.Int64(); err == nil {
			return query.Int64Value(i)
		}
		if f, err := x.Float64(); err == nil {
			return query.Float64Value(f)
		}
		return query.StringValue(x.String())
	case map[string]any:
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		kv := make([]query.Value, 0, len(keys)*2)
		for _, k := range keys {
			kv = append(kv, query.StringValue(k), goAnyToQueryValue(x[k]))
		}
		return query.ObjectValue(kv)
	case []any:
		elems := make([]query.Value, len(x))
		for i, el := range x {
			elems[i] = goAnyToQueryValue(el)
		}
		return query.ArrayValue(elems)
	default:
		return query.StringValue(fmt.Sprintf("%v", v))
	}
}
