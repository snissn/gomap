package sql

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/query"
)

const reservedFunctionsCollection = "_treedb_sql_functions"

const (
	sqlStateDuplicateFunction = "42723"
	sqlStateUndefinedFunction = "42883"
	sqlStateAmbiguousFunction = "42725"
	maxUserFuncExpandDepth    = 32
)

// FunctionArg describes one parameter of a registered SQL function.
type FunctionArg struct {
	Name     string `json:"name,omitempty"`
	TypeName string `json:"type_name"`
}

// CreateFunctionStmt represents CREATE [OR REPLACE] FUNCTION [schema.]name
// ([arg_defs]) RETURNS ret_type AS body LANGUAGE SQL [volatility|strictness].
type CreateFunctionStmt struct {
	Schema     string
	Name       string
	OrReplace  bool
	Args       []FunctionArg
	ReturnType string
	Body       string
	Language   string
	Volatility string
	Strict     bool
}

func (*CreateFunctionStmt) stmtNode() {}

// DropFunctionTarget identifies one function to drop in DROP FUNCTION.
type DropFunctionTarget struct {
	Schema      string
	Name        string
	HasArgTypes bool
	ArgTypes    []string
}

// DropFunctionStmt represents DROP FUNCTION [IF EXISTS] name [(arg_types)] [, ...] [CASCADE | RESTRICT].
type DropFunctionStmt struct {
	IfExists bool
	Targets  []DropFunctionTarget
	Cascade  bool
}

func (*DropFunctionStmt) stmtNode() {}

type persistedFunctionDef struct {
	Schema     string        `json:"schema,omitempty"`
	Name       string        `json:"name"`
	Args       []FunctionArg `json:"args,omitempty"`
	ReturnType string        `json:"return_type"`
	Body       string        `json:"body"`
	Language   string        `json:"language"`
	Volatility string        `json:"volatility,omitempty"`
	Strict     bool          `json:"strict,omitempty"`
}

type cachedFuncEntry struct {
	def          persistedFunctionDef
	bodyExpr     Expr
	triggerStmts []Stmt
	argTypes     []string
	byName       map[string]int
}

type funcCatalogSnapshot struct {
	byKey map[string][]*cachedFuncEntry
}

var funcCatalogCache sync.Map // map[*collections.Collection]*funcCatalogSnapshot

func loadFuncCatalog(mgr *collections.CollectionManager) (*funcCatalogSnapshot, error) {
	if mgr == nil {
		return nil, nil
	}
	col, err := mgr.OpenCollection(reservedFunctionsCollection)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			return nil, nil
		}
		return nil, err
	}
	if cached, ok := funcCatalogCache.Load(col); ok {
		return cached.(*funcCatalogSnapshot), nil
	}
	snap := &funcCatalogSnapshot{byKey: make(map[string][]*cachedFuncEntry)}
	_, err = col.ScanDocumentsFunc(math.MaxInt, func(rec collections.DocumentRecord) (bool, error) {
		if len(rec.Document) == 0 {
			return true, nil
		}
		var def persistedFunctionDef
		if uerr := json.Unmarshal(rec.Document, &def); uerr != nil {
			return false, fmt.Errorf("treedb/sql: corrupt function metadata: %w", uerr)
		}
		var bodyExpr Expr
		var triggerStmts []Stmt
		if def.ReturnType == "TRIGGER" {
			var perr error
			triggerStmts, perr = parseTriggerFunctionBody(def.Body)
			if perr != nil {
				return false, fmt.Errorf("treedb/sql: invalid persisted trigger function %q: %w", def.Name, perr)
			}
		} else {
			var perr error
			bodyExpr, perr = parseSQLFunctionBodyExpr(def.Body, def.Name, def.Args)
			if perr != nil {
				return false, fmt.Errorf("treedb/sql: invalid persisted function %q: %w", def.Name, perr)
			}
		}
		argTypes := make([]string, len(def.Args))
		var byName map[string]int
		for i, a := range def.Args {
			argTypes[i] = a.TypeName
			if a.Name != "" {
				if byName == nil {
					byName = make(map[string]int, len(def.Args))
				}
				byName[strings.ToLower(a.Name)] = i
			}
		}
		k := funcLookupKey(def.Schema, def.Name)
		snap.byKey[k] = append(snap.byKey[k], &cachedFuncEntry{
			def: def, bodyExpr: bodyExpr, triggerStmts: triggerStmts, argTypes: argTypes, byName: byName,
		})
		return true, nil
	})
	if err != nil {
		return nil, err
	}
	funcCatalogCache.Store(col, snap)
	return snap, nil
}

func funcLookupKey(schema, name string) string {
	return strings.ToLower(schema) + "." + strings.ToLower(name)
}

func funcDocID(schema, name string, argTypes []string) []byte {
	return []byte(fmt.Sprintf("%s.%s(%s)", strings.ToLower(schema), strings.ToLower(name), strings.Join(argTypes, ",")))
}

func formatFuncDisplayName(schema, name string, argTypes []string, hasArgs bool) string {
	base := name
	if schema != "" {
		base = schema + "." + name
	}
	if !hasArgs {
		return base
	}
	return fmt.Sprintf("%s(%s)", base, strings.Join(argTypes, ", "))
}

func funcErr(code, format string, a ...any) error {
	return &SQLStateError{Code: code, Message: fmt.Sprintf(format, a...)}
}

func isUnsupportedFuncType(upper string) bool {
	base := strings.TrimSpace(upper)
	for strings.HasSuffix(base, "[]") {
		base = strings.TrimSpace(strings.TrimSuffix(base, "[]"))
	}
	if lp := strings.IndexByte(base, '('); lp >= 0 {
		base = strings.TrimSpace(base[:lp])
	}
	switch base {
	case "ANY", "ANYELEMENT", "ANYARRAY", "ANYNONARRAY", "ANYENUM",
		"ANYRANGE", "ANYMULTIRANGE", "ANYCOMPATIBLE", "ANYCOMPATIBLEARRAY",
		"ANYCOMPATIBLENONARRAY", "ANYCOMPATIBLERANGE", "ANYCOMPATIBLEMULTIRANGE",
		"RECORD", "TRIGGER", "EVENT_TRIGGER", "INTERNAL", "OPAQUE", "CSTRING", "VOID":
		return true
	}
	return false
}

func normalizeFuncType(raw string) (string, error) {
	if isUnsupportedFuncType(raw) {
		return "", fmt.Errorf("%w: function type %s is not supported", ErrUnsupportedSQL, raw)
	}
	norm, err := normalizeCastTargetType(raw)
	if err != nil {
		if errors.Is(err, ErrUnsupportedSQL) {
			return "", err
		}
		return "", fmt.Errorf("%w: unsupported function type %s (%v)", ErrUnsupportedSQL, raw, err)
	}
	return norm, nil
}

func (p *parser) parseFuncIdent() (string, error) {
	quoted := p.cur.Kind == TokQuotedIdent
	name, err := p.expectIdent()
	if err != nil {
		return "", err
	}
	if quoted {
		return name, nil
	}
	return strings.ToLower(name), nil
}

func (p *parser) parseFunctionName() (schema, name string, err error) {
	firstQuoted := p.cur.Kind == TokQuotedIdent
	first, err := p.parseFuncIdent()
	if err != nil {
		return "", "", err
	}
	if p.cur.Kind != TokDot {
		return "", first, nil
	}
	p.advance()
	second, err := p.parseFuncIdent()
	if err != nil {
		return "", "", err
	}
	if !firstQuoted && first == "public" {
		return "", second, nil
	}
	return first, second, nil
}

func (p *parser) parseFunctionArgList() ([]FunctionArg, error) {
	if _, err := p.expect(TokLParen); err != nil {
		return nil, err
	}
	var args []FunctionArg
	seenNames := make(map[string]bool)
	if p.cur.Kind != TokRParen {
		for {
			if p.cur.Kind == TokIn {
				p.advance()
			} else if p.isIdentWord("OUT") || p.isIdentWord("INOUT") || p.isIdentWord("VARIADIC") {
				return nil, fmt.Errorf("%w: CREATE FUNCTION parameter mode %s is not supported", ErrUnsupportedSQL, strings.ToUpper(p.cur.Raw))
			}
			var argName, rawType string
			savedLex, savedCur := p.lex, p.cur
			tryType, tryErr := p.parseCastTypeName()
			if tryErr == nil && (p.cur.Kind == TokComma || p.cur.Kind == TokRParen || p.isIdentWord("DEFAULT") || p.cur.Kind == TokEq) {
				rawType = tryType
			} else {
				p.lex, p.cur = savedLex, savedCur
				var err error
				if argName, err = p.parseFuncIdent(); err != nil {
					return nil, err
				}
				if rawType, err = p.parseCastTypeName(); err != nil {
					return nil, err
				}
			}
			if p.isIdentWord("DEFAULT") || p.cur.Kind == TokEq {
				return nil, fmt.Errorf("%w: function parameter DEFAULT values are not supported", ErrUnsupportedSQL)
			}
			normType, err := normalizeFuncType(rawType)
			if err != nil {
				return nil, err
			}
			if argName != "" {
				lowerName := strings.ToLower(argName)
				if seenNames[lowerName] {
					return nil, fmt.Errorf("%w: parameter name %q used more than once", ErrSyntax, argName)
				}
				seenNames[lowerName] = true
			}
			args = append(args, FunctionArg{Name: argName, TypeName: normType})
			if p.cur.Kind != TokComma {
				break
			}
			p.advance()
		}
	}
	if _, err := p.expect(TokRParen); err != nil {
		return nil, err
	}
	return args, nil
}

func (p *parser) parseCreateFunction(orReplace bool) (Stmt, error) {
	p.advance() // consume FUNCTION
	schema, name, err := p.parseFunctionName()
	if err != nil {
		return nil, err
	}
	args, err := p.parseFunctionArgList()
	if err != nil {
		return nil, err
	}
	if !p.isIdentWord("RETURNS") {
		return nil, fmt.Errorf("%w: expected RETURNS in CREATE FUNCTION at offset %d", ErrSyntax, p.cur.Pos)
	}
	p.advance()
	if p.isIdentWord("TABLE") || p.isIdentWord("SETOF") {
		return nil, fmt.Errorf("%w: CREATE FUNCTION ... RETURNS %s is not supported", ErrUnsupportedSQL, strings.ToUpper(p.cur.Raw))
	}
	var normRet string
	if p.isIdentWord("TRIGGER") {
		p.advance()
		if len(args) > 0 {
			return nil, fmt.Errorf("%w: trigger functions cannot take declared arguments", ErrSyntax)
		}
		normRet = "TRIGGER"
	} else {
		rawRet, err := p.parseCastTypeName()
		if err != nil {
			return nil, err
		}
		normRet, err = normalizeFuncType(rawRet)
		if err != nil {
			return nil, err
		}
	}

	stmt := &CreateFunctionStmt{
		Schema: schema, Name: name, OrReplace: orReplace,
		Args: args, ReturnType: normRet, Volatility: "VOLATILE",
	}
	var hasAS, hasLang, hasVol, hasStrict bool
	for p.cur.Kind != TokEOF && p.cur.Kind != TokSemicolon {
		switch {
		case p.cur.Kind == TokAs:
			if hasAS {
				return nil, fmt.Errorf("%w: conflicting or redundant AS clause in CREATE FUNCTION", ErrSyntax)
			}
			p.advance()
			if p.cur.Kind != TokString {
				return nil, fmt.Errorf("%w: expected string literal after AS in CREATE FUNCTION at offset %d", ErrSyntax, p.cur.Pos)
			}
			body, derr := decodeSQLStringToken(p.cur)
			if derr != nil {
				return nil, derr
			}
			p.advance()
			if p.cur.Kind == TokComma {
				return nil, fmt.Errorf("%w: multi-string AS definition in CREATE FUNCTION is not supported", ErrUnsupportedSQL)
			}
			stmt.Body, hasAS = body, true

		case p.isIdentWord("LANGUAGE"):
			if hasLang {
				return nil, fmt.Errorf("%w: conflicting or redundant LANGUAGE clause in CREATE FUNCTION", ErrSyntax)
			}
			p.advance()
			var lang string
			if p.cur.Kind == TokString {
				if lang, err = decodeSQLStringToken(p.cur); err != nil {
					return nil, err
				}
				p.advance()
			} else if lang, err = p.expectIdent(); err != nil {
				return nil, err
			}
			lang = strings.ToLower(strings.TrimSpace(lang))
			if lang != "sql" {
				return nil, fmt.Errorf("%w: CREATE FUNCTION ... LANGUAGE %s is not supported", ErrUnsupportedSQL, lang)
			}
			stmt.Language, hasLang = lang, true

		case p.isIdentWord("IMMUTABLE") || p.isIdentWord("STABLE") || p.isIdentWord("VOLATILE"):
			if hasVol {
				return nil, fmt.Errorf("%w: conflicting or redundant volatility clause in CREATE FUNCTION", ErrSyntax)
			}
			stmt.Volatility, hasVol = strings.ToUpper(p.cur.Raw), true
			p.advance()

		case p.isIdentWord("STRICT"):
			if hasStrict {
				return nil, fmt.Errorf("%w: conflicting or redundant strictness clause in CREATE FUNCTION", ErrSyntax)
			}
			stmt.Strict, hasStrict = true, true
			p.advance()

		case p.isIdentWord("RETURNS") || p.isIdentWord("CALLED"):
			isStrict := p.isIdentWord("RETURNS")
			p.advance()
			if isStrict {
				if _, err := p.expect(TokNull); err != nil {
					return nil, err
				}
			}
			if _, err := p.expect(TokOn); err != nil {
				return nil, err
			}
			if _, err := p.expect(TokNull); err != nil {
				return nil, err
			}
			if !p.isIdentWord("INPUT") {
				return nil, fmt.Errorf("%w: expected INPUT in null-input clause at offset %d", ErrSyntax, p.cur.Pos)
			}
			p.advance()
			if hasStrict {
				return nil, fmt.Errorf("%w: conflicting or redundant strictness clause in CREATE FUNCTION", ErrSyntax)
			}
			stmt.Strict, hasStrict = isStrict, true

		case p.cur.Kind == TokBegin:
			return nil, fmt.Errorf("%w: CREATE FUNCTION BEGIN ATOMIC body is not supported", ErrUnsupportedSQL)

		default:
			return nil, fmt.Errorf("%w: CREATE FUNCTION clause %q is not supported", ErrUnsupportedSQL, p.cur.Raw)
		}
	}
	if !hasLang {
		return nil, fmt.Errorf("%w: CREATE FUNCTION requires a LANGUAGE clause", ErrSyntax)
	}
	if !hasAS {
		return nil, fmt.Errorf("%w: CREATE FUNCTION requires an AS body", ErrSyntax)
	}
	if stmt.ReturnType == "TRIGGER" {
		if _, err := parseTriggerFunctionBody(stmt.Body); err != nil {
			return nil, err
		}
	} else if _, err := parseSQLFunctionBodyExpr(stmt.Body, stmt.Name, stmt.Args); err != nil {
		return nil, err
	}
	return stmt, nil
}

func (p *parser) parseDropFunction() (Stmt, error) {
	p.advance() // consume FUNCTION
	stmt := &DropFunctionStmt{}
	if p.isIdentWord("IF") {
		p.advance()
		if _, err := p.expect(TokExists); err != nil {
			return nil, err
		}
		stmt.IfExists = true
	}
	for {
		schema, name, err := p.parseFunctionName()
		if err != nil {
			return nil, err
		}
		target := DropFunctionTarget{Schema: schema, Name: name}
		if p.cur.Kind == TokLParen {
			args, err := p.parseFunctionArgList()
			if err != nil {
				return nil, err
			}
			target.HasArgTypes = true
			target.ArgTypes = make([]string, len(args))
			for i, a := range args {
				target.ArgTypes[i] = a.TypeName
			}
		}
		stmt.Targets = append(stmt.Targets, target)
		if p.cur.Kind != TokComma {
			break
		}
		p.advance()
	}
	if p.isIdentWord("CASCADE") {
		stmt.Cascade = true
		p.advance()
	} else if p.isIdentWord("RESTRICT") {
		p.advance()
	}
	return stmt, nil
}

func parseSQLFunctionBodyExpr(body, funcName string, args []FunctionArg) (Expr, error) {
	trimmed := strings.TrimSpace(body)
	if trimmed == "" {
		return nil, fmt.Errorf("%w: empty SQL function body", ErrSyntax)
	}
	parts, err := splitSQLStatements(trimmed)
	if err != nil {
		return nil, err
	}
	single := trimmed
	if len(parts) > 1 {
		return nil, fmt.Errorf("%w: multi-statement SQL function bodies are not supported", ErrUnsupportedSQL)
	}
	if len(parts) == 1 {
		single = strings.TrimSpace(parts[0])
	}
	if single == "" {
		return nil, fmt.Errorf("%w: empty SQL function body", ErrSyntax)
	}
	parsed, err := Parse(single)
	if err != nil {
		return nil, err
	}
	sel, ok := parsed.(*SelectStmt)
	if !ok || len(sel.With) > 0 || sel.Explain || sel.Distinct || sel.Values != nil || sel.setOp != nil ||
		sel.From.Name != "" || sel.From.Subquery != nil || sel.From.TableFunc != nil ||
		sel.Unnest != nil || sel.Join != nil || len(sel.ExtraJoins) > 0 ||
		sel.Where != nil || len(sel.GroupBy) > 0 || sel.Having != nil ||
		len(sel.OrderBy) > 0 || sel.Limit != nil || sel.Offset != nil ||
		sel.Locking != nil || len(sel.Select) != 1 || sel.Select[0].Star {
		return nil, fmt.Errorf("%w: SQL function body must be a single scalar SELECT expression", ErrUnsupportedSQL)
	}
	byName := make(map[string]int, len(args))
	for i, a := range args {
		if a.Name != "" {
			byName[strings.ToLower(a.Name)] = i
		}
	}
	expr := sel.Select[0].Expr
	_, _, err = transformExpr(expr, func(e Expr) (Expr, bool, bool, error) {
		switch n := e.(type) {
		case *ParamExpr:
			if n.Index < 0 || n.Index >= len(args) {
				return nil, false, false, fmt.Errorf("%w: parameter $%d out of range for function with %d arguments", ErrSyntax, n.Index+1, len(args))
			}
			return e, false, false, nil
		case *IdentExpr:
			if len(n.Parts) == 1 {
				if _, ok := byName[strings.ToLower(n.Parts[0])]; ok {
					return e, false, false, nil
				}
			} else if len(n.Parts) == 2 && strings.EqualFold(n.Parts[0], funcName) {
				if _, ok := byName[strings.ToLower(n.Parts[1])]; ok {
					return e, false, false, nil
				}
			}
			return nil, false, false, fmt.Errorf("%w: unknown identifier %q in SQL function body", ErrSyntax, n.Path())
		case *FuncExpr:
			if n.Star || n.Distinct {
				return nil, false, false, fmt.Errorf("%w: aggregate function %s in scalar SQL function body is not supported", ErrUnsupportedSQL, n.Name)
			}
		case *SubqueryExpr, *InSubqueryExpr, *ExistsExpr, *WindowExpr:
			return nil, false, false, fmt.Errorf("%w: unsupported expression %T in SQL function body", ErrUnsupportedSQL, e)
		}
		return e, false, true, nil
	})
	if err != nil {
		return nil, err
	}
	return expr, nil
}

func openOrCreateFunctionsCollection(mgr *collections.CollectionManager) (*collections.Collection, error) {
	col, err := mgr.OpenCollection(reservedFunctionsCollection)
	if err == nil {
		return col, nil
	}
	if !errors.Is(err, collections.ErrCollectionNotFound) {
		return nil, err
	}
	meta := collections.CollectionMeta{
		Name:    reservedFunctionsCollection,
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}
	if _, _, err := mgr.CreateCollectionWithStatus(meta); err != nil {
		return nil, err
	}
	return mgr.OpenCollection(reservedFunctionsCollection)
}

// ExecCreateFunction persists a CREATE [OR REPLACE] FUNCTION definition.
func ExecCreateFunction(ctx context.Context, mgr *collections.CollectionManager, stmt *CreateFunctionStmt) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if mgr == nil {
		return errors.New("treedb/sql: nil CollectionManager")
	}
	if stmt == nil {
		return fmt.Errorf("%w: nil CREATE FUNCTION statement", ErrSyntax)
	}
	if stmt.ReturnType == "TRIGGER" {
		if _, err := parseTriggerFunctionBody(stmt.Body); err != nil {
			return err
		}
	} else if _, err := parseSQLFunctionBodyExpr(stmt.Body, stmt.Name, stmt.Args); err != nil {
		return err
	}
	unlock, err := acquireTableWriteLock(ctx, mgr, reservedFunctionsCollection)
	if err != nil {
		return err
	}
	defer unlock()

	col, err := openOrCreateFunctionsCollection(mgr)
	if err != nil {
		return err
	}
	argTypes := make([]string, len(stmt.Args))
	for i, a := range stmt.Args {
		argTypes[i] = a.TypeName
	}
	id := funcDocID(stmt.Schema, stmt.Name, argTypes)
	existing, err := col.Get(id)
	if err != nil {
		return err
	}
	if len(existing) > 0 && !stmt.OrReplace {
		return funcErr(sqlStateDuplicateFunction, "function %q already exists with same argument types", formatFuncDisplayName(stmt.Schema, stmt.Name, argTypes, false))
	}
	payload, err := json.Marshal(persistedFunctionDef{
		Schema: stmt.Schema, Name: stmt.Name, Args: stmt.Args, ReturnType: stmt.ReturnType,
		Body: stmt.Body, Language: stmt.Language, Volatility: stmt.Volatility, Strict: stmt.Strict,
	})
	if err != nil {
		return err
	}
	if len(existing) > 0 {
		if matched, err := col.Replace(id, payload); err != nil {
			return err
		} else if matched {
			funcCatalogCache.Delete(col)
			return nil
		}
	}
	if _, err := col.InsertBatch([][]byte{id}, [][]byte{payload}); err != nil {
		return err
	}
	funcCatalogCache.Delete(col)
	return nil
}

// ExecDropFunction removes one or more registered functions from persistence.
func ExecDropFunction(ctx context.Context, mgr *collections.CollectionManager, stmt *DropFunctionStmt) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if mgr == nil {
		return errors.New("treedb/sql: nil CollectionManager")
	}
	if stmt == nil || len(stmt.Targets) == 0 {
		return fmt.Errorf("%w: nil DROP FUNCTION statement", ErrSyntax)
	}
	unlock, err := acquireTableWriteLock(ctx, mgr, reservedFunctionsCollection)
	if err != nil {
		return err
	}
	defer unlock()

	col, err := mgr.OpenCollection(reservedFunctionsCollection)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			if stmt.IfExists {
				return nil
			}
			t0 := stmt.Targets[0]
			return funcErr(sqlStateUndefinedFunction, "function %s does not exist", formatFuncDisplayName(t0.Schema, t0.Name, t0.ArgTypes, t0.HasArgTypes))
		}
		return err
	}

	var deleteIDs [][]byte
	for _, target := range stmt.Targets {
		if target.HasArgTypes {
			id := funcDocID(target.Schema, target.Name, target.ArgTypes)
			existing, err := col.Get(id)
			if err != nil {
				return err
			}
			if len(existing) == 0 {
				if stmt.IfExists {
					continue
				}
				return funcErr(sqlStateUndefinedFunction, "function %s does not exist", formatFuncDisplayName(target.Schema, target.Name, target.ArgTypes, true))
			}
			deleteIDs = append(deleteIDs, id)
			continue
		}
		var matches [][]byte
		wantKey := funcLookupKey(target.Schema, target.Name)
		_, err := col.ScanDocumentsFunc(math.MaxInt, func(rec collections.DocumentRecord) (bool, error) {
			if len(rec.Document) == 0 {
				return true, nil
			}
			var def persistedFunctionDef
			if uerr := json.Unmarshal(rec.Document, &def); uerr != nil {
				return false, fmt.Errorf("treedb/sql: corrupt function metadata: %w", uerr)
			}
			if funcLookupKey(def.Schema, def.Name) == wantKey {
				matches = append(matches, append([]byte(nil), rec.ID...))
			}
			return true, nil
		})
		if err != nil {
			return err
		}
		switch len(matches) {
		case 0:
			if !stmt.IfExists {
				return funcErr(sqlStateUndefinedFunction, "function %s does not exist", formatFuncDisplayName(target.Schema, target.Name, nil, false))
			}
		case 1:
			deleteIDs = append(deleteIDs, matches[0])
		default:
			return funcErr(sqlStateAmbiguousFunction, "function name %q is not unique", formatFuncDisplayName(target.Schema, target.Name, nil, false))
		}
	}
	for _, id := range deleteIDs {
		if err := col.Delete(id); err != nil {
			return err
		}
	}
	funcCatalogCache.Delete(col)
	return nil
}

// --- Copy-on-write AST Expansion ---

func selectUsesRegisteredFunc(mgr *collections.CollectionManager, sel *SelectStmt) bool {
	snap, err := loadFuncCatalog(mgr)
	if err != nil || snap == nil || len(snap.byKey) == 0 || sel == nil {
		return false
	}
	_, changed, expErr := expandSelectStmtFuncs(snap, sel)
	return changed || expErr != nil
}

func expandUserFunctionsInStmt(ctx context.Context, mgr *collections.CollectionManager, stmt Stmt) (Stmt, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	snap, err := loadFuncCatalog(mgr)
	if err != nil || snap == nil || len(snap.byKey) == 0 {
		return stmt, err
	}
	switch s := stmt.(type) {
	case *SelectStmt:
		if out, ch, err := expandSelectStmtFuncs(snap, s); err != nil || !ch {
			return stmt, err
		} else {
			return out, nil
		}
	case *InsertStmt:
		if out, ch, err := expandInsertStmtFuncs(snap, s); err != nil || !ch {
			return stmt, err
		} else {
			return out, nil
		}
	case *UpdateStmt:
		if out, ch, err := expandUpdateStmtFuncs(snap, s); err != nil || !ch {
			return stmt, err
		} else {
			return out, nil
		}
	case *DeleteStmt:
		if out, ch, err := expandDeleteStmtFuncs(snap, s); err != nil || !ch {
			return stmt, err
		} else {
			return out, nil
		}
	case *CreateTableStmt:
		if s.AsSelect == nil {
			return stmt, nil
		}
		if asSel, ch, err := expandSelectStmtFuncs(snap, s.AsSelect); err != nil || !ch {
			return stmt, err
		} else {
			cp := *s
			cp.AsSelect = asSel
			return &cp, nil
		}
	default:
		return stmt, nil
	}
}

func mapSliceCOW[T any](in []T, fn func(T) (T, bool, error)) ([]T, bool, error) {
	var out []T
	changed := false
	for i, item := range in {
		next, ch, err := fn(item)
		if err != nil {
			return nil, false, err
		}
		if ch {
			if !changed {
				out = make([]T, len(in))
				copy(out[:i], in[:i])
				changed = true
			}
			out[i] = next
		} else if changed {
			out[i] = item
		}
	}
	if !changed {
		return in, false, nil
	}
	return out, true, nil
}

func expandSelectItemsFuncs(snap *funcCatalogSnapshot, items []SelectItem) ([]SelectItem, bool, error) {
	return mapSliceCOW(items, func(it SelectItem) (SelectItem, bool, error) {
		if it.Star || it.Expr == nil {
			return it, false, nil
		}
		origFn, wasFn := it.Expr.(*FuncExpr)
		ex, ch, err := expandExprFuncs(snap, it.Expr, 0)
		if err != nil || !ch {
			return it, false, err
		}
		it.Expr = ex
		if it.Alias == "" && wasFn {
			_, it.Alias = splitFuncCallName(origFn.Name)
		}
		return it, true, nil
	})
}

func expandExprSliceFuncs(snap *funcCatalogSnapshot, exprs []Expr, depth int) ([]Expr, bool, error) {
	return mapSliceCOW(exprs, func(e Expr) (Expr, bool, error) { return expandExprFuncs(snap, e, depth) })
}

func expandTableFuncFuncs(snap *funcCatalogSnapshot, tf *TableFunc) (*TableFunc, bool, error) {
	if tf == nil || len(tf.Args) == 0 {
		return tf, false, nil
	}
	args, ch, err := expandExprSliceFuncs(snap, tf.Args, 0)
	if err != nil || !ch {
		return tf, false, err
	}
	cp := *tf
	cp.Args = args
	return &cp, true, nil
}

func expandJoinClauseFuncs(snap *funcCatalogSnapshot, j *JoinClause) (*JoinClause, bool, error) {
	if j == nil {
		return nil, false, nil
	}
	sub, subCh, err := expandSelectStmtFuncs(snap, j.Subquery)
	if err != nil {
		return nil, false, err
	}
	tf, tfCh, err := expandTableFuncFuncs(snap, j.TableFunc)
	if err != nil {
		return nil, false, err
	}
	onExpr, onCh, err := expandExprFuncs(snap, j.OnExpr, 0)
	if err != nil || (!subCh && !tfCh && !onCh) {
		return j, false, err
	}
	cp := *j
	cp.Subquery, cp.TableFunc, cp.OnExpr = sub, tf, onExpr
	return &cp, true, nil
}

func expandSelectStmtFuncs(snap *funcCatalogSnapshot, sel *SelectStmt) (*SelectStmt, bool, error) {
	if sel == nil {
		return nil, false, nil
	}
	changed := false
	cp := *sel
	if out, ch, err := mapSliceCOW(sel.With, func(cte *CTEDef) (*CTEDef, bool, error) {
		if cte == nil {
			return nil, false, nil
		}
		q, c, err := expandSelectStmtFuncs(snap, cte.Query)
		if err != nil || !c {
			return cte, false, err
		}
		dup := *cte
		dup.Query = q
		return &dup, true, nil
	}); err != nil {
		return nil, false, err
	} else if ch {
		cp.With, changed = out, true
	}
	if out, ch, err := expandSelectItemsFuncs(snap, sel.Select); err != nil {
		return nil, false, err
	} else if ch {
		cp.Select, changed = out, true
	}
	if out, ch, err := mapSliceCOW(sel.Values, func(row []Expr) ([]Expr, bool, error) {
		return expandExprSliceFuncs(snap, row, 0)
	}); err != nil {
		return nil, false, err
	} else if ch {
		cp.Values, changed = out, true
	}
	if sub, ch, err := expandSelectStmtFuncs(snap, sel.From.Subquery); err != nil {
		return nil, false, err
	} else if ch {
		cp.From.Subquery, changed = sub, true
	}
	if tf, ch, err := expandTableFuncFuncs(snap, sel.From.TableFunc); err != nil {
		return nil, false, err
	} else if ch {
		cp.From.TableFunc, changed = tf, true
	}
	if j, ch, err := expandJoinClauseFuncs(snap, sel.Join); err != nil {
		return nil, false, err
	} else if ch {
		cp.Join, changed = j, true
	}
	if out, ch, err := mapSliceCOW(sel.ExtraJoins, func(ej *JoinClause) (*JoinClause, bool, error) {
		return expandJoinClauseFuncs(snap, ej)
	}); err != nil {
		return nil, false, err
	} else if ch {
		cp.ExtraJoins, changed = out, true
	}
	if w, ch, err := expandExprFuncs(snap, sel.Where, 0); err != nil {
		return nil, false, err
	} else if ch {
		cp.Where, changed = w, true
	}
	if gb, ch, err := expandExprSliceFuncs(snap, sel.GroupBy, 0); err != nil {
		return nil, false, err
	} else if ch {
		cp.GroupBy, changed = gb, true
	}
	if h, ch, err := expandExprFuncs(snap, sel.Having, 0); err != nil {
		return nil, false, err
	} else if ch {
		cp.Having, changed = h, true
	}
	if out, ch, err := mapSliceCOW(sel.OrderBy, func(o OrderByItem) (OrderByItem, bool, error) {
		ex, c, err := expandExprFuncs(snap, o.Expr, 0)
		if err != nil || !c {
			return o, false, err
		}
		o.Expr = ex
		return o, true, nil
	}); err != nil {
		return nil, false, err
	} else if ch {
		cp.OrderBy, changed = out, true
	}
	if l, ch, err := expandExprFuncs(snap, sel.Limit, 0); err != nil {
		return nil, false, err
	} else if ch {
		cp.Limit, changed = l, true
	}
	if o, ch, err := expandExprFuncs(snap, sel.Offset, 0); err != nil {
		return nil, false, err
	} else if ch {
		cp.Offset, changed = o, true
	}
	if so, ch, err := expandValuesSetOpFuncs(snap, sel.setOp); err != nil {
		return nil, false, err
	} else if ch {
		cp.setOp, changed = so, true
	}
	if !changed {
		return sel, false, nil
	}
	cp.pkFast = nil
	return &cp, true, nil
}

func expandAssignmentsFuncs(snap *funcCatalogSnapshot, assigns []Assignment) ([]Assignment, bool, error) {
	return mapSliceCOW(assigns, func(a Assignment) (Assignment, bool, error) {
		ex, ch, err := expandExprFuncs(snap, a.Value, 0)
		if err != nil || !ch {
			return a, false, err
		}
		return Assignment{Column: a.Column, Value: ex}, true, nil
	})
}

func expandInsertStmtFuncs(snap *funcCatalogSnapshot, ins *InsertStmt) (*InsertStmt, bool, error) {
	changed := false
	cp := *ins
	if out, ch, err := mapSliceCOW(ins.Rows, func(row []Expr) ([]Expr, bool, error) {
		return expandExprSliceFuncs(snap, row, 0)
	}); err != nil {
		return nil, false, err
	} else if ch {
		cp.Rows, changed = out, true
	}
	if sel, ch, err := expandSelectStmtFuncs(snap, ins.Select); err != nil {
		return nil, false, err
	} else if ch {
		cp.Select, changed = sel, true
	}
	if ins.OnConflict != nil {
		oc, ocCh := *ins.OnConflict, false
		if assigns, ch, err := expandAssignmentsFuncs(snap, ins.OnConflict.Assignments); err != nil {
			return nil, false, err
		} else if ch {
			oc.Assignments, ocCh = assigns, true
		}
		if w, ch, err := expandExprFuncs(snap, ins.OnConflict.Where, 0); err != nil {
			return nil, false, err
		} else if ch {
			oc.Where, ocCh = w, true
		}
		if ocCh {
			cp.OnConflict, changed = &oc, true
		}
	}
	if ret, ch, err := expandSelectItemsFuncs(snap, ins.Returning); err != nil {
		return nil, false, err
	} else if ch {
		cp.Returning, changed = ret, true
	}
	if !changed {
		return ins, false, nil
	}
	return &cp, true, nil
}

func expandUpdateStmtFuncs(snap *funcCatalogSnapshot, upd *UpdateStmt) (*UpdateStmt, bool, error) {
	changed := false
	cp := *upd
	if assigns, ch, err := expandAssignmentsFuncs(snap, upd.Assignments); err != nil {
		return nil, false, err
	} else if ch {
		cp.Assignments, changed = assigns, true
	}
	if w, ch, err := expandExprFuncs(snap, upd.Where, 0); err != nil {
		return nil, false, err
	} else if ch {
		cp.Where, changed = w, true
	}
	if ret, ch, err := expandSelectItemsFuncs(snap, upd.Returning); err != nil {
		return nil, false, err
	} else if ch {
		cp.Returning, changed = ret, true
	}
	if !changed {
		return upd, false, nil
	}
	return &cp, true, nil
}

func expandDeleteStmtFuncs(snap *funcCatalogSnapshot, del *DeleteStmt) (*DeleteStmt, bool, error) {
	changed := false
	cp := *del
	if w, ch, err := expandExprFuncs(snap, del.Where, 0); err != nil {
		return nil, false, err
	} else if ch {
		cp.Where, changed = w, true
	}
	if ret, ch, err := expandSelectItemsFuncs(snap, del.Returning); err != nil {
		return nil, false, err
	} else if ch {
		cp.Returning, changed = ret, true
	}
	if !changed {
		return del, false, nil
	}
	return &cp, true, nil
}

func splitFuncCallName(raw string) (schema, name string) {
	lower := strings.ToLower(strings.TrimSpace(raw))
	if dot := strings.LastIndexByte(lower, '.'); dot >= 0 {
		s, n := lower[:dot], lower[dot+1:]
		if s == "public" {
			return "", n
		}
		return s, n
	}
	return "", lower
}

func lookupFuncCandidates(snap *funcCatalogSnapshot, rawName string, arity int) []*cachedFuncEntry {
	schema, name := splitFuncCallName(rawName)
	var matches []*cachedFuncEntry
	for _, entry := range snap.byKey[funcLookupKey(schema, name)] {
		if len(entry.argTypes) == arity {
			matches = append(matches, entry)
		}
	}
	return matches
}

func inferArgTypeFamily(e Expr) string {
	switch n := e.(type) {
	case *LiteralExpr:
		switch n.Val.Kind {
		case query.KindInt64:
			return "int"
		case query.KindFloat64:
			return "float"
		case query.KindString:
			return "text"
		case query.KindBool:
			return "bool"
		case query.KindBytes:
			return "bytea"
		}
	case *CastExpr:
		return typeFamily(n.TargetType)
	}
	return ""
}

func typeFamily(normType string) string {
	u := strings.ToUpper(normType)
	switch {
	case u == "INT2" || u == "INT4" || u == "INT64" || u == "INT" || u == "INTEGER" || u == "BIGINT" || u == "SMALLINT":
		return "int"
	case u == "FLOAT4" || u == "FLOAT64" || u == "REAL" || u == "DOUBLE PRECISION" || strings.HasPrefix(u, "NUMERIC"):
		return "float"
	case u == "TEXT" || u == "NAME" || strings.HasPrefix(u, "VARCHAR") || strings.HasPrefix(u, "CHAR"):
		return "text"
	case u == "BOOL" || u == "BOOLEAN":
		return "bool"
	case u == "BYTEA":
		return "bytea"
	}
	return strings.ToLower(u)
}

func selectFuncCandidate(candidates []*cachedFuncEntry, args []Expr) (*cachedFuncEntry, error) {
	if len(candidates) == 1 {
		return candidates[0], nil
	}
	var matched []*cachedFuncEntry
	for _, c := range candidates {
		ok := true
		for i, a := range args {
			if fam := inferArgTypeFamily(a); fam != "" && typeFamily(c.argTypes[i]) != fam {
				ok = false
				break
			}
		}
		if ok {
			matched = append(matched, c)
		}
	}
	if len(matched) == 1 {
		return matched[0], nil
	}
	return nil, funcErr(sqlStateAmbiguousFunction, "function %s is not unique", candidates[0].def.Name)
}

func expandExprFuncs(snap *funcCatalogSnapshot, e Expr, depth int) (Expr, bool, error) {
	return transformExpr(e, func(cur Expr) (Expr, bool, bool, error) {
		switch n := cur.(type) {
		case *FuncExpr:
			args, argsCh, err := expandExprSliceFuncs(snap, n.Args, depth)
			if err != nil {
				return nil, false, false, err
			}
			if !n.Star && !n.Distinct {
				if candidates := lookupFuncCandidates(snap, n.Name, len(args)); len(candidates) > 0 {
					if depth >= maxUserFuncExpandDepth {
						return nil, false, false, fmt.Errorf("%w: SQL function expansion depth limit (%d) exceeded for %q", ErrUnsupportedSQL, maxUserFuncExpandDepth, n.Name)
					}
					entry, err := selectFuncCandidate(candidates, args)
					if err != nil {
						return nil, false, false, err
					}
					if entry.def.ReturnType == "TRIGGER" {
						return nil, false, false, funcErr(sqlStateFeatureNotSupported, "trigger functions can only be called as triggers")
					}
					refCounts := countFuncBodyParamRefs(entry.bodyExpr, entry.def.Name, entry.byName, len(args))
					for i, a := range args {
						if !exprHasVolatileFunc(snap, a) {
							continue
						}
						strictChecks := 0
						if entry.def.Strict {
							if lit, ok := a.(*LiteralExpr); !ok || lit.Val.IsNullOrMissing() {
								strictChecks = 1
							}
						}
						unusedCheck := 0
						if refCounts[i] == 0 && strictChecks == 0 {
							unusedCheck = 1
						}
						if total := refCounts[i] + strictChecks + unusedCheck; total != 1 {
							return nil, false, false, fmt.Errorf("%w: volatile argument expression cannot be evaluated %d times in SQL function %q", ErrUnsupportedSQL, total, entry.def.Name)
						}
					}
					castArgs := make([]Expr, len(args))
					var unusedCheckArgs []Expr
					hasLitNull := false
					for i, a := range args {
						paramType := entry.argTypes[i]
						if lit, ok := a.(*LiteralExpr); ok {
							if lit.Val.IsNullOrMissing() {
								hasLitNull = true
								castArgs[i] = a
							} else {
								castVal, cerr := evalSQLCastValue(lit.Val, paramType)
								if cerr != nil {
									return nil, false, false, cerr
								}
								castArgs[i] = &LiteralExpr{Val: castVal}
							}
						} else {
							castArgs[i] = &CastExpr{Expr: a, TargetType: paramType}
							if refCounts[i] == 0 {
								unusedCheckArgs = append(unusedCheckArgs, castArgs[i])
							}
						}
					}
					if entry.def.Strict && hasLitNull {
						return &LiteralExpr{Val: query.NullValue()}, true, false, nil
					}
					subst, _, _ := transformExpr(entry.bodyExpr, func(be Expr) (Expr, bool, bool, error) {
						switch b := be.(type) {
						case *ParamExpr:
							if b.Index >= 0 && b.Index < len(castArgs) {
								return castArgs[b.Index], true, false, nil
							}
						case *IdentExpr:
							if len(b.Parts) == 1 {
								if idx, ok := entry.byName[strings.ToLower(b.Parts[0])]; ok && idx < len(castArgs) {
									return castArgs[idx], true, false, nil
								}
							} else if len(b.Parts) == 2 && strings.EqualFold(b.Parts[0], entry.def.Name) {
								if idx, ok := entry.byName[strings.ToLower(b.Parts[1])]; ok && idx < len(castArgs) {
									return castArgs[idx], true, false, nil
								}
							}
						}
						return be, false, true, nil
					})
					expandedBody, _, err := expandExprFuncs(snap, subst, depth+1)
					if err != nil {
						return nil, false, false, err
					}
					var result Expr = &CastExpr{Expr: expandedBody, TargetType: entry.def.ReturnType}
					if entry.def.Strict && len(castArgs) > 0 {
						var nullCond Expr
						for _, a := range castArgs {
							if lit, ok := a.(*LiteralExpr); ok && !lit.Val.IsNullOrMissing() {
								continue
							}
							chk := &UnaryExpr{Op: query.OpIsNull, Child: a}
							if nullCond == nil {
								nullCond = chk
							} else {
								nullCond = &BinaryExpr{Op: query.OpOr, Left: nullCond, Right: chk}
							}
						}
						if nullCond != nil {
							result = &CaseExpr{
								Whens: []CaseWhen{{Cond: nullCond, Result: &LiteralExpr{Val: query.NullValue()}}},
								Else:  result,
							}
						}
					} else if len(unusedCheckArgs) > 0 {
						var checkCond Expr
						for _, a := range unusedCheckArgs {
							chk := &UnaryExpr{Op: query.OpIsNull, Child: a}
							if checkCond == nil {
								checkCond = chk
							} else {
								checkCond = &BinaryExpr{Op: query.OpOr, Left: checkCond, Right: chk}
							}
						}
						result = &CaseExpr{
							Whens: []CaseWhen{{Cond: checkCond, Result: result}},
							Else:  result,
						}
					}
					return result, true, false, nil
				}
			}
			if !argsCh {
				return n, false, false, nil
			}
			cp := *n
			cp.Args = args
			return &cp, true, false, nil

		case *SubqueryExpr:
			q, ch, err := expandSelectStmtFuncs(snap, n.Query)
			if err != nil || !ch {
				return n, false, false, err
			}
			return &SubqueryExpr{Query: q}, true, false, nil

		case *InSubqueryExpr:
			c, cCh, err := expandExprFuncs(snap, n.Child, depth)
			if err != nil {
				return nil, false, false, err
			}
			q, qCh, err := expandSelectStmtFuncs(snap, n.Query)
			if err != nil {
				return nil, false, false, err
			}
			if !cCh && !qCh {
				return n, false, false, nil
			}
			return &InSubqueryExpr{Child: c, Query: q, Negated: n.Negated}, true, false, nil

		case *ExistsExpr:
			q, ch, err := expandSelectStmtFuncs(snap, n.Query)
			if err != nil || !ch {
				return n, false, false, err
			}
			return &ExistsExpr{Query: q, Negated: n.Negated}, true, false, nil
		}
		return cur, false, true, nil
	})
}

// transformExpr walks an Expr tree copy-on-write. pre returns
// (replacement, replaced, recurse, err); when replaced is true, replacement is
// returned immediately without recursing into it.
func transformExpr(e Expr, pre func(Expr) (Expr, bool, bool, error)) (Expr, bool, error) {
	if e == nil {
		return nil, false, nil
	}
	rep, replaced, recurse, err := pre(e)
	if err != nil || replaced || !recurse {
		return rep, replaced, err
	}
	transformSlice := func(in []Expr) ([]Expr, bool, error) {
		return mapSliceCOW(in, func(el Expr) (Expr, bool, error) { return transformExpr(el, pre) })
	}
	switch n := e.(type) {
	case *BinaryExpr:
		l, lCh, err := transformExpr(n.Left, pre)
		if err != nil {
			return nil, false, err
		}
		r, rCh, err := transformExpr(n.Right, pre)
		if err != nil || (!lCh && !rCh) {
			return n, false, err
		}
		return &BinaryExpr{Op: n.Op, Left: l, Right: r}, true, nil
	case *UnaryExpr:
		c, ch, err := transformExpr(n.Child, pre)
		if err != nil || !ch {
			return n, false, err
		}
		return &UnaryExpr{Op: n.Op, Child: c}, true, nil
	case *InExpr:
		c, cCh, err := transformExpr(n.Child, pre)
		if err != nil {
			return nil, false, err
		}
		list, lCh, err := transformSlice(n.List)
		if err != nil || (!cCh && !lCh) {
			return n, false, err
		}
		return &InExpr{Child: c, List: list, Negated: n.Negated}, true, nil
	case *BetweenExpr:
		c, cCh, err := transformExpr(n.Child, pre)
		if err != nil {
			return nil, false, err
		}
		lo, loCh, err := transformExpr(n.Low, pre)
		if err != nil {
			return nil, false, err
		}
		hi, hiCh, err := transformExpr(n.High, pre)
		if err != nil || (!cCh && !loCh && !hiCh) {
			return n, false, err
		}
		return &BetweenExpr{Child: c, Low: lo, High: hi, Negated: n.Negated}, true, nil
	case *LikeExpr:
		c, cCh, err := transformExpr(n.Child, pre)
		if err != nil {
			return nil, false, err
		}
		p, pCh, err := transformExpr(n.Pattern, pre)
		if err != nil || (!cCh && !pCh) {
			return n, false, err
		}
		return &LikeExpr{Child: c, Pattern: p, CaseInsensitive: n.CaseInsensitive, Negated: n.Negated}, true, nil
	case *JSONPathExpr:
		t, ch, err := transformExpr(n.Target, pre)
		if err != nil || !ch {
			return n, false, err
		}
		cp := *n
		cp.Target = t
		return &cp, true, nil
	case *FuncExpr:
		args, ch, err := transformSlice(n.Args)
		if err != nil || !ch {
			return n, false, err
		}
		cp := *n
		cp.Args = args
		return &cp, true, nil
	case *CastExpr:
		ex, ch, err := transformExpr(n.Expr, pre)
		if err != nil || !ch {
			return n, false, err
		}
		return &CastExpr{Expr: ex, TargetType: n.TargetType}, true, nil
	case *ArrayExpr:
		elems, ch, err := transformSlice(n.Elements)
		if err != nil || !ch {
			return n, false, err
		}
		return &ArrayExpr{Elements: elems}, true, nil
	case *SubscriptExpr:
		t, tCh, err := transformExpr(n.Target, pre)
		if err != nil {
			return nil, false, err
		}
		idx, iCh, err := transformExpr(n.Index, pre)
		if err != nil || (!tCh && !iCh) {
			return n, false, err
		}
		return &SubscriptExpr{Target: t, Index: idx}, true, nil
	case *CaseExpr:
		op, opCh, err := transformExpr(n.Operand, pre)
		if err != nil {
			return nil, false, err
		}
		el, elCh, err := transformExpr(n.Else, pre)
		if err != nil {
			return nil, false, err
		}
		whens, wCh, err := mapSliceCOW(n.Whens, func(w CaseWhen) (CaseWhen, bool, error) {
			c, cCh, err := transformExpr(w.Cond, pre)
			if err != nil {
				return w, false, err
			}
			r, rCh, err := transformExpr(w.Result, pre)
			if err != nil || (!cCh && !rCh) {
				return w, false, err
			}
			return CaseWhen{Cond: c, Result: r}, true, nil
		})
		if err != nil || (!opCh && !elCh && !wCh) {
			return n, false, err
		}
		return &CaseExpr{Operand: op, Whens: whens, Else: el}, true, nil
	case *WindowExpr:
		fnCopy, fnCh := n.Func, false
		if n.Func != nil {
			args, ch, err := transformSlice(n.Func.Args)
			if err != nil {
				return nil, false, err
			}
			if ch {
				f := *n.Func
				f.Args = args
				fnCopy, fnCh = &f, true
			}
		}
		overCopy, overCh := n.Over, false
		if n.Over != nil {
			part, pCh, err := transformSlice(n.Over.PartitionBy)
			if err != nil {
				return nil, false, err
			}
			ob, obCh, err := mapSliceCOW(n.Over.OrderBy, func(o OrderByItem) (OrderByItem, bool, error) {
				ex, ch, err := transformExpr(o.Expr, pre)
				if err != nil || !ch {
					return o, false, err
				}
				o.Expr = ex
				return o, true, nil
			})
			if err != nil {
				return nil, false, err
			}
			if pCh || obCh {
				oc := *n.Over
				oc.PartitionBy, oc.OrderBy = part, ob
				overCopy, overCh = &oc, true
			}
		}
		if !fnCh && !overCh {
			return n, false, nil
		}
		return &WindowExpr{Func: fnCopy, Over: overCopy}, true, nil
	default:
		return e, false, nil
	}
}

func exprHasIdentOrSubquery(e Expr) bool {
	found := false
	_, _, _ = transformExpr(e, func(cur Expr) (Expr, bool, bool, error) {
		if found {
			return cur, false, false, nil
		}
		switch cur.(type) {
		case *IdentExpr, *SubqueryExpr, *InSubqueryExpr, *ExistsExpr, *WindowExpr:
			found = true
			return cur, false, false, nil
		}
		return cur, false, true, nil
	})
	return found
}

func countFuncBodyParamRefs(body Expr, funcName string, byName map[string]int, numArgs int) []int {
	counts := make([]int, numArgs)
	_, _, _ = transformExpr(body, func(cur Expr) (Expr, bool, bool, error) {
		switch b := cur.(type) {
		case *ParamExpr:
			if b.Index >= 0 && b.Index < numArgs {
				counts[b.Index]++
			}
			return cur, false, false, nil
		case *IdentExpr:
			if len(b.Parts) == 1 {
				if idx, ok := byName[strings.ToLower(b.Parts[0])]; ok && idx < numArgs {
					counts[idx]++
				}
			} else if len(b.Parts) == 2 && strings.EqualFold(b.Parts[0], funcName) {
				if idx, ok := byName[strings.ToLower(b.Parts[1])]; ok && idx < numArgs {
					counts[idx]++
				}
			}
			return cur, false, false, nil
		}
		return cur, false, true, nil
	})
	return counts
}

func isVolatileBuiltinName(name string) bool {
	switch strings.ToUpper(name) {
	case "NEXTVAL", "SETVAL", "CURRVAL", "LASTVAL",
		"RANDOM", "GEN_RANDOM_UUID", "UUID_GENERATE_V4",
		"CLOCK_TIMESTAMP", "TIMEOFDAY", "PG_SLEEP":
		return true
	}
	return false
}

func exprHasVolatileFunc(snap *funcCatalogSnapshot, e Expr) bool {
	found := false
	_, _, _ = transformExpr(e, func(cur Expr) (Expr, bool, bool, error) {
		if found {
			return cur, false, false, nil
		}
		if fn, ok := cur.(*FuncExpr); ok {
			if isVolatileBuiltinName(fn.Name) {
				found = true
				return cur, false, false, nil
			}
			if snap != nil {
				for _, c := range lookupFuncCandidates(snap, fn.Name, len(fn.Args)) {
					if c.def.Volatility == "" || c.def.Volatility == "VOLATILE" {
						found = true
						return cur, false, false, nil
					}
				}
			}
		}
		return cur, false, true, nil
	})
	return found
}
