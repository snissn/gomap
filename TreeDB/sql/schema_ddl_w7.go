package sql

import (
	"context"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"sort"
	"strings"

	"github.com/snissn/gomap/TreeDB/collections"
)

// reservedSchemasCollection persists explicitly created SQL schemas across DB restarts.
// Document key layout inside _treedb_sql_schemas (DocumentFormatJSON):
//   - "schema:<name>" -> persistedSchemaDef JSON
const (
	reservedSchemasCollection = "_treedb_sql_schemas"

	sqlStateDuplicateSchema       = "42P06"
	sqlStateUndefinedTable        = "42P01"
	sqlStateInvalidSchemaName     = "3F000"
	sqlStateInsufficientPrivilege = "42501"
	sqlStateDependentObjectsExist = "2BP01"
	missingSearchPathSentinel     = "\x00missing_search_path\x00."
)

// CreateSchemaStmt represents CREATE SCHEMA [IF NOT EXISTS] name [AUTHORIZATION role]
// or CREATE SCHEMA [IF NOT EXISTS] AUTHORIZATION role.
type CreateSchemaStmt struct {
	Name          string
	IfNotExists   bool
	Authorization string
}

func (*CreateSchemaStmt) stmtNode() {}

// DropSchemaStmt represents DROP SCHEMA [IF EXISTS] name [, ...] [CASCADE | RESTRICT].
type DropSchemaStmt struct {
	Names    []string
	IfExists bool
	Cascade  bool
}

func (*DropSchemaStmt) stmtNode() {}

// SetSearchPathStmt represents SET [SESSION | LOCAL] search_path { TO | = } { DEFAULT | schema [, ...] }.
type SetSearchPathStmt struct {
	Schemas        []string
	ResetToDefault bool
	Local          bool
}

func (*SetSearchPathStmt) stmtNode() {}

// ShowSearchPathStmt represents SHOW search_path.
type ShowSearchPathStmt struct{}

func (*ShowSearchPathStmt) stmtNode() {}

type persistedSchemaDef struct {
	Name  string `json:"name"`
	Owner string `json:"owner,omitempty"`
}

func schemaErr(code, format string, a ...any) error {
	return &SQLStateError{Code: code, Message: fmt.Sprintf(format, a...)}
}

func normalizeSchemaIdent(name string, quoted bool) string {
	if quoted {
		return name
	}
	return strings.ToLower(name)
}

func (p *parser) parseSchemaIdent() (string, error) {
	quoted := p.cur.Kind == TokQuotedIdent
	name, err := p.expectIdent()
	if err != nil {
		return "", err
	}
	if name == "" {
		return "", fmt.Errorf("%w: schema name cannot be empty", ErrSyntax)
	}
	return normalizeSchemaIdent(name, quoted), nil
}

func (p *parser) parseSchemaRoleSpec() (string, error) {
	quoted := p.cur.Kind == TokQuotedIdent
	name, err := p.expectIdent()
	if err != nil {
		return "", err
	}
	if !quoted {
		switch strings.ToUpper(name) {
		case "CURRENT_USER", "CURRENT_ROLE", "SESSION_USER":
			return "postgres", nil
		}
		return strings.ToLower(name), nil
	}
	return name, nil
}

func (p *parser) parseCreateSchema() (Stmt, error) {
	p.advance() // consume SCHEMA
	ine, err := p.parseIfNotExists()
	if err != nil {
		return nil, err
	}
	stmt := &CreateSchemaStmt{IfNotExists: ine}
	if p.isIdentWord("AUTHORIZATION") {
		p.advance()
		owner, err := p.parseSchemaRoleSpec()
		if err != nil {
			return nil, err
		}
		stmt.Name, stmt.Authorization = owner, owner
	} else {
		name, err := p.parseSchemaIdent()
		if err != nil {
			return nil, err
		}
		stmt.Name = name
		if p.isIdentWord("AUTHORIZATION") {
			p.advance()
			if stmt.Authorization, err = p.parseSchemaRoleSpec(); err != nil {
				return nil, err
			}
		}
	}
	if p.cur.Kind != TokEOF && p.cur.Kind != TokSemicolon {
		return nil, fmt.Errorf("%w: inline schema elements in CREATE SCHEMA are not supported", ErrUnsupportedSQL)
	}
	return stmt, nil
}

func (p *parser) parseDropSchema() (Stmt, error) {
	p.advance() // consume SCHEMA
	stmt := &DropSchemaStmt{}
	if p.isIdentWord("IF") {
		p.advance()
		if _, err := p.expect(TokExists); err != nil {
			return nil, err
		}
		stmt.IfExists = true
	}
	for {
		name, err := p.parseSchemaIdent()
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

func (p *parser) parseSetSearchPath(local bool) (Stmt, error) {
	p.advance() // consume SEARCH_PATH
	if p.cur.Kind == TokEq || p.isIdentWord("TO") {
		p.advance()
	} else {
		return nil, fmt.Errorf("%w: expected TO or = after SET search_path, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
	}
	stmt := &SetSearchPathStmt{Local: local}
	if p.isIdentWord("DEFAULT") {
		p.advance()
		stmt.ResetToDefault = true
		return stmt, nil
	}
	for {
		switch p.cur.Kind {
		case TokString:
			raw, err := decodeSQLStringToken(p.cur)
			if err != nil {
				return nil, err
			}
			p.advance()
			stmt.Schemas = append(stmt.Schemas, parseSearchPathStringList(raw)...)
		case TokIdent, TokQuotedIdent:
			quoted := p.cur.Kind == TokQuotedIdent
			raw, err := p.expectIdent()
			if err != nil {
				return nil, err
			}
			stmt.Schemas = append(stmt.Schemas, normalizeSchemaIdent(raw, quoted))
		default:
			if !isUnreservedKeyword(p.cur.Kind) {
				return nil, fmt.Errorf("%w: expected schema name in SET search_path, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
			}
			stmt.Schemas = append(stmt.Schemas, strings.ToLower(p.cur.Raw))
			p.advance()
		}
		if p.cur.Kind != TokComma {
			break
		}
		p.advance()
	}
	return stmt, nil
}

func parseSearchPathStringList(raw string) []string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil
	}
	parts := strings.Split(trimmed, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		s := strings.TrimSpace(part)
		if s == "" {
			continue
		}
		if len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' {
			out = append(out, strings.ReplaceAll(s[1:len(s)-1], `""`, `"`))
		} else {
			out = append(out, strings.ToLower(s))
		}
	}
	return out
}

// --- Persistence in _treedb_sql_schemas ---

func openOrCreateSchemasCollection(mgr *collections.CollectionManager) (*collections.Collection, error) {
	col, err := mgr.OpenCollection(reservedSchemasCollection)
	if !errors.Is(err, collections.ErrCollectionNotFound) {
		return col, err
	}
	meta := collections.CollectionMeta{
		Name:    reservedSchemasCollection,
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}
	if _, _, err = mgr.CreateCollectionWithStatus(meta); err != nil {
		return nil, err
	}
	return mgr.OpenCollection(reservedSchemasCollection)
}

func putSchemaDoc(col *collections.Collection, id, payload []byte) error {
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

func listRegisteredSchemas(mgr *collections.CollectionManager) ([]persistedSchemaDef, error) {
	if mgr == nil {
		return nil, nil
	}
	col, err := mgr.OpenCollection(reservedSchemasCollection)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			return nil, nil
		}
		return nil, err
	}
	var out []persistedSchemaDef
	_, err = col.ScanDocumentsFunc(math.MaxInt, func(rec collections.DocumentRecord) (bool, error) {
		if len(rec.Document) == 0 {
			return true, nil
		}
		var def persistedSchemaDef
		if uerr := json.Unmarshal(rec.Document, &def); uerr != nil {
			return false, fmt.Errorf("treedb/sql: corrupt schema metadata: %w", uerr)
		}
		if def.Name != "" {
			out = append(out, def)
		}
		return true, nil
	})
	if err != nil {
		return nil, err
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

func mergeCatalogUserSchemas(mgr *collections.CollectionManager, cols []*collections.Collection, views []string) ([]string, map[string]string, error) {
	regSchemas, err := listRegisteredSchemas(mgr)
	if err != nil {
		return nil, nil, err
	}
	seen := map[string]struct{}{"pg_catalog": {}, "public": {}, "information_schema": {}}
	owners := make(map[string]string, len(regSchemas))
	var out []string
	for _, s := range collectCatalogUserSchemas(cols, views) {
		if _, ok := seen[s]; !ok {
			seen[s] = struct{}{}
			out = append(out, s)
		}
	}
	for _, def := range regSchemas {
		if def.Owner != "" {
			owners[def.Name] = def.Owner
		}
		if _, ok := seen[def.Name]; !ok {
			seen[def.Name] = struct{}{}
			out = append(out, def.Name)
		}
	}
	sort.Strings(out)
	return out, owners, nil
}

func lookupRegisteredSchema(mgr *collections.CollectionManager, name string) (*persistedSchemaDef, bool, error) {
	if mgr == nil || name == "" {
		return nil, false, nil
	}
	col, err := mgr.OpenCollection(reservedSchemasCollection)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			return nil, false, nil
		}
		return nil, false, err
	}
	raw, err := col.Get([]byte("schema:" + name))
	if err != nil || len(raw) == 0 {
		return nil, false, err
	}
	var def persistedSchemaDef
	if err := json.Unmarshal(raw, &def); err != nil {
		return nil, false, fmt.Errorf("treedb/sql: corrupt schema metadata for %q: %w", name, err)
	}
	return &def, true, nil
}

type schemaObjects struct {
	tables, views, matViews, types []string
	funcIDs                        [][]byte
	hasAny                         bool
}

func collectSchemaObjects(ctx context.Context, mgr *collections.CollectionManager, schema string) (schemaObjects, error) {
	var objs schemaObjects
	if mgr == nil || schema == "" {
		return objs, nil
	}
	prefix := schema + "."
	allMVs, err := listMatViews(ctx, mgr)
	if err != nil {
		return objs, err
	}
	mvSet := make(map[string]bool)
	for _, mv := range allMVs {
		if strings.HasPrefix(mv.Name, prefix) {
			objs.matViews = append(objs.matViews, mv.Name)
			mvSet[mv.Name] = true
		}
	}
	metas, err := mgr.ListCollections()
	if err != nil {
		return objs, err
	}
	for _, m := range metas {
		if !isReservedInternalCollection(m.Name) && !strings.HasPrefix(m.Name, "__treedb_sql_alter_") && !mvSet[m.Name] && strings.HasPrefix(m.Name, prefix) {
			objs.tables = append(objs.tables, m.Name)
		}
	}
	views, err := listCatalogViewNames(ctx, mgr)
	if err != nil {
		return objs, err
	}
	for _, v := range views {
		if strings.HasPrefix(v, prefix) {
			objs.views = append(objs.views, v)
		}
	}
	if tcol, err := mgr.OpenCollection(reservedTypesCollection); err == nil {
		docs, serr := scanAllTypesDocs(tcol)
		if serr != nil {
			return objs, serr
		}
		for _, rec := range docs {
			if id := string(rec.ID); strings.HasPrefix(id, "type:"+prefix) {
				objs.types = append(objs.types, id[len("type:"):])
			}
		}
	} else if !errors.Is(err, collections.ErrCollectionNotFound) {
		return objs, err
	}
	if fcol, err := mgr.OpenCollection(reservedFunctionsCollection); err == nil {
		_, serr := fcol.ScanDocumentsFunc(math.MaxInt, func(rec collections.DocumentRecord) (bool, error) {
			var def persistedFunctionDef
			if len(rec.Document) > 0 && json.Unmarshal(rec.Document, &def) == nil && strings.EqualFold(def.Schema, schema) {
				objs.funcIDs = append(objs.funcIDs, append([]byte(nil), rec.ID...))
			}
			return true, nil
		})
		if serr != nil {
			return objs, serr
		}
	} else if !errors.Is(err, collections.ErrCollectionNotFound) {
		return objs, err
	}
	objs.hasAny = len(objs.tables) > 0 || len(objs.views) > 0 || len(objs.matViews) > 0 || len(objs.types) > 0 || len(objs.funcIDs) > 0
	return objs, nil
}

func schemaExistsInCatalog(ctx context.Context, mgr *collections.CollectionManager, name string) (bool, error) {
	if name == "public" || name == "pg_catalog" || name == "information_schema" {
		return true, nil
	}
	if _, ok, err := lookupRegisteredSchema(mgr, name); err != nil || ok {
		return ok, err
	}
	objs, err := collectSchemaObjects(ctx, mgr, name)
	return objs.hasAny, err
}

// ExecCreateSchema executes CREATE SCHEMA [IF NOT EXISTS] name [AUTHORIZATION role].
func ExecCreateSchema(ctx context.Context, mgr *collections.CollectionManager, stmt *CreateSchemaStmt) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if mgr == nil {
		return errors.New("treedb/sql: nil CollectionManager")
	}
	if stmt == nil || stmt.Name == "" {
		return fmt.Errorf("%w: empty schema name", ErrSyntax)
	}
	if strings.HasPrefix(strings.ToLower(stmt.Name), "pg_") {
		return schemaErr(sqlStateReservedName, "unacceptable schema name %q: The prefix \"pg_\" is reserved for system schemas", stmt.Name)
	}
	exists, err := schemaExistsInCatalog(ctx, mgr, stmt.Name)
	if err != nil {
		return err
	}
	if exists {
		if stmt.IfNotExists {
			return nil
		}
		return schemaErr(sqlStateDuplicateSchema, "schema %q already exists", stmt.Name)
	}
	col, err := openOrCreateSchemasCollection(mgr)
	if err != nil {
		return err
	}
	owner := stmt.Authorization
	if owner == "" {
		owner = "treedb"
	}
	payload, err := json.Marshal(persistedSchemaDef{Name: stmt.Name, Owner: owner})
	if err != nil {
		return err
	}
	return putSchemaDoc(col, []byte("schema:"+stmt.Name), payload)
}

// ExecDropSchema executes DROP SCHEMA [IF EXISTS] name [, ...] [CASCADE | RESTRICT].
func ExecDropSchema(ctx context.Context, mgr *collections.CollectionManager, stmt *DropSchemaStmt, onDropTable func(string)) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if mgr == nil {
		return errors.New("treedb/sql: nil CollectionManager")
	}
	if stmt == nil || len(stmt.Names) == 0 {
		return fmt.Errorf("%w: DROP SCHEMA requires at least one schema name", ErrSyntax)
	}
	type dropPlan struct {
		name string
		objs schemaObjects
	}
	seen := make(map[string]bool, len(stmt.Names))
	plans := make([]dropPlan, 0, len(stmt.Names))
	for _, name := range stmt.Names {
		if name == "pg_catalog" || name == "information_schema" || name == "public" {
			return schemaErr(sqlStateInsufficientPrivilege, "cannot drop schema %q because it is required by the database system", name)
		}
		if seen[name] {
			continue
		}
		seen[name] = true
		_, hasReg, err := lookupRegisteredSchema(mgr, name)
		if err != nil {
			return err
		}
		objs, err := collectSchemaObjects(ctx, mgr, name)
		if err != nil {
			return err
		}
		if !hasReg && !objs.hasAny {
			if stmt.IfExists {
				continue
			}
			return schemaErr(sqlStateInvalidSchemaName, "schema %q does not exist", name)
		}
		if objs.hasAny && !stmt.Cascade {
			return schemaErr(sqlStateDependentObjectsExist, "cannot drop schema %s because other objects depend on it", name)
		}
		plans = append(plans, dropPlan{name: name, objs: objs})
	}
	scol, serr := mgr.OpenCollection(reservedSchemasCollection)
	if serr != nil && !errors.Is(serr, collections.ErrCollectionNotFound) {
		return serr
	}
	for _, plan := range plans {
		if stmt.Cascade && plan.objs.hasAny {
			for _, v := range plan.objs.views {
				if err := ExecDropView(ctx, mgr, &DropViewStmt{Name: v, IfExists: true}); err != nil {
					return err
				}
			}
			if len(plan.objs.matViews) > 0 {
				droppedMVs, err := ExecDropMaterializedView(ctx, mgr, &DropMaterializedViewStmt{Names: plan.objs.matViews, IfExists: true, Cascade: true})
				if err != nil {
					return err
				}
				if onDropTable != nil {
					for _, mvName := range droppedMVs {
						onDropTable(mvName)
					}
				}
			}
			if err := dropSchemaTablesCascade(ctx, mgr, plan.objs.tables, onDropTable); err != nil {
				return err
			}
			if len(plan.objs.types) > 0 {
				if err := ExecDropType(ctx, mgr, &DropTypeStmt{Names: plan.objs.types, IfExists: true, Cascade: true}); err != nil {
					return err
				}
			}
			if len(plan.objs.funcIDs) > 0 {
				if fcol, err := mgr.OpenCollection(reservedFunctionsCollection); err == nil {
					for _, id := range plan.objs.funcIDs {
						if err := fcol.Delete(id); err != nil {
							return err
						}
					}
					funcCatalogCache.Delete(fcol)
				} else if !errors.Is(err, collections.ErrCollectionNotFound) {
					return err
				}
			}
		}
		if scol != nil {
			if err := scol.Delete([]byte("schema:" + plan.name)); err != nil {
				return err
			}
		}
	}
	return nil
}

// --- Session search_path State & SHOW search_path ---

func (c *sqlConn) currentSearchPath() []string {
	if !c.searchPathSet {
		return []string{"public"}
	}
	return c.searchPath
}

func (c *sqlConn) formatSearchPath() string {
	if !c.searchPathSet {
		return "public"
	}
	return strings.Join(c.searchPath, ", ")
}

func (c *sqlConn) hasCustomSearchPath() bool {
	return c.searchPathSet && !(len(c.searchPath) == 1 && c.searchPath[0] == "public")
}

func (c *sqlConn) execSetSearchPath(_ context.Context, stmt *SetSearchPathStmt) (driver.Result, error) {
	if stmt.Local {
		if c.activeTx == nil {
			// Outside an active transaction, SET LOCAL is a no-op per PostgreSQL semantics.
			return driver.RowsAffected(0), nil
		}
		if !c.txHasLocalSearchPath {
			c.txSavedSearchPath = append([]string(nil), c.searchPath...)
			c.txSavedSearchPathSet = c.searchPathSet
			c.txHasLocalSearchPath = true
		}
	}
	if stmt.ResetToDefault {
		c.searchPath, c.searchPathSet = nil, false
		return driver.RowsAffected(0), nil
	}
	c.searchPath = append([]string(nil), stmt.Schemas...)
	c.searchPathSet = true
	return driver.RowsAffected(0), nil
}

func (c *sqlConn) restoreLocalSearchPath() {
	if !c.txHasLocalSearchPath {
		return
	}
	c.searchPath = c.txSavedSearchPath
	c.searchPathSet = c.txSavedSearchPathSet
	c.txSavedSearchPath = nil
	c.txSavedSearchPathSet = false
	c.txHasLocalSearchPath = false
}

// dropSchemaTablesCascade drops all tables belonging to a schema in child-before-parent
// foreign-key order (breaking any intra-schema FK cycles by dropping those constraints first).
func dropSchemaTablesCascade(ctx context.Context, mgr *collections.CollectionManager, tables []string, onDropTable func(string)) error {
	if len(tables) == 0 {
		return nil
	}
	remaining := make(map[string]bool, len(tables))
	order := append([]string(nil), tables...)
	sort.Strings(order)
	for _, t := range order {
		remaining[t] = true
	}
	for len(remaining) > 0 {
		progressed := false
		for _, t := range order {
			if !remaining[t] {
				continue
			}
			refs, err := listReferencingFKsInTx(mgr, nil, t)
			if err != nil {
				return err
			}
			blockedByRemaining := false
			for _, ref := range refs {
				if ref.childTable != t && remaining[ref.childTable] {
					blockedByRemaining = true
					break
				}
			}
			if blockedByRemaining {
				continue
			}
			if err := ExecDropTable(ctx, mgr, &DropTableStmt{Name: t, IfExists: true}); err != nil {
				return err
			}
			if onDropTable != nil {
				onDropTable(t)
			}
			delete(remaining, t)
			progressed = true
		}
		if !progressed {
			// Intra-schema FK cycle: drop one referencing FK constraint between remaining
			// tables so the cycle breaks cleanly.
			broke := false
			for _, t := range order {
				if !remaining[t] {
					continue
				}
				refs, err := listReferencingFKsInTx(mgr, nil, t)
				if err != nil {
					return err
				}
				for _, ref := range refs {
					if ref.childTable != t && remaining[ref.childTable] && ref.fk.Name != "" {
						alter := &AlterTableStmt{
							Table: ref.childTable,
							Actions: []AlterTableAction{{
								Kind:           AlterActionDropConstraint,
								ConstraintName: ref.fk.Name,
								IfExists:       true,
							}},
						}
						if err := ExecAlterTable(ctx, mgr, alter); err != nil {
							return err
						}
						broke = true
						break
					}
				}
				if broke {
					break
				}
			}
			if !broke {
				// External FK from outside the schema still blocks a table; let ExecDropTable report it.
				for _, t := range order {
					if remaining[t] {
						return ExecDropTable(ctx, mgr, &DropTableStmt{Name: t, IfExists: true})
					}
				}
			}
		}
	}
	return nil
}

type showSearchPathRows struct {
	val  string
	done bool
}

func (r *showSearchPathRows) Columns() []string { return []string{"search_path"} }
func (r *showSearchPathRows) Close() error      { r.done = true; return nil }
func (r *showSearchPathRows) Next(dest []driver.Value) error {
	if r.done {
		return io.EOF
	}
	r.done = true
	dest[0] = r.val
	return nil
}

func (c *sqlConn) withSearchPathSession(ctx context.Context) context.Context {
	if !c.searchPathSet {
		return ctx
	}
	mgr, sp, formatted := c.connector.mgr, c.currentSearchPath(), c.formatSearchPath()
	prev := SessionParamLookupFromContext(ctx)
	return WithSessionParamLookup(ctx, func(key string) (string, bool) {
		if strings.EqualFold(key, "search_path") {
			return formatted, true
		}
		if strings.HasPrefix(key, typeLookupPrefix) {
			if rawName := key[len(typeLookupPrefix):]; !strings.Contains(rawName, ".") {
				if resolved, found := resolveExistingType(mgr, sp, rawName); found {
					if ut, ok, err := lookupUserType(mgr, resolved); err == nil && ok {
						if b, merr := json.Marshal(ut); merr == nil {
							return string(b), true
						}
					}
				}
				return "", false
			}
		}
		if prev != nil {
			return prev(key)
		}
		return "", false
	})
}

// --- search_path Resolution (Copy-on-Write AST Rewriting) ---

func expandSearchPathEntry(s string) string {
	if s == "$user" {
		return "postgres"
	}
	return s
}

func firstCreatableSchema(ctx context.Context, mgr *collections.CollectionManager, searchPath []string) (string, error) {
	for _, raw := range searchPath {
		s := expandSearchPathEntry(raw)
		if s == "" || s == "pg_catalog" {
			continue
		}
		exists, err := schemaExistsInCatalog(ctx, mgr, s)
		if err != nil {
			return "", err
		}
		if exists {
			if s == "public" {
				return "", nil
			}
			return s, nil
		}
	}
	return "", schemaErr(sqlStateInvalidSchemaName, "no schema has been selected to create in")
}

func qualifyCreateName(ctx context.Context, mgr *collections.CollectionManager, searchPath []string, name string) (string, error) {
	if name == "" || strings.Contains(name, ".") {
		return name, nil
	}
	schema, err := firstCreatableSchema(ctx, mgr, searchPath)
	if err != nil || schema == "" {
		return name, err
	}
	return schema + "." + name, nil
}

func searchPathIncludesPublic(searchPath []string) bool {
	for _, raw := range searchPath {
		if expandSearchPathEntry(raw) == "public" {
			return true
		}
	}
	return false
}

func resolveExistingRelation(ctx context.Context, mgr *collections.CollectionManager, searchPath []string, name string) (string, bool) {
	if name == "" || strings.Contains(name, ".") || normalizeVirtualCatalogName(name) != "" || isReservedInternalCollection(name) {
		return name, true
	}
	for _, raw := range searchPath {
		s := expandSearchPathEntry(raw)
		if s == "" || s == "pg_catalog" {
			continue
		}
		cand := name
		if s != "public" {
			cand = s + "." + name
		}
		if _, err := mgr.OpenCollection(cand); err == nil {
			return cand, true
		}
		if _, isView, err := lookupView(ctx, mgr, cand); err == nil && isView {
			return cand, true
		}
	}
	return name, false
}

func resolveExistingType(mgr *collections.CollectionManager, searchPath []string, rawName string) (string, bool) {
	if rawName == "" || strings.Contains(rawName, ".") {
		return rawName, true
	}
	for _, raw := range searchPath {
		s := expandSearchPathEntry(raw)
		if s == "" || s == "pg_catalog" {
			continue
		}
		cand := rawName
		if s != "public" {
			cand = s + "." + rawName
		}
		if _, ok, err := lookupUserType(mgr, cand); err == nil && ok {
			return cand, true
		}
	}
	return rawName, false
}

func resolveExistingFuncName(snap *funcCatalogSnapshot, searchPath []string, rawName string) (string, bool) {
	if snap == nil || len(snap.byKey) == 0 || rawName == "" || strings.Contains(rawName, ".") {
		return rawName, false
	}
	lower := strings.ToLower(rawName)
	for _, raw := range searchPath {
		s := expandSearchPathEntry(raw)
		if s == "" || s == "pg_catalog" {
			continue
		}
		schema := s
		if s == "public" {
			schema = ""
		}
		if len(snap.byKey[funcLookupKey(schema, lower)]) > 0 {
			if schema == "" {
				return rawName, true
			}
			return schema + "." + rawName, true
		}
	}
	return rawName, false
}

type searchPathResolver struct {
	ctx          context.Context
	mgr          *collections.CollectionManager
	searchPath   []string
	publicInPath bool
	funcSnap     *funcCatalogSnapshot
	err          error
}

func (c *sqlConn) resolveStmtSearchPath(ctx context.Context, stmt Stmt) (Stmt, error) {
	if !c.hasCustomSearchPath() || stmt == nil || c.connector == nil || c.connector.mgr == nil {
		return stmt, nil
	}
	snap, _ := loadFuncCatalog(c.connector.mgr)
	sp := c.currentSearchPath()
	r := &searchPathResolver{
		ctx:          ctx,
		mgr:          c.connector.mgr,
		searchPath:   sp,
		publicInPath: searchPathIncludesPublic(sp),
		funcSnap:     snap,
	}
	out, err := r.resolveStmt(stmt)
	if err != nil {
		return nil, err
	}
	if r.err != nil {
		return nil, r.err
	}
	return out, nil
}

func resolveSelectWithSearchPath(ctx context.Context, mgr *collections.CollectionManager, searchPath []string, sel *SelectStmt) (*SelectStmt, error) {
	if sel == nil || mgr == nil || len(searchPath) == 0 || (len(searchPath) == 1 && searchPath[0] == "public") {
		return sel, nil
	}
	snap, _ := loadFuncCatalog(mgr)
	r := &searchPathResolver{
		ctx:          ctx,
		mgr:          mgr,
		searchPath:   searchPath,
		publicInPath: searchPathIncludesPublic(searchPath),
		funcSnap:     snap,
	}
	out, _ := r.resolveSelect(sel, nil)
	if r.err != nil {
		return nil, r.err
	}
	return out, nil
}

func (r *searchPathResolver) rel(name string) string {
	resolved, found := resolveExistingRelation(r.ctx, r.mgr, r.searchPath, name)
	if !found && !r.publicInPath && name != "" && !strings.Contains(name, ".") {
		if r.err == nil {
			r.err = schemaErr(sqlStateUndefinedTable, "relation %q does not exist", name)
		}
	}
	return resolved
}

func (r *searchPathResolver) relOptional(name string) string {
	resolved, found := resolveExistingRelation(r.ctx, r.mgr, r.searchPath, name)
	if !found && !r.publicInPath && name != "" && !strings.Contains(name, ".") {
		return missingSearchPathSentinel + name
	}
	return resolved
}

func (r *searchPathResolver) resolveType(rawName string) string {
	resolved, found := resolveExistingType(r.mgr, r.searchPath, rawName)
	if found {
		return resolved
	}
	if !r.publicInPath && rawName != "" && !strings.Contains(rawName, ".") {
		if _, isPublicUserType, _ := lookupUserType(r.mgr, rawName); isPublicUserType {
			return missingSearchPathSentinel + rawName
		}
	}
	return rawName
}

func (r *searchPathResolver) resolveStmt(stmt Stmt) (Stmt, error) {
	switch s := stmt.(type) {
	case *SelectStmt:
		if out, ch := r.resolveSelect(s, nil); ch {
			return out, nil
		}
	case *ShowCreateTableStmt:
		if n := r.rel(s.Table); n != s.Table {
			cp := *s
			cp.Table = n
			return &cp, nil
		}
	case *InsertStmt:
		cp, ch := *s, false
		if n := r.rel(s.Table); n != s.Table {
			cp.Table, ch = n, true
		}
		if sub, c := r.resolveSelect(s.Select, nil); c {
			cp.Select, ch = sub, true
		}
		if rows, c, _ := mapSliceCOW(s.Rows, func(row []Expr) ([]Expr, bool, error) {
			out, ok := r.resolveExprSlice(row, nil)
			return out, ok, nil
		}); c {
			cp.Rows, ch = rows, true
		}
		if ret, c := r.resolveSelectItems(s.Returning, nil); c {
			cp.Returning, ch = ret, true
		}
		if ch {
			return &cp, nil
		}
	case *UpdateStmt:
		cp, ch := *s, false
		if n := r.rel(s.Table); n != s.Table {
			cp.Table, ch = n, true
		}
		if s.From != nil {
			if ref, c := r.resolveTableRef(*s.From, nil); c {
				cp.From, ch = &ref, true
			}
		}
		if assigns, c, _ := mapSliceCOW(s.Assignments, func(a Assignment) (Assignment, bool, error) {
			v, ok := r.resolveExpr(a.Value, nil)
			a.Value = v
			return a, ok, nil
		}); c {
			cp.Assignments, ch = assigns, true
		}
		if w, c := r.resolveExpr(s.Where, nil); c {
			cp.Where, ch = w, true
		}
		if ret, c := r.resolveSelectItems(s.Returning, nil); c {
			cp.Returning, ch = ret, true
		}
		if ch {
			return &cp, nil
		}
	case *DeleteStmt:
		cp, ch := *s, false
		if n := r.rel(s.Table); n != s.Table {
			cp.Table, ch = n, true
		}
		if s.Using != nil {
			if ref, c := r.resolveTableRef(*s.Using, nil); c {
				cp.Using, ch = &ref, true
			}
		}
		if w, c := r.resolveExpr(s.Where, nil); c {
			cp.Where, ch = w, true
		}
		if ret, c := r.resolveSelectItems(s.Returning, nil); c {
			cp.Returning, ch = ret, true
		}
		if ch {
			return &cp, nil
		}
	case *CreateTableStmt:
		cp, ch := *s, false
		if !s.Temporary {
			next, err := qualifyCreateName(r.ctx, r.mgr, r.searchPath, s.Name)
			if err != nil {
				return nil, err
			}
			if next != s.Name {
				cp.Name, ch = next, true
			}
		}
		if cols, c, _ := mapSliceCOW(s.Columns, func(col ColumnDef) (ColumnDef, bool, error) {
			colCh := false
			if nt := r.resolveType(col.TypeName); nt != col.TypeName {
				col.TypeName, colCh = nt, true
			}
			if fks, fkCh, _ := mapSliceCOW(col.ForeignKeys, func(fk ForeignKeyConstraintDef) (ForeignKeyConstraintDef, bool, error) {
				if n := r.rel(fk.RefTable); n != fk.RefTable {
					fk.RefTable = n
					return fk, true, nil
				}
				return fk, false, nil
			}); fkCh {
				col.ForeignKeys, colCh = fks, true
			}
			return col, colCh, nil
		}); c {
			cp.Columns, ch = cols, true
		}
		if fks, c, _ := mapSliceCOW(s.ForeignKeys, func(fk ForeignKeyConstraintDef) (ForeignKeyConstraintDef, bool, error) {
			if n := r.rel(fk.RefTable); n != fk.RefTable {
				fk.RefTable = n
				return fk, true, nil
			}
			return fk, false, nil
		}); c {
			cp.ForeignKeys, ch = fks, true
		}
		if likes, c, _ := mapSliceCOW(s.Likes, func(lc CreateTableLikeClause) (CreateTableLikeClause, bool, error) {
			if n := r.rel(lc.SourceTable); n != lc.SourceTable {
				lc.SourceTable = n
				return lc, true, nil
			}
			return lc, false, nil
		}); c {
			cp.Likes, ch = likes, true
		}
		if s.PartitionOf != nil {
			if n := r.rel(s.PartitionOf.Parent); n != s.PartitionOf.Parent {
				pcp := *s.PartitionOf
				pcp.Parent = n
				cp.PartitionOf, ch = &pcp, true
			}
		}
		if sub, c := r.resolveSelect(s.AsSelect, nil); c {
			cp.AsSelect, ch = sub, true
		}
		if ch {
			return &cp, nil
		}
	case *DropTableStmt:
		var n string
		if s.IfExists {
			n = r.relOptional(s.Name)
		} else {
			n = r.rel(s.Name)
		}
		if n != s.Name {
			cp := *s
			cp.Name = n
			return &cp, nil
		}
	case *CreateViewStmt:
		cp := *s
		next, err := qualifyCreateName(r.ctx, r.mgr, r.searchPath, s.Name)
		if err != nil {
			return nil, err
		}
		cp.Name = next
		cp.SearchPath = append([]string(nil), r.searchPath...)
		if sub, c := r.resolveSelect(s.Query, nil); c {
			cp.Query = sub
		}
		return &cp, nil
	case *DropViewStmt:
		var n string
		if s.IfExists {
			n = r.relOptional(s.Name)
		} else {
			n = r.rel(s.Name)
		}
		if n != s.Name {
			cp := *s
			cp.Name = n
			return &cp, nil
		}
	case *CreateMaterializedViewStmt:
		cp := *s
		next, err := qualifyCreateName(r.ctx, r.mgr, r.searchPath, s.Name)
		if err != nil {
			return nil, err
		}
		cp.Name = next
		cp.SearchPath = append([]string(nil), r.searchPath...)
		if sub, c := r.resolveSelect(s.Query, nil); c {
			cp.Query = sub
		}
		return &cp, nil
	case *RefreshMaterializedViewStmt:
		if n := r.rel(s.Name); n != s.Name {
			cp := *s
			cp.Name = n
			return &cp, nil
		}
	case *DropMaterializedViewStmt:
		cp := *s
		ch := false
		names := make([]string, len(s.Names))
		for i, name := range s.Names {
			if s.IfExists {
				names[i] = r.relOptional(name)
			} else {
				names[i] = r.rel(name)
			}
			if names[i] != name {
				ch = true
			}
		}
		if ch {
			cp.Names = names
			return &cp, nil
		}
	case *TruncateTableStmt:
		if n := r.rel(s.Table); n != s.Table {
			cp := *s
			cp.Table = n
			return &cp, nil
		}
	case *AlterTableAddColumnStmt:
		cp, ch := *s, false
		if n := r.rel(s.Table); n != s.Table {
			cp.Table, ch = n, true
		}
		if nt := r.resolveType(s.Column.TypeName); nt != s.Column.TypeName {
			cp.Column.TypeName, ch = nt, true
		}
		if ch {
			return &cp, nil
		}
	case *AlterTableStmt:
		var n string
		if s.IfExists {
			n = r.relOptional(s.Table)
		} else {
			n = r.rel(s.Table)
		}
		if n != s.Table {
			cp := *s
			cp.Table = n
			return &cp, nil
		}
	case *CreateIndexStmt:
		if n := r.rel(s.Table); n != s.Table {
			cp := *s
			cp.Table = n
			return &cp, nil
		}
	case *ReindexStmt:
		if n := r.rel(s.Table); n != s.Table {
			cp := *s
			cp.Table = n
			return &cp, nil
		}
	case *CreateTypeStmt:
		cp, ch := *s, false
		next, err := qualifyCreateName(r.ctx, r.mgr, r.searchPath, s.Name)
		if err != nil {
			return nil, err
		}
		if next != s.Name {
			cp.Name, ch = next, true
		}
		if fields, c, _ := mapSliceCOW(s.Fields, func(f CompositeFieldDef) (CompositeFieldDef, bool, error) {
			if nt := r.resolveType(f.TypeName); nt != f.TypeName {
				f.TypeName = nt
				return f, true, nil
			}
			return f, false, nil
		}); c {
			cp.Fields, ch = fields, true
		}
		if ch {
			return &cp, nil
		}
	case *DropTypeStmt:
		if names, ch, _ := mapSliceCOW(s.Names, func(n string) (string, bool, error) {
			next := r.resolveType(n)
			return next, next != n, nil
		}); ch {
			cp := *s
			cp.Names = names
			return &cp, nil
		}
	case *CreateDomainStmt:
		cp, ch := *s, false
		next, err := qualifyCreateName(r.ctx, r.mgr, r.searchPath, s.Name)
		if err != nil {
			return nil, err
		}
		if next != s.Name {
			cp.Name, ch = next, true
		}
		if nt := r.resolveType(s.BaseType); nt != s.BaseType {
			cp.BaseType, ch = nt, true
		}
		if ch {
			return &cp, nil
		}
	case *DropDomainStmt:
		if names, ch, _ := mapSliceCOW(s.Names, func(n string) (string, bool, error) {
			next := r.resolveType(n)
			return next, next != n, nil
		}); ch {
			cp := *s
			cp.Names = names
			return &cp, nil
		}
	case *AlterTypeAddValueStmt:
		if next := r.resolveType(s.Name); next != s.Name {
			cp := *s
			cp.Name = next
			return &cp, nil
		}
	case *CreateFunctionStmt:
		if s.Schema == "" {
			schema, err := firstCreatableSchema(r.ctx, r.mgr, r.searchPath)
			if err != nil {
				return nil, err
			}
			if schema != "" {
				cp := *s
				cp.Schema = schema
				return &cp, nil
			}
		}
	case *DropFunctionStmt:
		if targets, ch, _ := mapSliceCOW(s.Targets, func(t DropFunctionTarget) (DropFunctionTarget, bool, error) {
			if t.Schema != "" {
				return t, false, nil
			}
			if res, found := resolveExistingFuncName(r.funcSnap, r.searchPath, t.Name); found {
				if dot := strings.IndexByte(res, '.'); dot > 0 {
					t.Schema = res[:dot]
					return t, true, nil
				}
				return t, false, nil
			}
			if !r.publicInPath {
				t.Schema = missingSearchPathSentinel
				return t, true, nil
			}
			return t, false, nil
		}); ch {
			cp := *s
			cp.Targets = targets
			return &cp, nil
		}
	}
	return stmt, nil
}

func (r *searchPathResolver) resolveSelect(sel *SelectStmt, outerCTEs map[string]bool) (*SelectStmt, bool) {
	if sel == nil {
		return nil, false
	}
	cp, ch := *sel, false
	ctes := outerCTEs
	if len(sel.With) > 0 {
		ctes = make(map[string]bool, len(outerCTEs)+len(sel.With))
		for k, v := range outerCTEs {
			ctes[k] = v
		}
		if outWith, c, _ := mapSliceCOW(sel.With, func(cte *CTEDef) (*CTEDef, bool, error) {
			if cte == nil {
				return nil, false, nil
			}
			q, ok := r.resolveSelect(cte.Query, ctes)
			ctes[strings.ToLower(cte.Name)] = true
			if !ok {
				return cte, false, nil
			}
			dup := *cte
			dup.Query = q
			return &dup, true, nil
		}); c {
			cp.With, ch = outWith, true
		}
	}
	if ref, c := r.resolveTableRef(sel.From, ctes); c {
		cp.From, cp.pkFast, ch = ref, nil, true
	}
	if j, c := r.resolveJoin(sel.Join, ctes); c {
		cp.Join, ch = j, true
	}
	if ej, c, _ := mapSliceCOW(sel.ExtraJoins, func(j *JoinClause) (*JoinClause, bool, error) {
		out, ok := r.resolveJoin(j, ctes)
		return out, ok, nil
	}); c {
		cp.ExtraJoins, ch = ej, true
	}
	if items, c := r.resolveSelectItems(sel.Select, ctes); c {
		cp.Select, ch = items, true
	}
	if vals, c, _ := mapSliceCOW(sel.Values, func(row []Expr) ([]Expr, bool, error) {
		out, ok := r.resolveExprSlice(row, ctes)
		return out, ok, nil
	}); c {
		cp.Values, ch = vals, true
	}
	if w, c := r.resolveExpr(sel.Where, ctes); c {
		cp.Where, ch = w, true
	}
	if gb, c := r.resolveExprSlice(sel.GroupBy, ctes); c {
		cp.GroupBy, ch = gb, true
	}
	if h, c := r.resolveExpr(sel.Having, ctes); c {
		cp.Having, ch = h, true
	}
	if ob, c, _ := mapSliceCOW(sel.OrderBy, func(item OrderByItem) (OrderByItem, bool, error) {
		e, ok := r.resolveExpr(item.Expr, ctes)
		item.Expr = e
		return item, ok, nil
	}); c {
		cp.OrderBy, ch = ob, true
	}
	if !ch {
		return sel, false
	}
	return &cp, true
}

func (r *searchPathResolver) resolveTableRef(ref TableRef, ctes map[string]bool) (TableRef, bool) {
	ch := false
	if ref.Name != "" && !ctes[strings.ToLower(ref.Name)] {
		if n := r.rel(ref.Name); n != ref.Name {
			ref.Name, ch = n, true
		}
	}
	if sub, c := r.resolveSelect(ref.Subquery, ctes); c {
		ref.Subquery, ch = sub, true
	}
	return ref, ch
}

func (r *searchPathResolver) resolveJoin(j *JoinClause, ctes map[string]bool) (*JoinClause, bool) {
	if j == nil {
		return nil, false
	}
	cp, ch := *j, false
	if j.Table != "" && !ctes[strings.ToLower(j.Table)] {
		if n := r.rel(j.Table); n != j.Table {
			cp.Table, ch = n, true
		}
	}
	if sub, c := r.resolveSelect(j.Subquery, ctes); c {
		cp.Subquery, ch = sub, true
	}
	if on, c := r.resolveExpr(j.OnExpr, ctes); c {
		cp.OnExpr, ch = on, true
	}
	if !ch {
		return j, false
	}
	return &cp, true
}

func (r *searchPathResolver) resolveSelectItems(items []SelectItem, ctes map[string]bool) ([]SelectItem, bool) {
	out, ch, _ := mapSliceCOW(items, func(item SelectItem) (SelectItem, bool, error) {
		if item.Star || item.Expr == nil {
			return item, false, nil
		}
		e, ok := r.resolveExpr(item.Expr, ctes)
		item.Expr = e
		return item, ok, nil
	})
	return out, ch
}

func (r *searchPathResolver) resolveExprSlice(exprs []Expr, ctes map[string]bool) ([]Expr, bool) {
	out, ch, _ := mapSliceCOW(exprs, func(e Expr) (Expr, bool, error) {
		next, ok := r.resolveExpr(e, ctes)
		return next, ok, nil
	})
	return out, ch
}

func (r *searchPathResolver) resolveExpr(expr Expr, ctes map[string]bool) (Expr, bool) {
	if expr == nil {
		return nil, false
	}
	switch e := expr.(type) {
	case *FuncExpr:
		args, ch := r.resolveExprSlice(e.Args, ctes)
		nextName, found := resolveExistingFuncName(r.funcSnap, r.searchPath, e.Name)
		if !found && !r.publicInPath && !strings.Contains(e.Name, ".") && r.funcSnap != nil && len(r.funcSnap.byKey[funcLookupKey("", strings.ToLower(e.Name))]) > 0 {
			if r.err == nil {
				r.err = schemaErr(sqlStateUndefinedFunction, "function %s does not exist", e.Name)
			}
		}
		if !ch && nextName == e.Name {
			return expr, false
		}
		cp := *e
		cp.Args, cp.Name = args, nextName
		return &cp, true
	case *CastExpr:
		child, ch := r.resolveExpr(e.Expr, ctes)
		nextType := r.resolveType(e.TargetType)
		if !ch && nextType == e.TargetType {
			return expr, false
		}
		cp := *e
		cp.Expr, cp.TargetType = child, nextType
		return &cp, true
	case *BinaryExpr:
		l, lc := r.resolveExpr(e.Left, ctes)
		rv, rc := r.resolveExpr(e.Right, ctes)
		if !lc && !rc {
			return expr, false
		}
		cp := *e
		cp.Left, cp.Right = l, rv
		return &cp, true
	case *UnaryExpr:
		if c, ch := r.resolveExpr(e.Child, ctes); ch {
			cp := *e
			cp.Child = c
			return &cp, true
		}
	case *SubqueryExpr:
		if sub, ch := r.resolveSelect(e.Query, ctes); ch {
			cp := *e
			cp.Query = sub
			return &cp, true
		}
	case *InSubqueryExpr:
		c, cc := r.resolveExpr(e.Child, ctes)
		sub, sc := r.resolveSelect(e.Query, ctes)
		if cc || sc {
			cp := *e
			cp.Child, cp.Query = c, sub
			return &cp, true
		}
	case *ExistsExpr:
		if sub, ch := r.resolveSelect(e.Query, ctes); ch {
			cp := *e
			cp.Query = sub
			return &cp, true
		}
	case *InExpr:
		c, cc := r.resolveExpr(e.Child, ctes)
		lst, lc := r.resolveExprSlice(e.List, ctes)
		if cc || lc {
			cp := *e
			cp.Child, cp.List = c, lst
			return &cp, true
		}
	case *BetweenExpr:
		c, cc := r.resolveExpr(e.Child, ctes)
		lo, loc := r.resolveExpr(e.Low, ctes)
		hi, hic := r.resolveExpr(e.High, ctes)
		if cc || loc || hic {
			cp := *e
			cp.Child, cp.Low, cp.High = c, lo, hi
			return &cp, true
		}
	case *CaseExpr:
		op, oc := r.resolveExpr(e.Operand, ctes)
		whens, wc, _ := mapSliceCOW(e.Whens, func(w CaseWhen) (CaseWhen, bool, error) {
			cc, c1 := r.resolveExpr(w.Cond, ctes)
			rr, c2 := r.resolveExpr(w.Result, ctes)
			return CaseWhen{Cond: cc, Result: rr}, c1 || c2, nil
		})
		el, ec := r.resolveExpr(e.Else, ctes)
		if oc || wc || ec {
			cp := *e
			cp.Operand, cp.Whens, cp.Else = op, whens, el
			return &cp, true
		}
	case *ArrayExpr:
		if els, ch := r.resolveExprSlice(e.Elements, ctes); ch {
			cp := *e
			cp.Elements = els
			return &cp, true
		}
	case *SubscriptExpr:
		t, tc := r.resolveExpr(e.Target, ctes)
		idx, ic := r.resolveExpr(e.Index, ctes)
		if tc || ic {
			cp := *e
			cp.Target, cp.Index = t, idx
			return &cp, true
		}
	}
	return expr, false
}
