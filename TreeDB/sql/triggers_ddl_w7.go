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
	"sync"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/query"
)

const reservedTriggersCollection = "_treedb_sql_triggers"

const (
	sqlStateWrongObjectType     = "42809"
	sqlStateTriggerRecursion    = "54001"
	sqlStateFeatureNotSupported = "0A000"

	triggerTimingBefore = "BEFORE"
	triggerTimingAfter  = "AFTER"

	triggerEventInsert = "INSERT"
	triggerEventUpdate = "UPDATE"
	triggerEventDelete = "DELETE"

	maxTriggerRecursionDepth = 32
)

// CreateTriggerStmt represents CREATE [OR REPLACE] TRIGGER name
// {BEFORE | AFTER} {INSERT | UPDATE [OF col, ...] | DELETE} [OR ...]
// ON table [FOR [EACH] {ROW | STATEMENT}] EXECUTE {FUNCTION | PROCEDURE} fn([args]).
type CreateTriggerStmt struct {
	Name       string
	OrReplace  bool
	Timing     string
	Events     []string
	UpdateCols []string
	Table      string
	ForEachRow bool
	FuncSchema string
	FuncName   string
	FuncArgs   []string
}

func (*CreateTriggerStmt) stmtNode() {}

// DropTriggerStmt represents DROP TRIGGER [IF EXISTS] name ON table [CASCADE | RESTRICT].
type DropTriggerStmt struct {
	Name     string
	Table    string
	IfExists bool
	Cascade  bool
}

func (*DropTriggerStmt) stmtNode() {}

type persistedTriggerDef struct {
	Name       string   `json:"name"`
	Timing     string   `json:"timing"`
	Events     []string `json:"events"`
	UpdateCols []string `json:"update_cols,omitempty"`
	Table      string   `json:"table"`
	ForEachRow bool     `json:"for_each_row,omitempty"`
	FuncSchema string   `json:"func_schema,omitempty"`
	FuncName   string   `json:"func_name"`
	FuncArgs   []string `json:"func_args,omitempty"`
}

type triggerCatalogSnapshot struct {
	byTable map[string][]*persistedTriggerDef
}

var triggerCatalogCache sync.Map // map[*collections.Collection]*triggerCatalogSnapshot

type triggerDepthKey struct{}

func triggerErr(code, format string, a ...any) error {
	return &SQLStateError{Code: code, Message: fmt.Sprintf(format, a...)}
}

func triggerDocID(table, name string) []byte {
	return []byte(strings.ToLower(table) + "." + strings.ToLower(name))
}

func (p *parser) parseCreateTrigger(orReplace bool) (Stmt, error) {
	p.advance() // consume TRIGGER
	name, err := p.parseFuncIdent()
	if err != nil {
		return nil, err
	}

	var timing string
	switch {
	case p.isIdentWord("BEFORE"):
		timing = triggerTimingBefore
		p.advance()
	case p.isIdentWord("AFTER"):
		timing = triggerTimingAfter
		p.advance()
	case p.isIdentWord("INSTEAD"):
		p.advance()
		if p.isIdentWord("OF") {
			p.advance()
		}
		return nil, fmt.Errorf("%w: CREATE TRIGGER ... INSTEAD OF is not supported", ErrUnsupportedSQL)
	default:
		return nil, fmt.Errorf("%w: expected BEFORE or AFTER in CREATE TRIGGER at offset %d", ErrSyntax, p.cur.Pos)
	}

	var events, updateCols []string
	seenEvents := make(map[string]bool, 3)
	for {
		switch p.cur.Kind {
		case TokInsert:
			p.advance()
			if !seenEvents[triggerEventInsert] {
				seenEvents[triggerEventInsert] = true
				events = append(events, triggerEventInsert)
			}
		case TokUpdate:
			p.advance()
			if !seenEvents[triggerEventUpdate] {
				seenEvents[triggerEventUpdate] = true
				events = append(events, triggerEventUpdate)
			}
			if p.isIdentWord("OF") {
				p.advance()
				for {
					col, cerr := p.expectIdent()
					if cerr != nil {
						return nil, cerr
					}
					updateCols = append(updateCols, strings.ToLower(col))
					if p.cur.Kind != TokComma {
						break
					}
					p.advance()
				}
			}
		case TokDelete:
			p.advance()
			if !seenEvents[triggerEventDelete] {
				seenEvents[triggerEventDelete] = true
				events = append(events, triggerEventDelete)
			}
		case TokTruncate:
			return nil, fmt.Errorf("%w: CREATE TRIGGER ... ON TRUNCATE is not supported", ErrUnsupportedSQL)
		default:
			return nil, fmt.Errorf("%w: expected INSERT, UPDATE, or DELETE in CREATE TRIGGER at offset %d", ErrSyntax, p.cur.Pos)
		}
		if p.cur.Kind != TokOr {
			break
		}
		p.advance()
	}

	if _, err := p.expect(TokOn); err != nil {
		return nil, err
	}
	table, err := p.parseTableName()
	if err != nil {
		return nil, err
	}

	stmt := &CreateTriggerStmt{
		Name: name, OrReplace: orReplace, Timing: timing,
		Events: events, UpdateCols: updateCols, Table: table,
	}

	var hasFor bool
	for p.cur.Kind != TokEOF && p.cur.Kind != TokSemicolon {
		switch {
		case p.cur.Kind == TokFrom:
			return nil, fmt.Errorf("%w: CREATE TRIGGER ... FROM is not supported", ErrUnsupportedSQL)
		case p.cur.Kind == TokNot || p.isIdentWord("DEFERRABLE") || p.isIdentWord("INITIALLY"):
			return nil, fmt.Errorf("%w: deferrable triggers are not supported", ErrUnsupportedSQL)
		case p.isIdentWord("REFERENCING"):
			return nil, fmt.Errorf("%w: CREATE TRIGGER ... REFERENCING OLD/NEW TABLE is not supported", ErrUnsupportedSQL)
		case p.cur.Kind == TokWhen:
			return nil, fmt.Errorf("%w: CREATE TRIGGER ... WHEN (...) is not supported", ErrUnsupportedSQL)
		case p.isIdentWord("FOR"):
			if hasFor {
				return nil, fmt.Errorf("%w: duplicate FOR EACH clause in CREATE TRIGGER", ErrSyntax)
			}
			p.advance()
			if p.isIdentWord("EACH") {
				p.advance()
			}
			switch {
			case p.isIdentWord("ROW"):
				stmt.ForEachRow = true
				p.advance()
			case p.isIdentWord("STATEMENT"):
				stmt.ForEachRow = false
				p.advance()
			default:
				return nil, fmt.Errorf("%w: expected ROW or STATEMENT after FOR [EACH] in CREATE TRIGGER at offset %d", ErrSyntax, p.cur.Pos)
			}
			hasFor = true
		case p.isIdentWord("EXECUTE"):
			p.advance()
			if !p.isIdentWord("FUNCTION") && !p.isIdentWord("PROCEDURE") {
				return nil, fmt.Errorf("%w: expected FUNCTION or PROCEDURE after EXECUTE in CREATE TRIGGER at offset %d", ErrSyntax, p.cur.Pos)
			}
			p.advance()
			fSchema, fName, ferr := p.parseFunctionName()
			if ferr != nil {
				return nil, ferr
			}
			fArgs, aerr := p.parseTriggerFuncCallArgs()
			if aerr != nil {
				return nil, aerr
			}
			stmt.FuncSchema, stmt.FuncName, stmt.FuncArgs = fSchema, fName, fArgs
			return stmt, nil
		default:
			return nil, fmt.Errorf("%w: unsupported CREATE TRIGGER clause %q at offset %d", ErrUnsupportedSQL, p.cur.Raw, p.cur.Pos)
		}
	}
	return nil, fmt.Errorf("%w: CREATE TRIGGER requires EXECUTE FUNCTION/PROCEDURE clause", ErrSyntax)
}

func (p *parser) parseTriggerFuncCallArgs() ([]string, error) {
	if _, err := p.expect(TokLParen); err != nil {
		return nil, err
	}
	var args []string
	if p.cur.Kind != TokRParen {
		for {
			switch p.cur.Kind {
			case TokString:
				s, err := decodeSQLStringToken(p.cur)
				if err != nil {
					return nil, err
				}
				args = append(args, s)
				p.advance()
			case TokInt, TokFloat, TokTrue, TokFalse, TokNull, TokIdent, TokQuotedIdent:
				args = append(args, p.cur.Raw)
				p.advance()
			default:
				return nil, fmt.Errorf("%w: expected literal trigger argument at offset %d", ErrSyntax, p.cur.Pos)
			}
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

func (p *parser) parseDropTrigger() (Stmt, error) {
	p.advance() // consume TRIGGER
	stmt := &DropTriggerStmt{}
	if p.isIdentWord("IF") {
		p.advance()
		if _, err := p.expect(TokExists); err != nil {
			return nil, err
		}
		stmt.IfExists = true
	}
	var err error
	if stmt.Name, err = p.parseFuncIdent(); err != nil {
		return nil, err
	}
	if _, err := p.expect(TokOn); err != nil {
		return nil, err
	}
	if stmt.Table, err = p.parseTableName(); err != nil {
		return nil, err
	}
	if p.isIdentWord("CASCADE") {
		stmt.Cascade = true
		p.advance()
	} else if p.isIdentWord("RESTRICT") {
		p.advance()
	}
	return stmt, nil
}

func parseTriggerFunctionBody(body string) ([]Stmt, error) {
	trimmed := strings.TrimSpace(body)
	if trimmed == "" {
		return nil, fmt.Errorf("%w: empty SQL trigger function body", ErrSyntax)
	}
	parts, err := splitSQLStatements(trimmed)
	if err != nil {
		return nil, err
	}
	if len(parts) == 0 {
		parts = []string{trimmed}
	}
	var stmts []Stmt
	for _, part := range parts {
		s := strings.TrimSpace(part)
		if s == "" {
			continue
		}
		parsed, perr := Parse(s)
		if perr != nil {
			return nil, perr
		}
		switch parsed.(type) {
		case *InsertStmt, *UpdateStmt, *DeleteStmt, *SelectStmt:
			if stmtNumParams(parsed) > 0 {
				return nil, fmt.Errorf("%w: parameterized statements in SQL trigger function body are not supported", ErrUnsupportedSQL)
			}
			stmts = append(stmts, parsed)
		default:
			return nil, fmt.Errorf("%w: unsupported statement %T in SQL trigger function body", ErrUnsupportedSQL, parsed)
		}
	}
	if len(stmts) == 0 {
		return nil, fmt.Errorf("%w: empty SQL trigger function body", ErrSyntax)
	}
	return stmts, nil
}

func openOrCreateTriggersCollection(mgr *collections.CollectionManager) (*collections.Collection, error) {
	col, err := mgr.OpenCollection(reservedTriggersCollection)
	if err == nil {
		return col, nil
	}
	if !errors.Is(err, collections.ErrCollectionNotFound) {
		return nil, err
	}
	meta := collections.CollectionMeta{
		Name:    reservedTriggersCollection,
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}
	if _, _, err := mgr.CreateCollectionWithStatus(meta); err != nil {
		return nil, err
	}
	return mgr.OpenCollection(reservedTriggersCollection)
}

func loadTriggerCatalog(mgr *collections.CollectionManager) (*triggerCatalogSnapshot, error) {
	if mgr == nil {
		return nil, nil
	}
	col, err := mgr.OpenCollection(reservedTriggersCollection)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			return nil, nil
		}
		return nil, err
	}
	if cached, ok := triggerCatalogCache.Load(col); ok {
		return cached.(*triggerCatalogSnapshot), nil
	}
	snap := &triggerCatalogSnapshot{byTable: make(map[string][]*persistedTriggerDef)}
	_, err = col.ScanDocumentsFunc(math.MaxInt, func(rec collections.DocumentRecord) (bool, error) {
		if len(rec.Document) == 0 {
			return true, nil
		}
		var def persistedTriggerDef
		if uerr := json.Unmarshal(rec.Document, &def); uerr != nil {
			return false, fmt.Errorf("treedb/sql: corrupt trigger metadata: %w", uerr)
		}
		key := strings.ToLower(def.Table)
		snap.byTable[key] = append(snap.byTable[key], &def)
		return true, nil
	})
	if err != nil {
		return nil, err
	}
	for _, list := range snap.byTable {
		sort.Slice(list, func(i, j int) bool {
			return strings.ToLower(list[i].Name) < strings.ToLower(list[j].Name)
		})
	}
	triggerCatalogCache.Store(col, snap)
	return snap, nil
}

func tableHasTriggers(mgr *collections.CollectionManager, table string) bool {
	if mgr == nil || table == "" || isReservedInternalCollection(table) {
		return false
	}
	snap, err := loadTriggerCatalog(mgr)
	return err == nil && snap != nil && len(snap.byTable[strings.ToLower(table)]) > 0
}

func lookupTriggerFunction(mgr *collections.CollectionManager, schema, name string) (*cachedFuncEntry, error) {
	snap, err := loadFuncCatalog(mgr)
	if err != nil {
		return nil, err
	}
	if snap != nil {
		for _, entry := range snap.byKey[funcLookupKey(schema, name)] {
			if len(entry.argTypes) == 0 {
				if entry.def.ReturnType != "TRIGGER" {
					return nil, triggerErr(sqlStateWrongObjectType, "function %s must return type trigger", formatFuncDisplayName(schema, name, nil, false))
				}
				return entry, nil
			}
		}
	}
	return nil, triggerErr(sqlStateUndefinedFunction, "function %s() does not exist", formatFuncDisplayName(schema, name, nil, false))
}

// ExecCreateTrigger persists a CREATE [OR REPLACE] TRIGGER definition.
func ExecCreateTrigger(ctx context.Context, mgr *collections.CollectionManager, stmt *CreateTriggerStmt) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if mgr == nil {
		return errors.New("treedb/sql: nil CollectionManager")
	}
	if stmt == nil {
		return fmt.Errorf("%w: nil CREATE TRIGGER statement", ErrSyntax)
	}
	if isReservedInternalCollection(stmt.Table) {
		return fmt.Errorf("treedb/sql: cannot create trigger on reserved collection %q", stmt.Table)
	}
	if _, err := mgr.OpenCollection(stmt.Table); err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			return triggerErr(sqlStateUndefinedTable, "relation %q does not exist", stmt.Table)
		}
		return err
	}
	if _, err := lookupTriggerFunction(mgr, stmt.FuncSchema, stmt.FuncName); err != nil {
		return err
	}

	unlock, err := acquireTableWriteLock(ctx, mgr, reservedTriggersCollection)
	if err != nil {
		return err
	}
	defer unlock()

	col, err := openOrCreateTriggersCollection(mgr)
	if err != nil {
		return err
	}
	id := triggerDocID(stmt.Table, stmt.Name)
	existing, err := col.Get(id)
	if err != nil {
		return err
	}
	if len(existing) > 0 && !stmt.OrReplace {
		return triggerErr(sqlStateDuplicateObject, "trigger %q for relation %q already exists", stmt.Name, stmt.Table)
	}
	payload, err := json.Marshal(persistedTriggerDef{
		Name: stmt.Name, Timing: stmt.Timing, Events: stmt.Events, UpdateCols: stmt.UpdateCols,
		Table: stmt.Table, ForEachRow: stmt.ForEachRow,
		FuncSchema: stmt.FuncSchema, FuncName: stmt.FuncName, FuncArgs: stmt.FuncArgs,
	})
	if err != nil {
		return err
	}
	if len(existing) > 0 {
		if matched, err := col.Replace(id, payload); err != nil {
			return err
		} else if matched {
			triggerCatalogCache.Delete(col)
			return nil
		}
	}
	if _, err := col.InsertBatch([][]byte{id}, [][]byte{payload}); err != nil {
		return err
	}
	triggerCatalogCache.Delete(col)
	return nil
}

// ExecDropTrigger removes a registered trigger from persistence.
func ExecDropTrigger(ctx context.Context, mgr *collections.CollectionManager, stmt *DropTriggerStmt) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if mgr == nil {
		return errors.New("treedb/sql: nil CollectionManager")
	}
	if stmt == nil {
		return fmt.Errorf("%w: nil DROP TRIGGER statement", ErrSyntax)
	}
	if _, err := mgr.OpenCollection(stmt.Table); err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			if stmt.IfExists {
				return nil
			}
			return triggerErr(sqlStateUndefinedTable, "relation %q does not exist", stmt.Table)
		}
		return err
	}

	unlock, err := acquireTableWriteLock(ctx, mgr, reservedTriggersCollection)
	if err != nil {
		return err
	}
	defer unlock()

	col, err := mgr.OpenCollection(reservedTriggersCollection)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			if stmt.IfExists {
				return nil
			}
			return triggerErr(sqlStateUndefinedObject, "trigger %q for table %q does not exist", stmt.Name, stmt.Table)
		}
		return err
	}
	id := triggerDocID(stmt.Table, stmt.Name)
	existing, err := col.Get(id)
	if err != nil {
		return err
	}
	if len(existing) == 0 {
		if stmt.IfExists {
			return nil
		}
		return triggerErr(sqlStateUndefinedObject, "trigger %q for table %q does not exist", stmt.Name, stmt.Table)
	}
	if _, err := col.DeleteBatch([][]byte{id}); err != nil {
		return err
	}
	triggerCatalogCache.Delete(col)
	return nil
}

func dropTriggersForTable(ctx context.Context, mgr *collections.CollectionManager, table string) error {
	if mgr == nil || table == "" || isReservedInternalCollection(table) {
		return nil
	}
	col, err := mgr.OpenCollection(reservedTriggersCollection)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			return nil
		}
		return err
	}
	unlock, err := acquireTableWriteLock(ctx, mgr, reservedTriggersCollection)
	if err != nil {
		return err
	}
	defer unlock()

	wantTable := strings.ToLower(table)
	var ids [][]byte
	_, err = col.ScanDocumentsFunc(math.MaxInt, func(rec collections.DocumentRecord) (bool, error) {
		var def persistedTriggerDef
		if len(rec.Document) > 0 && json.Unmarshal(rec.Document, &def) == nil && strings.ToLower(def.Table) == wantTable {
			ids = append(ids, append([]byte(nil), rec.ID...))
		}
		return true, nil
	})
	if err != nil {
		return err
	}
	if len(ids) > 0 {
		if _, err := col.DeleteBatch(ids); err != nil {
			return err
		}
		triggerCatalogCache.Delete(col)
	}
	return nil
}

func updateAssignmentColumns(assignments []Assignment) []string {
	if len(assignments) == 0 {
		return nil
	}
	cols := make([]string, len(assignments))
	for i, a := range assignments {
		cols[i] = strings.ToLower(a.Column)
	}
	return cols
}

func triggerMatchesEvent(def *persistedTriggerDef, timing, event string, updateCols []string) bool {
	if def.Timing != timing {
		return false
	}
	matched := false
	for _, ev := range def.Events {
		if ev == event {
			matched = true
			break
		}
	}
	if !matched {
		return false
	}
	if event == triggerEventUpdate && len(def.UpdateCols) > 0 {
		for _, want := range def.UpdateCols {
			for _, got := range updateCols {
				if want == got {
					return true
				}
			}
		}
		return false
	}
	return true
}

func matchingTriggers(mgr *collections.CollectionManager, table, timing, event string, updateCols []string) ([]*persistedTriggerDef, error) {
	if mgr == nil || table == "" || isReservedInternalCollection(table) {
		return nil, nil
	}
	snap, err := loadTriggerCatalog(mgr)
	if err != nil || snap == nil {
		return nil, err
	}
	var out []*persistedTriggerDef
	for _, def := range snap.byTable[strings.ToLower(table)] {
		if triggerMatchesEvent(def, timing, event, updateCols) {
			out = append(out, def)
		}
	}
	return out, nil
}

func runMatchingTriggers(
	ctx context.Context,
	mgr *collections.CollectionManager,
	table, timing, event string,
	updateCols []string,
	rowCount int64,
	execStmt func(context.Context, Stmt) error,
) error {
	trigs, err := matchingTriggers(mgr, table, timing, event, updateCols)
	if err != nil || len(trigs) == 0 {
		return err
	}
	depth, _ := ctx.Value(triggerDepthKey{}).(int)
	for _, trig := range trigs {
		runs := int64(1)
		if trig.ForEachRow {
			runs = rowCount
		}
		if runs <= 0 {
			continue
		}
		fn, err := lookupTriggerFunction(mgr, trig.FuncSchema, trig.FuncName)
		if err != nil {
			return err
		}
		if depth >= maxTriggerRecursionDepth {
			return triggerErr(sqlStateTriggerRecursion, "trigger recursion depth limit (%d) exceeded for trigger %q on table %q", maxTriggerRecursionDepth, trig.Name, trig.Table)
		}
		childCtx := context.WithValue(ctx, triggerDepthKey{}, depth+1)
		for i := int64(0); i < runs; i++ {
			for _, st := range fn.triggerStmts {
				expanded, err := expandUserFunctionsInStmt(childCtx, mgr, st)
				if err != nil {
					return err
				}
				if err := execStmt(childCtx, expanded); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func (c *sqlConn) withTriggerStmtSavepoint(table string, fn func() error) error {
	if c != nil && c.activeTx != nil && tableHasTriggers(c.connector.mgr, table) {
		return c.withStmtSavepoint(fn)
	}
	return fn()
}

func (c *sqlConn) materializeInsertSelectForTriggersInTx(ctx context.Context, s *InsertStmt, params []ParamValue) (*InsertStmt, int, error) {
	if s.Select == nil {
		return s, -1, nil
	}
	colCount, selRows, err := c.materializeSelectForInsertInTx(ctx, s.Select, params)
	if err != nil {
		return nil, -1, err
	}
	copied := *s
	copied.Select = nil
	copied.Rows = valuesToLiteralExprRows(selRows)
	return &copied, colCount, nil
}

func (c *sqlConn) fireInsertBeforeTriggersInTx(ctx context.Context, s *InsertStmt, candidateRows int64) error {
	if err := c.fireTriggersInTx(ctx, s.Table, triggerTimingBefore, triggerEventInsert, nil, candidateRows); err != nil {
		return err
	}
	if s.OnConflict != nil && s.OnConflict.Action == OnConflictDoUpdate {
		// Fire statement-level BEFORE UPDATE triggers before execution;
		// row-level BEFORE UPDATE triggers fire per updated row in on_conflict.go.
		if err := c.fireTriggersInTx(ctx, s.Table, triggerTimingBefore, triggerEventUpdate, updateAssignmentColumns(s.OnConflict.Assignments), 0); err != nil {
			return err
		}
	}
	return nil
}

func (c *sqlConn) fireInsertAfterTriggersInTx(ctx context.Context, s *InsertStmt, totalAffected, insertedCount, updatedCount int64) error {
	if s.OnConflict != nil {
		if err := c.fireTriggersInTx(ctx, s.Table, triggerTimingAfter, triggerEventInsert, nil, insertedCount); err != nil {
			return err
		}
		if s.OnConflict.Action == OnConflictDoUpdate {
			if err := c.fireTriggersInTx(ctx, s.Table, triggerTimingAfter, triggerEventUpdate, updateAssignmentColumns(s.OnConflict.Assignments), updatedCount); err != nil {
				return err
			}
		}
		return nil
	}
	return c.fireTriggersInTx(ctx, s.Table, triggerTimingAfter, triggerEventInsert, nil, totalAffected)
}

func (c *sqlConn) fireRowOnlyTriggersInTx(ctx context.Context, table, timing, event string, updateCols []string, rowCount int64) error {
	if rowCount <= 0 {
		return nil
	}
	trigs, err := matchingTriggers(c.connector.mgr, table, timing, event, updateCols)
	if err != nil || len(trigs) == 0 {
		return err
	}
	depth, _ := ctx.Value(triggerDepthKey{}).(int)
	for _, trig := range trigs {
		if !trig.ForEachRow {
			continue
		}
		fn, err := lookupTriggerFunction(c.connector.mgr, trig.FuncSchema, trig.FuncName)
		if err != nil {
			return err
		}
		if depth >= maxTriggerRecursionDepth {
			return triggerErr(sqlStateTriggerRecursion, "trigger recursion depth limit (%d) exceeded for trigger %q on table %q", maxTriggerRecursionDepth, trig.Name, trig.Table)
		}
		childCtx := context.WithValue(ctx, triggerDepthKey{}, depth+1)
		for i := int64(0); i < rowCount; i++ {
			for _, st := range fn.triggerStmts {
				expanded, err := expandUserFunctionsInStmt(childCtx, c.connector.mgr, st)
				if err != nil {
					return err
				}
				switch s := expanded.(type) {
				case *InsertStmt, *UpdateStmt, *DeleteStmt:
					if _, err := c.execDMLASTInTx(childCtx, s, nil); err != nil {
						return err
					}
				case *SelectStmt:
					rows, err := c.execQueryASTInTx(childCtx, s, nil)
					if err != nil {
						return err
					}
					if err := rows.Close(); err != nil {
						return err
					}
				}
			}
		}
	}
	return nil
}

func (c *sqlConn) fireBeforeMutationTriggersInTx(
	ctx context.Context,
	table, alias, event string,
	updateCols []string,
	fromRef *TableRef,
	fromJoins []*JoinClause,
	where Expr,
	params []ParamValue,
	args []driver.NamedValue,
	insertRows int64,
) error {
	trigs, err := matchingTriggers(c.connector.mgr, table, triggerTimingBefore, event, updateCols)
	if err != nil || len(trigs) == 0 {
		return err
	}
	rowCount := insertRows
	if event != triggerEventInsert {
		rowCount = 1
		needRowCount := false
		for _, def := range trigs {
			if def.ForEachRow {
				needRowCount = true
				break
			}
		}
		if needRowCount {
			if fromRef != nil {
				qOpts := c.connector.cfg.queryOpts
				budget := newMemBudget(qOpts)
				txLoader := func(loadCtx context.Context, loadCol *collections.Collection, name, tblAlias string, b *memBudget) (*memTable, error) {
					return loadCollectionToMemTableInTx(loadCtx, loadCol, c.activeTx, c.stagedTemplateJSON, name, tblAlias, qOpts, b)
				}
				joinRes, jerr := evalMultiDMLJoin(ctx, c.connector.mgr, table, alias, fromRef, fromJoins, where, params, qOpts, budget, txLoader)
				if jerr != nil {
					return jerr
				}
				rowCount = int64(len(joinRes.matchedIDs))
			} else {
				sel := &SelectStmt{
					Select:   []SelectItem{{Expr: &FuncExpr{Name: "COUNT", Star: true}}},
					From:     TableRef{Name: table, Alias: alias},
					Where:    where,
					NumParam: len(args),
				}
				rows, qerr := c.execQueryASTInTx(ctx, sel, args)
				if qerr != nil {
					return qerr
				}
				vals := make([]driver.Value, 1)
				if nerr := rows.Next(vals); nerr == nil {
					if v, ok := vals[0].(int64); ok {
						rowCount = v
					}
				} else if !errors.Is(nerr, io.EOF) {
					_ = rows.Close()
					return nerr
				}
				_ = rows.Close()
			}
		}
	}
	return c.fireTriggersInTx(ctx, table, triggerTimingBefore, event, updateCols, rowCount)
}

func (c *sqlConn) fireTriggersInTx(ctx context.Context, table, timing, event string, updateCols []string, rowCount int64) error {
	return runMatchingTriggers(ctx, c.connector.mgr, table, timing, event, updateCols, rowCount, func(childCtx context.Context, st Stmt) error {
		switch s := st.(type) {
		case *InsertStmt, *UpdateStmt, *DeleteStmt:
			_, err := c.execDMLASTInTx(childCtx, s, nil)
			return err
		case *SelectStmt:
			rows, err := c.execQueryASTInTx(childCtx, s, nil)
			if err != nil {
				return err
			}
			return rows.Close()
		}
		return nil
	})
}

func returningRowCount(rows driver.Rows) int64 {
	if mr, ok := rows.(*memTableRows); ok {
		return int64(len(mr.rows))
	}
	return 0
}

func fireTriggersDirect(
	ctx context.Context,
	mgr *collections.CollectionManager,
	table, timing, event string,
	updateCols []string,
	rowCount int64,
	defaultFormat collections.DocumentFormat,
	qOpts query.QueryOptions,
	chunkSize int,
) error {
	return runMatchingTriggers(ctx, mgr, table, timing, event, updateCols, rowCount, func(childCtx context.Context, st Stmt) error {
		switch s := st.(type) {
		case *InsertStmt:
			_, err := execInsertWithQueryOpts(childCtx, mgr, s, nil, defaultFormat, qOpts)
			return err
		case *UpdateStmt:
			_, _, err := ExecUpdate(childCtx, mgr, s, nil, qOpts, chunkSize)
			return err
		case *DeleteStmt:
			_, err := ExecDelete(childCtx, mgr, s, nil, qOpts, chunkSize)
			return err
		}
		return nil
	})
}
