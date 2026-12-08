package sql

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/snissn/gomap/TreeDB/collections"
)

// reservedCommentsCollection persists COMMENT ON metadata for tables, views,
// columns and indexes.
const reservedCommentsCollection = "_treedb_sql_comments"

// CommentStmt represents COMMENT ON <object> IS 'text' | NULL.
//
// Kind is the upper-cased object kind (TABLE, VIEW, COLUMN, INDEX, SEQUENCE,
// SCHEMA or CONSTRAINT). Table holds the relation (or the ON table for
// CONSTRAINT); Name holds the column, index, sequence, schema or constraint
// name. A nil Comment (IS NULL) or an empty string removes the comment.
type CommentStmt struct {
	Kind    string
	Schema  string
	Table   string
	Name    string
	Comment *string
}

func (*CommentStmt) stmtNode() {}

// commentTarget is the persisted COMMENT ON record.
type commentTarget struct {
	Kind    string `json:"kind"`
	Table   string `json:"table,omitempty"`
	Name    string `json:"name,omitempty"`
	Comment string `json:"comment"`
}

// pgUndefinedRelationError renders PostgreSQL's `relation "x" does not exist`
// text while still matching collections.ErrCollectionNotFound (SQLSTATE 42P01).
type pgUndefinedRelationError struct{ name string }

func (e *pgUndefinedRelationError) Error() string {
	return fmt.Sprintf("relation %q does not exist", e.name)
}

func (e *pgUndefinedRelationError) Unwrap() error { return collections.ErrCollectionNotFound }

// parseCommentOn parses COMMENT ON ... IS {'text' | NULL}. The current token is
// the COMMENT identifier.
func (p *parser) parseCommentOn() (Stmt, error) {
	p.advance() // consume COMMENT
	if p.cur.Kind != TokOn {
		return nil, fmt.Errorf("%w: expected ON after COMMENT at offset %d", ErrSyntax, p.cur.Pos)
	}
	p.advance() // consume ON
	if p.cur.Kind == TokEOF || p.cur.Kind == TokString || p.cur.Kind == TokError {
		return nil, fmt.Errorf("%w: expected object kind after COMMENT ON at offset %d", ErrSyntax, p.cur.Pos)
	}
	kind := strings.ToUpper(p.cur.Raw)
	stmt := &CommentStmt{Kind: kind}
	var err error
	switch kind {
	case "TABLE", "VIEW", "SEQUENCE":
		p.advance()
		var name string
		if name, err = p.parseTableName(); err != nil {
			return nil, err
		}
		if kind == "TABLE" || kind == "VIEW" {
			stmt.Table = name
		} else {
			stmt.Name = name
		}
	case "INDEX":
		p.advance()
		parts, err := p.parseCommentQualifiedName()
		if err != nil {
			return nil, err
		}
		switch len(parts) {
		case 1:
			stmt.Name = parts[0]
		case 2:
			stmt.Schema, stmt.Name = parts[0], parts[1]
		default:
			return nil, fmt.Errorf("%w: improper qualified name for INDEX", ErrSyntax)
		}
	case "COLUMN":
		p.advance()
		parts, err := p.parseCommentQualifiedName()
		if err != nil {
			return nil, err
		}
		if len(parts) == 3 && strings.EqualFold(parts[0], "public") {
			parts = parts[1:]
		}
		switch len(parts) {
		case 2:
			stmt.Table, stmt.Name = parts[0], parts[1]
		case 3:
			stmt.Table, stmt.Name = parts[0]+"."+parts[1], parts[2]
		default:
			return nil, fmt.Errorf("%w: column name must be qualified", ErrSyntax)
		}
	case "SCHEMA":
		p.advance()
		if stmt.Name, err = p.expectIdent(); err != nil {
			return nil, err
		}
	case "CONSTRAINT":
		p.advance()
		if stmt.Name, err = p.expectIdent(); err != nil {
			return nil, err
		}
		if p.cur.Kind != TokOn {
			return nil, fmt.Errorf("%w: expected ON after COMMENT ON CONSTRAINT name at offset %d", ErrSyntax, p.cur.Pos)
		}
		p.advance() // consume ON
		if p.isIdentWord("DOMAIN") {
			return nil, fmt.Errorf("%w: COMMENT ON CONSTRAINT ... ON DOMAIN is not supported", ErrUnsupportedSQL)
		}
		if stmt.Table, err = p.parseTableName(); err != nil {
			return nil, err
		}
	default:
		// FUNCTION, PROCEDURE, TYPE, DOMAIN, EXTENSION, DATABASE, ROLE, TRIGGER,
		// MATERIALIZED VIEW, ... have no backing catalog objects here.
		return nil, fmt.Errorf("%w: COMMENT ON %s is not supported", ErrUnsupportedSQL, kind)
	}
	if p.cur.Kind != TokIs {
		return nil, fmt.Errorf("%w: expected IS in COMMENT ON at offset %d", ErrSyntax, p.cur.Pos)
	}
	p.advance() // consume IS
	switch p.cur.Kind {
	case TokNull:
		p.advance()
	case TokString:
		s, err := decodeSQLStringToken(p.cur)
		if err != nil {
			return nil, err
		}
		p.advance()
		stmt.Comment = &s
	default:
		return nil, fmt.Errorf("%w: expected string literal or NULL after IS at offset %d", ErrSyntax, p.cur.Pos)
	}
	return stmt, nil
}

func (p *parser) parseCommentQualifiedName() ([]string, error) {
	var parts []string
	for {
		part, err := p.expectIdent()
		if err != nil {
			return nil, err
		}
		parts = append(parts, part)
		if p.cur.Kind != TokDot {
			return parts, nil
		}
		p.advance()
		if len(parts) >= 3 {
			return nil, fmt.Errorf("%w: improper qualified name (too many dotted names)", ErrSyntax)
		}
	}
}

func commentDocID(kind, table, name string) []byte {
	return []byte(fmt.Sprintf("%s:%d:%s:%s", kind, len(table), table, name))
}

// ExecComment executes COMMENT ON. Comments on tables, views, columns and
// indexes are persisted after validating the target exists; SEQUENCE, SCHEMA
// and CONSTRAINT targets are validated where possible and otherwise accepted
// as no-ops.
func ExecComment(ctx context.Context, mgr *collections.CollectionManager, stmt *CommentStmt) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if mgr == nil {
		return errors.New("treedb/sql: nil CollectionManager")
	}
	if stmt == nil {
		return fmt.Errorf("%w: nil COMMENT statement", ErrSyntax)
	}
	isTable := func(name string) (bool, error) {
		if name == "" || isReservedInternalCollection(name) {
			return false, nil
		}
		return tableExists(mgr, name)
	}
	isView := func(name string) (bool, error) {
		_, ok, err := lookupView(ctx, mgr, name)
		return ok, err
	}
	table, name := stmt.Table, stmt.Name
	switch stmt.Kind {
	case "TABLE", "VIEW":
		tbl, err := isTable(table)
		if err != nil {
			return err
		}
		view, err := isView(table)
		if err != nil {
			return err
		}
		switch {
		case !tbl && !view:
			return &pgUndefinedRelationError{name: table}
		case stmt.Kind == "TABLE" && !tbl:
			return fmt.Errorf("treedb/sql: %q is not a table", table)
		case stmt.Kind == "VIEW" && !view:
			return fmt.Errorf("treedb/sql: %q is not a view", table)
		}
	case "COLUMN":
		tbl, err := isTable(table)
		if err != nil {
			return err
		}
		if tbl {
			col, err := mgr.OpenCollection(table)
			if err != nil {
				return err
			}
			meta := col.Meta()
			if meta.Options.RowSchema != nil || (meta.Options.DeclaredColumns != nil && len(*meta.Options.DeclaredColumns) > 0) {
				cols := catalogColumnsForMeta(meta)
				found := false
				for _, c := range cols {
					if c.name == name {
						found = true
						break
					}
				}
				if !found {
					return fmt.Errorf("treedb/sql: column %q of relation %q does not exist", name, table)
				}
			}
		} else if view, err := isView(table); err != nil {
			return err
		} else if !view {
			return &pgUndefinedRelationError{name: table}
		} else {
			ec := &extendedExecCtx{ctx: ctx, mgr: mgr}
			vCols, err := catalogColumnsForView(ec, table, nil)
			if err != nil {
				return err
			}
			if len(vCols) > 0 {
				found := false
				for _, c := range vCols {
					if c.name == name {
						found = true
						break
					}
				}
				if !found {
					return fmt.Errorf("treedb/sql: column %q of relation %q does not exist", name, table)
				}
			}
		}
	case "INDEX":
		owner, ok, err := findIndexOwner(mgr, stmt.Schema, name)
		if err != nil {
			return err
		}
		if !ok {
			disp := name
			if stmt.Schema != "" {
				disp = stmt.Schema + "." + name
			}
			return &pgUndefinedRelationError{name: disp}
		}
		table = owner
	case "CONSTRAINT":
		tbl, err := isTable(table)
		if err != nil {
			return err
		}
		if !tbl {
			return &pgUndefinedRelationError{name: table}
		}
		return nil
	case "SCHEMA":
		switch strings.ToLower(name) {
		case "public", "pg_catalog", "information_schema":
			return nil
		}
		return fmt.Errorf("treedb/sql: schema %q does not exist", name)
	case "SEQUENCE":
		// Sequences are created implicitly on first use; existence cannot be checked.
		return nil
	default:
		return fmt.Errorf("%w: COMMENT ON %s is not supported", ErrUnsupportedSQL, stmt.Kind)
	}
	return storeComment(ctx, mgr, commentTarget{Kind: stmt.Kind, Table: table, Name: name}, commentDocID(stmt.Kind, table, name), stmt.Comment)
}

func findIndexOwner(mgr *collections.CollectionManager, wantSchema, bareIndex string) (string, bool, error) {
	metas, err := mgr.ListCollections()
	if err != nil {
		return "", false, err
	}
	var owners []string
	for _, m := range metas {
		if isReservedInternalCollection(m.Name) || strings.HasPrefix(m.Name, "__treedb_sql_alter_") {
			continue
		}
		if wantSchema != "" {
			colSchema := "public"
			if dot := strings.LastIndex(m.Name, "."); dot > 0 {
				colSchema = m.Name[:dot]
			}
			if !strings.EqualFold(colSchema, wantSchema) {
				continue
			}
		}
		matched := false
		if m.Options.RowSchema != nil && strings.EqualFold(bareIndex, bareTableQualifier(m.Name)+"_pkey") {
			for _, def := range m.Options.RowSchema.Columns {
				if def.PrimaryKey {
					matched = true
					break
				}
			}
		}
		if !matched {
			for _, idx := range m.Indexes {
				if idx.Name == bareIndex {
					matched = true
					break
				}
			}
		}
		if !matched {
			for _, idx := range m.VectorIndexes {
				if idx.Name == bareIndex {
					matched = true
					break
				}
			}
		}
		if !matched {
			for _, idx := range m.TextIndexes {
				if idx.Name == bareIndex {
					matched = true
					break
				}
			}
		}
		if matched {
			owners = append(owners, m.Name)
		}
	}
	switch len(owners) {
	case 0:
		return "", false, nil
	case 1:
		return owners[0], true, nil
	default:
		disp := bareIndex
		if wantSchema != "" {
			disp = wantSchema + "." + bareIndex
		}
		return "", false, fmt.Errorf("%w: index name %q is ambiguous (defined on tables %s)", ErrUnsupportedSQL, disp, strings.Join(owners, ", "))
	}
}

func storeComment(ctx context.Context, mgr *collections.CollectionManager, rec commentTarget, id []byte, comment *string) error {
	unlock, err := acquireTableWriteLock(ctx, mgr, reservedCommentsCollection)
	if err != nil {
		return err
	}
	defer unlock()
	col, err := mgr.OpenCollection(reservedCommentsCollection)
	if errors.Is(err, collections.ErrCollectionNotFound) {
		if comment == nil || *comment == "" {
			return nil
		}
		meta := collections.CollectionMeta{
			Name:    reservedCommentsCollection,
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		}
		if _, _, err = mgr.CreateCollectionWithStatus(meta); err != nil {
			return err
		}
		col, err = mgr.OpenCollection(reservedCommentsCollection)
	}
	if err != nil {
		return err
	}
	existing, err := col.Get(id)
	if err != nil {
		return err
	}
	if comment == nil || *comment == "" {
		// PostgreSQL: IS NULL or IS '' drops the comment.
		if len(existing) == 0 {
			return nil
		}
		return col.Delete(id)
	}
	rec.Comment = *comment
	payload, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	if len(existing) > 0 {
		matched, err := col.Replace(id, payload)
		if err != nil || matched {
			return err
		}
	}
	_, err = col.InsertBatch([][]byte{id}, [][]byte{payload})
	return err
}

// lookupComment returns the stored comment for an object (kind TABLE, VIEW,
// COLUMN or INDEX).
func lookupComment(mgr *collections.CollectionManager, kind, table, name string) (string, bool, error) {
	col, err := mgr.OpenCollection(reservedCommentsCollection)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			return "", false, nil
		}
		return "", false, err
	}
	if kind == "INDEX" && table == "" {
		owner, ok, err := findIndexOwner(mgr, "", name)
		if err != nil || !ok {
			return "", false, err
		}
		table = owner
	}
	raw, err := col.Get(commentDocID(kind, table, name))
	if err != nil || len(raw) == 0 {
		return "", false, err
	}
	var rec commentTarget
	if err := json.Unmarshal(raw, &rec); err != nil {
		return "", false, fmt.Errorf("treedb/sql: corrupt comment metadata: %w", err)
	}
	return rec.Comment, true, nil
}
