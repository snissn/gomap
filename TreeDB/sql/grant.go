package sql

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"strings"

	"github.com/snissn/gomap/TreeDB/collections"
)

// GRANT / REVOKE support (PG17 compatibility, #6850).
//
// TreeDB has no privilege model and no role registry: GRANT and REVOKE are
// parsed, their target objects validated (relations must exist, schemas must
// be known), and then executed as no-ops. Nothing is enforced. Role names are
// accepted without validation. Object kinds that are not modelled (TYPE,
// DOMAIN, LANGUAGE, FOREIGN ..., LARGE OBJECT, TABLESPACE, PARAMETER) fail
// closed with ErrUnsupportedSQL.

// GrantPrivilege is one privilege item, optionally restricted to columns.
type GrantPrivilege struct {
	Name    string // upper-case privilege name; "ALL" for ALL [PRIVILEGES]
	Columns []string
}

// GrantStmt represents GRANT/REVOKE of object privileges or role membership.
type GrantStmt struct {
	Revoke bool
	// RoleMembership is true for GRANT role [, ...] TO role / REVOKE role FROM role.
	RoleMembership bool
	Privileges     []GrantPrivilege // object privileges (RoleMembership == false)
	Roles          []string         // granted roles (RoleMembership == true)
	// ObjectType is TABLE, SEQUENCE, SCHEMA, DATABASE, FUNCTION, PROCEDURE,
	// ROUTINE, or "ALL TABLES|SEQUENCES|FUNCTIONS|PROCEDURES|ROUTINES IN SCHEMA".
	ObjectType string
	Objects    []string
	Grantees   []string
}

func (*GrantStmt) stmtNode() {}

// curWord returns the upper-cased raw text of an identifier or keyword token.
func (p *parser) curWord() string {
	if p.cur.Kind == TokIdent || isKeywordToken(p.cur.Kind) {
		return strings.ToUpper(p.cur.Raw)
	}
	return ""
}

func (p *parser) peekWord() string {
	t := p.peekToken()
	if t.Kind == TokIdent || isKeywordToken(t.Kind) {
		return strings.ToUpper(t.Raw)
	}
	return ""
}

func (p *parser) expectWord(w string) error {
	if p.curWord() != w {
		return fmt.Errorf("%w: expected %s, got %q at offset %d", ErrSyntax, w, p.cur.Raw, p.cur.Pos)
	}
	p.advance()
	return nil
}

func (p *parser) parseGrantRevoke() (Stmt, error) {
	stmt := &GrantStmt{Revoke: p.isIdentWord("REVOKE")}
	p.advance() // GRANT / REVOKE
	if stmt.Revoke {
		// [GRANT | ADMIN | INHERIT | SET] OPTION FOR
		switch w := p.curWord(); {
		case w == "GRANT", (w == "ADMIN" || w == "INHERIT" || w == "SET") && p.peekWord() == "OPTION":
			p.advance()
			if err := p.expectWord("OPTION"); err != nil {
				return nil, err
			}
			if err := p.expectWord("FOR"); err != nil {
				return nil, err
			}
		}
	}

	// Privilege / role list. Whether it is privileges or roles is decided by
	// the following ON (privileges) or TO/FROM (role membership).
	var items []GrantPrivilege
	keywordItem := false // some item is not usable as a role name
	for {
		var item GrantPrivilege
		if p.cur.Kind != TokIdent && p.cur.Kind != TokQuotedIdent {
			keywordItem = true
		}
		switch w := p.curWord(); {
		case w == "ALL":
			p.advance()
			if p.curWord() == "PRIVILEGES" {
				p.advance()
			}
			item.Name = "ALL"
		case w == "ALTER" && p.peekWord() == "SYSTEM":
			p.advance()
			p.advance()
			item.Name = "ALTER SYSTEM"
		case w != "" && w != "ON" && w != "TO" && w != "FROM":
			item.Name = w
			if p.cur.Kind == TokIdent {
				item.Name = p.cur.Raw // keep raw for role names; privileges compared upper-cased
			}
			p.advance()
		case p.cur.Kind == TokQuotedIdent:
			name, err := p.expectIdent()
			if err != nil {
				return nil, err
			}
			item.Name = "\"" + name // quoted: role name only
		default:
			return nil, fmt.Errorf("%w: expected privilege or role name, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
		}
		if p.cur.Kind == TokLParen {
			cols, err := p.parseGrantIdentList()
			if err != nil {
				return nil, err
			}
			item.Columns = cols
		}
		items = append(items, item)
		if p.cur.Kind != TokComma {
			break
		}
		p.advance()
	}

	switch w := p.curWord(); {
	case w == "ON":
		p.advance()
		for _, it := range items {
			if strings.HasPrefix(it.Name, "\"") {
				return nil, fmt.Errorf("%w: unrecognized privilege type %q", ErrSyntax, it.Name[1:])
			}
			it.Name = strings.ToUpper(it.Name)
			stmt.Privileges = append(stmt.Privileges, it)
		}
		if err := p.parseGrantTarget(stmt); err != nil {
			return nil, err
		}
	case (w == "TO" && !stmt.Revoke) || (w == "FROM" && stmt.Revoke):
		stmt.RoleMembership = true
		for _, it := range items {
			if keywordItem || it.Name == "ALL" || it.Name == "ALTER SYSTEM" || len(it.Columns) > 0 {
				return nil, fmt.Errorf("%w: GRANT/REVOKE of privileges requires ON <object>", ErrSyntax)
			}
			stmt.Roles = append(stmt.Roles, strings.TrimPrefix(it.Name, "\""))
		}
	default:
		return nil, fmt.Errorf("%w: unexpected token %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
	}

	if stmt.Revoke {
		if err := p.expectWord("FROM"); err != nil {
			return nil, err
		}
	} else if err := p.expectWord("TO"); err != nil {
		return nil, err
	}
	for {
		g, err := p.parseGrantRoleSpec()
		if err != nil {
			return nil, err
		}
		stmt.Grantees = append(stmt.Grantees, g)
		if p.cur.Kind != TokComma {
			break
		}
		p.advance()
	}

	// Trailing options.
	if !stmt.Revoke && p.cur.Kind == TokWith {
		p.advance()
		w := p.curWord()
		switch {
		case w == "GRANT" && !stmt.RoleMembership:
			p.advance()
			if err := p.expectWord("OPTION"); err != nil {
				return nil, err
			}
		case (w == "ADMIN" || w == "INHERIT" || w == "SET") && stmt.RoleMembership:
			p.advance()
			switch p.cur.Kind {
			case TokTrue, TokFalse:
				p.advance()
			default:
				if p.curWord() != "OPTION" {
					return nil, fmt.Errorf("%w: expected OPTION, TRUE or FALSE, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
				}
				p.advance()
			}
		default:
			return nil, fmt.Errorf("%w: unexpected token %q after WITH at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
		}
	}
	if p.curWord() == "GRANTED" {
		p.advance()
		if err := p.expectWord("BY"); err != nil {
			return nil, err
		}
		if _, err := p.parseGrantRoleSpec(); err != nil {
			return nil, err
		}
	}
	if stmt.Revoke {
		if w := p.curWord(); w == "CASCADE" || w == "RESTRICT" {
			p.advance()
		}
	}
	return stmt, nil
}

func (p *parser) parseGrantIdentList() ([]string, error) {
	if _, err := p.expect(TokLParen); err != nil {
		return nil, err
	}
	var out []string
	for {
		name, err := p.expectIdent()
		if err != nil {
			return nil, err
		}
		out = append(out, name)
		if p.cur.Kind != TokComma {
			break
		}
		p.advance()
	}
	if _, err := p.expect(TokRParen); err != nil {
		return nil, err
	}
	return out, nil
}

func (p *parser) parseGrantRoleSpec() (string, error) {
	if p.curWord() == "GROUP" {
		p.advance()
	}
	if w := p.curWord(); w == "PUBLIC" {
		p.advance()
		return "PUBLIC", nil
	}
	return p.expectIdent()
}

func (p *parser) parseGrantTarget(stmt *GrantStmt) error {
	w := p.curWord()
	switch w {
	case "ALL":
		p.advance()
		kind := p.curWord()
		switch kind {
		case "TABLES", "SEQUENCES", "FUNCTIONS", "PROCEDURES", "ROUTINES":
		default:
			return fmt.Errorf("%w: expected TABLES, SEQUENCES, FUNCTIONS, PROCEDURES or ROUTINES after ON ALL, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
		}
		p.advance()
		if p.cur.Kind != TokIn {
			return fmt.Errorf("%w: expected IN SCHEMA, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
		}
		p.advance()
		if err := p.expectWord("SCHEMA"); err != nil {
			return err
		}
		stmt.ObjectType = "ALL " + kind + " IN SCHEMA"
		return p.parseGrantNameList(stmt, p.expectIdent)
	case "SEQUENCE", "SCHEMA", "DATABASE":
		p.advance()
		stmt.ObjectType = w
		if w == "SEQUENCE" {
			return p.parseGrantNameList(stmt, p.parseTableName)
		}
		return p.parseGrantNameList(stmt, p.expectIdent)
	case "FUNCTION", "PROCEDURE", "ROUTINE":
		p.advance()
		stmt.ObjectType = w
		return p.parseGrantNameList(stmt, p.parseGrantRoutineName)
	case "TYPE", "DOMAIN", "LANGUAGE", "FOREIGN", "LARGE", "TABLESPACE", "PARAMETER":
		return fmt.Errorf("%w: GRANT/REVOKE ON %s is not supported", ErrUnsupportedSQL, w)
	case "TABLE":
		p.advance()
	}
	stmt.ObjectType = "TABLE"
	return p.parseGrantNameList(stmt, p.parseTableName)
}

func (p *parser) parseGrantNameList(stmt *GrantStmt, one func() (string, error)) error {
	for {
		name, err := one()
		if err != nil {
			return err
		}
		stmt.Objects = append(stmt.Objects, name)
		if p.cur.Kind != TokComma {
			return nil
		}
		p.advance()
	}
}

// parseGrantRoutineName parses name [ ( [argmode] [argname] argtype [, ...] ) ],
// skipping the (balanced) argument list.
func (p *parser) parseGrantRoutineName() (string, error) {
	name, err := p.parseTableName()
	if err != nil {
		return "", err
	}
	if p.cur.Kind != TokLParen {
		return name, nil
	}
	depth := 0
	for {
		switch p.cur.Kind {
		case TokLParen:
			depth++
		case TokRParen:
			depth--
		case TokEOF, TokError, TokSemicolon:
			return "", fmt.Errorf("%w: unterminated argument list for %q at offset %d", ErrSyntax, name, p.cur.Pos)
		}
		p.advance()
		if depth == 0 {
			return name, nil
		}
	}
}

var grantValidPrivileges = map[string]map[string]bool{
	"TABLE":    {"ALL": true, "SELECT": true, "INSERT": true, "UPDATE": true, "DELETE": true, "TRUNCATE": true, "REFERENCES": true, "TRIGGER": true, "MAINTAIN": true},
	"SEQUENCE": {"ALL": true, "USAGE": true, "SELECT": true, "UPDATE": true},
	"SCHEMA":   {"ALL": true, "CREATE": true, "USAGE": true},
	"DATABASE": {"ALL": true, "CREATE": true, "CONNECT": true, "TEMPORARY": true, "TEMP": true},
	"FUNCTION": {"ALL": true, "EXECUTE": true},
}

var grantKnownPrivileges = map[string]bool{
	"ALL": true, "SELECT": true, "INSERT": true, "UPDATE": true, "DELETE": true, "TRUNCATE": true,
	"REFERENCES": true, "TRIGGER": true, "MAINTAIN": true, "CREATE": true, "CONNECT": true,
	"TEMPORARY": true, "TEMP": true, "EXECUTE": true, "USAGE": true, "SET": true, "ALTER SYSTEM": true,
}

var grantKnownSchemas = map[string]bool{"public": true, "pg_catalog": true, "information_schema": true}

// grantTargetClass maps an object type to its privilege class and the noun
// PostgreSQL uses in "invalid privilege type X for <noun>".
func grantTargetClass(objectType string) (class, noun string) {
	switch objectType {
	case "TABLE", "ALL TABLES IN SCHEMA":
		return "TABLE", "relation"
	case "SEQUENCE", "ALL SEQUENCES IN SCHEMA":
		return "SEQUENCE", "sequence"
	case "SCHEMA":
		return "SCHEMA", "schema"
	case "DATABASE":
		return "DATABASE", "database"
	case "PROCEDURE", "ALL PROCEDURES IN SCHEMA":
		return "FUNCTION", "procedure"
	default:
		return "FUNCTION", "function"
	}
}

// ExecGrant validates a GRANT/REVOKE statement and executes it as a no-op.
// TreeDB does not model privileges or roles; nothing is recorded or enforced.
func ExecGrant(ctx context.Context, mgr *collections.CollectionManager, stmt *GrantStmt) error {
	return execGrantWithTx(ctx, mgr, nil, stmt)
}

func execGrantWithTx(ctx context.Context, mgr *collections.CollectionManager, tx *collections.Transaction, stmt *GrantStmt) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if stmt == nil {
		return fmt.Errorf("%w: nil GRANT statement", ErrSyntax)
	}
	if stmt.RoleMembership {
		return nil // no role registry yet: accepted as a no-op
	}
	if mgr == nil {
		return errors.New("treedb/sql: nil CollectionManager")
	}
	class, noun := grantTargetClass(stmt.ObjectType)
	for _, priv := range stmt.Privileges {
		if !grantKnownPrivileges[priv.Name] {
			return fmt.Errorf("%w: unrecognized privilege type %q", ErrSyntax, strings.ToLower(priv.Name))
		}
		if len(priv.Columns) > 0 {
			if class != "TABLE" {
				return fmt.Errorf("%w: column privileges are only valid for relations", ErrSyntax)
			}
			switch priv.Name {
			case "ALL", "SELECT", "INSERT", "UPDATE", "REFERENCES":
			default:
				return fmt.Errorf("%w: invalid privilege type %s for column", ErrSyntax, priv.Name)
			}
		}
		if !grantValidPrivileges[class][priv.Name] {
			return fmt.Errorf("%w: invalid privilege type %s for %s", ErrSyntax, priv.Name, noun)
		}
	}
	for _, obj := range stmt.Objects {
		switch stmt.ObjectType {
		case "TABLE":
			if err := grantValidateRelation(ctx, mgr, tx, obj, stmt.Privileges); err != nil {
				return err
			}
		case "SCHEMA", "ALL TABLES IN SCHEMA", "ALL SEQUENCES IN SCHEMA", "ALL FUNCTIONS IN SCHEMA",
			"ALL PROCEDURES IN SCHEMA", "ALL ROUTINES IN SCHEMA":
			if !grantKnownSchemas[strings.ToLower(obj)] {
				return fmt.Errorf("treedb/sql: schema %q does not exist", obj)
			}
		}
		// SEQUENCE: sequences are created lazily by nextval/setval, so there is
		// no registry to validate against. DATABASE / FUNCTION / PROCEDURE /
		// ROUTINE: no catalog to validate against; accepted as no-ops.
	}
	return nil
}

func grantValidateRelation(ctx context.Context, mgr *collections.CollectionManager, tx *collections.Transaction, name string, privs []GrantPrivilege) error {
	notExist := fmt.Errorf("%w: relation %q does not exist", collections.ErrCollectionNotFound, name)
	if isReservedInternalCollection(name) || collections.ValidateCollectionName(name) != nil {
		return notExist
	}
	var meta collections.CollectionMeta
	foundInTx := false
	if tx != nil {
		for _, st := range tx.StagedDDLCollections() {
			if st.Name == name {
				if st.StagedDropped {
					return notExist
				}
				meta = st.Meta
				foundInTx = true
				break
			}
		}
	}
	if !foundInTx {
		col, err := mgr.OpenCollection(name)
		if err != nil {
			if !errors.Is(err, collections.ErrCollectionNotFound) {
				return err
			}
			_, ok, verr := lookupView(ctx, mgr, name)
			if verr != nil {
				return verr
			}
			if !ok {
				return notExist
			}
			return nil // view: column lists not validated
		}
		meta = col.Meta()
	}
	schema := meta.Options.RowSchema
	if schema == nil {
		return nil
	}
	for _, priv := range privs {
		for _, c := range priv.Columns {
			found := false
			for _, def := range schema.Columns {
				if def.Name == c {
					found = true
					break
				}
			}
			if !found {
				return fmt.Errorf("treedb/sql: column %q of relation %q does not exist", c, name)
			}
		}
	}
	return nil
}

// execGrant runs GRANT/REVOKE for a connection, inside or outside a transaction.
func (c *sqlConn) execGrant(ctx context.Context, stmt *GrantStmt, args []driver.NamedValue) (driver.Result, error) {
	if len(args) != 0 {
		return nil, fmt.Errorf("%w: expected 0 statement arguments, got %d", ErrSyntax, len(args))
	}
	if err := execGrantWithTx(ctx, c.connector.mgr, c.activeTx, stmt); err != nil {
		return nil, err
	}
	return driver.RowsAffected(0), nil
}
