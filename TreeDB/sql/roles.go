package sql

import (
	"context"
	"database/sql/driver"
	"fmt"
	"strconv"
	"strings"
	"sync"
)

// PostgreSQL SQLSTATE codes used by role DDL errors.
const (
	sqlStateDuplicateObject  = "42710"
	sqlStateUndefinedObject  = "42704"
	sqlStateReservedName     = "42939"
	sqlStateSyntaxError      = "42601"
	sqlStateInvalidParameter = "22023"
)

// SQLStateError is an error carrying a PostgreSQL SQLSTATE code and a
// PostgreSQL-compatible message (no "treedb/sql:" prefix) so wire-protocol
// front ends can surface it verbatim.
type SQLStateError struct {
	Code    string
	Message string
	Detail  string
}

func (e *SQLStateError) Error() string { return e.Message }

// SQLState returns the PostgreSQL SQLSTATE code.
func (e *SQLStateError) SQLState() string { return e.Code }

func roleErr(code, format string, a ...any) error {
	return &SQLStateError{Code: code, Message: fmt.Sprintf(format, a...)}
}

// RoleStmtKind identifies the role DDL statement form.
type RoleStmtKind uint8

const (
	RoleCreate RoleStmtKind = iota + 1
	RoleAlter
	RoleRename
	RoleDrop
)

// RoleOptions holds the role attributes given in CREATE/ALTER ROLE. A nil
// pointer means "not specified".
type RoleOptions struct {
	Superuser, CreateDB, CreateRole, Inherit, Login, Replication, BypassRLS *bool

	ConnLimit    *int64
	Password     *string
	PasswordNull bool
	ValidUntil   *string
}

// RoleStmt represents CREATE / ALTER / DROP {ROLE | USER | GROUP}.
// Role attributes are stored but never enforced (no authentication).
type RoleStmt struct {
	Kind     RoleStmtKind
	Keyword  string   // ROLE, USER or GROUP
	Names    []string // one name except for DROP
	IfExists bool     // DROP ... IF EXISTS
	NewName  string   // ALTER ... RENAME TO
	Options  RoleOptions
}

func (*RoleStmt) stmtNode() {}

// CommandTag returns the PostgreSQL command tag (USER/GROUP report ROLE).
func (s *RoleStmt) CommandTag() string {
	switch s.Kind {
	case RoleCreate:
		return "CREATE ROLE"
	case RoleDrop:
		return "DROP ROLE"
	default:
		return "ALTER ROLE"
	}
}

func (p *parser) isRoleDDLKeyword() bool {
	return p.isIdentWord("ROLE") || p.isIdentWord("USER") || p.cur.Kind == TokGroup
}

// parseRoleDDL parses the remainder of a role DDL statement after the leading
// CREATE / ALTER / DROP keyword has been consumed.
func (p *parser) parseRoleDDL(kind RoleStmtKind) (Stmt, error) {
	stmt := &RoleStmt{Kind: kind, Keyword: strings.ToUpper(p.cur.Raw)}
	verb := map[RoleStmtKind]string{RoleCreate: "CREATE", RoleAlter: "ALTER", RoleDrop: "DROP"}[kind]
	p.advance()
	if stmt.Keyword == "USER" && p.isIdentWord("MAPPING") {
		return nil, fmt.Errorf("%w: %s USER MAPPING is not supported", ErrUnsupportedSQL, verb)
	}
	if kind == RoleDrop {
		if p.isIdentWord("IF") {
			p.advance()
			if _, err := p.expect(TokExists); err != nil {
				return nil, err
			}
			stmt.IfExists = true
		}
		for {
			name, err := p.parseRoleName(verb)
			if err != nil {
				return nil, err
			}
			stmt.Names = append(stmt.Names, name)
			if p.cur.Kind != TokComma {
				return stmt, nil
			}
			p.advance()
		}
	}
	name, err := p.parseRoleName(verb)
	if err != nil {
		return nil, err
	}
	stmt.Names = []string{name}
	if kind == RoleAlter {
		if p.isIdentWord("RENAME") {
			p.advance()
			if !p.isIdentWord("TO") {
				return nil, fmt.Errorf("%w: expected TO after RENAME, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
			}
			p.advance()
			if stmt.NewName, err = p.parseRoleName("CREATE"); err != nil {
				return nil, err
			}
			stmt.Kind = RoleRename
			return stmt, nil
		}
		if p.cur.Kind == TokSet || p.cur.Kind == TokIn || p.isIdentWord("RESET") {
			return nil, fmt.Errorf("%w: ALTER %s ... %s is not supported", ErrUnsupportedSQL, stmt.Keyword, strings.ToUpper(p.cur.Raw))
		}
		if stmt.Keyword == "GROUP" {
			return nil, fmt.Errorf("%w: ALTER GROUP is only supported with RENAME TO", ErrUnsupportedSQL)
		}
	}
	if err := p.parseRoleOptions(stmt, kind == RoleCreate); err != nil {
		return nil, err
	}
	return stmt, nil
}

// parseRoleName parses a role name, folding unquoted identifiers to lower case.
func (p *parser) parseRoleName(verb string) (string, error) {
	quoted := p.cur.Kind == TokQuotedIdent
	pos := p.cur.Pos
	name, err := p.expectIdent()
	if err != nil {
		return "", err
	}
	if quoted {
		return name, nil
	}
	name = strings.ToLower(name)
	switch name {
	case "none":
		return "", roleErr(sqlStateReservedName, "role name %q is reserved", name)
	case "public":
		if verb == "CREATE" {
			return "", roleErr(sqlStateReservedName, "role name %q is reserved", name)
		}
	case "current_user", "session_user", "current_role", "user", "all":
		if verb == "CREATE" && name != "all" {
			return "", roleErr(sqlStateReservedName, "%s cannot be used as a role name here", strings.ToUpper(name))
		}
		return "", fmt.Errorf("%w: role specifier %s at offset %d is not supported", ErrUnsupportedSQL, strings.ToUpper(name), pos)
	default:
		return name, nil
	}
	return "", fmt.Errorf("%w: special role specifier %s is not supported in %s ROLE", ErrUnsupportedSQL, strings.ToUpper(name), verb)
}

func (p *parser) parseRoleOptions(stmt *RoleStmt, create bool) error {
	o := &stmt.Options
	if p.cur.Kind == TokWith {
		p.advance()
	}
	seen := map[string]bool{}
	setOnce := func(key string) error {
		if seen[key] {
			return roleErr(sqlStateSyntaxError, "conflicting or redundant options")
		}
		seen[key] = true
		return nil
	}
	boolOpt := func(key string, dst **bool, v bool) error {
		if err := setOnce(key); err != nil {
			return err
		}
		*dst = &v
		p.advance()
		return nil
	}
	for p.cur.Kind != TokEOF && p.cur.Kind != TokSemicolon {
		if p.cur.Kind == TokIn {
			return fmt.Errorf("%w: role membership clause IN ROLE/IN GROUP is not supported (use GRANT)", ErrUnsupportedSQL)
		}
		if p.cur.Kind != TokIdent {
			return fmt.Errorf("%w: unrecognized role option %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
		}
		word := strings.ToUpper(p.cur.Raw)
		var err error
		switch word {
		case "SUPERUSER", "NOSUPERUSER":
			err = boolOpt("superuser", &o.Superuser, word == "SUPERUSER")
		case "CREATEDB", "NOCREATEDB":
			err = boolOpt("createdb", &o.CreateDB, word == "CREATEDB")
		case "CREATEROLE", "NOCREATEROLE":
			err = boolOpt("createrole", &o.CreateRole, word == "CREATEROLE")
		case "INHERIT", "NOINHERIT":
			err = boolOpt("inherit", &o.Inherit, word == "INHERIT")
		case "LOGIN", "NOLOGIN":
			err = boolOpt("login", &o.Login, word == "LOGIN")
		case "REPLICATION", "NOREPLICATION":
			err = boolOpt("replication", &o.Replication, word == "REPLICATION")
		case "BYPASSRLS", "NOBYPASSRLS":
			err = boolOpt("bypassrls", &o.BypassRLS, word == "BYPASSRLS")
		case "CONNECTION":
			p.advance()
			if _, err = p.expect(TokLimit); err != nil {
				return err
			}
			if err = setOnce("connlimit"); err != nil {
				return err
			}
			neg := false
			if p.cur.Kind == TokMinus {
				neg = true
				p.advance()
			}
			if p.cur.Kind != TokInt {
				return fmt.Errorf("%w: expected integer CONNECTION LIMIT, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
			}
			n, perr := strconv.ParseInt(p.cur.Raw, 10, 32)
			if perr != nil {
				return fmt.Errorf("%w: invalid CONNECTION LIMIT %q", ErrSyntax, p.cur.Raw)
			}
			if neg {
				n = -n
			}
			if n < -1 {
				return roleErr(sqlStateInvalidParameter, "invalid connection limit: %d", n)
			}
			o.ConnLimit = &n
			p.advance()
		case "UNENCRYPTED":
			return fmt.Errorf("%w: UNENCRYPTED PASSWORD is no longer supported", ErrUnsupportedSQL)
		case "ENCRYPTED", "PASSWORD":
			p.advance()
			if word == "ENCRYPTED" {
				if !p.isIdentWord("PASSWORD") {
					return fmt.Errorf("%w: expected PASSWORD after ENCRYPTED, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
				}
				p.advance()
			}
			if err = setOnce("password"); err != nil {
				return err
			}
			switch {
			case p.cur.Kind == TokNull && word == "PASSWORD":
				o.PasswordNull = true
			case p.cur.Kind == TokString:
				s, serr := decodeSQLStringToken(p.cur)
				if serr != nil {
					return serr
				}
				o.Password = &s
			default:
				return fmt.Errorf("%w: expected password string, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
			}
			p.advance()
		case "VALID":
			p.advance()
			if !p.isIdentWord("UNTIL") {
				return fmt.Errorf("%w: expected UNTIL after VALID, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
			}
			p.advance()
			if err = setOnce("validuntil"); err != nil {
				return err
			}
			if p.cur.Kind != TokString {
				return fmt.Errorf("%w: expected VALID UNTIL timestamp string, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
			}
			s, serr := decodeSQLStringToken(p.cur)
			if serr != nil {
				return serr
			}
			o.ValidUntil = &s
			p.advance()
		case "SYSID":
			if !create {
				return fmt.Errorf("%w: SYSID is only allowed in CREATE ROLE", ErrSyntax)
			}
			p.advance()
			if err = setOnce("sysid"); err != nil {
				return err
			}
			if p.cur.Kind != TokInt {
				return fmt.Errorf("%w: expected integer SYSID, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
			}
			p.advance() // accepted and ignored, as in PostgreSQL
		case "ROLE", "ADMIN", "USER":
			return fmt.Errorf("%w: role membership clause %s is not supported (use GRANT)", ErrUnsupportedSQL, word)
		default:
			return fmt.Errorf("%w: unrecognized role option %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// roleInfo is a stored role definition. Attributes are recorded only;
// TreeDB does not enforce authentication or privileges.
type roleInfo struct {
	name                                            string
	superuser, createDB, createRole, inherit, login bool
	replication, bypassRLS                          bool
	connLimit                                       int64
	password, validUntil                            *string
}

func (r *roleInfo) apply(o *RoleOptions) {
	setB := func(dst *bool, v *bool) {
		if v != nil {
			*dst = *v
		}
	}
	setB(&r.superuser, o.Superuser)
	setB(&r.createDB, o.CreateDB)
	setB(&r.createRole, o.CreateRole)
	setB(&r.inherit, o.Inherit)
	setB(&r.login, o.Login)
	setB(&r.replication, o.Replication)
	setB(&r.bypassRLS, o.BypassRLS)
	if o.ConnLimit != nil {
		r.connLimit = *o.ConnLimit
	}
	if o.PasswordNull {
		r.password = nil
	} else if o.Password != nil {
		pw := *o.Password
		r.password = &pw
	}
	if o.ValidUntil != nil {
		v := *o.ValidUntil
		r.validUntil = &v
	}
}

// roleRegistry is the connector-scoped role catalog.
// TODO(#6851): persist roles with other catalog metadata and expose them via
// pg_roles / pg_user once those catalog views exist.
type roleRegistry struct {
	mu    sync.Mutex
	roles map[string]*roleInfo
}

func reservedRoleName(name string) error {
	if strings.HasPrefix(name, "pg_") {
		return &SQLStateError{
			Code:    sqlStateReservedName,
			Message: fmt.Sprintf("role name %q is reserved", name),
			Detail:  `Role names starting with "pg_" are reserved.`,
		}
	}
	return nil
}

func (r *roleRegistry) exec(s *RoleStmt) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.roles == nil {
		r.roles = make(map[string]*roleInfo)
	}
	name := s.Names[0]
	switch s.Kind {
	case RoleCreate:
		if err := reservedRoleName(name); err != nil {
			return err
		}
		if _, ok := r.roles[name]; ok {
			return roleErr(sqlStateDuplicateObject, "role %q already exists", name)
		}
		info := &roleInfo{name: name, inherit: true, login: s.Keyword == "USER", connLimit: -1}
		info.apply(&s.Options)
		r.roles[name] = info
	case RoleAlter:
		info, ok := r.roles[name]
		if !ok {
			return roleErr(sqlStateUndefinedObject, "role %q does not exist", name)
		}
		next := *info
		next.apply(&s.Options)
		r.roles[name] = &next
	case RoleRename:
		info, ok := r.roles[name]
		if !ok {
			return roleErr(sqlStateUndefinedObject, "role %q does not exist", name)
		}
		if _, exists := r.roles[s.NewName]; exists {
			return roleErr(sqlStateDuplicateObject, "role %q already exists", s.NewName)
		}
		if err := reservedRoleName(s.NewName); err != nil {
			return err
		}
		next := *info
		next.name = s.NewName
		delete(r.roles, name)
		r.roles[s.NewName] = &next
	case RoleDrop:
		// Validate the whole list first so a failing DROP removes nothing.
		drop := make(map[string]bool, len(s.Names))
		for _, n := range s.Names {
			if _, ok := r.roles[n]; !ok || drop[n] {
				if s.IfExists {
					continue // PostgreSQL: NOTICE role "n" does not exist, skipping
				}
				return roleErr(sqlStateUndefinedObject, "role %q does not exist", n)
			}
			drop[n] = true
		}
		for n := range drop {
			delete(r.roles, n)
		}
	default:
		return fmt.Errorf("%w: unknown role statement", ErrUnsupportedSQL)
	}
	return nil
}

func (c *sqlConn) execRoleStmt(_ context.Context, s *RoleStmt, args []driver.NamedValue) (driver.Result, error) {
	if len(args) != 0 {
		return nil, fmt.Errorf("%w: expected 0 statement arguments, got %d", ErrSyntax, len(args))
	}
	if c.activeTx != nil {
		// Role DDL is not transactional here; refuse rather than let a
		// ROLLBACK silently keep the change.
		return nil, fmt.Errorf("%w: %s inside a transaction block is not supported", ErrUnsupportedSQL, s.CommandTag())
	}
	if err := c.connector.roles.exec(s); err != nil {
		return nil, err
	}
	return driver.RowsAffected(0), nil
}
