package sql

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"database/sql/driver"
	"fmt"
	"io"
	"strings"
)

// SQL-level PREPARE / EXECUTE / DEALLOCATE (PostgreSQL semantics).
//
// Prepared statements live in a per-connection (session) registry on sqlConn.
// The registry is not transactional (a ROLLBACK does not undo PREPARE or
// DEALLOCATE, matching PostgreSQL) and is cleared when the session ends
// (Close / ResetSession).
//
// Namespace choice: this registry is separate from pgwire extended-protocol
// named statements (Parse/Bind). pgwire's DEALLOCATE first targets a protocol
// statement of that name and otherwise forwards to this registry; DEALLOCATE
// ALL clears both.

// PrepareStmt is `PREPARE name [ ( type [, ...] ) ] AS statement`.
type PrepareStmt struct {
	Name       string
	ParamTypes []string // raw SQL type names, validated as CAST targets
	Query      Stmt     // parsed inner SELECT / INSERT / UPDATE / DELETE / VALUES
	QuerySQL   string
}

// ExecuteStmt is `EXECUTE name [ ( arg [, ...] ) ]`.
type ExecuteStmt struct {
	Name string
	Args []string // raw SQL text of each argument expression
}

// DeallocateStmt is `DEALLOCATE [ PREPARE ] { name | ALL }`.
type DeallocateStmt struct {
	Name string
	All  bool
}

func (*PrepareStmt) stmtNode()    {}
func (*ExecuteStmt) stmtNode()    {}
func (*DeallocateStmt) stmtNode() {}

func isPreparedCommandStmt(stmt Stmt) bool {
	switch stmt.(type) {
	case *PrepareStmt, *ExecuteStmt, *DeallocateStmt:
		return true
	}
	return false
}

// PreparedStatementQuery returns the inner statement registered under name by
// SQL-level PREPARE on conn's session. pgwire uses it to classify EXECUTE.
func PreparedStatementQuery(conn *stdsql.Conn, name string) (Stmt, bool) {
	if conn == nil {
		return nil, false
	}
	var out Stmt
	err := conn.Raw(func(dc any) error {
		if sc, ok := dc.(*sqlConn); ok {
			if ps := sc.prepared[name]; ps != nil {
				out = ps.Query
			}
		}
		return nil
	})
	return out, err == nil && out != nil
}

// --- parsing ---

func (p *parser) parsePreparedName() (string, error) {
	if p.cur.Kind == TokIdent {
		name := strings.ToLower(p.cur.Raw)
		p.advance()
		return name, nil
	}
	return p.expectIdent()
}

// scanParenRawList consumes `( item [, item ...] )` and returns the raw source
// text of each top-level item. When parseItems is true each item is parsed as
// an expression; otherwise tokens are skipped with paren-depth tracking.
func (p *parser) scanParenRawList(parseItems bool) ([]string, error) {
	src := p.lex.src
	if _, err := p.expect(TokLParen); err != nil {
		return nil, err
	}
	var out []string
	for {
		start := p.cur.Pos
		if parseItems {
			if _, err := p.parseExpr(); err != nil {
				return nil, err
			}
		} else {
			depth := 0
			for depth > 0 || (p.cur.Kind != TokComma && p.cur.Kind != TokRParen) {
				switch p.cur.Kind {
				case TokEOF, TokError, TokSemicolon:
					return nil, fmt.Errorf("%w: unterminated list at offset %d", ErrSyntax, p.cur.Pos)
				case TokLParen:
					depth++
				case TokRParen:
					depth--
				}
				p.advance()
			}
		}
		item := strings.TrimSpace(src[start:p.cur.Pos])
		if item == "" {
			return nil, fmt.Errorf("%w: unexpected token %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
		}
		out = append(out, item)
		if p.cur.Kind == TokComma {
			p.advance()
			continue
		}
		if _, err := p.expect(TokRParen); err != nil {
			return nil, err
		}
		return out, nil
	}
}

func (p *parser) skipToEOF() {
	n := len(p.lex.src)
	p.lex = NewLexer("")
	p.hasPeek = false
	p.cur = Token{Kind: TokEOF, Pos: n}
}

func (p *parser) parsePrepare() (Stmt, error) {
	p.advance() // PREPARE
	if p.isIdentWord("TRANSACTION") && p.peekToken().Kind == TokString {
		return nil, fmt.Errorf("%w: PREPARE TRANSACTION is not supported", ErrUnsupportedSQL)
	}
	name, err := p.parsePreparedName()
	if err != nil {
		return nil, err
	}
	stmt := &PrepareStmt{Name: name}
	if p.cur.Kind == TokLParen {
		if stmt.ParamTypes, err = p.scanParenRawList(false); err != nil {
			return nil, err
		}
		for _, typ := range stmt.ParamTypes {
			if _, err := ParseUncached("SELECT CAST(NULL AS " + typ + ")"); err != nil {
				return nil, fmt.Errorf("%w: invalid parameter type %q in PREPARE", ErrSyntax, typ)
			}
		}
	}
	if _, err := p.expect(TokAs); err != nil {
		return nil, err
	}
	if p.cur.Kind == TokEOF || p.cur.Kind == TokError {
		return nil, fmt.Errorf("%w: PREPARE requires a statement after AS", ErrSyntax)
	}
	querySQL := strings.TrimSpace(p.lex.src[p.cur.Pos:])
	querySQL = strings.TrimSpace(strings.TrimSuffix(querySQL, ";"))
	execSQL := querySQL
	lx := NewLexer(querySQL)
	if lx.Next().Kind == TokValues {
		// Top-level VALUES is planned as a derived table with PG's default
		// column1..columnN names.
		execSQL = `SELECT * FROM (` + querySQL + `) AS "*VALUES*"`
	}
	inner, err := ParseUncached(execSQL)
	if err != nil {
		return nil, err
	}
	switch q := inner.(type) {
	case *SelectStmt:
		if q.Explain {
			return nil, fmt.Errorf("%w: PREPARE of EXPLAIN is not supported", ErrUnsupportedSQL)
		}
	case *InsertStmt, *UpdateStmt, *DeleteStmt:
	default:
		return nil, fmt.Errorf("%w: PREPARE supports only SELECT, INSERT, UPDATE, DELETE, or VALUES statements", ErrUnsupportedSQL)
	}
	stmt.Query = inner
	stmt.QuerySQL = querySQL
	p.skipToEOF()
	return stmt, nil
}

func (p *parser) parseExecute() (Stmt, error) {
	p.advance() // EXECUTE
	name, err := p.parsePreparedName()
	if err != nil {
		return nil, err
	}
	stmt := &ExecuteStmt{Name: name}
	if p.cur.Kind == TokLParen {
		if stmt.Args, err = p.scanParenRawList(true); err != nil {
			return nil, err
		}
		if p.maxParamIdx > 0 || p.usedParamQ || p.usedParamN {
			return nil, fmt.Errorf("%w: bind parameters in EXECUTE arguments are not supported", ErrUnsupportedSQL)
		}
	}
	return stmt, nil
}

func (p *parser) parseDeallocate() (Stmt, error) {
	p.advance() // DEALLOCATE
	if p.isIdentWord("PREPARE") {
		p.advance()
	}
	if p.isIdentWord("ALL") {
		p.advance()
		return &DeallocateStmt{All: true}, nil
	}
	name, err := p.parsePreparedName()
	if err != nil {
		return nil, err
	}
	return &DeallocateStmt{Name: name}, nil
}

// --- execution ---

func (c *sqlConn) lookupPrepared(name string) (*PrepareStmt, error) {
	ps := c.prepared[name]
	if ps == nil {
		return nil, fmt.Errorf("prepared statement %q does not exist", name)
	}
	return ps, nil
}

// execPreparedCommand runs PREPARE / DEALLOCATE (returning nil rows) or
// resolves EXECUTE into its inner statement plus evaluated arguments.
func (c *sqlConn) execPreparedCommand(ctx context.Context, stmt Stmt, args []driver.NamedValue) (inner Stmt, innerArgs []driver.NamedValue, err error) {
	if len(args) != 0 {
		return nil, nil, fmt.Errorf("%w: PREPARE/EXECUTE/DEALLOCATE take no bind arguments, got %d", ErrSyntax, len(args))
	}
	switch s := stmt.(type) {
	case *PrepareStmt:
		if _, exists := c.prepared[s.Name]; exists {
			return nil, nil, fmt.Errorf("prepared statement %q already exists", s.Name)
		}
		if c.prepared == nil {
			c.prepared = make(map[string]*PrepareStmt)
		}
		c.prepared[s.Name] = s
		return nil, nil, nil
	case *DeallocateStmt:
		if s.All {
			c.prepared = nil
			return nil, nil, nil
		}
		if _, err := c.lookupPrepared(s.Name); err != nil {
			return nil, nil, err
		}
		delete(c.prepared, s.Name)
		return nil, nil, nil
	case *ExecuteStmt:
		ps, err := c.lookupPrepared(s.Name)
		if err != nil {
			return nil, nil, err
		}
		innerParams := stmtNumParams(ps.Query)
		want := len(ps.ParamTypes)
		if innerParams > want {
			want = innerParams
		}
		if len(s.Args) != want {
			return nil, nil, fmt.Errorf("%w: wrong number of parameters for prepared statement %q: expected %d parameters but got %d", ErrSyntax, s.Name, want, len(s.Args))
		}
		vals, err := c.evalExecuteArgs(ctx, ps, s.Args)
		if err != nil {
			return nil, nil, err
		}
		if innerParams < 0 {
			innerParams = 0
		}
		return ps.Query, vals[:innerParams], nil
	}
	return nil, nil, fmt.Errorf("%w: unexpected prepared-statement command %T", ErrUnsupportedSQL, stmt)
}

// evalExecuteArgs evaluates EXECUTE argument expressions (coerced to the
// declared PREPARE parameter types) with a single FROM-less SELECT.
func (c *sqlConn) evalExecuteArgs(ctx context.Context, ps *PrepareStmt, args []string) ([]driver.NamedValue, error) {
	if len(args) == 0 {
		return nil, nil
	}
	var b strings.Builder
	b.WriteString("SELECT ")
	for i, a := range args {
		if i > 0 {
			b.WriteString(", ")
		}
		if i < len(ps.ParamTypes) {
			fmt.Fprintf(&b, "CAST((%s) AS %s)", a, ps.ParamTypes[i])
		} else {
			fmt.Fprintf(&b, "(%s)", a)
		}
	}
	sel, err := ParseUncached(b.String())
	if err != nil {
		return nil, err
	}
	if s, ok := sel.(*SelectStmt); !ok || s.NumParam != 0 {
		return nil, fmt.Errorf("%w: unsupported EXECUTE argument list", ErrUnsupportedSQL)
	}
	rows, err := c.execQueryAST(ctx, sel, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	dest := make([]driver.Value, len(rows.Columns()))
	if err := rows.Next(dest); err != nil {
		if err == io.EOF {
			return nil, fmt.Errorf("treedb/sql: EXECUTE arguments produced no row")
		}
		return nil, err
	}
	if len(dest) != len(args) {
		return nil, fmt.Errorf("treedb/sql: EXECUTE arguments produced %d values, want %d", len(dest), len(args))
	}
	out := make([]driver.NamedValue, len(dest))
	for i, v := range dest {
		// Detach from reusable row buffers before the inner statement runs.
		switch x := v.(type) {
		case string:
			v = strings.Clone(x)
		case []byte:
			v = bytes.Clone(x)
		}
		out[i] = driver.NamedValue{Ordinal: i + 1, Value: v}
	}
	return out, nil
}

func (c *sqlConn) queryPreparedCommand(ctx context.Context, stmt Stmt, args []driver.NamedValue) (driver.Rows, error) {
	inner, innerArgs, err := c.execPreparedCommand(ctx, stmt, args)
	if err != nil {
		return nil, err
	}
	if inner == nil {
		return preparedCmdRows{}, nil
	}
	return c.execQueryAST(ctx, inner, innerArgs)
}

func (c *sqlConn) execPreparedCommandResult(ctx context.Context, stmt Stmt, args []driver.NamedValue) (driver.Result, error) {
	inner, innerArgs, err := c.execPreparedCommand(ctx, stmt, args)
	if err != nil {
		return nil, err
	}
	if inner == nil {
		return driver.RowsAffected(0), nil
	}
	if _, ok := inner.(*SelectStmt); ok {
		rows, err := c.execQueryAST(ctx, inner, innerArgs)
		if err != nil {
			return nil, err
		}
		n, err := countDriverRows(rows)
		if err != nil {
			return nil, err
		}
		return driver.RowsAffected(n), nil
	}
	return c.execDMLAST(ctx, inner, innerArgs)
}

// preparedCmdRows is the empty result of PREPARE / DEALLOCATE via Query.
type preparedCmdRows struct{}

func (preparedCmdRows) Columns() []string           { return nil }
func (preparedCmdRows) Close() error                { return nil }
func (preparedCmdRows) Next(_ []driver.Value) error { return io.EOF }
