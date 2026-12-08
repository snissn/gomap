package sql

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/snissn/gomap/TreeDB/query"
)

const (
	// DefaultParseCacheCap is the default capacity of the LRU parsed-AST cache.
	DefaultParseCacheCap = 256
)

type lruEntry struct {
	key  string
	stmt Stmt
	prev int32
	next int32
	used bool
}

// ParseCache is a thread-safe fixed-capacity LRU cache of schema-independent
// parsed SQL ASTs. Cache hits perform zero heap allocations by returning a
// shared read-only Stmt; callers must treat cached ASTs as immutable and use
// ParseUncached if they need a mutable copy.
type ParseCache struct {
	mu      sync.Mutex
	cap     int32
	head    int32
	tail    int32
	count   int32
	entries []lruEntry
	index   map[string]int32
}

// NewParseCache creates a ParseCache with the given capacity (defaults to 256 if <= 0).
func NewParseCache(capacity int) *ParseCache {
	if capacity <= 0 {
		capacity = DefaultParseCacheCap
	}
	return &ParseCache{
		cap:     int32(capacity),
		head:    -1,
		tail:    -1,
		entries: make([]lruEntry, capacity),
		index:   make(map[string]int32, capacity),
	}
}

// Get retrieves a cached Stmt by SQL string with zero heap allocations on hit.
func (c *ParseCache) Get(sqlStr string) (Stmt, bool) {
	c.mu.Lock()
	idx, ok := c.index[sqlStr]
	if !ok {
		c.mu.Unlock()
		return nil, false
	}
	c.moveToFrontLocked(idx)
	stmt := c.entries[idx].stmt
	c.mu.Unlock()
	return stmt, true
}

// Put inserts or updates a parsed Stmt in the LRU cache.
func (c *ParseCache) Put(sqlStr string, stmt Stmt) {
	c.mu.Lock()
	if idx, ok := c.index[sqlStr]; ok {
		c.entries[idx].stmt = stmt
		c.moveToFrontLocked(idx)
		c.mu.Unlock()
		return
	}
	var idx int32
	if c.count < c.cap {
		idx = c.count
		c.count++
	} else {
		// Evict tail.
		idx = c.tail
		delete(c.index, c.entries[idx].key)
		c.unlinkLocked(idx)
	}
	c.entries[idx] = lruEntry{
		key:  sqlStr,
		stmt: stmt,
		prev: -1,
		next: -1,
		used: true,
	}
	c.index[sqlStr] = idx
	c.pushFrontLocked(idx)
	c.mu.Unlock()
}

// Parse returns the parsed AST for sqlStr, using the cache when available.
// Cache hits incur zero heap allocations.
func (c *ParseCache) Parse(sqlStr string) (Stmt, error) {
	if stmt, ok := c.Get(sqlStr); ok {
		return stmt, nil
	}
	stmt, err := ParseUncached(sqlStr)
	if err != nil {
		return nil, err
	}
	c.Put(sqlStr, stmt)
	return stmt, nil
}

// Clear resets the cache.
func (c *ParseCache) Clear() {
	c.mu.Lock()
	clear(c.index)
	clear(c.entries)
	c.head = -1
	c.tail = -1
	c.count = 0
	c.mu.Unlock()
}

func (c *ParseCache) unlinkLocked(idx int32) {
	e := &c.entries[idx]
	if e.prev != -1 {
		c.entries[e.prev].next = e.next
	} else {
		c.head = e.next
	}
	if e.next != -1 {
		c.entries[e.next].prev = e.prev
	} else {
		c.tail = e.prev
	}
	e.prev = -1
	e.next = -1
}

func (c *ParseCache) pushFrontLocked(idx int32) {
	e := &c.entries[idx]
	e.prev = -1
	e.next = c.head
	if c.head != -1 {
		c.entries[c.head].prev = idx
	} else {
		c.tail = idx
	}
	c.head = idx
}

func (c *ParseCache) moveToFrontLocked(idx int32) {
	if c.head == idx {
		return
	}
	c.unlinkLocked(idx)
	c.pushFrontLocked(idx)
}

var defaultParseCache = NewParseCache(DefaultParseCacheCap)

// Parse parses sqlStr using the package-level 256-entry LRU parsed-AST cache.
func Parse(sqlStr string) (Stmt, error) {
	return defaultParseCache.Parse(sqlStr)
}

// ParseUncached parses sqlStr without consulting or populating any cache.
func ParseUncached(sqlStr string) (Stmt, error) {
	p := parser{
		lex: NewLexer(sqlStr),
	}
	p.advance()
	stmt, err := p.parseStatement()
	if err != nil {
		return nil, err
	}
	if sel, ok := stmt.(*SelectStmt); ok {
		sel.pkFast = analyzePKFastShape(sel)
	}
	return stmt, nil
}

type parser struct {
	lex          Lexer
	cur          Token
	peek         Token
	hasPeek      bool
	nextParamIdx int
	maxParamIdx  int
	usedParamQ   bool
	usedParamN   bool
	// qualStarOK enables `qual.*` in parseIdentPath while parsing one SELECT
	// list item; qualStar records the qualified-star IdentExpr it produced.
	qualStarOK bool
	qualStar   *IdentExpr
}

func (p *parser) advance() {
	if p.hasPeek {
		p.cur = p.peek
		p.hasPeek = false
		return
	}
	p.cur = p.lex.Next()
}

func (p *parser) peekToken() Token {
	if !p.hasPeek {
		p.peek = p.lex.Next()
		p.hasPeek = true
	}
	return p.peek
}

func (p *parser) expect(kind TokenKind) (Token, error) {
	if p.cur.Kind == TokError {
		return Token{}, fmt.Errorf("%w: %s at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
	}
	if p.cur.Kind != kind {
		return Token{}, fmt.Errorf("%w: unexpected token %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
	}
	tok := p.cur
	p.advance()
	return tok, nil
}

func (p *parser) expectIdent() (string, error) {
	if p.cur.Kind == TokError {
		return "", fmt.Errorf("%w: %s at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
	}
	switch p.cur.Kind {
	case TokIdent:
		raw := p.cur.Raw
		p.advance()
		return raw, nil
	case TokQuotedIdent:
		q := p.cur.Quote
		if q == 0 {
			q = '"'
		}
		raw := unescapeSQLQuote(p.cur.Raw, q)
		p.advance()
		return raw, nil
	default:
		// Allow non-reserved keywords as identifiers in column/table/alias positions when unambiguous.
		if isUnreservedKeyword(p.cur.Kind) {
			raw := p.cur.Raw
			p.advance()
			return raw, nil
		}
		return "", fmt.Errorf("%w: expected identifier, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
	}
}

// parseAliasLabel parses an explicit AS <col_label> alias in a SELECT target
// list. In PostgreSQL (ColLabel), any identifier or SQL keyword token is valid
// after AS (e.g. SELECT true AS true, SELECT false AS false, SELECT 1 AS order).
func (p *parser) parseAliasLabel() (string, error) {
	if p.cur.Kind == TokError {
		return "", fmt.Errorf("%w: %s at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
	}
	switch p.cur.Kind {
	case TokIdent:
		raw := p.cur.Raw
		p.advance()
		return raw, nil
	case TokQuotedIdent:
		q := p.cur.Quote
		if q == 0 {
			q = '"'
		}
		raw := unescapeSQLQuote(p.cur.Raw, q)
		p.advance()
		return raw, nil
	default:
		if isKeywordToken(p.cur.Kind) {
			raw := p.cur.Raw
			p.advance()
			return raw, nil
		}
		return "", fmt.Errorf("%w: expected identifier, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
	}
}

func isKeywordToken(k TokenKind) bool {
	return k >= TokSelect && k <= TokRollback
}

func isUnreservedKeyword(k TokenKind) bool {
	switch k {
	case TokDesc, TokAsc, TokFirst, TokLast, TokNulls, TokValues, TokSet, TokOffset, TokShow,
		TokRecursive, TokOver, TokPartition, TokAdd, TokColumn, TokView, TokReplace, TokRows, TokRange,
		TokExists, TokExplain, TokInsert, TokUpdate, TokDelete, TokDrop, TokAlter, TokTruncate,
		TokBegin, TokCommit, TokRollback, TokBy, TokUnnest:
		return true
	default:
		return false
	}
}

func isSoftIdentKeyword(k TokenKind) bool {
	return isUnreservedKeyword(k)
}

// isBareAliasToken reports whether k can appear as an implicit (without AS)
// alias after a SELECT item or table/join/unnest source without colliding with
// SQL clause boundaries (e.g. FROM, WHERE, GROUP, ORDER, HAVING, LIMIT, OFFSET).
func isBareAliasToken(k TokenKind) bool {
	if k == TokIdent || k == TokQuotedIdent {
		return true
	}
	if k == TokOffset || k == TokUnnest {
		return false
	}
	return isUnreservedKeyword(k)
}

func (p *parser) isBareAlias() bool {
	return isBareAliasToken(p.cur.Kind) && !p.isIdentWord("RETURNING") && !p.isIdentWord("FOR") &&
		!p.isIdentWord("UNION") && !p.isIdentWord("INTERSECT") && !p.isIdentWord("EXCEPT")
}

func (p *parser) parseStatement() (Stmt, error) {
	if p.cur.Kind == TokError {
		return nil, fmt.Errorf("%w: %s at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
	}
	if p.cur.Kind == TokEOF {
		return nil, fmt.Errorf("%w: empty SQL statement", ErrSyntax)
	}

	var stmt Stmt
	var err error
	switch p.cur.Kind {
	case TokWith:
		stmt, err = p.parseWithSelect()
	case TokCreate:
		stmt, err = p.parseCreate()
	case TokDrop:
		stmt, err = p.parseDrop()
	case TokShow:
		stmt, err = p.parseShow()
	case TokAlter:
		stmt, err = p.parseAlter()
	case TokTruncate:
		stmt, err = p.parseTruncate()
	case TokBegin, TokCommit, TokRollback:
		return nil, fmt.Errorf("%w: SQL transaction control (%s) is not supported", ErrUnsupportedSQL, strings.ToUpper(p.cur.Raw))
	case TokExplain:
		stmt, err = p.parseExplain()
	case TokSelect:
		var sel *SelectStmt
		if sel, err = p.parseSelect(); err == nil {
			stmt, err = p.parseSetOpTail(sel, false)
		}
	case TokValues:
		stmt, err = p.parseValuesStmt()
	case TokLParen:
		var sel *SelectStmt
		if sel, err = p.parseParenthesizedSelect(0); err == nil {
			stmt, err = p.parseSetOpTail(sel, true)
		}
	case TokInsert:
		stmt, err = p.parseInsert()
	case TokUpdate:
		stmt, err = p.parseUpdate()
	case TokDelete:
		stmt, err = p.parseDelete()
	case TokSet:
		stmt, err = p.parseSet()
	default:
		if p.isIdentWord("TABLE") {
			var sel *SelectStmt
			if sel, err = p.parseTableShorthand(); err == nil {
				stmt, err = p.parseSetOpTail(sel, false)
			}
		} else if p.isIdentWord("REINDEX") {
			stmt, err = p.parseReindex()
		} else if p.isIdentWord("PREPARE") {
			stmt, err = p.parsePrepare()
		} else if p.isIdentWord("EXECUTE") {
			stmt, err = p.parseExecute()
		} else if p.isIdentWord("DEALLOCATE") {
			stmt, err = p.parseDeallocate()
		} else if p.isMaintenanceStart() {
			stmt, err = p.parseMaintenance()
		} else if p.isIdentWord("GRANT") || p.isIdentWord("REVOKE") {
			stmt, err = p.parseGrantRevoke()
		} else if p.isIdentWord("COMMENT") {
			stmt, err = p.parseCommentOn()
		} else if p.isIdentWord("REFRESH") {
			stmt, err = p.parseRefreshMaterializedView()
		} else {
			return nil, fmt.Errorf("%w: unexpected statement starting with %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
		}
	}
	if err != nil {
		return nil, err
	}

	// Allow at most one trailing semicolon; reject multi-statement batches fail-closed.
	if p.cur.Kind == TokSemicolon {
		p.advance()
		if p.cur.Kind != TokEOF {
			return nil, fmt.Errorf("%w: multi-statement SQL batches are not supported", ErrUnsupportedSQL)
		}
	}
	if p.cur.Kind == TokError {
		return nil, fmt.Errorf("%w: %s at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
	}
	if p.cur.Kind != TokEOF {
		return nil, fmt.Errorf("%w: unexpected trailing token %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
	}
	return stmt, nil
}

func (p *parser) parseExplain() (Stmt, error) {
	if _, err := p.expect(TokExplain); err != nil {
		return nil, err
	}
	var opts *ExplainOptions
	if p.cur.Kind == TokLParen && !p.isPeekQueryStart() && !p.isPeekValuesQuery() && p.peekToken().Kind != TokLParen {
		p.advance()
		if p.cur.Kind == TokRParen {
			return nil, fmt.Errorf("%w: EXPLAIN option list cannot be empty", ErrSyntax)
		}
		opts = &ExplainOptions{}
		for {
			if p.cur.Kind != TokIdent {
				return nil, fmt.Errorf("%w: expected EXPLAIN option name, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
			}
			optName := strings.ToUpper(p.cur.Raw)
			optPos := p.cur.Pos
			p.advance()

			switch optName {
			case "FORMAT":
				var formatVal string
				switch p.cur.Kind {
				case TokIdent:
					formatVal = strings.ToUpper(p.cur.Raw)
					p.advance()
				case TokString:
					formatVal = strings.ToUpper(unescapeSQLQuote(p.cur.Raw, '\''))
					p.advance()
				default:
					return nil, fmt.Errorf("%w: expected FORMAT value (TEXT, JSON, XML, YAML), got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
				}
				switch formatVal {
				case "TEXT", "JSON":
					opts.Format = formatVal
				case "XML", "YAML":
					return nil, fmt.Errorf("%w: EXPLAIN FORMAT %s is not supported (only TEXT and JSON are supported)", ErrUnsupportedSQL, formatVal)
				default:
					return nil, fmt.Errorf("%w: unsupported EXPLAIN FORMAT %q", ErrSyntax, formatVal)
				}
			case "COSTS", "ANALYZE", "ANALYSE", "VERBOSE", "BUFFERS", "TIMING", "SUMMARY", "SETTINGS", "WAL", "MEMORY":
				val := true
				if p.cur.Kind != TokComma && p.cur.Kind != TokRParen {
					parsed, ok := p.parseExplainBool()
					if !ok {
						return nil, fmt.Errorf("%w: invalid boolean value %q for EXPLAIN option %s at offset %d", ErrSyntax, p.cur.Raw, optName, p.cur.Pos)
					}
					val = parsed
				}
				switch optName {
				case "COSTS":
					v := val
					opts.Costs = &v
				case "ANALYZE", "ANALYSE":
					opts.Analyze = val
				case "VERBOSE":
					opts.Verbose = val
				case "BUFFERS":
					opts.Buffers = val
				case "TIMING":
					v := val
					opts.Timing = &v
				case "SUMMARY":
					v := val
					opts.Summary = &v
				case "SETTINGS":
					opts.Settings = val
				case "WAL":
					opts.WAL = val
				case "MEMORY":
					opts.Memory = val
				}
			default:
				return nil, fmt.Errorf("%w: unsupported EXPLAIN option %q at offset %d", ErrUnsupportedSQL, optName, optPos)
			}

			if p.cur.Kind == TokComma {
				p.advance()
				continue
			}
			break
		}
		if _, err := p.expect(TokRParen); err != nil {
			return nil, err
		}
	} else {
		// Legacy unparenthesized PostgreSQL syntax: EXPLAIN [ANALYZE] [VERBOSE] <stmt>.
		for p.isIdentWord("ANALYZE") || p.isIdentWord("ANALYSE") || p.isIdentWord("VERBOSE") {
			if opts == nil {
				opts = &ExplainOptions{}
			}
			if p.isIdentWord("VERBOSE") {
				opts.Verbose = true
			} else {
				opts.Analyze = true
			}
			p.advance()
		}
	}

	switch p.cur.Kind {
	case TokInsert, TokUpdate, TokDelete:
		return p.parseExplainDML(opts)
	}
	if opts != nil && opts.Format == "JSON" {
		return nil, fmt.Errorf("%w: EXPLAIN FORMAT JSON is not supported (only TEXT is supported)", ErrUnsupportedSQL)
	}

	var sel *SelectStmt
	var err error
	switch p.cur.Kind {
	case TokSelect:
		if sel, err = p.parseSelect(); err == nil {
			sel, err = p.parseSetOpTail(sel, false)
		}
	case TokValues:
		sel, err = p.parseValuesStmt()
	case TokWith:
		sel, err = p.parseWithSelect()
	case TokLParen:
		if sel, err = p.parseParenthesizedSelect(0); err == nil {
			sel, err = p.parseSetOpTail(sel, true)
		}
	default:
		if p.isIdentWord("TABLE") {
			if sel, err = p.parseTableShorthand(); err == nil {
				sel, err = p.parseSetOpTail(sel, false)
			}
		} else {
			return nil, fmt.Errorf("%w: EXPLAIN only supports SELECT, INSERT, UPDATE, and DELETE statements", ErrUnsupportedSQL)
		}
	}
	if err != nil {
		return nil, err
	}
	sel.Explain = true
	sel.ExplainOpts = opts
	return sel, nil
}

func (p *parser) parseExplainBool() (bool, bool) {
	switch p.cur.Kind {
	case TokTrue, TokOn:
		p.advance()
		return true, true
	case TokFalse:
		p.advance()
		return false, true
	case TokIdent:
		switch strings.ToUpper(p.cur.Raw) {
		case "ON", "TRUE":
			p.advance()
			return true, true
		case "OFF", "FALSE":
			p.advance()
			return false, true
		}
	case TokInt:
		switch p.cur.Raw {
		case "1":
			p.advance()
			return true, true
		case "0":
			p.advance()
			return false, true
		}
	case TokString:
		switch strings.ToUpper(unescapeSQLQuote(p.cur.Raw, '\'')) {
		case "ON", "TRUE", "1":
			p.advance()
			return true, true
		case "OFF", "FALSE", "0":
			p.advance()
			return false, true
		}
	}
	return false, false
}

func (p *parser) parseWithSelect() (*SelectStmt, error) {
	sel, mainParen, err := p.parseWithSelectNoSetOp()
	if err != nil {
		return nil, err
	}
	return p.parseSetOpTail(sel, mainParen)
}

func (p *parser) parseWithSelectNoSetOp() (*SelectStmt, bool, error) {
	if _, err := p.expect(TokWith); err != nil {
		return nil, false, err
	}
	recursive := p.cur.Kind == TokRecursive
	if recursive {
		p.advance()
	}
	var ctes []*CTEDef
	seen := make(map[string]struct{}, 4)
	for {
		name, err := p.expectIdent()
		if err != nil {
			return nil, false, err
		}
		if _, dup := seen[name]; dup {
			return nil, false, fmt.Errorf("%w: duplicate CTE name %q", ErrSyntax, name)
		}
		seen[name] = struct{}{}
		cte := &CTEDef{Name: name}
		if p.cur.Kind == TokLParen {
			p.advance()
			if p.cur.Kind == TokRParen {
				return nil, false, fmt.Errorf("%w: CTE %q column list cannot be empty", ErrSyntax, name)
			}
			for {
				colName, err := p.expectIdent()
				if err != nil {
					return nil, false, err
				}
				cte.Columns = append(cte.Columns, colName)
				if p.cur.Kind != TokComma {
					break
				}
				p.advance()
			}
			if _, err := p.expect(TokRParen); err != nil {
				return nil, false, err
			}
		}
		if _, err := p.expect(TokAs); err != nil {
			return nil, false, err
		}
		if _, err := p.expect(TokLParen); err != nil {
			return nil, false, err
		}
		var sub *SelectStmt
		if recursive {
			sub, err = p.parseRecursiveCTEBody(cte)
		} else {
			sub, err = p.parseQueryWithSetOps()
		}
		if err != nil {
			return nil, false, err
		}
		if _, err := p.expect(TokRParen); err != nil {
			return nil, false, err
		}
		if p.isIdentWord("SEARCH") || p.isIdentWord("CYCLE") {
			return nil, false, fmt.Errorf("%w: WITH RECURSIVE SEARCH/CYCLE clauses are not supported", ErrUnsupportedSQL)
		}
		cte.Query = sub
		ctes = append(ctes, cte)
		if p.cur.Kind != TokComma {
			break
		}
		p.advance()
	}
	var sel *SelectStmt
	var err error
	mainParen := false
	if p.cur.Kind == TokLParen {
		mainParen = true
		sel, err = p.parseParenthesizedSelect(0)
	} else if p.cur.Kind == TokValues {
		sel, err = p.parseValuesSource()
	} else if p.isIdentWord("TABLE") {
		sel, err = p.parseTableShorthand()
	} else {
		sel, err = p.parseSelect()
	}
	if err != nil {
		return nil, false, err
	}
	if len(sel.With) > 0 {
		sel.With = append(ctes, sel.With...)
	} else {
		sel.With = ctes
	}
	sel.HasExtended = true
	sel.NumParam = p.maxParamIdx
	return sel, mainParen, nil
}

func (p *parser) isQueryStart() bool {
	return p.cur.Kind == TokSelect || p.cur.Kind == TokWith || p.cur.Kind == TokValues || p.isIdentWord("TABLE")
}

func (p *parser) isPeekQueryStart() bool {
	pk := p.peekToken()
	return pk.Kind == TokSelect || pk.Kind == TokWith || (pk.Kind == TokIdent && strings.EqualFold(pk.Raw, "TABLE"))
}

func (p *parser) parseSubquerySelect() (*SelectStmt, error) {
	if p.cur.Kind == TokLParen {
		return p.parseParenthesizedSelect(0)
	}
	if p.cur.Kind == TokWith {
		sel, _, err := p.parseWithSelectNoSetOp()
		return sel, err
	}
	if p.cur.Kind == TokValues {
		return p.parseValuesSource()
	}
	if p.isIdentWord("TABLE") {
		return p.parseTableShorthand()
	}
	return p.parseSelect()
}

const maxParenthesizedSelectDepth = 64

func (p *parser) parseParenthesizedSelect(depth int) (*SelectStmt, error) {
	if depth >= maxParenthesizedSelectDepth {
		return nil, fmt.Errorf("%w: parenthesized SELECT nesting depth exceeds %d", ErrSyntax, maxParenthesizedSelectDepth)
	}
	if _, err := p.expect(TokLParen); err != nil {
		return nil, err
	}
	var inner *SelectStmt
	var err error
	innerParen := false
	switch p.cur.Kind {
	case TokSelect:
		inner, err = p.parseSelect()
	case TokWith:
		inner, err = p.parseWithSelect()
	case TokValues:
		inner, err = p.parseValuesStmt()
	case TokLParen:
		innerParen = true
		inner, err = p.parseParenthesizedSelect(depth + 1)
	default:
		if p.isIdentWord("TABLE") {
			inner, err = p.parseTableShorthand()
		} else {
			return nil, fmt.Errorf("%w: expected SELECT inside parenthesized query at offset %d", ErrSyntax, p.cur.Pos)
		}
	}
	if err != nil {
		return nil, err
	}
	inner, err = p.parseSetOpTail(inner, innerParen)
	if err != nil {
		return nil, err
	}
	if _, err := p.expect(TokRParen); err != nil {
		return nil, err
	}
	orderBy, err := p.parseOrderByClause()
	if err != nil {
		return nil, err
	}
	limit, offset, err := p.parseLimitOffsetClauses()
	if err != nil {
		return nil, err
	}
	locking, err := p.parseLockingClause()
	if err != nil {
		return nil, err
	}
	if len(orderBy) == 0 && limit == nil && offset == nil && locking == nil {
		return inner, nil
	}
	if inner.Values != nil || inner.setOp != nil || inner.Limit != nil || inner.Offset != nil || (len(inner.OrderBy) > 0 && len(orderBy) > 0) {
		return &SelectStmt{
			Select:      []SelectItem{{Star: true}},
			From:        TableRef{Subquery: inner, Alias: "__paren_subq"},
			OrderBy:     orderBy,
			Limit:       limit,
			Offset:      offset,
			Locking:     locking,
			HasExtended: true,
			NumParam:    p.maxParamIdx,
		}, nil
	}
	if len(orderBy) > 0 {
		inner.OrderBy = orderBy
	}
	if limit != nil {
		inner.Limit = limit
	}
	if offset != nil {
		inner.Offset = offset
	}
	if locking != nil {
		inner.Locking = locking
	}
	if !inner.HasExtended {
		inner.HasExtended = selectExprsNeedExtended(inner)
	}
	inner.NumParam = p.maxParamIdx
	return inner, nil
}

func (p *parser) parseTableShorthand() (*SelectStmt, error) {
	if !p.isIdentWord("TABLE") {
		return nil, fmt.Errorf("%w: expected TABLE, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
	}
	p.advance() // consume TABLE
	table, err := p.parseTableName()
	if err != nil {
		return nil, err
	}
	orderBy, err := p.parseOrderByClause()
	if err != nil {
		return nil, err
	}
	limit, offset, err := p.parseLimitOffsetClauses()
	if err != nil {
		return nil, err
	}
	locking, err := p.parseLockingClause()
	if err != nil {
		return nil, err
	}
	stmt := &SelectStmt{
		Select:   []SelectItem{{Star: true}},
		From:     TableRef{Name: table},
		OrderBy:  orderBy,
		Limit:    limit,
		Offset:   offset,
		Locking:  locking,
		NumParam: p.maxParamIdx,
	}
	stmt.HasExtended = selectExprsNeedExtended(stmt)
	return stmt, nil
}

// parseTableName parses an optional schema-qualified table or view name
// ([schema.]name). Case-insensitive "public." is normalized to the bare table
// name to match PostgreSQL default search_path = public; other schemas are
// preserved as "schema.name".
func (p *parser) parseTableName() (string, error) {
	first, err := p.expectIdent()
	if err != nil {
		return "", err
	}
	if p.cur.Kind != TokDot {
		return first, nil
	}
	p.advance() // consume "."
	second, err := p.expectIdent()
	if err != nil {
		return "", err
	}
	if first == "" || second == "" {
		return "", fmt.Errorf("%w: schema-qualified table name cannot have empty parts", ErrSyntax)
	}
	if strings.EqualFold(first, "public") {
		return second, nil
	}
	return first + "." + second, nil
}

func bareTableQualifier(tableName string) string {
	if dot := strings.LastIndexByte(tableName, '.'); dot >= 0 && dot+1 < len(tableName) {
		return tableName[dot+1:]
	}
	return tableName
}

func (p *parser) parseTableFuncArgs(tableName string) (*TableFunc, error) {
	bare := bareTableQualifier(tableName)
	upper := strings.ToUpper(bare)
	if upper == "JSON_TABLE" {
		return p.parseJSONTable()
	}
	wantMin, wantMax := 2, 4
	switch upper {
	case "GENERATE_SERIES":
	case "UNNEST":
		wantMin, wantMax = 1, maxUnnestArgsW7
	case "PG_INPUT_ERROR_INFO":
		wantMin, wantMax = 2, 2
	case "JSONB_PATH_QUERY", "JSONB_PATH_QUERY_TZ":
		wantMin, wantMax = 2, 4
	case "STRING_TO_TABLE", "REGEXP_SPLIT_TO_TABLE":
		wantMin, wantMax = 2, 3
	case "JSON_TO_RECORD", "JSONB_TO_RECORD", "JSON_TO_RECORDSET", "JSONB_TO_RECORDSET":
		wantMin, wantMax = 1, 1
	case "JSON_ARRAY_ELEMENTS", "JSONB_ARRAY_ELEMENTS",
		"JSON_ARRAY_ELEMENTS_TEXT", "JSONB_ARRAY_ELEMENTS_TEXT",
		"JSON_EACH", "JSONB_EACH",
		"JSON_EACH_TEXT", "JSONB_EACH_TEXT":
		wantMin, wantMax = 1, 1
	default:
		return nil, fmt.Errorf("%w: unsupported table function %q", ErrUnsupportedSQL, tableName)
	}
	if _, err := p.expect(TokLParen); err != nil {
		return nil, err
	}
	var args []Expr
	if p.cur.Kind != TokRParen {
		for {
			arg, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			args = append(args, arg)
			if p.cur.Kind != TokComma {
				break
			}
			p.advance()
		}
	}
	if _, err := p.expect(TokRParen); err != nil {
		return nil, err
	}
	if len(args) < wantMin || len(args) > wantMax {
		return nil, fmt.Errorf("%w: %s requires %d to %d arguments, got %d", ErrSyntax, strings.ToLower(upper), wantMin, wantMax, len(args))
	}
	tf := &TableFunc{Name: upper, Args: args}
	if (upper == "UNNEST" || upper == "GENERATE_SERIES" || isW6OrdinalityTableFunc(upper) || isW7JSONTableFunc(upper)) && strings.EqualFold(p.cur.Raw, "WITH") && strings.EqualFold(p.peekToken().Raw, "ORDINALITY") {
		p.advance()
		p.advance()
		tf.WithOrdinality = true
	}
	return tf, nil
}

// acceptLateral consumes a LATERAL keyword that precedes a FROM source
// (parenthesized subquery, table function or table name).
func (p *parser) acceptLateral() bool {
	if p.cur.Kind != TokIdent || !strings.EqualFold(p.cur.Raw, "LATERAL") {
		return false
	}
	saved := *p
	p.advance()
	afterLateral := *p
	isName := func(k TokenKind) bool {
		return k == TokIdent || k == TokQuotedIdent || k == TokUnnest
	}
	ok := p.cur.Kind == TokLParen
	if !ok && isName(p.cur.Kind) {
		if p.peekToken().Kind == TokDot { // schema.func(
			p.advance()
			p.advance()
			ok = isName(p.cur.Kind) && p.peekToken().Kind == TokLParen
		} else {
			ok = p.peekToken().Kind == TokLParen
		}
	}
	if !ok {
		*p = saved
		return false
	}
	*p = afterLateral
	return true
}

// unnestIsTableFunc reports whether the UNNEST at the cursor is the
// PostgreSQL table function unnest(<expr>) rather than the legacy
// UNNEST(<column path>) clause.
func (p *parser) unnestIsTableFunc() bool {
	saved := *p
	defer func() { *p = saved }()
	p.advance() // UNNEST
	if p.cur.Kind != TokLParen {
		return false
	}
	p.advance()
	switch p.cur.Kind {
	case TokIdent:
		if strings.EqualFold(p.cur.Raw, "ARRAY") && p.peekToken().Kind == TokLBracket {
			return true
		}
		return p.peekToken().Kind == TokLParen
	case TokQuotedIdent:
		return false
	default:
		if isUnreservedKeyword(p.cur.Kind) {
			if strings.EqualFold(p.cur.Raw, "ARRAY") && p.peekToken().Kind == TokLBracket {
				return true
			}
			return p.peekToken().Kind == TokLParen
		}
	}
	return true
}

func (p *parser) parseOptionalColumnAliases() ([]string, error) {
	if p.cur.Kind != TokLParen {
		return nil, nil
	}
	p.advance()
	var cols []string
	for {
		col, err := p.expectIdent()
		if err != nil {
			return nil, err
		}
		cols = append(cols, col)
		if p.cur.Kind != TokComma {
			break
		}
		p.advance()
	}
	if _, err := p.expect(TokRParen); err != nil {
		return nil, err
	}
	return cols, nil
}

func (p *parser) parseCrossJoinTarget() (*JoinClause, error) {
	j := &JoinClause{
		Kind:    query.JoinInner,
		IsCross: true,
	}
	j.Lateral = p.acceptLateral()
	if p.cur.Kind == TokLParen {
		p.advance()
		sub, err := p.parseParenDerivedSource()
		if err != nil {
			return nil, err
		}
		j.Subquery = sub
	} else {
		table, err := p.parseTableName()
		if err != nil {
			return nil, err
		}
		if p.cur.Kind == TokLParen {
			tf, err := p.parseTableFuncArgs(table)
			if err != nil {
				return nil, err
			}
			j.TableFunc = tf
		} else {
			j.Table = table
			j.Alias = bareTableQualifier(table)
		}
	}
	if j.TableFunc != nil {
		a, cols, err := p.parseTableFuncAliasAndCols(j.TableFunc)
		if err != nil {
			return nil, err
		}
		j.Alias = a
		j.ColumnAliases = cols
	} else if p.cur.Kind == TokAs {
		p.advance()
		a, err := p.expectIdent()
		if err != nil {
			return nil, err
		}
		j.Alias = a
		if j.Subquery != nil {
			cols, err := p.parseOptionalColumnAliases()
			if err != nil {
				return nil, err
			}
			j.ColumnAliases = cols
		}
	} else if p.isBareAlias() {
		a, err := p.expectIdent()
		if err != nil {
			return nil, err
		}
		j.Alias = a
		if j.Subquery != nil {
			cols, err := p.parseOptionalColumnAliases()
			if err != nil {
				return nil, err
			}
			j.ColumnAliases = cols
		}
	}
	return j, nil
}

func (p *parser) parseSelect() (*SelectStmt, error) {
	if _, err := p.expect(TokSelect); err != nil {
		return nil, err
	}
	stmt := &SelectStmt{}
	savedQualStarOK, savedQualStar := p.qualStarOK, p.qualStar
	p.qualStarOK, p.qualStar = false, nil
	defer func() { p.qualStarOK, p.qualStar = savedQualStarOK, savedQualStar }()

	if p.cur.Kind == TokDistinct {
		stmt.Distinct = true
		p.advance()
	}

	// Parse SELECT list.
	for {
		var item SelectItem
		if p.cur.Kind == TokStar {
			item.Star = true
			p.advance()
		} else {
			p.qualStarOK, p.qualStar = true, nil
			expr, err := p.parseExpr()
			qualStar := p.qualStar
			p.qualStarOK, p.qualStar = false, nil
			if err != nil {
				return nil, err
			}
			if qualStar != nil {
				item, err = p.finishQualifiedStarItem(expr, qualStar)
				if err != nil {
					return nil, err
				}
				stmt.Select = append(stmt.Select, item)
				if p.cur.Kind != TokComma {
					break
				}
				p.advance()
				continue
			}
			item.Expr = expr
			if p.cur.Kind == TokAs {
				p.advance()
				alias, err := p.parseAliasLabel()
				if err != nil {
					return nil, err
				}
				item.Alias = alias
			} else if p.isBareAlias() {
				alias, err := p.expectIdent()
				if err != nil {
					return nil, err
				}
				item.Alias = alias
			}
		}
		stmt.Select = append(stmt.Select, item)
		if p.cur.Kind != TokComma {
			break
		}
		p.advance()
	}

	// Optional FROM clause (omitted for literal SELECT).
	if p.cur.Kind == TokFrom {
		p.advance()
		joinGroup := false
		stmt.From.Lateral = p.acceptLateral()
		if p.cur.Kind == TokLParen && p.parenFromIsJoinGroup() {
			if stmt.From.Lateral {
				return nil, fmt.Errorf("%w: LATERAL before a parenthesized join group", ErrUnsupportedSQL)
			}
			// FROM (a JOIN b ON ...) [JOIN c ON ...]: flatten left-associatively.
			if err := p.parseFromJoinGroup(stmt, 0); err != nil {
				return nil, err
			}
			joinGroup = true
		} else if p.cur.Kind == TokLParen {
			p.advance()
			sub, err := p.parseParenDerivedSource()
			if err != nil {
				return nil, err
			}
			stmt.From.Subquery = sub
			stmt.HasExtended = true
		} else {
			tableName, err := p.parseTableName()
			if err != nil {
				return nil, err
			}
			if p.cur.Kind == TokLParen {
				tf, err := p.parseTableFuncArgs(tableName)
				if err != nil {
					return nil, err
				}
				stmt.From.TableFunc = tf
				stmt.HasExtended = true
			} else {
				stmt.From.Name = tableName
			}
		}
		if joinGroup {
			// A parenthesized join group cannot take an alias.
		} else if stmt.From.TableFunc != nil {
			a, cols, err := p.parseTableFuncAliasAndCols(stmt.From.TableFunc)
			if err != nil {
				return nil, err
			}
			stmt.From.Alias = a
			stmt.From.ColumnAliases = cols
		} else if p.cur.Kind == TokAs {
			p.advance()
			alias, err := p.expectIdent()
			if err != nil {
				return nil, err
			}
			stmt.From.Alias = alias
			if stmt.From.Subquery != nil {
				cols, err := p.parseOptionalColumnAliases()
				if err != nil {
					return nil, err
				}
				stmt.From.ColumnAliases = cols
			}
		} else if p.isBareAlias() {
			alias, err := p.expectIdent()
			if err != nil {
				return nil, err
			}
			stmt.From.Alias = alias
			if stmt.From.Subquery != nil {
				cols, err := p.parseOptionalColumnAliases()
				if err != nil {
					return nil, err
				}
				stmt.From.ColumnAliases = cols
			}
		}
		if stmt.From.Alias == "" && strings.Contains(stmt.From.Name, ".") {
			stmt.From.Alias = bareTableQualifier(stmt.From.Name)
		}

		// Optional UNNEST and/or JOIN clauses.
		hasCommaJoin := false
		for {
			switch p.cur.Kind {
			case TokComma:
				hasCommaJoin = true
				p.advance()
				if p.cur.Kind == TokUnnest && !p.unnestIsTableFunc() {
					u, err := p.parseUnnest()
					if err != nil {
						return nil, err
					}
					if stmt.Unnest != nil {
						return nil, fmt.Errorf("%w: multiple UNNEST clauses are not supported", ErrUnsupportedSQL)
					}
					u.AfterJoin = stmt.Join != nil
					if postJoinUnnestNeedsExtended(stmt, u) {
						stmt.HasExtended = true
					}
					stmt.Unnest = u
					continue
				}
				j, err := p.parseCrossJoinTarget()
				if err != nil {
					return nil, err
				}
				stmt.HasExtended = true
				if stmt.Join == nil {
					stmt.Join = j
				} else {
					stmt.ExtraJoins = append(stmt.ExtraJoins, j)
				}

			case TokCross:
				p.advance()
				if _, err := p.expect(TokJoin); err != nil {
					return nil, err
				}
				if p.cur.Kind == TokUnnest && !p.unnestIsTableFunc() {
					u, err := p.parseUnnest()
					if err != nil {
						return nil, err
					}
					if stmt.Unnest != nil {
						return nil, fmt.Errorf("%w: multiple UNNEST clauses are not supported", ErrUnsupportedSQL)
					}
					u.AfterJoin = stmt.Join != nil
					if postJoinUnnestNeedsExtended(stmt, u) {
						stmt.HasExtended = true
					}
					stmt.Unnest = u
					continue
				}
				j, err := p.parseCrossJoinTarget()
				if err != nil {
					return nil, err
				}
				stmt.HasExtended = true
				if stmt.Join == nil {
					stmt.Join = j
				} else {
					stmt.ExtraJoins = append(stmt.ExtraJoins, j)
				}

			case TokUnnest:
				u, err := p.parseUnnest()
				if err != nil {
					return nil, err
				}
				if stmt.Unnest != nil {
					return nil, fmt.Errorf("%w: multiple UNNEST clauses are not supported", ErrUnsupportedSQL)
				}
				u.AfterJoin = stmt.Join != nil
				if postJoinUnnestNeedsExtended(stmt, u) {
					stmt.HasExtended = true
				}
				stmt.Unnest = u

			case TokInner, TokLeft, TokRight, TokFull, TokJoin:
				if hasCommaJoin {
					// JOIN binds tighter than ",", so "a, b JOIN c ON ..." is a, (b JOIN c);
					// that shape is not representable as a left-deep chain.
					return nil, fmt.Errorf("%w: JOIN ... ON after a comma-separated FROM item is not supported", ErrUnsupportedSQL)
				}
				j, err := p.parseJoin()
				if err != nil {
					return nil, err
				}
				appendOnJoin(stmt, j)

			default:
				goto afterFrom
			}
		}
	} else {
		stmt.HasExtended = true
		for _, item := range stmt.Select {
			if q, ok := starQualifier(item); ok {
				return nil, missingFromClauseEntryError(q)
			}
			if item.Star {
				return nil, fmt.Errorf("%w: SELECT * requires a FROM clause", ErrSyntax)
			}
		}
	}

afterFrom:
	// WHERE
	if p.cur.Kind == TokWhere {
		p.advance()
		whereExpr, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		stmt.Where = whereExpr
	}

	// GROUP BY
	if p.cur.Kind == TokGroup {
		p.advance()
		if _, err := p.expect(TokBy); err != nil {
			return nil, err
		}
		for {
			e, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			stmt.GroupBy = append(stmt.GroupBy, e)
			if p.cur.Kind != TokComma {
				break
			}
			p.advance()
		}
	}

	// HAVING
	if p.cur.Kind == TokHaving {
		p.advance()
		h, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		stmt.Having = h
	}

	// ORDER BY
	orderBy, err := p.parseOrderByClause()
	if err != nil {
		return nil, err
	}
	stmt.OrderBy = orderBy

	// LIMIT / OFFSET (allow either order, at most one of each)
	limit, offset, err := p.parseLimitOffsetClauses()
	if err != nil {
		return nil, err
	}
	stmt.Limit = limit
	stmt.Offset = offset

	// Optional row-locking clause: FOR [NO KEY] UPDATE | FOR [KEY] SHARE [OF ...] [NOWAIT | SKIP LOCKED]
	locking, err := p.parseLockingClause()
	if err != nil {
		return nil, err
	}
	stmt.Locking = locking

	if stmt.Where != nil && exprContainsWindow(stmt.Where) {
		return nil, fmt.Errorf("%w: window functions are not allowed in WHERE", ErrUnsupportedSQL)
	}
	for _, ge := range stmt.GroupBy {
		if exprContainsWindow(ge) {
			return nil, fmt.Errorf("%w: window functions are not allowed in GROUP BY", ErrUnsupportedSQL)
		}
	}
	if stmt.Having != nil && exprContainsWindow(stmt.Having) {
		return nil, fmt.Errorf("%w: window functions are not allowed in HAVING", ErrUnsupportedSQL)
	}
	if !stmt.HasExtended {
		stmt.HasExtended = selectExprsNeedExtended(stmt)
	}

	stmt.NumParam = p.maxParamIdx
	return stmt, nil
}

func (p *parser) parseOrderByClause() ([]OrderByItem, error) {
	if p.cur.Kind != TokOrder {
		return nil, nil
	}
	p.advance()
	if _, err := p.expect(TokBy); err != nil {
		return nil, err
	}
	var items []OrderByItem
	for {
		e, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		item := OrderByItem{Expr: e}
		if p.cur.Kind == TokAsc {
			p.advance()
		} else if p.cur.Kind == TokDesc {
			item.Desc = true
			p.advance()
		}
		if p.cur.Kind == TokNulls {
			p.advance()
			item.HasNullsOrder = true
			switch p.cur.Kind {
			case TokFirst:
				item.NullsLast = false
				p.advance()
			case TokLast:
				item.NullsLast = true
				p.advance()
			default:
				return nil, fmt.Errorf("%w: expected FIRST or LAST after NULLS at offset %d", ErrSyntax, p.cur.Pos)
			}
		}
		items = append(items, item)
		if p.cur.Kind != TokComma {
			break
		}
		p.advance()
	}
	return items, nil
}

func (p *parser) parseLimitOffsetClauses() (limit Expr, offset Expr, err error) {
	for p.cur.Kind == TokLimit || p.cur.Kind == TokOffset {
		if p.cur.Kind == TokLimit {
			if limit != nil {
				return nil, nil, fmt.Errorf("%w: duplicate LIMIT clause at offset %d", ErrSyntax, p.cur.Pos)
			}
			p.advance()
			e, err := p.parsePostfixCast()
			if err != nil {
				return nil, nil, err
			}
			limit = e
		} else {
			if offset != nil {
				return nil, nil, fmt.Errorf("%w: duplicate OFFSET clause at offset %d", ErrSyntax, p.cur.Pos)
			}
			p.advance()
			e, err := p.parsePostfixCast()
			if err != nil {
				return nil, nil, err
			}
			offset = e
		}
	}
	return limit, offset, nil
}

func (p *parser) parseLockingClause() (*SelectLockingClause, error) {
	if !p.isIdentWord("FOR") {
		return nil, nil
	}
	p.advance() // consume FOR
	var mode RowLockMode
	switch {
	case p.cur.Kind == TokUpdate:
		p.advance()
		mode = RowLockUpdate
	case p.isIdentWord("NO"):
		p.advance()
		if !p.isIdentWord("KEY") {
			return nil, fmt.Errorf("%w: expected KEY after FOR NO at offset %d", ErrSyntax, p.cur.Pos)
		}
		p.advance()
		if _, err := p.expect(TokUpdate); err != nil {
			return nil, err
		}
		mode = RowLockNoKeyUpdate
	case p.isIdentWord("SHARE"):
		p.advance()
		mode = RowLockShare
	case p.isIdentWord("KEY"):
		p.advance()
		if !p.isIdentWord("SHARE") {
			return nil, fmt.Errorf("%w: expected SHARE after FOR KEY at offset %d", ErrSyntax, p.cur.Pos)
		}
		p.advance()
		mode = RowLockKeyShare
	default:
		return nil, fmt.Errorf("%w: expected UPDATE, NO KEY UPDATE, SHARE, or KEY SHARE after FOR at offset %d", ErrSyntax, p.cur.Pos)
	}

	clause := &SelectLockingClause{Mode: mode}

	if p.isIdentWord("OF") {
		p.advance()
		for {
			tbl, err := p.parseTableName()
			if err != nil {
				return nil, err
			}
			clause.Tables = append(clause.Tables, tbl)
			if p.cur.Kind != TokComma {
				break
			}
			p.advance()
		}
	}

	if p.isIdentWord("NOWAIT") {
		p.advance()
		clause.Wait = RowLockNoWait
	} else if p.isIdentWord("SKIP") {
		p.advance()
		if !p.isIdentWord("LOCKED") {
			return nil, fmt.Errorf("%w: expected LOCKED after SKIP at offset %d", ErrSyntax, p.cur.Pos)
		}
		p.advance()
		clause.Wait = RowLockSkipLocked
	}

	return clause, nil
}

func (p *parser) parseUnnest() (*UnnestClause, error) {
	if _, err := p.expect(TokUnnest); err != nil {
		return nil, err
	}
	if _, err := p.expect(TokLParen); err != nil {
		return nil, err
	}
	pathExpr, err := p.parseIdentPath()
	if err != nil {
		return nil, err
	}
	if _, err := p.expect(TokRParen); err != nil {
		return nil, err
	}
	alias := pathExpr.Path()
	if p.cur.Kind == TokAs {
		p.advance()
		a, err := p.expectIdent()
		if err != nil {
			return nil, err
		}
		alias = a
	} else if p.isBareAlias() {
		a, err := p.expectIdent()
		if err != nil {
			return nil, err
		}
		alias = a
	}
	return &UnnestClause{
		Path:  pathExpr.Path(),
		Alias: alias,
	}, nil
}

func (p *parser) parseJoin() (*JoinClause, error) {
	kind := query.JoinInner
	isRight := false
	isFull := false
	switch p.cur.Kind {
	case TokInner:
		p.advance()
		if _, err := p.expect(TokJoin); err != nil {
			return nil, err
		}
	case TokLeft:
		kind = query.JoinLeft
		p.advance()
		if p.cur.Kind == TokOuter {
			p.advance()
		}
		if _, err := p.expect(TokJoin); err != nil {
			return nil, err
		}
	case TokRight:
		isRight = true
		p.advance()
		if p.cur.Kind == TokOuter {
			p.advance()
		}
		if _, err := p.expect(TokJoin); err != nil {
			return nil, err
		}
	case TokFull:
		isFull = true
		p.advance()
		if p.cur.Kind == TokOuter {
			p.advance()
		}
		if _, err := p.expect(TokJoin); err != nil {
			return nil, err
		}
	case TokJoin:
		p.advance()
	default:
		return nil, fmt.Errorf("%w: unexpected join keyword %q", ErrSyntax, p.cur.Raw)
	}

	lateral := p.acceptLateral()
	var table string
	var subquery *SelectStmt
	var tableFunc *TableFunc
	var alias string
	var colAliases []string
	if p.cur.Kind == TokLParen {
		if p.parenFromIsJoinGroup() {
			return nil, fmt.Errorf("%w: parenthesized join groups on the right-hand side of JOIN are not supported", ErrUnsupportedSQL)
		}
		p.advance()
		sub, err := p.parseParenDerivedSource()
		if err != nil {
			return nil, err
		}
		subquery = sub
	} else {
		var err error
		table, err = p.parseTableName()
		if err != nil {
			return nil, err
		}
		if p.cur.Kind == TokLParen {
			tf, err := p.parseTableFuncArgs(table)
			if err != nil {
				return nil, err
			}
			tableFunc = tf
			table = ""
		} else {
			alias = bareTableQualifier(table)
		}
	}
	if tableFunc != nil {
		a, cols, err := p.parseTableFuncAliasAndCols(tableFunc)
		if err != nil {
			return nil, err
		}
		alias = a
		colAliases = cols
	} else if p.cur.Kind == TokAs {
		p.advance()
		a, err := p.expectIdent()
		if err != nil {
			return nil, err
		}
		alias = a
		if subquery != nil {
			cols, err := p.parseOptionalColumnAliases()
			if err != nil {
				return nil, err
			}
			colAliases = cols
		}
	} else if p.isBareAlias() {
		a, err := p.expectIdent()
		if err != nil {
			return nil, err
		}
		alias = a
		if subquery != nil {
			cols, err := p.parseOptionalColumnAliases()
			if err != nil {
				return nil, err
			}
			colAliases = cols
		}
	}
	if subquery != nil && alias == "" {
		return nil, fmt.Errorf("%w: subquery in FROM must have an alias", ErrSyntax)
	}

	if _, err := p.expect(TokOn); err != nil {
		return nil, err
	}
	leftField, rightField, onExpr, err := p.parseJoinOnCondition()
	if err != nil {
		return nil, err
	}
	return &JoinClause{
		Kind:          kind,
		IsRight:       isRight,
		IsFull:        isFull,
		Table:         table,
		Subquery:      subquery,
		TableFunc:     tableFunc,
		Alias:         alias,
		ColumnAliases: colAliases,
		Lateral:       lateral,
		LeftField:     leftField,
		RightField:    rightField,
		OnExpr:        onExpr,
	}, nil
}

// parseJoinOnCondition parses the boolean expression after JOIN ... ON. A
// (possibly parenthesized) single column = column equality is returned as
// left/right field paths so the native lookup and hash-join fast paths still
// apply; any other condition is returned as a general ON expression.
func (p *parser) parseJoinOnCondition() (leftField, rightField string, onExpr Expr, err error) {
	cond, err := p.parseExpr()
	if err != nil {
		return "", "", nil, err
	}
	if exprContainsWindow(cond) {
		return "", "", nil, fmt.Errorf("%w: window functions are not allowed in JOIN conditions", ErrUnsupportedSQL)
	}
	if containsAggregate(cond) {
		return "", "", nil, fmt.Errorf("%w: aggregate functions are not allowed in JOIN conditions", ErrUnsupportedSQL)
	}
	if exprNeedsExtended(cond) {
		return "", "", nil, fmt.Errorf("%w: subqueries in JOIN ON are not supported", ErrUnsupportedSQL)
	}
	if be, ok := cond.(*BinaryExpr); ok && be.Op == query.OpEq {
		l, lok := be.Left.(*IdentExpr)
		r, rok := be.Right.(*IdentExpr)
		if lok && rok {
			return l.Path(), r.Path(), nil, nil
		}
	}
	return "", "", cond, nil
}

func (p *parser) parseInsert() (*InsertStmt, error) {
	if _, err := p.expect(TokInsert); err != nil {
		return nil, err
	}
	if _, err := p.expect(TokInto); err != nil {
		return nil, err
	}
	table, err := p.parseTableName()
	if err != nil {
		return nil, err
	}
	stmt := &InsertStmt{Table: table}

	if p.cur.Kind == TokLParen && !p.isPeekQueryStart() && !p.isPeekValuesQuery() {
		p.advance()
		for {
			colIdent, err := p.parseIdentPath()
			if err != nil {
				return nil, err
			}
			stmt.Columns = append(stmt.Columns, colIdent.Path())
			if p.cur.Kind != TokComma {
				break
			}
			p.advance()
		}
		if _, err := p.expect(TokRParen); err != nil {
			return nil, err
		}
	}

	if p.cur.Kind == TokSelect || p.cur.Kind == TokWith || p.isIdentWord("TABLE") {
		sel, err := p.parseQueryWithSetOps()
		if err != nil {
			return nil, err
		}
		stmt.Select = sel
		oc, err := p.parseOnConflictClause()
		if err != nil {
			return nil, err
		}
		stmt.OnConflict = oc
		ret, err := p.parseReturningClause()
		if err != nil {
			return nil, err
		}
		stmt.Returning = ret
		stmt.NumParam = p.maxParamIdx
		return stmt, nil
	}
	if p.cur.Kind == TokLParen && (p.isPeekQueryStart() || p.isPeekValuesQuery()) {
		sel, err := p.parseParenthesizedSelect(0)
		if err != nil {
			return nil, err
		}
		sel, err = p.parseSetOpTail(sel, true)
		if err != nil {
			return nil, err
		}
		stmt.Select = sel
		oc, err := p.parseOnConflictClause()
		if err != nil {
			return nil, err
		}
		stmt.OnConflict = oc
		ret, err := p.parseReturningClause()
		if err != nil {
			return nil, err
		}
		stmt.Returning = ret
		stmt.NumParam = p.maxParamIdx
		return stmt, nil
	}
	if p.isIdentWord("DEFAULT") && p.peekToken().Kind == TokValues {
		p.advance() // DEFAULT
		p.advance() // VALUES
		stmt.Rows = [][]Expr{{}}
		oc, err := p.parseOnConflictClause()
		if err != nil {
			return nil, err
		}
		stmt.OnConflict = oc
		ret, err := p.parseReturningClause()
		if err != nil {
			return nil, err
		}
		stmt.Returning = ret
		stmt.NumParam = p.maxParamIdx
		return stmt, nil
	}
	if _, err := p.expect(TokValues); err != nil {
		return nil, err
	}
	for {
		if _, err := p.expect(TokLParen); err != nil {
			return nil, err
		}
		row := make([]Expr, 0, len(stmt.Columns))
		for {
			e, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			row = append(row, e)
			if p.cur.Kind != TokComma {
				break
			}
			p.advance()
		}
		if _, err := p.expect(TokRParen); err != nil {
			return nil, err
		}
		if len(stmt.Columns) > 0 && len(row) != len(stmt.Columns) {
			return nil, fmt.Errorf("%w: INSERT values count %d does not match column count %d", ErrSyntax, len(row), len(stmt.Columns))
		}
		stmt.Rows = append(stmt.Rows, row)
		if p.cur.Kind != TokComma {
			break
		}
		p.advance()
	}
	if p.isIdentWord("UNION") {
		sel, err := p.parseInsertValuesUnion(stmt.Rows)
		if err != nil {
			return nil, err
		}
		stmt.Rows = nil
		stmt.Select = sel
	}
	oc, err := p.parseOnConflictClause()
	if err != nil {
		return nil, err
	}
	stmt.OnConflict = oc
	ret, err := p.parseReturningClause()
	if err != nil {
		return nil, err
	}
	stmt.Returning = ret
	stmt.NumParam = p.maxParamIdx
	return stmt, nil
}

func (p *parser) parseOnConflictClause() (*OnConflictClause, error) {
	if p.cur.Kind != TokOn {
		return nil, nil
	}
	p.advance()
	if !p.isIdentWord("CONFLICT") {
		return nil, fmt.Errorf("%w: expected CONFLICT after ON at offset %d", ErrSyntax, p.cur.Pos)
	}
	p.advance()

	clause := &OnConflictClause{}
	if p.cur.Kind == TokOn {
		p.advance()
		if !p.isIdentWord("CONSTRAINT") {
			return nil, fmt.Errorf("%w: expected CONSTRAINT after ON CONFLICT ON at offset %d", ErrSyntax, p.cur.Pos)
		}
		p.advance()
		constraintName, err := p.expectIdent()
		if err != nil {
			return nil, err
		}
		clause.ConstraintName = constraintName
	} else if p.cur.Kind == TokLParen {
		p.advance()
		for {
			colIdent, err := p.parseIdentPath()
			if err != nil {
				return nil, err
			}
			clause.TargetColumns = append(clause.TargetColumns, colIdent.Path())
			if p.cur.Kind != TokComma {
				break
			}
			p.advance()
		}
		if _, err := p.expect(TokRParen); err != nil {
			return nil, err
		}
		if p.cur.Kind == TokWhere {
			p.advance()
			targetWhere, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			clause.TargetWhere = targetWhere
		}
	}

	if !p.isIdentWord("DO") {
		return nil, fmt.Errorf("%w: expected DO in ON CONFLICT clause at offset %d", ErrSyntax, p.cur.Pos)
	}
	p.advance()

	if p.isIdentWord("NOTHING") {
		p.advance()
		clause.Action = OnConflictDoNothing
		return clause, nil
	}
	if p.cur.Kind == TokUpdate {
		p.advance()
		if len(clause.TargetColumns) == 0 && clause.ConstraintName == "" {
			return nil, fmt.Errorf("%w: ON CONFLICT DO UPDATE requires conflict target columns or ON CONSTRAINT", ErrSyntax)
		}
		if _, err := p.expect(TokSet); err != nil {
			return nil, err
		}
		clause.Action = OnConflictDoUpdate
		for {
			colIdent, err := p.parseIdentPath()
			if err != nil {
				return nil, err
			}
			if _, err := p.expect(TokEq); err != nil {
				return nil, err
			}
			val, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			clause.Assignments = append(clause.Assignments, Assignment{
				Column: colIdent.Path(),
				Value:  val,
			})
			if p.cur.Kind != TokComma {
				break
			}
			p.advance()
		}
		if p.cur.Kind == TokWhere {
			p.advance()
			whereExpr, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			clause.Where = whereExpr
		}
		return clause, nil
	}
	return nil, fmt.Errorf("%w: expected NOTHING or UPDATE after ON CONFLICT DO at offset %d", ErrSyntax, p.cur.Pos)
}

func (p *parser) parseDMLTableSourceList() (*TableRef, []*JoinClause, error) {
	sel := &SelectStmt{}
	joinGroup := false
	sel.From.Lateral = p.acceptLateral()
	if p.cur.Kind == TokLParen && p.parenFromIsJoinGroup() {
		if sel.From.Lateral {
			return nil, nil, fmt.Errorf("%w: LATERAL before a parenthesized join group", ErrUnsupportedSQL)
		}
		if err := p.parseFromJoinGroup(sel, 0); err != nil {
			return nil, nil, err
		}
		joinGroup = true
	} else if p.cur.Kind == TokLParen {
		p.advance()
		sub, err := p.parseParenDerivedSource()
		if err != nil {
			return nil, nil, err
		}
		sel.From.Subquery = sub
	} else {
		tableName, err := p.parseTableName()
		if err != nil {
			return nil, nil, err
		}
		if p.cur.Kind == TokLParen {
			tf, err := p.parseTableFuncArgs(tableName)
			if err != nil {
				return nil, nil, err
			}
			sel.From.TableFunc = tf
		} else {
			sel.From.Name = tableName
		}
	}
	if joinGroup {
		// A parenthesized join group cannot take an alias.
	} else if sel.From.TableFunc != nil {
		a, cols, err := p.parseTableFuncAliasAndCols(sel.From.TableFunc)
		if err != nil {
			return nil, nil, err
		}
		sel.From.Alias = a
		sel.From.ColumnAliases = cols
	} else if p.cur.Kind == TokAs {
		p.advance()
		alias, err := p.expectIdent()
		if err != nil {
			return nil, nil, err
		}
		sel.From.Alias = alias
		if sel.From.Subquery != nil {
			cols, err := p.parseOptionalColumnAliases()
			if err != nil {
				return nil, nil, err
			}
			sel.From.ColumnAliases = cols
		}
	} else if p.isBareAlias() {
		alias, err := p.expectIdent()
		if err != nil {
			return nil, nil, err
		}
		sel.From.Alias = alias
		if sel.From.Subquery != nil {
			cols, err := p.parseOptionalColumnAliases()
			if err != nil {
				return nil, nil, err
			}
			sel.From.ColumnAliases = cols
		}
	}
	if sel.From.Alias == "" && strings.Contains(sel.From.Name, ".") {
		sel.From.Alias = bareTableQualifier(sel.From.Name)
	}

	hasCommaJoin := false
	for {
		switch p.cur.Kind {
		case TokComma:
			hasCommaJoin = true
			p.advance()
			j, err := p.parseCrossJoinTarget()
			if err != nil {
				return nil, nil, err
			}
			if sel.Join == nil {
				sel.Join = j
			} else {
				sel.ExtraJoins = append(sel.ExtraJoins, j)
			}

		case TokCross:
			p.advance()
			if _, err := p.expect(TokJoin); err != nil {
				return nil, nil, err
			}
			j, err := p.parseCrossJoinTarget()
			if err != nil {
				return nil, nil, err
			}
			if sel.Join == nil {
				sel.Join = j
			} else {
				sel.ExtraJoins = append(sel.ExtraJoins, j)
			}

		case TokInner, TokLeft, TokRight, TokFull, TokJoin:
			if hasCommaJoin {
				return nil, nil, fmt.Errorf("%w: JOIN ... ON after a comma-separated FROM/USING item is not supported", ErrUnsupportedSQL)
			}
			j, err := p.parseJoin()
			if err != nil {
				return nil, nil, err
			}
			appendOnJoin(sel, j)

		default:
			var joins []*JoinClause
			if sel.Join != nil {
				joins = make([]*JoinClause, 0, 1+len(sel.ExtraJoins))
				joins = append(joins, sel.Join)
				joins = append(joins, sel.ExtraJoins...)
			}
			from := sel.From
			return &from, joins, nil
		}
	}
}

func (p *parser) parseUpdate() (*UpdateStmt, error) {
	if _, err := p.expect(TokUpdate); err != nil {
		return nil, err
	}
	table, err := p.parseTableName()
	if err != nil {
		return nil, err
	}
	var alias string
	if p.cur.Kind == TokAs {
		p.advance()
		a, err := p.expectIdent()
		if err != nil {
			return nil, err
		}
		alias = a
	} else if p.cur.Kind != TokSet && p.isBareAlias() {
		a, err := p.expectIdent()
		if err != nil {
			return nil, err
		}
		alias = a
	}
	if _, err := p.expect(TokSet); err != nil {
		return nil, err
	}
	stmt := &UpdateStmt{Table: table, Alias: alias}
	for {
		colIdent, err := p.parseIdentPath()
		if err != nil {
			return nil, err
		}
		if _, err := p.expect(TokEq); err != nil {
			return nil, err
		}
		val, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		stmt.Assignments = append(stmt.Assignments, Assignment{
			Column: colIdent.Path(),
			Value:  val,
		})
		if p.cur.Kind != TokComma {
			break
		}
		p.advance()
	}
	if p.cur.Kind == TokFrom {
		p.advance()
		fromRef, fromJoins, err := p.parseDMLTableSourceList()
		if err != nil {
			return nil, err
		}
		stmt.From = fromRef
		stmt.FromJoins = fromJoins
	}
	if p.cur.Kind == TokWhere {
		p.advance()
		w, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		stmt.Where = w
	}
	ret, err := p.parseReturningClause()
	if err != nil {
		return nil, err
	}
	stmt.Returning = ret
	stmt.NumParam = p.maxParamIdx
	return stmt, nil
}

func (p *parser) parseDelete() (*DeleteStmt, error) {
	if _, err := p.expect(TokDelete); err != nil {
		return nil, err
	}
	if _, err := p.expect(TokFrom); err != nil {
		return nil, err
	}
	table, err := p.parseTableName()
	if err != nil {
		return nil, err
	}
	var alias string
	if p.cur.Kind == TokAs {
		p.advance()
		a, err := p.expectIdent()
		if err != nil {
			return nil, err
		}
		alias = a
	} else if !p.isIdentWord("USING") && p.isBareAlias() {
		a, err := p.expectIdent()
		if err != nil {
			return nil, err
		}
		alias = a
	}
	stmt := &DeleteStmt{Table: table, Alias: alias}
	if p.isIdentWord("USING") {
		p.advance()
		usingRef, usingJoins, err := p.parseDMLTableSourceList()
		if err != nil {
			return nil, err
		}
		stmt.Using = usingRef
		stmt.UsingJoins = usingJoins
	}
	if p.cur.Kind == TokWhere {
		p.advance()
		w, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		stmt.Where = w
	}
	ret, err := p.parseReturningClause()
	if err != nil {
		return nil, err
	}
	stmt.Returning = ret
	stmt.NumParam = p.maxParamIdx
	return stmt, nil
}

func (p *parser) parseReturningClause() ([]SelectItem, error) {
	if !p.isIdentWord("RETURNING") {
		return nil, nil
	}
	p.advance() // consume RETURNING
	if p.cur.Kind == TokEOF || p.cur.Kind == TokSemicolon {
		return nil, fmt.Errorf("%w: RETURNING clause requires at least one expression or *", ErrSyntax)
	}
	var items []SelectItem
	for {
		var item SelectItem
		if p.cur.Kind == TokStar {
			item.Star = true
			p.advance()
		} else {
			expr, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			item.Expr = expr
			if p.cur.Kind == TokAs {
				p.advance()
				alias, err := p.parseAliasLabel()
				if err != nil {
					return nil, err
				}
				item.Alias = alias
			} else if p.isBareAlias() {
				alias, err := p.expectIdent()
				if err != nil {
					return nil, err
				}
				item.Alias = alias
			}
		}
		items = append(items, item)
		if p.cur.Kind != TokComma {
			break
		}
		p.advance()
	}
	return items, nil
}

// --- Expression Precedence Climbing / Recursive Descent ---

func (p *parser) parseExpr() (Expr, error) {
	return p.parseOr()
}

func (p *parser) parseOr() (Expr, error) {
	left, err := p.parseAnd()
	if err != nil {
		return nil, err
	}
	for p.cur.Kind == TokOr {
		p.advance()
		right, err := p.parseAnd()
		if err != nil {
			return nil, err
		}
		left = &BinaryExpr{Op: query.OpOr, Left: left, Right: right}
	}
	return left, nil
}

func (p *parser) parseAnd() (Expr, error) {
	left, err := p.parseNot()
	if err != nil {
		return nil, err
	}
	for p.cur.Kind == TokAnd {
		p.advance()
		right, err := p.parseNot()
		if err != nil {
			return nil, err
		}
		left = &BinaryExpr{Op: query.OpAnd, Left: left, Right: right}
	}
	return left, nil
}

func (p *parser) parseNot() (Expr, error) {
	if p.cur.Kind == TokNot {
		p.advance()
		if p.cur.Kind == TokExists && p.peekToken().Kind == TokLParen {
			return p.parseExists(true)
		}
		child, err := p.parseNot()
		if err != nil {
			return nil, err
		}
		return &UnaryExpr{Op: query.OpNot, Child: child}, nil
	}
	return p.parseComparison()
}

func (p *parser) parseExists(negated bool) (Expr, error) {
	if _, err := p.expect(TokExists); err != nil {
		return nil, err
	}
	if _, err := p.expect(TokLParen); err != nil {
		return nil, err
	}
	if !p.isQueryStart() {
		return nil, fmt.Errorf("%w: EXISTS requires a SELECT subquery at offset %d", ErrSyntax, p.cur.Pos)
	}
	sub, err := p.parseQueryWithSetOps()
	if err != nil {
		return nil, err
	}
	if _, err := p.expect(TokRParen); err != nil {
		return nil, err
	}
	return &ExistsExpr{Query: sub, Negated: negated}, nil
}

func (p *parser) parseComparison() (Expr, error) {
	left, err := p.parseGenericOp()
	if err != nil {
		return nil, err
	}

	switch p.cur.Kind {
	case TokEq, TokNeq, TokLt, TokLte, TokGt, TokGte:
		var op query.BinaryOp
		switch p.cur.Kind {
		case TokEq:
			op = query.OpEq
		case TokNeq:
			op = query.OpNeq
		case TokLt:
			op = query.OpLt
		case TokLte:
			op = query.OpLte
		case TokGt:
			op = query.OpGt
		case TokGte:
			op = query.OpGte
		}
		p.advance()
		right, err := p.parseGenericOp()
		if err != nil {
			return nil, err
		}
		return &BinaryExpr{Op: op, Left: left, Right: right}, nil

	case TokIs:
		p.advance()
		negated := false
		if p.cur.Kind == TokNot {
			negated = true
			p.advance()
		}
		if p.cur.Kind == TokDistinct {
			p.advance()
			if _, err := p.expect(TokFrom); err != nil {
				return nil, err
			}
			right, err := p.parseGenericOp()
			if err != nil {
				return nil, err
			}
			op := query.OpIsDistinctFrom
			if negated {
				op = query.OpIsNotDistinctFrom
			}
			return &BinaryExpr{Op: op, Left: left, Right: right}, nil
		}
		if p.cur.Kind == TokTrue || p.cur.Kind == TokFalse {
			want := p.cur.Kind == TokTrue
			p.advance()
			op := query.OpIsNotDistinctFrom
			if negated {
				op = query.OpIsDistinctFrom
			}
			coerced := &FuncExpr{Name: "__PG_BOOL_CTX", Args: []Expr{left}}
			return &BinaryExpr{Op: op, Left: coerced, Right: &LiteralExpr{Val: query.BoolValue(want)}}, nil
		}
		if p.cur.Kind == TokIdent && strings.EqualFold(p.cur.Raw, "UNKNOWN") {
			p.advance()
			coerced := &FuncExpr{Name: "__PG_BOOL_CTX", Args: []Expr{left}}
			if negated {
				return &UnaryExpr{Op: query.OpIsNotNull, Child: coerced}, nil
			}
			return &UnaryExpr{Op: query.OpIsNull, Child: coerced}, nil
		}
		if _, err := p.expect(TokNull); err != nil {
			return nil, err
		}
		if negated {
			return &UnaryExpr{Op: query.OpIsNotNull, Child: left}, nil
		}
		return &UnaryExpr{Op: query.OpIsNull, Child: left}, nil

	case TokNot:
		if p.peekToken().Kind == TokNull {
			return left, nil
		}
		p.advance()
		return p.parsePostfixPredicate(left, true)

	case TokIn, TokBetween, TokLike, TokILike:
		return p.parsePostfixPredicate(left, false)
	}

	return left, nil
}

func (p *parser) parsePostfixPredicate(left Expr, negated bool) (Expr, error) {
	switch p.cur.Kind {
	case TokIn:
		p.advance()
		closeTok := TokRParen
		if p.cur.Kind == TokLBracket {
			p.advance()
			closeTok = TokRBracket
		} else if _, err := p.expect(TokLParen); err != nil {
			return nil, err
		}
		if closeTok == TokRParen && p.isQueryStart() {
			sub, err := p.parseQueryWithSetOps()
			if err != nil {
				return nil, err
			}
			if _, err := p.expect(TokRParen); err != nil {
				return nil, err
			}
			return &InSubqueryExpr{Child: left, Query: sub, Negated: negated}, nil
		}
		var list []Expr
		if p.cur.Kind != closeTok {
			for {
				e, err := p.parseExpr()
				if err != nil {
					return nil, err
				}
				list = append(list, e)
				if p.cur.Kind != TokComma {
					break
				}
				p.advance()
			}
		}
		if _, err := p.expect(closeTok); err != nil {
			return nil, err
		}
		return &InExpr{Child: left, List: list, Negated: negated}, nil

	case TokBetween:
		p.advance()
		low, err := p.parseGenericOp()
		if err != nil {
			return nil, err
		}
		if _, err := p.expect(TokAnd); err != nil {
			return nil, err
		}
		high, err := p.parseGenericOp()
		if err != nil {
			return nil, err
		}
		return &BetweenExpr{Child: left, Low: low, High: high, Negated: negated}, nil

	case TokLike, TokILike:
		ci := p.cur.Kind == TokILike
		p.advance()
		pat, err := p.parseGenericOp()
		if err != nil {
			return nil, err
		}
		return &LikeExpr{Child: left, Pattern: pat, CaseInsensitive: ci, Negated: negated}, nil

	default:
		return nil, fmt.Errorf("%w: expected IN, BETWEEN, LIKE, or ILIKE after NOT at offset %d", ErrSyntax, p.cur.Pos)
	}
}

// parseGenericOp parses PostgreSQL's left-associative "(any other operator)"
// precedence tier below +/- and above BETWEEN/IN/LIKE and comparisons:
// bitwise (&, |, #, <<, >>), concat (||), and POSIX regex (~, ~*, !~, !~*).
func (p *parser) parseGenericOp() (Expr, error) {
	left, err := p.parseAdditive()
	if err != nil {
		return nil, err
	}
	for p.cur.Kind == TokAmp || p.cur.Kind == TokPipe || p.cur.Kind == TokHash ||
		p.cur.Kind == TokLShift || p.cur.Kind == TokRShift || p.cur.Kind == TokConcat ||
		p.cur.Kind == TokTilde || p.cur.Kind == TokTildeStar ||
		p.cur.Kind == TokBangTilde || p.cur.Kind == TokBangTildeStar ||
		p.cur.Kind == TokAtAt ||
		p.cur.Kind == TokAtGt || p.cur.Kind == TokLtAt ||
		p.cur.Kind == TokParamQ || p.cur.Kind == TokQPipe || p.cur.Kind == TokQAmp ||
		p.cur.Kind == TokHashMinus {
		var op query.BinaryOp
		switch p.cur.Kind {
		case TokAmp:
			op = query.OpBitAnd
		case TokPipe:
			op = query.OpBitOr
		case TokHash:
			op = query.OpBitXor
		case TokLShift:
			op = query.OpBitShiftLeft
		case TokRShift:
			op = query.OpBitShiftRight
		case TokConcat:
			op = query.OpConcat
		case TokTilde:
			op = query.OpRegexMatch
		case TokTildeStar:
			op = query.OpRegexIMatch
		case TokBangTilde:
			op = query.OpRegexNotMatch
		case TokBangTildeStar:
			op = query.OpRegexNotIMatch
		case TokAtAt:
			op = query.OpTextSearchMatch
		case TokAtGt:
			op = query.OpJSONBContains
		case TokLtAt:
			op = query.OpJSONBContainedBy
		case TokParamQ:
			op = query.OpJSONBExists
		case TokQPipe:
			op = query.OpJSONBExistsAny
		case TokQAmp:
			op = query.OpJSONBExistsAll
		case TokHashMinus:
			op = query.OpJSONBDeletePath
		}
		p.advance()
		right, err := p.parseAdditive()
		if err != nil {
			return nil, err
		}
		left = &BinaryExpr{Op: op, Left: left, Right: right}
	}
	return left, nil
}

func (p *parser) parseAdditive() (Expr, error) {
	left, err := p.parseMultiplicative()
	if err != nil {
		return nil, err
	}
	for p.cur.Kind == TokPlus || p.cur.Kind == TokMinus {
		op := query.OpAdd
		if p.cur.Kind == TokMinus {
			op = query.OpSub
		}
		p.advance()
		right, err := p.parseMultiplicative()
		if err != nil {
			return nil, err
		}
		left = &BinaryExpr{Op: op, Left: left, Right: right}
	}
	return left, nil
}

func (p *parser) parseMultiplicative() (Expr, error) {
	left, err := p.parsePower()
	if err != nil {
		return nil, err
	}
	for p.cur.Kind == TokStar || p.cur.Kind == TokSlash || p.cur.Kind == TokPercent {
		var op query.BinaryOp
		switch p.cur.Kind {
		case TokStar:
			op = query.OpMul
		case TokSlash:
			op = query.OpDiv
		case TokPercent:
			op = query.OpMod
		}
		p.advance()
		right, err := p.parsePower()
		if err != nil {
			return nil, err
		}
		left = &BinaryExpr{Op: op, Left: left, Right: right}
	}
	return left, nil
}

func (p *parser) parsePower() (Expr, error) {
	left, err := p.parseUnary()
	if err != nil {
		return nil, err
	}
	for p.cur.Kind == TokCaret {
		p.advance()
		right, err := p.parseUnary()
		if err != nil {
			return nil, err
		}
		left = &BinaryExpr{Op: query.OpPow, Left: left, Right: right}
	}
	return left, nil
}

func (p *parser) parseUnary() (Expr, error) {
	if p.cur.Kind == TokTilde {
		p.advance()
		// Prefix bitwise NOT (~) belongs to PostgreSQL's generic-operator tier
		// below arithmetic (+, -, *, /, %, ^), so ~1 + 2 parses as ~(1 + 2).
		child, err := p.parseAdditive()
		if err != nil {
			return nil, err
		}
		return &UnaryExpr{Op: query.OpBitNot, Child: child}, nil
	}
	if p.cur.Kind == TokMinus {
		p.advance()
		if p.cur.Kind == TokInt && p.cur.Raw == "9223372036854775808" {
			p.advance()
			expr, err := p.parsePostfixCastTail(&LiteralExpr{Val: query.Int64Value(math.MinInt64)})
			if err != nil {
				return nil, err
			}
			return p.parsePostfixJSONTail(expr)
		}
		child, err := p.parseUnary()
		if err != nil {
			return nil, err
		}
		// Fold negative numeric literals directly.
		if lit, ok := child.(*LiteralExpr); ok {
			if lit.Val.Kind == query.KindInt64 {
				return &LiteralExpr{Val: query.Int64Value(-lit.Val.I64)}, nil
			}
			if lit.Val.Kind == query.KindUint64 {
				return &LiteralExpr{Val: query.Float64Value(-float64(lit.Val.U64))}, nil
			}
			if lit.Val.Kind == query.KindFloat64 {
				return &LiteralExpr{Val: query.Float64Value(-lit.Val.F64)}, nil
			}
		}
		return &UnaryExpr{Op: query.OpNeg, Child: child}, nil
	}
	if p.cur.Kind == TokPlus {
		p.advance()
		return p.parseUnary()
	}
	return p.parsePostfixJSON()
}

func (p *parser) parsePostfixJSON() (Expr, error) {
	expr, err := p.parsePostfixCast()
	if err != nil {
		return nil, err
	}
	return p.parsePostfixJSONTail(expr)
}

func (p *parser) parsePostfixJSONTail(expr Expr) (Expr, error) {
	for p.cur.Kind == TokArrow || p.cur.Kind == TokDoubleArrow {
		asText := p.cur.Kind == TokDoubleArrow
		p.advance()
		keyPos := p.cur.Pos
		keyExpr, err := p.parsePostfixCast()
		if err != nil {
			return nil, err
		}
		seg, err := evalStaticJSONPathKey(keyExpr, keyPos)
		if err != nil {
			return nil, err
		}
		expr = &JSONPathExpr{Target: expr, Path: []string{seg}, AsText: asText}
		for p.isIdentWord("COLLATE") {
			if _, err := p.parseCollateClause(); err != nil {
				return nil, err
			}
		}
	}
	return expr, nil
}

func (p *parser) parsePostfixCast() (Expr, error) {
	expr, err := p.parsePrimary()
	if err != nil {
		return nil, err
	}
	return p.parsePostfixCastTail(expr)
}

func (p *parser) parsePostfixCastTail(expr Expr) (Expr, error) {
	for {
		switch {
		case p.cur.Kind == TokDoubleColon:
			p.advance()
			typeName, err := p.parseCastTypeName()
			if err != nil {
				return nil, err
			}
			expr = &CastExpr{Expr: expr, TargetType: typeName}
		case p.cur.Kind == TokLBracket:
			p.advance()
			idxExpr, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			if _, err := p.expect(TokRBracket); err != nil {
				return nil, err
			}
			expr = &SubscriptExpr{Target: expr, Index: idxExpr}
		case p.isIdentWord("COLLATE"):
			if _, err := p.parseCollateClause(); err != nil {
				return nil, err
			}
		default:
			return expr, nil
		}
	}
}

func evalStaticJSONPathKey(expr Expr, keyPos int) (string, error) {
	val, err := evalStaticJSONKeyValue(expr, keyPos)
	if err != nil {
		return "", err
	}
	if val.Kind != query.KindString {
		return "", fmt.Errorf("%w: JSON path operator requires string key at offset %d", ErrSyntax, keyPos)
	}
	return val.AsString(), nil
}

func evalStaticJSONKeyValue(expr Expr, keyPos int) (query.Value, error) {
	switch n := expr.(type) {
	case *LiteralExpr:
		return n.Val, nil
	case *CastExpr:
		inner, err := evalStaticJSONKeyValue(n.Expr, keyPos)
		if err != nil {
			return query.Value{}, err
		}
		return evalSQLCastExprValue(n.Expr, inner, n.TargetType)
	default:
		return query.Value{}, fmt.Errorf("%w: JSON path operator requires string key at offset %d", ErrSyntax, keyPos)
	}
}

func (p *parser) parsePrimary() (Expr, error) {
	if p.cur.Kind == TokError {
		return nil, fmt.Errorf("%w: %s at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
	}

	switch p.cur.Kind {
	case TokNull:
		p.advance()
		return &LiteralExpr{Val: query.NullValue()}, nil

	case TokTrue:
		p.advance()
		return &LiteralExpr{Val: query.BoolValue(true)}, nil

	case TokFalse:
		p.advance()
		return &LiteralExpr{Val: query.BoolValue(false)}, nil

	case TokInt:
		n, err := strconv.ParseInt(p.cur.Raw, 10, 64)
		if err != nil {
			if u, uerr := strconv.ParseUint(p.cur.Raw, 10, 64); uerr == nil {
				p.advance()
				return &LiteralExpr{Val: query.Uint64Value(u)}, nil
			}
			// Fallback to float64 for huge integers.
			f, ferr := strconv.ParseFloat(p.cur.Raw, 64)
			if ferr != nil {
				return nil, fmt.Errorf("%w: invalid integer %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
			}
			p.advance()
			return &LiteralExpr{Val: query.Float64Value(f)}, nil
		}
		p.advance()
		return &LiteralExpr{Val: query.Int64Value(n)}, nil

	case TokFloat:
		f, err := strconv.ParseFloat(p.cur.Raw, 64)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid float %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
		}
		p.advance()
		return &LiteralExpr{Val: query.Float64Value(f)}, nil

	case TokString:
		s, err := decodeSQLStringToken(p.cur)
		if err != nil {
			return nil, err
		}
		p.advance()
		return &LiteralExpr{Val: query.StringValue(s)}, nil

	case TokParamQ:
		if p.usedParamN {
			return nil, fmt.Errorf("%w: cannot mix '?' and '$N' parameter placeholders in the same statement", ErrSyntax)
		}
		p.usedParamQ = true
		idx := p.nextParamIdx
		p.nextParamIdx++
		if idx+1 > p.maxParamIdx {
			p.maxParamIdx = idx + 1
		}
		p.advance()
		return &ParamExpr{Index: idx}, nil

	case TokParamN:
		if p.usedParamQ {
			return nil, fmt.Errorf("%w: cannot mix '?' and '$N' parameter placeholders in the same statement", ErrSyntax)
		}
		p.usedParamN = true
		idx, err := parseParamIndex(p.cur.Raw)
		if err != nil {
			return nil, err
		}
		if idx+1 > p.maxParamIdx {
			p.maxParamIdx = idx + 1
		}
		p.advance()
		return &ParamExpr{Index: idx}, nil

	case TokExists:
		if p.peekToken().Kind == TokLParen {
			return p.parseExists(false)
		}
		id, err := p.parseIdentPath()
		if err != nil {
			return nil, err
		}
		if len(id.Parts) == 2 && p.cur.Kind == TokLParen && (strings.EqualFold(id.Parts[0], "pg_catalog") || strings.EqualFold(id.Parts[0], "public")) {
			return p.parseFuncCallWithName(strings.ToUpper(id.Parts[1]))
		}
		return id, nil

	case TokLParen:
		p.advance()
		if p.isQueryStart() {
			sub, err := p.parseQueryWithSetOps()
			if err != nil {
				return nil, err
			}
			if _, err := p.expect(TokRParen); err != nil {
				return nil, err
			}
			return &SubqueryExpr{Query: sub}, nil
		}
		inner, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		if _, err := p.expect(TokRParen); err != nil {
			return nil, err
		}
		return inner, nil

	case TokCast:
		return p.parseCast()

	case TokCase:
		return p.parseCase()

	case TokIdent, TokQuotedIdent:
		// Check for PostgreSQL ARRAY[...] constructor literal.
		if p.cur.Kind == TokIdent && strings.EqualFold(p.cur.Raw, "ARRAY") && p.peekToken().Kind == TokLBracket {
			return p.parseArrayLiteral()
		}
		// Check for PostgreSQL typed string literals: <type_name> 'literal'
		if p.cur.Kind == TokIdent {
			typedLit, ok, err := p.tryParseTypedStringLiteral()
			if err != nil {
				return nil, err
			}
			if ok {
				return typedLit, nil
			}
		}
		// Check if this is a function call: ident(...)
		if p.cur.Kind == TokIdent && p.peekToken().Kind == TokLParen {
			return p.parseFuncCall()
		}
		// PostgreSQL niladic session expressions: CURRENT_USER, SESSION_USER, CURRENT_SCHEMA.
		if p.cur.Kind == TokIdent && p.peekToken().Kind != TokDot {
			if strings.EqualFold(p.cur.Raw, "CURRENT_USER") || strings.EqualFold(p.cur.Raw, "SESSION_USER") || strings.EqualFold(p.cur.Raw, "CURRENT_SCHEMA") {
				name := strings.ToUpper(p.cur.Raw)
				p.advance()
				return &FuncExpr{Name: name}, nil
			}
		}
		id, err := p.parseIdentPath()
		if err != nil {
			return nil, err
		}
		if len(id.Parts) == 2 && p.cur.Kind == TokLParen {
			if strings.EqualFold(id.Parts[0], "pg_catalog") || strings.EqualFold(id.Parts[0], "public") {
				return p.parseFuncCallWithName(strings.ToUpper(id.Parts[1]))
			}
			return p.parseFuncCallWithName(strings.ToUpper(id.Parts[0] + "." + id.Parts[1]))
		}
		return id, nil

	case TokLeft, TokRight:
		if p.peekToken().Kind == TokLParen {
			return p.parseFuncCall()
		}
		return nil, fmt.Errorf("%w: unexpected token %q in expression at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)

	default:
		if isUnreservedKeyword(p.cur.Kind) {
			if p.peekToken().Kind == TokLParen {
				return p.parseFuncCall()
			}
			id, err := p.parseIdentPath()
			if err != nil {
				return nil, err
			}
			if len(id.Parts) == 2 && p.cur.Kind == TokLParen {
				if strings.EqualFold(id.Parts[0], "pg_catalog") || strings.EqualFold(id.Parts[0], "public") {
					return p.parseFuncCallWithName(strings.ToUpper(id.Parts[1]))
				}
				return p.parseFuncCallWithName(strings.ToUpper(id.Parts[0] + "." + id.Parts[1]))
			}
			return id, nil
		}
		return nil, fmt.Errorf("%w: unexpected token %q in expression at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
	}
}

func (p *parser) parseArrayLiteral() (*ArrayExpr, error) {
	p.advance() // consume ARRAY
	return p.parseBracketArrayLiteral()
}

func (p *parser) parseBracketArrayLiteral() (*ArrayExpr, error) {
	if _, err := p.expect(TokLBracket); err != nil {
		return nil, err
	}
	var elems []Expr
	if p.cur.Kind != TokRBracket {
		for {
			var elem Expr
			var err error
			if p.cur.Kind == TokLBracket {
				elem, err = p.parseBracketArrayLiteral()
			} else {
				elem, err = p.parseExpr()
			}
			if err != nil {
				return nil, err
			}
			elems = append(elems, elem)
			if p.cur.Kind == TokComma {
				p.advance()
				continue
			}
			break
		}
	}
	if _, err := p.expect(TokRBracket); err != nil {
		return nil, err
	}
	return &ArrayExpr{Elements: elems}, nil
}

func (p *parser) parseIdentPath() (*IdentExpr, error) {
	first, err := p.expectIdent()
	if err != nil {
		return nil, err
	}
	parts := []string{first}
	for p.cur.Kind == TokDot {
		p.advance()
		if p.cur.Kind == TokStar && p.qualStarOK && p.qualStar == nil {
			p.advance()
			p.qualStar = &IdentExpr{Parts: parts}
			return p.qualStar, nil
		}
		seg, err := p.expectIdent()
		if err != nil {
			return nil, err
		}
		parts = append(parts, seg)
	}
	return &IdentExpr{Parts: parts}, nil
}

func (p *parser) parseFuncCall() (Expr, error) {
	name := strings.ToUpper(p.cur.Raw)
	p.advance()
	return p.parseFuncCallWithName(name)
}

func (p *parser) parseFuncCallWithName(name string) (Expr, error) {
	if _, err := p.expect(TokLParen); err != nil {
		return nil, err
	}
	switch name {
	case "JSON_EXISTS", "JSON_VALUE", "JSON_QUERY":
		return p.parseSQLJSONExpr(name)
	}
	if name == "EXTRACT" && p.peekToken().Kind == TokFrom {
		var field string
		switch {
		case p.cur.Kind == TokIdent || p.cur.Kind == TokQuotedIdent || isSoftIdentKeyword(p.cur.Kind):
			var err error
			field, err = p.expectIdent()
			if err != nil {
				return nil, err
			}
		case p.cur.Kind == TokString:
			field = unescapeSQLQuote(p.cur.Raw, '\'')
			p.advance()
		default:
			return nil, fmt.Errorf("%w: expected date/time field in EXTRACT(... FROM ...) at offset %d", ErrSyntax, p.cur.Pos)
		}
		if _, err := p.expect(TokFrom); err != nil {
			return nil, err
		}
		if p.cur.Kind == TokSelect || p.cur.Kind == TokWith {
			return nil, fmt.Errorf("%w: subqueries inside function arguments are not supported", ErrUnsupportedSQL)
		}
		arg, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		if _, err := p.expect(TokRParen); err != nil {
			return nil, err
		}
		if p.cur.Kind == TokOver {
			return nil, fmt.Errorf("%w: window functions (OVER) are not supported", ErrUnsupportedSQL)
		}
		return &FuncExpr{
			Name: "EXTRACT",
			Args: []Expr{
				&LiteralExpr{Val: query.StringValue(strings.ToLower(field))},
				arg,
			},
		}, nil
	}
	fn := &FuncExpr{Name: name}
	if p.cur.Kind == TokStar {
		fn.Star = true
		p.advance()
	} else if p.cur.Kind != TokRParen {
		if p.cur.Kind == TokDistinct {
			fn.Distinct = true
			p.advance()
		}
		var namedSlots [7]Expr
		hasNamed := false
		maxNamedSlot := -1
		for {
			if p.cur.Kind == TokSelect || p.cur.Kind == TokWith {
				return nil, fmt.Errorf("%w: subqueries inside function arguments are not supported", ErrUnsupportedSQL)
			}
			if name == "MAKE_INTERVAL" && (p.cur.Kind == TokIdent || isSoftIdentKeyword(p.cur.Kind)) && p.peekToken().Kind == TokFatArrow {
				paramName := strings.ToLower(p.cur.Raw)
				p.advance() // ident
				p.advance() // =>
				slot := -1
				switch paramName {
				case "years":
					slot = 0
				case "months":
					slot = 1
				case "weeks":
					slot = 2
				case "days":
					slot = 3
				case "hours":
					slot = 4
				case "mins":
					slot = 5
				case "secs":
					slot = 6
				default:
					return nil, fmt.Errorf("%w: make_interval: unknown named argument %q", ErrSyntax, paramName)
				}
				if namedSlots[slot] != nil || slot < len(fn.Args) {
					return nil, fmt.Errorf("%w: make_interval: argument %q specified more than once", ErrSyntax, paramName)
				}
				arg, err := p.parseExpr()
				if err != nil {
					return nil, err
				}
				namedSlots[slot] = arg
				hasNamed = true
				if slot > maxNamedSlot {
					maxNamedSlot = slot
				}
			} else {
				if hasNamed {
					return nil, fmt.Errorf("%w: positional argument cannot follow named argument", ErrSyntax)
				}
				arg, err := p.parseExpr()
				if err != nil {
					return nil, err
				}
				fn.Args = append(fn.Args, arg)
			}
			if p.cur.Kind != TokComma {
				break
			}
			p.advance()
		}
		if hasNamed {
			total := maxNamedSlot + 1
			if len(fn.Args) > total {
				total = len(fn.Args)
			}
			merged := make([]Expr, total)
			for i := 0; i < total; i++ {
				if i < len(fn.Args) {
					merged[i] = fn.Args[i]
				} else if namedSlots[i] != nil {
					merged[i] = namedSlots[i]
				} else {
					merged[i] = &LiteralExpr{Val: query.Int64Value(0)}
				}
			}
			fn.Args = merged
		}
		if p.cur.Kind == TokOrder {
			ord, err := p.parseOrderByClause()
			if err != nil {
				return nil, err
			}
			fn.OrderBy = ord
		}
	}
	if _, err := p.expect(TokRParen); err != nil {
		return nil, err
	}
	// Optional WITHIN GROUP (ORDER BY ...) for ordered-set aggregates.
	if p.isIdentWord("WITHIN") && p.peekToken().Kind == TokGroup {
		p.advance() // WITHIN
		p.advance() // GROUP
		if _, err := p.expect(TokLParen); err != nil {
			return nil, err
		}
		if p.cur.Kind != TokOrder {
			return nil, fmt.Errorf("%w: expected ORDER BY inside WITHIN GROUP (...) at offset %d", ErrSyntax, p.cur.Pos)
		}
		ord, err := p.parseOrderByClause()
		if err != nil {
			return nil, err
		}
		if _, err := p.expect(TokRParen); err != nil {
			return nil, err
		}
		fn.WithinGroup = ord
	}
	// Optional OVER (...) window specification.
	if p.cur.Kind == TokOver {
		return p.parseWindowOver(fn)
	}
	return fn, nil
}

func (p *parser) parseWindowOver(fn *FuncExpr) (Expr, error) {
	if _, err := p.expect(TokOver); err != nil {
		return nil, err
	}
	for _, a := range fn.Args {
		if exprContainsWindow(a) {
			return nil, fmt.Errorf("%w: nested window functions are not supported", ErrUnsupportedSQL)
		}
	}
	if _, err := p.expect(TokLParen); err != nil {
		return nil, err
	}
	spec := &WindowSpec{}
	if p.cur.Kind == TokPartition {
		p.advance()
		if _, err := p.expect(TokBy); err != nil {
			return nil, err
		}
		for {
			e, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			if exprContainsWindow(e) {
				return nil, fmt.Errorf("%w: window functions are not allowed in PARTITION BY", ErrUnsupportedSQL)
			}
			spec.PartitionBy = append(spec.PartitionBy, e)
			if p.cur.Kind != TokComma {
				break
			}
			p.advance()
		}
	}
	if p.cur.Kind == TokOrder {
		p.advance()
		if _, err := p.expect(TokBy); err != nil {
			return nil, err
		}
		for {
			e, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			if exprContainsWindow(e) {
				return nil, fmt.Errorf("%w: window functions are not allowed in window ORDER BY", ErrUnsupportedSQL)
			}
			item := OrderByItem{Expr: e}
			if p.cur.Kind == TokAsc {
				p.advance()
			} else if p.cur.Kind == TokDesc {
				item.Desc = true
				p.advance()
			}
			if p.cur.Kind == TokNulls {
				p.advance()
				item.HasNullsOrder = true
				switch p.cur.Kind {
				case TokFirst:
					item.NullsLast = false
					p.advance()
				case TokLast:
					item.NullsLast = true
					p.advance()
				default:
					return nil, fmt.Errorf("%w: expected FIRST or LAST after NULLS at offset %d", ErrSyntax, p.cur.Pos)
				}
			}
			spec.OrderBy = append(spec.OrderBy, item)
			if p.cur.Kind != TokComma {
				break
			}
			p.advance()
		}
	}
	if p.cur.Kind == TokRows || p.cur.Kind == TokRange || p.isIdentWord("GROUPS") {
		frame, err := p.parseWindowFrame()
		if err != nil {
			return nil, err
		}
		spec.Frame = frame
	}
	if _, err := p.expect(TokRParen); err != nil {
		return nil, err
	}
	return &WindowExpr{Func: fn, Over: spec}, nil
}

func (p *parser) parseWindowFrame() (*WindowFrame, error) {
	frame := &WindowFrame{}
	switch {
	case p.cur.Kind == TokRows:
		frame.Mode = FrameModeRows
	case p.cur.Kind == TokRange:
		frame.Mode = FrameModeRange
	case p.isIdentWord("GROUPS"):
		frame.Mode = FrameModeGroups
	default:
		return nil, fmt.Errorf("%w: expected ROWS, RANGE, or GROUPS at offset %d", ErrSyntax, p.cur.Pos)
	}
	p.advance()

	hasBetween := false
	if p.cur.Kind == TokBetween {
		hasBetween = true
		p.advance()
		start, err := p.parseWindowFrameBound()
		if err != nil {
			return nil, err
		}
		if _, err := p.expect(TokAnd); err != nil {
			return nil, err
		}
		end, err := p.parseWindowFrameBound()
		if err != nil {
			return nil, err
		}
		frame.Start = start
		frame.End = end
	} else {
		start, err := p.parseWindowFrameBound()
		if err != nil {
			return nil, err
		}
		frame.Start = start
		frame.End = WindowFrameBound{Kind: FrameBoundCurrentRow}
	}

	// Validate PG17 frame bound ordering rules.
	if frame.Start.Kind == FrameBoundUnboundedFollowing {
		return nil, fmt.Errorf("%w: frame start cannot be UNBOUNDED FOLLOWING", ErrSyntax)
	}
	if frame.End.Kind == FrameBoundUnboundedPreceding {
		return nil, fmt.Errorf("%w: frame end cannot be UNBOUNDED PRECEDING", ErrSyntax)
	}
	if !hasBetween {
		if frame.Start.Kind == FrameBoundOffsetFollowing {
			return nil, fmt.Errorf("%w: frame start cannot be FOLLOWING", ErrSyntax)
		}
	} else {
		if frame.Start.Kind == FrameBoundCurrentRow && frame.End.Kind == FrameBoundOffsetPreceding {
			return nil, fmt.Errorf("%w: frame starting from CURRENT ROW cannot have PRECEDING rows", ErrSyntax)
		}
		if frame.Start.Kind == FrameBoundOffsetFollowing && frame.End.Kind == FrameBoundOffsetPreceding {
			return nil, fmt.Errorf("%w: frame starting from offset FOLLOWING cannot have preceding rows", ErrSyntax)
		}
		if frame.Start.Kind == FrameBoundOffsetFollowing && frame.End.Kind == FrameBoundCurrentRow {
			return nil, fmt.Errorf("%w: frame starting from offset FOLLOWING cannot end with CURRENT ROW", ErrSyntax)
		}
	}
	if exprContainsWindow(frame.Start.Offset) || exprContainsWindow(frame.End.Offset) {
		return nil, fmt.Errorf("%w: window functions are not allowed in window frame offset", ErrUnsupportedSQL)
	}

	// Optional frame exclusion clause.
	if p.isIdentWord("EXCLUDE") {
		p.advance()
		switch {
		case p.isIdentWord("NO"):
			p.advance()
			if !p.isIdentWord("OTHERS") {
				return nil, fmt.Errorf("%w: expected OTHERS after EXCLUDE NO at offset %d", ErrSyntax, p.cur.Pos)
			}
			p.advance()
			frame.Exclude = FrameExcludeNoOthers
		case p.isIdentWord("CURRENT"):
			p.advance()
			if !p.isIdentWord("ROW") {
				return nil, fmt.Errorf("%w: expected ROW after EXCLUDE CURRENT at offset %d", ErrSyntax, p.cur.Pos)
			}
			p.advance()
			return nil, fmt.Errorf("%w: window frame exclusion (EXCLUDE CURRENT ROW) is not supported", ErrUnsupportedSQL)
		case p.cur.Kind == TokGroup:
			p.advance()
			return nil, fmt.Errorf("%w: window frame exclusion (EXCLUDE GROUP) is not supported", ErrUnsupportedSQL)
		case p.isIdentWord("TIES"):
			p.advance()
			return nil, fmt.Errorf("%w: window frame exclusion (EXCLUDE TIES) is not supported", ErrUnsupportedSQL)
		default:
			return nil, fmt.Errorf("%w: expected CURRENT ROW, GROUP, TIES, or NO OTHERS after EXCLUDE at offset %d", ErrSyntax, p.cur.Pos)
		}
	}

	return frame, nil
}

func (p *parser) parseWindowFrameBound() (WindowFrameBound, error) {
	if p.isIdentWord("UNBOUNDED") {
		next := p.peekToken()
		if next.Kind == TokIdent && eqFoldASCII(next.Raw, "PRECEDING") {
			p.advance()
			p.advance()
			return WindowFrameBound{Kind: FrameBoundUnboundedPreceding}, nil
		}
		if next.Kind == TokIdent && eqFoldASCII(next.Raw, "FOLLOWING") {
			p.advance()
			p.advance()
			return WindowFrameBound{Kind: FrameBoundUnboundedFollowing}, nil
		}
	}
	if p.isIdentWord("CURRENT") {
		next := p.peekToken()
		if next.Kind == TokIdent && eqFoldASCII(next.Raw, "ROW") {
			p.advance()
			p.advance()
			return WindowFrameBound{Kind: FrameBoundCurrentRow}, nil
		}
	}
	offsetExpr, err := p.parseExpr()
	if err != nil {
		return WindowFrameBound{}, err
	}
	if p.isIdentWord("PRECEDING") {
		p.advance()
		return WindowFrameBound{Kind: FrameBoundOffsetPreceding, Offset: offsetExpr}, nil
	}
	if p.isIdentWord("FOLLOWING") {
		p.advance()
		return WindowFrameBound{Kind: FrameBoundOffsetFollowing, Offset: offsetExpr}, nil
	}
	return WindowFrameBound{}, fmt.Errorf("%w: expected PRECEDING or FOLLOWING after frame offset at offset %d", ErrSyntax, p.cur.Pos)
}

func (p *parser) parseCast() (Expr, error) {
	if _, err := p.expect(TokCast); err != nil {
		return nil, err
	}
	if _, err := p.expect(TokLParen); err != nil {
		return nil, err
	}
	expr, err := p.parseExpr()
	if err != nil {
		return nil, err
	}
	if _, err := p.expect(TokAs); err != nil {
		return nil, err
	}
	typeName, err := p.parseCastTypeName()
	if err != nil {
		return nil, err
	}
	if _, err := p.expect(TokRParen); err != nil {
		return nil, err
	}
	return &CastExpr{
		Expr:       expr,
		TargetType: typeName,
	}, nil
}

// isTypedLiteralTypeStart reports whether upper is a PostgreSQL SQL type
// keyword that may introduce a typed string literal (e.g. bool 't', int4 '42',
// double precision '1.5', character varying 'abc').
func isTypedLiteralTypeStart(upper string) bool {
	switch upper {
	case "BOOL", "BOOLEAN",
		"INT", "INT2", "INT4", "INT8", "INT64", "INTEGER", "BIGINT", "SMALLINT",
		"FLOAT", "FLOAT4", "FLOAT8", "FLOAT64", "REAL", "DOUBLE", "NUMERIC", "DECIMAL",
		"TEXT", "STRING", "VARCHAR", "CHAR", "CHARACTER", "BPCHAR", "NAME",
		"DATE", "TIME", "TIMESTAMP", "TIMESTAMPTZ", "INTERVAL",
		"JSON", "JSONB", "JSONPATH", "UUID", "BYTEA", "OID",
		"INET", "CIDR", "MACADDR", "MACADDR8", "BIT", "VARBIT", "TIMETZ", "MONEY", "REGCLASS", "REGTYPE", "REGPROC",
		"TSVECTOR", "TSQUERY", "REGCONFIG":
		return true
	default:
		return false
	}
}

// tryParseTypedStringLiteral attempts to parse a PostgreSQL typed string
// literal of the form `<type_name> 'literal'`. If the tokens do not form a
// type name immediately followed by a string literal, the parser state is
// restored untouched and (nil, false) is returned.
func (p *parser) tryParseTypedStringLiteral() (Expr, bool, error) {
	if p.cur.Kind != TokIdent || !isTypedLiteralTypeStart(strings.ToUpper(p.cur.Raw)) {
		return nil, false, nil
	}
	savedLex, savedCur, savedPeek, savedHasPeek := p.lex, p.cur, p.peek, p.hasPeek
	typeName, err := p.parseCastTypeName()
	if err != nil || p.cur.Kind != TokString {
		p.lex, p.cur, p.peek, p.hasPeek = savedLex, savedCur, savedPeek, savedHasPeek
		return nil, false, nil
	}
	s, err := decodeSQLStringToken(p.cur)
	if err != nil {
		return nil, false, err
	}
	p.advance()
	return &CastExpr{
		Expr:       &LiteralExpr{Val: query.StringValue(s)},
		TargetType: typeName,
	}, true, nil
}

func sqlHexVal(c byte) (byte, bool) {
	switch {
	case c >= '0' && c <= '9':
		return c - '0', true
	case c >= 'a' && c <= 'f':
		return c - 'a' + 10, true
	case c >= 'A' && c <= 'F':
		return c - 'A' + 10, true
	default:
		return 0, false
	}
}

func decodeSQLStringToken(tok Token) (string, error) {
	if tok.Quote == '$' {
		return tok.Raw, nil
	}
	if tok.Quote != 'E' {
		return unescapeSQLQuote(tok.Raw, '\''), nil
	}
	raw := tok.Raw
	var b strings.Builder
	b.Grow(len(raw))
	hasRawHighByte := false
	for i := 0; i < len(raw); i++ {
		if raw[i] == '\'' && i+1 < len(raw) && raw[i+1] == '\'' {
			b.WriteByte('\'')
			i++
			continue
		}
		if raw[i] == '\\' && i+1 < len(raw) {
			i++
			switch raw[i] {
			case 'n':
				b.WriteByte('\n')
			case 'r':
				b.WriteByte('\r')
			case 't':
				b.WriteByte('\t')
			case 'b':
				b.WriteByte('\b')
			case 'f':
				b.WriteByte('\f')
			case 'x':
				if i+1 >= len(raw) {
					return "", fmt.Errorf("%w: invalid hexadecimal escape sequence in string literal at offset %d", ErrSyntax, tok.Pos)
				}
				d1, ok := sqlHexVal(raw[i+1])
				if !ok {
					return "", fmt.Errorf("%w: invalid hexadecimal escape sequence in string literal at offset %d", ErrSyntax, tok.Pos)
				}
				i++
				val := int(d1)
				if i+1 < len(raw) {
					if d2, ok := sqlHexVal(raw[i+1]); ok {
						i++
						val = val*16 + int(d2)
					}
				}
				if val == 0 {
					return "", fmt.Errorf("%w: invalid byte sequence for encoding \"UTF8\": 0x00 in string literal at offset %d", ErrSyntax, tok.Pos)
				}
				if val >= 0x80 {
					hasRawHighByte = true
				}
				b.WriteByte(byte(val))
			case '0', '1', '2', '3', '4', '5', '6', '7':
				val := int(raw[i] - '0')
				for k := 0; k < 2 && i+1 < len(raw) && raw[i+1] >= '0' && raw[i+1] <= '7'; k++ {
					i++
					val = val*8 + int(raw[i]-'0')
				}
				if val == 0 || val > 255 {
					return "", fmt.Errorf("%w: invalid octal escape sequence in string literal at offset %d", ErrSyntax, tok.Pos)
				}
				if val >= 0x80 {
					hasRawHighByte = true
				}
				b.WriteByte(byte(val))
			case 'u':
				if i+4 >= len(raw) {
					return "", fmt.Errorf("%w: invalid Unicode escape in string literal at offset %d", ErrSyntax, tok.Pos)
				}
				var cp rune
				for k := 1; k <= 4; k++ {
					d, ok := sqlHexVal(raw[i+k])
					if !ok {
						return "", fmt.Errorf("%w: invalid Unicode escape in string literal at offset %d", ErrSyntax, tok.Pos)
					}
					cp = (cp << 4) | rune(d)
				}
				i += 4
				if cp == 0 {
					return "", fmt.Errorf("%w: invalid Unicode escape value 0x0000 in string literal at offset %d", ErrSyntax, tok.Pos)
				}
				if cp >= 0xD800 && cp <= 0xDBFF {
					if i+6 >= len(raw) || raw[i+1] != '\\' || raw[i+2] != 'u' {
						return "", fmt.Errorf("%w: invalid Unicode surrogate pair in string literal at offset %d", ErrSyntax, tok.Pos)
					}
					var low rune
					for k := 3; k <= 6; k++ {
						d, ok := sqlHexVal(raw[i+k])
						if !ok {
							return "", fmt.Errorf("%w: invalid Unicode surrogate pair in string literal at offset %d", ErrSyntax, tok.Pos)
						}
						low = (low << 4) | rune(d)
					}
					if low < 0xDC00 || low > 0xDFFF {
						return "", fmt.Errorf("%w: invalid Unicode surrogate pair in string literal at offset %d", ErrSyntax, tok.Pos)
					}
					i += 6
					cp = utf16.DecodeRune(cp, low)
				} else if cp >= 0xDC00 && cp <= 0xDFFF {
					return "", fmt.Errorf("%w: invalid Unicode surrogate in string literal at offset %d", ErrSyntax, tok.Pos)
				}
				b.WriteRune(cp)
			case 'U':
				if i+8 >= len(raw) {
					return "", fmt.Errorf("%w: invalid Unicode escape in string literal at offset %d", ErrSyntax, tok.Pos)
				}
				var cp uint32
				for k := 1; k <= 8; k++ {
					d, ok := sqlHexVal(raw[i+k])
					if !ok {
						return "", fmt.Errorf("%w: invalid Unicode escape in string literal at offset %d", ErrSyntax, tok.Pos)
					}
					cp = (cp << 4) | uint32(d)
				}
				i += 8
				if cp == 0 || cp > utf8.MaxRune || (cp >= 0xD800 && cp <= 0xDFFF) {
					return "", fmt.Errorf("%w: invalid Unicode escape value in string literal at offset %d", ErrSyntax, tok.Pos)
				}
				b.WriteRune(rune(cp))
			default:
				b.WriteByte(raw[i])
			}
			continue
		}
		b.WriteByte(raw[i])
	}
	res := b.String()
	if hasRawHighByte && !utf8.ValidString(res) {
		return "", fmt.Errorf("%w: invalid byte sequence for encoding \"UTF8\" in string literal at offset %d", ErrSyntax, tok.Pos)
	}
	return res, nil
}

// parseCastTypeName parses a PostgreSQL cast target type name including
// optional schema qualifier (e.g. pg_catalog.int4), multi-word SQL types
// (DOUBLE PRECISION, CHARACTER VARYING, TIMESTAMP WITH TIME ZONE), optional
// parenthesized modifiers (varchar(10), numeric(10, 2)), and optional array
// suffixes ([]). It returns the normalized uppercase type name.
func (p *parser) parseCastTypeName() (string, error) {
	name, err := p.expectIdent()
	if err != nil {
		return "", err
	}
	// Allow optional schema prefix such as pg_catalog.int4 or myschema.my_enum.
	if p.cur.Kind == TokDot {
		p.advance()
		second, err := p.expectIdent()
		if err != nil {
			return "", err
		}
		if strings.EqualFold(name, "pg_catalog") || strings.EqualFold(name, "public") {
			name = second
		} else {
			name = name + "." + second
		}
	}
	upper := strings.ToUpper(name)

	// Multi-word SQL type names.
	switch upper {
	case "DOUBLE":
		if p.isIdentWord("PRECISION") {
			p.advance()
			upper = "DOUBLE PRECISION"
		}
	case "CHARACTER":
		if p.isIdentWord("VARYING") {
			p.advance()
			upper = "CHARACTER VARYING"
		}
	case "BIT":
		if p.isIdentWord("VARYING") {
			p.advance()
			upper = "BIT VARYING"
		}
	}

	// Optional parenthesized type modifiers before WITH/WITHOUT TIME ZONE
	// (e.g. varchar(10), numeric(10, 2), timestamp(6) with time zone).
	if p.cur.Kind == TokLParen {
		mods, err := p.parseCastTypeModifiers()
		if err != nil {
			return "", err
		}
		upper += mods
	}

	// TIME / TIMESTAMP [WITH | WITHOUT] TIME ZONE
	if upper == "TIME" || upper == "TIMESTAMP" || strings.HasPrefix(upper, "TIME(") || strings.HasPrefix(upper, "TIMESTAMP(") {
		if p.cur.Kind == TokWith {
			next := p.peekToken()
			if next.Kind == TokIdent && (strings.EqualFold(next.Raw, "DATA") || strings.EqualFold(next.Raw, "NO")) {
				// Leave CTAS `WITH [NO] DATA` suffix for the enclosing statement.
			} else {
				p.advance()
				if !p.isIdentWord("TIME") {
					return "", fmt.Errorf("%w: expected TIME after %s WITH at offset %d", ErrSyntax, upper, p.cur.Pos)
				}
				p.advance()
				if !p.isIdentWord("ZONE") {
					return "", fmt.Errorf("%w: expected ZONE after %s WITH TIME at offset %d", ErrSyntax, upper, p.cur.Pos)
				}
				p.advance()
				upper += " WITH TIME ZONE"
			}
		} else if p.isIdentWord("WITHOUT") {
			p.advance()
			if !p.isIdentWord("TIME") {
				return "", fmt.Errorf("%w: expected TIME after %s WITHOUT at offset %d", ErrSyntax, upper, p.cur.Pos)
			}
			p.advance()
			if !p.isIdentWord("ZONE") {
				return "", fmt.Errorf("%w: expected ZONE after %s WITHOUT TIME at offset %d", ErrSyntax, upper, p.cur.Pos)
			}
			p.advance()
			upper += " WITHOUT TIME ZONE"
		}
	}

	// Optional array suffixes: [] or [N]
	for p.cur.Kind == TokLBracket {
		p.advance()
		if p.cur.Kind != TokRBracket {
			if p.cur.Kind != TokInt {
				return "", fmt.Errorf("%w: expected integer array dimension in cast type at offset %d", ErrSyntax, p.cur.Pos)
			}
			p.advance()
		}
		if _, err := p.expect(TokRBracket); err != nil {
			return "", err
		}
		upper += "[]"
	}

	return upper, nil
}

func (p *parser) parseCastTypeModifiers() (string, error) {
	if _, err := p.expect(TokLParen); err != nil {
		return "", err
	}
	var b strings.Builder
	b.WriteByte('(')
	first := true
	for {
		if !first {
			b.WriteByte(',')
		}
		first = false
		if p.cur.Kind == TokMinus {
			b.WriteByte('-')
			p.advance()
		}
		if p.cur.Kind != TokInt {
			return "", fmt.Errorf("%w: expected integer type modifier, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
		}
		b.WriteString(p.cur.Raw)
		p.advance()
		if p.cur.Kind != TokComma {
			break
		}
		p.advance()
	}
	if _, err := p.expect(TokRParen); err != nil {
		return "", err
	}
	b.WriteByte(')')
	return b.String(), nil
}

func (p *parser) parseCase() (Expr, error) {
	if _, err := p.expect(TokCase); err != nil {
		return nil, err
	}
	ce := &CaseExpr{}
	if p.cur.Kind != TokWhen {
		op, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		ce.Operand = op
	}
	for p.cur.Kind == TokWhen {
		p.advance()
		cond, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		if _, err := p.expect(TokThen); err != nil {
			return nil, err
		}
		res, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		ce.Whens = append(ce.Whens, CaseWhen{Cond: cond, Result: res})
	}
	if len(ce.Whens) == 0 {
		return nil, fmt.Errorf("%w: CASE requires at least one WHEN branch", ErrSyntax)
	}
	if p.cur.Kind == TokElse {
		p.advance()
		el, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		ce.Else = el
	}
	if _, err := p.expect(TokEnd); err != nil {
		return nil, err
	}
	return ce, nil
}

func (p *parser) isIdentWord(upper string) bool {
	return p.cur.Kind == TokIdent && eqFoldASCII(p.cur.Raw, upper)
}

func (p *parser) parseCreate() (Stmt, error) {
	if _, err := p.expect(TokCreate); err != nil {
		return nil, err
	}
	if p.cur.Kind == TokOr {
		p.advance()
		if _, err := p.expect(TokReplace); err != nil {
			return nil, err
		}
		if p.cur.Kind == TokView {
			return p.parseCreateView(true)
		}
		if p.isIdentWord("FUNCTION") {
			return p.parseCreateFunction(true)
		}
		if p.isIdentWord("TRIGGER") {
			return p.parseCreateTrigger(true)
		}
		if p.isIdentWord("CONSTRAINT") {
			p.advance()
			if p.isIdentWord("TRIGGER") {
				return nil, fmt.Errorf("%w: CREATE CONSTRAINT TRIGGER is not supported", ErrUnsupportedSQL)
			}
			return nil, fmt.Errorf("%w: expected TRIGGER after CREATE OR REPLACE CONSTRAINT, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
		}
		return nil, fmt.Errorf("%w: expected VIEW, FUNCTION, or TRIGGER after CREATE OR REPLACE, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
	}
	if p.cur.Kind == TokView {
		return p.parseCreateView(false)
	}
	if p.isIdentWord("MATERIALIZED") {
		return p.parseCreateMaterializedView()
	}
	if p.isIdentWord("FUNCTION") {
		return p.parseCreateFunction(false)
	}
	if p.isIdentWord("TRIGGER") {
		return p.parseCreateTrigger(false)
	}
	if p.isIdentWord("CONSTRAINT") {
		p.advance()
		if p.isIdentWord("TRIGGER") {
			return nil, fmt.Errorf("%w: CREATE CONSTRAINT TRIGGER is not supported", ErrUnsupportedSQL)
		}
		return nil, fmt.Errorf("%w: DDL statement CREATE CONSTRAINT %s is not supported", ErrUnsupportedSQL, strings.ToUpper(p.cur.Raw))
	}
	if p.isIdentWord("TABLE") {
		return p.parseCreateTable(false)
	}
	if p.isIdentWord("TYPE") {
		return p.parseCreateType()
	}
	if p.isIdentWord("SCHEMA") {
		return p.parseCreateSchema()
	}
	if p.isIdentWord("DOMAIN") {
		return p.parseCreateDomain()
	}
	if p.isRoleDDLKeyword() {
		return p.parseRoleDDL(RoleCreate)
	}
	if p.isIdentWord("LOCAL") {
		p.advance()
		if !p.isIdentWord("TEMP") && !p.isIdentWord("TEMPORARY") {
			return nil, fmt.Errorf("%w: expected TEMP or TEMPORARY after CREATE LOCAL, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
		}
		kw := strings.ToUpper(p.cur.Raw)
		p.advance()
		if !p.isIdentWord("TABLE") {
			return nil, fmt.Errorf("%w: expected TABLE after CREATE LOCAL %s, got %q at offset %d", ErrSyntax, kw, p.cur.Raw, p.cur.Pos)
		}
		return p.parseCreateTable(true)
	}
	if p.isIdentWord("TEMP") || p.isIdentWord("TEMPORARY") {
		kw := strings.ToUpper(p.cur.Raw)
		p.advance()
		if !p.isIdentWord("TABLE") {
			return nil, fmt.Errorf("%w: expected TABLE after CREATE %s, got %q at offset %d", ErrSyntax, kw, p.cur.Raw, p.cur.Pos)
		}
		return p.parseCreateTable(true)
	}
	if p.isIdentWord("UNLOGGED") {
		p.advance()
		if !p.isIdentWord("TABLE") {
			return nil, fmt.Errorf("%w: expected TABLE after CREATE UNLOGGED, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
		}
		stmt, err := p.parseCreateTable(false)
		if err != nil {
			return nil, err
		}
		stmt.Unlogged = true
		return stmt, nil
	}
	if p.isIdentWord("INDEX") {
		return p.parseCreateIndex(IndexKindBTree, false)
	}
	if p.isIdentWord("UNIQUE") {
		p.advance()
		if p.isIdentWord("INDEX") {
			return p.parseCreateIndex(IndexKindBTree, true)
		}
		if p.isIdentWord("TEXT") || p.isIdentWord("VECTOR") {
			return nil, fmt.Errorf("%w: UNIQUE cannot be combined with %s INDEX", ErrSyntax, strings.ToUpper(p.cur.Raw))
		}
		return nil, fmt.Errorf("%w: expected INDEX after CREATE UNIQUE, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
	}
	if p.isIdentWord("TEXT") {
		p.advance()
		if !p.isIdentWord("INDEX") {
			return nil, fmt.Errorf("%w: expected INDEX after CREATE TEXT, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
		}
		return p.parseCreateIndex(IndexKindText, false)
	}
	if p.isIdentWord("VECTOR") {
		p.advance()
		if !p.isIdentWord("INDEX") {
			return nil, fmt.Errorf("%w: expected INDEX after CREATE VECTOR, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
		}
		return p.parseCreateIndex(IndexKindVector, false)
	}
	if p.cur.Kind == TokEOF {
		return nil, fmt.Errorf("%w: unexpected EOF after CREATE", ErrSyntax)
	}
	return nil, fmt.Errorf("%w: DDL statement CREATE %s is not supported", ErrUnsupportedSQL, strings.ToUpper(p.cur.Raw))
}

func (p *parser) parseCreateView(orReplace bool) (*CreateViewStmt, error) {
	if _, err := p.expect(TokView); err != nil {
		return nil, err
	}
	name, err := p.parseTableName()
	if err != nil {
		return nil, err
	}
	if _, err := p.expect(TokAs); err != nil {
		return nil, err
	}
	if !p.isQueryStart() {
		return nil, fmt.Errorf("%w: CREATE VIEW requires a SELECT query at offset %d", ErrSyntax, p.cur.Pos)
	}
	startPos := p.cur.Pos
	sub, err := p.parseQueryWithSetOps()
	if err != nil {
		return nil, err
	}
	if sub.NumParam > 0 {
		return nil, fmt.Errorf("%w: CREATE VIEW query cannot contain parameters", ErrUnsupportedSQL)
	}
	endPos := len(p.lex.src)
	if p.cur.Kind != TokEOF {
		endPos = p.cur.Pos
	}
	querySQL := strings.TrimSpace(p.lex.src[startPos:endPos])
	return &CreateViewStmt{
		Name:      name,
		OrReplace: orReplace,
		QuerySQL:  querySQL,
		Query:     sub,
	}, nil
}

func (p *parser) parseDrop() (Stmt, error) {
	if _, err := p.expect(TokDrop); err != nil {
		return nil, err
	}
	if p.isIdentWord("TABLE") {
		p.advance() // consume TABLE
		stmt := &DropTableStmt{}
		if p.isIdentWord("IF") {
			p.advance()
			if p.cur.Kind != TokExists {
				return nil, fmt.Errorf("%w: expected EXISTS after IF, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
			}
			p.advance()
			stmt.IfExists = true
		}
		name, err := p.parseTableName()
		if err != nil {
			return nil, err
		}
		stmt.Name = name
		return stmt, nil
	}
	if p.isIdentWord("INDEX") {
		return p.parseDropIndex()
	}
	if p.isIdentWord("MATERIALIZED") {
		return p.parseDropMaterializedView()
	}
	if p.cur.Kind == TokView {
		p.advance() // consume VIEW
		stmt := &DropViewStmt{}
		if p.isIdentWord("IF") {
			p.advance()
			if p.cur.Kind != TokExists {
				return nil, fmt.Errorf("%w: expected EXISTS after IF, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
			}
			p.advance()
			stmt.IfExists = true
		}
		name, err := p.parseTableName()
		if err != nil {
			return nil, err
		}
		stmt.Name = name
		return stmt, nil
	}
	if p.isRoleDDLKeyword() {
		return p.parseRoleDDL(RoleDrop)
	}
	if p.isIdentWord("TYPE") {
		return p.parseDropType()
	}
	if p.isIdentWord("DOMAIN") {
		return p.parseDropDomain()
	}
	if p.isIdentWord("FUNCTION") {
		return p.parseDropFunction()
	}
	if p.isIdentWord("SCHEMA") {
		return p.parseDropSchema()
	}
	if p.isIdentWord("TRIGGER") {
		return p.parseDropTrigger()
	}
	if p.cur.Kind == TokEOF {
		return nil, fmt.Errorf("%w: unexpected EOF after DROP", ErrSyntax)
	}
	return nil, fmt.Errorf("%w: DDL statement DROP %s is not supported", ErrUnsupportedSQL, strings.ToUpper(p.cur.Raw))
}

func (p *parser) parseTruncate() (Stmt, error) {
	if _, err := p.expect(TokTruncate); err != nil {
		return nil, err
	}
	if p.isIdentWord("TABLE") {
		p.advance()
	}
	tbl, err := p.parseTableName()
	if err != nil {
		return nil, err
	}
	return &TruncateTableStmt{Table: tbl}, nil
}

func (p *parser) parseReindex() (Stmt, error) {
	p.advance() // consume REINDEX
	if p.isIdentWord("TABLE") {
		p.advance()
		tbl, err := p.parseTableName()
		if err != nil {
			return nil, err
		}
		return &ReindexStmt{
			Kind:  "TABLE",
			Table: tbl,
		}, nil
	}
	if p.isIdentWord("INDEX") {
		p.advance()
		name, err := p.expectIdent()
		if err != nil {
			return nil, err
		}
		if p.cur.Kind != TokOn {
			return nil, fmt.Errorf("%w: REINDEX INDEX requires ON table_name", ErrUnsupportedSQL)
		}
		p.advance() // consume ON
		tbl, err := p.parseTableName()
		if err != nil {
			return nil, err
		}
		return &ReindexStmt{
			Kind:  "INDEX",
			Name:  name,
			Table: tbl,
		}, nil
	}
	if p.cur.Kind == TokEOF {
		return nil, fmt.Errorf("%w: unexpected EOF after REINDEX", ErrSyntax)
	}
	return nil, fmt.Errorf("%w: DDL statement REINDEX %s is not supported (expected TABLE or INDEX)", ErrUnsupportedSQL, strings.ToUpper(p.cur.Raw))
}

func (p *parser) parseAlter() (Stmt, error) {
	if _, err := p.expect(TokAlter); err != nil {
		return nil, err
	}
	if p.isRoleDDLKeyword() {
		return p.parseRoleDDL(RoleAlter)
	}
	if p.isIdentWord("TYPE") {
		return p.parseAlterType()
	}
	if !p.isIdentWord("TABLE") {
		if p.cur.Kind == TokEOF {
			return nil, fmt.Errorf("%w: unexpected EOF after ALTER", ErrSyntax)
		}
		return nil, fmt.Errorf("%w: DDL statement ALTER %s is not supported", ErrUnsupportedSQL, strings.ToUpper(p.cur.Raw))
	}
	p.advance() // consume TABLE
	ifExists := false
	if p.isIdentWord("IF") {
		p.advance()
		if p.cur.Kind != TokExists {
			return nil, fmt.Errorf("%w: expected EXISTS after IF, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
		}
		p.advance()
		ifExists = true
	}
	tbl, err := p.parseTableName()
	if err != nil {
		return nil, err
	}
	if p.isIdentWord("ATTACH") || p.isIdentWord("DETACH") {
		return p.parseAlterTablePartition(tbl, ifExists)
	}
	if ifExists {
		return nil, fmt.Errorf("%w: ALTER TABLE IF EXISTS is only supported for ATTACH/DETACH PARTITION", ErrUnsupportedSQL)
	}
	if p.cur.Kind == TokDrop || p.cur.Kind == TokAlter {
		return p.parseAlterTableActions(tbl)
	}
	if p.cur.Kind != TokAdd {
		if p.cur.Kind == TokEOF {
			return nil, fmt.Errorf("%w: unexpected EOF after ALTER TABLE %s", ErrSyntax, tbl)
		}
		return nil, fmt.Errorf("%w: ALTER TABLE %s is not supported (only ADD/DROP/ALTER COLUMN or CONSTRAINT are supported)", ErrUnsupportedSQL, strings.ToUpper(p.cur.Raw))
	}
	p.advance() // consume ADD
	if p.isIdentWord("CONSTRAINT") || (p.isIdentWord("CHECK") && p.peekToken().Kind == TokLParen) ||
		(p.isIdentWord("FOREIGN") && p.peekToken().Kind == TokIdent && eqFoldASCII(p.peekToken().Raw, "KEY")) {
		act, err := p.parseAlterAddConstraint()
		if err != nil {
			return nil, err
		}
		if p.cur.Kind == TokComma {
			return nil, fmt.Errorf("%w: ALTER TABLE ADD CONSTRAINT cannot be combined with other actions", ErrUnsupportedSQL)
		}
		return &AlterTableStmt{Table: tbl, Actions: []AlterTableAction{act}}, nil
	}
	if p.cur.Kind == TokColumn {
		p.advance()
	}
	col, err := p.parseColumnDef()
	if err != nil {
		return nil, err
	}
	if col.PrimaryKey {
		return nil, fmt.Errorf("%w: ALTER TABLE ADD COLUMN does not support PRIMARY KEY", ErrUnsupportedSQL)
	}
	if p.cur.Kind == TokComma {
		return nil, fmt.Errorf("%w: ALTER TABLE ADD COLUMN cannot be combined with other actions", ErrUnsupportedSQL)
	}
	return &AlterTableAddColumnStmt{Table: tbl, Column: col}, nil
}

// parseAlterTableActions parses comma-separated DROP [COLUMN] and ALTER [COLUMN] actions.
func (p *parser) parseAlterTableActions(tbl string) (Stmt, error) {
	stmt := &AlterTableStmt{Table: tbl}
	for {
		var act AlterTableAction
		var err error
		if p.cur.Kind == TokDrop {
			act, err = p.parseAlterDropColumn()
		} else if p.cur.Kind == TokAlter {
			act, err = p.parseAlterColumn()
		} else if p.cur.Kind == TokAdd {
			return nil, fmt.Errorf("%w: ALTER TABLE ADD COLUMN cannot be combined with other actions", ErrUnsupportedSQL)
		} else {
			return nil, fmt.Errorf("%w: expected DROP or ALTER action, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
		}
		if err != nil {
			return nil, err
		}
		stmt.Actions = append(stmt.Actions, act)
		if p.cur.Kind != TokComma {
			if p.maxParamIdx > 0 {
				return nil, fmt.Errorf("%w: ALTER TABLE cannot contain parameters", ErrUnsupportedSQL)
			}
			return stmt, nil
		}
		p.advance()
	}
}

func (p *parser) parseAlterDropColumn() (AlterTableAction, error) {
	p.advance() // DROP
	if p.isIdentWord("CONSTRAINT") {
		p.advance()
		act := AlterTableAction{Kind: AlterActionDropConstraint}
		if p.isIdentWord("IF") {
			p.advance()
			if p.cur.Kind != TokExists {
				return act, fmt.Errorf("%w: expected EXISTS after IF, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
			}
			p.advance()
			act.IfExists = true
		}
		name, err := p.expectIdent()
		if err != nil {
			return act, err
		}
		act.ConstraintName = name
		if p.isIdentWord("CASCADE") {
			p.advance()
			act.Cascade = true
		} else if p.isIdentWord("RESTRICT") {
			p.advance()
		}
		return act, nil
	}
	act := AlterTableAction{Kind: AlterActionDropColumn}
	if p.cur.Kind == TokColumn {
		p.advance()
	}
	if p.isIdentWord("IF") {
		p.advance()
		if p.cur.Kind != TokExists {
			return act, fmt.Errorf("%w: expected EXISTS after IF, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
		}
		p.advance()
		act.IfExists = true
	}
	name, err := p.expectIdent()
	if err != nil {
		return act, err
	}
	act.Column = name
	if p.isIdentWord("CASCADE") {
		p.advance()
		act.Cascade = true
	} else if p.isIdentWord("RESTRICT") {
		p.advance()
	}
	return act, nil
}

func (p *parser) parseAlterColumn() (AlterTableAction, error) {
	p.advance() // ALTER
	var act AlterTableAction
	if p.cur.Kind == TokColumn {
		p.advance()
	}
	name, err := p.expectIdent()
	if err != nil {
		return act, err
	}
	act.Column = name
	switch {
	case p.cur.Kind == TokSet:
		p.advance()
		switch {
		case p.isIdentWord("DEFAULT"):
			p.advance()
			act.Kind = AlterActionSetDefault
			act.Default, err = p.parseExpr()
			return act, err
		case p.cur.Kind == TokNot:
			p.advance()
			if _, err := p.expect(TokNull); err != nil {
				return act, err
			}
			act.Kind = AlterActionSetNotNull
			return act, nil
		case p.isIdentWord("DATA"):
			p.advance()
			if !p.isIdentWord("TYPE") {
				return act, fmt.Errorf("%w: expected TYPE after SET DATA, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
			}
		default:
			return act, fmt.Errorf("%w: ALTER COLUMN SET %s is not supported (use SET DATA TYPE)", ErrUnsupportedSQL, strings.ToUpper(p.cur.Raw))
		}
		return p.parseAlterColumnType(act)
	case p.cur.Kind == TokDrop:
		p.advance()
		if p.isIdentWord("DEFAULT") {
			p.advance()
			act.Kind = AlterActionDropDefault
			return act, nil
		}
		if p.cur.Kind != TokNot {
			return act, fmt.Errorf("%w: ALTER COLUMN DROP %s is not supported", ErrUnsupportedSQL, strings.ToUpper(p.cur.Raw))
		}
		p.advance()
		if _, err := p.expect(TokNull); err != nil {
			return act, err
		}
		act.Kind = AlterActionDropNotNull
		return act, nil
	case p.isIdentWord("TYPE"):
		return p.parseAlterColumnType(act)
	}
	return act, fmt.Errorf("%w: ALTER COLUMN %q: unsupported action %q at offset %d", ErrUnsupportedSQL, name, p.cur.Raw, p.cur.Pos)
}

// parseAlterColumnType parses "TYPE <type> [USING <expr>]" (cursor on TYPE).
func (p *parser) parseAlterColumnType(act AlterTableAction) (AlterTableAction, error) {
	p.advance() // TYPE
	typeName, dims, err := p.parseSQLColumnType()
	if err != nil {
		return act, err
	}
	if p.isIdentWord("COLLATE") {
		if _, err := p.parseCollateClause(); err != nil {
			return act, err
		}
	}
	act.Kind, act.TypeName, act.VectorDims = AlterActionSetType, typeName, dims
	if p.isIdentWord("USING") {
		p.advance()
		act.Using, err = p.parseExpr()
	}
	return act, err
}

func (p *parser) parseShow() (Stmt, error) {
	if _, err := p.expect(TokShow); err != nil {
		return nil, err
	}
	if p.isIdentWord("TABLES") {
		p.advance()
		return &ShowTablesStmt{}, nil
	}
	if p.isIdentWord("SEARCH_PATH") {
		p.advance()
		return &ShowSearchPathStmt{}, nil
	}
	if p.cur.Kind == TokCreate {
		return p.parseShowCreateTable()
	}
	if p.cur.Kind == TokEOF {
		return nil, fmt.Errorf("%w: unexpected EOF after SHOW", ErrSyntax)
	}
	return nil, fmt.Errorf("%w: SHOW %s is not supported", ErrUnsupportedSQL, strings.ToUpper(p.cur.Raw))
}

func (p *parser) parseIfNotExists() (bool, error) {
	if !p.isIdentWord("IF") {
		return false, nil
	}
	p.advance()
	if _, err := p.expect(TokNot); err != nil {
		return false, err
	}
	if p.cur.Kind != TokExists {
		return false, fmt.Errorf("%w: expected EXISTS after IF NOT, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
	}
	p.advance()
	return true, nil
}

func (p *parser) parseCreateTable(temporary bool) (*CreateTableStmt, error) {
	p.advance() // consume TABLE
	stmt := &CreateTableStmt{Temporary: temporary}
	ine, err := p.parseIfNotExists()
	if err != nil {
		return nil, err
	}
	stmt.IfNotExists = ine

	name, err := p.parseTableName()
	if err != nil {
		return nil, err
	}
	stmt.Name = name

	hasColList := false
	if p.cur.Kind == TokPartition {
		if err := p.parseCreateTableLeadingPartition(stmt); err != nil {
			return nil, err
		}
	} else if p.cur.Kind == TokLParen {
		hasColList = true
		stmt.HasColumnList = true
		p.advance()
		if p.cur.Kind == TokRParen {
			p.advance()
		} else {
			var tablePKCol string
			for {
				if p.cur.Kind == TokLike {
					lc, err := p.parseCreateTableLikeClause(len(stmt.Columns))
					if err != nil {
						return nil, err
					}
					stmt.Likes = append(stmt.Likes, lc)
				} else if p.isTableConstraintStart() {
					if err := p.parseTableConstraint(stmt, &tablePKCol); err != nil {
						return nil, err
					}
				} else {
					col, err := p.parseColumnDef()
					if err != nil {
						return nil, err
					}
					stmt.Columns = append(stmt.Columns, col)
				}
				if p.cur.Kind == TokComma {
					p.advance()
					continue
				}
				break
			}
			if _, err := p.expect(TokRParen); err != nil {
				return nil, err
			}
			if tablePKCol != "" {
				found := false
				for i := range stmt.Columns {
					if stmt.Columns[i].Name == tablePKCol {
						stmt.Columns[i].PrimaryKey = true
						stmt.Columns[i].Nullable = false
						found = true
						break
					}
				}
				if !found {
					if len(stmt.Likes) > 0 {
						stmt.TablePrimaryKey = tablePKCol
					} else {
						return nil, fmt.Errorf("%w: PRIMARY KEY column %q does not exist in table %q", ErrSyntax, tablePKCol, stmt.Name)
					}
				}
			}
		}
	}

	hasWith := false
	for {
		if p.isIdentWord("ENGINE") {
			if stmt.HasEngine {
				return nil, fmt.Errorf("%w: duplicate ENGINE clause in CREATE TABLE", ErrSyntax)
			}
			p.advance()
			if p.cur.Kind == TokEq {
				p.advance()
			}
			var eng string
			switch p.cur.Kind {
			case TokString:
				eng = unescapeSQLQuote(p.cur.Raw, '\'')
				p.advance()
			case TokIdent, TokQuotedIdent:
				var err error
				eng, err = p.expectIdent()
				if err != nil {
					return nil, err
				}
			default:
				if isSoftIdentKeyword(p.cur.Kind) {
					var err error
					eng, err = p.expectIdent()
					if err != nil {
						return nil, err
					}
				} else {
					return nil, fmt.Errorf("%w: expected engine name after ENGINE, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
				}
			}
			stmt.Engine = eng
			stmt.HasEngine = true
			continue
		}
		if p.cur.Kind == TokOrder {
			if err := p.parseCreateTableOrderBy(stmt); err != nil {
				return nil, err
			}
			continue
		}
		if p.cur.Kind == TokWith {
			if hasWith {
				return nil, fmt.Errorf("%w: duplicate WITH clause in CREATE TABLE", ErrSyntax)
			}
			opts, err := p.parseWithOptions()
			if err != nil {
				return nil, err
			}
			stmt.Options = opts
			hasWith = true
			continue
		}
		if p.cur.Kind == TokPartition {
			if err := p.parseCreateTablePartitionBy(stmt); err != nil {
				return nil, err
			}
			continue
		}
		break
	}

	if p.cur.Kind == TokAs {
		if stmt.PartitionBy != nil || stmt.PartitionOf != nil {
			return nil, fmt.Errorf("%w: CREATE TABLE ... AS SELECT does not support partitioning", ErrUnsupportedSQL)
		}
		p.advance() // consume AS
		if hasColList {
			return nil, fmt.Errorf("%w: CREATE TABLE ... AS SELECT does not support typed column definitions", ErrSyntax)
		}
		var sel *SelectStmt
		var err error
		if p.cur.Kind == TokLParen {
			p.advance()
			if p.cur.Kind != TokSelect && p.cur.Kind != TokWith && p.cur.Kind != TokValues {
				return nil, fmt.Errorf("%w: expected SELECT, WITH, or VALUES in CREATE TABLE ... AS (...), got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
			}
			sel, err = p.parseQueryWithSetOps()
			if err != nil {
				return nil, err
			}
			if _, err := p.expect(TokRParen); err != nil {
				return nil, err
			}
		} else {
			if p.cur.Kind != TokSelect && p.cur.Kind != TokWith && p.cur.Kind != TokValues {
				return nil, fmt.Errorf("%w: expected SELECT, WITH, or VALUES after AS in CREATE TABLE, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
			}
			sel, err = p.parseQueryWithSetOps()
			if err != nil {
				return nil, err
			}
		}
		if p.cur.Kind == TokWith {
			p.advance()
			if p.isIdentWord("NO") {
				p.advance()
				if !p.isIdentWord("DATA") {
					return nil, fmt.Errorf("%w: expected DATA after WITH NO in CREATE TABLE ... AS SELECT, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
				}
				p.advance()
				stmt.WithNoData = true
			} else if p.isIdentWord("DATA") {
				p.advance()
			} else {
				return nil, fmt.Errorf("%w: expected DATA or NO DATA after WITH in CREATE TABLE ... AS SELECT, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
			}
		}
		stmt.AsSelect = sel
		stmt.NumParam = p.maxParamIdx
	}

	return stmt, nil
}

func (p *parser) parseCreateTableLikeClause(insertAt int) (CreateTableLikeClause, error) {
	if _, err := p.expect(TokLike); err != nil {
		return CreateTableLikeClause{}, err
	}
	src, err := p.parseTableName()
	if err != nil {
		return CreateTableLikeClause{}, err
	}
	lc := CreateTableLikeClause{
		SourceTable: src,
		InsertAt:    insertAt,
	}
	for p.isIdentWord("INCLUDING") || p.isIdentWord("EXCLUDING") {
		include := p.isIdentWord("INCLUDING")
		action := strings.ToUpper(p.cur.Raw)
		p.advance()
		if p.cur.Kind != TokIdent && !isSoftIdentKeyword(p.cur.Kind) {
			return CreateTableLikeClause{}, fmt.Errorf("%w: expected LIKE option after %s, got %q at offset %d", ErrSyntax, action, p.cur.Raw, p.cur.Pos)
		}
		opt := strings.ToUpper(p.cur.Raw)
		p.advance()
		switch opt {
		case "DEFAULTS":
			lc.IncludeDefaults = include
		case "CONSTRAINTS":
			lc.IncludeConstraints = include
		case "INDEXES":
			lc.IncludeIndexes = include
		case "ALL":
			lc.IncludeDefaults = include
			lc.IncludeConstraints = include
			lc.IncludeIndexes = include
			lc.IncludeGenerated = include
		case "COMMENTS", "COMPRESSION", "STATISTICS", "STORAGE":
			// TreeDB does not persist column comments, compression, extended
			// statistics, or storage parameters; both INCLUDING and EXCLUDING
			// are exact no-ops.
		case "GENERATED":
			lc.IncludeGenerated = include
		case "IDENTITY":
			if include {
				return CreateTableLikeClause{}, fmt.Errorf("%w: CREATE TABLE ... LIKE ... INCLUDING %s is not supported", ErrUnsupportedSQL, opt)
			}
		default:
			return CreateTableLikeClause{}, fmt.Errorf("%w: invalid CREATE TABLE ... LIKE option %q after %s", ErrSyntax, opt, action)
		}
	}
	return lc, nil
}

func isSerialSQLType(typeName string) bool {
	switch typeName {
	case "SERIAL", "SMALLSERIAL", "BIGSERIAL", "SERIAL2", "SERIAL4", "SERIAL8":
		return true
	default:
		return false
	}
}

func (p *parser) parseColumnDef() (ColumnDef, error) {
	name, err := p.expectIdent()
	if err != nil {
		return ColumnDef{}, err
	}
	typeName, vecDims, err := p.parseSQLColumnType()
	if err != nil {
		return ColumnDef{}, err
	}
	isSerial := isSerialSQLType(typeName)
	col := ColumnDef{
		Name:          name,
		TypeName:      typeName,
		VectorDims:    vecDims,
		Nullable:      !isSerial,
		AutoIncrement: isSerial,
	}
	explicitNull := false
	explicitNotNull := false
	for {
		if p.isIdentWord("COLLATE") {
			if _, err := p.parseCollateClause(); err != nil {
				return ColumnDef{}, err
			}
			continue
		}
		var constraintName string
		if p.isIdentWord("CONSTRAINT") {
			p.advance()
			cname, err := p.expectIdent()
			if err != nil {
				return ColumnDef{}, err
			}
			constraintName = cname
		}
		if p.cur.Kind == TokNot {
			p.advance()
			if _, err := p.expect(TokNull); err != nil {
				return ColumnDef{}, err
			}
			if explicitNull {
				return ColumnDef{}, fmt.Errorf("%w: column %q cannot specify both NULL and NOT NULL", ErrSyntax, name)
			}
			explicitNotNull = true
			col.Nullable = false
			continue
		}
		if p.cur.Kind == TokNull {
			if constraintName != "" {
				return ColumnDef{}, fmt.Errorf("%w: unexpected NULL after CONSTRAINT %q at offset %d", ErrSyntax, constraintName, p.cur.Pos)
			}
			p.advance()
			if explicitNotNull || col.PrimaryKey || col.AutoIncrement {
				return ColumnDef{}, fmt.Errorf("%w: column %q cannot be NULL when NOT NULL, PRIMARY KEY, or SERIAL is specified", ErrSyntax, name)
			}
			explicitNull = true
			col.Nullable = true
			continue
		}
		if p.isIdentWord("PRIMARY") {
			p.advance()
			if !p.isIdentWord("KEY") {
				return ColumnDef{}, fmt.Errorf("%w: expected KEY after PRIMARY, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
			}
			p.advance()
			if explicitNull {
				return ColumnDef{}, fmt.Errorf("%w: PRIMARY KEY column %q cannot be NULL", ErrSyntax, name)
			}
			col.PrimaryKey = true
			col.Nullable = false
			continue
		}
		if p.isIdentWord("CHECK") {
			cc, err := p.parseCheckConstraint(constraintName)
			if err != nil {
				return ColumnDef{}, err
			}
			col.Checks = append(col.Checks, cc)
			continue
		}
		if p.isIdentWord("GENERATED") {
			if constraintName != "" {
				return ColumnDef{}, fmt.Errorf("%w: unexpected GENERATED after CONSTRAINT %q at offset %d", ErrSyntax, constraintName, p.cur.Pos)
			}
			if err := p.parseGeneratedColumnClause(&col); err != nil {
				return ColumnDef{}, err
			}
			continue
		}
		if p.isIdentWord("REFERENCES") {
			fk, err := p.parseReferencesClause(constraintName, []string{name})
			if err != nil {
				return ColumnDef{}, err
			}
			col.ForeignKeys = append(col.ForeignKeys, fk)
			continue
		}
		if constraintName != "" {
			return ColumnDef{}, fmt.Errorf("%w: expected CHECK, REFERENCES, NOT NULL, or PRIMARY KEY after CONSTRAINT %q, got %q at offset %d", ErrSyntax, constraintName, p.cur.Raw, p.cur.Pos)
		}
		break
	}
	return col, nil
}

func (p *parser) parseSet() (Stmt, error) {
	if _, err := p.expect(TokSet); err != nil {
		return nil, err
	}
	local := false
	if p.isIdentWord("SESSION") {
		p.advance()
	} else if p.isIdentWord("LOCAL") {
		local = true
		p.advance()
	}
	if p.isIdentWord("SEARCH_PATH") {
		return p.parseSetSearchPath(local)
	}
	if !p.isIdentWord("CONSTRAINTS") {
		return nil, fmt.Errorf("%w: SET %s is not supported (only SET CONSTRAINTS and SET search_path are supported)", ErrUnsupportedSQL, strings.ToUpper(p.cur.Raw))
	}
	p.advance() // CONSTRAINTS
	stmt := &SetConstraintsStmt{}
	if p.isIdentWord("ALL") {
		p.advance()
		stmt.All = true
	} else {
		for {
			name, err := p.expectIdent()
			if err != nil {
				return nil, err
			}
			stmt.Names = append(stmt.Names, name)
			if p.cur.Kind == TokComma {
				p.advance()
				continue
			}
			break
		}
	}
	if p.isIdentWord("DEFERRED") {
		p.advance()
		stmt.Deferred = true
	} else if p.isIdentWord("IMMEDIATE") {
		p.advance()
		stmt.Deferred = false
	} else {
		return nil, fmt.Errorf("%w: expected DEFERRED or IMMEDIATE in SET CONSTRAINTS, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
	}
	return stmt, nil
}

func (p *parser) isTableConstraintStart() bool {
	if p.isIdentWord("CONSTRAINT") {
		return true
	}
	if p.isIdentWord("CHECK") && p.peekToken().Kind == TokLParen {
		return true
	}
	if p.isIdentWord("FOREIGN") && p.peekToken().Kind == TokIdent && eqFoldASCII(p.peekToken().Raw, "KEY") {
		return true
	}
	if p.isIdentWord("PRIMARY") && p.peekToken().Kind == TokIdent && eqFoldASCII(p.peekToken().Raw, "KEY") {
		return true
	}
	return false
}

func (p *parser) parseTableConstraint(stmt *CreateTableStmt, tablePKCol *string) error {
	var name string
	if p.isIdentWord("CONSTRAINT") {
		p.advance()
		cname, err := p.expectIdent()
		if err != nil {
			return err
		}
		name = cname
	}
	if p.isIdentWord("CHECK") {
		cc, err := p.parseCheckConstraint(name)
		if err != nil {
			return err
		}
		stmt.Checks = append(stmt.Checks, cc)
		return nil
	}
	if p.isIdentWord("FOREIGN") {
		fk, err := p.parseTableForeignKeyConstraint(name)
		if err != nil {
			return err
		}
		stmt.ForeignKeys = append(stmt.ForeignKeys, fk)
		return nil
	}
	if p.isIdentWord("PRIMARY") {
		p.advance()
		if !p.isIdentWord("KEY") {
			return fmt.Errorf("%w: expected KEY after PRIMARY, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
		}
		p.advance()
		if _, err := p.expect(TokLParen); err != nil {
			return err
		}
		colName, err := p.expectIdent()
		if err != nil {
			return err
		}
		if p.cur.Kind == TokComma {
			return fmt.Errorf("%w: composite PRIMARY KEY is not supported", ErrUnsupportedSQL)
		}
		if _, err := p.expect(TokRParen); err != nil {
			return err
		}
		if *tablePKCol != "" {
			return fmt.Errorf("%w: multiple PRIMARY KEY constraints are not supported", ErrSyntax)
		}
		*tablePKCol = colName
		return nil
	}
	return fmt.Errorf("%w: expected CHECK, FOREIGN KEY, or PRIMARY KEY in table constraint, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
}

func (p *parser) parseAlterAddConstraint() (AlterTableAction, error) {
	var name string
	if p.isIdentWord("CONSTRAINT") {
		p.advance()
		cname, err := p.expectIdent()
		if err != nil {
			return AlterTableAction{}, err
		}
		name = cname
	}
	if p.isIdentWord("CHECK") {
		cc, err := p.parseCheckConstraint(name)
		if err != nil {
			return AlterTableAction{}, err
		}
		return AlterTableAction{
			Kind:           AlterActionAddCheck,
			ConstraintName: cc.Name,
			Check:          &cc,
		}, nil
	}
	if p.isIdentWord("FOREIGN") {
		fk, err := p.parseTableForeignKeyConstraint(name)
		if err != nil {
			return AlterTableAction{}, err
		}
		return AlterTableAction{
			Kind:           AlterActionAddForeignKey,
			ConstraintName: fk.Name,
			ForeignKey:     &fk,
		}, nil
	}
	return AlterTableAction{}, fmt.Errorf("%w: ALTER TABLE ADD CONSTRAINT only supports CHECK and FOREIGN KEY, got %q at offset %d", ErrUnsupportedSQL, p.cur.Raw, p.cur.Pos)
}

func (p *parser) parseCheckConstraint(name string) (CheckConstraintDef, error) {
	p.advance() // CHECK
	if _, err := p.expect(TokLParen); err != nil {
		return CheckConstraintDef{}, err
	}
	startPos := p.cur.Pos
	expr, err := p.parseExpr()
	if err != nil {
		return CheckConstraintDef{}, err
	}
	if p.cur.Kind != TokRParen {
		return CheckConstraintDef{}, fmt.Errorf("%w: expected ')' after CHECK expression, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
	}
	endPos := p.cur.Pos
	p.advance() // ')'
	exprSQL := strings.TrimSpace(p.lex.src[startPos:endPos])
	if exprSQL == "" {
		return CheckConstraintDef{}, fmt.Errorf("%w: CHECK constraint expression cannot be empty", ErrSyntax)
	}
	if p.maxParamIdx > 0 {
		return CheckConstraintDef{}, fmt.Errorf("%w: CHECK constraint cannot contain parameters", ErrUnsupportedSQL)
	}
	return CheckConstraintDef{
		Name:    name,
		ExprSQL: exprSQL,
		Expr:    expr,
	}, nil
}

func (p *parser) parseTableForeignKeyConstraint(name string) (ForeignKeyConstraintDef, error) {
	p.advance() // FOREIGN
	if !p.isIdentWord("KEY") {
		return ForeignKeyConstraintDef{}, fmt.Errorf("%w: expected KEY after FOREIGN, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
	}
	p.advance() // KEY
	if _, err := p.expect(TokLParen); err != nil {
		return ForeignKeyConstraintDef{}, err
	}
	if p.cur.Kind == TokRParen {
		return ForeignKeyConstraintDef{}, fmt.Errorf("%w: FOREIGN KEY column list cannot be empty", ErrSyntax)
	}
	var cols []string
	for {
		colName, err := p.expectIdent()
		if err != nil {
			return ForeignKeyConstraintDef{}, err
		}
		cols = append(cols, colName)
		if p.cur.Kind == TokComma {
			p.advance()
			continue
		}
		break
	}
	if _, err := p.expect(TokRParen); err != nil {
		return ForeignKeyConstraintDef{}, err
	}
	if !p.isIdentWord("REFERENCES") {
		return ForeignKeyConstraintDef{}, fmt.Errorf("%w: expected REFERENCES after FOREIGN KEY (...), got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
	}
	return p.parseReferencesClause(name, cols)
}

func (p *parser) parseReferencesClause(name string, cols []string) (ForeignKeyConstraintDef, error) {
	p.advance() // REFERENCES
	refTable, err := p.parseTableName()
	if err != nil {
		return ForeignKeyConstraintDef{}, err
	}
	var refCols []string
	if p.cur.Kind == TokLParen {
		p.advance()
		if p.cur.Kind == TokRParen {
			return ForeignKeyConstraintDef{}, fmt.Errorf("%w: REFERENCES column list cannot be empty", ErrSyntax)
		}
		for {
			colName, err := p.expectIdent()
			if err != nil {
				return ForeignKeyConstraintDef{}, err
			}
			refCols = append(refCols, colName)
			if p.cur.Kind == TokComma {
				p.advance()
				continue
			}
			break
		}
		if _, err := p.expect(TokRParen); err != nil {
			return ForeignKeyConstraintDef{}, err
		}
	}
	fk := ForeignKeyConstraintDef{
		Name:       name,
		Columns:    cols,
		RefTable:   refTable,
		RefColumns: refCols,
	}
	hasOnDelete := false
	hasOnUpdate := false
	hasDeferrable := false
	hasInitially := false
	for {
		if p.cur.Kind == TokOn {
			p.advance()
			if p.cur.Kind == TokDelete {
				if hasOnDelete {
					return ForeignKeyConstraintDef{}, fmt.Errorf("%w: duplicate ON DELETE clause in FOREIGN KEY", ErrSyntax)
				}
				p.advance()
				act, err := p.parseFKReferentialAction()
				if err != nil {
					return ForeignKeyConstraintDef{}, err
				}
				fk.OnDelete = act
				hasOnDelete = true
				continue
			}
			if p.cur.Kind == TokUpdate {
				if hasOnUpdate {
					return ForeignKeyConstraintDef{}, fmt.Errorf("%w: duplicate ON UPDATE clause in FOREIGN KEY", ErrSyntax)
				}
				p.advance()
				act, err := p.parseFKReferentialAction()
				if err != nil {
					return ForeignKeyConstraintDef{}, err
				}
				fk.OnUpdate = act
				hasOnUpdate = true
				continue
			}
			return ForeignKeyConstraintDef{}, fmt.Errorf("%w: expected DELETE or UPDATE after ON in FOREIGN KEY, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
		}
		if p.isIdentWord("MATCH") {
			p.advance()
			if p.isIdentWord("SIMPLE") {
				p.advance()
				continue
			}
			return ForeignKeyConstraintDef{}, fmt.Errorf("%w: FOREIGN KEY MATCH %s is not supported (only MATCH SIMPLE is supported)", ErrUnsupportedSQL, strings.ToUpper(p.cur.Raw))
		}
		if p.cur.Kind == TokNot && p.peekToken().Kind == TokIdent && eqFoldASCII(p.peekToken().Raw, "DEFERRABLE") {
			if hasDeferrable {
				return ForeignKeyConstraintDef{}, fmt.Errorf("%w: duplicate DEFERRABLE clause in FOREIGN KEY", ErrSyntax)
			}
			p.advance() // NOT
			p.advance() // DEFERRABLE
			fk.Deferrable = false
			hasDeferrable = true
			continue
		}
		if p.isIdentWord("DEFERRABLE") {
			if hasDeferrable {
				return ForeignKeyConstraintDef{}, fmt.Errorf("%w: duplicate DEFERRABLE clause in FOREIGN KEY", ErrSyntax)
			}
			p.advance()
			fk.Deferrable = true
			hasDeferrable = true
			continue
		}
		if p.isIdentWord("INITIALLY") {
			if hasInitially {
				return ForeignKeyConstraintDef{}, fmt.Errorf("%w: duplicate INITIALLY clause in FOREIGN KEY", ErrSyntax)
			}
			p.advance()
			if p.isIdentWord("DEFERRED") {
				p.advance()
				fk.InitiallyDeferred = true
				hasInitially = true
				continue
			}
			if p.isIdentWord("IMMEDIATE") {
				p.advance()
				fk.InitiallyDeferred = false
				hasInitially = true
				continue
			}
			return ForeignKeyConstraintDef{}, fmt.Errorf("%w: expected DEFERRED or IMMEDIATE after INITIALLY, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
		}
		break
	}
	if fk.InitiallyDeferred && !fk.Deferrable {
		return ForeignKeyConstraintDef{}, fmt.Errorf("%w: constraint declared INITIALLY DEFERRED must be DEFERRABLE", ErrSyntax)
	}
	return fk, nil
}

func (p *parser) parseFKReferentialAction() (string, error) {
	if p.isIdentWord("CASCADE") {
		p.advance()
		return "CASCADE", nil
	}
	if p.isIdentWord("RESTRICT") {
		p.advance()
		return "RESTRICT", nil
	}
	if p.isIdentWord("NO") {
		p.advance()
		if !p.isIdentWord("ACTION") {
			return "", fmt.Errorf("%w: expected ACTION after NO in FOREIGN KEY action, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
		}
		p.advance()
		return "NO ACTION", nil
	}
	if p.cur.Kind == TokSet {
		p.advance()
		if p.cur.Kind == TokNull {
			p.advance()
			return "SET NULL", nil
		}
		if p.isIdentWord("DEFAULT") {
			return "", fmt.Errorf("%w: FOREIGN KEY SET DEFAULT action is not supported", ErrUnsupportedSQL)
		}
		return "", fmt.Errorf("%w: expected NULL after SET in FOREIGN KEY action, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
	}
	return "", fmt.Errorf("%w: expected CASCADE, RESTRICT, NO ACTION, or SET NULL, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
}

func (p *parser) parseSQLColumnType() (string, int, error) {
	rawType, err := p.expectIdent()
	if err != nil {
		return "", 0, err
	}
	if p.cur.Kind == TokDot {
		p.advance()
		second, err := p.expectIdent()
		if err != nil {
			return "", 0, err
		}
		if strings.EqualFold(rawType, "public") || strings.EqualFold(rawType, "pg_catalog") {
			rawType = second
		} else {
			rawType = rawType + "." + second
		}
	}
	upper := strings.ToUpper(rawType)
	if upper == "DOUBLE" && p.isIdentWord("PRECISION") {
		p.advance()
		upper = "DOUBLE PRECISION"
	} else if upper == "CHARACTER" && p.isIdentWord("VARYING") {
		p.advance()
		upper = "VARCHAR"
	} else if upper == "BIT" && p.isIdentWord("VARYING") {
		p.advance()
		upper = "VARBIT"
	}

	vecDims := 0
	// Handle VECTOR(N), VARCHAR(N), CHAR(N), NUMERIC(p[,s]), DECIMAL(p[,s]), TIMESTAMP(p), TIMESTAMPTZ(p)
	if p.cur.Kind == TokLParen {
		p.advance()
		if p.cur.Kind != TokInt {
			return "", 0, fmt.Errorf("%w: expected integer type parameter for %s, got %q at offset %d", ErrSyntax, upper, p.cur.Raw, p.cur.Pos)
		}
		n, err := strconv.Atoi(p.cur.Raw)
		if err != nil {
			return "", 0, fmt.Errorf("%w: invalid integer type parameter for %s: %q", ErrSyntax, upper, p.cur.Raw)
		}
		p.advance()
		hasSecond := false
		if p.cur.Kind == TokComma {
			if upper != "NUMERIC" && upper != "DECIMAL" {
				return "", 0, fmt.Errorf("%w: type %s does not accept two type parameters", ErrSyntax, upper)
			}
			hasSecond = true
			p.advance()
			if p.cur.Kind != TokInt {
				return "", 0, fmt.Errorf("%w: expected non-negative integer scale for %s, got %q at offset %d", ErrSyntax, upper, p.cur.Raw, p.cur.Pos)
			}
			s, err := strconv.Atoi(p.cur.Raw)
			if err != nil || s < 0 {
				return "", 0, fmt.Errorf("%w: scale for %s must be a non-negative integer, got %q", ErrSyntax, upper, p.cur.Raw)
			}
			p.advance()
		}
		if _, err := p.expect(TokRParen); err != nil {
			return "", 0, err
		}
		switch upper {
		case "VECTOR":
			if n <= 0 {
				return "", 0, fmt.Errorf("%w: type parameter for %s must be a positive integer, got %d", ErrSyntax, upper, n)
			}
			vecDims = n
		case "VARCHAR", "CHAR", "BIT", "VARBIT":
			if n <= 0 {
				return "", 0, fmt.Errorf("%w: type parameter for %s must be a positive integer, got %d", ErrSyntax, upper, n)
			}
		case "NUMERIC", "DECIMAL":
			if n <= 0 {
				return "", 0, fmt.Errorf("%w: precision for %s must be a positive integer, got %d", ErrSyntax, upper, n)
			}
			_ = hasSecond
		case "TIMESTAMP", "TIMESTAMPTZ":
			if n < 0 {
				return "", 0, fmt.Errorf("%w: precision for %s must be a non-negative integer, got %d", ErrSyntax, upper, n)
			}
			// Fall through to allow optional WITH/WITHOUT TIME ZONE after TIMESTAMP(p).
		default:
			return "", 0, fmt.Errorf("%w: type %s does not accept length/dimension parameter", ErrSyntax, upper)
		}
	}

	// Handle TIMESTAMP [(p)] WITH TIME ZONE / TIMESTAMP [(p)] WITHOUT TIME ZONE
	if upper == "TIMESTAMP" && (p.cur.Kind == TokWith || p.isIdentWord("WITHOUT")) {
		withTZ := p.cur.Kind == TokWith
		p.advance()
		if !p.isIdentWord("TIME") {
			return "", 0, fmt.Errorf("%w: expected TIME after TIMESTAMP WITH/WITHOUT, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
		}
		p.advance()
		if !p.isIdentWord("ZONE") {
			return "", 0, fmt.Errorf("%w: expected ZONE after TIMESTAMP WITH/WITHOUT TIME, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
		}
		p.advance()
		if withTZ {
			upper = "TIMESTAMPTZ"
		}
	}

	// Handle SQL-standard ARRAY suffix: e.g. INT ARRAY, TEXT ARRAY[4]
	if p.isIdentWord("ARRAY") {
		p.advance()
		if p.cur.Kind == TokLBracket {
			p.advance()
			if p.cur.Kind != TokInt {
				return "", 0, fmt.Errorf("%w: expected positive integer array dimension after ARRAY for %s, got %q at offset %d", ErrSyntax, upper, p.cur.Raw, p.cur.Pos)
			}
			n, err := strconv.Atoi(p.cur.Raw)
			if err != nil || n <= 0 {
				return "", 0, fmt.Errorf("%w: array dimension for %s must be a positive integer, got %q", ErrSyntax, upper, p.cur.Raw)
			}
			p.advance()
			if _, err := p.expect(TokRBracket); err != nil {
				return "", 0, err
			}
		}
		if p.cur.Kind == TokLBracket || p.isIdentWord("ARRAY") {
			return "", 0, fmt.Errorf("%w: unexpected %q after ARRAY type suffix at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
		}
		if upper == "VECTOR" {
			return "", 0, fmt.Errorf("%w: array type %s[] is not supported", ErrUnsupportedSQL, upper)
		}
		return upper + "[]", 0, nil
	}

	// Handle [] / [N] / [][] array suffixes (and legacy FLOAT32[N] / FLOAT32[] vector alias).
	if p.cur.Kind == TokLBracket {
		dimCount := 0
		firstDim := 0
		for p.cur.Kind == TokLBracket {
			p.advance()
			dim := 0
			if p.cur.Kind != TokRBracket {
				if p.cur.Kind != TokInt {
					return "", 0, fmt.Errorf("%w: expected positive integer array dimension for %s, got %q at offset %d", ErrSyntax, upper, p.cur.Raw, p.cur.Pos)
				}
				n, err := strconv.Atoi(p.cur.Raw)
				if err != nil || n <= 0 {
					return "", 0, fmt.Errorf("%w: array dimension for %s must be a positive integer, got %q", ErrSyntax, upper, p.cur.Raw)
				}
				dim = n
				p.advance()
			}
			if _, err := p.expect(TokRBracket); err != nil {
				return "", 0, err
			}
			if dimCount == 0 {
				firstDim = dim
			}
			dimCount++
		}
		if p.isIdentWord("ARRAY") {
			return "", 0, fmt.Errorf("%w: unexpected ARRAY after [] array type suffix at offset %d", ErrSyntax, p.cur.Pos)
		}
		if upper == "FLOAT32" && dimCount == 1 {
			return "VECTOR", firstDim, nil
		}
		if upper == "VECTOR" {
			return "", 0, fmt.Errorf("%w: array type %s[] is not supported", ErrUnsupportedSQL, upper)
		}
		return upper + strings.Repeat("[]", dimCount), 0, nil
	}

	return upper, vecDims, nil
}

func (p *parser) parseCreateIndex(kind IndexKind, unique bool) (*CreateIndexStmt, error) {
	p.advance() // consume INDEX
	stmt := &CreateIndexStmt{
		Kind:   kind,
		Unique: unique,
	}
	if p.isIdentWord("CONCURRENTLY") {
		p.advance()
		stmt.Concurrently = true
	}
	ine, err := p.parseIfNotExists()
	if err != nil {
		return nil, err
	}
	stmt.IfNotExists = ine

	// PostgreSQL allows omitting the index name (CREATE INDEX ON t (...)); the
	// executor then chooses the default <table>_<cols>_idx name. IF NOT EXISTS
	// requires an explicit name, matching PostgreSQL's grammar.
	if p.cur.Kind != TokOn {
		idxName, err := p.expectIdent()
		if err != nil {
			return nil, err
		}
		stmt.Name = idxName
	} else if stmt.IfNotExists {
		return nil, fmt.Errorf("%w: CREATE INDEX IF NOT EXISTS requires an index name at offset %d", ErrSyntax, p.cur.Pos)
	}

	if _, err := p.expect(TokOn); err != nil {
		return nil, err
	}
	tblName, err := p.parseTableName()
	if err != nil {
		return nil, err
	}
	stmt.Table = tblName

	if _, err := p.expect(TokLParen); err != nil {
		return nil, err
	}
	if p.cur.Kind == TokRParen {
		return nil, fmt.Errorf("%w: CREATE INDEX requires at least one column", ErrSyntax)
	}
	for {
		colPath, err := p.parseDottedIdentPath()
		if err != nil {
			return nil, err
		}
		spec := IndexColumnSpec{Column: colPath}
		if p.isIdentWord("COLLATE") {
			if _, err := p.parseCollateClause(); err != nil {
				return nil, err
			}
		}
		if p.cur.Kind == TokAsc {
			p.advance()
		} else if p.cur.Kind == TokDesc {
			spec.Desc = true
			p.advance()
		}
		stmt.Columns = append(stmt.Columns, spec)
		if p.cur.Kind == TokComma {
			p.advance()
			continue
		}
		break
	}
	if _, err := p.expect(TokRParen); err != nil {
		return nil, err
	}

	if p.cur.Kind == TokWith {
		opts, err := p.parseWithOptions()
		if err != nil {
			return nil, err
		}
		stmt.Options = opts
	}
	if p.cur.Kind == TokWhere {
		p.advance()
		whereExpr, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		stmt.Where = whereExpr
	}
	return stmt, nil
}

func (p *parser) parseDottedIdentPath() (string, error) {
	first, err := p.expectIdent()
	if err != nil {
		return "", err
	}
	if p.cur.Kind != TokDot {
		return first, nil
	}
	var sb strings.Builder
	sb.WriteString(first)
	for p.cur.Kind == TokDot {
		p.advance()
		part, err := p.expectIdent()
		if err != nil {
			return "", err
		}
		sb.WriteByte('.')
		sb.WriteString(part)
	}
	return sb.String(), nil
}

func (p *parser) parseWithOptions() ([]DDLOption, error) {
	if _, err := p.expect(TokWith); err != nil {
		return nil, err
	}
	if _, err := p.expect(TokLParen); err != nil {
		return nil, err
	}
	if p.cur.Kind == TokRParen {
		return nil, fmt.Errorf("%w: WITH option list cannot be empty", ErrSyntax)
	}
	var opts []DDLOption
	seen := make(map[string]struct{}, 4)
	for {
		key, err := p.expectIdent()
		if err != nil {
			return nil, err
		}
		normKey := strings.ToLower(strings.TrimSpace(key))
		if _, dup := seen[normKey]; dup {
			return nil, fmt.Errorf("%w: duplicate WITH option %q", ErrSyntax, normKey)
		}
		seen[normKey] = struct{}{}
		if _, err := p.expect(TokEq); err != nil {
			return nil, err
		}
		opt := DDLOption{Key: normKey}
		if p.cur.Kind == TokLParen {
			p.advance()
			if p.cur.Kind == TokRParen {
				return nil, fmt.Errorf("%w: WITH option %q list cannot be empty", ErrSyntax, normKey)
			}
			opt.IsList = true
			for {
				val, err := p.parseDDLOptionScalar()
				if err != nil {
					return nil, err
				}
				dir := DDLListDirNone
				if p.cur.Kind == TokAsc {
					dir = DDLListDirAsc
					p.advance()
				} else if p.cur.Kind == TokDesc {
					dir = DDLListDirDesc
					p.advance()
				}
				opt.List = append(opt.List, val)
				opt.Dirs = append(opt.Dirs, dir)
				if p.cur.Kind == TokComma {
					p.advance()
					continue
				}
				break
			}
			if _, err := p.expect(TokRParen); err != nil {
				return nil, err
			}
		} else {
			val, err := p.parseDDLOptionScalar()
			if err != nil {
				return nil, err
			}
			opt.Value = val
		}
		opts = append(opts, opt)
		if p.cur.Kind == TokComma {
			p.advance()
			continue
		}
		break
	}
	if _, err := p.expect(TokRParen); err != nil {
		return nil, err
	}
	return opts, nil
}

func (p *parser) parseDDLOptionScalar() (string, error) {
	switch p.cur.Kind {
	case TokString:
		val := unescapeSQLQuote(p.cur.Raw, '\'')
		p.advance()
		return val, nil
	case TokInt, TokFloat:
		val := p.cur.Raw
		p.advance()
		return val, nil
	case TokMinus:
		p.advance()
		if p.cur.Kind != TokInt && p.cur.Kind != TokFloat {
			return "", fmt.Errorf("%w: expected number after '-', got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
		}
		val := "-" + p.cur.Raw
		p.advance()
		return val, nil
	case TokTrue:
		p.advance()
		return "true", nil
	case TokFalse:
		p.advance()
		return "false", nil
	case TokIdent, TokQuotedIdent:
		return p.expectIdent()
	default:
		if isSoftIdentKeyword(p.cur.Kind) || p.cur.Kind == TokFull {
			val := p.cur.Raw
			p.advance()
			return val, nil
		}
		return "", fmt.Errorf("%w: expected option value, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
	}
}

func exprContainsWindow(e Expr) bool {
	if e == nil {
		return false
	}
	switch n := e.(type) {
	case *WindowExpr:
		return true
	case *BinaryExpr:
		return exprContainsWindow(n.Left) || exprContainsWindow(n.Right)
	case *UnaryExpr:
		return exprContainsWindow(n.Child)
	case *InExpr:
		if exprContainsWindow(n.Child) {
			return true
		}
		for _, item := range n.List {
			if exprContainsWindow(item) {
				return true
			}
		}
	case *InSubqueryExpr:
		return exprContainsWindow(n.Child)
	case *resolvedInSubqueryExpr:
		return exprContainsWindow(n.Child)
	case *resolvedExistsExpr:
		for _, oe := range n.OuterExprs {
			if exprContainsWindow(oe) {
				return true
			}
		}
	case *BetweenExpr:
		return exprContainsWindow(n.Child) || exprContainsWindow(n.Low) || exprContainsWindow(n.High)
	case *LikeExpr:
		return exprContainsWindow(n.Child) || exprContainsWindow(n.Pattern)
	case *JSONPathExpr:
		return exprContainsWindow(n.Target)
	case *FuncExpr:
		for _, a := range n.Args {
			if exprContainsWindow(a) {
				return true
			}
		}
	case *CastExpr:
		return exprContainsWindow(n.Expr)
	case *ArrayExpr:
		for _, elem := range n.Elements {
			if exprContainsWindow(elem) {
				return true
			}
		}
	case *SubscriptExpr:
		return exprContainsWindow(n.Target) || exprContainsWindow(n.Index)
	case *CaseExpr:
		if exprContainsWindow(n.Operand) || exprContainsWindow(n.Else) {
			return true
		}
		for _, w := range n.Whens {
			if exprContainsWindow(w.Cond) || exprContainsWindow(w.Result) {
				return true
			}
		}
	}
	return false
}

func exprNeedsExtended(e Expr) bool {
	if e == nil {
		return false
	}
	switch n := e.(type) {
	case *WindowExpr, *SubqueryExpr, *InSubqueryExpr, *ExistsExpr:
		return true
	case *BinaryExpr:
		return exprNeedsExtended(n.Left) || exprNeedsExtended(n.Right)
	case *UnaryExpr:
		return exprNeedsExtended(n.Child)
	case *InExpr:
		if exprNeedsExtended(n.Child) {
			return true
		}
		for _, item := range n.List {
			if exprNeedsExtended(item) {
				return true
			}
		}
	case *BetweenExpr:
		return exprNeedsExtended(n.Child) || exprNeedsExtended(n.Low) || exprNeedsExtended(n.High)
	case *LikeExpr:
		return exprNeedsExtended(n.Child) || exprNeedsExtended(n.Pattern)
	case *JSONPathExpr:
		return exprNeedsExtended(n.Target)
	case *FuncExpr:
		if len(n.OrderBy) > 0 || len(n.WithinGroup) > 0 {
			return true
		}
		switch n.Name {
		case "ARRAY_AGG", "STRING_AGG", "JSONB_AGG", "JSON_AGG", "PERCENTILE_CONT", "PERCENTILE_DISC":
			return true
		}
		for _, a := range n.Args {
			if exprNeedsExtended(a) {
				return true
			}
		}
	case *CastExpr:
		return exprNeedsExtended(n.Expr)
	case *ArrayExpr:
		for _, elem := range n.Elements {
			if exprNeedsExtended(elem) {
				return true
			}
		}
	case *SubscriptExpr:
		return exprNeedsExtended(n.Target) || exprNeedsExtended(n.Index)
	case *CaseExpr:
		if exprNeedsExtended(n.Operand) || exprNeedsExtended(n.Else) {
			return true
		}
		for _, w := range n.Whens {
			if exprNeedsExtended(w.Cond) || exprNeedsExtended(w.Result) {
				return true
			}
		}
	}
	return false
}

func selectExprsNeedExtended(stmt *SelectStmt) bool {
	for _, item := range stmt.Select {
		if item.Star && item.Expr != nil {
			return true // qualified star: expanded by the extended executor
		}
		if !item.Star && exprNeedsExtended(item.Expr) {
			return true
		}
	}
	if exprNeedsExtended(stmt.Where) || exprNeedsExtended(stmt.Having) {
		return true
	}
	for _, ge := range stmt.GroupBy {
		if exprNeedsExtended(ge) {
			return true
		}
	}
	for _, ob := range stmt.OrderBy {
		if exprNeedsExtended(ob.Expr) {
			return true
		}
	}
	return false
}

// splitSQLStatements splits a SQL string on top-level semicolons while
// respecting single-quoted strings, double-quoted/backtick identifiers, and
// '--' / '/* ... */' comments. Returns nil, nil when src contains at most one
// statement (zero-allocation fast path for single statements).
func splitSQLStatements(src string) ([]string, error) {
	if !strings.ContainsRune(src, ';') {
		return nil, nil
	}
	var stmts []string
	n := len(src)
	start := 0
	i := 0
	for i < n {
		c := src[i]
		switch c {
		case '\'':
			i++
			for i < n {
				if src[i] == '\'' {
					if i+1 < n && src[i+1] == '\'' {
						i += 2
						continue
					}
					i++
					break
				}
				i++
			}
		case '"', '`':
			q := c
			i++
			for i < n {
				if src[i] == q {
					if i+1 < n && src[i+1] == q {
						i += 2
						continue
					}
					i++
					break
				}
				i++
			}
		case '$':
			if tagEnd, ok := scanDollarQuoteTag(src, i); ok {
				tag := src[i:tagEnd]
				closeIdx := strings.Index(src[tagEnd:], tag)
				if closeIdx < 0 {
					return nil, fmt.Errorf("%w: unterminated dollar-quoted string at offset %d", ErrSyntax, i)
				}
				i = tagEnd + closeIdx + len(tag)
				continue
			}
			i++
		case '-':
			if i+1 < n && src[i+1] == '-' {
				i += 2
				for i < n && src[i] != '\n' {
					i++
				}
			} else {
				i++
			}
		case '/':
			if i+1 < n && src[i+1] == '*' {
				pos := i
				i += 2
				closed := false
				for i+1 < n {
					if src[i] == '*' && src[i+1] == '/' {
						i += 2
						closed = true
						break
					}
					i++
				}
				if !closed {
					return nil, fmt.Errorf("%w: unterminated block comment at offset %d", ErrSyntax, pos)
				}
			} else {
				i++
			}
		case ';':
			seg := src[start:i]
			if pos, ok := skipSQLSpaceAndComments(seg, 0); !ok || pos < len(seg) {
				stmts = append(stmts, seg)
			}
			i++
			start = i
		default:
			i++
		}
	}
	if start < n {
		seg := src[start:n]
		if pos, ok := skipSQLSpaceAndComments(seg, 0); !ok || pos < len(seg) {
			stmts = append(stmts, seg)
		}
	}
	if len(stmts) <= 1 {
		return nil, nil
	}
	return stmts, nil
}

func postJoinUnnestNeedsExtended(stmt *SelectStmt, u *UnnestClause) bool {
	if u == nil || !u.AfterJoin || stmt.Join == nil {
		return false
	}
	if dot := strings.IndexByte(u.Path, '.'); dot >= 0 {
		prefix := u.Path[:dot]
		if prefix == stmt.Join.Alias || prefix == stmt.Join.Table {
			return true
		}
		if prefix == stmt.From.Alias || prefix == stmt.From.Name {
			return false
		}
	}
	return false
}

// appendOnJoin attaches an ON-based join; later joins chain left-associatively
// through ExtraJoins, which execMemJoin applies to the accumulated source.
func appendOnJoin(stmt *SelectStmt, j *JoinClause) {
	if j.IsRight || j.IsFull || j.Subquery != nil || j.TableFunc != nil || j.OnExpr != nil || stmt.Join != nil || j.Lateral {
		stmt.HasExtended = true
	}
	if stmt.Join == nil {
		stmt.Join = j
	} else {
		stmt.ExtraJoins = append(stmt.ExtraJoins, j)
	}
}

// parenFromIsJoinGroup reports whether the "(" at the cursor opens a
// parenthesized join group rather than a subquery or VALUES source.
func (p *parser) parenFromIsJoinGroup() bool {
	saved := *p
	defer func() { *p = saved }()
	for p.cur.Kind == TokLParen {
		p.advance()
	}
	return p.cur.Kind != TokValues && !p.isQueryStart()
}

// parseFromJoinGroup parses "( source [join ...] )" (nested parens allowed)
// into stmt, flattening to From/Join/ExtraJoins in left-associative order.
func (p *parser) parseFromJoinGroup(stmt *SelectStmt, depth int) error {
	if depth >= maxParenthesizedSelectDepth {
		return fmt.Errorf("%w: parenthesized FROM nesting depth exceeds %d", ErrSyntax, maxParenthesizedSelectDepth)
	}
	if _, err := p.expect(TokLParen); err != nil {
		return err
	}
	if p.cur.Kind == TokLParen {
		if err := p.parseFromJoinGroup(stmt, depth+1); err != nil {
			return err
		}
	} else if err := p.parseGroupPrimary(&stmt.From); err != nil {
		return err
	}
	stmt.HasExtended = true
	for {
		switch p.cur.Kind {
		case TokInner, TokLeft, TokRight, TokFull, TokJoin:
			j, err := p.parseJoin()
			if err != nil {
				return err
			}
			appendOnJoin(stmt, j)
		case TokCross:
			p.advance()
			if _, err := p.expect(TokJoin); err != nil {
				return err
			}
			j, err := p.parseCrossJoinTarget()
			if err != nil {
				return err
			}
			appendOnJoin(stmt, j)
		default:
			_, err := p.expect(TokRParen)
			return err
		}
	}
}

// parseGroupPrimary parses the first table (or table function) of a join group.
func (p *parser) parseGroupPrimary(ref *TableRef) error {
	name, err := p.parseTableName()
	if err != nil {
		return err
	}
	isFunc := p.cur.Kind == TokLParen
	if isFunc {
		if ref.TableFunc, err = p.parseTableFuncArgs(name); err != nil {
			return err
		}
	} else {
		ref.Name = name
		ref.Alias = bareTableQualifier(name)
	}
	if isFunc {
		if ref.Alias, ref.ColumnAliases, err = p.parseTableFuncAliasAndCols(ref.TableFunc); err != nil {
			return err
		}
	} else if p.cur.Kind == TokAs || p.isBareAlias() {
		if p.cur.Kind == TokAs {
			p.advance()
		}
		if ref.Alias, err = p.expectIdent(); err != nil {
			return err
		}
	}
	return nil
}

// parseParenDerivedSource parses the body of a derived source after "(" up to
// and including ")": a subquery or a VALUES list.
func (p *parser) parseParenDerivedSource() (*SelectStmt, error) {
	var sub *SelectStmt
	var err error
	wasParen := false
	switch {
	case p.cur.Kind == TokValues:
		sub, err = p.parseValuesStmt()
	case p.cur.Kind == TokLParen && p.parenWrapsValues():
		// ((VALUES ...)): unwrap the extra parentheses.
		wasParen = true
		n := 0
		for p.cur.Kind == TokLParen && n < maxParenthesizedSelectDepth {
			p.advance()
			n++
		}
		if sub, err = p.parseValuesStmt(); err != nil {
			return nil, err
		}
		for ; n > 0; n-- {
			if _, err = p.expect(TokRParen); err != nil {
				return nil, err
			}
		}
	case p.isQueryStart() || p.cur.Kind == TokLParen:
		wasParen = p.cur.Kind == TokLParen
		sub, err = p.parseQueryWithSetOps()
	default:
		return nil, fmt.Errorf("%w: parenthesized FROM source is not supported", ErrUnsupportedSQL)
	}
	if err != nil {
		return nil, err
	}
	sub, err = p.parseSetOpTail(sub, wasParen)
	if err != nil {
		return nil, err
	}
	if _, err := p.expect(TokRParen); err != nil {
		return nil, err
	}
	return sub, nil
}

// parseValuesSource parses VALUES (..), (..) [ORDER BY/LIMIT/OFFSET] into a
// SelectStmt whose Values hold the rows and whose Select items name the
// default columns column1, column2, ... (used for static schema inference).
func (p *parser) parseValuesSource() (*SelectStmt, error) {
	if _, err := p.expect(TokValues); err != nil {
		return nil, err
	}
	var rows [][]Expr
	for {
		if _, err := p.expect(TokLParen); err != nil {
			return nil, err
		}
		var row []Expr
		for {
			e, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			row = append(row, e)
			if p.cur.Kind != TokComma {
				break
			}
			p.advance()
		}
		if _, err := p.expect(TokRParen); err != nil {
			return nil, err
		}
		if len(rows) > 0 && len(row) != len(rows[0]) {
			return nil, fmt.Errorf("%w: VALUES lists must all be the same length (expected %d, got %d)", ErrSyntax, len(rows[0]), len(row))
		}
		rows = append(rows, row)
		if p.cur.Kind != TokComma {
			break
		}
		p.advance()
	}
	items := make([]SelectItem, len(rows[0]))
	for i, e := range rows[0] {
		items[i] = SelectItem{Expr: e, Alias: fmt.Sprintf("column%d", i+1)}
	}
	vals := &SelectStmt{Select: items, Values: rows, HasExtended: true, NumParam: p.maxParamIdx}
	orderBy, err := p.parseOrderByClause()
	if err != nil {
		return nil, err
	}
	limit, offset, err := p.parseLimitOffsetClauses()
	if err != nil {
		return nil, err
	}
	if len(orderBy) == 0 && limit == nil && offset == nil {
		return vals, nil
	}
	return &SelectStmt{
		Select:      []SelectItem{{Star: true}},
		From:        TableRef{Subquery: vals, Alias: "__values"},
		OrderBy:     orderBy,
		Limit:       limit,
		Offset:      offset,
		HasExtended: true,
		NumParam:    p.maxParamIdx,
	}, nil
}

// parenWrapsValues reports whether the "(" at the cursor (possibly nested)
// directly wraps a VALUES list.
func (p *parser) parenWrapsValues() bool {
	saved := *p
	defer func() { *p = saved }()
	for p.cur.Kind == TokLParen {
		p.advance()
	}
	return p.cur.Kind == TokValues
}
