package sql

import (
	"fmt"
	"strconv"
	"strings"
)

// TokenKind identifies the lexical category of a SQL token.
type TokenKind uint16

const (
	TokEOF TokenKind = iota
	TokError

	// Literals & identifiers
	TokIdent
	TokQuotedIdent
	TokString
	TokInt
	TokFloat
	TokParamQ // ?
	TokParamN // $1, $2, ...

	// Punctuation & operators
	TokLParen        // (
	TokRParen        // )
	TokLBracket      // [
	TokRBracket      // ]
	TokComma         // ,
	TokDot           // .
	TokSemicolon     // ;
	TokPlus          // +
	TokMinus         // -
	TokStar          // *
	TokSlash         // /
	TokPercent       // %
	TokEq            // =
	TokFatArrow      // =>
	TokNeq           // != or <>
	TokLt            // <
	TokLte           // <=
	TokGt            // >
	TokGte           // >=
	TokArrow         // ->
	TokDoubleArrow   // ->>
	TokDoubleColon   // ::
	TokConcat        // ||
	TokAmp           // &
	TokPipe          // |
	TokHash          // #
	TokTilde         // ~
	TokTildeStar     // ~*
	TokBangTilde     // !~
	TokBangTildeStar // !~*
	TokLShift        // <<
	TokRShift        // >>
	TokCaret         // ^
	TokAtAt          // @@
	TokAtGt          // @>
	TokLtAt          // <@
	TokQPipe         // ?|
	TokQAmp          // ?&
	TokHashMinus     // #-

	// Keywords
	TokSelect
	TokDistinct
	TokFrom
	TokAs
	TokWhere
	TokAnd
	TokOr
	TokNot
	TokIs
	TokNull
	TokTrue
	TokFalse
	TokIn
	TokBetween
	TokLike
	TokILike
	TokGroup
	TokBy
	TokHaving
	TokOrder
	TokAsc
	TokDesc
	TokNulls
	TokFirst
	TokLast
	TokLimit
	TokOffset
	TokJoin
	TokInner
	TokLeft
	TokRight
	TokFull
	TokOuter
	TokCross
	TokOn
	TokUnnest
	TokCase
	TokWhen
	TokThen
	TokElse
	TokEnd
	TokCast
	TokExplain
	TokInsert
	TokInto
	TokValues
	TokUpdate
	TokSet
	TokDelete
	TokWith
	TokRecursive
	TokOver
	TokPartition
	TokRows
	TokRange
	TokExists
	TokCreate
	TokReplace
	TokView
	TokDrop
	TokAlter
	TokAdd
	TokColumn
	TokTruncate
	TokShow
	TokBegin
	TokCommit
	TokRollback
)

// Token is a zero-copy lexical token whose Raw string slices directly into the
// original SQL input string.
type Token struct {
	Kind  TokenKind
	Quote byte
	Raw   string
	Pos   int
}

// Lexer is a zero-copy, allocation-free SQL scanner.
type Lexer struct {
	src string
	pos int
}

// NewLexer creates a Lexer over src without copying or allocating.
func NewLexer(src string) Lexer {
	return Lexer{src: src}
}

func (l *Lexer) skipWhitespaceAndComments() error {
	s := l.src
	n := len(s)
	for l.pos < n {
		c := s[l.pos]
		if c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f' {
			l.pos++
			continue
		}
		if c == '-' && l.pos+1 < n && s[l.pos+1] == '-' {
			l.pos += 2
			for l.pos < n && s[l.pos] != '\n' {
				l.pos++
			}
			continue
		}
		if c == '/' && l.pos+1 < n && s[l.pos+1] == '*' {
			start := l.pos
			l.pos += 2
			closed := false
			for l.pos+1 < n {
				if s[l.pos] == '*' && s[l.pos+1] == '/' {
					l.pos += 2
					closed = true
					break
				}
				l.pos++
			}
			if !closed {
				return fmt.Errorf("%w: unterminated block comment at offset %d", ErrSyntax, start)
			}
			continue
		}
		break
	}
	return nil
}

// Next returns the next token from the input.
func (l *Lexer) Next() Token {
	if err := l.skipWhitespaceAndComments(); err != nil {
		return Token{Kind: TokError, Raw: err.Error(), Pos: l.pos}
	}
	s := l.src
	n := len(s)
	if l.pos >= n {
		return Token{Kind: TokEOF, Pos: l.pos}
	}

	start := l.pos
	c := s[l.pos]

	// PostgreSQL escape string literal: E'...' or e'...'
	if (c == 'E' || c == 'e') && l.pos+1 < n && s[l.pos+1] == '\'' {
		l.pos += 2
		for l.pos < n {
			if s[l.pos] == '\\' && l.pos+1 < n {
				l.pos += 2
				continue
			}
			if s[l.pos] == '\'' {
				if l.pos+1 < n && s[l.pos+1] == '\'' {
					l.pos += 2
					continue
				}
				l.pos++
				return Token{Kind: TokString, Quote: 'E', Raw: s[start+2 : l.pos-1], Pos: start}
			}
			l.pos++
		}
		return Token{Kind: TokError, Raw: "unterminated escape string literal", Pos: start}
	}

	// Single-quoted string literal.
	if c == '\'' {
		l.pos++
		for l.pos < n {
			if s[l.pos] == '\'' {
				if l.pos+1 < n && s[l.pos+1] == '\'' {
					l.pos += 2
					continue
				}
				l.pos++
				return Token{Kind: TokString, Raw: s[start+1 : l.pos-1], Pos: start}
			}
			l.pos++
		}
		return Token{Kind: TokError, Raw: "unterminated string literal", Pos: start}
	}

	// Double-quoted or backtick-quoted identifier.
	if c == '"' || c == '`' {
		quote := c
		l.pos++
		for l.pos < n {
			if s[l.pos] == quote {
				if l.pos+1 < n && s[l.pos+1] == quote {
					l.pos += 2
					continue
				}
				l.pos++
				return Token{Kind: TokQuotedIdent, Quote: quote, Raw: s[start+1 : l.pos-1], Pos: start}
			}
			l.pos++
		}
		return Token{Kind: TokError, Raw: "unterminated quoted identifier", Pos: start}
	}

	// Positional parameter (?) or JSONB key-existence operators (?, ?|, ?&).
	if c == '?' {
		l.pos++
		if l.pos < n && s[l.pos] == '|' {
			l.pos++
			return Token{Kind: TokQPipe, Raw: s[start:l.pos], Pos: start}
		}
		if l.pos < n && s[l.pos] == '&' {
			l.pos++
			return Token{Kind: TokQAmp, Raw: s[start:l.pos], Pos: start}
		}
		return Token{Kind: TokParamQ, Raw: s[start:l.pos], Pos: start}
	}

	// Dollar-quoted string literal ($$...$$ or $tag$...$tag$) or numbered parameter ($1, $2, ...).
	if c == '$' {
		if tagEnd, ok := scanDollarQuoteTag(s, start); ok {
			tag := s[start:tagEnd]
			bodyStart := tagEnd
			closeIdx := strings.Index(s[bodyStart:], tag)
			if closeIdx < 0 {
				l.pos = n
				return Token{Kind: TokError, Raw: "unterminated dollar-quoted string", Pos: start}
			}
			bodyEnd := bodyStart + closeIdx
			l.pos = bodyEnd + len(tag)
			return Token{Kind: TokString, Quote: '$', Raw: s[bodyStart:bodyEnd], Pos: start}
		}
		l.pos++
		dStart := l.pos
		for l.pos < n && s[l.pos] >= '0' && s[l.pos] <= '9' {
			l.pos++
		}
		if l.pos == dStart {
			return Token{Kind: TokError, Raw: "expected parameter index after $", Pos: start}
		}
		return Token{Kind: TokParamN, Raw: s[dStart:l.pos], Pos: start}
	}

	// Numeric literal (int or float).
	if c >= '0' && c <= '9' {
		isFloat := false
		for l.pos < n && s[l.pos] >= '0' && s[l.pos] <= '9' {
			l.pos++
		}
		if l.pos < n && s[l.pos] == '.' {
			if l.pos+1 < n && s[l.pos+1] >= '0' && s[l.pos+1] <= '9' {
				isFloat = true
				l.pos++
				for l.pos < n && s[l.pos] >= '0' && s[l.pos] <= '9' {
					l.pos++
				}
			}
		}
		if l.pos < n && (s[l.pos] == 'e' || s[l.pos] == 'E') {
			isFloat = true
			l.pos++
			if l.pos < n && (s[l.pos] == '+' || s[l.pos] == '-') {
				l.pos++
			}
			eStart := l.pos
			for l.pos < n && s[l.pos] >= '0' && s[l.pos] <= '9' {
				l.pos++
			}
			if l.pos == eStart {
				return Token{Kind: TokError, Raw: "invalid exponent in number literal", Pos: start}
			}
		}
		if isFloat {
			return Token{Kind: TokFloat, Raw: s[start:l.pos], Pos: start}
		}
		return Token{Kind: TokInt, Raw: s[start:l.pos], Pos: start}
	}

	// Identifier or keyword.
	if isIdentStart(c) {
		l.pos++
		for l.pos < n && isIdentPart(s[l.pos]) {
			l.pos++
		}
		raw := s[start:l.pos]
		if kw := lookupKeyword(raw); kw != TokIdent {
			return Token{Kind: kw, Raw: raw, Pos: start}
		}
		return Token{Kind: TokIdent, Raw: raw, Pos: start}
	}

	// Operators & punctuation.
	l.pos++
	switch c {
	case '(':
		return Token{Kind: TokLParen, Raw: s[start:l.pos], Pos: start}
	case ')':
		return Token{Kind: TokRParen, Raw: s[start:l.pos], Pos: start}
	case '[':
		return Token{Kind: TokLBracket, Raw: s[start:l.pos], Pos: start}
	case ']':
		return Token{Kind: TokRBracket, Raw: s[start:l.pos], Pos: start}
	case ',':
		return Token{Kind: TokComma, Raw: s[start:l.pos], Pos: start}
	case '.':
		return Token{Kind: TokDot, Raw: s[start:l.pos], Pos: start}
	case ';':
		return Token{Kind: TokSemicolon, Raw: s[start:l.pos], Pos: start}
	case '+':
		return Token{Kind: TokPlus, Raw: s[start:l.pos], Pos: start}
	case '*':
		return Token{Kind: TokStar, Raw: s[start:l.pos], Pos: start}
	case '/':
		return Token{Kind: TokSlash, Raw: s[start:l.pos], Pos: start}
	case '%':
		return Token{Kind: TokPercent, Raw: s[start:l.pos], Pos: start}
	case '=':
		if l.pos < n && s[l.pos] == '>' {
			l.pos++
			return Token{Kind: TokFatArrow, Raw: s[start:l.pos], Pos: start}
		}
		return Token{Kind: TokEq, Raw: s[start:l.pos], Pos: start}
	case '-':
		if l.pos < n && s[l.pos] == '>' {
			l.pos++
			if l.pos < n && s[l.pos] == '>' {
				l.pos++
				return Token{Kind: TokDoubleArrow, Raw: s[start:l.pos], Pos: start}
			}
			return Token{Kind: TokArrow, Raw: s[start:l.pos], Pos: start}
		}
		return Token{Kind: TokMinus, Raw: s[start:l.pos], Pos: start}
	case '!':
		if l.pos < n && s[l.pos] == '=' {
			l.pos++
			return Token{Kind: TokNeq, Raw: s[start:l.pos], Pos: start}
		}
		if l.pos < n && s[l.pos] == '~' {
			l.pos++
			if l.pos < n && s[l.pos] == '*' {
				l.pos++
				return Token{Kind: TokBangTildeStar, Raw: s[start:l.pos], Pos: start}
			}
			return Token{Kind: TokBangTilde, Raw: s[start:l.pos], Pos: start}
		}
		return Token{Kind: TokError, Raw: "unexpected character '!'", Pos: start}
	case '&':
		return Token{Kind: TokAmp, Raw: s[start:l.pos], Pos: start}
	case '|':
		if l.pos < n && s[l.pos] == '|' {
			l.pos++
			return Token{Kind: TokConcat, Raw: s[start:l.pos], Pos: start}
		}
		return Token{Kind: TokPipe, Raw: s[start:l.pos], Pos: start}
	case '#':
		if l.pos < n && s[l.pos] == '-' {
			l.pos++
			return Token{Kind: TokHashMinus, Raw: s[start:l.pos], Pos: start}
		}
		return Token{Kind: TokHash, Raw: s[start:l.pos], Pos: start}
	case '^':
		return Token{Kind: TokCaret, Raw: s[start:l.pos], Pos: start}
	case '~':
		if l.pos < n && s[l.pos] == '*' {
			l.pos++
			return Token{Kind: TokTildeStar, Raw: s[start:l.pos], Pos: start}
		}
		return Token{Kind: TokTilde, Raw: s[start:l.pos], Pos: start}
	case ':':
		if l.pos < n && s[l.pos] == ':' {
			l.pos++
			return Token{Kind: TokDoubleColon, Raw: s[start:l.pos], Pos: start}
		}
		return Token{Kind: TokError, Raw: "unexpected character ':'", Pos: start}
	case '<':
		if l.pos < n && s[l.pos] == '=' {
			l.pos++
			return Token{Kind: TokLte, Raw: s[start:l.pos], Pos: start}
		}
		if l.pos < n && s[l.pos] == '>' {
			l.pos++
			return Token{Kind: TokNeq, Raw: s[start:l.pos], Pos: start}
		}
		if l.pos < n && s[l.pos] == '<' {
			l.pos++
			return Token{Kind: TokLShift, Raw: s[start:l.pos], Pos: start}
		}
		if l.pos < n && s[l.pos] == '@' {
			l.pos++
			return Token{Kind: TokLtAt, Raw: s[start:l.pos], Pos: start}
		}
		return Token{Kind: TokLt, Raw: s[start:l.pos], Pos: start}
	case '>':
		if l.pos < n && s[l.pos] == '=' {
			l.pos++
			return Token{Kind: TokGte, Raw: s[start:l.pos], Pos: start}
		}
		if l.pos < n && s[l.pos] == '>' {
			l.pos++
			return Token{Kind: TokRShift, Raw: s[start:l.pos], Pos: start}
		}
		return Token{Kind: TokGt, Raw: s[start:l.pos], Pos: start}
	case '@':
		if l.pos < n && s[l.pos] == '@' {
			l.pos++
			return Token{Kind: TokAtAt, Raw: s[start:l.pos], Pos: start}
		}
		if l.pos < n && s[l.pos] == '>' {
			l.pos++
			return Token{Kind: TokAtGt, Raw: s[start:l.pos], Pos: start}
		}
		return Token{Kind: TokError, Raw: "unexpected character '@'", Pos: start}
	default:
		return Token{Kind: TokError, Raw: fmt.Sprintf("unexpected character %q", c), Pos: start}
	}
}

func isIdentStart(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_'
}

func scanDollarQuoteTag(s string, pos int) (int, bool) {
	if pos >= len(s) || s[pos] != '$' {
		return 0, false
	}
	i := pos + 1
	if i < len(s) && s[i] == '$' {
		return i + 1, true
	}
	if i >= len(s) || (!isIdentStart(s[i]) && s[i] < 0x80) {
		return 0, false
	}
	i++
	for i < len(s) && (isIdentStart(s[i]) || (s[i] >= '0' && s[i] <= '9') || s[i] >= 0x80) {
		i++
	}
	if i < len(s) && s[i] == '$' {
		return i + 1, true
	}
	return 0, false
}

func isIdentPart(c byte) bool {
	return isIdentStart(c) || (c >= '0' && c <= '9')
}

// eqFoldASCII compares raw against an uppercase ASCII literal with zero allocations.
func eqFoldASCII(raw, upper string) bool {
	if len(raw) != len(upper) {
		return false
	}
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if c >= 'a' && c <= 'z' {
			c -= 'a' - 'A'
		}
		if c != upper[i] {
			return false
		}
	}
	return true
}

func lookupKeyword(raw string) TokenKind {
	switch len(raw) {
	case 2:
		if eqFoldASCII(raw, "AS") {
			return TokAs
		}
		if eqFoldASCII(raw, "BY") {
			return TokBy
		}
		if eqFoldASCII(raw, "IN") {
			return TokIn
		}
		if eqFoldASCII(raw, "IS") {
			return TokIs
		}
		if eqFoldASCII(raw, "ON") {
			return TokOn
		}
		if eqFoldASCII(raw, "OR") {
			return TokOr
		}
	case 3:
		if eqFoldASCII(raw, "ADD") {
			return TokAdd
		}
		if eqFoldASCII(raw, "AND") {
			return TokAnd
		}
		if eqFoldASCII(raw, "ASC") {
			return TokAsc
		}
		if eqFoldASCII(raw, "END") {
			return TokEnd
		}
		if eqFoldASCII(raw, "NOT") {
			return TokNot
		}
		if eqFoldASCII(raw, "SET") {
			return TokSet
		}
	case 4:
		if eqFoldASCII(raw, "CASE") {
			return TokCase
		}
		if eqFoldASCII(raw, "CAST") {
			return TokCast
		}
		if eqFoldASCII(raw, "DESC") {
			return TokDesc
		}
		if eqFoldASCII(raw, "DROP") {
			return TokDrop
		}
		if eqFoldASCII(raw, "ELSE") {
			return TokElse
		}
		if eqFoldASCII(raw, "FROM") {
			return TokFrom
		}
		if eqFoldASCII(raw, "FULL") {
			return TokFull
		}
		if eqFoldASCII(raw, "INTO") {
			return TokInto
		}
		if eqFoldASCII(raw, "JOIN") {
			return TokJoin
		}
		if eqFoldASCII(raw, "LAST") {
			return TokLast
		}
		if eqFoldASCII(raw, "LEFT") {
			return TokLeft
		}
		if eqFoldASCII(raw, "LIKE") {
			return TokLike
		}
		if eqFoldASCII(raw, "NULL") {
			return TokNull
		}
		if eqFoldASCII(raw, "OVER") {
			return TokOver
		}
		if eqFoldASCII(raw, "ROWS") {
			return TokRows
		}
		if eqFoldASCII(raw, "SHOW") {
			return TokShow
		}
		if eqFoldASCII(raw, "THEN") {
			return TokThen
		}
		if eqFoldASCII(raw, "TRUE") {
			return TokTrue
		}
		if eqFoldASCII(raw, "VIEW") {
			return TokView
		}
		if eqFoldASCII(raw, "WHEN") {
			return TokWhen
		}
		if eqFoldASCII(raw, "WITH") {
			return TokWith
		}
	case 5:
		if eqFoldASCII(raw, "ALTER") {
			return TokAlter
		}
		if eqFoldASCII(raw, "BEGIN") {
			return TokBegin
		}
		if eqFoldASCII(raw, "CROSS") {
			return TokCross
		}
		if eqFoldASCII(raw, "FALSE") {
			return TokFalse
		}
		if eqFoldASCII(raw, "FIRST") {
			return TokFirst
		}
		if eqFoldASCII(raw, "GROUP") {
			return TokGroup
		}
		if eqFoldASCII(raw, "ILIKE") {
			return TokILike
		}
		if eqFoldASCII(raw, "INNER") {
			return TokInner
		}
		if eqFoldASCII(raw, "LIMIT") {
			return TokLimit
		}
		if eqFoldASCII(raw, "NULLS") {
			return TokNulls
		}
		if eqFoldASCII(raw, "ORDER") {
			return TokOrder
		}
		if eqFoldASCII(raw, "OUTER") {
			return TokOuter
		}
		if eqFoldASCII(raw, "RANGE") {
			return TokRange
		}
		if eqFoldASCII(raw, "RIGHT") {
			return TokRight
		}
		if eqFoldASCII(raw, "WHERE") {
			return TokWhere
		}
	case 6:
		if eqFoldASCII(raw, "COLUMN") {
			return TokColumn
		}
		if eqFoldASCII(raw, "COMMIT") {
			return TokCommit
		}
		if eqFoldASCII(raw, "CREATE") {
			return TokCreate
		}
		if eqFoldASCII(raw, "DELETE") {
			return TokDelete
		}
		if eqFoldASCII(raw, "EXISTS") {
			return TokExists
		}
		if eqFoldASCII(raw, "HAVING") {
			return TokHaving
		}
		if eqFoldASCII(raw, "INSERT") {
			return TokInsert
		}
		if eqFoldASCII(raw, "OFFSET") {
			return TokOffset
		}
		if eqFoldASCII(raw, "SELECT") {
			return TokSelect
		}
		if eqFoldASCII(raw, "UNNEST") {
			return TokUnnest
		}
		if eqFoldASCII(raw, "UPDATE") {
			return TokUpdate
		}
		if eqFoldASCII(raw, "VALUES") {
			return TokValues
		}
	case 7:
		if eqFoldASCII(raw, "BETWEEN") {
			return TokBetween
		}
		if eqFoldASCII(raw, "EXPLAIN") {
			return TokExplain
		}
		if eqFoldASCII(raw, "REPLACE") {
			return TokReplace
		}
	case 8:
		if eqFoldASCII(raw, "DISTINCT") {
			return TokDistinct
		}
		if eqFoldASCII(raw, "ROLLBACK") {
			return TokRollback
		}
		if eqFoldASCII(raw, "TRUNCATE") {
			return TokTruncate
		}
	case 9:
		if eqFoldASCII(raw, "PARTITION") {
			return TokPartition
		}
		if eqFoldASCII(raw, "RECURSIVE") {
			return TokRecursive
		}
	}
	return TokIdent
}

func unescapeSQLQuote(raw string, quote byte) string {
	dbl := string([]byte{quote, quote})
	if !strings.Contains(raw, dbl) {
		return raw
	}
	return strings.ReplaceAll(raw, dbl, string(quote))
}

func parseParamIndex(raw string) (int, error) {
	n, err := strconv.Atoi(raw)
	if err != nil || n <= 0 {
		return 0, fmt.Errorf("%w: invalid parameter $%s", ErrSyntax, raw)
	}
	return n - 1, nil
}
