package query

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"strconv"
	"strings"
	"unicode/utf8"
	"unsafe"
)

const (
	maxJSONPathBytes   = 64 << 10
	maxJSONPathDepth   = 64
	maxJSONPathResults = 100000
)

var (
	errJSONPathStruct = errors.New("jsonpath structural error")
	errJSONPathVar    = errors.New("jsonpath missing variable")
)

func isJSONPathSilentErr(err error) bool {
	return errors.Is(err, errJSONPathStruct) || errors.Is(err, errJSONPathVar)
}

type jpTriBool uint8

const (
	jpFalse jpTriBool = iota
	jpTrue
	jpUnknown
)

type jpNodeKind uint8

const (
	jpRoot jpNodeKind = iota
	jpCurrent
	jpVar
	jpLit
	jpStepKey
	jpStepWildKey
	jpStepIndex
	jpStepWildIdx
	jpStepFilter
	jpCmp
	jpAnd
	jpOr
	jpNot
)

type jpCmpOp uint8

const (
	jpOpEq jpCmpOp = iota + 1
	jpOpNeq
	jpOpLt
	jpOpLte
	jpOpGt
	jpOpGte
)

type jpSubBound struct {
	fromLast bool
	offset   int64
}

type jpSubscript struct {
	from, to jpSubBound
	isRange  bool
}

type jpNode struct {
	kind                      jpNodeKind
	key                       string
	lit                       jsonbNode
	subs                      []jpSubscript
	op                        jpCmpOp
	left, right, prev, filter *jpNode
}

func (n *jpNode) isPred() bool {
	return n != nil && (n.kind == jpCmp || n.kind == jpAnd || n.kind == jpOr || n.kind == jpNot)
}

type jpProgram struct {
	strict bool
	root   *jpNode
}

// ---------------------------------------------------------------------------
// Lexer & Recursive-Descent Parser (sticky-error)
// ---------------------------------------------------------------------------

type jpTokKind uint8

const (
	jpTokEOF jpTokKind = iota
	jpTokDollar
	jpTokAt
	jpTokVar
	jpTokDot
	jpTokStar
	jpTokDblStar
	jpTokLBrack
	jpTokRBrack
	jpTokLParen
	jpTokRParen
	jpTokComma
	jpTokQMark
	jpTokEq
	jpTokNeq
	jpTokLt
	jpTokLte
	jpTokGt
	jpTokGte
	jpTokAnd
	jpTokOr
	jpTokNot
	jpTokArith
	jpTokIdent
	jpTokString
	jpTokNumber
)

type jpTok struct {
	kind jpTokKind
	val  string
	pos  int
}

type jpParser struct {
	src      string
	pos      int
	cur      jpTok
	depth    int
	inFilter bool
	err      error
}

func (p *jpParser) failSyntax(format string, args ...any) {
	if p.err == nil {
		p.err = fmt.Errorf("invalid input syntax for type jsonpath: "+format, args...)
	}
	p.cur = jpTok{kind: jpTokEOF, pos: p.pos}
}

func (p *jpParser) failUnsup(format string, args ...any) {
	if p.err == nil {
		p.err = fmt.Errorf("%w: "+format, append([]any{ErrUnsupportedPlan}, args...)...)
	}
	p.cur = jpTok{kind: jpTokEOF, pos: p.pos}
}

func parseJSONPath(s string) (*jpProgram, error) {
	if len(s) > maxJSONPathBytes {
		return nil, fmt.Errorf("invalid input syntax for type jsonpath: length %d exceeds maximum %d bytes", len(s), maxJSONPathBytes)
	}
	if !utf8.ValidString(s) {
		return nil, fmt.Errorf("invalid input syntax for type jsonpath: invalid UTF-8")
	}
	p := &jpParser{src: s}
	p.next()
	if p.err != nil {
		return nil, p.err
	}
	if p.cur.kind == jpTokEOF {
		return nil, fmt.Errorf("invalid input syntax for type jsonpath: empty jsonpath")
	}
	prog := &jpProgram{}
	if p.cur.kind == jpTokIdent {
		switch strings.ToLower(p.cur.val) {
		case "strict":
			prog.strict = true
			p.next()
		case "lax":
			p.next()
		}
	}
	root := p.parseOr()
	if p.err != nil {
		return nil, p.err
	}
	if p.cur.kind != jpTokEOF {
		return nil, fmt.Errorf("invalid input syntax for type jsonpath: unexpected token %q at position %d", p.cur.val, p.cur.pos)
	}
	prog.root = root
	return prog, nil
}

func isJPIdentStart(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_' || c >= 0x80
}

func isJPIdentCont(c byte) bool { return isJPIdentStart(c) || (c >= '0' && c <= '9') }

var jpPunctToks = [128]jpTokKind{
	'@': jpTokAt, '.': jpTokDot, '[': jpTokLBrack, ']': jpTokRBrack,
	'(': jpTokLParen, ')': jpTokRParen, ',': jpTokComma, '?': jpTokQMark,
	'+': jpTokArith, '-': jpTokArith, '/': jpTokArith, '%': jpTokArith,
}

func (p *jpParser) scanQuotedString() string {
	start := p.pos
	p.pos++ // skip opening '"'
	for p.pos < len(p.src) {
		c := p.src[p.pos]
		if c == '\\' {
			p.pos += 2
			continue
		}
		if c == '"' {
			p.pos++
			raw := p.src[start:p.pos]
			var out string
			if err := json.Unmarshal([]byte(raw), &out); err != nil {
				p.failSyntax("invalid string literal at position %d", start)
				return ""
			}
			if strings.IndexByte(out, 0) >= 0 {
				p.failSyntax("\\u0000 is not permitted")
				return ""
			}
			return out
		}
		p.pos++
	}
	p.failSyntax("unterminated string at position %d", start)
	return ""
}

func (p *jpParser) next() {
	if p.err != nil {
		return
	}
	for p.pos < len(p.src) {
		c := p.src[p.pos]
		if c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f' || c == '\v' {
			p.pos++
			continue
		}
		if c == '/' && p.pos+1 < len(p.src) && p.src[p.pos+1] == '*' {
			end := strings.Index(p.src[p.pos+2:], "*/")
			if end < 0 {
				p.failSyntax("unterminated comment at position %d", p.pos)
				return
			}
			p.pos += end + 4
			continue
		}
		break
	}
	if p.pos >= len(p.src) {
		p.cur = jpTok{kind: jpTokEOF, pos: p.pos}
		return
	}
	start := p.pos
	c := p.src[p.pos]
	if c < 128 && jpPunctToks[c] != 0 {
		p.pos++
		p.cur = jpTok{kind: jpPunctToks[c], val: p.src[start:p.pos], pos: start}
		return
	}
	switch c {
	case '$':
		p.pos++
		if p.pos < len(p.src) && p.src[p.pos] == '"' {
			p.cur = jpTok{kind: jpTokVar, val: p.scanQuotedString(), pos: start}
		} else if p.pos < len(p.src) && isJPIdentStart(p.src[p.pos]) {
			idStart := p.pos
			for p.pos < len(p.src) && isJPIdentCont(p.src[p.pos]) {
				p.pos++
			}
			p.cur = jpTok{kind: jpTokVar, val: p.src[idStart:p.pos], pos: start}
		} else {
			p.cur = jpTok{kind: jpTokDollar, val: "$", pos: start}
		}
	case '*':
		p.pos++
		if p.pos < len(p.src) && p.src[p.pos] == '*' {
			p.pos++
			p.cur = jpTok{kind: jpTokDblStar, val: "**", pos: start}
		} else {
			p.cur = jpTok{kind: jpTokStar, val: "*", pos: start}
		}
	case '=', '&', '|':
		if p.pos+1 >= len(p.src) || p.src[p.pos+1] != c {
			p.failSyntax("unexpected %q at position %d", c, start)
			return
		}
		p.pos += 2
		kind := jpTokEq
		if c == '&' {
			kind = jpTokAnd
		} else if c == '|' {
			kind = jpTokOr
		}
		p.cur = jpTok{kind: kind, val: p.src[start:p.pos], pos: start}
	case '!', '<', '>':
		p.pos++
		if p.pos < len(p.src) && p.src[p.pos] == '=' {
			p.pos++
			m := map[byte]jpTokKind{'!': jpTokNeq, '<': jpTokLte, '>': jpTokGte}
			p.cur = jpTok{kind: m[c], val: p.src[start:p.pos], pos: start}
		} else if c == '<' && p.pos < len(p.src) && p.src[p.pos] == '>' {
			p.pos++
			p.cur = jpTok{kind: jpTokNeq, val: "<>", pos: start}
		} else {
			m := map[byte]jpTokKind{'!': jpTokNot, '<': jpTokLt, '>': jpTokGt}
			p.cur = jpTok{kind: m[c], val: p.src[start:p.pos], pos: start}
		}
	case '"':
		p.cur = jpTok{kind: jpTokString, val: p.scanQuotedString(), pos: start}
	default:
		if c >= '0' && c <= '9' {
			p.scanNumber(start)
		} else if isJPIdentStart(c) {
			for p.pos < len(p.src) && isJPIdentCont(p.src[p.pos]) {
				p.pos++
			}
			p.cur = jpTok{kind: jpTokIdent, val: p.src[start:p.pos], pos: start}
		} else {
			p.failSyntax("unexpected character %q at position %d", c, start)
		}
	}
}

func (p *jpParser) scanNumber(start int) {
	digits := func() bool {
		s := p.pos
		for p.pos < len(p.src) && p.src[p.pos] >= '0' && p.src[p.pos] <= '9' {
			p.pos++
		}
		return p.pos > s
	}
	digits()
	if p.pos < len(p.src) && p.src[p.pos] == '.' {
		p.pos++
		if !digits() {
			p.failSyntax("invalid number at position %d", start)
			return
		}
	}
	if p.pos < len(p.src) && (p.src[p.pos] == 'e' || p.src[p.pos] == 'E') {
		p.pos++
		if p.pos < len(p.src) && (p.src[p.pos] == '+' || p.src[p.pos] == '-') {
			p.pos++
		}
		if !digits() {
			p.failSyntax("invalid exponent at position %d", start)
			return
		}
	}
	if p.pos < len(p.src) && isJPIdentStart(p.src[p.pos]) {
		p.failSyntax("trailing identifier after number at position %d", start)
		return
	}
	p.cur = jpTok{kind: jpTokNumber, val: p.src[start:p.pos], pos: start}
}

func (p *jpParser) parseOr() *jpNode {
	p.depth++
	if p.depth > maxJSONPathDepth {
		p.failSyntax("nesting depth exceeds maximum %d", maxJSONPathDepth)
		return nil
	}
	defer func() { p.depth-- }()
	left := p.parseAnd()
	for p.err == nil && p.cur.kind == jpTokOr {
		if !left.isPred() {
			p.failSyntax("operand of || must be a predicate")
			return nil
		}
		p.next()
		right := p.parseAnd()
		if p.err == nil && !right.isPred() {
			p.failSyntax("operand of || must be a predicate")
			return nil
		}
		left = &jpNode{kind: jpOr, left: left, right: right}
	}
	return left
}

func (p *jpParser) parseAnd() *jpNode {
	left := p.parseNot()
	for p.err == nil && p.cur.kind == jpTokAnd {
		if !left.isPred() {
			p.failSyntax("operand of && must be a predicate")
			return nil
		}
		p.next()
		right := p.parseNot()
		if p.err == nil && !right.isPred() {
			p.failSyntax("operand of && must be a predicate")
			return nil
		}
		left = &jpNode{kind: jpAnd, left: left, right: right}
	}
	return left
}

func (p *jpParser) parseNot() *jpNode {
	if p.cur.kind == jpTokNot {
		p.depth++
		if p.depth > maxJSONPathDepth {
			p.failSyntax("nesting depth exceeds maximum %d", maxJSONPathDepth)
			return nil
		}
		defer func() { p.depth-- }()
		p.next()
		child := p.parseNot()
		if p.err == nil && !child.isPred() {
			p.failSyntax("operand of ! must be a predicate")
			return nil
		}
		return &jpNode{kind: jpNot, left: child}
	}
	return p.parseCmp()
}

var jpCmpTokMap = map[jpTokKind]jpCmpOp{
	jpTokEq: jpOpEq, jpTokNeq: jpOpNeq, jpTokLt: jpOpLt,
	jpTokLte: jpOpLte, jpTokGt: jpOpGt, jpTokGte: jpOpGte,
}

func (p *jpParser) parseCmp() *jpNode {
	left := p.parsePath()
	if p.err != nil {
		return nil
	}
	if p.cur.kind == jpTokIdent && (p.cur.val == "like_regex" || p.cur.val == "starts" || p.cur.val == "is") {
		p.failUnsup("jsonpath %s predicate is not supported", p.cur.val)
		return nil
	}
	op, ok := jpCmpTokMap[p.cur.kind]
	if !ok {
		return left
	}
	if left.isPred() {
		p.failSyntax("cannot compare predicate result directly")
		return nil
	}
	p.next()
	right := p.parsePath()
	if p.err == nil && right.isPred() {
		p.failSyntax("cannot compare predicate result directly")
		return nil
	}
	return &jpNode{kind: jpCmp, op: op, left: left, right: right}
}

func (p *jpParser) parsePath() *jpNode {
	node := p.parsePrimary()
	for p.err == nil {
		switch p.cur.kind {
		case jpTokDot:
			if node.isPred() {
				p.failSyntax("accessor cannot follow predicate")
				return nil
			}
			p.next()
			switch p.cur.kind {
			case jpTokStar:
				node = &jpNode{kind: jpStepWildKey, prev: node}
				p.next()
			case jpTokDblStar:
				p.failUnsup("jsonpath recursive descent (.**) is not supported")
			case jpTokIdent:
				key := p.cur.val
				p.next()
				if p.cur.kind == jpTokLParen {
					p.failUnsup("jsonpath item method .%s() is not supported", key)
					return nil
				}
				node = &jpNode{kind: jpStepKey, key: key, prev: node}
			case jpTokString:
				node = &jpNode{kind: jpStepKey, key: p.cur.val, prev: node}
				p.next()
			default:
				p.failSyntax("expected key or '*' after '.' at position %d", p.cur.pos)
			}
		case jpTokLBrack:
			if node.isPred() {
				p.failSyntax("accessor cannot follow predicate")
				return nil
			}
			p.next()
			if p.cur.kind == jpTokStar {
				p.next()
				if p.cur.kind != jpTokRBrack {
					p.failSyntax("expected ']' after '[*' at position %d", p.cur.pos)
					return nil
				}
				p.next()
				node = &jpNode{kind: jpStepWildIdx, prev: node}
				continue
			}
			var subs []jpSubscript
			for p.err == nil {
				sub := jpSubscript{from: p.parseSubBound()}
				if p.err == nil && p.cur.kind == jpTokIdent && p.cur.val == "to" {
					p.next()
					sub.to, sub.isRange = p.parseSubBound(), true
				}
				subs = append(subs, sub)
				if p.cur.kind == jpTokComma {
					p.next()
					continue
				}
				break
			}
			if p.err == nil && p.cur.kind != jpTokRBrack {
				p.failSyntax("expected ']' at position %d", p.cur.pos)
				return nil
			}
			p.next()
			node = &jpNode{kind: jpStepIndex, subs: subs, prev: node}
		case jpTokQMark:
			if node.isPred() {
				p.failSyntax("filter cannot follow predicate")
				return nil
			}
			p.next()
			if p.cur.kind != jpTokLParen {
				p.failSyntax("expected '(' after '?' at position %d", p.cur.pos)
				return nil
			}
			p.next()
			prev := p.inFilter
			p.inFilter = true
			pred := p.parseOr()
			p.inFilter = prev
			if p.err == nil && !pred.isPred() {
				p.failSyntax("filter expression must be a predicate")
				return nil
			}
			if p.err == nil && p.cur.kind != jpTokRParen {
				p.failSyntax("expected ')' after filter predicate at position %d", p.cur.pos)
				return nil
			}
			p.next()
			node = &jpNode{kind: jpStepFilter, filter: pred, prev: node}
		case jpTokArith, jpTokStar:
			p.failUnsup("jsonpath arithmetic operator %q is not supported", p.cur.val)
		default:
			return node
		}
	}
	return nil
}

func (p *jpParser) parseSubBound() jpSubBound {
	if p.cur.kind == jpTokIdent && p.cur.val == "last" {
		p.next()
		if p.cur.kind == jpTokArith && (p.cur.val == "+" || p.cur.val == "-") {
			neg := p.cur.val == "-"
			p.next()
			n := p.parseInt64Tok(neg)
			return jpSubBound{fromLast: true, offset: n}
		}
		return jpSubBound{fromLast: true}
	}
	if p.cur.kind == jpTokDollar || p.cur.kind == jpTokAt || p.cur.kind == jpTokVar {
		p.failUnsup("dynamic jsonpath array subscript expressions are not supported")
		return jpSubBound{}
	}
	neg := false
	if p.cur.kind == jpTokArith && (p.cur.val == "+" || p.cur.val == "-") {
		neg = p.cur.val == "-"
		p.next()
	}
	return jpSubBound{offset: p.parseInt64Tok(neg)}
}

func (p *jpParser) parseInt64Tok(neg bool) int64 {
	if p.cur.kind != jpTokNumber {
		p.failSyntax("expected integer array subscript at position %d", p.cur.pos)
		return 0
	}
	raw := p.cur.val
	if neg {
		raw = "-" + raw
	}
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		p.failSyntax("invalid array subscript %q", raw)
		return 0
	}
	p.next()
	return n
}

func normalizeJSONNumberLiteral(s string) string {
	neg := false
	if len(s) > 0 && s[0] == '-' {
		neg = true
		s = s[1:]
	} else if len(s) > 0 && s[0] == '+' {
		s = s[1:]
	}
	expPart := ""
	if idx := strings.IndexAny(s, "eE"); idx >= 0 {
		expPart = s[idx:]
		s = s[:idx]
	}
	intPart, fracPart := s, ""
	if dot := strings.IndexByte(s, '.'); dot >= 0 {
		intPart, fracPart = s[:dot], s[dot:]
	}
	i := 0
	for i < len(intPart)-1 && intPart[i] == '0' {
		i++
	}
	intPart = intPart[i:]
	if intPart == "" {
		intPart = "0"
	}
	if neg {
		return "-" + intPart + fracPart + expPart
	}
	return intPart + fracPart + expPart
}

func (p *jpParser) parsePrimary() *jpNode {
	switch p.cur.kind {
	case jpTokDollar:
		p.next()
		return &jpNode{kind: jpRoot}
	case jpTokAt:
		if !p.inFilter {
			p.failSyntax("@ is not allowed outside filter expressions")
			return nil
		}
		p.next()
		return &jpNode{kind: jpCurrent}
	case jpTokVar:
		name := p.cur.val
		p.next()
		return &jpNode{kind: jpVar, key: name}
	case jpTokString:
		s := p.cur.val
		p.next()
		return &jpNode{kind: jpLit, lit: jsonbNode{kind: jsonbString, str: s}}
	case jpTokNumber:
		s := normalizeJSONNumberLiteral(p.cur.val)
		p.next()
		return &jpNode{kind: jpLit, lit: jsonbNode{kind: jsonbNumber, str: s}}
	case jpTokArith:
		if p.cur.val != "+" && p.cur.val != "-" {
			p.failSyntax("unexpected token %q at position %d", p.cur.val, p.cur.pos)
			return nil
		}
		neg := p.cur.val == "-"
		p.next()
		if p.cur.kind != jpTokNumber {
			p.failUnsup("unary arithmetic operator on non-literal jsonpath expression is not supported")
			return nil
		}
		s := p.cur.val
		if neg {
			s = "-" + s
		}
		s = normalizeJSONNumberLiteral(s)
		p.next()
		return &jpNode{kind: jpLit, lit: jsonbNode{kind: jsonbNumber, str: s}}
	case jpTokIdent:
		switch p.cur.val {
		case "null":
			p.next()
			return &jpNode{kind: jpLit, lit: jsonbNode{kind: jsonbNull}}
		case "true", "false":
			b := p.cur.val == "true"
			p.next()
			return &jpNode{kind: jpLit, lit: jsonbNode{kind: jsonbBool, bval: b}}
		case "exists":
			p.failUnsup("jsonpath exists() predicate is not supported")
		default:
			p.failSyntax("unexpected identifier %q at position %d", p.cur.val, p.cur.pos)
		}
	case jpTokLParen:
		p.next()
		inner := p.parseOr()
		if p.err == nil && p.cur.kind != jpTokRParen {
			p.failSyntax("expected ')' at position %d", p.cur.pos)
			return nil
		}
		p.next()
		return inner
	default:
		p.failSyntax("unexpected token %q at position %d", p.cur.val, p.cur.pos)
	}
	return nil
}

// ---------------------------------------------------------------------------
// Evaluator
// ---------------------------------------------------------------------------

type jpEvalCtx struct {
	root, vars jsonbNode
	strict     bool
	budget     *jsonbMemBudget
	depth      int
}

func (c *jpEvalCtx) appendRes(out []jsonbNode, item jsonbNode) ([]jsonbNode, error) {
	if len(out) >= maxJSONPathResults {
		return nil, fmt.Errorf("%w: jsonpath result sequence exceeds limit %d", ErrMemoryLimitExceeded, maxJSONPathResults)
	}
	if err := c.budget.charge(int64(unsafe.Sizeof(jsonbNode{}))); err != nil {
		return nil, err
	}
	return append(out, item), nil
}

func (c *jpEvalCtx) unwrapArraysLax(in []jsonbNode) ([]jsonbNode, error) {
	var out []jsonbNode
	var err error
	for _, item := range in {
		if item.kind == jsonbArray {
			for _, e := range item.elems {
				if out, err = c.appendRes(out, e); err != nil {
					return nil, err
				}
			}
			continue
		}
		if out, err = c.appendRes(out, item); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (c *jpEvalCtx) evalNode(n *jpNode, cur jsonbNode) ([]jsonbNode, error) {
	if c.depth >= maxJSONPathDepth {
		return nil, fmt.Errorf("jsonpath evaluation depth exceeds maximum %d", maxJSONPathDepth)
	}
	c.depth++
	defer func() { c.depth-- }()

	if n.isPred() {
		tb, err := c.evalPred(n, cur)
		if err != nil {
			return nil, err
		}
		if tb == jpUnknown {
			return []jsonbNode{{kind: jsonbNull}}, nil
		}
		return []jsonbNode{{kind: jsonbBool, bval: tb == jpTrue}}, nil
	}
	switch n.kind {
	case jpRoot:
		return []jsonbNode{c.root}, nil
	case jpCurrent:
		return []jsonbNode{cur}, nil
	case jpLit:
		return []jsonbNode{n.lit}, nil
	case jpVar:
		for i, k := range c.vars.keys {
			if k == n.key {
				return []jsonbNode{c.vars.vals[i]}, nil
			}
		}
		return nil, fmt.Errorf("%w: could not find jsonpath variable %q", errJSONPathVar, n.key)
	}
	in, err := c.evalNode(n.prev, cur)
	if err != nil {
		return nil, err
	}
	switch n.kind {
	case jpStepKey, jpStepWildKey:
		if !c.strict {
			if in, err = c.unwrapArraysLax(in); err != nil {
				return nil, err
			}
		}
		var out []jsonbNode
		for _, item := range in {
			if item.kind != jsonbObject {
				if c.strict {
					return nil, fmt.Errorf("%w: jsonpath member accessor can only be applied to an object", errJSONPathStruct)
				}
				continue
			}
			if n.kind == jpStepWildKey {
				for _, v := range item.vals {
					if out, err = c.appendRes(out, v); err != nil {
						return nil, err
					}
				}
				continue
			}
			found := false
			for i, k := range item.keys {
				if k == n.key {
					if out, err = c.appendRes(out, item.vals[i]); err != nil {
						return nil, err
					}
					found = true
					break
				}
			}
			if !found && c.strict {
				return nil, fmt.Errorf("%w: JSON object does not contain key %q", errJSONPathStruct, n.key)
			}
		}
		return out, nil
	case jpStepWildIdx, jpStepIndex:
		return c.evalArrayStep(in, n.kind == jpStepWildIdx, n.subs)
	case jpStepFilter:
		if !c.strict {
			if in, err = c.unwrapArraysLax(in); err != nil {
				return nil, err
			}
		}
		var out []jsonbNode
		for _, item := range in {
			tb, err := c.evalPred(n.filter, item)
			if err != nil {
				if errors.Is(err, errJSONPathStruct) {
					continue
				}
				return nil, err
			}
			if tb == jpTrue {
				if out, err = c.appendRes(out, item); err != nil {
					return nil, err
				}
			}
		}
		return out, nil
	default:
		return nil, fmt.Errorf("%w: unsupported jsonpath node kind %d", ErrUnsupportedPlan, n.kind)
	}
}

func (c *jpEvalCtx) evalArrayStep(in []jsonbNode, wildcard bool, subs []jpSubscript) ([]jsonbNode, error) {
	var out []jsonbNode
	var err error
	for _, item := range in {
		var elems []jsonbNode
		if item.kind == jsonbArray {
			elems = item.elems
		} else if c.strict {
			return nil, fmt.Errorf("%w: jsonpath array accessor can only be applied to an array", errJSONPathStruct)
		} else {
			elems = []jsonbNode{item}
		}
		if wildcard {
			for _, e := range elems {
				if out, err = c.appendRes(out, e); err != nil {
					return nil, err
				}
			}
			continue
		}
		arrLen := int64(len(elems))
		resolve := func(b jpSubBound) (int64, bool) {
			if !b.fromLast {
				return b.offset, true
			}
			base := arrLen - 1
			if (b.offset > 0 && base > math.MaxInt64-b.offset) || (b.offset < 0 && base < math.MinInt64-b.offset) {
				return 0, false
			}
			return base + b.offset, true
		}
		for _, sub := range subs {
			from, okFrom := resolve(sub.from)
			to, okTo := from, okFrom
			if sub.isRange {
				to, okTo = resolve(sub.to)
			}
			if !okFrom || !okTo || (c.strict && (from < 0 || from >= arrLen || to < 0 || to >= arrLen || from > to)) {
				if c.strict {
					return nil, fmt.Errorf("%w: jsonpath array subscript is out of bounds", errJSONPathStruct)
				}
				continue
			}
			if from > to || to < 0 || from >= arrLen {
				continue
			}
			if from < 0 {
				from = 0
			}
			if to >= arrLen {
				to = arrLen - 1
			}
			for idx := from; idx <= to; idx++ {
				if out, err = c.appendRes(out, elems[idx]); err != nil {
					return nil, err
				}
			}
		}
	}
	return out, nil
}

func (c *jpEvalCtx) evalPred(n *jpNode, cur jsonbNode) (jpTriBool, error) {
	switch n.kind {
	case jpNot:
		v, err := c.evalPred(n.left, cur)
		if err != nil || v == jpUnknown {
			return jpUnknown, err
		}
		return jpBool(v == jpFalse), nil
	case jpAnd, jpOr:
		short := jpFalse
		if n.kind == jpOr {
			short = jpTrue
		}
		l, err := c.evalPred(n.left, cur)
		if err != nil || l == short {
			return l, err
		}
		r, err := c.evalPred(n.right, cur)
		if err != nil || r == short {
			return r, err
		}
		if l == jpUnknown || r == jpUnknown {
			return jpUnknown, nil
		}
		return l, nil
	case jpCmp:
		lhs, err := c.evalNode(n.left, cur)
		if err != nil {
			if errors.Is(err, errJSONPathStruct) {
				return jpUnknown, nil
			}
			return jpUnknown, err
		}
		rhs, err := c.evalNode(n.right, cur)
		if err != nil {
			if errors.Is(err, errJSONPathStruct) {
				return jpUnknown, nil
			}
			return jpUnknown, err
		}
		if !c.strict {
			if lhs, err = c.unwrapArraysLax(lhs); err != nil {
				return jpUnknown, err
			}
			if rhs, err = c.unwrapArraysLax(rhs); err != nil {
				return jpUnknown, err
			}
		}
		hasTrue := false
		hasUnknown := false
		for _, a := range lhs {
			for _, b := range rhs {
				res := compareJSONBItems(a, b, n.op)
				if res == jpTrue {
					if !c.strict {
						return jpTrue, nil
					}
					hasTrue = true
				} else if res == jpUnknown {
					if c.strict {
						return jpUnknown, nil
					}
					hasUnknown = true
				}
			}
		}
		if hasTrue {
			return jpTrue, nil
		}
		if hasUnknown {
			return jpUnknown, nil
		}
		return jpFalse, nil
	default:
		return jpUnknown, fmt.Errorf("invalid jsonpath predicate")
	}
}

func jpBool(b bool) jpTriBool {
	if b {
		return jpTrue
	}
	return jpFalse
}

func compareJSONBItems(a, b jsonbNode, op jpCmpOp) jpTriBool {
	if a.kind == jsonbNull || b.kind == jsonbNull {
		if a.kind == jsonbNull && b.kind == jsonbNull {
			return evalCmpOrder(0, op)
		}
		return jpBool(op == jpOpNeq)
	}
	if a.kind != b.kind {
		return jpUnknown
	}
	switch a.kind {
	case jsonbBool:
		cmp := 0
		if !a.bval && b.bval {
			cmp = -1
		} else if a.bval && !b.bval {
			cmp = 1
		}
		return evalCmpOrder(cmp, op)
	case jsonbString:
		return evalCmpOrder(strings.Compare(a.str, b.str), op)
	case jsonbNumber:
		cmp, ok := compareJSONNumbers(a.str, b.str)
		if !ok {
			return jpUnknown
		}
		return evalCmpOrder(cmp, op)
	default:
		return jpUnknown
	}
}

func evalCmpOrder(cmp int, op jpCmpOp) jpTriBool {
	switch op {
	case jpOpEq:
		return jpBool(cmp == 0)
	case jpOpNeq:
		return jpBool(cmp != 0)
	case jpOpLt:
		return jpBool(cmp < 0)
	case jpOpLte:
		return jpBool(cmp <= 0)
	case jpOpGt:
		return jpBool(cmp > 0)
	case jpOpGte:
		return jpBool(cmp >= 0)
	}
	return jpFalse
}

type jpDecimal struct {
	neg bool
	sig string
	exp *big.Int
}

func parseJSONDecimal(s string) (jpDecimal, bool) {
	if s == "" {
		return jpDecimal{}, false
	}
	neg := false
	if s[0] == '-' {
		neg = true
		s = s[1:]
	} else if s[0] == '+' {
		s = s[1:]
	}
	mant := s
	exp := new(big.Int)
	if idx := strings.IndexAny(s, "eE"); idx >= 0 {
		mant = s[:idx]
		if _, ok := exp.SetString(s[idx+1:], 10); !ok {
			return jpDecimal{}, false
		}
	}
	intLen := len(mant)
	digits := mant
	if dot := strings.IndexByte(mant, '.'); dot >= 0 {
		intLen = dot
		digits = mant[:dot] + mant[dot+1:]
	}
	if len(digits) == 0 {
		return jpDecimal{}, false
	}
	first := -1
	last := -1
	for i := 0; i < len(digits); i++ {
		if digits[i] < '0' || digits[i] > '9' {
			return jpDecimal{}, false
		}
		if digits[i] != '0' {
			if first < 0 {
				first = i
			}
			last = i
		}
	}
	if first < 0 {
		return jpDecimal{}, true
	}
	exp.Add(exp, big.NewInt(int64(intLen-first)))
	return jpDecimal{neg: neg, sig: digits[first : last+1], exp: exp}, true
}

func compareJSONNumbers(a, b string) (int, bool) {
	if a == b {
		return 0, true
	}
	da, ok1 := parseJSONDecimal(a)
	db, ok2 := parseJSONDecimal(b)
	if !ok1 || !ok2 {
		return 0, false
	}
	if da.sig == "" && db.sig == "" {
		return 0, true
	}
	if da.sig == "" {
		if db.neg {
			return 1, true
		}
		return -1, true
	}
	if db.sig == "" {
		if da.neg {
			return -1, true
		}
		return 1, true
	}
	if da.neg != db.neg {
		if da.neg {
			return -1, true
		}
		return 1, true
	}
	cmp := da.exp.Cmp(db.exp)
	if cmp == 0 {
		cmp = strings.Compare(da.sig, db.sig)
	}
	if da.neg {
		cmp = -cmp
	}
	return cmp, true
}

// ---------------------------------------------------------------------------
// Cast & PG Function Entrypoints
// ---------------------------------------------------------------------------

func evalJSONPathCastValue(v Value, arena *ByteArena) (Value, error) {
	if v.Kind != KindString && v.Kind != KindBytes {
		return Value{}, fmt.Errorf("cannot cast type %s to jsonpath", v.Kind)
	}
	s := v.AsString()
	if _, err := parseJSONPath(s); err != nil {
		return Value{}, err
	}
	return scalarStringResult(strings.TrimSpace(s), arena)
}

func pgIsValidJSONPath(s string) (bool, error) {
	_, err := parseJSONPath(s)
	if err == nil {
		return true, nil
	}
	if errors.Is(err, ErrUnsupportedPlan) {
		return false, err
	}
	return false, nil
}

type jpFuncMode uint8

const (
	jpModeExists jpFuncMode = iota
	jpModeMatch
	jpModeQuery
	jpModeQueryFirst
	jpModeQueryArray
)

var jpFuncNames = [...]string{
	jpModeExists:     "jsonb_path_exists",
	jpModeMatch:      "jsonb_path_match",
	jpModeQuery:      "jsonb_path_query",
	jpModeQueryFirst: "jsonb_path_query_first",
	jpModeQueryArray: "jsonb_path_query_array",
}

func evalJSONPathArgs(args []Value, fnName string, arena *ByteArena) (target jsonbNode, prog *jpProgram, vars jsonbNode, silent bool, budget *jsonbMemBudget, isNull bool, err error) {
	if len(args) < 2 || len(args) > 4 {
		return jsonbNode{}, nil, jsonbNode{}, false, nil, false, fmt.Errorf("%s requires 2 to 4 arguments", fnName)
	}
	for _, a := range args {
		if a.IsNullOrMissing() {
			return jsonbNode{}, nil, jsonbNode{}, false, nil, true, nil
		}
	}
	budget = newJSONBMemBudget(arena)
	if target, err = parseJSONBArgNode(args[0], budget, 0); err != nil {
		return jsonbNode{}, nil, jsonbNode{}, false, nil, false, fmt.Errorf("%s: %w", fnName, err)
	}
	pathStr, ok, err := scalarValueAsString(args[1], arena)
	if err != nil || !ok {
		return jsonbNode{}, nil, jsonbNode{}, false, nil, false, fmt.Errorf("%s: invalid jsonpath argument", fnName)
	}
	if prog, err = parseJSONPath(pathStr); err != nil {
		return jsonbNode{}, nil, jsonbNode{}, false, nil, false, err
	}
	vars = jsonbNode{kind: jsonbObject}
	if len(args) >= 3 {
		if vars, err = parseJSONBArgNode(args[2], budget, 0); err != nil {
			return jsonbNode{}, nil, jsonbNode{}, false, nil, false, fmt.Errorf("%s: %w", fnName, err)
		}
		if vars.kind != jsonbObject {
			return jsonbNode{}, nil, jsonbNode{}, false, nil, false, fmt.Errorf("%s: vars argument is not an object", fnName)
		}
	}
	if len(args) == 4 {
		if args[3].Kind != KindBool {
			return jsonbNode{}, nil, jsonbNode{}, false, nil, false, fmt.Errorf("%s: 4th argument must be boolean", fnName)
		}
		silent = args[3].Bool
	}
	return target, prog, vars, silent, budget, false, nil
}

func (ce *CompiledExpr) evalJsonbPathFunc(tuple []Value, meta RowMeta, arena *ByteArena, semantics NullSemantics, mode jpFuncMode) (Value, error) {
	fnName := jpFuncNames[mode]
	if len(ce.args) < 2 || len(ce.args) > 4 {
		return Value{}, fmt.Errorf("%s requires 2 to 4 arguments", fnName)
	}
	vals := make([]Value, len(ce.args))
	for i, arg := range ce.args {
		v, err := arg.Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		vals[i] = v
	}
	target, prog, vars, silent, budget, isNull, err := evalJSONPathArgs(vals, fnName, arena)
	if err != nil || isNull {
		return NullValue(), err
	}
	ctx := &jpEvalCtx{root: target, vars: vars, strict: prog.strict, budget: budget}

	if mode == jpModeMatch {
		if prog.root.isPred() {
			tb, err := ctx.evalPred(prog.root, target)
			if err != nil {
				if silent && isJSONPathSilentErr(err) {
					return NullValue(), nil
				}
				return Value{}, err
			}
			if tb == jpUnknown {
				return NullValue(), nil
			}
			return BoolValue(tb == jpTrue), nil
		}
		res, err := ctx.evalNode(prog.root, target)
		if err != nil {
			if silent && isJSONPathSilentErr(err) {
				return NullValue(), nil
			}
			return Value{}, err
		}
		if len(res) == 1 {
			if res[0].kind == jsonbBool {
				return BoolValue(res[0].bval), nil
			}
			if res[0].kind == jsonbNull {
				return NullValue(), nil
			}
		}
		if silent || (!prog.strict && len(res) == 0) {
			return NullValue(), nil
		}
		return Value{}, fmt.Errorf("%s: single boolean result is expected", fnName)
	}

	res, err := ctx.evalNode(prog.root, target)
	if err != nil {
		if silent && isJSONPathSilentErr(err) {
			if mode == jpModeQueryArray {
				return serializeJSONBNode(jsonbNode{kind: jsonbArray}, arena, budget)
			}
			return NullValue(), nil
		}
		return Value{}, err
	}
	switch mode {
	case jpModeExists:
		return BoolValue(len(res) > 0), nil
	case jpModeQueryFirst:
		if len(res) == 0 {
			return NullValue(), nil
		}
		return serializeJSONBNode(res[0], arena, budget)
	case jpModeQueryArray:
		return serializeJSONBNode(jsonbNode{kind: jsonbArray, elems: res}, arena, budget)
	case jpModeQuery:
		if len(res) == 0 {
			return NullValue(), nil
		}
		if len(res) == 1 {
			return serializeJSONBNode(res[0], arena, budget)
		}
		return serializeJSONBNode(jsonbNode{kind: jsonbArray, elems: res}, arena, budget)
	default:
		return NullValue(), nil
	}
}

// EvalJSONPathQueryRows evaluates jsonb_path_query / jsonb_path_query_tz for
// FROM table-function execution, returning one serialized JSONB Value per item.
func EvalJSONPathQueryRows(args []Value, arena *ByteArena) ([]Value, error) {
	target, prog, vars, silent, budget, isNull, err := evalJSONPathArgs(args, "jsonb_path_query", arena)
	if err != nil || isNull {
		return nil, err
	}
	ctx := &jpEvalCtx{root: target, vars: vars, strict: prog.strict, budget: budget}
	res, err := ctx.evalNode(prog.root, target)
	if err != nil {
		if silent && isJSONPathSilentErr(err) {
			return nil, nil
		}
		return nil, err
	}
	out := make([]Value, len(res))
	for i, item := range res {
		if out[i], err = serializeJSONBNode(item, arena, budget); err != nil {
			return nil, err
		}
	}
	return out, nil
}
