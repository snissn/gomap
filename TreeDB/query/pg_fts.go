package query

import (
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"unicode"
)

const (
	maxFTSInputBytes = 1 << 20 // 1 MiB
	maxTSVectorPos   = 16383
	maxTSQueryDepth  = 128
)

type ftsConfig uint8

const (
	ftsConfigEnglish ftsConfig = iota
	ftsConfigSimple
)

// pgFTSError carries a PostgreSQL SQLSTATE code (42601 for malformed tsquery or
// tsvector syntax, 0A000 for unsupported text search configurations).
type pgFTSError struct {
	code string
	msg  string
	base error
}

func (e *pgFTSError) Error() string    { return e.msg }
func (e *pgFTSError) SQLState() string { return e.code }
func (e *pgFTSError) Unwrap() error    { return e.base }

func ftsSyntaxError(format string, args ...any) error {
	return &pgFTSError{code: "42601", msg: fmt.Sprintf(format, args...)}
}

func ftsUnsupportedError(format string, args ...any) error {
	return &pgFTSError{code: "0A000", msg: fmt.Sprintf(format, args...), base: ErrUnsupportedPlan}
}

func ftsLimitError(format string, args ...any) error {
	return &pgFTSError{code: "54000", msg: fmt.Sprintf(format, args...)}
}

func parseFTSConfig(raw string) (ftsConfig, string, error) {
	s := strings.TrimSpace(raw)
	if len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' {
		s = s[1 : len(s)-1]
	}
	lower := strings.TrimPrefix(strings.ToLower(s), "pg_catalog.")
	switch lower {
	case "", "english":
		return ftsConfigEnglish, "english", nil
	case "simple":
		return ftsConfigSimple, "simple", nil
	default:
		return 0, "", ftsUnsupportedError("text search configuration %q is not supported", raw)
	}
}

var englishStopWords = func() map[string]struct{} {
	const words = "a about above after again against all am an and any are as at be because been before being below between both but by can did do does doing down during each few for from further had has have having he her here hers herself him himself his how i if in into is it its itself just me more most my myself no nor not now of off on once only or other our ours ourselves out over own s same she should so some such t than that the their theirs them themselves then there these they this those through to too under until up very was we were what when where which while who whom why will with you your yours yourself yourselves"
	fields := strings.Fields(words)
	m := make(map[string]struct{}, len(fields))
	for _, w := range fields {
		m[w] = struct{}{}
	}
	return m
}()

func isFTSStopWord(cfg ftsConfig, word string) bool {
	if cfg != ftsConfigEnglish {
		return false
	}
	_, ok := englishStopWords[word]
	return ok
}

func isASCIIWS(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\r'
}

type ftsToken struct {
	word string
	pos  uint16
}

func tokenizeFTS(text string, cfg ftsConfig) []ftsToken {
	toks, _ := tokenizeFTSDetailed(text, cfg, false)
	return toks
}

// tokenizeFTSDetailed splits text into lowercased alphanumeric tokens, tracking
// 1-based positions (including stop words, matching PostgreSQL's position
// numbering) and returning both the retained tokens and the total token count.
func tokenizeFTSDetailed(text string, cfg ftsConfig, keepStopWords bool) ([]ftsToken, int) {
	var out []ftsToken
	pos, start, inWord := 0, 0, false
	emit := func(end int) {
		if !inWord {
			return
		}
		inWord = false
		pos++
		p := pos
		if p > maxTSVectorPos {
			p = maxTSVectorPos
		}
		w := strings.ToLower(text[start:end])
		if keepStopWords || !isFTSStopWord(cfg, w) {
			out = append(out, ftsToken{word: w, pos: uint16(p)})
		}
	}
	for i, r := range text {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			if !inWord {
				inWord, start = true, i
			}
		} else {
			emit(i)
		}
	}
	emit(len(text))
	return out, pos
}

// scanQuotedTSLexeme scans a single-quoted lexeme starting at src[i] == '\”.
func scanQuotedTSLexeme(src string, i int) (string, int, bool) {
	i++ // skip opening '\''
	var wb strings.Builder
	for i < len(src) {
		c := src[i]
		if c == '\\' {
			if i+1 >= len(src) {
				return "", i, false
			}
			wb.WriteByte(src[i+1])
			i += 2
			continue
		}
		if c == '\'' {
			if i+1 < len(src) && src[i+1] == '\'' {
				wb.WriteByte('\'')
				i += 2
				continue
			}
			return wb.String(), i + 1, true
		}
		wb.WriteByte(c)
		i++
	}
	return "", i, false
}

// ---------------------------------------------------------------------------
// tsvector representation, parsing, and formatting
// ---------------------------------------------------------------------------

type tsPos struct {
	pos    uint16
	weight byte // 0 (default 'D'), 'A', 'B', 'C'
}

type tsLexeme struct {
	word string
	pos  []tsPos
}

type tsVector struct {
	lexemes []tsLexeme
}

func buildTSVector(text string, cfg ftsConfig) tsVector {
	toks := tokenizeFTS(text, cfg)
	if len(toks) == 0 {
		return tsVector{}
	}
	byWord := make(map[string][]tsPos, len(toks))
	for _, tk := range toks {
		byWord[tk.word] = append(byWord[tk.word], tsPos{pos: tk.pos})
	}
	return normalizeTSVectorMap(byWord)
}

func tsWeightRank(w byte) uint8 {
	switch w {
	case 'A':
		return 0
	case 'B':
		return 1
	case 'C':
		return 2
	default:
		return 3
	}
}

func normalizeTSVectorMap(byWord map[string][]tsPos) tsVector {
	if len(byWord) == 0 {
		return tsVector{}
	}
	lexemes := make([]tsLexeme, 0, len(byWord))
	for w, ps := range byWord {
		if len(ps) > 1 {
			sort.Slice(ps, func(i, j int) bool {
				if ps[i].pos != ps[j].pos {
					return ps[i].pos < ps[j].pos
				}
				return tsWeightRank(ps[i].weight) < tsWeightRank(ps[j].weight)
			})
			dedup := ps[:0]
			for _, p := range ps {
				if len(dedup) == 0 || dedup[len(dedup)-1].pos != p.pos {
					dedup = append(dedup, p)
				}
			}
			ps = dedup
		}
		lexemes = append(lexemes, tsLexeme{word: w, pos: ps})
	}
	sort.Slice(lexemes, func(i, j int) bool { return lexemes[i].word < lexemes[j].word })
	return tsVector{lexemes: lexemes}
}

func writeEscapedTSLexeme(b *strings.Builder, word string) {
	b.WriteByte('\'')
	for i := 0; i < len(word); i++ {
		if c := word[i]; c == '\'' || c == '\\' {
			b.WriteByte(c)
		}
		b.WriteByte(word[i])
	}
	b.WriteByte('\'')
}

func (v tsVector) String() string {
	if len(v.lexemes) == 0 {
		return ""
	}
	var b strings.Builder
	for i, lex := range v.lexemes {
		if i > 0 {
			b.WriteByte(' ')
		}
		writeEscapedTSLexeme(&b, lex.word)
		if len(lex.pos) > 0 {
			b.WriteByte(':')
			for j, p := range lex.pos {
				if j > 0 {
					b.WriteByte(',')
				}
				b.WriteString(strconv.Itoa(int(p.pos)))
				if p.weight == 'A' || p.weight == 'B' || p.weight == 'C' {
					b.WriteByte(p.weight)
				}
			}
		}
	}
	return b.String()
}

func parseTSVector(input string) (tsVector, error) {
	if len(input) > maxFTSInputBytes {
		return tsVector{}, ftsLimitError("string is too long for tsvector (%d bytes, max %d bytes)", len(input), maxFTSInputBytes)
	}
	byWord := make(map[string][]tsPos)
	for i, n := 0, len(input); i < n; {
		for i < n && isASCIIWS(input[i]) {
			i++
		}
		if i >= n {
			break
		}
		var word string
		if input[i] == '\'' {
			var ok bool
			word, i, ok = scanQuotedTSLexeme(input, i)
			if !ok {
				return tsVector{}, ftsSyntaxError("syntax error in tsvector: %q", input)
			}
		} else {
			var wb strings.Builder
			for i < n && !isASCIIWS(input[i]) && input[i] != ':' {
				if input[i] == '\'' {
					return tsVector{}, ftsSyntaxError("syntax error in tsvector: %q", input)
				}
				if input[i] == '\\' {
					if i+1 >= n {
						return tsVector{}, ftsSyntaxError("syntax error in tsvector: %q", input)
					}
					wb.WriteByte(input[i+1])
					i += 2
					continue
				}
				wb.WriteByte(input[i])
				i++
			}
			word = wb.String()
		}
		if word == "" {
			return tsVector{}, ftsSyntaxError("syntax error in tsvector: %q", input)
		}
		var positions []tsPos
		if i < n && input[i] == ':' {
			i++
			for {
				dStart := i
				for i < n && input[i] >= '0' && input[i] <= '9' {
					i++
				}
				pv, err := strconv.Atoi(input[dStart:i])
				if i == dStart || err != nil || pv <= 0 {
					return tsVector{}, ftsSyntaxError("syntax error in tsvector: %q", input)
				}
				if pv > maxTSVectorPos {
					pv = maxTSVectorPos
				}
				var weight byte
				if i < n {
					switch input[i] {
					case 'A', 'a':
						weight, i = 'A', i+1
					case 'B', 'b':
						weight, i = 'B', i+1
					case 'C', 'c':
						weight, i = 'C', i+1
					case 'D', 'd':
						i++
					}
				}
				positions = append(positions, tsPos{pos: uint16(pv), weight: weight})
				if i < n && input[i] == ',' {
					i++
					continue
				}
				break
			}
		}
		if i < n && !isASCIIWS(input[i]) {
			return tsVector{}, ftsSyntaxError("syntax error in tsvector: %q", input)
		}
		byWord[word] = append(byWord[word], positions...)
	}
	return normalizeTSVectorMap(byWord), nil
}

// ---------------------------------------------------------------------------
// tsquery AST, parsing, validation, and formatting
// ---------------------------------------------------------------------------

type tsQueryKind uint8

const (
	tsqWord tsQueryKind = iota
	tsqNot
	tsqAnd
	tsqOr
	tsqPhrase
)

const (
	tsWeightA uint8 = 1 << 3
	tsWeightB uint8 = 1 << 2
	tsWeightC uint8 = 1 << 1
	tsWeightD uint8 = 1 << 0
)

type tsQueryNode struct {
	kind        tsQueryKind
	word        string
	prefix      bool
	weight      uint8
	dist        int
	left, right *tsQueryNode
}

func (n *tsQueryNode) prec() int {
	switch n.kind {
	case tsqOr:
		return 1
	case tsqAnd:
		return 2
	case tsqPhrase:
		return 3
	case tsqNot:
		return 4
	default:
		return 5
	}
}

func (n *tsQueryNode) String() string {
	if n == nil {
		return ""
	}
	var b strings.Builder
	n.writeTo(&b)
	return b.String()
}

func (n *tsQueryNode) writeTo(b *strings.Builder) {
	writeChild := func(child *tsQueryNode, isRight bool) {
		if child.prec() < n.prec() || (isRight && child.prec() == n.prec() && n.kind == tsqPhrase) {
			b.WriteString("( ")
			child.writeTo(b)
			b.WriteString(" )")
		} else {
			child.writeTo(b)
		}
	}
	switch n.kind {
	case tsqWord:
		writeEscapedTSLexeme(b, n.word)
		if n.weight != 0 || n.prefix {
			b.WriteByte(':')
			if n.prefix {
				b.WriteByte('*')
			}
			for _, wm := range []struct {
				bit uint8
				ch  byte
			}{{tsWeightA, 'A'}, {tsWeightB, 'B'}, {tsWeightC, 'C'}, {tsWeightD, 'D'}} {
				if n.weight&wm.bit != 0 {
					b.WriteByte(wm.ch)
				}
			}
		}
	case tsqNot:
		b.WriteByte('!')
		writeChild(n.left, false)
	case tsqPhrase:
		writeChild(n.left, false)
		if n.dist == 1 {
			b.WriteString(" <-> ")
		} else {
			b.WriteString(" <" + strconv.Itoa(n.dist) + "> ")
		}
		writeChild(n.right, true)
	case tsqAnd:
		writeChild(n.left, false)
		b.WriteString(" & ")
		writeChild(n.right, true)
	case tsqOr:
		writeChild(n.left, false)
		b.WriteString(" | ")
		writeChild(n.right, true)
	}
}

type tsQueryParser struct {
	src        string
	pos, depth int
}

func (p *tsQueryParser) skipWS() {
	for p.pos < len(p.src) && isASCIIWS(p.src[p.pos]) {
		p.pos++
	}
}

func parseTSQuery(input string, cfg ftsConfig, applyConfig bool) (*tsQueryNode, error) {
	if len(input) > maxFTSInputBytes {
		return nil, ftsSyntaxError("tsquery input exceeds maximum length")
	}
	p := &tsQueryParser{src: input}
	p.skipWS()
	if p.pos >= len(p.src) {
		return nil, nil
	}
	root, err := p.parseOr()
	if err != nil {
		return nil, err
	}
	p.skipWS()
	if p.pos < len(p.src) {
		return nil, ftsSyntaxError("syntax error in tsquery: %q", input)
	}
	if applyConfig {
		root, _, _ = normalizeTSQueryNode(root, cfg)
	}
	return root, nil
}

func (p *tsQueryParser) parseOr() (*tsQueryNode, error) {
	left, err := p.parseAnd()
	for err == nil {
		p.skipWS()
		if p.pos >= len(p.src) || p.src[p.pos] != '|' {
			break
		}
		p.pos++
		var right *tsQueryNode
		right, err = p.parseAnd()
		left = &tsQueryNode{kind: tsqOr, left: left, right: right}
	}
	return left, err
}

func (p *tsQueryParser) parseAnd() (*tsQueryNode, error) {
	left, err := p.parsePhrase()
	for err == nil {
		p.skipWS()
		if p.pos >= len(p.src) || p.src[p.pos] != '&' {
			break
		}
		p.pos++
		var right *tsQueryNode
		right, err = p.parsePhrase()
		left = &tsQueryNode{kind: tsqAnd, left: left, right: right}
	}
	return left, err
}

func (p *tsQueryParser) parsePhrase() (*tsQueryNode, error) {
	left, err := p.parseNot()
	for err == nil {
		p.skipWS()
		if p.pos >= len(p.src) || p.src[p.pos] != '<' {
			break
		}
		var dist int
		if dist, err = p.parsePhraseOp(); err != nil {
			return nil, err
		}
		var right *tsQueryNode
		right, err = p.parseNot()
		left = &tsQueryNode{kind: tsqPhrase, dist: dist, left: left, right: right}
	}
	return left, err
}

func (p *tsQueryParser) parsePhraseOp() (int, error) {
	p.pos++ // skip '<'
	if p.pos < len(p.src) && p.src[p.pos] == '-' {
		if p.pos+1 < len(p.src) && p.src[p.pos+1] == '>' {
			p.pos += 2
			return 1, nil
		}
		return 0, ftsSyntaxError("syntax error in tsquery: %q", p.src)
	}
	dStart := p.pos
	for p.pos < len(p.src) && p.src[p.pos] >= '0' && p.src[p.pos] <= '9' {
		p.pos++
	}
	if p.pos == dStart || p.pos >= len(p.src) || p.src[p.pos] != '>' {
		return 0, ftsSyntaxError("syntax error in tsquery: %q", p.src)
	}
	dist, err := strconv.Atoi(p.src[dStart:p.pos])
	if err != nil || dist < 0 || dist > maxTSVectorPos {
		return 0, ftsSyntaxError("syntax error in tsquery: %q", p.src)
	}
	p.pos++ // skip '>'
	return dist, nil
}

func (p *tsQueryParser) parseNot() (*tsQueryNode, error) {
	p.skipWS()
	if p.pos < len(p.src) && p.src[p.pos] == '!' {
		if p.depth >= maxTSQueryDepth {
			return nil, ftsSyntaxError("tsquery nesting depth exceeded")
		}
		p.depth++
		p.pos++
		child, err := p.parseNot()
		p.depth--
		if err != nil {
			return nil, err
		}
		return &tsQueryNode{kind: tsqNot, left: child}, nil
	}
	return p.parsePrimary()
}

func isTSQueryDelim(c byte) bool {
	return isASCIIWS(c) || c == '&' || c == '|' || c == '!' || c == '(' || c == ')' || c == '<' || c == '>'
}

func (p *tsQueryParser) parsePrimary() (*tsQueryNode, error) {
	p.skipWS()
	if p.pos >= len(p.src) {
		return nil, ftsSyntaxError("syntax error in tsquery: %q", p.src)
	}
	c := p.src[p.pos]
	if c == '(' {
		if p.depth >= maxTSQueryDepth {
			return nil, ftsSyntaxError("tsquery nesting depth exceeded")
		}
		p.depth++
		p.pos++
		inner, err := p.parseOr()
		p.depth--
		if err != nil {
			return nil, err
		}
		p.skipWS()
		if p.pos >= len(p.src) || p.src[p.pos] != ')' {
			return nil, ftsSyntaxError("syntax error in tsquery: %q", p.src)
		}
		p.pos++
		return inner, nil
	}
	if isTSQueryDelim(c) || c == ':' {
		return nil, ftsSyntaxError("syntax error in tsquery: %q", p.src)
	}
	var word string
	if c == '\'' {
		var ok bool
		word, p.pos, ok = scanQuotedTSLexeme(p.src, p.pos)
		if !ok {
			return nil, ftsSyntaxError("syntax error in tsquery: %q", p.src)
		}
	} else {
		var wb strings.Builder
		for p.pos < len(p.src) && !isTSQueryDelim(p.src[p.pos]) && p.src[p.pos] != ':' && p.src[p.pos] != '\'' {
			if p.src[p.pos] == '\\' {
				if p.pos+1 >= len(p.src) {
					return nil, ftsSyntaxError("syntax error in tsquery: %q", p.src)
				}
				wb.WriteByte(p.src[p.pos+1])
				p.pos += 2
				continue
			}
			wb.WriteByte(p.src[p.pos])
			p.pos++
		}
		word = wb.String()
	}
	if word == "" {
		return nil, ftsSyntaxError("syntax error in tsquery: %q", p.src)
	}
	node := &tsQueryNode{kind: tsqWord, word: word}
	if p.pos < len(p.src) && p.src[p.pos] == ':' {
		p.pos++
		mStart := p.pos
		for p.pos < len(p.src) && !isTSQueryDelim(p.src[p.pos]) {
			switch p.src[p.pos] {
			case '*':
				node.prefix = true
			case 'A', 'a':
				node.weight |= tsWeightA
			case 'B', 'b':
				node.weight |= tsWeightB
			case 'C', 'c':
				node.weight |= tsWeightC
			case 'D', 'd':
				node.weight |= tsWeightD
			default:
				return nil, ftsSyntaxError("syntax error in tsquery: %q", p.src)
			}
			p.pos++
		}
		if p.pos == mStart {
			return nil, ftsSyntaxError("syntax error in tsquery: %q", p.src)
		}
	}
	return node, nil
}

// normalizeTSQueryNode lowercases lexemes and elides stop words for to_tsquery,
// preserving phrase distances across elided stop words.
func normalizeTSQueryNode(n *tsQueryNode, cfg ftsConfig) (out *tsQueryNode, leadSkip, trailSkip int) {
	if n == nil {
		return nil, 0, 0
	}
	switch n.kind {
	case tsqWord:
		toks, total := tokenizeFTSDetailed(n.word, cfg, n.prefix)
		if len(toks) == 0 {
			span := 0
			if total > 1 {
				span = total - 1
				if span > maxTSVectorPos {
					span = maxTSVectorPos
				}
			}
			return nil, span, span
		}
		var root *tsQueryNode
		var prevPos uint16
		for i, tk := range toks {
			leaf := &tsQueryNode{
				kind:   tsqWord,
				word:   tk.word,
				prefix: n.prefix && i == len(toks)-1,
				weight: n.weight,
			}
			if root == nil {
				root = leaf
			} else {
				dist := int(tk.pos) - int(prevPos)
				if dist < 1 {
					dist = 1
				}
				root = &tsQueryNode{kind: tsqPhrase, dist: dist, left: root, right: leaf}
			}
			prevPos = tk.pos
		}
		lead := int(toks[0].pos) - 1
		trail := total - int(toks[len(toks)-1].pos)
		if trail < 0 {
			trail = 0
		}
		return root, lead, trail
	case tsqNot:
		ch, lead, trail := normalizeTSQueryNode(n.left, cfg)
		if ch != nil {
			return &tsQueryNode{kind: tsqNot, left: ch}, lead, trail
		}
		return nil, lead, trail
	case tsqAnd, tsqOr:
		l, _, _ := normalizeTSQueryNode(n.left, cfg)
		r, _, _ := normalizeTSQueryNode(n.right, cfg)
		if l == nil {
			return r, 0, 0
		}
		if r == nil {
			return l, 0, 0
		}
		return &tsQueryNode{kind: n.kind, left: l, right: r}, 0, 0
	case tsqPhrase:
		l, lLead, lTrail := normalizeTSQueryNode(n.left, cfg)
		r, rLead, rTrail := normalizeTSQueryNode(n.right, cfg)
		if l == nil && r == nil {
			span := lLead + n.dist + rLead
			if span > maxTSVectorPos {
				span = maxTSVectorPos
			}
			return nil, span, span
		}
		if l == nil {
			return r, lLead + n.dist + rLead, rTrail
		}
		if r == nil {
			return l, lLead, lTrail + n.dist + rTrail
		}
		dist := lTrail + n.dist + rLead
		if dist > maxTSVectorPos {
			dist = maxTSVectorPos
		}
		return &tsQueryNode{kind: tsqPhrase, dist: dist, left: l, right: r}, lLead, rTrail
	default:
		return n, 0, 0
	}
}

// ---------------------------------------------------------------------------
// plainto_tsquery / phraseto_tsquery / websearch_to_tsquery builders
// ---------------------------------------------------------------------------

func buildPlainTSQuery(text string, cfg ftsConfig) *tsQueryNode {
	var root *tsQueryNode
	for _, tk := range tokenizeFTS(text, cfg) {
		leaf := &tsQueryNode{kind: tsqWord, word: tk.word}
		if root == nil {
			root = leaf
		} else {
			root = &tsQueryNode{kind: tsqAnd, left: root, right: leaf}
		}
	}
	return root
}

func buildPhraseTSQuery(text string, cfg ftsConfig) *tsQueryNode {
	var root *tsQueryNode
	var prevPos uint16
	for _, tk := range tokenizeFTS(text, cfg) {
		leaf := &tsQueryNode{kind: tsqWord, word: tk.word}
		if root == nil {
			root = leaf
		} else {
			dist := int(tk.pos) - int(prevPos)
			if dist < 1 {
				dist = 1
			}
			root = &tsQueryNode{kind: tsqPhrase, dist: dist, left: root, right: leaf}
		}
		prevPos = tk.pos
	}
	return root
}

func buildWebsearchTSQuery(text string, cfg ftsConfig) *tsQueryNode {
	var orGroups []*tsQueryNode
	var curAnd *tsQueryNode
	appendTerm := func(term *tsQueryNode) {
		if term == nil {
			return
		}
		if curAnd == nil {
			curAnd = term
		} else {
			curAnd = &tsQueryNode{kind: tsqAnd, left: curAnd, right: term}
		}
	}
	for i, n := 0, len(text); i < n; {
		for i < n && isASCIIWS(text[i]) {
			i++
		}
		if i >= n {
			break
		}
		neg := false
		if text[i] == '-' {
			neg = true
			i++
			if i >= n || isASCIIWS(text[i]) {
				continue
			}
		}
		if text[i] == '"' {
			i++
			start := i
			for i < n && text[i] != '"' {
				i++
			}
			phrase := buildPhraseTSQuery(text[start:i], cfg)
			if i < n && text[i] == '"' {
				i++
			}
			if phrase != nil && neg {
				phrase = &tsQueryNode{kind: tsqNot, left: phrase}
			}
			appendTerm(phrase)
			continue
		}
		start := i
		for i < n && !isASCIIWS(text[i]) && text[i] != '"' {
			i++
		}
		raw := text[start:i]
		if !neg && strings.EqualFold(raw, "or") {
			if curAnd != nil {
				orGroups = append(orGroups, curAnd)
				curAnd = nil
			}
			continue
		}
		for _, tk := range tokenizeFTS(raw, cfg) {
			leaf := &tsQueryNode{kind: tsqWord, word: tk.word}
			if neg {
				leaf = &tsQueryNode{kind: tsqNot, left: leaf}
			}
			appendTerm(leaf)
		}
	}
	if curAnd != nil {
		orGroups = append(orGroups, curAnd)
	}
	var root *tsQueryNode
	for _, g := range orGroups {
		if root == nil {
			root = g
		} else {
			root = &tsQueryNode{kind: tsqOr, left: root, right: g}
		}
	}
	return root
}

// ---------------------------------------------------------------------------
// tsvector @@ tsquery evaluation
// ---------------------------------------------------------------------------

func tsWeightBit(w byte) uint8 {
	switch w {
	case 'A':
		return tsWeightA
	case 'B':
		return tsWeightB
	case 'C':
		return tsWeightC
	default:
		return tsWeightD
	}
}

func evalTSQueryMatch(q *tsQueryNode, vec tsVector) bool {
	if q == nil {
		return false
	}
	switch q.kind {
	case tsqWord:
		idx := sort.Search(len(vec.lexemes), func(i int) bool { return vec.lexemes[i].word >= q.word })
		for i := idx; i < len(vec.lexemes); i++ {
			lex := vec.lexemes[i]
			if (q.prefix && !strings.HasPrefix(lex.word, q.word)) || (!q.prefix && lex.word != q.word) {
				break
			}
			if q.weight == 0 || len(lex.pos) == 0 {
				return true
			}
			for _, p := range lex.pos {
				if q.weight&tsWeightBit(p.weight) != 0 {
					return true
				}
			}
		}
		return false
	case tsqNot:
		return !evalTSQueryMatch(q.left, vec)
	case tsqAnd:
		return evalTSQueryMatch(q.left, vec) && evalTSQueryMatch(q.right, vec)
	case tsqOr:
		return evalTSQueryMatch(q.left, vec) || evalTSQueryMatch(q.right, vec)
	case tsqPhrase:
		ps := evalTSPositions(q, vec)
		if !ps.neg {
			return len(ps.spans) > 0
		}
		if int(ps.minEnd) > maxTSVectorPos {
			return false
		}
		return len(ps.excl) < maxTSVectorPos-int(ps.minEnd)+1
	default:
		return false
	}
}

type tsSpan struct {
	start, end uint16
}

type tsPosSet struct {
	neg      bool     // if true, matches all spans of width negWidth ending at p >= minEnd where p not in excl
	negWidth int      // span width (end - start) when neg == true
	minEnd   uint16   // minimum valid end position when neg == true
	excl     []uint16 // sorted, deduplicated excluded end positions when neg == true
	spans    []tsSpan // sorted by (start, end), deduplicated when neg == false
}

func (s tsPosSet) isExcluded(endPos uint16) bool {
	if endPos < s.minEnd {
		return true
	}
	i := sort.Search(len(s.excl), func(k int) bool { return s.excl[k] >= endPos })
	return i < len(s.excl) && s.excl[i] == endPos
}

func sortDedupSpans(in []tsSpan) []tsSpan {
	if len(in) <= 1 {
		return in
	}
	sort.Slice(in, func(i, j int) bool {
		if in[i].start != in[j].start {
			return in[i].start < in[j].start
		}
		return in[i].end < in[j].end
	})
	out := in[:0]
	for _, s := range in {
		if len(out) == 0 || out[len(out)-1] != s {
			out = append(out, s)
		}
	}
	return out
}

func spanEnds(spans []tsSpan) []uint16 {
	if len(spans) == 0 {
		return nil
	}
	ends := make([]uint16, len(spans))
	for i, s := range spans {
		ends[i] = s.end
	}
	sort.Slice(ends, func(i, j int) bool { return ends[i] < ends[j] })
	out := ends[:0]
	for _, e := range ends {
		if len(out) == 0 || out[len(out)-1] != e {
			out = append(out, e)
		}
	}
	return out
}

func tsQueryNodeWidth(n *tsQueryNode) int {
	if n == nil {
		return 0
	}
	switch n.kind {
	case tsqWord:
		return 0
	case tsqNot:
		return tsQueryNodeWidth(n.left)
	case tsqPhrase:
		w := tsQueryNodeWidth(n.left) + n.dist + tsQueryNodeWidth(n.right)
		if w > maxTSVectorPos {
			w = maxTSVectorPos
		}
		return w
	case tsqAnd, tsqOr:
		lw, rw := tsQueryNodeWidth(n.left), tsQueryNodeWidth(n.right)
		if rw > lw {
			return rw
		}
		return lw
	default:
		return 0
	}
}

func intersectSpansByStart(a, b []tsSpan) []tsSpan {
	var out []tsSpan
	for i, j := 0, 0; i < len(a) && j < len(b); {
		if a[i].start < b[j].start {
			i++
		} else if b[j].start < a[i].start {
			j++
		} else {
			s := a[i].start
			iEnd, jEnd := i, j
			for iEnd < len(a) && a[iEnd].start == s {
				iEnd++
			}
			for jEnd < len(b) && b[jEnd].start == s {
				jEnd++
			}
			for ii := i; ii < iEnd; ii++ {
				for jj := j; jj < jEnd; jj++ {
					end := a[ii].end
					if b[jj].end > end {
						end = b[jj].end
					}
					out = append(out, tsSpan{start: s, end: end})
				}
			}
			i, j = iEnd, jEnd
		}
	}
	return sortDedupSpans(out)
}

func shiftSortedU16(in []uint16, delta, minE int) []uint16 {
	if len(in) == 0 {
		return nil
	}
	out := make([]uint16, 0, len(in))
	for _, v := range in {
		if nv := int(v) + delta; nv >= minE && nv <= maxTSVectorPos {
			out = append(out, uint16(nv))
		}
	}
	return out
}

func combineSortedU16(a, b []uint16, mode uint8) []uint16 {
	// mode: 0=union, 1=intersect, 2=diff(a-b)
	var out []uint16
	for i, j := 0, 0; i < len(a) || j < len(b); {
		if j >= len(b) || (i < len(a) && a[i] < b[j]) {
			if mode == 0 || mode == 2 {
				out = append(out, a[i])
			}
			i++
		} else if i >= len(a) || b[j] < a[i] {
			if mode == 0 {
				out = append(out, b[j])
			}
			j++
		} else {
			if mode == 0 || mode == 1 {
				out = append(out, a[i])
			}
			i, j = i+1, j+1
		}
	}
	return out
}

func evalTSPositions(q *tsQueryNode, vec tsVector) tsPosSet {
	switch q.kind {
	case tsqWord:
		var spans []tsSpan
		idx := sort.Search(len(vec.lexemes), func(i int) bool { return vec.lexemes[i].word >= q.word })
		for i := idx; i < len(vec.lexemes); i++ {
			lex := vec.lexemes[i]
			if (q.prefix && !strings.HasPrefix(lex.word, q.word)) || (!q.prefix && lex.word != q.word) {
				break
			}
			for _, p := range lex.pos {
				if q.weight == 0 || q.weight&tsWeightBit(p.weight) != 0 {
					spans = append(spans, tsSpan{start: p.pos, end: p.pos})
				}
			}
		}
		return tsPosSet{spans: sortDedupSpans(spans)}
	case tsqNot:
		if q.left.kind == tsqNot {
			return evalTSPositions(q.left.left, vec)
		}
		ch := evalTSPositions(q.left, vec)
		if ch.neg {
			var spans []tsSpan
			for _, e := range ch.excl {
				if e >= ch.minEnd && int(e)-ch.negWidth >= 1 {
					spans = append(spans, tsSpan{start: uint16(int(e) - ch.negWidth), end: e})
				}
			}
			return tsPosSet{spans: sortDedupSpans(spans)}
		}
		w := tsQueryNodeWidth(q.left)
		minE := 1 + w
		if minE > maxTSVectorPos+1 {
			minE = maxTSVectorPos + 1
		}
		return tsPosSet{neg: true, negWidth: w, minEnd: uint16(minE), excl: spanEnds(ch.spans)}
	case tsqOr:
		l, r := evalTSPositions(q.left, vec), evalTSPositions(q.right, vec)
		lw, rw := tsQueryNodeWidth(q.left), tsQueryNodeWidth(q.right)
		maxW := lw
		if rw > maxW {
			maxW = rw
		}
		alignSpans := func(in []tsSpan) []tsSpan {
			out := make([]tsSpan, 0, len(in))
			for _, s := range in {
				if end := int(s.start) + maxW; end <= maxTSVectorPos {
					out = append(out, tsSpan{start: s.start, end: uint16(end)})
				}
			}
			return out
		}
		switch {
		case !l.neg && !r.neg:
			all := make([]tsSpan, 0, len(l.spans)+len(r.spans))
			all = append(all, alignSpans(l.spans)...)
			all = append(all, alignSpans(r.spans)...)
			return tsPosSet{spans: sortDedupSpans(all)}
		case l.neg && r.neg:
			lExcl := shiftSortedU16(l.excl, maxW-l.negWidth, 1+maxW)
			rExcl := shiftSortedU16(r.excl, maxW-r.negWidth, 1+maxW)
			minE := int(l.minEnd) + (maxW - l.negWidth)
			if rc := int(r.minEnd) + (maxW - r.negWidth); rc < minE {
				minE = rc
			}
			if minE > maxTSVectorPos+1 {
				minE = maxTSVectorPos + 1
			}
			return tsPosSet{neg: true, negWidth: maxW, minEnd: uint16(minE), excl: combineSortedU16(lExcl, rExcl, 1)}
		case l.neg:
			minE := int(l.minEnd) + (maxW - l.negWidth)
			if minE > maxTSVectorPos+1 {
				minE = maxTSVectorPos + 1
			}
			lExcl := shiftSortedU16(l.excl, maxW-l.negWidth, minE)
			return tsPosSet{neg: true, negWidth: maxW, minEnd: uint16(minE), excl: combineSortedU16(lExcl, spanEnds(alignSpans(r.spans)), 2)}
		default:
			minE := int(r.minEnd) + (maxW - r.negWidth)
			if minE > maxTSVectorPos+1 {
				minE = maxTSVectorPos + 1
			}
			rExcl := shiftSortedU16(r.excl, maxW-r.negWidth, minE)
			return tsPosSet{neg: true, negWidth: maxW, minEnd: uint16(minE), excl: combineSortedU16(rExcl, spanEnds(alignSpans(l.spans)), 2)}
		}
	case tsqAnd:
		l, r := evalTSPositions(q.left, vec), evalTSPositions(q.right, vec)
		switch {
		case !l.neg && !r.neg:
			return tsPosSet{spans: intersectSpansByStart(l.spans, r.spans)}
		case l.neg && r.neg:
			w := l.negWidth
			if r.negWidth > w {
				w = r.negWidth
			}
			minE := int(l.minEnd) + (w - l.negWidth)
			if rc := int(r.minEnd) + (w - r.negWidth); rc > minE {
				minE = rc
			}
			if minE > maxTSVectorPos+1 {
				minE = maxTSVectorPos + 1
			}
			lExcl := shiftSortedU16(l.excl, w-l.negWidth, minE)
			rExcl := shiftSortedU16(r.excl, w-r.negWidth, minE)
			return tsPosSet{neg: true, negWidth: w, minEnd: uint16(minE), excl: combineSortedU16(lExcl, rExcl, 0)}
		case l.neg:
			var out []tsSpan
			for _, s := range r.spans {
				end := int(s.start) + l.negWidth
				if end <= maxTSVectorPos && !l.isExcluded(uint16(end)) {
					resEnd := s.end
					if uint16(end) > resEnd {
						resEnd = uint16(end)
					}
					out = append(out, tsSpan{start: s.start, end: resEnd})
				}
			}
			return tsPosSet{spans: sortDedupSpans(out)}
		default:
			var out []tsSpan
			for _, s := range l.spans {
				end := int(s.start) + r.negWidth
				if end <= maxTSVectorPos && !r.isExcluded(uint16(end)) {
					resEnd := s.end
					if uint16(end) > resEnd {
						resEnd = uint16(end)
					}
					out = append(out, tsSpan{start: s.start, end: resEnd})
				}
			}
			return tsPosSet{spans: sortDedupSpans(out)}
		}
	case tsqPhrase:
		l, r, d := evalTSPositions(q.left, vec), evalTSPositions(q.right, vec), q.dist
		switch {
		case !l.neg && !r.neg:
			var out []tsSpan
			for _, ls := range l.spans {
				target := int(ls.end) + d
				if target < 1 || target > maxTSVectorPos {
					continue
				}
				t16 := uint16(target)
				idx := sort.Search(len(r.spans), func(i int) bool { return r.spans[i].start >= t16 })
				for i := idx; i < len(r.spans) && r.spans[i].start == t16; i++ {
					out = append(out, tsSpan{start: ls.start, end: r.spans[i].end})
				}
			}
			return tsPosSet{spans: sortDedupSpans(out)}
		case !l.neg && r.neg:
			var out []tsSpan
			for _, ls := range l.spans {
				re := int(ls.end) + d + r.negWidth
				if re >= int(r.minEnd) && re <= maxTSVectorPos && !r.isExcluded(uint16(re)) {
					out = append(out, tsSpan{start: ls.start, end: uint16(re)})
				}
			}
			return tsPosSet{spans: sortDedupSpans(out)}
		case l.neg && !r.neg:
			var out []tsSpan
			for _, rs := range r.spans {
				le := int(rs.start) - d
				if le >= int(l.minEnd) && le <= maxTSVectorPos && !l.isExcluded(uint16(le)) {
					out = append(out, tsSpan{start: uint16(le - l.negWidth), end: rs.end})
				}
			}
			return tsPosSet{spans: sortDedupSpans(out)}
		default:
			w := l.negWidth + d + r.negWidth
			shift := d + r.negWidth
			minE := 1 + w
			if cand := int(l.minEnd) + shift; cand > minE {
				minE = cand
			}
			if int(r.minEnd) > minE {
				minE = int(r.minEnd)
			}
			if minE > maxTSVectorPos+1 {
				minE = maxTSVectorPos + 1
			}
			shiftedL := make([]uint16, 0, len(l.excl))
			for _, le := range l.excl {
				if re := int(le) + shift; re >= minE && re <= maxTSVectorPos {
					shiftedL = append(shiftedL, uint16(re))
				}
			}
			filteredR := make([]uint16, 0, len(r.excl))
			for _, re := range r.excl {
				if int(re) >= minE && int(re) <= maxTSVectorPos {
					filteredR = append(filteredR, re)
				}
			}
			return tsPosSet{
				neg:      true,
				negWidth: w,
				minEnd:   uint16(minE),
				excl:     combineSortedU16(shiftedL, filteredR, 0),
			}
		}
	default:
		return tsPosSet{}
	}
}

// ---------------------------------------------------------------------------
// Query engine hooks: casts, @@ operator, and SQL functions
// ---------------------------------------------------------------------------

func ftsStringValue(s string, arena *ByteArena) (Value, error) {
	if arena == nil || len(s) == 0 {
		return StringValue(s), nil
	}
	dst, err := arena.Alloc(len(s))
	if err != nil {
		return Value{}, err
	}
	copy(dst, s)
	return StringBytesValue(dst), nil
}

func evalTSVectorCastValue(v Value, arena *ByteArena) (Value, error) {
	s, ok, err := scalarValueAsString(v, arena)
	if err != nil || !ok {
		if err != nil {
			return Value{}, err
		}
		return Value{}, ftsSyntaxError("cannot cast %s to tsvector", v.Kind)
	}
	vec, err := parseTSVector(s)
	if err != nil {
		return Value{}, err
	}
	return ftsStringValue(vec.String(), arena)
}

func evalTSQueryCastValue(v Value, arena *ByteArena) (Value, error) {
	s, ok, err := scalarValueAsString(v, arena)
	if err != nil || !ok {
		if err != nil {
			return Value{}, err
		}
		return Value{}, ftsSyntaxError("cannot cast %s to tsquery", v.Kind)
	}
	q, err := parseTSQuery(s, ftsConfigSimple, false)
	if err != nil {
		return Value{}, err
	}
	return ftsStringValue(q.String(), arena)
}

func evalRegConfigCastValue(v Value, arena *ByteArena) (Value, error) {
	s, ok, err := scalarValueAsString(v, arena)
	if err != nil || !ok {
		if err != nil {
			return Value{}, err
		}
		return Value{}, ftsUnsupportedError("cannot cast %s to regconfig", v.Kind)
	}
	_, canonical, err := parseFTSConfig(s)
	if err != nil {
		return Value{}, err
	}
	return ftsStringValue(canonical, arena)
}

func looksLikeTSVector(s string) bool {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" || trimmed[0] == '\'' {
		return true
	}
	for i := 0; i+1 < len(trimmed); i++ {
		if trimmed[i] == ':' && trimmed[i+1] >= '0' && trimmed[i+1] <= '9' {
			return true
		}
	}
	return false
}

func evalTextSearchMatch(lv, rv Value, arena *ByteArena) (Value, error) {
	if lv.IsNullOrMissing() || rv.IsNullOrMissing() {
		return NullValue(), nil
	}
	ls, lok, err := scalarValueAsString(lv, arena)
	if err != nil {
		return Value{}, err
	}
	rs, rok, err := scalarValueAsString(rv, arena)
	if err != nil {
		return Value{}, err
	}
	if !lok || !rok {
		return Value{}, ftsSyntaxError("operator @@ requires tsvector/text and tsquery/text operands")
	}
	if len(ls) > maxFTSInputBytes {
		return Value{}, ftsLimitError("string is too long for tsvector (%d bytes, max %d bytes)", len(ls), maxFTSInputBytes)
	}
	var vec tsVector
	if looksLikeTSVector(ls) {
		if vec, err = parseTSVector(ls); err != nil {
			var fe *pgFTSError
			if errors.As(err, &fe) && fe.code == "54000" {
				return Value{}, err
			}
			vec = buildTSVector(ls, ftsConfigEnglish)
		}
	} else {
		vec = buildTSVector(ls, ftsConfigEnglish)
	}
	q, err := parseTSQuery(rs, ftsConfigSimple, false)
	if err != nil {
		if !strings.ContainsAny(rs, "&|!()<>:'") {
			q = buildPlainTSQuery(rs, ftsConfigEnglish)
		} else {
			return Value{}, err
		}
	}
	return BoolValue(evalTSQueryMatch(q, vec)), nil
}

func (ce *CompiledExpr) evalPGFTSFunc(tuple []Value, meta RowMeta, arena *ByteArena, semantics NullSemantics) (Value, error) {
	if len(ce.args) < 1 || len(ce.args) > 2 {
		return Value{}, fmt.Errorf("%w: full-text search function requires 1 or 2 arguments, got %d", ErrUnsupportedPlan, len(ce.args))
	}
	cfg := ftsConfigEnglish
	textIdx := 0
	if len(ce.args) == 2 {
		cv, err := ce.args[0].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		if cv.IsNullOrMissing() {
			return NullValue(), nil
		}
		cs, ok, err := scalarValueAsString(cv, arena)
		if err != nil {
			return Value{}, err
		}
		if !ok {
			return Value{}, ftsUnsupportedError("text search configuration must be a string")
		}
		if cfg, _, err = parseFTSConfig(cs); err != nil {
			return Value{}, err
		}
		textIdx = 1
	}
	tv, err := ce.args[textIdx].Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	if tv.IsNullOrMissing() {
		return NullValue(), nil
	}
	text, ok, err := scalarValueAsString(tv, arena)
	if err != nil {
		return Value{}, err
	}
	if !ok {
		return Value{}, ftsSyntaxError("full-text search input must be text")
	}
	if len(text) > maxFTSInputBytes {
		if ce.fn == fnToTSVector {
			return Value{}, ftsLimitError("string is too long for tsvector (%d bytes, max %d bytes)", len(text), maxFTSInputBytes)
		}
		return Value{}, ftsSyntaxError("full-text search input exceeds maximum length")
	}
	switch ce.fn {
	case fnToTSVector:
		out := buildTSVector(text, cfg).String()
		if len(out) > maxFTSInputBytes {
			return Value{}, ftsLimitError("string is too long for tsvector (%d bytes, max %d bytes)", len(out), maxFTSInputBytes)
		}
		return ftsStringValue(out, arena)
	case fnToTSQuery:
		q, err := parseTSQuery(text, cfg, true)
		if err != nil {
			return Value{}, err
		}
		return ftsStringValue(q.String(), arena)
	case fnPlainToTSQuery:
		return ftsStringValue(buildPlainTSQuery(text, cfg).String(), arena)
	case fnPhraseToTSQuery:
		return ftsStringValue(buildPhraseTSQuery(text, cfg).String(), arena)
	case fnWebsearchToTSQuery:
		return ftsStringValue(buildWebsearchTSQuery(text, cfg).String(), arena)
	default:
		return NullValue(), nil
	}
}
