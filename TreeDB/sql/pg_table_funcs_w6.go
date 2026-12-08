package sql

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"regexp"
	"regexp/syntax"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/snissn/gomap/TreeDB/query"
)

const (
	pgTableFuncMaxRegexpPatternBytes  = 64 * 1024
	sqlStateDuplicateColumn           = "42701"
	sqlStateInvalidRegexp             = "2201B"
	sqlStateInvalidTextRepr           = "22P02"
	sqlStateNumericOutOfRange         = "22003"
	sqlStateStringDataRightTruncation = "22001"
)

func pgTableFuncErr(code, format string, a ...any) error {
	return &SQLStateError{Code: code, Message: fmt.Sprintf(format, a...)}
}

func isPGTableFunc(name string) bool {
	switch name {
	case "UNNEST", "PG_INPUT_ERROR_INFO",
		"JSONB_PATH_QUERY", "JSONB_PATH_QUERY_TZ",
		"STRING_TO_TABLE", "REGEXP_SPLIT_TO_TABLE",
		"JSON_TO_RECORD", "JSONB_TO_RECORD",
		"JSON_TO_RECORDSET", "JSONB_TO_RECORDSET":
		return true
	}
	return isW7JSONTableFunc(name)
}

func isRecordTableFunc(name string) bool {
	switch name {
	case "JSON_TO_RECORD", "JSONB_TO_RECORD", "JSON_TO_RECORDSET", "JSONB_TO_RECORDSET":
		return true
	}
	return false
}

func isW6OrdinalityTableFunc(name string) bool {
	switch name {
	case "STRING_TO_TABLE", "REGEXP_SPLIT_TO_TABLE",
		"JSON_TO_RECORD", "JSONB_TO_RECORD",
		"JSON_TO_RECORDSET", "JSONB_TO_RECORDSET":
		return true
	}
	return isW7JSONTableFunc(name)
}

// parseTableFuncAliasAndCols parses the optional [AS] alias [(col [type], ...)]
// or AS (col type, ...) clause following a TableFunc, validating column
// definition list requirements for record-returning functions.
func (p *parser) parseTableFuncAliasAndCols(tf *TableFunc) (string, []string, error) {
	var alias string
	var colAliases []string
	var err error
	if p.cur.Kind == TokAs {
		p.advance()
		if p.cur.Kind == TokLParen {
			colAliases, err = p.parseTableFuncColList(tf, true)
		} else if alias, err = p.expectIdent(); err == nil && p.cur.Kind == TokLParen {
			colAliases, err = p.parseTableFuncColList(tf, false)
		}
	} else if p.isBareAlias() {
		if alias, err = p.expectIdent(); err == nil && p.cur.Kind == TokLParen {
			colAliases, err = p.parseTableFuncColList(tf, false)
		}
	}
	if err != nil {
		return "", nil, err
	}
	if isRecordTableFunc(tf.Name) {
		if len(tf.ColumnDefs) == 0 {
			return "", nil, pgTableFuncErr(sqlStateSyntaxError, `a column definition list is required for functions returning "record"`)
		}
	} else if len(tf.ColumnDefs) > 0 {
		return "", nil, pgTableFuncErr(sqlStateSyntaxError, `a column definition list is only allowed for functions returning "record"`)
	}
	return alias, colAliases, nil
}

// parseTableFuncColList parses either a plain column alias list (c1, c2) or a
// typed column definition list (c1 type1, c2 type2) following a table function.
func (p *parser) parseTableFuncColList(tf *TableFunc, requireColDefs bool) ([]string, error) {
	if _, err := p.expect(TokLParen); err != nil {
		return nil, err
	}
	if p.cur.Kind == TokRParen {
		return nil, fmt.Errorf("%w: empty column list at offset %d", ErrSyntax, p.cur.Pos)
	}
	firstQuoted := p.cur.Kind == TokQuotedIdent
	firstCol, err := p.expectIdent()
	if err != nil {
		return nil, err
	}
	if p.cur.Kind == TokComma || p.cur.Kind == TokRParen {
		if requireColDefs {
			return nil, pgTableFuncErr(sqlStateSyntaxError, `a column definition list is required for functions returning "record"`)
		}
		cols := []string{firstCol}
		for p.cur.Kind == TokComma {
			p.advance()
			col, err := p.expectIdent()
			if err != nil {
				return nil, err
			}
			cols = append(cols, col)
		}
		if _, err := p.expect(TokRParen); err != nil {
			return nil, err
		}
		return cols, nil
	}

	seen := make(map[string]bool, 4)
	var defs []TableFuncColDef
	addDef := func(col string, quoted bool) error {
		typeName, err := p.parseCastTypeName()
		if err != nil {
			return err
		}
		key := col
		if !quoted {
			key = strings.ToLower(col)
		}
		if seen[key] {
			return pgTableFuncErr(sqlStateDuplicateColumn, `column name "%s" specified more than once`, col)
		}
		seen[key] = true
		normType, err := normalizeCastTargetType(typeName)
		if err != nil {
			return err
		}
		defs = append(defs, TableFuncColDef{Name: col, Type: typeName, NormType: normType, Quoted: quoted})
		return nil
	}
	if err := addDef(firstCol, firstQuoted); err != nil {
		return nil, err
	}
	for p.cur.Kind == TokComma {
		p.advance()
		quoted := p.cur.Kind == TokQuotedIdent
		col, err := p.expectIdent()
		if err != nil {
			return nil, err
		}
		if err := addDef(col, quoted); err != nil {
			return nil, err
		}
	}
	if _, err := p.expect(TokRParen); err != nil {
		return nil, err
	}
	tf.ColumnDefs = defs
	return nil, nil
}

func tableFuncW6ColumnNames(tf *TableFunc, alias string, colAliases []string) ([]string, bool) {
	switch tf.Name {
	case "STRING_TO_TABLE", "REGEXP_SPLIT_TO_TABLE":
		cols := []string{tableFuncOutputColName(tf, alias, colAliases)}
		if tf.WithOrdinality {
			cols = append(cols, "ordinality")
			if len(colAliases) > 1 && colAliases[1] != "" {
				cols[1] = colAliases[1]
			}
		}
		return cols, true
	case "JSON_TO_RECORD", "JSONB_TO_RECORD", "JSON_TO_RECORDSET", "JSONB_TO_RECORDSET":
		cols := make([]string, 0, len(tf.ColumnDefs)+1)
		for _, cd := range tf.ColumnDefs {
			cols = append(cols, cd.Name)
		}
		if tf.WithOrdinality {
			cols = append(cols, "ordinality")
		}
		return cols, true
	}
	return nil, false
}

func (ec *extendedExecCtx) evalPGTableFuncW6(tf *TableFunc, alias string, colAliases []string, args []query.Value) ([]string, [][]query.Value, error) {
	name := strings.ToLower(tf.Name)
	cols := tableFuncColumnNames(tf, alias, colAliases)
	if len(colAliases) > len(cols) {
		return nil, nil, fmt.Errorf("%w: table %q has %d columns available but %d columns specified", ErrSyntax, name, len(cols), len(colAliases))
	}
	switch tf.Name {
	case "STRING_TO_TABLE":
		rows, err := evalStringToTable(args, tf.WithOrdinality, ec.budget)
		return cols, rows, err
	case "REGEXP_SPLIT_TO_TABLE":
		rows, err := evalRegexpSplitToTable(args, tf.WithOrdinality, ec.budget)
		return cols, rows, err
	case "JSON_TO_RECORD", "JSONB_TO_RECORD":
		rows, err := evalJSONToRecord(name, args[0], tf.ColumnDefs, tf.WithOrdinality, ec.budget)
		return cols, rows, err
	case "JSON_TO_RECORDSET", "JSONB_TO_RECORDSET":
		rows, err := evalJSONToRecordSet(name, args[0], tf.ColumnDefs, tf.WithOrdinality, ec.budget)
		return cols, rows, err
	default:
		return nil, nil, fmt.Errorf("%w: unsupported table function %q", ErrUnsupportedSQL, tf.Name)
	}
}

func tableFuncArgText(fn string, idx int, v query.Value) (string, error) {
	if v.Kind != query.KindString && v.Kind != query.KindBytes {
		return "", fmt.Errorf("%w: %s argument %d must be text, got %s", ErrSyntax, fn, idx+1, v.Kind)
	}
	return string(v.Bytes), nil
}

func appendTableFuncRow(rows [][]query.Value, val query.Value, withOrd bool, budget *memBudget) ([][]query.Value, error) {
	var row []query.Value
	if withOrd {
		row = []query.Value{val, query.Int64Value(int64(len(rows) + 1))}
	} else {
		row = []query.Value{val}
	}
	if budget != nil {
		if err := budget.addValues(row); err != nil {
			return nil, err
		}
	}
	return append(rows, row), nil
}

func emitUTF8Runes(s string, emit func(string) error) error {
	for i := 0; i < len(s); {
		_, w := utf8.DecodeRuneInString(s[i:])
		if err := emit(s[i : i+w]); err != nil {
			return err
		}
		i += w
	}
	return nil
}

func evalStringToTable(args []query.Value, withOrd bool, budget *memBudget) ([][]query.Value, error) {
	if args[0].IsNullOrMissing() {
		return nil, nil
	}
	str, err := tableFuncArgText("string_to_table", 0, args[0])
	if err != nil {
		return nil, err
	}
	delimNull := args[1].IsNullOrMissing()
	var delim string
	if !delimNull {
		if delim, err = tableFuncArgText("string_to_table", 1, args[1]); err != nil {
			return nil, err
		}
	}
	hasNullStr := len(args) == 3 && !args[2].IsNullOrMissing()
	var nullStr string
	if hasNullStr {
		if nullStr, err = tableFuncArgText("string_to_table", 2, args[2]); err != nil {
			return nil, err
		}
	}
	if str == "" {
		return nil, nil
	}

	var rows [][]query.Value
	emit := func(elem string) error {
		v := query.StringValue(elem)
		if hasNullStr && elem == nullStr {
			v = query.NullValue()
		}
		rows, err = appendTableFuncRow(rows, v, withOrd, budget)
		return err
	}
	if delimNull {
		if err := emitUTF8Runes(str, emit); err != nil {
			return nil, err
		}
		return rows, nil
	}
	if delim == "" {
		if err := emit(str); err != nil {
			return nil, err
		}
		return rows, nil
	}
	for start := 0; ; {
		idx := strings.Index(str[start:], delim)
		if idx < 0 {
			if err := emit(str[start:]); err != nil {
				return nil, err
			}
			return rows, nil
		}
		if err := emit(str[start : start+idx]); err != nil {
			return nil, err
		}
		start += idx + len(delim)
	}
}

func compilePGRegexpSplit(pat, flags string) (re, reNonZero *regexp.Regexp, needsFullContext bool, err error) {
	if len(pat) > pgTableFuncMaxRegexpPatternBytes {
		return nil, nil, false, pgTableFuncErr(sqlStateInvalidRegexp, "invalid regular expression: pattern length %d exceeds maximum %d bytes", len(pat), pgTableFuncMaxRegexpPatternBytes)
	}
	caseInsensitive, multiLine, dotAll, quoteLiteral := false, false, true, false
	for i := 0; i < len(flags); i++ {
		switch flags[i] {
		case 'i':
			caseInsensitive = true
		case 'c':
			caseInsensitive = false
		case 's':
			dotAll, multiLine = true, false
		case 'm', 'n':
			dotAll, multiLine = false, true
		case 'p':
			dotAll, multiLine = false, false
		case 'w':
			dotAll, multiLine = true, true
		case 'q':
			quoteLiteral = true
		case 'g':
			return nil, nil, false, pgTableFuncErr(sqlStateInvalidParameter, "regexp_split_to_table does not support the global option")
		case 'x', 'b', 'e', 't':
			return nil, nil, false, fmt.Errorf("%w: regexp_split_to_table flag %q is not supported", ErrUnsupportedSQL, string(flags[i]))
		default:
			return nil, nil, false, pgTableFuncErr(sqlStateInvalidParameter, "invalid regular expression option: %q", flags[i])
		}
	}
	if quoteLiteral {
		pat = regexp.QuoteMeta(pat)
	} else if !dotAll {
		pat = pgRegexpExcludeNewlineFromNegatedClasses(pat)
	}
	var prefix strings.Builder
	if caseInsensitive || multiLine || dotAll {
		prefix.WriteString("(?")
		if caseInsensitive {
			prefix.WriteByte('i')
		}
		if multiLine {
			prefix.WriteByte('m')
		}
		if dotAll {
			prefix.WriteByte('s')
		}
		prefix.WriteByte(')')
	}
	fullPat := prefix.String() + pat
	re, err = regexp.Compile(fullPat)
	if err != nil {
		return nil, nil, false, pgTableFuncErr(sqlStateInvalidRegexp, "invalid regular expression: %v", err)
	}
	ast, err := syntax.Parse(fullPat, syntax.Perl)
	if err != nil {
		re.Longest()
		return re, re, true, nil
	}
	hasBeginText, hasNonGreedy, hasAlternate := false, false, false
	var walk func(n *syntax.Regexp)
	walk = func(n *syntax.Regexp) {
		if n == nil {
			return
		}
		switch n.Op {
		case syntax.OpBeginText:
			hasBeginText = true
			n.Op, n.Sub, n.Rune = syntax.OpNoMatch, nil, nil
		case syntax.OpBeginLine, syntax.OpWordBoundary, syntax.OpNoWordBoundary:
			needsFullContext = true
		case syntax.OpAlternate:
			hasAlternate = true
		case syntax.OpStar, syntax.OpPlus, syntax.OpQuest, syntax.OpRepeat:
			if (n.Flags & syntax.NonGreedy) != 0 {
				hasNonGreedy = true
			}
		}
		for _, sub := range n.Sub {
			walk(sub)
		}
	}
	walk(ast)
	if hasNonGreedy && hasAlternate {
		return nil, nil, false, fmt.Errorf("%w: regexp_split_to_table does not support combining alternation with non-greedy quantifiers", ErrUnsupportedSQL)
	}
	useLongest := !hasNonGreedy
	if useLongest {
		re.Longest()
	}
	if hasBeginText && !needsFullContext {
		if reNonZero, err = regexp.Compile(ast.String()); err != nil {
			needsFullContext, reNonZero = true, re
		} else if useLongest {
			reNonZero.Longest()
		}
	} else {
		reNonZero = re
	}
	return re, reNonZero, needsFullContext, nil
}

func pgRegexpExcludeNewlineFromNegatedClasses(pat string) string {
	var b strings.Builder
	b.Grow(len(pat) + 8)
	inClass := false
	for i := 0; i < len(pat); i++ {
		c := pat[i]
		if c == '\\' && i+1 < len(pat) {
			b.WriteByte(c)
			b.WriteByte(pat[i+1])
			i++
			continue
		}
		if !inClass && c == '[' {
			inClass = true
			b.WriteByte('[')
			if i+1 < len(pat) && pat[i+1] == '^' {
				b.WriteByte('^')
				i++
				if i+1 < len(pat) && (pat[i+1] == ']' || pat[i+1] == '-') {
					b.WriteByte(pat[i+1])
					i++
				}
				b.WriteString(`\n`)
			} else if i+1 < len(pat) && pat[i+1] == ']' {
				b.WriteByte(']')
				i++
			}
			continue
		}
		if inClass && c == '[' && i+1 < len(pat) && (pat[i+1] == ':' || pat[i+1] == '.' || pat[i+1] == '=') {
			delim := pat[i+1]
			b.WriteByte('[')
			b.WriteByte(delim)
			i += 2
			for i < len(pat) {
				b.WriteByte(pat[i])
				if pat[i] == delim && i+1 < len(pat) && pat[i+1] == ']' {
					i++
					b.WriteByte(']')
					break
				}
				i++
			}
			continue
		}
		if inClass && c == ']' {
			inClass = false
		}
		b.WriteByte(c)
	}
	return b.String()
}

func evalRegexpSplitToTable(args []query.Value, withOrd bool, budget *memBudget) ([][]query.Value, error) {
	for _, a := range args {
		if a.IsNullOrMissing() {
			return nil, nil
		}
	}
	str, err := tableFuncArgText("regexp_split_to_table", 0, args[0])
	if err != nil {
		return nil, err
	}
	pat, err := tableFuncArgText("regexp_split_to_table", 1, args[1])
	if err != nil {
		return nil, err
	}
	var flags string
	if len(args) == 3 {
		if flags, err = tableFuncArgText("regexp_split_to_table", 2, args[2]); err != nil {
			return nil, err
		}
	}
	re, reNonZero, needsFullContext, err := compilePGRegexpSplit(pat, flags)
	if err != nil {
		return nil, err
	}

	var rows [][]query.Value
	emit := func(s string) error {
		rows, err = appendTableFuncRow(rows, query.StringValue(s), withOrd, budget)
		return err
	}
	if pat == "" {
		if str == "" {
			if err := emit(""); err != nil {
				return nil, err
			}
			return rows, nil
		}
		if err := emitUTF8Runes(str, emit); err != nil {
			return nil, err
		}
		return rows, nil
	}
	if needsFullContext {
		maxMatches := -1
		if budget != nil && budget.limit > 0 {
			rem := budget.limit - budget.used
			if rem < 0 {
				rem = 0
			}
			minRowBytes := estimateRowBytes([]query.Value{query.StringValue("")})
			if withOrd {
				minRowBytes = estimateRowBytes([]query.Value{query.StringValue(""), query.Int64Value(1)})
			}
			maxRows := int(rem/minRowBytes) + 1
			maxMatches = 2*maxRows + 3
		}
		prevEnd := 0
		for _, m := range re.FindAllStringIndex(str, maxMatches) {
			if m[0] == m[1] {
				if m[0] == len(str) {
					break
				}
				if m[0] == prevEnd {
					continue
				}
			}
			if err := emit(str[prevEnd:m[0]]); err != nil {
				return nil, err
			}
			prevEnd = m[1]
		}
		if err := emit(str[prevEnd:]); err != nil {
			return nil, err
		}
		return rows, nil
	}

	prevEnd, searchPos := 0, 0
	for {
		var loc []int
		if searchPos == 0 {
			loc = re.FindStringIndex(str)
		} else if loc = reNonZero.FindStringIndex(str[searchPos:]); loc != nil {
			loc[0] += searchPos
			loc[1] += searchPos
		}
		if loc == nil {
			if err := emit(str[prevEnd:]); err != nil {
				return nil, err
			}
			return rows, nil
		}
		m0, m1 := loc[0], loc[1]
		if m0 == m1 {
			if m0 == len(str) {
				if err := emit(str[prevEnd:]); err != nil {
					return nil, err
				}
				return rows, nil
			}
			_, w := utf8.DecodeRuneInString(str[m0:])
			if m0 == prevEnd {
				searchPos = m0 + w
				continue
			}
			if err := emit(str[prevEnd:m0]); err != nil {
				return nil, err
			}
			prevEnd, searchPos = m1, m0+w
			continue
		}
		if err := emit(str[prevEnd:m0]); err != nil {
			return nil, err
		}
		prevEnd, searchPos = m1, m1
	}
}

func jsonTypeNameForFunc(fn string) string {
	if strings.HasPrefix(fn, "jsonb_") {
		return "jsonb"
	}
	return "json"
}

func makeNullRecordRow(colCount int, withOrd bool, ord int64) []query.Value {
	n := colCount
	if withOrd {
		n++
	}
	row := make([]query.Value, n)
	for i := 0; i < colCount; i++ {
		row[i] = query.NullValue()
	}
	if withOrd {
		row[colCount] = query.Int64Value(ord)
	}
	return row
}

func newJSONTableFuncDecoder(fn string, arg query.Value) (*json.Decoder, error) {
	raw, err := tableFuncArgText(fn, 0, arg)
	if err != nil {
		return nil, err
	}
	rawBytes := []byte(raw)
	if !json.Valid(rawBytes) {
		return nil, pgTableFuncErr(sqlStateInvalidTextRepr, "invalid input syntax for type %s", jsonTypeNameForFunc(fn))
	}
	dec := json.NewDecoder(bytes.NewReader(rawBytes))
	dec.UseNumber()
	return dec, nil
}

func evalJSONToRecord(fn string, arg query.Value, colDefs []TableFuncColDef, withOrd bool, budget *memBudget) ([][]query.Value, error) {
	if arg.IsNullOrMissing() {
		row := makeNullRecordRow(len(colDefs), withOrd, 1)
		if budget != nil {
			if err := budget.addValues(row); err != nil {
				return nil, err
			}
		}
		return [][]query.Value{row}, nil
	}
	dec, err := newJSONTableFuncDecoder(fn, arg)
	if err != nil {
		return nil, err
	}
	var parsed any
	if err := dec.Decode(&parsed); err != nil {
		return nil, pgTableFuncErr(sqlStateInvalidTextRepr, "invalid input syntax for type %s", jsonTypeNameForFunc(fn))
	}
	obj, ok := parsed.(map[string]any)
	if !ok {
		return nil, pgTableFuncErr(sqlStateInvalidParameter, "cannot call %s on a non-object", fn)
	}
	row, err := buildJSONRecordRow(obj, colDefs, withOrd, 1)
	if err != nil {
		return nil, err
	}
	if budget != nil {
		if err := budget.addValues(row); err != nil {
			return nil, err
		}
	}
	return [][]query.Value{row}, nil
}

func evalJSONToRecordSet(fn string, arg query.Value, colDefs []TableFuncColDef, withOrd bool, budget *memBudget) ([][]query.Value, error) {
	if arg.IsNullOrMissing() {
		return nil, nil
	}
	dec, err := newJSONTableFuncDecoder(fn, arg)
	if err != nil {
		return nil, err
	}
	tok, err := dec.Token()
	if err != nil {
		return nil, pgTableFuncErr(sqlStateInvalidTextRepr, "invalid input syntax for type %s", jsonTypeNameForFunc(fn))
	}
	delim, ok := tok.(json.Delim)
	if !ok || delim != '[' {
		return nil, pgTableFuncErr(sqlStateInvalidParameter, "cannot call %s on a non-array", fn)
	}

	var rows [][]query.Value
	for dec.More() {
		var elem any
		if err := dec.Decode(&elem); err != nil {
			return nil, pgTableFuncErr(sqlStateInvalidTextRepr, "invalid input syntax for type %s", jsonTypeNameForFunc(fn))
		}
		obj, ok := elem.(map[string]any)
		if !ok {
			return nil, pgTableFuncErr(sqlStateInvalidParameter, "cannot call %s on a non-object", fn)
		}
		row, err := buildJSONRecordRow(obj, colDefs, withOrd, int64(len(rows)+1))
		if err != nil {
			return nil, err
		}
		if budget != nil {
			if err := budget.addValues(row); err != nil {
				return nil, err
			}
		}
		rows = append(rows, row)
	}
	if _, err := dec.Token(); err != nil {
		return nil, pgTableFuncErr(sqlStateInvalidTextRepr, "invalid input syntax for type %s", jsonTypeNameForFunc(fn))
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, pgTableFuncErr(sqlStateInvalidTextRepr, "invalid input syntax for type %s", jsonTypeNameForFunc(fn))
	}
	return rows, nil
}

func buildJSONRecordRow(obj map[string]any, colDefs []TableFuncColDef, withOrd bool, ord int64) ([]query.Value, error) {
	n := len(colDefs)
	if withOrd {
		n++
	}
	row := make([]query.Value, n)
	for i, cd := range colDefs {
		key := cd.Name
		if !cd.Quoted {
			key = strings.ToLower(cd.Name)
		}
		raw, ok := obj[key]
		if !ok || raw == nil {
			row[i] = query.NullValue()
			continue
		}
		v, err := convertJSONFieldValue(raw, cd)
		if err != nil {
			return nil, err
		}
		row[i] = v
	}
	if withOrd {
		row[len(colDefs)] = query.Int64Value(ord)
	}
	return row, nil
}

func convertJSONFieldValue(raw any, cd TableFuncColDef) (query.Value, error) {
	if raw == nil {
		return query.NullValue(), nil
	}
	baseType := strings.ToUpper(strings.TrimSpace(cd.Type))
	if baseType == "JSON" || baseType == "JSONB" {
		b, err := json.Marshal(raw)
		if err != nil {
			return query.Value{}, pgTableFuncErr(sqlStateInvalidTextRepr, "%s", err.Error())
		}
		return query.StringValue(string(b)), nil
	}
	if strings.HasSuffix(cd.NormType, "[]") {
		if arr, ok := raw.([]any); ok {
			elemBase := baseType
			for strings.HasSuffix(elemBase, "[]") {
				elemBase = strings.TrimSpace(strings.TrimSuffix(elemBase, "[]"))
			}
			elemNorm := cd.NormType
			for strings.HasSuffix(elemNorm, "[]") {
				elemNorm = strings.TrimSuffix(elemNorm, "[]")
			}
			scalarCD := TableFuncColDef{Name: cd.Name, Type: elemBase, NormType: elemNorm}
			v, _, err := convertJSONArrayElems(arr, scalarCD)
			return v, err
		}
		if s, ok := raw.(string); ok {
			v, err := evalSQLCastValue(query.StringValue(s), cd.NormType)
			if err != nil {
				return query.Value{}, wrapJSONCastError(err)
			}
			return v, nil
		}
		return query.Value{}, pgTableFuncErr(sqlStateInvalidTextRepr, "invalid input syntax for type %s", strings.ToLower(cd.Type))
	}

	var s string
	switch v := raw.(type) {
	case string:
		s = v
	case json.Number:
		s = v.String()
	case bool:
		if v {
			s = "true"
		} else {
			s = "false"
		}
	case map[string]any, []any:
		b, err := json.Marshal(v)
		if err != nil {
			return query.Value{}, pgTableFuncErr(sqlStateInvalidTextRepr, "%s", err.Error())
		}
		s = string(b)
	default:
		s = fmt.Sprint(v)
	}
	if err := checkJSONCharLength(s, cd.NormType); err != nil {
		return query.Value{}, err
	}
	if err := validateDeclaredScalarType(s, baseType); err != nil {
		return query.Value{}, err
	}
	val, err := evalSQLCastValue(query.StringValue(s), cd.NormType)
	if err != nil {
		return query.Value{}, wrapJSONCastError(err)
	}
	return val, nil
}

func validateDeclaredScalarType(s, rawType string) error {
	base := rawType
	if lp := strings.IndexByte(base, '('); lp >= 0 {
		if rp := strings.IndexByte(base[lp+1:], ')'); rp >= 0 {
			base = strings.TrimSpace(base[:lp] + base[lp+1+rp+1:])
		}
	}
	switch base {
	case "DATE", "UUID", "TIMESTAMP", "TIMESTAMPTZ",
		"TIMESTAMP WITH TIME ZONE", "TIMESTAMP WITHOUT TIME ZONE":
		valid, msg, _, code, err := query.PgInputErrorInfo(s, base)
		if err != nil {
			return fmt.Errorf("%w: unsupported record column type %q", ErrUnsupportedSQL, rawType)
		}
		if !valid {
			return &SQLStateError{Code: code, Message: msg}
		}
	case "TIME", "TIME WITHOUT TIME ZONE":
		trimmed := strings.TrimSpace(s)
		for _, layout := range []string{"15:04:05.999999", "15:04:05", "15:04"} {
			if _, err := time.Parse(layout, trimmed); err == nil {
				return nil
			}
		}
		return pgTableFuncErr("22007", "invalid input syntax for type time: %q", s)
	}
	return nil
}

func convertJSONArrayElems(arr []any, scalarCD TableFuncColDef) (query.Value, []int, error) {
	isJSONElem := scalarCD.Type == "JSON" || scalarCD.Type == "JSONB"
	elems := make([]query.Value, len(arr))
	if isJSONElem || len(arr) == 0 {
		for i, item := range arr {
			v, err := convertJSONFieldValue(item, scalarCD)
			if err != nil {
				return query.Value{}, nil, err
			}
			elems[i] = v
		}
		return query.ArrayValue(elems), []int{len(arr)}, nil
	}
	_, expectSubArr := arr[0].([]any)
	var wantSubDims []int
	for i, item := range arr {
		sub, isSubArr := item.([]any)
		if isSubArr != expectSubArr {
			return query.Value{}, nil, pgTableFuncErr(sqlStateInvalidTextRepr, "multidimensional arrays must have sub-arrays with matching dimensions")
		}
		if expectSubArr {
			v, subDims, err := convertJSONArrayElems(sub, scalarCD)
			if err != nil {
				return query.Value{}, nil, err
			}
			if i == 0 {
				wantSubDims = subDims
			} else if len(subDims) != len(wantSubDims) {
				return query.Value{}, nil, pgTableFuncErr(sqlStateInvalidTextRepr, "multidimensional arrays must have sub-arrays with matching dimensions")
			} else {
				for j := range subDims {
					if subDims[j] != wantSubDims[j] {
						return query.Value{}, nil, pgTableFuncErr(sqlStateInvalidTextRepr, "multidimensional arrays must have sub-arrays with matching dimensions")
					}
				}
			}
			elems[i] = v
			continue
		}
		v, err := convertJSONFieldValue(item, scalarCD)
		if err != nil {
			return query.Value{}, nil, err
		}
		elems[i] = v
	}
	dims := make([]int, 0, 1+len(wantSubDims))
	dims = append(dims, len(arr))
	dims = append(dims, wantSubDims...)
	return query.ArrayValue(elems), dims, nil
}

func checkJSONCharLength(s, normType string) error {
	if strings.HasPrefix(normType, "VARCHAR(") && strings.HasSuffix(normType, ")") {
		if n, err := strconv.Atoi(normType[len("VARCHAR(") : len(normType)-1]); err == nil && utf8.RuneCountInString(s) > n {
			return pgTableFuncErr(sqlStateStringDataRightTruncation, "value too long for type character varying(%d)", n)
		}
	} else if strings.HasPrefix(normType, "CHAR(") && strings.HasSuffix(normType, ")") {
		if n, err := strconv.Atoi(normType[len("CHAR(") : len(normType)-1]); err == nil && utf8.RuneCountInString(strings.TrimRight(s, " ")) > n {
			return pgTableFuncErr(sqlStateStringDataRightTruncation, "value too long for type character(%d)", n)
		}
	}
	return nil
}

func wrapJSONCastError(err error) error {
	msg := err.Error()
	if strings.Contains(msg, "out of range") || strings.Contains(msg, "overflow") {
		return pgTableFuncErr(sqlStateNumericOutOfRange, "%s", msg)
	}
	return pgTableFuncErr(sqlStateInvalidTextRepr, "%s", msg)
}
