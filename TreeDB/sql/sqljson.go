package sql

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/snissn/gomap/TreeDB/query"
)

type jsonTableColKind uint8

const (
	jtColOrdinality jsonTableColKind = iota
	jtColValue
	jtColQuery
	jtColExists
)

// JSONTableColSpec describes one column in JSON_TABLE(... COLUMNS (...)).
type JSONTableColSpec struct {
	Name       string
	Kind       jsonTableColKind
	Path       string
	Cfg        query.SQLJSONConfig
	EmpDefExpr Expr
	ErrDefExpr Expr
}

// JSONTableSpec holds the parsed specification for a FROM JSON_TABLE(...) clause.
type JSONTableSpec struct {
	CtxExpr      Expr
	PathExpr     Expr
	Vars         []query.SQLJSONVarMeta
	VarExprs     []Expr
	Cols         []JSONTableColSpec
	ErrorOnError bool
}

func isRawJSONType(raw string) bool {
	u := strings.ToUpper(strings.TrimSpace(raw))
	return u == "JSON" || u == "JSONB"
}

func isNullLiteralExpr(e Expr) bool {
	lit, ok := e.(*LiteralExpr)
	return ok && lit.Val.IsNullOrMissing()
}

func isSQLJSONTypedExpr(e Expr) bool {
	switch n := e.(type) {
	case *CastExpr:
		return isRawJSONType(n.TargetType)
	case *CaseExpr:
		hasJSON := false
		for _, w := range n.Whens {
			if isNullLiteralExpr(w.Result) {
				continue
			}
			if !isSQLJSONTypedExpr(w.Result) {
				return false
			}
			hasJSON = true
		}
		if n.Else != nil && !isNullLiteralExpr(n.Else) {
			if !isSQLJSONTypedExpr(n.Else) {
				return false
			}
			hasJSON = true
		}
		return hasJSON
	case *FuncExpr:
		switch n.Name {
		case "JSON_QUERY", "JSON_VALUE":
			if len(n.Args) >= 3 {
				if lit, ok := n.Args[2].(*LiteralExpr); ok {
					var cfg query.SQLJSONConfig
					if err := json.Unmarshal([]byte(lit.Val.AsString()), &cfg); err == nil {
						return cfg.RetIsJSON
					}
				}
			}
			return n.Name == "JSON_QUERY"
		case "COALESCE":
			hasJSON := false
			for _, a := range n.Args {
				if isNullLiteralExpr(a) {
					continue
				}
				if !isSQLJSONTypedExpr(a) {
					return false
				}
				hasJSON = true
			}
			return hasJSON
		case "NULLIF":
			return len(n.Args) >= 1 && isSQLJSONTypedExpr(n.Args[0])
		case "JSONB_BUILD_OBJECT", "JSON_BUILD_OBJECT",
			"JSONB_BUILD_ARRAY", "JSON_BUILD_ARRAY", "TO_JSON", "TO_JSONB",
			"JSONB_PATH_QUERY", "JSONB_PATH_QUERY_FIRST", "JSONB_PATH_QUERY_ARRAY",
			"JSONB_SET", "JSONB_INSERT":
			return true
		}
	}
	return false
}

func (p *parser) parseSQLJSONFormatJSON() (bool, error) {
	if !p.isIdentWord("FORMAT") {
		return false, nil
	}
	p.advance()
	if !p.isIdentWord("JSON") {
		return false, fmt.Errorf("%w: unsupported FORMAT %q in SQL/JSON expression", ErrUnsupportedSQL, p.cur.Raw)
	}
	p.advance()
	if p.isIdentWord("ENCODING") {
		return false, fmt.Errorf("%w: FORMAT JSON ENCODING is not supported", ErrUnsupportedSQL)
	}
	return true, nil
}

func (p *parser) parseSQLJSONPassing() ([]query.SQLJSONVarMeta, []Expr, error) {
	if !p.isIdentWord("PASSING") {
		return nil, nil, nil
	}
	p.advance()
	var meta []query.SQLJSONVarMeta
	var exprs []Expr
	seen := make(map[string]bool)
	for {
		expr, err := p.parseExpr()
		if err != nil {
			return nil, nil, err
		}
		if _, err := p.expect(TokAs); err != nil {
			return nil, nil, err
		}
		quoted := p.cur.Kind == TokQuotedIdent
		name, err := p.expectIdent()
		if err != nil {
			return nil, nil, err
		}
		if !quoted {
			name = strings.ToLower(name)
		}
		if seen[name] {
			return nil, nil, fmt.Errorf("%w: duplicate PASSING variable name %q", ErrSyntax, name)
		}
		seen[name] = true
		meta = append(meta, query.SQLJSONVarMeta{Name: name, IsJSON: isSQLJSONTypedExpr(expr)})
		exprs = append(exprs, expr)
		if p.cur.Kind != TokComma {
			break
		}
		p.advance()
	}
	return meta, exprs, nil
}

func (p *parser) parseSQLJSONWrapper() (query.SQLJSONWrapper, bool, error) {
	if p.isIdentWord("WITHOUT") {
		p.advance()
		if p.isIdentWord("ARRAY") {
			p.advance()
		}
		if !p.isIdentWord("WRAPPER") {
			return query.SQLJSONWrapNone, false, fmt.Errorf("%w: expected WRAPPER after WITHOUT at offset %d", ErrSyntax, p.cur.Pos)
		}
		p.advance()
		return query.SQLJSONWrapNone, true, nil
	}
	if p.cur.Kind == TokWith {
		p.advance()
		wrap := query.SQLJSONWrapUnconditional
		if p.isIdentWord("CONDITIONAL") {
			wrap = query.SQLJSONWrapConditional
			p.advance()
		} else if p.isIdentWord("UNCONDITIONAL") {
			p.advance()
		}
		if p.isIdentWord("ARRAY") {
			p.advance()
		}
		if !p.isIdentWord("WRAPPER") {
			return query.SQLJSONWrapNone, false, fmt.Errorf("%w: expected WRAPPER after WITH at offset %d", ErrSyntax, p.cur.Pos)
		}
		p.advance()
		return wrap, true, nil
	}
	return query.SQLJSONWrapNone, false, nil
}

func (p *parser) parseSQLJSONQuotes() (bool, bool, error) {
	var omit bool
	if p.isIdentWord("KEEP") {
		omit = false
	} else if p.isIdentWord("OMIT") {
		omit = true
	} else {
		return false, false, nil
	}
	p.advance()
	if !p.isIdentWord("QUOTES") {
		return false, false, fmt.Errorf("%w: expected QUOTES at offset %d", ErrSyntax, p.cur.Pos)
	}
	p.advance()
	if p.cur.Kind == TokOn {
		p.advance()
		if !p.isIdentWord("SCALAR") {
			return false, false, fmt.Errorf("%w: expected SCALAR STRING after QUOTES ON at offset %d", ErrSyntax, p.cur.Pos)
		}
		p.advance()
		if !p.isIdentWord("STRING") {
			return false, false, fmt.Errorf("%w: expected STRING after QUOTES ON SCALAR at offset %d", ErrSyntax, p.cur.Pos)
		}
		p.advance()
	}
	return omit, true, nil
}

func (p *parser) parseSQLJSONExistsOnError() (query.SQLJSONBehavior, error) {
	beh := query.SQLJSONBehFalse
	hasErr := false
	switch {
	case p.cur.Kind == TokTrue:
		beh = query.SQLJSONBehTrue
		hasErr = true
		p.advance()
	case p.cur.Kind == TokFalse:
		beh = query.SQLJSONBehFalse
		hasErr = true
		p.advance()
	case p.isIdentWord("UNKNOWN"):
		beh = query.SQLJSONBehUnknown
		hasErr = true
		p.advance()
	case p.isIdentWord("ERROR"):
		beh = query.SQLJSONBehError
		hasErr = true
		p.advance()
	default:
		return beh, nil
	}
	if hasErr {
		if _, err := p.expect(TokOn); err != nil {
			return beh, err
		}
		if p.isIdentWord("EMPTY") {
			return beh, fmt.Errorf("%w: JSON_EXISTS does not support ON EMPTY", ErrSyntax)
		}
		if !p.isIdentWord("ERROR") {
			return beh, fmt.Errorf("%w: expected ERROR after ON in JSON_EXISTS at offset %d", ErrSyntax, p.cur.Pos)
		}
		p.advance()
	}
	return beh, nil
}

func (p *parser) parseSQLJSONOnClauses(allowEmptyContainer bool) (
	onEmpty query.SQLJSONBehavior, empDef Expr,
	onError query.SQLJSONBehavior, errDef Expr,
	err error,
) {
	onEmpty = query.SQLJSONBehNull
	onError = query.SQLJSONBehNull
	seenEmpty, seenError := false, false
	for {
		var beh query.SQLJSONBehavior
		var defExpr Expr
		switch {
		case p.isIdentWord("ERROR"):
			beh = query.SQLJSONBehError
			p.advance()
		case p.cur.Kind == TokNull:
			beh = query.SQLJSONBehNull
			p.advance()
		case p.isIdentWord("EMPTY"):
			if !allowEmptyContainer {
				return 0, nil, 0, nil, fmt.Errorf("%w: EMPTY ON EMPTY/ERROR is only allowed for JSON_QUERY", ErrSyntax)
			}
			p.advance()
			beh = query.SQLJSONBehEmptyArray
			if p.isIdentWord("ARRAY") {
				p.advance()
			} else if p.isIdentWord("OBJECT") {
				beh = query.SQLJSONBehEmptyObject
				p.advance()
			}
		case p.isIdentWord("DEFAULT"):
			p.advance()
			defExpr, err = p.parseExpr()
			if err != nil {
				return 0, nil, 0, nil, err
			}
			beh = query.SQLJSONBehDefault
		default:
			return onEmpty, empDef, onError, errDef, nil
		}
		if _, err = p.expect(TokOn); err != nil {
			return 0, nil, 0, nil, err
		}
		if p.isIdentWord("EMPTY") {
			if seenEmpty {
				return 0, nil, 0, nil, fmt.Errorf("%w: duplicate ON EMPTY clause", ErrSyntax)
			}
			seenEmpty = true
			onEmpty, empDef = beh, defExpr
			p.advance()
		} else if p.isIdentWord("ERROR") {
			if seenError {
				return 0, nil, 0, nil, fmt.Errorf("%w: duplicate ON ERROR clause", ErrSyntax)
			}
			seenError = true
			onError, errDef = beh, defExpr
			p.advance()
		} else {
			return 0, nil, 0, nil, fmt.Errorf("%w: expected EMPTY or ERROR after ON at offset %d", ErrSyntax, p.cur.Pos)
		}
	}
}

func (p *parser) parseSQLJSONExpr(name string) (Expr, error) {
	ctxExpr, err := p.parseExpr()
	if err != nil {
		return nil, err
	}
	if _, err := p.parseSQLJSONFormatJSON(); err != nil {
		return nil, err
	}
	if _, err := p.expect(TokComma); err != nil {
		return nil, err
	}
	pathExpr, err := p.parseExpr()
	if err != nil {
		return nil, err
	}
	varMeta, varExprs, err := p.parseSQLJSONPassing()
	if err != nil {
		return nil, err
	}

	cfg := query.SQLJSONConfig{Vars: varMeta}
	var empDef, errDef Expr
	switch name {
	case "JSON_EXISTS":
		cfg.OnError, err = p.parseSQLJSONExistsOnError()
		if err != nil {
			return nil, err
		}
	case "JSON_VALUE":
		cfg.RetType = "TEXT"
		if p.isIdentWord("RETURNING") {
			p.advance()
			rawType, err := p.parseCastTypeName()
			if err != nil {
				return nil, err
			}
			if hasFmt, err := p.parseSQLJSONFormatJSON(); err != nil {
				return nil, err
			} else if hasFmt {
				return nil, fmt.Errorf("%w: FORMAT JSON is not allowed in JSON_VALUE RETURNING", ErrSyntax)
			}
			normType, err := normalizeCastTargetType(rawType)
			if err != nil {
				return nil, err
			}
			cfg.RetType = normType
			cfg.RetIsJSON = isRawJSONType(rawType)
		}
		cfg.OnEmpty, empDef, cfg.OnError, errDef, err = p.parseSQLJSONOnClauses(false)
		if err != nil {
			return nil, err
		}
	case "JSON_QUERY":
		cfg.RetType = "TEXT"
		cfg.RetIsJSON = true
		if p.isIdentWord("RETURNING") {
			p.advance()
			rawType, err := p.parseCastTypeName()
			if err != nil {
				return nil, err
			}
			if _, err := p.parseSQLJSONFormatJSON(); err != nil {
				return nil, err
			}
			normType, err := normalizeCastTargetType(rawType)
			if err != nil {
				return nil, err
			}
			cfg.RetType = normType
			cfg.RetIsJSON = isRawJSONType(rawType)
		}
		wrap, _, err := p.parseSQLJSONWrapper()
		if err != nil {
			return nil, err
		}
		cfg.Wrapper = wrap
		omit, _, err := p.parseSQLJSONQuotes()
		if err != nil {
			return nil, err
		}
		cfg.OmitQuotes = omit
		if cfg.OmitQuotes && cfg.Wrapper != query.SQLJSONWrapNone {
			return nil, fmt.Errorf("%w: cannot specify both WITH WRAPPER and OMIT QUOTES", ErrSyntax)
		}
		cfg.OnEmpty, empDef, cfg.OnError, errDef, err = p.parseSQLJSONOnClauses(true)
		if err != nil {
			return nil, err
		}
	}

	if _, err := p.expect(TokRParen); err != nil {
		return nil, err
	}
	if p.cur.Kind == TokOver {
		return nil, fmt.Errorf("%w: window functions (OVER) are not supported on %s", ErrUnsupportedSQL, name)
	}
	cfgBytes, err := json.Marshal(cfg)
	if err != nil {
		return nil, err
	}
	args := make([]Expr, 0, 5+len(varExprs))
	args = append(args, ctxExpr, pathExpr, &LiteralExpr{Val: query.StringValue(string(cfgBytes))})
	if name != "JSON_EXISTS" {
		if empDef == nil {
			empDef = &LiteralExpr{Val: query.NullValue()}
		}
		if errDef == nil {
			errDef = &LiteralExpr{Val: query.NullValue()}
		}
		args = append(args, empDef, errDef)
	}
	args = append(args, varExprs...)
	return &FuncExpr{Name: name, Args: args}, nil
}

func (p *parser) parseJSONTable() (*TableFunc, error) {
	if _, err := p.expect(TokLParen); err != nil {
		return nil, err
	}
	ctxExpr, err := p.parseExpr()
	if err != nil {
		return nil, err
	}
	if _, err := p.parseSQLJSONFormatJSON(); err != nil {
		return nil, err
	}
	if _, err := p.expect(TokComma); err != nil {
		return nil, err
	}
	pathExpr, err := p.parseExpr()
	if err != nil {
		return nil, err
	}
	if p.cur.Kind == TokAs {
		p.advance()
		if _, err := p.expectIdent(); err != nil {
			return nil, err
		}
	}
	varMeta, varExprs, err := p.parseSQLJSONPassing()
	if err != nil {
		return nil, err
	}
	if !p.isIdentWord("COLUMNS") {
		return nil, fmt.Errorf("%w: expected COLUMNS in JSON_TABLE at offset %d", ErrSyntax, p.cur.Pos)
	}
	p.advance()
	if _, err := p.expect(TokLParen); err != nil {
		return nil, err
	}
	if p.cur.Kind == TokRParen {
		return nil, fmt.Errorf("%w: JSON_TABLE requires at least one column", ErrSyntax)
	}

	var cols []JSONTableColSpec
	allArgs := []Expr{ctxExpr, pathExpr}
	allArgs = append(allArgs, varExprs...)
	seenCols := make(map[string]bool)
	for {
		if p.isIdentWord("NESTED") {
			return nil, fmt.Errorf("%w: NESTED PATH in JSON_TABLE is not supported", ErrUnsupportedSQL)
		}
		colName, err := p.expectIdent()
		if err != nil {
			return nil, err
		}
		lowerName := strings.ToLower(colName)
		if seenCols[lowerName] {
			return nil, pgTableFuncErr(sqlStateDuplicateColumn, "column name %q specified more than once", colName)
		}
		seenCols[lowerName] = true

		col := JSONTableColSpec{Name: colName}
		if p.isIdentWord("FOR") {
			p.advance()
			if !p.isIdentWord("ORDINALITY") {
				return nil, fmt.Errorf("%w: expected ORDINALITY after FOR in JSON_TABLE at offset %d", ErrSyntax, p.cur.Pos)
			}
			p.advance()
			col.Kind = jtColOrdinality
		} else {
			rawType, err := p.parseCastTypeName()
			if err != nil {
				return nil, err
			}
			normType, err := normalizeCastTargetType(rawType)
			if err != nil {
				return nil, err
			}
			isJSON := isRawJSONType(rawType)
			col.Cfg.RetType = normType
			col.Cfg.RetIsJSON = isJSON

			if p.cur.Kind == TokExists {
				p.advance()
				col.Kind = jtColExists
				col.Path = query.SQLJSONDefaultColPath(colName)
				if p.isIdentWord("PATH") {
					p.advance()
					if p.cur.Kind != TokString {
						return nil, fmt.Errorf("%w: expected string literal after PATH in JSON_TABLE at offset %d", ErrSyntax, p.cur.Pos)
					}
					col.Path = unescapeSQLQuote(p.cur.Raw, '\'')
					p.advance()
				}
				col.Cfg.OnError, err = p.parseSQLJSONExistsOnError()
				if err != nil {
					return nil, err
				}
			} else {
				hasFmt, err := p.parseSQLJSONFormatJSON()
				if err != nil {
					return nil, err
				}
				col.Path = query.SQLJSONDefaultColPath(colName)
				if p.isIdentWord("PATH") {
					p.advance()
					if p.cur.Kind != TokString {
						return nil, fmt.Errorf("%w: expected string literal after PATH in JSON_TABLE at offset %d", ErrSyntax, p.cur.Pos)
					}
					col.Path = unescapeSQLQuote(p.cur.Raw, '\'')
					p.advance()
				}
				wrap, hasWrap, err := p.parseSQLJSONWrapper()
				if err != nil {
					return nil, err
				}
				omit, hasQuotes, err := p.parseSQLJSONQuotes()
				if err != nil {
					return nil, err
				}
				if omit && wrap != query.SQLJSONWrapNone {
					return nil, fmt.Errorf("%w: cannot specify both WITH WRAPPER and OMIT QUOTES", ErrSyntax)
				}
				isQueryCol := hasFmt || hasWrap || hasQuotes || isJSON
				if isQueryCol {
					col.Kind = jtColQuery
				} else {
					col.Kind = jtColValue
				}
				col.Cfg.Wrapper = wrap
				col.Cfg.OmitQuotes = omit
				col.Cfg.OnEmpty, col.EmpDefExpr, col.Cfg.OnError, col.ErrDefExpr, err = p.parseSQLJSONOnClauses(isQueryCol)
				if err != nil {
					return nil, err
				}
				if col.EmpDefExpr != nil {
					allArgs = append(allArgs, col.EmpDefExpr)
				}
				if col.ErrDefExpr != nil {
					allArgs = append(allArgs, col.ErrDefExpr)
				}
			}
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
	if p.isIdentWord("PLAN") {
		return nil, fmt.Errorf("%w: PLAN clause in JSON_TABLE is not supported", ErrUnsupportedSQL)
	}
	errorOnError := false
	if p.isIdentWord("ERROR") || p.isIdentWord("EMPTY") {
		if p.isIdentWord("ERROR") {
			errorOnError = true
			p.advance()
		} else {
			p.advance()
			if p.isIdentWord("ARRAY") {
				p.advance()
			}
		}
		if _, err := p.expect(TokOn); err != nil {
			return nil, err
		}
		if !p.isIdentWord("ERROR") {
			return nil, fmt.Errorf("%w: expected ERROR after ON in JSON_TABLE at offset %d", ErrSyntax, p.cur.Pos)
		}
		p.advance()
	}
	if _, err := p.expect(TokRParen); err != nil {
		return nil, err
	}
	return &TableFunc{
		Name: "JSON_TABLE",
		Args: allArgs,
		JSONTable: &JSONTableSpec{
			CtxExpr:      ctxExpr,
			PathExpr:     pathExpr,
			Vars:         varMeta,
			VarExprs:     varExprs,
			Cols:         cols,
			ErrorOnError: errorOnError,
		},
	}, nil
}

func jsonTableColumnNames(tf *TableFunc, colAliases []string) []string {
	if tf == nil || tf.JSONTable == nil {
		return nil
	}
	cols := make([]string, len(tf.JSONTable.Cols))
	for i, c := range tf.JSONTable.Cols {
		cols[i] = c.Name
		if i < len(colAliases) && colAliases[i] != "" {
			cols[i] = colAliases[i]
		}
	}
	return cols
}

func (ec *extendedExecCtx) evalJSONTable(tf *TableFunc, alias string, colAliases []string, outer *outerScope) (*memTable, error) {
	if tf == nil || tf.JSONTable == nil {
		return nil, fmt.Errorf("%w: invalid JSON_TABLE specification", ErrSyntax)
	}
	spec := tf.JSONTable
	cols := jsonTableColumnNames(tf, colAliases)
	if len(colAliases) > len(cols) {
		return nil, fmt.Errorf("%w: table %q has %d columns available but %d columns specified", ErrSyntax, "json_table", len(cols), len(colAliases))
	}

	emptyTbl := newMemTable(nil)
	emptyTbl.databaseName = DatabaseNameFromContext(ec.ctx)
	emptyTbl.sessionLookup = SessionParamLookupFromContext(ec.ctx)

	evalColFree := func(expr Expr) (query.Value, error) {
		resolved, err := ec.resolveSubqueriesInExpr(expr, outer, emptyTbl)
		if err != nil {
			return query.Value{}, err
		}
		if exprHasIdent(resolved) {
			return query.Value{}, fmt.Errorf("%w: json_table arguments cannot reference columns (correlated lateral table functions are not supported)", ErrUnsupportedSQL)
		}
		ce, err := compileMemExpr(resolved, emptyTbl, ec.params)
		if err != nil {
			return query.Value{}, err
		}
		return ce.eval(nil)
	}

	ctxVal, err := evalColFree(spec.CtxExpr)
	if err != nil {
		return nil, err
	}
	pathVal, err := evalColFree(spec.PathExpr)
	if err != nil {
		return nil, err
	}
	varVals := make([]query.Value, len(spec.VarExprs))
	for i, ve := range spec.VarExprs {
		if varVals[i], err = evalColFree(ve); err != nil {
			return nil, err
		}
	}
	rc, err := query.EvalSQLJSONTableRoot(ctxVal, pathVal, spec.Vars, varVals, spec.ErrorOnError, nil)
	if err != nil {
		return nil, err
	}

	rows := make([][]query.Value, 0, rc.Len())
	for rowIdx := 0; rowIdx < rc.Len(); rowIdx++ {
		row := make([]query.Value, len(spec.Cols))
		for ci, col := range spec.Cols {
			var v query.Value
			switch col.Kind {
			case jtColOrdinality:
				v = query.Int64Value(int64(rowIdx + 1))
			case jtColExists:
				v, err = rc.EvalRowExists(rowIdx, col.Path, &col.Cfg, nil)
			case jtColValue:
				var empFn, errFn func() (query.Value, error)
				if col.EmpDefExpr != nil {
					e := col.EmpDefExpr
					empFn = func() (query.Value, error) { return evalColFree(e) }
				}
				if col.ErrDefExpr != nil {
					e := col.ErrDefExpr
					errFn = func() (query.Value, error) { return evalColFree(e) }
				}
				v, err = rc.EvalRowValue(rowIdx, col.Path, &col.Cfg, empFn, errFn, nil)
			case jtColQuery:
				var empFn, errFn func() (query.Value, error)
				if col.EmpDefExpr != nil {
					e := col.EmpDefExpr
					empFn = func() (query.Value, error) { return evalColFree(e) }
				}
				if col.ErrDefExpr != nil {
					e := col.ErrDefExpr
					errFn = func() (query.Value, error) { return evalColFree(e) }
				}
				v, err = rc.EvalRowQuery(rowIdx, col.Path, &col.Cfg, empFn, errFn, nil)
			}
			if err != nil {
				return nil, err
			}
			row[ci] = v
		}
		if ec.budget != nil {
			if err := ec.budget.addValues(row); err != nil {
				return nil, err
			}
		}
		rows = append(rows, row)
	}

	tbl := newMemTable(cols)
	tbl.databaseName = emptyTbl.databaseName
	tbl.sessionLookup = emptyTbl.sessionLookup
	tbl.rows = rows
	if alias == "" {
		alias = "json_table"
	}
	return tbl.cloneWithAlias(alias, ""), nil
}
