package sql

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"strings"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/query"
)

func isW7JSONTableFunc(name string) bool {
	switch name {
	case "JSON_ARRAY_ELEMENTS", "JSONB_ARRAY_ELEMENTS",
		"JSON_ARRAY_ELEMENTS_TEXT", "JSONB_ARRAY_ELEMENTS_TEXT",
		"JSON_EACH", "JSONB_EACH",
		"JSON_EACH_TEXT", "JSONB_EACH_TEXT":
		return true
	}
	return false
}

func tableFuncW7ColumnNames(tf *TableFunc, _ string, colAliases []string) ([]string, bool) {
	var cols []string
	switch tf.Name {
	case "JSON_ARRAY_ELEMENTS", "JSONB_ARRAY_ELEMENTS",
		"JSON_ARRAY_ELEMENTS_TEXT", "JSONB_ARRAY_ELEMENTS_TEXT":
		cols = []string{"value"}
	case "JSON_EACH", "JSONB_EACH",
		"JSON_EACH_TEXT", "JSONB_EACH_TEXT":
		cols = []string{"key", "value"}
	default:
		return nil, false
	}
	if tf.WithOrdinality {
		cols = append(cols, "ordinality")
	}
	for i, a := range colAliases {
		if i < len(cols) && a != "" {
			cols[i] = a
		}
	}
	return cols, true
}

func (ec *extendedExecCtx) evalPGTableFuncW7(tf *TableFunc, alias string, colAliases []string, args []query.Value) ([]string, [][]query.Value, error) {
	name := strings.ToLower(tf.Name)
	cols := tableFuncColumnNames(tf, alias, colAliases)
	if len(colAliases) > len(cols) {
		return nil, nil, fmt.Errorf("%w: table %q has %d columns available but %d columns specified", ErrSyntax, name, len(cols), len(colAliases))
	}
	if len(args) == 0 || args[0].IsNullOrMissing() {
		return cols, nil, nil
	}
	rawBytes, err := jsonTableFuncInputBytes(name, args[0])
	if err != nil {
		return nil, nil, err
	}
	if !json.Valid(rawBytes) {
		return nil, nil, pgTableFuncErr(sqlStateInvalidTextRepr, "invalid input syntax for type %s", jsonTypeNameForFunc(name))
	}
	asText := strings.HasSuffix(tf.Name, "_TEXT")
	switch tf.Name {
	case "JSON_ARRAY_ELEMENTS", "JSONB_ARRAY_ELEMENTS",
		"JSON_ARRAY_ELEMENTS_TEXT", "JSONB_ARRAY_ELEMENTS_TEXT":
		rows, err := evalJSONArrayElements(name, rawBytes, asText, tf.WithOrdinality, ec.budget)
		return cols, rows, err
	case "JSON_EACH", "JSONB_EACH",
		"JSON_EACH_TEXT", "JSONB_EACH_TEXT":
		rows, err := evalJSONEach(name, rawBytes, asText, strings.HasPrefix(tf.Name, "JSONB_"), tf.WithOrdinality, ec.budget)
		return cols, rows, err
	default:
		return nil, nil, fmt.Errorf("%w: unsupported table function %q", ErrUnsupportedSQL, tf.Name)
	}
}

func jsonTableFuncInputBytes(fn string, arg query.Value) ([]byte, error) {
	switch arg.Kind {
	case query.KindString, query.KindBytes:
		return arg.Bytes, nil
	case query.KindArray, query.KindObject:
		b, err := json.Marshal(queryValueToJSONAny(arg))
		if err != nil {
			return nil, pgTableFuncErr(sqlStateInvalidTextRepr, "invalid input syntax for type %s", jsonTypeNameForFunc(fn))
		}
		return b, nil
	default:
		return nil, fmt.Errorf("%w: %s argument 1 must be json/text, got %s", ErrSyntax, fn, arg.Kind)
	}
}

func jsonRawToQueryValue(raw json.RawMessage, asText bool) (query.Value, error) {
	trimmed := bytes.TrimSpace(raw)
	if asText {
		if bytes.Equal(trimmed, []byte("null")) {
			return query.NullValue(), nil
		}
		if len(trimmed) > 0 && trimmed[0] == '"' {
			var s string
			if err := json.Unmarshal(trimmed, &s); err != nil {
				return query.Value{}, err
			}
			return query.StringValue(s), nil
		}
	}
	var buf bytes.Buffer
	if err := json.Compact(&buf, trimmed); err == nil {
		return query.StringValue(buf.String()), nil
	}
	return query.StringValue(string(trimmed)), nil
}

func evalJSONArrayElements(fn string, rawBytes []byte, asText, withOrd bool, budget *memBudget) ([][]query.Value, error) {
	dec, syntaxErr, err := openJSONContainer(fn, rawBytes, '[', "cannot extract elements from a non-array")
	if err != nil {
		return nil, err
	}
	var rows [][]query.Value
	for dec.More() {
		var elem json.RawMessage
		if err := dec.Decode(&elem); err != nil {
			return nil, syntaxErr()
		}
		val, err := jsonRawToQueryValue(elem, asText)
		if err != nil {
			return nil, syntaxErr()
		}
		if rows, err = appendTableFuncRow(rows, val, withOrd, budget); err != nil {
			return nil, err
		}
	}
	if err := closeJSONContainer(dec, syntaxErr); err != nil {
		return nil, err
	}
	return rows, nil
}

func openJSONContainer(fn string, rawBytes []byte, want json.Delim, wrongKindMsg string) (*json.Decoder, func() error, error) {
	syntaxErr := func() error {
		return pgTableFuncErr(sqlStateInvalidTextRepr, "invalid input syntax for type %s", jsonTypeNameForFunc(fn))
	}
	dec := json.NewDecoder(bytes.NewReader(rawBytes))
	tok, err := dec.Token()
	if err != nil {
		return nil, syntaxErr, syntaxErr()
	}
	if d, ok := tok.(json.Delim); !ok || d != want {
		return nil, syntaxErr, pgTableFuncErr(sqlStateInvalidParameter, "%s", wrongKindMsg)
	}
	return dec, syntaxErr, nil
}

func closeJSONContainer(dec *json.Decoder, syntaxErr func() error) error {
	if _, err := dec.Token(); err != nil {
		return syntaxErr()
	}
	if _, err := dec.Token(); err != io.EOF {
		return syntaxErr()
	}
	return nil
}

func evalJSONEach(fn string, rawBytes []byte, asText, isJSONB, withOrd bool, budget *memBudget) ([][]query.Value, error) {
	dec, syntaxErr, err := openJSONContainer(fn, rawBytes, '{', "cannot deconstruct a non-object")
	if err != nil {
		return nil, err
	}
	type kvEntry struct {
		key string
		raw json.RawMessage
	}
	var entries []kvEntry
	var seen map[string]int
	if isJSONB {
		seen = make(map[string]int)
	}
	for dec.More() {
		kt, err := dec.Token()
		k, ok := kt.(string)
		if err != nil || !ok {
			return nil, syntaxErr()
		}
		var val json.RawMessage
		if err := dec.Decode(&val); err != nil {
			return nil, syntaxErr()
		}
		if isJSONB {
			if idx, exists := seen[k]; exists {
				entries[idx].raw = val
				continue
			}
			seen[k] = len(entries)
		}
		entries = append(entries, kvEntry{key: k, raw: val})
	}
	if err := closeJSONContainer(dec, syntaxErr); err != nil {
		return nil, err
	}
	if isJSONB && len(entries) > 1 {
		sort.Slice(entries, func(i, j int) bool {
			if len(entries[i].key) != len(entries[j].key) {
				return len(entries[i].key) < len(entries[j].key)
			}
			return entries[i].key < entries[j].key
		})
	}
	rows := make([][]query.Value, 0, len(entries))
	for i, e := range entries {
		val, err := jsonRawToQueryValue(e.raw, asText)
		if err != nil {
			return nil, syntaxErr()
		}
		row := []query.Value{query.StringValue(e.key), val}
		if withOrd {
			row = append(row, query.Int64Value(int64(i+1)))
		}
		if budget != nil {
			if err := budget.addValues(row); err != nil {
				return nil, err
			}
		}
		rows = append(rows, row)
	}
	return rows, nil
}

// lateralTableFuncRefsOuter reports whether any argument or JSON_TABLE
// expression inside tf references a source in leftScope.
func lateralTableFuncRefsOuter(tf *TableFunc, left *outerScope, mgr *collections.CollectionManager, ctes map[string]*memTable) bool {
	if tf == nil || left == nil {
		return false
	}
	empty := map[string]bool{}
	refs := func(e Expr) bool { return exprRefsOuter(e, left, empty, empty, mgr, ctes) }
	for _, arg := range tf.Args {
		if refs(arg) {
			return true
		}
	}
	if jt := tf.JSONTable; jt != nil {
		if refs(jt.CtxExpr) || refs(jt.PathExpr) {
			return true
		}
		for _, ve := range jt.VarExprs {
			if refs(ve) {
				return true
			}
		}
		for _, col := range jt.Cols {
			if refs(col.EmpDefExpr) || refs(col.ErrDefExpr) {
				return true
			}
		}
	}
	return false
}

// lateralJoinIsCorrelated reports whether join j's subquery or table function
// references any outer or preceding FROM source visible to j.
func (ec *extendedExecCtx) lateralJoinIsCorrelated(stmt *SelectStmt, j *JoinClause, outer *outerScope, leftCols []string) (bool, *outerScope, error) {
	left := ec.lateralLeftScope(stmt, j, outer, leftCols)
	switch {
	case j.Subquery != nil:
		sub := j.Subquery
		a, c, err := ec.resolveInnerScope(sub, left, ec.ctes)
		if err != nil {
			return false, left, err
		}
		corr := selectRefsOuter(sub, left, a, c, ec.mgr, ec.ctes) ||
			exprRefsOuter(sub.Limit, left, a, c, ec.mgr, ec.ctes) ||
			exprRefsOuter(sub.Offset, left, a, c, ec.mgr, ec.ctes) ||
			lateralTableFuncRefsOuter(sub.From.TableFunc, left, ec.mgr, ec.ctes)
		if !corr && sub.Join != nil {
			corr = lateralTableFuncRefsOuter(sub.Join.TableFunc, left, ec.mgr, ec.ctes)
		}
		for _, ej := range sub.ExtraJoins {
			if !corr && ej != nil {
				corr = lateralTableFuncRefsOuter(ej.TableFunc, left, ec.mgr, ec.ctes)
			}
		}
		return corr, left, nil
	case j.TableFunc != nil:
		return lateralTableFuncRefsOuter(j.TableFunc, left, ec.mgr, ec.ctes), left, nil
	}
	return false, left, nil
}

type lateralOuterBinding struct {
	ec    *extendedExecCtx
	left  *memTable
	row   []query.Value
	scope *outerScope
	err   error
}

func (b *lateralOuterBinding) substituteIdent(id *IdentExpr, innerAliases, innerCols, localAliases map[string]bool) Expr {
	if len(id.Parts) == 0 || b.left == nil {
		return id
	}
	var slot int
	var subPath string
	var ok bool
	if len(id.Parts) == 1 {
		col := id.Parts[0]
		if localAliases[col] || (innerCols != nil && innerCols[col]) {
			return id
		}
		slot, subPath, ok = b.left.resolvePath(col)
	} else {
		root := id.Parts[0]
		if strings.EqualFold(root, "public") && len(id.Parts) >= 3 && !innerAliases["public"] && !b.left.rootAliases["public"] {
			root = id.Parts[1]
		}
		if innerAliases[root] {
			return id
		}
		slot, subPath, ok = b.left.resolvePath(id.Path())
	}
	if !ok {
		return id
	}
	val := query.NullValue()
	if b.row != nil && slot >= 0 && slot < len(b.row) {
		val = b.row[slot]
	}
	if subPath != "" {
		return &JSONPathExpr{Target: &LiteralExpr{Val: val}, Path: strings.Split(subPath, ".")}
	}
	return &LiteralExpr{Val: val}
}

func (b *lateralOuterBinding) rewriteExpr(e Expr, ia, ic, la map[string]bool, ctes map[string]*memTable) Expr {
	if e == nil || b.err != nil {
		return e
	}
	rw := func(x Expr) Expr { return b.rewriteExpr(x, ia, ic, la, ctes) }
	rwSlice := func(xs []Expr) []Expr {
		if len(xs) == 0 {
			return xs
		}
		out := make([]Expr, len(xs))
		for i, x := range xs {
			out[i] = rw(x)
		}
		return out
	}
	switch n := e.(type) {
	case *IdentExpr:
		return b.substituteIdent(n, ia, ic, la)
	case *LiteralExpr, *ParamExpr:
		return e
	case *BinaryExpr:
		cp := *n
		cp.Left, cp.Right = rw(n.Left), rw(n.Right)
		return &cp
	case *UnaryExpr:
		cp := *n
		cp.Child = rw(n.Child)
		return &cp
	case *InExpr:
		cp := *n
		cp.Child, cp.List = rw(n.Child), rwSlice(n.List)
		return &cp
	case *BetweenExpr:
		cp := *n
		cp.Child, cp.Low, cp.High = rw(n.Child), rw(n.Low), rw(n.High)
		return &cp
	case *LikeExpr:
		cp := *n
		cp.Child, cp.Pattern = rw(n.Child), rw(n.Pattern)
		return &cp
	case *JSONPathExpr:
		cp := *n
		cp.Target = rw(n.Target)
		return &cp
	case *FuncExpr:
		cp := *n
		cp.Args = rwSlice(n.Args)
		return &cp
	case *CastExpr:
		cp := *n
		cp.Expr = rw(n.Expr)
		return &cp
	case *ArrayExpr:
		cp := *n
		cp.Elements = rwSlice(n.Elements)
		return &cp
	case *SubscriptExpr:
		cp := *n
		cp.Target, cp.Index = rw(n.Target), rw(n.Index)
		return &cp
	case *CaseExpr:
		cp := *n
		cp.Operand, cp.Else = rw(n.Operand), rw(n.Else)
		cp.Whens = make([]CaseWhen, len(n.Whens))
		for i, w := range n.Whens {
			cp.Whens[i] = CaseWhen{Cond: rw(w.Cond), Result: rw(w.Result)}
		}
		return &cp
	case *SubqueryExpr:
		return &SubqueryExpr{Query: b.rewriteSelect(n.Query, ctes, ia, ic)}
	case *InSubqueryExpr:
		cp := *n
		cp.Child, cp.Query = rw(n.Child), b.rewriteSelect(n.Query, ctes, ia, ic)
		return &cp
	case *ExistsExpr:
		cp := *n
		cp.Query = b.rewriteSelect(n.Query, ctes, ia, ic)
		return &cp
	case *WindowExpr:
		cp := *n
		if n.Func != nil {
			cp.Func = rw(n.Func).(*FuncExpr)
		}
		if n.Over != nil {
			cpOver := *n.Over
			cpOver.PartitionBy = rwSlice(n.Over.PartitionBy)
			cpOver.OrderBy = b.rewriteOrderBy(n.Over.OrderBy, ia, ic, la, ctes, false)
			if n.Over.Frame != nil {
				cpFrame := *n.Over.Frame
				cpFrame.Start.Offset = rw(n.Over.Frame.Start.Offset)
				cpFrame.End.Offset = rw(n.Over.Frame.End.Offset)
				cpOver.Frame = &cpFrame
			}
			cp.Over = &cpOver
		}
		return &cp
	default:
		return e
	}
}

func wrapNonPositionalConst(orig, rw Expr) Expr {
	if rw == orig || rw == nil {
		return rw
	}
	if lit, ok := rw.(*LiteralExpr); ok && (lit.Val.Kind == query.KindInt64 || lit.Val.Kind == query.KindUint64) {
		return &FuncExpr{Name: "COALESCE", Args: []Expr{lit}}
	}
	return rw
}

func mergeShadowMap(a, b map[string]bool) map[string]bool {
	if len(a) == 0 {
		return b
	}
	if len(b) == 0 {
		return a
	}
	out := make(map[string]bool, len(a)+len(b))
	for k, v := range a {
		out[k] = v
	}
	for k, v := range b {
		out[k] = v
	}
	return out
}

func (b *lateralOuterBinding) rewriteOrderBy(items []OrderByItem, ia, ic, la map[string]bool, ctes map[string]*memTable, protectPositional bool) []OrderByItem {
	if len(items) == 0 {
		return items
	}
	out := make([]OrderByItem, len(items))
	for i, it := range items {
		orig := it.Expr
		rw := b.rewriteExpr(orig, ia, ic, la, ctes)
		if protectPositional {
			rw = wrapNonPositionalConst(orig, rw)
		}
		it.Expr = rw
		out[i] = it
	}
	return out
}

func (b *lateralOuterBinding) rewriteTableFunc(tf *TableFunc, ia, ic map[string]bool, ctes map[string]*memTable) *TableFunc {
	if tf == nil || b.err != nil {
		return tf
	}
	cp := *tf
	if len(tf.Args) > 0 {
		cp.Args = make([]Expr, len(tf.Args))
		for i, a := range tf.Args {
			cp.Args[i] = b.rewriteExpr(a, ia, ic, nil, ctes)
		}
	}
	if jt := tf.JSONTable; jt != nil {
		cpJT := *jt
		cpJT.CtxExpr = b.rewriteExpr(jt.CtxExpr, ia, ic, nil, ctes)
		cpJT.PathExpr = b.rewriteExpr(jt.PathExpr, ia, ic, nil, ctes)
		if len(jt.VarExprs) > 0 {
			cpJT.VarExprs = make([]Expr, len(jt.VarExprs))
			for i, ve := range jt.VarExprs {
				cpJT.VarExprs[i] = b.rewriteExpr(ve, ia, ic, nil, ctes)
			}
		}
		cpJT.Cols = make([]JSONTableColSpec, len(jt.Cols))
		for i, col := range jt.Cols {
			col.EmpDefExpr = b.rewriteExpr(col.EmpDefExpr, ia, ic, nil, ctes)
			col.ErrDefExpr = b.rewriteExpr(col.ErrDefExpr, ia, ic, nil, ctes)
			cpJT.Cols[i] = col
		}
		cp.JSONTable = &cpJT
	}
	return &cp
}

func (b *lateralOuterBinding) rewriteSelect(sub *SelectStmt, scopeCTEs map[string]*memTable, shadowAliases, shadowCols map[string]bool) *SelectStmt {
	if sub == nil || b.err != nil {
		return sub
	}
	ia, ic, err := b.ec.resolveInnerScope(sub, b.scope, scopeCTEs)
	if err != nil {
		b.err = err
		return sub
	}
	effAliases := mergeShadowMap(shadowAliases, ia)
	effCols := mergeShadowMap(shadowCols, ic)
	cp := *sub
	effCTEs := scopeCTEs
	if len(sub.With) > 0 {
		effCTEs = make(map[string]*memTable, len(scopeCTEs)+len(sub.With))
		for k, v := range scopeCTEs {
			effCTEs[k] = v
		}
		cp.With = make([]*CTEDef, len(sub.With))
		for i, cte := range sub.With {
			cpCTE := *cte
			if cte.Query != nil {
				cpCTE.Query = b.rewriteSelect(cte.Query, effCTEs, shadowAliases, shadowCols)
			}
			cp.With[i] = &cpCTE
			advanceLocalCTESchema(effCTEs, cte, b.ec.mgr)
		}
	}
	if sub.recursive != nil {
		cpRec := *sub.recursive
		if cpRec.term != nil {
			termCTEs := make(map[string]*memTable, len(effCTEs)+1)
			for k, v := range effCTEs {
				termCTEs[k] = v
			}
			advanceLocalCTESchema(termCTEs, &CTEDef{Name: cpRec.name, Columns: cpRec.columns, Query: sub}, b.ec.mgr)
			cpRec.term = b.rewriteSelect(cpRec.term, termCTEs, shadowAliases, shadowCols)
		}
		cp.recursive = &cpRec
	}
	if sub.From.Subquery != nil {
		cp.From.Subquery = b.rewriteSelect(sub.From.Subquery, effCTEs, shadowAliases, shadowCols)
	}
	if sub.From.TableFunc != nil {
		cp.From.TableFunc = b.rewriteTableFunc(sub.From.TableFunc, shadowAliases, shadowCols, effCTEs)
	}
	rewriteJoin := func(jc *JoinClause) *JoinClause {
		if jc == nil {
			return nil
		}
		cpJ := *jc
		if jc.Subquery != nil {
			if jc.Lateral {
				cpJ.Subquery = b.rewriteSelect(jc.Subquery, effCTEs, effAliases, effCols)
			} else {
				cpJ.Subquery = b.rewriteSelect(jc.Subquery, effCTEs, shadowAliases, shadowCols)
			}
		}
		if jc.TableFunc != nil {
			if jc.Lateral {
				cpJ.TableFunc = b.rewriteTableFunc(jc.TableFunc, effAliases, effCols, effCTEs)
			} else {
				cpJ.TableFunc = b.rewriteTableFunc(jc.TableFunc, shadowAliases, shadowCols, effCTEs)
			}
		}
		if jc.OnExpr != nil {
			cpJ.OnExpr = b.rewriteExpr(jc.OnExpr, effAliases, effCols, nil, effCTEs)
		} else if !jc.IsCross && jc.LeftField != "" && jc.RightField != "" {
			lIdent := &IdentExpr{Parts: strings.Split(jc.LeftField, ".")}
			rIdent := &IdentExpr{Parts: strings.Split(jc.RightField, ".")}
			rwL := b.rewriteExpr(lIdent, effAliases, effCols, nil, effCTEs)
			rwR := b.rewriteExpr(rIdent, effAliases, effCols, nil, effCTEs)
			if rwL != lIdent || rwR != rIdent {
				cpJ.OnExpr = &BinaryExpr{Op: query.OpEq, Left: rwL, Right: rwR}
				cpJ.LeftField = ""
				cpJ.RightField = ""
				cp.HasExtended = true
			}
		}
		return &cpJ
	}
	cp.Join = rewriteJoin(sub.Join)
	if len(sub.ExtraJoins) > 0 {
		cp.ExtraJoins = make([]*JoinClause, len(sub.ExtraJoins))
		for i, ej := range sub.ExtraJoins {
			cp.ExtraJoins[i] = rewriteJoin(ej)
		}
	}
	if len(sub.Values) > 0 {
		cp.Values = make([][]Expr, len(sub.Values))
		for i, row := range sub.Values {
			cpRow := make([]Expr, len(row))
			for j, ex := range row {
				cpRow[j] = b.rewriteExpr(ex, shadowAliases, shadowCols, nil, effCTEs)
			}
			cp.Values[i] = cpRow
		}
	}
	if len(sub.Select) > 0 && len(sub.Values) == 0 {
		cp.Select = make([]SelectItem, len(sub.Select))
		for i, item := range sub.Select {
			if !item.Star && item.Expr != nil {
				rw := b.rewriteExpr(item.Expr, effAliases, effCols, nil, effCTEs)
				if item.Alias == "" && rw != item.Expr {
					if id, ok := item.Expr.(*IdentExpr); ok && len(id.Parts) > 0 {
						item.Alias = id.Parts[len(id.Parts)-1]
					}
				}
				item.Expr = rw
			}
			cp.Select[i] = item
		}
	}
	cp.Where = b.rewriteExpr(sub.Where, effAliases, effCols, nil, effCTEs)
	allAliases, unambigAliases, _ := collectSelectAliases(sub)
	if len(sub.GroupBy) > 0 {
		cp.GroupBy = make([]Expr, len(sub.GroupBy))
		for i, ge := range sub.GroupBy {
			rw := b.rewriteExpr(ge, effAliases, effCols, unambigAliases, effCTEs)
			cp.GroupBy[i] = wrapNonPositionalConst(ge, rw)
		}
	}
	cp.Having = b.rewriteExpr(sub.Having, effAliases, effCols, unambigAliases, effCTEs)
	cp.OrderBy = b.rewriteOrderBy(sub.OrderBy, effAliases, effCols, allAliases, effCTEs, true)
	cp.Limit = b.rewriteExpr(sub.Limit, effAliases, effCols, nil, effCTEs)
	cp.Offset = b.rewriteExpr(sub.Offset, effAliases, effCols, nil, effCTEs)
	return &cp
}

func buildLateralJoinedSchema(left *memTable, leftAlias, leftTable string, right *memTable, rightAlias, rightTable string) *memTable {
	nLeft, nRight := len(left.columns), len(right.columns)
	outCols := append(append(make([]string, 0, nLeft+nRight), left.columns...), right.columns...)
	colIdx := make(map[string]int, len(left.colIndex)+(nLeft+nRight)*3)
	for k, idx := range left.colIndex {
		if strings.Contains(k, ".") {
			colIdx[k] = idx
		}
	}
	for i, c := range left.columns {
		if leftAlias != "" {
			colIdx[leftAlias+"."+c] = i
		}
		if leftTable != "" && leftTable != leftAlias {
			colIdx[leftTable+"."+c] = i
		}
	}
	for i, c := range right.columns {
		if rightAlias != "" {
			colIdx[rightAlias+"."+c] = nLeft + i
		}
		if rightTable != "" && rightTable != rightAlias {
			if _, exists := colIdx[rightTable+"."+c]; !exists {
				colIdx[rightTable+"."+c] = nLeft + i
			}
		}
	}
	for i, c := range left.columns {
		if _, exists := colIdx[c]; !exists {
			colIdx[c] = i
		}
	}
	for i, c := range right.columns {
		if _, exists := colIdx[c]; !exists {
			colIdx[c] = nLeft + i
		}
	}
	var outHidden, outAsPGArrayCols []bool
	if len(left.hidden) > 0 || len(right.hidden) > 0 {
		outHidden = make([]bool, nLeft+nRight)
		copy(outHidden[:nLeft], left.hidden)
		copy(outHidden[nLeft:], right.hidden)
	}
	if len(left.asPGArrayCols) > 0 || len(right.asPGArrayCols) > 0 {
		outAsPGArrayCols = make([]bool, nLeft+nRight)
		copy(outAsPGArrayCols[:nLeft], left.asPGArrayCols)
		copy(outAsPGArrayCols[nLeft:], right.asPGArrayCols)
	}
	outRoots := make(map[string]bool, len(left.rootAliases)+len(right.rootAliases)+4)
	for k, v := range left.rootAliases {
		outRoots[k] = v
	}
	for k, v := range right.rootAliases {
		outRoots[k] = v
	}
	for _, r := range []string{leftAlias, leftTable, rightAlias, rightTable} {
		if r != "" {
			outRoots[r] = true
		}
	}
	return &memTable{
		columns:       outCols,
		hidden:        outHidden,
		asPGArrayCols: outAsPGArrayCols,
		colIndex:      colIdx,
		rootAliases:   outRoots,
	}
}

func (ec *extendedExecCtx) inferEmptyLateralSubquerySchema(
	sub *SelectStmt,
	rightAlias string,
	colAliases []string,
	left *memTable,
	leftScope *outerScope,
	outer *outerScope,
) (*memTable, error) {
	if len(sub.Values) > 0 {
		cols := make([]string, len(sub.Values[0]))
		for i := range cols {
			cols[i] = fmt.Sprintf("column%d", i+1)
		}
		tbl := newMemTable(cols)
		if len(colAliases) > 0 {
			var err error
			if tbl, err = renameMemTableColumns(tbl, rightAlias, colAliases); err != nil {
				return nil, err
			}
		}
		return tbl.cloneWithAlias(rightAlias, ""), nil
	}
	if cols, ok := collectOrderedSelectOutputColumnsSeen(sub, ec.mgr, ec.ctes, nil); ok {
		tbl := newMemTable(cols)
		if len(colAliases) > 0 {
			var err error
			if tbl, err = renameMemTableColumns(tbl, rightAlias, colAliases); err != nil {
				return nil, err
			}
		}
		return tbl.cloneWithAlias(rightAlias, ""), nil
	}
	binding := &lateralOuterBinding{ec: ec, left: left, row: nil, scope: leftScope}
	rewritten := binding.rewriteSelect(sub, ec.ctes, nil, nil)
	if binding.err != nil {
		return nil, binding.err
	}
	cp := *rewritten
	cp.Where = &LiteralExpr{Val: query.BoolValue(false)}
	cp.Having = nil
	cp.Limit = &LiteralExpr{Val: query.Int64Value(0)}
	cp.Offset = nil
	subTbl, err := ec.evalSelect(&cp, outer)
	if err != nil {
		return nil, err
	}
	subTbl = normalizeDerivedMemTable(subTbl, &cp)
	if len(colAliases) > 0 {
		if subTbl, err = renameMemTableColumns(subTbl, rightAlias, colAliases); err != nil {
			return nil, err
		}
	}
	return subTbl.cloneWithAlias(rightAlias, ""), nil
}

// execLateralJoin executes a correlated LATERAL join (CROSS, INNER, or LEFT)
// by evaluating j's subquery or table function once per left row.
func (ec *extendedExecCtx) execLateralJoin(
	left *memTable,
	leftAlias, leftTable string,
	j *JoinClause,
	rightAlias string,
	outer *outerScope,
	leftScope *outerScope,
) (*memTable, int, error) {
	if j.IsRight || j.IsFull {
		return nil, 0, fmt.Errorf("%w: RIGHT/FULL JOIN LATERAL with correlated outer references is not supported", ErrUnsupportedSQL)
	}

	evalRight := func(lRow []query.Value) (*memTable, error) {
		binding := &lateralOuterBinding{ec: ec, left: left, row: lRow, scope: leftScope}
		if j.TableFunc != nil {
			tf := binding.rewriteTableFunc(j.TableFunc, nil, nil, ec.ctes)
			if binding.err != nil {
				return nil, binding.err
			}
			return ec.evalTableFunc(tf, j.Alias, j.ColumnAliases, outer)
		}
		sub := binding.rewriteSelect(j.Subquery, ec.ctes, nil, nil)
		if binding.err != nil {
			return nil, binding.err
		}
		subTbl, err := ec.evalSelect(sub, outer)
		if err != nil {
			return nil, err
		}
		subTbl = normalizeDerivedMemTable(subTbl, sub)
		if len(j.ColumnAliases) > 0 {
			subTbl, err = renameMemTableColumns(subTbl, rightAlias, j.ColumnAliases)
			if err != nil {
				return nil, err
			}
		}
		return subTbl.cloneWithAlias(rightAlias, ""), nil
	}

	if len(left.rows) == 0 {
		var rightSchema *memTable
		if j.TableFunc != nil {
			cols := tableFuncColumnNames(j.TableFunc, j.Alias, j.ColumnAliases)
			if len(j.ColumnAliases) > len(cols) {
				name := j.Alias
				if name == "" {
					name = strings.ToLower(j.TableFunc.Name)
				}
				return nil, 0, fmt.Errorf("%w: table %q has %d columns available but %d columns specified", ErrSyntax, name, len(cols), len(j.ColumnAliases))
			}
			rightSchema = newMemTable(cols).cloneWithAlias(rightAlias, "")
		} else {
			var err error
			rightSchema, err = ec.inferEmptyLateralSubquerySchema(j.Subquery, rightAlias, j.ColumnAliases, left, leftScope, outer)
			if err != nil {
				return nil, 0, err
			}
		}
		return buildLateralJoinedSchema(left, leftAlias, leftTable, rightSchema, rightAlias, j.Table), len(rightSchema.columns), nil
	}

	nLeft := len(left.columns)
	firstRight, err := evalRight(left.rows[0])
	if err != nil {
		return nil, 0, err
	}
	nRight := len(firstRight.columns)
	joined := buildLateralJoinedSchema(left, leftAlias, leftTable, firstRight, rightAlias, j.Table)
	joined.databaseName = DatabaseNameFromContext(ec.ctx)
	joined.sessionLookup = SessionParamLookupFromContext(ec.ctx)

	var cond *compiledMemExpr
	if !j.IsCross {
		onExpr := j.OnExpr
		if onExpr == nil {
			onExpr = &BinaryExpr{
				Op:    query.OpEq,
				Left:  &IdentExpr{Parts: strings.Split(j.LeftField, ".")},
				Right: &IdentExpr{Parts: strings.Split(j.RightField, ".")},
			}
		}
		if cond, err = compileMemExpr(onExpr, joined, ec.params); err != nil {
			return nil, 0, err
		}
	}

	emitLeftUnmatched := j.Kind == query.JoinLeft
	var outRows [][]query.Value
	appendRow := func(row []query.Value) error {
		if ec.budget != nil {
			if err := ec.budget.addValues(row); err != nil {
				return err
			}
		}
		outRows = append(outRows, row)
		return nil
	}
	for i, lRow := range left.rows {
		if err := ec.ctx.Err(); err != nil {
			return nil, 0, err
		}
		rightTbl := firstRight
		if i > 0 {
			if rightTbl, err = evalRight(lRow); err != nil {
				return nil, 0, err
			}
		}
		matched := false
		for _, rRow := range rightTbl.rows {
			combined := make([]query.Value, nLeft+nRight)
			copy(combined, lRow)
			copy(combined[nLeft:], rRow)
			if cond != nil {
				ok, err := cond.evalBool(combined)
				if err != nil {
					return nil, 0, err
				}
				if !ok {
					continue
				}
			}
			matched = true
			if err := appendRow(combined); err != nil {
				return nil, 0, err
			}
		}
		if !matched && emitLeftUnmatched {
			padded := make([]query.Value, nLeft+nRight)
			copy(padded, lRow)
			for k := nLeft; k < nLeft+nRight; k++ {
				padded[k] = query.NullValue()
			}
			if err := appendRow(padded); err != nil {
				return nil, 0, err
			}
		}
	}
	joined.rows = outRows
	return joined, nRight, nil
}
