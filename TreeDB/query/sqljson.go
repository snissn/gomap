package query

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

// SQLJSONBehavior specifies ON EMPTY / ON ERROR behavior for SQL/JSON functions.
type SQLJSONBehavior uint8

const (
	SQLJSONBehNull SQLJSONBehavior = iota
	SQLJSONBehError
	SQLJSONBehDefault
	SQLJSONBehFalse
	SQLJSONBehTrue
	SQLJSONBehUnknown
	SQLJSONBehEmptyArray
	SQLJSONBehEmptyObject
)

// SQLJSONWrapper specifies the array wrapper mode for JSON_QUERY / JSON_TABLE.
type SQLJSONWrapper uint8

const (
	SQLJSONWrapNone SQLJSONWrapper = iota
	SQLJSONWrapConditional
	SQLJSONWrapUnconditional
)

// SQLJSONVarMeta describes one PASSING variable binding.
type SQLJSONVarMeta struct {
	Name   string `json:"n"`
	IsJSON bool   `json:"j,omitempty"`
}

// SQLJSONConfig carries parsed options for JSON_EXISTS, JSON_VALUE, and JSON_QUERY.
type SQLJSONConfig struct {
	RetType    string           `json:"r,omitempty"`
	RetIsJSON  bool             `json:"rj,omitempty"`
	Wrapper    SQLJSONWrapper   `json:"w,omitempty"`
	OmitQuotes bool             `json:"oq,omitempty"`
	OnEmpty    SQLJSONBehavior  `json:"oe,omitempty"`
	OnError    SQLJSONBehavior  `json:"er,omitempty"`
	Vars       []SQLJSONVarMeta `json:"v,omitempty"`
}

func sqlJSONBuildVars(meta []SQLJSONVarMeta, vals []Value, budget *jsonbMemBudget) (jsonbNode, error) {
	vars := jsonbNode{kind: jsonbObject}
	if len(meta) == 0 {
		return vars, nil
	}
	vars.keys = make([]string, len(meta))
	vars.vals = make([]jsonbNode, len(meta))
	for i, m := range meta {
		vars.keys[i] = m.Name
		v := vals[i]
		if v.IsNullOrMissing() {
			vars.vals[i] = jsonbNode{kind: jsonbNull}
			continue
		}
		if !m.IsJSON && (v.Kind == KindString || v.Kind == KindBytes) {
			s := v.AsString()
			if err := budget.charge(int64(len(s))); err != nil {
				return jsonbNode{}, err
			}
			vars.vals[i] = jsonbNode{kind: jsonbString, str: s}
			continue
		}
		node, err := parseJSONBArgNode(v, budget, 0)
		if err != nil {
			return jsonbNode{}, fmt.Errorf("PASSING %q: %w", m.Name, err)
		}
		vars.vals[i] = node
	}
	return vars, nil
}

func sqlJSONCastResult(v Value, normType string, isJSON bool, arena *ByteArena, budget *jsonbMemBudget) (Value, error) {
	if v.IsNullOrMissing() {
		return NullValue(), nil
	}
	if isJSON {
		node, err := parseJSONBArgNode(v, budget, 0)
		if err != nil {
			return Value{}, err
		}
		return serializeJSONBNode(node, arena, budget)
	}
	if normType == "" || normType == "TEXT" {
		if v.Kind == KindString {
			return v, nil
		}
		return EvalCastValue(v, "TEXT", arena)
	}
	return EvalCastValue(v, normType, arena)
}

func sqlJSONApplyBehavior(
	beh SQLJSONBehavior,
	cause error,
	normType string,
	isJSON bool,
	evalDefault func() (Value, error),
	arena *ByteArena,
	budget *jsonbMemBudget,
) (Value, error) {
	switch beh {
	case SQLJSONBehNull, SQLJSONBehUnknown:
		return NullValue(), nil
	case SQLJSONBehFalse:
		return BoolValue(false), nil
	case SQLJSONBehTrue:
		return BoolValue(true), nil
	case SQLJSONBehError:
		if cause != nil {
			return Value{}, cause
		}
		return Value{}, errors.New("no SQL/JSON item")
	case SQLJSONBehEmptyArray:
		return sqlJSONCastResult(StringValue("[]"), normType, isJSON, arena, budget)
	case SQLJSONBehEmptyObject:
		return sqlJSONCastResult(StringValue("{}"), normType, isJSON, arena, budget)
	case SQLJSONBehDefault:
		if evalDefault == nil {
			return NullValue(), nil
		}
		dv, err := evalDefault()
		if err != nil {
			return Value{}, err
		}
		return sqlJSONCastResult(dv, normType, isJSON, arena, budget)
	default:
		return NullValue(), nil
	}
}

func sqlJSONEvalExistsNode(target jsonbNode, prog *jpProgram, vars jsonbNode, onError SQLJSONBehavior, budget *jsonbMemBudget) (Value, error) {
	ctx := &jpEvalCtx{root: target, vars: vars, strict: prog.strict, budget: budget}
	res, err := ctx.evalNode(prog.root, target)
	if err != nil {
		if errors.Is(err, ErrUnsupportedPlan) {
			return Value{}, err
		}
		return sqlJSONApplyBehavior(onError, err, "BOOL", false, nil, nil, budget)
	}
	return BoolValue(len(res) > 0), nil
}

func sqlJSONEvalValueNode(
	target jsonbNode,
	prog *jpProgram,
	vars jsonbNode,
	cfg *SQLJSONConfig,
	evalEmptyDef, evalErrDef func() (Value, error),
	arena *ByteArena,
	budget *jsonbMemBudget,
) (Value, error) {
	ctx := &jpEvalCtx{root: target, vars: vars, strict: prog.strict, budget: budget}
	res, err := ctx.evalNode(prog.root, target)
	if err != nil {
		if errors.Is(err, ErrUnsupportedPlan) {
			return Value{}, err
		}
		return sqlJSONApplyBehavior(cfg.OnError, err, cfg.RetType, cfg.RetIsJSON, evalErrDef, arena, budget)
	}
	if len(res) == 0 {
		if cfg.OnEmpty == SQLJSONBehError {
			return Value{}, errors.New("no SQL/JSON item")
		}
		v, empErr := sqlJSONApplyBehavior(cfg.OnEmpty, errors.New("no SQL/JSON item"), cfg.RetType, cfg.RetIsJSON, evalEmptyDef, arena, budget)
		if empErr != nil {
			if errors.Is(empErr, ErrUnsupportedPlan) {
				return Value{}, empErr
			}
			return sqlJSONApplyBehavior(cfg.OnError, empErr, cfg.RetType, cfg.RetIsJSON, evalErrDef, arena, budget)
		}
		return v, nil
	}
	if len(res) > 1 {
		return sqlJSONApplyBehavior(cfg.OnError, errors.New("JSON path expression in JSON_VALUE should return singleton scalar item"), cfg.RetType, cfg.RetIsJSON, evalErrDef, arena, budget)
	}
	item := res[0]
	if item.kind == jsonbArray || item.kind == jsonbObject {
		return sqlJSONApplyBehavior(cfg.OnError, errors.New("JSON path expression in JSON_VALUE should return singleton scalar item"), cfg.RetType, cfg.RetIsJSON, evalErrDef, arena, budget)
	}
	if item.kind == jsonbNull {
		return NullValue(), nil
	}
	if cfg.RetIsJSON {
		return serializeJSONBNode(item, arena, budget)
	}
	var raw Value
	switch item.kind {
	case jsonbString:
		raw = StringValue(item.str)
	case jsonbBool:
		raw = BoolValue(item.bval)
	case jsonbNumber:
		raw = StringValue(item.str)
	default:
		return NullValue(), nil
	}
	out, castErr := sqlJSONCastResult(raw, cfg.RetType, false, arena, budget)
	if castErr != nil {
		return sqlJSONApplyBehavior(cfg.OnError, castErr, cfg.RetType, cfg.RetIsJSON, evalErrDef, arena, budget)
	}
	return out, nil
}

func sqlJSONEvalQueryNode(
	target jsonbNode,
	prog *jpProgram,
	vars jsonbNode,
	cfg *SQLJSONConfig,
	evalEmptyDef, evalErrDef func() (Value, error),
	arena *ByteArena,
	budget *jsonbMemBudget,
) (Value, error) {
	ctx := &jpEvalCtx{root: target, vars: vars, strict: prog.strict, budget: budget}
	res, err := ctx.evalNode(prog.root, target)
	if err != nil {
		if errors.Is(err, ErrUnsupportedPlan) {
			return Value{}, err
		}
		return sqlJSONApplyBehavior(cfg.OnError, err, cfg.RetType, cfg.RetIsJSON, evalErrDef, arena, budget)
	}
	if len(res) == 0 {
		if cfg.OnEmpty == SQLJSONBehError {
			return Value{}, errors.New("no SQL/JSON item")
		}
		v, empErr := sqlJSONApplyBehavior(cfg.OnEmpty, errors.New("no SQL/JSON item"), cfg.RetType, cfg.RetIsJSON, evalEmptyDef, arena, budget)
		if empErr != nil {
			if errors.Is(empErr, ErrUnsupportedPlan) {
				return Value{}, empErr
			}
			return sqlJSONApplyBehavior(cfg.OnError, empErr, cfg.RetType, cfg.RetIsJSON, evalErrDef, arena, budget)
		}
		return v, nil
	}
	var item jsonbNode
	switch cfg.Wrapper {
	case SQLJSONWrapUnconditional:
		item = jsonbNode{kind: jsonbArray, elems: res}
	case SQLJSONWrapConditional:
		if len(res) == 1 && (res[0].kind == jsonbArray || res[0].kind == jsonbObject) {
			item = res[0]
		} else {
			item = jsonbNode{kind: jsonbArray, elems: res}
		}
	default:
		if len(res) > 1 {
			return sqlJSONApplyBehavior(cfg.OnError, errors.New("JSON path expression in JSON_QUERY should return singleton item without wrapper"), cfg.RetType, cfg.RetIsJSON, evalErrDef, arena, budget)
		}
		item = res[0]
	}
	if cfg.OmitQuotes && item.kind == jsonbString {
		out, castErr := sqlJSONCastResult(StringValue(item.str), cfg.RetType, cfg.RetIsJSON, arena, budget)
		if castErr != nil {
			return sqlJSONApplyBehavior(cfg.OnError, castErr, cfg.RetType, cfg.RetIsJSON, evalErrDef, arena, budget)
		}
		return out, nil
	}
	ser, err := serializeJSONBNode(item, arena, budget)
	if err != nil {
		return Value{}, err
	}
	if cfg.RetIsJSON || cfg.RetType == "" || cfg.RetType == "TEXT" {
		return ser, nil
	}
	out, castErr := EvalCastValue(ser, cfg.RetType, arena)
	if castErr != nil {
		return sqlJSONApplyBehavior(cfg.OnError, castErr, cfg.RetType, cfg.RetIsJSON, evalErrDef, arena, budget)
	}
	return out, nil
}

func (ce *CompiledExpr) evalSQLJSONFunc(tuple []Value, meta RowMeta, arena *ByteArena, semantics NullSemantics, fid funcID) (Value, error) {
	minArgs := 3
	varStart := 3
	if fid != fnSQLJSONExists {
		minArgs = 5
		varStart = 5
	}
	if len(ce.args) < minArgs {
		return Value{}, fmt.Errorf("invalid SQL/JSON call arguments")
	}
	ctxVal, err := ce.args[0].Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	pathVal, err := ce.args[1].Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	cfgVal, err := ce.args[2].Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	var cfg SQLJSONConfig
	if err := json.Unmarshal([]byte(cfgVal.AsString()), &cfg); err != nil {
		return Value{}, fmt.Errorf("invalid SQL/JSON config: %w", err)
	}
	if ctxVal.IsNullOrMissing() || pathVal.IsNullOrMissing() {
		return NullValue(), nil
	}
	budget := newJSONBMemBudget(arena)
	target, err := parseJSONBArgNode(ctxVal, budget, 0)
	if err != nil {
		return Value{}, err
	}
	pathStr, ok, err := scalarValueAsString(pathVal, arena)
	if err != nil || !ok {
		return Value{}, fmt.Errorf("invalid SQL/JSON path expression")
	}
	prog, err := parseJSONPath(pathStr)
	if err != nil {
		return Value{}, err
	}
	if len(ce.args)-varStart != len(cfg.Vars) {
		return Value{}, fmt.Errorf("SQL/JSON PASSING argument count mismatch")
	}
	varVals := make([]Value, len(cfg.Vars))
	for i := range cfg.Vars {
		v, err := ce.args[varStart+i].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		varVals[i] = v
	}
	vars, err := sqlJSONBuildVars(cfg.Vars, varVals, budget)
	if err != nil {
		return Value{}, err
	}
	if fid == fnSQLJSONExists {
		return sqlJSONEvalExistsNode(target, prog, vars, cfg.OnError, budget)
	}
	evalEmpDef := func() (Value, error) {
		return ce.args[3].Eval(tuple, meta, arena, semantics)
	}
	evalErrDef := func() (Value, error) {
		return ce.args[4].Eval(tuple, meta, arena, semantics)
	}
	if fid == fnSQLJSONValue {
		return sqlJSONEvalValueNode(target, prog, vars, &cfg, evalEmpDef, evalErrDef, arena, budget)
	}
	return sqlJSONEvalQueryNode(target, prog, vars, &cfg, evalEmpDef, evalErrDef, arena, budget)
}

// SQLJSONTableRowContext holds a parsed JSON_TABLE row item and shared PASSING vars.
type SQLJSONTableRowContext struct {
	rows   []jsonbNode
	vars   jsonbNode
	budget *jsonbMemBudget
}

// Len returns the number of rows extracted by the JSON_TABLE row path.
func (rc *SQLJSONTableRowContext) Len() int {
	if rc == nil {
		return 0
	}
	return len(rc.rows)
}

// EvalSQLJSONTableRoot evaluates the JSON_TABLE context item and row path expression.
func EvalSQLJSONTableRoot(ctxVal, pathVal Value, varMeta []SQLJSONVarMeta, varVals []Value, errorOnError bool, arena *ByteArena) (*SQLJSONTableRowContext, error) {
	if ctxVal.IsNullOrMissing() || pathVal.IsNullOrMissing() {
		return &SQLJSONTableRowContext{}, nil
	}
	budget := newJSONBMemBudget(arena)
	target, err := parseJSONBArgNode(ctxVal, budget, 0)
	if err != nil {
		return nil, err
	}
	pathStr, ok, err := scalarValueAsString(pathVal, arena)
	if err != nil || !ok {
		return nil, fmt.Errorf("invalid JSON_TABLE path expression")
	}
	prog, err := parseJSONPath(pathStr)
	if err != nil {
		return nil, err
	}
	vars, err := sqlJSONBuildVars(varMeta, varVals, budget)
	if err != nil {
		return nil, err
	}
	ctx := &jpEvalCtx{root: target, vars: vars, strict: prog.strict, budget: budget}
	rows, err := ctx.evalNode(prog.root, target)
	if err != nil {
		if errors.Is(err, ErrUnsupportedPlan) || errorOnError {
			return nil, err
		}
		return &SQLJSONTableRowContext{vars: vars, budget: budget}, nil
	}
	return &SQLJSONTableRowContext{rows: rows, vars: vars, budget: budget}, nil
}

// EvalRowExists evaluates an EXISTS column for row index idx in JSON_TABLE.
func (rc *SQLJSONTableRowContext) EvalRowExists(idx int, pathStr string, cfg *SQLJSONConfig, arena *ByteArena) (Value, error) {
	prog, err := parseJSONPath(pathStr)
	if err != nil {
		return Value{}, err
	}
	v, err := sqlJSONEvalExistsNode(rc.rows[idx], prog, rc.vars, cfg.OnError, rc.budget)
	if err != nil {
		return Value{}, err
	}
	if cfg.RetType != "" && cfg.RetType != "BOOL" && !v.IsNullOrMissing() {
		return sqlJSONCastResult(v, cfg.RetType, cfg.RetIsJSON, arena, rc.budget)
	}
	return v, nil
}

// EvalRowValue evaluates a value column for row index idx in JSON_TABLE.
func (rc *SQLJSONTableRowContext) EvalRowValue(idx int, pathStr string, cfg *SQLJSONConfig, evalEmpDef, evalErrDef func() (Value, error), arena *ByteArena) (Value, error) {
	prog, err := parseJSONPath(pathStr)
	if err != nil {
		return Value{}, err
	}
	return sqlJSONEvalValueNode(rc.rows[idx], prog, rc.vars, cfg, evalEmpDef, evalErrDef, arena, rc.budget)
}

// EvalRowQuery evaluates a FORMAT JSON / JSONB / wrapper column for row index idx in JSON_TABLE.
func (rc *SQLJSONTableRowContext) EvalRowQuery(idx int, pathStr string, cfg *SQLJSONConfig, evalEmpDef, evalErrDef func() (Value, error), arena *ByteArena) (Value, error) {
	prog, err := parseJSONPath(pathStr)
	if err != nil {
		return Value{}, err
	}
	return sqlJSONEvalQueryNode(rc.rows[idx], prog, rc.vars, cfg, evalEmpDef, evalErrDef, arena, rc.budget)
}

// SQLJSONDefaultColPath builds the default JSON_TABLE column path $."<colName>".
func SQLJSONDefaultColPath(colName string) string {
	b, err := json.Marshal(colName)
	if err != nil {
		return "$." + strings.ReplaceAll(colName, `"`, "")
	}
	return "$." + string(b)
}
