package sql

import (
	"fmt"
	"math"
	"math/big"
	"strconv"
	"strings"
	"time"

	"github.com/snissn/gomap/TreeDB/query"
)

const (
	sqlStateInvalidDatetime = "22007"
	maxUnnestArgsW7         = 100
)

// unnestColumnNamesW7 returns output column names for 1-arg or multi-arg
// unnest(a, b, ...) with optional WITH ORDINALITY.
func unnestColumnNamesW7(tf *TableFunc, alias string, colAliases []string) []string {
	n := len(tf.Args)
	cols := make([]string, 0, n+1)
	if n <= 1 {
		cols = append(cols, tableFuncOutputColName(tf, alias, colAliases))
	} else {
		for i := 0; i < n; i++ {
			if i < len(colAliases) && colAliases[i] != "" {
				cols = append(cols, colAliases[i])
			} else {
				cols = append(cols, "unnest")
			}
		}
	}
	if tf.WithOrdinality {
		ordName := "ordinality"
		if len(colAliases) > len(cols) && colAliases[len(cols)] != "" {
			ordName = colAliases[len(cols)]
		}
		cols = append(cols, ordName)
	}
	return cols
}

// evalUnnestW7 evaluates 1-arg and multi-arg unnest(a, b, ...) by flattening
// each argument's 1D/ND array in PG-standard row-major order and zipping the
// streams with NULL padding to the longest stream.
func evalUnnestW7(args []query.Value, withOrd bool, budget *memBudget) ([][]query.Value, error) {
	if len(args) == 1 {
		switch a := args[0]; {
		case a.IsNullOrMissing():
			return nil, nil
		case a.Kind == query.KindArray:
			return appendUnnestRows(nil, a.Elems, withOrd, budget)
		default:
			return nil, fmt.Errorf("%w: unnest requires an array argument, got %s", ErrSyntax, a.Kind)
		}
	}
	streams := make([][]query.Value, len(args))
	maxLen, rem := 0, gsRemainingBudgetW7(budget)
	var flatBytes int64
	for i, a := range args {
		if a.IsNullOrMissing() {
			continue
		}
		if a.Kind != query.KindArray {
			return nil, fmt.Errorf("%w: unnest requires an array argument, got %s", ErrSyntax, a.Kind)
		}
		var err error
		if streams[i], flatBytes, err = flattenArrayW7(a.Elems, nil, flatBytes, rem); err != nil {
			return nil, err
		}
		if len(streams[i]) > maxLen {
			maxLen = len(streams[i])
		}
	}
	if maxLen == 0 {
		return nil, nil
	}
	width := len(args)
	if withOrd {
		width++
	}
	rows := make([][]query.Value, 0, maxLen)
	for r := 0; r < maxLen; r++ {
		row := make([]query.Value, width)
		for c, stream := range streams {
			if r < len(stream) {
				row[c] = stream[r]
			} else {
				row[c] = query.NullValue()
			}
		}
		if withOrd {
			row[len(args)] = query.Int64Value(int64(r + 1))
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

func flattenArrayW7(elems, dst []query.Value, usedBytes, maxBytes int64) ([]query.Value, int64, error) {
	for _, e := range elems {
		if e.Kind == query.KindArray {
			var err error
			if dst, usedBytes, err = flattenArrayW7(e.Elems, dst, usedBytes, maxBytes); err != nil {
				return nil, usedBytes, err
			}
			continue
		}
		usedBytes += estimateValueBytes(e)
		if maxBytes > 0 && usedBytes > maxBytes {
			return nil, usedBytes, fmt.Errorf("%w: unnest exceeds query memory budget", query.ErrMemoryLimitExceeded)
		}
		dst = append(dst, e)
	}
	return dst, usedBytes, nil
}

func generateSeriesColumnNamesW7(tf *TableFunc, alias string, colAliases []string) []string {
	cols := []string{tableFuncOutputColName(tf, alias, colAliases)}
	if tf.WithOrdinality {
		ordName := "ordinality"
		if len(colAliases) > 1 && colAliases[1] != "" {
			ordName = colAliases[1]
		}
		cols = append(cols, ordName)
	}
	return cols
}

func gsRemainingBudgetW7(budget *memBudget) int64 {
	if budget != nil && budget.limit > 0 {
		return budget.limit - budget.used
	}
	return defaultExtendedMaxMemoryBytes
}

// evalGenerateSeriesW7 evaluates generate_series for integer, numeric/decimal,
// and timestamp/timestamptz (with interval step and optional timezone).
func (ec *extendedExecCtx) evalGenerateSeriesW7(tf *TableFunc, alias string, colAliases []string, outer *outerScope) (*memTable, error) {
	if len(tf.Args) < 2 || len(tf.Args) > 4 {
		return nil, fmt.Errorf("%w: generate_series requires 2 to 4 arguments, got %d", ErrSyntax, len(tf.Args))
	}
	cols := generateSeriesColumnNamesW7(tf, alias, colAliases)
	tableAlias := alias
	if tableAlias == "" {
		tableAlias = "generate_series"
	}
	if len(colAliases) > len(cols) {
		return nil, fmt.Errorf("%w: table %q has %d columns available but %d columns specified", ErrSyntax, tableAlias, len(cols), len(colAliases))
	}
	makeResult := func(rows [][]query.Value) *memTable {
		tbl := newMemTable(cols)
		tbl.databaseName = DatabaseNameFromContext(ec.ctx)
		tbl.sessionLookup = SessionParamLookupFromContext(ec.ctx)
		tbl.rows = rows
		return tbl.cloneWithAlias(tableAlias, "")
	}

	emptyTbl := newMemTable(nil)
	emptyTbl.databaseName = DatabaseNameFromContext(ec.ctx)
	emptyTbl.sessionLookup = SessionParamLookupFromContext(ec.ctx)
	args := make([]query.Value, len(tf.Args))
	hasNull := false
	for i, argExpr := range tf.Args {
		resolvedArg, err := ec.resolveSubqueriesInExpr(argExpr, outer, emptyTbl)
		if err != nil {
			return nil, err
		}
		if exprHasIdent(resolvedArg) {
			return nil, fmt.Errorf("%w: generate_series arguments cannot reference columns (lateral table functions are not supported)", ErrUnsupportedSQL)
		}
		ce, err := compileMemExpr(resolvedArg, emptyTbl, ec.params)
		if err != nil {
			return nil, err
		}
		if args[i], err = ce.eval(nil); err != nil {
			return nil, err
		}
		if args[i].IsNullOrMissing() {
			hasNull = true
		}
	}
	if hasNull {
		return makeResult(nil), nil
	}

	var (
		rows [][]query.Value
		err  error
	)
	if args[0].Kind == query.KindString || args[0].Kind == query.KindBytes {
		rows, err = evalGenerateSeriesTimestampW7(tf, args, ec.budget, SessionParamLookupFromContext(ec.ctx))
	} else {
		hasFloat := false
		for i, v := range args {
			switch v.Kind {
			case query.KindInt64, query.KindUint64:
			case query.KindFloat64:
				hasFloat = true
			default:
				return nil, fmt.Errorf("generate_series: argument %d must be numeric or timestamp, got %s", i+1, v.Kind)
			}
		}
		if len(args) > 3 {
			return nil, fmt.Errorf("%w: generate_series requires 2 or 3 arguments for numeric series, got %d", ErrSyntax, len(args))
		}
		if hasFloat {
			rows, err = evalGenerateSeriesNumericW7(args, tf.WithOrdinality, ec.budget)
		} else {
			rows, err = evalGenerateSeriesInt64W7(args, tf.WithOrdinality, ec.budget)
		}
	}
	if err != nil {
		return nil, err
	}
	return makeResult(rows), nil
}

func evalGenerateSeriesInt64W7(args []query.Value, withOrd bool, budget *memBudget) ([][]query.Value, error) {
	vals := make([]int64, len(args))
	for i, v := range args {
		if v.Kind == query.KindUint64 {
			if v.U64 > math.MaxInt64 {
				return nil, fmt.Errorf("generate_series: argument %d (%d) out of int64 range", i+1, v.U64)
			}
			vals[i] = int64(v.U64)
		} else {
			vals[i] = v.I64
		}
	}
	start, stop, step := vals[0], vals[1], int64(1)
	if len(vals) == 3 {
		step = vals[2]
	}
	if step == 0 {
		return nil, pgTableFuncErr(sqlStateInvalidParameter, "step size cannot equal zero")
	}
	var dist, ustep uint64
	if step > 0 {
		if start > stop {
			return nil, nil
		}
		dist, ustep = uint64(stop)-uint64(start), uint64(step)
	} else {
		if start < stop {
			return nil, nil
		}
		dist, ustep = uint64(start)-uint64(stop), uint64(-(step+1))+1
	}
	steps := dist / ustep
	sample := []query.Value{query.Int64Value(0)}
	if withOrd {
		sample = append(sample, query.Int64Value(1))
	}
	rowBytes, rem := estimateRowBytes(sample), gsRemainingBudgetW7(budget)
	if rem < rowBytes || steps >= uint64(rem/rowBytes) {
		return nil, fmt.Errorf("%w: generate_series row count exceeds query memory budget", query.ErrMemoryLimitExceeded)
	}
	count := int(steps + 1)
	if budget != nil {
		if err := budget.addBytes(int64(count) * rowBytes); err != nil {
			return nil, err
		}
	}
	rows := make([][]query.Value, count)
	for i, cur := 0, start; i < count; i++ {
		if withOrd {
			rows[i] = []query.Value{query.Int64Value(cur), query.Int64Value(int64(i + 1))}
		} else {
			rows[i] = []query.Value{query.Int64Value(cur)}
		}
		if i+1 < count {
			cur += step
		}
	}
	return rows, nil
}

func gsValueToRatW7(v query.Value, role string) (*big.Rat, error) {
	switch v.Kind {
	case query.KindInt64:
		return new(big.Rat).SetInt64(v.I64), nil
	case query.KindUint64:
		return new(big.Rat).SetInt(new(big.Int).SetUint64(v.U64)), nil
	case query.KindFloat64:
		if math.IsNaN(v.F64) {
			return nil, pgTableFuncErr(sqlStateInvalidParameter, "%s cannot be NaN", role)
		}
		if math.IsInf(v.F64, 0) {
			return nil, pgTableFuncErr(sqlStateInvalidParameter, "%s cannot be Infinity", role)
		}
		if r, ok := new(big.Rat).SetString(strconv.FormatFloat(v.F64, 'g', -1, 64)); ok {
			return r, nil
		}
	}
	return nil, pgTableFuncErr(sqlStateInvalidParameter, "invalid numeric value for %s", role)
}

func evalGenerateSeriesNumericW7(args []query.Value, withOrd bool, budget *memBudget) ([][]query.Value, error) {
	start, err := gsValueToRatW7(args[0], "start value")
	if err != nil {
		return nil, err
	}
	stop, err := gsValueToRatW7(args[1], "stop value")
	if err != nil {
		return nil, err
	}
	step := big.NewRat(1, 1)
	if len(args) == 3 {
		if step, err = gsValueToRatW7(args[2], "step size"); err != nil {
			return nil, err
		}
	}
	if step.Sign() == 0 {
		return nil, pgTableFuncErr(sqlStateInvalidParameter, "step size cannot equal zero")
	}
	if (step.Sign() > 0 && start.Cmp(stop) > 0) || (step.Sign() < 0 && start.Cmp(stop) < 0) {
		return nil, nil
	}
	ratio := new(big.Rat).Quo(new(big.Rat).Sub(stop, start), step)
	stepsInt := new(big.Int).Quo(ratio.Num(), ratio.Denom())
	sample := []query.Value{query.Float64Value(0)}
	if withOrd {
		sample = append(sample, query.Int64Value(1))
	}
	rowBytes, rem := estimateRowBytes(sample), gsRemainingBudgetW7(budget)
	if !stepsInt.IsUint64() || rem < rowBytes || stepsInt.Uint64() >= uint64(rem/rowBytes) {
		return nil, fmt.Errorf("%w: generate_series row count exceeds query memory budget", query.ErrMemoryLimitExceeded)
	}
	count := int(stepsInt.Uint64() + 1)
	if budget != nil {
		if err := budget.addBytes(int64(count) * rowBytes); err != nil {
			return nil, err
		}
	}
	rows := make([][]query.Value, count)
	cur := new(big.Rat).Set(start)
	for i := 0; i < count; i++ {
		f, _ := cur.Float64()
		if withOrd {
			rows[i] = []query.Value{query.Float64Value(f), query.Int64Value(int64(i + 1))}
		} else {
			rows[i] = []query.Value{query.Float64Value(f)}
		}
		if i+1 < count {
			cur.Add(cur, step)
		}
	}
	return rows, nil
}

func isTimestamptzExprW7(e Expr) bool {
	c, ok := e.(*CastExpr)
	if !ok {
		return false
	}
	u := strings.ToUpper(strings.TrimSpace(c.TargetType))
	return u == "TIMESTAMPTZ" || strings.HasPrefix(u, "TIMESTAMPTZ(") || strings.Contains(u, "WITH TIME ZONE")
}

func loadPGTimeZoneW7(name string) (*time.Location, error) {
	tz := strings.TrimSpace(name)
	if strings.EqualFold(tz, "UTC") || strings.EqualFold(tz, "GMT") || tz == "Z" || tz == "z" {
		return time.UTC, nil
	}
	if len(tz) > 1 && (tz[0] == '+' || tz[0] == '-') {
		sign := 1
		if tz[0] == '-' {
			sign = -1
		}
		parts := strings.Split(tz[1:], ":")
		if len(parts) >= 1 && len(parts) <= 3 {
			var nums [3]int
			ok := true
			for i, p := range parts {
				n, err := strconv.Atoi(p)
				if err != nil || n < 0 || (i == 0 && n > 15) || (i > 0 && n > 59) {
					ok = false
					break
				}
				nums[i] = n
			}
			if ok {
				return time.FixedZone(tz, sign*(nums[0]*3600+nums[1]*60+nums[2])), nil
			}
		}
	}
	if loc, err := time.LoadLocation(tz); err == nil && tz != "" {
		return loc, nil
	}
	return nil, pgTableFuncErr(sqlStateInvalidParameter, "time zone %q not recognized", name)
}

// inferGenerateSeriesCTASTypeW7 infers the value column SQL type of
// generate_series for CTAS / WITH NO DATA schema inference.
func inferGenerateSeriesCTASTypeW7(tf *TableFunc) string {
	if tf == nil || len(tf.Args) == 0 {
		return "BIGINT"
	}
	if len(tf.Args) == 4 {
		return "TIMESTAMPTZ"
	}
	hasTimestamp, hasTimestamptz, hasNumeric := false, false, false
	for i, arg := range tf.Args {
		if i == 2 && (hasTimestamp || hasTimestamptz) {
			break
		}
		for {
			if u, ok := arg.(*UnaryExpr); ok {
				arg = u.Child
				continue
			}
			break
		}
		switch e := arg.(type) {
		case *CastExpr:
			u := strings.ToUpper(strings.TrimSpace(e.TargetType))
			if isTimestamptzExprW7(e) {
				hasTimestamptz = true
			} else if u == "TIMESTAMP" || strings.HasPrefix(u, "TIMESTAMP(") || strings.Contains(u, "WITHOUT TIME ZONE") || u == "DATE" {
				hasTimestamp = true
			} else if strings.HasPrefix(u, "NUMERIC") || strings.HasPrefix(u, "DECIMAL") ||
				strings.HasPrefix(u, "FLOAT") || u == "REAL" || strings.HasPrefix(u, "DOUBLE") {
				hasNumeric = true
			}
		case *LiteralExpr:
			switch e.Val.Kind {
			case query.KindString, query.KindBytes:
				if _, hasTZ, ok := query.ParsePGTimestampW7(string(e.Val.Bytes)); ok {
					if hasTZ {
						hasTimestamptz = true
					} else {
						hasTimestamp = true
					}
				} else if i < 2 {
					hasTimestamp = true
				}
			case query.KindFloat64:
				hasNumeric = true
			}
		}
	}
	switch {
	case hasTimestamptz:
		return "TIMESTAMPTZ"
	case hasTimestamp:
		return "TIMESTAMP"
	case hasNumeric:
		return "DOUBLE PRECISION"
	default:
		return "BIGINT"
	}
}

func resolvePGWallClockW7(year int, month time.Month, day, hour, min, sec, nsec int, loc *time.Location) time.Time {
	cand := time.Date(year, month, day, hour, min, sec, nsec, loc)
	if cand.Year() == year && cand.Month() == month && cand.Day() == day &&
		cand.Hour() == hour && cand.Minute() == min && cand.Second() == sec {
		return cand
	}
	// Nonexistent wall-clock time in a spring-forward DST gap: Go shifted cand
	// backward into the pre-transition offset, so resolve the target wall clock
	// using that pre-transition UTC offset per PostgreSQL rules.
	_, preOff := cand.Zone()
	return time.Date(year, month, day, hour, min, sec, nsec, time.FixedZone("", preOff)).In(loc)
}

func addPGIntervalW7(t time.Time, iv query.PGIntervalW7) time.Time {
	if iv.Months != 0 {
		total := int64(t.Year())*12 + int64(t.Month()-1) + iv.Months
		y, m := total/12, total%12
		if m < 0 {
			m, y = m+12, y-1
		}
		maxDay := time.Date(int(y), time.Month(m+2), 0, 0, 0, 0, 0, time.UTC).Day()
		day := t.Day()
		if day > maxDay {
			day = maxDay
		}
		t = resolvePGWallClockW7(int(y), time.Month(m+1), day, t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), t.Location())
	}
	if iv.Days != 0 {
		d := time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC).AddDate(0, 0, int(iv.Days))
		t = resolvePGWallClockW7(d.Year(), d.Month(), d.Day(), t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), t.Location())
	}
	if iv.Micros != 0 {
		t = time.Unix(t.Unix()+iv.Micros/1_000_000, int64(t.Nanosecond())+(iv.Micros%1_000_000)*1000).In(t.Location())
	}
	return t
}

func evalGenerateSeriesTimestampW7(tf *TableFunc, args []query.Value, budget *memBudget, sessionLookup func(string) (string, bool)) ([][]query.Value, error) {
	if len(args) < 3 {
		return nil, pgTableFuncErr(sqlStateInvalidParameter, "generate_series for timestamp requires a step interval argument")
	}
	var strs [3]string
	for i := range strs {
		var err error
		if strs[i], err = tableFuncArgText("generate_series", i, args[i]); err != nil {
			return nil, err
		}
	}
	start, startTZ, ok := query.ParsePGTimestampW7(strs[0])
	if !ok {
		return nil, pgTableFuncErr(sqlStateInvalidDatetime, "invalid input syntax for type timestamp: %q", strs[0])
	}
	stop, stopTZ, ok := query.ParsePGTimestampW7(strs[1])
	if !ok {
		return nil, pgTableFuncErr(sqlStateInvalidDatetime, "invalid input syntax for type timestamp: %q", strs[1])
	}
	step, err := query.ParsePGIntervalW7(strs[2])
	if err != nil {
		return nil, err
	}
	withTZ := startTZ || stopTZ || len(args) == 4 || isTimestamptzExprW7(tf.Args[0]) || isTimestamptzExprW7(tf.Args[1])
	if len(args) == 4 {
		tzStr, err := tableFuncArgText("generate_series", 3, args[3])
		if err != nil {
			return nil, err
		}
		loc, err := loadPGTimeZoneW7(tzStr)
		if err != nil {
			return nil, err
		}
		start, stop = start.In(loc), stop.In(loc)
	} else if withTZ && sessionLookup != nil {
		tzStr, ok := sessionLookup("timezone")
		if !ok {
			tzStr, ok = sessionLookup("TimeZone")
		}
		if ok && strings.TrimSpace(tzStr) != "" {
			loc, err := loadPGTimeZoneW7(tzStr)
			if err != nil {
				return nil, err
			}
			start, stop = start.In(loc), stop.In(loc)
		}
	}

	cmp := new(big.Int).Mul(big.NewInt(step.Months), big.NewInt(30*86_400_000_000))
	cmp.Add(cmp, new(big.Int).Mul(big.NewInt(step.Days), big.NewInt(86_400_000_000)))
	cmp.Add(cmp, big.NewInt(step.Micros))
	if cmp.Sign() == 0 {
		return nil, pgTableFuncErr(sqlStateInvalidParameter, "step size cannot equal zero")
	}
	forward := cmp.Sign() > 0
	if (forward && start.After(stop)) || (!forward && start.Before(stop)) {
		return nil, nil
	}
	if step.Months == 0 {
		sample := []query.Value{query.StringValue("2006-01-02 15:04:05+00")}
		if tf.WithOrdinality {
			sample = append(sample, query.Int64Value(1))
		}
		rowBytes, rem := estimateRowBytes(sample), gsRemainingBudgetW7(budget)
		spanUS := new(big.Int).Mul(big.NewInt(stop.Unix()-start.Unix()), big.NewInt(1_000_000))
		spanUS.Add(spanUS, big.NewInt(int64(stop.Nanosecond()-start.Nanosecond())/1000))
		estSteps := new(big.Int).Quo(spanUS.Abs(spanUS), new(big.Int).Abs(cmp))
		if !estSteps.IsUint64() || rem < rowBytes || estSteps.Uint64() >= uint64(rem/rowBytes) {
			return nil, fmt.Errorf("%w: generate_series row count exceeds query memory budget", query.ErrMemoryLimitExceeded)
		}
	}

	var rows [][]query.Value
	for cur := start; ; {
		val := query.StringValue(query.FormatPGTimestampW7(cur, withTZ))
		if rows, err = appendTableFuncRow(rows, val, tf.WithOrdinality, budget); err != nil {
			return nil, err
		}
		next := addPGIntervalW7(cur, step)
		if (forward && !next.After(cur)) || (!forward && !next.Before(cur)) {
			return nil, pgTableFuncErr(sqlStateInvalidParameter, "step size cannot equal zero")
		}
		if (forward && next.After(stop)) || (!forward && next.Before(stop)) {
			break
		}
		cur = next
	}
	return rows, nil
}
