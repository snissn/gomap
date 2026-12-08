package query

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

func (ce *CompiledExpr) evalPGWave7Func(tuple []Value, meta RowMeta, arena *ByteArena, semantics NullSemantics) (Value, error) {
	switch ce.fn {
	case fnMakeDate:
		return ce.evalMakeDate(tuple, meta, arena, semantics)
	case fnMakeTime:
		return ce.evalMakeTime(tuple, meta, arena, semantics)
	case fnMakeTimestamp:
		return ce.evalMakeTimestamp(tuple, meta, arena, semantics, false)
	case fnMakeTimestamptz:
		return ce.evalMakeTimestamp(tuple, meta, arena, semantics, true)
	case fnMakeInterval:
		return ce.evalMakeInterval(tuple, meta, arena, semantics)
	case fnRegexpCount:
		return ce.evalRegexpCount(tuple, meta, arena, semantics)
	case fnGenRandomUUID:
		return ce.evalGenRandomUUID(arena)
	case fnFormatType:
		return ce.evalFormatTypeW7(tuple, meta, arena, semantics)
	default:
		return NullValue(), nil
	}
}

func pgIsLeapYearW7(pgYear int) bool {
	// Proleptic Gregorian calendar: PG year -1 corresponds to astronomical year 0 (leap).
	ay := pgYear
	if pgYear < 0 {
		ay = pgYear + 1
	}
	return (ay%4 == 0 && ay%100 != 0) || ay%400 == 0
}

func pgDaysInMonthW7(pgYear, month int) int {
	switch month {
	case 1, 3, 5, 7, 8, 10, 12:
		return 31
	case 4, 6, 9, 11:
		return 30
	case 2:
		if pgIsLeapYearW7(pgYear) {
			return 29
		}
		return 28
	default:
		return 0
	}
}

func pgValidateDateW7(year, month, day int64, maxYear int64) error {
	if year == 0 {
		return fmt.Errorf("date field value out of range: year 0 does not exist")
	}
	if year < -4713 || year > maxYear {
		return fmt.Errorf("date out of range: year %d", year)
	}
	if month < 1 || month > 12 {
		return fmt.Errorf("date field value out of range: month %d", month)
	}
	maxDay := int64(pgDaysInMonthW7(int(year), int(month)))
	if day < 1 || day > maxDay {
		return fmt.Errorf("date field value out of range: day %d", day)
	}
	return nil
}

func pgFormatDatePartW7(year, month, day int) string {
	if year < 0 {
		return fmt.Sprintf("%04d-%02d-%02d", -year, month, day)
	}
	return fmt.Sprintf("%04d-%02d-%02d", year, month, day)
}

func pgFormatTimePartW7(hour, min, sec, usec int) string {
	if usec == 0 {
		return fmt.Sprintf("%02d:%02d:%02d", hour, min, sec)
	}
	frac := strings.TrimRight(fmt.Sprintf("%06d", usec), "0")
	return fmt.Sprintf("%02d:%02d:%02d.%s", hour, min, sec, frac)
}

func pgParseTimeFieldsW7(hour, min int64, sec float64) (int, int, int, int, error) {
	if math.IsNaN(sec) || math.IsInf(sec, 0) {
		return 0, 0, 0, 0, fmt.Errorf("time field value out of range")
	}
	if hour < 0 || hour > 24 || min < 0 || min > 59 || sec < 0 || sec >= 60 {
		return 0, 0, 0, 0, fmt.Errorf("time field value out of range: %d:%d:%g", hour, min, sec)
	}
	if hour == 24 && (min != 0 || sec != 0) {
		return 0, 0, 0, 0, fmt.Errorf("time field value out of range: %d:%d:%g", hour, min, sec)
	}
	totalUS := int64(math.Round(sec * 1e6))
	if totalUS < 0 || totalUS >= 60_000_000 {
		return 0, 0, 0, 0, fmt.Errorf("time field value out of range: second %g", sec)
	}
	return int(hour), int(min), int(totalUS / 1_000_000), int(totalUS % 1_000_000), nil
}

func (ce *CompiledExpr) evalMakeDate(tuple []Value, meta RowMeta, arena *ByteArena, semantics NullSemantics) (Value, error) {
	if len(ce.args) != 3 {
		return Value{}, fmt.Errorf("make_date requires 3 arguments")
	}
	var vals [3]int64
	for i := 0; i < 3; i++ {
		v, err := ce.args[i].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		if v.IsNullOrMissing() {
			return NullValue(), nil
		}
		n, ok := scalarValueAsInt64(v)
		if !ok {
			return Value{}, fmt.Errorf("make_date: argument %d must be an integer", i+1)
		}
		vals[i] = n
	}
	if err := pgValidateDateW7(vals[0], vals[1], vals[2], 5874897); err != nil {
		return Value{}, err
	}
	s := pgFormatDatePartW7(int(vals[0]), int(vals[1]), int(vals[2]))
	if vals[0] < 0 {
		s += " BC"
	}
	return scalarStringResult(s, arena)
}

func (ce *CompiledExpr) evalMakeTime(tuple []Value, meta RowMeta, arena *ByteArena, semantics NullSemantics) (Value, error) {
	if len(ce.args) != 3 {
		return Value{}, fmt.Errorf("make_time requires 3 arguments")
	}
	hv, err := ce.args[0].Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	mv, err := ce.args[1].Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	sv, err := ce.args[2].Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	if hv.IsNullOrMissing() || mv.IsNullOrMissing() || sv.IsNullOrMissing() {
		return NullValue(), nil
	}
	h, ok := scalarValueAsInt64(hv)
	if !ok {
		return Value{}, fmt.Errorf("make_time: hour must be an integer")
	}
	m, ok := scalarValueAsInt64(mv)
	if !ok {
		return Value{}, fmt.Errorf("make_time: min must be an integer")
	}
	sec, ok := sv.AsFloat64()
	if !ok {
		return Value{}, fmt.Errorf("make_time: sec must be numeric")
	}
	hi, mi, si, us, err := pgParseTimeFieldsW7(h, m, sec)
	if err != nil {
		return Value{}, err
	}
	return scalarStringResult(pgFormatTimePartW7(hi, mi, si, us), arena)
}

func (ce *CompiledExpr) evalMakeTimestamp(tuple []Value, meta RowMeta, arena *ByteArena, semantics NullSemantics, withTZ bool) (Value, error) {
	fnName := "make_timestamp"
	if withTZ {
		fnName = "make_timestamptz"
		if len(ce.args) != 6 && len(ce.args) != 7 {
			return Value{}, fmt.Errorf("make_timestamptz requires 6 or 7 arguments")
		}
	} else if len(ce.args) != 6 {
		return Value{}, fmt.Errorf("make_timestamp requires 6 arguments")
	}

	var iv [5]int64
	for i := 0; i < 5; i++ {
		v, err := ce.args[i].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		if v.IsNullOrMissing() {
			return NullValue(), nil
		}
		n, ok := scalarValueAsInt64(v)
		if !ok {
			return Value{}, fmt.Errorf("%s: argument %d must be an integer", fnName, i+1)
		}
		iv[i] = n
	}
	sv, err := ce.args[5].Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	if sv.IsNullOrMissing() {
		return NullValue(), nil
	}
	sec, ok := sv.AsFloat64()
	if !ok {
		return Value{}, fmt.Errorf("%s: sec must be numeric", fnName)
	}

	var tzLoc *time.Location
	if withTZ && len(ce.args) == 7 {
		tzv, err := ce.args[6].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		if tzv.IsNullOrMissing() {
			return NullValue(), nil
		}
		tzStr, ok, err := scalarValueAsString(tzv, arena)
		if err != nil || !ok {
			return NullValue(), err
		}
		tzLoc, err = parsePGTimezoneW7(tzStr)
		if err != nil {
			return Value{}, err
		}
	}

	if err := pgValidateDateW7(iv[0], iv[1], iv[2], 294276); err != nil {
		return Value{}, err
	}
	hi, mi, si, us, err := pgParseTimeFieldsW7(iv[3], iv[4], sec)
	if err != nil {
		return Value{}, err
	}

	y, mo, d := int(iv[0]), int(iv[1]), int(iv[2])
	if hi == 24 {
		// PG rolls 24:00:00 over to next day 00:00:00.
		hi = 0
		d++
		if d > pgDaysInMonthW7(y, mo) {
			d = 1
			mo++
			if mo > 12 {
				mo = 1
				y++
				if y == 0 {
					y = 1
				}
			}
		}
		if y > 294276 {
			return Value{}, fmt.Errorf("timestamp out of range")
		}
	}

	if withTZ && tzLoc != nil {
		ay := y
		if y < 0 {
			ay = y + 1
		}
		t := time.Date(ay, time.Month(mo), d, hi, mi, si, us*1000, tzLoc).UTC()
		ty := t.Year()
		if ty <= 0 {
			pgY := ty - 1
			s := pgFormatDatePartW7(pgY, int(t.Month()), t.Day()) + " " + pgFormatTimePartW7(t.Hour(), t.Minute(), t.Second(), t.Nanosecond()/1000) + " BC"
			return scalarStringResult(s, arena)
		}
		return formatPGTimestampValue(t, arena)
	}

	s := pgFormatDatePartW7(y, mo, d) + " " + pgFormatTimePartW7(hi, mi, si, us)
	if y < 0 {
		s += " BC"
	}
	return scalarStringResult(s, arena)
}

var pgTZAbbrevOffsetsW7 = map[string]int{
	"UTC": 0, "GMT": 0, "Z": 0, "UCT": 0,
	"EST": -5 * 3600, "EDT": -4 * 3600,
	"CST": -6 * 3600, "CDT": -5 * 3600,
	"MST": -7 * 3600, "MDT": -6 * 3600,
	"PST": -8 * 3600, "PDT": -7 * 3600,
	"AKST": -9 * 3600, "AKDT": -8 * 3600,
	"HST": -10 * 3600, "AST": -4 * 3600, "ADT": -3 * 3600,
	"CET": 1 * 3600, "CEST": 2 * 3600,
	"EET": 2 * 3600, "EEST": 3 * 3600,
	"BST": 1 * 3600, "WET": 0, "WEST": 1 * 3600,
	"IST": 5*3600 + 30*60, "JST": 9 * 3600, "KST": 9 * 3600,
	"AEST": 10 * 3600, "AEDT": 11 * 3600,
	"NZST": 12 * 3600, "NZDT": 13 * 3600,
}

func parsePGTimezoneW7(raw string) (*time.Location, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return nil, fmt.Errorf("time zone %q not recognized", raw)
	}
	upper := strings.ToUpper(s)
	if off, ok := pgTZAbbrevOffsetsW7[upper]; ok {
		return time.FixedZone(upper, off), nil
	}
	// Fixed numeric offset: +HH, -HH, +HH:MM, -HH:MM, +HHMM, -HHMM, or UTC±HH[:MM], GMT±HH[:MM].
	offStr := upper
	if strings.HasPrefix(offStr, "UTC") || strings.HasPrefix(offStr, "GMT") {
		offStr = offStr[3:]
	}
	if len(offStr) >= 2 && (offStr[0] == '+' || offStr[0] == '-') {
		sign := 1
		if offStr[0] == '-' {
			sign = -1
		}
		rest := offStr[1:]
		var hh, mm int
		var err error
		if idx := strings.IndexByte(rest, ':'); idx >= 0 {
			hh, err = strconv.Atoi(rest[:idx])
			if err == nil {
				mm, err = strconv.Atoi(rest[idx+1:])
			}
		} else if len(rest) == 4 {
			hh, err = strconv.Atoi(rest[:2])
			if err == nil {
				mm, err = strconv.Atoi(rest[2:])
			}
		} else {
			hh, err = strconv.Atoi(rest)
		}
		if err == nil && hh >= 0 && hh <= 15 && mm >= 0 && mm <= 59 {
			return time.FixedZone(s, sign*(hh*3600+mm*60)), nil
		}
	}
	if loc, err := time.LoadLocation(s); err == nil {
		return loc, nil
	}
	return nil, fmt.Errorf("time zone %q not recognized", raw)
}

func (ce *CompiledExpr) evalMakeInterval(tuple []Value, meta RowMeta, arena *ByteArena, semantics NullSemantics) (Value, error) {
	if len(ce.args) > 7 {
		return Value{}, fmt.Errorf("make_interval accepts at most 7 arguments")
	}
	var years, months, weeks, days, hours, mins int64
	var secs float64
	intPtrs := []*int64{&years, &months, &weeks, &days, &hours, &mins}
	for i, arg := range ce.args {
		v, err := arg.Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		if v.IsNullOrMissing() {
			return NullValue(), nil
		}
		if i < 6 {
			n, ok := scalarValueAsInt64(v)
			if !ok {
				return Value{}, fmt.Errorf("make_interval: argument %d must be an integer", i+1)
			}
			*intPtrs[i] = n
		} else {
			f, ok := v.AsFloat64()
			if !ok {
				return Value{}, fmt.Errorf("make_interval: secs must be numeric")
			}
			if math.IsNaN(f) || math.IsInf(f, 0) {
				return Value{}, fmt.Errorf("make_interval: interval out of range")
			}
			secs = f
		}
	}

	totalMonths, ok := checkedMulInt64W7(years, 12)
	if ok {
		totalMonths, ok = checkedAddInt64W7(totalMonths, months)
	}
	if !ok {
		return Value{}, fmt.Errorf("make_interval: interval out of range")
	}
	outYears := totalMonths / 12
	outMons := totalMonths % 12
	totalDays, ok := checkedMulInt64W7(weeks, 7)
	if ok {
		totalDays, ok = checkedAddInt64W7(totalDays, days)
	}
	if !ok {
		return Value{}, fmt.Errorf("make_interval: interval out of range")
	}
	usF := math.Round(secs * 1e6)
	if math.IsNaN(usF) || math.IsInf(usF, 0) || usF <= float64(math.MinInt64) || usF >= 9223372036854775808.0 {
		return Value{}, fmt.Errorf("make_interval: interval out of range")
	}
	secUS := int64(usF)
	hourUS, ok := checkedMulInt64W7(hours, 3_600_000_000)
	if !ok {
		return Value{}, fmt.Errorf("make_interval: interval out of range")
	}
	minUS, ok := checkedMulInt64W7(mins, 60_000_000)
	if !ok {
		return Value{}, fmt.Errorf("make_interval: interval out of range")
	}
	totalUS, ok := checkedAddInt64W7(hourUS, minUS)
	if ok {
		totalUS, ok = checkedAddInt64W7(totalUS, secUS)
	}
	if !ok || totalUS == math.MinInt64 {
		return Value{}, fmt.Errorf("make_interval: interval out of range")
	}

	var parts []string
	if outYears != 0 {
		if outYears == 1 || outYears == -1 {
			parts = append(parts, fmt.Sprintf("%d year", outYears))
		} else {
			parts = append(parts, fmt.Sprintf("%d years", outYears))
		}
	}
	if outMons != 0 {
		if outMons == 1 || outMons == -1 {
			parts = append(parts, fmt.Sprintf("%d mon", outMons))
		} else {
			parts = append(parts, fmt.Sprintf("%d mons", outMons))
		}
	}
	if totalDays != 0 {
		if totalDays == 1 || totalDays == -1 {
			parts = append(parts, fmt.Sprintf("%d day", totalDays))
		} else {
			parts = append(parts, fmt.Sprintf("%d days", totalDays))
		}
	}
	if totalUS != 0 || len(parts) == 0 {
		neg := totalUS < 0
		u := totalUS
		if neg {
			u = -u
		}
		h := u / 3_600_000_000
		rem := u % 3_600_000_000
		m := rem / 60_000_000
		rem %= 60_000_000
		s := rem / 1_000_000
		us := rem % 1_000_000
		sign := ""
		if neg {
			sign = "-"
		}
		if us == 0 {
			parts = append(parts, fmt.Sprintf("%s%02d:%02d:%02d", sign, h, m, s))
		} else {
			frac := strings.TrimRight(fmt.Sprintf("%06d", us), "0")
			parts = append(parts, fmt.Sprintf("%s%02d:%02d:%02d.%s", sign, h, m, s, frac))
		}
	}
	return scalarStringResult(strings.Join(parts, " "), arena)
}

func checkedAddInt64W7(a, b int64) (int64, bool) {
	if (b > 0 && a > math.MaxInt64-b) || (b < 0 && a < math.MinInt64-b) {
		return 0, false
	}
	return a + b, true
}

func checkedMulInt64W7(a, b int64) (int64, bool) {
	if a == 0 || b == 0 {
		return 0, true
	}
	if a == -1 && b == math.MinInt64 || b == -1 && a == math.MinInt64 {
		return 0, false
	}
	res := a * b
	if res/b != a {
		return 0, false
	}
	return res, true
}

func (ce *CompiledExpr) evalRegexpCount(tuple []Value, meta RowMeta, arena *ByteArena, semantics NullSemantics) (Value, error) {
	if len(ce.args) < 2 || len(ce.args) > 4 {
		return Value{}, fmt.Errorf("regexp_count requires 2 to 4 arguments")
	}
	sv, err := ce.args[0].Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	pv, err := ce.args[1].Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	start := int64(1)
	flags := ""
	if len(ce.args) >= 3 {
		v, err := ce.args[2].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		if v.IsNullOrMissing() {
			return NullValue(), nil
		}
		var ok bool
		start, ok = scalarValueAsInt64(v)
		if !ok {
			return Value{}, fmt.Errorf("regexp_count: start must be an integer")
		}
	}
	if len(ce.args) >= 4 {
		v, err := ce.args[3].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		if v.IsNullOrMissing() {
			return NullValue(), nil
		}
		var ok bool
		flags, ok, err = scalarValueAsString(v, arena)
		if err != nil || !ok {
			return NullValue(), err
		}
	}
	if sv.IsNullOrMissing() || pv.IsNullOrMissing() {
		return NullValue(), nil
	}
	if start < 1 {
		return Value{}, fmt.Errorf("invalid value for parameter \"start\": %d", start)
	}
	s, ok, err := scalarValueAsString(sv, arena)
	if err != nil || !ok {
		return NullValue(), err
	}
	if len(s) > maxScalarStringBytes {
		return Value{}, fmt.Errorf("regexp_count input length %d exceeds maximum %d bytes", len(s), maxScalarStringBytes)
	}
	pat, ok, err := scalarValueAsString(pv, arena)
	if err != nil || !ok {
		return NullValue(), err
	}

	fullPat, _, err := translatePGRegexpFlags(pat, flags, false)
	if err != nil {
		return Value{}, err
	}
	re, _, plan, err := compileCachedLongestRegexp(fullPat)
	if err != nil {
		return Value{}, fmt.Errorf("invalid regular expression: %w", err)
	}

	startByte := 0
	var runeIdx int64 = 1
	for runeIdx < start {
		if startByte >= len(s) {
			return Int64Value(0), nil
		}
		_, sz := utf8.DecodeRuneInString(s[startByte:])
		if sz <= 0 {
			sz = 1
		}
		startByte += sz
		runeIdx++
	}

	maxMatches, err := pgRegexpMatchLimit(re.NumSubexp(), plan, arena)
	if err != nil {
		return Value{}, fmt.Errorf("regexp_count: %w", err)
	}
	allLocs, err := pgFindAllRegexpMatches(s, fullPat, re, plan, startByte, maxMatches+1)
	if err != nil {
		return Value{}, err
	}
	if len(allLocs) > maxMatches {
		return Value{}, fmt.Errorf("%w: regexp_count match count exceeds limit (%d)", ErrMemoryLimitExceeded, maxMatches)
	}
	return Int64Value(int64(len(allLocs))), nil
}

func (ce *CompiledExpr) evalGenRandomUUID(arena *ByteArena) (Value, error) {
	if len(ce.args) != 0 {
		return Value{}, fmt.Errorf("gen_random_uuid() takes no arguments")
	}
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return Value{}, fmt.Errorf("gen_random_uuid: %w", err)
	}
	b[6] = (b[6] & 0x0f) | 0x40 // version 4
	b[8] = (b[8] & 0x3f) | 0x80 // RFC 4122 variant
	var dst [36]byte
	hex.Encode(dst[0:8], b[0:4])
	dst[8] = '-'
	hex.Encode(dst[9:13], b[4:6])
	dst[13] = '-'
	hex.Encode(dst[14:18], b[6:8])
	dst[18] = '-'
	hex.Encode(dst[19:23], b[8:10])
	dst[23] = '-'
	hex.Encode(dst[24:36], b[10:16])
	return scalarStringResult(string(dst[:]), arena)
}

func (ce *CompiledExpr) evalFormatTypeW7(tuple []Value, meta RowMeta, arena *ByteArena, semantics NullSemantics) (Value, error) {
	if len(ce.args) != 2 {
		return Value{}, fmt.Errorf("format_type requires 2 arguments")
	}
	ov, err := ce.args[0].Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	mv, err := ce.args[1].Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	if ov.IsNullOrMissing() {
		return NullValue(), nil
	}
	oid, ok := scalarValueAsInt64(ov)
	if !ok {
		return Value{}, fmt.Errorf("format_type: type_oid must be an integer")
	}
	typemod := int64(-1)
	if !mv.IsNullOrMissing() {
		typemod, ok = scalarValueAsInt64(mv)
		if !ok {
			return Value{}, fmt.Errorf("format_type: typemod must be an integer")
		}
	}
	return scalarStringResult(FormatPGType(oid, typemod), arena)
}

// FormatPGType formats a PostgreSQL builtin type OID and typemod following
// PostgreSQL's format_type(type_oid, typemod) conventions.
func FormatPGType(typeOID, typemod int64) string {
	var base string
	var isArray bool
	switch typeOID {
	case 0:
		return "-"
	case 16:
		base = "boolean"
	case 17:
		base = "bytea"
	case 18:
		base = `"char"`
	case 19:
		base = "name"
	case 20:
		base = "bigint"
	case 21:
		base = "smallint"
	case 22:
		base = "int2vector"
	case 23:
		base = "integer"
	case 24:
		base = "regproc"
	case 25:
		base = "text"
	case 26:
		base = "oid"
	case 30:
		base = "oidvector"
	case 114:
		base = "json"
	case 142:
		base = "xml"
	case 199:
		base, isArray = "json", true
	case 600:
		base = "point"
	case 650:
		base = "cidr"
	case 700:
		base = "real"
	case 701:
		base = "double precision"
	case 790:
		base = "money"
	case 829:
		base = "macaddr"
	case 869:
		base = "inet"
	case 1000:
		base, isArray = "boolean", true
	case 1001:
		base, isArray = "bytea", true
	case 1005:
		base, isArray = "smallint", true
	case 1007:
		base, isArray = "integer", true
	case 1009:
		base, isArray = "text", true
	case 1014:
		base, isArray = formatPGCharTypeW7("character", typemod), true
	case 1015:
		base, isArray = formatPGCharTypeW7("character varying", typemod), true
	case 1016:
		base, isArray = "bigint", true
	case 1021:
		base, isArray = "real", true
	case 1022:
		base, isArray = "double precision", true
	case 1028:
		base, isArray = "oid", true
	case 1042:
		base = formatPGCharTypeW7("character", typemod)
	case 1043:
		base = formatPGCharTypeW7("character varying", typemod)
	case 1082:
		base = "date"
	case 1083:
		base = formatPGTimeTypeW7("time", "without time zone", typemod)
	case 1114:
		base = formatPGTimeTypeW7("timestamp", "without time zone", typemod)
	case 1115:
		base, isArray = formatPGTimeTypeW7("timestamp", "without time zone", typemod), true
	case 1182:
		base, isArray = "date", true
	case 1184:
		base = formatPGTimeTypeW7("timestamp", "with time zone", typemod)
	case 1185:
		base, isArray = formatPGTimeTypeW7("timestamp", "with time zone", typemod), true
	case 1186:
		if typemod >= 0 && typemod <= 6 {
			base = fmt.Sprintf("interval(%d)", typemod)
		} else {
			base = "interval"
		}
	case 1231:
		base, isArray = formatPGNumericTypeW7(typemod), true
	case 1266:
		base = formatPGTimeTypeW7("time", "with time zone", typemod)
	case 1560:
		if typemod >= 0 {
			base = fmt.Sprintf("bit(%d)", typemod)
		} else {
			base = "bit"
		}
	case 1562:
		if typemod >= 0 {
			base = fmt.Sprintf("bit varying(%d)", typemod)
		} else {
			base = "bit varying"
		}
	case 1700:
		base = formatPGNumericTypeW7(typemod)
	case 2202:
		base = "regprocedure"
	case 2205:
		base = "regclass"
	case 2206:
		base = "regtype"
	case 2249:
		base = "record"
	case 2276:
		base = `"any"`
	case 2277:
		base = "anyarray"
	case 2278:
		base = "void"
	case 2279:
		base = "trigger"
	case 2283:
		base = "anyelement"
	case 2950:
		base = "uuid"
	case 2951:
		base, isArray = "uuid", true
	case 3614:
		base = "tsvector"
	case 3615:
		base = "tsquery"
	case 3802:
		base = "jsonb"
	case 3807:
		base, isArray = "jsonb", true
	case 3904:
		base = "int4range"
	case 3906:
		base = "numrange"
	case 3908:
		base = "tsrange"
	case 3910:
		base = "tstzrange"
	case 3912:
		base = "daterange"
	case 3926:
		base = "int8range"
	default:
		return "???"
	}
	if isArray {
		return base + "[]"
	}
	return base
}

func formatPGCharTypeW7(base string, typemod int64) string {
	if typemod > 4 {
		return fmt.Sprintf("%s(%d)", base, typemod-4)
	}
	return base
}

func formatPGTimeTypeW7(base, suffix string, typemod int64) string {
	if typemod >= 0 && typemod <= 6 {
		return fmt.Sprintf("%s(%d) %s", base, typemod, suffix)
	}
	return base + " " + suffix
}

func formatPGNumericTypeW7(typemod int64) string {
	if typemod >= 4 {
		adj := typemod - 4
		prec := (adj >> 16) & 0xffff
		scale := int16(adj & 0xffff)
		if prec > 0 {
			return fmt.Sprintf("numeric(%d,%d)", prec, scale)
		}
	}
	return "numeric"
}

// ---------------------------------------------------------------------------
// to_char / to_date / to_timestamp Wave 7 format-token helpers
// ---------------------------------------------------------------------------

var pgRomanMonthsUpperW7 = [13]string{"", "I", "II", "III", "IV", "V", "VI", "VII", "VIII", "IX", "X", "XI", "XII"}
var pgRomanMonthsLowerW7 = [13]string{"", "i", "ii", "iii", "iv", "v", "vi", "vii", "viii", "ix", "x", "xi", "xii"}

func pgFormatRomanMonthW7(month int, upper, fm bool) string {
	if month < 1 || month > 12 {
		return ""
	}
	s := pgRomanMonthsLowerW7[month]
	if upper {
		s = pgRomanMonthsUpperW7[month]
	}
	if !fm && len(s) < 4 {
		s += strings.Repeat(" ", 4-len(s))
	}
	return s
}

func pgParseRomanMonthW7(s string) (int, int, bool) {
	// Longest match first so VIII matches before V/VI/VII.
	order := [...]int{8, 12, 7, 3, 11, 4, 6, 9, 2, 10, 5, 1}
	for _, m := range order {
		tok := pgRomanMonthsUpperW7[m]
		if hasPrefixFold(s, tok) {
			return m, len(tok), true
		}
	}
	return 0, 0, false
}

func pgISODayOfYearW7(t time.Time) int {
	isoY, isoW := t.ISOWeek()
	_ = isoY
	wd := int(t.Weekday())
	if wd == 0 {
		wd = 7
	}
	return (isoW-1)*7 + wd
}

func pgJulianToDateW7(jdn int64) (int, int, int) {
	// Proleptic Gregorian algorithm matching PostgreSQL j2date().
	julian := jdn + 32044
	quad := julian / 146097
	extra := (julian-quad*146097)*4 + 3
	julian += 60 + quad*3 + extra/146097
	quad = julian / 1461
	julian -= quad * 1461
	y := julian * 4 / 1461
	if y != 0 {
		julian = ((julian + 305) % 365) + 123
	} else {
		julian = ((julian + 306) % 366) + 123
	}
	y += quad * 4
	year := int(y - 4800)
	quad = julian * 2141 / 65536
	day := int(julian - 7834*quad/256)
	month := int((quad+10)%12 + 1)
	return year, month, day
}

func pgParseWeekdayNameW7(s string, full bool) (int, bool) {
	names := pgDayAbbrUpper[:]
	if full {
		names = pgDayFullUpper[:]
	}
	for _, name := range names {
		if hasPrefixFold(s, name) {
			return len(name), true
		}
	}
	return 0, false
}
