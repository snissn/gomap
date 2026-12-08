package query

import (
	"bytes"
	"fmt"
	"math/big"
	"strings"
	"time"
	"unicode/utf8"
	"unsafe"
)

const (
	maxArrayFillDims  = 6
	maxArrayFillElems = 100000
)

// ---------------------------------------------------------------------------
// Extended timestamp parsing (supports space-separated PG timezone offsets)
// ---------------------------------------------------------------------------

var pgTimestampTZLayoutsW6 = [...]string{
	"2006-01-02 15:04:05.999999999Z07:00",
	"2006-01-02 15:04:05Z07:00",
	"2006-01-02 15:04:05.999999999-07:00",
	"2006-01-02 15:04:05-07:00",
	"2006-01-02 15:04:05.999999999-0700",
	"2006-01-02 15:04:05-0700",
	"2006-01-02 15:04:05.999999999-07",
	"2006-01-02 15:04:05-07",
	"2006-01-02T15:04:05.999999999-0700",
	"2006-01-02T15:04:05-0700",
	"2006-01-02T15:04:05.999999999-07",
	"2006-01-02T15:04:05-07",
}

func parseTimestampValueW6(v Value) (time.Time, bool) {
	if t, ok := parseTimestampValue(v); ok {
		return t, true
	}
	if v.Kind != KindString && v.Kind != KindBytes {
		return time.Time{}, false
	}
	s := strings.TrimSpace(v.AsStringUnsafe())
	if s == "" {
		return time.Time{}, false
	}
	for _, layout := range pgTimestampTZLayoutsW6 {
		if t, err := time.Parse(layout, s); err == nil {
			return t, true
		}
	}
	return time.Time{}, false
}

// ---------------------------------------------------------------------------
// 1. Extended EXTRACT fields (PG17)
// ---------------------------------------------------------------------------

var extractFieldMapW6 = map[string]extractFieldKind{
	"year": extractFieldYear, "years": extractFieldYear,
	"month": extractFieldMonth, "months": extractFieldMonth,
	"day": extractFieldDay, "days": extractFieldDay,
	"hour": extractFieldHour, "hours": extractFieldHour,
	"minute": extractFieldMinute, "minutes": extractFieldMinute,
	"second": extractFieldSecond, "seconds": extractFieldSecond,
	"dow": extractFieldDOW, "doy": extractFieldDOY, "epoch": extractFieldEpoch,
	"julian":     extractFieldJulian,
	"millennium": extractFieldMillennium, "millennia": extractFieldMillennium, "millenniums": extractFieldMillennium,
	"century": extractFieldCentury, "centuries": extractFieldCentury,
	"decade": extractFieldDecade, "decades": extractFieldDecade,
	"isoyear": extractFieldISOYear, "isodow": extractFieldISODOW,
	"quarter": extractFieldQuarter, "quarters": extractFieldQuarter,
	"week": extractFieldWeek, "weeks": extractFieldWeek,
	"milliseconds": extractFieldMilliseconds, "millisecond": extractFieldMilliseconds,
	"microseconds": extractFieldMicroseconds, "microsecond": extractFieldMicroseconds,
	"timezone": extractFieldTimezone, "timezone_hour": extractFieldTimezoneHour, "timezone_minute": extractFieldTimezoneMinute,
}

func parseExtractFieldW6(lower string) (extractFieldKind, bool) {
	f, ok := extractFieldMapW6[lower]
	return f, ok
}

func pgDate2J(y, m, d int) int64 {
	if m > 2 {
		m += 1
		y += 4800
	} else {
		m += 13
		y += 4799
	}
	century := y / 100
	return int64(y)*365 - 32167 + int64(y/4-century+century/4) + int64(7834*m/256+d)
}

func extractFromTimeW6(field extractFieldKind, t time.Time) Value {
	switch field {
	case extractFieldJulian:
		jdn := pgDate2J(t.Year(), int(t.Month()), t.Day())
		dayUS := (int64(t.Hour())*3600+int64(t.Minute())*60+int64(t.Second()))*1_000_000 + int64(t.Nanosecond()/1000)
		if dayUS == 0 {
			return Int64Value(jdn)
		}
		return Float64Value(float64(jdn) + float64(dayUS)/86_400_000_000.0)
	case extractFieldMillennium:
		if y := t.Year(); y > 0 {
			return Int64Value(int64((y + 999) / 1000))
		} else {
			return Int64Value(-int64((1 - y + 999) / 1000))
		}
	case extractFieldCentury:
		if y := t.Year(); y > 0 {
			return Int64Value(int64((y + 99) / 100))
		} else {
			return Int64Value(-int64((1 - y + 99) / 100))
		}
	case extractFieldDecade:
		if y := t.Year(); y >= 0 {
			return Int64Value(int64(y / 10))
		} else {
			return Int64Value(-int64((9 - y) / 10))
		}
	case extractFieldISOYear:
		isoY, _ := t.ISOWeek()
		return Int64Value(int64(isoY))
	case extractFieldWeek:
		_, isoW := t.ISOWeek()
		return Int64Value(int64(isoW))
	case extractFieldISODOW:
		if wd := int64(t.Weekday()); wd == 0 {
			return Int64Value(7)
		} else {
			return Int64Value(wd)
		}
	case extractFieldQuarter:
		return Int64Value(int64((int(t.Month())-1)/3 + 1))
	case extractFieldMilliseconds:
		us := int64(t.Nanosecond() / 1000)
		if us%1000 == 0 {
			return Int64Value(int64(t.Second())*1000 + us/1000)
		}
		return Float64Value(float64(t.Second())*1000.0 + float64(us)/1000.0)
	case extractFieldMicroseconds:
		return Int64Value(int64(t.Second())*1_000_000 + int64(t.Nanosecond()/1000))
	case extractFieldTimezone:
		_, offset := t.Zone()
		return Int64Value(int64(offset))
	case extractFieldTimezoneHour:
		_, offset := t.Zone()
		return Int64Value(int64(offset / 3600))
	case extractFieldTimezoneMinute:
		_, offset := t.Zone()
		return Int64Value(int64((offset % 3600) / 60))
	default:
		return NullValue()
	}
}

// ---------------------------------------------------------------------------
// 2. Extended DATE_TRUNC units (PG17)
// ---------------------------------------------------------------------------

var dateTruncUnitMapW6 = map[string]dateTruncUnit{
	"microseconds": dateUnitMicrosecond, "microsecond": dateUnitMicrosecond,
	"milliseconds": dateUnitMillisecond, "millisecond": dateUnitMillisecond,
	"second": dateUnitSecond, "seconds": dateUnitSecond,
	"minute": dateUnitMinute, "minutes": dateUnitMinute,
	"hour": dateUnitHour, "hours": dateUnitHour,
	"day": dateUnitDay, "days": dateUnitDay,
	"week": dateUnitWeek, "weeks": dateUnitWeek,
	"month": dateUnitMonth, "months": dateUnitMonth,
	"quarter": dateUnitQuarter, "quarters": dateUnitQuarter,
	"year": dateUnitYear, "years": dateUnitYear,
	"decade": dateUnitDecade, "decades": dateUnitDecade,
	"century": dateUnitCentury, "centuries": dateUnitCentury,
	"millennium": dateUnitMillennium, "millennia": dateUnitMillennium, "millenniums": dateUnitMillennium,
}

func parseDateTruncUnitW6(lower string) (dateTruncUnit, bool) {
	u, ok := dateTruncUnitMapW6[lower]
	return u, ok
}

func pgTruncPeriodYear(y, period int, oneBased bool) int {
	if !oneBased {
		if y >= 0 {
			return (y / period) * period
		}
		return -((period - 1 - y) / period) * period
	}
	if y > 0 {
		return ((y-1)/period)*period + 1
	}
	bcYear := 1 - y
	return 1 - ((bcYear-1)/period+1)*period
}

func evalDateTruncExtendedW6(unit dateTruncUnit, t time.Time, arena *ByteArena) (Value, error) {
	var trunc time.Time
	loc := t.Location()
	switch unit {
	case dateUnitMicrosecond:
		trunc = time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), t.Second(), (t.Nanosecond()/1000)*1000, loc)
	case dateUnitMillisecond:
		trunc = time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), t.Second(), (t.Nanosecond()/1_000_000)*1_000_000, loc)
	case dateUnitWeek:
		offset := (int(t.Weekday()) + 6) % 7
		trunc = time.Date(t.Year(), t.Month(), t.Day()-offset, 0, 0, 0, 0, loc)
	case dateUnitQuarter:
		qMonth := ((int(t.Month())-1)/3)*3 + 1
		trunc = time.Date(t.Year(), time.Month(qMonth), 1, 0, 0, 0, 0, loc)
	case dateUnitDecade:
		trunc = time.Date(pgTruncPeriodYear(t.Year(), 10, false), time.January, 1, 0, 0, 0, 0, loc)
	case dateUnitCentury:
		trunc = time.Date(pgTruncPeriodYear(t.Year(), 100, true), time.January, 1, 0, 0, 0, 0, loc)
	case dateUnitMillennium:
		trunc = time.Date(pgTruncPeriodYear(t.Year(), 1000, true), time.January, 1, 0, 0, 0, 0, loc)
	default:
		return Value{}, fmt.Errorf("%w: DATE_TRUNC unsupported unit", ErrUnsupportedPlan)
	}

	layout := "2006-01-02 15:04:05"
	if trunc.Nanosecond() != 0 {
		layout = "2006-01-02 15:04:05.999999"
	}
	var tmp [40]byte
	out := trunc.AppendFormat(tmp[:0], layout)
	if arena != nil {
		cp, err := arena.CopyBytes(out)
		if err != nil {
			return Value{}, err
		}
		return StringBytesValue(cp), nil
	}
	return StringBytesValue(bytes.Clone(out)), nil
}

// ---------------------------------------------------------------------------
// 3. date_bin(stride, source, origin) -> timestamp
// ---------------------------------------------------------------------------

func (ce *CompiledExpr) evalDateBin(tuple []Value, meta RowMeta, arena *ByteArena, semantics NullSemantics) (Value, error) {
	if len(ce.args) != 3 {
		return Value{}, fmt.Errorf("date_bin requires 3 arguments")
	}
	var vals [3]Value
	for i := 0; i < 3; i++ {
		v, err := ce.args[i].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		vals[i] = v
	}
	if vals[0].IsNullOrMissing() || vals[1].IsNullOrMissing() || vals[2].IsNullOrMissing() {
		return NullValue(), nil
	}

	strideStr, ok, err := scalarValueAsString(vals[0], arena)
	if err != nil {
		return Value{}, err
	}
	if !ok {
		return Value{}, fmt.Errorf("date_bin: stride must be an interval")
	}
	strideUS, hasMonths, err := parsePGIntervalMicros(strideStr)
	if err != nil {
		return Value{}, fmt.Errorf("date_bin: %w", err)
	}
	if hasMonths {
		return Value{}, fmt.Errorf("timestamps cannot be binned into intervals containing months or years")
	}
	if strideUS <= 0 {
		return Value{}, fmt.Errorf("stride must be greater than zero")
	}

	srcT, ok := parseTimestampValueW6(vals[1])
	if !ok {
		return Value{}, fmt.Errorf("date_bin: invalid input syntax for type timestamp: %q", vals[1].AsString())
	}
	origT, ok := parseTimestampValueW6(vals[2])
	if !ok {
		return Value{}, fmt.Errorf("date_bin: invalid input syntax for type timestamp: %q", vals[2].AsString())
	}

	srcUS := timeUnixMicroBig(srcT)
	origUS := timeUnixMicroBig(origT)
	strideBig := big.NewInt(strideUS)

	diff := new(big.Int).Sub(srcUS, origUS)
	rem := new(big.Int).Rem(diff, strideBig)
	if rem.Sign() < 0 {
		rem.Add(rem, strideBig)
	}
	resUS := new(big.Int).Sub(srcUS, rem)

	microPerSec := big.NewInt(1_000_000)
	sec, remUS := new(big.Int), new(big.Int)
	sec.QuoRem(resUS, microPerSec, remUS)
	if remUS.Sign() < 0 {
		remUS.Add(remUS, microPerSec)
		sec.Sub(sec, big.NewInt(1))
	}
	if !sec.IsInt64() {
		return Value{}, fmt.Errorf("date_bin: timestamp out of range")
	}
	return formatPGTimestampValue(time.Unix(sec.Int64(), remUS.Int64()*1000).In(srcT.Location()), arena)
}

func timeUnixMicroBig(t time.Time) *big.Int {
	us := new(big.Int).Mul(big.NewInt(t.Unix()), big.NewInt(1_000_000))
	return us.Add(us, big.NewInt(int64(t.Nanosecond()/1000)))
}

func parseDecimalRatW6(s string) (*big.Rat, bool) {
	if len(s) == 0 || len(s) > 128 {
		return nil, false
	}
	if strings.HasSuffix(s, ".") {
		s += "0"
	}
	return new(big.Rat).SetString(s)
}

func finalizeIntervalMicros(total *big.Rat, hasMonths bool, raw string) (int64, bool, error) {
	num := new(big.Int).Set(total.Num())
	den := total.Denom()
	neg := num.Sign() < 0
	if neg {
		num.Neg(num)
	}
	twoNum := new(big.Int).Add(new(big.Int).Lsh(num, 1), den)
	res := new(big.Int).Quo(twoNum, new(big.Int).Lsh(den, 1))
	if neg {
		res.Neg(res)
	}
	if !res.IsInt64() {
		return 0, hasMonths, fmt.Errorf("interval out of range: %q", raw)
	}
	return res.Int64(), hasMonths, nil
}

func parsePGIntervalMicros(raw string) (int64, bool, error) {
	lower := strings.ToLower(strings.TrimSpace(raw))
	if lower == "" {
		return 0, false, fmt.Errorf("invalid input syntax for type interval: %q", raw)
	}
	if lower == "infinity" || lower == "-infinity" || lower == "+infinity" {
		return 0, false, fmt.Errorf("interval out of range: %q", raw)
	}
	if strings.HasPrefix(lower, "p") || strings.HasPrefix(lower, "-p") || strings.HasPrefix(lower, "+p") {
		return parsePGISOIntervalMicros(lower, raw)
	}

	toks := strings.Fields(strings.ReplaceAll(lower, ",", " "))
	if len(toks) > 0 && toks[0] == "@" {
		toks = toks[1:]
	}
	negateAll := false
	if len(toks) > 0 && toks[len(toks)-1] == "ago" {
		negateAll = true
		toks = toks[:len(toks)-1]
	}
	if len(toks) == 0 {
		return 0, false, fmt.Errorf("invalid input syntax for type interval: %q", raw)
	}

	total := new(big.Rat)
	totalMonths := new(big.Int)
	for i := 0; i < len(toks); i++ {
		t := toks[i]
		if pgIntervalClockRe.MatchString(t) {
			us, err := parsePGClockMicros(t)
			if err != nil {
				return 0, false, fmt.Errorf("invalid input syntax for type interval: %q", raw)
			}
			total.Add(total, us)
			continue
		}
		var numStr, unit string
		if pgIntervalNumRe.MatchString(t) {
			numStr, unit = t, "seconds"
			if i+1 < len(toks) && pgIntervalUnits[toks[i+1]] {
				unit = toks[i+1]
				i++
			} else if i+1 < len(toks) {
				return 0, false, fmt.Errorf("invalid input syntax for type interval: %q", raw)
			}
		} else {
			m := pgIntervalNumUnit.FindStringSubmatch(t)
			if m == nil || !pgIntervalUnits[m[2]] {
				return 0, false, fmt.Errorf("invalid input syntax for type interval: %q", raw)
			}
			numStr, unit = m[1], m[2]
		}
		val, ok := parseDecimalRatW6(numStr)
		if !ok {
			return 0, false, fmt.Errorf("invalid input syntax for type interval: %q", raw)
		}
		if scale, monthsPerUnit := pgIntervalUnitScale(unit); monthsPerUnit > 0 {
			addCalendarMonthsW6(val, monthsPerUnit, totalMonths, total)
		} else {
			val.Mul(val, new(big.Rat).SetInt64(scale))
			total.Add(total, val)
		}
	}
	if negateAll {
		total.Neg(total)
		totalMonths.Neg(totalMonths)
	}
	return finalizeIntervalMicros(total, totalMonths.Sign() != 0, raw)
}

func parsePGISOIntervalMicros(lower, raw string) (int64, bool, error) {
	if !pgIntervalISORe.MatchString(lower) || !strings.ContainsAny(lower, "0123456789") {
		return 0, false, fmt.Errorf("invalid input syntax for type interval: %q", raw)
	}
	neg := false
	s := lower
	if strings.HasPrefix(s, "-") {
		neg, s = true, s[1:]
	} else if strings.HasPrefix(s, "+") {
		s = s[1:]
	}
	s = s[1:] // strip 'p'

	inTime := false
	total := new(big.Rat)
	totalMonths := new(big.Int)
	for i := 0; i < len(s); {
		if s[i] == 't' {
			inTime = true
			i++
			continue
		}
		start := i
		if s[i] == '+' || s[i] == '-' {
			i++
		}
		for i < len(s) && ((s[i] >= '0' && s[i] <= '9') || s[i] == '.') {
			i++
		}
		if i >= len(s) || i == start {
			return 0, false, fmt.Errorf("invalid input syntax for type interval: %q", raw)
		}
		val, ok := parseDecimalRatW6(s[start:i])
		if !ok {
			return 0, false, fmt.Errorf("invalid input syntax for type interval: %q", raw)
		}
		des := s[i]
		i++
		var scale int64
		switch {
		case !inTime && des == 'y':
			addCalendarMonthsW6(val, 12, totalMonths, total)
			continue
		case !inTime && des == 'm':
			addCalendarMonthsW6(val, 1, totalMonths, total)
			continue
		case !inTime && des == 'w':
			scale = 7 * 86_400_000_000
		case !inTime && des == 'd':
			scale = 86_400_000_000
		case inTime && des == 'h':
			scale = 3_600_000_000
		case inTime && des == 'm':
			scale = 60_000_000
		case inTime && des == 's':
			scale = 1_000_000
		default:
			return 0, false, fmt.Errorf("invalid input syntax for type interval: %q", raw)
		}
		val.Mul(val, new(big.Rat).SetInt64(scale))
		total.Add(total, val)
	}
	if neg {
		total.Neg(total)
		totalMonths.Neg(totalMonths)
	}
	return finalizeIntervalMicros(total, totalMonths.Sign() != 0, raw)
}

func roundRatHalfAwayFromZero(r *big.Rat) *big.Int {
	num := new(big.Int).Set(r.Num())
	den := r.Denom()
	neg := num.Sign() < 0
	if neg {
		num.Neg(num)
	}
	twoNum := new(big.Int).Add(new(big.Int).Lsh(num, 1), den)
	res := new(big.Int).Quo(twoNum, new(big.Int).Lsh(den, 1))
	if neg {
		res.Neg(res)
	}
	return res
}

func addCalendarMonthsW6(val *big.Rat, monthsPerUnit int64, totalMonths *big.Int, totalMicros *big.Rat) {
	mRat := new(big.Rat).Mul(val, new(big.Rat).SetInt64(monthsPerUnit))
	if monthsPerUnit > 1 {
		// PG17 rounds fractional years/decades/centuries/millennia to whole months
		// without spilling remainder into days.
		totalMonths.Add(totalMonths, roundRatHalfAwayFromZero(mRat))
		return
	}
	whole := new(big.Int).Quo(mRat.Num(), mRat.Denom())
	totalMonths.Add(totalMonths, whole)
	frac := new(big.Rat).Sub(mRat, new(big.Rat).SetInt(whole))
	if frac.Sign() != 0 {
		frac.Mul(frac, new(big.Rat).SetInt64(30*86_400_000_000))
		totalMicros.Add(totalMicros, frac)
	}
}

func parsePGClockMicros(tok string) (*big.Rat, error) {
	neg := false
	if strings.HasPrefix(tok, "-") {
		neg, tok = true, tok[1:]
	} else if strings.HasPrefix(tok, "+") {
		tok = tok[1:]
	}
	parts := strings.Split(tok, ":")
	if len(parts) < 2 || len(parts) > 3 {
		return nil, fmt.Errorf("invalid clock interval")
	}
	h, ok := parseDecimalRatW6(parts[0])
	if !ok {
		return nil, fmt.Errorf("invalid hours")
	}
	m, ok := parseDecimalRatW6(parts[1])
	if !ok {
		return nil, fmt.Errorf("invalid minutes")
	}
	total := new(big.Rat).Mul(h, new(big.Rat).SetInt64(3_600_000_000))
	total.Add(total, m.Mul(m, new(big.Rat).SetInt64(60_000_000)))
	if len(parts) == 3 {
		sf, ok := parseDecimalRatW6(parts[2])
		if !ok {
			return nil, fmt.Errorf("invalid seconds")
		}
		total.Add(total, sf.Mul(sf, new(big.Rat).SetInt64(1_000_000)))
	}
	if neg {
		total.Neg(total)
	}
	return total, nil
}

func pgIntervalUnitScale(unit string) (micros int64, months int64) {
	switch unit {
	case "us", "usec", "usecs", "microsecond", "microseconds":
		return 1, 0
	case "ms", "msec", "msecs", "millisecond", "milliseconds":
		return 1_000, 0
	case "s", "sec", "secs", "second", "seconds":
		return 1_000_000, 0
	case "m", "min", "mins", "minute", "minutes":
		return 60_000_000, 0
	case "h", "hr", "hrs", "hour", "hours":
		return 3_600_000_000, 0
	case "d", "day", "days":
		return 86_400_000_000, 0
	case "w", "week", "weeks":
		return 7 * 86_400_000_000, 0
	case "mon", "mons", "month", "months":
		return 0, 1
	case "y", "yr", "yrs", "year", "years":
		return 0, 12
	case "dec", "decs", "decade", "decades":
		return 0, 120
	case "c", "cent", "century", "centuries":
		return 0, 1200
	case "mil", "mils", "millennium", "millennia":
		return 0, 12000
	default:
		return 0, 1
	}
}

// ---------------------------------------------------------------------------
// 4. pg_size_bytes(text) -> bigint
// ---------------------------------------------------------------------------

func (ce *CompiledExpr) evalPgSizeBytes(tuple []Value, meta RowMeta, arena *ByteArena, semantics NullSemantics) (Value, error) {
	if len(ce.args) != 1 {
		return Value{}, fmt.Errorf("pg_size_bytes requires 1 argument")
	}
	v, err := ce.args[0].Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	if v.IsNullOrMissing() {
		return NullValue(), nil
	}
	s, ok, err := scalarValueAsString(v, arena)
	if err != nil {
		return Value{}, err
	}
	if !ok {
		return Value{}, fmt.Errorf("pg_size_bytes: argument must be text")
	}
	n, err := parsePGSizeBytes(s)
	if err != nil {
		return Value{}, err
	}
	return Int64Value(n), nil
}

func parsePGSizeBytes(raw string) (int64, error) {
	s := strings.TrimSpace(raw)
	if s == "" || len(s) > 128 {
		return 0, fmt.Errorf("invalid size: %q", raw)
	}
	i := 0
	if s[i] == '+' || s[i] == '-' {
		i++
	}
	intStart := i
	for i < len(s) && s[i] >= '0' && s[i] <= '9' {
		i++
	}
	intPart, fracPart := s[intStart:i], ""
	if i < len(s) && s[i] == '.' {
		i++
		fracStart := i
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			i++
		}
		fracPart = s[fracStart:i]
	}
	if len(intPart) == 0 && len(fracPart) == 0 {
		return 0, fmt.Errorf("invalid size: %q", raw)
	}

	expHugePos, expHugeNeg := false, false
	if i < len(s) && (s[i] == 'e' || s[i] == 'E') {
		j := i + 1
		expNeg := false
		if j < len(s) && (s[j] == '+' || s[j] == '-') {
			expNeg = s[j] == '-'
			j++
		}
		expDigStart := j
		for j < len(s) && s[j] >= '0' && s[j] <= '9' {
			j++
		}
		if j > expDigStart {
			expVal := 0
			for k := expDigStart; k < j; k++ {
				if expVal < 1000 {
					expVal = expVal*10 + int(s[k]-'0')
				}
			}
			if expVal > 100 {
				if expNeg {
					expHugeNeg = true
				} else {
					expHugePos = true
				}
			}
			i = j
		}
	}
	numStr := s[:i]

	var shift uint
	switch strings.ToLower(strings.TrimSpace(s[i:])) {
	case "", "b", "bytes":
		shift = 0
	case "kb":
		shift = 10
	case "mb":
		shift = 20
	case "gb":
		shift = 30
	case "tb":
		shift = 40
	case "pb":
		shift = 50
	default:
		return 0, fmt.Errorf("invalid size: %q", raw)
	}

	nonZero := strings.ContainsAny(intPart, "123456789") || strings.ContainsAny(fracPart, "123456789")
	if !nonZero || expHugeNeg {
		return 0, nil
	}
	if expHugePos {
		return 0, fmt.Errorf("size %q out of range for bigint", raw)
	}

	r, ok := parseDecimalRatW6(numStr)
	if !ok {
		return 0, fmt.Errorf("invalid size: %q", raw)
	}
	if shift > 0 {
		r.Mul(r, new(big.Rat).SetInt(new(big.Int).Lsh(big.NewInt(1), shift)))
	}
	res := roundRatHalfAwayFromZero(r)
	if !res.IsInt64() {
		return 0, fmt.Errorf("size %q out of range for bigint", raw)
	}
	return res.Int64(), nil
}

// ---------------------------------------------------------------------------
// 5. array_fill(val, dims [, lower_bounds]) -> anyarray
// ---------------------------------------------------------------------------

func (ce *CompiledExpr) evalArrayFill(tuple []Value, meta RowMeta, arena *ByteArena, semantics NullSemantics) (Value, error) {
	if len(ce.args) < 2 || len(ce.args) > 3 {
		return Value{}, fmt.Errorf("array_fill requires 2 or 3 arguments")
	}
	fillVal, err := ce.args[0].Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	if fillVal.Kind == KindMissing {
		fillVal = NullValue()
	}
	if fillVal.Kind == KindArray {
		return Value{}, fmt.Errorf("could not find array type for data type array")
	}

	dimsVal, err := ce.args[1].Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	if dimsVal.IsNullOrMissing() {
		return Value{}, fmt.Errorf("dimension array or low bound array cannot be null")
	}
	dims, err := parsePGIntArray1D(dimsVal, "dimension", arena)
	if err != nil {
		return Value{}, err
	}
	if len(dims) > maxArrayFillDims {
		return Value{}, fmt.Errorf("number of array dimensions (%d) exceeds the maximum allowed (%d)", len(dims), maxArrayFillDims)
	}

	hasZeroDim := len(dims) == 0
	var prefix int64 = 1
	var totalSlots int64
	var totalHeaders int64
	for _, d := range dims {
		if d < 0 {
			return Value{}, fmt.Errorf("dimension value cannot be negative")
		}
		if d == 0 {
			hasZeroDim = true
			continue
		}
		if !hasZeroDim {
			totalHeaders += prefix
			if prefix > maxArrayFillElems/d {
				return Value{}, fmt.Errorf("%w: array_fill result exceeds maximum element limit (%d)", ErrMemoryLimitExceeded, maxArrayFillElems)
			}
			prefix *= d
			if totalSlots > maxArrayFillElems-prefix {
				return Value{}, fmt.Errorf("%w: array_fill result exceeds maximum element limit (%d)", ErrMemoryLimitExceeded, maxArrayFillElems)
			}
			totalSlots += prefix
		}
	}

	if len(ce.args) == 3 {
		lbVal, err := ce.args[2].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		if lbVal.IsNullOrMissing() {
			return Value{}, fmt.Errorf("dimension array or low bound array cannot be null")
		}
		lbs, err := parsePGIntArray1D(lbVal, "lower bound", arena)
		if err != nil {
			return Value{}, err
		}
		if len(lbs) != len(dims) {
			return Value{}, fmt.Errorf("wrong number of array subscripts")
		}
		if !hasZeroDim {
			for _, lb := range lbs {
				if lb != 1 {
					return Value{}, fmt.Errorf("%w: array_fill non-default lower_bounds (%d) are not supported", ErrUnsupportedPlan, lb)
				}
			}
		}
	}

	if hasZeroDim {
		return ArrayValue([]Value{}), nil
	}
	elemPayload := expandedScalarBytesW6(fillVal)
	allocBytes := totalSlots*int64(unsafe.Sizeof(Value{})) + totalHeaders*int64(unsafe.Sizeof([]Value{}))
	if elemPayload > 0 {
		if prefix > int64(maxScalarStringBytes)/elemPayload || allocBytes > int64(maxScalarStringBytes)-prefix*elemPayload {
			return Value{}, fmt.Errorf("%w: array_fill expanded payload exceeds maximum size", ErrMemoryLimitExceeded)
		}
		allocBytes += prefix * elemPayload
	}
	if arena != nil {
		if lim := arena.maxContiguousAlloc(); lim >= 0 && allocBytes > lim {
			return Value{}, fmt.Errorf("%w: array_fill allocation exceeds memory budget", ErrMemoryLimitExceeded)
		}
	}
	return buildFilledArray(fillVal, dims), nil
}

func expandedScalarBytesW6(v Value) int64 {
	switch v.Kind {
	case KindString, KindBytes:
		return int64(len(v.Bytes))
	case KindArray, KindObject:
		var total int64 = int64(len(v.Elems)) * int64(unsafe.Sizeof(Value{}))
		for _, elem := range v.Elems {
			total += expandedScalarBytesW6(elem)
		}
		return total
	default:
		return 0
	}
}

func parsePGIntArray1D(v Value, label string, arena *ByteArena) ([]int64, error) {
	if v.Kind == KindString || v.Kind == KindBytes {
		parsed, err := parsePGArrayLiteral(v.Bytes, "INT", 0, arena)
		if err != nil {
			return nil, fmt.Errorf("array_fill: invalid %s array: %w", label, err)
		}
		v = parsed
	}
	if v.Kind != KindArray {
		return nil, fmt.Errorf("array_fill: %s argument must be a 1-D integer array", label)
	}
	out := make([]int64, len(v.Elems))
	for i, elem := range v.Elems {
		if elem.Kind == KindArray {
			return nil, fmt.Errorf("wrong number of array subscripts")
		}
		if elem.IsNullOrMissing() {
			return nil, fmt.Errorf("%s values cannot be null", label)
		}
		n, ok := scalarValueAsInt64(elem)
		if !ok {
			return nil, fmt.Errorf("array_fill: %s values must be integers", label)
		}
		out[i] = n
	}
	return out, nil
}

func buildFilledArray(val Value, dims []int64) Value {
	elems := make([]Value, int(dims[0]))
	if len(dims) == 1 {
		for i := range elems {
			elems[i] = val
		}
		return ArrayValue(elems)
	}
	for i := range elems {
		elems[i] = buildFilledArray(val, dims[1:])
	}
	return ArrayValue(elems)
}

// ---------------------------------------------------------------------------
// 6. regexp_substr(str, pat [, start [, n [, flags [, subexpr]]]]) -> text
// ---------------------------------------------------------------------------

func (ce *CompiledExpr) evalRegexpSubstr(tuple []Value, meta RowMeta, arena *ByteArena, semantics NullSemantics) (Value, error) {
	if len(ce.args) < 2 || len(ce.args) > 6 {
		return Value{}, fmt.Errorf("regexp_substr requires 2 to 6 arguments")
	}
	var vals [6]Value
	for i := range ce.args {
		v, err := ce.args[i].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		vals[i] = v
	}
	for i := range ce.args {
		if vals[i].IsNullOrMissing() {
			return NullValue(), nil
		}
	}

	start, nOcc, subexpr := int64(1), int64(1), int64(0)
	flags := ""
	var ok bool
	if len(ce.args) >= 3 {
		if start, ok = scalarValueAsInt64(vals[2]); !ok {
			return Value{}, fmt.Errorf("regexp_substr: start must be an integer")
		}
	}
	if len(ce.args) >= 4 {
		if nOcc, ok = scalarValueAsInt64(vals[3]); !ok {
			return Value{}, fmt.Errorf("regexp_substr: N must be an integer")
		}
	}
	if len(ce.args) >= 5 {
		var err error
		if flags, ok, err = scalarValueAsString(vals[4], arena); err != nil || !ok {
			return NullValue(), err
		}
	}
	if len(ce.args) >= 6 {
		if subexpr, ok = scalarValueAsInt64(vals[5]); !ok {
			return Value{}, fmt.Errorf("regexp_substr: subexpr must be an integer")
		}
	}

	if start < 1 {
		return Value{}, fmt.Errorf("invalid value for parameter \"start\": %d", start)
	}
	if nOcc < 1 {
		return Value{}, fmt.Errorf("invalid value for parameter \"N\": %d", nOcc)
	}
	if subexpr < 0 {
		return Value{}, fmt.Errorf("invalid value for parameter \"subexpr\": %d", subexpr)
	}
	if strings.ContainsRune(flags, 'g') {
		return Value{}, fmt.Errorf("regexp_substr does not support the global option")
	}

	s, ok, err := scalarValueAsString(vals[0], arena)
	if err != nil || !ok {
		return NullValue(), err
	}
	if len(s) > maxScalarStringBytes {
		return Value{}, fmt.Errorf("regexp_substr input length %d exceeds maximum %d bytes", len(s), maxScalarStringBytes)
	}
	pat, ok, err := scalarValueAsString(vals[1], arena)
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
	for runeIdx := int64(1); runeIdx < start; runeIdx++ {
		if startByte >= len(s) {
			return NullValue(), nil
		}
		_, sz := utf8.DecodeRuneInString(s[startByte:])
		if sz <= 0 {
			sz = 1
		}
		startByte += sz
	}

	if nOcc > int64(len(s)-startByte)+1 {
		return NullValue(), nil
	}
	maxMatches, err := pgRegexpMatchLimit(re.NumSubexp(), plan, arena)
	if err != nil {
		return Value{}, fmt.Errorf("regexp_substr: %w", err)
	}
	if nOcc > int64(maxMatches) {
		return Value{}, fmt.Errorf("%w: regexp_substr occurrence N=%d exceeds match/capture budget (%d)", ErrMemoryLimitExceeded, nOcc, maxMatches)
	}

	allLocs, err := pgFindAllRegexpMatches(s, fullPat, re, plan, startByte, int(nOcc))
	if err != nil {
		return Value{}, err
	}
	if int64(len(allLocs)) < nOcc {
		return NullValue(), nil
	}
	loc := allLocs[nOcc-1]
	if loc == nil || int(subexpr) > re.NumSubexp() {
		return NullValue(), nil
	}
	pairIdx := int(subexpr) * 2
	if loc[pairIdx] < 0 || loc[pairIdx+1] < 0 {
		return NullValue(), nil
	}
	return scalarStringResult(s[loc[pairIdx]:loc[pairIdx+1]], arena)
}
