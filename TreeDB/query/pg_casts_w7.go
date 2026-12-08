package query

import (
	"fmt"
	"math/big"
	"net/netip"
	"strconv"
	"strings"
	"time"
)

const maxBitTypmodW7 = 1 << 20

// pgCastStateError carries a PostgreSQL SQLSTATE code (e.g. 22P02, 22003,
// 22026, 22001) so pgwire and SQL callers observe exact PG17 error codes.
type pgCastStateError struct {
	code string
	msg  string
}

func (e *pgCastStateError) Error() string    { return e.msg }
func (e *pgCastStateError) SQLState() string { return e.code }

func pgCastErr(code, format string, a ...any) error {
	return &pgCastStateError{code: code, msg: fmt.Sprintf(format, a...)}
}

// evalMacAddrCastValue validates and canonically formats PostgreSQL macaddr
// (6-byte) and macaddr8 (8-byte, EUI-64) values.
func evalMacAddrCastValue(v Value, target string, arena *ByteArena) (Value, error) {
	s, err := pgCastStringArg(v, target)
	if err != nil {
		return Value{}, err
	}
	wantBytes := 6
	if target == "MACADDR8" {
		wantBytes = 8
	}
	b, ok := parsePGMacAddrW7(s, wantBytes)
	if !ok {
		return Value{}, pgBadInput(strings.ToLower(target), v)
	}
	var sb strings.Builder
	sb.Grow(len(b)*3 - 1)
	for i, oct := range b {
		if i > 0 {
			sb.WriteByte(':')
		}
		fmt.Fprintf(&sb, "%02x", oct)
	}
	return scalarStringResult(sb.String(), arena)
}

func parsePGMacAddrW7(s string, wantBytes int) ([]byte, bool) {
	parseHex := func(h string) ([]byte, bool) {
		if len(h)%2 != 0 {
			return nil, false
		}
		out := make([]byte, len(h)/2)
		for i := range out {
			hi, ok1 := hexNibble(h[2*i])
			lo, ok2 := hexNibble(h[2*i+1])
			if !ok1 || !ok2 {
				return nil, false
			}
			out[i] = (hi << 4) | lo
		}
		return out, true
	}
	parseGroups := func(sep byte, count, glen int) ([]byte, bool) {
		parts := strings.Split(s, string(sep))
		if len(parts) != count {
			return nil, false
		}
		var sb strings.Builder
		for _, p := range parts {
			if len(p) != glen {
				return nil, false
			}
			sb.WriteString(p)
		}
		return parseHex(sb.String())
	}

	var b []byte
	var ok bool
	switch len(s) {
	case 12:
		b, ok = parseHex(s)
	case 13:
		if s[6] == ':' || s[6] == '-' {
			b, ok = parseGroups(s[6], 2, 6)
		}
	case 14:
		if s[4] == '.' || s[4] == '-' {
			b, ok = parseGroups(s[4], 3, 4)
		}
	case 16:
		if wantBytes == 8 {
			b, ok = parseHex(s)
		}
	case 17:
		if s[2] == ':' || s[2] == '-' {
			b, ok = parseGroups(s[2], 6, 2)
		} else if wantBytes == 8 && (s[8] == ':' || s[8] == '-') {
			b, ok = parseGroups(s[8], 2, 8)
		}
	case 19:
		if wantBytes == 8 && (s[4] == '.' || s[4] == '-' || s[4] == ':') {
			b, ok = parseGroups(s[4], 4, 4)
		}
	case 23:
		if wantBytes == 8 && (s[2] == ':' || s[2] == '-') {
			b, ok = parseGroups(s[2], 8, 2)
		}
	}
	if !ok {
		return nil, false
	}
	if wantBytes == 8 && len(b) == 6 {
		return []byte{b[0], b[1], b[2], 0xff, 0xfe, b[3], b[4], b[5]}, true
	}
	return b, len(b) == wantBytes
}

// evalBitCastValue validates and formats PostgreSQL bit(n) and varbit(n) /
// bit varying(n) values with SQLSTATE 22P02 / 22026 / 22001 errors.
func evalBitCastValue(v Value, target string, mods []int, arena *ByteArena) (Value, error) {
	isVar := target == "VARBIT" || target == "BIT VARYING"
	if len(mods) > 1 || (len(mods) == 1 && (mods[0] < 1 || mods[0] > maxBitTypmodW7)) {
		return Value{}, pgCastErr("22023", "invalid length modifier for type %s", strings.ToLower(target))
	}
	width := -1
	if len(mods) == 1 {
		width = mods[0]
	} else if !isVar {
		width = 1
	}

	switch v.Kind {
	case KindInt64, KindUint64:
		if isVar {
			return Value{}, pgCastErr("42846", "cannot cast type %s to bit varying", v.Kind)
		}
		var u uint64
		signBit := byte('0')
		if v.Kind == KindInt64 {
			u = uint64(v.I64)
			if v.I64 < 0 {
				signBit = '1'
			}
		} else {
			u = v.U64
		}
		buf := make([]byte, width)
		for i := 0; i < width; i++ {
			if pos := width - 1 - i; pos >= 64 {
				buf[i] = signBit
			} else if (u>>uint(pos))&1 == 1 {
				buf[i] = '1'
			} else {
				buf[i] = '0'
			}
		}
		return scalarStringResult(string(buf), arena)
	case KindString:
		bits, err := parsePGBitStringW7(v.AsStringUnsafe())
		if err != nil {
			return Value{}, err
		}
		if !isVar {
			if len(bits) > width {
				bits = bits[:width]
			} else if len(bits) < width {
				bits += strings.Repeat("0", width-len(bits))
			}
		} else if width > 0 && len(bits) > width {
			bits = bits[:width]
		}
		return scalarStringResult(bits, arena)
	default:
		return Value{}, pgCastErr("42846", "cannot cast type %s to %s", v.Kind, strings.ToLower(target))
	}
}

func parsePGBitStringW7(s string) (string, error) {
	if len(s) > 0 && (s[0] == 'x' || s[0] == 'X') {
		hexPart := s[1:]
		if len(hexPart)*4 > maxBitTypmodW7 {
			return "", pgCastErr("22023", "bit string length exceeds maximum %d", maxBitTypmodW7)
		}
		var sb strings.Builder
		sb.Grow(len(hexPart) * 4)
		for i := 0; i < len(hexPart); i++ {
			nib, ok := hexNibble(hexPart[i])
			if !ok {
				return "", pgCastErr("22P02", "%q is not a valid hexadecimal digit", string(hexPart[i]))
			}
			for b := 3; b >= 0; b-- {
				sb.WriteByte('0' + ((nib >> uint(b)) & 1))
			}
		}
		return sb.String(), nil
	}
	if len(s) > 0 && (s[0] == 'b' || s[0] == 'B') {
		s = s[1:]
	}
	if len(s) > maxBitTypmodW7 {
		return "", pgCastErr("22023", "bit string length exceeds maximum %d", maxBitTypmodW7)
	}
	for i := 0; i < len(s); i++ {
		if s[i] != '0' && s[i] != '1' {
			return "", pgCastErr("22P02", "%q is not a valid binary digit", string(s[i]))
		}
	}
	return s, nil
}

// parsePGAbbrevCIDRW7 parses PostgreSQL abbreviated IPv4 CIDR notation such as
// "10/8", "192.168/16", or "192.168.1/24".
func parsePGAbbrevCIDRW7(s string) (netip.Prefix, bool) {
	host, maskStr, ok := strings.Cut(s, "/")
	if !ok || strings.Contains(host, ":") || !pgAllDigits(maskStr, 2) {
		return netip.Prefix{}, false
	}
	parts := strings.Split(host, ".")
	if len(parts) < 1 || len(parts) > 3 {
		return netip.Prefix{}, false
	}
	var octets [4]byte
	for i, p := range parts {
		if !pgAllDigits(p, 3) {
			return netip.Prefix{}, false
		}
		n, err := strconv.Atoi(p)
		if err != nil || n > 255 {
			return netip.Prefix{}, false
		}
		octets[i] = byte(n)
	}
	bits, err := strconv.Atoi(maskStr)
	if err != nil || bits > 32 {
		return netip.Prefix{}, false
	}
	return netip.PrefixFrom(netip.AddrFrom4(octets), bits), true
}

// validRegTypeW7 validates PostgreSQL regtype strings, including multi-word
// built-in SQL type names and trailing array suffixes.
func validRegTypeW7(s string) bool {
	base := s
	for strings.HasSuffix(base, "[]") {
		base = strings.TrimSpace(strings.TrimSuffix(base, "[]"))
	}
	if base == "" {
		return false
	}
	switch strings.ToLower(collapseASCIIWhitespace(base)) {
	case "double precision", "character varying", "bit varying",
		"timestamp with time zone", "timestamp without time zone",
		"time with time zone", "time without time zone":
		return true
	}
	return validRegIdent(base, false)
}

// validatePGBitInputW7 applies strict PostgreSQL bit_in / varbit_in length
// validation for pg_input_is_valid and pg_input_error_info.
func validatePGBitInputW7(s, base string, mods []int) error {
	bits, err := parsePGBitStringW7(s)
	if err != nil {
		return err
	}
	isVar := base == "VARBIT" || base == "BIT VARYING"
	width := -1
	if len(mods) == 1 {
		width = mods[0]
	} else if !isVar {
		width = 1
	}
	if !isVar && len(bits) != width {
		return pgCastErr("22026", "bit string length %d does not match type bit(%d)", len(bits), width)
	}
	if isVar && width > 0 && len(bits) > width {
		return pgCastErr("22001", "bit string too long for type bit varying(%d)", width)
	}
	return nil
}

func pgInputCheckW7(sv Value, base string, mods []int) (Value, bool, error) {
	switch base {
	case "INET", "CIDR", "MACADDR", "MACADDR8", "REGCLASS", "REGTYPE", "MONEY":
		if len(mods) > 0 {
			return Value{}, true, fmt.Errorf("type modifier is not allowed for type %s", strings.ToLower(base))
		}
		_, err := EvalCastValue(sv, base, nil)
		return BoolValue(err == nil), true, nil
	case "BIT", "VARBIT", "BIT VARYING":
		if len(mods) > 1 {
			return Value{}, true, fmt.Errorf("type modifier is not allowed for type %s with %d modifiers", strings.ToLower(base), len(mods))
		}
		if len(mods) == 1 && (mods[0] < 1 || mods[0] > maxBitTypmodW7) {
			return Value{}, true, fmt.Errorf("length for type %s must be between 1 and %d", strings.ToLower(base), maxBitTypmodW7)
		}
		err := validatePGBitInputW7(sv.AsStringUnsafe(), base, mods)
		return BoolValue(err == nil), true, nil
	}
	return Value{}, false, nil
}

// PGIntervalW7 represents a PostgreSQL interval split into exact calendar
// months, calendar days, and microseconds for generate_series stepping.
type PGIntervalW7 struct {
	Months, Days, Micros int64
}

// ParsePGTimestampW7 parses a PostgreSQL timestamp or timestamptz string and
// reports whether the literal carried an explicit timezone indicator.
func ParsePGTimestampW7(raw string) (time.Time, bool, bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return time.Time{}, false, false
	}
	t, ok := parseTimestampValueW6(StringValue(s))
	if !ok {
		return time.Time{}, false, false
	}
	last := s[len(s)-1]
	upper := strings.ToUpper(s)
	hasTZ := last == 'Z' || last == 'z' || strings.HasSuffix(upper, " UTC") || strings.HasSuffix(upper, " GMT")
	if !hasTZ && len(s) > 10 {
		if idx := strings.LastIndexAny(s[10:], "+-"); idx >= 0 {
			hasTZ = pgHasValidTZOffsetSyntax(s[10+idx:])
		}
	}
	return t, hasTZ, true
}

// FormatPGTimestampW7 formats a time.Time in canonical PostgreSQL timestamp
// or timestamptz text form.
func FormatPGTimestampW7(t time.Time, withTZ bool) string {
	t = t.Round(time.Microsecond)
	base := "2006-01-02 15:04:05"
	if t.Nanosecond() != 0 {
		base = "2006-01-02 15:04:05.999999"
	}
	if !withTZ {
		return t.Format(base)
	}
	_, off := t.Zone()
	sign := "+"
	if off < 0 {
		sign, off = "-", -off
	}
	h, m, sec := off/3600, (off%3600)/60, off%60
	if sec != 0 {
		return fmt.Sprintf("%s%s%02d:%02d:%02d", t.Format(base), sign, h, m, sec)
	}
	if m != 0 {
		return fmt.Sprintf("%s%s%02d:%02d", t.Format(base), sign, h, m)
	}
	return fmt.Sprintf("%s%s%02d", t.Format(base), sign, h)
}

// ParsePGIntervalW7 parses a PostgreSQL interval string (SQL-standard or
// ISO-8601) into exact calendar months, days, and microseconds.
func ParsePGIntervalW7(raw string) (PGIntervalW7, error) {
	lower := strings.ToLower(strings.TrimSpace(raw))
	bad := func() error { return pgCastErr("22007", "invalid input syntax for type interval: %q", raw) }
	if lower == "" {
		return PGIntervalW7{}, bad()
	}
	if lower == "infinity" || lower == "-infinity" || lower == "+infinity" {
		return PGIntervalW7{}, pgCastErr("22008", "interval out of range: %q", raw)
	}
	months, days, micros := new(big.Int), new(big.Int), new(big.Rat)
	addUnit := func(val *big.Rat, unit string) {
		if unit == "d" || unit == "day" || unit == "days" || unit == "w" || unit == "week" || unit == "weeks" {
			mult := int64(1)
			if unit[0] == 'w' {
				mult = 7
			}
			dRat := new(big.Rat).Mul(val, new(big.Rat).SetInt64(mult))
			whole := new(big.Int).Quo(dRat.Num(), dRat.Denom())
			days.Add(days, whole)
			if frac := new(big.Rat).Sub(dRat, new(big.Rat).SetInt(whole)); frac.Sign() != 0 {
				micros.Add(micros, frac.Mul(frac, new(big.Rat).SetInt64(86_400_000_000)))
			}
			return
		}
		if scale, mPerUnit := pgIntervalUnitScale(unit); mPerUnit > 0 {
			if mPerUnit > 1 {
				mRat := new(big.Rat).Mul(val, new(big.Rat).SetInt64(mPerUnit))
				months.Add(months, roundRatHalfAwayFromZero(mRat))
			} else {
				whole := new(big.Int).Quo(val.Num(), val.Denom())
				months.Add(months, whole)
				if frac := new(big.Rat).Sub(val, new(big.Rat).SetInt(whole)); frac.Sign() != 0 {
					dRat := new(big.Rat).Mul(frac, new(big.Rat).SetInt64(30))
					wholeDays := new(big.Int).Quo(dRat.Num(), dRat.Denom())
					days.Add(days, wholeDays)
					if fracDays := new(big.Rat).Sub(dRat, new(big.Rat).SetInt(wholeDays)); fracDays.Sign() != 0 {
						micros.Add(micros, fracDays.Mul(fracDays, new(big.Rat).SetInt64(86_400_000_000)))
					}
				}
			}
		} else {
			micros.Add(micros, val.Mul(val, new(big.Rat).SetInt64(scale)))
		}
	}

	negAll := false
	if strings.HasPrefix(lower, "p") || strings.HasPrefix(lower, "-p") || strings.HasPrefix(lower, "+p") {
		if !pgIntervalISORe.MatchString(lower) || !strings.ContainsAny(lower, "0123456789") {
			return PGIntervalW7{}, bad()
		}
		s := lower
		if s[0] == '-' {
			negAll, s = true, s[1:]
		} else if s[0] == '+' {
			s = s[1:]
		}
		isoUnits := map[bool]map[byte]string{
			false: {'y': "year", 'm': "month", 'w': "week", 'd': "day"},
			true:  {'h': "hour", 'm': "minute", 's': "second"},
		}
		inTime := false
		for i := 1; i < len(s); {
			if s[i] == 't' {
				inTime, i = true, i+1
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
				return PGIntervalW7{}, bad()
			}
			val, ok := parseDecimalRatW6(s[start:i])
			unit := isoUnits[inTime][s[i]]
			if !ok || unit == "" {
				return PGIntervalW7{}, bad()
			}
			addUnit(val, unit)
			i++
		}
	} else {
		toks := strings.Fields(strings.ReplaceAll(lower, ",", " "))
		if len(toks) > 0 && toks[0] == "@" {
			toks = toks[1:]
		}
		if len(toks) > 0 && toks[len(toks)-1] == "ago" {
			negAll, toks = true, toks[:len(toks)-1]
		}
		if len(toks) == 0 {
			return PGIntervalW7{}, bad()
		}
		for i := 0; i < len(toks); i++ {
			t := toks[i]
			if pgIntervalClockRe.MatchString(t) {
				us, err := parsePGClockMicros(t)
				if err != nil {
					return PGIntervalW7{}, bad()
				}
				micros.Add(micros, us)
				continue
			}
			numStr, unit := "", ""
			if pgIntervalNumRe.MatchString(t) {
				numStr, unit = t, "seconds"
				if i+1 < len(toks) && pgIntervalUnits[toks[i+1]] {
					unit, i = toks[i+1], i+1
				} else if i+1 < len(toks) {
					return PGIntervalW7{}, bad()
				}
			} else if m := pgIntervalNumUnit.FindStringSubmatch(t); m != nil && pgIntervalUnits[m[2]] {
				numStr, unit = m[1], m[2]
			} else {
				return PGIntervalW7{}, bad()
			}
			val, ok := parseDecimalRatW6(numStr)
			if !ok {
				return PGIntervalW7{}, bad()
			}
			addUnit(val, unit)
		}
	}
	if negAll {
		months.Neg(months)
		days.Neg(days)
		micros.Neg(micros)
	}
	us := roundRatHalfAwayFromZero(micros)
	if !months.IsInt64() || !days.IsInt64() || !us.IsInt64() {
		return PGIntervalW7{}, pgCastErr("22008", "interval out of range: %q", raw)
	}
	return PGIntervalW7{Months: months.Int64(), Days: days.Int64(), Micros: us.Int64()}, nil
}
