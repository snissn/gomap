package query

import (
	"encoding/binary"
	"math"
	"unicode/utf8"
	"unsafe"
)

const swarHighBitMask = uint64(0x8080808080808080)

// isASCIIBytes reports whether every byte in b is < utf8.RuneSelf (0x80)
// using an 8-byte SWAR scan.
func isASCIIBytes(b []byte) bool {
	n := len(b)
	i := 0
	for ; i+8 <= n; i += 8 {
		if binary.LittleEndian.Uint64(b[i:i+8])&swarHighBitMask != 0 {
			return false
		}
	}
	for ; i < n; i++ {
		if b[i] >= utf8.RuneSelf {
			return false
		}
	}
	return true
}

// isASCIIString reports whether every byte in s is < utf8.RuneSelf (0x80)
// without allocating.
func isASCIIString(s string) bool {
	if len(s) == 0 {
		return true
	}
	return isASCIIBytes(unsafe.Slice(unsafe.StringData(s), len(s)))
}

// fastRuneCountBytes returns the exact same rune count as utf8.RuneCount(b),
// using an 8-byte SWAR ASCII fast-path and falling back to utf8.RuneCount
// only when a non-ASCII byte (>= 0x80) is encountered.
func fastRuneCountBytes(b []byte) int {
	n := len(b)
	i := 0
	for ; i+8 <= n; i += 8 {
		if binary.LittleEndian.Uint64(b[i:i+8])&swarHighBitMask != 0 {
			return i + utf8.RuneCount(b[i:])
		}
	}
	for ; i < n; i++ {
		if b[i] >= utf8.RuneSelf {
			return i + utf8.RuneCount(b[i:])
		}
	}
	return n
}

// fastRuneCountString returns the exact same rune count as
// utf8.RuneCountInString(s), using an 8-byte SWAR ASCII fast-path without
// allocating.
func fastRuneCountString(s string) int {
	if len(s) == 0 {
		return 0
	}
	return fastRuneCountBytes(unsafe.Slice(unsafe.StringData(s), len(s)))
}

// fastLeftString evaluates SQL LEFT(s, n) without allocating []rune.
// For pure-ASCII slices it uses direct byte slicing; for multi-byte UTF-8
// it preserves exact rune semantics.
func fastLeftString(s string, n int64) string {
	if n == 0 || len(s) == 0 {
		return ""
	}
	if n > 0 {
		if n >= int64(len(s)) {
			return s
		}
		k := int(n)
		if isASCIIString(s[:k]) {
			return s[:k]
		}
		off := 0
		for rem := n; rem > 0 && off < len(s); rem-- {
			_, sz := utf8.DecodeRuneInString(s[off:])
			off += sz
		}
		return s[:off]
	}
	// Negative n: all but the last |n| characters.
	if n == math.MinInt64 || -n >= int64(len(s)) {
		return ""
	}
	k := int(-n)
	if isASCIIString(s[len(s)-k:]) {
		return s[:len(s)-k]
	}
	end := len(s)
	for rem := -n; rem > 0 && end > 0; rem-- {
		_, sz := utf8.DecodeLastRuneInString(s[:end])
		end -= sz
	}
	return s[:end]
}

// fastRightString evaluates SQL RIGHT(s, n) without allocating []rune.
// For pure-ASCII slices it uses direct byte slicing; for multi-byte UTF-8
// it preserves exact rune semantics.
func fastRightString(s string, n int64) string {
	if n == 0 || len(s) == 0 {
		return ""
	}
	if n > 0 {
		if n >= int64(len(s)) {
			return s
		}
		k := int(n)
		if isASCIIString(s[len(s)-k:]) {
			return s[len(s)-k:]
		}
		start := len(s)
		for rem := n; rem > 0 && start > 0; rem-- {
			_, sz := utf8.DecodeLastRuneInString(s[:start])
			start -= sz
		}
		return s[start:]
	}
	// Negative n: all but the first |n| characters.
	if n == math.MinInt64 || -n >= int64(len(s)) {
		return ""
	}
	k := int(-n)
	if isASCIIString(s[:k]) {
		return s[k:]
	}
	start := 0
	for rem := -n; rem > 0 && start < len(s); rem-- {
		_, sz := utf8.DecodeRuneInString(s[start:])
		start += sz
	}
	return s[start:]
}

// fastAdvanceRunesString advances count runes from the start of s and returns
// the resulting byte offset. Returns (len(s), false) if s has fewer than count
// runes. Uses direct byte indexing when the prefix is pure ASCII.
func fastAdvanceRunesString(s string, count int64) (int, bool) {
	if count <= 0 {
		return 0, true
	}
	if count > int64(len(s)) {
		return len(s), false
	}
	k := int(count)
	if isASCIIString(s[:k]) {
		return k, true
	}
	off := 0
	for i := int64(0); i < count; i++ {
		if off >= len(s) {
			return len(s), false
		}
		_, sz := utf8.DecodeRuneInString(s[off:])
		if sz <= 0 {
			sz = 1
		}
		off += sz
	}
	return off, true
}

// fastSubstringString evaluates 1-based SQL SUBSTRING(s, start [, length])
// without allocating []rune. When the touched range of s is pure ASCII it
// uses direct byte slicing; otherwise it preserves exact UTF-8 rune semantics.
// When hasLength is false, length is ignored and the slice extends to the end
// of s.
func fastSubstringString(s string, start1 int64, length int64, hasLength bool) string {
	if len(s) == 0 {
		return ""
	}
	if hasLength {
		if length <= 0 {
			return ""
		}
		if start1 < 1 {
			// SQL standard / PostgreSQL: positions < 1 consume length before index 1.
			// Avoid overflow when start1 is very negative (e.g. math.MinInt64).
			shift := int64(1) - start1
			if start1 == math.MinInt64 || shift <= 0 || shift >= length {
				return ""
			}
			length -= shift
			start1 = 1
		}
	} else if start1 < 1 {
		start1 = 1
	}

	skip := start1 - 1
	startByte, ok := fastAdvanceRunesString(s, skip)
	if !ok || startByte >= len(s) {
		return ""
	}
	rem := s[startByte:]
	if !hasLength || length >= int64(len(rem)) {
		return rem
	}
	k := int(length)
	if isASCIIString(rem[:k]) {
		return rem[:k]
	}
	endByte := 0
	for i := int64(0); i < length && endByte < len(rem); i++ {
		_, sz := utf8.DecodeRuneInString(rem[endByte:])
		if sz <= 0 {
			sz = 1
		}
		endByte += sz
	}
	return rem[:endByte]
}
