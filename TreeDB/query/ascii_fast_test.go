package query

import (
	"context"
	"math"
	"strings"
	"sync"
	"testing"
	"unicode/utf8"

	"github.com/snissn/gomap/TreeDB/collections"
)

func refLeftString(s string, n int64) string {
	if n == 0 || len(s) == 0 {
		return ""
	}
	if n > 0 {
		off := 0
		for rem := n; rem > 0 && off < len(s); rem-- {
			_, sz := utf8.DecodeRuneInString(s[off:])
			off += sz
		}
		return s[:off]
	}
	if n == math.MinInt64 {
		return ""
	}
	end := len(s)
	for rem := -n; rem > 0 && end > 0; rem-- {
		_, sz := utf8.DecodeLastRuneInString(s[:end])
		end -= sz
	}
	return s[:end]
}

func refRightString(s string, n int64) string {
	if n == 0 || len(s) == 0 {
		return ""
	}
	if n > 0 {
		start := len(s)
		for rem := n; rem > 0 && start > 0; rem-- {
			_, sz := utf8.DecodeLastRuneInString(s[:start])
			start -= sz
		}
		return s[start:]
	}
	if n == math.MinInt64 {
		return ""
	}
	start := 0
	for rem := -n; rem > 0 && start < len(s); rem-- {
		_, sz := utf8.DecodeRuneInString(s[start:])
		start += sz
	}
	return s[start:]
}

func refSubstringString(s string, start1, length int64, hasLength bool) string {
	if len(s) == 0 {
		return ""
	}
	if hasLength {
		if length <= 0 {
			return ""
		}
		if start1 < 1 {
			if start1 == math.MinInt64 {
				return ""
			}
			shift := int64(1) - start1
			if shift <= 0 || shift >= length {
				return ""
			}
			length -= shift
			start1 = 1
		}
	} else if start1 < 1 {
		start1 = 1
	}
	startByte := 0
	for i := int64(1); i < start1; i++ {
		if startByte >= len(s) {
			return ""
		}
		_, sz := utf8.DecodeRuneInString(s[startByte:])
		if sz <= 0 {
			sz = 1
		}
		startByte += sz
	}
	if startByte >= len(s) {
		return ""
	}
	if !hasLength {
		return s[startByte:]
	}
	endByte := startByte
	for i := int64(0); i < length && endByte < len(s); i++ {
		_, sz := utf8.DecodeRuneInString(s[endByte:])
		if sz <= 0 {
			sz = 1
		}
		endByte += sz
	}
	return s[startByte:endByte]
}

func TestFastRuneCountAndIsASCII(t *testing.T) {
	// Pure ASCII across all alignments and lengths.
	for n := 0; n <= 72; n++ {
		s := strings.Repeat("a", n)
		b := []byte(s)
		if !isASCIIBytes(b) {
			t.Fatalf("isASCIIBytes(len=%d) = false, want true", n)
		}
		if !isASCIIString(s) {
			t.Fatalf("isASCIIString(len=%d) = false, want true", n)
		}
		if got := fastRuneCountBytes(b); got != n {
			t.Fatalf("fastRuneCountBytes(len=%d) = %d, want %d", n, got, n)
		}
		if got := fastRuneCountString(s); got != n {
			t.Fatalf("fastRuneCountString(len=%d) = %d, want %d", n, got, n)
		}
	}

	// Single non-ASCII byte at every position in a 32-byte buffer.
	for pos := 0; pos < 32; pos++ {
		b := make([]byte, 32)
		for i := range b {
			b[i] = 'x'
		}
		b[pos] = 0x80
		s := string(b)
		if isASCIIBytes(b) {
			t.Fatalf("isASCIIBytes(pos=%d) = true, want false", pos)
		}
		if isASCIIString(s) {
			t.Fatalf("isASCIIString(pos=%d) = true, want false", pos)
		}
		want := utf8.RuneCount(b)
		if got := fastRuneCountBytes(b); got != want {
			t.Fatalf("fastRuneCountBytes(pos=%d) = %d, want %d", pos, got, want)
		}
		if got := fastRuneCountString(s); got != want {
			t.Fatalf("fastRuneCountString(pos=%d) = %d, want %d", pos, got, want)
		}
	}

	// Mixed ASCII + 2/3/4-byte UTF-8 and invalid UTF-8 sequences.
	cases := []string{
		"",
		"hello, world!",
		"https://example.com/path/to/page?foo=bar&baz=1234567890",
		"café",
		"αβγδεζηθ",
		"hello 世界! €100 한국어",
		"emoji: 😀🚀𝄞 end",
		strings.Repeat("ascii-prefix-", 4) + "日本語テスト" + strings.Repeat("-suffix", 3),
		"\x80",
		"\xff",
		"abc\x80def",
		"01234567\xbf01234567",
		"prefix\xc2",             // truncated 2-byte
		"prefix\xe0\xa0",         // truncated 3-byte
		"prefix\xf0\x90\x80",     // truncated 4-byte
		"overlong\xc0\xafok",     // overlong '/'
		"surrogate\xed\xa0\x80x", // UTF-16 surrogate half
		"\xfe\xff\x80\x81\xc2\x00",
	}
	for _, s := range cases {
		b := []byte(s)
		want := utf8.RuneCount(b)
		if got := fastRuneCountBytes(b); got != want {
			t.Fatalf("fastRuneCountBytes(%q) = %d, want %d", s, got, want)
		}
		if got := fastRuneCountString(s); got != want {
			t.Fatalf("fastRuneCountString(%q) = %d, want %d", s, got, want)
		}
	}
}

func TestFastLeftRightSubstringAndAdvance(t *testing.T) {
	inputs := []string{
		"",
		"a",
		"abcdefgh",
		"0123456789abcdef0123456789",
		"café",
		"abαβcd",
		"αβab",
		"abαβ",
		"hello 世界 😀🚀!",
		"0123456789世界abcdefghij",
		"abc\x80def\xffghi",
		"\xc2",
	}
	ns := []int64{
		math.MinInt64, -100, -10, -5, -4, -3, -2, -1,
		0, 1, 2, 3, 4, 5, 8, 9, 10, 16, 100, math.MaxInt64,
	}

	for _, s := range inputs {
		for _, n := range ns {
			if got, want := fastLeftString(s, n), refLeftString(s, n); got != want {
				t.Fatalf("fastLeftString(%q, %d) = %q, want %q", s, n, got, want)
			}
			if got, want := fastRightString(s, n), refRightString(s, n); got != want {
				t.Fatalf("fastRightString(%q, %d) = %q, want %q", s, n, got, want)
			}
		}

		// Test fastSubstringString across start/length combinations.
		starts := []int64{math.MinInt64, -5, -1, 0, 1, 2, 3, 5, 9, 20, 100, math.MaxInt64}
		lengths := []int64{-1, 0, 1, 2, 3, 5, 8, 20, 100, math.MaxInt64}
		for _, st := range starts {
			if got, want := fastSubstringString(s, st, 0, false), refSubstringString(s, st, 0, false); got != want {
				t.Fatalf("fastSubstringString(%q, %d, no-len) = %q, want %q", s, st, got, want)
			}
			for _, ln := range lengths {
				if got, want := fastSubstringString(s, st, ln, true), refSubstringString(s, st, ln, true); got != want {
					t.Fatalf("fastSubstringString(%q, %d, %d) = %q, want %q", s, st, ln, got, want)
				}
			}
		}

		// Test fastAdvanceRunesString matches byte-by-byte rune stepping.
		for _, cnt := range []int64{-1, 0, 1, 2, 3, 8, 12, 50, math.MaxInt64} {
			gotOff, gotOK := fastAdvanceRunesString(s, cnt)
			wantOff, wantOK := 0, true
			for i := int64(0); i < cnt; i++ {
				if wantOff >= len(s) {
					wantOK = false
					break
				}
				_, sz := utf8.DecodeRuneInString(s[wantOff:])
				if sz <= 0 {
					sz = 1
				}
				wantOff += sz
			}
			if gotOK != wantOK || (wantOK && gotOff != wantOff) {
				t.Fatalf("fastAdvanceRunesString(%q, %d) = (%d, %v), want (%d, %v)", s, cnt, gotOff, gotOK, wantOff, wantOK)
			}
		}
	}
}

func TestFastASCIIPrimitives_ConcurrentRace(t *testing.T) {
	samples := []string{
		"",
		"https://example.com/articles/2026/04/performance-tuning?utm_source=test",
		"mixed-ascii-and-utf8-日本語-😀🚀-tail-0123456789",
		"invalid-\x80-\xff-sequence-abcdefgh",
	}
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for iter := 0; iter < 500; iter++ {
				s := samples[(id+iter)%len(samples)]
				b := []byte(s)
				if fastRuneCountBytes(b) != utf8.RuneCount(b) {
					t.Errorf("fastRuneCountBytes mismatch for %q", s)
					return
				}
				if fastRuneCountString(s) != utf8.RuneCountInString(s) {
					t.Errorf("fastRuneCountString mismatch for %q", s)
					return
				}
				if fastLeftString(s, 10) != refLeftString(s, 10) {
					t.Errorf("fastLeftString mismatch for %q", s)
					return
				}
				if fastRightString(s, 10) != refRightString(s, 10) {
					t.Errorf("fastRightString mismatch for %q", s)
					return
				}
				if fastSubstringString(s, 3, 12, true) != refSubstringString(s, 3, 12, true) {
					t.Errorf("fastSubstringString mismatch for %q", s)
					return
				}
			}
		}(g)
	}
	wg.Wait()
}

func TestDictColumnRuneLenMemoAt_AndAccumulateInt64KeyDictLenPart(t *testing.T) {
	dictStrings := []string{
		"",                          // empty string -> runeLen 0 -> cached as 1
		"https://example.com/a",     // 21 ASCII runes
		"café/über",                 // 9 runes (11 bytes)
		"😀🚀𝄞",                       // 3 runes (12 bytes)
		"untouched-entry-never-hit", // remains 0 in cache
		"bad\x80utf8",               // 8 runes (invalid byte counts as 1)
	}
	dictBytes := make([][]byte, len(dictStrings))
	for i, s := range dictStrings {
		dictBytes[i] = []byte(s)
	}

	for _, useBytes := range []bool{true, false} {
		col := collections.ProjectedColumnSlice{
			Kind: collections.ProjectedColumnString,
		}
		if useBytes {
			col.DictBytes = dictBytes
		} else {
			col.Dict = dictStrings
		}
		cache := make([]uint32, len(dictStrings))

		// Access codes 0, 1, 2, 3, 5 repeatedly; leave code 4 untouched.
		accessOrder := []int{0, 1, 2, 3, 5, 0, 1, 2, 3, 5}
		for _, code := range accessOrder {
			got := dictColumnRuneLenMemoAt(&col, code, cache)
			want := int64(utf8.RuneCountInString(dictStrings[code]))
			if got != want {
				t.Fatalf("useBytes=%v code=%d: got %d, want %d", useBytes, code, got, want)
			}
			if cache[code] != uint32(want+1) {
				t.Fatalf("useBytes=%v code=%d: cache=%d, want %d", useBytes, code, cache[code], want+1)
			}
		}
		if cache[4] != 0 {
			t.Fatalf("useBytes=%v: untouched dict code 4 cache=%d, want 0", useBytes, cache[4])
		}
	}

	// End-to-end test of accumulateInt64KeyDictLenPart (Q27 shape: GROUP BY int64Key, AVG(length(dictCol)), COUNT(*)).
	keys := []int64{10, 10, 10, 20, 20, 10}
	codes := []int64{0, 1, 2, 3, 5, 1}
	batch := &collections.ProjectedColumnBatch{
		Rows: len(keys),
		Columns: []collections.ProjectedColumnSlice{
			{
				Kind:   collections.ProjectedColumnInt64,
				Int64s: keys,
			},
			{
				Kind:      collections.ProjectedColumnString,
				DictBytes: dictBytes,
				DictCodes: codes,
			},
		},
	}
	plan := columnarDictEvalPlan{
		keyKind: dictEvalKeyField,
		keySlot: 0,
		aggs: []dictEvalAggSpec{
			{op: AggAvg, kind: dictEvalAggLength, colSlot: 1},
			{op: AggCountStar, kind: dictEvalAggCountStar, colSlot: -1},
		},
		hasLenAgg: true,
	}
	specs := []compiledAggSpec{{op: AggAvg}, {op: AggCountStar}}
	tbl, err := newArenaGroupTable(1, specs, NullSemanticsSQL, NewByteArena(0), NewValueArena(0), 0, nil)
	if err != nil {
		t.Fatalf("newArenaGroupTable: %v", err)
	}
	scratch := &ExecutorScratch{GroupKeys: make([]Value, 1)}

	handled, err := accumulateInt64KeyDictLenPart(context.Background(), batch, plan, false, nil, tbl, scratch)
	if err != nil || !handled {
		t.Fatalf("accumulateInt64KeyDictLenPart: handled=%v err=%v", handled, err)
	}
	// Group 10: codes [0, 1, 2, 1] -> lengths [0, 21, 9, 21] -> sum=51, count=4, avg=12.75
	// Group 20: codes [3, 5]       -> lengths [3, 8]         -> sum=11, count=2, avg=5.5
	gotByKey := make(map[int64][2]float64, len(tbl.entries))
	for i := range tbl.entries {
		k := tbl.entries[i].keys[0].I64
		aggBase := i * 2
		avgVal := tbl.finalizeAgg(&tbl.aggs[aggBase])
		cntVal := tbl.finalizeAgg(&tbl.aggs[aggBase+1])
		gotByKey[k] = [2]float64{avgVal.F64, float64(cntVal.I64)}
	}
	if got := gotByKey[10]; got[0] != 12.75 || got[1] != 4 {
		t.Fatalf("group 10: got avg=%v count=%v, want avg=12.75 count=4", got[0], got[1])
	}
	if got := gotByKey[20]; got[0] != 5.5 || got[1] != 2 {
		t.Fatalf("group 20: got avg=%v count=%v, want avg=5.5 count=2", got[0], got[1])
	}
}

func TestTruncateAndFitFixedCharUTF8Bytes(t *testing.T) {
	if got := string(truncateUTF8Bytes([]byte("abcdefghij"), 5)); got != "abcde" {
		t.Fatalf("truncateUTF8Bytes ASCII = %q, want abcde", got)
	}
	if got := string(truncateUTF8Bytes([]byte("abc"), 10)); got != "abc" {
		t.Fatalf("truncateUTF8Bytes ASCII over = %q, want abc", got)
	}
	if got := string(truncateUTF8Bytes([]byte("αβγδε"), 3)); got != "αβγ" {
		t.Fatalf("truncateUTF8Bytes UTF-8 = %q, want αβγ", got)
	}

	got, err := fitFixedCharUTF8Bytes([]byte("abc"), 6, nil)
	if err != nil || string(got) != "abc   " {
		t.Fatalf("fitFixedCharUTF8Bytes pad ASCII = %q, %v", string(got), err)
	}
	got, err = fitFixedCharUTF8Bytes([]byte("abcdefgh"), 4, nil)
	if err != nil || string(got) != "abcd" {
		t.Fatalf("fitFixedCharUTF8Bytes trunc ASCII = %q, %v", string(got), err)
	}
	got, err = fitFixedCharUTF8Bytes([]byte("abcd日本語"), 4, nil)
	if err != nil || string(got) != "abcd" {
		t.Fatalf("fitFixedCharUTF8Bytes trunc ASCII prefix + UTF-8 tail = %q, %v", string(got), err)
	}
	got, err = fitFixedCharUTF8Bytes([]byte("αβ"), 4, nil)
	if err != nil || string(got) != "αβ  " {
		t.Fatalf("fitFixedCharUTF8Bytes pad UTF-8 = %q, %v", string(got), err)
	}
}

// ============================================================================
// Microbenchmarks
// ============================================================================

var benchIntSink int
var benchInt64Sink int64
var benchStrSink string

func BenchmarkRuneCountBytes_ASCII_96B(b *testing.B) {
	url := []byte("https://www.example.com/products/category/electronics/item-1234567890?ref=search&page=2&sort=asc")
	b.Run("SWAR_fastRuneCountBytes", func(b *testing.B) {
		b.ReportAllocs()
		var sum int
		for i := 0; i < b.N; i++ {
			sum += fastRuneCountBytes(url)
		}
		benchIntSink = sum
	})
	b.Run("stdlib_utf8.RuneCount", func(b *testing.B) {
		b.ReportAllocs()
		var sum int
		for i := 0; i < b.N; i++ {
			sum += utf8.RuneCount(url)
		}
		benchIntSink = sum
	})
}

func BenchmarkRuneCountString_ASCII_96B(b *testing.B) {
	url := "https://www.example.com/products/category/electronics/item-1234567890?ref=search&page=2&sort=asc"
	b.Run("SWAR_fastRuneCountString", func(b *testing.B) {
		b.ReportAllocs()
		var sum int
		for i := 0; i < b.N; i++ {
			sum += fastRuneCountString(url)
		}
		benchIntSink = sum
	})
	b.Run("stdlib_utf8.RuneCountInString", func(b *testing.B) {
		b.ReportAllocs()
		var sum int
		for i := 0; i < b.N; i++ {
			sum += utf8.RuneCountInString(url)
		}
		benchIntSink = sum
	})
}

func BenchmarkSubstringAndLeft_ASCII(b *testing.B) {
	url := "https://www.example.com/products/category/electronics/item-1234567890?ref=search&page=2&sort=asc"
	b.Run("fastSubstringString_ASCII", func(b *testing.B) {
		b.ReportAllocs()
		var s string
		for i := 0; i < b.N; i++ {
			s = fastSubstringString(url, 9, 32, true)
		}
		benchStrSink = s
	})
	b.Run("runeSliceSubstring_Baseline", func(b *testing.B) {
		b.ReportAllocs()
		var s string
		for i := 0; i < b.N; i++ {
			rs := []rune(url)
			s = string(rs[8:40])
		}
		benchStrSink = s
	})
	b.Run("fastLeftString_ASCII", func(b *testing.B) {
		b.ReportAllocs()
		var s string
		for i := 0; i < b.N; i++ {
			s = fastLeftString(url, 32)
		}
		benchStrSink = s
	})
	b.Run("refLeftString_DecodeRune", func(b *testing.B) {
		b.ReportAllocs()
		var s string
		for i := 0; i < b.N; i++ {
			s = refLeftString(url, 32)
		}
		benchStrSink = s
	})
}

func BenchmarkDictLenMemo_RepeatedCodes(b *testing.B) {
	const dictSize = 1024
	const numRows = 65536
	dictBytes := make([][]byte, dictSize)
	for i := 0; i < dictSize; i++ {
		dictBytes[i] = []byte("https://example.com/path/segment/page-" + strings.Repeat("x", i%64))
	}
	codes := make([]int64, numRows)
	for i := range codes {
		codes[i] = int64(i % dictSize)
	}
	col := collections.ProjectedColumnSlice{
		Kind:      collections.ProjectedColumnString,
		DictBytes: dictBytes,
		DictCodes: codes,
	}

	b.Run("Memoized_Uint32Plus1_SWAR", func(b *testing.B) {
		b.ReportAllocs()
		var sum int64
		for i := 0; i < b.N; i++ {
			cache := make([]uint32, dictSize)
			var partSum int64
			for _, c := range codes {
				partSum += dictColumnRuneLenMemoAt(&col, int(c), cache)
			}
			sum += partSum
		}
		benchInt64Sink = sum
	})

	b.Run("Unmemoized_StdlibRuneCount", func(b *testing.B) {
		b.ReportAllocs()
		var sum int64
		for i := 0; i < b.N; i++ {
			var partSum int64
			for _, c := range codes {
				partSum += int64(utf8.RuneCount(dictBytes[c]))
			}
			sum += partSum
		}
		benchInt64Sink = sum
	})
}
