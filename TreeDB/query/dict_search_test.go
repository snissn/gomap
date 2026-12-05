package query

import (
	"bytes"
	"fmt"
	"testing"
)

func buildTestDictArena(entries []string) ([]byte, []uint32, [][]byte) {
	var arena []byte
	offsets := make([]uint32, len(entries)+1)
	dictBytes := make([][]byte, len(entries))
	for i, s := range entries {
		start := len(arena)
		offsets[i] = uint32(start)
		arena = append(arena, s...)
		if len(s) > 0 {
			dictBytes[i] = arena[start:len(arena)]
		}
	}
	offsets[len(entries)] = uint32(len(arena))
	return arena, offsets, dictBytes
}

func TestDictSearchContiguousExactness(t *testing.T) {
	// Include tricky boundary-straddling adjacent entries ("abgoog" + "le_google"),
	// empty entries, repeated matches within one entry, and long needles (>=8 bytes).
	entries := []string{
		"",
		"https://example.com/abgoog",
		"le_not_a_match",
		"le_google_real_match",
		"",
		"https://www.google.com/search?q=treedb",
		"https://yandex.ru/search/?text=clickbench",
		"http://news.ycombinator.com/item?id=12345",
		"https://bing.com/search?q=go",
		"https://www.google.com/maps/google/extra",
		`C:\temp\daily_report.txt`,
		"plain_no_match_at_all",
	}
	arena, offsets, dictBytes := buildTestDictArena(entries)

	// 1. Single fixed substring (both short <8 bytes and long >=8 bytes BMH, positive & negated).
	needles := []string{"google", "yandex.ru/search", "nonexistent_long_needle", "le_", "http"}
	for _, needle := range needles {
		for _, neg := range []bool{false, true} {
			nb := []byte(needle)
			got := make([]uint8, len(entries))
			evalDictContainsContiguous(arena, offsets, nb, neg, nil, got)
			for i, b := range dictBytes {
				want := bytes.Contains(b, nb)
				if neg {
					want = !want
				}
				if (got[i] != 0) != want {
					t.Fatalf("needle=%q neg=%v entry[%d]=%q: got=%v want=%v", needle, neg, i, entries[i], got[i] != 0, want)
				}
			}
		}
	}

	// 2. Multi-segment LIKE with longest-literal prefilter (including literal backslashes).
	patterns := []string{"%https%google%search%", "%http%search%?%", "%yandex%clickbench%", `%C:\temp%report%`}
	for _, pat := range patterns {
		pb := []byte(pat)
		lit := extractLongestLikeLiteral(pb)
		if len(lit) < 2 {
			t.Fatalf("expected literal >= 2 bytes from %q, got %q", pat, string(lit))
		}
		got := make([]uint8, len(entries))
		evalDictContainsContiguous(arena, offsets, lit, false, func(b []byte) bool {
			return matchSQLLike(b, pb, false)
		}, got)
		for i, b := range dictBytes {
			want := matchSQLLike(b, pb, false)
			if (got[i] != 0) != want {
				t.Fatalf("pattern=%q entry[%d]=%q: got=%v want=%v", pat, i, entries[i], got[i] != 0, want)
			}
		}
	}

	// 3. Multi-literal matcher (both SIMD union and Aho-Corasick paths).
	multiNeedles := [][]byte{[]byte("google"), []byte("yandex"), []byte("bing.com")}
	ac := compileAhoCorasick(multiNeedles)
	for _, neg := range []bool{false, true} {
		got := make([]uint8, len(entries))
		evalDictMultiLikeContiguous(arena, offsets, multiNeedles, ac, neg, got)
		for i, b := range dictBytes {
			want := false
			for _, n := range multiNeedles {
				if bytes.Contains(b, n) {
					want = true
					break
				}
			}
			if neg {
				want = !want
			}
			if (got[i] != 0) != want {
				t.Fatalf("AC neg=%v entry[%d]=%q: got=%v want=%v", neg, i, entries[i], got[i] != 0, want)
			}
		}
	}
}

func buildClickBenchURLDict(n int) ([]byte, []uint32, [][]byte) {
	entries := make([]string, n)
	hosts := []string{
		"https://shop.example.org/catalog/item/",
		"http://news.portal.net/articles/2013/07/",
		"https://static.cdn.invalid/assets/js/bundle-",
		"http://forum.community.test/threads/view?id=",
		"https://blog.developer.io/posts/performance-",
	}
	for i := 0; i < n; i++ {
		switch {
		case i%500 == 0:
			entries[i] = fmt.Sprintf("https://www.google.com/search?q=analytics+query+%d&hl=en", i)
		case i%700 == 0:
			entries[i] = fmt.Sprintf("https://yandex.ru/search/?text=clickbench+%d&lr=213", i)
		case i%1100 == 0:
			entries[i] = fmt.Sprintf("https://www.bing.com/search?q=embedded+db+%d", i)
		default:
			entries[i] = fmt.Sprintf("%s%08d/page.html?ref=nav&v=%d", hosts[i%len(hosts)], i, i%97)
		}
	}
	return buildTestDictArena(entries)
}

func BenchmarkDictLikeContiguousVsPerEntry(b *testing.B) {
	const dictSize = 40000
	arena, offsets, dictBytes := buildClickBenchURLDict(dictSize)
	lut := make([]uint8, dictSize)

	// 1. Single short literal ('%google%', 0.2% match rate)
	needleShort := []byte("google")
	b.Run("PerEntry_Contains_google", func(b *testing.B) {
		b.SetBytes(int64(len(arena)))
		for i := 0; i < b.N; i++ {
			for code, e := range dictBytes {
				if bytes.Contains(e, needleShort) {
					lut[code] = 1
				} else {
					lut[code] = 0
				}
			}
		}
	})
	b.Run("Contiguous_SIMD_google", func(b *testing.B) {
		b.SetBytes(int64(len(arena)))
		for i := 0; i < b.N; i++ {
			evalDictContainsContiguous(arena, offsets, needleShort, false, nil, lut)
		}
	})

	// 2. Single long literal ('%yandex.ru/search%', 16 bytes)
	needleLong := []byte("yandex.ru/search")
	b.Run("PerEntry_Contains_long16", func(b *testing.B) {
		b.SetBytes(int64(len(arena)))
		for i := 0; i < b.N; i++ {
			for code, e := range dictBytes {
				if bytes.Contains(e, needleLong) {
					lut[code] = 1
				} else {
					lut[code] = 0
				}
			}
		}
	})
	b.Run("Contiguous_SIMD_long16", func(b *testing.B) {
		b.SetBytes(int64(len(arena)))
		for i := 0; i < b.N; i++ {
			evalDictContainsContiguous(arena, offsets, needleLong, false, nil, lut)
		}
	})

	// 3. Multi-segment LIKE ('%https%google%search%')
	pat := []byte("%https%google%search%")
	lit := extractLongestLikeLiteral(pat)
	b.Run("PerEntry_MatchSQLLike_MultiSeg", func(b *testing.B) {
		b.SetBytes(int64(len(arena)))
		for i := 0; i < b.N; i++ {
			for code, e := range dictBytes {
				if matchSQLLike(e, pat, false) {
					lut[code] = 1
				} else {
					lut[code] = 0
				}
			}
		}
	})
	b.Run("Contiguous_Prefilter_MultiSeg", func(b *testing.B) {
		b.SetBytes(int64(len(arena)))
		for i := 0; i < b.N; i++ {
			evalDictContainsContiguous(arena, offsets, lit, false, func(e []byte) bool {
				return matchSQLLike(e, pat, false)
			}, lut)
		}
	})

	// 4. Multi-literal OR ('%google%' OR '%yandex%' OR '%bing%' OR '%yahoo%')
	multi := [][]byte{[]byte("google"), []byte("yandex"), []byte("bing.com"), []byte("yahoo.com")}
	b.Run("PerEntry_MultiOr_4Needles", func(b *testing.B) {
		b.SetBytes(int64(len(arena)))
		for i := 0; i < b.N; i++ {
			for code, e := range dictBytes {
				m := false
				for _, n := range multi {
					if bytes.Contains(e, n) {
						m = true
						break
					}
				}
				if m {
					lut[code] = 1
				} else {
					lut[code] = 0
				}
			}
		}
	})
	b.Run("Contiguous_SIMDUnion_4Needles", func(b *testing.B) {
		b.SetBytes(int64(len(arena)))
		for i := 0; i < b.N; i++ {
			evalDictMultiLikeContiguous(arena, offsets, multi, nil, false, lut)
		}
	})
}
