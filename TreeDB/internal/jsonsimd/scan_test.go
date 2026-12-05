package jsonsimd

import (
	"fmt"
	"math/rand"
	"testing"
)

func TestScanStringEndEdgeCases(t *testing.T) {
	if got := ScanStringEnd(nil, 0); got != 0 {
		t.Fatalf("nil start=0: got %d want 0", got)
	}
	if got := ScanStringEnd([]byte{}, 0); got != 0 {
		t.Fatalf("empty start=0: got %d want 0", got)
	}
	if got := ScanStringEnd([]byte("abc\""), -5); got != 3 {
		t.Fatalf("negative start: got %d want 3", got)
	}
	if got := ScanStringEnd([]byte("abc\""), 4); got != 4 {
		t.Fatalf("start==len: got %d want 4", got)
	}
	if got := ScanStringEnd([]byte("abc\""), 100); got != 4 {
		t.Fatalf("start>len: got %d want 4", got)
	}
}

func TestScanStringEndAllByteValuesAndAlignments(t *testing.T) {
	// Test every byte value 0x00..0xFF at every position within a 96-byte buffer
	// and across all start alignments 0..31.
	base := make([]byte, 128)
	for i := range base {
		base[i] = 'a'
	}
	for bVal := 0; bVal < 256; bVal++ {
		c := byte(bVal)
		wantStop := c == '"' || c == '\\' || c < 0x20
		for align := 0; align < 32; align++ {
			for pos := align; pos < align+65 && pos < len(base); pos++ {
				base[pos] = c
				got := ScanStringEnd(base, align)
				want := len(base)
				if wantStop {
					want = pos
				}
				if got != want {
					t.Fatalf("byte=0x%02x align=%d pos=%d: got=%d want=%d", c, align, pos, got, want)
				}
				base[pos] = 'a'
			}
		}
	}
}

func TestScanStringEndDifferential(t *testing.T) {
	// 1. All lengths 0..512 + larger sizes up to 4096 with UTF-8 multi-byte bytes (0x80..0xFF),
	//    escapes, quotes, and control chars at every interesting boundary.
	lengths := make([]int, 0, 560)
	for n := 0; n <= 512; n++ {
		lengths = append(lengths, n)
	}
	for _, n := range []int{513, 767, 768, 1023, 1024, 1025, 2047, 2048, 2049, 4095, 4096} {
		lengths = append(lengths, n)
	}

	rng := rand.New(rand.NewSource(6381))
	for _, n := range lengths {
		buf := make([]byte, n)
		// Fill with valid non-stopping bytes including 0x20, 0x21, 0x23..0x5B, 0x5D..0xFF (UTF-8 high bytes!).
		for i := range buf {
			for {
				v := byte(rng.Intn(256))
				if v != '"' && v != '\\' && v >= 0x20 {
					buf[i] = v
					break
				}
			}
		}

		// Case A: no stop byte at all.
		for _, start := range []int{0, 1, 7, 15, 16, 17, 31, 32, 33} {
			if start > n {
				continue
			}
			got := ScanStringEnd(buf, start)
			want := scanStringEndScalar(buf, start)
			if got != want {
				t.Fatalf("no-stop len=%d start=%d: got=%d want=%d", n, start, got, want)
			}
		}

		// Case B: single stop byte at start, mid, end, and near 16/32 boundaries.
		if n > 0 {
			stopBytes := []byte{'"', '\\', 0x00, 0x01, 0x0A, 0x0D, 0x1F}
			positions := []int{0, n / 2, n - 1}
			if n > 16 {
				positions = append(positions, 15, 16, 17)
			}
			if n > 32 {
				positions = append(positions, 31, 32, 33)
			}
			for _, pos := range positions {
				if pos >= n {
					continue
				}
				orig := buf[pos]
				for _, sb := range stopBytes {
					buf[pos] = sb
					for _, start := range []int{0, 1, 15, 16, 31} {
						if start > n {
							continue
						}
						got := ScanStringEnd(buf, start)
						want := scanStringEndScalar(buf, start)
						if got != want {
							t.Fatalf("stop=0x%02x len=%d pos=%d start=%d: got=%d want=%d", sb, n, pos, start, got, want)
						}
					}
				}
				buf[pos] = orig
			}
		}
	}

	// 2. Random fuzz with multiple stop bytes and UTF-8 strings.
	for iter := 0; iter < 5000; iter++ {
		n := rng.Intn(512)
		buf := make([]byte, n)
		for i := range buf {
			buf[i] = byte(rng.Intn(256))
		}
		start := 0
		if n > 0 {
			start = rng.Intn(n)
		}
		got := ScanStringEnd(buf, start)
		want := scanStringEndScalar(buf, start)
		if got != want {
			t.Fatalf("fuzz iter=%d len=%d start=%d: got=%d want=%d", iter, n, start, got, want)
		}
	}
}

func BenchmarkScanStringEnd(b *testing.B) {
	for _, size := range []int{8, 24, 64, 256, 1024, 4096} {
		buf := make([]byte, size+1)
		for i := 0; i < size; i++ {
			buf[i] = byte('a' + (i % 26))
		}
		buf[size] = '"'

		b.Run(fmt.Sprintf("simd/len=%d", size), func(b *testing.B) {
			b.SetBytes(int64(size + 1))
			var sink int
			for i := 0; i < b.N; i++ {
				sink = ScanStringEnd(buf, 0)
			}
			if sink != size {
				b.Fatalf("got %d want %d", sink, size)
			}
		})

		b.Run(fmt.Sprintf("scalar/len=%d", size), func(b *testing.B) {
			b.SetBytes(int64(size + 1))
			var sink int
			for i := 0; i < b.N; i++ {
				sink = scanStringEndScalar(buf, 0)
			}
			if sink != size {
				b.Fatalf("got %d want %d", sink, size)
			}
		})
	}
}
