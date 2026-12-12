package memtable

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/rand"
	"slices"
	"testing"
)

func TestAppendOnlyRadixSortEquivalence(t *testing.T) {
	rng := rand.New(rand.NewSource(12345))

	t.Run("u64_random_and_small_prefix", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			n    int
			mask uint64
		}{
			{"small_30", 30, ^uint64(0)},
			{"medium_200", 200, ^uint64(0)},
			{"large_random_4096", 4096, ^uint64(0)},
			{"large_small_range_4096", 4096, 0x0000000000ffffff},
			{"all_equal_512", 512, 0},
		} {
			t.Run(tc.name, func(t *testing.T) {
				got := make([]appendOnlySortItem64, tc.n)
				want := make([]appendOnlySortItem64, tc.n)
				for i := 0; i < tc.n; i++ {
					k := rng.Uint64() & tc.mask
					got[i] = appendOnlySortItem64{key: k, idx: i}
					want[i] = got[i]
				}
				sortAppendOnlySortItems64(got)
				slices.SortFunc(want, func(a, b appendOnlySortItem64) int {
					if a.key < b.key {
						return -1
					}
					if a.key > b.key {
						return 1
					}
					return 0
				})
				for i := range want {
					if got[i].key != want[i].key {
						t.Fatalf("idx %d: got=%x want=%x", i, got[i].key, want[i].key)
					}
				}
			})
		}
	})

	t.Run("bytes_variable_and_prefixed", func(t *testing.T) {
		const n = 4096
		got := make([]appendOnlySortItem, n)
		want := make([]appendOnlySortItem, n)
		for i := 0; i < n; i++ {
			var k []byte
			switch i % 4 {
			case 0:
				k = []byte(fmt.Sprintf("shared/prefix/tenant-01/key-%08d", rng.Intn(100000)))
			case 1:
				k = []byte(fmt.Sprintf("shared/prefix/tenant-01/key-%04d", rng.Intn(100)))
			case 2:
				var b [8]byte
				binary.BigEndian.PutUint64(b[:], rng.Uint64())
				k = b[:]
			default:
				k = []byte{}
			}
			got[i] = appendOnlySortItem{key: k, idx: i}
			want[i] = got[i]
		}
		sortAppendOnlySortItems(got)
		slices.SortFunc(want, func(a, b appendOnlySortItem) int {
			return bytes.Compare(a.key, b.key)
		})
		for i := range want {
			if !bytes.Equal(got[i].key, want[i].key) {
				t.Fatalf("idx %d: got=%q want=%q", i, got[i].key, want[i].key)
			}
		}
	})
}

func BenchmarkAppendOnlyRadixVsPdqSort64K(b *testing.B) {
	const n = 65536
	rng := rand.New(rand.NewSource(7))
	base64 := make([]appendOnlySortItem64, n)
	baseBytes := make([]appendOnlySortItem, n)
	for i := 0; i < n; i++ {
		k := rng.Uint64()
		base64[i] = appendOnlySortItem64{key: k, idx: i}
		var kb [8]byte
		binary.BigEndian.PutUint64(kb[:], k)
		baseBytes[i] = appendOnlySortItem{key: kb[:], idx: i}
	}

	b.Run("pdqsort_bytes_8B", func(b *testing.B) {
		work := make([]appendOnlySortItem, n)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			copy(work, baseBytes)
			slices.SortFunc(work, func(a, b appendOnlySortItem) int {
				return bytes.Compare(a.key, b.key)
			})
		}
	})
	b.Run("radix_u64", func(b *testing.B) {
		work := make([]appendOnlySortItem64, n)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			copy(work, base64)
			sortAppendOnlySortItems64(work)
		}
	})
	b.Run("radix_bytes_8B", func(b *testing.B) {
		work := make([]appendOnlySortItem, n)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			copy(work, baseBytes)
			sortAppendOnlySortItems(work)
		}
	})
}
