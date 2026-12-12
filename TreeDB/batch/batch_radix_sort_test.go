package batch

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/rand"
	"sort"
	"testing"
)

func TestSortAndCompactBatchEntriesStableEquivalence(t *testing.T) {
	rng := rand.New(rand.NewSource(7362))
	cases := []struct {
		name string
		gen  func() []Entry
	}{
		{
			name: "small_with_duplicates",
			gen: func() []Entry {
				return []Entry{
					{Type: OpPut, Key: []byte("b"), Value: []byte("1")},
					{Type: OpPut, Key: []byte("a"), Value: []byte("2")},
					{Type: OpPut, Key: []byte("b"), Value: []byte("3")},
					{Type: OpDelete, Key: []byte("a")},
					{Type: OpPut, Key: []byte(""), Value: []byte("empty")},
					{Type: OpPut, Key: []byte(""), Value: []byte("empty2")},
				}
			},
		},
		{
			name: "random_8b_with_heavy_overwrites",
			gen: func() []Entry {
				out := make([]Entry, 4096)
				for i := range out {
					var k [8]byte
					binary.BigEndian.PutUint64(k[:], uint64(rng.Intn(1024)))
					out[i] = Entry{
						Type:  OpPut,
						Key:   append([]byte(nil), k[:]...),
						Value: []byte(fmt.Sprintf("v-%06d", i)),
					}
				}
				return out
			},
		},
		{
			name: "deep_shared_prefix_depth_guard",
			gen: func() []Entry {
				prefix := bytes.Repeat([]byte{'p'}, 72)
				out := make([]Entry, 256)
				for i := range out {
					k := make([]byte, 80)
					copy(k, prefix)
					binary.BigEndian.PutUint64(k[72:], uint64(rng.Intn(64)))
					out[i] = Entry{
						Type:  OpPut,
						Key:   k,
						Value: []byte(fmt.Sprintf("d-%04d", i)),
					}
				}
				return out
			},
		},
		{
			name: "variable_lengths_and_prefix_keys",
			gen: func() []Entry {
				out := make([]Entry, 2048)
				for i := range out {
					n := rng.Intn(12)
					k := make([]byte, n)
					for j := range k {
						k[j] = byte(rng.Intn(4))
					}
					out[i] = Entry{
						Type:  OpPut,
						Key:   k,
						Value: []byte(fmt.Sprintf("var-%05d", i)),
					}
				}
				return out
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			in := tc.gen()
			want := append([]Entry(nil), in...)
			sort.SliceStable(want, func(i, j int) bool {
				return bytes.Compare(want[i].Key, want[j].Key) < 0
			})
			wantComp := want[:0]
			for i := 0; i < len(want); i++ {
				if i+1 < len(want) && bytes.Equal(want[i].Key, want[i+1].Key) {
					continue
				}
				wantComp = append(wantComp, want[i])
			}

			got := sortAndCompactBatchEntriesStable(append([]Entry(nil), in...))
			if len(got) != len(wantComp) {
				t.Fatalf("len mismatch: got=%d want=%d", len(got), len(wantComp))
			}
			for i := range wantComp {
				if got[i].Type != wantComp[i].Type || !bytes.Equal(got[i].Key, wantComp[i].Key) || !bytes.Equal(got[i].Value, wantComp[i].Value) {
					t.Fatalf("entry %d mismatch: got=(%v,%x,%s) want=(%v,%x,%s)", i, got[i].Type, got[i].Key, got[i].Value, wantComp[i].Type, wantComp[i].Key, wantComp[i].Value)
				}
			}
		})
	}
}

func BenchmarkBatchSortedEntriesRandom(b *testing.B) {
	for _, n := range []int{1000, 16000} {
		rng := rand.New(rand.NewSource(42))
		base := make([]Entry, n)
		for i := range base {
			var k [8]byte
			binary.BigEndian.PutUint64(k[:], rng.Uint64())
			base[i] = Entry{
				Type:  OpPut,
				Key:   append([]byte(nil), k[:]...),
				Value: []byte("value-0123456789abcdef"),
			}
		}
		work := make([]Entry, n)

		b.Run(fmt.Sprintf("sort_slice_stable_%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				copy(work, base)
				sort.SliceStable(work, func(a, c int) bool {
					return bytes.Compare(work[a].Key, work[c].Key) < 0
				})
				out := work[:0]
				for j := 0; j < len(work); j++ {
					if j+1 < len(work) && bytes.Equal(work[j].Key, work[j+1].Key) {
						continue
					}
					out = append(out, work[j])
				}
				_ = out
			}
		})
		b.Run(fmt.Sprintf("radix_stable_%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				copy(work, base)
				_ = sortAndCompactBatchEntriesStable(work)
			}
		})
	}
}
