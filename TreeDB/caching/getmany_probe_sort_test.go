package caching

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/rand"
	"sort"
	"testing"
)

func TestSortGetManyProbeRefsEquivalence(t *testing.T) {
	rng := rand.New(rand.NewSource(7364))
	for _, tc := range []struct {
		name       string
		n          int
		shardCount int
	}{
		{"small_single_shard", 16, 1},
		{"medium_16_shards", 1024, 16},
		{"large_16_shards_radix", 4096, 16},
		{"large_single_shard_radix", 2048, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := make([]getManyProbeRef, tc.n)
			for i := range in {
				var k [8]byte
				binary.BigEndian.PutUint64(k[:], uint64(rng.Intn(tc.n/2+1)))
				in[i] = getManyProbeRef{
					key:   append([]byte(nil), k[:]...),
					idx:   i,
					shard: rng.Intn(tc.shardCount),
				}
			}
			want := append([]getManyProbeRef(nil), in...)
			sort.Slice(want, func(i, j int) bool {
				if want[i].shard != want[j].shard {
					return want[i].shard < want[j].shard
				}
				return bytes.Compare(want[i].key, want[j].key) < 0
			})

			got := append([]getManyProbeRef(nil), in...)
			tmp := make([]getManyProbeRef, len(got))
			sortGetManyProbeRefs(got, tmp, tc.shardCount)
			for i := range want {
				if got[i].shard != want[i].shard || !bytes.Equal(got[i].key, want[i].key) {
					t.Fatalf("mismatch at %d: got=(sh=%d key=%x) want=(sh=%d key=%x)", i, got[i].shard, got[i].key, want[i].shard, want[i].key)
				}
			}
		})
	}
}

func BenchmarkSortGetManyProbeRefs(b *testing.B) {
	for _, n := range []int{256, 2048, 8192} {
		rng := rand.New(rand.NewSource(42))
		base := make([]getManyProbeRef, n)
		for i := range base {
			var k [8]byte
			binary.BigEndian.PutUint64(k[:], rng.Uint64())
			base[i] = getManyProbeRef{
				key:   append([]byte(nil), k[:]...),
				idx:   i,
				shard: int(k[0] & 15),
			}
		}
		work := make([]getManyProbeRef, n)
		tmp := make([]getManyProbeRef, n)

		b.Run(fmt.Sprintf("sort_slice_%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				copy(work, base)
				sort.Slice(work, func(a, c int) bool {
					if work[a].shard != work[c].shard {
						return work[a].shard < work[c].shard
					}
					return bytes.Compare(work[a].key, work[c].key) < 0
				})
			}
		})
		b.Run(fmt.Sprintf("bucket_radix_%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				copy(work, base)
				sortGetManyProbeRefs(work, tmp, 16)
			}
		})
	}
}
