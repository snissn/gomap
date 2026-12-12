package tree

import (
	"fmt"
	"math/rand"
	"testing"

	"github.com/snissn/gomap/TreeDB/page"
)

func TestGetManyGroupTableEpochAndEquivalence(t *testing.T) {
	rng := rand.New(rand.NewSource(7374))
	s := getGetManyScratch(256)
	defer putGetManyScratch(s)

	for round := 0; round < 5; round++ {
		if round > 0 {
			putGetManyScratch(s)
			s = getGetManyScratch(256)
		}
		want := make(map[page.ChildRef]int, 128)
		for i := 0; i < 256; i++ {
			var ref page.ChildRef
			if i&1 == 0 {
				ref = page.LeafLogChildRef(page.LogRecordRef{
					FileID:           uint32(1 + rng.Intn(4)),
					Offset:           uint64(rng.Intn(64) * 4096),
					RecordLengthHint: 4096,
					SubIndex:         uint16(rng.Intn(4)),
				})
			} else {
				ref = page.PageChildRef(uint64(1 + rng.Intn(64)))
			}
			gotIdx := s.getOrAddGroup(ref)
			wantIdx, ok := want[ref]
			if !ok {
				wantIdx = len(want)
				want[ref] = wantIdx
			}
			if gotIdx != wantIdx {
				t.Fatalf("round %d item %d: got=%d want=%d", round, i, gotIdx, wantIdx)
			}
		}
		if len(s.groups) != len(want) {
			t.Fatalf("round %d groups=%d want=%d", round, len(s.groups), len(want))
		}
	}

	// Verify epoch wraparound resets slots cleanly.
	s.groupEpoch = ^uint32(0)
	ref := page.PageChildRef(999999)
	idx1 := s.getOrAddGroup(ref)
	s.groups = s.groups[:0]
	s.groupEpoch++
	if s.groupEpoch == 0 {
		clear(s.groupSlots)
		s.groupEpoch = 1
	}
	idx2 := s.getOrAddGroup(ref)
	if idx1 < 0 || idx2 != 0 || len(s.groups) != 1 {
		t.Fatalf("wraparound reset failed: idx1=%d idx2=%d len=%d", idx1, idx2, len(s.groups))
	}
}

func BenchmarkGetManyGroupTable(b *testing.B) {
	for _, n := range []int{64, 512, 2048} {
		rng := rand.New(rand.NewSource(42))
		refs := make([]page.ChildRef, n)
		for i := range refs {
			refs[i] = page.LeafLogChildRef(page.LogRecordRef{
				FileID:           uint32(1 + rng.Intn(8)),
				Offset:           uint64(rng.Intn(n/2+1) * 4096),
				RecordLengthHint: 4096,
				SubIndex:         uint16(rng.Intn(4)),
			})
		}

		b.Run(fmt.Sprintf("go_map_%d", n), func(b *testing.B) {
			m := make(map[page.ChildRef]int, n)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				clear(m)
				groups := 0
				for _, ref := range refs {
					if _, ok := m[ref]; !ok {
						m[ref] = groups
						groups++
					}
				}
			}
		})

		b.Run(fmt.Sprintf("open_addr_epoch_%d", n), func(b *testing.B) {
			s := getGetManyScratch(n)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				s.groups = s.groups[:0]
				s.groupEpoch++
				if s.groupEpoch == 0 {
					clear(s.groupSlots)
					s.groupEpoch = 1
				}
				for _, ref := range refs {
					_ = s.getOrAddGroup(ref)
				}
			}
			b.StopTimer()
			putGetManyScratch(s)
		})
	}
}
