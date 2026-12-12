package memtable

import (
	"fmt"
	"math/rand"
	"slices"
	"testing"

	"github.com/snissn/gomap/TreeDB/node"
)

func TestCowBulkMergePrebuiltDisjointOverlappingParity(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	for _, numRuns := range []int{2, 3, 5, 7, 8, 9} {
		t.Run(fmt.Sprintf("runs=%d", numRuns), func(t *testing.T) {
			for trial := 0; trial < 20; trial++ {
				tailRuns := make([]cowBulkRun, numRuns-1)
				wantMap := make(map[string]cowValue)
				total := 0
				makeRun := func(r int) []cowDeltaEntry {
					n := 1 + rng.Intn(64)
					keys := make([]string, 0, n)
					// Mix long contiguous runs with overlapping bucket keys and ties.
					bucket := rng.Intn(6)
					for i := 0; i < n; i++ {
						if rng.Intn(5) == 0 {
							bucket = rng.Intn(6)
						}
						k := fmt.Sprintf("b%02d-k%04d", bucket, rng.Intn(200))
						keys = append(keys, k)
					}
					slices.Sort(keys)
					keys = slices.Compact(keys)
					out := make([]cowDeltaEntry, len(keys))
					for i, k := range keys {
						v := cowEncodeValue(COWMutation{
							Key:   []byte(k),
							Value: []byte(fmt.Sprintf("r%d-t%d-%d", r, trial, i)),
							Flags: node.FlagInline,
						})
						out[i] = cowDeltaEntry{key: k, value: v}
						// Newer run index r wins on key ties.
						wantMap[k] = v
					}
					return out
				}
				for r := 0; r < numRuns-1; r++ {
					ents := makeRun(r)
					tailRuns[r] = cowBulkRun{
						entries: ents,
						minKey:  ents[0].key,
						maxKey:  ents[len(ents)-1].key,
					}
					total += len(ents)
				}
				lastEnts := makeRun(numRuns - 1)
				total += len(lastEnts)
				pb := &COWPrebuiltBulk{
					entries: lastEnts,
					minKey:  lastEnts[0].key,
					maxKey:  lastEnts[len(lastEnts)-1].key,
				}
				got := cowBulkMergePrebuiltDisjoint(tailRuns, pb, total)

				wantKeys := make([]string, 0, len(wantMap))
				for k := range wantMap {
					wantKeys = append(wantKeys, k)
				}
				slices.Sort(wantKeys)
				if len(got) != len(wantKeys) {
					t.Fatalf("trial %d len(got)=%d want %d", trial, len(got), len(wantKeys))
				}
				for i, k := range wantKeys {
					if got[i].key != k || got[i].value != wantMap[k] {
						t.Fatalf("trial %d [%d] got=(%q,%q) want=(%q,%q)", trial, i, got[i].key, got[i].value, k, wantMap[k])
					}
				}
			}
		})
	}
}
