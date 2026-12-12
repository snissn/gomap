package memtable

import (
	"fmt"
	"math/rand"
	"sort"
	"testing"

	btree "github.com/snissn/gomap/TreeDB/internal/cowbtree"
	"github.com/snissn/gomap/TreeDB/node"
)

func makeScanTestVal(s string) cowValue {
	return cowEncodeValue(COWMutation{Value: []byte(s), Flags: node.FlagInline})
}

func referenceScanMergedWithBulk(
	tree *btree.Map[string, cowValue],
	l0 []cowDeltaEntry,
	l1 *cowDeltaL1,
	bulk *cowBulkRuns,
) []COWRecord {
	type refEntry struct {
		val cowValue
		raw bool
	}
	merged := make(map[string]refEntry)
	if tree != nil {
		tree.Scan(func(k string, v cowValue) bool {
			merged[k] = refEntry{val: v}
			return true
		})
	}
	if bulk != nil {
		for _, run := range bulk.runs {
			for _, e := range run.entries {
				merged[e.key] = refEntry{val: e.value, raw: run.rawInline}
			}
		}
	}
	if l1 != nil {
		for _, ch := range l1.chunks {
			for _, e := range ch.entries {
				merged[e.key] = refEntry{val: e.value}
			}
		}
	}
	for _, e := range l0 {
		merged[e.key] = refEntry{val: e.value}
	}
	keys := make([]string, 0, len(merged))
	for k := range merged {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]COWRecord, len(keys))
	for i, k := range keys {
		re := merged[k]
		if re.raw {
			out[i] = cowRawInlineRecord(k, re.val)
		} else {
			out[i] = re.val.record(k)
		}
	}
	return out
}

func TestCOWDeltaScanMergedWithBulkLoserTreeEquivalence(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	runCounts := []int{0, 1, 2, 3, 4, 5, 8, 9, 15, 16, 17, 24}

	for _, numRuns := range runCounts {
		t.Run(fmt.Sprintf("runs=%d", numRuns), func(t *testing.T) {
			var tree btree.Map[string, cowValue]
			for i := 0; i < 40; i++ {
				k := fmt.Sprintf("k%04d", rng.Intn(120))
				tree.Set(k, makeScanTestVal("tree:"+k))
			}

			var bulk *cowBulkRuns
			if numRuns > 0 {
				bulk = &cowBulkRuns{runs: make([]cowBulkRun, numRuns)}
				for r := 0; r < numRuns; r++ {
					// Mix contiguous runs, interleaved keys, duplicates, rawInline runs, and an empty run.
					if r == numRuns/2 && numRuns > 2 {
						continue
					}
					rawInline := r%3 == 0
					keySet := make(map[string]struct{})
					base := (r % 4) * 25
					for j := 0; j < 20; j++ {
						k := fmt.Sprintf("k%04d", base+rng.Intn(40))
						keySet[k] = struct{}{}
					}
					// Force shared duplicate keys across multiple runs (both rawInline and encoded).
					keySet["k0010"] = struct{}{}
					keySet["k0050"] = struct{}{}
					keySet["k0060"] = struct{}{}
					keys := make([]string, 0, len(keySet))
					for k := range keySet {
						keys = append(keys, k)
					}
					sort.Strings(keys)
					entries := make([]cowDeltaEntry, len(keys))
					for i, k := range keys {
						payload := fmt.Sprintf("run%d:%s", r, k)
						var val cowValue
						if rawInline {
							val = cowValue(payload)
						} else {
							val = makeScanTestVal(payload)
						}
						entries[i] = cowDeltaEntry{key: k, value: val}
					}
					bulk.runs[r] = cowBulkRun{
						minKey:    keys[0],
						maxKey:    keys[len(keys)-1],
						entries:   entries,
						rawInline: rawInline,
					}
				}
			}

			l1Entries := []cowDeltaEntry{
				{key: "k0005", value: makeScanTestVal("l1:k0005")},
				{key: "k0010", value: makeScanTestVal("l1:k0010")},
				{key: "k0075", value: makeScanTestVal("l1:k0075")},
				{key: "k0119", value: makeScanTestVal("l1:k0119")},
			}
			l1 := &cowDeltaL1{
				chunks: []cowDeltaChunk{{minKey: l1Entries[0].key, entries: l1Entries}},
				count:  len(l1Entries),
				maxKey: l1Entries[len(l1Entries)-1].key,
			}

			l0 := []cowDeltaEntry{
				{key: "k0010", value: makeScanTestVal("l0:k0010")},
				{key: "k0050", value: makeScanTestVal("l0:k0050")},
				{key: "k0130", value: makeScanTestVal("l0:k0130")},
			}

			want := referenceScanMergedWithBulk(&tree, l0, l1, bulk)

			var got []COWRecord
			cowDeltaScanMergedWithBulk(&tree, l0, l1, bulk, func(rec COWRecord) bool {
				got = append(got, rec)
				return true
			})

			if len(got) != len(want) {
				t.Fatalf("len mismatch: got=%d want=%d", len(got), len(want))
			}
			for i := range want {
				if string(got[i].Key) != string(want[i].Key) || string(got[i].Value) != string(want[i].Value) || got[i].Flags != want[i].Flags {
					t.Fatalf("idx %d mismatch: got=(%q,%q,%d) want=(%q,%q,%d)", i, got[i].Key, got[i].Value, got[i].Flags, want[i].Key, want[i].Value, want[i].Flags)
				}
			}

			// Verify early termination stops immediately at arbitrary positions.
			for _, stopAt := range []int{0, 1, 7, len(want) / 2, len(want) - 1} {
				if stopAt >= len(want) {
					continue
				}
				var partial []COWRecord
				cowDeltaScanMergedWithBulk(&tree, l0, l1, bulk, func(rec COWRecord) bool {
					if len(partial) == stopAt {
						return false
					}
					partial = append(partial, rec)
					return true
				})
				if len(partial) != stopAt {
					t.Fatalf("early stop at %d: got %d records", stopAt, len(partial))
				}
				for i := range partial {
					if string(partial[i].Key) != string(want[i].Key) || string(partial[i].Value) != string(want[i].Value) || partial[i].Flags != want[i].Flags {
						t.Fatalf("early stop %d idx %d mismatch", stopAt, i)
					}
				}
			}
		})
	}
}

func TestCOWBulkBuildAppendGeneralLoserTreeEquivalence(t *testing.T) {
	rng := rand.New(rand.NewSource(99))
	for _, numTail := range []int{1, 2, 3, 7, 8, 9, 15, 24} {
		for _, withPrebuilt := range []bool{false, true} {
			t.Run(fmt.Sprintf("tail=%d/prebuilt=%t", numTail, withPrebuilt), func(t *testing.T) {
				var priv btree.Map[string, cowValue]
				expected := make(map[string]string)
				for i := 0; i < 20; i++ {
					k := fmt.Sprintf("k%04d", rng.Intn(150))
					v := "priv:" + k
					priv.Set(k, makeScanTestVal(v))
					expected[k] = v
				}
				var privMax string
				hasPrivMax := false
				priv.Scan(func(k string, _ cowValue) bool {
					privMax = k
					hasPrivMax = true
					return true
				})

				// Keep 1 older run before mergeStart to exercise lookupOlderPrev.
				olderEntries := []cowDeltaEntry{
					{key: "k0010", value: makeScanTestVal("older:k0010")},
					{key: "k0042", value: makeScanTestVal("older:k0042")},
				}
				expected["k0010"] = "older:k0010"
				expected["k0042"] = "older:k0042"
				runs := make([]cowBulkRun, 0, 1+numTail)
				runs = append(runs, cowBulkRun{
					minKey:  olderEntries[0].key,
					maxKey:  olderEntries[len(olderEntries)-1].key,
					entries: olderEntries,
					tier:    2,
				})
				tailMaxLen := 0
				for r := 0; r < numTail; r++ {
					rawInline := r%3 == 0
					keySet := map[string]struct{}{"k0010": {}, "k0055": {}}
					base := (r % 5) * 20
					for j := 0; j < 18; j++ {
						keySet[fmt.Sprintf("k%04d", base+rng.Intn(50))] = struct{}{}
					}
					keys := make([]string, 0, len(keySet))
					for k := range keySet {
						keys = append(keys, k)
					}
					sort.Strings(keys)
					entries := make([]cowDeltaEntry, len(keys))
					for i, k := range keys {
						payload := fmt.Sprintf("tail%d:%s", r, k)
						expected[k] = payload
						if rawInline {
							entries[i] = cowDeltaEntry{key: k, value: cowValue(payload)}
						} else {
							entries[i] = cowDeltaEntry{key: k, value: makeScanTestVal(payload)}
						}
					}
					tailMaxLen += len(entries)
					runs = append(runs, cowBulkRun{
						minKey:    keys[0],
						maxKey:    keys[len(keys)-1],
						entries:   entries,
						tier:      0,
						rawInline: rawInline,
					})
				}
				oldBulk := &cowBulkRuns{runs: runs}
				oldBulk.minKey = runs[0].minKey
				oldBulk.maxKey = runs[0].maxKey
				for _, run := range runs {
					oldBulk.count += len(run.entries)
					if run.minKey < oldBulk.minKey {
						oldBulk.minKey = run.minKey
					}
					if run.maxKey > oldBulk.maxKey {
						oldBulk.maxKey = run.maxKey
					}
				}
				beforeCount := len(expected)

				newKeySet := map[string]struct{}{"k0010": {}, "k0042": {}, "k0055": {}, "k0149": {}}
				for j := 0; len(newKeySet) < 72; j++ {
					newKeySet[fmt.Sprintf("k%04d", rng.Intn(300))] = struct{}{}
				}
				newKeys := make([]string, 0, len(newKeySet))
				for k := range newKeySet {
					newKeys = append(newKeys, k)
				}
				sort.Strings(newKeys)
				muts := make([]COWMutation, len(newKeys))
				for i, k := range newKeys {
					payload := "new:" + k
					expected[k] = payload
					muts[i] = COWMutation{Key: []byte(k), Value: []byte(payload), Flags: node.FlagInline}
				}
				wantAdded := len(expected) - beforeCount

				var pb *COWPrebuiltBulk
				pCharge, _, ok := MeasureCOWPrebuiltBulk(muts)
				if !ok {
					t.Fatal("MeasureCOWPrebuiltBulk failed")
				}
				if withPrebuilt {
					pb = BuildCOWPrebuiltBulkOwnedValues(muts, pCharge, 0)
				}

				plan := cowBulkAppendPlan{
					mergeStart:  1,
					mergeMaxLen: tailMaxLen + len(muts),
					outRuns:     2,
					outTier:     1,
					compact:     true,
					nodeCharge:  cowBulkRunsHeaderCharge(2) + cowDeltaCharge(tailMaxLen+len(muts)),
				}

				nextBulk, added, _, _ := cowBulkBuildAppend(
					&priv, privMax, hasPrivMax, oldBulk, muts, plan, pCharge, false, pb,
				)
				if added != wantAdded {
					t.Fatalf("added=%d want %d", added, wantAdded)
				}

				// Verify full merged scan equals expected map.
				var got []COWRecord
				cowDeltaScanMergedWithBulk(&priv, nil, nil, nextBulk, func(rec COWRecord) bool {
					got = append(got, rec)
					return true
				})
				wantKeys := make([]string, 0, len(expected))
				for k := range expected {
					wantKeys = append(wantKeys, k)
				}
				sort.Strings(wantKeys)
				if len(got) != len(wantKeys) {
					t.Fatalf("merged len=%d want %d", len(got), len(wantKeys))
				}
				for i, k := range wantKeys {
					if string(got[i].Key) != k || string(got[i].Value) != expected[k] {
						t.Fatalf("idx %d mismatch: got=(%q,%q) want=(%q,%q)", i, got[i].Key, got[i].Value, k, expected[k])
					}
				}
			})
		}
	}
}
