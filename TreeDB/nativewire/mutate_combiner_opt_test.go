package nativewire

import (
	"fmt"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
)

func TestHasDuplicateMutateDocIDsSmallAndMediumWavesAllocFree(t *testing.T) {
	for _, n := range []int{0, 1, 2, 8, 9, 16, 32, 64, 65} {
		items := make([]*mutateCombineItem, n)
		for i := 0; i < n; i++ {
			items[i] = &mutateCombineItem{
				req: mutateCombineRequest{docID: []byte(fmt.Sprintf("doc-%06d", i))},
			}
		}
		if hasDuplicateMutateDocIDs(items) {
			t.Fatalf("n=%d unique IDs reported duplicate", n)
		}
		if n <= 64 && !raceEnabled {
			if allocs := testing.AllocsPerRun(50, func() {
				if hasDuplicateMutateDocIDs(items) {
					panic("unexpected duplicate")
				}
			}); allocs != 0 {
				t.Fatalf("n=%d hasDuplicateMutateDocIDs allocs=%g, want 0", n, allocs)
			}
		}
		if n >= 2 {
			items[n-1].req.docID = append([]byte(nil), items[0].req.docID...)
			if !hasDuplicateMutateDocIDs(items) {
				t.Fatalf("n=%d duplicate ID not detected", n)
			}
		}
	}
}

func TestAppendMutationToTemplateV1PatchesAllocFree(t *testing.T) {
	mut := collections.DocumentMutation{
		Ops: []collections.FieldMutation{
			{Path: "score", Op: collections.FieldOpSet, Value: collections.FieldValue{Kind: collections.FieldValueInt64, Int64: 42}},
			{Path: "note", Op: collections.FieldOpSet, Value: collections.FieldValue{Kind: collections.FieldValueString, Str: "ok"}},
		},
	}
	var buf [16]collections.TemplateV1FieldPatch
	out, ok := appendMutationToTemplateV1Patches(buf[:0], mut)
	if !ok || len(out) != 2 {
		t.Fatalf("appendMutationToTemplateV1Patches: ok=%v len=%d", ok, len(out))
	}
	if !raceEnabled {
		if allocs := testing.AllocsPerRun(50, func() {
			p, ok := appendMutationToTemplateV1Patches(buf[:0], mut)
			if !ok || len(p) != 2 {
				panic("unexpected patch failure")
			}
		}); allocs != 0 {
			t.Fatalf("appendMutationToTemplateV1Patches allocs=%g, want 0", allocs)
		}
	}
}
