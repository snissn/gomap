package rootpublication

import (
	"encoding/binary"
	"errors"
	"fmt"
	"github.com/snissn/gomap/TreeDB/internal/retainedalloc"
	"os"
	"reflect"
	"testing"
)

func admittedCoalescingFixture(t *testing.T, owner *retainedalloc.Owner, registry *IdentityPinRegistry, file *os.File, lane string, frontier DurableFrontier, values []StableLogicalObligation) *StableResourceSet {
	t.Helper()
	token, err := NewStableResourceToken(StableResourceSpec{MetadataOwner: owner, PinRegistry: registry, Kind: ResourceIndex, LogicalLane: lane, ResourceID: "index.db", DiagnosticPath: "index.db", Generation: 1, File: file, Frontier: frontier, Reachability: ReachabilityIndexFile, LogicalObligations: values})
	if err != nil {
		t.Fatal(err)
	}
	backing, err := newOwnedResourceEntry(owner, token)
	if err != nil {
		token.Release()
		t.Fatal(err)
	}
	if err = token.claim(ResourceOwnerShared); err != nil {
		t.Fatal(err)
	}
	var view stableResourceKindView
	leaf, err := appendOwnedResourceEntryToView(&view, backing, owner)
	if err != nil {
		t.Fatal(err)
	}
	leaf.entries = backing.entries[:1:1]
	backing.release()
	kinds, err := newResourceKindBacking(owner, []resourceKindCell{{kind: token.kind, view: view}})
	if err != nil {
		t.Fatal(err)
	}
	result, err := newStableResourceSetFromKindViews(kinds)
	if err != nil {
		kinds.release()
		t.Fatal(err)
	}
	return result
}

func TestOwnedResourceCoalescingExactFrontierAndLogicalUnion(t *testing.T) {
	var owner retainedalloc.Owner
	owner.Initialize(0)
	registry := NewIdentityPinRegistry()
	defer registry.Close()
	file := writeStableResourceFixture(t, t.TempDir(), "same.bin", "12345678")
	identity, err := StableIdentityFromFile(file)
	if err != nil {
		t.Fatal(err)
	}
	if err = registry.Observe(identity); err != nil {
		t.Fatal(err)
	}
	defer registry.Unobserve(identity)
	one, two := appendMutationTestObligation(1), appendMutationTestObligation(2)
	one.Reachability = ReachabilityIndexFile
	two.Reachability = ReachabilityIndexFile
	a, b := NewRIDFrontier([]uint64{1, 5}), NewRIDFrontier([]uint64{3, 5})
	a.Bytes = 4
	b.Bytes = 8
	b.MaxLSN = 7
	first := admittedCoalescingFixture(t, &owner, registry, file, "z", a, []StableLogicalObligation{one})
	second := admittedCoalescingFixture(t, &owner, registry, file, "a", b, []StableLogicalObligation{one, two})
	builder := NewStableResourceSetBuilder()
	defer builder.Abandon()
	if err = builder.Merge(first); err != nil {
		t.Fatal(err)
	}
	if err = builder.Merge(second); err != nil {
		t.Fatal(err)
	}
	merged, err := builder.Freeze()
	if err != nil {
		t.Fatal(err)
	}
	view := merged.kindViews.get(ResourceIndex)
	if view.count != 1 || view.logicalObligationCount != 2 || view.logicalMembershipCount != 2 {
		t.Fatalf("coalescing output %+v", view)
	}
	var entry *stableResourceEntry
	view.root.rangeEntries(func(e *stableResourceEntry) bool { entry = e; return false })
	if entry.logicalLane != "a" || entry.token.logicalLane != "a" || entry.frontier.Bytes != 8 || entry.frontier.MaxLSN != 7 || !reflect.DeepEqual(entry.frontier.RIDs(), []uint64{1, 3, 5}) {
		t.Fatalf("incorrect canonical union: %+v", entry)
	}
	if entry.logicalObligations.count != 2 || entry.reachability.commitment(ReachabilityIndexFile).count != 2 {
		t.Fatal("logical duplicates counted twice or lost")
	}
	borrow, err := merged.borrowSelectedKindViews()
	if err != nil {
		t.Fatal(err)
	}
	merged.Release()
	first.Release()
	second.Release()
	if _, err = entry.token.pinned.Stat(); err != nil {
		t.Fatal("borrow lost physical custody", err)
	}
	if owner.Bytes() == 0 || registry.Stats().ActivePins != 1 {
		t.Fatal("borrow lost exact remaining edge")
	}
	borrow.release()
	if owner.Bytes() != 0 || registry.Stats().ActivePins != 0 {
		t.Fatalf("last borrow leak: metadata=%d pins=%d", owner.Bytes(), registry.Stats().ActivePins)
	}
}

func TestOwnedResourceCoalescingRefusalKeepsBothInputs(t *testing.T) {
	var owner retainedalloc.Owner
	owner.Initialize(0)
	budget := &registryBudget{cap: 1 << 20}
	enrollment, err := owner.Enroll(budget)
	if err != nil {
		t.Fatal(err)
	}
	defer enrollment.Close()
	baseline := owner.Bytes()
	registry := NewIdentityPinRegistry()
	defer registry.Close()
	file := writeStableResourceFixture(t, t.TempDir(), "same.bin", "12345678")
	identity, err := StableIdentityFromFile(file)
	if err != nil {
		t.Fatal(err)
	}
	if err = registry.Observe(identity); err != nil {
		t.Fatal(err)
	}
	defer registry.Unobserve(identity)
	obligation := appendMutationTestObligation(1)
	obligation.Reachability = ReachabilityIndexFile
	first := admittedCoalescingFixture(t, &owner, registry, file, "a", DurableFrontier{Bytes: 4}, []StableLogicalObligation{obligation})
	second := admittedCoalescingFixture(t, &owner, registry, file, "b", DurableFrontier{Bytes: 8}, []StableLogicalObligation{obligation})
	held, err := CloneStableResourceSetExcludingKinds(first)
	if err != nil {
		t.Fatal(err)
	}
	builder := NewStableResourceSetBuilder()
	defer builder.Abandon()
	// Keep several non-colliding resources in the original parent. Their private
	// replacement ropes make late allocation refusals reachable after cloning.
	for i := 0; i < 8; i++ {
		otherFile := writeStableResourceFixture(t, t.TempDir(), "other.bin", "12345678")
		otherIdentity, err := StableIdentityFromFile(otherFile)
		if err != nil {
			t.Fatal(err)
		}
		if err = registry.Observe(otherIdentity); err != nil {
			t.Fatal(err)
		}
		defer registry.Unobserve(otherIdentity)
		other := admittedCoalescingFixture(t, &owner, registry, otherFile, otherFile.Name(), DurableFrontier{Bytes: 8}, nil)
		if err = builder.Merge(other); err != nil {
			t.Fatal(err)
		}
	}
	if err = builder.Merge(first); err != nil {
		t.Fatal(err)
	}
	current, incoming := builder.kindViews, second.kindViews
	before, pins := owner.Bytes(), registry.Stats().ActivePins
	succeeded, refusals := false, 0
	for allowance := uint64(0); allowance < 1<<20; allowance += 64 {
		budget.cap = before + allowance
		err = builder.Merge(second)
		if err == nil {
			succeeded = true
			break
		}
		if !errors.Is(err, retainedalloc.ErrCapacity) {
			t.Fatalf("capacity refusal at %d=%v", allowance, err)
		}
		refusals++
		if builder.kindViews != current || second.kindViews != incoming || ResourceOwnerState(second.owner.Load()) != ResourceOwnerBuilder || owner.Bytes() != before || budget.bytes != before || registry.Stats().ActivePins != pins || held.Len() != 1 {
			t.Fatalf("refusal consumed input or leaked candidate at %d: owner=%d budget=%d baseline=%d", allowance, owner.Bytes(), budget.bytes, before)
		}
	}
	if !succeeded || refusals < 8 {
		t.Fatalf("finite collision retry: success=%v refusals=%d", succeeded, refusals)
	}
	builder.Abandon()
	first.Release()
	second.Release()
	if held.Len() != 1 || registry.Stats().ActivePins != 1 {
		t.Fatal("collision disposal lost independent original parent")
	}
	held.Release()
	if owner.Bytes() != baseline || registry.Stats().ActivePins != 0 {
		t.Fatalf("retry leak: %d baseline%d", owner.Bytes(), baseline)
	}
}

func TestPrimaryRegistryCleanupReportsAllIntrusiveCauses(t *testing.T) {
	registry := NewIdentityPinRegistry()
	first, second, third := errors.New("first physical cleanup"), errors.New("second physical cleanup"), errors.New("namespace cleanup")
	// The source nodes already own their error/custody slots. Diagnostic access
	// must neither allocate a new join nor prefer only the first failure class.
	a, b := &resourcePinnedBacking{failure: first}, &resourcePinnedBacking{failure: second}
	namespace := &StableNamespaceToken{cleanupErr: third}
	registry.retainFailedPinnedBacking(a)
	registry.retainFailedPinnedBacking(b)
	registry.retainFailedNamespace(namespace)
	failure := registry.CleanupError()
	for _, cause := range []error{first, second, third} {
		if !errors.Is(failure, cause) {
			t.Fatalf("lost retained cleanup cause: %v", cause)
		}
	}
	if testing.AllocsPerRun(100, func() {
		if !errors.Is(registry.CleanupError(), first) {
			panic("cause lost")
		}
	}) != 0 {
		t.Fatal("diagnostic traversal allocated failure storage")
	}
}

func TestOwnedSameIdentityAppendRetainsCanonicalIndexAndCustody(t *testing.T) {
	var owner retainedalloc.Owner
	owner.Initialize(0)
	registry := NewIdentityPinRegistry()
	defer registry.Close()
	file := writeStableResourceFixture(t, t.TempDir(), "same.bin", "12345678")
	identity, err := StableIdentityFromFile(file)
	if err != nil {
		t.Fatal(err)
	}
	if err = registry.Observe(identity); err != nil {
		t.Fatal(err)
	}
	defer registry.Unobserve(identity)
	values := make([]StableLogicalObligation, 64)
	for i := range values {
		values[i] = appendMutationTestObligation(uint64(i + 1))
		values[i].Reachability = ReachabilityIndexFile
		values[i].Offset = 0
	}
	first := admittedCoalescingFixture(t, &owner, registry, file, "same", func() DurableFrontier { f := NewRIDFrontier([]uint64{1, 5}); f.Bytes = 4; return f }(), values)
	defer first.Release()
	old := first.kindViews.get(ResourceIndex)
	added := appendMutationTestObligation(65)
	added.Reachability = ReachabilityIndexFile
	added.Offset = 0
	second := admittedCoalescingFixture(t, &owner, registry, file, "same", func() DurableFrontier { f := NewRIDFrontier([]uint64{3, 5}); f.Bytes = 8; return f }(), []StableLogicalObligation{added})
	defer second.Release()
	merged, err := mergeOwnedResourceKindBackings(first.kindViews, second.kindViews)
	if err != nil {
		t.Fatal(err)
	}
	view := merged.get(ResourceIndex)
	if view.root != old.root {
		merged.release()
		t.Fatal("same physical append rebuilt historical custody rope")
	}
	entry := findStableResourceLogical(view.logical, second.kindViews.get(ResourceIndex).logical.entry.token.logicalKey())
	if entry == nil || entry.logicalObligations.count != 65 || entry.frontier.Bytes != 8 {
		t.Fatalf("incomplete appended descriptor: %+v", entry)
	}
	if !reflect.DeepEqual(entry.frontier.RIDs(), []uint64{1, 3, 5}) || !reflect.DeepEqual(old.logical.entry.frontier.RIDs(), []uint64{1, 5}) {
		t.Fatal("RID union lost immutable frontier")
	}
	if old.logical.entry.logicalObligations.count != 64 {
		t.Fatal("old immutable descriptor changed")
	}
	seen := 0
	for v := range entry.logicalObligations.selectedValues() {
		if seen < 64 && v != values[seen] || seen == 64 && v != added {
			t.Fatal("canonical index value lost")
		}
		seen++
	}
	if seen != 65 {
		t.Fatal("canonical index incomplete", seen)
	}
	encoded, err := newOwnedDependencyManifestEntryV1(entry, &owner)
	if err != nil {
		t.Fatal(err)
	}
	if len(encoded.entry.LogicalObligations) != 65 {
		t.Fatal("manifest lost inherited index values")
	}
	encoded.releaseOwned()
	// A real different governing owner must copy the exact complete history.
	set, err := newStableResourceSetFromKindViews(merged)
	if err != nil {
		t.Fatal(err)
	}
	var other retainedalloc.Owner
	other.Initialize(0)
	imported, err := ImportStableResourceSetMetadata(&other, set)
	if err != nil {
		t.Fatal(err)
	}
	importView := imported.kindViews.get(ResourceIndex)
	if importView.logicalObligationCount != 65 {
		t.Fatal("cross-owner import lost inherited history")
	}
	imported.Release()
	if other.Bytes() != 0 {
		t.Fatal("cross-owner import leaked", other.Bytes())
	}
	set.Release()
	first.Release()
	second.Release()
	if owner.Bytes() != 0 || registry.Stats().ActivePins != 0 {
		t.Fatalf("final custody metadata=%d pins=%d", owner.Bytes(), registry.Stats().ActivePins)
	}
}

func TestOwnedCanonicalHistoryBatchAndInheritedFiltering(t *testing.T) {
	var owner retainedalloc.Owner
	owner.Initialize(0)
	registry := NewIdentityPinRegistry()
	defer registry.Close()
	var original, incoming *resourceKindBacking
	var files []*os.File
	for n := 0; n < 2; n++ {
		file := writeStableResourceFixture(t, t.TempDir(), "same.bin", "12345678")
		files = append(files, file)
		identity, err := StableIdentityFromFile(file)
		if err != nil {
			t.Fatal(err)
		}
		if err = registry.Observe(identity); err != nil {
			t.Fatal(err)
		}
		defer registry.Unobserve(identity)
		lane := []string{"a", "b"}[n]
		oldValues := []StableLogicalObligation{appendMutationTestObligation(uint64(n*10 + 1)), appendMutationTestObligation(uint64(n*10 + 2))}
		nextValue := appendMutationTestObligation(uint64(n*10 + 3))
		for i := range oldValues {
			oldValues[i].Reachability = ReachabilityIndexFile
			oldValues[i].Offset = 0
		}
		nextValue.Reachability = ReachabilityIndexFile
		nextValue.Offset = 0
		first := admittedCoalescingFixture(t, &owner, registry, file, lane, DurableFrontier{Bytes: 4}, oldValues)
		next := admittedCoalescingFixture(t, &owner, registry, file, lane, DurableFrontier{Bytes: 8}, []StableLogicalObligation{oldValues[1], nextValue})
		if original == nil {
			original, err = copyResourceKindBacking(&owner, first.kindViews.cells, nil, nil, true)
		} else {
			var previous = original
			original, err = mergeOwnedResourceKindBackings(previous, first.kindViews)
			previous.release()
		}
		if err != nil {
			t.Fatal(err)
		}
		if incoming == nil {
			incoming, err = copyResourceKindBacking(&owner, next.kindViews.cells, nil, nil, true)
		} else {
			var previous = incoming
			incoming, err = mergeOwnedResourceKindBackings(previous, next.kindViews)
			previous.release()
		}
		if err != nil {
			t.Fatal(err)
		}
		first.Release()
		next.Release()
	}
	defer func() {
		if original != nil {
			original.release()
		}
		if incoming != nil {
			incoming.release()
		}
	}()
	merged, err := mergeOwnedResourceKindBackings(original, incoming)
	if err != nil {
		t.Fatal(err)
	}
	if merged.get(ResourceIndex).root != original.get(ResourceIndex).root {
		t.Fatal("batch copied old physical custody")
	}
	set, err := newStableResourceSetFromKindViews(merged)
	if err != nil {
		t.Fatal(err)
	}
	defer set.Release()
	for _, lane := range []string{"a", "b"} {
		key := stableLogicalResourceKey{kind: ResourceIndex, lane: lane, resourceID: "index.db", generation: 1}
		old := findStableResourceLogical(original.get(ResourceIndex).logical, key)
		current := findStableResourceLogical(set.kindViews.get(ResourceIndex).logical, key)
		if old == nil || current == nil || old.logicalObligations.count != 2 || current.logicalObligations.count != 3 {
			t.Fatal("batch history or old view lost")
		}
	}
	desired := appendMutationTestObligation(1)
	desired.Reachability = ReachabilityIndexFile
	desired.Offset = 0
	filtered, _, err := CloneStableResourceSetForLogicalObligationsWithWork(set, StableLogicalObligationRequirements{ScopedFields: []ReachabilityField{ReachabilityIndexFile}, Obligations: []StableLogicalObligation{desired}})
	if err != nil {
		t.Fatal(err)
	}
	if got := filtered.kindViews.get(ResourceIndex).logicalObligationCount; got != 1 {
		t.Fatal("inherited obligation filter lost", got)
	}
	filtered.Release()
	set.Release()
	original.release()
	incoming.release()
	original = nil
	incoming = nil
	if owner.Bytes() != 0 || registry.Stats().ActivePins != 0 {
		t.Fatalf("batch final metadata=%d pins=%d", owner.Bytes(), registry.Stats().ActivePins)
	}
}

// A single new physical entry must not reconstruct the original complete
// history or replace untouched physical pins. Quota refusals preserve both
// operands, including a separately held original view, before a finite retry.
func TestOwnedResourceMixedHistoryAndNewPhysicalPreservesOriginalCustody(t *testing.T) {
	var owner retainedalloc.Owner
	owner.Initialize(0)
	budget := &registryBudget{cap: 4 << 20}
	enrollment, err := owner.Enroll(budget)
	if err != nil {
		t.Fatal(err)
	}
	defer enrollment.Close()
	baseline := owner.Bytes()
	registry := NewIdentityPinRegistry()
	defer registry.Close()
	file := func(name string) *os.File {
		f := writeStableResourceFixture(t, t.TempDir(), name, "12345678")
		identity, err := StableIdentityFromFile(f)
		if err != nil {
			t.Fatal(err)
		}
		if err = registry.Observe(identity); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := registry.Unobserve(identity); err != nil {
				t.Error(err)
			}
		})
		return f
	}
	oldFile, untouchedFile, newFile := file("old"), file("untouched"), file("new")
	obligation := func(id uint64) StableLogicalObligation {
		o := appendMutationTestObligation(id)
		o.Reachability = ReachabilityIndexFile
		return o
	}
	values := make([]StableLogicalObligation, 64)
	for i := range values {
		values[i] = obligation(uint64(i + 1))
	}
	old := admittedCoalescingFixture(t, &owner, registry, oldFile, "old", DurableFrontier{Bytes: 4}, values)
	untouched := admittedCoalescingFixture(t, &owner, registry, untouchedFile, "untouched", DurableFrontier{Bytes: 8}, []StableLogicalObligation{obligation(65)})
	held, err := CloneStableResourceSetExcludingKinds(old)
	if err != nil {
		t.Fatal(err)
	}
	oldEntry := findStableResourceLogical(old.kindViews.get(ResourceIndex).logical, old.kindViews.get(ResourceIndex).logical.entry.token.logicalKey())
	untouchedToken := untouched.kindViews.get(ResourceIndex).logical.entry.token
	parent := NewStableResourceSetBuilder()
	defer parent.Abandon()
	if err = parent.Merge(old); err != nil {
		t.Fatal(err)
	}
	if err = parent.Merge(untouched); err != nil {
		t.Fatal(err)
	}
	delta := admittedCoalescingFixture(t, &owner, registry, oldFile, "old", DurableFrontier{Bytes: 8}, []StableLogicalObligation{values[0], obligation(66)})
	fresh := admittedCoalescingFixture(t, &owner, registry, newFile, "new", DurableFrontier{Bytes: 8}, []StableLogicalObligation{obligation(67)})
	incomingBuilder := NewStableResourceSetBuilder()
	defer incomingBuilder.Abandon()
	if err = incomingBuilder.Merge(delta); err != nil {
		t.Fatal(err)
	}
	if err = incomingBuilder.Merge(fresh); err != nil {
		t.Fatal(err)
	}
	incoming, err := incomingBuilder.Freeze()
	if err != nil {
		t.Fatal(err)
	}
	original, source := parent.kindViews, incoming.kindViews
	before, pins := owner.Bytes(), registry.Stats().ActivePins
	refusals, succeeded := 0, false
	for allowance := uint64(0); allowance < 1<<20; allowance += 512 {
		budget.cap = before + allowance
		err = parent.Merge(incoming)
		if err == nil {
			succeeded = true
			break
		}
		if !errors.Is(err, retainedalloc.ErrCapacity) {
			t.Fatalf("mixed admission %d: %v", allowance, err)
		}
		refusals++
		if parent.kindViews != original || incoming.kindViews != source || ResourceOwnerState(incoming.owner.Load()) != ResourceOwnerBuilder || owner.Bytes() != before || budget.bytes != before || registry.Stats().ActivePins != pins {
			t.Fatalf("mixed refusal changed original inputs/custody at %d", allowance)
		}
	}
	if !succeeded || refusals == 0 {
		t.Fatalf("mixed retry success=%v refusals=%d", succeeded, refusals)
	}
	merged, err := parent.Freeze()
	if err != nil {
		t.Fatal(err)
	}
	view := merged.kindViews.get(ResourceIndex)
	current := findStableResourceLogical(view.logical, oldEntry.token.logicalKey())
	kept := findStableResourceLogical(view.logical, untouchedToken.logicalKey())
	if current == nil || current.token != oldEntry.token || current.frontier.Bytes != 8 || current.logicalObligations.count != 65 || kept == nil || kept.token != untouchedToken || view.count != 3 || view.logicalMembershipCount != 67 || view.logicalObligationCount != 67 {
		t.Fatal("mixed merge rebuilt old pins or lost exact aggregate coverage")
	}
	if held.kindViews.get(ResourceIndex).logical.entry != oldEntry || oldEntry.logicalObligations.count != 64 || oldEntry.frontier.Bytes != 4 {
		t.Fatal("mixed merge changed held original history")
	}
	if _, found := findStableLogicalObligationIndex(current.outgoing.index, obligation(66), nil); !found {
		t.Fatal("new obligation absent from original physical history")
	}
	if _, found := findStableLogicalObligationIndex(oldEntry.outgoing.index, obligation(66), nil); found {
		t.Fatal("new obligation leaked into held history")
	}
	// End every borrowed entry alias before the real original edges are dropped.
	oldEntry, current, kept, untouchedToken = nil, nil, nil, nil
	view = stableResourceKindView{}
	original, source = nil, nil
	merged.Release()
	incoming.Release()
	old.Release()
	untouched.Release()
	delta.Release()
	fresh.Release()
	parent.Abandon()
	incomingBuilder.Abandon()
	if held.Len() != 1 || registry.Stats().ActivePins != 1 {
		t.Fatal("mixed cleanup lost independently held original pin")
	}
	held.Release()
	if owner.Bytes() != baseline || budget.bytes != baseline || registry.Stats().ActivePins != 0 {
		t.Fatalf("mixed final drain owner=%d budget=%d baseline=%d pins=%d", owner.Bytes(), budget.bytes, baseline, registry.Stats().ActivePins)
	}
}

func TestRebuildOwnedResourceKindCollisionHashIndexEdgeCases(t *testing.T) {
	makeBacking := func(owner *retainedalloc.Owner, registry *IdentityPinRegistry, file *os.File, specs []StableResourceSpec) *resourceKindBacking {
		t.Helper()
		var view stableResourceKindView
		for _, spec := range specs {
			spec.MetadataOwner = owner
			spec.PinRegistry = registry
			spec.File = file
			if err := registry.Observe(spec.StableIdentityOverride); err != nil {
				t.Fatal(err)
			}
			id := spec.StableIdentityOverride
			t.Cleanup(func() { _ = registry.Unobserve(id) })
			token, err := NewStableResourceToken(spec)
			if err != nil {
				t.Fatal(err)
			}
			backing, err := newOwnedResourceEntry(owner, token)
			if err != nil {
				token.Release()
				t.Fatal(err)
			}
			if err = token.claim(ResourceOwnerShared); err != nil {
				backing.release()
				token.Release()
				t.Fatal(err)
			}
			leaf, err := appendOwnedResourceEntryToView(&view, backing, owner)
			if err != nil {
				backing.release()
				t.Fatal(err)
			}
			leaf.entries = backing.entries[:1:1]
			backing.release()
		}
		kinds, err := newResourceKindBacking(owner, []resourceKindCell{{kind: specs[0].Kind, view: view}})
		if err != nil {
			releaseStableResourceKindView(view)
			t.Fatal(err)
		}
		return kinds
	}
	physID := func(n uint64) StableIdentity {
		var oid [16]byte
		binary.LittleEndian.PutUint64(oid[:], n)
		return StableIdentity{Platform: "hash-edge-test", ObjectID: oid}
	}

	t.Run("logical_key_conflict", func(t *testing.T) {
		var owner retainedalloc.Owner
		owner.Initialize(0)
		registry := NewIdentityPinRegistry()
		defer registry.Close()
		file := writeStableResourceFixture(t, t.TempDir(), "conflict.bin", "12345678")
		left := makeBacking(&owner, registry, file, []StableResourceSpec{{
			Kind: ResourceIndex, LogicalLane: "lane-a", ResourceID: "r1", DiagnosticPath: "r1",
			Generation: 1, Frontier: DurableFrontier{Bytes: 4}, Reachability: ReachabilityIndexFile,
			StableIdentityOverride: physID(1),
		}})
		right := makeBacking(&owner, registry, file, []StableResourceSpec{{
			Kind: ResourceIndex, LogicalLane: "lane-a", ResourceID: "r1", DiagnosticPath: "r1",
			Generation: 1, Frontier: DurableFrontier{Bytes: 8}, Reachability: ReachabilityIndexFile,
			StableIdentityOverride: physID(2),
		}})
		merged, err := rebuildOwnedResourceKindCollision(left, right, &owner)
		if !errors.Is(err, ErrResourceConflict) || merged != nil {
			t.Fatalf("expected ErrResourceConflict, got merged=%v err=%v", merged, err)
		}
		left.release()
		right.release()
		if owner.Bytes() != 0 || registry.Stats().ActivePins != 0 {
			t.Fatalf("leak after logical conflict: bytes=%d pins=%d", owner.Bytes(), registry.Stats().ActivePins)
		}
	})

	t.Run("coalesce_updates_logical_index_and_detects_new_key_conflict", func(t *testing.T) {
		var owner retainedalloc.Owner
		owner.Initialize(0)
		registry := NewIdentityPinRegistry()
		defer registry.Close()
		file := writeStableResourceFixture(t, t.TempDir(), "shift.bin", "12345678")
		// Left has physID(1) at lane "z". Right coalesces physID(1) with lane "a"
		// (moving canonical logical key from "z" -> "a"), then introduces physID(2)
		// at lane "z" (must succeed because "z" was deleted from logical index!).
		left := makeBacking(&owner, registry, file, []StableResourceSpec{{
			Kind: ResourceIndex, LogicalLane: "z", ResourceID: "r1", DiagnosticPath: "r1",
			Generation: 1, Frontier: DurableFrontier{Bytes: 4}, Reachability: ReachabilityIndexFile,
			StableIdentityOverride: physID(1),
		}})
		right := makeBacking(&owner, registry, file, []StableResourceSpec{
			{
				Kind: ResourceIndex, LogicalLane: "a", ResourceID: "r1", DiagnosticPath: "r1",
				Generation: 1, Frontier: DurableFrontier{Bytes: 8}, Reachability: ReachabilityIndexFile,
				StableIdentityOverride: physID(1),
			},
			{
				Kind: ResourceIndex, LogicalLane: "z", ResourceID: "r1", DiagnosticPath: "r1",
				Generation: 1, Frontier: DurableFrontier{Bytes: 8}, Reachability: ReachabilityIndexFile,
				StableIdentityOverride: physID(2),
			},
		})
		merged, err := rebuildOwnedResourceKindCollision(left, right, &owner)
		if err != nil {
			t.Fatalf("unexpected error after logical key shift: %v", err)
		}
		if got := merged.get(ResourceIndex).count; got != 2 {
			t.Fatalf("expected 2 entries, got %d", got)
		}
		// Now merging a different physical identity at the new canonical lane "a" must conflict.
		conflictRight := makeBacking(&owner, registry, file, []StableResourceSpec{{
			Kind: ResourceIndex, LogicalLane: "a", ResourceID: "r1", DiagnosticPath: "r1",
			Generation: 1, Frontier: DurableFrontier{Bytes: 8}, Reachability: ReachabilityIndexFile,
			StableIdentityOverride: physID(3),
		}})
		bad, err := rebuildOwnedResourceKindCollision(merged, conflictRight, &owner)
		if !errors.Is(err, ErrResourceConflict) || bad != nil {
			t.Fatalf("expected ErrResourceConflict on shifted logical key, got bad=%v err=%v", bad, err)
		}
		conflictRight.release()
		merged.release()
		left.release()
		right.release()
		if owner.Bytes() != 0 || registry.Stats().ActivePins != 0 {
			t.Fatalf("leak after logical shift test: bytes=%d pins=%d", owner.Bytes(), registry.Stats().ActivePins)
		}
	})

	t.Run("immutable_multi_generation_and_digest_conflict", func(t *testing.T) {
		var owner retainedalloc.Owner
		owner.Initialize(0)
		registry := NewIdentityPinRegistry()
		defer registry.Close()
		file := writeStableResourceFixture(t, t.TempDir(), "pack.bin", "12345678")
		digestA := [32]byte{1}
		digestB := [32]byte{2}
		left := makeBacking(&owner, registry, file, []StableResourceSpec{{
			Kind: ResourceOuterLeafPack, LogicalLane: "packs", ResourceID: "p1", DiagnosticPath: "p1",
			Generation: 1, Frontier: DurableFrontier{Bytes: 4}, Digest: digestA,
			Reachability: ReachabilityOuterLeafPackedPointer, StableIdentityOverride: physID(10),
		}})
		// Same physical identity, different generation, same digest -> kept separate (count == 2).
		rightGen2 := makeBacking(&owner, registry, file, []StableResourceSpec{{
			Kind: ResourceOuterLeafPack, LogicalLane: "packs", ResourceID: "p2", DiagnosticPath: "p2",
			Generation: 2, Frontier: DurableFrontier{Bytes: 4}, Digest: digestA,
			Reachability: ReachabilityOuterLeafPackedPointer, StableIdentityOverride: physID(10),
		}})
		merged, err := rebuildOwnedResourceKindCollision(left, rightGen2, &owner)
		if err != nil {
			t.Fatalf("multi-generation immutable failed: %v", err)
		}
		if got := merged.get(ResourceOuterLeafPack).count; got != 2 {
			t.Fatalf("expected 2 generations kept separate, got %d", got)
		}
		// Same physical identity, different generation, conflicting digest -> ErrResourceConflict.
		rightBadDigest := makeBacking(&owner, registry, file, []StableResourceSpec{{
			Kind: ResourceOuterLeafPack, LogicalLane: "packs", ResourceID: "p3", DiagnosticPath: "p3",
			Generation: 3, Frontier: DurableFrontier{Bytes: 4}, Digest: digestB,
			Reachability: ReachabilityOuterLeafPackedPointer, StableIdentityOverride: physID(10),
		}})
		bad, err := rebuildOwnedResourceKindCollision(merged, rightBadDigest, &owner)
		if !errors.Is(err, ErrResourceConflict) || bad != nil {
			t.Fatalf("expected ErrResourceConflict for immutable digest mismatch, got bad=%v err=%v", bad, err)
		}
		rightBadDigest.release()
		merged.release()
		rightGen2.release()
		left.release()
		if owner.Bytes() != 0 || registry.Stats().ActivePins != 0 {
			t.Fatalf("leak after immutable test: bytes=%d pins=%d", owner.Bytes(), registry.Stats().ActivePins)
		}
	})
}

func buildOwnedBenchKindBacking(b *testing.B, owner *retainedalloc.Owner, registry *IdentityPinRegistry, file *os.File, ids []uint64, lanePrefix string, frontierBytes uint64) *resourceKindBacking {
	b.Helper()
	var view stableResourceKindView
	for _, id := range ids {
		var objectID [16]byte
		binary.LittleEndian.PutUint64(objectID[:], id)
		identity := StableIdentity{Platform: "bench-coalesce", ObjectID: objectID}
		if err := registry.Observe(identity); err != nil {
			b.Fatal(err)
		}
		b.Cleanup(func() { _ = registry.Unobserve(identity) })
		token, err := NewStableResourceToken(StableResourceSpec{
			MetadataOwner:          owner,
			PinRegistry:            registry,
			Kind:                   ResourceIndex,
			LogicalLane:            fmt.Sprintf("%s-%d", lanePrefix, id),
			ResourceID:             fmt.Sprintf("index-%d.db", id),
			DiagnosticPath:         "index.db",
			Generation:             1,
			File:                   file,
			Frontier:               DurableFrontier{Bytes: frontierBytes},
			Reachability:           ReachabilityIndexFile,
			StableIdentityOverride: identity,
		})
		if err != nil {
			b.Fatal(err)
		}
		backing, err := newOwnedResourceEntry(owner, token)
		if err != nil {
			token.Release()
			b.Fatal(err)
		}
		if err = token.claim(ResourceOwnerShared); err != nil {
			backing.release()
			token.Release()
			b.Fatal(err)
		}
		leaf, err := appendOwnedResourceEntryToView(&view, backing, owner)
		if err != nil {
			backing.release()
			b.Fatal(err)
		}
		leaf.entries = backing.entries[:1:1]
		backing.release()
	}
	kinds, err := newResourceKindBacking(owner, []resourceKindCell{{kind: ResourceIndex, view: view}})
	if err != nil {
		releaseStableResourceKindView(view)
		b.Fatal(err)
	}
	return kinds
}

func BenchmarkRebuildOwnedResourceKindCollision(b *testing.B) {
	for _, n := range []int{64, 256, 1024} {
		b.Run(fmt.Sprintf("N=%d", n), func(b *testing.B) {
			var owner retainedalloc.Owner
			owner.Initialize(0)
			registry := NewIdentityPinRegistry()
			defer registry.Close()
			file := writeStableResourceFixture(b, b.TempDir(), "bench.bin", "12345678")
			leftIDs := make([]uint64, n)
			for i := range leftIDs {
				leftIDs[i] = uint64(i + 1)
			}
			// Half of right coalesces with left (same physical identity, different lane),
			// half introduces new distinct physical identities.
			rightCount := n
			rightIDs := make([]uint64, rightCount)
			for i := 0; i < rightCount/2; i++ {
				rightIDs[i] = uint64(i + 1)
			}
			for i := rightCount / 2; i < rightCount; i++ {
				rightIDs[i] = uint64(n + i + 1)
			}
			left := buildOwnedBenchKindBacking(b, &owner, registry, file, leftIDs, "left", 4)
			defer left.release()
			right := buildOwnedBenchKindBacking(b, &owner, registry, file, rightIDs, "right", 8)
			defer right.release()
			beforeBytes := owner.Bytes()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				merged, err := rebuildOwnedResourceKindCollision(left, right, &owner)
				if err != nil {
					b.Fatal(err)
				}
				merged.release()
			}
			b.StopTimer()
			if owner.Bytes() != beforeBytes {
				b.Fatalf("owner bytes leaked: got %d want %d", owner.Bytes(), beforeBytes)
			}
		})
	}
}
