package txnhistory

import (
	"errors"
	"fmt"
	"testing"
)

func TestCapacityBarrierEffectMatchesOverflowSemantics(t *testing.T) {
	if MaxJournalCapacity != 65536 {
		t.Fatalf("MaxJournalCapacity=%d, want 65536", MaxJournalCapacity)
	}

	const capacity = 64
	const maxBytes = 1 << 20

	nsA := Namespace{Kind: CollectionNamespace, Collection: 7, Domain: 1, Interpretation: 1}
	nsB := Namespace{Kind: CollectionNamespace, Collection: 7, Domain: 4, Interpretation: 1}
	nsC := Namespace{Kind: CollectionNamespace, Collection: 7, Domain: 5, Interpretation: 1}
	nsUntouched := Namespace{Kind: CollectionNamespace, Collection: 7, Domain: 9, Interpretation: 1}
	nsOtherColl := Namespace{Kind: CollectionNamespace, Collection: 8, Domain: 1, Interpretation: 1}

	overflowPoints := make([]Effect, 0, capacity+36)
	for i := 0; i < 40; i++ {
		overflowPoints = append(overflowPoints, Effect{
			Namespace: nsA,
			Kind:      PointEffect,
			Key:       []byte(fmt.Sprintf("a-%03d", i)),
		})
	}
	for i := 0; i < 30; i++ {
		overflowPoints = append(overflowPoints, Effect{
			Namespace: nsB,
			Kind:      PointEffect,
			Key:       []byte(fmt.Sprintf("b-%03d", i)),
		})
	}
	for i := 0; i < 30; i++ {
		overflowPoints = append(overflowPoints, Effect{
			Namespace: nsC,
			Kind:      PointEffect,
			Key:       []byte(fmt.Sprintf("c-%03d", i)),
		})
	}

	preCollapsed := []Effect{
		{Namespace: nsA, Kind: CapacityBarrierEffect},
		{Namespace: nsB, Kind: CapacityBarrierEffect},
		{Namespace: nsC, Kind: CapacityBarrierEffect},
	}

	if got := PreparationAllocationSizes(capacity, maxBytes, nil, nil, false, overflowPoints); got != ([5]uint64{}) {
		t.Fatalf("overflow PreparationAllocationSizes=%v, want zero", got)
	}
	if got := PreparationAllocationSizes(capacity, maxBytes, nil, nil, false, preCollapsed); got != ([5]uint64{}) {
		t.Fatalf("preCollapsed PreparationAllocationSizes=%v, want zero", got)
	}
	// Non-nil Key/End on CapacityBarrierEffect must also ignore key bytes.
	withIgnoredKeys := []Effect{{Namespace: nsA, Kind: CapacityBarrierEffect, Key: []byte("ignored"), End: []byte("ignored-end")}}
	if got := PreparationAllocationSizes(capacity, maxBytes, nil, nil, false, withIgnoredKeys); got != ([5]uint64{}) {
		t.Fatalf("CapacityBarrierEffect with keys PreparationAllocationSizes=%v, want zero", got)
	}

	var preCollapsedAdmits int
	hOverflow, err := New(capacity, maxBytes, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer hOverflow.Close()

	hPreCollapsed, err := New(capacity, maxBytes, func(_, _, _, _, _ uint64) (Lease, error) {
		preCollapsedAdmits++
		return nil, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer hPreCollapsed.Close()
	preCollapsedAdmits = 0

	p1, err := hOverflow.PrepareEffects(nil, nil, false, overflowPoints)
	if err != nil {
		t.Fatalf("overflow PrepareEffects: %v", err)
	}
	if !hOverflow.Install(p1, 1) {
		t.Fatal("overflow Install returned false")
	}

	p2, err := hPreCollapsed.PrepareEffects(nil, nil, false, preCollapsed)
	if err != nil {
		t.Fatalf("preCollapsed PrepareEffects: %v", err)
	}
	if preCollapsedAdmits != 0 {
		t.Fatalf("preCollapsed PrepareEffects admitted arena %d times, want 0", preCollapsedAdmits)
	}
	if !hPreCollapsed.Install(p2, 1) {
		t.Fatal("preCollapsed Install returned false")
	}

	gotStatsOverflow := hOverflow.BarrierStats()
	gotStatsPre := hPreCollapsed.BarrierStats()
	if gotStatsOverflow != gotStatsPre {
		t.Fatalf("BarrierStats mismatch: overflow=%+v preCollapsed=%+v", gotStatsOverflow, gotStatsPre)
	}
	if gotStatsPre.EffectCapacity != 3 || gotStatsPre.LogicalReplacement != 0 || gotStatsPre.ByteCapacity != 0 || gotStatsPre.Active {
		t.Fatalf("unexpected BarrierStats: %+v", gotStatsPre)
	}

	ovCount, ovBytes, ovFloor := hOverflow.State()
	preCount, preBytes, preFloor := hPreCollapsed.State()
	if ovCount != preCount || ovBytes != preBytes || ovFloor != preFloor {
		t.Fatalf("State mismatch: overflow=(%d,%d,%d) preCollapsed=(%d,%d,%d)", ovCount, ovBytes, ovFloor, preCount, preBytes, preFloor)
	}

	ovPts, ovRng, ovBar := hOverflow.Counts()
	prePts, preRng, preBar := hPreCollapsed.Counts()
	if ovPts != prePts || ovRng != preRng || ovBar != preBar {
		t.Fatalf("Counts mismatch: overflow=(%d,%d,%v) preCollapsed=(%d,%d,%v)", ovPts, ovRng, ovBar, prePts, preRng, preBar)
	}

	for _, start := range []uint64{0, 1} {
		for _, ns := range []Namespace{{}, nsA, nsB, nsC, nsUntouched, nsOtherColl} {
			ovPt := hOverflow.PointChangedIn(start, ns, []byte("probe-key"))
			prePt := hPreCollapsed.PointChangedIn(start, ns, []byte("probe-key"))
			if ovPt != prePt {
				t.Fatalf("PointChangedIn(start=%d, ns=%+v): overflow=%v preCollapsed=%v", start, ns, ovPt, prePt)
			}
			ovRngChg := hOverflow.RangeChangedIn(start, ns, []byte("a"), []byte("z"))
			preRngChg := hPreCollapsed.RangeChangedIn(start, ns, []byte("a"), []byte("z"))
			if ovRngChg != preRngChg {
				t.Fatalf("RangeChangedIn(start=%d, ns=%+v): overflow=%v preCollapsed=%v", start, ns, ovRngChg, preRngChg)
			}
		}
	}
	if !hPreCollapsed.PointChangedIn(0, nsA, []byte("any")) ||
		!hPreCollapsed.PointChangedIn(0, nsB, []byte("any")) ||
		!hPreCollapsed.PointChangedIn(0, nsC, []byte("any")) {
		t.Fatal("affected namespaces did not report conflict")
	}
	if hPreCollapsed.PointChangedIn(0, nsUntouched, []byte("any")) ||
		hPreCollapsed.PointChangedIn(0, nsOtherColl, []byte("any")) ||
		hPreCollapsed.PointChanged(0, []byte("any")) {
		t.Fatal("unaffected namespace falsely reported conflict")
	}
}

func TestCapacityBarrierEffectDependenciesAndValidation(t *testing.T) {
	h, err := New(32, 1<<20, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()

	rows := Namespace{Kind: CollectionNamespace, Collection: 1, Domain: 1, Interpretation: 1}
	idx := Namespace{Kind: CollectionNamespace, Collection: 1, Domain: 4, Interpretation: 1}
	other := Namespace{Kind: CollectionNamespace, Collection: 1, Domain: 5, Interpretation: 1}

	invalidKinds := []EffectKind{0, CapacityBarrierEffect + 1, 255}
	for _, kind := range invalidKinds {
		if _, err := h.PrepareEffects(nil, nil, false, []Effect{{Namespace: rows, Kind: kind}}); !errors.Is(err, ErrInvalidEffect) {
			t.Fatalf("PrepareEffects(kind=%d) err=%v, want ErrInvalidEffect", kind, err)
		}
		if _, err := h.DependenciesChanged(0, []Dependency{{Namespace: rows, Kind: kind}}); !errors.Is(err, ErrInvalidEffect) {
			t.Fatalf("DependenciesChanged(kind=%d) err=%v, want ErrInvalidEffect", kind, err)
		}
		if err := h.ValidateCurrentDependencies(0, []Dependency{{Namespace: rows, Kind: kind}}); !errors.Is(err, ErrInvalidEffect) {
			t.Fatalf("ValidateCurrentDependencies(kind=%d) err=%v, want ErrInvalidEffect", kind, err)
		}
	}

	// ValidateCurrentDependencies accepts CapacityBarrierEffect.
	capDepIdx := Dependency{Namespace: idx, Kind: CapacityBarrierEffect}
	capDepOther := Dependency{Namespace: other, Kind: CapacityBarrierEffect}
	if err := h.ValidateCurrentDependencies(0, []Dependency{capDepIdx, capDepOther}); err != nil {
		t.Fatalf("ValidateCurrentDependencies(CapacityBarrierEffect): %v", err)
	}

	// Install a point in rows at seq=1, then check OnlyPointChanged with a
	// CapacityBarrierEffect dependency on an untouched namespace.
	rowDep := Dependency{Namespace: rows, Kind: PointEffect, Key: []byte("k1")}
	installEffects(t, h, 1, rowDep)

	if changed, err := h.DependenciesChanged(0, []Dependency{capDepOther}); err != nil || changed {
		t.Fatalf("DependenciesChanged(untouched CapacityBarrierEffect) = (%v, %v), want (false, nil)", changed, err)
	}
	if !h.OnlyPointChanged(0, rowDep, []Dependency{rowDep, capDepOther}, []Dependency{rowDep, capDepOther}) {
		t.Fatal("OnlyPointChanged rejected untouched CapacityBarrierEffect dependency/effect")
	}

	// Install a point in idx at seq=2; now capDepIdx must report changed=true.
	installEffects(t, h, 2, Effect{Namespace: idx, Kind: PointEffect, Key: []byte("i1")})
	if changed, err := h.DependenciesChanged(1, []Dependency{capDepIdx}); err != nil || !changed {
		t.Fatalf("DependenciesChanged(changed CapacityBarrierEffect) = (%v, %v), want (true, nil)", changed, err)
	}
	if h.OnlyPointChanged(0, rowDep, []Dependency{rowDep, capDepIdx}, nil) {
		t.Fatal("OnlyPointChanged missed changed CapacityBarrierEffect dependency")
	}

	// Installing CapacityBarrierEffect in rows must block OnlyPointChanged on rows.
	installEffects(t, h, 3, Effect{Namespace: rows, Kind: CapacityBarrierEffect})
	if h.OnlyPointChanged(0, rowDep, []Dependency{rowDep}, nil) {
		t.Fatal("OnlyPointChanged ignored installed CapacityBarrierEffect in row namespace")
	}
	if got := h.BarrierStats(); got.EffectCapacity != 1 || got.LogicalReplacement != 0 {
		t.Fatalf("BarrierStats after collection CapacityBarrierEffect = %+v, want EffectCapacity=1", got)
	}

	// Raw-namespace CapacityBarrierEffect activates global barrierSeq and BarrierConflict.
	installEffects(t, h, 4, Effect{Namespace: Namespace{}, Kind: CapacityBarrierEffect})
	if !h.BarrierConflict(3) {
		t.Fatal("raw CapacityBarrierEffect did not trigger BarrierConflict")
	}
	if got := h.BarrierStats(); got.EffectCapacity != 2 || !got.Active || got.Conflicts != 1 {
		t.Fatalf("BarrierStats after raw CapacityBarrierEffect = %+v, want EffectCapacity=2 Active=true Conflicts=1", got)
	}
}
