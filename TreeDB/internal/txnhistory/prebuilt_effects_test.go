package txnhistory

import (
	"fmt"
	"testing"
)

func TestPreparePrebuiltEffectsParityAndRetryReuse(t *testing.T) {
	ns1 := Namespace{Kind: CollectionNamespace, Collection: 1, Domain: 1, Interpretation: 1}
	ns2 := Namespace{Kind: CollectionNamespace, Collection: 1, Domain: 4, Interpretation: 1}

	effects := make([]Effect, 0, 200)
	for i := 0; i < 100; i++ {
		effects = append(effects, Effect{
			Namespace: ns1,
			Kind:      PointEffect,
			Key:       []byte(fmt.Sprintf("p-%04d", i)),
		})
	}
	// Intentionally include unsorted secondary keys + duplicate to exercise sorting/dedup.
	for i := 99; i >= 0; i-- {
		effects = append(effects, Effect{
			Namespace: ns2,
			Kind:      PointEffect,
			Key:       []byte(fmt.Sprintf("s-%04d", i)),
		})
	}
	effects = append(effects, Effect{Namespace: ns2, Kind: PointEffect, Key: []byte("s-0050")})

	if sizes, ok := MeasurePrebuiltEffects(effects); !ok || sizes[0] == 0 || sizes[1] == 0 {
		t.Fatalf("MeasurePrebuiltEffects=(%v,%v) want non-zero sizes", sizes, ok)
	}
	prebuilt, err := BuildPrebuiltEffects(effects)
	if err != nil || prebuilt == nil {
		t.Fatalf("BuildPrebuiltEffects: %v", err)
	}

	h1, err := New(1024, 1<<20, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer h1.Close()
	h2, err := New(1024, 1<<20, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer h2.Close()

	// Cancel once on h2 to verify prebuilt effects remain intact for retry reuse.
	canceled, err := h2.PreparePrebuiltEffects(prebuilt)
	if err != nil {
		t.Fatalf("first PreparePrebuiltEffects: %v", err)
	}
	canceled.Cancel()

	p1, err := h1.PrepareEffects(nil, nil, false, effects)
	if err != nil {
		t.Fatalf("PrepareEffects: %v", err)
	}
	p2, err := h2.PreparePrebuiltEffects(prebuilt)
	if err != nil {
		t.Fatalf("second PreparePrebuiltEffects: %v", err)
	}
	if !h1.Install(p1, 1) || !h2.Install(p2, 1) {
		t.Fatalf("Install failed")
	}
	// Release() BEFORE lookups so the test proves installed keys survive Release().
	prebuilt.Release()

	for _, ns := range []Namespace{ns1, ns2} {
		for _, k := range []string{"p-0000", "p-0099", "s-0000", "s-0050", "s-0099", "missing"} {
			got1 := h1.PointChangedIn(0, ns, []byte(k))
			got2 := h2.PointChangedIn(0, ns, []byte(k))
			if got1 != got2 {
				t.Fatalf("PointChangedIn(ns=%+v, key=%q): ref=%v prebuilt=%v", ns, k, got1, got2)
			}
		}
	}

	// Capacity-collapse parity on a tiny ring.
	smallPrebuilt, err := BuildPrebuiltEffects(effects)
	if err != nil || smallPrebuilt == nil {
		t.Fatalf("BuildPrebuiltEffects(small): %v", err)
	}
	defer smallPrebuilt.Release()
	small1, err := New(16, 4096, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer small1.Close()
	small2, err := New(16, 4096, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer small2.Close()
	sp1, err := small1.PrepareEffects(nil, nil, false, effects)
	if err != nil {
		t.Fatalf("small PrepareEffects: %v", err)
	}
	sp2, err := small2.PreparePrebuiltEffects(smallPrebuilt)
	if err != nil {
		t.Fatalf("small PreparePrebuiltEffects: %v", err)
	}
	if !small1.Install(sp1, 1) || !small2.Install(sp2, 1) {
		t.Fatalf("small Install failed")
	}
	if small1.PointChangedIn(0, ns1, []byte("any")) != small2.PointChangedIn(0, ns1, []byte("any")) ||
		small1.PointChangedIn(0, ns2, []byte("any")) != small2.PointChangedIn(0, ns2, []byte("any")) {
		t.Fatalf("collapsed barrier parity mismatch")
	}
}

func TestBuildPrebuiltEffectsMultiNamespaceAndOrder(t *testing.T) {
	// Exercise >8 namespaces (spilling past uniqueNS[8]), run-length namespace
	// caching, strictly-sorted all-point fast path, and out-of-order namespace
	// fallback.
	const nsCount = 19
	const perNS = 32
	sorted := make([]Effect, 0, nsCount*perNS)
	for nsIdx := 0; nsIdx < nsCount; nsIdx++ {
		ns := Namespace{Kind: CollectionNamespace, Collection: 7, Domain: uint64(nsIdx + 1), Interpretation: 1}
		for i := 0; i < perNS; i++ {
			sorted = append(sorted, Effect{
				Namespace: ns,
				Kind:      PointEffect,
				Key:       []byte(fmt.Sprintf("k%02d-%04d", nsIdx, i)),
			})
		}
	}
	sizes, ok := MeasurePrebuiltEffects(sorted)
	if !ok {
		t.Fatalf("MeasurePrebuiltEffects failed")
	}
	pb, err := BuildPrebuiltEffects(sorted)
	if err != nil || pb == nil {
		t.Fatalf("BuildPrebuiltEffects: %v", err)
	}
	defer pb.Release()
	if len(pb.namespaces) != nsCount {
		t.Fatalf("namespaces=%d want %d", len(pb.namespaces), nsCount)
	}
	if len(pb.effects) != len(sorted) {
		t.Fatalf("effects=%d want %d", len(pb.effects), len(sorted))
	}
	if pb.keyBytes != sizes[0] {
		t.Fatalf("keyBytes=%d want measured %d", pb.keyBytes, sizes[0])
	}

	// Reverse namespace order + duplicate key to verify unsorted fallback matches.
	unsorted := make([]Effect, len(sorted)+1)
	for i := range sorted {
		unsorted[i] = sorted[len(sorted)-1-i]
	}
	unsorted[len(sorted)] = sorted[0]
	pb2, err := BuildPrebuiltEffects(unsorted)
	if err != nil || pb2 == nil {
		t.Fatalf("BuildPrebuiltEffects unsorted: %v", err)
	}
	defer pb2.Release()
	if len(pb2.namespaces) != nsCount || len(pb2.effects) != len(sorted) {
		t.Fatalf("unsorted namespaces=%d effects=%d want %d/%d", len(pb2.namespaces), len(pb2.effects), nsCount, len(sorted))
	}
	for i := range pb.effects {
		if pb.effects[i].namespace != pb2.effects[i].namespace || pb.effects[i].key != pb2.effects[i].key {
			t.Fatalf("sorted vs unsorted mismatch at %d: %+v vs %+v", i, pb.effects[i], pb2.effects[i])
		}
	}
}
