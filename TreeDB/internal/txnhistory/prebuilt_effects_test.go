package txnhistory

import (
	"fmt"
	"sync"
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

func TestPrebuiltEffectsPreparationAllocationSizesMatchesAdmit(t *testing.T) {
	ns := Namespace{Kind: CollectionNamespace, Collection: 3, Domain: 1, Interpretation: 1}
	makeEffects := func(n int) []Effect {
		out := make([]Effect, n)
		for i := range out {
			out[i] = Effect{Namespace: ns, Kind: PointEffect, Key: []byte(fmt.Sprintf("k-%06d", i))}
		}
		return out
	}

	for _, tc := range []struct {
		name     string
		ring     int
		maxBytes uint64
		count    int
		wantZero bool
	}{
		{"small-indexed", 256, 1 << 20, 16, false},
		{"bulk-external", 256, 1 << 20, 96, false},
		{"effect-collapse", 64, 1 << 20, 96, true},
		{"byte-collapse", 256, 512, 96, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pb, err := BuildPrebuiltEffects(makeEffects(tc.count))
			if err != nil || pb == nil {
				t.Fatalf("BuildPrebuiltEffects: %v", err)
			}
			defer pb.Release()

			var calls [][5]uint64
			h, err := New(tc.ring, tc.maxBytes, func(a, b, c, d, e uint64) (Lease, error) {
				calls = append(calls, [5]uint64{a, b, c, d, e})
				return nil, nil
			})
			if err != nil {
				t.Fatal(err)
			}
			defer h.Close()
			calls = nil

			sizes := pb.PreparationAllocationSizes(tc.ring, tc.maxBytes)
			if tc.wantZero && sizes != ([5]uint64{}) {
				t.Fatalf("sizes=%v want zero", sizes)
			}
			if !tc.wantZero && sizes == ([5]uint64{}) {
				t.Fatalf("sizes=zero want non-zero")
			}

			prep, err := h.PreparePrebuiltEffects(pb)
			if err != nil {
				t.Fatalf("PreparePrebuiltEffects: %v", err)
			}
			defer prep.Cancel()
			if tc.wantZero {
				if len(calls) != 0 {
					t.Fatalf("collapsed PreparePrebuiltEffects admitted %v", calls)
				}
			} else if len(calls) != 1 || calls[0] != sizes {
				t.Fatalf("admit=%v want %v", calls, sizes)
			}
		})
	}
}

func TestPrebuiltEffectsExternalBulkChunkParityEvictionAndRace(t *testing.T) {
	const ringSize = 256
	ref, err := New(ringSize, 4<<20, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer ref.Close()
	got, err := New(ringSize, 4<<20, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer got.Close()

	ns1 := Namespace{Kind: CollectionNamespace, Collection: 1, Domain: 0, Interpretation: 1}
	ns2 := Namespace{Kind: CollectionNamespace, Collection: 1, Domain: 1, Interpretation: 1}
	ns3 := Namespace{Kind: CollectionNamespace, Collection: 2, Domain: 0, Interpretation: 1}

	seq := uint64(0)
	var wg sync.WaitGroup
	for step := 0; step < 30; step++ {
		count := 80 + (step%3)*32 // forces frequent wrap-around evictions on 256-slot ring
		effects := make([]Effect, 0, count+2)
		for i := 0; i < count; i++ {
			ns := ns1
			if i%3 == 1 {
				ns = ns2
			} else if i%3 == 2 {
				ns = ns3
			}
			effects = append(effects, Effect{
				Namespace: ns,
				Kind:      PointEffect,
				Key:       []byte(fmt.Sprintf("k-%04d", (step*41+i*5)%400)),
			})
		}
		if step%4 == 0 {
			effects = append(effects, Effect{
				Namespace: ns2,
				Kind:      RangeEffect,
				Key:       []byte("k-0100"),
				End:       []byte("k-0120"),
			})
		}

		pb, err := BuildPrebuiltEffects(effects)
		if err != nil || pb == nil {
			t.Fatalf("step %d BuildPrebuiltEffects: %v", step, err)
		}

		pRef, err := ref.PrepareEffects(nil, nil, false, effects)
		if err != nil {
			t.Fatalf("step %d ref PrepareEffects: %v", step, err)
		}
		pGot, err := got.PreparePrebuiltEffects(pb)
		if err != nil {
			t.Fatalf("step %d got PreparePrebuiltEffects: %v", step, err)
		}
		seq++
		if !ref.Install(pRef, seq) || !got.Install(pGot, seq) {
			t.Fatalf("step %d Install failed", step)
		}
		// Release concurrently with subsequent steps to stress atomic refcounting under -race.
		wg.Add(1)
		go func(p *PrebuiltEffects) {
			defer wg.Done()
			p.Release()
			p.Release() // idempotent double-release check
		}(pb)

		// State and Counts must match PrepareEffects identically.
		rCount, rBytes, rFloor := ref.State()
		gCount, gBytes, gFloor := got.State()
		if rCount != gCount || rBytes != gBytes || rFloor != gFloor {
			t.Fatalf("step %d State mismatch: ref=(%d,%d,%d) got=(%d,%d,%d)", step, rCount, rBytes, rFloor, gCount, gBytes, gFloor)
		}
		rPts, rRng, rBar := ref.Counts()
		gPts, gRng, gBar := got.Counts()
		if rPts != gPts || rRng != gRng || rBar != gBar {
			t.Fatalf("step %d Counts mismatch: ref=(%d,%d,%v) got=(%d,%d,%v)", step, rPts, rRng, rBar, gPts, gRng, gBar)
		}

		starts := []uint64{rFloor, seq}
		if rFloor > 0 {
			starts = append(starts, rFloor-1)
		}
		if seq > rFloor {
			starts = append(starts, seq-1)
		}
		for _, st := range starts {
			for _, ns := range []Namespace{ns1, ns2, ns3} {
				for _, k := range []string{"k-0000", "k-0050", "k-0105", "k-0200", "k-0399", "missing"} {
					if ref.PointChangedIn(st, ns, []byte(k)) != got.PointChangedIn(st, ns, []byte(k)) {
						t.Fatalf("step %d PointChangedIn(st=%d, ns=%+v, k=%q) mismatch", step, st, ns, k)
					}
				}
				for _, rng := range [][2]string{{"k-0000", "k-0010"}, {"k-0095", "k-0110"}, {"k-0250", "k-0260"}, {"z-0000", "z-0010"}} {
					if ref.RangeChangedIn(st, ns, []byte(rng[0]), []byte(rng[1])) != got.RangeChangedIn(st, ns, []byte(rng[0]), []byte(rng[1])) {
						t.Fatalf("step %d RangeChangedIn(st=%d, ns=%+v, [%q,%q)) mismatch", step, st, ns, rng[0], rng[1])
					}
				}
			}
		}
	}
	wg.Wait()

	// Verify direct Evict() handles external bulk chunks cleanly.
	for got.count > 0 {
		got.Evict()
	}
	if n, b, _ := got.State(); n != 0 || b != 0 {
		t.Fatalf("after drain State=(%d,%d) want (0,0)", n, b)
	}
	if pts, rng, bar := got.Counts(); pts != 0 || rng != 0 || bar {
		t.Fatalf("after drain Counts=(%d,%d,%v) want (0,0,false)", pts, rng, bar)
	}
}

func BenchmarkHistoryInstallPrebuilt45kSteady(b *testing.B) {
	const ringSize = 65536
	const effectCount = 45000
	j, err := New(ringSize, 128<<20, nil)
	if err != nil {
		b.Fatal(err)
	}
	defer j.Close()

	ns := Namespace{Kind: CollectionNamespace, Collection: 1, Domain: 1, Interpretation: 1}
	raw := make([]Effect, effectCount)
	for i := range raw {
		raw[i] = Effect{
			Namespace: ns,
			Kind:      PointEffect,
			Key:       []byte(fmt.Sprintf("doc-%06d-idx-%02d", i/18, i%18)),
		}
	}
	const poolCount = 4
	prebuilts := make([]*PrebuiltEffects, poolCount)
	for i := range prebuilts {
		pb, err := BuildPrebuiltEffects(raw)
		if err != nil {
			b.Fatal(err)
		}
		prebuilts[i] = pb
		defer pb.Release()
	}

	seq := uint64(0)
	for i := 0; i < 2; i++ {
		p, err := j.PreparePrebuiltEffects(prebuilts[i%poolCount])
		if err != nil {
			b.Fatal(err)
		}
		seq++
		j.Install(p, seq)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		p, err := j.PreparePrebuiltEffects(prebuilts[i%poolCount])
		if err != nil {
			b.Fatal(err)
		}
		seq++
		if !j.Install(p, seq) {
			b.Fatal("Install failed")
		}
	}
}
