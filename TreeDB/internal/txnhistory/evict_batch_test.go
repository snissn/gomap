package txnhistory

import (
	"errors"
	"fmt"
	"math/rand"
	"testing"
	"unsafe"

	"github.com/snissn/gomap/TreeDB/batch"
)

func TestBatchEvictLatestCompactLayout(t *testing.T) {
	if got := unsafe.Sizeof(latest{}); got != 32 {
		t.Fatalf("sizeof(latest)=%d want 32 (2 entries per 64B cache line)", got)
	}
}

func TestBatchEvictExactConflictBoundaryAndLeases(t *testing.T) {
	for _, ringSize := range []int{256, 512, 4096} {
		t.Run(fmt.Sprintf("ring=%d", ringSize), func(t *testing.T) {
			var leases []*countedHistoryLease
			j, err := New(ringSize, 64<<20, func(a, b, c, d, e uint64) (Lease, error) {
				l := new(countedHistoryLease)
				leases = append(leases, l)
				return l, nil
			})
			if err != nil {
				t.Fatal(err)
			}
			defer j.Close()

			nsPrimary := Namespace{Kind: CollectionNamespace, Collection: 7, Domain: 0, Interpretation: 1}
			seq := uint64(0)
			keyFor := func(s uint64) []byte {
				return []byte(fmt.Sprintf("boundary-key-%08d", s))
			}

			// Fill ring to exact capacity with distinct native keys (each allocates a lease).
			for i := 0; i < ringSize; i++ {
				seq++
				p, err := j.PrepareEffects(nil, nil, false, []Effect{{
					Namespace: nsPrimary,
					Kind:      PointEffect,
					Key:       keyFor(seq),
				}})
				if err != nil || !j.Install(p, seq) {
					t.Fatalf("prefill seq=%d failed: %v", seq, err)
				}
			}
			if _, _, floor := j.State(); floor != 0 {
				t.Fatalf("prefill floor=%d want 0", floor)
			}

			// Trigger overflow + multiple wraparound cycles.
			totalCommits := uint64(ringSize*2 + ringSize/3)
			for seq < totalCommits {
				seq++
				p, err := j.PrepareEffects(nil, nil, false, []Effect{{
					Namespace: nsPrimary,
					Kind:      PointEffect,
					Key:       keyFor(seq),
				}})
				if err != nil || !j.Install(p, seq) {
					t.Fatalf("overflow seq=%d failed: %v", seq, err)
				}
			}

			verifyHistoryInvariants(t, j)
			count, usedBytes, floor := j.State()
			if floor == 0 || count == 0 || count > ringSize || usedBytes == 0 {
				t.Fatalf("unexpected post-overflow state: count=%d bytes=%d floor=%d", count, usedBytes, floor)
			}
			if err := j.Check(floor - 1); !errors.Is(err, ErrTooOld) {
				t.Fatalf("Check(floor-1=%d)=%v want ErrTooOld", floor-1, err)
			}
			if err := j.Check(floor); err != nil {
				t.Fatalf("Check(floor=%d)=%v want nil", floor, err)
			}

			// Evicted keys (seq <= floor) must NOT report changed at start=floor.
			for _, probeSeq := range []uint64{1, floor / 2, floor} {
				if j.PointChangedIn(floor, nsPrimary, keyFor(probeSeq)) {
					t.Fatalf("evicted key seq=%d reported changed at start=floor(%d)", probeSeq, floor)
				}
			}
			// Surviving keys (floor < s <= seq) MUST report changed at start=floor and unchanged at start=s.
			for s := floor + 1; s <= seq; s++ {
				if !j.PointChangedIn(floor, nsPrimary, keyFor(s)) {
					t.Fatalf("surviving key seq=%d missing at start=floor(%d)", s, floor)
				}
				if j.PointChangedIn(s, nsPrimary, keyFor(s)) {
					t.Fatalf("surviving key seq=%d falsely changed at start=%d", s, s)
				}
			}

			// Evicted leases must be closed exactly once; live leases still open.
			for s := uint64(1); s <= floor; s++ {
				// leases[0] is control lease; leases[s] is commit s.
				if leases[s].closes != 1 {
					t.Fatalf("evicted lease seq=%d closes=%d want 1", s, leases[s].closes)
				}
			}
			for s := floor + 1; s <= seq; s++ {
				if leases[s].closes != 0 {
					t.Fatalf("live lease seq=%d closes=%d want 0", s, leases[s].closes)
				}
			}

			j.Close()
			if c, b, _ := j.State(); c != 0 || b != 0 {
				t.Fatalf("post-close state=%d/%d want 0/0", c, b)
			}
			for i, l := range leases {
				if l.closes != 1 {
					t.Fatalf("post-close lease[%d] closes=%d want 1", i, l.closes)
				}
			}
		})
	}
}

func TestBatchEvictDuplicateSupersedingAndBulkExternalOracle(t *testing.T) {
	const ringSize = 512
	j, err := New(ringSize, 32<<20, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()

	type refEntry struct {
		ns          Namespace
		key, end    string
		rangeEffect bool
		barrier     bool
		endBounded  bool
		seq         uint64
	}
	var ref []refEntry
	var refFloor, refBarrierSeq uint64

	syncRef := func() {
		_, _, floor := j.State()
		refFloor = floor
		kept := ref[:0]
		for _, e := range ref {
			if e.seq > refFloor {
				kept = append(kept, e)
			}
		}
		ref = kept
	}
	refPointChanged := func(start uint64, ns Namespace, key string) bool {
		if start < refFloor || (ns == (Namespace{}) && refBarrierSeq > start) {
			return true
		}
		for _, e := range ref {
			if e.seq <= start || e.ns != ns {
				continue
			}
			if e.barrier {
				return true
			}
			if e.rangeEffect {
				if key >= e.key && (!e.endBounded || key < e.end) {
					return true
				}
			} else if e.key == key {
				return true
			}
		}
		return false
	}

	// Include >16 namespaces to exercise nsOverflow + nsMap paths too.
	namespaces := make([]Namespace, 0, 22)
	namespaces = append(namespaces, Namespace{}, Namespace{Kind: CatalogNamespace})
	for c := uint64(1); c <= 20; c++ {
		namespaces = append(namespaces, Namespace{Kind: CollectionNamespace, Collection: c, Domain: c % 3, Interpretation: 1})
	}

	hotKeys := make([]string, 32)
	for i := range hotKeys {
		hotKeys[i] = fmt.Sprintf("hot-%02d", i)
	}

	rng := rand.New(rand.NewSource(7448))
	seq := uint64(0)

	for step := 0; step < 1800; step++ {
		op := rng.Intn(100)
		switch {
		case op < 30:
			// Raw inline point (mix of distinct and hot duplicate keys).
			var k string
			if rng.Intn(2) == 0 {
				k = hotKeys[rng.Intn(len(hotKeys))]
			} else {
				k = fmt.Sprintf("raw-%06d", step)
			}
			p, err := j.Prepare([]batch.Entry{{Type: batch.OpPut, Key: []byte(k)}}, nil, false)
			if err != nil || !j.Install(p, seq+1) {
				t.Fatalf("step %d raw install failed: %v", step, err)
			}
			seq++
			ref = append(ref, refEntry{ns: Namespace{}, key: k, seq: seq})
		case op < 75:
			// Native 1..3 point effects across namespaces (ID Update One shape).
			cnt := 1 + rng.Intn(3)
			effs := make([]Effect, cnt)
			for i := 0; i < cnt; i++ {
				ns := namespaces[1+rng.Intn(len(namespaces)-1)]
				var k string
				if rng.Intn(3) == 0 {
					k = hotKeys[rng.Intn(len(hotKeys))]
				} else {
					k = fmt.Sprintf("nat-%06d-%d", step, i)
				}
				effs[i] = Effect{Namespace: ns, Kind: PointEffect, Key: []byte(k)}
			}
			p, err := j.PrepareEffects(nil, nil, false, effs)
			if err != nil || !j.Install(p, seq+1) {
				t.Fatalf("step %d native install failed: %v", step, err)
			}
			seq++
			for _, e := range effs {
				ref = append(ref, refEntry{ns: e.Namespace, key: string(e.Key), seq: seq})
			}
		case op < 85:
			// bulkExternalSlot PrebuiltEffects (>= 64 points).
			ns := namespaces[2+rng.Intn(len(namespaces)-2)]
			effs := make([]Effect, 72)
			for i := range effs {
				effs[i] = Effect{Namespace: ns, Kind: PointEffect, Key: []byte(fmt.Sprintf("bulk-%05d-%03d", step, i))}
			}
			pb, err := BuildPrebuiltEffects(effs)
			if err != nil {
				t.Fatalf("step %d BuildPrebuiltEffects: %v", step, err)
			}
			p, err := j.PreparePrebuiltEffects(pb)
			if err != nil || !j.Install(p, seq+1) {
				pb.Release()
				t.Fatalf("step %d prebuilt install failed: %v", step, err)
			}
			pb.Release()
			seq++
			for _, e := range effs {
				ref = append(ref, refEntry{ns: e.Namespace, key: string(e.Key), seq: seq})
			}
		case op < 95:
			// Native range effect.
			ns := namespaces[2+rng.Intn(len(namespaces)-2)]
			lo := "hot-05"
			hi := "hot-15"
			p, err := j.PrepareEffects(nil, nil, false, []Effect{{Namespace: ns, Kind: RangeEffect, Key: []byte(lo), End: []byte(hi)}})
			if err != nil || !j.Install(p, seq+1) {
				t.Fatalf("step %d range install failed: %v", step, err)
			}
			seq++
			ref = append(ref, refEntry{ns: ns, key: lo, end: hi, rangeEffect: true, endBounded: true, seq: seq})
		default:
			// Manual Evict().
			if j.count > 0 {
				j.Evict()
			}
		}
		syncRef()

		if step%60 == 0 {
			// Check conflict oracle across floor, mid, and latest starts.
			starts := []uint64{refFloor, seq}
			if seq > refFloor+1 {
				starts = append(starts, refFloor+(seq-refFloor)/2)
			}
			for _, st := range starts {
				for _, nsIdx := range []int{0, 1, 2, 5, 19, 21} {
					ns := namespaces[nsIdx]
					for _, k := range []string{"hot-00", "hot-10", "hot-31", fmt.Sprintf("raw-%06d", step), "missing-key"} {
						got := j.PointChangedIn(st, ns, []byte(k))
						want := refPointChanged(st, ns, k)
						if got != want {
							t.Fatalf("step %d PointChangedIn(start=%d, ns=%+v, key=%q)=%v want %v (floor=%d)",
								step, st, ns, k, got, want, refFloor)
						}
					}
				}
			}
		}
	}

	j.Close()
	if c, b, _ := j.State(); c != 0 || b != 0 {
		t.Fatalf("post-close state=%d/%d want 0/0", c, b)
	}
	if pts, rngs, bar := j.Counts(); pts != 0 || rngs != 0 || bar {
		t.Fatalf("post-close counts=%d/%d/%v want 0/0/false", pts, rngs, bar)
	}
}

func TestBatchEvictNamespaceCompaction(t *testing.T) {
	j, err := New(256, 4<<20, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()

	// Install 40 distinct namespaces (spilling past nsInline[16] into nsOverflow+nsMap).
	seq := uint64(0)
	for c := uint64(1); c <= 40; c++ {
		ns := Namespace{Kind: CollectionNamespace, Collection: c, Domain: 1, Interpretation: 1}
		p, err := j.PrepareEffects(nil, nil, false, []Effect{{
			Namespace: ns,
			Kind:      PointEffect,
			Key:       []byte(fmt.Sprintf("k-%d", c)),
		}})
		if err != nil || !j.Install(p, seq+1) {
			t.Fatalf("install c=%d failed: %v", c, err)
		}
		seq++
	}
	// Evict the first 30 namespaces so only 10 remain live.
	for i := 0; i < 30; i++ {
		j.Evict()
	}
	if j.nsLen != 40 {
		t.Fatalf("pre-compact nsLen=%d want 40", j.nsLen)
	}
	j.compactNamespaces()
	if j.nsLen != 10 {
		t.Fatalf("post-compact nsLen=%d want 10", j.nsLen)
	}
	verifyHistoryInvariants(t, j)
	for c := uint64(1); c <= 30; c++ {
		ns := Namespace{Kind: CollectionNamespace, Collection: c, Domain: 1, Interpretation: 1}
		if j.PointChangedIn(30, ns, []byte(fmt.Sprintf("k-%d", c))) {
			t.Fatalf("evicted ns c=%d falsely reported changed", c)
		}
	}
	for c := uint64(31); c <= 40; c++ {
		ns := Namespace{Kind: CollectionNamespace, Collection: c, Domain: 1, Interpretation: 1}
		if !j.PointChangedIn(30, ns, []byte(fmt.Sprintf("k-%d", c))) {
			t.Fatalf("live ns c=%d lost after namespace compaction", c)
		}
	}
}
