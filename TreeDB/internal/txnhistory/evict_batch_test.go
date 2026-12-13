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

func TestBatchEvictNamespaceSaturation(t *testing.T) {
	const (
		ringSize      = 65536
		initialWrites = 32770
		extraWrites   = 200
	)
	j, err := New(ringSize, 256<<20, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()

	nsFor := func(c uint64) Namespace {
		return Namespace{Kind: CollectionNamespace, Collection: c, Domain: 1, Interpretation: 1}
	}
	key := []byte("shared-key")

	for c := uint64(1); c <= initialWrites; c++ {
		p, err := j.PrepareEffects(nil, nil, false, []Effect{{
			Namespace: nsFor(c),
			Kind:      PointEffect,
			Key:       key,
		}})
		if err != nil || !j.Install(p, c) {
			t.Fatalf("install c=%d failed: %v", c, err)
		}
	}

	verifyHistoryInvariants(t, j)
	if j.nsLen >= latestNSMask {
		t.Fatalf("post-saturation nsLen=%d want < %d", j.nsLen, latestNSMask)
	}
	_, _, floor := j.State()
	if floor == 0 {
		t.Fatalf("expected floor > 0 after saturating 15-bit nsID space, got 0")
	}
	// No nonzero namespace may truncate to ID 0 (raw Namespace{}).
	if j.PointChangedIn(floor, Namespace{}, key) {
		t.Fatalf("raw Namespace{} falsely reported changed (nonzero namespace truncated to ID 0)")
	}
	if changed, err := j.DependenciesChanged(floor, []Dependency{{Namespace: Namespace{}, Kind: PointEffect, Key: key}}); err != nil || changed {
		t.Fatalf("DependenciesChanged(raw Namespace{}) = (%v, %v), want (false, nil)", changed, err)
	}

	// Retired writes (c <= floor) must never report a false negative for starts < c.
	for _, c := range []uint64{1, floor / 2, floor} {
		ns := nsFor(c)
		if !j.PointChangedIn(c-1, ns, key) {
			t.Fatalf("retired write c=%d missed at start=%d (floor=%d)", c, c-1, floor)
		}
		if _, err := j.DependenciesChanged(c-1, []Dependency{{Namespace: ns, Kind: PointEffect, Key: key}}); !errors.Is(err, ErrTooOld) {
			t.Fatalf("retired write c=%d DependenciesChanged(start=%d) err=%v, want ErrTooOld", c, c-1, err)
		}
		if j.PointChangedIn(floor, ns, key) {
			t.Fatalf("retired write c=%d falsely reported changed at start=floor(%d)", c, floor)
		}
	}

	// Every retained write (floor < c <= initialWrites) must be detected.
	for c := floor + 1; c <= initialWrites; c++ {
		ns := nsFor(c)
		if !j.PointChangedIn(floor, ns, key) {
			t.Fatalf("retained write c=%d lost at start=floor(%d)", c, floor)
		}
		if j.PointChangedIn(c, ns, key) {
			t.Fatalf("retained write c=%d falsely changed at start=%d", c, c)
		}
		if c == floor+1 || c == latestNSMask || c == latestNSMask+1 || c == initialWrites {
			if changed, err := j.DependenciesChanged(floor, []Dependency{{Namespace: ns, Kind: PointEffect, Key: key}}); err != nil || !changed {
				t.Fatalf("retained write c=%d DependenciesChanged(floor=%d) = (%v, %v), want (true, nil)", c, floor, changed, err)
			}
			if changed, err := j.DependenciesChanged(c, []Dependency{{Namespace: ns, Kind: PointEffect, Key: key}}); err != nil || changed {
				t.Fatalf("retained write c=%d DependenciesChanged(start=%d) = (%v, %v), want (false, nil)", c, c, changed, err)
			}
		}
	}

	// Subsequent distinct-namespace installs must not thrash compactNamespaces().
	compactionsBefore := j.nsCompactions
	for c := uint64(initialWrites + 1); c <= initialWrites+extraWrites; c++ {
		p, err := j.PrepareEffects(nil, nil, false, []Effect{{
			Namespace: nsFor(c),
			Kind:      PointEffect,
			Key:       key,
		}})
		if err != nil || !j.Install(p, c) {
			t.Fatalf("extra install c=%d failed: %v", c, err)
		}
	}
	if j.nsCompactions != compactionsBefore || j.nsCompactions > 2 {
		t.Fatalf("unexpected namespace compaction thrashing: before=%d after=%d (want bounded <= 2)", compactionsBefore, j.nsCompactions)
	}
	verifyHistoryInvariants(t, j)
}

type verifyingCloseLease struct {
	onClose func()
	closes  int
}

func (l *verifyingCloseLease) Close() {
	l.closes++
	if l.onClose != nil {
		l.onClose()
	}
}

func TestBatchEvictLeaseClosedAfterRecordCleared(t *testing.T) {
	const ringSize = 256
	var j *History
	var leaseCloseCount int
	admit := func(a, b, c, d, e uint64) (Lease, error) {
		l := &verifyingCloseLease{}
		l.onClose = func() {
			if j == nil || j.records == nil {
				return
			}
			leaseCloseCount++
			// Every slot in the evicted batch must already be cleared before Close().
			for idx := range j.records {
				if j.records[idx].lease == l {
					t.Errorf("lease.Close() called while j.records[%d] still references lease (seq=%d)", idx, j.records[idx].seq)
				}
			}
		}
		return l, nil
	}
	var err error
	j, err = New(ringSize, 64<<20, admit)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()

	ns := Namespace{Kind: CollectionNamespace, Collection: 9, Domain: 1, Interpretation: 1}
	for seq := uint64(1); seq <= ringSize+32; seq++ {
		p, err := j.PrepareEffects(nil, nil, false, []Effect{{
			Namespace: ns,
			Kind:      PointEffect,
			Key:       []byte(fmt.Sprintf("lease-order-%06d", seq)),
		}})
		if err != nil || !j.Install(p, seq) {
			t.Fatalf("install seq=%d failed: %v", seq, err)
		}
	}
	if leaseCloseCount == 0 {
		t.Fatalf("expected batched eviction to close at least one lease")
	}
}

func TestNamespaceTableBoundedZeroAllocInstall(t *testing.T) {
	nsFor := func(c uint64) Namespace {
		return Namespace{Kind: CollectionNamespace, Collection: c, Domain: 1, Interpretation: 1}
	}
	key := []byte("short-key")

	t.Run("inline-8-slot", func(t *testing.T) {
		j, err := New(8, 64<<20, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer j.Close()

		if j.nsIndex != nil {
			t.Fatalf("expected nil nsIndex for 8-slot ring, got len=%d", len(j.nsIndex))
		}
		if len(j.nsTable) != 8 {
			t.Fatalf("len(nsTable)=%d want 8", len(j.nsTable))
		}

		var eff [1]Effect
		eff[0] = Effect{Kind: PointEffect, Key: key}
		seq := uint64(0)
		for i := 0; i < 1000; i++ {
			seq++
			eff[0].Namespace = nsFor(seq)
			p, err := j.PrepareEffects(nil, nil, false, eff[:])
			if err != nil || !j.Install(p, seq) {
				t.Fatalf("install seq=%d failed: %v", seq, err)
			}
			if j.nsLen > 8 {
				t.Fatalf("seq=%d nsLen=%d exceeds ring capacity 8", seq, j.nsLen)
			}
		}
		verifyHistoryInvariants(t, j)
		if j.nsCompactions == 0 {
			t.Fatalf("expected inline namespace compaction to run")
		}
		_, _, floor := j.State()
		for c := floor + 1; c <= seq; c++ {
			if !j.PointChangedIn(floor, nsFor(c), key) {
				t.Fatalf("retained write c=%d lost at start=floor(%d)", c, floor)
			}
		}

		eff[0].Key = nil
		allocs := testing.AllocsPerRun(200, func() {
			seq++
			eff[0].Namespace = nsFor(seq)
			p, err := j.PrepareEffects(nil, nil, false, eff[:])
			if err != nil || !j.Install(p, seq) {
				t.Fatalf("install seq=%d failed: %v", seq, err)
			}
		})
		if allocs != 0 {
			t.Fatalf("8-slot distinct-namespace Prepare+Install allocs=%.1f want 0", allocs)
		}
	})

	t.Run("preallocated-64-slot", func(t *testing.T) {
		j, err := New(64, 64<<20, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer j.Close()

		if len(j.nsTable) != 64 || len(j.nsIndex) != 128 {
			t.Fatalf("unexpected preallocated namespace backing: table=%d index=%d", len(j.nsTable), len(j.nsIndex))
		}

		var eff [1]Effect
		eff[0] = Effect{Kind: PointEffect, Key: key}
		seq := uint64(0)
		for i := 0; i < 500; i++ {
			seq++
			eff[0].Namespace = nsFor(seq)
			p, err := j.PrepareEffects(nil, nil, false, eff[:])
			if err != nil || !j.Install(p, seq) {
				t.Fatalf("install seq=%d failed: %v", seq, err)
			}
			if j.nsLen > 64 {
				t.Fatalf("seq=%d nsLen=%d exceeds ring capacity 64", seq, j.nsLen)
			}
		}
		verifyHistoryInvariants(t, j)
		if j.nsCompactions == 0 {
			t.Fatalf("expected preallocated namespace compaction to run")
		}
		_, _, floor := j.State()
		for c := floor + 1; c <= seq; c++ {
			if !j.PointChangedIn(floor, nsFor(c), key) {
				t.Fatalf("retained write c=%d lost at start=floor(%d)", c, floor)
			}
		}

		eff[0].Key = nil
		allocs := testing.AllocsPerRun(200, func() {
			seq++
			eff[0].Namespace = nsFor(seq)
			p, err := j.PrepareEffects(nil, nil, false, eff[:])
			if err != nil || !j.Install(p, seq) {
				t.Fatalf("install seq=%d failed: %v", seq, err)
			}
		})
		if allocs != 0 {
			t.Fatalf("64-slot distinct-namespace Prepare+Install allocs=%.1f want 0", allocs)
		}
	})
}

func TestControlAllocationSizesIncludesNamespaceBacking(t *testing.T) {
	for _, n := range []int{8, 16} {
		tbl, idx := nsTableAllocationSizes(n)
		if tbl != 0 || idx != 0 {
			t.Fatalf("n=%d expected zero external namespace backing, got table=%d index=%d", n, tbl, idx)
		}
		s := ControlAllocationSizes(n)
		wantSlot4 := 2*uint64(unsafe.Sizeof(uintptr(0))) + uint64(bulkChunkCapacity(n))*uint64(unsafe.Sizeof(bulkPointChunk{}))
		if s[4] != wantSlot4 {
			t.Fatalf("n=%d s[4]=%d want %d", n, s[4], wantSlot4)
		}
	}

	for _, n := range []int{32, 4096, 65536} {
		tbl, idx := nsTableAllocationSizes(n)
		if tbl == 0 || idx == 0 {
			t.Fatalf("n=%d expected nonzero preallocated namespace backing, got table=%d index=%d", n, tbl, idx)
		}
		s := ControlAllocationSizes(n)
		wantSlot4 := 2*uint64(unsafe.Sizeof(uintptr(0))) + uint64(bulkChunkCapacity(n))*uint64(unsafe.Sizeof(bulkPointChunk{})) + tbl + idx
		if s[4] != wantSlot4 {
			t.Fatalf("n=%d s[4]=%d want %d", n, s[4], wantSlot4)
		}
		// Pre-PR baseline had a 64B latest struct (2*n*64B index) with no nsInline
		// array in History; verify total control charge stays strictly smaller for
		// large rings despite preallocating and charging the namespace table.
		total := s[0] + s[1] + s[2] + s[3] + s[4]
		prePRIndexDelta := uint64(2*n) * (64 - uint64(unsafe.Sizeof(latest{})))
		prePRHistoryDelta := uint64(unsafe.Sizeof(History{}.nsInline)) + uint64(unsafe.Sizeof(History{}.nsTable)) + uint64(unsafe.Sizeof(History{}.nsIndex)) + 2*8
		prePRBaseline := total + prePRIndexDelta - prePRHistoryDelta - tbl - idx
		if n >= 4096 && total >= prePRBaseline {
			t.Fatalf("n=%d total=%d should remain strictly below pre-PR baseline=%d", n, total, prePRBaseline)
		}
	}
}
