package freelist

import (
	"fmt"
	"testing"
)

func assertLedgerIndexInvariants(t *testing.T, l *ReservationLedger) {
	t.Helper()
	l.mu.Lock()
	defer l.mu.Unlock()

	// Verify activeTails is strictly sorted, pairwise disjoint, and matches candidates.
	tailCount := 0
	for i, tail := range l.activeTails {
		if tail.count == 0 {
			t.Fatalf("activeTails[%d] has zero count", i)
		}
		if i > 0 {
			prev := l.activeTails[i-1]
			if prev.start >= tail.start || tail.start-prev.start < prev.count {
				t.Fatalf("activeTails not strictly sorted/disjoint: [%d]=%+v [%d]=%+v", i-1, prev, i, tail)
			}
		}
		r := l.candidates[tail.candidate]
		if r == nil || !r.tailReserved || r.tailStart != tail.start || r.tailCount != tail.count {
			t.Fatalf("activeTails[%d]=%+v does not match candidate=%+v", i, tail, r)
		}
		tailCount++
	}
	expectedTails := 0
	for _, r := range l.candidates {
		if r != nil && r.tailReserved {
			expectedTails++
		}
	}
	if tailCount != expectedTails {
		t.Fatalf("activeTails len=%d, want %d", tailCount, expectedTails)
	}

	// Verify highestReservedEndLocked matches brute-force scan.
	var wantHighest uint64
	for id := range l.owners {
		if id == ^uint64(0) {
			wantHighest = ^uint64(0)
		} else {
			wantHighest = max(wantHighest, id+1)
		}
	}
	for _, burned := range l.burnedTails {
		wantHighest = max(wantHighest, reservationIntervalEndSaturated(burned))
	}
	for _, r := range l.candidates {
		if r != nil && r.tailReserved {
			wantHighest = max(wantHighest, reservationIntervalEndSaturated(reservationInterval{start: r.tailStart, count: r.tailCount}))
		}
	}
	if got := l.highestReservedEndLocked(); got != wantHighest {
		t.Fatalf("highestReservedEndLocked()=%d, want %d", got, wantHighest)
	}
}

func TestReservationLedger_ActiveTailsAndHighestEndInvariants(t *testing.T) {
	l := NewReservationLedger()

	c1 := candidateIDFromString("cand-1")
	c2 := candidateIDFromString("cand-2")
	c3 := candidateIDFromString("cand-3")
	c4 := candidateIDFromString("cand-4")
	c2Next := candidateIDFromString("cand-2-next")

	// Reserve out-of-order tails + owners to exercise binary-search insert/remove/supersede.
	if _, _, err := l.reserveTail(c1, 200, 3, []uint64{10, 500}, nil); err != nil {
		t.Fatalf("reserveTail c1: %v", err)
	}
	assertLedgerIndexInvariants(t, l)

	if _, _, err := l.reserveTail(c2, 100, 4, []uint64{20, 600}, nil); err != nil {
		t.Fatalf("reserveTail c2: %v", err)
	}
	assertLedgerIndexInvariants(t, l)

	if _, _, err := l.reserveTail(c3, 300, 5, []uint64{30}, nil); err != nil {
		t.Fatalf("reserveTail c3: %v", err)
	}
	assertLedgerIndexInvariants(t, l)

	// Reused metadata claim in the middle.
	if !l.claimReusedMetadata(c4, 150, 3, 1000, []allocatedPage{{id: 40}}, nil) {
		t.Fatal("claimReusedMetadata c4 failed")
	}
	assertLedgerIndexInvariants(t, l)

	// Verify firstUnreservedAtOrAfter jumps over reserved intervals.
	got, ok := l.firstUnreservedAtOrAfter(150)
	if !ok || got != 153 {
		t.Fatalf("firstUnreservedAtOrAfter(150)=(%d,%v), want (153,true)", got, ok)
	}

	// Verify firstConflictingOwnerLocked finds earliest conflict across owners and activeTails.
	l.mu.Lock()
	cid, conflict, valid := l.firstConflictingOwnerLocked(148, 10)
	l.mu.Unlock()
	if !valid || !conflict || cid != 150 {
		t.Fatalf("firstConflictingOwnerLocked(148,10)=(%d,%v,%v), want (150,true,true)", cid, conflict, valid)
	}

	// Supersede c2 -> c2Next and verify reservedByOtherLocked updates owner identity.
	if err := l.Supersede(c2, c2Next); err != nil {
		t.Fatalf("Supersede: %v", err)
	}
	assertLedgerIndexInvariants(t, l)
	l.mu.Lock()
	if l.reservedByOtherLocked(c2Next, 100) {
		l.mu.Unlock()
		t.Fatal("reservedByOtherLocked(c2Next, 100)=true after Supersede")
	}
	if !l.reservedByOtherLocked(c1, 100) {
		l.mu.Unlock()
		t.Fatal("reservedByOtherLocked(c1, 100)=false")
	}
	l.mu.Unlock()

	// Abandon c4 (reused), Fail c2Next (with write attempted -> burns tail), RollbackPreVisible c1, Publish c3.
	if err := l.Abandon(c4); err != nil {
		t.Fatalf("Abandon c4: %v", err)
	}
	assertLedgerIndexInvariants(t, l)

	if err := l.markTailWriteAttempted(c2Next); err != nil {
		t.Fatalf("markTailWriteAttempted c2Next: %v", err)
	}
	if err := l.Fail(c2Next); err != nil {
		t.Fatalf("Fail c2Next: %v", err)
	}
	assertLedgerIndexInvariants(t, l)

	if err := l.RollbackPreVisible(c1); err != nil {
		t.Fatalf("RollbackPreVisible c1: %v", err)
	}
	assertLedgerIndexInvariants(t, l)

	if err := l.MarkVisible(c3); err != nil {
		t.Fatalf("MarkVisible c3: %v", err)
	}
	if err := l.Publish(c3); err != nil {
		t.Fatalf("Publish c3: %v", err)
	}
	assertLedgerIndexInvariants(t, l)
}

func BenchmarkReservationLedger_ReservedWithManyCandidates(b *testing.B) {
	l := NewReservationLedger()
	const numCandidates = 2048
	for i := 0; i < numCandidates; i++ {
		c := candidateIDFromString(fmt.Sprintf("bench-cand-%d", i))
		start := uint64(100 + i*10)
		if _, _, err := l.reserveTail(c, start, 3, nil, nil); err != nil {
			b.Fatalf("reserveTail %d: %v", i, err)
		}
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		id := uint64(100 + (i%numCandidates)*10 + 1)
		if !l.Reserved(id) {
			b.Fatalf("expected %d reserved", id)
		}
	}
}
