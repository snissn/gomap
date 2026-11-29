package treedb

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/snissn/gomap/TreeDB/internal/commitlog"
	"github.com/snissn/gomap/TreeDB/internal/durabilitycut"
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
)

// Both accounting views describe the same capture-through-ready interval. They
// must consume one elapsed sample rather than successively sampling the clock.
func TestPublicCommandWALIdleCompletionSharesElapsedSample(t *testing.T) {
	db, err := Open(commandWALDurabilityProofOptions(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	payload, err := commitlog.EncodeRawKVBatchPayload([]commitlog.RawKVOperation{{
		Op: commitlog.RawKVOpSet, Key: []byte("completion-accounting"), Value: []byte("value"), Revision: 1,
	}})
	if err != nil {
		t.Fatal(err)
	}
	group := &db.commandWALGroupCommit
	before := group.waitNsTotal.Load()
	var publication publicCommandWALPublication
	timing, err := db.appendPublicRawKVCommandPayloadMeasured(payload, true, &publication)
	db.finishPublicCommandWALGroupPublication(publication, err)
	if err != nil {
		t.Fatal(err)
	}
	if !timing.GroupCommitWaitObserved || timing.GroupCommitWait <= 0 {
		t.Fatalf("unobserved completion interval: %+v", timing)
	}
	if got := time.Duration(group.waitNsTotal.Load() - before); got != timing.GroupCommitWait {
		t.Fatalf("completion interval sampled twice: counter=%s request=%s", got, timing.GroupCommitWait)
	}
	if group.waitNsMax.Load() != uint64(timing.GroupCommitWait) {
		t.Fatal("maximum wait did not use the same elapsed sample")
	}
	if group.syncs.Load() != 1 || group.completedTicket != 1 || group.publishTicket != 2 {
		t.Fatalf("completion/publication frontier: syncs=%d completed=%d publish=%d", group.syncs.Load(), group.completedTicket, group.publishTicket)
	}
}

// Exercise the common completion predicate with real appends and capture, but
// retain the predecessor's publication ticket. Sync completion alone cannot
// return the successor's ACK, and awaiting publication must not sync again.
func TestPublicCommandWALCompletionRetainsPriorPublicationWait(t *testing.T) {
	db, err := Open(commandWALDurabilityProofOptions(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var registrations [2]publicCommandWALRegistration
	for i := range registrations {
		payload, encodeErr := commitlog.EncodeRawKVBatchPayload([]commitlog.RawKVOperation{{
			Op: commitlog.RawKVOpSet, Key: []byte{byte('a' + i)}, Value: []byte("value"), Revision: 1,
		}})
		if encodeErr != nil {
			t.Fatal(encodeErr)
		}
		registrations[i], err = db.registerPublicCommandWAL(len(payload), nil, true, nil, func(captured bool) (uint64, error) {
			return db.backend.AppendRawKVBatchPayloadCommandWALTrustedWithMode(payload, publicRawKVCommandWALAppendMode(true, captured))
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	defer func() {
		db.finishPublicCommandWALGroupPublication(registrations[0].publicCommandWALPublication, nil)
		db.finishPublicCommandWALGroupPublication(registrations[1].publicCommandWALPublication, nil)
	}()
	group := &db.commandWALGroupCommit
	db.commandWALPublicOperationGate.Lock()
	db.commandWALPublicPublishMu.Lock()
	group.mu.Lock()
	batch := group.detachPendingLocked()
	group.mu.Unlock()
	group.captureGroup(db, &batch)
	db.commandWALPublicPublishMu.Unlock()
	db.commandWALPublicOperationGate.Unlock()
	ready, err := group.syncAndCompleteGroup(db, &batch, registrations[1].ticket)
	if err != nil || ready {
		t.Fatalf("successor ready=%t err=%v before prior publication", ready, err)
	}
	if group.completedTicket != 2 || group.publishTicket != 1 || group.syncs.Load() != 1 {
		t.Fatalf("completion advanced publication: completed=%d publish=%d syncs=%d", group.completedTicket, group.publishTicket, group.syncs.Load())
	}
	done := make(chan error, 1)
	go func() {
		_, awaitErr := group.awaitRegistered(db, registrations[1].ticket, false, false, true)
		done <- awaitErr
	}()
	select {
	case err := <-done:
		t.Fatalf("ACK before prior publication: %v", err)
	default:
	}
	db.finishPublicCommandWALGroupPublication(registrations[0].publicCommandWALPublication, nil)
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("prior publication did not release successor")
	}
	db.finishPublicCommandWALGroupPublication(registrations[1].publicCommandWALPublication, nil)
	if group.syncs.Load() != 1 || group.publishTicket != 3 {
		t.Fatal("publication await resynced or advanced the wrong ticket")
	}
}

// The fused eligibility check preceded physical I/O. A hook installed at that
// cut must still run outside the completion lock, before returning to publish.
func TestPublicCommandWALIdleCompletionRetainsLateWaitHook(t *testing.T) {
	db, err := Open(commandWALDurabilityProofOptions(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	group := &db.commandWALGroupCommit
	calls := 0
	installed := false
	restore := durabilitycut.Install(func(e durabilitycut.Event) error {
		if e.Resource == durabilitycut.ResourceCommandWAL && e.Point == durabilitycut.BeforeDependencyFileSync && e.LSN != 0 && !installed {
			installed = true
			group.mu.Lock()
			group.testAfterWait = func(ticket uint64) {
				group.mu.Lock()
				defer group.mu.Unlock()
				calls++
				if ticket != 1 || group.completedTicket != 1 || group.publishTicket != 1 || group.leaderActive {
					t.Errorf("wait hook observed wrong completion/publication cut")
				}
			}
			group.mu.Unlock()
		}
		return nil
	})
	err = db.SetSync([]byte("late-wait-hook"), []byte("value"))
	restore()
	if err != nil {
		t.Fatal(err)
	}
	if !installed || calls != 1 || group.syncs.Load() != 1 {
		t.Fatalf("late hook installed=%t calls=%d syncs=%d", installed, calls, group.syncs.Load())
	}
	requireRawKVValue(t, db, []byte("late-wait-hook"), []byte("value"))
}

func TestPublicCommandWALIdleCompletionFailureReturnsNoPublication(t *testing.T) {
	db, err := Open(commandWALDurabilityProofOptions(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	injected := errors.New("completion physical sync failed")
	restore := durabilitycut.Install(func(e durabilitycut.Event) error {
		if e.Resource == durabilitycut.ResourceCommandWAL && e.Point == durabilitycut.BeforeDependencyFileSync && e.LSN != 0 {
			return injected
		}
		return nil
	})
	payload, err := commitlog.EncodeRawKVBatchPayload([]commitlog.RawKVOperation{{
		Op: commitlog.RawKVOpSet, Key: []byte("failed-completion"), Value: []byte("value"), Revision: 1,
	}})
	if err != nil {
		t.Fatal(err)
	}
	var publication publicCommandWALPublication
	timing, err := db.appendPublicRawKVCommandPayloadMeasured(payload, true, &publication)
	restore()
	if !errors.Is(err, injected) || publication.ticket != 0 {
		t.Fatalf("failed completion publication=%d err=%v", publication.ticket, err)
	}
	group := &db.commandWALGroupCommit
	if group.leaderActive || group.terminalErr == nil || group.publishTicket != 1 || group.syncs.Load() != 1 {
		t.Fatal("failed completion leaked leader or advanced publication")
	}
	if !timing.GroupCommitWaitObserved || group.waitNsTotal.Load() != uint64(timing.GroupCommitWait) {
		t.Fatal("failed completion lost shared elapsed accounting")
	}
	if err := db.SetSync([]byte("after-completion-failure"), []byte("value")); !errors.Is(err, ErrRecoveryRequired) {
		t.Fatalf("later write after failed completion: %v", err)
	}
}

func TestPublicCommandWALCOWFastPublishTicketAdvance(t *testing.T) {
	db, err := Open(commandWALDurabilityProofOptions(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	var registrations [4]publicCommandWALRegistration
	for i := range registrations {
		payload, encodeErr := commitlog.EncodeRawKVBatchPayload([]commitlog.RawKVOperation{{
			Op: commitlog.RawKVOpSet, Key: []byte{byte('a' + i)}, Value: []byte("value"), Revision: 1,
		}})
		if encodeErr != nil {
			t.Fatal(encodeErr)
		}
		registrations[i], err = db.registerPublicCommandWALCollectedWithSpare(
			len(payload), nil, true, false, false, true, nil,
			func(captured bool) (uint64, error) {
				return db.backend.AppendRawKVBatchPayloadCommandWALTrustedWithMode(payload, publicRawKVCommandWALAppendMode(true, captured))
			},
			rootpublication.AcceptedTicket{},
		)
		if err != nil {
			t.Fatal(err)
		}
	}

	group := &db.commandWALGroupCommit
	db.commandWALPublicOperationGate.Lock()
	db.commandWALPublicPublishMu.Lock()
	group.mu.Lock()
	batch := group.detachPendingLocked()
	group.mu.Unlock()
	group.captureGroup(db, &batch)
	db.commandWALPublicPublishMu.Unlock()
	db.commandWALPublicOperationGate.Unlock()

	if _, err := group.syncAndCompleteGroup(db, &batch, 0); err != nil {
		t.Fatalf("syncAndCompleteGroup: %v", err)
	}
	if group.terminalErr != nil {
		t.Fatalf("unexpected terminalErr: %v", group.terminalErr)
	}
	if group.completedTicket != 4 || group.publishTicket != 5 || group.publishTicketAtomic.Load() != 5 || group.syncs.Load() != 1 {
		t.Fatalf("COW fast publish advance mismatch: completed=%d publish=%d atomic=%d syncs=%d",
			group.completedTicket, group.publishTicket, group.publishTicketAtomic.Load(), group.syncs.Load())
	}

	// Reverse-order awaits must all complete without waiting on lower tickets,
	// and finishPublicCommandWALGroupPublication must leave publishTicket intact.
	for i := len(registrations) - 1; i >= 0; i-- {
		pub, awaitErr := db.awaitPublicCommandWAL(registrations[i], nil, nil)
		if awaitErr != nil {
			t.Fatalf("await[%d]: %v", i, awaitErr)
		}
		if pub.ticket != registrations[i].ticket {
			t.Fatalf("await[%d] ticket=%d want %d", i, pub.ticket, registrations[i].ticket)
		}
		db.finishPublicCommandWALGroupPublication(pub, nil)
	}
	if group.publishTicket != 5 || group.publishTicketAtomic.Load() != 5 {
		t.Fatalf("post-finish publishTicket=%d atomic=%d want 5", group.publishTicket, group.publishTicketAtomic.Load())
	}
	// A non-nil publishErr must still poison the group even after publishTicket
	// has already fast-advanced past pub.ticket.
	injected := errors.New("post-fast-advance poison")
	db.finishPublicCommandWALGroupPublication(registrations[0].publicCommandWALPublication, injected)
	if !errors.Is(group.terminalErr, injected) {
		t.Fatalf("terminalErr=%v want %v", group.terminalErr, injected)
	}
}

func TestPublicCommandWALMixedCOWAndLegacyPreservesPublishOrder(t *testing.T) {
	db, err := Open(commandWALDurabilityProofOptions(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	register := func(key byte, alreadyInstalled bool) publicCommandWALRegistration {
		t.Helper()
		payload, encodeErr := commitlog.EncodeRawKVBatchPayload([]commitlog.RawKVOperation{{
			Op: commitlog.RawKVOpSet, Key: []byte{key}, Value: []byte("value"), Revision: 1,
		}})
		if encodeErr != nil {
			t.Fatal(encodeErr)
		}
		reg, regErr := db.registerPublicCommandWALCollectedWithSpare(
			len(payload), nil, true, false, false, alreadyInstalled, nil,
			func(captured bool) (uint64, error) {
				return db.backend.AppendRawKVBatchPayloadCommandWALTrustedWithMode(payload, publicRawKVCommandWALAppendMode(true, captured))
			},
			rootpublication.AcceptedTicket{},
		)
		if regErr != nil {
			t.Fatal(regErr)
		}
		return reg
	}

	legacyReg := register('a', false) // ticket 1 (legacy, serializedHighWater=1)
	cowReg := register('b', true)     // ticket 2 (COW)

	group := &db.commandWALGroupCommit
	syncBatch := func() {
		t.Helper()
		db.commandWALPublicOperationGate.Lock()
		db.commandWALPublicPublishMu.Lock()
		group.mu.Lock()
		batch := group.detachPendingLocked()
		group.mu.Unlock()
		group.captureGroup(db, &batch)
		db.commandWALPublicPublishMu.Unlock()
		db.commandWALPublicOperationGate.Unlock()
		if _, syncErr := group.syncAndCompleteGroup(db, &batch, 0); syncErr != nil {
			t.Fatalf("syncAndCompleteGroup: %v", syncErr)
		}
		if group.terminalErr != nil {
			t.Fatalf("unexpected terminalErr: %v", group.terminalErr)
		}
	}

	syncBatch()
	// Legacy ticket 1 is still active, so publishTicket must remain at 1.
	if group.completedTicket != 2 || group.publishTicket != 1 {
		t.Fatalf("mixed epoch advanced publishTicket prematurely: completed=%d publish=%d", group.completedTicket, group.publishTicket)
	}

	// Ticket 2 (COW) must wait while legacy ticket 1 holds publishTicket=1.
	cowDone := make(chan publicCommandWALPublication, 1)
	go func() {
		pub, awaitErr := db.awaitPublicCommandWAL(cowReg, nil, nil)
		if awaitErr != nil {
			t.Errorf("cow await: %v", awaitErr)
		}
		cowDone <- pub
	}()
	select {
	case <-cowDone:
		t.Fatal("COW ticket completed before predecessor legacy ticket finished publication")
	case <-time.After(15 * time.Millisecond):
	}

	legacyPub, err := db.awaitPublicCommandWAL(legacyReg, nil, nil)
	if err != nil {
		t.Fatalf("legacy await: %v", err)
	}
	db.finishPublicCommandWALGroupPublication(legacyPub, nil)

	var cowPub publicCommandWALPublication
	select {
	case cowPub = <-cowDone:
	case <-time.After(2 * time.Second):
		t.Fatal("COW ticket did not unblock after legacy ticket published")
	}
	db.finishPublicCommandWALGroupPublication(cowPub, nil)
	if group.publishTicket != 3 {
		t.Fatalf("after mixed epoch publishTicket=%d want 3", group.publishTicket)
	}

	// Next pure-COW epoch has publishTicket (3) > serializedHighWater (1), so
	// O(1) fast-advance must resume automatically.
	cowReg2 := register('c', true) // ticket 3
	cowReg3 := register('d', true) // ticket 4
	syncBatch()
	if group.completedTicket != 4 || group.publishTicket != 5 {
		t.Fatalf("pure-COW epoch did not resume fast publish advance: completed=%d publish=%d", group.completedTicket, group.publishTicket)
	}
	for _, reg := range []publicCommandWALRegistration{cowReg3, cowReg2} {
		pub, awaitErr := db.awaitPublicCommandWAL(reg, nil, nil)
		if awaitErr != nil {
			t.Fatalf("await ticket %d: %v", reg.ticket, awaitErr)
		}
		db.finishPublicCommandWALGroupPublication(pub, nil)
	}
}

func TestPublicCommandWALCOWCoalescingWindowPreservedWhenPeerQueued(t *testing.T) {
	opts := commandWALDurabilityProofOptions(t.TempDir())
	opts.MemtableMode = "cow_btree"
	db, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	group := &db.commandWALGroupCommit
	leaderWaiting := make(chan struct{})
	peerRegistered := make(chan struct{})
	var leaderWaitOnce, peerRegOnce sync.Once
	var sawTimerArmed bool
	var sawTimeoutBeforeWait uint64
	group.mu.Lock()
	group.delay = 5 * time.Millisecond
	group.maxCommits = 2
	group.testAfterRegister = func(ticket uint64, durable bool) {
		if ticket == 1 && durable {
			// Simulate Producer 1's COW cut install aging pendingDeadline past
			// now while peer Producer 2 is still announced on durableIntents.
			group.mu.Lock()
			group.pendingDeadline = time.Now().Add(-2 * time.Millisecond)
			group.mu.Unlock()
		}
		if ticket == 2 && durable {
			peerRegOnce.Do(func() { close(peerRegistered) })
		}
	}
	group.testBeforeLeaderWait = func() {
		leaderWaitOnce.Do(func() {
			group.mu.Lock()
			sawTimerArmed = group.timer != nil
			group.mu.Unlock()
			sawTimeoutBeforeWait = group.triggerTimeout.Load()
			close(leaderWaiting)
			// Hold before select/capture until the peer registers so this test
			// verifies the preserved-window decision without depending on host
			// scheduler latency staying under 5ms.
			<-peerRegistered
		})
	}
	group.mu.Unlock()

	// Announce Producer 2's durable intent before Producer 1 starts so
	// Producer 1 does not take the solo singleton fast path and runLeader sees
	// durableIntents > 0 when its deadline has already expired.
	group.durableIntents.Add(1)
	peerReleased := false
	releasePeer := func() {
		if !peerReleased {
			peerReleased = true
			group.durableIntents.Add(-1)
		}
	}
	defer releasePeer()

	done1 := make(chan error, 1)
	go func() {
		done1 <- db.SetSync([]byte("cow-coalesce-1"), []byte("v1"))
	}()

	select {
	case <-leaderWaiting:
	case <-time.After(2 * time.Second):
		t.Fatal("leader did not enter wait")
	}

	if !sawTimerArmed || sawTimeoutBeforeWait != 0 {
		t.Fatalf("expected preserved coalescing window before wait: timerArmed=%t triggerTimeout=%d", sawTimerArmed, sawTimeoutBeforeWait)
	}

	// Producer 2 registers before the leader captures; both COW writes must
	// coalesce into a single sync.
	releasePeer()
	if err := db.SetSync([]byte("cow-coalesce-2"), []byte("v2")); err != nil {
		t.Fatalf("SetSync peer: %v", err)
	}
	if err := <-done1; err != nil {
		t.Fatalf("SetSync leader: %v", err)
	}
	if syncs := group.syncs.Load(); syncs != 1 {
		t.Fatalf("expected peer COW write to coalesce into 1 sync, got syncs=%d participants=%d", syncs, group.participants.Load())
	}
	if participants := group.participants.Load(); participants != 2 {
		t.Fatalf("expected 2 coalesced participants, got %d", participants)
	}
	if group.publishTicket != 3 || group.publishTicketAtomic.Load() != 3 {
		t.Fatalf("expected publishTicket=3, got publish=%d atomic=%d", group.publishTicket, group.publishTicketAtomic.Load())
	}
}
