package rootpublication

import (
	"context"
	"errors"
	"github.com/snissn/gomap/TreeDB/internal/retainedalloc"
	"reflect"
	"sync"
	"unsafe"
)

var (
	ErrAcceptedCapacity = errors.New("accepted publication prefix capacity exhausted")
	ErrAcceptedReceipt  = errors.New("accepted publication receipt mismatch")
)

// ParticipantProjection borrows an immutable native plan and its retained
// assets from the descriptor's original custodian. Domain and Incarnation are
// logical identities, never physical page or value-log file identities.
// The slice is sparse: an unchanged participant need not be copied into it.
type ParticipantProjection struct {
	Domain, Incarnation uint64
	Plan, Assets        any
}

// LogicalRootSet is one complete immutable version, captured and installed at
// the producer's existing engine cut latch. Raw and Semantic are opaque native
// projections; this package neither interprets them nor discovers participants
// from a second current registry.
type LogicalRootSet struct{ Raw, Semantic any }

// AcceptedCustody consumes a reference transferred from the original native
// version owner. Queue removal invokes it outside publication/build/read gates.
// There is no replacement asset allocator or retirement registry.
type AcceptedCustody interface{ ReleaseAccepted() error }

// AcceptedCleanupCompletion contains only independently admitted accounting
// authorities, with no custodian/resource backpointer. Complete follows all
// original queue and local custody alias detachment outside its latch.
type AcceptedCleanupCompletion struct{ Refund, RequestRefund SemanticCleanupRefund }

func (c AcceptedCleanupCompletion) Complete() {
	if c.Refund != nil {
		c.Refund.Close()
	}
	if c.RequestRefund != nil {
		c.RequestRefund.Close()
	}
}

type AcceptedCustodyCompletion interface {
	ReleaseAcceptedCompletion() (AcceptedCleanupCompletion, error)
}

func releaseAcceptedCustody(custody AcceptedCustody) (AcceptedCleanupCompletion, error) {
	if completion, ok := custody.(AcceptedCustodyCompletion); ok {
		return completion.ReleaseAcceptedCompletion()
	}
	if custody != nil {
		return AcceptedCleanupCompletion{}, custody.ReleaseAccepted()
	}
	return AcceptedCleanupCompletion{}, nil
}

// AcceptedDescriptor is pre-admitted before assignment. Install transfers its
// original version/plan/asset custody into one bounded FIFO slot. Sequence is
// supplied by the engine's existing clock; this owner never assigns a second
// logical sequence. Canonical LSN remains optional for NoWAL publications.
// Root-covered descriptors may coalesce into one installed coverage run;
// their Sequence/receipt identify the run endpoint, not one visit per command.
// Descriptors with outstanding custody or exact requests never coalesce.
// PhysicalSealTarget is the preborn exact request receipt. Binding only stores
// this finite cut's original physical receipt; it cannot execute user callbacks.
type PhysicalSealTarget interface{ BindAcceptedPhysicalSeal(PhysicalSealReceipt) }

type AcceptedDescriptor struct {
	Sequence                    uint64
	RootNeutral                 bool
	Projections                 []ParticipantProjection
	Custody                     AcceptedCustody
	SealTarget                  PhysicalSealTarget
	AdmittedBytes, CleanupBytes uint64
}

// AcceptedReceipt is an observation of four distinct completion boundaries.
// Assigned/Uncertain survive an append error. Installed proves this exact
// logical version; WALCompleted/Stable concern the actual canonical WAL only.
// Sealed names the exact installed root receipt, never a sampled maximum.
type AcceptedReceipt struct {
	LogicalSequence, CanonicalLSN                                   uint64
	Assigned, Uncertain, Installed, WALCompleted, WALStable, Sealed bool
}

type SealedPrefix struct{ LogicalSequence, CanonicalLSN uint64 }

type LogicalFrontiers struct {
	V, C, W uint64
	S       SealedPrefix
}

// AcceptedTicket is a by-value preaccept capability. A nonce prevents cancelled
// slot reuse from validating a stale preparer's Install or Cancel.
type AcceptedTicket struct {
	owner *Coordinator
	slot  int
	nonce uint64
}

type acceptedEntry struct {
	nonce                          uint64
	reserved, ordered, maintenance bool
	descriptor                     AcceptedDescriptor
	receipt                        AcceptedReceipt
	firstCanonicalLSN              uint64
	seal                           PhysicalSealReceipt
	handedOff, boundary            bool
	retiring, released             bool
	releaseErr                     error
}

// acceptedPrefixState is embedded in the existing Coordinator. A replacement
// physical runtime borrows the original coordinator as its logical owner.
// It does not create another scheduler or assign another publication clock.
type acceptedPrefixState struct {
	mu                     sync.Mutex
	changed                *sync.Cond
	entries                []acceptedEntry
	order, free            []int
	head, count, freeCount int
	nonce                  uint64
	maintenanceUsed        bool
	frontiers              LogicalFrontiers
	poison                 error
	closed                 bool
	closing, closeDone     bool
	closeErr               error
	cutNonce, activeCut    uint64
	cutCount               int
	cutThrough             SealedPrefix
	cutRootSet             LogicalRootSet
	retiring               int
}

// AcceptedPrefixOwner returns the original logical authority across a physical
// index/runtime replacement. It grants no producer authority by itself.
func (c *Coordinator) AcceptedPrefixOwner() *Coordinator {
	if c == nil {
		return nil
	}
	if c.acceptedOwner != nil {
		return c.acceptedOwner
	}
	return c
}

// ConfigureAcceptedPrefix admits a fixed queue and one separately reserved
// maintenance slot before producer exposure. The caller charges these arrays
// and the containing coordinator control to its existing finite budget.
func (c *Coordinator) ConfigureAcceptedPrefix(capacity int, initial LogicalFrontiers) error {
	c = c.AcceptedPrefixOwner()
	if c == nil || capacity <= 0 || initial.S.LogicalSequence > initial.V || initial.S.CanonicalLSN > initial.C {
		return ErrAcceptedReceipt
	}
	p := &c.accepted
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.entries != nil || p.closed {
		return ErrAcceptedReceipt
	}
	p.entries = make([]acceptedEntry, capacity+1)
	p.order = make([]int, capacity+1)
	p.free = make([]int, capacity)
	for i := range p.free {
		p.free[i] = i
	}
	p.freeCount = capacity
	p.frontiers = initial
	p.changed = sync.NewCond(&p.mu)
	return nil
}

// ReserveAccepted performs bounded preaccept admission. Ordinary producers
// cannot consume the one maintenance/barrier slot when their queue is full.
func (c *Coordinator) ReserveAccepted(maintenance bool) (AcceptedTicket, error) {
	c = c.AcceptedPrefixOwner()
	if c == nil {
		return AcceptedTicket{}, ErrAcceptedReceipt
	}
	p := &c.accepted
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.poison != nil {
		return AcceptedTicket{}, p.poison
	}
	if p.closed || len(p.entries) == 0 {
		return AcceptedTicket{}, ErrAcceptedReceipt
	}
	slot := len(p.entries) - 1
	if maintenance {
		if p.maintenanceUsed {
			return AcceptedTicket{}, ErrAcceptedCapacity
		}
		p.maintenanceUsed = true
	} else {
		if p.freeCount == 0 {
			return AcceptedTicket{}, ErrAcceptedCapacity
		}
		p.freeCount--
		slot = p.free[p.freeCount]
	}
	return p.reserveSlotLocked(c, slot, maintenance), nil
}

// AcceptedOrdinaryRefusal binds real single-slot ordinary capacity denial and
// its unsettled frontier to one original owner. It never holds a reservation.
// Copies share the private one-shot state; callers cannot copy or forge it.
type AcceptedOrdinaryRefusal struct{ state *acceptedPairRefusal }

func (r AcceptedOrdinaryRefusal) Valid() bool { return r.state != nil }

// HasPending reports whether at least one ordered accepted entry was pending
// retirement when this refusal was minted under accepted.mu.
func (r AcceptedOrdinaryRefusal) HasPending() bool { return r.state != nil && r.state.pending }

// Frontiers reports the logical frontiers observed atomically under accepted.mu
// when this refusal was minted.
func (r AcceptedOrdinaryRefusal) Frontiers() LogicalFrontiers {
	if r.state == nil {
		return LogicalFrontiers{}
	}
	return r.state.denied
}

// ReserveAcceptedOrdinaryWithRefusal performs bounded single-slot ordinary
// preaccept admission, returning a one-shot refusal witness only on true
// capacity denial. Healthy success allocates nothing.
func (c *Coordinator) ReserveAcceptedOrdinaryWithRefusal() (AcceptedTicket, AcceptedOrdinaryRefusal, error) {
	c = c.AcceptedPrefixOwner()
	var refusal AcceptedOrdinaryRefusal
	if c == nil {
		return AcceptedTicket{}, refusal, ErrAcceptedReceipt
	}
	p := &c.accepted
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.poison != nil {
		return AcceptedTicket{}, refusal, p.poison
	}
	if p.closed || len(p.entries) == 0 {
		return AcceptedTicket{}, refusal, ErrAcceptedReceipt
	}
	if p.freeCount == 0 {
		refusal.state = &acceptedPairRefusal{owner: c, denied: p.frontiers, pending: p.count > 0}
		return AcceptedTicket{}, refusal, ErrAcceptedCapacity
	}
	p.freeCount--
	slot := p.free[p.freeCount]
	return p.reserveSlotLocked(c, slot, false), refusal, nil
}

// ReserveAcceptedOrdinaryAfterRetirement consumes a single actual refusal.
// A clean miss has an invalid ticket and nil error. A terminal outcome is never
// a miss. S comes only from completed accepted retirement; requireStableWAL
// additionally requires W >= before.C for durable command-WAL callers.
func (c *Coordinator) ReserveAcceptedOrdinaryAfterRetirement(observation AcceptedOrdinaryRefusal, requireStableWAL bool) (AcceptedTicket, error) {
	c = c.AcceptedPrefixOwner()
	refusal := observation.state
	if c == nil || refusal == nil || refusal.owner != c {
		return AcceptedTicket{}, nil
	}
	p := &c.accepted
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.poison != nil {
		return AcceptedTicket{}, p.poison
	}
	if p.closed || len(p.entries) == 0 {
		return AcceptedTicket{}, ErrAcceptedReceipt
	}
	if refusal.used {
		return AcceptedTicket{}, nil
	}
	refusal.used = true
	f, before := p.frontiers, refusal.denied
	if p.freeCount < 1 || (requireStableWAL && f.W < before.C) ||
		(before.S.LogicalSequence >= before.V && before.S.CanonicalLSN >= before.C) ||
		f.S.LogicalSequence < before.S.LogicalSequence || f.S.CanonicalLSN < before.S.CanonicalLSN ||
		f.S.LogicalSequence < before.V || f.S.CanonicalLSN < before.C {
		return AcceptedTicket{}, nil
	}
	p.freeCount--
	slot := p.free[p.freeCount]
	return p.reserveSlotLocked(c, slot, false), nil
}

// ReserveAcceptedOrdinaryPair reserves a writer and its optional group marker
// together. A refusal holds neither slot and leaves the maintenance reserve alone.
func (c *Coordinator) ReserveAcceptedOrdinaryPair() (AcceptedTicket, AcceptedTicket, error) {
	a, b, _, err := c.reserveAcceptedOrdinaryPair(false)
	return a, b, err
}

// AcceptedOrdinaryPairRefusal binds real capacity denial and its unsettled
// frontier to one original owner. It never holds a reservation. Copies share
// the private one-shot state; callers cannot copy or forge that state.
type AcceptedOrdinaryPairRefusal struct{ state *acceptedPairRefusal }

func (r AcceptedOrdinaryPairRefusal) Valid() bool { return r.state != nil }

// HasPending reports whether at least one ordered accepted entry was pending
// retirement when this refusal was minted under accepted.mu.
func (r AcceptedOrdinaryPairRefusal) HasPending() bool { return r.state != nil && r.state.pending }

// Frontiers reports the logical frontiers observed atomically under accepted.mu
// when this refusal was minted.
func (r AcceptedOrdinaryPairRefusal) Frontiers() LogicalFrontiers {
	if r.state == nil {
		return LogicalFrontiers{}
	}
	return r.state.denied
}

type acceptedPairRefusal struct {
	owner   *Coordinator
	denied  LogicalFrontiers
	pending bool
	used    bool // guarded by owner's accepted mutex
}

// ReserveAcceptedOrdinaryPairWithRefusal is the initial raw-transaction
// attempt. Healthy success is the ordinary atomic pair, without a witness.
// Only the true capacity check returns a refusal; terminal errors are
// separate even if they are equal to or wrap ErrAcceptedCapacity.
func (c *Coordinator) ReserveAcceptedOrdinaryPairWithRefusal() (AcceptedTicket, AcceptedTicket, AcceptedOrdinaryPairRefusal, error) {
	return c.reserveAcceptedOrdinaryPair(true)
}

func (c *Coordinator) reserveAcceptedOrdinaryPair(captureRefusal bool) (AcceptedTicket, AcceptedTicket, AcceptedOrdinaryPairRefusal, error) {
	c = c.AcceptedPrefixOwner()
	var refusal AcceptedOrdinaryPairRefusal
	if c == nil {
		return AcceptedTicket{}, AcceptedTicket{}, refusal, ErrAcceptedReceipt
	}
	p := &c.accepted
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.poison != nil {
		return AcceptedTicket{}, AcceptedTicket{}, refusal, p.poison
	}
	if p.closed || len(p.entries) == 0 {
		return AcceptedTicket{}, AcceptedTicket{}, refusal, ErrAcceptedReceipt
	}
	if p.freeCount < 2 {
		if captureRefusal {
			refusal.state = &acceptedPairRefusal{owner: c, denied: p.frontiers, pending: p.count > 0}
		}
		return AcceptedTicket{}, AcceptedTicket{}, refusal, ErrAcceptedCapacity
	}
	a, b := p.reserveOrdinaryPairLocked(c)
	return a, b, refusal, nil
}

// ReserveAcceptedOrdinaryPairAfterRetirement consumes a single actual refusal.
// A clean miss has no tickets and nil error. A terminal outcome is never a miss.
// S comes only from the completed original accepted retirement, not slot count,
// and W comes only from the canonical WAL owner. A later accepted suffix is not
// part of this claim. No waits or external calls occur under accepted.mu.
func (c *Coordinator) ReserveAcceptedOrdinaryPairAfterRetirement(observation AcceptedOrdinaryPairRefusal) (AcceptedTicket, AcceptedTicket, error) {
	c = c.AcceptedPrefixOwner()
	refusal := observation.state
	if c == nil || refusal == nil || refusal.owner != c {
		return AcceptedTicket{}, AcceptedTicket{}, nil
	}
	p := &c.accepted
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.poison != nil {
		return AcceptedTicket{}, AcceptedTicket{}, p.poison
	}
	if p.closed || len(p.entries) == 0 {
		return AcceptedTicket{}, AcceptedTicket{}, ErrAcceptedReceipt
	}
	if refusal.used {
		return AcceptedTicket{}, AcceptedTicket{}, nil
	}
	refusal.used = true
	f, before := p.frontiers, refusal.denied
	if p.freeCount < 2 || f.W < before.C ||
		(before.S.LogicalSequence >= before.V && before.S.CanonicalLSN >= before.C) ||
		f.S.LogicalSequence < before.S.LogicalSequence || f.S.CanonicalLSN < before.S.CanonicalLSN ||
		f.S.LogicalSequence < before.V || f.S.CanonicalLSN < before.C {
		return AcceptedTicket{}, AcceptedTicket{}, nil
	}
	a, b := p.reserveOrdinaryPairLocked(c)
	return a, b, nil
}

func (p *acceptedPrefixState) reserveOrdinaryPairLocked(c *Coordinator) (AcceptedTicket, AcceptedTicket) {
	if p.nonce > ^uint64(0)-2 {
		panic("accepted publication nonce exhausted")
	}
	p.freeCount -= 2
	return p.reserveSlotLocked(c, p.free[p.freeCount+1], false),
		p.reserveSlotLocked(c, p.free[p.freeCount], false)
}

func (p *acceptedPrefixState) reserveSlotLocked(c *Coordinator, slot int, maintenance bool) AcceptedTicket {
	p.nonce++
	if p.nonce == 0 {
		panic("accepted publication nonce exhausted")
	}
	p.entries[slot] = acceptedEntry{nonce: p.nonce, reserved: true, maintenance: maintenance}
	return AcceptedTicket{owner: c, slot: slot, nonce: p.nonce}
}

func (ticket AcceptedTicket) entryLocked() (*acceptedPrefixState, *acceptedEntry) {
	if ticket.owner == nil {
		return nil, nil
	}
	p := &ticket.owner.accepted
	if ticket.slot < 0 || ticket.slot >= len(p.entries) {
		return p, nil
	}
	e := &p.entries[ticket.slot]
	if !e.reserved || e.nonce != ticket.nonce {
		return p, nil
	}
	return p, e
}

// BindPreassignedCustody attaches the SAME preadmitted original owner before
// canonical assignment. Until assignment or installation cancellation returns
// this borrowed edge to the producer; afterwards this exact entry owns it even
// if private materialization fails and no logical version can be installed.
func (ticket AcceptedTicket) BindPreassignedCustody(custody AcceptedCustody) error {
	if ticket.owner == nil || custody == nil || !reflect.TypeOf(custody).Comparable() {
		return ErrAcceptedReceipt
	}
	p := &ticket.owner.accepted
	p.mu.Lock()
	defer p.mu.Unlock()
	_, e := ticket.entryLocked()
	if e == nil || e.receipt.Assigned || e.receipt.Installed || e.descriptor.Custody != nil {
		return ErrAcceptedReceipt
	}
	e.descriptor.Custody = custody
	return nil
}

// RecordAssigned records the actual canonical append result in canonical
// sequencer order. A nonzero identity is irreversible, even with append error.
func (ticket AcceptedTicket) RecordAssigned(lsn uint64, appendErr error, stable bool) error {
	return ticket.RecordAssignedRange(lsn, lsn, appendErr, stable)
}

// RecordAssignedRange records one actual contiguous append behind the SAME
// original ticket. Only the original append guard supplies a grouped range;
// no participant becomes logically installed before the whole-cut swap.
func (ticket AcceptedTicket) RecordAssignedRange(first, last uint64, appendErr error, stable bool) error {
	if ticket.owner == nil {
		return ErrAcceptedReceipt
	}
	p := &ticket.owner.accepted
	p.mu.Lock()
	defer p.mu.Unlock()
	_, e := ticket.entryLocked()
	if e == nil || e.receipt.Assigned || e.receipt.Installed || (first == 0) != (last == 0) || first > last {
		return ErrAcceptedReceipt
	}
	e.firstCanonicalLSN = first
	e.receipt.CanonicalLSN, e.receipt.Assigned, e.receipt.Uncertain = last, last != 0, last != 0 && appendErr != nil
	e.receipt.WALCompleted, e.receipt.WALStable = last != 0 && appendErr == nil, last != 0 && appendErr == nil && stable
	if last != 0 {
		p.orderEntryLocked(ticket.slot, e)
	}
	if e.receipt.Uncertain {
		if p.poison == nil {
			p.poison = appendErr
		}
		p.changed.Broadcast()
	}
	return p.poison
}

func (p *acceptedPrefixState) orderEntryLocked(slot int, e *acceptedEntry) {
	if e.ordered {
		return
	}
	p.order[(p.head+p.count)%len(p.order)] = slot
	p.count++
	e.ordered = true
}

// InstallAccepted belongs inside the SAME engine cut installation. The native
// producer has already retained descriptor.Custody; success consumes that edge.
// No allocation or callback runs here. An assigned but unmaterializable entry
// remains in FIFO custody and poisons continuation instead of being skipped.
// AcceptedInstall holds only the existing logical kernel mutex across the
// producer's nonfallible native root swaps. It is not outer disk D. All native
// preparation/admission precedes BeginInstall; no IO, release or wait belongs
// between BeginInstall and Commit. Commit runs at the same engine cut latch.
// This by-value guard adds no per-write allocation or ownership registry.
type AcceptedInstall struct {
	ticket     AcceptedTicket
	descriptor AcceptedDescriptor
	done       bool
}

func (ticket AcceptedTicket) BeginInstall(descriptor AcceptedDescriptor) (AcceptedInstall, error) {
	if ticket.owner == nil {
		return AcceptedInstall{}, ErrAcceptedReceipt
	}
	p := &ticket.owner.accepted
	p.mu.Lock()
	_, e := ticket.entryLocked()
	if p.poison != nil {
		err := p.poison
		p.mu.Unlock()
		return AcceptedInstall{}, err
	}
	invalid := p.closed || e == nil || e.receipt.Installed || (descriptor.Sequence != p.frontiers.V+1 && !((descriptor.RootNeutral || e.maintenance) && descriptor.Sequence == p.frontiers.V)) || e.receipt.Uncertain || (e.receipt.CanonicalLSN != 0 && (e.firstCanonicalLSN != p.frontiers.C+1 || e.firstCanonicalLSN > e.receipt.CanonicalLSN)) || (len(descriptor.Projections) != 0 && descriptor.Custody == nil) || (e.descriptor.Custody != nil && e.descriptor.Custody != descriptor.Custody)
	if invalid {
		err := error(ErrAcceptedReceipt)
		if p.closed {
			err = ErrClosed
		}
		if e != nil && e.receipt.Assigned && p.poison == nil {
			p.poison = err
			p.changed.Broadcast()
		}
		p.mu.Unlock()
		return AcceptedInstall{}, err
	}
	return AcceptedInstall{ticket: ticket, descriptor: descriptor}, nil
}

func (install *AcceptedInstall) Commit() {
	install.commit(false)
}

// CommitReturningRootCustody returns whether the original owner transfers back
// to the installer for off-gate cleanup. A witnessed root-covered native
// publication first binds the same owner as any other preparation and invokes
// this method only after its complete cut is visible. Obligations discovered
// at installation keep the original descriptor and owner on the FIFO.
func (install *AcceptedInstall) CommitReturningRootCustody() bool {
	return install.commit(true)
}

// CommitReturningNoWALRootCustody is the NoWAL counterpart to
// CommitReturningRootCustody for root-covered native publications with no
// command-WAL assignment (no preassigned custody, CanonicalLSN == 0) and no
// sparse FIFO obligations.
func (install *AcceptedInstall) CommitReturningNoWALRootCustody() bool {
	if install == nil || install.done || install.ticket.owner == nil {
		panic("invalid accepted installation")
	}
	p, e := install.ticket.entryLocked()
	d := &install.descriptor
	returnCustody := !e.receipt.Assigned && !e.receipt.WALCompleted && !e.receipt.WALStable &&
		e.firstCanonicalLSN == 0 && e.receipt.CanonicalLSN == 0 && !e.maintenance && !d.RootNeutral &&
		e.descriptor.Custody == nil && d.Custody != nil &&
		len(d.Projections) == 0 && d.SealTarget == nil && d.AdmittedBytes == 0 && d.CleanupBytes == 0
	if returnCustody {
		d.Custody = nil
	}
	e.descriptor = *d
	e.receipt.LogicalSequence, e.receipt.Installed = d.Sequence, true
	p.orderEntryLocked(install.ticket.slot, e)
	p.frontiers.V = d.Sequence
	p.coalesceCoveredTailLocked(install.ticket.slot, e)
	install.done = true
	p.changed.Broadcast()
	p.mu.Unlock()
	return returnCustody
}

func (install *AcceptedInstall) commit(returnCustody bool) bool {
	if install == nil || install.done || install.ticket.owner == nil {
		panic("invalid accepted installation")
	}
	p, e := install.ticket.entryLocked()
	d := &install.descriptor
	returnCustody = returnCustody && e.receipt.Assigned && e.receipt.WALCompleted && !e.receipt.WALStable &&
		e.firstCanonicalLSN == e.receipt.CanonicalLSN && !e.maintenance && !d.RootNeutral &&
		e.descriptor.Custody != nil && len(d.Projections) == 0 && d.SealTarget == nil && d.AdmittedBytes == 0 && d.CleanupBytes == 0
	if returnCustody {
		d.Custody = nil
	}
	e.descriptor = *d
	e.receipt.LogicalSequence, e.receipt.Installed = d.Sequence, true
	p.orderEntryLocked(install.ticket.slot, e)
	p.frontiers.V = d.Sequence
	if e.receipt.CanonicalLSN != 0 {
		p.frontiers.C = e.receipt.CanonicalLSN
	}
	// The engine has completed its whole-cut swap. Only now may the transient
	// covered slot merge into its preceding unguarded installed run. Assigned and
	// failed preparations retain their original slots until this boundary.
	p.coalesceCoveredTailLocked(install.ticket.slot, e)
	install.done = true
	p.changed.Broadcast()
	p.mu.Unlock()
	return returnCustody
}

// coalesceCoveredTailLocked preserves the original FIFO and all sparse ownership.
// A capture endpoint is marked while its engine writer exclusion still holds,
// so writes before CaptureAcceptedCut arrives cannot extend that endpoint.
func (p *acceptedPrefixState) coalesceCoveredTailLocked(slot int, e *acceptedEntry) {
	if p.count < 2 || p.order[(p.head+p.count-1)%len(p.order)] != slot || !rootCoverageEntry(e) {
		return
	}
	previous := &p.entries[p.order[(p.head+p.count-2)%len(p.order)]]
	if !rootCoverageEntry(previous) || (previous.receipt.CanonicalLSN == 0) != (e.receipt.CanonicalLSN == 0) || (p.activeCut != 0 && p.count-2 < p.cutCount) {
		return
	}
	previous.descriptor, previous.receipt = e.descriptor, e.receipt
	p.count--
	p.recycleLocked(slot, e)
}

func rootCoverageEntry(e *acceptedEntry) bool {
	d := &e.descriptor
	return e.receipt.Installed && !e.receipt.Uncertain && !e.receipt.Sealed &&
		!e.maintenance && !e.boundary && !e.handedOff && !e.retiring && !e.released && e.releaseErr == nil &&
		!d.RootNeutral && len(d.Projections) == 0 && d.Custody == nil && d.SealTarget == nil && d.AdmittedBytes == 0 && d.CleanupBytes == 0
}

// MarkAcceptedBoundary preserves the exact current engine endpoint before its
// writer exclusion is released. Roots and the finite cut may be retained later;
// CaptureAcceptedCut never reconstructs an interior LSN from logical distance.
// Repeated marks are harmless. A failed rollover may leave a conservative mark.
func (c *Coordinator) MarkAcceptedBoundary(through SealedPrefix) error {
	c = c.AcceptedPrefixOwner()
	if c == nil {
		return ErrAcceptedReceipt
	}
	p := &c.accepted
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.markAcceptedBoundaryLocked(through)
}

func (p *acceptedPrefixState) markAcceptedBoundaryLocked(through SealedPrefix) error {
	if p.poison != nil {
		return p.poison
	}
	if p.closed {
		return ErrClosed
	}
	if through != (SealedPrefix{LogicalSequence: p.frontiers.V, CanonicalLSN: p.frontiers.C}) {
		return ErrAcceptedReceipt
	}
	if through == p.frontiers.S {
		return nil
	}
	if p.count == 0 {
		return ErrAcceptedReceipt
	}
	e := &p.entries[p.order[(p.head+p.count-1)%len(p.order)]]
	if !e.receipt.Installed || e.receipt.Uncertain || e.receipt.LogicalSequence != through.LogicalSequence ||
		(e.receipt.CanonicalLSN != 0 && e.receipt.CanonicalLSN != through.CanonicalLSN) {
		return ErrAcceptedReceipt
	}
	e.boundary = true
	return nil
}

// MarkAcceptedRootNeutralBoundary closes only an actual installed root-neutral
// suffix after the supplied exact root endpoint. The caller holds the original
// COW writer exclusion: ordinary assignments cannot be waiting behind it. The
// independent WAL barrier producer can finish assignment/installation without
// that exclusion, so its in-flight tail may be joined on the original condition.
// Proof and the unchanged strict boundary check share one accepted latch.
func (c *Coordinator) MarkAcceptedRootNeutralBoundary(through SealedPrefix) (SealedPrefix, error) {
	c = c.AcceptedPrefixOwner()
	if c == nil {
		return SealedPrefix{}, ErrAcceptedReceipt
	}
	p := &c.accepted
	p.mu.Lock()
	defer p.mu.Unlock()
	for {
		if p.poison != nil {
			return SealedPrefix{}, p.poison
		}
		if p.closed {
			return SealedPrefix{}, ErrClosed
		}
		if through.LogicalSequence != p.frontiers.V || through.CanonicalLSN > p.frontiers.C || through.CanonicalLSN < p.frontiers.S.CanonicalLSN {
			return SealedPrefix{}, ErrAcceptedReceipt
		}
		endpoint, anchored, pending := through, through == p.frontiers.S, false
		for i := 0; i < p.count; i++ {
			e := &p.entries[p.order[(p.head+i)%len(p.order)]]
			r, d := &e.receipt, &e.descriptor
			if !anchored {
				if r.Installed && !r.Uncertain && r.LogicalSequence == through.LogicalSequence && r.CanonicalLSN == through.CanonicalLSN {
					anchored = true
					continue
				}
				if r.CanonicalLSN > through.CanonicalLSN {
					return SealedPrefix{}, ErrAcceptedReceipt
				}
				continue
			}
			if !r.Installed && !r.Uncertain {
				pending = true
				break
			}
			if r.Uncertain || !r.Assigned || r.LogicalSequence != through.LogicalSequence || !d.RootNeutral || len(d.Projections) != 0 || d.Custody != nil || d.SealTarget != nil || d.AdmittedBytes != 0 || d.CleanupBytes != 0 || endpoint.CanonicalLSN == ^uint64(0) || e.firstCanonicalLSN != endpoint.CanonicalLSN+1 || r.CanonicalLSN < e.firstCanonicalLSN {
				return SealedPrefix{}, ErrAcceptedReceipt
			}
			endpoint.CanonicalLSN = r.CanonicalLSN
		}
		if !anchored {
			return SealedPrefix{}, ErrAcceptedReceipt
		}
		if pending {
			p.changed.Wait()
			continue
		}
		return endpoint, p.markAcceptedBoundaryLocked(endpoint)
	}
}

// Abort is a deferred safeguard for a native publication that did not reach
// its nonfallible cut swap. The assigned receipt remains terminally poisoned.
func (install *AcceptedInstall) Abort() {
	if install == nil || install.done || install.ticket.owner == nil {
		return
	}
	p := &install.ticket.owner.accepted
	if p.poison == nil {
		p.poison = ErrAcceptedReceipt
	}
	install.done = true
	p.changed.Broadcast()
	p.mu.Unlock()
}

func (ticket AcceptedTicket) InstallAccepted(descriptor AcceptedDescriptor) error {
	install, err := ticket.BeginInstall(descriptor)
	if err != nil {
		return err
	}
	install.Commit()
	return nil
}

func (ticket AcceptedTicket) Valid() bool { return ticket.owner != nil && ticket.nonce != 0 }

// CheckUnassignedBarrier authenticates an ordinary reservation before the
// original raw append sequencer can spend it on a root-neutral WAL barrier.
// The caller owns the capability exclusively through that append.
func (ticket AcceptedTicket) CheckUnassignedBarrier(owner *Coordinator) error {
	if ticket.owner == nil || ticket.owner != owner.AcceptedPrefixOwner() {
		return ErrAcceptedReceipt
	}
	p := &ticket.owner.accepted
	p.mu.Lock()
	defer p.mu.Unlock()
	_, e := ticket.entryLocked()
	if p.closed || e == nil || e.maintenance || e.receipt.Assigned || e.receipt.Installed || e.descriptor.Custody != nil {
		return ErrAcceptedReceipt
	}
	return p.poison
}

// CancelAccepted cancels only an unassigned private reservation. Its caller
// still owns native private preparation and disposes it through its own path.
func (ticket AcceptedTicket) CancelAccepted() error {
	if ticket.owner == nil {
		return nil
	}
	p := &ticket.owner.accepted
	p.mu.Lock()
	defer p.mu.Unlock()
	_, e := ticket.entryLocked()
	if e == nil {
		return ErrAcceptedReceipt
	}
	if e.receipt.Assigned || e.receipt.Installed {
		return ErrAcceptedReceipt
	}
	p.recycleLocked(ticket.slot, e)
	p.changed.Broadcast()
	return nil
}

func (p *acceptedPrefixState) recycleLocked(slot int, e *acceptedEntry) {
	maintenance := e.maintenance
	*e = acceptedEntry{}
	if maintenance {
		p.maintenanceUsed = false
	} else {
		p.free[p.freeCount] = slot
		p.freeCount++
	}
}

func (c *Coordinator) LogicalFrontiers() LogicalFrontiers {
	c = c.AcceptedPrefixOwner()
	if c == nil {
		return LogicalFrontiers{}
	}
	p := &c.accepted
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.frontiers
}

// AcceptedPendingCount reports the number of ordered accepted entries, which
// can each cover more than one installed command.
func (c *Coordinator) AcceptedPendingCount() int {
	c = c.AcceptedPrefixOwner()
	if c == nil {
		return 0
	}
	p := &c.accepted
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.count
}

// ObserveStableWAL accepts only the canonical WAL owner's completed sync proof.
// Physical root sealing must never call this method to invent W.
func (c *Coordinator) ObserveStableWAL(lsn uint64) {
	c = c.AcceptedPrefixOwner()
	if c == nil {
		return
	}
	p := &c.accepted
	p.mu.Lock()
	defer p.mu.Unlock()
	if lsn > p.frontiers.W {
		p.frontiers.W = lsn
	}
	if p.changed != nil {
		p.changed.Broadcast()
	}
}

func (c *Coordinator) PoisonAccepted(err error) {
	c = c.AcceptedPrefixOwner()
	if c == nil || err == nil {
		return
	}
	p := &c.accepted
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.poison == nil {
		p.poison = err
	}
	if p.changed != nil {
		p.changed.Broadcast()
	}
}

// AcceptedPrefixAllocationBytes covers fixed queue storage and added logical
// coordinator control. It is admitted once, outside ordinary publication.
func AcceptedPrefixAllocationBytes(capacity int) (uint64, error) {
	if capacity <= 0 || uint64(capacity) > ^uint64(0)/uint64(unsafe.Sizeof(acceptedEntry{}))-1 {
		return 0, ErrAcceptedCapacity
	}
	n := uint64(capacity)
	charge := retainedalloc.AllocationCharge(uint64(unsafe.Sizeof(acceptedPrefixState{}))) + retainedalloc.AllocationCharge(uint64(unsafe.Sizeof(sync.Cond{})))
	for _, raw := range [3]uint64{(n + 1) * uint64(unsafe.Sizeof(acceptedEntry{})), (n + 1) * uint64(unsafe.Sizeof(int(0))), n * uint64(unsafe.Sizeof(int(0)))} {
		added := retainedalloc.AllocationCharge(raw)
		if added > ^uint64(0)-charge {
			return 0, ErrAcceptedCapacity
		}
		charge += added
	}
	return charge, nil
}

// AcceptedCut is one finite complete prefix. New acceptances append behind it;
// the original descriptor/plan/assets remain in their slots through handoff.
// Only the outer disk coordinator may have a cut active at a time.
type AcceptedCut struct {
	owner        *Coordinator
	nonce        uint64
	start, count int
	through      SealedPrefix
	rootSet      LogicalRootSet
}

// Through and RootSet expose by-value observations without allowing a caller
// to rewrite the authority stored in the original capture capability.
func (cut AcceptedCut) Through() SealedPrefix   { return cut.through }
func (cut AcceptedCut) RootSet() LogicalRootSet { return cut.rootSet }
func (cut AcceptedCut) Valid() bool             { return cut.owner != nil && cut.nonce != 0 }

// CaptureAcceptedCut binds a root-set retained once by the outer disk owner.
// The producer captures through and roots coherently under its existing engine
// lease/latch, then calls here after releasing gates needed by retirement.
// Entries retain sparse native plans/assets only; raw effects stay in their
// existing COW sources. No per-write whole-cut reader is created.
func (c *Coordinator) CaptureAcceptedCut(through SealedPrefix, roots LogicalRootSet) (AcceptedCut, error) {
	c = c.AcceptedPrefixOwner()
	if c == nil {
		return AcceptedCut{}, ErrAcceptedReceipt
	}
	p := &c.accepted
	p.mu.Lock()
	defer p.mu.Unlock()
	for p.retiring != 0 && p.poison == nil && !p.closed {
		p.changed.Wait()
	}
	if p.poison != nil {
		return AcceptedCut{}, p.poison
	}
	if !sameLogicalRootSet(roots, roots) || p.closed || p.changed == nil || p.activeCut != 0 || through.LogicalSequence < p.frontiers.S.LogicalSequence || through.CanonicalLSN < p.frontiers.S.CanonicalLSN || through.LogicalSequence > p.frontiers.V || through.CanonicalLSN > p.frontiers.C {
		return AcceptedCut{}, ErrAcceptedReceipt
	}
	count, start := 0, 0
	reached := p.frontiers.S
	for ; count < p.count; count++ {
		e := &p.entries[p.order[(p.head+count)%len(p.order)]]
		if e.receipt.LogicalSequence > through.LogicalSequence || e.receipt.CanonicalLSN > through.CanonicalLSN {
			break
		}
		if !e.receipt.Installed || e.receipt.Uncertain {
			return AcceptedCut{}, ErrAcceptedReceipt
		}
		reached.LogicalSequence = e.receipt.LogicalSequence
		if e.receipt.CanonicalLSN != 0 {
			reached.CanonicalLSN = e.receipt.CanonicalLSN
		}
		if e.handedOff && start == count {
			start = count + 1
		}
	}
	if reached != through {
		return AcceptedCut{}, ErrAcceptedReceipt
	}
	p.cutNonce++
	if p.cutNonce == 0 {
		panic("accepted cut nonce exhausted")
	}
	if count != 0 {
		p.entries[p.order[(p.head+count-1)%len(p.order)]].boundary = true
	}
	p.activeCut, p.cutCount = p.cutNonce, count
	p.cutThrough, p.cutRootSet = through, roots
	return AcceptedCut{owner: c, nonce: p.cutNonce, start: start, count: count, through: through, rootSet: roots}, nil
}

// Root projections are opaque comparable native identities (normally pointers).
// Reject noncomparable containers rather than comparing mutable contents.
func sameLogicalRootSet(a, b LogicalRootSet) bool {
	same := func(x, y any) bool {
		if x == nil || y == nil {
			return x == nil && y == nil
		}
		t := reflect.TypeOf(x)
		return t == reflect.TypeOf(y) && t.Comparable() && x == y
	}
	return same(a.Raw, b.Raw) && same(a.Semantic, b.Semantic)
}

// validatePhysicalCandidate runs before EnqueueBuilt's final fallible step.
// Native materialization belongs to the producer/group bound to this cut;
// canonical coverage and physical acceptance identity are checked here.
func (cut AcceptedCut) validatePhysicalCandidate(c *Coordinator, candidate *PreparedRootCandidate) error {
	if candidate == nil {
		return ErrAcceptedReceipt
	}
	return cut.ValidatePhysicalCoverage(c, candidate.frontier.appliedCommandLSN)
}

// ValidatePhysicalCoverage proves that this coordinator still holds the exact
// captured, already-installed prefix that the physical publication covers.
func (cut AcceptedCut) ValidatePhysicalCoverage(c *Coordinator, appliedLSN uint64) error {
	if cut.owner == nil || c.AcceptedPrefixOwner() != cut.owner || appliedLSN != cut.through.CanonicalLSN {
		return ErrAcceptedReceipt
	}
	p := &cut.owner.accepted
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.poison != nil {
		return p.poison
	}
	if p.closed || p.activeCut != cut.nonce || p.cutCount != cut.count || p.cutThrough != cut.through || !sameLogicalRootSet(p.cutRootSet, cut.rootSet) {
		return ErrAcceptedReceipt
	}
	return nil
}

// Range visits the captured sparse native plans without building a second
// projection table. Its callback runs outside kernel and engine read latches.
func (cut AcceptedCut) Range(visit func(AcceptedDescriptor, AcceptedReceipt) error) error {
	if cut.owner == nil || visit == nil {
		return ErrAcceptedReceipt
	}
	p := &cut.owner.accepted
	for i := cut.start; i < cut.count; i++ {
		p.mu.Lock()
		if p.activeCut != cut.nonce || p.cutCount != cut.count || p.cutThrough != cut.through || !sameLogicalRootSet(p.cutRootSet, cut.rootSet) {
			p.mu.Unlock()
			return ErrAcceptedReceipt
		}
		e := &p.entries[p.order[(p.head+i)%len(p.order)]]
		descriptor, receipt := e.descriptor, e.receipt
		p.mu.Unlock()
		if err := visit(descriptor, receipt); err != nil {
			return err
		}
	}
	return nil
}

// CompleteHandoff maps exactly this captured prefix to the actual accepted
// disk generation. It follows the cache's matching-generation installation.
// No later current root or sampled command maximum participates in this proof.
func (cut AcceptedCut) CompleteHandoff(seal PhysicalSealReceipt) error {
	if cut.owner == nil || !seal.Valid() || seal.logicalOwner != cut.owner || seal.cutNonce != cut.nonce || seal.through != cut.through {
		return ErrAcceptedReceipt
	}
	p := &cut.owner.accepted
	p.mu.Lock()
	if p.activeCut != cut.nonce || p.cutCount != cut.count || p.cutThrough != cut.through || !sameLogicalRootSet(p.cutRootSet, cut.rootSet) {
		p.mu.Unlock()
		return ErrAcceptedReceipt
	}
	for i := cut.start; i < cut.count; i++ {
		e := &p.entries[p.order[(p.head+i)%len(p.order)]]
		if e.handedOff {
			p.mu.Unlock()
			return ErrAcceptedReceipt
		}
		e.seal, e.handedOff = seal, true
		if e.descriptor.SealTarget != nil {
			e.descriptor.SealTarget.BindAcceptedPhysicalSeal(seal)
			e.descriptor.SealTarget = nil
		}
	}
	p.activeCut, p.cutCount = 0, 0
	p.cutThrough, p.cutRootSet = SealedPrefix{}, LogicalRootSet{}
	p.changed.Broadcast()
	p.mu.Unlock()
	if seal.Sealed() {
		cut.owner.observeAcceptedPhysicalSeal(seal.coordinator, seal.sequence)
	}
	return cut.owner.drainSealedAccepted()
}

// Abandon ends only private disk construction. The abandoned cut's sources
// stay queued for a later disk pass, but a sealed predecessor can now drain.
func (cut AcceptedCut) Abandon() error {
	if cut.owner == nil {
		return nil
	}
	p := &cut.owner.accepted
	p.mu.Lock()
	if p.activeCut != cut.nonce || p.cutCount != cut.count || p.cutThrough != cut.through || !sameLogicalRootSet(p.cutRootSet, cut.rootSet) {
		p.mu.Unlock()
		return ErrAcceptedReceipt
	}
	p.activeCut, p.cutCount = 0, 0
	p.cutThrough, p.cutRootSet = SealedPrefix{}, LogicalRootSet{}
	p.changed.Broadcast()
	p.mu.Unlock()
	// The physical dispatcher may have observed a seal while this cut still
	// held queue offsets stable. Resume that drain without waiting for new I/O.
	return cut.owner.drainSealedAccepted()
}

func (c *Coordinator) observeAcceptedPhysicalSeal(physical *Coordinator, sequence uint64) {
	c = c.AcceptedPrefixOwner()
	if c == nil {
		return
	}
	p := &c.accepted
	p.mu.Lock()
	defer p.mu.Unlock()
	for i := 0; i < p.count; i++ {
		e := &p.entries[p.order[(p.head+i)%len(p.order)]]
		if e.handedOff && e.seal.coordinator == physical && e.seal.sequence <= sequence {
			e.receipt.Sealed = true
		}
	}
	if p.changed != nil {
		p.changed.Broadcast()
	}
}

// drainSealedAccepted consumes original native references outside all kernel
// and physical coordinator locks. A refused release is never replayed; its
// original error poisons the prefix and the original finalizer retains debt.
func (c *Coordinator) drainSealedAccepted() error {
	c = c.AcceptedPrefixOwner()
	if c == nil {
		return nil
	}
	p := &c.accepted
	for {
		p.mu.Lock()
		if p.poison != nil {
			err := p.poison
			p.mu.Unlock()
			return err
		}
		if p.closed || p.count == 0 || p.activeCut != 0 {
			p.mu.Unlock()
			return nil
		}
		slot := p.order[p.head]
		e := &p.entries[slot]
		if !e.handedOff || !e.receipt.Sealed || e.retiring {
			p.mu.Unlock()
			return nil
		}
		e.retiring = true
		p.retiring++
		custody := e.descriptor.Custody
		p.mu.Unlock()
		completion, err := releaseAcceptedCustody(custody)
		custody = nil
		p.mu.Lock()
		e = &p.entries[slot]
		e.retiring = false
		p.retiring--
		e.released = true
		e.releaseErr = err
		if err != nil && (completion.Refund != nil || completion.RequestRefund != nil) {
			panic("failed accepted cleanup transferred accounting")
		}
		if err != nil {
			p.poison = err
			p.changed.Broadcast()
			p.mu.Unlock()
			return err
		}
		p.frontiers.S.LogicalSequence = e.receipt.LogicalSequence
		if e.receipt.CanonicalLSN != 0 {
			p.frontiers.S.CanonicalLSN = e.receipt.CanonicalLSN
		}
		p.head = (p.head + 1) % len(p.order)
		p.count--
		p.recycleLocked(slot, e)
		p.changed.Broadcast()
		p.mu.Unlock()
		completion.Complete()
	}
}

// WaitAccepted joins the requested logical/canonical seal after the caller has
// ended its in-flight publication and released every gate needed by the drain.
func (c *Coordinator) WaitAccepted(ctx context.Context, through SealedPrefix) error {
	c = c.AcceptedPrefixOwner()
	if c == nil {
		return ErrAcceptedReceipt
	}
	p := &c.accepted
	p.mu.Lock()
	if p.changed == nil {
		p.mu.Unlock()
		return ErrAcceptedReceipt
	}
	stop := context.AfterFunc(ctx, func() { p.mu.Lock(); p.changed.Broadcast(); p.mu.Unlock() })
	defer stop()
	defer p.mu.Unlock()
	for {
		if p.poison != nil {
			return p.poison
		}
		if p.frontiers.S.LogicalSequence >= through.LogicalSequence && p.frontiers.S.CanonicalLSN >= through.CanonicalLSN {
			return nil
		}
		if p.closed {
			return ErrClosed
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		p.changed.Wait()
	}
}

// AcceptedError is the original terminal prefix refusal, if any.
func (c *Coordinator) AcceptedError() error {
	c = c.AcceptedPrefixOwner()
	if c == nil {
		return nil
	}
	p := &c.accepted
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.poison
}

// CloseAccepted follows producer withdrawal and the last disk drain. It joins
// an original release already in flight without holding gates it needs, then
// consumes each remaining original reference once, preserving terminal poison.
func (c *Coordinator) closeAccepted() error {
	c = c.AcceptedPrefixOwner()
	if c == nil {
		return nil
	}
	p := &c.accepted
	p.mu.Lock()
	if p.changed == nil {
		p.mu.Unlock()
		return nil
	}
	if p.closing {
		for !p.closeDone {
			p.changed.Wait()
		}
		err := p.closeErr
		p.mu.Unlock()
		return err
	}
	p.closing = true
	p.closed = true
	p.changed.Broadcast()
	for {
		busy := false
		for i := range p.entries {
			if p.entries[i].retiring {
				busy = true
				break
			}
		}
		if !busy {
			break
		}
		p.changed.Wait()
	}
	originalErr := p.poison
	p.activeCut, p.cutCount = 0, 0
	p.cutThrough, p.cutRootSet = SealedPrefix{}, LogicalRootSet{}
	for i := range p.entries {
		e := &p.entries[i]
		if !e.reserved || e.released {
			continue
		}
		if e.descriptor.Custody == nil {
			// The cache has withdrawn producers. Return unspent reservations
			// even if unrelated failed custody keeps these arrays admitted.
			if !e.receipt.Assigned && !e.receipt.Installed {
				p.recycleLocked(i, e)
			}
			continue
		}
		e.retiring = true
		custody := e.descriptor.Custody
		p.mu.Unlock()
		completion, err := releaseAcceptedCustody(custody)
		custody = nil
		p.mu.Lock()
		e = &p.entries[i]
		e.retiring = false
		e.released = true
		e.releaseErr = err
		if err == nil {
			e.descriptor = AcceptedDescriptor{}
		}
		if err != nil {
			originalErr = errors.Join(originalErr, err)
			if p.poison == nil {
				p.poison = err
			}
		}
		p.changed.Broadcast()
		if err != nil && (completion.Refund != nil || completion.RequestRefund != nil) {
			panic("failed accepted cleanup transferred accounting")
		}
		p.mu.Unlock()
		completion.Complete()
		p.mu.Lock()
	}
	// Failed original entries keep their exact Custody, first error and admitted
	// containing arrays. Successful siblings may be scrubbed/refunded once.
	failed := false
	for i := range p.entries {
		if p.entries[i].releaseErr != nil {
			failed = true
			break
		}
	}
	if !failed {
		clear(p.entries)
		clear(p.order)
		clear(p.free)
		p.entries, p.order, p.free = nil, nil, nil
	}
	p.count, p.freeCount, p.head = 0, 0, 0
	p.closeErr, p.closeDone = originalErr, true
	p.changed.Broadcast()
	p.mu.Unlock()
	return originalErr
}

// AcceptedCleanupFailed reports terminal original custody still retained in
// the original queue allocation. The caller must retain its containing lease.
func (c *Coordinator) AcceptedCleanupFailed() bool {
	c = c.AcceptedPrefixOwner()
	if c == nil {
		return false
	}
	p := &c.accepted
	p.mu.Lock()
	defer p.mu.Unlock()
	for i := range p.entries {
		if p.entries[i].releaseErr != nil {
			return true
		}
	}
	return false
}

// CloseAcceptedWithCompletion leaves the original containing refund with the
// caller, which may still need the final cleanup observation before detaching.
func (c *Coordinator) CloseAcceptedWithCompletion() (StableResourceTokenReleaseCompletionV6, error) {
	err := c.closeAccepted()
	c = c.AcceptedPrefixOwner()
	if c == nil {
		return StableResourceTokenReleaseCompletionV6{}, err
	}
	c.mu.Lock()
	completion := c.metadataHeaderCompletionLocked()
	c.mu.Unlock()
	return completion, err
}
func (c *Coordinator) CloseAccepted() error {
	completion, err := c.CloseAcceptedWithCompletion()
	c = nil
	completion.Complete()
	return err
}
