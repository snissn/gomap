package memtable

import (
	"errors"
	"fmt"
	"github.com/snissn/gomap/TreeDB/internal/retainedalloc"
	"math"
	"sync"
	"sync/atomic"
	"unsafe"
)

var (
	ErrCOWCapacity = errors.New("immutable memtable capacity exhausted")
	ErrCOWClosed   = errors.New("immutable memtable owner closed")
	ErrCOWPending  = errors.New("immutable memtable preparation already pending")
)

// COWLimits bounds engine-owned allocation charges, not RSS or GC timing.
// All fields must be positive; zero is deliberately not an unlimited setting.
type COWLimits struct {
	MaxViews, MaxGenerations, MaxSources, MaxResources                   int
	MaxGenerationBytes, MaxTotalBytes, MaxRetiredBytes, MaxInFlightBytes uint64
}

func DefaultCOWLimits() COWLimits {
	return COWLimits{MaxViews: 1024, MaxGenerations: 64, MaxSources: 32,
		MaxResources: 256, MaxGenerationBytes: 64 << 20, MaxTotalBytes: 512 << 20,
		MaxRetiredBytes: 512 << 20, MaxInFlightBytes: 64 << 20}
}

func (l COWLimits) Validate() error {
	if l.MaxViews <= 0 || l.MaxGenerations <= 0 || l.MaxSources <= 0 || l.MaxResources <= 0 ||
		l.MaxGenerationBytes == 0 || l.MaxTotalBytes == 0 || l.MaxRetiredBytes == 0 || l.MaxInFlightBytes == 0 {
		return fmt.Errorf("COW limits must all be finite and positive")
	}
	if l.MaxGenerations > 1<<20 || l.MaxSources > l.MaxGenerations || l.MaxViews > 1<<24 || l.MaxResources > 1<<20 ||
		l.MaxGenerationBytes > math.MaxInt64 || l.MaxTotalBytes > math.MaxInt64 || l.MaxRetiredBytes > math.MaxInt64 || l.MaxInFlightBytes > math.MaxInt64 {
		return fmt.Errorf("COW limits exceed supported bounds")
	}
	if l.MaxGenerationBytes > l.MaxTotalBytes || l.MaxGenerationBytes > l.MaxRetiredBytes {
		return fmt.Errorf("COW generation limit exceeds total or retirement capacity")
	}
	return nil
}

type COWStats struct {
	TotalBytes, HistoryBytes, ReservedBytes, RetiredBytes, PeakBytes, ControlBytes, DeferredBytes uint64
	ExternalBytes                                                                                 uint64
	Views, Generations, Sources, ExternalLeases                                                   int
}

const (
	cowIdleReadMaxSlots  = 16
	cowIdleReadMaxBytes  = 512 << 10
	cowIdleBatchMaxSlots = 2
	cowIdleBatchMaxBytes = 8 << 20

	cowFastExtShards     = 64
	cowFastExtShardMask  = cowFastExtShards - 1
	cowFastExtMinBudget  = 1 << 20  // 1 MiB minimum budget to enable sharded fast external leases
	cowFastExtMaxLease   = 32 << 10 // 32 KiB max single fast-path lease charge
	cowFastExtShardChunk = 64 << 10 // 64 KiB pre-carved per active shard
	cowFastExtMaxCarved  = 4 << 20  // 4 MiB cap across all shards
	cowFastAvailBits     = 40
	cowFastAvailMask     = (uint64(1) << cowFastAvailBits) - 1
	cowFastLeasesShift   = 40
	cowFastLeasesMask    = (uint64(1) << 23) - 1
	cowFastShardFrozen   = uint64(1) << 63

	cowLeaseStateOpen   uint32 = 0
	cowLeaseStateClosed uint32 = 1
	cowLeaseStateLocked uint32 = 2
)

type cowFastExtShard struct {
	state    atomic.Uint64 // [63: frozen][62..40: active leases][39..0: available bytes]
	minAvail atomic.Uint64 // minimum avail observed since last drain/carve
	carved   uint64        // guarded by b.mu: total bytes carved into this shard
	orphans  int           // guarded by b.mu: active leases folded into b.stats on freeze
	_        [64 - 3*8 - unsafe.Sizeof(int(0))]byte
}

type cowFastExtPool struct {
	carved uint64 // guarded by b.mu: sum of carved bytes across shards
	_      [56]byte
	shards [cowFastExtShards]cowFastExtShard
}

func cowFastShardIndex() uint8 {
	var anchor byte
	h := uint64(uintptr(unsafe.Pointer(&anchor)))
	h ^= h >> 13
	h *= 0xff51afd7ed558ccd
	h ^= h >> 33
	return uint8(h & cowFastExtShardMask)
}

// COWBudget is shared by the fixed shard vector and its frozen generations.
// C2 charges caller-owned cut/vector/backend-lease allocations through an
// external lease before allocation, or ExtraBytes before private preparation.
type COWBudget struct {
	mu               sync.Mutex
	limits           COWLimits
	stats            COWStats
	closed           bool
	idleBatchCount   uint8
	maintenanceChild bool // immutable before publication; ordinary hot path skips partition cleanup
	idleReadCount    uint8
	idleRead         [cowIdleReadMaxSlots]cowIdleReadScratch
	idleBatch        [cowIdleBatchMaxSlots]cowIdleBatchScratch
	// Exactly one coarse physical-maintenance partition. Its original parent
	// lease is retained through Close and the last child finalizer.
	maintenance        *COWBudget
	reservation        *COWExternalLease
	maintenanceRefunds uint64
	fastExt            *cowFastExtPool // immutable after NewCOWBudget; nil for small or maintenance budgets
	fastHeadroom       atomic.Uint64
}

func NewCOWBudget(limits COWLimits) (*COWBudget, error) {
	return newCOWBudget(limits, true)
}

func newCOWBudget(limits COWLimits, allowFast bool) (*COWBudget, error) {
	if err := limits.Validate(); err != nil {
		return nil, err
	}
	control := cowAllocation(uint64(unsafe.Sizeof(COWBudget{})))
	var fastExt *cowFastExtPool
	if allowFast && limits.MaxTotalBytes >= cowFastExtMinBudget &&
		limits.MaxInFlightBytes >= cowFastExtMinBudget &&
		limits.MaxRetiredBytes >= cowFastExtMinBudget {
		poolCharge := cowAllocation(uint64(unsafe.Sizeof(cowFastExtPool{})))
		if sum, ok := cowAdd(control, poolCharge); ok && sum <= limits.MaxTotalBytes {
			control = sum
			fastExt = new(cowFastExtPool)
		}
	}
	if control > limits.MaxTotalBytes {
		return nil, ErrCOWCapacity
	}
	b := &COWBudget{
		limits:  limits,
		stats:   COWStats{TotalBytes: control, PeakBytes: control, ControlBytes: control},
		fastExt: fastExt,
	}
	b.updateFastHeadroomLocked()
	return b, nil
}

// HasFastHeadroom reports whether the budget currently has at least bytes of
// uncontested headroom across total, in-flight, and retirement limits without
// acquiring b.mu or reclaiming idle scratch. Callers that observe false must
// fall back to the authoritative locked admission path.
func (b *COWBudget) HasFastHeadroom(bytes uint64) bool {
	if b == nil {
		return false
	}
	return b.fastHeadroom.Load() >= bytes
}

func (b *COWBudget) fastCarvedLocked() uint64 {
	if b.fastExt == nil {
		return 0
	}
	return b.fastExt.carved
}

func (b *COWBudget) unallocatedHeadroomLocked() uint64 {
	if b.closed || b.stats.ExternalLeases == int(^uint(0)>>1) {
		return 0
	}
	carved := b.fastCarvedLocked()
	totalUsed, ok := cowAdd(b.stats.TotalBytes, carved)
	if !ok || totalUsed >= b.limits.MaxTotalBytes {
		return 0
	}
	free := b.limits.MaxTotalBytes - totalUsed
	reservedUsed, ok := cowAdd(b.stats.ReservedBytes, carved)
	if !ok || reservedUsed >= b.limits.MaxInFlightBytes {
		return 0
	}
	if rem := b.limits.MaxInFlightBytes - reservedUsed; rem < free {
		free = rem
	}
	retiredUsed, ok := cowAdd(b.stats.HistoryBytes, reservedUsed)
	if ok {
		retiredUsed, ok = cowAdd(retiredUsed, b.stats.DeferredBytes)
	}
	if !ok || retiredUsed >= b.limits.MaxRetiredBytes {
		return 0
	}
	if rem := b.limits.MaxRetiredBytes - retiredUsed; rem < free {
		free = rem
	}
	return free
}

func (b *COWBudget) updateFastHeadroomLocked() {
	b.fastHeadroom.Store(b.unallocatedHeadroomLocked())
}

func (b *COWBudget) fastUsageLocked() (inUse, sumPeak uint64, leases int) {
	if b.fastExt == nil || b.fastExt.carved == 0 {
		return 0, 0, 0
	}
	for i := range b.fastExt.shards {
		s := &b.fastExt.shards[i]
		if s.carved == 0 {
			continue
		}
		st := s.state.Load()
		avail := st & cowFastAvailMask
		leases += int((st >> cowFastLeasesShift) & cowFastLeasesMask)
		inUse += s.carved - avail
		minAvail := s.minAvail.Load()
		if minAvail > avail {
			minAvail = avail
		}
		sumPeak += s.carved - minAvail
	}
	return inUse, sumPeak, leases
}

func (b *COWBudget) statsSnapshotLocked() COWStats {
	out := b.stats
	if b.fastExt == nil || b.fastExt.carved == 0 {
		return out
	}
	inUse, sumPeak, leases := b.fastUsageLocked()
	out.TotalBytes += inUse
	out.ReservedBytes += inUse
	out.ExternalBytes += inUse
	out.ExternalLeases += leases
	if peakTotal := b.stats.TotalBytes + sumPeak; peakTotal > out.PeakBytes {
		out.PeakBytes = peakTotal
	}
	if out.TotalBytes > out.PeakBytes {
		out.PeakBytes = out.TotalBytes
	}
	if out.PeakBytes > b.stats.PeakBytes {
		b.stats.PeakBytes = out.PeakBytes
	}
	return out
}

func (b *COWBudget) tryFastAcquire(idx uint8, charge uint64) bool {
	s := &b.fastExt.shards[idx]
	for {
		cur := s.state.Load()
		if cur&cowFastShardFrozen != 0 {
			return false
		}
		avail := cur & cowFastAvailMask
		leases := (cur >> cowFastLeasesShift) & cowFastLeasesMask
		if avail == 0 || charge > avail || leases >= cowFastLeasesMask {
			return false
		}
		newAvail := avail - charge
		next := ((leases + 1) << cowFastLeasesShift) | newAvail
		if s.state.CompareAndSwap(cur, next) {
			for {
				prevMin := s.minAvail.Load()
				if newAvail >= prevMin || s.minAvail.CompareAndSwap(prevMin, newAvail) {
					break
				}
			}
			return true
		}
	}
}

func (b *COWBudget) tryFastRelease(idx uint8, charge uint64) bool {
	s := &b.fastExt.shards[idx]
	for {
		cur := s.state.Load()
		if cur&cowFastShardFrozen != 0 {
			return false
		}
		avail := cur & cowFastAvailMask
		leases := (cur >> cowFastLeasesShift) & cowFastLeasesMask
		next := ((leases - 1) << cowFastLeasesShift) | (avail + charge)
		if s.state.CompareAndSwap(cur, next) {
			return true
		}
	}
}

func (b *COWBudget) tryCarveFastShardLocked(idx uint8, charge uint64) bool {
	if b.fastExt == nil || b.maintenanceChild || b.closed || charge > cowFastExtMaxLease {
		return false
	}
	s := &b.fastExt.shards[idx]
	if s.carved != 0 {
		return b.tryFastAcquire(idx, charge)
	}
	if s.orphans != 0 {
		return false
	}
	chunk := uint64(cowFastExtShardChunk)
	if chunk < charge || b.fastExt.carved+chunk > cowFastExtMaxCarved {
		return false
	}
	if b.unallocatedHeadroomLocked() < 4*chunk {
		return false
	}
	if b.stats.ExternalLeases > int(^uint(0)>>1)-int(cowFastLeasesMask) {
		return false
	}
	avail := chunk - charge
	s.carved = chunk
	b.fastExt.carved += chunk
	s.minAvail.Store(avail)
	s.state.Store((uint64(1) << cowFastLeasesShift) | avail)
	inUse, sumPeak, _ := b.fastUsageLocked()
	if peakTotal := b.stats.TotalBytes + sumPeak; peakTotal > b.stats.PeakBytes {
		b.stats.PeakBytes = peakTotal
	}
	if total := b.stats.TotalBytes + inUse; total > b.stats.PeakBytes {
		b.stats.PeakBytes = total
	}
	b.updateFastHeadroomLocked()
	return true
}

func (b *COWBudget) drainFastShardsLocked() bool {
	if b.fastExt == nil || b.fastExt.carved == 0 {
		return false
	}
	reclaimed := false
	var totalInUse, sumPeak uint64
	var totalLeases int
	for i := range b.fastExt.shards {
		s := &b.fastExt.shards[i]
		if s.carved == 0 {
			continue
		}
		var finalState uint64
		for {
			cur := s.state.Load()
			if cur&cowFastShardFrozen != 0 {
				finalState = cur
				break
			}
			if s.state.CompareAndSwap(cur, cur|cowFastShardFrozen) {
				finalState = cur
				break
			}
		}
		avail := finalState & cowFastAvailMask
		activeLeases := int((finalState >> cowFastLeasesShift) & cowFastLeasesMask)
		totalInUse += s.carved - avail
		minAvail := s.minAvail.Load()
		if minAvail > avail {
			minAvail = avail
		}
		sumPeak += s.carved - minAvail
		totalLeases += activeLeases
		s.orphans += activeLeases
		b.fastExt.carved -= s.carved
		s.carved = 0
		s.minAvail.Store(0)
		s.state.Store(cowFastShardFrozen)
		if avail > 0 {
			reclaimed = true
		}
	}
	if peakTotal := b.stats.TotalBytes + sumPeak; peakTotal > b.stats.PeakBytes {
		b.stats.PeakBytes = peakTotal
	}
	b.stats.TotalBytes += totalInUse
	b.stats.ReservedBytes += totalInUse
	b.stats.ExternalBytes += totalInUse
	b.stats.ExternalLeases += totalLeases
	if b.stats.TotalBytes > b.stats.PeakBytes {
		b.stats.PeakBytes = b.stats.TotalBytes
	}
	b.updateFastHeadroomLocked()
	return reclaimed
}

func (b *COWBudget) refundFrozenFastLeaseLocked(idx uint8, charge uint64) {
	b.stats.TotalBytes -= charge
	b.stats.ReservedBytes -= charge
	b.stats.ExternalBytes -= charge
	b.stats.ExternalLeases--
	if b.fastExt != nil {
		b.fastExt.shards[idx].orphans--
	}
	b.updateFastHeadroomLocked()
}

// promoteFastLeaseLocked transitions a fast-path lease into b.mu-guarded
// accounting so Resize/Shrink/Split/IdleScratch operations can safely mutate
// its charge or close state under b.mu. Returns false if the lease is already closed.
func (b *COWBudget) promoteFastLeaseLocked(l *COWExternalLease) bool {
	if l.fastSlot == 0 {
		return !l.closed
	}
	for {
		st := atomic.LoadUint32(&l.state)
		if st == cowLeaseStateClosed {
			return false
		}
		if st == cowLeaseStateLocked {
			return !l.closed
		}
		if atomic.CompareAndSwapUint32(&l.state, cowLeaseStateOpen, cowLeaseStateLocked) {
			idx := l.fastSlot - 1
			s := &b.fastExt.shards[idx]
			if s.carved == 0 {
				// Shard was already frozen and folded into b.stats; consume one orphan slot.
				s.orphans--
				return true
			}
			// Shard is active and we hold b.mu (so it cannot be frozen concurrently).
			// Decrement active lease count without returning l.charge to avail, and
			// transfer l.charge directly from s.carved into b.stats.
			for {
				cur := s.state.Load()
				avail := cur & cowFastAvailMask
				leases := (cur >> cowFastLeasesShift) & cowFastLeasesMask
				next := ((leases - 1) << cowFastLeasesShift) | avail
				if s.state.CompareAndSwap(cur, next) {
					break
				}
			}
			s.carved -= l.charge
			b.fastExt.carved -= l.charge
			b.stats.TotalBytes += l.charge
			b.stats.ReservedBytes += l.charge
			b.stats.ExternalBytes += l.charge
			b.stats.ExternalLeases++
			if b.stats.TotalBytes > b.stats.PeakBytes {
				b.stats.PeakBytes = b.stats.TotalBytes
			}
			b.updateFastHeadroomLocked()
			return true
		}
	}
}

func (l *COWExternalLease) isClosedLocked() bool {
	if l.fastSlot != 0 {
		st := atomic.LoadUint32(&l.state)
		if st == cowLeaseStateClosed {
			return true
		}
		if st == cowLeaseStateOpen {
			return false
		}
	}
	return l.closed
}

func (b *COWBudget) Stats() COWStats {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.statsSnapshotLocked()
}
func (b *COWBudget) Limits() COWLimits { return b.limits }

// MaintenanceUsage samples usage and the maintenance child's refund sequence.
// The sequence is a wake witness and is separate from current accounting.
func (b *COWBudget) MaintenanceUsage() (totalBytes, refunds uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.statsSnapshotLocked().TotalBytes, b.maintenanceRefunds
}

// Close refuses new retention-increasing admissions. Existing view/source
// leases remain valid; the budget wrapper is released after their last owner.
func (b *COWBudget) Close() {
	b.mu.Lock()
	b.closed = true
	b.drainFastShardsLocked()
	for b.reclaimReadScratchLocked() {
	}
	for b.reclaimIdleBatchLocked() {
	}
	maintenance := b.maintenance
	b.releaseControlLocked()
	b.updateFastHeadroomLocked()
	b.mu.Unlock()
	if maintenance != nil {
		maintenance.Close()
	}
	b.releaseMaintenanceReservation()
}
func (b *COWBudget) releaseControlLocked() {
	if b.closed && b.stats.Generations == 0 && b.stats.Views == 0 && b.stats.DeferredBytes == 0 && b.stats.ExternalLeases == 0 && !b.hasIdleReadScratchLocked() && !b.hasIdleBatchScratchLocked() {
		b.stats.TotalBytes -= b.stats.ControlBytes
		b.stats.ControlBytes = 0
	}
}

// ReserveMaintenance precharges one fixed physical-publication tranche. The
// existing budget machinery bounds its child utilization; ordinary producers
// retain only the parent and cannot consume this lane. No recursive partition
// or second resource registry is permitted.
func (b *COWBudget) ReserveMaintenance(bytes uint64) (*COWBudget, error) {
	b.mu.Lock()
	unavailable := b.closed || b.maintenance != nil || b.reservation != nil
	b.mu.Unlock()
	if unavailable || bytes == 0 {
		return nil, ErrCOWCapacity
	}
	lease, err := b.AcquireExternal(bytes)
	if err != nil {
		return nil, err
	}
	limits := b.limits
	limits.MaxTotalBytes, limits.MaxInFlightBytes, limits.MaxRetiredBytes = bytes, bytes, bytes
	limits.MaxGenerationBytes = min(limits.MaxGenerationBytes, bytes)
	child, err := newCOWBudget(limits, false)
	if err != nil {
		lease.Close()
		return nil, err
	}
	child.reservation = lease
	child.maintenanceChild = true
	b.mu.Lock()
	if b.closed || b.maintenance != nil {
		b.mu.Unlock()
		child.Close()
		return nil, ErrCOWClosed
	}
	b.maintenance = child
	b.mu.Unlock()
	return child, nil
}

func (b *COWBudget) releaseMaintenanceReservation() {
	if !b.maintenanceChild {
		return
	}
	b.mu.Lock()
	var lease *COWExternalLease
	if b.closed && b.stats.ControlBytes == 0 {
		lease, b.reservation = b.reservation, nil
	}
	b.mu.Unlock()
	lease.Close()
}

// COWAllocationCharge lets C2 charge concrete wrapper/backing capacities using
// the same conservative Go allocator rounding as the source reservation.
// Apply it once to each raw size/capacity, then sum the returned charges.
func COWAllocationCharge(n uint64) uint64 { return cowAllocation(n) }

// COWExternalLease admits caller-owned storage before that storage is allocated.
// Its entire lifetime counts as in-flight, including persistent cut wrappers.
// It owns no callback or physical resource; Close follows the caller's cleanup.
// Keep the returned pointer; do not copy the lease struct after acquisition.
type COWExternalLease struct {
	budget   *COWBudget
	charge   uint64
	state    uint32 // atomic when fastSlot != 0: cowLeaseStateOpen/Closed/Locked
	fastSlot uint8  // 0 = b.mu-guarded; 1..cowFastExtShards = fast shard index + 1
	closed   bool   // guarded by budget.mu (for fastSlot == 0 or promoted Locked leases)
	embedded bool   // true when stored inside an already-charged caller wrapper
}

func (b *COWBudget) AcquireExternal(bytes uint64) (*COWExternalLease, error) {
	return b.acquireExternal(bytes, false)
}

// AcquireExternalValue admits caller-owned bytes BEFORE allocation and returns
// an embedded lease by value, avoiding a separate heap allocation when stored
// directly inside an already-charged caller struct (e.g. cowReadCut). The caller
// must move the returned value to its single final address before any Close or
// concurrent access and must never copy it afterward. Embedded leases cannot be
// resized, split, shrunk, or transferred into idle read scratch.
func (b *COWBudget) AcquireExternalValue(bytes uint64) (COWExternalLease, error) {
	var idx uint8
	fastEligible := !b.maintenanceChild && b.fastExt != nil && bytes <= cowFastExtMaxLease
	if fastEligible {
		idx = cowFastShardIndex()
		if b.tryFastAcquire(idx, bytes) {
			return COWExternalLease{budget: b, charge: bytes, fastSlot: idx + 1, embedded: true}, nil
		}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return COWExternalLease{}, ErrCOWClosed
	}
	if fastEligible {
		if b.tryCarveFastShardLocked(idx, bytes) {
			return COWExternalLease{budget: b, charge: bytes, fastSlot: idx + 1, embedded: true}, nil
		}
	}
	if b.stats.ExternalLeases == int(^uint(0)>>1) || !b.inFlightFitsLocked(bytes) ||
		!b.retirementFitsLocked(bytes) || !b.addLocked(bytes) {
		return COWExternalLease{}, ErrCOWCapacity
	}
	b.stats.ReservedBytes += bytes
	b.stats.ExternalBytes += bytes
	b.stats.ExternalLeases++
	b.updateFastHeadroomLocked()
	return COWExternalLease{budget: b, charge: bytes, embedded: true}, nil
}

// ExternalAllocationFitsWith reports whether a new lease can coexist with the
// distinct required leases after every other allocation is refunded. Leases
// charged to another budget do not consume this budget's capacity.
func (b *COWBudget) ExternalAllocationFitsWith(bytes uint64, required ...*COWExternalLease) bool {
	charge, ok := cowAdd(bytes, cowAllocation(uint64(unsafe.Sizeof(COWExternalLease{}))))
	if !ok {
		return false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, lease := range required {
		if lease == nil || lease.budget != b || lease.isClosedLocked() {
			continue
		}
		charge, ok = cowAdd(charge, lease.charge)
		if !ok {
			return false
		}
	}
	return !b.closed && cowFits(b.limits.MaxTotalBytes, b.stats.ControlBytes, charge) &&
		charge <= b.limits.MaxInFlightBytes && charge <= b.limits.MaxRetiredBytes
}

// nativeSource is used only by the original prewrite native generation cell.
// Slot and metadata admission are one original budget operation; the cell,
// rather than the external allocation receipt, releases the slot at last edge.
func (b *COWBudget) acquireExternal(bytes uint64, nativeSource bool) (*COWExternalLease, error) {
	charge, ok := cowAdd(bytes, cowAllocation(uint64(unsafe.Sizeof(COWExternalLease{}))))
	if !ok {
		return nil, ErrCOWCapacity
	}
	var idx uint8
	fastEligible := !nativeSource && !b.maintenanceChild && b.fastExt != nil && charge <= cowFastExtMaxLease
	if fastEligible {
		idx = cowFastShardIndex()
		if b.tryFastAcquire(idx, charge) {
			return &COWExternalLease{budget: b, charge: charge, fastSlot: idx + 1}, nil
		}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil, ErrCOWClosed
	}
	if fastEligible {
		if b.tryCarveFastShardLocked(idx, charge) {
			return &COWExternalLease{budget: b, charge: charge, fastSlot: idx + 1}, nil
		}
	}
	if (nativeSource && b.stats.Sources >= b.limits.MaxSources) || b.stats.ExternalLeases == int(^uint(0)>>1) || !b.inFlightFitsLocked(charge) ||
		!b.retirementFitsLocked(charge) || !b.addLocked(charge) {
		return nil, ErrCOWCapacity
	}
	b.stats.ReservedBytes += charge
	b.stats.ExternalBytes += charge
	b.stats.ExternalLeases++
	if nativeSource {
		b.stats.Sources++
	}
	b.updateFastHeadroomLocked()
	return &COWExternalLease{budget: b, charge: charge}, nil
}

// AcquireRetention lets the existing storage owner share one governing lease
// across basis/dictionary captures from this exact budget.
func (b *COWBudget) AcquireRetention(bytes uint64) (retainedalloc.Lease, error) {
	return b.AcquireExternal(bytes)
}

// Resize admits producer growth before allocation. Shrink is always permitted,
// including after budget Close, and follows actual storage cleanup.
func (l *COWExternalLease) Resize(bytes uint64) error {
	if l == nil || l.budget == nil {
		return ErrCOWClosed
	}
	if l.embedded {
		return ErrCOWCapacity
	}
	target, ok := cowAdd(bytes, cowAllocation(uint64(unsafe.Sizeof(COWExternalLease{}))))
	if !ok {
		return ErrCOWCapacity
	}
	b := l.budget
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.promoteFastLeaseLocked(l) {
		return ErrCOWClosed
	}
	if target > l.charge {
		delta := target - l.charge
		if b.closed {
			return ErrCOWClosed
		}
		if !b.inFlightFitsLocked(delta) ||
			!b.retirementFitsLocked(delta) || !b.addLocked(delta) {
			return ErrCOWCapacity
		}
		b.stats.ReservedBytes += delta
		b.stats.ExternalBytes += delta
	} else {
		delta := l.charge - target
		b.stats.TotalBytes -= delta
		b.stats.ReservedBytes -= delta
		b.stats.ExternalBytes -= delta
		if delta != 0 && b.maintenanceChild {
			b.maintenanceRefunds++
		}
	}
	l.charge = target
	b.updateFastHeadroomLocked()
	return nil
}

// Close is idempotent and may race another Close. The owning caller releases
// all charged buffers/wrappers/resources before closing this allocation lease.
func (l *COWExternalLease) Close() {
	if l == nil || l.budget == nil {
		return
	}
	b := l.budget
	if slot := l.fastSlot; slot != 0 {
		if atomic.CompareAndSwapUint32(&l.state, cowLeaseStateOpen, cowLeaseStateClosed) {
			if b.tryFastRelease(slot-1, l.charge) {
				return
			}
			b.mu.Lock()
			b.refundFrozenFastLeaseLocked(slot-1, l.charge)
			b.releaseControlLocked()
			b.mu.Unlock()
			b.releaseMaintenanceReservation()
			return
		}
		if atomic.LoadUint32(&l.state) == cowLeaseStateClosed {
			return
		}
	}
	b.mu.Lock()
	l.closeLocked()
	b.releaseControlLocked()
	b.mu.Unlock()
	b.releaseMaintenanceReservation()
}

func cowFits(limit, used, n uint64) bool { return used <= limit && n <= limit-used }

func (b *COWBudget) retirementFitsLocked(n uint64) bool {
	for {
		used, ok := cowAdd(b.stats.HistoryBytes, b.stats.ReservedBytes)
		if ok {
			used, ok = cowAdd(used, b.stats.DeferredBytes)
		}
		if ok {
			used, ok = cowAdd(used, b.fastCarvedLocked())
		}
		if ok && cowFits(b.limits.MaxRetiredBytes, used, n) {
			return true
		}
		if b.drainFastShardsLocked() {
			continue
		}
		if !b.reclaimIdleScratchLocked() {
			return false
		}
	}
}

func (b *COWBudget) totalFitsLocked(n uint64) bool {
	for {
		used, ok := cowAdd(b.stats.TotalBytes, b.fastCarvedLocked())
		if ok && cowFits(b.limits.MaxTotalBytes, used, n) {
			return true
		}
		if !b.drainFastShardsLocked() {
			return false
		}
	}
}

func cowAdd(a, c uint64) (uint64, bool) {
	if c > math.MaxUint64-a {
		return 0, false
	}
	return a + c, true
}

// Allocation charge bounds the Go allocator's rounding, including slice backing
// capacity. Include conservative space for pointer-bearing small-object GC
// headers before rounding; callers apply this once to raw allocation capacities.
// This deliberately also charges the allowance for pointer-free payload bytes.
func cowAllocation(n uint64) uint64 { return retainedalloc.AllocationCharge(n) }

func (b *COWBudget) addLocked(n uint64) bool {
	for {
		used, ok := cowAdd(b.stats.TotalBytes, b.fastCarvedLocked())
		if ok {
			if total, ok2 := cowAdd(used, n); ok2 && total <= b.limits.MaxTotalBytes {
				b.stats.TotalBytes += n
				combined := b.stats.TotalBytes
				if b.fastExt != nil && b.fastExt.carved != 0 {
					inUse, _, _ := b.fastUsageLocked()
					combined += inUse
				}
				if combined > b.stats.PeakBytes {
					b.stats.PeakBytes = combined
				}
				b.updateFastHeadroomLocked()
				return true
			}
		}
		if b.drainFastShardsLocked() {
			continue
		}
		if !b.reclaimIdleScratchLocked() {
			return false
		}
	}
}

// COWResourceID identifies an existing file, dictionary or template authority.
// Kind separates the caller's concrete namespaces; C1 performs no physical GC.
type COWResourceID struct {
	Kind uint8
	ID   uint64
}

type cowResourceOwner struct{ release func() }

type cowGeneration struct {
	budget           *COWBudget
	refs             int
	activeWriters    int
	history, pending uint64
	// Fixed empty-source construction can use the one reserved tranche. All
	// later mutation history remains charged to budget, never this lease.
	reservedCharge    uint64
	constructionLease *COWExternalLease
	nativeSource      *COWNativeSourceReservation // opt-in original native cohort
	frozen, retired   bool
	rawSourceReserved bool // cache first-dirty admission; independent of native source cells
	drainClaimed      bool
	ids               []COWResourceID
	owners            []cowResourceOwner
}

// All generation fields are guarded by budget.mu. Fixed-capacity identity and
// callback arrays avoid a per-record historical ledger and commit-time growth.
func newCOWGenerationWithConstruction(b *COWBudget, base uint64, maintenance *COWBudget) (*cowGeneration, error) {
	var lease *COWExternalLease
	if maintenance != nil {
		b.mu.Lock()
		valid := b.maintenance == maintenance && !b.closed
		b.mu.Unlock()
		if !valid {
			return nil, ErrCOWCapacity
		}
		var err error
		lease, err = maintenance.AcquireExternal(base)
		if err != nil {
			return nil, err
		}
	}
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		lease.Close()
		return nil, ErrCOWClosed
	}
	if b.stats.Generations >= b.limits.MaxGenerations || base > b.limits.MaxGenerationBytes ||
		(lease == nil && (!b.retirementFitsLocked(base) || !b.addLocked(base))) {
		b.mu.Unlock()
		lease.Close()
		return nil, ErrCOWCapacity
	}
	b.stats.Generations++
	reserved := uint64(0)
	if lease != nil {
		reserved = base
	} else {
		b.stats.HistoryBytes += base
	}
	b.updateFastHeadroomLocked()
	b.mu.Unlock()
	return &cowGeneration{budget: b, refs: 1, activeWriters: 1, history: base, reservedCharge: reserved, constructionLease: lease,
		ids: make([]COWResourceID, 0, b.limits.MaxResources), owners: make([]cowResourceOwner, 0, b.limits.MaxResources)}, nil
}

func (g *cowGeneration) retain() { g.budget.mu.Lock(); g.refs++; g.budget.mu.Unlock() }

// Returns callbacks to the releasing owner. It must call them outside its
// publication latch and writer admission locks. No IO runs under budget.mu.
func (g *cowGeneration) release() COWRetirement {
	b := g.budget
	b.mu.Lock()
	defer b.mu.Unlock()
	g.refs--
	if g.refs != 0 {
		return COWRetirement{}
	}
	if g.pending != 0 {
		panic("COW generation released with pending reservation")
	}
	return COWRetirement{generation: g}
}

// Claim under the budget lock, run callbacks outside it, then refund storage.
// A copied retirement descriptor shares this claim and cannot double-drain.
func (g *cowGeneration) drain() {
	b := g.budget
	b.mu.Lock()
	if g.drainClaimed {
		b.mu.Unlock()
		return
	}
	g.drainClaimed = true
	b.mu.Unlock()
	cowReleaseOwners(g.owners)
	b.mu.Lock()
	history, frozen, retired := g.history-g.reservedCharge, g.frozen || g.rawSourceReserved, g.retired
	constructionLease := g.constructionLease
	g.constructionLease = nil
	nativeSource := g.nativeSource
	g.nativeSource = nil
	// All original callback and array aliases end before their containing
	// generation charge. The original budget serializes the terminal claim.
	g.owners, g.ids, g.history = nil, nil, 0
	g = nil
	b.stats.TotalBytes -= history
	b.stats.HistoryBytes -= history
	b.stats.Generations--
	if frozen {
		b.stats.Sources--
	}
	if retired {
		b.stats.RetiredBytes -= history
	}
	b.releaseControlLocked()
	b.updateFastHeadroomLocked()
	b.mu.Unlock()
	if nativeSource != nil {
		lease := nativeSource.detachGeneration()
		nativeSource = nil
		lease.Close()
	}
	constructionLease.Close()
	b.releaseMaintenanceReservation()
}

func cowReleaseOwners(owners []cowResourceOwner) {
	for i := range owners {
		callback := owners[i].release
		if callback != nil {
			callback()
		}
		callback = nil
		owners[i] = cowResourceOwner{}
	}
}

// AdmitNativeBytes shares original admission and Close behavior with native
// immutable state. bytes describes one original containing allocation/cohort;
// independent returned lease outlives all of that owner's aliases.
func (b *COWBudget) AdmitNativeBytes(bytes uint64) (*COWExternalLease, error) {
	return b.AcquireExternal(COWAllocationCharge(bytes))
}
