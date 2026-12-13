package commitlog

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	"github.com/snissn/gomap/TreeDB/internal/durabilitycut"
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
)

const (
	fixedWALAheadPrefix      = ".wal-ahead-"
	fixedWALAheadWaitTimeout = 3 * time.Second
)

// One slot is owned by one journal, never by a Writer or resource token. All
// mutable fields below are protected by that journal's mu. Until initDone is
// closed, only the worker touches reserve and initErr. After claimed, only the
// append owner touches reserve. Unclaimed slots remain occupied until the
// worker has joined.
type fixedWALAheadSlot struct {
	generation, sequence, namespace, parentGeneration uint64
	reason                                            fixedWALRotationReason
	currentInfo                                       os.FileInfo
	identity                                          [16]byte
	capacity, plannedCapacity, budget, target         int64
	reserve                                           *fixedWALAheadReserve
	signal                                            chan struct{}
	initDone                                          chan struct{}
	initErr                                           error
	cancelledAtomic                                   atomic.Bool
	ready, cancelled, claimed, done                   bool
}

type fixedWALAheadReserve struct {
	parent, file *os.File
	name         string
	state        *fixedWAL
}

// dispose never reopens the file by its diagnostic path. Missing private name
// after adoption is expected; a substituted link must not be unlinked.
func (r *fixedWALAheadReserve) dispose() error {
	if r == nil {
		return nil
	}
	var errs []error
	if r.file != nil {
		err := removeExactFixedWALAhead(r.parent, r.file, r.name)
		errs = append(errs, err)
		errs = append(errs, r.file.Close())
		r.file = nil
	}
	if r.parent != nil {
		errs = append(errs, r.parent.Close())
		r.parent = nil
	}
	return errors.Join(errs...)
}

// Open directly here because ValidateStableChildLink intentionally translates
// ENOENT into a conflict. Rename success legitimately removes this private link.
func removeExactFixedWALAhead(parent, file *os.File, name string) error {
	linked, err := rootpublication.OpenStableChildFile(parent, name, os.O_RDONLY, 0)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	info, err := file.Stat()
	linkedInfo, linkedErr := linked.Stat()
	closeErr := linked.Close()
	if err != nil || linkedErr != nil || closeErr != nil {
		return errors.Join(err, linkedErr, closeErr)
	}
	if !os.SameFile(info, linkedInfo) {
		return rootpublication.ErrResourceConflict
	}
	if err = rootpublication.RemoveStableChildFile(parent, name); err != nil {
		return err
	}
	return rootpublication.SyncStableNamespace(parent)
}

func isFixedWALAheadName(name string) bool {
	if !strings.HasPrefix(name, fixedWALAheadPrefix) || len(name) != len(fixedWALAheadPrefix)+32 {
		return false
	}
	_, err := hex.DecodeString(name[len(fixedWALAheadPrefix):])
	return err == nil && strings.ToLower(name) == name
}

// Called only under the exclusive directory JournalOwner, before a new slot
// can be created. Exact grammar excludes both canonical and low-level Writer
// private files. Refuse multiplicity rather than grow/sweep an orphan backlog.
func cleanupFixedWALAheadOrphan(walDir string) error {
	return cleanupFixedWALAheadOrphans(walDir, 1)
}

func cleanupFixedWALAheadOrphans(walDir string, maxReserves int) error {
	if !FixedWALCreationSupported() {
		return nil
	}
	if maxReserves < 1 {
		maxReserves = 1
	}
	parent, err := rootpublication.OpenStableParent(walDir)
	if err != nil {
		return err
	}
	defer parent.Close()
	entries, err := parent.ReadDir(-1)
	if err != nil {
		return err
	}
	var names []string
	for _, entry := range entries {
		if !isFixedWALAheadName(entry.Name()) {
			continue
		}
		if len(names) >= maxReserves {
			return fmt.Errorf("%w: multiple private WAL ahead reserves", rootpublication.ErrResourceOwnership)
		}
		names = append(names, entry.Name())
	}
	if len(names) == 0 {
		return nil
	}
	for _, name := range names {
		file, err := rootpublication.OpenStableChildFile(parent, name, os.O_RDWR, 0)
		if err != nil {
			return err
		}
		info, statErr := file.Stat()
		if statErr != nil {
			_ = file.Close()
			return statErr
		}
		if !info.Mode().IsRegular() || info.Size() > fixedWALDefaultPhysicalBudget {
			_ = file.Close()
			return fmt.Errorf("%w: invalid private WAL ahead reserve", rootpublication.ErrResourceConflict)
		}
		if err := rootpublication.ValidateStableChildLink(parent, file, name); err != nil {
			_ = file.Close()
			return err
		}
		if err := file.Close(); err != nil {
			return err
		}
		if err := rootpublication.RemoveStableChildFile(parent, name); err != nil {
			return err
		}
	}
	return rootpublication.SyncStableNamespace(parent)
}

func (j *CommandJournal) cancelFixedWALAheadLocked() {
	if slot := j.fixedAhead; slot != nil && !slot.claimed && !slot.cancelled {
		slot.cancelledAtomic.Store(true)
		slot.cancelled = true
		close(slot.signal)
	}
}

func (j *CommandJournal) fixedWALAheadErrorLocked() error {
	if j.fixedAhead != nil && j.fixedAhead.done {
		j.fixedAhead = nil
	}
	if j.fixedAheadErr != nil && j.writer != nil {
		return j.writer.poisonCommandBuffer(j.fixedAheadErr)
	}
	return j.fixedAheadErr
}

func waitFixedWALAheadInit(done <-chan struct{}, timeout time.Duration) bool {
	if done == nil {
		return false
	}
	select {
	case <-done:
		return true
	default:
	}
	if timeout <= 0 {
		return false
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-done:
		return true
	case <-timer.C:
		return false
	}
}

func fixedWALAheadOccupancyThreshold(capacity int64) int64 {
	usable := capacity - fixedWALHeaderSize
	if usable <= 0 {
		return 0
	}
	if capacity >= 8<<20 {
		return (usable * 3) / 4
	}
	return (usable + 1) / 2
}

// fixedWALAheadRelaxedOccupancyThreshold returns an earlier occupancy trigger
// for relaxed-durability streams, which have no foreground fsync convoys to
// contend with and fill segments much faster than durable streams: 25% on the
// initial 4 MiB container and 12.5% on pressure-grown >=8 MiB containers.
func fixedWALAheadRelaxedOccupancyThreshold(capacity int64) int64 {
	usable := capacity - fixedWALHeaderSize
	if usable <= 0 {
		return 0
	}
	if capacity >= 8<<20 {
		return (usable + 7) / 8
	}
	return (usable + 3) / 4
}

// This is reached before an append that still fits, after a rotation's first
// append drains pending stable rotations, or after a capture flush. Start
// preparing the successor once occupancy (flushed physical bytes plus any
// buffered unflushed group-commit bytes) reaches the occupancy threshold (50%
// on <8 MiB containers and 75% on >=8 MiB containers for durable streams; 25%
// on <8 MiB and 12.5% on >=8 MiB for relaxed streams), or when fewer than 3
// additional frames of the incoming size will fit after this append.
// The worker sees only immutable scalars and a duplicated retained parent.
func (j *CommandJournal) maybeStartFixedWALAheadLocked(incoming int64, relaxed bool) error {
	if j.fixedAhead != nil && j.fixedAhead.done {
		if err := j.fixedWALAheadErrorLocked(); err != nil {
			return err
		}
	}
	w := j.writer
	if j.fixedAhead != nil || j.closing || w == nil || w.fixed == nil || w.containerSelection.ext4Stream || w.containerSelection.apfsStream || j.stableParent == nil || !FixedWALCreationSupported() ||
		j.pendingStableSuccessor != nil || len(j.pendingStableRotations) != 0 || j.segmentSeq == ^uint64(0) || j.fixedAheadGeneration == ^uint64(0) {
		return nil
	}
	current := w.fixed
	if w.productionMediumPolicy && !w.preferExt4Stream && fixedWALBulkStreamSuccessor(current, fixedWALPressureRotation, incoming, relaxed) {
		return nil
	}
	occupiedPhysical := current.physical
	if buffered := w.ActiveBytes() - current.logical; buffered > 0 {
		delta := buffered
		if current.pendingLogical == int64(len(current.pending)) && current.pendingPhysical > delta {
			delta = current.pendingPhysical
		}
		if occupiedPhysical <= current.capacity-delta {
			occupiedPhysical += delta
		} else {
			occupiedPhysical = current.capacity
		}
	}
	durableBulk := !relaxed && w.productionMediumPolicy && (incoming >= fixedWALBulkStreamMinIncoming || current.maxIncoming >= fixedWALBulkStreamMinIncoming)
	threshold := fixedWALAheadOccupancyThreshold(current.capacity)
	if relaxed {
		threshold = fixedWALAheadRelaxedOccupancyThreshold(current.capacity)
	} else if durableBulk {
		if current.capacity <= fixedWALDefaultCapacity {
			// On the initial 4 MiB fixed container, a single durable bulk
			// group-commit wave can consume >50% of capacity; start the async
			// successor immediately so it finishes off-hot-path before rotation.
			threshold = 0
		} else if current.capacity < 32<<20 {
			threshold = fixedWALAheadRelaxedOccupancyThreshold(current.capacity)
		}
		// For >=32 MiB durable bulk containers, retain the default 75%
		// occupancy threshold (fixedWALAheadOccupancyThreshold): 25% remaining
		// (>=8-16 MiB) leaves ample runway for background successor
		// initialization without wasting a 64 MiB pre-fill at 12.5% occupancy.
	}
	halfReached := occupiedPhysical-fixedWALHeaderSize >= threshold
	nextFrameOverflows := false
	if !halfReached && incoming > 0 {
		if projected, err := fixedWALExtentEnd(occupiedPhysical, incoming); err == nil {
			extent := projected - occupiedPhysical
			// Start ahead-reserve when fewer than 3 additional frames of the
			// same size will fit after this append (4 frames for 16 MiB
			// containers preparing 32 MiB reserves).
			lookahead := int64(3)
			if current.capacity >= 16<<20 {
				lookahead = 4
			}
			remaining := current.capacity - projected
			if remaining < 0 {
				remaining = 0
			}
			if extent > 0 && remaining/extent < lookahead {
				nextFrameOverflows = true
			}
		}
	}
	if !halfReached && !nextFrameOverflows {
		return nil
	}
	plan, err := fixedSuccessorSizePlan(current, w.fixedBudget, fixedWALPressureRotation, incoming)
	if err != nil {
		return err
	}
	if plan.capacity <= 0 || plan.capacity > fixedWALDefaultPhysicalBudget {
		return nil
	}
	return j.startFixedWALAheadSlotLocked(fixedWALPressureRotation, plan.capacity)
}

func (j *CommandJournal) startFixedWALAheadSlotLocked(reason fixedWALRotationReason, plannedCapacity int64) error {
	w := j.writer
	current := w.fixed
	info, err := w.f.Stat()
	if err != nil {
		return err
	}
	parentGeneration, err := rootpublication.StableNamespaceParentGeneration(j.stableParent)
	if err != nil {
		return err
	}
	parent, err := rootpublication.DuplicateStableFile(j.stableParent)
	if err != nil {
		return err
	}
	j.fixedAheadGeneration++
	slot := &fixedWALAheadSlot{
		generation: j.fixedAheadGeneration, sequence: j.segmentSeq, namespace: j.namespaceGeneration, parentGeneration: parentGeneration,
		reason:      reason,
		currentInfo: info, identity: current.identity, capacity: current.capacity, plannedCapacity: plannedCapacity, budget: w.fixedBudget, target: j.segmentTargetBytes,
		reserve: &fixedWALAheadReserve{parent: parent, state: &fixedWAL{capacity: plannedCapacity}},
		signal:  make(chan struct{}), initDone: make(chan struct{}),
	}
	j.fixedAhead = slot
	j.fixedAheadWorkers++
	w.fixedRotation.observeAheadStart(plannedCapacity)
	go j.runFixedWALAhead(slot)
	return nil
}

// PrepareFixedWALCheckpointReserve asynchronously pre-initializes the default
// forced-rotation fixed WAL successor so an explicit checkpoint can overlap the
// 4 MiB reserve zero-fill + fsync with B-tree flush and root publication I/O.
func (j *CommandJournal) PrepareFixedWALCheckpointReserve() error {
	if j == nil {
		return nil
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.fixedAhead != nil && j.fixedAhead.done {
		if err := j.fixedWALAheadErrorLocked(); err != nil {
			return err
		}
	}
	w := j.writer
	if j.closing || w == nil || w.fixed == nil || w.containerSelection.ext4Stream || w.containerSelection.apfsStream || j.stableParent == nil || !FixedWALCreationSupported() ||
		j.pendingStableSuccessor != nil || len(j.pendingStableRotations) != 0 || j.segmentSeq == ^uint64(0) || j.fixedAheadGeneration == ^uint64(0) ||
		w.ActiveBytes() == 0 {
		return nil
	}
	plan, err := fixedSuccessorSizePlan(w.fixed, w.fixedBudget, fixedWALForcedRotation, 0)
	if err != nil || plan.capacity <= 0 || plan.capacity > fixedWALDefaultPhysicalBudget {
		return err
	}
	if slot := j.fixedAhead; slot != nil {
		if !slot.cancelled && !slot.claimed && !slot.done && slot.reason == fixedWALForcedRotation &&
			slot.sequence == j.segmentSeq && slot.namespace == j.namespaceGeneration &&
			slot.identity == w.fixed.identity && slot.plannedCapacity == plan.capacity {
			return nil
		}
		j.cancelFixedWALAheadLocked()
		j.pendingCheckpointReserveSeq = j.segmentSeq
		return nil
	}
	if j.fixedAheadWorkers > 0 {
		j.pendingCheckpointReserveSeq = j.segmentSeq
		return nil
	}
	return j.startFixedWALAheadSlotLocked(fixedWALForcedRotation, plan.capacity)
}

func (j *CommandJournal) runFixedWALAhead(slot *fixedWALAheadSlot) {
	r := slot.reserve
	var nonce [16]byte
	_, err := rand.Read(nonce[:])
	if err == nil {
		r.name = fmt.Sprintf("%s%x", fixedWALAheadPrefix, nonce)
		r.file, err = rootpublication.OpenStableChildFile(r.parent, r.name, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	}
	if err == nil {
		err = durabilitycut.EmitStableNamespace(durabilitycut.NamespaceCreate, durabilitycut.ResourceCommandWAL, r.parent.Name(), "", r.file.Name(), r.parent, r.file, "", r.name)
	}
	if err == nil {
		r.state, err = writeInitializedFixedWALCancelable(r.file, r.state.capacity, slot.cancelledAtomic.Load)
	}
	if errors.Is(err, errFixedWALAheadCancelled) {
		err = nil
	}
	slot.initErr = err
	close(slot.initDone)

	j.mu.Lock()
	if err == nil && !slot.cancelled && !slot.claimed && !j.closing {
		slot.ready = true
		j.mu.Unlock()
		<-slot.signal
		j.mu.Lock()
	}
	claimed := slot.claimed
	if !claimed {
		j.mu.Unlock()
		err = errors.Join(err, r.dispose())
		j.mu.Lock()
	}
	if err != nil {
		j.fixedAheadErr = errors.Join(j.fixedAheadErr, err)
	}
	slot.done = true
	j.fixedAheadWorkers--
	if j.fixedAheadWorkers == 0 && !j.closing && j.fixedAheadErr == nil &&
		(j.fixedAhead == nil || j.fixedAhead == slot) &&
		j.pendingCheckpointReserveSeq != 0 && j.pendingCheckpointReserveSeq == j.segmentSeq {
		j.fixedAhead = nil
		j.pendingCheckpointReserveSeq = 0
		if w := j.writer; w != nil && w.fixed != nil && !w.containerSelection.ext4Stream && !w.containerSelection.apfsStream && j.stableParent != nil &&
			j.pendingStableSuccessor == nil && len(j.pendingStableRotations) == 0 &&
			j.segmentSeq != ^uint64(0) && j.fixedAheadGeneration != ^uint64(0) && w.ActiveBytes() > 0 {
			if plan, planErr := fixedSuccessorSizePlan(w.fixed, w.fixedBudget, fixedWALForcedRotation, 0); planErr == nil && plan.capacity > 0 && plan.capacity <= fixedWALDefaultPhysicalBudget {
				if startErr := j.startFixedWALAheadSlotLocked(fixedWALForcedRotation, plan.capacity); startErr != nil {
					j.fixedAheadErr = errors.Join(j.fixedAheadErr, startErr)
				}
			}
		}
	}
	if j.syncCond != nil {
		j.syncCond.Broadcast()
	}
	j.mu.Unlock()
}

// Claim a matching exact plan, waiting briefly when an identical ahead reserve
// is already finishing initialization so rotation does not cancel it mid-flight
// and duplicate the full zero-fill + fsync synchronously.
// Non-matching rotations or a stalled private sync cancel and fall back
// synchronously without blocking indefinitely. Caller owns dispose after claim,
// even if canonical creation/publication fails.
func (j *CommandJournal) takeFixedWALAheadLocked(plan fixedWALSizePlan) (*fixedWALAheadReserve, error) {
	slot := j.fixedAhead
	if slot == nil {
		return nil, nil
	}
	if plan.bulkStream || plan.capacity <= 0 {
		j.cancelFixedWALAheadLocked()
		return nil, nil
	}
	if slot.cancelled || slot.claimed || slot.done || slot.reason != j.writer.fixedRotationReason ||
		slot.generation != j.fixedAheadGeneration || slot.sequence != j.segmentSeq || slot.namespace != j.namespaceGeneration ||
		slot.budget != j.writer.fixedBudget || slot.target != j.segmentTargetBytes || j.writer.fixed == nil ||
		slot.identity != j.writer.fixed.identity || slot.capacity != j.writer.fixed.capacity || slot.plannedCapacity != plan.capacity ||
		!fixedWALCapacityFitsEmptyFrame(slot.plannedCapacity, plan.incoming) {
		if j.writer != nil {
			j.writer.fixedRotation.aheadMismatches.Add(1)
		}
		j.cancelFixedWALAheadLocked()
		return nil, nil
	}
	if !slot.ready {
		waitStart := time.Now()
		initialized := waitFixedWALAheadInit(slot.initDone, fixedWALAheadWaitTimeout)
		j.writer.fixedRotation.observeAheadWait(time.Since(waitStart), !initialized)
		if !initialized {
			j.cancelFixedWALAheadLocked()
			return nil, nil
		}
		if slot.initErr != nil {
			j.cancelFixedWALAheadLocked()
			return nil, slot.initErr
		}
		if slot.reserve == nil || slot.reserve.state == nil || slot.reserve.state.capacity != plan.capacity || !slot.reserve.state.fitsEmptyFrame(plan.incoming) {
			j.cancelFixedWALAheadLocked()
			return nil, nil
		}
		slot.ready = true
	}
	info, err := j.writer.f.Stat()
	if err == nil && !os.SameFile(info, slot.currentInfo) {
		err = rootpublication.ErrResourceConflict
	}
	var generation uint64
	if err == nil {
		generation, err = rootpublication.StableNamespaceParentGeneration(j.stableParent)
	}
	if err == nil && generation != slot.parentGeneration {
		err = rootpublication.ErrResourceConflict
	}
	if err == nil {
		err = rootpublication.ValidateStableChildLink(slot.reserve.parent, j.writer.f, filepath.Base(j.path))
	}
	if err != nil {
		j.cancelFixedWALAheadLocked()
		return nil, err
	}
	slot.claimed = true
	j.fixedAhead = nil
	close(slot.signal)
	j.writer.fixedRotation.aheadClaims.Add(1)
	return slot.reserve, nil
}

// Called with j.mu held after a claim. Cleanup errors are not optional just
// because a synchronous operation or publication happened to succeed.
func (j *CommandJournal) disposeFixedWALAheadLocked(r *fixedWALAheadReserve) error {
	if r == nil {
		return nil
	}
	err := r.dispose()
	if err != nil {
		j.fixedAheadErr = errors.Join(j.fixedAheadErr, err)
		if j.writer != nil {
			return j.writer.poisonCommandBuffer(err)
		}
	}
	return err
}
