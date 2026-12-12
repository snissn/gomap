package caching

import (
	"errors"
	"fmt"
	"slices"
	"time"
	"unsafe"

	"github.com/snissn/gomap/TreeDB/batch"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/commitlog"
	"github.com/snissn/gomap/TreeDB/internal/durabilitycut"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
	"github.com/snissn/gomap/TreeDB/internal/transactionowner"
	"github.com/snissn/gomap/TreeDB/internal/valuelog"
	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/page"
)

const cowResourceValueLogFile = 1

type cowBatchPreparation struct {
	mutation     txnMutationOwner
	cut          *cowPreparedCut
	inlineCut    cowPreparedCut
	scratch      *memtable.COWExternalLease
	files        [][]uint32
	resources    []*cowLiveResource
	dictionaries [][]uint64
}

// cowPreparationScratchCharge is the concrete backing admitted by canonical preparation.
func cowPreparationScratchCharge(shards, n, pointerCount int, reusePrediction bool) uint64 {
	bytes := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(cowBatchPreparation{}))) +
		memtable.COWAllocationCharge(uint64(shards)*uint64(unsafe.Sizeof(memtable.COWPrepareOptions{})))
	if pointerCount != 0 {
		bytes += memtable.COWAllocationCharge(uint64(shards)*uint64(unsafe.Sizeof([]uint32{}))) +
			memtable.COWAllocationCharge(uint64(n)*4) +
			2*memtable.COWAllocationCharge(uint64(pointerCount)*uint64(unsafe.Sizeof((*cowLiveResource)(nil)))) +
			memtable.COWAllocationCharge(uint64(shards)*uint64(unsafe.Sizeof([]uint64{}))) +
			memtable.COWAllocationCharge(uint64(n)*8)
	}
	if !reusePrediction {
		bytes += memtable.COWAllocationCharge(uint64(shards)*uint64(unsafe.Sizeof(int(0)))) +
			memtable.COWAllocationCharge(uint64(shards)*uint64(unsafe.Sizeof([]memtable.COWMutation{}))) +
			memtable.COWAllocationCharge(uint64(n)*uint64(unsafe.Sizeof(memtable.COWMutation{})))
	}
	return bytes
}

// PrepareExternalCommandWALPublication is called under the command append
// sequencer, after its final point revisions have been assigned. Cached value
// placement has already finished. No command frame exists yet.
func (b *Batch) PrepareExternalCommandWALPublication() (err error) {
	if b.db.cow == nil {
		return nil
	}
	if b.cowState != nil {
		b.cowState.prepareAttempted = true
	}
	if b.db.cow.txnOwner != nil && !b.cowState.inPublication {
		return ErrCOWUnsupported
	}
	if b.cowState.prepared != nil {
		return fmt.Errorf("COW batch already prepared")
	}
	if b.cowState.producer != nil && b.cowState.producer.err != nil {
		return b.cowState.producer.err
	}
	if err := durabilitycut.EmitBasic(durabilitycut.BeforeCOWPreparation, durabilitycut.ResourceAuxiliary, b.db.dir); err != nil {
		return err
	}
	c := b.db.cow
	if c.cut.logicalSeq == ^uint64(0) {
		return memtable.ErrCOWCapacity
	}
	if c.prefix != nil && !b.cowState.accepted.Valid() {
		ticket, err := c.prefix.ReserveAccepted(false)
		if err != nil {
			return acceptedAdmissionError(err)
		}
		b.cowState.accepted = ticket
	}
	if err := c.ensureTxnJournal(); err != nil {
		return err
	}
	var mutation txnMutationOwner
	if c.journal != nil {
		defer func() {
			if err != nil {
				c.updateTxnStats()
			}
		}()
		// Validate the ORIGINAL opening R union W and floor before any latest-root
		// native construction. A physical basis change alone is not a conflict.
		if b.cowState.txn != nil {
			var started time.Time
			if valuelog.HotPathStatsCompiledIn {
				started = time.Now()
			}
			err = b.cowState.txn.validateCOWJournal()
			if valuelog.HotPathStatsCompiledIn {
				c.validationNs.Add(uint64(time.Since(started)))
			}
			if errors.Is(err, ErrTxnTooOld) {
				c.tooOld.Add(1)
			}
			if err != nil {
				return err
			}
		}
		if owner := b.cowState.native; owner != nil {
			plan := owner.plan
			// Journal install and cut publication share the append sequencer.
			// On equal sequences the journal has no newer effects to probe.
			currentSequence := plan.StartSequence == c.cut.logicalSeq
			checkConflict := func(changed bool, validateErr error) error {
				if validateErr != nil {
					return validateErr
				}
				if changed {
					if i := int(plan.ObservePointConflict) - 1; i >= 0 && i < len(plan.Dependencies) {
						b.cowState.receipt.OnlyPointConflict = c.journal.OnlyPointChanged(plan.StartSequence, plan.Dependencies[i], plan.Dependencies, plan.Effects)
					}
					return backenddb.ErrConcurrentModification
				}
				return nil
			}
			var changed bool
			var validateErr error
			if currentSequence {
				validateErr = c.journal.ValidateCurrentDependencies(plan.StartSequence, plan.Dependencies)
			} else {
				changed, validateErr = c.journal.DependenciesChanged(plan.StartSequence, plan.Dependencies)
			}
			if err := checkConflict(changed, validateErr); err != nil {
				return err
			}
			changed, validateErr = false, nil
			if currentSequence {
				validateErr = c.journal.ValidateCurrentDependencies(plan.StartSequence, plan.Effects)
			} else if plan.ValidateWriteEffects != nil {
				validateErr = c.journal.ValidateCurrentDependencies(plan.StartSequence, plan.Effects)
				if validateErr == nil {
					changed, validateErr = plan.ValidateWriteEffects(plan.StartSequence, c.journal)
				}
			} else {
				changed, validateErr = c.journal.DependenciesChanged(plan.StartSequence, plan.Effects)
			}
			if err := checkConflict(changed, validateErr); err != nil {
				return err
			}
			if plan.Reprepare != nil {
				prepared, prepareErr := plan.Reprepare.PrepareNativePublication(c.cut.semanticRootSet, c.cut.basis.snapshot)
				plan.State, plan.Projections = prepared.State, prepared.Projections
				if prepareErr != nil {
					return prepareErr
				}
				if plan.State == nil {
					return ErrCOWUnsupported
				}
				plan.Basis = c.cut.semanticRootSet
			}
			if plan.Basis != c.cut.semanticRootSet {
				return backenddb.ErrRootPublicationBasisMismatch
			}
			if plan.PrebuiltEffects != nil && len(b.entries) == 0 {
				mutation, err = c.journal.PreparePrebuiltEffects(plan.PrebuiltEffects)
			} else {
				mutation, err = c.journal.PrepareEffects(b.entries, nil, false, plan.Effects)
			}
		} else {
			mutation, err = c.journal.Prepare(b.entries, nil, false)
		}
		if err != nil {
			return err
		}
		defer func() {
			if mutation.Valid() {
				mutation.Cancel()
			}
		}()
	}
	n := len(b.entries)
	if n == 0 && b.cowState.native != nil {
		p := &b.cowState.inlinePrep
		*p = cowBatchPreparation{mutation: mutation}
		mutation = txnMutationOwner{}
		b.cowState.prepared = p // caller drains all cancellation, including partial stage
		p.cut, err = c.prepareNativeOnlyInto(b.cowState.native, &p.inlineCut)
		if err == nil {
			err = durabilitycut.EmitBasic(durabilitycut.AfterCOWPreparation, durabilitycut.ResourceAuxiliary, b.db.dir)
		}
		return err
	}
	shards := len(c.writers)
	pointerCount := 0
	for _, entry := range b.entries {
		if entry.IsPtr {
			pointerCount++
		}
	}
	reusePrediction := len(b.shardCnts) == shards && len(b.cowState.predictionGroups) == shards && len(b.cowState.predictionStorage) == n
	bytes := cowPreparationScratchCharge(shards, n, pointerCount, reusePrediction)
	lease, err := c.budget.AcquireExternal(bytes)
	if err != nil {
		return err
	}
	p := &cowBatchPreparation{scratch: lease}
	if pointerCount != 0 {
		p.files = make([][]uint32, shards)
		p.resources = make([]*cowLiveResource, 0, 2*pointerCount)
		p.dictionaries = make([][]uint64, shards)
	}
	p.mutation = mutation
	mutation = txnMutationOwner{}
	b.cowState.prepared = p // caller drains all cancellation, including partial stage
	// Prediction has finished. Reuse its admitted scalar/group/mutation backing,
	// replacing predicted pointers/revisions with the final canonical entries.
	counts, groups, mutations := b.shardCnts, b.cowState.predictionGroups, b.cowState.predictionStorage
	if !reusePrediction {
		counts = make([]int, shards)
		groups = make([][]memtable.COWMutation, shards)
		mutations = make([]memtable.COWMutation, n)
	}
	reuseAssignments := reusePrediction && b.cowState.shardAssignmentsReady && len(b.shardIdxs) == n
	if !reuseAssignments {
		clear(counts)
		for _, e := range b.entries {
			counts[b.db.shardIndex(e.Key)]++
		}
	}
	opts := make([]memtable.COWPrepareOptions, shards)
	var files []uint32
	var dictionaries []uint64
	if pointerCount != 0 {
		files = make([]uint32, n)
		dictionaries = make([]uint64, n)
	}
	start := 0
	for i, count := range counts {
		groups[i] = mutations[start : start : start+count]
		if pointerCount != 0 {
			p.files[i] = files[start : start : start+count]
			p.dictionaries[i] = dictionaries[start : start : start+count]
		}
		start += count
	}
	for index, e := range b.entries {
		var i int
		if reuseAssignments {
			i = b.shardIdxs[index]
		} else {
			i = b.db.shardIndex(e.Key)
		}
		m := memtable.COWMutation{Key: e.Key, Value: e.Value, Ptr: e.ValuePtr, Revision: e.Revision}
		switch e.Type {
		case batch.OpDelete:
			m.Flags = node.FlagTombstone
			m.Value = nil
		case batch.OpPut:
			m.Timestamp, m.MVCC = e.MVCCInput.LogicalTimestamp(e.Key)
			m.Flags = node.FlagInline
			if e.IsPtr {
				m.Flags = node.FlagPointer
				m.Value = nil
				if b.cowState.producer == nil {
					return ErrCOWUnsupported
				}
				header, ok := b.cowState.producer.frame(e.ValuePtr)
				if !ok {
					return ErrCOWUnsupported
				}
				if header.Flags&valuelog.FrameFlagCompressed != 0 && header.DictID != 0 {
					id := memtable.COWResourceID{Kind: cowResourceDictionary, ID: header.DictID}
					if !c.writers[i].HasResource(id) {
						p.dictionaries[i] = append(p.dictionaries[i], header.DictID)
					}
				}
				id := memtable.COWResourceID{Kind: cowResourceValueLogFile, ID: uint64(e.ValuePtr.FileID)}
				if !c.writers[i].HasResource(id) {
					p.files[i] = append(p.files[i], e.ValuePtr.FileID)
				}
			}
		default:
			return ErrCOWUnsupported
		}
		groups[i] = append(groups[i], m)
	}
	c.orderQualifiedMutationGroups(groups)
	for i := range opts {
		if pointerCount == 0 {
			break
		}
		slices.Sort(p.files[i])
		p.files[i] = slices.Compact(p.files[i])
		slices.Sort(p.dictionaries[i])
		p.dictionaries[i] = slices.Compact(p.dictionaries[i])
		opts[i].ResourceSlots = len(p.files[i])
		opts[i].ResourceSlots += len(p.dictionaries[i])
		if len(p.dictionaries[i]) > 0 {
			provider, ok := b.db.dictStore.(cowDictionaryReadProvider)
			if !ok {
				return ErrCOWUnsupported
			}
			for _, id := range p.dictionaries[i] {
				ownerBytes := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(cowLiveResource{}))) + memtable.COWAllocationCharge(2*uint64(unsafe.Sizeof(uintptr(0))))
				ownerLease, e := c.budget.AcquireExternal(ownerBytes)
				if e != nil {
					return e
				}
				resource := &cowLiveResource{id: memtable.COWResourceID{Kind: cowResourceDictionary, ID: id}, lease: ownerLease, shard: i}
				p.resources = append(p.resources, resource)
				resource.definition, e = provider.PrepareDictionaryReadDefinition(id, c.readLimits(), c.budget.Limits().MaxResources, c.admitDictionaryRead)
				if e != nil {
					return e
				}
			}
		}
		for _, fileID := range p.files[i] {
			shape, ok := b.db.valueLogReader.RegisteredFileRetentionSizes(fileID)
			if !ok {
				return rootpublication.ErrUnresolvedResource
			}
			opts[i].ResourceBytes += memtable.COWAllocationCharge(uint64(unsafe.Sizeof(cowLiveResource{}))) +
				memtable.COWAllocationCharge(shape.Wrapper) + memtable.COWAllocationCharge(shape.MapEnvelope) +
				memtable.COWAllocationCharge(shape.FileWrapper) + memtable.COWAllocationCharge(shape.PathEnvelope) +
				memtable.COWAllocationCharge(uint64(unsafe.Sizeof(rootpublication.IdentityPin{}))) +
				memtable.COWAllocationCharge(512) + // caller's one-entry identity map
				memtable.COWAllocationCharge(2*uint64(unsafe.Sizeof(uintptr(0))))
		}
	}
	p.cut, err = c.prepareNative(groups, opts, b.cowState.native)
	if err == nil {
		err = durabilitycut.EmitBasic(durabilitycut.AfterCOWPreparation, durabilitycut.ResourceAuxiliary, b.db.dir)
	}
	return err
}

// ExternalCommandWALFinalizer validates the canonical pointer/RID authority
// before attaching independent live leases. It retains no borrowed WAL metadata.
func (b *Batch) ExternalCommandWALFinalizer() backenddb.RawKVCommandWALFinalize {
	if b == nil || b.db == nil || b.db.cow == nil {
		return nil
	}
	return b.finalizeCOWPublication
}

func (b *Batch) finalizeCOWPublication(payload []byte, lookup func(page.ValuePtr) (uint64, bool)) error {
	if b.cowState.prepared == nil || b.cowState.prepared.cut == nil {
		return fmt.Errorf("COW publication was not prepared")
	}
	if err := validateCOWCanonicalEntries(payload, b.entries, lookup); err != nil {
		return err
	}
	return b.finishCOWCanonicalPreparation()
}

func (b *Batch) finalizeCOWPublicationDirect(scan func(func(commitlog.RawKVOperation) error) error, lookup func(page.ValuePtr) (uint64, bool)) error {
	if b.cowState.prepared == nil || b.cowState.prepared.cut == nil {
		return fmt.Errorf("COW publication was not prepared")
	}
	if err := validateCOWCanonicalOperationStream(scan, b.entries, lookup); err != nil {
		return err
	}
	return b.finishCOWCanonicalPreparation()
}

func (b *Batch) eligibleCOWInlinePoint(syncWrite bool) bool {
	state := b.cowState
	if !state.privatePoint || syncWrite || len(b.entries) != 1 || b.commandWALPreparedRevision ||
		state.native != nil || state.txn != nil || state.producer != nil {
		return false
	}
	e := &b.entries[0]
	return !e.IsPtr && e.ValuePtr == (page.ValuePtr{}) && !e.MVCCInput.Present() &&
		e.Revision != page.LegacyEntryRevision && (e.Type == batch.OpPut || (e.Type == batch.OpDelete && e.Value == nil))
}

func (b *Batch) finalizeCOWInlinePoint(op commitlog.RawKVOperation) error {
	if b.cowState.prepared == nil || b.cowState.prepared.cut == nil || !b.eligibleCOWInlinePoint(false) {
		return ErrCOWUnsupported
	}
	if err := validateCOWCanonicalEntry(0, &b.entries[0], op.Op, op.Key, op.Value, op.Revision, nil); err != nil {
		return err
	}
	return b.finishCOWCanonicalPreparation()
}

func (b *Batch) finishCOWCanonicalPreparation() error {
	for _, resource := range b.cowState.prepared.resources {
		if resource.id.Kind != cowResourceDictionary {
			continue
		}
		shard := resource.shard
		if err := b.cowState.prepared.cut.next.shards[shard].resources.add(resource); err != nil {
			return err
		}
		ids := [1]memtable.COWResourceID{resource.id}
		if err := b.cowState.prepared.cut.prepared[shard].AttachResources(ids[:], resource.close); err != nil {
			return err
		}
		resource.attached = true
	}
	for shard, files := range b.cowState.prepared.files {
		for _, fileID := range files {
			manager := b.db.valueLogReader
			resource := &cowLiveResource{id: memtable.COWResourceID{Kind: cowResourceValueLogFile, ID: uint64(fileID)}, manager: manager}
			b.cowState.prepared.resources = append(b.cowState.prepared.resources, resource)
			registry := manager.StableResourcePinRegistry()
			identity, registered := manager.StableSegmentIdentity(fileID)
			if !registered || registry == nil || registry != b.db.valueLogIdentityPins {
				return fmt.Errorf("COW file %d lacks shared physical deletion authority", fileID)
			}
			physicalPin, err := registry.Pin(identity)
			if err != nil {
				return err
			}
			resource.pin = physicalPin
			set := b.db.valueLogReader.CurrentSubsetNoRefresh(map[uint32]struct{}{fileID: {}})
			resource.set = set
			if len(set.Files) != 1 {
				return fmt.Errorf("COW value-log file %d is not registered", fileID)
			}
			id := [1]memtable.COWResourceID{{Kind: cowResourceValueLogFile, ID: uint64(fileID)}}
			if err := b.cowState.prepared.cut.next.shards[shard].resources.add(resource); err != nil {
				return err
			}
			if err := b.cowState.prepared.cut.prepared[shard].AttachResources(id[:], resource.close); err != nil {
				return err
			}
			resource.attached = true
		}
	}
	return durabilitycut.EmitBasic(durabilitycut.AfterCOWCanonicalPreparation, durabilitycut.ResourceAuxiliary, b.db.dir)
}

func (b *Batch) cancelCOWPublication() (*cowBatchPreparation, error) {
	if b.cowState == nil {
		return nil, nil
	}
	p := b.cowState.prepared
	b.cowState.prepared = nil
	if p != nil && p.mutation.Valid() {
		// Shared preparation storage must be free before the writer lease ends.
		// Cut/resource retirement below can then overlap a later preparation.
		p.mutation.Cancel()
		p.mutation = txnMutationOwner{}
		b.db.cow.updateTxnStats()
	}
	if p != nil && p.cut != nil {
		p.cut.cancel()
	}
	var cancelErr error
	if b.cowState.accepted.Valid() && !b.cowState.receipt.Assigned {
		cancelErr = b.cowState.accepted.CancelAccepted()
	}
	b.cowState.accepted = rootpublication.AcceptedTicket{}
	return p, cancelErr
}

func (p *cowBatchPreparation) drainCancelled() error {
	var cleanupErr error
	if cut := p.cut; cut != nil {
		p.cut = nil
		refund, err := cut.drainCancelledWithCompletion()
		cleanupErr = err
		cut = nil
		refund.Close()
	}
	for _, resource := range p.resources {
		if !resource.attached {
			resource.close()
		}
	}
	refund := p.detachScratch()
	p = nil
	refund.Close()
	return cleanupErr
}

// End every borrowed preparation alias before returning its original containing
// allocation receipt. The caller performs the final refund after its last use.
func (p *cowBatchPreparation) detachScratch() *memtable.COWExternalLease {
	refund := p.scratch
	p.cut, p.scratch = nil, nil
	p.inlineCut = cowPreparedCut{}
	p.files, p.resources, p.dictionaries = nil, nil, nil
	p.mutation = txnMutationOwner{}
	return refund
}

func (b *Batch) writeCOWPublication(syncWrite bool, unlock func()) error {
	// Custody begins here: this guard covers publication and callback unwind,
	// but does not cover abnormal exits in the caller before publication.
	previousUnlock := unlock
	released := false
	unlock = func() {
		if released {
			return
		}
		released = true
		previousUnlock()
	}
	defer unlock()
	checkpoint := syncWrite && b.commandWALAppend == nil
	inlinePoint := false
	var err error
	if b.commandWALAppend != nil {
		callbackReturned := false
		defer func() {
			if callbackReturned {
				return
			}
			// The append may have reached storage before returning its receipt.
			// A staged canonical publication is therefore uncertain on unwind;
			// retire its private preparation but require recovery before reuse.
			if b.cowState.prepared != nil || b.cowState.receipt.Assigned {
				if poisoner, ok := b.db.backend.(interface{ MarkCommandWALRecoveryRequired() }); ok {
					poisoner.MarkCommandWALRecoveryRequired()
				}
				b.db.cow.prefix.PoisonAccepted(backenddb.ErrRecoveryRequired)
				b.cowState.receipt.Uncertain = true
			}
			if b.cowState.receipt.Assigned && b.cowState.native != nil {
				p := b.cowState.prepared
				owner, opening := b.parkAssignedNative(p, backenddb.ErrRecoveryRequired)
				unlock()
				_ = b.drainAssignedNative(owner, opening, p, backenddb.ErrRecoveryRequired)
				return
			}
			p, cancelErr := b.cancelCOWPublication()
			unlock()
			if cancelErr != nil {
				b.db.reportError(cancelErr)
			}
			if p != nil {
				if cleanupErr := p.drainCancelled(); cleanupErr != nil {
					b.db.reportError(cleanupErr)
				}
			}
		}()
		err = b.commandWALAppend()
		callbackReturned = true
	} else if b.db.cow.txnOwner == nil {
		// Standalone caches use ordinary admission; nil is never private authority.
		finalizer, ok := b.db.backend.(interface {
			FinalizeRawKVEntryScanForCachedPublication(func() error, backenddb.RawKVCommandWALFinalize, func(func(batch.Entry) error) error, int) error
		})
		if !ok {
			err = fmt.Errorf("COW cache requires canonical backend finalization")
		} else {
			err = finalizer.FinalizeRawKVEntryScanForCachedPublication(b.PrepareExternalCommandWALPublication, b.finalizeCOWPublication, b.Replay, len(b.entries))
		}
	} else {
		err, inlinePoint = b.finalizePrivateCOWPublication(syncWrite)
	}
	if err != nil && b.cowState.receipt.Assigned && b.cowState.native != nil {
		if poisoner, ok := b.db.backend.(interface{ MarkCommandWALRecoveryRequired() }); ok {
			poisoner.MarkCommandWALRecoveryRequired()
		}
		b.cowState.receipt.Uncertain = true
		b.db.cow.prefix.PoisonAccepted(err)
		p := b.cowState.prepared
		owner, opening := b.parkAssignedNative(p, err)
		unlock()
		return b.drainAssignedNative(owner, opening, p, err)
	}
	if err != nil {
		// Append identity survives an outer registration error. Mark poison
		// before the raw/writer lease ends even if no group ticket was issued.
		if b.cowState.receipt.Assigned {
			if poisoner, ok := b.db.backend.(interface{ MarkCommandWALRecoveryRequired() }); ok {
				poisoner.MarkCommandWALRecoveryRequired()
			}
			b.cowState.receipt.Uncertain = true
			// This assigned tail cannot be cancelled or installed. Wake prefix
			// waiters with the same terminal failure before releasing the writer.
			b.db.cow.prefix.PoisonAccepted(err)
		}
		p, cancelErr := b.cancelCOWPublication()
		unlock()
		if cancelErr != nil {
			b.db.reportError(cancelErr)
			// Reconstruction requires both the original refusal and a clean
			// cancellation. Preserve diagnostics without its exact retry identity.
			var refusal *memtable.COWProjectedGenerationRefusal
			if b.cowState.receipt.OnlyPointConflict || errors.As(err, &refusal) {
				err = joinCOWCleanupError(err, cancelErr)
			}
		}
		if p != nil {
			err = joinCOWCleanupError(err, p.drainCancelled())
		}
		return err
	}
	if b.cowState.prepared == nil || b.cowState.prepared.cut == nil {
		panic("COW append succeeded without staged publication")
	}
	// Keep preparation custody until the observation seam returns. This guard
	// deliberately ends before journal/install authority is consumed: cancelling
	// a partially installed cut would invent rollback that publication cannot do.
	func() {
		observed := false
		defer func() {
			if observed {
				return
			}
			if b.cowState.receipt.Assigned {
				if poisoner, ok := b.db.backend.(interface{ MarkCommandWALRecoveryRequired() }); ok {
					poisoner.MarkCommandWALRecoveryRequired()
				}
				b.cowState.receipt.Uncertain = true
				b.db.cow.prefix.PoisonAccepted(backenddb.ErrRecoveryRequired)
				if b.cowState.native != nil {
					p := b.cowState.prepared
					owner, opening := b.parkAssignedNative(p, backenddb.ErrRecoveryRequired)
					unlock()
					_ = b.drainAssignedNative(owner, opening, p, backenddb.ErrRecoveryRequired)
					return
				}
			}
			p, cancelErr := b.cancelCOWPublication()
			unlock()
			if cancelErr != nil {
				b.db.reportError(cancelErr)
			}
			if p != nil {
				if cleanupErr := p.drainCancelled(); cleanupErr != nil {
					b.db.reportError(cleanupErr)
				}
			}
		}()
		// An observer error cannot revoke an accepted frame. Abnormal unwind,
		// however, must retire its private state and preserve assigned WAL custody.
		_ = durabilitycut.EmitBasic(durabilitycut.BeforeCOWCutSwap, durabilitycut.ResourceAuxiliary, b.db.dir)
		observed = true
	}()
	p := b.cowState.prepared
	b.cowState.prepared = nil
	p.cut.next.logicalSeq = b.db.cow.cut.logicalSeq + 1
	if p.mutation.Valid() {
		b.db.cow.journal.Install(p.mutation, p.cut.next.logicalSeq)
		p.mutation = txnMutationOwner{}
	}
	p.cut.next.visibleCommandLSN = b.cowState.receipt.AssignedLSN
	native := b.cowState.native
	var nativeOpening *cowReadCut
	if native != nil {
		nativeOpening = native.opening
		native.opening = nil
	}
	// Consume the producer's exact input under the SAME backend authority as
	// ordinary cached writes. Canonical preparation and WAL I/O have finished;
	// only accepted installation remains under this short authority cut.
	admission := b.db.beginMVCCInputCut()
	admission.ObserveSummary(b.mvccSummary)
	old, returnedCustody, publishErr := p.cut.publishAccepted(b.cowState.accepted)
	if publishErr != nil {
		// BeginInstall is the only error return and precedes any installation.
		admission.Abort()
		if poisoner, ok := b.db.backend.(interface{ MarkCommandWALRecoveryRequired() }); ok {
			poisoner.MarkCommandWALRecoveryRequired()
		}
		b.cowState.receipt.Uncertain = b.cowState.receipt.Assigned
		if native != nil && b.cowState.receipt.Assigned {
			native.opening = nativeOpening
			b.db.cow.prefix.PoisonAccepted(publishErr)
			owner, opening := b.parkAssignedNative(p, publishErr)
			unlock()
			return b.drainAssignedNative(owner, opening, p, publishErr)
		}
		if native != nil {
			native.opening = nativeOpening
		}
		p.cut.cancel()
		unlock()
		return joinCOWCleanupError(publishErr, p.drainCancelled())
	}
	// The logical cut is installed even if later cleanup/checkpoint reports an
	// error. Its authority observation must not be rolled back in that case.
	admission.Commit()
	b.cowState.accepted = rootpublication.AcceptedTicket{}
	b.cowState.receipt.LogicalInstalled = true
	b.cowState.receipt.LogicalSeq = p.cut.next.logicalSeq
	if inlinePoint {
		b.db.cow.inlinePointPublications.Add(1)
	}
	if native != nil {
		// The cut owns State. Sparse custody either stays on the accepted
		// queue or returns for the original semantic cleanup below.
		b.cowState.native = nil
	}
	var mutableBytes int64
	for _, shard := range p.cut.next.shards {
		mutableBytes += shard.size
	}
	b.db.mutableBytes.Store(mutableBytes)
	// Batch storage is no longer borrowed: C1 copied changed payloads before
	// the append. Release admission and owner before retirement or checkpoint.
	if returnedCustody {
		completion, cleanupErr := native.returnAcceptedAfterUnlock(unlock)
		native = nil
		completion.Complete()
		err = joinCOWCleanupError(err, cleanupErr)
	} else {
		unlock()
	}
	if nativeOpening != nil {
		err = joinCOWCleanupError(err, b.db.cow.releaseCut(nativeOpening))
	}
	for _, resource := range p.resources {
		if resource.definition != nil {
			resource.definition.ReleaseCapture()
		}
	}
	if old != nil {
		err = joinCOWCleanupError(err, old.drain())
	}
	refund := p.detachScratch()
	p = nil
	refund.Close()
	b.db.noteWrite()
	b.updateBatchEntryHint()
	b.updateBatchCopyHint()
	b.cowResetAfterWrite()
	if err != nil {
		b.db.reportError(err)
		return err
	}
	if checkpoint {
		err := b.db.Checkpoint()
		if err == nil {
			b.cowState.receipt.SealedLogicalSeq = b.cowState.receipt.LogicalSeq
		}
		return err
	}
	return nil
}

func (b *Batch) finalizePrivateCOWPublication(syncWrite bool) (err error, inlinePoint bool) {
	owner := b.db.cow.txnOwner
	if b.eligibleCOWInlinePoint(syncWrite) {
		if finalizer, ok := b.db.backend.(interface {
			FinalizePrivateCOWInlinePoint(*transactionowner.Owner, batch.Entry, func() error, func(commitlog.RawKVOperation) error) error
		}); ok {
			return finalizer.FinalizePrivateCOWInlinePoint(owner, b.entries[0], b.PrepareExternalCommandWALPublication, b.finalizeCOWInlinePoint), true
		}
	}
	if !syncWrite && b.db.disableJournal && !b.db.externalCommandWAL && b.cowState.native == nil {
		if directFinalizer, ok := b.db.backend.(interface {
			FinalizePrivateCOWPublicationDirect(*transactionowner.Owner, func() error, func(func(func(commitlog.RawKVOperation) error) error, func(page.ValuePtr) (uint64, bool)) error, func(func(batch.Entry) error) error, int) error
		}); ok {
			b.cowState.prepareAttempted = false
			err = directFinalizer.FinalizePrivateCOWPublicationDirect(owner, b.PrepareExternalCommandWALPublication, b.finalizeCOWPublicationDirect, b.Replay, len(b.entries))
			if b.cowState.prepareAttempted || !errors.Is(err, backenddb.ErrNativeSemanticUnsupported) {
				return err, false
			}
		}
	}
	finalizer, ok := b.db.backend.(interface {
		FinalizePrivateCOWPublication(*transactionowner.Owner, func() error, backenddb.RawKVCommandWALFinalize, func(func(batch.Entry) error) error, int) error
	})
	if !ok {
		return fmt.Errorf("COW cache requires canonical backend finalization"), false
	}
	if b.cowState.native != nil && b.cowState.native.plan.RequireInlineCompositeRaw {
		nativeFinalizer, ok := b.db.backend.(interface {
			FinalizeNativePrivateCOWPublication(*transactionowner.Owner, func() error, backenddb.RawKVCommandWALFinalize, func(func(batch.Entry) error) error, int) error
		})
		if !ok {
			return ErrCOWUnsupported, false
		}
		return nativeFinalizer.FinalizeNativePrivateCOWPublication(owner, b.PrepareExternalCommandWALPublication, b.finalizeCOWPublication, b.Replay, len(b.entries)), false
	}
	return finalizer.FinalizePrivateCOWPublication(owner, b.PrepareExternalCommandWALPublication, b.finalizeCOWPublication, b.Replay, len(b.entries)), false
}

func (db *DB) cowPoint(key, value []byte, put, syncWrite bool) error {
	b := db.NewBatchWithSize(1)
	var err error
	if put {
		err = b.Set(key, value)
	} else {
		err = b.Delete(key)
	}
	if err == nil {
		if syncWrite {
			err = b.WriteSync()
		} else {
			err = b.Write()
		}
	}
	closeErr := b.Close()
	if err != nil {
		return err
	}
	return closeErr
}

// AuthorizeCOWAppend admits only the bridge belonging to this privately owned
// public DB. Public NoWAL batches cannot turn arbitrary callbacks into P work.
func (b *Batch) AuthorizeCOWAppend(owner *transactionowner.Owner) error {
	if b != nil && b.cowState != nil && b.cowState.err != nil {
		return b.cowState.err
	}
	if b == nil || b.db == nil || b.db.cow == nil || owner == nil || owner != b.db.cow.txnOwner {
		return ErrCOWUnsupported
	}
	b.cowState.trustedAppend = true
	return nil
}
func (b *Batch) COWAppendGuard() *backenddb.CommandWALStagingGuardV1 {
	if b == nil || b.cowState == nil || !b.cowState.trustedAppend {
		return nil
	}
	return b.cowState.guard
}

// EntriesForTxn exposes only the transaction's native staging to its public
// adapter; it is borrowed until the synchronous write returns.
func (b *Batch) EntriesForTxn() []batch.Entry { return b.entries }

// COWPublicationReceipt keeps acceptance, logical visibility, WAL completion and
// sealed coverage distinct. It extends the existing request's publication state;
// it is neither persisted nor a second command ledger.
type COWPublicationReceipt struct {
	AssignedLSN, LogicalSeq                                        uint64
	Assigned, Uncertain, LogicalInstalled, WALCompleted, WALStable bool
	OnlyPointConflict                                              bool
	SealedLogicalSeq                                               uint64
}

func (b *Batch) RecordCOWAppend(owner *transactionowner.Owner, lsn uint64, appendErr error, synced bool) error {
	return b.recordCOWAppendRange(owner, backenddb.CommandWALLSNRange{First: lsn, Last: lsn}, appendErr, synced)
}

// assigned is borrowed only from the original guard's actual append result.
func (b *Batch) recordCOWAppendRange(owner *transactionowner.Owner, assigned backenddb.CommandWALLSNRange, appendErr error, synced bool) error {
	lsn := assigned.Last
	if b == nil || b.db == nil || b.db.cow == nil || owner == nil || owner != b.db.cow.txnOwner || !b.cowState.inPublication {
		return ErrCOWUnsupported
	}
	b.cowState.receipt.AssignedLSN = lsn
	b.cowState.receipt.Assigned = lsn != 0
	b.cowState.receipt.Uncertain = lsn != 0 && appendErr != nil
	b.cowState.receipt.WALCompleted = lsn != 0 && appendErr == nil
	b.cowState.receipt.WALStable = lsn != 0 && appendErr == nil && synced
	if b.cowState.accepted.Valid() {
		return b.cowState.accepted.RecordAssignedRange(assigned.First, assigned.Last, appendErr, synced)
	}
	return nil
}
func (b *Batch) COWReceipt() COWPublicationReceipt {
	if b == nil || b.cowState == nil {
		return COWPublicationReceipt{}
	}
	return b.cowState.receipt
}

func (b *Batch) CompleteCOWAcknowledgement(owner *transactionowner.Owner, durable bool, err error) {
	if b == nil || b.db == nil || b.db.cow == nil || owner == nil || owner != b.db.cow.txnOwner {
		return
	}
	if b.cowState.receipt.LogicalInstalled && err == nil {
		b.cowState.receipt.WALCompleted = true
		b.cowState.receipt.WALStable = durable
	}
	if b.cowState.receipt.Assigned && err != nil {
		b.cowState.receipt.Uncertain = true
	}
}

// AcquireCOWAppendGuard runs inside the public group append callback, after all
// cache admission/pressure waits. It never invokes a barrier or drains work.
func (b *Batch) AcquireCOWAppendGuard(owner *transactionowner.Owner) error {
	if b == nil || b.db == nil || b.db.cow == nil || owner == nil || owner != b.db.cow.txnOwner || !b.cowState.inPublication || b.cowState.guard != nil {
		return ErrCOWUnsupported
	}
	provider, ok := b.db.backend.(interface {
		LockPrivateCOWStagingGuard(*transactionowner.Owner) (*backenddb.CommandWALStagingGuardV1, error)
		PreflightPrivateCOWCommand(*transactionowner.Owner) error
	})
	if !ok {
		return ErrCOWUnsupported
	}
	guard, err := provider.LockPrivateCOWStagingGuard(owner)
	if err != nil {
		return err
	}
	if err = provider.PreflightPrivateCOWCommand(owner); err != nil {
		guard.Release()
		return err
	}
	b.cowState.guard = guard
	return nil
}

// admitCOWAccepted reserves the queue slot before any producer/publication gate.
// On a full finite prefix, waiters join or run pressure retirement using the
// reserved maintenance lane and retry while forward retirement progress occurs.
// Retained readers do not need to end.
func (b *Batch) admitCOWAccepted() error {
	c := b.db.cow
	if c.prefix == nil || (len(b.entries) == 0 && b.cowState.native == nil) || b.cowState.accepted.Valid() {
		return nil
	}
	pair := b.rawTxnPairAdmission()
	var nativeSpare *rootpublication.AcceptedTicket
	if pair == nil && b.cowState.native != nil {
		nativeSpare = b.cowState.native.barrierSpareSlot
	}
	var ticket, spare rootpublication.AcceptedTicket
	if pair != nil || nativeSpare != nil {
		var denied rootpublication.AcceptedOrdinaryPairRefusal
		var err error
		ticket, spare, denied, err = c.prefix.ReserveAcceptedOrdinaryPairWithRefusal()
		if err != nil {
			if !denied.Valid() {
				return err
			}
			if pair != nil {
				return b.admitCOWAcceptedAfterRawRefusal(pair, denied)
			}
			return b.admitCOWAcceptedAfterNativeRefusal(nativeSpare, denied)
		}
	} else {
		var denied rootpublication.AcceptedOrdinaryRefusal
		var err error
		ticket, denied, err = c.prefix.ReserveAcceptedOrdinaryWithRefusal()
		if err != nil {
			if !denied.Valid() {
				return acceptedAdmissionError(err)
			}
			return b.admitCOWAcceptedAfterOrdinaryRefusal(c, denied, err)
		}
	}
	b.cowState.accepted = ticket
	if pair != nil {
		pair.barrierSpare = spare
	} else if nativeSpare != nil {
		*nativeSpare = spare
	}
	return nil
}

//go:noinline
func (b *Batch) admitCOWAcceptedAfterOrdinaryRefusal(c *cowCache, denied rootpublication.AcceptedOrdinaryRefusal, cause error) error {
	ticket, err := b.db.reserveCOWAcceptedOrdinaryAfterPressure(c, denied, cause)
	if err != nil {
		return err
	}
	b.cowState.accepted = ticket
	return nil
}

//go:noinline
func (b *Batch) admitCOWAcceptedAfterRawRefusal(pair *cowTxnState, denied rootpublication.AcceptedOrdinaryPairRefusal) error {
	ticket, spare, err := b.db.reserveRawTxnPairAfterPressure(denied)
	if err != nil {
		return err
	}
	b.cowState.accepted = ticket
	pair.barrierSpare = spare
	return nil
}

//go:noinline
func (b *Batch) admitCOWAcceptedAfterNativeRefusal(spareSlot *rootpublication.AcceptedTicket, denied rootpublication.AcceptedOrdinaryPairRefusal) error {
	ticket, spare, err := b.db.reserveRawTxnPairAfterPressure(denied)
	if err != nil {
		return err
	}
	b.cowState.accepted = ticket
	*spareSlot = spare
	return nil
}
