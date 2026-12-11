package caching

import (
	"context"
	"sync"
	"unsafe"

	"github.com/snissn/gomap/TreeDB/batch"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/durabilitycut"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
	"github.com/snissn/gomap/TreeDB/internal/transactionowner"
)

// NativeSemanticCapture retains the exact raw+semantic+disk cut, never a new
// backend capture. State and Snapshot are borrowed until Close. This internal
// capability is admitted before allocation and belongs to this public owner.
type NativeSemanticCapture struct {
	projectionMu sync.Mutex // derived initialization versus this capture's Close
	cache        *cowCache
	cut          *cowReadCut
	leaseStorage memtable.COWExternalLease
	dictionary   cowDictionaryReadProvider // immutable provider capability; shared decoders own copied definitions
}

func (db *DB) CaptureNativeSemanticState(owner *transactionowner.Owner) (*NativeSemanticCapture, error) {
	if db == nil || db.cow == nil || owner == nil || db.cow.txnOwner != owner {
		return nil, ErrCOWUnsupported
	}
	lease, err := db.cow.budget.AcquireExternalValue(memtable.COWAllocationCharge(uint64(unsafe.Sizeof(NativeSemanticCapture{}))))
	if err != nil {
		return nil, err
	}
	cut := db.cow.retainCut()
	if cut == nil {
		lease.Close()
		return nil, backenddb.ErrClosed
	}
	provider, _ := db.dictStore.(cowDictionaryReadProvider)
	return &NativeSemanticCapture{cache: db.cow, cut: cut, leaseStorage: lease, dictionary: provider}, nil
}

// One fixed, separately synchronized derived slot belongs to the original cut.
// It is not inherited by successors, included in State(), or used for native
// publication/OCC. Its containing allocation is admitted by cowCutCharge.
// The imported state owns only its original admitted immutable catalog backing.
type cowNativeCatalogProjection struct {
	mu    sync.Mutex
	state backenddb.NativeSemanticState
}

// NativeCatalogProjection derives the cold catalog once from THIS retained cut.
// build borrows this exact capture synchronously; it must not reenter this method
// or Close this capture. On success it transfers one state reference to the cut;
// on error the partial state is returned to the caller for its existing cleanup.
// The callback must be a preadmitted/static function; no closure is retained. The result
// is borrowed until this capture closes, not a new semantic publication.
func (c *NativeSemanticCapture) NativeCatalogProjection(build func(backenddb.NativeSemanticCapture) (backenddb.NativeSemanticState, error)) (backenddb.NativeSemanticState, error) {
	if c == nil {
		return nil, backenddb.ErrClosed
	}
	c.projectionMu.Lock()
	defer c.projectionMu.Unlock()
	if c.cut == nil || c.cache == nil {
		return nil, backenddb.ErrClosed
	}
	if c.cut.semanticRootSet != nil {
		return c.cut.semanticRootSet, nil
	}
	if build == nil {
		return nil, backenddb.ErrNativeSemanticUnsupported
	}
	projection := &c.cut.catalogProjection
	projection.mu.Lock()
	defer projection.mu.Unlock()
	if projection.state != nil {
		return projection.state, nil
	}
	state, err := build(c)
	if err != nil {
		return state, err
	}
	if state == nil {
		return nil, backenddb.ErrNativeSemanticUnsupported
	}
	projection.state = state
	return state, nil
}

func (c *NativeSemanticCapture) State() backenddb.NativeSemanticState { return c.cut.semanticRootSet }
func (c *NativeSemanticCapture) Snapshot() *backenddb.Snapshot        { return c.cut.basis.snapshot }
func (c *NativeSemanticCapture) LogicalSequence() uint64              { return c.cut.logicalSeq }
func (c *NativeSemanticCapture) AdmitNativeBytes(bytes uint64) (backenddb.NativeAllocationReceipt, error) {
	if c == nil || c.cut == nil || c.cache == nil {
		return nil, backenddb.ErrClosed
	}
	return c.cache.budget.AdmitNativeBytes(bytes)
}

func (c *NativeSemanticCapture) NativeAllocator() backenddb.NativeSemanticAllocator {
	if c == nil || c.cut == nil || c.cache == nil {
		return nil
	}
	return c.cache.budget
}
func (c *NativeSemanticCapture) NativeMaintenanceAllocator() backenddb.NativeSemanticAllocator {
	if c == nil || c.cut == nil || c.cache == nil {
		return nil
	}
	return c.cache.maintenance
}

// This optional operation belongs to the original live capture, never to the
// cache-free allocator or a retained receipt. It changes no captured authority.
func (c *NativeSemanticCapture) TryReleaseIdleNativeReadScratch() bool {
	return c != nil && c.cut != nil && c.cache != nil && c.cache.tryReleaseIdleGenericReadScratch()
}

func (c *NativeSemanticCapture) Close() error {
	if c == nil {
		return nil
	}
	c.projectionMu.Lock()
	if c.cut == nil {
		c.projectionMu.Unlock()
		return nil
	}
	cut, cache, lease := c.cut, c.cache, c.leaseStorage
	c.cut, c.cache, c.leaseStorage, c.dictionary = nil, nil, memtable.COWExternalLease{}, nil
	c.projectionMu.Unlock()
	// Release and any last-cut cleanup run outside both projection locks.
	err := cache.releaseCut(cut)
	lease.Close() // final containing-owner access follows alias scrubbing
	return err
}

// NativeSemanticState borrows the immutable state of this original snapshot.
func (s *Snapshot) NativeSemanticState() backenddb.NativeSemanticState {
	if err := s.beginRead(); err != nil {
		return nil
	}
	defer s.endRead()
	if s.cowCut == nil {
		return nil
	}
	return s.cowCut.semanticRootSet
}

// cowNativeOwner is independently admitted before assignment, never reused with
// Batch storage. Accepted custody retains only sparse native plans/assets.
type cowNativeOwner struct {
	cache            *cowCache
	plan             *backenddb.NativePreparedPublication
	custody          backenddb.NativeSemanticCustody
	opening          *cowReadCut
	lease            *memtable.COWExternalLease
	failed           error
	failedResult     backenddb.NativeFinalizedPublication
	sealTarget       rootpublication.PhysicalSealTarget
	sealReceipt      *backenddb.NativeSealReceipt
	barrierSpareSlot *rootpublication.AcceptedTicket
}

// The generic callback cannot carry containing-owner refunds safely. The
// original queue and cancellation paths consume the by-value completion seam.
func (o *cowNativeOwner) ReleaseAccepted() error { return rootpublication.ErrPublisherProtocol }
func (o *cowNativeOwner) ReleaseAcceptedCompletion() (rootpublication.AcceptedCleanupCompletion, error) {
	cache, record, completion, err := o.detachAcceptedCleanup()
	if record != nil {
		cache.semanticMu.Lock()
		cache.enqueueSemanticLocked(record)
		cache.semanticMu.Unlock()
		cache.wakeSemanticCleanup()
	}
	return completion, err
}

// returnAcceptedAfterUnlock bridges the write-admission fence to the original
// cleanup latch. Close can pass its writer fence as soon as unlock runs, but
// cannot mark cleanup complete or leave only retained-reader work before the
// returned accepted record has reached the worker FIFO.
func (o *cowNativeOwner) returnAcceptedAfterUnlock(unlock func()) (rootpublication.AcceptedCleanupCompletion, error) {
	cache := o.cache
	cache.semanticMu.Lock()
	unlock()
	_, record, completion, err := o.detachAcceptedCleanup()
	if record != nil {
		cache.enqueueSemanticLocked(record)
	}
	cache.semanticMu.Unlock()
	if record != nil {
		cache.wakeSemanticCleanup()
	}
	return completion, err
}

func (o *cowNativeOwner) detachAcceptedCleanup() (*cowCache, *rootpublication.SemanticCleanup, rootpublication.AcceptedCleanupCompletion, error) {
	if o.failed != nil {
		return nil, nil, rootpublication.AcceptedCleanupCompletion{}, o.failed
	}
	// All paths detach the opening cut BEFORE ownership reaches the queue or this
	// destructor. Neither success nor cancellation may use o after this refund.
	if o.opening != nil || o.plan != nil {
		panic("native custody transferred before private aliases detached")
	}
	cache, custody, lease, seal := o.cache, o.custody, o.lease, o.sealReceipt
	o.cache, o.custody, o.lease, o.sealReceipt, o.sealTarget = nil, nil, nil, nil, nil
	var record *rootpublication.SemanticCleanup
	if custody != nil {
		record = custody.ReleaseNativeCustody()
	}
	var sealRefund backenddb.NativeAllocationReceipt
	if seal != nil {
		sealRefund = seal.ReleaseNativeSeal()
		seal = nil
	}
	return cache, record, rootpublication.AcceptedCleanupCompletion{Refund: lease, RequestRefund: sealRefund}, nil
}

// SetNativeSemanticPublication attaches a preadmitted native composite to the
// ordinary batch authority. On error the caller retains State and Custody. On
// success the batch consumes State/Custody on installation or cancellation;
// Basis stays borrowed from the caller's retained capture until Write returns.
func (b *Batch) SetNativeSemanticPublication(owner *transactionowner.Owner, native *backenddb.NativePreparedPublication) error {
	if b == nil || b.db == nil || b.db.cow == nil || b.cowState == nil || b.closed || b.cowState.err != nil || b.cowState.native != nil || native == nil || (native.State == nil && native.Finalizer == nil && native.Reprepare == nil) || (native.Finalizer != nil && native.Custody == nil) || owner == nil || b.db.cow.txnOwner != owner {
		return ErrCOWUnsupported
	}
	if native.Reprepare != nil && native.State != nil {
		return ErrCOWUnsupported
	}
	if native.Finalizer != nil {
		if _, ok := native.Custody.(backenddb.NativeAssignedFailureCustody); !ok || native.Resources == nil {
			return ErrCOWUnsupported
		}
	}
	if err := b.AuthorizeCOWAppend(owner); err != nil {
		return err
	}
	c := b.db.cow
	lease, err := c.budget.AcquireExternal(memtable.COWAllocationCharge(uint64(unsafe.Sizeof(cowNativeOwner{}))))
	if err != nil {
		return err
	}
	opening := c.retainCut()
	if opening == nil {
		lease.Close()
		return backenddb.ErrClosed
	}
	// Raw effects retain ordinary owned/canonical pointer/revision preparation.
	if err = b.cowSetOps(native.Entries); err != nil {
		_ = c.releaseCut(opening)
		lease.Close()
		return err
	}
	b.cowState.native = &cowNativeOwner{cache: c, plan: native, custody: native.Custody, opening: opening, lease: lease}
	native.Custody = nil
	native.ReturnCustodyOnInstall = false // Only the canonical write path can enable this after attachment.
	return nil
}

func (b *Batch) releaseNativePublication() error {
	owner := b.cowState.native
	if owner == nil {
		return nil
	}
	b.cowState.native = nil
	cache, opening, native := owner.cache, owner.opening, owner.plan
	owner.opening, owner.plan = nil, nil
	if native != nil && native.State != nil {
		record := native.State.Release()
		native.State = nil
		cache.semanticMu.Lock()
		cache.enqueueSemanticLocked(record)
		cache.semanticMu.Unlock()
		cache.wakeSemanticCleanup()
	}
	// Opening survives until BOTH private state and sparse custody have queued.
	// ReleaseAccepted refunds owner; no caller reads its fields afterward.
	custody := owner.custody
	owner.custody = nil
	if custody != nil {
		record := custody.ReleaseNativeCustody()
		cache.semanticMu.Lock()
		cache.enqueueSemanticLocked(record)
		cache.semanticMu.Unlock()
		cache.wakeSemanticCleanup()
	}
	closeErr := cache.releaseCut(opening)
	completion, err := owner.ReleaseAcceptedCompletion()
	owner = nil
	if err != nil {
		panic(err)
	}
	completion.Complete()
	return closeErr
}

// parkAssignedNative transfers the SAME original adapter to its prebound FIFO
// entry. Original raw rollback drains after gates end while opening still holds
// the physical basis. Only actual failed rollback retains that original owner;
// normal assigned failure parks sparse native custody without raw neighbors.
func (b *Batch) parkAssignedNative(p *cowBatchPreparation, err error) (*cowNativeOwner, *cowReadCut) {
	owner := b.cowState.native
	if owner == nil {
		return nil, nil
	}
	b.cowState.native = nil
	owner.failed = err
	result := owner.failedResult
	owner.failedResult = backenddb.NativeFinalizedPublication{}
	if ledger, ok := owner.custody.(backenddb.NativeAssignedFailureCustody); ok {
		ledger.RetainAssignedNativeFailure(result, err)
	}
	// An owned State returned before a later carrier failure is distinct from
	// private Next. Sparse original ledger already owns its partial resources.
	if result.State != nil {
		record := result.State.Release()
		result.State = nil
		b.db.cow.semanticMu.Lock()
		b.db.cow.enqueueSemanticLocked(record)
		b.db.cow.semanticMu.Unlock()
		b.db.cow.wakeSemanticCleanup()
	}
	opening := owner.opening
	owner.opening, owner.plan = nil, nil
	if p != nil {
		if p.mutation.Valid() {
			p.mutation.Cancel()
			p.mutation = txnMutationOwner{}
			b.db.cow.updateTxnStats()
		}
		if p.cut != nil {
			p.cut.native = nil
			p.cut.cancel()
		}
	}
	b.cowState.prepared = nil
	b.cowState.accepted = rootpublication.AcceptedTicket{}
	return owner, opening
}

func (b *Batch) drainAssignedNative(owner *cowNativeOwner, opening *cowReadCut, p *cowBatchPreparation, err error) error {
	if p != nil {
		if cleanupErr := p.drainCancelled(); cleanupErr != nil {
			// A failed basis retains itself through its original registry custody;
			// cancelled raw wrappers and unrelated neighbors have completed.
			err = joinCOWCleanupError(err, cleanupErr)
		}
	}
	if opening != nil {
		err = joinCOWCleanupError(err, b.db.cow.releaseCut(opening))
	}
	return err
}

// CaptureNativeCut implements the one backend-bound complete-cut capability.
func (db *DB) CaptureNativeCut() (backenddb.NativeSemanticCapture, error) {
	if db == nil || db.cow == nil {
		return nil, ErrCOWUnsupported
	}
	return db.CaptureNativeSemanticState(db.cow.txnOwner)
}

// BorrowNativeSemanticCut pins the current live cut with a lock-free atomic
// refcount and returns it directly without allocating a NativeSemanticCapture
// wrapper or acquiring a COWBudget external lease. Returns ErrNativeSemanticUnsupported
// when the cut has no installed semantic state yet so the caller falls back to
// CaptureNativeCut / cold catalog projection.
func (db *DB) BorrowNativeSemanticCut() (backenddb.NativeSemanticBorrowedCut, error) {
	if db == nil || db.cow == nil {
		return nil, ErrCOWUnsupported
	}
	if !db.cow.budget.HasFastHeadroom(memtable.COWAllocationCharge(uint64(unsafe.Sizeof(NativeSemanticCapture{})))) {
		return nil, backenddb.ErrNativeSemanticUnsupported
	}
	cut := db.cow.retainCut()
	if cut == nil {
		return nil, backenddb.ErrClosed
	}
	if cut.semanticRootSet == nil {
		_ = db.cow.releaseCut(cut)
		return nil, backenddb.ErrNativeSemanticUnsupported
	}
	return cut, nil
}

func (c *cowReadCut) State() backenddb.NativeSemanticState { return c.semanticRootSet }

func (c *cowReadCut) NativeAllocator() backenddb.NativeSemanticAllocator {
	if c == nil || c.cache == nil {
		return nil
	}
	return c.cache.budget
}

func (c *cowReadCut) Release() error {
	if c == nil || c.cache == nil {
		return nil
	}
	return c.cache.releaseCut(c)
}

func (c *cowReadCut) dictionaryProvider() cowDictionaryReadProvider {
	if c == nil || c.cache == nil || c.cache.ownerDB == nil {
		return nil
	}
	provider, _ := c.cache.ownerDB.dictStore.(cowDictionaryReadProvider)
	return provider
}

// WithNativeSemanticStateReadOnly synchronously borrows the current retained
// cut's immutable native semantic state without allocating a capture handle or
// external lease. Callers must not retain references derived from state after
// fn returns.
func (db *DB) WithNativeSemanticStateReadOnly(fn func(backenddb.NativeSemanticState) bool) bool {
	if db == nil || db.cow == nil || fn == nil {
		return false
	}
	cut := db.cow.retainCut()
	if cut == nil {
		return false
	}
	ok := false
	if cut.semanticRootSet != nil {
		ok = fn(cut.semanticRootSet)
	}
	_ = db.cow.releaseCut(cut)
	return ok
}

// WriteNativePublication uses the ordinary original batch/P -> raw order. The
// typed finalizer runs privately after the sole canonical frame is assigned;
// logical install follows only a complete successful native+raw preparation.
func (db *DB) WriteNativePublication(native *backenddb.NativePreparedPublication, intent *backenddb.CommandWALIntent, sync bool) (result backenddb.NativePublicationResult, err error) {
	if db == nil {
		return result, backenddb.ErrClosed
	}
	if db.cow == nil || native == nil {
		return result, ErrCOWUnsupported
	}
	b := db.NewBatchWithSize(len(native.Entries))
	defer func() { err = joinCOWCleanupError(err, b.Close()) }()
	return db.writeNativePublication(b, native, intent, sync)
}

// writeNativePublication also accepts the original batch of a P1 transaction.
func (db *DB) writeNativePublication(b *Batch, native *backenddb.NativePreparedPublication, intent *backenddb.CommandWALIntent, sync bool) (result backenddb.NativePublicationResult, err error) {
	if db == nil {
		return result, backenddb.ErrClosed
	}
	backend, ok := db.backend.(*backenddb.DB)
	if !ok || db.cow == nil || native == nil || (intent != nil && intent.AssignedLSN() != 0) {
		return result, ErrCOWUnsupported
	}
	owner := db.cow.txnOwner
	if intent == nil {
		if db.externalCommandWAL || native.Finalizer != nil {
			return result, ErrCOWUnsupported
		}
		if err = backend.PreflightPrivateCOWCommand(owner); err != nil {
			return result, err
		}
		var sealed *backenddb.NativeSealReceipt
		defer func() {
			if sealed != nil {
				if !result.Consumed {
					if refund := sealed.ReleaseNativeSeal(); refund != nil {
						panic("untransferred native seal had one edge")
					}
				}
				refund := sealed.ReleaseNativeSeal()
				sealed = nil
				if refund != nil {
					refund.Close()
				}
			}
		}()
		if sync {
			lease, admissionErr := db.cow.budget.AdmitNativeBytes(backenddb.NativeSealReceiptAllocationBytes())
			if admissionErr != nil {
				return result, admissionErr
			}
			sealed = backenddb.NewNativeSealReceipt(lease)
		}
		returnCustodyOnInstall := native.ReturnCustodyOnInstall
		if err = b.SetNativeSemanticPublication(owner, native); err != nil {
			return result, err
		}
		result.Consumed = true
		if sealed != nil {
			b.cowState.native.sealTarget = sealed
			b.cowState.native.sealReceipt = sealed
			err = b.WriteSync()
		} else {
			native.ReturnCustodyOnInstall = returnCustodyOnInstall &&
				native.Reprepare != nil && native.Finalizer == nil && native.Resources == nil &&
				native.ObserveAssigned == nil && !native.RequireInlineCompositeRaw && len(b.entries) == 0
			err = b.Write()
		}
		receipt := b.COWReceipt()
		result.LogicalInstalled, result.LogicalSequence = receipt.LogicalInstalled, receipt.LogicalSeq
		result.OnlyPointConflict = receipt.OnlyPointConflict
		if err == nil && sealed != nil {
			result.Seal = sealed.Receipt()
			err = result.Seal.Wait(context.Background())
		}
		return result, err
	}
	defer func() {
		native.ObserveAssigned = nil
		native.BeforeDurableWait = nil
	}()
	if !db.externalCommandWAL {
		return result, ErrCOWUnsupported
	}
	if err = backend.ValidateNativeCommandIntent(owner, intent); err != nil {
		return result, err
	}
	if intent.RequestsExactSeal() && !intent.NativeSealedReceiptAdmitted() {
		return result, ErrCOWUnsupported
	}
	if native.RequestJournalCompletion && native.Finalizer == nil && native.Resources == nil && native.ObserveAssigned == nil && !native.RequireInlineCompositeRaw {
		var journalOwner backenddb.NativeJournalCompletionOwner
		result.Journal, journalOwner, err = backend.BeginNativeJournalCompletion(owner, intent)
		if err != nil {
			return result, err
		}
		if journalOwner != nil {
			defer journalOwner.EndNativeJournalCompletion()
			sync = true
		}
	}
	returnCustodyOnInstall := native.ReturnCustodyOnInstall
	if err = b.SetNativeSemanticPublication(owner, native); err != nil {
		return result, err
	}
	result.Consumed = true
	if intent.RequestsExactSeal() {
		sealed, takeErr := intent.TakeNativeSealReceipt()
		if takeErr != nil {
			return result, takeErr
		}
		b.cowState.native.sealReceipt = sealed
	}
	b.cowState.native.sealTarget = intent.NativeSealTarget()
	bridge, effectiveDurable, completionErr := backend.NativeCommandWALCompletionFor(owner, intent, sync)
	if completionErr != nil {
		return result, completionErr
	}
	native.ReturnCustodyOnInstall = returnCustodyOnInstall && bridge == nil && !effectiveDurable && intent.IsNewNativeBSONUpdate() &&
		native.Reprepare != nil && native.Finalizer == nil && native.Resources == nil && native.ObserveAssigned == nil &&
		!native.RequireInlineCompositeRaw && len(b.entries) == 0
	charge := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(cowNativeCommandWALRequest{}))) + 3*memtable.COWAllocationCharge(uint64(unsafe.Sizeof([2]uintptr{})))
	if bridge != nil {
		charge += memtable.COWAllocationCharge(bridge.NativeCommandWALCompletionBytes())
	}
	completionLease, completionErr := db.cow.budget.AcquireExternalValue(charge)
	if completionErr != nil {
		return result, completionErr
	}
	r := cowNativeCommandWALRequestPool.Get().(*cowNativeCommandWALRequest)
	r.batch = b
	r.backend = backend
	r.native = native
	r.intent = intent
	r.owner = owner
	r.bridge = bridge
	r.durable = effectiveDurable
	cancelUnconsumedSpare := func() {
		if b.cowState != nil && b.cowState.native != nil {
			b.cowState.native.barrierSpareSlot = nil
		}
		if r.barrierSpare.Valid() {
			spare := r.barrierSpare
			r.barrierSpare = rootpublication.AcceptedTicket{}
			if cancelErr := spare.CancelAccepted(); cancelErr != nil {
				db.reportError(cancelErr)
				err = joinCOWCleanupError(err, cancelErr)
			}
		}
	}
	defer func() {
		cancelUnconsumedSpare()
		if r.completion != nil {
			r.completion.ReleaseNativeCommandWAL()
		}
		regFn, appFn := r.registerFn, r.appendFn
		*r = cowNativeCommandWALRequest{registerFn: regFn, appendFn: appFn}
		cowNativeCommandWALRequestPool.Put(r)
		r = nil
		completionLease.Close()
	}()
	if bridge != nil {
		r.completion, err = bridge.PrepareNativeCommandWAL(intent.PayloadBytes(), effectiveDurable)
		if err != nil {
			return result, err
		}
		if effectiveDurable {
			if _, ok := r.completion.(backenddb.NativeCommandWALSpareCompletion); ok {
				b.cowState.native.barrierSpareSlot = &r.barrierSpare
			}
		}
	}
	intent.PrecomputePayloadCRC()
	err = b.WriteAfterCommandWALAppendWithPreparedRevision(effectiveDurable, r.registerFn)
	cancelUnconsumedSpare()
	if r.completion != nil {
		if err == nil && effectiveDurable && native.BeforeDurableWait != nil {
			fn := native.BeforeDurableWait
			native.BeforeDurableWait = nil
			fn()
		}
		r.result, err = r.completion.CompleteNativeCommandWAL(err)
		r.completion = nil
	}
	b.CompleteCOWAcknowledgement(owner, effectiveDurable, err)
	receipt := b.COWReceipt()
	result.AssignedLSN, result.LogicalSequence = receipt.AssignedLSN, receipt.LogicalSeq
	result.Assigned, result.Uncertain, result.LogicalInstalled = receipt.Assigned, receipt.Uncertain, receipt.LogicalInstalled
	result.WALCompleted, result.WALStable = receipt.WALCompleted, receipt.WALStable
	result.OnlyPointConflict = receipt.OnlyPointConflict
	result.Journal = backend.CompleteNativeJournalCompletion(result.Journal, result, r.result)
	if err == nil {
		backend.ObserveNativeInstalledForTest(intent, result)
	}
	if err == nil && intent.RequestsExactSeal() {
		err = db.checkpointCOWPressure(context.Background(), nil) // all producer/raw/teardown progress gates have ended
		if err == nil {
			result.Seal = intent.ExactSealedReceipt()
			err = result.Seal.Wait(context.Background())
		}
	}
	return result, err
}

// All escaping callback carriers and the public registration are admitted from
// the original native budget before assignment, and scrubbed only after ACK.
type cowNativeCommandWALRequest struct {
	batch        *Batch
	backend      *backenddb.DB
	native       *backenddb.NativePreparedPublication
	intent       *backenddb.CommandWALIntent
	owner        *transactionowner.Owner
	bridge       backenddb.NativeCommandWALCompletionBridge
	completion   backenddb.NativeCommandWALCompletion
	result       backenddb.NativeCommandWALCompletionResult
	barrierSpare rootpublication.AcceptedTicket
	durable      bool
	registerFn   func() error
	appendFn     func(bool) (uint64, error)
}

var cowNativeCommandWALRequestPool = sync.Pool{
	New: func() any {
		r := new(cowNativeCommandWALRequest)
		r.registerFn = r.register
		r.appendFn = r.append
		return r
	},
}

func noopCOWPrepare() error {
	return nil
}

func (r *cowNativeCommandWALRequest) register() error {
	if r.batch != nil && r.batch.cowState != nil && r.batch.cowState.native != nil {
		r.batch.cowState.native.barrierSpareSlot = nil
	}
	spare := r.barrierSpare
	r.barrierSpare = rootpublication.AcceptedTicket{}
	if r.bridge == nil {
		if spare.Valid() {
			if cancelErr := spare.CancelAccepted(); cancelErr != nil {
				return cancelErr
			}
		}
		_, err := r.append(r.durable)
		return err
	}
	// Pre-prepare native-only COW publication while c.writerMu is held, before
	// acquiring the public/raw command-WAL publication gates so the group-commit
	// leader can capture and launch fdatasync without stalling behind
	// COWWriter.Prepare / txnhistory validation.
	if r.batch != nil && len(r.batch.entries) == 0 && !durabilitycut.Enabled() {
		if err := r.batch.PrepareExternalCommandWALPublication(); err != nil {
			if spare.Valid() {
				if cancelErr := spare.CancelAccepted(); cancelErr != nil {
					return joinCOWCleanupError(err, cancelErr)
				}
			}
			return err
		}
	}
	if spare.Valid() {
		if spareReg, ok := r.completion.(backenddb.NativeCommandWALSpareCompletion); ok {
			return spareReg.RegisterNativeCommandWALWithSpare(r.appendFn, spare)
		}
		if cancelErr := spare.CancelAccepted(); cancelErr != nil {
			return cancelErr
		}
	}
	return r.completion.RegisterNativeCommandWAL(r.appendFn)
}
func emptyCOWBatchReplay(func(batch.Entry) error) error {
	return nil
}

func (r *cowNativeCommandWALRequest) append(sync bool) (uint64, error) {
	b, backend, native, intent, owner := r.batch, r.backend, r.native, r.intent, r.owner

	if err := b.AcquireCOWAppendGuard(owner); err != nil {
		return intent.AssignedLSN(), err
	}
	guard := b.COWAppendGuard()
	var replay func(func(batch.Entry) error) error
	prepare := b.PrepareExternalCommandWALPublication
	if len(b.entries) == 0 {
		replay = emptyCOWBatchReplay
		if b.cowState != nil && b.cowState.prepared != nil {
			prepare = noopCOWPrepare
		}
	} else {
		replay = b.Replay
	}
	if err := backend.FinalizeNativeRawUnderGuard(guard, intent, prepare, b.finalizeCOWPublication, replay, len(b.entries)); err != nil {
		return intent.AssignedLSN(), err
	}
	if err := b.cowState.accepted.BindPreassignedCustody(b.cowState.native); err != nil {
		return intent.AssignedLSN(), err
	}
	var assigned backenddb.CommandWALLSNRange
	var appendErr error
	if r.bridge != nil {
		// The coordinator chooses the captured frame class; physical durability
		// completes only after this same cut is installed and its gates release.
		assigned, appendErr = guard.AppendNativeDurablePrefixParticipant(intent, sync)
	} else {
		assigned, appendErr = guard.AppendWithAssignedRange(intent, sync)
	}
	lsn := assigned.Last
	receiptErr := b.recordCOWAppendRange(owner, assigned, appendErr, r.bridge == nil && sync)
	if appendErr != nil {
		return lsn, appendErr
	}
	if receiptErr != nil {
		return lsn, receiptErr
	}
	if lsn == 0 {
		return 0, backenddb.ErrCommandWALRejected
	}
	if observe := native.ObserveAssigned; observe != nil {
		native.ObserveAssigned = nil
		if err := observe(lsn); err != nil {
			return lsn, err // SAME original assigned ticket retains/poisons custody.
		}
	}
	if native.Finalizer != nil {
		finalized, err := backend.FinalizeNativeUnderGuard(guard, intent, native)
		if err != nil {
			b.cowState.native.failedResult = finalized
			return intent.AssignedLSN(), err
		}
		cut := b.cowState.prepared.cut
		if cut.next.semanticRootSet != nil {
			// Its original complete-version edge ends only after the admitted sparse
			// plan owns all replacement resources. Opening still retains the old cut.
			record := cut.next.semanticRootSet.Release()
			b.db.cow.semanticMu.Lock()
			b.db.cow.enqueueSemanticLocked(record)
			b.db.cow.semanticMu.Unlock()
			b.db.cow.wakeSemanticCleanup()
		}
		cut.next.semanticRootSet = finalized.State
		native.Projections = finalized.Projections
	}
	return lsn, nil
}
