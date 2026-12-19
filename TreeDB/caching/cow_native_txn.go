package caching

import (
	"context"
	"errors"
	"sync"
	"time"
	"unsafe"

	"github.com/snissn/gomap/TreeDB/batch"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
	"github.com/snissn/gomap/TreeDB/internal/txnhistory"
)

// nativeConditionalTxn adapts only method names; its sole opening owner is P1.
// inlineBatch and inlineSnap embed the deferred cowBatchOwner and internal
// Snapshot so native-only transactions do not heap-allocate separate batch or
// snapshot handles per transaction.
type nativeConditionalTxn struct {
	ConditionalTxn
	inlineBatch  cowBatchOwner
	inlineSnap   boundedCachingSnapshot
	nativeClosed bool
}

var nativeConditionalTxnPool = sync.Pool{
	New: func() any {
		return new(nativeConditionalTxn)
	},
}

// BeginNativeConditionalTxn uses the original P1 opening Snapshot, sequence,
// read/write validation and batch. It creates no second capture or journal.
func (db *DB) BeginNativeConditionalTxn() (backenddb.NativeConditionalTxn, error) {
	if err := db.PrepareNativeProducer(); err != nil {
		return nil, err
	}
	return db.BeginPreparedNativeConditionalTxn()
}

// BeginPreparedNativeConditionalTxn opens the same original transaction after
// outer producer preparation, without checkpointing under consumer locks.
func (db *DB) BeginPreparedNativeConditionalTxn() (backenddb.NativeConditionalTxn, error) {
	if db == nil || db.cow == nil {
		return nil, ErrCOWUnsupported
	}
	extraCharge := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(nativeConditionalTxn{}) - unsafe.Sizeof(cowBatchOwner{}) - unsafe.Sizeof(boundedCachingSnapshot{})))
	tx := nativeConditionalTxnPool.Get().(*nativeConditionalTxn)
	// A pressure checkpoint can briefly fence the backend basis. Join that
	// active wait before admitting this transaction's opening cut.
	if err := db.initOwnedCOWTxnWithOptions(&tx.ConditionalTxn, db.cow.txnOwner, false, true, nil, extraCharge, true, &tx.inlineBatch, &tx.inlineSnap); err != nil {
		*tx = nativeConditionalTxn{}
		nativeConditionalTxnPool.Put(tx)
		return nil, err
	}
	return tx, nil
}

// A successful drain cannot reclaim unchanged owners retained by a reader.
// Keep current finite accounting, construction and physical/logical identity;
// historical high water is not outstanding debt or new maintenance work.
type cowNativePressureState struct {
	stats      memtable.COWStats
	logicalSeq uint64
	semantic   backenddb.NativeSemanticProducerPressure
	basis      backenddb.StateToken
}

// nativeConstructionUnderPressure applies the original three-quarter policy
// to the capacity remaining after the SAME inventory's shared build workspace.
// Subtraction preserves upward rounding and avoids overflow near MaxUint64.
// Invalid metadata requests maintenance; it never grants construction credit.
func nativeConstructionUnderPressure(total, fixed, limit uint64) bool {
	if fixed >= limit || total < fixed {
		return true
	}
	remaining := limit - fixed
	return total-fixed >= remaining-remaining/4
}

func (s cowNativePressureState) retiredUsed() (uint64, bool) {
	used := s.stats.HistoryBytes + s.stats.ReservedBytes
	if used < s.stats.HistoryBytes {
		return 0, false
	}
	total := used + s.stats.DeferredBytes
	if total < used {
		return 0, false
	}
	return total, true
}

func (s cowNativePressureState) totalSoftPressure(limits memtable.COWLimits) bool {
	if limits.MaxTotalBytes > 0 && s.stats.TotalBytes >= limits.MaxTotalBytes-limits.MaxTotalBytes/4 {
		return true
	}
	if limits.MaxRetiredBytes > 0 {
		used, ok := s.retiredUsed()
		if !ok || used >= limits.MaxRetiredBytes-limits.MaxRetiredBytes/4 {
			return true
		}
	}
	return false
}

func (s cowNativePressureState) totalHardPressure(limits memtable.COWLimits) bool {
	if limits.MaxTotalBytes > 0 && s.stats.TotalBytes >= limits.MaxTotalBytes-limits.MaxTotalBytes/8 {
		return true
	}
	if limits.MaxRetiredBytes > 0 {
		used, ok := s.retiredUsed()
		if !ok || used >= limits.MaxRetiredBytes-limits.MaxRetiredBytes/8 {
			return true
		}
	}
	return false
}

func (s cowNativePressureState) reservationSoftPressure(limits memtable.COWLimits) bool {
	return s.stats.ReservedBytes >= limits.MaxInFlightBytes-limits.MaxInFlightBytes/4
}

func (s cowNativePressureState) reservationHardPressure(limits memtable.COWLimits) bool {
	return s.stats.ReservedBytes >= limits.MaxInFlightBytes-limits.MaxInFlightBytes/8
}

func (s cowNativePressureState) softBytesPressure(limits memtable.COWLimits) bool {
	return s.reservationSoftPressure(limits) || s.totalSoftPressure(limits)
}

func (s cowNativePressureState) hardBytesPressure(limits memtable.COWLimits) bool {
	return s.reservationHardPressure(limits) || s.totalHardPressure(limits)
}

func (s cowNativePressureState) nonReservationPressure(limits memtable.COWLimits) bool {
	p := s.semantic
	sourcesWatermark := limits.MaxSources - limits.MaxSources/8
	generationsWatermark := limits.MaxGenerations - limits.MaxGenerations/8
	return p.GenerationUnderPressure ||
		s.stats.Sources >= sourcesWatermark || s.stats.Generations >= generationsWatermark ||
		(p.ConstructionBytes != 0 &&
			(nativeConstructionUnderPressure(p.ConstructionBytes, p.FixedConstructionBytes, p.MaxInFlightBytes) ||
				nativeConstructionUnderPressure(p.ConstructionBytes, p.FixedConstructionBytes, p.MaxTotalBytes) ||
				p.Sources >= p.MaxSources))
}

func (s cowNativePressureState) underPressure(limits memtable.COWLimits) bool {
	return s.softBytesPressure(limits) || s.nonReservationPressure(limits)
}

func (c *cowCache) nativeProducerPressureState() (state cowNativePressureState, err error) {
	// Retain the existing cut, including its exact basis and semantic state, by
	// incrementing its original edge under cutMu. No capture wrapper, receipt,
	// new Snapshot, iterator, or participant callback is created under the latch.
	cut := c.retainCut()
	if cut == nil {
		return state, backenddb.ErrClosed
	}
	state.logicalSeq = cut.logicalSeq
	if observer, ok := cut.semanticRootSet.(backenddb.NativeSemanticProducerPressureState); ok {
		state.semantic, err = observer.NativeProducerPressure(cut.basis.snapshot)
		if err == nil && (state.semantic.GenerationUnderPressure || state.semantic.ConstructionBytes != 0) {
			var valid bool
			state.basis, valid = cut.basis.snapshot.StateToken()
			if !valid {
				err = backenddb.ErrClosed
			}
		}
	}
	// The same cut keeps all borrowed scan inputs alive. End that edge before
	// returning, including on scan failure, so checkpoint/cleanup cannot wait on
	// the producer's observation. Drain and error propagation are off all gates.
	err = joinCOWCleanupError(err, c.releaseCut(cut))
	state.stats = c.budget.Stats()
	state.stats.PeakBytes = 0
	return state, err
}

func (s cowNativePressureState) observation(limits memtable.COWLimits) backenddb.NativeProducerObservation {
	return backenddb.NativeProducerObservation{
		LogicalSequence: s.logicalSeq, Basis: s.basis, Semantic: s.semantic,
		TotalBytes: s.stats.TotalBytes, HistoryBytes: s.stats.HistoryBytes,
		ReservedBytes: s.stats.ReservedBytes, DeferredBytes: s.stats.DeferredBytes,
		Sources: s.stats.Sources, Generations: s.stats.Generations,
		UnderPressure: s.underPressure(limits),
	}
}

// ObserveNativeProducer releases its borrowed cut before returning this scalar
// identity. In particular it does not wait for nativePressureMu, checkpoint or
// semantic cleanup while its caller holds a consumer mutation gate.
func (db *DB) ObserveNativeProducer() (backenddb.NativeProducerObservation, error) {
	if db == nil || db.cow == nil {
		return backenddb.NativeProducerObservation{}, ErrCOWUnsupported
	}
	state, err := db.cow.nativeProducerPressureState()
	if err != nil {
		return backenddb.NativeProducerObservation{}, err
	}
	return state.observation(db.cow.budget.Limits()), nil
}

// PrepareNativeProducer joins at most one original captured-prefix drain (or
// full checkpoint) before consumer locks, captures or private preparation. It
// reserves no future capacity.
func (db *DB) PrepareNativeProducer() error {
	_, err := db.PrepareNativeProducerObservation()
	return err
}

// PrepareNativeProducerObservation preserves the original preparation algorithm
// and returns the observation at its successful exit, after any original drain.
func (db *DB) PrepareNativeProducerObservation() (backenddb.NativeProducerObservation, error) {
	return db.prepareNativeProducerObservation(nil)
}

func (db *DB) PrepareNativeProjectedGeneration(pressure backenddb.NativeProjectedGenerationPressure) error {
	if db == nil || db.cow == nil {
		return ErrCOWUnsupported
	}
	if pressure.Refusal == nil {
		return backenddb.ErrNativeSemanticUnsupported
	}
	started := time.Now()
	db.cow.nativeProjectedRefusals.Add(1)
	_, err := db.prepareNativeProducerObservation(&pressure)
	db.cow.nativeProjectedReliefNs.Add(uint64(time.Since(started)))
	return err
}

func (c *cowCache) nativeProjectedGenerationNeedsRollover(pressure backenddb.NativeProjectedGenerationPressure) (bool, error) {
	cut := c.retainCut()
	if cut == nil {
		return false, backenddb.ErrClosed
	}
	needsRollover := nativeProjectedGenerationNeedsRollover(cut, pressure)
	return needsRollover, c.releaseCut(cut)
}

func nativeProjectedGenerationNeedsRollover(cut *cowReadCut, pressure backenddb.NativeProjectedGenerationPressure) bool {
	if cut == nil {
		return false
	}
	observer, ok := cut.semanticRootSet.(backenddb.NativeProjectedGenerationState)
	return ok && observer.NativeProjectedGenerationNeedsRollover(pressure)
}

func (db *DB) signalNativeReservationFlush(observed cowNativePressureState, limits memtable.COWLimits) {
	if db == nil || db.cow == nil {
		return
	}
	c := db.cow
	if observed.totalSoftPressure(limits) || c.reservationDrainFloor.Load() == 0 || observed.stats.ReservedBytes >= c.reservationDrainFloor.Load() {
		select {
		case db.nativeReservationFlushCh <- struct{}{}:
		default:
		}
	}
}

func (db *DB) prepareNativeProducerObservation(projected *backenddb.NativeProjectedGenerationPressure) (backenddb.NativeProducerObservation, error) {
	if db == nil || db.cow == nil {
		return backenddb.NativeProducerObservation{}, ErrCOWUnsupported
	}
	db.beginForegroundWrite()
	defer db.endForegroundWrite()
	c := db.cow
	limits := c.budget.Limits()
	if projected == nil {
		observed, err := c.nativeProducerPressureState()
		if err != nil {
			return backenddb.NativeProducerObservation{}, err
		}
		if !observed.underPressure(limits) {
			if c.reservationDrainFloor.Load() != 0 {
				c.reservationDrainFloor.Store(0)
			}
			return observed.observation(limits), nil
		}
		// When an asynchronous COW pressure drain worker is running (command-WAL
		// size-maintenance worker or NoWAL COW pressure drain worker), soft
		// byte pressure (3/4..7/8 of MaxInFlightBytes, MaxTotalBytes, or
		// MaxRetiredBytes) still leaves headroom for concurrent writers while
		// the background worker seals and retires the captured prefix.
		// Reservation-only soft pressure remains gated by reservationDrainFloor
		// hysteresis. Hard byte pressure (>=7/8) and non-reservation pressure
		// retain synchronous foreground reclamation.
		if db.nativePressureDrainEnabled() &&
			!observed.nonReservationPressure(limits) && !observed.hardBytesPressure(limits) {
			db.signalNativeReservationFlush(observed, limits)
			return observed.observation(limits), nil
		}
	}
	// A cleanup/Finish callback cannot join its own original worker frontier.
	if err := db.ownedCloseGuard.CheckClose(); err != nil {
		return backenddb.NativeProducerObservation{}, err
	}
	// No consumer gate or opening is held while waiting for the original drain.
	c.nativePressureMu.Lock()
	defer c.nativePressureMu.Unlock()
	if projected != nil {
		// The abandoned preparation queued its original refunds before the
		// caller released its producer gate. Join them before testing relief.
		if err := db.joinSemanticCleanupFrontier(); err != nil {
			return backenddb.NativeProducerObservation{}, err
		}
		needsRollover, err := c.nativeProjectedGenerationNeedsRollover(*projected)
		if err != nil || !needsRollover {
			return backenddb.NativeProducerObservation{}, err
		}
	}
	before, err := c.nativeProducerPressureState()
	if err != nil {
		return backenddb.NativeProducerObservation{}, err
	}
	if projected == nil && !before.underPressure(limits) {
		return before.observation(limits), nil
	}
	if projected == nil && db.nativePressureDrainEnabled() &&
		!before.nonReservationPressure(limits) && !before.hardBytesPressure(limits) {
		c.nativePressureRemembered = false
		db.signalNativeReservationFlush(before, limits)
		return before.observation(limits), nil
	}
	if projected == nil && c.nativePressureRemembered && c.nativePressureState == before {
		return before.observation(limits), nil
	}
	c.nativePressureRemembered = false
	if db.nativePressureDrainEnabled() {
		// A full active generation can be captured without waiting for its
		// physical seal. The captured roots and held readers keep their real
		// charges. All other pressure, including a full parent budget after
		// capture, uses the original synchronous reclamation.
		if (projected != nil || before.semantic.GenerationUnderPressure) && before.semantic.ConstructionBytes == 0 {
			remaining := before
			remaining.semantic.GenerationUnderPressure = false
			canDeferReservation := !remaining.nonReservationPressure(limits) && !remaining.hardBytesPressure(limits)
			if !remaining.underPressure(limits) || canDeferReservation {
				rolled, rolloverErr := db.rolloverCOWForFlushProjected(projected)
				if rolloverErr == nil {
					if projected != nil {
						if !rolled {
							return before.observation(limits), nil
						}
						// Any following drain covers shared pressure remaining
						// after this actual captured generation change.
						projected = nil
						// Physical ownership may continue in the original worker. No
						// private preparation/refund is carried into the new attempt.
						if err := db.joinSemanticCleanupFrontier(); err != nil {
							return backenddb.NativeProducerObservation{}, err
						}
					}
					select {
					case db.nativeGenerationFlushCh <- struct{}{}:
					default:
					}
					after, observeErr := c.nativeProducerPressureState()
					if observeErr != nil {
						return backenddb.NativeProducerObservation{}, observeErr
					}
					if !after.underPressure(limits) ||
						(!after.nonReservationPressure(limits) && !after.hardBytesPressure(limits)) {
						return after.observation(limits), nil
					}
				} else if rolloverErr != memtable.ErrCOWCapacity {
					return backenddb.NativeProducerObservation{}, rolloverErr
				}
			}
		}
		err = db.materializeCOWPrefixProjected(context.Background(), false, nil, cowSynchronousPressureMaterialization, projected, false)
	} else {
		err = db.checkpointCOWPressure(context.Background(), projected)
	}
	if err != nil {
		return backenddb.NativeProducerObservation{}, err
	}
	// Join the actual refunds on the original worker, before consumer locks.
	if err := db.joinSemanticCleanupFrontier(); err != nil {
		return backenddb.NativeProducerObservation{}, err
	}
	after, err := c.nativeProducerPressureState()
	if err != nil {
		return backenddb.NativeProducerObservation{}, err
	}
	// A concurrently published suffix is not remembered as covered by this drain.
	if after.logicalSeq == before.logicalSeq {
		c.nativePressureState = after
		c.nativePressureRemembered = true
	}
	return after.observation(limits), nil
}

// COWPressureDrainEnabled reports whether the asynchronous COW generation and
// soft-reservation pressure drain path is active on this cached DB.
func (db *DB) COWPressureDrainEnabled() bool {
	return db.nativePressureDrainEnabled()
}

// JoinNativeSemanticCleanup waits for the existing cache worker's fixed
// cleanup frontier so already-queued semantic refunds settle before retrying
// producer capacity relief. It does not add a worker, force maintenance, or
// release retained read cuts.
func (db *DB) JoinNativeSemanticCleanup() error {
	if db == nil {
		return backenddb.ErrClosed
	}
	if db.cow == nil {
		return ErrCOWUnsupported
	}
	// A Finish/cleanup callback must never wait for its own original worker.
	if err := db.ownedCloseGuard.CheckClose(); err != nil {
		return err
	}
	return db.joinSemanticCleanupFrontier()
}

// nativePressureDrainEnabled reports whether an asynchronous background worker
// is running to drain COW generation and soft-reservation pressure.
//
// In external command-WAL modes, this requires a real running size-maintenance
// worker: its original captured threshold, external total-byte hook, cutover
// hook and deferred cleanup authority must all exist. Merely reconfiguring the
// notification atomic cannot turn an interval-only worker into size
// maintenance. This is a soft asynchronous cleanup capability, not a hard
// bound on journal bytes.
//
// In NoWAL COW modes (!db.externalCommandWAL), there are no command-WAL
// segments to bound or clean up, so the dedicated COW pressure drain worker
// (StartCOWPressureDrain) enables asynchronous generation and soft-reservation
// drainage.
func (db *DB) nativePressureDrainEnabled() bool {
	if db == nil {
		return false
	}
	if !db.externalCommandWAL {
		return db.cow != nil && db.cowPressureDrainOn.Load()
	}
	return db.autoCheckpointOn.Load() &&
		db.autoCheckpointWorkerMaxWALBytes.Load() > 0 &&
		db.loadAutoCheckpointBytesHook() != nil &&
		db.loadCommandWALCheckpointCutoverHook() != nil &&
		db.defersAutomaticCommandWALCleanup()
}

func (tx *nativeConditionalTxn) State() backenddb.NativeSemanticState {
	if tx == nil || tx.nativeClosed || tx.closed || tx.snap == nil {
		return nil
	}
	return tx.snap.NativeSemanticState()
}
func (tx *nativeConditionalTxn) Snapshot() *backenddb.Snapshot {
	if tx == nil || tx.nativeClosed || tx.closed || tx.snap == nil || tx.snap.cowCut == nil {
		return nil
	}
	return tx.snap.cowCut.basis.snapshot
}
func (tx *nativeConditionalTxn) LogicalSequence() uint64 {
	if tx == nil || tx.nativeClosed || tx.closed {
		return 0
	}
	return tx.startSeq
}
func (tx *nativeConditionalTxn) AdmitNativeBytes(bytes uint64) (backenddb.NativeAllocationReceipt, error) {
	if tx == nil || tx.nativeClosed {
		return nil, backenddb.ErrConditionalTxnClosed
	}
	if err := tx.ensureOpen(); err != nil {
		return nil, err
	}
	return tx.db.cow.budget.AdmitNativeBytes(bytes)
}
func (tx *nativeConditionalTxn) NativeAllocator() backenddb.NativeSemanticAllocator {
	if tx == nil || tx.nativeClosed || tx.closed || tx.db == nil {
		return nil
	}
	return tx.db.cow.budget
}
func (tx *nativeConditionalTxn) NativeMaintenanceAllocator() backenddb.NativeSemanticAllocator {
	if tx == nil || tx.nativeClosed || tx.closed || tx.db == nil {
		return nil
	}
	return tx.db.cow.maintenance
}

// CheckNativeRetryCatalog proves continuity through this new opening and up
// to the current accepted cut. The new opening owns its own commit check.
func (tx *nativeConditionalTxn) CheckNativeRetryCatalog(start uint64, name []byte) error {
	if tx == nil || tx.nativeClosed {
		return backenddb.ErrConditionalTxnClosed
	}
	if err := tx.ensureOpen(); err != nil {
		return err
	}
	if err := tx.db.beginDirectWrite(); err != nil {
		return err
	}
	defer tx.db.writeMu.RUnlock()
	c := tx.db.cow
	c.writerMu.Lock()
	defer c.writerMu.Unlock()
	if c.journal == nil || start > tx.startSeq || c.journal.Check(start) != nil ||
		c.journal.PointChangedIn(start, txnhistory.Namespace{Kind: txnhistory.CatalogNamespace}, name) {
		return backenddb.ErrConcurrentModification
	}
	return nil
}

func (tx *nativeConditionalTxn) CommitNative(native *backenddb.NativePreparedPublication, intent *backenddb.CommandWALIntent, sync bool) (result backenddb.NativePublicationResult, err error) {
	if tx == nil || tx.nativeClosed {
		return result, backenddb.ErrConditionalTxnClosed
	}
	if err = tx.ensureOpen(); err != nil {
		return result, err
	}
	tx.db.beginForegroundWrite()
	defer tx.db.endForegroundWrite()
	defer func() {
		tx.db.observeConditionalTxnCommit(len(tx.reads), err)
		// Queue private native edges/custody before withdrawing the ORIGINAL
		// transaction opening, even when it differs from the attach-time cut.
		releaseErr := tx.batch.releaseNativePublication()
		if releaseErr != nil && native != nil {
			var refusal *memtable.COWProjectedGenerationRefusal
			if result.Journal.Selected() || native.ObservePointConflict != 0 || errors.As(err, &refusal) {
				err = joinCOWCleanupError(err, releaseErr)
			}
		}
		err = joinCOWCleanupError(err, tx.Close())
		if err != nil {
			result.Journal = result.Journal.WithoutSuccess()
		}
	}()
	// The consumer cannot replace the original opening sequence/cut. Reprepare
	// changes the physical preparation basis only AFTER original dependencies pass.
	if native == nil || native.StartSequence != tx.startSeq || native.Basis != tx.State() {
		return result, ErrCOWUnsupported
	}
	return tx.db.writeNativePublication(tx.batch, native, intent, sync)
}

// Close detaches the original facade/core aliases before the independent
// containing-allocation receipt is refunded. Repeated observation is harmless.
func (tx *nativeConditionalTxn) Close() error {
	if tx == nil || tx.nativeClosed {
		return nil
	}
	tx.nativeClosed = true
	// Enqueue native private edges before the original opening cut ends.
	var releaseErr error
	if tx.batch != nil {
		releaseErr = tx.batch.releaseNativePublication()
	}
	return joinCOWCleanupError(tx.ConditionalTxn.Close(), releaseErr)
}

// ReleaseNativeConditionalTxn closes tx (if not already closed) and returns
// its zeroed storage to the internal pool. Callers MUST guarantee no reference
// to tx survives this call (including no subsequent Close).
func (tx *nativeConditionalTxn) ReleaseNativeConditionalTxn() error {
	if tx == nil {
		return nil
	}
	err := tx.Close()
	if tx.closed && tx.nativeClosed && tx.batch == nil && tx.snap == nil && tx.cow == nil {
		*tx = nativeConditionalTxn{}
		nativeConditionalTxnPool.Put(tx)
	}
	return err
}

func (tx *nativeConditionalTxn) NativeRawEntries() []batch.Entry {
	if tx == nil || tx.nativeClosed || tx.closed {
		return nil
	}
	return tx.batch.EntriesForTxn()
}
