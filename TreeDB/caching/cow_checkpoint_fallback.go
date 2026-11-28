package caching

import (
	"context"
	"fmt"
	"os"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
)

// RefreshCOWCommandWALCheckpointFallback converges recovery slots through the
// same complete-cut physical build and exact Snapshot handoff as a checkpoint.
// It never grants the ordinary backend publisher cache-owner authority.
func (db *DB) RefreshCOWCommandWALCheckpointFallback() error {
	if db == nil || db.cow == nil {
		return ErrCOWUnsupported
	}
	return db.runWithBackendMaintenanceOptions(backendMaintenanceOptions{
		skipCheckpoint: true, cowCheckpointFallback: true,
	}, nil)
}

// refreshCOWAutomaticCheckpointFallback runs under the original checkpoint or
// physical maintenance's flushMu, with post-frontier writers still admitted.
// Only the original applied basis's captured T may
// be republished: mutable suffixes remain outside frozen coverage and are
// preserved by the same accepted Snapshot handoff as the first publication.
// If a newer suffix already rolled over, leave it for the next checkpoint.
func (db *DB) refreshCOWAutomaticCheckpointFallback(ctx context.Context, through rootpublication.SealedPrefix) (retErr error) {
	c := db.cow
	cut := c.retainCut()
	defer func() { retErr = joinCOWCleanupError(retErr, c.releaseCut(cut)) }()
	if cut == nil || c.prefix == nil {
		return backenddb.ErrClosed
	}
	basis, live := cut.basis.snapshot.StateToken()
	if !live {
		return backenddb.ErrClosed
	}
	if through.CanonicalLSN == 0 || len(cut.frozen) != 0 ||
		cut.basis.logicalSeq != through.LogicalSequence || basis.AppliedCommandLSN != through.CanonicalLSN ||
		cut.frozenLogicalSeq != through.LogicalSequence || cut.frozenCommandLSN != through.CanonicalLSN {
		return nil
	}
	backend, ok := db.backend.(interface {
		CommandWALCheckpointFallbackNeedsRefresh(backenddb.StateToken) (bool, error)
	})
	if !ok {
		return ErrCOWUnsupported
	}
	needed, err := backend.CommandWALCheckpointFallbackNeedsRefresh(basis)
	if err != nil || !needed {
		return err
	}
	// Physical completion may precede the original accepted custody's release.
	// Join that same T before capturing an empty accepted cut for convergence.
	if err = c.prefix.WaitAccepted(ctx, through); err != nil {
		return err
	}
	if c.prefix.LogicalFrontiers().S != through {
		return nil
	}
	// WaitAccepted can return immediately for an already accepted prefix even
	// after this optional slice expired. Do not start another physical build in
	// that case. Once begun, native I/O and accepted custody must finish under
	// the original owner; this remains a cooperative, not a syscall deadline.
	if err = ctx.Err(); err != nil {
		return err
	}
	err = db.flushCOWFrozenCutForFallback(true, nil, cut, true)
	cut = nil // the existing flush owner consumed this exact retained cut
	if err != nil {
		return err
	}
	// Writers can replace the current cut throughout this pass. Retain the
	// installed basis before inspecting it, just as for the opening predicate.
	cut = c.retainCut()
	if cut == nil {
		return backenddb.ErrClosed
	}
	basis, live = cut.basis.snapshot.StateToken()
	if !live {
		return backenddb.ErrClosed
	}
	needed, err = backend.CommandWALCheckpointFallbackNeedsRefresh(basis)
	if err != nil {
		return err
	}
	if needed || basis.AppliedCommandLSN != through.CanonicalLSN || cut.basis.logicalSeq != through.LogicalSequence {
		return backenddb.ErrRootPublicationBasisMismatch
	}
	return nil
}

// Called only under maintenance admission and flushMu, after admitted writers
// and the previous accepted handoff drain. No generic post-maintenance capture
// follows: the build itself preadmits and binds its exact successor Snapshot.
func (db *DB) refreshCOWCheckpointFallback() (retErr error) {
	c := db.cow
	backend, ok := db.backend.(interface {
		CommandWALCheckpointFallbackNeedsRefresh(backenddb.StateToken) (bool, error)
	})
	if !ok {
		return ErrCOWUnsupported
	}
	cut := c.retainCut()
	defer func() { retErr = joinCOWCleanupError(retErr, c.releaseCut(cut)) }()
	if cut == nil || c.prefix == nil {
		return backenddb.ErrClosed
	}
	basis, live := cut.basis.snapshot.StateToken()
	if !live {
		return backenddb.ErrClosed
	}
	needed, err := backend.CommandWALCheckpointFallbackNeedsRefresh(basis)
	if err != nil {
		return err
	}
	// An automatic pass may install this exact basis after the preceding
	// explicit checkpoint joined its own endpoint. The backend predicate has
	// completed physical sealing and released its publication gates; join the
	// original accepted custody before comparing the two completion frontiers.
	// flushMu keeps direct Close from detaching the original prefix meanwhile.
	through := rootpublication.SealedPrefix{LogicalSequence: cut.basis.logicalSeq, CanonicalLSN: basis.AppliedCommandLSN}
	if err = c.prefix.WaitAccepted(context.Background(), through); err != nil {
		return err
	}
	frontiers := c.prefix.LogicalFrontiers()
	if cut.logicalSeq == frontiers.V && cut.basis.logicalSeq == frontiers.S.LogicalSequence &&
		cut.visibleCommandLSN >= frontiers.S.CanonicalLSN && cut.visibleCommandLSN < frontiers.C {
		// A delayed durable group may close a root-neutral suffix after the
		// checkpoint captured its finite endpoint. Maintenance has drained all
		// admitted writers; prove that exact suffix under the original writer
		// exclusion rather than rewriting this immutable cut's command identity.
		c.writerMu.Lock()
		_, proofErr := c.prefix.MarkAcceptedRootNeutralBoundary(rootpublication.SealedPrefix{LogicalSequence: cut.logicalSeq, CanonicalLSN: cut.visibleCommandLSN})
		c.writerMu.Unlock()
		if proofErr != nil {
			return proofErr
		}
		// Optional fallback convergence cannot seal this newer suffix. The next
		// checkpoint (or ordinary recovery) carries its real barrier identity.
		return nil
	}
	if cut.logicalSeq != frontiers.V || cut.visibleCommandLSN != frontiers.C || cut.basis.logicalSeq != frontiers.S.LogicalSequence || cut.logicalSeq < frontiers.S.LogicalSequence || cut.visibleCommandLSN < frontiers.S.CanonicalLSN {
		return fmt.Errorf("%w: fallback cut logical=%d canonical=%d basis=%d frontiers=%+v", backenddb.ErrRootPublicationBasisMismatch, cut.logicalSeq, cut.visibleCommandLSN, cut.basis.logicalSeq, frontiers)
	}
	if !needed {
		return nil
	}
	// A writer admitted after Checkpoint may already own a newer suffix.
	// Optional idle convergence must neither fail that completed boundary nor
	// seal the suffix. Its next explicit checkpoint will carry the coverage.
	if cut.logicalSeq > frontiers.S.LogicalSequence || cut.visibleCommandLSN > frontiers.S.CanonicalLSN {
		return nil
	}
	if len(cut.frozen) != 0 {
		return backenddb.ErrRootPublicationBasisMismatch
	}
	err = db.flushCOWFrozenCutForFallback(true, nil, cut, true)
	cut = nil // the same flush owner consumed the original retained cut
	if err != nil {
		return err
	}
	basis, live = c.cut.basis.snapshot.StateToken()
	if !live {
		return backenddb.ErrClosed
	}
	needed, err = backend.CommandWALCheckpointFallbackNeedsRefresh(basis)
	if err != nil {
		return err
	}
	if needed {
		return backenddb.ErrRootPublicationBasisMismatch
	}
	return nil
}

// cowHasNoUnflushedWritesLocked reports whether the current COW read cut has
// zero unflushed raw or semantic writes relative to its backend basis. Callers
// must hold the maintenance fence (maintenanceActive + flushMu with writeMu
// drained) so no concurrent writer can mutate the cut while this holds.
func (db *DB) cowHasNoUnflushedWritesLocked() bool {
	if db == nil || db.cow == nil {
		return false
	}
	cut := db.cow.retainCut()
	if cut == nil {
		return false
	}
	defer func() { _ = db.cow.releaseCut(cut) }()
	if cut.basis == nil || len(cut.frozen) != 0 || cut.logicalSeq != cut.basis.logicalSeq {
		return false
	}
	for i := range cut.shards {
		if cut.shards[i].Len() > 0 {
			return false
		}
	}
	return true
}

// RunBackendMaintenanceIfCOWIdle executes fn under the COW maintenance writer
// fence only when no unflushed COW memtable writes exist. When concurrent
// writers have appended after Checkpoint(), it returns (false, nil) without
// invoking fn so unprotected value-log GC can never delete segments referenced
// only by unflushed COW memtables.
func (db *DB) RunBackendMaintenanceIfCOWIdle(fn func() error) (ran bool, err error) {
	if db == nil || db.cow == nil {
		return false, ErrCOWUnsupported
	}
	err = db.runWithBackendMaintenanceOptions(backendMaintenanceOptions{skipCheckpoint: true, completeAdmittedCOW: true}, func() error {
		if db.closing.Load() {
			return backenddb.ErrClosed
		}
		if !db.cowHasNoUnflushedWritesLocked() {
			return nil
		}
		ran = true
		if fn != nil {
			return fn()
		}
		return nil
	})
	return ran, err
}

// RefreshCOWNoWALCheckpointFallback converges the alternate durable meta slot
// for NoWAL private-COW stores under the maintenance fence so older durable
// slots no longer retain unreferenced value-log segments after maintenance.
func (db *DB) RefreshCOWNoWALCheckpointFallback() (converged bool, err error) {
	if db == nil || db.cow == nil {
		return false, ErrCOWUnsupported
	}
	if db.externalCommandWAL {
		return true, db.RefreshCOWCommandWALCheckpointFallback()
	}
	db.checkpointMu.Lock()
	for db.checkpointing.Load() || db.maintenanceActive.Load() {
		db.checkpointCond.Wait()
	}
	if db.closing.Load() {
		db.checkpointMu.Unlock()
		return false, backenddb.ErrClosed
	}
	db.maintenanceActive.Store(true)
	db.maintenanceOwnerGID.Store(currentMaintenanceGoroutineID())
	db.checkpointMu.Unlock()
	defer func() {
		db.checkpointMu.Lock()
		db.maintenanceOwnerGID.Store(0)
		db.maintenanceActive.Store(false)
		db.checkpointCond.Broadcast()
		db.checkpointMu.Unlock()
	}()

	db.flushMu.Lock()
	defer db.flushMu.Unlock()
	if db.closing.Load() {
		return false, backenddb.ErrClosed
	}
	db.writeMu.Lock()
	db.writeMu.Unlock()
	if err := db.completeCOWHandoff(); err != nil {
		return false, err
	}
	if db.cow.refreshRequired.Load() {
		return false, backenddb.ErrRecoveryRequired
	}
	cut := db.cow.retainCut()
	if cut == nil {
		return false, backenddb.ErrClosed
	}
	through := rootpublication.SealedPrefix{LogicalSequence: cut.basis.logicalSeq}
	if err := db.cow.releaseCut(cut); err != nil {
		return false, err
	}
	return db.refreshNoWALPrivateCOWLeafPackFallback(context.Background(), through, true)
}

// RotateActiveValueLogLanesIfCOWIdle seals any active data value-log lane whose
// current segment size is at least minActiveBytes under the COW maintenance
// writer fence, and only when the COW memtables are completely empty so no
// unflushed pointers can reference any newly sealed segment.
func (db *DB) RotateActiveValueLogLanesIfCOWIdle(minActiveBytes int64) (rotated int, clean bool, err error) {
	if db == nil || db.cow == nil || !db.splitValueLogEnabled() {
		return 0, false, nil
	}
	err = db.runWithBackendMaintenanceOptions(backendMaintenanceOptions{skipCheckpoint: true, completeAdmittedCOW: true}, func() error {
		if db.closing.Load() {
			return backenddb.ErrClosed
		}
		if !db.cowHasNoUnflushedWritesLocked() {
			return nil
		}
		clean = true
		rotateLaneIfLarge := func(l *lane) error {
			l.vlogMu.Lock()
			defer l.vlogMu.Unlock()
			if l.vlogPath == "" {
				return nil
			}
			if minActiveBytes > 0 {
				var size int64
				if l.vlog != nil {
					size = l.vlog.Size()
				}
				if info, statErr := os.Stat(l.vlogPath); statErr == nil && info.Size() > size {
					size = info.Size()
				}
				if size < minActiveBytes {
					return nil
				}
			}
			if rotErr := db.rotateValueLogMuHeld(l); rotErr != nil {
				return rotErr
			}
			rotated++
			return nil
		}
		for i := range db.lanes {
			if rotErr := rotateLaneIfLarge(&db.lanes[i]); rotErr != nil {
				return rotErr
			}
		}
		for _, l := range db.nativeRootValueLogAppendAuxLanesSnapshot() {
			if rotErr := rotateLaneIfLarge(l); rotErr != nil {
				return rotErr
			}
		}
		return nil
	})
	return rotated, clean, err
}
