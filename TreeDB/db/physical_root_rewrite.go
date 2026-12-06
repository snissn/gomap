package db

import "github.com/snissn/gomap/TreeDB/pager"

const (
	maxPhysicalRootRewriteEntries = 4096
	maxPhysicalRootRetiredEntries = 16384
)

type physicalRootRewriteEntry struct {
	newRootID        uint64
	minBaseCommitSeq uint64
	fromCommitSeq    uint64
}

// applyPhysicalRootRewriteCommit updates the DB's physical-only root rewrite
// certificates at the commit visibility boundary.
//
// Invariant: every entry oldRoot -> {newRoot, minBaseCommitSeq, fromCommitSeq}
// certifies that:
//  1. newRoot is currently live (never retired since the physical rewrite that
//     created it), and
//  2. newRoot is logically identical to the incarnation of oldRoot whose
//     observed baseCommitSeq lies in [minBaseCommitSeq, fromCommitSeq].
//
// Lower bound (minBaseCommitSeq): any commit that retires a page P records
// lastRetiredSeq[P] = commitSeq (or advances physicalRootRetiredFloor on map
// overflow, failing closed for all older baseCommitSeq). If P is later reused
// and physically rewritten, the new certificate's minBaseCommitSeq is strictly
// greater than lastRetiredSeq[P] (and physicalRootRetiredFloor), rejecting any
// domain that observed an earlier retired incarnation of P.
//
// Upper bound (fromCommitSeq): strictly precedes the physical rewrite commit
// that retired oldRoot, rejecting any domain that observes a later reuse of
// oldRoot.
//
// Target retirement: any subsequent commit that retires newRoot immediately
// invalidates all certificates targeting newRoot before newRoot can be
// reclaimed or reused by the freelist allocator.
func (db *DB) applyPhysicalRootRewriteCommit(p *pager.Pager, retired []uint64, relocations map[uint64]uint64, commitSeq uint64) {
	if db == nil || p == nil {
		return
	}
	if len(relocations) == 0 && len(retired) == 0 {
		return
	}
	db.physicalRootRewritesMu.Lock()
	defer db.physicalRootRewritesMu.Unlock()

	if db.physicalRootRewritesPager != p {
		db.physicalRootRewritesPager = p
		db.physicalRootRewrites = nil
		db.physicalRootRewritesByLive = nil
		db.physicalRootRetiredSeq = nil
		db.physicalRootRetiredFloor = 0
		db.physicalRootRewritesActive.Store(false)
	}

	removeOldKeyLocked := func(oldRoot uint64) {
		prev, ok := db.physicalRootRewrites[oldRoot]
		if !ok {
			return
		}
		delete(db.physicalRootRewrites, oldRoot)
		olds := db.physicalRootRewritesByLive[prev.newRootID]
		for i := range olds {
			if olds[i] == oldRoot {
				olds[i] = olds[len(olds)-1]
				olds = olds[:len(olds)-1]
				break
			}
		}
		if len(olds) == 0 {
			delete(db.physicalRootRewritesByLive, prev.newRootID)
		} else {
			db.physicalRootRewritesByLive[prev.newRootID] = olds
		}
	}

	invalidateLiveLocked := func(liveRoot uint64) {
		olds, ok := db.physicalRootRewritesByLive[liveRoot]
		if !ok {
			return
		}
		for _, oldRoot := range olds {
			delete(db.physicalRootRewrites, oldRoot)
		}
		delete(db.physicalRootRewritesByLive, liveRoot)
	}

	recordRetiredLocked := func(pids []uint64) {
		if len(pids) == 0 {
			return
		}
		if db.physicalRootRetiredSeq == nil {
			db.physicalRootRetiredSeq = make(map[uint64]uint64, max(64, len(pids)))
		}
		if len(db.physicalRootRetiredSeq)+len(pids) > maxPhysicalRootRetiredEntries {
			// Advance the fail-closed floor before clearing so any domain whose
			// baseCommitSeq predates this eviction can never match a future
			// certificate built on a reused page ID.
			db.physicalRootRetiredFloor = commitSeq
			db.physicalRootRetiredSeq = make(map[uint64]uint64, max(64, len(pids)))
		}
		for _, pid := range pids {
			if pid != 0 {
				db.physicalRootRetiredSeq[pid] = commitSeq
			}
		}
	}

	if len(relocations) > 0 {
		if db.physicalRootRewrites == nil {
			db.physicalRootRewrites = make(map[uint64]physicalRootRewriteEntry, max(64, len(relocations)))
			db.physicalRootRewritesByLive = make(map[uint64][]uint64, max(64, len(relocations)))
		}
		var fromCommitSeq uint64
		if commitSeq > 0 {
			fromCommitSeq = commitSeq - 1
		}
		newTargets := make(map[uint64]struct{}, len(relocations))
		for oldRoot, newRoot := range relocations {
			if oldRoot == 0 || newRoot == 0 || oldRoot == newRoot {
				continue
			}
			newTargets[newRoot] = struct{}{}
			// Compute the lower bound for oldRoot's current incarnation BEFORE
			// recording this commit's retirements.
			priorRetired := db.physicalRootRetiredFloor
			if seq, ok := db.physicalRootRetiredSeq[oldRoot]; ok && seq > priorRetired {
				priorRetired = seq
			}
			var minBaseCommitSeq uint64
			if priorRetired > 0 {
				minBaseCommitSeq = priorRetired + 1
			}
			// If newRoot was previously a stale source key from an earlier
			// incarnation before page reuse, drop that stale entry.
			removeOldKeyLocked(newRoot)
			// Chain any earlier physical-only sources that targeted oldRoot so
			// they now target newRoot while preserving their original
			// [minBaseCommitSeq, fromCommitSeq] interval.
			if chainedOlds, ok := db.physicalRootRewritesByLive[oldRoot]; ok {
				delete(db.physicalRootRewritesByLive, oldRoot)
				for _, chainedOld := range chainedOlds {
					if chainedOld == newRoot {
						delete(db.physicalRootRewrites, chainedOld)
						continue
					}
					entry := db.physicalRootRewrites[chainedOld]
					entry.newRootID = newRoot
					db.physicalRootRewrites[chainedOld] = entry
					db.physicalRootRewritesByLive[newRoot] = append(db.physicalRootRewritesByLive[newRoot], chainedOld)
				}
			}
			// Record oldRoot -> newRoot for this commit's incarnation.
			removeOldKeyLocked(oldRoot)
			if minBaseCommitSeq <= fromCommitSeq {
				db.physicalRootRewrites[oldRoot] = physicalRootRewriteEntry{
					newRootID:        newRoot,
					minBaseCommitSeq: minBaseCommitSeq,
					fromCommitSeq:    fromCommitSeq,
				}
				db.physicalRootRewritesByLive[newRoot] = append(db.physicalRootRewritesByLive[newRoot], oldRoot)
			}
		}
		for _, pid := range retired {
			if _, isNewTarget := newTargets[pid]; isNewTarget {
				continue
			}
			invalidateLiveLocked(pid)
		}
		recordRetiredLocked(retired)
		if len(db.physicalRootRewrites) > maxPhysicalRootRewriteEntries {
			// Fail closed on overflow: clearing certificates only forces
			// conservative mismatch detection, never false positives.
			db.physicalRootRewrites = nil
			db.physicalRootRewritesByLive = nil
		}
		db.physicalRootRewritesActive.Store(len(db.physicalRootRewrites) > 0)
		return
	}

	if db.physicalRootRewritesActive.Load() {
		for _, pid := range retired {
			invalidateLiveLocked(pid)
		}
		db.physicalRootRewritesActive.Store(len(db.physicalRootRewrites) > 0)
	}
	recordRetiredLocked(retired)
}

// IsPhysicalRootRewrite reports whether newRootID is the currently live
// physical-only replacement for the incarnation of oldRootID observed at
// baseCommitSeq in pager p (with zero intervening logical mutations or page
// retirement/reuse).
func (db *DB) IsPhysicalRootRewrite(p *pager.Pager, oldRootID, baseCommitSeq, newRootID uint64) bool {
	if db == nil || p == nil || oldRootID == 0 || newRootID == 0 {
		return false
	}
	if oldRootID == newRootID {
		return true
	}
	if !db.physicalRootRewritesActive.Load() {
		return false
	}
	db.physicalRootRewritesMu.RLock()
	defer db.physicalRootRewritesMu.RUnlock()
	if db.physicalRootRewritesPager != p || len(db.physicalRootRewrites) == 0 {
		return false
	}
	entry, ok := db.physicalRootRewrites[oldRootID]
	return ok &&
		entry.newRootID == newRootID &&
		baseCommitSeq >= entry.minBaseCommitSeq &&
		baseCommitSeq <= entry.fromCommitSeq
}
