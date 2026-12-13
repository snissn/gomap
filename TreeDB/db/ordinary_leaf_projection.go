package db

import (
	"bytes"
	"context"
	"errors"

	"github.com/snissn/gomap/TreeDB/internal/leafrefscan"
	"github.com/snissn/gomap/TreeDB/internal/valuelog"
	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/page"
)

// The first exact raw census covers only the ordinary DATA user-tree role.
// A single pager-backed system leaf (or single-leaf leaf_vlog system root)
// with only inline, non-descriptor entries proves there are no value-log
// pointers, descriptor attachments, or system/user aliases. All richer root
// sets retain the full closure scanner.
func ordinaryRawRootEligible(idx *indexGen, user, system uint64) bool {
	var nilDB *DB
	ok, _, _ := nilDB.ordinaryRawRootEligibleWithReader(idx, user, system, nil)
	return ok
}

func (db *DB) ordinaryRawRootEligibleWithReader(idx *indexGen, user, system uint64, reader *valueReader) (bool, page.LeafLogPtr, bool) {
	if idx == nil || idx.pager == nil || idx.primary != nil || user == 0 || system == 0 || user == system {
		return false, page.LeafLogPtr{}, false
	}
	image, err := idx.pager.Get(system)
	if err != nil {
		return false, page.LeafLogPtr{}, false
	}
	n := node.NewNodeView(image)
	var sysLeafPtr page.LeafLogPtr
	var hasSysLeafPtr bool
	switch n.Type() {
	case page.PageTypeLeaf:
		if !ordinaryRawSystemLeafEligible(n) {
			return false, page.LeafLogPtr{}, false
		}
	case page.PageTypeInternal:
		// Under IndexOuterLeavesInValueLog with FreshSystemPagerLeaves=false,
		// a single-leaf SystemRootPageID is a 1-child internal root pointing
		// to one outer leaf in leaf_vlog. Reject multi-leaf or multi-level
		// internal system roots fail-closed.
		if n.Count() != 1 {
			return false, page.LeafLogPtr{}, false
		}
		var children []uint64
		var ptrCount int
		if err := n.WalkInternalChildren(&children, func(ptr page.LeafLogPtr) error {
			ptrCount++
			sysLeafPtr = ptr
			return nil
		}); err != nil || len(children) != 0 || ptrCount != 1 || sysLeafPtr.FileID == 0 {
			return false, page.LeafLogPtr{}, false
		}
		vr := reader
		if vr == nil {
			if db == nil || db.valueLogManager == nil {
				return false, page.LeafLogPtr{}, false
			}
			set := db.valueLogManager.CurrentSetNoRefresh()
			if set == nil {
				return false, page.LeafLogPtr{}, false
			}
			defer db.valueLogManager.Release(set)
			var local valueReader
			local.reconfigure(set, db.leafPageReadCache)
			vr = &local
		}
		data, lease, ok, err := vr.ReadLeafLogPageUnsafeView(sysLeafPtr)
		if err != nil {
			return false, page.LeafLogPtr{}, false
		}
		if !ok {
			var scratch [page.PageSize]byte
			data, _, err = vr.ReadLeafLogPageUnsafeTo(sysLeafPtr, scratch[:0])
			if err != nil {
				return false, page.LeafLogPtr{}, false
			}
		}
		eligible := len(data) == page.PageSize && ordinaryRawSystemLeafEligible(node.NewNodeView(data))
		if lease != nil {
			lease.ReleaseLeafLogPageView()
		}
		if !eligible {
			return false, page.LeafLogPtr{}, false
		}
		hasSysLeafPtr = true
	default:
		return false, page.LeafLogPtr{}, false
	}
	image, err = idx.pager.Get(user)
	if err != nil {
		return false, page.LeafLogPtr{}, false
	}
	rootNode := node.NewNodeView(image)
	kind := rootNode.Type()
	if kind != page.PageTypeLeaf && kind != page.PageTypeInternal {
		return false, page.LeafLogPtr{}, false
	}
	return true, sysLeafPtr, hasSysLeafPtr
}

func ordinaryRawSystemLeafEligible(n node.Node) bool {
	if n.Type() != page.PageTypeLeaf {
		return false
	}
	count := n.Count()
	for i := uint16(0); i < count; i++ {
		key, flags, err := n.GetLeafKeyFlagsView(i)
		if err != nil {
			return false
		}
		if flags&node.FlagPointer != 0 {
			return false
		}
		if bytes.HasPrefix(key, collectionRootDescriptorPrefixBytes) || bytes.HasPrefix(key, collectionRootOverlayDescriptorPrefixBytes) {
			return false
		}
	}
	return true
}

func (db *DB) captureOrdinaryRawCensus(snapshot *Snapshot, candidate *candidateValueLogRefCountsV1) error {
	if !db.indexOuterLeavesInValueLog {
		return nil
	}
	eligible, sysLeafPtr, hasSysLeafPtr := db.ordinaryRawRootEligibleWithReader(snapshot.idx, snapshot.state.RootPageID, snapshot.state.SystemRootPageID, &snapshot.reader)
	if !eligible {
		return nil
	}
	counts := valueLogRefCounts{metadata: db.valueLogIdentityPins.MetadataOwner()}
	err := leafrefscan.Walk(context.Background(), snapshot.state.RootPageID, snapshot.idx.pager.Get, nil, func(ptr page.LeafLogPtr) error {
		id := ptr.ValueLogFileID()
		n := counts.get(id)
		if n == ^uint64(0) {
			return errors.New("raw leaf census overflow")
		}
		return counts.set(id, n+1)
	})
	if err == nil && hasSysLeafPtr {
		id := sysLeafPtr.ValueLogFileID()
		n := counts.get(id)
		if n == ^uint64(0) {
			err = errors.New("raw leaf census overflow")
		} else {
			err = counts.set(id, n+1)
		}
	}
	if err != nil {
		counts.close()
		return err
	}
	candidate.rawCounts = counts.take()
	candidate.rawEligible = true
	return nil
}

func (db *DB) projectOrdinaryRawReferences(idx *indexGen, next page.MetaPageBody, delta *valueLogRefDelta, candidate *candidateValueLogRefCountsV1) (map[uint32]struct{}, bool, error) {
	if candidate == nil || delta == nil || !delta.rawExact || delta.rawIndexID != idx.id || delta.rawOutput != next.UserRootPageID {
		return nil, false, nil
	}
	eligible, sysLeafPtr, hasSysLeafPtr := db.ordinaryRawRootEligibleWithReader(idx, next.UserRootPageID, next.SystemRootPageID, nil)
	if !eligible {
		return nil, false, nil
	}
	tracker := db.valueLogRefTracker
	if tracker == nil {
		return nil, false, nil
	}
	tracker.mu.RLock()
	incarnation := tracker.incarnation
	valid := tracker.valid && tracker.rawValid && tracker.commitSeq == next.CommitSeq-1 && tracker.rawCommitSeq == next.CommitSeq-1 && tracker.rawUserRoot == delta.rawInput && tracker.rawSystemRoot == next.SystemRootPageID && tracker.rawIncarnation == incarnation && incarnation.indexID == idx.id && incarnation.valid()
	if !valid {
		tracker.mu.RUnlock()
		// Registration proves ownership, not reachability: a cached COW
		// producer need not retain a created-segment inventory after registering
		// rotations. Bootstrap from the exact receipt only when the predecessor
		// user root is provably empty and its system root is unchanged and eligible.
		// Read the predecessor before taking the tracker lock, preserving the
		// publication lock order.
		db.mu.RLock()
		previous := db.meta
		db.mu.RUnlock()
		if previous.CommitSeq != next.CommitSeq-1 || previous.UserRootPageID != delta.rawInput || previous.SystemRootPageID != next.SystemRootPageID {
			return nil, false, nil
		}
		image, err := idx.pager.Get(previous.UserRootPageID)
		if err != nil {
			return nil, false, err
		}
		user := node.NewNodeView(image)
		if user.Type() != page.PageTypeLeaf || user.Count() != 0 {
			return nil, false, nil
		}
		tracker.mu.RLock()
		incarnation = tracker.incarnation
		if !tracker.valid || tracker.commitSeq != previous.CommitSeq || tracker.counts.used != 0 || incarnation.indexID != idx.id || !incarnation.valid() {
			tracker.mu.RUnlock()
			return nil, false, nil
		}
	}
	// A valid ordinary census clones its predecessor. The empty-root proof
	// above instead contributes zero user edges plus any single-leaf system root
	// edge, without changing rawValid or any live tracker state before
	// publication succeeds.
	raw := valueLogRefCounts{metadata: tracker.metadata}
	var err error
	if valid {
		raw, err = tracker.rawCounts.clone()
	} else if hasSysLeafPtr {
		err = raw.set(sysLeafPtr.ValueLogFileID(), 1)
	}
	if err != nil {
		tracker.mu.RUnlock()
		return nil, false, err
	}
	counts, err := tracker.counts.clone()
	tracker.mu.RUnlock()
	defer raw.close()
	if err != nil {
		return nil, false, err
	}
	defer counts.close()
	if delta.rawChanges != nil {
		err = delta.rawChanges.forEachChange(func(id uint32, change int64) error {
			old := raw.get(id)
			if change > 0 {
				if uint64(change) > ^uint64(0)-old {
					return errors.New("raw leaf census overflow")
				}
				return raw.set(id, old+uint64(change))
			}
			if change < 0 {
				n := uint64(-change)
				if n > old {
					return errors.New("raw leaf census underflow")
				}
				return raw.set(id, old-n)
			}
			return nil
		})
		// Incomplete/invalid arithmetic evidence never authorizes resource omission.
		if err != nil {
			return nil, false, nil
		}
	}
	if err = applyProjectedReferenceChanges(&counts, delta); err != nil {
		return nil, false, nil
	}
	references := raw.referencedSet()
	for _, slot := range counts.slots {
		if slot.fileID != 0 {
			references[slot.fileID] = struct{}{}
		}
	}
	// Additive publications retain the producer's captured created/current
	// physical inventory, including empty lanes and intermediate build-group
	// records. Registration may already have cleared that inventory by now.
	// It is a conservative physical obligation, not a raw edge or a logical
	// ValuePtr count. Destructive receipts instead project exact membership so
	// unreachable outer-leaf files can become eligible for generation GC.
	if !delta.requiresCandidateProjection {
		if err = delta.forEachPositive(func(id uint32, _ int64) error {
			lane, _ := valuelog.DecodeFileID(id)
			if lane == valuelog.ReservedLeafLogLaneID {
				references[id] = struct{}{}
			}
			return nil
		}); err != nil {
			return nil, false, err
		}
	}
	if err = db.requireDurableValueLogReferencesRegisteredV1(references); err != nil {
		return nil, false, err
	}
	*candidate = candidateValueLogRefCountsV1{idx: idx, incarnation: incarnation, commitSeq: next.CommitSeq, userRootID: next.UserRootPageID, systemRootID: next.SystemRootPageID, counts: counts.take(), rawCounts: raw.take(), rawEligible: true}
	return references, true, nil
}

// SetScanCandidateExternalReferencesHookForTesting installs a test observer for
// fallback candidate reachability scans and returns a restore callback.
func (db *DB) SetScanCandidateExternalReferencesHookForTesting(hook func()) func() {
	previous := db.testScanCandidateExternalReferencesHook
	db.testScanCandidateExternalReferencesHook = hook
	return func() { db.testScanCandidateExternalReferencesHook = previous }
}

func applyProjectedReferenceChanges(counts *valueLogRefCounts, delta *valueLogRefDelta) error {
	return delta.forEachChange(func(id uint32, change int64) error {
		old := counts.get(id)
		if change > 0 {
			if uint64(change) > ^uint64(0)-old {
				return errors.New("logical reference overflow")
			}
			return counts.set(id, old+uint64(change))
		}
		if change < 0 {
			n := uint64(-change)
			if n > old {
				return errors.New("logical reference underflow")
			}
			return counts.set(id, old-n)
		}
		return nil
	})
}
