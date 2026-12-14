package caching

import (
	"context"
	"time"

	backenddb "github.com/snissn/gomap/TreeDB/db"
)

type backendLeafGenerationGCCandidateReader interface {
	LeafGenerationHasGCCandidates() (hasSegmentCandidates bool, hasRevisionCandidates bool, commitSeq uint64, stateVersion uint64, manifestRevision uint64, pinnedCount uint64)
}

// shouldRunAutomaticPeriodicLeafGC performs a zero-allocation O(generations)
// manifest precheck for automatic periodic leaf-generation GC so
// clean/single-generation DBs or unchanged CommitSeq states skip full-tree
// reachability scans while still keeping obsolete manifest-revision cleanup
// independently eligible across stable-resource identity-pin releases.
func (db *DB) shouldRunAutomaticPeriodicLeafGC() bool {
	if db == nil || !db.indexOuterLeavesInValueLog {
		return false
	}
	if _, ok := db.backend.(backendLeafGenerationGCRunner); !ok {
		return false
	}
	reader, ok := db.backend.(backendLeafGenerationGCCandidateReader)
	if !ok {
		return true
	}
	hasSegmentCandidates, hasRevisionCandidates, commitSeq, stateVersion, manifestRevision, pinnedCount := reader.LeafGenerationHasGCCandidates()
	if hasRevisionCandidates {
		return true
	}
	if !hasSegmentCandidates {
		return false
	}
	if db.vlogGenerationLeafGCLastCleanValid.Load() &&
		db.vlogGenerationLeafGCLastCleanCommitSeq.Load() == commitSeq &&
		db.vlogGenerationLeafGCLastCleanStateVersion.Load() == stateVersion &&
		db.vlogGenerationLeafGCLastCleanManifestRevision.Load() == manifestRevision &&
		db.vlogGenerationLeafGCLastCleanPinnedCount.Load() == pinnedCount {
		return false
	}
	return true
}

func (db *DB) leafGenerationGCPrePassState() (stateVersion uint64, pinnedCount uint64) {
	if db == nil {
		return 0, 0
	}
	reader, ok := db.backend.(backendLeafGenerationGCCandidateReader)
	if !ok {
		return 0, 0
	}
	_, _, _, stateVersion, _, pinnedCount = reader.LeafGenerationHasGCCandidates()
	return stateVersion, pinnedCount
}

func (db *DB) recordAutomaticPeriodicLeafGCOutcome(preStateVersion, prePinnedCount uint64, leafProgress bool, err error) {
	if db == nil {
		return
	}
	if err != nil || leafProgress {
		db.vlogGenerationLeafGCLastCleanValid.Store(false)
		return
	}
	reader, ok := db.backend.(backendLeafGenerationGCCandidateReader)
	if !ok {
		return
	}
	_, _, commitSeq, stateVersion, manifestRevision, pinnedCount := reader.LeafGenerationHasGCCandidates()
	if stateVersion != preStateVersion || pinnedCount != prePinnedCount {
		// Manifest state transitioned (e.g. Sealed -> Retiring) or a snapshot
		// pin changed mid-pass; invalidate the clean-scan memo so the follow-up
		// pass can complete retirement/deletion.
		db.vlogGenerationLeafGCLastCleanValid.Store(false)
		return
	}
	db.vlogGenerationLeafGCLastCleanCommitSeq.Store(commitSeq)
	db.vlogGenerationLeafGCLastCleanStateVersion.Store(stateVersion)
	db.vlogGenerationLeafGCLastCleanManifestRevision.Store(manifestRevision)
	db.vlogGenerationLeafGCLastCleanPinnedCount.Store(pinnedCount)
	db.vlogGenerationLeafGCLastCleanValid.Store(true)
}

// runVlogGenerationLeafGC runs only inside the existing backend maintenance
// fence. The maintained collector owns all reachability, recoverable-root and
// physical-identity deletion authority, including immutable manifest revisions.
func (db *DB) runVlogGenerationLeafGC(ctx context.Context) (backenddb.LeafGenerationGCStats, bool, error) {
	if !db.indexOuterLeavesInValueLog {
		return backenddb.LeafGenerationGCStats{}, false, nil
	}
	runner, ok := db.backend.(backendLeafGenerationGCRunner)
	if !ok {
		return backenddb.LeafGenerationGCStats{}, false, nil
	}
	start := time.Now()
	stats, err := runner.LeafGenerationGC(ctx, db.leafGenerationGCOptions())
	db.vlogGenerationLeafGCExecNanos.Add(uint64(time.Since(start)))
	db.vlogGenerationLeafGCRuns.Add(1)
	if stats.GenerationsDeleted > 0 {
		db.vlogGenerationLeafGCDeletedGenerations.Add(uint64(stats.GenerationsDeleted))
	}
	if stats.FilesDeleted > 0 {
		db.vlogGenerationLeafGCDeletedFiles.Add(uint64(stats.FilesDeleted))
	}
	if stats.BytesDeleted > 0 {
		// Backend BytesDeleted charges generations when they enter Deleted,
		// before pinned files necessarily unlink. Preserve that logical retirement
		// accounting; FilesDeleted and physical inventory prove reclamation.
		db.vlogGenerationLeafGCDeletedBytes.Add(uint64(stats.BytesDeleted))
	}
	if stats.ManifestRevisionsDeleted > 0 {
		db.vlogGenerationLeafGCDeletedManifestRevisions.Add(uint64(stats.ManifestRevisionsDeleted))
	}
	if stats.ManifestRevisionBytesDeleted > 0 {
		db.vlogGenerationLeafGCDeletedManifestBytes.Add(uint64(stats.ManifestRevisionBytesDeleted))
	}
	if err != nil {
		db.vlogGenerationLeafGCErrors.Add(1)
	}
	return stats, true, err
}
