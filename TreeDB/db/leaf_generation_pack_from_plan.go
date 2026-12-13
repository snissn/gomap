package db

import "context"

// LeafGenerationPackFromPlanOptions combines planner thresholds, bounded
// selection limits, and pack execution settings for the manual from-plan path.
type LeafGenerationPackFromPlanOptions struct {
	Sync                       bool
	Force                      bool
	MinPublishedAgeCommits     uint64
	MinCandidateGenerations    int
	MinExpectedReclaimBytes    int64
	MinExpectedReclaimRatioPPM int
	MinReclaimPerByteCopiedPPM int
	MaxGenerations             int
	MaxBytesToCopy             int64
	ReserveRIDs                func(count int) (start uint64, err error)
	LeafFrameK                 int
	ProtectedRootIDs           []uint64
	ProtectedSystemRootIDs     []uint64
	MaintenanceLimits          LeafGenerationMaintenanceLimits
	// OnAfterDictPrepare is invoked if leaf-pack dictionary preparation publishes
	// a new dictionary into SystemRootPageID before pack source handoff, so
	// private-COW callers can adopt the updated SystemRootPageID basis first.
	OnAfterDictPrepare func() error

	consolidateSmallGenerationMinBytes        int64
	consolidateSmallGenerationMaxBytes        int64
	consolidateSmallGenerationMinCount        int
	consolidateSmallGenerationStandaloneCount int
}

func leafGenerationPackFromPlanPlanOptions(opts LeafGenerationPackFromPlanOptions) LeafGenerationPlanOptions {
	return LeafGenerationPlanOptions{
		MinPublishedAgeCommits:                    opts.MinPublishedAgeCommits,
		MinCandidateGenerations:                   opts.MinCandidateGenerations,
		MinExpectedReclaimBytes:                   opts.MinExpectedReclaimBytes,
		Force:                                     opts.Force,
		ProtectedRootIDs:                          opts.ProtectedRootIDs,
		ProtectedSystemRootIDs:                    opts.ProtectedSystemRootIDs,
		MaintenanceLimits:                         opts.MaintenanceLimits,
		consolidateSmallGenerationMinBytes:        opts.consolidateSmallGenerationMinBytes,
		consolidateSmallGenerationMaxBytes:        opts.consolidateSmallGenerationMaxBytes,
		consolidateSmallGenerationMinCount:        opts.consolidateSmallGenerationMinCount,
		consolidateSmallGenerationStandaloneCount: opts.consolidateSmallGenerationStandaloneCount,
	}
}

func leafGenerationPackFromPlanSelectOptions(opts LeafGenerationPackFromPlanOptions) LeafGenerationPackSelectOptions {
	return LeafGenerationPackSelectOptions{
		Force:                      opts.Force,
		MinExpectedReclaimBytes:    opts.MinExpectedReclaimBytes,
		MinExpectedReclaimRatioPPM: opts.MinExpectedReclaimRatioPPM,
		MaxGenerations:             opts.MaxGenerations,
		MaxBytesToCopy:             opts.MaxBytesToCopy,
		MinReclaimPerByteCopiedPPM: opts.MinReclaimPerByteCopiedPPM,
		allowZeroDeadConsolidation: opts.consolidateSmallGenerationMaxBytes > 0,
	}
}

func leafGenerationPackFromPlanPackOptions(opts LeafGenerationPackFromPlanOptions, generationIDs []uint64) LeafGenerationPackOptions {
	return LeafGenerationPackOptions{
		GenerationIDs:              generationIDs,
		Sync:                       opts.Sync,
		MinPublishedAgeCommits:     opts.MinPublishedAgeCommits,
		MinExpectedReclaimBytes:    opts.MinExpectedReclaimBytes,
		MinExpectedReclaimRatioPPM: opts.MinExpectedReclaimRatioPPM,
		MinReclaimPerByteCopiedPPM: opts.MinReclaimPerByteCopiedPPM,
		ReserveRIDs:                opts.ReserveRIDs,
		Force:                      opts.Force,
		LeafFrameK:                 opts.LeafFrameK,
		ProtectedRootIDs:           opts.ProtectedRootIDs,
		ProtectedSystemRootIDs:     opts.ProtectedSystemRootIDs,
		MaintenanceLimits:          opts.MaintenanceLimits,
		OnAfterDictPrepare:         opts.OnAfterDictPrepare,
	}
}

// LeafGenerationPackFromPlan computes the current plan, selects a bounded
// candidate prefix, then packs those sealed generations.
func (db *DB) LeafGenerationPackFromPlan(ctx context.Context, opts LeafGenerationPackFromPlanOptions) (LeafGenerationPackStats, error) {
	plan, err := db.LeafGenerationPlan(ctx, leafGenerationPackFromPlanPlanOptions(opts))
	if err != nil {
		return LeafGenerationPackStats{}, err
	}
	selection, err := SelectLeafGenerationPackCandidatesWithContext(ctx, plan, leafGenerationPackFromPlanSelectOptions(opts))
	if err != nil {
		return LeafGenerationPackStats{}, err
	}
	return db.leafGenerationPackSelected(ctx, leafGenerationPackFromPlanPackOptions(opts, selection.GenerationIDs), selectedLeafGenerationPackPlan(selection), true)
}
