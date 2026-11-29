package collections

import (
	"fmt"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
)

var _ backenddb.NativeSemanticState = (*nativeEngineVersion)(nil)
var _ backenddb.NativeSemanticHandoffCompleter = (*nativeEngineVersion)(nil)

func (e *nativeEngineVersion) SparseProjections() []rootpublication.ParticipantProjection { return nil }
func (e *nativeEngineVersion) PrepareRollover() (backenddb.NativeSemanticState, error) {
	next, err := prepareNativeEngineRollover(e)
	if err != nil {
		err = fmt.Errorf("collections: native rollover: %w", err)
	}
	if next == nil {
		return nil, err
	}
	return next, err
}
func (e *nativeEngineVersion) PrepareBuild(group *backenddb.RootPublicationBuildGroup, basis *backenddb.Snapshot, lease *backenddb.StableResourceCaptureLease) error {
	if basis == nil || lease == nil {
		return backenddb.ErrNativeSemanticUnsupported
	}
	build, err := prepareNativeEngineBuildAt(e, basis, lease, group)
	if err != nil {
		if refusal, ok := err.(backenddb.NativeSemanticBuildRetryableRefusal); ok {
			refusal.Cause = fmt.Errorf("collections: native build prepare: %w", refusal.Cause)
			return refusal
		}
		return fmt.Errorf("collections: native build prepare: %w", err)
	}
	if err = build.materializeDomains(group, e.names); err != nil {
		return fmt.Errorf("collections: native build materialize: %w", err)
	}
	return nil
}

// The two captured-flush callers are installPreparedCOWBasis in caching/cow_flush.go.
// Both receive basis.snapshot from the SAME group's preaccepted h.basis adopter;
// its accepted-cut receipt and retained opening cut establish exact physical
// identity. This adapter never recaptures a Snapshot or creates another authority.
// Type/non-nil checks here and the original complete/two-call/domain checks in
// build.prepareHandoff preserve that lower caller contract.
func (e *nativeEngineVersion) PrepareHandoff(latest backenddb.NativeSemanticState, accepted *backenddb.Snapshot) (backenddb.NativeSemanticState, error) {
	current, ok := latest.(*nativeEngineVersion)
	if !ok || accepted == nil || e.build == nil {
		return nil, backenddb.ErrNativeSemanticUnsupported
	}
	next, err := e.build.prepareHandoff(current)
	if err != nil {
		if refusal, ok := err.(backenddb.NativeSemanticHandoffRetryableRefusal); ok {
			refusal.Cause = fmt.Errorf("collections: native handoff: %w", refusal.Cause)
			return nil, refusal
		}
		return nil, fmt.Errorf("collections: native handoff: %w", err)
	}
	return next, nil
}

func (e *nativeEngineVersion) CompleteHandoff() {
	if e == nil || e.build == nil {
		return
	}
	e.build.completeHandoff()
}

// PrepareBasisRefresh is independent of the single-use captured flush ledger.
// Maintenance supplies the exact paired Snapshots and consumes no source prefix.
func (e *nativeEngineVersion) PrepareBasisRefresh(before, after *backenddb.Snapshot) (backenddb.NativeSemanticState, error) {
	next, err := prepareNativeEngineBasisRefresh(e, before, after)
	if err != nil {
		err = fmt.Errorf("collections: native basis refresh: %w", err)
	}
	if next == nil {
		return nil, err
	}
	return next, err
}

func (e *nativeEngineVersion) PrepareBasisRefreshWithMaintenanceLeaves(before, after *backenddb.Snapshot, leaves backenddb.NativeMaintenanceLeafReader) (backenddb.NativeSemanticState, error) {
	next, err := prepareNativeEngineBasisRefreshWithMaintenanceLeaves(e, before, after, leaves)
	if err != nil {
		err = fmt.Errorf("collections: native basis refresh: %w", err)
	}
	if next == nil {
		return nil, err
	}
	return next, err
}

var _ backenddb.NativeSemanticMaintenanceBasisRefresher = (*nativeEngineVersion)(nil)

var _ backenddb.NativeSemanticBasisRefresher = (*nativeEngineVersion)(nil)

// A producer-qualified leaf pack preserves decoded entries/asset references.
// Validate that authority, then retain the original reader in the SAME shared
// refresh scratch. A generic maintenance call cannot acquire this privilege.
func (e *nativeEngineVersion) PrepareLeafPackBasisRefresh(before, after *backenddb.Snapshot, transition backenddb.LeafGenerationPackTransition, leaves backenddb.NativeMaintenanceLeafReader) (backenddb.NativeSemanticState, error) {
	if err := transition.Validate(before, after); err != nil {
		return nil, err
	}
	next, err := prepareNativeEnginePhysicalBasisRefresh(e, before, after, leaves, true)
	if err != nil {
		err = fmt.Errorf("collections: native leaf-pack basis refresh: %w", err)
	}
	if next == nil {
		return nil, err
	}
	return next, err
}

var _ backenddb.NativeSemanticLeafPackBasisRefresher = (*nativeEngineVersion)(nil)

func (e *nativeEngineVersion) HasActiveTypedColumnGraph() bool {
	if e == nil || e.collections == nil {
		return false
	}
	active := false
	e.collections.Scan(func(_ uint64, c *nativeCollectionState) bool {
		if c == nil || c.domains == nil {
			return true
		}
		if primary, ok := c.domains.Get("primary"); ok && primary != nil && primary.typed != nil {
			active = true
			return false
		}
		for _, name := range []string{"column/manifest", "column/row-locator", "retained/semantic-stream-v1"} {
			if _, ok := c.domains.Get(name); ok {
				active = true
				return false
			}
		}
		return true
	})
	return active
}

var _ backenddb.NativeSemanticTypedColumnGraphObserver = (*nativeEngineVersion)(nil)
