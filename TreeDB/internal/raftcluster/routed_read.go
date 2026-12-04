package raftcluster

import (
	"context"
	"errors"
	"fmt"

	"github.com/snissn/gomap/TreeDB/internal/raftentry"
)

// RoutedReadIndexCoordinator validates a read-index proof from the selected
// owner group and waits for that same owner to apply through it. This internal
// contract does not bind a collection store to the proof and therefore does
// not, by itself, authorize any public read path.
type RoutedReadIndexCoordinator interface {
	CoordinateRoutedReadIndex(context.Context, ReadIndexBarrier) (ReadIndexProof, AppliedProgress, error)
}

// GroupReadIndexCoordinatorV1 binds one statically registered owner group to
// its read-index provider, local apply waiter, and optional authoritative
// catalog version provider.
type GroupReadIndexCoordinatorV1 struct {
	GroupID                GroupID
	NodeID                 NodeID
	ReadIndexProvider      ReadIndexProvider
	AppliedIndexWaiter     AppliedIndexReadBarrierWaiter
	CatalogVersionProvider CatalogVersionProvider
}

type groupReadIndexCoordinatorV1 struct {
	nodeID             NodeID
	readIndexProvider  ReadIndexProvider
	appliedIndexWaiter AppliedIndexReadBarrierWaiter
	catalogProvider    CatalogVersionProvider
}

// RoutedReadCatalogRequestV1 binds a routed strong-read barrier to the
// caller's replicated catalog route proof and optional expected local catalog
// version.
type RoutedReadCatalogRequestV1 struct {
	Target                    ReadIndexBarrier
	RouteMetadata             raftentry.RequestMetadataV1
	ExpectedCatalogVersion    uint64
	HasExpectedCatalogVersion bool
}

// GroupRoutedReadIndexCoordinator is internal coordination scaffolding that
// dispatches a strong read barrier to exactly one statically registered owner
// group. When constructed with NewCatalogMetaGroupRoutedReadIndexCoordinator,
// it additionally enforces replicated catalog route/epoch/digest and local
// catalog-version consistency before contacting the owner's read-index path.
type GroupRoutedReadIndexCoordinator struct {
	byGroup               map[GroupID]groupReadIndexCoordinatorV1
	catalogRouteValidator CatalogRouteValidatorV1
}

// NewGroupRoutedReadIndexCoordinator validates and copies a static owner
// registry for routed read-index/apply coordination.
func NewGroupRoutedReadIndexCoordinator(entries []GroupReadIndexCoordinatorV1) (*GroupRoutedReadIndexCoordinator, error) {
	return newGroupRoutedReadIndexCoordinator(entries, nil)
}

// NewCatalogMetaGroupRoutedReadIndexCoordinator binds a static owner registry
// to an authoritative replicated catalog route validator so routed reads fail
// closed on stale placement epochs, mismatched digests, or stale local catalog
// versions before issuing a ReadIndex barrier.
func NewCatalogMetaGroupRoutedReadIndexCoordinator(entries []GroupReadIndexCoordinatorV1, validator CatalogRouteValidatorV1) (*GroupRoutedReadIndexCoordinator, error) {
	if validator == nil {
		return nil, errors.Join(ErrInvalidSubmitter, fmt.Errorf("replicated catalog route validator is required"))
	}
	return newGroupRoutedReadIndexCoordinator(entries, validator)
}

func newGroupRoutedReadIndexCoordinator(entries []GroupReadIndexCoordinatorV1, validator CatalogRouteValidatorV1) (*GroupRoutedReadIndexCoordinator, error) {
	if len(entries) == 0 {
		return nil, errors.Join(ErrInvalidSubmitter, fmt.Errorf("at least one routed read coordinator is required"))
	}
	byGroup := make(map[GroupID]groupReadIndexCoordinatorV1, len(entries))
	for i, entry := range entries {
		if entry.GroupID == "" {
			return nil, errors.Join(ErrInvalidSubmitter, fmt.Errorf("routed read coordinator[%d] missing group id", i))
		}
		if entry.NodeID == "" {
			return nil, errors.Join(ErrInvalidSubmitter, fmt.Errorf("routed read coordinator[%d] for group %q missing node id", i, entry.GroupID))
		}
		if entry.ReadIndexProvider == nil {
			return nil, errors.Join(ErrInvalidSubmitter, fmt.Errorf("routed read coordinator[%d] for group %q missing read-index provider", i, entry.GroupID))
		}
		if entry.AppliedIndexWaiter == nil {
			return nil, errors.Join(ErrInvalidSubmitter, fmt.Errorf("routed read coordinator[%d] for group %q missing applied-index waiter", i, entry.GroupID))
		}
		if _, exists := byGroup[entry.GroupID]; exists {
			return nil, errors.Join(ErrInvalidSubmitter, fmt.Errorf("routed read coordinator for group %q is duplicated", entry.GroupID))
		}
		byGroup[entry.GroupID] = groupReadIndexCoordinatorV1{
			nodeID:             entry.NodeID,
			readIndexProvider:  entry.ReadIndexProvider,
			appliedIndexWaiter: entry.AppliedIndexWaiter,
			catalogProvider:    entry.CatalogVersionProvider,
		}
	}
	return &GroupRoutedReadIndexCoordinator{
		byGroup:               byGroup,
		catalogRouteValidator: validator,
	}, nil
}

// CoordinateRoutedReadIndex selects the requested owner before obtaining any
// proof, rejects stale leader targets, and enforces read-index-before-apply
// ordering for the selected owner.
func (c *GroupRoutedReadIndexCoordinator) CoordinateRoutedReadIndex(ctx context.Context, target ReadIndexBarrier) (ReadIndexProof, AppliedProgress, error) {
	if c == nil || len(c.byGroup) == 0 {
		return ReadIndexProof{}, AppliedProgress{}, ErrInvalidSubmitter
	}
	if target.GroupID == "" {
		return ReadIndexProof{}, AppliedProgress{}, errors.Join(ErrRouteTargetMissing, fmt.Errorf("routed read target missing group id"))
	}
	owner, ok := c.byGroup[target.GroupID]
	if !ok {
		return ReadIndexProof{}, AppliedProgress{}, errors.Join(ErrRouteTargetUnknown, fmt.Errorf("routed read group %q is not configured locally", target.GroupID))
	}
	if target.NodeID != "" && target.NodeID != owner.nodeID {
		return ReadIndexProof{}, AppliedProgress{}, fmt.Errorf("%w: routed read leader target %q does not match registered owner node %q for group %q", ErrReadBarrierTargetMismatch, target.NodeID, owner.nodeID, target.GroupID)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	ownerTarget := ReadIndexBarrier{NodeID: owner.nodeID, GroupID: target.GroupID}
	proof, err := owner.readIndexProvider.ReadIndex(ctx, ownerTarget)
	if err != nil {
		return ReadIndexProof{}, AppliedProgress{}, err
	}
	if err := ownerTarget.Check(proof); err != nil {
		return ReadIndexProof{}, AppliedProgress{}, err
	}
	barrier := proof.AppliedIndexBarrier()
	progress, err := owner.appliedIndexWaiter.WaitAppliedIndex(ctx, barrier)
	if err != nil {
		return ReadIndexProof{}, AppliedProgress{}, err
	}
	if err := barrier.Check(progress); err != nil {
		return ReadIndexProof{}, AppliedProgress{}, err
	}
	return proof, progress, nil
}

// CoordinateRoutedReadIndexWithCatalogV1 validates placement epoch/digest and
// local collection/index catalog version before obtaining a ReadIndex proof,
// and re-verifies catalog version after local apply. Valid requests allocate
// zero extra heap objects on the steady-state path.
func (c *GroupRoutedReadIndexCoordinator) CoordinateRoutedReadIndexWithCatalogV1(ctx context.Context, req RoutedReadCatalogRequestV1) (ReadIndexProof, AppliedProgress, uint64, error) {
	if c == nil || len(c.byGroup) == 0 || c.catalogRouteValidator == nil {
		return ReadIndexProof{}, AppliedProgress{}, 0, ErrInvalidSubmitter
	}
	if req.Target.GroupID == "" {
		return ReadIndexProof{}, AppliedProgress{}, 0, errors.Join(ErrRouteTargetMissing, fmt.Errorf("routed read target missing group id"))
	}
	owner, ok := c.byGroup[req.Target.GroupID]
	if !ok {
		return ReadIndexProof{}, AppliedProgress{}, 0, errors.Join(ErrRouteTargetUnknown, fmt.Errorf("routed read group %q is not configured locally", req.Target.GroupID))
	}
	if req.Target.NodeID != "" && req.Target.NodeID != owner.nodeID {
		return ReadIndexProof{}, AppliedProgress{}, 0, fmt.Errorf("%w: routed read leader target %q does not match registered owner node %q for group %q", ErrReadBarrierTargetMismatch, req.Target.NodeID, owner.nodeID, req.Target.GroupID)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := c.catalogRouteValidator.ValidateCatalogRouteMetadata(ctx, req.RouteMetadata); err != nil {
		return ReadIndexProof{}, AppliedProgress{}, 0, err
	}
	if req.RouteMetadata.ClusterRouteGroupID != string(req.Target.GroupID) {
		return ReadIndexProof{}, AppliedProgress{}, 0, errors.Join(ErrRouteGroupMismatch, fmt.Errorf("routed read metadata group %q does not match target group %q", req.RouteMetadata.ClusterRouteGroupID, req.Target.GroupID))
	}
	if owner.catalogProvider == nil {
		return ReadIndexProof{}, AppliedProgress{}, 0, ErrMissingCatalogVersion
	}
	currentVersion, hasVersion, err := owner.catalogProvider.CurrentCatalogVersion(ctx)
	if err != nil {
		return ReadIndexProof{}, AppliedProgress{}, 0, errors.Join(ErrMissingCatalogVersion, err)
	}
	if !hasVersion {
		return ReadIndexProof{}, AppliedProgress{}, 0, ErrMissingCatalogVersion
	}
	hasExpectedCatalogVersion := req.HasExpectedCatalogVersion
	expectedCatalogVersion := req.ExpectedCatalogVersion
	if req.RouteMetadata.HasExpectedCatalogVersion {
		if hasExpectedCatalogVersion && expectedCatalogVersion != req.RouteMetadata.ExpectedCatalogVersion {
			return ReadIndexProof{}, AppliedProgress{}, 0, errors.Join(ErrCatalogVersionMismatch, fmt.Errorf("group %q expected catalog version %d conflicts with route metadata %d", req.Target.GroupID, expectedCatalogVersion, req.RouteMetadata.ExpectedCatalogVersion))
		}
		hasExpectedCatalogVersion = true
		expectedCatalogVersion = req.RouteMetadata.ExpectedCatalogVersion
	}
	if hasExpectedCatalogVersion && currentVersion != expectedCatalogVersion {
		return ReadIndexProof{}, AppliedProgress{}, 0, errors.Join(ErrCatalogVersionMismatch, fmt.Errorf("group %q catalog version %d does not match expected %d", req.Target.GroupID, currentVersion, expectedCatalogVersion))
	}
	ownerTarget := ReadIndexBarrier{NodeID: owner.nodeID, GroupID: req.Target.GroupID}
	proof, err := owner.readIndexProvider.ReadIndex(ctx, ownerTarget)
	if err != nil {
		return ReadIndexProof{}, AppliedProgress{}, 0, err
	}
	if err := ownerTarget.Check(proof); err != nil {
		return ReadIndexProof{}, AppliedProgress{}, 0, err
	}
	barrier := proof.AppliedIndexBarrier()
	progress, err := owner.appliedIndexWaiter.WaitAppliedIndex(ctx, barrier)
	if err != nil {
		return ReadIndexProof{}, AppliedProgress{}, 0, err
	}
	if err := barrier.Check(progress); err != nil {
		return ReadIndexProof{}, AppliedProgress{}, 0, err
	}
	postVersion, postHasVersion, err := owner.catalogProvider.CurrentCatalogVersion(ctx)
	if err != nil {
		return ReadIndexProof{}, AppliedProgress{}, 0, errors.Join(ErrMissingCatalogVersion, err)
	}
	if !postHasVersion {
		return ReadIndexProof{}, AppliedProgress{}, 0, ErrMissingCatalogVersion
	}
	if hasExpectedCatalogVersion && postVersion != expectedCatalogVersion {
		return ReadIndexProof{}, AppliedProgress{}, 0, errors.Join(ErrCatalogVersionMismatch, fmt.Errorf("group %q post-apply catalog version %d does not match expected %d", req.Target.GroupID, postVersion, expectedCatalogVersion))
	}
	return proof, progress, postVersion, nil
}
