package mongogateway

import (
	"context"
	"fmt"
	"strings"

	"github.com/snissn/gomap/TreeDB/mongo_gateway/wire"
	treenativewire "github.com/snissn/gomap/TreeDB/nativewire"
)

const (
	// mongoTxnCodeTransactionCoordinatorSteppedDown matches MongoDB error code 265.
	mongoTxnCodeTransactionCoordinatorSteppedDown int32 = 265
)

// ClusterSingleOwnerStatus describes whether the local node is the single
// authoritative Raft/shard owner for local multi-document transaction and
// $changeStream execution.
type ClusterSingleOwnerStatus struct {
	// SingleOwner reports whether the cluster deployment authorizes local
	// single-owner execution backed by s.Collections. When false, the gateway
	// fails closed with BadValue.
	SingleOwner bool
	// Leader reports whether this node currently holds primary leadership for
	// its owned shard/group. When false, the gateway fails closed with
	// NotWritablePrimary (or TransactionCoordinatorSteppedDown for active
	// transaction commits).
	Leader bool
	// GroupID optionally identifies the local Raft group/shard owned by this
	// node. When non-empty and ClusterSubmitter also implements
	// ClusterRouteProvider, statements verify that touched collections route
	// exclusively to this local group.
	GroupID string
	// LeaderHint optionally identifies the known primary when Leader is false.
	LeaderHint string
	// Reason provides an optional diagnostic explanation when not admitted.
	Reason string
}

// ClusterSingleOwnerProvider is an optional extension interface that a
// ClusterSubmitter may implement to explicitly authorize single-owner
// multi-document transactions and $changeStream cursors backed by the node's
// local replicated CollectionManager.
type ClusterSingleOwnerProvider interface {
	ClusterSingleOwnerStatus(ctx context.Context) (ClusterSingleOwnerStatus, error)
}

func (s *Server) clusterSingleOwnerStatus(ctx context.Context) (status ClusterSingleOwnerStatus, supported bool, err error) {
	if !s.clusterSubmitterConfigured() {
		return ClusterSingleOwnerStatus{SingleOwner: true, Leader: true}, true, nil
	}
	if s.Collections == nil {
		return ClusterSingleOwnerStatus{}, false, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if provider, ok := s.ClusterSubmitter.(ClusterSingleOwnerProvider); ok {
		st, stErr := provider.ClusterSingleOwnerStatus(ctx)
		if stErr != nil {
			return ClusterSingleOwnerStatus{}, true, stErr
		}
		if !st.SingleOwner {
			return st, false, nil
		}
		return st, true, nil
	}
	if admission, ok := s.ClusterSubmitter.(treenativewire.ClusterAdmissionProvider); ok {
		st, stErr := admission.ClusterAdmissionStatus(ctx)
		if stErr != nil {
			return ClusterSingleOwnerStatus{}, true, stErr
		}
		return ClusterSingleOwnerStatus{
			SingleOwner: true,
			Leader:      st.Leader && !st.Unavailable,
			LeaderHint:  st.LeaderHint,
			Reason:      st.Reason,
		}, true, nil
	}
	return ClusterSingleOwnerStatus{}, false, nil
}

func clusterNotPrimaryMessage(op string, st ClusterSingleOwnerStatus) string {
	var b strings.Builder
	b.WriteString("Mongo gateway cluster ")
	b.WriteString(op)
	b.WriteString(": node is not writable primary")
	if st.LeaderHint != "" {
		b.WriteString(" (leaderHint=")
		b.WriteString(st.LeaderHint)
		b.WriteByte(')')
	}
	if st.Reason != "" {
		b.WriteString(": ")
		b.WriteString(st.Reason)
	}
	return b.String()
}

func (s *Server) authorizeClusterTransaction(ctx context.Context, commandName string, activeCommit bool) (ClusterSingleOwnerStatus, wire.Document, error, bool) {
	if !s.clusterSubmitterConfigured() {
		return ClusterSingleOwnerStatus{SingleOwner: true, Leader: true}, nil, nil, true
	}
	st, supported, err := s.clusterSingleOwnerStatus(ctx)
	if err != nil {
		if activeCommit {
			doc, err2 := mongoTransientTxnError(
				mongoTxnCodeTransactionCoordinatorSteppedDown,
				"TransactionCoordinatorSteppedDown",
				"Mongo gateway cluster "+commandName+": leader status unavailable: "+err.Error(),
			)
			return ClusterSingleOwnerStatus{}, doc, err2, false
		}
		doc, err2 := mongoTransientTxnError(
			commandCodeNotWritablePrimary,
			"NotWritablePrimary",
			"Mongo gateway cluster "+commandName+": leader status unavailable: "+err.Error(),
		)
		return ClusterSingleOwnerStatus{}, doc, err2, false
	}
	if !supported {
		doc, err2 := commandError(commandCodeBadValue, "BadValue", "Mongo gateway cluster "+commandName+" is not supported")
		return ClusterSingleOwnerStatus{}, doc, err2, false
	}
	if !st.Leader {
		msg := clusterNotPrimaryMessage(commandName, st)
		if activeCommit {
			doc, err2 := mongoTransientTxnError(
				mongoTxnCodeTransactionCoordinatorSteppedDown,
				"TransactionCoordinatorSteppedDown",
				msg,
			)
			return st, doc, err2, false
		}
		doc, err2 := mongoTransientTxnError(commandCodeNotWritablePrimary, "NotWritablePrimary", msg)
		return st, doc, err2, false
	}
	return st, nil, nil, true
}

func (s *Server) verifyClusterTransactionRoute(ctx context.Context, entry *mongoActiveTxn, owner ClusterSingleOwnerStatus, commandName string, command wire.Document) (wire.Document, error, bool) {
	if !s.clusterSubmitterConfigured() || commandName == "getMore" {
		return nil, nil, true
	}
	router, ok := s.ClusterSubmitter.(treenativewire.ClusterRouteProvider)
	if !ok {
		return nil, nil, true
	}
	db, err := commandString(command, "$db")
	if err != nil {
		return nil, nil, true
	}
	collection, err := commandString(command, commandName)
	if err != nil {
		return nil, nil, true
	}
	if ctx == nil {
		ctx = context.Background()
	}
	target, routeErr := router.ClusterRoute(ctx, treenativewire.ClusterRouteRequest{
		Database:    db,
		Catalog:     "default",
		Collection:  collection,
		CommandName: commandName,
		Shape:       treenativewire.ClusterRouteShapeCollection,
	})
	if routeErr != nil {
		doc, err2 := mongoClusterMutationCommandError(routeErr)
		return doc, err2, false
	}
	if owner.GroupID != "" && target.GroupID != "" && target.GroupID != owner.GroupID {
		doc, err2 := mongoTransientTxnError(
			commandCodeNotWritablePrimary,
			"NotWritablePrimary",
			fmt.Sprintf("collection %s.%s routes to group %q, not local owner %q", db, collection, target.GroupID, owner.GroupID),
		)
		return doc, err2, false
	}
	if entry != nil && target.GroupID != "" {
		if entry.clusterGroupID == "" {
			entry.clusterGroupID = target.GroupID
		} else if entry.clusterGroupID != target.GroupID {
			doc, err2 := commandError(
				commandCodeBadValue,
				"BadValue",
				fmt.Sprintf("cross-shard transaction across groups %q and %q is not supported in single-owner cluster mode", entry.clusterGroupID, target.GroupID),
			)
			return doc, err2, false
		}
	}
	return nil, nil, true
}

func (s *Server) authorizeClusterChangeStream(ctx context.Context, db, collection string, dbWide bool) (ClusterSingleOwnerStatus, wire.Document, error, bool) {
	if !s.clusterSubmitterConfigured() {
		return ClusterSingleOwnerStatus{SingleOwner: true, Leader: true}, nil, nil, true
	}
	st, supported, err := s.clusterSingleOwnerStatus(ctx)
	if err != nil {
		doc, err2 := commandError(
			commandCodeNotWritablePrimary,
			"NotWritablePrimary",
			"Mongo gateway cluster $changeStream: leader status unavailable: "+err.Error(),
		)
		return ClusterSingleOwnerStatus{}, doc, err2, false
	}
	if !supported {
		doc, err2 := commandError(commandCodeBadValue, "BadValue", "Mongo gateway $changeStream is disabled in cluster mode")
		return ClusterSingleOwnerStatus{}, doc, err2, false
	}
	if !st.Leader {
		doc, err2 := commandError(commandCodeNotWritablePrimary, "NotWritablePrimary", clusterNotPrimaryMessage("$changeStream", st))
		return st, doc, err2, false
	}
	if !dbWide && collection != "" {
		if router, ok := s.ClusterSubmitter.(treenativewire.ClusterRouteProvider); ok {
			if ctx == nil {
				ctx = context.Background()
			}
			target, routeErr := router.ClusterRoute(ctx, treenativewire.ClusterRouteRequest{
				Database:    db,
				Catalog:     "default",
				Collection:  collection,
				CommandName: "aggregate",
				Shape:       treenativewire.ClusterRouteShapeCollection,
			})
			if routeErr != nil {
				doc, err2 := mongoClusterMutationCommandError(routeErr)
				return st, doc, err2, false
			}
			if st.GroupID != "" && target.GroupID != "" && target.GroupID != st.GroupID {
				doc, err2 := commandError(
					commandCodeNotWritablePrimary,
					"NotWritablePrimary",
					fmt.Sprintf("$changeStream collection %s.%s routes to group %q, not local owner %q", db, collection, target.GroupID, st.GroupID),
				)
				return st, doc, err2, false
			}
		}
	}
	return st, nil, nil, true
}

// DispatchClusterTransactionalCommand executes a single-owner multi-document
// transaction command (statement, commitTransaction, or abortTransaction) on a
// routed-cluster Server backed by a local replicated CollectionManager.
func (s *Server) DispatchClusterTransactionalCommand(ctx context.Context, name string, command wire.Document, sequences []wire.DocumentSequence, cursorOwner int64) (wire.Document, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	switch name {
	case "commitTransaction":
		return s.commitTransactionResponse(ctx, command, cursorOwner)
	case "abortTransaction":
		return s.abortTransactionResponse(ctx, command, cursorOwner)
	default:
		if !isSupportedStandaloneTxnCommand(name) {
			return commandError(commandCodeBadValue, "BadValue", fmt.Sprintf("Mongo gateway command %q is not supported in cluster transactions", name))
		}
		return s.dispatchTransactionalCommand(ctx, name, command, sequences, cursorOwner)
	}
}
