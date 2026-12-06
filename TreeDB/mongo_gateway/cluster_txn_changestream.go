package mongogateway

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/mongo_gateway/wire"
	treenativewire "github.com/snissn/gomap/TreeDB/nativewire"
)

const (
	// mongoTxnCodeTransactionCoordinatorSteppedDown matches MongoDB error code 265.
	mongoTxnCodeTransactionCoordinatorSteppedDown int32 = 265
)

// ErrClusterTxnSteppedDown may be returned by
// ClusterSingleOwnerProvider.SubmitReplicatedTransaction when leadership is
// lost or the term changes before the replicated commit completes.
var ErrClusterTxnSteppedDown = errors.New("cluster transaction coordinator stepped down")

// ClusterTxnWriteOp identifies the mutation kind for a staged write in a
// single-owner cluster transaction.
type ClusterTxnWriteOp uint8

const (
	// ClusterTxnWritePut inserts or replaces a document in the target collection
	// (replacement update or upsert semantics).
	ClusterTxnWritePut ClusterTxnWriteOp = iota + 1
	// ClusterTxnWriteDelete removes a document from the target collection.
	ClusterTxnWriteDelete
	// ClusterTxnWriteUpdate applies a modifier update to an existing document in
	// the target collection, preserving update change-stream semantics.
	ClusterTxnWriteUpdate
	// ClusterTxnWriteInsert inserts a new document and requires strict
	// duplicate-key enforcement (must fail rather than overwrite an existing _id).
	ClusterTxnWriteInsert
)

// ClusterTxnWrite describes a single document mutation staged inside a
// single-owner or cross-shard cluster transaction for replicated commit.
type ClusterTxnWrite struct {
	Collection string
	DocumentID []byte
	Document   []byte
	Op         ClusterTxnWriteOp
	// HasExpectedPrev reports whether this staged write carries an optimistic
	// concurrency precondition captured from the transaction's first committed
	// read of (groupID, Collection, DocumentID). When true, PrepareShardTransaction
	// must verify that the shard's current committed document matches
	// ExpectedPrevFound / ExpectedPrevDocument and return collections.ErrTxnConflict
	// on mismatch.
	HasExpectedPrev      bool
	ExpectedPrevFound    bool
	ExpectedPrevDocument []byte
}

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
	// GroupID identifies the local Raft group/shard owned by this node. Must be
	// non-empty when SingleOwner is true; otherwise single-owner admission fails
	// closed so a leader of one group can never accept statements routed to
	// another group.
	GroupID string
	// Term identifies the current leadership term for GroupID. Passed as
	// expectedTerm to SubmitReplicatedTransaction so leadership loss or term
	// changes between statement authorization and replicated commit fail closed.
	Term uint64
	// LeaderHint optionally identifies the known primary when Leader is false.
	LeaderHint string
	// Reason provides an optional diagnostic explanation when not admitted.
	Reason string
	// DatabaseWideOwned reports whether the local GroupID is verified to own
	// every collection in the target database (for example, a single-group
	// deployment). Default is false so database-wide $changeStream (aggregate: 1)
	// fails closed unless full-database ownership is explicitly confirmed.
	DatabaseWideOwned bool
	// OwnsDatabase optionally verifies whether the local GroupID owns every
	// collection in dbName. When non-nil, it takes precedence over
	// DatabaseWideOwned for database-wide $changeStream admission.
	OwnsDatabase func(dbName string) bool
}

// ClusterSingleOwnerProvider is an optional extension interface that a
// ClusterSubmitter may implement to explicitly authorize single-owner
// multi-document transactions and $changeStream cursors backed by the node's
// local replicated CollectionManager.
type ClusterSingleOwnerProvider interface {
	ClusterSingleOwnerStatus(ctx context.Context) (ClusterSingleOwnerStatus, error)
	// SubmitReplicatedTransaction atomically replicates and commits tx through
	// the cluster consensus layer for groupID at expectedTerm. In cluster mode,
	// commitTransaction ALWAYS delegates commit execution to this method and
	// never calls tx.Commit directly.
	//
	// writes contains the ordered logical document mutations staged in tx so the
	// consensus submitter can replicate the transaction batch atomically with
	// committing tx on the local CollectionManager.
	SubmitReplicatedTransaction(ctx context.Context, groupID string, expectedTerm uint64, tx *collections.Transaction, writes []ClusterTxnWrite) error
}

func (s *Server) clusterSingleOwnerSupported() bool {
	if s == nil || !s.clusterSubmitterConfigured() {
		return false
	}
	if _, ok := s.ClusterSubmitter.(ClusterMultiShardTxnProvider); ok {
		return true
	}
	if s.Collections == nil {
		return false
	}
	_, ok := s.ClusterSubmitter.(ClusterSingleOwnerProvider)
	return ok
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
	provider, ok := s.ClusterSubmitter.(ClusterSingleOwnerProvider)
	if !ok {
		return ClusterSingleOwnerStatus{}, false, nil
	}
	st, stErr := provider.ClusterSingleOwnerStatus(ctx)
	if stErr != nil {
		return ClusterSingleOwnerStatus{}, true, stErr
	}
	if !st.SingleOwner || strings.TrimSpace(st.GroupID) == "" {
		return st, false, nil
	}
	return st, true, nil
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
	if target.GroupID == "" || target.GroupID != owner.GroupID {
		doc, err2 := mongoTransientTxnError(
			commandCodeNotWritablePrimary,
			"NotWritablePrimary",
			fmt.Sprintf("collection %s.%s routes to group %q, not local owner %q", db, collection, target.GroupID, owner.GroupID),
		)
		return doc, err2, false
	}
	if entry != nil {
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
	if dbWide {
		dbOwned := false
		if st.OwnsDatabase != nil {
			dbOwned = st.OwnsDatabase(db)
		} else {
			dbOwned = st.DatabaseWideOwned
		}
		if !dbOwned {
			doc, err2 := commandError(
				commandCodeBadValue,
				"BadValue",
				"database-wide $changeStream requires verified single-owner database locality",
			)
			return st, doc, err2, false
		}
		return st, nil, nil, true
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
			if target.GroupID == "" || target.GroupID != st.GroupID {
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
