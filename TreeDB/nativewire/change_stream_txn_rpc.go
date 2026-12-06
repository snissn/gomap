package nativewire

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/snissn/gomap/TreeDB/collections"
	iwire "github.com/snissn/gomap/TreeDB/internal/nativewire"
	"github.com/snissn/gomap/TreeDB/internal/raftcluster"
)

const (
	maxOpenTxnsPerConn    = 256
	maxOpenWatchesPerConn = 256
	defaultWatchMaxBatch  = 64
	maxWatchBatchCap      = 4096
	maxWatchMaxTimeMS     = 60_000
)

// WatchOpenOptions configures Client.WatchOpen.
type WatchOpenOptions struct {
	Collection       string
	CollectionPrefix string
	ResumeAfter      []byte
	StartAfter       []byte
	FullDocument     string
	BufferSize       uint32
}

// WatchOpenResult is returned by Client.WatchOpen.
type WatchOpenResult struct {
	WatchID     uint64
	ResumeToken []byte
}

// WatchEvent is a single change-stream event returned by Client.WatchNext.
type WatchEvent struct {
	Token               []byte
	OperationType       collections.ChangeOperationType
	Collection          string
	ToCollection        string
	DocumentID          []byte
	FullDocument        []byte
	PriorDocument       []byte
	ClusterTimeUnixNano int64
	CommittedLSN        uint64
	FullDocumentNull    bool
}

// WatchNextResult is returned by Client.WatchNext.
type WatchNextResult struct {
	Events               []WatchEvent
	PostBatchResumeToken []byte
}

type serverTxn struct {
	mu             sync.Mutex
	tx             *collections.Transaction
	clusterGroupID string
	clusterTerm    uint64
	writes         []ClusterTxnWrite
	multiShard     *multiShardTxnState
}

func (stx *serverTxn) appendWrite(w ClusterTxnWrite) {
	stx.mu.Lock()
	stx.writes = append(stx.writes, w)
	stx.mu.Unlock()
}

func (stx *serverTxn) snapshotWrites() []ClusterTxnWrite {
	stx.mu.Lock()
	out := append([]ClusterTxnWrite(nil), stx.writes...)
	stx.mu.Unlock()
	return out
}

type serverWatch struct {
	mu              sync.Mutex
	stream          *collections.ChangeStream
	multiGroup      *multiGroupWatchStream
	hasPendingEvent bool
	pendingEvent    iwire.WatchEventPayload
	clusterGroupID  string
	clusterTerm     uint64
}

func (w *serverWatch) takePending() (iwire.WatchEventPayload, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.hasPendingEvent {
		return iwire.WatchEventPayload{}, false
	}
	ev := w.pendingEvent
	w.pendingEvent = iwire.WatchEventPayload{}
	w.hasPendingEvent = false
	return ev, true
}

func (w *serverWatch) setPending(ev iwire.WatchEventPayload) {
	w.mu.Lock()
	w.pendingEvent = ev
	w.hasPendingEvent = true
	w.mu.Unlock()
}

type connTxnWatchState struct {
	mu        sync.Mutex
	closed    bool
	nextTxnID uint64
	txns      map[uint64]*serverTxn
	// recoveryIDs maps connection-local txnIDs to server-owned coordinator
	// txnIDs for unresolved cross-shard 2PC commit/abort recovery entries.
	// The authoritative recovery state lives on the Server and survives client
	// disconnects.
	recoveryIDs map[uint64]string
	nextWatchID uint64
	watches     map[uint64]*serverWatch
}

func (state *connState) ensureTxnWatchState() *connTxnWatchState {
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.txnWatch == nil {
		state.txnWatch = &connTxnWatchState{}
	}
	return state.txnWatch
}

func (state *connState) closeTxnAndWatchState() {
	if state == nil {
		return
	}
	state.mu.Lock()
	tw := state.txnWatch
	state.txnWatch = nil
	state.mu.Unlock()
	if tw == nil {
		return
	}
	tw.mu.Lock()
	tw.closed = true
	txns := tw.txns
	tw.txns = nil
	watches := tw.watches
	tw.watches = nil
	tw.mu.Unlock()

	for _, stx := range txns {
		if stx != nil && stx.tx != nil {
			_ = stx.tx.Abort()
		}
	}
	for _, w := range watches {
		if w != nil {
			if w.stream != nil {
				_ = w.stream.Close()
			}
			if w.multiGroup != nil {
				_ = w.multiGroup.Close()
			}
		}
	}
}

func isTxnOrWatchCommand(id iwire.CommandID) bool {
	switch id {
	case iwire.CommandBeginTxn,
		iwire.CommandTxnGet,
		iwire.CommandTxnPut,
		iwire.CommandTxnDelete,
		iwire.CommandTxnCommit,
		iwire.CommandTxnAbort,
		iwire.CommandWatchOpen,
		iwire.CommandWatchNext,
		iwire.CommandWatchClose:
		return true
	default:
		return false
	}
}

func mapTxnWatchError(err error) error {
	if err == nil {
		return nil
	}
	if _, ok := iwire.ErrorCodeOf(err); ok {
		return err
	}
	switch {
	case errors.Is(err, collections.ErrTxnConflict):
		return protocolError(iwire.ErrCatalogChanged, "%s", err.Error())
	case errors.Is(err, collections.ErrTxnClosed):
		return protocolError(iwire.ErrCursorNotFound, "%s", err.Error())
	case errors.Is(err, collections.ErrTxnReadOnly):
		return protocolError(iwire.ErrReadOnly, "%s", err.Error())
	case errors.Is(err, collections.ErrTxnUnsupportedSchema):
		return protocolError(iwire.ErrUnsupportedFeature, "%s", err.Error())
	case errors.Is(err, collections.ErrChangeStreamHistoryLost):
		return protocolError(iwire.ErrCatalogChanged, "%s", err.Error())
	case errors.Is(err, collections.ErrChangeStreamInvalidToken):
		return protocolError(iwire.ErrInvalidCommand, "%s", err.Error())
	case errors.Is(err, collections.ErrChangeStreamClosed):
		return protocolError(iwire.ErrCursorNotFound, "%s", err.Error())
	default:
		return err
	}
}

func clusterTxnNotLeaderError(op string, status ClusterSingleOwnerStatus) error {
	message := fmt.Sprintf("cluster %s requires leader", op)
	if status.Reason != "" {
		message = status.Reason
	}
	if status.LeaderHint != "" {
		message += "; leader_hint=" + status.LeaderHint
	}
	protoErr := protocolError(iwire.ErrReadOnly, "%s", message)
	if status.LeaderHint != "" {
		return &clusterRouteProtocolError{
			err:        protoErr,
			leaderHint: status.LeaderHint,
		}
	}
	return protoErr
}

func clusterTxnUnsupportedError(op string, status ClusterSingleOwnerStatus) error {
	reason := status.Reason
	if reason == "" {
		reason = fmt.Sprintf("cluster %s requires single-owner group locality", op)
	}
	return protocolError(iwire.ErrUnsupportedFeature, "%s", reason)
}

func (s *Server) clusterTxnWatchProvider(op string) (ClusterTxnWatchProvider, error) {
	provider, ok := s.clusterSubmitter.(ClusterTxnWatchProvider)
	if !ok {
		return nil, protocolError(iwire.ErrUnsupportedFeature, "cluster submitter does not support %s", op)
	}
	return provider, nil
}

// authorizeClusterSingleOwnerLeader verifies that the configured cluster
// submitter implements ClusterTxnWatchProvider and currently holds single-owner
// leadership. Callers MUST invoke this outside tw.mu and w.mu.
func (s *Server) authorizeClusterSingleOwnerLeader(ctx context.Context, op string) (ClusterTxnWatchProvider, ClusterSingleOwnerStatus, error) {
	provider, err := s.clusterTxnWatchProvider(op)
	if err != nil {
		return nil, ClusterSingleOwnerStatus{}, err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	status, err := provider.ClusterSingleOwnerStatus(ctx)
	if err != nil {
		return nil, ClusterSingleOwnerStatus{}, protocolError(iwire.ErrDurabilityUnavailable, "cluster %s owner status unavailable: %v", op, err)
	}
	if !status.SingleOwner || status.GroupID == "" {
		return nil, status, clusterTxnUnsupportedError(op, status)
	}
	if !status.Leader {
		return nil, status, clusterTxnNotLeaderError(op, status)
	}
	return provider, status, nil
}

// verifyClusterCollectionRoute verifies collection route locality when
// ClusterRouteProvider is configured. Callers MUST invoke this outside tw.mu
// and w.mu.
func (s *Server) verifyClusterCollectionRoute(ctx context.Context, expectedGroupID, collection string, cmdID iwire.CommandID, cmdName string) error {
	router, ok := s.clusterSubmitter.(ClusterRouteProvider)
	if !ok || collection == "" {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	req := ClusterRouteRequest{
		Database:    "default",
		Catalog:     "default",
		Collection:  collection,
		CommandID:   cmdID,
		CommandName: cmdName,
		Shape:       ClusterRouteShapeCollection,
	}
	target, err := router.ClusterRoute(ctx, req)
	if err != nil {
		return nativeErrorForRaftClusterSubmit(err)
	}
	if target.GroupID == "" || target.GroupID != expectedGroupID {
		return clusterRouteTargetProtocolError(
			iwire.ErrReadOnly,
			req,
			target,
			"remote_owner_redirect",
			fmt.Sprintf("%s collection %s routes to group %q, not local owner %q", cmdName, collection, target.GroupID, expectedGroupID),
		)
	}
	return nil
}

func (s *Server) verifyClusterWatchLeadership(ctx context.Context, w *serverWatch) error {
	_, status, err := s.authorizeClusterSingleOwnerLeader(ctx, "watch_next")
	if err != nil {
		return err
	}
	if status.GroupID != w.clusterGroupID || status.Term != w.clusterTerm {
		return clusterTxnNotLeaderError("watch_next", ClusterSingleOwnerStatus{
			LeaderHint: status.LeaderHint,
			Reason:     "watch leadership term changed",
		})
	}
	return nil
}

func (s *Server) mapClusterTxnCommitError(ctx context.Context, provider ClusterTxnWatchProvider, err error) error {
	if err == nil {
		return nil
	}
	if _, ok := iwire.ErrorCodeOf(err); ok {
		return err
	}
	if errors.Is(err, ErrClusterTxnSteppedDown) || errors.Is(err, raftcluster.ErrNotLeader) {
		hint := clusterLeaderHint(err)
		if hint == "" && provider != nil {
			if ctx == nil {
				ctx = context.Background()
			}
			if st, stErr := provider.ClusterSingleOwnerStatus(ctx); stErr == nil && st.LeaderHint != "" {
				hint = st.LeaderHint
			}
		}
		return clusterTxnNotLeaderError("txn_commit", ClusterSingleOwnerStatus{
			LeaderHint: hint,
			Reason:     err.Error(),
		})
	}
	if errors.Is(err, raftcluster.ErrCommitAmbiguous) {
		return protocolError(iwire.ErrCommitAmbiguous, "%v", err)
	}
	if mapped := mapTxnWatchError(err); mapped != err {
		return mapped
	}
	return nativeErrorForRaftClusterSubmit(err)
}

func (s *Server) handleTxnOrWatchCommand(ctx context.Context, state *connState, id iwire.CommandID, sections []iwire.Section) ([]byte, error) {
	switch id {
	case iwire.CommandBeginTxn,
		iwire.CommandTxnGet,
		iwire.CommandTxnPut,
		iwire.CommandTxnDelete,
		iwire.CommandTxnCommit,
		iwire.CommandTxnAbort:
		if _, multiShard := s.clusterMultiShardTxnProvider(); !multiShard && s.collections == nil {
			return nil, protocolError(iwire.ErrUnsupportedFeature, "collections manager unavailable")
		}
	case iwire.CommandWatchOpen,
		iwire.CommandWatchNext,
		iwire.CommandWatchClose:
		if _, multiGroup := s.clusterMultiGroupWatchProvider(); !multiGroup && s.collections == nil {
			return nil, protocolError(iwire.ErrUnsupportedFeature, "collections manager unavailable")
		}
	}
	switch id {
	case iwire.CommandBeginTxn:
		return s.handleBeginTxn(ctx, state, sections)
	case iwire.CommandTxnGet:
		return s.handleTxnGet(ctx, state, sections)
	case iwire.CommandTxnPut:
		return s.handleTxnPut(ctx, state, sections)
	case iwire.CommandTxnDelete:
		return s.handleTxnDelete(ctx, state, sections)
	case iwire.CommandTxnCommit:
		return s.handleTxnCommit(ctx, state, sections)
	case iwire.CommandTxnAbort:
		return s.handleTxnAbort(ctx, state, sections)
	case iwire.CommandWatchOpen:
		return s.handleWatchOpen(ctx, state, sections)
	case iwire.CommandWatchNext:
		return s.handleWatchNext(ctx, state, sections)
	case iwire.CommandWatchClose:
		return s.handleWatchClose(state, sections)
	default:
		return nil, protocolError(iwire.ErrInvalidCommand, "unexpected txn/watch command %d", id)
	}
}

func (s *Server) handleBeginTxn(ctx context.Context, state *connState, sections []iwire.Section) ([]byte, error) {
	payload, ok, err := singletonSection(sections, iwire.SectionTxnPayload)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, protocolError(iwire.ErrInvalidCommand, "begin_txn missing txn_payload")
	}
	req, err := iwire.DecodeBeginTxnRequest(payload)
	if err != nil {
		return nil, err
	}
	if _, ok := s.clusterMultiShardTxnProvider(); ok {
		return s.handleMultiShardBeginTxn(state, req)
	}

	var clusterGroupID string
	var clusterTerm uint64
	if s.clusterSubmitter != nil {
		_, status, err := s.authorizeClusterSingleOwnerLeader(ctx, "begin_txn")
		if err != nil {
			return nil, err
		}
		clusterGroupID = status.GroupID
		clusterTerm = status.Term
	}

	tw := state.ensureTxnWatchState()
	tw.mu.Lock()
	if tw.closed {
		tw.mu.Unlock()
		return nil, protocolError(iwire.ErrCanceled, "connection closed")
	}
	if len(tw.txns) >= maxOpenTxnsPerConn {
		tw.mu.Unlock()
		return nil, protocolError(iwire.ErrResourceExhausted, "open transaction limit %d reached", maxOpenTxnsPerConn)
	}
	tw.mu.Unlock()

	tx, err := s.collections.BeginTransaction(collections.TransactionOptions{
		ReadOnly:     req.ReadOnly,
		TrackReadSet: req.TrackReadSet,
	})
	if err != nil {
		return nil, mapTxnWatchError(err)
	}

	tw.mu.Lock()
	if tw.closed {
		tw.mu.Unlock()
		_ = tx.Abort()
		return nil, protocolError(iwire.ErrCanceled, "connection closed")
	}
	if len(tw.txns) >= maxOpenTxnsPerConn {
		tw.mu.Unlock()
		_ = tx.Abort()
		return nil, protocolError(iwire.ErrResourceExhausted, "open transaction limit %d reached", maxOpenTxnsPerConn)
	}
	tw.nextTxnID++
	txnID := tw.nextTxnID
	if tw.txns == nil {
		tw.txns = make(map[uint64]*serverTxn)
	}
	tw.txns[txnID] = &serverTxn{
		tx:             tx,
		clusterGroupID: clusterGroupID,
		clusterTerm:    clusterTerm,
	}
	tw.mu.Unlock()

	respBytes := iwire.AppendBeginTxnResponse(nil, iwire.BeginTxnResponse{TxnID: txnID})
	return iwire.AppendSection(state.responseScratch(), iwire.Section{
		ID:    iwire.SectionTxnPayload,
		Bytes: respBytes,
	})
}

func (tw *connTxnWatchState) lookupTxn(id uint64) (*serverTxn, error) {
	tw.mu.Lock()
	stx := tw.txns[id]
	tw.mu.Unlock()
	if stx == nil || (stx.tx == nil && stx.multiShard == nil) {
		return nil, protocolError(iwire.ErrCursorNotFound, "transaction %d not found", id)
	}
	return stx, nil
}

func (tw *connTxnWatchState) popTxn(id uint64) (*serverTxn, error) {
	tw.mu.Lock()
	stx := tw.txns[id]
	if stx != nil {
		delete(tw.txns, id)
	}
	tw.mu.Unlock()
	if stx == nil || (stx.tx == nil && stx.multiShard == nil) {
		return nil, protocolError(iwire.ErrCursorNotFound, "transaction %d not found", id)
	}
	return stx, nil
}

func (s *Server) handleTxnGet(ctx context.Context, state *connState, sections []iwire.Section) ([]byte, error) {
	payload, ok, err := singletonSection(sections, iwire.SectionTxnPayload)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, protocolError(iwire.ErrInvalidCommand, "txn_get missing txn_payload")
	}
	req, err := iwire.DecodeTxnGetRequest(payload, s.limits)
	if err != nil {
		return nil, err
	}
	stx, err := state.ensureTxnWatchState().lookupTxn(req.TxnID)
	if err != nil {
		return nil, err
	}
	if provider, ok := s.clusterMultiShardTxnProvider(); ok && stx.multiShard != nil {
		return s.handleMultiShardTxnGet(ctx, state, provider, stx, req)
	}
	if s.clusterSubmitter != nil {
		_, status, err := s.authorizeClusterSingleOwnerLeader(ctx, "txn_get")
		if err != nil {
			return nil, err
		}
		if status.GroupID != stx.clusterGroupID || status.Term != stx.clusterTerm {
			return nil, clusterTxnNotLeaderError("txn_get", ClusterSingleOwnerStatus{
				LeaderHint: status.LeaderHint,
				Reason:     "transaction leadership term changed",
			})
		}
		if err := s.verifyClusterCollectionRoute(ctx, stx.clusterGroupID, req.Collection, iwire.CommandTxnGet, "txn_get"); err != nil {
			return nil, err
		}
	}
	doc, found, err := stx.tx.GetInto(req.Collection, req.DocID, nil)
	if err != nil {
		return nil, mapTxnWatchError(err)
	}
	respBytes := iwire.AppendTxnGetResponse(nil, iwire.TxnGetResponse{
		Found: found,
		Doc:   doc,
	})
	return iwire.AppendSection(state.responseScratch(), iwire.Section{
		ID:    iwire.SectionTxnPayload,
		Bytes: respBytes,
	})
}

func (s *Server) handleTxnPut(ctx context.Context, state *connState, sections []iwire.Section) ([]byte, error) {
	payload, ok, err := singletonSection(sections, iwire.SectionTxnPayload)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, protocolError(iwire.ErrInvalidCommand, "txn_put missing txn_payload")
	}
	req, err := iwire.DecodeTxnPutRequest(payload, s.limits)
	if err != nil {
		return nil, err
	}
	stx, err := state.ensureTxnWatchState().lookupTxn(req.TxnID)
	if err != nil {
		return nil, err
	}
	if provider, ok := s.clusterMultiShardTxnProvider(); ok && stx.multiShard != nil {
		return s.handleMultiShardTxnPut(ctx, state, provider, stx, req)
	}
	if s.clusterSubmitter != nil {
		_, status, err := s.authorizeClusterSingleOwnerLeader(ctx, "txn_put")
		if err != nil {
			return nil, err
		}
		if status.GroupID != stx.clusterGroupID || status.Term != stx.clusterTerm {
			return nil, clusterTxnNotLeaderError("txn_put", ClusterSingleOwnerStatus{
				LeaderHint: status.LeaderHint,
				Reason:     "transaction leadership term changed",
			})
		}
		if err := s.verifyClusterCollectionRoute(ctx, stx.clusterGroupID, req.Collection, iwire.CommandTxnPut, "txn_put"); err != nil {
			return nil, err
		}
	}
	var resp iwire.TxnPutResponse
	var writeOp ClusterTxnWriteOp
	switch req.Mode {
	case iwire.TxnPutModeInsert:
		if _, err := stx.tx.Insert(req.Collection, req.DocID, req.Doc); err != nil {
			return nil, mapTxnWatchError(err)
		}
		resp = iwire.TxnPutResponse{Found: true, Modified: true}
		writeOp = ClusterTxnWritePut
	case iwire.TxnPutModeReplace:
		existed, err := stx.tx.Replace(req.Collection, req.DocID, req.Doc)
		if err != nil {
			return nil, mapTxnWatchError(err)
		}
		resp = iwire.TxnPutResponse{Found: existed, Modified: existed}
		if existed {
			writeOp = ClusterTxnWritePut
		}
	case iwire.TxnPutModeUpdate:
		found, modified, err := stx.tx.Update(req.Collection, req.DocID, func(current []byte) ([]byte, bool, error) {
			if bytes.Equal(current, req.Doc) {
				return current, false, nil
			}
			return req.Doc, true, nil
		})
		if err != nil {
			return nil, mapTxnWatchError(err)
		}
		resp = iwire.TxnPutResponse{Found: found, Modified: modified}
		if modified {
			writeOp = ClusterTxnWriteUpdate
		}
	default:
		return nil, protocolError(iwire.ErrInvalidCommand, "unknown txn_put mode %d", req.Mode)
	}
	if s.clusterSubmitter != nil && writeOp != 0 {
		stx.appendWrite(ClusterTxnWrite{
			Collection: req.Collection,
			DocumentID: bytes.Clone(req.DocID),
			Document:   bytes.Clone(req.Doc),
			Op:         writeOp,
		})
	}
	respBytes := iwire.AppendTxnPutResponse(nil, resp)
	return iwire.AppendSection(state.responseScratch(), iwire.Section{
		ID:    iwire.SectionTxnPayload,
		Bytes: respBytes,
	})
}

func (s *Server) handleTxnDelete(ctx context.Context, state *connState, sections []iwire.Section) ([]byte, error) {
	payload, ok, err := singletonSection(sections, iwire.SectionTxnPayload)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, protocolError(iwire.ErrInvalidCommand, "txn_delete missing txn_payload")
	}
	req, err := iwire.DecodeTxnDeleteRequest(payload, s.limits)
	if err != nil {
		return nil, err
	}
	stx, err := state.ensureTxnWatchState().lookupTxn(req.TxnID)
	if err != nil {
		return nil, err
	}
	if provider, ok := s.clusterMultiShardTxnProvider(); ok && stx.multiShard != nil {
		return s.handleMultiShardTxnDelete(ctx, state, provider, stx, req)
	}
	if s.clusterSubmitter != nil {
		_, status, err := s.authorizeClusterSingleOwnerLeader(ctx, "txn_delete")
		if err != nil {
			return nil, err
		}
		if status.GroupID != stx.clusterGroupID || status.Term != stx.clusterTerm {
			return nil, clusterTxnNotLeaderError("txn_delete", ClusterSingleOwnerStatus{
				LeaderHint: status.LeaderHint,
				Reason:     "transaction leadership term changed",
			})
		}
		if err := s.verifyClusterCollectionRoute(ctx, stx.clusterGroupID, req.Collection, iwire.CommandTxnDelete, "txn_delete"); err != nil {
			return nil, err
		}
	}
	deleted, err := stx.tx.Delete(req.Collection, req.DocID)
	if err != nil {
		return nil, mapTxnWatchError(err)
	}
	if s.clusterSubmitter != nil && deleted {
		stx.appendWrite(ClusterTxnWrite{
			Collection: req.Collection,
			DocumentID: bytes.Clone(req.DocID),
			Op:         ClusterTxnWriteDelete,
		})
	}
	respBytes := iwire.AppendTxnDeleteResponse(nil, iwire.TxnDeleteResponse{Deleted: deleted})
	return iwire.AppendSection(state.responseScratch(), iwire.Section{
		ID:    iwire.SectionTxnPayload,
		Bytes: respBytes,
	})
}

func (s *Server) admitClusterTxnAckPolicy(sections []iwire.Section) (iwire.AckPolicy, error) {
	fallback := iwire.AckRaftCommitted
	switch s.defaultAckPolicy {
	case 0, iwire.AckVisible, iwire.AckRaftCommitted:
		fallback = iwire.AckRaftCommitted
	default:
		fallback = s.defaultAckPolicy
	}
	ack, err := ackPolicyFromSections(sections, fallback)
	if err != nil {
		return 0, err
	}
	switch ack {
	case iwire.AckVisible, iwire.AckRaftCommitted, iwire.AckFlushed:
		return ack, nil
	case iwire.AckSynced:
		if err := s.admitSyncedAck(); err != nil {
			return 0, err
		}
		return ack, nil
	default:
		return 0, protocolError(iwire.ErrInvalidCommand, "unsupported ack policy %d", ack)
	}
}

func (s *Server) handleTxnCommit(ctx context.Context, state *connState, sections []iwire.Section) ([]byte, error) {
	payload, ok, err := singletonSection(sections, iwire.SectionTxnPayload)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, protocolError(iwire.ErrInvalidCommand, "txn_commit missing txn_payload")
	}
	req, err := iwire.DecodeTxnCommitRequest(payload)
	if err != nil {
		return nil, err
	}
	if provider, ok := s.clusterMultiShardTxnProvider(); ok {
		return s.handleMultiShardTxnCommit(ctx, state, provider, req, sections)
	}
	if s.clusterSubmitter != nil {
		ack, err := s.admitClusterTxnAckPolicy(sections)
		if err != nil {
			return nil, err
		}
		provider, status, err := s.authorizeClusterSingleOwnerLeader(ctx, "txn_commit")
		if err != nil {
			return nil, err
		}
		stx, err := state.ensureTxnWatchState().popTxn(req.TxnID)
		if err != nil {
			return nil, err
		}
		if status.GroupID != stx.clusterGroupID || status.Term != stx.clusterTerm {
			_ = stx.tx.Abort()
			return nil, clusterTxnNotLeaderError("txn_commit", ClusterSingleOwnerStatus{
				LeaderHint: status.LeaderHint,
				Reason:     "transaction leadership term changed",
			})
		}
		writes := stx.snapshotWrites()
		if err := provider.SubmitReplicatedTransaction(ctx, stx.clusterGroupID, stx.clusterTerm, stx.tx, writes); err != nil {
			_ = stx.tx.Abort()
			return nil, s.mapClusterTxnCommitError(ctx, provider, err)
		}
		if ack == iwire.AckFlushed || ack == iwire.AckSynced {
			if _, err := s.satisfyMutationAckPolicyValue(ack, nil); err != nil {
				return nil, err
			}
		}
		return iwire.AppendSection(state.responseScratch(), iwire.Section{
			ID: iwire.SectionTxnPayload,
		})
	}
	ack, err := s.admitMutationAckPolicy(sections)
	if err != nil {
		return nil, err
	}
	stx, err := state.ensureTxnWatchState().popTxn(req.TxnID)
	if err != nil {
		return nil, err
	}
	if err := stx.tx.Commit(ctx); err != nil {
		return nil, mapTxnWatchError(err)
	}
	if _, err := s.satisfyMutationAckPolicyValue(ack, nil); err != nil {
		return nil, err
	}
	return iwire.AppendSection(state.responseScratch(), iwire.Section{
		ID: iwire.SectionTxnPayload,
	})
}

func (s *Server) handleTxnAbort(ctx context.Context, state *connState, sections []iwire.Section) ([]byte, error) {
	payload, ok, err := singletonSection(sections, iwire.SectionTxnPayload)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, protocolError(iwire.ErrInvalidCommand, "txn_abort missing txn_payload")
	}
	req, err := iwire.DecodeTxnAbortRequest(payload)
	if err != nil {
		return nil, err
	}
	if provider, ok := s.clusterMultiShardTxnProvider(); ok {
		return s.handleMultiShardTxnAbort(ctx, state, provider, req)
	}
	stx, err := state.ensureTxnWatchState().popTxn(req.TxnID)
	if err != nil {
		return nil, err
	}
	if err := stx.tx.Abort(); err != nil {
		return nil, mapTxnWatchError(err)
	}
	return iwire.AppendSection(state.responseScratch(), iwire.Section{
		ID: iwire.SectionTxnPayload,
	})
}

func (s *Server) handleWatchOpen(ctx context.Context, state *connState, sections []iwire.Section) ([]byte, error) {
	payload, ok, err := singletonSection(sections, iwire.SectionWatchPayload)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, protocolError(iwire.ErrInvalidCommand, "watch_open missing watch_payload")
	}
	req, err := iwire.DecodeWatchOpenRequest(payload, s.limits)
	if err != nil {
		return nil, err
	}
	if provider, ok := s.clusterMultiGroupWatchProvider(); ok {
		return s.handleMultiGroupWatchOpen(ctx, state, provider, req)
	}

	var clusterGroupID string
	var clusterTerm uint64
	if s.clusterSubmitter != nil {
		_, status, err := s.authorizeClusterSingleOwnerLeader(ctx, "watch_open")
		if err != nil {
			return nil, err
		}
		if req.Collection != "" {
			if err := s.verifyClusterCollectionRoute(ctx, status.GroupID, req.Collection, iwire.CommandWatchOpen, "watch_open"); err != nil {
				return nil, err
			}
		} else {
			owned := status.DatabaseWideOwned
			if status.OwnsPrefix != nil {
				owned = status.OwnsPrefix(req.CollectionPrefix)
			}
			if !owned {
				if req.CollectionPrefix != "" {
					return nil, protocolError(iwire.ErrUnsupportedFeature, "prefix watch %q requires verified single-owner locality", req.CollectionPrefix)
				}
				return nil, protocolError(iwire.ErrUnsupportedFeature, "database-wide watch requires verified single-owner locality")
			}
		}
		clusterGroupID = status.GroupID
		clusterTerm = status.Term
	}

	tw := state.ensureTxnWatchState()
	tw.mu.Lock()
	if tw.closed {
		tw.mu.Unlock()
		return nil, protocolError(iwire.ErrCanceled, "connection closed")
	}
	if len(tw.watches) >= maxOpenWatchesPerConn {
		tw.mu.Unlock()
		return nil, protocolError(iwire.ErrResourceExhausted, "open watch limit %d reached", maxOpenWatchesPerConn)
	}
	tw.mu.Unlock()

	opts := collections.WatchOptions{
		Collection:       req.Collection,
		CollectionPrefix: req.CollectionPrefix,
		FullDocument:     req.FullDocument,
		BufferSize:       int(req.BufferSize),
	}
	if len(req.ResumeAfter) > 0 {
		tok, err := collections.ParseChangeResumeTokenBytes(req.ResumeAfter)
		if err != nil {
			return nil, mapTxnWatchError(err)
		}
		opts.ResumeAfter = &tok
	}
	if len(req.StartAfter) > 0 {
		tok, err := collections.ParseChangeResumeTokenBytes(req.StartAfter)
		if err != nil {
			return nil, mapTxnWatchError(err)
		}
		opts.StartAfter = &tok
	}

	cs, err := s.collections.Watch(ctx, opts)
	if err != nil {
		return nil, mapTxnWatchError(err)
	}

	tw.mu.Lock()
	if tw.closed {
		tw.mu.Unlock()
		_ = cs.Close()
		return nil, protocolError(iwire.ErrCanceled, "connection closed")
	}
	if len(tw.watches) >= maxOpenWatchesPerConn {
		tw.mu.Unlock()
		_ = cs.Close()
		return nil, protocolError(iwire.ErrResourceExhausted, "open watch limit %d reached", maxOpenWatchesPerConn)
	}
	tw.nextWatchID++
	watchID := tw.nextWatchID
	if tw.watches == nil {
		tw.watches = make(map[uint64]*serverWatch)
	}
	tw.watches[watchID] = &serverWatch{
		stream:         cs,
		clusterGroupID: clusterGroupID,
		clusterTerm:    clusterTerm,
	}
	tw.mu.Unlock()

	respBytes := iwire.AppendWatchOpenResponse(nil, iwire.WatchOpenResponse{
		WatchID:     watchID,
		ResumeToken: cs.LatestScannedToken().EncodeBytes(),
	})
	return iwire.AppendSection(state.responseScratch(), iwire.Section{
		ID:    iwire.SectionWatchPayload,
		Bytes: respBytes,
	})
}

func (tw *connTxnWatchState) lookupWatch(id uint64) (*serverWatch, error) {
	tw.mu.Lock()
	w := tw.watches[id]
	tw.mu.Unlock()
	if w == nil || (w.stream == nil && w.multiGroup == nil) {
		return nil, protocolError(iwire.ErrCursorNotFound, "watch %d not found", id)
	}
	return w, nil
}

func watchWaitBaseContext(ctx context.Context, state *connState) (context.Context, func()) {
	if state == nil || state.ctx == nil || ctx == state.ctx {
		return ctx, func() {}
	}
	merged, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(state.ctx, cancel)
	return merged, func() {
		stop()
		cancel()
	}
}

func lenPrefixedEncodedLen(n int) int {
	return uvarintEncodedLen(uint64(n)) + n
}

func encodedWatchEventSize(ev iwire.WatchEventPayload) int {
	return lenPrefixedEncodedLen(len(ev.Token)) +
		lenPrefixedEncodedLen(len(ev.OperationType)) +
		lenPrefixedEncodedLen(len(ev.Collection)) +
		lenPrefixedEncodedLen(len(ev.ToCollection)) +
		lenPrefixedEncodedLen(len(ev.DocumentID)) +
		lenPrefixedEncodedLen(len(ev.FullDocument)) +
		lenPrefixedEncodedLen(len(ev.PriorDocument)) +
		uvarintEncodedLen(uint64(ev.ClusterTimeUnixNano)) +
		uvarintEncodedLen(ev.CommittedLSN) +
		1
}

func (s *Server) watchNextPayloadBudget() int {
	limit := s.limits.MaxSectionLen
	if limit == 0 {
		limit = iwire.DefaultLimits().MaxSectionLen
	}
	if s.limits.MaxFrameSize > uint64(iwire.FrameHeaderLenV1)+64 {
		frameBudget := s.limits.MaxFrameSize - uint64(iwire.FrameHeaderLenV1) - 64
		if frameBudget < limit {
			limit = frameBudget
		}
	}
	const overheadReserve = 4096
	if limit > overheadReserve {
		limit -= overheadReserve
	} else if limit > 256 {
		limit -= 256
	}
	if limit > uint64(math.MaxInt) {
		return math.MaxInt
	}
	return int(limit)
}

func changeEventToWirePayload(ev collections.ChangeEvent) iwire.WatchEventPayload {
	var clusterTimeNano int64
	if !ev.ClusterTime.IsZero() {
		clusterTimeNano = ev.ClusterTime.UnixNano()
	}
	return iwire.WatchEventPayload{
		Token:               ev.Token.EncodeBytes(),
		OperationType:       string(ev.OperationType),
		Collection:          ev.Collection,
		ToCollection:        ev.ToCollection,
		DocumentID:          ev.DocumentID,
		FullDocument:        ev.FullDocument,
		PriorDocument:       ev.PriorDocument,
		ClusterTimeUnixNano: clusterTimeNano,
		CommittedLSN:        ev.CommittedLSN,
		FullDocumentNull:    ev.FullDocumentNull,
	}
}

func (s *Server) handleWatchNext(ctx context.Context, state *connState, sections []iwire.Section) ([]byte, error) {
	payload, ok, err := singletonSection(sections, iwire.SectionWatchPayload)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, protocolError(iwire.ErrInvalidCommand, "watch_next missing watch_payload")
	}
	req, err := iwire.DecodeWatchNextRequest(payload)
	if err != nil {
		return nil, err
	}
	w, err := state.ensureTxnWatchState().lookupWatch(req.WatchID)
	if err != nil {
		return nil, err
	}
	if w.multiGroup != nil {
		return s.handleMultiGroupWatchNext(ctx, state, w, req)
	}
	if s.clusterSubmitter != nil {
		if err := s.verifyClusterWatchLeadership(ctx, w); err != nil {
			return nil, err
		}
	}

	maxBatch := int(req.MaxBatch)
	if maxBatch <= 0 {
		maxBatch = defaultWatchMaxBatch
	}
	if maxBatch > maxWatchBatchCap {
		maxBatch = maxWatchBatchCap
	}

	budget := s.watchNextPayloadBudget()
	var events []iwire.WatchEventPayload
	usedBytes := 0
	deferred := false

	tryAddEvent := func(ev iwire.WatchEventPayload) (bool, error) {
		evSize := encodedWatchEventSize(ev)
		if len(events) == 0 {
			if evSize > budget {
				w.setPending(ev)
				return false, protocolError(iwire.ErrResourceExhausted, "watch_next event encoded size %d exceeds response budget %d", evSize, budget)
			}
			events = append(events, ev)
			usedBytes = evSize
			return true, nil
		}
		if usedBytes+evSize > budget {
			w.setPending(ev)
			deferred = true
			return false, nil
		}
		events = append(events, ev)
		usedBytes += evSize
		return true, nil
	}

	if pendingEv, ok := w.takePending(); ok {
		if _, addErr := tryAddEvent(pendingEv); addErr != nil {
			return nil, addErr
		}
	}

	for len(events) < maxBatch && !deferred {
		ev, ok, err := w.stream.TryNext()
		if err != nil {
			if len(events) > 0 {
				break
			}
			return nil, mapTxnWatchError(err)
		}
		if !ok {
			break
		}
		added, addErr := tryAddEvent(changeEventToWirePayload(ev))
		if addErr != nil {
			return nil, addErr
		}
		if !added {
			break
		}
	}

	if len(events) == 0 && req.MaxTimeMS > 0 {
		baseCtx, baseCancel := watchWaitBaseContext(ctx, state)
		defer baseCancel()
		waitMS := req.MaxTimeMS
		if waitMS > maxWatchMaxTimeMS {
			waitMS = maxWatchMaxTimeMS
		}
		waitCtx, cancel := context.WithTimeout(baseCtx, time.Duration(waitMS)*time.Millisecond)
		ev, err := w.stream.Next(waitCtx)
		cancel()
		if err == nil {
			added, addErr := tryAddEvent(changeEventToWirePayload(ev))
			if addErr != nil {
				return nil, addErr
			}
			if added {
				for len(events) < maxBatch && !deferred {
					nextEv, ok, nextErr := w.stream.TryNext()
					if !ok || nextErr != nil {
						break
					}
					addedNext, addNextErr := tryAddEvent(changeEventToWirePayload(nextEv))
					if addNextErr != nil {
						return nil, addNextErr
					}
					if !addedNext {
						break
					}
				}
			}
		} else if !errors.Is(err, context.DeadlineExceeded) || baseCtx.Err() != nil {
			return nil, mapTxnWatchError(err)
		}
		if s.clusterSubmitter != nil && len(events) == 0 {
			if err := s.verifyClusterWatchLeadership(ctx, w); err != nil {
				return nil, err
			}
		}
	}

	var postToken []byte
	if deferred && len(events) > 0 {
		postToken = events[len(events)-1].Token
	} else {
		postToken = w.stream.LatestScannedToken().EncodeBytes()
	}
	respBytes := iwire.AppendWatchNextResponse(nil, iwire.WatchNextResponse{
		PostBatchResumeToken: postToken,
		Events:               events,
	})
	return iwire.AppendSection(state.responseScratch(), iwire.Section{
		ID:    iwire.SectionWatchPayload,
		Bytes: respBytes,
	})
}

func (s *Server) handleWatchClose(state *connState, sections []iwire.Section) ([]byte, error) {
	payload, ok, err := singletonSection(sections, iwire.SectionWatchPayload)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, protocolError(iwire.ErrInvalidCommand, "watch_close missing watch_payload")
	}
	req, err := iwire.DecodeWatchCloseRequest(payload)
	if err != nil {
		return nil, err
	}
	tw := state.ensureTxnWatchState()
	tw.mu.Lock()
	w := tw.watches[req.WatchID]
	if w != nil {
		delete(tw.watches, req.WatchID)
	}
	tw.mu.Unlock()

	closed := false
	if w != nil {
		if w.stream != nil {
			_ = w.stream.Close()
		}
		if w.multiGroup != nil {
			_ = w.multiGroup.Close()
		}
		closed = true
	}
	respBytes := iwire.AppendWatchCloseResponse(nil, iwire.WatchCloseResponse{Closed: closed})
	return iwire.AppendSection(state.responseScratch(), iwire.Section{
		ID:    iwire.SectionWatchPayload,
		Bytes: respBytes,
	})
}
