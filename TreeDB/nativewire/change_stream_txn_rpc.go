package nativewire

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"time"

	"github.com/snissn/gomap/TreeDB/collections"
	iwire "github.com/snissn/gomap/TreeDB/internal/nativewire"
)

const (
	maxOpenTxnsPerConn    = 256
	maxOpenWatchesPerConn = 256
	defaultWatchMaxBatch  = 64
	maxWatchBatchCap      = 4096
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

type connTxnWatchState struct {
	mu          sync.Mutex
	closed      bool
	nextTxnID   uint64
	txns        map[uint64]*collections.Transaction
	nextWatchID uint64
	watches     map[uint64]*collections.ChangeStream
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

	for _, tx := range txns {
		if tx != nil {
			_ = tx.Abort()
		}
	}
	for _, cs := range watches {
		if cs != nil {
			_ = cs.Close()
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

func (s *Server) handleTxnOrWatchCommand(ctx context.Context, state *connState, id iwire.CommandID, sections []iwire.Section) ([]byte, error) {
	if s.collections == nil {
		return nil, protocolError(iwire.ErrUnsupportedFeature, "collections manager unavailable")
	}
	switch id {
	case iwire.CommandBeginTxn:
		return s.handleBeginTxn(state, sections)
	case iwire.CommandTxnGet:
		return s.handleTxnGet(state, sections)
	case iwire.CommandTxnPut:
		return s.handleTxnPut(state, sections)
	case iwire.CommandTxnDelete:
		return s.handleTxnDelete(state, sections)
	case iwire.CommandTxnCommit:
		return s.handleTxnCommit(ctx, state, sections)
	case iwire.CommandTxnAbort:
		return s.handleTxnAbort(state, sections)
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

func (s *Server) handleBeginTxn(state *connState, sections []iwire.Section) ([]byte, error) {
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
		tw.txns = make(map[uint64]*collections.Transaction)
	}
	tw.txns[txnID] = tx
	tw.mu.Unlock()

	respBytes := iwire.AppendBeginTxnResponse(nil, iwire.BeginTxnResponse{TxnID: txnID})
	return iwire.AppendSection(state.responseScratch(), iwire.Section{
		ID:    iwire.SectionTxnPayload,
		Bytes: respBytes,
	})
}

func (tw *connTxnWatchState) lookupTxn(id uint64) (*collections.Transaction, error) {
	tw.mu.Lock()
	tx := tw.txns[id]
	tw.mu.Unlock()
	if tx == nil {
		return nil, protocolError(iwire.ErrCursorNotFound, "transaction %d not found", id)
	}
	return tx, nil
}

func (tw *connTxnWatchState) popTxn(id uint64) (*collections.Transaction, error) {
	tw.mu.Lock()
	tx := tw.txns[id]
	if tx != nil {
		delete(tw.txns, id)
	}
	tw.mu.Unlock()
	if tx == nil {
		return nil, protocolError(iwire.ErrCursorNotFound, "transaction %d not found", id)
	}
	return tx, nil
}

func (s *Server) handleTxnGet(state *connState, sections []iwire.Section) ([]byte, error) {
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
	tx, err := state.ensureTxnWatchState().lookupTxn(req.TxnID)
	if err != nil {
		return nil, err
	}
	doc, found, err := tx.GetInto(req.Collection, req.DocID, nil)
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

func (s *Server) handleTxnPut(state *connState, sections []iwire.Section) ([]byte, error) {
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
	tx, err := state.ensureTxnWatchState().lookupTxn(req.TxnID)
	if err != nil {
		return nil, err
	}
	var resp iwire.TxnPutResponse
	switch req.Mode {
	case iwire.TxnPutModeInsert:
		if _, err := tx.Insert(req.Collection, req.DocID, req.Doc); err != nil {
			return nil, mapTxnWatchError(err)
		}
		resp = iwire.TxnPutResponse{Found: true, Modified: true}
	case iwire.TxnPutModeReplace:
		existed, err := tx.Replace(req.Collection, req.DocID, req.Doc)
		if err != nil {
			return nil, mapTxnWatchError(err)
		}
		resp = iwire.TxnPutResponse{Found: existed, Modified: existed}
	case iwire.TxnPutModeUpdate:
		found, modified, err := tx.Update(req.Collection, req.DocID, func(current []byte) ([]byte, bool, error) {
			if bytes.Equal(current, req.Doc) {
				return current, false, nil
			}
			return req.Doc, true, nil
		})
		if err != nil {
			return nil, mapTxnWatchError(err)
		}
		resp = iwire.TxnPutResponse{Found: found, Modified: modified}
	default:
		return nil, protocolError(iwire.ErrInvalidCommand, "unknown txn_put mode %d", req.Mode)
	}
	respBytes := iwire.AppendTxnPutResponse(nil, resp)
	return iwire.AppendSection(state.responseScratch(), iwire.Section{
		ID:    iwire.SectionTxnPayload,
		Bytes: respBytes,
	})
}

func (s *Server) handleTxnDelete(state *connState, sections []iwire.Section) ([]byte, error) {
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
	tx, err := state.ensureTxnWatchState().lookupTxn(req.TxnID)
	if err != nil {
		return nil, err
	}
	deleted, err := tx.Delete(req.Collection, req.DocID)
	if err != nil {
		return nil, mapTxnWatchError(err)
	}
	respBytes := iwire.AppendTxnDeleteResponse(nil, iwire.TxnDeleteResponse{Deleted: deleted})
	return iwire.AppendSection(state.responseScratch(), iwire.Section{
		ID:    iwire.SectionTxnPayload,
		Bytes: respBytes,
	})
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
	tx, err := state.ensureTxnWatchState().popTxn(req.TxnID)
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, mapTxnWatchError(err)
	}
	return iwire.AppendSection(state.responseScratch(), iwire.Section{
		ID: iwire.SectionTxnPayload,
	})
}

func (s *Server) handleTxnAbort(state *connState, sections []iwire.Section) ([]byte, error) {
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
	tx, err := state.ensureTxnWatchState().popTxn(req.TxnID)
	if err != nil {
		return nil, err
	}
	if err := tx.Abort(); err != nil {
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
		tw.watches = make(map[uint64]*collections.ChangeStream)
	}
	tw.watches[watchID] = cs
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

func (tw *connTxnWatchState) lookupWatch(id uint64) (*collections.ChangeStream, error) {
	tw.mu.Lock()
	cs := tw.watches[id]
	tw.mu.Unlock()
	if cs == nil {
		return nil, protocolError(iwire.ErrCursorNotFound, "watch %d not found", id)
	}
	return cs, nil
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
	cs, err := state.ensureTxnWatchState().lookupWatch(req.WatchID)
	if err != nil {
		return nil, err
	}

	maxBatch := int(req.MaxBatch)
	if maxBatch <= 0 {
		maxBatch = defaultWatchMaxBatch
	}
	if maxBatch > maxWatchBatchCap {
		maxBatch = maxWatchBatchCap
	}

	var events []iwire.WatchEventPayload
	for len(events) < maxBatch {
		ev, ok, err := cs.TryNext()
		if err != nil {
			if len(events) > 0 {
				break
			}
			return nil, mapTxnWatchError(err)
		}
		if !ok {
			break
		}
		events = append(events, changeEventToWirePayload(ev))
	}

	if len(events) == 0 && req.MaxTimeMS > 0 {
		waitCtx, cancel := context.WithTimeout(ctx, time.Duration(req.MaxTimeMS)*time.Millisecond)
		ev, err := cs.Next(waitCtx)
		cancel()
		if err == nil {
			events = append(events, changeEventToWirePayload(ev))
			for len(events) < maxBatch {
				nextEv, ok, nextErr := cs.TryNext()
				if !ok || nextErr != nil {
					break
				}
				events = append(events, changeEventToWirePayload(nextEv))
			}
		} else if !errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
			return nil, mapTxnWatchError(err)
		}
	}

	postToken := cs.LatestScannedToken().EncodeBytes()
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
	cs := tw.watches[req.WatchID]
	if cs != nil {
		delete(tw.watches, req.WatchID)
	}
	tw.mu.Unlock()

	closed := false
	if cs != nil {
		_ = cs.Close()
		closed = true
	}
	respBytes := iwire.AppendWatchCloseResponse(nil, iwire.WatchCloseResponse{Closed: closed})
	return iwire.AppendSection(state.responseScratch(), iwire.Section{
		ID:    iwire.SectionWatchPayload,
		Bytes: respBytes,
	})
}
