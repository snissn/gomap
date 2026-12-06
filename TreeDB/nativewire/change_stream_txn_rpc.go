package nativewire

import (
	"bytes"
	"context"
	"errors"
	"math"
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

type serverWatch struct {
	mu              sync.Mutex
	stream          *collections.ChangeStream
	hasPendingEvent bool
	pendingEvent    iwire.WatchEventPayload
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
	mu          sync.Mutex
	closed      bool
	nextTxnID   uint64
	txns        map[uint64]*collections.Transaction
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

	for _, tx := range txns {
		if tx != nil {
			_ = tx.Abort()
		}
	}
	for _, w := range watches {
		if w != nil && w.stream != nil {
			_ = w.stream.Close()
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
	ack, err := s.admitMutationAckPolicy(sections)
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
	if _, err := s.satisfyMutationAckPolicyValue(ack, nil); err != nil {
		return nil, err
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
		tw.watches = make(map[uint64]*serverWatch)
	}
	tw.watches[watchID] = &serverWatch{stream: cs}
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
	if w == nil || w.stream == nil {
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
		closed = true
	}
	respBytes := iwire.AppendWatchCloseResponse(nil, iwire.WatchCloseResponse{Closed: closed})
	return iwire.AppendSection(state.responseScratch(), iwire.Section{
		ID:    iwire.SectionWatchPayload,
		Bytes: respBytes,
	})
}
