package nativewire

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/snissn/gomap/TreeDB/collections"
	iwire "github.com/snissn/gomap/TreeDB/internal/nativewire"
	"github.com/snissn/gomap/TreeDB/internal/raftcluster"
)

const (
	multiShard2PCMaxConcurrency         = 8
	compositeResumeTokenVersion    byte = 2
	singleShardResumeTokenBytes         = 13
	multiGroupMaxReconnectAttempts      = 3
	defaultNativeWireDatabase           = "default"
	multiShardRecoveryPollInterval      = 25 * time.Millisecond
	maxMultiShardTerminalOutcomes       = 4096
)

var multiShardInitialAbortTimeout = 2 * time.Second

type multiShardTerminalOutcome struct {
	committed    bool
	participants []ShardParticipant
}

type serverMultiShardRecovery struct {
	mu            sync.Mutex
	entries       map[string]*multiShard2PCState
	terminal      map[string]multiShardTerminalOutcome
	terminalOrder []string
	running       bool
}

func (reg *serverMultiShardRecovery) recordTerminalLocked(txnID string, outcome multiShardTerminalOutcome) {
	if txnID == "" {
		return
	}
	if reg.terminal == nil {
		reg.terminal = make(map[string]multiShardTerminalOutcome)
	}
	if _, exists := reg.terminal[txnID]; !exists {
		reg.terminalOrder = append(reg.terminalOrder, txnID)
	}
	reg.terminal[txnID] = outcome
	for len(reg.terminalOrder) > maxMultiShardTerminalOutcomes {
		oldest := reg.terminalOrder[0]
		reg.terminalOrder = reg.terminalOrder[1:]
		delete(reg.terminal, oldest)
	}
}

var serverMultiShardRecoveryMap sync.Map // *Server -> *serverMultiShardRecovery

func (s *Server) multiShardRecoveryRegistry(create bool) *serverMultiShardRecovery {
	if s == nil {
		return nil
	}
	if existing, ok := serverMultiShardRecoveryMap.Load(s); ok {
		return existing.(*serverMultiShardRecovery)
	}
	if !create || s.closed.Load() {
		return nil
	}
	reg := &serverMultiShardRecovery{
		entries:  make(map[string]*multiShard2PCState),
		terminal: make(map[string]multiShardTerminalOutcome),
	}
	actual, loaded := serverMultiShardRecoveryMap.LoadOrStore(s, reg)
	if !loaded {
		if s.closed.Load() {
			serverMultiShardRecoveryMap.Delete(s)
			return nil
		}
		if done := s.cursorReaperDone; done != nil {
			s.connWG.Add(1)
			go func() {
				defer s.connWG.Done()
				<-done
				serverMultiShardRecoveryMap.Delete(s)
			}()
		}
	}
	return actual.(*serverMultiShardRecovery)
}

func (s *Server) retainMultiShardRecovery(provider ClusterMultiShardTxnProvider, state *multiShard2PCState) {
	if s == nil || state == nil || state.txnID == "" {
		return
	}
	reg := s.multiShardRecoveryRegistry(true)
	if reg == nil {
		return
	}
	reg.mu.Lock()
	reg.entries[state.txnID] = state
	startLoop := !reg.running && provider != nil && !s.closed.Load()
	if startLoop {
		reg.running = true
		s.connWG.Add(1)
	}
	reg.mu.Unlock()

	if startLoop {
		go s.runMultiShardRecoveryLoop(reg, provider)
	}
}

func (s *Server) lookupMultiShardRecoveryOrTerminal(coordTxnID string) (*multiShard2PCState, multiShardTerminalOutcome, bool) {
	reg := s.multiShardRecoveryRegistry(false)
	if reg == nil || coordTxnID == "" {
		return nil, multiShardTerminalOutcome{}, false
	}
	reg.mu.Lock()
	rec := reg.entries[coordTxnID]
	term, hasTerm := reg.terminal[coordTxnID]
	reg.mu.Unlock()
	return rec, term, hasTerm
}

func (s *Server) retireMultiShardRecovery(coordTxnID string, committed bool, participants []ShardParticipant) {
	if coordTxnID == "" {
		return
	}
	reg := s.multiShardRecoveryRegistry(true)
	if reg == nil {
		return
	}
	reg.mu.Lock()
	delete(reg.entries, coordTxnID)
	reg.recordTerminalLocked(coordTxnID, multiShardTerminalOutcome{
		committed:    committed,
		participants: append([]ShardParticipant(nil), participants...),
	})
	reg.mu.Unlock()
}

func (s *Server) multiShardRecoveryCount() int {
	reg := s.multiShardRecoveryRegistry(false)
	if reg == nil {
		return 0
	}
	reg.mu.Lock()
	n := len(reg.entries)
	reg.mu.Unlock()
	return n
}

func (s *Server) runMultiShardRecoveryLoop(reg *serverMultiShardRecovery, provider ClusterMultiShardTxnProvider) {
	defer s.connWG.Done()
	ticker := time.NewTicker(multiShardRecoveryPollInterval)
	defer ticker.Stop()

	for {
		if s.closed.Load() {
			reg.mu.Lock()
			reg.running = false
			reg.mu.Unlock()
			serverMultiShardRecoveryMap.Delete(s)
			return
		}

		reg.mu.Lock()
		if len(reg.entries) == 0 {
			reg.running = false
			reg.mu.Unlock()
			return
		}
		snapshot := make([]*multiShard2PCState, 0, len(reg.entries))
		for _, st := range reg.entries {
			snapshot = append(snapshot, st)
		}
		reg.mu.Unlock()

		for _, st := range snapshot {
			if s.closed.Load() {
				break
			}
			st.mu.Lock()
			decidedAbort := st.decidedAbort
			abortPending := st.abortPending
			commitPending := st.decisionPending || st.decisionRecorded
			txnID := st.txnID
			participants := append([]ShardParticipant(nil), st.participants...)
			st.mu.Unlock()

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			var err error
			if decidedAbort || abortPending {
				err = redriveMultiShardAbortCleanup(ctx, provider, st)
			} else if commitPending {
				err = redriveMultiShardPhase2Commit(ctx, provider, st)
			}
			cancel()

			if err == nil {
				reg.mu.Lock()
				if reg.entries[txnID] == st {
					delete(reg.entries, txnID)
					reg.recordTerminalLocked(txnID, multiShardTerminalOutcome{
						committed:    !decidedAbort && !abortPending && commitPending,
						participants: participants,
					})
				}
				reg.mu.Unlock()
			}
		}

		<-ticker.C
	}
}

func (s *Server) clusterMultiShardTxnProvider() (ClusterMultiShardTxnProvider, bool) {
	if s == nil || s.clusterSubmitter == nil {
		return nil, false
	}
	provider, ok := s.clusterSubmitter.(ClusterMultiShardTxnProvider)
	return provider, ok
}

func (s *Server) clusterMultiGroupWatchProvider() (ClusterMultiGroupWatchProvider, bool) {
	if s == nil || s.clusterSubmitter == nil {
		return nil, false
	}
	provider, ok := s.clusterSubmitter.(ClusterMultiGroupWatchProvider)
	return provider, ok
}

// --- Cross-shard 2PC transaction state & coordinator ---

type stagedMultiShardWrite struct {
	groupID string
	term    uint64
	write   ClusterTxnWrite
}

type multiShardDocBaseline struct {
	groupID    string
	term       uint64
	collection string
	docID      []byte
	found      bool
	doc        []byte
}

type multiShardTxnState struct {
	coordTxnID   string
	readOnly     bool
	trackReadSet bool
	writes       []stagedMultiShardWrite
	baselines    map[string]multiShardDocBaseline
}

type multiShard2PCState struct {
	mu                    sync.Mutex
	txnID                 string
	decisionPending       bool
	decisionRecorded      bool
	decidedAbort          bool
	abortDecisionRecorded bool
	abortPending          bool
	participants          []ShardParticipant
	committedGroups       map[string]bool
	abortedGroups         map[string]bool
}

type multiShard2PCResult struct {
	ambiguous bool
	state     *multiShard2PCState
	err       error
}

func multiShardDocKey(groupID, colName string, docID []byte) string {
	var b strings.Builder
	b.Grow(len(groupID) + len(colName) + len(docID)*2 + 16)
	b.WriteString(strconv.Itoa(len(groupID)))
	b.WriteByte(':')
	b.WriteString(groupID)
	b.WriteByte(':')
	b.WriteString(strconv.Itoa(len(colName)))
	b.WriteByte(':')
	b.WriteString(colName)
	b.WriteByte(':')
	b.WriteString(hex.EncodeToString(docID))
	return b.String()
}

func (stx *serverTxn) appendMultiShardWrite(groupID string, term uint64, w ClusterTxnWrite) {
	stx.mu.Lock()
	if stx.multiShard != nil {
		stx.multiShard.writes = append(stx.multiShard.writes, stagedMultiShardWrite{
			groupID: groupID,
			term:    term,
			write:   w,
		})
	}
	stx.mu.Unlock()
}

func (stx *serverTxn) snapshotMultiShardWrites() []stagedMultiShardWrite {
	stx.mu.Lock()
	defer stx.mu.Unlock()
	ms := stx.multiShard
	if ms == nil {
		return nil
	}
	var out []stagedMultiShardWrite
	if len(ms.writes) > 0 {
		out = append([]stagedMultiShardWrite(nil), ms.writes...)
	}
	if ms.trackReadSet && len(ms.baselines) > 0 {
		covered := make(map[string]struct{}, len(ms.writes))
		for _, sw := range ms.writes {
			covered[multiShardDocKey(sw.groupID, sw.write.Collection, sw.write.DocumentID)] = struct{}{}
		}
		keys := make([]string, 0, len(ms.baselines))
		for k := range ms.baselines {
			if _, ok := covered[k]; !ok {
				keys = append(keys, k)
			}
		}
		sort.Strings(keys)
		for _, k := range keys {
			b := ms.baselines[k]
			out = append(out, stagedMultiShardWrite{
				groupID: b.groupID,
				term:    b.term,
				write: ClusterTxnWrite{
					Collection:           b.collection,
					DocumentID:           bytes.Clone(b.docID),
					Op:                   ClusterTxnWriteVerifyRead,
					HasExpectedPrev:      true,
					ExpectedPrevFound:    b.found,
					ExpectedPrevDocument: bytes.Clone(b.doc),
				},
			})
		}
	}
	return out
}

// lookupMultiShardTxnDocument performs read-your-writes lookup over uncommitted
// staged mutations in stx, falling back to provider.GetShardDocument strictly
// outside stx.mu and tw.mu. On first shard read for (groupID, colName, docID),
// the committed baseline is recorded immediately for OCC precondition validation
// during Phase-1 prepare.
func lookupMultiShardTxnDocument(
	ctx context.Context,
	provider ClusterMultiShardTxnProvider,
	stx *serverTxn,
	groupID string,
	term uint64,
	colName string,
	docID []byte,
) (doc []byte, found bool, baseFound bool, baseDoc []byte, err error) {
	key := multiShardDocKey(groupID, colName, docID)

	stx.mu.Lock()
	ms := stx.multiShard
	if ms != nil {
		for i := len(ms.writes) - 1; i >= 0; i-- {
			sw := ms.writes[i]
			if sw.groupID == groupID && sw.write.Collection == colName && bytes.Equal(sw.write.DocumentID, docID) {
				bf, bd := sw.write.ExpectedPrevFound, bytes.Clone(sw.write.ExpectedPrevDocument)
				if b, ok := ms.baselines[key]; ok {
					bf = b.found
					bd = bytes.Clone(b.doc)
				}
				op := sw.write.Op
				stagedDoc := bytes.Clone(sw.write.Document)
				stx.mu.Unlock()
				if op == ClusterTxnWriteDelete {
					return nil, false, bf, bd, nil
				}
				return stagedDoc, true, bf, bd, nil
			}
		}
		if b, ok := ms.baselines[key]; ok {
			bf := b.found
			bd := bytes.Clone(b.doc)
			stx.mu.Unlock()
			if !bf {
				return nil, false, false, nil, nil
			}
			return bytes.Clone(bd), true, true, bd, nil
		}
	}
	stx.mu.Unlock()

	if ctx == nil {
		ctx = context.Background()
	}
	curDoc, curFound, err := provider.GetShardDocument(ctx, groupID, colName, docID)
	if err != nil {
		return nil, false, false, nil, err
	}
	var cloned []byte
	if curFound {
		cloned = bytes.Clone(curDoc)
	}

	stx.mu.Lock()
	if stx.multiShard != nil {
		if stx.multiShard.baselines == nil {
			stx.multiShard.baselines = make(map[string]multiShardDocBaseline)
		}
		if existingBase, exists := stx.multiShard.baselines[key]; exists {
			curFound = existingBase.found
			cloned = bytes.Clone(existingBase.doc)
		} else {
			stx.multiShard.baselines[key] = multiShardDocBaseline{
				groupID:    groupID,
				term:       term,
				collection: colName,
				docID:      bytes.Clone(docID),
				found:      curFound,
				doc:        bytes.Clone(cloned),
			}
		}
	}
	stx.mu.Unlock()

	if !curFound {
		return nil, false, false, nil, nil
	}
	return cloned, true, true, bytes.Clone(cloned), nil
}

func isMultiShardCommitAmbiguousError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, raftcluster.ErrCommitAmbiguous) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return true
	}
	if code, ok := iwire.ErrorCodeOf(err); ok && code == iwire.ErrCommitAmbiguous {
		return true
	}
	return false
}

func mapMultiShardTxnError(op string, err error) error {
	if err == nil {
		return nil
	}
	if _, ok := iwire.ErrorCodeOf(err); ok {
		return err
	}
	if errors.Is(err, ErrClusterTxnSteppedDown) || errors.Is(err, raftcluster.ErrNotLeader) {
		return clusterTxnNotLeaderError(op, ClusterSingleOwnerStatus{
			LeaderHint: clusterLeaderHint(err),
			Reason:     err.Error(),
		})
	}
	if errors.Is(err, raftcluster.ErrCommitAmbiguous) {
		return protocolError(iwire.ErrCommitAmbiguous, "%v", err)
	}
	if errors.Is(err, collections.ErrDocumentExists) || errors.Is(err, collections.ErrDuplicateDocumentID) {
		return err
	}
	if mapped := mapTxnWatchError(err); mapped != err {
		return mapped
	}
	return nativeErrorForRaftClusterSubmit(err)
}

// executeMultiShard2PC executes deterministic bounded-parallel two-phase commit
// across all participating Raft groups in staged:
//  1. Group staged writes by GroupID preserving per-shard write order.
//  2. Phase 1: bounded-parallel PrepareShardTransaction; capture first error
//     before canceling sibling prepares, then abort ALL attempted participants.
//  3. Durable decision point: RecordCoordinatorDecision(DecisionCommit).
//  4. Phase 2: bounded-parallel CommitShardTransaction; any ambiguous/failed
//     participant returns ambiguous=true with state so idempotent TxnCommit
//     retries re-drive Phase 2 to convergence.
func executeMultiShard2PC(ctx context.Context, provider ClusterMultiShardTxnProvider, txnID string, staged []stagedMultiShardWrite) multiShard2PCResult {
	if ctx == nil {
		ctx = context.Background()
	}
	if len(staged) == 0 {
		return multiShard2PCResult{}
	}

	type shardBatch struct {
		groupID string
		term    uint64
		writes  []ClusterTxnWrite
	}

	byGroup := make(map[string]*shardBatch, 4)
	groupIDs := make([]string, 0, 4)
	for _, sw := range staged {
		sb, ok := byGroup[sw.groupID]
		if !ok {
			sb = &shardBatch{
				groupID: sw.groupID,
				term:    sw.term,
			}
			byGroup[sw.groupID] = sb
			groupIDs = append(groupIDs, sw.groupID)
		}
		sb.writes = append(sb.writes, sw.write)
	}
	sort.Strings(groupIDs)

	n := len(groupIDs)
	receipts := make([]ShardPrepareReceipt, n)
	prepErrs := make([]error, n)

	prepCtx, cancelPrep := context.WithCancel(ctx)
	defer cancelPrep()

	maxConc := multiShard2PCMaxConcurrency
	if n < maxConc {
		maxConc = n
	}
	sem := make(chan struct{}, maxConc)
	var (
		wg           sync.WaitGroup
		firstErrOnce sync.Once
		firstPrepErr error
	)
	for i, gid := range groupIDs {
		sb := byGroup[gid]
		wg.Add(1)
		sem <- struct{}{}
		go func(idx int, batch *shardBatch) {
			defer wg.Done()
			defer func() { <-sem }()
			r, err := provider.PrepareShardTransaction(prepCtx, txnID, batch.groupID, batch.term, batch.writes)
			if err != nil {
				prepErrs[idx] = err
				firstErrOnce.Do(func() { firstPrepErr = err })
				cancelPrep()
				return
			}
			receipts[idx] = r
		}(i, sb)
	}
	wg.Wait()

	if firstPrepErr == nil {
		for _, err := range prepErrs {
			if err != nil {
				firstPrepErr = err
				break
			}
		}
	}

	if firstPrepErr != nil {
		abortCtx, cancelAbort := context.WithTimeout(context.WithoutCancel(ctx), multiShardInitialAbortTimeout)
		abortParticipants := make([]ShardParticipant, 0, n)
		for i, gid := range groupIDs {
			r := receipts[i]
			term := r.Term
			if term == 0 {
				term = byGroup[gid].term
			}
			abortParticipants = append(abortParticipants, ShardParticipant{
				GroupID:     gid,
				Term:        term,
				PrepareLSN:  r.PrepareLSN,
				CommitToken: r.CommitToken,
			})
		}
		abortState := abortMultiShardWithRecovery(abortCtx, provider, txnID, abortParticipants)
		cancelAbort()
		return multiShard2PCResult{err: firstPrepErr, state: abortState}
	}

	participants := make([]ShardParticipant, n)
	for i, gid := range groupIDs {
		r := receipts[i]
		term := r.Term
		if term == 0 {
			term = byGroup[gid].term
		}
		participants[i] = ShardParticipant{
			GroupID:     gid,
			Term:        term,
			PrepareLSN:  r.PrepareLSN,
			CommitToken: r.CommitToken,
		}
	}

	state := &multiShard2PCState{
		txnID:           txnID,
		decisionPending: true,
		participants:    participants,
		committedGroups: make(map[string]bool, n),
	}
	if decErr := provider.RecordCoordinatorDecision(ctx, txnID, DecisionCommit, participants); decErr != nil {
		if isMultiShardCommitAmbiguousError(decErr) {
			return multiShard2PCResult{
				ambiguous: true,
				state:     state,
				err:       decErr,
			}
		}
		abortCtx, cancelAbort := context.WithTimeout(context.WithoutCancel(ctx), multiShardInitialAbortTimeout)
		abortState := abortMultiShardWithRecovery(abortCtx, provider, txnID, participants)
		cancelAbort()
		return multiShard2PCResult{err: decErr, state: abortState}
	}
	state.decisionPending = false
	state.decisionRecorded = true

	if commitErr := redriveMultiShardPhase2Commit(ctx, provider, state); commitErr != nil {
		return multiShard2PCResult{
			ambiguous: true,
			state:     state,
			err:       commitErr,
		}
	}
	return multiShard2PCResult{state: state}
}

func abortMultiShardWithRecovery(ctx context.Context, provider ClusterMultiShardTxnProvider, txnID string, participants []ShardParticipant) *multiShard2PCState {
	if len(participants) == 0 {
		return nil
	}
	state := &multiShard2PCState{
		txnID:         txnID,
		decidedAbort:  true,
		abortPending:  true,
		participants:  participants,
		abortedGroups: make(map[string]bool, len(participants)),
	}
	if err := redriveMultiShardAbortCleanup(ctx, provider, state); err == nil {
		return nil
	}
	return state
}

// redriveMultiShardAbortCleanup records DecisionAbort (once) and aborts every
// attempted participant not yet confirmed aborted. Recovery is only retired
// once every participant confirms AbortShardTransaction so prepared locks on
// unreachable shards are never leaked.
func redriveMultiShardAbortCleanup(ctx context.Context, provider ClusterMultiShardTxnProvider, state *multiShard2PCState) error {
	if ctx == nil {
		ctx = context.Background()
	}
	state.mu.Lock()
	defer state.mu.Unlock()

	if !state.abortPending {
		return nil
	}

	if !state.abortDecisionRecorded {
		if decErr := provider.RecordCoordinatorDecision(ctx, state.txnID, DecisionAbort, state.participants); decErr == nil {
			state.abortDecisionRecorded = true
		}
	}

	pending := make([]ShardParticipant, 0, len(state.participants))
	for _, p := range state.participants {
		if !state.abortedGroups[p.GroupID] {
			pending = append(pending, p)
		}
	}
	var firstAbortErr error
	if len(pending) > 0 {
		errs := make([]error, len(pending))
		maxConc := multiShard2PCMaxConcurrency
		if len(pending) < maxConc {
			maxConc = len(pending)
		}
		sem := make(chan struct{}, maxConc)
		var wg sync.WaitGroup
		for i, p := range pending {
			wg.Add(1)
			sem <- struct{}{}
			go func(idx int, groupID string) {
				defer wg.Done()
				defer func() { <-sem }()
				errs[idx] = provider.AbortShardTransaction(ctx, state.txnID, groupID)
			}(i, p.GroupID)
		}
		wg.Wait()
		for i, p := range pending {
			if errs[i] == nil {
				state.abortedGroups[p.GroupID] = true
			} else if firstAbortErr == nil {
				firstAbortErr = errs[i]
			}
		}
	}

	if firstAbortErr == nil {
		state.abortPending = false
		return nil
	}
	return firstAbortErr
}

// redriveMultiShardPhase2Commit drives CommitShardTransaction for every
// participant not yet confirmed committed in state. Safe for concurrent
// idempotent TxnCommit retries.
func redriveMultiShardPhase2Commit(ctx context.Context, provider ClusterMultiShardTxnProvider, state *multiShard2PCState) error {
	if ctx == nil {
		ctx = context.Background()
	}
	state.mu.Lock()
	defer state.mu.Unlock()

	if state.decidedAbort {
		return collections.ErrTxnConflict
	}

	if state.decisionPending {
		if err := provider.RecordCoordinatorDecision(ctx, state.txnID, DecisionCommit, state.participants); err != nil {
			return err
		}
		state.decisionPending = false
		state.decisionRecorded = true
	}

	pending := make([]ShardParticipant, 0, len(state.participants))
	for _, p := range state.participants {
		if !state.committedGroups[p.GroupID] {
			pending = append(pending, p)
		}
	}
	if len(pending) == 0 {
		return nil
	}

	errs := make([]error, len(pending))
	maxConc := multiShard2PCMaxConcurrency
	if len(pending) < maxConc {
		maxConc = len(pending)
	}
	sem := make(chan struct{}, maxConc)
	var wg sync.WaitGroup
	for i, p := range pending {
		wg.Add(1)
		sem <- struct{}{}
		go func(idx int, part ShardParticipant) {
			defer wg.Done()
			defer func() { <-sem }()
			errs[idx] = provider.CommitShardTransaction(ctx, state.txnID, part.GroupID, part.CommitToken)
		}(i, p)
	}
	wg.Wait()

	var firstErr error
	for i, p := range pending {
		if errs[i] == nil {
			state.committedGroups[p.GroupID] = true
		} else if firstErr == nil {
			firstErr = errs[i]
		}
	}
	return firstErr
}

// --- TDB1 multi-shard transaction RPC handlers ---

func (s *Server) handleMultiShardBeginTxn(state *connState, req iwire.BeginTxnRequest) ([]byte, error) {
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return nil, protocolError(iwire.ErrInternal, "generate coordinator txn id: %v", err)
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
	tw.nextTxnID++
	txnID := tw.nextTxnID
	if tw.txns == nil {
		tw.txns = make(map[uint64]*serverTxn)
	}
	tw.txns[txnID] = &serverTxn{
		multiShard: &multiShardTxnState{
			coordTxnID:   fmt.Sprintf("nw-%x-c%d-t%d", nonce, state.id, txnID),
			readOnly:     req.ReadOnly,
			trackReadSet: req.TrackReadSet,
		},
	}
	tw.mu.Unlock()

	respBytes := iwire.AppendBeginTxnResponse(nil, iwire.BeginTxnResponse{TxnID: txnID})
	return iwire.AppendSection(state.responseScratch(), iwire.Section{
		ID:    iwire.SectionTxnPayload,
		Bytes: respBytes,
	})
}

func (s *Server) handleMultiShardTxnGet(ctx context.Context, state *connState, provider ClusterMultiShardTxnProvider, stx *serverTxn, req iwire.TxnGetRequest) ([]byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	groupID, term, err := provider.ResolveRouteGroup(ctx, defaultNativeWireDatabase, req.Collection)
	if err != nil {
		return nil, mapMultiShardTxnError("txn_get", err)
	}
	doc, found, _, _, err := lookupMultiShardTxnDocument(ctx, provider, stx, groupID, term, req.Collection, req.DocID)
	if err != nil {
		return nil, mapMultiShardTxnError("txn_get", err)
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

func (s *Server) handleMultiShardTxnPut(ctx context.Context, state *connState, provider ClusterMultiShardTxnProvider, stx *serverTxn, req iwire.TxnPutRequest) ([]byte, error) {
	stx.mu.Lock()
	readOnly := stx.multiShard != nil && stx.multiShard.readOnly
	stx.mu.Unlock()
	if readOnly {
		return nil, mapTxnWatchError(collections.ErrTxnReadOnly)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	groupID, term, err := provider.ResolveRouteGroup(ctx, defaultNativeWireDatabase, req.Collection)
	if err != nil {
		return nil, mapMultiShardTxnError("txn_put", err)
	}
	existing, found, baseFound, baseDoc, err := lookupMultiShardTxnDocument(ctx, provider, stx, groupID, term, req.Collection, req.DocID)
	if err != nil {
		return nil, mapMultiShardTxnError("txn_put", err)
	}

	var resp iwire.TxnPutResponse
	var writeOp ClusterTxnWriteOp
	switch req.Mode {
	case iwire.TxnPutModeInsert:
		if found {
			return nil, collections.ErrDocumentExists
		}
		resp = iwire.TxnPutResponse{Found: true, Modified: true}
		writeOp = ClusterTxnWriteInsert
	case iwire.TxnPutModeReplace:
		resp = iwire.TxnPutResponse{Found: found, Modified: found}
		if found {
			writeOp = ClusterTxnWritePut
		}
	case iwire.TxnPutModeUpdate:
		if !found {
			resp = iwire.TxnPutResponse{Found: false, Modified: false}
		} else if bytes.Equal(existing, req.Doc) {
			resp = iwire.TxnPutResponse{Found: true, Modified: false}
		} else {
			resp = iwire.TxnPutResponse{Found: true, Modified: true}
			writeOp = ClusterTxnWriteUpdate
		}
	default:
		return nil, protocolError(iwire.ErrInvalidCommand, "unknown txn_put mode %d", req.Mode)
	}

	if writeOp != 0 {
		stx.appendMultiShardWrite(groupID, term, ClusterTxnWrite{
			Collection:           req.Collection,
			DocumentID:           bytes.Clone(req.DocID),
			Document:             bytes.Clone(req.Doc),
			Op:                   writeOp,
			HasExpectedPrev:      true,
			ExpectedPrevFound:    baseFound,
			ExpectedPrevDocument: baseDoc,
		})
	}
	respBytes := iwire.AppendTxnPutResponse(nil, resp)
	return iwire.AppendSection(state.responseScratch(), iwire.Section{
		ID:    iwire.SectionTxnPayload,
		Bytes: respBytes,
	})
}

func (s *Server) handleMultiShardTxnDelete(ctx context.Context, state *connState, provider ClusterMultiShardTxnProvider, stx *serverTxn, req iwire.TxnDeleteRequest) ([]byte, error) {
	stx.mu.Lock()
	readOnly := stx.multiShard != nil && stx.multiShard.readOnly
	stx.mu.Unlock()
	if readOnly {
		return nil, mapTxnWatchError(collections.ErrTxnReadOnly)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	groupID, term, err := provider.ResolveRouteGroup(ctx, defaultNativeWireDatabase, req.Collection)
	if err != nil {
		return nil, mapMultiShardTxnError("txn_delete", err)
	}
	_, found, baseFound, baseDoc, err := lookupMultiShardTxnDocument(ctx, provider, stx, groupID, term, req.Collection, req.DocID)
	if err != nil {
		return nil, mapMultiShardTxnError("txn_delete", err)
	}
	if found {
		stx.appendMultiShardWrite(groupID, term, ClusterTxnWrite{
			Collection:           req.Collection,
			DocumentID:           bytes.Clone(req.DocID),
			Op:                   ClusterTxnWriteDelete,
			HasExpectedPrev:      true,
			ExpectedPrevFound:    baseFound,
			ExpectedPrevDocument: baseDoc,
		})
	}
	respBytes := iwire.AppendTxnDeleteResponse(nil, iwire.TxnDeleteResponse{Deleted: found})
	return iwire.AppendSection(state.responseScratch(), iwire.Section{
		ID:    iwire.SectionTxnPayload,
		Bytes: respBytes,
	})
}

func (s *Server) admitMultiShardAckPolicy(provider ClusterMultiShardTxnProvider, sections []iwire.Section) (iwire.AckPolicy, ClusterMultiShardAckBarrierProvider, error) {
	fallback := iwire.AckRaftCommitted
	switch s.defaultAckPolicy {
	case 0, iwire.AckVisible, iwire.AckRaftCommitted:
		fallback = iwire.AckRaftCommitted
	default:
		fallback = s.defaultAckPolicy
	}
	ack, err := ackPolicyFromSections(sections, fallback)
	if err != nil {
		return 0, nil, err
	}
	switch ack {
	case iwire.AckVisible, iwire.AckRaftCommitted:
		return ack, nil, nil
	case iwire.AckFlushed, iwire.AckSynced:
		barrier, ok := provider.(ClusterMultiShardAckBarrierProvider)
		if !ok {
			return 0, nil, protocolError(iwire.ErrUnsupportedFeature, "multi-shard txn_commit ack policy %d requires ClusterMultiShardAckBarrierProvider", ack)
		}
		return ack, barrier, nil
	default:
		return 0, nil, protocolError(iwire.ErrInvalidCommand, "unsupported ack policy %d", ack)
	}
}

func satisfyMultiShardAckBarrier(ctx context.Context, barrier ClusterMultiShardAckBarrierProvider, ack iwire.AckPolicy, participants []ShardParticipant) error {
	if barrier == nil || (ack != iwire.AckFlushed && ack != iwire.AckSynced) || len(participants) == 0 {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	n := len(participants)
	errs := make([]error, n)
	maxConc := multiShard2PCMaxConcurrency
	if n < maxConc {
		maxConc = n
	}
	sem := make(chan struct{}, maxConc)
	var wg sync.WaitGroup
	for i, p := range participants {
		wg.Add(1)
		sem <- struct{}{}
		go func(idx int, groupID string) {
			defer wg.Done()
			defer func() { <-sem }()
			errs[idx] = barrier.SatisfyShardAckPolicy(ctx, groupID, ack)
		}(i, p.GroupID)
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return mapMultiShardTxnError("txn_commit", err)
		}
	}
	return nil
}

func (tw *connTxnWatchState) bindRecoveryID(txnID uint64, coordTxnID string) {
	if coordTxnID == "" {
		return
	}
	tw.mu.Lock()
	if tw.recoveryIDs == nil {
		tw.recoveryIDs = make(map[uint64]string)
	}
	tw.recoveryIDs[txnID] = coordTxnID
	tw.mu.Unlock()
}

func (s *Server) handleMultiShardTxnCommit(ctx context.Context, state *connState, provider ClusterMultiShardTxnProvider, req iwire.TxnCommitRequest, sections []iwire.Section) ([]byte, error) {
	ack, ackBarrier, err := s.admitMultiShardAckPolicy(provider, sections)
	if err != nil {
		return nil, err
	}

	tw := state.ensureTxnWatchState()
	tw.mu.Lock()
	stx := tw.txns[req.TxnID]
	if stx != nil {
		delete(tw.txns, req.TxnID)
	}
	recCoordID := tw.recoveryIDs[req.TxnID]
	tw.mu.Unlock()

	if stx == nil {
		if recCoordID == "" {
			return nil, protocolError(iwire.ErrCursorNotFound, "transaction %d not found", req.TxnID)
		}
		rec, termOutcome, hasTerm := s.lookupMultiShardRecoveryOrTerminal(recCoordID)
		if rec == nil {
			if !hasTerm {
				return nil, protocolError(iwire.ErrCursorNotFound, "transaction %d not found", req.TxnID)
			}
			if !termOutcome.committed {
				tw.mu.Lock()
				delete(tw.recoveryIDs, req.TxnID)
				tw.mu.Unlock()
				return nil, protocolError(iwire.ErrCatalogChanged, "transaction %d aborted", req.TxnID)
			}
			if err := satisfyMultiShardAckBarrier(ctx, ackBarrier, ack, termOutcome.participants); err != nil {
				return nil, err
			}
			tw.mu.Lock()
			delete(tw.recoveryIDs, req.TxnID)
			tw.mu.Unlock()
			return iwire.AppendSection(state.responseScratch(), iwire.Section{
				ID: iwire.SectionTxnPayload,
			})
		}
		rec.mu.Lock()
		decidedAbort := rec.decidedAbort
		abortPending := rec.abortPending
		participants := append([]ShardParticipant(nil), rec.participants...)
		rec.mu.Unlock()
		if decidedAbort || abortPending {
			if !abortPending {
				tw.mu.Lock()
				delete(tw.recoveryIDs, req.TxnID)
				tw.mu.Unlock()
			}
			return nil, protocolError(iwire.ErrCatalogChanged, "transaction %d aborted; abort cleanup pending", req.TxnID)
		}
		if err := redriveMultiShardPhase2Commit(ctx, provider, rec); err != nil {
			return nil, protocolError(iwire.ErrCommitAmbiguous, "multi-shard commit retry pending: %v", err)
		}
		s.retireMultiShardRecovery(recCoordID, true, participants)
		if err := satisfyMultiShardAckBarrier(ctx, ackBarrier, ack, participants); err != nil {
			return nil, err
		}
		tw.mu.Lock()
		delete(tw.recoveryIDs, req.TxnID)
		tw.mu.Unlock()
		return iwire.AppendSection(state.responseScratch(), iwire.Section{
			ID: iwire.SectionTxnPayload,
		})
	}

	staged := stx.snapshotMultiShardWrites()
	coordTxnID := ""
	if stx.multiShard != nil {
		coordTxnID = stx.multiShard.coordTxnID
	}

	res := executeMultiShard2PC(ctx, provider, coordTxnID, staged)
	if res.err != nil {
		if res.state != nil {
			s.retainMultiShardRecovery(provider, res.state)
			tw.bindRecoveryID(req.TxnID, res.state.txnID)
		}
		if res.ambiguous {
			return nil, protocolError(iwire.ErrCommitAmbiguous, "multi-shard commit outcome ambiguous: %v", res.err)
		}
		return nil, mapMultiShardTxnError("txn_commit", res.err)
	}

	if res.state != nil {
		if err := satisfyMultiShardAckBarrier(ctx, ackBarrier, ack, res.state.participants); err != nil {
			s.retireMultiShardRecovery(res.state.txnID, true, res.state.participants)
			tw.bindRecoveryID(req.TxnID, res.state.txnID)
			return nil, err
		}
	}
	return iwire.AppendSection(state.responseScratch(), iwire.Section{
		ID: iwire.SectionTxnPayload,
	})
}

func (s *Server) handleMultiShardTxnAbort(ctx context.Context, state *connState, provider ClusterMultiShardTxnProvider, req iwire.TxnAbortRequest) ([]byte, error) {
	tw := state.ensureTxnWatchState()
	tw.mu.Lock()
	stx := tw.txns[req.TxnID]
	if stx != nil {
		delete(tw.txns, req.TxnID)
	}
	recCoordID := tw.recoveryIDs[req.TxnID]
	tw.mu.Unlock()

	if stx != nil {
		return iwire.AppendSection(state.responseScratch(), iwire.Section{
			ID: iwire.SectionTxnPayload,
		})
	}
	if recCoordID == "" {
		return nil, protocolError(iwire.ErrCursorNotFound, "transaction %d not found", req.TxnID)
	}
	rec, termOutcome, hasTerm := s.lookupMultiShardRecoveryOrTerminal(recCoordID)
	if rec == nil {
		if !hasTerm {
			return nil, protocolError(iwire.ErrCursorNotFound, "transaction %d not found", req.TxnID)
		}
		if termOutcome.committed {
			return nil, protocolError(iwire.ErrCommitAmbiguous, "transaction %d already committed; cannot abort", req.TxnID)
		}
		tw.mu.Lock()
		delete(tw.recoveryIDs, req.TxnID)
		tw.mu.Unlock()
		return iwire.AppendSection(state.responseScratch(), iwire.Section{
			ID: iwire.SectionTxnPayload,
		})
	}

	rec.mu.Lock()
	committedOrPending := rec.decisionPending || rec.decisionRecorded
	participants := append([]ShardParticipant(nil), rec.participants...)
	rec.mu.Unlock()
	if committedOrPending {
		return nil, protocolError(iwire.ErrCommitAmbiguous, "transaction %d commit decision already recorded; cannot abort", req.TxnID)
	}

	if err := redriveMultiShardAbortCleanup(ctx, provider, rec); err != nil {
		return nil, mapMultiShardTxnError("txn_abort", err)
	}
	s.retireMultiShardRecovery(recCoordID, false, participants)
	tw.mu.Lock()
	delete(tw.recoveryIDs, req.TxnID)
	tw.mu.Unlock()

	return iwire.AppendSection(state.responseScratch(), iwire.Section{
		ID: iwire.SectionTxnPayload,
	})
}

// --- Composite v2 resume token for multi-group $watch ---

// CompositeResumeToken encodes the per-shard ChangeResumeToken positions of a
// multi-group $watch stream in canonical v2 binary/hex form.
type CompositeResumeToken struct {
	Groups map[string]collections.ChangeResumeToken
}

// Clone returns a deep copy of t.
func (t CompositeResumeToken) Clone() CompositeResumeToken {
	if len(t.Groups) == 0 {
		return CompositeResumeToken{Groups: make(map[string]collections.ChangeResumeToken)}
	}
	cp := make(map[string]collections.ChangeResumeToken, len(t.Groups))
	for k, v := range t.Groups {
		cp[k] = v
	}
	return CompositeResumeToken{Groups: cp}
}

// Advance updates the group token if tok is strictly greater than the recorded token.
func (t *CompositeResumeToken) Advance(groupID string, tok collections.ChangeResumeToken) bool {
	if t.Groups == nil {
		t.Groups = make(map[string]collections.ChangeResumeToken)
	}
	prev, ok := t.Groups[groupID]
	if !ok || tok.Compare(prev) > 0 {
		t.Groups[groupID] = tok
		return true
	}
	return false
}

// EncodeBytes encodes t in canonical v2 format:
// [version=2 (1B)][count (2B BE)] followed by count sorted entries of
// [groupIDLen (2B BE)][groupID bytes][13-byte ChangeResumeToken].
func (t CompositeResumeToken) EncodeBytes() []byte {
	keys := make([]string, 0, len(t.Groups))
	totalLen := 1 + 2
	for k := range t.Groups {
		keys = append(keys, k)
		totalLen += 2 + len(k) + singleShardResumeTokenBytes
	}
	sort.Strings(keys)

	buf := make([]byte, 0, totalLen)
	buf = append(buf, compositeResumeTokenVersion)
	var u16 [2]byte
	binary.BigEndian.PutUint16(u16[:], uint16(len(keys)))
	buf = append(buf, u16[:]...)
	for _, k := range keys {
		binary.BigEndian.PutUint16(u16[:], uint16(len(k)))
		buf = append(buf, u16[:]...)
		buf = append(buf, k...)
		buf = append(buf, t.Groups[k].EncodeBytes()...)
	}
	return buf
}

// EncodeHex encodes t as lowercase hexadecimal.
func (t CompositeResumeToken) EncodeHex() string {
	return hex.EncodeToString(t.EncodeBytes())
}

// ParseCompositeResumeTokenBytes decodes a canonical v2 composite resume token.
func ParseCompositeResumeTokenBytes(b []byte) (CompositeResumeToken, error) {
	if len(b) < 3 || b[0] != compositeResumeTokenVersion {
		return CompositeResumeToken{}, collections.ErrChangeStreamInvalidToken
	}
	count := int(binary.BigEndian.Uint16(b[1:3]))
	if count == 0 {
		return CompositeResumeToken{}, collections.ErrChangeStreamInvalidToken
	}
	off := 3
	groups := make(map[string]collections.ChangeResumeToken, count)
	var prevGroup string
	for i := 0; i < count; i++ {
		if off+2 > len(b) {
			return CompositeResumeToken{}, collections.ErrChangeStreamInvalidToken
		}
		gidLen := int(binary.BigEndian.Uint16(b[off : off+2]))
		off += 2
		if gidLen == 0 || off+gidLen+singleShardResumeTokenBytes > len(b) {
			return CompositeResumeToken{}, collections.ErrChangeStreamInvalidToken
		}
		gid := string(b[off : off+gidLen])
		off += gidLen
		if i > 0 && gid <= prevGroup {
			return CompositeResumeToken{}, collections.ErrChangeStreamInvalidToken
		}
		prevGroup = gid
		tok, err := collections.ParseChangeResumeTokenBytes(b[off : off+singleShardResumeTokenBytes])
		if err != nil {
			return CompositeResumeToken{}, collections.ErrChangeStreamInvalidToken
		}
		off += singleShardResumeTokenBytes
		groups[gid] = tok
	}
	if off != len(b) {
		return CompositeResumeToken{}, collections.ErrChangeStreamInvalidToken
	}
	return CompositeResumeToken{Groups: groups}, nil
}

// ParseCompositeResumeTokenHex decodes a canonical v2 hex composite resume token.
func ParseCompositeResumeTokenHex(s string) (CompositeResumeToken, error) {
	if len(s) < 6 || len(s)%2 != 0 {
		return CompositeResumeToken{}, collections.ErrChangeStreamInvalidToken
	}
	raw, err := hex.DecodeString(s)
	if err != nil {
		return CompositeResumeToken{}, collections.ErrChangeStreamInvalidToken
	}
	return ParseCompositeResumeTokenBytes(raw)
}

// --- Deterministic k-way LSN-ordered multiGroupWatchStream merger ---

type multiGroupWatchShard struct {
	groupID   string
	src       GroupWatchSource
	peeked    *collections.ChangeEvent
	lastToken collections.ChangeResumeToken
}

type multiGroupWatchStream struct {
	provider       ClusterMultiGroupWatchProvider
	opts           collections.WatchOptions
	shards         []*multiGroupWatchShard // sorted by groupID
	compositeToken CompositeResumeToken

	// opMu serializes TryNext / Next / token mutations so concurrent callers
	// never race on peeked events or compositeToken, while mu protects ONLY
	// closed / sh.src swaps so Close() never blocks on an in-flight Next().
	opMu        sync.Mutex
	mu          sync.Mutex
	closed      bool
	closeCtx    context.Context
	closeCancel context.CancelFunc
}

func openMultiGroupWatchStream(
	ctx context.Context,
	provider ClusterMultiGroupWatchProvider,
	opts collections.WatchOptions,
	resumeAfter *CompositeResumeToken,
) (*multiGroupWatchStream, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	rawGroups, err := provider.ListWatchGroups(ctx, opts.Collection, opts.CollectionPrefix)
	if err != nil {
		return nil, err
	}
	if len(rawGroups) == 0 {
		return nil, protocolError(iwire.ErrDurabilityUnavailable, "no shard groups available for watch")
	}
	seen := make(map[string]struct{}, len(rawGroups))
	groups := make([]string, 0, len(rawGroups))
	for _, g := range rawGroups {
		g = strings.TrimSpace(g)
		if g == "" {
			continue
		}
		if _, dup := seen[g]; dup {
			continue
		}
		seen[g] = struct{}{}
		groups = append(groups, g)
	}
	if len(groups) == 0 {
		return nil, protocolError(iwire.ErrDurabilityUnavailable, "no valid shard groups available for watch")
	}
	sort.Strings(groups)

	closeCtx, closeCancel := context.WithCancel(context.Background())
	m := &multiGroupWatchStream{
		provider:       provider,
		opts:           opts,
		shards:         make([]*multiGroupWatchShard, 0, len(groups)),
		compositeToken: CompositeResumeToken{Groups: make(map[string]collections.ChangeResumeToken, len(groups))},
		closeCtx:       closeCtx,
		closeCancel:    closeCancel,
	}

	for _, g := range groups {
		var resumeBytes []byte
		var initTok collections.ChangeResumeToken
		if resumeAfter != nil {
			if tok, ok := resumeAfter.Groups[g]; ok {
				initTok = tok
				resumeBytes = tok.EncodeBytes()
			}
		}
		src, openErr := provider.OpenGroupWatch(ctx, g, opts, resumeBytes)
		if openErr != nil {
			_ = m.Close()
			return nil, openErr
		}
		if srcTok := src.ResumeToken(); srcTok.Compare(initTok) > 0 {
			initTok = srcTok
		}
		m.shards = append(m.shards, &multiGroupWatchShard{
			groupID:   g,
			src:       src,
			lastToken: initTok,
		})
		m.compositeToken.Groups[g] = initTok
	}
	return m, nil
}

func (m *multiGroupWatchStream) isClosed() bool {
	m.mu.Lock()
	closed := m.closed
	m.mu.Unlock()
	return closed
}

func (m *multiGroupWatchStream) shardSource(sh *multiGroupWatchShard) (GroupWatchSource, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return nil, false
	}
	return sh.src, true
}

func isMultiGroupWatchFailoverError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, ErrClusterTxnSteppedDown) || errors.Is(err, raftcluster.ErrNotLeader) {
		return true
	}
	if code, ok := iwire.ErrorCodeOf(err); ok && code == iwire.ErrReadOnly {
		return true
	}
	return false
}

// compareMultiGroupWatchEvents defines canonical (CommittedLSN, groupID, OpIndex, ClusterTime)
// total ordering across shard change streams.
func compareMultiGroupWatchEvents(aGroup string, a collections.ChangeEvent, bGroup string, b collections.ChangeEvent) int {
	if a.CommittedLSN < b.CommittedLSN {
		return -1
	}
	if a.CommittedLSN > b.CommittedLSN {
		return 1
	}
	if aGroup < bGroup {
		return -1
	}
	if aGroup > bGroup {
		return 1
	}
	if a.Token.OpIndex < b.Token.OpIndex {
		return -1
	}
	if a.Token.OpIndex > b.Token.OpIndex {
		return 1
	}
	at := a.ClusterTime.UnixNano()
	bt := b.ClusterTime.UnixNano()
	if at < bt {
		return -1
	}
	if at > bt {
		return 1
	}
	return 0
}

func (m *multiGroupWatchStream) reconnectShard(ctx context.Context, shard *multiGroupWatchShard) error {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return collections.ErrChangeStreamClosed
	}
	oldSrc := shard.src
	shard.src = nil
	m.mu.Unlock()

	if oldSrc != nil {
		_ = oldSrc.Close()
	}

	// Always pass the canonical 13-byte encoded token (even when zero) so the
	// provider explicitly replays after the shard's saved position rather than
	// jumping to current head.
	resumeBytes := shard.lastToken.EncodeBytes()
	src, err := m.provider.OpenGroupWatch(ctx, shard.groupID, m.opts, resumeBytes)
	if err != nil {
		return err
	}

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		_ = src.Close()
		return collections.ErrChangeStreamClosed
	}
	shard.src = src
	m.mu.Unlock()
	return nil
}

func (m *multiGroupWatchStream) tryNextShard(ctx context.Context, shard *multiGroupWatchShard) (collections.ChangeEvent, bool, error) {
	for attempt := 0; attempt < multiGroupMaxReconnectAttempts; attempt++ {
		src, open := m.shardSource(shard)
		if !open {
			return collections.ChangeEvent{}, false, collections.ErrChangeStreamClosed
		}
		if src == nil {
			if err := m.reconnectShard(ctx, shard); err != nil {
				return collections.ChangeEvent{}, false, err
			}
			src, open = m.shardSource(shard)
			if !open || src == nil {
				return collections.ChangeEvent{}, false, collections.ErrChangeStreamClosed
			}
		}
		ev, ok, err := src.TryNext()
		if err == nil {
			return ev, ok, nil
		}
		if m.isClosed() {
			return collections.ChangeEvent{}, false, collections.ErrChangeStreamClosed
		}
		if !isMultiGroupWatchFailoverError(err) {
			return collections.ChangeEvent{}, false, err
		}
		if reconnErr := m.reconnectShard(ctx, shard); reconnErr != nil {
			return collections.ChangeEvent{}, false, reconnErr
		}
	}
	return collections.ChangeEvent{}, false, ErrClusterTxnSteppedDown
}

func (m *multiGroupWatchStream) popMinPeeked() (collections.ChangeEvent, CompositeResumeToken, bool) {
	bestIdx := -1
	for i, sh := range m.shards {
		if sh.peeked == nil {
			continue
		}
		if bestIdx < 0 || compareMultiGroupWatchEvents(sh.groupID, *sh.peeked, m.shards[bestIdx].groupID, *m.shards[bestIdx].peeked) < 0 {
			bestIdx = i
		}
	}
	if bestIdx < 0 {
		return collections.ChangeEvent{}, m.compositeToken.Clone(), false
	}
	best := m.shards[bestIdx]
	ev := *best.peeked
	best.peeked = nil
	best.lastToken = ev.Token
	m.compositeToken.Advance(best.groupID, ev.Token)
	return ev, m.compositeToken.Clone(), true
}

func (m *multiGroupWatchStream) tryNextLocked(ctx context.Context) (collections.ChangeEvent, CompositeResumeToken, bool, error) {
	if m.isClosed() {
		return collections.ChangeEvent{}, CompositeResumeToken{}, false, collections.ErrChangeStreamClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	for _, sh := range m.shards {
		if sh.peeked != nil {
			continue
		}
		ev, ok, err := m.tryNextShard(ctx, sh)
		if err != nil {
			return collections.ChangeEvent{}, CompositeResumeToken{}, false, err
		}
		if ok {
			evCopy := ev
			sh.peeked = &evCopy
		}
	}
	ev, tok, ok := m.popMinPeeked()
	return ev, tok, ok, nil
}

// TryNext returns the globally minimal ready event across all shards without blocking.
func (m *multiGroupWatchStream) TryNext(ctx context.Context) (collections.ChangeEvent, CompositeResumeToken, bool, error) {
	m.opMu.Lock()
	defer m.opMu.Unlock()
	return m.tryNextLocked(ctx)
}

// Next blocks until at least one shard yields an event or ctx expires, returning
// the globally minimal event across all ready shards.
func (m *multiGroupWatchStream) Next(ctx context.Context) (collections.ChangeEvent, CompositeResumeToken, error) {
	m.opMu.Lock()
	defer m.opMu.Unlock()
	return m.nextLocked(ctx)
}

func (m *multiGroupWatchStream) nextLocked(ctx context.Context) (collections.ChangeEvent, CompositeResumeToken, error) {
	for {
		if m.isClosed() {
			return collections.ChangeEvent{}, CompositeResumeToken{}, collections.ErrChangeStreamClosed
		}
		if ctx == nil {
			ctx = context.Background()
		}
		ev, tok, ok, err := m.tryNextLocked(ctx)
		if err != nil {
			return collections.ChangeEvent{}, CompositeResumeToken{}, err
		}
		if ok {
			return ev, tok, nil
		}

		srcs := make([]GroupWatchSource, len(m.shards))
		m.mu.Lock()
		if m.closed {
			m.mu.Unlock()
			return collections.ChangeEvent{}, CompositeResumeToken{}, collections.ErrChangeStreamClosed
		}
		for i, sh := range m.shards {
			srcs[i] = sh.src
		}
		m.mu.Unlock()

		for i, src := range srcs {
			if src == nil {
				if err := m.reconnectShard(ctx, m.shards[i]); err != nil {
					return collections.ChangeEvent{}, CompositeResumeToken{}, err
				}
				var open bool
				srcs[i], open = m.shardSource(m.shards[i])
				if !open || srcs[i] == nil {
					return collections.ChangeEvent{}, CompositeResumeToken{}, collections.ErrChangeStreamClosed
				}
			}
		}

		type shardNextResult struct {
			idx int
			ev  collections.ChangeEvent
			err error
		}
		waitCtx, cancelWait := context.WithCancel(ctx)
		stopCloseWatch := context.AfterFunc(m.closeCtx, cancelWait)

		resCh := make(chan shardNextResult, len(srcs))
		var wg sync.WaitGroup
		for i, src := range srcs {
			wg.Add(1)
			go func(idx int, s GroupWatchSource) {
				defer wg.Done()
				nextEv, nextErr := s.Next(waitCtx)
				resCh <- shardNextResult{idx: idx, ev: nextEv, err: nextErr}
				if nextErr == nil {
					cancelWait()
				}
			}(i, src)
		}

		firstRes := <-resCh
		cancelWait()
		wg.Wait()
		stopCloseWatch()
		close(resCh)

		if m.isClosed() {
			return collections.ChangeEvent{}, CompositeResumeToken{}, collections.ErrChangeStreamClosed
		}

		results := make([]shardNextResult, 0, len(srcs))
		results = append(results, firstRes)
		for r := range resCh {
			results = append(results, r)
		}

		var firstErr error
		for _, r := range results {
			if r.err == nil {
				evCopy := r.ev
				m.shards[r.idx].peeked = &evCopy
				continue
			}
			if isMultiGroupWatchFailoverError(r.err) && !m.isClosed() {
				if reconnErr := m.reconnectShard(ctx, m.shards[r.idx]); reconnErr != nil && firstErr == nil {
					firstErr = reconnErr
				}
				continue
			}
			if errors.Is(r.err, context.Canceled) && ctx.Err() == nil && !m.isClosed() {
				continue
			}
			if firstErr == nil {
				firstErr = r.err
			}
		}

		if m.isClosed() {
			return collections.ChangeEvent{}, CompositeResumeToken{}, collections.ErrChangeStreamClosed
		}

		// Refill any other shards that became immediately ready so k-way order stays canonical.
		for _, sh := range m.shards {
			if sh.peeked != nil {
				continue
			}
			if readyEv, ok, tryErr := m.tryNextShard(ctx, sh); tryErr == nil && ok {
				evCopy := readyEv
				sh.peeked = &evCopy
			}
		}

		if ev, tok, ok := m.popMinPeeked(); ok {
			return ev, tok, nil
		}
		if firstErr != nil {
			return collections.ChangeEvent{}, CompositeResumeToken{}, firstErr
		}
		if ctx.Err() != nil {
			return collections.ChangeEvent{}, CompositeResumeToken{}, ctx.Err()
		}
	}
}

func (m *multiGroupWatchStream) ResumeToken() CompositeResumeToken {
	m.opMu.Lock()
	defer m.opMu.Unlock()
	return m.compositeToken.Clone()
}

func (m *multiGroupWatchStream) LatestScannedCompositeToken() CompositeResumeToken {
	m.opMu.Lock()
	defer m.opMu.Unlock()
	for _, sh := range m.shards {
		if sh.peeked != nil {
			continue
		}
		src, open := m.shardSource(sh)
		if !open || src == nil {
			continue
		}
		scanned := src.LatestScannedToken()
		if scanned.Compare(sh.lastToken) > 0 {
			sh.lastToken = scanned
			m.compositeToken.Advance(sh.groupID, scanned)
		}
	}
	return m.compositeToken.Clone()
}

func (m *multiGroupWatchStream) Close() error {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil
	}
	m.closed = true
	cancel := m.closeCancel
	srcs := make([]GroupWatchSource, 0, len(m.shards))
	for _, sh := range m.shards {
		if sh.src != nil {
			srcs = append(srcs, sh.src)
			sh.src = nil
		}
	}
	m.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	var firstErr error
	for _, src := range srcs {
		if err := src.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// --- TDB1 multi-group $watch RPC handlers ---

func (s *Server) handleMultiGroupWatchOpen(ctx context.Context, state *connState, provider ClusterMultiGroupWatchProvider, req iwire.WatchOpenRequest) ([]byte, error) {
	if len(req.ResumeAfter) > 0 && len(req.StartAfter) > 0 {
		return nil, protocolError(iwire.ErrInvalidCommand, "watch_open cannot specify both resume_after and start_after")
	}
	var resumeAfter *CompositeResumeToken
	if len(req.ResumeAfter) > 0 {
		tok, err := ParseCompositeResumeTokenBytes(req.ResumeAfter)
		if err != nil {
			return nil, mapTxnWatchError(err)
		}
		resumeAfter = &tok
	} else if len(req.StartAfter) > 0 {
		tok, err := ParseCompositeResumeTokenBytes(req.StartAfter)
		if err != nil {
			return nil, mapTxnWatchError(err)
		}
		resumeAfter = &tok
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
	mg, err := openMultiGroupWatchStream(ctx, provider, opts, resumeAfter)
	if err != nil {
		return nil, mapMultiShardTxnError("watch_open", err)
	}

	tw.mu.Lock()
	if tw.closed {
		tw.mu.Unlock()
		_ = mg.Close()
		return nil, protocolError(iwire.ErrCanceled, "connection closed")
	}
	if len(tw.watches) >= maxOpenWatchesPerConn {
		tw.mu.Unlock()
		_ = mg.Close()
		return nil, protocolError(iwire.ErrResourceExhausted, "open watch limit %d reached", maxOpenWatchesPerConn)
	}
	tw.nextWatchID++
	watchID := tw.nextWatchID
	if tw.watches == nil {
		tw.watches = make(map[uint64]*serverWatch)
	}
	tw.watches[watchID] = &serverWatch{
		multiGroup: mg,
	}
	tw.mu.Unlock()

	respBytes := iwire.AppendWatchOpenResponse(nil, iwire.WatchOpenResponse{
		WatchID:     watchID,
		ResumeToken: mg.ResumeToken().EncodeBytes(),
	})
	return iwire.AppendSection(state.responseScratch(), iwire.Section{
		ID:    iwire.SectionWatchPayload,
		Bytes: respBytes,
	})
}

func changeEventToCompositeWirePayload(ev collections.ChangeEvent, compositeTok CompositeResumeToken) iwire.WatchEventPayload {
	wireEv := changeEventToWirePayload(ev)
	wireEv.Token = compositeTok.EncodeBytes()
	return wireEv
}

func (s *Server) handleMultiGroupWatchNext(ctx context.Context, state *connState, w *serverWatch, req iwire.WatchNextRequest) ([]byte, error) {
	maxBatch := int(req.MaxBatch)
	if maxBatch <= 0 {
		maxBatch = defaultWatchMaxBatch
	}
	if maxBatch > maxWatchBatchCap {
		maxBatch = maxWatchBatchCap
	}

	// Reserve exact space for the v2 composite post-batch resume token and
	// WatchNextResponse framing so large shard counts never exceed MaxSectionLen.
	rawLimit := s.limits.MaxSectionLen
	if rawLimit == 0 {
		rawLimit = iwire.DefaultLimits().MaxSectionLen
	}
	if s.limits.MaxFrameSize > uint64(iwire.FrameHeaderLenV1)+64 {
		frameBudget := s.limits.MaxFrameSize - uint64(iwire.FrameHeaderLenV1) - 64
		if frameBudget < rawLimit {
			rawLimit = frameBudget
		}
	}
	var maxSection int
	if rawLimit > uint64(math.MaxInt) {
		maxSection = math.MaxInt
	} else {
		maxSection = int(rawLimit)
	}
	tokenReserve := lenPrefixedEncodedLen(len(w.multiGroup.ResumeToken().EncodeBytes())) + 64
	budget := maxSection - tokenReserve
	if budget < 0 {
		budget = 0
	}
	var events []iwire.WatchEventPayload
	usedBytes := 0
	deferred := false
	tryNextErrored := false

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
		ev, tok, ok, err := w.multiGroup.TryNext(ctx)
		if err != nil {
			if len(events) > 0 {
				tryNextErrored = true
				break
			}
			return nil, mapMultiShardTxnError("watch_next", err)
		}
		if !ok {
			break
		}
		added, addErr := tryAddEvent(changeEventToCompositeWirePayload(ev, tok))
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
		ev, tok, err := w.multiGroup.Next(waitCtx)
		cancel()
		if err == nil {
			added, addErr := tryAddEvent(changeEventToCompositeWirePayload(ev, tok))
			if addErr != nil {
				return nil, addErr
			}
			if added {
				for len(events) < maxBatch && !deferred {
					nextEv, nextTok, ok, nextErr := w.multiGroup.TryNext(ctx)
					if nextErr != nil {
						tryNextErrored = true
						break
					}
					if !ok {
						break
					}
					addedNext, addNextErr := tryAddEvent(changeEventToCompositeWirePayload(nextEv, nextTok))
					if addNextErr != nil {
						return nil, addNextErr
					}
					if !addedNext {
						break
					}
				}
			}
		} else if !errors.Is(err, context.DeadlineExceeded) || baseCtx.Err() != nil {
			return nil, mapMultiShardTxnError("watch_next", err)
		}
	}

	var postToken []byte
	if (deferred || tryNextErrored) && len(events) > 0 {
		postToken = events[len(events)-1].Token
	} else {
		postToken = w.multiGroup.LatestScannedCompositeToken().EncodeBytes()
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
