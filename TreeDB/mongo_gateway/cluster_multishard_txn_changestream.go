package mongogateway

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"

	"github.com/snissn/gomap/TreeDB/collections"
	iwire "github.com/snissn/gomap/TreeDB/internal/nativewire"
	"github.com/snissn/gomap/TreeDB/mongo_gateway/wire"
	"go.mongodb.org/mongo-driver/v2/bson"
)

const (
	multiShard2PCMaxConcurrency         = 8
	compositeResumeTokenVersion    byte = 2
	singleShardResumeTokenBytes         = 13
	multiGroupMaxReconnectAttempts      = 3
)

// CoordinatorTxnDecision identifies the durable coordinator decision for a
// cross-shard 2PC transaction.
type CoordinatorTxnDecision uint8

const (
	// DecisionAbort indicates the coordinator decided to abort the transaction.
	DecisionAbort CoordinatorTxnDecision = 1
	// DecisionCommit indicates the coordinator durably decided to commit the
	// transaction; Phase-2 commits must be driven to convergence on retries.
	DecisionCommit CoordinatorTxnDecision = 2
)

// ShardPrepareReceipt is returned by PrepareShardTransaction when a shard
// successfully prepares its portion of a cross-shard transaction.
type ShardPrepareReceipt struct {
	GroupID     string
	Term        uint64
	PrepareLSN  uint64
	CommitToken uint64
}

// ShardParticipant identifies one participating Raft group in a coordinator
// decision record.
type ShardParticipant struct {
	GroupID     string
	Term        uint64
	PrepareLSN  uint64
	CommitToken uint64
}

// ClusterMultiShardTxnProvider is an optional extension interface that a
// ClusterSubmitter may implement to execute cross-shard 2PC multi-document
// transactions spanning >= 2 Raft groups.
type ClusterMultiShardTxnProvider interface {
	ResolveRouteGroup(ctx context.Context, dbName, collection string) (groupID string, term uint64, err error)
	GetShardDocument(ctx context.Context, groupID, collection string, docID []byte) (doc []byte, found bool, err error)
	PrepareShardTransaction(ctx context.Context, txnID, groupID string, expectedTerm uint64, writes []ClusterTxnWrite) (ShardPrepareReceipt, error)
	RecordCoordinatorDecision(ctx context.Context, txnID string, decision CoordinatorTxnDecision, participants []ShardParticipant) error
	CommitShardTransaction(ctx context.Context, txnID, groupID string, commitToken uint64) error
	AbortShardTransaction(ctx context.Context, txnID, groupID string) error
}

// ClusterMultiShardQueryProvider is an optional extension interface that a
// ClusterSubmitter implementing ClusterMultiShardTxnProvider may also implement
// to support cross-shard transactional reads (find, count, aggregate) and
// non-exact-_id transactional update/delete filters over an RYW shard snapshot.
type ClusterMultiShardQueryProvider interface {
	ScanShardDocuments(ctx context.Context, groupID, collection string, maxDocs int) (docs [][]byte, truncated bool, err error)
}

// GroupChangeStreamSource streams committed change events for a single Raft
// group/shard. *collections.ChangeStream satisfies this interface directly.
//
// Remote shard implementations MUST emit materialized DocumentFormatBSON or
// DocumentFormatJSON FullDocument payloads (materializing any shard-local
// DocumentFormatTemplateV1 documents on the owning shard before returning from
// TryNext or Next). The multi-group gateway formatter fails closed with an
// error if a non-empty FullDocument cannot be decoded locally rather than
// silently omitting fullDocument and acknowledging the event.
type GroupChangeStreamSource interface {
	TryNext() (collections.ChangeEvent, bool, error)
	Next(ctx context.Context) (collections.ChangeEvent, error)
	ResumeToken() collections.ChangeResumeToken
	LatestScannedToken() collections.ChangeResumeToken
	Close() error
}

// ClusterMultiGroupChangeStreamProvider is an optional extension interface that
// a ClusterSubmitter may implement to serve sharded database-wide or
// multi-group $changeStream cursors merged in canonical LSN order.
type ClusterMultiGroupChangeStreamProvider interface {
	ListDatabaseGroups(ctx context.Context, dbName string) ([]string, error)
	OpenGroupChangeStream(ctx context.Context, groupID, dbName, collection string, resumeAfter []byte, fullDocument string) (GroupChangeStreamSource, error)
}

type stagedMultiShardWrite struct {
	groupID string
	term    uint64
	write   ClusterTxnWrite
}

type multiShardDocBaseline struct {
	found bool
	doc   []byte
}

func multiShardDocKey(groupID, colName string, docID []byte) string {
	return groupID + "\x00" + colName + "\x00" + string(docID)
}

type multiShard2PCState struct {
	mu               sync.Mutex
	txnID            string
	decisionRecorded bool
	decisionPending  bool
	abortPending     bool
	participants     []ShardParticipant
	committedGroups  map[string]bool
	abortedGroups    map[string]bool
}

func (st *multiShard2PCState) canRetryCommit() bool {
	if st == nil {
		return false
	}
	st.mu.Lock()
	ok := st.decisionRecorded || st.decisionPending
	st.mu.Unlock()
	return ok
}

func (st *multiShard2PCState) canRetryAbort() bool {
	if st == nil {
		return false
	}
	st.mu.Lock()
	ok := st.abortPending && len(st.participants) > 0
	st.mu.Unlock()
	return ok
}

func (st *multiShard2PCState) needsRecovery() bool {
	return st.canRetryCommit() || st.canRetryAbort()
}

type multiShard2PCResult struct {
	ambiguous bool
	state     *multiShard2PCState
	err       error
}

func (s *Server) clusterMultiShardTxnSupported() bool {
	if s == nil || !s.clusterSubmitterConfigured() {
		return false
	}
	_, ok := s.ClusterSubmitter.(ClusterMultiShardTxnProvider)
	return ok
}

func (s *Server) clusterMultiGroupChangeStreamSupported() bool {
	if s == nil || !s.clusterSubmitterConfigured() {
		return false
	}
	_, ok := s.ClusterSubmitter.(ClusterMultiGroupChangeStreamProvider)
	return ok
}

func formatClusterTxnID(key mongoTxnKey) string {
	return fmt.Sprintf("v1:%d:%s:%d:%s:%d:%x:%d",
		len(key.principal.AuthDB), key.principal.AuthDB,
		len(key.principal.Username), key.principal.Username,
		key.principal.Incarnation,
		key.sessionUUID, key.txnNumber,
	)
}

func isClusterCommitAmbiguousError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, collections.ErrCommitAmbiguous) {
		return true
	}
	code, ok := mongoClusterNativeErrorCodeOf(err)
	return ok && code == iwire.ErrCommitAmbiguous
}

func isMultiGroupFailoverError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, ErrClusterTxnSteppedDown) || errors.Is(err, collections.ErrChangeStreamClosed) {
		return true
	}
	code, ok := mongoClusterNativeErrorCodeOf(err)
	return ok && code == iwire.ErrReadOnly
}

func mapMultiShard2PCError(res multiShard2PCResult) (wire.Document, error) {
	if res.err == nil {
		return marshalDocument(bson.D{{Key: "ok", Value: 1.0}})
	}
	if res.ambiguous {
		return mongoUnknownCommitResultError(mongoTxnCodeInternalError, "InternalError", res.err.Error())
	}
	nativeCode, hasNativeCode := mongoClusterNativeErrorCodeOf(res.err)
	if errors.Is(res.err, collections.ErrTxnConflict) {
		return mongoTransientTxnError(mongoTxnCodeWriteConflict, "WriteConflict", "WriteConflict error: this operation conflicted with another operation")
	}
	if errors.Is(res.err, ErrClusterTxnSteppedDown) || (hasNativeCode && nativeCode == iwire.ErrReadOnly) {
		return mongoTransientTxnError(mongoTxnCodeTransactionCoordinatorSteppedDown, "TransactionCoordinatorSteppedDown", res.err.Error())
	}
	if errors.Is(res.err, collections.ErrUniqueIndexConflict) || errors.Is(res.err, collections.ErrDocumentExists) {
		return commandError(mongoTxnCodeDuplicateKey, "DuplicateKey", res.err.Error())
	}
	return commandError(mongoTxnCodeInternalError, "InternalError", res.err.Error())
}

// executeMultiShard2PC runs deterministic two-phase commit across all
// participating Raft groups in staged:
//  1. Group staged writes by GroupID preserving per-shard write order.
//  2. Phase 1: bounded parallel PrepareShardTransaction; cancel on first error,
//     record DecisionAbort (best-effort), and abort all prepared participants.
//  3. Durable decision point: RecordCoordinatorDecision(DecisionCommit).
//  4. Phase 2: bounded parallel CommitShardTransaction; any ambiguous/failed
//     participant returns ambiguous=true with state so idempotent retries
//     re-drive Phase 2 to convergence.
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
		abortCtx := context.WithoutCancel(ctx)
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
		if isClusterCommitAmbiguousError(decErr) || errors.Is(decErr, context.DeadlineExceeded) || errors.Is(decErr, context.Canceled) {
			return multiShard2PCResult{
				ambiguous: true,
				state:     state,
				err:       decErr,
			}
		}
		abortCtx := context.WithoutCancel(ctx)
		abortState := abortMultiShardWithRecovery(abortCtx, provider, txnID, participants)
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
		abortPending:  true,
		participants:  participants,
		abortedGroups: make(map[string]bool, len(participants)),
	}
	if err := redriveMultiShardAbortCleanup(ctx, provider, state); err == nil {
		return nil
	}
	return state
}

// redriveMultiShardAbortCleanup attempts to record a durable DecisionAbort and
// abort every attempted participant not yet confirmed aborted. Recovery is
// considered complete once either a durable DecisionAbort is recorded or every
// participant confirms AbortShardTransaction.
func redriveMultiShardAbortCleanup(ctx context.Context, provider ClusterMultiShardTxnProvider, state *multiShard2PCState) error {
	if ctx == nil {
		ctx = context.Background()
	}
	state.mu.Lock()
	defer state.mu.Unlock()

	if !state.abortPending {
		return nil
	}

	decErr := provider.RecordCoordinatorDecision(ctx, state.txnID, DecisionAbort, state.participants)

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

	if decErr == nil || firstAbortErr == nil {
		state.abortPending = false
		return nil
	}
	return firstAbortErr
}

// redriveMultiShardPhase2Commit drives CommitShardTransaction for every
// participant not yet confirmed committed in state. Safe for concurrent
// idempotent commitTransaction retries.
func redriveMultiShardPhase2Commit(ctx context.Context, provider ClusterMultiShardTxnProvider, state *multiShard2PCState) error {
	if ctx == nil {
		ctx = context.Background()
	}
	state.mu.Lock()
	defer state.mu.Unlock()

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

func (s *Server) stageMultiShardTxnCommand(ctx context.Context, provider ClusterMultiShardTxnProvider, entry *mongoActiveTxn, txnKey mongoTxnKey, cursorOwner int64, name string, command wire.Document, sequences []wire.DocumentSequence) (wire.Document, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	db, err := commandString(command, "$db")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	collection, err := commandString(command, name)
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	colName, err := gatewayCollectionName(db, collection)
	if err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}

	groupID, term, routeErr := provider.ResolveRouteGroup(ctx, db, collection)
	if routeErr != nil {
		return mongoClusterMutationCommandError(routeErr)
	}
	if strings.TrimSpace(groupID) == "" {
		return mongoTransientTxnError(
			commandCodeNotWritablePrimary,
			"NotWritablePrimary",
			fmt.Sprintf("collection %s.%s resolved to empty group id", db, collection),
		)
	}

	switch name {
	case "insert":
		docs, err := commandDocuments(command, sequences, "documents")
		if err != nil {
			return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
		}
		staged := make([]ClusterTxnWrite, 0, len(docs))
		for _, doc := range docs {
			id, payload, err := prepareInsertDocument(doc, collections.DocumentFormatBSON)
			if err != nil {
				return commandError(commandCodeBadValue, "BadValue", err.Error())
			}
			_, exists, baseFound, baseDoc, err := lookupMultiShardTxnDocument(ctx, provider, entry, staged, groupID, colName, id)
			if err != nil {
				return mongoClusterMutationCommandError(err)
			}
			if exists {
				return commandError(mongoTxnCodeDuplicateKey, "DuplicateKey", fmt.Sprintf("E11000 duplicate key error collection: %s", colName))
			}
			staged = append(staged, ClusterTxnWrite{
				Collection:           colName,
				DocumentID:           id,
				Document:             payload,
				Op:                   ClusterTxnWriteInsert,
				HasExpectedPrev:      true,
				ExpectedPrevFound:    baseFound,
				ExpectedPrevDocument: baseDoc,
			})
		}
		for _, w := range staged {
			entry.recordMultiShardWrite(groupID, term, w)
		}
		return marshalDocument(bson.D{
			{Key: "n", Value: int32(len(staged))},
			{Key: "ok", Value: 1.0},
		})

	case "find":
		filter, err := commandOptionalDocument(command, "filter")
		if err != nil {
			return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
		}
		plan, err := parseFindPlan(command, filter)
		if err != nil {
			return commandError(commandCodeBadValue, "BadValue", err.Error())
		}
		batchSize, batchSizeSet, err := optionalInt32FieldWithPresence(command, "batchSize")
		if err != nil {
			return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
		}
		singleBatch, err := optionalBoolField(command, "singleBatch")
		if err != nil {
			return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
		}
		var rows []multiShardOverlayDoc
		if exactID, ok := planExactIDKey(plan); ok {
			doc, found, baseFound, baseDoc, err := lookupMultiShardTxnDocument(ctx, provider, entry, nil, groupID, colName, exactID)
			if err != nil {
				return mongoClusterMutationCommandError(err)
			}
			if found {
				rows = []multiShardOverlayDoc{{
					id:        exactID,
					doc:       doc,
					baseFound: baseFound,
					baseDoc:   baseDoc,
				}}
			}
		} else {
			qp, ok := provider.(ClusterMultiShardQueryProvider)
			if !ok {
				return commandError(commandCodeBadValue, "BadValue", "cross-shard transactional find with non-_id filter requires ClusterMultiShardQueryProvider")
			}
			rows, err = scanMultiShardTxnCollection(ctx, qp, entry, nil, groupID, colName, s.maxFindScanDocuments())
			if err != nil {
				return mongoClusterMutationCommandError(err)
			}
		}
		matched := make([]wire.Document, 0, len(rows))
		for _, row := range rows {
			ok, err := documentMatchesPlan(row.doc, plan)
			if err != nil {
				return commandError(commandCodeBadValue, "BadValue", err.Error())
			}
			if ok {
				matched = append(matched, row.doc)
			}
		}
		if plan.sort.field != "" || len(plan.sort.terms) > 0 {
			if err := validateFindSortDocuments(matched, plan.sort); err != nil {
				return commandError(commandCodeBadValue, "BadValue", err.Error())
			}
			sort.SliceStable(matched, func(i, j int) bool {
				return compareDocumentsForFindSort(matched[i], matched[j], plan.sort) < 0
			})
		}
		if plan.skip > 0 {
			if int(plan.skip) >= len(matched) {
				matched = nil
			} else {
				matched = matched[plan.skip:]
			}
		}
		if plan.limit > 0 && int(plan.limit) < len(matched) {
			matched = matched[:plan.limit]
		}
		ns := db + "." + collection
		if singleBatch {
			normalizedBatchSize, err := normalizeBatchSize(int(batchSize), batchSizeSet, defaultCursorBatchSize)
			if err != nil {
				return commandError(commandCodeBadValue, "BadValue", err.Error())
			}
			firstBatch, _, err := documentsBatchWithLimit(matched, plan.projection, normalizedBatchSize, s.maxFindBatchBytes())
			if err != nil {
				return commandError(commandCodeBadValue, "BadValue", err.Error())
			}
			return marshalCursorResponseWithID(ns, 0, "firstBatch", firstBatch)
		}
		cursorID, firstBatch, err := s.openCursorForTransaction(ns, matched, plan.projection, int(batchSize), batchSizeSet, defaultCursorBatchSize, cursorOwner, txnKey)
		if err != nil {
			return commandError(commandCodeBadValue, "BadValue", err.Error())
		}
		return marshalCursorResponseWithID(ns, cursorID, "firstBatch", firstBatch)

	case "count":
		filter, err := commandOptionalDocument(command, "query")
		if err != nil {
			return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
		}
		predicates, orBranches, norBranches, err := parseFindFilter(filter)
		if err != nil {
			return commandError(commandCodeBadValue, "BadValue", err.Error())
		}
		skip, limit, err := parseFindPagination(command)
		if err != nil {
			return commandError(commandCodeBadValue, "BadValue", err.Error())
		}
		plan := finalizeFindPlan(findPlan{
			predicates:  predicates,
			orBranches:  orBranches,
			norBranches: norBranches,
			skip:        skip,
			limit:       limit,
		})
		var rows []multiShardOverlayDoc
		if exactID, ok := planExactIDKey(plan); ok {
			doc, found, baseFound, baseDoc, err := lookupMultiShardTxnDocument(ctx, provider, entry, nil, groupID, colName, exactID)
			if err != nil {
				return mongoClusterMutationCommandError(err)
			}
			if found {
				rows = []multiShardOverlayDoc{{
					id:        exactID,
					doc:       doc,
					baseFound: baseFound,
					baseDoc:   baseDoc,
				}}
			}
		} else {
			qp, ok := provider.(ClusterMultiShardQueryProvider)
			if !ok {
				return commandError(commandCodeBadValue, "BadValue", "cross-shard transactional count with non-_id filter requires ClusterMultiShardQueryProvider")
			}
			rows, err = scanMultiShardTxnCollection(ctx, qp, entry, nil, groupID, colName, s.maxFindScanDocuments())
			if err != nil {
				return mongoClusterMutationCommandError(err)
			}
		}
		var matched int64
		for _, row := range rows {
			ok, err := documentMatchesPlan(row.doc, plan)
			if err != nil {
				return commandError(commandCodeBadValue, "BadValue", err.Error())
			}
			if ok {
				matched++
			}
		}
		if plan.skip > 0 {
			if int64(plan.skip) >= matched {
				matched = 0
			} else {
				matched -= int64(plan.skip)
			}
		}
		if plan.limit > 0 && int64(plan.limit) < matched {
			matched = int64(plan.limit)
		}
		return marshalDocument(bson.D{
			{Key: "n", Value: matched},
			{Key: "ok", Value: 1.0},
		})

	case "aggregate":
		pipeline, err := commandDocumentArray(command, "pipeline")
		if err != nil {
			return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
		}
		cursorDoc, err := requiredDocumentField(command, "cursor")
		if err != nil {
			return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
		}
		if err := validateAggregateCursor(cursorDoc); err != nil {
			return commandError(commandCodeBadValue, "BadValue", err.Error())
		}
		batchSize, batchSizeSet, err := optionalInt32FieldWithPresence(cursorDoc, "batchSize")
		if err != nil {
			return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
		}
		if _, err := normalizeBatchSize(int(batchSize), batchSizeSet, defaultCursorBatchSize); err != nil {
			return commandError(commandCodeBadValue, "BadValue", err.Error())
		}
		stages, err := parseAggregateStages(pipeline)
		if err != nil {
			return commandError(commandCodeBadValue, "BadValue", err.Error())
		}
		var rows []multiShardOverlayDoc
		if len(stages) > 0 && stages[0].name == "$match" {
			if exactID, ok := planExactIDKey(stages[0].plan); ok {
				doc, found, baseFound, baseDoc, err := lookupMultiShardTxnDocument(ctx, provider, entry, nil, groupID, colName, exactID)
				if err != nil {
					return mongoClusterMutationCommandError(err)
				}
				if found {
					rows = []multiShardOverlayDoc{{
						id:        exactID,
						doc:       doc,
						baseFound: baseFound,
						baseDoc:   baseDoc,
					}}
				}
				goto runAggregate
			}
		}
		{
			qp, ok := provider.(ClusterMultiShardQueryProvider)
			if !ok {
				return commandError(commandCodeBadValue, "BadValue", "cross-shard transactional aggregate requires ClusterMultiShardQueryProvider")
			}
			rows, err = scanMultiShardTxnCollection(ctx, qp, entry, nil, groupID, colName, s.maxFindScanDocuments())
			if err != nil {
				return mongoClusterMutationCommandError(err)
			}
		}
	runAggregate:
		docs := make([]wire.Document, len(rows))
		for i := range rows {
			docs[i] = rows[i].doc
		}
		resultDocs, err := executeAggregateStages(ctx, docs, stages)
		if err != nil {
			return commandError(commandCodeBadValue, "BadValue", err.Error())
		}
		ns := db + "." + collection
		cursorID, firstBatch, err := s.openCursorForTransaction(ns, resultDocs, compiledProjection{}, int(batchSize), batchSizeSet, defaultCursorBatchSize, cursorOwner, txnKey)
		if err != nil {
			return commandError(commandCodeBadValue, "BadValue", err.Error())
		}
		return marshalCursorResponseWithID(ns, cursorID, "firstBatch", firstBatch)

	case "update":
		updates, err := commandDocuments(command, sequences, "updates")
		if err != nil {
			return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
		}
		staged := make([]ClusterTxnWrite, 0, len(updates))
		var matchedTotal, modifiedTotal int32
		var upserted []mongoUpdateUpserted
		for i, upd := range updates {
			item, err := parseMongoUpdateItem(i, upd)
			if err != nil {
				return mongoUpdateParseCommandError(err)
			}
			rawUpd := bson.Raw(upd)
			qDoc, ok := rawUpd.Lookup("q").DocumentOK()
			if !ok {
				return commandError(commandCodeBadValue, "BadValue", "update entry missing q document")
			}
			if idBytes, exactErr := extractExactIDFilter(qDoc, "update"); exactErr == nil {
				item.key = idBytes
				existing, found, baseFound, baseDoc, err := lookupMultiShardTxnDocument(ctx, provider, entry, staged, groupID, colName, idBytes)
				if err != nil {
					return mongoClusterMutationCommandError(err)
				}
				if !found {
					if !item.upsert {
						continue
					}
					upsertDoc, err := mongoUpsertDocument(item)
					if err != nil {
						return commandError(commandCodeBadValue, "BadValue", err.Error())
					}
					id, payload, err := prepareInsertDocument(upsertDoc, collections.DocumentFormatBSON)
					if err != nil {
						return commandError(commandCodeBadValue, "BadValue", err.Error())
					}
					staged = append(staged, ClusterTxnWrite{
						Collection:           colName,
						DocumentID:           id,
						Document:             payload,
						Op:                   ClusterTxnWritePut,
						HasExpectedPrev:      true,
						ExpectedPrevFound:    baseFound,
						ExpectedPrevDocument: baseDoc,
					})
					matchedTotal++
					upserted = append(upserted, mongoUpdateUpserted{
						index: i,
						id:    bson.Raw(upsertDoc).Lookup("_id"),
					})
					continue
				}

				matchedTotal++
				replacement, changed, err := applyMongoUpdateToBSONDocument(item, existing)
				if err != nil {
					return commandError(commandCodeBadValue, "BadValue", err.Error())
				}
				if !changed {
					continue
				}
				op := ClusterTxnWriteUpdate
				if len(item.mutation.replace) > 0 {
					op = ClusterTxnWritePut
				}
				staged = append(staged, ClusterTxnWrite{
					Collection:           colName,
					DocumentID:           idBytes,
					Document:             replacement,
					Op:                   op,
					HasExpectedPrev:      true,
					ExpectedPrevFound:    baseFound,
					ExpectedPrevDocument: baseDoc,
				})
				modifiedTotal++
				continue
			} else {
				qp, ok := provider.(ClusterMultiShardQueryProvider)
				if !ok {
					return commandError(commandCodeBadValue, "BadValue", exactErr.Error())
				}
				rows, err := scanMultiShardTxnCollection(ctx, qp, entry, staged, groupID, colName, s.maxFindScanDocuments())
				if err != nil {
					return mongoClusterMutationCommandError(err)
				}
				itemMatched := false
				for _, row := range rows {
					match, err := documentMatchesPlan(row.doc, item.plan)
					if err != nil {
						return commandError(commandCodeBadValue, "BadValue", err.Error())
					}
					if match && len(item.elemMatchPreds) > 0 {
						match, err = documentMatchesPositionalElemMatch(row.doc, item.elemMatchPreds)
						if err != nil {
							return commandError(commandCodeBadValue, "BadValue", err.Error())
						}
					}
					if !match {
						continue
					}
					itemMatched = true
					matchedTotal++
					itemCopy := item
					itemCopy.key = row.id
					replacement, changed, err := applyMongoUpdateToBSONDocument(itemCopy, row.doc)
					if err != nil {
						return commandError(commandCodeBadValue, "BadValue", err.Error())
					}
					if changed {
						op := ClusterTxnWriteUpdate
						if len(itemCopy.mutation.replace) > 0 {
							op = ClusterTxnWritePut
						}
						staged = append(staged, ClusterTxnWrite{
							Collection:           colName,
							DocumentID:           append([]byte(nil), row.id...),
							Document:             replacement,
							Op:                   op,
							HasExpectedPrev:      true,
							ExpectedPrevFound:    row.baseFound,
							ExpectedPrevDocument: append([]byte(nil), row.baseDoc...),
						})
						modifiedTotal++
					}
					if !item.multi {
						break
					}
				}
				if !itemMatched && item.upsert {
					upsertDoc, err := mongoUpsertDocument(item)
					if err != nil {
						return commandError(commandCodeBadValue, "BadValue", err.Error())
					}
					id, payload, err := prepareInsertDocument(upsertDoc, collections.DocumentFormatBSON)
					if err != nil {
						return commandError(commandCodeBadValue, "BadValue", err.Error())
					}
					_, exists, baseFound, baseDoc, err := lookupMultiShardTxnDocument(ctx, provider, entry, staged, groupID, colName, id)
					if err != nil {
						return mongoClusterMutationCommandError(err)
					}
					if exists {
						return commandError(mongoTxnCodeDuplicateKey, "DuplicateKey", fmt.Sprintf("E11000 duplicate key error collection: %s", colName))
					}
					staged = append(staged, ClusterTxnWrite{
						Collection:           colName,
						DocumentID:           id,
						Document:             payload,
						Op:                   ClusterTxnWritePut,
						HasExpectedPrev:      true,
						ExpectedPrevFound:    baseFound,
						ExpectedPrevDocument: baseDoc,
					})
					matchedTotal++
					upserted = append(upserted, mongoUpdateUpserted{
						index: i,
						id:    bson.Raw(upsertDoc).Lookup("_id"),
					})
				}
			}
		}
		for _, w := range staged {
			entry.recordMultiShardWrite(groupID, term, w)
		}
		if len(upserted) > 0 {
			return marshalUpdateResponse(matchedTotal, modifiedTotal, upserted)
		}
		return marshalUpdateResponse(matchedTotal, modifiedTotal)

	case "delete":
		deletes, err := commandDocuments(command, sequences, "deletes")
		if err != nil {
			return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
		}
		staged := make([]ClusterTxnWrite, 0, len(deletes))
		var deleted int32
		for i, del := range deletes {
			delItem, err := parseMongoDeleteItem(i, del)
			if err != nil {
				return mongoUpdateParseCommandError(err)
			}
			qDoc, ok := bson.Raw(del).Lookup("q").DocumentOK()
			if !ok {
				return commandError(commandCodeBadValue, "BadValue", "delete entry missing q document")
			}
			if idBytes, exactErr := extractExactIDFilter(qDoc, "delete"); exactErr == nil {
				_, found, baseFound, baseDoc, err := lookupMultiShardTxnDocument(ctx, provider, entry, staged, groupID, colName, idBytes)
				if err != nil {
					return mongoClusterMutationCommandError(err)
				}
				if !found {
					continue
				}
				staged = append(staged, ClusterTxnWrite{
					Collection:           colName,
					DocumentID:           idBytes,
					Op:                   ClusterTxnWriteDelete,
					HasExpectedPrev:      true,
					ExpectedPrevFound:    baseFound,
					ExpectedPrevDocument: baseDoc,
				})
				deleted++
				continue
			} else {
				qp, ok := provider.(ClusterMultiShardQueryProvider)
				if !ok {
					return commandError(commandCodeBadValue, "BadValue", exactErr.Error())
				}
				rows, err := scanMultiShardTxnCollection(ctx, qp, entry, staged, groupID, colName, s.maxFindScanDocuments())
				if err != nil {
					return mongoClusterMutationCommandError(err)
				}
				for _, row := range rows {
					match, err := documentMatchesPlan(row.doc, delItem.plan)
					if err != nil {
						return commandError(commandCodeBadValue, "BadValue", err.Error())
					}
					if !match {
						continue
					}
					staged = append(staged, ClusterTxnWrite{
						Collection:           colName,
						DocumentID:           append([]byte(nil), row.id...),
						Op:                   ClusterTxnWriteDelete,
						HasExpectedPrev:      true,
						ExpectedPrevFound:    row.baseFound,
						ExpectedPrevDocument: append([]byte(nil), row.baseDoc...),
					})
					deleted++
					if delItem.limit == 1 {
						break
					}
				}
			}
		}
		for _, w := range staged {
			entry.recordMultiShardWrite(groupID, term, w)
		}
		return marshalDocument(bson.D{
			{Key: "n", Value: deleted},
			{Key: "ok", Value: 1.0},
		})

	default:
		return commandError(commandCodeBadValue, "BadValue", "Mongo gateway cross-shard transaction does not support command "+name)
	}
}

type multiShardOverlayDoc struct {
	id        []byte
	doc       wire.Document
	baseFound bool
	baseDoc   []byte
}

// scanMultiShardTxnCollection scans committed shard documents via
// queryProvider.ScanShardDocuments on the first scan of (groupID, colName),
// freezes that committed snapshot membership in entry.multiShardColSnapshots
// (and records first-read OCC baselines in entry.multiShardBaselines so
// subsequent scans never admit newly committed external phantoms), and overlays
// uncommitted staged writes from entry.multiShardWrites and pending (the
// current command batch) in deterministic _id order.
func scanMultiShardTxnCollection(
	ctx context.Context,
	queryProvider ClusterMultiShardQueryProvider,
	entry *mongoActiveTxn,
	pending []ClusterTxnWrite,
	groupID, colName string,
	maxDocs int,
) ([]multiShardOverlayDoc, error) {
	colKey := groupID + "\x00" + colName
	var overlay map[string]multiShardOverlayDoc

	if entry != nil && entry.multiShardColSnapshots != nil {
		if snap, scanned := entry.multiShardColSnapshots[colKey]; scanned {
			overlay = make(map[string]multiShardOverlayDoc, len(snap))
			for docIDStr, rawDoc := range snap {
				cloned := append([]byte(nil), rawDoc...)
				overlay[docIDStr] = multiShardOverlayDoc{
					id:        []byte(docIDStr),
					doc:       cloned,
					baseFound: true,
					baseDoc:   append([]byte(nil), cloned...),
				}
			}
		}
	}

	if overlay == nil {
		committedDocs, truncated, err := queryProvider.ScanShardDocuments(ctx, groupID, colName, maxDocs)
		if err != nil {
			return nil, err
		}
		if truncated || (maxDocs > 0 && len(committedDocs) > maxDocs) {
			return nil, fmt.Errorf("Mongo gateway transaction scan requires a bounded scan and exceeded %d documents", maxDocs)
		}
		overlay = make(map[string]multiShardOverlayDoc, len(committedDocs))
		snap := make(map[string][]byte, len(committedDocs))
		if entry != nil && entry.multiShardBaselines == nil {
			entry.multiShardBaselines = make(map[string]multiShardDocBaseline)
		}
		for _, rawDoc := range committedDocs {
			idVal := bson.Raw(rawDoc).Lookup("_id")
			if idVal.IsZero() {
				return nil, fmt.Errorf("shard document in %s.%s missing _id", groupID, colName)
			}
			docID, err := encodePrimaryKey(idVal)
			if err != nil {
				return nil, err
			}
			cloned := append([]byte(nil), rawDoc...)
			bKey := multiShardDocKey(groupID, colName, docID)
			if entry != nil {
				if b, exists := entry.multiShardBaselines[bKey]; exists {
					if b.found {
						baseClone := append([]byte(nil), b.doc...)
						snap[string(docID)] = append([]byte(nil), baseClone...)
						overlay[string(docID)] = multiShardOverlayDoc{
							id:        docID,
							doc:       baseClone,
							baseFound: true,
							baseDoc:   append([]byte(nil), baseClone...),
						}
					}
					continue
				}
				entry.multiShardBaselines[bKey] = multiShardDocBaseline{
					found: true,
					doc:   append([]byte(nil), cloned...),
				}
			}
			snap[string(docID)] = append([]byte(nil), cloned...)
			overlay[string(docID)] = multiShardOverlayDoc{
				id:        docID,
				doc:       cloned,
				baseFound: true,
				baseDoc:   append([]byte(nil), cloned...),
			}
		}
		if entry != nil && len(entry.multiShardBaselines) > 0 {
			prefix := groupID + "\x00" + colName + "\x00"
			for bKey, b := range entry.multiShardBaselines {
				if !strings.HasPrefix(bKey, prefix) || !b.found {
					continue
				}
				docIDStr := bKey[len(prefix):]
				if _, already := overlay[docIDStr]; already {
					continue
				}
				baseClone := append([]byte(nil), b.doc...)
				snap[docIDStr] = append([]byte(nil), baseClone...)
				overlay[docIDStr] = multiShardOverlayDoc{
					id:        []byte(docIDStr),
					doc:       baseClone,
					baseFound: true,
					baseDoc:   append([]byte(nil), baseClone...),
				}
			}
		}
		if entry != nil {
			if entry.multiShardColSnapshots == nil {
				entry.multiShardColSnapshots = make(map[string]map[string][]byte)
			}
			entry.multiShardColSnapshots[colKey] = snap
		}
	}
	applyWrite := func(w ClusterTxnWrite) {
		docIDStr := string(w.DocumentID)
		if w.Op == ClusterTxnWriteDelete {
			delete(overlay, docIDStr)
			return
		}
		bf, bd := w.ExpectedPrevFound, append([]byte(nil), w.ExpectedPrevDocument...)
		if entry != nil && entry.multiShardBaselines != nil {
			if b, ok := entry.multiShardBaselines[multiShardDocKey(groupID, colName, w.DocumentID)]; ok {
				bf = b.found
				bd = append([]byte(nil), b.doc...)
			}
		}
		overlay[docIDStr] = multiShardOverlayDoc{
			id:        append([]byte(nil), w.DocumentID...),
			doc:       append([]byte(nil), w.Document...),
			baseFound: bf,
			baseDoc:   bd,
		}
	}
	if entry != nil {
		for _, sw := range entry.multiShardWrites {
			if sw.groupID == groupID && sw.write.Collection == colName {
				applyWrite(sw.write)
			}
		}
	}
	for _, w := range pending {
		if w.Collection == colName {
			applyWrite(w)
		}
	}
	rows := make([]multiShardOverlayDoc, 0, len(overlay))
	for _, row := range overlay {
		rows = append(rows, row)
	}
	sort.Slice(rows, func(i, j int) bool {
		return bytes.Compare(rows[i].id, rows[j].id) < 0
	})
	return rows, nil
}

// lookupMultiShardTxnDocument provides read-your-writes lookup over uncommitted
// mutations in pending (the current command batch) and entry.multiShardWrites,
// falling back to provider.GetShardDocument for committed shard state.
//
// It also returns the transaction's first-observed committed baseline
// (baseFound, baseDoc) for (groupID, colName, docID) so staged writes carry an
// OCC read precondition validated at PrepareShardTransaction.
func lookupMultiShardTxnDocument(
	ctx context.Context,
	provider ClusterMultiShardTxnProvider,
	entry *mongoActiveTxn,
	pending []ClusterTxnWrite,
	groupID, colName string,
	docID []byte,
) (doc []byte, found bool, baseFound bool, baseDoc []byte, err error) {
	key := multiShardDocKey(groupID, colName, docID)
	for i := len(pending) - 1; i >= 0; i-- {
		w := pending[i]
		if w.Collection == colName && bytes.Equal(w.DocumentID, docID) {
			bf, bd := w.ExpectedPrevFound, append([]byte(nil), w.ExpectedPrevDocument...)
			if entry != nil && entry.multiShardBaselines != nil {
				if b, ok := entry.multiShardBaselines[key]; ok {
					bf = b.found
					bd = append([]byte(nil), b.doc...)
				}
			}
			if w.Op == ClusterTxnWriteDelete {
				return nil, false, bf, bd, nil
			}
			return append([]byte(nil), w.Document...), true, bf, bd, nil
		}
	}
	if entry != nil {
		for i := len(entry.multiShardWrites) - 1; i >= 0; i-- {
			sw := entry.multiShardWrites[i]
			if sw.groupID == groupID && sw.write.Collection == colName && bytes.Equal(sw.write.DocumentID, docID) {
				bf, bd := sw.write.ExpectedPrevFound, append([]byte(nil), sw.write.ExpectedPrevDocument...)
				if entry.multiShardBaselines != nil {
					if b, ok := entry.multiShardBaselines[key]; ok {
						bf = b.found
						bd = append([]byte(nil), b.doc...)
					}
				}
				if sw.write.Op == ClusterTxnWriteDelete {
					return nil, false, bf, bd, nil
				}
				return append([]byte(nil), sw.write.Document...), true, bf, bd, nil
			}
		}
		if entry.multiShardBaselines != nil {
			if b, ok := entry.multiShardBaselines[key]; ok {
				if !b.found {
					return nil, false, false, nil, nil
				}
				cloned := append([]byte(nil), b.doc...)
				return cloned, true, true, append([]byte(nil), cloned...), nil
			}
		}
		if entry.multiShardColSnapshots != nil {
			colKey := groupID + "\x00" + colName
			if snap, scanned := entry.multiShardColSnapshots[colKey]; scanned {
				if entry.multiShardBaselines == nil {
					entry.multiShardBaselines = make(map[string]multiShardDocBaseline)
				}
				if rawDoc, ok := snap[string(docID)]; ok {
					cloned := append([]byte(nil), rawDoc...)
					entry.multiShardBaselines[key] = multiShardDocBaseline{
						found: true,
						doc:   append([]byte(nil), cloned...),
					}
					return cloned, true, true, append([]byte(nil), cloned...), nil
				}
				entry.multiShardBaselines[key] = multiShardDocBaseline{
					found: false,
				}
				return nil, false, false, nil, nil
			}
		}
	}
	curDoc, curFound, err := provider.GetShardDocument(ctx, groupID, colName, docID)
	if err != nil {
		return nil, false, false, nil, err
	}
	var cloned []byte
	if curFound {
		cloned = append([]byte(nil), curDoc...)
	}
	if entry != nil {
		if entry.multiShardBaselines == nil {
			entry.multiShardBaselines = make(map[string]multiShardDocBaseline)
		}
		if _, exists := entry.multiShardBaselines[key]; !exists {
			entry.multiShardBaselines[key] = multiShardDocBaseline{
				found: curFound,
				doc:   append([]byte(nil), cloned...),
			}
		}
	}
	if !curFound {
		return nil, false, false, nil, nil
	}
	return cloned, true, true, append([]byte(nil), cloned...), nil
}

func applyMongoUpdateToBSONDocument(update mongoUpdateItem, existing []byte) ([]byte, bool, error) {
	raw := wire.Document(existing)
	var updated wire.Document
	var changed bool
	var err error
	if update.pureSet {
		if update.bsonSetFieldsOK {
			updated, changed, err = applyBSONSetUpdate(raw, update.bsonSetFields)
		} else {
			updated, changed, err = applySetUpdate(raw, update.updateDoc)
		}
	} else {
		updated, changed, err = applyMongoMutationWithContext(raw, update.mutation, false, update.plan, update.elemMatchPreds)
	}
	if err != nil {
		return nil, false, fmt.Errorf("updates[%d]: %w", update.index, err)
	}
	updatedKey, encoded, err := prepareInsertDocument(updated, collections.DocumentFormatBSON)
	if err != nil {
		return nil, false, fmt.Errorf("updates[%d]: %w", update.index, err)
	}
	if !bytes.Equal(updatedKey, update.key) {
		return nil, false, fmt.Errorf("updates[%d]: Mongo gateway update cannot modify _id", update.index)
	}
	if !changed || bytes.Equal(encoded, existing) {
		return nil, false, nil
	}
	return encoded, true, nil
}

// extractExactIDFilter validates that qDoc contains solely an exact single _id
// equality predicate (rejecting extra filter fields or query operators such as
// {$in: ...} before any cross-shard write is staged).
func extractExactIDFilter(qDoc bson.Raw, cmdName string) ([]byte, error) {
	elems, err := qDoc.Elements()
	if err != nil {
		return nil, err
	}
	if len(elems) != 1 {
		return nil, fmt.Errorf("cross-shard transactional %s requires an exact single _id equality filter", cmdName)
	}
	key, err := elems[0].KeyErr()
	if err != nil {
		return nil, err
	}
	if key != "_id" {
		return nil, fmt.Errorf("cross-shard transactional %s requires an exact single _id equality filter", cmdName)
	}
	idVal := elems[0].Value()
	if idVal.IsZero() {
		return nil, fmt.Errorf("cross-shard transactional %s requires _id in filter", cmdName)
	}
	if idVal.Type == bson.TypeEmbeddedDocument {
		subDoc, ok := idVal.DocumentOK()
		if !ok {
			return nil, fmt.Errorf("cross-shard transactional %s _id filter is invalid", cmdName)
		}
		subElems, err := subDoc.Elements()
		if err != nil {
			return nil, err
		}
		for _, se := range subElems {
			sk, err := se.KeyErr()
			if err != nil {
				return nil, err
			}
			if strings.HasPrefix(sk, "$") {
				return nil, fmt.Errorf("cross-shard transactional %s does not support query operator %q on _id", cmdName, sk)
			}
		}
	}
	return encodePrimaryKey(idVal)
}

// --- Composite v2 resume token for multi-group $changeStream ---

// CompositeResumeToken encodes the per-shard ChangeResumeToken positions of a
// multi-group $changeStream in canonical v2 binary/hex form.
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

func parseCompositeResumeTokenField(doc bson.Raw, field string) (*CompositeResumeToken, error) {
	val := doc.Lookup(field)
	if val.IsZero() {
		return nil, nil
	}
	tokDoc, ok := val.DocumentOK()
	if !ok {
		return nil, fmt.Errorf("%s must be a document", field)
	}
	dataVal := tokDoc.Lookup("_data")
	if dataVal.IsZero() {
		return nil, collections.ErrChangeStreamInvalidToken
	}
	switch dataVal.Type {
	case bson.TypeString:
		tok, err := ParseCompositeResumeTokenHex(dataVal.StringValue())
		if err != nil {
			return nil, err
		}
		return &tok, nil
	case bson.TypeBinary:
		_, raw := dataVal.Binary()
		tok, err := ParseCompositeResumeTokenBytes(raw)
		if err != nil {
			return nil, err
		}
		return &tok, nil
	default:
		return nil, collections.ErrChangeStreamInvalidToken
	}
}

// --- Deterministic k-way LSN-ordered multiGroupChangeStream merger ---

type multiGroupShardStream struct {
	groupID   string
	src       GroupChangeStreamSource
	peeked    *collections.ChangeEvent
	lastToken collections.ChangeResumeToken
}

type multiGroupChangeStream struct {
	provider       ClusterMultiGroupChangeStreamProvider
	dbName         string
	collection     string
	fullDocument   string
	shards         []*multiGroupShardStream // sorted by groupID
	compositeToken CompositeResumeToken

	mu          sync.Mutex
	closed      bool
	closeCtx    context.Context
	closeCancel context.CancelFunc
}

func openMultiGroupChangeStream(ctx context.Context, provider ClusterMultiGroupChangeStreamProvider, dbName, collection string, resumeAfter *CompositeResumeToken, fullDocument string) (*multiGroupChangeStream, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if fullDocument == "" {
		fullDocument = "default"
	}
	rawGroups, err := provider.ListDatabaseGroups(ctx, dbName)
	if err != nil {
		return nil, err
	}
	if len(rawGroups) == 0 {
		return nil, fmt.Errorf("no shard groups available for database %q", dbName)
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
		return nil, fmt.Errorf("no valid shard groups available for database %q", dbName)
	}
	sort.Strings(groups)

	closeCtx, closeCancel := context.WithCancel(context.Background())
	m := &multiGroupChangeStream{
		provider:       provider,
		dbName:         dbName,
		collection:     collection,
		fullDocument:   fullDocument,
		shards:         make([]*multiGroupShardStream, 0, len(groups)),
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
		src, openErr := provider.OpenGroupChangeStream(ctx, g, dbName, collection, resumeBytes, fullDocument)
		if openErr != nil {
			_ = m.Close()
			return nil, openErr
		}
		if srcTok := src.ResumeToken(); srcTok.Compare(initTok) > 0 {
			initTok = srcTok
		}
		m.shards = append(m.shards, &multiGroupShardStream{
			groupID:   g,
			src:       src,
			lastToken: initTok,
		})
		m.compositeToken.Groups[g] = initTok
	}
	return m, nil
}

func (m *multiGroupChangeStream) isClosed() bool {
	m.mu.Lock()
	closed := m.closed
	m.mu.Unlock()
	return closed
}

func (m *multiGroupChangeStream) shardSource(sh *multiGroupShardStream) (GroupChangeStreamSource, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return nil, false
	}
	return sh.src, true
}

func compareMultiGroupEvents(aGroup string, a collections.ChangeEvent, bGroup string, b collections.ChangeEvent) int {
	at := a.ClusterTime.UnixNano()
	bt := b.ClusterTime.UnixNano()
	if at < bt {
		return -1
	}
	if at > bt {
		return 1
	}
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
	return 0
}

func (m *multiGroupChangeStream) reconnectShard(ctx context.Context, shard *multiGroupShardStream) error {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return collections.ErrChangeStreamClosed
	}
	oldSrc := shard.src
	m.mu.Unlock()

	if oldSrc != nil {
		_ = oldSrc.Close()
	}

	// Always pass the canonical 13-byte encoded token (even when zero) so the
	// provider explicitly replays after the shard's saved position rather than
	// jumping to current head.
	resumeBytes := shard.lastToken.EncodeBytes()
	src, err := m.provider.OpenGroupChangeStream(ctx, shard.groupID, m.dbName, m.collection, resumeBytes, m.fullDocument)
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

func (m *multiGroupChangeStream) tryNextShard(ctx context.Context, shard *multiGroupShardStream) (collections.ChangeEvent, bool, error) {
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
		if !isMultiGroupFailoverError(err) {
			return collections.ChangeEvent{}, false, err
		}
		if reconnErr := m.reconnectShard(ctx, shard); reconnErr != nil {
			return collections.ChangeEvent{}, false, reconnErr
		}
	}
	return collections.ChangeEvent{}, false, ErrClusterTxnSteppedDown
}

func (m *multiGroupChangeStream) popMinPeeked() (collections.ChangeEvent, CompositeResumeToken, bool) {
	bestIdx := -1
	for i, sh := range m.shards {
		if sh.peeked == nil {
			continue
		}
		if bestIdx < 0 || compareMultiGroupEvents(sh.groupID, *sh.peeked, m.shards[bestIdx].groupID, *m.shards[bestIdx].peeked) < 0 {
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

// TryNext returns the globally minimal ready event across all shards without blocking.
func (m *multiGroupChangeStream) TryNext(ctx context.Context) (collections.ChangeEvent, CompositeResumeToken, bool, error) {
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

// Next blocks until at least one shard yields an event or ctx expires, returning
// the globally minimal event across all ready shards.
func (m *multiGroupChangeStream) Next(ctx context.Context) (collections.ChangeEvent, CompositeResumeToken, error) {
	if m.isClosed() {
		return collections.ChangeEvent{}, CompositeResumeToken{}, collections.ErrChangeStreamClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	ev, tok, ok, err := m.TryNext(ctx)
	if err != nil {
		return collections.ChangeEvent{}, CompositeResumeToken{}, err
	}
	if ok {
		return ev, tok, nil
	}

	srcs := make([]GroupChangeStreamSource, len(m.shards))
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
	defer cancelWait()
	stopCloseWatch := context.AfterFunc(m.closeCtx, cancelWait)
	defer stopCloseWatch()

	resCh := make(chan shardNextResult, len(srcs))
	var wg sync.WaitGroup
	for i, src := range srcs {
		wg.Add(1)
		go func(idx int, s GroupChangeStreamSource) {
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
		if isMultiGroupFailoverError(r.err) && !m.isClosed() {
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
	return m.Next(ctx)
}

func (m *multiGroupChangeStream) ResumeToken() CompositeResumeToken {
	return m.compositeToken.Clone()
}

func (m *multiGroupChangeStream) LatestScannedCompositeToken() CompositeResumeToken {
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

func (m *multiGroupChangeStream) Close() error {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil
	}
	m.closed = true
	cancel := m.closeCancel
	srcs := make([]GroupChangeStreamSource, 0, len(m.shards))
	for _, sh := range m.shards {
		if sh.src != nil {
			srcs = append(srcs, sh.src)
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
