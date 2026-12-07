package mongogateway

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/snissn/gomap/TreeDB/collections"
	iwire "github.com/snissn/gomap/TreeDB/internal/nativewire"
	treenativewire "github.com/snissn/gomap/TreeDB/nativewire"
	"go.mongodb.org/mongo-driver/v2/bson"
)

const (
	storageFuzzClusterStressEnv = "TREEDB_STORAGEFUZZ_STRESS"
	storageFuzzClusterSeedEnv   = "TREEDB_STORAGEFUZZ_SEED"
)

func storageFuzzClusterStressEnabled() bool {
	v := strings.TrimSpace(strings.ToLower(os.Getenv(storageFuzzClusterStressEnv)))
	return v == "1" || v == "true" || v == "yes"
}

func storageFuzzClusterSeed(defaultSeed int64) int64 {
	raw := strings.TrimSpace(os.Getenv(storageFuzzClusterSeedEnv))
	if raw == "" {
		return defaultSeed
	}
	parsed, err := strconv.ParseInt(raw, 0, 64)
	if err != nil {
		return defaultSeed
	}
	return parsed
}

// fuzzShardChangeSource is a thread-safe GroupChangeStreamSource backed by a
// live append-only per-shard change log, with optional failover error injection.
// Lock ordering invariant: provider.mu -> source.mu (never reverse).
type fuzzShardChangeSource struct {
	mu            sync.Mutex
	events        []collections.ChangeEvent
	idx           int
	lastToken     collections.ChangeResumeToken
	latestScanned collections.ChangeResumeToken
	failBudget    int
	failErr       error
	closed        bool
	notifyCh      chan struct{}
	onFailover    func()
}

func newFuzzShardChangeSource(
	initial []collections.ChangeEvent,
	afterTok collections.ChangeResumeToken,
	latestScanned collections.ChangeResumeToken,
	failBudget int,
	failErr error,
	onFailover func(),
) *fuzzShardChangeSource {
	if afterTok.Compare(latestScanned) > 0 {
		latestScanned = afterTok
	}
	return &fuzzShardChangeSource{
		events:        append([]collections.ChangeEvent(nil), initial...),
		lastToken:     afterTok,
		latestScanned: latestScanned,
		failBudget:    failBudget,
		failErr:       failErr,
		notifyCh:      make(chan struct{}),
		onFailover:    onFailover,
	}
}

func (s *fuzzShardChangeSource) appendEvents(evs ...collections.ChangeEvent) {
	if len(evs) == 0 {
		return
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	for _, ev := range evs {
		if ev.Token.Compare(s.lastToken) > 0 {
			s.events = append(s.events, ev)
		}
		if ev.Token.Compare(s.latestScanned) > 0 {
			s.latestScanned = ev.Token
		}
	}
	close(s.notifyCh)
	s.notifyCh = make(chan struct{})
	s.mu.Unlock()
}

func (s *fuzzShardChangeSource) advanceLatestScanned(tok collections.ChangeResumeToken) {
	s.mu.Lock()
	if !s.closed && tok.Compare(s.latestScanned) > 0 {
		s.latestScanned = tok
	}
	s.mu.Unlock()
}

func (s *fuzzShardChangeSource) tryNextLocked() (collections.ChangeEvent, bool, error) {
	if s.closed {
		return collections.ChangeEvent{}, false, collections.ErrChangeStreamClosed
	}
	if s.failBudget > 0 && s.idx < len(s.events) {
		s.failBudget--
		if s.onFailover != nil {
			s.onFailover()
		}
		if s.failErr != nil {
			return collections.ChangeEvent{}, false, s.failErr
		}
		return collections.ChangeEvent{}, false, ErrClusterTxnSteppedDown
	}
	if s.idx >= len(s.events) {
		return collections.ChangeEvent{}, false, nil
	}
	ev := s.events[s.idx]
	s.idx++
	s.lastToken = ev.Token
	if ev.Token.Compare(s.latestScanned) > 0 {
		s.latestScanned = ev.Token
	}
	return ev, true, nil
}

func (s *fuzzShardChangeSource) TryNext() (collections.ChangeEvent, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.tryNextLocked()
}

func (s *fuzzShardChangeSource) Next(ctx context.Context) (collections.ChangeEvent, error) {
	for {
		// Check queue predicate and capture notifyCh under the same lock so
		// concurrent appendEvents cannot close/replace notifyCh in between.
		s.mu.Lock()
		ev, ok, err := s.tryNextLocked()
		if err != nil {
			s.mu.Unlock()
			return collections.ChangeEvent{}, err
		}
		if ok {
			s.mu.Unlock()
			return ev, nil
		}
		ch := s.notifyCh
		s.mu.Unlock()

		select {
		case <-ctx.Done():
			return collections.ChangeEvent{}, ctx.Err()
		case <-ch:
		}
	}
}

func (s *fuzzShardChangeSource) ResumeToken() collections.ChangeResumeToken {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastToken
}

func (s *fuzzShardChangeSource) LatestScannedToken() collections.ChangeResumeToken {
	s.mu.Lock()
	defer s.mu.Unlock()
	// Mirror collections.ChangeStream: never advance past unread buffered events.
	if s.idx < len(s.events) {
		return s.lastToken
	}
	return s.latestScanned
}

func (s *fuzzShardChangeSource) Close() error {
	s.mu.Lock()
	if !s.closed {
		s.closed = true
		close(s.notifyCh)
	}
	s.mu.Unlock()
	return nil
}

type fuzzFaultSpec struct {
	err             error
	remaining       int  // < 0 means persistent until cleared; > 0 decrements per hit
	failAfterEffect bool // when true, persist/apply first and then return err (lost-ack ambiguity)
}

// fuzzCluster2PCProvider implements ClusterSubmitter, ClusterMultiShardTxnProvider,
// ClusterMultiShardQueryProvider, and ClusterMultiGroupChangeStreamProvider with
// authoritative per-shard state, OCC + prepared-lock validation, receipt & decision
// enforcement, fault injection (pre-effect and post-effect lost-ack), and an atomic
// per-shard committed change-event log.
type fuzzCluster2PCProvider struct {
	mu sync.Mutex

	groups []string
	routes map[string]string // "db.coll" -> groupID
	terms  map[string]uint64 // groupID -> Raft term

	// Authoritative committed shard state: key = groupID + "\x00" + colName + "\x00" + string(docID)
	docs map[string][]byte

	// Prepared (locked, uncommitted) writes and receipts per txnID -> groupID.
	prepared        map[string]map[string][]ClusterTxnWrite
	prepareReceipts map[string]map[string]ShardPrepareReceipt

	// Tracks committed (txnID, groupID) pairs so idempotent Phase-2 retries are no-ops.
	committedTxns map[string]map[string]bool

	// Immutable durable coordinator decision log per txnID.
	decisions            map[string]CoordinatorTxnDecision
	decisionParticipants map[string][]ShardParticipant

	// Authoritative per-shard committed change event log.
	shardEvents      map[string][]collections.ChangeEvent
	latestScanned    map[string]collections.ChangeResumeToken
	activeSources    map[string][]*fuzzShardChangeSource
	openResumeTokens map[string][][]byte

	nextLSN    uint64
	nextTimeNs int64
	commitTok  atomic.Uint64

	// Fault injection tables.
	prepareFaults  map[string]*fuzzFaultSpec // keyed by txnID+"\x00"+groupID or groupID
	decisionFaults map[string]*fuzzFaultSpec // keyed by txnID+"\x00commit", txnID+"\x00abort", or "commit"/"abort"
	commitFaults   map[string]*fuzzFaultSpec // keyed by txnID+"\x00"+groupID or groupID
	abortFaults    map[string]*fuzzFaultSpec // keyed by txnID+"\x00"+groupID or groupID

	// Per-group stream failover injection budget (consumed on OpenGroupChangeStream).
	streamFailoverBudget map[string]int
	failoverSeq          atomic.Uint64

	// Counters for coverage assertions.
	prepareCalls         map[string]int
	commitCalls          map[string]int
	abortCalls           map[string]int
	occMismatches        atomic.Int64
	lockConflicts        atomic.Int64
	decisionFaultHits    atomic.Int64
	phase2CommitFaultHit atomic.Int64
	abortFaultHits       atomic.Int64
	streamFailoverHits   atomic.Int64
	steppedDownHits      atomic.Int64
	streamClosedHits     atomic.Int64
}

func newFuzzCluster2PCProvider(groups []string, db string, colls []string) *fuzzCluster2PCProvider {
	sortedGroups := append([]string(nil), groups...)
	sort.Strings(sortedGroups)
	p := &fuzzCluster2PCProvider{
		groups:               sortedGroups,
		routes:               make(map[string]string, len(colls)),
		terms:                make(map[string]uint64, len(sortedGroups)),
		docs:                 make(map[string][]byte),
		prepared:             make(map[string]map[string][]ClusterTxnWrite),
		prepareReceipts:      make(map[string]map[string]ShardPrepareReceipt),
		committedTxns:        make(map[string]map[string]bool),
		decisions:            make(map[string]CoordinatorTxnDecision),
		decisionParticipants: make(map[string][]ShardParticipant),
		shardEvents:          make(map[string][]collections.ChangeEvent, len(sortedGroups)),
		latestScanned:        make(map[string]collections.ChangeResumeToken, len(sortedGroups)),
		activeSources:        make(map[string][]*fuzzShardChangeSource, len(sortedGroups)),
		openResumeTokens:     make(map[string][][]byte, len(sortedGroups)),
		nextLSN:              1,
		nextTimeNs:           time.Unix(1700000000, 0).UTC().UnixNano(),
		prepareFaults:        make(map[string]*fuzzFaultSpec),
		decisionFaults:       make(map[string]*fuzzFaultSpec),
		commitFaults:         make(map[string]*fuzzFaultSpec),
		abortFaults:          make(map[string]*fuzzFaultSpec),
		streamFailoverBudget: make(map[string]int, len(sortedGroups)),
		prepareCalls:         make(map[string]int, len(sortedGroups)),
		commitCalls:          make(map[string]int, len(sortedGroups)),
		abortCalls:           make(map[string]int, len(sortedGroups)),
	}
	for i, g := range sortedGroups {
		p.terms[g] = uint64(i + 1)
	}
	for i, coll := range colls {
		p.routes[db+"."+coll] = sortedGroups[i%len(sortedGroups)]
	}
	return p
}

func (p *fuzzCluster2PCProvider) SubmitCommandEntryV1(_ context.Context, _ []byte, _ treenativewire.ClusterRequestMetadata) (treenativewire.ClusterSubmitResult, error) {
	return treenativewire.ClusterSubmitResult{}, nil
}

func consumeFaultLocked(table map[string]*fuzzFaultSpec, keys ...string) (error, bool) {
	for _, k := range keys {
		spec, ok := table[k]
		if !ok || spec == nil || spec.err == nil {
			continue
		}
		err := spec.err
		after := spec.failAfterEffect
		if spec.remaining > 0 {
			spec.remaining--
			if spec.remaining == 0 {
				delete(table, k)
			}
		}
		return err, after
	}
	return nil, false
}

func (p *fuzzCluster2PCProvider) setPrepareFault(key string, err error, remaining int) {
	p.mu.Lock()
	if err == nil {
		delete(p.prepareFaults, key)
	} else {
		p.prepareFaults[key] = &fuzzFaultSpec{err: err, remaining: remaining}
	}
	p.mu.Unlock()
}

func (p *fuzzCluster2PCProvider) setDecisionFault(key string, err error, remaining int, failAfterEffect bool) {
	p.mu.Lock()
	if err == nil {
		delete(p.decisionFaults, key)
	} else {
		p.decisionFaults[key] = &fuzzFaultSpec{err: err, remaining: remaining, failAfterEffect: failAfterEffect}
	}
	p.mu.Unlock()
}

func (p *fuzzCluster2PCProvider) setCommitFault(key string, err error, remaining int, failAfterEffect bool) {
	p.mu.Lock()
	if err == nil {
		delete(p.commitFaults, key)
	} else {
		p.commitFaults[key] = &fuzzFaultSpec{err: err, remaining: remaining, failAfterEffect: failAfterEffect}
	}
	p.mu.Unlock()
}

func (p *fuzzCluster2PCProvider) setAbortFault(key string, err error, remaining int) {
	p.mu.Lock()
	if err == nil {
		delete(p.abortFaults, key)
	} else {
		p.abortFaults[key] = &fuzzFaultSpec{err: err, remaining: remaining}
	}
	p.mu.Unlock()
}

func (p *fuzzCluster2PCProvider) setStreamFailoverBudget(groupID string, count int) {
	p.mu.Lock()
	p.streamFailoverBudget[groupID] = count
	p.mu.Unlock()
}

func (p *fuzzCluster2PCProvider) ResolveRouteGroup(_ context.Context, dbName, collection string) (string, uint64, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	gid, ok := p.routes[dbName+"."+collection]
	if !ok {
		return "", 0, fmt.Errorf("no route for %s.%s", dbName, collection)
	}
	return gid, p.terms[gid], nil
}

func (p *fuzzCluster2PCProvider) GetShardDocument(_ context.Context, groupID, collection string, docID []byte) ([]byte, bool, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	raw, ok := p.docs[multiShardDocKey(groupID, collection, docID)]
	if !ok {
		return nil, false, nil
	}
	return append([]byte(nil), raw...), true, nil
}

func (p *fuzzCluster2PCProvider) ScanShardDocuments(_ context.Context, groupID, collection string, maxDocs int) ([][]byte, bool, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	prefix := groupID + "\x00" + collection + "\x00"
	keys := make([]string, 0)
	for k := range p.docs {
		if strings.HasPrefix(k, prefix) {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	truncated := false
	if maxDocs > 0 && len(keys) > maxDocs {
		keys = keys[:maxDocs]
		truncated = true
	}
	out := make([][]byte, 0, len(keys))
	for _, k := range keys {
		out = append(out, append([]byte(nil), p.docs[k]...))
	}
	return out, truncated, nil
}

func (p *fuzzCluster2PCProvider) PrepareShardTransaction(_ context.Context, txnID, groupID string, expectedTerm uint64, writes []ClusterTxnWrite) (ShardPrepareReceipt, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.prepareCalls[groupID]++

	if err, _ := consumeFaultLocked(p.prepareFaults, txnID+"\x00"+groupID, groupID); err != nil {
		return ShardPrepareReceipt{}, err
	}
	if curTerm := p.terms[groupID]; expectedTerm != 0 && curTerm != 0 && curTerm != expectedTerm {
		return ShardPrepareReceipt{}, ErrClusterTxnSteppedDown
	}

	// Validate OCC read preconditions and check for prepared-lock conflicts.
	for _, w := range writes {
		key := multiShardDocKey(groupID, w.Collection, w.DocumentID)
		if w.HasExpectedPrev {
			curDoc, curFound := p.docs[key]
			if w.ExpectedPrevFound != curFound || (w.ExpectedPrevFound && !bytes.Equal(w.ExpectedPrevDocument, curDoc)) {
				p.occMismatches.Add(1)
				return ShardPrepareReceipt{}, collections.ErrTxnConflict
			}
		}
		for otherTxnID, byGroup := range p.prepared {
			if otherTxnID == txnID {
				continue
			}
			for _, ow := range byGroup[groupID] {
				if ow.Collection == w.Collection && bytes.Equal(ow.DocumentID, w.DocumentID) {
					p.lockConflicts.Add(1)
					return ShardPrepareReceipt{}, collections.ErrTxnConflict
				}
			}
		}
	}

	if p.prepared[txnID] == nil {
		p.prepared[txnID] = make(map[string][]ClusterTxnWrite)
	}
	if p.prepareReceipts[txnID] == nil {
		p.prepareReceipts[txnID] = make(map[string]ShardPrepareReceipt)
	}
	copied := make([]ClusterTxnWrite, len(writes))
	for i, w := range writes {
		copied[i] = ClusterTxnWrite{
			Collection:           w.Collection,
			DocumentID:           append([]byte(nil), w.DocumentID...),
			Document:             append([]byte(nil), w.Document...),
			Op:                   w.Op,
			HasExpectedPrev:      w.HasExpectedPrev,
			ExpectedPrevFound:    w.ExpectedPrevFound,
			ExpectedPrevDocument: append([]byte(nil), w.ExpectedPrevDocument...),
		}
	}
	p.prepared[txnID][groupID] = copied

	tok := p.commitTok.Add(1)
	receipt := ShardPrepareReceipt{
		GroupID:     groupID,
		Term:        p.terms[groupID],
		PrepareLSN:  tok * 10,
		CommitToken: tok,
	}
	p.prepareReceipts[txnID][groupID] = receipt
	return receipt, nil
}

func (p *fuzzCluster2PCProvider) RecordCoordinatorDecision(_ context.Context, txnID string, decision CoordinatorTxnDecision, participants []ShardParticipant) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	kind := "abort"
	if decision == DecisionCommit {
		kind = "commit"
	}

	faultErr, failAfter := consumeFaultLocked(p.decisionFaults, txnID+"\x00"+kind, kind)
	if faultErr != nil && !failAfter {
		p.decisionFaultHits.Add(1)
		return faultErr
	}

	// Enforce decision immutability: never allow overwriting Commit with Abort or vice versa.
	if prev, exists := p.decisions[txnID]; exists && prev != decision {
		return fmt.Errorf("2PC protocol violation: conflicting decision for txn %s (prev=%v, new=%v)", txnID, prev, decision)
	}
	// For DecisionCommit, validate every participant has a matching prepare receipt.
	if decision == DecisionCommit {
		receipts := p.prepareReceipts[txnID]
		if len(participants) == 0 || len(participants) != len(receipts) {
			return fmt.Errorf("2PC protocol violation: DecisionCommit participants=%d != prepared=%d for txn %s", len(participants), len(receipts), txnID)
		}
		for _, part := range participants {
			rec, ok := receipts[part.GroupID]
			if !ok || rec.CommitToken != part.CommitToken {
				return fmt.Errorf("2PC protocol violation: participant %s receipt mismatch for txn %s", part.GroupID, txnID)
			}
		}
	}

	p.decisions[txnID] = decision
	pCopy := make([]ShardParticipant, len(participants))
	copy(pCopy, participants)
	p.decisionParticipants[txnID] = pCopy

	if faultErr != nil && failAfter {
		p.decisionFaultHits.Add(1)
		return faultErr
	}
	return nil
}

func (p *fuzzCluster2PCProvider) CommitShardTransaction(_ context.Context, txnID, groupID string, commitToken uint64) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.commitCalls[groupID]++

	faultErr, failAfter := consumeFaultLocked(p.commitFaults, txnID+"\x00"+groupID, groupID)
	if faultErr != nil && !failAfter {
		p.phase2CommitFaultHit.Add(1)
		return faultErr
	}

	// Enforce 2PC protocol: durable DecisionCommit must already be recorded.
	if dec, ok := p.decisions[txnID]; !ok || dec != DecisionCommit {
		return fmt.Errorf("2PC protocol violation: CommitShardTransaction(%s, %s) without durable DecisionCommit", txnID, groupID)
	}

	// Validate CommitToken matches the shard's prepare receipt.
	rec, hasRec := p.prepareReceipts[txnID][groupID]
	if !hasRec || rec.CommitToken != commitToken {
		return fmt.Errorf("2PC protocol violation: CommitShardTransaction(%s, %s) commitToken=%d != receipt=%d", txnID, groupID, commitToken, rec.CommitToken)
	}

	// Idempotent: if already committed on this shard, do not re-apply or emit duplicate events.
	if p.committedTxns[txnID] != nil && p.committedTxns[txnID][groupID] {
		if faultErr != nil && failAfter {
			p.phase2CommitFaultHit.Add(1)
			return faultErr
		}
		return nil
	}

	byGroup := p.prepared[txnID]
	ws, hasPrepared := byGroup[groupID]
	if !hasPrepared {
		return fmt.Errorf("2PC protocol violation: CommitShardTransaction(%s, %s) without prepared writes", txnID, groupID)
	}

	lsn := p.nextLSN
	p.nextLSN++
	ts := time.Unix(0, p.nextTimeNs).UTC()
	p.nextTimeNs += int64(time.Microsecond)

	emitted := make([]collections.ChangeEvent, 0, len(ws))
	for opIdx, w := range ws {
		key := multiShardDocKey(groupID, w.Collection, w.DocumentID)
		_, existed := p.docs[key]
		var opType collections.ChangeOperationType
		var fullDoc []byte
		switch w.Op {
		case ClusterTxnWriteDelete:
			delete(p.docs, key)
			opType = collections.ChangeOpDelete
		case ClusterTxnWriteInsert:
			p.docs[key] = append([]byte(nil), w.Document...)
			opType = collections.ChangeOpInsert
			fullDoc = append([]byte(nil), w.Document...)
		default:
			p.docs[key] = append([]byte(nil), w.Document...)
			if existed {
				opType = collections.ChangeOpUpdate
			} else {
				opType = collections.ChangeOpInsert
			}
			fullDoc = append([]byte(nil), w.Document...)
		}
		tok := collections.ChangeResumeToken{LSN: lsn, OpIndex: uint32(opIdx)}
		ev := collections.ChangeEvent{
			Token:          tok,
			OperationType:  opType,
			Collection:     w.Collection,
			DocumentID:     append([]byte(nil), w.DocumentID...),
			FullDocument:   fullDoc,
			DocumentFormat: collections.DocumentFormatBSON,
			ClusterTime:    ts,
			CommittedLSN:   lsn,
		}
		p.shardEvents[groupID] = append(p.shardEvents[groupID], ev)
		if tok.Compare(p.latestScanned[groupID]) > 0 {
			p.latestScanned[groupID] = tok
		}
		emitted = append(emitted, ev)
	}
	delete(byGroup, groupID)
	if len(byGroup) == 0 {
		delete(p.prepared, txnID)
	}

	if p.committedTxns[txnID] == nil {
		p.committedTxns[txnID] = make(map[string]bool)
	}
	p.committedTxns[txnID][groupID] = true

	// Publish to live sources while still holding p.mu (lock order: p.mu -> src.mu)
	// so concurrent writers can never publish same-shard LSNs out of order.
	if len(emitted) > 0 {
		for _, src := range p.activeSources[groupID] {
			src.appendEvents(emitted...)
		}
	}

	if faultErr != nil && failAfter {
		p.phase2CommitFaultHit.Add(1)
		return faultErr
	}
	return nil
}

func (p *fuzzCluster2PCProvider) AbortShardTransaction(_ context.Context, txnID, groupID string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.abortCalls[groupID]++

	if err, _ := consumeFaultLocked(p.abortFaults, txnID+"\x00"+groupID, groupID); err != nil {
		p.abortFaultHits.Add(1)
		return err
	}
	if byGroup := p.prepared[txnID]; byGroup != nil {
		delete(byGroup, groupID)
		if len(byGroup) == 0 {
			delete(p.prepared, txnID)
		}
	}
	return nil
}

func (p *fuzzCluster2PCProvider) ListDatabaseGroups(_ context.Context, _ string) ([]string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.groups...), nil
}

func (p *fuzzCluster2PCProvider) OpenGroupChangeStream(_ context.Context, groupID, _, _ string, resumeAfter []byte, _ string) (GroupChangeStreamSource, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	var tokCopy []byte
	if resumeAfter != nil {
		tokCopy = append([]byte(nil), resumeAfter...)
	}
	p.openResumeTokens[groupID] = append(p.openResumeTokens[groupID], tokCopy)

	var afterTok collections.ChangeResumeToken
	if len(resumeAfter) > 0 {
		var err error
		afterTok, err = collections.ParseChangeResumeTokenBytes(resumeAfter)
		if err != nil {
			return nil, err
		}
	}

	all := p.shardEvents[groupID]
	filtered := make([]collections.ChangeEvent, 0, len(all))
	for _, ev := range all {
		if ev.Token.Compare(afterTok) > 0 {
			filtered = append(filtered, ev)
		}
	}

	failBudget := 0
	var failErr error
	if p.streamFailoverBudget[groupID] > 0 {
		failBudget = 1
		p.streamFailoverBudget[groupID]--
		// Alternate across provider-wide sequence so both ErrClusterTxnSteppedDown
		// and ErrChangeStreamClosed failover paths are exercised.
		if p.failoverSeq.Add(1)%2 == 1 {
			failErr = ErrClusterTxnSteppedDown
		} else {
			failErr = collections.ErrChangeStreamClosed
		}
	}

	src := newFuzzShardChangeSource(filtered, afterTok, p.latestScanned[groupID], failBudget, failErr, func() {
		p.streamFailoverHits.Add(1)
		if errors.Is(failErr, ErrClusterTxnSteppedDown) {
			p.steppedDownHits.Add(1)
		} else {
			p.streamClosedHits.Add(1)
		}
	})
	live := p.activeSources[groupID][:0]
	for _, existing := range p.activeSources[groupID] {
		existing.mu.Lock()
		closed := existing.closed
		existing.mu.Unlock()
		if !closed {
			live = append(live, existing)
		}
	}
	p.activeSources[groupID] = append(live, src)
	return src, nil
}

func (p *fuzzCluster2PCProvider) liveSourceCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	n := 0
	for _, srcs := range p.activeSources {
		for _, src := range srcs {
			src.mu.Lock()
			if !src.closed {
				n++
			}
			src.mu.Unlock()
		}
	}
	return n
}

func (p *fuzzCluster2PCProvider) appendDirectEvent(groupID string, ev collections.ChangeEvent) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.shardEvents[groupID] = append(p.shardEvents[groupID], ev)
	if ev.Token.Compare(p.latestScanned[groupID]) > 0 {
		p.latestScanned[groupID] = ev.Token
	}
	for _, src := range p.activeSources[groupID] {
		src.appendEvents(ev)
	}
}

func (p *fuzzCluster2PCProvider) advanceLatestScanned(groupID string, tok collections.ChangeResumeToken) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if tok.Compare(p.latestScanned[groupID]) > 0 {
		p.latestScanned[groupID] = tok
	}
	for _, src := range p.activeSources[groupID] {
		src.advanceLatestScanned(tok)
	}
}

func (p *fuzzCluster2PCProvider) preparedLockCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	n := 0
	for _, byGroup := range p.prepared {
		for _, ws := range byGroup {
			n += len(ws)
		}
	}
	return n
}

func (p *fuzzCluster2PCProvider) totalCommittedEvents() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	total := 0
	for _, evs := range p.shardEvents {
		total += len(evs)
	}
	return total
}

type canonicalShardEvent struct {
	groupID string
	event   collections.ChangeEvent
	docID   string
}

// independentCompareCanonicalOrder is an independent test-side specification of
// the multi-group canonical merge order (ClusterTime, CommittedLSN, GroupID, OpIndex)
// that does NOT call production compareMultiGroupEvents.
func independentCompareCanonicalOrder(a, b canonicalShardEvent) int {
	at, bt := a.event.ClusterTime.UnixNano(), b.event.ClusterTime.UnixNano()
	if at != bt {
		if at < bt {
			return -1
		}
		return 1
	}
	if a.event.CommittedLSN != b.event.CommittedLSN {
		if a.event.CommittedLSN < b.event.CommittedLSN {
			return -1
		}
		return 1
	}
	if a.groupID != b.groupID {
		if a.groupID < b.groupID {
			return -1
		}
		return 1
	}
	if a.event.Token.OpIndex != b.event.Token.OpIndex {
		if a.event.Token.OpIndex < b.event.Token.OpIndex {
			return -1
		}
		return 1
	}
	return 0
}

func (p *fuzzCluster2PCProvider) authoritativeCanonicalEvents() []canonicalShardEvent {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []canonicalShardEvent
	for _, g := range p.groups {
		for _, ev := range p.shardEvents[g] {
			var docID string
			switch v := decodeChangeEventDocumentKey(ev.DocumentID).(type) {
			case string:
				docID = v
			case bson.RawValue:
				docID, _ = v.StringValueOK()
			}
			out = append(out, canonicalShardEvent{
				groupID: g,
				event:   ev,
				docID:   docID,
			})
		}
	}
	sort.Slice(out, func(i, j int) bool {
		return independentCompareCanonicalOrder(out[i], out[j]) < 0
	})
	return out
}

func (p *fuzzCluster2PCProvider) snapshotDocs() map[string][]byte {
	p.mu.Lock()
	defer p.mu.Unlock()
	cp := make(map[string][]byte, len(p.docs))
	for k, v := range p.docs {
		cp[k] = append([]byte(nil), v...)
	}
	return cp
}

// --- Helper functions for driving commands and verifying invariants ---

func makeFuzzSessionDoc(id uint64) bson.D {
	var raw [16]byte
	for i := 0; i < 8; i++ {
		raw[i] = byte(id >> (8 * i))
	}
	raw[15] = 0x5a
	return bson.D{{Key: "id", Value: bson.Binary{Subtype: 4, Data: raw[:]}}}
}

func sessionUUIDFromDoc(lsid bson.D) [16]byte {
	var uuid [16]byte
	copy(uuid[:], lsid[0].Value.(bson.Binary).Data)
	return uuid
}

func responseOK(raw bson.Raw) bool {
	okVal, ok := raw.Lookup("ok").DoubleOK()
	return ok && okVal == 1.0
}

func killCursorChecked(server *Server, reqID int32, dbName string, cursorID int64) error {
	if cursorID == 0 {
		return nil
	}
	resp, err := serveCommandResult(server, reqID, bson.D{
		{Key: "killCursors", Value: "$cmd.aggregate"},
		{Key: "cursors", Value: bson.A{cursorID}},
		{Key: "$db", Value: dbName},
	})
	if err != nil {
		return fmt.Errorf("killCursors transport err: %w", err)
	}
	raw := bson.Raw(resp)
	if !responseOK(raw) {
		return fmt.Errorf("killCursors not ok: %v", raw)
	}
	killedArr, ok := raw.Lookup("cursorsKilled").ArrayOK()
	if !ok {
		return fmt.Errorf("killCursors missing cursorsKilled array: %v", raw)
	}
	vals, err := killedArr.Values()
	if err != nil {
		return fmt.Errorf("killCursors cursorsKilled values: %w", err)
	}
	for _, v := range vals {
		if id, ok := v.Int64OK(); ok && id == cursorID {
			return nil
		}
	}
	return fmt.Errorf("killCursors did not report cursor %d in cursorsKilled: %v", cursorID, raw)
}

func openServerCursorCount(server *Server) int {
	server.cursorMu.Lock()
	n := len(server.cursors)
	server.cursorMu.Unlock()
	return n
}

// overflowAndSweepWithControl verifies BOTH capacity eviction of ordinary completed
// outcomes AND TTL expiration while asserting that targetPendingKey is NOT evicted.
func overflowAndSweepWithControl(t *testing.T, seed int64, round int, mgr *mongoTxnManager, targetPendingKey mongoTxnKey) {
	t.Helper()
	now := time.Now().UnixNano()
	mgr.mu.Lock()
	defer mgr.mu.Unlock()

	if _, ok := mgr.pendingRecovery[targetPendingKey]; !ok {
		t.Fatalf("seed=%d round=%d expected target key in pendingRecovery before pressure", seed, round)
	}

	// Insert an oldest ordinary control key that MUST be evicted by capacity overflow.
	var capControlUUID [16]byte
	capControlUUID[0] = 0xec
	capControlKey := mongoTxnKey{sessionUUID: capControlUUID, txnNumber: 1}
	mgr.recordCompletedLocked(capControlKey, mongoTxnOutcomeCommitted, nil, now)

	// Overflow past mongoTxnMaxCompleted.
	for i := 0; i < mongoTxnMaxCompleted+16; i++ {
		var uuid [16]byte
		uuid[0] = 0xee
		uuid[1] = byte(i >> 8)
		uuid[2] = byte(i)
		mgr.recordCompletedLocked(mongoTxnKey{sessionUUID: uuid, txnNumber: 1}, mongoTxnOutcomeCommitted, nil, now)
	}
	if _, stillThere := mgr.completed[capControlKey]; stillThere {
		t.Fatalf("seed=%d round=%d control check failed: oldest ordinary completed entry was not evicted by capacity overflow", seed, round)
	}
	if _, ok := mgr.pendingRecovery[targetPendingKey]; !ok {
		t.Fatalf("seed=%d round=%d pendingRecovery entry evicted by capacity overflow!", seed, round)
	}

	// TTL-sweep: all remaining ordinary entries must expire, while pendingRecovery survives.
	mgr.sweepLocked(now + int64(2*mongoTxnCompletedOutcomeTT))
	if len(mgr.completed) != 0 {
		t.Fatalf("seed=%d round=%d control check failed: expected 0 completed entries after TTL sweep, got %d", seed, round, len(mgr.completed))
	}
	if _, ok := mgr.pendingRecovery[targetPendingKey]; !ok {
		t.Fatalf("seed=%d round=%d pendingRecovery entry evicted by TTL sweep!", seed, round)
	}
}

func pendingRecoveryCount(mgr *mongoTxnManager) int {
	mgr.mu.Lock()
	n := len(mgr.pendingRecovery)
	mgr.mu.Unlock()
	return n
}

func decodeDocValueField(raw []byte) (int64, bool, error) {
	val := bson.Raw(raw).Lookup("v")
	if val.IsZero() {
		return 0, false, nil
	}
	switch val.Type {
	case bson.TypeInt64:
		return val.Int64(), true, nil
	case bson.TypeInt32:
		return int64(val.Int32()), true, nil
	default:
		return 0, false, fmt.Errorf("unexpected v field type %v", val.Type)
	}
}

func verifyProviderMatchesModel(t *testing.T, seed int64, round int, p *fuzzCluster2PCProvider, db string, colls []string, model map[string]map[string]int64) {
	t.Helper()
	snap := p.snapshotDocs()
	expectedCount := 0
	for _, coll := range colls {
		colName := db + "." + coll
		gid := p.routes[colName]
		for docID, wantVal := range model[coll] {
			expectedCount++
			rawIDDoc, err := bson.Marshal(bson.D{{Key: "_id", Value: docID}})
			if err != nil {
				t.Fatalf("seed=%d round=%d marshal _id(%q): %v", seed, round, docID, err)
			}
			encID, err := encodePrimaryKey(bson.Raw(rawIDDoc).Lookup("_id"))
			if err != nil {
				t.Fatalf("seed=%d round=%d encodePrimaryKey(%q): %v", seed, round, docID, err)
			}
			key := multiShardDocKey(gid, colName, encID)
			raw, ok := snap[key]
			if !ok {
				t.Fatalf("seed=%d round=%d missing committed doc %s/%s (group=%s), want v=%d", seed, round, colName, docID, gid, wantVal)
			}
			gotVal, found, err := decodeDocValueField(raw)
			if err != nil || !found || gotVal != wantVal {
				t.Fatalf("seed=%d round=%d doc %s/%s mismatch: got v=%d (found=%v err=%v), want v=%d", seed, round, colName, docID, gotVal, found, err, wantVal)
			}
		}
	}
	if len(snap) != expectedCount {
		t.Fatalf("seed=%d round=%d shard doc count=%d, want %d (partial visibility or leaked write)", seed, round, len(snap), expectedCount)
	}
	if locks := p.preparedLockCount(); locks != 0 {
		t.Fatalf("seed=%d round=%d leaked prepared locks=%d, want 0", seed, round, locks)
	}
}

// --- Part 1: Stateful Model-Checked Multi-Shard 2PC Chaos ---

type fuzz2PCConfig struct {
	seed     int64
	rounds   int
	keySpace int
}

func runStorageCluster2PCChaos(t *testing.T, cfg fuzz2PCConfig) {
	t.Helper()
	rng := rand.New(rand.NewSource(cfg.seed))

	const dbName = "app"
	groups := []string{"group-a", "group-b", "group-c", "group-d"}
	colls := []string{"c0", "c1", "c2", "c3"}

	prov := newFuzzCluster2PCProvider(groups, dbName, colls)
	server, _ := openClusterTestGatewayServer(t, 0, prov)
	t.Cleanup(func() { _ = server.Close() })
	mgr := server.txnManagerForServer()

	// Authoritative model: coll -> docID -> v.
	model := make(map[string]map[string]int64, len(colls))
	for _, c := range colls {
		model[c] = make(map[string]int64)
	}

	var reqID atomic.Int32
	nextReq := func() int32 { return reqID.Add(1) }

	type plannedOp struct {
		coll   string
		group  string
		docID  string
		opKind string // "insert", "update", "delete"
		val    int64
	}

	stageTxn := func(lsid bson.D, txnNum int64, ops []plannedOp) {
		t.Helper()
		for i, op := range ops {
			var cmd bson.D
			switch op.opKind {
			case "insert":
				cmd = bson.D{
					{Key: "insert", Value: op.coll},
					{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: op.docID}, {Key: "v", Value: op.val}}}},
				}
			case "update":
				cmd = bson.D{
					{Key: "update", Value: op.coll},
					{Key: "updates", Value: bson.A{bson.D{
						{Key: "q", Value: bson.D{{Key: "_id", Value: op.docID}}},
						{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "v", Value: op.val}}}}},
					}}},
				}
			case "delete":
				cmd = bson.D{
					{Key: "delete", Value: op.coll},
					{Key: "deletes", Value: bson.A{bson.D{
						{Key: "q", Value: bson.D{{Key: "_id", Value: op.docID}}},
						{Key: "limit", Value: int32(1)},
					}}},
				}
			default:
				t.Fatalf("unknown opKind %q", op.opKind)
			}
			cmd = append(cmd,
				bson.E{Key: "$db", Value: dbName},
				bson.E{Key: "lsid", Value: lsid},
				bson.E{Key: "txnNumber", Value: txnNum},
				bson.E{Key: "autocommit", Value: false},
			)
			if i == 0 {
				cmd = append(cmd, bson.E{Key: "startTransaction", Value: true})
			}
			assertOK(t, serveCommand(t, server, nextReq(), cmd))
		}
	}

	buildOps := func(numShards int) []plannedOp {
		perm := rng.Perm(len(colls))[:numShards]
		ops := make([]plannedOp, 0, numShards)
		for _, ci := range perm {
			coll := colls[ci]
			docID := fmt.Sprintf("k%d", rng.Intn(cfg.keySpace))
			curVal, exists := model[coll][docID]
			var kind string
			var newVal int64
			if !exists {
				kind = "insert"
				newVal = int64(rng.Intn(1000) + 1)
			} else if rng.Intn(3) == 0 {
				kind = "delete"
			} else {
				kind = "update"
				newVal = curVal + int64(rng.Intn(50)+1)
			}
			ops = append(ops, plannedOp{
				coll:   coll,
				group:  prov.routes[dbName+"."+coll],
				docID:  docID,
				opKind: kind,
				val:    newVal,
			})
		}
		return ops
	}

	applyToModel := func(ops []plannedOp) {
		for _, op := range ops {
			switch op.opKind {
			case "insert", "update":
				model[op.coll][op.docID] = op.val
			case "delete":
				delete(model[op.coll], op.docID)
			}
		}
	}

	var (
		committedRounds     int
		occConflictRounds   int
		abortRecoveryRounds int
		ambigDecisionRounds int
		phase2RetryRounds   int
		explicitAbortRounds int
	)

	for round := 0; round < cfg.rounds; round++ {
		lsid := makeFuzzSessionDoc(uint64(round + 1))
		txnNum := int64(1)
		txnKey := mongoTxnKey{sessionUUID: sessionUUIDFromDoc(lsid), txnNumber: txnNum}
		numShards := 2 + rng.Intn(len(colls)-1) // 2..4 shards
		ops := buildOps(numShards)

		// First 12 rounds deterministically hit every fault class twice; remaining rounds randomized.
		mode := round % 6
		if round >= 12 {
			mode = rng.Intn(6)
		}

		switch mode {
		case 0:
			// Normal atomic multi-shard commit + strict RYW find verification (value & delete absence).
			stageTxn(lsid, txnNum, ops)
			findResp := serveCommand(t, server, nextReq(), bson.D{
				{Key: "find", Value: ops[0].coll},
				{Key: "filter", Value: bson.D{{Key: "_id", Value: ops[0].docID}}},
				{Key: "$db", Value: dbName},
				{Key: "lsid", Value: lsid},
				{Key: "txnNumber", Value: txnNum},
				{Key: "autocommit", Value: false},
			})
			assertOK(t, findResp)
			batchVals, err := bson.Raw(findResp).Lookup("cursor", "firstBatch").Array().Values()
			if err != nil {
				t.Fatalf("seed=%d round=%d RYW find array values: %v", cfg.seed, round, err)
			}
			if ops[0].opKind == "delete" {
				if len(batchVals) != 0 {
					t.Fatalf("seed=%d round=%d RYW find after delete expected 0 docs, got %d", cfg.seed, round, len(batchVals))
				}
			} else {
				if len(batchVals) != 1 {
					t.Fatalf("seed=%d round=%d RYW find expected 1 doc, got %d", cfg.seed, round, len(batchVals))
				}
				foundDoc := batchVals[0].Document()
				if gotID, _ := foundDoc.Lookup("_id").StringValueOK(); gotID != ops[0].docID {
					t.Fatalf("seed=%d round=%d RYW find _id=%q, want %q", cfg.seed, round, gotID, ops[0].docID)
				}
				gotVal, ok, err := decodeDocValueField(foundDoc)
				if err != nil || !ok || gotVal != ops[0].val {
					t.Fatalf("seed=%d round=%d RYW find v=%d (ok=%v err=%v), want %d", cfg.seed, round, gotVal, ok, err, ops[0].val)
				}
			}
			assertOK(t, serveCommand(t, server, nextReq(), bson.D{
				{Key: "commitTransaction", Value: int32(1)},
				{Key: "$db", Value: "admin"},
				{Key: "lsid", Value: lsid},
				{Key: "txnNumber", Value: txnNum},
				{Key: "autocommit", Value: false},
			}))
			applyToModel(ops)
			committedRounds++

		case 1:
			// Phase-1 OCC version mismatch, including repeated write to the same key
			// inside T1 so first-read baseline OCC validation is exercised.
			if ops[0].opKind != "delete" {
				ops = append(ops, plannedOp{
					coll:   ops[0].coll,
					group:  ops[0].group,
					docID:  ops[0].docID,
					opKind: "update",
					val:    ops[0].val + 11,
				})
			}
			stageTxn(lsid, txnNum, ops)

			conflictOp := ops[0]
			lsid2 := makeFuzzSessionDoc(uint64(cfg.rounds + round + 1000))
			var extOp plannedOp
			if curVal, exists := model[conflictOp.coll][conflictOp.docID]; exists {
				extOp = plannedOp{
					coll:   conflictOp.coll,
					group:  conflictOp.group,
					docID:  conflictOp.docID,
					opKind: "update",
					val:    curVal + 777,
				}
			} else {
				extOp = plannedOp{
					coll:   conflictOp.coll,
					group:  conflictOp.group,
					docID:  conflictOp.docID,
					opKind: "insert",
					val:    777,
				}
			}
			stageTxn(lsid2, 1, []plannedOp{extOp})
			assertOK(t, serveCommand(t, server, nextReq(), bson.D{
				{Key: "commitTransaction", Value: int32(1)},
				{Key: "$db", Value: "admin"},
				{Key: "lsid", Value: lsid2},
				{Key: "txnNumber", Value: int64(1)},
				{Key: "autocommit", Value: false},
			}))
			applyToModel([]plannedOp{extOp})

			commitResp := serveCommand(t, server, nextReq(), bson.D{
				{Key: "commitTransaction", Value: int32(1)},
				{Key: "$db", Value: "admin"},
				{Key: "lsid", Value: lsid},
				{Key: "txnNumber", Value: txnNum},
				{Key: "autocommit", Value: false},
			})
			raw := bson.Raw(commitResp)
			if responseOK(raw) {
				t.Fatalf("seed=%d round=%d expected OCC WriteConflict on T1 commit, got ok:1", cfg.seed, round)
			}
			if codeName, _ := raw.Lookup("codeName").StringValueOK(); codeName != "WriteConflict" {
				t.Fatalf("seed=%d round=%d expected WriteConflict, got %q", cfg.seed, round, codeName)
			}
			if !responseHasErrorLabel(raw, "TransientTransactionError") {
				t.Fatalf("seed=%d round=%d expected TransientTransactionError label on OCC mismatch", cfg.seed, round)
			}
			occConflictRounds++

		case 2:
			// Phase-1 prepare conflict + failed abort cleanup -> pendingRecovery non-eviction
			// -> failed abort retry (verifying InternalError + TransientTransactionError) ->
			// recover via clearing ONLY shard abort fault (leaving decisionFault active) on
			// even occurrences to prove shard-abort convergence works independently!
			stageTxn(lsid, txnNum, ops)
			failPrepGroup := ops[len(ops)-1].group
			failAbortGroup := ops[0].group

			prov.setPrepareFault(failPrepGroup, collections.ErrTxnConflict, 1)
			prov.setDecisionFault("abort", errors.New("injected coordinator abort log outage"), -1, false)
			prov.setAbortFault(failAbortGroup, errors.New("injected shard abort timeout"), -1)

			commitResp := serveCommand(t, server, nextReq(), bson.D{
				{Key: "commitTransaction", Value: int32(1)},
				{Key: "$db", Value: "admin"},
				{Key: "lsid", Value: lsid},
				{Key: "txnNumber", Value: txnNum},
				{Key: "autocommit", Value: false},
			})
			if responseOK(bson.Raw(commitResp)) {
				t.Fatalf("seed=%d round=%d expected commit failure on injected prepare conflict", cfg.seed, round)
			}
			if got := pendingRecoveryCount(mgr); got != 1 {
				t.Fatalf("seed=%d round=%d expected 1 pendingRecovery entry after failed abort cleanup, got %d", cfg.seed, round, got)
			}

			// Always run pressure+control on first abort-recovery round and periodically thereafter.
			if abortRecoveryRounds == 0 || abortRecoveryRounds%4 == 0 {
				overflowAndSweepWithControl(t, cfg.seed, round, mgr, txnKey)
			}

			// While outage persists, abortTransaction retry MUST fail with TransientTransactionError.
			abortRetry1 := serveCommand(t, server, nextReq(), bson.D{
				{Key: "abortTransaction", Value: int32(1)},
				{Key: "$db", Value: "admin"},
				{Key: "lsid", Value: lsid},
				{Key: "txnNumber", Value: txnNum},
				{Key: "autocommit", Value: false},
			})
			rawAbort1 := bson.Raw(abortRetry1)
			if responseOK(rawAbort1) {
				t.Fatalf("seed=%d round=%d abortTransaction retry returned ok:1 while abort cleanup still failing", cfg.seed, round)
			}
			if !responseHasErrorLabel(rawAbort1, "TransientTransactionError") {
				t.Fatalf("seed=%d round=%d expected TransientTransactionError on failed abort retry, got %v", cfg.seed, round, rawAbort1)
			}
			if got := pendingRecoveryCount(mgr); got != 1 {
				t.Fatalf("seed=%d round=%d expected pendingRecovery retained after failed abort retry, got %d", cfg.seed, round, got)
			}

			// Clear ONLY shard abort fault first; decisionFault("abort") remains active on
			// even rounds to prove all-participant AbortShardTransaction confirmation suffices.
			prov.setAbortFault(failAbortGroup, nil, 0)
			if abortRecoveryRounds%2 == 1 {
				prov.setDecisionFault("abort", nil, 0, false)
			}

			assertOK(t, serveCommand(t, server, nextReq(), bson.D{
				{Key: "abortTransaction", Value: int32(1)},
				{Key: "$db", Value: "admin"},
				{Key: "lsid", Value: lsid},
				{Key: "txnNumber", Value: txnNum},
				{Key: "autocommit", Value: false},
			}))
			prov.setDecisionFault("abort", nil, 0, false)
			if got := pendingRecoveryCount(mgr); got != 0 {
				t.Fatalf("seed=%d round=%d expected pendingRecovery cleared after abort convergence, got %d", cfg.seed, round, got)
			}
			abortRecoveryRounds++

		case 3:
			// Ambiguous coordinator DecisionCommit failure (alternating pre-effect and
			// post-effect lost-ack!) -> pendingRecovery non-eviction -> idempotent
			// commitTransaction retry converges to exact all-or-nothing commit!
			stageTxn(lsid, txnNum, ops)
			var decErr error
			if ambigDecisionRounds%2 == 0 {
				decErr = collections.ErrCommitAmbiguous
			} else {
				decErr = context.DeadlineExceeded
			}
			failAfter := ambigDecisionRounds%2 == 1
			failAttempts := 1 + rng.Intn(2)
			prov.setDecisionFault("commit", decErr, failAttempts, failAfter)

			for attempt := 0; attempt < failAttempts; attempt++ {
				resp := serveCommand(t, server, nextReq(), bson.D{
					{Key: "commitTransaction", Value: int32(1)},
					{Key: "$db", Value: "admin"},
					{Key: "lsid", Value: lsid},
					{Key: "txnNumber", Value: txnNum},
					{Key: "autocommit", Value: false},
				})
				raw := bson.Raw(resp)
				if responseOK(raw) {
					t.Fatalf("seed=%d round=%d attempt=%d expected ambiguous decision error, got ok:1", cfg.seed, round, attempt)
				}
				if !responseHasErrorLabel(raw, "UnknownTransactionCommitResult") {
					t.Fatalf("seed=%d round=%d attempt=%d expected UnknownTransactionCommitResult label", cfg.seed, round, attempt)
				}
				if got := pendingRecoveryCount(mgr); got != 1 {
					t.Fatalf("seed=%d round=%d attempt=%d expected 1 pendingRecovery entry, got %d", cfg.seed, round, attempt, got)
				}
			}

			if ambigDecisionRounds == 0 || ambigDecisionRounds%4 == 0 {
				overflowAndSweepWithControl(t, cfg.seed, round, mgr, txnKey)
			}

			// Final retry converges to ok:1.
			assertOK(t, serveCommand(t, server, nextReq(), bson.D{
				{Key: "commitTransaction", Value: int32(1)},
				{Key: "$db", Value: "admin"},
				{Key: "lsid", Value: lsid},
				{Key: "txnNumber", Value: txnNum},
				{Key: "autocommit", Value: false},
			}))
			if got := pendingRecoveryCount(mgr); got != 0 {
				t.Fatalf("seed=%d round=%d expected pendingRecovery cleared after decision recovery, got %d", cfg.seed, round, got)
			}
			applyToModel(ops)
			ambigDecisionRounds++

		case 4:
			// Ambiguous Phase-2 CommitShardTransaction failure on 1..2 staggered shards
			// (alternating pre-effect and post-effect lost-ack!) -> pendingRecovery
			// non-eviction -> retries converge without re-committing healthy shards!
			if len(ops) < 3 {
				ops = buildOps(3)
			}
			stageTxn(lsid, txnNum, ops)
			failShard1 := ops[len(ops)-1].group
			failShard2 := ops[len(ops)-2].group
			failAfter := phase2RetryRounds%2 == 1

			// Staggered failures: failShard1 fails 1x, failShard2 fails 2x.
			prov.setCommitFault(failShard1, &treenativewire.WireError{
				Code:    iwire.ErrCommitAmbiguous,
				Message: "injected phase-2 commit ambiguity shard1",
			}, 1, failAfter)
			prov.setCommitFault(failShard2, collections.ErrCommitAmbiguous, 2, failAfter)

			healthyGroups := make([]string, 0, len(ops)-2)
			for _, op := range ops[:len(ops)-2] {
				healthyGroups = append(healthyGroups, op.group)
			}
			eventsBefore := prov.totalCommittedEvents()
			prov.mu.Lock()
			healthyBefore := make(map[string]int, len(healthyGroups))
			for _, g := range healthyGroups {
				healthyBefore[g] = prov.commitCalls[g]
			}
			prov.mu.Unlock()

			// Attempts 1 and 2 must return UnknownTransactionCommitResult and retain pendingRecovery.
			for attempt := 0; attempt < 2; attempt++ {
				resp := serveCommand(t, server, nextReq(), bson.D{
					{Key: "commitTransaction", Value: int32(1)},
					{Key: "$db", Value: "admin"},
					{Key: "lsid", Value: lsid},
					{Key: "txnNumber", Value: txnNum},
					{Key: "autocommit", Value: false},
				})
				raw := bson.Raw(resp)
				if responseOK(raw) {
					t.Fatalf("seed=%d round=%d attempt=%d expected Phase-2 ambiguous error, got ok:1", cfg.seed, round, attempt)
				}
				if !responseHasErrorLabel(raw, "UnknownTransactionCommitResult") {
					t.Fatalf("seed=%d round=%d attempt=%d expected UnknownTransactionCommitResult label", cfg.seed, round, attempt)
				}
				if got := pendingRecoveryCount(mgr); got != 1 {
					t.Fatalf("seed=%d round=%d attempt=%d expected 1 pendingRecovery entry, got %d", cfg.seed, round, attempt, got)
				}
			}

			if phase2RetryRounds == 0 || phase2RetryRounds%4 == 0 {
				overflowAndSweepWithControl(t, cfg.seed, round, mgr, txnKey)
			}

			// Attempt 3 converges to ok:1.
			assertOK(t, serveCommand(t, server, nextReq(), bson.D{
				{Key: "commitTransaction", Value: int32(1)},
				{Key: "$db", Value: "admin"},
				{Key: "lsid", Value: lsid},
				{Key: "txnNumber", Value: txnNum},
				{Key: "autocommit", Value: false},
			}))
			if got := pendingRecoveryCount(mgr); got != 0 {
				t.Fatalf("seed=%d round=%d expected pendingRecovery cleared after Phase-2 convergence, got %d", cfg.seed, round, got)
			}

			// Every healthy shard must have been committed exactly once, and exactly len(ops) events emitted.
			prov.mu.Lock()
			for _, g := range healthyGroups {
				if got := prov.commitCalls[g] - healthyBefore[g]; got != 1 {
					prov.mu.Unlock()
					t.Fatalf("seed=%d round=%d healthy group %s committed %d times, want 1", cfg.seed, round, g, got)
				}
			}
			prov.mu.Unlock()
			eventsAfter := prov.totalCommittedEvents()
			if eventsAfter-eventsBefore != len(ops) {
				t.Fatalf("seed=%d round=%d emitted %d change events across Phase-2 retries, want %d (duplicate or missing)",
					cfg.seed, round, eventsAfter-eventsBefore, len(ops))
			}

			// Extra idempotent commitTransaction retry must return ok:1 with zero extra shard commits.
			assertOK(t, serveCommand(t, server, nextReq(), bson.D{
				{Key: "commitTransaction", Value: int32(1)},
				{Key: "$db", Value: "admin"},
				{Key: "lsid", Value: lsid},
				{Key: "txnNumber", Value: txnNum},
				{Key: "autocommit", Value: false},
			}))
			prov.mu.Lock()
			for _, g := range healthyGroups {
				if got := prov.commitCalls[g] - healthyBefore[g]; got != 1 {
					prov.mu.Unlock()
					t.Fatalf("seed=%d round=%d idempotent retry re-committed group %s", cfg.seed, round, g)
				}
			}
			prov.mu.Unlock()

			applyToModel(ops)
			phase2RetryRounds++

		case 5:
			// Explicit abortTransaction before commit -> zero shard mutations.
			stageTxn(lsid, txnNum, ops)
			assertOK(t, serveCommand(t, server, nextReq(), bson.D{
				{Key: "abortTransaction", Value: int32(1)},
				{Key: "$db", Value: "admin"},
				{Key: "lsid", Value: lsid},
				{Key: "txnNumber", Value: txnNum},
				{Key: "autocommit", Value: false},
			}))
			explicitAbortRounds++
		}

		verifyProviderMatchesModel(t, cfg.seed, round, prov, dbName, colls, model)
	}

	if committedRounds == 0 || occConflictRounds == 0 || abortRecoveryRounds == 0 || ambigDecisionRounds == 0 || phase2RetryRounds == 0 || explicitAbortRounds == 0 {
		t.Fatalf("seed=%d incomplete scenario coverage: committed=%d occ=%d abortRec=%d ambigDec=%d phase2=%d explicitAbort=%d",
			cfg.seed, committedRounds, occConflictRounds, abortRecoveryRounds, ambigDecisionRounds, phase2RetryRounds, explicitAbortRounds)
	}
	if prov.occMismatches.Load() == 0 || prov.decisionFaultHits.Load() == 0 || prov.phase2CommitFaultHit.Load() == 0 || prov.abortFaultHits.Load() == 0 {
		t.Fatalf("seed=%d fault counters must all be >0: occ=%d dec=%d phase2=%d abort=%d",
			cfg.seed, prov.occMismatches.Load(), prov.decisionFaultHits.Load(), prov.phase2CommitFaultHit.Load(), prov.abortFaultHits.Load())
	}
}

// --- Part 2: Multi-Group Change-Stream Resume-Token Chaos ---

type fuzzChangeStreamConfig struct {
	seed           int64
	committedTxns  int
	tieEvents      int
	consumerPasses int
}

type observedStreamEvent struct {
	tokenHex string
	token    CompositeResumeToken
	opType   string
	coll     string
	docID    string
}

func parseObservedBatch(arr bson.RawArray) ([]observedStreamEvent, error) {
	vals, err := arr.Values()
	if err != nil {
		return nil, err
	}
	out := make([]observedStreamEvent, 0, len(vals))
	for _, v := range vals {
		doc, ok := v.DocumentOK()
		if !ok {
			return nil, fmt.Errorf("batch element is not a document")
		}
		tokHex, ok := doc.Lookup("_id", "_data").StringValueOK()
		if !ok || tokHex == "" {
			return nil, fmt.Errorf("event missing _id._data hex token")
		}
		parsedTok, err := ParseCompositeResumeTokenHex(tokHex)
		if err != nil {
			return nil, fmt.Errorf("invalid v2 composite token %q: %w", tokHex, err)
		}
		if canonical := parsedTok.EncodeHex(); canonical != tokHex {
			return nil, fmt.Errorf("non-canonical v2 token: got %q, want %q", tokHex, canonical)
		}
		opType, _ := doc.Lookup("operationType").StringValueOK()
		coll, _ := doc.Lookup("ns", "coll").StringValueOK()
		docID, _ := doc.Lookup("documentKey", "_id").StringValueOK()
		out = append(out, observedStreamEvent{
			tokenHex: tokHex,
			token:    parsedTok,
			opType:   opType,
			coll:     coll,
			docID:    docID,
		})
	}
	return out, nil
}

func assertCompositeTokenMonotonic(prev, cur CompositeResumeToken) error {
	for g, prevTok := range prev.Groups {
		curTok, ok := cur.Groups[g]
		if !ok {
			return fmt.Errorf("composite token dropped group %q", g)
		}
		if curTok.Compare(prevTok) < 0 {
			return fmt.Errorf("group %q token regressed from %+v to %+v", g, prevTok, curTok)
		}
	}
	return nil
}

func assertCompositeTokensEqual(groups []string, got, want CompositeResumeToken) error {
	if len(got.Groups) != len(groups) {
		return fmt.Errorf("group count=%d, want %d (got=%+v)", len(got.Groups), len(groups), got.Groups)
	}
	for _, g := range groups {
		if got.Groups[g] != want.Groups[g] {
			return fmt.Errorf("group %q token=%+v, want %+v (full got=%+v want=%+v)", g, got.Groups[g], want.Groups[g], got.Groups, want.Groups)
		}
	}
	return nil
}

func makeEncodedDirectEvent(t *testing.T, coll, idStr string, ts time.Time, lsn uint64, opIdx uint32) collections.ChangeEvent {
	t.Helper()
	rawDoc, err := bson.Marshal(bson.D{{Key: "_id", Value: idStr}})
	if err != nil {
		t.Fatalf("marshal direct event %q: %v", idStr, err)
	}
	encID, _, err := prepareInsertDocument(rawDoc, collections.DocumentFormatBSON)
	if err != nil {
		t.Fatalf("prepareInsertDocument direct event %q: %v", idStr, err)
	}
	return collections.ChangeEvent{
		Token:          collections.ChangeResumeToken{LSN: lsn, OpIndex: opIdx},
		OperationType:  collections.ChangeOpInsert,
		Collection:     coll,
		DocumentID:     encID,
		FullDocument:   rawDoc,
		DocumentFormat: collections.DocumentFormatBSON,
		ClusterTime:    ts,
		CommittedLSN:   lsn,
	}
}

func runStorageClusterChangeStreamChaos(t *testing.T, cfg fuzzChangeStreamConfig) {
	t.Helper()
	rng := rand.New(rand.NewSource(cfg.seed))

	const dbName = "app"
	groups := []string{"group-a", "group-b", "group-c", "group-d"}
	colls := []string{"c0", "c1", "c2", "c3"}

	prov := newFuzzCluster2PCProvider(groups, dbName, colls)
	server, _ := openClusterTestGatewayServer(t, 0, prov)
	t.Cleanup(func() { _ = server.Close() })

	var reqID atomic.Int32
	nextReq := func() int32 { return reqID.Add(1) }

	// 1. Generate committed events across all 4 shards via real 2PC insert/update/delete commits.
	present := make(map[string]map[string]bool, len(colls))
	for _, c := range colls {
		present[c] = make(map[string]bool)
	}
	for i := 0; i < cfg.committedTxns; i++ {
		lsid := makeFuzzSessionDoc(uint64(i + 1))
		numShards := 2 + rng.Intn(len(colls)-1)
		perm := rng.Perm(len(colls))[:numShards]
		for step, ci := range perm {
			coll := colls[ci]
			docID := fmt.Sprintf("d-%d-%d", ci, rng.Intn(10))
			var cmd bson.D
			if !present[coll][docID] {
				cmd = bson.D{
					{Key: "insert", Value: coll},
					{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: docID}, {Key: "v", Value: int64(i + 1)}}}},
				}
				present[coll][docID] = true
			} else if rng.Intn(3) == 0 {
				cmd = bson.D{
					{Key: "delete", Value: coll},
					{Key: "deletes", Value: bson.A{bson.D{{Key: "q", Value: bson.D{{Key: "_id", Value: docID}}}, {Key: "limit", Value: int32(1)}}}},
				}
				delete(present[coll], docID)
			} else {
				cmd = bson.D{
					{Key: "update", Value: coll},
					{Key: "updates", Value: bson.A{bson.D{
						{Key: "q", Value: bson.D{{Key: "_id", Value: docID}}},
						{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "v", Value: int64(i + 1)}}}}},
					}}},
				}
			}
			cmd = append(cmd,
				bson.E{Key: "$db", Value: dbName},
				bson.E{Key: "lsid", Value: lsid},
				bson.E{Key: "txnNumber", Value: int64(1)},
				bson.E{Key: "autocommit", Value: false},
			)
			if step == 0 {
				cmd = append(cmd, bson.E{Key: "startTransaction", Value: true})
			}
			assertOK(t, serveCommand(t, server, nextReq(), cmd))
		}
		assertOK(t, serveCommand(t, server, nextReq(), bson.D{
			{Key: "commitTransaction", Value: int32(1)},
			{Key: "$db", Value: "admin"},
			{Key: "lsid", Value: lsid},
			{Key: "txnNumber", Value: int64(1)},
			{Key: "autocommit", Value: false},
		}))
	}

	// 2. Append explicit precedence-separating events:
	//    (a) Conflicting ClusterTime vs CommittedLSN across shards (proves ClusterTime > CommittedLSN)
	//    (b) Equal ClusterTime with differing CommittedLSN across shards (proves CommittedLSN > GroupID)
	//    (c) Equal ClusterTime & CommittedLSN across all groups + multi-OpIndex (proves GroupID > OpIndex)
	prov.mu.Lock()
	baseLSN := prov.nextLSN + 100
	baseTime := time.Unix(0, prov.nextTimeNs+int64(10*time.Millisecond)).UTC()
	prov.nextLSN = baseLSN + 1000
	prov.nextTimeNs = baseTime.UnixNano() + int64(1000*time.Millisecond)
	prov.mu.Unlock()

	// (a) group-d has EARLIER ClusterTime (+1ms) but HIGHER LSN (baseLSN+20) than group-a (+2ms, baseLSN+10).
	// Canonical order MUST deliver prec-time-first BEFORE prec-lsn-lower!
	prov.appendDirectEvent("group-d", makeEncodedDirectEvent(t, dbName+".c3", "prec-time-first", baseTime.Add(1*time.Millisecond), baseLSN+20, 0))
	prov.appendDirectEvent("group-a", makeEncodedDirectEvent(t, dbName+".c0", "prec-lsn-lower", baseTime.Add(2*time.Millisecond), baseLSN+10, 0))

	// (b) Equal ClusterTime (+3ms): group-c has lower LSN (baseLSN+30) than group-b (baseLSN+31).
	// Canonical order MUST deliver prec-same-time-c BEFORE prec-same-time-b!
	prov.appendDirectEvent("group-c", makeEncodedDirectEvent(t, dbName+".c2", "prec-same-time-c", baseTime.Add(3*time.Millisecond), baseLSN+30, 0))
	prov.appendDirectEvent("group-b", makeEncodedDirectEvent(t, dbName+".c1", "prec-same-time-b", baseTime.Add(3*time.Millisecond), baseLSN+31, 0))

	// (c) Equal ClusterTime + equal CommittedLSN across all 4 groups with OpIndex 0 and 1.
	for i := 0; i < cfg.tieEvents; i++ {
		lsn := baseLSN + 50 + uint64(i)
		ts := baseTime.Add(time.Duration(10+i) * time.Millisecond)
		for gi, g := range groups {
			coll := dbName + "." + colls[gi]
			for opIdx := uint32(0); opIdx < 2; opIdx++ {
				idStr := fmt.Sprintf("tie-%d-%s-%d", i, g, opIdx)
				prov.appendDirectEvent(g, makeEncodedDirectEvent(t, coll, idStr, ts, lsn, opIdx))
			}
		}
	}

	expected := prov.authoritativeCanonicalEvents()
	if len(expected) == 0 {
		t.Fatalf("seed=%d expected non-empty authoritative event log", cfg.seed)
	}
	// Precompute the exact expected composite resume token vector after every event i.
	expectedVectors := make([]CompositeResumeToken, len(expected))
	runningVec := CompositeResumeToken{Groups: make(map[string]collections.ChangeResumeToken, len(groups))}
	for _, g := range groups {
		runningVec.Groups[g] = collections.ChangeResumeToken{}
	}
	for i, ev := range expected {
		runningVec.Advance(ev.groupID, ev.event.Token)
		expectedVectors[i] = runningVec.Clone()
	}

	// Verify the fixed precedence-separating events appear in exact fixed order in expected.
	posOf := make(map[string]int, len(expected))
	for i, ev := range expected {
		posOf[ev.docID] = i
	}
	if !(posOf["prec-time-first"] < posOf["prec-lsn-lower"] && posOf["prec-lsn-lower"] < posOf["prec-same-time-c"] && posOf["prec-same-time-c"] < posOf["prec-same-time-b"]) {
		t.Fatalf("seed=%d precedence-separating oracle order invalid: %v", cfg.seed, posOf)
	}

	// 3. Run multiple randomized consumer passes disconnecting & resuming from
	// canonical v2 composite tokens at every boundary (plus shard failovers).
	for pass := 0; pass < cfg.consumerPasses; pass++ {
		for _, g := range groups {
			prov.setStreamFailoverBudget(g, 1+rng.Intn(2))
		}

		var (
			observed       []observedStreamEvent
			resumeHex      string
			cursorID       int64
			lastToken      CompositeResumeToken
			haveLastToken  bool
			disconnects    int
			maxIterations  = len(expected)*4 + 64
			iterationsUsed = 0
		)

		killActiveCursor := func() {
			t.Helper()
			if cursorID == 0 {
				return
			}
			if err := killCursorChecked(server, nextReq(), dbName, cursorID); err != nil {
				t.Fatalf("seed=%d pass=%d %v", cfg.seed, pass, err)
			}
			cursorID = 0
		}

		for len(observed) < len(expected) {
			iterationsUsed++
			if iterationsUsed > maxIterations {
				killActiveCursor()
				t.Fatalf("seed=%d pass=%d exceeded max iterations (%d): observed=%d want=%d",
					cfg.seed, pass, maxIterations, len(observed), len(expected))
			}

			if cursorID == 0 {
				csOpts := bson.D{}
				if resumeHex != "" {
					csOpts = append(csOpts, bson.E{Key: "resumeAfter", Value: bson.D{{Key: "_data", Value: resumeHex}}})
				}
				batchSize := int32(1 + rng.Intn(6))
				if pass == 0 && len(observed) == 0 {
					batchSize = 0
				} else if rng.Intn(8) == 0 {
					batchSize = 0
				}
				resp := serveCommand(t, server, nextReq(), bson.D{
					{Key: "aggregate", Value: int32(1)},
					{Key: "pipeline", Value: bson.A{bson.D{{Key: "$changeStream", Value: csOpts}}}},
					{Key: "cursor", Value: bson.D{{Key: "batchSize", Value: batchSize}}},
					{Key: "$db", Value: dbName},
				})
				assertOK(t, resp)
				cursorDoc := bson.Raw(resp).Lookup("cursor").Document()
				cursorID = cursorDoc.Lookup("id").Int64()
				if cursorID == 0 {
					t.Fatalf("seed=%d pass=%d expected non-zero cursor id", cfg.seed, pass)
				}
				batch, err := parseObservedBatch(cursorDoc.Lookup("firstBatch").Array())
				if err != nil {
					killActiveCursor()
					t.Fatalf("seed=%d pass=%d parse firstBatch: %v", cfg.seed, pass, err)
				}
				if batchSize == 0 && len(batch) != 0 {
					killActiveCursor()
					t.Fatalf("seed=%d pass=%d batchSize=0 returned %d events, want 0", cfg.seed, pass, len(batch))
				}
				for _, ev := range batch {
					if haveLastToken {
						if err := assertCompositeTokenMonotonic(lastToken, ev.token); err != nil {
							killActiveCursor()
							t.Fatalf("seed=%d pass=%d token regression on event %d: %v", cfg.seed, pass, len(observed), err)
						}
					}
					lastToken = ev.token
					haveLastToken = true
					observed = append(observed, ev)
				}
				postHex := cursorDoc.Lookup("postBatchResumeToken", "_data").StringValue()
				postTok, err := ParseCompositeResumeTokenHex(postHex)
				if err != nil {
					killActiveCursor()
					t.Fatalf("seed=%d pass=%d invalid firstBatch postBatchResumeToken: %v", cfg.seed, pass, err)
				}
				if haveLastToken {
					if err := assertCompositeTokenMonotonic(lastToken, postTok); err != nil {
						killActiveCursor()
						t.Fatalf("seed=%d pass=%d firstBatch postToken regression after batch: %v", cfg.seed, pass, err)
					}
				}
				if len(batch) > 0 && rng.Intn(2) == 0 {
					resumeHex = batch[len(batch)-1].tokenHex
				} else {
					resumeHex = postHex
				}
				lastToken = postTok
				haveLastToken = true

				if rng.Intn(2) == 0 {
					killActiveCursor()
					disconnects++
				}
				continue
			}

			gmBatch := int32(1 + rng.Intn(5))
			resp := serveCommand(t, server, nextReq(), bson.D{
				{Key: "getMore", Value: cursorID},
				{Key: "collection", Value: "$cmd.aggregate"},
				{Key: "batchSize", Value: gmBatch},
				{Key: "maxTimeMS", Value: int64(15)},
				{Key: "$db", Value: dbName},
			})
			assertOK(t, resp)
			cursorDoc := bson.Raw(resp).Lookup("cursor").Document()
			batch, err := parseObservedBatch(cursorDoc.Lookup("nextBatch").Array())
			if err != nil {
				killActiveCursor()
				t.Fatalf("seed=%d pass=%d parse nextBatch: %v", cfg.seed, pass, err)
			}
			for _, ev := range batch {
				if haveLastToken {
					if err := assertCompositeTokenMonotonic(lastToken, ev.token); err != nil {
						killActiveCursor()
						t.Fatalf("seed=%d pass=%d token regression on getMore event %d: %v", cfg.seed, pass, len(observed), err)
					}
				}
				lastToken = ev.token
				haveLastToken = true
				observed = append(observed, ev)
			}
			postHex := cursorDoc.Lookup("postBatchResumeToken", "_data").StringValue()
			postTok, err := ParseCompositeResumeTokenHex(postHex)
			if err != nil {
				killActiveCursor()
				t.Fatalf("seed=%d pass=%d invalid getMore postBatchResumeToken: %v", cfg.seed, pass, err)
			}
			if haveLastToken {
				if err := assertCompositeTokenMonotonic(lastToken, postTok); err != nil {
					killActiveCursor()
					t.Fatalf("seed=%d pass=%d getMore postToken regression: %v", cfg.seed, pass, err)
				}
			}
			if len(batch) > 0 && rng.Intn(2) == 0 {
				resumeHex = batch[len(batch)-1].tokenHex
			} else {
				resumeHex = postHex
			}
			lastToken = postTok
			haveLastToken = true

			if rng.Intn(2) == 0 {
				killActiveCursor()
				disconnects++
			}
		}

		// Verify resuming from the final composite token yields 0 additional events (EOF).
		killActiveCursor()
		eofResp := serveCommand(t, server, nextReq(), bson.D{
			{Key: "aggregate", Value: int32(1)},
			{Key: "pipeline", Value: bson.A{bson.D{{Key: "$changeStream", Value: bson.D{
				{Key: "resumeAfter", Value: bson.D{{Key: "_data", Value: resumeHex}}},
			}}}}},
			{Key: "cursor", Value: bson.D{{Key: "batchSize", Value: int32(10)}}},
			{Key: "$db", Value: dbName},
		})
		assertOK(t, eofResp)
		eofCursor := bson.Raw(eofResp).Lookup("cursor").Document()
		cursorID = eofCursor.Lookup("id").Int64()
		eofBatch, err := parseObservedBatch(eofCursor.Lookup("firstBatch").Array())
		killActiveCursor()
		if err != nil {
			t.Fatalf("seed=%d pass=%d parse eofBatch: %v", cfg.seed, pass, err)
		}
		if len(eofBatch) != 0 {
			t.Fatalf("seed=%d pass=%d expected 0 events after resuming at EOF, got %d", cfg.seed, pass, len(eofBatch))
		}

		// Assert zero open cursors and zero live shard sources after pass cleanup.
		if open := openServerCursorCount(server); open != 0 {
			t.Fatalf("seed=%d pass=%d leaked open cursors=%d after pass", cfg.seed, pass, open)
		}
		if live := prov.liveSourceCount(); live != 0 {
			t.Fatalf("seed=%d pass=%d leaked live shard sources=%d after pass", cfg.seed, pass, live)
		}

		// Verify exact 1-to-1 match with authoritative canonical order AND full 4-group token vector.
		if len(observed) != len(expected) {
			t.Fatalf("seed=%d pass=%d observed=%d events, want %d (disconnects=%d)", cfg.seed, pass, len(observed), len(expected), disconnects)
		}
		for i, want := range expected {
			got := observed[i]
			wantColl := strings.TrimPrefix(want.event.Collection, dbName+".")
			if got.docID != want.docID || got.opType != string(want.event.OperationType) || got.coll != wantColl {
				t.Fatalf("seed=%d pass=%d event[%d] mismatch:\n  got:  coll=%s op=%s docID=%s tok=%+v\n  want: coll=%s op=%s docID=%s group=%s lsn=%d opIdx=%d",
					cfg.seed, pass, i,
					got.coll, got.opType, got.docID, got.token.Groups,
					wantColl, want.event.OperationType, want.docID, want.groupID, want.event.CommittedLSN, want.event.Token.OpIndex)
			}
			if err := assertCompositeTokensEqual(groups, got.token, expectedVectors[i]); err != nil {
				t.Fatalf("seed=%d pass=%d event[%d] full composite vector mismatch: %v", cfg.seed, pass, i, err)
			}
		}
	}

	// Verify empty-batch LatestScannedToken advancement preserves all 4 group tokens
	// AND resuming from that advanced token delivers a subsequent event exactly once.
	prov.advanceLatestScanned("group-d", collections.ChangeResumeToken{LSN: 999999, OpIndex: 0})
	initEmptyTok := CompositeResumeToken{
		Groups: map[string]collections.ChangeResumeToken{
			"group-a": {LSN: 999998, OpIndex: 0},
			"group-b": {LSN: 999998, OpIndex: 0},
			"group-c": {LSN: 999998, OpIndex: 0},
			"group-d": {LSN: 999998, OpIndex: 0},
		},
	}
	aggResp := serveCommand(t, server, nextReq(), bson.D{
		{Key: "aggregate", Value: int32(1)},
		{Key: "pipeline", Value: bson.A{bson.D{{Key: "$changeStream", Value: bson.D{
			{Key: "resumeAfter", Value: bson.D{{Key: "_data", Value: initEmptyTok.EncodeHex()}}},
		}}}}},
		{Key: "cursor", Value: bson.D{{Key: "batchSize", Value: int32(4)}}},
		{Key: "$db", Value: dbName},
	})
	assertOK(t, aggResp)
	curDoc := bson.Raw(aggResp).Lookup("cursor").Document()
	cid := curDoc.Lookup("id").Int64()
	postEmptyHex := curDoc.Lookup("postBatchResumeToken", "_data").StringValue()
	postEmptyTok, err := ParseCompositeResumeTokenHex(postEmptyHex)
	if err != nil {
		t.Fatalf("seed=%d parse advanced postBatchResumeToken: %v", cfg.seed, err)
	}
	wantEmptyTok := initEmptyTok.Clone()
	wantEmptyTok.Groups["group-d"] = collections.ChangeResumeToken{LSN: 999999, OpIndex: 0}
	if err := assertCompositeTokensEqual(groups, postEmptyTok, wantEmptyTok); err != nil {
		t.Fatalf("seed=%d empty-batch postBatchResumeToken mismatch: %v", cfg.seed, err)
	}
	if err := killCursorChecked(server, nextReq(), dbName, cid); err != nil {
		t.Fatalf("seed=%d %v", cfg.seed, err)
	}

	// Append one new event after LSN 999999 and resume from postEmptyHex -> must deliver exactly once.
	prov.appendDirectEvent("group-d", makeEncodedDirectEvent(t, dbName+".c3", "post-empty-ev", baseTime.Add(2*time.Second), 1000000, 0))
	resumeAfterEmpty := serveCommand(t, server, nextReq(), bson.D{
		{Key: "aggregate", Value: int32(1)},
		{Key: "pipeline", Value: bson.A{bson.D{{Key: "$changeStream", Value: bson.D{
			{Key: "resumeAfter", Value: bson.D{{Key: "_data", Value: postEmptyHex}}},
		}}}}},
		{Key: "cursor", Value: bson.D{{Key: "batchSize", Value: int32(4)}}},
		{Key: "$db", Value: dbName},
	})
	assertOK(t, resumeAfterEmpty)
	afterCur := bson.Raw(resumeAfterEmpty).Lookup("cursor").Document()
	afterCID := afterCur.Lookup("id").Int64()
	afterBatch, err := parseObservedBatch(afterCur.Lookup("firstBatch").Array())
	if killErr := killCursorChecked(server, nextReq(), dbName, afterCID); killErr != nil {
		t.Fatalf("seed=%d %v", cfg.seed, killErr)
	}
	if err != nil || len(afterBatch) != 1 || afterBatch[0].docID != "post-empty-ev" {
		t.Fatalf("seed=%d resume after empty-batch token got %+v (err=%v), want single post-empty-ev", cfg.seed, afterBatch, err)
	}

	if prov.steppedDownHits.Load() == 0 || prov.streamClosedHits.Load() == 0 {
		t.Fatalf("seed=%d expected both failover error classes exercised: steppedDown=%d closed=%d",
			cfg.seed, prov.steppedDownHits.Load(), prov.streamClosedHits.Load())
	}
	if open := openServerCursorCount(server); open != 0 {
		t.Fatalf("seed=%d leaked open cursors=%d at end of change-stream chaos", cfg.seed, open)
	}
}

// --- Part 3: Concurrent -race 2PC Writers + Change-Stream Consumers ---

type fuzzRaceConfig struct {
	seed           int64
	numWriters     int
	txnsPerWriter  int
	numConsumers   int
	keySpace       int
	injectFaultPct int
}

type raceTxnLedgerEntry struct {
	committed       bool
	uniqueInsertIDs []string
	expectedWrites  int
}

func runStorageCluster2PCChangeStreamRace(t *testing.T, cfg fuzzRaceConfig) {
	t.Helper()

	const dbName = "app"
	groups := []string{"group-a", "group-b", "group-c", "group-d"}
	colls := []string{"c0", "c1", "c2", "c3"}

	prov := newFuzzCluster2PCProvider(groups, dbName, colls)
	server, _ := openClusterTestGatewayServer(t, 0, prov)
	t.Cleanup(func() { _ = server.Close() })
	mgr := server.txnManagerForServer()

	var reqID atomic.Int32
	nextReq := func() int32 { return reqID.Add(1) }

	var writersDone atomic.Bool
	var committedTxns atomic.Int64
	var conflictAborts atomic.Int64

	// Independent writer-side ledger to verify all-or-nothing atomicity without
	// trusting provider output alone.
	var ledgerMu sync.Mutex
	ledger := make([]raceTxnLedgerEntry, 0, cfg.numWriters*cfg.txnsPerWriter)

	errCh := make(chan error, cfg.numWriters+cfg.numConsumers)

	type consumerSummary struct {
		events      []observedStreamEvent
		disconnects int
	}
	consumerResults := make([]consumerSummary, cfg.numConsumers)
	var consumerWG sync.WaitGroup

	for cid := 0; cid < cfg.numConsumers; cid++ {
		consumerWG.Add(1)
		go func(consumerIdx int) {
			defer consumerWG.Done()
			rng := rand.New(rand.NewSource(cfg.seed + int64(consumerIdx+1)*1009))
			var (
				observed       []observedStreamEvent
				seenKeys       = make(map[string]bool)
				prevGroupTok   = make(map[string]collections.ChangeResumeToken, len(groups))
				resumeHex      string
				cursorID       int64
				lastToken      CompositeResumeToken
				haveLastToken  bool
				disconnects    int
				idleAfterDone  int
				loopsAfterDone int
			)

			killCursor := func() error {
				if cursorID == 0 {
					return nil
				}
				err := killCursorChecked(server, nextReq(), dbName, cursorID)
				cursorID = 0
				return err
			}
			defer func() { _ = killCursor() }()

			recordBatch := func(batch []observedStreamEvent) error {
				for _, ev := range batch {
					if haveLastToken {
						if err := assertCompositeTokenMonotonic(lastToken, ev.token); err != nil {
							return err
						}
					}
					// Identify the single shard that advanced and reject duplicates immediately.
					var advancedGroup string
					for _, g := range groups {
						cur := ev.token.Groups[g]
						prev := prevGroupTok[g]
						if cur.Compare(prev) > 0 {
							if advancedGroup != "" {
								return fmt.Errorf("event advanced multiple groups (%s and %s)", advancedGroup, g)
							}
							advancedGroup = g
						}
					}
					if advancedGroup == "" {
						return fmt.Errorf("event did not advance any shard token (duplicate?): %+v", ev.token.Groups)
					}
					tok := ev.token.Groups[advancedGroup]
					prevGroupTok[advancedGroup] = tok
					evKey := fmt.Sprintf("%s|%d|%d", advancedGroup, tok.LSN, tok.OpIndex)
					if seenKeys[evKey] {
						return fmt.Errorf("duplicate event %s", evKey)
					}
					seenKeys[evKey] = true
					lastToken = ev.token
					haveLastToken = true
					observed = append(observed, ev)
				}
				return nil
			}

			for {
				if writersDone.Load() {
					loopsAfterDone++
					target := prov.totalCommittedEvents()
					if len(observed) > target {
						errCh <- fmt.Errorf("consumer %d observed %d events > final target %d", consumerIdx, len(observed), target)
						return
					}
					if (len(observed) == target && idleAfterDone >= 2) || idleAfterDone >= 10 || loopsAfterDone > target+64 {
						break
					}
				}

				if cursorID == 0 {
					csOpts := bson.D{}
					if resumeHex != "" {
						csOpts = append(csOpts, bson.E{Key: "resumeAfter", Value: bson.D{{Key: "_data", Value: resumeHex}}})
					}
					resp, err := serveCommandResult(server, nextReq(), bson.D{
						{Key: "aggregate", Value: int32(1)},
						{Key: "pipeline", Value: bson.A{bson.D{{Key: "$changeStream", Value: csOpts}}}},
						{Key: "cursor", Value: bson.D{{Key: "batchSize", Value: int32(1 + rng.Intn(5))}}},
						{Key: "$db", Value: dbName},
					})
					if err != nil {
						errCh <- fmt.Errorf("consumer %d aggregate transport err: %w", consumerIdx, err)
						return
					}
					raw := bson.Raw(resp)
					if !responseOK(raw) {
						errCh <- fmt.Errorf("consumer %d aggregate not ok: %v", consumerIdx, raw)
						return
					}
					cDoc := raw.Lookup("cursor").Document()
					cursorID = cDoc.Lookup("id").Int64()
					batch, err := parseObservedBatch(cDoc.Lookup("firstBatch").Array())
					if err != nil {
						errCh <- fmt.Errorf("consumer %d parse firstBatch: %w", consumerIdx, err)
						return
					}
					if err := recordBatch(batch); err != nil {
						errCh <- fmt.Errorf("consumer %d firstBatch invariant: %w", consumerIdx, err)
						return
					}
					postHex := cDoc.Lookup("postBatchResumeToken", "_data").StringValue()
					postTok, err := ParseCompositeResumeTokenHex(postHex)
					if err != nil {
						errCh <- fmt.Errorf("consumer %d parse firstBatch postToken: %w", consumerIdx, err)
						return
					}
					if haveLastToken {
						if err := assertCompositeTokenMonotonic(lastToken, postTok); err != nil {
							errCh <- fmt.Errorf("consumer %d firstBatch postToken monotonicity: %w", consumerIdx, err)
							return
						}
					}
					if len(batch) > 0 && rng.Intn(2) == 0 {
						resumeHex = batch[len(batch)-1].tokenHex
					} else {
						resumeHex = postHex
					}
					lastToken = postTok
					haveLastToken = true
					if len(batch) == 0 && writersDone.Load() {
						idleAfterDone++
					} else if len(batch) > 0 {
						idleAfterDone = 0
					}
					if rng.Intn(3) == 0 {
						if err := killCursor(); err != nil {
							errCh <- fmt.Errorf("consumer %d %w", consumerIdx, err)
							return
						}
						disconnects++
					}
					continue
				}

				resp, err := serveCommandResult(server, nextReq(), bson.D{
					{Key: "getMore", Value: cursorID},
					{Key: "collection", Value: "$cmd.aggregate"},
					{Key: "batchSize", Value: int32(1 + rng.Intn(6))},
					{Key: "maxTimeMS", Value: int64(15)},
					{Key: "$db", Value: dbName},
				})
				if err != nil {
					errCh <- fmt.Errorf("consumer %d getMore transport err: %w", consumerIdx, err)
					return
				}
				raw := bson.Raw(resp)
				if !responseOK(raw) {
					errCh <- fmt.Errorf("consumer %d getMore not ok: %v", consumerIdx, raw)
					return
				}
				cDoc := raw.Lookup("cursor").Document()
				batch, err := parseObservedBatch(cDoc.Lookup("nextBatch").Array())
				if err != nil {
					errCh <- fmt.Errorf("consumer %d parse nextBatch: %w", consumerIdx, err)
					return
				}
				if err := recordBatch(batch); err != nil {
					errCh <- fmt.Errorf("consumer %d getMore invariant: %w", consumerIdx, err)
					return
				}
				postHex := cDoc.Lookup("postBatchResumeToken", "_data").StringValue()
				postTok, err := ParseCompositeResumeTokenHex(postHex)
				if err != nil {
					errCh <- fmt.Errorf("consumer %d parse getMore postToken: %w", consumerIdx, err)
					return
				}
				if haveLastToken {
					if err := assertCompositeTokenMonotonic(lastToken, postTok); err != nil {
						errCh <- fmt.Errorf("consumer %d getMore postToken monotonicity: %w", consumerIdx, err)
						return
					}
				}
				if len(batch) > 0 && rng.Intn(2) == 0 {
					resumeHex = batch[len(batch)-1].tokenHex
				} else {
					resumeHex = postHex
				}
				lastToken = postTok
				haveLastToken = true
				if len(batch) == 0 && writersDone.Load() {
					idleAfterDone++
				} else if len(batch) > 0 {
					idleAfterDone = 0
				}
				if rng.Intn(3) == 0 {
					if err := killCursor(); err != nil {
						errCh <- fmt.Errorf("consumer %d %w", consumerIdx, err)
						return
					}
					disconnects++
				}
			}

			if err := killCursor(); err != nil {
				errCh <- fmt.Errorf("consumer %d final %w", consumerIdx, err)
				return
			}
			consumerResults[consumerIdx] = consumerSummary{
				events:      observed,
				disconnects: disconnects,
			}
		}(cid)
	}

	// Start concurrent 2PC writer goroutines.
	var writerWG sync.WaitGroup
	for wid := 0; wid < cfg.numWriters; wid++ {
		writerWG.Add(1)
		go func(writerIdx int) {
			defer writerWG.Done()
			rng := rand.New(rand.NewSource(cfg.seed + int64(writerIdx+1)*7919))
			lsid := makeFuzzSessionDoc(uint64(writerIdx + 1))

			for txnIdx := 1; txnIdx <= cfg.txnsPerWriter; txnIdx++ {
				txnNum := int64(txnIdx)
				numShards := 2 + rng.Intn(len(colls)-1)
				perm := rng.Perm(len(colls))[:numShards]

				if txnIdx%7 == 0 {
					prov.setStreamFailoverBudget(groups[rng.Intn(len(groups))], 1)
				}

				expectedWrites := 0
				var uniqueInsertIDs []string
				for step, ci := range perm {
					coll := colls[ci]
					docID := fmt.Sprintf("rk-%d", rng.Intn(cfg.keySpace))
					val := int64(writerIdx*10000 + txnIdx*10 + step)

					// Ensure step 0 always stages a write (insert or upsert) so
					// perm[0]'s shard is guaranteed to participate in 2PC.
					opChoice := rng.Intn(3)
					if step == 0 && opChoice == 1 {
						opChoice = 0
					}
					var cmd bson.D
					var uniqueID string
					switch opChoice {
					case 0:
						cmd = bson.D{
							{Key: "update", Value: coll},
							{Key: "updates", Value: bson.A{bson.D{
								{Key: "q", Value: bson.D{{Key: "_id", Value: docID}}},
								{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "v", Value: val}}}}},
								{Key: "upsert", Value: true},
							}}},
						}
					case 1:
						cmd = bson.D{
							{Key: "delete", Value: coll},
							{Key: "deletes", Value: bson.A{bson.D{
								{Key: "q", Value: bson.D{{Key: "_id", Value: docID}}},
								{Key: "limit", Value: int32(1)},
							}}},
						}
					default:
						uniqueID = fmt.Sprintf("ins-%d-%d-%d", writerIdx, txnIdx, step)
						cmd = bson.D{
							{Key: "insert", Value: coll},
							{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: uniqueID}, {Key: "v", Value: val}}}},
						}
					}
					cmd = append(cmd,
						bson.E{Key: "$db", Value: dbName},
						bson.E{Key: "lsid", Value: lsid},
						bson.E{Key: "txnNumber", Value: txnNum},
						bson.E{Key: "autocommit", Value: false},
					)
					if step == 0 {
						cmd = append(cmd, bson.E{Key: "startTransaction", Value: true})
					}
					resp, err := serveCommandResult(server, nextReq(), cmd)
					if err != nil {
						errCh <- fmt.Errorf("writer %d txn %d stage transport err: %w", writerIdx, txnIdx, err)
						return
					}
					raw := bson.Raw(resp)
					if !responseOK(raw) {
						errCh <- fmt.Errorf("writer %d txn %d unexpected stage failure: %v", writerIdx, txnIdx, raw)
						return
					}
					switch opChoice {
					case 0:
						nMod, _ := raw.Lookup("nModified").Int32OK()
						_, hasUpserted := raw.Lookup("upserted").ArrayOK()
						if nMod > 0 || hasUpserted {
							expectedWrites++
						}
					case 1:
						if nDel, _ := raw.Lookup("n").Int32OK(); nDel > 0 {
							expectedWrites++
						}
					default:
						expectedWrites++
						uniqueInsertIDs = append(uniqueInsertIDs, uniqueID)
					}
				}

				// Optionally inject a transient Phase-2 commit ambiguity scoped to this txnID.
				if cfg.injectFaultPct > 0 && rng.Intn(100) < cfg.injectFaultPct {
					txnKey := mongoTxnKey{sessionUUID: sessionUUIDFromDoc(lsid), txnNumber: txnNum}
					txnID := formatClusterTxnID(txnKey)
					targetGroup := prov.routes[dbName+"."+colls[perm[0]]]
					prov.setCommitFault(txnID+"\x00"+targetGroup, collections.ErrCommitAmbiguous, 1, txnIdx%2 == 0)
				}

				converged := false
				committed := false
				for retry := 0; retry < 5; retry++ {
					resp, err := serveCommandResult(server, nextReq(), bson.D{
						{Key: "commitTransaction", Value: int32(1)},
						{Key: "$db", Value: "admin"},
						{Key: "lsid", Value: lsid},
						{Key: "txnNumber", Value: txnNum},
						{Key: "autocommit", Value: false},
					})
					if err != nil {
						errCh <- fmt.Errorf("writer %d txn %d commit transport err: %w", writerIdx, txnIdx, err)
						return
					}
					raw := bson.Raw(resp)
					if responseOK(raw) {
						committedTxns.Add(1)
						committed = true
						converged = true
						break
					}
					if responseHasErrorLabel(raw, "UnknownTransactionCommitResult") {
						continue
					}
					if codeName, _ := raw.Lookup("codeName").StringValueOK(); codeName == "WriteConflict" && responseHasErrorLabel(raw, "TransientTransactionError") {
						conflictAborts.Add(1)
						converged = true
						break
					}
					errCh <- fmt.Errorf("writer %d txn %d unexpected commit failure: %v", writerIdx, txnIdx, raw)
					return
				}
				if !converged {
					errCh <- fmt.Errorf("writer %d txn %d failed to converge after 5 commitTransaction retries", writerIdx, txnIdx)
					return
				}

				ledgerMu.Lock()
				ledger = append(ledger, raceTxnLedgerEntry{
					committed:       committed,
					uniqueInsertIDs: uniqueInsertIDs,
					expectedWrites:  expectedWrites,
				})
				ledgerMu.Unlock()
			}
		}(wid)
	}

	writerWG.Wait()
	writersDone.Store(true)
	consumerWG.Wait()
	close(errCh)

	for err := range errCh {
		t.Fatalf("seed=%d concurrent race error: %v", cfg.seed, err)
	}

	if committedTxns.Load() == 0 {
		t.Fatalf("seed=%d expected >0 committed concurrent transactions", cfg.seed)
	}
	if locks := prov.preparedLockCount(); locks != 0 {
		t.Fatalf("seed=%d leaked prepared locks after quiescence: %d", cfg.seed, locks)
	}
	if pending := pendingRecoveryCount(mgr); pending != 0 {
		t.Fatalf("seed=%d expected 0 pendingRecovery after all writers converged, got %d", cfg.seed, pending)
	}
	if open := openServerCursorCount(server); open != 0 {
		t.Fatalf("seed=%d leaked open cursors=%d after race", cfg.seed, open)
	}

	// Independent atomicity check against writer-side ledger:
	// 1) Total committed change events MUST equal sum of expectedWrites across committed txns.
	// 2) Every unique insert ID from a committed txn MUST appear in the change log exactly once.
	// 3) Every unique insert ID from an aborted txn MUST appear ZERO times in the change log.
	authoritative := prov.authoritativeCanonicalEvents()
	wantTotalEvents := 0
	emittedDocIDCount := make(map[string]int, len(authoritative))
	for _, ae := range authoritative {
		emittedDocIDCount[ae.docID]++
	}
	for _, entry := range ledger {
		if entry.committed {
			wantTotalEvents += entry.expectedWrites
			for _, id := range entry.uniqueInsertIDs {
				if emittedDocIDCount[id] != 1 {
					t.Fatalf("seed=%d committed txn unique doc %q emitted %d times, want 1", cfg.seed, id, emittedDocIDCount[id])
				}
			}
		} else {
			for _, id := range entry.uniqueInsertIDs {
				if emittedDocIDCount[id] != 0 {
					t.Fatalf("seed=%d aborted txn unique doc %q leaked into committed log (%d times)", cfg.seed, id, emittedDocIDCount[id])
				}
			}
		}
	}
	if len(authoritative) != wantTotalEvents {
		t.Fatalf("seed=%d authoritative committed events=%d != independent writer ledger expectedWrites=%d",
			cfg.seed, len(authoritative), wantTotalEvents)
	}

	wantSet := make(map[string]canonicalShardEvent, len(authoritative))
	for _, ae := range authoritative {
		key := fmt.Sprintf("%s|%d|%d", ae.groupID, ae.event.Token.LSN, ae.event.Token.OpIndex)
		wantSet[key] = ae
	}
	for cid, res := range consumerResults {
		if len(res.events) != len(authoritative) {
			t.Fatalf("seed=%d consumer %d observed %d events, want %d (disconnects=%d)",
				cfg.seed, cid, len(res.events), len(authoritative), res.disconnects)
		}
		prevGroupTok := make(map[string]collections.ChangeResumeToken, len(groups))
		for i, ev := range res.events {
			var advancedGroup string
			for _, g := range groups {
				cur := ev.token.Groups[g]
				if cur.Compare(prevGroupTok[g]) > 0 {
					advancedGroup = g
				}
			}
			tok := ev.token.Groups[advancedGroup]
			prevGroupTok[advancedGroup] = tok
			evKey := fmt.Sprintf("%s|%d|%d", advancedGroup, tok.LSN, tok.OpIndex)
			wantEv, ok := wantSet[evKey]
			if !ok {
				t.Fatalf("seed=%d consumer %d observed phantom event %s at idx %d", cfg.seed, cid, evKey, i)
			}
			if ev.docID != wantEv.docID || ev.opType != string(wantEv.event.OperationType) {
				t.Fatalf("seed=%d consumer %d event %s payload mismatch: got (%s,%s), want (%s,%s)",
					cfg.seed, cid, evKey, ev.opType, ev.docID, wantEv.event.OperationType, wantEv.docID)
			}
		}
	}

	// Verify post-quiescence full replay produces exact global canonical order.
	replayResp := serveCommand(t, server, nextReq(), bson.D{
		{Key: "aggregate", Value: int32(1)},
		{Key: "pipeline", Value: bson.A{bson.D{{Key: "$changeStream", Value: bson.D{}}}}},
		{Key: "cursor", Value: bson.D{{Key: "batchSize", Value: int32(len(authoritative) + 10)}}},
		{Key: "$db", Value: dbName},
	})
	assertOK(t, replayResp)
	replayCursor := bson.Raw(replayResp).Lookup("cursor").Document()
	replayCID := replayCursor.Lookup("id").Int64()
	replayBatch, err := parseObservedBatch(replayCursor.Lookup("firstBatch").Array())
	if killErr := killCursorChecked(server, nextReq(), dbName, replayCID); killErr != nil {
		t.Fatalf("seed=%d %v", cfg.seed, killErr)
	}
	if err != nil {
		t.Fatalf("seed=%d parse post-quiescence replay batch: %v", cfg.seed, err)
	}
	if len(replayBatch) != len(authoritative) {
		t.Fatalf("seed=%d post-quiescence replay len=%d, want %d", cfg.seed, len(replayBatch), len(authoritative))
	}
	for i, want := range authoritative {
		if replayBatch[i].docID != want.docID || replayBatch[i].opType != string(want.event.OperationType) {
			t.Fatalf("seed=%d post-quiescence replay[%d] mismatch: got (%s,%s) want (%s,%s)",
				cfg.seed, i, replayBatch[i].opType, replayBatch[i].docID, want.event.OperationType, want.docID)
		}
	}
}

// --- Top-level Smoke, Stress, and RaceStress Tests ---

func TestStorageCluster2PCChangeStreamSmoke(t *testing.T) {
	seed := storageFuzzClusterSeed(667101)
	t.Run("2PCChaos", func(t *testing.T) {
		runStorageCluster2PCChaos(t, fuzz2PCConfig{
			seed:     seed,
			rounds:   30,
			keySpace: 8,
		})
	})
	t.Run("ChangeStreamResumeChaos", func(t *testing.T) {
		runStorageClusterChangeStreamChaos(t, fuzzChangeStreamConfig{
			seed:           seed + 1,
			committedTxns:  16,
			tieEvents:      3,
			consumerPasses: 6,
		})
	})
	t.Run("ConcurrentSmoke", func(t *testing.T) {
		runStorageCluster2PCChangeStreamRace(t, fuzzRaceConfig{
			seed:           seed + 2,
			numWriters:     3,
			txnsPerWriter:  12,
			numConsumers:   2,
			keySpace:       6,
			injectFaultPct: 20,
		})
	})
}

func TestStorageCluster2PCChangeStreamStress(t *testing.T) {
	if !storageFuzzClusterStressEnabled() {
		t.Skipf("set %s=1 to run multi-shard 2PC + change-stream stress fuzzing", storageFuzzClusterStressEnv)
	}
	seed := storageFuzzClusterSeed(667102)
	t.Run("2PCChaosStress", func(t *testing.T) {
		runStorageCluster2PCChaos(t, fuzz2PCConfig{
			seed:     seed,
			rounds:   180,
			keySpace: 16,
		})
	})
	t.Run("ChangeStreamResumeStress", func(t *testing.T) {
		runStorageClusterChangeStreamChaos(t, fuzzChangeStreamConfig{
			seed:           seed + 1,
			committedTxns:  60,
			tieEvents:      8,
			consumerPasses: 20,
		})
	})
}

func TestStorageCluster2PCChangeStreamRaceStress(t *testing.T) {
	if !storageFuzzClusterStressEnabled() {
		t.Skipf("set %s=1 to run concurrent -race multi-shard 2PC + change-stream stress fuzzing", storageFuzzClusterStressEnv)
	}
	seed := storageFuzzClusterSeed(667103)
	runStorageCluster2PCChangeStreamRace(t, fuzzRaceConfig{
		seed:           seed,
		numWriters:     6,
		txnsPerWriter:  40,
		numConsumers:   4,
		keySpace:       10,
		injectFaultPct: 25,
	})
}
