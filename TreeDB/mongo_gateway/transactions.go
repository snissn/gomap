package mongogateway

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	iwire "github.com/snissn/gomap/TreeDB/internal/nativewire"
	"github.com/snissn/gomap/TreeDB/mongo_gateway/wire"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

// mongoTxnOKReply is the immutable pre-marshaled BSON document {ok: 1.0}.
// Callers must never mutate the returned slice.
var mongoTxnOKReply = func() wire.Document {
	raw, err := bson.Marshal(bson.D{{Key: "ok", Value: 1.0}})
	if err != nil {
		panic("mongo_gateway: failed to pre-marshal ok reply: " + err.Error())
	}
	return wire.Document(raw)
}()

func cloneTxnReply(reply wire.Document) wire.Document {
	if len(reply) == 0 {
		return nil
	}
	if bytes.Equal(reply, mongoTxnOKReply) {
		return mongoTxnOKReply
	}
	return append(wire.Document(nil), reply...)
}

const (
	mongoTxnCodeInternalError        int32 = 1
	mongoTxnCodeWriteConflict        int32 = 112
	mongoTxnCodeTransactionTooOld    int32 = 225
	mongoTxnCodeNoSuchTransaction    int32 = 251
	mongoTxnCodeTransactionCommitted int32 = 256
	mongoTxnCodeDuplicateKey         int32 = 11000

	mongoTxnMaxActive          = 1024
	mongoTxnMaxCompleted       = 4096
	mongoTxnIdleTimeout        = 60 * time.Second
	mongoTxnCompletedOutcomeTT = 30 * time.Minute
)

// mongoTxnKey identifies a logical session transaction bound to the
// originating authenticated principal (or zero AuthUser when auth is disabled).
type mongoTxnKey struct {
	sessionUUID [16]byte
	txnNumber   int64
	principal   AuthUser
}

type mongoSessionKey struct {
	sessionUUID [16]byte
	principal   AuthUser
}

func (k mongoTxnKey) sessionKey() mongoSessionKey {
	return mongoSessionKey{
		sessionUUID: k.sessionUUID,
		principal:   k.principal,
	}
}

type mongoTxnOutcomeKind uint8

const (
	mongoTxnOutcomeCommitted mongoTxnOutcomeKind = 1
	mongoTxnOutcomeAborted   mongoTxnOutcomeKind = 2
	mongoTxnOutcomeAmbiguous mongoTxnOutcomeKind = 3
)

type mongoTxnOutcome struct {
	kind            mongoTxnOutcomeKind
	reply           wire.Document
	multiShardRetry *multiShard2PCState
	createdAt       int64 // unix nanos
	seq             uint64
}

type mongoTxnOrderItem struct {
	key mongoTxnKey
	seq uint64
}

type mongoTxnSessionHighWater struct {
	maxTxnNumber int64
	updatedAt    int64 // unix nanos
	seq          uint64
}

type mongoTxnSessionOrderItem struct {
	key mongoSessionKey
	seq uint64
}

type mongoActiveTxn struct {
	mu                     sync.Mutex
	tx                     *collections.Transaction
	lastActivity           int64 // unix nanos
	closed                 bool
	clusterGroupID         string
	clusterTerm            uint64
	clusterWrites          []ClusterTxnWrite
	multiShard             bool
	multiShardWrites       []stagedMultiShardWrite
	multiShardBaselines    map[string]multiShardDocBaseline
	multiShardColSnapshots map[string]map[string][]byte

	// Guarded by mongoTxnManager.mu until commitDone is closed:
	committing  bool
	commitDone  chan struct{}
	commitKind  mongoTxnOutcomeKind
	commitReply wire.Document
	commitErr   error

	// Guarded by mongoTxnManager.mu until abortDone is closed:
	aborting   bool
	abortDone  chan struct{}
	abortReply wire.Document
	abortErr   error
}

func ensureCommitDoneLocked(entry *mongoActiveTxn) <-chan struct{} {
	if entry.commitDone == nil {
		entry.commitDone = make(chan struct{})
	}
	return entry.commitDone
}

func ensureAbortDoneLocked(entry *mongoActiveTxn) <-chan struct{} {
	if entry.abortDone == nil {
		entry.abortDone = make(chan struct{})
	}
	return entry.abortDone
}

func (e *mongoActiveTxn) recordClusterPut(collection string, id, doc []byte) {
	if e == nil {
		return
	}
	e.clusterWrites = append(e.clusterWrites, ClusterTxnWrite{
		Collection: collection,
		DocumentID: append([]byte(nil), id...),
		Document:   append([]byte(nil), doc...),
		Op:         ClusterTxnWritePut,
	})
}

func (e *mongoActiveTxn) recordClusterUpdate(collection string, id, doc []byte) {
	if e == nil {
		return
	}
	e.clusterWrites = append(e.clusterWrites, ClusterTxnWrite{
		Collection: collection,
		DocumentID: append([]byte(nil), id...),
		Document:   append([]byte(nil), doc...),
		Op:         ClusterTxnWriteUpdate,
	})
}

func (e *mongoActiveTxn) recordClusterDelete(collection string, id []byte) {
	if e == nil {
		return
	}
	e.clusterWrites = append(e.clusterWrites, ClusterTxnWrite{
		Collection: collection,
		DocumentID: append([]byte(nil), id...),
		Op:         ClusterTxnWriteDelete,
	})
}

func (e *mongoActiveTxn) recordMultiShardWrite(groupID string, term uint64, w ClusterTxnWrite) {
	if e == nil {
		return
	}
	var expectedPrevDoc []byte
	if w.ExpectedPrevFound && len(w.ExpectedPrevDocument) > 0 {
		expectedPrevDoc = append([]byte(nil), w.ExpectedPrevDocument...)
	}
	if w.HasExpectedPrev {
		if e.multiShardBaselines == nil {
			e.multiShardBaselines = make(map[string]multiShardDocBaseline)
		}
		key := multiShardDocKey(groupID, w.Collection, w.DocumentID)
		if _, exists := e.multiShardBaselines[key]; !exists {
			e.multiShardBaselines[key] = multiShardDocBaseline{
				found: w.ExpectedPrevFound,
				doc:   append([]byte(nil), expectedPrevDoc...),
			}
		}
	}
	e.multiShardWrites = append(e.multiShardWrites, stagedMultiShardWrite{
		groupID: groupID,
		term:    term,
		write: ClusterTxnWrite{
			Collection:           w.Collection,
			DocumentID:           append([]byte(nil), w.DocumentID...),
			Document:             append([]byte(nil), w.Document...),
			Op:                   w.Op,
			HasExpectedPrev:      w.HasExpectedPrev,
			ExpectedPrevFound:    w.ExpectedPrevFound,
			ExpectedPrevDocument: expectedPrevDoc,
		},
	})
}

type mongoAbortedTxn struct {
	key   mongoTxnKey
	entry *mongoActiveTxn
}

type mongoTxnManager struct {
	mu               sync.Mutex
	active           map[mongoTxnKey]*mongoActiveTxn
	sessionActive    map[mongoSessionKey]mongoTxnKey
	sessionHighWater map[mongoSessionKey]mongoTxnSessionHighWater
	hwOrder          []mongoTxnSessionOrderItem
	completed        map[mongoTxnKey]mongoTxnOutcome
	pendingRecovery  map[mongoTxnKey]mongoTxnOutcome
	order            []mongoTxnOrderItem
	nextSeq          uint64
	idleTimeout      time.Duration
	stopCh           chan struct{}
	reaperWG         sync.WaitGroup
	reaperStarted    bool
	closed           bool
	onTxnClosed      func(mongoTxnKey)
	onBeforeCommit   func(mongoTxnKey)                                                  // optional test hook invoked while commit is in flight
	onBeforeAbort    func(mongoTxnKey)                                                  // optional test hook invoked while abort is in flight
	onCommit         func(context.Context, mongoTxnKey, *collections.Transaction) error // optional test hook overriding tx.Commit
}

func newMongoTxnManager() *mongoTxnManager {
	return &mongoTxnManager{
		active:           make(map[mongoTxnKey]*mongoActiveTxn, 16),
		sessionActive:    make(map[mongoSessionKey]mongoTxnKey, 16),
		sessionHighWater: make(map[mongoSessionKey]mongoTxnSessionHighWater, 16),
		completed:        make(map[mongoTxnKey]mongoTxnOutcome, 64),
		pendingRecovery:  make(map[mongoTxnKey]mongoTxnOutcome, 8),
		idleTimeout:      mongoTxnIdleTimeout,
	}
}

func (m *mongoTxnManager) stopReaperLocked() {
	if m.reaperStarted && m.stopCh != nil {
		close(m.stopCh)
		m.stopCh = nil
		m.reaperStarted = false
	}
}

func (m *mongoTxnManager) deleteActiveLocked(k mongoTxnKey) {
	delete(m.active, k)
	sessKey := k.sessionKey()
	if cur, ok := m.sessionActive[sessKey]; ok && cur == k {
		delete(m.sessionActive, sessKey)
	}
	if len(m.active) == 0 {
		m.stopReaperLocked()
	}
}

func (m *mongoTxnManager) startReaperLocked() {
	if m.reaperStarted || m.closed {
		return
	}
	stopCh := make(chan struct{})
	m.stopCh = stopCh
	m.reaperStarted = true
	interval := m.idleTimeout / 2
	if interval <= 0 {
		interval = mongoTxnIdleTimeout / 2
	}
	if interval < 5*time.Millisecond {
		interval = 5 * time.Millisecond
	} else if interval > 5*time.Second {
		interval = 5 * time.Second
	}
	m.reaperWG.Add(1)
	go m.reaperLoop(interval, stopCh)
}

func (m *mongoTxnManager) reaperLoop(interval time.Duration, stopCh <-chan struct{}) {
	defer m.reaperWG.Done()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-stopCh:
			return
		case <-ticker.C:
			m.Sweep(time.Now().UnixNano())
		}
	}
}

func (m *mongoTxnManager) Sweep(now int64) {
	if m == nil {
		return
	}
	m.mu.Lock()
	expired := m.sweepLocked(now)
	onClosed := m.onTxnClosed
	m.mu.Unlock()
	abortMongoTxnEntries(expired, onClosed)
}

func (m *mongoTxnManager) Close() {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.closed = true
	m.stopReaperLocked()
	m.mu.Unlock()
	m.reaperWG.Wait()
	m.AbortAll()
}

func (s *Server) txnManagerForServer() *mongoTxnManager {
	if s == nil {
		return nil
	}
	s.txnMgrOnce.Do(func() {
		mgr := newMongoTxnManager()
		mgr.onTxnClosed = s.closeTransactionCursors
		s.txnMgr = mgr
	})
	return s.txnMgr
}

func abortMongoTxnEntries(entries []mongoAbortedTxn, onClosed func(mongoTxnKey)) {
	for _, item := range entries {
		item.entry.mu.Lock()
		if !item.entry.closed && item.entry.tx != nil {
			_ = item.entry.tx.Abort()
			item.entry.closed = true
		}
		item.entry.mu.Unlock()
		if onClosed != nil {
			onClosed(item.key)
		}
	}
}

func (m *mongoTxnManager) sweepLocked(now int64) []mongoAbortedTxn {
	idleNanos := int64(m.idleTimeout)
	if idleNanos <= 0 {
		idleNanos = int64(mongoTxnIdleTimeout)
	}
	var toAbort []mongoAbortedTxn
	for k, entry := range m.active {
		if entry.committing || entry.aborting {
			continue
		}
		if now-entry.lastActivity > idleNanos {
			m.deleteActiveLocked(k)
			toAbort = append(toAbort, mongoAbortedTxn{key: k, entry: entry})
			m.recordCompletedLocked(k, mongoTxnOutcomeAborted, nil, now)
		}
	}
	ttlNanos := int64(mongoTxnCompletedOutcomeTT)
	for len(m.order) > 0 {
		head := m.order[0]
		out, ok := m.completed[head.key]
		if !ok || out.seq != head.seq {
			m.order = m.order[1:]
			continue
		}
		if now-out.createdAt > ttlNanos || len(m.completed) > mongoTxnMaxCompleted {
			delete(m.completed, head.key)
			m.order = m.order[1:]
			continue
		}
		break
	}
	for len(m.hwOrder) > 0 {
		head := m.hwOrder[0]
		hw, ok := m.sessionHighWater[head.key]
		if !ok || hw.seq != head.seq {
			m.hwOrder = m.hwOrder[1:]
			continue
		}
		if now-hw.updatedAt > ttlNanos || len(m.sessionHighWater) > mongoTxnMaxCompleted {
			delete(m.sessionHighWater, head.key)
			m.hwOrder = m.hwOrder[1:]
			continue
		}
		break
	}
	if len(m.hwOrder) == 0 {
		m.hwOrder = nil
	}
	return toAbort
}

func (m *mongoTxnManager) recordSessionHighWaterLocked(sessKey mongoSessionKey, txnNumber int64, now int64) {
	if cur, ok := m.sessionHighWater[sessKey]; ok && cur.maxTxnNumber > txnNumber {
		txnNumber = cur.maxTxnNumber
	}
	m.nextSeq++
	seq := m.nextSeq
	m.sessionHighWater[sessKey] = mongoTxnSessionHighWater{
		maxTxnNumber: txnNumber,
		updatedAt:    now,
		seq:          seq,
	}
	if n := len(m.hwOrder); n > 0 && m.hwOrder[n-1].key == sessKey {
		m.hwOrder[n-1].seq = seq
	} else {
		m.hwOrder = append(m.hwOrder, mongoTxnSessionOrderItem{key: sessKey, seq: seq})
	}
	for len(m.hwOrder) > 0 {
		head := m.hwOrder[0]
		cur, ok := m.sessionHighWater[head.key]
		if !ok || cur.seq != head.seq {
			m.hwOrder = m.hwOrder[1:]
			continue
		}
		if len(m.sessionHighWater) > mongoTxnMaxCompleted {
			delete(m.sessionHighWater, head.key)
			m.hwOrder = m.hwOrder[1:]
			continue
		}
		break
	}
}

func (m *mongoTxnManager) recordCompletedLocked(key mongoTxnKey, kind mongoTxnOutcomeKind, reply wire.Document, now int64) {
	m.recordCompletedWithRetryLocked(key, kind, reply, nil, now)
}

func (m *mongoTxnManager) lookupOutcomeLocked(key mongoTxnKey) (mongoTxnOutcome, bool) {
	if out, ok := m.pendingRecovery[key]; ok {
		return out, true
	}
	out, ok := m.completed[key]
	return out, ok
}

func (m *mongoTxnManager) recordCompletedWithRetryLocked(key mongoTxnKey, kind mongoTxnOutcomeKind, reply wire.Document, retryState *multiShard2PCState, now int64) {
	m.recordSessionHighWaterLocked(key.sessionKey(), key.txnNumber, now)
	m.nextSeq++
	seq := m.nextSeq
	stored := cloneTxnReply(reply)
	out := mongoTxnOutcome{
		kind:            kind,
		reply:           stored,
		multiShardRetry: retryState,
		createdAt:       now,
		seq:             seq,
	}
	if retryState != nil && retryState.needsRecovery() {
		delete(m.completed, key)
		m.pendingRecovery[key] = out
		return
	}
	delete(m.pendingRecovery, key)
	m.completed[key] = out
	m.order = append(m.order, mongoTxnOrderItem{key: key, seq: seq})
	for len(m.completed) > mongoTxnMaxCompleted && len(m.order) > 0 {
		head := m.order[0]
		m.order = m.order[1:]
		if cur, ok := m.completed[head.key]; ok && cur.seq == head.seq {
			delete(m.completed, head.key)
		}
	}
}

func (m *mongoTxnManager) DropSession(principal AuthUser, sessionUUID [16]byte) {
	if m == nil {
		return
	}
	var toAbort []mongoAbortedTxn
	m.mu.Lock()
	for k, entry := range m.active {
		if k.sessionUUID == sessionUUID && k.principal == principal && !entry.committing && !entry.aborting {
			m.deleteActiveLocked(k)
			toAbort = append(toAbort, mongoAbortedTxn{key: k, entry: entry})
		}
	}
	for k := range m.completed {
		if k.sessionUUID == sessionUUID && k.principal == principal {
			delete(m.completed, k)
		}
	}
	if len(m.order) > 0 {
		kept := m.order[:0]
		for _, item := range m.order {
			if item.key.sessionUUID == sessionUUID && item.key.principal == principal {
				continue
			}
			kept = append(kept, item)
		}
		clear(m.order[len(kept):])
		m.order = kept
	}
	sessKey := mongoSessionKey{
		sessionUUID: sessionUUID,
		principal:   principal,
	}
	delete(m.sessionHighWater, sessKey)
	if len(m.hwOrder) > 0 {
		kept := m.hwOrder[:0]
		for _, item := range m.hwOrder {
			if item.key == sessKey {
				continue
			}
			kept = append(kept, item)
		}
		clear(m.hwOrder[len(kept):])
		m.hwOrder = kept
	}
	onClosed := m.onTxnClosed
	m.mu.Unlock()
	abortMongoTxnEntries(toAbort, onClosed)
}

func (m *mongoTxnManager) AbortAll() {
	if m == nil {
		return
	}
	var toAbort []mongoAbortedTxn
	m.mu.Lock()
	for k, entry := range m.active {
		if entry.committing || entry.aborting {
			continue
		}
		m.deleteActiveLocked(k)
		toAbort = append(toAbort, mongoAbortedTxn{key: k, entry: entry})
	}
	onClosed := m.onTxnClosed
	m.mu.Unlock()
	abortMongoTxnEntries(toAbort, onClosed)
}

func (s *Server) txnPrincipalForOwner(owner int64) (AuthUser, wire.Document, error, bool) {
	if !s.authenticationRequired() {
		return AuthUser{}, nil, nil, true
	}
	user := s.authUser(owner)
	if user == nil {
		doc, err := commandError(13, "Unauthorized", "Authentication required")
		return AuthUser{}, doc, err, false
	}
	return *user, nil, nil, true
}

func (s *Server) dropTxnSessionsFromEndSessions(command wire.Document, cursorOwner int64) {
	mgr := s.txnManagerForServer()
	if mgr == nil {
		return
	}
	principal, _, _, ok := s.txnPrincipalForOwner(cursorOwner)
	if !ok {
		return
	}
	arr, ok := bson.Raw(command).Lookup("endSessions").ArrayOK()
	if !ok {
		return
	}
	vals, err := arr.Values()
	if err != nil {
		return
	}
	for _, v := range vals {
		lsidDoc, ok := v.DocumentOK()
		if !ok {
			continue
		}
		_, data, ok := lsidDoc.Lookup("id").BinaryOK()
		if !ok || len(data) != 16 {
			continue
		}
		var uuid [16]byte
		copy(uuid[:], data)
		mgr.DropSession(principal, uuid)
	}
}

type mongoTxnHeader struct {
	hasTxnMarkers    bool
	startTransaction bool
	key              mongoTxnKey
}

// isSupportedStandaloneTxnCommand reports whether commandName is allowed
// inside a standalone multi-document transaction.
func isSupportedStandaloneTxnCommand(commandName string) bool {
	switch commandName {
	case "find", "count", "getMore", "insert", "update", "delete", "findAndModify", "aggregate":
		return true
	default:
		return false
	}
}

// hasTransactionMarkersFast performs a single-pass zero-allocation check for
// startTransaction or autocommit fields in a raw BSON command.
func hasTransactionMarkersFast(command wire.Document) bool {
	if len(command) < 5 {
		return false
	}
	rem := []byte(command[4 : len(command)-1])
	for len(rem) > 0 {
		elem, next, ok := bsoncore.ReadElement(rem)
		if !ok {
			break
		}
		key := elem.Key()
		if key == "autocommit" || key == "startTransaction" {
			return true
		}
		rem = next
	}
	return false
}

// parseMongoTxnHeader validates and parses transaction headers from command in
// a single zero-allocation pass over the raw BSON document.
// Call only when hasTransactionMarkersFast(command) is true OR for
// commitTransaction/abortTransaction.
func parseMongoTxnHeader(command wire.Document, commandName string) (mongoTxnHeader, error) {
	var (
		hdr           mongoTxnHeader
		hasAutocommit bool
		autocommitVal bsoncore.Value
		hasStartTxn   bool
		startTxnVal   bsoncore.Value
		hasTxnNum     bool
		txnNumVal     bsoncore.Value
		hasLSID       bool
		lsidVal       bsoncore.Value
	)
	hdr.hasTxnMarkers = true

	if len(command) >= 5 {
		rem := []byte(command[4 : len(command)-1])
		for len(rem) > 0 {
			elem, next, ok := bsoncore.ReadElement(rem)
			if !ok {
				break
			}
			switch elem.Key() {
			case "autocommit":
				if !hasAutocommit {
					hasAutocommit = true
					autocommitVal = elem.Value()
				}
			case "startTransaction":
				if !hasStartTxn {
					hasStartTxn = true
					startTxnVal = elem.Value()
				}
			case "txnNumber":
				if !hasTxnNum {
					hasTxnNum = true
					txnNumVal = elem.Value()
				}
			case "lsid":
				if !hasLSID {
					hasLSID = true
					lsidVal = elem.Value()
				}
			}
			rem = next
		}
	}

	if !hasAutocommit {
		return mongoTxnHeader{}, fmt.Errorf("Mongo gateway %s in a transaction requires autocommit: false", commandName)
	}
	ac, ok := autocommitVal.BooleanOK()
	if !ok || ac {
		return mongoTxnHeader{}, fmt.Errorf("Mongo gateway %s requires autocommit to be boolean false", commandName)
	}

	if hasStartTxn {
		st, ok := startTxnVal.BooleanOK()
		if !ok || !st {
			return mongoTxnHeader{}, fmt.Errorf("Mongo gateway %s startTransaction must be boolean true", commandName)
		}
		hdr.startTransaction = true
	}

	if !hasTxnNum {
		return mongoTxnHeader{}, fmt.Errorf("Mongo gateway %s in a transaction requires txnNumber", commandName)
	}
	var txnNum int64
	switch txnNumVal.Type {
	case bsoncore.TypeInt64:
		txnNum, _ = txnNumVal.Int64OK()
	case bsoncore.TypeInt32:
		v, _ := txnNumVal.Int32OK()
		txnNum = int64(v)
	default:
		return mongoTxnHeader{}, fmt.Errorf("Mongo gateway %s txnNumber must be an integer", commandName)
	}

	if !hasLSID {
		return mongoTxnHeader{}, fmt.Errorf("Mongo gateway %s in a transaction requires lsid", commandName)
	}
	lsidDoc, ok := lsidVal.DocumentOK()
	if !ok {
		return mongoTxnHeader{}, fmt.Errorf("Mongo gateway %s in a transaction requires lsid", commandName)
	}
	_, data, ok := lsidDoc.Lookup("id").BinaryOK()
	if !ok || len(data) != 16 {
		return mongoTxnHeader{}, fmt.Errorf("Mongo gateway %s lsid.id must be a 16-byte binary UUID", commandName)
	}
	copy(hdr.key.sessionUUID[:], data)
	hdr.key.txnNumber = txnNum
	return hdr, nil
}

func mongoTransientTxnError(code int32, codeName, message string) (wire.Document, error) {
	return commandErrorWithFields(code, codeName, message, bson.D{
		{Key: "errorLabels", Value: bson.A{"TransientTransactionError"}},
	})
}

func mongoUnknownCommitResultError(code int32, codeName, message string) (wire.Document, error) {
	return commandErrorWithFields(code, codeName, message, bson.D{
		{Key: "errorLabels", Value: bson.A{"UnknownTransactionCommitResult"}},
	})
}

func (s *Server) acquireTxnForCommand(ctx context.Context, hdr mongoTxnHeader) (*mongoActiveTxn, wire.Document, error) {
	useMultiShard := s.clusterMultiShardTxnSupported()
	if !useMultiShard && s.Collections == nil {
		doc, err := commandError(commandCodeBadValue, "BadValue", "Mongo gateway collection manager is not configured")
		return nil, doc, err
	}
	mgr := s.txnManagerForServer()
	sessKey := hdr.key.sessionKey()

	for {
		now := time.Now().UnixNano()
		mgr.mu.Lock()
		expired := mgr.sweepLocked(now)

		if hdr.startTransaction {
			if mgr.closed {
				mgr.mu.Unlock()
				abortMongoTxnEntries(expired, mgr.onTxnClosed)
				doc, err := commandError(commandCodeShutdownInProgress, "ShutdownInProgress", "server is shutting down")
				return nil, doc, err
			}
			if existing, exists := mgr.active[hdr.key]; exists {
				if existing.aborting {
					doneCh := ensureAbortDoneLocked(existing)
					mgr.mu.Unlock()
					abortMongoTxnEntries(expired, mgr.onTxnClosed)
					select {
					case <-doneCh:
					case <-ctx.Done():
						doc, err := commandError(mongoTxnCodeInternalError, "InternalError", ctx.Err().Error())
						return nil, doc, err
					}
					continue
				}
				mgr.mu.Unlock()
				abortMongoTxnEntries(expired, mgr.onTxnClosed)
				doc, err := commandError(commandCodeBadValue, "BadValue", "transaction already active for (lsid, txnNumber)")
				return nil, doc, err
			}
			if out, done := mgr.lookupOutcomeLocked(hdr.key); done {
				mgr.mu.Unlock()
				abortMongoTxnEntries(expired, mgr.onTxnClosed)
				switch out.kind {
				case mongoTxnOutcomeCommitted:
					doc, err := commandError(mongoTxnCodeTransactionCommitted, "TransactionCommitted", "transaction already committed for (lsid, txnNumber)")
					return nil, doc, err
				case mongoTxnOutcomeAmbiguous:
					doc, err := mongoUnknownCommitResultError(mongoTxnCodeInternalError, "InternalError", "transaction commit outcome is ambiguous for (lsid, txnNumber)")
					return nil, doc, err
				}
				doc, err := commandError(commandCodeBadValue, "BadValue", "transaction already aborted for (lsid, txnNumber)")
				return nil, doc, err
			}
			if hw, hasHW := mgr.sessionHighWater[sessKey]; hasHW && hdr.key.txnNumber < hw.maxTxnNumber {
				mgr.mu.Unlock()
				abortMongoTxnEntries(expired, mgr.onTxnClosed)
				doc, err := commandError(mongoTxnCodeTransactionTooOld, "TransactionTooOld", "transaction number is older than highest transaction number seen on session")
				return nil, doc, err
			}
			if activeKey, hasSessionTxn := mgr.sessionActive[sessKey]; hasSessionTxn && activeKey != hdr.key {
				if hdr.key.txnNumber < activeKey.txnNumber {
					mgr.mu.Unlock()
					abortMongoTxnEntries(expired, mgr.onTxnClosed)
					doc, err := commandError(mongoTxnCodeTransactionTooOld, "TransactionTooOld", "transaction number is older than active transaction on session")
					return nil, doc, err
				}
				if prevEntry := mgr.active[activeKey]; prevEntry != nil {
					if prevEntry.committing || prevEntry.aborting {
						var doneCh <-chan struct{}
						if prevEntry.committing {
							doneCh = ensureCommitDoneLocked(prevEntry)
						} else {
							doneCh = ensureAbortDoneLocked(prevEntry)
						}
						mgr.mu.Unlock()
						abortMongoTxnEntries(expired, mgr.onTxnClosed)
						select {
						case <-doneCh:
						case <-ctx.Done():
							doc, err := commandError(mongoTxnCodeInternalError, "InternalError", ctx.Err().Error())
							return nil, doc, err
						}
						continue
					}
					// MongoDB semantics: starting a higher txnNumber implicitly aborts the older open transaction on the session.
					mgr.deleteActiveLocked(activeKey)
					mgr.recordCompletedLocked(activeKey, mongoTxnOutcomeAborted, nil, now)
					expired = append(expired, mongoAbortedTxn{key: activeKey, entry: prevEntry})
				}
			}
			if len(mgr.active) >= mongoTxnMaxActive {
				mgr.mu.Unlock()
				abortMongoTxnEntries(expired, mgr.onTxnClosed)
				doc, err := mongoTransientTxnError(mongoTxnCodeWriteConflict, "WriteConflict", "too many concurrent active transactions")
				return nil, doc, err
			}
			mgr.mu.Unlock()
			abortMongoTxnEntries(expired, mgr.onTxnClosed)

			var tx *collections.Transaction
			if !useMultiShard {
				var err error
				tx, err = s.Collections.BeginTransaction()
				if err != nil {
					doc, docErr := commandError(mongoTxnCodeInternalError, "InternalError", err.Error())
					return nil, doc, docErr
				}
			}
			abortLocalTx := func() {
				if tx != nil {
					_ = tx.Abort()
				}
			}

			now = time.Now().UnixNano()
			mgr.mu.Lock()
			expired2 := mgr.sweepLocked(now)
			if mgr.closed {
				mgr.mu.Unlock()
				abortMongoTxnEntries(expired2, mgr.onTxnClosed)
				abortLocalTx()
				doc, err := commandError(commandCodeShutdownInProgress, "ShutdownInProgress", "server is shutting down")
				return nil, doc, err
			}
			if _, exists := mgr.active[hdr.key]; exists {
				mgr.mu.Unlock()
				abortMongoTxnEntries(expired2, mgr.onTxnClosed)
				abortLocalTx()
				doc, err := commandError(commandCodeBadValue, "BadValue", "transaction already active for (lsid, txnNumber)")
				return nil, doc, err
			}
			if out, done := mgr.lookupOutcomeLocked(hdr.key); done {
				mgr.mu.Unlock()
				abortMongoTxnEntries(expired2, mgr.onTxnClosed)
				abortLocalTx()
				switch out.kind {
				case mongoTxnOutcomeCommitted:
					doc, err := commandError(mongoTxnCodeTransactionCommitted, "TransactionCommitted", "transaction already committed for (lsid, txnNumber)")
					return nil, doc, err
				case mongoTxnOutcomeAmbiguous:
					doc, err := mongoUnknownCommitResultError(mongoTxnCodeInternalError, "InternalError", "transaction commit outcome is ambiguous for (lsid, txnNumber)")
					return nil, doc, err
				}
				doc, err := commandError(commandCodeBadValue, "BadValue", "transaction already aborted for (lsid, txnNumber)")
				return nil, doc, err
			}
			if hw, hasHW := mgr.sessionHighWater[sessKey]; hasHW && hdr.key.txnNumber < hw.maxTxnNumber {
				mgr.mu.Unlock()
				abortMongoTxnEntries(expired2, mgr.onTxnClosed)
				abortLocalTx()
				doc, err := commandError(mongoTxnCodeTransactionTooOld, "TransactionTooOld", "transaction number is older than highest transaction number seen on session")
				return nil, doc, err
			}
			if activeKey, hasSessionTxn := mgr.sessionActive[sessKey]; hasSessionTxn && activeKey != hdr.key {
				if hdr.key.txnNumber < activeKey.txnNumber {
					mgr.mu.Unlock()
					abortMongoTxnEntries(expired2, mgr.onTxnClosed)
					abortLocalTx()
					doc, err := commandError(mongoTxnCodeTransactionTooOld, "TransactionTooOld", "transaction number is older than active transaction on session")
					return nil, doc, err
				}
				if prevEntry := mgr.active[activeKey]; prevEntry != nil {
					if prevEntry.committing || prevEntry.aborting {
						var doneCh <-chan struct{}
						if prevEntry.committing {
							doneCh = ensureCommitDoneLocked(prevEntry)
						} else {
							doneCh = ensureAbortDoneLocked(prevEntry)
						}
						mgr.mu.Unlock()
						abortMongoTxnEntries(expired2, mgr.onTxnClosed)
						abortLocalTx()
						select {
						case <-doneCh:
						case <-ctx.Done():
							doc, err := commandError(mongoTxnCodeInternalError, "InternalError", ctx.Err().Error())
							return nil, doc, err
						}
						continue
					}
					mgr.deleteActiveLocked(activeKey)
					mgr.recordCompletedLocked(activeKey, mongoTxnOutcomeAborted, nil, now)
					expired2 = append(expired2, mongoAbortedTxn{key: activeKey, entry: prevEntry})
				}
			}
			if len(mgr.active) >= mongoTxnMaxActive {
				mgr.mu.Unlock()
				abortMongoTxnEntries(expired2, mgr.onTxnClosed)
				abortLocalTx()
				doc, err := mongoTransientTxnError(mongoTxnCodeWriteConflict, "WriteConflict", "too many concurrent active transactions")
				return nil, doc, err
			}
			entry := &mongoActiveTxn{
				tx:           tx,
				lastActivity: now,
				multiShard:   useMultiShard,
			}
			mgr.active[hdr.key] = entry
			mgr.sessionActive[sessKey] = hdr.key
			mgr.recordSessionHighWaterLocked(sessKey, hdr.key.txnNumber, now)
			mgr.startReaperLocked()
			mgr.mu.Unlock()
			abortMongoTxnEntries(expired2, mgr.onTxnClosed)
			return entry, nil, nil
		}

		entry, ok := mgr.active[hdr.key]
		if !ok {
			out, done := mgr.lookupOutcomeLocked(hdr.key)
			mgr.mu.Unlock()
			abortMongoTxnEntries(expired, mgr.onTxnClosed)
			if done {
				switch out.kind {
				case mongoTxnOutcomeCommitted:
					doc, err := commandError(mongoTxnCodeTransactionCommitted, "TransactionCommitted", "transaction already committed")
					return nil, doc, err
				case mongoTxnOutcomeAmbiguous:
					if len(out.reply) > 0 {
						return nil, append(wire.Document(nil), out.reply...), nil
					}
					doc, err := mongoUnknownCommitResultError(mongoTxnCodeInternalError, "InternalError", "transaction commit outcome is ambiguous")
					return nil, doc, err
				}
			}
			doc, err := mongoTransientTxnError(mongoTxnCodeNoSuchTransaction, "NoSuchTransaction", "no active transaction for (lsid, txnNumber)")
			return nil, doc, err
		}
		if entry.committing {
			doneCh := ensureCommitDoneLocked(entry)
			mgr.mu.Unlock()
			abortMongoTxnEntries(expired, mgr.onTxnClosed)
			select {
			case <-doneCh:
			case <-ctx.Done():
				doc, err := commandError(mongoTxnCodeInternalError, "InternalError", ctx.Err().Error())
				return nil, doc, err
			}
			switch entry.commitKind {
			case mongoTxnOutcomeCommitted:
				doc, err := commandError(mongoTxnCodeTransactionCommitted, "TransactionCommitted", "transaction already committed")
				return nil, doc, err
			case mongoTxnOutcomeAmbiguous:
				if len(entry.commitReply) > 0 {
					return nil, append(wire.Document(nil), entry.commitReply...), nil
				}
				doc, err := mongoUnknownCommitResultError(mongoTxnCodeInternalError, "InternalError", "transaction commit outcome is ambiguous")
				return nil, doc, err
			}
			doc, err := mongoTransientTxnError(mongoTxnCodeNoSuchTransaction, "NoSuchTransaction", "no active transaction for (lsid, txnNumber)")
			return nil, doc, err
		}
		if entry.aborting {
			doneCh := ensureAbortDoneLocked(entry)
			mgr.mu.Unlock()
			abortMongoTxnEntries(expired, mgr.onTxnClosed)
			select {
			case <-doneCh:
			case <-ctx.Done():
				doc, err := commandError(mongoTxnCodeInternalError, "InternalError", ctx.Err().Error())
				return nil, doc, err
			}
			doc, err := mongoTransientTxnError(mongoTxnCodeNoSuchTransaction, "NoSuchTransaction", "no active transaction for (lsid, txnNumber)")
			return nil, doc, err
		}
		entry.lastActivity = now
		mgr.mu.Unlock()
		abortMongoTxnEntries(expired, mgr.onTxnClosed)
		return entry, nil, nil
	}
}

func (s *Server) commitTransactionResponse(ctx context.Context, command wire.Document, cursorOwner int64) (wire.Document, error) {
	useMultiShard := s.clusterMultiShardTxnSupported()
	if s.clusterSubmitterConfigured() && !useMultiShard {
		if _, supported, _ := s.clusterSingleOwnerStatus(ctx); !supported {
			return commandError(commandCodeBadValue, "BadValue", "Mongo gateway cluster commitTransaction is not supported")
		}
	}
	if !useMultiShard && s.Collections == nil {
		return commandError(commandCodeBadValue, "BadValue", "Mongo gateway collection manager is not configured")
	}
	principal, errDoc, err, ok := s.txnPrincipalForOwner(cursorOwner)
	if !ok {
		return errDoc, err
	}
	hdr, err := parseMongoTxnHeader(command, "commitTransaction")
	if err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	if hdr.startTransaction {
		return commandError(commandCodeBadValue, "BadValue", "commitTransaction cannot specify startTransaction")
	}
	hdr.key.principal = principal

	mgr := s.txnManagerForServer()
	now := time.Now().UnixNano()

	mgr.mu.Lock()
	expired := mgr.sweepLocked(now)
	entry, active := mgr.active[hdr.key]
	if !active {
		out, done := mgr.lookupOutcomeLocked(hdr.key)
		mgr.mu.Unlock()
		abortMongoTxnEntries(expired, mgr.onTxnClosed)
		if done {
			switch out.kind {
			case mongoTxnOutcomeCommitted:
				if len(out.reply) > 0 {
					return cloneTxnReply(out.reply), nil
				}
				return mongoTxnOKReply, nil
			case mongoTxnOutcomeAmbiguous:
				if out.multiShardRetry != nil && out.multiShardRetry.canRetryCommit() {
					if provider, ok := s.ClusterSubmitter.(ClusterMultiShardTxnProvider); ok {
						if retryErr := redriveMultiShardPhase2Commit(ctx, provider, out.multiShardRetry); retryErr == nil {
							okDoc, okErr := marshalDocument(bson.D{{Key: "ok", Value: 1.0}})
							if okErr != nil {
								return nil, okErr
							}
							mgr.mu.Lock()
							mgr.recordCompletedWithRetryLocked(hdr.key, mongoTxnOutcomeCommitted, okDoc, nil, time.Now().UnixNano())
							mgr.mu.Unlock()
							return okDoc, nil
						} else {
							return mongoUnknownCommitResultError(mongoTxnCodeInternalError, "InternalError", retryErr.Error())
						}
					}
				}
				if len(out.reply) > 0 {
					return append(wire.Document(nil), out.reply...), nil
				}
				return mongoUnknownCommitResultError(mongoTxnCodeInternalError, "InternalError", "transaction commit outcome is ambiguous")
			}
		}
		if s.clusterSubmitterConfigured() && !useMultiShard {
			if _, errDoc, err, ok := s.authorizeClusterTransaction(ctx, "commitTransaction", true); !ok {
				return errDoc, err
			}
		}
		return mongoTransientTxnError(mongoTxnCodeNoSuchTransaction, "NoSuchTransaction", "no active transaction to commit")
	}
	if entry.committing {
		doneCh := ensureCommitDoneLocked(entry)
		mgr.mu.Unlock()
		abortMongoTxnEntries(expired, mgr.onTxnClosed)
		select {
		case <-doneCh:
		case <-ctx.Done():
			return commandError(mongoTxnCodeInternalError, "InternalError", ctx.Err().Error())
		}
		if entry.commitErr != nil {
			return nil, entry.commitErr
		}
		if len(entry.commitReply) > 0 {
			return append(wire.Document(nil), entry.commitReply...), nil
		}
		return mongoTransientTxnError(mongoTxnCodeNoSuchTransaction, "NoSuchTransaction", "no active transaction to commit")
	}
	if entry.aborting {
		doneCh := ensureAbortDoneLocked(entry)
		mgr.mu.Unlock()
		abortMongoTxnEntries(expired, mgr.onTxnClosed)
		select {
		case <-doneCh:
		case <-ctx.Done():
			return commandError(mongoTxnCodeInternalError, "InternalError", ctx.Err().Error())
		}
		return mongoTransientTxnError(mongoTxnCodeNoSuchTransaction, "NoSuchTransaction", "no active transaction to commit")
	}
	entry.committing = true
	beforeCommit := mgr.onBeforeCommit
	onCommit := mgr.onCommit
	mgr.mu.Unlock()
	abortMongoTxnEntries(expired, mgr.onTxnClosed)

	var (
		reply       wire.Document
		replyErr    error
		outcomeKind = mongoTxnOutcomeAborted
		storedReply wire.Document
		storedRetry *multiShard2PCState
	)
	defer func() {
		s.closeTransactionCursors(hdr.key)
		mgr.mu.Lock()
		entry.commitKind = outcomeKind
		if len(reply) > 0 {
			entry.commitReply = cloneTxnReply(reply)
		}
		entry.commitErr = replyErr
		mgr.recordCompletedWithRetryLocked(hdr.key, outcomeKind, storedReply, storedRetry, time.Now().UnixNano())
		mgr.deleteActiveLocked(hdr.key)
		if entry.commitDone != nil {
			close(entry.commitDone)
		}
		mgr.mu.Unlock()
	}()

	entry.mu.Lock()
	if entry.closed || (!entry.multiShard && entry.tx == nil) {
		entry.mu.Unlock()
		reply, replyErr = mongoTransientTxnError(mongoTxnCodeNoSuchTransaction, "NoSuchTransaction", "transaction already closed")
		return reply, replyErr
	}
	if entry.multiShard {
		staged := append([]stagedMultiShardWrite(nil), entry.multiShardWrites...)
		entry.closed = true
		entry.mu.Unlock()

		provider, ok := s.ClusterSubmitter.(ClusterMultiShardTxnProvider)
		if !ok {
			reply, replyErr = commandError(commandCodeBadValue, "BadValue", "Mongo gateway cluster commitTransaction is not supported")
			return reply, replyErr
		}
		if beforeCommit != nil {
			beforeCommit(hdr.key)
		}
		res := executeMultiShard2PC(ctx, provider, formatClusterTxnID(hdr.key), staged)
		if res.err != nil {
			if res.ambiguous {
				outcomeKind = mongoTxnOutcomeAmbiguous
				reply, replyErr = mapMultiShard2PCError(res)
				storedReply = reply
				if res.state != nil && res.state.canRetryCommit() {
					storedRetry = res.state
				}
				return reply, replyErr
			}
			if res.state != nil && res.state.canRetryAbort() {
				storedRetry = res.state
			}
			reply, replyErr = mapMultiShard2PCError(res)
			return reply, replyErr
		}
		outcomeKind = mongoTxnOutcomeCommitted
		reply, replyErr = marshalDocument(bson.D{{Key: "ok", Value: 1.0}})
		if replyErr != nil {
			return nil, replyErr
		}
		storedReply = reply
		return reply, nil
	}
	if beforeCommit != nil {
		beforeCommit(hdr.key)
	}
	var commitErr error
	if s.clusterSubmitterConfigured() {
		ownerStatus, errDoc, err, ok := s.authorizeClusterTransaction(ctx, "commitTransaction", true)
		if !ok {
			if !entry.closed && entry.tx != nil {
				_ = entry.tx.Abort()
				entry.closed = true
			}
			entry.mu.Unlock()
			reply, replyErr = errDoc, err
			return reply, replyErr
		}
		groupID := entry.clusterGroupID
		if groupID == "" {
			groupID = ownerStatus.GroupID
		}
		if groupID == "" || groupID != ownerStatus.GroupID {
			if !entry.closed && entry.tx != nil {
				_ = entry.tx.Abort()
				entry.closed = true
			}
			entry.mu.Unlock()
			reply, replyErr = mongoTransientTxnError(
				mongoTxnCodeTransactionCoordinatorSteppedDown,
				"TransactionCoordinatorSteppedDown",
				fmt.Sprintf("Mongo gateway cluster commitTransaction: transaction group %q does not match local owner %q", groupID, ownerStatus.GroupID),
			)
			return reply, replyErr
		}
		expectedTerm := ownerStatus.Term
		if entry.clusterTerm != 0 {
			if ownerStatus.Term != 0 && ownerStatus.Term != entry.clusterTerm {
				if !entry.closed && entry.tx != nil {
					_ = entry.tx.Abort()
					entry.closed = true
				}
				entry.mu.Unlock()
				reply, replyErr = mongoTransientTxnError(
					mongoTxnCodeTransactionCoordinatorSteppedDown,
					"TransactionCoordinatorSteppedDown",
					fmt.Sprintf("Mongo gateway cluster commitTransaction: leader term changed from %d to %d", entry.clusterTerm, ownerStatus.Term),
				)
				return reply, replyErr
			}
			expectedTerm = entry.clusterTerm
		}
		provider, ok := s.ClusterSubmitter.(ClusterSingleOwnerProvider)
		if !ok {
			if !entry.closed && entry.tx != nil {
				_ = entry.tx.Abort()
				entry.closed = true
			}
			entry.mu.Unlock()
			reply, replyErr = commandError(commandCodeBadValue, "BadValue", "Mongo gateway cluster commitTransaction is not supported")
			return reply, replyErr
		}
		commitErr = provider.SubmitReplicatedTransaction(ctx, groupID, expectedTerm, entry.tx, entry.clusterWrites)
		if commitErr != nil {
			_ = entry.tx.Abort()
		}
	} else if onCommit != nil {
		commitErr = onCommit(ctx, hdr.key, entry.tx)
	} else {
		commitErr = entry.tx.Commit(ctx)
	}
	entry.closed = true
	entry.mu.Unlock()

	if commitErr != nil {
		if backenddb.CommitPublicationAccepted(commitErr) {
			outcomeKind = mongoTxnOutcomeCommitted
			if okDoc, okErr := marshalDocument(bson.D{{Key: "ok", Value: 1.0}}); okErr == nil {
				storedReply = okDoc
			}
			reply, replyErr = mongoUnknownCommitResultError(mongoTxnCodeInternalError, "InternalError", commitErr.Error())
			return reply, replyErr
		}
		nativeCode, hasNativeCode := mongoClusterNativeErrorCodeOf(commitErr)
		if errors.Is(commitErr, collections.ErrCommitAmbiguous) || (hasNativeCode && nativeCode == iwire.ErrCommitAmbiguous) {
			outcomeKind = mongoTxnOutcomeAmbiguous
			reply, replyErr = mongoUnknownCommitResultError(mongoTxnCodeInternalError, "InternalError", commitErr.Error())
			storedReply = reply
			return reply, replyErr
		}
		if errors.Is(commitErr, ErrClusterTxnSteppedDown) {
			reply, replyErr = mongoTransientTxnError(mongoTxnCodeTransactionCoordinatorSteppedDown, "TransactionCoordinatorSteppedDown", commitErr.Error())
			return reply, replyErr
		}
		if hasNativeCode && nativeCode == iwire.ErrReadOnly {
			reply, replyErr = mongoTransientTxnError(mongoTxnCodeTransactionCoordinatorSteppedDown, "TransactionCoordinatorSteppedDown", commitErr.Error())
			return reply, replyErr
		}
		if errors.Is(commitErr, collections.ErrTxnConflict) {
			reply, replyErr = mongoTransientTxnError(mongoTxnCodeWriteConflict, "WriteConflict", "WriteConflict error: this operation conflicted with another operation")
			return reply, replyErr
		}
		if errors.Is(commitErr, collections.ErrUniqueIndexConflict) || errors.Is(commitErr, collections.ErrDocumentExists) {
			reply, replyErr = commandError(mongoTxnCodeDuplicateKey, "DuplicateKey", commitErr.Error())
			return reply, replyErr
		}
		reply, replyErr = commandError(mongoTxnCodeInternalError, "InternalError", commitErr.Error())
		return reply, replyErr
	}

	outcomeKind = mongoTxnOutcomeCommitted
	reply = mongoTxnOKReply
	storedReply = mongoTxnOKReply
	return reply, nil
}

func (s *Server) abortCompletedOutcomeResponse(ctx context.Context, mgr *mongoTxnManager, key mongoTxnKey, out mongoTxnOutcome) (wire.Document, error) {
	switch out.kind {
	case mongoTxnOutcomeAborted:
		if out.multiShardRetry != nil && out.multiShardRetry.canRetryAbort() {
			provider, ok := s.ClusterSubmitter.(ClusterMultiShardTxnProvider)
			if !ok {
				return mongoTransientTxnError(mongoTxnCodeInternalError, "InternalError", "cluster multi-shard abort recovery provider is unavailable")
			}
			if retryErr := redriveMultiShardAbortCleanup(ctx, provider, out.multiShardRetry); retryErr != nil {
				return mongoTransientTxnError(mongoTxnCodeInternalError, "InternalError", retryErr.Error())
			}
			okDoc, okErr := marshalDocument(bson.D{{Key: "ok", Value: 1.0}})
			if okErr != nil {
				return nil, okErr
			}
			mgr.mu.Lock()
			mgr.recordCompletedWithRetryLocked(key, mongoTxnOutcomeAborted, okDoc, nil, time.Now().UnixNano())
			mgr.mu.Unlock()
			return okDoc, nil
		}
		if len(out.reply) > 0 {
			return append(wire.Document(nil), out.reply...), nil
		}
		return marshalDocument(bson.D{{Key: "ok", Value: 1.0}})
	case mongoTxnOutcomeAmbiguous:
		if len(out.reply) > 0 {
			return append(wire.Document(nil), out.reply...), nil
		}
		return mongoUnknownCommitResultError(mongoTxnCodeInternalError, "InternalError", "transaction commit outcome is ambiguous")
	default:
		return commandError(mongoTxnCodeTransactionCommitted, "TransactionCommitted", "cannot abort already committed transaction")
	}
}

func (s *Server) abortTransactionResponse(ctx context.Context, command wire.Document, cursorOwner int64) (wire.Document, error) {
	useMultiShard := s.clusterMultiShardTxnSupported()
	if s.clusterSubmitterConfigured() && !useMultiShard {
		if _, supported, _ := s.clusterSingleOwnerStatus(ctx); !supported {
			return commandError(commandCodeBadValue, "BadValue", "Mongo gateway cluster abortTransaction is not supported")
		}
	}
	if !useMultiShard && s.Collections == nil {
		return commandError(commandCodeBadValue, "BadValue", "Mongo gateway collection manager is not configured")
	}
	principal, errDoc, err, ok := s.txnPrincipalForOwner(cursorOwner)
	if !ok {
		return errDoc, err
	}
	hdr, err := parseMongoTxnHeader(command, "abortTransaction")
	if err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	if hdr.startTransaction {
		return commandError(commandCodeBadValue, "BadValue", "abortTransaction cannot specify startTransaction")
	}
	hdr.key.principal = principal

	mgr := s.txnManagerForServer()
	now := time.Now().UnixNano()

	mgr.mu.Lock()
	expired := mgr.sweepLocked(now)
	entry, active := mgr.active[hdr.key]
	if !active {
		out, done := mgr.lookupOutcomeLocked(hdr.key)
		mgr.mu.Unlock()
		abortMongoTxnEntries(expired, mgr.onTxnClosed)
		if done {
			return s.abortCompletedOutcomeResponse(ctx, mgr, hdr.key, out)
		}
		return mongoTransientTxnError(mongoTxnCodeNoSuchTransaction, "NoSuchTransaction", "no active transaction to abort")
	}
	if entry.committing {
		doneCh := ensureCommitDoneLocked(entry)
		mgr.mu.Unlock()
		abortMongoTxnEntries(expired, mgr.onTxnClosed)
		select {
		case <-doneCh:
		case <-ctx.Done():
			return commandError(mongoTxnCodeInternalError, "InternalError", ctx.Err().Error())
		}
		mgr.mu.Lock()
		out, done := mgr.lookupOutcomeLocked(hdr.key)
		mgr.mu.Unlock()
		if done {
			return s.abortCompletedOutcomeResponse(ctx, mgr, hdr.key, out)
		}
		switch entry.commitKind {
		case mongoTxnOutcomeCommitted:
			return commandError(mongoTxnCodeTransactionCommitted, "TransactionCommitted", "cannot abort already committed transaction")
		case mongoTxnOutcomeAmbiguous:
			if len(entry.commitReply) > 0 {
				return append(wire.Document(nil), entry.commitReply...), nil
			}
			return mongoUnknownCommitResultError(mongoTxnCodeInternalError, "InternalError", "transaction commit outcome is ambiguous")
		default:
			return marshalDocument(bson.D{{Key: "ok", Value: 1.0}})
		}
	}
	if entry.aborting {
		doneCh := ensureAbortDoneLocked(entry)
		mgr.mu.Unlock()
		abortMongoTxnEntries(expired, mgr.onTxnClosed)
		select {
		case <-doneCh:
		case <-ctx.Done():
			return commandError(mongoTxnCodeInternalError, "InternalError", ctx.Err().Error())
		}
		if entry.abortErr != nil {
			return nil, entry.abortErr
		}
		if len(entry.abortReply) > 0 {
			return append(wire.Document(nil), entry.abortReply...), nil
		}
		return marshalDocument(bson.D{{Key: "ok", Value: 1.0}})
	}
	entry.aborting = true
	beforeAbort := mgr.onBeforeAbort
	mgr.mu.Unlock()
	abortMongoTxnEntries(expired, mgr.onTxnClosed)

	var (
		reply    wire.Document
		replyErr error
	)
	defer func() {
		mgr.mu.Lock()
		if len(reply) > 0 {
			entry.abortReply = cloneTxnReply(reply)
		}
		entry.abortErr = replyErr
		mgr.recordCompletedLocked(hdr.key, mongoTxnOutcomeAborted, reply, time.Now().UnixNano())
		mgr.deleteActiveLocked(hdr.key)
		if entry.abortDone != nil {
			close(entry.abortDone)
		}
		mgr.mu.Unlock()
	}()

	if beforeAbort != nil {
		beforeAbort(hdr.key)
	}
	entry.mu.Lock()
	if !entry.closed && entry.tx != nil {
		_ = entry.tx.Abort()
		entry.closed = true
	}
	entry.mu.Unlock()
	s.closeTransactionCursors(hdr.key)

	reply = mongoTxnOKReply
	return reply, nil
}

func (s *Server) dispatchTransactionalCommand(ctx context.Context, name string, command wire.Document, sequences []wire.DocumentSequence, cursorOwner int64) (wire.Document, error) {
	useMultiShard := s.clusterMultiShardTxnSupported()
	var ownerStatus ClusterSingleOwnerStatus
	if !useMultiShard {
		var (
			errDoc wire.Document
			err    error
			ok     bool
		)
		ownerStatus, errDoc, err, ok = s.authorizeClusterTransaction(ctx, name, false)
		if !ok {
			return errDoc, err
		}
	}
	if doc, rejected, err := rejectUnsupportedReadConcern(command); rejected {
		return doc, err
	}
	principal, errDoc, err, ok := s.txnPrincipalForOwner(cursorOwner)
	if !ok {
		return errDoc, err
	}
	hdr, err := parseMongoTxnHeader(command, name)
	if err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	if name == "getMore" && hdr.startTransaction {
		return commandError(commandCodeBadValue, "BadValue", "getMore cannot specify startTransaction")
	}
	hdr.key.principal = principal
	entry, errDoc, err := s.acquireTxnForCommand(ctx, hdr)
	if err != nil || errDoc != nil {
		return errDoc, err
	}

	var closeTxnCursors bool
	defer func() {
		if closeTxnCursors {
			s.closeTransactionCursors(hdr.key)
		}
	}()

	entry.mu.Lock()
	defer entry.mu.Unlock()
	if entry.closed || (!entry.multiShard && entry.tx == nil) {
		return mongoTransientTxnError(mongoTxnCodeNoSuchTransaction, "NoSuchTransaction", "transaction is no longer active")
	}
	abortActiveTxn := func() {
		if !entry.closed && entry.tx != nil {
			_ = entry.tx.Abort()
			entry.closed = true
		} else if !entry.closed {
			entry.closed = true
		}
		mgr := s.txnManagerForServer()
		mgr.mu.Lock()
		if mgr.active[hdr.key] == entry && !entry.committing && !entry.aborting {
			mgr.deleteActiveLocked(hdr.key)
			mgr.recordCompletedLocked(hdr.key, mongoTxnOutcomeAborted, nil, time.Now().UnixNano())
		}
		mgr.mu.Unlock()
		closeTxnCursors = true
	}
	if entry.multiShard {
		if name == "getMore" {
			return s.getMoreResponseForTxn(command, cursorOwner, true, hdr.key)
		}
		provider, ok := s.ClusterSubmitter.(ClusterMultiShardTxnProvider)
		if !ok {
			return commandError(commandCodeBadValue, "BadValue", "Mongo gateway cluster "+name+" is not supported")
		}
		resp, stageErr := s.stageMultiShardTxnCommand(ctx, provider, entry, hdr.key, cursorOwner, name, command, sequences)
		if stageErr != nil || !mongoCommandResponseOK(resp) || mongoCommandHasWriteErrors(resp) {
			abortActiveTxn()
		}
		return resp, stageErr
	}
	var recordEntry *mongoActiveTxn
	if s.clusterSubmitterConfigured() {
		if entry.clusterTerm == 0 {
			entry.clusterTerm = ownerStatus.Term
		} else if ownerStatus.Term != 0 && entry.clusterTerm != ownerStatus.Term {
			return mongoTransientTxnError(
				commandCodeNotWritablePrimary,
				"NotWritablePrimary",
				fmt.Sprintf("Mongo gateway cluster %s: leader term changed from %d to %d", name, entry.clusterTerm, ownerStatus.Term),
			)
		}
		if routeDoc, routeErr, routeOK := s.verifyClusterTransactionRoute(ctx, entry, ownerStatus, name, command); !routeOK {
			return routeDoc, routeErr
		}
		recordEntry = entry
	}

	switch name {
	case "find":
		return s.txnFindResponse(entry.tx, hdr.key, command, cursorOwner)
	case "count":
		return s.txnCountResponse(entry.tx, command)
	case "getMore":
		return s.getMoreResponseForTxn(command, cursorOwner, true, hdr.key)
	case "insert":
		resp, aborted, err := s.txnInsertResponse(entry.tx, recordEntry, command, sequences)
		if aborted || err != nil || !mongoCommandResponseOK(resp) || mongoCommandHasWriteErrors(resp) {
			abortActiveTxn()
		}
		return resp, err
	case "update":
		resp, err := s.txnUpdateResponse(entry.tx, recordEntry, command, sequences)
		if err != nil || !mongoCommandResponseOK(resp) || mongoCommandHasWriteErrors(resp) {
			abortActiveTxn()
		}
		return resp, err
	case "delete":
		resp, err := s.txnDeleteResponse(entry.tx, recordEntry, command, sequences)
		if err != nil || !mongoCommandResponseOK(resp) || mongoCommandHasWriteErrors(resp) {
			abortActiveTxn()
		}
		return resp, err
	case "findAndModify":
		resp, err := s.txnFindAndModifyResponse(entry.tx, recordEntry, command)
		if err != nil || !mongoCommandResponseOK(resp) || mongoCommandHasWriteErrors(resp) {
			abortActiveTxn()
		}
		return resp, err
	case "aggregate":
		return s.txnAggregateResponse(entry.tx, hdr.key, command, cursorOwner)
	default:
		return commandError(commandCodeBadValue, "BadValue", "Mongo gateway "+name+" does not support transactions")
	}
}

func mongoCommandHasWriteErrors(response wire.Document) bool {
	if len(response) == 0 {
		return false
	}
	arr, ok := bson.Raw(response).Lookup("writeErrors").ArrayOK()
	if !ok {
		return false
	}
	vals, err := arr.Values()
	return err == nil && len(vals) > 0
}

func txnMetaDocFormat(meta collections.CollectionMeta) collections.DocumentFormat {
	if meta.Options.DocumentFormat == "" {
		return collections.DocumentFormatJSON
	}
	return meta.Options.DocumentFormat
}

func txnCollectionDocFormat(col *collections.Collection) collections.DocumentFormat {
	if col == nil {
		return collections.DocumentFormatJSON
	}
	return txnMetaDocFormat(col.Meta())
}

func txnWriteCommandError(err error) (wire.Document, error) {
	if errors.Is(err, collections.ErrDocumentExists) || errors.Is(err, collections.ErrUniqueIndexConflict) {
		return commandError(mongoTxnCodeDuplicateKey, "DuplicateKey", err.Error())
	}
	return commandError(mongoTxnCodeInternalError, "InternalError", err.Error())
}

func (s *Server) txnScanCollectionDocs(tx *collections.Transaction, colName string) ([]struct {
	id  []byte
	doc wire.Document
}, collections.DocumentFormat, *collections.Collection, error) {
	col, err := s.openCollectionCached(colName)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			return nil, collections.DocumentFormatJSON, nil, nil
		}
		return nil, "", nil, err
	}
	meta, err := tx.Meta(colName)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			return nil, txnCollectionDocFormat(col), col, nil
		}
		return nil, "", nil, err
	}
	format := txnMetaDocFormat(meta)
	decoder, err := newFindDocumentDecoder(col, format)
	if err != nil {
		return nil, format, col, err
	}
	defer func() {
		_ = decoder.Close()
	}()
	var out []struct {
		id  []byte
		doc wire.Document
	}
	limit := s.maxFindScanDocuments()
	truncated, err := tx.Scan(colName, limit, func(rec collections.DocumentRecord) (bool, error) {
		raw, err := decoder.decode(rec.Document)
		if err != nil {
			return false, err
		}
		out = append(out, struct {
			id  []byte
			doc wire.Document
		}{
			id:  rec.ID,
			doc: raw,
		})
		return true, nil
	})
	if err != nil {
		return nil, format, col, err
	}
	if truncated {
		return nil, format, col, fmt.Errorf("Mongo gateway transaction scan requires a bounded scan and exceeded %d documents", limit)
	}
	return out, format, col, nil
}

func (s *Server) txnGetCollectionDoc(tx *collections.Transaction, colName string, docID []byte) ([]struct {
	id  []byte
	doc wire.Document
}, collections.DocumentFormat, *collections.Collection, error) {
	col, err := s.openCollectionCached(colName)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			return nil, collections.DocumentFormatJSON, nil, nil
		}
		return nil, "", nil, err
	}
	meta, err := tx.Meta(colName)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			return nil, txnCollectionDocFormat(col), col, nil
		}
		return nil, "", nil, err
	}
	format := txnMetaDocFormat(meta)
	rawDoc, found, err := tx.GetInto(colName, docID, nil)
	if err != nil {
		return nil, format, col, err
	}
	if !found {
		return nil, format, col, nil
	}
	decoder, err := newFindDocumentDecoder(col, format)
	if err != nil {
		return nil, format, col, err
	}
	defer func() {
		_ = decoder.Close()
	}()
	decoded, err := decoder.decode(rawDoc)
	if err != nil {
		return nil, format, col, err
	}
	return []struct {
		id  []byte
		doc wire.Document
	}{{
		id:  append([]byte(nil), docID...),
		doc: decoded,
	}}, format, col, nil
}

func (s *Server) txnFindResponse(tx *collections.Transaction, txnKey mongoTxnKey, command wire.Document, cursorOwner int64) (wire.Document, error) {
	collection, err := commandString(command, "find")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	db, err := commandString(command, "$db")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	colName, err := gatewayCollectionName(db, collection)
	if err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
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
	if code, codeName, msg, failed := s.validateTxnFindHint(tx, colName, plan.hint); failed {
		return commandError(code, codeName, msg)
	}

	var rows []struct {
		id  []byte
		doc wire.Document
	}
	if exactID, ok := planExactIDKey(plan); ok {
		rows, _, _, err = s.txnGetCollectionDoc(tx, colName, exactID)
	} else {
		rows, _, _, err = s.txnScanCollectionDocs(tx, colName)
	}
	if err != nil {
		return commandError(mongoTxnCodeInternalError, "InternalError", err.Error())
	}

	var matched []wire.Document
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
}

func isPrimaryIDFindHint(hint findHint) bool {
	if !hint.present {
		return false
	}
	if hint.name != "" {
		return hint.name == "_id_"
	}
	return len(hint.components) == 1 &&
		hint.components[0].Field == "_id" &&
		hint.components[0].Direction == collections.IndexDirectionAscending
}

func (s *Server) validateTxnFindHint(tx *collections.Transaction, colName string, hint findHint) (int32, string, string, bool) {
	if !hint.present {
		return 0, "", "", false
	}
	if _, err := s.openCollectionCached(colName); err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			return commandCodeBadValue, "BadValue", "Mongo gateway find hint does not name an existing index", true
		}
		return mongoTxnCodeInternalError, "InternalError", err.Error(), true
	}
	meta, err := tx.Meta(colName)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			return commandCodeBadValue, "BadValue", "Mongo gateway find hint does not name an existing index", true
		}
		return mongoTxnCodeInternalError, "InternalError", err.Error(), true
	}
	if isPrimaryIDFindHint(hint) {
		return 0, "", "", false
	}
	for _, idx := range meta.Indexes {
		if findHintMatchesIndex(hint, idx) {
			return commandCodeBadValue, "BadValue", "Mongo gateway secondary index hints are not supported inside transactions", true
		}
	}
	return commandCodeBadValue, "BadValue", "Mongo gateway find hint does not name an existing index", true
}

var errClusterTxnImplicitCollectionCreate = errors.New("implicit collection creation is not supported inside cluster transactions")

func txnOpenCollectionCommandError(err error) (wire.Document, error) {
	if errors.Is(err, errClusterTxnImplicitCollectionCreate) {
		return commandError(commandCodeNamespaceNotFound, "NamespaceNotFound", err.Error())
	}
	return commandError(mongoTxnCodeInternalError, "InternalError", err.Error())
}

func (s *Server) txnOpenOrCreateCollection(colName string) (*collections.Collection, error) {
	col, err := s.openCollectionCached(colName)
	if err == nil && col != nil {
		return col, nil
	}
	if err != nil && !errors.Is(err, collections.ErrCollectionNotFound) {
		return nil, err
	}
	if s.clusterSubmitterConfigured() {
		return nil, fmt.Errorf("%w: %s", errClusterTxnImplicitCollectionCreate, colName)
	}
	col, release, err := s.openOrCreateCollectionForFirstWrite(colName)
	if release != nil {
		release()
	}
	return col, err
}

func (s *Server) txnInsertResponse(tx *collections.Transaction, recordEntry *mongoActiveTxn, command wire.Document, sequences []wire.DocumentSequence) (wire.Document, bool, error) {
	collection, err := commandString(command, "insert")
	if err != nil {
		doc, err := commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
		return doc, false, err
	}
	db, err := commandString(command, "$db")
	if err != nil {
		doc, err := commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
		return doc, false, err
	}
	colName, err := gatewayCollectionName(db, collection)
	if err != nil {
		doc, err := commandError(commandCodeBadValue, "BadValue", err.Error())
		return doc, false, err
	}
	docs, err := commandDocuments(command, sequences, "documents")
	if err != nil {
		doc, err := commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
		return doc, false, err
	}
	ordered := true
	if ov := bson.Raw(command).Lookup("ordered"); !ov.IsZero() {
		v, ok := ov.BooleanOK()
		if !ok {
			doc, err := commandError(commandCodeFailedToParse, "FailedToParse", `Mongo command field "ordered" must be a boolean`)
			return doc, false, err
		}
		ordered = v
	}

	col, err := s.txnOpenOrCreateCollection(colName)
	if err != nil {
		doc, err := txnOpenCollectionCommandError(err)
		return doc, false, err
	}
	format := txnCollectionDocFormat(col)

	var inserted int32
	var writeErrors bson.A
	for i, doc := range docs {
		id, payload, err := prepareInsertDocument(doc, format)
		if err != nil {
			doc, err := commandError(commandCodeBadValue, "BadValue", err.Error())
			return doc, false, err
		}
		if _, err := tx.Insert(colName, id, payload); err != nil {
			if errors.Is(err, collections.ErrDocumentExists) || errors.Is(err, collections.ErrUniqueIndexConflict) {
				writeErrors = append(writeErrors, bson.D{
					{Key: "index", Value: int32(i)},
					{Key: "code", Value: mongoTxnCodeDuplicateKey},
					{Key: "errmsg", Value: err.Error()},
				})
				if ordered {
					break
				}
				continue
			}
			doc, err := commandError(mongoTxnCodeInternalError, "InternalError", err.Error())
			return doc, false, err
		}
		recordEntry.recordClusterPut(colName, id, payload)
		inserted++
	}

	resp := bson.D{
		{Key: "n", Value: inserted},
		{Key: "ok", Value: 1.0},
	}
	if len(writeErrors) > 0 {
		resp = append(resp, bson.E{Key: "writeErrors", Value: writeErrors})
	}
	doc, err := marshalDocument(resp)
	return doc, len(writeErrors) > 0, err
}

func (s *Server) txnUpdateResponse(tx *collections.Transaction, recordEntry *mongoActiveTxn, command wire.Document, sequences []wire.DocumentSequence) (wire.Document, error) {
	collection, err := commandString(command, "update")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	db, err := commandString(command, "$db")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	colName, err := gatewayCollectionName(db, collection)
	if err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	rawUpdates, err := commandDocuments(command, sequences, "updates")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}

	var matchedTotal, modifiedTotal int32
	var upserted []mongoUpdateUpserted
	var getBuf [256]byte

	col, openErr := s.openCollectionCached(colName)
	if openErr != nil && !errors.Is(openErr, collections.ErrCollectionNotFound) {
		return commandError(mongoTxnCodeInternalError, "InternalError", openErr.Error())
	}

	for i, rawUpdate := range rawUpdates {
		item, err := parseMongoUpdateItem(i, rawUpdate)
		if err != nil {
			return mongoUpdateParseCommandError(err)
		}

		if col == nil {
			if !item.upsert {
				continue
			}
			col, err = s.txnOpenOrCreateCollection(colName)
			if err != nil {
				return txnOpenCollectionCommandError(err)
			}
		}

		format := txnCollectionDocFormat(col)

		if item.exactID && len(item.key) > 0 {
			stored, found, err := tx.GetInto(colName, item.key, getBuf[:0])
			if err != nil && !errors.Is(err, collections.ErrCollectionNotFound) {
				return commandError(mongoTxnCodeInternalError, "InternalError", err.Error())
			}
			if found {
				matchedTotal++
				mat, matErr := storedDocumentMaterializerForCollection(col)
				if matErr != nil {
					return commandError(mongoTxnCodeInternalError, "InternalError", matErr.Error())
				}
				replacement, changed, err := applyMongoUpdateToStoredDocument(col, mat, item, stored)
				_ = mat.Close()
				if err != nil {
					return commandError(commandCodeBadValue, "BadValue", err.Error())
				}
				if changed {
					if err := stageTxnMongoMutation(tx, recordEntry, colName, item.key, replacement, len(item.mutation.replace) > 0); err != nil {
						return txnWriteCommandError(err)
					}
					modifiedTotal++
				}
				continue
			}
			if item.upsert {
				upsertDoc, err := mongoUpsertDocument(item)
				if err != nil {
					return commandError(commandCodeBadValue, "BadValue", err.Error())
				}
				id, payload, err := prepareInsertDocument(upsertDoc, format)
				if err != nil {
					return commandError(commandCodeBadValue, "BadValue", err.Error())
				}
				if _, err := tx.Insert(colName, id, payload); err != nil {
					return txnWriteCommandError(err)
				}
				recordEntry.recordClusterPut(colName, id, payload)
				matchedTotal++
				upserted = append(upserted, mongoUpdateUpserted{
					index: i,
					id:    bson.Raw(upsertDoc).Lookup("_id"),
				})
			}
			continue
		}

		// Filter-based update over transaction view.
		rows, _, _, err := s.txnScanCollectionDocs(tx, colName)
		if err != nil {
			return commandError(mongoTxnCodeInternalError, "InternalError", err.Error())
		}
		itemMatched := false
		for _, row := range rows {
			ok, err := documentMatchesPlan(row.doc, item.plan)
			if err != nil {
				return commandError(commandCodeBadValue, "BadValue", err.Error())
			}
			if ok && len(item.elemMatchPreds) > 0 {
				ok, err = documentMatchesPositionalElemMatch(row.doc, item.elemMatchPreds)
				if err != nil {
					return commandError(commandCodeBadValue, "BadValue", err.Error())
				}
			}
			if !ok {
				continue
			}
			itemMatched = true
			matchedTotal++
			stored, found, err := tx.GetInto(colName, row.id, nil)
			if err != nil {
				return commandError(mongoTxnCodeInternalError, "InternalError", err.Error())
			}
			if !found {
				continue
			}
			itemCopy := item
			itemCopy.key = row.id
			mat, matErr := storedDocumentMaterializerForCollection(col)
			if matErr != nil {
				return commandError(mongoTxnCodeInternalError, "InternalError", matErr.Error())
			}
			replacement, changed, err := applyMongoUpdateToStoredDocument(col, mat, itemCopy, stored)
			_ = mat.Close()
			if err != nil {
				return commandError(commandCodeBadValue, "BadValue", err.Error())
			}
			if changed {
				if err := stageTxnMongoMutation(tx, recordEntry, colName, row.id, replacement, len(itemCopy.mutation.replace) > 0); err != nil {
					return txnWriteCommandError(err)
				}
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
			id, payload, err := prepareInsertDocument(upsertDoc, format)
			if err != nil {
				return commandError(commandCodeBadValue, "BadValue", err.Error())
			}
			if _, err := tx.Insert(colName, id, payload); err != nil {
				return txnWriteCommandError(err)
			}
			recordEntry.recordClusterPut(colName, id, payload)
			matchedTotal++
			upserted = append(upserted, mongoUpdateUpserted{
				index: i,
				id:    bson.Raw(upsertDoc).Lookup("_id"),
			})
		}
	}

	if len(upserted) > 0 {
		return marshalUpdateResponse(matchedTotal, modifiedTotal, upserted)
	}
	return marshalUpdateResponse(matchedTotal, modifiedTotal)
}

func (s *Server) txnDeleteResponse(tx *collections.Transaction, recordEntry *mongoActiveTxn, command wire.Document, sequences []wire.DocumentSequence) (wire.Document, error) {
	collection, err := commandString(command, "delete")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	db, err := commandString(command, "$db")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	colName, err := gatewayCollectionName(db, collection)
	if err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	rawDeletes, err := commandDocuments(command, sequences, "deletes")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}

	var deletedTotal int32
	for i, rawDel := range rawDeletes {
		item, err := parseMongoDeleteItem(i, rawDel)
		if err != nil {
			return commandError(commandCodeBadValue, "BadValue", err.Error())
		}
		if item.exactID && len(item.key) > 0 {
			deleted, err := tx.Delete(colName, item.key)
			if err != nil && !errors.Is(err, collections.ErrCollectionNotFound) {
				return commandError(mongoTxnCodeInternalError, "InternalError", err.Error())
			}
			if deleted {
				recordEntry.recordClusterDelete(colName, item.key)
				deletedTotal++
			}
			continue
		}
		rows, _, _, err := s.txnScanCollectionDocs(tx, colName)
		if err != nil {
			return commandError(mongoTxnCodeInternalError, "InternalError", err.Error())
		}
		for _, row := range rows {
			ok, err := documentMatchesPlan(row.doc, item.plan)
			if err != nil {
				return commandError(commandCodeBadValue, "BadValue", err.Error())
			}
			if !ok {
				continue
			}
			deleted, err := tx.Delete(colName, row.id)
			if err != nil {
				return commandError(mongoTxnCodeInternalError, "InternalError", err.Error())
			}
			if deleted {
				recordEntry.recordClusterDelete(colName, row.id)
				deletedTotal++
				if item.limit == 1 {
					break
				}
			}
		}
	}

	return marshalDocument(bson.D{
		{Key: "n", Value: deletedTotal},
		{Key: "ok", Value: 1.0},
	})
}

func (s *Server) txnFindAndModifyResponse(tx *collections.Transaction, recordEntry *mongoActiveTxn, command wire.Document) (wire.Document, error) {
	if err := validateFindAndModifyCommand(command); err != nil {
		return mongoClusterRouteCommandError(err)
	}
	collection, err := commandString(command, "findAndModify")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	db, err := commandString(command, "$db")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	colName, err := gatewayCollectionName(db, collection)
	if err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	query, err := commandOptionalDocument(command, "query")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	remove, err := optionalBoolField(command, "remove")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	sortDoc, err := commandOptionalDocument(command, "sort")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	var sortSpec findSort
	if len(sortDoc) > 0 {
		sortSpec, err = parseFindSortDocument(sortDoc)
		if err != nil {
			return commandError(commandCodeBadValue, "BadValue", err.Error())
		}
	}
	upsert, err := optionalBoolField(command, "upsert")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	newImage, err := optionalBoolField(command, "new")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	fields, err := commandOptionalDocument(command, "fields")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	projection, err := compileProjection(fields)
	if err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	var updateDoc wire.Document
	if remove {
		if !bson.Raw(command).Lookup("update").IsZero() {
			return commandError(commandCodeBadValue, "BadValue", "Mongo gateway findAndModify cannot specify both remove and update")
		}
		if upsert || newImage {
			return commandError(commandCodeBadValue, "BadValue", "Mongo gateway findAndModify remove cannot be combined with upsert or new")
		}
	} else {
		updateDoc, err = requiredDocumentField(command, "update")
		if err != nil {
			return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
		}
	}

	// Build filter plan from query.
	filterCmd, err := marshalDocument(bson.D{{Key: "filter", Value: bson.Raw(query)}})
	if err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	plan, err := parseFindPlan(filterCmd, query)
	if err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}

	var (
		rows []struct {
			id  []byte
			doc wire.Document
		}
		format collections.DocumentFormat
		col    *collections.Collection
	)
	if exactID, ok := planExactIDKey(plan); ok {
		rows, format, col, err = s.txnGetCollectionDoc(tx, colName, exactID)
	} else {
		rows, format, col, err = s.txnScanCollectionDocs(tx, colName)
	}
	if err != nil {
		return commandError(mongoTxnCodeInternalError, "InternalError", err.Error())
	}

	var matched []struct {
		id  []byte
		doc wire.Document
	}
	for _, row := range rows {
		ok, err := documentMatchesPlan(row.doc, plan)
		if err != nil {
			return commandError(commandCodeBadValue, "BadValue", err.Error())
		}
		if ok {
			matched = append(matched, row)
		}
	}
	if len(matched) > 1 && (sortSpec.field != "" || len(sortSpec.terms) > 0) {
		sort.SliceStable(matched, func(i, j int) bool {
			return compareDocumentsForFindSort(matched[i].doc, matched[j].doc, sortSpec) < 0
		})
	}

	if remove {
		if len(matched) == 0 {
			return marshalDocument(bson.D{
				{Key: "lastErrorObject", Value: bson.D{{Key: "n", Value: int32(0)}}},
				{Key: "value", Value: nil},
				{Key: "ok", Value: 1.0},
			})
		}
		target := matched[0]
		valDoc := target.doc
		if projection.mode != projectionNone {
			valDoc, err = projectDocumentWithProjection(valDoc, projection)
			if err != nil {
				return commandError(commandCodeBadValue, "BadValue", err.Error())
			}
		}
		reply, err := marshalDocument(bson.D{
			{Key: "lastErrorObject", Value: bson.D{{Key: "n", Value: int32(1)}}},
			{Key: "value", Value: bson.Raw(valDoc)},
			{Key: "ok", Value: 1.0},
		})
		if err != nil {
			return nil, err
		}
		if s.txnReplyExceedsMaxMessageLength(reply) {
			return commandError(commandCodeBadValue, "BadValue", "Mongo gateway command response exceeds maxMessageSizeBytes")
		}
		if _, err := tx.Delete(colName, target.id); err != nil {
			return commandError(mongoTxnCodeInternalError, "InternalError", err.Error())
		}
		recordEntry.recordClusterDelete(colName, target.id)
		return reply, nil
	}

	if len(query) == 0 {
		query, _ = marshalDocument(bson.D{})
	}
	itemDoc, err := marshalDocument(bson.D{
		{Key: "q", Value: bson.Raw(query)},
		{Key: "u", Value: bson.Raw(updateDoc)},
		{Key: "upsert", Value: upsert},
	})
	if err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	item, err := parseMongoUpdateItem(0, itemDoc)
	if err != nil {
		return mongoUpdateParseCommandError(err)
	}

	if len(matched) == 0 {
		if !upsert {
			return marshalDocument(bson.D{
				{Key: "lastErrorObject", Value: bson.D{{Key: "n", Value: int32(0)}, {Key: "updatedExisting", Value: false}}},
				{Key: "value", Value: nil},
				{Key: "ok", Value: 1.0},
			})
		}
		if col == nil {
			col, err = s.txnOpenOrCreateCollection(colName)
			if err != nil {
				return txnOpenCollectionCommandError(err)
			}
			format = txnCollectionDocFormat(col)
		}
		upsertDoc, err := mongoUpsertDocument(item)
		if err != nil {
			return commandError(commandCodeBadValue, "BadValue", err.Error())
		}
		id, payload, err := prepareInsertDocument(upsertDoc, format)
		if err != nil {
			return commandError(commandCodeBadValue, "BadValue", err.Error())
		}
		var val any = nil
		if newImage {
			valDoc := upsertDoc
			if projection.mode != projectionNone {
				valDoc, err = projectDocumentWithProjection(valDoc, projection)
				if err != nil {
					return commandError(commandCodeBadValue, "BadValue", err.Error())
				}
			}
			val = bson.Raw(valDoc)
		}
		reply, err := marshalDocument(bson.D{
			{Key: "lastErrorObject", Value: bson.D{
				{Key: "n", Value: int32(1)},
				{Key: "updatedExisting", Value: false},
				{Key: "upserted", Value: bson.Raw(upsertDoc).Lookup("_id")},
			}},
			{Key: "value", Value: val},
			{Key: "ok", Value: 1.0},
		})
		if err != nil {
			return nil, err
		}
		if s.txnReplyExceedsMaxMessageLength(reply) {
			return commandError(commandCodeBadValue, "BadValue", "Mongo gateway command response exceeds maxMessageSizeBytes")
		}
		if _, err := tx.Insert(colName, id, payload); err != nil {
			return txnWriteCommandError(err)
		}
		recordEntry.recordClusterPut(colName, id, payload)
		return reply, nil
	}

	target := matched[0]
	stored, found, err := tx.GetInto(colName, target.id, nil)
	if err != nil || !found {
		return commandError(mongoTxnCodeInternalError, "InternalError", "document disappeared within transaction")
	}
	item.key = target.id
	mat, matErr := storedDocumentMaterializerForCollection(col)
	if matErr != nil {
		return commandError(mongoTxnCodeInternalError, "InternalError", matErr.Error())
	}
	defer func() {
		_ = mat.Close()
	}()
	replacement, changed, err := applyMongoUpdateToStoredDocument(col, mat, item, stored)
	if err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	valDoc := target.doc
	if newImage {
		afterBytes := stored
		if changed && !bytes.Equal(stored, replacement) {
			afterBytes = replacement
		}
		valDoc, err = storedDocumentToBSONWithFormat(col, format, mat, afterBytes)
		if err != nil {
			return commandError(mongoTxnCodeInternalError, "InternalError", err.Error())
		}
	}
	if projection.mode != projectionNone {
		valDoc, err = projectDocumentWithProjection(valDoc, projection)
		if err != nil {
			return commandError(commandCodeBadValue, "BadValue", err.Error())
		}
	}
	reply, err := marshalDocument(bson.D{
		{Key: "lastErrorObject", Value: bson.D{{Key: "n", Value: int32(1)}, {Key: "updatedExisting", Value: true}}},
		{Key: "value", Value: bson.Raw(valDoc)},
		{Key: "ok", Value: 1.0},
	})
	if err != nil {
		return nil, err
	}
	if s.txnReplyExceedsMaxMessageLength(reply) {
		return commandError(commandCodeBadValue, "BadValue", "Mongo gateway command response exceeds maxMessageSizeBytes")
	}
	if changed {
		if err := stageTxnMongoMutation(tx, recordEntry, colName, target.id, replacement, len(item.mutation.replace) > 0); err != nil {
			return txnWriteCommandError(err)
		}
	}
	return reply, nil
}

func (s *Server) txnReplyExceedsMaxMessageLength(reply wire.Document) bool {
	const opMsgEnvelopeOverhead = 16 + 4 + 1 // MsgHeader (16) + flagBits (4) + section kind 0 (1)
	return opMsgEnvelopeOverhead+len(reply) > int(s.maxMessageLength())
}

func (s *Server) txnAggregateResponse(tx *collections.Transaction, txnKey mongoTxnKey, command wire.Document, cursorOwner int64) (wire.Document, error) {
	collection, err := commandString(command, "aggregate")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	db, err := commandString(command, "$db")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	colName, err := gatewayCollectionName(db, collection)
	if err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	pipeline, err := commandDocumentArray(command, "pipeline")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	cursor, err := requiredDocumentField(command, "cursor")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	if err := validateAggregateCursor(cursor); err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	batchSize, batchSizeSet, err := optionalInt32FieldWithPresence(cursor, "batchSize")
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
	rows, _, _, err := s.txnScanCollectionDocs(tx, colName)
	if err != nil {
		return commandError(mongoTxnCodeInternalError, "InternalError", err.Error())
	}
	docs := make([]wire.Document, len(rows))
	for i := range rows {
		docs[i] = rows[i].doc
	}
	resultDocs, err := executeAggregateStages(context.Background(), docs, stages)
	if err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	ns := db + "." + collection
	cursorID, firstBatch, err := s.openCursorForTransaction(ns, resultDocs, compiledProjection{}, int(batchSize), batchSizeSet, defaultCursorBatchSize, cursorOwner, txnKey)
	if err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	return marshalCursorResponseWithID(ns, cursorID, "firstBatch", firstBatch)
}

func (s *Server) txnCountResponse(tx *collections.Transaction, command wire.Document) (wire.Document, error) {
	collection, err := commandString(command, "count")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	db, err := commandString(command, "$db")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	colName, err := gatewayCollectionName(db, collection)
	if err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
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
	var rows []struct {
		id  []byte
		doc wire.Document
	}
	if exactID, ok := planExactIDKey(plan); ok {
		rows, _, _, err = s.txnGetCollectionDoc(tx, colName, exactID)
	} else {
		rows, _, _, err = s.txnScanCollectionDocs(tx, colName)
	}
	if err != nil {
		return commandError(mongoTxnCodeInternalError, "InternalError", err.Error())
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
}

func stageTxnMongoMutation(tx *collections.Transaction, recordEntry *mongoActiveTxn, colName string, id, replacement []byte, isReplace bool) error {
	var err error
	if isReplace {
		_, err = tx.Replace(colName, id, replacement)
	} else {
		_, _, err = tx.Update(colName, id, func([]byte) ([]byte, bool, error) {
			return replacement, true, nil
		})
	}
	if err == nil {
		if isReplace {
			recordEntry.recordClusterPut(colName, id, replacement)
		} else {
			recordEntry.recordClusterUpdate(colName, id, replacement)
		}
	}
	return err
}
