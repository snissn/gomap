package collections

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"

	"github.com/snissn/gomap/TreeDB/batch"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/commitlog"
	"github.com/snissn/gomap/TreeDB/internal/iterator"
	"github.com/snissn/gomap/TreeDB/internal/mappedresource"
	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/tree"
)

var (
	// ErrTxnConflict is returned when an optimistic concurrency check detects a
	// concurrent modification to a conflicting document since the transaction's
	// snapshot was opened. No partial mutations are applied.
	ErrTxnConflict = errors.New("collections: transaction write conflict")

	// ErrTxnClosed is returned when operating on a transaction that has already
	// been committed or aborted.
	ErrTxnClosed = errors.New("collections: transaction already committed or aborted")

	// ErrTxnReadOnly is returned when attempting a write inside a read-only
	// transaction.
	ErrTxnReadOnly          = errors.New("collections: transaction is read-only")
	ErrTxnUnsupportedSchema = errors.New("collections: transaction unsupported on collection schema")

	// ErrSavepointNotFound is returned when ROLLBACK TO SAVEPOINT or RELEASE
	// SAVEPOINT references a savepoint name that does not exist on the
	// transaction's active savepoint stack.
	ErrSavepointNotFound = errors.New("collections: savepoint does not exist")

	// ErrLockNotAvailable is returned when a row lock cannot be acquired
	// immediately under NOWAIT semantics (PostgreSQL SQLSTATE 55P03).
	ErrLockNotAvailable = errors.New("collections: could not obtain lock on row in relation")
)

// RowLockMode specifies the strength of a transaction row-level lock.
type RowLockMode uint8

const (
	RowLockModeNone RowLockMode = iota
	RowLockModeUpdate
	RowLockModeNoKeyUpdate
	RowLockModeShare
	RowLockModeKeyShare
)

func (m RowLockMode) isExclusive() bool {
	return m == RowLockModeUpdate || m == RowLockModeNoKeyUpdate
}

func rowLockModesConflict(held, requested RowLockMode) bool {
	if held == RowLockModeNone || requested == RowLockModeNone {
		return false
	}
	return held.isExclusive() || requested.isExclusive()
}

var txnManagerRowLocks sync.Map // *CollectionManager -> *txnRowLockTable

type txnRowLockEntry struct {
	holders map[*Transaction]RowLockMode
	waitCh  chan struct{}
}

type txnRowLockTable struct {
	mu    sync.Mutex
	locks map[txnKeyID]*txnRowLockEntry
}

func getRowLockTable(m *CollectionManager) *txnRowLockTable {
	if v, ok := txnManagerRowLocks.Load(m); ok {
		return v.(*txnRowLockTable)
	}
	tbl := &txnRowLockTable{
		locks: make(map[txnKeyID]*txnRowLockEntry),
	}
	actual, _ := txnManagerRowLocks.LoadOrStore(m, tbl)
	return actual.(*txnRowLockTable)
}

func (t *txnRowLockTable) tryAcquire(key txnKeyID, tx *Transaction, mode RowLockMode) (acquired bool, waitCh <-chan struct{}) {
	t.mu.Lock()
	defer t.mu.Unlock()

	entry := t.locks[key]
	if entry == nil {
		entry = &txnRowLockEntry{
			holders: map[*Transaction]RowLockMode{tx: mode},
			waitCh:  make(chan struct{}),
		}
		t.locks[key] = entry
		return true, nil
	}
	for other, otherMode := range entry.holders {
		if other == tx {
			continue
		}
		if rowLockModesConflict(otherMode, mode) {
			return false, entry.waitCh
		}
	}
	if prev, ok := entry.holders[tx]; !ok || (mode.isExclusive() && !prev.isExclusive()) {
		entry.holders[tx] = mode
	}
	return true, nil
}

func (t *txnRowLockTable) restoreMode(tx *Transaction, key txnKeyID, prev RowLockMode) {
	t.mu.Lock()
	defer t.mu.Unlock()
	entry := t.locks[key]
	if entry == nil {
		return
	}
	if cur, ok := entry.holders[tx]; ok && cur != prev {
		entry.holders[tx] = prev
		close(entry.waitCh)
		entry.waitCh = make(chan struct{})
	}
}

func (t *txnRowLockTable) releaseOne(tx *Transaction, key txnKeyID) {
	t.mu.Lock()
	defer t.mu.Unlock()
	entry := t.locks[key]
	if entry == nil {
		return
	}
	if _, ok := entry.holders[tx]; ok {
		delete(entry.holders, tx)
		close(entry.waitCh)
		if len(entry.holders) == 0 {
			delete(t.locks, key)
		} else {
			entry.waitCh = make(chan struct{})
		}
	}
}

func (t *txnRowLockTable) releaseAll(tx *Transaction, keys map[txnKeyID]RowLockMode) {
	if len(keys) == 0 {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	for key := range keys {
		entry := t.locks[key]
		if entry == nil {
			continue
		}
		if _, ok := entry.holders[tx]; ok {
			delete(entry.holders, tx)
			close(entry.waitCh)
			if len(entry.holders) == 0 {
				delete(t.locks, key)
			} else {
				entry.waitCh = make(chan struct{})
			}
		}
	}
}

const txnKeyVerMaxEntries = 65536

// IsolationLevel controls the snapshot visibility semantics of a Transaction.
type IsolationLevel uint8

const (
	// IsolationRepeatableRead (default) pins a single database snapshot for the
	// entire lifetime of the transaction (Snapshot Isolation).
	IsolationRepeatableRead IsolationLevel = iota
	// IsolationReadCommitted allows RefreshSnapshot to advance the read view to
	// the latest committed state between statements while preserving staged
	// writes, savepoints, row locks, and write-conflict detection on modified
	// keys.
	IsolationReadCommitted
	// IsolationSerializable provides Serializable Snapshot Isolation (SSI)
	// with point-read and collection-level range/predicate conflict detection
	// so concurrent write skew (G2-item) and phantom (G2) cycles are rejected
	// with ErrTxnConflict.
	IsolationSerializable
)

// TransactionOptions configures a single-node COW MVCC multi-document
// transaction opened via CollectionManager.BeginTransaction.
type TransactionOptions struct {
	// ReadOnly rejects any write operations inside the transaction.
	ReadOnly bool
	// TrackReadSet records keys read by Get/GetInto and checks them for
	// concurrent modification at Commit time (serializable read-set validation).
	TrackReadSet bool
	// Isolation selects the transaction isolation level. Zero value defaults to
	// IsolationRepeatableRead (Snapshot Isolation).
	Isolation IsolationLevel
}

type txnKeyID struct {
	collection string
	docID      string
}

type txnStagedOp uint8

const (
	txnOpNone txnStagedOp = iota
	txnOpPut
	txnOpDelete
)

type txnStagedWrite struct {
	op            txnStagedOp
	changeOp      ChangeOperationType
	docID         []byte
	document      []byte // owned non-nil copy for txnOpPut; nil for txnOpDelete
	priorDocument []byte
}

func cloneTxnDocumentBytes(doc []byte) []byte {
	if len(doc) == 0 {
		return []byte{}
	}
	out := make([]byte, len(doc))
	copy(out, doc)
	return out
}

type txnCollectionState struct {
	name              string
	col               *Collection
	view              *CollectionReadView
	meta              CollectionMeta
	origMeta          CollectionMeta
	nativeIncarnation uint64
	nativeDocGen      uint64
	legacyDomain      *collectionWriteDomain
	writes            map[string]txnStagedWrite
	reads             map[string]struct{}
	scanned           bool
	snapExisted       map[string]bool   // cached snapshot existence for written/read keys
	snapDocCache      map[string][]byte // cached snapshot doc bytes for written/read keys
	snapBaseSeq       map[string]uint64 // per-key txn sequence when baseline was captured
	hasWrites         bool

	// Transactional DDL overlay state (staged in-memory until commit).
	stagedCreated bool
	stagedDropped bool
	schemaAltered bool
	indexAltered  bool
	existedInSnap bool
}

type txnSavepointCollection struct {
	writes        map[string]txnStagedWrite
	hasWrites     bool
	meta          CollectionMeta
	stagedCreated bool
	stagedDropped bool
	schemaAltered bool
	indexAltered  bool
	existedInSnap bool
}

// TxnStagedDDLState summarizes the staged DDL overlay state of a collection
// inside an active Transaction.
type TxnStagedDDLState struct {
	Name          string
	Meta          CollectionMeta
	OrigMeta      CollectionMeta
	StagedCreated bool
	StagedDropped bool
	SchemaAltered bool
	IndexAltered  bool
	ExistedInSnap bool
	HasWrites     bool
}

type txnSavepoint struct {
	name        string
	collections map[string]txnSavepointCollection
}

// Transaction is a single-node COW MVCC multi-document, multi-collection ACID
// transaction with snapshot isolation, read-your-own-writes, optimistic
// write-conflict detection, and atomic all-or-nothing commit.
type Transaction struct {
	mu                 sync.Mutex
	manager            *CollectionManager
	opts               TransactionOptions
	startSeq           uint64
	snap               *backenddb.Snapshot             // shared DB snapshot for legacy mode
	nativeCapture      backenddb.NativeSemanticCapture // shared complete-cut capture for nativeJSON mode
	collections        map[string]*txnCollectionState
	savepoints         []txnSavepoint
	rowLocks           map[txnKeyID]RowLockMode
	hasRowLocks        bool
	closed             bool
	beforeNativeCommit func()
}

// BeginTransaction starts a new snapshot-isolated multi-document,
// multi-collection ACID transaction on the CollectionManager.
func (m *CollectionManager) BeginTransaction(opts ...TransactionOptions) (*Transaction, error) {
	if m == nil {
		return nil, errCollectionManagerNil
	}
	if m.initializationError != nil {
		return nil, m.initializationError
	}
	if m.isClosing() {
		return nil, backenddb.ErrClosed
	}

	var opt TransactionOptions
	if len(opts) > 0 {
		opt = opts[0]
	}

	// Flush any pending write-domain buffers before pinning the snapshot so the
	// transaction observes all previously completed writes.
	if m.db != nil {
		if err := retryOrderedRootPublishConflict(m.FlushAll); err != nil {
			return nil, err
		}
	}

	m.txnCommitMu.Lock()
	if m.isClosing() {
		m.txnCommitMu.Unlock()
		return nil, backenddb.ErrClosed
	}
	startSeq := m.txnSeq.Load()
	var (
		snap          *backenddb.Snapshot
		nativeCapture backenddb.NativeSemanticCapture
	)
	if m.nativeJSON != nil {
		if m.nativeJSON.db == nil {
			m.txnCommitMu.Unlock()
			return nil, backenddb.ErrClosed
		}
		var err error
		nativeCapture, err = m.nativeJSON.db.CaptureNativeSemanticState()
		if err != nil {
			m.txnCommitMu.Unlock()
			return nil, err
		}
	} else if m.db != nil {
		snap = m.db.AcquireSnapshot()
		if snap == nil {
			m.txnCommitMu.Unlock()
			return nil, backenddb.ErrClosed
		}
		snap.DetachForegroundRead()
	}
	m.activeTxnCount.Add(1)
	m.txnCommitMu.Unlock()

	return &Transaction{
		manager:       m,
		opts:          opt,
		startSeq:      startSeq,
		snap:          snap,
		nativeCapture: nativeCapture,
	}, nil
}

// Isolation returns the configured isolation level of the transaction.
func (tx *Transaction) Isolation() IsolationLevel {
	if tx == nil {
		return IsolationRepeatableRead
	}
	return tx.opts.Isolation
}

// RefreshSnapshot advances a READ COMMITTED transaction's read snapshot to the
// latest committed database state while preserving all uncommitted staged
// writes, savepoints, held row locks, and per-key conflict baselines for
// already-modified or locked keys.
//
// For REPEATABLE READ (default) transactions, RefreshSnapshot is a no-op and
// returns nil (or ErrTxnClosed if the transaction is already closed).
func (tx *Transaction) RefreshSnapshot() error {
	if tx == nil {
		return ErrTxnClosed
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return ErrTxnClosed
	}
	if tx.opts.Isolation != IsolationReadCommitted {
		return nil
	}
	m := tx.manager
	if m == nil || m.isClosing() {
		return backenddb.ErrClosed
	}

	if m.db != nil {
		if err := retryOrderedRootPublishConflict(m.FlushAll); err != nil {
			return err
		}
	}

	m.txnCommitMu.Lock()
	if m.isClosing() {
		m.txnCommitMu.Unlock()
		return backenddb.ErrClosed
	}
	newSeq := m.txnSeq.Load()
	var (
		newSnap          *backenddb.Snapshot
		newNativeCapture backenddb.NativeSemanticCapture
	)
	if m.nativeJSON != nil {
		if m.nativeJSON.db == nil {
			m.txnCommitMu.Unlock()
			return backenddb.ErrClosed
		}
		var err error
		newNativeCapture, err = m.nativeJSON.db.CaptureNativeSemanticState()
		if err != nil {
			m.txnCommitMu.Unlock()
			return err
		}
	} else if m.db != nil {
		newSnap = m.db.AcquireSnapshot()
		if newSnap == nil {
			m.txnCommitMu.Unlock()
			return backenddb.ErrClosed
		}
		newSnap.DetachForegroundRead()
	}
	m.txnCommitMu.Unlock()

	type refreshedView struct {
		view        *CollectionReadView
		meta        CollectionMeta
		incarnation uint64
		docGen      uint64
	}
	rebuilt := make(map[string]refreshedView, len(tx.collections))
	cleanupRebuilt := func() {
		for _, rv := range rebuilt {
			if rv.view != nil {
				_ = rv.view.Close()
			}
		}
		if newNativeCapture != nil {
			_ = newNativeCapture.Close()
		}
		if newSnap != nil {
			_ = newSnap.Close()
		}
	}

	for name, st := range tx.collections {
		var (
			view        *CollectionReadView
			meta        CollectionMeta
			incarnation = st.nativeIncarnation
			docGen      = st.nativeDocGen
			err         error
		)
		if m.nativeJSON != nil {
			view, err = st.col.openNativeReadViewFromCapture(newNativeCapture)
			if err != nil && !errors.Is(err, tree.ErrKeyNotFound) {
				cleanupRebuilt()
				return err
			}
			if errors.Is(err, tree.ErrKeyNotFound) {
				view = nil
			} else if view != nil && view.nativeRead != nil && view.nativeRead.collection != nil {
				if !st.hasWrites && !tx.hasRowLockOnCollectionLocked(name) {
					incarnation = view.nativeRead.collection.incarnation
					docGen = view.nativeRead.collection.documentGeneration
				}
			}
		} else {
			catalog, catErr := st.col.catalogForSnapshot(newSnap)
			if catErr != nil {
				cleanupRebuilt()
				return catErr
			}
			if catalog != nil {
				view = newCollectionReadViewAtSnapshot(st.col, newSnap, catalog, false, mappedresource.ScopeCollectionReadView)
			}
		}
		if view != nil {
			meta, err = view.Meta()
			if err != nil {
				_ = view.Close()
				cleanupRebuilt()
				return err
			}
		} else {
			meta = st.col.Meta()
		}
		rebuilt[name] = refreshedView{
			view:        view,
			meta:        meta,
			incarnation: incarnation,
			docGen:      docGen,
		}
	}

	var closeErr error
	for name, st := range tx.collections {
		if st.view != nil {
			closeErr = errors.Join(closeErr, st.view.Close())
		}
		rv := rebuilt[name]
		st.view = rv.view
		st.meta = rv.meta
		st.nativeIncarnation = rv.incarnation
		st.nativeDocGen = rv.docGen

		// Prune cached baselines for keys that are neither currently staged for
		// write nor protected by a row lock held by this transaction, so future
		// writes to those keys capture fresh baselines from the refreshed view.
		for docKey := range st.snapExisted {
			if st.writes != nil {
				if _, written := st.writes[docKey]; written {
					continue
				}
			}
			if tx.rowLocks != nil {
				if _, locked := tx.rowLocks[txnKeyID{collection: name, docID: docKey}]; locked {
					continue
				}
			}
			if tx.opts.TrackReadSet && st.reads != nil {
				if _, tracked := st.reads[docKey]; tracked {
					continue
				}
			}
			delete(st.snapExisted, docKey)
			delete(st.snapDocCache, docKey)
			delete(st.snapBaseSeq, docKey)
		}
	}
	if tx.nativeCapture != nil {
		closeErr = errors.Join(closeErr, tx.nativeCapture.Close())
	}
	if tx.snap != nil {
		closeErr = errors.Join(closeErr, tx.snap.Close())
	}
	tx.nativeCapture = newNativeCapture
	tx.snap = newSnap
	tx.startSeq = newSeq
	return closeErr
}

func (tx *Transaction) hasRowLockOnCollectionLocked(colName string) bool {
	for k := range tx.rowLocks {
		if k.collection == colName {
			return true
		}
	}
	return false
}

// Meta returns the captured CollectionMeta for collectionName within the
// transaction's snapshot.
func (tx *Transaction) Meta(collectionName string) (CollectionMeta, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return CollectionMeta{}, ErrTxnClosed
	}
	st, err := tx.ensureCollectionLocked(collectionName)
	if err != nil {
		return CollectionMeta{}, err
	}
	return *st.meta.copy(), nil
}

// Get reads documentID from collectionName, observing the transaction's own
// staged writes layered over its pinned snapshot. Returns (nil, nil) if not found.
func (tx *Transaction) Get(collectionName string, documentID []byte) ([]byte, error) {
	out, found, err := tx.GetInto(collectionName, documentID, nil)
	if err != nil || !found {
		return nil, err
	}
	if len(out) == 0 {
		return []byte{}, nil
	}
	return out, nil
}

// GetInto reads documentID from collectionName into dst, observing the
// transaction's own staged writes layered over its pinned snapshot.
func (tx *Transaction) GetInto(collectionName string, documentID []byte, dst []byte) ([]byte, bool, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return dst[:0], false, ErrTxnClosed
	}
	if len(documentID) == 0 {
		return dst[:0], false, errors.New("collections: document id cannot be empty")
	}
	st, err := tx.ensureCollectionLocked(collectionName)
	if err != nil {
		return dst[:0], false, err
	}
	if tx.shouldTrackReadsLocked() {
		tx.recordReadLocked(st, documentID)
	}
	if st.writes != nil {
		if w, ok := st.writes[string(documentID)]; ok {
			if w.op == txnOpDelete {
				return dst[:0], false, nil
			}
			out := append(dst[:0], w.document...)
			if out == nil {
				out = []byte{}
			}
			return out, true, nil
		}
	}
	return tx.readFromViewLocked(st, documentID, dst)
}

// Scan visits documents in collectionName in ascending document-ID order,
// merging the pinned snapshot with the transaction's own staged writes.
//
// The callback runs while holding the transaction lock and must not call other
// methods on the same Transaction.
func (tx *Transaction) Scan(collectionName string, maxDocuments int, fn func(DocumentRecord) (bool, error)) (bool, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return false, ErrTxnClosed
	}
	if maxDocuments <= 0 {
		return false, errors.New("collections: max documents must be positive")
	}
	if fn == nil {
		return false, errors.New("collections: scan callback is nil")
	}
	st, err := tx.ensureCollectionLocked(collectionName)
	if err != nil {
		return false, err
	}
	st.scanned = true

	// Collect sorted staged writes for this collection (if any).
	var staged []txnStagedWrite
	if len(st.writes) > 0 {
		staged = make([]txnStagedWrite, 0, len(st.writes))
		for _, w := range st.writes {
			staged = append(staged, w)
		}
		sort.Slice(staged, func(i, j int) bool {
			return bytes.Compare(staged[i].docID, staged[j].docID) < 0
		})
	}

	emitted := 0
	truncated := false
	stopped := false
	stagedIdx := 0

	emitRecord := func(id, doc []byte) (bool, error) {
		if emitted >= maxDocuments {
			truncated = true
			stopped = true
			return false, nil
		}
		if tx.shouldTrackReadsLocked() {
			tx.recordReadLocked(st, id)
		}
		emitted++
		cont, cbErr := fn(DocumentRecord{
			ID:       append([]byte(nil), id...),
			Document: cloneTxnDocumentBytes(doc),
		})
		if cbErr != nil {
			stopped = true
			return false, cbErr
		}
		if !cont {
			stopped = true
			return false, nil
		}
		return true, nil
	}

	visitSnapshot := func(rec DocumentRecord) (bool, error) {
		// Emit any staged puts strictly smaller than rec.ID.
		for stagedIdx < len(staged) && bytes.Compare(staged[stagedIdx].docID, rec.ID) < 0 {
			w := staged[stagedIdx]
			stagedIdx++
			if w.op == txnOpPut {
				cont, cbErr := emitRecord(w.docID, w.document)
				if cbErr != nil || !cont {
					return false, cbErr
				}
			}
		}
		// Check if rec.ID is overridden or deleted by staged write.
		if stagedIdx < len(staged) && bytes.Equal(staged[stagedIdx].docID, rec.ID) {
			w := staged[stagedIdx]
			stagedIdx++
			if w.op == txnOpDelete {
				return true, nil
			}
			return emitRecord(w.docID, w.document)
		}
		return emitRecord(rec.ID, rec.Document)
	}

	if err := tx.scanViewLocked(st, visitSnapshot); err != nil {
		return false, err
	}

	// Emit remaining staged puts after snapshot end.
	for !stopped && stagedIdx < len(staged) {
		w := staged[stagedIdx]
		stagedIdx++
		if w.op == txnOpPut {
			cont, cbErr := emitRecord(w.docID, w.document)
			if cbErr != nil {
				return false, cbErr
			}
			if !cont {
				break
			}
		}
	}

	return truncated, nil
}

// Insert stages a new document insert in collectionName. Returns
// ErrDocumentExists if the document already exists in the transaction view.
func (tx *Transaction) Insert(collectionName string, id, document []byte) ([]byte, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return nil, ErrTxnClosed
	}
	if tx.opts.ReadOnly {
		return nil, ErrTxnReadOnly
	}
	if len(id) == 0 {
		return nil, errors.New("collections: document id cannot be empty")
	}
	st, err := tx.ensureCollectionLocked(collectionName)
	if err != nil {
		return nil, err
	}
	if tx.shouldTrackReadsLocked() {
		tx.recordReadLocked(st, id)
	}
	exists, err := tx.keyExistsLocked(st, id)
	if err != nil {
		return nil, err
	}
	if exists {
		return nil, ErrDocumentExists
	}
	if err := tx.captureSnapshotBaselineLocked(st, id); err != nil {
		return nil, err
	}
	ownedID := append([]byte(nil), id...)
	ownedDoc := cloneTxnDocumentBytes(document)
	tx.stageWriteLocked(st, txnStagedWrite{
		op:       txnOpPut,
		changeOp: ChangeOpInsert,
		docID:    ownedID,
		document: ownedDoc,
	})
	return append([]byte(nil), ownedID...), nil
}

// Replace stages a replacement of an existing document in collectionName.
// Returns (false, nil) if the document does not exist in the transaction view.
func (tx *Transaction) Replace(collectionName string, id, document []byte) (bool, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return false, ErrTxnClosed
	}
	if tx.opts.ReadOnly {
		return false, ErrTxnReadOnly
	}
	if len(id) == 0 {
		return false, errors.New("collections: document id cannot be empty")
	}
	st, err := tx.ensureCollectionLocked(collectionName)
	if err != nil {
		return false, err
	}
	if tx.shouldTrackReadsLocked() {
		tx.recordReadLocked(st, id)
	}
	exists, err := tx.keyExistsLocked(st, id)
	if err != nil {
		return false, err
	}
	if !exists {
		return false, nil
	}
	if err := tx.captureSnapshotBaselineLocked(st, id); err != nil {
		return false, err
	}
	tx.stageWriteLocked(st, txnStagedWrite{
		op:       txnOpPut,
		changeOp: ChangeOpReplace,
		docID:    append([]byte(nil), id...),
		document: cloneTxnDocumentBytes(document),
	})
	return true, nil
}

// Update reads the current document in the transaction view, invokes update,
// and stages the replacement if changed is true.
//
// The callback runs while holding the transaction lock and must not call other
// methods on the same Transaction.
func (tx *Transaction) Update(collectionName string, id []byte, update func(current []byte) (replacement []byte, changed bool, err error)) (bool, bool, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return false, false, ErrTxnClosed
	}
	if tx.opts.ReadOnly {
		return false, false, ErrTxnReadOnly
	}
	if len(id) == 0 {
		return false, false, errors.New("collections: document id cannot be empty")
	}
	if update == nil {
		return false, false, errors.New("collections: update callback is nil")
	}
	ownedID := append([]byte(nil), id...)
	st, err := tx.ensureCollectionLocked(collectionName)
	if err != nil {
		return false, false, err
	}
	if tx.shouldTrackReadsLocked() {
		tx.recordReadLocked(st, ownedID)
	}
	var current []byte
	var found bool
	if st.writes != nil {
		if w, ok := st.writes[string(ownedID)]; ok {
			if w.op == txnOpDelete {
				return false, false, nil
			}
			current = cloneTxnDocumentBytes(w.document)
			found = true
		}
	}
	if !found {
		current, found, err = tx.readFromViewLocked(st, ownedID, nil)
		if err != nil {
			return false, false, err
		}
		if !found {
			return false, false, nil
		}
	}
	priorDoc := cloneTxnDocumentBytes(current)
	replacement, changed, err := update(current)
	if err != nil {
		return true, false, err
	}
	if !changed {
		return true, false, nil
	}
	if err := tx.captureSnapshotBaselineLocked(st, ownedID); err != nil {
		return true, false, err
	}
	tx.stageWriteLocked(st, txnStagedWrite{
		op:            txnOpPut,
		changeOp:      ChangeOpUpdate,
		docID:         ownedID,
		document:      cloneTxnDocumentBytes(replacement),
		priorDocument: priorDoc,
	})
	return true, true, nil
}

// Delete stages a tombstone for document id in collectionName. Returns
// (false, nil) if the document does not exist in the transaction view.
func (tx *Transaction) Delete(collectionName string, id []byte) (bool, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return false, ErrTxnClosed
	}
	if tx.opts.ReadOnly {
		return false, ErrTxnReadOnly
	}
	if len(id) == 0 {
		return false, errors.New("collections: document id cannot be empty")
	}
	st, err := tx.ensureCollectionLocked(collectionName)
	if err != nil {
		return false, err
	}
	if tx.shouldTrackReadsLocked() {
		tx.recordReadLocked(st, id)
	}
	exists, err := tx.keyExistsLocked(st, id)
	if err != nil {
		return false, err
	}
	if !exists {
		return false, nil
	}
	if err := tx.captureSnapshotBaselineLocked(st, id); err != nil {
		return false, err
	}
	tx.stageWriteLocked(st, txnStagedWrite{
		op:    txnOpDelete,
		docID: append([]byte(nil), id...),
	})
	return true, nil
}

// LockKey acquires a row-level lock on (collectionName, id) for the duration of
// the transaction (released on Commit or Abort) and registers the key in the
// transaction's read set so concurrent modifications are detected.
//
// If noWait is true and another active transaction holds a conflicting lock,
// LockKey returns (false, ErrLockNotAvailable).
// If skipLocked is true and another active transaction holds a conflicting lock,
// LockKey returns (false, nil) so the caller can skip the row.
// Otherwise, LockKey waits until the conflicting holder commits or aborts (or
// ctx is canceled), then verifies the key was not modified since tx began.
func (tx *Transaction) LockKey(ctx context.Context, collectionName string, id []byte, mode RowLockMode, noWait bool, skipLocked bool) (bool, error) {
	if tx == nil {
		return false, ErrTxnClosed
	}
	if mode == RowLockModeNone {
		return true, nil
	}
	if len(id) == 0 {
		return false, errors.New("collections: document id cannot be empty")
	}
	if ctx == nil {
		ctx = context.Background()
	}

	key := txnKeyID{collection: collectionName, docID: string(id)}

	for {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		tx.mu.Lock()
		if tx.closed {
			tx.mu.Unlock()
			return false, ErrTxnClosed
		}
		if tx.opts.ReadOnly {
			tx.mu.Unlock()
			return false, ErrTxnReadOnly
		}
		st, err := tx.ensureCollectionLocked(collectionName)
		if err != nil {
			tx.mu.Unlock()
			return false, err
		}
		tbl := getRowLockTable(tx.manager)
		acquired, waitCh := tbl.tryAcquire(key, tx, mode)
		if acquired {
			tx.manager.txnCommitMu.Lock()
			conflict := tx.checkKeyVersionConflictLocked(collectionName, key.docID)
			tx.manager.txnCommitMu.Unlock()
			if conflict {
				if prev, existed := tx.rowLocks[key]; !existed {
					tbl.releaseOne(tx, key)
				} else {
					tbl.restoreMode(tx, key, prev)
				}
				tx.mu.Unlock()
				return false, ErrTxnConflict
			}
			if tx.rowLocks == nil {
				tx.rowLocks = make(map[txnKeyID]RowLockMode, 4)
			}
			if prev, ok := tx.rowLocks[key]; !ok || (mode.isExclusive() && !prev.isExclusive()) {
				tx.rowLocks[key] = mode
			}
			tx.hasRowLocks = true
			tx.recordReadLocked(st, id)
			tx.mu.Unlock()
			return true, nil
		}
		tx.mu.Unlock()

		if noWait {
			return false, ErrLockNotAvailable
		}
		if skipLocked {
			return false, nil
		}

		select {
		case <-waitCh:
		case <-ctx.Done():
			return false, ctx.Err()
		}
	}
}

func (tx *Transaction) shouldTrackReadsLocked() bool {
	return tx.opts.TrackReadSet || tx.opts.Isolation == IsolationSerializable
}

func (tx *Transaction) shouldValidateReadsLocked() bool {
	return tx.opts.TrackReadSet || tx.opts.Isolation == IsolationSerializable || tx.hasRowLocks
}

func (tx *Transaction) shouldValidateReadOnlyCommitLocked() bool {
	return tx.opts.TrackReadSet || tx.hasRowLocks
}

// Abort releases all pinned read views and staged buffers with zero side
// effects. Abort is idempotent.
func (tx *Transaction) putForReplay(collectionName string, id, document []byte) error {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return ErrTxnClosed
	}
	if len(id) == 0 {
		return errors.New("collections: document id cannot be empty")
	}
	st, err := tx.ensureCollectionLocked(collectionName)
	if err != nil {
		return err
	}
	if err := tx.captureSnapshotBaselineLocked(st, id); err != nil {
		return err
	}
	tx.stageWriteLocked(st, txnStagedWrite{
		op:       txnOpPut,
		docID:    append([]byte(nil), id...),
		document: cloneTxnDocumentBytes(document),
	})
	return nil
}

func (tx *Transaction) Abort() error {
	if tx == nil {
		return nil
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return nil
	}
	return tx.closeLocked(false)
}

// Commit validates optimistic concurrency constraints and atomically applies
// all staged mutations across all touched collections. On ErrTxnConflict or any
// error, zero partial mutations are applied and the transaction is closed.
func (tx *Transaction) Commit(ctx context.Context) error {
	return tx.commitWithCommandWALIntent(ctx, nil)
}

// Validate performs a side-effect-free dry-run of the transaction's conflict
// checks and secondary unique-index validations against live database state
// without publishing any mutations, writing to the WAL, or closing tx.
func (tx *Transaction) Validate(ctx context.Context) error {
	if tx == nil {
		return ErrTxnClosed
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}

	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return ErrTxnClosed
	}

	hasAnyWrites := false
	for _, st := range tx.collections {
		if st.stagedCreated || st.stagedDropped || st.schemaAltered {
			continue
		}
		if st.hasWrites && len(st.writes) > 0 {
			hasAnyWrites = true
			break
		}
	}
	if !hasAnyWrites {
		if tx.shouldValidateReadOnlyCommitLocked() && tx.hasAnyReadsLocked() {
			m := tx.manager
			m.txnCommitMu.Lock()
			err := tx.validateReadOnlyConflictsLocked()
			m.txnCommitMu.Unlock()
			return err
		}
		return nil
	}

	m := tx.manager
	if m.isClosing() {
		return backenddb.ErrClosed
	}

	m.txnCommitMu.Lock()
	defer m.txnCommitMu.Unlock()
	if m.isClosing() {
		return backenddb.ErrClosed
	}

	if m.nativeJSON != nil {
		return tx.commitNativeLocked(ctx, true)
	}
	return tx.commitLegacyLocked(ctx, nil, true)
}

func cloneTxnWritesMap(src map[string]txnStagedWrite) map[string]txnStagedWrite {
	if len(src) == 0 {
		return nil
	}
	dst := make(map[string]txnStagedWrite, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

// Savepoint pushes a named savepoint onto the transaction's savepoint stack,
// capturing the current staged write-set across all touched collections.
// Duplicate savepoint names are permitted per SQL/PostgreSQL semantics; later
// RollbackToSavepoint or ReleaseSavepoint calls target the most recently
// defined savepoint with that name.
func (tx *Transaction) Savepoint(name string) error {
	if tx == nil {
		return ErrTxnClosed
	}
	if name == "" {
		return fmt.Errorf("%w: empty savepoint name", ErrSavepointNotFound)
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return ErrTxnClosed
	}

	var spCols map[string]txnSavepointCollection
	for colName, st := range tx.collections {
		if !st.hasWrites && len(st.writes) == 0 && !st.stagedCreated && !st.stagedDropped && !st.schemaAltered && !st.indexAltered {
			continue
		}
		if spCols == nil {
			spCols = make(map[string]txnSavepointCollection, len(tx.collections))
		}
		spCols[colName] = txnSavepointCollection{
			writes:        cloneTxnWritesMap(st.writes),
			hasWrites:     st.hasWrites,
			meta:          *st.meta.copy(),
			stagedCreated: st.stagedCreated,
			stagedDropped: st.stagedDropped,
			schemaAltered: st.schemaAltered,
			indexAltered:  st.indexAltered,
			existedInSnap: st.existedInSnap,
		}
	}
	tx.savepoints = append(tx.savepoints, txnSavepoint{
		name:        name,
		collections: spCols,
	})
	return nil
}

// RollbackToSavepoint reverts all staged writes performed after the most
// recently defined savepoint with the given name and discards any nested
// savepoints created after it, while keeping the target savepoint itself active
// on the stack (per SQL/PostgreSQL semantics).
func (tx *Transaction) RollbackToSavepoint(name string) error {
	if tx == nil {
		return ErrTxnClosed
	}
	if name == "" {
		return fmt.Errorf("%w: empty savepoint name", ErrSavepointNotFound)
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return ErrTxnClosed
	}

	idx := -1
	for i := len(tx.savepoints) - 1; i >= 0; i-- {
		if tx.savepoints[i].name == name {
			idx = i
			break
		}
	}
	if idx < 0 {
		return fmt.Errorf("%w: %q", ErrSavepointNotFound, name)
	}

	sp := tx.savepoints[idx]
	for colName, st := range tx.collections {
		if saved, ok := sp.collections[colName]; ok {
			st.writes = cloneTxnWritesMap(saved.writes)
			st.hasWrites = saved.hasWrites
			st.meta = *saved.meta.copy()
			st.stagedCreated = saved.stagedCreated
			st.stagedDropped = saved.stagedDropped
			st.schemaAltered = saved.schemaAltered
			st.indexAltered = saved.indexAltered
			st.existedInSnap = saved.existedInSnap
		} else if !st.existedInSnap {
			if st.view != nil {
				_ = st.view.Close()
				st.view = nil
			}
			delete(tx.collections, colName)
		} else {
			if st.view == nil && st.nativeIncarnation == 0 && st.legacyDomain == nil {
				delete(tx.collections, colName)
				continue
			}
			st.writes = nil
			st.hasWrites = false
			st.stagedCreated = false
			st.stagedDropped = false
			st.schemaAltered = false
			st.indexAltered = false
			st.meta = *st.origMeta.copy()
		}
	}
	// Discard nested savepoints created after the target, keeping target active.
	tx.savepoints = tx.savepoints[:idx+1]
	return nil
}

// ReleaseSavepoint destroys the most recently defined savepoint with the given
// name and any nested savepoints created after it, while preserving all staged
// writes.
func (tx *Transaction) ReleaseSavepoint(name string) error {
	if tx == nil {
		return ErrTxnClosed
	}
	if name == "" {
		return fmt.Errorf("%w: empty savepoint name", ErrSavepointNotFound)
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return ErrTxnClosed
	}

	idx := -1
	for i := len(tx.savepoints) - 1; i >= 0; i-- {
		if tx.savepoints[i].name == name {
			idx = i
			break
		}
	}
	if idx < 0 {
		return fmt.Errorf("%w: %q", ErrSavepointNotFound, name)
	}

	tx.savepoints = tx.savepoints[:idx]
	return nil
}

func (tx *Transaction) commitWithCommandWALIntent(ctx context.Context, replayIntent *backenddb.CommandWALIntent) error {
	if tx == nil {
		return ErrTxnClosed
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			_ = tx.Abort()
			return err
		}
	}

	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return ErrTxnClosed
	}
	if replayIntent == nil && tx.manager != nil {
		for name := range tx.collections {
			if tx.manager.CollectionRLSPolicy(name).Enabled {
				_ = tx.closeLocked(false)
				return ErrRLSMissingPrincipal
			}
		}
	}

	hasAnyWrites := false
	for _, st := range tx.collections {
		if st.stagedCreated || st.stagedDropped || st.schemaAltered {
			continue
		}
		if st.hasWrites && len(st.writes) > 0 {
			hasAnyWrites = true
			break
		}
	}

	// Read-only or no-write transaction: check read-set if TrackReadSet, then close.
	if !hasAnyWrites {
		if replayIntent != nil && tx.manager != nil && tx.manager.db != nil {
			if err := tx.manager.withCommandWALPublishCoordinatorForIntent(replayIntent, func() error {
				return tx.manager.db.PublishStagedCommandWALNoop(replayIntent, false)
			}); err != nil {
				_ = tx.closeLocked(false)
				return err
			}
			return tx.closeLocked(false)
		}
		if tx.shouldValidateReadOnlyCommitLocked() && tx.hasAnyReadsLocked() {
			m := tx.manager
			m.txnCommitMu.Lock()
			err := tx.validateReadOnlyConflictsLocked()
			m.txnCommitMu.Unlock()
			closeErr := tx.closeLocked(false)
			if err != nil {
				return err
			}
			return closeErr
		}
		return tx.closeLocked(false)
	}

	m := tx.manager
	if m.isClosing() {
		_ = tx.closeLocked(false)
		return backenddb.ErrClosed
	}

	m.txnCommitMu.Lock()
	defer m.txnCommitMu.Unlock()

	if m.isClosing() {
		_ = tx.closeLocked(true)
		return backenddb.ErrClosed
	}

	var err error
	if m.nativeJSON != nil {
		if replayIntent != nil {
			err = backenddb.ErrNativeSemanticUnsupported
		} else {
			err = tx.commitNativeLocked(ctx, false)
		}
	} else {
		err = tx.commitLegacyLocked(ctx, replayIntent, false)
	}

	if err != nil {
		_ = tx.closeLocked(true)
		return err
	}

	newSeq := m.txnSeq.Add(1)
	tx.recordCommittedKeysLocked(newSeq)
	if closeErr := tx.closeLocked(true); closeErr != nil {
		return &txnCommittedCleanupError{err: closeErr}
	}
	return nil
}

type txnCommittedCleanupError struct {
	err error
}

func (e *txnCommittedCleanupError) Error() string {
	return fmt.Sprintf("collections: transaction committed but cleanup failed: %v", e.err)
}

func (e *txnCommittedCleanupError) Unwrap() error {
	return e.err
}

func (e *txnCommittedCleanupError) CommitPublicationAccepted() bool {
	return true
}

func (tx *Transaction) closeLocked(commitMuHeld bool) error {
	if tx.closed {
		return nil
	}
	tx.closed = true
	var closeErr error
	for _, st := range tx.collections {
		if st.view != nil {
			closeErr = errors.Join(closeErr, st.view.Close())
			st.view = nil
		}
		st.writes = nil
		st.reads = nil
		st.snapExisted = nil
		st.snapDocCache = nil
		st.snapBaseSeq = nil
	}
	tx.collections = nil
	tx.savepoints = nil
	if tx.nativeCapture != nil {
		closeErr = errors.Join(closeErr, tx.nativeCapture.Close())
		tx.nativeCapture = nil
	}
	if tx.snap != nil {
		closeErr = errors.Join(closeErr, tx.snap.Close())
		tx.snap = nil
	}
	if tx.manager != nil {
		if len(tx.rowLocks) > 0 {
			if v, ok := txnManagerRowLocks.Load(tx.manager); ok {
				v.(*txnRowLockTable).releaseAll(tx, tx.rowLocks)
			}
			tx.rowLocks = nil
		}
		tx.hasRowLocks = false
		remaining := tx.manager.activeTxnCount.Add(-1)
		if remaining == 0 {
			if commitMuHeld {
				clear(tx.manager.txnKeyVer)
				clear(tx.manager.txnCollectionVer)
				tx.manager.txnEvictedSeq = 0
				txnManagerRowLocks.Delete(tx.manager)
			} else if tx.manager.txnCommitMu.TryLock() {
				if tx.manager.activeTxnCount.Load() == 0 {
					clear(tx.manager.txnKeyVer)
					clear(tx.manager.txnCollectionVer)
					tx.manager.txnEvictedSeq = 0
					txnManagerRowLocks.Delete(tx.manager)
				}
				tx.manager.txnCommitMu.Unlock()
			}
		}
	}
	return closeErr
}

func (tx *Transaction) ensureCollectionLocked(name string) (*txnCollectionState, error) {
	if tx.manager != nil && tx.manager.CollectionRLSPolicy(name).Enabled {
		return nil, ErrRLSMissingPrincipal
	}
	if tx.collections != nil {
		if st, ok := tx.collections[name]; ok {
			if st.stagedDropped {
				return nil, ErrCollectionNotFound
			}
			return st, nil
		}
	}
	col, err := tx.manager.OpenCollection(name)
	if err != nil {
		return nil, err
	}
	var (
		view              *CollectionReadView
		nativeIncarnation uint64
		nativeDocGen      uint64
		legacyDomain      *collectionWriteDomain
	)
	if tx.manager.nativeJSON != nil {
		view, err = col.openNativeReadViewFromCapture(tx.nativeCapture)
		if err != nil && !errors.Is(err, tree.ErrKeyNotFound) {
			return nil, err
		}
		if errors.Is(err, tree.ErrKeyNotFound) {
			view = nil
		} else if view != nil && view.nativeRead != nil && view.nativeRead.collection != nil {
			nativeIncarnation = view.nativeRead.collection.incarnation
			nativeDocGen = view.nativeRead.collection.documentGeneration
		}
		if nativeIncarnation == 0 {
			liveRead, liveErr := tx.manager.nativeJSON.Capture(name)
			if liveErr != nil {
				if view != nil {
					_ = view.Close()
				}
				if errors.Is(liveErr, ErrCollectionNotFound) || errors.Is(liveErr, tree.ErrKeyNotFound) {
					return nil, ErrTxnConflict
				}
				return nil, liveErr
			}
			if liveRead != nil {
				if liveRead.collection != nil {
					nativeIncarnation = liveRead.collection.incarnation
				}
				_ = liveRead.Close()
			}
			if nativeIncarnation == 0 {
				if view != nil {
					_ = view.Close()
				}
				return nil, ErrTxnConflict
			}
		}
	} else {
		legacyDomain = col.writeDomain
		if legacyDomain == nil || legacyDomain.dropped.Load() {
			return nil, ErrTxnConflict
		}
		catalog, err := col.catalogForSnapshot(tx.snap)
		if err != nil {
			return nil, err
		}
		if catalog != nil {
			view = newCollectionReadViewAtSnapshot(col, tx.snap, catalog, false, mappedresource.ScopeCollectionReadView)
		}
	}
	var meta CollectionMeta
	if view != nil {
		meta, err = view.Meta()
		if err != nil {
			_ = view.Close()
			return nil, err
		}
	} else {
		meta = col.Meta()
	}
	if tx.manager.nativeJSON == nil && normalizedDocumentFormat(meta.Options.DocumentFormat) == DocumentFormatTemplateV1 {
		if view != nil {
			_ = view.Close()
		}
		return nil, fmt.Errorf("%w: collection %q uses template-v1 document format not supported in legacy multi-document transactions", ErrTxnUnsupportedSchema, name)
	}
	if tx.manager.nativeJSON == nil && (columnStoreWriteEnabled(meta) || meta.Options.ColumnSidecars != nil) {
		if view != nil {
			_ = view.Close()
		}
		return nil, fmt.Errorf("%w: collection %q uses typed storage not yet supported in legacy multi-document transactions", ErrTxnUnsupportedSchema, name)
	}
	if columnStoreCanReconstructDocument(meta) || nativeColumnNeedsReconstruct(&meta) {
		if view != nil {
			_ = view.Close()
		}
		return nil, fmt.Errorf("%w: collection %q uses retained columnar storage not yet supported in multi-document transactions", ErrTxnUnsupportedSchema, name)
	}
	if (view != nil && view.catalog != nil && len(view.catalog.rootOverlays) > 0) || collectionMetaUsesIndexedOverlayRoots(meta) {
		if view != nil {
			_ = view.Close()
		}
		return nil, fmt.Errorf("%w: collection %q uses buffered indexed overlay roots not yet supported in multi-document transactions", ErrTxnUnsupportedSchema, name)
	}
	st := &txnCollectionState{
		name:              name,
		col:               col,
		view:              view,
		meta:              meta,
		origMeta:          *meta.copy(),
		nativeIncarnation: nativeIncarnation,
		nativeDocGen:      nativeDocGen,
		legacyDomain:      legacyDomain,
		existedInSnap:     true,
	}
	if tx.collections == nil {
		tx.collections = make(map[string]*txnCollectionState, 4)
	}
	tx.collections[name] = st
	return st, nil
}

func (tx *Transaction) readFromViewLocked(st *txnCollectionState, id, dst []byte) ([]byte, bool, error) {
	if st.stagedCreated || st.stagedDropped || st.view == nil {
		return dst[:0], false, nil
	}
	if st.view.nativeRead != nil {
		doc, err := st.view.nativeRead.Get(id)
		if err != nil {
			if errors.Is(err, tree.ErrKeyNotFound) {
				return dst[:0], false, nil
			}
			return dst[:0], false, err
		}
		if doc == nil {
			return dst[:0], false, nil
		}
		out := append(dst[:0], doc...)
		if out == nil {
			out = []byte{}
		}
		return out, true, nil
	}
	val, found, err := collectionGetAppendAtCatalogRoot(st.view.snapshot, st.view.catalog, st.view.catalog.primaryRootName, id, dst)
	if err != nil || !found {
		return dst[:0], false, err
	}
	if val == nil {
		val = []byte{}
	}
	return val, true, nil
}

func (tx *Transaction) scanViewLocked(st *txnCollectionState, visit func(DocumentRecord) (bool, error)) error {
	if st.stagedCreated || st.stagedDropped || st.view == nil {
		return nil
	}
	if st.view.nativeRead != nil {
		_, err := st.view.nativeRead.scanDocuments(nil, int(^uint(0)>>1), true, visit)
		return err
	}
	it, err := collectionIteratorAtCatalogRoot(st.view.snapshot, st.view.catalog, st.view.catalog.primaryRootName, nil, nil, false)
	if err != nil {
		return err
	}
	if it == nil {
		return nil
	}
	defer func() { _ = it.Close() }()
	for it.Valid() {
		id := it.Key()
		doc := it.Value()
		cont, cbErr := visit(DocumentRecord{ID: id, Document: doc})
		if cbErr != nil {
			return cbErr
		}
		if !cont {
			return nil
		}
		it.Next()
	}
	return it.Error()
}

func (tx *Transaction) keyExistsLocked(st *txnCollectionState, id []byte) (bool, error) {
	if st.writes != nil {
		if w, ok := st.writes[string(id)]; ok {
			return w.op == txnOpPut, nil
		}
	}
	_, found, err := tx.readFromViewLocked(st, id, nil)
	return found, err
}

func (tx *Transaction) captureSnapshotBaselineLocked(st *txnCollectionState, id []byte) error {
	if st.stagedCreated || st.stagedDropped {
		return nil
	}
	key := string(id)
	if st.snapExisted != nil {
		if _, captured := st.snapExisted[key]; captured {
			return nil
		}
	}
	doc, found, err := tx.readFromViewLocked(st, id, nil)
	if err != nil {
		return err
	}
	if st.snapExisted == nil {
		st.snapExisted = make(map[string]bool, 4)
		st.snapDocCache = make(map[string][]byte, 4)
		st.snapBaseSeq = make(map[string]uint64, 4)
	}
	st.snapExisted[key] = found
	st.snapBaseSeq[key] = tx.startSeq
	if found {
		st.snapDocCache[key] = cloneTxnDocumentBytes(doc)
	} else {
		st.snapDocCache[key] = nil
	}
	return nil
}

func (tx *Transaction) recordReadLocked(st *txnCollectionState, id []byte) {
	if st.reads == nil {
		st.reads = make(map[string]struct{}, 4)
	}
	key := string(id)
	if _, ok := st.reads[key]; !ok {
		st.reads[key] = struct{}{}
		_ = tx.captureSnapshotBaselineLocked(st, id)
	}
}

func (tx *Transaction) stageWriteLocked(st *txnCollectionState, w txnStagedWrite) {
	if st.writes == nil {
		st.writes = make(map[string]txnStagedWrite, 4)
	}
	key := string(w.docID)
	if prev, ok := st.writes[key]; ok && w.op == txnOpPut && w.changeOp == ChangeOpUpdate {
		if len(prev.priorDocument) > 0 {
			w.priorDocument = prev.priorDocument
		} else if prev.op == txnOpPut && prev.changeOp == ChangeOpReplace {
			w.changeOp = ChangeOpReplace
			w.priorDocument = nil
		}
	}
	st.writes[key] = w
	st.hasWrites = true
}

func (tx *Transaction) hasAnyReadsLocked() bool {
	for _, st := range tx.collections {
		if len(st.reads) > 0 || (tx.opts.Isolation == IsolationSerializable && st.scanned) {
			return true
		}
	}
	return false
}

func (tx *Transaction) checkCollectionVersionConflictLocked(colName string) bool {
	m := tx.manager
	if m.txnEvictedSeq > tx.startSeq {
		return true
	}
	if m.txnCollectionVer != nil {
		if ver, ok := m.txnCollectionVer[colName]; ok && ver > tx.startSeq {
			return true
		}
	}
	return false
}

func (tx *Transaction) checkKeyVersionConflictLocked(colName, docKey string) bool {
	m := tx.manager
	baseSeq := tx.startSeq
	if st := tx.collections[colName]; st != nil && st.snapBaseSeq != nil {
		if ks, ok := st.snapBaseSeq[docKey]; ok {
			baseSeq = ks
		}
	}
	if m.txnEvictedSeq > baseSeq {
		return true
	}
	if m.txnKeyVer != nil {
		if ver, ok := m.txnKeyVer[txnKeyID{collection: colName, docID: docKey}]; ok && ver > baseSeq {
			return true
		}
	}
	return false
}

func (tx *Transaction) recordCommittedKeysLocked(newSeq uint64) {
	m := tx.manager
	// If no other transaction is active, no transaction can observe an older
	// startSeq, so we do not need to retain key versions.
	if m.activeTxnCount.Load() <= 1 {
		return
	}
	if m.txnKeyVer == nil {
		m.txnKeyVer = make(map[txnKeyID]uint64, 64)
	}
	if m.txnCollectionVer == nil {
		m.txnCollectionVer = make(map[string]uint64, 16)
	}
	for colName, st := range tx.collections {
		if st.stagedCreated || st.stagedDropped || st.schemaAltered {
			m.txnCollectionVer[colName] = newSeq
			continue
		}
		if st.hasWrites && len(st.writes) > 0 {
			m.txnCollectionVer[colName] = newSeq
		}
		for docKey := range st.writes {
			if len(m.txnKeyVer) >= txnKeyVerMaxEntries {
				clear(m.txnKeyVer)
				m.txnEvictedSeq = newSeq
			}
			m.txnKeyVer[txnKeyID{collection: colName, docID: docKey}] = newSeq
		}
	}
}

func (tx *Transaction) validateReadOnlyConflictsLocked() error {
	m := tx.manager
	if m.isClosing() {
		return backenddb.ErrClosed
	}
	colNames := make([]string, 0, len(tx.collections))
	for colName, st := range tx.collections {
		checkScan := tx.opts.Isolation == IsolationSerializable && st.scanned
		if len(st.reads) == 0 && !checkScan {
			continue
		}
		colNames = append(colNames, colName)
		if checkScan && tx.checkCollectionVersionConflictLocked(colName) {
			return ErrTxnConflict
		}
		for docKey := range st.reads {
			if tx.checkKeyVersionConflictLocked(colName, docKey) {
				return ErrTxnConflict
			}
		}
	}
	if len(colNames) == 0 {
		return nil
	}
	sort.Strings(colNames)

	if m.nativeJSON != nil {
		ntx, err := m.nativeJSON.Begin(colNames[0], colNames[1:]...)
		if err != nil {
			if errors.Is(err, ErrCollectionNotFound) || errors.Is(err, tree.ErrKeyNotFound) {
				return ErrTxnConflict
			}
			return err
		}
		defer func() { _ = ntx.Close() }()

		for i := range ntx.bindings {
			b := &ntx.bindings[i]
			st := tx.collections[b.name]
			if st == nil || st.nativeIncarnation == 0 || b.incarnation != st.nativeIncarnation {
				return ErrTxnConflict
			}
			if tx.opts.Isolation == IsolationSerializable && st.scanned {
				if b.probe.collection == nil || b.probe.collection.documentGeneration != st.nativeDocGen {
					return ErrTxnConflict
				}
			}
		}
		for _, colName := range colNames {
			st := tx.collections[colName]
			for docKey := range st.reads {
				liveDoc, err := ntx.GetFrom(colName, []byte(docKey))
				if err != nil {
					if errors.Is(err, tree.ErrKeyNotFound) {
						liveDoc = nil
					} else {
						return err
					}
				}
				snapExists := st.snapExisted[docKey]
				snapDoc := st.snapDocCache[docKey]
				if snapExists != (liveDoc != nil) || (snapExists && !bytes.Equal(snapDoc, liveDoc)) {
					return ErrTxnConflict
				}
			}
		}
		return nil
	}

	for _, colName := range colNames {
		st := tx.collections[colName]
		domain := st.legacyDomain
		if domain == nil || domain.dropped.Load() || m.existingWriteDomainForCollection(colName) != domain {
			return ErrTxnConflict
		}
		if err := retryOrderedRootPublishConflict(st.col.flushBufferedWrites); err != nil {
			if domain.dropped.Load() || m.existingWriteDomainForCollection(colName) != domain {
				return ErrTxnConflict
			}
			return err
		}
	}
	liveSnap := m.db.AcquireSnapshot()
	if liveSnap == nil {
		return backenddb.ErrClosed
	}
	defer func() { _ = liveSnap.Close() }()

	for _, colName := range colNames {
		st := tx.collections[colName]
		domain := st.legacyDomain
		if domain == nil || domain.dropped.Load() || m.existingWriteDomainForCollection(colName) != domain {
			return ErrTxnConflict
		}
		cat, err := st.col.catalogForSnapshot(liveSnap)
		if err != nil {
			return err
		}
		if cat == nil {
			return ErrTxnConflict
		}
		if tx.opts.Isolation == IsolationSerializable && st.scanned {
			var snapPrimaryRoot uint64
			if st.view != nil && st.view.catalog != nil {
				snapPrimaryRoot = st.view.catalog.rootID(st.view.catalog.primaryRootName)
			}
			if cat.rootID(cat.primaryRootName) != snapPrimaryRoot {
				return ErrTxnConflict
			}
		}
		for docKey := range st.reads {
			var (
				liveDoc   []byte
				liveFound bool
			)
			if cat != nil {
				liveDoc, liveFound, err = collectionGetAppendAtCatalogRoot(liveSnap, cat, cat.primaryRootName, []byte(docKey), nil)
				if err != nil {
					return err
				}
			}
			snapExists := st.snapExisted[docKey]
			snapDoc := st.snapDocCache[docKey]
			if snapExists != liveFound || (snapExists && !bytes.Equal(snapDoc, liveDoc)) {
				return ErrTxnConflict
			}
		}
	}
	return nil
}

func (tx *Transaction) commitNativeLocked(ctx context.Context, validateOnly bool) error {
	writeColNames := make([]string, 0, len(tx.collections))
	boundColNames := make([]string, 0, len(tx.collections))
	boundCols := make(map[string]struct{}, len(tx.collections))
	for name, st := range tx.collections {
		if st.stagedCreated || st.stagedDropped || st.schemaAltered {
			continue
		}
		hasWrites := st.hasWrites && len(st.writes) > 0
		if hasWrites {
			writeColNames = append(writeColNames, name)
		}
		if hasWrites || (tx.shouldValidateReadsLocked() && (len(st.reads) > 0 || (tx.opts.Isolation == IsolationSerializable && st.scanned))) {
			boundColNames = append(boundColNames, name)
			boundCols[name] = struct{}{}
		}
	}
	sort.Strings(writeColNames)
	sort.Strings(boundColNames)

	// 1. Version-based conflict check (catches ABA, point-read, and serializable scan conflicts).
	for colName, st := range tx.collections {
		if st.stagedCreated || st.stagedDropped || st.schemaAltered {
			continue
		}
		for docKey := range st.writes {
			if tx.checkKeyVersionConflictLocked(colName, docKey) {
				return ErrTxnConflict
			}
		}
		if tx.opts.Isolation == IsolationSerializable && st.scanned {
			if tx.checkCollectionVersionConflictLocked(colName) {
				return ErrTxnConflict
			}
		}
		if tx.shouldValidateReadsLocked() {
			for docKey := range st.reads {
				if tx.checkKeyVersionConflictLocked(colName, docKey) {
					return ErrTxnConflict
				}
			}
		}
	}

	// 2. Open atomic NativeJSONTxn across all written and read-tracked collections
	// and verify every bound collection still has the exact same incarnation
	// (and documentGeneration for serializable scanned collections).
	ntx, err := tx.manager.nativeJSON.Begin(boundColNames[0], boundColNames[1:]...)
	if err != nil {
		if errors.Is(err, ErrCollectionNotFound) || errors.Is(err, tree.ErrKeyNotFound) {
			return ErrTxnConflict
		}
		return err
	}
	defer func() { _ = ntx.Close() }()

	for i := range ntx.bindings {
		b := &ntx.bindings[i]
		st := tx.collections[b.name]
		if st == nil || st.nativeIncarnation == 0 || b.incarnation != st.nativeIncarnation {
			return ErrTxnConflict
		}
		if tx.opts.Isolation == IsolationSerializable && st.scanned {
			if b.probe.collection == nil || b.probe.collection.documentGeneration != st.nativeDocGen {
				return ErrTxnConflict
			}
		}
	}

	// 3. Live-vs-snapshot conflict check (catches concurrent non-transactional writes
	// and drop/recreate of read-only touched collections). Read-only tracked collections
	// are bound in ntx and read via ntx.GetFrom so their read keys and catalog incarnations
	// become dependencies validated atomically by ntx.Commit().
	for colName, st := range tx.collections {
		if st.stagedCreated || st.stagedDropped || st.schemaAltered {
			continue
		}
		_, bound := boundCols[colName]
		var roLiveRead *NativeJSONRead
		if !bound {
			liveRead, capErr := tx.manager.nativeJSON.Capture(colName)
			if capErr != nil {
				if errors.Is(capErr, ErrCollectionNotFound) || errors.Is(capErr, tree.ErrKeyNotFound) {
					return ErrTxnConflict
				}
				return capErr
			}
			if liveRead == nil || liveRead.collection == nil || st.nativeIncarnation == 0 || liveRead.collection.incarnation != st.nativeIncarnation {
				if liveRead != nil {
					_ = liveRead.Close()
				}
				return ErrTxnConflict
			}
			roLiveRead = liveRead
		}
		checkKey := func(docKey string) error {
			var liveDoc []byte
			var liveErr error
			if bound {
				liveDoc, liveErr = ntx.GetFrom(colName, []byte(docKey))
			} else {
				liveDoc, liveErr = roLiveRead.Get([]byte(docKey))
			}
			if liveErr != nil {
				if errors.Is(liveErr, tree.ErrKeyNotFound) {
					liveDoc = nil
				} else {
					return liveErr
				}
			}
			snapExists := st.snapExisted[docKey]
			snapDoc := st.snapDocCache[docKey]
			if snapExists != (liveDoc != nil) || (snapExists && !bytes.Equal(snapDoc, liveDoc)) {
				return ErrTxnConflict
			}
			return nil
		}
		var checkErr error
		for docKey := range st.writes {
			if checkErr = checkKey(docKey); checkErr != nil {
				break
			}
		}
		if checkErr == nil && tx.shouldValidateReadsLocked() {
			for docKey := range st.reads {
				if _, alsoWritten := st.writes[docKey]; alsoWritten {
					continue
				}
				if checkErr = checkKey(docKey); checkErr != nil {
					break
				}
			}
		}
		if roLiveRead != nil {
			_ = roLiveRead.Close()
		}
		if checkErr != nil {
			return checkErr
		}
	}

	// 4. Replay net staged writes into NativeJSONTxn.
	stagedMutations := false
	for _, colName := range writeColNames {
		st := tx.collections[colName]
		var (
			insertIDs  [][]byte
			insertDocs [][]byte
			updates    []UpdateBatchItem
			deleteIDs  [][]byte
		)
		sortedKeys := make([]string, 0, len(st.writes))
		for k := range st.writes {
			sortedKeys = append(sortedKeys, k)
		}
		sort.Strings(sortedKeys)

		for _, k := range sortedKeys {
			w := st.writes[k]
			snapExists := st.snapExisted[k]
			switch w.op {
			case txnOpPut:
				if !snapExists {
					insertIDs = append(insertIDs, w.docID)
					insertDocs = append(insertDocs, w.document)
				} else {
					replacement := w.document
					updates = append(updates, UpdateBatchItem{
						DocumentID: w.docID,
						Update: func(current []byte) ([]byte, bool, error) {
							return replacement, true, nil
						},
					})
				}
			case txnOpDelete:
				if snapExists {
					deleteIDs = append(deleteIDs, w.docID)
				}
			}
		}
		if len(insertIDs) > 0 {
			stagedMutations = true
			if err := ntx.InsertBatchInto(colName, insertIDs, insertDocs); err != nil {
				return err
			}
		}
		if len(updates) > 0 {
			stagedMutations = true
			if _, err := ntx.UpdateBatchInto(colName, updates); err != nil {
				return err
			}
		}
		if len(deleteIDs) > 0 {
			stagedMutations = true
			if _, err := ntx.DeleteBatchFrom(colName, deleteIDs); err != nil {
				return err
			}
		}
	}

	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if !stagedMutations {
		return nil
	}
	if validateOnly {
		if err := ntx.finalizeNativeRows(false); err != nil {
			if errors.Is(err, backenddb.ErrTxnTooOld) || errors.Is(err, backenddb.ErrConcurrentModification) || errors.Is(err, ErrConcurrentMutation) || errors.Is(err, backenddb.ErrRootPublicationBasisMismatch) || errors.Is(err, ErrCollectionNotFound) {
				return ErrTxnConflict
			}
			return err
		}
		return nil
	}
	if tx.beforeNativeCommit != nil {
		tx.beforeNativeCommit()
	}
	csCaptured, csExclusive := tx.manager.enterChangeStreamCommit()
	defer tx.manager.exitChangeStreamCommit(csExclusive)
	err = ntx.Commit()
	if (err == nil || backenddb.CommitPublicationAccepted(err) || errors.Is(err, ErrCommitAmbiguous)) && csCaptured {
		tx.emitChangeStreamEventsLocked()
	}
	if err != nil {
		if errors.Is(err, backenddb.ErrTxnTooOld) || errors.Is(err, backenddb.ErrConcurrentModification) || errors.Is(err, ErrConcurrentMutation) || errors.Is(err, backenddb.ErrRootPublicationBasisMismatch) || errors.Is(err, ErrCollectionNotFound) {
			return ErrTxnConflict
		}
		return err
	}
	return nil
}

type txnLegacyCollectionCommit struct {
	col           *Collection
	meta          CollectionMeta
	catalog       *collectionCatalog
	plan          *directBufferedInsertPlan
	docCountDelta int64
	startIndex    int
	endIndex      int
}

func (tx *Transaction) commitLegacyLocked(ctx context.Context, replayIntent *backenddb.CommandWALIntent, validateOnly bool) error {
	m := tx.manager
	// Collect touched collections in deterministic sorted order.
	allNames := make([]string, 0, len(tx.collections))
	for name, st := range tx.collections {
		if st.stagedCreated || st.stagedDropped || st.schemaAltered {
			continue
		}
		allNames = append(allNames, name)
	}
	sort.Strings(allNames)

	// Acquire per-collection schema read locks and mutation locks in
	// deterministic sorted order (matching createIndexOnce's schemaMu ->
	// mutationMu -> domain.mu hierarchy) so concurrent schema mutations such
	// as CreateIndex cannot race with catalog capture and root publication.
	schemaUnlocks := make([]func(), 0, len(allNames))
	defer func() {
		for i := len(schemaUnlocks) - 1; i >= 0; i-- {
			schemaUnlocks[i]()
		}
	}()
	for _, name := range allNames {
		st := tx.collections[name]
		domain := st.legacyDomain
		if domain == nil || domain.dropped.Load() || m.existingWriteDomainForCollection(name) != domain {
			return ErrTxnConflict
		}
		schemaUnlocks = append(schemaUnlocks, st.col.lockCollectionSchemaRead())
	}

	mutationUnlocks := make([]collectionMutationUnlock, 0, len(allNames))
	defer func() {
		for i := len(mutationUnlocks) - 1; i >= 0; i-- {
			mutationUnlocks[i].Unlock()
		}
	}()
	for _, name := range allNames {
		st := tx.collections[name]
		domain := st.legacyDomain
		if domain == nil || domain.dropped.Load() || m.existingWriteDomainForCollection(name) != domain {
			return ErrTxnConflict
		}
		mutationUnlocks = append(mutationUnlocks, st.col.lockMutation())
	}

	// Verify every touched collection still has the same write-domain identity
	// (not dropped or replaced) before pre-flushing.
	for _, name := range allNames {
		st := tx.collections[name]
		domain := st.legacyDomain
		if domain == nil || domain.dropped.Load() || m.existingWriteDomainForCollection(name) != domain {
			return ErrTxnConflict
		}
		if err := retryOrderedRootPublishConflict(st.col.flushBufferedWrites); err != nil {
			if domain.dropped.Load() || m.existingWriteDomainForCollection(name) != domain {
				return ErrTxnConflict
			}
			return err
		}
	}

	// Acquire writeDomain.mu for all touched collections in deterministic sorted
	// order so no concurrent non-transactional write can interleave between
	// flush, liveSnap conflict check, atomic publish, and domain cache update.
	lockedDomains := make([]*collectionWriteDomain, 0, len(allNames))
	unlockDomains := func() {
		for i := len(lockedDomains) - 1; i >= 0; i-- {
			lockedDomains[i].mu.Unlock()
		}
		lockedDomains = lockedDomains[:0]
	}
	defer func() { unlockDomains() }()

	for {
		var asyncCol *Collection
		for _, name := range allNames {
			st := tx.collections[name]
			domain := st.legacyDomain
			if domain == nil || domain.dropped.Load() || m.existingWriteDomainForCollection(name) != domain {
				return ErrTxnConflict
			}
			domain.mu.Lock()
			lockedDomains = append(lockedDomains, domain)
			if domain.dropped.Load() || m.existingWriteDomainForCollection(name) != domain {
				return ErrTxnConflict
			}
			if domain.indexedAsyncFlushRunning() {
				asyncCol = st.col
				break
			}
		}
		if asyncCol != nil {
			unlockDomains()
			if err := retryOrderedRootPublishConflict(asyncCol.flushBufferedWrites); err != nil {
				return err
			}
			continue
		}
		break
	}

	// Re-flush any non-transactional writes that arrived before domain.mu.Lock().
	for _, name := range allNames {
		col := tx.collections[name].col
		if domain := col.writeDomain; domain != nil {
			if err := retryOrderedRootPublishConflict(func() error {
				return col.flushBufferedWritesLocked(domain)
			}); err != nil {
				return err
			}
		}
	}

	liveSnap := m.db.AcquireSnapshot()
	if liveSnap == nil {
		return backenddb.ErrClosed
	}
	defer func() { _ = liveSnap.Close() }()

	// 1. Conflict check across all written (and optionally read) keys.
	liveCatalogs := make(map[string]*collectionCatalog, len(allNames))
	for _, colName := range allNames {
		st := tx.collections[colName]
		cat, err := st.col.catalogForSnapshotWithWriteDomainLocked(liveSnap)
		if err != nil {
			return err
		}
		if cat == nil {
			return ErrTxnConflict
		}
		if normalizedDocumentFormat(cat.meta.Options.DocumentFormat) == DocumentFormatTemplateV1 {
			return fmt.Errorf("%w: collection %q uses template-v1 document format not supported in legacy multi-document transactions", ErrTxnUnsupportedSchema, colName)
		}
		if columnStoreWriteEnabled(cat.meta) || cat.meta.Options.ColumnSidecars != nil {
			return fmt.Errorf("%w: collection %q uses typed storage not yet supported in legacy multi-document transactions", ErrTxnUnsupportedSchema, colName)
		}
		if len(cat.rootOverlays) > 0 || collectionMetaUsesIndexedOverlayRoots(cat.meta) {
			return fmt.Errorf("%w: collection %q uses buffered indexed overlay roots not yet supported in legacy multi-document transactions", ErrTxnUnsupportedSchema, colName)
		}
		liveCatalogs[colName] = cat

		if tx.opts.Isolation == IsolationSerializable && st.scanned {
			if tx.checkCollectionVersionConflictLocked(colName) {
				return ErrTxnConflict
			}
			var snapPrimaryRoot uint64
			if st.view != nil && st.view.catalog != nil {
				snapPrimaryRoot = st.view.catalog.rootID(st.view.catalog.primaryRootName)
			}
			if cat.rootID(cat.primaryRootName) != snapPrimaryRoot {
				return ErrTxnConflict
			}
		}

		checkKey := func(docKey string) error {
			if tx.checkKeyVersionConflictLocked(colName, docKey) {
				return ErrTxnConflict
			}
			liveDoc, liveFound, err := collectionGetAppendAtCatalogRoot(liveSnap, cat, cat.primaryRootName, []byte(docKey), nil)
			if err != nil {
				return err
			}
			snapExists := st.snapExisted[docKey]
			snapDoc := st.snapDocCache[docKey]
			if snapExists != liveFound || (snapExists && !bytes.Equal(snapDoc, liveDoc)) {
				return ErrTxnConflict
			}
			return nil
		}

		for docKey := range st.writes {
			if err := checkKey(docKey); err != nil {
				return err
			}
		}
		if tx.shouldValidateReadsLocked() {
			for docKey := range st.reads {
				if _, alsoWritten := st.writes[docKey]; alsoWritten {
					continue
				}
				if err := checkKey(docKey); err != nil {
					return err
				}
			}
		}
	}

	// 2. Build sorted root deltas for each written collection.
	var (
		allOrdered     []backenddb.OrderedRootDeltaBatchPublishInput
		allRootNames   []string
		commits        []txnLegacyCollectionCommit
		batchesToClose []*batch.Batch
		txnBatches     []commitlog.CollectionTxnBatch
	)
	defer func() {
		for _, b := range batchesToClose {
			_ = b.Close()
		}
	}()

	for _, colName := range allNames {
		st := tx.collections[colName]
		if !st.hasWrites || len(st.writes) == 0 {
			continue
		}
		cat := liveCatalogs[colName]
		meta := cat.meta
		planner, err := nativeJSONInsertPlanner(meta)
		if err != nil {
			return err
		}
		runtimes, err := planner.indexRuntimes()
		if err != nil {
			return err
		}

		sortedKeys := make([]string, 0, len(st.writes))
		for k := range st.writes {
			sortedKeys = append(sortedKeys, k)
		}
		sort.Strings(sortedKeys)

		changed := make([]preparedBatchUpdate, 0, len(sortedKeys))
		replacedIDs := make(map[string]struct{}, len(sortedKeys))
		var docCountDelta int64

		for idx, k := range sortedKeys {
			w := st.writes[k]
			snapExists := st.snapExisted[k]
			snapDoc := st.snapDocCache[k]

			if w.op == txnOpDelete && !snapExists {
				// Inserted then deleted within the same transaction -> net no-op.
				continue
			}

			var item preparedBatchUpdate
			item.itemIndex = idx
			item.documentID = w.docID
			if snapExists {
				replacedIDs[k] = struct{}{}
				item.oldPrimaryValue = snapDoc
				if len(runtimes) > 0 {
					oldState, err := orderedIndexStateForDocument(snapDoc, runtimes, planner.options)
					if err != nil {
						return err
					}
					item.oldState = oldState
				}
			}

			if w.op == txnOpPut {
				if !snapExists {
					docCountDelta++
				}
				doc := cloneTxnDocumentBytes(w.document)
				item.document = doc
				item.primaryDocument = doc
				item.hasPrimaryDocument = true
				if len(runtimes) > 0 {
					newState, err := orderedIndexStateForDocument(w.document, runtimes, planner.options)
					if err != nil {
						return err
					}
					item.newState = newState
				}
			} else if snapExists {
				docCountDelta--
			}

			if len(runtimes) > 0 {
				item.indexStateChanged = !orderedDocumentIndexStatesEqual(item.oldState, item.newState)
				for rIdx := range runtimes {
					if orderedDocumentIndexRuntimeChanged(item.oldState, item.newState, rIdx) {
						if rIdx < 64 {
							item.changedIndexes |= uint64(1) << uint(rIdx)
						}
					}
				}
			}

			changed = append(changed, item)
		}

		if len(changed) == 0 {
			continue
		}
		if !validateOnly && m.db.CommandWALEnabled() && replayIntent == nil {
			var (
				puts    []commitlog.CollectionDocument
				deletes [][]byte
			)
			for i := range changed {
				if changed[i].hasPrimaryDocument {
					puts = append(puts, commitlog.CollectionDocument{
						ID:       changed[i].documentID,
						Document: changed[i].primaryDocument,
					})
				} else {
					deletes = append(deletes, changed[i].documentID)
				}
			}
			txnBatches = append(txnBatches, commitlog.CollectionTxnBatch{
				Collection: colName,
				Puts:       puts,
				Deletes:    deletes,
			})
		}

		// Validate unique secondary index constraints against both intra-txn
		// writes and existing persisted secondary index roots.
		if len(cat.meta.TextIndexes) > 0 {
			return fmt.Errorf("%w: collection %q has text indexes not yet supported in legacy multi-document transactions", ErrTxnUnsupportedSchema, colName)
		}
		if err := validateTxnUniqueIndexes(liveSnap, cat, colName, runtimes, changed, replacedIDs); err != nil {
			return err
		}
		if validateOnly {
			continue
		}

		plan, err := buildNativeCRUDFinalPlan(colName, planner.options, runtimes, changed, len(changed), 2+len(runtimes))
		if err != nil {
			return err
		}

		startIdx := len(allOrdered)

		// Primary root delta batch.
		primaryBatch, err := directEntriesToBatch(plan.primaryEntries)
		if err != nil {
			return err
		}
		batchesToClose = append(batchesToClose, primaryBatch)
		allOrdered = append(allOrdered, backenddb.OrderedRootDeltaBatchPublishInput{
			BaseRoot:             cat.rootID(plan.primaryRootName),
			Delta:                primaryBatch,
			StoragePolicy:        planner.options.dataStoragePolicy,
			CheckInlineThreshold: true,
		})
		allRootNames = append(allRootNames, plan.primaryRootName)

		// Index state root delta batch (if any).
		if len(plan.indexStateEntries) > 0 {
			stateBatch, err := directEntriesToBatch(plan.indexStateEntries)
			if err != nil {
				return err
			}
			batchesToClose = append(batchesToClose, stateBatch)
			allOrdered = append(allOrdered, backenddb.OrderedRootDeltaBatchPublishInput{
				BaseRoot:             cat.rootID(plan.indexStateRootName),
				Delta:                stateBatch,
				StoragePolicy:        planner.options.indexStateStoragePolicy,
				CheckInlineThreshold: true,
			})
			allRootNames = append(allRootNames, plan.indexStateRootName)
		}

		// Secondary index root delta batches.
		for i := range plan.secondaryRootPlans {
			sec := &plan.secondaryRootPlans[i]
			secBatch, err := secondaryEntriesToBatch(sec.entries)
			if err != nil {
				return err
			}
			batchesToClose = append(batchesToClose, secBatch)
			allOrdered = append(allOrdered, backenddb.OrderedRootDeltaBatchPublishInput{
				BaseRoot:             cat.rootID(sec.rootName),
				Delta:                secBatch,
				StoragePolicy:        runtimes[sec.runtimeIdx].def.storagePolicy,
				CheckInlineThreshold: true,
			})
			allRootNames = append(allRootNames, sec.rootName)
		}

		commits = append(commits, txnLegacyCollectionCommit{
			col:           st.col,
			meta:          meta,
			catalog:       cat,
			plan:          plan,
			docCountDelta: docCountDelta,
			startIndex:    startIdx,
			endIndex:      len(allOrdered),
		})
	}

	if validateOnly {
		return nil
	}

	if len(allOrdered) == 0 {
		if replayIntent != nil {
			return m.withCommandWALPublishCoordinatorForIntent(replayIntent, func() error {
				return m.db.PublishStagedCommandWALNoop(replayIntent, false)
			})
		}
		return nil
	}

	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}

	// 3. Single atomic COW B+Tree + system catalog commit across ALL collections.
	countCoords := make([]*collectionSchemaCoordinator, len(commits))
	for i := range commits {
		if commits[i].docCountDelta == 0 {
			continue
		}
		if coord := commits[i].col.collectionSchemaCoordinator(); coord != nil {
			coord.liveDocCount.beginMutation()
			countCoords[i] = coord
		}
	}
	var (
		newSystemRoot uint64
		newRootIDs    []uint64
		publishErr    error
		published     bool
	)
	defer func() {
		for i, coord := range countCoords {
			if coord == nil {
				continue
			}
			if published {
				coord.liveDocCount.endMutation(commits[i].docCountDelta)
			} else if publishErr != nil && (backenddb.CommitPublicationAccepted(publishErr) || errors.Is(publishErr, ErrCommitAmbiguous)) {
				coord.liveDocCount.endMutationInvalidate()
			} else {
				coord.liveDocCount.endMutationNoop()
			}
		}
	}()
	buildSystemDelta := func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
		if len(rootIDs) != len(allRootNames) {
			return nil, fmt.Errorf("collections: txn root count mismatch: got %d want %d", len(rootIDs), len(allRootNames))
		}
		updates := make(map[string][]byte, len(allRootNames)+len(commits))
		for i, rootName := range allRootNames {
			updates[systemCollectionRootKey(rootName)] = encodeRootID(rootIDs[i])
		}
		for _, c := range commits {
			cRootNames := allRootNames[c.startIndex:c.endIndex]
			if err := c.col.addDocumentMutationGenerationUpdate(updates, c.meta, cRootNames); err != nil {
				return nil, err
			}
		}
		return buildSystemDeltaIterator(updates)
	}
	var intent *backenddb.CommandWALIntent
	if m.db.CommandWALEnabled() || replayIntent != nil {
		intent = replayIntent
		if intent == nil {
			payload, err := commitlog.EncodeCollectionTxnBatchPayload(txnBatches)
			if err != nil {
				return err
			}
			intent, err = m.db.NewTrustedCommandWALIntent(
				commitlog.CommandKindCollectionTxnBatch,
				commitlog.CommandScopeCollection,
				commitlog.PayloadFormatCollectionTxnBatchV1,
				payload,
			)
			if err != nil {
				return err
			}
		}
	}
	func() {
		var csCaptured bool
		if replayIntent == nil {
			var csExclusive bool
			csCaptured, csExclusive = m.enterChangeStreamCommit()
			defer m.exitChangeStreamCommit(csExclusive)
		}
		if intent != nil {
			publishErr = retryOrderedRootPublishConflict(func() error {
				return m.withCommandWALPublishCoordinatorForIntent(intent, func() error {
					var pubErr error
					newSystemRoot, newRootIDs, pubErr = m.db.PublishStagedOrderedRootDeltaBatchGroupWithCommandWALAndSystemDeltaBuilder(
						allOrdered,
						intent,
						buildSystemDelta,
					)
					return pubErr
				})
			})
		} else {
			publishErr = retryOrderedRootPublishConflict(func() error {
				var pubErr error
				newSystemRoot, newRootIDs, pubErr = m.db.PublishOrderedRootDeltaBatchGroupWithSystemDeltaBuilder(
					allOrdered,
					buildSystemDelta,
				)
				return pubErr
			})
		}
		if replayIntent == nil && (publishErr == nil || backenddb.CommitPublicationAccepted(publishErr) || errors.Is(publishErr, ErrCommitAmbiguous)) && csCaptured {
			tx.emitChangeStreamEventsLocked()
		}
	}()
	if publishErr != nil {
		return publishErr
	}
	published = true

	// 4. Refresh cached catalogs on all touched collections.
	for _, c := range commits {
		cRootNames := allRootNames[c.startIndex:c.endIndex]
		cRootIDs := newRootIDs[c.startIndex:c.endIndex]
		nextCatalog := cloneCatalogWithRootUpdates(c.catalog, c.meta, cRootNames, cRootIDs)
		c.col.rememberCatalogAtSystemRoot(newSystemRoot, nextCatalog)
		if domain := c.col.writeDomain; domain != nil {
			domain.loaded = true
			domain.meta = c.meta
			domain.catalog = nextCatalog
			domain.baseCommitSeq = c.col.commitSeqForSystemRoot(newSystemRoot)
			domain.baseSystemRoot = newSystemRoot
			domain.primaryRoot = nextCatalog.rootID(collectionPrimaryRootName(c.meta.Name))
			domain.publishCatalogCacheLocked()
		}
	}

	return nil
}

func directEntriesToBatch(entries []directBufferedRootEntry) (*batch.Batch, error) {
	b := batch.New(nil, int(^uint(0)>>1))
	for i := range entries {
		e := &entries[i]
		if e.flags&node.FlagTombstone != 0 {
			if err := b.Delete(e.key); err != nil {
				_ = b.Close()
				return nil, err
			}
		} else {
			if err := b.Set(e.key, e.value); err != nil {
				_ = b.Close()
				return nil, err
			}
		}
	}
	return b, nil
}

func secondaryEntriesToBatch(entries []directBufferedSecondaryRootEntry) (*batch.Batch, error) {
	b := batch.New(nil, int(^uint(0)>>1))
	for i := range entries {
		e := &entries[i]
		if e.tombstone {
			if err := b.Delete(e.key); err != nil {
				_ = b.Close()
				return nil, err
			}
		} else {
			if err := b.Set(e.key, nil); err != nil {
				_ = b.Close()
				return nil, err
			}
		}
	}
	return b, nil
}

func validateTxnUniqueIndexes(
	snap *backenddb.Snapshot,
	cat *collectionCatalog,
	colName string,
	runtimes []indexRuntime,
	changed []preparedBatchUpdate,
	replacedIDs map[string]struct{},
) error {
	for rIdx, r := range runtimes {
		if !r.def.unique {
			continue
		}
		seen := make(map[string]struct{}, len(changed))
		rootName := collectionSecondaryRootName(colName, r.def.name)
		rootID := cat.rootID(rootName)
		for i := range changed {
			item := &changed[i]
			if item.document == nil {
				continue
			}
			vals := item.newState.valuesAt(rIdx)
			for _, encodedVal := range vals {
				k := string(encodedVal)
				if _, dup := seen[k]; dup {
					return ErrUniqueIndexConflict
				}
				seen[k] = struct{}{}
				if rootID == 0 {
					continue
				}
				// Probe persisted unique index using the canonical secondary index key prefix.
				_, prefix, err := appendIndexValuePrefixSlice(make([]byte, 0, 2+len(encodedVal)), encodedVal)
				if err != nil {
					return err
				}
				it, err := collectionIteratorAtCatalogRoot(snap, cat, rootName, prefix, prefixEnd(prefix), true)
				if err != nil {
					return err
				}
				if it != nil {
					for it.Valid() {
						key := it.Key()
						if !bytes.HasPrefix(key, prefix) {
							break
						}
						ownerID, idErr := indexKeyDocumentID(r.def.valueType, key)
						if idErr != nil {
							_ = it.Close()
							return idErr
						}
						if !it.IsDeleted() {
							if _, willBeReplaced := replacedIDs[string(ownerID)]; !willBeReplaced {
								_ = it.Close()
								return ErrUniqueIndexConflict
							}
						}
						it.Next()
					}
					iterErr := it.Error()
					_ = it.Close()
					if iterErr != nil {
						return iterErr
					}
				}
			}
		}
	}
	return nil
}

func retryOrderedRootPublishConflict(fn func() error) error {
	const maxAttempts = 16
	var err error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		err = fn()
		if err == nil || !isRetriableOrderedRootPublishConflict(err) {
			return err
		}
	}
	return err
}

func (tx *Transaction) emitChangeStreamEventsLocked() {
	if tx == nil || tx.manager == nil || !tx.manager.changeStreamEnabled() || len(tx.collections) == 0 {
		return
	}
	colNames := make([]string, 0, len(tx.collections))
	for name, st := range tx.collections {
		if st != nil && st.hasWrites && len(st.writes) > 0 {
			colNames = append(colNames, name)
		}
	}
	if len(colNames) == 0 {
		return
	}
	sort.Strings(colNames)
	var drafts []changeEventDraft
	for _, colName := range colNames {
		st := tx.collections[colName]
		keys := make([]string, 0, len(st.writes))
		for k := range st.writes {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		format := st.meta.Options.DocumentFormat
		if format == "" {
			format = DocumentFormatJSON
		}
		for _, k := range keys {
			w := st.writes[k]
			existed := st.snapExisted[k]
			switch w.op {
			case txnOpPut:
				op := ChangeOpInsert
				var priorDoc []byte
				if existed {
					if w.changeOp == ChangeOpUpdate {
						op = ChangeOpUpdate
						priorDoc = w.priorDocument
					} else {
						op = ChangeOpReplace
					}
				}
				drafts = append(drafts, changeEventDraft{
					op:             op,
					collection:     colName,
					docID:          w.docID,
					fullDocument:   w.document,
					priorDocument:  priorDoc,
					documentFormat: format,
				})
			case txnOpDelete:
				if existed {
					drafts = append(drafts, changeEventDraft{
						op:             ChangeOpDelete,
						collection:     colName,
						docID:          w.docID,
						documentFormat: format,
					})
				}
			}
		}
	}
	if len(drafts) > 0 {
		tx.manager.emitChangeEvents(drafts)
	}
}

// CollectionExistsInTx reports whether collectionName currently exists within
// this transaction's view (accounting for staged CREATE/DROP TABLE DDL).
func (tx *Transaction) CollectionExistsInTx(collectionName string) (bool, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return false, ErrTxnClosed
	}
	if tx.collections != nil {
		if st, ok := tx.collections[collectionName]; ok {
			return !st.stagedDropped, nil
		}
	}
	if _, err := tx.manager.OpenCollection(collectionName); err == nil {
		return true, nil
	} else if errors.Is(err, ErrCollectionNotFound) {
		return false, nil
	} else {
		return false, err
	}
}

// StageCreateCollection stages a new collection in the transaction's overlay
// catalog without mutating CollectionManager until commit.
func (tx *Transaction) StageCreateCollection(meta CollectionMeta) error {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return ErrTxnClosed
	}
	if tx.opts.ReadOnly {
		return ErrTxnReadOnly
	}
	if err := ValidateCollectionName(meta.Name); err != nil {
		return err
	}
	if tx.manager.nativeJSON == nil && normalizedDocumentFormat(meta.Options.DocumentFormat) == DocumentFormatTemplateV1 {
		return fmt.Errorf("%w: collection %q uses template-v1 document format not supported in legacy multi-document transactions", ErrTxnUnsupportedSchema, meta.Name)
	}
	if tx.manager.nativeJSON == nil && (columnStoreWriteEnabled(meta) || meta.Options.ColumnSidecars != nil) {
		return fmt.Errorf("%w: collection %q uses typed storage not yet supported in legacy multi-document transactions", ErrTxnUnsupportedSchema, meta.Name)
	}
	if columnStoreCanReconstructDocument(meta) || nativeColumnNeedsReconstruct(&meta) {
		return fmt.Errorf("%w: collection %q uses retained columnar storage not yet supported in multi-document transactions", ErrTxnUnsupportedSchema, meta.Name)
	}
	if collectionMetaUsesIndexedOverlayRoots(meta) {
		return fmt.Errorf("%w: collection %q uses buffered indexed overlay roots not yet supported in multi-document transactions", ErrTxnUnsupportedSchema, meta.Name)
	}

	if tx.collections != nil {
		if st, ok := tx.collections[meta.Name]; ok {
			if !st.stagedDropped {
				return fmt.Errorf("collections: collection %q already exists", meta.Name)
			}
			st.stagedDropped = false
			st.stagedCreated = true
			st.schemaAltered = false
			st.indexAltered = false
			st.meta = *meta.copy()
			st.writes = nil
			st.hasWrites = false
			return nil
		}
	}
	if _, err := tx.manager.OpenCollection(meta.Name); err == nil {
		return fmt.Errorf("collections: collection %q already exists", meta.Name)
	} else if !errors.Is(err, ErrCollectionNotFound) {
		return err
	}
	if tx.collections == nil {
		tx.collections = make(map[string]*txnCollectionState, 4)
	}
	tx.collections[meta.Name] = &txnCollectionState{
		name:          meta.Name,
		meta:          *meta.copy(),
		origMeta:      *meta.copy(),
		stagedCreated: true,
		existedInSnap: false,
	}
	return nil
}

// StageDropCollection stages a collection drop in the transaction's overlay
// catalog without mutating CollectionManager until commit.
func (tx *Transaction) StageDropCollection(name string) error {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return ErrTxnClosed
	}
	if tx.opts.ReadOnly {
		return ErrTxnReadOnly
	}
	if tx.collections != nil {
		if st, ok := tx.collections[name]; ok {
			if st.stagedDropped {
				return ErrCollectionNotFound
			}
			st.stagedDropped = true
			st.stagedCreated = false
			st.schemaAltered = false
			st.indexAltered = false
			st.writes = nil
			st.hasWrites = false
			return nil
		}
	}
	st, err := tx.ensureCollectionLocked(name)
	if err != nil {
		if errors.Is(err, ErrTxnUnsupportedSchema) {
			col, oErr := tx.manager.OpenCollection(name)
			if oErr != nil {
				return oErr
			}
			meta := col.Meta()
			if tx.collections == nil {
				tx.collections = make(map[string]*txnCollectionState, 4)
			}
			tx.collections[name] = &txnCollectionState{
				name:          name,
				col:           col,
				meta:          meta,
				origMeta:      *meta.copy(),
				existedInSnap: true,
				stagedDropped: true,
			}
			return nil
		}
		return err
	}
	st.stagedDropped = true
	st.stagedCreated = false
	st.schemaAltered = false
	st.indexAltered = false
	st.writes = nil
	st.hasWrites = false
	return nil
}

// StageIndexMeta updates the staged index definitions on CollectionMeta for
// collectionName without marking the table's row schema as rewritten.
func (tx *Transaction) StageIndexMeta(collectionName string, newMeta CollectionMeta) error {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return ErrTxnClosed
	}
	if tx.opts.ReadOnly {
		return ErrTxnReadOnly
	}
	st, err := tx.ensureCollectionLocked(collectionName)
	if err != nil {
		return err
	}
	st.meta = *newMeta.copy()
	st.indexAltered = true
	return nil
}

// StageAlterMeta updates the staged CollectionMeta for collectionName within
// this transaction without mutating CollectionManager until commit.
func (tx *Transaction) StageAlterMeta(collectionName string, newMeta CollectionMeta) error {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return ErrTxnClosed
	}
	if tx.opts.ReadOnly {
		return ErrTxnReadOnly
	}
	st, err := tx.ensureCollectionLocked(collectionName)
	if err != nil {
		return err
	}
	st.meta = *newMeta.copy()
	st.schemaAltered = true
	return nil
}

// StageReplaceAllDocuments replaces the transaction's visible document set for
// collectionName with docs (used when ALTER TABLE rewrites existing rows).
func (tx *Transaction) StageReplaceAllDocuments(collectionName string, docs []DocumentRecord) error {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return ErrTxnClosed
	}
	if tx.opts.ReadOnly {
		return ErrTxnReadOnly
	}
	st, err := tx.ensureCollectionLocked(collectionName)
	if err != nil {
		return err
	}
	var snapIDs [][]byte
	if err := tx.scanViewLocked(st, func(rec DocumentRecord) (bool, error) {
		snapIDs = append(snapIDs, append([]byte(nil), rec.ID...))
		return true, nil
	}); err != nil {
		return err
	}
	st.writes = make(map[string]txnStagedWrite, len(docs)+len(snapIDs))
	st.hasWrites = false
	for _, id := range snapIDs {
		if err := tx.captureSnapshotBaselineLocked(st, id); err != nil {
			return err
		}
		tx.stageWriteLocked(st, txnStagedWrite{
			op:       txnOpDelete,
			changeOp: ChangeOpDelete,
			docID:    id,
		})
	}
	for _, rec := range docs {
		if err := tx.captureSnapshotBaselineLocked(st, rec.ID); err != nil {
			return err
		}
		tx.stageWriteLocked(st, txnStagedWrite{
			op:       txnOpPut,
			changeOp: ChangeOpReplace,
			docID:    append([]byte(nil), rec.ID...),
			document: cloneTxnDocumentBytes(rec.Document),
		})
	}
	return nil
}

// HasStagedDDL reports whether this transaction has any staged DDL changes
// (created, dropped, or schema-altered collections).
func (tx *Transaction) HasStagedDDL() bool {
	if tx == nil {
		return false
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	for _, st := range tx.collections {
		if st.stagedCreated || st.stagedDropped || st.schemaAltered || st.indexAltered {
			return true
		}
	}
	return false
}

// IsStagedCreated reports whether name was created (or dropped and recreated)
// within this transaction's uncommitted DDL overlay.
func (tx *Transaction) IsStagedCreated(name string) bool {
	if tx == nil || name == "" {
		return false
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed || tx.collections == nil {
		return false
	}
	st, ok := tx.collections[name]
	return ok && st.stagedCreated
}

// StagedDDLCollections returns a deterministic sorted snapshot of all
// collections with staged DDL state in this transaction.
func (tx *Transaction) StagedDDLCollections() []TxnStagedDDLState {
	if tx == nil {
		return nil
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	var out []TxnStagedDDLState
	for _, st := range tx.collections {
		if !st.stagedCreated && !st.stagedDropped && !st.schemaAltered && !st.indexAltered {
			continue
		}
		out = append(out, TxnStagedDDLState{
			Name:          st.name,
			Meta:          *st.meta.copy(),
			OrigMeta:      *st.origMeta.copy(),
			StagedCreated: st.stagedCreated,
			StagedDropped: st.stagedDropped,
			SchemaAltered: st.schemaAltered,
			IndexAltered:  st.indexAltered,
			ExistedInSnap: st.existedInSnap,
			HasWrites:     st.hasWrites && len(st.writes) > 0,
		})
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].Name < out[j].Name
	})
	return out
}

// BindCreatedCollection binds a newly created live collection in CollectionManager
// to its staged txnCollectionState during transactional DDL commit so subsequent
// Transaction.Commit can atomically publish all staged writes into it.
func (tx *Transaction) BindCreatedCollection(name string) error {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return ErrTxnClosed
	}
	st, ok := tx.collections[name]
	if !ok {
		return ErrCollectionNotFound
	}
	col, err := tx.manager.OpenCollection(name)
	if err != nil {
		return err
	}
	if tx.manager.nativeJSON != nil {
		liveRead, liveErr := tx.manager.nativeJSON.Capture(name)
		if liveErr != nil {
			return liveErr
		}
		if liveRead != nil {
			if liveRead.collection != nil {
				st.nativeIncarnation = liveRead.collection.incarnation
			}
			_ = liveRead.Close()
		}
		if st.nativeIncarnation == 0 {
			return ErrTxnConflict
		}
	} else {
		domain := col.writeDomain
		if domain == nil || domain.dropped.Load() {
			return ErrTxnConflict
		}
		st.legacyDomain = domain
	}
	st.col = col
	if st.view != nil {
		_ = st.view.Close()
		st.view = nil
	}
	st.stagedCreated = false
	st.schemaAltered = false
	st.existedInSnap = false
	if len(st.writes) > 0 {
		st.snapExisted = make(map[string]bool, len(st.writes))
		st.snapDocCache = make(map[string][]byte, len(st.writes))
		for k := range st.writes {
			st.snapExisted[k] = false
			st.snapDocCache[k] = nil
		}
	}
	return nil
}

// ClearCollectionForCommit removes collectionName from the transaction's commit
// set after its staged DDL/DML publication has already been applied atomically.
func (tx *Transaction) ClearCollectionForCommit(name string) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if st, ok := tx.collections[name]; ok {
		if st.view != nil {
			_ = st.view.Close()
			st.view = nil
		}
		delete(tx.collections, name)
	}
}

// CheckCollectionUnchanged verifies that an existing collection touched by
// staged DDL still has the same live identity/incarnation it had when captured.
func (tx *Transaction) CheckCollectionUnchanged(name string) error {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return ErrTxnClosed
	}
	st, ok := tx.collections[name]
	if !ok || !st.existedInSnap {
		return nil
	}
	if tx.manager.nativeJSON != nil {
		liveRead, err := tx.manager.nativeJSON.Capture(name)
		if err != nil {
			if errors.Is(err, ErrCollectionNotFound) || errors.Is(err, tree.ErrKeyNotFound) {
				return ErrTxnConflict
			}
			return err
		}
		var liveInc uint64
		if liveRead != nil {
			if liveRead.collection != nil {
				liveInc = liveRead.collection.incarnation
			}
			_ = liveRead.Close()
		}
		if st.nativeIncarnation != 0 && liveInc != st.nativeIncarnation {
			return ErrTxnConflict
		}
		return nil
	}
	if st.legacyDomain != nil {
		if st.legacyDomain.dropped.Load() || tx.manager.existingWriteDomainForCollection(name) != st.legacyDomain {
			return ErrTxnConflict
		}
	}
	return nil
}
