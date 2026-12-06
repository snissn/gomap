package collections

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/tree"
)

// ChangeOperationType identifies the mutation represented by a ChangeEvent.
type ChangeOperationType string

const (
	ChangeOpInsert       ChangeOperationType = "insert"
	ChangeOpUpdate       ChangeOperationType = "update"
	ChangeOpReplace      ChangeOperationType = "replace"
	ChangeOpDelete       ChangeOperationType = "delete"
	ChangeOpDrop         ChangeOperationType = "drop"
	ChangeOpDropDatabase ChangeOperationType = "dropDatabase"
	ChangeOpRename       ChangeOperationType = "rename"
	ChangeOpInvalidate   ChangeOperationType = "invalidate"
)

const (
	changeResumeTokenVersion   byte = 1
	changeResumeTokenByteLen        = 1 + 8 + 4 // version + LSN (uint64) + OpIndex (uint32)
	defaultChangeStreamHistory      = 4096
	defaultChangeStreamBuffer       = 256

	systemChangeStreamPrefix      = "collections/changestream/"
	systemChangeStreamMetaKey     = systemChangeStreamPrefix + "meta"
	systemChangeStreamEventPrefix = systemChangeStreamPrefix + "ev/"
)

var (
	// ErrChangeStreamHistoryLost is returned when a requested resume token
	// predates the oldest retained change-stream history or refers to a
	// position not present in retained history.
	ErrChangeStreamHistoryLost = errors.New("collections: change stream history lost")

	// ErrChangeStreamInvalidToken is returned when a resume token cannot be
	// decoded or is structurally invalid.
	ErrChangeStreamInvalidToken = errors.New("collections: invalid change stream resume token")

	// ErrChangeStreamClosed is returned when reading from a closed ChangeStream.
	ErrChangeStreamClosed = errors.New("collections: change stream closed")
)

// ChangeResumeToken uniquely and monotonically identifies a committed change
// event as (LSN, OpIndex). Its canonical binary and hex encodings preserve
// exact lexicographical commit order.
type ChangeResumeToken struct {
	LSN     uint64 `json:"lsn"`
	OpIndex uint32 `json:"opIndex"`
}

// IsZero reports whether the token is the zero value.
func (t ChangeResumeToken) IsZero() bool {
	return t.LSN == 0 && t.OpIndex == 0
}

// Compare orders t against other (-1 if t < other, 0 if equal, +1 if t > other).
func (t ChangeResumeToken) Compare(other ChangeResumeToken) int {
	if t.LSN < other.LSN {
		return -1
	}
	if t.LSN > other.LSN {
		return 1
	}
	if t.OpIndex < other.OpIndex {
		return -1
	}
	if t.OpIndex > other.OpIndex {
		return 1
	}
	return 0
}

// EncodeBytes encodes the token into its canonical 13-byte big-endian form.
func (t ChangeResumeToken) EncodeBytes() []byte {
	var buf [changeResumeTokenByteLen]byte
	buf[0] = changeResumeTokenVersion
	binary.BigEndian.PutUint64(buf[1:9], t.LSN)
	binary.BigEndian.PutUint32(buf[9:13], t.OpIndex)
	return buf[:]
}

// EncodeHex encodes the token into its canonical 26-character lowercase hex form.
func (t ChangeResumeToken) EncodeHex() string {
	var raw [changeResumeTokenByteLen]byte
	raw[0] = changeResumeTokenVersion
	binary.BigEndian.PutUint64(raw[1:9], t.LSN)
	binary.BigEndian.PutUint32(raw[9:13], t.OpIndex)
	var dst [changeResumeTokenByteLen * 2]byte
	hex.Encode(dst[:], raw[:])
	return string(dst[:])
}

// ParseChangeResumeTokenBytes decodes a canonical binary resume token.
func ParseChangeResumeTokenBytes(b []byte) (ChangeResumeToken, error) {
	if len(b) != changeResumeTokenByteLen || b[0] != changeResumeTokenVersion {
		return ChangeResumeToken{}, ErrChangeStreamInvalidToken
	}
	return ChangeResumeToken{
		LSN:     binary.BigEndian.Uint64(b[1:9]),
		OpIndex: binary.BigEndian.Uint32(b[9:13]),
	}, nil
}

// ParseChangeResumeTokenHex decodes a canonical hex resume token.
func ParseChangeResumeTokenHex(s string) (ChangeResumeToken, error) {
	if len(s) != changeResumeTokenByteLen*2 {
		return ChangeResumeToken{}, ErrChangeStreamInvalidToken
	}
	var raw [changeResumeTokenByteLen]byte
	if _, err := hex.Decode(raw[:], []byte(s)); err != nil {
		return ChangeResumeToken{}, ErrChangeStreamInvalidToken
	}
	return ParseChangeResumeTokenBytes(raw[:])
}

// ChangeEvent represents one committed mutation on a collection.
type ChangeEvent struct {
	Token                  ChangeResumeToken   `json:"token"`
	OperationType          ChangeOperationType `json:"operationType"`
	Collection             string              `json:"collection"`
	ToCollection           string              `json:"toCollection,omitempty"`
	DocumentID             []byte              `json:"documentId,omitempty"`
	FullDocument           []byte              `json:"fullDocument,omitempty"`
	PriorDocument          []byte              `json:"priorDocument,omitempty"`
	UpdatedDocument        []byte              `json:"-"`
	FullDocumentNull       bool                `json:"-"`
	SnapshotDocumentFormat DocumentFormat      `json:"-"`
	DocumentFormat         DocumentFormat      `json:"documentFormat,omitempty"`
	ClusterTime            time.Time           `json:"clusterTime"`
	CommittedLSN           uint64              `json:"committedLsn"`
}

// WatchOptions configures a CollectionManager.Watch stream.
type WatchOptions struct {
	// Collection restricts events to one exact collection name.
	Collection string
	// CollectionPrefix restricts events to collections whose name starts with
	// this prefix (for example "mydb." for database-level watches). Ignored if
	// Collection is non-empty.
	CollectionPrefix string
	// ResumeAfter replays committed events strictly after this token before
	// streaming live events. Mutually exclusive with StartAfter.
	ResumeAfter *ChangeResumeToken
	// StartAfter replays committed events strictly after this token before
	// streaming live events. Mutually exclusive with ResumeAfter.
	StartAfter *ChangeResumeToken
	// FullDocument controls fullDocument population on update events:
	// "" or "default" omits FullDocument on update; "updateLookup" populates it.
	FullDocument string
	// BufferSize bounds the per-watcher in-memory queue (default 256).
	BufferSize int
}

type changeStreamPersistedMeta struct {
	HistoryPersist    bool              `json:"historyPersist,omitempty"`
	LastLSN           uint64            `json:"lastLsn"`
	LastCommandWALLSN uint64            `json:"lastCommandWalLsn,omitempty"`
	LastToken         ChangeResumeToken `json:"lastToken"`
	TrimmedThrough    ChangeResumeToken `json:"trimmedThrough"`
	MaxEvents         int               `json:"maxEvents"`
}

type sharedChangeStreamState struct {
	db       *backenddb.DB
	commitMu sync.RWMutex
	active   atomic.Bool
	hub      *changeStreamHub
}

var (
	sharedChangeStreamRegistryMu sync.Mutex
	sharedChangeStreamRegistry   = make(map[*backenddb.DB]*sharedChangeStreamState)
	nextChangeStreamOwnerID      atomic.Uint64
)

type changeStreamHub struct {
	shared            *sharedChangeStreamState
	mu                sync.Mutex
	loaded            bool
	historyPersist    bool
	maxHistory        int
	lastLSN           uint64
	lastCommandWALLSN uint64
	lastToken         ChangeResumeToken
	trimmedThrough    ChangeResumeToken
	history           []ChangeEvent
	historyHead       int
	historyCount      int
	persistedUpTo     ChangeResumeToken
	persistDirty      bool
	watchers          map[*ChangeStream]struct{}
	closed            bool
}

func (s *sharedChangeStreamState) setActive(active bool) {
	if s == nil {
		return
	}
	s.active.Store(active)
}

func (h *changeStreamHub) setActiveLocked(m *CollectionManager, active bool) {
	if h != nil && h.shared != nil {
		h.shared.setActive(active)
		return
	}
	if m != nil {
		m.changeStreamActive.Store(active)
	}
}

func (h *changeStreamHub) historyLen() int {
	return h.historyCount
}

func (h *changeStreamHub) historyAt(i int) ChangeEvent {
	return h.history[(h.historyHead+i)%len(h.history)]
}

func (h *changeStreamHub) historyLast() (ChangeEvent, bool) {
	if h.historyCount == 0 {
		return ChangeEvent{}, false
	}
	return h.historyAt(h.historyCount - 1), true
}

func (h *changeStreamHub) copyHistoryToLocked(dst []ChangeEvent) {
	if h.historyCount == 0 {
		return
	}
	first := len(h.history) - h.historyHead
	if first >= h.historyCount {
		copy(dst, h.history[h.historyHead:h.historyHead+h.historyCount])
		return
	}
	copy(dst, h.history[h.historyHead:])
	copy(dst[first:], h.history[:h.historyCount-first])
}

func (h *changeStreamHub) historyPopFront() (ChangeEvent, bool) {
	if h.historyCount == 0 {
		return ChangeEvent{}, false
	}
	idx := h.historyHead
	ev := h.history[idx]
	h.history[idx] = ChangeEvent{}
	h.historyCount--
	if h.historyCount == 0 {
		h.historyHead = 0
	} else {
		h.historyHead = (idx + 1) % len(h.history)
	}
	return ev, true
}

func (h *changeStreamHub) historyAppend(ev ChangeEvent) (ChangeEvent, bool) {
	if h.maxHistory <= 0 {
		return ChangeEvent{}, false
	}
	var (
		evicted  ChangeEvent
		didEvict bool
	)
	if h.historyCount >= h.maxHistory {
		evicted, didEvict = h.historyPopFront()
	}
	if h.historyCount == len(h.history) {
		newCap := len(h.history) * 2
		if newCap < 16 {
			newCap = 16
		}
		if newCap > h.maxHistory {
			newCap = h.maxHistory
		}
		newBuf := make([]ChangeEvent, newCap)
		h.copyHistoryToLocked(newBuf)
		h.history = newBuf
		h.historyHead = 0
	}
	tail := (h.historyHead + h.historyCount) % len(h.history)
	h.history[tail] = ev
	h.historyCount++
	return evicted, didEvict
}

func (h *changeStreamHub) historyClear() {
	if h.historyCount > 0 {
		if h.historyHead+h.historyCount <= len(h.history) {
			clear(h.history[h.historyHead : h.historyHead+h.historyCount])
		} else {
			clear(h.history[h.historyHead:])
			clear(h.history[:h.historyHead+h.historyCount-len(h.history)])
		}
	}
	h.historyHead = 0
	h.historyCount = 0
}

func (h *changeStreamHub) historyResetWith(evs []ChangeEvent) {
	if len(evs) == 0 {
		h.history = nil
		h.historyHead = 0
		h.historyCount = 0
		return
	}
	buf := make([]ChangeEvent, len(evs))
	copy(buf, evs)
	h.history = buf
	h.historyHead = 0
	h.historyCount = len(evs)
}

func currentCommandWALLSN(db *backenddb.DB) uint64 {
	if db == nil || !db.CommandWALEnabled() {
		return 0
	}
	next := db.CommandWALNextLSN()
	if next <= 1 {
		return 0
	}
	return next - 1
}

// ChangeStream delivers committed ChangeEvents matching its WatchOptions.
type ChangeStream struct {
	manager          *CollectionManager
	ownerID          uint64
	collection       string
	collectionPrefix string
	fullDocument     string
	maxBuffer        int

	rlsCtx       context.Context
	rlsPrincipal Principal
	rlsHasPrinc  bool

	mu          sync.Mutex
	queue       []ChangeEvent
	head        int
	lastToken   ChangeResumeToken
	overflowErr error
	closed      bool

	notify chan struct{}
	done   chan struct{}
}

type changeEventDraft struct {
	op             ChangeOperationType
	collection     string
	toCollection   string
	docID          []byte
	fullDocument   []byte
	priorDocument  []byte
	documentFormat DocumentFormat
}

func (m *CollectionManager) changeStreamEnabled() bool {
	if m == nil {
		return false
	}
	if shared := m.changeStreamShared.Load(); shared != nil {
		return shared.active.Load()
	}
	return m.changeStreamActive.Load()
}

// enterChangeStreamCommit enters the linearizable change-stream commit
// boundary on m. Callers MUST invoke this AFTER acquiring any schemaMu /
// mutationMu / domain.mu locks and AFTER any user callbacks have returned.
//
// Strict global lock order:
//
//	txnCommitMu -> schemaMu -> mutationMu -> vectorDDLMutationMu -> domain.mu -> changeStreamCommitMu -> hub.mu
//
// Inactive fast path: acquires changeStreamCommitMu.RLock() (0 B/op) so
// concurrent inactive commits run in parallel while Watch /
// EnableChangeStreamHistory's exclusive changeStreamCommitMu.Lock() waits for
// in-flight pre-activation commits to finish before returning.
// Active path: upgrades to changeStreamCommitMu.Lock() and re-checks
// changeStreamActive so commit and event emission are atomic.
// Callers MUST pair enterChangeStreamCommit with defer exitChangeStreamCommit
// (inside a scoped closure when in a loop or before post-unlock work) so
// commitMu is never leaked on panic or runtime.Goexit.
func (m *CollectionManager) changeStreamCommitLock() *sync.RWMutex {
	if m == nil {
		return nil
	}
	if shared := m.changeStreamShared.Load(); shared != nil {
		return &shared.commitMu
	}
	return &m.changeStreamCommitMu
}

func (m *CollectionManager) enterChangeStreamCommit() (captured bool, exclusive bool) {
	commitMu := m.changeStreamCommitLock()
	if commitMu == nil {
		return false, false
	}
	commitMu.RLock()
	if !m.changeStreamEnabled() {
		return false, false
	}
	commitMu.RUnlock()
	commitMu.Lock()
	if !m.changeStreamEnabled() {
		return false, true
	}
	return true, true
}

func (m *CollectionManager) exitChangeStreamCommit(exclusive bool) {
	commitMu := m.changeStreamCommitLock()
	if commitMu == nil {
		return
	}
	if exclusive {
		commitMu.Unlock()
		return
	}
	commitMu.RUnlock()
}

func (m *CollectionManager) backendDBForChangeStream() *backenddb.DB {
	if m == nil {
		return nil
	}
	if m.nativeJSON != nil {
		return m.nativeJSON.db
	}
	return m.db
}

// BackendIdentity returns a comparable key identifying the underlying backend
// database shared by sibling CollectionManager instances opened on the same DB.
// When no backend DB is attached, it falls back to the manager pointer itself.
func (m *CollectionManager) BackendIdentity() any {
	if m == nil {
		return nil
	}
	if db := m.backendDBForChangeStream(); db != nil {
		return db
	}
	return m
}

func (m *CollectionManager) changeStreamOwnerID() uint64 {
	if id := m.changeStreamOwner.Load(); id != 0 {
		return id
	}
	next := nextChangeStreamOwnerID.Add(1)
	if m.changeStreamOwner.CompareAndSwap(0, next) {
		return next
	}
	return m.changeStreamOwner.Load()
}

func attachManagerToSharedLocked(shared *sharedChangeStreamState, m *CollectionManager) {
	m.changeStreams = shared.hub
	m.changeStreamShared.Store(shared)
}

func (m *CollectionManager) ensureSharedChangeStreamStateLocked() *sharedChangeStreamState {
	if m.changeStreams != nil {
		return m.changeStreams.shared
	}
	db := m.backendDBForChangeStream()
	if db == nil {
		return nil
	}

	sharedChangeStreamRegistryMu.Lock()
	if shared := sharedChangeStreamRegistry[db]; shared != nil {
		attachManagerToSharedLocked(shared, m)
		sharedChangeStreamRegistryMu.Unlock()
		return shared
	}
	sharedChangeStreamRegistryMu.Unlock()

	// Register a DB close hook atomically with creating the shared state so
	// the DB-scoped hub stays alive for the full lifetime of db (including for
	// surviving hookless writers after hooked managers close), is evicted and
	// closed only when db.Close() runs, and cannot be inserted after DB close
	// hooks have already begun.
	var shared *sharedChangeStreamState
	_, ok := db.RegisterCloseHookIfOpenAfter(func() bool {
		sharedChangeStreamRegistryMu.Lock()
		defer sharedChangeStreamRegistryMu.Unlock()
		if existing := sharedChangeStreamRegistry[db]; existing != nil {
			shared = existing
			attachManagerToSharedLocked(existing, m)
			return false
		}
		hub := &changeStreamHub{
			maxHistory: defaultChangeStreamHistory,
			watchers:   make(map[*ChangeStream]struct{}),
		}
		shared = &sharedChangeStreamState{
			db:  db,
			hub: hub,
		}
		hub.shared = shared
		sharedChangeStreamRegistry[db] = shared
		attachManagerToSharedLocked(shared, m)
		return true
	}, func() error {
		shared.closeForDB()
		return nil
	})
	if !ok {
		return nil
	}
	return shared
}

func (m *CollectionManager) ensureSharedChangeStreamState() *sharedChangeStreamState {
	if m == nil {
		return nil
	}
	m.changeStreamInitMu.Lock()
	shared := m.ensureSharedChangeStreamStateLocked()
	m.changeStreamInitMu.Unlock()
	return shared
}

func (m *CollectionManager) ensureChangeStreamHubLocked() *changeStreamHub {
	if m.changeStreams == nil {
		if shared := m.ensureSharedChangeStreamStateLocked(); shared != nil {
			return shared.hub
		}
		m.changeStreams = &changeStreamHub{
			maxHistory: defaultChangeStreamHistory,
			watchers:   make(map[*ChangeStream]struct{}),
		}
	}
	return m.changeStreams
}

func (m *CollectionManager) getChangeStreamHub() *changeStreamHub {
	m.changeStreamInitMu.Lock()
	hub := m.ensureChangeStreamHubLocked()
	m.changeStreamInitMu.Unlock()
	return hub
}

func changeStreamEventKey(tok ChangeResumeToken) []byte {
	key := make([]byte, len(systemChangeStreamEventPrefix)+changeResumeTokenByteLen*2)
	copy(key, systemChangeStreamEventPrefix)
	copy(key[len(systemChangeStreamEventPrefix):], tok.EncodeHex())
	return key
}

func (h *changeStreamHub) loadPersistedLocked(m *CollectionManager) error {
	if h.loaded {
		return nil
	}
	db := m.backendDBForChangeStream()
	if db == nil {
		h.loaded = true
		return nil
	}
	if db.IsClosing() {
		return backenddb.ErrClosed
	}

	historyPersist := h.historyPersist
	lastLSN := h.lastLSN
	lastCommandWALLSN := h.lastCommandWALLSN
	lastToken := h.lastToken
	trimmedThrough := h.trimmedThrough
	maxHistory := h.maxHistory
	persistedUpTo := h.persistedUpTo

	rawMeta, err := db.GetSystem([]byte(systemChangeStreamMetaKey))
	if err != nil && !errors.Is(err, tree.ErrKeyNotFound) {
		return err
	}
	hasMeta := false
	metaCommandWALLSN := uint64(0)
	if len(rawMeta) > 0 {
		hasMeta = true
		var meta changeStreamPersistedMeta
		if err := json.Unmarshal(rawMeta, &meta); err != nil {
			return fmt.Errorf("collections: corrupt change stream metadata %q: %w", systemChangeStreamMetaKey, err)
		}
		metaCommandWALLSN = meta.LastCommandWALLSN
		if meta.HistoryPersist {
			historyPersist = true
		}
		if meta.LastLSN > lastLSN {
			lastLSN = meta.LastLSN
		}
		if meta.LastCommandWALLSN > lastCommandWALLSN {
			lastCommandWALLSN = meta.LastCommandWALLSN
		}
		if meta.LastToken.Compare(lastToken) > 0 {
			lastToken = meta.LastToken
		}
		if meta.TrimmedThrough.Compare(trimmedThrough) > 0 {
			trimmedThrough = meta.TrimmedThrough
		}
		if meta.MaxEvents > 0 {
			maxHistory = meta.MaxEvents
		}
		if lastToken.Compare(persistedUpTo) > 0 {
			persistedUpTo = lastToken
		}
	}

	var loaded []ChangeEvent
	snap := db.AcquireSnapshot()
	if snap != nil {
		defer func() { _ = snap.Close() }()
		if state, ok := snap.StateToken(); ok && state.SystemRootPageID != 0 {
			prefix := []byte(systemChangeStreamEventPrefix)
			it, err := snap.IteratorAtRootWithOptions(state.SystemRootPageID, prefix, prefixEnd(prefix), backenddb.IteratorOptions{})
			if err != nil && !errors.Is(err, tree.ErrKeyNotFound) {
				return err
			}
			if err == nil {
				defer func() { _ = it.Close() }()
				for it.Valid() {
					if !bytes.HasPrefix(it.UnsafeKey(), prefix) {
						break
					}
					if !it.IsDeleted() {
						val := it.ValueCopy(nil)
						var ev ChangeEvent
						if err := json.Unmarshal(val, &ev); err != nil {
							return fmt.Errorf("collections: corrupt change stream event %q: %w", string(it.UnsafeKey()), err)
						}
						loaded = append(loaded, ev)
						if ev.Token.LSN > lastLSN {
							lastLSN = ev.Token.LSN
						}
						if ev.Token.Compare(lastToken) > 0 {
							lastToken = ev.Token
						}
					}
					it.Next()
				}
				if err := it.Error(); err != nil {
					return err
				}
			}
		}
	}

	currentWALLSN := currentCommandWALLSN(db)
	walRecoveredGap := hasMeta && db.CommandWALEnabled() && currentWALLSN > 0 && currentWALLSN > metaCommandWALLSN
	if walRecoveredGap {
		if currentWALLSN > lastLSN {
			lastLSN = currentWALLSN
		}
		if currentWALLSN > lastToken.LSN {
			lastToken = ChangeResumeToken{LSN: currentWALLSN}
		}
		if !lastToken.IsZero() && lastToken.Compare(trimmedThrough) > 0 {
			trimmedThrough = lastToken
		}
		lastCommandWALLSN = currentWALLSN
	}

	h.historyPersist = historyPersist
	h.lastLSN = lastLSN
	h.lastCommandWALLSN = lastCommandWALLSN
	h.lastToken = lastToken
	h.trimmedThrough = trimmedThrough
	h.maxHistory = maxHistory
	if walRecoveredGap {
		staleEvents := loaded
		h.historyResetWith(nil)
		h.persistedUpTo = ChangeResumeToken{}
		h.loaded = true
		if err := h.persistDeltaLocked(m, nil, staleEvents); err != nil {
			if !errors.Is(err, backenddb.ErrReadOnly) {
				h.persistDirty = true
			}
		} else {
			h.persistDirty = false
		}
		return nil
	}
	if len(loaded) > 0 {
		h.historyResetWith(loaded)
		h.persistedUpTo = loaded[len(loaded)-1].Token
	} else {
		h.persistedUpTo = persistedUpTo
	}
	h.loaded = true
	return nil
}

// EnableChangeStreamHistory enables bounded durable change-stream history
// retention on this CollectionManager so streams can resume across close and
// reopen even when no watcher was attached at write time. Passing maxEvents <= 0
// uses the default retention window (4096 events).
func (m *CollectionManager) EnableChangeStreamHistory(maxEvents int) error {
	if m == nil {
		return errCollectionManagerNil
	}
	if m.isClosing() {
		return backenddb.ErrClosed
	}
	if maxEvents <= 0 {
		maxEvents = defaultChangeStreamHistory
	}
	hub := m.getChangeStreamHub()
	commitMu := m.changeStreamCommitLock()
	commitMu.Lock()
	defer commitMu.Unlock()

	hub.mu.Lock()
	if hub.closed {
		hub.mu.Unlock()
		return backenddb.ErrClosed
	}
	if err := hub.loadPersistedLocked(m); err != nil {
		hub.mu.Unlock()
		return err
	}

	prevHistoryPersist := hub.historyPersist
	prevMaxHistory := hub.maxHistory
	prevTrimmedThrough := hub.trimmedThrough
	prevHistory := hub.history
	prevHistoryHead := hub.historyHead
	prevHistoryCount := hub.historyCount
	prevPersistDirty := hub.persistDirty

	var evictedFromKV []ChangeEvent
	nextHistory := hub.history
	nextHistoryHead := hub.historyHead
	nextHistoryCount := hub.historyCount
	if hub.historyCount > maxEvents {
		evictCount := hub.historyCount - maxEvents
		lastEvicted := hub.historyAt(evictCount - 1)
		if lastEvicted.Token.Compare(hub.trimmedThrough) > 0 {
			hub.trimmedThrough = lastEvicted.Token
		}
		if !hub.persistedUpTo.IsZero() {
			for i := 0; i < evictCount; i++ {
				ev := hub.historyAt(i)
				if ev.Token.Compare(hub.persistedUpTo) <= 0 {
					evictedFromKV = append(evictedFromKV, ev)
				}
			}
		}
		kept := make([]ChangeEvent, maxEvents)
		for i := 0; i < maxEvents; i++ {
			kept[i] = hub.historyAt(evictCount + i)
		}
		nextHistory = kept
		nextHistoryHead = 0
		nextHistoryCount = maxEvents
	} else if len(hub.history) > maxEvents {
		if hub.historyCount == 0 {
			nextHistory = nil
			nextHistoryHead = 0
			nextHistoryCount = 0
		} else {
			kept := make([]ChangeEvent, hub.historyCount)
			hub.copyHistoryToLocked(kept)
			nextHistory = kept
			nextHistoryHead = 0
			nextHistoryCount = hub.historyCount
		}
	}

	var pending []ChangeEvent
	for i := 0; i < nextHistoryCount; i++ {
		ev := nextHistory[(nextHistoryHead+i)%len(nextHistory)]
		if ev.Token.Compare(hub.persistedUpTo) > 0 {
			pending = append(pending, ev)
		}
	}

	hub.historyPersist = true
	hub.maxHistory = maxEvents
	hub.history = nextHistory
	hub.historyHead = nextHistoryHead
	hub.historyCount = nextHistoryCount
	if err := hub.persistDeltaLocked(m, pending, evictedFromKV); err != nil {
		hub.historyPersist = prevHistoryPersist
		hub.maxHistory = prevMaxHistory
		hub.trimmedThrough = prevTrimmedThrough
		hub.history = prevHistory
		hub.historyHead = prevHistoryHead
		hub.historyCount = prevHistoryCount
		hub.persistDirty = prevPersistDirty
		hub.mu.Unlock()
		return err
	}
	hub.persistDirty = false
	hub.setActiveLocked(m, true)
	hub.mu.Unlock()
	return nil
}

// restoreChangeStreamHistoryOnOpen performs a single lightweight point lookup
// on collections/changestream/meta during CollectionManager initialization. If
// durable change-stream history was previously enabled, it restores retained
// history and activates change-stream capture before any mutations are admitted.
// When no meta record exists or historyPersist is false, changeStreamActive
// remains false to preserve the zero-overhead inactive write fast path.
func (m *CollectionManager) restoreChangeStreamHistoryOnOpen() error {
	if m == nil {
		return nil
	}
	db := m.backendDBForChangeStream()
	if db == nil {
		return nil
	}
	shared := m.ensureSharedChangeStreamState()
	if db.IsClosing() {
		return nil
	}
	if shared != nil && shared.active.Load() {
		return nil
	}
	rawMeta, err := db.GetSystem([]byte(systemChangeStreamMetaKey))
	if errors.Is(err, tree.ErrKeyNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if len(rawMeta) == 0 {
		return nil
	}
	var meta changeStreamPersistedMeta
	if err := json.Unmarshal(rawMeta, &meta); err != nil {
		return fmt.Errorf("collections: corrupt change stream metadata %q: %w", systemChangeStreamMetaKey, err)
	}
	if !meta.HistoryPersist {
		return nil
	}
	hub := m.getChangeStreamHub()
	hub.mu.Lock()
	if hub.closed {
		hub.mu.Unlock()
		return nil
	}
	if err := hub.loadPersistedLocked(m); err != nil {
		hub.mu.Unlock()
		return err
	}
	hub.historyPersist = true
	hub.setActiveLocked(m, true)
	hub.mu.Unlock()
	return nil
}

// Watch opens a resumable ChangeStream on this CollectionManager.
func (m *CollectionManager) Watch(ctx context.Context, opts WatchOptions) (*ChangeStream, error) {
	if m == nil {
		return nil, errCollectionManagerNil
	}
	if m.initializationError != nil {
		return nil, m.initializationError
	}
	if m.isClosing() {
		return nil, backenddb.ErrClosed
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	if opts.ResumeAfter != nil && opts.StartAfter != nil {
		return nil, errors.New("collections: cannot specify both ResumeAfter and StartAfter")
	}
	if opts.FullDocument != "" && opts.FullDocument != "default" && opts.FullDocument != "updateLookup" {
		return nil, fmt.Errorf("collections: unsupported FullDocument option %q", opts.FullDocument)
	}

	rlsPrincipal, rlsHasPrinc := PrincipalFromContext(ctx)
	if m.rlsEnabledForScope(opts.Collection, opts.CollectionPrefix) {
		if !rlsHasPrinc || (!rlsPrincipal.AllowBypass && rlsPrincipal.TenantID == "") {
			return nil, ErrRLSMissingPrincipal
		}
	}

	var resumeTok *ChangeResumeToken
	if opts.ResumeAfter != nil {
		resumeTok = opts.ResumeAfter
	} else if opts.StartAfter != nil {
		resumeTok = opts.StartAfter
	}

	bufSize := opts.BufferSize
	if bufSize <= 0 {
		bufSize = defaultChangeStreamBuffer
	}

	hub := m.getChangeStreamHub()
	commitMu := m.changeStreamCommitLock()
	commitMu.Lock()
	defer commitMu.Unlock()

	hub.mu.Lock()
	if hub.closed || m.isClosing() {
		hub.mu.Unlock()
		return nil, backenddb.ErrClosed
	}
	if err := hub.loadPersistedLocked(m); err != nil {
		hub.mu.Unlock()
		return nil, err
	}

	cs := &ChangeStream{
		manager:          m,
		ownerID:          m.changeStreamOwnerID(),
		collection:       opts.Collection,
		collectionPrefix: opts.CollectionPrefix,
		fullDocument:     opts.FullDocument,
		rlsCtx:           ctx,
		rlsPrincipal:     rlsPrincipal,
		rlsHasPrinc:      rlsHasPrinc,
		notify:           make(chan struct{}, 1),
		done:             make(chan struct{}),
	}

	var replay []ChangeEvent
	initialToken := hub.lastToken
	if resumeTok != nil {
		tok := *resumeTok
		// Fail closed if the requested resume token was trimmed or lies beyond
		// the known commit horizon.
		if !hub.trimmedThrough.IsZero() && tok.Compare(hub.trimmedThrough) <= 0 {
			hub.mu.Unlock()
			return nil, ErrChangeStreamHistoryLost
		}
		if tok.Compare(hub.lastToken) > 0 {
			hub.mu.Unlock()
			return nil, ErrChangeStreamHistoryLost
		}
		initialToken = tok
		for i := 0; i < hub.historyLen(); i++ {
			ev := hub.historyAt(i)
			if ev.Token.Compare(tok) > 0 && matchesWatchEvent(opts.Collection, opts.CollectionPrefix, ev) {
				if filteredEv, ok := cs.filterRLSEvent(ev); ok {
					replay = append(replay, cloneChangeEventForOptions(filteredEv, opts.FullDocument))
				}
			}
		}
	}

	cs.maxBuffer = max(bufSize, len(replay)+bufSize)
	cs.queue = replay
	cs.lastToken = initialToken
	if len(replay) > 0 {
		cs.notify <- struct{}{}
	}
	hub.watchers[cs] = struct{}{}
	hub.setActiveLocked(m, true)
	hub.mu.Unlock()
	return cs, nil
}

func (cs *ChangeStream) filterRLSEvent(ev ChangeEvent) (ChangeEvent, bool) {
	if cs == nil || cs.manager == nil || !cs.manager.rlsAnyEnabled.Load() {
		return ev, true
	}
	policy := cs.manager.CollectionRLSPolicy(ev.Collection)
	if !policy.Enabled {
		return ev, true
	}
	if !cs.rlsHasPrinc {
		return ChangeEvent{}, false
	}
	if cs.rlsPrincipal.AllowBypass {
		return ev, true
	}
	if cs.rlsPrincipal.TenantID == "" {
		return ChangeEvent{}, false
	}
	var doc []byte
	docIsPrior := false
	switch ev.OperationType {
	case ChangeOpInsert, ChangeOpReplace:
		doc = ev.FullDocument
	case ChangeOpUpdate:
		if len(ev.FullDocument) > 0 {
			doc = ev.FullDocument
		} else if len(ev.UpdatedDocument) > 0 {
			doc = ev.UpdatedDocument
		} else {
			doc = ev.PriorDocument
			docIsPrior = true
		}
	case ChangeOpDelete:
		doc = ev.PriorDocument
		docIsPrior = true
	default:
		return ChangeEvent{}, false
	}
	if len(doc) == 0 {
		return ChangeEvent{}, false
	}
	ok, err := cs.checkRLSEventDocRead(ev.Collection, policy, ev.DocumentFormat, doc)
	if err != nil || !ok {
		return ChangeEvent{}, false
	}
	// Independently authorize PriorDocument before exposing it on update/replace
	// events so a cross-tenant reassignment by a bypass admin never leaks the
	// previous tenant's document to the new tenant's watcher.
	if !docIsPrior && len(ev.PriorDocument) > 0 {
		priorOK, priorErr := cs.checkRLSEventDocRead(ev.Collection, policy, ev.DocumentFormat, ev.PriorDocument)
		if priorErr != nil || !priorOK {
			ev.PriorDocument = nil
		}
	}
	return ev, true
}

func (cs *ChangeStream) checkRLSEventDocRead(collection string, policy RLSPolicy, format DocumentFormat, doc []byte) (bool, error) {
	if (format == DocumentFormatTemplateV1 || hasTemplateV1Magic(doc, templateV1StoredMagic)) && hasTemplateV1Magic(doc, templateV1StoredMagic) {
		if cs != nil && cs.manager != nil {
			col, err := cs.manager.OpenCollection(collection)
			if err != nil {
				return false, err
			}
			return col.checkRLSReadWithMaterializer(cs.rlsCtx, cs.rlsPrincipal, policy, format, doc, nil, nil)
		}
	}
	return checkRLSDocRead(cs.rlsCtx, cs.rlsPrincipal, policy, format, doc)
}

func matchesWatchEvent(exact, prefix string, ev ChangeEvent) bool {
	if ev.OperationType == ChangeOpDropDatabase {
		return prefix != "" && ev.Collection == prefix
	}
	if ev.OperationType == ChangeOpInvalidate {
		if exact != "" && ev.Collection == exact {
			return true
		}
		return prefix != "" && ev.Collection == prefix
	}
	return matchesWatchScope(exact, prefix, ev.Collection)
}

func matchesWatchScope(exact, prefix, coll string) bool {
	if exact != "" {
		return coll == exact
	}
	if prefix != "" {
		return strings.HasPrefix(coll, prefix)
	}
	return true
}

func cloneChangeEventForOptions(ev ChangeEvent, fullDocMode string) ChangeEvent {
	out := ev
	if len(ev.DocumentID) > 0 {
		out.DocumentID = bytes.Clone(ev.DocumentID)
	}
	if len(ev.PriorDocument) > 0 {
		out.PriorDocument = bytes.Clone(ev.PriorDocument)
	}
	if ev.OperationType == ChangeOpUpdate {
		if len(ev.FullDocument) > 0 {
			out.UpdatedDocument = bytes.Clone(ev.FullDocument)
		} else if len(ev.UpdatedDocument) > 0 {
			out.UpdatedDocument = bytes.Clone(ev.UpdatedDocument)
		}
		if fullDocMode != "updateLookup" {
			out.FullDocument = nil
		} else if len(ev.FullDocument) > 0 {
			out.FullDocument = bytes.Clone(ev.FullDocument)
		}
	} else if len(ev.FullDocument) > 0 {
		out.FullDocument = bytes.Clone(ev.FullDocument)
	}
	return out
}

// Next blocks until the next ChangeEvent is available, ctx is canceled, or the
// ChangeStream is closed.
func (cs *ChangeStream) Next(ctx context.Context) (ChangeEvent, error) {
	if cs == nil {
		return ChangeEvent{}, ErrChangeStreamClosed
	}
	for {
		if ev, ok, err := cs.TryNext(); ok || err != nil {
			return ev, err
		}
		if ctx == nil {
			select {
			case <-cs.notify:
			case <-cs.done:
				if ev, ok, err := cs.TryNext(); ok {
					return ev, err
				}
				return ChangeEvent{}, ErrChangeStreamClosed
			}
		} else {
			select {
			case <-cs.notify:
			case <-cs.done:
				if ev, ok, err := cs.TryNext(); ok {
					return ev, err
				}
				return ChangeEvent{}, ErrChangeStreamClosed
			case <-ctx.Done():
				return ChangeEvent{}, ctx.Err()
			}
		}
	}
}

// TryNext returns the next buffered ChangeEvent without blocking.
func (cs *ChangeStream) TryNext() (ChangeEvent, bool, error) {
	if cs == nil {
		return ChangeEvent{}, false, ErrChangeStreamClosed
	}
	for {
		cs.mu.Lock()
		if cs.head < len(cs.queue) {
			ev := cs.queue[cs.head]
			cs.queue[cs.head] = ChangeEvent{}
			cs.head++
			if cs.head == len(cs.queue) {
				cs.queue = cs.queue[:0]
				cs.head = 0
			} else if cs.head >= 64 && cs.head*2 >= len(cs.queue) {
				remaining := copy(cs.queue, cs.queue[cs.head:])
				clear(cs.queue[remaining:])
				cs.queue = cs.queue[:remaining]
				cs.head = 0
			}
			cs.lastToken = ev.Token
			cs.mu.Unlock()
			filtered, ok := cs.filterRLSEvent(ev)
			if !ok {
				continue
			}
			return cs.maybePopulateUpdateLookup(filtered), true, nil
		}
		if cs.overflowErr != nil {
			err := cs.overflowErr
			cs.mu.Unlock()
			return ChangeEvent{}, false, err
		}
		if cs.closed {
			cs.mu.Unlock()
			return ChangeEvent{}, false, ErrChangeStreamClosed
		}
		cs.mu.Unlock()
		return ChangeEvent{}, false, nil
	}
}

func (cs *ChangeStream) maybePopulateUpdateLookup(ev ChangeEvent) ChangeEvent {
	if ev.OperationType != ChangeOpUpdate {
		return ev
	}
	if cs.fullDocument != "updateLookup" {
		ev.FullDocument = nil
		ev.FullDocumentNull = false
		return ev
	}
	ev.FullDocument = nil
	ev.FullDocumentNull = true
	if cs.manager == nil || len(ev.DocumentID) == 0 {
		return ev
	}
	if col, err := cs.manager.OpenCollection(ev.Collection); err == nil && col != nil {
		var (
			doc []byte
			err error
		)
		if cs.manager.rlsAnyEnabled.Load() {
			doc, err = col.GetContext(cs.rlsCtx, ev.DocumentID)
		} else {
			doc, err = col.Get(ev.DocumentID)
		}
		if err == nil && len(doc) > 0 {
			ev.FullDocument = doc
			ev.FullDocumentNull = false
			if ev.SnapshotDocumentFormat == "" {
				ev.SnapshotDocumentFormat = ev.DocumentFormat
			}
			ev.DocumentFormat = col.currentDocumentFormat()
			return ev
		}
	}
	return ev
}

// ResumeToken returns the latest resume token observed by this ChangeStream.
func (cs *ChangeStream) ResumeToken() ChangeResumeToken {
	if cs == nil {
		return ChangeResumeToken{}
	}
	cs.mu.Lock()
	tok := cs.lastToken
	cs.mu.Unlock()
	return tok
}

// LatestScannedToken returns the latest committed manager token when this
// stream has no buffered matching events waiting to be consumed; otherwise it
// returns the last delivered token of this stream.
func (cs *ChangeStream) LatestScannedToken() ChangeResumeToken {
	if cs == nil {
		return ChangeResumeToken{}
	}
	if cs.manager == nil {
		return cs.ResumeToken()
	}
	hub := cs.manager.getChangeStreamHub()
	hub.mu.Lock()
	cs.mu.Lock()
	tok := cs.lastToken
	if !cs.closed && cs.overflowErr == nil && cs.head == len(cs.queue) && hub.lastToken.Compare(tok) > 0 {
		tok = hub.lastToken
	}
	cs.mu.Unlock()
	hub.mu.Unlock()
	return tok
}

// Close unregisters the ChangeStream and wakes any blocked Next call.
func (cs *ChangeStream) Close() error {
	if cs == nil {
		return nil
	}
	cs.mu.Lock()
	if cs.closed {
		cs.mu.Unlock()
		return nil
	}
	cs.closed = true
	cs.queue = nil
	cs.head = 0
	close(cs.done)
	cs.mu.Unlock()

	if cs.manager != nil {
		hub := cs.manager.getChangeStreamHub()
		hub.mu.Lock()
		delete(hub.watchers, cs)
		if !hub.historyPersist && len(hub.watchers) == 0 {
			hub.disableCaptureLocked(cs.manager)
		}
		hub.mu.Unlock()
	}
	return nil
}

func (h *changeStreamHub) disableCaptureLocked(m *CollectionManager) {
	h.setActiveLocked(m, false)
	if !h.lastToken.IsZero() && h.lastToken.Compare(h.trimmedThrough) > 0 {
		h.trimmedThrough = h.lastToken
	}
	var evicted []ChangeEvent
	if h.historyLen() > 0 {
		if !h.persistedUpTo.IsZero() {
			for i := 0; i < h.historyLen(); i++ {
				ev := h.historyAt(i)
				if ev.Token.Compare(h.persistedUpTo) <= 0 {
					evicted = append(evicted, ev)
				}
			}
		}
		h.historyClear()
	}
	if len(evicted) > 0 || !h.persistedUpTo.IsZero() || !h.trimmedThrough.IsZero() {
		if err := h.persistDeltaLocked(m, nil, evicted); err == nil {
			h.persistedUpTo = ChangeResumeToken{}
			h.persistDirty = false
		}
	}
}

func (cs *ChangeStream) enqueue(ev ChangeEvent) {
	cs.mu.Lock()
	if cs.closed || cs.overflowErr != nil {
		cs.mu.Unlock()
		return
	}
	pending := len(cs.queue) - cs.head
	if cs.maxBuffer > 0 && pending >= cs.maxBuffer {
		if cs.overflowErr == nil {
			cs.overflowErr = ErrChangeStreamHistoryLost
		}
		cs.mu.Unlock()
		select {
		case cs.notify <- struct{}{}:
		default:
		}
		return
	}
	cs.queue = append(cs.queue, cloneChangeEventForOptions(ev, cs.fullDocument))
	cs.mu.Unlock()
	select {
	case cs.notify <- struct{}{}:
	default:
	}
}

func (m *CollectionManager) emitChangeEvent(op ChangeOperationType, collection string, docID, fullDoc []byte, format DocumentFormat) {
	m.emitChangeEventWithPrior(op, collection, docID, nil, fullDoc, format)
}

func (m *CollectionManager) emitChangeEventWithPrior(op ChangeOperationType, collection string, docID, priorDoc, fullDoc []byte, format DocumentFormat) {
	if !m.changeStreamEnabled() {
		return
	}
	var single [1]changeEventDraft
	single[0] = changeEventDraft{
		op:             op,
		collection:     collection,
		docID:          docID,
		fullDocument:   fullDoc,
		priorDocument:  priorDoc,
		documentFormat: format,
	}
	m.emitChangeEvents(single[:])
}

func (m *CollectionManager) emitDropCollectionChangeEvent(collection string) {
	if !m.changeStreamEnabled() {
		return
	}
	var drafts [2]changeEventDraft
	drafts[0] = changeEventDraft{
		op:         ChangeOpDrop,
		collection: collection,
	}
	drafts[1] = changeEventDraft{
		op:         ChangeOpInvalidate,
		collection: collection,
	}
	m.emitChangeEvents(drafts[:])
}

func (m *CollectionManager) emitRenameCollectionChangeEvent(from, to string, droppedTarget bool) {
	if !m.changeStreamEnabled() {
		return
	}
	drafts := make([]changeEventDraft, 0, 4)
	if droppedTarget {
		drafts = append(drafts,
			changeEventDraft{
				op:         ChangeOpDrop,
				collection: to,
			},
			changeEventDraft{
				op:         ChangeOpInvalidate,
				collection: to,
			},
		)
	}
	drafts = append(drafts,
		changeEventDraft{
			op:           ChangeOpRename,
			collection:   from,
			toCollection: to,
		},
		changeEventDraft{
			op:         ChangeOpInvalidate,
			collection: from,
		},
	)
	m.emitChangeEvents(drafts)
}

func (r *NativeJSONRead) templateInsertDocumentJSON(document []byte) ([]byte, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.capture == nil || r.closing || r.failure != nil {
		return nil, backenddb.ErrClosed
	}
	lease, err := r.capture.NativeAllocator().AdmitNativeBytes(0)
	if err != nil {
		return nil, err
	}
	defer lease.Close()
	var charge uint64
	admit := func(n uint64) error {
		if n > ^uint64(0)-charge {
			return errors.New("collections: native template materialization charge overflow")
		}
		if err := lease.Resize(charge + n); err != nil {
			return err
		}
		charge += n
		return nil
	}
	wrapped := &nativeCachedTemplateResolver{read: r, admit: admit}
	prepared, _, _, nextResolver, err := prepareTemplateV1InsertDocuments([][]byte{document}, wrapped, false, false)
	if err != nil {
		return nil, err
	}
	return templateV1StoredDocumentJSON(prepared[0], nextResolver)
}

func (m *CollectionManager) materializeTemplateV1ChangeEventDrafts(drafts []changeEventDraft) {
	var (
		batchResolvers map[string]templateV1Resolver
		nativeReads    map[string]*NativeJSONRead
		snap           *backenddb.Snapshot
		snapResolvers  map[string]templateV1Resolver
	)
	defer func() {
		for _, r := range nativeReads {
			if r != nil {
				_ = r.Close()
			}
		}
		if snap != nil {
			_ = snap.Close()
		}
	}()

	getNativeRead := func(coll string) *NativeJSONRead {
		if m == nil || m.nativeJSON == nil || coll == "" {
			return nil
		}
		read, ok := nativeReads[coll]
		if !ok {
			if nativeReads == nil {
				nativeReads = make(map[string]*NativeJSONRead, 1)
			}
			if captured, err := m.nativeJSON.Capture(coll); err == nil {
				nativeReads[coll] = captured
				read = captured
			} else {
				nativeReads[coll] = nil
			}
		}
		return read
	}

	getSnapResolver := func(coll string) templateV1Resolver {
		if m == nil || m.db == nil || coll == "" {
			return nil
		}
		if snap == nil {
			snap = m.db.AcquireSnapshot()
			if snap == nil {
				return nil
			}
			snap.DetachForegroundRead()
		}
		resolver, ok := snapResolvers[coll]
		if !ok {
			if snapResolvers == nil {
				snapResolvers = make(map[string]templateV1Resolver, 1)
			}
			if catalog, err := loadCollectionCatalog(snap, coll); err == nil && catalog != nil {
				opts := collectionOptionsWithTemplateV1Resolver(collectionOptions{documentFormat: DocumentFormatTemplateV1}, snap, catalog)
				resolver = opts.templateResolver
			}
			snapResolvers[coll] = resolver
		}
		return resolver
	}

	materializeDoc := func(coll string, doc []byte) ([]byte, bool) {
		if len(doc) == 0 {
			return doc, true
		}
		if hasTemplateV1Magic(doc, templateV1InputMagic) || hasTemplateV1Magic(doc, templateV1InsertDocumentMagic) {
			var fallback templateV1Resolver
			if batchResolvers != nil {
				fallback = batchResolvers[coll]
			}
			if prepared, _, _, nextResolver, err := prepareTemplateV1InsertDocuments([][]byte{doc}, fallback, false, false); err == nil {
				if nextResolver != nil && coll != "" {
					if batchResolvers == nil {
						batchResolvers = make(map[string]templateV1Resolver, 1)
					}
					batchResolvers[coll] = nextResolver
				}
				if materialized, err := templateV1StoredDocumentJSON(prepared[0], nextResolver); err == nil {
					return materialized, true
				}
			}
			// Cross-batch TD1H referencing templates already committed in the collection.
			if read := getNativeRead(coll); read != nil {
				if materialized, err := read.templateInsertDocumentJSON(doc); err == nil {
					return materialized, true
				}
				return doc, false
			}
			if resolver := getSnapResolver(coll); resolver != nil {
				if prepared, _, _, nextResolver, err := prepareTemplateV1InsertDocuments([][]byte{doc}, resolver, false, false); err == nil {
					if materialized, err := templateV1StoredDocumentJSON(prepared[0], nextResolver); err == nil {
						return materialized, true
					}
				}
			}
			return doc, false
		}
		if !hasTemplateV1Magic(doc, templateV1StoredMagic) {
			// Already JSON (e.g. caller JSON input or reconstructed typed payload).
			return doc, true
		}
		// Stored template-v1 payload (TD1D / slotted): resolve via a lock-free
		// snapshot capture while the collection and its templates are still live,
		// respecting txnCommitMu -> schemaMu -> mutationMu -> vectorDDLMutationMu
		// -> domain.mu -> changeStreamCommitMu -> hub.mu.
		if read := getNativeRead(coll); read != nil {
			if materialized, err := read.templateJSON(doc); err == nil {
				return materialized, true
			}
			return doc, false
		}
		if resolver := getSnapResolver(coll); resolver != nil {
			if materialized, err := templateV1StoredDocumentJSON(doc, resolver); err == nil {
				return materialized, true
			}
		}
		return doc, false
	}

	for i := range drafts {
		d := &drafts[i]
		if d.documentFormat != DocumentFormatTemplateV1 || (len(d.fullDocument) == 0 && len(d.priorDocument) == 0) {
			continue
		}
		fullDoc, fullOK := materializeDoc(d.collection, d.fullDocument)
		priorDoc, priorOK := materializeDoc(d.collection, d.priorDocument)
		d.fullDocument = fullDoc
		d.priorDocument = priorDoc
		if fullOK && priorOK {
			d.documentFormat = DocumentFormatJSON
		}
	}
}

func (m *CollectionManager) emitChangeEvents(drafts []changeEventDraft) {
	if !m.changeStreamEnabled() || len(drafts) == 0 {
		return
	}
	m.materializeTemplateV1ChangeEventDrafts(drafts)
	hub := m.getChangeStreamHub()
	hub.mu.Lock()
	defer hub.mu.Unlock()
	if hub.closed {
		return
	}
	if !hub.historyPersist && len(hub.watchers) == 0 {
		hub.disableCaptureLocked(m)
		return
	}

	lsn := hub.lastLSN + 1
	if db := m.backendDBForChangeStream(); db != nil {
		if next := db.CommandWALNextLSN(); next > 1 {
			if walLSN := next - 1; walLSN > lsn {
				lsn = walLSN
			}
		}
	}
	hub.lastLSN = lsn
	now := time.Now().UTC()

	emitted := make([]ChangeEvent, len(drafts))
	for i := range drafts {
		d := &drafts[i]
		tok := ChangeResumeToken{LSN: lsn, OpIndex: uint32(i)}
		var idCopy []byte
		if len(d.docID) > 0 {
			idCopy = bytes.Clone(d.docID)
		}
		var docCopy []byte
		if len(d.fullDocument) > 0 {
			docCopy = bytes.Clone(d.fullDocument)
		}
		var priorCopy []byte
		if len(d.priorDocument) > 0 {
			priorCopy = bytes.Clone(d.priorDocument)
		}
		ev := ChangeEvent{
			Token:          tok,
			OperationType:  d.op,
			Collection:     d.collection,
			ToCollection:   d.toCollection,
			DocumentID:     idCopy,
			FullDocument:   docCopy,
			PriorDocument:  priorCopy,
			DocumentFormat: d.documentFormat,
			ClusterTime:    now,
			CommittedLSN:   lsn,
		}
		emitted[i] = ev
		hub.lastToken = tok
	}

	var (
		evictedFromKV   []ChangeEvent
		retainedEmitted []ChangeEvent
	)
	if hub.maxHistory > 0 {
		if len(emitted) >= hub.maxHistory {
			prevLast, hadPrev := hub.historyLast()
			if hub.historyLen() > 0 {
				if !hub.persistedUpTo.IsZero() {
					for i := 0; i < hub.historyLen(); i++ {
						ev := hub.historyAt(i)
						if ev.Token.Compare(hub.persistedUpTo) <= 0 {
							evictedFromKV = append(evictedFromKV, ev)
						}
					}
				}
				hub.historyClear()
			}
			droppedFromEmitted := len(emitted) - hub.maxHistory
			if droppedFromEmitted > 0 {
				hub.trimmedThrough = emitted[droppedFromEmitted-1].Token
			} else if hadPrev {
				hub.trimmedThrough = prevLast.Token
			}
			retainedEmitted = emitted[droppedFromEmitted:]
			for i := range retainedEmitted {
				_, _ = hub.historyAppend(retainedEmitted[i])
			}
		} else {
			retainedEmitted = emitted
			for i := range emitted {
				if evicted, ok := hub.historyAppend(emitted[i]); ok {
					hub.trimmedThrough = evicted.Token
					if !hub.persistedUpTo.IsZero() && evicted.Token.Compare(hub.persistedUpTo) <= 0 {
						evictedFromKV = append(evictedFromKV, evicted)
					}
				}
			}
		}
	}

	if hub.historyPersist {
		if err := hub.persistDeltaLocked(m, retainedEmitted, evictedFromKV); err != nil {
			if hub.lastToken.Compare(hub.trimmedThrough) > 0 {
				hub.trimmedThrough = hub.lastToken
			}
			hub.historyClear()
			hub.persistDirty = true
		} else {
			hub.persistDirty = false
		}
	} else if len(evictedFromKV) > 0 {
		if err := hub.persistDeltaLocked(m, nil, evictedFromKV); err != nil {
			hub.persistDirty = true
		}
	}

	for w := range hub.watchers {
		for i := range emitted {
			if matchesWatchEvent(w.collection, w.collectionPrefix, emitted[i]) {
				if filteredEv, ok := w.filterRLSEvent(emitted[i]); ok {
					w.enqueue(filteredEv)
				}
			}
		}
	}
}

func (h *changeStreamHub) persistDeltaLocked(m *CollectionManager, added, evicted []ChangeEvent) error {
	db := m.backendDBForChangeStream()
	if db == nil && h.shared != nil {
		db = h.shared.db
	}
	if db == nil || db.IsClosing() {
		return nil
	}
	ops := make([]backenddb.SystemKVOp, 0, len(added)+len(evicted)+1)
	for i := range evicted {
		ops = append(ops, backenddb.SystemKVOp{
			Key:    changeStreamEventKey(evicted[i].Token),
			Delete: true,
		})
	}
	for i := range added {
		raw, err := json.Marshal(added[i])
		if err != nil {
			return fmt.Errorf("collections: marshal change stream event %s: %w", added[i].Token.EncodeHex(), err)
		}
		ops = append(ops, backenddb.SystemKVOp{
			Key:   changeStreamEventKey(added[i].Token),
			Value: raw,
		})
	}
	lastCommandWALLSN := h.lastCommandWALLSN
	if walLSN := currentCommandWALLSN(db); walLSN > lastCommandWALLSN {
		lastCommandWALLSN = walLSN
	}
	meta := changeStreamPersistedMeta{
		HistoryPersist:    h.historyPersist,
		LastLSN:           h.lastLSN,
		LastCommandWALLSN: lastCommandWALLSN,
		LastToken:         h.lastToken,
		TrimmedThrough:    h.trimmedThrough,
		MaxEvents:         h.maxHistory,
	}
	rawMeta, err := json.Marshal(meta)
	if err != nil {
		return fmt.Errorf("collections: marshal change stream metadata: %w", err)
	}
	ops = append(ops, backenddb.SystemKVOp{
		Key:   []byte(systemChangeStreamMetaKey),
		Value: rawMeta,
	})
	if len(ops) == 0 {
		return nil
	}
	if err := db.ApplySystemOps(ops, db.CommandWALEnabled()); err != nil {
		return err
	}
	h.lastCommandWALLSN = lastCommandWALLSN
	if len(added) > 0 && added[len(added)-1].Token.Compare(h.persistedUpTo) > 0 {
		h.persistedUpTo = added[len(added)-1].Token
	}
	return nil
}

func closeChangeStreamWatchers(watchers []*ChangeStream) {
	for _, w := range watchers {
		w.mu.Lock()
		if !w.closed {
			w.closed = true
			w.queue = nil
			w.head = 0
			close(w.done)
		}
		w.mu.Unlock()
	}
}

func (s *sharedChangeStreamState) closeForDB() {
	if s == nil {
		return
	}
	hub := s.hub
	commitLocked := s.commitMu.TryLock()
	if !commitLocked && s.active.Load() {
		s.commitMu.Lock()
		commitLocked = true
	}
	hub.mu.Lock()
	sharedChangeStreamRegistryMu.Lock()
	if sharedChangeStreamRegistry[s.db] == s {
		delete(sharedChangeStreamRegistry, s.db)
	}
	s.active.Store(false)
	sharedChangeStreamRegistryMu.Unlock()

	var watchers []*ChangeStream
	if !hub.closed {
		hub.closed = true
		if !hub.historyPersist {
			// Record a durable loss boundary so reopening without durable history
			// fails closed instead of silently skipping mutations committed before
			// the next Watch.
			hub.disableCaptureLocked(nil)
		} else if (hub.historyLen() > 0 && hub.lastToken.Compare(hub.persistedUpTo) > 0) || hub.persistDirty || currentCommandWALLSN(s.db) > hub.lastCommandWALLSN {
			var pending []ChangeEvent
			for i := 0; i < hub.historyLen(); i++ {
				ev := hub.historyAt(i)
				if ev.Token.Compare(hub.persistedUpTo) > 0 {
					pending = append(pending, ev)
				}
			}
			if err := hub.persistDeltaLocked(nil, pending, nil); err == nil {
				hub.persistDirty = false
			}
		}
		hub.historyClear()
		hub.history = nil
		watchers = make([]*ChangeStream, 0, len(hub.watchers))
		for w := range hub.watchers {
			watchers = append(watchers, w)
			delete(hub.watchers, w)
		}
	}
	hub.mu.Unlock()
	if commitLocked {
		s.commitMu.Unlock()
	}

	closeChangeStreamWatchers(watchers)
}

func (m *CollectionManager) closeChangeStreams() {
	if m == nil {
		return
	}
	m.changeStreamInitMu.Lock()
	hub := m.changeStreams
	m.changeStreamInitMu.Unlock()
	if hub == nil {
		return
	}

	if hub.shared != nil && !hub.shared.active.Load() && m.changeStreamOwner.Load() == 0 {
		m.changeStreamActive.Store(false)
		return
	}
	commitMu := &m.changeStreamCommitMu
	if hub.shared != nil {
		commitMu = &hub.shared.commitMu
	}
	commitLocked := commitMu.TryLock()
	if !commitLocked && (hub.shared == nil || hub.shared.active.Load()) {
		commitMu.Lock()
		commitLocked = true
	}
	if commitLocked {
		defer commitMu.Unlock()
	}

	hub.mu.Lock()
	m.changeStreamActive.Store(false)
	if hub.closed {
		hub.mu.Unlock()
		return
	}

	var watchers []*ChangeStream
	if shared := hub.shared; shared != nil {
		// Keep the DB-scoped shared hub alive for the full lifetime of shared.db
		// so surviving hookless writers and newly opened observer managers share
		// the same live hub until db.Close() runs shared.closeForDB().
		ownerID := m.changeStreamOwner.Load()
		if ownerID != 0 {
			for w := range hub.watchers {
				if w.ownerID == ownerID {
					watchers = append(watchers, w)
					delete(hub.watchers, w)
				}
			}
		}
		if !hub.historyPersist && len(hub.watchers) == 0 {
			hub.disableCaptureLocked(m)
		} else if hub.historyPersist && ((hub.historyLen() > 0 && hub.lastToken.Compare(hub.persistedUpTo) > 0) || hub.persistDirty || currentCommandWALLSN(shared.db) > hub.lastCommandWALLSN) {
			var pending []ChangeEvent
			for i := 0; i < hub.historyLen(); i++ {
				ev := hub.historyAt(i)
				if ev.Token.Compare(hub.persistedUpTo) > 0 {
					pending = append(pending, ev)
				}
			}
			if err := hub.persistDeltaLocked(m, pending, nil); err == nil {
				hub.persistDirty = false
			}
		}
		shared.active.Store(hub.historyPersist || len(hub.watchers) > 0)
		hub.mu.Unlock()
	} else {
		hub.closed = true
		hub.setActiveLocked(m, false)
		hub.historyClear()
		hub.history = nil
		for w := range hub.watchers {
			watchers = append(watchers, w)
			delete(hub.watchers, w)
		}
		hub.mu.Unlock()
	}

	closeChangeStreamWatchers(watchers)
}

func (c *Collection) currentDocumentFormat() DocumentFormat {
	if c == nil {
		return DocumentFormatJSON
	}
	if meta := c.meta.Load(); meta != nil && meta.Options.DocumentFormat != "" {
		return meta.Options.DocumentFormat
	}
	return DocumentFormatJSON
}

func (c *Collection) emitInsertBatchChangeEvents(resultIDs, inputIDs, documents [][]byte) {
	if c == nil || !c.manager.changeStreamEnabled() || len(documents) == 0 {
		return
	}
	ids := resultIDs
	if len(ids) != len(documents) {
		ids = inputIDs
	}
	format := c.currentDocumentFormat()
	drafts := make([]changeEventDraft, len(documents))
	for i := range documents {
		var id []byte
		if i < len(ids) {
			id = ids[i]
		}
		drafts[i] = changeEventDraft{
			op:             ChangeOpInsert,
			collection:     c.name,
			docID:          id,
			fullDocument:   documents[i],
			documentFormat: format,
		}
	}
	c.manager.emitChangeEvents(drafts)
}

func (c *Collection) emitDeleteBatchChangeEvents(ids [][]byte) {
	c.emitDeleteBatchChangeEventsWithPriors(ids, nil)
}

func (c *Collection) emitDeleteBatchChangeEventsWithPriors(ids [][]byte, priors [][]byte) {
	if c == nil || !c.manager.changeStreamEnabled() || len(ids) == 0 {
		return
	}
	format := c.currentDocumentFormat()
	drafts := make([]changeEventDraft, len(ids))
	for i, id := range ids {
		var prior []byte
		if i < len(priors) {
			prior = priors[i]
		}
		drafts[i] = changeEventDraft{
			op:             ChangeOpDelete,
			collection:     c.name,
			docID:          id,
			priorDocument:  prior,
			documentFormat: format,
		}
	}
	c.manager.emitChangeEvents(drafts)
}

func (g *nativeJSONTxnBinding) changeStreamUpdateDocs(id []byte) (priorDoc, updatedDoc []byte) {
	if g == nil || len(id) == 0 {
		return nil, nil
	}
	if row := g.rows.find(id); row != nil {
		return row.opening, row.current
	}
	if img, ok := g.typedUpdateImages[string(id)]; ok {
		return img.prior, img.updated
	}
	return nil, nil
}

func (c *Collection) buildUpdateBatchChangeEvents(g *nativeJSONTxnBinding, items []UpdateBatchItem, results []UpdateBatchResult) []changeEventDraft {
	if c == nil || len(items) == 0 || len(results) != len(items) {
		return nil
	}
	format := c.currentDocumentFormat()
	var drafts []changeEventDraft
	for i, res := range results {
		if res.Modified {
			priorDoc, updatedDoc := g.changeStreamUpdateDocs(items[i].DocumentID)
			drafts = append(drafts, changeEventDraft{
				op:             ChangeOpUpdate,
				collection:     c.name,
				docID:          items[i].DocumentID,
				fullDocument:   bytes.Clone(updatedDoc),
				priorDocument:  bytes.Clone(priorDoc),
				documentFormat: format,
			})
		}
	}
	return drafts
}

func (c *Collection) buildBSONSetBatchChangeEvents(g *nativeJSONTxnBinding, items []BSONSetUpdateBatchItem, results []UpdateBatchResult) []changeEventDraft {
	if c == nil || len(items) == 0 || len(results) != len(items) {
		return nil
	}
	format := c.currentDocumentFormat()
	var drafts []changeEventDraft
	for i, res := range results {
		if res.Modified {
			priorDoc, updatedDoc := g.changeStreamUpdateDocs(items[i].DocumentID)
			drafts = append(drafts, changeEventDraft{
				op:             ChangeOpUpdate,
				collection:     c.name,
				docID:          items[i].DocumentID,
				fullDocument:   bytes.Clone(updatedDoc),
				priorDocument:  bytes.Clone(priorDoc),
				documentFormat: format,
			})
		}
	}
	return drafts
}

func (c *Collection) buildTemplateV1PatchBatchChangeEvents(g *nativeJSONTxnBinding, items []TemplateV1PatchBatchItem, results []UpdateBatchResult) []changeEventDraft {
	if c == nil || len(items) == 0 || len(results) != len(items) {
		return nil
	}
	format := c.currentDocumentFormat()
	var drafts []changeEventDraft
	for i, res := range results {
		if res.Modified {
			priorDoc, updatedDoc := g.changeStreamUpdateDocs(items[i].DocumentID)
			drafts = append(drafts, changeEventDraft{
				op:             ChangeOpUpdate,
				collection:     c.name,
				docID:          items[i].DocumentID,
				fullDocument:   bytes.Clone(updatedDoc),
				priorDocument:  bytes.Clone(priorDoc),
				documentFormat: format,
			})
		}
	}
	return drafts
}

func (c *Collection) emitUpdateBatchOwnedChangeEvents(items []updateBatchItem, results []UpdateBatchResult, priorDocs, updatedDocs [][]byte) {
	if c == nil || !c.manager.changeStreamEnabled() || len(items) == 0 || len(results) != len(items) {
		return
	}
	format := c.currentDocumentFormat()
	drafts := make([]changeEventDraft, 0, len(items))
	for i := range items {
		if !results[i].Modified {
			continue
		}
		op := items[i].changeOp
		if op == "" {
			op = ChangeOpUpdate
		}
		fullDoc := items[i].replaceDoc
		if len(fullDoc) == 0 && i < len(updatedDocs) {
			fullDoc = updatedDocs[i]
		}
		var priorDoc []byte
		if op == ChangeOpUpdate && i < len(priorDocs) {
			priorDoc = priorDocs[i]
		}
		drafts = append(drafts, changeEventDraft{
			op:             op,
			collection:     c.name,
			docID:          items[i].DocumentID,
			fullDocument:   fullDoc,
			priorDocument:  priorDoc,
			documentFormat: format,
		})
	}
	if len(drafts) > 0 {
		c.manager.emitChangeEvents(drafts)
	}
}

func (c *Collection) buildSourceReplacementChangeEvents(plan *sourceReplacementPlan, nextCatalog *collectionCatalog) []changeEventDraft {
	if c == nil || plan == nil || (len(plan.deleteColumnDocs) == 0 && len(plan.insertColumnDocs) == 0) {
		return nil
	}
	format := c.currentDocumentFormat()
	drafts := make([]changeEventDraft, 0, len(plan.deleteColumnDocs)+len(plan.insertColumnDocs))

	var deletedIDs map[string]struct{}
	if len(plan.deleteColumnDocs) > 0 {
		deletedIDs = make(map[string]struct{}, len(plan.deleteColumnDocs))
		for _, doc := range plan.deleteColumnDocs {
			deletedIDs[string(doc.ID)] = struct{}{}
		}
	}
	var insertedIDs map[string]struct{}
	if len(plan.deleteColumnDocs) > 0 && len(plan.insertColumnDocs) > 0 {
		insertedIDs = make(map[string]struct{}, len(plan.insertColumnDocs))
		for _, doc := range plan.insertColumnDocs {
			insertedIDs[string(doc.ID)] = struct{}{}
		}
	}
	for _, doc := range plan.deleteColumnDocs {
		if _, replaced := insertedIDs[string(doc.ID)]; replaced {
			continue
		}
		drafts = append(drafts, changeEventDraft{
			op:             ChangeOpDelete,
			collection:     c.name,
			docID:          doc.ID,
			documentFormat: format,
		})
	}
	var postSnap *backenddb.Snapshot
	defer func() {
		if postSnap != nil {
			_ = postSnap.Close()
		}
	}()
	for _, doc := range plan.insertColumnDocs {
		op := ChangeOpInsert
		if _, replaced := deletedIDs[string(doc.ID)]; replaced {
			op = ChangeOpReplace
		}
		fullDoc := doc.Document
		docFormat := format
		if doc.declaredValuesReady && nextCatalog != nil && c.db != nil {
			if postSnap == nil {
				postSnap = c.db.AcquireSnapshot()
				if postSnap != nil {
					postSnap.DetachForegroundRead()
				}
			}
			if postSnap != nil {
				if reconstructed, err := c.reconstructColumnDocumentAtSnapshot(postSnap, nextCatalog, doc.ID, doc.Document); err == nil {
					fullDoc = reconstructed
					docFormat = DocumentFormatJSON
				}
			}
		}
		drafts = append(drafts, changeEventDraft{
			op:             op,
			collection:     c.name,
			docID:          doc.ID,
			fullDocument:   fullDoc,
			documentFormat: docFormat,
		})
	}
	return drafts
}

func (r *NativeJSONRead) reconstructTypedBatchChangeDocuments(ids, retained [][]byte, columns []TypedColumnBatch) [][]byte {
	if r == nil || len(ids) == 0 || len(ids) != len(retained) {
		return retained
	}
	p, err := newTrustedTypedProjection(r.meta, ids, retained, columns)
	if err != nil {
		return retained
	}
	docs := make([][]byte, len(retained))
	for i, id := range ids {
		row := columnDeclaredRow{Values: p.typedRows[string(id)]}
		if full, err := r.reconstructPendingTyped(&row, retained[i]); err == nil {
			docs[i] = full
			continue
		}
		docs[i] = retained[i]
	}
	return docs
}

func (c *Collection) emitReplaceTypedBatchChangeEvents(ids, retained [][]byte, results []UpdateBatchResult) {
	if c == nil || !c.manager.changeStreamEnabled() || len(ids) == 0 || len(results) != len(ids) {
		return
	}
	format := c.currentDocumentFormat()
	var drafts []changeEventDraft
	for i, res := range results {
		if !res.Modified {
			continue
		}
		var doc []byte
		if i < len(retained) {
			doc = retained[i]
		}
		drafts = append(drafts, changeEventDraft{
			op:             ChangeOpReplace,
			collection:     c.name,
			docID:          ids[i],
			fullDocument:   doc,
			documentFormat: format,
		})
	}
	if len(drafts) > 0 {
		c.manager.emitChangeEvents(drafts)
	}
}

func (c *Collection) buildReplaceTypedSourceChangeEvents(g *nativeJSONTxnBinding, deleted, ids, retained [][]byte, results []UpdateBatchResult, upsert bool) []changeEventDraft {
	if c == nil || (len(deleted) == 0 && len(ids) == 0) {
		return nil
	}
	format := c.currentDocumentFormat()
	drafts := make([]changeEventDraft, 0, len(deleted)+len(ids))
	if !upsert {
		var replacedIDs map[string]struct{}
		if len(deleted) > 0 && len(ids) > 0 {
			replacedIDs = make(map[string]struct{}, len(ids))
			for _, id := range ids {
				replacedIDs[string(id)] = struct{}{}
			}
		}
		for _, id := range deleted {
			if _, ok := replacedIDs[string(id)]; ok {
				continue
			}
			if g != nil {
				found, _, err := g.probe.typedRowEqual(id, nil, nil)
				if err != nil || !found {
					continue
				}
			}
			drafts = append(drafts, changeEventDraft{
				op:             ChangeOpDelete,
				collection:     c.name,
				docID:          id,
				documentFormat: format,
			})
		}
		for i, id := range ids {
			op := ChangeOpInsert
			if i < len(results) && results[i].Matched {
				op = ChangeOpReplace
			}
			var doc []byte
			if i < len(retained) {
				doc = retained[i]
			}
			drafts = append(drafts, changeEventDraft{
				op:             op,
				collection:     c.name,
				docID:          id,
				fullDocument:   doc,
				documentFormat: format,
			})
		}
		return drafts
	}
	for i, id := range ids {
		matched := i < len(results) && results[i].Matched
		if matched && !results[i].Modified {
			continue
		}
		op := ChangeOpInsert
		if matched {
			op = ChangeOpReplace
		}
		var doc []byte
		if i < len(retained) {
			doc = retained[i]
		}
		drafts = append(drafts, changeEventDraft{
			op:             op,
			collection:     c.name,
			docID:          id,
			fullDocument:   doc,
			documentFormat: format,
		})
	}
	return drafts
}

// EmitDropDatabaseChangeEvent atomically emits a dropDatabase event followed by
// a database-scoped invalidate event so database-wide change streams terminate
// with a resumable invalidation boundary.
func (m *CollectionManager) EmitDropDatabaseChangeEvent(dbName string) {
	if m == nil || dbName == "" {
		return
	}
	prefix := dbName
	if !strings.HasSuffix(prefix, ".") {
		prefix += "."
	}
	csCaptured, csExclusive := m.enterChangeStreamCommit()
	defer m.exitChangeStreamCommit(csExclusive)
	if csCaptured {
		drafts := []changeEventDraft{
			{
				op:         ChangeOpDropDatabase,
				collection: prefix,
			},
			{
				op:         ChangeOpInvalidate,
				collection: prefix,
			},
		}
		m.emitChangeEvents(drafts)
	}
}
