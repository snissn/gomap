package caching

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"unsafe"
	"weak"

	"github.com/snissn/gomap/TreeDB/batch"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/iterator"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
	"github.com/snissn/gomap/TreeDB/internal/merging"
	"github.com/snissn/gomap/TreeDB/internal/mvcckey"
	publiciterator "github.com/snissn/gomap/TreeDB/iterator"
	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/page"
	"github.com/snissn/gomap/TreeDB/pager"
	"github.com/snissn/gomap/TreeDB/tree"
)

// Snapshot is a consistent point-in-time view of the cached+backend TreeDB state.
//
// Snapshot isolation in cached mode is implemented by rotating any pending writes
// out of the mutable memtables into the immutable queue, then reading from:
//   - the frozen queue (stored oldest-to-newest, scanned newest-to-oldest)
//   - the backend snapshot
//
// Mutable memtables are intentionally ignored so that writes after AcquireSnapshot
// are not visible through the snapshot.
//
// Snapshot pointers are single-use: after Close returns, callers must discard the
// pointer and treat further use as invalid.
//
// The exported handle stays compact (56 B) and unpooled so stale post-Close
// aliases always observe ErrClosed without risking address reuse. Heavy state
// lives in *cachingSnapshotBody, which is pooled for ordinary snapshots and
// detached only after all readers/iterators drain and cleanup succeeds.
type Snapshot struct {
	*cachingSnapshotBody
	cowCache   *cowCache
	readState  atomic.Uint64
	generation atomic.Uint64
	iteratorMu sync.Mutex
	closed     atomic.Bool
	finalized  atomic.Bool
	bodyPooled bool
}

type cachingSnapshotBody struct {
	// Hot fields accessed on the backend-snapshot fast path live in the first
	// cache line so per-key AcquireSnapshot -> GetAppend -> Close avoids
	// touching cold COW / iterator / root-domain fields.
	db              *DB
	backend         *backenddb.Snapshot
	backendRootID   uint64
	backendFallback backendSnapshotLookup
	view            *memtableView
	publishedRoots  *publishedRootSet
	cowCut          *cowReadCut
	rootPointShards []rootDomainSnapshot // snapshot point roots; mutable runs are intentionally excluded
	coldDirty       bool
	backendInline   bool

	// Cold fields (only populated for pooled bodies, COW snapshots, root-domain views, or bound iterators).
	pooled           *pooledCachingSnapshotBody
	rootVersion      uint64
	rootSystem       rootDomainSnapshot
	rootIterator     rootDomainSnapshot
	cowDomains       *cowCutDomains
	cowPin           *memtable.COWView
	cowReader        *cowReadWorkspace
	cowReadMu        sync.Mutex
	iterators        map[*snapshotBoundIterator]struct{}
	cowIterators     *snapshotBoundIterator
	cowIteratorCount uint64
	cowDomainsLazy   atomic.Bool
}

// boundedCachingSnapshot pairs an exported Snapshot handle with its inline
// cachingSnapshotBody in a single admitted allocation for COW snapshots.
type boundedCachingSnapshot struct {
	snap Snapshot
	body cachingSnapshotBody
}

// pooledCachingSnapshotBody co-locates the pooled cachingSnapshotBody with an
// inline backenddb.Snapshot so ordinary caching.DB.AcquireSnapshot calls avoid
// heap-allocating a separate backenddb.Snapshot handle. COW snapshots use
// boundedCachingSnapshot directly and never allocate inlineBackend storage.
type pooledCachingSnapshotBody struct {
	body          cachingSnapshotBody
	inlineBackend backenddb.Snapshot
}

var cachingSnapshotBodyPool = sync.Pool{
	New: func() any {
		return &pooledCachingSnapshotBody{}
	},
}

func getCachingSnapshotBody() *pooledCachingSnapshotBody {
	p := cachingSnapshotBodyPool.Get().(*pooledCachingSnapshotBody)
	p.body.pooled = p
	return p
}

func putCachingSnapshotBody(p *pooledCachingSnapshotBody) {
	if p == nil {
		return
	}
	p.body.pooled = nil
	cachingSnapshotBodyPool.Put(p)
}

type ownedReadScratch struct {
	buf []byte
}

var ownedReadScratchPool = sync.Pool{
	New: func() any {
		return &ownedReadScratch{buf: make([]byte, 0, page.PageSize)}
	},
}

func getSnapshot() *Snapshot {
	// Exported Snapshot handles must have unique identities. Reusing an address
	// would let a stale pointer retained after Close operate on the new snapshot;
	// no generation stored in the reused object can distinguish those aliases.
	pooled := getCachingSnapshotBody()
	snap := &Snapshot{
		cachingSnapshotBody: &pooled.body,
		bodyPooled:          true,
	}
	snap.generation.Store(1)
	snap.closed.Store(true)
	snap.readState.Store(snapshotReadClosedBit)
	return snap
}

// newActiveSnapshotWithBody initializes an active exported Snapshot handle
// backed by a pooled body without acquiring iteratorMu twice on the unshared
// freshly allocated struct.
func newActiveSnapshotWithBody(pooled *pooledCachingSnapshotBody) *Snapshot {
	snap := &Snapshot{
		cachingSnapshotBody: &pooled.body,
		bodyPooled:          true,
	}
	snap.generation.Store(1)
	return snap
}

// newActiveSnapshot initializes an active exported Snapshot handle directly
// without acquiring iteratorMu twice on the unshared freshly allocated struct.
func newActiveSnapshot() *Snapshot {
	return newActiveSnapshotWithBody(getCachingSnapshotBody())
}

// newActiveCOWSnapshot initializes an active exported Snapshot handle with an
// inline cachingSnapshotBody in a single admitted allocation for COW captures.
func newActiveCOWSnapshot() *Snapshot {
	bs := &boundedCachingSnapshot{}
	bs.snap.cachingSnapshotBody = &bs.body
	bs.snap.generation.Store(1)
	return &bs.snap
}

func activateSnapshot(snap *Snapshot) *Snapshot {
	if snap == nil {
		return nil
	}
	snap.iteratorMu.Lock()
	snap.closed.Store(false)
	snap.readState.Store(0)
	snap.iteratorMu.Unlock()
	return snap
}

func scrubSnapshotBody(b *cachingSnapshotBody) {
	if b == nil {
		return
	}
	b.db = nil
	b.backend = nil
	b.backendRootID = 0
	b.backendFallback = backendSnapshotLookup{}
	b.backendInline = false
	b.pooled = nil
	if !b.coldDirty && b.view == nil && b.publishedRoots == nil && b.cowCut == nil &&
		b.rootPointShards == nil && b.iterators == nil && b.cowIterators == nil {
		return
	}
	b.coldDirty = false
	if b.view != nil {
		b.view = nil
	}
	if b.publishedRoots != nil {
		b.publishedRoots = nil
	}
	if b.cowCut != nil {
		b.cowCut = nil
	}
	if b.rootPointShards != nil {
		b.rootPointShards = nil
	}
	if b.rootVersion != 0 {
		b.rootVersion = 0
	}
	if b.rootSystem.mutable != nil || b.rootSystem.immutables != nil || b.rootSystem.published != nil || b.rootSystem.publishedRootID != 0 {
		b.rootSystem = rootDomainSnapshot{}
	}
	if b.rootIterator.mutable != nil || b.rootIterator.immutables != nil || b.rootIterator.published != nil || b.rootIterator.publishedRootID != 0 {
		b.rootIterator = rootDomainSnapshot{}
	}
	if b.cowDomains != nil {
		b.cowDomains = nil
	}
	if b.cowPin != nil {
		b.cowPin = nil
	}
	if b.cowReader != nil {
		b.cowReader = nil
	}
	if b.cowDomainsLazy.Load() {
		b.cowDomainsLazy.Store(false)
	}
	if b.iterators != nil {
		if len(b.iterators) != 0 {
			clear(b.iterators)
		}
		b.iterators = nil
	}
	if b.cowIterators != nil {
		b.cowIterators = nil
	}
	if b.cowIteratorCount != 0 {
		b.cowIteratorCount = 0
	}
}

func putSnapshot(snap *Snapshot) {
	if snap == nil {
		return
	}
	scrubSnapshotBody(snap.cachingSnapshotBody)
	if !snap.closed.Load() {
		snap.iteratorMu.Lock()
		snap.readState.Or(snapshotReadClosedBit)
		snap.closed.Store(true)
		snap.iteratorMu.Unlock()
	}
	// Do not make the exported handle reusable. A stale alias must remain closed.
}

func getOwnedReadScratch() *ownedReadScratch {
	scratch, _ := ownedReadScratchPool.Get().(*ownedReadScratch)
	if scratch == nil || cap(scratch.buf) != page.PageSize {
		return &ownedReadScratch{buf: make([]byte, 0, page.PageSize)}
	}
	scratch.buf = scratch.buf[:0]
	return scratch
}

func putOwnedReadScratch(scratch *ownedReadScratch) {
	if scratch == nil || cap(scratch.buf) != page.PageSize {
		return
	}
	scratch.buf = scratch.buf[:0]
	ownedReadScratchPool.Put(scratch)
}

type backendSnapshotProvider interface {
	AcquireSnapshot() *backenddb.Snapshot
}

type backendSnapshotIntoProvider interface {
	AcquireSnapshotInto(dst *backenddb.Snapshot) *backenddb.Snapshot
}

func snapshotRootDomainBlocksBackendFastPath(snap rootDomainSnapshot) bool {
	return rootDomainSnapshotHasInMemoryState(snap) || rootDomainSnapshotHasPublishedState(snap)
}

func snapshotRootDomainStaticBlocksBackendFastPath(snap rootDomainSnapshot) bool {
	return len(snap.immutables) != 0 || rootDomainSnapshotHasPublishedState(snap)
}

func (db *DB) memtableViewAllowsBackendSnapshotFastPath(view *memtableView) bool {
	if view == nil {
		return false
	}
	if len(view.queue) != 0 || view.publishedRoots != nil {
		return false
	}
	if db == nil || db.mutableBytes.Load() != 0 || !view.mutablesInitiallyEmpty || db.mutableDirtySeq.Load() != view.mutablesEmptyAtSeq {
		for _, mt := range view.mutables {
			if mt != nil && mt.Len() != 0 {
				return false
			}
		}
	}
	pointSnapshots := view.rootSnapshotShards
	if len(pointSnapshots) == 0 {
		pointSnapshots = view.rootPointShards
	}
	for i := range pointSnapshots {
		if snapshotRootDomainStaticBlocksBackendFastPath(pointSnapshots[i]) {
			return false
		}
	}
	return !snapshotRootDomainBlocksBackendFastPath(view.rootSystem) &&
		!snapshotRootDomainBlocksBackendFastPath(view.rootIterator)
}

func memtableViewAllowsBackendSnapshotFastPath(view *memtableView) bool {
	return (*DB)(nil).memtableViewAllowsBackendSnapshotFastPath(view)
}

func (db *DB) backendReadValueLogCleanForSnapshotFastPath() bool {
	if db == nil || !db.valueLogEnabled() {
		return true
	}
	dirtySeq := db.backendReadVlogDirtySeq.Load()
	return dirtySeq == 0 || dirtySeq == db.backendReadVlogFlushedSeq.Load()
}

const fastPathCleanViewCacheSize = 64

var fastPathCleanViewCache [fastPathCleanViewCacheSize]atomic.Pointer[weak.Pointer[memtableView]]

func memtableViewStaticAllowsBackendFastPath(cur *memtableView) bool {
	if cur == nil || len(cur.queue) != 0 || cur.publishedRoots != nil {
		return false
	}
	if cur.rootSystem.mutable != nil || cur.rootIterator.mutable != nil {
		return false
	}
	idx := (uintptr(unsafe.Pointer(cur)) >> 6) & (fastPathCleanViewCacheSize - 1)
	if cached := fastPathCleanViewCache[idx].Load(); cached != nil && cached.Value() == cur {
		return true
	}
	pointSnapshots := cur.rootSnapshotShards
	if len(pointSnapshots) == 0 {
		pointSnapshots = cur.rootPointShards
	}
	for i := range pointSnapshots {
		if snapshotRootDomainStaticBlocksBackendFastPath(pointSnapshots[i]) {
			return false
		}
	}
	if snapshotRootDomainStaticBlocksBackendFastPath(cur.rootSystem) ||
		snapshotRootDomainStaticBlocksBackendFastPath(cur.rootIterator) {
		return false
	}
	wp := weak.Make(cur)
	fastPathCleanViewCache[idx].Store(&wp)
	return true
}

// AcquireBackendSnapshotFastPath returns a backend snapshot when the cached
// layer has no mutable, queued, root-domain, or pending value-log state that the
// cached Snapshot wrapper must preserve. The returned snapshot has the normal
// backend snapshot lifetime and must be closed by the caller.
func (db *DB) AcquireBackendSnapshotFastPath() *backenddb.Snapshot {
	snap, _, _ := db.acquireBackendSnapshotFastPathInto(nil)
	return snap
}

func (db *DB) acquireBackendSnapshotFastPathInto(dst *backenddb.Snapshot) (snap *backenddb.Snapshot, inline bool, dstReusable bool) {
	if db == nil || db.backend == nil || db.closing.Load() {
		return nil, false, true
	}
	if db.cow != nil {
		return nil, false, true
	}
	if !db.backendReadValueLogCleanForSnapshotFastPath() {
		return nil, false, true
	}
	cur := db.memtables.Load()
	if cur == nil || len(cur.queue) != 0 || cur.publishedRoots != nil {
		return nil, false, true
	}
	if !(cur.mutablesInitiallyEmpty && db.mutableBytes.Load() == 0 && db.mutableDirtySeq.Load() == cur.mutablesEmptyAtSeq && memtableViewStaticAllowsBackendFastPath(cur)) {
		view := db.retainMemtableViewUntracked()
		if !db.memtableViewAllowsBackendSnapshotFastPath(view) {
			db.releaseUntrackedMemtableView(view)
			return nil, false, true
		}
		db.releaseUntrackedMemtableView(view)
	}

	var backendSnap *backenddb.Snapshot
	if dst != nil {
		if intoProvider, ok := db.backend.(backendSnapshotIntoProvider); ok {
			backendSnap = intoProvider.AcquireSnapshotInto(dst)
			inline = backendSnap == dst
		} else if provider, ok := db.backend.(backendSnapshotProvider); ok {
			backendSnap = provider.AcquireSnapshot()
		} else {
			return nil, false, true
		}
	} else {
		provider, ok := db.backend.(backendSnapshotProvider)
		if !ok {
			return nil, false, true
		}
		backendSnap = provider.AcquireSnapshot()
	}
	if backendSnap == nil {
		return nil, false, true
	}
	// A durability-none value-log flush can race between the clean check above
	// and the backend snapshot acquisition. If that happens, the raw backend
	// snapshot may see a newly-published pointer whose value-log tail still needs
	// the cached read barrier. Fail closed to the cached Snapshot wrapper.
	if !db.backendReadValueLogCleanForSnapshotFastPath() {
		if inline {
			reusable, _ := backendSnap.CloseAndResetInline()
			return nil, false, reusable
		}
		_ = backendSnap.Close()
		return nil, false, true
	}
	return backendSnap, inline, true
}

// AcquireSnapshot returns a cached snapshot that includes queued memtable writes.
func (db *DB) AcquireSnapshot() *Snapshot {
	if db == nil || db.backend == nil || db.closing.Load() {
		return nil
	}
	if db.cow != nil {
		return db.acquireCOWSnapshot()
	}
	snapshotDebug := iteratorDebugEnabled.Load()
	if snapshotDebug {
		db.snapshotCallsTotal.Add(1)
	}
	pooled := getCachingSnapshotBody()
	if backendSnap, inline, dstReusable := db.acquireBackendSnapshotFastPathInto(&pooled.inlineBackend); backendSnap != nil {
		var backendRootID uint64
		if state, ok := backendSnap.StateToken(); ok {
			backendRootID = state.RootPageID
		}
		snap := newActiveSnapshotWithBody(pooled)
		snap.db = db
		snap.backend = backendSnap
		snap.backendInline = inline
		snap.backendRootID = backendRootID
		snap.backendFallback = backendSnapshotLookup{db: db, snapshot: backendSnap, rootID: backendRootID}
		return snap
	} else if !dstReusable {
		pooled = getCachingSnapshotBody()
	}

	view := db.retainMemtableView()
	needsRotate := db.mutableBytes.Load() > 0
	if !needsRotate && view != nil && !(view.mutablesInitiallyEmpty && db.mutableDirtySeq.Load() == view.mutablesEmptyAtSeq) {
		for _, mt := range view.mutables {
			if mt != nil && mt.Len() != 0 {
				needsRotate = true
				break
			}
		}
	}
	if view != nil && needsRotate {
		db.releaseMemtableView(view)
		view = nil

		db.mu.Lock()
		rotate := db.mutableBytes.Load() > 0
		if !rotate {
			for i := range db.mutableShards {
				mt := db.mutableShards[i].mem
				if mt != nil && mt.Len() != 0 {
					rotate = true
					break
				}
			}
		}
		if rotate {
			queueStart := len(db.queue)
			// Rotate to freeze the mutable memtables for snapshot isolation. Use the
			// iterator prealloc policy to keep the rotation cheap for read-heavy paths.
			if err := db.rotateMemtableLockedForIterator(minMemtablePrealloc); err != nil {
				db.mu.Unlock()
				if db.notifyError != nil {
					db.notifyError(err)
				}
				putCachingSnapshotBody(pooled)
				return nil
			}
			if snapshotDebug {
				db.snapshotRotationsTotal.Add(1)
				// Every shard is replaced, including empty/unrelated shards.
				db.snapshotRotatedShardsTotal.Add(uint64(len(db.mutableShards)))
				for _, mt := range db.queue[queueStart:] {
					db.snapshotEnqueuedRecordsTotal.Add(uint64(mt.Len()))
					db.snapshotEnqueuedBytesTotal.Add(uint64(mt.Size()))
				}
			}
		}
		view = db.retainMemtableView()
		db.mu.Unlock()
	}

	var (
		viewRootVersion     uint64
		viewRootPointShards []rootDomainSnapshot
		viewRootSystem      rootDomainSnapshot
		viewRootIterator    rootDomainSnapshot
		viewPublishedRoots  *publishedRootSet
	)
	if view != nil {
		viewRootVersion = view.rootVersion
		viewRootPointShards = view.rootSnapshotShards
		viewRootSystem = view.rootSystem
		viewRootIterator = view.rootIterator
		viewPublishedRoots = view.publishedRoots
		if len(view.queue) == 0 {
			if viewPublishedRoots == nil {
				viewRootVersion = 0
				viewRootPointShards = nil
				viewRootSystem = rootDomainSnapshot{}
				viewRootIterator = rootDomainSnapshot{}
			}
			db.releaseMemtableView(view)
			view = nil
		}
	}

	var backendSnap *backenddb.Snapshot
	var backendInline bool
	if intoProvider, ok := db.backend.(backendSnapshotIntoProvider); ok {
		backendSnap = intoProvider.AcquireSnapshotInto(&pooled.inlineBackend)
		backendInline = backendSnap == &pooled.inlineBackend
	} else if provider, ok := db.backend.(backendSnapshotProvider); ok {
		backendSnap = provider.AcquireSnapshot()
	} else {
		if view != nil {
			db.releaseMemtableView(view)
		}
		putCachingSnapshotBody(pooled)
		return nil
	}
	if backendSnap == nil {
		if view != nil {
			db.releaseMemtableView(view)
		}
		putCachingSnapshotBody(pooled)
		return nil
	}

	var backendRootID uint64
	if state, ok := backendSnap.StateToken(); ok {
		backendRootID = state.RootPageID
	}
	snap := newActiveSnapshotWithBody(pooled)
	snap.db = db
	snap.view = view
	snap.backend = backendSnap
	snap.backendInline = backendInline
	snap.backendRootID = backendRootID
	snap.backendFallback = backendSnapshotLookup{db: db, snapshot: backendSnap, rootID: backendRootID}
	snap.rootVersion = viewRootVersion
	snap.rootPointShards = viewRootPointShards
	snap.rootSystem = viewRootSystem
	snap.rootIterator = viewRootIterator
	snap.publishedRoots = viewPublishedRoots
	snap.coldDirty = true
	if snap.publishedRoots == nil {
		db.rootPublishStats.backendFallbacks.Add(1)
	}
	return snap
}

func (s *Snapshot) Pager() *pager.Pager {
	if err := s.beginRead(); err != nil {
		return nil
	}
	defer s.endRead()
	if s.backend == nil {
		return nil
	}
	return s.backend.Pager()
}

func (s *Snapshot) State() *backenddb.DBState {
	if err := s.beginRead(); err != nil {
		return nil
	}
	defer s.endRead()
	if s.backend == nil {
		return nil
	}
	return s.backend.State()
}

func (s *Snapshot) StateToken() (backenddb.StateToken, bool) {
	if err := s.beginRead(); err != nil {
		return backenddb.StateToken{}, false
	}
	defer s.endRead()
	if s.backend == nil {
		return backenddb.StateToken{}, false
	}
	return s.backend.StateToken()
}

func (s *Snapshot) Close() error {
	if s == nil {
		return nil
	}
	s.iteratorMu.Lock()
	if s.closed.Load() {
		s.iteratorMu.Unlock()
		return nil
	}
	s.closed.Store(true)
	oldReadState := s.readState.Or(snapshotReadClosedBit)
	if s.cachingSnapshotBody == nil {
		s.finalized.Store(true)
		s.iteratorMu.Unlock()
		return nil
	}
	if len(s.iterators) != 0 || s.cowIterators != nil {
		s.invalidateBoundIteratorsLocked()
	}
	shouldFinalize := len(s.iterators) == 0 && s.cowIteratorCount == 0 &&
		oldReadState&^snapshotReadClosedBit == 0 && !s.finalized.Load()
	if shouldFinalize {
		s.finalized.Store(true)
	}
	s.iteratorMu.Unlock()
	if !shouldFinalize {
		return nil
	}
	return s.finalizeClosed()
}

func (s *Snapshot) finalizeCloseIfUnreferenced() error {
	s.iteratorMu.Lock()
	if s.finalized.Load() || s.cachingSnapshotBody == nil {
		s.iteratorMu.Unlock()
		return nil
	}
	if len(s.iterators) != 0 || s.cowIteratorCount != 0 || s.readState.Load() != snapshotReadClosedBit || !s.finalized.CompareAndSwap(false, true) {
		s.iteratorMu.Unlock()
		return nil
	}
	s.iteratorMu.Unlock()
	return s.finalizeClosed()
}

func (s *Snapshot) finalizeClosed() error {
	var err error
	backendReusable := true
	if s.cowCut != nil {
		s.cowDomainsLazy.Store(false)
		s.rootPointShards = nil
		s.rootIterator = rootDomainSnapshot{}
		if d := s.cowDomains; d != nil {
			s.cowDomains = nil
			s.cowCut.releaseDomains(d)
		}
		reader, pin := s.cowReader, s.cowPin
		s.cowReader, s.cowPin = nil, nil
		if reader != nil {
			reader.releaseSnapshotScratchWithView(pin)
		} else if pin != nil {
			pin.Close()
		}
		err = s.db.cow.releaseCut(s.cowCut)
	} else if s.backend != nil {
		if s.backendInline {
			backendReusable, err = s.backend.CloseAndResetInline()
		} else {
			err = s.backend.Close()
		}
	}
	if s.view != nil && s.db != nil {
		s.db.releaseMemtableView(s.view)
	}
	canPoolBody := err == nil && s.bodyPooled && backendReusable
	var pooled *pooledCachingSnapshotBody
	if canPoolBody {
		pooled = s.pooled
	}
	putSnapshot(s)
	if canPoolBody {
		s.iteratorMu.Lock()
		s.cachingSnapshotBody = nil
		s.iteratorMu.Unlock()
		putCachingSnapshotBody(pooled)
	}
	return err
}

func (s *Snapshot) lookupQueueEntry(key []byte) (val []byte, ptr page.ValuePtr, flags byte, found bool) {
	val, ptr, flags, _, found, _ = s.lookupRootDomainEntryWithRevision(key)
	return val, ptr, flags, found
}

func (s *Snapshot) lookupQueueEntryWithRevision(key []byte) (val []byte, ptr page.ValuePtr, flags byte, revision page.EntryRevision, found bool) {
	val, ptr, flags, revision, found, _ = s.lookupRootDomainEntryWithRevision(key)
	return val, ptr, flags, revision, found
}

func (s *Snapshot) lookupRootDomainSnapshotEntry(key []byte) (snap rootDomainSnapshot, val []byte, ptr page.ValuePtr, flags byte, found bool, source rootDomainEntrySource) {
	snap, val, ptr, flags, _, found, source = s.lookupRootDomainSnapshotEntryWithRevision(key)
	return snap, val, ptr, flags, found, source
}

func (s *Snapshot) lookupRootDomainSnapshotEntryWithRevision(key []byte) (snap rootDomainSnapshot, val []byte, ptr page.ValuePtr, flags byte, revision page.EntryRevision, found bool, source rootDomainEntrySource) {
	if s == nil || s.cachingSnapshotBody == nil {
		return rootDomainSnapshot{}, nil, page.ValuePtr{}, 0, page.LegacyEntryRevision, false, rootDomainEntrySourceNone
	}
	if memtableViewHasRangeSpans(s.view) {
		snap = rootDomainSnapshotFromCachedSnapshot(s, key)
		val, ptr, flags, revision, found, source = s.db.lookupViewEntryWithRangeSpansAndRootRevisionSource(s.view, key, false, snap, true)
		if found {
			return snap, val, ptr, flags, revision, true, source
		}
		return snap, nil, page.ValuePtr{}, 0, page.LegacyEntryRevision, false, rootDomainEntrySourceNone
	}
	snap, keyHash, hasHash := rootDomainSnapshotFromCachedSnapshotWithHash(s, key)
	val, ptr, flags, revision, found, source = snap.getEntryWithRevisionSourceHash(key, keyHash, hasHash)
	return snap, val, ptr, flags, revision, found, source
}

func (s *Snapshot) lookupRootDomainEntry(key []byte) (val []byte, ptr page.ValuePtr, flags byte, found bool, source rootDomainEntrySource) {
	_, val, ptr, flags, _, found, source = s.lookupRootDomainSnapshotEntryWithRevision(key)
	return val, ptr, flags, found, source
}

func (s *Snapshot) lookupRootDomainEntryWithRevision(key []byte) (val []byte, ptr page.ValuePtr, flags byte, revision page.EntryRevision, found bool, source rootDomainEntrySource) {
	_, val, ptr, flags, revision, found, source = s.lookupRootDomainSnapshotEntryWithRevision(key)
	return val, ptr, flags, revision, found, source
}

func (s *Snapshot) lookupCachedRootDomainEntry(key []byte) (val []byte, ptr page.ValuePtr, flags byte, found bool) {
	val, ptr, flags, _, found = s.lookupCachedRootDomainEntryWithRevision(key)
	return val, ptr, flags, found
}

func (s *Snapshot) ensureCOWDomains() {
	if s == nil || s.cachingSnapshotBody == nil || !s.cowDomainsLazy.Load() {
		return
	}
	s.iteratorMu.Lock()
	defer s.iteratorMu.Unlock()
	if s.cachingSnapshotBody == nil || !s.cowDomainsLazy.Load() || s.closed.Load() || s.cowCut == nil {
		return
	}
	d := s.cowCut.retainOrBuildDomains()
	s.cowDomains = d
	s.rootPointShards = d.domains
	s.rootIterator = rootDomainSnapshot{immutables: d.sources}
	s.cowDomainsLazy.Store(false)
}

func (s *Snapshot) lookupCachedRootDomainEntryWithRevision(key []byte) (val []byte, ptr page.ValuePtr, flags byte, revision page.EntryRevision, found bool) {
	_, _, _, val, ptr, flags, revision, found = s.lookupCachedRootDomainEntryWithShard(key)
	return val, ptr, flags, revision, found
}

func (s *Snapshot) lookupCachedRootDomainEntryWithShard(key []byte) (shardIdx int, keyHash uint64, hasHash bool, val []byte, ptr page.ValuePtr, flags byte, revision page.EntryRevision, found bool) {
	if s == nil || s.cachingSnapshotBody == nil {
		return 0, 0, false, nil, page.ValuePtr{}, 0, page.LegacyEntryRevision, false
	}
	s.ensureCOWDomains()
	if memtableViewHasRangeSpans(s.view) {
		val, ptr, flags, revision, found, _ = s.lookupEntryWithRangeSpansRevisionSource(key)
		return 0, 0, false, val, ptr, flags, revision, found
	}
	if s.db != nil {
		shardIdx, keyHash, hasHash = s.db.shardIndexAndKeyHash(key)
	}
	if len(s.rootPointShards) == 0 || shardIdx < 0 || shardIdx >= len(s.rootPointShards) {
		return shardIdx, keyHash, hasHash, nil, page.ValuePtr{}, 0, page.LegacyEntryRevision, false
	}
	snap := s.rootPointShards[shardIdx]
	snap.published = nil
	snap.publishedRootID = 0
	val, ptr, flags, revision, found = snap.getEntryWithRevisionHash(key, keyHash, hasHash)
	return shardIdx, keyHash, hasHash, val, ptr, flags, revision, found
}

func recordSnapshotRootDomainRead(source rootDomainEntrySource, pointer bool, bytes int) {
	if !hotPathStatsEnabled {
		return
	}
	if source == rootDomainEntrySourcePublished {
		snapshotReadBackendHitsTotal.Add(1)
		if bytes > 0 {
			snapshotReadBackendBytesTotal.Add(uint64(bytes))
		}
		return
	}
	if pointer {
		snapshotReadQueuePointerHitsTotal.Add(1)
		if bytes > 0 {
			snapshotReadQueuePointerBytesTotal.Add(uint64(bytes))
		}
		return
	}
	snapshotReadQueueInlineHitsTotal.Add(1)
	if bytes > 0 {
		snapshotReadQueueInlineBytesTotal.Add(uint64(bytes))
	}
}

type rootDomainPublishedValueLookup interface {
	GetValueAppend(key, dst []byte) ([]byte, error)
	GetValueUnsafe(key []byte) ([]byte, error)
}

type rootDomainPublishedBackendLookupMarker interface {
	rootDomainPublishedBackendLookupMarker()
}

// ErrSnapshotValueLogReaderUnavailable reports that a snapshot value-log
// pointer read could not proceed because the snapshot has no value-log reader.
var ErrSnapshotValueLogReaderUnavailable = errors.New("caching snapshot: value-log reader unavailable")

func rootDomainPublishedGetAppend(snap rootDomainSnapshot, key, dst []byte) ([]byte, bool, error) {
	if snap.published == nil {
		return dst, false, nil
	}
	lookup, ok := snap.published.(rootDomainPublishedValueLookup)
	if !ok {
		return dst, false, nil
	}
	out, err := lookup.GetValueAppend(key, dst)
	return out, true, err
}

func rootDomainPublishedGetUnsafe(snap rootDomainSnapshot, key []byte) ([]byte, bool, error) {
	if snap.published == nil {
		return nil, false, nil
	}
	lookup, ok := snap.published.(rootDomainPublishedValueLookup)
	if !ok {
		return nil, false, nil
	}
	out, err := lookup.GetValueUnsafe(key)
	return out, true, err
}

func rootDomainPublishedUsesBackendLookup(snap rootDomainSnapshot) bool {
	lookup, ok := snap.published.(rootDomainPublishedValueLookup)
	if !ok {
		return false
	}
	_, ok = lookup.(rootDomainPublishedBackendLookupMarker)
	return ok
}

func shouldShortCircuitPublishedAppendMiss(checkedPublishedEntry bool, publishedRoots *publishedRootSet, domainSnap rootDomainSnapshot) bool {
	if !checkedPublishedEntry || !rootDomainPublishedUsesBackendLookup(domainSnap) {
		return false
	}
	if domainSnap.publishedRootID != 0 {
		return true
	}
	return publishedRoots == nil
}

func (s *Snapshot) getAppendFromEntryWithSourceHash(snap rootDomainSnapshot, key, dst []byte, oldLen int, keyHash uint64, hasHash bool) ([]byte, bool, error) {
	val, ptr, flags, found, source := snap.getEntryWithSourceHash(key, keyHash, hasHash)
	if !found {
		return dst, false, nil
	}
	if flags&node.FlagTombstone != 0 {
		return dst, true, tree.ErrKeyNotFound
	}
	if flags&node.FlagPointer != 0 {
		var valueLogDB *DB
		if s != nil {
			valueLogDB = s.db
		}
		if valueLogDB == nil {
			return dst, true, ErrSnapshotValueLogReaderUnavailable
		}
		out, err := valueLogDB.readValueLogAppend(key, ptr, dst)
		if err != nil {
			return dst, true, err
		}
		recordSnapshotRootDomainRead(source, true, len(out)-oldLen)
		return out, true, nil
	}
	if val == nil {
		recordSnapshotRootDomainRead(source, false, 0)
		return dst, true, nil
	}
	recordSnapshotRootDomainRead(source, false, len(val))
	return append(dst, val...), true, nil
}

func (s *Snapshot) appendVersionedEntryValue(key, dst []byte, oldLen int, val []byte, ptr page.ValuePtr, flags byte, revision page.EntryRevision, source rootDomainEntrySource) ([]byte, page.EntryRevision, error) {
	if flags&node.FlagTombstone != 0 {
		return dst, revision, tree.ErrKeyNotFound
	}
	if flags&node.FlagPointer != 0 {
		var valueLogDB *DB
		if s != nil {
			valueLogDB = s.db
		}
		if valueLogDB == nil {
			return dst, revision, ErrSnapshotValueLogReaderUnavailable
		}
		out, err := valueLogDB.readValueLogAppend(key, ptr, dst)
		if err != nil {
			return dst, revision, err
		}
		recordSnapshotRootDomainRead(source, true, len(out)-oldLen)
		return out, revision, nil
	}
	if val == nil {
		recordSnapshotRootDomainRead(source, false, 0)
		return dst, revision, nil
	}
	recordSnapshotRootDomainRead(source, false, len(val))
	return append(dst, val...), revision, nil
}

func (s *Snapshot) getVersionedAppendFromEntryWithSourceHash(snap rootDomainSnapshot, key, dst []byte, oldLen int, keyHash uint64, hasHash bool) ([]byte, page.EntryRevision, bool, error) {
	val, ptr, flags, revision, found, source := snap.getEntryWithRevisionSourceHash(key, keyHash, hasHash)
	if !found {
		return dst, page.LegacyEntryRevision, false, nil
	}
	out, revision, err := s.appendVersionedEntryValue(key, dst, oldLen, val, ptr, flags, revision, source)
	return out, revision, true, err
}

func (s *Snapshot) iteratorSources(start, end []byte, reverse bool) ([]merging.IteratorSource, error) {
	if s == nil || s.backend == nil {
		return nil, backenddb.ErrClosed
	}
	if reverse && s.cowCut != nil {
		return nil, ErrCOWUnsupported
	}
	rootSnap := rootDomainIteratorSnapshotFromCachedSnapshot(s)
	queue := rootSnap.immutables
	var queueRangeSpans [][]batch.DeleteRange
	if s.view != nil && len(s.view.queueRangeSpans) == len(queue) {
		queueRangeSpans = s.view.queueRangeSpans
	}
	// Frozen point roots preserve queue priority within each shard. Positional
	// range spans belong to the full queue and must not follow a filtered queue.
	// Missing shard metadata and global-root upgrade state retain the generic
	// iterator root.
	if _, exact := mvcckey.ExactVersionRange(start, end); exact && s.db != nil && s.view != nil &&
		!s.view.queueHasRangeSpans && len(s.view.queueShardIDs) == len(s.view.queue) &&
		len(s.rootPointShards) == len(s.db.mutableShards) &&
		(s.publishedRoots == nil || len(s.publishedRoots.pointShards) == len(s.rootPointShards)) {
		rootSnap = rootDomainSnapshotFromCachedSnapshot(s, start)
		queue = rootSnap.immutables
		queueRangeSpans = nil
	}
	sources := make([]merging.IteratorSource, 0, len(queue)+1)
	prio := 0
	for idx := len(queue) - 1; idx >= 0; idx-- {
		var qIter iterator.UnsafeIterator
		if reverse {
			qIter = queue[idx].NewReverseIterator(start, end)
		} else {
			qIter = queue[idx].NewIterator(start, end)
		}
		if s.db != nil {
			qIter = newValueLogIterator(qIter, func(key []byte, ptr page.ValuePtr) ([]byte, error) {
				return s.db.readValueLog(key, ptr)
			})
		}
		qIter = newRangeSpanFilteringIterator(qIter, appendNewerRangeSpansForSource(nil, queueRangeSpans, idx), s.db)
		sources = append(sources, merging.IteratorSource{Iter: qIter, Priority: prio})
		prio++
	}
	var (
		diskIter iterator.UnsafeIterator
		err      error
		ok       bool
	)
	if reverse {
		diskIter, ok, err = rootDomainPublishedReverseIterator(rootSnap, start, end)
		if !ok {
			diskIter, err = s.backend.ReverseIteratorWithOptions(start, end, backenddb.IteratorOptions{})
			ok = true
		}
	} else {
		diskIter, ok, err = rootDomainPublishedIterator(rootSnap, start, end)
		if !ok {
			diskIter, err = s.backend.IteratorWithOptions(start, end, backenddb.IteratorOptions{})
			ok = true
		}
	}
	if err != nil {
		for i := range sources {
			if sources[i].Iter != nil {
				_ = sources[i].Iter.Close()
			}
		}
		return nil, err
	}
	if ok && diskIter != nil {
		diskIter = newRangeSpanFilteringIterator(diskIter, appendNewerRangeSpansForSource(nil, queueRangeSpans, -1), s.db)
		sources = append(sources, merging.IteratorSource{Iter: diskIter, Priority: prio})
	}
	return sources, nil
}

// Iterator returns a stable iterator over the snapshot's queued memtables plus
// its backend snapshot.
func (s *Snapshot) Iterator(start, end []byte) (publiciterator.Iterator, error) {
	return s.bindNewIterator(func() (merging.Iterator, error) {
		return s.buildIteratorLocked(start, end, false)
	})
}

// Iterate calls fn for each visible key/value pair in [start, end) using this
// snapshot's pinned memtable and backend view. Key and value are read-only views
// valid only until fn returns. Returning an error from fn stops iteration and
// returns that error.
func (s *Snapshot) Iterate(start, end []byte, fn func(key, value []byte) error) error {
	return s.iterate(start, end, false, fn)
}

// ReverseIterator returns a stable reverse iterator over the snapshot's queued
// memtables plus its backend snapshot.
func (s *Snapshot) ReverseIterator(start, end []byte) (publiciterator.Iterator, error) {
	return s.bindNewIterator(func() (merging.Iterator, error) {
		return s.buildIteratorLocked(start, end, true)
	})
}

// buildIteratorLocked accesses the snapshot's pinned view and backend and must
// run while iteratorMu is held by bindNewIterator.
func (s *Snapshot) buildIteratorLocked(start, end []byte, reverse bool) (merging.Iterator, error) {
	if s.cowCache != nil {
		return s.buildCOWIteratorLocked(start, end, reverse)
	}
	sources, err := s.iteratorSources(start, end, reverse)
	if err != nil {
		return nil, err
	}
	if s.db != nil && iteratorDebugEnabled.Load() {
		s.db.snapshotIteratorCallsTotal.Add(1)
		s.db.observeIteratorShape(len(rootDomainIteratorSnapshotFromCachedSnapshot(s).immutables), len(sources))
	}
	if len(sources) == 0 {
		return &emptyIterator{start: start, end: end}, nil
	}
	if len(sources) == 1 {
		return newSingleSourceIterator(sources[0].Iter, start, end, reverse), nil
	}
	if reverse {
		return merging.NewReverseMergingIterator(sources, start, end), nil
	}
	return merging.NewMergingIterator(sources, start, end), nil
}

// ReverseIterate calls fn for each visible key/value pair in [start, end) in
// reverse order using this snapshot's pinned memtable and backend view. Key and
// value are read-only views valid only until fn returns. Returning an error from
// fn stops iteration and returns that error.
func (s *Snapshot) ReverseIterate(start, end []byte, fn func(key, value []byte) error) error {
	return s.iterate(start, end, true, fn)
}

func invokeSnapshotIterateCallback(fn func(key, value []byte) error, key, value []byte, lease *memtable.COWExternalLease) error {
	defer lease.Close()
	return fn(key, value)
}

func (s *Snapshot) iterate(start, end []byte, reverse bool, fn func(key, value []byte) error) (err error) {
	if err := s.beginRead(); err != nil {
		return err
	}
	s.endRead()
	if fn == nil {
		return errors.New("treedb: snapshot iterate nil callback")
	}
	var it publiciterator.Iterator
	if reverse {
		it, err = s.ReverseIterator(start, end)
	} else {
		it, err = s.Iterator(start, end)
	}
	if err != nil {
		return err
	}
	defer func() {
		err = errors.Join(err, it.Close())
	}()
	var iterErr error
	for it.Valid() {
		key := it.Key()
		value := it.Value()
		var callbackLease *memtable.COWExternalLease
		if s.cowCache != nil {
			callbackLease, err = s.cowCache.budget.AcquireExternal(memtable.COWAllocationCharge(uint64(len(key))) + memtable.COWAllocationCharge(uint64(len(value))))
			if err != nil {
				iterErr = err
				break
			}
			key = it.KeyCopy(nil)
			value = it.ValueCopy(nil)
		}
		if err := it.Error(); err != nil {
			callbackLease.Close()
			iterErr = err
			break
		}
		callbackErr := invokeSnapshotIterateCallback(fn, key, value, callbackLease)
		if callbackErr != nil {
			iterErr = callbackErr
			break
		}
		it.Next()
	}
	if iterErr == nil {
		iterErr = it.Error()
	}
	return iterErr
}

func (s *Snapshot) GetAppend(key, dst []byte) ([]byte, error) {
	if s == nil {
		return dst, tree.ErrKeyNotFound
	}
	key = normalizeRawKVPointKey(key)
	var stripe uint32
	if s.cowCache != nil {
		stripe = cowReadStripe(key)
	}
	if err := s.beginReadStripe(stripe); err != nil {
		return dst, err
	}
	defer s.endReadStripe(stripe)
	if s.cowCut != nil {
		out, _, err := s.cowGetVersionedAppendOpen(key, dst)
		return out, err
	}
	// Backend-only fast path: when the snapshot has no pinned memtable view,
	// point shards, published root set, or lazy COW domains, bypass key hashing
	// and root-domain interface dispatch and query the backend snapshot directly.
	if s.view == nil && len(s.rootPointShards) == 0 && s.publishedRoots == nil && !s.cowDomainsLazy.Load() {
		if s.backend == nil || s.db == nil {
			return dst, tree.ErrKeyNotFound
		}
		if err := s.db.flushValueLogForBackendRead(); err != nil {
			return dst, err
		}
		oldLen := len(dst)
		out, err := s.backend.GetAppend(key, dst)
		if err != nil {
			return dst, err
		}
		if hotPathStatsEnabled {
			snapshotReadBackendHitsTotal.Add(1)
			if n := len(out) - oldLen; n > 0 {
				snapshotReadBackendBytesTotal.Add(uint64(n))
			}
		}
		return out, nil
	}
	// Critical fast path for parallel point reads:
	// consult only mutable/immutable memtables first, then query published/backend
	// directly via append APIs. This avoids a published GetEntry pre-read that can
	// materialize leaf-log pages before the actual GetAppend pointer read.
	shardIdx, keyHash, hasHash, val, ptr, flags, _, found := s.lookupCachedRootDomainEntryWithShard(key)
	if found {
		if flags&node.FlagTombstone != 0 {
			return dst, tree.ErrKeyNotFound
		}
		if flags&node.FlagPointer != 0 {
			if s.db == nil {
				return dst, ErrSnapshotValueLogReaderUnavailable
			}
			oldLen := len(dst)
			out, err := s.db.readValueLogAppend(key, ptr, dst)
			if err != nil {
				return dst, err
			}
			recordSnapshotRootDomainRead(rootDomainEntrySourceCached, true, len(out)-oldLen)
			return out, nil
		}
		if val == nil {
			recordSnapshotRootDomainRead(rootDomainEntrySourceCached, false, 0)
			return dst, nil
		}
		recordSnapshotRootDomainRead(rootDomainEntrySourceCached, false, len(val))
		return append(dst, val...), nil
	}
	if memtableViewHasRangeSpans(s.view) {
		if s.backend == nil || s.db == nil {
			return dst, tree.ErrKeyNotFound
		}
		if err := s.db.flushValueLogForBackendRead(); err != nil {
			return dst, err
		}
		return s.backend.GetAppend(key, dst)
	}
	snap := rootDomainSnapshotFromCachedSnapshotWithShard(s, shardIdx)
	// backendSnapshotLookup (used when a published ref falls back to backend
	// snapshot lookup) flushes value-log state before backend snapshot reads.
	publishedRoots := s.publishedRoots
	origDst := dst
	oldLen := len(dst)
	out, ok, err := rootDomainPublishedGetAppend(snap, key, dst)
	checkedPublishedEntry := false
	if ok {
		if err != nil {
			// Published append lookups should not leak partial dst appends across
			// fallback paths when they report misses/errors.
			dst = origDst[:oldLen]
			if len(out) >= oldLen {
				dst = out[:oldLen]
			}
		}
		if err == nil {
			recordSnapshotRootDomainRead(rootDomainEntrySourcePublished, true, len(out)-oldLen)
			return out, nil
		}
		// Preserve historical miss semantics: published append misses should still
		// fall through to backend lookup when the key is absent, while true
		// tombstones remain not-found.
		if !errors.Is(err, tree.ErrKeyNotFound) {
			return dst, err
		}
		// Hot miss path: when this snapshot has no in-memory root-domain state,
		// a published not-found cannot be shadowed by queued tombstones.
		// Avoid an extra GetEntry probe that re-materializes leaf pages.
		if !rootDomainSnapshotHasInMemoryState(snap) && rootDomainPublishedUsesBackendLookup(snap) {
			return dst, tree.ErrKeyNotFound
		}
		checkedPublishedEntry = true
		if shouldShortCircuitPublishedAppendMiss(true, publishedRoots, snap) {
			// Published backend append miss already probed the relevant root.
			return dst, tree.ErrKeyNotFound
		}
		if out, found, err := s.getAppendFromEntryWithSourceHash(snap, key, dst, oldLen, keyHash, hasHash); found {
			return out, err
		}
	}
	if !checkedPublishedEntry {
		if out, found, err := s.getAppendFromEntryWithSourceHash(snap, key, dst, oldLen, keyHash, hasHash); found {
			return out, err
		}
	}
	if shouldShortCircuitPublishedAppendMiss(checkedPublishedEntry, publishedRoots, snap) {
		// Backend-published append misses already queried the target root:
		// - root-bound lookups (publishedRootID != 0) must not fall back to
		//   default-root GetAppend, which can cross root domains.
		// - when no published root set is pinned, backend fallback lookup already
		//   queried the default root (after flushValueLogForBackendRead inside
		//   backendSnapshotLookup.GetValueAppend), so avoid a duplicate backend miss
		//   probe.
		return dst, tree.ErrKeyNotFound
	}

	if s.backend == nil || s.db == nil {
		return dst, tree.ErrKeyNotFound
	}
	if err := s.db.flushValueLogForBackendRead(); err != nil {
		return dst, err
	}
	out, err = s.backend.GetAppend(key, dst)
	if err != nil {
		return dst, err
	}
	if hotPathStatsEnabled {
		snapshotReadBackendHitsTotal.Add(1)
		if n := len(out) - oldLen; n > 0 {
			snapshotReadBackendBytesTotal.Add(uint64(n))
		}
	}
	return out, nil
}

func (s *Snapshot) GetVersionedAppend(key, dst []byte) ([]byte, page.EntryRevision, error) {
	if s == nil {
		return dst, page.LegacyEntryRevision, tree.ErrKeyNotFound
	}
	key = normalizeRawKVPointKey(key)
	var stripe uint32
	if s.cowCache != nil {
		stripe = cowReadStripe(key)
	}
	if err := s.beginReadStripe(stripe); err != nil {
		return dst, page.LegacyEntryRevision, err
	}
	defer s.endReadStripe(stripe)
	if s.cowCut != nil {
		return s.cowGetVersionedAppendOpen(key, dst)
	}
	oldLen := len(dst)
	shardIdx, keyHash, hasHash, val, ptr, flags, revision, found := s.lookupCachedRootDomainEntryWithShard(key)
	if found {
		return s.appendVersionedEntryValue(key, dst, oldLen, val, ptr, flags, revision, rootDomainEntrySourceCached)
	}
	if memtableViewHasRangeSpans(s.view) {
		if s.backend == nil || s.db == nil {
			return dst, page.LegacyEntryRevision, tree.ErrKeyNotFound
		}
		if err := s.db.flushValueLogForBackendRead(); err != nil {
			return dst, page.LegacyEntryRevision, err
		}
		return s.backend.GetVersionedAppend(key, dst)
	}
	snap := rootDomainSnapshotFromCachedSnapshotWithShard(s, shardIdx)
	if out, entryRevision, found, err := s.getVersionedAppendFromEntryWithSourceHash(snap, key, dst, oldLen, keyHash, hasHash); found {
		return out, entryRevision, err
	}
	if shouldShortCircuitPublishedAppendMiss(true, s.publishedRoots, snap) {
		return dst, page.LegacyEntryRevision, tree.ErrKeyNotFound
	}
	if s.backend == nil || s.db == nil {
		return dst, page.LegacyEntryRevision, tree.ErrKeyNotFound
	}
	if err := s.db.flushValueLogForBackendRead(); err != nil {
		return dst, page.LegacyEntryRevision, err
	}
	out, entryRevision, err := s.backend.GetVersionedAppend(key, dst)
	if err != nil {
		return dst, entryRevision, err
	}
	if hotPathStatsEnabled {
		snapshotReadBackendHitsTotal.Add(1)
		if n := len(out) - oldLen; n > 0 {
			snapshotReadBackendBytesTotal.Add(uint64(n))
		}
	}
	return out, entryRevision, nil
}

func (s *Snapshot) GetVersioned(key []byte) ([]byte, page.EntryRevision, error) {
	out, revision, err := s.GetVersionedAppend(key, nil)
	if err != nil {
		return nil, revision, err
	}
	if len(out) == 0 {
		return []byte{}, revision, nil
	}
	if cap(out) == len(out) {
		return out, revision, nil
	}
	owned := make([]byte, len(out))
	copy(owned, out)
	return owned, revision, nil
}

// Get returns a caller-owned value that remains valid after subsequent reads
// and snapshot closure. Use GetAppend to reuse a caller-owned destination.
func (s *Snapshot) Get(key []byte) ([]byte, error) {
	// Preserve Get's nil-receiver contract; GetAppend treats nil as a miss.
	if s == nil {
		return nil, backenddb.ErrClosed
	}
	if s.cowCache != nil {
		out, err := s.GetAppend(key, nil)
		if err == nil && out == nil {
			out = []byte{}
		}
		return out, err
	}
	scratch := getOwnedReadScratch()
	defer putOwnedReadScratch(scratch)

	// Share cached visibility, published lookup, read lifetime, and backend
	// fallback with GetAppend, avoiding a materializing GetEntry pre-read.
	out, err := s.GetAppend(key, scratch.buf[:0])
	if err != nil {
		return nil, err
	}
	if len(out) == 0 {
		return []byte{}, nil
	}
	maybeRecordSnapshotGetCallerSample(len(out))
	return ownedReadResult(out, scratch), nil
}

func (s *Snapshot) GetUnsafe(key []byte) ([]byte, error) {
	var stripe uint32
	if s != nil && s.cowCache != nil {
		stripe = cowReadStripe(normalizeRawKVPointKey(key))
	}
	if err := s.beginReadStripe(stripe); err != nil {
		return nil, err
	}
	defer s.endReadStripe(stripe)
	return s.getUnsafeOpen(key)
}

func (s *Snapshot) getUnsafeOpen(key []byte) ([]byte, error) {
	key = normalizeRawKVPointKey(key)
	if s.cowCut != nil {
		out, _, err := s.cowGetVersionedAppendOpen(key, nil)
		return out, err
	}
	snap, val, ptr, flags, found, source := s.lookupRootDomainSnapshotEntry(key)
	if found {
		if flags&node.FlagTombstone != 0 {
			return nil, tree.ErrKeyNotFound
		}
		if flags&node.FlagPointer != 0 {
			if source == rootDomainEntrySourcePublished {
				out, ok, err := rootDomainPublishedGetUnsafe(snap, key)
				if ok {
					return out, err
				}
			}
			if s.db == nil {
				return nil, ErrSnapshotValueLogReaderUnavailable
			}
			return s.db.readValueLog(key, ptr)
		}
		if val == nil {
			return []byte{}, nil
		}
		return val, nil
	}

	if s == nil || s.backend == nil || s.db == nil {
		return nil, tree.ErrKeyNotFound
	}
	if err := s.db.flushValueLogForBackendRead(); err != nil {
		return nil, err
	}
	return s.backend.GetUnsafe(key)
}

// GetManyView calls fn once for each key with a read-only value view. Values
// are valid only until fn returns and must be copied before retaining.
func (s *Snapshot) GetManyView(keys [][]byte, fn tree.GetManyViewFunc) error {
	if s != nil && s.cowCache != nil {
		var stripe uint32
		if len(keys) > 0 {
			stripe = cowReadStripe(normalizeRawKVPointKey(keys[0]))
		}
		if err := s.beginReadStripe(stripe); err != nil {
			return err
		}
		s.endReadStripe(stripe)
		if fn == nil {
			return errors.New("caching snapshot: GetManyView nil callback")
		}
		var (
			result     cowViewResult
			leafCache  tree.FixedScratchLeafCache
			cachePoint *cowPointScratch
			cacheGen   uint64
		)
		defer result.close()
		for i, key := range keys {
			found, err := s.cowViewCopyCached(key, &result, &leafCache, &cachePoint, &cacheGen)
			if err != nil && result.lease != nil && errors.Is(err, memtable.ErrCOWCapacity) {
				// The prior callback's copy can compete with this lookup's read
				// workspace. No callback has seen this key, so retry once without it.
				result.close()
				found, err = s.cowViewCopyCached(key, &result, &leafCache, &cachePoint, &cacheGen)
			}
			if err != nil {
				return err
			}
			var val []byte
			if found {
				val = result.value
			}
			if err := fn(i, normalizeRawKVPointKey(key), val, found); err != nil {
				return err
			}
			if !result.reusable() {
				result.close()
			}
		}
		return nil
	}
	if err := s.beginRead(); err != nil {
		return err
	}
	defer s.endRead()
	if fn == nil {
		return errors.New("caching snapshot: GetManyView nil callback")
	}
	keys = normalizeRawKVPointKeys(keys)
	if len(keys) == 0 {
		return nil
	}
	if s.backend == nil {
		return backenddb.ErrClosed
	}
	for i, key := range keys {
		val, err := s.getUnsafeOpen(key)
		if err == tree.ErrKeyNotFound {
			if err := fn(i, key, nil, false); err != nil {
				return err
			}
			continue
		}
		if err != nil {
			return err
		}
		if len(val) == 0 {
			val = rootDomainGetManyEmptyValue
		}
		if err := fn(i, key, val, true); err != nil {
			return err
		}
	}
	return nil
}

func (s *Snapshot) Has(key []byte) (bool, error) {
	var stripe uint32
	if s != nil && s.cowCache != nil {
		stripe = cowReadStripe(normalizeRawKVPointKey(key))
	}
	if err := s.beginReadStripe(stripe); err != nil {
		return false, err
	}
	defer s.endReadStripe(stripe)
	return s.hasOpen(key)
}

func (s *Snapshot) hasOpen(key []byte) (bool, error) {
	key = normalizeRawKVPointKey(key)
	if s.cowCut != nil {
		s.cowReadMu.Lock()
		defer s.cowReadMu.Unlock()
		entry, err := s.cowEntryLocked(key)
		if errors.Is(err, tree.ErrKeyNotFound) {
			return false, nil
		}
		return entry.Flags&node.FlagTombstone == 0 && err == nil, err
	}
	shardIdx, keyHash, hasHash, _, _, flags, _, found := s.lookupCachedRootDomainEntryWithShard(key)
	if found {
		return flags&node.FlagTombstone == 0, nil
	}
	if memtableViewHasRangeSpans(s.view) {
		_, _, flags, found = s.lookupQueueEntry(key)
	} else {
		snap := rootDomainSnapshotFromCachedSnapshotWithShard(s, shardIdx)
		_, _, flags, found = snap.getEntryWithHash(key, keyHash, hasHash)
	}
	if found {
		return flags&node.FlagTombstone == 0, nil
	}
	if s == nil || s.backend == nil {
		return false, nil
	}
	return s.backend.Has(key)
}

func (s *Snapshot) HasMany(keys [][]byte) ([]bool, error) {
	if err := s.beginRead(); err != nil {
		return nil, err
	}
	defer s.endRead()
	keys = normalizeRawKVPointKeys(keys)
	out := make([]bool, len(keys))
	if len(keys) == 0 {
		return out, nil
	}
	if s == nil || s.backend == nil {
		return nil, backenddb.ErrClosed
	}
	if memtableViewHasRangeSpans(s.view) || s.cowCut != nil {
		for i, key := range keys {
			ok, err := s.hasOpen(key)
			if err != nil {
				return nil, err
			}
			out[i] = ok
		}
		return out, nil
	}

	s.ensureCOWDomains()
	scratch := acquireGetManyProbeScratch(len(keys))
	defer releaseGetManyProbeScratch(scratch, len(keys))
	refs := scratch.refs[:len(keys)]
	shardCount := len(s.rootPointShards)
	for i, key := range keys {
		shard := 0
		var keyHash uint64
		hasKeyHash := false
		if shardCount > 1 && s.db != nil {
			shard, keyHash, hasKeyHash = s.db.shardIndexAndKeyHash(key)
		}
		refs[i] = getManyProbeRef{key: key, idx: i, shard: shard, keyHash: keyHash, hasKeyHash: hasKeyHash}
	}
	sortGetManyProbeRefs(refs, scratch.tmp[:len(keys)], shardCount)

	unique := scratch.unique[:0]
	groupStarts := scratch.groupStarts[:0]
	for i, ref := range refs {
		if len(unique) == 0 || ref.shard != unique[len(unique)-1].shard || !bytes.Equal(ref.key, unique[len(unique)-1].key) {
			unique = append(unique, ref)
			groupStarts = append(groupStarts, i)
		}
	}
	if len(s.rootPointShards) > 0 {
		s.db.noteRootDomainSnapshotHasManyNative(len(keys), len(unique))
	}

	results := scratch.results[:len(unique)]
	clear(results)
	if len(s.rootPointShards) > 0 {
		start := 0
		for start < len(unique) {
			end := start + 1
			shard := unique[start].shard
			for end < len(unique) && unique[end].shard == shard {
				end++
			}
			if shard >= 0 && shard < len(s.rootPointShards) {
				if err := s.rootPointShards[shard].getManySortedRefs(unique[start:end], results[start:end]); err != nil {
					return nil, err
				}
			}
			start = end
		}
	}

	backendIdx := scratch.backendIdx[:0]
	for i, res := range results {
		groupEnd := len(refs)
		if i+1 < len(groupStarts) {
			groupEnd = groupStarts[i+1]
		}
		switch {
		case !res.found:
			backendIdx = append(backendIdx, i)
		case res.flags&node.FlagTombstone == 0:
			for _, ref := range refs[groupStarts[i]:groupEnd] {
				out[ref.idx] = true
			}
		}
	}
	if len(s.rootPointShards) == 0 {
		s.db.noteRootDomainSnapshotHasManyBackendFallback(len(unique))
	} else {
		s.db.noteRootDomainSnapshotHasManyBackendFallback(len(backendIdx))
	}
	for _, uniqueIdx := range backendIdx {
		ok, err := s.backend.Has(unique[uniqueIdx].key)
		if err != nil {
			return nil, err
		}
		if !ok {
			continue
		}
		groupEnd := len(refs)
		if uniqueIdx+1 < len(groupStarts) {
			groupEnd = groupStarts[uniqueIdx+1]
		}
		for _, ref := range refs[groupStarts[uniqueIdx]:groupEnd] {
			out[ref.idx] = true
		}
	}
	return out, nil
}

type prefixProbeRef struct {
	prefix []byte
	idx    int
}

func (s *Snapshot) HasPrefixes(prefixes [][]byte) ([]bool, error) {
	if s != nil && s.cowCache != nil {
		if err := s.beginRead(); err != nil {
			return nil, err
		}
		s.endRead()
		out := make([]bool, len(prefixes))
		for i, prefix := range prefixes {
			// The first key >= prefix decides existence. An unbounded forward
			// iterator avoids allocating an internal copy of the query prefix.
			it, err := s.Iterator(prefix, nil)
			if err != nil {
				return nil, err
			}
			out[i] = it.Valid() && bytes.HasPrefix(it.Key(), prefix)
			err = it.Error()
			closeErr := it.Close()
			if err != nil {
				return nil, err
			}
			if closeErr != nil {
				return nil, closeErr
			}
		}
		return out, nil
	}
	if err := s.beginRead(); err != nil {
		return nil, err
	}
	defer s.endRead()
	out := make([]bool, len(prefixes))
	if len(prefixes) == 0 {
		return out, nil
	}
	if s == nil || s.backend == nil {
		return nil, backenddb.ErrClosed
	}
	if memtableViewHasRangeSpans(s.view) {
		for i, prefix := range prefixes {
			it, err := s.Iterator(prefix, rangeSpanPrefixEnd(prefix))
			if err != nil {
				return nil, err
			}
			out[i] = it.Valid()
			if err := it.Error(); err != nil {
				_ = it.Close()
				return nil, err
			}
			if err := it.Close(); err != nil {
				return nil, err
			}
		}
		return out, nil
	}

	refs := make([]prefixProbeRef, len(prefixes))
	for i, prefix := range prefixes {
		refs[i] = prefixProbeRef{prefix: prefix, idx: i}
	}
	slices.SortFunc(refs, func(a, b prefixProbeRef) int {
		return bytes.Compare(a.prefix, b.prefix)
	})

	unique := make([][]byte, 0, len(refs))
	groupStarts := make([]int, 0, len(refs))
	for i, ref := range refs {
		if len(unique) == 0 || !bytes.Equal(ref.prefix, unique[len(unique)-1]) {
			unique = append(unique, ref.prefix)
			groupStarts = append(groupStarts, i)
		}
	}
	s.db.noteRootDomainSnapshotHasPrefixesNative(len(prefixes), len(unique))

	probe := make([]bool, len(unique))
	if err := rootDomainIteratorSnapshotFromCachedSnapshot(s).hasPrefixesSorted(unique, probe); err != nil {
		return nil, err
	}
	backendIdx := make([]int, 0, len(unique))
	backendPrefixes := make([][]byte, 0, len(unique))
	for i, ok := range probe {
		groupEnd := len(refs)
		if i+1 < len(groupStarts) {
			groupEnd = groupStarts[i+1]
		}
		if !ok {
			backendIdx = append(backendIdx, i)
			backendPrefixes = append(backendPrefixes, unique[i])
			continue
		}
		for _, ref := range refs[groupStarts[i]:groupEnd] {
			out[ref.idx] = true
		}
	}
	s.db.noteRootDomainSnapshotHasPrefixesFallback(len(backendPrefixes))
	if len(backendPrefixes) == 0 {
		return out, nil
	}
	backendOut, err := s.backend.HasPrefixes(backendPrefixes)
	if err != nil {
		return nil, err
	}
	if len(backendOut) != len(backendPrefixes) {
		return nil, fmt.Errorf("cachingdb: backend HasPrefixes returned %d values for %d prefixes", len(backendOut), len(backendPrefixes))
	}
	for i, ok := range backendOut {
		if !ok {
			continue
		}
		uniqueIdx := backendIdx[i]
		groupEnd := len(refs)
		if uniqueIdx+1 < len(groupStarts) {
			groupEnd = groupStarts[uniqueIdx+1]
		}
		for _, ref := range refs[groupStarts[uniqueIdx]:groupEnd] {
			out[ref.idx] = true
		}
	}
	return out, nil
}

func snapshotRawKVLeafEntry(key []byte, val []byte, ptr page.ValuePtr, flags byte) node.LeafEntry {
	return snapshotRawKVLeafEntryWithRevision(key, val, ptr, flags, page.LegacyEntryRevision)
}

func snapshotRawKVLeafEntryWithRevision(key []byte, val []byte, ptr page.ValuePtr, flags byte, revision page.EntryRevision) node.LeafEntry {
	if flags&(node.FlagPointer|node.FlagTombstone) == 0 {
		val = normalizeRawKVValue(val)
	}
	return node.LeafEntry{
		Key:      cloneRawKVPointKey(key),
		Value:    val,
		ValuePtr: ptr,
		Flags:    flags,
		Revision: revision,
	}
}

func (s *Snapshot) GetEntry(key []byte) (node.LeafEntry, error) {
	if err := s.beginRead(); err != nil {
		return node.LeafEntry{}, err
	}
	defer s.endRead()
	key = normalizeRawKVPointKey(key)
	if s.cowCut != nil {
		s.cowReadMu.Lock()
		defer s.cowReadMu.Unlock()
		entry, err := s.cowEntryLocked(key)
		if err == nil {
			entry.Key = append([]byte(nil), entry.Key...)
			entry.Value = append([]byte(nil), entry.Value...)
		}
		return entry, err
	}
	val, ptr, flags, revision, found := s.lookupQueueEntryWithRevision(key)
	if found {
		return snapshotRawKVLeafEntryWithRevision(key, val, ptr, flags, revision), nil
	}

	if s == nil || s.backend == nil || s.db == nil {
		return node.LeafEntry{}, tree.ErrKeyNotFound
	}
	if err := s.db.flushValueLogForBackendRead(); err != nil {
		return node.LeafEntry{}, err
	}
	return s.backend.GetEntry(key)
}

func (s *Snapshot) GetEntryExact(key []byte) (node.LeafEntry, error) {
	if s != nil && s.cowCache != nil {
		return s.GetEntry(key)
	}
	if err := s.beginRead(); err != nil {
		return node.LeafEntry{}, err
	}
	defer s.endRead()
	key = normalizeRawKVPointKey(key)
	val, ptr, flags, revision, found := s.lookupQueueEntryWithRevision(key)
	if found {
		return snapshotRawKVLeafEntryWithRevision(key, val, ptr, flags, revision), nil
	}

	if s == nil || s.backend == nil || s.db == nil {
		return node.LeafEntry{}, tree.ErrKeyNotFound
	}
	if err := s.db.flushValueLogForBackendRead(); err != nil {
		return node.LeafEntry{}, err
	}
	return s.backend.GetEntryExact(key)
}
