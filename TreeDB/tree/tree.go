package tree

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math/bits"
	"sort"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/snissn/gomap/TreeDB/internal/hotpathstats"
	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/page"
	"github.com/snissn/gomap/TreeDB/pager"
)

var ErrKeyNotFound = errors.New("key not found")

type leafRefPageScratch struct {
	buf []byte
}

var leafRefPageScratchPool = sync.Pool{
	New: func() any {
		return &leafRefPageScratch{buf: make([]byte, 0, page.PageSize)}
	},
}

type ReadPathStats struct {
	PointDescentsTotal         uint64
	NegativeRejectsTotal       uint64
	GetAppendInlineHitsTotal   uint64
	GetAppendInlineBytesTotal  uint64
	GetAppendPointerHitsTotal  uint64
	GetAppendPointerBytesTotal uint64
}

type GetManyReadStats struct {
	CallsTotal          uint64
	GroupedCallsTotal   uint64
	FallbackCallsTotal  uint64
	LeafGroupsTotal     uint64
	LeafGroupItemsTotal uint64
	LeafLoadsSavedTotal uint64
}

type ProbeFallbackStats struct {
	FallbackCalls uint64
	FallbackItems uint64
}

const (
	getManyLeafGroupMinKeys = 64
	// maxTraversalDepth is a corruption guard for point/probe tree walks. Healthy
	// B+Tree roots should be much shallower; hitting this limit indicates a cycle
	// or structural balance bug that should be investigated rather than masked.
	maxTraversalDepth = 50
)

const treeGetManyStatStripeCount = 16

type treeGetManyStatStripe struct {
	callsTotal          atomic.Uint64
	groupedCallsTotal   atomic.Uint64
	fallbackCallsTotal  atomic.Uint64
	leafGroupsTotal     atomic.Uint64
	leafGroupItemsTotal atomic.Uint64
	leafLoadsSavedTotal atomic.Uint64
	_                   [16]byte // pad to 64-byte cache line
}

var treePointDescentsTotal atomic.Uint64
var treeNegativeRejectsTotal atomic.Uint64
var treeGetAppendInlineHitsTotal atomic.Uint64
var treeGetAppendInlineBytesTotal atomic.Uint64
var treeGetAppendPointerHitsTotal atomic.Uint64
var treeGetAppendPointerBytesTotal atomic.Uint64
var treeGetManyStatStripes [treeGetManyStatStripeCount]treeGetManyStatStripe

const treeHotReadStatsEnabled = hotpathstats.Enabled

func treeGetManyStatShard(anchor *byte) *treeGetManyStatStripe {
	p := uint64(uintptr(unsafe.Pointer(anchor)))
	return &treeGetManyStatStripes[((p*0x9e3779b97f4a7c15)>>60)&(treeGetManyStatStripeCount-1)]
}

var treeGetManyEmptyValue = []byte{}

func ReadPathStatsSnapshot() ReadPathStats {
	return ReadPathStats{
		PointDescentsTotal:         treePointDescentsTotal.Load(),
		NegativeRejectsTotal:       treeNegativeRejectsTotal.Load(),
		GetAppendInlineHitsTotal:   treeGetAppendInlineHitsTotal.Load(),
		GetAppendInlineBytesTotal:  treeGetAppendInlineBytesTotal.Load(),
		GetAppendPointerHitsTotal:  treeGetAppendPointerHitsTotal.Load(),
		GetAppendPointerBytesTotal: treeGetAppendPointerBytesTotal.Load(),
	}
}

func GetManyReadStatsSnapshot() GetManyReadStats {
	var st GetManyReadStats
	for i := range treeGetManyStatStripes {
		s := &treeGetManyStatStripes[i]
		st.CallsTotal += s.callsTotal.Load()
		st.GroupedCallsTotal += s.groupedCallsTotal.Load()
		st.FallbackCallsTotal += s.fallbackCallsTotal.Load()
		st.LeafGroupsTotal += s.leafGroupsTotal.Load()
		st.LeafGroupItemsTotal += s.leafGroupItemsTotal.Load()
		st.LeafLoadsSavedTotal += s.leafLoadsSavedTotal.Load()
	}
	return st
}

func recordTreeGetAppendInline(n int) {
	if !treeHotReadStatsEnabled {
		return
	}
	treeGetAppendInlineHitsTotal.Add(1)
	if n > 0 {
		treeGetAppendInlineBytesTotal.Add(uint64(n))
	}
}

func recordTreeGetAppendPointer(n int) {
	if !treeHotReadStatsEnabled {
		return
	}
	treeGetAppendPointerHitsTotal.Add(1)
	if n > 0 {
		treeGetAppendPointerBytesTotal.Add(uint64(n))
	}
}

func getLeafRefPageScratch() *leafRefPageScratch {
	scratch, _ := leafRefPageScratchPool.Get().(*leafRefPageScratch)
	if scratch == nil || cap(scratch.buf) != page.PageSize {
		return &leafRefPageScratch{buf: make([]byte, 0, page.PageSize)}
	}
	scratch.buf = scratch.buf[:0]
	return scratch
}

func putLeafRefPageScratch(scratch *leafRefPageScratch) {
	if scratch == nil || cap(scratch.buf) != page.PageSize {
		return
	}
	scratch.buf = scratch.buf[:0]
	leafRefPageScratchPool.Put(scratch)
}

func compareTreeKey(a, b []byte) int {
	if len(a) == 8 && len(b) == 8 {
		av := binary.BigEndian.Uint64(a)
		bv := binary.BigEndian.Uint64(b)
		if av < bv {
			return -1
		}
		if av > bv {
			return 1
		}
		return 0
	}
	return bytes.Compare(a, b)
}

type ValueLogReader interface {
	Read(ptr page.ValuePtr) ([]byte, error)
	ReadUnsafe(ptr page.ValuePtr) ([]byte, error)
}

// Optional fast path for append-style pointer reads that can reuse caller
// buffers and avoid extra allocations.
type vlogUnsafeAppender interface {
	ReadUnsafeAppend(ptr page.ValuePtr, dst []byte) ([]byte, error)
}

// Optional fast path for batched append-style pointer reads.
type vlogUnsafeBatchAppender interface {
	ReadUnsafeAppendBatch(ptrs []page.ValuePtr, dst [][]byte) ([][]byte, error)
}

// Optional fast path for scratch-based unsafe reads. Callers can provide a
// reusable dst buffer to avoid allocating decode scratch and extra copies.
type vlogUnsafeToReader interface {
	ReadUnsafeTo(ptr page.ValuePtr, dst []byte) ([]byte, bool, error)
}

// Optional key-aware pointer reads for outer-leaf block payloads.
type vlogUnsafeKeyReader interface {
	ReadUnsafeForKey(ptr page.ValuePtr, key []byte) ([]byte, error)
}

// Optional key-aware append-style pointer reads.
type vlogUnsafeKeyAppender interface {
	ReadUnsafeAppendForKey(ptr page.ValuePtr, key []byte, dst []byte) ([]byte, error)
}

// Optional key-aware batched append-style pointer reads.
type vlogUnsafeKeyBatchAppender interface {
	ReadUnsafeAppendBatchForKeys(ptrs []page.ValuePtr, keys [][]byte, dst [][]byte) ([][]byte, error)
}

// Optional fast path for leaf-log page reads. Unlike ValueLogReader, this receives
// the typed leaf-log pointer so implementations can safely use page-only caches
// without confusing ordinary value-log payloads with B-tree leaf pages.
type leafLogPageUnsafeToReader interface {
	ReadLeafLogPageUnsafeTo(ptr page.LeafLogPtr, dst []byte) ([]byte, bool, error)
}

// LeafLogPageReadState describes validation state carried by a leaf-log page
// read. RecordChecksumVerified is true when the bytes were produced by a
// checksum-enabled value-log read. CacheEntryPresent is true when the reader has
// an entry for this leaf pointer that may be marked after successful page
// checksum validation. PageChecksumVerified is true only when cached bytes had
// the B-tree page checksum validated successfully before being cached as
// verified.
type LeafLogPageReadState struct {
	RecordChecksumVerified bool
	CacheEntryPresent      bool
	PageChecksumVerified   bool
}

// Optional fast path for leaf-log page reads that can report cached validation
// state to let the tree skip repeated page checksum work without weakening
// durable read-integrity semantics.
type leafLogPageUnsafeToStateReader interface {
	ReadLeafLogPageUnsafeToWithState(ptr page.LeafLogPtr, dst []byte) ([]byte, bool, LeafLogPageReadState, error)
}

// LeafLogReadAheadSession is a bounded, iterator-owned sequential read-ahead
// session for unmapped leaf-log page reads. Callers must invoke Close when
// the iterator closes.
type LeafLogReadAheadSession interface {
	ReadLeafLogPageUnsafeToWithState(ptr page.LeafLogPtr, dst []byte) ([]byte, bool, LeafLogPageReadState, error)
	Close()
}

type leafLogReadAheadSessionFactory interface {
	NewLeafLogReadAheadSession() LeafLogReadAheadSession
}

// LeafLogPageViewLease releases a read-only leaf-log page view.
type LeafLogPageViewLease interface {
	ReleaseLeafLogPageView()
}

// Optional fast path for read-only leaf-log page views. The lease must be
// released before the caller lets the returned page slice escape.
type leafLogPageUnsafeViewReader interface {
	ReadLeafLogPageUnsafeView(ptr page.LeafLogPtr) ([]byte, LeafLogPageViewLease, bool, error)
}

// Optional read-only leaf-log page view with cached validation state.
type leafLogPageUnsafeViewStateReader interface {
	ReadLeafLogPageUnsafeViewWithState(ptr page.LeafLogPtr) ([]byte, LeafLogPageViewLease, bool, LeafLogPageReadState, error)
}

// LeafLogPageViewChecksumMarker can be implemented by a view lease to mark the
// leased cache entry as page-checksum verified while the view lock is still held.
type LeafLogPageViewChecksumMarker interface {
	MarkLeafLogPageViewChecksumVerified()
}

// Optional marker used after a checksum-enabled tree validation succeeds. Cache
// implementations must fail closed and only mark entries that were populated
// from checksum-verified value-log bytes.
type leafLogPageChecksumVerifyMarker interface {
	MarkLeafLogPageChecksumVerified(ptr page.LeafLogPtr)
}

// Optional capability gate for key-aware pointer read interfaces.
type vlogKeyAwareCapability interface {
	KeyAwareEnabled() bool
}

// GetManyViewFunc receives one GetManyView result. The value slice is a
// read-only view that is valid only until the callback returns; callers must
// copy it before retaining it. Missing/tombstoned keys are reported with
// found=false and value=nil.
type GetManyViewFunc func(index int, key []byte, value []byte, found bool) error

// Optional capability gate for slab/leaf-ref checksum verification.
//
// Returning false allows tree leaf-ref readers to skip per-page checksum
// validation on hot paths (unsafe; intended for explicitly relaxed profiles).
type vlogReadChecksumCapability interface {
	ReadChecksumEnabled() bool
}

func keyAwarePointerReadsEnabled(sr ValueLogReader) bool {
	if gate, ok := sr.(vlogKeyAwareCapability); ok {
		return gate.KeyAwareEnabled()
	}
	return true
}

func vlogReadChecksumEnabled(sr ValueLogReader) bool {
	if gate, ok := sr.(vlogReadChecksumCapability); ok {
		return gate.ReadChecksumEnabled()
	}
	return true
}

type Tree struct {
	negativeFilter      *NegativeFilter
	pager               *pager.Pager
	vlogReader          ValueLogReader
	vlogAppender        vlogUnsafeAppender
	vlogBatcher         vlogUnsafeBatchAppender
	vlogToReader        vlogUnsafeToReader
	vlogKeyReader       vlogUnsafeKeyReader
	vlogKeyAppender     vlogUnsafeKeyAppender
	vlogKeyBatcher      vlogUnsafeKeyBatchAppender
	leafLogToReader     leafLogPageUnsafeToReader
	leafLogToState      leafLogPageUnsafeToStateReader
	leafLogReadAhead    leafLogReadAheadSessionFactory
	leafLogView         leafLogPageUnsafeViewReader
	leafLogViewState    leafLogPageUnsafeViewStateReader
	leafLogVerifyMarker leafLogPageChecksumVerifyMarker
	rootPageID          uint64
	pageLimit           uint64
	pageNamespace       uint64
	primaryLocal        bool
}

func New(p *pager.Pager, sr ValueLogReader, root uint64) *Tree {
	t := &Tree{
		pager:      p,
		vlogReader: sr,
		rootPageID: root,
	}
	keyAwareEnabled := keyAwarePointerReadsEnabled(sr)
	if app, ok := sr.(vlogUnsafeAppender); ok {
		t.vlogAppender = app
	}
	if batcher, ok := sr.(vlogUnsafeBatchAppender); ok {
		t.vlogBatcher = batcher
	}
	if toer, ok := sr.(vlogUnsafeToReader); ok {
		t.vlogToReader = toer
	}
	if leafToReader, ok := sr.(leafLogPageUnsafeToReader); ok {
		t.leafLogToReader = leafToReader
	}
	if leafToState, ok := sr.(leafLogPageUnsafeToStateReader); ok {
		t.leafLogToState = leafToState
	}
	if leafFactory, ok := sr.(leafLogReadAheadSessionFactory); ok {
		t.leafLogReadAhead = leafFactory
	}
	if leafView, ok := sr.(leafLogPageUnsafeViewReader); ok {
		t.leafLogView = leafView
	}
	if leafViewState, ok := sr.(leafLogPageUnsafeViewStateReader); ok {
		t.leafLogViewState = leafViewState
	}
	if marker, ok := sr.(leafLogPageChecksumVerifyMarker); ok {
		t.leafLogVerifyMarker = marker
	}
	if keyAwareEnabled {
		if keyReader, ok := sr.(vlogUnsafeKeyReader); ok {
			t.vlogKeyReader = keyReader
		}
		if keyAppender, ok := sr.(vlogUnsafeKeyAppender); ok {
			t.vlogKeyAppender = keyAppender
		}
		if keyBatcher, ok := sr.(vlogUnsafeKeyBatchAppender); ok {
			t.vlogKeyBatcher = keyBatcher
		}
	}
	return t
}

// NewWithPageLimit restricts index-page reads to the selected root's durable
// extent. A zero limit retains the ordinary tree's unrestricted pager behavior.
func NewWithPageLimit(p *pager.Pager, sr ValueLogReader, root, totalPages uint64) *Tree {
	t := New(p, sr, root)
	t.pageLimit = totalPages
	return t
}

// NewWithPrimaryBankExtent admits only pages in one exact immutable primary
// namespace. Dependency trees cannot escape into the DATA allocator namespace.
func NewWithPrimaryBankExtent(p *pager.Pager, root, extent uint64) *Tree {
	t := New(p, nil, root)
	t.pageLimit = page.PrimaryBankNamespace + extent
	t.pageNamespace = page.PrimaryBankNamespace
	return t
}

// NewWithLocalPrimaryBankExtent reads namespaced dependency pages directly
// from an independently retained companion pager, without a DATA generation.
func NewWithLocalPrimaryBankExtent(p *pager.Pager, root, extent uint64) *Tree {
	t := NewWithPrimaryBankExtent(p, root, extent)
	t.primaryLocal = true
	return t
}

// Reset re-initializes the tree with new parameters for reuse.
func (t *Tree) Reset(p *pager.Pager, sr ValueLogReader, root uint64) {
	if sr == nil {
		*t = Tree{pager: p, rootPageID: root}
		return
	}
	t.negativeFilter = nil
	t.pager = p
	t.pageLimit = 0
	t.pageNamespace = 0
	t.primaryLocal = false
	t.vlogReader = sr
	if app, ok := sr.(vlogUnsafeAppender); ok {
		t.vlogAppender = app
	} else {
		t.vlogAppender = nil
	}
	if batcher, ok := sr.(vlogUnsafeBatchAppender); ok {
		t.vlogBatcher = batcher
	} else {
		t.vlogBatcher = nil
	}
	if toer, ok := sr.(vlogUnsafeToReader); ok {
		t.vlogToReader = toer
	} else {
		t.vlogToReader = nil
	}
	if leafToReader, ok := sr.(leafLogPageUnsafeToReader); ok {
		t.leafLogToReader = leafToReader
	} else {
		t.leafLogToReader = nil
	}
	if leafToState, ok := sr.(leafLogPageUnsafeToStateReader); ok {
		t.leafLogToState = leafToState
	} else {
		t.leafLogToState = nil
	}
	if leafFactory, ok := sr.(leafLogReadAheadSessionFactory); ok {
		t.leafLogReadAhead = leafFactory
	} else {
		t.leafLogReadAhead = nil
	}
	if leafView, ok := sr.(leafLogPageUnsafeViewReader); ok {
		t.leafLogView = leafView
	} else {
		t.leafLogView = nil
	}
	if leafViewState, ok := sr.(leafLogPageUnsafeViewStateReader); ok {
		t.leafLogViewState = leafViewState
	} else {
		t.leafLogViewState = nil
	}
	if marker, ok := sr.(leafLogPageChecksumVerifyMarker); ok {
		t.leafLogVerifyMarker = marker
	} else {
		t.leafLogVerifyMarker = nil
	}
	if keyAwarePointerReadsEnabled(sr) {
		if keyReader, ok := sr.(vlogUnsafeKeyReader); ok {
			t.vlogKeyReader = keyReader
		} else {
			t.vlogKeyReader = nil
		}
		if keyAppender, ok := sr.(vlogUnsafeKeyAppender); ok {
			t.vlogKeyAppender = keyAppender
		} else {
			t.vlogKeyAppender = nil
		}
		if keyBatcher, ok := sr.(vlogUnsafeKeyBatchAppender); ok {
			t.vlogKeyBatcher = keyBatcher
		} else {
			t.vlogKeyBatcher = nil
		}
	} else {
		t.vlogKeyReader = nil
		t.vlogKeyAppender = nil
		t.vlogKeyBatcher = nil
	}
	t.rootPageID = root
}

// AppendReadBindings supplies the complete non-key-aware append/leaf reader
// binding for a caller that already owns the current reader. All nine fields
// must refer to that same live reader. This is a trusted caller contract, not
// authentication of arbitrary or mixed-owner interface values.
//
// Keep the bundle local to initialization. ResetAppendReadBindings copies its
// fields and does not retain the bundle itself. Arbitrary readers and readers
// with a dynamic key-aware capability must continue to use Reset.
type AppendReadBindings struct {
	Reader        ValueLogReader
	Appender      vlogUnsafeAppender
	Batcher       vlogUnsafeBatchAppender
	ToReader      vlogUnsafeToReader
	LeafToReader  leafLogPageUnsafeToReader
	LeafToState   leafLogPageUnsafeToStateReader
	LeafView      leafLogPageUnsafeViewReader
	LeafViewState leafLogPageUnsafeViewStateReader
	VerifyMarker  leafLogPageChecksumVerifyMarker
}

// ResetAppendReadBindings rebinds a complete, same-owner append reader without
// optional capability discovery. It clears every other Tree field, including
// key-aware interfaces, negative-filter coverage and selected page bounds.
// A nil bundle has the same empty-reader semantics as Reset(p, nil, root).
func (t *Tree) ResetAppendReadBindings(p *pager.Pager, b *AppendReadBindings, root uint64) {
	if b == nil {
		t.Reset(p, nil, root)
		return
	}
	leafFactory, _ := b.LeafToState.(leafLogReadAheadSessionFactory)
	*t = Tree{
		pager:               p,
		vlogReader:          b.Reader,
		vlogAppender:        b.Appender,
		vlogBatcher:         b.Batcher,
		vlogToReader:        b.ToReader,
		leafLogToReader:     b.LeafToReader,
		leafLogToState:      b.LeafToState,
		leafLogReadAhead:    leafFactory,
		leafLogView:         b.LeafView,
		leafLogViewState:    b.LeafViewState,
		leafLogVerifyMarker: b.VerifyMarker,
		rootPageID:          root,
	}
}

// SetRoot updates the root page ID.
func (t *Tree) SetRoot(root uint64) {
	t.negativeFilter = nil
	t.rootPageID = root
}

func (t *Tree) shouldVerifyLeafRefChecksum() bool {
	if t == nil {
		return true
	}
	return vlogReadChecksumEnabled(t.vlogReader)
}

func (t *Tree) loadNodeView(pageID uint64, verifyAlways bool) (node.Node, error) {
	return t.loadNodeViewWithLoadKind(pageID, verifyAlways, false)
}

func (t *Tree) loadLeafLogNodeView(ptr page.LogRecordRef, iterator bool) (node.Node, error) {
	var n node.Node
	if err := t.loadLeafLogNodeViewInto(&n, ptr, iterator); err != nil {
		return node.Node{}, err
	}
	return n, nil
}

func (t *Tree) loadLeafLogNodeViewInto(dst *node.Node, ptr page.LogRecordRef, iterator bool) error {
	if t.vlogReader == nil {
		return errors.New("missing value-log reader")
	}
	var (
		data  []byte
		state LeafLogPageReadState
		err   error
	)
	if t.leafLogToState != nil {
		data, _, state, err = t.leafLogToState.ReadLeafLogPageUnsafeToWithState(ptr, nil)
	} else if t.leafLogToReader != nil {
		data, _, err = t.leafLogToReader.ReadLeafLogPageUnsafeTo(ptr, nil)
	} else {
		data, err = t.vlogReader.ReadUnsafe(ptr.ValuePtr())
	}
	if err != nil {
		return err
	}
	verifiedNow, err := validateLeafLogNodeIntoWithState(dst, data, ptr, t.shouldVerifyLeafRefChecksum(), iterator, state)
	if err != nil {
		return err
	}
	if verifiedNow && state.RecordChecksumVerified && state.CacheEntryPresent {
		t.markLeafLogPageChecksumVerified(ptr)
	}
	return nil
}

func validateLeafLogNode(data []byte, ptr page.LogRecordRef, verifyChecksum bool, iterator bool) (node.Node, error) {
	var n node.Node
	if err := validateLeafLogNodeInto(&n, data, ptr, verifyChecksum, iterator); err != nil {
		return node.Node{}, err
	}
	return n, nil
}

func validateLeafLogNodeInto(dst *node.Node, data []byte, ptr page.LogRecordRef, verifyChecksum bool, iterator bool) error {
	_, err := validateLeafLogNodeIntoWithState(dst, data, ptr, verifyChecksum, iterator, LeafLogPageReadState{})
	return err
}

func validateLeafLogNodeIntoWithState(dst *node.Node, data []byte, ptr page.LogRecordRef, verifyChecksum bool, iterator bool, state LeafLogPageReadState) (verifiedNow bool, err error) {
	if len(data) != page.PageSize {
		return false, fmt.Errorf("invalid leaf page size %d for leaf-log ref file=%d offset=%d", len(data), ptr.FileID, ptr.Offset)
	}
	node.InitFreshNodeView(dst, data)
	checksumOutcome := outerLeafChecksumNone
	if verifyChecksum {
		if state.PageChecksumVerified && state.RecordChecksumVerified {
			checksumOutcome = outerLeafChecksumSkipped
		} else {
			if !dst.VerifyChecksum() {
				noteOuterLeafChecksumVerifiedAt(ptr.ValuePtr())
				return false, fmt.Errorf("checksum mismatch on leaf-log ref file=%d offset=%d", ptr.FileID, ptr.Offset)
			}
			checksumOutcome = outerLeafChecksumVerified
			verifiedNow = true
		}
	}
	if dst.Type() != page.PageTypeLeaf {
		switch checksumOutcome {
		case outerLeafChecksumVerified:
			noteOuterLeafChecksumVerifiedAt(ptr.ValuePtr())
		case outerLeafChecksumSkipped:
			noteOuterLeafChecksumSkippedAt(ptr.ValuePtr())
		}
		return false, fmt.Errorf("invalid page type %d at leaf-log ref file=%d offset=%d", dst.Type(), ptr.FileID, ptr.Offset)
	}
	noteOuterLeafLoadWithChecksum(ptr.ValuePtr(), iterator, checksumOutcome)
	return verifiedNow, nil
}

func (t *Tree) markLeafLogPageChecksumVerified(ptr page.LeafLogPtr) {
	if t == nil || t.leafLogVerifyMarker == nil {
		return
	}
	t.leafLogVerifyMarker.MarkLeafLogPageChecksumVerified(ptr)
}

func (t *Tree) loadChildRefView(ref page.ChildRef, verifyAlways bool, iterator bool) (node.Node, error) {
	var n node.Node
	if err := t.loadChildRefViewInto(&n, ref, verifyAlways, iterator); err != nil {
		return node.Node{}, err
	}
	return n, nil
}

func (t *Tree) loadChildRefViewInto(dst *node.Node, ref page.ChildRef, verifyAlways bool, iterator bool) error {
	if ref.Kind == page.ChildRefLeafLog {
		return t.loadLeafLogNodeViewInto(dst, ref.Log, iterator)
	}
	return t.loadNodeViewWithLoadKindInto(dst, ref.Page, verifyAlways, iterator)
}

func (t *Tree) loadNodeViewWithLoadKind(pageID uint64, verifyAlways bool, iterator bool) (node.Node, error) {
	var n node.Node
	if err := t.loadNodeViewWithLoadKindInto(&n, pageID, verifyAlways, iterator); err != nil {
		return node.Node{}, err
	}
	return n, nil
}

func (t *Tree) loadNodeViewWithLoadKindInto(dst *node.Node, pageID uint64, verifyAlways bool, iterator bool) error {
	if t == nil {
		return errors.New("missing tree")
	}
	if t.pager == nil {
		return errors.New("missing pager")
	}
	if t.pageNamespace != 0 && pageID < t.pageNamespace+2 {
		return fmt.Errorf("page %d outside selected bank namespace", pageID)
	}
	if t.pageLimit != 0 && (pageID < 2 || pageID >= t.pageLimit) {
		return fmt.Errorf("page %d outside selected root extent %d", pageID, t.pageLimit)
	}
	// Use Get (mmap) instead of ReadPage (Copy).
	mappingID := pageID
	if t.primaryLocal {
		mappingID -= page.PrimaryBankNamespace
	}
	data, err := t.pager.Get(mappingID)
	if err != nil {
		return err
	}
	if t.pageNamespace != 0 && page.DecodeHeader(data).PageID != pageID {
		return fmt.Errorf("bank page identity mismatch: %d", pageID)
	}
	node.InitFreshNodeView(dst, data) // VerifyChecksum is fast (CRC-32/IEEE hardware accelerated).
	// We use Verified Cache to skip it if already checked.
	if verifyAlways || !t.pager.IsVerified(mappingID) {
		if !dst.VerifyChecksum() {
			return fmt.Errorf("checksum mismatch on page %d", pageID)
		}
		if !verifyAlways {
			t.pager.MarkVerified(mappingID)
		}
	}
	return nil
}

// GetEntry returns the persisted leaf entry for key.
//
// CAUTION: Returned entry Key/Value might point directly to mmap memory.
// Do not modify or hold reference for long.
func (t *Tree) GetEntry(key []byte) (node.LeafEntry, error) {
	return t.getEntry(key, nil, nil, nil, nil, false, nil, nil)
}

const fixedScratchLeafCacheMaxSepLen = 128

// FixedScratchLeafCache is caller-owned stack-local storage that caches the
// most recently visited leaf page view and its exact parent-separator key
// interval [low, high) for a single immutable tree root. It allocates no heap
// memory and borrows the caller's already-admitted leafScratch or mmap page.
type FixedScratchLeafCache struct {
	valid      bool
	hasLow     bool
	hasHigh    bool
	lowLen     uint8
	highLen    uint8
	rootPageID uint64
	leafData   []byte
	lowBuf     [fixedScratchLeafCacheMaxSepLen]byte
	highBuf    [fixedScratchLeafCacheMaxSepLen]byte
}

// Reset invalidates any cached leaf view.
func (c *FixedScratchLeafCache) Reset() {
	if c != nil {
		c.valid = false
		c.leafData = nil
	}
}

// GetEntryWithFixedScratch borrows admitted fixed-page scratch and returns an
// entry view owned by the exact captured tree. readLeaf must use separately
// admitted finite record/decoder scratch. No backing grows on this path.
func (t *Tree) GetEntryWithFixedScratch(key, keyScratch, leafScratch []byte, readLeaf func(page.LeafLogPtr, []byte) ([]byte, error)) (node.LeafEntry, error) {
	if cap(keyScratch) < page.PageSize || cap(leafScratch) < page.PageSize {
		return node.LeafEntry{}, node.ErrCorruptedNode
	}
	return t.getEntry(key, keyScratch, leafScratch, readLeaf, nil, true, nil, nil)
}

// GetEntryWithFixedScratchLeafCache behaves like GetEntryWithFixedScratch and
// reuses cache when key falls within the cached leaf's exact parent-separator
// interval on the same immutable root.
func (t *Tree) GetEntryWithFixedScratchLeafCache(key, keyScratch, leafScratch []byte, cache *FixedScratchLeafCache, readLeaf func(page.LeafLogPtr, []byte) ([]byte, error)) (node.LeafEntry, error) {
	if cap(keyScratch) < page.PageSize || cap(leafScratch) < page.PageSize {
		return node.LeafEntry{}, node.ErrCorruptedNode
	}
	return t.getEntry(key, keyScratch, leafScratch, readLeaf, nil, true, cache, nil)
}

type fixedLeafLogPointCopy struct {
	read     func(page.LeafLogPtr, []byte) ([]byte, LeafLogPageReadState, error)
	mark     func(page.LeafLogPtr, []byte)
	readView func(page.LeafLogPtr) ([]byte, LeafLogPageViewLease, LeafLogPageReadState, bool)
	markView func(LeafLogPageViewLease)
}

// GetEntryWithFixedScratchLeafProof accepts checksum state returned with an
// ordinary point lookup's exact copied page. An optional mark follows successful page
// checksum and type validation of an unmarked cached copy.
func (t *Tree) GetEntryWithFixedScratchLeafProof(key, keyScratch, leafScratch []byte, readLeaf func(page.LeafLogPtr, []byte) ([]byte, LeafLogPageReadState, error), mark func(page.LeafLogPtr, []byte)) (node.LeafEntry, error) {
	return t.GetEntryWithFixedScratchLeafProofCached(key, keyScratch, leafScratch, nil, readLeaf, mark)
}

// GetEntryWithFixedScratchLeafProofCached behaves like
// GetEntryWithFixedScratchLeafProof and reuses cache across lookups on the same
// immutable root when key falls within the cached leaf's exact separator bounds.
func (t *Tree) GetEntryWithFixedScratchLeafProofCached(key, keyScratch, leafScratch []byte, cache *FixedScratchLeafCache, readLeaf func(page.LeafLogPtr, []byte) ([]byte, LeafLogPageReadState, error), mark func(page.LeafLogPtr, []byte)) (node.LeafEntry, error) {
	if readLeaf == nil {
		return t.GetEntryWithFixedScratchLeafCache(key, keyScratch, leafScratch, cache, nil)
	}
	if cap(keyScratch) < page.PageSize || cap(leafScratch) < page.PageSize {
		return node.LeafEntry{}, node.ErrCorruptedNode
	}
	copyLeaf := fixedLeafLogPointCopy{read: readLeaf, mark: mark}
	return t.getEntry(key, keyScratch, leafScratch, nil, &copyLeaf, true, cache, nil)
}

// GetEntryWithFixedScratchLeafView performs a bounded point lookup that can
// borrow a read-locked leaf page view directly (avoiding a 4 KiB page copy)
// and invokes consume with the found LeafEntry before releasing the view lease.
// On a view miss, it falls back to readLeaf into leafScratch.
func (t *Tree) GetEntryWithFixedScratchLeafView(
	key, keyScratch, leafScratch []byte,
	readView func(page.LeafLogPtr) ([]byte, LeafLogPageViewLease, LeafLogPageReadState, bool),
	markView func(LeafLogPageViewLease),
	readLeaf func(page.LeafLogPtr, []byte) ([]byte, LeafLogPageReadState, error),
	mark func(page.LeafLogPtr, []byte),
	consume func(node.LeafEntry) error,
) error {
	if readLeaf == nil {
		entry, err := t.GetEntryWithFixedScratchLeafCache(key, keyScratch, leafScratch, nil, nil)
		if err != nil {
			return err
		}
		if consume != nil {
			return consume(entry)
		}
		return nil
	}
	if cap(keyScratch) < page.PageSize || cap(leafScratch) < page.PageSize {
		return node.ErrCorruptedNode
	}
	copyLeaf := fixedLeafLogPointCopy{
		read:     readLeaf,
		mark:     mark,
		readView: readView,
		markView: markView,
	}
	_, err := t.getEntry(key, keyScratch, leafScratch, nil, &copyLeaf, true, nil, consume)
	return err
}

func (t *Tree) getEntry(key, keyScratch, leafScratch []byte, readLeaf func(page.LeafLogPtr, []byte) ([]byte, error), copyLeaf *fixedLeafLogPointCopy, bounded bool, cache *FixedScratchLeafCache, consume func(node.LeafEntry) error) (node.LeafEntry, error) {
	if t.pointDefinitelyAbsent(key) {
		return node.LeafEntry{}, ErrKeyNotFound
	}
	verifyAlways := false
	if t.pager != nil {
		verifyAlways = t.pager.VerifyOnRead()
	}
	if cache != nil && !verifyAlways && cache.valid && cache.rootPageID == t.rootPageID && len(cache.leafData) > 0 &&
		(!cache.hasLow || compareTreeKey(key, cache.lowBuf[:cache.lowLen]) >= 0) &&
		(!cache.hasHigh || compareTreeKey(key, cache.highBuf[:cache.highLen]) < 0) {
		n := node.NewNodeView(cache.leafData)
		if bounded {
			n.SetFixedKeyScratch(keyScratch)
		}
		idx, found, err := n.SearchLeaf(key)
		if err != nil {
			cache.Reset()
			return node.LeafEntry{}, err
		}
		if !found {
			return node.LeafEntry{}, ErrKeyNotFound
		}
		k, v, ptr, flags, revision, err := n.GetLeafEntryViewWithRevision(idx)
		if err != nil {
			cache.Reset()
			return node.LeafEntry{}, err
		}
		return node.LeafEntry{
			Key:      k,
			Value:    v,
			ValuePtr: ptr,
			Flags:    flags,
			Revision: revision,
		}, nil
	}
	if cache != nil {
		cache.Reset()
	}

	currRef := page.PageChildRef(t.rootPageID)
	if copyLeaf != nil {
		// PRIMARY selects and loads operands with the ordinary byte reader.
		// Set up its adapter outside the traversal loop so it stays on the stack.
		readCopy := copyLeaf.read
		readLeaf = func(ptr page.LeafLogPtr, dst []byte) ([]byte, error) {
			data, _, err := readCopy(ptr, dst)
			return data, err
		}
	}

	canCache := cache != nil && !verifyAlways
	var (
		hasLow, hasHigh bool
		lowLen, highLen uint8
		lowBuf, highBuf [fixedScratchLeafCacheMaxSepLen]byte
	)

	for depth := 0; depth < maxTraversalDepth; depth++ {
		if !bounded && !canCache && currRef.Kind == page.ChildRefPage {
			if childID, hit, oob := t.lookupCachedInternalChild(currRef.Page, key, depth, verifyAlways); hit {
				if oob {
					return node.LeafEntry{}, ErrKeyNotFound
				}
				currRef = page.PageChildRef(childID)
				continue
			}
		}
		var n node.Node
		var borrowedLease LeafLogPageViewLease
		if copyLeaf != nil && currRef.Kind == page.ChildRefLeafLog {
			if copyLeaf.readView != nil && consume != nil {
				var err error
				borrowedLease, err = t.loadFixedPointLeafWithView(&n, currRef.Log, leafScratch, copyLeaf, verifyAlways)
				if err != nil {
					return node.LeafEntry{}, err
				}
			} else if err := t.loadFixedPointLeafWithProof(&n, currRef.Log, leafScratch, copyLeaf, verifyAlways); err != nil {
				return node.LeafEntry{}, err
			}
		} else if err := t.loadReadRefInto(&n, currRef, verifyAlways, keyScratch, leafScratch, readLeaf, bounded); err != nil {
			return node.LeafEntry{}, err
		}

		if bounded {
			n.SetFixedKeyScratch(keyScratch)
		}

		switch n.Type() {
		case page.PageTypePrimaryDirectory:
			if borrowedLease != nil {
				borrowedLease.ReleaseLeafLogPageView()
			}
			if depth != 0 {
				return node.LeafEntry{}, node.ErrPrimaryDirectory
			}
			canCache = false
			copyLeaf = nil
			var err error
			var inline node.PrimaryDirectoryEntry
			currRef, inline, err = t.selectPrimaryOperand(n.Data(), key, readLeaf, leafScratch, bounded)
			if inline.InlineAbsence() {
				entry := node.LeafEntry{Key: inline.Key, Flags: node.FlagTombstone, Revision: inline.Revision}
				if consume != nil {
					if err := consume(entry); err != nil {
						return node.LeafEntry{}, err
					}
					return node.LeafEntry{}, nil
				}
				return entry, nil
			}
			if err != nil {
				return node.LeafEntry{}, err
			}
			continue
		case page.PageTypeInternal:
			if borrowedLease != nil {
				borrowedLease.ReleaseLeafLogPageView()
			}
			if depth == 0 {
				if low, high, ok, err := n.InternalFenceBounds(); err != nil {
					return node.LeafEntry{}, err
				} else if ok {
					if len(low) > 0 && compareTreeKey(key, low) < 0 {
						return node.LeafEntry{}, ErrKeyNotFound
					}
					if len(high) > 0 && compareTreeKey(key, high) >= 0 {
						return node.LeafEntry{}, ErrKeyNotFound
					}
					if canCache {
						if len(low) > 0 {
							if len(low) > fixedScratchLeafCacheMaxSepLen {
								canCache = false
							} else {
								copy(lowBuf[:], low)
								lowLen = uint8(len(low))
								hasLow = true
							}
						}
						if canCache && len(high) > 0 {
							if len(high) > fixedScratchLeafCacheMaxSepLen {
								canCache = false
							} else {
								copy(highBuf[:], high)
								highLen = uint8(len(high))
								hasHigh = true
							}
						}
					}
				}
			}
			if canCache {
				idx, _ := n.SearchInternal(key)
				// Copy sepLow before fetching sepHigh because base-delta internal
				// pages decode both keys into n's shared keyScratch.
				if idx > 0 {
					sepLow, _, err := n.GetInternalEntryRefView(idx)
					if err != nil {
						return node.LeafEntry{}, err
					}
					if len(sepLow) > fixedScratchLeafCacheMaxSepLen {
						canCache = false
					} else {
						copy(lowBuf[:], sepLow)
						lowLen = uint8(len(sepLow))
						hasLow = true
					}
				}
				if canCache && idx+1 < n.Count() {
					sepHigh, _, err := n.GetInternalEntryRefView(idx + 1)
					if err != nil {
						return node.LeafEntry{}, err
					}
					if len(sepHigh) > fixedScratchLeafCacheMaxSepLen {
						canCache = false
					} else {
						copy(highBuf[:], sepHigh)
						highLen = uint8(len(sepHigh))
						hasHigh = true
					}
				}
				childRef, err := n.GetInternalChildRef(idx)
				if err != nil {
					return node.LeafEntry{}, err
				}
				currRef = childRef
			} else if n.InternalLeafLogRefsEnabled() {
				childRef, _, err := n.SearchInternalChildRef(key)
				if err != nil {
					return node.LeafEntry{}, err
				}
				currRef = childRef
			} else {
				if !bounded && currRef.Kind == page.ChildRefPage {
					if childID, ok := t.cacheInternalRouteAndSearch(currRef.Page, &n, key, verifyAlways); ok {
						currRef = page.PageChildRef(childID)
						continue
					}
				}
				childID, _, err := n.SearchInternalChildID(key)
				if err != nil {
					return node.LeafEntry{}, err
				}
				currRef = page.PageChildRef(childID)
			}

		case page.PageTypeLeaf:
			if canCache && borrowedLease == nil {
				cache.valid = true
				cache.hasLow = hasLow
				cache.hasHigh = hasHigh
				cache.lowLen = lowLen
				cache.highLen = highLen
				cache.rootPageID = t.rootPageID
				cache.leafData = n.Data()
				if hasLow {
					copy(cache.lowBuf[:lowLen], lowBuf[:lowLen])
				}
				if hasHigh {
					copy(cache.highBuf[:highLen], highBuf[:highLen])
				}
			}
			idx, found, err := n.SearchLeaf(key)
			if err != nil {
				if borrowedLease != nil {
					borrowedLease.ReleaseLeafLogPageView()
				}
				if cache != nil {
					cache.Reset()
				}
				return node.LeafEntry{}, err
			}
			if !found {
				if borrowedLease != nil {
					borrowedLease.ReleaseLeafLogPageView()
				}
				return node.LeafEntry{}, ErrKeyNotFound
			}

			// Zero-copy view
			k, v, ptr, flags, revision, err := n.GetLeafEntryViewWithRevision(idx)
			if err != nil {
				if borrowedLease != nil {
					borrowedLease.ReleaseLeafLogPageView()
				}
				if cache != nil {
					cache.Reset()
				}
				return node.LeafEntry{}, err
			}

			entry := node.LeafEntry{
				Key:      k,
				Value:    v,
				ValuePtr: ptr,
				Flags:    flags,
				Revision: revision,
			}
			if consume != nil {
				err = consume(entry)
				if borrowedLease != nil {
					borrowedLease.ReleaseLeafLogPageView()
				}
				return node.LeafEntry{}, err
			}
			if borrowedLease != nil {
				borrowedLease.ReleaseLeafLogPageView()
			}
			return entry, nil

		default:
			if borrowedLease != nil {
				borrowedLease.ReleaseLeafLogPageView()
			}
			return node.LeafEntry{}, fmt.Errorf("invalid page type %d", n.Type())
		}
	}
	return node.LeafEntry{}, errors.New("tree too deep")
}

func (t *Tree) loadFixedPointLeafWithView(n *node.Node, ptr page.LeafLogPtr, scratch []byte, copyLeaf *fixedLeafLogPointCopy, verifyAlways bool) (LeafLogPageViewLease, error) {
	if data, lease, state, ok := copyLeaf.readView(ptr); ok {
		if verifyAlways {
			state = LeafLogPageReadState{}
		}
		verified, err := validateLeafLogNodeIntoWithState(n, data, ptr, t.shouldVerifyLeafRefChecksum(), false, state)
		if err != nil {
			if lease != nil {
				lease.ReleaseLeafLogPageView()
			}
			return nil, err
		}
		if verified && state.RecordChecksumVerified && state.CacheEntryPresent && copyLeaf.markView != nil && lease != nil {
			copyLeaf.markView(lease)
		}
		return lease, nil
	}
	return nil, t.loadFixedPointLeafWithProof(n, ptr, scratch, copyLeaf, verifyAlways)
}

func (t *Tree) loadFixedPointLeafWithProof(n *node.Node, ptr page.LeafLogPtr, scratch []byte, copyLeaf *fixedLeafLogPointCopy, verifyAlways bool) error {
	data, state, err := copyLeaf.read(ptr, scratch[:0])
	if err != nil {
		return err
	}
	if !aliasesFixedLeafLogScratch(data, scratch) {
		return ErrOwnedIteratorLeafReader
	}
	if verifyAlways {
		state = LeafLogPageReadState{}
	}
	verified, err := validateLeafLogNodeIntoWithState(n, data, ptr, t.shouldVerifyLeafRefChecksum(), false, state)
	if err == nil && verified && state.RecordChecksumVerified && state.CacheEntryPresent && copyLeaf.mark != nil {
		copyLeaf.mark(ptr, data)
	}
	return err
}

// GetEntryExact is an alias for GetEntry.
func (t *Tree) GetEntryExact(key []byte) (node.LeafEntry, error) {
	return t.GetEntry(key)
}

func (t *Tree) lookupLeafValueView(key []byte, dst []byte, appendMode bool) ([]byte, page.ValuePtr, byte, page.EntryRevision, bool, error) {
	if t.pointDefinitelyAbsent(key) {
		return nil, page.ValuePtr{}, 0, 0, false, ErrKeyNotFound
	}
	currRef := page.PageChildRef(t.rootPageID)
	verifyAlways := false
	if t.pager != nil {
		verifyAlways = t.pager.VerifyOnRead()
	}

	for depth := 0; depth < maxTraversalDepth; depth++ {
		if currRef.Kind == page.ChildRefPage {
			if childID, hit, oob := t.lookupCachedInternalChild(currRef.Page, key, depth, verifyAlways); hit {
				if oob {
					return nil, page.ValuePtr{}, 0, page.LegacyEntryRevision, false, ErrKeyNotFound
				}
				currRef = page.PageChildRef(childID)
				continue
			}
		}
		var (
			n                node.Node
			leafScratch      *leafRefPageScratch
			leafScratchOwned bool
			leafViewLease    LeafLogPageViewLease
			loadedLeafRef    bool
		)

		if appendMode {
			if currRef.Kind == page.ChildRefLeafLog && t.vlogReader != nil {
				ptr := currRef.Log
				var (
					data  []byte
					state LeafLogPageReadState
					err   error
				)
				if t.leafLogViewState != nil {
					var ok bool
					data, leafViewLease, ok, state, err = t.leafLogViewState.ReadLeafLogPageUnsafeViewWithState(ptr)
					if err != nil {
						return nil, page.ValuePtr{}, 0, page.LegacyEntryRevision, false, err
					}
					if ok {
						loadedLeafRef = true
					}
				} else if t.leafLogView != nil {
					var ok bool
					data, leafViewLease, ok, err = t.leafLogView.ReadLeafLogPageUnsafeView(ptr)
					if err != nil {
						return nil, page.ValuePtr{}, 0, page.LegacyEntryRevision, false, err
					}
					if ok {
						loadedLeafRef = true
					}
				}
				if !loadedLeafRef {
					leafScratch = getLeafRefPageScratch()
					if t.leafLogToState != nil {
						var usedDst bool
						data, usedDst, state, err = t.leafLogToState.ReadLeafLogPageUnsafeToWithState(ptr, leafScratch.buf)
						if err != nil {
							putLeafRefPageScratch(leafScratch)
							return nil, page.ValuePtr{}, 0, page.LegacyEntryRevision, false, err
						}
						loadedLeafRef = true
						leafScratchOwned = usedDst
						if !usedDst {
							putLeafRefPageScratch(leafScratch)
							leafScratch = nil
						}
					} else if t.leafLogToReader != nil {
						var usedDst bool
						data, usedDst, err = t.leafLogToReader.ReadLeafLogPageUnsafeTo(ptr, leafScratch.buf)
						if err != nil {
							putLeafRefPageScratch(leafScratch)
							return nil, page.ValuePtr{}, 0, page.LegacyEntryRevision, false, err
						}
						loadedLeafRef = true
						leafScratchOwned = usedDst
						if !usedDst {
							putLeafRefPageScratch(leafScratch)
							leafScratch = nil
						}
					} else if t.vlogToReader != nil {
						var usedDst bool
						data, usedDst, err = t.vlogToReader.ReadUnsafeTo(ptr.ValuePtr(), leafScratch.buf)
						if err != nil {
							putLeafRefPageScratch(leafScratch)
							return nil, page.ValuePtr{}, 0, page.LegacyEntryRevision, false, err
						}
						loadedLeafRef = true
						leafScratchOwned = usedDst
						if !usedDst {
							putLeafRefPageScratch(leafScratch)
							leafScratch = nil
						}
					} else if t.vlogAppender != nil {
						data, err = t.vlogAppender.ReadUnsafeAppend(ptr.ValuePtr(), leafScratch.buf[:0])
						if err != nil {
							putLeafRefPageScratch(leafScratch)
							return nil, page.ValuePtr{}, 0, page.LegacyEntryRevision, false, err
						}
						loadedLeafRef = true
						leafScratchOwned = true
					} else {
						putLeafRefPageScratch(leafScratch)
						leafScratch = nil
					}
				}
				if loadedLeafRef {
					verifiedNow, err := validateLeafLogNodeIntoWithState(&n, data, ptr, t.shouldVerifyLeafRefChecksum(), false, state)
					if err != nil {
						if leafViewLease != nil {
							leafViewLease.ReleaseLeafLogPageView()
						}
						if leafScratchOwned {
							putLeafRefPageScratch(leafScratch)
						}
						return nil, page.ValuePtr{}, 0, page.LegacyEntryRevision, false, err
					}
					if verifiedNow && state.RecordChecksumVerified && state.CacheEntryPresent {
						if leafViewLease != nil {
							if marker, ok := leafViewLease.(LeafLogPageViewChecksumMarker); ok {
								marker.MarkLeafLogPageViewChecksumVerified()
							}
						} else {
							t.markLeafLogPageChecksumVerified(ptr)
						}
					}
				}
			}
		}

		if !loadedLeafRef {
			if err := t.loadChildRefViewInto(&n, currRef, verifyAlways, false); err != nil {
				return nil, page.ValuePtr{}, 0, page.LegacyEntryRevision, false, err
			}
		}

		switch n.Type() {
		case page.PageTypePrimaryDirectory:
			if depth != 0 {
				return nil, page.ValuePtr{}, 0, 0, false, node.ErrPrimaryDirectory
			}
			var err error
			var inline node.PrimaryDirectoryEntry
			currRef, inline, err = t.selectPrimaryOperand(n.Data(), key, nil, nil, false)
			if inline.InlineAbsence() {
				return nil, page.ValuePtr{}, node.FlagTombstone, inline.Revision, false, nil
			}
			if err != nil {
				return nil, page.ValuePtr{}, 0, 0, false, err
			}
			continue
		case page.PageTypeInternal:
			if depth == 0 {
				if low, high, ok, err := n.InternalFenceBounds(); err != nil {
					return nil, page.ValuePtr{}, 0, page.LegacyEntryRevision, false, err
				} else if ok {
					if len(low) > 0 && compareTreeKey(key, low) < 0 {
						return nil, page.ValuePtr{}, 0, page.LegacyEntryRevision, false, ErrKeyNotFound
					}
					if len(high) > 0 && compareTreeKey(key, high) >= 0 {
						return nil, page.ValuePtr{}, 0, page.LegacyEntryRevision, false, ErrKeyNotFound
					}
				}
			}
			if n.InternalLeafLogRefsEnabled() {
				childRef, _, err := n.SearchInternalChildRef(key)
				if err != nil {
					return nil, page.ValuePtr{}, 0, page.LegacyEntryRevision, false, err
				}
				currRef = childRef
			} else {
				if currRef.Kind == page.ChildRefPage {
					if childID, ok := t.cacheInternalRouteAndSearch(currRef.Page, &n, key, verifyAlways); ok {
						currRef = page.PageChildRef(childID)
						continue
					}
				}
				childID, _, err := n.SearchInternalChildID(key)
				if err != nil {
					return nil, page.ValuePtr{}, 0, page.LegacyEntryRevision, false, err
				}
				currRef = page.PageChildRef(childID)
			}

		case page.PageTypeLeaf:
			idx, found, err := n.SearchLeaf(key)
			if err != nil {
				if leafViewLease != nil {
					leafViewLease.ReleaseLeafLogPageView()
				}
				if leafScratchOwned {
					putLeafRefPageScratch(leafScratch)
				}
				return nil, page.ValuePtr{}, 0, page.LegacyEntryRevision, false, err
			}
			if !found {
				if leafViewLease != nil {
					leafViewLease.ReleaseLeafLogPageView()
				}
				if leafScratchOwned {
					putLeafRefPageScratch(leafScratch)
				}
				return nil, page.ValuePtr{}, 0, page.LegacyEntryRevision, false, ErrKeyNotFound
			}

			val, ptr, flags, revision, err := n.GetLeafValueViewWithRevision(idx)
			if err != nil {
				if leafViewLease != nil {
					leafViewLease.ReleaseLeafLogPageView()
				}
				if leafScratchOwned {
					putLeafRefPageScratch(leafScratch)
				}
				return nil, page.ValuePtr{}, 0, page.LegacyEntryRevision, false, err
			}
			if appendMode && flags&(node.FlagPointer|node.FlagTombstone) == 0 {
				out := dst
				if val != nil {
					out = append(dst, val...)
				}
				if leafViewLease != nil {
					leafViewLease.ReleaseLeafLogPageView()
				}
				if leafScratchOwned {
					putLeafRefPageScratch(leafScratch)
				}
				return out, ptr, flags, revision, true, nil
			}
			if leafViewLease != nil {
				leafViewLease.ReleaseLeafLogPageView()
			}
			if leafScratchOwned {
				putLeafRefPageScratch(leafScratch)
			}
			return val, ptr, flags, revision, false, nil

		default:
			if leafViewLease != nil {
				leafViewLease.ReleaseLeafLogPageView()
			}
			if leafScratchOwned {
				putLeafRefPageScratch(leafScratch)
			}
			return nil, page.ValuePtr{}, 0, page.LegacyEntryRevision, false, fmt.Errorf("invalid page type %d", n.Type())
		}
	}

	return nil, page.ValuePtr{}, 0, page.LegacyEntryRevision, false, errors.New("tree too deep")
}

func (t *Tree) GetUnsafe(key []byte) ([]byte, error) {
	val, ptr, flags, _, _, err := t.lookupLeafValueView(key, nil, false)
	if err != nil {
		return nil, err
	}
	if flags&node.FlagTombstone != 0 {
		return nil, ErrKeyNotFound
	}
	if flags&node.FlagPointer != 0 {
		if t.vlogKeyReader != nil {
			out, err := t.vlogKeyReader.ReadUnsafeForKey(ptr, key)
			if err != nil {
				return nil, err
			}
			return out, nil
		}
		out, err := t.vlogReader.ReadUnsafe(ptr)
		if err != nil {
			return nil, err
		}
		return out, nil
	}
	return val, nil
}

func (t *Tree) appendPointerValueForKey(key []byte, ptr page.ValuePtr, dst []byte) ([]byte, error) {
	if t.vlogKeyAppender != nil {
		oldLen := len(dst)
		tail, err := t.vlogKeyAppender.ReadUnsafeAppendForKey(ptr, key, dst[oldLen:oldLen])
		if err != nil {
			return dst, err
		}
		if oldLen == 0 {
			recordTreeGetAppendPointer(len(tail))
			return tail, nil
		}
		if len(tail) == 0 {
			recordTreeGetAppendPointer(0)
			return dst[:oldLen], nil
		}
		if cap(dst) > oldLen {
			base := dst[:cap(dst):cap(dst)]
			if &tail[0] == &base[oldLen] {
				recordTreeGetAppendPointer(len(tail))
				return dst[:oldLen+len(tail)], nil
			}
		}
		recordTreeGetAppendPointer(len(tail))
		return append(dst[:oldLen], tail...), nil
	}
	if t.vlogKeyReader != nil {
		out, err := t.vlogKeyReader.ReadUnsafeForKey(ptr, key)
		if err != nil {
			return dst, err
		}
		if out == nil {
			recordTreeGetAppendPointer(0)
			return dst, nil
		}
		recordTreeGetAppendPointer(len(out))
		return append(dst, out...), nil
	}
	if t.vlogAppender != nil {
		oldLen := len(dst)
		tail, err := t.vlogAppender.ReadUnsafeAppend(ptr, dst[oldLen:oldLen])
		if err != nil {
			return dst, err
		}
		if oldLen == 0 {
			recordTreeGetAppendPointer(len(tail))
			return tail, nil
		}
		if len(tail) == 0 {
			recordTreeGetAppendPointer(0)
			return dst[:oldLen], nil
		}
		if cap(dst) > oldLen {
			base := dst[:cap(dst):cap(dst)]
			if &tail[0] == &base[oldLen] {
				recordTreeGetAppendPointer(len(tail))
				return dst[:oldLen+len(tail)], nil
			}
		}
		recordTreeGetAppendPointer(len(tail))
		return append(dst[:oldLen], tail...), nil
	}
	out, err := t.vlogReader.ReadUnsafe(ptr)
	if err != nil {
		return dst, err
	}
	if out == nil {
		recordTreeGetAppendPointer(0)
		return dst, nil
	}
	recordTreeGetAppendPointer(len(out))
	return append(dst, out...), nil
}

// GetAppend appends the value for key to dst and returns the grown slice.
// If key is missing/tombstoned, it returns dst and ErrKeyNotFound.
func (t *Tree) GetAppend(key, dst []byte) ([]byte, error) {
	val, ptr, flags, _, appendedDirect, err := t.lookupLeafValueView(key, dst, true)
	if err != nil {
		return dst, err
	}
	if appendedDirect {
		recordTreeGetAppendInline(len(val) - len(dst))
		return val, nil
	}
	if flags&node.FlagTombstone != 0 {
		return dst, ErrKeyNotFound
	}
	if flags&node.FlagPointer != 0 {
		return t.appendPointerValueForKey(key, ptr, dst)
	}
	if val == nil {
		recordTreeGetAppendInline(0)
		return dst, nil
	}
	recordTreeGetAppendInline(len(val))
	return append(dst, val...), nil
}

// GetVersionedAppend appends the value for key to dst and returns the entry
// revision stored beside the value/pointer metadata. Missing keys return
// ErrKeyNotFound and LegacyEntryRevision; tombstones return ErrKeyNotFound with
// their stored tombstone revision.
func (t *Tree) GetVersionedAppend(key, dst []byte) ([]byte, page.EntryRevision, error) {
	val, ptr, flags, revision, appendedDirect, err := t.lookupLeafValueView(key, dst, true)
	if err != nil {
		return dst, revision, err
	}
	if appendedDirect {
		recordTreeGetAppendInline(len(val) - len(dst))
		return val, revision, nil
	}
	if flags&node.FlagTombstone != 0 {
		return dst, revision, ErrKeyNotFound
	}
	if flags&node.FlagPointer != 0 {
		out, err := t.appendPointerValueForKey(key, ptr, dst)
		return out, revision, err
	}
	if val == nil {
		recordTreeGetAppendInline(0)
		return dst, revision, nil
	}
	recordTreeGetAppendInline(len(val))
	return append(dst, val...), revision, nil
}

type getManyLeafProbe struct {
	key      []byte
	outIndex int
	next     int
}

type getManyLeafGroup struct {
	ref   page.ChildRef
	first int
	count int
}

type getManyLeafNodeLease struct {
	scratch *leafRefPageScratch
	lease   LeafLogPageViewLease
}

type getManyGroupSlot struct {
	epoch    uint32
	groupIdx int32
	ref      page.ChildRef
}

type getManyScratch struct {
	probes     []getManyLeafProbe
	groups     []getManyLeafGroup
	present    []bool
	groupSlots []getManyGroupSlot
	groupMask  uint64
	groupEpoch uint32
}

func childRefEqual(a, b page.ChildRef) bool {
	return a.Kind == b.Kind && a.Page == b.Page &&
		a.Log.Offset == b.Log.Offset &&
		a.Log.FileID == b.Log.FileID &&
		a.Log.RecordLengthHint == b.Log.RecordLengthHint &&
		a.Log.SubIndex == b.Log.SubIndex
}

func childRefHash(ref page.ChildRef) uint64 {
	h := ref.Page ^ ref.Log.Offset ^ (uint64(ref.Log.FileID) << 32) ^ (uint64(ref.Log.RecordLengthHint) << 16) ^ uint64(ref.Log.SubIndex) ^ (uint64(ref.Kind) << 56)
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	return h
}

func getManyGroupTableSize(keyCount int) int {
	// Keep load factor <= 50% (at least 2*keyCount slots, power of two, min 32).
	need := keyCount * 2
	if need < 32 {
		return 32
	}
	return 1 << uint(bits.Len(uint(need-1)))
}

func (s *getManyScratch) getOrAddGroup(ref page.ChildRef) int {
	slots := s.groupSlots
	mask := s.groupMask
	epoch := s.groupEpoch
	idx := childRefHash(ref) & mask
	for {
		slot := &slots[idx]
		if slot.epoch != epoch {
			groupIdx := len(s.groups)
			slot.epoch = epoch
			slot.groupIdx = int32(groupIdx)
			slot.ref = ref
			s.groups = append(s.groups, getManyLeafGroup{ref: ref, first: -1})
			return groupIdx
		}
		if childRefEqual(slot.ref, ref) {
			return int(slot.groupIdx)
		}
		idx = (idx + 1) & mask
	}
}

const getManyScratchMaxReuseKeys = 8192

var getManyScratchPool sync.Pool

func (l getManyLeafNodeLease) Release() {
	if l.lease != nil {
		l.lease.ReleaseLeafLogPageView()
	}
	if l.scratch != nil {
		putLeafRefPageScratch(l.scratch)
	}
}

func getGetManyScratch(keyCount int) *getManyScratch {
	scratch, _ := getManyScratchPool.Get().(*getManyScratch)
	if scratch == nil {
		scratch = &getManyScratch{}
	}
	if cap(scratch.probes) < keyCount || cap(scratch.probes) > getManyScratchMaxReuseKeys {
		scratch.probes = make([]getManyLeafProbe, 0, keyCount)
	} else {
		scratch.probes = scratch.probes[:0]
	}
	if cap(scratch.groups) < keyCount || cap(scratch.groups) > getManyScratchMaxReuseKeys {
		scratch.groups = make([]getManyLeafGroup, 0, keyCount)
	} else {
		scratch.groups = scratch.groups[:0]
	}
	if cap(scratch.present) < keyCount || cap(scratch.present) > getManyScratchMaxReuseKeys {
		scratch.present = make([]bool, keyCount)
	} else {
		scratch.present = scratch.present[:keyCount]
		clear(scratch.present)
	}
	tableSize := getManyGroupTableSize(keyCount)
	maxReuseSlots := getManyGroupTableSize(getManyScratchMaxReuseKeys)
	if len(scratch.groupSlots) < tableSize || len(scratch.groupSlots) > maxReuseSlots {
		scratch.groupSlots = make([]getManyGroupSlot, tableSize)
		scratch.groupMask = uint64(tableSize - 1)
		scratch.groupEpoch = 1
	} else {
		scratch.groupEpoch++
		if scratch.groupEpoch == 0 {
			clear(scratch.groupSlots)
			scratch.groupEpoch = 1
		}
	}
	return scratch
}

func putGetManyScratch(scratch *getManyScratch) {
	if scratch == nil {
		return
	}
	if len(scratch.probes) > 0 {
		clear(scratch.probes)
	}
	if cap(scratch.probes) > getManyScratchMaxReuseKeys || cap(scratch.groups) > getManyScratchMaxReuseKeys || cap(scratch.present) > getManyScratchMaxReuseKeys || len(scratch.groupSlots) > getManyGroupTableSize(getManyScratchMaxReuseKeys) {
		return
	}
	scratch.probes = scratch.probes[:0]
	scratch.groups = scratch.groups[:0]
	scratch.present = scratch.present[:0]
	getManyScratchPool.Put(scratch)
}

// GetManyAppend resolves keys into out using arena for returned safe-copy
// values. Missing keys leave nil entries in out. Present empty values use a
// shared zero-length, capacity-zero slice.
func (t *Tree) GetManyAppend(keys [][]byte, out [][]byte, arena []byte) ([]byte, error) {
	var statAnchor byte
	statShard := treeGetManyStatShard(&statAnchor)
	statShard.callsTotal.Add(1)
	if len(out) < len(keys) {
		return arena, fmt.Errorf("GetManyAppend: out len %d < keys len %d", len(out), len(keys))
	}
	if len(keys) == 0 {
		return arena, nil
	}
	if t == nil {
		return arena, errors.New("missing tree")
	}
	if len(keys) < getManyLeafGroupMinKeys {
		statShard.fallbackCallsTotal.Add(1)
		return t.getManyAppendFallbackFrom(keys, out, arena, 0, t.pager != nil && t.pager.VerifyOnRead())
	}
	verifyAlways := false
	if t.pager != nil {
		verifyAlways = t.pager.VerifyOnRead()
	}

	var (
		firstLeaf node.Node
		firstRef  page.ChildRef
		firstIdx  = -1
	)
	for i, key := range keys {
		ref, groupable, err := t.probeLeafForGetMany(key, verifyAlways, &firstLeaf)
		if err == ErrKeyNotFound {
			out[i] = nil
			continue
		}
		if err != nil {
			return arena, err
		}
		if !groupable {
			statShard.fallbackCallsTotal.Add(1)
			arena, err = t.appendLeafValueFromNode(&firstLeaf, key, out, i, arena)
			if err != nil {
				return arena, err
			}
			return t.getManyAppendFallbackFrom(keys, out, arena, i+1, verifyAlways)
		}
		firstRef = ref
		firstIdx = i
		break
	}
	if firstIdx < 0 {
		return arena, nil
	}

	scratch := getGetManyScratch(len(keys))
	defer putGetManyScratch(scratch)
	{
		groupIdx := scratch.getOrAddGroup(firstRef)
		probeIdx := len(scratch.probes)
		scratch.probes = append(scratch.probes, getManyLeafProbe{
			key:      keys[firstIdx],
			outIndex: firstIdx,
			next:     scratch.groups[groupIdx].first,
		})
		scratch.groups[groupIdx].first = probeIdx
		scratch.groups[groupIdx].count++
	}
	for i := firstIdx + 1; i < len(keys); i++ {
		key := keys[i]
		ref, groupable, err := t.findLeafRefForGetMany(key, verifyAlways)
		if err == ErrKeyNotFound {
			out[i] = nil
			continue
		}
		if err != nil {
			return arena, err
		}
		if !groupable {
			statShard.fallbackCallsTotal.Add(1)
			return t.getManyAppendFallbackFrom(keys, out, arena, firstIdx, verifyAlways)
		}

		groupIdx := scratch.getOrAddGroup(ref)
		probeIdx := len(scratch.probes)
		scratch.probes = append(scratch.probes, getManyLeafProbe{
			key:      key,
			outIndex: i,
			next:     scratch.groups[groupIdx].first,
		})
		scratch.groups[groupIdx].first = probeIdx
		scratch.groups[groupIdx].count++
	}
	if len(scratch.groups) == 0 {
		return arena, nil
	}

	statShard.groupedCallsTotal.Add(1)
	statShard.leafGroupsTotal.Add(uint64(len(scratch.groups)))
	statShard.leafGroupItemsTotal.Add(uint64(len(scratch.probes)))
	if saved := len(scratch.probes) - len(scratch.groups); saved > 0 {
		statShard.leafLoadsSavedTotal.Add(uint64(saved))
	}

	for i := range scratch.groups {
		g := &scratch.groups[i]
		var n node.Node
		lease, err := t.loadLeafNodeForGetMany(&n, g.ref, verifyAlways)
		if err != nil {
			lease.Release()
			return arena, err
		}
		for probeIdx := g.first; probeIdx >= 0; probeIdx = scratch.probes[probeIdx].next {
			probe := scratch.probes[probeIdx]
			var err error
			arena, err = t.appendLeafValueFromNode(&n, probe.key, out, probe.outIndex, arena)
			if err != nil {
				lease.Release()
				return arena, err
			}
		}
		lease.Release()
	}
	return arena, nil
}

// GetManyView resolves keys and calls fn once per input key with a read-only
// value view. The callback may be invoked in any order, but the index argument
// always identifies the input key. Value views are valid only until fn returns;
// callers must copy values they need after the callback. Missing or tombstoned
// keys are reported with found=false and value=nil.
func (t *Tree) GetManyView(keys [][]byte, fn GetManyViewFunc) error {
	var statAnchor byte
	statShard := treeGetManyStatShard(&statAnchor)
	statShard.callsTotal.Add(1)
	if fn == nil {
		return errors.New("GetManyView: nil callback")
	}
	if len(keys) == 0 {
		return nil
	}
	if t == nil {
		return errors.New("missing tree")
	}
	if len(keys) < getManyLeafGroupMinKeys {
		statShard.fallbackCallsTotal.Add(1)
		return t.getManyViewDirect(keys, fn)
	}
	verifyAlways := false
	if t.pager != nil {
		verifyAlways = t.pager.VerifyOnRead()
	}

	var (
		firstLeaf node.Node
		firstRef  page.ChildRef
		firstIdx  = -1
	)
	for i, key := range keys {
		ref, groupable, err := t.probeLeafForGetMany(key, verifyAlways, &firstLeaf)
		if err == ErrKeyNotFound {
			continue
		}
		if err != nil {
			return err
		}
		if !groupable {
			statShard.fallbackCallsTotal.Add(1)
			for j := 0; j < i; j++ {
				if err := fn(j, keys[j], nil, false); err != nil {
					return err
				}
			}
			var pointerScratch *leafRefPageScratch
			var leafValScratch []byte
			if err := t.visitLeafValueFromNode(&firstLeaf, key, i, fn, &pointerScratch); err != nil {
				if pointerScratch != nil {
					putLeafRefPageScratch(pointerScratch)
				}
				return err
			}
			for j := i + 1; j < len(keys); j++ {
				keyVerifyAlways := t.pager != nil && t.pager.VerifyOnRead()
				if err := t.visitPointView(keys[j], j, fn, keyVerifyAlways, &pointerScratch, &leafValScratch); err != nil {
					if pointerScratch != nil {
						putLeafRefPageScratch(pointerScratch)
					}
					return err
				}
			}
			if pointerScratch != nil {
				putLeafRefPageScratch(pointerScratch)
			}
			return nil
		}
		firstRef = ref
		firstIdx = i
		break
	}
	if firstIdx < 0 {
		for i, key := range keys {
			if err := fn(i, key, nil, false); err != nil {
				return err
			}
		}
		return nil
	}

	scratch := getGetManyScratch(len(keys))
	defer putGetManyScratch(scratch)
	{
		groupIdx := scratch.getOrAddGroup(firstRef)
		probeIdx := len(scratch.probes)
		scratch.probes = append(scratch.probes, getManyLeafProbe{
			key:      keys[firstIdx],
			outIndex: firstIdx,
			next:     scratch.groups[groupIdx].first,
		})
		scratch.groups[groupIdx].first = probeIdx
		scratch.groups[groupIdx].count++
		scratch.present[firstIdx] = true
	}
	for i := firstIdx + 1; i < len(keys); i++ {
		key := keys[i]
		ref, groupable, err := t.findLeafRefForGetMany(key, verifyAlways)
		if err == ErrKeyNotFound {
			continue
		}
		if err != nil {
			return err
		}
		if !groupable {
			statShard.fallbackCallsTotal.Add(1)
			for j := 0; j < firstIdx; j++ {
				if err := fn(j, keys[j], nil, false); err != nil {
					return err
				}
			}
			return t.getManyViewDirectFrom(keys, firstIdx, fn)
		}

		groupIdx := scratch.getOrAddGroup(ref)
		probeIdx := len(scratch.probes)
		scratch.probes = append(scratch.probes, getManyLeafProbe{
			key:      key,
			outIndex: i,
			next:     scratch.groups[groupIdx].first,
		})
		scratch.groups[groupIdx].first = probeIdx
		scratch.groups[groupIdx].count++
		scratch.present[i] = true
	}

	var pointerScratch *leafRefPageScratch
	defer func() { putLeafRefPageScratch(pointerScratch) }()

	if len(scratch.groups) > 0 {
		statShard.groupedCallsTotal.Add(1)
		statShard.leafGroupsTotal.Add(uint64(len(scratch.groups)))
		statShard.leafGroupItemsTotal.Add(uint64(len(scratch.probes)))
		if saved := len(scratch.probes) - len(scratch.groups); saved > 0 {
			statShard.leafLoadsSavedTotal.Add(uint64(saved))
		}

		for i := range scratch.groups {
			g := &scratch.groups[i]
			var n node.Node
			lease, err := t.loadLeafNodeForGetMany(&n, g.ref, verifyAlways)
			if err != nil {
				lease.Release()
				return err
			}
			for probeIdx := g.first; probeIdx >= 0; probeIdx = scratch.probes[probeIdx].next {
				probe := scratch.probes[probeIdx]
				if err := t.visitLeafValueFromNode(&n, probe.key, probe.outIndex, fn, &pointerScratch); err != nil {
					lease.Release()
					return err
				}
			}
			lease.Release()
		}
	}

	for i, key := range keys {
		if scratch.present[i] {
			continue
		}
		if err := fn(i, key, nil, false); err != nil {
			return err
		}
	}
	return nil
}

func (t *Tree) getManyViewDirect(keys [][]byte, fn GetManyViewFunc) error {
	return t.getManyViewDirectFrom(keys, 0, fn)
}

func (t *Tree) getManyViewDirectFrom(keys [][]byte, start int, fn GetManyViewFunc) error {
	var pointerScratch *leafRefPageScratch
	var leafValScratch []byte
	for i := start; i < len(keys); i++ {
		verifyAlways := t.pager != nil && t.pager.VerifyOnRead()
		if err := t.visitPointView(keys[i], i, fn, verifyAlways, &pointerScratch, &leafValScratch); err != nil {
			if pointerScratch != nil {
				putLeafRefPageScratch(pointerScratch)
			}
			return err
		}
	}
	if pointerScratch != nil {
		putLeafRefPageScratch(pointerScratch)
	}
	return nil
}

func (t *Tree) visitPointView(key []byte, outIndex int, fn GetManyViewFunc, verifyAlways bool, pointerScratch **leafRefPageScratch, leafValScratch *[]byte) error {
	if t.pointDefinitelyAbsent(key) {
		return fn(outIndex, key, nil, false)
	}
	currRef := page.PageChildRef(t.rootPageID)
	for depth := 0; depth < maxTraversalDepth; depth++ {
		if currRef.Kind == page.ChildRefLeafLog {
			var n node.Node
			lease, err := t.loadLeafNodeForGetMany(&n, currRef, verifyAlways)
			if err != nil {
				lease.Release()
				return err
			}
			idx, found, err := n.SearchLeaf(key)
			if err != nil {
				lease.Release()
				return err
			}
			if !found {
				lease.Release()
				return fn(outIndex, key, nil, false)
			}
			val, ptr, flags, err := n.GetLeafValueView(idx)
			if err != nil {
				lease.Release()
				return err
			}
			if flags&node.FlagTombstone != 0 {
				lease.Release()
				return fn(outIndex, key, nil, false)
			}
			if flags&node.FlagPointer != 0 {
				// Release the leaf-log cache lease before resolving value-log
				// pointers or invoking user callbacks.
				lease.Release()
				val, err = t.pointerValueViewForKey(key, ptr, pointerScratch)
				if err != nil {
					return err
				}
				if len(val) == 0 {
					val = treeGetManyEmptyValue
				}
				return fn(outIndex, key, val, true)
			}
			if len(val) == 0 {
				lease.Release()
				return fn(outIndex, key, treeGetManyEmptyValue, true)
			}
			// Copy inline leaf-log value into reusable scratch and release the
			// leaf-log cache lease before invoking fn so callbacks cannot
			// deadlock on nested cache reads or leak the lease on panic.
			buf := append((*leafValScratch)[:0], val...)
			lease.Release()
			err = fn(outIndex, key, buf, true)
			if cap(buf) <= 1<<20 {
				*leafValScratch = buf[:0]
			} else {
				*leafValScratch = nil
			}
			return err
		}
		if childID, hit, oob := t.lookupCachedInternalChild(currRef.Page, key, depth, verifyAlways); hit {
			if oob {
				return fn(outIndex, key, nil, false)
			}
			currRef = page.PageChildRef(childID)
			continue
		}
		var n node.Node
		if err := t.loadChildRefViewInto(&n, currRef, verifyAlways, false); err != nil {
			return err
		}
		switch n.Type() {
		case page.PageTypePrimaryDirectory:
			if depth != 0 {
				return node.ErrPrimaryDirectory
			}
			var err error
			var inline node.PrimaryDirectoryEntry
			currRef, inline, err = t.selectPrimaryOperand(n.Data(), key, nil, nil, false)
			if inline.InlineAbsence() {
				return fn(outIndex, key, nil, false)
			}
			if err != nil {
				return err
			}
			continue
		case page.PageTypeInternal:
			if depth == 0 {
				if low, high, ok, err := n.InternalFenceBounds(); err != nil {
					return err
				} else if ok {
					if len(low) > 0 && compareTreeKey(key, low) < 0 {
						return fn(outIndex, key, nil, false)
					}
					if len(high) > 0 && compareTreeKey(key, high) >= 0 {
						return fn(outIndex, key, nil, false)
					}
				}
			}
			if n.InternalLeafLogRefsEnabled() {
				childRef, _, err := n.SearchInternalChildRef(key)
				if err != nil {
					return err
				}
				currRef = childRef
			} else {
				if childID, ok := t.cacheInternalRouteAndSearch(currRef.Page, &n, key, verifyAlways); ok {
					currRef = page.PageChildRef(childID)
					continue
				}
				childID, _, err := n.SearchInternalChildID(key)
				if err != nil {
					return err
				}
				currRef = page.PageChildRef(childID)
			}
		case page.PageTypeLeaf:
			return t.visitLeafValueFromNode(&n, key, outIndex, fn, pointerScratch)
		default:
			return fmt.Errorf("invalid page type %d", n.Type())
		}
	}
	return errors.New("tree too deep")
}

func (t *Tree) getManyAppendFallbackFrom(keys [][]byte, out [][]byte, arena []byte, startIdx int, verifyAlways bool) ([]byte, error) {
	for i := startIdx; i < len(keys); i++ {
		var err error
		arena, err = t.appendPointValue(keys[i], out, i, arena, verifyAlways)
		if err != nil {
			return arena, err
		}
	}
	return arena, nil
}

func (t *Tree) appendPointValue(key []byte, out [][]byte, outIndex int, arena []byte, verifyAlways bool) ([]byte, error) {
	if t.pointDefinitelyAbsent(key) {
		out[outIndex] = nil
		return arena, nil
	}
	currRef := page.PageChildRef(t.rootPageID)
	for depth := 0; depth < maxTraversalDepth; depth++ {
		if currRef.Kind == page.ChildRefLeafLog {
			var n node.Node
			lease, err := t.loadLeafNodeForGetMany(&n, currRef, verifyAlways)
			if err != nil {
				lease.Release()
				return arena, err
			}
			arena, err = t.appendLeafValueFromNode(&n, key, out, outIndex, arena)
			lease.Release()
			return arena, err
		}
		if childID, hit, oob := t.lookupCachedInternalChild(currRef.Page, key, depth, verifyAlways); hit {
			if oob {
				out[outIndex] = nil
				return arena, nil
			}
			currRef = page.PageChildRef(childID)
			continue
		}
		var n node.Node
		if err := t.loadChildRefViewInto(&n, currRef, verifyAlways, false); err != nil {
			return arena, err
		}
		switch n.Type() {
		case page.PageTypePrimaryDirectory:
			if depth != 0 {
				return arena, node.ErrPrimaryDirectory
			}
			var err error
			var inline node.PrimaryDirectoryEntry
			currRef, inline, err = t.selectPrimaryOperand(n.Data(), key, nil, nil, false)
			if inline.InlineAbsence() {
				out[outIndex] = nil
				return arena, nil
			}
			if err != nil {
				return arena, err
			}
			continue
		case page.PageTypeInternal:
			if depth == 0 {
				if low, high, ok, err := n.InternalFenceBounds(); err != nil {
					return arena, err
				} else if ok {
					if len(low) > 0 && compareTreeKey(key, low) < 0 {
						out[outIndex] = nil
						return arena, nil
					}
					if len(high) > 0 && compareTreeKey(key, high) >= 0 {
						out[outIndex] = nil
						return arena, nil
					}
				}
			}
			if n.InternalLeafLogRefsEnabled() {
				childRef, _, err := n.SearchInternalChildRef(key)
				if err != nil {
					return arena, err
				}
				currRef = childRef
			} else {
				if childID, ok := t.cacheInternalRouteAndSearch(currRef.Page, &n, key, verifyAlways); ok {
					currRef = page.PageChildRef(childID)
					continue
				}
				childID, _, err := n.SearchInternalChildID(key)
				if err != nil {
					return arena, err
				}
				currRef = page.PageChildRef(childID)
			}
		case page.PageTypeLeaf:
			return t.appendLeafValueFromNode(&n, key, out, outIndex, arena)
		default:
			return arena, fmt.Errorf("invalid page type %d", n.Type())
		}
	}
	return arena, errors.New("tree too deep")
}

func (t *Tree) findLeafRefForGetMany(key []byte, verifyAlways bool) (page.ChildRef, bool, error) {
	return t.probeLeafForGetMany(key, verifyAlways, nil)
}

func (t *Tree) probeLeafForGetMany(key []byte, verifyAlways bool, dst *node.Node) (page.ChildRef, bool, error) {
	if t == nil {
		return page.ChildRef{}, false, errors.New("missing tree")
	}
	if t.pointDefinitelyAbsent(key) {
		return page.ChildRef{}, false, ErrKeyNotFound
	}
	currRef := page.PageChildRef(t.rootPageID)
	for depth := 0; depth < maxTraversalDepth; depth++ {
		if currRef.Kind == page.ChildRefLeafLog {
			return currRef, true, nil
		}
		if childID, hit, oob := t.lookupCachedInternalChild(currRef.Page, key, depth, verifyAlways); hit {
			if oob {
				return page.ChildRef{}, false, ErrKeyNotFound
			}
			currRef = page.PageChildRef(childID)
			continue
		}
		var n node.Node
		if err := t.loadChildRefViewInto(&n, currRef, verifyAlways, false); err != nil {
			return page.ChildRef{}, false, err
		}
		switch n.Type() {
		case page.PageTypePrimaryDirectory:
			if depth != 0 {
				return page.ChildRef{}, false, node.ErrPrimaryDirectory
			}
			var err error
			var inline node.PrimaryDirectoryEntry
			currRef, inline, err = t.selectPrimaryOperand(n.Data(), key, nil, nil, false)
			if inline.InlineAbsence() {
				return page.ChildRef{}, false, ErrKeyNotFound
			}
			if err != nil {
				return page.ChildRef{}, false, err
			}
			continue
		case page.PageTypeInternal:
			if depth == 0 {
				if low, high, ok, err := n.InternalFenceBounds(); err != nil {
					return page.ChildRef{}, false, err
				} else if ok {
					if len(low) > 0 && compareTreeKey(key, low) < 0 {
						return page.ChildRef{}, false, ErrKeyNotFound
					}
					if len(high) > 0 && compareTreeKey(key, high) >= 0 {
						return page.ChildRef{}, false, ErrKeyNotFound
					}
				}
			}
			if n.InternalLeafLogRefsEnabled() {
				childRef, _, err := n.SearchInternalChildRef(key)
				if err != nil {
					return page.ChildRef{}, false, err
				}
				currRef = childRef
			} else {
				if childID, ok := t.cacheInternalRouteAndSearch(currRef.Page, &n, key, verifyAlways); ok {
					currRef = page.PageChildRef(childID)
					continue
				}
				childID, _, err := n.SearchInternalChildID(key)
				if err != nil {
					return page.ChildRef{}, false, err
				}
				currRef = page.PageChildRef(childID)
			}
		case page.PageTypeLeaf:
			if dst != nil {
				*dst = n
			}
			return currRef, false, nil
		default:
			return page.ChildRef{}, false, fmt.Errorf("invalid page type %d", n.Type())
		}
	}
	return page.ChildRef{}, false, errors.New("tree too deep")
}

func (t *Tree) loadLeafNodeForGetMany(dst *node.Node, ref page.ChildRef, verifyAlways bool) (getManyLeafNodeLease, error) {
	var lease getManyLeafNodeLease
	if ref.Kind != page.ChildRefLeafLog {
		if err := t.loadChildRefViewInto(dst, ref, verifyAlways, false); err != nil {
			return lease, err
		}
		if dst.Type() != page.PageTypeLeaf {
			return lease, fmt.Errorf("invalid page type %d", dst.Type())
		}
		return lease, nil
	}
	if t.vlogReader == nil {
		return lease, errors.New("missing value-log reader")
	}

	ptr := ref.Log
	var (
		data        []byte
		state       LeafLogPageReadState
		leafScratch *leafRefPageScratch
		leafLease   LeafLogPageViewLease
	)
	if t.leafLogViewState != nil {
		var ok bool
		var err error
		data, leafLease, ok, state, err = t.leafLogViewState.ReadLeafLogPageUnsafeViewWithState(ptr)
		if err != nil {
			return lease, err
		}
		if ok {
			lease.lease = leafLease
			verifiedNow, err := validateLeafLogNodeIntoWithState(dst, data, ptr, t.shouldVerifyLeafRefChecksum(), false, state)
			if err != nil {
				lease.Release()
				return getManyLeafNodeLease{}, err
			}
			if verifiedNow && state.RecordChecksumVerified && state.CacheEntryPresent {
				if marker, ok := leafLease.(LeafLogPageViewChecksumMarker); ok {
					marker.MarkLeafLogPageViewChecksumVerified()
				}
			}
			return lease, nil
		}
	} else if t.leafLogView != nil {
		var ok bool
		var err error
		data, leafLease, ok, err = t.leafLogView.ReadLeafLogPageUnsafeView(ptr)
		if err != nil {
			return lease, err
		}
		if ok {
			lease.lease = leafLease
			if err := validateLeafLogNodeInto(dst, data, ptr, t.shouldVerifyLeafRefChecksum(), false); err != nil {
				lease.Release()
				return getManyLeafNodeLease{}, err
			}
			return lease, nil
		}
	}

	leafScratch = getLeafRefPageScratch()
	var usedScratch bool
	if t.leafLogToState != nil {
		var err error
		data, usedScratch, state, err = t.leafLogToState.ReadLeafLogPageUnsafeToWithState(ptr, leafScratch.buf)
		if err != nil {
			putLeafRefPageScratch(leafScratch)
			return lease, err
		}
	} else if t.leafLogToReader != nil {
		var err error
		data, usedScratch, err = t.leafLogToReader.ReadLeafLogPageUnsafeTo(ptr, leafScratch.buf)
		if err != nil {
			putLeafRefPageScratch(leafScratch)
			return lease, err
		}
	} else if t.vlogToReader != nil {
		var err error
		data, usedScratch, err = t.vlogToReader.ReadUnsafeTo(ptr.ValuePtr(), leafScratch.buf)
		if err != nil {
			putLeafRefPageScratch(leafScratch)
			return lease, err
		}
	} else if t.vlogAppender != nil {
		var err error
		data, err = t.vlogAppender.ReadUnsafeAppend(ptr.ValuePtr(), leafScratch.buf[:0])
		if err != nil {
			putLeafRefPageScratch(leafScratch)
			return lease, err
		}
		usedScratch = true
	} else {
		putLeafRefPageScratch(leafScratch)
		leafScratch = nil
		var err error
		data, err = t.vlogReader.ReadUnsafe(ptr.ValuePtr())
		if err != nil {
			return lease, err
		}
	}
	if leafScratch != nil {
		if usedScratch {
			lease.scratch = leafScratch
		} else {
			putLeafRefPageScratch(leafScratch)
			leafScratch = nil
		}
	}
	verifiedNow, err := validateLeafLogNodeIntoWithState(dst, data, ptr, t.shouldVerifyLeafRefChecksum(), false, state)
	if err != nil {
		lease.Release()
		return getManyLeafNodeLease{}, err
	}
	if verifiedNow && state.RecordChecksumVerified && state.CacheEntryPresent {
		t.markLeafLogPageChecksumVerified(ptr)
	}
	return lease, nil
}

func (t *Tree) pointerValueViewForKey(key []byte, ptr page.ValuePtr, scratch **leafRefPageScratch) ([]byte, error) {
	if t.vlogKeyAppender != nil || (t.vlogKeyReader == nil && t.vlogAppender != nil) {
		if *scratch == nil {
			*scratch = getLeafRefPageScratch()
		}
		// This destination is separate from the active leaf page. Never retain
		// the returned view: oversized output stays temporary and the pool keeps
		// only its original page-sized backing, reused after each callback.
		dst := (*scratch).buf[:0]
		if t.vlogKeyAppender != nil {
			return t.vlogKeyAppender.ReadUnsafeAppendForKey(ptr, key, dst)
		}
		return t.vlogAppender.ReadUnsafeAppend(ptr, dst)
	}
	if t.vlogKeyReader != nil {
		return t.vlogKeyReader.ReadUnsafeForKey(ptr, key)
	}
	if t.vlogReader == nil {
		return nil, errors.New("missing value-log reader")
	}
	return t.vlogReader.ReadUnsafe(ptr)
}

func (t *Tree) visitLeafValueFromNode(n *node.Node, key []byte, outIndex int, fn GetManyViewFunc, pointerScratch **leafRefPageScratch) error {
	idx, found, err := n.SearchLeaf(key)
	if err != nil {
		return err
	}
	if !found {
		return fn(outIndex, key, nil, false)
	}
	val, ptr, flags, err := n.GetLeafValueView(idx)
	if err != nil {
		return err
	}
	if flags&node.FlagTombstone != 0 {
		return fn(outIndex, key, nil, false)
	}
	if flags&node.FlagPointer != 0 {
		val, err = t.pointerValueViewForKey(key, ptr, pointerScratch)
		if err != nil {
			return err
		}
		if len(val) == 0 {
			val = treeGetManyEmptyValue
		}
		return fn(outIndex, key, val, true)
	}
	if val == nil {
		val = treeGetManyEmptyValue
	}
	return fn(outIndex, key, val, true)
}

func (t *Tree) appendLeafValueFromNode(n *node.Node, key []byte, out [][]byte, outIndex int, arena []byte) ([]byte, error) {
	idx, found, err := n.SearchLeaf(key)
	if err != nil {
		return arena, err
	}
	if !found {
		out[outIndex] = nil
		return arena, nil
	}
	val, ptr, flags, err := n.GetLeafValueView(idx)
	if err != nil {
		return arena, err
	}
	if flags&node.FlagTombstone != 0 {
		out[outIndex] = nil
		return arena, nil
	}
	start := len(arena)
	if flags&node.FlagPointer != 0 {
		arena, err = t.appendPointerValueForKey(key, ptr, arena)
		if err != nil {
			return arena, err
		}
	} else if val != nil {
		recordTreeGetAppendInline(len(val))
		arena = append(arena, val...)
	} else {
		recordTreeGetAppendInline(0)
	}
	if len(arena) == start {
		out[outIndex] = treeGetManyEmptyValue
		return arena, nil
	}
	out[outIndex] = arena[start:len(arena):len(arena)]
	return arena, nil
}

// Get returns the value for key.
//
// When the stored value is non-empty, Get returns an owned, mutable copy of
// that value.
//
// If the key is missing or tombstoned, Get returns ErrKeyNotFound. When the
// stored value is zero-length but the key is present, Get returns a non-nil
// zero-length slice.
func (t *Tree) Get(key []byte) ([]byte, error) {
	out, err := t.GetAppend(key, nil)
	if err != nil {
		return nil, err
	}
	if len(out) == 0 {
		return []byte{}, nil
	}
	// GetAppend(key, nil) usually returns an exact-sized owned slice. Only copy
	// when extra capacity would otherwise retain oversized backing arrays.
	if cap(out) == len(out) {
		return out, nil
	}
	owned := make([]byte, len(out))
	copy(owned, out)
	return owned, nil
}

func (t *Tree) Has(key []byte) (bool, error) {
	entry, err := t.GetEntry(key)
	if err == ErrKeyNotFound {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return entry.Flags&node.FlagTombstone == 0, nil
}

func (t *Tree) HasMany(keys [][]byte) ([]bool, error) {
	out := make([]bool, len(keys))
	for i, key := range keys {
		ok, err := t.Has(key)
		if err != nil {
			return nil, err
		}
		out[i] = ok
	}
	return out, nil
}

func (t *Tree) HasAnySorted(keys [][]byte) (bool, error) {
	ok, _, err := t.HasAnySortedWithStats(keys)
	return ok, err
}

func (t *Tree) HasAnySortedWithStats(keys [][]byte) (bool, ProbeFallbackStats, error) {
	var stats ProbeFallbackStats
	if len(keys) == 0 {
		return false, stats, nil
	}
	for i := 1; i < len(keys); i++ {
		if compareTreeKey(keys[i-1], keys[i]) > 0 {
			return false, stats, errors.New("HasAnySorted: keys must be sorted in ascending compareTreeKey order (8-byte keys are compared as big-endian uint64)")
		}
	}

	scanLimit := len(keys) * 4
	if scanLimit < 1024 {
		scanLimit = 1024
	}

	it := t.IteratorWithOptions(keys[0], nil, IteratorOptions{Mode: IteratorModeKeysOnly})
	defer func() { _ = it.Close() }()
	targetIdx := 0
	scanned := 0
	limitExceeded := false
	for targetIdx < len(keys) {
		if !it.Valid() {
			if err := it.Error(); err != nil {
				return false, stats, err
			}
			return false, stats, nil
		}
		curr := it.UnsafeKey()
		switch cmp := compareTreeKey(curr, keys[targetIdx]); {
		case cmp == 0:
			if !it.IsDeleted() {
				return true, stats, it.Error()
			}
			target := keys[targetIdx]
			for targetIdx < len(keys) && compareTreeKey(keys[targetIdx], target) == 0 {
				targetIdx++
			}
			it.Next()
		case cmp < 0:
			scanned++
			if scanned > scanLimit {
				limitExceeded = true
				goto fallback
			}
			it.Next()
		default:
			for targetIdx < len(keys) && compareTreeKey(keys[targetIdx], curr) < 0 {
				targetIdx++
			}
		}
	}

fallback:
	if err := it.Error(); err != nil {
		return false, stats, err
	}
	if !limitExceeded {
		return false, stats, nil
	}
	stats.FallbackCalls = 1
	for targetIdx < len(keys) {
		target := keys[targetIdx]
		stats.FallbackItems++
		ok, err := t.Has(target)
		if err != nil {
			return false, stats, err
		}
		if ok {
			return true, stats, nil
		}
		targetIdx++
		for targetIdx < len(keys) && compareTreeKey(keys[targetIdx], target) == 0 {
			targetIdx++
		}
	}
	return false, stats, nil
}

func (t *Tree) HasPrefixes(prefixes [][]byte) ([]bool, error) {
	out, _, err := t.HasPrefixesWithStats(prefixes)
	return out, err
}

func (t *Tree) HasPrefixesWithStats(prefixes [][]byte) ([]bool, ProbeFallbackStats, error) {
	var stats ProbeFallbackStats
	out := make([]bool, len(prefixes))
	if len(prefixes) == 0 {
		return out, stats, nil
	}
	if len(prefixes) == 1 {
		found, err := t.hasPrefix(prefixes[0])
		if err != nil {
			return nil, stats, err
		}
		out[0] = found
		return out, stats, nil
	}

	sorted := true
	for i := 1; i < len(prefixes); i++ {
		if compareTreeKey(prefixes[i-1], prefixes[i]) > 0 {
			sorted = false
			break
		}
	}
	if sorted {
		it := t.IteratorWithOptions(prefixes[0], nil, IteratorOptions{Mode: IteratorModeKeysOnly})
		defer func() { _ = it.Close() }()
		for start := 0; start < len(prefixes); {
			prefix := prefixes[start]
			end := start + 1
			for end < len(prefixes) && bytes.Equal(prefixes[end], prefix) {
				end++
			}
			if !it.Valid() {
				if err := it.Error(); err != nil {
					return nil, stats, err
				}
				return out, stats, nil
			}
			if compareTreeKey(it.UnsafeKey(), prefix) < 0 {
				it.Seek(prefix)
			}
			found := false
			for {
				if !it.Valid() {
					if err := it.Error(); err != nil {
						return nil, stats, err
					}
					return out, stats, nil
				}
				curr := it.UnsafeKey()
				if compareTreeKey(curr, prefix) < 0 {
					it.Seek(prefix)
					continue
				}
				if !bytes.HasPrefix(curr, prefix) {
					break
				}
				if !it.IsDeleted() {
					found = true
					break
				}
				it.Next()
			}
			if found {
				for i := start; i < end; i++ {
					out[i] = true
				}
			}
			start = end
		}
		if err := it.Error(); err != nil {
			return nil, stats, err
		}
		return out, stats, nil
	}

	type prefixProbeRef struct {
		prefix []byte
		idx    int
	}
	refs := make([]prefixProbeRef, len(prefixes))
	for i, prefix := range prefixes {
		refs[i] = prefixProbeRef{prefix: prefix, idx: i}
	}
	sort.Slice(refs, func(i, j int) bool {
		return compareTreeKey(refs[i].prefix, refs[j].prefix) < 0
	})

	it := t.IteratorWithOptions(refs[0].prefix, nil, IteratorOptions{Mode: IteratorModeKeysOnly})
	defer func() { _ = it.Close() }()
	for start := 0; start < len(refs); {
		prefix := refs[start].prefix
		end := start + 1
		for end < len(refs) && bytes.Equal(refs[end].prefix, prefix) {
			end++
		}

		if !it.Valid() {
			if err := it.Error(); err != nil {
				return nil, stats, err
			}
			return out, stats, nil
		}
		if compareTreeKey(it.UnsafeKey(), prefix) < 0 {
			it.Seek(prefix)
		}
		found := false
		for {
			if !it.Valid() {
				if err := it.Error(); err != nil {
					return nil, stats, err
				}
				return out, stats, nil
			}
			curr := it.UnsafeKey()
			if compareTreeKey(curr, prefix) < 0 {
				it.Seek(prefix)
				continue
			}
			if !bytes.HasPrefix(curr, prefix) {
				break
			}
			if !it.IsDeleted() {
				found = true
				break
			}
			it.Next()
		}
		if found {
			for _, ref := range refs[start:end] {
				out[ref.idx] = true
			}
		}
		start = end
	}
	if err := it.Error(); err != nil {
		return nil, stats, err
	}
	return out, stats, nil
}

func (t *Tree) hasPrefix(prefix []byte) (bool, error) {
	it := t.IteratorWithOptions(prefix, nil, IteratorOptions{Mode: IteratorModeKeysOnly})
	defer func() { _ = it.Close() }()
	for {
		if !it.Valid() {
			if err := it.Error(); err != nil {
				return false, err
			}
			return false, nil
		}
		curr := it.UnsafeKey()
		if compareTreeKey(curr, prefix) < 0 {
			it.Seek(prefix)
			continue
		}
		if !bytes.HasPrefix(curr, prefix) {
			return false, it.Error()
		}
		if !it.IsDeleted() {
			return true, it.Error()
		}
		it.Next()
	}
}
