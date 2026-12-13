package caching

import (
	"errors"
	"fmt"
	"sync"
	"unsafe"

	backenddb "github.com/snissn/gomap/TreeDB/db"

	"github.com/snissn/gomap/TreeDB/internal/dictdb"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
	"github.com/snissn/gomap/TreeDB/internal/valuelog"
	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/page"
	"github.com/snissn/gomap/TreeDB/tree"
)

type cowReadAllocation struct {
	lease *memtable.COWExternalLease
	next  *cowReadAllocation
}

// Per-call borrowed capability only; codec storage retains neither provider
// nor cache through this descriptor. Definitions have independent owned bytes.
type cowCacheDictionaryRead struct {
	provider cowDictionaryReadProvider
	cache    *cowCache
}

type cowReadDecoder interface {
	Decode(valuelog.FrameHeader, []byte, []byte) ([]byte, error)
	Close()
}

type cowReadCodec struct {
	id         uint64
	codec      valuelog.BlockCodec
	decoder    cowReadDecoder
	decode     valuelog.COWDecodeFunc
	definition *dictdb.DictionaryReadDefinition // nil when borrowed from the cut
	input, raw []byte
	lease      *memtable.COWExternalLease
	charge     uint64
}
type cowPointScratch struct {
	lease     *memtable.COWExternalLease
	leafGen   uint64
	key, leaf [page.PageSize]byte
	successor tree.OwnedSuccessorScratch
}

type cowReadWorkspace struct {
	snapshot        *Snapshot
	basis           *backenddb.Snapshot // borrowed from the original basis owner, never retained here
	budget          *memtable.COWBudget
	limits          valuelog.COWReadLimits
	lease           *memtable.COWExternalLease
	allocations     *cowReadAllocation
	codecs          []*cowReadCodec
	inlineCodecs    [1]*cowReadCodec
	parkedCodec     *cowReadCodec
	input, output   []byte
	point           *cowPointScratch
	projection      tree.OwnedPointerProjectionWorkspace
	projectionLease *memtable.COWExternalLease
	poolable        bool
}

// Cut-local workspaces are serialized by cowReadMu. Their fixed traversal and
// small native block decoders are independent of other retained readers.
// Generic codecs use the original cache's physicalMu when their definition can
// be retained independently. Borrowed results remain in this read owner's bytes.
func (s *Snapshot) cowWorkspaceLocked() (*cowReadWorkspace, error) {
	if s.cowReader != nil {
		return s.cowReader, nil
	}
	w, err := newCOWReadWorkspace(s)
	if err == nil {
		s.cowReader = w
	}
	return w, err
}

func newCOWReadWorkspace(s *Snapshot) (*cowReadWorkspace, error) {
	if idle, leases := s.cowCache.budget.TakeIdleReadScratch3(); idle != nil {
		w := idle.(*cowReadWorkspace)
		w.lease = leases[0]
		if w.point != nil {
			w.point.lease = leases[1]
		}
		if c := w.parkedCodec; c != nil {
			w.parkedCodec = nil
			c.lease = leases[2]
			w.inlineCodecs[0] = c
			w.codecs = w.inlineCodecs[:1:len(w.inlineCodecs)]
		}
		w.snapshot = s
		w.poolable = false
		w.limits = s.cowCache.readLimits()
		return w, nil
	}
	w, err := admitCOWReadWorkspace(s.cowCache.budget, s.cowCache.readLimits())
	if err == nil {
		w.snapshot = s
	}
	return w, err
}

func admitCOWReadWorkspace(budget *memtable.COWBudget, limits valuelog.COWReadLimits) (*cowReadWorkspace, error) {
	bytes := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(cowReadWorkspace{}))) +
		cowReadWorkspaceInspectionCharge()
	lease, err := budget.AcquireExternal(bytes)
	if err != nil {
		return nil, err
	}
	w := &cowReadWorkspace{budget: budget, limits: limits, lease: lease}
	return w, nil
}

// Standalone workspaces and physical iterator owners both reserve this whole
// envelope before any inspector can run. Embedded storage itself is covered
// by the iterator's actual composite allocation size, never charged twice.
func cowReadWorkspaceInspectionCharge() uint64 {
	bytes := memtable.COWAllocationCharge(4 * uint64(unsafe.Sizeof(uintptr(0))))
	// Inspection precedes record/decoder growth. Reserve its peak heap metadata
	// first; the read owner serializes reuse and Close ends its lifetime.
	for _, size := range valuelog.COWInspectionMetadataAllocationSizes() {
		bytes += memtable.COWAllocationCharge(size)
	}
	return bytes
}

// physicalWorkspaceLocked requires physicalMu. Only the original cache owns
// this admitted scratch; snapshot/basis remain nil even across physical handoffs.
func (c *cowCache) physicalWorkspaceLocked(limits valuelog.COWReadLimits) (*cowReadWorkspace, error) {
	return c.physicalWorkspaceSlotLocked(&c.physicalReader, limits)
}

// Only the winner of an original cache refund gate calls this, after its last
// cut has withdrawn and before refunding the containing cache allocation.
func (c *cowCache) closePhysicalReader() {
	c.physicalMu.Lock()
	reader := c.physicalReader
	c.physicalReader = nil
	if reader != nil {
		reader.close()
		reader = nil
	}
	c.physicalMu.Unlock()
	for i := range c.physicalSlots {
		slot := &c.physicalSlots[i]
		slot.mu.Lock()
		reader = slot.reader
		slot.reader = nil
		if reader != nil {
			reader.close()
			reader = nil
		}
		slot.mu.Unlock()
	}
}

func releaseIdleGenericCodecsLocked(shared *cowReadWorkspace) bool {
	if shared == nil {
		return false
	}
	released := false
	for i, codec := range shared.codecs {
		if codec != nil && !codec.reusableIdleBlockCodec() {
			shared.codecs[i] = nil
			codec.close()
			released = true
		}
	}
	return released
}

// Only cache-owned generic decoder scratch is disposable. Independent per-lane
// TryLock sweeps exclude every active borrower without introducing a wait under
// a captured reader's locks or letting a busy lane prevent reclaiming idle
// codecs on the remaining lanes. Definitions and decoded outputs are detached
// before their original refund.
func (c *cowCache) tryReleaseIdleGenericReadScratch() bool {
	if c == nil {
		return false
	}
	released := false
	if c.physicalMu.TryLock() {
		if releaseIdleGenericCodecsLocked(c.physicalReader) {
			released = true
		}
		c.physicalMu.Unlock()
	}
	for i := range c.physicalSlots {
		slot := &c.physicalSlots[i]
		if slot.mu.TryLock() {
			if releaseIdleGenericCodecsLocked(slot.reader) {
				released = true
			}
			slot.mu.Unlock()
		}
	}
	return released
}

// Point traversal needs page scratch; a winning cached pointer does not.
func (w *cowReadWorkspace) pointScratch() (*cowPointScratch, error) {
	if w.point == nil {
		lease, err := w.budget.AcquireExternal(memtable.COWAllocationCharge(uint64(unsafe.Sizeof(cowPointScratch{}))))
		if err != nil {
			return nil, err
		}
		w.point = &cowPointScratch{lease: lease}
	}
	return w.point, nil
}

// Codec arrays grow only for actual dependencies. All discarded arrays stay
// charged through read-owner close, matching the existing buffer growth rule.
func (w *cowReadWorkspace) addCodecSlot() (int, error) {
	limit := w.budget.Limits().MaxResources
	if len(w.codecs) >= limit {
		return 0, memtable.ErrCOWCapacity
	}
	if len(w.codecs) == cap(w.codecs) {
		capacity := min(max(1, 2*cap(w.codecs)), limit)
		bytes := memtable.COWAllocationCharge(uint64(capacity)*uint64(unsafe.Sizeof((*cowReadCodec)(nil)))) + memtable.COWAllocationCharge(uint64(unsafe.Sizeof(cowReadAllocation{})))
		lease, err := w.budget.AcquireExternal(bytes)
		if err != nil {
			return 0, err
		}
		codecs := make([]*cowReadCodec, len(w.codecs), capacity)
		copy(codecs, w.codecs)
		w.codecs = codecs
		w.allocations = &cowReadAllocation{lease: lease, next: w.allocations}
	}
	slot := len(w.codecs)
	w.codecs = append(w.codecs, nil)
	return slot, nil
}

func cowReadCapacity(n uint64) uint64 {
	capacity := uint64(1024)
	for capacity < n {
		capacity *= 2
	}
	return capacity
}

func (w *cowReadWorkspace) grow(input, output uint64) error {
	in, out := uint64(cap(w.input)), uint64(cap(w.output))
	if input <= in && output <= out {
		return nil
	}
	bytes := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(cowReadAllocation{})))
	if input > in {
		in = cowReadCapacity(input)
		bytes += memtable.COWAllocationCharge(in)
	}
	if output > out {
		out = cowReadCapacity(output)
		bytes += memtable.COWAllocationCharge(out)
	}
	lease, err := w.budget.AcquireExternal(bytes)
	if err != nil {
		return err
	}
	w.allocations = &cowReadAllocation{lease: lease, next: w.allocations}
	if input > uint64(cap(w.input)) {
		w.input = make([]byte, in)
	}
	if output > uint64(cap(w.output)) {
		w.output = make([]byte, out)
	}
	// Superseded capacities remain conservatively charged to this read owner;
	// geometric growth makes the cumulative envelope finite and explicit.
	return nil
}

func (w *cowReadWorkspace) file(ptr page.ValuePtr) (*valuelog.File, error) {
	if w.basis != nil {
		f, _, err := w.basis.PinnedValueLogSegment(ptr.FileID)
		return f, err
	}
	if w.snapshot == nil {
		return nil, valuelog.ErrCOWReadUnsupported
	}
	cut := w.snapshot.cowCut
	id := memtable.COWResourceID{Kind: cowResourceValueLogFile, ID: uint64(ptr.FileID)}
	for i := range cut.shards {
		if r := cut.shards[i].resources.get(id); r != nil {
			f := r.set.Files[ptr.FileID]
			if f != nil {
				return f, nil
			}
		}
	}
	for i := len(cut.frozen) - 1; i >= 0; i-- {
		if r := cut.frozen[i].resources.get(id); r != nil {
			f := r.set.Files[ptr.FileID]
			if f != nil {
				return f, nil
			}
		}
	}
	f, _, err := cut.basis.snapshot.PinnedValueLogSegment(ptr.FileID)
	return f, err
}

func (w *cowReadWorkspace) definition(id uint64) ([]byte, *dictdb.DictionaryReadDefinition, error) {
	if w.snapshot == nil {
		return nil, nil, valuelog.ErrCOWReadUnsupported
	}
	cut := w.snapshot.cowCut
	resourceID := memtable.COWResourceID{Kind: cowResourceDictionary, ID: id}
	for i := range cut.shards {
		if r := cut.shards[i].resources.get(resourceID); r != nil {
			return r.definition.Bytes, nil, nil
		}
	}
	for i := len(cut.frozen) - 1; i >= 0; i-- {
		if r := cut.frozen[i].resources.get(resourceID); r != nil {
			return r.definition.Bytes, nil, nil
		}
	}
	provider, ok := w.snapshot.db.dictStore.(cowDictionaryReadProvider)
	if !ok {
		return nil, nil, ErrCOWUnsupported
	}
	owner, err := provider.PrepareDictionaryReadDefinition(id, w.limits, w.budget.Limits().MaxResources, w.snapshot.cowCache.admitDictionaryRead)
	if err != nil {
		owner.Close()
		return nil, nil, err
	}
	owner.ReleaseCapture() // read route holds no writer/admission/cut locks
	return owner.Bytes, owner, nil
}

func (w *cowReadWorkspace) codec(shape valuelog.COWRecordShape) (*cowReadCodec, error) {
	return w.codecWithDictionary(shape, nil)
}

func (w *cowReadWorkspace) codecWithDictionary(shape valuelog.COWRecordShape, independent *cowCacheDictionaryRead) (*cowReadCodec, error) {
	// The cache physical mutex excludes every borrower of this workspace.
	// A generic decoder has a large admitted envelope: keep only the current
	// producer here, retiring incompatible idle storage before new admission.
	// Cut-local borrowed readers retain their original independent lifetimes.
	blockOnly := shape.DictID == 0 && isStatelessBlockCodec(shape.Codec)
	if !blockOnly && w.snapshot == nil && w.basis == nil {
		for i, c := range w.codecs {
			if c != nil && !(c.id == 0 && isStatelessBlockCodec(c.codec)) && (c.id != shape.DictID || c.codec != shape.Codec) {
				w.codecs[i] = nil
				c.close()
			}
		}
	}
	var slot int = -1
	for i, c := range w.codecs {
		if c == nil {
			if slot < 0 {
				slot = i
			}
			continue
		}
		if c.id == shape.DictID && c.codec == shape.Codec {
			if bounded, ok := c.decoder.(*valuelog.COWBoundedDecoder); ok && bounded.Closed() {
				slot = i
				break
			}
			if c.definition != nil && uint64(len(c.definition.Bytes)) > w.limits.MaxValueBytes {
				return nil, dictdb.ErrReadDefinitionCapacity
			}
			if uint64(cap(c.input)) >= shape.PayloadBytes() && uint64(cap(c.raw)) >= shape.RawBytes {
				return c, nil
			}
			slot = i
			break
		}
	}
	if slot < 0 {
		var err error
		slot, err = w.addCodecSlot()
		if err != nil {
			return nil, err
		}
	}
	input, raw := cowReadCapacity(shape.PayloadBytes()), cowReadCapacity(shape.RawBytes)
	if old := w.codecs[slot]; old != nil {
		// The original read mutex excludes decoder/output borrowers. Keep both
		// dimensions monotone, but retire scratch before replacement admission:
		// two whole decoder envelopes need not fit the original finite budget.
		input, raw = max(input, uint64(cap(old.input))), max(raw, uint64(cap(old.raw)))
		w.codecs[slot] = nil
		old.close()
	}
	// Refusal leaves the slot empty; the original cut/definition authority
	// remains intact and a later read can retry normal admission.
	var definition []byte
	var owner *dictdb.DictionaryReadDefinition
	var err error
	if shape.DictID != 0 {
		if independent != nil {
			// Shared physical scratch must own its definition independently. Never
			// install a borrowed cut's bytes into a decoder that outlives that cut.
			owner, err = independent.provider.PrepareDictionaryReadDefinition(shape.DictID, w.limits, w.budget.Limits().MaxResources, independent.cache.admitDictionaryRead)
			if errors.Is(err, memtable.ErrCOWCapacity) && independent.cache != nil && independent.cache.tryReleaseIdleGenericReadScratch() {
				owner.Close()
				owner, err = independent.provider.PrepareDictionaryReadDefinition(shape.DictID, w.limits, w.budget.Limits().MaxResources, independent.cache.admitDictionaryRead)
			}
			if owner != nil {
				owner.ReleaseCapture()
				definition = owner.Bytes
			}
		} else {
			definition, owner, err = w.definition(shape.DictID)
		}
		if err != nil {
			owner.Close()
			return nil, err
		}
	}
	windowCap := valuelog.COWZSTDWindowCap(raw)
	var sizes valuelog.COWDecoderAllocationSizes
	if blockOnly {
		sizes, err = valuelog.COWBlockDecoderRetentionSizes(shape.Codec, raw, input)
	} else {
		sizes, err = valuelog.COWBoundedDecoderRetentionSizes(raw, input, windowCap)
	}
	if err != nil {
		owner.Close()
		return nil, err
	}
	bytes := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(cowReadCodec{}))) +
		memtable.COWAllocationCharge(4*uint64(unsafe.Sizeof(uintptr(0)))) +
		memtable.COWAllocationCharge(sizes.OwnerWrapper) + memtable.COWAllocationCharge(sizes.DefinitionCopy) +
		memtable.COWAllocationCharge(sizes.RawBacking) + memtable.COWAllocationCharge(sizes.InputBacking) +
		memtable.COWAllocationCharge(sizes.SequenceBacking) + uint64(sizes.FixedAllocationCount)*memtable.COWAllocationCharge(sizes.FixedAllocationBytes)
	lease, err := w.budget.AcquireExternal(bytes)
	if errors.Is(err, memtable.ErrCOWCapacity) && !blockOnly {
		// A borrowed reader or active physical lane still owns its own decoder.
		// Before refusing admission, refund only idle cache scratch across other
		// unlocked lanes; per-lane TryLock proves no decoder borrower survives,
		// and close drops references before releasing its receipt.
		var scratchCache *cowCache
		if w.snapshot != nil {
			scratchCache = w.snapshot.cowCache
		} else if independent != nil && independent.cache != nil {
			scratchCache = independent.cache
		}
		if scratchCache != nil && scratchCache.tryReleaseIdleGenericReadScratch() {
			lease, err = w.budget.AcquireExternal(bytes)
		}
	}
	if err != nil {
		owner.Close()
		return nil, err
	}
	var decoder cowReadDecoder
	if blockOnly {
		decoder, err = valuelog.NewCOWBlockDecoder(shape.Codec, raw, input, func(valuelog.COWDecoderAllocationSizes) error { return nil })
	} else {
		// Dictionary bytes remain owned by the independent definition or original
		// cut. The bounded continuation grows THIS original codec receipt before
		// each concrete allocation, never a second retention owner.
		var dictionaryOwner any
		if owner != nil {
			dictionaryOwner = owner
		} else if w.snapshot != nil {
			dictionaryOwner = w.snapshot
		}
		decoder, err = valuelog.NewCOWBoundedDecoder(shape.DictID, definition, dictionaryOwner, raw, input, windowCap, lease, bytes)
	}
	if err != nil {
		lease.Close()
		owner.Close()
		return nil, err
	}
	c := &cowReadCodec{id: shape.DictID, codec: shape.Codec, decoder: decoder, decode: decoder.Decode, definition: owner, input: make([]byte, input), raw: make([]byte, raw), lease: lease, charge: bytes}
	w.codecs[slot] = c
	return c, nil
}

func (c *cowReadCodec) close() {
	c.decoder.Close()
	c.decoder = nil
	c.decode = nil
	c.input = nil
	c.raw = nil
	c.definition.Close()
	c.definition = nil
	lease := c.lease
	c.lease = nil
	lease.Close()
}

func (c *cowReadCodec) reusableIdleBlockCodec() bool {
	return c != nil && c.id == 0 && c.definition == nil &&
		isStatelessBlockCodec(c.codec) &&
		c.lease != nil && cap(c.input) <= 64<<10 && cap(c.raw) <= 64<<10
}

// Value buffers and dictionary decoders remain cut-owned. After the final
// admitted read, discard dictionary/generic state and retain at most one
// stateless Snappy/LZ4 block decoder alongside the workspace metadata and
// optional point arrays. No output, dictionary, file, snapshot or page alias
// crosses this ownership transfer.
func (w *cowReadWorkspace) releaseSnapshotScratch() {
	w.releaseSnapshotScratchWithView(nil)
}

func (w *cowReadWorkspace) releaseSnapshotScratchWithView(view *memtable.COWView) {
	if w != nil && w.poolable {
		// End traversal aliases before any decoder/buffer charge is refunded.
		if w.point != nil {
			w.point.successor = tree.OwnedSuccessorScratch{}
		}
		w.snapshot, w.basis = nil, nil
		kept := w.parkedCodec
		w.parkedCodec = nil
		for i, c := range w.codecs {
			w.codecs[i] = nil
			if c == nil {
				continue
			}
			if kept == nil && c.reusableIdleBlockCodec() {
				kept = c
				continue
			}
			c.close()
		}
		w.codecs = nil
		w.inlineCodecs = [1]*cowReadCodec{}
		w.closeValueScratch()
		var leases [3]*memtable.COWExternalLease
		leases[0], w.lease = w.lease, nil
		if w.point != nil {
			leases[1], w.point.lease = w.point.lease, nil
		}
		if kept != nil {
			w.parkedCodec = kept
			leases[2], kept.lease = kept.lease, nil
		}
		var parked bool
		if view != nil {
			parked = view.CloseAndPutIdleReadScratch3(w, leases)
			view = nil
		} else {
			parked = w.budget.PutIdleReadScratch3(w, leases)
		}
		if parked {
			return
		}
		w.lease = leases[0]
		if w.point != nil {
			w.point.lease = leases[1]
		}
		if kept != nil {
			kept.lease = leases[2]
		}
	}
	w.close()
	if view != nil {
		view.Close()
	}
}

func (w *cowReadWorkspace) admitProjection(rawBytes uint64) error {
	charge := memtable.COWAllocationCharge(rawBytes)
	if w.projectionLease == nil {
		lease, err := w.budget.AcquireExternal(charge)
		if err != nil {
			return err
		}
		w.projectionLease = lease
		return nil
	}
	// If both ordinary and primary layouts are ever initialized in the same
	// workspace, grow the projection receipt to cover both.
	if err := w.projectionLease.Resize(2 * charge); err != nil {
		return err
	}
	return nil
}

func (w *cowReadWorkspace) closeProjection() {
	w.projection.Reset()
	w.projection = tree.OwnedPointerProjectionWorkspace{}
	lease := w.projectionLease
	w.projectionLease = nil
	if lease != nil {
		lease.Close()
	}
}

func (w *cowReadWorkspace) close() {
	if w == nil {
		return
	}
	w.closeProjection()
	if w.point != nil {
		point := w.point
		w.point = nil
		lease := point.lease
		point.lease = nil
		point = nil
		lease.Close()
	}
	w.closeValueScratch()
	w.snapshot, w.basis, w.budget = nil, nil, nil
	lease := w.lease
	w.lease = nil
	lease.Close()
}

// Drop all cut-bound value state before its independent receipts are refunded.
func (w *cowReadWorkspace) closeValueScratch() {
	if c := w.parkedCodec; c != nil {
		w.parkedCodec = nil
		c.close()
	}
	for i, c := range w.codecs {
		w.codecs[i] = nil
		if c != nil {
			c.close()
		}
	}
	w.codecs = nil
	w.inlineCodecs = [1]*cowReadCodec{}
	w.input = nil
	w.output = nil
	for w.allocations != nil {
		a := w.allocations
		w.allocations = a.next
		lease := a.lease
		a.next, a.lease = nil, nil
		a = nil
		lease.Close()
	}
}

func (w *cowReadWorkspace) read(ptr page.ValuePtr, leaf bool, dst []byte) ([]byte, error) {
	w.poolable = false
	f, err := w.file(ptr)
	if err != nil {
		return nil, err
	}
	var shape valuelog.COWRecordShape
	if leaf {
		shape, err = f.InspectCOWLeafRecord(ptr, w.limits)
	} else {
		shape, err = f.InspectCOWRecord(ptr, w.limits)
	}
	if err != nil {
		return nil, err
	}
	return w.readWithInspection(f, ptr, shape, leaf, dst)
}

// Preserve the original read-owner dispatch after an inspection handoff. The
// retained cut pins f throughout; shared dictionary storage owns its definition
// independently and never retains this cut or its borrowed result bytes.
func (w *cowReadWorkspace) readWithInspection(f *valuelog.File, ptr page.ValuePtr, shape valuelog.COWRecordShape, leaf bool, dst []byte) ([]byte, error) {
	if w.basis != nil && shape.Compressed && (shape.DictID != 0 || !isStatelessBlockCodec(shape.Codec)) {
		return nil, valuelog.ErrCOWReadUnsupported
	}
	if shape.Compressed && shape.DictID == 0 && w.snapshot != nil {
		return w.readSharedRecord(f, ptr, shape, leaf, dst, nil)
	}
	if provider, ok := w.sharedDictionaryProvider(shape); ok {
		definition := cowCacheDictionaryRead{provider: provider, cache: w.snapshot.cowCache}
		return w.readSharedRecord(f, ptr, shape, leaf, dst, &definition)
	}
	return w.readInspected(f, ptr, shape, leaf, dst, nil)
}

// Matching local storage may already be required by a legacy captured-only
// provider. Reuse it first. Otherwise the same independent-definition capability
// serves owned points, Snapshot values, and each independently moving iterator.
func (w *cowReadWorkspace) sharedDictionaryProvider(shape valuelog.COWRecordShape) (cowDictionaryReadProvider, bool) {
	if !shape.Compressed || shape.DictID == 0 || w.snapshot == nil {
		return nil, false
	}
	for _, codec := range w.codecs {
		if codec != nil && codec.id == shape.DictID && codec.codec == shape.Codec && uint64(cap(codec.input)) >= shape.PayloadBytes() && uint64(cap(codec.raw)) >= shape.RawBytes {
			return nil, false
		}
	}
	provider, ok := w.snapshot.db.dictStore.(cowDictionaryReadProvider)
	return provider, ok
}

// cowSuccessorInspection is caller-local metadata, never retained by a slot.
// Its file is pinned by the original basis until the admitted read completes.
type cowSuccessorInspection struct {
	file  *valuelog.File
	shape valuelog.COWRecordShape
}

// Uncompressed physical pointer winners can reuse their basis slot's input and
// output. Refused growth remains explicit until the caller refunds a fresh slot.
// Compressed values and capacity fallbacks hand off this same inspection to the
// original complete-cut resolver without transferring dictionary authority.
func (w *cowReadWorkspace) readUncompressedOwned(ptr page.ValuePtr, inspected *cowSuccessorInspection) ([]byte, bool, error) {
	f, err := w.file(ptr)
	if err != nil {
		return nil, false, err
	}
	shape, err := f.InspectCOWRecord(ptr, w.limits)
	if err != nil {
		return nil, false, err
	}
	*inspected = cowSuccessorInspection{file: f, shape: shape}
	if shape.Compressed {
		return nil, false, nil
	}
	value, err := w.readInspected(f, ptr, shape, false, nil, nil)
	if err != nil {
		return nil, false, err
	}
	return append([]byte(nil), value...), true, nil
}

// The caller's admitted read owns f and the inspected pointer; neither escapes
// this call. Generic codec/input/raw backing belongs to the SAME cache
// across bases. Value copy-out and leaf decode into caller dst finish under its
// mutex; the shared workspace never retains caller authority or output aliases.
func (w *cowReadWorkspace) readSharedRecord(f *valuelog.File, ptr page.ValuePtr, shape valuelog.COWRecordShape, leaf bool, dst []byte, independent *cowCacheDictionaryRead) ([]byte, error) {
	if !leaf {
		if err := w.grow(0, shape.ValueBytes); err != nil {
			return nil, err
		}
	}
	c := w.snapshot.cowCache
	c.physicalMu.Lock()
	defer c.physicalMu.Unlock()
	shared, err := c.physicalWorkspaceLocked(w.limits)
	if err != nil {
		return nil, err
	}
	if leaf {
		// ReadCOWLeafPage returns only the original caller dst.
		return shared.readInspected(f, ptr, shape, true, dst, independent)
	}
	// The maintained decoder verifies the whole record before append. Decode
	// and copy finish before unlock, into this iterator/Snapshot's admitted
	// output rather than an alias of shared decoder or shared output storage.
	return shared.appendInspected(f, ptr, shape, w.output[:0], independent)
}

// readInspected shares the maintained admission/codec/CRC path. The inspector
// and its caller's policy have already validated this exact file and shape.
func (w *cowReadWorkspace) readInspected(f *valuelog.File, ptr page.ValuePtr, shape valuelog.COWRecordShape, leaf bool, dst []byte, independent *cowCacheDictionaryRead) ([]byte, error) {
	outputNeed := shape.ValueBytes
	if leaf {
		outputNeed = 0
	}
	input, raw, codec, err := w.prepareRead(shape, outputNeed, independent)
	if err != nil {
		return nil, err
	}
	var decode valuelog.COWDecodeFunc
	if codec != nil {
		decode = codec.decode
	}
	if leaf {
		return f.ReadCOWLeafPage(ptr, shape, input, raw, dst, decode)
	}
	return f.ReadCOWRecord(ptr, shape, input, raw, w.output, decode)
}

func (w *cowReadWorkspace) readInspectedAndCache(f *valuelog.File, ptr page.ValuePtr, shape valuelog.COWRecordShape, recordInput []byte, fromMmap bool, independent *cowCacheDictionaryRead) ([]byte, error) {
	input, raw, codec, err := w.prepareRead(shape, shape.ValueBytes, independent)
	if err != nil {
		return nil, err
	}
	var decode valuelog.COWDecodeFunc
	if codec != nil {
		decode = codec.decode
	}
	return f.ReadCOWRecordFromInputAndCache(ptr, shape, recordInput, fromMmap, input, raw, w.output, decode)
}

func (w *cowReadWorkspace) readPinnedLeaf(record *backenddb.PinnedCOWLeafRead, dst []byte, independent *cowCacheDictionaryRead) ([]byte, error) {
	input, raw, codec, err := w.prepareRead(record.Shape(), 0, independent)
	if err != nil {
		return nil, err
	}
	var decode valuelog.COWDecodeFunc
	if codec != nil {
		decode = codec.decode
	}
	return record.ReadPage(input, raw, dst, decode)
}

// prepareRead preserves one admission/codec path for borrowed materialization
// and synchronous owned copy-out. The latter needs no retained output buffer;
// input/raw and dictionary/decoder ownership are unchanged.
func (w *cowReadWorkspace) prepareRead(shape valuelog.COWRecordShape, outputNeed uint64, independent *cowCacheDictionaryRead) ([]byte, []byte, *cowReadCodec, error) {
	var codec *cowReadCodec
	if shape.Compressed {
		var err error
		codec, err = w.codecWithDictionary(shape, independent)
		if err != nil {
			return nil, nil, nil, err
		}
	}
	inputNeed := shape.PayloadBytes()
	if codec != nil {
		inputNeed = 0
	}
	if err := w.grow(inputNeed, outputNeed); err != nil {
		return nil, nil, nil, err
	}
	input, raw := w.input, []byte(nil)
	if codec != nil {
		input, raw = codec.input, codec.raw
	}
	return input, raw, codec, nil
}

// appendPointer finishes the owned public point result before releasing the
// exact cut or its original decoder owner. It never changes borrowed Snapshot,
// iterator, View or leaf materialization and retains no caller destination.
func (w *cowReadWorkspace) appendPointer(ptr page.ValuePtr, dst []byte) (result []byte, err error) {
	defer func() {
		if err == nil {
			w.poolable = true
		}
	}()
	w.poolable = false
	f, err := w.file(ptr)
	if err != nil {
		return dst, err
	}
	shape, err := f.InspectCOWRecord(ptr, w.limits)
	if err != nil {
		return dst, err
	}
	return w.appendWithInspection(f, ptr, shape, dst)
}

func (w *cowReadWorkspace) appendWithInspection(f *valuelog.File, ptr page.ValuePtr, shape valuelog.COWRecordShape, dst []byte) ([]byte, error) {
	if w.basis != nil && shape.Compressed && (shape.DictID != 0 || !isStatelessBlockCodec(shape.Codec)) {
		return dst, valuelog.ErrCOWReadUnsupported
	}
	provider, dictionary := w.sharedDictionaryProvider(shape)
	if (shape.Compressed && shape.DictID == 0 && w.snapshot != nil) || dictionary {
		c := w.snapshot.cowCache
		c.physicalMu.Lock()
		defer c.physicalMu.Unlock()
		shared, err := c.physicalWorkspaceLocked(w.limits)
		if err != nil {
			return dst, err
		}
		if dictionary {
			definition := cowCacheDictionaryRead{provider: provider, cache: c}
			return shared.appendInspected(f, ptr, shape, dst, &definition)
		}
		return shared.appendInspected(f, ptr, shape, dst, nil)
	}
	return w.appendInspected(f, ptr, shape, dst, nil)
}

// readOwnedSuccessor inspects through the exact cut and completes caller
// copy-out while its original physical owner is locked. Shared dictionary
// storage owns its definition independently of this cut; no borrowed output or
// file capability escapes into that storage.
func (w *cowReadWorkspace) readOwnedSuccessor(ptr page.ValuePtr, leaf bool, dst []byte, inspected *cowSuccessorInspection) (result []byte, err error) {
	defer func() {
		if err == nil {
			w.poolable = true
		}
	}()
	w.poolable = false
	var f *valuelog.File
	var shape valuelog.COWRecordShape
	if inspected != nil && inspected.file != nil {
		f, shape = inspected.file, inspected.shape
	} else {
		f, err = w.file(ptr)
		if err != nil {
			return nil, err
		}
		if leaf {
			shape, err = f.InspectCOWLeafRecord(ptr, w.limits)
		} else {
			shape, err = f.InspectCOWRecord(ptr, w.limits)
		}
		if err != nil {
			return nil, err
		}
	}
	if !shape.Compressed || shape.DictID == 0 {
		value, err := w.readWithInspection(f, ptr, shape, leaf, dst)
		if err != nil || leaf {
			return value, err
		}
		return append(dst, value...), nil
	}
	if leaf {
		return w.readWithInspection(f, ptr, shape, true, dst)
	}
	return w.appendWithInspection(f, ptr, shape, dst)
}

func (w *cowReadWorkspace) readOwnedSuccessorLeaf(ptr page.LeafLogPtr, dst []byte) ([]byte, error) {
	if w.snapshot != nil {
		return w.snapshot.cowCut.basis.readPhysicalLeafWithWorkspace(w.snapshot.cowCache, w, ptr, dst, false, true)
	}
	return w.readOwnedSuccessor(ptr.ValuePtr(), true, dst, nil)
}

func (w *cowReadWorkspace) appendInspected(f *valuelog.File, ptr page.ValuePtr, shape valuelog.COWRecordShape, dst []byte, independent *cowCacheDictionaryRead) ([]byte, error) {
	input, raw, codec, err := w.prepareRead(shape, 0, independent)
	if err != nil {
		return dst, err
	}
	var decode valuelog.COWDecodeFunc
	if codec != nil {
		decode = codec.decode
	}
	return f.AppendCOWRecord(ptr, shape, input, raw, dst, decode)
}

func (w *cowReadWorkspace) appendInspectedAndCache(f *valuelog.File, ptr page.ValuePtr, shape valuelog.COWRecordShape, recordInput []byte, fromMmap bool, dst []byte, independent *cowCacheDictionaryRead) ([]byte, error) {
	input, raw, codec, err := w.prepareRead(shape, 0, independent)
	if err != nil {
		return dst, err
	}
	var decode valuelog.COWDecodeFunc
	if codec != nil {
		decode = codec.decode
	}
	return f.AppendCOWRecordFromInputAndCache(ptr, shape, recordInput, fromMmap, input, raw, dst, decode)
}

func (w *cowReadWorkspace) readLeaf(ptr page.LeafLogPtr, dst []byte) ([]byte, error) {
	w.poolable = false
	return w.read(ptr.ValuePtr(), true, dst)
}

// Captured-only dictionary providers still require the complete caller cut.
// This private signal preserves their original Snapshot admission/fallback;
// independently retained definitions can finish the original basis traversal.
var errCOWPhysicalDictionary = errors.New("cow physical leaf requires cut dictionary")

// Only the synchronous basis-point caller needs to hand dictionary admission
// back to its original complete cut. Other callers retain ordinary capacity
// matching through Unwrap and their existing local fallback/refund policy.
type cowPhysicalDictionaryCapacity struct{ cause error }

func (e *cowPhysicalDictionaryCapacity) Error() string { return e.cause.Error() }
func (e *cowPhysicalDictionaryCapacity) Unwrap() error { return e.cause }

// cowReadMu owns this caller's admitted scratch; the retained cut owns the
// exact physical basis throughout traversal and copy-out.
func (s *Snapshot) cowPhysicalLeafLocked(ptr page.LeafLogPtr, dst []byte) ([]byte, error) {
	w, err := s.cowWorkspaceLocked()
	if err != nil {
		return nil, err
	}
	return s.cowCut.basis.readPhysicalLeafWithWorkspace(s.cowCache, w, ptr, dst, false, true)
}

// basis.readMu protects traversal dst. Physical decoding takes physicalMu only
// after that mutex; the cache scratch never takes a basis lock in return.
func (b *cowBackendBasis) readPhysicalLeafLocked(c *cowCache, ptr page.LeafLogPtr, dst []byte, native bool) ([]byte, error) {
	return b.readPhysicalLeafWithWorkspace(c, b.reader, ptr, dst, native, false)
}

// Caller-owned workspaces hold no new physical authority. Small native block
// decoders may belong to the caller; generic codecs retain the original shared
// envelope and admission policy. Every path still inspects before a cache hit.
func (b *cowBackendBasis) readPhysicalLeafWithWorkspace(c *cowCache, w *cowReadWorkspace, ptr page.LeafLogPtr, dst []byte, native, localBlock bool) ([]byte, error) {
	var independent *cowCacheDictionaryRead
	if w.snapshot != nil {
		independent = w.snapshot.db.cowPhysicalDictionary(c)
	}
	return b.readPhysicalLeafWithDictionary(c, w, ptr, dst, native, localBlock, independent)
}

// The provider is borrowed for this traversal. The shared codec acquires and
// owns its checked definition separately.
func (b *cowBackendBasis) readPhysicalLeafWithDictionary(c *cowCache, w *cowReadWorkspace, ptr page.LeafLogPtr, dst []byte, native, localBlock bool, independent *cowCacheDictionaryRead) ([]byte, error) {
	return b.snapshot.WithPinnedCOWLeafRecord(ptr, w.limits, func(record backenddb.PinnedCOWLeafRead) ([]byte, error) {
		data, _, err := readInspectedPhysicalLeaf(c, w, ptr, dst, native, localBlock, independent, &record)
		return data, err
	})
}

func (db *DB) cowPhysicalDictionary(c *cowCache) *cowCacheDictionaryRead {
	provider, ok := db.dictStore.(cowDictionaryReadProvider)
	if !ok {
		return nil
	}
	return &cowCacheDictionaryRead{provider: provider, cache: c}
}

func (b *cowBackendBasis) readPhysicalPoint(c *cowCache, w *cowReadWorkspace, key []byte, localBlock bool, independent *cowCacheDictionaryRead) (node.LeafEntry, error) {
	return b.readPhysicalPointCached(c, w, key, localBlock, independent, nil)
}

func (b *cowBackendBasis) readPhysicalPointCached(c *cowCache, w *cowReadWorkspace, key []byte, localBlock bool, independent *cowCacheDictionaryRead, cache *tree.FixedScratchLeafCache) (node.LeafEntry, error) {
	point, err := w.pointScratch()
	if err != nil {
		return node.LeafEntry{}, err
	}
	if cache == nil {
		point.leafGen++
	}
	entry, err := b.snapshot.GetEntryExactWithPinnedCOWLeafCached(key, point.key[:], point.leaf[:], cache, w.limits, func(ptr page.LeafLogPtr, dst []byte, record backenddb.PinnedCOWLeafRead) ([]byte, tree.LeafLogPageReadState, error) {
		point.leafGen++
		return readInspectedPhysicalLeaf(c, w, ptr, dst, false, localBlock, independent, &record)
	})
	return entry, err
}

func isStatelessBlockCodec(codec valuelog.BlockCodec) bool {
	return codec == valuelog.BlockCodecSnappy ||
		codec == valuelog.BlockCodecLZ4 ||
		codec == valuelog.BlockCodecMinLZ
}

func isSupportedNativeBlockCodec(codec valuelog.BlockCodec) bool {
	return codec == valuelog.BlockCodecSnappy ||
		codec == valuelog.BlockCodecLZ4 ||
		codec == valuelog.BlockCodecZSTD ||
		codec == valuelog.BlockCodecZSTDByteSplit4 ||
		codec == valuelog.BlockCodecMinLZ
}

func readInspectedPhysicalLeaf(c *cowCache, w *cowReadWorkspace, ptr page.LeafLogPtr, dst []byte, native, localBlock bool, independent *cowCacheDictionaryRead, record *backenddb.PinnedCOWLeafRead) ([]byte, tree.LeafLogPageReadState, error) {
	var noProof tree.LeafLogPageReadState
	shape := record.Shape()
	// Packing/rewrite may legitimately publish dictionary leaves even though
	// the ordinary caching appender supplies dictionary zero. Native callers
	// must bring their original independently retainable definition capability.
	// Dictionary-free block codecs (Snappy, LZ4, ZSTD, ZSTDByteSplit4) are
	// supported on the bounded native physical leaf read path.
	unsupportedDictionary := shape.DictID != 0 && (independent == nil || independent.provider == nil || independent.cache != c)
	unsupportedBlock := shape.DictID == 0 && !isSupportedNativeBlockCodec(shape.Codec)
	if native && shape.Compressed && (unsupportedDictionary || unsupportedBlock) {
		return nil, noProof, fmt.Errorf("COW physical leaf native-codec ptr=%+v file=%q compressed=%t dictionary=%d codec=%d record=%d raw=%d value=%d: %w", ptr.ValuePtr(), record.FileName(), shape.Compressed, shape.DictID, shape.Codec, shape.RecordBytes, shape.RawBytes, shape.ValueBytes, valuelog.ErrCOWReadUnsupported)
	}
	if shape.DictID != 0 && independent == nil {
		if w.snapshot == nil {
			return nil, noProof, errCOWPhysicalDictionary
		}
		// Without independently retained definition capability, preserve the
		// complete cut's dictionary policy and local admission before any hit.
		data, err := w.readPinnedLeaf(record, dst, nil)
		return data, noProof, err
	}
	// Dictionary credit records the actual successful bounded decode policy.
	// Every caller, including canonical readers, must dominate that credit.
	// Inspection and native capability checks above remain mandatory on a hit.
	if data, state, hit, err := record.CopyVerifiedPage(dst); err != nil || hit {
		if err != nil {
			return nil, noProof, fmt.Errorf("COW physical leaf verified-cache ptr=%+v file=%q: %w", ptr.ValuePtr(), record.FileName(), err)
		}
		return data, state, nil
	}
	// Reuse a matching local dictionary codec first, as on the original
	// borrowed path. Otherwise the shared generic owner supplies decode storage.
	localDictionary := false
	if shape.DictID != 0 && w.snapshot != nil {
		_, shared := w.sharedDictionaryProvider(shape)
		localDictionary = !shared
	}
	if shape.Compressed && !localDictionary && !(localBlock && shape.DictID == 0 && isStatelessBlockCodec(shape.Codec)) {
		if native {
			var laneMu *sync.Mutex
			var slotReader **cowReadWorkspace
			var ok bool
			// Multi-lane spillover slots for outer leaves remain reserved for
			// dictionary-compressed leaves so concurrent cold block-leaf scans
			// (which populate LeafPageReadCache once) never retain extra leases.
			if shape.DictID != 0 {
				laneMu, slotReader, ok = c.tryLockPhysicalLane(c.physicalLaneSeed.Add(1))
			} else if c.physicalMu.TryLock() {
				laneMu, slotReader, ok = &c.physicalMu, &c.physicalReader, true
			}
			if ok {
				// A preceding decoder may have admitted this exact inspected leaf
				// while we raced. Preserve the original policy before copying a hit.
				if data, state, hit, cacheErr := record.CopyVerifiedPage(dst); cacheErr != nil || hit {
					laneMu.Unlock()
					return data, state, cacheErr
				}
				fresh := *slotReader == nil
				shared, workspaceErr := c.physicalWorkspaceSlotLocked(slotReader, w.limits)
				if workspaceErr != nil {
					laneMu.Unlock()
					if shape.DictID != 0 && errors.Is(workspaceErr, memtable.ErrCOWCapacity) {
						return nil, noProof, &cowPhysicalDictionaryCapacity{cause: workspaceErr}
					}
					return nil, noProof, workspaceErr
				}
				data, err := shared.readPinnedLeaf(record, dst, independent)
				var state tree.LeafLogPageReadState
				if err == nil {
					state, err = record.AdmitVerifiedPageWithState(data)
				}
				if err != nil && fresh && *slotReader == shared && len(shared.codecs) == 0 && shared.allocations == nil {
					*slotReader = nil
					shared.close()
				}
				laneMu.Unlock()
				if err != nil {
					if shape.DictID != 0 && errors.Is(err, memtable.ErrCOWCapacity) {
						return nil, noProof, &cowPhysicalDictionaryCapacity{cause: err}
					}
					return nil, noProof, err
				}
				return data, state, nil
			}
			// All retained physical lanes are busy (or budget headroom is tight
			// for admitting a new spillover slot): admit a bounded per-call
			// temporary decoder workspace and release it immediately after
			// copy-out so concurrent readers never serialize or retain overflow leases.
			temp, workspaceErr := admitCOWReadWorkspace(c.budget, w.limits)
			if workspaceErr != nil {
				if shape.DictID != 0 && errors.Is(workspaceErr, memtable.ErrCOWCapacity) {
					return nil, noProof, &cowPhysicalDictionaryCapacity{cause: workspaceErr}
				}
				return nil, noProof, workspaceErr
			}
			defer temp.close()
			data, err := temp.readPinnedLeaf(record, dst, independent)
			var state tree.LeafLogPageReadState
			if err == nil {
				state, err = record.AdmitVerifiedPageWithState(data)
			}
			if err != nil {
				if shape.DictID != 0 && errors.Is(err, memtable.ErrCOWCapacity) {
					return nil, noProof, &cowPhysicalDictionaryCapacity{cause: err}
				}
				return nil, noProof, err
			}
			return data, state, nil
		}
		c.physicalMu.Lock()
		// A preceding decoder may have admitted this exact inspected leaf
		// while we waited. Preserve the original policy before copying a hit.
		if data, state, hit, cacheErr := record.CopyVerifiedPage(dst); cacheErr != nil || hit {
			c.physicalMu.Unlock()
			return data, state, cacheErr
		}
		shared, workspaceErr := c.physicalWorkspaceLocked(w.limits)
		if workspaceErr != nil {
			c.physicalMu.Unlock()
			if shape.DictID != 0 && errors.Is(workspaceErr, memtable.ErrCOWCapacity) {
				return nil, noProof, &cowPhysicalDictionaryCapacity{cause: workspaceErr}
			}
			return nil, noProof, workspaceErr
		}
		data, err := shared.readPinnedLeaf(record, dst, independent)
		var state tree.LeafLogPageReadState
		if err == nil {
			// Publish before the next queued decoder checks. Admission keeps
			// the existing bounded cache, probation and nonblocking slot locks.
			state, err = record.AdmitVerifiedPageWithState(data)
		}
		c.physicalMu.Unlock()
		if err != nil {
			if shape.DictID != 0 && errors.Is(err, memtable.ErrCOWCapacity) {
				return nil, noProof, &cowPhysicalDictionaryCapacity{cause: err}
			}
			return nil, noProof, err
		}
		return data, state, nil
	}
	data, err := w.readPinnedLeaf(record, dst, nil)
	if err != nil {
		if shape.DictID != 0 && errors.Is(err, memtable.ErrCOWCapacity) {
			return nil, noProof, &cowPhysicalDictionaryCapacity{cause: err}
		}
		return nil, noProof, fmt.Errorf("COW physical leaf decode ptr=%+v file=%q compressed=%t dictionary=%d codec=%d record=%d raw=%d value=%d: %w", ptr.ValuePtr(), record.FileName(), shape.Compressed, shape.DictID, shape.Codec, shape.RecordBytes, shape.RawBytes, shape.ValueBytes, err)
	}
	state, err := record.AdmitVerifiedPageWithState(data)
	if err != nil {
		return nil, noProof, fmt.Errorf("COW physical leaf verified-admission ptr=%+v file=%q: %w", ptr.ValuePtr(), record.FileName(), err)
	}
	return data, state, nil
}

// Physical entries borrow this snapshot's admitted page scratch. cowReadMu
// excludes its reuse until the existing caller has completed copy-out.
func (s *Snapshot) cowPhysicalEntryLocked(key []byte) (node.LeafEntry, error) {
	return s.cowPhysicalEntryCachedLocked(key, nil)
}

func (s *Snapshot) cowPhysicalEntryCachedLocked(key []byte, cache *tree.FixedScratchLeafCache) (node.LeafEntry, error) {
	basis := s.cowCut.basis
	w, err := s.cowWorkspaceLocked()
	if err != nil {
		return node.LeafEntry{}, err
	}
	entry, err := basis.readPhysicalPointCached(s.cowCache, w, key, true, s.db.cowPhysicalDictionary(s.cowCache), cache)
	if err != nil {
		return node.LeafEntry{}, err
	}
	entry.Key = key
	if entry.Flags&(node.FlagPointer|node.FlagTombstone) != 0 {
		entry.Value = nil
		return entry, nil
	}
	return entry, nil
}

func (s *Snapshot) cowEntryLocked(key []byte) (node.LeafEntry, error) {
	return s.cowEntryCachedLocked(key, nil)
}

func (s *Snapshot) cowEntryCachedLocked(key []byte, cache *tree.FixedScratchLeafCache) (node.LeafEntry, error) {
	val, ptr, flags, revision, found := s.lookupCachedRootDomainEntryWithRevision(key)
	if found {
		if flags&(node.FlagPointer|node.FlagTombstone) == 0 {
			val = normalizeRawKVValue(val)
		}
		// Internal point reads borrow the normalized query key under beginRead.
		// GetEntry alone copies it into the caller-owned returned entry.
		return node.LeafEntry{Key: key, Value: val, ValuePtr: ptr, Flags: flags, Revision: revision}, nil
	}
	entry, err := s.cowPhysicalEntryCachedLocked(key, cache)
	if err != errCOWPhysicalDictionary {
		return entry, err
	}
	// Preserve the original dictionary definition/resource lifetime and policies.
	w, err := s.cowWorkspaceLocked()
	if err != nil {
		return node.LeafEntry{}, err
	}
	point, err := w.pointScratch()
	if err != nil {
		return node.LeafEntry{}, err
	}
	if cache != nil {
		cache.Reset()
	}
	point.leafGen++
	return s.cowCut.basis.snapshot.GetEntryExactWithFixedScratch(key, point.key[:], point.leaf[:], w.readLeaf)
}

func (s *Snapshot) cowGetVersionedAppendOpen(key, dst []byte) ([]byte, page.EntryRevision, error) {
	// Check immutable memtable domains before acquiring cowReadMu; inline values
	// and tombstones need neither traversal scratch nor value-log decoding.
	val, ptr, flags, revision, found := s.lookupCachedRootDomainEntryWithRevision(key)
	if found {
		if flags&node.FlagTombstone != 0 {
			return dst, revision, tree.ErrKeyNotFound
		}
		if flags&node.FlagPointer == 0 {
			return append(dst, normalizeRawKVValue(val)...), revision, nil
		}
		s.cowReadMu.Lock()
		defer s.cowReadMu.Unlock()
		value, rev, err := s.cowValueFromEntryLocked(node.LeafEntry{Key: key, ValuePtr: ptr, Flags: flags, Revision: revision})
		if err != nil {
			if err == tree.ErrKeyNotFound && s.cowReader != nil {
				s.cowReader.poolable = true
			}
			return dst, rev, err
		}
		out := append(dst, value...)
		if s.cowReader != nil {
			s.cowReader.poolable = true
		}
		return out, rev, nil
	}
	s.cowReadMu.Lock()
	defer s.cowReadMu.Unlock()
	entry, err := s.cowPhysicalEntryLocked(key)
	if err == errCOWPhysicalDictionary {
		w, werr := s.cowWorkspaceLocked()
		if werr != nil {
			return dst, 0, werr
		}
		point, perr := w.pointScratch()
		if perr != nil {
			return dst, 0, perr
		}
		point.leafGen++
		entry, err = s.cowCut.basis.snapshot.GetEntryExactWithFixedScratch(key, point.key[:], point.leaf[:], w.readLeaf)
	}
	if err != nil {
		if err == tree.ErrKeyNotFound && s.cowReader != nil {
			s.cowReader.poolable = true
		}
		return dst, 0, err
	}
	value, revision, err := s.cowValueFromEntryLocked(entry)
	if err != nil {
		if err == tree.ErrKeyNotFound && s.cowReader != nil {
			s.cowReader.poolable = true
		}
		return dst, revision, err
	}
	out := append(dst, value...)
	if s.cowReader != nil {
		s.cowReader.poolable = true
	}
	return out, revision, nil
}

// cowOwnedPointAppendOpen is only the DB point-read continuation. Exported
// Snapshot APIs keep their original borrowed materialization/admission route.
func (s *Snapshot) cowOwnedPointAppendOpen(key, dst []byte) ([]byte, page.EntryRevision, error) {
	s.cowReadMu.Lock()
	defer s.cowReadMu.Unlock()
	entry, err := s.cowEntryLocked(key)
	if err != nil {
		if err == tree.ErrKeyNotFound && s.cowReader != nil {
			s.cowReader.poolable = true
		}
		return dst, 0, err
	}
	out, revision, err := s.cowAppendPointEntryLocked(entry, dst)
	if (err == nil || err == tree.ErrKeyNotFound) && s.cowReader != nil {
		s.cowReader.poolable = true
	}
	return out, revision, err
}

func (s *Snapshot) cowAppendPointEntryLocked(entry node.LeafEntry, dst []byte) ([]byte, page.EntryRevision, error) {
	if entry.Flags&node.FlagTombstone != 0 {
		return dst, entry.Revision, tree.ErrKeyNotFound
	}
	if entry.Flags&node.FlagPointer != 0 {
		w, err := s.cowWorkspaceLocked()
		if err != nil {
			return dst, entry.Revision, err
		}
		out, err := w.appendPointer(entry.ValuePtr, dst)
		return out, entry.Revision, err
	}
	return append(dst, entry.Value...), entry.Revision, nil
}

// cowValueLocked borrows one winning value under cowReadMu and beginRead.
func (s *Snapshot) cowValueLocked(key []byte) ([]byte, page.EntryRevision, error) {
	entry, err := s.cowEntryLocked(key)
	if err != nil {
		return nil, 0, err
	}
	return s.cowValueFromEntryLocked(entry)
}

// cowValueFromEntryLocked materializes metadata already selected from this
// snapshot's exact cut. The caller holds cowReadMu and the cache read gate.
func (s *Snapshot) cowValueFromEntryLocked(entry node.LeafEntry) ([]byte, page.EntryRevision, error) {
	if entry.Flags&node.FlagTombstone != 0 {
		return nil, entry.Revision, tree.ErrKeyNotFound
	}
	if entry.Flags&node.FlagPointer != 0 {
		w, workspaceErr := s.cowWorkspaceLocked()
		if workspaceErr != nil {
			return nil, entry.Revision, workspaceErr
		}
		value, err := w.read(entry.ValuePtr, false, nil)
		return value, entry.Revision, err
	}
	return entry.Value, entry.Revision, nil
}

// cowViewResult owns one callback's copy, independent of the cut's borrowed
// read workspace. One invocation may reuse it across same-size hits and misses.
type cowViewResult struct {
	value []byte
	lease *memtable.COWExternalLease
}

func (r *cowViewResult) reusable() bool {
	return len(r.value) > 0 && len(r.value) <= page.PageSize
}

func (r *cowViewResult) close() {
	lease := r.lease
	*r = cowViewResult{}
	lease.Close()
}

// Copy borrowed bytes under the original read locks. The callback runs only
// after both the snapshot read gate and the workspace lock have been released.
func (s *Snapshot) cowViewCopy(key []byte, result *cowViewResult) (bool, error) {
	return s.cowViewCopyCached(key, result, nil, nil, nil)
}

func (s *Snapshot) cowViewCopyCached(key []byte, result *cowViewResult, cache *tree.FixedScratchLeafCache, cachePoint **cowPointScratch, cacheGen *uint64) (bool, error) {
	key = normalizeRawKVPointKey(key)
	stripe := cowReadStripe(key)
	if err := s.beginReadStripe(stripe); err != nil {
		return false, err
	}
	defer s.endReadStripe(stripe)
	s.cowReadMu.Lock()
	defer s.cowReadMu.Unlock()
	if cache != nil && cachePoint != nil && cacheGen != nil {
		if s.cowReader == nil || s.cowReader.point == nil || s.cowReader.point != *cachePoint || s.cowReader.point.leafGen != *cacheGen {
			cache.Reset()
		}
	}
	entry, err := s.cowEntryCachedLocked(key, cache)
	if cache != nil && cachePoint != nil && cacheGen != nil {
		if s.cowReader != nil && s.cowReader.point != nil {
			*cachePoint = s.cowReader.point
			*cacheGen = s.cowReader.point.leafGen
		} else {
			*cachePoint = nil
			*cacheGen = 0
			cache.Reset()
		}
	}
	var value []byte
	if err == nil {
		value, _, err = s.cowValueFromEntryLocked(entry)
	}
	if err == tree.ErrKeyNotFound {
		if !result.reusable() {
			result.close()
		}
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if result.lease == nil || len(result.value) != len(value) {
		result.close()
		lease, err := s.cowCache.budget.AcquireExternal(memtable.COWAllocationCharge(uint64(len(value))))
		if err != nil {
			return false, err
		}
		result.lease = lease
		result.value = make([]byte, len(value))
	}
	copy(result.value, value)
	return true, nil
}
