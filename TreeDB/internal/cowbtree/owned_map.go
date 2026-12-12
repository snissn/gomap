package cowbtree

import (
	"errors"
	"sync/atomic"
	"unsafe"
)

// OwnedValueLifetime belongs to the original immutable descriptor owner. Retain
// is infallible and only attaches an edge; Release runs on the existing semantic
// cleanup worker and retains the exact failed object on error. Release returns
// the original independent completion instead of refunding the containing
// descriptor while the node's value slot still aliases it. No map callback may
// acquire publication or discover resources through current manager state.
type OwnedValueLifetime[V any] interface {
	Retain(V)
	Release(V) (OwnedMapCompletion, error)
}

type OwnedMapLease interface{ Close() }
type OwnedMapAdmit func(bytes uint64) (OwnedMapLease, error)

var ErrOwnedMap = errors.New("cowbtree: invalid owned map lifetime or mutation bound")

// One coarse original allocation receipt covers the private mutation cohort,
// its nodes/backing and ownership metadata. Sharing retains this receipt via
// actual node edges, never an ancestor EngineVersion or a resource registry.
// The receipt has no node/value/callback backpointer.
type ownedMapAllocation struct {
	refs   atomic.Int64
	refund OwnedMapRefund
}

func (a *ownedMapAllocation) retain() { a.refs.Add(1) }

// OwnedMapRefund is preborn accounting metadata. It refers only to the original
// independent lease and adjacent receipts, never to a descriptor or callback.
type OwnedMapRefund struct {
	lease OwnedMapLease
	next  *OwnedMapRefund
	used  bool
}

// Init binds the original separately admitted accounting lease before its
// descriptor is allocated or published. This receipt owns no descriptor alias.
func (r *OwnedMapRefund) Init(lease OwnedMapLease) {
	if r.lease != nil || r.used || lease == nil {
		panic("cowbtree: refund receipt initialized twice or without lease")
	}
	r.lease = lease
}

func (r *OwnedMapRefund) Completion() OwnedMapCompletion {
	if r == nil {
		return OwnedMapCompletion{}
	}
	if r.used {
		panic("cowbtree: refund receipt transferred twice")
	}
	r.used = true
	return OwnedMapCompletion{head: r, tail: r}
}

// OwnedMapCompletion contains only original independent accounting receipts.
// The containing map/builder and every parent edge must be detached before
// Complete. Successful sibling receipts may complete even when a cohort failed.
type OwnedMapCompletion struct{ head, tail *OwnedMapRefund }

// Append transfers only original independent receipts, without allocation.
func (c *OwnedMapCompletion) Append(other OwnedMapCompletion) {
	if other.head == nil {
		return
	}
	if c.tail == nil {
		c.head = other.head
	} else {
		c.tail.next = other.head
	}
	c.tail = other.tail
}

func (c OwnedMapCompletion) Complete() {
	head := c.head
	c.head, c.tail = nil, nil
	for head != nil {
		lease, next := head.lease, head.next
		head.lease, head.next = nil, nil
		head = nil
		if lease != nil {
			lease.Close()
		}
		head = next
	}
}
func (a *ownedMapAllocation) release(c *OwnedMapCompletion) {
	if a == nil || a.refs.Add(-1) != 0 {
		return
	}
	c.Append(a.refund.Completion())
}

// Metadata is populated only when sealing original nodes. Private copies may
// pre-allocate composite ownership storage with allocation == nil until
// sealing. Children/value slots are detached after their actual successful
// cleanup, so partial failure parks the exact remaining graph.
type ownedMapNode[K ordered, V any] struct {
	refs       atomic.Int64
	allocation *ownedMapAllocation
	lifetime   OwnedValueLifetime[V]
	err        error
	attempted  bool
}

// OwnedMap exposes only immutable operations. The private mutable Map header
// is embedded by value and cannot escape; a new builder forks a fresh header
// without changing the published header's isolation identity. Last Release is
// constant work.
type OwnedMap[K ordered, V any] struct {
	refs       atomic.Int64
	tree       Map[K, V]
	allocation *ownedMapAllocation
	lifetime   OwnedValueLifetime[V]
	attempted  bool
	err        error
}

type OwnedMapBuilder[K ordered, V any] struct {
	out       *OwnedMap[K, V]
	remaining int
}

// NewOwnedMapBuilder reserves a conservative finite mutation cohort before any
// header/node/backing is allocated. The caller retains base until Seal or Cancel
// completes; this is the original opening cut, not another retained registry.
// Each Set/Delete consumes one mutation. The bound includes copies, splits,
// growth buffers, cleanup metadata and headers. Empty maps use degree 32, as the
// maintained Map mutation engine does on first insertion.
func NewOwnedMapBuilder[K ordered, V any](base *OwnedMap[K, V], mutations int, lifetime OwnedValueLifetime[V], admit OwnedMapAdmit) (*OwnedMapBuilder[K, V], error) {
	if mutations < 0 || lifetime == nil || admit == nil {
		return nil, ErrOwnedMap
	}
	count, degreeMax := 0, 63
	if base != nil {
		if base.refs.Load() <= 0 || !base.tree.sealed {
			return nil, ErrOwnedMap
		}
		count = base.tree.count
		if base.tree.max > degreeMax {
			degreeMax = base.tree.max
		}
	}
	if mutations > int(^uint(0)>>1)-count {
		return nil, ErrOwnedMap
	}
	charge, err := ownedMapBuilderCharge[K, V](count+mutations, degreeMax, mutations)
	if err != nil {
		return nil, err
	}
	lease, err := admit(charge)
	if err != nil {
		return nil, err
	}
	a := &ownedMapAllocation{}
	a.refund.Init(lease)
	a.refs.Store(1) // the eventual immutable header, or private cancellation
	out := &OwnedMap[K, V]{allocation: a, lifetime: lifetime}
	if base == nil {
		out.tree.init(32)
		out.tree.ownedNodes = true
	} else {
		out.tree = base.tree
		out.tree.isoid, out.tree.sealed, out.tree.ownedNodes = newIsoID(), false, true
		out.tree.allocationCharge = 0
	}
	return &OwnedMapBuilder[K, V]{out: out, remaining: mutations}, nil
}

// OwnedMapBuilderMaximumCharge bounds a sparse builder against any later
// degree-32 directory size representable by this process, when no narrower
// original charged-byte bound is available. It uses exactly the same
// node/cohort formula as NewOwnedMapBuilder; it allocates or retains nothing.
func OwnedMapBuilderMaximumCharge[K ordered, V any](mutations int) (uint64, error) {
	return ownedMapBuilderCharge[K, V](int(^uint(0)>>1), 63, mutations)
}

// OwnedMapBuilderBudgetCharge bounds a later degree-32 builder from the SAME
// governing charged-byte ceiling for directories built only by NewOwnedMapBuilder.
// Every item occupies one mapPair slot in a
// source-owned node backing array; structural sharing never duplicates a node
// position within one tree. Original cohorts retain their charge until their
// last actual node/header edge. Thus even aliased values and empty strings
// cannot create more live directory items than totalBytes/sizeof(mapPair).
//
// totalBytes includes the original maintenance parent reservation, rather than
// adding its child capacity a second time. This covers later catalog growth
// without relying on a separate descriptor per logical name or a future budget
// admission. Mutations are added because the maintained builder's conservative
// height formula includes count+mutations even for replacement-only changes.
func OwnedMapBuilderBudgetCharge[K ordered, V any](totalBytes uint64, mutations int) (uint64, error) {
	if mutations < 0 {
		return 0, ErrOwnedMap
	}
	itemBytes := uint64(unsafe.Sizeof(mapPair[K, V]{}))
	if itemBytes == 0 {
		return 0, ErrOwnedMap
	}
	count := totalBytes / itemBytes
	maximum := uint64(int(^uint(0) >> 1))
	if count > maximum || uint64(mutations) > maximum-count {
		return 0, ErrOwnedMap
	}
	return ownedMapBuilderCharge[K, V](int(count)+mutations, 63, mutations)
}

func ownedMapBuilderCharge[K ordered, V any](maxItems, degreeMax, mutations int) (uint64, error) {
	if maxItems < 0 || mutations < 0 || degreeMax < 63 {
		return 0, ErrOwnedMap
	}
	// Use the maintained degree's occupancy bound, rather than binary-tree
	// height. A degree-32 height-h map has at least 2*32^(h-1)-1 items.
	height, minimum := uint64(1), uint64(1)
	degree := uint64((degreeMax + 1) / 2)
	for minimum <= uint64(maxItems) {
		if minimum > (^uint64(0)-(degree-1))/degree {
			break
		}
		minimum = minimum*degree + degree - 1
		if minimum > uint64(maxItems) {
			break
		}
		height++
	}
	nodes := uint64(mutations) * (2*height + 3)
	if mutations != 0 && nodes/uint64(mutations) != 2*height+3 {
		return 0, ErrOwnedMap
	}
	// Growth allocates less than twice final capacity. Metadata and child
	// headers are charged even for leaves; this is coarse finite admission.
	nodeBytes := uint64(unsafe.Sizeof(mapNode[K, V]{})) + uint64(unsafe.Sizeof(ownedMapNode[K, V]{})) + 2*uint64(degreeMax)*uint64(unsafe.Sizeof(mapPair[K, V]{})) + 2*uint64(degreeMax+1)*uint64(unsafe.Sizeof(uintptr(0))) + uint64(unsafe.Sizeof([]*mapNode[K, V]{})) + 128
	baseBytes := uint64(unsafe.Sizeof(OwnedMapBuilder[K, V]{})) + uint64(unsafe.Sizeof(OwnedMap[K, V]{})) + uint64(unsafe.Sizeof(Map[K, V]{})) + uint64(unsafe.Sizeof(ownedMapAllocation{})) + 256
	if nodes > (^uint64(0)-baseBytes)/nodeBytes {
		return 0, ErrOwnedMap
	}
	return baseBytes + nodes*nodeBytes, nil
}

const ownedMapSingleLeafInlineCap = 4

type ownedMapSingleLeafSlab[K ordered, V any] struct {
	alloc  ownedMapAllocation
	out    OwnedMap[K, V]
	owned  mapOwnedLeafNode[K, V]
	inline [ownedMapSingleLeafInlineCap]mapPair[K, V]
}

func ownedMapSingleLeafCharge[K ordered, V any](newLen int) (uint64, error) {
	if newLen < 0 {
		return 0, ErrOwnedMap
	}
	baseBytes := uint64(unsafe.Sizeof(ownedMapSingleLeafSlab[K, V]{})) + 256
	if newLen <= ownedMapSingleLeafInlineCap {
		return baseBytes, nil
	}
	pairBytes := uint64(unsafe.Sizeof(mapPair[K, V]{}))
	if pairBytes != 0 && uint64(newLen) > (^uint64(0)-baseBytes)/pairBytes {
		return 0, ErrOwnedMap
	}
	return baseBytes + uint64(newLen)*pairBytes, nil
}

// SetSingle produces a new sealed OwnedMap with a single key/value insert or
// replacement. When the base map is a single-leaf tree that does not require a
// split or opaque value copy, it admits a tighter single-leaf charge and builds
// the sealed successor directly without allocating an OwnedMapBuilder. All
// other cases delegate to NewOwnedMapBuilder + Set + Seal.
func (m *OwnedMap[K, V]) SetSingle(key K, value V, lifetime OwnedValueLifetime[V], admit OwnedMapAdmit) (*OwnedMap[K, V], error) {
	if lifetime == nil || admit == nil {
		return nil, ErrOwnedMap
	}
	if m != nil && (m.refs.Load() <= 0 || !m.tree.sealed) {
		return nil, ErrOwnedMap
	}
	if m != nil && m.tree.root != nil && m.tree.root.leaf() && !m.tree.copyValues && !m.tree.isoCopyValues {
		src := m.tree.root.items
		idx, found := m.tree.search(m.tree.root, key)
		if found || len(src) < m.tree.max {
			newLen := len(src)
			if !found {
				newLen++
			}
			charge, err := ownedMapSingleLeafCharge[K, V](newLen)
			if err != nil {
				return nil, err
			}
			lease, err := admit(charge)
			if err != nil {
				return nil, err
			}
			// Co-allocate allocation header, OwnedMap, single leaf node, and
			// small inline pair array into one slab because all share the exact
			// same single-leaf lifetime.
			slab := &ownedMapSingleLeafSlab[K, V]{}
			alloc := &slab.alloc
			alloc.refund.Init(lease)
			alloc.refs.Store(2) // 1 for OwnedMap header + 1 for the single mapOwnedLeafNode
			out := &slab.out
			out.allocation = alloc
			out.lifetime = lifetime
			out.refs.Store(1)
			owned := &slab.owned
			owned.ownership.refs.Store(1)
			owned.ownership.allocation = alloc
			owned.ownership.lifetime = lifetime

			var items []mapPair[K, V]
			if newLen <= ownedMapSingleLeafInlineCap {
				items = slab.inline[:newLen:newLen]
			} else {
				items = make([]mapPair[K, V], newLen)
			}
			if found {
				if newLen > 1 {
					copy(items, src)
				}
				items[idx] = mapPair[K, V]{key: key, value: value}
			} else {
				copy(items[:idx], src[:idx])
				items[idx] = mapPair[K, V]{key: key, value: value}
				copy(items[idx+1:], src[idx:])
			}
			for i := range items {
				lifetime.Retain(items[i].value)
			}

			iso := newIsoID()
			owned.node = mapNode[K, V]{
				ownership: &owned.ownership,
				isoid:     iso,
				count:     newLen,
				items:     items,
			}
			out.tree = m.tree
			out.tree.isoid = iso
			out.tree.root = &owned.node
			out.tree.count = newLen
			out.tree.sealed = true
			out.tree.ownedNodes = true
			out.tree.allocationCharge = 0
			return out, nil
		}
	}
	b, err := NewOwnedMapBuilder(m, 1, lifetime, admit)
	if err != nil {
		return nil, err
	}
	if err := b.Set(key, value); err != nil {
		b.Cancel().Complete()
		return nil, err
	}
	return b.Seal(), nil
}

func (b *OwnedMapBuilder[K, V]) Set(key K, value V) error {
	if b == nil || b.out == nil || b.remaining <= 0 {
		return ErrOwnedMap
	}
	b.remaining--
	b.out.tree.Set(key, value)
	return nil
}
func (b *OwnedMapBuilder[K, V]) Delete(key K) error {
	if b == nil || b.out == nil || b.remaining <= 0 {
		return ErrOwnedMap
	}
	b.remaining--
	b.out.tree.Delete(key)
	return nil
}
func (b *OwnedMapBuilder[K, V]) Get(key K) (V, bool) {
	if b == nil || b.out == nil {
		var zero V
		return zero, false
	}
	return b.out.tree.Get(key)
}

// Seal is infallible after coarse admission. It visits newly copied nodes only;
// each unchanged child is retained by one edge. No published header is mutated.
func (b *OwnedMapBuilder[K, V]) Seal() *OwnedMap[K, V] {
	if b == nil || b.out == nil {
		return nil
	}
	m := b.out
	sealOwnedNode(m.tree.root, m.allocation, m.lifetime)
	m.tree.sealed = true
	m.refs.Store(1)
	b.out = nil
	return m
}
func sealOwnedNode[K ordered, V any](n *mapNode[K, V], a *ownedMapAllocation, lifetime OwnedValueLifetime[V]) {
	if n == nil {
		return
	}
	if n.ownership != nil && n.ownership.allocation != nil {
		// The opening owner is still retained during private preparation.
		if n.ownership.refs.Add(1) <= 1 {
			panic("cowbtree: retaining dead owned node")
		}
		return
	}
	o := n.ownership
	if o == nil {
		o = &ownedMapNode[K, V]{}
		n.ownership = o
	}
	o.allocation = a
	o.lifetime = lifetime
	o.refs.Store(1)
	a.retain()
	if n.children != nil {
		for _, child := range *n.children {
			sealOwnedNode(child, a, lifetime)
		}
	}
	for _, pair := range n.items {
		lifetime.Retain(pair.value)
	}
}

// Cancel owns no value/child edges: sealing has not happened. The borrowed
// opening cut stays live until this private successor has been discarded.
func (b *OwnedMapBuilder[K, V]) Cancel() (completion OwnedMapCompletion) {
	if b == nil || b.out == nil {
		return completion
	}
	a := b.out.allocation
	b.out.tree = Map[K, V]{}
	b.out.allocation = nil
	b.out.lifetime = nil
	b.out = nil
	a.release(&completion)
	return completion
}
func (m *OwnedMap[K, V]) Retain() {
	if m == nil || m.refs.Add(1) <= 1 {
		panic("cowbtree: retaining released owned map")
	}
}
func (m *OwnedMap[K, V]) Release() bool {
	if m == nil {
		return false
	}
	n := m.refs.Add(-1)
	if n < 0 {
		panic("cowbtree: owned map released twice")
	}
	return n == 0
}
func (m *OwnedMap[K, V]) Get(key K) (V, bool)                   { return m.tree.Get(key) }
func (m *OwnedMap[K, V]) Len() int                              { return m.tree.Len() }
func (m *OwnedMap[K, V]) Scan(visit func(K, V) bool)            { m.tree.Scan(visit) }
func (m *OwnedMap[K, V]) Ascend(pivot K, visit func(K, V) bool) { m.tree.Ascend(pivot, visit) }

// Finish is called once by the original EngineVersion work on the existing
// worker, after last Release. Failure keeps the original graph and charge and
// is never retried by error observation or another Close.
func (m *OwnedMap[K, V]) Finish() (completion OwnedMapCompletion, err error) {
	if m == nil {
		return completion, nil
	}
	if m.refs.Load() != 0 {
		return completion, ErrOwnedMap
	}
	if m.attempted {
		return completion, m.err
	}
	m.attempted = true
	if err := releaseOwnedNode(m.tree.root, &completion); err != nil {
		m.err = err
		return completion, err
	}
	a := m.allocation
	m.tree = Map[K, V]{}
	m.allocation, m.lifetime = nil, nil
	a.release(&completion)
	return completion, nil
}
func releaseOwnedNode[K ordered, V any](n *mapNode[K, V], completion *OwnedMapCompletion) error {
	if n == nil {
		return nil
	}
	o := n.ownership
	if o == nil || o.allocation == nil {
		panic("cowbtree: cleanup of unsealed node")
	}
	refs := o.refs.Add(-1)
	if refs > 0 {
		return nil
	}
	if refs < 0 {
		panic("cowbtree: owned node released twice")
	}
	if o.attempted {
		return o.err
	}
	o.attempted = true
	if n.children != nil {
		for i, child := range *n.children {
			if child == nil {
				continue
			}
			if err := releaseOwnedNode(child, completion); err != nil {
				if o.err == nil {
					o.err = err
				}
				continue
			}
			(*n.children)[i] = nil
		}
	}
	for i := range n.items {
		childCompletion, err := o.lifetime.Release(n.items[i].value)
		completion.Append(childCompletion)
		if err != nil {
			if o.err == nil {
				o.err = err
			}
			continue
		}
		var zero mapPair[K, V]
		n.items[i] = zero
	}
	if o.err != nil {
		return o.err
	}
	a := o.allocation
	if n.children != nil {
		*n.children = nil
	}
	n.items, n.children, n.ownership = nil, nil, nil
	o.allocation, o.lifetime = nil, nil
	n, o = nil, nil
	a.release(completion)
	return nil
}
