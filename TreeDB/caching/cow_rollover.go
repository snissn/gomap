package caching

import (
	"unsafe"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
)

// cowRollover reserves the entire successor before freezing any source. The
// owner serializes it with writes; Drain runs after owner/admission release.
// Empty shards continue their existing generation rather than consuming a
// frozen-source slot or adding a useless frontier entry.
type cowRollover struct {
	cache     *cowCache
	next      *cowReadCut
	frozenSet *cowFrozenSet
	writers   []*memtable.COWWriter
	roots     []*memtable.COWRoot
	resources []*cowGenerationResources
	retired   []memtable.COWRetirement
	scratch   *memtable.COWExternalLease
	cutLease  *memtable.COWExternalLease
	old       *cowReadCut
	opening   *cowReadCut                   // native private cleanup queues before this cut leaves
	semantic  backenddb.NativeSemanticState // owned until successor adoption
	installed bool
}

func (c *cowCache) prepareRollover() (*cowRollover, error) {
	old := c.cut
	if c.closed || old == nil {
		return nil, backenddb.ErrClosed
	}
	count := 0
	for _, successor := range c.successors {
		if successor.writer != nil {
			count++
		}
	}
	// Fix the exact root endpoint while the original writer exclusion holds.
	// A WAL barrier may have installed a root-neutral suffix after the last
	// mutation. The original queue proves that suffix before the strict mark;
	// later barriers remain outside this finite captured endpoint. A refusal
	// below can leave a conservative mark, just like failed rollover preparation.
	endpoint := rootpublication.SealedPrefix{LogicalSequence: old.logicalSeq, CanonicalLSN: old.visibleCommandLSN}
	if c.prefix != nil {
		var err error
		endpoint, err = c.prefix.MarkAcceptedRootNeutralBoundary(endpoint)
		if err != nil {
			return nil, err
		}
	}
	if count == 0 && old.logicalSeq == old.frozenLogicalSeq && old.frozenCommandLSN == endpoint.CanonicalLSN {
		return nil, nil
	}
	n := len(c.writers)
	bytes := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(cowRollover{}))) +
		2*memtable.COWAllocationCharge(uint64(n)*uint64(unsafe.Sizeof((*memtable.COWWriter)(nil)))) +
		memtable.COWAllocationCharge(uint64(n)*uint64(unsafe.Sizeof((*cowGenerationResources)(nil)))) +
		memtable.COWAllocationCharge(uint64(n)*uint64(unsafe.Sizeof(memtable.COWRetirement{})))
	lease, err := c.maintenance.AcquireExternal(bytes)
	if err != nil {
		return nil, err
	}
	p := &cowRollover{cache: c, scratch: lease, writers: make([]*memtable.COWWriter, n), roots: make([]*memtable.COWRoot, n), resources: make([]*cowGenerationResources, n), retired: make([]memtable.COWRetirement, n)}
	totalFrozen := len(old.frozen) + count
	p.cutLease, err = c.maintenance.AcquireExternal(cowCutCharge(n, totalFrozen))
	if err != nil {
		return p, err
	}
	if totalFrozen > 0 {
		p.frozenSet, err = admitCOWFrozenSet(c.maintenance, len(old.frozen), totalFrozen)
		if err != nil {
			return p, err
		}
	}
	// These exact empty writers/roots were constructed before first dirty
	// acceptance. They remain cache-owned on every refusal and retry.
	for i, successor := range c.successors {
		p.writers[i], p.roots[i], p.resources[i] = successor.writer, successor.root, successor.resources
	}
	if old.semanticRootSet != nil {
		p.opening = c.retainCut()
		if p.opening == nil {
			return p, backenddb.ErrClosed
		}
		p.semantic, err = old.semanticRootSet.PrepareRollover()
		if err != nil {
			return p, err
		}
		if p.semantic == nil {
			return p, backenddb.ErrNativeSemanticUnsupported
		}
	}
	// Source cardinality was admitted with the first dirty preparation. Freeze
	// keeps the standalone retirement checks but requires no new cache source.
	for i, w := range p.writers {
		if w != nil {
			if err := c.writers[i].Freeze(); err != nil {
				return p, err
			}
		}
	}
	next := &cowReadCut{visibleCommandLSN: endpoint.CanonicalLSN, logicalSeq: old.logicalSeq, frozenLogicalSeq: old.logicalSeq, frozenCommandLSN: endpoint.CanonicalLSN, frozenSemanticRootSet: old.semanticRootSet, semanticRootSet: p.semantic, cache: c, lease: p.cutLease, basis: old.basis, frozenSet: p.frozenSet}
	next.refs.Store(1)
	p.frozenSet = nil
	next.initShards(n)
	if next.frozenSet != nil {
		next.frozen = next.frozenSet.tables
	}
	next.basis.retain()
	p.semantic = nil // next adopts the returned active successor exactly once
	if next.frozenSemanticRootSet != nil {
		next.frozenSemanticRootSet.Retain()
	}
	copy(next.frozen, old.frozen)
	for i := range next.frozen {
		if !next.frozen[i].root.Retain() {
			panic("lost COW frozen rollover root")
		}
	}
	for i, table := range old.shards {
		next.shards[i] = table
		if p.writers[i] == nil {
			if !table.root.Retain() {
				panic("lost empty COW rollover root")
			}
			continue
		}
		if !table.root.Retain() {
			panic("lost COW rollover source")
		}
		next.frozen = append(next.frozen, table)
		if !p.roots[i].Retain() {
			panic("lost parked COW successor root")
		}
		next.shards[i] = cowTable{shard: i, root: p.roots[i], resources: p.resources[i], history: c.generationBase}
	}
	if next.frozenSet != nil {
		next.frozenSet.tables = next.frozen
	}
	next.buildDomains()
	p.next = next
	return p, nil
}

func (p *cowRollover) install() {
	c := p.cache
	c.rollovers.Add(1)
	for i, w := range p.writers {
		if w != nil {
			p.retired[i] = c.writers[i].Close()
			c.writers[i] = w
			c.successors[i] = cowRawSuccessor{}
		}
	}
	c.cutMu.Lock()
	old := c.cut
	c.cut = p.next
	c.activeCuts.Add(1)
	c.liveCut.Store(p.next)
	if old.refs.Add(-1) == 0 {
		p.old = old
	}
	c.cutMu.Unlock()
	p.installed = true
}

func (p *cowRollover) drain() error {
	if p == nil {
		return nil
	}
	var cleanupErr error
	cache, opening, next, old := p.cache, p.opening, p.next, p.old
	p.cache, p.opening, p.next, p.old = nil, nil, nil, nil
	p.resources = nil // roots own these; end aliases before their final callbacks
	if p.installed {
		// The installed cut owns these edges; the preparation only borrowed them.
		next = nil
		p.cutLease = nil
		// End preparation writer aliases: the cache now owns those writers.
		clear(p.writers)
		for i, root := range p.roots {
			if root != nil {
				p.roots[i] = nil
				retired := root.Release() // original parked edge; Next owns its separate edge
				root = nil
				retired.Drain()
			}
		}
		for i := range p.retired {
			p.retired[i].Drain()
		}
		if old != nil {
			cleanupErr = old.drain()
			old = nil
		}
	} else {
		if next != nil {
			// A completely prepared but unpublished successor owns all its raw
			// and semantic edges. Do not release the new roots a second time below.
			clear(p.roots)
			shards, frozen, frozenSet := next.shards, next.frozen, next.frozenSet
			next.shards, next.frozen, next.frozenSet = nil, nil, nil
			clear(next.sources)
			clear(next.domains)
			next.sources, next.domains = nil, nil
			next.domainsCache.Store(nil)
			drainCOWTables(shards)
			if frozenSet != nil {
				frozenSet.release()
			} else {
				drainCOWTables(frozen)
			}
			clear(next.inlineShards[:])
			basis := next.basis
			next.basis = nil
			cleanupErr = basis.release()
			cache.releasePrivateSemanticState(next)
			next.lease, next.cache = nil, nil
			next = nil
		}
		if p.frozenSet != nil {
			frozenSet := p.frozenSet
			p.frozenSet = nil
			frozenSet.release()
		}
		// The cache still owns the actual parked successors. Only Next's
		// separately retained edges above were private to this attempt.
		clear(p.roots)
		clear(p.writers)
		if p.semantic != nil {
			record := p.semantic.Release()
			p.semantic = nil
			cache.semanticMu.Lock()
			cache.enqueueSemanticLocked(record)
			cache.semanticMu.Unlock()
			cache.wakeSemanticCleanup()
		}
		lease := p.cutLease
		p.cutLease = nil
		lease.Close()
	}
	// End all preparation aliases before either containing-owner refund. The
	// retained opening cut survives every private semantic cleanup enqueue.
	scratch := p.scratch
	p.scratch = nil
	p.writers, p.roots, p.resources, p.retired = nil, nil, nil, nil
	if opening != nil {
		cleanupErr = joinCOWCleanupError(cleanupErr, cache.releaseCut(opening))
		opening = nil
	}
	cache, p = nil, nil
	scratch.Close()
	return cleanupErr
}
