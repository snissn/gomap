package collections

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/snissn/gomap/TreeDB/batch"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/cowbtree"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
)

// nativeBuildAllocation spends only the original accepted construction
// promise. Children contain the existing budget/charge, with no parent/Work
// backpointer. Constructors borrow this capability only while preparing private
// headers; published successors retain the original bare budget capabilities.
type nativeBuildAllocation struct {
	backenddb.NativeSemanticAllocator
	parent *memtable.COWExternalLease
	floor  uint64
}

func (a *nativeBuildAllocation) AdmitNativeBytes(n uint64) (*memtable.COWExternalLease, error) {
	lease, err := a.parent.SplitNativeBytes(n, a.floor)
	if err != nil {
		return nil, fmt.Errorf("collections: native build split bytes=%d floor=%d: %w", n, a.floor, err)
	}
	return lease, nil
}

// nativeEngineBuild is the captured state's original sparse physical ledger.
// It owns exact domain edges, never an EngineVersion, Snapshot, group, or cache
// ancestor. Failed partials and the first failure stay here without replay.
// This construction helper is not the complete NativeSemanticState build: the
// original system-catalog and durable-resource closure must join the same group
// before any caller may activate the higher-level interface.
type nativeEngineBuild struct {
	typed                []nativeTypedBuildWork
	typedResources       *rootpublication.StableResourceSetBuilder
	typedClosure         *rootpublication.StableResourceSet
	typedRequirements    rootpublication.StableLogicalObligationRequirements
	domains              []*nativeDomainBuild
	built                []nativeBuiltDomain
	catalog              *nativeDomainBuild
	catalogBuilt         nativeBuiltDomain
	sharedDelta          *batch.Batch
	sharedDeltaEntries   int
	sharedDeltaCharge    uint64
	singleHandoffPromise uint64
	allocation           nativeBuildAllocation
	collections          int
	handoffs             int
	partial              *nativeEngineVersion
	failure              error
	started              bool
	complete             bool
	refund               *cowbtree.OwnedMapRefund
}

func nativeEngineBuildMaxSourceEntries(captured *nativeEngineVersion, target uint64) int {
	maxEntries := 0
	scanNativeBuildCollections(captured, target, func(id uint64, c *nativeCollectionState) bool {
		domainSet := c.pending
		if id == target {
			domainSet = c.domains
		}
		domainSet.Scan(func(_ string, d *nativeDomainState) bool {
			if d.baseRoot == 0 {
				sources := 0
				if d.pending != nil && d.pending.Len() > 0 {
					sources++
				}
				for pos := d.captured; pos != nil; pos = pos.older {
					if pos.source != nil && pos.source.root != nil && pos.source.root.Len() > 0 {
						sources++
					}
				}
				if sources <= 1 {
					return true
				}
			}
			if d.pending != nil {
				if n := d.pending.Len(); n > maxEntries {
					maxEntries = n
				}
			}
			for pos := d.captured; pos != nil; pos = pos.older {
				if pos.source != nil && pos.source.root != nil {
					if n := pos.source.root.Len(); n > maxEntries {
						maxEntries = n
					}
				}
			}
			return true
		})
		return true
	})
	return maxEntries
}

func nativeSharedDeltaCharge(entries int) uint64 {
	return memtable.COWAllocationCharge(uint64(unsafe.Sizeof(batch.Batch{}))) +
		memtable.COWAllocationCharge(uint64(entries)*uint64(unsafe.Sizeof(batch.Entry{})))
}

// prepareNativeEngineBuild reserves all domain scratch and BOTH sparse
// successors before changing the original ledger. Only the initial capacity
// refusal proves that no allocation/ledger mutation has started. Every later
// fallible constructor is preceded by adoption into captured.build.
func prepareNativeEngineBuild(captured *nativeEngineVersion) (*nativeEngineBuild, error) {
	return prepareNativeEngineBuildAt(captured, nil, nil, nil)
}
func prepareNativeEngineBuildAt(captured *nativeEngineVersion, basis *backenddb.Snapshot, capture *backenddb.StableResourceCaptureLease, group *backenddb.RootPublicationBuildGroup) (*nativeEngineBuild, error) {
	return prepareNativeEngineBuildForCompaction(captured, basis, capture, group, nil)
}
func prepareNativeEngineBuildForCompaction(captured *nativeEngineVersion, basis *backenddb.Snapshot, capture *backenddb.StableResourceCaptureLease, group *backenddb.RootPublicationBuildGroup, operation *nativeColumnCompaction) (*nativeEngineBuild, error) {
	var target uint64
	if operation != nil {
		target = operation.target
	}

	if captured == nil || captured.maintenance == nil || captured.allocator == nil {
		return nil, backenddb.ErrNativeSemanticUnsupported
	}
	if captured.build != nil {
		if captured.build.failure != nil {
			return captured.build, captured.build.failure
		}
		return captured.build, backenddb.ErrNativeSemanticUnsupported
	}
	promise, collections, domains, err := nativeHandoffCapacityForCompaction(captured, target)
	if err != nil {
		return nil, err
	}
	bytes, floor, err := nativeEngineBuildCapacity(domains, captured.allocator.Limits().MaxSources, promise)
	if err != nil {
		return nil, err
	}
	keys, err := nativeEngineRootDescriptorKeyChargeForCompaction(captured, target)
	if err != nil || keys > ^uint64(0)-bytes {
		return nil, memtable.ErrCOWCapacity
	}
	bytes, floor = bytes+keys, floor+keys
	typedBytes, typedFloor, typedCollections, _, err := nativeTypedBuildCapacityForCompaction(captured, basis, target)
	if err != nil {
		return nil, err
	}
	if typedBytes > ^uint64(0)-bytes {
		return nil, memtable.ErrCOWCapacity
	}
	bytes += typedBytes
	if err = nativeTypedCheckedAdd(&floor, typedFloor); err != nil {
		return nil, err
	}
	// Catalog-only flushes can follow typed physical handoff. Reserve exact
	// captured-schema projection before installing any ledger or allocating
	// replacement metadata images in the original bounded catalog batch.
	catalogBytes, err := nativeCatalogProjectionCapacity(captured)
	if err != nil {
		return nil, err
	}
	if err = nativeTypedCheckedAdd(&bytes, catalogBytes); err != nil {
		return nil, err
	}
	if err = nativeTypedCheckedAdd(&floor, catalogBytes); err != nil {
		return nil, err
	}
	if operation != nil {
		if err := operation.ctx.Err(); err != nil {
			return nil, backenddb.NativeSemanticBuildRetryableRefusal{Cause: err}
		}
	}
	sharedEntries := 0
	var sharedCharge uint64
	if domains > 0 {
		maxSource := nativeEngineBuildMaxSourceEntries(captured, target)
		if maxSource > nativeBuildBatchEntries {
			entrySize := uint64(unsafe.Sizeof(batch.Entry{}))
			budgetEntries := (captured.maintenance.Limits().MaxInFlightBytes / 16) / entrySize
			capEntries := min(uint64(maxSource), uint64(nativeBuildMaxBatchEntries), budgetEntries)
			if capEntries > nativeBuildBatchEntries {
				sharedEntries = int(capEntries)
			}
		}
	}
	var lease *memtable.COWExternalLease
	for {
		sharedCharge = 0
		if sharedEntries > nativeBuildBatchEntries {
			c := nativeSharedDeltaCharge(sharedEntries)
			if c <= ^uint64(0)-bytes && c <= ^uint64(0)-floor {
				sharedCharge = c
			} else {
				sharedEntries = 0
			}
		} else {
			sharedEntries = 0
		}
		lease, err = captured.maintenance.AdmitNativeBytes(bytes + sharedCharge)
		if err == nil || sharedEntries == 0 || !errors.Is(err, memtable.ErrCOWCapacity) {
			break
		}
		sharedEntries /= 2
		if sharedEntries <= nativeBuildBatchEntries {
			sharedEntries = 0
		}
	}
	if err != nil {
		err = fmt.Errorf("collections: native build reservation bytes=%d floor=%d typed_bytes=%d typed_floor=%d: %w", bytes, floor, typedBytes, typedFloor, err)
		if errors.Is(err, memtable.ErrCOWCapacity) {
			return nil, backenddb.NativeSemanticBuildRetryableRefusal{Cause: err}
		}
		return nil, err
	}
	floor += sharedCharge
	if operation != nil {
		if err := operation.ctx.Err(); err != nil {
			// The reservation is still private: no original build or output
			// exists, so cancellation can refund it without a partial failure.
			lease.Close()
			return nil, backenddb.NativeSemanticBuildRetryableRefusal{Cause: err}
		}
	}
	var sharedDelta *batch.Batch
	if sharedEntries > nativeBuildBatchEntries {
		sharedDelta = batch.NewBoundedRetainingLargeEntries(nil, int(^uint(0)>>1), sharedEntries)
	}
	refund := new(cowbtree.OwnedMapRefund)
	refund.Init(lease)
	b := &nativeEngineBuild{
		domains:              make([]*nativeDomainBuild, 0, domains),
		built:                make([]nativeBuiltDomain, 0, domains),
		collections:          collections,
		sharedDelta:          sharedDelta,
		sharedDeltaEntries:   sharedEntries,
		sharedDeltaCharge:    sharedCharge,
		singleHandoffPromise: promise / 2,
		allocation:           nativeBuildAllocation{NativeSemanticAllocator: captured.maintenance, parent: lease, floor: floor},
		refund:               refund,
	}
	captured.build = b
	if operation != nil {
		// From adoption onward the original ledger must finish or retain its
		// genuine construction failure. Caller cancellation cannot abandon it,
		// including during the scanner that precedes replacement assets.
		operation.ctx = context.WithoutCancel(operation.ctx)
	}
	admit := func(n uint64) (cowbtree.OwnedMapLease, error) { return b.allocation.AdmitNativeBytes(n) }
	if nativeCatalogHasPending(captured.catalog) {
		source := captured.catalog
		if source.name != nativeCatalogDomainName || source.baseRoot != 0 || source.interpretation != 1 || source.storagePolicy != 0 {
			b.failure = backenddb.ErrNativeSemanticUnsupported
			return b, b.failure
		}
		b.catalog, err = newNativeDomainBuild(source, captured.allocator.Limits().MaxSources, admit)
		if err != nil {
			b.failure = err
			return b, err
		}
		b.catalog.catalog = true
		boundary := source.pending
		if boundary == nil {
			boundary = source.captured.source.root
		}
		b.catalogBuilt = nativeBuiltDomain{name: nativeCatalogDomainName, interpretation: 1, boundary: boundary}
	}
	scanNativeBuildCollections(captured, target, func(id uint64, c *nativeCollectionState) bool {
		if c.incarnation != id {
			b.failure = backenddb.ErrNativeSemanticUnsupported
			return false
		}
		domainSet := c.pending
		if id == target {
			domainSet = c.domains
		}
		domainSet.Scan(func(name string, d *nativeDomainState) bool {
			if len(b.domains) == cap(b.domains) || name != d.name {
				b.failure = backenddb.ErrNativeSemanticUnsupported
				return false
			}
			work, err := newNativeDomainBuild(d, captured.allocator.Limits().MaxSources, admit)
			if work != nil {
				b.domains = append(b.domains, work)
			}
			if err != nil {
				b.failure = err
				return false
			}
			boundary := d.pending
			if boundary == nil && d.captured != nil {
				boundary = d.captured.source.root
			}
			b.built = append(b.built, nativeBuiltDomain{
				collection: id, interpretation: d.interpretation, name: d.name,
				oldBaseRoot: d.baseRoot, oldCatalogRoot: d.catalogRoot, root: d.baseRoot, boundary: boundary, typedBoundary: d.typed,
				empty: boundary == nil, physicalOnly: id == target && nativeTypedPhysicalDomain(name),
				rootKey: systemCollectionRootPrefix + c.schema.meta.Name + "/" + name,
			})
			if index, ok := strings.CutPrefix(name, "vector-index/"); ok {
				result := &b.built[len(b.built)-1]
				result.vectorVersionKey = nativeVectorVersionKey(c.schema.meta.Name, index)
				result.vectorVersionValue = nativeVectorVersionRecord(d.interpretation, d.sourceGeneration)
			}

			if name == "primary" {
				result := &b.built[len(b.built)-1]
				result.generationKey = systemCollectionDocumentGenerationKey(c.schema.meta.Name)
				binary.BigEndian.PutUint64(result.generationValue[:], c.documentGeneration)
			}
			return true
		})
		return b.failure == nil
	})
	if b.failure == nil {
		err = b.prepareTypedForCompaction(captured, typedCollections, basis, capture, group, operation)
		if err != nil {
			return b, err
		}
	}
	return b, b.failure
}

// nativeEngineBuildCapacity uses the SAME constructor charges and independent
// lease headers. floor is retained original ledger storage, not capacity that
// child constructors can consume. The enclosing parent adds its own lease
// header once through AdmitNativeBytes.
func nativeEngineBuildCapacity(domains, maxSources int, handoff uint64) (total, floor uint64, err error) {
	if domains < 0 || maxSources <= 0 {
		return 0, 0, memtable.ErrCOWCapacity
	}
	floor = memtable.COWAllocationCharge(uint64(unsafe.Sizeof(nativeEngineBuild{}))) +
		memtable.COWAllocationCharge(uint64(unsafe.Sizeof(cowbtree.OwnedMapRefund{})))
	for _, item := range [2]uint64{uint64(unsafe.Sizeof((*nativeDomainBuild)(nil))), uint64(unsafe.Sizeof(nativeBuiltDomain{}))} {
		if uint64(domains) > ^uint64(0)/item {
			return 0, 0, memtable.ErrCOWCapacity
		}
		bytes := memtable.COWAllocationCharge(uint64(domains) * item)
		if bytes > ^uint64(0)-floor {
			return 0, 0, memtable.ErrCOWCapacity
		}
		floor += bytes
	}
	child, err := nativeDomainBuildCharge(maxSources)
	if err != nil {
		return 0, 0, err
	}
	child = memtable.COWAllocationCharge(child)
	header := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(memtable.COWExternalLease{})))
	if child > ^uint64(0)-header || uint64(domains) > (^uint64(0)-floor)/(child+header) {
		return 0, 0, memtable.ErrCOWCapacity
	}
	total = floor + uint64(domains)*(child+header)
	if handoff > ^uint64(0)-total {
		return 0, 0, memtable.ErrCOWCapacity
	}
	return total + handoff, floor, nil
}

func (b *nativeEngineBuild) materializeDomains(group nativeOrderedRootBuilder, names *cowbtree.OwnedMap[string, *nativeCollectionState]) error {
	if b.failure != nil {
		return b.failure
	}
	if b.started || group == nil {
		return fmt.Errorf("native materialize admission started=%t group_nil=%t: %w", b.started, group == nil, backenddb.ErrNativeSemanticUnsupported)
	}
	b.started = true
	defer func() {
		// Catalog or ordinary-domain failure can precede all typed work. Drop
		// every borrowed input while preserving the original output custody.
		for _, input := range b.typed {
			if input.work != nil {
				input.work.input = nativeTypedMaterializeInput{}
			}
		}
	}()
	if len(b.domains) != 0 {
		if _, ok := group.(nativeSystemRootBuilder); !ok {
			b.failure = fmt.Errorf("native materialize system-builder capability: %w", backenddb.ErrNativeSemanticUnsupported)
			return b.failure
		}
	}
	if b.catalog != nil {
		if _, err := b.catalog.materializeWithCatalog(group, names); err != nil {
			b.failure = fmt.Errorf("native materialize catalog: %w", err)
			return b.failure
		}
	}
	eligible := make([]int, 0, len(b.domains))
	for i := range b.domains {
		if b.hasTypedCollection(b.built[i].collection) && nativeTypedPhysicalDomain(b.built[i].name) {
			continue
		}
		eligible = append(eligible, i)
	}
	workers := 1
	if len(eligible) > 1 {
		if concurrentBuilder, ok := group.(nativeConcurrentOrderedRootBuilder); ok && concurrentBuilder.SupportsConcurrentNativeOrderedRootBuilds() {
			workers = min(len(eligible), max(1, runtime.GOMAXPROCS(0)))
		}
	}
	if workers <= 1 {
		for _, i := range eligible {
			root, err := b.domains[i].materializeWithDelta(group, b.sharedDelta, b.sharedDeltaEntries)
			if err != nil {
				b.failure = fmt.Errorf("native materialize domain index=%d collection=%d: %w", i, b.built[i].collection, err)
				return b.failure
			}
			b.built[i].root = root
			binary.BigEndian.PutUint64(b.built[i].rootValue[:], root)
		}
	} else {
		errs := make([]error, len(eligible))
		var next atomic.Int64
		var failed atomic.Bool
		var wg sync.WaitGroup
		wg.Add(workers)
		for w := 0; w < workers; w++ {
			go func() {
				defer wg.Done()
				for {
					pos := int(next.Add(1) - 1)
					if pos >= len(eligible) || failed.Load() {
						return
					}
					idx := eligible[pos]
					// Parallel workers never share b.sharedDelta (each domain uses its
					// own pre-admitted work.delta) and write strictly to disjoint slots.
					root, err := b.domains[idx].materialize(group)
					if err != nil {
						errs[pos] = fmt.Errorf("native materialize domain index=%d collection=%d: %w", idx, b.built[idx].collection, err)
						failed.Store(true)
						return
					}
					b.built[idx].root = root
					binary.BigEndian.PutUint64(b.built[idx].rootValue[:], root)
				}
			}()
		}
		wg.Wait()
		for _, err := range errs {
			if err != nil {
				b.failure = err
				return b.failure
			}
		}
	}
	if b.sharedDelta != nil {
		b.sharedDelta.CloseWithoutPooling()
		b.sharedDelta = nil
		b.sharedDeltaEntries = 0
		if b.sharedDeltaCharge != 0 {
			if b.sharedDeltaCharge > b.allocation.floor {
				b.failure = fmt.Errorf("native materialize shared delta exceeds floor: %w", memtable.ErrCOWCapacity)
				return b.failure
			}
			floor := b.allocation.floor - b.sharedDeltaCharge
			if err := b.allocation.parent.ShrinkNativeBytes(b.sharedDeltaCharge, floor); err != nil {
				b.failure = fmt.Errorf("native materialize shared delta shrink: %w", err)
				return b.failure
			}
			b.allocation.floor = floor
			b.sharedDeltaCharge = 0
		}
	}
	if len(b.typed) != 0 {
		physical, ok := group.(*backenddb.RootPublicationBuildGroup)
		if !ok {
			b.failure = fmt.Errorf("native materialize typed-group capability: %w", backenddb.ErrNativeSemanticUnsupported)
			return b.failure
		}
		if err := b.materializeTyped(physical); err != nil {
			b.failure = fmt.Errorf("native materialize typed: %w", err)
			return b.failure
		}
	}
	if err := b.materializeRootDescriptors(group); err != nil {
		b.failure = fmt.Errorf("native materialize root descriptors: %w", err)
		return b.failure
	}
	if len(b.typed) != 0 {
		// All synchronous materialization, codec Close, resource validation and
		// root construction have ended. Only retained outputs and the original
		// two handoff promises survive. Do not keep the operation peak charged
		// until this captured engine's asynchronous last-reference cleanup: a
		// following checkpoint needs the SAME sequential workspace again.
		var workspace uint64
		for _, input := range b.typed {
			workspace = max(workspace, input.workspace)
		}
		if workspace > b.allocation.floor {
			b.failure = fmt.Errorf("native materialize workspace exceeds floor: %w", memtable.ErrCOWCapacity)
			return b.failure
		}
		for _, input := range b.typed {
			input.work.input = nativeTypedMaterializeInput{}
		}
		floor := b.allocation.floor - workspace
		if err := b.allocation.parent.ShrinkNativeBytes(workspace, floor); err != nil {
			b.failure = fmt.Errorf("native materialize workspace shrink: %w", err)
			return b.failure
		}
		b.allocation.floor = floor
	}
	b.complete = true
	return nil
}

func (b *nativeEngineBuild) prepareHandoff(latest *nativeEngineVersion) (*nativeEngineVersion, error) {
	if b.failure != nil {
		return nil, b.failure
	}
	if !b.complete || b.handoffs == 2 || latest == nil {
		return nil, backenddb.ErrNativeSemanticUnsupported
	}
	b.handoffs++
	var catalog *nativeBuiltDomain
	if b.catalog != nil {
		catalog = &b.catalogBuilt
	}
	next, err := prepareNativeEngineHandoffWithCatalog(latest, b.built, b.collections, catalog, &b.allocation)
	if err != nil {
		b.partial, b.failure = next, err
		return nil, err // partial belongs to this original, never the caller
	}
	// Release unused credit from the completed handoff immediately so the
	// maintenance budget is not held hostage until asynchronous last-reference
	// cleanup drains this captured engine version.
	if b.allocation.parent != nil {
		retained := b.allocation.floor
		if b.handoffs < 2 && b.singleHandoffPromise <= ^uint64(0)-retained {
			retained += b.singleHandoffPromise
		} else if b.handoffs < 2 {
			retained = ^uint64(0)
		}
		if retained != ^uint64(0) {
			if shrinkErr := b.allocation.parent.ShrinkToNativeFloor(retained); shrinkErr != nil {
				b.partial, b.failure = next, shrinkErr
				return nil, shrinkErr
			}
		}
	}
	return next, nil
}

func (b *nativeEngineBuild) completeHandoff() {
	if b == nil || b.failure != nil || !b.complete || b.allocation.parent == nil {
		return
	}
	b.handoffs = 2
	_ = b.allocation.parent.ShrinkToNativeFloor(b.allocation.floor)
}

// finish runs before the containing Engine's directories can drop any source
// edge. Returned receipts cannot refund until its caller clears e.build and
// every containing work slot. A failed original ledger is never destructed.
func (b *nativeEngineBuild) finish() (done cowbtree.OwnedMapCompletion, err error) {
	if b.failure != nil {
		return done, b.failure
	}
	if len(b.typed) != 0 {
		for i := range b.built {
			b.built[i].typedMeta = nil
		}
		for i := range b.typed {
			work := b.typed[i].work
			child, e := work.release()
			done.Append(child)
			if e != nil {
				b.failure = e
				return done, e
			}
			b.typed[i] = nativeTypedBuildWork{}
			work = nil
		}
		b.typed = nil
	}
	if b.typedResources != nil {
		if err = b.typedResources.AbandonWithError(); err != nil {
			b.failure = err
			return done, err
		}
		b.typedResources = nil
	}
	if b.typedClosure != nil {
		if err = b.typedClosure.ReleaseWithError(); err != nil {
			b.failure = err
			return done, err
		}
		b.typedClosure = nil
	}
	b.typedRequirements = rootpublication.StableLogicalObligationRequirements{}
	clear(b.built)
	b.built = nil
	b.catalogBuilt = nativeBuiltDomain{}
	if b.catalog != nil {
		child, err := b.catalog.finish()
		done.Append(child)
		if err != nil {
			b.failure = err
			return done, err
		}
		b.catalog = nil
	}
	for i, work := range b.domains {
		child, err := work.finish()
		done.Append(child)
		if err != nil {
			b.failure = err
			return done, err
		}
		b.domains[i] = nil
		work = nil
	}
	if b.sharedDelta != nil {
		b.sharedDelta.CloseWithoutPooling()
		b.sharedDelta = nil
		b.sharedDeltaEntries = 0
		b.sharedDeltaCharge = 0
	}
	b.domains = nil
	b.allocation = nativeBuildAllocation{}
	refund := b.refund
	b.refund = nil
	done.Append(refund.Completion())
	return done, nil
}
