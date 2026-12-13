package collections

import (
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/cowbtree"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
)

// nativeDomainAllocator is the existing COW budget capability. It carries no
// opening cut, snapshot, engine version or collection-manager backpointer.
// The backend bridge exposes this same capability to actual native producers.
type nativeDomainAllocator interface {
	AdmitNativeBytes(uint64) (*memtable.COWExternalLease, error)
	NewNativeCOWWriter(sourceOwnerBytes uint64) (*memtable.COWWriter, error)
}

// prepareNativeDomainUpdate privately prepares an owned root-local successor.
// Input rows are borrowed only during existing COWWriter.Prepare: new payloads
// are copied once and untouched pending rows/nodes remain shared. Internal
// source Publish establishes the original root ownership, not logical database
// visibility; only the complete engine installation may expose the result.
func prepareNativeDomainUpdate(base *nativeDomainState, name string, baseRoot, interpretation uint64, policy backenddb.OrderedRootStoragePolicy, entries []memtable.COWMutation, allocator nativeDomainAllocator) (*nativeDomainState, error) {
	return prepareNativeDomainUpdateObserved(base, name, baseRoot, interpretation, policy, entries, allocator, false)
}

func prepareNativeDomainUpdateObserved(base *nativeDomainState, name string, baseRoot, interpretation uint64, policy backenddb.OrderedRootStoragePolicy, entries []memtable.COWMutation, allocator nativeDomainAllocator, reportProjection bool) (*nativeDomainState, error) {
	return prepareNativeDomainUpdateObservedWithAdmit(base, name, baseRoot, interpretation, policy, entries, allocator, nil, reportProjection, false, nil)
}

func prepareNativeDomainUpdateObservedWithAdmit(base *nativeDomainState, name string, baseRoot, interpretation uint64, policy backenddb.OrderedRootStoragePolicy, entries []memtable.COWMutation, allocator nativeDomainAllocator, admit cowbtree.OwnedMapAdmit, reportProjection, knownBrandNewKeys bool, prebuiltBulk *memtable.COWPrebuiltBulk) (*nativeDomainState, error) {
	if allocator == nil {
		return nil, backenddb.ErrNativeSemanticUnsupported
	}
	prepareOpts := memtable.COWPrepareOptions{
		KnownBrandNewKeys: knownBrandNewKeys,
		PrebuiltBulk:      prebuiltBulk,
	}
	var root *memtable.COWRoot
	var err error
	if base != nil {
		if name != base.name || interpretation != base.interpretation || baseRoot != base.baseRoot || policy != base.storagePolicy {
			return nil, backenddb.ErrNativeSemanticUnsupported
		}
		if base.pending != nil {
			root, err = base.pending.PrepareAndPublish(entries, prepareOpts, reportProjection)
			if err != nil {
				return nil, err
			}
		}
	}
	if root == nil {
		writer, werr := allocator.NewNativeCOWWriter(nativePendingSourceCharge())
		if werr != nil {
			return nil, werr
		}
		var prepared *memtable.COWPrepared
		if reportProjection {
			prepared, err = writer.PrepareNativeProjectedWithOptions(entries, prepareOpts)
		} else {
			prepared, err = writer.Prepare(entries, prepareOpts)
		}
		if err != nil {
			retirement := writer.Close()
			writer = nil
			retirement.Drain()
			return nil, err
		}
		root = prepared.Publish()
		prepared = nil
		retirement := writer.Close()
		writer = nil
		retirement.Drain()
	}
	valAlloc, _ := allocator.(nativeExternalValueAllocator)
	if valAlloc == nil && admit == nil {
		admit = func(bytes uint64) (cowbtree.OwnedMapLease, error) { return allocator.AdmitNativeBytes(bytes) }
	}
	domain, err := newNativeDomainStateWithValueAllocator(name, baseRoot, interpretation, policy, root, valAlloc, admit)
	if err != nil {
		retirement := root.Release()
		root = nil
		retirement.Drain()
		return nil, err
	}
	if base != nil {
		domain.catalogRoot = base.catalogRoot
		domain.sourceGeneration = base.sourceGeneration
		base.typed.retain()
		domain.typed = base.typed
	}
	if base != nil && base.captured != nil {
		base.captured.retain()
		domain.captured = base.captured
	}
	root = nil // original source edge transfers only after descriptor success
	return domain, nil
}
