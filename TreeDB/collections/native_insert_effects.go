package collections

import (
	"unsafe"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
	"github.com/snissn/gomap/TreeDB/internal/txnhistory"
	"github.com/snissn/gomap/TreeDB/node"
)

func trimCollectionDomainPrefix(root, name string) string {
	if len(root) > len(name) && root[len(name)] == '/' && root[:len(name)] == name {
		return root[len(name)+1:]
	}
	return root
}

// extractNativeInsertEffects adapts the maintained immutable insert plan, not
// the mutable collection publisher. Input backing remains owned by the original
// staged transaction through CommitNative. Only COW Prepare copies final rows.
// Extra backing is admitted on that same original staging receipt before make.
//
// Index eligibility remains fenced until captured probes, unique range absence
// and singleton/composite replay consume these same complete root effects.
func extractNativeInsertEffects(name string, incarnation uint64, plan *directBufferedInsertPlan, primary []memtable.COWMutation, admit func(uint64) error, typedMeta ...CollectionMeta) ([]nativeJSONDomainChange, []txnhistory.Effect, error) {
	var metaPtr *CollectionMeta
	if len(typedMeta) != 0 {
		metaPtr = &typedMeta[0]
	}
	return extractNativeInsertEffectsAndTextPtr(name, incarnation, plan, primary, admit, nil, metaPtr)
}

// Ordinary rows supply the already prepared text domains so the complete ordered
// effect image and additional-domain descriptors each have one original backing.
// Legacy callers retain the wrapper and their existing secondary-domain rules.
func extractNativeInsertEffectsAndText(name string, incarnation uint64, plan *directBufferedInsertPlan, primary []memtable.COWMutation, admit func(uint64) error, text []nativeJSONDomainChange, meta ...CollectionMeta) ([]nativeJSONDomainChange, []txnhistory.Effect, error) {
	var metaPtr *CollectionMeta
	if len(meta) != 0 {
		metaPtr = &meta[0]
	}
	return extractNativeInsertEffectsAndTextPtr(name, incarnation, plan, primary, admit, text, metaPtr)
}

func extractNativeInsertEffectsAndTextPtr(name string, incarnation uint64, plan *directBufferedInsertPlan, primary []memtable.COWMutation, admit func(uint64) error, text []nativeJSONDomainChange, meta *CollectionMeta) ([]nativeJSONDomainChange, []txnhistory.Effect, error) {
	if plan == nil || len(plan.rootNames) != len(plan.policies) || len(primary) != len(plan.primaryEntries) || admit == nil {
		return nil, nil, backenddb.ErrNativeSemanticUnsupported
	}
	roots, extra := 0, 0
	count := func(n int) bool {
		if n == 0 {
			return true
		}
		if n > int(^uint(0)>>1)-extra {
			return false
		}
		extra += n
		roots++
		return true
	}
	if !count(len(plan.templateEntries)) || !count(len(plan.indexStateEntries)) {
		return nil, nil, memtable.ErrCOWCapacity
	}
	for _, secondary := range plan.secondaryRootPlans {
		if secondary.runtimeIdx < 0 || !count(len(secondary.entries)) {
			return nil, nil, memtable.ErrCOWCapacity
		}
	}
	textEffects := 0
	for _, change := range text {
		if len(change.entries) == 0 {
			continue
		}
		if meta == nil || nativeTextDomainNumber(*meta, change.name) == 0 {
			return nil, nil, backenddb.ErrNativeSemanticUnsupported
		}
		textEffects++
	}
	limit := int(^uint(0) >> 1)
	if extra > limit-len(primary) || textEffects > limit-len(primary)-extra || len(text) > limit-roots {
		return nil, nil, memtable.ErrCOWCapacity
	}
	totalEffects := len(primary) + extra + textEffects
	preCollapse := totalEffects > txnhistory.MaxJournalCapacity
	effectAllocCount := totalEffects
	if preCollapse {
		effectAllocCount = roots + textEffects
		if len(plan.primaryEntries) > 0 {
			effectAllocCount++
		}
	}
	// Original no-index callers retain their existing primary allowance. Every
	// enlarged final backing is admitted in full before make; no earlier backing
	// is refunded. Text row payloads already belong to their original stage.
	if roots+len(text) > 0 {
		var totalCharge uint64
		addArrayCharge := func(n int, size uint64) bool {
			if n < 0 || size == 0 || uint64(n) > ^uint64(0)/size {
				return false
			}
			c := memtable.COWAllocationCharge(uint64(n) * size)
			if c > ^uint64(0)-totalCharge {
				return false
			}
			totalCharge += c
			return true
		}
		if !addArrayCharge(roots+len(text), uint64(unsafe.Sizeof(nativeJSONDomainChange{}))) ||
			!addArrayCharge(effectAllocCount, uint64(unsafe.Sizeof(txnhistory.Effect{}))) {
			return nil, nil, memtable.ErrCOWCapacity
		}
		if extra > 0 && !addArrayCharge(extra, uint64(unsafe.Sizeof(memtable.COWMutation{}))) {
			return nil, nil, memtable.ErrCOWCapacity
		}
		if err := admit(totalCharge); err != nil {
			return nil, nil, err
		}
	}
	var additional []nativeJSONDomainChange
	if roots+len(text) > 0 {
		additional = make([]nativeJSONDomainChange, 0, roots+len(text))
	}
	var mutationSlab []memtable.COWMutation
	if extra > 0 {
		mutationSlab = make([]memtable.COWMutation, extra)
	}
	mutationOff := 0
	var effects []txnhistory.Effect
	if preCollapse {
		effects = make([]txnhistory.Effect, 0, effectAllocCount)
	} else {
		effects = make([]txnhistory.Effect, totalEffects)
	}
	appendCapacityBarrier := func(ns txnhistory.Namespace) {
		for _, existing := range effects {
			if existing.Namespace == ns {
				return
			}
		}
		effects = append(effects, txnhistory.Effect{Namespace: ns, Kind: txnhistory.CapacityBarrierEffect})
	}
	namespace := func(domain uint64) txnhistory.Namespace {
		return txnhistory.Namespace{Kind: txnhistory.CollectionNamespace, Collection: incarnation, Domain: domain, Interpretation: 1}
	}
	primaryNS := namespace(1)
	if preCollapse {
		for i, row := range plan.primaryEntries {
			pm := &primary[i]
			pm.Key = row.key
			pm.Value = row.value
			pm.Ptr = row.ptr
			pm.Flags = row.flags
		}
		if len(plan.primaryEntries) > 0 {
			appendCapacityBarrier(primaryNS)
		}
	} else {
		for i, row := range plan.primaryEntries {
			pm := &primary[i]
			pm.Key = row.key
			pm.Value = row.value
			pm.Ptr = row.ptr
			pm.Flags = row.flags
			ef := &effects[i]
			ef.Namespace = primaryNS
			ef.Kind = txnhistory.PointEffect
			ef.Key = row.key
		}
	}
	effectOff := len(primary)
	appendRows := func(root string, domain uint64, rows []directBufferedRootEntry) {
		n := len(rows)
		if n == 0 {
			return
		}
		ns := namespace(domain)
		entries := mutationSlab[mutationOff : mutationOff+n : mutationOff+n]
		mutationOff += n
		if preCollapse {
			for i, row := range rows {
				em := &entries[i]
				em.Key = row.key
				em.Value = row.value
				em.Ptr = row.ptr
				em.Flags = row.flags
			}
			appendCapacityBarrier(ns)
		} else {
			dst := effects[effectOff : effectOff+n]
			for i, row := range rows {
				em := &entries[i]
				em.Key = row.key
				em.Value = row.value
				em.Ptr = row.ptr
				em.Flags = row.flags
				ef := &dst[i]
				ef.Namespace = ns
				ef.Kind = txnhistory.PointEffect
				ef.Key = row.key
			}
			effectOff += n
		}
		additional = append(additional, nativeJSONDomainChange{name: trimCollectionDomainPrefix(root, name), policy: nativeInsertRootPolicy(plan, root), domain: domain, entries: entries})
	}
	appendRows(plan.templateRootName, 2, plan.templateEntries)
	appendRows(plan.indexStateRootName, 3, plan.indexStateEntries)
	secondaryDomain := func(index int) uint64 {
		if meta != nil {
			return nativeJSONSecondaryDomainNumber(*meta, index)
		}
		return uint64(index) + 4
	}
	for _, secondary := range plan.secondaryRootPlans {
		n := len(secondary.entries)
		if n == 0 {
			continue
		}
		secDomain := secondaryDomain(secondary.runtimeIdx)
		ns := namespace(secDomain)
		entries := mutationSlab[mutationOff : mutationOff+n : mutationOff+n]
		mutationOff += n
		if preCollapse {
			for i, row := range secondary.entries {
				flags := byte(node.FlagInline)
				if row.tombstone {
					flags = node.FlagTombstone
				}
				em := &entries[i]
				em.Key = row.key
				em.Flags = flags
			}
			appendCapacityBarrier(ns)
		} else {
			dst := effects[effectOff : effectOff+n]
			for i, row := range secondary.entries {
				flags := byte(node.FlagInline)
				if row.tombstone {
					flags = node.FlagTombstone
				}
				em := &entries[i]
				em.Key = row.key
				em.Flags = flags
				ef := &dst[i]
				ef.Namespace = ns
				ef.Kind = txnhistory.PointEffect
				ef.Key = row.key
			}
			effectOff += n
		}
		additional = append(additional, nativeJSONDomainChange{name: trimCollectionDomainPrefix(secondary.rootName, name), policy: nativeInsertRootPolicy(plan, secondary.rootName), domain: secDomain, entries: entries})
	}
	// Full-domain text ranges follow the unchanged non-text point prefix. They
	// retain the original Interpretation=1 and nil start/end bounds.
	for _, change := range text {
		additional = append(additional, change)
		if len(change.entries) != 0 {
			ns := namespace(nativeTextDomainNumber(*meta, change.name))
			if preCollapse {
				appendCapacityBarrier(ns)
			} else {
				effects[effectOff] = txnhistory.Effect{Namespace: ns, Kind: txnhistory.RangeEffect}
				effectOff++
			}
		}
	}
	if preCollapse {
		return additional, effects, nil
	}
	return additional, effects[:effectOff], nil
}

func nativeInsertRootPolicy(plan *directBufferedInsertPlan, root string) backenddb.OrderedRootStoragePolicy {
	for i, candidate := range plan.rootNames {
		if candidate == root && i < len(plan.policies) {
			return plan.policies[i]
		}
	}
	return 0
}

func admitNativeInsertArray(count int, size uint64, admit func(uint64) error) error {
	if count < 0 || size == 0 || uint64(count) > ^uint64(0)/size {
		return memtable.ErrCOWCapacity
	}
	return admit(memtable.COWAllocationCharge(uint64(count) * size))
}
