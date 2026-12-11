package collections

import (
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"
	"weak"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/commitlog"
	"github.com/snissn/gomap/TreeDB/internal/cowbtree"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
	"github.com/snissn/gomap/TreeDB/internal/txnhistory"
	"github.com/snissn/gomap/TreeDB/internal/valuelog"
	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/tree"
)

// One reconstruction bounds work under sustained history pressure. Explicit
// transactions retain their original opening and are never retried here.
const nativeInsertAttempts = 2

// nativeInsertProjectedRefusal is private to the ordinary in-process attempt.
// Its scope and weak schema stamp survive successful teardown without retaining
// the captured catalog or any allocator edge.
type nativeInsertProjectedRefusal struct {
	pressure backenddb.NativeProjectedGenerationPressure
	schema   weak.Pointer[nativeSchemaState]
}

func (r *nativeInsertProjectedRefusal) Error() string { return r.pressure.Refusal.Error() }
func (r *nativeInsertProjectedRefusal) Unwrap() error { return r.pressure.Refusal }

// InsertBatch is the one-shot form of Begin, staged InsertBatch, and Commit.
func (m *NativeJSONManager) InsertBatch(name string, ids, documents [][]byte) error {
	if m == nil || m.db == nil {
		return backenddb.ErrClosed
	}
	if len(ids) > 1 && len(ids) == len(documents) {
		return m.insertBulkBatch(name, ids, documents)
	}
	for attempt := 0; ; attempt++ {
		tx, err := m.Begin(name)
		_, retry, err := finishNativeJSONInsert(tx, err, ids, documents, nil, false, nil, nil)
		if !retry || attempt+1 == nativeInsertAttempts {
			return err
		}
	}
}

func (m *NativeJSONManager) insertPrepared(name string, ids, documents [][]byte, stats *CollectionInsertStats, ordinaryOnly bool, projection *trustedFloat32Projection, projected **nativeInsertProjectedRefusal, journal *nativeOperationJournal) (bool, bool, error) {
	return m.insertPreparedTrusted(name, 0, ids, documents, stats, ordinaryOnly, projection, projected, journal, false)
}

func (m *NativeJSONManager) insertPreparedTrusted(name string, expectedIncarnation uint64, ids, documents [][]byte, stats *CollectionInsertStats, ordinaryOnly bool, projection *trustedFloat32Projection, projected **nativeInsertProjectedRefusal, journal *nativeOperationJournal, trustedBSON bool) (bool, bool, error) {
	tx, err := m.beginPreparedPooled(name)
	return finishNativeJSONInsertWithPreimage(tx, err, expectedIncarnation, ids, documents, nil, 0, stats, ordinaryOnly, projection, projected, journal, trustedBSON)
}

func finishNativeJSONInsert(tx *NativeJSONTxn, err error, ids, documents [][]byte, stats *CollectionInsertStats, ordinaryOnly bool, projection *trustedFloat32Projection, projected **nativeInsertProjectedRefusal) (recordStats, retry bool, resultErr error) {
	return finishNativeJSONInsertWithJournal(tx, err, ids, documents, stats, ordinaryOnly, projection, projected, nil)
}

func finishNativeJSONInsertWithJournal(tx *NativeJSONTxn, err error, ids, documents [][]byte, stats *CollectionInsertStats, ordinaryOnly bool, projection *trustedFloat32Projection, projected **nativeInsertProjectedRefusal, journal *nativeOperationJournal) (recordStats, retry bool, resultErr error) {
	return finishNativeJSONInsertWithPreimage(tx, err, 0, ids, documents, nil, 0, stats, ordinaryOnly, projection, projected, journal, false)
}

func finishNativeJSONInsertWithPreimage(tx *NativeJSONTxn, err error, expectedIncarnation uint64, ids, documents [][]byte, pre *nativeBulkInsertPreimage, preElapsed time.Duration, stats *CollectionInsertStats, ordinaryOnly bool, projection *trustedFloat32Projection, projected **nativeInsertProjectedRefusal, journal *nativeOperationJournal, trustedBSON bool) (recordStats, retry bool, resultErr error) {
	var previous *nativeInsertProjectedRefusal
	if projected != nil {
		previous, *projected = *projected, nil
	}
	if err != nil {
		return false, false, err
	}
	defer func() {
		cleanupErr := tx.releasePooled()
		if cleanupErr != nil {
			clearNativeCommitRetry(&retry, nil, projected)
		}
		resultErr = errors.Join(resultErr, cleanupErr)
		if resultErr != nil && journal != nil {
			journal.completion = journal.completion.WithoutSuccess()
		}
	}()
	binding := &tx.bindings[0]
	if expectedIncarnation != 0 && binding.incarnation != expectedIncarnation {
		return false, false, fmt.Errorf("%w: collection %q was replaced", ErrCollectionNotFound, binding.name)
	}
	if previous != nil && (previous.pressure.Collection != binding.incarnation || previous.schema.Value() != binding.probe.collection.schema) {
		return false, false, backenddb.ErrConcurrentModification
	}
	if binding.probe.meta.Options.ColumnStore != nil || projection != nil {
		projected = nil
	}
	journal.selectCapturedBSON(binding.probe.meta)
	ordinary := binding.probe.meta.Options.ColumnStore == nil || nativeOrdinaryColumnGraphMeta(binding.probe.meta)
	if !ordinary {
		if ordinaryOnly {
			return false, false, backenddb.ErrNativeSemanticUnsupported
		}
		// Plain typed insertion keeps its existing route and Last behavior.
		// Typed diagnostics use their distinct maintained API.
		stats = nil
	}
	if projection != nil {
		if !nativeOrdinaryColumnGraphMeta(tx.bindings[0].probe.meta) {
			return false, false, backenddb.ErrNativeSemanticUnsupported
		}
		if err = validateTrustedFloat32ProjectionMeta(tx.bindings[0].probe.meta, projection); err != nil {
			return false, false, err
		}
		// Borrow only for this synchronous request. The binding is cleared on
		// Close; retained typed values always belong to their original delta.
		tx.bindings[0].projection = projection
	}
	var started time.Time
	if stats != nil {
		started = time.Now()
	}
	attached := false
	if pre != nil && projection == nil && ordinary {
		attached, err = tx.attachNativeBulkInsertPreimage(pre, stats)
		if err != nil {
			return false, false, mutationNotAcceptedError(err)
		}
	}
	if !attached {
		binding.trustedBSON = trustedBSON
		if err = tx.InsertBatch(ids, documents); err != nil {
			return false, false, mutationNotAcceptedError(err)
		}
	}
	if stats != nil {
		stats.PrepareDocuments = preElapsed + time.Since(started)
	}
	err = tx.commitNativePlanWithJournal(false, nil, false, stats, &retry, nil, projected, journal)
	return stats != nil, retry && ordinary, err
}

// collectNativeInsertStats observes the original prepared work without another
// capture or document decode. Its one array and cloned names become diagnostic
// output owned by the Collection handle only after successful completion; the
// request gets a separate slice only when WithStats was requested. Until then
// construction is admitted on the original transaction's staging lease.
func (t *NativeJSONTxn) collectNativeInsertStats(g *nativeJSONTxnBinding, direct *directBufferedInsertPlan, stats *CollectionInsertStats) error {
	indexes := g.probe.meta.Indexes
	if uint64(len(indexes)) > ^uint64(0)/uint64(unsafe.Sizeof(CollectionSecondaryRunStats{})) {
		return memtable.ErrCOWCapacity
	}
	charge := memtable.COWAllocationCharge(uint64(len(indexes)) * uint64(unsafe.Sizeof(CollectionSecondaryRunStats{})))
	for _, index := range indexes {
		n := memtable.COWAllocationCharge(uint64(len(index.Name)))
		if n > ^uint64(0)-charge {
			return memtable.ErrCOWCapacity
		}
		charge += n
	}
	if charge != 0 {
		if err := t.admitStage(g, charge); err != nil {
			return err
		}
	}
	s := stats
	docCount := len(g.rows.rows)
	if docCount == 0 {
		docCount = len(direct.primaryEntries)
	}
	s.Documents, s.Indexes = docCount, len(indexes)
	// These are prepared logical domain runs, not physical checkpoint roots.
	s.Runs = 1 + len(g.plan.additional)
	if len(indexes) != 0 {
		s.SecondaryRuns = make([]CollectionSecondaryRunStats, len(indexes))
	}
	for i, index := range indexes {
		s.SecondaryRuns[i].IndexName = strings.Clone(index.Name)
	}
	for _, run := range direct.secondaryRootPlans {
		entry := &s.SecondaryRuns[run.runtimeIdx]
		entry.Entries, entry.KeyBytes = len(run.entries), run.keyBytes
		// The maintained native planner has sorted the prepared run already;
		// this does not claim that caller input was originally ordered.
		entry.AlreadySorted = true
		s.SecondaryEntries += entry.Entries
		s.SecondaryKeyBytes += entry.KeyBytes
		if entry.Entries != 0 {
			s.SecondarySortedRuns++
		}
	}
	return nil
}

var nativeJSONInsertChargeBaseFixed = func() uint64 {
	var total uint64
	for _, n := range [...]uint64{
		uint64(unsafe.Sizeof(insertBatchPlan{})),
		uint64(unsafe.Sizeof(directBufferedInsertPlan{})),
		uint64(unsafe.Sizeof(backenddb.NativePreparedPublication{})),
		uint64(unsafe.Sizeof(backenddb.CommandWALIntent{})),
		uint64(unsafe.Sizeof(cowbtree.OwnedMapRefund{})),
		uint64(unsafe.Sizeof(NativeJSONRead{})),
		uint64(unsafe.Sizeof(string(""))),
		uint64(unsafe.Sizeof(backenddb.OrderedRootStoragePolicy(0))),
	} {
		total += memtable.COWAllocationCharge(n)
	}
	for _, bytes := range valuelog.COWInspectionMetadataAllocationSizes() {
		total += memtable.COWAllocationCharge(bytes)
	}
	return total
}()

func nativeJSONInsertCharge(name string, ids, documents [][]byte) (uint64, error) {
	total := nativeJSONInsertChargeBaseFixed
	add := func(bytes uint64) bool {
		n := memtable.COWAllocationCharge(bytes)
		if n > ^uint64(0)-total {
			return false
		}
		total += n
		return true
	}
	if len(ids) == 0 {
		if !add(uint64(10 + len(name))) {
			return 0, memtable.ErrCOWCapacity
		}
		return total, nil
	}
	// Two ID-header arrays cover resultIDs and the single-row primaryKeys
	// specialization; sorted multi-row plans reuse resultIDs for primaryKeys.
	for _, n := range [...]uint64{2 * uint64(unsafe.Sizeof([]byte{})), uint64(unsafe.Sizeof(insertBatchItem{})), uint64(unsafe.Sizeof(directBufferedRootEntry{})), uint64(unsafe.Sizeof(memtable.COWMutation{})), uint64(unsafe.Sizeof(txnhistory.Effect{})), uint64(unsafe.Sizeof(commitlog.CollectionDocument{}))} {
		if uint64(len(ids)) > ^uint64(0)/n || !add(uint64(len(ids))*n) {
			return 0, memtable.ErrCOWCapacity
		}
	}
	idBytes, payloadBytes := uint64(0), uint64(10+len(name))
	for i, id := range ids {
		n := uint64(len(id))
		if n > ^uint64(0)-idBytes {
			return 0, memtable.ErrCOWCapacity
		}
		idBytes += n
		n += uint64(len(documents[i])) + 8
		if n > ^uint64(0)-payloadBytes {
			return 0, memtable.ErrCOWCapacity
		}
		payloadBytes += n
	}
	if !add(idBytes) || !add(payloadBytes) {
		return 0, memtable.ErrCOWCapacity
	}
	return total, nil
}

// nativeJSONDomainChange is one immutable maintained-planner root delta.
// Root names are collection-relative; they are never physical root identities.
type nativeJSONDomainChange struct {
	name     string
	policy   backenddb.OrderedRootStoragePolicy
	domain   uint64
	entries  []memtable.COWMutation
	prebuilt *memtable.COWPrebuiltBulk
}

type nativeJSONPrimaryChange struct {
	collection        *nativeCollectionState
	entries           []memtable.COWMutation
	prebuiltPrimary   *memtable.COWPrebuiltBulk
	primaryPolicy     backenddb.OrderedRootStoragePolicy
	additional        []nativeJSONDomainChange
	typed             *nativeTypedDelta
	knownBrandNewKeys bool
}

// nativeNamedDomainChange keeps replacement-only metadata off the ordinary
// maintained index delta representation and its per-write allocation budget.
type nativeNamedDomainChange struct {
	name    string
	policy  backenddb.OrderedRootStoragePolicy
	entries []memtable.COWMutation
	// Replacement discards all old physical and logical sources. The expected
	// interpretation authenticates the captured domain before issuing a fresh one.
	replace                bool
	expectedInterpretation uint64
}

// nativeNamedCollectionChange borrows an already captured immutable collection.
// Named-only changes never advance documentGeneration. Saved images must cover
// exactly the document generation and prior domain interpretation they read.
type nativeNamedCollectionChange struct {
	collection       *nativeCollectionState
	sourceGeneration uint64
	domains          []nativeNamedDomainChange
}

func prepareNativeNamedDomains(base *nativeEngineVersion, changes []nativeNamedCollectionChange) (*nativeEngineVersion, error) {
	return prepareNativeCollectionChanges(base, nil, changes, false)
}

func prepareNativeJSONPrimary(base *nativeEngineVersion, c *nativeCollectionState, entries []memtable.COWMutation) (*nativeEngineVersion, error) {
	return prepareNativeJSONPrimaries(base, []nativeJSONPrimaryChange{{collection: c, entries: entries}})
}
func prepareNativeJSONPrimaries(base *nativeEngineVersion, changes []nativeJSONPrimaryChange) (*nativeEngineVersion, error) {
	return prepareNativeCollectionChanges(base, changes, nil, false)
}

// prepareNativeSinglePrimaryUpdate is the streamlined single-collection
// primary-only path of prepareNativeCollectionChanges (count == 1, no
// additional domains, no typed delta). It allocates no OwnedMapBuilders,
// avoids deferred builder sealing, skips redundant base.collections lookups
// when verifiedInBase is true, and returns the replacement directly.
func prepareNativeSinglePrimaryUpdate(base *nativeEngineVersion, c *nativeCollectionState, entries []memtable.COWMutation, primaryPolicy backenddb.OrderedRootStoragePolicy, verifiedInBase, reportProjection, knownBrandNewKeys bool, prebuiltBulk *memtable.COWPrebuiltBulk) (*nativeEngineVersion, *nativeCollectionState, error) {
	if base == nil || base.inventory != nil {
		return nil, nil, backenddb.ErrNativeSemanticUnsupported
	}
	next, err := newNativeEnginePreparation(base, 1, 1, base.allocator)
	if err != nil {
		return nil, nil, err
	}
	p := next.preparation
	allocator := base.allocator
	admit := func(n uint64) (cowbtree.OwnedMapLease, error) { return allocator.AdmitNativeBytes(n) }
	if base.catalog != nil {
		(nativeDomainLifetime{}).Retain(base.catalog)
		next.catalog = base.catalog
	}
	if c == nil {
		return next, nil, backenddb.ErrNativeSemanticUnsupported
	}
	if !verifiedInBase {
		current, exists := base.collections.Get(c.incarnation)
		if !exists || current != c {
			return next, nil, backenddb.ErrConcurrentModification
		}
	}
	sharePending := base.pending == base.collections
	if !sharePending && base.collections.Len() == 1 {
		if base.pending.Len() == 0 {
			sharePending = true
		} else if base.pending.Len() == 1 {
			_, sharePending = base.pending.Get(c.incarnation)
		}
	}
	generation := c.documentGeneration
	if len(entries) != 0 {
		if generation == ^uint64(0) {
			return next, nil, memtable.ErrCOWCapacity
		}
		generation++
	}
	old, ok := c.domains.Get("primary")
	shareDomains := c.pending == c.domains || (c.domains.Len() == 0 && c.pending.Len() == 0)
	if !shareDomains && ok && c.domains.Len() == 1 {
		if c.pending.Len() == 0 {
			shareDomains = true
		} else if c.pending.Len() == 1 {
			_, shareDomains = c.pending.Get("primary")
		}
	}
	root := uint64(0)
	policy := primaryPolicy
	interpretation := uint64(1)
	if old != nil {
		root = old.baseRoot
		policy = old.storagePolicy
		interpretation = old.interpretation
	}
	domain, err := prepareNativeDomainUpdateObservedWithAdmit(old, "primary", root, interpretation, policy, entries, allocator, admit, reportProjection, knownBrandNewKeys, prebuiltBulk)
	if domain != nil {
		p.ownedDomains = append(p.ownedDomains, domain)
	}
	if err != nil {
		if refusal, ok := err.(*memtable.COWProjectedGenerationRefusal); ok {
			err = &nativeInsertProjectedRefusal{
				pressure: backenddb.NativeProjectedGenerationPressure{Collection: c.incarnation, Domain: "primary", Refusal: refusal},
				schema:   weak.Make(c.schema),
			}
		}
		return next, nil, err
	}
	p.domains, err = c.domains.SetSingle("primary", domain, nativeDomainLifetime{}, admit)
	if err != nil {
		return next, nil, err
	}
	if shareDomains {
		p.domains.Retain()
		p.pendingDomains = p.domains
	} else {
		p.pendingDomains, err = c.pending.SetSingle("primary", domain, nativeDomainLifetime{}, admit)
		if err != nil {
			return next, nil, err
		}
	}
	c.schema.retain()
	p.schema = c.schema
	valAlloc, _ := allocator.(nativeExternalValueAllocator)
	replacement, err := newNativeCollectionStateWithValueAllocator(c.incarnation, generation, p.schema, p.domains, p.pendingDomains, valAlloc, admit)
	if err != nil {
		return next, nil, err
	}
	p.schema, p.domains, p.pendingDomains = nil, nil, nil
	p.ownedCollections = append(p.ownedCollections, replacement)
	next.names, err = base.names.SetSingle(c.schema.meta.Name, replacement, nativeCollectionLifetime{}, admit)
	if err != nil {
		return next, nil, err
	}
	next.collections, err = base.collections.SetSingle(c.incarnation, replacement, nativeCollectionLifetime{}, admit)
	if err != nil {
		return next, nil, err
	}
	if sharePending {
		next.collections.Retain()
		next.pending = next.collections
	} else {
		next.pending, err = base.pending.SetSingle(c.incarnation, replacement, nativeCollectionLifetime{}, admit)
		if err != nil {
			return next, nil, err
		}
	}
	return next, replacement, nil
}

func prepareNativeCollectionChanges(base *nativeEngineVersion, changes []nativeJSONPrimaryChange, named []nativeNamedCollectionChange, reportProjection bool) (*nativeEngineVersion, error) {
	count := len(changes) + len(named)
	if base == nil || base.inventory != nil || count == 0 || (len(changes) != 0 && len(named) != 0) {
		return nil, backenddb.ErrNativeSemanticUnsupported
	}
	if len(changes) == 1 && len(changes[0].additional) == 0 && changes[0].typed == nil {
		next, _, err := prepareNativeSinglePrimaryUpdate(base, changes[0].collection, changes[0].entries, changes[0].primaryPolicy, false, reportProjection, changes[0].knownBrandNewKeys, changes[0].prebuiltPrimary)
		return next, err
	}
	domainCount := len(changes)
	for _, change := range changes {
		if len(change.additional) > int(^uint(0)>>1)-domainCount {
			return nil, memtable.ErrCOWCapacity
		}
		domainCount += len(change.additional)
	}
	for _, change := range named {
		if len(change.domains) > int(^uint(0)>>1)-domainCount {
			return nil, memtable.ErrCOWCapacity
		}
		domainCount += len(change.domains)
	}
	next, err := newNativeEnginePreparation(base, count, domainCount, base.allocator)
	if err != nil {
		return nil, err
	}
	p := next.preparation
	defer p.sealPrivateBuilders(next)
	allocator := base.allocator
	admit := func(n uint64) (cowbtree.OwnedMapLease, error) { return allocator.AdmitNativeBytes(n) }
	if base.catalog != nil {
		(nativeDomainLifetime{}).Retain(base.catalog)
		next.catalog = base.catalog
	}
	sharePending := base.pending == base.collections
	var singleCurrent *nativeCollectionState
	var singleCurrentChecked bool
	var singleCurrentExists bool
	if count == 1 {
		var target *nativeCollectionState
		if len(changes) != 0 {
			target = changes[0].collection
		} else {
			target = named[0].collection
		}
		if target != nil {
			singleCurrent, singleCurrentExists = base.collections.Get(target.incarnation)
			singleCurrentChecked = true
			if !sharePending && singleCurrentExists && base.collections.Len() == 1 {
				if base.pending.Len() == 0 {
					sharePending = true
				} else if base.pending.Len() == 1 {
					_, sharePending = base.pending.Get(target.incarnation)
				}
			}
		}
	} else {
		p.names, err = cowbtree.NewOwnedMapBuilder(base.names, count, nativeCollectionLifetime{}, admit)
		if err != nil {
			return next, err
		}
		p.collections, err = cowbtree.NewOwnedMapBuilder(base.collections, count, nativeCollectionLifetime{}, admit)
		if err != nil {
			return next, err
		}
		if !sharePending {
			p.pending, err = cowbtree.NewOwnedMapBuilder(base.pending, count, nativeCollectionLifetime{}, admit)
			if err != nil {
				return next, err
			}
		}
	}
	for changeIndex := 0; changeIndex < count; changeIndex++ {
		var change nativeJSONPrimaryChange
		var namedChange nativeNamedCollectionChange
		primary := len(changes) != 0
		if primary {
			change = changes[changeIndex]
		} else {
			namedChange = named[changeIndex]
			change.collection = namedChange.collection
		}
		c, entries := change.collection, change.entries
		if c == nil {
			return next, backenddb.ErrNativeSemanticUnsupported
		}
		var current *nativeCollectionState
		var exists bool
		if singleCurrentChecked {
			current, exists = singleCurrent, singleCurrentExists
		} else {
			current, exists = base.collections.Get(c.incarnation)
		}
		if !exists || (primary && current != c) || (!primary && current.schema != c.schema) {
			return next, backenddb.ErrConcurrentModification
		}
		if !primary {
			c = current
		}
		if !primary && c.documentGeneration != namedChange.sourceGeneration {
			return next, backenddb.ErrConcurrentModification
		}
		generation := c.documentGeneration
		if primary && (len(entries) != 0 || change.typed != nil) {
			if generation == ^uint64(0) {
				return next, memtable.ErrCOWCapacity
			}
			generation++
		}
		domainCount := 1 + len(change.additional)
		if !primary {
			domainCount = len(namedChange.domains)
		}
		shareDomains := c.pending == c.domains || (c.domains.Len() == 0 && c.pending.Len() == 0)
		var singleOldDomain *nativeDomainState
		var singleOldDomainChecked bool
		if domainCount == 1 {
			targetDomain := "primary"
			if !primary {
				targetDomain = namedChange.domains[0].name
			}
			var ok bool
			singleOldDomain, ok = c.domains.Get(targetDomain)
			singleOldDomainChecked = true
			if !shareDomains && ok && c.domains.Len() == 1 {
				if c.pending.Len() == 0 {
					shareDomains = true
				} else if c.pending.Len() == 1 {
					_, shareDomains = c.pending.Get(targetDomain)
				}
			}
		} else {
			p.domainBuilder, err = cowbtree.NewOwnedMapBuilder(c.domains, domainCount, nativeDomainLifetime{}, admit)
			if err != nil {
				return next, err
			}
			if !shareDomains {
				p.pendingDomainBuilder, err = cowbtree.NewOwnedMapBuilder(c.pending, domainCount, nativeDomainLifetime{}, admit)
				if err != nil {
					return next, err
				}
			}
		}
		type preparedDomainInput struct {
			name           string
			policy         backenddb.OrderedRootStoragePolicy
			rows           []memtable.COWMutation
			prebuilt       *memtable.COWPrebuiltBulk
			old            *nativeDomainState
			root           uint64
			catalogRoot    uint64
			interpretation uint64
			replace        bool
		}
		var inputsInline [8]preparedDomainInput
		inputs := inputsInline[:0]
		if domainCount > len(inputsInline) {
			inputs = make([]preparedDomainInput, 0, domainCount)
		}
		totalDomainRows := 0
		distinctNames := domainCount >= 2
		for i := 0; i < domainCount; i++ {
			name, policy, rows, prebuilt := "primary", change.primaryPolicy, entries, change.prebuiltPrimary
			if primary && i > 0 {
				delta := change.additional[i-1]
				name, policy, rows, prebuilt = delta.name, delta.policy, delta.entries, delta.prebuilt
			}
			var delta nativeNamedDomainChange
			if !primary {
				delta = namedChange.domains[i]
				name, policy, rows, prebuilt = delta.name, delta.policy, delta.entries, nil
				if name == "primary" || name == nativeCatalogDomainName || name == "" {
					return next, backenddb.ErrNativeSemanticUnsupported
				}
			}
			if distinctNames {
				for j := 0; j < len(inputs); j++ {
					if inputs[j].name == name {
						distinctNames = false
						break
					}
				}
			}
			var old *nativeDomainState
			if singleOldDomainChecked {
				old = singleOldDomain
			} else {
				old, _ = c.domains.Get(name)
			}
			root, catalogRoot := uint64(0), uint64(0)
			if old != nil {
				catalogRoot = old.catalogRoot
				root = old.baseRoot
				// The legacy primary-only adapter did not carry a policy.
				// Preserve its exact original physical-domain policy.
				if primary && i == 0 {
					policy = old.storagePolicy
				}
			}
			interpretation := uint64(1)
			if old != nil {
				interpretation = old.interpretation
			}
			if !primary {
				expected := uint64(0)
				if old != nil {
					expected = old.interpretation
				}
				if delta.expectedInterpretation != expected {
					return next, backenddb.ErrConcurrentModification
				}
				if delta.replace {
					if interpretation == ^uint64(0) {
						return next, memtable.ErrCOWCapacity
					}
					if old != nil {
						interpretation++
					}
					old, root = nil, 0
				}
			}
			totalDomainRows += len(rows)
			inputs = append(inputs, preparedDomainInput{
				name:           name,
				policy:         policy,
				rows:           rows,
				prebuilt:       prebuilt,
				old:            old,
				root:           root,
				catalogRoot:    catalogRoot,
				interpretation: interpretation,
				replace:        !primary && delta.replace,
			})
		}

		// Each domain has an independent COWWriter and distinct sorted mutation
		// slice. For large multi-domain bulk batches (e.g. primary + index_state
		// + secondary indexes), prepare domains concurrently to slash the serial
		// critical section under nativeBulkInsertMu while adopting all prepared
		// domains and checking errors in deterministic index order.
		var preparedInline [8]*nativeDomainState
		var preparedErrsInline [8]error
		var preparedDomains []*nativeDomainState
		var preparedErrs []error
		if distinctNames && domainCount >= 2 && totalDomainRows >= 1500 {
			if domainCount <= len(preparedInline) {
				preparedDomains = preparedInline[:domainCount]
				preparedErrs = preparedErrsInline[:domainCount]
			} else {
				preparedDomains = make([]*nativeDomainState, domainCount)
				preparedErrs = make([]error, domainCount)
			}
			workers := min(domainCount, max(1, runtime.GOMAXPROCS(0)))
			var nextIdx atomic.Int64
			runWorker := func() {
				for {
					idx := int(nextIdx.Add(1) - 1)
					if idx >= domainCount {
						return
					}
					in := &inputs[idx]
					knownBrandNew := change.knownBrandNewKeys && (in.name == "primary" || in.name == "index_state" || strings.HasPrefix(in.name, "index/"))
					preparedDomains[idx], preparedErrs[idx] = prepareNativeDomainUpdateObservedWithAdmit(
						in.old, in.name, in.root, in.interpretation, in.policy, in.rows, allocator, admit, reportProjection, knownBrandNew, in.prebuilt,
					)
				}
			}
			var wg sync.WaitGroup
			if workers > 1 {
				wg.Add(workers - 1)
				for w := 1; w < workers; w++ {
					go func() {
						defer wg.Done()
						runWorker()
					}()
				}
			}
			runWorker()
			wg.Wait()
			// Adopt every non-nil prepared domain before checking errors so
			// rollback cleanly aborts and refunds every domain's COW lease.
			for i := 0; i < domainCount; i++ {
				if preparedDomains[i] != nil {
					p.ownedDomains = append(p.ownedDomains, preparedDomains[i])
				}
			}
			for i := 0; i < domainCount; i++ {
				if err := preparedErrs[i]; err != nil {
					if refusal, ok := err.(*memtable.COWProjectedGenerationRefusal); ok {
						err = &nativeInsertProjectedRefusal{
							pressure: backenddb.NativeProjectedGenerationPressure{Collection: c.incarnation, Domain: inputs[i].name, Refusal: refusal},
							schema:   weak.Make(c.schema),
						}
					}
					return next, err
				}
			}
		}

		for i := 0; i < domainCount; i++ {
			in := &inputs[i]
			name := in.name
			var domain *nativeDomainState
			if preparedDomains != nil {
				domain = preparedDomains[i]
			} else {
				knownBrandNew := change.knownBrandNewKeys && (name == "primary" || name == "index_state" || strings.HasPrefix(name, "index/"))
				domain, err = prepareNativeDomainUpdateObservedWithAdmit(in.old, name, in.root, in.interpretation, in.policy, in.rows, allocator, admit, reportProjection, knownBrandNew, in.prebuilt)
				if domain != nil {
					p.ownedDomains = append(p.ownedDomains, domain)
				}
				if err != nil {
					if refusal, ok := err.(*memtable.COWProjectedGenerationRefusal); ok {
						err = &nativeInsertProjectedRefusal{
							pressure: backenddb.NativeProjectedGenerationPressure{Collection: c.incarnation, Domain: name, Refusal: refusal},
							schema:   weak.Make(c.schema),
						}
					}
					return next, err
				}
			}
			if in.replace {
				domain.catalogRoot = in.catalogRoot
				domain.sourceGeneration = namedChange.sourceGeneration
			}
			if primary && i == 0 && change.typed != nil {
				next.noPendingTyped = false
				// Clone only private headers: their original vector receipts remain
				// shared, while reprepare never grafts into the staged chain itself.
				typed, cloneErr := cloneNativeTypedSuffix(change.typed, nil, admit)
				if typed != nil {
					tail := typed
					for tail.previous != nil {
						tail = tail.previous
					}
					tail.previous = domain.typed // transfer this original inherited edge
					domain.typed = typed         // adopt partial headers before observing error
				}
				if cloneErr != nil {
					return next, cloneErr
				}
			}
			if domainCount == 1 {
				p.domains, err = c.domains.SetSingle(name, domain, nativeDomainLifetime{}, admit)
				if err != nil {
					return next, err
				}
				if shareDomains {
					p.domains.Retain()
					p.pendingDomains = p.domains
				} else {
					p.pendingDomains, err = c.pending.SetSingle(name, domain, nativeDomainLifetime{}, admit)
					if err != nil {
						return next, err
					}
				}
			} else {
				if err = p.domainBuilder.Set(name, domain); err != nil {
					return next, err
				}
				if !shareDomains {
					if err = p.pendingDomainBuilder.Set(name, domain); err != nil {
						return next, err
					}
				}
			}
		}
		if domainCount != 1 {
			if shareDomains {
				domains := p.domainBuilder.Seal()
				p.domainBuilder = nil
				domains.Retain()
				p.domains = domains
				p.pendingDomains = domains
			} else {
				p.domains, p.pendingDomains = p.domainBuilder.Seal(), p.pendingDomainBuilder.Seal()
				p.domainBuilder, p.pendingDomainBuilder = nil, nil
			}
		}
		c.schema.retain()
		p.schema = c.schema
		valAlloc, _ := allocator.(nativeExternalValueAllocator)
		replacement, err := newNativeCollectionStateWithValueAllocator(c.incarnation, generation, p.schema, p.domains, p.pendingDomains, valAlloc, admit)
		if err != nil {
			return next, err
		}
		p.schema, p.domains, p.pendingDomains = nil, nil, nil
		p.ownedCollections = append(p.ownedCollections, replacement)
		if count == 1 {
			next.names, err = base.names.SetSingle(c.schema.meta.Name, replacement, nativeCollectionLifetime{}, admit)
			if err != nil {
				return next, err
			}
			next.collections, err = base.collections.SetSingle(c.incarnation, replacement, nativeCollectionLifetime{}, admit)
			if err != nil {
				return next, err
			}
			if sharePending {
				next.collections.Retain()
				next.pending = next.collections
			} else {
				next.pending, err = base.pending.SetSingle(c.incarnation, replacement, nativeCollectionLifetime{}, admit)
				if err != nil {
					return next, err
				}
			}
		} else {
			if err = p.names.Set(c.schema.meta.Name, replacement); err != nil {
				return next, err
			}
			if err = p.collections.Set(c.incarnation, replacement); err != nil {
				return next, err
			}
			if !sharePending {
				if err = p.pending.Set(c.incarnation, replacement); err != nil {
					return next, err
				}
			}
		}
	}
	if count != 1 && sharePending {
		sealed := p.collections.Seal()
		p.collections = nil
		sealed.Retain()
		next.collections = sealed
		next.pending = sealed
	}
	return next, nil
}

// The registered singleton preparation retains its unindexed capability only.
// Indexed foreground writes use the original ConditionalTxn logical planner;
// startup recovery invokes the registered replay handler, not this callback.
func prepareNativeJSONInsertCommand(_ *backenddb.DB, env commitlog.CommandEnvelope, basis backenddb.NativeSemanticState, snapshot *backenddb.Snapshot, _ *backenddb.StableResourceCaptureLease) (publication *backenddb.NativePreparedPublication, resultErr error) {
	base, ok := basis.(*nativeEngineVersion)
	if !ok || base.inventory != nil || snapshot == nil {
		return nil, backenddb.ErrNativeSemanticUnsupported
	}
	// Canonical decoding's document descriptors are bounded by the payload. This
	// private scope ends before returning; actual rows are copied by COW Prepare.
	lease, err := base.allocator.AdmitNativeBytes(memtable.COWAllocationCharge(uint64(len(env.Payload)) * 8))
	if err != nil {
		return nil, err
	}
	transferred := false
	defer func() {
		if !transferred {
			lease.Close()
		}
	}()
	decoded, err := commitlog.DecodeCollectionInsertBatchByIDPayload(env.Payload)
	if err != nil {
		return nil, err
	}
	defer func() { decoded = commitlog.CollectionInsertBatchByIDPayload{} }()
	c, ok := base.names.Get(decoded.Collection)
	if !ok {
		return nil, tree.ErrKeyNotFound
	}
	if len(c.schema.meta.Indexes) != 0 || c.schema.meta.Options.ColumnStore != nil || normalizedDocumentFormat(c.schema.meta.Options.DocumentFormat) == DocumentFormatTemplateV1 {
		return nil, backenddb.ErrNativeSemanticUnsupported
	}
	if _, err = nativeJSONMeta(*c.schema.meta); err != nil {
		return nil, err
	}
	mutations := make([]memtable.COWMutation, len(decoded.Documents))
	effects := make([]txnhistory.Effect, len(decoded.Documents))
	ns := txnhistory.Namespace{Kind: txnhistory.CollectionNamespace, Collection: c.incarnation, Domain: 1, Interpretation: 1}
	for i, row := range decoded.Documents {
		mutations[i] = memtable.COWMutation{Key: row.ID, Value: row.Document, Flags: node.FlagInline}
		effects[i] = txnhistory.Effect{Namespace: ns, Kind: txnhistory.PointEffect, Key: row.ID}
	}
	next, err := prepareNativeJSONPrimary(base, c, mutations)
	mutations = nil
	if err != nil {
		if next != nil {
			record := next.Release()
			next = nil
			err = errors.Join(err, finishPrivateNative(record))
		}
		return nil, err
	}
	custody, err := newNativeMutationCustody(0, 1, base.allocator)
	if err != nil {
		record := next.Release()
		next = nil
		return nil, errors.Join(err, finishPrivateNative(record))
	}
	replacement, _ := next.collections.Get(c.incarnation)
	(nativeCollectionLifetime{}).Retain(replacement)
	custody.adoptCollection(replacement)
	custody.refund.control = lease
	transferred = true
	// Effects own keys independently of decoded input through the retained source.
	domain, _ := replacement.domains.Get("primary")
	for i := range effects {
		row, _ := domain.pending.Get(effects[i].Key)
		effects[i].Key = nativeBorrowedStringBytes(row.Key)
	}
	return &backenddb.NativePreparedPublication{Basis: basis, State: next, Custody: custody, Effects: effects, Dependencies: effects}, nil
}
