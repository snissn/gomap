package collections

import (
	"bytes"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strings"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/commitlog"
	"github.com/snissn/gomap/TreeDB/internal/cowbtree"
	"github.com/snissn/gomap/TreeDB/internal/iterator"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
	"github.com/snissn/gomap/TreeDB/node"
)

// ErrCollectionExists is returned when a rename or catalog operation targets a
// collection name that already exists and overwrite/dropTarget is not enabled.
var ErrCollectionExists = errors.New("collections: collection already exists")

// ErrRenameCollectionUnsupported is returned when a collection cannot be
// renamed in place via catalog-only root re-keying (collections with
// typed-column storage or vector indexes embed the source collection name in
// immutable binary manifest and asset headers).
var ErrRenameCollectionUnsupported = errors.New("collections: rename collection unsupported")

// RenameCollection atomically renames collection from to to, preserving its
// options, document format, secondary/text index metadata, and data roots.
// When to already exists, RenameCollection returns ErrCollectionExists unless
// dropTarget is true, in which case to is atomically dropped and replaced
// without leaking target roots or indexes. Collections with typed-column
// storage or vector indexes fail closed with ErrRenameCollectionUnsupported.
func (m *CollectionManager) RenameCollection(from, to string, dropTarget bool) error {
	return m.renameCollectionWithCommandWALIntent(from, to, dropTarget, nil)
}

func (m *CollectionManager) renameCollectionWithCommandWALIntent(from, to string, dropTarget bool, replay *backenddb.CommandWALIntent) error {
	if m == nil {
		return fmt.Errorf("collections: nil manager")
	}
	if m.isClosing() {
		return fmt.Errorf("collections: manager is closing")
	}
	if strings.TrimSpace(from) == "" || strings.TrimSpace(to) == "" {
		return fmt.Errorf("collections: collection name must be non-empty")
	}
	if from == to {
		return fmt.Errorf("collections: cannot rename collection %q to itself", from)
	}
	if m.nativeJSON != nil && replay == nil {
		csCaptured, csExclusive := m.enterChangeStreamCommit()
		defer m.exitChangeStreamCommit(csExclusive)
		droppedTarget, err := m.nativeJSON.renameCollectionWithDroppedTarget(from, to, dropTarget)
		if (err == nil || backenddb.CommitPublicationAccepted(err) || errors.Is(err, ErrCommitAmbiguous)) && csCaptured {
			m.emitRenameCollectionChangeEvent(from, to, droppedTarget)
		}
		return err
	}
	if m.db == nil {
		return fmt.Errorf("collections: nil manager")
	}

	var (
		fromCoord    *collectionSchemaCoordinator
		toCoord      *collectionSchemaCoordinator
		lockedCoords [2]*collectionSchemaCoordinator
		lockedCount  int
	)
	if replay == nil {
		fromCoord = collectionSchemaCoordinatorForDBCollection(m.db, from)
		toCoord = collectionSchemaCoordinatorForDBCollection(m.db, to)
		firstCoord, secondCoord := fromCoord, toCoord
		if from > to {
			firstCoord, secondCoord = toCoord, fromCoord
		}
		if firstCoord != nil {
			firstCoord.schemaMu.Lock()
			lockedCoords[lockedCount] = firstCoord
			lockedCount++
		}
		if secondCoord != nil && secondCoord != firstCoord {
			secondCoord.schemaMu.Lock()
			lockedCoords[lockedCount] = secondCoord
			lockedCount++
		}
	}
	unlockSchemas := func() {
		for i := lockedCount - 1; i >= 0; i-- {
			lockedCoords[i].schemaMu.Unlock()
		}
		lockedCount = 0
	}
	defer unlockSchemas()

	// Pre-flight existence check before flushing write domains so an invalid
	// rename (missing source or target conflict) never disrupts live domains.
	snap := m.db.AcquireSnapshot()
	if snap == nil {
		return fmt.Errorf("collections: database is closed")
	}
	preFromCatalog, err := loadCollectionCatalog(snap, from)
	if err != nil {
		_ = snap.Close()
		return err
	}
	preToCatalog, err := loadCollectionCatalog(snap, to)
	_ = snap.Close()
	if err != nil {
		return err
	}
	if preFromCatalog == nil {
		if replay != nil {
			return m.db.PublishStagedCommandWALNoop(replay, false)
		}
		return ErrCollectionNotFound
	}
	if err := validateRenameCollectionMeta(from, preFromCatalog.meta); err != nil {
		return err
	}
	if preToCatalog != nil && !dropTarget {
		return ErrCollectionExists
	}

	var (
		fromDomains []*collectionWriteDomain
		toDomains   []*collectionWriteDomain
	)
	if replay == nil {
		fromDomains = collectRetiringDomainsForCollection(m, fromCoord, from)
		toDomains = collectRetiringDomainsForCollection(m, toCoord, to)
		// Flush every write domain for from (to preserve all buffered writes
		// under the new name) and for to (so any in-flight target writes settle
		// cleanly before tombstoning).
		for _, domain := range fromDomains {
			if err := flushCollectionWriteDomain(m.db, domain); err != nil {
				return err
			}
		}
		for _, domain := range toDomains {
			if err := flushCollectionWriteDomain(m.db, domain); err != nil {
				return err
			}
		}
	}

	// Reload fresh catalog metadata, root IDs, overlays, generation, and
	// incarnation after flushing so every flushed root is transferred intact.
	snap = m.db.AcquireSnapshot()
	if snap == nil {
		return fmt.Errorf("collections: database is closed")
	}
	fromCatalog, err := loadCollectionCatalog(snap, from)
	if err != nil {
		_ = snap.Close()
		return err
	}
	if fromCatalog == nil {
		_ = snap.Close()
		if replay != nil {
			return m.db.PublishStagedCommandWALNoop(replay, false)
		}
		return ErrCollectionNotFound
	}
	if err := validateRenameCollectionMeta(from, fromCatalog.meta); err != nil {
		_ = snap.Close()
		return err
	}
	toCatalog, err := loadCollectionCatalog(snap, to)
	if err != nil {
		_ = snap.Close()
		return err
	}
	if toCatalog != nil && !dropTarget {
		_ = snap.Close()
		return ErrCollectionExists
	}
	fromDocGen, hasFromDocGen, err := getSystemValue(snap, systemCollectionDocumentGenerationKey(from))
	if err != nil {
		_ = snap.Close()
		return err
	}
	fromIncarnation, hasFromIncarnation, err := getSystemValue(snap, nativeCatalogIncarnationPrefix+from)
	if err != nil {
		_ = snap.Close()
		return err
	}
	var fromVecVers map[string][]byte
	if len(fromCatalog.meta.VectorIndexes) > 0 {
		fromVecVers = make(map[string][]byte, len(fromCatalog.meta.VectorIndexes))
		for _, vidx := range fromCatalog.meta.VectorIndexes {
			raw, ok, vErr := getSystemValue(snap, nativeVectorVersionKey(from, vidx.Name))
			if vErr != nil {
				_ = snap.Close()
				return vErr
			}
			if ok {
				fromVecVers[vidx.Name] = bytes.Clone(raw)
			}
		}
	}
	_ = snap.Close()

	toMetaCopy := *fromCatalog.meta.copy()
	toMetaCopy.Name = to
	toMeta, err := normalizeCollectionMeta(toMetaCopy)
	if err != nil {
		return err
	}
	toMetaBytes, err := encodeCollectionMeta(toMeta)
	if err != nil {
		return err
	}

	fromRootNames := collectionRootNames(fromCatalog.meta)
	toRootNames := collectionRootNames(toMeta)
	if len(fromRootNames) != len(toRootNames) {
		return fmt.Errorf("collections: rename root count mismatch (%d vs %d)", len(fromRootNames), len(toRootNames))
	}

	entryMap := make(map[string]systemTargetEntry, 8+2*len(fromRootNames))
	setTombstone := func(key string) {
		entryMap[key] = systemTargetEntry{
			key:   []byte(key),
			flags: node.FlagTombstone,
		}
	}
	setInline := func(key string, value []byte) {
		entryMap[key] = systemTargetEntry{
			key:   []byte(key),
			value: value,
			flags: node.FlagInline,
		}
	}

	// 1. Tombstone existing target catalog & root entries when dropTarget=true.
	if toCatalog != nil {
		setTombstone(systemCollectionMetaKey(to))
		setTombstone(nativeCatalogIncarnationPrefix + to)
		setTombstone(systemCollectionDocumentGenerationKey(to))
		for _, rootName := range collectionRootNames(toCatalog.meta) {
			setTombstone(systemCollectionRootKey(rootName))
			setTombstone(systemCollectionRootOverlayKey(rootName))
		}
		for _, vidx := range toCatalog.meta.VectorIndexes {
			setTombstone(nativeVectorVersionKey(to, vidx.Name))
		}
	}

	// 2. Tombstone source catalog & root entries.
	setTombstone(systemCollectionMetaKey(from))
	setTombstone(nativeCatalogIncarnationPrefix + from)
	setTombstone(systemCollectionDocumentGenerationKey(from))
	for _, rootName := range fromRootNames {
		setTombstone(systemCollectionRootKey(rootName))
		setTombstone(systemCollectionRootOverlayKey(rootName))
	}
	for _, vidx := range fromCatalog.meta.VectorIndexes {
		setTombstone(nativeVectorVersionKey(from, vidx.Name))
	}

	// 3. Populate renamed target catalog & root entries (overwriting any
	// matching target tombstones from step 1).
	setInline(systemCollectionMetaKey(to), toMetaBytes)
	if hasFromIncarnation {
		setInline(nativeCatalogIncarnationPrefix+to, bytes.Clone(fromIncarnation))
	}
	if hasFromDocGen {
		setInline(systemCollectionDocumentGenerationKey(to), bytes.Clone(fromDocGen))
	}
	for i, fromRootName := range fromRootNames {
		toRootName := toRootNames[i]
		if rootID, ok := fromCatalog.roots[fromRootName]; ok {
			setInline(systemCollectionRootKey(toRootName), encodeRootID(rootID))
		}
		if overlay, ok := fromCatalog.rootOverlays[fromRootName]; ok && len(overlay) > 0 {
			setInline(systemCollectionRootOverlayKey(toRootName), encodeRootIDList(overlay))
		}
	}
	for idxName, rawVer := range fromVecVers {
		setInline(nativeVectorVersionKey(to, idxName), rawVer)
	}

	entries := make([]systemTargetEntry, 0, len(entryMap))
	for _, entry := range entryMap {
		entries = append(entries, entry)
	}
	sort.Slice(entries, func(i, j int) bool {
		return bytes.Compare(entries[i].key, entries[j].key) < 0
	})

	invalidateCounts := func() {
		if c := collectionSchemaCoordinatorForDBCollection(m.db, from); c != nil {
			c.liveDocCount.invalidate()
		}
		if c := collectionSchemaCoordinatorForDBCollection(m.db, to); c != nil {
			c.liveDocCount.invalidate()
		}
	}

	var intent *backenddb.CommandWALIntent
	if m.db.CommandWALEnabled() || replay != nil {
		intent = replay
		if intent == nil {
			payload, encErr := commitlog.EncodeCatalogRenameCollectionPayload(from, to, dropTarget)
			if encErr != nil {
				return encErr
			}
			intent, err = m.db.NewCommandWALIntent(
				commitlog.CommandKindCatalogRenameCollection,
				commitlog.CommandScopeCatalog,
				commitlog.PayloadFormatCatalogRenameCollectionV1,
				payload,
			)
			if err != nil {
				return err
			}
		}
	}
	var publishErr error
	func() {
		var csCaptured bool
		if replay == nil {
			var csExclusive bool
			csCaptured, csExclusive = m.enterChangeStreamCommit()
			defer m.exitChangeStreamCommit(csExclusive)
		}
		if intent != nil {
			publishErr = m.withCommandWALPublishCoordinatorForIntent(intent, func() error {
				_, _, err := m.db.PublishStagedOrderedRootDeltaGroupWithPreflightCommandWALContextAndSystemDeltaBuilder(nil, nil, intent, func(_ backenddb.CommandWALPublishContext, _ []uint64) (iterator.UnsafeIterator, error) {
					return &systemTargetIterator{entries: entries}, nil
				})
				return err
			})
		} else {
			_, _, publishErr = m.db.PublishOrderedRootDeltaGroupWithSystemDeltaBuilder(nil, func([]uint64) (iterator.UnsafeIterator, error) {
				return &systemTargetIterator{entries: entries}, nil
			})
		}
		if replay == nil && (publishErr == nil || backenddb.CommitPublicationAccepted(publishErr) || errors.Is(publishErr, ErrCommitAmbiguous)) && csCaptured {
			m.emitRenameCollectionChangeEvent(from, to, toCatalog != nil && dropTarget)
		}
	}()
	if publishErr != nil {
		if backenddb.CommitPublicationAccepted(publishErr) || errors.Is(publishErr, ErrCommitAmbiguous) {
			invalidateCounts()
		}
		return publishErr
	}
	invalidateCounts()
	if toCoord != nil {
		toCoord.secondaryIndexCount.Store(int32(len(toMeta.Indexes)))
	}

	// Publication succeeded. Retire and detach all cached write domains for
	// both from and to while holding schemaMu so stale handles fail closed and
	// subsequent opens load the renamed catalog cleanly.
	retireDomainsForName := func(name string, coord *collectionSchemaCoordinator, domains []*collectionWriteDomain) {
		for _, domain := range domains {
			domain.dropped.Store(true)
			domain.closingWrites.Store(true)
			if owner := domain.manager; owner != nil {
				owner.domainMu.Lock()
				if owner.domains != nil && owner.domains[name] == domain {
					delete(owner.domains, name)
				}
				owner.domainMu.Unlock()
			}
			if coord != nil {
				coord.unregisterDomain(domain)
			}
		}
		if len(domains) == 0 {
			m.domainMu.Lock()
			if m.domains != nil {
				delete(m.domains, name)
			}
			m.domainMu.Unlock()
		}
	}
	retireDomainsForName(from, fromCoord, fromDomains)
	retireDomainsForName(to, toCoord, toDomains)
	detachedFromBuf := m.detachColumnarBufferForDrop(from)
	detachedToBuf := m.detachColumnarBufferForDrop(to)
	if fromCoord != nil {
		fromCoord.namespaceEpoch.Add(1)
	}
	if toCoord != nil && toCoord != fromCoord {
		toCoord.namespaceEpoch.Add(1)
	}
	detachedFromWorker := detachBackgroundColumnCompactionForCollection(m.db, from)
	detachedToWorker := detachBackgroundColumnCompactionForCollection(m.db, to)

	// Unlock schemaMu before stopping update combiners so any worker waiting on
	// lockCollectionSchemaRead unblocks cleanly without deadlocking.
	unlockSchemas()
	for _, domain := range fromDomains {
		domain.stopUpdateCombiner()
	}
	for _, domain := range toDomains {
		domain.stopUpdateCombiner()
	}
	detachedFromWorker.Stop()
	detachedToWorker.Stop()
	m.finishRetireColumnarBufferForDrop(from, detachedFromBuf)
	m.finishRetireColumnarBufferForDrop(to, detachedToBuf)
	return nil
}

func collectRetiringDomainsForCollection(m *CollectionManager, coord *collectionSchemaCoordinator, name string) []*collectionWriteDomain {
	var retiring []*collectionWriteDomain
	var seen map[*collectionWriteDomain]struct{}
	add := func(domain *collectionWriteDomain) {
		if domain == nil {
			return
		}
		if len(retiring) > 0 {
			if seen == nil {
				seen = make(map[*collectionWriteDomain]struct{}, 4)
				for _, prev := range retiring {
					seen[prev] = struct{}{}
				}
			}
			if _, dup := seen[domain]; dup {
				return
			}
			seen[domain] = struct{}{}
		}
		retiring = append(retiring, domain)
	}
	if coord != nil {
		for _, domain := range coord.snapshotDomains() {
			add(domain)
		}
	}
	add(m.existingWriteDomainForCollection(name))
	return retiring
}

// RenameCollection atomically renames a collection in the native COW catalog
// state and persists the catalog delta through the native publication pipeline.
func (m *NativeJSONManager) RenameCollection(from, to string, dropTarget bool) error {
	_, err := m.renameCollectionWithDroppedTarget(from, to, dropTarget)
	return err
}

func (m *NativeJSONManager) renameCollectionWithDroppedTarget(from, to string, dropTarget bool) (bool, error) {
	if m == nil || m.db == nil {
		return false, backenddb.ErrClosed
	}
	if strings.TrimSpace(from) == "" || strings.TrimSpace(to) == "" {
		return false, fmt.Errorf("collections: collection name must be non-empty")
	}
	if from == to {
		return false, fmt.Errorf("collections: cannot rename collection %q to itself", from)
	}
	if err := m.db.PrepareNativeProducer(); err != nil {
		return false, err
	}
	if collectionDBSchemaCoordinatorForDB(m.db) == nil {
		return false, backenddb.ErrClosed
	}

	const maxAttempts = 8
	for attempt := 0; attempt < maxAttempts; attempt++ {
		// Drain any in-flight native checkpoint build and flush pending domain
		// writes before re-keying collection metadata/roots. Otherwise an
		// in-flight build that captured from's incarnation under the old
		// collection-qualified rootKey could persist roots under from's name
		// and hand them off into the renamed collection.
		if err := m.db.SyncNativeSemanticPrefix(); err != nil && !errors.Is(err, backenddb.ErrNativeSemanticUnsupported) {
			return false, err
		}
		var droppedTarget bool
		retry, detachedFromWorker, detachedToWorker, err := m.renameCollectionOnce(from, to, dropTarget, &droppedTarget)
		detachedFromWorker.Stop()
		detachedToWorker.Stop()
		if err == nil {
			return droppedTarget, nil
		}
		if !retry {
			return droppedTarget, err
		}
	}
	return false, ErrConcurrentMutation
}

func (m *NativeJSONManager) renameCollectionOnce(from, to string, dropTarget bool, droppedTarget *bool) (retry bool, detachedFromWorker, detachedToWorker *BackgroundColumnCompactionController, resultErr error) {
	coord := collectionDBSchemaCoordinatorForDB(m.db)
	if coord == nil {
		return false, nil, nil, backenddb.ErrClosed
	}
	coord.nativeCreateMu.Lock()
	defer coord.nativeCreateMu.Unlock()
	m.mu.Lock()
	defer m.mu.Unlock()

	capture, err := m.db.CaptureNativeSemanticState()
	if err != nil {
		return false, nil, nil, err
	}
	defer func() { resultErr = errors.Join(resultErr, capture.Close()) }()
	basis := capture.State()
	base, ok := basis.(*nativeEngineVersion)
	if basis != nil && !ok {
		return false, nil, nil, backenddb.ErrNativeSemanticUnsupported
	}
	if base == nil {
		base, err = importNativeJSONCatalog(capture)
		if base != nil {
			defer func() {
				record := base.Release()
				base = nil
				resultErr = errors.Join(resultErr, finishPrivateNative(record))
			}()
		}
		if err != nil {
			return false, nil, nil, err
		}
	}

	existing, found := base.names.Get(from)
	if !found || existing == nil {
		return false, nil, nil, ErrCollectionNotFound
	}
	if err := validateRenameCollectionMeta(from, *existing.schema.meta); err != nil {
		return false, nil, nil, err
	}
	target, targetFound := base.names.Get(to)
	if targetFound && target != nil && !dropTarget {
		return false, nil, nil, ErrCollectionExists
	}
	if droppedTarget != nil {
		*droppedTarget = targetFound && target != nil && dropTarget
	}
	// If a concurrent writer staged new pending mutations on from (or target)
	// after SyncNativeSemanticPrefix returned, retry to flush them before
	// re-keying so no checkpoint build can capture pending writes under from.
	if existing.pending.Len() > 0 || (target != nil && target.pending.Len() > 0) {
		return true, nil, nil, backenddb.ErrRootPublicationBasisMismatch
	}

	toMetaCopy := *existing.schema.meta.copy()
	toMetaCopy.Name = to
	toMeta, err := normalizeCollectionMeta(toMetaCopy)
	if err != nil {
		return false, nil, nil, err
	}
	encodedMeta, err := encodeCollectionMeta(toMeta)
	if err != nil {
		return false, nil, nil, err
	}
	counter, err := nativeCatalogIdentityRecord(base.nextIncarnation, true)
	if err != nil {
		return false, nil, nil, err
	}
	identity, err := nativeCatalogIdentityRecord(existing.incarnation, false)
	if err != nil {
		return false, nil, nil, err
	}

	effectMap := make(map[string]memtable.COWMutation, 16)
	setTombstone := func(key string) {
		effectMap[key] = memtable.COWMutation{
			Key:   []byte(key),
			Flags: node.FlagTombstone,
		}
	}
	setInline := func(key string, value []byte) {
		effectMap[key] = memtable.COWMutation{
			Key:   []byte(key),
			Value: value,
			Flags: node.FlagInline,
		}
	}

	// 1. Tombstone existing target catalog & root entries when overwriting.
	if target != nil {
		setTombstone(systemCollectionMetaKey(to))
		setTombstone(nativeCatalogIncarnationPrefix + to)
		setTombstone(systemCollectionDocumentGenerationKey(to))
		for _, rootName := range collectionRootNames(*target.schema.meta) {
			setTombstone(systemCollectionRootKey(rootName))
			setTombstone(systemCollectionRootOverlayKey(rootName))
		}
		for _, vidx := range target.schema.meta.VectorIndexes {
			setTombstone(nativeVectorVersionKey(to, vidx.Name))
		}
	}

	// 2. Tombstone source catalog & root entries.
	setTombstone(systemCollectionMetaKey(from))
	setTombstone(nativeCatalogIncarnationPrefix + from)
	setTombstone(systemCollectionDocumentGenerationKey(from))
	for _, rootName := range collectionRootNames(*existing.schema.meta) {
		setTombstone(systemCollectionRootKey(rootName))
		setTombstone(systemCollectionRootOverlayKey(rootName))
	}
	for _, vidx := range existing.schema.meta.VectorIndexes {
		setTombstone(nativeVectorVersionKey(from, vidx.Name))
	}

	// 3. Populate renamed target catalog & live root entries.
	setInline(nativeCatalogNextIncarnationKey, counter[:])
	setInline(systemCollectionMetaKey(to), encodedMeta)
	setInline(nativeCatalogIncarnationPrefix+to, identity[:])
	setInline(systemCollectionDocumentGenerationKey(to), encodeRootID(existing.documentGeneration))
	existing.domains.Scan(func(domainName string, d *nativeDomainState) bool {
		if d == nil {
			return true
		}
		if d.baseRoot != 0 {
			setInline(systemCollectionRootKey(to+"/"+domainName), encodeRootID(d.baseRoot))
		}
		if index, ok := strings.CutPrefix(domainName, "vector-index/"); ok {
			ver := nativeVectorVersionRecord(d.interpretation, d.sourceGeneration)
			setInline(nativeVectorVersionKey(to, index), bytes.Clone(ver[:]))
		}
		return true
	})

	effects := make([]memtable.COWMutation, 0, len(effectMap))
	for _, effect := range effectMap {
		effects = append(effects, effect)
	}
	sort.Slice(effects, func(i, j int) bool {
		return bytes.Compare(effects[i].Key, effects[j].Key) < 0
	})

	next, err := prepareNativeCatalogRename(base, existing, target, &toMeta, effects)
	if err != nil {
		if next != nil {
			err = errors.Join(err, finishPrivateNative(next.Release()))
		}
		return false, nil, nil, err
	}
	native := &backenddb.NativePreparedPublication{
		State:         next,
		Basis:         basis,
		StartSequence: capture.LogicalSequence(),
	}
	payload, err := commitlog.EncodeCatalogRenameCollectionPayload(from, to, dropTarget)
	if err != nil {
		return false, nil, nil, errors.Join(err, cancelPrivateNativePublication(native))
	}
	intent, err := m.db.NewTrustedCommandWALIntent(
		commitlog.CommandKindCatalogRenameCollection,
		commitlog.CommandScopeCatalog,
		commitlog.PayloadFormatCatalogRenameCollectionV1,
		payload,
	)
	if err != nil {
		return false, nil, nil, errors.Join(err, cancelPrivateNativePublication(native))
	}
	result, err := m.db.WriteNativePublication(native, intent, false)
	if !result.Consumed {
		err = errors.Join(err, cancelPrivateNativePublication(native))
	}
	if err == nil || result.Assigned || result.LogicalInstalled || result.Uncertain || backenddb.CommitPublicationAccepted(err) || errors.Is(err, ErrCommitAmbiguous) {
		if c := collectionSchemaCoordinatorForDBCollection(m.db, from); c != nil {
			c.liveDocCount.invalidate()
		}
		if c := collectionSchemaCoordinatorForDBCollection(m.db, to); c != nil {
			c.liveDocCount.invalidate()
		}
	}
	if err != nil {
		if result.Assigned || result.LogicalInstalled {
			detachedFromWorker, detachedToWorker = detachRenameBackgroundCompactionWithSchemaFence(m.db, from, to)
			return false, detachedFromWorker, detachedToWorker, err
		}
		if !result.Assigned && !result.LogicalInstalled && !result.Uncertain && errors.Is(err, backenddb.ErrRootPublicationBasisMismatch) {
			return true, nil, nil, err
		}
		return false, nil, nil, err
	}
	m.openCache.Delete(from)
	m.openCache.Delete(to)
	detachedFromWorker, detachedToWorker = detachRenameBackgroundCompactionWithSchemaFence(m.db, from, to)
	if c := collectionSchemaCoordinatorForDBCollection(m.db, to); c != nil {
		c.secondaryIndexCount.Store(int32(len(toMeta.Indexes)))
	}
	return false, detachedFromWorker, detachedToWorker, nil
}

// prepareNativeCatalogRename builds the next nativeEngineVersion for renaming
// old to toMeta, optionally dropping an existing target collection atomically
// when target != nil.
func prepareNativeCatalogRename(base *nativeEngineVersion, old, target *nativeCollectionState, toMeta *CollectionMeta, effects []memtable.COWMutation) (next *nativeEngineVersion, resultErr error) {
	if base == nil || base.names == nil || base.collections == nil || base.pending == nil || old == nil || toMeta == nil || len(effects) == 0 {
		return nil, backenddb.ErrNativeSemanticUnsupported
	}
	scratch, err := newNativeEnginePreparation(base, 1, 0, base.allocator)
	if err != nil {
		return nil, err
	}
	sp := scratch.preparation
	defer func() {
		sp.sealPrivateBuilders(scratch)
		sp = nil
		work := scratch.Release()
		scratch = nil
		resultErr = errors.Join(resultErr, finishPrivateNative(work))
	}()
	admit := func(n uint64) (cowbtree.OwnedMapLease, error) { return base.allocator.AdmitNativeBytes(n) }
	sp.schema, err = newNativeSchemaState(toMeta, admit)
	if err != nil {
		return nil, err
	}
	sp.domainBuilder, err = cowbtree.NewOwnedMapBuilder(old.domains, 0, nativeDomainLifetime{}, admit)
	if err != nil {
		return nil, err
	}
	sp.pendingDomainBuilder, err = cowbtree.NewOwnedMapBuilder(old.pending, 0, nativeDomainLifetime{}, admit)
	if err != nil {
		return nil, err
	}
	sp.domains = sp.domainBuilder.Seal()
	sp.pendingDomains = sp.pendingDomainBuilder.Seal()
	sp.domainBuilder, sp.pendingDomainBuilder = nil, nil

	replacement, err := newNativeCollectionState(old.incarnation, old.documentGeneration, sp.schema, sp.domains, sp.pendingDomains, admit)
	if err != nil {
		return nil, err
	}
	sp.schema, sp.domains, sp.pendingDomains = nil, nil, nil
	sp.ownedCollections = append(sp.ownedCollections, replacement)

	if target == nil {
		return prepareNativeCatalogReplacement(base, old, replacement, effects)
	}

	// Overwrite target: validate both old and target belong to base.
	byFrom, namedFrom := base.names.Get(old.schema.meta.Name)
	byFromID, idFrom := base.collections.Get(old.incarnation)
	if !namedFrom || !idFrom || byFrom != old || byFromID != old {
		return nil, backenddb.ErrRootPublicationBasisMismatch
	}
	byTo, namedTo := base.names.Get(target.schema.meta.Name)
	byToID, idTo := base.collections.Get(target.incarnation)
	if !namedTo || !idTo || byTo != target || byToID != target || target == old || target.schema.meta.Name != replacement.schema.meta.Name {
		return nil, backenddb.ErrRootPublicationBasisMismatch
	}
	if !nativeCatalogReplacementEffectsValid(old, replacement, base.nextIncarnation, effects) {
		return nil, errNativeCatalogIdentity
	}

	next, err = newNativeEnginePreparation(base, 1, 0, base.allocator)
	if err != nil {
		return nil, err
	}
	p := next.preparation
	defer p.sealPrivateBuilders(next)
	(nativeCollectionLifetime{}).Retain(replacement)
	p.ownedCollections = append(p.ownedCollections, replacement)
	next.nextIncarnation = base.nextIncarnation
	next.catalog, err = prepareNativeCatalogUpdate(base.catalog, effects, base.allocator)
	if err != nil {
		return next, err
	}
	p.names, err = cowbtree.NewOwnedMapBuilder(base.names, 2, nativeCollectionLifetime{}, admit)
	if err != nil {
		return next, err
	}
	p.collections, err = cowbtree.NewOwnedMapBuilder(base.collections, 2, nativeCollectionLifetime{}, admit)
	if err != nil {
		return next, err
	}
	p.pending, err = cowbtree.NewOwnedMapBuilder(base.pending, 2, nativeCollectionLifetime{}, admit)
	if err != nil {
		return next, err
	}
	if err = p.names.Delete(old.schema.meta.Name); err != nil {
		return next, err
	}
	if err = p.names.Set(replacement.schema.meta.Name, replacement); err != nil {
		return next, err
	}
	if err = p.collections.Delete(target.incarnation); err != nil {
		return next, err
	}
	if err = p.collections.Set(replacement.incarnation, replacement); err != nil {
		return next, err
	}
	if err = p.pending.Delete(target.incarnation); err != nil {
		return next, err
	}
	if replacement.pending.Len() == 0 {
		err = p.pending.Delete(replacement.incarnation)
	} else {
		err = p.pending.Set(replacement.incarnation, replacement)
	}
	return next, err
}

func replayCatalogRenameCollectionCommandWAL(db *backenddb.DB, env commitlog.CommandEnvelope) (replayErr error) {
	p, err := commitlog.DecodeCatalogRenameCollectionPayload(env.Payload)
	if err != nil {
		return err
	}
	manager := newCommandWALReplayCollectionManager(db)
	defer func() { replayErr = errors.Join(replayErr, manager.Close()) }()
	intent, err := db.NewCommandWALReplayIntent(env)
	if err != nil {
		return err
	}
	return manager.renameCollectionWithCommandWALIntent(p.From, p.To, p.DropTarget, intent)
}

// validateRenameCollectionMeta rejects collections whose immutable binary
// manifest or physical asset headers embed the source collection name
// (typed-column storage or vector indexes), which cannot be renamed safely via
// O(1) catalog-only root re-keying.
func validateRenameCollectionMeta(from string, meta CollectionMeta) error {
	if meta.Options.ColumnSidecars != nil || len(meta.VectorIndexes) > 0 {
		return fmt.Errorf("%w: collection %q has typed-column or vector storage enabled", ErrRenameCollectionUnsupported, from)
	}
	if cfgVal := reflect.ValueOf(&meta.Options).Elem().FieldByName("Column" + "Store"); cfgVal.IsValid() && !cfgVal.IsNil() {
		return fmt.Errorf("%w: collection %q has typed-column or vector storage enabled", ErrRenameCollectionUnsupported, from)
	}
	return nil
}
