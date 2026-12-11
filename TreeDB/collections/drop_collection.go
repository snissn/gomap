package collections

import (
	"bytes"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/commitlog"
	"github.com/snissn/gomap/TreeDB/internal/iterator"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
	"github.com/snissn/gomap/TreeDB/node"
)

// DropCollection atomically removes the named collection's catalog metadata and
// registered root entries from the system root after flushing and evicting any
// in-memory write domain state. It returns (false, nil) when the collection does
// not exist.
func (m *CollectionManager) DropCollection(name string) (bool, error) {
	return m.dropCollectionWithCommandWALIntent(name, nil)
}

// DropCollectionsByPrefix drops every collection whose name starts with prefix
// (for example, "mydb." to mirror dropDatabase) and returns the sorted list of
// dropped collection names.
func (m *CollectionManager) DropCollectionsByPrefix(prefix string) ([]string, error) {
	if m == nil {
		return nil, fmt.Errorf("collections: nil manager")
	}
	if m.isClosing() {
		return nil, fmt.Errorf("collections: manager is closing")
	}
	if strings.TrimSpace(prefix) == "" {
		return nil, fmt.Errorf("collections: drop prefix must be non-empty")
	}
	metas, err := m.ListCollections()
	if err != nil {
		return nil, err
	}
	targets := make([]string, 0, len(metas))
	for _, meta := range metas {
		if strings.HasPrefix(meta.Name, prefix) {
			targets = append(targets, meta.Name)
		}
	}
	sort.Strings(targets)
	dropped := make([]string, 0, len(targets))
	for _, name := range targets {
		ok, err := m.DropCollection(name)
		if err != nil {
			return dropped, err
		}
		if ok {
			dropped = append(dropped, name)
		}
	}
	return dropped, nil
}

func (m *CollectionManager) dropCollectionWithCommandWALIntent(name string, replay *backenddb.CommandWALIntent) (bool, error) {
	if m == nil {
		return false, fmt.Errorf("collections: nil manager")
	}
	if m.isClosing() {
		return false, fmt.Errorf("collections: manager is closing")
	}
	if strings.TrimSpace(name) == "" {
		return false, fmt.Errorf("collections: collection name must be non-empty")
	}
	if m.nativeJSON != nil && replay == nil {
		csCaptured, csExclusive := m.enterChangeStreamCommit()
		defer m.exitChangeStreamCommit(csExclusive)
		dropped, err := m.nativeJSON.DropCollection(name)
		if err == nil && dropped && csCaptured {
			m.emitDropCollectionChangeEvent(name)
		}
		return dropped, err
	}
	if m.db == nil {
		return false, fmt.Errorf("collections: nil manager")
	}

	var (
		coord                 *collectionSchemaCoordinator
		schemaLocked          bool
		releaseAsyncHold      func()
		inlineUnlocks         [2]collectionMutationUnlock
		domainMutationUnlocks = inlineUnlocks[:0]
	)
	releaseDomainMutationLocks := func() {
		for i := len(domainMutationUnlocks) - 1; i >= 0; i-- {
			domainMutationUnlocks[i].Unlock()
		}
		domainMutationUnlocks = domainMutationUnlocks[:0]
	}
	if replay == nil {
		coord = collectionSchemaCoordinatorForDBCollection(m.db, name)
		if coord != nil {
			coord.schemaMu.Lock()
			schemaLocked = true
		}
	}
	defer func() {
		releaseDomainMutationLocks()
		if schemaLocked {
			coord.schemaMu.Unlock()
		}
		if releaseAsyncHold != nil {
			releaseAsyncHold()
		}
	}()

	var retiringDomains []*collectionWriteDomain
	if replay == nil {
		var seenDomains map[*collectionWriteDomain]struct{}
		if coord != nil {
			for _, domain := range coord.snapshotDomains() {
				if domain != nil {
					if len(retiringDomains) > 0 {
						if seenDomains == nil {
							seenDomains = make(map[*collectionWriteDomain]struct{}, 4)
							for _, prev := range retiringDomains {
								seenDomains[prev] = struct{}{}
							}
						}
						if _, dup := seenDomains[domain]; dup {
							continue
						}
						seenDomains[domain] = struct{}{}
					}
					retiringDomains = append(retiringDomains, domain)
				}
			}
		}
		if localDomain := m.existingWriteDomainForCollection(name); localDomain != nil {
			dup := false
			if seenDomains != nil {
				_, dup = seenDomains[localDomain]
			} else {
				for _, prev := range retiringDomains {
					if prev == localDomain {
						dup = true
						break
					}
				}
			}
			if !dup {
				retiringDomains = append(retiringDomains, localDomain)
			}
		}
	}

	// Without CommandWAL (e.g. no_wal_fast), buffered writes in retiring
	// domains are purely in-memory and belong solely to the collection being
	// dropped. Hold and wait for any already-running async flush, then acquire
	// each retiring domain's mutation lock before reading the catalog snapshot
	// so neither async flushes nor concurrent synchronous FlushAll()/Flush()
	// calls can publish new roots after the snapshot is taken or resurrect
	// dropped documents after tombstone publication.
	skipDomainFlush := !m.db.CommandWALEnabled() && replay == nil
	if skipDomainFlush && len(retiringDomains) > 0 {
		releaseAsyncHold = m.holdIndexedAsyncFlushForSync(retiringDomains)
		for _, domain := range retiringDomains {
			domain.waitIndexedAsyncFlush()
		}
		for _, domain := range retiringDomains {
			domainMutationUnlocks = append(domainMutationUnlocks, lockCollectionDomainMutation(domain))
		}
	}

	// Verify the collection exists before flushing or stopping write domains so
	// a catalog-load error or missing collection never leaves a live collection
	// unwritable.
	snap := m.db.AcquireSnapshot()
	if snap == nil {
		return false, fmt.Errorf("collections: database is closed")
	}
	catalog, err := loadCollectionCatalog(snap, name)
	_ = snap.Close()
	if err != nil {
		return false, err
	}
	if catalog == nil {
		if replay != nil {
			if err := m.db.PublishStagedCommandWALNoop(replay, false); err != nil {
				return false, err
			}
		}
		return false, nil
	}

	if replay == nil {
		if skipDomainFlush {
			for _, domain := range retiringDomains {
				if err := domain.consumeIndexedAsyncFlushError(); err != nil {
					return false, err
				}
			}
		} else {
			// Flush every write domain registered for this namespace across all
			// CollectionManagers sharing m.db while holding schemaMu so no
			// concurrent writer can stage new buffered writes before tombstones
			// publish. Do not stop combiners or mark domains closed until
			// publication succeeds: a failed flush or publish must leave live
			// domains writable, and stopping combiners must happen after
			// schemaMu unlocks so combiner workers blocked on
			// lockCollectionSchemaRead cannot deadlock with the drop.
			for _, domain := range retiringDomains {
				if err := flushCollectionWriteDomain(m.db, domain); err != nil {
					return false, err
				}
			}
		}
	}

	rootNames := collectionRootNames(catalog.meta)
	entries := make([]systemTargetEntry, 0, 3+2*len(rootNames))
	entries = append(entries,
		systemTargetEntry{
			key:   []byte(systemCollectionMetaKey(name)),
			flags: node.FlagTombstone,
		},
		systemTargetEntry{
			key:   []byte(nativeCatalogIncarnationPrefix + name),
			flags: node.FlagTombstone,
		},
		systemTargetEntry{
			key:   []byte(systemCollectionDocumentGenerationKey(name)),
			flags: node.FlagTombstone,
		},
	)
	for _, rootName := range rootNames {
		if !skipDomainFlush {
			entries = append(entries,
				systemTargetEntry{
					key:   []byte(systemCollectionRootKey(rootName)),
					flags: node.FlagTombstone,
				},
				systemTargetEntry{
					key:   []byte(systemCollectionRootOverlayKey(rootName)),
					flags: node.FlagTombstone,
				},
			)
			continue
		}
		if _, hasRoot := catalog.roots[rootName]; hasRoot {
			entries = append(entries, systemTargetEntry{
				key:   []byte(systemCollectionRootKey(rootName)),
				flags: node.FlagTombstone,
			})
		}
		if _, hasOverlay := catalog.rootOverlays[rootName]; hasOverlay {
			entries = append(entries, systemTargetEntry{
				key:   []byte(systemCollectionRootOverlayKey(rootName)),
				flags: node.FlagTombstone,
			})
		}
	}
	sort.Slice(entries, func(i, j int) bool {
		return bytes.Compare(entries[i].key, entries[j].key) < 0
	})

	var intent *backenddb.CommandWALIntent
	if m.db.CommandWALEnabled() || replay != nil {
		intent = replay
		if intent == nil {
			intent, err = m.db.NewCommandWALIntent(
				commitlog.CommandKindCatalogDropCollection,
				commitlog.CommandScopeCatalog,
				commitlog.PayloadFormatCatalogDropCollectionV1,
				[]byte(name),
			)
			if err != nil {
				return false, err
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
			m.emitDropCollectionChangeEvent(name)
		}
	}()
	if publishErr != nil {
		if backenddb.CommitPublicationAccepted(publishErr) || errors.Is(publishErr, ErrCommitAmbiguous) {
			if countCoord := collectionSchemaCoordinatorForDBCollection(m.db, name); countCoord != nil {
				countCoord.liveDocCount.invalidate()
			}
		}
		return false, publishErr
	}
	if countCoord := collectionSchemaCoordinatorForDBCollection(m.db, name); countCoord != nil {
		countCoord.liveDocCount.invalidate()
	}

	// Tombstones are now published. Mark every retiring domain dropped and
	// detach it while still holding schemaMu so any concurrent writer or queued
	// combiner batch that subsequently acquires schemaMu.RLock fails closed
	// with ErrClosed instead of mutating or resurrecting the namespace.
	for _, domain := range retiringDomains {
		domain.dropped.Store(true)
		domain.closingWrites.Store(true)
		if skipDomainFlush {
			discardDroppedCollectionWriteDomainMutationLocked(domain)
		}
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
	if len(retiringDomains) == 0 {
		m.domainMu.Lock()
		if m.domains != nil {
			delete(m.domains, name)
		}
		m.domainMu.Unlock()
	}

	releaseDomainMutationLocks()

	detachedColumnarBuf := m.detachColumnarBufferForDrop(name)
	if coord != nil {
		coord.namespaceEpoch.Add(1)
	}
	detachedBgWorker := detachBackgroundColumnCompactionForCollection(m.db, name)

	// Release schemaMu before draining/stopping update combiners so workers
	// waiting on lockCollectionSchemaRead can unblock, observe dropped=true,
	// fail closed, and exit cleanly without deadlocking.
	if schemaLocked {
		coord.schemaMu.Unlock()
		schemaLocked = false
	}
	for _, domain := range retiringDomains {
		domain.stopUpdateCombiner()
	}
	detachedBgWorker.Stop()
	m.finishRetireColumnarBufferForDrop(name, detachedColumnarBuf)

	return true, nil
}

// discardDroppedCollectionWriteDomainMutationLocked clears any unpersisted
// in-memory buffers on a retiring write domain after its collection tombstones
// have published so stale handles cannot resurrect dropped documents on a
// subsequent Flush() or FlushAll(). Caller must hold domain.mutationMu.
func discardDroppedCollectionWriteDomainMutationLocked(domain *collectionWriteDomain) {
	if domain == nil {
		return
	}
	domain.mu.Lock()
	defer domain.mu.Unlock()
	domain.setBufferedCountLocked(0)
	domain.bufferedBytes = 0
	domain.mutableCount = 0
	domain.mutableBytes = 0
	domain.rootRunCount = 0
	domain.table = nil
	domain.templateTable = nil
	domain.templateRoot = 0
	domain.hasNoIndexTableWrites.Store(false)
	domain.indexedPublishingUnits = nil
	domain.indexedFlushUnits = nil
	domain.indexedAsyncFlushDeferred = false
	domain.rootRuns = nil
	domain.rootMutableRuns = nil
	domain.rootPolicies = nil
	domain.rootBaseIDs = nil
	domain.rootValueArenas = nil
	domain.primaryOverlay = nil
	domain.fullDocumentOverlay = nil
	domain.primaryCache = nil
	domain.primaryCacheDirty = false
	domain.columnDocuments = nil
	domain.typedReceipts = nil
	domain.columnDocumentIndex = nil
	domain.reconstructionRows = 0
	domain.preparedTextInserts = nil
	domain.columnCommandBytes = 0
	domain.rawDocumentBytes = 0
	domain.publicationBytes = 0
	domain.indexedDeletesOnly = false
	domain.primaryIDIndex = nil
	domain.primaryRunIndex = nil
	domain.primaryWriteIndex = nil
	domain.uniqueValueRuns = nil
	domain.uniqueValueMutableRuns = nil
	domain.uniqueValueIndex = nil
	domain.loaded = false
	domain.catalog = nil
	domain.publishCatalogCacheLocked()
}

// nativeJSONDropPlan rebases a collection drop onto the exact current
// nativeEngineVersion under cow.appendMu so intervening background flushes or
// writes on unrelated collections never trigger ErrRootPublicationBasisMismatch.
type nativeJSONDropPlan struct {
	name            string
	incarnation     uint64
	schema          *nativeSchemaState
	nextIncarnation uint64
	effects         []memtable.COWMutation
	bootstrap       *nativeEngineVersion
	opening         backenddb.NativeSemanticCapture
	reimported      *nativeEngineVersion
}

func (p *nativeJSONDropPlan) PrepareNativePublication(latest backenddb.NativeSemanticState, exact *backenddb.Snapshot) (backenddb.NativeFinalizedPublication, error) {
	if exact == nil {
		return backenddb.NativeFinalizedPublication{}, backenddb.ErrNativeSemanticUnsupported
	}
	base, ok := latest.(*nativeEngineVersion)
	if latest != nil && !ok {
		return backenddb.NativeFinalizedPublication{}, backenddb.ErrNativeSemanticUnsupported
	}
	if base == nil {
		base = p.bootstrap
		if base == nil || p.opening == nil || p.reimported != nil {
			return backenddb.NativeFinalizedPublication{}, backenddb.ErrNativeSemanticUnsupported
		}
		before := p.opening.Snapshot()
		beforeToken, beforeOK := before.StateToken()
		afterToken, afterOK := exact.StateToken()
		beforePager, afterPager := before.Pager(), exact.Pager()
		if !beforeOK || !afterOK || beforePager == nil || afterPager == nil {
			return backenddb.NativeFinalizedPublication{}, backenddb.ErrRootPublicationBasisMismatch
		}
		if beforePager != afterPager || beforeToken.SystemRootPageID != afterToken.SystemRootPageID {
			var err error
			p.reimported, err = importNativeJSONCatalogAt(p.opening, exact)
			if err != nil {
				return backenddb.NativeFinalizedPublication{}, err
			}
			base = p.reimported
		}
	}
	if base == nil || base.inventory != nil {
		return backenddb.NativeFinalizedPublication{}, backenddb.ErrNativeSemanticUnsupported
	}
	existing, found := base.names.Get(p.name)
	if !found || existing == nil || existing.incarnation != p.incarnation || existing.schema != p.schema || base.nextIncarnation != p.nextIncarnation {
		return backenddb.NativeFinalizedPublication{}, backenddb.ErrRootPublicationBasisMismatch
	}
	next, err := prepareNativeCatalogReplacement(base, existing, nil, p.effects)
	return backenddb.NativeFinalizedPublication{State: next}, err
}

func (p *nativeJSONDropPlan) close() error {
	reimported := p.reimported
	clear(p.effects)
	*p = nativeJSONDropPlan{}
	if reimported != nil {
		return finishPrivateNative(reimported.Release())
	}
	return nil
}

func isPrePublicationNativeCOWCapacity(err error) bool {
	return err != nil &&
		errors.Is(err, memtable.ErrCOWCapacity) &&
		!errors.Is(err, ErrCommitAmbiguous) &&
		!backenddb.CommitPublicationAccepted(err)
}

// DropCollection removes a collection from the native COW catalog state and
// persists the tombstones through the native publication pipeline.
func (m *NativeJSONManager) DropCollection(name string) (dropped bool, resultErr error) {
	if m == nil || m.db == nil {
		return false, backenddb.ErrClosed
	}
	if collectionDBSchemaCoordinatorForDB(m.db) == nil {
		return false, backenddb.ErrClosed
	}

	const maxAttempts = 8
	var lastCapacityErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if attempt > 0 && lastCapacityErr != nil {
			if joinErr := m.db.JoinNativeSemanticCleanup(); joinErr != nil && !errors.Is(joinErr, backenddb.ErrNativeSemanticUnsupported) {
				return false, errors.Join(lastCapacityErr, joinErr)
			}
			time.Sleep(time.Millisecond << min(attempt-1, 4))
		}
		if err := m.db.PrepareNativeProducer(); err != nil {
			if isPrePublicationNativeCOWCapacity(err) {
				lastCapacityErr = err
				continue
			}
			return false, err
		}
		dropped, retry, capacityRetry, detachedBgWorker, err := m.dropCollectionOnce(name)
		detachedBgWorker.Stop()
		if err == nil {
			return dropped, nil
		}
		if capacityRetry {
			lastCapacityErr = err
			continue
		}
		if !retry {
			return dropped, err
		}
		lastCapacityErr = nil
	}
	if lastCapacityErr != nil {
		if !errors.Is(lastCapacityErr, ErrMutationNotAccepted) {
			lastCapacityErr = mutationNotAcceptedError(lastCapacityErr)
		}
		return false, lastCapacityErr
	}
	return false, ErrConcurrentMutation
}

func (m *NativeJSONManager) dropCollectionOnce(name string) (dropped, retry, capacityRetry bool, detachedBgWorker *BackgroundColumnCompactionController, resultErr error) {
	coord := collectionDBSchemaCoordinatorForDB(m.db)
	if coord == nil {
		return false, false, false, nil, backenddb.ErrClosed
	}
	coord.nativeCreateMu.Lock()
	defer coord.nativeCreateMu.Unlock()
	m.mu.Lock()
	defer m.mu.Unlock()

	joinCleanup := func(cleanupErr error) {
		if cleanupErr == nil {
			return
		}
		retry = false
		capacityRetry = false
		resultErr = errors.Join(resultErr, cleanupErr)
	}

	capture, err := m.db.CaptureNativeSemanticState()
	if err != nil {
		return false, false, isPrePublicationNativeCOWCapacity(err), nil, err
	}
	defer func() { joinCleanup(capture.Close()) }()
	basis := capture.State()
	base, ok := basis.(*nativeEngineVersion)
	if basis != nil && !ok {
		return false, false, false, nil, backenddb.ErrNativeSemanticUnsupported
	}
	if base == nil {
		base, err = importNativeJSONCatalog(capture)
		if base != nil {
			defer func() {
				record := base.Release()
				base = nil
				joinCleanup(finishPrivateNative(record))
			}()
		}
		if err != nil {
			return false, false, isPrePublicationNativeCOWCapacity(err), nil, err
		}
	}
	existing, found := base.names.Get(name)
	if !found || existing == nil {
		return false, false, false, nil, nil
	}

	counter, err := nativeCatalogIdentityRecord(base.nextIncarnation, true)
	if err != nil {
		return false, false, false, nil, err
	}
	rootNames := collectionRootNames(*existing.schema.meta)
	effects := make([]memtable.COWMutation, 0, 4+2*len(rootNames))
	effects = append(effects,
		memtable.COWMutation{
			Key:   []byte(nativeCatalogNextIncarnationKey),
			Value: counter[:],
		},
		memtable.COWMutation{
			Key:   []byte(systemCollectionMetaKey(name)),
			Flags: node.FlagTombstone,
		},
		memtable.COWMutation{
			Key:   []byte(nativeCatalogIncarnationPrefix + name),
			Flags: node.FlagTombstone,
		},
		memtable.COWMutation{
			Key:   []byte(systemCollectionDocumentGenerationKey(name)),
			Flags: node.FlagTombstone,
		},
	)
	for _, rootName := range rootNames {
		effects = append(effects,
			memtable.COWMutation{
				Key:   []byte(systemCollectionRootKey(rootName)),
				Flags: node.FlagTombstone,
			},
			memtable.COWMutation{
				Key:   []byte(systemCollectionRootOverlayKey(rootName)),
				Flags: node.FlagTombstone,
			},
		)
	}
	sort.Slice(effects, func(i, j int) bool {
		return bytes.Compare(effects[i].Key, effects[j].Key) < 0
	})

	plan := &nativeJSONDropPlan{
		name:            name,
		incarnation:     existing.incarnation,
		schema:          existing.schema,
		nextIncarnation: base.nextIncarnation,
		effects:         effects,
		bootstrap:       base,
		opening:         capture,
	}
	defer func() { joinCleanup(plan.close()) }()

	native := &backenddb.NativePreparedPublication{
		Basis:         basis,
		StartSequence: capture.LogicalSequence(),
		Reprepare:     plan,
	}
	intent, err := m.db.NewTrustedCommandWALIntent(
		commitlog.CommandKindCatalogDropCollection,
		commitlog.CommandScopeCatalog,
		commitlog.PayloadFormatCatalogDropCollectionV1,
		[]byte(name),
	)
	if err != nil {
		cancelErr := cancelPrivateNativePublication(native)
		return false, false, cancelErr == nil && isPrePublicationNativeCOWCapacity(err), nil, errors.Join(err, cancelErr)
	}
	result, err := m.db.WriteNativePublication(native, intent, false)
	var cancelErr error
	if !result.Consumed {
		cancelErr = cancelPrivateNativePublication(native)
		err = errors.Join(err, cancelErr)
	}
	if err == nil || result.Assigned || result.LogicalInstalled || result.Uncertain || backenddb.CommitPublicationAccepted(err) || errors.Is(err, ErrCommitAmbiguous) {
		if countCoord := collectionSchemaCoordinatorForDBCollection(m.db, name); countCoord != nil {
			countCoord.liveDocCount.invalidate()
		}
	}
	if err != nil {
		if result.Assigned || result.LogicalInstalled {
			return result.LogicalInstalled, false, false, detachBackgroundColumnCompactionWithSchemaFence(m.db, name), commitAmbiguousError("native collection drop completion", err)
		}
		prePublication := cancelErr == nil &&
			result.AssignedLSN == 0 &&
			!result.Uncertain && !result.WALCompleted && !result.WALStable &&
			!backenddb.CommitPublicationAccepted(err) && !errors.Is(err, ErrCommitAmbiguous)
		if prePublication && errors.Is(err, backenddb.ErrRootPublicationBasisMismatch) {
			return false, true, false, nil, err
		}
		if prePublication && errors.Is(err, memtable.ErrCOWCapacity) {
			return false, false, true, nil, err
		}
		return false, false, false, nil, err
	}
	m.openCache.Delete(name)
	detachedBgWorker = detachBackgroundColumnCompactionWithSchemaFence(m.db, name)
	return true, false, false, detachedBgWorker, nil
}

func replayCatalogDropCollectionCommandWAL(db *backenddb.DB, env commitlog.CommandEnvelope) (replayErr error) {
	name := string(env.Payload)
	if strings.TrimSpace(name) == "" {
		return commitlog.ErrCorrupt
	}
	manager := newCommandWALReplayCollectionManager(db)
	defer func() { replayErr = errors.Join(replayErr, manager.Close()) }()
	intent, err := db.NewCommandWALReplayIntent(env)
	if err != nil {
		return err
	}
	_, err = manager.dropCollectionWithCommandWALIntent(name, intent)
	return err
}
