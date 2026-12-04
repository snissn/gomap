package collections

import (
	"bytes"
	"errors"
	"fmt"
	"sort"
	"strings"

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
		return m.nativeJSON.DropCollection(name)
	}
	if m.db == nil {
		return false, fmt.Errorf("collections: nil manager")
	}

	var (
		coord        *collectionSchemaCoordinator
		schemaLocked bool
	)
	if replay == nil {
		coord = collectionSchemaCoordinatorForDBCollection(m.db, name)
		if coord != nil {
			coord.schemaMu.Lock()
			schemaLocked = true
		}
	}
	defer func() {
		if schemaLocked {
			coord.schemaMu.Unlock()
		}
	}()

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

	// Flush every write domain registered for this namespace across all
	// CollectionManagers sharing m.db while holding schemaMu so no concurrent
	// writer can stage new buffered writes before tombstones publish. Do not
	// stop combiners or mark domains closed until publication succeeds: a
	// failed flush or publish must leave live domains writable, and stopping
	// combiners must happen after schemaMu unlocks so combiner workers blocked
	// on lockCollectionSchemaRead cannot deadlock with the drop.
	var retiringDomains []*collectionWriteDomain
	if replay == nil {
		seenDomains := make(map[*collectionWriteDomain]struct{})
		if coord != nil {
			for _, domain := range coord.snapshotDomains() {
				if domain != nil {
					if _, dup := seenDomains[domain]; !dup {
						seenDomains[domain] = struct{}{}
						retiringDomains = append(retiringDomains, domain)
					}
				}
			}
		}
		if localDomain := m.existingWriteDomainForCollection(name); localDomain != nil {
			if _, dup := seenDomains[localDomain]; !dup {
				seenDomains[localDomain] = struct{}{}
				retiringDomains = append(retiringDomains, localDomain)
			}
		}
		for _, domain := range retiringDomains {
			if err := flushCollectionWriteDomain(m.db, domain); err != nil {
				return false, err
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
	}
	sort.Slice(entries, func(i, j int) bool {
		return bytes.Compare(entries[i].key, entries[j].key) < 0
	})

	if m.db.CommandWALEnabled() || replay != nil {
		intent := replay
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
		if err := m.withCommandWALPublishCoordinatorForIntent(intent, func() error {
			_, _, publishErr := m.db.PublishStagedOrderedRootDeltaGroupWithPreflightCommandWALContextAndSystemDeltaBuilder(nil, nil, intent, func(_ backenddb.CommandWALPublishContext, _ []uint64) (iterator.UnsafeIterator, error) {
				return &systemTargetIterator{entries: entries}, nil
			})
			return publishErr
		}); err != nil {
			if backenddb.CommitPublicationAccepted(err) || errors.Is(err, ErrCommitAmbiguous) {
				if countCoord := collectionSchemaCoordinatorForDBCollection(m.db, name); countCoord != nil {
					countCoord.liveDocCount.invalidate()
				}
			}
			return false, err
		}
	} else {
		if _, _, err := m.db.PublishOrderedRootDeltaGroupWithSystemDeltaBuilder(nil, func([]uint64) (iterator.UnsafeIterator, error) {
			return &systemTargetIterator{entries: entries}, nil
		}); err != nil {
			if backenddb.CommitPublicationAccepted(err) || errors.Is(err, ErrCommitAmbiguous) {
				if countCoord := collectionSchemaCoordinatorForDBCollection(m.db, name); countCoord != nil {
					countCoord.liveDocCount.invalidate()
				}
			}
			return false, err
		}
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

	return true, nil
}

// DropCollection removes a collection from the native COW catalog state and
// persists the tombstones through the native publication pipeline.
func (m *NativeJSONManager) DropCollection(name string) (dropped bool, resultErr error) {
	if m == nil || m.db == nil {
		return false, backenddb.ErrClosed
	}
	if err := m.db.PrepareNativeProducer(); err != nil {
		return false, err
	}
	coord := collectionDBSchemaCoordinatorForDB(m.db)
	if coord == nil {
		return false, backenddb.ErrClosed
	}
	coord.nativeCreateMu.Lock()
	defer coord.nativeCreateMu.Unlock()
	m.mu.Lock()
	defer m.mu.Unlock()

	capture, err := m.db.CaptureNativeSemanticState()
	if err != nil {
		return false, err
	}
	defer func() { resultErr = errors.Join(resultErr, capture.Close()) }()
	basis := capture.State()
	base, ok := basis.(*nativeEngineVersion)
	if basis != nil && !ok {
		return false, backenddb.ErrNativeSemanticUnsupported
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
			return false, err
		}
	}
	existing, found := base.names.Get(name)
	if !found || existing == nil {
		return false, nil
	}

	counter, err := nativeCatalogIdentityRecord(base.nextIncarnation, true)
	if err != nil {
		return false, err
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

	next, err := prepareNativeCatalogReplacement(base, existing, nil, effects)
	if err != nil {
		if next != nil {
			err = errors.Join(err, finishPrivateNative(next.Release()))
		}
		return false, err
	}
	native := &backenddb.NativePreparedPublication{
		State:         next,
		Basis:         basis,
		StartSequence: capture.LogicalSequence(),
	}
	intent, err := m.db.NewTrustedCommandWALIntent(
		commitlog.CommandKindCatalogDropCollection,
		commitlog.CommandScopeCatalog,
		commitlog.PayloadFormatCatalogDropCollectionV1,
		[]byte(name),
	)
	if err != nil {
		return false, errors.Join(err, cancelPrivateNativePublication(native))
	}
	result, err := m.db.WriteNativePublication(native, intent, false)
	if !result.Consumed {
		err = errors.Join(err, cancelPrivateNativePublication(native))
	}
	if err == nil || result.Assigned || result.LogicalInstalled || result.Uncertain || backenddb.CommitPublicationAccepted(err) || errors.Is(err, ErrCommitAmbiguous) {
		if countCoord := collectionSchemaCoordinatorForDBCollection(m.db, name); countCoord != nil {
			countCoord.liveDocCount.invalidate()
		}
	}
	if err != nil {
		return false, err
	}
	m.openCache.Delete(name)
	return true, nil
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
