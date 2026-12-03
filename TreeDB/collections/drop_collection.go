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
	if m == nil {
		return false, fmt.Errorf("collections: nil manager")
	}
	if m.isClosing() {
		return false, fmt.Errorf("collections: manager is closing")
	}
	if strings.TrimSpace(name) == "" {
		return false, fmt.Errorf("collections: collection name must be non-empty")
	}
	if m.nativeJSON != nil {
		return m.nativeJSON.DropCollection(name)
	}
	if m.db == nil {
		return false, fmt.Errorf("collections: nil manager")
	}

	// Flush buffered writes and stop any update combiner for this collection so
	// buffered state cannot resurrect or race with a subsequent recreate.
	if err := m.FlushAll(); err != nil {
		return false, err
	}
	if domain := m.existingWriteDomainForCollection(name); domain != nil {
		domain.stopUpdateCombiner()
	}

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
		return false, nil
	}

	rootNames := collectionRootNames(catalog.meta)
	entries := make([]systemTargetEntry, 0, 1+len(rootNames))
	entries = append(entries, systemTargetEntry{
		key:   []byte(systemCollectionMetaKey(name)),
		flags: node.FlagTombstone,
	})
	for _, rootName := range rootNames {
		entries = append(entries, systemTargetEntry{
			key:   []byte(systemCollectionRootKey(rootName)),
			flags: node.FlagTombstone,
		})
	}
	sort.Slice(entries, func(i, j int) bool {
		return bytes.Compare(entries[i].key, entries[j].key) < 0
	})

	if _, _, err := m.db.PublishOrderedRootDeltaGroupWithSystemDeltaBuilder(nil, func([]uint64) (iterator.UnsafeIterator, error) {
		return &systemTargetIterator{entries: entries}, nil
	}); err != nil {
		return false, err
	}

	m.domainMu.Lock()
	if m.domains != nil {
		delete(m.domains, name)
	}
	m.domainMu.Unlock()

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
	effects := make([]memtable.COWMutation, 0, 3+len(rootNames))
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
	)
	for _, rootName := range rootNames {
		effects = append(effects, memtable.COWMutation{
			Key:   []byte(systemCollectionRootKey(rootName)),
			Flags: node.FlagTombstone,
		})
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
	if err != nil {
		return false, err
	}
	m.openCache.Delete(name)
	return true, nil
}

func replayCatalogDropCollectionCommandWAL(db *backenddb.DB, env commitlog.CommandEnvelope) error {
	name := string(env.Payload)
	if strings.TrimSpace(name) == "" {
		return commitlog.ErrCorrupt
	}
	mgr := NewCommandWALReplayCollectionManager(db)
	_, err := mgr.DropCollection(name)
	return err
}
