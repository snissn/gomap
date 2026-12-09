package collections

import (
	"errors"
	"fmt"
	"sync"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/brq"
	"github.com/snissn/gomap/TreeDB/internal/mappedresource"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
	"github.com/snissn/gomap/TreeDB/internal/quantizedasset"
	"github.com/snissn/gomap/TreeDB/internal/rabitq"
)

type collectionVectorIndexPreparedSearchFamily uint8

const (
	collectionVectorIndexPreparedSearchFamilyExactHNSWPack collectionVectorIndexPreparedSearchFamily = iota + 1
	collectionVectorIndexPreparedSearchFamilyQuantized
	collectionVectorIndexPreparedSearchFamilyCapturedBase
)

type collectionVectorIndexPreparedSearchCacheSlot struct {
	family             collectionVectorIndexPreparedSearchFamily
	indexName          string
	quantizedIndexName string
	maxDecodedBlocks   int
}

// Native identity belongs to the complete logical cut, independently of its
// physical checkpoint. Legacy cache entries retain their original disk fence.
type nativeColumnGraphPreparedIdentity struct {
	native                                                              bool
	incarnation, documentGeneration, logicalSequence                    uint64
	manifestRoot, manifestVersion, manifestGeneration, manifestChecksum uint64
}

type collectionVectorIndexPreparedSearchCacheEntry struct {
	nativeIdentity nativeColumnGraphPreparedIdentity
	ready          chan struct{}
	building       bool
	commitSeq      uint64
	systemRoot     uint64
	prepared       *collectionVectorIndexPreparedSearch
	response       VectorIndexSearchResponse
	err            error
}

type collectionVectorIndexPreparedSearch struct {
	nativeIdentity nativeColumnGraphPreparedIdentity
	nativeLease    *memtable.COWExternalLease
	mu             sync.RWMutex

	key                string
	family             collectionVectorIndexPreparedSearchFamily
	collection         *Collection
	indexName          string
	quantizedIndexName string
	dimensions         int
	commitSeq          uint64
	systemRoot         uint64
	response           VectorIndexSearchResponse

	pack                 *columnHNSWSearchPackPreparedView
	packStatus           columnHNSWSearchPackPreparedStatus
	searcher             *VectorIndexSearcher
	capturedBase         *typedGraphCapturedBaseResources
	searchStartedForTest func()

	// primaryQuantizedReader is the immutable primary reader created when this
	// quantized prepared entry is built (same instance as quantizedReaders[0]).
	// All prepared HNSW traversal routes (scalar_u8, half-precision, fp8, sq4,
	// rabitq_1bit, rabitq_1bit_fastscan, brq_1bit) are 100% read-only on this
	// reader and share it concurrently under p.mu.RLock() without checking out
	// per-worker readers or triggering lazy reader opens on concurrent bursts.
	primaryQuantizedReader    *columnVectorGraphPhysicalRowReader
	quantizedReadersMu        sync.Mutex
	quantizedReaders          []*columnVectorGraphPhysicalRowReader
	quantizedAvailableReaders []int
	sharedQuantizedAssets     map[string]columnVectorGraphQuantizedAssetLoadStatus

	routeStats vectorIndexSearchRouteStats
	closed     bool
}

type collectionVectorIndexPreparedSearchCacheSnapshot struct {
	Entries                    int
	BuildingEntries            int
	ActiveHandles              int64
	ActiveMappedBytes          int64
	ActiveHeapCopyBytes        int64
	ActiveDerivedMetadataBytes int64
	CacheHits                  uint64
	CacheMisses                uint64
	CacheWaits                 uint64
	CacheBuilds                uint64
	Invalidations              uint64
	Closes                     uint64
	Errors                     uint64
}

type collectionVectorIndexPreparedSearchAcquireStats struct {
	HNSWSearchPackCacheHits   uint64
	HNSWSearchPackCacheMisses uint64
	HNSWSearchPackCacheWaits  uint64
	HNSWSearchPackCacheBuilds uint64
}

func (s collectionVectorIndexPreparedSearchAcquireStats) apply(stats *VectorIndexSearchStats) {
	if stats == nil {
		return
	}
	stats.HNSWSearchPackCacheHits += s.HNSWSearchPackCacheHits
	stats.HNSWSearchPackCacheMisses += s.HNSWSearchPackCacheMisses
	stats.HNSWSearchPackCacheWaits += s.HNSWSearchPackCacheWaits
	stats.HNSWSearchPackCacheBuilds += s.HNSWSearchPackCacheBuilds
}

var noCollectionForegroundReadEnd = func() {}

var collectionVectorIndexPreparedSearchBuildHookForTest struct {
	mu         sync.Mutex
	fn         func(indexName string)
	afterBuild func(*collectionVectorIndexPreparedSearch)
}

func callCollectionVectorIndexPreparedSearchBuildHookForTest(indexName string) {
	collectionVectorIndexPreparedSearchBuildHookForTest.mu.Lock()
	hook := collectionVectorIndexPreparedSearchBuildHookForTest.fn
	collectionVectorIndexPreparedSearchBuildHookForTest.mu.Unlock()
	if hook != nil {
		hook(indexName)
	}
}

func collectionVectorIndexPreparedSearchCacheSlotForOptions(opts VectorIndexSearchOptions, queryMode columnVectorGraphNativeSearchQueryMode) collectionVectorIndexPreparedSearchCacheSlot {
	if queryMode.quantized() {
		return collectionVectorIndexPreparedSearchCacheSlot{family: collectionVectorIndexPreparedSearchFamilyQuantized, indexName: opts.IndexName, quantizedIndexName: opts.QuantizedIndexName, maxDecodedBlocks: opts.MaxDecodedBlocks}
	}
	return collectionVectorIndexPreparedSearchCacheSlot{family: collectionVectorIndexPreparedSearchFamilyExactHNSWPack, indexName: opts.IndexName}
}

// WarmVectorIndexPreparedSearch opens and retains the collection-level prepared
// vector-index search state for opts without executing a query. It is intended
// for service lifecycle boundaries, such as optimize, that need the first
// request after a rebuild to reuse already-prepared no-document search assets.
func (c *Collection) WarmVectorIndexPreparedSearch(opts VectorIndexSearchOptions) (VectorIndexSearchResponse, error) {
	var response VectorIndexSearchResponse
	if opts.IncludeDocuments {
		return response, errors.New("collections: vector index WarmVectorIndexPreparedSearch does not support IncludeDocuments")
	}
	if documentFetchOptionsHasProjection(opts.DocumentFetchOptions) {
		return response, errors.New("collections: vector index warm prepared search document projection requires IncludeDocuments")
	}
	if c == nil {
		return response, errCollectionNil
	}
	if c.nativeJSON != nil {
		return c.warmNativeColumnGraphPreparedSearch(opts)
	}
	if c.db == nil {
		return response, errCollectionDBNil
	}
	if err := c.flushBufferedWrites(); err != nil {
		return response, err
	}
	statsMode, err := columnVectorGraphNativeSearchStatsModeFromPublic(opts.StatsMode)
	if err != nil {
		return response, err
	}
	queryMode, err := normalizeVectorIndexSearchQueryMode(opts.QueryMode, opts.QuantizedIndexName, opts.QuantizedRerankCandidates, opts.TopK)
	if err != nil {
		return response, err
	}
	if queryMode == columnVectorGraphNativeSearchQueryModeExact && !columnHNSWSearchPackStatsModeSupportedForSearch(statsMode) {
		return response, fmt.Errorf("%w: vector index %q WarmVectorIndexPreparedSearch requires the exact no-document hnsw_search_pack_v1 route for the selected stats mode", ErrVectorIndexSearchUnavailable, opts.IndexName)
	}
	prepared, response, acquireStats, err := c.acquireCollectionVectorIndexPreparedSearch(opts)
	if err != nil {
		acquireStats.apply(&response.Stats)
		return response, err
	}
	response = prepared.responseForSearch()
	prepared.routeStats.apply(&response.Stats)
	acquireStats.apply(&response.Stats)
	return response, nil
}

func (c *Collection) acquireCollectionVectorIndexPreparedSearch(opts VectorIndexSearchOptions) (*collectionVectorIndexPreparedSearch, VectorIndexSearchResponse, collectionVectorIndexPreparedSearchAcquireStats, error) {
	return c.acquireCollectionVectorIndexPreparedSearchWithPin(opts, false)
}

// acquireCollectionVectorIndexPreparedSearchPinned acquires the prepared search
// entry while holding prepared.mu.RLock() so a concurrent cache replacement or
// CloseVectorIndexPreparedSearchCache cannot close the returned state before
// the caller enters SearchWithBuffer/SearchQuantizedWithBuffer. On a nil error,
// the caller owns prepared.mu.RLock() and must release it (for example via
// searchWithBufferLocked or searchQuantizedWithBufferLocked).
func (c *Collection) acquireCollectionVectorIndexPreparedSearchPinned(opts VectorIndexSearchOptions) (*collectionVectorIndexPreparedSearch, VectorIndexSearchResponse, collectionVectorIndexPreparedSearchAcquireStats, error) {
	return c.acquireCollectionVectorIndexPreparedSearchWithPin(opts, true)
}

func (c *Collection) acquireCollectionVectorIndexPreparedSearchWithPin(opts VectorIndexSearchOptions, pin bool) (*collectionVectorIndexPreparedSearch, VectorIndexSearchResponse, collectionVectorIndexPreparedSearchAcquireStats, error) {
	var response VectorIndexSearchResponse
	var acquireStats collectionVectorIndexPreparedSearchAcquireStats
	if err := ValidateIndexName(opts.IndexName); err != nil {
		return nil, response, acquireStats, err
	}
	if opts.MaxDecodedBlocks < 0 {
		return nil, response, acquireStats, errors.New("collections: vector index search max_decoded_blocks cannot be negative")
	}
	queryMode, err := normalizeVectorIndexSearchQueryMode(opts.QueryMode, opts.QuantizedIndexName, opts.QuantizedRerankCandidates, opts.TopK)
	if err != nil {
		return nil, response, acquireStats, err
	}
	slot := collectionVectorIndexPreparedSearchCacheSlotForOptions(opts, queryMode)
	return c.acquireCollectionVectorIndexPreparedSearchSlotWithPin(opts, slot, nil, pin)
}

// The internal captured-base builder acquires its storage barrier only after
// winning this singleflight. Callers must not hold that barrier while waiting.
func (c *Collection) acquireCollectionVectorIndexPreparedSearchSlot(opts VectorIndexSearchOptions, slot collectionVectorIndexPreparedSearchCacheSlot, build func() (*collectionVectorIndexPreparedSearch, VectorIndexSearchResponse, error)) (*collectionVectorIndexPreparedSearch, VectorIndexSearchResponse, collectionVectorIndexPreparedSearchAcquireStats, error) {
	return c.acquireCollectionVectorIndexPreparedSearchSlotWithPin(opts, slot, build, false)
}

func (c *Collection) acquireCollectionVectorIndexPreparedSearchSlotWithPin(opts VectorIndexSearchOptions, slot collectionVectorIndexPreparedSearchCacheSlot, build func() (*collectionVectorIndexPreparedSearch, VectorIndexSearchResponse, error), pin bool) (*collectionVectorIndexPreparedSearch, VectorIndexSearchResponse, collectionVectorIndexPreparedSearchAcquireStats, error) {
	var response VectorIndexSearchResponse
	var acquireStats collectionVectorIndexPreparedSearchAcquireStats
	if c == nil {
		return nil, response, acquireStats, errCollectionNil
	}
	if c.db == nil {
		return nil, response, acquireStats, errCollectionDBNil
	}
	if c.manager != nil && c.manager.isClosing() {
		return nil, response, acquireStats, backenddb.ErrClosed
	}
	commitSeq, systemRoot := dbCommitSeqAndSystemRoot(c.db)
	if commitSeq == 0 || systemRoot == 0 || c.db.IsClosing() {
		return nil, response, acquireStats, backenddb.ErrClosed
	}

	return c.acquireCollectionVectorIndexPreparedSearchAtIdentityWithPin(opts, slot, build, c.db, commitSeq, systemRoot, nativeColumnGraphPreparedIdentity{}, pin)
}

func (c *Collection) acquireCollectionVectorIndexPreparedSearchAtIdentity(opts VectorIndexSearchOptions, slot collectionVectorIndexPreparedSearchCacheSlot, build func() (*collectionVectorIndexPreparedSearch, VectorIndexSearchResponse, error), database *backenddb.DB, commitSeq, systemRoot uint64, identity nativeColumnGraphPreparedIdentity) (*collectionVectorIndexPreparedSearch, VectorIndexSearchResponse, collectionVectorIndexPreparedSearchAcquireStats, error) {
	return c.acquireCollectionVectorIndexPreparedSearchAtIdentityWithPin(opts, slot, build, database, commitSeq, systemRoot, identity, false)
}

func (c *Collection) acquireCollectionVectorIndexPreparedSearchAtIdentityWithPin(opts VectorIndexSearchOptions, slot collectionVectorIndexPreparedSearchCacheSlot, build func() (*collectionVectorIndexPreparedSearch, VectorIndexSearchResponse, error), database *backenddb.DB, commitSeq, systemRoot uint64, identity nativeColumnGraphPreparedIdentity, pin bool) (*collectionVectorIndexPreparedSearch, VectorIndexSearchResponse, collectionVectorIndexPreparedSearchAcquireStats, error) {
	var response VectorIndexSearchResponse
	var acquireStats collectionVectorIndexPreparedSearchAcquireStats
	if database == nil || database.IsClosing() || (c.manager != nil && c.manager.isClosing()) {
		return nil, response, acquireStats, backenddb.ErrClosed
	}
	for {
		if opts.Context != nil {
			if err := opts.Context.Err(); err != nil {
				return nil, response, acquireStats, err
			}
		}
		// Fast path: check for a valid, already-built cache entry under RLock
		// so concurrent searches do not serialize on vectorBufferedSearchMu.
		c.vectorBufferedSearchMu.RLock()
		if entry := c.vectorBufferedSearch[slot]; entry != nil && !entry.building && entry.err == nil && entry.nativeIdentity == identity && (identity.native || (entry.commitSeq == commitSeq && entry.systemRoot == systemRoot)) {
			prepared := entry.prepared
			if pin && prepared != nil {
				prepared.mu.RLock()
			}
			c.vectorBufferedSearchMu.RUnlock()
			if prepared != nil {
				var hitResp VectorIndexSearchResponse
				var ok bool
				if pin {
					hitResp, ok = prepared.readyAndResponseForSearchLocked()
				} else {
					hitResp, ok = prepared.readyAndResponseForSearch()
				}
				if ok {
					c.vectorBufferedSearchHits.Add(1)
					acquireStats.HNSWSearchPackCacheHits++
					return prepared, hitResp, acquireStats, nil
				}
				if pin {
					prepared.mu.RUnlock()
				}
			}
			c.invalidateCollectionVectorIndexPreparedSearch(slot, prepared)
			continue
		}
		c.vectorBufferedSearchMu.RUnlock()

		var oldPrepared *collectionVectorIndexPreparedSearch
		c.vectorBufferedSearchMu.Lock()
		if c.vectorBufferedSearch == nil {
			c.vectorBufferedSearch = make(map[collectionVectorIndexPreparedSearchCacheSlot]*collectionVectorIndexPreparedSearchCacheEntry)
		}
		entry := c.vectorBufferedSearch[slot]
		if entry != nil && entry.building {
			ready := entry.ready
			c.vectorBufferedSearchWaits++
			acquireStats.HNSWSearchPackCacheWaits++
			c.vectorBufferedSearchMu.Unlock()
			if opts.Context == nil {
				<-ready
			} else {
				select {
				case <-ready:
				case <-opts.Context.Done():
					return nil, response, acquireStats, opts.Context.Err()
				}
			}
			if !identity.native {
				commitSeq, systemRoot = dbCommitSeqAndSystemRoot(database)
			}
			if (!identity.native && (commitSeq == 0 || systemRoot == 0)) || database.IsClosing() {
				return nil, response, acquireStats, backenddb.ErrClosed
			}
			continue
		}
		if entry != nil && entry.nativeIdentity == identity && (identity.native || (entry.commitSeq == commitSeq && entry.systemRoot == systemRoot)) {
			if entry.err != nil {
				delete(c.vectorBufferedSearch, slot)
				c.vectorBufferedSearchErrors++
				response = entry.response
				err := entry.err
				c.vectorBufferedSearchMu.Unlock()
				return nil, response, acquireStats, err
			}
			prepared := entry.prepared
			if pin && prepared != nil {
				prepared.mu.RLock()
			}
			c.vectorBufferedSearchHits.Add(1)
			acquireStats.HNSWSearchPackCacheHits++
			c.vectorBufferedSearchMu.Unlock()
			if prepared != nil {
				var hitResp VectorIndexSearchResponse
				var ok bool
				if pin {
					hitResp, ok = prepared.readyAndResponseForSearchLocked()
				} else {
					hitResp, ok = prepared.readyAndResponseForSearch()
				}
				if ok {
					return prepared, hitResp, acquireStats, nil
				}
				if pin {
					prepared.mu.RUnlock()
				}
			}
			c.invalidateCollectionVectorIndexPreparedSearch(slot, prepared)
			continue
		}
		if entry != nil {
			delete(c.vectorBufferedSearch, slot)
			oldPrepared = entry.prepared
			c.vectorBufferedSearchInvalidations++
		}
		entry = &collectionVectorIndexPreparedSearchCacheEntry{
			nativeIdentity: identity,
			ready:          make(chan struct{}),
			building:       true,
			commitSeq:      commitSeq,
			systemRoot:     systemRoot,
		}
		c.vectorBufferedSearch[slot] = entry
		c.vectorBufferedSearchMisses++
		c.vectorBufferedSearchBuilds++
		acquireStats.HNSWSearchPackCacheMisses++
		acquireStats.HNSWSearchPackCacheBuilds++
		c.vectorBufferedSearchMu.Unlock()

		if oldPrepared != nil && slot.family != collectionVectorIndexPreparedSearchFamilyCapturedBase {
			_ = oldPrepared.Close()
		}

		callCollectionVectorIndexPreparedSearchBuildHookForTest(opts.IndexName)
		var prepared *collectionVectorIndexPreparedSearch
		var buildResponse VectorIndexSearchResponse
		var buildErr error
		if build != nil {
			prepared, buildResponse, buildErr = build()
		} else {
			prepared, buildResponse, buildErr = c.openCollectionVectorIndexPreparedSearch(opts)
		}
		collectionVectorIndexPreparedSearchBuildHookForTest.mu.Lock()
		afterBuild := collectionVectorIndexPreparedSearchBuildHookForTest.afterBuild
		collectionVectorIndexPreparedSearchBuildHookForTest.mu.Unlock()
		if afterBuild != nil && buildErr == nil {
			afterBuild(prepared)
		}
		if oldPrepared != nil && slot.family == collectionVectorIndexPreparedSearchFamilyCapturedBase {
			buildErr = errors.Join(buildErr, oldPrepared.Close())
		}
		if prepared != nil {
			entry.commitSeq = prepared.commitSeq
			entry.systemRoot = prepared.systemRoot
			entry.nativeIdentity = prepared.nativeIdentity
		}
		entry.response = buildResponse
		entry.err = buildErr

		if buildErr == nil && c.manager != nil && !c.manager.registerCollectionHandleIfOpen(c) {
			buildErr = backenddb.ErrClosed
		}
		stored := false
		pinned := false
		c.vectorBufferedSearchMu.Lock()
		closing := buildErr == nil && ((c.manager != nil && c.manager.isClosing()) || database.IsClosing())
		if closing {
			buildErr = backenddb.ErrClosed
		}
		entry.prepared = prepared
		entry.building = false
		if c.vectorBufferedSearch[slot] == entry {
			if buildErr != nil {
				delete(c.vectorBufferedSearch, slot)
				c.vectorBufferedSearchErrors++
			} else {
				stored = true
				if pin && prepared != nil {
					prepared.mu.RLock()
					pinned = true
				}
			}
		}
		close(entry.ready)
		c.vectorBufferedSearchMu.Unlock()

		if !stored && prepared != nil {
			if slot.family == collectionVectorIndexPreparedSearchFamilyCapturedBase {
				buildErr = errors.Join(buildErr, prepared.Close())
			} else {
				_ = prepared.Close()
			}
		}
		if buildErr != nil {
			if pinned {
				prepared.mu.RUnlock()
			}
			return nil, buildResponse, acquireStats, buildErr
		}
		if pin && !pinned {
			if !identity.native {
				commitSeq, systemRoot = dbCommitSeqAndSystemRoot(database)
			}
			if (!identity.native && (commitSeq == 0 || systemRoot == 0)) || database.IsClosing() || (c.manager != nil && c.manager.isClosing()) {
				return nil, buildResponse, acquireStats, backenddb.ErrClosed
			}
			continue
		}
		return prepared, buildResponse, acquireStats, nil
	}
}

func (c *Collection) openCollectionVectorIndexPreparedSearch(opts VectorIndexSearchOptions) (*collectionVectorIndexPreparedSearch, VectorIndexSearchResponse, error) {
	queryMode, err := normalizeVectorIndexSearchQueryMode(opts.QueryMode, opts.QuantizedIndexName, opts.QuantizedRerankCandidates, opts.TopK)
	if err != nil {
		return nil, VectorIndexSearchResponse{}, err
	}
	if c == nil {
		return nil, VectorIndexSearchResponse{}, errCollectionNil
	}
	if c.db == nil {
		return nil, VectorIndexSearchResponse{}, errCollectionDBNil
	}
	var prepared *collectionVectorIndexPreparedSearch
	var response VectorIndexSearchResponse
	err = WithVectorPartitionStorageBarrierWithContextV1(opts.Context, c.db.Dir(), func() error {
		var err error
		if queryMode.quantized() {
			prepared, response, err = c.openCollectionVectorIndexPreparedQuantizedSearch(opts, queryMode)
		} else {
			// This cache has no snapshot/lazy document consumer: its mapped pack
			// supplies physical lifetime protection after this acquisition gate.
			prepared, response, err = c.openCollectionVectorIndexPreparedExactSearch(opts)
		}
		return err
	})
	return prepared, response, err
}

func (c *Collection) openCollectionVectorIndexPreparedExactSearch(opts VectorIndexSearchOptions) (*collectionVectorIndexPreparedSearch, VectorIndexSearchResponse, error) {
	var response VectorIndexSearchResponse
	if c == nil {
		return nil, response, errCollectionNil
	}
	if c.db == nil {
		return nil, response, errCollectionDBNil
	}
	snap := c.db.AcquireSnapshot()
	if snap == nil {
		return nil, response, backenddb.ErrClosed
	}
	defer func() { _ = snap.Close() }()

	catalog, err := c.catalogForSnapshot(snap)
	if err != nil {
		return nil, response, err
	}
	if catalog == nil {
		return nil, response, errCollectionNotFound
	}
	def, ok := findVectorIndex(catalog.meta.VectorIndexes, opts.IndexName)
	if !ok {
		return nil, response, fmt.Errorf("%w: vector index %q SearchVectorIndexWithBuffer requires a declared vector index", ErrIndexNotFound, opts.IndexName)
	}
	response.IndexName = def.Name
	response.Strategy = def.Strategy
	switch def.Strategy {
	case VectorIndexStrategyColumnGraph:
	default:
		response.Status = VectorIndexStatus{Name: def.Name, Strategy: def.Strategy, State: VectorIndexStateColumnGraphUnavailable, Reason: VectorIndexReasonUnsupportedStrategy}
		return nil, response, fmt.Errorf("%w: vector index %q SearchVectorIndexWithBuffer requires column_graph strategy; got unsupported strategy %q", ErrVectorIndexSearchUnavailable, def.Name, def.Strategy)
	}
	if _, err := normalizeVectorMetric(def.Metric); err != nil {
		response.Status = VectorIndexStatus{Name: def.Name, Strategy: def.Strategy, State: VectorIndexStateColumnGraphUnavailable, Reason: VectorIndexReasonColumnGraphUnsupportedMetric}
		return nil, response, fmt.Errorf("%w: vector index %q SearchVectorIndexWithBuffer uses unsupported metric %q", ErrVectorIndexSearchUnavailable, def.Name, def.Metric)
	}

	readerDef, graph, view, err := c.columnVectorGraphPhysicalRowReaderSnapshotViewAtSnapshot(def.Name, snap)
	if err != nil {
		status, statusErr := c.columnGraphVectorIndexStatusAtSnapshot(def.Name, snap)
		if statusErr != nil {
			if errors.Is(statusErr, ErrIndexNotFound) {
				return nil, response, fmt.Errorf("%w: vector index %q SearchVectorIndexWithBuffer requires a declared vector index", ErrIndexNotFound, def.Name)
			}
			return nil, response, statusErr
		}
		status = failClosedColumnGraphReaderOpenStatus(def, status)
		response.Status = status
		return nil, response, fmt.Errorf("%w: vector index %q SearchVectorIndexWithBuffer requires loaded column_graph state: state=%s reason=%s", ErrVectorIndexSearchUnavailable, def.Name, status.State, status.Reason)
	}
	def = readerDef
	return c.openCollectionVectorIndexPreparedExactSearchAtView(opts, def, graph, view, snapshotCommitSeq(snap), snapshotSystemRoot(snap))
}

func (c *Collection) openCollectionVectorIndexPreparedExactSearchAtView(opts VectorIndexSearchOptions, def VectorIndexDefinition, graph columnVectorGraphManifestSnapshot, view columnPhysicalScanSnapshotView, commitSeq, systemRoot uint64) (*collectionVectorIndexPreparedSearch, VectorIndexSearchResponse, error) {
	key, response, err := c.validateCollectionVectorIndexPreparedExactSearchView(opts, def, graph, view, commitSeq, systemRoot)
	if err != nil {
		return nil, response, err
	}
	return c.openCollectionVectorIndexPreparedExactSearchPack(def, graph, view, commitSeq, systemRoot, key, response)
}

func (c *Collection) validateCollectionVectorIndexPreparedExactSearchView(opts VectorIndexSearchOptions, def VectorIndexDefinition, graph columnVectorGraphManifestSnapshot, view columnPhysicalScanSnapshotView, commitSeq, systemRoot uint64) (string, VectorIndexSearchResponse, error) {
	response := VectorIndexSearchResponse{IndexName: def.Name, Strategy: def.Strategy}
	readerCatalog := view.Catalog
	if readerCatalog == nil || readerCatalog.meta.Options.ColumnStore == nil {
		return "", response, errors.New("collections: column_graph prepared collection search missing snapshot catalog")
	}
	response.IndexName = def.Name
	response.Strategy = def.Strategy
	response.Path = VectorIndexSearchPathColumnGraphNativeReader
	response.Status = VectorIndexStatus{Name: def.Name, Strategy: def.Strategy, State: VectorIndexStateColumnGraphLoaded, Loaded: true}

	key, err := collectionVectorIndexPreparedSearchCacheKey(readerCatalog.meta.Name, view.AssetNamespace, def, graph, view.VectorIndexState)
	if err != nil {
		return "", response, err
	}
	key = collectionVectorIndexPreparedSearchSnapshotCacheKey(key, commitSeq, systemRoot)
	if !columnVectorGraphDocumentIDProviderPresent(view.VectorIndexState) {
		return "", response, fmt.Errorf("%w: vector index %q SearchVectorIndexWithBuffer requires vector-index document-id state for no-document result IDs; rebuild the vector index", ErrVectorIndexSearchUnavailable, def.Name)
	}
	if err := validateColumnVectorGraphDocumentIDStateAssetPayload(c.db.ColumnAssetRootDir(), readerCatalog.meta.Name, *readerCatalog.meta.Options.ColumnStore, def, graph, view.VectorIndexState); err != nil {
		return "", response, fmt.Errorf("%w: vector index %q SearchVectorIndexWithBuffer requires valid vector-index document-id state for no-document result IDs; rebuild the vector index", ErrVectorIndexSearchUnavailable, def.Name)
	}
	return key, response, nil
}

func (c *Collection) openCollectionVectorIndexPreparedExactSearchPack(def VectorIndexDefinition, graph columnVectorGraphManifestSnapshot, view columnPhysicalScanSnapshotView, commitSeq, systemRoot uint64, key string, response VectorIndexSearchResponse) (*collectionVectorIndexPreparedSearch, VectorIndexSearchResponse, error) {
	pack, packStatus, packOpenNanos, packErr := c.openColumnHNSWSearchPackPreparedViewForReader(view.Catalog.meta.Name, *view.Catalog.meta.Options.ColumnStore, def, graph, view.VectorIndexState)
	if packErr != nil {
		response.Stats = VectorIndexSearchStats{}
		vectorIndexSearchRouteStatsForHNSWSearchPackFastStatus(vectorIndexSearchRouteStats{}, columnHNSWSearchPackPreparedStatusInvalid).apply(&response.Stats)
		return nil, response, fmt.Errorf("%w: vector index %q SearchVectorIndexWithBuffer requires valid hnsw_search_pack_v1 state; rebuild the vector index before using the buffered no-document route", ErrVectorIndexSearchUnavailable, def.Name)
	}
	if packStatus != columnHNSWSearchPackPreparedStatusDirect && packStatus != columnHNSWSearchPackPreparedStatusHeap {
		if pack != nil {
			_ = pack.Close()
		}
		response.Stats = VectorIndexSearchStats{}
		vectorIndexSearchRouteStatsForHNSWSearchPackFastStatus(vectorIndexSearchRouteStats{}, packStatus).apply(&response.Stats)
		return nil, response, fmt.Errorf("%w: vector index %q SearchVectorIndexWithBuffer requires healthy hnsw_search_pack_v1 state; rebuild the vector index before using the buffered no-document route", ErrVectorIndexSearchUnavailable, def.Name)
	}
	routeStats := vectorIndexSearchRouteStatsForHNSWSearchPackRoute(pack.routeStats(packStatus, packOpenNanos))
	return &collectionVectorIndexPreparedSearch{
		key:        key,
		family:     collectionVectorIndexPreparedSearchFamilyExactHNSWPack,
		collection: c,
		indexName:  def.Name,
		dimensions: def.Dimensions,
		commitSeq:  commitSeq,
		systemRoot: systemRoot,
		response:   response,
		pack:       pack,
		packStatus: packStatus,
		routeStats: routeStats,
	}, response, nil
}

func collectionVectorIndexPreparedSearchCacheKey(collection string, namespace string, def VectorIndexDefinition, graph columnVectorGraphManifestSnapshot, state columnVectorIndexStateSnapshot) (string, error) {
	key, err := columnVectorGraphSharedPreparedSearchCacheKey(collection, namespace, def, graph, state)
	if err != nil {
		return "", err
	}
	return "collection_buffered_hnsw_search_pack_v1|" + key, nil
}

func (c *Collection) openCollectionVectorIndexPreparedQuantizedSearch(opts VectorIndexSearchOptions, queryMode columnVectorGraphNativeSearchQueryMode) (*collectionVectorIndexPreparedSearch, VectorIndexSearchResponse, error) {
	var response VectorIndexSearchResponse
	if c == nil {
		return nil, response, errCollectionNil
	}
	if c.db == nil {
		return nil, response, errCollectionDBNil
	}
	snap := c.db.AcquireSnapshot()
	if snap == nil {
		return nil, response, backenddb.ErrClosed
	}
	closeSnapOnErr := true
	var lifecyclePin *ColumnAssetLifecyclePinSet
	defer func() {
		if closeSnapOnErr {
			_ = snap.Close()
			_ = lifecyclePin.Close()
		}
	}()

	catalog, err := c.catalogForSnapshot(snap)
	if err != nil {
		return nil, response, err
	}
	if catalog == nil {
		return nil, response, errCollectionNotFound
	}
	def, ok := findVectorIndex(catalog.meta.VectorIndexes, opts.IndexName)
	if !ok {
		return nil, response, fmt.Errorf("%w: vector index %q SearchVectorIndexWithBuffer requires a declared vector index", ErrIndexNotFound, opts.IndexName)
	}
	response.IndexName = def.Name
	response.Strategy = def.Strategy
	switch def.Strategy {
	case VectorIndexStrategyColumnGraph:
	default:
		response.Status = VectorIndexStatus{Name: def.Name, Strategy: def.Strategy, State: VectorIndexStateColumnGraphUnavailable, Reason: VectorIndexReasonUnsupportedStrategy}
		return nil, response, fmt.Errorf("%w: vector index %q SearchVectorIndexWithBuffer quantized mode requires column_graph strategy; got unsupported strategy %q", ErrVectorIndexSearchUnavailable, def.Name, def.Strategy)
	}
	if _, metricErr := normalizeVectorMetric(def.Metric); metricErr != nil {
		response.Status = VectorIndexStatus{Name: def.Name, Strategy: def.Strategy, State: VectorIndexStateColumnGraphUnavailable, Reason: VectorIndexReasonColumnGraphUnsupportedMetric}
		return nil, response, fmt.Errorf("%w: vector index %q SearchVectorIndexWithBuffer quantized mode uses unsupported metric %q", ErrVectorIndexSearchUnavailable, def.Name, def.Metric)
	}

	readerDef, graph, view, err := c.columnVectorGraphPhysicalRowReaderSnapshotViewAtSnapshotWithOwner(def.Name, snap, &lifecyclePin)
	if err != nil {
		status, statusErr := c.columnGraphVectorIndexStatusAtSnapshot(def.Name, snap)
		if statusErr != nil {
			if errors.Is(statusErr, ErrIndexNotFound) {
				return nil, response, fmt.Errorf("%w: vector index %q SearchVectorIndexWithBuffer requires a declared vector index", ErrIndexNotFound, def.Name)
			}
			return nil, response, statusErr
		}
		status = failClosedColumnGraphReaderOpenStatus(def, status)
		response.Status = status
		return nil, response, fmt.Errorf("%w: vector index %q SearchVectorIndexWithBuffer quantized mode requires loaded column_graph state: state=%s reason=%s", ErrVectorIndexSearchUnavailable, def.Name, status.State, status.Reason)
	}
	def = readerDef
	readerCatalog := view.Catalog
	if readerCatalog == nil || readerCatalog.meta.Options.ColumnStore == nil {
		return nil, response, errors.New("collections: column_graph prepared quantized collection search missing snapshot catalog")
	}
	response.IndexName = def.Name
	response.Strategy = def.Strategy
	response.Path = VectorIndexSearchPathColumnGraphNativeReader
	response.Status = VectorIndexStatus{Name: def.Name, Strategy: def.Strategy, State: VectorIndexStateColumnGraphLoaded, Loaded: true}
	if !columnVectorGraphDocumentIDProviderPresent(view.VectorIndexState) {
		return nil, response, fmt.Errorf("%w: vector index %q SearchVectorIndexWithBuffer quantized mode requires vector-index document-id state for no-document result IDs; rebuild the vector index", ErrVectorIndexSearchUnavailable, def.Name)
	}
	if err := validateColumnVectorGraphDocumentIDStateAssetPayload(c.db.ColumnAssetRootDir(), readerCatalog.meta.Name, *readerCatalog.meta.Options.ColumnStore, def, graph, view.VectorIndexState); err != nil {
		return nil, response, fmt.Errorf("%w: vector index %q SearchVectorIndexWithBuffer quantized mode requires valid vector-index document-id state for no-document result IDs; rebuild the vector index", ErrVectorIndexSearchUnavailable, def.Name)
	}

	reader, err := c.openColumnVectorGraphPhysicalRowReaderAtSnapshot(def.Name, snap, columnVectorGraphPhysicalRowReaderOptions{MaxDecodedBlocks: opts.MaxDecodedBlocks, UseResourceQuantizedAssets: true})
	if err != nil {
		status, statusErr := c.columnGraphVectorIndexStatusAtSnapshot(def.Name, snap)
		if statusErr != nil {
			return nil, response, statusErr
		}
		status = failClosedColumnGraphReaderOpenStatus(def, status)
		response.Status = status
		return nil, response, fmt.Errorf("%w: vector index %q SearchVectorIndexWithBuffer quantized mode requires loaded column_graph reader state: state=%s reason=%s: %w", ErrVectorIndexSearchUnavailable, def.Name, status.State, status.Reason, err)
	}
	closeReaderOnErr := true
	defer func() {
		if closeReaderOnErr {
			_ = reader.Close()
		}
	}()

	readerReady := collectionVectorIndexPreparedQuantizedReaderReady(reader)
	routeStats := vectorIndexSearchRouteStatsForColumnGraphQuantized(vectorIndexSearchRouteStatsForColumnGraphReader(reader))
	if readerReady && reader.RowCount() == 0 {
		routeStats.SearchRouteColumnGraphPrepared = 1
		routeStats.SearchRouteColumnGraphFallback = 0
	}
	if !readerReady || !collectionVectorIndexPreparedQuantizedRouteStatsReady(routeStats) {
		response.Stats = collectionVectorIndexPreparedQuantizedValidationStats(reader, routeStats, opts.QuantizedIndexName, queryMode)
		return nil, response, fmt.Errorf("%w: vector index %q SearchVectorIndexWithBuffer quantized mode requires healthy column_graph quantized reader state; rebuild the vector index before using the collection buffered quantized route", ErrVectorIndexSearchUnavailable, def.Name)
	}
	if err := reader.validateQuantizedNativeSearchOptions(queryMode, columnVectorGraphNativeSearchOptions{TopK: opts.TopK, QuantizedIndexName: opts.QuantizedIndexName, QuantizedRerankCandidates: opts.QuantizedRerankCandidates}); err != nil {
		response.Stats = collectionVectorIndexPreparedQuantizedValidationStats(reader, routeStats, opts.QuantizedIndexName, queryMode)
		return nil, response, err
	}
	key, err := collectionVectorIndexPreparedQuantizedSearchCacheKey(readerCatalog.meta.Name, view.AssetNamespace, def, graph, view.VectorIndexState, opts.QuantizedIndexName, opts.MaxDecodedBlocks)
	if err != nil {
		return nil, response, err
	}
	key = collectionVectorIndexPreparedSearchSnapshotCacheKey(key, snapshotCommitSeq(snap), snapshotSystemRoot(snap))
	sharedQuantizedAssets := promoteCollectionVectorIndexPreparedScalarU8QuantizedAssets(reader)
	searcher := &VectorIndexSearcher{
		collection:   c,
		indexName:    response.IndexName,
		strategy:     response.Strategy,
		path:         response.Path,
		status:       response.Status,
		snapshot:     snap,
		lifecyclePin: lifecyclePin,
		catalog:      reader.catalog,
		routeStats:   routeStats,
	}
	snap.DetachForegroundRead()
	closeSnapOnErr = false
	closeReaderOnErr = false
	return &collectionVectorIndexPreparedSearch{
		key:                       key,
		family:                    collectionVectorIndexPreparedSearchFamilyQuantized,
		collection:                c,
		indexName:                 def.Name,
		quantizedIndexName:        opts.QuantizedIndexName,
		dimensions:                def.Dimensions,
		commitSeq:                 snapshotCommitSeq(snap),
		systemRoot:                snapshotSystemRoot(snap),
		response:                  response,
		searcher:                  searcher,
		primaryQuantizedReader:    reader,
		quantizedReaders:          []*columnVectorGraphPhysicalRowReader{reader},
		quantizedAvailableReaders: []int{0},
		sharedQuantizedAssets:     sharedQuantizedAssets,
		routeStats:                routeStats,
	}, response, nil
}

func collectionVectorIndexPreparedQuantizedReaderReady(reader *columnVectorGraphPhysicalRowReader) bool {
	if reader == nil || reader.def.Dimensions <= 0 {
		return false
	}
	if reader.RowCount() == 0 || reader.preparedSearch == nil {
		return true
	}
	return reader.preparedSearch.ready()
}

func collectionVectorIndexPreparedQuantizedRouteStatsReady(stats vectorIndexSearchRouteStats) bool {
	if stats.SearchRouteHNSWSearchPack != 0 {
		return false
	}
	return stats.SearchRouteColumnGraphPrepared+stats.SearchRouteColumnGraphFallback == 1
}

func collectionVectorIndexPreparedSearchSnapshotCacheKey(base string, commitSeq, systemRoot uint64) string {
	return fmt.Sprintf("%s|commit_seq=%d|system_root=%d", base, commitSeq, systemRoot)
}

func collectionVectorIndexPreparedQuantizedValidationStats(reader *columnVectorGraphPhysicalRowReader, routeStats vectorIndexSearchRouteStats, quantizedIndexName string, queryMode columnVectorGraphNativeSearchQueryMode) VectorIndexSearchStats {
	var internal columnVectorGraphNativeSearchStats
	if queryMode == columnVectorGraphNativeSearchQueryModeQuantizedOnly {
		internal.SearchRouteQuantizedOnly = 1
	} else if queryMode == columnVectorGraphNativeSearchQueryModeQuantizedRerank {
		internal.SearchRouteQuantizedRerank = 1
	}
	if reader != nil {
		reader.populateQuantizedAssetSearchStats(quantizedIndexName, &internal)
	}
	stats := vectorIndexSearchStatsFromInternal(internal, columnPhysicalRowReaderStats{})
	routeStats.apply(&stats)
	return stats
}

func promoteCollectionVectorIndexPreparedScalarU8QuantizedAssets(reader *columnVectorGraphPhysicalRowReader) map[string]columnVectorGraphQuantizedAssetLoadStatus {
	if reader == nil || len(reader.quantizedAssetStatus) == 0 {
		return nil
	}
	var out map[string]columnVectorGraphQuantizedAssetLoadStatus
	for name, status := range reader.quantizedAssetStatus {
		if !collectionVectorIndexPreparedQuantizedAssetShareable(status) {
			continue
		}
		if out == nil {
			out = make(map[string]columnVectorGraphQuantizedAssetLoadStatus, 1)
		}
		shared := status
		shared.ownsResource = true
		attached := status
		attached.ownsResource = false
		reader.quantizedAssetStatus[name] = attached
		out[name] = shared
	}
	return out
}

func collectionVectorIndexPreparedQuantizedAssetShareable(status columnVectorGraphQuantizedAssetLoadStatus) bool {
	if status.Prepared == nil || status.Err != nil || status.resource == nil {
		return false
	}
	switch status.Definition.Codec {
	case QuantizedVectorCodecScalarU8,
		QuantizedVectorCodecFloat16,
		QuantizedVectorCodecBFloat16,
		QuantizedVectorCodecFP8E4M3:
		return true
	case QuantizedVectorCodecSQ4:
		return status.SQ4RotationPlan != nil
	case rabitq.CodecName, QuantizedVectorCodecRaBitQ1BitFastScan:
		return status.RabitQPlan != nil
	case brq.CodecName:
		return status.BRQPlan != nil
	default:
		return false
	}
}

func (p *collectionVectorIndexPreparedSearch) hasSharedQuantizedAsset(name string) bool {
	if p == nil || name == "" || len(p.sharedQuantizedAssets) == 0 {
		return false
	}
	status, ok := p.sharedQuantizedAssets[name]
	return ok && collectionVectorIndexPreparedQuantizedAssetShareable(status)
}

func (p *collectionVectorIndexPreparedSearch) attachSharedQuantizedAssets(reader *columnVectorGraphPhysicalRowReader) error {
	if p == nil || reader == nil || len(p.sharedQuantizedAssets) == 0 {
		return nil
	}
	if reader.quantizedAssetStatus == nil {
		reader.quantizedAssetStatus = make(map[string]columnVectorGraphQuantizedAssetLoadStatus, len(p.sharedQuantizedAssets))
	}
	for name, status := range p.sharedQuantizedAssets {
		if !collectionVectorIndexPreparedQuantizedAssetShareable(status) {
			return fmt.Errorf("%w: quantized asset %q shared prepared resource is closed", errColumnVectorGraphQuantizedAssetClosed, name)
		}
		attached := status
		attached.ownsResource = false
		reader.quantizedAssetStatus[name] = attached
	}
	return nil
}

func collectionVectorIndexPreparedQuantizedSearchCacheKey(collection string, namespace string, def VectorIndexDefinition, graph columnVectorGraphManifestSnapshot, state columnVectorIndexStateSnapshot, quantizedIndexName string, maxDecodedBlocks int) (string, error) {
	base, err := columnVectorGraphSharedPreparedSearchCacheKey(collection, namespace, def, graph, state)
	if err != nil {
		return "", err
	}
	qdef, ok := findQuantizedVectorIndex(def, quantizedIndexName)
	if !ok {
		return "", fmt.Errorf("%w: vector index %q quantized index %q is not declared", ErrVectorIndexSearchUnavailable, def.Name, quantizedIndexName)
	}
	assetSet, ok := columnVectorGraphQuantizedAssetSetsByName(state, def)[quantizedIndexName]
	if !ok || !assetSet.HasCodes {
		return "", fmt.Errorf("%w: %w: vector index %q quantized index %q has no quantized score-plane asset", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetMissing, def.Name, quantizedIndexName)
	}
	refIdentity := columnVectorGraphQuantizedAssetRefIdentity(assetSet.Codes.Ref)
	alphaIdentity := quantizedasset.AssetRefIdentity{}
	if assetSet.HasAlpha {
		alphaIdentity = columnVectorGraphQuantizedAssetRefIdentity(assetSet.Alpha.Ref)
	}
	schema, err := columnVectorGraphQuantizedAssetSchemaFromAssets(def, graph, qdef, assetSet, refIdentity, alphaIdentity)
	if err != nil {
		return "", fmt.Errorf("%w: %w: vector index %q quantized index %q cache key schema identity: %v", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, def.Name, quantizedIndexName, err)
	}
	return fmt.Sprintf("collection_buffered_quantized_v1|family=quantized|q=%s|codec=%s|version=%d|codec_config_hash=%d|codec_config=%x|code_dimensions=%d|code_width_bits=%d|max_decoded_blocks=%d|asset_id=%s|asset_schema=%d|asset_bytes=%d|asset_ref=%+v|alpha_asset_id=%s|alpha_schema=%d|alpha_bytes=%d|alpha_ref=%+v|%s", qdef.Name, qdef.Codec, qdef.Version, schema.Codec.ConfigHash, schema.Codec.Config, schema.CodeDimensions, schema.CodeWidthBits, maxDecodedBlocks, assetSet.Codes.AssetID, assetSet.Codes.SourceSchemaHash, assetSet.Codes.AssetBytes, refIdentity, assetSet.Alpha.AssetID, assetSet.Alpha.SourceSchemaHash, assetSet.Alpha.AssetBytes, alphaIdentity, base), nil
}

func (p *collectionVectorIndexPreparedSearch) readyForCurrentSearchLocked() bool {
	if p.closed {
		return false
	}
	switch p.family {
	case collectionVectorIndexPreparedSearchFamilyCapturedBase:
		ref := p.capturedBase.holderRef()
		return ref != nil && ref.holder.ready()
	case collectionVectorIndexPreparedSearchFamilyQuantized:
		if p.searcher == nil || p.searcher.closed || p.searcher.snapshot == nil {
			return false
		}
		return p.primaryQuantizedReader != nil
	default:
		if p.pack == nil {
			return false
		}
		status := p.pack.fastStatus(p.packStatus)
		return status == columnHNSWSearchPackPreparedStatusDirect || status == columnHNSWSearchPackPreparedStatusHeap
	}
}

func (p *collectionVectorIndexPreparedSearch) readyForCurrentSearch() bool {
	if p == nil {
		return false
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.readyForCurrentSearchLocked()
}

func (p *collectionVectorIndexPreparedSearch) readyAndResponseForSearch() (VectorIndexSearchResponse, bool) {
	if p == nil {
		return VectorIndexSearchResponse{}, false
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.readyAndResponseForSearchLocked()
}

func (p *collectionVectorIndexPreparedSearch) readyAndResponseForSearchLocked() (VectorIndexSearchResponse, bool) {
	if p == nil || !p.readyForCurrentSearchLocked() {
		return VectorIndexSearchResponse{}, false
	}
	return p.responseForSearchLocked(), true
}

func (p *collectionVectorIndexPreparedSearch) responseForSearch() VectorIndexSearchResponse {
	if p == nil {
		return VectorIndexSearchResponse{}
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.responseForSearchLocked()
}

func (p *collectionVectorIndexPreparedSearch) responseForSearchLocked() VectorIndexSearchResponse {
	if p == nil {
		return VectorIndexSearchResponse{}
	}
	response := p.response
	response.Stats = VectorIndexSearchStats{}
	response.Results = nil
	return response
}

func (p *collectionVectorIndexPreparedSearch) SearchOwnedNoDocuments(opts VectorIndexSearchOptions, statsMode columnVectorGraphNativeSearchStatsMode, scratch *columnVectorGraphNativeSearchScratch) (VectorIndexSearchResponse, error) {
	response := p.responseForSearch()
	if p == nil {
		return response, errors.New("collections: nil collection vector index prepared search")
	}
	endForegroundRead := noCollectionForegroundReadEnd
	if p.collection != nil && p.collection.db != nil {
		endForegroundRead = p.collection.db.BeginForegroundRead()
	}
	defer endForegroundRead()
	var localScratch columnVectorGraphNativeSearchScratch
	if scratch == nil {
		scratch = &localScratch
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.closed || p.pack == nil {
		response.Stats = VectorIndexSearchStats{HNSWSearchPackClosed: 1, HNSWSearchPackFallbacks: 1}
		return response, errColumnHNSWSearchPackPreparedViewClosed
	}
	if p.searchStartedForTest != nil {
		p.searchStartedForTest()
	}
	status := p.pack.fastStatus(p.packStatus)
	if status != columnHNSWSearchPackPreparedStatusDirect && status != columnHNSWSearchPackPreparedStatusHeap {
		routeStats := collectionVectorIndexPreparedSearchRouteStatsForUnavailable(p.routeStats, status)
		routeStats.apply(&response.Stats)
		return response, columnHNSWSearchPackStatusError(status)
	}
	results, searchStats, err := p.pack.searchCosine(opts.Query, columnVectorGraphNativeSearchOptions{
		TopK:           opts.TopK,
		EfSearch:       opts.EfSearch,
		ScoreBatchMode: opts.scoreBatchMode,
		StatsMode:      statsMode,
		QueryMode:      columnVectorGraphNativeSearchQueryModeExact,
	}, scratch)
	response.Stats = vectorIndexSearchStatsFromInternal(searchStats, columnPhysicalRowReaderStats{})
	p.routeStats.apply(&response.Stats)
	if err != nil {
		return response, err
	}
	response.Results, err = copyVectorIndexSearchResultsToOwned(results)
	if err != nil {
		return response, err
	}
	markVectorIndexSearchResponseOwnedResultAllocs(&response)
	return response, nil
}

func (p *collectionVectorIndexPreparedSearch) SearchWithBuffer(opts VectorIndexSearchOptions, statsMode columnVectorGraphNativeSearchStatsMode, buffer *VectorIndexSearchBuffer) (VectorIndexSearchResponse, error) {
	if p == nil {
		previousResults := buffer.results
		buffer.resetView()
		clear(previousResults)
		return VectorIndexSearchResponse{}, errors.New("collections: nil collection vector index prepared search")
	}
	p.mu.RLock()
	return p.searchWithBufferLocked(opts, statsMode, buffer)
}

// searchWithBufferLocked executes SearchWithBuffer assuming the caller already
// holds p.mu.RLock() and releases p.mu.RLock() before returning.
func (p *collectionVectorIndexPreparedSearch) searchWithBufferLocked(opts VectorIndexSearchOptions, statsMode columnVectorGraphNativeSearchStatsMode, buffer *VectorIndexSearchBuffer) (VectorIndexSearchResponse, error) {
	defer p.mu.RUnlock()
	previousResults := buffer.results
	buffer.resetView()
	endForegroundRead := noCollectionForegroundReadEnd
	if p.collection != nil && p.collection.db != nil {
		endForegroundRead = p.collection.db.BeginForegroundRead()
	}
	defer endForegroundRead()
	response := p.response
	response.Stats = VectorIndexSearchStats{}
	response.Results = nil
	if p.closed || p.pack == nil {
		clear(previousResults)
		response.Stats = VectorIndexSearchStats{HNSWSearchPackClosed: 1, HNSWSearchPackFallbacks: 1}
		return response, errColumnHNSWSearchPackPreparedViewClosed
	}
	if p.searchStartedForTest != nil {
		p.searchStartedForTest()
	}
	status := p.pack.fastStatus(p.packStatus)
	if status != columnHNSWSearchPackPreparedStatusDirect && status != columnHNSWSearchPackPreparedStatusHeap {
		clear(previousResults)
		routeStats := collectionVectorIndexPreparedSearchRouteStatsForUnavailable(p.routeStats, status)
		routeStats.apply(&response.Stats)
		return response, columnHNSWSearchPackStatusError(status)
	}
	results, searchStats, err := p.pack.searchCosine(opts.Query, columnVectorGraphNativeSearchOptions{
		TopK:           opts.TopK,
		EfSearch:       opts.EfSearch,
		ScoreBatchMode: opts.scoreBatchMode,
		StatsMode:      statsMode,
		QueryMode:      columnVectorGraphNativeSearchQueryModeExact,
	}, &buffer.searchScratch)
	response.Stats = vectorIndexSearchStatsFromInternal(searchStats, columnPhysicalRowReaderStats{})
	p.routeStats.apply(&response.Stats)
	if err != nil {
		clear(previousResults)
		return response, err
	}
	response.Results, err = copyVectorIndexSearchResultsToBuffer(results, buffer, previousResults)
	if err != nil {
		return response, err
	}
	return response, nil
}

func (p *collectionVectorIndexPreparedSearch) SearchQuantizedWithBuffer(opts VectorIndexSearchOptions, buffer *VectorIndexSearchBuffer) (VectorIndexSearchResponse, error) {
	if buffer == nil {
		return VectorIndexSearchResponse{}, errors.New("collections: nil vector index search buffer")
	}
	if p == nil {
		previousResults := buffer.results
		buffer.resetView()
		clear(previousResults)
		return VectorIndexSearchResponse{}, errors.New("collections: nil collection vector index prepared quantized search")
	}
	p.mu.RLock()
	return p.searchQuantizedWithBufferLocked(opts, buffer)
}

// searchQuantizedWithBufferLocked executes SearchQuantizedWithBuffer assuming
// the caller already holds p.mu.RLock() and releases p.mu.RLock() before
// returning.
func (p *collectionVectorIndexPreparedSearch) searchQuantizedWithBufferLocked(opts VectorIndexSearchOptions, buffer *VectorIndexSearchBuffer) (VectorIndexSearchResponse, error) {
	defer p.mu.RUnlock()
	if buffer == nil {
		return VectorIndexSearchResponse{}, errors.New("collections: nil vector index search buffer")
	}
	previousResults := buffer.results
	buffer.resetView()
	endForegroundRead := noCollectionForegroundReadEnd
	if p.collection != nil && p.collection.db != nil {
		endForegroundRead = p.collection.db.BeginForegroundRead()
	}
	defer endForegroundRead()
	queryMode, _ := normalizeVectorIndexSearchQueryMode(opts.QueryMode, opts.QuantizedIndexName, opts.QuantizedRerankCandidates, opts.TopK)
	statsMode, statsModeErr := columnVectorGraphNativeSearchStatsModeFromPublic(opts.StatsMode)
	if statsModeErr != nil {
		clear(previousResults)
		return p.responseForSearchLocked(), statsModeErr
	}
	response := p.response
	response.Stats = VectorIndexSearchStats{}
	response.Results = nil
	if p.closed || p.searcher == nil || p.searcher.closed || p.searcher.snapshot == nil || p.primaryQuantizedReader == nil {
		clear(previousResults)
		response.Stats = collectionVectorIndexPreparedQuantizedValidationStats(nil, p.routeStats, opts.QuantizedIndexName, queryMode)
		response.Stats.QuantizedAssetUnavailable = 1
		response.Stats.QuantizedAssetClosed = 1
		return response, fmt.Errorf("%w: vector index %q collection buffered quantized prepared state is closed", ErrVectorIndexSearchUnavailable, p.indexName)
	}
	if p.searchStartedForTest != nil {
		p.searchStartedForTest()
	}
	primary := p.primaryQuantizedReader
	if opts.TopK == 0 || primary.RowCount() == 0 {
		response.Stats = collectionVectorIndexPreparedQuantizedValidationStats(primary, p.routeStats, opts.QuantizedIndexName, queryMode)
		if len(opts.Query) != p.dimensions {
			clear(previousResults)
			return response, fmt.Errorf("collections: column_graph %q query dims=%d want %d: %w", p.indexName, len(opts.Query), p.dimensions, errColumnVectorGraphNativeSearchQueryDimensionMismatch)
		}
		if err := primary.validateQuantizedNativeSearchOptions(queryMode, columnVectorGraphNativeSearchOptions{TopK: opts.TopK, QuantizedIndexName: opts.QuantizedIndexName, QuantizedRerankCandidates: opts.QuantizedRerankCandidates}); err != nil {
			clear(previousResults)
			return response, err
		}
		clear(previousResults)
		return response, nil
	}
	searchOpts := columnVectorGraphNativeSearchOptions{
		TopK:                      opts.TopK,
		EfSearch:                  opts.EfSearch,
		ScoreBatchMode:            opts.scoreBatchMode,
		StatsMode:                 statsMode,
		QueryMode:                 queryMode,
		QuantizedIndexName:        opts.QuantizedIndexName,
		QuantizedRerankCandidates: opts.QuantizedRerankCandidates,
	}
	var results []columnVectorGraphNativeSearchResult
	var searchStats columnVectorGraphNativeSearchStats
	var err error
	// All prepared HNSW traversal routes are strictly read-only on the reader's
	// immutable pack/quantized views and write only to caller-owned buffer.searchScratch.
	// Share primary concurrently under p.mu.RLock() without checking out exclusive
	// per-worker readers or triggering lazy manifest scans on concurrent bursts.
	if pack, ok := collectionScalarU8PreparedTraversalPackForReader(primary, queryMode, statsMode, opts.QuantizedIndexName); ok {
		results, searchStats, err = primary.SearchCosineScalarU8PreparedTraversal(pack, opts.Query, searchOpts, &buffer.searchScratch)
		response.Stats = vectorIndexSearchStatsFromInternal(searchStats, columnPhysicalRowReaderStats{})
		p.routeStats.apply(&response.Stats)
	} else if pack, ok := collectionHalfPrecisionPreparedTraversalPackForReader(primary, queryMode, statsMode, opts.QuantizedIndexName); ok {
		results, searchStats, err = primary.SearchCosineHalfPrecisionPreparedTraversal(pack, opts.Query, searchOpts, &buffer.searchScratch)
		response.Stats = vectorIndexSearchStatsFromInternal(searchStats, columnPhysicalRowReaderStats{})
		p.routeStats.apply(&response.Stats)
	} else if pack, ok := collectionFP8E4M3PreparedTraversalPackForReader(primary, queryMode, statsMode, opts.QuantizedIndexName); ok {
		results, searchStats, err = primary.SearchCosineFP8E4M3PreparedTraversal(pack, opts.Query, searchOpts, &buffer.searchScratch)
		response.Stats = vectorIndexSearchStatsFromInternal(searchStats, columnPhysicalRowReaderStats{})
		p.routeStats.apply(&response.Stats)
	} else if pack, ok := collectionSQ4PreparedTraversalPackForReader(primary, queryMode, statsMode, opts.QuantizedIndexName); ok {
		results, searchStats, err = primary.SearchCosineSQ4PreparedTraversal(pack, opts.Query, searchOpts, &buffer.searchScratch)
		response.Stats = vectorIndexSearchStatsFromInternal(searchStats, columnPhysicalRowReaderStats{})
		p.routeStats.apply(&response.Stats)
	} else if primary.rabitqHNSWSearchPackPreparedRouteEligible(queryMode, opts.QuantizedIndexName, statsMode) {
		results, searchStats, err = primary.searchRabitQCosinePreparedHNSWPack(opts.Query, searchOpts, &buffer.searchScratch)
		response.Stats = vectorIndexSearchStatsFromInternal(searchStats, columnPhysicalRowReaderStats{})
		if err != nil && searchStats.QuantizedScorerActive == 0 && searchStats.QuantizedScoreCalls == 0 {
			p.routeStats.apply(&response.Stats)
		} else {
			vectorIndexSearchRouteStatsForHNSWSearchPackRoute(primary.hnswSearchPack.routeStats(primary.hnswSearchPackStatus, primary.hnswSearchPackOpenNanos)).apply(&response.Stats)
		}
	} else if primary.brqHNSWSearchPackPreparedRouteEligible(queryMode, opts.QuantizedIndexName, statsMode) {
		results, searchStats, err = primary.searchBRQCosinePreparedHNSWPack(opts.Query, searchOpts, &buffer.searchScratch)
		response.Stats = vectorIndexSearchStatsFromInternal(searchStats, columnPhysicalRowReaderStats{})
		if err != nil && searchStats.QuantizedScorerActive == 0 && searchStats.QuantizedScoreCalls == 0 {
			p.routeStats.apply(&response.Stats)
		} else {
			vectorIndexSearchRouteStatsForHNSWSearchPackRoute(primary.hnswSearchPack.routeStats(primary.hnswSearchPackStatus, primary.hnswSearchPackOpenNanos)).apply(&response.Stats)
		}
	} else {
		reader, readerIndex, checkoutStats, checkoutErr := p.checkoutCollectionVectorIndexPreparedQuantizedReader(opts, queryMode)
		if checkoutErr != nil {
			clear(previousResults)
			response.Stats = checkoutStats
			if response.Stats.SearchRouteQuantizedOnly == 0 && response.Stats.SearchRouteQuantizedRerank == 0 {
				response.Stats = collectionVectorIndexPreparedQuantizedValidationStats(nil, p.routeStats, opts.QuantizedIndexName, queryMode)
			}
			return response, checkoutErr
		}
		defer p.returnCollectionVectorIndexPreparedQuantizedReader(readerIndex)
		results, searchStats, err = reader.SearchCosine(opts.Query, searchOpts, &buffer.searchScratch)
		response.Stats = vectorIndexSearchStatsFromInternal(searchStats, columnPhysicalRowReaderStats{})
		p.routeStats.apply(&response.Stats)
	}

	if err != nil {
		clear(previousResults)
		return response, err
	}
	response.Results, err = copyVectorIndexSearchResultsToBuffer(results, buffer, previousResults)
	if err != nil {
		return response, err
	}
	return response, nil
}

func (p *collectionVectorIndexPreparedSearch) checkoutCollectionVectorIndexPreparedQuantizedReader(opts VectorIndexSearchOptions, queryMode columnVectorGraphNativeSearchQueryMode) (*columnVectorGraphPhysicalRowReader, int, VectorIndexSearchStats, error) {
	p.quantizedReadersMu.Lock()
	if n := len(p.quantizedAvailableReaders); n > 0 {
		idx := p.quantizedAvailableReaders[n-1]
		p.quantizedAvailableReaders = p.quantizedAvailableReaders[:n-1]
		if idx >= 0 && idx < len(p.quantizedReaders) && p.quantizedReaders[idx] != nil {
			reader := p.quantizedReaders[idx]
			p.quantizedReadersMu.Unlock()
			return reader, idx, VectorIndexSearchStats{}, nil
		}
	}
	p.quantizedReadersMu.Unlock()

	reader, stats, err := p.openCollectionVectorIndexPreparedQuantizedReader(opts, queryMode)
	if err != nil {
		return nil, -1, stats, err
	}
	p.quantizedReadersMu.Lock()
	idx := len(p.quantizedReaders)
	p.quantizedReaders = append(p.quantizedReaders, reader)
	p.quantizedReadersMu.Unlock()
	return reader, idx, VectorIndexSearchStats{}, nil
}

func (p *collectionVectorIndexPreparedSearch) returnCollectionVectorIndexPreparedQuantizedReader(idx int) {
	if idx < 0 {
		return
	}
	p.quantizedReadersMu.Lock()
	if idx < len(p.quantizedReaders) && p.quantizedReaders[idx] != nil {
		p.quantizedAvailableReaders = append(p.quantizedAvailableReaders, idx)
	}
	p.quantizedReadersMu.Unlock()
}

func (p *collectionVectorIndexPreparedSearch) openCollectionVectorIndexPreparedQuantizedReader(opts VectorIndexSearchOptions, queryMode columnVectorGraphNativeSearchQueryMode) (*columnVectorGraphPhysicalRowReader, VectorIndexSearchStats, error) {
	if p == nil || p.searcher == nil || p.searcher.collection == nil || p.searcher.snapshot == nil {
		return nil, collectionVectorIndexPreparedQuantizedValidationStats(nil, vectorIndexSearchRouteStats{}, opts.QuantizedIndexName, queryMode), backenddb.ErrClosed
	}
	readerOpts := columnVectorGraphPhysicalRowReaderOptions{MaxDecodedBlocks: opts.MaxDecodedBlocks, UseResourceQuantizedAssets: true}
	if p.hasSharedQuantizedAsset(opts.QuantizedIndexName) {
		readerOpts.SkipQuantizedAssets = true
	}
	reader, err := p.searcher.collection.openColumnVectorGraphPhysicalRowReaderAtSnapshot(p.indexName, p.searcher.snapshot, readerOpts)
	if err != nil {
		return nil, collectionVectorIndexPreparedQuantizedValidationStats(nil, p.routeStats, opts.QuantizedIndexName, queryMode), err
	}
	if readerOpts.SkipQuantizedAssets {
		if err := p.attachSharedQuantizedAssets(reader); err != nil {
			_ = reader.Close()
			stats := collectionVectorIndexPreparedQuantizedValidationStats(nil, p.routeStats, opts.QuantizedIndexName, queryMode)
			stats.QuantizedAssetUnavailable = 1
			stats.QuantizedAssetClosed = 1
			return nil, stats, fmt.Errorf("%w: vector index %q SearchVectorIndexWithBuffer quantized mode shared quantized asset is closed: %w", ErrVectorIndexSearchUnavailable, p.indexName, err)
		}
	}
	if !collectionVectorIndexPreparedQuantizedReaderReady(reader) {
		stats := collectionVectorIndexPreparedQuantizedValidationStats(reader, p.routeStats, opts.QuantizedIndexName, queryMode)
		_ = reader.Close()
		return nil, stats, fmt.Errorf("%w: vector index %q SearchVectorIndexWithBuffer quantized mode requires healthy column_graph quantized reader state; rebuild the vector index before using the collection buffered quantized route", ErrVectorIndexSearchUnavailable, p.indexName)
	}
	if err := reader.validateQuantizedNativeSearchOptions(queryMode, columnVectorGraphNativeSearchOptions{TopK: opts.TopK, QuantizedIndexName: opts.QuantizedIndexName, QuantizedRerankCandidates: opts.QuantizedRerankCandidates}); err != nil {
		stats := collectionVectorIndexPreparedQuantizedValidationStats(reader, p.routeStats, opts.QuantizedIndexName, queryMode)
		_ = reader.Close()
		return nil, stats, err
	}
	return reader, VectorIndexSearchStats{}, nil
}

func collectionVectorIndexPreparedSearchRouteStatsForUnavailable(cached vectorIndexSearchRouteStats, status columnHNSWSearchPackPreparedStatus) vectorIndexSearchRouteStats {
	stats := cached
	stats.SearchRouteHNSWSearchPack = 0
	stats.clearHNSWSearchPackAvailability()
	stats.applyHNSWSearchPackStatus(status)
	return stats
}

func (p *collectionVectorIndexPreparedSearch) Close() error {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil
	}
	p.closed = true
	var err error
	if p.capturedBase != nil {
		err = errors.Join(err, p.capturedBase.Close())
		p.capturedBase = nil
	}
	if p.pack != nil {
		err = errors.Join(err, p.pack.Close())
		p.pack = nil
	}
	p.primaryQuantizedReader = nil
	p.quantizedReadersMu.Lock()
	for i, reader := range p.quantizedReaders {
		if reader != nil {
			err = errors.Join(err, reader.Close())
			p.quantizedReaders[i] = nil
		}
	}
	p.quantizedReaders = nil
	p.quantizedAvailableReaders = nil
	p.quantizedReadersMu.Unlock()
	if p.sharedQuantizedAssets != nil {
		err = errors.Join(err, closeColumnVectorGraphQuantizedAssetLoadStatuses(p.sharedQuantizedAssets))
		p.sharedQuantizedAssets = nil
	}
	if p.searcher != nil {
		err = errors.Join(err, p.searcher.Close())
		p.searcher = nil
	}
	if p.nativeLease != nil {
		// All pack handles and derived views have ended before the original receipt.
		lease := p.nativeLease
		p.nativeLease = nil
		p.response = VectorIndexSearchResponse{}
		p.key = ""
		p.indexName = ""
		lease.Close()
	}
	return err
}

func (p *collectionVectorIndexPreparedSearch) stats() mappedresource.Stats {
	if p == nil {
		return mappedresource.Stats{}
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	var out mappedresource.Stats
	add := func(stats mappedresource.Stats) {
		out.ActiveHandles += stats.ActiveHandles
		out.ActiveMappedBytes += stats.ActiveMappedBytes
		out.ActiveHeapCopyBytes += stats.ActiveHeapCopyBytes
		out.ActiveDerivedMetadataBytes += stats.ActiveDerivedMetadataBytes
	}
	if p.pack != nil && p.pack.manager != nil {
		add(p.pack.manager.Stats())
	}
	if ref := p.capturedBase.holderRef(); ref != nil {
		add(ref.holder.stats())
	}
	if p.searcher != nil && p.searcher.reader != nil {
		reader := p.searcher.reader
		if reader.sharedPreparedSearch != nil && reader.sharedPreparedSearch.holder != nil {
			add(reader.sharedPreparedSearch.holder.stats())
		} else if reader.hnswSearchPack != nil && reader.hnswSearchPack.manager != nil {
			add(reader.hnswSearchPack.manager.Stats())
		}
	}
	p.quantizedReadersMu.Lock()
	seenSharedPrepared := make(map[*columnVectorGraphSharedPreparedSearch]struct{})
	seenQuantizedResources := make(map[*columnVectorGraphQuantizedAssetResource]struct{})
	for _, reader := range p.quantizedReaders {
		addCollectionVectorIndexPreparedQuantizedAssetStats(&out, reader, p.quantizedIndexName, seenQuantizedResources)
		if reader == nil {
			continue
		}
		if reader.sharedPreparedSearch != nil && reader.sharedPreparedSearch.holder != nil {
			holder := reader.sharedPreparedSearch.holder
			if _, ok := seenSharedPrepared[holder]; !ok {
				seenSharedPrepared[holder] = struct{}{}
				add(holder.stats())
			}
		} else if reader.hnswSearchPack != nil && reader.hnswSearchPack.manager != nil {
			add(reader.hnswSearchPack.manager.Stats())
		}
	}
	p.quantizedReadersMu.Unlock()
	return out
}

func addCollectionVectorIndexPreparedQuantizedAssetStats(out *mappedresource.Stats, reader *columnVectorGraphPhysicalRowReader, quantizedIndexName string, seen map[*columnVectorGraphQuantizedAssetResource]struct{}) {
	if out == nil || reader == nil || quantizedIndexName == "" {
		return
	}
	status, ok := reader.quantizedAssetStatus[quantizedIndexName]
	if !ok {
		return
	}
	if status.resource != nil && seen != nil {
		if _, ok := seen[status.resource]; ok {
			return
		}
		seen[status.resource] = struct{}{}
	}
	out.ActiveHandles += status.ActiveHandles
	out.ActiveMappedBytes += int64(status.MappedBytes)
	out.ActiveHeapCopyBytes += int64(status.HeapCopyBytes)
	out.ActiveDerivedMetadataBytes += int64(len(status.ScalarU8CodeSums)) * 4
}

func (c *Collection) invalidateCollectionVectorIndexPreparedSearch(slot collectionVectorIndexPreparedSearchCacheSlot, prepared *collectionVectorIndexPreparedSearch) {
	if c == nil || slot.indexName == "" {
		return
	}
	for {
		var closePrepared *collectionVectorIndexPreparedSearch
		c.vectorBufferedSearchMu.Lock()
		entry := c.vectorBufferedSearch[slot]
		// Exact-object invalidation has no ownership of a replacement build.
		// New building entries have no prepared object until installation.
		if prepared != nil && (entry == nil || entry.prepared != prepared) {
			c.vectorBufferedSearchMu.Unlock()
			return
		}
		if entry != nil && entry.building {
			ready := entry.ready
			c.vectorBufferedSearchWaits++
			c.vectorBufferedSearchMu.Unlock()
			<-ready
			continue
		}
		if entry != nil && (prepared == nil || entry.prepared == prepared) {
			delete(c.vectorBufferedSearch, slot)
			closePrepared = entry.prepared
			c.vectorBufferedSearchInvalidations++
		}
		c.vectorBufferedSearchMu.Unlock()
		if closePrepared != nil {
			_ = closePrepared.Close()
		}
		return
	}
}

func (c *Collection) hasCollectionVectorIndexPreparedSearchCacheEntries() bool {
	if c == nil {
		return false
	}
	c.vectorBufferedSearchMu.RLock()
	defer c.vectorBufferedSearchMu.RUnlock()
	return len(c.vectorBufferedSearch) > 0
}

// CloseVectorIndexPreparedSearchCache releases prepared no-document vector-index
// search state retained by this collection handle. Callers that cache collection
// handles across requests should use it when invalidating the handle for a
// service-level lifecycle boundary.
func (c *Collection) CloseVectorIndexPreparedSearchCache() error {
	return c.closeCollectionVectorIndexPreparedSearchCache()
}

func (c *Collection) closeCollectionVectorIndexPreparedSearchCache() error {
	if c == nil {
		return nil
	}
	var entries []*collectionVectorIndexPreparedSearchCacheEntry
	for {
		var waits []chan struct{}
		c.vectorBufferedSearchMu.Lock()
		for _, entry := range c.vectorBufferedSearch {
			if entry == nil {
				continue
			}
			if entry.building {
				waits = append(waits, entry.ready)
			}
		}
		if len(waits) == 0 {
			for _, entry := range c.vectorBufferedSearch {
				entries = append(entries, entry)
			}
			c.vectorBufferedSearch = nil
			if len(entries) > 0 {
				c.vectorBufferedSearchCloses += uint64(len(entries))
			}
			c.vectorBufferedSearchMu.Unlock()
			break
		}
		c.vectorBufferedSearchMu.Unlock()
		for _, ready := range waits {
			<-ready
		}
	}
	var closeErr error
	for _, entry := range entries {
		if entry != nil && entry.prepared != nil {
			closeErr = errors.Join(closeErr, entry.prepared.Close())
		}
	}
	closeErr = errors.Join(closeErr, c.closeOnlineBaseQuantizedViews())
	if c.manager != nil && !c.hasDirtyNativeVectorIndex() && !c.hasCollectionTypedColumnOneShotCacheEntries() && !c.hasCollectionQueryReadyGenerationCache() {
		c.manager.unregisterCollectionHandle(c)
	}
	return closeErr
}

func (m *CollectionManager) closeCollectionVectorIndexPreparedSearchCaches() error {
	if m == nil {
		return nil
	}
	m.collectionsMu.RLock()
	collections := make([]*Collection, 0, len(m.collections))
	for collection := range m.collections {
		if collection != nil {
			collections = append(collections, collection)
		}
	}
	m.collectionsMu.RUnlock()
	var closeErr error
	for _, collection := range collections {
		closeErr = errors.Join(closeErr, collection.closeCollectionVectorIndexPreparedSearchCache())
	}
	return closeErr
}

func (c *Collection) collectionVectorIndexPreparedSearchCacheSnapshot() collectionVectorIndexPreparedSearchCacheSnapshot {
	if c == nil {
		return collectionVectorIndexPreparedSearchCacheSnapshot{}
	}
	c.vectorBufferedSearchMu.Lock()
	defer c.vectorBufferedSearchMu.Unlock()
	snap := collectionVectorIndexPreparedSearchCacheSnapshot{
		CacheHits:     c.vectorBufferedSearchHits.Load(),
		CacheMisses:   c.vectorBufferedSearchMisses,
		CacheWaits:    c.vectorBufferedSearchWaits,
		CacheBuilds:   c.vectorBufferedSearchBuilds,
		Invalidations: c.vectorBufferedSearchInvalidations,
		Closes:        c.vectorBufferedSearchCloses,
		Errors:        c.vectorBufferedSearchErrors,
	}
	for _, entry := range c.vectorBufferedSearch {
		if entry == nil {
			continue
		}
		snap.Entries++
		if entry.building {
			snap.BuildingEntries++
			continue
		}
		if entry.prepared != nil {
			snap.add(entry.prepared.stats())
		}
	}
	return snap
}

func (s *collectionVectorIndexPreparedSearchCacheSnapshot) add(stats mappedresource.Stats) {
	if s == nil {
		return
	}
	s.ActiveHandles += stats.ActiveHandles
	s.ActiveMappedBytes += stats.ActiveMappedBytes
	s.ActiveHeapCopyBytes += stats.ActiveHeapCopyBytes
	s.ActiveDerivedMetadataBytes += stats.ActiveDerivedMetadataBytes
}
