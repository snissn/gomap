package collections

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
)

type packOrdinalIdentity struct {
	rowCount             int
	baseManifestGen      uint64
	baseManifestChecksum uint64
	membershipDigest     [sha256.Size]byte
}

func packOrdinalIdentityForPack(pack *columnHNSWSearchPackPreparedView) packOrdinalIdentity {
	if pack == nil {
		return packOrdinalIdentity{}
	}
	return packOrdinalIdentity{
		rowCount:             pack.Header.Rows,
		baseManifestGen:      pack.Header.BaseManifestGeneration,
		baseManifestChecksum: pack.Header.BaseManifestChecksum,
		membershipDigest:     pack.Header.MembershipDigest,
	}
}

type onlineOrdinalIdentity struct {
	active         bool
	generation     uint64
	baseGraphGen   uint64
	tombstoneCount int
	excludedCount  int
	deltaCount     int
	deltaLiveCount int
}

func onlineOrdinalIdentityForSnapshot(snap *onlineVectorIndexSnapshot) onlineOrdinalIdentity {
	if snap == nil {
		return onlineOrdinalIdentity{}
	}
	var deltaCount, deltaLive int
	if snap.delta != nil {
		deltaCount = snap.delta.count
		deltaLive = snap.delta.liveCount
	}
	return onlineOrdinalIdentity{
		active:         true,
		generation:     snap.generation,
		baseGraphGen:   snap.baseGraphGeneration,
		tombstoneCount: snap.tombstoneCount,
		excludedCount:  len(snap.tombstonedDocIDs),
		deltaCount:     deltaCount,
		deltaLiveCount: deltaLive,
	}
}

type preparedVectorOrdinalSnapshot struct {
	packID   packOrdinalIdentity
	onlineID onlineOrdinalIdentity
	filter   VectorIndexOrdinalFilter
}

// PreparedVectorOrdinalFilter is a reusable, concurrency-safe, generation-bound
// filtered ANN allow-set for a Collection vector index.
//
// Callers prepare a filter once via Collection.PrepareVectorOrdinalFilter and
// reuse it across concurrent Collection.SearchVectorIndexWithOrdinalFilter
// calls without re-hashing allow-set document IDs on every query.
//
// Generation and mutation safety:
//   - Compiled base-pack ordinals and bitsets are bound to the pack identity
//     (row count, base manifest generation/checksum, membership digest) and to
//     the active online overlay generation/tombstone state when present.
//   - Steady-state concurrent searches load the immutable compiled snapshot via
//     an atomic pointer without acquiring filter locks or hashing doc IDs.
//   - If the base pack is compacted or rebuilt, or if online tombstones or
//     deltas change, the filter transparently re-resolves from its immutable
//     allow-set copy under an internal mutex and publishes a new snapshot.
//   - Buffered/uncompacted delta documents matching the allow-set are always
//     scored and merged, and tombstoned/deleted documents are never returned.
type PreparedVectorOrdinalFilter struct {
	collection *Collection
	indexName  string
	allowSet   SortedDocIDSet

	compiled    atomic.Pointer[preparedVectorOrdinalSnapshot]
	recompileMu sync.Mutex
	recompiles  atomic.Uint64
}

// IndexName returns the vector index name this prepared filter is bound to.
func (f *PreparedVectorOrdinalFilter) IndexName() string {
	if f == nil {
		return ""
	}
	return f.indexName
}

// AllowDocIDCount returns the number of unique document IDs in the filter's
// allow-set.
func (f *PreparedVectorOrdinalFilter) AllowDocIDCount() int {
	if f == nil {
		return 0
	}
	return len(f.allowSet.IDs)
}

// EligibleBaseCount returns the number of live base-pack ordinals currently
// compiled in the filter's cached snapshot (0 if not yet compiled or empty).
func (f *PreparedVectorOrdinalFilter) EligibleBaseCount() int {
	if f == nil {
		return 0
	}
	if cur := f.compiled.Load(); cur != nil {
		return len(cur.filter.ordinals)
	}
	return 0
}

func (f *PreparedVectorOrdinalFilter) recompileCount() uint64 {
	if f == nil {
		return 0
	}
	return f.recompiles.Load()
}

func cloneNormalizedSortedDocIDSet(allowSet SortedDocIDSet) SortedDocIDSet {
	if len(allowSet.IDs) == 0 {
		return SortedDocIDSet{}
	}
	norm := normalizeSortedDocIDSet(allowSet)
	totalBytes := 0
	for _, id := range norm.IDs {
		totalBytes += len(id)
	}
	arena := make([]byte, totalBytes)
	cloned := make([][]byte, len(norm.IDs))
	pos := 0
	for i, id := range norm.IDs {
		n := copy(arena[pos:], id)
		cloned[i] = arena[pos : pos+n : pos+n]
		pos += n
	}
	return SortedDocIDSet{IDs: cloned}
}

func (f *PreparedVectorOrdinalFilter) resolveForPack(
	pack *columnHNSWSearchPackPreparedView,
	onlineSnap *onlineVectorIndexSnapshot,
) *preparedVectorOrdinalSnapshot {
	packID := packOrdinalIdentityForPack(pack)
	onlineID := onlineOrdinalIdentityForSnapshot(onlineSnap)
	if cur := f.compiled.Load(); cur != nil && cur.packID == packID && cur.onlineID == onlineID {
		return cur
	}
	f.recompileMu.Lock()
	defer f.recompileMu.Unlock()
	if cur := f.compiled.Load(); cur != nil && cur.packID == packID && cur.onlineID == onlineID {
		return cur
	}
	var ordinals []uint32
	var bitmap []uint64
	if pack != nil && pack.Header.Rows > 0 && len(f.allowSet.IDs) > 0 {
		ordinals, bitmap = pack.resolveDocIDsInto(
			f.allowSet.IDs,
			onlineSnap.TombstoneBitset(),
			onlineSnap.baseExcludedDocIDs(),
			nil,
			nil,
		)
	}
	next := &preparedVectorOrdinalSnapshot{
		packID:   packID,
		onlineID: onlineID,
		filter: VectorIndexOrdinalFilter{
			rowCount:             packID.rowCount,
			baseManifestGen:      packID.baseManifestGen,
			baseManifestChecksum: packID.baseManifestChecksum,
			membershipDigest:     packID.membershipDigest,
			ordinals:             ordinals,
			bitmap:               bitmap,
		},
	}
	f.compiled.Store(next)
	f.recompiles.Add(1)
	return next
}

// PrepareVectorOrdinalFilter compiles allowSet into a reusable,
// generation-bound ordinal-bitset filter for indexName. The returned filter is
// safe for concurrent reuse across goroutines with
// SearchVectorIndexWithOrdinalFilter across all codecs (fp32, float16,
// scalar_u8, sq4, rabitq_1bit, brq_1bit) and routing modes.
func (c *Collection) PrepareVectorOrdinalFilter(indexName string, allowSet SortedDocIDSet) (*PreparedVectorOrdinalFilter, error) {
	if c == nil {
		return nil, errCollectionNil
	}
	if indexName == "" {
		return nil, ErrIndexNotFound
	}
	onlineSnap, status, onlineErr := c.onlineVectorSnapshot(indexName)
	if onlineErr != nil {
		return nil, onlineErr
	}
	if onlineSnap != nil && onlineSnap.overflowed {
		return nil, ErrVectorIndexSearchUnavailable
	}
	var def VectorIndexDefinition
	var hasBaseGraph bool
	if onlineSnap != nil {
		def = onlineSnap.def
		hasBaseGraph = onlineSnap.baseGraphGeneration != 0 && onlineSnap.baseRowCount > 0
	} else if status.Loaded {
		defs, _ := c.currentVectorIndexDefinitions()
		foundDef, ok := findVectorIndex(defs, indexName)
		if !ok {
			return nil, ErrIndexNotFound
		}
		def = foundDef
		hasBaseGraph = true
	} else {
		defs, _ := c.currentVectorIndexDefinitions()
		if _, ok := findVectorIndex(defs, indexName); !ok {
			return nil, ErrIndexNotFound
		}
	}

	filter := &PreparedVectorOrdinalFilter{
		collection: c,
		indexName:  indexName,
		allowSet:   cloneNormalizedSortedDocIDSet(allowSet),
	}

	// Eagerly compile against the current base pack when available so the very
	// first SearchVectorIndexWithOrdinalFilter call pays zero doc-ID hashing.
	if onlineSnap == nil && status.Loaded && c.nativeJSON == nil {
		warmOpts := VectorIndexSearchOptions{
			IndexName: indexName,
			TopK:      1,
			StatsMode: VectorIndexSearchStatsModeProduction,
		}
		if prepared, _, _, pErr := c.acquireCollectionVectorIndexPreparedSearch(warmOpts); pErr == nil {
			prepared.mu.RLock()
			if !prepared.closed {
				var pack *columnHNSWSearchPackPreparedView
				var packStatus columnHNSWSearchPackPreparedStatus
				if prepared.pack != nil {
					pack = prepared.pack
					packStatus = prepared.packStatus
				} else if prepared.searcher != nil && !prepared.searcher.closed && prepared.searcher.reader != nil {
					pack = prepared.searcher.reader.hnswSearchPack
					packStatus = prepared.searcher.reader.hnswSearchPackStatus
				}
				if pack != nil {
					switch pack.fastStatus(packStatus) {
					case columnHNSWSearchPackPreparedStatusDirect, columnHNSWSearchPackPreparedStatusHeap:
						filter.resolveForPack(pack, nil)
					}
				}
			}
			prepared.mu.RUnlock()
		}
		if filter.compiled.Load() == nil && hasBaseGraph && c.db != nil {
			if snap := c.db.AcquireSnapshot(); snap != nil {
				pack, _, packOK := c.openOnlineBaseHNSWSearchPackAtSnapshot(def, snap)
				_ = snap.Close()
				if packOK && pack != nil {
					filter.resolveForPack(pack, nil)
					_ = pack.Close()
				}
			}
		}
	} else if onlineSnap != nil && hasBaseGraph && c.nativeJSON == nil && c.db != nil {
		if snap := c.db.AcquireSnapshot(); snap != nil {
			pack, openedGen, packOK := c.openOnlineBaseHNSWSearchPackAtSnapshot(def, snap)
			_ = snap.Close()
			if packOK && pack != nil {
				if openedGen == onlineSnap.baseGraphGeneration {
					filter.resolveForPack(pack, onlineSnap)
				}
				_ = pack.Close()
			}
		}
	}

	return filter, nil
}

// SearchVectorIndexWithOrdinalFilter executes a 3-route cost-based filtered ANN
// search restricted to filter across base hnsw_search_pack rows and any active
// online delta buffer. Steady-state queries skip per-query doc-ID hashing
// completely while remaining safe across concurrent goroutines, mutations,
// compactions, and index rebuilds.
func (c *Collection) SearchVectorIndexWithOrdinalFilter(
	ctx context.Context,
	opts VectorIndexSearchOptions,
	filter *PreparedVectorOrdinalFilter,
) (VectorIndexSearchResponse, error) {
	if c == nil {
		return VectorIndexSearchResponse{}, errCollectionNil
	}
	if filter == nil {
		return VectorIndexSearchResponse{}, errors.New("collections: nil prepared vector ordinal filter")
	}
	if filter.collection != c {
		return VectorIndexSearchResponse{}, fmt.Errorf("%w: prepared vector ordinal filter belongs to a different collection", ErrVectorIndexSnapshotMismatch)
	}
	if opts.IndexName == "" {
		opts.IndexName = filter.indexName
	} else if opts.IndexName != filter.indexName {
		return VectorIndexSearchResponse{}, fmt.Errorf("%w: prepared vector ordinal filter is for index %q, got %q", ErrVectorIndexSnapshotMismatch, filter.indexName, opts.IndexName)
	}
	if ctx == nil {
		ctx = opts.Context
	}
	if c.RLSEnabled() {
		p, policy, bypass, err := c.ResolveRLSPrincipal(ctx)
		if err != nil {
			return VectorIndexSearchResponse{}, err
		}
		if !bypass {
			return c.searchVectorIndexFilteredWithRLS(ctx, opts, p, policy, &filter.allowSet)
		}
	}
	return c.searchVectorIndexFilteredUncheckedWithPrepared(ctx, opts, filter.allowSet, filter)
}

func canSharePrimaryQuantizedReaderForFiltered(
	primary *columnVectorGraphPhysicalRowReader,
	queryMode columnVectorGraphNativeSearchQueryMode,
	statsMode columnVectorGraphNativeSearchStatsMode,
	quantizedIndexName string,
) bool {
	if primary == nil || !queryMode.quantized() {
		return false
	}
	if _, ok := collectionScalarU8PreparedTraversalPackForReader(primary, queryMode, statsMode, quantizedIndexName); ok {
		return true
	}
	if _, ok := collectionHalfPrecisionPreparedTraversalPackForReader(primary, queryMode, statsMode, quantizedIndexName); ok {
		return true
	}
	if _, ok := collectionFP8E4M3PreparedTraversalPackForReader(primary, queryMode, statsMode, quantizedIndexName); ok {
		return true
	}
	if _, ok := collectionSQ4PreparedTraversalPackForReader(primary, queryMode, statsMode, quantizedIndexName); ok {
		return true
	}
	if primary.rabitqHNSWSearchPackPreparedRouteEligible(queryMode, quantizedIndexName, statsMode) {
		return true
	}
	if primary.brqHNSWSearchPackPreparedRouteEligible(queryMode, quantizedIndexName, statsMode) {
		return true
	}
	return false
}
