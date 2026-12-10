package collections

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"time"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/mappedresource"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
	"github.com/snissn/gomap/TreeDB/internal/workstats"
)

// ErrVectorIndexSnapshotMismatch reports that a buffered native vector search
// cannot be materialized from a read view with the same document visibility.
var ErrVectorIndexSnapshotMismatch = errors.New("collections: vector index search snapshot mismatch")

// DocumentFetchOptions configures snapshot-bound document materialization. The
// zero value preserves Collection.Get-style full-document output and verified
// column-asset reads. Projection paths are explicit JSON top-level fields:
// IncludePaths is an allowlist when non-empty, ExcludePaths wins over includes,
// missing fields are ignored, and present JSON null values are preserved. The
// same projection contract is applied to retained payload fields, typed-row
// asset fields, and typed-column-part fields.
type DocumentFetchOptions struct {
	// Context optionally cancels batch document materialization.
	Context context.Context
	// IncludePaths is an optional allowlist of top-level JSON fields to return.
	// When non-empty, fields not listed here are skipped. Nested projection paths
	// are intentionally unsupported for this pre-alpha API and fail closed.
	IncludePaths []string
	// ExcludePaths is an optional denylist of top-level JSON fields to skip.
	// Excludes take precedence over IncludePaths.
	ExcludePaths []string
	// Format selects the materialized document format. The zero value preserves
	// collection-default output; projected fetches currently require JSON output.
	Format DocumentFormat
	// ColumnAssetReadIntegrity controls typed-row/physical row asset reads used
	// to locate or point-fetch the visible row for a document. Typed-column part
	// reconstruction uses the prepared read-view cache with verified reads.
	ColumnAssetReadIntegrity ColumnAssetReadIntegrity
}

// DocumentRowRef identifies a document row in a snapshot-bound typed-storage
// materialization request. Refs are produced by typed-storage locator lookups or
// by FetchDocumentsByID scan reconstruction and are validated against the
// decoded physical row before materialization.
type DocumentRowRef struct {
	DocumentID        []byte
	Generation        uint64
	PartID            uint64
	RowIndex          int
	AppliedCommandLSN uint64
}

// DocumentFetchResult is one materialized document result. ID and Document are
// response-owned slices; non-empty Document slices are cap-limited so appending
// to one result cannot mutate another result in the same response. Missing
// documents have Found=false and Document=nil. RowRef is populated only when
// typed-storage reconstruction found a visible physical row; it is zero for
// retained-payload-only results.
type DocumentFetchResult struct {
	ID       []byte
	Document []byte
	Found    bool
	RowRef   DocumentRowRef
}

// DocumentMaterializationStats attributes the work performed by a
// CollectionReadView fetch. Counters describe the fetch call; AssetActiveHandles
// is the read view's current mappedresource handle count after the fetch.
type DocumentMaterializationStats struct {
	DocumentsRequested  uint64
	DocumentsFetched    uint64
	DocumentsMissing    uint64
	DocumentBytes       uint64
	OutputBytes         uint64
	FieldsReconstructed uint64
	FieldsSkipped       uint64
	// EmbeddingVectorReads/Bytes count canonical FP32 vectors read solely for
	// final document output. EmbeddingOutputBytes counts their encoded JSON field.
	EmbeddingVectorReads uint64
	EmbeddingVectorBytes uint64
	EmbeddingOutputBytes uint64
	FetchNanos           int64

	RetainedPayloadFetches uint64
	RetainedPayloadBytes   uint64

	VisibilityScans         uint64
	VisibilityRowsScanned   uint64
	VisibilityRows          uint64
	VisibilityPhysicalBytes int64
	VisibilityNanos         int64

	TypedColumnRows        uint64
	TypedColumnCacheHits   uint64
	TypedColumnCacheMisses uint64
	TypedColumnPartLoads   uint64
	TypedColumnPartDecodes uint64
	TypedColumnNanos       int64

	JSONReconstructionRows  uint64
	JSONReconstructionNanos int64

	RowLocatorBuilds        uint64
	RowLocatorLookups       uint64
	RowLocatorMisses        uint64
	RowLocatorRowsScanned   uint64
	RowLocatorPhysicalBytes int64
	RowLocatorNanos         int64

	PointRowFetches uint64
	PointRowDecodes uint64

	RowRefFallbackScans      uint64
	RowRefUnsupported        uint64
	RowRefValidationFailures uint64

	AssetMmapHits        uint64
	AssetReadAtFallbacks uint64
	AssetFileOpens       uint64
	AssetFileCloses      uint64
	AssetActiveHandles   int64
}

// DocumentFetchResponse contains ordered materialization results and per-call
// diagnostics.
type DocumentFetchResponse struct {
	Results []DocumentFetchResult
	Stats   DocumentMaterializationStats
}

// DocumentRowRefLookupResult is one ordered document-row locator lookup result.
// Missing or deleted documents have Found=false and a zero RowRef.
type DocumentRowRefLookupResult struct {
	ID     []byte
	RowRef DocumentRowRef
	Found  bool
}

// DocumentRowRefLookupResponse contains ordered row-ref lookup results and
// diagnostics for the snapshot-derived locator work.
type DocumentRowRefLookupResponse struct {
	Results []DocumentRowRefLookupResult
	Stats   DocumentMaterializationStats
}

var collectionReadViewScopeSeq atomic.Uint64

type documentRowPartKey struct {
	Generation uint64
	PartID     uint64
}

type documentRowLocator struct {
	byID map[string]DocumentRowRef
}

type documentRowLocatorCandidate struct {
	ref     DocumentRowRef
	ordinal int
	deleted bool
}

// CollectionReadView is a closeable snapshot-bound document materializer for a
// collection. It preserves the catalog/root visibility that existed when the
// view was opened. Returned documents are owned by the fetch response. The view
// is not concurrency-safe; callers that fetch concurrently should open one view
// per worker or synchronize externally.
type CollectionReadView struct {
	nativeRead      *NativeJSONRead
	nativeLease     *memtable.COWExternalLease
	collection      *Collection
	snapshot        *backenddb.Snapshot
	catalog         *collectionCatalog
	ownsSnap        bool
	closed          bool
	typedGraphOwner *typedGraphReadOwner

	assetScopeKind                  mappedresource.ScopeKind
	assetScopeID                    string
	assetManager                    *mappedresource.Manager
	assetClosedCounters             documentMaterializerAssetCounters
	rowAssetReadCache               *columnPhysicalAssetReadCache
	rowAssetReadIntegrity           ColumnAssetReadIntegrity
	typedColumnAssetReadCache       *columnPhysicalAssetReadCache
	typedColumnReconstructionCache  *typedColumnPartReconstructionCache
	columnSnapshotView              *columnPhysicalScanSnapshotView
	preparedMaterializer            *columnPhysicalScanSnapshotView // immutable, fully validated publication metadata
	rowLocator                      *documentRowLocator
	pointRowRefs                    map[documentRowPartKey]columnManifestAssetRefForScan
	pointRowBlocks                  map[documentRowPartKey]*columnPhysicalRowReaderBlock
	pointRowProjection              *columnPhysicalScanProjection
	orderedPointRowRefs             bool // ephemeral GetInto and bounded range views avoid a full part lookup map
	singleRowPointRead              bool // ephemeral single-row GetInto avoids full typed_column_part decode
	singleRowRetainedObj            map[string]any
	validatedPointRowRefs           *columnPhysicalScanSnapshotView
	forceAssetReadAtFallbackForTest bool
	rlsEnforce                      bool
	rlsBypass                       bool
	rlsCtx                          context.Context
	rlsPrincipal                    Principal
	rlsPolicy                       RLSPolicy
}

// Meta returns an owned copy of metadata from this view's captured catalog,
// not the collection handle's latest catalog. It remains bound to this view
// across subsequent data and schema publications.
func (v *CollectionReadView) Meta() (CollectionMeta, error) {
	if v != nil && v.nativeRead != nil {
		if v.closed {
			return CollectionMeta{}, backenddb.ErrClosed
		}
		return *v.nativeRead.meta.copy(), nil
	}
	if err := v.validateOpen(); err != nil {
		return CollectionMeta{}, err
	}
	return *v.catalog.meta.copy(), nil
}

func (v *CollectionReadView) rlsPostOpenUnauthenticated() bool {
	return v != nil && !v.rlsEnforce && !v.rlsBypass && v.collection != nil && v.collection.RLSEnabled()
}

// GetIntoWithFormat reads one document by primary ID into dst from this view's
// pinned snapshot and returns the collection's DocumentFormat from the same
// captured catalog.
func (v *CollectionReadView) GetIntoWithFormat(documentID []byte, dst []byte) ([]byte, DocumentFormat, bool, error) {
	if v == nil || v.collection == nil {
		return v.getIntoWithFormatUnchecked(documentID, dst)
	}
	policy := v.collection.RLSPolicy()
	if !policy.Enabled || v.rlsBypass {
		return v.getIntoWithFormatUnchecked(documentID, dst)
	}
	if !v.rlsEnforce {
		return dst[:0], "", false, ErrRLSMissingPrincipal
	}
	out, format, found, err := v.getIntoWithFormatUnchecked(documentID, nil)
	if err != nil || !found {
		return dst[:0], format, found, err
	}
	allowed, rlsErr := v.collection.CheckRLSRead(v.rlsCtx, v.rlsPrincipal, policy, out)
	if rlsErr != nil {
		return dst[:0], format, false, rlsErr
	}
	if !allowed {
		return dst[:0], format, false, nil
	}
	return append(dst[:0], out...), format, true, nil
}

func (v *CollectionReadView) getIntoWithFormatUnchecked(documentID []byte, dst []byte) ([]byte, DocumentFormat, bool, error) {
	if len(documentID) == 0 {
		return dst[:0], "", false, errors.New("collections: document id cannot be empty")
	}
	if v != nil && v.nativeRead != nil {
		if v.closed {
			return dst[:0], "", false, backenddb.ErrClosed
		}
		if columnStoreOmitPrimaryKeyIndex(v.nativeRead.meta) {
			return dst[:0], "", false, ErrPrimaryKeyIndexOmitted
		}
		return v.nativeRead.getIntoWithFormat(documentID, dst)
	}
	if err := v.validateOpen(); err != nil {
		return dst[:0], "", false, err
	}
	if columnStoreOmitPrimaryKeyIndex(v.catalog.meta) {
		return dst[:0], "", false, ErrPrimaryKeyIndexOmitted
	}
	endForegroundRead := v.beginForegroundRead()
	defer endForegroundRead()
	format := v.catalog.meta.Options.DocumentFormat
	value, found, err := collectionGetAppendAtCatalogRoot(v.snapshot, v.catalog, v.catalog.primaryRootName, documentID, dst[:0])
	if err != nil || !found {
		return value, format, found, err
	}
	if !columnStoreCanReconstructDocument(v.catalog.meta) {
		return value, format, true, nil
	}
	var reconstructed []byte
	if v.catalog.rootID(collectionColumnRowLocatorRootName(v.catalog.meta.Name)) != 0 && !nativeSourceImportMetaV2(v.catalog.meta) {
		reconstructed, err = v.materializeRetainedTypedDocument(documentID, value)
	} else {
		reconstructed, err = v.collection.reconstructColumnDocumentAtSnapshot(v.snapshot, v.catalog, documentID, value)
	}
	if err != nil {
		return dst[:0], format, false, err
	}
	return append(dst[:0], reconstructed...), format, true, nil
}

// VisitIndexValueIDs visits every ID equal to value in the captured scalar
// index. IDs are borrowed until the callback returns. Callback errors stop the
// scan and are returned; a missing index is an error, not an empty result.
func (v *CollectionReadView) VisitIndexValueIDs(indexName string, value any, visit func([]byte) error) error {
	if v.rlsPostOpenUnauthenticated() {
		return ErrRLSMissingPrincipal
	}
	if v != nil && v.rlsEnforce {
		return ErrRLSDenied
	}
	if v != nil && v.nativeRead != nil {
		if v.closed {
			return backenddb.ErrClosed
		}
		if visit == nil {
			return errors.New("collections: nil index ID visitor")
		}
		return v.nativeRead.visitIndexValueIDs(indexName, value, visit)
	}
	if err := v.validateOpen(); err != nil {
		return err
	}
	if visit == nil {
		return errors.New("collections: nil index ID visitor")
	}
	endForegroundRead := v.beginForegroundRead()
	defer endForegroundRead()
	lookup := hybridScalarLookupView{snapshot: v.snapshot, catalog: v.catalog}
	_, truncated, err := lookup.visitLeafIDs(HybridScalarFilter{IndexName: indexName, Value: value}, 0, 0, nil, visit)
	if err != nil {
		return err
	}
	if truncated {
		return errors.New("collections: index ID visit was truncated")
	}
	return nil
}

// VisitIndexRangeIDs visits document IDs in the captured scalar index within
// opts. IDs are borrowed until the callback returns. Returning (false, nil)
// stops the scan without error; callback errors stop the scan and are
// returned. A missing index returns ErrIndexNotFound.
func (v *CollectionReadView) VisitIndexRangeIDs(indexName string, opts IndexRangeOptions, visit func([]byte) (bool, error)) (bool, error) {
	if v.rlsPostOpenUnauthenticated() {
		return false, ErrRLSMissingPrincipal
	}
	if v != nil && v.rlsEnforce {
		return false, ErrRLSDenied
	}
	if v != nil && v.nativeRead != nil {
		if v.closed {
			return false, backenddb.ErrClosed
		}
		if visit == nil {
			return false, errors.New("collections: nil index range callback")
		}
		return v.nativeRead.visitIndexRangeIDs(indexName, opts, visit)
	}
	if err := v.validateOpen(); err != nil {
		return false, err
	}
	if visit == nil {
		return false, errors.New("collections: nil index range callback")
	}
	if err := ValidateIndexName(indexName); err != nil {
		return false, err
	}
	if opts.Limit < 0 {
		return false, errors.New("collections: index range limit cannot be negative")
	}
	if opts.Desc {
		return false, errors.New("collections: descending index range scans are not supported")
	}
	endForegroundRead := v.beginForegroundRead()
	defer endForegroundRead()
	secIdx, ok := v.catalog.secondaryIndex(indexName)
	if !ok {
		return false, fmt.Errorf("%w: index %q not found", ErrIndexNotFound, indexName)
	}
	idx := secIdx.def
	if orderedBSONIndexRequiresCompoundRangeAPI(idx) {
		return false, errors.New("collections: compound or descending BSON v2 indexes require FindByCompoundIndexRange")
	}
	var startBuf [128]byte
	var endBuf [128]byte
	start, end, _, _, empty, err := indexRangeScanBoundsInto(idx.ValueType, opts, startBuf[:0], endBuf[:0])
	if err != nil {
		return false, err
	}
	if empty {
		return false, nil
	}
	persistedIt, err := collectionIteratorAtCatalogRoot(v.snapshot, v.catalog, secIdx.rootName, start, end, true)
	if err != nil {
		return false, err
	}
	if persistedIt != nil {
		defer func() { _ = persistedIt.Close() }()
	}
	return scanMergedCollectionIndexIDsWithOptionsAndDirection(nil, persistedIt, idx.ValueType, opts.Limit, false, scanMergedCollectionIndexIDOptions{
		CloneDocumentID:  false,
		DedupeDocumentID: secIdx.dedupeDocIDs,
	}, visit)
}

// OpenCollectionReadView opens a snapshot-bound document materializer. Buffered
// writes are flushed before the snapshot is acquired so the view matches normal
// Collection.Get visibility at open time; later writes are not visible through
// the view.
func (c *Collection) OpenCollectionReadView() (*CollectionReadView, error) {
	if c.RLSEnabled() {
		return nil, ErrRLSMissingPrincipal
	}
	return c.openCollectionReadViewUnchecked()
}

// OpenCollectionReadViewContext opens a snapshot-bound document materializer
// after enforcing the collection's RLS principal requirement (failing closed
// when RLS is enabled and the context lacks an authorized principal).
func (c *Collection) OpenCollectionReadViewContext(ctx context.Context) (*CollectionReadView, error) {
	var (
		enforce   bool
		bypassRLS bool
		principal Principal
		policy    RLSPolicy
	)
	if c.RLSEnabled() {
		p, pol, bypass, err := c.ResolveRLSPrincipal(ctx)
		if err != nil {
			return nil, err
		}
		if bypass {
			bypassRLS = true
		} else {
			enforce = true
			principal = p
			policy = pol
		}
	}
	view, err := c.openCollectionReadViewUnchecked()
	if err != nil {
		return nil, err
	}
	if bypassRLS {
		view.rlsBypass = true
	}
	if enforce {
		view.rlsEnforce = true
		view.rlsCtx = ctx
		view.rlsPrincipal = principal
		view.rlsPolicy = policy
	}
	return view, nil
}

func (c *Collection) openCollectionReadViewUnchecked() (*CollectionReadView, error) {
	if c != nil && c.nativeJSON != nil {
		return c.openNativeReadView()
	}
	if c == nil {
		return nil, errCollectionNil
	}
	if c.db == nil {
		return nil, errCollectionDBNil
	}
	if err := c.flushBufferedWrites(); err != nil {
		return nil, err
	}
	snap := c.db.AcquireSnapshot()
	if snap == nil {
		return nil, backenddb.ErrClosed
	}
	closeOnErr := true
	defer func() {
		if closeOnErr {
			_ = snap.Close()
		}
	}()
	catalog, err := c.catalogForSnapshot(snap)
	if err != nil {
		return nil, err
	}
	if catalog == nil {
		return nil, errCollectionNotFound
	}
	view := newCollectionReadViewAtSnapshot(c, snap, catalog, true, mappedresource.ScopeCollectionReadView)
	snap.DetachForegroundRead()
	closeOnErr = false
	return view, nil
}

// OpenCollectionReadViewForVectorIndexSearch opens a document read view and
// validates it against the opaque combined native publication identity carried
// by response. The identity is intentionally not part of the public wire shape.
func (c *Collection) OpenCollectionReadViewForVectorIndexSearch(response VectorIndexSearchResponse) (*CollectionReadView, error) {
	if c.RLSEnabled() {
		return nil, ErrRLSMissingPrincipal
	}
	view, err := c.openCollectionReadViewUnchecked()
	if err != nil {
		return nil, err
	}
	endForegroundRead := view.beginForegroundRead()
	defer endForegroundRead()
	closeWithError := func(err error) (*CollectionReadView, error) {
		return nil, errors.Join(err, view.Close())
	}
	visibility := response.visibility
	if view.nativeRead != nil {
		return closeWithError(ErrVectorIndexSnapshotMismatch)
	}
	if visibility.runtime == nil ||
		visibility.collectionName != view.catalog.meta.Name ||
		visibility.indexName != response.IndexName ||
		visibility.strategy != response.Strategy {
		return closeWithError(fmt.Errorf("%w: response has no matching native visibility identity", ErrVectorIndexSnapshotMismatch))
	}
	def, ok := findVectorIndex(view.catalog.meta.VectorIndexes, visibility.indexName)
	if !ok ||
		def.Strategy != visibility.strategy ||
		def.SchemaGeneration != visibility.schemaGeneration ||
		c.registeredColumnGraphPartitionLiveCarrier(visibility.indexName) != visibility.runtime {
		return closeWithError(fmt.Errorf("%w: vector index %q identity changed", ErrVectorIndexSnapshotMismatch, visibility.indexName))
	}
	if !visibility.runtime.nativeSearchStateCoversCurrentDocuments(vectorIndexNativeSearchState{
		mutationSeq:              visibility.mutationSeq,
		sourceDocumentGeneration: visibility.sourceDocumentGeneration,
	}) {
		return closeWithError(fmt.Errorf("%w: vector index %q publication identity changed", ErrVectorIndexSnapshotMismatch, visibility.indexName))
	}
	generation, err := vectorIndexDocumentGeneration(view.snapshot, view.catalog)
	if err != nil {
		return closeWithError(err)
	}
	if generation != visibility.sourceDocumentGeneration {
		return closeWithError(fmt.Errorf(
			"%w: vector index %q searched document generation %d but read view has generation %d",
			ErrVectorIndexSnapshotMismatch,
			visibility.indexName,
			visibility.sourceDocumentGeneration,
			generation,
		))
	}
	return view, nil
}

// SearchVectorIndexWithBufferReadView searches and opens the matching document
// snapshot while excluding coverage mutations across the combined operation.
func (c *Collection) SearchVectorIndexWithBufferReadView(opts VectorIndexSearchOptions, buffer *VectorIndexSearchBuffer) (VectorIndexSearchResponse, *CollectionReadView, error) {
	if c.RLSEnabled() {
		return VectorIndexSearchResponse{}, nil, ErrRLSMissingPrincipal
	}
	if opts.AllowedDocIDs != nil {
		if buffer != nil {
			buffer.Reset()
		}
		return VectorIndexSearchResponse{}, nil, fmt.Errorf("%w: vector index %q SearchVectorIndexWithBufferReadView does not support AllowedDocIDs; use SearchVectorIndexFiltered or SearchVectorIndexWithBuffer", ErrVectorIndexSearchUnavailable, opts.IndexName)
	}
	if c != nil && c.nativeJSON != nil && c.typedGraphServingPolicy() == nil {
		return c.searchNativeVectorWithBufferReadView(opts, buffer)
	}

	if c.typedGraphServingPolicy() != nil {
		return c.searchTypedGraphServing(opts, buffer, true)
	}
	unlock := c.lockVectorIndexCoveragePersistence()
	defer unlock()
	response, err := c.searchVectorIndexWithBuffer(opts, buffer, true)
	if err != nil {
		return response, nil, err
	}
	view, err := c.OpenCollectionReadViewForVectorIndexSearch(response)
	if err != nil {
		return response, nil, err
	}
	return response, view, nil
}

func newCollectionReadViewAtSnapshot(c *Collection, snap *backenddb.Snapshot, catalog *collectionCatalog, ownsSnap bool, scopeKind mappedresource.ScopeKind) *CollectionReadView {
	if scopeKind == "" {
		scopeKind = mappedresource.ScopeCollectionReadView
	}
	return &CollectionReadView{
		collection:     c,
		snapshot:       snap,
		catalog:        catalog,
		ownsSnap:       ownsSnap,
		assetScopeKind: scopeKind,
		assetScopeID:   newCollectionReadViewScopeID(scopeKind),
	}
}

func newCollectionReadViewScopeID(kind mappedresource.ScopeKind) string {
	seq := collectionReadViewScopeSeq.Add(1)
	return fmt.Sprintf("%s-%d", kind, seq)
}

func (v *CollectionReadView) beginForegroundRead() func() {
	// Native collection facades intentionally have no legacy DB handle. The
	// live read already borrows its original backend for its captured lifetime.
	if v != nil && !v.closed && v.nativeRead != nil && v.nativeRead.database != nil {
		return v.nativeRead.database.BeginForegroundRead()
	}
	if v == nil || v.collection == nil || v.collection.db == nil {
		return noCollectionForegroundReadEnd
	}
	return v.collection.db.BeginForegroundRead()
}

// Close releases the snapshot owned by the read view. Views that are bound to a
// caller-owned snapshot still become closed, but leave snapshot release to the
// owner.
func (v *CollectionReadView) Close() error {
	if v == nil || v.closed {
		return nil
	}
	v.closed = true
	if v.nativeRead != nil {
		v.catalog = nil // drop private admission callbacks before releasing their owner
		read, lease := v.nativeRead, v.nativeLease
		v.nativeRead, v.nativeLease, v.collection = nil, nil, nil
		err := read.Close()
		read = nil
		v = nil
		lease.Close()
		return err
	}
	cacheErr := v.closeAssetReadCaches()
	var snapErr error
	if v.ownsSnap && v.snapshot != nil {
		snapErr = v.snapshot.Close()
		v.snapshot = nil
	}
	var ownerErr error
	if owner := v.typedGraphOwner; owner != nil {
		v.typedGraphOwner = nil
		ownerErr = owner.Close()
	}
	return errors.Join(cacheErr, snapErr, ownerErr)
}

// FetchDocumentsByID materializes full documents for ids in input order. Missing
// documents produce Found=false results without failing the whole fetch.
func (v *CollectionReadView) FetchDocumentsByID(ids [][]byte, opts DocumentFetchOptions) (DocumentFetchResponse, error) {
	if v != nil && v.collection != nil {
		policy := v.collection.RLSPolicy()
		if policy.Enabled && !v.rlsBypass {
			if !v.rlsEnforce {
				return DocumentFetchResponse{}, ErrRLSMissingPrincipal
			}
			resp, err := v.fetchDocumentsByIDUnchecked(ids, opts)
			if err != nil {
				return DocumentFetchResponse{}, err
			}
			for i := range resp.Results {
				if !resp.Results[i].Found {
					continue
				}
				checkDoc := resp.Results[i].Document
				if len(opts.IncludePaths) > 0 || len(opts.ExcludePaths) > 0 {
					var found bool
					checkDoc, _, found, err = v.getIntoWithFormatUnchecked(resp.Results[i].ID, nil)
					if err != nil {
						return DocumentFetchResponse{}, err
					}
					if !found {
						resp.Results[i].Found = false
						resp.Results[i].Document = nil
						resp.Results[i].RowRef = DocumentRowRef{}
						continue
					}
				}
				allowed, rlsErr := v.collection.CheckRLSRead(v.rlsCtx, v.rlsPrincipal, policy, checkDoc)
				if rlsErr != nil {
					return DocumentFetchResponse{}, rlsErr
				}
				if !allowed {
					resp.Results[i].Found = false
					resp.Results[i].Document = nil
					resp.Results[i].RowRef = DocumentRowRef{}
				}
			}
			return resp, nil
		}
	}
	return v.fetchDocumentsByIDUnchecked(ids, opts)
}

func (v *CollectionReadView) fetchDocumentsByIDUnchecked(ids [][]byte, opts DocumentFetchOptions) (DocumentFetchResponse, error) {
	if v != nil && v.nativeRead != nil {
		return v.fetchNativeDocuments(ids, opts)
	}
	endForegroundRead := v.beginForegroundRead()
	defer endForegroundRead()
	start := time.Now()
	response, err := v.fetchDocumentsByID(ids, nil, opts)
	response.Stats.FetchNanos = time.Since(start).Nanoseconds()
	return response, err
}

func (v *CollectionReadView) validateOpen() error {
	if v == nil || v.collection == nil {
		return errors.New("collections: nil collection read view")
	}
	if v.closed {
		return errors.New("collections: collection read view is closed")
	}
	if v.nativeRead != nil {
		return backenddb.ErrNativeSemanticUnsupported
	}
	if v.collection.db == nil || v.collection.db.IsClosing() {
		return backenddb.ErrClosed
	}
	if v.snapshot == nil || v.catalog == nil {
		return errors.New("collections: nil collection read view")
	}
	return nil
}

type documentMaterializerAssetCounters struct {
	mmapHits        uint64
	readAtFallbacks uint64
	fileOpens       uint64
	fileCloses      uint64
	servingBorrows  uint64
	activeHandles   int64
}

// materializerServingSourceAccess returns the one non-owning pool access held
// by a public typed-serving read view. The view's typedGraphOwner owns the
// complete serving capability and closes both materializer caches before that
// capability, so no per-read pool ref is needed. Zero-row serving has no
// physical holder and deliberately keeps its established local materializer.
func (v *CollectionReadView) materializerServingSourceAccess() (*columnVectorGraphSourceAccess, error) {
	if v == nil || v.typedGraphOwner == nil {
		return nil, nil
	}
	owner := v.typedGraphOwner
	if owner.closed || owner.overlay == nil || owner.overlay.current != v || owner.overlay.base == nil || owner.overlay.base.reader == nil {
		return nil, ErrVectorIndexSnapshotMismatch
	}
	reader := owner.overlay.base.reader
	if reader.RowCount() == 0 && reader.sharedServingHolder == nil && reader.sharedPreparedSearch == nil {
		return nil, nil
	}
	capability := reader.sharedServingHolder
	if capability == nil || capability.pin == nil || capability.ref == nil || reader.sharedPreparedSearch != capability.ref {
		return nil, ErrVectorIndexSnapshotMismatch
	}
	ref := capability.ref
	holder := ref.holder
	if ref.key.family != columnVectorGraphSharedPreparedSearchKeyServing || holder == nil || holder.key != ref.key || holder.servingSegments == nil || holder.servingSourceAccess == nil || holder.servingSourceAccess.pool != holder.servingSegments {
		return nil, ErrVectorIndexSnapshotMismatch
	}
	return holder.servingSourceAccess, nil
}

func (v *CollectionReadView) ensureAssetReadCaches(cfg ColumnStoreConfig, rowIntegrity ColumnAssetReadIntegrity) error {
	if v == nil || v.collection == nil || v.collection.db == nil {
		return errors.New("collections: nil collection read view")
	}
	if cfg.AssetManager == nil {
		return errors.New("collections: document materializer requires column asset manager metadata")
	}
	rowIntegrity = normalizeDocumentMaterializerReadIntegrity(rowIntegrity)
	if v.assetManager == nil {
		v.assetManager = mappedresource.NewManager()
	}
	rootDir := v.collection.db.ColumnAssetRootDir()
	namespace := cfg.AssetManager.Namespace
	servingAccess, err := v.materializerServingSourceAccess()
	if err != nil {
		return err
	}
	if v.rowAssetReadCache != nil && v.rowAssetReadIntegrity == rowIntegrity && v.rowAssetReadCache.namespace == namespace {
		if err := v.rowAssetReadCache.useServingSourceAccess(servingAccess); err != nil {
			return err
		}
	} else {
		if v.rowAssetReadCache != nil {
			v.clearDerivedRowFetchCaches()
			if err := v.rowAssetReadCache.close(); err != nil {
				return err
			}
			v.assetClosedCounters.addReadCache(v.rowAssetReadCache)
			v.rowAssetReadCache = nil
		}
		readCache, err := newColumnPhysicalAssetReadCacheWithIntegrity(rootDir, namespace, rowIntegrity)
		if err != nil {
			return err
		}
		readCache.operationLocal = v.collection.nativeOperationLocalReads
		readCache.returnViews = true
		readCache.forceReadAtFallback = v.forceAssetReadAtFallbackForTest
		readCache.trustCachedVerifyFileIdentity = true
		if err := readCache.useMappedResourceManager(v.assetManager, v.assetScope(cfg, "typed-row document materializer"), "document materializer typed-row asset read"); err != nil {
			_ = readCache.close()
			return err
		}
		if err := readCache.useServingSourceAccess(servingAccess); err != nil {
			_ = readCache.close()
			return err
		}
		v.rowAssetReadCache = &readCache
		v.rowAssetReadIntegrity = rowIntegrity
	}
	if v.typedColumnAssetReadCache != nil && v.typedColumnAssetReadCache.namespace == namespace {
		if err := v.typedColumnAssetReadCache.useServingSourceAccess(servingAccess); err != nil {
			return err
		}
	} else {
		if v.typedColumnAssetReadCache != nil {
			v.typedColumnReconstructionCache = nil
			if err := v.typedColumnAssetReadCache.close(); err != nil {
				return err
			}
			v.assetClosedCounters.addReadCache(v.typedColumnAssetReadCache)
			v.typedColumnAssetReadCache = nil
		}
		readCache, err := newColumnPhysicalAssetReadCacheWithIntegrity(rootDir, namespace, ColumnAssetReadIntegrityVerify)
		if err != nil {
			return err
		}
		readCache.operationLocal = v.collection.nativeOperationLocalReads
		readCache.returnViews = true
		readCache.forceReadAtFallback = v.forceAssetReadAtFallbackForTest
		readCache.trustCachedVerifyFileIdentity = true
		if err := readCache.useMappedResourceManager(v.assetManager, v.assetScope(cfg, "typed-column document materializer"), "document materializer typed-column asset read"); err != nil {
			_ = readCache.close()
			return err
		}
		if err := readCache.useServingSourceAccess(servingAccess); err != nil {
			_ = readCache.close()
			return err
		}
		v.typedColumnAssetReadCache = &readCache
	}
	return nil
}

func normalizeDocumentMaterializerReadIntegrity(in ColumnAssetReadIntegrity) ColumnAssetReadIntegrity {
	if in == "" {
		return ColumnAssetReadIntegrityVerify
	}
	return in
}

func (v *CollectionReadView) assetScope(cfg ColumnStoreConfig, reason string) mappedresource.Scope {
	kind := mappedresource.ScopeCollectionReadView
	id := "collection_read_view"
	if v != nil {
		if v.assetScopeKind != "" {
			kind = v.assetScopeKind
		}
		if v.assetScopeID != "" {
			id = v.assetScopeID
		}
	}
	generation := uint64(0)
	if cfg.ActiveManifest != nil {
		generation = cfg.ActiveManifest.Generation
	}
	namespace := ""
	if cfg.AssetManager != nil {
		namespace = cfg.AssetManager.Namespace
	}
	collectionName := ""
	if v != nil && v.catalog != nil {
		collectionName = v.catalog.meta.Name
	}
	return mappedresource.Scope{
		Kind:       kind,
		ID:         id,
		Collection: collectionName,
		Namespace:  namespace,
		Generation: generation,
		Reason:     reason,
	}
}

func (v *CollectionReadView) assetCounters() documentMaterializerAssetCounters {
	var out documentMaterializerAssetCounters
	if v == nil {
		return out
	}
	out = v.assetClosedCounters
	if v.rowAssetReadCache != nil {
		stats := v.rowAssetReadCache.lifecycleStats()
		out.mmapHits += stats.MmapHits
		out.readAtFallbacks += stats.ReadAtFallbacks
		out.fileOpens += stats.FileOpens
		out.fileCloses += stats.FileCloses
		out.servingBorrows += stats.ServingBorrows
	}
	if v.typedColumnAssetReadCache != nil {
		stats := v.typedColumnAssetReadCache.lifecycleStats()
		out.mmapHits += stats.MmapHits
		out.readAtFallbacks += stats.ReadAtFallbacks
		out.fileOpens += stats.FileOpens
		out.fileCloses += stats.FileCloses
		out.servingBorrows += stats.ServingBorrows
	}
	if v.assetManager != nil {
		out.activeHandles = v.assetManager.ActiveHandles()
	}
	return out
}

func (c *documentMaterializerAssetCounters) addReadCache(readCache *columnPhysicalAssetReadCache) {
	if c == nil || readCache == nil {
		return
	}
	stats := readCache.lifecycleStats()
	c.mmapHits += stats.MmapHits
	c.readAtFallbacks += stats.ReadAtFallbacks
	c.fileOpens += stats.FileOpens
	c.fileCloses += stats.FileCloses
	c.servingBorrows += stats.ServingBorrows
}

func addDocumentMaterializerAssetCounterDeltas(stats *DocumentMaterializationStats, before, after documentMaterializerAssetCounters) {
	if stats == nil {
		return
	}
	stats.AssetMmapHits += deltaUint64(before.mmapHits, after.mmapHits)
	stats.AssetReadAtFallbacks += deltaUint64(before.readAtFallbacks, after.readAtFallbacks)
	stats.AssetFileOpens += deltaUint64(before.fileOpens, after.fileOpens)
	stats.AssetFileCloses += deltaUint64(before.fileCloses, after.fileCloses)
	stats.AssetActiveHandles = after.activeHandles
}

func (v *CollectionReadView) closeAssetReadCaches() error {
	if v == nil {
		return nil
	}
	v.clearDerivedRowFetchCaches()
	var closeErr error
	if v.rowAssetReadCache != nil {
		closeErr = errors.Join(closeErr, v.rowAssetReadCache.close())
		v.assetClosedCounters.addReadCache(v.rowAssetReadCache)
		v.rowAssetReadCache = nil
	}
	if v.typedColumnAssetReadCache != nil {
		closeErr = errors.Join(closeErr, v.typedColumnAssetReadCache.close())
		v.assetClosedCounters.addReadCache(v.typedColumnAssetReadCache)
		v.typedColumnAssetReadCache = nil
	}
	v.typedColumnReconstructionCache = nil
	return closeErr
}

func (v *CollectionReadView) clearDerivedRowFetchCaches() {
	if v == nil {
		return
	}
	v.pointRowBlocks = nil
	v.rowLocator = nil
	v.columnSnapshotView = nil
	v.preparedMaterializer = nil
	if v.typedColumnReconstructionCache != nil {
		v.typedColumnReconstructionCache.Prepared = nil
	}
	v.pointRowRefs = nil
	v.validatedPointRowRefs = nil
	v.pointRowProjection = nil
}

// LookupDocumentRowRefsByID resolves document IDs to snapshot-visible typed-row
// refs in input order using the read view's persisted point locator. Missing
// or deleted documents return Found=false.
func (v *CollectionReadView) LookupDocumentRowRefsByID(ids [][]byte, opts DocumentFetchOptions) (DocumentRowRefLookupResponse, error) {
	if v.rlsPostOpenUnauthenticated() {
		return DocumentRowRefLookupResponse{}, ErrRLSMissingPrincipal
	}
	if v != nil && v.rlsEnforce {
		return DocumentRowRefLookupResponse{}, ErrRLSDenied
	}
	endForegroundRead := v.beginForegroundRead()
	defer endForegroundRead()
	start := time.Now()
	response, err := v.lookupDocumentRowRefsByID(ids, opts)
	response.Stats.FetchNanos = time.Since(start).Nanoseconds()
	return response, err
}

// visitDocumentRowRefsByID borrows IDs for synchronous consumption. Its caller
// owns the read-view pin and foreground-read envelope for the whole operation.
func (v *CollectionReadView) visitDocumentRowRefsByID(ids [][]byte, visit func([]byte, DocumentRowRef, bool) error) (DocumentMaterializationStats, error) {
	return v.visitDocumentRowRefsByIDMode(ids, visit, false)
}

func (v *CollectionReadView) visitDocumentScoringRowRefsByID(ids [][]byte, visit func([]byte, DocumentRowRef, bool) error) (DocumentMaterializationStats, error) {
	return v.visitDocumentRowRefsByIDMode(ids, visit, true)
}

func (v *CollectionReadView) visitDocumentRowRefsByIDMode(ids [][]byte, visit func([]byte, DocumentRowRef, bool) error, scoring bool) (DocumentMaterializationStats, error) {
	decode := decodeColumnPrimaryRowLocatorBorrowedID
	if scoring {
		decode = decodeColumnScoringRowLocatorBorrowedID
	}
	if err := v.validateOpen(); err != nil {
		return DocumentMaterializationStats{}, err
	}
	if len(ids) == 0 {
		return DocumentMaterializationStats{}, nil
	}
	stats := DocumentMaterializationStats{DocumentsRequested: uint64(len(ids))}
	if !columnStoreCanReconstructDocument(v.catalog.meta) {
		stats.RowRefUnsupported++
		return stats, errors.New("collections: document row ref lookup requires typed-storage reconstruction support")
	}
	for i, id := range ids {
		if len(id) == 0 {
			return stats, fmt.Errorf("collections: document id at position %d cannot be empty", i)
		}
	}
	if visit == nil {
		return stats, errors.New("collections: nil row ref visitor")
	}
	locatorRootName := collectionColumnRowLocatorRootName(v.catalog.meta.Name)
	if v.catalog.rootID(locatorRootName) == 0 {
		primaryRootName := collectionPrimaryRootName(v.catalog.meta.Name)
		if v.catalog.rootID(primaryRootName) != 0 || len(v.catalog.overlayRootIDs(primaryRootName)) != 0 {
			return stats, fmt.Errorf("collections: primary row locator root is absent for collection %q", v.catalog.meta.Name)
		}
		for _, id := range ids {
			stats.RowLocatorLookups++
			stats.RowLocatorMisses++
			if err := visit(id, DocumentRowRef{}, false); err != nil {
				return stats, err
			}
		}
		return stats, nil
	}
	// Match the existing tree batch reader's minimum grouping size. Small final-K
	// lookups and overlay roots retain their direct point-read path.
	if len(ids) >= 64 && len(v.catalog.overlayRootIDs(locatorRootName)) == 0 {
		return v.visitGroupedDocumentRowRefsByID(locatorRootName, ids, visit, stats, scoring)
	}
	_ = decode
	var scratch []byte
	var seekScratch []byte
	for _, id := range ids {
		stats.RowLocatorLookups++
		ref, found, nextScratch, nextSeek, err := lookupColumnPrimaryRowLocatorAtCatalogRoot(v.snapshot, v.catalog, locatorRootName, id, scratch[:0], seekScratch[:0], scoring)
		scratch = nextScratch
		seekScratch = nextSeek
		if err != nil {
			return stats, fmt.Errorf("collections: primary row locator lookup for id %q: %w", string(id), err)
		}
		if !found {
			stats.RowLocatorMisses++
		}
		// Neither the borrowed ID nor the reusable locator value escapes through
		// the response. Internal visitors must consume the ref synchronously.
		if err := visit(id, ref, found); err != nil {
			return stats, err
		}
	}
	return stats, nil
}

// visitGroupedDocumentRowRefsByID bounds read-ahead to one 512-ID chunk. Storage
// callbacks may arrive out of order; only copied scalar coordinates survive them.
// Lookup/miss counters include resolved read-ahead, not unfinished tree traversal.
// Caller mapping work advances only during ordered delivery and stops at its
// first error. A storage error aborts delivery of the current chunk.
func (v *CollectionReadView) visitGroupedDocumentRowRefsByID(root string, ids [][]byte, visit func([]byte, DocumentRowRef, bool) error, stats DocumentMaterializationStats, scoring bool) (DocumentMaterializationStats, error) {
	decode := decodeColumnPrimaryRowLocatorBorrowedID
	if scoring {
		decode = decodeColumnScoringRowLocatorBorrowedID
	}
	type coordinates struct {
		generation, partID uint64
		rowIndex           int
		appliedCommandLSN  uint64
	}
	rootID := v.catalog.rootID(root)
	rangeChecked := false
	hasRanges := false
	refs := make([]coordinates, min(512, len(ids)))
	tombstones := make([]bool, len(refs))
	var seekScratch []byte
	for start := 0; start < len(ids); start += len(refs) {
		chunk := ids[start:min(start+len(refs), len(ids))]
		clear(refs)
		clear(tombstones)
		chunkMisses := 0
		var decodeErr error
		decodeErrIndex := len(chunk)
		err := collectionGetManyViewAtCatalogRoot(v.snapshot, v.catalog, root, chunk, func(i int, id, value []byte, found bool) error {
			stats.RowLocatorLookups++
			if !found {
				chunkMisses++
				return nil
			}
			if isColumnPrimaryRowLocatorTombstoneValue(value) || isColumnPrimaryRowLocatorRangeValue(value) {
				tombstones[i] = true
				stats.RowLocatorMisses++
				return nil
			}
			// Retain the earliest invalid input, not the first storage callback.
			// Nothing after it can be delivered; earlier callbacks may still fail.
			if i < decodeErrIndex {
				ref, err := decode(id, value)
				if err != nil {
					decodeErr, decodeErrIndex = err, i
				} else {
					refs[i] = coordinates{ref.Generation, ref.PartID, ref.RowIndex, ref.AppliedCommandLSN}
				}
			}
			// Delivery errors never enter the helper's ErrKeyNotFound handling.
			return nil
		})
		if err != nil {
			return stats, fmt.Errorf("collections: primary row locator batch lookup: %w", err)
		}
		if chunkMisses > 0 && !rangeChecked {
			var rangeErr error
			hasRanges, rangeErr = rootHasColumnPrimaryRowLocatorRanges(v.snapshot, []uint64{rootID})
			if rangeErr != nil {
				return stats, fmt.Errorf("collections: primary row locator range probe: %w", rangeErr)
			}
			rangeChecked = true
		}
		if chunkMisses > 0 && !hasRanges {
			stats.RowLocatorMisses += uint64(chunkMisses)
		}
		for i, id := range chunk {
			if i == decodeErrIndex {
				return stats, decodeErr
			}
			c := refs[i]
			found := c.generation != 0 // Valid locators always have a generation.
			var ref DocumentRowRef
			if found {
				ref = DocumentRowRef{DocumentID: id, Generation: c.generation, PartID: c.partID, RowIndex: c.rowIndex, AppliedCommandLSN: c.appliedCommandLSN}
			} else if hasRanges && !tombstones[i] {
				var rErr error
				ref, found, seekScratch, rErr = lookupColumnPrimaryRowLocatorRangeAtRoot(v.snapshot, rootID, id, seekScratch[:0])
				if rErr != nil {
					return stats, fmt.Errorf("collections: primary row locator range lookup for id %q: %w", string(id), rErr)
				}
				if !found {
					stats.RowLocatorMisses++
				}
			}
			if err := visit(id, ref, found); err != nil {
				return stats, err
			}
		}
	}
	return stats, nil
}

func (v *CollectionReadView) lookupDocumentRowRefsByID(ids [][]byte, opts DocumentFetchOptions) (DocumentRowRefLookupResponse, error) {
	if err := v.validateOpen(); err != nil {
		return DocumentRowRefLookupResponse{}, err
	}
	if len(ids) == 0 {
		return DocumentRowRefLookupResponse{}, nil
	}
	response := DocumentRowRefLookupResponse{
		Results: make([]DocumentRowRefLookupResult, len(ids)),
		Stats: DocumentMaterializationStats{
			DocumentsRequested: uint64(len(ids)),
		},
	}
	if !columnStoreCanReconstructDocument(v.catalog.meta) {
		response.Stats.RowRefUnsupported++
		return response, errors.New("collections: document row ref lookup requires typed-storage reconstruction support")
	}
	var idArena []byte
	for i, id := range ids {
		if len(id) == 0 {
			return response, fmt.Errorf("collections: document id at position %d cannot be empty", i)
		}
		idStart := len(idArena)
		idArena = append(idArena, id...)
		response.Results[i].ID = idArena[idStart:len(idArena):len(idArena)]
	}
	i := 0
	stats, err := v.visitDocumentRowRefsByID(ids, func(_ []byte, ref DocumentRowRef, found bool) error {
		if found {
			// Preserve the public API's two independently owned ID buffers.
			ref.DocumentID = append([]byte(nil), response.Results[i].ID...)
			response.Results[i].RowRef = ref
			response.Results[i].Found = true
		}
		i++
		return nil
	})
	response.Stats = stats
	return response, err
}

func (v *CollectionReadView) materializerColumnSnapshotView(cfg ColumnStoreConfig) (columnPhysicalScanSnapshotView, error) {
	if v == nil || v.collection == nil || v.catalog == nil || v.snapshot == nil {
		return columnPhysicalScanSnapshotView{}, errors.New("collections: nil collection read view")
	}
	if v.columnSnapshotView != nil {
		return *v.columnSnapshotView, nil
	}
	collectionName := v.catalog.meta.Name
	rootID := v.catalog.rootID(collectionColumnManifestRootName(collectionName))
	view, err := v.collection.prepareColumnPhysicalScanSnapshotViewAtSnapshotWithSidecars(v.snapshot, v.catalog, collectionName, rootID, cfg, true, columnManifestScanNoSidecars())
	if err != nil {
		return columnPhysicalScanSnapshotView{}, err
	}
	v.columnSnapshotView = &view
	return view, nil
}

func (v *CollectionReadView) ensureDocumentRowLocator(cfg ColumnStoreConfig, readIntegrity ColumnAssetReadIntegrity, stats *DocumentMaterializationStats) error {
	if v == nil {
		return errors.New("collections: nil collection read view")
	}
	if v.rowLocator != nil {
		return nil
	}
	if err := v.ensureAssetReadCaches(cfg, readIntegrity); err != nil {
		return err
	}
	view, err := v.materializerColumnSnapshotView(cfg)
	if err != nil {
		return err
	}
	projection := noColumnPhysicalScanProjection(view.Config)
	latest := make(map[string]documentRowLocatorCandidate, max(len(view.AssetRefs), 1))
	var rawScratch []byte
	buildStart := time.Now()
	if stats != nil {
		stats.RowLocatorBuilds++
	}
	for ordinal, assetRef := range view.AssetRefs {
		if assetRef.Ref.Kind != ColumnAssetKindTCS1PartImage {
			return fmt.Errorf("collections: document row locator unsupported asset kind %q", assetRef.Ref.Kind)
		}
		raw, err := v.rowAssetReadCache.read(assetRef.Ref, rawScratch)
		if err != nil {
			return fmt.Errorf("collections: document row locator read generation=%d part_id=%d: %w", assetRef.Ref.Generation, assetRef.Ref.PartID, err)
		}
		rawScratch = raw
		if stats != nil {
			stats.RowLocatorPhysicalBytes += int64(len(raw))
		}
		summary, err := scanColumnPhysicalAssetRowsWithManifestOperation(raw, assetRef.Ref, view.CollectionName, &view.Config, projection, assetRef.Reason, func(row columnPhysicalScanRowView) error {
			key := string(row.ID)
			candidate := documentRowLocatorCandidate{ref: documentRowRefFromScanRowView(row), ordinal: ordinal, deleted: row.Deleted}
			if existing, ok := latest[key]; !ok || documentRowLocatorCandidateNewer(candidate, existing) {
				latest[key] = candidate
			}
			return nil
		})
		if err != nil {
			return fmt.Errorf("collections: document row locator decode generation=%d part_id=%d: %w", assetRef.Ref.Generation, assetRef.Ref.PartID, err)
		}
		if stats != nil {
			stats.RowLocatorRowsScanned += uint64(summary.rows)
		}
	}
	locator := &documentRowLocator{byID: make(map[string]DocumentRowRef, len(latest))}
	for key, candidate := range latest {
		if candidate.deleted {
			continue
		}
		locator.byID[key] = candidate.ref
	}
	v.rowLocator = locator
	if stats != nil {
		stats.RowLocatorNanos += time.Since(buildStart).Nanoseconds()
	}
	return nil
}

func noColumnPhysicalScanProjection(cfg ColumnStoreConfig) columnPhysicalScanProjection {
	projection := columnPhysicalScanProjection{outputByColumn: make([]int, len(cfg.Columns))}
	for i := range projection.outputByColumn {
		projection.outputByColumn[i] = -1
	}
	return projection
}

// Scoring coordinates may name the immutable full row preserved by CRL2.
// Validate that link against this snapshot, then return document authority.
// Explicit public row-ref requests remain strict and do not follow that link.
func (v *CollectionReadView) resolveDocumentRowRefLatest(ref DocumentRowRef, stats *DocumentMaterializationStats, scoringRef bool) (DocumentRowRef, error) {
	if v == nil || v.catalog == nil || v.snapshot == nil {
		return DocumentRowRef{}, errors.New("collections: nil collection read view")
	}
	if stats != nil {
		stats.RowLocatorLookups++
	}
	locatorRootName := collectionColumnRowLocatorRootName(v.catalog.meta.Name)
	if v.catalog.rootID(locatorRootName) == 0 {
		return DocumentRowRef{}, fmt.Errorf("collections: primary row locator root is absent for collection %q", v.catalog.meta.Name)
	}
	latest, found, value, _, err := lookupColumnPrimaryRowLocatorAtCatalogRoot(v.snapshot, v.catalog, locatorRootName, ref.DocumentID, nil, nil, false)
	if err != nil {
		return DocumentRowRef{}, fmt.Errorf("collections: primary row locator validation for id %q: %w", string(ref.DocumentID), err)
	}
	if !found {
		if stats != nil {
			stats.RowLocatorMisses++
			stats.RowRefValidationFailures++
		}
		return DocumentRowRef{}, fmt.Errorf("collections: document row ref for id %q is not visible in primary root", string(ref.DocumentID))
	}
	expected := latest
	if scoringRef && len(value) == columnPrimaryRowLocatorValueSize+32 {
		// The complete CRL2 value was validated above.
		expected, err = decodeColumnRowCoordinates(ref.DocumentID, value[36:])
		if err != nil {
			return DocumentRowRef{}, err
		}
	}
	if err := validateDocumentRowRefMatchesRowRef(ref, expected); err != nil {
		if stats != nil {
			stats.RowRefValidationFailures++
		}
		return DocumentRowRef{}, err
	}
	return latest, nil
}

func (v *CollectionReadView) fetchDocumentPointRow(view columnPhysicalScanSnapshotView, ref DocumentRowRef, projection columnPhysicalScanProjection, scratch *columnPhysicalRowReaderScratch, stats *DocumentMaterializationStats) (columnPhysicalVisibleRow, error) {
	row, err := v.fetchDocumentPointRowUnresolved(view, ref, projection, scratch, stats)
	if err != nil || row.Preserved == nil {
		return row, err
	}
	var preservedScratch columnPhysicalRowReaderScratch
	full, err := v.fetchDocumentPointRowUnresolved(view, row.Preserved.ref(row.ID), projection, &preservedScratch, stats)
	if err != nil {
		return columnPhysicalVisibleRow{}, err
	}
	if full.Preserved != nil || full.Deleted {
		return columnPhysicalVisibleRow{}, errors.New("collections: metadata row must reference a live ordinary full row")
	}
	for colIdx, col := range view.Config.Columns {
		output := projection.outputByColumn[colIdx]
		if output >= 0 && !columnMetadataStoredColumn(col) {
			// Copy the value, not the payload. Both blocks remain pinned by this view.
			row.Values[output] = full.Values[output]
		}
	}
	return row, nil
}

func (v *CollectionReadView) fetchDocumentPointRowUnresolved(view columnPhysicalScanSnapshotView, ref DocumentRowRef, projection columnPhysicalScanProjection, scratch *columnPhysicalRowReaderScratch, stats *DocumentMaterializationStats) (columnPhysicalVisibleRow, error) {
	if stats != nil {
		stats.PointRowFetches++
	}
	assetRef, err := v.pointRowAssetRef(view, ref)
	if err != nil {
		return columnPhysicalVisibleRow{}, err
	}
	if row, handled, err := v.fetchRemotePointRowUnresolved(view, assetRef, ref, scratch, stats); err != nil {
		return columnPhysicalVisibleRow{}, err
	} else if handled {
		return row, nil
	}
	block, err := v.loadPointRowBlock(view, assetRef)
	if err != nil {
		return columnPhysicalVisibleRow{}, err
	}
	if ref.RowIndex < 0 || ref.RowIndex >= block.rowCount() {
		return columnPhysicalVisibleRow{}, fmt.Errorf("collections: document row ref for id %q row_index=%d outside physical rows=%d", string(ref.DocumentID), ref.RowIndex, block.rowCount())
	}
	reader := &columnPhysicalRowReader{view: view, projection: projection}
	row, err := reader.decodeRowFromBlock(block, ref.RowIndex, ref.RowIndex, scratch)
	if err != nil {
		return columnPhysicalVisibleRow{}, err
	}
	if stats != nil {
		stats.PointRowDecodes++
	}
	if err := validateDocumentRowRefMatchesPointRow(ref, row); err != nil {
		return columnPhysicalVisibleRow{}, err
	}
	return columnPhysicalVisibleRowFromReaderRow(row), nil
}

const remotePointRowHeaderPrefixBytes = 4096

func (v *CollectionReadView) fetchRemotePointRowUnresolved(
	view columnPhysicalScanSnapshotView,
	assetRef columnManifestAssetRefForScan,
	ref DocumentRowRef,
	scratch *columnPhysicalRowReaderScratch,
	stats *DocumentMaterializationStats,
) (columnPhysicalVisibleRow, bool, error) {
	if v == nil || v.rowAssetReadCache == nil {
		return columnPhysicalVisibleRow{}, false, nil
	}
	key := documentRowPartKey{Generation: assetRef.Ref.Generation, PartID: assetRef.Ref.PartID}
	if v.pointRowBlocks[key] != nil {
		return columnPhysicalVisibleRow{}, false, nil
	}
	if !v.rowAssetReadCache.isRemoteRef(assetRef.Ref) {
		return columnPhysicalVisibleRow{}, false, nil
	}
	var dictCache *typedColumnPointDictCache
	if v.collection != nil && !v.collection.nativeOperationLocalReads {
		dictCache = v.collection.ensureTypedColumnPointDictCache()
	}
	cacheKey, hasCacheKey := typedColumnPointDictKeyForRef(assetRef.Ref)
	var entry *remotePointRowHeaderEntry
	if hasCacheKey && dictCache != nil {
		entry = dictCache.lookupRemoteRowHeader(cacheKey)
	}
	var prefix []byte
	if entry == nil {
		prefixLen := int64(remotePointRowHeaderPrefixBytes)
		if assetRef.Ref.Length < prefixLen {
			prefixLen = assetRef.Ref.Length
		}
		if prefixLen <= 0 {
			return columnPhysicalVisibleRow{}, false, nil
		}
		var err error
		prefix, err = v.rowAssetReadCache.readRange(assetRef.Ref, 0, prefixLen)
		if err != nil {
			return columnPhysicalVisibleRow{}, true, fmt.Errorf("collections: document row point fetch read generation=%d part_id=%d: %w", assetRef.Ref.Generation, assetRef.Ref.PartID, err)
		}
		header, version, rowsOffset, err := parseColumnPhysicalAssetScanHeader(prefix, assetRef.Ref, view.CollectionName, &view.Config, assetRef.Reason)
		if err != nil {
			if prefixLen < assetRef.Ref.Length {
				// Header may exceed prefixLen (e.g., many row-asset columns); fall
				// back to full block load which will parse or fail closed.
				return columnPhysicalVisibleRow{}, false, nil
			}
			return columnPhysicalVisibleRow{}, true, fmt.Errorf("collections: document row point fetch header generation=%d part_id=%d: %w", assetRef.Ref.Generation, assetRef.Ref.PartID, err)
		}
		if !isColumnPhysicalAssetEncodedIDVersion(version) {
			return columnPhysicalVisibleRow{}, false, nil
		}
		if header.ColumnCount != 0 {
			return columnPhysicalVisibleRow{}, false, nil
		}
		if header.Operation != ColumnPublishOperationInsert && header.Operation != ColumnPublishOperationUpdate && header.Operation != ColumnPublishOperationDelete {
			return columnPhysicalVisibleRow{}, true, fmt.Errorf("collections: document row point fetch unsupported operation %q", header.Operation)
		}
		cur := manifestCursor{raw: prefix, pos: rowsOffset}
		rowEncoding := cur.string()
		if cur.err != nil {
			if prefixLen < assetRef.Ref.Length {
				return columnPhysicalVisibleRow{}, false, nil
			}
			return columnPhysicalVisibleRow{}, true, fmt.Errorf("collections: document row point fetch index generation=%d part_id=%d: %w", assetRef.Ref.Generation, assetRef.Ref.PartID, cur.err)
		}
		if err := validateColumnPhysicalAssetEncodedIDVersionEncoding(version, rowEncoding); err != nil {
			return columnPhysicalVisibleRow{}, true, fmt.Errorf("collections: document row point fetch %w", err)
		}
		built := &remotePointRowHeaderEntry{
			version:     version,
			header:      cloneColumnPhysicalAssetScanHeader(header),
			rowEncoding: rowEncoding,
		}
		switch rowEncoding {
		case columnPhysicalAssetRowEncodingFixedID:
			idWidth64 := cur.u64()
			if cur.err != nil {
				if prefixLen < assetRef.Ref.Length {
					return columnPhysicalVisibleRow{}, false, nil
				}
				return columnPhysicalVisibleRow{}, true, fmt.Errorf("collections: document row point fetch index generation=%d part_id=%d: %w", assetRef.Ref.Generation, assetRef.Ref.PartID, cur.err)
			}
			if idWidth64 == 0 || idWidth64 > uint64(maxCollectionInt) {
				return columnPhysicalVisibleRow{}, true, fmt.Errorf("collections: document row point fetch fixed id width=%d invalid", idWidth64)
			}
			fixedStart := cur.pos
			if header.RowCount > 0 && idWidth64 > uint64(maxCollectionInt)/uint64(header.RowCount) {
				return columnPhysicalVisibleRow{}, true, errors.New("collections: short column physical asset fixed row id block")
			}
			needBytes := int64(header.RowCount) * int64(idWidth64)
			if int64(fixedStart)+needBytes != assetRef.Ref.Length {
				return columnPhysicalVisibleRow{}, true, errors.New("collections: column physical asset fixed row id block length mismatch")
			}
			built.fixedIDStart = fixedStart
			built.fixedIDWidth = int(idWidth64)
		case columnPhysicalAssetRowEncodingDenseIDRange:
			baseID := cur.u64()
			if cur.err != nil {
				if prefixLen < assetRef.Ref.Length {
					return columnPhysicalVisibleRow{}, false, nil
				}
				return columnPhysicalVisibleRow{}, true, fmt.Errorf("collections: document row point fetch index generation=%d part_id=%d: %w", assetRef.Ref.Generation, assetRef.Ref.PartID, cur.err)
			}
			if header.RowCount > 0 && baseID > ^uint64(0)-uint64(header.RowCount-1) {
				return columnPhysicalVisibleRow{}, true, errors.New("collections: column physical asset dense id range overflows uint64")
			}
			if int64(cur.pos) != assetRef.Ref.Length {
				return columnPhysicalVisibleRow{}, true, errors.New("collections: trailing bytes in column physical asset")
			}
			built.fixedIDWidth = 8
			built.denseIDBase = baseID
		case columnPhysicalAssetRowEncodingFixedIDBlocksZSTD:
			dirStart := cur.pos
			meta, truncatedPrefix, err := parseColumnPhysicalAssetFixedIDBlocksMeta(&cur, header.RowCount, assetRef.Ref.Length)
			if err != nil {
				if truncatedPrefix && prefixLen < assetRef.Ref.Length {
					if meta.PayloadStart > int(prefixLen) && int64(meta.PayloadStart) <= assetRef.Ref.Length && meta.PayloadStart <= remotePointRowHeaderMaxDirectoryBytes {
						prefix, err = v.rowAssetReadCache.readRange(assetRef.Ref, 0, int64(meta.PayloadStart))
						if err != nil {
							return columnPhysicalVisibleRow{}, true, fmt.Errorf("collections: document row point fetch directory read generation=%d part_id=%d: %w", assetRef.Ref.Generation, assetRef.Ref.PartID, err)
						}
						dirCur := manifestCursor{raw: prefix, pos: dirStart}
						meta, _, err = parseColumnPhysicalAssetFixedIDBlocksMeta(&dirCur, header.RowCount, assetRef.Ref.Length)
						if err != nil {
							return columnPhysicalVisibleRow{}, true, fmt.Errorf("collections: document row point fetch index generation=%d part_id=%d: %w", assetRef.Ref.Generation, assetRef.Ref.PartID, err)
						}
					} else {
						return columnPhysicalVisibleRow{}, false, nil
					}
				} else {
					return columnPhysicalVisibleRow{}, true, fmt.Errorf("collections: document row point fetch index generation=%d part_id=%d: %w", assetRef.Ref.Generation, assetRef.Ref.PartID, err)
				}
			}
			built.fixedIDWidth = meta.IDWidth
			built.fixedIDBlocks = meta
		default:
			return columnPhysicalVisibleRow{}, false, nil
		}
		entry = built
		if hasCacheKey && dictCache != nil {
			dictCache.storeRemoteRowHeader(cacheKey, built)
		}
	} else {
		if err := validateColumnPhysicalAssetScanHeader(entry.header, assetRef.Ref, view.CollectionName, &view.Config); err != nil {
			return columnPhysicalVisibleRow{}, true, fmt.Errorf("collections: document row point fetch header generation=%d part_id=%d: %w", assetRef.Ref.Generation, assetRef.Ref.PartID, err)
		}
		if assetRef.Reason != "" && entry.header.Operation != assetRef.Reason {
			return columnPhysicalVisibleRow{}, true, fmt.Errorf("collections: document row point fetch operation=%q want %q", entry.header.Operation, assetRef.Reason)
		}
		if entry.header.ColumnCount != len(view.Config.Columns) {
			return columnPhysicalVisibleRow{}, true, fmt.Errorf("collections: document row point fetch column_count=%d want %d", entry.header.ColumnCount, len(view.Config.Columns))
		}
	}

	if ref.RowIndex < 0 || ref.RowIndex >= entry.header.RowCount {
		return columnPhysicalVisibleRow{}, true, fmt.Errorf("collections: document row ref for id %q row_index=%d outside physical rows=%d", string(ref.DocumentID), ref.RowIndex, entry.header.RowCount)
	}
	scratch.Values = scratch.Values[:0]
	scratch.Float32Values = scratch.Float32Values[:0]
	scratch.Uint32Values = scratch.Uint32Values[:0]

	var idBytes []byte
	switch entry.rowEncoding {
	case columnPhysicalAssetRowEncodingDenseIDRange:
		if entry.denseIDBase > ^uint64(0)-uint64(ref.RowIndex) {
			return columnPhysicalVisibleRow{}, true, fmt.Errorf("collections: column physical asset dense row[%d] outside row_count=%d", ref.RowIndex, entry.header.RowCount)
		}
		if cap(scratch.Bytes) < 8 {
			scratch.Bytes = make([]byte, 8)
		} else {
			scratch.Bytes = scratch.Bytes[:8]
		}
		binary.BigEndian.PutUint64(scratch.Bytes, entry.denseIDBase+uint64(ref.RowIndex))
		idBytes = scratch.Bytes
	case columnPhysicalAssetRowEncodingFixedID:
		idOff := int64(entry.fixedIDStart) + int64(ref.RowIndex)*int64(entry.fixedIDWidth)
		idEnd := idOff + int64(entry.fixedIDWidth)
		if idOff < int64(entry.fixedIDStart) || idEnd > assetRef.Ref.Length {
			return columnPhysicalVisibleRow{}, true, fmt.Errorf("collections: column physical asset fixed row[%d] offset range [%d,%d) outside len=%d", ref.RowIndex, idOff, idEnd, assetRef.Ref.Length)
		}
		if len(prefix) > 0 && idEnd <= int64(len(prefix)) {
			idBytes = prefix[idOff:idEnd]
		} else {
			var err error
			idBytes, err = v.rowAssetReadCache.readRange(assetRef.Ref, idOff, int64(entry.fixedIDWidth))
			if err != nil {
				return columnPhysicalVisibleRow{}, true, fmt.Errorf("collections: document row point fetch id read generation=%d part_id=%d: %w", assetRef.Ref.Generation, assetRef.Ref.PartID, err)
			}
		}
		scratch.Bytes = scratch.Bytes[:0]
	case columnPhysicalAssetRowEncodingFixedIDBlocksZSTD:
		meta := entry.fixedIDBlocks
		if meta.BlockRows <= 0 || meta.IDWidth <= 0 {
			return columnPhysicalVisibleRow{}, true, errors.New("collections: column physical asset fixed id blocks metadata invalid")
		}
		blockIdx := ref.RowIndex / meta.BlockRows
		inBlock := ref.RowIndex % meta.BlockRows
		startOff, endOff, _, blkRows, expectedBytes, err := meta.blockRange(blockIdx)
		if err != nil {
			return columnPhysicalVisibleRow{}, true, fmt.Errorf("collections: document row point fetch block generation=%d part_id=%d: %w", assetRef.Ref.Generation, assetRef.Ref.PartID, err)
		}
		if inBlock < 0 || inBlock >= blkRows {
			return columnPhysicalVisibleRow{}, true, fmt.Errorf("collections: document row point fetch row[%d] outside block[%d] rows=%d", ref.RowIndex, blockIdx, blkRows)
		}
		compOff := int64(meta.PayloadStart) + startOff
		compLen := endOff - startOff
		compEnd := compOff + compLen
		if compOff < int64(meta.PayloadStart) || compLen <= 0 || compEnd > assetRef.Ref.Length {
			return columnPhysicalVisibleRow{}, true, fmt.Errorf("collections: column physical asset fixed id block[%d] range [%d,%d) outside len=%d", blockIdx, compOff, compEnd, assetRef.Ref.Length)
		}
		cacheKey := columnPhysicalFixedIDBlockCacheKey{
			generation:        entry.header.Generation,
			partID:            entry.header.PartID,
			appliedCommandLSN: entry.header.AppliedCommandLSN,
			schemaHash:        entry.header.SchemaHash,
			operation:         entry.header.Operation,
			fileID:            assetRef.Ref.FileID,
			refOffset:         assetRef.Ref.Offset,
			refLength:         assetRef.Ref.Length,
			refChecksum:       assetRef.Ref.Checksum,
			blockIdx:          blockIdx,
			compStart:         compOff,
			compLen:           compLen,
		}
		decoded, hit := scratch.fixedIDBlockCache.lookup(cacheKey, expectedBytes)
		if !hit {
			var compBytes []byte
			if len(prefix) > 0 && compEnd <= int64(len(prefix)) {
				compBytes = prefix[compOff:compEnd]
			} else {
				compBytes, err = v.rowAssetReadCache.readRange(assetRef.Ref, compOff, compLen)
				if err != nil {
					return columnPhysicalVisibleRow{}, true, fmt.Errorf("collections: document row point fetch block read generation=%d part_id=%d: %w", assetRef.Ref.Generation, assetRef.Ref.PartID, err)
				}
			}
			decoded, err = scratch.fixedIDBlockCache.decode(cacheKey, compBytes, expectedBytes)
			if err != nil {
				return columnPhysicalVisibleRow{}, true, fmt.Errorf("collections: document row point fetch block decode generation=%d part_id=%d block=%d: %w", assetRef.Ref.Generation, assetRef.Ref.PartID, blockIdx, err)
			}
		}
		idStart := inBlock * meta.IDWidth
		idBytes = decoded[idStart : idStart+meta.IDWidth : idStart+meta.IDWidth]
	default:
		return columnPhysicalVisibleRow{}, false, nil
	}

	row := columnPhysicalRowReaderRow{
		Generation:        entry.header.Generation,
		PartID:            entry.header.PartID,
		AppliedCommandLSN: entry.header.AppliedCommandLSN,
		Operation:         entry.header.Operation,
		Ordinal:           ref.RowIndex,
		RowIndex:          ref.RowIndex,
		ID:                idBytes,
		Values:            scratch.Values,
		Deleted:           entry.header.Operation == ColumnPublishOperationDelete,
	}
	if stats != nil {
		stats.PointRowDecodes++
	}
	if err := validateDocumentRowRefMatchesPointRow(ref, row); err != nil {
		return columnPhysicalVisibleRow{}, true, err
	}
	return columnPhysicalVisibleRowFromReaderRow(row), true, nil
}

func (v *CollectionReadView) pointRowAssetRef(view columnPhysicalScanSnapshotView, ref DocumentRowRef) (columnManifestAssetRefForScan, error) {
	key := documentRowPartKey{Generation: ref.Generation, PartID: ref.PartID}
	var assetRef columnManifestAssetRefForScan
	var ok bool
	if v.preparedMaterializer != nil {
		assetRef, ok = materializerPartRef(v.preparedMaterializer.AssetRefs, ref.Generation, ref.PartID)
	} else if v.orderedPointRowRefs {
		// Manifest keys are ordered by generation/part. Validate the entire
		// immutable snapshot once, including unrelated entries, before using
		// binary search for any row. Derived-cache resets invalidate this mark.
		if v.columnSnapshotView == nil || v.validatedPointRowRefs != v.columnSnapshotView {
			if err := validateOrderedDocumentPartRefs(view.AssetRefs); err != nil {
				return columnManifestAssetRefForScan{}, err
			}
			v.validatedPointRowRefs = v.columnSnapshotView
		}
		assetRef, ok = materializerPartRef(view.AssetRefs, ref.Generation, ref.PartID)
	} else {
		if v.pointRowRefs == nil {
			v.pointRowRefs = make(map[documentRowPartKey]columnManifestAssetRefForScan, len(view.AssetRefs))
			for _, assetRef := range view.AssetRefs {
				if assetRef.Ref.Kind != ColumnAssetKindTCS1PartImage {
					return columnManifestAssetRefForScan{}, fmt.Errorf("collections: document row ref unsupported asset kind %q", assetRef.Ref.Kind)
				}
				key := documentRowPartKey{Generation: assetRef.Ref.Generation, PartID: assetRef.Ref.PartID}
				if _, exists := v.pointRowRefs[key]; exists {
					return columnManifestAssetRefForScan{}, fmt.Errorf("collections: duplicate document row ref asset generation=%d part_id=%d", key.Generation, key.PartID)
				}
				v.pointRowRefs[key] = assetRef
			}
		}
		assetRef, ok = v.pointRowRefs[key]
	}
	if !ok {
		return columnManifestAssetRefForScan{}, fmt.Errorf("collections: document row ref for id %q generation=%d part_id=%d is not present in snapshot", string(ref.DocumentID), ref.Generation, ref.PartID)
	}
	return assetRef, nil
}

func validateOrderedDocumentPartRefs(refs []columnManifestAssetRefForScan) error {
	for i, candidate := range refs {
		if candidate.Ref.Kind != ColumnAssetKindTCS1PartImage {
			return fmt.Errorf("collections: document row ref unsupported asset kind %q", candidate.Ref.Kind)
		}
		if i > 0 {
			order := compareMaterializerPartRefs(refs[i-1], candidate)
			if order == 0 {
				return fmt.Errorf("collections: duplicate document row ref asset generation=%d part_id=%d", candidate.Ref.Generation, candidate.Ref.PartID)
			}
			if order > 0 {
				return errors.New("collections: document row ref assets are not ordered by generation/part")
			}
		}
	}
	return nil
}

func compareMaterializerPartRefs(a, b columnManifestAssetRefForScan) int {
	if order := cmp.Compare(a.Ref.Generation, b.Ref.Generation); order != 0 {
		return order
	}
	return cmp.Compare(a.Ref.PartID, b.Ref.PartID)
}

// Publication validates strict generation/part ordering once. Readers borrow
// the owned sorted refs and keep only decoded payloads in their request cache.
func materializerPartRef(refs []columnManifestAssetRefForScan, generation, partID uint64) (columnManifestAssetRefForScan, bool) {
	i, found := slices.BinarySearchFunc(refs, columnManifestAssetRefForScan{Ref: ColumnAssetRef{Generation: generation, PartID: partID}}, compareMaterializerPartRefs)
	if !found {
		return columnManifestAssetRefForScan{}, false
	}
	return refs[i], true
}

func (v *CollectionReadView) loadPointRowBlock(view columnPhysicalScanSnapshotView, assetRef columnManifestAssetRefForScan) (*columnPhysicalRowReaderBlock, error) {
	key := documentRowPartKey{Generation: assetRef.Ref.Generation, PartID: assetRef.Ref.PartID}
	if block := v.pointRowBlocks[key]; block != nil {
		return block, nil
	}
	if v.rowAssetReadCache == nil {
		return nil, errors.New("collections: document row point fetch requires row asset read cache")
	}
	raw, err := v.rowAssetReadCache.read(assetRef.Ref, nil)
	if err != nil {
		return nil, fmt.Errorf("collections: document row point fetch read generation=%d part_id=%d: %w", assetRef.Ref.Generation, assetRef.Ref.PartID, err)
	}
	if !v.rowAssetReadCache.lastView {
		raw = bytes.Clone(raw)
	}
	header, version, rowsOffset, err := parseColumnPhysicalAssetScanHeader(raw, assetRef.Ref, view.CollectionName, &view.Config, assetRef.Reason)
	if err != nil {
		return nil, fmt.Errorf("collections: document row point fetch header generation=%d part_id=%d: %w", assetRef.Ref.Generation, assetRef.Ref.PartID, err)
	}
	header = cloneColumnPhysicalAssetScanHeader(header)
	rowIndex, err := v.rowAssetReadCache.indexRows(raw, assetRef.Ref, version, rowsOffset, header, &view.Config)
	if err != nil {
		return nil, fmt.Errorf("collections: document row point fetch index generation=%d part_id=%d: %w", assetRef.Ref.Generation, assetRef.Ref.PartID, err)
	}
	block := &columnPhysicalRowReaderBlock{
		assetOrdinal:  -1,
		raw:           raw,
		version:       version,
		header:        header,
		rowOffsets:    rowIndex.offsets,
		rowEncoding:   rowIndex.rowEncoding,
		fixedIDStart:  rowIndex.fixedIDStart,
		fixedIDWidth:  rowIndex.fixedIDWidth,
		denseIDBase:   rowIndex.denseIDBase,
		fixedIDBlocks: rowIndex.fixedIDBlocks,
		refFileID:     assetRef.Ref.FileID,
		refOffset:     assetRef.Ref.Offset,
		refLength:     assetRef.Ref.Length,
		refChecksum:   assetRef.Ref.Checksum,
		residentBytes: int64(len(raw)) + int64(len(rowIndex.fixedIDBlocks.BlockEndOffsets))*8,
	}
	if v.pointRowBlocks == nil {
		v.pointRowBlocks = make(map[documentRowPartKey]*columnPhysicalRowReaderBlock)
	}
	// A mapped raw slice may belong to the serving pool. This cache is nested
	// under the read view: clearDerivedRowFetchCaches and the request's logical
	// handles close before typedGraphOwner.Close releases the holder/pool.
	// Retain no borrowed reader object here.
	v.pointRowBlocks[key] = block
	return block, nil
}

func (v *CollectionReadView) pointRowScanProjection(view columnPhysicalScanSnapshotView, projected []string) (columnPhysicalScanProjection, error) {
	if projected != nil {
		return newColumnPhysicalScanProjection(view.Config, projected)
	}
	if v.pointRowProjection != nil {
		return *v.pointRowProjection, nil
	}
	projection, err := newColumnPhysicalScanProjection(view.Config, nil)
	if err != nil {
		return columnPhysicalScanProjection{}, err
	}
	v.pointRowProjection = &projection
	return projection, nil
}

// FetchDocumentsByRowRef materializes full documents for row refs in input
// order. Supported typed-row refs are point-fetched by generation/part/row_index
// and validated against the decoded physical row before reconstruction. Row-ref
// fetches are strict: a missing primary-root document, stale ref, or physical
// mismatch fails the request instead of silently returning a partial batch.
func (v *CollectionReadView) FetchDocumentsByRowRef(refs []DocumentRowRef, opts DocumentFetchOptions) (DocumentFetchResponse, error) {
	if v.rlsPostOpenUnauthenticated() {
		return DocumentFetchResponse{}, ErrRLSMissingPrincipal
	}
	if v != nil && v.rlsEnforce {
		return DocumentFetchResponse{}, ErrRLSDenied
	}
	endForegroundRead := v.beginForegroundRead()
	defer endForegroundRead()
	start := time.Now()
	response, err := v.fetchDocumentsByRowRef(refs, opts, documentRowRefStrict)
	response.Stats.FetchNanos = time.Since(start).Nanoseconds()
	return response, err
}

// fetchDocumentsByResolvedRowRef is reserved for refs obtained from this read
// view's persistent locator root. The lookup and fetch share one immutable
// snapshot, so repeating latest-locator validation would be redundant. Primary
// visibility and physical-row coordinate validation still fail closed below.
func (v *CollectionReadView) fetchDocumentsByResolvedRowRef(refs []DocumentRowRef, opts DocumentFetchOptions) (DocumentFetchResponse, error) {
	return v.fetchDocumentsByRowRef(refs, opts, documentRowRefResolved)
}

// Only internal graph results carry scoring refs. The shared fetch loop checks
// each ref against the captured locator once, just as strict row-ref fetch does.
func (v *CollectionReadView) fetchDocumentsByScoringRowRef(refs []DocumentRowRef, opts DocumentFetchOptions) (DocumentFetchResponse, error) {
	start := time.Now()
	response, err := v.fetchDocumentsByRowRef(refs, opts, documentRowRefScoring)
	response.Stats.FetchNanos = time.Since(start).Nanoseconds()
	return response, err
}

type documentRowRefAuthority uint8

const (
	documentRowRefStrict documentRowRefAuthority = iota
	documentRowRefResolved
	documentRowRefScoring
)

func (v *CollectionReadView) fetchDocumentsByRowRef(refs []DocumentRowRef, opts DocumentFetchOptions, authority documentRowRefAuthority) (out DocumentFetchResponse, err error) {
	workstats.Output.Materialization.Attempts.Add(1)
	defer func() {
		w := documentMaterializationWork(out.Stats)
		w.Requested = uint64(len(refs))
		workstats.Output.Materialization.Add(w)
		workstats.Output.Materialization.Finish(err == nil)
	}()
	if err := documentFetchContextErr(opts.Context); err != nil {
		return DocumentFetchResponse{}, err
	}
	if err := v.validateOpen(); err != nil {
		return DocumentFetchResponse{}, err
	}
	if len(refs) == 0 {
		return DocumentFetchResponse{}, nil
	}
	projection, err := normalizeDocumentFetchProjection(v.catalog.meta, opts)
	if err != nil {
		return DocumentFetchResponse{}, err
	}
	if !columnStoreCanReconstructDocument(v.catalog.meta) {
		response := DocumentFetchResponse{Stats: DocumentMaterializationStats{DocumentsRequested: uint64(len(refs)), RowRefUnsupported: 1}}
		return response, errors.New("collections: document row ref materialization requires typed-storage reconstruction support")
	}
	ids := make([][]byte, len(refs))
	for i := range refs {
		if err := validateDocumentRowRefForPointFetch(i, refs[i]); err != nil {
			return DocumentFetchResponse{}, err
		}
		ids[i] = refs[i].DocumentID
	}
	response, retained, foundCount, err := v.fetchRetainedPayloadsByID(ids, opts.Context)
	if err != nil {
		return response, err
	}
	if foundCount != len(refs) {
		for i := range response.Results {
			if !response.Results[i].Found {
				response.Stats.RowRefValidationFailures++
				return response, fmt.Errorf("collections: document row ref for id %q is not visible in primary root", string(response.Results[i].ID))
			}
		}
	}
	return v.fetchColumnStoreDocumentsByRowRef(response, refs, retained, opts, projection, authority)
}

func (v *CollectionReadView) fetchDocumentsByID(ids [][]byte, expected []*DocumentRowRef, opts DocumentFetchOptions) (out DocumentFetchResponse, err error) {
	workstats.Output.Materialization.Attempts.Add(1)
	defer func() {
		w := documentMaterializationWork(out.Stats)
		w.Requested = uint64(len(ids))
		workstats.Output.Materialization.Add(w)
		workstats.Output.Materialization.Finish(err == nil)
	}()
	if err := documentFetchContextErr(opts.Context); err != nil {
		return DocumentFetchResponse{}, err
	}
	if err := v.validateOpen(); err != nil {
		return DocumentFetchResponse{}, err
	}
	if expected != nil && len(expected) != len(ids) {
		return DocumentFetchResponse{}, errors.New("collections: document row ref count does not match ids")
	}
	if len(ids) == 0 {
		return DocumentFetchResponse{}, nil
	}
	projection, err := normalizeDocumentFetchProjection(v.catalog.meta, opts)
	if err != nil {
		return DocumentFetchResponse{}, err
	}
	response, retained, foundCount, err := v.fetchRetainedPayloadsByID(ids, opts.Context)
	if err != nil {
		return response, err
	}
	if foundCount == 0 {
		return response, nil
	}
	if expected != nil && !columnStoreCanReconstructDocument(v.catalog.meta) {
		return response, errors.New("collections: document row ref materialization requires typed-storage reconstruction support")
	}
	if !columnStoreCanReconstructDocument(v.catalog.meta) {
		isTemplateV1 := normalizedDocumentFormat(v.catalog.meta.Options.DocumentFormat) == DocumentFormatTemplateV1
		var templateResolver templateV1Resolver
		if isTemplateV1 && projection.active() {
			templateResolver = &templateV1SnapshotResolver{
				snap:   v.snapshot,
				rootID: v.catalog.rootID(collectionTemplateRootName(v.catalog.meta.Name)),
				byID:   make(map[uint64]*templateV1Template),
				byHash: make(map[[32]byte]*templateV1Template),
			}
		}
		var documentArena []byte
		for i := range response.Results {
			if err := documentFetchContextErr(opts.Context); err != nil {
				return response, err
			}
			if !response.Results[i].Found {
				continue
			}
			document := retained[i]
			if projection.active() {
				var err error
				if isTemplateV1 {
					document, err = projectTemplateV1StoredDocumentJSON(retained[i], templateResolver, projection, &response.Stats)
				} else {
					document, err = projectJSONDocument(retained[i], projection, &response.Stats)
				}
				if err != nil {
					return response, err
				}
				documentArena = appendDocumentFetchOwnedBytes(documentArena, document, &response.Results[i])
			} else if len(document) == 0 {
				response.Results[i].Document = []byte{}
			} else {
				response.Results[i].Document = document[:len(document):len(document)]
			}
			response.Stats.DocumentsFetched++
			response.Stats.DocumentBytes += uint64(len(response.Results[i].Document))
			response.Stats.OutputBytes += uint64(len(response.Results[i].Document))
		}
		return response, nil
	}
	return v.fetchColumnStoreDocumentsByID(response, ids, retained, expected, opts, projection)
}

func (v *CollectionReadView) fetchRetainedPayloadsByID(ids [][]byte, ctx context.Context) (DocumentFetchResponse, [][]byte, int, error) {
	if err := documentFetchContextErr(ctx); err != nil {
		return DocumentFetchResponse{}, nil, 0, err
	}
	response := DocumentFetchResponse{
		Results: make([]DocumentFetchResult, len(ids)),
		Stats: DocumentMaterializationStats{
			DocumentsRequested: uint64(len(ids)),
		},
	}
	var idArena []byte
	retained := make([][]byte, len(ids))
	for i, id := range ids {
		if len(id) == 0 {
			return response, retained, 0, fmt.Errorf("collections: document id at position %d cannot be empty", i)
		}
		idStart := len(idArena)
		idArena = append(idArena, id...)
		response.Results[i].ID = idArena[idStart:len(idArena):len(idArena)]
	}

	foundCount := 0
	var retainedArena []byte
	var cfg ColumnStoreConfig
	resolveRetained := false
	if v.catalog != nil && v.catalog.meta.Options.ColumnStore != nil {
		cfg = v.catalog.meta.Options.ColumnStore.copy()
		resolveRetained = columnStoreRetainedPayloadUsesSemanticStreamV1(&cfg)
	}
	err := collectionGetManyViewAtCatalogRoot(v.snapshot, v.catalog, collectionPrimaryRootName(v.catalog.meta.Name), ids, func(i int, _ []byte, value []byte, found bool) error {
		if err := documentFetchContextErr(ctx); err != nil {
			return err
		}
		if i < 0 || i >= len(ids) {
			return fmt.Errorf("collections: GetManyView callback index %d outside %d ids", i, len(ids))
		}
		if !found {
			response.Stats.DocumentsMissing++
			return nil
		}
		response.Results[i].Found = true
		if resolveRetained {
			resolved, err := resolveColumnRetainedPayloadAtSnapshot(v.snapshot, v.catalog, cfg, value)
			if err != nil {
				return err
			}
			value = resolved
		}
		if len(value) == 0 {
			retained[i] = []byte{}
		} else {
			start := len(retainedArena)
			retainedArena = append(retainedArena, value...)
			retained[i] = retainedArena[start:len(retainedArena):len(retainedArena)]
		}
		foundCount++
		response.Stats.RetainedPayloadFetches++
		response.Stats.RetainedPayloadBytes += uint64(len(value))
		return nil
	})
	if err != nil {
		return response, retained, foundCount, err
	}
	return response, retained, foundCount, nil
}

func documentFetchContextErr(ctx context.Context) error {
	if ctx == nil {
		return nil
	}
	return ctx.Err()
}

func (v *CollectionReadView) fetchColumnStoreDocumentsByRowRef(response DocumentFetchResponse, refs []DocumentRowRef, retained [][]byte, opts DocumentFetchOptions, projection *documentProjection, authority documentRowRefAuthority) (out DocumentFetchResponse, err error) {
	out = response
	cfg := v.catalog.meta.Options.ColumnStore.copy()
	readIntegrity := opts.ColumnAssetReadIntegrity
	if readIntegrity == "" {
		readIntegrity = ColumnAssetReadIntegrityVerify
	}
	if err := v.ensureAssetReadCaches(cfg, readIntegrity); err != nil {
		return out, err
	}
	assetCountersBefore := v.assetCounters()
	defer func() {
		addDocumentMaterializerAssetCounterDeltas(&out.Stats, assetCountersBefore, v.assetCounters())
	}()
	view, err := v.materializerColumnSnapshotView(cfg)
	if err != nil {
		return out, err
	}
	selectedColumns := documentProjectionSelectedColumns(cfg, projection)
	rowProjection := documentProjectionRowAssetColumns(cfg, selectedColumns)
	typedProjection := documentProjectionTypedColumnPartSelection(cfg, selectedColumns)
	pointProjection, err := v.pointRowScanProjection(view, rowProjection)
	if err != nil {
		return out, err
	}
	typedColumnCache := v.typedColumnReconstructionCacheForConfig(cfg)
	if v.singleRowPointRead && len(out.Results) == 1 && typedColumnCache != nil {
		prevPointOnly := typedColumnCache.PointOnly
		typedColumnCache.PointOnly = true
		defer func() {
			typedColumnCache.PointOnly = prevPointOnly
		}()
	}
	manifestRootID := v.catalog.rootID(collectionColumnManifestRootName(v.catalog.meta.Name))
	typedScratch := make([]columnDeclaredValue, 0, len(columnStoreTypedColumnPartFields(cfg)))
	mergeScratch := make([]columnDeclaredValue, 0, len(cfg.Columns))
	retainedTemplateResolver := columnRetainedPayloadTemplateResolver(v.snapshot, v.catalog)
	var rowScratch columnPhysicalRowReaderScratch
	var documentArena []byte
	for i := range out.Results {
		if err := documentFetchContextErr(opts.Context); err != nil {
			return out, err
		}
		if !out.Results[i].Found {
			// ID fetch preserves missing entries. Explicit row-ref callers already
			// require every primary row to exist before entering this shared loop.
			continue
		}
		ref := refs[i]
		if authority != documentRowRefResolved {
			ref, err = v.resolveDocumentRowRefLatest(ref, &out.Stats, authority == documentRowRefScoring)
			if err != nil {
				return out, err
			}
		}
		row, err := v.fetchDocumentPointRow(view, ref, pointProjection, &rowScratch, &out.Stats)
		if err != nil {
			out.Stats.RowRefValidationFailures++
			return out, err
		}
		rowRef := documentRowRefCoordinatesFromVisibleRow(row)
		rowRef.DocumentID = out.Results[i].ID
		out.Results[i].RowRef = rowRef

		beforeCacheHits, beforeCacheMisses, beforePartLoads, beforePartDecodes := typedColumnCacheCounters(typedColumnCache)
		typedStart := time.Now()
		typedValues, err := v.collection.typedColumnPartValuesForVisibleRowAtSnapshotIntoWithCacheProjected(v.snapshot, manifestRootID, cfg, row, typedColumnCache, typedScratch, typedProjection)
		typedElapsed := time.Since(typedStart)
		if err != nil {
			return out, err
		}
		if documentProjectionHasSelectedTypedColumn(typedProjection) && (len(typedValues.Values) > 0 || columnStoreHasTypedColumnPartOwners(cfg)) {
			out.Stats.TypedColumnRows++
		}
		afterCacheHits, afterCacheMisses, afterPartLoads, afterPartDecodes := typedColumnCacheCounters(typedColumnCache)
		out.Stats.TypedColumnCacheHits += deltaUint64(beforeCacheHits, afterCacheHits)
		out.Stats.TypedColumnCacheMisses += deltaUint64(beforeCacheMisses, afterCacheMisses)
		out.Stats.TypedColumnPartLoads += deltaUint64(beforePartLoads, afterPartLoads)
		out.Stats.TypedColumnPartDecodes += deltaUint64(beforePartDecodes, afterPartDecodes)
		out.Stats.TypedColumnNanos += typedElapsed.Nanoseconds()

		reconstructStart := time.Now()
		fullValues, err := mergeColumnReconstructionValuesProjectedInto(cfg, row.Values, typedValues.Values, selectedColumns, mergeScratch)
		if err != nil {
			return out, err
		}
		var document []byte
		if v.singleRowRetainedObj != nil && len(out.Results) == 1 && cfg.Reconstruction == ColumnReconstructionRetainedPayloadAndColumns {
			documentArena, document, err = reconstructColumnJSONDocumentFromObjectProjectedInto(documentArena, len(documentArena), cfg, v.singleRowRetainedObj, fullValues, projection, &out.Stats)
		} else {
			documentArena, document, err = reconstructColumnDocumentFromVisibleRowValuesProjectedIntoWithResolver(documentArena, cfg, retained[i], row, fullValues, projection, &out.Stats, retainedTemplateResolver)
		}
		if err != nil {
			return out, err
		}
		out.Stats.JSONReconstructionNanos += time.Since(reconstructStart).Nanoseconds()
		out.Stats.JSONReconstructionRows++
		out.Results[i].Document = document
		out.Stats.DocumentsFetched++
		out.Stats.DocumentBytes += uint64(len(out.Results[i].Document))
		out.Stats.OutputBytes += uint64(len(out.Results[i].Document))
	}
	return out, nil
}

func (v *CollectionReadView) fetchColumnStoreDocumentsByID(response DocumentFetchResponse, ids [][]byte, retained [][]byte, expected []*DocumentRowRef, opts DocumentFetchOptions, projection *documentProjection) (DocumentFetchResponse, error) {
	// The primary payloads are already fetched and owned by response. Resolve
	// only final requested IDs on this same pin; do not rebuild visibility arenas.
	refs := make([]DocumentRowRef, len(ids))
	position := 0
	stats, err := v.visitDocumentRowRefsByID(ids, func(_ []byte, ref DocumentRowRef, found bool) error {
		i := position
		position++
		if err := documentFetchContextErr(opts.Context); err != nil {
			return err
		}
		if found != response.Results[i].Found {
			response.Stats.RowRefValidationFailures++
			return fmt.Errorf("collections: primary row locator visibility disagrees for id %q", ids[i])
		}
		if !found {
			return nil
		}
		ref.DocumentID = response.Results[i].ID
		if expected != nil && expected[i] != nil {
			if err := validateDocumentRowRefMatchesRowRef(*expected[i], ref); err != nil {
				response.Stats.RowRefValidationFailures++
				return err
			}
		}
		refs[i] = ref
		return nil
	})
	response.Stats.RowLocatorLookups += stats.RowLocatorLookups
	response.Stats.RowLocatorMisses += stats.RowLocatorMisses
	if err != nil {
		return response, err
	}
	return v.fetchColumnStoreDocumentsByRowRef(response, refs, retained, opts, projection, documentRowRefResolved)
}

// materializeRetainedTypedDocument reuses this view's locator and point decoder
// when the caller has already read the primary payload on the same snapshot.
// The result owns its bytes; the input ID and payload are borrowed for this call.
func (v *CollectionReadView) materializeRetainedTypedDocument(id, retained []byte) (document []byte, err error) {
	workstats.Output.Materialization.Attempts.Add(1)
	var response DocumentFetchResponse
	defer func() {
		w := documentMaterializationWork(response.Stats)
		w.Requested = 1
		workstats.Output.Materialization.Add(w)
		workstats.Output.Materialization.Finish(err == nil)
	}()
	if err := v.validateOpen(); err != nil {
		return nil, err
	}
	if v.catalog.rootID(collectionColumnRowLocatorRootName(v.catalog.meta.Name)) == 0 || v.catalog.meta.Options.ColumnStore.ActiveManifest.Format == columnSourceDirectoryFormatV2 {
		var diag columnDocumentReconstructionDiagnostics
		document, diag, err = v.collection.reconstructColumnDocumentAtSnapshotWithDiagnostics(v.snapshot, v.catalog, id, retained)
		response.Stats.DocumentsRequested = 1
		response.Stats.VisibilityRows = uint64(diag.VisibilityRows)
		response.Stats.VisibilityPhysicalBytes = diag.PhysicalBytesScanned
		response.Stats.JSONReconstructionRows = uint64(diag.ReconstructionRows)
		if v.catalog.meta.Options.ColumnStore.ActiveManifest.Format != columnSourceDirectoryFormatV2 {
			response.Stats.RowRefFallbackScans = 1
			response.Stats.VisibilityScans = 1
		}
		if err == nil {
			response.Stats.DocumentsFetched = 1
			response.Stats.DocumentBytes = uint64(len(document))
			response.Stats.OutputBytes = uint64(len(document))
		}
		return document, err
	}
	if columnStoreRetainedPayloadUsesSemanticStreamV1(v.catalog.meta.Options.ColumnStore) {
		cfg := *v.catalog.meta.Options.ColumnStore
		if cfg.Reconstruction == ColumnReconstructionRetainedPayloadAndColumns {
			retainedObj, ok, err := resolveColumnRetainedPayloadObjectAtSnapshot(v.snapshot, v.catalog, cfg, retained)
			if err != nil {
				return nil, err
			}
			if ok {
				prevObj := v.singleRowRetainedObj
				v.singleRowRetainedObj = retainedObj
				defer func() {
					v.singleRowRetainedObj = prevObj
				}()
			}
		} else {
			retained, err = resolveColumnRetainedPayloadAtSnapshot(v.snapshot, v.catalog, cfg, retained)
			if err != nil {
				return nil, err
			}
		}
	}
	results := [1]DocumentFetchResult{{ID: id, Found: true}}
	ids := [1][]byte{id}
	payloads := [1][]byte{retained}
	response.Results = results[:]
	response.Stats.DocumentsRequested = 1
	response, err = v.fetchColumnStoreDocumentsByID(response, ids[:], payloads[:], nil, DocumentFetchOptions{}, nil)
	if err != nil {
		return nil, err
	}
	return response.Results[0].Document, nil
}

func appendDocumentFetchOwnedBytes(arena []byte, src []byte, result *DocumentFetchResult) []byte {
	if result == nil {
		return arena
	}
	if len(src) == 0 {
		result.Document = []byte{}
		return arena
	}
	start := len(arena)
	arena = append(arena, src...)
	result.Document = arena[start:len(arena):len(arena)]
	return arena
}

func documentRowRefFromVisibleRow(row columnPhysicalVisibleRow) DocumentRowRef {
	ref := documentRowRefCoordinatesFromVisibleRow(row)
	ref.DocumentID = bytes.Clone(row.ID)
	return ref
}

func documentRowRefCoordinatesFromVisibleRow(row columnPhysicalVisibleRow) DocumentRowRef {
	return DocumentRowRef{
		Generation:        row.Generation,
		PartID:            row.PartID,
		RowIndex:          row.RowIndex,
		AppliedCommandLSN: row.AppliedCommandLSN,
	}
}

func documentRowRefFromScanRowView(row columnPhysicalScanRowView) DocumentRowRef {
	// Row locators are keyed by document ID, so the stored ref only needs the
	// physical row coordinates. Lookup callers attach an owned DocumentID to the
	// response row ref; avoiding a per-row ID clone keeps locator builds cheap.
	return DocumentRowRef{
		Generation:        row.Generation,
		PartID:            row.PartID,
		RowIndex:          row.RowIndex,
		AppliedCommandLSN: row.AppliedCommandLSN,
	}
}

func documentRowLocatorCandidateNewer(a, b documentRowLocatorCandidate) bool {
	if a.ref.AppliedCommandLSN != b.ref.AppliedCommandLSN {
		return a.ref.AppliedCommandLSN > b.ref.AppliedCommandLSN
	}
	if a.ref.Generation != b.ref.Generation {
		return a.ref.Generation > b.ref.Generation
	}
	if a.ref.PartID != b.ref.PartID {
		return a.ref.PartID > b.ref.PartID
	}
	if a.ref.RowIndex != b.ref.RowIndex {
		return a.ref.RowIndex > b.ref.RowIndex
	}
	return a.ordinal > b.ordinal
}

func columnPhysicalVisibleRowFromReaderRow(row columnPhysicalRowReaderRow) columnPhysicalVisibleRow {
	return columnPhysicalVisibleRow{
		Preserved:         row.Preserved,
		Generation:        row.Generation,
		PartID:            row.PartID,
		AppliedCommandLSN: row.AppliedCommandLSN,
		Operation:         row.Operation,
		RowIndex:          row.RowIndex,
		ID:                row.ID,
		Values:            row.Values,
		Deleted:           row.Deleted,
	}
}

func validateDocumentRowRefForPointFetch(pos int, ref DocumentRowRef) error {
	if len(ref.DocumentID) == 0 {
		return fmt.Errorf("collections: document row ref %d missing document id", pos)
	}
	if ref.Generation == 0 {
		return fmt.Errorf("collections: document row ref %d missing generation", pos)
	}
	if ref.PartID == 0 {
		return fmt.Errorf("collections: document row ref %d missing part_id", pos)
	}
	if ref.RowIndex < 0 {
		return fmt.Errorf("collections: document row ref %d has negative row_index", pos)
	}
	if ref.AppliedCommandLSN == 0 {
		return fmt.Errorf("collections: document row ref %d missing applied_command_lsn", pos)
	}
	return nil
}

func validateDocumentRowRefMatchesPointRow(ref DocumentRowRef, row columnPhysicalRowReaderRow) error {
	if len(ref.DocumentID) == 0 {
		return errors.New("collections: document row ref missing document id")
	}
	if !bytes.Equal(ref.DocumentID, row.ID) {
		return fmt.Errorf("collections: document row ref id %q does not match physical row id %q", string(ref.DocumentID), string(row.ID))
	}
	if ref.Generation != row.Generation {
		return fmt.Errorf("collections: document row ref for id %q generation=%d does not match physical generation=%d", string(ref.DocumentID), ref.Generation, row.Generation)
	}
	if ref.PartID != row.PartID {
		return fmt.Errorf("collections: document row ref for id %q part_id=%d does not match physical part_id=%d", string(ref.DocumentID), ref.PartID, row.PartID)
	}
	if ref.RowIndex != row.RowIndex {
		return fmt.Errorf("collections: document row ref for id %q row_index=%d does not match physical row_index=%d", string(ref.DocumentID), ref.RowIndex, row.RowIndex)
	}
	if ref.AppliedCommandLSN != row.AppliedCommandLSN {
		return fmt.Errorf("collections: document row ref for id %q applied_command_lsn=%d does not match physical applied_command_lsn=%d", string(ref.DocumentID), ref.AppliedCommandLSN, row.AppliedCommandLSN)
	}
	if row.Deleted {
		return fmt.Errorf("collections: document row ref for id %q points at deleted physical row", string(ref.DocumentID))
	}
	return nil
}

func validateDocumentRowRefMatchesRowRef(ref DocumentRowRef, latest DocumentRowRef) error {
	if len(ref.DocumentID) == 0 {
		return errors.New("collections: document row ref missing document id")
	}
	if len(latest.DocumentID) != 0 && !bytes.Equal(ref.DocumentID, latest.DocumentID) {
		return fmt.Errorf("collections: document row ref id %q does not match latest-visible id %q", string(ref.DocumentID), string(latest.DocumentID))
	}
	if ref.Generation != latest.Generation {
		return fmt.Errorf("collections: document row ref for id %q generation=%d does not match latest-visible generation=%d", string(ref.DocumentID), ref.Generation, latest.Generation)
	}
	if ref.PartID != latest.PartID {
		return fmt.Errorf("collections: document row ref for id %q part_id=%d does not match latest-visible part_id=%d", string(ref.DocumentID), ref.PartID, latest.PartID)
	}
	if ref.RowIndex != latest.RowIndex {
		return fmt.Errorf("collections: document row ref for id %q row_index=%d does not match latest-visible row_index=%d", string(ref.DocumentID), ref.RowIndex, latest.RowIndex)
	}
	if ref.AppliedCommandLSN != latest.AppliedCommandLSN {
		return fmt.Errorf("collections: document row ref for id %q applied_command_lsn=%d does not match latest-visible applied_command_lsn=%d", string(ref.DocumentID), ref.AppliedCommandLSN, latest.AppliedCommandLSN)
	}
	return nil
}

func validateDocumentRowRefMatchesVisibleRow(ref DocumentRowRef, row columnPhysicalVisibleRow) error {
	if len(ref.DocumentID) == 0 {
		return errors.New("collections: document row ref missing document id")
	}
	if !bytes.Equal(ref.DocumentID, row.ID) {
		return fmt.Errorf("collections: document row ref id %q does not match visible row id %q", string(ref.DocumentID), string(row.ID))
	}
	if ref.RowIndex < 0 {
		return fmt.Errorf("collections: document row ref for id %q has negative row index", string(ref.DocumentID))
	}
	if ref.RowIndex != row.RowIndex {
		return fmt.Errorf("collections: document row ref for id %q row_index=%d does not match visible row_index=%d", string(ref.DocumentID), ref.RowIndex, row.RowIndex)
	}
	if ref.Generation != 0 && ref.Generation != row.Generation {
		return fmt.Errorf("collections: document row ref for id %q generation=%d does not match visible generation=%d", string(ref.DocumentID), ref.Generation, row.Generation)
	}
	if ref.PartID != 0 && ref.PartID != row.PartID {
		return fmt.Errorf("collections: document row ref for id %q part_id=%d does not match visible part_id=%d", string(ref.DocumentID), ref.PartID, row.PartID)
	}
	if ref.AppliedCommandLSN != 0 && ref.AppliedCommandLSN != row.AppliedCommandLSN {
		return fmt.Errorf("collections: document row ref for id %q applied_command_lsn=%d does not match visible applied_command_lsn=%d", string(ref.DocumentID), ref.AppliedCommandLSN, row.AppliedCommandLSN)
	}
	return nil
}

func (v *CollectionReadView) typedColumnReconstructionCacheForConfig(cfg ColumnStoreConfig) *typedColumnPartReconstructionCache {
	if v == nil || !columnStoreHasTypedColumnPartOwners(cfg) {
		return nil
	}
	if v.typedColumnReconstructionCache == nil || v.typedColumnReconstructionCache.ReadCache != v.typedColumnAssetReadCache {
		v.typedColumnReconstructionCache = &typedColumnPartReconstructionCache{
			Parts:     make(map[uint64]typedColumnPartDecodedValues),
			ReadCache: v.typedColumnAssetReadCache,
		}
	}
	v.typedColumnReconstructionCache.Prepared = v.preparedMaterializer
	return v.typedColumnReconstructionCache
}

func typedColumnCacheCounters(cache *typedColumnPartReconstructionCache) (hits, misses, loads, decodes uint64) {
	if cache == nil {
		return 0, 0, 0, 0
	}
	return cache.CacheHits, cache.CacheMisses, cache.PartLoads, cache.TypedPartDecodes
}

func addDocumentMaterializationStatsToVectorStats(dst *VectorIndexSearchStats, src DocumentMaterializationStats) error {
	if dst == nil {
		return nil
	}
	dst.DocumentsFetched += src.DocumentsFetched
	dst.DocumentsMissing += src.DocumentsMissing
	dst.DocumentBytes += src.DocumentBytes
	dst.DocumentOutputBytes += src.OutputBytes
	dst.DocumentFieldsReconstructed += src.FieldsReconstructed
	dst.DocumentFieldsSkipped += src.FieldsSkipped
	dst.DocumentEmbeddingVectorReads += src.EmbeddingVectorReads
	dst.DocumentEmbeddingVectorBytes += src.EmbeddingVectorBytes
	dst.DocumentEmbeddingOutputBytes += src.EmbeddingOutputBytes
	dst.DocumentFetchNanos += uint64(maxInt64ForMetric(src.FetchNanos, 0))
	dst.DocumentRetainedFetches += src.RetainedPayloadFetches
	dst.DocumentRetainedBytes += src.RetainedPayloadBytes
	dst.DocumentVisibilityScans += src.VisibilityScans
	dst.DocumentVisibilityRowsScanned += src.VisibilityRowsScanned
	dst.DocumentVisibilityRows += src.VisibilityRows
	visibilityBytes, err := addInt64ToUint64Metric(dst.DocumentVisibilityPhysicalBytes, src.VisibilityPhysicalBytes, "document visibility physical bytes")
	if err != nil {
		return err
	}
	dst.DocumentVisibilityPhysicalBytes = visibilityBytes
	dst.DocumentVisibilityNanos += uint64(maxInt64ForMetric(src.VisibilityNanos, 0))
	dst.DocumentTypedColumnRows += src.TypedColumnRows
	dst.DocumentTypedColumnCacheHits += src.TypedColumnCacheHits
	dst.DocumentTypedColumnCacheMisses += src.TypedColumnCacheMisses
	dst.DocumentTypedColumnPartLoads += src.TypedColumnPartLoads
	dst.DocumentTypedColumnPartDecodes += src.TypedColumnPartDecodes
	dst.DocumentTypedColumnNanos += uint64(maxInt64ForMetric(src.TypedColumnNanos, 0))
	dst.DocumentJSONReconstructionRows += src.JSONReconstructionRows
	dst.DocumentJSONReconstructionNanos += uint64(maxInt64ForMetric(src.JSONReconstructionNanos, 0))
	dst.DocumentRowLocatorBuilds += src.RowLocatorBuilds
	dst.DocumentRowLocatorLookups += src.RowLocatorLookups
	dst.DocumentRowLocatorMisses += src.RowLocatorMisses
	dst.DocumentRowLocatorRowsScanned += src.RowLocatorRowsScanned
	locatorBytes, err := addInt64ToUint64Metric(dst.DocumentRowLocatorPhysicalBytes, src.RowLocatorPhysicalBytes, "document row locator physical bytes")
	if err != nil {
		return err
	}
	dst.DocumentRowLocatorPhysicalBytes = locatorBytes
	dst.DocumentRowLocatorNanos += uint64(maxInt64ForMetric(src.RowLocatorNanos, 0))
	dst.DocumentPointRowFetches += src.PointRowFetches
	dst.DocumentPointRowDecodes += src.PointRowDecodes
	dst.DocumentRowRefFallbackScans += src.RowRefFallbackScans
	dst.DocumentRowRefUnsupported += src.RowRefUnsupported
	dst.DocumentRowRefValidationFailures += src.RowRefValidationFailures
	dst.DocumentAssetMmapHits += src.AssetMmapHits
	dst.DocumentAssetReadAtFallbacks += src.AssetReadAtFallbacks
	dst.DocumentAssetFileOpens += src.AssetFileOpens
	dst.DocumentAssetFileCloses += src.AssetFileCloses
	dst.DocumentAssetActiveHandles = src.AssetActiveHandles
	return nil
}

func addInt64ToUint64Metric(total uint64, n int64, label string) (uint64, error) {
	if n < 0 || uint64(n) > ^uint64(0)-total {
		return 0, fmt.Errorf("collections: %s overflow", label)
	}
	return total + uint64(n), nil
}

func maxInt64ForMetric(n, floor int64) int64 {
	if n < floor {
		return floor
	}
	return n
}

func documentMaterializationWork(s DocumentMaterializationStats) workstats.OutputStats {
	return workstats.OutputStats{Requested: s.DocumentsRequested, Fetched: s.DocumentsFetched, Missing: s.DocumentsMissing,
		OutputBytes: s.OutputBytes, RetainedPayloadFetches: s.RetainedPayloadFetches, JSONReconstructionRows: s.JSONReconstructionRows, TypedColumnRows: s.TypedColumnRows}
}
