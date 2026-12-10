package collections

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"unsafe"

	"github.com/buger/jsonparser"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/iterator"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/page"
	"github.com/snissn/gomap/TreeDB/tree"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

// CountOptions configures Collection.CountDocuments.
type CountOptions struct {
	Limit            int64
	MaxScanDocuments int
}

// CountResult reports the document count and execution path diagnostics.
type CountResult struct {
	Count               int64
	Covering            bool
	PrimaryDocsRead     int64
	IndexEntriesScanned int64
}

// DistinctOptions configures Collection.Distinct.
type DistinctOptions struct {
	Limit            int
	MaxScanDocuments int
}

// DistinctResult reports the distinct scalar values and execution diagnostics.
type DistinctResult struct {
	Values              []FieldValue
	Covering            bool
	PrimaryDocsRead     int64
	IndexEntriesScanned int64
}

// EstimatedDocumentCount returns the total number of documents in the
// collection using a shared O(1) live document counter lazy-initialized via a
// single key-only primary B+Tree scan (0 value-log reads) and maintained across
// committed mutations. Falls back to ScanDocumentIDsFunc if shared count state
// is unavailable.
func (c *Collection) EstimatedDocumentCount() (int64, error) {
	return c.estimatedDocumentCount(nil)
}

// ColumnManifestRowUpperBound returns an O(parts) upper bound on live rows
// from the collection's typed-column manifest metadata without scanning the
// primary key B+Tree. Context cancellation is respected before reading.
func (c *Collection) ColumnManifestRowUpperBound(ctx context.Context) (int64, error) {
	if c == nil {
		return 0, errCollectionNil
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
	}
	if c.manager != nil && c.manager.isClosing() {
		return 0, backenddb.ErrClosed
	}
	if c.nativeJSON != nil {
		if c.nativeJSON.db == nil || c.nativeJSON.db.IsClosing() {
			return 0, backenddb.ErrClosed
		}
	} else {
		if c.db == nil {
			return 0, errCollectionDBNil
		}
		if c.db.IsClosing() {
			return 0, backenddb.ErrClosed
		}
		if c.writeDomain != nil && c.writeDomain.dropped.Load() {
			return 0, backenddb.ErrClosed
		}
	}
	return c.countOmitPrimaryKeyIndexRows(ctx)
}

func countColumnManifestRootRows(snap *backenddb.Snapshot, baseRoot uint64) (int64, error) {
	if snap == nil || baseRoot == 0 {
		return 0, nil
	}
	records, err := loadColumnManifestRecordsFromRoot(snap, baseRoot)
	if err != nil {
		return 0, err
	}
	genRows := make(map[uint64]int64)
	for _, rec := range records {
		if !bytes.HasPrefix(rec.key, columnManifestPartRecordPrefixBytes) {
			continue
		}
		part, err := decodeColumnManifestPartRecord(rec.value)
		if err != nil {
			return 0, err
		}
		if part.PartRole == ColumnManifestPartRoleTombstone {
			continue
		}
		if part.AssetRef.Kind != ColumnAssetKindTCS1TypedColumnPart && part.AssetRef.Kind != ColumnAssetKindTCS1PartImage {
			continue
		}
		rows := int64(part.Rows)
		if rows > genRows[part.AssetRef.Generation] {
			genRows[part.AssetRef.Generation] = rows
		}
	}
	var total int64
	for _, rows := range genRows {
		total += rows
	}
	return total, nil
}

func (c *Collection) countNativeOmitPrimaryKeyIndexRows() (total int64, resultErr error) {
	if c.nativeJSON == nil || c.nativeJSON.db == nil {
		return 0, backenddb.ErrClosed
	}
	capture, err := c.nativeJSON.db.CaptureNativeSemanticState()
	if err != nil {
		return 0, err
	}
	_, state, privateEngine, err := resolveNativeCatalog(capture, c.currentMeta().Name)
	defer func() { resultErr = errors.Join(resultErr, closeNativeCatalog(capture, privateEngine)) }()
	if errors.Is(err, tree.ErrKeyNotFound) {
		return 0, errors.Join(ErrCollectionNotFound, err)
	}
	if err != nil {
		return 0, err
	}
	if manifest, ok := state.domains.Get("column/manifest"); ok && manifest != nil && manifest.baseRoot != 0 {
		persisted, err := countColumnManifestRootRows(capture.Snapshot(), manifest.baseRoot)
		if err != nil {
			return 0, err
		}
		total += persisted
	}
	if primary, ok := state.domains.Get("primary"); ok && primary != nil {
		for d := primary.typed; d != nil; d = d.previous {
			total += int64(len(d.rows))
		}
	}
	return total, nil
}

func (c *Collection) countOmitPrimaryKeyIndexRows(ctx context.Context) (int64, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
	}
	if c.nativeJSON != nil {
		return c.countNativeOmitPrimaryKeyIndexRows()
	}
	if c.db == nil {
		return 0, errCollectionDBNil
	}
	snap := c.db.AcquireSnapshot()
	if snap == nil {
		return 0, backenddb.ErrClosed
	}
	defer func() { _ = snap.Close() }()

	catalog, err := loadCollectionCatalog(snap, c.currentMeta().Name)
	if err != nil {
		return 0, err
	}
	if catalog == nil {
		return 0, errCollectionNotFound
	}
	cfg := catalog.meta.Options.ColumnStore
	if cfg == nil || !cfg.Enabled || cfg.ActiveManifest == nil {
		return 0, nil
	}
	rootName := collectionColumnManifestRootName(catalog.meta.Name)
	if cfg.ManifestRoot != nil && cfg.ManifestRoot.Name != "" {
		rootName = cfg.ManifestRoot.Name
	}
	return countColumnManifestRootRows(snap, catalog.rootID(rootName))
}

func (c *Collection) checkOpenForCount() error {
	if c == nil {
		return errCollectionNil
	}
	if c.manager != nil && c.manager.isClosing() {
		return backenddb.ErrClosed
	}
	if c.nativeJSON != nil {
		if c.nativeJSON.db == nil || c.nativeJSON.db.IsClosing() {
			return backenddb.ErrClosed
		}
	} else {
		if c.db == nil {
			return errCollectionDBNil
		}
		if c.db.IsClosing() {
			return backenddb.ErrClosed
		}
		if c.writeDomain != nil && c.writeDomain.dropped.Load() {
			return backenddb.ErrClosed
		}
	}
	return nil
}

func (c *Collection) estimatedDocumentCount(ctx context.Context) (int64, error) {
	if c == nil {
		return 0, errCollectionNil
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
	}
	if err := c.checkOpenForCount(); err != nil {
		return 0, err
	}
	if columnStoreOmitPrimaryKeyIndex(c.currentMeta()) {
		return c.countOmitPrimaryKeyIndexRows(ctx)
	}
	scanCount := func() (int64, error) {
		var lastErr error
		for attempt := 0; attempt < maxCollectionMutationRetries; attempt++ {
			if ctx != nil {
				if err := ctx.Err(); err != nil {
					return 0, err
				}
			}
			var count int64
			_, err := c.scanDocumentIDsFuncUnchecked(math.MaxInt, func(_ []byte) (bool, error) {
				if ctx != nil {
					if err := ctx.Err(); err != nil {
						return false, err
					}
				}
				count++
				return true, nil
			})
			if err == nil {
				return count, nil
			}
			if !errors.Is(err, ErrConcurrentMutation) {
				return 0, err
			}
			lastErr = err
			waitBeforeCollectionMutationRetry(attempt)
		}
		return 0, lastErr
	}
	if coord := c.collectionSchemaCoordinator(); coord != nil {
		return coord.liveDocCount.getOrInit(ctx, scanCount)
	}
	return scanCount()
}

// CountDocuments counts documents matching filter across template-v1, BSON, and
// JSON collections. When a secondary index covers the filter, it executes via
// RunCoveringIndexQuery with PrimaryDocsRead == 0.
func (c *Collection) CountDocuments(ctx context.Context, filter DocumentFilter, opts CountOptions) (CountResult, error) {
	if c == nil {
		return CountResult{}, errCollectionNil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return CountResult{}, err
	}
	var (
		rlsPrincipal Principal
		rlsPolicy    RLSPolicy
		rlsEnforce   bool
	)
	if c.RLSEnabled() {
		var (
			bypass bool
			rlsErr error
		)
		rlsPrincipal, rlsPolicy, bypass, rlsErr = c.ResolveRLSPrincipal(ctx)
		if rlsErr != nil {
			return CountResult{}, rlsErr
		}
		rlsEnforce = !bypass
	}
	compiledFilter, err := compileDocumentFilter(filter)
	if err != nil {
		return CountResult{}, err
	}
	maxScan := opts.MaxScanDocuments
	if maxScan <= 0 {
		maxScan = filter.MaxScanDocuments
	}

	// Empty filter: O(1) live document count when unbounded; otherwise key-only
	// primary ID scan (0 value-log reads). Bypassed when RLS is enforced so
	// cross-tenant documents are never counted.
	if filter.IsEmpty() && !rlsEnforce {
		if columnStoreOmitPrimaryKeyIndex(c.currentMeta()) {
			count, err := c.countOmitPrimaryKeyIndexRows(ctx)
			if err != nil {
				return CountResult{}, err
			}
			if maxScan > 0 && count > int64(maxScan) {
				return CountResult{}, fmt.Errorf("collections: count exceeded max scan limit %d", maxScan)
			}
			if opts.Limit > 0 && count > opts.Limit {
				count = opts.Limit
			}
			return CountResult{Count: count, Covering: true}, nil
		}
		if opts.Limit <= 0 && maxScan <= 0 {
			count, err := c.estimatedDocumentCount(ctx)
			if err != nil {
				return CountResult{}, err
			}
			return CountResult{Count: count, Covering: true}, nil
		}
		if coord := c.collectionSchemaCoordinator(); coord != nil {
			if err := c.checkOpenForCount(); err != nil {
				return CountResult{}, err
			}
			if encoded := coord.liveDocCount.val.Load(); encoded > 0 {
				count := encoded - 1
				if opts.Limit > 0 && count > opts.Limit {
					count = opts.Limit
				}
				if maxScan > 0 && count > int64(maxScan) {
					return CountResult{}, fmt.Errorf("collections: count exceeded max scan limit %d", maxScan)
				}
				return CountResult{Count: count, Covering: true}, nil
			}
		}
		var count int64
		limit := math.MaxInt
		if maxScan > 0 {
			limit = maxScan + 1
		}
		_, err := c.scanDocumentIDsFuncUnchecked(limit, func(_ []byte) (bool, error) {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			if maxScan > 0 && count >= int64(maxScan) {
				return false, fmt.Errorf("collections: count exceeded max scan limit %d", maxScan)
			}
			count++
			if opts.Limit > 0 && count >= opts.Limit {
				return false, nil
			}
			return true, nil
		})
		if err != nil {
			return CountResult{}, err
		}
		return CountResult{Count: count, Covering: true}, nil
	}

	// Covering index fast path (disabled when RLS is enforced because covering
	// index entries do not evaluate document-level RLS policies).
	meta := c.currentMeta()
	if columnStoreOmitPrimaryKeyIndex(meta) {
		return CountResult{}, ErrPrimaryKeyIndexOmitted
	}
	if !rlsEnforce {
		if req, empty, ok := planCoveringCountQuery(meta, filter, opts.Limit, maxScan); ok {
			if empty {
				return CountResult{Count: 0, Covering: true}, nil
			}
			covRes, err := c.RunCoveringIndexQuery(ctx, req)
			if err != nil {
				return CountResult{}, err
			}
			return CountResult{
				Count:               covRes.Count,
				Covering:            true,
				PrimaryDocsRead:     covRes.Diagnostics.PrimaryDocsRead,
				IndexEntriesScanned: covRes.Diagnostics.IndexEntriesScanned,
			}, nil
		}
	}

	// Fallback: index-narrowed or primary scan with predicate evaluation.
	format := normalizedDocumentFormat(meta.Options.DocumentFormat)
	var mat *StoredDocumentJSONMaterializer
	if format == DocumentFormatTemplateV1 {
		var err error
		mat, err = c.NewStoredDocumentJSONMaterializer()
		if err != nil {
			return CountResult{}, err
		}
		defer func() { _ = mat.Close() }()
	}
	var jsonScratch []byte
	var res CountResult

	if len(filter.Or) > 0 {
		scanCap := maxScan
		if scanCap <= 0 {
			scanCap = math.MaxInt
		}
		if branches, allEmpty, ok := planFilterIndexUnion(meta, filter, scanCap); ok {
			return c.countDocumentsByIndexUnion(ctx, meta, format, compiledFilter, mat, &jsonScratch, branches, allEmpty, opts.Limit, maxScan, rlsEnforce, rlsPrincipal, rlsPolicy)
		}
	}

	if idx, rangeOpts, empty, ok := c.planIndexRangeForFilter(meta, filter, maxScan); ok {
		if empty {
			return CountResult{}, nil
		}
		ids, truncated, err := c.findByIndexRange(idx.Name, rangeOpts)
		if err != nil {
			return CountResult{}, err
		}
		res.IndexEntriesScanned = int64(len(ids))
		var docScratch []byte
		for _, id := range ids {
			if err := ctx.Err(); err != nil {
				return CountResult{}, err
			}
			doc, found, err := c.getIntoUnchecked(id, docScratch[:0])
			if err != nil {
				return CountResult{}, err
			}
			if !found {
				continue
			}
			docScratch = doc
			res.PrimaryDocsRead++
			if rlsEnforce {
				allowed, err := c.checkRLSReadWithMaterializer(ctx, rlsPrincipal, rlsPolicy, format, doc, mat, &jsonScratch)
				if err != nil {
					return CountResult{}, err
				}
				if !allowed {
					continue
				}
			}
			ok, err := matchCompiledStoredDocumentFilter(format, doc, compiledFilter, mat, &jsonScratch)
			if err != nil {
				return CountResult{}, err
			}
			if ok {
				res.Count++
				if opts.Limit > 0 && res.Count >= opts.Limit {
					return res, nil
				}
			}
		}
		if truncated && maxScan > 0 {
			return CountResult{}, fmt.Errorf("collections: count exceeded max scan limit %d", maxScan)
		}
		return res, nil
	}

	limit := math.MaxInt
	if maxScan > 0 {
		limit = maxScan + 1
	}
	_, err = c.scanBorrowedDocumentsFunc(nil, limit, func(rec BorrowedDocumentRecord) (bool, error) {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		res.PrimaryDocsRead++
		if maxScan > 0 && res.PrimaryDocsRead > int64(maxScan) {
			return false, fmt.Errorf("collections: count exceeded max scan limit %d", maxScan)
		}
		if rlsEnforce {
			allowed, err := c.checkRLSReadWithMaterializer(ctx, rlsPrincipal, rlsPolicy, format, rec.Document, mat, &jsonScratch)
			if err != nil {
				return false, err
			}
			if !allowed {
				return true, nil
			}
		}
		ok, err := matchCompiledStoredDocumentFilter(format, rec.Document, compiledFilter, mat, &jsonScratch)
		if err != nil {
			return false, err
		}
		if ok {
			res.Count++
			if opts.Limit > 0 && res.Count >= opts.Limit {
				return false, nil
			}
		}
		return true, nil
	})
	if err != nil {
		return CountResult{}, err
	}
	return res, nil
}

// ScanDocumentsByFilter scans primary collection documents matching filter up
// to maxScan inspected documents (bounded by filter.MaxScanDocuments when
// smaller) and stops early once maxResults matching documents are collected
// (when maxResults > 0). The returned truncated flag reports whether the scan
// hit the maxScan bound before exhausting the collection or reaching maxResults.
func (c *Collection) ScanDocumentsByFilter(ctx context.Context, filter DocumentFilter, maxResults int, maxScan int) ([]DocumentRecord, bool, error) {
	if c == nil {
		return nil, false, errCollectionNil
	}
	if columnStoreOmitPrimaryKeyIndex(c.currentMeta()) {
		return nil, false, ErrPrimaryKeyIndexOmitted
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	if maxResults < 0 {
		return nil, false, fmt.Errorf("collections: max results must not be negative")
	}
	var (
		rlsEnforce   bool
		rlsPrincipal Principal
		rlsPolicy    RLSPolicy
	)
	if c.RLSEnabled() {
		p, policy, bypass, rlsErr := c.ResolveRLSPrincipal(ctx)
		if rlsErr != nil {
			return nil, false, rlsErr
		}
		if !bypass {
			rlsEnforce = true
			rlsPrincipal = p
			rlsPolicy = policy
		}
	}
	compiledFilter, err := compileDocumentFilter(filter)
	if err != nil {
		return nil, false, err
	}
	scanCap := maxScan
	if filter.MaxScanDocuments > 0 && (scanCap <= 0 || filter.MaxScanDocuments < scanCap) {
		scanCap = filter.MaxScanDocuments
	}
	if scanCap <= 0 {
		scanCap = math.MaxInt
	}

	meta := c.currentMeta()
	format := normalizedDocumentFormat(meta.Options.DocumentFormat)
	if !rlsEnforce {
		if len(filter.Or) == 0 {
			if idx, rangeOpts, empty, ok := planFilterIndexScan(meta, filter, scanCap); ok {
				return c.scanDocumentsByIndexPlan(ctx, meta, format, compiledFilter, idx, rangeOpts, empty, maxResults, scanCap)
			}
		} else {
			if branches, allEmpty, ok := planFilterIndexUnion(meta, filter, scanCap); ok {
				return c.scanDocumentsByIndexUnion(ctx, meta, format, compiledFilter, branches, allEmpty, maxResults, scanCap)
			}
			if idx, rangeOpts, empty, ok := planFilterIndexScan(meta, filter, scanCap); ok {
				return c.scanDocumentsByIndexPlan(ctx, meta, format, compiledFilter, idx, rangeOpts, empty, maxResults, scanCap)
			}
		}
	}
	var mat *StoredDocumentJSONMaterializer
	if format == DocumentFormatTemplateV1 {
		var err error
		mat, err = c.NewStoredDocumentJSONMaterializer()
		if err != nil {
			return nil, false, err
		}
		defer func() { _ = mat.Close() }()
	}
	var jsonScratch []byte
	initialCap := 16
	if maxResults > 0 && maxResults < initialCap {
		initialCap = maxResults
	}
	out := make([]DocumentRecord, 0, initialCap)
	reachedLimit := false
	scanTruncated, err := c.scanBorrowedDocumentsFunc(nil, scanCap, func(rec BorrowedDocumentRecord) (bool, error) {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if rlsEnforce {
			allowed, rlsErr := c.checkRLSReadWithMaterializer(ctx, rlsPrincipal, rlsPolicy, format, rec.Document, mat, &jsonScratch)
			if rlsErr != nil {
				return false, rlsErr
			}
			if !allowed {
				return true, nil
			}
		}
		ok, err := matchCompiledStoredDocumentFilter(format, rec.Document, compiledFilter, mat, &jsonScratch)
		if err != nil {
			return false, err
		}
		if !ok {
			return true, nil
		}
		out = append(out, DocumentRecord{
			ID:       bytes.Clone(rec.ID),
			Document: bytes.Clone(rec.Document),
		})
		if maxResults > 0 && len(out) >= maxResults {
			reachedLimit = true
			return false, nil
		}
		return true, nil
	})
	if err != nil {
		return nil, false, err
	}
	if reachedLimit {
		scanTruncated = false
	}
	return out, scanTruncated, nil
}

// Distinct returns distinct scalar values for field across documents matching
// filter. When a secondary index covers (filter, field), it executes via
// RunCoveringIndexQuery with PrimaryDocsRead == 0.
func (c *Collection) Distinct(ctx context.Context, field string, filter DocumentFilter, opts DistinctOptions) (DistinctResult, error) {
	if c == nil {
		return DistinctResult{}, errCollectionNil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return DistinctResult{}, err
	}
	if err := validateMutationPath(field); err != nil {
		return DistinctResult{}, fmt.Errorf("collections: invalid distinct field %q: %w", field, err)
	}
	var (
		rlsPrincipal Principal
		rlsPolicy    RLSPolicy
		rlsEnforce   bool
	)
	if c.RLSEnabled() {
		var (
			bypass bool
			rlsErr error
		)
		rlsPrincipal, rlsPolicy, bypass, rlsErr = c.ResolveRLSPrincipal(ctx)
		if rlsErr != nil {
			return DistinctResult{}, rlsErr
		}
		rlsEnforce = !bypass
	}
	compiledFilter, err := compileDocumentFilter(filter)
	if err != nil {
		return DistinctResult{}, err
	}
	maxScan := opts.MaxScanDocuments
	if maxScan <= 0 {
		maxScan = filter.MaxScanDocuments
	}

	meta := c.currentMeta()
	format := normalizedDocumentFormat(meta.Options.DocumentFormat)
	if !rlsEnforce {
		if req, empty, ok := planCoveringDistinctQuery(meta, field, filter, opts.Limit, maxScan); ok {
			if empty {
				return DistinctResult{Covering: true}, nil
			}
			req.DistinctExcludeMissing = true
			covRes, err := c.RunCoveringIndexQuery(ctx, req)
			if err != nil {
				return DistinctResult{}, err
			}
			vals := make([]FieldValue, 0, len(covRes.DistinctValues))
			coveringOK := true
			dupCollapsed := false
			for _, cv := range covRes.DistinctValues {
				if cv.Kind == ProjectedScalarMissing {
					continue
				}
				fv, ok := coveringIndexValueToFieldValueForFormat(format, cv)
				if !ok {
					coveringOK = false
					break
				}
				if len(vals) > 0 && fieldValuesEqual(vals[len(vals)-1], fv) {
					dupCollapsed = true
					continue
				}
				vals = append(vals, fv)
				if opts.Limit > 0 && len(vals) >= opts.Limit {
					break
				}
			}
			if coveringOK && opts.Limit > 0 && dupCollapsed && len(vals) < opts.Limit {
				// Rounded unsigned keys collapsed distinct index entries and may have
				// consumed req.Limit prematurely; fall back to guarantee full Limit.
				coveringOK = false
			}
			if coveringOK {
				return DistinctResult{
					Values:              vals,
					Covering:            true,
					PrimaryDocsRead:     covRes.Diagnostics.PrimaryDocsRead,
					IndexEntriesScanned: covRes.Diagnostics.IndexEntriesScanned,
				}, nil
			}
		}
	}

	var mat *StoredDocumentJSONMaterializer
	if format == DocumentFormatTemplateV1 {
		var err error
		mat, err = c.NewStoredDocumentJSONMaterializer()
		if err != nil {
			return DistinctResult{}, err
		}
		defer func() { _ = mat.Close() }()
	}
	var jsonScratch []byte
	var res DistinctResult
	addDistinct := func(v FieldValue) bool {
		for _, existing := range res.Values {
			if fieldValuesEqual(existing, v) {
				return false
			}
		}
		res.Values = append(res.Values, v)
		return opts.Limit > 0 && len(res.Values) >= opts.Limit
	}

	if idx, rangeOpts, empty, ok := c.planIndexRangeForFilter(meta, filter, maxScan); ok {
		if empty {
			return DistinctResult{}, nil
		}
		ids, truncated, err := c.findByIndexRange(idx.Name, rangeOpts)
		if err != nil {
			return DistinctResult{}, err
		}
		res.IndexEntriesScanned = int64(len(ids))
		var docScratch []byte
		for _, id := range ids {
			if err := ctx.Err(); err != nil {
				return DistinctResult{}, err
			}
			doc, found, err := c.getIntoUnchecked(id, docScratch[:0])
			if err != nil {
				return DistinctResult{}, err
			}
			if !found {
				continue
			}
			docScratch = doc
			res.PrimaryDocsRead++
			if rlsEnforce {
				allowed, err := c.checkRLSReadWithMaterializer(ctx, rlsPrincipal, rlsPolicy, format, doc, mat, &jsonScratch)
				if err != nil {
					return DistinctResult{}, err
				}
				if !allowed {
					continue
				}
			}
			ok, err := matchCompiledStoredDocumentFilter(format, doc, compiledFilter, mat, &jsonScratch)
			if err != nil {
				return DistinctResult{}, err
			}
			if !ok {
				continue
			}
			for _, v := range extractStoredDistinctValues(format, doc, field, mat, &jsonScratch) {
				if addDistinct(v) {
					return res, nil
				}
			}
		}
		if truncated && maxScan > 0 {
			return DistinctResult{}, fmt.Errorf("collections: distinct exceeded max scan limit %d", maxScan)
		}
		return res, nil
	}

	limit := math.MaxInt
	if maxScan > 0 {
		limit = maxScan + 1
	}
	_, err = c.scanDocumentsFunc(nil, limit, func(rec DocumentRecord) (bool, error) {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		res.PrimaryDocsRead++
		if maxScan > 0 && res.PrimaryDocsRead > int64(maxScan) {
			return false, fmt.Errorf("collections: distinct exceeded max scan limit %d", maxScan)
		}
		if rlsEnforce {
			allowed, err := c.checkRLSReadWithMaterializer(ctx, rlsPrincipal, rlsPolicy, format, rec.Document, mat, &jsonScratch)
			if err != nil {
				return false, err
			}
			if !allowed {
				return true, nil
			}
		}
		ok, err := matchCompiledStoredDocumentFilter(format, rec.Document, compiledFilter, mat, &jsonScratch)
		if err != nil {
			return false, err
		}
		if !ok {
			return true, nil
		}
		for _, v := range extractStoredDistinctValues(format, rec.Document, field, mat, &jsonScratch) {
			if addDistinct(v) {
				return false, nil
			}
		}
		return true, nil
	}, false)
	if err != nil {
		return DistinctResult{}, err
	}
	return res, nil
}

// intersectSingleFieldIndexPredicates intersects all supported range/equality
// predicates targeting idx.Field, preserving the tightest lower/upper bounds
// and detecting contradictory (empty) intersections. When requireAllOnField is
// true, any predicate targeting another field or an unsupported operator causes
// ok=false.
func intersectSingleFieldIndexPredicates(idx IndexDefinition, predicates []FieldPredicate, requireAllOnField bool) (lower IndexRangeBound, upper IndexRangeBound, empty bool, ok bool) {
	lower = IndexRangeBound{Unbounded: true}
	upper = IndexRangeBound{Unbounded: true}
	var (
		lowerFV           FieldValue
		lowerInc          bool
		hasLower          bool
		upperFV           FieldValue
		upperInc          bool
		hasUpper          bool
		matchedAny        bool
		bracketRank       int
		crossBracketEmpty bool
		indexUsable       = true
	)
	tightenLower := func(v FieldValue, inc bool) {
		if !hasLower {
			lowerFV, lowerInc, hasLower = v, inc, true
			return
		}
		cmp := compareFieldValues(v, lowerFV)
		if cmp > 0 {
			lowerFV, lowerInc = v, inc
		} else if cmp == 0 {
			lowerInc = lowerInc && inc
		}
	}
	tightenUpper := func(v FieldValue, inc bool) {
		if !hasUpper {
			upperFV, upperInc, hasUpper = v, inc, true
			return
		}
		cmp := compareFieldValues(v, upperFV)
		if cmp < 0 {
			upperFV, upperInc = v, inc
		} else if cmp == 0 {
			upperInc = upperInc && inc
		}
	}
	idxField := singleFieldIndexTarget(idx)
	for _, p := range predicates {
		if p.Field != idxField {
			if requireAllOnField {
				return IndexRangeBound{}, IndexRangeBound{}, false, false
			}
			continue
		}
		if p.Op == FilterOpRegex && !requireAllOnField {
			if p.Value.Kind == FieldValueString {
				if prefix, upperStr, hasUpperStr, ok := extractAnchoredRegexPrefix(p.Value.Str, p.RegexOptions); ok {
					lowerVal := FieldString(prefix)
					if indexValueTypeMatchesFieldValue(idx.ValueType, lowerVal) {
						pRank, rankOK := fieldValueBSONRankOf(lowerVal)
						if rankOK {
							if bracketRank == 0 {
								bracketRank = pRank
							} else if pRank != bracketRank {
								crossBracketEmpty = true
							}
							matchedAny = true
							tightenLower(lowerVal, true)
							if hasUpperStr {
								tightenUpper(FieldString(upperStr), false)
							}
						}
					}
				}
			}
			continue
		}
		if p.Op != FilterOpEq && p.Op != FilterOpGt && p.Op != FilterOpGte && p.Op != FilterOpLt && p.Op != FilterOpLte {
			if requireAllOnField {
				return IndexRangeBound{}, IndexRangeBound{}, false, false
			}
			continue
		}
		normVal, normOK := normalizeScalarFieldValue(p.Value)
		pRank, rankOK := fieldValueBSONRankOf(normVal)
		if !normOK || !rankOK {
			if requireAllOnField {
				return IndexRangeBound{}, IndexRangeBound{}, false, false
			}
			indexUsable = false
			continue
		}
		if bracketRank == 0 {
			bracketRank = pRank
		} else if pRank != bracketRank {
			crossBracketEmpty = true
		}
		val := normVal.Any()
		if normVal.Kind == FieldValueNull || val == nil || !indexValueTypeMatchesFieldValue(idx.ValueType, normVal) {
			indexUsable = false
		}
		matchedAny = true
		switch p.Op {
		case FilterOpEq:
			tightenLower(normVal, true)
			tightenUpper(normVal, true)
		case FilterOpGt:
			tightenLower(normVal, false)
		case FilterOpGte:
			tightenLower(normVal, true)
		case FilterOpLt:
			tightenUpper(normVal, false)
		case FilterOpLte:
			tightenUpper(normVal, true)
		}
	}
	if !matchedAny {
		return IndexRangeBound{}, IndexRangeBound{}, false, false
	}
	if crossBracketEmpty {
		return IndexRangeBound{}, IndexRangeBound{}, true, true
	}
	if hasLower && hasUpper {
		cmp := compareFieldValues(lowerFV, upperFV)
		if cmp > 0 || (cmp == 0 && (!lowerInc || !upperInc)) {
			return IndexRangeBound{}, IndexRangeBound{}, true, true
		}
	}
	if !indexUsable || (!hasLower && !hasUpper) {
		return IndexRangeBound{}, IndexRangeBound{}, false, false
	}
	// BSON v2 indexes require both bounds on the same BSON type bracket for
	// range scans so cross-type values aren't silently included.
	if idx.ValueType == IndexValueBSONOrderedV2 {
		if !hasLower || !hasUpper {
			return IndexRangeBound{}, IndexRangeBound{}, false, false
		}
		lr, lok := fieldValueBSONRankOf(lowerFV)
		ur, uok := fieldValueBSONRankOf(upperFV)
		if !lok || !uok || lr != ur {
			return IndexRangeBound{}, IndexRangeBound{}, false, false
		}
	}
	if hasLower {
		lower = IndexRangeBound{Value: lowerFV.Any(), Inclusive: lowerInc}
	}
	if hasUpper {
		upper = IndexRangeBound{Value: upperFV.Any(), Inclusive: upperInc}
	}
	return lower, upper, false, true
}

func singleFieldIndexTarget(idx IndexDefinition) string {
	if idx.Field != "" {
		return idx.Field
	}
	if len(idx.Components) == 1 {
		return idx.Components[0].Field
	}
	return ""
}

func isAscendingSingleFieldIndex(idx IndexDefinition, field string) bool {
	if idx.Sparse || idx.PartialFilter != nil {
		return false
	}
	if len(idx.Components) > 0 {
		if len(idx.Components) != 1 || idx.Components[0].Direction < 0 {
			return false
		}
		return field == "" || idx.Components[0].Field == field
	}
	return field == "" || idx.Field == field
}

func planCoveringCountQuery(meta CollectionMeta, filter DocumentFilter, limit int64, maxScan int) (CoveringIndexQueryRequest, bool, bool) {
	if len(filter.Predicates) == 0 || filter.hasLogicalCombinators() {
		return CoveringIndexQueryRequest{}, false, false
	}
	// All predicates must target the same field with supported range/eq operators.
	targetField := filter.Predicates[0].Field
	for _, p := range filter.Predicates {
		if p.Field != targetField {
			return CoveringIndexQueryRequest{}, false, false
		}
		if p.Op != FilterOpEq && p.Op != FilterOpGt && p.Op != FilterOpGte && p.Op != FilterOpLt && p.Op != FilterOpLte {
			return CoveringIndexQueryRequest{}, false, false
		}
	}
	for _, idx := range meta.Indexes {
		if shouldDedupeIndexDocumentIDs(idx, meta.Options) || !isAscendingSingleFieldIndex(idx, targetField) {
			continue
		}
		lower, upper, empty, ok := intersectSingleFieldIndexPredicates(idx, filter.Predicates, true)
		if !ok {
			continue
		}
		if empty {
			return CoveringIndexQueryRequest{}, true, true
		}
		return CoveringIndexQueryRequest{
			IndexName:      idx.Name,
			Kind:           CoveringIndexQueryCount,
			Lower:          lower,
			Upper:          upper,
			Limit:          int(limit),
			MaxScanEntries: int64(maxScan),
		}, false, true
	}
	return CoveringIndexQueryRequest{}, false, false
}

func planCoveringDistinctQuery(meta CollectionMeta, field string, filter DocumentFilter, limit int, maxScan int) (CoveringIndexQueryRequest, bool, bool) {
	// Case 1: Empty filter and a single-field non-sparse/non-multikey BSONOrderedV2
	// index on field (legacy typed indexes omit explicit null / mismatched-type values).
	if filter.IsEmpty() {
		for _, idx := range meta.Indexes {
			if shouldDedupeIndexDocumentIDs(idx, meta.Options) || !isAscendingSingleFieldIndex(idx, field) {
				continue
			}
			_, nonNullTyped := RowSchemaTypedIndexColumnInfo(meta, field, idx.ValueType)
			if idx.ValueType == IndexValueBSONOrderedV2 || nonNullTyped {
				return CoveringIndexQueryRequest{
					IndexName:       idx.Name,
					Kind:            CoveringIndexQueryDistinct,
					Lower:           IndexRangeBound{Unbounded: true},
					Upper:           IndexRangeBound{Unbounded: true},
					TargetComponent: 0,
					Limit:           limit,
					MaxScanEntries:  int64(maxScan),
				}, false, true
			}
		}
		return CoveringIndexQueryRequest{}, false, false
	}
	if filter.hasLogicalCombinators() {
		return CoveringIndexQueryRequest{}, false, false
	}

	// Case 2: All filter predicates target field itself and are covered by a
	// single-field index on field.
	if countReq, empty, ok := planCoveringCountQuery(meta, filter, 0, maxScan); ok {
		if filter.Predicates[0].Field == field {
			if empty {
				return CoveringIndexQueryRequest{}, true, true
			}
			countReq.Kind = CoveringIndexQueryDistinct
			countReq.TargetComponent = 0
			countReq.Limit = limit
			return countReq, false, true
		}
	}

	// Case 3: Compound index where leading equality predicates form Prefix and
	// the next component is field.
	eqByField := make(map[string]FieldValue, len(filter.Predicates))
	for _, p := range filter.Predicates {
		if p.Op != FilterOpEq {
			return CoveringIndexQueryRequest{}, false, false
		}
		normVal, normOK := normalizeScalarFieldValue(p.Value)
		if !normOK {
			return CoveringIndexQueryRequest{}, false, false
		}
		if prev, exists := eqByField[p.Field]; exists && !fieldValuesEqual(prev, normVal) {
			return CoveringIndexQueryRequest{}, true, true
		}
		eqByField[p.Field] = normVal
	}
	for _, idx := range meta.Indexes {
		if len(idx.Components) < len(eqByField)+1 || shouldDedupeIndexDocumentIDs(idx, meta.Options) || idx.Sparse || idx.PartialFilter != nil || idx.ValueType != IndexValueBSONOrderedV2 {
			continue
		}
		prefix := make([]any, 0, len(eqByField))
		matched := true
		for i := 0; i < len(eqByField); i++ {
			comp := idx.Components[i]
			if comp.Direction < 0 {
				matched = false
				break
			}
			fv, ok := eqByField[comp.Field]
			if !ok {
				matched = false
				break
			}
			val := fv.Any()
			if fv.Kind == FieldValueNull || val == nil {
				matched = false
				break
			}
			prefix = append(prefix, val)
		}
		if !matched {
			continue
		}
		if idx.Components[len(eqByField)].Field != field || idx.Components[len(eqByField)].Direction < 0 {
			continue
		}
		return CoveringIndexQueryRequest{
			IndexName:       idx.Name,
			Kind:            CoveringIndexQueryDistinct,
			Prefix:          prefix,
			Lower:           IndexRangeBound{Unbounded: true},
			Upper:           IndexRangeBound{Unbounded: true},
			TargetComponent: len(eqByField),
			Limit:           limit,
			MaxScanEntries:  int64(maxScan),
		}, false, true
	}
	return CoveringIndexQueryRequest{}, false, false
}

func coveringIndexValueToFieldValueForFormat(format DocumentFormat, cv CoveringIndexValue) (FieldValue, bool) {
	if format != DocumentFormatBSON {
		if cv.IsBSONTimestamp || cv.IsTime || cv.IsObjectID {
			return FieldValue{}, false
		}
		if cv.IsDecimal {
			if iv, ok := parseCanonicalDecimalInt64(cv.Decimal); ok {
				return FieldInt64(iv), true
			}
			if fv, err := strconv.ParseFloat(cv.Decimal, 64); err == nil && !math.IsNaN(fv) && !math.IsInf(fv, 0) {
				return FieldFloat64(fv), true
			}
			return FieldValue{}, false
		}
		switch cv.Kind {
		case ProjectedScalarNull:
			return FieldNull(), true
		case ProjectedScalarBool:
			return FieldBool(cv.Bool), true
		case ProjectedScalarInt64:
			return FieldInt64(cv.Int64), true
		case ProjectedScalarUint64:
			if cv.Uint64 <= math.MaxInt64 {
				return FieldInt64(int64(cv.Uint64)), true
			}
			return FieldFloat64(float64(cv.Uint64)), true
		case ProjectedScalarFloat64:
			if math.IsNaN(cv.Float64) || math.IsInf(cv.Float64, 0) {
				return FieldValue{}, false
			}
			return FieldFloat64(cv.Float64), true
		case ProjectedScalarString:
			return FieldString(cv.String), true
		case ProjectedScalarBytes:
			return FieldBinary([]byte(cv.String)), true
		default:
			return FieldValue{}, false
		}
	}
	if cv.IsBSONTimestamp {
		return FieldTimestamp(cv.TimestampT, cv.TimestampI), true
	}
	if cv.IsTime {
		return FieldDateTime(cv.Timestamp), true
	}
	if cv.IsObjectID {
		var oid [12]byte
		if decoded, err := hex.DecodeString(cv.String); err == nil && len(decoded) == 12 {
			copy(oid[:], decoded)
			return FieldObjectID(oid), true
		}
		return FieldString(cv.String), true
	}
	if cv.IsDecimal {
		if d, err := bson.ParseDecimal128(cv.Decimal); err == nil {
			h, l := d.GetBytes()
			return FieldRawBSON(byte(bson.TypeDecimal128), bsoncore.AppendDecimal128(nil, h, l)), true
		}
		if iv, err := strconv.ParseInt(cv.Decimal, 10, 64); err == nil {
			return FieldInt64(iv), true
		}
		if fv, err := strconv.ParseFloat(cv.Decimal, 64); err == nil {
			return FieldFloat64(fv), true
		}
	}
	switch cv.Kind {
	case ProjectedScalarNull:
		return FieldNull(), true
	case ProjectedScalarBool:
		return FieldBool(cv.Bool), true
	case ProjectedScalarInt64:
		return FieldInt64(cv.Int64), true
	case ProjectedScalarUint64:
		if cv.Uint64 <= math.MaxInt64 {
			return FieldInt64(int64(cv.Uint64)), true
		}
		return FieldFloat64(float64(cv.Uint64)), true
	case ProjectedScalarFloat64:
		return FieldFloat64(cv.Float64), true
	case ProjectedScalarString:
		return FieldString(cv.String), true
	case ProjectedScalarBytes:
		return FieldBinary([]byte(cv.String)), true
	default:
		return FieldNull(), true
	}
}

func extractStoredDistinctValues(format DocumentFormat, current []byte, field string, mat *StoredDocumentJSONMaterializer, jsonScratch *[]byte) []FieldValue {
	switch format {
	case DocumentFormatBSON:
		return extractBSONDistinctValues(current, field)
	case DocumentFormatTemplateV1:
		if mat == nil {
			return nil
		}
		if vals, ok := extractTemplateV1DistinctValues(current, field, mat.activeTemplateV1Resolver()); ok {
			return vals
		}
		raw, err := mat.MaterializeJSONInto((*jsonScratch)[:0], current)
		if err != nil {
			return nil
		}
		*jsonScratch = raw
		return extractJSONDistinctValues(raw, field)
	default:
		return extractJSONDistinctValues(current, field)
	}
}

func extractTemplateV1DistinctValues(raw []byte, field string, resolver templateV1Resolver) ([]FieldValue, bool) {
	root, err := parseTemplateV1StoredDocument(raw)
	if err != nil {
		return nil, false
	}
	segs := strings.Split(field, ".")
	if len(segs) == 0 {
		return nil, false
	}
	rawVal, found, err := templateV1ObjectFieldValue(root, segs[0], resolver)
	if err != nil || !found || len(rawVal) == 0 {
		return nil, false
	}
	pos := 0
	cur, err := decodeTemplateV1Value(rawVal, &pos, resolver)
	if err != nil {
		return nil, false
	}
	for _, seg := range segs[1:] {
		if obj, ok := cur.(map[string]any); ok {
			next, exists := obj[seg]
			if !exists {
				return nil, false
			}
			cur = next
			continue
		}
		if arr, ok := cur.([]any); ok && len(seg) >= 3 && seg[0] == '[' && seg[len(seg)-1] == ']' {
			idx, err := strconv.Atoi(seg[1 : len(seg)-1])
			if err != nil || idx < 0 || idx >= len(arr) {
				return nil, false
			}
			cur = arr[idx]
			continue
		}
		return nil, false
	}
	if b, ok := cur.([]byte); ok {
		return []FieldValue{FieldBinary(bytes.Clone(b))}, true
	}
	arr, ok := cur.([]any)
	if !ok {
		return nil, false
	}
	hasBytes := false
	for _, el := range arr {
		if _, isBytes := el.([]byte); isBytes {
			hasBytes = true
			break
		}
	}
	if !hasBytes {
		return nil, false
	}
	out := make([]FieldValue, 0, len(arr))
	for _, el := range arr {
		if b, isBytes := el.([]byte); isBytes {
			out = append(out, FieldBinary(bytes.Clone(b)))
			continue
		}
		encoded, err := json.Marshal(el)
		if err != nil {
			return nil, false
		}
		val, dt, _, err := jsonparser.Get(encoded)
		if err != nil {
			return nil, false
		}
		if fv, ok := jsonRawToFieldValue(val, dt); ok {
			out = append(out, fv)
		}
	}
	return out, true
}

func extractBSONDistinctValues(raw []byte, field string) []FieldValue {
	segs := strings.Split(field, ".")
	val, err := bson.Raw(raw).LookupErr(segs...)
	if err != nil {
		return nil
	}
	if val.Type == bson.TypeArray {
		elems, err := val.Array().Values()
		if err != nil {
			return nil
		}
		out := make([]FieldValue, 0, len(elems))
		for _, el := range elems {
			if fv, ok := bsonCoreValueToFieldValue(bsoncore.Value{Type: bsoncore.Type(el.Type), Data: el.Value}); ok {
				out = append(out, fv)
			}
		}
		return out
	}
	if fv, ok := bsonCoreValueToFieldValue(bsoncore.Value{Type: bsoncore.Type(val.Type), Data: val.Value}); ok {
		return []FieldValue{fv}
	}
	return nil
}

func extractJSONDistinctValues(raw []byte, field string) []FieldValue {
	segs := strings.Split(field, ".")
	val, dt, _, err := jsonparser.Get(raw, segs...)
	if err != nil {
		return nil
	}
	if dt == jsonparser.Array {
		var out []FieldValue
		_, _ = jsonparser.ArrayEach(val, func(elem []byte, elemType jsonparser.ValueType, _ int, _ error) {
			if fv, ok := jsonRawToFieldValue(elem, elemType); ok {
				out = append(out, fv)
			}
		})
		return out
	}
	if fv, ok := jsonRawToFieldValue(val, dt); ok {
		return []FieldValue{fv}
	}
	return nil
}

func fieldValuesEqual(a, b FieldValue) bool {
	aNorm, aOK := normalizeScalarFieldValue(a)
	bNorm, bOK := normalizeScalarFieldValue(b)
	if !aOK || !bOK {
		return false
	}
	a, b = aNorm, bNorm
	// Compare numeric values canonically first so Decimal128 values with
	// different scales (e.g. 1.0 vs 1.00) and cross-type numbers agree with
	// IndexValueBSONOrderedV2.
	if isNumericFieldValue(a) && isNumericFieldValue(b) {
		if a.Kind == b.Kind && (a.Kind == FieldValueInt32 || a.Kind == FieldValueInt64) {
			return a.Int64 == b.Int64
		}
		return compareFieldValues(a, b) == 0
	}
	if a.Kind == b.Kind {
		switch a.Kind {
		case FieldValueNull:
			return true
		case FieldValueBool:
			return a.Bool == b.Bool
		case FieldValueDateTime:
			return a.Int64 == b.Int64
		case FieldValueString:
			return a.Str == b.Str
		case FieldValueBytes, FieldValueRawJSON:
			return string(a.Bytes) == string(b.Bytes)
		case FieldValueTimestamp:
			return a.TimestampT == b.TimestampT && a.TimestampI == b.TimestampI
		case FieldValueObjectID:
			return a.ObjectID == b.ObjectID
		case FieldValueRawBSON:
			return a.BSONType == b.BSONType && string(a.Bytes) == string(b.Bytes)
		}
	}
	return false
}

func isNumericFieldValue(v FieldValue) bool {
	norm, ok := normalizeScalarFieldValue(v)
	if !ok {
		return false
	}
	return norm.Kind == FieldValueInt32 || norm.Kind == FieldValueInt64 || norm.Kind == FieldValueFloat64 ||
		(norm.Kind == FieldValueRawBSON && bsoncore.Type(norm.BSONType) == bsoncore.TypeDecimal128)
}

// RowSchemaTypedIndexColumnInfo reports whether meta.Options.RowSchema declares
// field with a strict RowColumnType matching the single-type secondary index
// value type vt, and whether that column is declared non-nullable.
//
// Single-type secondary indexes (IndexValueInt64, IndexValueDouble,
// IndexValueBool, IndexValueString) omit NULL, missing, and wrong-type rows
// even when Sparse is false. Covering queries can rely on completeness without
// a NULL-excluding filter only when matchesType && notNull is true.
func RowSchemaTypedIndexColumnInfo(meta CollectionMeta, field string, vt IndexValueType) (matchesType bool, notNull bool) {
	if meta.Options.RowSchema == nil || field == "" {
		return false, false
	}
	var wantType RowColumnType
	switch vt {
	case IndexValueInt64:
		wantType = RowColInt64
	case IndexValueDouble:
		wantType = RowColFloat64
	case IndexValueBool:
		wantType = RowColBool
	case IndexValueString:
		wantType = RowColString
	default:
		return false, false
	}
	for _, col := range meta.Options.RowSchema.Columns {
		if col.Name == field {
			if col.Type != wantType {
				return false, false
			}
			return true, !col.Nullable
		}
	}
	return false, false
}

// PrimaryKeyRangeScanOptions configures Collection.ScanBorrowedDocumentsRangeFunc.
type PrimaryKeyRangeScanOptions struct {
	Start          []byte
	HasStart       bool
	StartInclusive bool
	End            []byte
	HasEnd         bool
	EndInclusive   bool
	Reverse        bool
}

func primaryKeyRangeScanBounds(opts PrimaryKeyRangeScanOptions) (startBound, endBound []byte, empty bool) {
	if opts.HasEnd && !opts.EndInclusive && len(opts.End) == 0 {
		return nil, nil, true
	}
	if opts.HasStart && opts.HasEnd {
		cmp := bytes.Compare(opts.Start, opts.End)
		if cmp > 0 || (cmp == 0 && (!opts.StartInclusive || !opts.EndInclusive)) {
			return nil, nil, true
		}
	}
	if opts.HasStart {
		if opts.StartInclusive {
			startBound = opts.Start
		} else {
			startBound = make([]byte, len(opts.Start)+1)
			copy(startBound, opts.Start)
			startBound[len(opts.Start)] = 0x00
		}
	}
	if opts.HasEnd {
		if opts.EndInclusive {
			endBound = make([]byte, len(opts.End)+1)
			copy(endBound, opts.End)
			endBound[len(opts.End)] = 0x00
		} else {
			endBound = opts.End
		}
	}
	return startBound, endBound, false
}

// ScanBorrowedDocumentsRangeFunc visits live primary collection documents whose
// IDs fall within the bounded range described by opts, in ascending ID order
// (or descending ID order when opts.Reverse is true), without scanning keys
// outside the requested range.
//
// BorrowedDocumentRecord.ID and BorrowedDocumentRecord.Document are borrowed
// views valid only until fn returns. Callers must not mutate or retain either
// slice, and must not reenter Collection from within fn.
func (c *Collection) ScanBorrowedDocumentsRangeFunc(opts PrimaryKeyRangeScanOptions, maxDocuments int, fn func(BorrowedDocumentRecord) (bool, error)) (bool, error) {
	if c.RLSEnabled() {
		return false, ErrRLSMissingPrincipal
	}
	if c != nil && columnStoreOmitPrimaryKeyIndex(c.currentMeta()) {
		return false, ErrPrimaryKeyIndexOmitted
	}
	return c.scanBorrowedDocumentsRangeFuncUnchecked(opts, maxDocuments, fn)
}

// ScanBorrowedDocumentsRangeFuncContext is the context-aware form of
// ScanBorrowedDocumentsRangeFunc that enforces RLS when enabled.
func (c *Collection) ScanBorrowedDocumentsRangeFuncContext(ctx context.Context, opts PrimaryKeyRangeScanOptions, maxDocuments int, fn func(BorrowedDocumentRecord) (bool, error)) (bool, error) {
	if c != nil && columnStoreOmitPrimaryKeyIndex(c.currentMeta()) {
		return false, ErrPrimaryKeyIndexOmitted
	}
	if !c.RLSEnabled() {
		return c.scanBorrowedDocumentsRangeFuncUnchecked(opts, maxDocuments, fn)
	}
	p, policy, bypass, err := c.ResolveRLSPrincipal(ctx)
	if err != nil {
		return false, err
	}
	if bypass {
		return c.scanBorrowedDocumentsRangeFuncUnchecked(opts, maxDocuments, fn)
	}
	format := c.rlsDocFormat()
	var mat *StoredDocumentJSONMaterializer
	if format == DocumentFormatTemplateV1 {
		mat, err = c.NewStoredDocumentJSONMaterializer()
		if err != nil {
			return false, err
		}
		defer func() { _ = mat.Close() }()
	}
	var jsonScratch []byte
	return c.scanBorrowedDocumentsRangeFuncUnchecked(opts, maxDocuments, func(rec BorrowedDocumentRecord) (bool, error) {
		allowed, rlsErr := c.checkRLSReadWithMaterializer(ctx, p, policy, format, rec.Document, mat, &jsonScratch)
		if rlsErr != nil {
			return false, rlsErr
		}
		if !allowed {
			return true, nil
		}
		return fn(rec)
	})
}

func (c *Collection) scanBorrowedDocumentsRangeFuncUnchecked(opts PrimaryKeyRangeScanOptions, maxDocuments int, fn func(BorrowedDocumentRecord) (bool, error)) (bool, error) {
	if c == nil {
		return false, errCollectionNil
	}
	if maxDocuments <= 0 {
		return false, errors.New("collections: max documents must be positive")
	}
	if fn == nil {
		return false, errors.New("collections: scan callback is nil")
	}
	startBound, endBound, empty := primaryKeyRangeScanBounds(opts)
	if empty {
		return false, nil
	}
	if c.nativeJSON != nil {
		return c.nativeScanBorrowedDocumentsRange(startBound, endBound, opts.Reverse, maxDocuments, fn)
	}
	if c.db == nil {
		return false, errCollectionDBNil
	}
	var scanStats CollectionDocumentScanStats
	defer func() { c.setLastDocumentScanStats(scanStats) }()
	if err := c.flushBufferedWrites(); err != nil {
		return false, err
	}
	snap := c.db.AcquireSnapshot()
	if snap == nil {
		return false, backenddb.ErrClosed
	}
	defer func() { _ = snap.Close() }()
	catalog, err := c.catalogForSnapshot(snap)
	if err != nil {
		return false, err
	}
	if catalog == nil {
		return false, errCollectionNotFound
	}
	var it iterator.UnsafeIterator
	if opts.Reverse {
		it, err = collectionReverseIteratorAtCatalogRoot(snap, catalog, collectionPrimaryRootName(catalog.meta.Name), startBound, endBound, false)
	} else {
		it, err = collectionIteratorAtCatalogRoot(snap, catalog, collectionPrimaryRootName(catalog.meta.Name), startBound, endBound, false)
	}
	if err != nil {
		return false, err
	}
	if it == nil {
		return false, nil
	}
	defer func() { _ = it.Close() }()
	if columnStoreCanReconstructDocument(catalog.meta) {
		delegate := func(rec DocumentRecord) (bool, error) {
			return fn(BorrowedDocumentRecord{ID: rec.ID, Document: rec.Document})
		}
		scanStats.GenericFallback = true
		return c.scanDocumentsFuncWithColumnReconstruction(snap, catalog, it, maxDocuments, delegate, &scanStats)
	}
	truncated := false
	scanned := 0
	for it.Valid() {
		if it.IsDeleted() {
			it.Next()
			continue
		}
		id := it.UnsafeKey()
		if len(startBound) > 0 && bytes.Compare(id, startBound) < 0 {
			if opts.Reverse {
				break
			}
			it.Next()
			continue
		}
		if len(endBound) > 0 && bytes.Compare(id, endBound) >= 0 {
			if !opts.Reverse {
				break
			}
			it.Next()
			continue
		}
		if scanned >= maxDocuments {
			truncated = true
			break
		}
		doc := it.UnsafeValue()
		if doc == nil {
			if err := it.Error(); err != nil {
				return false, err
			}
		}
		scanned++
		next, err := fn(BorrowedDocumentRecord{
			ID:       id,
			Document: doc,
		})
		if err != nil {
			return false, err
		}
		if !next {
			return false, nil
		}
		it.Next()
	}
	if err := it.Error(); err != nil {
		return false, err
	}
	return truncated, nil
}

// PrimaryKeyRangeCursor streams live borrowed primary documents over a single
// snapshot and iterator without reopening snapshots or re-seeking between pages.
// Callers must always call Close when finished.
type PrimaryKeyRangeCursor struct {
	collection *Collection
	snap       *backenddb.Snapshot
	it         iterator.UnsafeIterator
	startBound []byte
	endBound   []byte
	reverse    bool
	started    bool
	done       bool
	closed     bool
}

// OpenPrimaryKeyRangeCursor opens a single-snapshot cursor over live primary
// documents in opts. Returns (nil, nil) when the range is empty or when the
// collection requires native or column-reconstructed scanning (callers should
// fall back to ScanBorrowedDocumentsRangeFunc).
func (c *Collection) OpenPrimaryKeyRangeCursor(opts PrimaryKeyRangeScanOptions) (*PrimaryKeyRangeCursor, error) {
	if c.RLSEnabled() {
		return nil, ErrRLSMissingPrincipal
	}
	if c == nil {
		return nil, errCollectionNil
	}
	startBound, endBound, empty := primaryKeyRangeScanBounds(opts)
	if empty {
		return nil, nil
	}
	if c.nativeJSON != nil {
		return nil, nil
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
	catalog, err := c.catalogForSnapshot(snap)
	if err != nil {
		_ = snap.Close()
		return nil, err
	}
	if catalog == nil {
		_ = snap.Close()
		return nil, errCollectionNotFound
	}
	if columnStoreCanReconstructDocument(catalog.meta) {
		_ = snap.Close()
		return nil, nil
	}
	ownedStart := bytes.Clone(startBound)
	ownedEnd := bytes.Clone(endBound)
	var it iterator.UnsafeIterator
	if opts.Reverse {
		it, err = collectionReverseIteratorAtCatalogRoot(snap, catalog, collectionPrimaryRootName(catalog.meta.Name), ownedStart, ownedEnd, false)
	} else {
		it, err = collectionIteratorAtCatalogRoot(snap, catalog, collectionPrimaryRootName(catalog.meta.Name), ownedStart, ownedEnd, false)
	}
	if err != nil {
		_ = snap.Close()
		return nil, err
	}
	if it == nil {
		_ = snap.Close()
		return nil, nil
	}
	return &PrimaryKeyRangeCursor{
		collection: c,
		snap:       snap,
		it:         it,
		startBound: ownedStart,
		endBound:   ownedEnd,
		reverse:    opts.Reverse,
	}, nil
}

// Next returns the next live primary document. The returned slices are borrowed
// from the underlying iterator and are only valid until the next Next or Close.
func (cur *PrimaryKeyRangeCursor) Next() (BorrowedDocumentRecord, bool, error) {
	if cur != nil && cur.collection != nil && cur.collection.RLSEnabled() {
		return BorrowedDocumentRecord{}, false, ErrRLSMissingPrincipal
	}
	if cur == nil || cur.closed || cur.done || cur.it == nil {
		return BorrowedDocumentRecord{}, false, nil
	}
	if cur.started {
		cur.it.Next()
	}
	for cur.it.Valid() {
		if cur.it.IsDeleted() {
			cur.it.Next()
			continue
		}
		id := cur.it.UnsafeKey()
		if len(cur.startBound) > 0 && bytes.Compare(id, cur.startBound) < 0 {
			if cur.reverse {
				cur.done = true
				return BorrowedDocumentRecord{}, false, nil
			}
			cur.it.Next()
			continue
		}
		if len(cur.endBound) > 0 && bytes.Compare(id, cur.endBound) >= 0 {
			if !cur.reverse {
				cur.done = true
				return BorrowedDocumentRecord{}, false, nil
			}
			cur.it.Next()
			continue
		}
		doc := cur.it.UnsafeValue()
		if doc == nil {
			if err := cur.it.Error(); err != nil {
				cur.done = true
				return BorrowedDocumentRecord{}, false, err
			}
		}
		cur.started = true
		return BorrowedDocumentRecord{ID: id, Document: doc}, true, nil
	}
	cur.done = true
	if err := cur.it.Error(); err != nil {
		return BorrowedDocumentRecord{}, false, err
	}
	return BorrowedDocumentRecord{}, false, nil
}

// Close releases the underlying iterator and snapshot. Safe to call multiple times.
func (cur *PrimaryKeyRangeCursor) Close() error {
	if cur == nil || cur.closed {
		return nil
	}
	cur.closed = true
	cur.done = true
	var err error
	if cur.it != nil {
		err = errors.Join(err, cur.it.Close())
		cur.it = nil
	}
	if cur.snap != nil {
		err = errors.Join(err, cur.snap.Close())
		cur.snap = nil
	}
	return err
}

func (c *Collection) nativeScanBorrowedDocumentsRange(startBound, endBound []byte, reverse bool, maxDocuments int, fn func(BorrowedDocumentRecord) (bool, error)) (truncated bool, resultErr error) {
	if c.manager.isClosing() {
		return false, backenddb.ErrClosed
	}
	read, err := c.nativeJSON.Capture(c.name)
	if err != nil {
		return false, err
	}
	defer func() { resultErr = errors.Join(resultErr, read.Close()) }()
	return read.scanBorrowedDocumentsPKRange(startBound, endBound, reverse, maxDocuments, fn)
}

func (r *NativeJSONRead) scanBorrowedDocumentsPKRange(startBound, endBound []byte, reverse bool, maxDocuments int, fn func(BorrowedDocumentRecord) (bool, error)) (truncated bool, resultErr error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.capture == nil || r.failure != nil || r.closing || r.visits == ^uint32(0) {
		return false, backenddb.ErrClosed
	}
	if r.domain.domain == nil {
		return false, nil
	}
	if len(startBound) > page.PageSize || len(endBound) > page.PageSize {
		return false, memtable.ErrCOWCapacity
	}
	const initialValueScratchCap = 512
	valueScratchCharge := memtable.COWAllocationCharge(initialValueScratchCap)
	charge := memtable.COWAllocationCharge(page.PageSize+1) +
		memtable.COWAllocationCharge(uint64(unsafe.Sizeof(nativeDomainCursor{}))) +
		memtable.COWAllocationCharge(2*uint64(unsafe.Sizeof(uintptr(0)))) +
		valueScratchCharge
	if reverse {
		charge += memtable.COWAllocationCharge(uint64(unsafe.Sizeof(nativeDomainReadScratch{})))
	}
	lease, err := r.capture.NativeAllocator().AdmitNativeBytes(charge)
	if err != nil {
		return false, err
	}
	operation := func() (truncated bool, operationErr error) {
		cursor := make([]byte, page.PageSize+1)
		valueScratch := make([]byte, 0, initialValueScratchCap)
		var start, curEnd []byte
		if reverse {
			start = startBound
			if len(endBound) != 0 {
				n := copy(cursor, endBound)
				curEnd = cursor[:n]
			}
		} else {
			curEnd = endBound
			if len(startBound) != 0 {
				n := copy(cursor, startBound)
				start = cursor[:n]
			}
		}
		physical := nativeDomainCursor{read: r.domain}
		var reverseScratch *nativeDomainReadScratch
		if reverse {
			reverseScratch = &nativeDomainReadScratch{}
		}
		defer func() {
			operationErr = errors.Join(operationErr, physical.close())
			cursor, start, curEnd, valueScratch, reverseScratch = nil, nil, nil, nil, nil
		}()
		admit := func(n uint64) error {
			if n > ^uint64(0)-charge {
				return memtable.ErrCOWCapacity
			}
			if err := lease.Resize(charge + n); err != nil {
				return err
			}
			charge += n
			return nil
		}
		readLeaf := r.cursorReadLeaf()
		typed := nativeTypedMeta(r.meta)
		reconstruct := nativeScanNeedsReconstruct(r.meta, typed)
		physicalValInto, hasValInto := r.capture.(nativePhysicalValueIntoReader)
		scanned := 0
		forward := false
		doneReverse := false
		for !doneReverse {
			if r.closing || r.capture == nil || r.failure != nil {
				return false, backenddb.ErrClosed
			}
			var entry node.LeafEntry
			var found bool
			if reverse {
				entry, found, err = r.domain.seek(start, curEnd, reverseScratch, readLeaf, true, nil)
			} else {
				entry, found, err = physical.read.seekWithCursor(start, nil, nil, readLeaf, false, nil, &physical, forward, admit)
			}
			if err != nil || !found {
				return false, err
			}
			if !reverse && len(curEnd) > 0 && bytes.Compare(entry.Key, curEnd) >= 0 {
				return false, nil
			}
			if reverse && len(start) > 0 && bytes.Compare(entry.Key, start) < 0 {
				return false, nil
			}
			if entry.Flags&node.FlagTombstone == 0 && scanned == maxDocuments {
				return true, nil
			}
			if len(entry.Key) >= len(cursor) {
				return false, memtable.ErrCOWCapacity
			}
			n := copy(cursor, entry.Key)
			if reverse {
				curEnd = cursor[:n]
				if n == 0 {
					doneReverse = true
				}
			} else {
				cursor[n] = 0
				start = cursor[:n+1]
				forward = true
			}
			if entry.Flags&node.FlagTombstone != 0 {
				continue
			}
			id := cursor[:n]
			var doc []byte
			var handled bool
			doc, handled, err = r.pendingTypedValueLocked(id, typed, nil)
			if err != nil {
				return false, err
			}
			if !handled {
				if !reconstruct {
					if entry.Flags&node.FlagPointer != 0 {
						if hasValInto {
							var val []byte
							val, err = physicalValInto.NativeValueAtPointerInto(entry.ValuePtr, valueScratch[:0], nil)
							if err != nil {
								return false, err
							}
							if newCharge := memtable.COWAllocationCharge(uint64(cap(val))); newCharge > valueScratchCharge {
								if err := admit(newCharge - valueScratchCharge); err != nil {
									return false, err
								}
								valueScratchCharge = newCharge
							}
							valueScratch = val
							doc = val
						} else {
							doc, err = r.readValue(entry.ValuePtr, nil)
							if err != nil {
								return false, err
							}
						}
					} else {
						doc = entry.Value
					}
				} else {
					doc, err = r.materializeEntryLocked(id, entry, false, nil, true)
					if err != nil {
						return false, err
					}
				}
			}
			entry = node.LeafEntry{}
			scanned++
			next, err := fn(BorrowedDocumentRecord{ID: id, Document: doc})
			doc = nil
			if err != nil || !next {
				return false, err
			}
		}
		return false, nil
	}
	truncated, resultErr = operation()
	operation = nil
	lease.Close()
	return truncated, resultErr
}
