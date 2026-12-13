package collections

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/snissn/gomap/TreeDB/internal/typedcolumn"
)

// ProjectedColumnKind identifies the decoded Go slice representation carried
// by a ProjectedColumnSlice.
type ProjectedColumnKind uint8

const (
	ProjectedColumnUnknown ProjectedColumnKind = iota
	ProjectedColumnInt64
	ProjectedColumnFloat64
	ProjectedColumnBool
	ProjectedColumnString
	ProjectedColumnBytes
)

func projectedColumnKindForValueType(vt ColumnStoreValueType) ProjectedColumnKind {
	switch vt {
	case ColumnStoreValueInt64,
		ColumnStoreValueInt32,
		ColumnStoreValueInt16,
		ColumnStoreValueInt8,
		ColumnStoreValueUint64,
		ColumnStoreValueUint32,
		ColumnStoreValueUint16,
		ColumnStoreValueUint8:
		return ProjectedColumnInt64
	case ColumnStoreValueDouble, ColumnStoreValueFloat32:
		return ProjectedColumnFloat64
	case ColumnStoreValueBool:
		return ProjectedColumnBool
	case ColumnStoreValueString:
		return ProjectedColumnString
	default:
		return ProjectedColumnUnknown
	}
}

// ProjectedColumnSlice holds one decoded column for a columnar part batch.
// Exactly one value slice (or DictBytes+DictArena+DictOffsets+DictCodes, or
// Dict+DictCodes) is populated according to Kind. On the pointer-free flat
// dictionary fast path, DictBytes, DictArena, and DictOffsets are populated
// without materializing a redundant Dict []string slice. Valid is nil when
// every row in the batch is present and non-null.
type ProjectedColumnSlice struct {
	Name         string
	Kind         ProjectedColumnKind
	Int64s       []int64
	Float64s     []float64
	Bools        []bool
	Strings      []string
	Bytes        [][]byte
	Dict         []string
	DictBytes    [][]byte
	DictArena    []byte   // contiguous backing bytes for DictBytes when non-nil
	DictOffsets  []uint32 // len(DictBytes)+1 byte offsets into DictArena: DictBytes[i] == DictArena[DictOffsets[i]:DictOffsets[i+1]]
	DictCodes    []int64
	DictAllASCII bool // true when every byte in the dictionary values is 7-bit ASCII (< 0x80)
	Valid        []bool
	Missing      []bool // nil when no row in the batch is missing
}

// ProjectedColumnBatch is a batch of projected columnar slices for one physical
// typedcolumn part. Buffers may be owned by the worker and reused across
// batches or backed by read-only shared block-cache slices; callers must never
// mutate any slice in batch and must copy any bytes/strings retained past the
// callback return.
type ProjectedColumnBatch struct {
	Rows       int
	Columns    []ProjectedColumnSlice
	Visible    []bool   // nil when all rows in the batch are visible (insert-only)
	DocIDs     [][]byte // populated only when ColumnarBatchScanOptions.IncludeDocIDs is true
	PartIdx    int
	Granules   int
	Generation uint64
	PartID     uint64
}

// ColumnarBatchScanOptions controls parallel projected columnar scanning.
type ColumnarBatchScanOptions struct {
	Workers        int
	ReadIntegrity  ColumnAssetReadIntegrity
	IncludeDocIDs  bool
	ZonePredicates []ColumnZonePredicate
	TopKBound      *ColumnTopKBound
	// OrderByZoneColumn, when non-empty, orders candidate typed_column_part
	// tasks by their integer zone-map Min (when OrderByZoneDesc is false) or
	// Max (when OrderByZoneDesc is true) before dispatching to workers. Parts
	// without zone stats (and parts with NULL/Missing values when
	// OrderByZoneNullsLast is false) are placed first so correctness is always
	// preserved. When OrderByZoneColumn is empty and TopKBound is set, the scan
	// automatically orders by TopKBound.Column using TopKBound.Desc and
	// conservative NULLS FIRST semantics.
	OrderByZoneColumn    string
	OrderByZoneDesc      bool
	OrderByZoneNullsLast bool
	// SkipStringDictMaterialization skips populating ProjectedColumnSlice.Dict
	// ([]string) when a pointer-free flat dictionary (DictBytes + DictArena +
	// DictOffsets) is available. Callers that consume DictBytes or
	// DictArena/DictOffsets directly can enable this to avoid per-part []string
	// header writes and GC write barriers.
	SkipStringDictMaterialization bool
	// SkipDictBytesMaterialization skips populating ProjectedColumnSlice.DictBytes
	// ([][]byte) when a uint32 flat dictionary (DictArena + DictOffsets) is
	// available. Callers that consume DictArena/DictOffsets directly can enable
	// both SkipStringDictMaterialization and SkipDictBytesMaterialization for
	// O(1) zero-copy, allocation-free dictionary attachment.
	SkipDictBytesMaterialization bool
}

// ColumnarBatchScanStats summarizes a completed parallel projected columnar scan.
type ColumnarBatchScanStats struct {
	RowsScanned     int64
	VisibleRows     int64
	GranulesScanned int64
	GranulesPruned  int64
	PartsTotal      int64
	PartsScanned    int64
	PartsPruned     int64
}

// HasPreparedQueryReadyColumnGeneration reports whether the collection already
// has a prepared query-ready (QRBG) generation cached in memory. Callers can
// use this to prefer direct parallel typed_column_part scans over triggering an
// on-the-fly QRBG build on ad-hoc high-cardinality GROUP BY queries.
func (c *Collection) HasPreparedQueryReadyColumnGeneration() bool {
	if c == nil {
		return false
	}
	if c.hasCollectionQueryReadyGenerationCache() {
		return true
	}
	state := queryReadyAutoStateFor(c)
	state.mu.Lock()
	ready := state.valid
	state.mu.Unlock()
	return ready
}

// ColumnarProjectedScanSupportsType reports whether a declared typed-storage
// value type can be projected directly by ScanProjectedColumnsParallel.
func ColumnarProjectedScanSupportsType(vt ColumnStoreValueType) bool {
	return projectedColumnKindForValueType(vt) != ProjectedColumnUnknown
}

// ColumnarZoneOrderSupportsField reports whether a declared typed-storage field
// supports integer min/max zone-map part ordering and dynamic Top-K pruning.
func ColumnarZoneOrderSupportsField(f TypedStorageField) bool {
	return columnMetadataAggSupportsIntStats(f.ValueType)
}

// ScanProjectedColumnsParallel scans only the requested declared typed columns
// directly from typedcolumn parts in parallel without reading primary row
// documents. It returns ErrColumnQueryPlanUnsupported fail-closed whenever the
// collection has no active typedcolumn parts, any requested column is not
// covered, or sorted-part mutation visibility is unsupported.
func (c *Collection) ScanProjectedColumnsParallel(
	ctx context.Context,
	columnNames []string,
	opts ColumnarBatchScanOptions,
	fn func(workerID int, batch *ProjectedColumnBatch) error,
) (ColumnarBatchScanStats, error) {
	if c == nil {
		return ColumnarBatchScanStats{}, errCollectionNil
	}
	if fn == nil {
		return ColumnarBatchScanStats{}, errors.New("collections: nil columnar batch visitor")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return ColumnarBatchScanStats{}, err
	}
	if c.RLSEnabled() {
		_, _, bypass, err := c.ResolveRLSPrincipal(ctx)
		if err != nil {
			return ColumnarBatchScanStats{}, err
		}
		if !bypass {
			return ColumnarBatchScanStats{}, fmt.Errorf("%w: projected column scan is disabled when RLS is enforced", ErrColumnQueryPlanUnsupported)
		}
	}

	if err := c.flushBufferedWrites(); err != nil {
		return ColumnarBatchScanStats{}, err
	}

	view, closeView, err := c.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(ctx, columnManifestScanNoSidecars())
	if closeView != nil {
		defer closeView()
	}
	if err != nil {
		if strings.Contains(err.Error(), "requires active column manifest") {
			return ColumnarBatchScanStats{}, fmt.Errorf("%w: %v", ErrColumnQueryPlanUnsupported, err)
		}
		return ColumnarBatchScanStats{}, err
	}
	if !view.ColumnStoreEnabled {
		return ColumnarBatchScanStats{}, fmt.Errorf("%w: typed storage not enabled", ErrColumnQueryPlanUnsupported)
	}
	if len(view.AssetRefs) == 0 {
		return ColumnarBatchScanStats{}, nil
	}
	if len(view.TypedColumnPartRefs) == 0 {
		return ColumnarBatchScanStats{}, fmt.Errorf("%w: no typed_column_part assets in manifest", ErrColumnQueryPlanUnsupported)
	}

	// Resolve requested column names against view.FullConfig.
	fields := columnStoreTypedColumnPartFields(view.FullConfig)
	fieldByName := make(map[string]TypedStorageField, len(fields)*2)
	for _, f := range fields {
		if f.Name != "" {
			fieldByName[f.Name] = f
		}
		if f.Path != "" {
			fieldByName[f.Path] = f
		}
	}
	resolvedNames := make([]string, len(columnNames))
	resolvedFields := make([]TypedStorageField, len(columnNames))
	for i, name := range columnNames {
		f, ok := fieldByName[name]
		if !ok {
			return ColumnarBatchScanStats{}, fmt.Errorf("%w: column %q not declared in typed storage", ErrColumnQueryPlanUnsupported, name)
		}
		if !ColumnarProjectedScanSupportsType(f.ValueType) {
			return ColumnarBatchScanStats{}, fmt.Errorf("%w: column %q value_type %q unsupported for columnar projection", ErrColumnQueryPlanUnsupported, name, f.ValueType)
		}
		colName := f.Name
		if colName == "" {
			colName = f.Path
		}
		resolvedNames[i] = colName
		resolvedFields[i] = f
	}

	refsByGeneration, err := typedColumnPhysicalQueryRefsByGeneration(view)
	if err != nil {
		return ColumnarBatchScanStats{}, fmt.Errorf("%w: %v", ErrColumnQueryPlanUnsupported, err)
	}
	if err := validateTypedColumnMultipartAssetPairing(refsByGeneration, view.AssetRefs); err != nil {
		return ColumnarBatchScanStats{}, fmt.Errorf("%w: %v", ErrColumnQueryPlanUnsupported, err)
	}

	hasSortKey := typedColumnRefsHaveSortKey(refsByGeneration)
	if opts.IncludeDocIDs && hasSortKey && view.MutationParts != 0 {
		return ColumnarBatchScanStats{}, fmt.Errorf("%w: document ID projection unsupported for sorted typed_column_part with mutations", ErrColumnQueryPlanUnsupported)
	}

	var idOnlyProjection columnPhysicalScanProjection
	if opts.IncludeDocIDs {
		idOnlyProjection.outputByColumn = make([]int, len(view.Config.Columns))
		for i := range idOnlyProjection.outputByColumn {
			idOnlyProjection.outputByColumn[i] = -1
		}
	}

	readIntegrity := opts.ReadIntegrity
	if readIntegrity == "" {
		readIntegrity = ColumnAssetReadIntegrityCachedVerify
	}

	var visState *typedColumnLatestVisibilityState
	if view.MutationParts != 0 {
		if typedColumnRefsHaveSortKey(refsByGeneration) {
			return ColumnarBatchScanStats{}, typedColumnSortedMutationVisibilityUnsupported("projected columnar scan")
		}
		visCache, err := newColumnPhysicalAssetReadCacheForView(view, readIntegrity)
		if err != nil {
			return ColumnarBatchScanStats{}, err
		}
		var visDiag TypedColumnInt64PredicateScanDiagnostics
		visState, err = buildTypedColumnLatestVisibilityState(view, &visCache, &visDiag)
		_ = visCache.close()
		if err != nil {
			return ColumnarBatchScanStats{}, fmt.Errorf("%w: visibility state: %v", ErrColumnQueryPlanUnsupported, err)
		}
	}

	tasks := make([]projectedScanPartTask, 0, len(view.AssetRefs))
	for i, physical := range view.AssetRefs {
		if physical.Reason == ColumnPublishOperationDelete {
			continue
		}
		typedRef, ok := refsByGeneration[physical.Ref.Generation]
		if !ok {
			return ColumnarBatchScanStats{}, fmt.Errorf("%w: missing typed_column_part for generation %d", ErrColumnQueryPlanUnsupported, physical.Ref.Generation)
		}
		tasks = append(tasks, projectedScanPartTask{partIdx: i, physical: physical, typedRef: typedRef})
	}
	if len(tasks) == 0 {
		return ColumnarBatchScanStats{}, nil
	}
	totalParts := len(tasks)

	workers := opts.Workers
	if workers <= 0 {
		workers = runtime.GOMAXPROCS(0)
	}
	if workers < 1 {
		workers = 1
	}
	if workers > len(tasks) {
		workers = len(tasks)
	}

	var (
		nextTask        atomic.Int64
		rowsScanned     atomic.Int64
		visibleRows     atomic.Int64
		granulesScanned atomic.Int64
		granulesPruned  atomic.Int64
		partsScanned    atomic.Int64
		partsPruned     atomic.Int64
		firstErr        error
		errOnce         sync.Once
		cancelFlag      atomic.Bool
		wg              sync.WaitGroup
	)
	setErr := func(e error) {
		if e != nil {
			errOnce.Do(func() {
				firstErr = e
				cancelFlag.Store(true)
			})
		}
	}

	var dictModes map[string]typedColumnAdapterDictionaryMode
	for i, f := range resolvedFields {
		if projectedColumnKindForValueType(f.ValueType) == ProjectedColumnString {
			if dictModes == nil {
				dictModes = make(map[string]typedColumnAdapterDictionaryMode, len(resolvedNames)+len(opts.ZonePredicates))
			}
			dictModes[resolvedNames[i]] = typedColumnAdapterDictionaryMode{ValuesByCode: true}
		}
	}
	hasStringZonePred := false
	hasNonStringZonePred := false
	for _, zp := range opts.ZonePredicates {
		if zp.IsString {
			if f, ok := fieldByName[zp.Column]; ok && projectedColumnKindForValueType(f.ValueType) == ProjectedColumnString {
				if dictModes == nil {
					dictModes = make(map[string]typedColumnAdapterDictionaryMode, len(resolvedNames)+len(opts.ZonePredicates))
				}
				name := f.Name
				if name == "" {
					name = f.Path
				}
				m := dictModes[name]
				m.ValuesByCode = true
				dictModes[name] = m
				hasStringZonePred = true
			}
		} else {
			hasNonStringZonePred = true
		}
	}
	adapterOpts := typedColumnAdapterOptions{
		Fields:          fields,
		SchemaVersion:   uint32(view.FullConfig.SchemaHash),
		DictionaryModes: dictModes,
	}

	blockCache := activeColumnBlockCache()
	allowBlockCache := blockCache != nil && readIntegrity != ColumnAssetReadIntegritySkipChecksums
	cleanRootDir := ""
	if view.ColumnAssetRootDir != "" {
		cleanRootDir = filepath.Clean(view.ColumnAssetRootDir)
	}

	// Optional min/max-first part ordering and pre-read dynamic Top-K pruning.
	zoneOrderReqCol := opts.OrderByZoneColumn
	zoneOrderDesc := opts.OrderByZoneDesc
	zoneOrderNullsLast := opts.OrderByZoneNullsLast
	if zoneOrderReqCol == "" && opts.TopKBound != nil && opts.TopKBound.Column != "" {
		zoneOrderReqCol = opts.TopKBound.Column
		zoneOrderDesc = opts.TopKBound.Desc
		zoneOrderNullsLast = false
	}
	zoneOrderColName := ""
	if zoneOrderReqCol != "" {
		if f, ok := fieldByName[zoneOrderReqCol]; ok && columnMetadataAggSupportsIntStats(f.ValueType) {
			name := f.Name
			if name == "" {
				name = f.Path
			}
			zoneOrderColName = name
		}
	}
	topKBoundColName := ""
	if opts.TopKBound != nil && opts.TopKBound.Column != "" {
		if f, ok := fieldByName[opts.TopKBound.Column]; ok {
			name := f.Name
			if name == "" {
				name = f.Path
			}
			topKBoundColName = name
		} else {
			topKBoundColName = opts.TopKBound.Column
		}
	}
	canPrePruneTopK := zoneOrderColName != "" &&
		opts.TopKBound != nil &&
		topKBoundColName == zoneOrderColName &&
		readIntegrity != ColumnAssetReadIntegrityVerify
	if zoneOrderColName != "" && len(tasks) > 1 {
		headerCacheable := readIntegrity != ColumnAssetReadIntegritySkipChecksums && view.ColumnAssetRootDir != ""
		if err := populateAndOrderProjectedPartTasksByZone(
			ctx,
			view,
			readIntegrity,
			headerCacheable,
			tasks,
			zoneOrderColName,
			zoneOrderDesc,
			zoneOrderNullsLast,
			workers,
		); err != nil {
			return ColumnarBatchScanStats{PartsTotal: int64(totalParts)}, err
		}
	}

	type projectedWorkerState struct {
		rc           columnPhysicalAssetReadCache
		rawScratch   []byte
		physScratch  []byte
		docIDArena   []byte
		docIDs       [][]byte
		batchScratch typedColumnProjectedBatchScratch
		scanDst      map[string][]int64
		scanColNames []string
		batch        ProjectedColumnBatch
	}
	newWorkerState := func() (*projectedWorkerState, error) {
		rc, err := newColumnPhysicalAssetReadCacheForView(view, readIntegrity)
		if err != nil {
			return nil, err
		}
		rc.returnViews = true
		ws := &projectedWorkerState{
			rc:      rc,
			scanDst: make(map[string][]int64, len(resolvedNames)),
			batch: ProjectedColumnBatch{
				Columns: make([]ProjectedColumnSlice, len(resolvedNames)),
			},
		}
		ws.batchScratch.skipStringDict = opts.SkipStringDictMaterialization
		ws.batchScratch.skipDictBytes = opts.SkipDictBytesMaterialization
		return ws, nil
	}
	processTask := func(workerID int, ws *projectedWorkerState, task projectedScanPartTask) bool {
		if cancelFlag.Load() || ctx.Err() != nil {
			if ctx.Err() != nil {
				setErr(ctx.Err())
			}
			return false
		}
		if canPrePruneTopK && canPruneProjectedPartTaskByTopK(task, opts.TopKBound, zoneOrderNullsLast) {
			partsPruned.Add(1)
			granulesPruned.Add(int64(task.zoneGranules))
			return true
		}

		raw, err := ws.rc.read(task.typedRef.Ref, ws.rawScratch)
		if err != nil {
			setErr(fmt.Errorf("collections: columnar scan read generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, err))
			return false
		}
		ws.rawScratch = raw

		partKey, partCacheable := columnBlockPartKeyForCleanRoot(cleanRootDir, task.typedRef.Ref)
		cacheable := allowBlockCache && partCacheable

		parsed, err := typedColumnAdapterParseProjectedPartMetadataCached(adapterOpts, view.ColumnAssetRootDir, task.typedRef.Ref, raw, opts.IncludeDocIDs && hasSortKey, cacheable)
		if err != nil {
			setErr(fmt.Errorf("collections: columnar scan parse generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, err))
			return false
		}
		part, rowCount, granuleCount := parsed.part, parsed.rowCount, parsed.granuleCount

		// Evaluate header/ColumnStats zone predicates and dynamic Top-K bounds
		// BEFORE decoding any dictionary section payload.
		if (hasNonStringZonePred || opts.TopKBound != nil) &&
			!typedColumnAdapterPartMatchesZone(part, opts.ZonePredicates, opts.TopKBound) {
			partsPruned.Add(1)
			granulesPruned.Add(int64(granuleCount))
			return true
		}

		if len(dictModes) > 0 {
			if err := typedColumnAdapterDecodeProjectedPartDictionariesCached(&parsed, adapterOpts, blockCache, partKey, cacheable); err != nil {
				setErr(fmt.Errorf("collections: columnar scan dictionaries generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, err))
				return false
			}
			if hasStringZonePred && !typedColumnAdapterPartMatchesZone(part, opts.ZonePredicates, opts.TopKBound) {
				partsPruned.Add(1)
				granulesPruned.Add(int64(granuleCount))
				return true
			}
		}

		ws.batch.Rows = rowCount
		ws.batch.PartIdx = task.partIdx
		ws.batch.Granules = granuleCount
		ws.batch.Generation = task.typedRef.Ref.Generation
		ws.batch.PartID = task.typedRef.Ref.PartID
		ws.batch.Visible = nil
		ws.batch.DocIDs = nil

		visCount := int64(rowCount)
		if visState != nil && visState.resolver != nil {
			partVisIdx, ok := visState.resolver.byGeneration[task.physical.Ref.Generation]
			if !ok {
				// Entire part was overwritten/deleted.
				rowsScanned.Add(int64(rowCount))
				partsScanned.Add(1)
				return true
			}
			partVis := &visState.resolver.parts[partVisIdx]
			if opts.IncludeDocIDs {
				ws.batch.DocIDs = partVis.DocumentIDs
			}
			if cap(ws.batch.Visible) < rowCount {
				ws.batch.Visible = make([]bool, rowCount)
			} else {
				ws.batch.Visible = ws.batch.Visible[:rowCount]
			}
			visCount = 0
			for r := 0; r < rowCount; r++ {
				v := partVis.rowVisible(r)
				ws.batch.Visible[r] = v
				if v {
					visCount++
				}
			}
			if visCount == 0 {
				rowsScanned.Add(int64(rowCount))
				partsScanned.Add(1)
				return true
			}
		}

		var keepBlock []bool
		if len(opts.ZonePredicates) > 0 && visState == nil && !opts.IncludeDocIDs {
			mask, keptBlocks, _, active := typedColumnAdapterComputeBlockMask(part, opts.ZonePredicates)
			if active {
				if keptBlocks == 0 {
					partsPruned.Add(1)
					granulesPruned.Add(int64(granuleCount))
					return true
				}
				keepBlock = mask
			}
		}

		// Decode typed columns before reading the physical TCS1 image for
		// document IDs so ReadAt/Windows/remote-asset paths that reuse
		// rc's internal scratch buffer cannot overwrite part's backing bytes.
		decodedGranules, prunedUsed, err := typedColumnAdapterDecodeProjectedBatchWithCache(part, resolvedNames, resolvedFields, ws.scanDst, &ws.scanColNames, keepBlock, &ws.batch, blockCache, partKey, cacheable, &ws.batchScratch)
		if err != nil {
			setErr(err)
			return false
		}
		if prunedUsed {
			if decodedGranules < granuleCount {
				granulesPruned.Add(int64(granuleCount - decodedGranules))
			}
			ws.batch.Granules = decodedGranules
			rowCount = ws.batch.Rows
			visCount = int64(ws.batch.Rows)
		}

		if (visState == nil || visState.resolver == nil) && opts.IncludeDocIDs {
			if task.physical.Ref.Kind != ColumnAssetKindTCS1PartImage {
				setErr(fmt.Errorf("%w: physical ref kind=%q unsupported for doc ID projection", ErrColumnQueryPlanUnsupported, task.physical.Ref.Kind))
				return false
			}
			physRaw, err := ws.rc.read(task.physical.Ref, ws.physScratch)
			if err != nil {
				setErr(fmt.Errorf("collections: columnar scan physical read generation=%d part_id=%d: %w", task.physical.Ref.Generation, task.physical.Ref.PartID, err))
				return false
			}
			ws.physScratch = physRaw
			if cap(ws.docIDs) < rowCount {
				ws.docIDs = make([][]byte, rowCount)
			} else {
				ws.docIDs = ws.docIDs[:rowCount]
				for i := range ws.docIDs {
					ws.docIDs[i] = nil
				}
			}
			ws.docIDArena = ws.docIDArena[:0]
			_, err = scanColumnPhysicalAssetRowsWithManifestOperation(physRaw, task.physical.Ref, view.CollectionName, &view.Config, idOnlyProjection, task.physical.Reason, func(row columnPhysicalScanRowView) error {
				if row.RowIndex < 0 || row.RowIndex >= rowCount {
					return fmt.Errorf("collections: columnar scan doc ID row_index=%d outside part rows=%d", row.RowIndex, rowCount)
				}
				dstIdx := row.RowIndex
				if hasSortKey && part.Part != nil {
					loc, ok := part.Part.LocatePrimaryID(int64(row.RowIndex))
					if !ok || loc.PartRow < 0 || loc.PartRow >= rowCount {
						return fmt.Errorf("collections: columnar scan missing sorted row locator for row_index=%d", row.RowIndex)
					}
					dstIdx = loc.PartRow
				}
				if len(row.ID) > 0 {
					start := len(ws.docIDArena)
					ws.docIDArena = append(ws.docIDArena, row.ID...)
					ws.docIDs[dstIdx] = ws.docIDArena[start:len(ws.docIDArena)]
				}
				return nil
			})
			if err != nil {
				setErr(fmt.Errorf("collections: columnar scan doc ID decode generation=%d part_id=%d: %w", task.physical.Ref.Generation, task.physical.Ref.PartID, err))
				return false
			}
			ws.batch.DocIDs = ws.docIDs
		}

		rowsScanned.Add(int64(rowCount))
		visibleRows.Add(visCount)
		granulesScanned.Add(int64(ws.batch.Granules))
		partsScanned.Add(1)

		if err := fn(workerID, &ws.batch); err != nil {
			setErr(err)
			return false
		}
		return true
	}

	// When dynamic Top-K zone pruning is enabled on min/max-ordered parts,
	// pre-filter any already-pruned parts and seed the best part synchronously
	// on worker 0 so its K-th cutoff can prune remaining parts before spawning
	// the full worker pool.
	var seedWS *projectedWorkerState
	defer func() {
		if seedWS != nil {
			_ = seedWS.rc.close()
		}
	}()
	if canPrePruneTopK && len(tasks) > 1 {
		if _, active := opts.TopKBound.Current(); active {
			surviving := tasks[:0]
			for _, task := range tasks {
				if canPruneProjectedPartTaskByTopK(task, opts.TopKBound, zoneOrderNullsLast) {
					partsPruned.Add(1)
					granulesPruned.Add(int64(task.zoneGranules))
					continue
				}
				surviving = append(surviving, task)
			}
			tasks = surviving
		}
		if len(tasks) > 0 {
			ws, err := newWorkerState()
			if err != nil {
				setErr(err)
				tasks = nil
			} else {
				seedWS = ws
				_ = processTask(0, seedWS, tasks[0])
				tasks = tasks[1:]
			}
		}
		if !cancelFlag.Load() && ctx.Err() == nil && len(tasks) > 0 {
			if _, active := opts.TopKBound.Current(); active {
				surviving := tasks[:0]
				for _, task := range tasks {
					if canPruneProjectedPartTaskByTopK(task, opts.TopKBound, zoneOrderNullsLast) {
						partsPruned.Add(1)
						granulesPruned.Add(int64(task.zoneGranules))
						continue
					}
					surviving = append(surviving, task)
				}
				tasks = surviving
			}
		}
	}

	if !cancelFlag.Load() && ctx.Err() == nil && len(tasks) > 0 {
		if workers > len(tasks) {
			workers = len(tasks)
		}
		for w := 0; w < workers; w++ {
			var initialWS *projectedWorkerState
			if w == 0 && seedWS != nil {
				initialWS = seedWS
				seedWS = nil
			}
			wg.Add(1)
			go func(workerID int, ws *projectedWorkerState) {
				defer wg.Done()
				if ws == nil {
					var err error
					ws, err = newWorkerState()
					if err != nil {
						setErr(err)
						return
					}
				}
				defer func() { _ = ws.rc.close() }()

				for {
					if cancelFlag.Load() || ctx.Err() != nil {
						if ctx.Err() != nil {
							setErr(ctx.Err())
						}
						return
					}
					idx := int(nextTask.Add(1) - 1)
					if idx >= len(tasks) {
						return
					}
					if !processTask(workerID, ws, tasks[idx]) {
						return
					}
				}
			}(w, initialWS)
		}
		wg.Wait()
	} else if ctx.Err() != nil {
		setErr(ctx.Err())
	}

	stats := ColumnarBatchScanStats{
		RowsScanned:     rowsScanned.Load(),
		VisibleRows:     visibleRows.Load(),
		GranulesScanned: granulesScanned.Load(),
		GranulesPruned:  granulesPruned.Load(),
		PartsTotal:      int64(totalParts),
		PartsScanned:    partsScanned.Load(),
		PartsPruned:     partsPruned.Load(),
	}
	if firstErr != nil {
		return stats, firstErr
	}
	return stats, nil
}

type projectedScanPartTask struct {
	partIdx      int
	physical     columnManifestAssetRefForScan
	typedRef     columnManifestAssetRefForScan
	hasZoneStats bool
	zoneHasRange bool
	zoneAllNull  bool
	zoneHasNull  bool
	zoneMin      int64
	zoneMax      int64
	zoneGranules int
}

func columnPartImageGranuleCount(img typedcolumn.ColumnPartImage) int {
	for _, sec := range img.Sections {
		if sec.Granules > 0 {
			return sec.Granules
		}
	}
	return 0
}

func applyPartTaskZoneStats(task *projectedScanPartTask, img typedcolumn.ColumnPartImage, partStats typedcolumn.ColumnPartStats, colName string) bool {
	st, ok := partStats.Int64Column(colName)
	if !ok {
		return false
	}
	rows := img.Rows
	if st.Count > 0 {
		rows = st.Count
	}
	task.hasZoneStats = true
	task.zoneHasRange = st.HasMinMax
	task.zoneAllNull = st.ValueCount == 0
	task.zoneHasNull = st.NullCount > 0 || st.ValueCount < rows
	task.zoneMin = st.Min
	task.zoneMax = st.Max
	task.zoneGranules = columnPartImageGranuleCount(img)
	return true
}

type projectedPartZoneSummary struct {
	hasRange bool
	allNull  bool
	hasNull  bool
	minVal   int64
	maxVal   int64
	granules int
}

type projectedPartNullableZoneCacheKey struct {
	partKey columnPartHeaderCacheKey
	colName string
}

var projectedPartNullableZoneCache = struct {
	mu      sync.RWMutex
	entries map[projectedPartNullableZoneCacheKey]projectedPartZoneSummary
}{
	entries: make(map[projectedPartNullableZoneCacheKey]projectedPartZoneSummary, 256),
}

const maxProjectedPartNullableZoneCacheEntries = 4096

func lookupProjectedPartNullableZoneSummary(key projectedPartNullableZoneCacheKey) (projectedPartZoneSummary, bool) {
	projectedPartNullableZoneCache.mu.RLock()
	v, ok := projectedPartNullableZoneCache.entries[key]
	projectedPartNullableZoneCache.mu.RUnlock()
	return v, ok
}

func storeProjectedPartNullableZoneSummary(key projectedPartNullableZoneCacheKey, v projectedPartZoneSummary) {
	projectedPartNullableZoneCache.mu.Lock()
	if len(projectedPartNullableZoneCache.entries) >= maxProjectedPartNullableZoneCacheEntries {
		clear(projectedPartNullableZoneCache.entries)
	}
	projectedPartNullableZoneCache.entries[key] = v
	projectedPartNullableZoneCache.mu.Unlock()
}

func extractNullableInt64ZoneSummaryFromColumnPart(cp *typedcolumn.ColumnPart, img typedcolumn.ColumnPartImage, colName string) (projectedPartZoneSummary, bool) {
	if cp == nil {
		return projectedPartZoneSummary{}, false
	}
	col, ok := cp.Columns[colName]
	if !ok || len(col.Blocks) == 0 || col.Definition.StatsDisabled {
		return projectedPartZoneSummary{}, false
	}
	allNonNullHave := true
	hasAnyMinMax := false
	var minV, maxV int64
	totalRows := 0
	nullOrMissing := 0
	for _, blk := range col.Blocks {
		g := blk.Granule
		totalRows += g.Rows
		// Both explicit NULLs (NullCount) and omitted/missing values
		// (DefaultCount) sort as NULL/Missing in CompareForSort, so both
		// must be tracked to keep NULLS FIRST/LAST pruning exact.
		blockNullOrMissing := g.NullCount + g.DefaultCount
		nullOrMissing += blockNullOrMissing
		if !g.HasMinMax {
			if blockNullOrMissing < g.Rows {
				allNonNullHave = false
			}
			continue
		}
		if !hasAnyMinMax {
			minV = g.Min
			maxV = g.Max
			hasAnyMinMax = true
		} else {
			if g.Min < minV {
				minV = g.Min
			}
			if g.Max > maxV {
				maxV = g.Max
			}
		}
	}
	granules := len(cp.Descriptor.Granules)
	if granules == 0 {
		granules = columnPartImageGranuleCount(img)
	}
	return projectedPartZoneSummary{
		hasRange: allNonNullHave && hasAnyMinMax,
		allNull:  totalRows == 0 || nullOrMissing >= totalRows,
		hasNull:  nullOrMissing > 0,
		minVal:   minV,
		maxVal:   maxV,
		granules: granules,
	}, true
}

func applyPartTaskZoneSummary(task *projectedScanPartTask, s projectedPartZoneSummary) {
	task.hasZoneStats = true
	task.zoneHasRange = s.hasRange
	task.zoneAllNull = s.allNull
	task.zoneHasNull = s.hasNull
	task.zoneMin = s.minVal
	task.zoneMax = s.maxVal
	task.zoneGranules = s.granules
}

func canPruneProjectedPartTaskByTopK(task projectedScanPartTask, topKBound *ColumnTopKBound, nullsLast bool) bool {
	if topKBound == nil || !task.hasZoneStats {
		return false
	}
	boundVal, active := topKBound.Current()
	if !active {
		return false
	}
	if !nullsLast {
		// NULLS FIRST: never prune any part that could contain NULL or Missing rows.
		if task.zoneHasNull || !task.zoneHasRange {
			return false
		}
	} else {
		// NULLS LAST: an active int64 bound means K non-null entries are already
		// known, so an all-NULL/Missing part can never enter Top-K.
		if task.zoneAllNull {
			return true
		}
		if !task.zoneHasRange {
			return false
		}
	}
	if topKBound.Desc {
		return task.zoneMax < boundVal
	}
	return task.zoneMin > boundVal
}

func projectedPartTaskOrderTier(task projectedScanPartTask, nullsLast bool) int {
	if !task.hasZoneStats {
		return 0
	}
	if !nullsLast {
		if task.zoneHasNull || !task.zoneHasRange {
			return 0
		}
		return 1
	}
	if task.zoneAllNull {
		return 2
	}
	if !task.zoneHasRange {
		return 0
	}
	return 1
}

func populateAndOrderProjectedPartTasksByZone(
	ctx context.Context,
	view columnPhysicalScanSnapshotView,
	readIntegrity ColumnAssetReadIntegrity,
	headerCacheable bool,
	tasks []projectedScanPartTask,
	colName string,
	desc bool,
	nullsLast bool,
	workers int,
) error {
	var coldIndices []int
	for i := range tasks {
		if headerCacheable {
			if key, ok := columnPartHeaderCacheKeyForRef(view.ColumnAssetRootDir, tasks[i].typedRef.Ref); ok {
				if snap, hit := globalColumnPartHeaderCache.get(key); hit && snap.statsParsed {
					if snap.hasIntStats && applyPartTaskZoneStats(&tasks[i], snap.imageHeader, snap.partStats, colName) {
						continue
					}
					if s, sHit := lookupProjectedPartNullableZoneSummary(projectedPartNullableZoneCacheKey{partKey: key, colName: colName}); sHit {
						applyPartTaskZoneSummary(&tasks[i], s)
						continue
					}
				}
			}
		}
		coldIndices = append(coldIndices, i)
	}

	if len(coldIndices) > 0 {
		loadOneCold := func(rc *columnPhysicalAssetReadCache, rawScratch []byte, taskIdx int) ([]byte, error) {
			ref := tasks[taskIdx].typedRef.Ref
			raw, err := rc.read(ref, rawScratch)
			if err != nil {
				return rawScratch, fmt.Errorf("collections: columnar zone stats read generation=%d part_id=%d: %w", ref.Generation, ref.PartID, err)
			}
			rawScratch = raw

			var (
				image typedcolumn.ColumnPartImage
				key   columnPartHeaderCacheKey
				hasK  bool
			)
			if headerCacheable {
				if _, _, err := lookupOrParseColumnPartMetadataSummaryCached(view.ColumnAssetRootDir, ref, raw, true); err != nil {
					return rawScratch, fmt.Errorf("collections: columnar zone stats parse generation=%d part_id=%d: %w", ref.Generation, ref.PartID, err)
				}
				key, hasK = columnPartHeaderCacheKeyForRef(view.ColumnAssetRootDir, ref)
				if hasK {
					if snap, hit := globalColumnPartHeaderCache.get(key); hit && snap.statsParsed {
						image = snap.imageHeader
						image.Bytes = raw
						if snap.hasIntStats && applyPartTaskZoneStats(&tasks[taskIdx], snap.imageHeader, snap.partStats, colName) {
							return rawScratch, nil
						}
						if s, sHit := lookupProjectedPartNullableZoneSummary(projectedPartNullableZoneCacheKey{partKey: key, colName: colName}); sHit {
							applyPartTaskZoneSummary(&tasks[taskIdx], s)
							return rawScratch, nil
						}
					}
				}
			} else {
				var parseErr error
				image, parseErr = typedcolumn.ParseColumnPartImage(raw)
				if parseErr != nil {
					return rawScratch, fmt.Errorf("collections: columnar zone stats parse generation=%d part_id=%d: %w", ref.Generation, ref.PartID, parseErr)
				}
				section, ok, secErr := image.ColumnStatsSection()
				if secErr != nil {
					return rawScratch, fmt.Errorf("collections: columnar zone stats section generation=%d part_id=%d: %w", ref.Generation, ref.PartID, secErr)
				}
				if ok {
					end := section.Offset + section.Length
					if section.Offset < 0 || section.Length < 0 || end > len(raw) {
						return rawScratch, fmt.Errorf("collections: columnar zone stats out of bounds generation=%d part_id=%d", ref.Generation, ref.PartID)
					}
					partStats, decErr := typedcolumn.DecodeColumnPartStatsSection(raw[section.Offset:end])
					if decErr != nil {
						return rawScratch, fmt.Errorf("collections: columnar zone stats decode generation=%d part_id=%d: %w", ref.Generation, ref.PartID, decErr)
					}
					if applyPartTaskZoneStats(&tasks[taskIdx], image, partStats, colName) {
						return rawScratch, nil
					}
				}
			}

			// Fallback for nullable integer columns whose min/max, NullCount,
			// and DefaultCount (missing rows) live in block granule headers
			// rather than ColumnStats.Int64.
			if len(image.Bytes) == 0 {
				var parseErr error
				image, parseErr = typedcolumn.ParseColumnPartImage(raw)
				if parseErr != nil {
					return rawScratch, fmt.Errorf("collections: columnar zone map parse generation=%d part_id=%d: %w", ref.Generation, ref.PartID, parseErr)
				}
			}
			cp, cpErr := typedcolumn.ColumnPartFromImageWithOptions(image, typedcolumn.ColumnPartImageReadOptions{
				IncludeRowLocators:       false,
				ValidateRowLocators:      false,
				IncludeAggregateMetadata: false,
			})
			if cpErr != nil {
				return rawScratch, fmt.Errorf("collections: columnar zone map decode generation=%d part_id=%d: %w", ref.Generation, ref.PartID, cpErr)
			}
			if s, ok := extractNullableInt64ZoneSummaryFromColumnPart(cp, image, colName); ok {
				if headerCacheable && hasK {
					storeProjectedPartNullableZoneSummary(projectedPartNullableZoneCacheKey{partKey: key, colName: colName}, s)
				}
				applyPartTaskZoneSummary(&tasks[taskIdx], s)
			}
			return rawScratch, nil
		}

		loadColdRange := func(indices []int) error {
			rc, err := newColumnPhysicalAssetReadCacheForView(view, readIntegrity)
			if err != nil {
				return err
			}
			rc.returnViews = true
			defer func() { _ = rc.close() }()

			var rawScratch []byte
			for _, taskIdx := range indices {
				if err := ctx.Err(); err != nil {
					return err
				}
				rawScratch, err = loadOneCold(&rc, rawScratch, taskIdx)
				if err != nil {
					return err
				}
			}
			return nil
		}

		metaWorkers := workers
		if metaWorkers > len(coldIndices) {
			metaWorkers = len(coldIndices)
		}
		if metaWorkers <= 1 || len(coldIndices) < 8 {
			if err := loadColdRange(coldIndices); err != nil {
				return err
			}
		} else {
			var (
				nextCold atomic.Int64
				firstErr error
				errOnce  sync.Once
				cancel   atomic.Bool
				wg       sync.WaitGroup
			)
			for w := 0; w < metaWorkers; w++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					rc, err := newColumnPhysicalAssetReadCacheForView(view, readIntegrity)
					if err != nil {
						errOnce.Do(func() {
							firstErr = err
							cancel.Store(true)
						})
						return
					}
					rc.returnViews = true
					defer func() { _ = rc.close() }()

					var rawScratch []byte
					for {
						if cancel.Load() || ctx.Err() != nil {
							if ctx.Err() != nil {
								errOnce.Do(func() {
									firstErr = ctx.Err()
									cancel.Store(true)
								})
							}
							return
						}
						ci := int(nextCold.Add(1) - 1)
						if ci >= len(coldIndices) {
							return
						}
						rawScratch, err = loadOneCold(&rc, rawScratch, coldIndices[ci])
						if err != nil {
							errOnce.Do(func() {
								firstErr = err
								cancel.Store(true)
							})
							return
						}
					}
				}()
			}
			wg.Wait()
			if firstErr != nil {
				return firstErr
			}
		}
	}

	sort.Slice(tasks, func(i, j int) bool {
		ti := projectedPartTaskOrderTier(tasks[i], nullsLast)
		tj := projectedPartTaskOrderTier(tasks[j], nullsLast)
		if ti != tj {
			return ti < tj
		}
		if ti == 1 {
			if desc {
				if tasks[i].zoneMax != tasks[j].zoneMax {
					return tasks[i].zoneMax > tasks[j].zoneMax
				}
				if tasks[i].zoneMin != tasks[j].zoneMin {
					return tasks[i].zoneMin > tasks[j].zoneMin
				}
			} else {
				if tasks[i].zoneMin != tasks[j].zoneMin {
					return tasks[i].zoneMin < tasks[j].zoneMin
				}
				if tasks[i].zoneMax != tasks[j].zoneMax {
					return tasks[i].zoneMax < tasks[j].zoneMax
				}
			}
		}
		return tasks[i].partIdx < tasks[j].partIdx
	})
	return nil
}
