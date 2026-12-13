package collections

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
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

	type partTask struct {
		partIdx  int
		physical columnManifestAssetRefForScan
		typedRef columnManifestAssetRefForScan
	}
	tasks := make([]partTask, 0, len(view.AssetRefs))
	for i, physical := range view.AssetRefs {
		if physical.Reason == ColumnPublishOperationDelete {
			continue
		}
		typedRef, ok := refsByGeneration[physical.Ref.Generation]
		if !ok {
			return ColumnarBatchScanStats{}, fmt.Errorf("%w: missing typed_column_part for generation %d", ErrColumnQueryPlanUnsupported, physical.Ref.Generation)
		}
		tasks = append(tasks, partTask{partIdx: i, physical: physical, typedRef: typedRef})
	}
	if len(tasks) == 0 {
		return ColumnarBatchScanStats{}, nil
	}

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

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			rc, err := newColumnPhysicalAssetReadCacheForView(view, readIntegrity)
			if err != nil {
				setErr(err)
				return
			}
			rc.returnViews = true
			defer func() { _ = rc.close() }()

			var rawScratch []byte
			var physScratch []byte
			var docIDArena []byte
			var docIDs [][]byte
			var batchScratch typedColumnProjectedBatchScratch
			batchScratch.skipStringDict = opts.SkipStringDictMaterialization
			batchScratch.skipDictBytes = opts.SkipDictBytesMaterialization
			scanDst := make(map[string][]int64, len(resolvedNames))
			var scanColNames []string
			batch := ProjectedColumnBatch{
				Columns: make([]ProjectedColumnSlice, len(resolvedNames)),
			}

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
				task := tasks[idx]
				raw, err := rc.read(task.typedRef.Ref, rawScratch)
				if err != nil {
					setErr(fmt.Errorf("collections: columnar scan read generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, err))
					return
				}
				rawScratch = raw

				partKey, partCacheable := columnBlockPartKeyForCleanRoot(cleanRootDir, task.typedRef.Ref)
				cacheable := allowBlockCache && partCacheable

				parsed, err := typedColumnAdapterParseProjectedPartMetadataCached(adapterOpts, view.ColumnAssetRootDir, task.typedRef.Ref, raw, opts.IncludeDocIDs && hasSortKey, cacheable)
				if err != nil {
					setErr(fmt.Errorf("collections: columnar scan parse generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, err))
					return
				}
				part, rowCount, granuleCount := parsed.part, parsed.rowCount, parsed.granuleCount

				// Evaluate header/ColumnStats zone predicates and dynamic Top-K bounds
				// BEFORE decoding any dictionary section payload.
				if (hasNonStringZonePred || opts.TopKBound != nil) &&
					!typedColumnAdapterPartMatchesZone(part, opts.ZonePredicates, opts.TopKBound) {
					partsPruned.Add(1)
					granulesPruned.Add(int64(granuleCount))
					continue
				}

				if len(dictModes) > 0 {
					if err := typedColumnAdapterDecodeProjectedPartDictionariesCached(&parsed, adapterOpts, blockCache, partKey, cacheable); err != nil {
						setErr(fmt.Errorf("collections: columnar scan dictionaries generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, err))
						return
					}
					if hasStringZonePred && !typedColumnAdapterPartMatchesZone(part, opts.ZonePredicates, opts.TopKBound) {
						partsPruned.Add(1)
						granulesPruned.Add(int64(granuleCount))
						continue
					}
				}

				batch.Rows = rowCount
				batch.PartIdx = task.partIdx
				batch.Granules = granuleCount
				batch.Generation = task.typedRef.Ref.Generation
				batch.PartID = task.typedRef.Ref.PartID
				batch.Visible = nil
				batch.DocIDs = nil

				visCount := int64(rowCount)
				if visState != nil && visState.resolver != nil {
					partVisIdx, ok := visState.resolver.byGeneration[task.physical.Ref.Generation]
					if !ok {
						// Entire part was overwritten/deleted.
						rowsScanned.Add(int64(rowCount))
						partsScanned.Add(1)
						continue
					}
					partVis := &visState.resolver.parts[partVisIdx]
					if opts.IncludeDocIDs {
						batch.DocIDs = partVis.DocumentIDs
					}
					if cap(batch.Visible) < rowCount {
						batch.Visible = make([]bool, rowCount)
					} else {
						batch.Visible = batch.Visible[:rowCount]
					}
					visCount = 0
					for r := 0; r < rowCount; r++ {
						v := partVis.rowVisible(r)
						batch.Visible[r] = v
						if v {
							visCount++
						}
					}
					if visCount == 0 {
						rowsScanned.Add(int64(rowCount))
						partsScanned.Add(1)
						continue
					}
				}

				var keepBlock []bool
				if len(opts.ZonePredicates) > 0 && visState == nil && !opts.IncludeDocIDs {
					mask, keptBlocks, _, active := typedColumnAdapterComputeBlockMask(part, opts.ZonePredicates)
					if active {
						if keptBlocks == 0 {
							partsPruned.Add(1)
							granulesPruned.Add(int64(granuleCount))
							continue
						}
						keepBlock = mask
					}
				}

				// Decode typed columns before reading the physical TCS1 image for
				// document IDs so ReadAt/Windows/remote-asset paths that reuse
				// rc's internal scratch buffer cannot overwrite part's backing bytes.
				decodedGranules, prunedUsed, err := typedColumnAdapterDecodeProjectedBatchWithCache(part, resolvedNames, resolvedFields, scanDst, &scanColNames, keepBlock, &batch, blockCache, partKey, cacheable, &batchScratch)
				if err != nil {
					setErr(err)
					return
				}
				if prunedUsed {
					if decodedGranules < granuleCount {
						granulesPruned.Add(int64(granuleCount - decodedGranules))
					}
					batch.Granules = decodedGranules
					rowCount = batch.Rows
					visCount = int64(batch.Rows)
				}

				if (visState == nil || visState.resolver == nil) && opts.IncludeDocIDs {
					if task.physical.Ref.Kind != ColumnAssetKindTCS1PartImage {
						setErr(fmt.Errorf("%w: physical ref kind=%q unsupported for doc ID projection", ErrColumnQueryPlanUnsupported, task.physical.Ref.Kind))
						return
					}
					physRaw, err := rc.read(task.physical.Ref, physScratch)
					if err != nil {
						setErr(fmt.Errorf("collections: columnar scan physical read generation=%d part_id=%d: %w", task.physical.Ref.Generation, task.physical.Ref.PartID, err))
						return
					}
					physScratch = physRaw
					if cap(docIDs) < rowCount {
						docIDs = make([][]byte, rowCount)
					} else {
						docIDs = docIDs[:rowCount]
						for i := range docIDs {
							docIDs[i] = nil
						}
					}
					docIDArena = docIDArena[:0]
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
							start := len(docIDArena)
							docIDArena = append(docIDArena, row.ID...)
							docIDs[dstIdx] = docIDArena[start:len(docIDArena)]
						}
						return nil
					})
					if err != nil {
						setErr(fmt.Errorf("collections: columnar scan doc ID decode generation=%d part_id=%d: %w", task.physical.Ref.Generation, task.physical.Ref.PartID, err))
						return
					}
					batch.DocIDs = docIDs
				}

				rowsScanned.Add(int64(rowCount))
				visibleRows.Add(visCount)
				granulesScanned.Add(int64(batch.Granules))
				partsScanned.Add(1)

				if err := fn(workerID, &batch); err != nil {
					setErr(err)
					return
				}
			}
		}(w)
	}
	wg.Wait()

	stats := ColumnarBatchScanStats{
		RowsScanned:     rowsScanned.Load(),
		VisibleRows:     visibleRows.Load(),
		GranulesScanned: granulesScanned.Load(),
		GranulesPruned:  granulesPruned.Load(),
		PartsTotal:      int64(len(tasks)),
		PartsScanned:    partsScanned.Load(),
		PartsPruned:     partsPruned.Load(),
	}
	if firstErr != nil {
		return stats, firstErr
	}
	return stats, nil
}
