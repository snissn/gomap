package collections

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/commitlog"
	"github.com/snissn/gomap/TreeDB/internal/iterator"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
	"github.com/snissn/gomap/TreeDB/internal/storagemaintenance"
	"github.com/snissn/gomap/TreeDB/internal/typedcolumn"
)

// DefaultTargetMergedPartRows is the default row budget per merged generation
// when ColumnStoreCompact runs with MergeInsertOnlyParts enabled.
const DefaultTargetMergedPartRows = 128000

const maxInsertOnlyMergePublishRetries = 4

func manifestRecordsContainAllGenerations(records []columnManifestRecord, genSet map[uint64]struct{}) (bool, error) {
	if len(genSet) == 0 {
		return true, nil
	}
	found := make(map[uint64]struct{}, len(genSet))
	for _, rec := range records {
		if !bytes.HasPrefix(rec.key, columnManifestPartRecordPrefixBytes) {
			continue
		}
		part, err := decodeColumnManifestPartRecord(rec.value)
		if err != nil {
			return false, err
		}
		if part.AssetRef.Kind != ColumnAssetKindTCS1PartImage || part.Rows <= 0 {
			continue
		}
		if _, want := genSet[part.AssetRef.Generation]; want {
			found[part.AssetRef.Generation] = struct{}{}
			if len(found) == len(genSet) {
				return true, nil
			}
		}
	}
	return len(found) == len(genSet), nil
}

type insertOnlyMergeCandidate struct {
	generation uint64
	rows       int
	recompress bool
}

func planInsertOnlyCompactionMergeWindows(records []columnManifestRecord, targetRows int, forceRecompress bool) ([][]uint64, bool, error) {
	return planInsertOnlyCompactionMergeWindowsWithRecompress(records, targetRows, forceRecompress, nil)
}

func planInsertOnlyCompactionMergeWindowsWithRecompress(
	records []columnManifestRecord,
	targetRows int,
	forceRecompress bool,
	needsRecompress func(gen uint64) (bool, error),
) ([][]uint64, bool, error) {
	if targetRows <= 0 {
		targetRows = DefaultTargetMergedPartRows
	}
	genRows := make(map[uint64]int)
	hasMutation := false
	for _, rec := range records {
		if !bytes.HasPrefix(rec.key, columnManifestPartRecordPrefixBytes) {
			continue
		}
		part, err := decodeColumnManifestPartRecord(rec.value)
		if err != nil {
			return nil, false, err
		}
		if part.PartRole == ColumnManifestPartRoleTombstone || part.PartRole == ColumnManifestPartRoleDelta {
			hasMutation = true
			break
		}
		if part.AssetRef.Kind == ColumnAssetKindTCS1PartImage {
			genRows[part.AssetRef.Generation] += part.Rows
		}
	}
	if hasMutation {
		return nil, true, nil
	}
	gens := make([]uint64, 0, len(genRows))
	for gen := range genRows {
		gens = append(gens, gen)
	}
	sort.Slice(gens, func(i, j int) bool { return gens[i] < gens[j] })

	candidates := make([]insertOnlyMergeCandidate, 0, len(gens))
	for _, gen := range gens {
		rows := genRows[gen]
		if rows <= 0 || rows > targetRows {
			continue
		}
		recompress := forceRecompress
		if recompress && needsRecompress != nil {
			var err error
			recompress, err = needsRecompress(gen)
			if err != nil {
				return nil, false, err
			}
		}
		if rows < targetRows || (recompress && rows <= targetRows) {
			candidates = append(candidates, insertOnlyMergeCandidate{
				generation: gen,
				rows:       rows,
				recompress: recompress,
			})
		}
	}
	var windows [][]uint64
	var cur []uint64
	curRows := 0
	curNeedsRecompress := false
	flush := func() {
		if len(cur) >= 2 || (curNeedsRecompress && len(cur) >= 1) {
			windows = append(windows, cur)
		}
		cur = nil
		curRows = 0
		curNeedsRecompress = false
	}
	for _, cand := range candidates {
		if len(cur) > 0 && curRows+cand.rows > targetRows {
			flush()
		}
		cur = append(cur, cand.generation)
		curRows += cand.rows
		if cand.recompress {
			curNeedsRecompress = true
		}
		if curRows >= targetRows {
			flush()
		}
	}
	flush()
	return windows, false, nil
}

func (c *Collection) planInsertOnlyCompactionMergeWindowsForState(state columnStoreCompactionState, opts ColumnStoreCompactOptions) ([][]uint64, bool, error) {
	forceRecompress := opts.TypedColumnCompression != "" && opts.TypedColumnCompression != state.cfg.TypedColumnCompression
	if !forceRecompress || !columnStoreHasTypedColumnPartOwners(state.cfg) {
		return planInsertOnlyCompactionMergeWindows(state.records, opts.TargetMergedPartRows, false)
	}
	prepCfg := state.cfg.copy()
	allowCompactionZSTD := false
	if opts.TypedColumnCompression == ColumnStoreTypedColumnCompressionZSTD {
		allowCompactionZSTD = true
	} else {
		prepCfg.TypedColumnCompression = opts.TypedColumnCompression
	}
	fields := columnStoreTypedColumnPartFields(prepCfg)
	if len(fields) == 0 {
		return planInsertOnlyCompactionMergeWindows(state.records, opts.TargetMergedPartRows, false)
	}
	sortKey, err := typedColumnPartPublicationSortKey(prepCfg, fields)
	if err != nil {
		return nil, false, err
	}
	adapterOpts, err := typedColumnPublicationAdapterOptionsFromConfigWithCompactionZSTD(prepCfg, typedColumnPartAssetPartID, fields, sortKey, allowCompactionZSTD)
	if err != nil {
		return nil, false, err
	}
	adapterOpts.DictionaryModes = typedColumnPublicationDictionaryModes(fields)
	targetCols, err := typedColumnAdapterColumnsForFieldsWithOptions(fields, adapterOpts)
	if err != nil {
		return nil, false, err
	}
	wantCompressionByCol := make(map[string]typedcolumn.Compression, len(targetCols))
	for _, col := range targetCols {
		wantCompressionByCol[col.Definition.Name] = col.Definition.Compression
	}
	typedPartRefByGen := make(map[uint64]ColumnAssetRef)
	for _, rec := range state.records {
		if !bytes.HasPrefix(rec.key, columnManifestPartRecordPrefixBytes) {
			continue
		}
		part, err := decodeColumnManifestPartRecord(rec.value)
		if err != nil {
			return nil, false, err
		}
		if part.AssetRef.Kind == ColumnAssetKindTCS1TypedColumnPart && part.AssetRef.PartID == typedColumnPartAssetPartID {
			typedPartRefByGen[part.AssetRef.Generation] = part.AssetRef
		}
	}
	readCache, err := newColumnPhysicalAssetReadCacheWithIntegrity(c.db.ColumnAssetRootDir(), state.cfg.AssetManager.Namespace, opts.ReadIntegrity)
	if err != nil {
		return nil, false, err
	}
	readCache.operationLocal = c.nativeOperationLocalReads
	defer func() { _ = readCache.close() }()

	needsRecompress := func(gen uint64) (bool, error) {
		ref, ok := typedPartRefByGen[gen]
		if !ok {
			return false, nil
		}
		if ref.Length > int64(maxCollectionInt) {
			return false, fmt.Errorf("collections: typed-column part length=%d overflows int", ref.Length)
		}
		header, err := readCache.readRange(ref, 0, typedcolumn.ColumnPartImageManifestHeaderBytes)
		if err != nil {
			return false, err
		}
		manifestBytes, err := typedcolumn.ColumnPartImageManifestLength(header)
		if err != nil {
			return false, err
		}
		if manifestBytes > int(ref.Length) {
			return false, fmt.Errorf("collections: typed-column part manifest bytes=%d exceed ref length=%d", manifestBytes, ref.Length)
		}
		manifest := header
		if manifestBytes > len(header) {
			manifest, err = readCache.readRange(ref, 0, int64(manifestBytes))
			if err != nil {
				return false, err
			}
		}
		image, err := typedcolumn.ParseColumnPartImageManifest(manifest, int(ref.Length))
		if err != nil {
			return false, err
		}
		for _, section := range image.Sections {
			if section.Kind != typedcolumn.ColumnPartImageSectionColumnData {
				continue
			}
			wantComp, ok := wantCompressionByCol[section.Column]
			if !ok {
				continue
			}
			if section.Compression != wantComp {
				return true, nil
			}
		}
		return false, nil
	}
	return planInsertOnlyCompactionMergeWindowsWithRecompress(state.records, opts.TargetMergedPartRows, true, needsRecompress)
}

func filterManifestRecordsExcludingGenerations(records []columnManifestRecord, exclude map[uint64]struct{}, activeGeneration uint64, expectedNamespace string) ([]columnManifestRecord, []ColumnAssetRef, error) {
	retained := make([]columnManifestRecord, 0, len(records))
	retainedRefs := make(map[ColumnAssetRef]struct{}, len(records))
	var rawSuperseded []ColumnAssetRef
	for _, rec := range records {
		if vecRefs, isVec, err := columnStoreCompactionVectorRefsFromRecord(rec, activeGeneration, expectedNamespace); err != nil {
			return nil, nil, err
		} else if isVec {
			// Merging any base generation changes BaseManifestGeneration,
			// BaseManifestChecksum, and row_refs into base .tca parts; stale
			// TCMG/TVIS records must be dropped atomically and their assets
			// reported as superseded for reclamation.
			rawSuperseded = append(rawSuperseded, vecRefs...)
			continue
		}
		if bytes.HasPrefix(rec.key, columnManifestPartRecordPrefixBytes) ||
			bytes.HasPrefix(rec.key, columnManifestAggregateMetadataRecordPrefixBytes) ||
			bytes.HasPrefix(rec.key, columnManifestDictionaryCodesRecordPrefixBytes) ||
			bytes.HasPrefix(rec.key, columnManifestInt64ValuesRecordPrefixBytes) {
			part, err := decodeColumnManifestPartRecord(rec.value)
			if err != nil {
				return nil, nil, err
			}
			if _, drop := exclude[part.AssetRef.Generation]; drop {
				rawSuperseded = append(rawSuperseded, part.AssetRef)
				continue
			}
			retainedRefs[part.AssetRef] = struct{}{}
		}
		retained = append(retained, rec)
	}
	if len(rawSuperseded) == 0 {
		return retained, nil, nil
	}
	superseded := make([]ColumnAssetRef, 0, len(rawSuperseded))
	seen := make(map[ColumnAssetRef]struct{}, len(rawSuperseded))
	for _, ref := range rawSuperseded {
		if _, stillLive := retainedRefs[ref]; stillLive {
			continue
		}
		if _, dup := seen[ref]; dup {
			continue
		}
		seen[ref] = struct{}{}
		superseded = append(superseded, ref)
	}
	return retained, superseded, nil
}

func (c *Collection) materializeInsertOnlyWindowRows(ctx context.Context, state columnStoreCompactionState, genSet map[uint64]struct{}, readIntegrity ColumnAssetReadIntegrity) ([]columnDeclaredRow, int64, error) {
	view, err := c.prepareColumnPhysicalScanSnapshotViewAtSnapshotWithSidecars(
		state.snap,
		state.catalog,
		state.meta.Name,
		state.baseRoot,
		state.cfg,
		true,
		columnManifestScanNoSidecars(),
	)
	if err != nil {
		return nil, 0, err
	}
	filteredAssets := make([]columnManifestAssetRefForScan, 0, len(genSet))
	for _, ref := range view.AssetRefs {
		if _, ok := genSet[ref.Ref.Generation]; ok {
			filteredAssets = append(filteredAssets, ref)
		}
	}
	filteredTyped := make([]columnManifestAssetRefForScan, 0, len(genSet))
	for _, ref := range view.TypedColumnPartRefs {
		if _, ok := genSet[ref.Ref.Generation]; ok {
			filteredTyped = append(filteredTyped, ref)
		}
	}
	view.AssetRefs = filteredAssets
	view.TypedColumnPartRefs = filteredTyped
	if len(view.AssetRefs) == 0 {
		return nil, 0, nil
	}

	var typedRefs map[uint64]columnManifestAssetRefForScan
	typedRefsLoaded := false
	if columnStoreHasTypedColumnPartOwners(state.cfg) && (state.cfg.ActiveManifest == nil || state.cfg.ActiveManifest.Format != columnSourceDirectoryFormatV2) {
		refs, err := typedColumnPartRefsByGenerationFromManifestRecords(state.records, state.cfg.AssetManager.Namespace)
		if err != nil {
			return nil, 0, err
		}
		typedRefs = refs
		typedRefsLoaded = true
	}

	const slabRows = 4096
	numCols := len(state.cfg.Columns)

	if len(view.AssetRefs) >= 2 && runtime.GOMAXPROCS(0) > 1 {
		return c.materializeInsertOnlyWindowRowsParallel(ctx, state, view, readIntegrity, typedRefs, typedRefsLoaded, slabRows, numCols)
	}

	readCache, err := newColumnPhysicalAssetReadCacheWithIntegrity(c.db.ColumnAssetRootDir(), state.cfg.AssetManager.Namespace, readIntegrity)
	if err != nil {
		return nil, 0, err
	}
	readCache.operationLocal = c.nativeOperationLocalReads
	defer func() { _ = readCache.close() }()

	typedReadCache, err := newColumnPhysicalAssetReadCacheWithIntegrity(c.db.ColumnAssetRootDir(), state.cfg.AssetManager.Namespace, readIntegrity)
	if err != nil {
		return nil, 0, err
	}
	typedReadCache.operationLocal = c.nativeOperationLocalReads
	defer func() { _ = typedReadCache.close() }()

	typedCache := typedColumnPartReconstructionCache{
		ReadCache:  &typedReadCache,
		Refs:       typedRefs,
		RefsLoaded: typedRefsLoaded,
	}
	var shouldCancel func() bool
	if ctx != nil {
		shouldCancel = func() bool { return ctx.Err() != nil }
	}
	var rows []columnDeclaredRow
	var typedScratch []columnDeclaredValue
	var fullScratch []columnDeclaredValue
	var valuesSlab []columnDeclaredValue
	rowsSinceCheck := 0
	diag, err := c.scanColumnPhysicalRowsInSnapshotView(view, columnPhysicalScanRequest{
		ReadIntegrity: readIntegrity,
		ReadCache:     &readCache,
		ShouldCancel:  shouldCancel,
		Visitor: func(row columnPhysicalScanRowView) error {
			rowsSinceCheck++
			if ctx != nil && rowsSinceCheck&63 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			if row.Operation == ColumnPublishOperationDelete {
				return errors.New("collections: unexpected delete row during insert-only part merge")
			}
			rowID := bytes.Clone(row.ID)
			visRow := columnPhysicalVisibleRow{
				ID:         rowID,
				Values:     row.Values,
				Generation: row.Generation,
				PartID:     row.PartID,
				RowIndex:   row.RowIndex,
				Operation:  row.Operation,
			}
			typedValues, err := c.typedColumnPartValuesForVisibleRowAtSnapshotIntoWithCache(state.snap, state.baseRoot, state.cfg, visRow, &typedCache, typedScratch)
			if err != nil {
				return err
			}
			typedScratch = typedValues.Values
			fullValues, err := mergeColumnReconstructionValuesInto(state.cfg, row.Values, typedValues.Values, fullScratch)
			if err != nil {
				return err
			}
			fullScratch = fullValues
			var rowVals []columnDeclaredValue
			if len(fullValues) > 0 {
				if len(valuesSlab) < len(fullValues) {
					allocCols := numCols
					if len(fullValues) > allocCols {
						allocCols = len(fullValues)
					}
					valuesSlab = make([]columnDeclaredValue, slabRows*allocCols)
				}
				dst := valuesSlab[:len(fullValues):len(fullValues)]
				valuesSlab = valuesSlab[len(fullValues):]
				rowVals = cloneColumnDeclaredValuesInto(dst, fullValues)
			}
			rows = append(rows, columnDeclaredRow{
				ID:     rowID,
				Values: rowVals,
			})
			return nil
		},
	})
	if err != nil {
		return nil, diag.PhysicalBytesScanned, err
	}
	return rows, diag.PhysicalBytesScanned, nil
}

func (c *Collection) materializeInsertOnlyWindowRowsParallel(
	ctx context.Context,
	state columnStoreCompactionState,
	view columnPhysicalScanSnapshotView,
	readIntegrity ColumnAssetReadIntegrity,
	typedRefs map[uint64]columnManifestAssetRefForScan,
	typedRefsLoaded bool,
	slabRows int,
	numCols int,
) ([]columnDeclaredRow, int64, error) {
	workCtx := ctx
	if workCtx == nil {
		workCtx = context.Background()
	}
	workCtx, cancel := context.WithCancel(workCtx)
	defer cancel()

	workers := runtime.GOMAXPROCS(0)
	if workers > len(view.AssetRefs) {
		workers = len(view.AssetRefs)
	}
	perAssetRows := make([][]columnDeclaredRow, len(view.AssetRefs))
	perAssetBytes := make([]int64, len(view.AssetRefs))

	var nextIdx atomic.Int64
	var firstErrMu sync.Mutex
	var firstErr error
	recordErr := func(err error) {
		if err == nil {
			return
		}
		firstErrMu.Lock()
		if firstErr == nil {
			firstErr = err
		}
		firstErrMu.Unlock()
		cancel()
	}

	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func() {
			defer wg.Done()
			readCache, err := newColumnPhysicalAssetReadCacheWithIntegrity(c.db.ColumnAssetRootDir(), state.cfg.AssetManager.Namespace, readIntegrity)
			if err != nil {
				recordErr(err)
				return
			}
			readCache.operationLocal = c.nativeOperationLocalReads
			defer func() { _ = readCache.close() }()

			typedReadCache, err := newColumnPhysicalAssetReadCacheWithIntegrity(c.db.ColumnAssetRootDir(), state.cfg.AssetManager.Namespace, readIntegrity)
			if err != nil {
				recordErr(err)
				return
			}
			typedReadCache.operationLocal = c.nativeOperationLocalReads
			defer func() { _ = typedReadCache.close() }()

			typedCache := typedColumnPartReconstructionCache{
				ReadCache:  &typedReadCache,
				Refs:       typedRefs,
				RefsLoaded: typedRefsLoaded,
			}
			shouldCancel := func() bool { return workCtx.Err() != nil }
			var typedScratch []columnDeclaredValue
			var fullScratch []columnDeclaredValue
			var valuesSlab []columnDeclaredValue

			for {
				if workCtx.Err() != nil {
					return
				}
				idx := int(nextIdx.Add(1) - 1)
				if idx >= len(view.AssetRefs) {
					return
				}
				subView := view
				subView.AssetRefs = view.AssetRefs[idx : idx+1]
				assetGen := view.AssetRefs[idx].Ref.Generation
				if len(view.TypedColumnPartRefs) > 0 {
					var genTyped []columnManifestAssetRefForScan
					for _, tref := range view.TypedColumnPartRefs {
						if tref.Ref.Generation == assetGen {
							genTyped = append(genTyped, tref)
						}
					}
					subView.TypedColumnPartRefs = genTyped
				}
				var assetRows []columnDeclaredRow
				workerSlabRows := slabRows
				if hint := view.AssetRefs[idx].Rows; hint > 0 {
					assetRows = make([]columnDeclaredRow, 0, hint)
					if hint < workerSlabRows {
						workerSlabRows = hint
					}
				}
				rowsSinceCheck := 0
				diag, err := c.scanColumnPhysicalRowsInSnapshotView(subView, columnPhysicalScanRequest{
					ReadIntegrity: readIntegrity,
					ReadCache:     &readCache,
					ShouldCancel:  shouldCancel,
					Visitor: func(row columnPhysicalScanRowView) error {
						rowsSinceCheck++
						if rowsSinceCheck&63 == 0 {
							if err := workCtx.Err(); err != nil {
								return err
							}
						}
						if row.Operation == ColumnPublishOperationDelete {
							return errors.New("collections: unexpected delete row during insert-only part merge")
						}
						rowID := bytes.Clone(row.ID)
						visRow := columnPhysicalVisibleRow{
							ID:         rowID,
							Values:     row.Values,
							Generation: row.Generation,
							PartID:     row.PartID,
							RowIndex:   row.RowIndex,
							Operation:  row.Operation,
						}
						typedValues, err := c.typedColumnPartValuesForVisibleRowAtSnapshotIntoWithCache(state.snap, state.baseRoot, state.cfg, visRow, &typedCache, typedScratch)
						if err != nil {
							return err
						}
						typedScratch = typedValues.Values
						fullValues, err := mergeColumnReconstructionValuesInto(state.cfg, row.Values, typedValues.Values, fullScratch)
						if err != nil {
							return err
						}
						fullScratch = fullValues
						var rowVals []columnDeclaredValue
						if len(fullValues) > 0 {
							if len(valuesSlab) < len(fullValues) {
								allocCols := numCols
								if len(fullValues) > allocCols {
									allocCols = len(fullValues)
								}
								valuesSlab = make([]columnDeclaredValue, workerSlabRows*allocCols)
							}
							dst := valuesSlab[:len(fullValues):len(fullValues)]
							valuesSlab = valuesSlab[len(fullValues):]
							rowVals = cloneColumnDeclaredValuesInto(dst, fullValues)
						}
						assetRows = append(assetRows, columnDeclaredRow{
							ID:     rowID,
							Values: rowVals,
						})
						return nil
					},
				})
				perAssetBytes[idx] = diag.PhysicalBytesScanned
				if err != nil {
					recordErr(err)
					return
				}
				perAssetRows[idx] = assetRows
			}
		}()
	}
	wg.Wait()

	var totalBytes int64
	for _, b := range perAssetBytes {
		totalBytes += b
	}
	if firstErr != nil {
		return nil, totalBytes, firstErr
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, totalBytes, err
		}
	}
	totalRows := 0
	for _, partRows := range perAssetRows {
		totalRows += len(partRows)
	}
	rows := make([]columnDeclaredRow, 0, totalRows)
	for _, partRows := range perAssetRows {
		rows = append(rows, partRows...)
	}
	return rows, totalBytes, nil
}

func (c *Collection) prepareColumnStoreCompactionAssetsWithConfig(state columnStoreCompactionState, cfg ColumnStoreConfig, allowCompactionZSTD bool, rows []columnDeclaredRow) (ColumnPublishPreparedAssets, error) {
	prepared := ColumnPublishPreparedAssets{RowCount: len(rows)}
	if len(rows) == 0 {
		return prepared, nil
	}
	input := columnWritePublishInput{
		allowCompactionZSTD: allowCompactionZSTD,
		meta:                state.meta,
		operation:           ColumnPublishOperationInsert,
		rows:                len(rows),
		declaredRows:        rows,
		declaredRowsReady:   true,
	}
	return c.prepareColumnPhysicalAssetRowsForCompaction(prepared, input, ColumnPublishAssetPrepareInput{
		Collection:        state.meta.Name,
		ColumnStore:       cfg,
		Operation:         ColumnPublishOperationInsert,
		AppliedCommandLSN: cfg.RecoveryAuthoritativeAppliedCommandLSN,
		CurrentManifest:   cfg.ActiveManifest,
	}, rows)
}

func (c *Collection) columnStoreCompactInsertOnlyMerge(ctx context.Context, windows [][]uint64, opts ColumnStoreCompactOptions, initialStats ColumnStoreCompactStats) (ColumnStoreCompactStats, error) {
	stats := initialStats
	if len(windows) == 0 {
		return stats, nil
	}
	for _, winGens := range windows {
		genSet := make(map[uint64]struct{}, len(winGens))
		for _, g := range winGens {
			genSet[g] = struct{}{}
		}
		for attempt := 0; ; attempt++ {
			if err := ctx.Err(); err != nil {
				return stats, err
			}
			state, closeState, err := c.loadColumnStoreCompactionState(ctx)
			if err != nil {
				return stats, err
			}
			allPresent, err := manifestRecordsContainAllGenerations(state.records, genSet)
			if err != nil {
				closeState()
				return stats, err
			}
			if !allPresent {
				closeState()
				break
			}
			windowRows, physBytes, err := c.materializeInsertOnlyWindowRows(ctx, state, genSet, opts.ReadIntegrity)
			if err != nil {
				closeState()
				return stats, err
			}
			if len(windowRows) == 0 {
				stats.PhysicalBytesRead += physBytes
				closeState()
				break
			}
			retainedRecords, supersededRefs, err := filterManifestRecordsExcludingGenerations(state.records, genSet, state.manifest.Generation, state.cfg.AssetManager.Namespace)
			if err != nil {
				closeState()
				return stats, err
			}
			prepCfg := state.cfg.copy()
			allowCompactionZSTD := false
			if opts.TypedColumnCompression != "" {
				if opts.TypedColumnCompression == ColumnStoreTypedColumnCompressionZSTD {
					allowCompactionZSTD = true
				} else {
					prepCfg.TypedColumnCompression = opts.TypedColumnCompression
				}
			}
			prepared, err := c.prepareColumnStoreCompactionAssetsWithConfig(state, prepCfg, allowCompactionZSTD, windowRows)
			if err != nil {
				closeState()
				return stats, err
			}
			releasePrepared := func() {
				if prepared.stableResources != nil {
					prepared.stableResources.Release()
					prepared.stableResources = nil
				}
			}
			cleanupPrepared := func(baseErr error) error {
				releasePrepared()
				if !prepared.stableResourcesRequired {
					if cleanupErr := cleanupColumnPreparedAssets(c.db.ColumnAssetRootDir(), prepared.Assets); cleanupErr != nil {
						return errors.Join(baseErr, cleanupErr)
					}
				}
				return baseErr
			}
			if prepared.stableResourcesRequired || prepared.stableResources != nil {
				if err := validateStableColumnResourcesMatchPrepared(prepared.Assets, prepared.stableResources); err != nil {
					closeState()
					return stats, cleanupPrepared(err)
				}
			}
			if err := runColumnStoreCompactionAfterPrepareHook(prepared); err != nil {
				closeState()
				return stats, cleanupPrepared(err)
			}
			manifest, err := encodeColumnManifestForWrite(ColumnPublishManifestEncodeInput{
				Collection:             state.meta.Name,
				ColumnStore:            state.cfg,
				Operation:              ColumnPublishOperationInsert,
				AppliedCommandLSN:      state.cfg.RecoveryAuthoritativeAppliedCommandLSN,
				CurrentManifest:        state.cfg.ActiveManifest,
				CurrentManifestRecords: retainedRecords,
				Prepared:               prepared,
			})
			if err != nil {
				closeState()
				return stats, cleanupPrepared(fmt.Errorf("collections: insert-only merge manifest encode failed: %w", err))
			}
			updatedMeta, err := columnStoreCompactionUpdatedMeta(state.meta, manifest.Identity)
			if err != nil {
				closeState()
				return stats, cleanupPrepared(err)
			}
			policy, err := columnStoreCompactionManifestRootStoragePolicy(state)
			if err != nil {
				closeState()
				return stats, cleanupPrepared(err)
			}
			identityRecord := encodeColumnManifestIdentityRecordArray(manifest.Identity)
			deltaIter := columnStoreCompactionManifestDeltaIterator(identityRecord, state.records, manifest.Records)
			durableRequirements, err := stableColumnManifestDurableRequirements(manifest.Records, manifest.Identity.Generation, state.cfg.AssetManager.Namespace)
			if err != nil {
				_ = deltaIter.Close()
				closeState()
				return stats, cleanupPrepared(fmt.Errorf("collections: insert-only merge durable requirements: %w", err))
			}
			durableRequirements, _, err = c.unionTypedGraphBaseRequirements(durableRequirements, state.catalog.typedGraphBase)
			if err != nil {
				_ = deltaIter.Close()
				closeState()
				return stats, cleanupPrepared(err)
			}
			rootNames := []string{state.rootName}
			baseRootIDs := map[string]uint64{state.rootName: state.baseRoot}
			locatorRootName := collectionColumnRowLocatorRootName(state.meta.Name)
			locatorBaseRoot := state.catalog.rootID(locatorRootName)
			locatorPolicy, err := collectionRootStoragePolicyForDB(c.db, state.meta, locatorRootName)
			if err != nil {
				_ = deltaIter.Close()
				closeState()
				return stats, cleanupPrepared(err)
			}
			locatorDocuments := make([]columnWriteDocument, len(windowRows))
			for i := range windowRows {
				locatorDocuments[i].ID = windowRows[i].ID
			}
			locatorTable, err := buildColumnPrimaryRowLocatorTableWithOptions(ColumnPublishPlan{
				Operation:             ColumnPublishOperationInsert,
				AppliedCommandLSN:     state.cfg.RecoveryAuthoritativeAppliedCommandLSN,
				UpdatedActiveManifest: manifest.Identity,
				Rows:                  len(windowRows),
			}, locatorDocuments, columnPrimaryRowLocatorBuildOptions{
				snap:                  state.snap,
				roots:                 state.catalog.rootStack(locatorRootName),
				allowRange:            columnMetaAllowsRangeLocators(state.meta),
				supersededGenerations: genSet,
			})
			if err != nil {
				_ = deltaIter.Close()
				closeState()
				return stats, cleanupPrepared(err)
			}
			locatorIter := locatorTable.NewIterator(nil, nil)
			rootNames = append(rootNames, locatorRootName)
			baseRootIDs[locatorRootName] = locatorBaseRoot
			preflight := c.columnStoreCompactionRootDescriptorPreflight(state, rootNames, baseRootIDs)
			durableResources := prepared.stableResources
			prepared.stableResources = nil
			orderedInputs := []backenddb.StorageMaintenanceRootDeltaPublishInput{
				{
					BaseRoot:                    state.baseRoot,
					Iter:                        deltaIter,
					StoragePolicy:               policy,
					DurableResources:            durableResources,
					DurableResourceRequirements: durableRequirements,
				},
				{
					BaseRoot:      locatorBaseRoot,
					Iter:          locatorIter,
					StoragePolicy: locatorPolicy,
				},
			}
			newSystemRoot, rootIDs, err := c.db.PublishOrderedRootDeltaGroupWithPreflightMaintenanceSystemDeltaBuilder(
				storagemaintenance.ColumnAssetRewritePlan(),
				orderedInputs,
				preflight,
				func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
					return c.buildColumnAssetRewriteSystemDeltaIteratorForMeta(state.meta, updatedMeta, state.baseCommitSeq, state.baseSystemRoot, rootNames, baseRootIDs, rootIDs)
				},
			)
			closeState()
			if err != nil {
				if columnAssetRewritePublishFailedBeforeApply(err) {
					if errors.Is(err, ErrConcurrentMutation) && attempt < maxInsertOnlyMergePublishRetries {
						if cleanupErr := cleanupPrepared(nil); cleanupErr != nil {
							return stats, errors.Join(err, cleanupErr)
						}
						continue
					}
					return stats, cleanupPrepared(err)
				}
				return stats, err
			}
			if len(rootIDs) != len(rootNames) || rootIDs[0] == 0 {
				return stats, unexpectedOrderedRootCountError(state.meta.Name, len(rootNames), len(rootIDs))
			}
			stats.PhysicalBytesRead += physBytes
			stats.RowsScanned += len(windowRows)
			stats.Compacted = true
			stats.NewGeneration = manifest.Identity.Generation
			stats.ManifestRoot = rootIDs[0]
			stats.SystemRoot = newSystemRoot
			stats.ManifestRecordsAfter = len(manifest.Records)
			stats.RowsCompacted += len(windowRows)
			stats.AssetsPublished += len(prepared.Assets)
			stats.AggregateMetadataPublished += columnStoreCompactionAggregateMetadataAssets(prepared.Assets)
			stats.PublishedRefs = append(stats.PublishedRefs, columnStoreCompactionPreparedRefs(prepared.Assets)...)
			stats.SupersededRefs = append(stats.SupersededRefs, supersededRefs...)
			nextCatalog := cloneCatalogWithRootUpdates(state.catalog, updatedMeta, rootNames, rootIDs)
			c.setMeta(updatedMeta)
			c.rememberCatalogAtSystemRoot(newSystemRoot, nextCatalog)
			c.noteWriteDomainCatalog(newSystemRoot, nextCatalog)
			c.invalidateTypedGraphPublication()
			windowRows = nil
			locatorDocuments = nil
			locatorTable = nil
			runtime.GC()
			break
		}
	}
	return stats, nil
}

// AdvanceColumnAssetDurableFallback settles the current durable root and
// publishes one lightweight checkpointed commit so the previous durable
// fallback root advances past superseded column-asset segments, allowing
// ColumnAssetGC to physically unlink them.
func (c *Collection) AdvanceColumnAssetDurableFallback(ctx context.Context) error {
	if c == nil || c.db == nil {
		return errCollectionDBNil
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if err := c.db.Checkpoint(); err != nil {
		return err
	}
	payload, err := commitlog.EncodeRawKVBatchPayload(nil)
	if err != nil {
		return err
	}
	intent, err := c.db.NewCommandWALIntent(commitlog.CommandKindRawKVBatch, commitlog.CommandScopeRawKV, commitlog.PayloadFormatRawKVBatchV1, payload)
	if err != nil {
		return err
	}
	emptySystemDelta, err := memtable.NewWithCapacityMode(1, memtable.ModeHashSorted)
	if err != nil {
		return err
	}
	emptySystemDelta.Freeze()
	if _, _, err := c.db.PublishOrderedRootDeltaGroupWithPreflightCommandWALContextAndSystemDeltaBuilder(nil, nil, intent, func(_ backenddb.CommandWALPublishContext, _ []uint64) (iterator.UnsafeIterator, error) {
		return emptySystemDelta.NewIterator(nil, nil), nil
	}); err != nil {
		return err
	}
	return c.db.Checkpoint()
}
