package collections

import (
	"bytes"
	"context"
	"encoding/binary"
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
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
	"github.com/snissn/gomap/TreeDB/internal/storagemaintenance"
	"github.com/snissn/gomap/TreeDB/internal/typedcolumn"
)

// DefaultTargetMergedPartRows is the default row budget per merged generation
// when ColumnStoreCompact runs with MergeInsertOnlyParts enabled.
const DefaultTargetMergedPartRows = 128000

// DefaultMaxInsertOnlyMergeWindowsPerCommit is the default maximum number of
// insert-only merge windows committed in a single root-publication wave.
const DefaultMaxInsertOnlyMergeWindowsPerCommit = 32

// maxInsertOnlyMergeWavePreparedBytes bounds the total prepared asset bytes
// accumulated in a single commit wave before publishing atomically.
const maxInsertOnlyMergeWavePreparedBytes = 512 << 20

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
		logicalLen := int(ref.Length)
		if columnAssetIsEncryptedOnDisk(readCache.rootDir, ref) {
			logicalLen = int(ref.Length - columnAssetEncryptedOverhead)
		}
		if manifestBytes > logicalLen {
			return false, fmt.Errorf("collections: typed-column part manifest bytes=%d exceed ref length=%d", manifestBytes, logicalLen)
		}
		manifest := header
		if manifestBytes > len(header) {
			manifest, err = readCache.readRange(ref, 0, int64(manifestBytes))
			if err != nil {
				return false, err
			}
		}
		image, err := typedcolumn.ParseColumnPartImageManifest(manifest, logicalLen)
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
		if bytes.HasPrefix(rec.key, columnManifestAggregateRollupRecordPrefixBytes) {
			rollup, err := decodeColumnManifestAggregateRollupRecord(rec.key, rec.value)
			if err != nil {
				return nil, nil, err
			}
			drop := false
			for gen := range exclude {
				if gen <= rollup.CoveredGeneration {
					drop = true
					break
				}
			}
			if drop {
				rawSuperseded = append(rawSuperseded, rollup.AssetRef)
				continue
			}
			retainedRefs[rollup.AssetRef] = struct{}{}
			retained = append(retained, rec)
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

type insertOnlyColumnRoute struct {
	isTyped bool
	srcIdx  int
}

func (s columnStoreCompactionState) buildInsertOnlyColumnRoutes() ([]insertOnlyColumnRoute, int, int, error) {
	columns := s.cfg.Columns
	routes := make([]insertOnlyColumnRoute, len(columns))
	rowCols := 0
	typedCols := 0
	for i, col := range columns {
		switch columnStoreColumnOwnerOrRowAsset(col) {
		case TypedStorageOwnerRowAsset:
			routes[i] = insertOnlyColumnRoute{isTyped: false, srcIdx: rowCols}
			rowCols++
		case TypedStorageOwnerColumnPart:
			routes[i] = insertOnlyColumnRoute{isTyped: true, srcIdx: typedCols}
			typedCols++
		default:
			return nil, 0, 0, fmt.Errorf("collections: column reconstruction unsupported owner %q for column %q", col.Owner, col.Name)
		}
	}
	return routes, rowCols, typedCols, nil
}

func (c *Collection) loadInsertOnlyTypedCompactPart(
	state columnStoreCompactionState,
	generation uint64,
	fields []TypedStorageField,
	dictModes map[string]typedColumnAdapterDictionaryMode,
	typedCache *typedColumnPartReconstructionCache,
	dst *typedColumnCompactPart,
) error {
	ref, found, err := c.typedColumnPartRefForGenerationWithCache(state.snap, state.baseRoot, state.cfg, generation, typedCache)
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("collections: typed-column reconstruction missing typed_column_part asset for generation=%d", generation)
	}
	raw, err := typedCache.ReadCache.read(ref.Ref, nil)
	if err != nil {
		return fmt.Errorf("collections: typed-column reconstruction read generation=%d part_id=%d: %w", ref.Ref.Generation, ref.Ref.PartID, err)
	}
	part, err := typedColumnAdapterPartFromBytesForReconstruction(typedColumnAdapterOptions{
		Fields:          fields,
		SchemaVersion:   uint32(state.cfg.SchemaHash),
		DictionaryModes: dictModes,
	}, raw)
	if err != nil {
		return fmt.Errorf("collections: typed-column reconstruction decode generation=%d part_id=%d: %w", ref.Ref.Generation, ref.Ref.PartID, err)
	}
	if err := dst.decodeFromPart(part, typedCache.ReadCache.lastView); err != nil {
		return err
	}
	if len(dst.columns) != len(fields) {
		return fmt.Errorf("collections: typed-column reconstruction decoded fields=%d want %d", len(dst.columns), len(fields))
	}
	return nil
}

func (c *Collection) materializeInsertOnlyWindowRows(ctx context.Context, state columnStoreCompactionState, genSet map[uint64]struct{}, readIntegrity ColumnAssetReadIntegrity) ([]columnDeclaredRow, int64, error) {
	rows, _, physBytes, err := c.materializeInsertOnlyWindowRowsWithSlabs(ctx, state, genSet, readIntegrity)
	return rows, physBytes, err
}

func (c *Collection) materializeInsertOnlyWindowRowsWithSlabs(ctx context.Context, state columnStoreCompactionState, genSet map[uint64]struct{}, readIntegrity ColumnAssetReadIntegrity) ([]columnDeclaredRow, [][]columnDeclaredValue, int64, error) {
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
		return nil, nil, 0, err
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
		return nil, nil, 0, nil
	}

	colRoutes, expectedRowCols, expectedTypedCols, err := state.buildInsertOnlyColumnRoutes()
	if err != nil {
		return nil, nil, 0, err
	}

	hasTypedOwners := columnStoreHasTypedColumnPartOwners(state.cfg) && expectedTypedCols > 0
	var typedFields []TypedStorageField
	var typedDictModes map[string]typedColumnAdapterDictionaryMode
	var typedRefs map[uint64]columnManifestAssetRefForScan
	typedRefsLoaded := false
	if hasTypedOwners {
		typedFields = columnStoreTypedColumnPartFields(state.cfg)
		if len(typedFields) == 0 {
			hasTypedOwners = false
		} else {
			typedDictModes = typedColumnValuesByCodeDictionaryModes(typedFields)
			if state.cfg.ActiveManifest == nil || state.cfg.ActiveManifest.Format != columnSourceDirectoryFormatV2 {
				refs, err := typedColumnPartRefsByGenerationFromManifestRecords(state.records, state.cfg.AssetManager.Namespace)
				if err != nil {
					return nil, nil, 0, err
				}
				typedRefs = refs
				typedRefsLoaded = true
			}
		}
	}

	const slabRows = 4096
	numCols := len(state.cfg.Columns)

	if len(view.AssetRefs) >= 2 && runtime.GOMAXPROCS(0) > 1 {
		return c.materializeInsertOnlyWindowRowsParallel(ctx, state, view, readIntegrity, colRoutes, expectedRowCols, hasTypedOwners, typedFields, typedDictModes, typedRefs, typedRefsLoaded, slabRows, numCols)
	}

	readCache, err := newColumnPhysicalAssetReadCacheWithIntegrity(c.db.ColumnAssetRootDir(), state.cfg.AssetManager.Namespace, readIntegrity)
	if err != nil {
		return nil, nil, 0, err
	}
	readCache.operationLocal = c.nativeOperationLocalReads
	defer func() { _ = readCache.close() }()

	typedReadCache, err := newColumnPhysicalAssetReadCacheWithIntegrity(c.db.ColumnAssetRootDir(), state.cfg.AssetManager.Namespace, readIntegrity)
	if err != nil {
		return nil, nil, 0, err
	}
	typedReadCache.operationLocal = c.nativeOperationLocalReads
	defer func() { _ = typedReadCache.close() }()

	typedCache := typedColumnPartReconstructionCache{
		ReadCache:  &typedReadCache,
		Refs:       typedRefs,
		RefsLoaded: typedRefsLoaded,
	}
	var valuesSlab []columnDeclaredValue
	var allocatedSlabs [][]columnDeclaredValue
	var rawScratch []byte
	var compactPart typedColumnCompactPart
	defer func() {
		compactPart.resetRefs()
	}()

	totalRowsHint := 0
	for _, ref := range view.AssetRefs {
		if ref.Rows > 0 {
			totalRowsHint += ref.Rows
		}
	}
	rows := make([]columnDeclaredRow, 0, totalRowsHint)
	var totalBytes int64
	for idx := range view.AssetRefs {
		var assetRows []columnDeclaredRow
		var physBytes int64
		assetRows, physBytes, rawScratch, err = c.materializeInsertOnlySingleAssetRows(
			ctx,
			state,
			view,
			idx,
			readIntegrity,
			&readCache,
			&typedCache,
			colRoutes,
			expectedRowCols,
			hasTypedOwners,
			typedFields,
			typedDictModes,
			&compactPart,
			slabRows,
			numCols,
			rawScratch,
			&valuesSlab,
			&allocatedSlabs,
		)
		totalBytes += physBytes
		if err != nil {
			if len(allocatedSlabs) > 0 && len(valuesSlab) > 0 {
				lastIdx := len(allocatedSlabs) - 1
				allocatedSlabs[lastIdx] = allocatedSlabs[lastIdx][:len(allocatedSlabs[lastIdx])-len(valuesSlab)]
				valuesSlab = nil
			}
			releaseColumnDeclaredValueSlabs(allocatedSlabs)
			return nil, nil, totalBytes, err
		}
		if len(rows) == 0 && len(view.AssetRefs) == 1 {
			rows = assetRows
		} else {
			rows = append(rows, assetRows...)
		}
	}
	if len(allocatedSlabs) > 0 && len(valuesSlab) > 0 {
		lastIdx := len(allocatedSlabs) - 1
		allocatedSlabs[lastIdx] = allocatedSlabs[lastIdx][:len(allocatedSlabs[lastIdx])-len(valuesSlab)]
	}
	return rows, allocatedSlabs, totalBytes, nil
}

func (c *Collection) materializeInsertOnlySingleAssetRows(
	ctx context.Context,
	state columnStoreCompactionState,
	view columnPhysicalScanSnapshotView,
	assetIdx int,
	readIntegrity ColumnAssetReadIntegrity,
	readCache *columnPhysicalAssetReadCache,
	typedCache *typedColumnPartReconstructionCache,
	colRoutes []insertOnlyColumnRoute,
	expectedRowCols int,
	hasTypedOwners bool,
	typedFields []TypedStorageField,
	typedDictModes map[string]typedColumnAdapterDictionaryMode,
	compactPart *typedColumnCompactPart,
	slabRows int,
	numCols int,
	rawScratch []byte,
	valuesSlab *[]columnDeclaredValue,
	allocatedSlabs *[][]columnDeclaredValue,
) ([]columnDeclaredRow, int64, []byte, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, 0, rawScratch, err
		}
	}
	assetRef := view.AssetRefs[assetIdx]
	ref := assetRef.Ref

	// Fast path: V7/V8/V10 encoded-ID physical assets (dense_id_range /
	// fixed_id / fixed_id_blocks_zstd) carry zero inline row columns, so all
	// columns come from typed_column_part. Bypass per-row visitor dispatch and
	// materialize IDs + typed columns in L2-cache-friendly tiles directly into
	// pre-zeroed value slabs.
	if expectedRowCols == 0 && (numCols == 0 || hasTypedOwners) && view.Config.Enabled && view.Config.ActiveManifest != nil {
		raw, err := readCache.read(ref, rawScratch)
		if err != nil {
			return nil, 0, rawScratch, fmt.Errorf("collections: column physical scan read generation=%d part_id=%d: %w", ref.Generation, ref.PartID, err)
		}
		rawScratch = raw
		physBytes := int64(len(raw))
		meta, ok, err := parseColumnPhysicalAssetEncodedIDMeta(raw, ref, &view, assetRef.Reason)
		if err != nil {
			return nil, physBytes, rawScratch, fmt.Errorf("collections: column physical scan decode generation=%d part_id=%d: %w", ref.Generation, ref.PartID, err)
		}
		if ok {
			if meta.RowCount > 0 && meta.Operation == ColumnPublishOperationDelete {
				return nil, physBytes, rawScratch, fmt.Errorf("collections: column physical scan decode generation=%d part_id=%d: %w", ref.Generation, ref.PartID, errors.New("collections: unexpected delete row during insert-only part merge"))
			}
			if meta.RowCount == 0 {
				return nil, physBytes, rawScratch, nil
			}
			if hasTypedOwners {
				if err := c.loadInsertOnlyTypedCompactPart(state, meta.Generation, typedFields, typedDictModes, typedCache, compactPart); err != nil {
					return nil, physBytes, rawScratch, fmt.Errorf("collections: column physical scan decode generation=%d part_id=%d: %w", ref.Generation, ref.PartID, err)
				}
				defer compactPart.resetRefs()
				if meta.RowCount > compactPart.rows {
					return nil, physBytes, rawScratch, fmt.Errorf("collections: column physical scan decode generation=%d part_id=%d: collections: typed-column reconstruction row_index=%d outside typed_column_part rows=%d", ref.Generation, ref.PartID, compactPart.rows, compactPart.rows)
				}
			}

			assetRows := make([]columnDeclaredRow, meta.RowCount)
			if meta.IsDenseIDRange {
				idArena := make([]byte, meta.RowCount*8)
				baseID := meta.BaseID
				for i := 0; i < meta.RowCount; i++ {
					off := i * 8
					binary.BigEndian.PutUint64(idArena[off:off+8], baseID+uint64(i))
					assetRows[i].ID = idArena[off : off+8 : off+8]
				}
			} else if meta.IsFixedIDBlocksZSTD {
				idWidth := meta.IDWidth
				idArena, err := decodeColumnPhysicalFixedIDBlocksIntoArena(ctx, raw, meta.FixedIDBlocks)
				if err != nil {
					if ctx != nil && ctx.Err() != nil {
						return nil, physBytes, rawScratch, ctx.Err()
					}
					return nil, physBytes, rawScratch, fmt.Errorf("collections: column physical scan decode generation=%d part_id=%d: %w", ref.Generation, ref.PartID, err)
				}
				for i := 0; i < meta.RowCount; i++ {
					off := i * idWidth
					assetRows[i].ID = idArena[off : off+idWidth : off+idWidth]
				}
			} else {
				idWidth := meta.IDWidth
				idArena := make([]byte, meta.RowCount*idWidth)
				copy(idArena, meta.FixedIDBytes)
				for i := 0; i < meta.RowCount; i++ {
					off := i * idWidth
					assetRows[i].ID = idArena[off : off+idWidth : off+idWidth]
				}
			}

			if numCols > 0 {
				// Seal any partially-used tail slab from an earlier fallback asset
				// before appending full fast-path slabs.
				if len(*allocatedSlabs) > 0 && len(*valuesSlab) > 0 {
					lastIdx := len(*allocatedSlabs) - 1
					(*allocatedSlabs)[lastIdx] = (*allocatedSlabs)[lastIdx][:len((*allocatedSlabs)[lastIdx])-len(*valuesSlab)]
					*valuesSlab = nil
				}
				const tileRows = 256
				for chunkStart := 0; chunkStart < meta.RowCount; chunkStart += slabRows {
					chunkLen := meta.RowCount - chunkStart
					if chunkLen > slabRows {
						chunkLen = slabRows
					}
					slab := acquireColumnDeclaredValueSlabLoose(chunkLen * numCols)
					*allocatedSlabs = append(*allocatedSlabs, slab)
					for i := 0; i < chunkLen; i++ {
						off := i * numCols
						assetRows[chunkStart+i].Values = slab[off : off+numCols : off+numCols]
					}
					for tileStart := 0; tileStart < chunkLen; tileStart += tileRows {
						if ctx != nil {
							if err := ctx.Err(); err != nil {
								return nil, physBytes, rawScratch, err
							}
						}
						tileLen := chunkLen - tileStart
						if tileLen > tileRows {
							tileLen = tileRows
						}
						tileDst := slab[tileStart*numCols : (tileStart+tileLen)*numCols]
						for colIdx, route := range colRoutes {
							if err := compactPart.writeColumnRangeZeroed(route.srcIdx, chunkStart+tileStart, tileLen, tileDst, colIdx, numCols); err != nil {
								return nil, physBytes, rawScratch, fmt.Errorf("collections: column physical scan decode generation=%d part_id=%d: %w", ref.Generation, ref.PartID, err)
							}
						}
					}
				}
			}
			return assetRows, physBytes, rawScratch, nil
		}
	}

	// Fallback path: non-encoded-ID assets or assets with inline row columns.
	subView := view
	subView.AssetRefs = view.AssetRefs[assetIdx : assetIdx+1]
	if len(view.TypedColumnPartRefs) > 0 {
		var genTyped []columnManifestAssetRefForScan
		for _, tref := range view.TypedColumnPartRefs {
			if tref.Ref.Generation == ref.Generation {
				genTyped = append(genTyped, tref)
			}
		}
		subView.TypedColumnPartRefs = genTyped
	}
	var shouldCancel func() bool
	if ctx != nil {
		shouldCancel = func() bool { return ctx.Err() != nil }
	}
	var assetRows []columnDeclaredRow
	var idArena []byte
	workerSlabRows := slabRows
	if hint := assetRef.Rows; hint > 0 {
		assetRows = make([]columnDeclaredRow, 0, hint)
		idArena = make([]byte, 0, hint*24)
		if hint < workerSlabRows {
			workerSlabRows = hint
		}
	}
	var compactGen uint64
	compactLoaded := false
	rowsSinceCheck := 0
	diag, err := c.scanColumnPhysicalRowsInSnapshotView(subView, columnPhysicalScanRequest{
		ReadIntegrity: readIntegrity,
		ReadCache:     readCache,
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
			if len(row.Values) != expectedRowCols {
				if len(row.Values) < expectedRowCols {
					return fmt.Errorf("collections: column reconstruction missing typed_row_asset values=%d want %d", len(row.Values), expectedRowCols)
				}
				return fmt.Errorf("collections: column reconstruction unused typed_row_asset values=%d", len(row.Values)-expectedRowCols)
			}
			partRow := 0
			if hasTypedOwners {
				if !compactLoaded || compactGen != row.Generation {
					if err := c.loadInsertOnlyTypedCompactPart(state, row.Generation, typedFields, typedDictModes, typedCache, compactPart); err != nil {
						return err
					}
					compactGen = row.Generation
					compactLoaded = true
				}
				var err error
				partRow, err = compactPart.resolveRow(row.RowIndex)
				if err != nil {
					return err
				}
			}
			idStart := len(idArena)
			idArena = append(idArena, row.ID...)
			rowID := idArena[idStart:len(idArena):len(idArena)]
			var rowVals []columnDeclaredValue
			if numCols > 0 {
				if len(*valuesSlab) < numCols {
					if len(*allocatedSlabs) > 0 && len(*valuesSlab) > 0 {
						lastIdx := len(*allocatedSlabs) - 1
						(*allocatedSlabs)[lastIdx] = (*allocatedSlabs)[lastIdx][:len((*allocatedSlabs)[lastIdx])-len(*valuesSlab)]
					}
					*valuesSlab = acquireColumnDeclaredValueSlabLoose(workerSlabRows * numCols)
					*allocatedSlabs = append(*allocatedSlabs, *valuesSlab)
				}
				dst := (*valuesSlab)[:numCols:numCols]
				*valuesSlab = (*valuesSlab)[numCols:]
				for colIdx, route := range colRoutes {
					if route.isTyped {
						if err := compactPart.writeValueAt(route.srcIdx, partRow, &dst[colIdx]); err != nil {
							return err
						}
					} else {
						cloneColumnDeclaredValueInto(&dst[colIdx], row.Values[route.srcIdx])
					}
				}
				rowVals = dst
			}
			assetRows = append(assetRows, columnDeclaredRow{
				ID:     rowID,
				Values: rowVals,
			})
			return nil
		},
	})
	compactPart.resetRefs()
	return assetRows, diag.PhysicalBytesScanned, rawScratch, err
}

func (c *Collection) materializeInsertOnlyWindowRowsParallel(
	ctx context.Context,
	state columnStoreCompactionState,
	view columnPhysicalScanSnapshotView,
	readIntegrity ColumnAssetReadIntegrity,
	colRoutes []insertOnlyColumnRoute,
	expectedRowCols int,
	hasTypedOwners bool,
	typedFields []TypedStorageField,
	typedDictModes map[string]typedColumnAdapterDictionaryMode,
	typedRefs map[uint64]columnManifestAssetRefForScan,
	typedRefsLoaded bool,
	slabRows int,
	numCols int,
) ([]columnDeclaredRow, [][]columnDeclaredValue, int64, error) {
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
	perWorkerSlabs := make([][][]columnDeclaredValue, workers)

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
		go func(workerIdx int) {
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
			var valuesSlab []columnDeclaredValue
			var workerSlabs [][]columnDeclaredValue
			var rawScratch []byte
			var compactPart typedColumnCompactPart
			defer func() {
				compactPart.resetRefs()
				if len(workerSlabs) > 0 && len(valuesSlab) > 0 {
					lastIdx := len(workerSlabs) - 1
					workerSlabs[lastIdx] = workerSlabs[lastIdx][:len(workerSlabs[lastIdx])-len(valuesSlab)]
				}
				perWorkerSlabs[workerIdx] = workerSlabs
			}()

			for {
				if workCtx.Err() != nil {
					return
				}
				idx := int(nextIdx.Add(1) - 1)
				if idx >= len(view.AssetRefs) {
					return
				}
				var assetRows []columnDeclaredRow
				var physBytes int64
				assetRows, physBytes, rawScratch, err = c.materializeInsertOnlySingleAssetRows(
					workCtx,
					state,
					view,
					idx,
					readIntegrity,
					&readCache,
					&typedCache,
					colRoutes,
					expectedRowCols,
					hasTypedOwners,
					typedFields,
					typedDictModes,
					&compactPart,
					slabRows,
					numCols,
					rawScratch,
					&valuesSlab,
					&workerSlabs,
				)
				perAssetBytes[idx] = physBytes
				if err != nil {
					recordErr(err)
					return
				}
				perAssetRows[idx] = assetRows
			}
		}(w)
	}
	wg.Wait()

	var totalBytes int64
	for _, b := range perAssetBytes {
		totalBytes += b
	}
	totalSlabs := 0
	for _, ws := range perWorkerSlabs {
		totalSlabs += len(ws)
	}
	allSlabs := make([][]columnDeclaredValue, 0, totalSlabs)
	for _, ws := range perWorkerSlabs {
		allSlabs = append(allSlabs, ws...)
	}
	if firstErr != nil {
		releaseColumnDeclaredValueSlabs(allSlabs)
		return nil, nil, totalBytes, firstErr
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			releaseColumnDeclaredValueSlabs(allSlabs)
			return nil, nil, totalBytes, err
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
	return rows, allSlabs, totalBytes, nil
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

func columnPrimaryRowLocatorRangeOverlapsAny(firstKey, lastKey []byte, prior []columnPrimaryRowLocatorWaveWindow) bool {
	for i := range prior {
		if !prior[i].hasRange {
			continue
		}
		if bytes.Compare(firstKey, prior[i].lastKey) <= 0 && bytes.Compare(lastKey, prior[i].firstKey) >= 0 {
			return true
		}
	}
	return false
}

func (c *Collection) columnStoreCompactInsertOnlyMerge(ctx context.Context, windows [][]uint64, opts ColumnStoreCompactOptions, initialStats ColumnStoreCompactStats) (ColumnStoreCompactStats, error) {
	stats := initialStats
	if len(windows) == 0 {
		return stats, nil
	}
	maxWindowsPerCommit := opts.MaxWindowsPerCommit
	if maxWindowsPerCommit <= 0 {
		maxWindowsPerCommit = DefaultMaxInsertOnlyMergeWindowsPerCommit
	}
	type wavePreparedItem struct {
		prepared  ColumnPublishPreparedAssets
		physBytes int64
		rows      int
		locator   columnPrimaryRowLocatorWaveWindow
	}
	for startIdx := 0; startIdx < len(windows); {
		for attempt := 0; ; attempt++ {
			if err := ctx.Err(); err != nil {
				return stats, err
			}
			state, closeState, err := c.loadColumnStoreCompactionState(ctx)
			if err != nil {
				return stats, err
			}
			allowRange := columnMetaAllowsRangeLocators(state.meta)
			locatorRootName := collectionColumnRowLocatorRootName(state.meta.Name)
			locatorRoots := state.catalog.rootStack(locatorRootName)

			var waveItems []wavePreparedItem
			var waveLocators []columnPrimaryRowLocatorWaveWindow
			var mergedStableResources *rootpublication.StableResourceSet
			waveGenSet := make(map[uint64]struct{})
			var wavePreparedBytes int64
			var waveSkippedPhysBytes int64
			waveEndIdx := startIdx

			releaseWaveStable := func() {
				if mergedStableResources != nil {
					mergedStableResources.Release()
					mergedStableResources = nil
				}
				for i := range waveItems {
					if waveItems[i].prepared.stableResources != nil {
						waveItems[i].prepared.stableResources.Release()
						waveItems[i].prepared.stableResources = nil
					}
				}
			}
			cleanupWave := func(baseErr error) error {
				releaseWaveStable()
				var cleanupErrs []error
				if baseErr != nil {
					cleanupErrs = append(cleanupErrs, baseErr)
				}
				for i := range waveItems {
					if !waveItems[i].prepared.stableResourcesRequired {
						if cleanupErr := cleanupColumnPreparedAssets(c.db.ColumnAssetRootDir(), waveItems[i].prepared.Assets); cleanupErr != nil {
							cleanupErrs = append(cleanupErrs, cleanupErr)
						}
					}
				}
				return errors.Join(cleanupErrs...)
			}

			for idx := startIdx; idx < len(windows) && len(waveItems) < maxWindowsPerCommit; idx++ {
				if len(waveItems) > 0 && wavePreparedBytes >= maxInsertOnlyMergeWavePreparedBytes {
					break
				}
				if err := ctx.Err(); err != nil {
					closeState()
					return stats, cleanupWave(err)
				}
				winGens := windows[idx]
				winGenSet := make(map[uint64]struct{}, len(winGens))
				for _, g := range winGens {
					winGenSet[g] = struct{}{}
				}
				allPresent, err := manifestRecordsContainAllGenerations(state.records, winGenSet)
				if err != nil {
					closeState()
					return stats, cleanupWave(err)
				}
				if !allPresent {
					waveEndIdx = idx + 1
					continue
				}
				windowRows, windowSlabs, physBytes, err := c.materializeInsertOnlyWindowRowsWithSlabs(ctx, state, winGenSet, opts.ReadIntegrity)
				if err != nil {
					closeState()
					return stats, cleanupWave(err)
				}
				if len(windowRows) == 0 {
					releaseColumnDeclaredValueSlabs(windowSlabs)
					waveSkippedPhysBytes += physBytes
					waveEndIdx = idx + 1
					continue
				}
				targetGen := state.manifest.Generation + 1 + uint64(len(waveItems))
				prepCfg := state.cfg.copy()
				prevIdentity := ColumnManifestIdentity{Generation: targetGen - 1}
				prepCfg.ActiveManifest = &prevIdentity
				allowCompactionZSTD := false
				if opts.TypedColumnCompression != "" {
					if opts.TypedColumnCompression == ColumnStoreTypedColumnCompressionZSTD {
						allowCompactionZSTD = true
					} else {
						prepCfg.TypedColumnCompression = opts.TypedColumnCompression
					}
				}
				prepared, err := c.prepareColumnStoreCompactionAssetsWithConfig(state, prepCfg, allowCompactionZSTD, windowRows)
				releaseColumnDeclaredValueSlabs(windowSlabs)
				if err != nil {
					closeState()
					return stats, cleanupWave(err)
				}
				if prepared.stableResourcesRequired || prepared.stableResources != nil {
					if err := validateStableColumnResourcesMatchPrepared(prepared.Assets, prepared.stableResources); err != nil {
						if prepared.stableResources != nil {
							prepared.stableResources.Release()
							prepared.stableResources = nil
						}
						if !prepared.stableResourcesRequired {
							err = errors.Join(err, cleanupColumnPreparedAssets(c.db.ColumnAssetRootDir(), prepared.Assets))
						}
						closeState()
						return stats, cleanupWave(err)
					}
				}
				locatorDocs := make([]columnWriteDocument, len(windowRows))
				for i := range windowRows {
					locatorDocs[i].ID = windowRows[i].ID
				}
				locWin := columnPrimaryRowLocatorWaveWindow{
					generation:        targetGen,
					appliedCommandLSN: state.cfg.RecoveryAuthoritativeAppliedCommandLSN,
				}
				if allowRange {
					winPlan := ColumnPublishPlan{
						Operation:             ColumnPublishOperationInsert,
						AppliedCommandLSN:     state.cfg.RecoveryAuthoritativeAppliedCommandLSN,
						UpdatedActiveManifest: ColumnManifestIdentity{Generation: targetGen},
						Rows:                  len(windowRows),
					}
					if r, firstKey, lastKey, ok := detectColumnPrimaryRowLocatorRange(winPlan, locatorDocs); ok &&
						!columnPrimaryRowLocatorRangeOverlapsAny(firstKey, lastKey, waveLocators) {
						supersededCheck := make(map[uint64]struct{}, len(waveGenSet)+len(winGenSet))
						for g := range waveGenSet {
							supersededCheck[g] = struct{}{}
						}
						for g := range winGenSet {
							supersededCheck[g] = struct{}{}
						}
						canEmit, err := columnPrimaryRowLocatorRangeCanEmit(state.snap, locatorRoots, firstKey, lastKey, supersededCheck)
						if err != nil {
							if prepared.stableResources != nil {
								prepared.stableResources.Release()
								prepared.stableResources = nil
							}
							if !prepared.stableResourcesRequired {
								err = errors.Join(err, cleanupColumnPreparedAssets(c.db.ColumnAssetRootDir(), prepared.Assets))
							}
							closeState()
							return stats, cleanupWave(err)
						}
						if canEmit {
							locWin.hasRange = true
							locWin.rangeValue = r
							locWin.firstKey = bytes.Clone(firstKey)
							locWin.lastKey = bytes.Clone(lastKey)
							locatorDocs = nil
						}
					}
				}
				if !locWin.hasRange {
					locWin.documents = locatorDocs
					wavePreparedBytes += int64(len(locatorDocs)) * 64
				}
				for _, asset := range prepared.Assets {
					wavePreparedBytes += asset.Bytes
				}
				waveItems = append(waveItems, wavePreparedItem{
					prepared:  prepared,
					physBytes: physBytes,
					rows:      len(windowRows),
					locator:   locWin,
				})
				waveLocators = append(waveLocators, locWin)
				for g := range winGenSet {
					waveGenSet[g] = struct{}{}
				}
				waveEndIdx = idx + 1
				windowRows = nil
			}

			if len(waveItems) == 0 {
				stats.PhysicalBytesRead += waveSkippedPhysBytes
				closeState()
				startIdx = waveEndIdx
				break
			}

			combinedPrepared := ColumnPublishPreparedAssets{}
			for i := range waveItems {
				combinedPrepared.RowCount += waveItems[i].prepared.RowCount
				combinedPrepared.Assets = append(combinedPrepared.Assets, waveItems[i].prepared.Assets...)
				if waveItems[i].prepared.stableResourcesRequired {
					combinedPrepared.stableResourcesRequired = true
				}
				if len(waveItems[i].prepared.ownedSegmentFileIDs) > 0 {
					if combinedPrepared.ownedSegmentFileIDs == nil {
						combinedPrepared.ownedSegmentFileIDs = make(map[uint32]struct{}, len(waveItems[i].prepared.ownedSegmentFileIDs))
					}
					for fid := range waveItems[i].prepared.ownedSegmentFileIDs {
						combinedPrepared.ownedSegmentFileIDs[fid] = struct{}{}
					}
				}
			}

			if err := runColumnStoreCompactionAfterPrepareHook(combinedPrepared); err != nil {
				closeState()
				return stats, cleanupWave(err)
			}

			var stableBuilder *rootpublication.StableResourceSetBuilder
			for i := range waveItems {
				res := waveItems[i].prepared.stableResources
				if res == nil {
					continue
				}
				if stableBuilder == nil {
					stableBuilder = rootpublication.NewStableResourceSetBuilder()
				}
				waveItems[i].prepared.stableResources = nil
				if err := stableBuilder.Merge(res); err != nil {
					res.Release()
					stableBuilder.Abandon()
					closeState()
					return stats, cleanupWave(err)
				}
			}
			if stableBuilder != nil {
				frozen, err := stableBuilder.Freeze()
				if err != nil {
					stableBuilder.Abandon()
					closeState()
					return stats, cleanupWave(err)
				}
				mergedStableResources = frozen
			}

			retainedRecords, supersededRefs, err := filterManifestRecordsExcludingGenerations(state.records, waveGenSet, state.manifest.Generation, state.cfg.AssetManager.Namespace)
			if err != nil {
				closeState()
				return stats, cleanupWave(err)
			}
			finalGen := state.manifest.Generation + uint64(len(waveItems))
			manifest, err := encodeColumnManifestAtGeneration(ColumnPublishManifestEncodeInput{
				Collection:             state.meta.Name,
				ColumnStore:            state.cfg,
				Operation:              ColumnPublishOperationInsert,
				AppliedCommandLSN:      state.cfg.RecoveryAuthoritativeAppliedCommandLSN,
				CurrentManifest:        state.cfg.ActiveManifest,
				CurrentManifestRecords: retainedRecords,
				Prepared:               combinedPrepared,
			}, finalGen)
			if err != nil {
				closeState()
				return stats, cleanupWave(fmt.Errorf("collections: insert-only merge manifest encode failed: %w", err))
			}
			updatedMeta, err := columnStoreCompactionUpdatedMeta(state.meta, manifest.Identity)
			if err != nil {
				closeState()
				return stats, cleanupWave(err)
			}
			policy, err := columnStoreCompactionManifestRootStoragePolicy(state)
			if err != nil {
				closeState()
				return stats, cleanupWave(err)
			}
			identityRecord := encodeColumnManifestIdentityRecordArray(manifest.Identity)
			deltaIter := columnStoreCompactionManifestDeltaIterator(identityRecord, state.records, manifest.Records)
			durableRequirements, err := stableColumnManifestDurableRequirements(manifest.Records, manifest.Identity.Generation, state.cfg.AssetManager.Namespace)
			if err != nil {
				_ = deltaIter.Close()
				closeState()
				return stats, cleanupWave(fmt.Errorf("collections: insert-only merge durable requirements: %w", err))
			}
			durableRequirements, _, err = c.unionTypedGraphBaseRequirements(durableRequirements, state.catalog.typedGraphBase)
			if err != nil {
				_ = deltaIter.Close()
				closeState()
				return stats, cleanupWave(err)
			}
			rootNames := []string{state.rootName}
			baseRootIDs := map[string]uint64{state.rootName: state.baseRoot}
			var locatorBaseRoot uint64
			var locatorPolicy backenddb.OrderedRootStoragePolicy
			var locatorIter iterator.UnsafeIterator
			var locatorTable memtable.Table
			if !columnStoreOmitPrimaryKeyIndex(state.meta) {
				locatorBaseRoot = state.catalog.rootID(locatorRootName)
				locatorPolicy, err = collectionRootStoragePolicyForDB(c.db, state.meta, locatorRootName)
				if err != nil {
					_ = deltaIter.Close()
					closeState()
					return stats, cleanupWave(err)
				}
				locatorTable, err = buildColumnPrimaryRowLocatorTableForCompactionWave(waveLocators, columnPrimaryRowLocatorBuildOptions{
					snap:                  state.snap,
					roots:                 locatorRoots,
					allowRange:            allowRange,
					supersededGenerations: waveGenSet,
				})
				if err != nil {
					_ = deltaIter.Close()
					closeState()
					return stats, cleanupWave(err)
				}
				locatorIter = locatorTable.NewIterator(nil, nil)
				rootNames = append(rootNames, locatorRootName)
				baseRootIDs[locatorRootName] = locatorBaseRoot
			}
			preflight := c.columnStoreCompactionRootDescriptorPreflight(state, rootNames, baseRootIDs)
			publishResources := mergedStableResources
			mergedStableResources = nil
			orderedInputs := []backenddb.StorageMaintenanceRootDeltaPublishInput{
				{
					BaseRoot:                    state.baseRoot,
					Iter:                        deltaIter,
					StoragePolicy:               policy,
					DurableResources:            publishResources,
					DurableResourceRequirements: durableRequirements,
				},
			}
			if locatorIter != nil {
				orderedInputs = append(orderedInputs, backenddb.StorageMaintenanceRootDeltaPublishInput{
					BaseRoot:      locatorBaseRoot,
					Iter:          locatorIter,
					StoragePolicy: locatorPolicy,
				})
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
						if cleanupErr := cleanupWave(nil); cleanupErr != nil {
							return stats, errors.Join(err, cleanupErr)
						}
						continue
					}
					return stats, cleanupWave(err)
				}
				return stats, err
			}
			if len(rootIDs) != len(rootNames) || rootIDs[0] == 0 {
				return stats, unexpectedOrderedRootCountError(state.meta.Name, len(rootNames), len(rootIDs))
			}
			wavePhysBytes := waveSkippedPhysBytes
			waveRows := 0
			for i := range waveItems {
				wavePhysBytes += waveItems[i].physBytes
				waveRows += waveItems[i].rows
			}
			stats.PhysicalBytesRead += wavePhysBytes
			stats.RowsScanned += waveRows
			stats.Compacted = true
			stats.Commits++
			stats.NewGeneration = manifest.Identity.Generation
			stats.ManifestRoot = rootIDs[0]
			stats.SystemRoot = newSystemRoot
			stats.ManifestRecordsAfter = len(manifest.Records)
			stats.RowsCompacted += waveRows
			stats.AssetsPublished += len(combinedPrepared.Assets)
			stats.AggregateMetadataPublished += columnStoreCompactionAggregateMetadataAssets(combinedPrepared.Assets)
			stats.PublishedRefs = append(stats.PublishedRefs, columnStoreCompactionPreparedRefs(combinedPrepared.Assets)...)
			stats.SupersededRefs = append(stats.SupersededRefs, supersededRefs...)
			nextCatalog := cloneCatalogWithRootUpdates(state.catalog, updatedMeta, rootNames, rootIDs)
			c.setMeta(updatedMeta)
			c.rememberCatalogAtSystemRoot(newSystemRoot, nextCatalog)
			c.noteWriteDomainCatalog(newSystemRoot, nextCatalog)
			c.invalidateTypedGraphPublication()
			waveItems = nil
			waveLocators = nil
			locatorTable = nil
			startIdx = waveEndIdx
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
	emptySystemDelta, err := memtable.NewWithCapacityMode(1, memtable.ModeBTree)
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
