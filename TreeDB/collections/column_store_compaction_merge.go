package collections

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"runtime"
	"runtime/debug"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"unsafe"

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

// maxInsertOnlyMergeWavePreparedBytes bounds the base prepared asset bytes
// accumulated in a single serial commit wave before publishing atomically.
const maxInsertOnlyMergeWavePreparedBytes = 512 << 20

// maxInsertOnlyMergeParallelWavePreparedBytes caps the scaled prepared disk
// asset bytes accumulated in a parallel multi-window commit wave.
const maxInsertOnlyMergeParallelWavePreparedBytes = 4 << 30

// maxInsertOnlyMergeWaveLocatorBytes bounds the in-memory non-range primary row
// locator documents retained across a single commit wave.
const maxInsertOnlyMergeWaveLocatorBytes = 512 << 20

// columnPrimaryRowLocatorDocSize is the per-row struct size of a retained
// non-range primary row locator document.
const columnPrimaryRowLocatorDocSize = int64(unsafe.Sizeof(columnWriteDocument{}))

// insertOnlyMergeWaveDiskBytesOverride allows tests to override the per-wave
// prepared disk asset byte budget without writing 512 MiB+ of fixture assets.
var insertOnlyMergeWaveDiskBytesOverride atomic.Int64

// insertOnlyMergeWaveLocatorBytesOverride allows tests to override the per-wave
// non-range locator byte budget without allocating 512 MiB of fixture rows.
var insertOnlyMergeWaveLocatorBytesOverride atomic.Int64

func insertOnlyMergeWaveLocatorBudgetBytes() int64 {
	if override := insertOnlyMergeWaveLocatorBytesOverride.Load(); override > 0 {
		return override
	}
	return maxInsertOnlyMergeWaveLocatorBytes
}

// defaultInsertOnlyMergeWindowMemoryBudgetBytes is the fallback working-set
// memory budget when neither host RAM nor GOMEMLIMIT is available.
const defaultInsertOnlyMergeWindowMemoryBudgetBytes = 4 << 30

// minAutoInsertOnlyMergeWindowMemoryBudgetBytes floors the auto-derived working
// set budget (explicit WindowMemoryBudgetBytes > 0 bypasses this floor).
const minAutoInsertOnlyMergeWindowMemoryBudgetBytes = 256 << 20

// minInsertOnlyMergeWindowEstimateBytes floors per-window working-set memory
// estimates so small windows do not divide by zero.
const minInsertOnlyMergeWindowEstimateBytes = 8 << 20

const maxInsertOnlyMergePublishRetries = 4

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
	isAutoTarget := opts.TypedColumnCompression == ColumnStoreTypedColumnCompressionAuto
	forceRecompress := (opts.TypedColumnCompression != "" && opts.TypedColumnCompression != state.cfg.TypedColumnCompression) || isAutoTarget
	if !forceRecompress || !columnStoreHasTypedColumnPartOwners(state.cfg) {
		return planInsertOnlyCompactionMergeWindows(state.records, opts.TargetMergedPartRows, false)
	}
	prepCfg := state.cfg.copy()
	allowCompactionZSTD := applyCompactionTypedColumnCompressionOverride(&prepCfg, opts.TypedColumnCompression)
	var wantAutoProfile string
	if isAutoTarget {
		profile, err := resolveCompactionAutoCodecProfile(prepCfg)
		if err != nil {
			return nil, false, err
		}
		wantAutoProfile = profile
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
	wantCompressionByCol := make(map[string]typedcolumn.Compression, len(targetCols)+1)
	for _, col := range targetCols {
		wantCompressionByCol[col.Definition.Name] = col.Definition.Compression
	}
	if isAutoTarget {
		wantCompressionByCol[typedColumnAdapterPrimaryIDColumn] = typedcolumn.CompressionNone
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
		image, err := readTypedColumnPartImageManifestForCompaction(&readCache, ref)
		if err != nil {
			return false, err
		}
		if isAutoTarget && image.AutoCodecProfile != wantAutoProfile {
			// Upgrade L0 AutoCodecSpeed parts (and untagged legacy parts) to the
			// target L1 AutoCodec profile once; converged parts share wantAutoProfile
			// and skip recompaction cleanly.
			return true, nil
		}
		for _, section := range image.Sections {
			if section.Kind != typedcolumn.ColumnPartImageSectionColumnData {
				continue
			}
			wantComp, ok := wantCompressionByCol[section.Column]
			if !ok {
				continue
			}
			if isAutoTarget {
				// AutoCodec parts legitimately mix CompressionNone, CompressionMinLZ,
				// and CompressionZSTD across columns. Only recompress legacy codecs
				// outside that set so converged parts never re-trigger compaction.
				switch section.Compression {
				case typedcolumn.CompressionNone, typedcolumn.CompressionMinLZ, typedcolumn.CompressionZSTD:
					continue
				default:
					return true, nil
				}
			}
			if section.Compression != wantComp {
				return true, nil
			}
		}
		return false, nil
	}
	return planInsertOnlyCompactionMergeWindowsWithRecompress(state.records, opts.TargetMergedPartRows, true, needsRecompress)
}

func readTypedColumnPartImageManifestForCompaction(readCache *columnPhysicalAssetReadCache, ref ColumnAssetRef) (typedcolumn.ColumnPartImage, error) {
	if ref.Length > int64(maxCollectionInt) {
		return typedcolumn.ColumnPartImage{}, fmt.Errorf("collections: typed-column part length=%d overflows int", ref.Length)
	}
	header, err := readCache.readRange(ref, 0, typedcolumn.ColumnPartImageManifestHeaderBytes)
	if err != nil {
		return typedcolumn.ColumnPartImage{}, err
	}
	manifestBytes, err := typedcolumn.ColumnPartImageManifestLength(header)
	if err != nil {
		return typedcolumn.ColumnPartImage{}, err
	}
	logicalLen := int(ref.Length)
	if columnAssetIsEncryptedOnDisk(readCache.rootDir, ref) {
		logicalLen = int(ref.Length - columnAssetEncryptedOverhead)
	}
	if manifestBytes > logicalLen {
		return typedcolumn.ColumnPartImage{}, fmt.Errorf("collections: typed-column part manifest bytes=%d exceed ref length=%d", manifestBytes, logicalLen)
	}
	manifest := header
	if manifestBytes > len(header) {
		manifest, err = readCache.readRange(ref, 0, int64(manifestBytes))
		if err != nil {
			return typedcolumn.ColumnPartImage{}, err
		}
	}
	return typedcolumn.ParseColumnPartImageManifest(manifest, logicalLen)
}

func resolveCompactionAutoCodecProfile(cfg ColumnStoreConfig) (string, error) {
	profile, err := typedcolumn.ParseAutoCodecProfile(cfg.AutoCodecProfile)
	if err != nil {
		return "", fmt.Errorf("collections: invalid auto_codec_profile %q: %w", cfg.AutoCodecProfile, err)
	}
	return profile.String(), nil
}

func (c *Collection) typedColumnPartNeedsAutoRecompress(state columnStoreCompactionState, readIntegrity ColumnAssetReadIntegrity, gen uint64, wantAutoProfile string) (bool, error) {
	var ref ColumnAssetRef
	found := false
	for _, rec := range state.records {
		if !bytes.HasPrefix(rec.key, columnManifestPartRecordPrefixBytes) {
			continue
		}
		part, err := decodeColumnManifestPartRecord(rec.value)
		if err != nil {
			return false, err
		}
		if part.AssetRef.Kind == ColumnAssetKindTCS1TypedColumnPart &&
			part.AssetRef.PartID == typedColumnPartAssetPartID &&
			part.AssetRef.Generation == gen {
			ref = part.AssetRef
			found = true
			break
		}
	}
	if !found {
		return false, nil
	}
	readCache, err := newColumnPhysicalAssetReadCacheWithIntegrity(c.db.ColumnAssetRootDir(), state.cfg.AssetManager.Namespace, readIntegrity)
	if err != nil {
		return false, err
	}
	readCache.operationLocal = c.nativeOperationLocalReads
	defer func() { _ = readCache.close() }()
	image, err := readTypedColumnPartImageManifestForCompaction(&readCache, ref)
	if err != nil {
		return false, err
	}
	if wantAutoProfile != "" && image.AutoCodecProfile != wantAutoProfile {
		return true, nil
	}
	for _, section := range image.Sections {
		if section.Kind != typedcolumn.ColumnPartImageSectionColumnData {
			continue
		}
		switch section.Compression {
		case typedcolumn.CompressionNone, typedcolumn.CompressionMinLZ, typedcolumn.CompressionZSTD:
			continue
		default:
			return true, nil
		}
	}
	return false, nil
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

type insertOnlyMergeWaveScanContext struct {
	baseView        columnPhysicalScanSnapshotView
	assetRefsByGen  map[uint64][]columnManifestAssetRefForScan
	typedRefsByGen  map[uint64][]columnManifestAssetRefForScan
	presentGens     map[uint64]struct{}
	genRows         map[uint64]int
	genInputBytes   map[uint64]int64
	colRoutes       []insertOnlyColumnRoute
	expectedRowCols int
	hasTypedOwners  bool
	typedFields     []TypedStorageField
	typedDictModes  map[string]typedColumnAdapterDictionaryMode
	typedRefs       map[uint64]columnManifestAssetRefForScan
	typedRefsLoaded bool
}

func (c *Collection) prepareInsertOnlyMergeWaveScanContext(state columnStoreCompactionState) (*insertOnlyMergeWaveScanContext, error) {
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
		return nil, err
	}
	colRoutes, expectedRowCols, expectedTypedCols, err := state.buildInsertOnlyColumnRoutes()
	if err != nil {
		return nil, err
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
					return nil, err
				}
				typedRefs = refs
				typedRefsLoaded = true
			}
		}
	}

	assetRefsByGen := make(map[uint64][]columnManifestAssetRefForScan, len(view.AssetRefs))
	for _, ref := range view.AssetRefs {
		assetRefsByGen[ref.Ref.Generation] = append(assetRefsByGen[ref.Ref.Generation], ref)
	}
	typedRefsByGen := make(map[uint64][]columnManifestAssetRefForScan, len(view.TypedColumnPartRefs))
	for _, ref := range view.TypedColumnPartRefs {
		typedRefsByGen[ref.Ref.Generation] = append(typedRefsByGen[ref.Ref.Generation], ref)
	}

	presentGens := make(map[uint64]struct{}, len(assetRefsByGen))
	genRows := make(map[uint64]int, len(assetRefsByGen))
	genInputBytes := make(map[uint64]int64, len(assetRefsByGen))
	for _, rec := range state.records {
		if !bytes.HasPrefix(rec.key, columnManifestPartRecordPrefixBytes) {
			continue
		}
		part, err := decodeColumnManifestPartRecord(rec.value)
		if err != nil {
			return nil, err
		}
		if part.AssetRef.Kind == ColumnAssetKindTCS1PartImage && part.Rows > 0 {
			presentGens[part.AssetRef.Generation] = struct{}{}
			genRows[part.AssetRef.Generation] += part.Rows
			if part.AssetRef.Length > 0 {
				genInputBytes[part.AssetRef.Generation] = saturatingAddNonNegativeInt64(genInputBytes[part.AssetRef.Generation], part.AssetRef.Length)
			}
		} else if part.AssetRef.Kind == ColumnAssetKindTCS1TypedColumnPart && part.AssetRef.Length > 0 {
			genInputBytes[part.AssetRef.Generation] = saturatingAddNonNegativeInt64(genInputBytes[part.AssetRef.Generation], part.AssetRef.Length)
		}
	}

	return &insertOnlyMergeWaveScanContext{
		baseView:        view,
		assetRefsByGen:  assetRefsByGen,
		typedRefsByGen:  typedRefsByGen,
		presentGens:     presentGens,
		genRows:         genRows,
		genInputBytes:   genInputBytes,
		colRoutes:       colRoutes,
		expectedRowCols: expectedRowCols,
		hasTypedOwners:  hasTypedOwners,
		typedFields:     typedFields,
		typedDictModes:  typedDictModes,
		typedRefs:       typedRefs,
		typedRefsLoaded: typedRefsLoaded,
	}, nil
}

func (s *insertOnlyMergeWaveScanContext) hasAllGenerations(gens []uint64) bool {
	for _, g := range gens {
		if _, ok := s.presentGens[g]; !ok {
			return false
		}
	}
	return true
}

func (s *insertOnlyMergeWaveScanContext) windowStats(gens []uint64) (rows int, inputBytes int64) {
	if len(gens) == 1 {
		g := gens[0]
		return s.genRows[g], s.genInputBytes[g]
	}
	seen := make(map[uint64]struct{}, len(gens))
	for _, g := range gens {
		if _, dup := seen[g]; dup {
			continue
		}
		seen[g] = struct{}{}
		rows += s.genRows[g]
		inputBytes = saturatingAddNonNegativeInt64(inputBytes, s.genInputBytes[g])
	}
	return rows, inputBytes
}

func (s *insertOnlyMergeWaveScanContext) filteredViewForGenerations(gens []uint64) columnPhysicalScanSnapshotView {
	view := s.baseView
	if len(gens) == 0 {
		view.AssetRefs = nil
		view.TypedColumnPartRefs = nil
		return view
	}
	orderedGens := gens
	if len(gens) > 1 {
		sorted := true
		for i := 1; i < len(gens); i++ {
			if gens[i] <= gens[i-1] {
				sorted = false
				break
			}
		}
		if !sorted {
			orderedGens = append([]uint64(nil), gens...)
			sort.Slice(orderedGens, func(i, j int) bool { return orderedGens[i] < orderedGens[j] })
			unique := orderedGens[:0]
			for _, g := range orderedGens {
				if len(unique) == 0 || unique[len(unique)-1] != g {
					unique = append(unique, g)
				}
			}
			orderedGens = unique
		}
	}
	assetCount := 0
	typedCount := 0
	for _, g := range orderedGens {
		assetCount += len(s.assetRefsByGen[g])
		typedCount += len(s.typedRefsByGen[g])
	}
	filteredAssets := make([]columnManifestAssetRefForScan, 0, assetCount)
	filteredTyped := make([]columnManifestAssetRefForScan, 0, typedCount)
	for _, g := range orderedGens {
		filteredAssets = append(filteredAssets, s.assetRefsByGen[g]...)
		filteredTyped = append(filteredTyped, s.typedRefsByGen[g]...)
	}
	view.AssetRefs = filteredAssets
	view.TypedColumnPartRefs = filteredTyped
	return view
}

func saturatingMulNonNegativeInt64(a, b int64) int64 {
	if a <= 0 || b <= 0 {
		return 0
	}
	if a > math.MaxInt64/b {
		return math.MaxInt64
	}
	return a * b
}

func estimateInsertOnlyWindowBuildMemoryBytes(rows, numCols int, inputAssetBytes int64) int64 {
	if rows <= 0 {
		return minInsertOnlyMergeWindowEstimateBytes
	}
	colValSize := int64(unsafe.Sizeof(columnDeclaredValue{}))
	rowStructSize := int64(unsafe.Sizeof(columnDeclaredRow{}))
	slabsBytes := saturatingMulNonNegativeInt64(saturatingMulNonNegativeInt64(int64(rows), int64(numCols)), colValSize)
	rowSliceBytes := saturatingMulNonNegativeInt64(int64(rows), rowStructSize)
	payloadBytes := saturatingMulNonNegativeInt64(inputAssetBytes, 4)
	if floor := saturatingMulNonNegativeInt64(int64(rows), 128); payloadBytes < floor {
		payloadBytes = floor
	}
	est := saturatingAddNonNegativeInt64(saturatingAddNonNegativeInt64(slabsBytes, rowSliceBytes), payloadBytes)
	if est < minInsertOnlyMergeWindowEstimateBytes {
		return minInsertOnlyMergeWindowEstimateBytes
	}
	return est
}

func parseProcMeminfoTotalBytes(r io.Reader) int64 {
	scanner := bufio.NewScanner(r)
	for scanner.Scan() {
		line := scanner.Bytes()
		if !bytes.HasPrefix(line, []byte("MemTotal:")) {
			continue
		}
		fields := bytes.Fields(line[len("MemTotal:"):])
		if len(fields) == 0 {
			return 0
		}
		kb, err := strconv.ParseInt(string(fields[0]), 10, 64)
		if err != nil || kb <= 0 {
			return 0
		}
		if kb > math.MaxInt64/1024 {
			return math.MaxInt64
		}
		return kb * 1024
	}
	return 0
}

func detectHostMemoryBytes() int64 {
	f, err := os.Open("/proc/meminfo")
	if err != nil {
		return 0
	}
	defer func() { _ = f.Close() }()
	return parseProcMeminfoTotalBytes(f)
}

func resolveInsertOnlyMergeWindowMemoryBudgetBytes(explicitBudget int64) int64 {
	if explicitBudget > 0 {
		return explicitBudget
	}
	return resolveInsertOnlyMergeWindowMemoryBudgetBytesWithInputs(explicitBudget, detectHostMemoryBytes(), debug.SetMemoryLimit(-1))
}

func resolveInsertOnlyMergeWindowMemoryBudgetBytesWithInputs(explicitBudget, hostMemBytes, goMemLimitBytes int64) int64 {
	if explicitBudget > 0 {
		return explicitBudget
	}
	var budget int64
	if hostMemBytes > 0 {
		budget = hostMemBytes / 4
	}
	if goMemLimitBytes > 0 && goMemLimitBytes < math.MaxInt64 {
		limitBudget := goMemLimitBytes / 3
		if budget <= 0 || limitBudget < budget {
			budget = limitBudget
		}
	}
	if budget <= 0 {
		budget = defaultInsertOnlyMergeWindowMemoryBudgetBytes
	}
	if budget < minAutoInsertOnlyMergeWindowMemoryBudgetBytes {
		budget = minAutoInsertOnlyMergeWindowMemoryBudgetBytes
	}
	return budget
}

func resolveInsertOnlyMergeWindowWorkers(maxWorkersOpt, numWindows int, maxWindowEstBytes, memBudget int64) int {
	if numWindows <= 1 {
		return 1
	}
	workers := runtime.GOMAXPROCS(0)
	if workers < 1 {
		workers = 1
	}
	if maxWorkersOpt > 0 {
		workers = maxWorkersOpt
	}
	if maxWindowEstBytes > 0 && memBudget > 0 {
		memCap64 := memBudget / maxWindowEstBytes
		if memCap64 < 1 {
			memCap64 = 1
		}
		if memCap64 < int64(workers) {
			workers = int(memCap64)
		}
	}
	if workers > numWindows {
		workers = numWindows
	}
	if workers < 1 {
		workers = 1
	}
	return workers
}

func resolveInsertOnlyMergeWaveDiskBudgetBytes(windowWorkers int) int64 {
	if override := insertOnlyMergeWaveDiskBytesOverride.Load(); override > 0 {
		return override
	}
	if windowWorkers <= 1 {
		return maxInsertOnlyMergeWavePreparedBytes
	}
	scaled := saturatingMulNonNegativeInt64(int64(windowWorkers), maxInsertOnlyMergeWavePreparedBytes)
	if scaled < maxInsertOnlyMergeWavePreparedBytes {
		return maxInsertOnlyMergeWavePreparedBytes
	}
	if scaled > maxInsertOnlyMergeParallelWavePreparedBytes {
		return maxInsertOnlyMergeParallelWavePreparedBytes
	}
	return scaled
}

func (c *Collection) materializeInsertOnlyWindowRows(ctx context.Context, state columnStoreCompactionState, genSet map[uint64]struct{}, readIntegrity ColumnAssetReadIntegrity) ([]columnDeclaredRow, int64, error) {
	rows, _, physBytes, err := c.materializeInsertOnlyWindowRowsWithSlabs(ctx, state, genSet, readIntegrity)
	return rows, physBytes, err
}

func (c *Collection) materializeInsertOnlyWindowRowsWithSlabs(ctx context.Context, state columnStoreCompactionState, genSet map[uint64]struct{}, readIntegrity ColumnAssetReadIntegrity) ([]columnDeclaredRow, [][]columnDeclaredValue, int64, error) {
	scanCtx, err := c.prepareInsertOnlyMergeWaveScanContext(state)
	if err != nil {
		return nil, nil, 0, err
	}
	gens := make([]uint64, 0, len(genSet))
	for g := range genSet {
		gens = append(gens, g)
	}
	return c.materializeInsertOnlyWindowRowsWithSlabsForPreparedView(ctx, state, scanCtx, gens, readIntegrity, runtime.GOMAXPROCS(0))
}

func (c *Collection) materializeInsertOnlyWindowRowsWithSlabsForPreparedView(
	ctx context.Context,
	state columnStoreCompactionState,
	scanCtx *insertOnlyMergeWaveScanContext,
	winGens []uint64,
	readIntegrity ColumnAssetReadIntegrity,
	maxAssetWorkers int,
) ([]columnDeclaredRow, [][]columnDeclaredValue, int64, error) {
	view := scanCtx.filteredViewForGenerations(winGens)
	if len(view.AssetRefs) == 0 {
		return nil, nil, 0, nil
	}

	colRoutes := scanCtx.colRoutes
	expectedRowCols := scanCtx.expectedRowCols
	hasTypedOwners := scanCtx.hasTypedOwners
	typedFields := scanCtx.typedFields
	typedDictModes := scanCtx.typedDictModes
	typedRefs := scanCtx.typedRefs
	typedRefsLoaded := scanCtx.typedRefsLoaded

	const slabRows = 4096
	numCols := len(state.cfg.Columns)

	assetWorkers := maxAssetWorkers
	if assetWorkers <= 0 {
		assetWorkers = runtime.GOMAXPROCS(0)
	}
	if assetWorkers > len(view.AssetRefs) {
		assetWorkers = len(view.AssetRefs)
	}
	if len(view.AssetRefs) >= 2 && assetWorkers > 1 {
		return c.materializeInsertOnlyWindowRowsParallel(ctx, state, view, readIntegrity, colRoutes, expectedRowCols, hasTypedOwners, typedFields, typedDictModes, typedRefs, typedRefsLoaded, slabRows, numCols, assetWorkers)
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
	workers int,
) ([]columnDeclaredRow, [][]columnDeclaredValue, int64, error) {
	workCtx := ctx
	if workCtx == nil {
		workCtx = context.Background()
	}
	workCtx, cancel := context.WithCancel(workCtx)
	defer cancel()

	if workers <= 0 {
		workers = runtime.GOMAXPROCS(0)
	}
	if workers > len(view.AssetRefs) {
		workers = len(view.AssetRefs)
	}
	if workers < 1 {
		workers = 1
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
	return c.prepareColumnStoreCompactionAssetsWithConfigAndWorkers(state, cfg, allowCompactionZSTD, 0, rows)
}

func (c *Collection) prepareColumnStoreCompactionAssetsWithConfigAndWorkers(state columnStoreCompactionState, cfg ColumnStoreConfig, allowCompactionZSTD bool, aggregateMetadataMaxWorkers int, rows []columnDeclaredRow) (ColumnPublishPreparedAssets, error) {
	prepared := ColumnPublishPreparedAssets{RowCount: len(rows)}
	if len(rows) == 0 {
		return prepared, nil
	}
	input := columnWritePublishInput{
		allowCompactionZSTD:         allowCompactionZSTD,
		aggregateMetadataMaxWorkers: aggregateMetadataMaxWorkers,
		meta:                        state.meta,
		operation:                   ColumnPublishOperationInsert,
		rows:                        len(rows),
		declaredRows:                rows,
		declaredRowsReady:           true,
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
	memBudget := resolveInsertOnlyMergeWindowMemoryBudgetBytes(opts.WindowMemoryBudgetBytes)

	type waveCandidate struct {
		windowIdx     int
		gens          []uint64
		estRows       int
		estInputBytes int64
		estMemBytes   int64
	}
	type wavePreparedItem struct {
		prepared            ColumnPublishPreparedAssets
		ownedCleanupTargets []unpublishedRebuildOwnedSegmentTarget
		physBytes           int64
		rows                int
		locator             columnPrimaryRowLocatorWaveWindow
	}
	type waveSlotResult struct {
		prepared            ColumnPublishPreparedAssets
		ownedCleanupTargets []unpublishedRebuildOwnedSegmentTarget
		physBytes           int64
		rows                int
		targetGen           uint64
		skipped             bool
		completed           bool
		locator             columnPrimaryRowLocatorWaveWindow
		rangeCandidate      bool
		rangeValue          columnPrimaryRowLocatorRange
		firstKey            []byte
		lastKey             []byte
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
			scanCtx, err := c.prepareInsertOnlyMergeWaveScanContext(state)
			if err != nil {
				closeState()
				return stats, err
			}
			omitPK := columnStoreOmitPrimaryKeyIndex(state.meta)
			allowRange := columnMetaAllowsRangeLocators(state.meta)
			locatorRootName := collectionColumnRowLocatorRootName(state.meta.Name)
			locatorRoots := state.catalog.rootStack(locatorRootName)
			numCols := len(state.cfg.Columns)

			// Non-circular iterative wave candidate pre-selection.
			locatorBudget := insertOnlyMergeWaveLocatorBudgetBytes()
			waveCandidates := make([]waveCandidate, 0, min(maxWindowsPerCommit, len(windows)-startIdx))
			waveEndIdx := startIdx
			var maxWindowEstBytes int64
			var estWaveDiskBytes int64
			var estWaveLocatorBytes int64
			for idx := startIdx; idx < len(windows) && len(waveCandidates) < maxWindowsPerCommit; idx++ {
				winGens := windows[idx]
				if !scanCtx.hasAllGenerations(winGens) {
					waveEndIdx = idx + 1
					continue
				}
				winRows, winInputBytes := scanCtx.windowStats(winGens)
				candEstMem := estimateInsertOnlyWindowBuildMemoryBytes(winRows, numCols, winInputBytes)
				nextMaxEst := maxWindowEstBytes
				if candEstMem > nextMaxEst {
					nextMaxEst = candEstMem
				}
				provWorkers := resolveInsertOnlyMergeWindowWorkers(opts.MaxWindowWorkers, len(waveCandidates)+1, nextMaxEst, memBudget)
				waveDiskBudget := resolveInsertOnlyMergeWaveDiskBudgetBytes(provWorkers)
				if len(waveCandidates) > 0 {
					if estWaveDiskBytes >= waveDiskBudget {
						break
					}
					if !omitPK && !allowRange && estWaveLocatorBytes >= locatorBudget {
						break
					}
				}
				waveCandidates = append(waveCandidates, waveCandidate{
					windowIdx:     idx,
					gens:          winGens,
					estRows:       winRows,
					estInputBytes: winInputBytes,
					estMemBytes:   candEstMem,
				})
				maxWindowEstBytes = nextMaxEst
				estWaveDiskBytes = saturatingAddNonNegativeInt64(estWaveDiskBytes, winInputBytes)
				if !omitPK && !allowRange {
					estWaveLocatorBytes = saturatingAddNonNegativeInt64(estWaveLocatorBytes, saturatingMulNonNegativeInt64(int64(winRows), columnPrimaryRowLocatorDocSize))
				}
				waveEndIdx = idx + 1
			}

			if len(waveCandidates) == 0 {
				closeState()
				startIdx = waveEndIdx
				break
			}

			waveCandidateGenSet := make(map[uint64]struct{}, len(waveCandidates)*2)
			for _, cand := range waveCandidates {
				for _, g := range cand.gens {
					waveCandidateGenSet[g] = struct{}{}
				}
			}

			windowWorkers := resolveInsertOnlyMergeWindowWorkers(opts.MaxWindowWorkers, len(waveCandidates), maxWindowEstBytes, memBudget)
			waveDiskBudget := resolveInsertOnlyMergeWaveDiskBudgetBytes(windowWorkers)
			assetWorkers := runtime.GOMAXPROCS(0)
			aggMaxWorkers := 0
			if windowWorkers > 1 {
				sub := runtime.GOMAXPROCS(0) / windowWorkers
				if sub < 1 {
					sub = 1
				}
				assetWorkers = sub
				aggMaxWorkers = sub
			}

			slotResults := make([]waveSlotResult, len(waveCandidates))
			var waveItems []wavePreparedItem
			var waveLocators []columnPrimaryRowLocatorWaveWindow
			var mergedStableResources *rootpublication.StableResourceSet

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
				for i := range slotResults {
					if slotResults[i].prepared.stableResources != nil {
						slotResults[i].prepared.stableResources.Release()
						slotResults[i].prepared.stableResources = nil
					}
				}
			}
			cleanupWave := func(baseErr error) error {
				releaseWaveStable()
				var cleanupErrs []error
				if baseErr != nil {
					cleanupErrs = append(cleanupErrs, baseErr)
				}
				var legacyAssets []ColumnPreparedAsset
				var ownedTargets []unpublishedRebuildOwnedSegmentTarget
				for i := range waveItems {
					if !waveItems[i].prepared.stableResourcesRequired {
						if len(waveItems[i].prepared.Assets) > 0 {
							legacyAssets = append(legacyAssets, waveItems[i].prepared.Assets...)
						}
					} else if len(waveItems[i].ownedCleanupTargets) > 0 {
						ownedTargets = append(ownedTargets, waveItems[i].ownedCleanupTargets...)
					}
				}
				for i := range slotResults {
					if !slotResults[i].prepared.stableResourcesRequired {
						if len(slotResults[i].prepared.Assets) > 0 {
							legacyAssets = append(legacyAssets, slotResults[i].prepared.Assets...)
						}
					} else if len(slotResults[i].ownedCleanupTargets) > 0 {
						ownedTargets = append(ownedTargets, slotResults[i].ownedCleanupTargets...)
					}
				}
				if len(legacyAssets) > 0 {
					if cleanupErr := cleanupColumnPreparedAssets(c.db.ColumnAssetRootDir(), legacyAssets); cleanupErr != nil {
						cleanupErrs = append(cleanupErrs, cleanupErr)
					}
				}
				if len(ownedTargets) > 0 {
					if cleanupErr := c.deleteUnpublishedCompactionOwnedSegments(ownedTargets); cleanupErr != nil {
						cleanupErrs = append(cleanupErrs, cleanupErr)
					}
				}
				return errors.Join(cleanupErrs...)
			}

			waveCtx, cancelWave := context.WithCancel(ctx)
			var dispatchMu sync.Mutex
			dispatchCond := sync.NewCond(&dispatchMu)
			stopCancelBroadcast := context.AfterFunc(waveCtx, func() {
				dispatchMu.Lock()
				dispatchCond.Broadcast()
				dispatchMu.Unlock()
			})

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
				cancelWave()
			}

			nextSlot := 0
			inFlightCount := 0
			var actualPreparedDiskBytes int64
			var inFlightReservedDiskBytes int64
			var actualNonRangeLocatorBytes int64
			var inFlightReservedLocatorBytes int64
			nextCandidateSlot := func() (int, int64, int64, bool) {
				dispatchMu.Lock()
				defer dispatchMu.Unlock()
				for {
					if waveCtx.Err() != nil {
						return 0, 0, 0, false
					}
					if nextSlot >= len(waveCandidates) {
						return 0, 0, 0, false
					}
					if nextSlot > 0 {
						if actualPreparedDiskBytes >= waveDiskBudget {
							return 0, 0, 0, false
						}
						if !omitPK && actualNonRangeLocatorBytes >= locatorBudget {
							return 0, 0, 0, false
						}
						diskSaturated := saturatingAddNonNegativeInt64(actualPreparedDiskBytes, inFlightReservedDiskBytes) >= waveDiskBudget
						locSaturated := !omitPK && saturatingAddNonNegativeInt64(actualNonRangeLocatorBytes, inFlightReservedLocatorBytes) >= locatorBudget
						if diskSaturated || locSaturated {
							if inFlightCount == 0 {
								return 0, 0, 0, false
							}
							dispatchCond.Wait()
							continue
						}
					}
					slot := nextSlot
					nextSlot++
					cand := waveCandidates[slot]
					resDisk := cand.estInputBytes
					var resLoc int64
					if !omitPK {
						resLoc = saturatingMulNonNegativeInt64(int64(cand.estRows), columnPrimaryRowLocatorDocSize)
					}
					inFlightCount++
					inFlightReservedDiskBytes = saturatingAddNonNegativeInt64(inFlightReservedDiskBytes, resDisk)
					inFlightReservedLocatorBytes = saturatingAddNonNegativeInt64(inFlightReservedLocatorBytes, resLoc)
					return slot, resDisk, resLoc, true
				}
			}
			finishCandidateSlot := func(resDisk, actualDisk, resLoc, actualLoc int64) {
				dispatchMu.Lock()
				inFlightCount--
				if inFlightCount <= 0 {
					inFlightCount = 0
					inFlightReservedDiskBytes = 0
					inFlightReservedLocatorBytes = 0
				} else {
					inFlightReservedDiskBytes -= resDisk
					if inFlightReservedDiskBytes < 0 {
						inFlightReservedDiskBytes = 0
					}
					inFlightReservedLocatorBytes -= resLoc
					if inFlightReservedLocatorBytes < 0 {
						inFlightReservedLocatorBytes = 0
					}
				}
				if actualDisk > 0 {
					actualPreparedDiskBytes = saturatingAddNonNegativeInt64(actualPreparedDiskBytes, actualDisk)
				}
				if !omitPK && actualLoc > 0 {
					actualNonRangeLocatorBytes = saturatingAddNonNegativeInt64(actualNonRangeLocatorBytes, actualLoc)
				}
				dispatchCond.Broadcast()
				dispatchMu.Unlock()
			}
			type checkedLocatorRangeBounds struct {
				firstKey []byte
				lastKey  []byte
			}
			var locatorCheckMu sync.Mutex
			var checkedRanges []checkedLocatorRangeBounds

			buildSlot := func(slot int, resDisk, resLoc int64) {
				var actualDisk int64
				var actualLoc int64
				defer func() {
					finishCandidateSlot(resDisk, actualDisk, resLoc, actualLoc)
				}()
				if err := waveCtx.Err(); err != nil {
					return
				}
				cand := waveCandidates[slot]
				windowRows, windowSlabs, physBytes, err := c.materializeInsertOnlyWindowRowsWithSlabsForPreparedView(waveCtx, state, scanCtx, cand.gens, opts.ReadIntegrity, assetWorkers)
				if err != nil {
					recordErr(err)
					return
				}
				if len(windowRows) == 0 {
					releaseColumnDeclaredValueSlabs(windowSlabs)
					slotResults[slot] = waveSlotResult{
						physBytes: physBytes,
						skipped:   true,
						completed: true,
					}
					return
				}
				if err := waveCtx.Err(); err != nil {
					releaseColumnDeclaredValueSlabs(windowSlabs)
					return
				}
				targetGen := state.manifest.Generation + 1 + uint64(slot)
				prepCfg := state.cfg.copy()
				prevIdentity := ColumnManifestIdentity{Generation: targetGen - 1}
				prepCfg.ActiveManifest = &prevIdentity
				allowCompactionZSTD := applyCompactionTypedColumnCompressionOverride(&prepCfg, opts.TypedColumnCompression)
				prepared, err := c.prepareColumnStoreCompactionAssetsWithConfigAndWorkers(state, prepCfg, allowCompactionZSTD, aggMaxWorkers, windowRows)
				releaseColumnDeclaredValueSlabs(windowSlabs)
				if err != nil {
					recordErr(err)
					return
				}
				for _, asset := range prepared.Assets {
					if asset.Bytes > 0 {
						actualDisk = saturatingAddNonNegativeInt64(actualDisk, asset.Bytes)
					}
				}
				ownedCleanupTargets := collectUnpublishedRebuildOwnedSegmentTargets(c.db.ColumnAssetRootDir(), &prepared)
				res := waveSlotResult{
					prepared:            prepared,
					ownedCleanupTargets: ownedCleanupTargets,
					physBytes:           physBytes,
					rows:                len(windowRows),
					targetGen:           targetGen,
				}
				// Attach prepared assets before validation so unified post-wave
				// cleanup always releases stableResources and batches legacy
				// shared-segment cleanup on validation failure.
				slotResults[slot] = res
				if prepared.stableResourcesRequired || prepared.stableResources != nil {
					if err := validateStableColumnResourcesMatchPrepared(prepared.Assets, prepared.stableResources); err != nil {
						recordErr(err)
						return
					}
				}
				if !omitPK {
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
						if r, firstKey, lastKey, ok := detectColumnPrimaryRowLocatorRangeFromDeclaredRows(winPlan, windowRows); ok {
							locatorCheckMu.Lock()
							canEmit, checkErr := columnPrimaryRowLocatorRangeCanEmit(state.snap, locatorRoots, firstKey, lastKey, waveCandidateGenSet)
							overlapped := false
							if checkErr == nil && canEmit {
								for i := range checkedRanges {
									if bytes.Compare(firstKey, checkedRanges[i].lastKey) <= 0 && bytes.Compare(lastKey, checkedRanges[i].firstKey) >= 0 {
										overlapped = true
										break
									}
								}
								if !overlapped {
									checkedRanges = append(checkedRanges, checkedLocatorRangeBounds{
										firstKey: bytes.Clone(firstKey),
										lastKey:  bytes.Clone(lastKey),
									})
								}
							}
							locatorCheckMu.Unlock()
							if checkErr != nil {
								recordErr(checkErr)
								return
							}
							if canEmit {
								res.rangeCandidate = true
								res.rangeValue = r
								res.firstKey = bytes.Clone(firstKey)
								res.lastKey = bytes.Clone(lastKey)
								if overlapped {
									// Conservatively charge fallback point-locator bytes before
									// dispatching further slots; final overlap winner is still
									// resolved deterministically in ascending slot order below.
									actualLoc = saturatingMulNonNegativeInt64(int64(len(windowRows)), columnPrimaryRowLocatorDocSize)
								}
							}
						}
					}
					if !res.rangeCandidate {
						locatorDocs := make([]columnWriteDocument, len(windowRows))
						for i := range windowRows {
							locatorDocs[i].ID = windowRows[i].ID
						}
						locWin.documents = locatorDocs
						actualLoc = saturatingMulNonNegativeInt64(int64(len(locatorDocs)), columnPrimaryRowLocatorDocSize)
					}
					res.locator = locWin
				}
				res.completed = true
				slotResults[slot] = res
				windowRows = nil
			}

			if windowWorkers == 1 {
				for {
					slot, resDisk, resLoc, ok := nextCandidateSlot()
					if !ok {
						break
					}
					buildSlot(slot, resDisk, resLoc)
				}
			} else {
				var wg sync.WaitGroup
				wg.Add(windowWorkers)
				for w := 0; w < windowWorkers; w++ {
					go func() {
						defer wg.Done()
						for {
							slot, resDisk, resLoc, ok := nextCandidateSlot()
							if !ok {
								return
							}
							buildSlot(slot, resDisk, resLoc)
						}
					}()
				}
				wg.Wait()
			}
			cancelWave()
			stopCancelBroadcast()

			dispatched := nextSlot
			if firstErr != nil {
				closeState()
				return stats, cleanupWave(firstErr)
			}
			if err := ctx.Err(); err != nil {
				closeState()
				return stats, cleanupWave(err)
			}
			if dispatched > 0 && dispatched < len(waveCandidates) {
				waveEndIdx = waveCandidates[dispatched-1].windowIdx + 1
			}

			// Deterministic ascending slot-order assembly.
			waveGenSet := make(map[uint64]struct{})
			var waveSkippedPhysBytes int64
			var maxTargetGen uint64
			nonSkippedCount := 0
			for slot := 0; slot < dispatched; slot++ {
				res := &slotResults[slot]
				if !res.completed {
					closeState()
					return stats, cleanupWave(fmt.Errorf("collections: insert-only merge wave slot %d incomplete", slot))
				}
				if res.skipped {
					waveSkippedPhysBytes += res.physBytes
					continue
				}
				nonSkippedCount++
				if res.targetGen > maxTargetGen {
					maxTargetGen = res.targetGen
				}
				for _, g := range waveCandidates[slot].gens {
					waveGenSet[g] = struct{}{}
				}
			}

			if nonSkippedCount == 0 {
				stats.PhysicalBytesRead += waveSkippedPhysBytes
				closeState()
				startIdx = waveEndIdx
				break
			}

			waveGenSetMatchesCandidates := dispatched == len(waveCandidates) && nonSkippedCount == len(waveCandidates)
			waveItems = make([]wavePreparedItem, 0, nonSkippedCount)
			if !omitPK {
				waveLocators = make([]columnPrimaryRowLocatorWaveWindow, 0, nonSkippedCount)
			}
			for slot := 0; slot < dispatched; slot++ {
				res := &slotResults[slot]
				if res.skipped {
					continue
				}
				locWin := res.locator
				if !omitPK && res.rangeCandidate {
					if !columnPrimaryRowLocatorRangeOverlapsAny(res.firstKey, res.lastKey, waveLocators) {
						canEmit := true
						if !waveGenSetMatchesCandidates {
							var err error
							canEmit, err = columnPrimaryRowLocatorRangeCanEmit(state.snap, locatorRoots, res.firstKey, res.lastKey, waveGenSet)
							if err != nil {
								closeState()
								return stats, cleanupWave(err)
							}
						}
						if canEmit {
							locWin.hasRange = true
							locWin.rangeValue = res.rangeValue
							locWin.firstKey = res.firstKey
							locWin.lastKey = res.lastKey
						}
					}
					if !locWin.hasRange {
						locWin.documents = expandColumnPrimaryRowLocatorRangeDocuments(res.rangeValue)
					}
				}
				// Transfer ownership of prepared assets & stableResources into
				// waveItems so cleanupWave never double-releases or duplicates.
				prepared := res.prepared
				ownedTargets := res.ownedCleanupTargets
				res.prepared = ColumnPublishPreparedAssets{}
				res.ownedCleanupTargets = nil
				waveItems = append(waveItems, wavePreparedItem{
					prepared:            prepared,
					ownedCleanupTargets: ownedTargets,
					physBytes:           res.physBytes,
					rows:                res.rows,
					locator:             locWin,
				})
				if !omitPK {
					waveLocators = append(waveLocators, locWin)
				}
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
			finalGen := maxTargetGen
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
			slotResults = nil
			scanCtx = nil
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
