package collections

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"sort"

	"github.com/cespare/xxhash/v2"
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
)

// columnAggregateMetadataConsolidatedPartID is a dedicated non-zero PartID for
// generation-level consolidated TCAM aggregate rollup assets. It is distinct
// from row part 1, typed-column part 2, and ^uint64(0), satisfying both
// encodeColumnAggregateMetadataAsset and validateColumnAssetRefForPlan.
const columnAggregateMetadataConsolidatedPartID = uint64(1) << 62

// ColumnAggregateRollupStats reports the work performed by
// Collection.ConsolidateColumnAggregateMetadata.
type ColumnAggregateRollupStats struct {
	ManifestGeneration       uint64
	AggregatesConsidered     int
	AggregatesConsolidated   int
	AggregatesAlreadyCovered int
	AggregatesSkipped        int
	PartsMerged              int
	EntriesMerged            int
	ConsolidatedBytes        int64
	SegmentFileID            uint32
	Published                bool
	SupersededRefs           []ColumnAssetRef
}

// columnAggregateRollupCoveredPartsDigest computes a deterministic xxHash64
// over strictly sorted (Generation, PartID, Rows) of covered per-part TCAM
// aggregate metadata snapshots. It is invariant across physical segment
// rewrites (ColumnAssetRewrite) and fails closed if any covered part is added,
// removed, or replaced.
func columnAggregateRollupCoveredPartsDigest(covered []columnManifestAggregateMetadataSnapshot) uint64 {
	if len(covered) == 0 {
		return 0
	}
	ordered := covered
	needsSort := false
	for i := 1; i < len(covered); i++ {
		prev, cur := covered[i-1], covered[i]
		if prev.AssetRef.Generation > cur.AssetRef.Generation ||
			(prev.AssetRef.Generation == cur.AssetRef.Generation && prev.AssetRef.PartID > cur.AssetRef.PartID) {
			needsSort = true
			break
		}
	}
	if needsSort {
		ordered = append([]columnManifestAggregateMetadataSnapshot(nil), covered...)
		sort.Slice(ordered, func(i, j int) bool {
			if ordered[i].AssetRef.Generation != ordered[j].AssetRef.Generation {
				return ordered[i].AssetRef.Generation < ordered[j].AssetRef.Generation
			}
			return ordered[i].AssetRef.PartID < ordered[j].AssetRef.PartID
		})
	}
	var d xxhash.Digest
	d.Reset()
	writeHashUint64(&d, uint64(len(ordered)))
	for _, part := range ordered {
		writeHashUint64(&d, part.AssetRef.Generation)
		writeHashUint64(&d, part.AssetRef.PartID)
		writeHashUint64(&d, uint64(part.Rows))
	}
	sum := d.Sum64()
	if sum == 0 {
		return 1
	}
	return sum
}

func partitionColumnAggregateMetadataForRollup(perPart []columnManifestAggregateMetadataSnapshot, coveredGeneration uint64) (covered []columnManifestAggregateMetadataSnapshot, delta []columnManifestAggregateMetadataSnapshot, coveredRows uint64, ok bool) {
	if len(perPart) == 0 {
		return nil, nil, 0, true
	}
	split := -1
	inDelta := false
	contiguous := true
	strictlySortedCovered := true
	var prevGen, prevPartID uint64
	havePrevCovered := false

	for i, ref := range perPart {
		if ref.Rows < 0 {
			return nil, nil, 0, false
		}
		if ref.AssetRef.Generation <= coveredGeneration {
			if inDelta {
				contiguous = false
			}
			if uint64(ref.Rows) > math.MaxUint64-coveredRows {
				return nil, nil, 0, false
			}
			coveredRows += uint64(ref.Rows)
			if havePrevCovered {
				if ref.AssetRef.Generation < prevGen || (ref.AssetRef.Generation == prevGen && ref.AssetRef.PartID <= prevPartID) {
					strictlySortedCovered = false
				}
			}
			prevGen = ref.AssetRef.Generation
			prevPartID = ref.AssetRef.PartID
			havePrevCovered = true
		} else {
			if !inDelta {
				split = i
				inDelta = true
			}
		}
	}

	if contiguous {
		if split < 0 {
			covered = perPart
		} else {
			covered = perPart[:split]
			delta = perPart[split:]
		}
	} else {
		covered = make([]columnManifestAggregateMetadataSnapshot, 0, len(perPart))
		delta = make([]columnManifestAggregateMetadataSnapshot, 0, len(perPart))
		for _, ref := range perPart {
			if ref.AssetRef.Generation <= coveredGeneration {
				covered = append(covered, ref)
			} else {
				delta = append(delta, ref)
			}
		}
	}

	if !strictlySortedCovered && len(covered) > 1 {
		seen := make(map[[2]uint64]struct{}, len(covered))
		for _, ref := range covered {
			key := [2]uint64{ref.AssetRef.Generation, ref.AssetRef.PartID}
			if _, dup := seen[key]; dup {
				return nil, nil, 0, false
			}
			seen[key] = struct{}{}
		}
	}
	return covered, delta, coveredRows, true
}

func resolveColumnPhysicalQueryAggregateMetadataRefs(view columnPhysicalScanSnapshotView, name string) ([]columnManifestAggregateMetadataSnapshot, bool) {
	perPart := columnPhysicalQueryAggregateMetadataRefs(view.AggregateMetadata, name)
	if len(perPart) == 0 {
		return nil, false
	}
	if view.MutationParts != 0 || len(view.AggregateRollups) == 0 {
		return perPart, false
	}
	var rollup columnManifestAggregateRollupSnapshot
	found := false
	for _, candidate := range view.AggregateRollups {
		if candidate.Name != name {
			continue
		}
		if found {
			// Ambiguous duplicate rollup: fail closed to per-part refs.
			return perPart, false
		}
		rollup = candidate
		found = true
	}
	if !found {
		return perPart, false
	}
	if rollup.CoveredGeneration == 0 ||
		rollup.CoveredGeneration > view.Diagnostics.ManifestGeneration ||
		rollup.CoveredPartCount < 2 ||
		rollup.CoveredRows > uint64(maxCollectionInt) ||
		rollup.CoveredPartsDigest == 0 ||
		rollup.AssetRef.Kind != ColumnAssetKindTCS1AggregateMetadata ||
		rollup.AssetRef.Generation != rollup.CoveredGeneration ||
		rollup.AssetRef.PartID != columnAggregateMetadataConsolidatedPartID ||
		rollup.AssetRef.Namespace != view.AssetNamespace {
		return perPart, false
	}
	covered, delta, coveredRows, ok := partitionColumnAggregateMetadataForRollup(perPart, rollup.CoveredGeneration)
	if !ok ||
		uint64(len(covered)) != rollup.CoveredPartCount ||
		coveredRows != rollup.CoveredRows ||
		columnAggregateRollupCoveredPartsDigest(covered) != rollup.CoveredPartsDigest {
		return perPart, false
	}
	effective := make([]columnManifestAggregateMetadataSnapshot, 0, 1+len(delta))
	effective = append(effective, columnManifestAggregateMetadataSnapshot{
		AssetRef: rollup.AssetRef,
		Name:     rollup.Name,
		Rows:     int(rollup.CoveredRows),
		Bytes:    rollup.Bytes,
	})
	effective = append(effective, delta...)
	return effective, true
}

type pendingColumnAggregateRollup struct {
	name               string
	coveredGeneration  uint64
	coveredPartCount   uint64
	coveredRows        uint64
	coveredPartsDigest uint64
	partsMerged        int
	entriesMerged      int
	payload            []byte
}

// ConsolidateColumnAggregateMetadata merges all live per-part TCAM aggregate
// metadata assets for each declared aggregate (with >= 2 live parts) in an
// insert-only typed collection into one consolidated TCAM asset per aggregate
// written into a single fresh segment file, then atomically publishes the
// updated manifest with TCMR rollup records.
//
// It is idempotent when all current parts are already covered by valid manifest
// rollups, and skips cleanly without publishing when mutation parts exist or
// fewer than two per-part TCAM assets exist for an aggregate.
func (c *Collection) ConsolidateColumnAggregateMetadata(ctx context.Context) (ColumnAggregateRollupStats, error) {
	var stats ColumnAggregateRollupStats
	if c == nil {
		return stats, errCollectionNil
	}
	if c.db == nil {
		return stats, errCollectionDBNil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return stats, err
	}
	if err := c.db.CheckStorageMaintenanceReady(); err != nil {
		return stats, err
	}
	if err := c.flushBufferedWrites(); err != nil {
		return stats, err
	}

	unlock := c.lockMutation()
	defer unlock.Unlock()

	if err := ctx.Err(); err != nil {
		return stats, err
	}
	if err := c.db.CheckStorageMaintenanceReady(); err != nil {
		return stats, err
	}

	curMeta := c.currentMeta()
	curCfg := curMeta.Options.ColumnStore
	if curCfg == nil || !curCfg.Enabled || curCfg.ActiveManifest == nil || curCfg.RecoveryAuthoritativeManifest == nil || curCfg.AssetManager == nil {
		return stats, nil
	}
	if curCfg.ActiveManifest.Format == columnSourceDirectoryFormatV2 {
		return stats, nil
	}
	if len(curCfg.AggregateMetadata) == 0 {
		return stats, nil
	}

	state, err := c.loadColumnAssetRewriteManifestState()
	if err != nil {
		return stats, err
	}
	stats.ManifestGeneration = state.manifest.Generation
	if state.manifest.Generation == 0 || len(state.cfg.AggregateMetadata) == 0 {
		return stats, nil
	}
	if err := c.columnAssetRewriteRootDescriptorPreflight(state)(); err != nil {
		return stats, err
	}
	if _, err := columnAssetRewriteManifestRootStoragePolicy(state); err != nil {
		return stats, err
	}

	manifestView, _, mutationParts, err := decodeColumnManifestSnapshotViewForScan(state.records, state.cfg.AssetManager.Namespace)
	if err != nil {
		return stats, err
	}
	if mutationParts != 0 {
		return stats, nil
	}

	existingRollups := make(map[string]columnManifestAggregateRollupSnapshot, len(manifestView.AggregateRollups))
	for _, rollup := range manifestView.AggregateRollups {
		existingRollups[rollup.Name] = rollup
	}

	readCache, err := newColumnPhysicalAssetReadCache(c.db.ColumnAssetRootDir(), state.cfg.AssetManager.Namespace)
	if err != nil {
		return stats, err
	}
	defer func() { _ = readCache.close() }()

	pending := make([]pendingColumnAggregateRollup, 0, len(state.cfg.AggregateMetadata))
	var rawScratch []byte
	for _, aggregate := range state.cfg.AggregateMetadata {
		if err := ctx.Err(); err != nil {
			return stats, err
		}
		stats.AggregatesConsidered++
		perPart := columnPhysicalQueryAggregateMetadataRefs(manifestView.AggregateMetadata, aggregate.Name)
		if len(perPart) < 2 {
			stats.AggregatesSkipped++
			continue
		}

		// Check idempotency against an existing rollup already covering all parts.
		if existing, ok := existingRollups[aggregate.Name]; ok && existing.CoveredGeneration <= state.manifest.Generation {
			covered, delta, existingCoveredRows, partOK := partitionColumnAggregateMetadataForRollup(perPart, existing.CoveredGeneration)
			if partOK &&
				len(delta) == 0 &&
				uint64(len(covered)) == existing.CoveredPartCount &&
				existingCoveredRows == existing.CoveredRows &&
				columnAggregateRollupCoveredPartsDigest(covered) == existing.CoveredPartsDigest {
				stats.AggregatesAlreadyCovered++
				continue
			}
		}

		covered, delta, coveredRows, partOK := partitionColumnAggregateMetadataForRollup(perPart, state.manifest.Generation)
		if !partOK || len(delta) != 0 || len(covered) < 2 {
			stats.AggregatesSkipped++
			continue
		}
		coveredDigest := columnAggregateRollupCoveredPartsDigest(covered)
		if coveredDigest == 0 {
			stats.AggregatesSkipped++
			continue
		}
		canonicalPredicates, err := columnAggregateMetadataCanonicalPredicates(state.cfg, aggregate.Predicates)
		if err != nil {
			stats.AggregatesSkipped++
			continue
		}

		mergedByKey := make(map[columnAggregateMetadataEntryKey]columnAggregateMetadataEntry)
		totalAssetRows := 0
		shapeMismatch := false
		for _, partRef := range covered {
			if err := ctx.Err(); err != nil {
				return stats, err
			}
			raw, readErr := readCache.read(partRef.AssetRef, rawScratch)
			if readErr != nil {
				return stats, fmt.Errorf("collections: aggregate rollup read %q generation=%d part_id=%d: %w", aggregate.Name, partRef.AssetRef.Generation, partRef.AssetRef.PartID, readErr)
			}
			rawScratch = raw
			decoded, decodeErr := decodeColumnAggregateMetadataAsset(raw, partRef.AssetRef, state.cfg, state.meta.Name, aggregate.Name)
			if decodeErr != nil {
				return stats, fmt.Errorf("collections: aggregate rollup decode %q generation=%d part_id=%d: %w", aggregate.Name, partRef.AssetRef.Generation, partRef.AssetRef.PartID, decodeErr)
			}
			if decoded.GroupColumn != aggregate.GroupColumn ||
				decoded.ValueColumn != aggregate.Column ||
				!columnPhysicalQueryPredicatesExactEqual(decoded.Predicates, canonicalPredicates) {
				shapeMismatch = true
				break
			}
			if decoded.Rows > maxCollectionInt-totalAssetRows {
				return stats, fmt.Errorf("collections: aggregate rollup %q row count overflows int", aggregate.Name)
			}
			totalAssetRows += decoded.Rows
			for _, entry := range decoded.Entries {
				key := columnAggregateMetadataEntryKey{group: entry.Group, hour: entry.Hour}
				cur, exists := mergedByKey[key]
				if !exists {
					mergedByKey[key] = entry
					continue
				}
				if entry.Count > maxCollectionInt-cur.Count {
					return stats, fmt.Errorf("collections: aggregate rollup %q entry count overflows int", aggregate.Name)
				}
				cur.Count += entry.Count
				if entry.Min < cur.Min {
					cur.Min = entry.Min
				}
				if entry.Max > cur.Max {
					cur.Max = entry.Max
				}
				mergedByKey[key] = cur
			}
		}
		if shapeMismatch {
			stats.AggregatesSkipped++
			continue
		}

		entries := sortedColumnAggregateMetadataEntries(mergedByKey)
		consolidated := columnAggregateMetadataAsset{
			Collection:        state.meta.Name,
			Namespace:         state.cfg.AssetManager.Namespace,
			Generation:        state.manifest.Generation,
			PartID:            columnAggregateMetadataConsolidatedPartID,
			AppliedCommandLSN: state.manifest.AppliedCommandLSN,
			SchemaHash:        state.cfg.SchemaHash,
			AggregateName:     aggregate.Name,
			GroupColumn:       aggregate.GroupColumn,
			ValueColumn:       aggregate.Column,
			Predicates:        canonicalPredicates,
			Rows:              totalAssetRows,
			Entries:           entries,
		}
		encoded, err := encodeColumnAggregateMetadataAsset(consolidated)
		if err != nil {
			return stats, fmt.Errorf("collections: aggregate rollup encode %q: %w", aggregate.Name, err)
		}
		pending = append(pending, pendingColumnAggregateRollup{
			name:               aggregate.Name,
			coveredGeneration:  state.manifest.Generation,
			coveredPartCount:   uint64(len(covered)),
			coveredRows:        coveredRows,
			coveredPartsDigest: coveredDigest,
			partsMerged:        len(covered),
			entriesMerged:      len(entries),
			payload:            encoded,
		})
	}

	if len(pending) == 0 {
		return stats, nil
	}

	appender, err := newNextColumnPhysicalAssetSegmentAppenderWithStableResources(
		c.db.ColumnAssetRootDir(), state.cfg, c.db.StableResourceIdentityPinRegistry(),
	)
	if err != nil {
		return stats, err
	}
	appenderClosed := false
	var cleanupErr error
	defer func() {
		if !appenderClosed {
			_ = cleanupColumnAssetRewriteOpenAppender(appender)
		}
		_ = cleanupErr
	}()

	segmentFileID := appender.fileID
	alignment := columnAssetSegmentPayloadAlignment(ColumnAssetKindTCS1AggregateMetadata, state.cfg)
	newRollups := make(map[string]columnManifestRecord, len(pending))
	newRefs := make([]ColumnAssetRef, 0, len(pending))
	preparedAssets := make([]ColumnPreparedAsset, 0, len(pending))
	var consolidatedBytes int64
	var partsMerged int
	var entriesMerged int

	for _, item := range pending {
		if err := ctx.Err(); err != nil {
			return stats, err
		}
		ref, appendErr := appender.appendKindWithAlignment(
			item.payload,
			ColumnAssetKindTCS1AggregateMetadata,
			item.coveredGeneration,
			columnAggregateMetadataConsolidatedPartID,
			alignment,
		)
		if appendErr != nil {
			return stats, appendErr
		}
		snapshot := columnManifestAggregateRollupSnapshot{
			Name:               item.name,
			CoveredGeneration:  item.coveredGeneration,
			CoveredPartCount:   item.coveredPartCount,
			CoveredRows:        item.coveredRows,
			CoveredPartsDigest: item.coveredPartsDigest,
			AssetRef:           ref,
			Bytes:              ref.Length,
		}
		encodedRecord, encErr := encodeColumnManifestAggregateRollupRecord(snapshot)
		if encErr != nil {
			return stats, encErr
		}
		newRollups[item.name] = columnManifestRecord{
			key:   columnManifestAggregateRollupRecordKey(item.name),
			value: encodedRecord,
		}
		newRefs = append(newRefs, ref)
		preparedAssets = append(preparedAssets, ColumnPreparedAsset{Ref: ref, Bytes: ref.Length})
		consolidatedBytes += ref.Length
		partsMerged += item.partsMerged
		entriesMerged += item.entriesMerged
	}
	if err := appender.close(); err != nil {
		return stats, err
	}
	appenderClosed = true

	durableResources := appender.stableResources
	appender.stableResources = nil
	if durableResources == nil {
		return stats, errors.New("collections: aggregate rollup write returned no stable authority")
	}
	releaseStable := true
	defer func() {
		if releaseStable && durableResources != nil {
			durableResources.Release()
		}
	}()
	if err := validateStableColumnResourcesMatchPrepared(preparedAssets, durableResources); err != nil {
		return stats, fmt.Errorf("%w: aggregate rollup stable closure: %v", rootpublication.ErrUnresolvedResource, err)
	}
	if err := ctx.Err(); err != nil {
		return stats, err
	}
	if err := c.columnAssetRewriteRootDescriptorPreflight(state)(); err != nil {
		return stats, err
	}

	activeAggregates := make(map[string]struct{}, len(state.cfg.AggregateMetadata))
	for _, agg := range state.cfg.AggregateMetadata {
		activeAggregates[agg.Name] = struct{}{}
	}
	nextRecords := make([]columnManifestRecord, 0, len(state.records)+len(newRollups))
	var supersededRefs []ColumnAssetRef
	for _, record := range state.records {
		if !bytes.HasPrefix(record.key, columnManifestAggregateRollupRecordPrefixBytes) {
			nextRecords = append(nextRecords, record)
			continue
		}
		existing, decErr := decodeColumnManifestAggregateRollupRecord(record.key, record.value)
		if decErr != nil {
			return stats, decErr
		}
		if _, replaced := newRollups[existing.Name]; replaced {
			supersededRefs = append(supersededRefs, existing.AssetRef)
			continue
		}
		if _, active := activeAggregates[existing.Name]; !active {
			supersededRefs = append(supersededRefs, existing.AssetRef)
			continue
		}
		nextRecords = append(nextRecords, record)
	}
	for _, record := range newRollups {
		nextRecords = append(nextRecords, record)
	}
	nextRecords, err = normalizeColumnManifestSegmentOwnership(nextRecords, nil, state.manifest.Generation, state.cfg.AssetManager.Namespace)
	if err != nil {
		return stats, err
	}
	sortColumnManifestRecords(nextRecords)

	updatedIdentity, err := columnAssetRewriteUpdatedIdentity(state, nextRecords)
	if err != nil {
		return stats, err
	}
	updatedMeta, err := columnAssetRewriteUpdatedMeta(state.meta, updatedIdentity)
	if err != nil {
		return stats, err
	}
	durableRequirements, err := stableColumnManifestDurableRequirements(nextRecords, state.manifest.Generation, state.cfg.AssetManager.Namespace)
	if err != nil {
		return stats, fmt.Errorf("collections: aggregate rollup durable requirements: %w", err)
	}
	durableRequirements, _, err = c.unionTypedGraphBaseRequirements(durableRequirements, state.catalog.typedGraphBase)
	if err != nil {
		return stats, err
	}

	releaseStable = false
	newSystemRoot, rootIDs, err := c.publishColumnAssetRewriteManifestStateWithDurableClosure(
		state,
		updatedMeta,
		updatedIdentity,
		nextRecords,
		durableResources,
		durableRequirements,
	)
	if err != nil {
		if !columnAssetRewritePublishFailedBeforeApply(err) {
			quarantineErr := c.columnAssetRewriteRegisterAmbiguousPublishQuarantine(newRefs, err)
			return stats, errors.Join(err, quarantineErr)
		}
		return stats, err
	}
	if len(rootIDs) != 1 || rootIDs[0] == 0 {
		return stats, unexpectedOrderedRootCountError(state.meta.Name, 1, len(rootIDs))
	}

	nextCatalog := cloneCatalogWithRootUpdates(state.catalog, updatedMeta, []string{state.rootName}, rootIDs)
	c.setMeta(updatedMeta)
	c.rememberCatalogAtSystemRoot(newSystemRoot, nextCatalog)
	c.noteWriteDomainCatalog(newSystemRoot, nextCatalog)

	stats.AggregatesConsolidated = len(pending)
	stats.PartsMerged = partsMerged
	stats.EntriesMerged = entriesMerged
	stats.ConsolidatedBytes = consolidatedBytes
	stats.SegmentFileID = segmentFileID
	stats.Published = true
	stats.SupersededRefs = supersededRefs
	return stats, nil
}
