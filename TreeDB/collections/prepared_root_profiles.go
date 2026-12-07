package collections

import (
	"bytes"
	"fmt"
	"sort"

	backenddb "github.com/snissn/gomap/TreeDB/db"
)

const (
	// Prepared publication admits a finite existing tree and file frontier.
	// The 16K five-root target currently uses 273 pager pages and two Manager
	// files; these absolute ceilings leave substantial growth room while keeping
	// every later scan and clone finite.
	preparedInsertPublisherMaxBasePages       = uint64(16384)
	preparedInsertPublisherMaxValueLogFiles   = 2048
	preparedInsertPublisherMaxVisibleObjects  = 4096
	preparedInsertPublisherMaxLeafGenerations = 8192
	preparedInsertPublisherMaxLeafFileIDs     = 8192
	// Sum of the source-derived per-root bounds. The warm 16K five-root target
	// currently admits 74,582 pages; this absolute ceiling also covers cold
	// publication and stays below the fixed byte tranche charged at Prepare.
	preparedInsertPublisherMaxOutputPages = uint64(237942)
	preparedInsertPublisherMaxRecordBytes = int64(64 << 20)
	preparedInsertPublisherMaxCacheBytes  = int64(128 << 20)
	preparedInsertPublisherFixedBytes     = int64(128 << 20)
)

// preparedInsertPublisherReserveBytes is held by the token before Prepare
// returns. Q page images cover pager/zipper output; P resident pages cover the
// admitted base; 512 B/page covers scan maps and root bookkeeping; 256 B/page
// covers COW slices/maps. The prepared leaf reader rejects a dictionary-coded
// source record from its fixed-size prefix before callback or codec allocation;
// encoded, decoded, and selected-record copies can otherwise coexist with the
// bounded grouped-frame cache. The final fixed tranche covers Manager/resource
// sets, descriptors, builders, and slice growth. Collection/WAL/asset
// allocations are charged by preparedInsertCommitReserveBytes separately.
func preparedInsertPublisherReserveBytes() int64 {
	p := int64(preparedInsertPublisherMaxBasePages)
	q := int64(preparedInsertPublisherMaxOutputPages)
	reserve := q * 4096
	reserve += p * 4096
	reserve += (p + q) * (512 + 256)
	reserve += 3 * preparedInsertPublisherMaxRecordBytes
	reserve += preparedInsertPublisherMaxCacheBytes
	reserve += preparedInsertPublisherFixedBytes
	// The exact request cell lives through the out-of-gate sealed wait. Commit
	// clears its original intent alias before releasing this publisher token.
	reserve += int64(backenddb.NativeSealReceiptAllocationBytes())
	return reserve
}

func preparedInsertPublicationLimits() *backenddb.PreparedRootPublicationLimits {
	statePages := preparedInsertPublisherMaxBasePages + preparedInsertPublisherMaxOutputPages
	return &backenddb.PreparedRootPublicationLimits{
		MaxRegisteredValueLogFiles: preparedInsertPublisherMaxValueLogFiles,
		MaxVisibleResources:        preparedInsertPublisherMaxVisibleObjects,
		MaxPendingLeafFileIDs:      preparedInsertPublisherMaxValueLogFiles,
		MaxLeafGenerations:         preparedInsertPublisherMaxLeafGenerations,
		MaxLeafGenerationFileIDs:   preparedInsertPublisherMaxLeafFileIDs,
		MaxDescriptorEntries:       preparedInsertMaxRootDescriptors,
		MaxDescriptorBytes:         preparedInsertMaxRootDescriptorBytes,
		MaxDescriptorRootIDs:       preparedInsertMaxDescriptorRootIDs,
		MaxTotalOutputPages:        preparedInsertPublisherMaxOutputPages,
		MaxVisibleMembers:          preparedInsertPublisherMaxVisibleObjects,
		MaxAllocatorDebt:           preparedInsertPublisherMaxVisibleObjects,
		MaxSeals:                   preparedInsertPublisherMaxVisibleObjects,
		MaxSealPrefixEntries:       int(preparedInsertPublisherMaxBasePages),
		InitialPointCensusLimit:    preparedInsertRootPointCensusLimit,
		FreelistCOW:                backenddb.PreparedFreelistCOWLimitsForPages(statePages),
	}
}

func checkPreparedInsertPublicationBase(profile backenddb.PreparedRootPublicationBaseProfile) error {
	read := profile.ValueLogRead
	cowErr := backenddb.CheckPreparedFreelistCOWProfile(profile.FreelistCOW, backenddb.PreparedFreelistCOWLimitsForPages(preparedInsertPublisherMaxBasePages))
	switch {
	case profile.PagerPages > preparedInsertPublisherMaxBasePages:
		return fmt.Errorf("%w: ordered publisher base exceeds prepared admission: pager_pages=%d limit=%d", ErrPreparedInsertResourceLimit, profile.PagerPages, preparedInsertPublisherMaxBasePages)
	case profile.RegisteredValueLogFiles > preparedInsertPublisherMaxValueLogFiles:
		return fmt.Errorf("%w: ordered publisher base exceeds prepared admission: registered_value_log_files=%d limit=%d", ErrPreparedInsertResourceLimit, profile.RegisteredValueLogFiles, preparedInsertPublisherMaxValueLogFiles)
	case profile.LeafGenerations > preparedInsertPublisherMaxLeafGenerations:
		return fmt.Errorf("%w: ordered publisher base exceeds prepared admission: leaf_generations=%d limit=%d", ErrPreparedInsertResourceLimit, profile.LeafGenerations, preparedInsertPublisherMaxLeafGenerations)
	case profile.LeafGenerationFileIDs > preparedInsertPublisherMaxLeafFileIDs:
		return fmt.Errorf("%w: ordered publisher base exceeds prepared admission: leaf_generation_file_ids=%d limit=%d", ErrPreparedInsertResourceLimit, profile.LeafGenerationFileIDs, preparedInsertPublisherMaxLeafFileIDs)
	case profile.PendingLeafFileIDs > preparedInsertPublisherMaxValueLogFiles:
		return fmt.Errorf("%w: ordered publisher base exceeds prepared admission: pending_leaf_file_ids=%d limit=%d", ErrPreparedInsertResourceLimit, profile.PendingLeafFileIDs, preparedInsertPublisherMaxValueLogFiles)
	case profile.VisibleResources > preparedInsertPublisherMaxVisibleObjects:
		return fmt.Errorf("%w: ordered publisher base exceeds prepared admission: visible_resources=%d limit=%d", ErrPreparedInsertResourceLimit, profile.VisibleResources, preparedInsertPublisherMaxVisibleObjects)
	case profile.VisibleMembers >= preparedInsertPublisherMaxVisibleObjects:
		return fmt.Errorf("%w: ordered publisher base exceeds prepared admission: visible_members=%d limit=%d", ErrPreparedInsertResourceLimit, profile.VisibleMembers, preparedInsertPublisherMaxVisibleObjects-1)
	case profile.AllocatorDebt > preparedInsertPublisherMaxVisibleObjects-2:
		return fmt.Errorf("%w: ordered publisher base exceeds prepared admission: allocator_debt=%d limit=%d", ErrPreparedInsertResourceLimit, profile.AllocatorDebt, preparedInsertPublisherMaxVisibleObjects-2)
	case profile.Seals >= preparedInsertPublisherMaxVisibleObjects:
		return fmt.Errorf("%w: ordered publisher base exceeds prepared admission: seals=%d limit=%d", ErrPreparedInsertResourceLimit, profile.Seals, preparedInsertPublisherMaxVisibleObjects-1)
	case profile.SealPrefixEntries > preparedInsertPublisherMaxBasePages:
		return fmt.Errorf("%w: ordered publisher base exceeds prepared admission: seal_prefix_entries=%d limit=%d", ErrPreparedInsertResourceLimit, profile.SealPrefixEntries, preparedInsertPublisherMaxBasePages)
	case cowErr != nil:
		return fmt.Errorf("%w: ordered publisher base exceeds prepared admission: freelist_cow: %v", ErrPreparedInsertResourceLimit, cowErr)
	case read.MaxRecordBytes <= 0 || read.MaxRecordBytes > preparedInsertPublisherMaxRecordBytes:
		return fmt.Errorf("%w: ordered publisher base exceeds prepared admission: value_log_max_record_bytes=%d limit=%d", ErrPreparedInsertResourceLimit, read.MaxRecordBytes, preparedInsertPublisherMaxRecordBytes)
	case read.RegisteredFiles > preparedInsertPublisherMaxValueLogFiles:
		return fmt.Errorf("%w: ordered publisher base exceeds prepared admission: value_log_registered_files=%d limit=%d", ErrPreparedInsertResourceLimit, read.RegisteredFiles, preparedInsertPublisherMaxValueLogFiles)
	case read.GroupedFrameCacheMaxBytes < 0 || read.GroupedFrameCacheMaxBytes > preparedInsertPublisherMaxCacheBytes:
		return fmt.Errorf("%w: ordered publisher base exceeds prepared admission: value_log_grouped_frame_cache_max_bytes=%d limit=%d", ErrPreparedInsertResourceLimit, read.GroupedFrameCacheMaxBytes, preparedInsertPublisherMaxCacheBytes)
	case read.GroupedFrameCacheEntries < 0 || read.GroupedFrameCacheEntries > 8192:
		return fmt.Errorf("%w: ordered publisher base exceeds prepared admission: value_log_grouped_frame_cache_entries=%d limit=%d", ErrPreparedInsertResourceLimit, read.GroupedFrameCacheEntries, 8192)
	case read.GroupedFrameCacheMaxRawBytes < 0 || read.GroupedFrameCacheMaxRawBytes > 1<<20:
		return fmt.Errorf("%w: ordered publisher base exceeds prepared admission: value_log_grouped_frame_cache_max_raw_bytes=%d limit=%d", ErrPreparedInsertResourceLimit, read.GroupedFrameCacheMaxRawBytes, 1<<20)
	case read.HasTemplateLookup:
		return fmt.Errorf("%w: ordered publisher base exceeds prepared admission: value_log_has_template_lookup=true", ErrPreparedInsertResourceLimit)
	}
	return nil
}

// The target lane admits at most this much old tree traversal while planning
// one root. The page count also needs a separate byte charge before the first
// plan read; these counts alone are not a request-wide memory reservation.
var preparedInsertRootPointCensusLimit = backenddb.PreparedRootPointCensusLimit{
	MaxPages: 8192, MaxOldEntries: 8192, MaxDepth: 32, MaxPointOps: preparedInsertMaxRows,
}

func preparedInsertManifestMaxNewKeyBytes(cfg ColumnStoreConfig) uint32 {
	maxKey := len(columnManifestHeaderRecordKey)
	for _, fixed := range []int{
		len(columnManifestPartRecordPrefix) + 16,
		len(columnManifestSegmentOwnershipRecordPrefix) + 4,
	} {
		if fixed > maxKey {
			maxKey = fixed
		}
	}
	for _, column := range cfg.Columns {
		for _, prefix := range []string{columnManifestDictionaryCodesRecordPrefix, columnManifestInt64ValuesRecordPrefix} {
			if n := len(prefix) + 16 + len(column.Name); n > maxKey {
				maxKey = n
			}
		}
	}
	for _, spec := range cfg.AggregateMetadata {
		if n := len(columnManifestAggregateMetadataRecordPrefix) + 16 + len(spec.Name); n > maxKey {
			maxKey = n
		}
	}
	return uint32(maxKey)
}

// profilePreparedColumnLateRoots runs under the ordered publication write
// lock. The context builder uses assigned identities and runs after WAL, but
// the captured manifest, locator and system root keys can be bounded now.
func (c *Collection) profilePreparedColumnLateRoots(input columnWritePublishInput, rootNames []string, baseRootIDs map[string]uint64) ([]backenddb.PreparedRootPointProfile, backenddb.PreparedRootPointProfile, error) {
	var empty backenddb.PreparedRootPointProfile
	if c == nil || c.db == nil || input.meta.Options.ColumnStore == nil || input.operation != ColumnPublishOperationInsert ||
		len(input.sourceDeleteDocuments) != 0 || len(input.documents) == 0 || len(input.documents) > preparedInsertMaxRows ||
		len(rootNames) != len(input.rootNames)+2 || len(input.rootNames) == 0 || len(input.rootNames) > 2 ||
		input.rootNames[0] != collectionPrimaryRootName(input.meta.Name) {
		return nil, empty, fmt.Errorf("%w: unsupported prepared root group shape", ErrPreparedInsertResourceLimit)
	}
	limit := preparedInsertRootPointCensusLimit
	manifestRootName := collectionColumnManifestRootName(input.meta.Name)
	locatorRootName := collectionColumnRowLocatorRootName(input.meta.Name)
	if rootNames[len(rootNames)-2] != manifestRootName || rootNames[len(rootNames)-1] != locatorRootName {
		return nil, empty, fmt.Errorf("%w: prepared context root order", ErrPreparedInsertResourceLimit)
	}
	manifestRoot, manifestFound := baseRootIDs[manifestRootName]
	locatorRoot, locatorFound := baseRootIDs[locatorRootName]
	if !manifestFound || !locatorFound {
		return nil, empty, fmt.Errorf("%w: missing prepared context root", ErrPreparedInsertResourceLimit)
	}
	manifestPolicy, err := collectionRootStoragePolicyForDB(c.db, input.meta, manifestRootName)
	if err != nil {
		return nil, empty, err
	}
	// Old manifest records are capped and retained by the closure preflight.
	// At most ten new assets, one ownership marker, and the header can change.
	manifest, err := c.db.ProfilePreparedRootWholePointBudget(manifestRoot, manifestPolicy,
		preparedInsertMaxManifestRecords+12, preparedInsertManifestMaxNewKeyBytes(*input.meta.Options.ColumnStore), limit)
	if err != nil {
		return nil, empty, fmt.Errorf("%w: prepared manifest root profile: %v", ErrPreparedInsertResourceLimit, err)
	}
	locatorPolicy, err := collectionRootStoragePolicyForDB(c.db, input.meta, locatorRootName)
	if err != nil {
		return nil, empty, err
	}
	if locatorRoot != 0 {
		for i := range input.documents {
			if isColumnPrimaryRowLocatorRangeKey(input.documents[i].ID) {
				return nil, empty, fmt.Errorf("%w: document ID collides with range locator prefix", ErrPreparedInsertIneligible)
			}
		}
	}
	var locatorKeys [][]byte
	useRangeLocator := false
	if columnMetaAllowsRangeLocators(input.meta) {
		if _, firstKey, lastKey, ok := detectColumnPrimaryRowLocatorRangeForDocs(input.operation, input.documents); ok && len(firstKey) <= preparedInsertMaxIDBytes {
			canEmit := true
			if locatorRoot != 0 {
				snap := c.db.AcquireSnapshot()
				var rangeErr error
				canEmit, rangeErr = columnPrimaryRowLocatorRangeCanEmit(snap, []uint64{locatorRoot}, firstKey, lastKey, nil)
				_ = snap.Close()
				if rangeErr != nil {
					return nil, empty, fmt.Errorf("%w: prepared locator range probe: %v", ErrPreparedInsertResourceLimit, rangeErr)
				}
			}
			if canEmit {
				useRangeLocator = true
				locatorKeys = [][]byte{encodeColumnPrimaryRowLocatorRangeKey(lastKey)}
			}
		}
	}
	if !useRangeLocator {
		locatorKeys = make([][]byte, len(input.documents))
		for i := range input.documents {
			if n := len(input.documents[i].ID); n == 0 || n > preparedInsertMaxIDBytes {
				return nil, empty, fmt.Errorf("%w: prepared locator key width", ErrPreparedInsertResourceLimit)
			}
			locatorKeys[i] = input.documents[i].ID
		}
		sort.Slice(locatorKeys, func(i, j int) bool { return bytes.Compare(locatorKeys[i], locatorKeys[j]) < 0 })
	}
	locator, err := c.db.ProfilePreparedRootPointKeys(locatorRoot, locatorPolicy, locatorKeys, limit)
	if err != nil {
		return nil, empty, fmt.Errorf("%w: prepared locator root profile: %v", ErrPreparedInsertResourceLimit, err)
	}
	systemKeys := make([][]byte, 0, len(rootNames)+2)
	systemKeys = append(systemKeys, []byte(systemCollectionMetaKey(input.meta.Name)))
	for _, rootName := range rootNames {
		systemKeys = append(systemKeys, []byte(systemCollectionRootKey(rootName)))
	}
	systemKeys = append(systemKeys, []byte(systemCollectionDocumentGenerationKey(input.meta.Name)))
	sort.Slice(systemKeys, func(i, j int) bool { return bytes.Compare(systemKeys[i], systemKeys[j]) < 0 })
	// Profile the live system root currently held under the ordered publication
	// write lock, not input.baseSystemRoot captured before locking. Unrelated
	// commits (such as background storage maintenance or other collections) may
	// advance SystemRootPageID while leaving this collection's roots unchanged;
	// profiling the stale pre-lock root would mismatch the live baseSystemRoot
	// checked after the command WAL append.
	state, ok := c.db.StateToken()
	if !ok {
		return nil, empty, backenddb.ErrClosed
	}
	system, err := c.db.ProfilePreparedRootPointKeys(state.SystemRootPageID, backenddb.OrderedRootStorageDefault, systemKeys, limit)
	if err != nil {
		return nil, empty, fmt.Errorf("%w: prepared system root profile: %v", ErrPreparedInsertResourceLimit, err)
	}
	return []backenddb.PreparedRootPointProfile{manifest, locator}, system, nil
}
