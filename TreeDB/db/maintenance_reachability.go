package db

import (
	"context"
	"errors"
	"fmt"
	"os"
	"runtime"
	"strings"
	"sync"

	"github.com/snissn/gomap/TreeDB/internal/retainedalloc"
	"github.com/snissn/gomap/TreeDB/internal/valuelog"
	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/page"
	"github.com/snissn/gomap/TreeDB/tree"
)

type maintenanceReachabilityCollectors uint8

const (
	maintenanceReachabilityValueLogRefCounts maintenanceReachabilityCollectors = 1 << iota
	maintenanceReachabilityValueLogLiveBytes
	maintenanceReachabilityLeafGenerationTotals
	maintenanceReachabilityLeafFileIDs
)

func (c maintenanceReachabilityCollectors) has(want maintenanceReachabilityCollectors) bool {
	return c&want != 0
}

type maintenanceReachabilityScanOptions struct {
	Collectors    maintenanceReachabilityCollectors
	CountMetadata *retainedalloc.Owner
	// ExplicitRootIDs limits the scan to this already-discovered root frontier.
	// A non-nil slice bypasses descriptor discovery so durable-root publication
	// can register primary-root value-log dependencies before decoding any
	// pointer-backed collection descriptors.
	ExplicitRootIDs          []uint64
	ProtectedRootIDs         []uint64
	ProtectedSystemRootIDs   []uint64
	ProjectProtectedValueLog bool
	// ExcludePrimaryLeafFileIDs omits snap.state.RootPageID and
	// snap.state.SystemRootPageID from result.leafFileIDs while still
	// collecting leaf_vlog IDs from collection descriptor roots and extra
	// protected roots. This matches split-mode value_vlog vs leaf_vlog
	// ownership during caching retained-log pruning.
	ExcludePrimaryLeafFileIDs bool
	DisableLeafSubtreeCache   bool
}

type maintenanceReachabilityResult struct {
	valueLogRefCounts          map[uint32]uint64
	countRecords               valueLogRefCounts
	valueLogReferencedSegments map[uint32]struct{}
	valueLogLiveBytesBySegment map[uint32]int64
	leafGenerationLive         leafGenerationLiveScanStats
	leafFileIDs                map[uint32]struct{}
	counters                   CompactStorageAuditStats

	// Internal evidence for collector-selection tests. These count actual
	// expensive collector work, not merely selected collectors.
	recordLengthLookups  uint64
	leafFrameProjections uint64

	// Scan work counters surfaced for retained value-log prune diagnostics.
	recordsScanned      int64
	valuePointerRecords int64
	outerLeafRecords    int64
	outerLeafBytes      int64
	nestedValuePointers int64
}

// RetainedValueLogLiveIDScanStats summarizes the reachability work performed by
// CollectRetainedValueLogLiveIDs so caching retained-prune diagnostics remain
// accurate on the unified scan path.
type RetainedValueLogLiveIDScanStats struct {
	FromTracker         bool
	Records             int64
	ValuePointerRecords int64
	OuterLeafRecords    int64
	OuterLeafBytes      int64
	NestedValuePointers int64
}

func maintenanceReachabilityRoots(ctx context.Context, snap *Snapshot, protectedRootIDs, protectedSystemRootIDs []uint64, projectValueLog, projectProtectedValueLog bool) ([]maintenanceRoot, int, error) {
	roots, err := maintenanceRootsForSnapshotWithContext(ctx, snap)
	if err != nil {
		return nil, 0, err
	}
	roots = dedupeMaintenanceRootsByRootID(roots)
	valueLogRootCount := 0
	if projectValueLog {
		valueLogRootCount = len(roots)
	}
	if len(protectedRootIDs) == 0 && len(protectedSystemRootIDs) == 0 {
		return roots, valueLogRootCount, nil
	}
	seen := make(map[uint64]struct{}, len(roots)+len(protectedRootIDs)+len(protectedSystemRootIDs))
	for _, root := range roots {
		seen[root.rootID] = struct{}{}
	}
	addProtected := func(root maintenanceRoot) {
		if root.rootID == 0 {
			return
		}
		if _, ok := seen[root.rootID]; ok {
			return
		}
		seen[root.rootID] = struct{}{}
		roots = append(roots, root)
	}
	for _, rootID := range protectedRootIDs {
		addProtected(maintenanceRoot{kind: maintenanceRootUser, rootID: rootID})
	}
	for _, systemRootID := range protectedSystemRootIDs {
		protected, err := collectMaintenanceRootsForSystemRootWithContext(ctx, snap.idx.pager, &snap.reader, systemRootID)
		if err != nil {
			return nil, 0, err
		}
		for _, root := range protected {
			addProtected(root)
		}
	}
	if projectValueLog && projectProtectedValueLog {
		// Protected roots are independently recovery-selectable, so value-log
		// projection must include them just like the snapshot's current roots.
		// Returning the pre-protection count would walk these roots only for leaf
		// generations and silently omit their ValuePtr references.
		return roots, len(roots), nil
	}
	return roots, valueLogRootCount, nil
}

func (db *DB) maintenanceReachabilityScan(ctx context.Context, snap *Snapshot, opts maintenanceReachabilityScanOptions) (result maintenanceReachabilityResult, scanErr error) {
	defer func() {
		if scanErr != nil {
			result.countRecords.close()
		}
	}()
	if snap == nil || snap.state == nil || snap.idx == nil || snap.idx.pager == nil {
		return result, fmt.Errorf("maintenance reachability: missing snapshot state")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	collectRefs := opts.Collectors.has(maintenanceReachabilityValueLogRefCounts)
	collectLive := opts.Collectors.has(maintenanceReachabilityValueLogLiveBytes)
	collectLeafTotals := opts.Collectors.has(maintenanceReachabilityLeafGenerationTotals)
	collectLeafFiles := opts.Collectors.has(maintenanceReachabilityLeafFileIDs)
	collectLeaf := collectLeafTotals || collectLeafFiles
	collectValueLog := collectRefs || collectLive
	if collectRefs {
		if opts.CountMetadata == nil {
			result.valueLogRefCounts = make(map[uint32]uint64)
		} else {
			result.countRecords.metadata = opts.CountMetadata
		}
		result.valueLogReferencedSegments = make(map[uint32]struct{})
	}
	if collectLive {
		result.valueLogLiveBytesBySegment = make(map[uint32]int64)
	}
	if collectLeafTotals {
		result.leafGenerationLive.Generations = make(map[uint64]leafGenerationLiveTotals)
	}
	if collectLeafFiles {
		result.leafFileIDs = make(map[uint32]struct{})
	}
	if opts.Collectors == 0 {
		return result, nil
	}

	// Global reference accumulation uses exactly one collector representation.
	// Per-page memo evidence remains transient and supplies multiplicity when an
	// ordinary root appears in more than one maintenance projection.
	addCount := func(fileID uint32, n uint64) error {
		if !collectRefs || n == 0 {
			return nil
		}
		if opts.CountMetadata == nil {
			cur := result.valueLogRefCounts[fileID]
			if n > ^uint64(0)-cur {
				return fmt.Errorf("maintenance ref count overflow: file %d", fileID)
			}
			result.valueLogRefCounts[fileID] = cur + n
		} else {
			if fileID == 0 || snap.state.ValueLogSet == nil {
				return fmt.Errorf("%w: counted value-log file %d absent from captured set", valuelog.ErrFileNotFound, fileID)
			}
			file := snap.state.ValueLogSet.Files[fileID]
			if file == nil || (file.File == nil && !file.IsRemote()) || file.IsZombie.Load() {
				return fmt.Errorf("%w: counted value-log file %d is unavailable in captured set", valuelog.ErrFileNotFound, fileID)
			}
			cur := result.countRecords.get(fileID)
			if n > ^uint64(0)-cur {
				return fmt.Errorf("maintenance ref count overflow: file %d", fileID)
			}
			if err := result.countRecords.set(fileID, cur+n); err != nil {
				return err
			}
		}
		result.valueLogReferencedSegments[fileID] = struct{}{}
		return nil
	}
	var leafScan *leafGenerationScanContext
	var err error
	if collectLeafTotals {
		leafScan, err = db.newLeafGenerationScanContext(snap)
		if err != nil {
			return result, err
		}
	}
	var roots []maintenanceRoot
	valueLogRootCount := 0
	if opts.ExplicitRootIDs != nil {
		seen := make(map[uint64]struct{}, len(opts.ExplicitRootIDs))
		for _, rootID := range opts.ExplicitRootIDs {
			if rootID == 0 {
				continue
			}
			if _, ok := seen[rootID]; ok {
				continue
			}
			seen[rootID] = struct{}{}
			roots = append(roots, maintenanceRoot{kind: maintenanceRootUser, rootID: rootID})
		}
		if collectValueLog {
			valueLogRootCount = len(roots)
		}
	} else {
		var err error
		roots, valueLogRootCount, err = maintenanceReachabilityRoots(
			ctx, snap, opts.ProtectedRootIDs, opts.ProtectedSystemRootIDs,
			collectValueLog, opts.ProjectProtectedValueLog,
		)
		if err != nil {
			return result, err
		}
	}
	result.counters.RootSets = uint64(len(roots))
	directValueLogProjection := valueLogRootCount == 1

	type valueLogSegmentTally struct {
		references uint64
		liveBytes  int64
		pointers   uint64
	}
	type memoEntry struct {
		leafTotals        leafGenerationSubtreeStats
		children          []uint64
		valueLogTallies   map[uint32]valueLogSegmentTally
		groupedRecords    map[uint32][]uint64
		leafFileIDs       []uint32
		valueLogComplete  bool
		leafFilesRecorded bool
	}

	var segmentTallies map[uint32]valueLogSegmentTally
	if collectLive {
		segmentTallies = make(map[uint32]valueLogSegmentTally)
	}
	var directGroupedRecordStarts map[uint32]map[uint64]struct{}
	var groupedRecordLengths map[uint32]map[uint64]int64
	if collectLive {
		directGroupedRecordStarts = make(map[uint32]map[uint64]struct{})
		if !directValueLogProjection {
			groupedRecordLengths = make(map[uint32]map[uint64]int64)
		}
	}
	verifyAlways := snap.idx.pager.VerifyOnRead()
	useMemo := collectValueLog || (opts.ExcludePrimaryLeafFileIDs && collectLeafFiles)
	leafCacheOnly := collectLeafTotals && !collectLeafFiles && !collectValueLog && !opts.DisableLeafSubtreeCache && !verifyAlways
	var memo map[uint64]memoEntry
	var leafMemo map[uint64]leafGenerationSubtreeStats
	if useMemo {
		memo = make(map[uint64]memoEntry, 64)
	} else {
		leafMemo = make(map[uint64]leafGenerationSubtreeStats, 64)
	}
	childStacks := make([][]uint64, 0, 8)
	type pendingOuterLeaf struct {
		pageID uint64
		ptr    page.LeafLogPtr
	}
	var pendingOuterLeaves []pendingOuterLeaf
	var leafScratch []byte
	var leafBatchPtrs []page.LeafLogPtr
	var leafBatchBuffers [][]byte
	var leafBatchArena []byte
	var leafBatchScratch uncheckedLeafPageBatchScratch
	uncheckedLeafBatch := collectValueLog && !snap.reader.ReadChecksumEnabled()
	if collectValueLog {
		leafScratch = make([]byte, 0, page.PageSize)
	}

	scanLeafValues := func(n node.Node, entry *memoEntry, isOuterLeaf bool) error {
		count := n.Count()
		result.recordsScanned += int64(count)
		for i := uint16(0); i < count; i++ {
			_, ptr, flags, err := n.GetLeafValueView(i)
			if err != nil {
				return err
			}
			if flags&node.FlagPointer == 0 || !page.IsValueLogFileID(ptr.FileID) {
				continue
			}
			result.valuePointerRecords++
			if isOuterLeaf {
				result.nestedValuePointers++
			}
			if directValueLogProjection {
				result.counters.PointerProjections++
				tally := segmentTallies[ptr.FileID]
				if err := addCount(ptr.FileID, 1); err != nil {
					return err
				}
				if collectLive {
					if page.ValuePtrIsGrouped(ptr) {
						if ptr.Offset < 4 {
							return fmt.Errorf("maintenance reachability: invalid grouped pointer offset %d", ptr.Offset)
						}
						starts := directGroupedRecordStarts[ptr.FileID]
						if starts == nil {
							starts = make(map[uint64]struct{})
							directGroupedRecordStarts[ptr.FileID] = starts
						}
						start := ptr.Offset - 4
						if _, ok := starts[start]; ok {
							result.counters.GroupedRecordDedupeHits++
							segmentTallies[ptr.FileID] = tally
							continue
						}
						starts[start] = struct{}{}
					}
					result.recordLengthLookups++
					hint := page.ValuePtrRecordLength(ptr)
					recordLen, err := db.valueLogRecordLengthForRewriteInSet(ptr, snap.state.ValueLogSet)
					if err != nil {
						return err
					}
					if hint == 0 {
						result.counters.PhysicalBytesRead += valuelog.HeaderSize
					}
					// Pointer lengths begin after the CRC; file sizes include it.
					tally.liveBytes += int64(recordLen) + 4
				}
				if collectLive {
					segmentTallies[ptr.FileID] = tally
				}
				continue
			}

			if entry.valueLogTallies == nil {
				entry.valueLogTallies = make(map[uint32]valueLogSegmentTally)
			}
			tally := entry.valueLogTallies[ptr.FileID]
			tally.pointers++
			if collectRefs {
				tally.references++
			}
			if collectLive {
				if page.ValuePtrIsGrouped(ptr) {
					if ptr.Offset < 4 {
						return fmt.Errorf("maintenance reachability: invalid grouped pointer offset %d", ptr.Offset)
					}
					lengths := groupedRecordLengths[ptr.FileID]
					if lengths == nil {
						lengths = make(map[uint64]int64)
						groupedRecordLengths[ptr.FileID] = lengths
					}
					start := ptr.Offset - 4
					recordLen, ok := lengths[start]
					if !ok {
						result.recordLengthLookups++
						hint := page.ValuePtrRecordLength(ptr)
						length, err := db.valueLogRecordLengthForRewriteInSet(ptr, snap.state.ValueLogSet)
						if err != nil {
							return err
						}
						if hint == 0 {
							result.counters.PhysicalBytesRead += valuelog.HeaderSize
						}
						// Cache the physical span so projection counts the CRC once,
						// together with the rest of each deduplicated grouped record.
						recordLen = int64(length) + 4
						lengths[start] = recordLen
					} else if recordLen < 0 {
						recordLen = -recordLen
					}
					if entry.groupedRecords == nil {
						entry.groupedRecords = make(map[uint32][]uint64)
					}
					entry.groupedRecords[ptr.FileID] = append(entry.groupedRecords[ptr.FileID], start)
					entry.valueLogTallies[ptr.FileID] = tally
					continue
				}
				result.recordLengthLookups++
				hint := page.ValuePtrRecordLength(ptr)
				recordLen, err := db.valueLogRecordLengthForRewriteInSet(ptr, snap.state.ValueLogSet)
				if err != nil {
					return err
				}
				if hint == 0 {
					result.counters.PhysicalBytesRead += valuelog.HeaderSize
				}
				tally.liveBytes += int64(recordLen) + 4
			}
			entry.valueLogTallies[ptr.FileID] = tally
		}
		return nil
	}

	scanOuterLeafData := func(ptr page.LeafLogPtr, data []byte, state tree.LeafLogPageReadState, lease tree.LeafLogPageViewLease, entry *memoEntry) error {
		if len(data) != page.PageSize {
			return fmt.Errorf("maintenance reachability: invalid outer leaf size %d for file=%d offset=%d", len(data), ptr.FileID, ptr.Offset)
		}
		result.counters.PhysicalBytesRead += uint64(len(data))
		n := node.NewNodeView(data)
		if snap.reader.ReadChecksumEnabled() && !(state.PageChecksumVerified && state.RecordChecksumVerified) {
			if !n.VerifyChecksum() {
				return fmt.Errorf("maintenance reachability: checksum mismatch on outer leaf file=%d offset=%d", ptr.FileID, ptr.Offset)
			}
			if state.RecordChecksumVerified && state.CacheEntryPresent {
				if marker, ok := lease.(tree.LeafLogPageViewChecksumMarker); ok {
					marker.MarkLeafLogPageViewChecksumVerified()
				} else {
					snap.reader.MarkLeafLogPageChecksumVerified(ptr)
				}
			}
		}
		if n.Type() != page.PageTypeLeaf {
			return fmt.Errorf("maintenance reachability: invalid outer leaf page type %d for file=%d offset=%d", n.Type(), ptr.FileID, ptr.Offset)
		}
		result.outerLeafRecords++
		result.outerLeafBytes += int64(len(data))
		if err := scanLeafValues(n, entry, true); err != nil {
			return err
		}
		return nil
	}
	scanOuterLeaf := func(ptr page.LeafLogPtr, entry *memoEntry) error {
		if data, lease, ok, state, err := snap.reader.ReadLeafLogPageUnsafeViewWithState(ptr); err != nil {
			return err
		} else if ok {
			err = scanOuterLeafData(ptr, data, state, lease, entry)
			if lease != nil {
				lease.ReleaseLeafLogPageView()
			}
			return err
		}
		data, _, state, err := snap.reader.ReadLeafLogPageUnsafeToWithState(ptr, leafScratch[:0])
		if err != nil {
			return err
		}
		err = scanOuterLeafData(ptr, data, state, nil, entry)
		leafScratch = leafScratch[:0]
		return err
	}

	var recordMemoLeafFiles func(uint64)
	recordMemoLeafFiles = func(pageID uint64) {
		entry, ok := memo[pageID]
		if !ok || entry.leafFilesRecorded {
			return
		}
		for _, id := range entry.leafFileIDs {
			result.leafFileIDs[id] = struct{}{}
		}
		entry.leafFilesRecorded = true
		memo[pageID] = entry
		for _, childID := range entry.children {
			recordMemoLeafFiles(childID)
		}
	}

	var walk func(uint64, int, bool, bool) (leafGenerationSubtreeStats, error)
	walk = func(pageID uint64, depth int, valueLogProjection, recordLeafFiles bool) (leafGenerationSubtreeStats, error) {
		if useMemo {
			if entry, ok := memo[pageID]; ok {
				if valueLogProjection && !entry.valueLogComplete {
					return nil, fmt.Errorf("maintenance reachability: value-log projection reached protected-only memo page %d", pageID)
				}
				if recordLeafFiles && !entry.leafFilesRecorded {
					recordMemoLeafFiles(pageID)
				}
				result.counters.MemoHits++
				return entry.leafTotals, nil
			}
		} else if stats, ok := leafMemo[pageID]; ok {
			result.counters.MemoHits++
			return stats, nil
		}
		if leafCacheOnly {
			if stats, ok := db.loadLeafGenerationSubtreeStats(pageID); ok {
				result.counters.MemoHits++
				leafMemo[pageID] = stats
				return stats, nil
			}
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if collectLeaf {
			runLeafGenerationSubtreeCacheMissHook(pageID)
		}
		data, err := snap.idx.pager.Get(pageID)
		if err != nil {
			return nil, err
		}
		result.counters.PagesVisited++
		result.counters.PhysicalBytesRead += uint64(len(data))
		n := node.NewNodeView(data)
		if verifyAlways || !snap.idx.pager.IsVerified(pageID) {
			if !n.VerifyChecksum() {
				return nil, fmt.Errorf("maintenance reachability: checksum mismatch on page %d", pageID)
			}
			if !verifyAlways {
				snap.idx.pager.MarkVerified(pageID)
			}
		}

		entry := memoEntry{valueLogComplete: valueLogProjection, leafFilesRecorded: recordLeafFiles}
		switch n.Type() {
		case page.PageTypePrimaryDirectory:
			directory, err := node.DecodePrimaryDirectory(data)
			if err != nil {
				return nil, err
			}
			base, _ := directory.Base()
			baseImage, err := snap.idx.pager.Get(base.Ref.Page)
			if err != nil {
				return nil, err
			}
			if !node.VerifyPrimaryOperand(base, baseImage) {
				return nil, fmt.Errorf("maintenance primary %d base %d: %w", pageID, base.Ref.Page, node.ErrPrimaryDirectory)
			}
			entry.children = append(entry.children, base.Ref.Page)
			for i := 0; i < directory.Count(); i++ {
				component, _ := directory.Entry(i)
				if component.InlineAbsence() {
					continue
				}
				if component.Operand.Ref.Kind != page.ChildRefPage {
					return nil, node.ErrPrimaryDirectory
				}
				image, err := snap.idx.pager.Get(component.Operand.Ref.Page)
				if err != nil {
					return nil, err
				}
				result.counters.PagesVisited++
				result.counters.PhysicalBytesRead += uint64(len(image))
				if err = node.ValidatePrimaryComponent(component, image); err != nil {
					return nil, fmt.Errorf("maintenance primary %d component %d key %q: %w", pageID, component.Operand.Ref.Page, component.Key, err)
				}
				entry.children = append(entry.children, component.Operand.Ref.Page)
			}
			result.counters.PagesVisited++
			result.counters.PhysicalBytesRead += uint64(len(baseImage))
			for _, child := range entry.children {
				totals, err := walk(child, depth+1, valueLogProjection, recordLeafFiles)
				if err != nil {
					return nil, err
				}
				entry.leafTotals = mergeLeafGenerationTotals(entry.leafTotals, totals)
			}
		case page.PageTypeLeaf:
			if valueLogProjection {
				if err := scanLeafValues(n, &entry, false); err != nil {
					return nil, err
				}
			}
		case page.PageTypeInternal:
			for len(childStacks) <= depth {
				childStacks = append(childStacks, nil)
			}
			children := childStacks[depth][:0]
			leafBatchPtrs = leafBatchPtrs[:0]
			err := n.WalkInternalChildren(&children, func(ptr page.LeafLogPtr) error {
				if collectLeafFiles && ptr.FileID != 0 {
					if recordLeafFiles {
						result.leafFileIDs[ptr.FileID] = struct{}{}
					} else if opts.ExcludePrimaryLeafFileIDs && useMemo {
						entry.leafFileIDs = append(entry.leafFileIDs, ptr.FileID)
					}
				}
				if leafScan != nil {
					result.leafFrameProjections++
					var visitErr error
					entry.leafTotals, visitErr = db.scanLeafGenerationPtrTotals(leafScan, entry.leafTotals, ptr)
					if visitErr != nil {
						return visitErr
					}
				}
				if valueLogProjection {
					if uncheckedLeafBatch {
						leafBatchPtrs = append(leafBatchPtrs, ptr)
						return nil
					}
					pendingOuterLeaves = append(pendingOuterLeaves, pendingOuterLeaf{pageID: pageID, ptr: ptr})
					return nil
				}
				return nil
			})
			if err != nil {
				return nil, err
			}
			if len(leafBatchPtrs) > 0 {
				bytesNeeded := len(leafBatchPtrs) * page.PageSize
				if cap(leafBatchArena) < bytesNeeded {
					leafBatchArena = make([]byte, bytesNeeded)
				} else {
					leafBatchArena = leafBatchArena[:bytesNeeded]
				}
				if cap(leafBatchBuffers) < len(leafBatchPtrs) {
					leafBatchBuffers = make([][]byte, len(leafBatchPtrs))
				} else {
					leafBatchBuffers = leafBatchBuffers[:len(leafBatchPtrs)]
				}
				for i := range leafBatchPtrs {
					start := i * page.PageSize
					leafBatchBuffers[i] = leafBatchArena[start : start : start+page.PageSize]
				}
				leafBatchBuffers, err = snap.reader.readLeafLogPagesUncheckedBatch(leafBatchPtrs, leafBatchBuffers, &leafBatchScratch)
				if err != nil {
					return nil, err
				}
				for i, ptr := range leafBatchPtrs {
					if err := scanOuterLeafData(ptr, leafBatchBuffers[i], tree.LeafLogPageReadState{}, nil, &entry); err != nil {
						return nil, err
					}
				}
			}
			entry.children = append(entry.children, children...)
			childStacks[depth] = children[:0]
			for _, childID := range children {
				childTotals, err := walk(childID, depth+1, valueLogProjection, recordLeafFiles)
				if err != nil {
					return nil, err
				}
				entry.leafTotals = mergeLeafGenerationTotals(entry.leafTotals, childTotals)
			}
		default:
			return nil, fmt.Errorf("maintenance reachability: invalid page type %d on page %d", n.Type(), pageID)
		}
		if useMemo {
			memo[pageID] = entry
		} else {
			leafMemo[pageID] = entry.leafTotals
		}
		if collectLeafTotals && !opts.DisableLeafSubtreeCache && !verifyAlways {
			db.storeLeafGenerationSubtreeStats(pageID, entry.leafTotals)
		}
		return entry.leafTotals, nil
	}

	var projectValueLog func(uint64) error
	projectValueLog = func(pageID uint64) error {
		entry, ok := memo[pageID]
		if !ok || !entry.valueLogComplete {
			return fmt.Errorf("maintenance reachability: missing value-log projection for page %d", pageID)
		}
		for fileID, local := range entry.valueLogTallies {
			tally := segmentTallies[fileID]
			if err := addCount(fileID, local.references); err != nil {
				return err
			}
			if collectLive {
				tally.liveBytes += local.liveBytes
				tally.pointers += local.pointers
				segmentTallies[fileID] = tally
			}
			result.counters.PointerProjections += local.pointers
		}
		if collectLive {
			for fileID, starts := range entry.groupedRecords {
				lengths := groupedRecordLengths[fileID]
				for _, start := range starts {
					recordLen, ok := lengths[start]
					if !ok || recordLen == 0 {
						return fmt.Errorf("maintenance reachability: missing grouped record length for file=%d start=%d", fileID, start)
					}
					if recordLen < 0 {
						result.counters.GroupedRecordDedupeHits++
						continue
					}
					lengths[start] = -recordLen
					tally := segmentTallies[fileID]
					tally.liveBytes += recordLen
					segmentTallies[fileID] = tally
				}
			}
		}
		for _, childID := range entry.children {
			if err := projectValueLog(childID); err != nil {
				return err
			}
		}
		return nil
	}

	flushPendingOuterLeaves := func() error {
		if len(pendingOuterLeaves) == 0 {
			return nil
		}
		defer func() { pendingOuterLeaves = pendingOuterLeaves[:0] }()
		workers := runtime.GOMAXPROCS(0)
		if workers > 8 {
			workers = 8
		}
		if workers <= 1 || len(pendingOuterLeaves) < 32 {
			for _, item := range pendingOuterLeaves {
				if directValueLogProjection {
					if err := scanOuterLeaf(item.ptr, nil); err != nil {
						return err
					}
				} else {
					entry := memo[item.pageID]
					if err := scanOuterLeaf(item.ptr, &entry); err != nil {
						return err
					}
					memo[item.pageID] = entry
				}
			}
			return nil
		}
		// Partition pendingOuterLeaves across workers on (FileID, Offset) frame
		// boundaries so grouped frames stay contiguous within one worker.
		type chunkRange struct{ start, end int }
		chunks := make([]chunkRange, 0, workers)
		nItems := len(pendingOuterLeaves)
		pos := 0
		for w := 0; w < workers && pos < nItems; w++ {
			end := nItems * (w + 1) / workers
			if end <= pos {
				end = pos + 1
			}
			for end < nItems &&
				pendingOuterLeaves[end].ptr.FileID == pendingOuterLeaves[end-1].ptr.FileID &&
				pendingOuterLeaves[end].ptr.Offset == pendingOuterLeaves[end-1].ptr.Offset {
				end++
			}
			if end > nItems {
				end = nItems
			}
			chunks = append(chunks, chunkRange{start: pos, end: end})
			pos = end
		}
		type scannedPtr struct {
			pageID uint64
			ptr    page.ValuePtr
		}
		type workerResult struct {
			err               error
			outerLeafRecords  int64
			outerLeafBytes    int64
			recordsScanned    int64
			physicalBytesRead uint64
			ptrs              []scannedPtr
		}
		results := make([]workerResult, len(chunks))
		readChecksum := snap.reader.ReadChecksumEnabled()
		var wg sync.WaitGroup
		for ci, ch := range chunks {
			wg.Add(1)
			go func(idx int, r chunkRange) {
				defer wg.Done()
				var wr workerResult
				scratch := make([]byte, 0, page.PageSize)
				for j := r.start; j < r.end; j++ {
					if j&63 == 0 {
						if err := ctx.Err(); err != nil {
							wr.err = err
							results[idx] = wr
							return
						}
					}
					item := pendingOuterLeaves[j]
					var data []byte
					var lease tree.LeafLogPageViewLease
					var state tree.LeafLogPageReadState
					var ok bool
					var err error
					data, lease, ok, state, err = snap.reader.ReadLeafLogPageUnsafeViewWithState(item.ptr)
					if err != nil {
						wr.err = err
						results[idx] = wr
						return
					}
					if !ok {
						data, _, state, err = snap.reader.ReadLeafLogPageUnsafeToWithState(item.ptr, scratch[:0])
						if err != nil {
							wr.err = err
							results[idx] = wr
							return
						}
					}
					if len(data) != page.PageSize {
						if lease != nil {
							lease.ReleaseLeafLogPageView()
						}
						wr.err = fmt.Errorf("maintenance reachability: invalid outer leaf size %d for file=%d offset=%d", len(data), item.ptr.FileID, item.ptr.Offset)
						results[idx] = wr
						return
					}
					wr.physicalBytesRead += uint64(len(data))
					n := node.NewNodeView(data)
					if readChecksum && !(state.PageChecksumVerified && state.RecordChecksumVerified) {
						if !n.VerifyChecksum() {
							if lease != nil {
								lease.ReleaseLeafLogPageView()
							}
							wr.err = fmt.Errorf("maintenance reachability: checksum mismatch on outer leaf file=%d offset=%d", item.ptr.FileID, item.ptr.Offset)
							results[idx] = wr
							return
						}
						if state.RecordChecksumVerified && state.CacheEntryPresent {
							if marker, ok := lease.(tree.LeafLogPageViewChecksumMarker); ok {
								marker.MarkLeafLogPageViewChecksumVerified()
							} else {
								snap.reader.MarkLeafLogPageChecksumVerified(item.ptr)
							}
						}
					}
					if n.Type() != page.PageTypeLeaf {
						if lease != nil {
							lease.ReleaseLeafLogPageView()
						}
						wr.err = fmt.Errorf("maintenance reachability: invalid outer leaf page type %d for file=%d offset=%d", n.Type(), item.ptr.FileID, item.ptr.Offset)
						results[idx] = wr
						return
					}
					wr.outerLeafRecords++
					wr.outerLeafBytes += int64(len(data))
					count := n.Count()
					wr.recordsScanned += int64(count)
					for k := uint16(0); k < count; k++ {
						_, ptr, flags, err := n.GetLeafValueView(k)
						if err != nil {
							if lease != nil {
								lease.ReleaseLeafLogPageView()
							}
							wr.err = err
							results[idx] = wr
							return
						}
						if flags&node.FlagPointer == 0 || !page.IsValueLogFileID(ptr.FileID) {
							continue
						}
						wr.ptrs = append(wr.ptrs, scannedPtr{pageID: item.pageID, ptr: ptr})
					}
					if lease != nil {
						lease.ReleaseLeafLogPageView()
					}
					scratch = scratch[:0]
				}
				results[idx] = wr
			}(ci, ch)
		}
		wg.Wait()
		for i := range results {
			if results[i].err != nil {
				return results[i].err
			}
		}
		for i := range results {
			wr := &results[i]
			result.outerLeafRecords += wr.outerLeafRecords
			result.outerLeafBytes += wr.outerLeafBytes
			result.recordsScanned += wr.recordsScanned
			result.counters.PhysicalBytesRead += wr.physicalBytesRead
			for _, sp := range wr.ptrs {
				ptr := sp.ptr
				result.valuePointerRecords++
				result.nestedValuePointers++
				if directValueLogProjection {
					result.counters.PointerProjections++
					tally := segmentTallies[ptr.FileID]
					if err := addCount(ptr.FileID, 1); err != nil {
						return err
					}
					if collectLive {
						if page.ValuePtrIsGrouped(ptr) {
							if ptr.Offset < 4 {
								return fmt.Errorf("maintenance reachability: invalid grouped pointer offset %d", ptr.Offset)
							}
							starts := directGroupedRecordStarts[ptr.FileID]
							if starts == nil {
								starts = make(map[uint64]struct{})
								directGroupedRecordStarts[ptr.FileID] = starts
							}
							start := ptr.Offset - 4
							if _, ok := starts[start]; ok {
								result.counters.GroupedRecordDedupeHits++
								segmentTallies[ptr.FileID] = tally
								continue
							}
							starts[start] = struct{}{}
						}
						result.recordLengthLookups++
						hint := page.ValuePtrRecordLength(ptr)
						recordLen, err := db.valueLogRecordLengthForRewriteInSet(ptr, snap.state.ValueLogSet)
						if err != nil {
							return err
						}
						if hint == 0 {
							result.counters.PhysicalBytesRead += valuelog.HeaderSize
						}
						tally.liveBytes += int64(recordLen) + 4
						segmentTallies[ptr.FileID] = tally
					}
					continue
				}
				entry := memo[sp.pageID]
				if entry.valueLogTallies == nil {
					entry.valueLogTallies = make(map[uint32]valueLogSegmentTally)
				}
				tally := entry.valueLogTallies[ptr.FileID]
				tally.pointers++
				if collectRefs {
					tally.references++
				}
				if collectLive {
					if page.ValuePtrIsGrouped(ptr) {
						if ptr.Offset < 4 {
							return fmt.Errorf("maintenance reachability: invalid grouped pointer offset %d", ptr.Offset)
						}
						lengths := groupedRecordLengths[ptr.FileID]
						if lengths == nil {
							lengths = make(map[uint64]int64)
							groupedRecordLengths[ptr.FileID] = lengths
						}
						start := ptr.Offset - 4
						recordLen, ok := lengths[start]
						if !ok {
							result.recordLengthLookups++
							hint := page.ValuePtrRecordLength(ptr)
							length, err := db.valueLogRecordLengthForRewriteInSet(ptr, snap.state.ValueLogSet)
							if err != nil {
								return err
							}
							if hint == 0 {
								result.counters.PhysicalBytesRead += valuelog.HeaderSize
							}
							recordLen = int64(length) + 4
							lengths[start] = recordLen
						} else if recordLen < 0 {
							recordLen = -recordLen
						}
						if entry.groupedRecords == nil {
							entry.groupedRecords = make(map[uint32][]uint64)
						}
						entry.groupedRecords[ptr.FileID] = append(entry.groupedRecords[ptr.FileID], start)
						entry.valueLogTallies[ptr.FileID] = tally
						memo[sp.pageID] = entry
						continue
					}
					result.recordLengthLookups++
					hint := page.ValuePtrRecordLength(ptr)
					recordLen, err := db.valueLogRecordLengthForRewriteInSet(ptr, snap.state.ValueLogSet)
					if err != nil {
						return err
					}
					if hint == 0 {
						result.counters.PhysicalBytesRead += valuelog.HeaderSize
					}
					tally.liveBytes += int64(recordLen) + 4
				}
				entry.valueLogTallies[ptr.FileID] = tally
				memo[sp.pageID] = entry
			}
		}
		return nil
	}

	for i, root := range roots {
		valueLogProjection := i < valueLogRootCount
		recordLeafFiles := collectLeafFiles && (!opts.ExcludePrimaryLeafFileIDs || (root.rootID != snap.state.RootPageID && root.rootID != snap.state.SystemRootPageID))
		stats, err := walk(root.rootID, 0, valueLogProjection, recordLeafFiles)
		if err != nil {
			return result, err
		}
		if err := flushPendingOuterLeaves(); err != nil {
			return result, err
		}
		if collectLeafTotals {
			result.leafGenerationLive.Generations = mergeLeafGenerationTotals(result.leafGenerationLive.Generations, stats)
		}
		if valueLogProjection && !directValueLogProjection {
			if err := projectValueLog(root.rootID); err != nil {
				return result, err
			}
		}
	}
	for fileID, tally := range segmentTallies {

		if collectLive {
			result.valueLogLiveBytesBySegment[fileID] = tally.liveBytes
		}
	}
	result.counters.SharedScans = 1
	runMaintenanceReachabilityScanHook(result)
	return result, nil
}

var maintenanceReachabilityScanHook struct {
	mu sync.Mutex
	fn func(result maintenanceReachabilityResult)
}

func runMaintenanceReachabilityScanHook(result maintenanceReachabilityResult) {
	maintenanceReachabilityScanHook.mu.Lock()
	fn := maintenanceReachabilityScanHook.fn
	maintenanceReachabilityScanHook.mu.Unlock()
	if fn != nil {
		fn(result)
	}
}

func setMaintenanceReachabilityScanHookForTesting(fn func(result maintenanceReachabilityResult)) func() {
	maintenanceReachabilityScanHook.mu.Lock()
	prev := maintenanceReachabilityScanHook.fn
	maintenanceReachabilityScanHook.fn = fn
	maintenanceReachabilityScanHook.mu.Unlock()
	return func() {
		maintenanceReachabilityScanHook.mu.Lock()
		maintenanceReachabilityScanHook.fn = prev
		maintenanceReachabilityScanHook.mu.Unlock()
	}
}

// CollectRetainedValueLogLiveIDs returns all value-log and non-primary leaf-log
// file IDs reachable from the backend's active roots (user, system, and
// collection descriptors) plus any additional protected user/system roots
// sampled by sampleProtectedRoots after acquiring the backend snapshot.
func (db *DB) CollectRetainedValueLogLiveIDs(ctx context.Context, sampleProtectedRoots func() (protectedRootIDs, protectedSystemRootIDs []uint64)) (map[uint32]struct{}, RetainedValueLogLiveIDScanStats, error) {
	if db == nil {
		return nil, RetainedValueLogLiveIDScanStats{}, ErrClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, RetainedValueLogLiveIDScanStats{}, err
	}
	scanOnce := func() (map[uint32]struct{}, RetainedValueLogLiveIDScanStats, error) {
		snap := db.AcquireSnapshot()
		if snap == nil {
			return nil, RetainedValueLogLiveIDScanStats{}, ErrClosed
		}
		if snap.idx == nil || snap.state == nil {
			return nil, RetainedValueLogLiveIDScanStats{}, errors.Join(errors.New("missing db state"), snap.Close())
		}
		var protectedRootIDs, protectedSystemRootIDs []uint64
		if sampleProtectedRoots != nil {
			protectedRootIDs, protectedSystemRootIDs = sampleProtectedRoots()
		}
		if !db.indexOuterLeavesInValueLog && len(protectedRootIDs) == 0 && len(protectedSystemRootIDs) == 0 && db.valueLogRefTracker != nil {
			seq, generation := db.currentValueLogRefView()
			if refs, ok := db.valueLogRefTracker.referencedSetGeneration(seq, generation); ok {
				if closeErr := snap.Close(); closeErr != nil {
					return nil, RetainedValueLogLiveIDScanStats{}, closeErr
				}
				return refs, RetainedValueLogLiveIDScanStats{FromTracker: true}, nil
			}
		}
		collectors := maintenanceReachabilityLeafFileIDs
		if db.hasOrdinaryValueLogSegments(snap.state.ValueLogSet) {
			collectors |= maintenanceReachabilityValueLogRefCounts
		}
		res, err := db.maintenanceReachabilityScan(ctx, snap, maintenanceReachabilityScanOptions{
			Collectors:                collectors,
			ProtectedRootIDs:          protectedRootIDs,
			ProtectedSystemRootIDs:    protectedSystemRootIDs,
			ProjectProtectedValueLog:  true,
			ExcludePrimaryLeafFileIDs: true,
		})
		closeErr := snap.Close()
		if err != nil {
			return nil, RetainedValueLogLiveIDScanStats{}, errors.Join(err, closeErr)
		}
		if closeErr != nil {
			return nil, RetainedValueLogLiveIDScanStats{}, closeErr
		}
		live := make(map[uint32]struct{}, len(res.valueLogReferencedSegments)+len(res.leafFileIDs))
		for id := range res.valueLogReferencedSegments {
			live[id] = struct{}{}
		}
		for id := range res.leafFileIDs {
			live[page.ValueLogFileID(id)] = struct{}{}
		}
		stats := RetainedValueLogLiveIDScanStats{
			Records:             res.recordsScanned,
			ValuePointerRecords: res.valuePointerRecords,
			OuterLeafRecords:    res.outerLeafRecords,
			OuterLeafBytes:      res.outerLeafBytes,
			NestedValuePointers: res.nestedValuePointers,
		}
		return live, stats, nil
	}
	live, stats, err := scanOnce()
	if err != nil && errors.Is(err, valuelog.ErrFileNotFound) {
		if refreshErr := db.RefreshValueLogSet(); refreshErr != nil {
			return nil, RetainedValueLogLiveIDScanStats{}, refreshErr
		}
		live, stats, err = scanOnce()
	}
	if err != nil {
		return nil, RetainedValueLogLiveIDScanStats{}, err
	}
	return live, stats, nil
}

// hasOrdinaryValueLogSegments reports whether any ordinary (non-leaf)
// value-log segments exist in the captured ValueLogSet or on disk in
// value_vlog/. Fails closed (returns true) on unexpected directory read errors.
func (db *DB) hasOrdinaryValueLogSegments(set *valuelog.Set) bool {
	if db == nil {
		return true
	}
	if set != nil {
		for id, file := range set.Files {
			if file != nil && !db.isLeafLogValueFile(id, file) {
				return true
			}
		}
	} else if db.valueLogManager != nil {
		if current := db.valueLogManager.CurrentSetNoRefresh(); current != nil {
			defer db.valueLogManager.Release(current)
			for id, file := range current.Files {
				if file != nil && !db.isLeafLogValueFile(id, file) {
					return true
				}
			}
		}
	}
	if db.dir == "" {
		return false
	}
	entries, err := os.ReadDir(ValueLogDirPath(db.dir))
	if err != nil {
		return !os.IsNotExist(err)
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		if strings.HasSuffix(entry.Name(), ".log") {
			return true
		}
	}
	return false
}
