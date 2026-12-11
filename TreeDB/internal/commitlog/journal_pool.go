package commitlog

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
	"github.com/snissn/gomap/TreeDB/internal/stableio"
)

// ErrCommandJournalPoolPoisoned is returned by a multi-lane CommandJournalPool
// after an unrecoverable append/rollback/sync failure forces fail-closed
// recovery.
var ErrCommandJournalPoolPoisoned = errors.New("commitlog: command journal pool poisoned")

// ErrCommandWALMissingLSN is returned when reopening a multi-lane command WAL
// detects a non-contiguous LSN gap above the caller's InitialLSN horizon.
var ErrCommandWALMissingLSN = errors.New("commitlog: missing command WAL lsn in multi-lane recovery")

// AdaptiveLaneFanoutMinBytes is the minimum payload size (32 KiB) at which
// durable multi-lane appends fan out across lanes 0..L-1. Smaller durable
// frames coalesce on lane 0 so CaptureSyncs + Sync certifies them in a single
// fdatasync round without a second durable-prefix barrier round, while larger
// frames (>= 32 KiB) fan out across all lanes for parallel NVMe throughput.
const AdaptiveLaneFanoutMinBytes = 32 << 10

// maxPendingDeferredRotatedHandles bounds the number of unsynced rotated
// closed-segment descriptors retained by CommandJournalPool during relaxed-only
// workloads so long runs without a durable barrier never exhaust process FDs.
const maxPendingDeferredRotatedHandles = 32

// testPoolBeforeOpenActiveLane is an optional unexported test hook invoked
// between initial recovery scanning and opening each active lane writer.
var testPoolBeforeOpenActiveLane func(lane int, path string)

// CommandJournalPoolOptions configures a multi-lane CommandJournalPool backed
// by a single directory-wide JournalOwner lock and monotonic LSN allocator.
type CommandJournalPoolOptions struct {
	CommandJournalOptions
	// Lanes is the number of active command WAL lanes to open in [1, MaxCommandJournalLane+1].
	// Values <= 1 open a single lane (lane 0).
	Lanes int
	// LaneSegmentSeqs optionally overrides the starting segment sequence for
	// individual lanes (keyed by lane index). Unspecified or zero entries
	// default to the latest segment sequence on that lane (or 1 if empty).
	LaneSegmentSeqs map[int]uint64

	// OnDurableBarrierAppended is an optional callback invoked whenever the
	// multi-lane pool seals a root-neutral CommandKindDurablePrefixBarrier
	// frame on lane 0, allowing higher layers (e.g. TreeDB/db) to account for
	// the barrier LSN in AppliedCommandLSN contiguity tracking.
	OnDurableBarrierAppended func(barrierLSN uint64)

	// DurableInitialLSN optionally overrides the physically durable WAL frontier
	// when it is lower than InitialLSN (e.g., when relaxed frames were replayed
	// into memory above the last durable WAL marker). When HasDurableInitialLSN
	// is true and DurableInitialLSN < InitialLSN, frames in
	// (DurableInitialLSN, observedMaxLSN] remain tracked as unsynced until
	// explicitly synced.
	DurableInitialLSN    uint64
	HasDurableInitialLSN bool

	// AllowCoveredActiveTerminalTails permits target active lane segments whose
	// highest complete frame is already covered by InitialLSN to carry a
	// recognizable covered terminal tail. Stream segments are truncated and
	// synced in place on the scanned descriptor; fixed-WAL containers are
	// atomically repaired via TruncateLogicalFile (failing closed on platforms
	// without atomic namespace persistence such as Windows).
	AllowCoveredActiveTerminalTails bool
}

type poolLSNState uint8

const (
	poolLSNStateRelaxed poolLSNState = iota + 1
	poolLSNStateSynced
)

type poolLSNEntry struct {
	lane        int
	state       poolLSNState
	durable     bool   // True when this frame was emitted with CommandDurabilityDurable (payload or barrier).
	segmentPath string // Non-empty for recovered closed/unconfigured segments synced via retained handle.
}

type retainedClosedSegment struct {
	mu          sync.Mutex
	path        string
	file        *os.File
	pendingMmap *fixedWALPendingMmapSync
	synced      bool
}

func (r *retainedClosedSegment) syncAndClose() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.synced {
		return nil
	}
	if r.file == nil {
		return errors.New("commitlog: retained closed segment handle already closed")
	}
	var mmapErr error
	if r.pendingMmap != nil {
		mmapErr = r.pendingMmap.wait()
	}
	var syncErr error
	if mmapErr == nil {
		syncErr = stableio.SyncFile(r.file)
	}
	closeErr := r.file.Close()
	r.file = nil
	if mmapErr != nil || syncErr != nil {
		return errors.Join(mmapErr, syncErr, closeErr)
	}
	if closeErr != nil {
		return closeErr
	}
	if err := syncDir(r.path); err != nil {
		return err
	}
	r.synced = true
	return nil
}

func (r *retainedClosedSegment) closeOnly() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.file == nil {
		return nil
	}
	err := r.file.Close()
	r.file = nil
	return err
}

// CommandJournalPool manages 1..N per-lane CommandJournal writers sharing one
// JournalOwner (single directory lockfile + single monotonic LSN allocator)
// while enforcing a strict contiguous durable frontier across lanes.
//
// In multi-lane mode (N > 1), payload frames are appended in parallel across
// lanes with CommandDurabilityRelaxed + atomic lane fsync, and durable callers
// seal the contiguous synced prefix with a coalesced CommandKindDurablePrefixBarrier
// frame on lane 0. That guarantees a crash at any point during concurrent
// multi-lane appends never leaves a durable frame above a missing lower LSN.
type CommandJournalPool struct {
	owner        *JournalOwner // Immutable after open; closed once in Close().
	walDir       string
	stableParent *os.File
	lanes        []*CommandJournal
	nextLane     atomic.Uint64

	closedHandles       map[string]*retainedClosedSegment
	pendingRotatedPaths []string
	pendingRotatedCount atomic.Int64

	frontierMu        sync.Mutex
	frontierCond      *sync.Cond
	durableFrontier   uint64
	syncedDurableLSN  uint64 // Highest durable-class LSN whose own lane/barrier fsync has completed.
	sealedFrontier    uint64 // Highest contiguous LSN sealed by a synced durable barrier (or synced durable frame).
	lsnStates         map[uint64]poolLSNEntry
	unsyncedNonLane0  int
	unsyncedRelaxed   int
	unsyncedRotated   int
	maxAppendedLSN    uint64
	emittedDurableLSN atomic.Uint64 // Highest LSN emitted with CommandDurabilityDurable (payload or barrier).
	poisoned          atomic.Bool
	poisonErr         error

	barrierMu              sync.Mutex
	appendRW               sync.RWMutex // RLock for parallel payload appends; Lock briefly only while sealing a durable-prefix barrier.
	siblingAppendsInFlight atomic.Int64 // Active multi-lane RLock appends on sibling lanes 1..L-1.

	onFileSyncOnce           sync.Once
	rotateCbMu               sync.Mutex
	onDurableBarrierAppended func(uint64)

	closeMu   sync.Mutex
	closeCond *sync.Cond
	closing   bool
	closed    bool
	closeErr  error
}

// OpenCommandJournalPool opens a multi-lane CommandJournalPool for walDir.
// Exactly one JournalOwner lock is acquired for the directory, all existing
// command segments across all lanes are scanned read-only to validate global
// LSN contiguity, uniqueness, and tail integrity, and N lane writers are opened
// sharing that owner.
func OpenCommandJournalPool(walDir string, opts CommandJournalPoolOptions) (*CommandJournalPool, error) {
	return openCommandJournalPool(walDir, opts, true)
}

func openCommandJournalPool(walDir string, opts CommandJournalPoolOptions, productionMediumPolicy bool) (*CommandJournalPool, error) {
	if walDir == "" {
		return nil, errors.New("commitlog: command journal dir required")
	}
	laneCount := opts.Lanes
	if laneCount <= 1 {
		laneCount = 1
	}
	if laneCount > MaxCommandJournalLane+1 {
		return nil, fmt.Errorf("commitlog: invalid command journal lane count %d", laneCount)
	}
	if _, err := fixedWALPhysicalBudget(opts.SegmentTargetBytes); err != nil {
		return nil, err
	}

	owner, err := AcquireJournalOwnerWithOptions(walDir, JournalOwnerOptions{InitialLSN: opts.InitialLSN})
	if err != nil {
		return nil, err
	}
	var stableParent *os.File
	var closedHandles map[string]*retainedClosedSegment
	failOpen := func(openErr error, opened []*CommandJournal) (*CommandJournalPool, error) {
		var cleanupErrs []error
		for _, j := range opened {
			if j != nil {
				if cErr := j.Close(); cErr != nil {
					cleanupErrs = append(cleanupErrs, cErr)
				}
			}
		}
		for _, h := range closedHandles {
			if cErr := h.closeOnly(); cErr != nil {
				cleanupErrs = append(cleanupErrs, cErr)
			}
		}
		if stableParent != nil {
			if cErr := stableParent.Close(); cErr != nil {
				cleanupErrs = append(cleanupErrs, cErr)
			}
		}
		if cErr := owner.Close(); cErr != nil {
			cleanupErrs = append(cleanupErrs, cErr)
		}
		return nil, errors.Join(append([]error{openErr}, cleanupErrs...)...)
	}

	if err := cleanupFixedWALAheadOrphans(walDir, MaxCommandJournalLane+1); err != nil {
		return failOpen(fmt.Errorf("commitlog: clean private WAL ahead reserves: %w", err), nil)
	}

	stableParent, err = rootpublication.OpenStableParent(walDir)
	if err != nil {
		return failOpen(fmt.Errorf("commitlog: open stable WAL parent: %w", err), nil)
	}

	// Resolve target segment sequences and active paths for every configured lane.
	laneSeqs := make([]uint64, laneCount)
	activePaths := make(map[string]int, laneCount)
	for lane := 0; lane < laneCount; lane++ {
		latestSeq, err := commandJournalLatestSegmentSeq(walDir, lane)
		if err != nil {
			return failOpen(err, nil)
		}
		seq := uint64(0)
		if opts.LaneSegmentSeqs != nil {
			seq = opts.LaneSegmentSeqs[lane]
		}
		if seq == 0 {
			seq = latestSeq
		} else if seq < latestSeq {
			return failOpen(fmt.Errorf("%w: lane %d segment %d is behind latest segment %d", ErrCommandWALStaleSegment, lane, seq, latestSeq), nil)
		}
		laneSeqs[lane] = seq
		path := filepath.Join(walDir, CommandSegmentName(lane, seq))
		activePaths[path] = lane
	}

	durableStart := opts.InitialLSN
	if opts.HasDurableInitialLSN && opts.DurableInitialLSN < durableStart {
		durableStart = opts.DurableInitialLSN
	}

	scan, err := commandJournalPoolInitialScan(walDir, stableParent, activePaths, laneCount, durableStart, opts.AllowCoveredActiveTerminalTails, opts.CommandJournalOptions)
	if err != nil {
		return failOpen(err, nil)
	}
	closedHandles = scan.closedHandles

	seedLSN := opts.InitialLSN
	if scan.observedMaxLSN > seedLSN {
		seedLSN = scan.observedMaxLSN
	}
	if err := owner.seedInitialLSN(seedLSN); err != nil {
		return failOpen(err, nil)
	}

	// Only durableStart is guaranteed durably synced on disk; any recovered
	// frames in (durableStart, observedMaxLSN] remain tracked as unsynced until
	// explicitly fsynced via their retained handles or active lanes.
	pool := &CommandJournalPool{
		owner:                    owner,
		walDir:                   walDir,
		stableParent:             stableParent,
		lanes:                    make([]*CommandJournal, laneCount),
		closedHandles:            closedHandles,
		durableFrontier:          durableStart,
		syncedDurableLSN:         durableStart,
		sealedFrontier:           durableStart,
		lsnStates:                make(map[uint64]poolLSNEntry, len(scan.unsyncedSuffix)),
		maxAppendedLSN:           seedLSN,
		onDurableBarrierAppended: opts.OnDurableBarrierAppended,
	}
	for lsn, ref := range scan.unsyncedSuffix {
		if lsn > durableStart {
			pool.setLSNStateLocked(lsn, poolLSNEntry{
				lane:        ref.lane,
				state:       poolLSNStateRelaxed,
				segmentPath: ref.closedPath,
			})
		}
	}
	for lsn := range scan.skippedCovered {
		if lsn > durableStart {
			pool.setLSNStateLocked(lsn, poolLSNEntry{
				lane:  -1,
				state: poolLSNStateSynced,
			})
		}
	}
	pool.frontierCond = sync.NewCond(&pool.frontierMu)
	pool.closeCond = sync.NewCond(&pool.closeMu)
	pool.emittedDurableLSN.Store(durableStart)
	pool.advanceFrontierLocked()

	userOnError := opts.OnFileSyncError
	userOnRotated := opts.OnSegmentRotated
	for lane := 0; lane < laneCount; lane++ {
		laneOpts := opts.CommandJournalOptions
		laneOpts.Lane = lane
		laneOpts.SegmentSeq = laneSeqs[lane]
		laneOpts.InitialLSN = seedLSN
		laneOpts.OnFileSyncError = func() {
			pool.markPoisoned(ErrCommandJournalPoolPoisoned)
			if userOnError != nil {
				pool.onFileSyncOnce.Do(userOnError)
			}
		}
		if userOnRotated != nil {
			laneOpts.OnSegmentRotated = func(closedBytes int64) {
				pool.rotateCbMu.Lock()
				userOnRotated(closedBytes)
				pool.rotateCbMu.Unlock()
			}
		}
		if testPoolBeforeOpenActiveLane != nil {
			testPoolBeforeOpenActiveLane(lane, filepath.Join(walDir, CommandSegmentName(lane, laneSeqs[lane])))
		}
		if scannedID, hadExisting := scan.activeIdentityByLane[lane]; hadExisting {
			segName := CommandSegmentName(lane, laneSeqs[lane])
			checkFile, checkErr := rootpublication.OpenStableChildFile(stableParent, segName, os.O_RDONLY, 0)
			if checkErr != nil {
				return failOpen(fmt.Errorf("commitlog: verify active lane %d segment before writer open: %w", lane, checkErr), pool.lanes[:lane])
			}
			curID, idErr := rootpublication.StableIdentityFromFile(checkFile)
			_ = checkFile.Close()
			if idErr != nil {
				return failOpen(fmt.Errorf("commitlog: stat active lane %d segment before writer open: %w", lane, idErr), pool.lanes[:lane])
			}
			if !rootpublication.SamePhysicalIdentity(scannedID, curID) {
				return failOpen(fmt.Errorf("commitlog: active lane %d segment identity changed between recovery scan and writer open", lane), pool.lanes[:lane])
			}
		}
		j, err := openCommandJournalWithOwner(walDir, owner, true, scan.activeMaxByLane[lane], laneOpts, productionMediumPolicy)
		if err != nil {
			return failOpen(err, pool.lanes[:lane])
		}
		pool.lanes[lane] = j
		laneIdx := lane
		j.canDeferSharedRotation = func() bool {
			return pool.pendingRotatedCount.Load() < maxPendingDeferredRotatedHandles*2
		}
		j.onDeferredSharedRotation = func(closedPath string, file *os.File, pendingMmap *fixedWALPendingMmapSync) error {
			return pool.recordDeferredRotation(laneIdx, closedPath, file, pendingMmap)
		}
		if scannedID, hadExisting := scan.activeIdentityByLane[lane]; hadExisting {
			snap, snapErr := j.CaptureCleanupSnapshot()
			if snapErr != nil {
				return failOpen(fmt.Errorf("commitlog: verify opened active lane %d identity: %w", lane, snapErr), pool.lanes[:lane+1])
			}
			// On Unix, opening a zero-byte stream segment promotes it in place
			// to a fresh fixed-WAL container via atomic rename; an already-fixed
			// container (including one repaired to logical size 0) must still
			// match the exact scanned/repaired physical inode.
			promotedEmptyFixed := scan.activeZeroByteStreamByLane[lane] && snap.FixedContainer && snap.ActiveBytes == 0
			if !promotedEmptyFixed && !rootpublication.SamePhysicalIdentity(scannedID, snap.ActiveIdentity) {
				return failOpen(fmt.Errorf("commitlog: active lane %d segment identity changed between recovery scan and writer open", lane), pool.lanes[:lane+1])
			}
		}
	}
	return pool, nil
}

type poolSuffixLSNRef struct {
	lane       int
	closedPath string
}

type poolInitialScanResult struct {
	observedMaxLSN             uint64
	activeMaxByLane            map[int]uint64
	activeIdentityByLane       map[int]rootpublication.StableIdentity
	activeZeroByteStreamByLane map[int]bool
	unsyncedSuffix             map[uint64]poolSuffixLSNRef
	skippedCovered             map[uint64]struct{}
	closedHandles              map[string]*retainedClosedSegment
}

// scanCommandSegmentV2FromFile scans a command segment strictly from the
// already-opened file handle using ReadCommandFrameV2 so classification,
// logical size, and subsequent fsync refer to the exact same physical inode
// and match production V2 recovery format rules (rejecting V1 and outer-compressed
// stream frames).
func scanCommandSegmentV2FromFile(f *os.File, opts Options, onLSN func(uint64) error) (maxLSN uint64, typed bool, completeEnd int64, logicalSize int64, tailLSN uint64, isFixed bool, err error) {
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return 0, false, 0, 0, 0, false, err
	}
	info, err := f.Stat()
	if err != nil {
		return 0, false, 0, 0, 0, false, err
	}
	r, err := NewReaderFromFileWithOptions(f, opts)
	if err != nil {
		return 0, false, 0, 0, 0, false, err
	}
	defer r.Close()

	logicalSize = info.Size()
	if fixedSize, ok := r.FixedLogicalSize(); ok {
		logicalSize = fixedSize
		isFixed = true
	}
	if logicalSize == 0 {
		return 0, false, 0, 0, 0, isFixed, nil
	}

	var lastLSN uint64
	for {
		start, seekErr := r.Offset()
		if seekErr != nil {
			return 0, typed, completeEnd, logicalSize, 0, isFixed, seekErr
		}
		env, err := r.ReadCommandFrameV2()
		if err != nil {
			var partial *CommandWALIncompleteFrame
			if errors.As(err, &partial) {
				if isFixed && partial.EndOffset != logicalSize {
					return 0, typed, completeEnd, logicalSize, 0, isFixed, fmt.Errorf("%w: non-terminal incomplete fixed WAL extent", ErrCorrupt)
				}
				validEnd := start
				if logicalSize > 0 && validEnd >= logicalSize {
					validEnd = logicalSize - 1
				}
				return maxLSN, typed, validEnd, logicalSize, partial.Envelope.LSN, isFixed, nil
			}
			if errors.Is(err, ErrCommandWALTerminalTail) || errors.Is(err, io.ErrUnexpectedEOF) {
				validEnd := start
				if logicalSize > 0 && validEnd >= logicalSize {
					validEnd = logicalSize - 1
				}
				tailEnv, _, tailErr := inspectCommandFrameV2TerminalTailFromFile(f, start)
				if tailErr != nil {
					return maxLSN, typed, validEnd, logicalSize, 0, isFixed, nil
				}
				return maxLSN, typed, validEnd, logicalSize, tailEnv.LSN, isFixed, nil
			}
			if errors.Is(err, io.EOF) {
				return maxLSN, typed, start, logicalSize, 0, isFixed, nil
			}
			if errors.Is(err, ErrCommandWALLegacyPayload) && !typed {
				return 0, false, completeEnd, logicalSize, 0, isFixed, err
			}
			return 0, typed, completeEnd, logicalSize, 0, isFixed, err
		}
		if lastLSN != 0 && env.LSN <= lastLSN {
			return 0, true, completeEnd, logicalSize, 0, isFixed, ErrCommandWALDuplicateLSN
		}
		lastLSN = env.LSN
		typed = true
		if onLSN != nil {
			if err := onLSN(env.LSN); err != nil {
				return 0, typed, completeEnd, logicalSize, 0, isFixed, err
			}
		}
		if env.LSN > maxLSN {
			maxLSN = env.LSN
		}
		completeEnd, err = r.Offset()
		if err != nil {
			return 0, typed, completeEnd, logicalSize, 0, isFixed, err
		}
	}
}

type poolDiscoveredSegment struct {
	name   string
	path   string
	lane   int
	seq    uint64
	active bool
}

// listPoolCommandSegmentNames enumerates command WAL segment filenames in walDir
// without opening or sizing any file by pathname; all classification and sizing
// happens exclusively on stable-parent-opened descriptors.
func listPoolCommandSegmentNames(walDir string) ([]poolDiscoveredSegment, error) {
	entries, err := os.ReadDir(walDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	segments := make([]poolDiscoveredSegment, 0, len(entries))
	activeSeqByLane := make(map[int]uint64)
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		entryLane, seq, ok := parseCommandSegmentName(entry.Name())
		if !ok {
			continue
		}
		segments = append(segments, poolDiscoveredSegment{
			name: entry.Name(),
			path: filepath.Join(walDir, entry.Name()),
			lane: entryLane,
			seq:  seq,
		})
		if seq > activeSeqByLane[entryLane] {
			activeSeqByLane[entryLane] = seq
		}
	}
	for i := range segments {
		seg := &segments[i]
		seg.active = seg.seq == activeSeqByLane[seg.lane]
	}
	sort.Slice(segments, func(i, j int) bool {
		if segments[i].lane != segments[j].lane {
			return segments[i].lane < segments[j].lane
		}
		return segments[i].seq < segments[j].seq
	})
	return segments, nil
}

// commandJournalPoolInitialScan scans all command segments read-only across all
// lanes via stable parent-bound handles using strict V2 frame decoding, validates
// global duplicate-LSN uniqueness and contiguous LSN completeness above InitialLSN,
// rejects untyped legacy payloads on any active lane, fails closed on any
// incomplete/unclassifiable tail without mutating disk, records scanned active
// physical identities for writer open verification, and retains the exact
// scanned O_RDWR handles for closed/unconfigured suffix segments.
func commandJournalPoolInitialScan(
	walDir string,
	stableParent *os.File,
	activePaths map[string]int,
	laneCount int,
	durableStart uint64,
	allowCoveredActiveTerminalTails bool,
	opts CommandJournalOptions,
) (poolInitialScanResult, error) {
	res := poolInitialScanResult{
		observedMaxLSN:             opts.InitialLSN,
		activeMaxByLane:            make(map[int]uint64, len(activePaths)),
		activeIdentityByLane:       make(map[int]rootpublication.StableIdentity, len(activePaths)),
		activeZeroByteStreamByLane: make(map[int]bool, len(activePaths)),
		unsyncedSuffix:             make(map[uint64]poolSuffixLSNRef),
		skippedCovered:             make(map[uint64]struct{}),
		closedHandles:              make(map[string]*retainedClosedSegment),
	}
	type pendingTailRepair struct {
		segName        string
		targetLane     int
		isTargetActive bool
		closedPath     string
		segFile        *os.File
		completeEnd    int64
		isFixed        bool
	}
	var pendingRepairs []pendingTailRepair
	cleanupHandles := func() {
		for i := range pendingRepairs {
			if pendingRepairs[i].segFile != nil {
				if h, retained := res.closedHandles[pendingRepairs[i].closedPath]; retained && h.file == pendingRepairs[i].segFile {
					pendingRepairs[i].segFile = nil
					continue
				}
				_ = pendingRepairs[i].segFile.Close()
				pendingRepairs[i].segFile = nil
			}
		}
		pendingRepairs = nil
		for _, h := range res.closedHandles {
			_ = h.closeOnly()
		}
		res.closedHandles = nil
	}
	segments, err := listPoolCommandSegmentNames(walDir)
	if err != nil {
		return res, err
	}
	seenLSNs := make(map[uint64]poolSuffixLSNRef)
	seenTailLSNs := make(map[uint64]struct{})
	for _, seg := range segments {
		targetLane, isTargetActive := activePaths[seg.path]
		configuredLane := seg.lane < laneCount
		isActive := isTargetActive || (!configuredLane && seg.active)
		closedPath := ""
		if !isTargetActive {
			closedPath = seg.path
		}
		// Always open the exact child via stableParent so scanning, logical size,
		// active identity verification, and retained durability sync operate on
		// the exact same physical inode with zero pathname-open TOCTOU.
		openFlags := os.O_RDONLY
		if closedPath != "" || (allowCoveredActiveTerminalTails && isTargetActive) {
			openFlags = os.O_RDWR
		}
		segFile, openErr := rootpublication.OpenStableChildFile(stableParent, seg.name, openFlags, 0)
		if openErr != nil {
			cleanupHandles()
			return res, fmt.Errorf("commitlog: open recovered command segment %s: %w", seg.name, openErr)
		}
		if linkErr := rootpublication.ValidateStableChildLink(stableParent, segFile, seg.name); linkErr != nil {
			_ = segFile.Close()
			cleanupHandles()
			return res, fmt.Errorf("commitlog: validate recovered command segment %s: %w", seg.name, linkErr)
		}
		if isTargetActive {
			scannedID, idErr := rootpublication.StableIdentityFromFile(segFile)
			if idErr != nil {
				_ = segFile.Close()
				cleanupHandles()
				return res, fmt.Errorf("commitlog: stat recovered active command segment %s: %w", seg.name, idErr)
			}
			res.activeIdentityByLane[targetLane] = scannedID
		}
		hasSuffixLSN := false
		maxLSN, typed, completeEnd, logicalSize, tailLSN, isFixed, err := scanCommandSegmentV2FromFile(segFile, Options{
			MaxSegmentSize: opts.MaxSegmentSize,
			Cipher:         opts.Cipher,
			LaneID:         uint32(seg.lane),
			SegmentID:      uint32(seg.seq),
		}, func(lsn uint64) error {
			if _, exists := seenLSNs[lsn]; exists {
				return ErrCommandWALDuplicateLSN
			}
			if _, exists := seenTailLSNs[lsn]; exists {
				return fmt.Errorf("%w: %w: duplicate lsn=%d", ErrCorrupt, ErrCommandWALDuplicateLSN, lsn)
			}
			lane := seg.lane
			if !configuredLane {
				lane = -1
			}
			seenLSNs[lsn] = poolSuffixLSNRef{lane: lane, closedPath: closedPath}
			if lsn > durableStart {
				hasSuffixLSN = true
			}
			return nil
		})
		if err != nil {
			_ = segFile.Close()
			if errors.Is(err, ErrCommandWALLegacyPayload) && !typed {
				if isActive {
					cleanupHandles()
					return res, fmt.Errorf("commitlog: scan command journal segment %s: %w", seg.name, ErrCommandWALLegacyPayload)
				}
				continue
			}
			cleanupHandles()
			return res, fmt.Errorf("commitlog: scan command journal segment %s: %w", seg.name, err)
		}
		deferredRepair := false
		if completeEnd < logicalSize {
			coveredActiveTail := allowCoveredActiveTerminalTails && isActive &&
				(!typed || maxLSN <= opts.InitialLSN) && tailLSN != 0 && tailLSN <= opts.InitialLSN
			if !coveredActiveTail {
				_ = segFile.Close()
				cleanupHandles()
				return res, fmt.Errorf("commitlog: incomplete command journal segment %s: valid=%d size=%d", seg.name, completeEnd, logicalSize)
			}
			// Reject any cross-lane duplicate LSN (whether against an already
			// scanned complete frame or another lane's torn tail) BEFORE
			// scheduling or publishing any tail repair.
			if _, exists := seenLSNs[tailLSN]; exists {
				_ = segFile.Close()
				cleanupHandles()
				return res, fmt.Errorf("%w: %w: duplicate lsn=%d in terminal tail %s", ErrCorrupt, ErrCommandWALDuplicateLSN, tailLSN, seg.name)
			}
			if _, exists := seenTailLSNs[tailLSN]; exists {
				_ = segFile.Close()
				cleanupHandles()
				return res, fmt.Errorf("%w: %w: duplicate lsn=%d in terminal tail %s", ErrCorrupt, ErrCommandWALDuplicateLSN, tailLSN, seg.name)
			}
			seenTailLSNs[tailLSN] = struct{}{}
			pendingRepairs = append(pendingRepairs, pendingTailRepair{
				segName:        seg.name,
				targetLane:     targetLane,
				isTargetActive: isTargetActive,
				closedPath:     closedPath,
				segFile:        segFile,
				completeEnd:    completeEnd,
				isFixed:        isFixed,
			})
			deferredRepair = true
			logicalSize = completeEnd
		}
		if closedPath != "" && hasSuffixLSN {
			res.closedHandles[closedPath] = &retainedClosedSegment{path: closedPath, file: segFile}
		} else if !deferredRepair {
			_ = segFile.Close()
		}
		if typed && maxLSN > res.observedMaxLSN {
			res.observedMaxLSN = maxLSN
		}
		if isTargetActive {
			res.activeZeroByteStreamByLane[targetLane] = !isFixed && logicalSize == 0
			if typed && maxLSN > res.activeMaxByLane[targetLane] {
				res.activeMaxByLane[targetLane] = maxLSN
			}
		}
	}
	// Globally validate that every LSN in (InitialLSN, observedMaxLSN] is present
	// with zero holes so a non-tail failure or missing lane fails closed, and
	// track every recovered LSN in (durableStart, observedMaxLSN] as unsynced.
	for lsn := durableStart + 1; lsn <= res.observedMaxLSN; lsn++ {
		ref, ok := seenLSNs[lsn]
		if !ok {
			if lsn > opts.InitialLSN {
				cleanupHandles()
				return res, fmt.Errorf("%w: missing lsn=%d (initial=%d max=%d)", ErrCommandWALMissingLSN, lsn, opts.InitialLSN, res.observedMaxLSN)
			}
			// LSNs <= InitialLSN may already have been reclaimed by an earlier
			// durable root cleanup; record them as already covered so frontier
			// advancement does not stall waiting for a reclaimed LSN.
			res.skippedCovered[lsn] = struct{}{}
			if lsn == ^uint64(0) {
				break
			}
			continue
		}
		res.unsyncedSuffix[lsn] = ref
		if lsn == ^uint64(0) {
			break
		}
	}
	// Publish deferred covered active terminal tail repairs ONLY after all lanes
	// have been scanned and global LSN uniqueness + contiguity are verified.
	for i := range pendingRepairs {
		rep := &pendingRepairs[i]
		if rep.isFixed {
			// Fixed-WAL containers cannot be truncated in place; atomically
			// publish a fully synced replacement retaining complete extents
			// and a zeroed reserve. Fails closed on platforms where atomic
			// fixed-WAL publication is unsupported (e.g. Windows).
			if truncErr := TruncateLogicalFile(&rep.segFile, rep.completeEnd); truncErr != nil {
				cleanupHandles()
				return res, fmt.Errorf("commitlog: repair covered fixed command journal tail %s: %w", rep.segName, truncErr)
			}
			if rep.isTargetActive {
				repairedID, idErr := rootpublication.StableIdentityFromFile(rep.segFile)
				if idErr != nil {
					cleanupHandles()
					return res, fmt.Errorf("commitlog: stat repaired active command segment %s: %w", rep.segName, idErr)
				}
				res.activeIdentityByLane[rep.targetLane] = repairedID
			}
		} else {
			// Truncate and sync the covered stream terminal tail directly on the
			// scanned descriptor so the reopened stream writer never appends
			// after torn tail bytes.
			if truncErr := rep.segFile.Truncate(rep.completeEnd); truncErr != nil {
				cleanupHandles()
				return res, fmt.Errorf("commitlog: truncate covered command journal tail %s: %w", rep.segName, truncErr)
			}
			if syncErr := rep.segFile.Sync(); syncErr != nil {
				cleanupHandles()
				return res, fmt.Errorf("commitlog: sync truncated command journal tail %s: %w", rep.segName, syncErr)
			}
		}
		if rep.closedPath != "" {
			if retained, ok := res.closedHandles[rep.closedPath]; ok {
				retained.file = rep.segFile
				rep.segFile = nil
				continue
			}
		}
		_ = rep.segFile.Close()
		rep.segFile = nil
	}
	return res, nil
}

// LaneCount returns the number of open command WAL lanes.
func (p *CommandJournalPool) LaneCount() int {
	if p == nil {
		return 0
	}
	return len(p.lanes)
}

// SelectLaneIndex returns a lane index selected by caller-supplied affinity hint.
func (p *CommandJournalPool) SelectLaneIndex(hint uint64) int {
	if p == nil || len(p.lanes) <= 1 {
		return 0
	}
	return int(hint % uint64(len(p.lanes)))
}

// NextLaneIndex selects the next lane index round-robin for load-balanced appends.
func (p *CommandJournalPool) NextLaneIndex() int {
	if p == nil || len(p.lanes) <= 1 {
		return 0
	}
	return int((p.nextLane.Add(1) - 1) % uint64(len(p.lanes)))
}

// NextLaneIndexForAppend selects the target lane for a command append.
// Small durable frames (< AdaptiveLaneFanoutMinBytes) coalesce on lane 0 so
// contiguous lane-0 durable prefixes certify in a single fdatasync round with
// zero barrier frames, while relaxed frames and large durable frames
// (>= AdaptiveLaneFanoutMinBytes) fan out round-robin across all lanes.
func (p *CommandJournalPool) NextLaneIndexForAppend(payloadBytes int, durable bool) int {
	if p == nil || len(p.lanes) <= 1 {
		return 0
	}
	if durable && payloadBytes < AdaptiveLaneFanoutMinBytes {
		return 0
	}
	return p.NextLaneIndex()
}

// LanePath returns the current active segment path for laneIdx safely under lane lock.
func (p *CommandJournalPool) LanePath(laneIdx int) string {
	if p == nil || laneIdx < 0 || laneIdx >= len(p.lanes) {
		return ""
	}
	return p.lanes[laneIdx].ActivePath()
}

// NextLSN returns the next LSN that will be assigned by the shared JournalOwner.
func (p *CommandJournalPool) NextLSN() uint64 {
	if p == nil || p.owner == nil {
		return 0
	}
	p.owner.mu.Lock()
	defer p.owner.mu.Unlock()
	if p.owner.lock == nil || p.owner.exhausted {
		return 0
	}
	return p.owner.nextLSN
}

// AppendedLSN returns the highest LSN reserved/appended across all lanes in
// the pool directly from the shared JournalOwner so unwind handlers observe an
// assigned LSN even if an afterAppend hook panics.
func (p *CommandJournalPool) AppendedLSN() uint64 {
	if p == nil || p.owner == nil {
		return 0
	}
	p.owner.mu.Lock()
	defer p.owner.mu.Unlock()
	if p.owner.exhausted {
		return ^uint64(0)
	}
	if p.owner.nextLSN == 0 {
		return 0
	}
	return p.owner.nextLSN - 1
}

// DurableFrontier returns the highest contiguous LSN such that every LSN <=
// DurableFrontier has been durably synced to disk across all lanes.
func (p *CommandJournalPool) DurableFrontier() uint64 {
	if p == nil {
		return 0
	}
	p.frontierMu.Lock()
	v := p.durableFrontier
	p.frontierMu.Unlock()
	return v
}

// EmittedDurableLSN returns the highest LSN emitted with CommandDurabilityDurable
// across any lane in the pool (including direct durable frames and barriers).
func (p *CommandJournalPool) EmittedDurableLSN() uint64 {
	if p == nil {
		return 0
	}
	return p.emittedDurableLSN.Load()
}

func (p *CommandJournalPool) storeMaxEmittedDurableLSN(lsn uint64) {
	if p == nil || lsn == 0 {
		return
	}
	for {
		cur := p.emittedDurableLSN.Load()
		if lsn <= cur {
			return
		}
		if p.emittedDurableLSN.CompareAndSwap(cur, lsn) {
			return
		}
	}
}

func (p *CommandJournalPool) markPoisoned(cause error) {
	if p == nil {
		return
	}
	p.frontierMu.Lock()
	if !p.poisoned.Load() {
		if cause == nil {
			p.poisonErr = ErrCommandJournalPoolPoisoned
		} else if errors.Is(cause, ErrCommandJournalPoolPoisoned) {
			p.poisonErr = cause
		} else {
			p.poisonErr = errors.Join(ErrCommandJournalPoolPoisoned, cause)
		}
		p.poisoned.Store(true)
	}
	p.frontierCond.Broadcast()
	p.frontierMu.Unlock()
}

func (p *CommandJournalPool) poisonedError() error {
	if p == nil || !p.poisoned.Load() {
		return nil
	}
	p.frontierMu.Lock()
	err := p.poisonErr
	p.frontierMu.Unlock()
	if err == nil {
		return ErrCommandJournalPoolPoisoned
	}
	return err
}

func (p *CommandJournalPool) adjustLSNStateCountersLocked(entry poolLSNEntry, delta int) {
	if entry.state == poolLSNStateSynced {
		return
	}
	if entry.lane != 0 {
		p.unsyncedNonLane0 += delta
	}
	if !entry.durable {
		p.unsyncedRelaxed += delta
	}
	if entry.segmentPath != "" {
		p.unsyncedRotated += delta
	}
}

func (p *CommandJournalPool) setLSNStateLocked(lsn uint64, entry poolLSNEntry) {
	if prev, ok := p.lsnStates[lsn]; ok {
		p.adjustLSNStateCountersLocked(prev, -1)
	}
	p.lsnStates[lsn] = entry
	p.adjustLSNStateCountersLocked(entry, +1)
}

func (p *CommandJournalPool) deleteLSNStateLocked(lsn uint64) {
	if prev, ok := p.lsnStates[lsn]; ok {
		p.adjustLSNStateCountersLocked(prev, -1)
		delete(p.lsnStates, lsn)
	}
}

// canEmitDurableDirectLocked reports whether emitting a CommandDurabilityDurable
// frame directly on laneIdx preserves strict V2 crash-recovery contiguity
// without an extra durable-prefix barrier.
//
// This holds in two cases:
//  1. All prior LSNs across all lanes are already durably synced on disk
//     (durableFrontier == maxAppendedLSN && len(lsnStates) == 0).
//  2. laneIdx == 0 and every unsynced LSN in (durableFrontier, maxAppendedLSN]
//     is ALSO a CommandDurabilityDurable frame residing exclusively on lane 0's
//     active segment (zero unsynced relaxed frames, zero unsynced sibling-lane
//     frames, and zero unsynced rotated/closed-segment entries). Never emitting
//     a durable-class frame behind an unsynced relaxed frame prevents a
//     fixed-WAL crash image from observing a torn durable frame above a
//     complete relaxed frame (or a reordered durable frame over a torn relaxed
//     predecessor).
//
// Caller must hold appendRW.Lock() and frontierMu.
func (p *CommandJournalPool) canEmitDurableDirectLocked(laneIdx int) bool {
	if len(p.pendingRotatedPaths) > 0 {
		return false
	}
	if p.durableFrontier == p.maxAppendedLSN && len(p.lsnStates) == 0 {
		return true
	}
	return laneIdx == 0 &&
		p.unsyncedNonLane0 == 0 &&
		p.unsyncedRelaxed == 0 &&
		p.unsyncedRotated == 0 &&
		p.maxAppendedLSN >= p.durableFrontier &&
		uint64(len(p.lsnStates)) == p.maxAppendedLSN-p.durableFrontier
}

func (p *CommandJournalPool) advanceFrontierLocked() {
	for {
		next := p.durableFrontier + 1
		if next == 0 {
			break
		}
		entry, ok := p.lsnStates[next]
		if !ok || entry.state != poolLSNStateSynced {
			break
		}
		p.deleteLSNStateLocked(next)
		p.durableFrontier = next
	}
	seal := p.durableFrontier
	if seal > p.syncedDurableLSN {
		seal = p.syncedDurableLSN
	}
	if seal > p.sealedFrontier {
		p.sealedFrontier = seal
	}
	p.frontierCond.Broadcast()
}

func (p *CommandJournalPool) recordLaneAppended(laneIdx int, lsn uint64) {
	p.recordLaneAppendedWithClass(laneIdx, lsn, false)
}

func (p *CommandJournalPool) recordLaneAppendedWithClass(laneIdx int, lsn uint64, durable bool) {
	p.frontierMu.Lock()
	if lsn > p.maxAppendedLSN {
		p.maxAppendedLSN = lsn
	}
	if lsn > p.durableFrontier {
		if cur, exists := p.lsnStates[lsn]; !exists || cur.state != poolLSNStateSynced {
			p.setLSNStateLocked(lsn, poolLSNEntry{lane: laneIdx, state: poolLSNStateRelaxed, durable: durable})
		} else if durable && !cur.durable {
			cur.durable = true
			p.setLSNStateLocked(lsn, cur)
			if lsn > p.syncedDurableLSN {
				p.syncedDurableLSN = lsn
			}
			p.advanceFrontierLocked()
		}
	}
	p.frontierCond.Broadcast()
	p.frontierMu.Unlock()
}

func (p *CommandJournalPool) markLaneActiveLSNsSynced(laneIdx int, upToLSN uint64) uint64 {
	return p.markLaneActiveLSNsSyncedWithClass(laneIdx, upToLSN, false)
}

func (p *CommandJournalPool) markLaneActiveLSNsSyncedWithClass(laneIdx int, upToLSN uint64, upToDurable bool) uint64 {
	p.frontierMu.Lock()
	for lsn, entry := range p.lsnStates {
		if entry.lane == laneIdx && entry.segmentPath == "" && lsn <= upToLSN {
			entry.state = poolLSNStateSynced
			if upToDurable && lsn == upToLSN {
				entry.durable = true
			}
			p.setLSNStateLocked(lsn, entry)
			if entry.durable && lsn > p.syncedDurableLSN {
				p.syncedDurableLSN = lsn
			}
		}
	}
	if upToLSN > p.durableFrontier {
		if cur, exists := p.lsnStates[upToLSN]; !exists || (cur.lane == laneIdx && cur.segmentPath == "") {
			durable := upToDurable || (exists && cur.durable)
			p.setLSNStateLocked(upToLSN, poolLSNEntry{lane: laneIdx, state: poolLSNStateSynced, durable: durable})
			if durable && upToLSN > p.syncedDurableLSN {
				p.syncedDurableLSN = upToLSN
			}
		}
	} else if upToDurable && upToLSN > p.syncedDurableLSN {
		p.syncedDurableLSN = upToLSN
	}
	p.advanceFrontierLocked()
	frontier := p.durableFrontier
	p.frontierMu.Unlock()
	return frontier
}

func (p *CommandJournalPool) hasPendingRotatedPaths() bool {
	return p.pendingRotatedCount.Load() > 0
}

func (p *CommandJournalPool) drainExcessDeferredRotations(limit int) error {
	if p.pendingRotatedCount.Load() < int64(limit) {
		return nil
	}
	p.frontierMu.Lock()
	if len(p.pendingRotatedPaths) < limit {
		p.frontierMu.Unlock()
		return nil
	}
	drainCount := len(p.pendingRotatedPaths) - limit/2
	if drainCount <= 0 {
		drainCount = 1
	}
	closedPaths := append([]string(nil), p.pendingRotatedPaths[:drainCount]...)
	handles := make([]*retainedClosedSegment, len(closedPaths))
	for i, cp := range closedPaths {
		handles[i] = p.closedHandles[cp]
	}
	p.frontierMu.Unlock()
	for i, cp := range closedPaths {
		handle := handles[i]
		if handle == nil {
			continue
		}
		if err := handle.syncAndClose(); err != nil {
			p.markPoisoned(err)
			return p.poisonedError()
		}
		p.markClosedSegmentSynced(cp)
	}
	return p.poisonedError()
}

func (p *CommandJournalPool) drainClosedSegmentsThrough(targetLSN uint64) error {
	for {
		p.frontierMu.Lock()
		var closedPaths []string
		var seenClosed map[string]struct{}
		for lsn, entry := range p.lsnStates {
			if entry.state != poolLSNStateRelaxed || entry.segmentPath == "" {
				continue
			}
			if targetLSN != 0 && lsn > targetLSN {
				continue
			}
			if seenClosed == nil {
				seenClosed = make(map[string]struct{})
			}
			if _, ok := seenClosed[entry.segmentPath]; !ok {
				seenClosed[entry.segmentPath] = struct{}{}
				closedPaths = append(closedPaths, entry.segmentPath)
			}
		}
		if len(closedPaths) == 0 {
			p.frontierMu.Unlock()
			return p.poisonedError()
		}
		handles := make([]*retainedClosedSegment, len(closedPaths))
		for i, cp := range closedPaths {
			handles[i] = p.closedHandles[cp]
		}
		p.frontierMu.Unlock()
		for i, cp := range closedPaths {
			handle := handles[i]
			if handle == nil {
				err := fmt.Errorf("commitlog: missing retained handle for recovered segment %s", filepath.Base(cp))
				p.markPoisoned(err)
				return p.poisonedError()
			}
			if err := handle.syncAndClose(); err != nil {
				p.markPoisoned(err)
				return p.poisonedError()
			}
			p.markClosedSegmentSynced(cp)
		}
	}
}

func (p *CommandJournalPool) recordDeferredRotation(laneIdx int, closedPath string, file *os.File, pendingMmap *fixedWALPendingMmapSync) error {
	p.frontierMu.Lock()
	defer p.frontierMu.Unlock()
	if p.poisoned.Load() {
		_ = file.Close()
		if p.poisonErr != nil {
			return p.poisonErr
		}
		return ErrCommandJournalPoolPoisoned
	}
	if p.closedHandles == nil {
		p.closedHandles = make(map[string]*retainedClosedSegment)
	}
	p.closedHandles[closedPath] = &retainedClosedSegment{
		path:        closedPath,
		file:        file,
		pendingMmap: pendingMmap,
	}
	p.pendingRotatedPaths = append(p.pendingRotatedPaths, closedPath)
	p.pendingRotatedCount.Store(int64(len(p.pendingRotatedPaths)))
	for lsn, entry := range p.lsnStates {
		if entry.state == poolLSNStateRelaxed && entry.segmentPath == "" && entry.lane == laneIdx {
			entry.segmentPath = closedPath
			p.setLSNStateLocked(lsn, entry)
		}
	}
	return nil
}

func (p *CommandJournalPool) markClosedSegmentSynced(closedPath string) {
	p.frontierMu.Lock()
	for lsn, entry := range p.lsnStates {
		if entry.segmentPath == closedPath {
			entry.state = poolLSNStateSynced
			entry.segmentPath = ""
			p.setLSNStateLocked(lsn, entry)
		}
	}
	delete(p.closedHandles, closedPath)
	for i := 0; i < len(p.pendingRotatedPaths); i++ {
		if p.pendingRotatedPaths[i] == closedPath {
			p.pendingRotatedPaths = append(p.pendingRotatedPaths[:i], p.pendingRotatedPaths[i+1:]...)
			i--
		}
	}
	p.pendingRotatedCount.Store(int64(len(p.pendingRotatedPaths)))
	p.advanceFrontierLocked()
	p.frontierMu.Unlock()
}

func defaultReleaseStableRotations(_ uint64, rotations []*CommandJournalStableRotation) error {
	for _, r := range rotations {
		if r != nil {
			r.Release()
		}
	}
	return nil
}

// AppendCommandOnLane appends env to laneIdx using the shared JournalOwner LSN
// allocator.
//
// When syncWrite is true:
//   - On a single-lane pool (LaneCount() == 1), env is appended and fsynced
//     atomically under lane 0's mutex.
//   - On a multi-lane pool (LaneCount() > 1), env is appended with
//     CommandDurabilityRelaxed and atomically fsynced on laneIdx; once all LSNs
//     <= lsn are synced across all lanes, a coalesced durable-prefix barrier
//     seals the contiguous frontier on lane 0 so a mid-flight crash can never
//     leave a durable frame above a missing lower LSN.
//
// When afterAppend is nil, any captured stable rotation tokens are released
// automatically so repeated rotations never stall a lane.
func (p *CommandJournalPool) AppendCommandOnLane(
	laneIdx int,
	env CommandEnvelope,
	opts CommandAppendOptions,
	syncWrite bool,
	beforeAppend func() error,
	afterAppend func(uint64, []*CommandJournalStableRotation) error,
) (uint64, bool, error) {
	if p == nil {
		return 0, false, errors.New("commitlog: command journal pool is closed")
	}
	if err := p.poisonedError(); err != nil {
		return 0, false, err
	}
	if laneIdx < 0 || laneIdx >= len(p.lanes) {
		laneIdx = 0
	}
	if afterAppend == nil {
		afterAppend = defaultReleaseStableRotations
	}
	multiLane := len(p.lanes) > 1
	writeEnv := env
	// CommandJournalPool strictly writes V2 command frames so production V2
	// recovery can always reopen the WAL.
	if writeEnv.Version == 0 {
		writeEnv.Version = CommandFrameVersionV2
	}
	if writeEnv.Version != CommandFrameVersionV2 {
		return 0, false, fmt.Errorf("commitlog: command journal pool requires V2 frame version (got %d)", writeEnv.Version)
	}
	if multiLane {
		// Explicit CommandKindDurablePrefixBarrier frames must remain Durable
		// and execute exclusively on lane 0 after syncing all predecessor lanes.
		if writeEnv.Kind == CommandKindDurablePrefixBarrier {
			writeEnv.DurabilityClass = CommandDurabilityDurable
			return p.appendExplicitDurableBarrier(writeEnv, opts, syncWrite, beforeAppend, afterAppend)
		}
		// Uncontended single-writer fast path (and guaranteed no-implicit-barrier
		// path when opts.RequireNoImplicitBarrier is set): sync any prior
		// unsynced predecessors first and emit this durable frame directly in a
		// single fsync without allocating an extra implicit barrier LSN.
		if syncWrite {
			for attempt := 0; opts.RequireNoImplicitBarrier || attempt < 2; attempt++ {
				if opts.RequireNoImplicitBarrier || (laneIdx == 0 && p.siblingAppendsInFlight.Load() == 0) {
					p.appendRW.Lock()
				} else if !p.appendRW.TryLock() {
					break
				}
				lsn, fixedFlushDeferred, handled, needSyncTarget, err := func() (uint64, bool, bool, uint64, error) {
					defer p.appendRW.Unlock()
					if err := p.poisonedError(); err != nil {
						return 0, false, true, 0, err
					}
					p.frontierMu.Lock()
					maxAppended := p.maxAppendedLSN
					canEmitDirect := p.canEmitDurableDirectLocked(laneIdx)
					p.frontierMu.Unlock()
					if !canEmitDirect {
						return 0, false, false, maxAppended, nil
					}
					writeEnv.DurabilityClass = CommandDurabilityDurable
					lsn, fixedFlushDeferred, err := p.lanes[laneIdx].AppendCommandObservedWithOptionsAndFlush(writeEnv, opts, true, beforeAppend, afterAppend)
					if err != nil {
						if lsn != 0 || errors.Is(err, ErrCommandWALNonTailRollback) {
							p.markPoisoned(err)
						}
						return lsn, fixedFlushDeferred, true, 0, err
					}
					p.frontierMu.Lock()
					if lsn > p.maxAppendedLSN {
						p.maxAppendedLSN = lsn
					}
					p.frontierMu.Unlock()
					p.markLaneActiveLSNsSyncedWithClass(laneIdx, lsn, true)
					p.storeMaxEmittedDurableLSN(lsn)
					if pErr := p.poisonedError(); pErr != nil {
						return lsn, fixedFlushDeferred, true, 0, pErr
					}
					return lsn, fixedFlushDeferred, true, 0, nil
				}()
				if handled {
					return lsn, fixedFlushDeferred, err
				}
				if (needSyncTarget > 0 || p.hasPendingRotatedPaths()) && (opts.RequireNoImplicitBarrier || attempt == 0) {
					if syncErr := p.ensureContiguousDurableFrontier(needSyncTarget); syncErr != nil {
						return 0, false, syncErr
					}
				}
			}
		} else if writeEnv.DurabilityClass == CommandDurabilityDurable {
			// Captured-durable fast path: when all prior LSNs are already
			// durably synced on disk (or when laneIdx == 0 and every unsynced
			// LSN resides on active lane 0), emit this payload directly with
			// CommandDurabilityDurable (unsynced) so the caller's single-lane
			// CapturedSync.Sync() certifies it in one fdatasync without needing
			// an extra CommandKindDurablePrefixBarrier round.
			acquired := false
			if laneIdx == 0 && p.siblingAppendsInFlight.Load() == 0 {
				p.appendRW.Lock()
				acquired = true
			} else {
				acquired = p.appendRW.TryLock()
			}
			if acquired {
				lsn, fixedFlushDeferred, handled, err := func() (uint64, bool, bool, error) {
					defer p.appendRW.Unlock()
					if err := p.poisonedError(); err != nil {
						return 0, false, true, err
					}
					p.frontierMu.Lock()
					canEmitDirect := p.canEmitDurableDirectLocked(laneIdx)
					p.frontierMu.Unlock()
					if !canEmitDirect {
						return 0, false, false, nil
					}
					if writeEnv.Kind == CommandKindRawKVBatch && writeEnv.Payload == nil {
						payload, encErr := EncodeRawKVBatchPayload(nil)
						if encErr != nil {
							return 0, false, true, encErr
						}
						writeEnv.Payload = payload
					}
					lsn, fixedFlushDeferred, err := p.lanes[laneIdx].AppendCommandObservedWithOptionsAndFlush(writeEnv, opts, false, beforeAppend, afterAppend)
					if err != nil {
						if lsn != 0 || errors.Is(err, ErrCommandWALNonTailRollback) {
							p.markPoisoned(err)
						}
						return lsn, fixedFlushDeferred, true, err
					}
					p.recordLaneAppendedWithClass(laneIdx, lsn, true)
					p.storeMaxEmittedDurableLSN(lsn)
					if pErr := p.poisonedError(); pErr != nil {
						return lsn, fixedFlushDeferred, true, pErr
					}
					return lsn, fixedFlushDeferred, true, nil
				}()
				if handled {
					if err == nil && !opts.DeferFixedFlush {
						if flushErr := p.lanes[laneIdx].FlushObserved(false); flushErr != nil {
							p.markPoisoned(flushErr)
							return lsn, fixedFlushDeferred, p.poisonedError()
						}
					}
					return lsn, fixedFlushDeferred, err
				}
			}
		}
		// In multi-lane mode, ALWAYS emit concurrent payload frames as Relaxed
		// (whether syncWrite is true or false) so a crash before sibling
		// lower-LSN lanes finish syncing never leaves a Durable frame above an
		// LSN hole; sealContiguousDurableBarrier seals the contiguous prefix
		// after all predecessor LSNs are durably on disk.
		writeEnv.DurabilityClass = CommandDurabilityRelaxed
	} else if writeEnv.DurabilityClass == 0 {
		if syncWrite {
			writeEnv.DurabilityClass = CommandDurabilityDurable
		} else {
			writeEnv.DurabilityClass = CommandDurabilityRelaxed
		}
	}
	// Pre-validate envelope shape before touching the lane so pure validation
	// errors do not needlessly poison the pool.
	if writeEnv.LSN != 0 {
		return 0, false, errors.New("commitlog: command journal owns lsn assignment")
	}
	probe := writeEnv
	probe.LSN = 1
	if probe.Kind == CommandKindRawKVBatch && probe.Payload == nil {
		payload, err := EncodeRawKVBatchPayload(nil)
		if err != nil {
			return 0, false, err
		}
		probe.Payload = payload
		writeEnv.Payload = payload
	}
	if _, err := prepareCommandFrameV2EncodingWithTrustOptions(probe, opts.TrustedPayload, opts.TrustedNoExternalRIDs); err != nil {
		return 0, false, err
	}

	// On a single-lane pool reopened after a multi-lane WAL (or with concurrent
	// relaxed rotations), sync any unsynced predecessors BEFORE emitting a new
	// durable frame. Wrap beforeAppend so any relaxed rotation that raced into
	// lane 0 before lane 0's mutex is acquired is also drained under lane 0's
	// lock before the durable frame is written.
	if !multiLane && (syncWrite || writeEnv.DurabilityClass == CommandDurabilityDurable) {
		if appLSN := p.AppendedLSN(); p.DurableFrontier() < appLSN || p.hasPendingRotatedPaths() {
			if err := p.ensureContiguousDurableFrontier(appLSN); err != nil {
				return 0, false, err
			}
		}
		origBefore := beforeAppend
		beforeAppend = func() error {
			if p.hasPendingRotatedPaths() {
				if err := p.SyncRecoveredClosedSegments(); err != nil {
					return err
				}
			}
			if origBefore != nil {
				return origBefore()
			}
			return nil
		}
	}

	if !syncWrite {
		if err := p.drainExcessDeferredRotations(maxPendingDeferredRotatedHandles); err != nil {
			return 0, false, err
		}
	}
	j := p.lanes[laneIdx]
	lsn, fixedFlushDeferred, frontier, err := func() (uint64, bool, uint64, error) {
		if multiLane {
			if laneIdx != 0 {
				p.siblingAppendsInFlight.Add(1)
				defer p.siblingAppendsInFlight.Add(-1)
			}
			p.appendRW.RLock()
			defer p.appendRW.RUnlock()
			if err := p.poisonedError(); err != nil {
				return 0, false, 0, err
			}
		}
		lsn, fixedFlushDeferred, err := j.AppendCommandObservedWithOptionsAndFlush(writeEnv, opts, syncWrite, beforeAppend, afterAppend)
		if err != nil {
			// Poison BEFORE releasing appendRW.RUnlock() so a waiting barrier can
			// never acquire appendRW.Lock() and overtake a failed reservation.
			if lsn != 0 || errors.Is(err, ErrCommandWALNonTailRollback) {
				p.markPoisoned(err)
			}
			return lsn, fixedFlushDeferred, 0, err
		}
		if !syncWrite {
			durableClass := !multiLane && writeEnv.DurabilityClass == CommandDurabilityDurable
			p.recordLaneAppendedWithClass(laneIdx, lsn, durableClass)
			if durableClass {
				p.storeMaxEmittedDurableLSN(lsn)
			}
			return lsn, fixedFlushDeferred, 0, nil
		}
		p.frontierMu.Lock()
		if lsn > p.maxAppendedLSN {
			p.maxAppendedLSN = lsn
		}
		p.frontierMu.Unlock()
		durableSync := !multiLane && writeEnv.DurabilityClass == CommandDurabilityDurable
		if durableSync {
			p.storeMaxEmittedDurableLSN(lsn)
		}
		frontier := p.markLaneActiveLSNsSyncedWithClass(laneIdx, lsn, durableSync)
		return lsn, fixedFlushDeferred, frontier, nil
	}()
	if err != nil {
		return lsn, fixedFlushDeferred, err
	}
	if !syncWrite {
		if !opts.DeferFixedFlush {
			if flushErr := j.FlushObserved(false); flushErr != nil {
				p.markPoisoned(flushErr)
				return lsn, fixedFlushDeferred, p.poisonedError()
			}
		}
		if pErr := p.poisonedError(); pErr != nil {
			return lsn, fixedFlushDeferred, pErr
		}
		return lsn, fixedFlushDeferred, nil
	}
	if frontier < lsn || p.hasPendingRotatedPaths() {
		if err := p.ensureContiguousDurableFrontier(lsn); err != nil {
			return lsn, fixedFlushDeferred, err
		}
	}
	if multiLane {
		if err := p.sealContiguousDurableBarrier(lsn); err != nil {
			return lsn, fixedFlushDeferred, err
		}
	} else {
		p.frontierMu.Lock()
		if p.durableFrontier > p.sealedFrontier {
			p.sealedFrontier = p.durableFrontier
		}
		p.frontierMu.Unlock()
	}
	if pErr := p.poisonedError(); pErr != nil {
		return lsn, fixedFlushDeferred, pErr
	}
	return lsn, fixedFlushDeferred, nil
}

// appendExplicitDurableBarrier appends a caller-supplied
// CommandKindDurablePrefixBarrier on lane 0 after syncing all predecessor lanes
// and quiescing concurrent multi-lane appends.
func (p *CommandJournalPool) appendExplicitDurableBarrier(
	writeEnv CommandEnvelope,
	opts CommandAppendOptions,
	syncWrite bool,
	beforeAppend func() error,
	afterAppend func(uint64, []*CommandJournalStableRotation) error,
) (uint64, bool, error) {
	if writeEnv.LSN != 0 {
		return 0, false, errors.New("commitlog: command journal owns lsn assignment")
	}
	probe := writeEnv
	probe.LSN = 1
	if _, err := prepareCommandFrameV2EncodingWithTrustOptions(probe, opts.TrustedPayload, opts.TrustedNoExternalRIDs); err != nil {
		return 0, false, err
	}
	for {
		if err := p.poisonedError(); err != nil {
			return 0, false, err
		}
		lsn, fixedFlushDeferred, needRetry, retryTarget, err := func() (uint64, bool, bool, uint64, error) {
			p.appendRW.Lock()
			defer p.appendRW.Unlock()
			if err := p.poisonedError(); err != nil {
				return 0, false, false, 0, err
			}
			p.frontierMu.Lock()
			maxAppended := p.maxAppendedLSN
			durable := p.durableFrontier
			hasRotated := len(p.pendingRotatedPaths) > 0
			p.frontierMu.Unlock()
			if durable < maxAppended || hasRotated {
				return 0, false, true, maxAppended, nil
			}
			lsn, fixedFlushDeferred, err := p.lanes[0].AppendCommandObservedWithOptionsAndFlush(writeEnv, opts, syncWrite, beforeAppend, afterAppend)
			if err != nil {
				if lsn != 0 || errors.Is(err, ErrCommandWALNonTailRollback) {
					p.markPoisoned(err)
				}
				return lsn, fixedFlushDeferred, false, 0, err
			}
			p.frontierMu.Lock()
			if lsn > p.maxAppendedLSN {
				p.maxAppendedLSN = lsn
			}
			if syncWrite {
				if lsn > p.durableFrontier {
					p.durableFrontier = lsn
				}
				if lsn > p.syncedDurableLSN {
					p.syncedDurableLSN = lsn
				}
				if lsn > p.sealedFrontier {
					p.sealedFrontier = lsn
				}
			} else {
				p.setLSNStateLocked(lsn, poolLSNEntry{lane: 0, state: poolLSNStateRelaxed, durable: true})
			}
			p.frontierCond.Broadcast()
			p.frontierMu.Unlock()
			p.storeMaxEmittedDurableLSN(lsn)
			if pErr := p.poisonedError(); pErr != nil {
				return lsn, fixedFlushDeferred, false, 0, pErr
			}
			return lsn, fixedFlushDeferred, false, 0, nil
		}()
		if needRetry {
			if err := p.ensureContiguousDurableFrontier(retryTarget); err != nil {
				return 0, false, err
			}
			continue
		}
		return lsn, fixedFlushDeferred, err
	}
}

// sealContiguousDurableBarrier emits a coalesced durable-prefix barrier on lane
// 0 once all LSNs <= targetLSN are synced on disk. Concurrent durable writers
// whose targetLSN is already covered by sealedFrontier share the barrier with
// zero extra fsyncs.
func (p *CommandJournalPool) sealContiguousDurableBarrier(targetLSN uint64) error {
	_, err := p.SealContiguousDurableBarrierWithHook(targetLSN, nil)
	return err
}

// CaptureContiguousDurableBarrier quiesces multi-lane appends, syncs all
// unsynced predecessor lanes, invokes beforeBarrier(preBarrierTarget) with the
// full pre-barrier appended frontier (barrierLSN-1) so every LSN certified by
// the durable V2 barrier has its external dependencies synced before the
// barrier frame is appended, appends a coalesced
// CommandKindDurablePrefixBarrier frame on lane 0, and pins lane 0's active
// segment via CaptureSync — releasing appendRW and barrierMu before any
// fdatasync of the barrier frame.
//
// Callers that hold a higher-level publication lock (e.g.
// db.commandWALRawPublishMu) should hold it only across
// CaptureContiguousDurableBarrier and release it before invoking
// capSync.Sync() and CompleteContiguousDurableBarrier.
//
// If a barrier LSN was assigned before an append or post-append capture error,
// CaptureContiguousDurableBarrier always returns that non-zero barrierLSN
// alongside the error so callers never lose pending-LSN bookkeeping.
func (p *CommandJournalPool) CaptureContiguousDurableBarrier(
	targetLSN uint64,
	beforeBarrier func(depTarget uint64) error,
) (uint64, *CapturedSync, error) {
	p.frontierMu.Lock()
	if p.sealedFrontier >= targetLSN {
		p.frontierMu.Unlock()
		return 0, nil, p.poisonedError()
	}
	p.frontierMu.Unlock()

	p.barrierMu.Lock()
	defer p.barrierMu.Unlock()

	if err := p.poisonedError(); err != nil {
		return 0, nil, err
	}
	p.frontierMu.Lock()
	if p.sealedFrontier >= targetLSN {
		p.frontierMu.Unlock()
		return 0, nil, nil
	}
	p.frontierMu.Unlock()

	// Quiesce new payload reservations via appendRW.Lock() and flush every
	// unsynced relaxed LSN across all lanes BEFORE reserving or writing the
	// durable barrier frame, guaranteeing 100% of predecessors (< barrierLSN)
	// are already durably on disk before the barrier bytes can reach disk.
	// Release appendRW as soon as the barrier frame is appended and its file
	// handle is pinned via CaptureSync so lane 0's fdatasync runs concurrently
	// with subsequent higher-LSN appends on sibling lanes.
	p.appendRW.Lock()
	defer p.appendRW.Unlock()

	if err := p.poisonedError(); err != nil {
		return 0, nil, err
	}
	p.frontierMu.Lock()
	if p.sealedFrontier >= targetLSN {
		p.frontierMu.Unlock()
		return 0, nil, nil
	}
	preBarrierTarget := p.maxAppendedLSN
	p.frontierMu.Unlock()

	if preBarrierTarget > p.DurableFrontier() || p.hasPendingRotatedPaths() {
		if err := p.ensureContiguousDurableFrontier(preBarrierTarget); err != nil {
			return 0, nil, err
		}
		p.frontierMu.Lock()
		if p.sealedFrontier >= targetLSN {
			p.frontierMu.Unlock()
			return 0, nil, nil
		}
		p.frontierMu.Unlock()
	}
	if beforeBarrier != nil && preBarrierTarget > 0 {
		if err := beforeBarrier(preBarrierTarget); err != nil {
			return 0, nil, err
		}
	}

	barrierEnv := CommandEnvelope{
		Version:         CommandFrameVersionV2,
		DurabilityClass: CommandDurabilityDurable,
		Kind:            CommandKindDurablePrefixBarrier,
		Scope:           CommandScopeSystem,
		PayloadFormat:   PayloadFormatDurablePrefixBarrierV1,
	}
	var capturedRotations []*CommandJournalStableRotation
	barrierLSN, _, err := p.lanes[0].AppendCommandObservedWithOptionsAndFlush(
		barrierEnv,
		CommandAppendOptions{ImmutableHooks: true, TrustedPayload: true},
		false,
		nil,
		func(_ uint64, rotations []*CommandJournalStableRotation) error {
			if len(rotations) > 0 {
				capturedRotations = append(capturedRotations, rotations...)
			}
			return nil
		},
	)
	if err != nil {
		defaultReleaseStableRotations(0, capturedRotations)
		if barrierLSN != 0 || errors.Is(err, ErrCommandWALNonTailRollback) {
			p.markPoisoned(err)
			return barrierLSN, nil, p.poisonedError()
		}
		return barrierLSN, nil, err
	}
	var rotTokens []*rootpublication.StableResourceToken
	if len(capturedRotations) > 0 {
		rotTokens = make([]*rootpublication.StableResourceToken, 0, len(capturedRotations))
		for _, r := range capturedRotations {
			if r != nil && r.Closed != nil {
				rotTokens = append(rotTokens, r.Closed)
			}
		}
	}
	capSync, capErr := p.lanes[0].CaptureSync(rotTokens)
	defaultReleaseStableRotations(0, capturedRotations)
	if capErr != nil {
		p.markPoisoned(capErr)
		return barrierLSN, nil, p.poisonedError()
	}
	p.recordLaneAppendedWithClass(0, barrierLSN, true)
	p.storeMaxEmittedDurableLSN(barrierLSN)
	return barrierLSN, capSync, nil
}

// CompleteContiguousDurableBarrier finalizes a barrier captured by
// CaptureContiguousDurableBarrier after capSync.Sync() completes.
func (p *CommandJournalPool) CompleteContiguousDurableBarrier(barrierLSN uint64, syncErr error) error {
	if syncErr != nil {
		p.markPoisoned(syncErr)
		return p.poisonedError()
	}
	p.markLaneActiveLSNsSyncedWithClass(0, barrierLSN, true)
	if p.onDurableBarrierAppended != nil {
		p.onDurableBarrierAppended(barrierLSN)
	}
	return p.poisonedError()
}

// SealContiguousDurableBarrierWithHook seals the contiguous durable frontier
// through at least targetLSN with a coalesced CommandKindDurablePrefixBarrier
// frame on lane 0. If beforeBarrier is non-nil, it is invoked with the full
// pre-barrier appended frontier (barrierLSN-1) after all predecessor lanes are
// synced on disk and before the barrier frame is appended. The physical fsync
// of the barrier frame on lane 0 executes after releasing appendRW so
// concurrent higher-LSN appends on other lanes are never blocked behind lane
// 0's fdatasync.
func (p *CommandJournalPool) SealContiguousDurableBarrierWithHook(targetLSN uint64, beforeBarrier func(depTarget uint64) error) (uint64, error) {
	barrierLSN, capSync, err := p.CaptureContiguousDurableBarrier(targetLSN, beforeBarrier)
	if err != nil || capSync == nil {
		return barrierLSN, err
	}
	defer capSync.Release()
	syncErr := capSync.Sync()
	return barrierLSN, p.CompleteContiguousDurableBarrier(barrierLSN, syncErr)
}

// SyncDirtyLanesThroughCurrent syncs any currently unsynced relaxed LSNs (and
// recovered closed segments) up to the pool's current appended frontier without
// holding appendRW or emitting a durable barrier. Callers that will acquire a
// higher-level publication lock around CaptureContiguousDurableBarrier can call
// this beforehand so ensureContiguousDurableFrontier finds zero dirty lanes in
// the common case and avoids fdatasync while holding the publication lock.
func (p *CommandJournalPool) SyncDirtyLanesThroughCurrent() error {
	if p == nil {
		return errors.New("commitlog: command journal pool is closed")
	}
	if err := p.poisonedError(); err != nil {
		return err
	}
	p.frontierMu.Lock()
	target := p.maxAppendedLSN
	durable := p.durableFrontier
	hasRotated := len(p.pendingRotatedPaths) > 0
	p.frontierMu.Unlock()
	if (target == 0 || durable >= target) && !hasRotated {
		return p.poisonedError()
	}
	return p.ensureContiguousDurableFrontier(target)
}

// ensureContiguousDurableFrontier advances durableFrontier to at least targetLSN
// without ever depending on LSNs > targetLSN. Dirty lanes with relaxed LSNs <=
// targetLSN are synced in parallel.
func (p *CommandJournalPool) ensureContiguousDurableFrontier(targetLSN uint64) error {
	for {
		p.frontierMu.Lock()
		if p.poisoned.Load() {
			err := p.poisonErr
			p.frontierMu.Unlock()
			if err == nil {
				return ErrCommandJournalPoolPoisoned
			}
			return err
		}
		if p.durableFrontier >= targetLSN && len(p.pendingRotatedPaths) == 0 {
			p.frontierMu.Unlock()
			return nil
		}
		var closedPaths []string
		var seenClosed map[string]struct{}
		dirtyLaneMax := make([]uint64, len(p.lanes))
		dirtyLaneCount := 0
		onlyDirtyLane := -1
		for lsn, entry := range p.lsnStates {
			if entry.state != poolLSNStateRelaxed || lsn > targetLSN {
				continue
			}
			if entry.segmentPath != "" {
				if seenClosed == nil {
					seenClosed = make(map[string]struct{})
				}
				if _, ok := seenClosed[entry.segmentPath]; !ok {
					seenClosed[entry.segmentPath] = struct{}{}
					closedPaths = append(closedPaths, entry.segmentPath)
				}
				continue
			}
			if entry.lane >= 0 && entry.lane < len(dirtyLaneMax) {
				if dirtyLaneMax[entry.lane] == 0 {
					dirtyLaneCount++
					onlyDirtyLane = entry.lane
				}
				if lsn > dirtyLaneMax[entry.lane] {
					dirtyLaneMax[entry.lane] = lsn
				}
			}
		}
		for _, rp := range p.pendingRotatedPaths {
			if seenClosed == nil {
				seenClosed = make(map[string]struct{})
			}
			if _, ok := seenClosed[rp]; !ok {
				seenClosed[rp] = struct{}{}
				closedPaths = append(closedPaths, rp)
			}
		}
		if len(closedPaths) == 0 && dirtyLaneCount == 0 {
			p.frontierCond.Wait()
			p.frontierMu.Unlock()
			continue
		}
		// Extend each dirty lane's high-water mark to include any higher relaxed
		// LSNs already recorded on that same lane so a single fdatasync covers them.
		if dirtyLaneCount > 0 {
			for lsn, entry := range p.lsnStates {
				if entry.segmentPath == "" && entry.lane >= 0 && entry.lane < len(dirtyLaneMax) && dirtyLaneMax[entry.lane] > 0 && lsn > dirtyLaneMax[entry.lane] {
					dirtyLaneMax[entry.lane] = lsn
				}
			}
		}
		handles := make([]*retainedClosedSegment, len(closedPaths))
		for i, cp := range closedPaths {
			handles[i] = p.closedHandles[cp]
		}
		p.frontierMu.Unlock()

		for i, cp := range closedPaths {
			handle := handles[i]
			if handle == nil {
				err := fmt.Errorf("commitlog: missing retained handle for recovered segment %s", filepath.Base(cp))
				p.markPoisoned(err)
				return p.poisonedError()
			}
			if err := handle.syncAndClose(); err != nil {
				p.markPoisoned(err)
				return p.poisonedError()
			}
			p.markClosedSegmentSynced(cp)
		}

		if dirtyLaneCount == 1 {
			if err := p.lanes[onlyDirtyLane].FlushObserved(true); err != nil {
				p.markPoisoned(err)
				return p.poisonedError()
			}
			p.markLaneActiveLSNsSynced(onlyDirtyLane, dirtyLaneMax[onlyDirtyLane])
		} else if dirtyLaneCount > 1 {
			errs := make([]error, len(p.lanes))
			panics := make([]any, len(p.lanes))
			var wg sync.WaitGroup
			for laneIdx, maxLSN := range dirtyLaneMax {
				if maxLSN == 0 {
					continue
				}
				wg.Add(1)
				go func(idx int, j *CommandJournal) {
					defer wg.Done()
					defer func() {
						if r := recover(); r != nil {
							panics[idx] = r
						}
					}()
					if err := j.FlushObserved(true); err != nil {
						errs[idx] = err
					}
				}(laneIdx, p.lanes[laneIdx])
			}
			wg.Wait()
			for _, r := range panics {
				if r != nil {
					panic(r)
				}
			}
			if joined := errors.Join(errs...); joined != nil {
				p.markPoisoned(joined)
				return p.poisonedError()
			}
			p.frontierMu.Lock()
			for lsn, entry := range p.lsnStates {
				if entry.segmentPath == "" && entry.lane >= 0 && entry.lane < len(dirtyLaneMax) && dirtyLaneMax[entry.lane] > 0 && lsn <= dirtyLaneMax[entry.lane] {
					entry.state = poolLSNStateSynced
					p.setLSNStateLocked(lsn, entry)
					if entry.durable && lsn > p.syncedDurableLSN {
						p.syncedDurableLSN = lsn
					}
				}
			}
			p.advanceFrontierLocked()
			p.frontierMu.Unlock()
		}
	}
}

// FlushObserved flushes (and when syncWrite is true, fsyncs) all lanes and any
// recovered closed/unconfigured suffix segments via their retained handles.
func (p *CommandJournalPool) FlushObserved(syncWrite bool) error {
	if p == nil {
		return errors.New("commitlog: command journal pool is closed")
	}
	if err := p.poisonedError(); err != nil {
		return err
	}
	p.frontierMu.Lock()
	flushTarget := p.maxAppendedLSN
	snapByLane := make([]uint64, len(p.lanes))
	dirtyCount := 0
	onlyDirtyLane := -1
	closedPaths := make([]string, 0)
	seenClosed := make(map[string]struct{})
	for lsn, entry := range p.lsnStates {
		if entry.state != poolLSNStateRelaxed {
			continue
		}
		if entry.segmentPath != "" {
			if _, ok := seenClosed[entry.segmentPath]; !ok {
				seenClosed[entry.segmentPath] = struct{}{}
				closedPaths = append(closedPaths, entry.segmentPath)
			}
			continue
		}
		if entry.lane >= 0 && entry.lane < len(p.lanes) {
			if snapByLane[entry.lane] == 0 {
				dirtyCount++
				onlyDirtyLane = entry.lane
			}
			if lsn > snapByLane[entry.lane] {
				snapByLane[entry.lane] = lsn
			}
		}
	}
	for _, rp := range p.pendingRotatedPaths {
		if _, ok := seenClosed[rp]; !ok {
			seenClosed[rp] = struct{}{}
			closedPaths = append(closedPaths, rp)
		}
	}
	handles := make([]*retainedClosedSegment, len(closedPaths))
	for i, cp := range closedPaths {
		handles[i] = p.closedHandles[cp]
	}
	p.frontierMu.Unlock()

	if syncWrite && len(closedPaths) > 0 {
		for i, closedPath := range closedPaths {
			handle := handles[i]
			if handle == nil {
				err := fmt.Errorf("commitlog: missing retained handle for recovered segment %s", filepath.Base(closedPath))
				p.markPoisoned(err)
				return p.poisonedError()
			}
			if err := handle.syncAndClose(); err != nil {
				p.markPoisoned(err)
				return p.poisonedError()
			}
			p.markClosedSegmentSynced(closedPath)
		}
	}

	if len(p.lanes) == 1 {
		if err := p.lanes[0].FlushObserved(syncWrite); err != nil {
			p.markPoisoned(err)
			return p.poisonedError()
		}
		if syncWrite {
			if snapByLane[0] > 0 {
				p.markLaneActiveLSNsSynced(0, snapByLane[0])
			}
			if err := p.drainClosedSegmentsThrough(flushTarget); err != nil {
				return err
			}
		}
		return p.poisonedError()
	}

	if !syncWrite {
		// Run non-sync flushes synchronously on the caller goroutine so any
		// observer/hook panic propagates cleanly to caller recovery handlers.
		for _, lane := range p.lanes {
			if err := lane.FlushObserved(false); err != nil {
				p.markPoisoned(err)
				return p.poisonedError()
			}
		}
		return p.poisonedError()
	}

	if dirtyCount == 0 {
		return p.drainClosedSegmentsThrough(flushTarget)
	}
	if dirtyCount == 1 {
		if err := p.lanes[onlyDirtyLane].FlushObserved(true); err != nil {
			p.markPoisoned(err)
			return p.poisonedError()
		}
		p.markLaneActiveLSNsSynced(onlyDirtyLane, snapByLane[onlyDirtyLane])
		return p.drainClosedSegmentsThrough(flushTarget)
	}

	errs := make([]error, len(p.lanes))
	panics := make([]any, len(p.lanes))
	var wg sync.WaitGroup
	for i, lane := range p.lanes {
		if snapByLane[i] == 0 {
			continue
		}
		wg.Add(1)
		go func(idx int, j *CommandJournal) {
			defer wg.Done()
			defer func() {
				if r := recover(); r != nil {
					panics[idx] = r
				}
			}()
			if err := j.FlushObserved(syncWrite); err != nil {
				errs[idx] = err
			}
		}(i, lane)
	}
	wg.Wait()
	for _, r := range panics {
		if r != nil {
			panic(r)
		}
	}
	if joined := errors.Join(errs...); joined != nil {
		p.markPoisoned(joined)
		return p.poisonedError()
	}
	p.frontierMu.Lock()
	for lsn, entry := range p.lsnStates {
		if entry.segmentPath == "" && entry.lane >= 0 && entry.lane < len(snapByLane) && snapByLane[entry.lane] > 0 && lsn <= snapByLane[entry.lane] {
			entry.state = poolLSNStateSynced
			p.setLSNStateLocked(lsn, entry)
			if entry.durable && lsn > p.syncedDurableLSN {
				p.syncedDurableLSN = lsn
			}
		}
	}
	p.advanceFrontierLocked()
	p.frontierMu.Unlock()
	return p.drainClosedSegmentsThrough(flushTarget)
}

// CaptureCleanupSnapshots captures the active segment cleanup snapshot for
// every lane in the pool.
func (p *CommandJournalPool) CaptureCleanupSnapshots() ([]CommandJournalCleanupSnapshot, error) {
	if p == nil {
		return nil, errors.New("commitlog: command journal pool is closed")
	}
	snaps := make([]CommandJournalCleanupSnapshot, len(p.lanes))
	for i, lane := range p.lanes {
		snap, err := lane.CaptureCleanupSnapshot()
		if err != nil {
			return nil, err
		}
		snaps[i] = snap
	}
	return snaps, nil
}

// Lane returns the underlying lane journal for laneIdx, or nil if out of range.
func (p *CommandJournalPool) Lane(laneIdx int) *CommandJournal {
	if p == nil || laneIdx < 0 || laneIdx >= len(p.lanes) {
		return nil
	}
	return p.lanes[laneIdx]
}

// ActivePaths returns the current active segment path for every configured lane.
func (p *CommandJournalPool) ActivePaths() []string {
	if p == nil {
		return nil
	}
	paths := make([]string, len(p.lanes))
	for i, lane := range p.lanes {
		paths[i] = lane.ActivePath()
	}
	return paths
}

// ActiveBytes returns the total accepted bytes across all active lane segments.
func (p *CommandJournalPool) ActiveBytes() int64 {
	if p == nil {
		return 0
	}
	var total int64
	for _, lane := range p.lanes {
		_, b := lane.ActiveSegmentSnapshot()
		total += b
	}
	return total
}

// TryActiveBytes opportunistically sums active bytes across all lanes without
// blocking on contended lane locks.
func (p *CommandJournalPool) TryActiveBytes() (int64, bool) {
	if p == nil {
		return 0, false
	}
	var total int64
	for _, lane := range p.lanes {
		b, ok := lane.TryActiveBytes()
		if !ok {
			return 0, false
		}
		total += b
	}
	return total, true
}

// PrepareFixedWALCheckpointReserves asynchronously prepares checkpoint
// successor fixed-WAL containers across all configured lanes.
func (p *CommandJournalPool) PrepareFixedWALCheckpointReserves() error {
	if p == nil {
		return errors.New("commitlog: command journal pool is closed")
	}
	if err := p.poisonedError(); err != nil {
		return err
	}
	var errs []error
	for _, lane := range p.lanes {
		if err := lane.PrepareFixedWALCheckpointReserve(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// RotateActiveSegments rotates the active command-WAL segment on every
// configured lane so covered frames become non-active for cleanup.
// Pool rotations always sync rotated segments before detaching so no unsynced
// closed segment can be orphaned outside active lane handles (including on a
// 1-lane pool opened over retired lanes).
func (p *CommandJournalPool) RotateActiveSegments(_ bool) error {
	if p == nil {
		return errors.New("commitlog: command journal pool is closed")
	}
	if err := p.poisonedError(); err != nil {
		return err
	}
	if len(p.lanes) > 1 {
		p.appendRW.Lock()
		defer p.appendRW.Unlock()
		if err := p.poisonedError(); err != nil {
			return err
		}
	}
	var errs []error
	for _, lane := range p.lanes {
		if err := lane.RotateActiveSegment(true); err != nil {
			errs = append(errs, err)
		}
	}
	if joined := errors.Join(errs...); joined != nil {
		p.markPoisoned(joined)
		return p.poisonedError()
	}
	return nil
}

// CaptureSyncs flushes and pins the exact active segment descriptor on every
// dirty lane in the pool (skipping clean lanes when LaneCount() > 1 so callers
// never issue redundant fdatasync syscalls on unwritten lanes), returning the
// lane-indexed captured sync handles and the exact global appended frontier
// sampled atomically with the dirty-lane set. Callers must Release every
// non-nil returned handle.
func (p *CommandJournalPool) CaptureSyncs() ([]*CapturedSync, uint64, error) {
	if p == nil {
		return nil, 0, errors.New("commitlog: command journal pool is closed")
	}
	if err := p.poisonedError(); err != nil {
		return nil, 0, err
	}
	captures := make([]*CapturedSync, len(p.lanes))
	committed := false
	defer func() {
		if !committed {
			for _, c := range captures {
				if c != nil {
					c.Release()
				}
			}
		}
	}()
	if len(p.lanes) == 1 {
		p.appendRW.Lock()
		defer p.appendRW.Unlock()
		if err := p.poisonedError(); err != nil {
			return nil, 0, err
		}
		capSync, err := p.lanes[0].CaptureSync(nil)
		if err != nil {
			p.markPoisoned(err)
			return nil, 0, p.poisonedError()
		}
		captures[0] = capSync
		frontier := capSync.LSN
		p.frontierMu.Lock()
		if p.maxAppendedLSN > frontier {
			frontier = p.maxAppendedLSN
		}
		p.frontierMu.Unlock()
		committed = true
		return captures, frontier, nil
	}

	// Hold appendRW.Lock() across the dirty-lane snapshot and CaptureSync pins
	// so the dirty-lane set, pinned active descriptors, and returned frontier
	// correspond to the exact same append cut (never allowing a concurrent
	// append on a clean lane to advance the returned frontier without its
	// handle being captured).
	p.appendRW.Lock()
	defer p.appendRW.Unlock()
	if err := p.poisonedError(); err != nil {
		return nil, 0, err
	}
	dirty := make([]bool, len(p.lanes))
	p.frontierMu.Lock()
	frontier := p.maxAppendedLSN
	for lsn, entry := range p.lsnStates {
		if lsn <= frontier && entry.state == poolLSNStateRelaxed && entry.segmentPath == "" && entry.lane >= 0 && entry.lane < len(dirty) {
			dirty[entry.lane] = true
		}
	}
	p.frontierMu.Unlock()
	for i, lane := range p.lanes {
		if !dirty[i] {
			continue
		}
		capSync, err := lane.CaptureSync(nil)
		if err != nil {
			p.markPoisoned(err)
			return nil, 0, p.poisonedError()
		}
		captures[i] = capSync
	}
	committed = true
	return captures, frontier, nil
}

// MarkCapturedPrefixSynced advances the pool's per-lane synced state after
// caller-pinned CapturedSync handles have been durably synced on disk.
func (p *CommandJournalPool) MarkCapturedPrefixSynced(captures []*CapturedSync, frontier uint64) {
	if p == nil {
		return
	}
	p.frontierMu.Lock()
	for laneIdx, cs := range captures {
		if cs == nil || cs.LSN == 0 {
			continue
		}
		for lsn, entry := range p.lsnStates {
			if entry.segmentPath == "" && entry.lane == laneIdx && lsn <= cs.LSN {
				entry.state = poolLSNStateSynced
				p.setLSNStateLocked(lsn, entry)
				if entry.durable && lsn > p.syncedDurableLSN {
					p.syncedDurableLSN = lsn
				}
			}
		}
	}
	p.advanceFrontierLocked()
	p.frontierMu.Unlock()
}

// SyncRecoveredClosedSegments syncs and closes any retained recovered closed
// or unconfigured suffix segment handles.
func (p *CommandJournalPool) SyncRecoveredClosedSegments() error {
	if p == nil {
		return errors.New("commitlog: command journal pool is closed")
	}
	if err := p.poisonedError(); err != nil {
		return err
	}
	p.frontierMu.Lock()
	var closedPaths []string
	seenClosed := make(map[string]struct{})
	for _, entry := range p.lsnStates {
		if entry.segmentPath != "" {
			if _, ok := seenClosed[entry.segmentPath]; !ok {
				seenClosed[entry.segmentPath] = struct{}{}
				closedPaths = append(closedPaths, entry.segmentPath)
			}
		}
	}
	for _, rp := range p.pendingRotatedPaths {
		if _, ok := seenClosed[rp]; !ok {
			seenClosed[rp] = struct{}{}
			closedPaths = append(closedPaths, rp)
		}
	}
	handles := make([]*retainedClosedSegment, len(closedPaths))
	for i, cp := range closedPaths {
		handles[i] = p.closedHandles[cp]
	}
	p.frontierMu.Unlock()
	for i, closedPath := range closedPaths {
		handle := handles[i]
		if handle == nil {
			err := fmt.Errorf("commitlog: missing retained handle for recovered segment %s", filepath.Base(closedPath))
			p.markPoisoned(err)
			return p.poisonedError()
		}
		if err := handle.syncAndClose(); err != nil {
			p.markPoisoned(err)
			return p.poisonedError()
		}
		p.markClosedSegmentSynced(closedPath)
	}
	return p.poisonedError()
}

// HasFixedWriter reports whether every lane in the pool uses a fixed container.
func (p *CommandJournalPool) HasFixedWriter() (bool, error) {
	if p == nil || len(p.lanes) == 0 {
		return false, errors.New("commitlog: command journal pool is closed")
	}
	for _, lane := range p.lanes {
		fixed, err := lane.HasFixedWriter()
		if err != nil {
			return false, err
		}
		if !fixed {
			return false, nil
		}
	}
	return true, nil
}

// HasDurablePrefixWriter reports whether every lane in the pool is eligible
// for durable command-WAL prefix completion.
func (p *CommandJournalPool) HasDurablePrefixWriter() (bool, error) {
	if p == nil || len(p.lanes) == 0 {
		return false, errors.New("commitlog: command journal pool is closed")
	}
	for _, lane := range p.lanes {
		ok, err := lane.HasDurablePrefixWriter()
		if err != nil {
			return false, err
		}
		if !ok {
			return false, nil
		}
	}
	return true, nil
}

// WriterBufferStats aggregates writer buffer statistics across all lanes.
func (p *CommandJournalPool) WriterBufferStats() WriterBufferStats {
	if p == nil || len(p.lanes) == 0 {
		return WriterBufferStats{}
	}
	agg := p.lanes[0].WriterBufferStats()
	for i := 1; i < len(p.lanes); i++ {
		s := p.lanes[i].WriterBufferStats()
		agg.BufferedWriterSize += s.BufferedWriterSize
		agg.BufferedWriterBufferedBytes += s.BufferedWriterBufferedBytes
		agg.ScratchCapacity += s.ScratchCapacity
		agg.CommandBufferLength += s.CommandBufferLength
		agg.CommandBufferCapacity += s.CommandBufferCapacity
		agg.CommandBufferTrimCount += s.CommandBufferTrimCount
		agg.CommandBufferDroppedBytes += s.CommandBufferDroppedBytes
		agg.PendingBatchLength += s.PendingBatchLength
	}
	return agg
}

// WriterDurabilityStats aggregates file and directory sync counts across all lanes.
func (p *CommandJournalPool) WriterDurabilityStats() DurabilityStats {
	if p == nil || len(p.lanes) == 0 {
		return DurabilityStats{}
	}
	var agg DurabilityStats
	for _, lane := range p.lanes {
		s := lane.WriterDurabilityStats()
		agg.WriteSyscalls += s.WriteSyscalls
		agg.WriteBytes += s.WriteBytes
		agg.WriteNs += s.WriteNs
		agg.WriteErrors += s.WriteErrors
		agg.FileSyncCalls += s.FileSyncCalls
		agg.FileSyncNs += s.FileSyncNs
		agg.FileSyncErrors += s.FileSyncErrors
		agg.DirectorySyncCalls += s.DirectorySyncCalls
		agg.DirectorySyncNs += s.DirectorySyncNs
		agg.DirectorySyncErrors += s.DirectorySyncErrors
		agg.FixedRotation.add(s.FixedRotation)
	}
	return agg
}

// WithCleanupScanSnapshots locks every lane in deterministic ascending order,
// verifies each lane's cleanup snapshot has not regressed or rotated, and runs
// fn under the combined exclusion.
func (p *CommandJournalPool) WithCleanupScanSnapshots(
	snapshots []CommandJournalCleanupSnapshot,
	fn func(current []CommandJournalCleanupSnapshot) error,
) error {
	if p == nil {
		return errors.Join(ErrCommandWALCleanupSnapshotStale, errors.New("commitlog: command journal pool is closed"))
	}
	if len(snapshots) != len(p.lanes) {
		return errors.Join(ErrCommandWALCleanupSnapshotStale, errors.New("commitlog: cleanup snapshot lane count mismatch"))
	}
	for _, lane := range p.lanes {
		lane.mu.Lock()
	}
	defer func() {
		for i := len(p.lanes) - 1; i >= 0; i-- {
			p.lanes[i].mu.Unlock()
		}
	}()
	currents := make([]CommandJournalCleanupSnapshot, len(p.lanes))
	for i, lane := range p.lanes {
		cur, err := lane.cleanupSnapshotLocked()
		if err != nil {
			return errors.Join(ErrCommandWALCleanupSnapshotStale, err)
		}
		if err := validateMonotonicCleanupSnapshot(snapshots[i], cur); err != nil {
			return err
		}
		currents[i] = cur
	}
	if fn == nil {
		return nil
	}
	return fn(currents)
}

// WithCleanupSnapshots locks every lane in deterministic ascending order,
// validates all captured snapshots, passes every lane's pin registry and current
// snapshot to fn, and bumps every lane's namespaceGeneration/cleanupEpoch if fn
// reports any directory mutation.
func (p *CommandJournalPool) WithCleanupSnapshots(
	snapshots []CommandJournalCleanupSnapshot,
	fn func(registries []*rootpublication.IdentityPinRegistry, current []CommandJournalCleanupSnapshot) (bool, error),
) error {
	if p == nil {
		return errors.Join(ErrCommandWALCleanupSnapshotStale, errors.New("commitlog: command journal pool is closed"))
	}
	if len(snapshots) != len(p.lanes) {
		return errors.Join(ErrCommandWALCleanupSnapshotStale, errors.New("commitlog: cleanup snapshot lane count mismatch"))
	}
	for _, lane := range p.lanes {
		lane.mu.Lock()
	}
	defer func() {
		for i := len(p.lanes) - 1; i >= 0; i-- {
			p.lanes[i].mu.Unlock()
		}
	}()
	currents := make([]CommandJournalCleanupSnapshot, len(p.lanes))
	registries := make([]*rootpublication.IdentityPinRegistry, len(p.lanes))
	for i, lane := range p.lanes {
		cur, err := lane.cleanupSnapshotLocked()
		if err != nil {
			return errors.Join(ErrCommandWALCleanupSnapshotStale, err)
		}
		if err := validateMonotonicCleanupSnapshot(snapshots[i], cur); err != nil {
			return err
		}
		currents[i] = cur
		registries[i] = lane.stableResourcePins
	}
	if fn == nil {
		return nil
	}
	mutated, err := fn(registries, currents)
	if mutated {
		for _, lane := range p.lanes {
			lane.namespaceGeneration++
			lane.cleanupEpoch++
		}
	}
	return err
}

// AppendRawKVPointCommandV2ObservedAndFlush appends a direct RawKV point
// command frame on laneIdx while enforcing the pool's cross-lane durable-prefix
// ordering protocol.
func (p *CommandJournalPool) AppendRawKVPointCommandV2ObservedAndFlush(
	laneIdx int,
	class CommandDurabilityClass,
	baseAppliedLSN uint64,
	op RawKVOp,
	key, value []byte,
	revision uint64,
	flush bool,
	syncWrite bool,
	requireNoImplicitBarrier bool,
	beforeAppend func() error,
	afterAppend func(uint64, []*CommandJournalStableRotation) error,
) (uint64, bool, error) {
	if p == nil || len(p.lanes) == 0 {
		return 0, false, errors.New("commitlog: command journal pool is closed")
	}
	if laneIdx < 0 || laneIdx >= len(p.lanes) {
		laneIdx = 0
	}
	if err := p.poisonedError(); err != nil {
		return 0, false, err
	}
	if afterAppend == nil {
		afterAppend = defaultReleaseStableRotations
	}

	multiLane := len(p.lanes) > 1
	effectiveClass := class
	if multiLane {
		// Uncontended single-writer fast path (and guaranteed no-implicit-barrier
		// path when requireNoImplicitBarrier is set): sync any prior unsynced
		// predecessors first and emit this durable point frame directly in a
		// single fsync without allocating an extra implicit barrier LSN.
		if syncWrite {
			for attempt := 0; requireNoImplicitBarrier || attempt < 2; attempt++ {
				if requireNoImplicitBarrier || (laneIdx == 0 && p.siblingAppendsInFlight.Load() == 0) {
					p.appendRW.Lock()
				} else if !p.appendRW.TryLock() {
					break
				}
				lsn, flushAttempted, handled, needSyncTarget, err := func() (uint64, bool, bool, uint64, error) {
					defer p.appendRW.Unlock()
					if err := p.poisonedError(); err != nil {
						return 0, false, true, 0, err
					}
					p.frontierMu.Lock()
					maxAppended := p.maxAppendedLSN
					canEmitDirect := p.canEmitDurableDirectLocked(laneIdx)
					p.frontierMu.Unlock()
					if !canEmitDirect {
						return 0, false, false, maxAppended, nil
					}
					lsn, flushAttempted, err := p.lanes[laneIdx].AppendRawKVPointCommandV2ObservedAndFlush(
						CommandDurabilityDurable, baseAppliedLSN, op, key, value, revision,
						true, true, beforeAppend, afterAppend,
					)
					if err != nil {
						if lsn != 0 || errors.Is(err, ErrCommandWALNonTailRollback) {
							p.markPoisoned(err)
						}
						return lsn, flushAttempted, true, 0, err
					}
					p.frontierMu.Lock()
					if lsn > p.maxAppendedLSN {
						p.maxAppendedLSN = lsn
					}
					p.frontierMu.Unlock()
					p.markLaneActiveLSNsSyncedWithClass(laneIdx, lsn, true)
					p.storeMaxEmittedDurableLSN(lsn)
					if pErr := p.poisonedError(); pErr != nil {
						return lsn, true, true, 0, pErr
					}
					return lsn, true, true, 0, nil
				}()
				if handled {
					return lsn, flushAttempted, err
				}
				if (needSyncTarget > 0 || p.hasPendingRotatedPaths()) && (requireNoImplicitBarrier || attempt == 0) {
					if syncErr := p.ensureContiguousDurableFrontier(needSyncTarget); syncErr != nil {
						return 0, false, syncErr
					}
				}
			}
		} else if class == CommandDurabilityDurable {
			// Captured-durable fast path for point commands: when all prior LSNs
			// are already durably on disk (or when laneIdx == 0 and every
			// unsynced LSN resides on active lane 0), emit CommandDurabilityDurable
			// directly so the caller's CapturedSync.Sync() certifies it in a
			// single fdatasync.
			acquired := false
			if laneIdx == 0 && p.siblingAppendsInFlight.Load() == 0 {
				p.appendRW.Lock()
				acquired = true
			} else {
				acquired = p.appendRW.TryLock()
			}
			if acquired {
				lsn, flushAttempted, handled, err := func() (uint64, bool, bool, error) {
					defer p.appendRW.Unlock()
					if err := p.poisonedError(); err != nil {
						return 0, false, true, err
					}
					p.frontierMu.Lock()
					canEmitDirect := p.canEmitDurableDirectLocked(laneIdx)
					p.frontierMu.Unlock()
					if !canEmitDirect {
						return 0, false, false, nil
					}
					lsn, flushAttempted, err := p.lanes[laneIdx].AppendRawKVPointCommandV2ObservedAndFlush(
						CommandDurabilityDurable, baseAppliedLSN, op, key, value, revision,
						flush, false, beforeAppend, afterAppend,
					)
					if err != nil {
						if lsn != 0 || errors.Is(err, ErrCommandWALNonTailRollback) {
							p.markPoisoned(err)
						}
						return lsn, flushAttempted, true, err
					}
					p.recordLaneAppendedWithClass(laneIdx, lsn, true)
					p.storeMaxEmittedDurableLSN(lsn)
					if pErr := p.poisonedError(); pErr != nil {
						return lsn, flushAttempted, true, pErr
					}
					return lsn, flushAttempted, true, nil
				}()
				if handled {
					return lsn, flushAttempted, err
				}
			}
		}
		// Multi-lane payloads always emit Relaxed so recovery never observes an
		// out-of-order durable frame ahead of an unsynced predecessor on another
		// lane; durable requests seal via CommandKindDurablePrefixBarrier.
		effectiveClass = CommandDurabilityRelaxed
	} else if effectiveClass == 0 {
		if syncWrite {
			effectiveClass = CommandDurabilityDurable
		} else {
			effectiveClass = CommandDurabilityRelaxed
		}
	}
	if !multiLane && (syncWrite || effectiveClass == CommandDurabilityDurable) {
		if appLSN := p.AppendedLSN(); p.DurableFrontier() < appLSN || p.hasPendingRotatedPaths() {
			if err := p.ensureContiguousDurableFrontier(appLSN); err != nil {
				return 0, false, err
			}
		}
		origBefore := beforeAppend
		beforeAppend = func() error {
			if p.hasPendingRotatedPaths() {
				if err := p.SyncRecoveredClosedSegments(); err != nil {
					return err
				}
			}
			if origBefore != nil {
				return origBefore()
			}
			return nil
		}
	}

	if !syncWrite {
		if err := p.drainExcessDeferredRotations(maxPendingDeferredRotatedHandles); err != nil {
			return 0, false, err
		}
	}
	j := p.lanes[laneIdx]
	laneFlush := flush || syncWrite
	lsn, flushAttempted, frontier, err := func() (uint64, bool, uint64, error) {
		if multiLane {
			if laneIdx != 0 {
				p.siblingAppendsInFlight.Add(1)
				defer p.siblingAppendsInFlight.Add(-1)
			}
			p.appendRW.RLock()
			defer p.appendRW.RUnlock()
			if err := p.poisonedError(); err != nil {
				return 0, false, 0, err
			}
		}
		lsn, flushAttempted, err := j.AppendRawKVPointCommandV2ObservedAndFlush(
			effectiveClass, baseAppliedLSN, op, key, value, revision,
			laneFlush, syncWrite, beforeAppend, afterAppend,
		)
		if err != nil {
			// Poison BEFORE releasing appendRW.RUnlock() so a waiting barrier can
			// never acquire appendRW.Lock() and overtake a failed reservation.
			if lsn != 0 || errors.Is(err, ErrCommandWALNonTailRollback) {
				p.markPoisoned(err)
			}
			return lsn, flushAttempted, 0, err
		}
		if !syncWrite {
			durableClass := !multiLane && effectiveClass == CommandDurabilityDurable
			p.recordLaneAppendedWithClass(laneIdx, lsn, durableClass)
			if durableClass {
				p.storeMaxEmittedDurableLSN(lsn)
			}
			return lsn, flushAttempted, 0, nil
		}
		p.frontierMu.Lock()
		if lsn > p.maxAppendedLSN {
			p.maxAppendedLSN = lsn
		}
		p.frontierMu.Unlock()
		durableSync := !multiLane && effectiveClass == CommandDurabilityDurable
		if durableSync {
			p.storeMaxEmittedDurableLSN(lsn)
		}
		frontier := p.markLaneActiveLSNsSyncedWithClass(laneIdx, lsn, durableSync)
		return lsn, flushAttempted, frontier, nil
	}()
	if err != nil {
		return lsn, flushAttempted, err
	}
	if !syncWrite {
		if pErr := p.poisonedError(); pErr != nil {
			return lsn, flushAttempted, pErr
		}
		return lsn, flushAttempted, nil
	}
	if frontier < lsn || p.hasPendingRotatedPaths() {
		if err := p.ensureContiguousDurableFrontier(lsn); err != nil {
			return lsn, true, err
		}
	}
	if multiLane {
		if err := p.sealContiguousDurableBarrier(lsn); err != nil {
			return lsn, true, err
		}
	} else {
		p.frontierMu.Lock()
		if p.durableFrontier > p.sealedFrontier {
			p.sealedFrontier = p.durableFrontier
		}
		p.frontierMu.Unlock()
	}
	if pErr := p.poisonedError(); pErr != nil {
		return lsn, true, pErr
	}
	return lsn, true, nil
}

// Close closes every lane writer, any retained recovered-segment handles, the
// stable parent handle, and finally releases the shared JournalOwner lockfile
// once. Concurrent callers wait for completion and receive the same closeErr.
func (p *CommandJournalPool) Close() error {
	if p == nil {
		return nil
	}
	p.closeMu.Lock()
	if p.closing {
		for !p.closed {
			p.closeCond.Wait()
		}
		err := p.closeErr
		p.closeMu.Unlock()
		return err
	}
	p.closing = true
	p.closeMu.Unlock()

	p.markPoisoned(errors.New("commitlog: command journal pool closed"))

	var closeErrs []error
	for _, lane := range p.lanes {
		if lane != nil {
			if err := lane.Close(); err != nil {
				closeErrs = append(closeErrs, err)
			}
		}
	}
	p.frontierMu.Lock()
	remainingClosed := make([]*retainedClosedSegment, 0, len(p.closedHandles))
	for _, h := range p.closedHandles {
		if h != nil {
			remainingClosed = append(remainingClosed, h)
		}
	}
	p.closedHandles = nil
	p.pendingRotatedPaths = nil
	p.pendingRotatedCount.Store(0)
	p.frontierMu.Unlock()
	for _, h := range remainingClosed {
		if err := h.closeOnly(); err != nil {
			closeErrs = append(closeErrs, err)
		}
	}
	if p.stableParent != nil {
		if err := p.stableParent.Close(); err != nil {
			closeErrs = append(closeErrs, err)
		}
	}
	if p.owner != nil {
		if err := p.owner.Close(); err != nil {
			closeErrs = append(closeErrs, err)
		}
	}
	finalErr := errors.Join(closeErrs...)

	p.closeMu.Lock()
	p.closeErr = finalErr
	p.closed = true
	p.closeCond.Broadcast()
	p.closeMu.Unlock()
	return finalErr
}
