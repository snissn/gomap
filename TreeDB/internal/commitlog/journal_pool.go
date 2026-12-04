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
)

// ErrCommandJournalPoolPoisoned is returned by a multi-lane CommandJournalPool
// after an unrecoverable append/rollback/sync failure forces fail-closed
// recovery.
var ErrCommandJournalPoolPoisoned = errors.New("commitlog: command journal pool poisoned")

// ErrCommandWALMissingLSN is returned when reopening a multi-lane command WAL
// detects a non-contiguous LSN gap above the caller's InitialLSN horizon.
var ErrCommandWALMissingLSN = errors.New("commitlog: missing command WAL lsn in multi-lane recovery")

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
}

type poolLSNState uint8

const (
	poolLSNStateRelaxed poolLSNState = iota + 1
	poolLSNStateSynced
)

type poolLSNEntry struct {
	lane        int
	state       poolLSNState
	segmentPath string // Non-empty for recovered closed/unconfigured segments synced via retained handle.
}

type retainedClosedSegment struct {
	mu     sync.Mutex
	path   string
	file   *os.File
	synced bool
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
	syncErr := r.file.Sync()
	closeErr := r.file.Close()
	r.file = nil
	if syncErr != nil {
		return errors.Join(syncErr, closeErr)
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

	closedHandles map[string]*retainedClosedSegment

	frontierMu      sync.Mutex
	frontierCond    *sync.Cond
	durableFrontier uint64
	sealedFrontier  uint64 // Highest contiguous LSN sealed by a durable barrier (or direct durable append when Lanes == 1).
	lsnStates       map[uint64]poolLSNEntry
	maxAppendedLSN  uint64
	poisoned        atomic.Bool
	poisonErr       error

	barrierMu sync.Mutex
	appendRW  sync.RWMutex // RLock for parallel payload appends; Lock briefly only while sealing a durable-prefix barrier.

	onFileSyncOnce sync.Once
	rotateCbMu     sync.Mutex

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

	scan, err := commandJournalPoolInitialScan(walDir, stableParent, activePaths, laneCount, opts.CommandJournalOptions)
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

	// Only the caller-supplied opts.InitialLSN is guaranteed durably synced;
	// any recovered suffix frames in (opts.InitialLSN, observedMaxLSN] remain
	// tracked as unsynced until explicitly fsynced via their retained handles.
	pool := &CommandJournalPool{
		owner:           owner,
		walDir:          walDir,
		stableParent:    stableParent,
		lanes:           make([]*CommandJournal, laneCount),
		closedHandles:   closedHandles,
		durableFrontier: opts.InitialLSN,
		sealedFrontier:  opts.InitialLSN,
		lsnStates:       make(map[uint64]poolLSNEntry, len(scan.unsyncedSuffix)),
		maxAppendedLSN:  seedLSN,
	}
	for lsn, ref := range scan.unsyncedSuffix {
		if lsn > opts.InitialLSN {
			pool.lsnStates[lsn] = poolLSNEntry{
				lane:        ref.lane,
				state:       poolLSNStateRelaxed,
				segmentPath: ref.closedPath,
			}
		}
	}
	pool.frontierCond = sync.NewCond(&pool.frontierMu)
	pool.closeCond = sync.NewCond(&pool.closeMu)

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
		if scannedID, hadExisting := scan.activeIdentityByLane[lane]; hadExisting {
			snap, snapErr := j.CaptureCleanupSnapshot()
			if snapErr != nil {
				return failOpen(fmt.Errorf("commitlog: verify opened active lane %d identity: %w", lane, snapErr), pool.lanes[:lane+1])
			}
			// On Linux, opening a zero-byte empty segment promotes it in place
			// to a fresh fixed-WAL container via atomic rename; in all other
			// cases the opened writer must hold the exact scanned inode.
			promotedEmptyFixed := scan.activeLogicalSizeByLane[lane] == 0 && snap.FixedContainer && snap.ActiveBytes == 0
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
	observedMaxLSN          uint64
	activeMaxByLane         map[int]uint64
	activeIdentityByLane    map[int]rootpublication.StableIdentity
	activeLogicalSizeByLane map[int]int64
	unsyncedSuffix          map[uint64]poolSuffixLSNRef
	closedHandles           map[string]*retainedClosedSegment
}

// scanCommandSegmentV2FromFile scans a command segment strictly from the
// already-opened file handle using ReadCommandFrameV2 so classification,
// logical size, and subsequent fsync refer to the exact same physical inode
// and match production V2 recovery format rules (rejecting V1 and outer-compressed
// stream frames).
func scanCommandSegmentV2FromFile(f *os.File, opts Options, onLSN func(uint64) error) (maxLSN uint64, typed bool, completeEnd int64, logicalSize int64, err error) {
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return 0, false, 0, 0, err
	}
	info, err := f.Stat()
	if err != nil {
		return 0, false, 0, 0, err
	}
	r, err := NewReaderFromFileWithOptions(f, opts)
	if err != nil {
		return 0, false, 0, 0, err
	}
	defer r.Close()

	logicalSize = info.Size()
	if fixedSize, ok := r.FixedLogicalSize(); ok {
		logicalSize = fixedSize
	}
	if logicalSize == 0 {
		return 0, false, 0, 0, nil
	}

	var lastLSN uint64
	for {
		start, seekErr := r.Offset()
		if seekErr != nil {
			return 0, typed, completeEnd, logicalSize, seekErr
		}
		env, err := r.ReadCommandFrameV2()
		if err != nil {
			var partial *CommandWALIncompleteFrame
			if errors.As(err, &partial) {
				return 0, typed, completeEnd, logicalSize, fmt.Errorf("%w: incomplete container requires global V2 recovery", ErrCorrupt)
			}
			if errors.Is(err, io.EOF) {
				return maxLSN, typed, start, logicalSize, nil
			}
			if errors.Is(err, io.ErrUnexpectedEOF) {
				return maxLSN, typed, start, logicalSize, nil
			}
			if errors.Is(err, ErrCommandWALLegacyPayload) && !typed {
				return 0, false, completeEnd, logicalSize, err
			}
			return 0, typed, completeEnd, logicalSize, err
		}
		if lastLSN != 0 && env.LSN <= lastLSN {
			return 0, true, completeEnd, logicalSize, ErrCommandWALDuplicateLSN
		}
		lastLSN = env.LSN
		typed = true
		if onLSN != nil {
			if err := onLSN(env.LSN); err != nil {
				return 0, typed, completeEnd, logicalSize, err
			}
		}
		if env.LSN > maxLSN {
			maxLSN = env.LSN
		}
		completeEnd, err = r.Offset()
		if err != nil {
			return 0, typed, completeEnd, logicalSize, err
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
	opts CommandJournalOptions,
) (poolInitialScanResult, error) {
	res := poolInitialScanResult{
		observedMaxLSN:          opts.InitialLSN,
		activeMaxByLane:         make(map[int]uint64, len(activePaths)),
		activeIdentityByLane:    make(map[int]rootpublication.StableIdentity, len(activePaths)),
		activeLogicalSizeByLane: make(map[int]int64, len(activePaths)),
		unsyncedSuffix:          make(map[uint64]poolSuffixLSNRef),
		closedHandles:           make(map[string]*retainedClosedSegment),
	}
	cleanupHandles := func() {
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
		if closedPath != "" {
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
		maxLSN, typed, completeEnd, logicalSize, err := scanCommandSegmentV2FromFile(segFile, Options{MaxSegmentSize: opts.MaxSegmentSize}, func(lsn uint64) error {
			if _, exists := seenLSNs[lsn]; exists {
				return ErrCommandWALDuplicateLSN
			}
			lane := seg.lane
			if !configuredLane {
				lane = -1
			}
			seenLSNs[lsn] = poolSuffixLSNRef{lane: lane, closedPath: closedPath}
			if lsn > opts.InitialLSN {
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
		if completeEnd < logicalSize {
			_ = segFile.Close()
			cleanupHandles()
			return res, fmt.Errorf("commitlog: incomplete command journal segment %s: valid=%d size=%d", seg.name, completeEnd, logicalSize)
		}
		if closedPath != "" && hasSuffixLSN {
			res.closedHandles[closedPath] = &retainedClosedSegment{path: closedPath, file: segFile}
		} else {
			_ = segFile.Close()
		}
		if typed && maxLSN > res.observedMaxLSN {
			res.observedMaxLSN = maxLSN
		}
		if isTargetActive {
			res.activeLogicalSizeByLane[targetLane] = logicalSize
			if typed && maxLSN > res.activeMaxByLane[targetLane] {
				res.activeMaxByLane[targetLane] = maxLSN
			}
		}
	}
	// Globally validate that every LSN in (InitialLSN, observedMaxLSN] is present
	// with zero holes so a non-tail failure or missing lane fails closed.
	for lsn := opts.InitialLSN + 1; lsn <= res.observedMaxLSN; lsn++ {
		ref, ok := seenLSNs[lsn]
		if !ok {
			cleanupHandles()
			return res, fmt.Errorf("%w: missing lsn=%d (initial=%d max=%d)", ErrCommandWALMissingLSN, lsn, opts.InitialLSN, res.observedMaxLSN)
		}
		res.unsyncedSuffix[lsn] = ref
		if lsn == ^uint64(0) {
			break
		}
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

// AppendedLSN returns the highest LSN appended across all lanes in the pool.
func (p *CommandJournalPool) AppendedLSN() uint64 {
	if p == nil {
		return 0
	}
	p.frontierMu.Lock()
	v := p.maxAppendedLSN
	p.frontierMu.Unlock()
	return v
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
		delete(p.lsnStates, next)
		p.durableFrontier = next
	}
	p.frontierCond.Broadcast()
}

func (p *CommandJournalPool) recordLaneAppended(laneIdx int, lsn uint64) {
	p.frontierMu.Lock()
	if lsn > p.maxAppendedLSN {
		p.maxAppendedLSN = lsn
	}
	if lsn > p.durableFrontier {
		if cur, exists := p.lsnStates[lsn]; !exists || cur.state != poolLSNStateSynced {
			p.lsnStates[lsn] = poolLSNEntry{lane: laneIdx, state: poolLSNStateRelaxed}
		}
	}
	p.frontierCond.Broadcast()
	p.frontierMu.Unlock()
}

func (p *CommandJournalPool) markLaneActiveLSNsSynced(laneIdx int, upToLSN uint64) uint64 {
	p.frontierMu.Lock()
	for lsn, entry := range p.lsnStates {
		if entry.lane == laneIdx && entry.segmentPath == "" && lsn <= upToLSN {
			entry.state = poolLSNStateSynced
			p.lsnStates[lsn] = entry
		}
	}
	if upToLSN > p.durableFrontier {
		if cur, exists := p.lsnStates[upToLSN]; !exists || (cur.lane == laneIdx && cur.segmentPath == "") {
			p.lsnStates[upToLSN] = poolLSNEntry{lane: laneIdx, state: poolLSNStateSynced}
		}
	}
	p.advanceFrontierLocked()
	frontier := p.durableFrontier
	p.frontierMu.Unlock()
	return frontier
}

func (p *CommandJournalPool) markClosedSegmentSynced(closedPath string) {
	p.frontierMu.Lock()
	for lsn, entry := range p.lsnStates {
		if entry.segmentPath == closedPath {
			entry.state = poolLSNStateSynced
			entry.segmentPath = ""
			p.lsnStates[lsn] = entry
		}
	}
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
		// In multi-lane mode, ALWAYS emit payload frames as Relaxed (whether
		// syncWrite is true or false) so a crash before sibling lower-LSN lanes
		// finish syncing never leaves a Durable frame above an LSN hole;
		// sealContiguousDurableBarrier seals the contiguous prefix after all
		// predecessor LSNs are durably on disk.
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
	if _, err := prepareCommandFrameV2EncodingWithTrust(probe, opts.TrustedPayload); err != nil {
		return 0, false, err
	}

	// On a single-lane pool reopened after a multi-lane WAL, sync any recovered
	// unsynced predecessors on retired lanes BEFORE emitting a new durable frame
	// so the durable frame never establishes a recovery horizon above unsynced data.
	if !multiLane && (syncWrite || writeEnv.DurabilityClass == CommandDurabilityDurable) {
		if appLSN := p.AppendedLSN(); p.DurableFrontier() < appLSN {
			if err := p.ensureContiguousDurableFrontier(appLSN); err != nil {
				return 0, false, err
			}
		}
	}

	j := p.lanes[laneIdx]
	if multiLane {
		p.appendRW.RLock()
		if err := p.poisonedError(); err != nil {
			p.appendRW.RUnlock()
			return 0, false, err
		}
	}
	lsn, fixedFlushDeferred, err := j.AppendCommandObservedWithOptionsAndFlush(writeEnv, opts, syncWrite, beforeAppend, afterAppend)
	if err != nil {
		// Poison BEFORE releasing appendRW.RUnlock() so a waiting barrier can
		// never acquire appendRW.Lock() and overtake a failed reservation.
		if lsn != 0 || errors.Is(err, ErrCommandWALNonTailRollback) {
			p.markPoisoned(err)
		}
		if multiLane {
			p.appendRW.RUnlock()
		}
		return lsn, fixedFlushDeferred, err
	}
	if !syncWrite {
		p.recordLaneAppended(laneIdx, lsn)
		if multiLane {
			p.appendRW.RUnlock()
		}
		if pErr := p.poisonedError(); pErr != nil {
			return lsn, fixedFlushDeferred, pErr
		}
		return lsn, fixedFlushDeferred, nil
	}
	p.frontierMu.Lock()
	if lsn > p.maxAppendedLSN {
		p.maxAppendedLSN = lsn
	}
	p.frontierMu.Unlock()
	frontier := p.markLaneActiveLSNsSynced(laneIdx, lsn)
	if multiLane {
		p.appendRW.RUnlock()
	}
	if frontier < lsn {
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

// sealContiguousDurableBarrier emits a coalesced durable-prefix barrier on lane
// 0 once all LSNs <= targetLSN are synced on disk. Concurrent durable writers
// whose targetLSN is already covered by sealedFrontier share the barrier with
// zero extra fsyncs.
func (p *CommandJournalPool) sealContiguousDurableBarrier(targetLSN uint64) error {
	p.frontierMu.Lock()
	if p.sealedFrontier >= targetLSN {
		p.frontierMu.Unlock()
		return p.poisonedError()
	}
	p.frontierMu.Unlock()

	p.barrierMu.Lock()
	defer p.barrierMu.Unlock()

	if err := p.poisonedError(); err != nil {
		return err
	}
	p.frontierMu.Lock()
	if p.sealedFrontier >= targetLSN {
		p.frontierMu.Unlock()
		return nil
	}
	p.frontierMu.Unlock()

	// Quiesce new payload reservations via appendRW.Lock() and flush every
	// unsynced relaxed LSN across all lanes BEFORE reserving or writing the
	// durable barrier frame, guaranteeing 100% of predecessors (< barrierLSN)
	// are already durably on disk before the barrier bytes can reach disk.
	p.appendRW.Lock()
	defer p.appendRW.Unlock()

	if err := p.poisonedError(); err != nil {
		return err
	}
	p.frontierMu.Lock()
	if p.sealedFrontier >= targetLSN {
		p.frontierMu.Unlock()
		return nil
	}
	preBarrierTarget := p.maxAppendedLSN
	p.frontierMu.Unlock()

	if preBarrierTarget > p.DurableFrontier() {
		if err := p.ensureContiguousDurableFrontier(preBarrierTarget); err != nil {
			return err
		}
	}

	barrierEnv := CommandEnvelope{
		Version:         CommandFrameVersionV2,
		DurabilityClass: CommandDurabilityDurable,
		Kind:            CommandKindDurablePrefixBarrier,
		Scope:           CommandScopeSystem,
		PayloadFormat:   PayloadFormatDurablePrefixBarrierV1,
	}
	barrierLSN, _, err := p.lanes[0].AppendCommandObservedWithOptionsAndFlush(
		barrierEnv,
		CommandAppendOptions{ImmutableHooks: true, TrustedPayload: true},
		true,
		nil,
		defaultReleaseStableRotations,
	)
	if err != nil {
		p.markPoisoned(err)
		return p.poisonedError()
	}
	p.frontierMu.Lock()
	if barrierLSN > p.maxAppendedLSN {
		p.maxAppendedLSN = barrierLSN
	}
	p.frontierMu.Unlock()
	p.markLaneActiveLSNsSynced(0, barrierLSN)
	p.frontierMu.Lock()
	if barrierLSN > p.sealedFrontier {
		p.sealedFrontier = barrierLSN
	}
	p.frontierMu.Unlock()
	return p.poisonedError()
}

// ensureContiguousDurableFrontier advances durableFrontier to at least targetLSN
// without ever depending on LSNs > targetLSN.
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
		if p.durableFrontier >= targetLSN {
			p.frontierMu.Unlock()
			return nil
		}
		next := p.durableFrontier + 1
		entry, known := p.lsnStates[next]
		if known && entry.state == poolLSNStateRelaxed {
			if entry.segmentPath != "" {
				closedPath := entry.segmentPath
				handle := p.closedHandles[closedPath]
				p.frontierMu.Unlock()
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
				continue
			}
			laneToFlush := entry.lane
			snapLSN := next
			for lsn, e := range p.lsnStates {
				if e.lane == laneToFlush && e.segmentPath == "" && lsn > snapLSN {
					snapLSN = lsn
				}
			}
			p.frontierMu.Unlock()
			if err := p.lanes[laneToFlush].FlushObserved(true); err != nil {
				p.markPoisoned(err)
				return p.poisonedError()
			}
			p.markLaneActiveLSNsSynced(laneToFlush, snapLSN)
			continue
		}
		p.frontierCond.Wait()
		p.frontierMu.Unlock()
	}
}

// FlushObserved flushes (and when syncWrite is true, fsyncs) all lanes and any
// recovered closed/unconfigured suffix segments via their retained handles.
func (p *CommandJournalPool) FlushObserved(syncWrite bool) error {
	if p == nil {
		return nil
	}
	if err := p.poisonedError(); err != nil {
		return err
	}
	p.frontierMu.Lock()
	snapByLane := make([]uint64, len(p.lanes))
	closedPaths := make([]string, 0)
	seenClosed := make(map[string]struct{})
	for lsn, entry := range p.lsnStates {
		if entry.segmentPath != "" {
			if _, ok := seenClosed[entry.segmentPath]; !ok {
				seenClosed[entry.segmentPath] = struct{}{}
				closedPaths = append(closedPaths, entry.segmentPath)
			}
			continue
		}
		if entry.lane >= 0 && entry.lane < len(p.lanes) && lsn > snapByLane[entry.lane] {
			snapByLane[entry.lane] = lsn
		}
	}
	p.frontierMu.Unlock()

	if syncWrite && len(closedPaths) > 0 {
		for _, closedPath := range closedPaths {
			handle := p.closedHandles[closedPath]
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
		if syncWrite && snapByLane[0] > 0 {
			p.markLaneActiveLSNsSynced(0, snapByLane[0])
		}
		return p.poisonedError()
	}

	errs := make([]error, len(p.lanes))
	var wg sync.WaitGroup
	wg.Add(len(p.lanes))
	for i, lane := range p.lanes {
		go func(idx int, j *CommandJournal) {
			defer wg.Done()
			if err := j.FlushObserved(syncWrite); err != nil {
				errs[idx] = err
			}
		}(i, lane)
	}
	wg.Wait()
	if joined := errors.Join(errs...); joined != nil {
		p.markPoisoned(joined)
		return p.poisonedError()
	}
	if syncWrite {
		p.frontierMu.Lock()
		for lsn, entry := range p.lsnStates {
			if entry.segmentPath == "" && entry.lane >= 0 && entry.lane < len(snapByLane) && lsn <= snapByLane[entry.lane] {
				entry.state = poolLSNStateSynced
				p.lsnStates[lsn] = entry
			}
		}
		p.advanceFrontierLocked()
		p.frontierMu.Unlock()
	}
	return p.poisonedError()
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
	for _, h := range p.closedHandles {
		if h != nil {
			if err := h.closeOnly(); err != nil {
				closeErrs = append(closeErrs, err)
			}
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
