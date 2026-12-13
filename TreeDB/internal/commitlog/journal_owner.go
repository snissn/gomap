package commitlog

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sys/cpu"

	"github.com/snissn/gomap/TreeDB/internal/crypto"
	"github.com/snissn/gomap/TreeDB/internal/durabilitycut"
	"github.com/snissn/gomap/TreeDB/internal/lockfile"
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
	"github.com/snissn/gomap/TreeDB/internal/stableio"
)

type JournalOwner struct {
	lock      *lockfile.Lock
	mu        sync.Mutex
	nextLSN   uint64
	exhausted bool

	// Cache-line-isolated lock-free single-LSN reservation cursor.
	// Invariant: fastNext == 0 (slow path under o.mu) or 1 <= fastNext < MaxUint64
	// (owner is open, unexhausted, and fastNext is the authoritative next LSN).
	_        cpu.CacheLinePad
	fastNext atomic.Uint64
	_        cpu.CacheLinePad
}

func (o *JournalOwner) freezeFastNextLocked() {
	if v := o.fastNext.Swap(0); v != 0 {
		o.nextLSN = v
	}
}

func (o *JournalOwner) publishFastNextLocked() {
	if o.lock != nil && !o.exhausted && o.nextLSN != 0 && o.nextLSN < ^uint64(0) {
		o.fastNext.Store(o.nextLSN)
	} else {
		o.fastNext.Store(0)
	}
}

func (o *JournalOwner) nextLSNValue(requireOpen bool) uint64 {
	if o == nil {
		return 0
	}
	if v := o.fastNext.Load(); v != 0 {
		return v
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	o.freezeFastNextLocked()
	defer o.publishFastNextLocked()
	if requireOpen && (o.lock == nil || o.exhausted) {
		return 0
	}
	return o.nextLSN
}

func (o *JournalOwner) appendedLSNValue() uint64 {
	if o == nil {
		return 0
	}
	if v := o.fastNext.Load(); v != 0 {
		return v - 1
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	o.freezeFastNextLocked()
	defer o.publishFastNextLocked()
	if o.exhausted {
		return ^uint64(0)
	}
	if o.nextLSN == 0 {
		return 0
	}
	return o.nextLSN - 1
}

func AcquireJournalOwner(dir string) (*JournalOwner, error) {
	return AcquireJournalOwnerWithOptions(dir, JournalOwnerOptions{})
}

type JournalOwnerOptions struct {
	// InitialLSN is the highest durable/applied LSN known by the caller. The
	// first reserved LSN is InitialLSN+1. InitialLSN==MaxUint64 is rejected
	// because there is no next LSN; InitialLSN==MaxUint64-1 is valid and permits
	// reserving the final MaxUint64 LSN exactly once.
	InitialLSN uint64
}

const MaxCommandJournalLane = 1023

func AcquireJournalOwnerWithOptions(dir string, opts JournalOwnerOptions) (*JournalOwner, error) {
	if dir == "" {
		return nil, errors.New("commitlog: journal owner dir required")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	lock, err := lockfile.Acquire(filepath.Join(dir, "command-wal-journal-owner.lock"))
	if err != nil {
		if errors.Is(err, lockfile.ErrLocked) {
			return nil, fmt.Errorf("%w: %v", ErrJournalOwnerExists, err)
		}
		return nil, err
	}
	if opts.InitialLSN == ^uint64(0) {
		_ = lock.Close()
		return nil, errors.New("commitlog: journal owner lsn space exhausted")
	}
	owner := &JournalOwner{lock: lock, nextLSN: opts.InitialLSN + 1}
	owner.publishFastNextLocked()
	return owner, nil
}

// reserveLSN reserves one LSN from this owner. Only CommandJournal should call
// this directly because failed appends rely on tail-only rollback. Reserving
// MaxUint64 is legal exactly once; rollbackReservedLSN reopens that final LSN
// for one retry if the append fails after the reservation.
func (o *JournalOwner) reserveLSN() (uint64, error) {
	if o == nil {
		return 0, errors.New("commitlog: journal owner is closed")
	}
	for {
		cur := o.fastNext.Load()
		if cur == 0 || cur >= ^uint64(0)-1 {
			break
		}
		if o.fastNext.CompareAndSwap(cur, cur+1) {
			return cur, nil
		}
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	o.freezeFastNextLocked()
	defer o.publishFastNextLocked()
	first, _, err := o.reserveLSNRangeLocked(1)
	return first, err
}

func (o *JournalOwner) rollbackReservedLSN(lsn uint64) error {
	if o == nil {
		return errors.New("commitlog: journal owner is closed")
	}
	if lsn == 0 {
		return errors.New("commitlog: cannot rollback zero lsn")
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	o.freezeFastNextLocked()
	defer o.publishFastNextLocked()
	return o.rollbackReservedLSNSerialized(lsn)
}

// ErrCommandWALNonTailRollback is returned when a failed append cannot roll
// back its reserved LSN because another lane already reserved a higher LSN.
var ErrCommandWALNonTailRollback = errors.New("commitlog: cannot rollback non-tail lsn")

// rollbackReservedLSNSerialized rolls back the tail LSN. Callers must serialize
// owner access by holding either o.mu (direct JournalOwner callers) or the
// owning CommandJournal's mutex when the owner is private to that journal.
func (o *JournalOwner) rollbackReservedLSNSerialized(lsn uint64) error {
	if o.lock == nil {
		return errors.New("commitlog: journal owner is closed")
	}
	if lsn == ^uint64(0) {
		if !o.exhausted {
			return fmt.Errorf("%w %d", ErrCommandWALNonTailRollback, lsn)
		}
		// Re-open the final LSN for exactly one retry. A subsequent single-LSN
		// reservation may reuse MaxUint64; larger ranges still fail exhausted.
		o.exhausted = false
		o.nextLSN = lsn
		return nil
	}
	if o.exhausted || o.nextLSN != lsn+1 {
		return fmt.Errorf("%w %d", ErrCommandWALNonTailRollback, lsn)
	}
	o.nextLSN = lsn
	return nil
}

// reserveLSNRange reserves a contiguous LSN range from this owner. As with
// reserveLSN, callers must not interleave direct reservations with a
// CommandJournal that depends on tail-only rollback for failed appends.
func (o *JournalOwner) reserveLSNRange(count uint64) (first uint64, last uint64, err error) {
	if o == nil {
		return 0, 0, errors.New("commitlog: journal owner is closed")
	}
	if count == 0 {
		return 0, 0, errors.New("commitlog: journal owner lsn range is empty")
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	o.freezeFastNextLocked()
	defer o.publishFastNextLocked()
	return o.reserveLSNRangeLocked(count)
}

func (o *JournalOwner) reserveLSNRangeLocked(count uint64) (first uint64, last uint64, err error) {
	if o == nil {
		return 0, 0, errors.New("commitlog: journal owner is closed")
	}
	if count == 0 {
		return 0, 0, errors.New("commitlog: journal owner lsn range is empty")
	}
	if o.lock == nil {
		return 0, 0, errors.New("commitlog: journal owner is closed")
	}
	if o.exhausted {
		return 0, 0, errors.New("commitlog: journal owner lsn space exhausted")
	}
	first = o.nextLSN
	if first == 0 || count-1 > ^uint64(0)-first {
		return 0, 0, errors.New("commitlog: journal owner lsn space exhausted")
	}
	last = first + count - 1
	if last == ^uint64(0) {
		o.exhausted = true
	} else {
		o.nextLSN = last + 1
	}
	return first, last, nil
}

func (o *JournalOwner) Close() error {
	if o == nil {
		return nil
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	o.freezeFastNextLocked()
	if o.lock == nil {
		return nil
	}
	lock := o.lock
	o.lock = nil
	return lock.Close()
}

type CommandJournalOptions struct {
	// Lane selects the command WAL lane and must be in [0, MaxCommandJournalLane].
	// Lanes are encoded in decimal segment names, but command WAL is designed
	// around a small configured lane set rather than unbounded dynamic lanes.
	Lane int
	// SegmentSeq selects the segment sequence to append to. Zero means append to
	// the latest existing segment for Lane, or segment 1 when the lane is empty.
	// Explicitly naming the current latest segment appends to its tail. Callers
	// that want rotation must choose the next sequence explicitly.
	// Explicit sequences behind the current lane tail are rejected because they
	// would place newer LSNs before older segments in segment-ordered replay.
	SegmentSeq uint64
	// MaxSegmentSize caps individual command frame payloads; zero uses the
	// commitlog default.
	MaxSegmentSize int64
	// SegmentTargetBytes is the active command-WAL segment file-size target.
	// When >0, appends that would make a non-empty active segment exceed this
	// target rotate to the next lane segment before reserving an LSN. The target
	// is independent from MaxSegmentSize, which remains a per-frame safety cap.
	SegmentTargetBytes int64
	// PreferExt4Stream selects a stream for fresh segments on Linux ext4.
	// The existing container always controls how occupied segments are opened.
	PreferExt4Stream bool
	// BufferSize controls this command journal's buffered writer size. Zero
	// uses the commitlog default.
	BufferSize int
	// DeferredCommandBufferSize caps the writer-owned buffer used to finalize
	// trusted public command frames at flush/sync boundaries.
	DeferredCommandBufferSize int
	// DeferredCommandBufferRetainSize bounds retained command buffer capacity
	// after flush. Zero keeps the writer default.
	DeferredCommandBufferRetainSize int
	// Compress enables commitlog frame compression.
	Compress bool
	// Cipher optionally encrypts command-WAL frames after optional compression.
	Cipher *crypto.FrameCipher
	// OnSegmentRotated is called after a successful active segment rotation with
	// the closed segment bytes, including writer-buffered command frames flushed
	// by the rotation. The callback runs while the journal mutex is held and must
	// not re-enter the journal.
	OnSegmentRotated func(closedBytes int64)
	// OnFileSyncError marks the caller's recovery-required state at the first
	// file-sync failure or ambiguous successor handoff, before another sync
	// can proceed. It must never block or reenter the journal.
	OnFileSyncError func()
	// InitialLSN is the highest already-applied/durable command LSN. CommandJournal
	// scans existing frames while holding the owner lock and advances reservation
	// to max(InitialLSN, observed frame LSN)+1.
	InitialLSN uint64
	// CaptureStableResources makes automatic size rotations retain the exact
	// closed and successor segment handles for later root publication. Callers
	// drain ownership with TakePendingStableRotations.
	CaptureStableResources bool
}

type CommandJournal struct {
	mu                          sync.Mutex
	fileSync                    journalFileSync
	closing                     bool
	closed                      bool
	closeErr                    error
	fixedAhead                  *fixedWALAheadSlot
	fixedAheadWorkers           int
	fixedAheadGeneration        uint64
	fixedAheadErr               error
	bulkStreamSmallPointStreak  int
	pendingCheckpointReserveSeq uint64
	syncPins                    int
	syncCond                    *sync.Cond
	capturedFile                *capturedJournalFile
	owner                       *JournalOwner
	sharedOwner                 bool
	writer                      *Writer
	walDir                      string
	root                        string // Immutable lexical witness root; retained handles own resource identity.
	path                        string
	lane                        int
	segmentSeq                  uint64
	activeSegmentMaxLSN         uint64
	activeSummary               activeSegmentSummaryTracker
	sealedSummaries             sealedCommandWALSummaryCache
	cleanupEpoch                uint64
	namespaceGeneration         uint64
	segmentTargetBytes          int64
	onSegmentRotated            func(closedBytes int64)
	canDeferSharedRotation      func() bool
	onDeferredSharedRotation    func(closedPath string, file *os.File, pendingMmap *fixedWALPendingMmapSync) error
	stableParent                *os.File
	stableParentErr             error
	captureStableResources      bool
	rotationDebt                rotationDebtRegistration
	pendingStableRotations      []*CommandJournalStableRotation
	pendingStableSuccessor      *pendingCommandWALSuccessor
	stableResourcePins          *rootpublication.IdentityPinRegistry
	advisoryActiveBytesCached   int64 // guarded by mu; avoids redundant atomic stores

	// Cache-line-isolated advisory active-bytes mirror so concurrent
	// TryActiveBytes() pressure samplers read lock-free without false-sharing
	// against mu or hot append fields.
	_                   cpu.CacheLinePad
	advisoryActiveBytes atomic.Int64
	_                   cpu.CacheLinePad
}

// CommandJournalCleanupSnapshot captures the monotonic append/rotation
// namespace state that ordinary WAL cleanup must revalidate immediately before
// deletion. StableIdentity is captured from the exact active writer handle.
type CommandJournalCleanupSnapshot struct {
	CleanupEpoch          uint64
	NamespaceGeneration   uint64
	Lane                  int
	SegmentSeq            uint64
	ActiveSegmentMaxLSN   uint64
	ActiveBytes           int64
	ActivePath            string
	ActiveIdentity        rootpublication.StableIdentity
	FixedContainer        bool
	PendingStableRotation int
	PendingSuccessor      bool
}

var ErrCommandWALCleanupSnapshotStale = errors.New("commitlog: command WAL cleanup snapshot stale")

type pendingCommandWALSuccessor struct {
	parent          *os.File
	file            *os.File
	path            string
	seq             uint64
	observerEmitted bool
	failStop        bool
}

var errCommandJournalStableRotationFailStop = fmt.Errorf(
	"%w: command-WAL journal stopped after old-writer close failure",
	rootpublication.ErrResourceOwnership,
)

type CommandJournalAppendFlushTiming struct {
	Append time.Duration
	Flush  time.Duration
}

func CommandSegmentName(lane int, seq uint64) string {
	return fmt.Sprintf("commit-l%d-%06d.log", lane, seq)
}

// IsCommandSegmentName reports whether name matches the command WAL segment
// naming grammar used by CommandSegmentName.
func IsCommandSegmentName(name string) bool {
	_, _, ok := parseCommandSegmentName(name)
	return ok
}

func OpenCommandJournal(walDir string, opts CommandJournalOptions) (*CommandJournal, error) {
	return openCommandJournal(walDir, opts, true)
}

// openCommandJournal preserves the same journal lifecycle for explicit low-level
// fixed-container fixtures and production medium-selected writers.
func openCommandJournal(walDir string, opts CommandJournalOptions, productionMediumPolicy bool) (*CommandJournal, error) {
	return openCommandJournalWithOwner(walDir, nil, false, 0, opts, productionMediumPolicy)
}

// openCommandJournalWithOwner opens a single lane CommandJournal. When owner is
// non-nil (sharedOwner == true), the caller owns the JournalOwner lifecycle,
// orphan cleanup, and initial LSN seeding across all lanes in the pool, and
// provides the pre-scanned activeSegmentMaxLSN for this lane.
func openCommandJournalWithOwner(
	walDir string,
	owner *JournalOwner,
	sharedOwner bool,
	preScannedActiveMaxLSN uint64,
	opts CommandJournalOptions,
	productionMediumPolicy bool,
) (*CommandJournal, error) {
	if walDir == "" {
		return nil, errors.New("commitlog: command journal dir required")
	}
	if opts.Lane < 0 || opts.Lane > MaxCommandJournalLane {
		return nil, fmt.Errorf("commitlog: invalid command journal lane %d", opts.Lane)
	}
	budget, err := fixedWALPhysicalBudget(opts.SegmentTargetBytes)
	if err != nil {
		return nil, err
	}
	closeOwnerOnErr := func() {
		if !sharedOwner && owner != nil {
			_ = owner.Close()
		}
	}
	if !sharedOwner {
		owner, err = AcquireJournalOwnerWithOptions(walDir, JournalOwnerOptions{InitialLSN: opts.InitialLSN})
		if err != nil {
			return nil, err
		}
		if err := cleanupFixedWALAheadOrphan(walDir); err != nil {
			closeOwnerOnErr()
			return nil, fmt.Errorf("commitlog: clean private WAL ahead reserve: %w", err)
		}
	} else if owner == nil {
		return nil, errors.New("commitlog: shared journal owner required")
	}
	if opts.SegmentSeq == 0 {
		seq, err := commandJournalLatestSegmentSeq(walDir, opts.Lane)
		if err != nil {
			closeOwnerOnErr()
			return nil, err
		}
		opts.SegmentSeq = seq
	} else {
		latestSeq, err := commandJournalLatestSegmentSeq(walDir, opts.Lane)
		if err != nil {
			closeOwnerOnErr()
			return nil, err
		}
		if opts.SegmentSeq < latestSeq {
			closeOwnerOnErr()
			return nil, fmt.Errorf("%w: lane %d segment %d is behind latest segment %d", ErrCommandWALStaleSegment, opts.Lane, opts.SegmentSeq, latestSeq)
		}
	}
	path := filepath.Join(walDir, CommandSegmentName(opts.Lane, opts.SegmentSeq))
	activeSegmentMaxLSN := preScannedActiveMaxLSN
	if !sharedOwner {
		// The owner lock covers scan/truncate/seed so another writer cannot append
		// between max-LSN discovery and this journal's first reservation.
		initialLSN, scannedMaxLSN, err := commandJournalInitialLSN(walDir, path, opts)
		if err != nil {
			closeOwnerOnErr()
			return nil, err
		}
		if err := owner.seedInitialLSN(initialLSN); err != nil {
			closeOwnerOnErr()
			return nil, err
		}
		activeSegmentMaxLSN = scannedMaxLSN
	}
	initialCapacity := min(int64(fixedWALDefaultCapacity), budget)
	_, preOpenStatErr := os.Stat(path)
	initialInProcess := errors.Is(preOpenStatErr, os.ErrNotExist) && activeSegmentMaxLSN == 0
	writer, err := NewWriterWithOptions(path, Options{
		fixedCapacity:                   initialCapacity,
		productionMediumPolicy:          productionMediumPolicy,
		preferExt4Stream:                opts.PreferExt4Stream,
		MaxSegmentSize:                  opts.MaxSegmentSize,
		BufferSize:                      opts.BufferSize,
		DeferredCommandBufferSize:       opts.DeferredCommandBufferSize,
		DeferredCommandBufferRetainSize: opts.DeferredCommandBufferRetainSize,
		Compress:                        opts.Compress,
		Cipher:                          opts.Cipher,
		LaneID:                          uint32(opts.Lane),
		SegmentID:                       uint32(opts.SegmentSeq),
	})
	if err != nil {
		closeOwnerOnErr()
		return nil, err
	}
	if FixedWALCreationSupported() && opts.Cipher == nil {
		writer.fixedBudget = budget
	}
	writer.segmentSeq = opts.SegmentSeq
	stableParent, stableParentErr := captureStableCommandWALParent(walDir, writer.f)
	if opts.CaptureStableResources && stableParentErr != nil {
		_ = writer.Close()
		closeOwnerOnErr()
		return nil, fmt.Errorf("commitlog: capture stable command-WAL parent: %w", stableParentErr)
	}
	journal := &CommandJournal{
		fileSync:               journalFileSync{onError: opts.OnFileSyncError},
		owner:                  owner,
		sharedOwner:            sharedOwner,
		writer:                 writer,
		walDir:                 walDir,
		root:                   filepath.Dir(walDir),
		path:                   path,
		lane:                   opts.Lane,
		segmentSeq:             opts.SegmentSeq,
		activeSegmentMaxLSN:    activeSegmentMaxLSN,
		cleanupEpoch:           1,
		namespaceGeneration:    opts.SegmentSeq,
		segmentTargetBytes:     opts.SegmentTargetBytes,
		onSegmentRotated:       opts.OnSegmentRotated,
		stableParent:           stableParent,
		stableParentErr:        stableParentErr,
		captureStableResources: opts.CaptureStableResources,
		stableResourcePins:     rootpublication.NewIdentityPinRegistry(),
	}
	writer.journalFileSync = &journal.fileSync
	journal.activeSummary.reset(initialInProcess)
	journal.syncAdvisoryActiveBytesLocked()
	return journal, nil
}

func commandJournalInitialLSN(walDir, activePath string, opts CommandJournalOptions) (uint64, uint64, error) {
	initialLSN := opts.InitialLSN
	var activeMaxLSN uint64
	segments, err := commandJournalSegments(walDir, activePath)
	if err != nil {
		return 0, 0, err
	}
	seenLSNs := make(map[uint64]struct{})
	for _, seg := range segments {
		if seg.size == 0 {
			// Empty command segments contain no recoverable LSN and no torn typed
			// frame tail. NewWriterWithOptions opens them in append mode at offset 0.
			continue
		}
		maxLSN, typed, completeEnd, err := scanCommandSegmentSummary(seg.path, Options{
			MaxSegmentSize: opts.MaxSegmentSize,
			Cipher:         opts.Cipher,
			LaneID:         uint32(seg.lane),
			SegmentID:      uint32(seg.seq),
		}, func(lsn uint64) error {
			if _, exists := seenLSNs[lsn]; exists {
				return ErrCommandWALDuplicateLSN
			}
			seenLSNs[lsn] = struct{}{}
			return nil
		})
		if err != nil {
			if errors.Is(err, ErrCommandWALLegacyPayload) && !typed {
				if seg.active {
					return 0, 0, fmt.Errorf("commitlog: scan command journal segment %s: %w", filepath.Base(seg.path), ErrCommandWALLegacyPayload)
				}
				continue
			}
			return 0, 0, fmt.Errorf("commitlog: scan command journal segment %s: %w", filepath.Base(seg.path), err)
		}
		if completeEnd < seg.size {
			if !seg.active {
				return 0, 0, fmt.Errorf("commitlog: non-active command journal segment %s has incomplete tail", filepath.Base(seg.path))
			}
			if err := truncateCommandJournalTail(seg.path, completeEnd); err != nil {
				return 0, 0, err
			}
		}
		if typed && maxLSN > initialLSN {
			initialLSN = maxLSN
		}
		// Recovery treats the newest segment in each lane as an active
		// tail. Only the selected writer file owns this captured frontier.
		if seg.path == activePath && typed {
			activeMaxLSN = maxLSN
		}
	}
	return initialLSN, activeMaxLSN, nil
}

func commandJournalLatestSegmentSeq(walDir string, lane int) (uint64, error) {
	entries, err := os.ReadDir(walDir)
	if err != nil {
		if os.IsNotExist(err) {
			return 1, nil
		}
		return 0, err
	}
	var maxSeq uint64
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		entryLane, seq, ok := parseCommandSegmentName(entry.Name())
		if ok && entryLane == lane && seq > maxSeq {
			maxSeq = seq
		}
	}
	if maxSeq == 0 {
		return 1, nil
	}
	return maxSeq, nil
}

func (o *JournalOwner) seedInitialLSN(initialLSN uint64) error {
	if o == nil {
		return errors.New("commitlog: journal owner is closed")
	}
	if initialLSN == ^uint64(0) {
		return errors.New("commitlog: journal owner lsn space exhausted")
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	o.freezeFastNextLocked()
	defer o.publishFastNextLocked()
	if o.lock == nil {
		return errors.New("commitlog: journal owner is closed")
	}
	o.nextLSN = initialLSN + 1
	o.exhausted = false
	return nil
}

type commandJournalSegment struct {
	path   string
	lane   int
	seq    uint64
	size   int64
	active bool
}

func commandJournalSegments(walDir string, activePath string) ([]commandJournalSegment, error) {
	entries, err := os.ReadDir(walDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	activeLane, activeSeq, hasActivePath := parseCommandSegmentName(filepath.Base(activePath))
	segments := make([]commandJournalSegment, 0, len(entries))
	activeSeqByLane := make(map[int]uint64)
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		entryLane, seq, ok := parseCommandSegmentName(entry.Name())
		if !ok {
			continue
		}
		path := filepath.Join(walDir, entry.Name())
		_, err := entry.Info()
		if err != nil {
			return nil, err
		}
		file, e := os.Open(path)
		if e != nil {
			return nil, e
		}
		size, e := LogicalFileSize(file)
		_ = file.Close()
		if e != nil {
			return nil, e
		}
		segments = append(segments, commandJournalSegment{
			path: path,
			lane: entryLane,
			seq:  seq,
			size: size,
		})
		if seq > activeSeqByLane[entryLane] {
			activeSeqByLane[entryLane] = seq
		}
	}
	for i := range segments {
		seg := &segments[i]
		if hasActivePath && seg.lane == activeLane {
			seg.active = seg.seq == activeSeq
			continue
		}
		seg.active = seg.seq == activeSeqByLane[seg.lane]
	}
	sort.Slice(segments, func(i, j int) bool {
		if segments[i].lane != segments[j].lane {
			return segments[i].lane < segments[j].lane
		}
		if segments[i].seq != segments[j].seq {
			return segments[i].seq < segments[j].seq
		}
		return segments[i].path < segments[j].path
	})
	return segments, nil
}

func parseCommandSegmentName(name string) (lane int, seq uint64, ok bool) {
	if !strings.HasPrefix(name, "commit-l") || !strings.HasSuffix(name, ".log") {
		return 0, 0, false
	}
	rest := strings.TrimSuffix(strings.TrimPrefix(name, "commit-l"), ".log")
	parts := strings.SplitN(rest, "-", 2)
	if len(parts) != 2 {
		return 0, 0, false
	}
	lane, err := strconv.Atoi(parts[0])
	if err != nil || lane < 0 {
		return 0, 0, false
	}
	seq, err = strconv.ParseUint(parts[1], 10, 64)
	if err != nil || seq == 0 {
		return 0, 0, false
	}
	return lane, seq, true
}

func truncateCommandJournalTail(path string, size int64) error {
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	if err := TruncateLogicalFile(&f, size); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return syncDirFn(path)
}

// reserveLSNLocked reserves one LSN for CommandJournal append paths. Callers
// must hold j.mu. The owner mutex still protects owner state even though
// OpenCommandJournal keeps the owner private to this journal.
func (j *CommandJournal) reserveLSNLocked() (uint64, error) {
	if j == nil || j.owner == nil {
		return 0, errors.New("commitlog: command journal is closed")
	}
	if err := j.stableRotationFailStopErrorLocked(); err != nil {
		return 0, err
	}
	return j.owner.reserveLSN()
}

func (j *CommandJournal) maybeRotateForFrameLocked(frameSize int, syncCurrent bool) error {
	return j.maybeRotateForFrameLockedObserved(frameSize, syncCurrent, false)
}

func (j *CommandJournal) maybeRotateForFrameLockedObserved(frameSize int, syncCurrent, observe bool) error {
	return j.maybeRotateForFrameLockedObservedWithNamespaceDebt(frameSize, syncCurrent, false, false, observe)
}

func (j *CommandJournal) maybeRotateForFrameLockedObservedWithNamespaceDebt(frameSize int, syncCurrent, deferNamespace, relaxed, observe bool) error {
	if j == nil || j.writer == nil || frameSize <= 0 {
		return nil
	}
	if int64(frameSize) > int64(1<<63-1)-segmentHeaderSize {
		return ErrRecordTooLarge
	}
	total := int64(segmentHeaderSize) + int64(frameSize)
	activeBytes := j.writer.ActiveBytes()
	if err := j.writer.commandBufferError(); err != nil {
		return err
	}

	physicalFits := j.writer.fixedFitsAppend(total)
	logicalCrossing := j.segmentTargetBytes > 0 && activeBytes > 0 && (activeBytes >= j.segmentTargetBytes || total > j.segmentTargetBytes-activeBytes)
	returnToFixed := false
	if j.writer.fixed == nil && j.writer.containerSelection.bulkStream && !observe && j.writer.fixedBudget > 0 && FixedWALCreationSupported() {
		if total < fixedWALBulkStreamMinIncoming {
			j.bulkStreamSmallPointStreak++
			if j.bulkStreamSmallPointStreak >= 64 && activeBytes > 0 {
				returnToFixed = true
			}
		} else {
			j.bulkStreamSmallPointStreak = 0
		}
	} else {
		j.bulkStreamSmallPointStreak = 0
	}
	if !logicalCrossing && physicalFits && !returnToFixed {
		if j.segmentTargetBytes <= 0 || activeBytes+total < j.segmentTargetBytes {
			if err := j.maybeStartFixedWALAheadLocked(total, relaxed); err != nil {
				return j.writer.poisonCommandBuffer(err)
			}
		}
		return nil
	}
	j.bulkStreamSmallPointStreak = 0
	if err := j.requireNoPendingStableRotationLocked(); err != nil {
		return err
	}
	// Both successor routes must initialize the chosen empty file for this
	// atomic frame before installing it or issuing namespace/resource tokens.
	previousIncoming, previousReason, previousRelaxed := j.writer.fixedIncomingBytes, j.writer.fixedRotationReason, j.writer.fixedRelaxedRotation
	j.writer.fixedIncomingBytes = total
	j.writer.fixedRotationReason = fixedWALLogicalRotation
	j.writer.fixedRelaxedRotation = relaxed
	if returnToFixed {
		j.writer.fixedRotationReason = fixedWALForcedRotation
	} else if !physicalFits {
		j.writer.fixedRotationReason = fixedWALPressureRotation
	}
	defer func() {
		j.writer.fixedIncomingBytes = previousIncoming
		j.writer.fixedRotationReason = previousReason
		j.writer.fixedRelaxedRotation = previousRelaxed
	}()
	if j.captureStableResources {
		rotation, err := j.rotateActiveSegmentWithStableResourcesLocked(syncCurrent, deferNamespace, observe)
		if err != nil {
			return err
		}
		j.rotationDebt = rotationDebtRegistration{}
		if !syncCurrent && deferNamespace && j.writer.fixed == nil && j.writer.containerSelection.ext4Stream {
			j.rotationDebt = rotationDebtRegistration{previous: rotation.Closed, active: rotation.Active, writer: j.writer.f}
		}
		j.pendingStableRotations = append(j.pendingStableRotations, rotation)
		return nil
	}
	return j.rotateActiveSegmentLockedObserved(syncCurrent, observe)
}

func (j *CommandJournal) requireNoPendingStableRotationLocked() error {
	if err := j.stableRotationFailStopErrorLocked(); err != nil {
		return err
	}
	if len(j.pendingStableRotations) != 0 {
		return fmt.Errorf("%w: drain pending stable command-WAL rotation before rotating again", rootpublication.ErrResourceOwnership)
	}
	if j.pendingStableSuccessor != nil {
		return fmt.Errorf("%w: resolve pending stable command-WAL successor before rotating again", rootpublication.ErrResourceOwnership)
	}
	return nil
}

func (j *CommandJournal) stableRotationFailStopErrorLocked() error {
	if j != nil {
		if err := j.fileSync.err(); err != nil {
			return err
		}
		if err := j.fixedWALAheadErrorLocked(); err != nil {
			j.cancelFixedWALAheadLocked()
			return err
		}
	}
	if j != nil && j.writer != nil {
		if err := j.writer.commandBufferError(); err != nil {
			return err
		}
	}
	if j != nil && j.closing {
		return errors.New("commitlog: command journal is closed")
	}
	if j != nil && j.pendingStableSuccessor != nil && j.pendingStableSuccessor.failStop {
		return errCommandJournalStableRotationFailStop
	}
	return nil
}

func (j *CommandJournal) maybeRotateAfterOversizedFrameLocked(syncCurrent bool) error {
	if j == nil || j.writer == nil || j.segmentTargetBytes <= 0 {
		return nil
	}
	if j.writer.ActiveBytes() > j.segmentTargetBytes {
		return j.rotateActiveSegmentLocked(syncCurrent)
	}
	return nil
}

func (j *CommandJournal) rotateActiveSegmentLocked(syncCurrent bool) error {
	return j.rotateActiveSegmentLockedObserved(syncCurrent, false)
}

func (j *CommandJournal) rotateActiveSegmentLockedObserved(syncCurrent, observe bool) (retErr error) {
	if j == nil || j.writer == nil {
		return errors.New("commitlog: command journal is closed")
	}
	if err := j.requireNoPendingStableRotationLocked(); err != nil {
		return err
	}
	if j.segmentSeq == ^uint64(0) {
		return ErrCommandWALSegmentSeqExhausted
	}
	if w, reason, start := j.writer, j.writer.fixedRotationReason, time.Now(); w.fixed != nil {
		defer func() {
			if retErr == nil {
				w.fixedRotation.observeRotation(reason, time.Since(start))
			}
		}()
	}
	j.pendingCheckpointReserveSeq = 0
	nextSeq := j.segmentSeq + 1
	nextPath := filepath.Join(j.walDir, CommandSegmentName(j.lane, nextSeq))
	plan, err := j.writer.fixedSuccessorSizePlan()
	if err != nil {
		return err
	}
	ahead, err := j.takeFixedWALAheadLocked(plan)
	if err != nil {
		return j.writer.poisonCommandBuffer(err)
	}
	defer func() { retErr = errors.Join(retErr, j.disposeFixedWALAheadLocked(ahead)) }()
	closedSeq := j.segmentSeq
	closedBytes := j.writer.ActiveBytes()
	outcome, rotateErr := j.writer.rotateToWithSyncObservedAhead(nextPath, syncCurrent, j.root, observe, ahead)
	if !outcome.Installed {
		if outcome.SuccessorMayBeVisible {
			// Recovery may already see the canonical successor and classify the
			// predecessor as sealed. Stop appends until reopen selects the writer.
			return j.fileSync.recordFailure(rotateErr)
		}
		return rotateErr
	}
	if outcome.ClosedValid {
		j.publishSealedSummaryLocked(
			closedSeq,
			outcome.ClosedIdentity,
			outcome.ClosedFileSize,
			outcome.ClosedModTime,
			outcome.ClosedLogicalSize,
			outcome.ClosedFixed,
			outcome.ClosedEmptyFixed,
		)
	}
	j.activeSummary.reset(true)
	stableParent, stableParentErr := captureStableCommandWALParent(j.walDir, j.writer.f)
	oldStableParent := j.stableParent
	j.stableParent = stableParent
	j.stableParentErr = stableParentErr
	if closedBytes > 0 && j.onSegmentRotated != nil {
		j.onSegmentRotated(closedBytes)
	}
	j.segmentSeq = nextSeq
	j.writer.segmentSeq = nextSeq
	j.writer.SetAADIdentity(uint32(j.lane), uint32(nextSeq))
	j.path = nextPath
	if j.capturedFile != nil {
		j.releaseCapturedFileLocked(j.capturedFile)
		j.capturedFile = nil
	}
	j.activeSegmentMaxLSN = 0
	j.namespaceGeneration++
	j.cleanupEpoch++
	j.syncAdvisoryActiveBytesLocked()
	var closeParentErr error
	if oldStableParent != nil {
		closeParentErr = oldStableParent.Close()
	}
	if j.captureStableResources {
		return errors.Join(rotateErr, stableParentErr, closeParentErr)
	}
	return errors.Join(rotateErr, closeParentErr)
}

// RotateActiveSegment rotates the command WAL to the next segment. It is safe to
// call at checkpoint boundaries; appends are serialized by the journal mutex.
func (j *CommandJournal) RotateActiveSegment(syncCurrent bool) error {
	if j == nil {
		return nil
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	registered := j.rotationDebt
	j.rotationDebt = rotationDebtRegistration{}
	eligible := syncCurrent && registered.canSeal(j)
	if err := j.rotateActiveSegmentLockedObserved(syncCurrent, durabilitycut.Enabled()); err != nil {
		return err
	}
	if eligible && j.segmentSeq == registered.active.Generation()+1 && j.writer.f != nil &&
		j.writer.fixed == nil && j.writer.containerSelection.ext4Stream {
		registered.writer = j.writer.f
		registered.sealed = true
		j.rotationDebt = registered
	}
	return nil
}

// The journal borrows these registration identities without owning a resource
// reference. The original debt owner remains responsible for both releases.
// Only the same journal can certify the exact active registration by sealing
// the writer file from which the token was constructed.
type rotationDebtRegistration struct {
	previous, active *rootpublication.StableResourceToken
	writer           *os.File
	sealed           bool
}

func (r rotationDebtRegistration) canSeal(j *CommandJournal) bool {
	if r.active == nil || r.sealed || j.writer == nil || j.writer.f == nil || j.writer.f != r.writer ||
		j.writer.fixed != nil || !j.writer.containerSelection.ext4Stream || j.segmentSeq != r.active.Generation() {
		return false
	}
	need := r.active.Frontier()
	bytes := j.writer.StableBytes()
	return bytes > 0 && need.Bytes > 0 && need.Bytes <= uint64(bytes) && need.MaxLSN > 0 &&
		need.MaxLSN <= j.activeSegmentMaxLSN && need.RIDCount == 0
}

// SealedRotationDebt is transient evidence for automatic checkpoint maintenance.
// It owns no file descriptors and conveys no authority over namespace, current
// writer sync, durable markers, WAL publication or retirement.
type SealedRotationDebt struct {
	journal      *CommandJournal
	registration rotationDebtRegistration
}

func (j *CommandJournal) hasSealedRotationDebt(r rotationDebtRegistration) bool {
	return r.sealed && j.rotationDebt == r && !j.closing && j.writer != nil && j.writer.f != nil &&
		j.writer.f == r.writer && j.writer.fixed == nil && j.writer.containerSelection.ext4Stream &&
		j.segmentSeq == r.active.Generation()+1
}

// SealedDebtForMaintenance returns a checked volume of the current successor.
// A busy or replaced journal declines this optional optimization.
func (j *CommandJournal) SealedDebtForMaintenance() (SealedRotationDebt, rootpublication.StableIdentity) {
	if j == nil || !j.mu.TryLock() {
		return SealedRotationDebt{}, rootpublication.StableIdentity{}
	}
	defer j.mu.Unlock()
	r := j.rotationDebt
	if !j.hasSealedRotationDebt(r) {
		return SealedRotationDebt{}, rootpublication.StableIdentity{}
	}
	volume, err := rootpublication.StableIdentityFromFile(j.writer.f)
	old := r.active.Identity()
	if err != nil || old.Platform != volume.Platform || old.VolumeID != volume.VolumeID {
		return SealedRotationDebt{}, rootpublication.StableIdentity{}
	}
	return SealedRotationDebt{journal: j, registration: r}, volume
}

// Covers tests the two exact registrations in a fresh, ordered debt view after
// the first sync succeeded. The caller retains the active token throughout.
func (r SealedRotationDebt) Covers(previous, active *rootpublication.StableResourceToken) (bool, error) {
	j := r.journal
	if j == nil || previous != r.registration.previous || active != r.registration.active || !j.mu.TryLock() {
		return false, nil
	}
	current := j.hasSealedRotationDebt(r.registration)
	j.mu.Unlock()
	if !current {
		return false, nil
	}
	return true, active.WithPinnedFile(func(*os.File) error {
		return j.fileSync.run(func() error { return nil })
	})
}

// CommandJournalStableRotation retains exact handles for the segment closed by
// a rotation and its newly-created successor.
type CommandJournalStableRotation struct {
	Closed *rootpublication.StableResourceToken
	Active *rootpublication.StableResourceToken
}

var newCommandWALStableNamespaceToken = rootpublication.NewStableNamespaceToken
var openStableCommandWALParent = rootpublication.OpenStableParent

func captureStableCommandWALParent(walDir string, resource *os.File) (*os.File, error) {
	parent, err := openStableCommandWALParent(walDir)
	if err != nil {
		if parent != nil {
			_ = parent.Close()
		}
		return nil, err
	}
	if err := rootpublication.ValidateStableChildLink(parent, resource, filepath.Base(resource.Name())); err != nil {
		_ = parent.Close()
		return nil, err
	}
	return parent, nil
}

func (rotation *CommandJournalStableRotation) TakeClosed() *rootpublication.StableResourceToken {
	if rotation == nil {
		return nil
	}
	token := rotation.Closed
	rotation.Closed = nil
	return token
}

func (rotation *CommandJournalStableRotation) TakeActive() *rootpublication.StableResourceToken {
	if rotation == nil {
		return nil
	}
	token := rotation.Active
	rotation.Active = nil
	return token
}

func (rotation *CommandJournalStableRotation) Release() {
	if rotation == nil {
		return
	}
	rotation.Closed.Release()
	rotation.Active.Release()
	rotation.Closed = nil
	rotation.Active = nil
}

func commandWALDiagnosticPath(path string) string {
	return filepath.Join("maindb", "wal", filepath.Base(path))
}

// NewStableCommandWALResourceToken registers an exact active or rotated
// command-WAL segment handle captured by the journal owner.
func NewStableCommandWALResourceToken(spec rootpublication.StableResourceSpec) (*rootpublication.StableResourceToken, error) {
	switch spec.Reachability {
	case rootpublication.ReachabilityCommandWALActive, rootpublication.ReachabilityCommandWALRotated:
		return rootpublication.NewStableProducerResourceTokenForDomain(rootpublication.StableProducerCommandWAL, spec, "authoritative")
	default:
		return nil, fmt.Errorf("%w: command-WAL producer does not own reachability field %q", rootpublication.ErrUnresolvedResource, spec.Reachability)
	}
}

func (j *CommandJournal) stableSegmentToken(file *os.File, path string, seq uint64, field rootpublication.ReachabilityField, frontier rootpublication.DurableFrontier, namespace *rootpublication.StableNamespaceToken, contentSynced bool) (*rootpublication.StableResourceToken, error) {
	return j.stableSegmentTokenWithPreSync(file, path, seq, field, frontier, namespace, contentSynced, nil)
}

func (j *CommandJournal) stableSegmentTokenWithPreSync(file *os.File, path string, seq uint64, field rootpublication.ReachabilityField, frontier rootpublication.DurableFrontier, namespace *rootpublication.StableNamespaceToken, contentSynced bool, beforeSync func() error) (*rootpublication.StableResourceToken, error) {
	if j == nil || j.stableResourcePins == nil {
		return nil, fmt.Errorf("%w: command-WAL identity registry unavailable", rootpublication.ErrUnresolvedResource)
	}
	identity, err := rootpublication.StableIdentityFromFile(file)
	if err != nil {
		return nil, err
	}
	if err := j.stableResourcePins.Observe(identity); err != nil {
		return nil, err
	}
	digest := sha256.Sum256([]byte(fmt.Sprintf("command-wal/lane=%d/segment=%d", j.lane, seq)))
	spec := rootpublication.StableResourceSpec{
		Kind: rootpublication.ResourceCommandWAL, LogicalLane: fmt.Sprintf("lane-%d", j.lane),
		ResourceID: fmt.Sprintf("%d:%d", j.lane, seq), Generation: seq,
		DiagnosticPath: commandWALDiagnosticPath(path), File: file, Frontier: frontier,
		Digest: digest, Reachability: field, Namespace: namespace,
		ContentSynced: contentSynced, PinRegistry: j.stableResourcePins,
		SyncThrough: func(file *os.File, _ rootpublication.DurableFrontier) error {
			if beforeSync != nil {
				if err := beforeSync(); err != nil {
					return err
				}
			}
			return j.fileSync.run(func() error { return syncCommandWALFile(file) })
		},
	}
	token, tokenErr := NewStableCommandWALResourceToken(spec)
	unobserveErr := j.stableResourcePins.Unobserve(identity)
	if unobserveErr != nil {
		if token != nil {
			token.Release()
		}
		return nil, errors.Join(tokenErr, unobserveErr)
	}
	return token, tokenErr
}

func (j *CommandJournal) recordAppendedLSNLocked(lsn uint64) {
	if lsn > j.activeSegmentMaxLSN {
		j.activeSegmentMaxLSN = lsn
	}
	j.activeSummary.recordLSN(lsn)
	j.cleanupEpoch++
	j.syncAdvisoryActiveBytesLocked()
}

func (j *CommandJournal) syncAdvisoryActiveBytesLocked() {
	var n int64
	if j.writer != nil {
		n = j.writer.ActiveBytes()
	}
	if n != j.advisoryActiveBytesCached {
		j.advisoryActiveBytesCached = n
		j.advisoryActiveBytes.Store(n)
	}
}

func openStableCommandWALFile(parent *os.File, path string) (*os.File, error) {
	// The journal owner serializes writes and installs only a fresh empty
	// successor, so an append-only access mask is unnecessary here. Retain full
	// write access because Windows FlushFileBuffers requires it when the same
	// exact handle later proves content and creation-metadata durability.
	return rootpublication.OpenStableChildFile(parent, filepath.Base(path), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
}

func pendingCommandWALFailure(parent, file *os.File, path string, err error) error {
	return errors.Join(err, rootpublication.ValidateStableChildLink(parent, file, filepath.Base(path)))
}

// RotateActiveSegmentWithStableResources flushes and optionally syncs the old
// segment, pins it before the writer closes it, rotates, persists the successor
// namespace entry, and pins the new active file before returning.
func (j *CommandJournal) RotateActiveSegmentWithStableResources(syncCurrent bool) (*CommandJournalStableRotation, error) {
	if j == nil {
		return nil, errors.New("commitlog: command journal is closed")
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.rotateActiveSegmentWithStableResourcesLocked(syncCurrent, false, durabilitycut.Enabled())
}

func (j *CommandJournal) rotateActiveSegmentWithStableResourcesLocked(syncCurrent, deferNamespace, observe bool) (rotation *CommandJournalStableRotation, retErr error) {
	if err := j.stableRotationFailStopErrorLocked(); err != nil {
		return nil, err
	}
	if j.writer == nil || j.writer.f == nil {
		return nil, errors.New("commitlog: command journal is closed")
	}
	if w, reason, start := j.writer, j.writer.fixedRotationReason, time.Now(); w.fixed != nil {
		defer func() {
			if retErr == nil {
				w.fixedRotation.observeRotation(reason, time.Since(start))
			}
		}()
	}
	if len(j.pendingStableRotations) != 0 {
		return nil, fmt.Errorf("%w: drain pending stable command-WAL rotation before rotating again", rootpublication.ErrResourceOwnership)
	}
	if j.segmentSeq == ^uint64(0) {
		return nil, ErrCommandWALSegmentSeqExhausted
	}
	plan, err := j.writer.fixedSuccessorSizePlan()
	if err != nil {
		return nil, err
	}
	ahead, err := j.takeFixedWALAheadLocked(plan)
	if err != nil {
		return nil, j.writer.poisonCommandBuffer(err)
	}
	defer func() {
		if cleanupErr := j.disposeFixedWALAheadLocked(ahead); cleanupErr != nil {
			if rotation != nil {
				rotation.Release()
				rotation = nil
			}
			retErr = errors.Join(retErr, cleanupErr)
		}
	}()
	j.pendingCheckpointReserveSeq = 0
	closedPath, closedSeq := j.path, j.segmentSeq
	nextSeq := closedSeq + 1
	nextPath := filepath.Join(j.walDir, CommandSegmentName(j.lane, nextSeq))
	parent := j.stableParent
	if pending := j.pendingStableSuccessor; pending != nil {
		if pending.parent != parent || pending.path != nextPath || pending.seq != nextSeq {
			return nil, errors.Join(rootpublication.ErrResourceOwnership,
				fmt.Errorf("%w: stable command-WAL retry does not match the pending exact successor", rootpublication.ErrResourceConflict))
		}
	}
	if syncCurrent {
		if observe {
			if err := durabilitycut.EmitStablePath(durabilitycut.BeforeDependencyFileSync, durabilitycut.ResourceCommandWAL, j.root, closedPath, j.writer.f); err != nil {
				return nil, err
			}
		}
		if err := j.writer.Sync(); err != nil {
			return nil, err
		}
		if observe {
			if err := durabilitycut.EmitStablePath(durabilitycut.AfterDependencyFileSync, durabilitycut.ResourceCommandWAL, j.root, closedPath, j.writer.f); err != nil {
				return nil, err
			}
		}
	} else if err := j.writer.Flush(); err != nil {
		return nil, err
	}
	if j.writer.dirSyncPending && j.writer.ActiveBytes() > 0 {
		if err := syncNewLogFileDirectory(j.writer, j.writer.f, closedPath); err != nil {
			return nil, err
		}
		j.writer.dirSyncPending = false
	}
	_, err = j.writer.f.Stat()
	if err != nil {
		return nil, err
	}
	closedStableBytes := uint64(j.writer.StableBytes())
	closedDirtyMmap := j.writer.fixed != nil && j.writer.fixed.mmapDirty && len(j.writer.fixed.mmap) > 0 && fixedWALNeedsMsyncBeforeBarrier()
	closedSynced := syncCurrent || (!observe && !j.writer.dirSyncPending && !closedDirtyMmap && j.fileSync.alreadySynced(closedSeq, closedStableBytes))
	var closedPendingMmap *fixedWALPendingMmapSync
	closedToken, err := j.stableSegmentTokenWithPreSync(j.writer.f, closedPath, closedSeq, rootpublication.ReachabilityCommandWALRotated,
		rootpublication.DurableFrontier{Bytes: closedStableBytes, MaxLSN: j.activeSegmentMaxLSN}, nil, closedSynced,
		func() error { return closedPendingMmap.wait() })
	if err != nil {
		return nil, err
	}
	if parent == nil {
		closedToken.Release()
		if j.stableParentErr != nil {
			return nil, fmt.Errorf("commitlog: stable command-WAL parent unavailable: %w", j.stableParentErr)
		}
		return nil, errors.New("commitlog: stable command-WAL parent unavailable")
	}
	pending := j.pendingStableSuccessor
	fresh := pending == nil
	if pending == nil {
		prepared, openErr := openStableCommandWALFile(parent, nextPath)
		if openErr != nil {
			closedToken.Release()
			return nil, openErr
		}
		pending = &pendingCommandWALSuccessor{parent: parent, file: prepared, path: nextPath, seq: nextSeq}
		j.pendingStableSuccessor = pending
	}
	prepared := pending.file
	if err := rootpublication.ValidateStableChildLink(parent, prepared, filepath.Base(nextPath)); err != nil {
		closedToken.Release()
		return nil, err
	}
	preparedAhead := ahead
	if !fresh {
		preparedAhead = nil
	}
	// When !deferNamespace, namespace.Stabilize() below immediately syncs this
	// exact retained parent before installation or frame append.
	// When deferNamespace && !observe, the unstabilized namespace token is
	// retained on activeToken and transferred into command-WAL dependency debt,
	// which syncs this exact parent before any durable frame or barrier can
	// cover the successor. Avoid syncing maindb/wal twice back-to-back on every
	// fixed rotation.
	syncPreparedParent := deferNamespace && observe
	state, _, selection, err := j.writer.prepareFixedSuccessorAheadWithParentSync(&prepared, parent, plan, preparedAhead, syncPreparedParent)
	pending.file = prepared
	if err != nil {
		closedToken.Release()
		pending.failStop = true
		cleanupErr := discardUnacceptedFixedSuccessor(parent, prepared)
		closeErr := prepared.Close()
		pending.file = nil
		return nil, j.writer.poisonCommandBuffer(errors.Join(err, cleanupErr, closeErr))
	}
	if !pending.observerEmitted {
		pending.observerEmitted = true
		if observeErr := durabilitycut.EmitNamespace(durabilitycut.NamespaceCreate, durabilitycut.ResourceCommandWAL, filepath.Dir(nextPath), "", nextPath); observeErr != nil {
			closedToken.Release()
			return nil, pendingCommandWALFailure(parent, prepared, nextPath, observeErr)
		}
	}
	activeInfo, err := prepared.Stat()
	if err != nil {
		closedToken.Release()
		return nil, err
	}
	parentGeneration, err := rootpublication.StableNamespaceParentGeneration(parent)
	if err != nil {
		closedToken.Release()
		return nil, pendingCommandWALFailure(parent, prepared, nextPath, err)
	}
	namespace, err := newCommandWALStableNamespaceToken(rootpublication.StableNamespaceSpec{
		Parent: parent, LinkedResource: prepared, ParentGeneration: parentGeneration, Operation: rootpublication.NamespaceCreate,
		NewName: filepath.Base(nextPath), DiagnosticPath: filepath.Join("maindb", "wal"),
	})
	if err != nil {
		closedToken.Release()
		return nil, pendingCommandWALFailure(parent, prepared, nextPath, err)
	}
	// Relaxed rotations retain this exact parent/name obligation for the
	// dependency-debt ledger. A durable rotation must persist the successor name
	// before its durable-class frame is appended; ordinary relaxed appends must
	// not introduce a stable namespace sync.
	if !deferNamespace {
		if observe {
			if err := durabilitycut.EmitStablePath(durabilitycut.BeforeNewFileDirectorySync, durabilitycut.ResourceCommandWAL, j.root, filepath.Dir(nextPath), parent); err != nil {
				namespace.Release()
				closedToken.Release()
				return nil, pendingCommandWALFailure(parent, prepared, nextPath, err)
			}
		}
		if err := namespace.Stabilize(); err != nil {
			namespace.Release()
			closedToken.Release()
			return nil, pendingCommandWALFailure(parent, prepared, nextPath, err)
		}
		if observe {
			if err := durabilitycut.EmitStablePath(durabilitycut.AfterNewFileDirectorySync, durabilitycut.ResourceCommandWAL, j.root, filepath.Dir(nextPath), parent); err != nil {
				namespace.Release()
				closedToken.Release()
				return nil, pendingCommandWALFailure(parent, prepared, nextPath, err)
			}
		}
	}
	activeStableBytes := activeInfo.Size()
	if state != nil {
		activeStableBytes = state.physical
	}
	activeContentSynced := !observe && state != nil && state.logical == 0 && activeStableBytes == fixedWALHeaderSize
	activeToken, err := j.stableSegmentToken(prepared, nextPath, nextSeq, rootpublication.ReachabilityCommandWALActive,
		rootpublication.DurableFrontier{Bytes: uint64(activeStableBytes)}, namespace, activeContentSynced)
	namespace.Release()
	if err != nil {
		closedToken.Release()
		return nil, pendingCommandWALFailure(parent, prepared, nextPath, err)
	}
	if j.writer.fixed != nil {
		pendingMmap, err := j.writer.deferOrCloseFixedMmap(j.writer.fixed, syncCurrent)
		if err != nil {
			activeToken.Release()
			closedToken.Release()
			return nil, pendingCommandWALFailure(parent, prepared, nextPath, err)
		}
		closedPendingMmap = pendingMmap
	}
	var deferredSharedDup *os.File
	if !syncCurrent && j.onDeferredSharedRotation != nil {
		var dupErr error
		deferredSharedDup, dupErr = rootpublication.DuplicateStableFile(j.writer.f)
		if dupErr != nil {
			activeToken.Release()
			closedToken.Release()
			return nil, pendingCommandWALFailure(parent, prepared, nextPath, dupErr)
		}
	}
	closedBytes := j.writer.ActiveBytes()
	old := j.writer.f
	closedSummaryID, closedSummaryIDErr := rootpublication.StableIdentityFromFile(old)
	closedSummaryInfo, closedSummaryStatErr := old.Stat()
	closedSummaryFixed := j.writer.fixed != nil
	closedSummaryLogical := closedBytes
	closedSummaryEmptyFixed := false
	if j.writer.fixed != nil {
		closedSummaryLogical = j.writer.fixed.logical
		closedSummaryEmptyFixed = j.writer.fixed.logical == 0 && j.writer.fixed.physical == fixedWALHeaderSize
	} else if closedSummaryStatErr == nil {
		closedSummaryLogical = closedSummaryInfo.Size()
	}
	if err := j.writer.closeRotatedResource(old); err != nil {
		if deferredSharedDup != nil {
			_ = deferredSharedDup.Close()
		}
		activeToken.Release()
		closedToken.Release()
		pending.failStop = true
		j.writer.f = nil
		j.writer.fileSink.file = nil
		return nil, fmt.Errorf("commitlog: close old writer during stable rotation: %w", err)
	}
	pending.file = nil
	j.writer.f = prepared
	j.writer.fileSink.file = prepared
	j.writer.size = activeInfo.Size()
	j.writer.writtenFileBytes = activeInfo.Size()
	j.writer.writebackHintOffset = activeInfo.Size()
	oldFixed := j.writer.fixed
	oldFixed.closeMmap()
	transferFixedWALPendingBuf(state, oldFixed)
	if state == nil && oldFixed != nil && len(oldFixed.pending) == 0 {
		releaseFixedWALPendingBuf(oldFixed.pending)
		oldFixed.pending = nil
	}
	j.writer.fixed = state
	if j.writer.fixed != nil {
		j.writer.fixed.tryMapWritable(j.writer.f)
	}
	j.writer.containerSelection = selection
	j.writer.resetBufioForContainer()
	if state != nil {
		j.writer.size = state.logical
		if oldFixed == nil {
			j.writer.syncFn = syncWALData
		}
	} else if oldFixed != nil {
		j.writer.syncFn = stableio.SyncFile
	}
	j.writer.scratch = j.writer.scratch[:0]
	j.segmentSeq = nextSeq
	j.writer.segmentSeq = nextSeq
	j.writer.SetAADIdentity(uint32(j.lane), uint32(nextSeq))
	j.path = nextPath
	if j.capturedFile != nil {
		j.releaseCapturedFileLocked(j.capturedFile)
		j.capturedFile = nil
	}
	j.activeSegmentMaxLSN = 0
	if closedSummaryIDErr == nil && closedSummaryStatErr == nil {
		j.publishSealedSummaryLocked(
			closedSeq,
			closedSummaryID,
			closedSummaryInfo.Size(),
			closedSummaryInfo.ModTime(),
			closedSummaryLogical,
			closedSummaryFixed,
			closedSummaryEmptyFixed,
		)
	}
	j.activeSummary.reset(true)
	j.namespaceGeneration++
	j.cleanupEpoch++
	j.syncAdvisoryActiveBytesLocked()
	if closedBytes > 0 && j.onSegmentRotated != nil {
		j.onSegmentRotated(closedBytes)
	}
	j.pendingStableSuccessor = nil
	if deferredSharedDup != nil {
		if err := j.onDeferredSharedRotation(closedPath, deferredSharedDup, closedPendingMmap); err != nil {
			activeToken.Release()
			closedToken.Release()
			return nil, j.fileSync.recordFailure(err)
		}
	}
	return &CommandJournalStableRotation{Closed: closedToken, Active: activeToken}, nil
}

// TakePendingStableRotations flushes and refreshes the current active segment
// frontier, then transfers the exact resources captured by automatic size
// rotations. The caller must consume or Release every result.
func (j *CommandJournal) TakePendingStableRotations() ([]*CommandJournalStableRotation, error) {
	if j == nil {
		return nil, nil
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.takePendingStableRotationsLocked()
}

func (j *CommandJournal) takePendingStableRotationsLocked() ([]*CommandJournalStableRotation, error) {
	return j.takePendingStableRotationsWithFlushModeLocked(false)
}

func (j *CommandJournal) takePendingStableRotationsWithFlushModeLocked(deferFixedFlush bool) ([]*CommandJournalStableRotation, error) {
	if len(j.pendingStableRotations) == 0 {
		return nil, nil
	}
	if j.writer == nil || j.writer.f == nil {
		return nil, errors.New("commitlog: command journal is closed")
	}
	last := j.pendingStableRotations[len(j.pendingStableRotations)-1]
	if last == nil || last.Active == nil {
		return nil, fmt.Errorf("%w: pending command-WAL rotation has no active resource", rootpublication.ErrResourceOwnership)
	}
	if deferFixedFlush && j.writer.fixed != nil && j.writer.fixed.physical == fixedWALHeaderSize &&
		last.Active.Generation() == j.segmentSeq && last.Active.Frontier().Bytes == fixedWALHeaderSize {
		rotations := j.pendingStableRotations
		j.pendingStableRotations = nil
		return rotations, nil
	}
	if err := j.writer.Flush(); err != nil {
		return nil, err
	}
	_, err := j.writer.f.Stat()
	if err != nil {
		return nil, err
	}
	active, err := j.stableSegmentToken(j.writer.f, j.path, j.segmentSeq, rootpublication.ReachabilityCommandWALActive,
		rootpublication.DurableFrontier{Bytes: uint64(j.writer.StableBytes()), MaxLSN: j.activeSegmentMaxLSN}, last.Active.Namespace(), false)
	if err != nil {
		return nil, err
	}
	if j.rotationDebt.writer == j.writer.f && j.rotationDebt.previous == last.Closed && j.rotationDebt.active == last.Active {
		j.rotationDebt.active = active
	} else {
		j.rotationDebt = rotationDebtRegistration{}
	}
	last.Active.Release()
	last.Active = active
	rotations := j.pendingStableRotations
	j.pendingStableRotations = nil
	return rotations, nil
}

func (j *CommandJournal) ActiveBytes() int64 {
	_, bytes := j.ActiveSegmentSnapshot()
	return bytes
}

// TryActiveBytes samples logical WAL growth lock-free from a cache-line-isolated
// atomic mirror without touching the journal mutex. The result is advisory and
// cannot establish a durable frontier.
func (j *CommandJournal) TryActiveBytes() (int64, bool) {
	if j == nil {
		return 0, true
	}
	return j.advisoryActiveBytes.Load(), true
}

// CanShareFixedWriter reads tracked writer health for scheduling. Reserve
// consumption, cleanup and error promotion belong to actual admission.
// Production bulk_pressure_stream successors promoted from a persistent fixed
// container remain eligible for shared captured-prefix group commit.
func (j *CommandJournal) CanShareFixedWriter() bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	return !j.closing && !j.closed && j.writer != nil && j.writer.f != nil &&
		(j.writer.fixed != nil || j.writer.containerSelection.bulkStream) &&
		j.fileSync.err() == nil && j.fixedAheadErr == nil && j.writer.commandBufferError() == nil &&
		(j.pendingStableSuccessor == nil || !j.pendingStableSuccessor.failStop)
}

// HasFixedWriter reports the active physical container of a live journal.
// An unhealthy journal returns the original failure instead of a format miss.
func (j *CommandJournal) HasFixedWriter() (bool, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if err := j.stableRotationFailStopErrorLocked(); err != nil {
		return false, err
	}
	if j.closed || j.writer == nil || j.writer.f == nil {
		return false, errors.New("commitlog: command journal is closed")
	}
	return j.writer.fixed != nil, nil
}

// HasDurablePrefixWriter reports whether the live journal's active segment is
// eligible for durable command-WAL prefix completion (a fixed container or a
// production bulk_pressure_stream successor promoted from one).
func (j *CommandJournal) HasDurablePrefixWriter() (bool, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if err := j.stableRotationFailStopErrorLocked(); err != nil {
		return false, err
	}
	if j.closed || j.writer == nil || j.writer.f == nil {
		return false, errors.New("commitlog: command journal is closed")
	}
	return j.writer.fixed != nil || j.writer.containerSelection.bulkStream, nil
}

func (j *CommandJournal) WriterBufferStats() WriterBufferStats {
	if j == nil {
		return WriterBufferStats{}
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.writer == nil {
		return WriterBufferStats{}
	}
	return j.writer.BufferStats()
}

// WriterDurabilityStats reports cumulative file and directory sync hook calls
// for the active writer, including calls made while rotating prior segments.
// The writer object is reused across rotations, so the snapshot is journal
// lifetime cumulative.
func (j *CommandJournal) WriterDurabilityStats() DurabilityStats {
	if j == nil {
		return DurabilityStats{}
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.writer == nil {
		return DurabilityStats{}
	}
	return j.writer.DurabilityStats()
}

// ActiveSegmentSnapshot reports the active segment path and accepted bytes under
// one journal lock acquisition.
func (j *CommandJournal) ActiveSegmentSnapshot() (path string, bytes int64) {
	if j == nil {
		return "", 0
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.writer == nil {
		return j.path, 0
	}
	return j.path, j.writer.ActiveBytes()
}

func (j *CommandJournal) cleanupSnapshotLocked() (CommandJournalCleanupSnapshot, error) {
	if j == nil || j.writer == nil || j.writer.f == nil || j.closing {
		return CommandJournalCleanupSnapshot{}, errors.New("commitlog: command journal is closed")
	}
	identity, err := rootpublication.StableIdentityFromFile(j.writer.f)
	if err != nil {
		return CommandJournalCleanupSnapshot{}, err
	}
	return CommandJournalCleanupSnapshot{
		CleanupEpoch:          j.cleanupEpoch,
		NamespaceGeneration:   j.namespaceGeneration,
		Lane:                  j.lane,
		SegmentSeq:            j.segmentSeq,
		ActiveSegmentMaxLSN:   j.activeSegmentMaxLSN,
		ActiveBytes:           j.writer.ActiveBytes(),
		ActivePath:            j.path,
		ActiveIdentity:        identity,
		FixedContainer:        j.writer.fixed != nil,
		PendingStableRotation: len(j.pendingStableRotations),
		PendingSuccessor:      j.pendingStableSuccessor != nil,
	}, nil
}

// CaptureCleanupSnapshot captures the journal namespace and append epoch under
// the journal owner lock. The snapshot contains no deletion authority by
// itself; callers must consume it with WithCleanupSnapshot.
func (j *CommandJournal) CaptureCleanupSnapshot() (CommandJournalCleanupSnapshot, error) {
	if j == nil {
		return CommandJournalCleanupSnapshot{}, errors.New("commitlog: command journal is closed")
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.cleanupSnapshotLocked()
}

// AppendLockAvailableForTesting probes journal exclusion without waiting. A
// controlled caller with no other writers can sample it inside a scan hook.
func (j *CommandJournal) AppendLockAvailableForTesting() bool {
	if !j.mu.TryLock() {
		return false
	}
	j.mu.Unlock()
	return true
}

// WithCleanupScan excludes append and rotation for the entire listing/reader
// scan, including reserve validation of the active fixed container. The caller
// must release this authority before acquiring publication/durability locks;
// fn may inspect files but must not call back into the journal or publish roots.
// Unflushed accepted bytes are intentionally not flushed by maintenance.
func (j *CommandJournal) WithCleanupScan(snapshot CommandJournalCleanupSnapshot, fn func() error) error {
	if fn == nil {
		return j.WithCleanupScanSnapshot(snapshot, nil)
	}
	return j.WithCleanupScanSnapshot(snapshot, func(CommandJournalCleanupSnapshot) error { return fn() })
}

// WithCleanupScanSnapshot supplies the exact live journal cut under append
// exclusion. Callers can pin immutable predecessors here and scan them after
// the callback. Mutable files must remain inside this authority.
func (j *CommandJournal) WithCleanupScanSnapshot(snapshot CommandJournalCleanupSnapshot, fn func(CommandJournalCleanupSnapshot) error) error {
	if j == nil {
		return errors.Join(ErrCommandWALCleanupSnapshotStale, errors.New("commitlog: command journal is closed"))
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	current, err := j.cleanupSnapshotLocked()
	if err != nil {
		return errors.Join(ErrCommandWALCleanupSnapshotStale, err)
	}
	if err = validateMonotonicCleanupSnapshot(snapshot, current); err != nil {
		return err
	}
	if fn == nil {
		return nil
	}
	return fn(current)
}

func validateMonotonicCleanupSnapshot(captured, current CommandJournalCleanupSnapshot) error {
	if current.PendingStableRotation != 0 || current.PendingSuccessor {
		return errors.Join(ErrCommandWALCleanupSnapshotStale, errors.New("commitlog: command WAL rotation/retry ownership is pending"))
	}
	if current.CleanupEpoch < captured.CleanupEpoch ||
		current.NamespaceGeneration < captured.NamespaceGeneration ||
		current.Lane != captured.Lane ||
		current.SegmentSeq < captured.SegmentSeq {
		return ErrCommandWALCleanupSnapshotStale
	}
	if current.SegmentSeq == captured.SegmentSeq {
		if current.ActivePath != captured.ActivePath ||
			!rootpublication.SamePhysicalIdentity(current.ActiveIdentity, captured.ActiveIdentity) ||
			current.ActiveBytes < captured.ActiveBytes ||
			current.ActiveSegmentMaxLSN < captured.ActiveSegmentMaxLSN {
			return ErrCommandWALCleanupSnapshotStale
		}
		return nil
	}
	if current.CleanupEpoch == captured.CleanupEpoch ||
		current.NamespaceGeneration == captured.NamespaceGeneration {
		return ErrCommandWALCleanupSnapshotStale
	}
	return nil
}

// WithCleanupSnapshot revalidates that snapshot authority advanced only
// monotonically, then retains the journal owner lock while fn marks every
// captured/current active generation, acquires exact identity deletion leases,
// and unlinks covered closed segments. The callback reports whether it changed
// the namespace, including a partial batch that also returned an error, so the
// next cleanup proof cannot reuse the pre-unlink generation.
func (j *CommandJournal) WithCleanupSnapshot(snapshot CommandJournalCleanupSnapshot, fn func(*rootpublication.IdentityPinRegistry, CommandJournalCleanupSnapshot) (bool, error)) error {
	if j == nil {
		return errors.Join(ErrCommandWALCleanupSnapshotStale, errors.New("commitlog: command journal is closed"))
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	current, err := j.cleanupSnapshotLocked()
	if err != nil {
		return errors.Join(ErrCommandWALCleanupSnapshotStale, err)
	}
	if err := validateMonotonicCleanupSnapshot(snapshot, current); err != nil {
		return err
	}
	if fn == nil {
		return nil
	}
	mutated, err := fn(j.stableResourcePins, current)
	if mutated {
		j.namespaceGeneration++
		j.cleanupEpoch++
	}
	return err
}

func (j *CommandJournal) NextLSN() uint64 {
	if j == nil || j.owner == nil {
		return 0
	}
	return j.owner.nextLSNValue(false)
}

// AppendedLSN reports the assigned prefix without subtracting from NextLSN,
// which saturates at MaxUint64 after the final legal append. Callers that bind
// this to a capture must retain their append authority across both operations.
func (j *CommandJournal) AppendedLSN() uint64 {
	if j == nil || j.owner == nil {
		return 0
	}
	return j.owner.appendedLSNValue()
}

// CommandAppendOptions configures internal append fast paths on CommandJournal.
type CommandAppendOptions struct {
	// ImmutableHooks promises that env and its backing slices are private to the
	// call and will not be mutated by beforeAppend or OnSegmentRotated hooks.
	ImmutableHooks bool
	// TrustedPayload promises that env.Payload was constructed by the matching
	// canonical commitlog encoder so redundant payload re-decoding can be skipped.
	TrustedPayload bool
	// TrustedNoExternalRIDs promises (when paired with TrustedPayload) that a
	// CommandKindRawKVBatch payload contains no RawKVOpSetRID or
	// RawKVOpSetMaterializedRID operations, allowing encode preflight to skip
	// full-payload validation and external-ref fence scans.
	TrustedNoExternalRIDs bool
	// RequireNoImplicitBarrier instructs CommandJournalPool to sync all prior
	// lanes and emit this durable frame directly under exclusive appendRW lock
	// so no extra implicit DurablePrefixBarrier LSN is allocated.
	RequireNoImplicitBarrier bool
	// DeferFixedFlush keeps newly appended fixed-container frames in w.fixed.pending
	// (including across a fresh fixed rotation whose header is already synced) so a
	// durable group-commit barrier can flush and sync them outside writer locks.
	DeferFixedFlush bool
	// DeferRotationNamespace retains any newly created segment's parent-directory
	// sync obligation in pending rotation debt when durabilitycut is inactive so a
	// captured durable barrier can overlap fsync(maindb/wal) with fdatasync(active).
	DeferRotationNamespace bool
	// PayloadCRC optionally carries a precomputed ChecksumCommandPayload(env.Payload)
	// when ImmutableHooks is true and HasPayloadCRC is set, avoiding a redundant
	// multi-MiB CRC scan while holding the journal mutex.
	PayloadCRC    uint32
	HasPayloadCRC bool
}

// AppendCommand validates a complete command frame, assigns the next journal
// LSN, and appends it through this lane's single writer while holding the
// journal mutex. This intentionally optimizes for deterministic frame order and
// tail-only rollback, not parallel appends within one lane.
func (j *CommandJournal) AppendCommand(env CommandEnvelope) (uint64, error) {
	lsn, _, err := j.appendCommand(env, false, nil, nil, CommandAppendOptions{})
	return lsn, err
}

// AppendCommandObserved appends a complete command frame and emits its
// durability boundaries while the journal lock still identifies the exact
// active segment that owns the frame.
func (j *CommandJournal) AppendCommandObserved(env CommandEnvelope) (uint64, error) {
	lsn, _, err := j.appendCommand(env, durabilitycut.Enabled(), nil, nil, CommandAppendOptions{})
	return lsn, err
}

// AppendCommandObservedWithHooks runs beforeAppend after validation but before
// rotation/LSN assignment, and afterAppend after the frame and any captured
// rotations exist but before the observable post-append boundary. Both hooks
// run under the journal mutex and must not re-enter the journal. The post hook
// receives ownership of every returned rotation.
// This is the serialization seam used by durable-prefix dependency debt.
func (j *CommandJournal) AppendCommandObservedWithHooks(
	env CommandEnvelope,
	beforeAppend func() error,
	afterAppend func(uint64, []*CommandJournalStableRotation) error,
) (uint64, error) {
	lsn, _, err := j.appendCommand(env, durabilitycut.Enabled(), beforeAppend, afterAppend, CommandAppendOptions{})
	return lsn, err
}

// AppendCommandObservedWithImmutableHooks behaves like
// AppendCommandObservedWithHooks for internal callers whose CommandEnvelope and
// backing slices are private to the call and never mutated by beforeAppend or
// OnSegmentRotated hooks. It validates and prepares V2 frames once before
// acquiring the journal mutex, avoiding redundant multi-MiB payload re-scans
// under j.mu.
func (j *CommandJournal) AppendCommandObservedWithImmutableHooks(
	env CommandEnvelope,
	beforeAppend func() error,
	afterAppend func(uint64, []*CommandJournalStableRotation) error,
) (uint64, error) {
	lsn, _, err := j.appendCommand(env, durabilitycut.Enabled(), beforeAppend, afterAppend, CommandAppendOptions{ImmutableHooks: true})
	return lsn, err
}

// AppendCommandObservedWithOptions is the internal command-journal append seam
// supporting trusted canonical payloads and deferred fixed-container flushing.
func (j *CommandJournal) AppendCommandObservedWithOptions(
	env CommandEnvelope,
	opts CommandAppendOptions,
	beforeAppend func() error,
	afterAppend func(uint64, []*CommandJournalStableRotation) error,
) (uint64, bool, error) {
	return j.appendCommand(env, durabilitycut.Enabled(), beforeAppend, afterAppend, opts)
}

// AppendCommandObservedWithOptionsAndFlush appends a command frame and, when
// flushSync is true, flushes and fsyncs the active segment under the same
// journal mutex acquisition so no later same-lane append can interpose before
// durability completes.
func (j *CommandJournal) AppendCommandObservedWithOptionsAndFlush(
	env CommandEnvelope,
	opts CommandAppendOptions,
	flushSync bool,
	beforeAppend func() error,
	afterAppend func(uint64, []*CommandJournalStableRotation) error,
) (uint64, bool, error) {
	lsn, deferred, _, err := j.appendCommandWithFlush(env, durabilitycut.Enabled(), flushSync, flushSync, beforeAppend, afterAppend, opts)
	return lsn, deferred, err
}

// AppendCommandObservedAndFlushWithOptions appends a command frame and, when
// flush is true, flushes (and optionally fsyncs) under the same journal mutex
// acquisition. For relaxed V2 frames on a writable MAP_SHARED fixed container,
// this encodes directly into shared memory without copying through fixed.pending.
func (j *CommandJournal) AppendCommandObservedAndFlushWithOptions(
	env CommandEnvelope,
	opts CommandAppendOptions,
	flush bool,
	flushSync bool,
	beforeAppend func() error,
	afterAppend func(uint64, []*CommandJournalStableRotation) error,
) (uint64, bool, bool, error) {
	return j.appendCommandWithFlush(env, durabilitycut.Enabled(), flush, flushSync, beforeAppend, afterAppend, opts)
}

// ActivePath returns the current active segment path safely under j.mu.
func (j *CommandJournal) ActivePath() string {
	if j == nil {
		return ""
	}
	j.mu.Lock()
	path := j.path
	j.mu.Unlock()
	return path
}

func (j *CommandJournal) appendCommand(
	env CommandEnvelope,
	observe bool,
	beforeAppend func() error,
	afterAppend func(uint64, []*CommandJournalStableRotation) error,
	opts CommandAppendOptions,
) (uint64, bool, error) {
	lsn, deferred, _, err := j.appendCommandWithFlush(env, observe, false, false, beforeAppend, afterAppend, opts)
	return lsn, deferred, err
}

func (j *CommandJournal) appendCommandWithFlush(
	env CommandEnvelope,
	observe bool,
	flush bool,
	flushSync bool,
	beforeAppend func() error,
	afterAppend func(uint64, []*CommandJournalStableRotation) error,
	opts CommandAppendOptions,
) (uint64, bool, bool, error) {
	if j == nil {
		return 0, false, false, errors.New("commitlog: command journal is closed")
	}
	immutableHooks := opts.ImmutableHooks
	trustedPayload := opts.TrustedPayload
	trustedNoExternalRIDs := opts.TrustedNoExternalRIDs
	var prePlan commandFrameV2Encoding
	var preSize int
	var hasPrePlan bool
	if immutableHooks && env.LSN == 0 && (env.Version == CommandFrameVersionV2 || env.DurabilityClass != 0) {
		probe := env
		probe.LSN = 1
		if probe.Kind == CommandKindRawKVBatch && probe.Payload == nil {
			payload, err := EncodeRawKVBatchPayload(nil)
			if err != nil {
				return 0, false, false, err
			}
			probe.Payload = payload
			env.Payload = payload
		}
		if prepared, err := prepareCommandFrameV2EncodingWithTrustOptions(probe, trustedPayload, trustedNoExternalRIDs); err == nil {
			if opts.HasPayloadCRC {
				prepared.payloadCRC = opts.PayloadCRC
				prepared.hasPayloadCRC = true
			}
			prePlan = prepared
			preSize = prepared.total
			hasPrePlan = true
		}
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.writer == nil || j.owner == nil {
		return 0, false, false, errors.New("commitlog: command journal is closed")
	}
	if err := j.emitDirectCommandWALAppendBeforeLocked(observe); err != nil {
		return 0, false, false, err
	}
	if env.LSN != 0 {
		return 0, false, false, errors.New("commitlog: command journal owns lsn assignment")
	}
	// Validate shape/capacity before any rotation or reservation. A V2 plan
	// can be reused only while its borrowed input has crossed no callback
	// (or when the caller guarantees its private envelope is immutable across
	// hooks).
	probe := env
	probe.LSN = 1
	if probe.Kind == CommandKindRawKVBatch && probe.Payload == nil {
		// Nil means an explicit empty batch, not a malformed empty payload.
		payload, err := EncodeRawKVBatchPayload(nil)
		if err != nil {
			return 0, false, false, err
		}
		probe.Payload = payload
		env.Payload = payload
	}
	v2 := probe.Version == CommandFrameVersionV2 || probe.DurabilityClass != 0
	var plan commandFrameV2Encoding
	var size int
	prepareFrame := func() error {
		if v2 {
			var err error
			plan, err = prepareCommandFrameV2EncodingWithTrustOptions(probe, trustedPayload, trustedNoExternalRIDs)
			if err != nil {
				return err
			}
			size = plan.total
		} else {
			if err := validateCommandEnvelopeForEncode(probe); err != nil {
				return err
			}
			var err error
			size, err = commandFrameEncodedSize(probe)
			if err != nil {
				return err
			}
		}
		return j.writer.commandFrameSizeError(size)
	}
	if hasPrePlan {
		plan = prePlan
		size = preSize
		if err := j.writer.commandFrameSizeError(size); err != nil {
			return 0, false, false, err
		}
	} else if err := prepareFrame(); err != nil {
		return 0, false, false, err
	}
	if beforeAppend != nil {
		if err := beforeAppend(); err != nil {
			return 0, false, false, err
		}
		if !immutableHooks {
			// Both codecs borrow nested extension headers. Refresh their shape and
			// size after the hook, before selecting a successor or reserving an LSN.
			if err := prepareFrame(); err != nil {
				return 0, false, false, err
			}
		}
	}
	relaxed := v2 && probe.DurabilityClass == CommandDurabilityRelaxed
	// Group-commit durable participants carry CommandDurabilityRelaxed on the
	// wire until the group leader syncs, but set opts.DeferFixedFlush=true.
	// Keep them on pre-initialized fixed containers (rotationRelaxed=false) so
	// every group-commit fdatasync stays data-only without ext4 jbd2 commits.
	rotationRelaxed := relaxed && !opts.DeferFixedFlush
	deferSharedRelaxed := j.sharedOwner && j.captureStableResources && j.onDeferredSharedRotation != nil && relaxed && !flushSync && !observe && (j.canDeferSharedRotation == nil || j.canDeferSharedRotation())
	syncRotation := (v2 && probe.DurabilityClass == CommandDurabilityDurable) || (j.sharedOwner && !deferSharedRelaxed)
	deferRotationNamespace := (!j.sharedOwner || deferSharedRelaxed) && v2 && (probe.DurabilityClass == CommandDurabilityRelaxed || (opts.DeferRotationNamespace && !observe))
	previousSegment := j.segmentSeq
	if err := j.maybeRotateForFrameLockedObservedWithNamespaceDebt(size, syncRotation, deferRotationNamespace, rotationRelaxed, observe); err != nil {
		return 0, false, false, err
	}
	if j.segmentSeq != previousSegment {
		if !immutableHooks {
			// Rotation can invoke mutable observers/onSegmentRotated. Refresh both
			// codecs and verify the installed actual capacity before assignment.
			if err := prepareFrame(); err != nil {
				return 0, false, false, err
			}
		}
		if int64(size) > int64(1<<63-1)-segmentHeaderSize || !j.writer.fixedFitsAppend(int64(segmentHeaderSize)+int64(size)) {
			// Keep already-created rotation tokens in their existing pending
			// custody. Do not loop through callbacks or resize a pinned successor.
			return 0, false, false, ErrRecordTooLarge
		}
	}
	lsn, err := j.reserveLSNLocked()
	if err != nil {
		return 0, false, false, err
	}
	env.LSN = lsn
	flushedDirectly := false
	if v2 {
		// Only assignment changed since the final preparation. Validate the
		// ACTUAL identity, then consume this private plan with no callbacks in
		// between. It grants no reusable or caller-asserted validation bypass.
		plan.env.LSN = lsn
		err = validateCommandEnvelopeV2Identity(plan.env)
		if err == nil && flush && !flushSync && !observe && relaxed && !opts.DeferFixedFlush {
			flushedDirectly, err = j.writer.tryAppendFixedCommandV2DirectMmap(plan)
		}
		if err == nil && !flushedDirectly {
			err = j.writer.appendCommandV2Prepared(plan)
		}
	} else {
		err = j.writer.AppendCommand(env)
	}
	if err != nil {
		if j.sharedOwner {
			// In a multi-lane shared-owner pool, never release a reserved LSN back
			// to sibling lanes after a physical write attempt that may have emitted
			// partial bytes. Trigger the file-sync error hook immediately (poisoning
			// the pool under lock) and return the reserved LSN.
			_ = j.fileSync.recordFailure(err)
			return lsn, false, false, err
		}
		if rollbackErr := j.owner.rollbackReservedLSN(lsn); rollbackErr != nil {
			return 0, false, false, errors.Join(err, rollbackErr)
		}
		return 0, false, false, err
	}
	j.recordAppendedLSNLocked(lsn)
	fixedFlushDeferred := opts.DeferFixedFlush && !observe && j.writer.fixed != nil
	if afterAppend != nil {
		rotations, err := j.takePendingStableRotationsWithFlushModeLocked(fixedFlushDeferred)
		if err != nil {
			return lsn, false, flushedDirectly, err
		}
		if err := afterAppend(lsn, rotations); err != nil {
			return lsn, false, flushedDirectly, err
		}
	}
	if j.segmentSeq != previousSegment && len(j.pendingStableRotations) == 0 &&
		j.writer.fixed != nil && j.writer.fixed.capacity >= fixedWALDefaultCapacity {
		total := int64(segmentHeaderSize) + int64(size)
		if total >= fixedWALBulkStreamMinIncoming && (j.segmentTargetBytes <= 0 || j.writer.ActiveBytes()+total < j.segmentTargetBytes) {
			if err := j.maybeStartFixedWALAheadLocked(total, rotationRelaxed); err != nil {
				return lsn, false, flushedDirectly, j.writer.poisonCommandBuffer(err)
			}
		}
	}
	if err := j.emitDirectCommandWALAppendAfterLocked(observe, lsn); err != nil {
		return lsn, false, flushedDirectly, err
	}
	if !flush || (fixedFlushDeferred && !flushSync) {
		return lsn, fixedFlushDeferred, false, nil
	}
	if flushedDirectly {
		return lsn, false, true, nil
	}
	if !flushSync && !observe && j.writer.fixed == nil && j.writer.pendingBatchRecs == 0 && len(j.writer.commandBuf) == 0 && (j.writer.bw == nil || j.writer.bw.Buffered() == 0) {
		return lsn, false, true, nil
	}
	if err := j.flushDirectCommandWALLocked(flushSync, observe); err != nil {
		return lsn, false, true, err
	}
	return lsn, false, true, nil
}

// AppendRawKVPointCommandV2ObservedAndFlush encodes and appends a single
// caller-validated raw-KV Set/Delete V2 command frame directly into the
// writer's buffer without intermediate payload allocations, and optionally
// flushes/syncs under the same journal mutex.
func (j *CommandJournal) AppendRawKVPointCommandV2ObservedAndFlush(
	class CommandDurabilityClass,
	baseAppliedLSN uint64,
	op RawKVOp,
	key, value []byte,
	revision uint64,
	flush bool,
	sync bool,
	beforeAppend func() error,
	afterAppend func(uint64, []*CommandJournalStableRotation) error,
) (lsn uint64, flushAttempted bool, err error) {
	if j == nil {
		return 0, false, errors.New("commitlog: command journal is closed")
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.writer == nil || j.owner == nil {
		return 0, false, errors.New("commitlog: command journal is closed")
	}
	observe := durabilitycut.Enabled()
	if err := j.emitDirectCommandWALAppendBeforeLocked(observe); err != nil {
		return 0, false, err
	}
	valueLen, payloadLen, size, err := trustedRawKVPointCommandFrameV2Lens(class, op, key, value, revision)
	if err != nil {
		return 0, false, err
	}
	if err := j.writer.commandFrameSizeError(size); err != nil {
		return 0, false, err
	}
	if beforeAppend != nil {
		if err := beforeAppend(); err != nil {
			return 0, false, err
		}
	}
	relaxed := class == CommandDurabilityRelaxed
	deferSharedRelaxed := j.sharedOwner && j.captureStableResources && j.onDeferredSharedRotation != nil && relaxed && !sync && !observe && (j.canDeferSharedRotation == nil || j.canDeferSharedRotation())
	syncRotation := class == CommandDurabilityDurable || (j.sharedOwner && !deferSharedRelaxed)
	deferRotationNamespace := class == CommandDurabilityRelaxed && (!j.sharedOwner || deferSharedRelaxed)
	previousSegment := j.segmentSeq
	if err := j.maybeRotateForFrameLockedObservedWithNamespaceDebt(size, syncRotation, deferRotationNamespace, relaxed, observe); err != nil {
		return 0, false, err
	}
	if j.segmentSeq != previousSegment {
		if err := j.writer.commandFrameSizeError(size); err != nil {
			return 0, false, err
		}
		if int64(size) > int64(1<<63-1)-segmentHeaderSize || !j.writer.fixedFitsAppend(int64(segmentHeaderSize)+int64(size)) {
			return 0, false, ErrRecordTooLarge
		}
	}
	lsn, err = j.reserveLSNLocked()
	if err != nil {
		return 0, false, err
	}
	flushedDirectly := false
	if flush && !sync && !observe && class == CommandDurabilityRelaxed {
		flushedDirectly, err = j.writer.tryAppendFixedRawKVPointCommandV2DirectMmap(class, lsn, baseAppliedLSN, op, key, value, revision, valueLen, payloadLen, size)
		if err != nil {
			if j.sharedOwner {
				j.fileSync.recordFailure(err)
				return lsn, false, err
			}
			if rollbackErr := j.owner.rollbackReservedLSN(lsn); rollbackErr != nil {
				return 0, false, errors.Join(err, rollbackErr)
			}
			return 0, false, err
		}
	}
	if !flushedDirectly {
		if err := j.writer.appendRawKVPointCommandV2Direct(class, lsn, baseAppliedLSN, op, key, value, revision, valueLen, payloadLen, size); err != nil {
			if j.sharedOwner {
				j.fileSync.recordFailure(err)
				return lsn, false, err
			}
			if rollbackErr := j.owner.rollbackReservedLSN(lsn); rollbackErr != nil {
				return 0, false, errors.Join(err, rollbackErr)
			}
			return 0, false, err
		}
	}
	j.recordAppendedLSNLocked(lsn)
	if afterAppend != nil {
		rotations, err := j.takePendingStableRotationsLocked()
		if err != nil {
			return lsn, flushedDirectly, err
		}
		if err := afterAppend(lsn, rotations); err != nil {
			return lsn, flushedDirectly, err
		}
	}
	if err := j.emitDirectCommandWALAppendAfterLocked(observe, lsn); err != nil {
		return lsn, flushedDirectly, err
	}
	if !flush {
		return lsn, false, nil
	}
	if flushedDirectly {
		return lsn, true, nil
	}
	if err := j.flushDirectCommandWALLocked(sync, observe); err != nil {
		return lsn, true, err
	}
	return lsn, true, nil
}

func (j *CommandJournal) AppendRawKVSingleCommand(baseAppliedLSN uint64, op RawKVOperation) (uint64, error) {
	if j == nil {
		return 0, errors.New("commitlog: command journal is closed")
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.appendRawKVSingleCommandLocked(baseAppliedLSN, op, false, false)
}

func (j *CommandJournal) AppendRawKVSingleCommandWithRotateSync(baseAppliedLSN uint64, op RawKVOperation, syncCurrent bool) (uint64, error) {
	if j == nil {
		return 0, errors.New("commitlog: command journal is closed")
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.appendRawKVSingleCommandLocked(baseAppliedLSN, op, syncCurrent, false)
}

// AppendRawKVSingleCommandAndFlush appends a one-operation RawKVBatch command
// and flushes/syncs the writer while holding the journal lock. When sync is
// true, any segment rotated before the append is also synced before the new
// frame is written, preserving durable command-WAL prefix ordering for sync
// point writes.
func (j *CommandJournal) AppendRawKVSingleCommandAndFlush(baseAppliedLSN uint64, op RawKVOperation, sync bool) (uint64, error) {
	lsn, _, err := j.AppendRawKVSingleCommandAndFlushMeasured(baseAppliedLSN, op, sync)
	return lsn, err
}

func (j *CommandJournal) AppendRawKVSingleCommandAndFlushMeasured(baseAppliedLSN uint64, op RawKVOperation, sync bool) (uint64, CommandJournalAppendFlushTiming, error) {
	var timing CommandJournalAppendFlushTiming
	if j == nil {
		return 0, timing, errors.New("commitlog: command journal is closed")
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	observe := durabilitycut.Enabled()
	appendStart := time.Now()
	lsn, err := j.appendRawKVSingleCommandLocked(baseAppliedLSN, op, sync, observe)
	timing.Append = time.Since(appendStart)
	if err != nil {
		return 0, timing, err
	}
	if err := j.emitDirectCommandWALAppendAfterLocked(observe, lsn); err != nil {
		return lsn, timing, err
	}
	flushStart := time.Now()
	if err := j.flushDirectCommandWALLocked(sync, observe); err != nil {
		timing.Flush = time.Since(flushStart)
		return lsn, timing, err
	}
	timing.Flush = time.Since(flushStart)
	return lsn, timing, nil
}

func (j *CommandJournal) appendRawKVSingleCommandLocked(baseAppliedLSN uint64, op RawKVOperation, syncCurrent, observe bool) (uint64, error) {
	if j.writer == nil || j.owner == nil {
		return 0, errors.New("commitlog: command journal is closed")
	}
	if err := validateRawKVOperation(&op); err != nil {
		return 0, err
	}
	if op.Op == RawKVOpSetMaterializedRID {
		return 0, ErrCommandWALUnsupportedVersion
	}
	valueLen := len(op.Value)
	if op.Op == RawKVOpSetRID {
		valueLen = 8
	}
	if commandFrameIntExceedsUint32(len(op.Key)) || commandFrameIntExceedsUint32(valueLen) {
		return 0, ErrRecordTooLarge
	}
	payloadLen := rawKVBatchHeaderSize + rawKVOpHeaderSize + len(op.Key) + valueLen
	size, err := commandFrameEncodedSizeFromLengths(payloadLen, 0, 0, 0)
	if err != nil {
		return 0, err
	}
	if err := j.writer.commandFrameSizeError(size); err != nil {
		return 0, err
	}
	if err := j.emitDirectCommandWALAppendBeforeLocked(observe); err != nil {
		return 0, err
	}
	if err := j.maybeRotateForFrameLockedObserved(size, syncCurrent, observe); err != nil {
		return 0, err
	}
	lsn, err := j.reserveLSNLocked()
	if err != nil {
		return 0, err
	}
	if err := j.writer.AppendRawKVSingleCommandDirect(lsn, baseAppliedLSN, op); err != nil {
		if rollbackErr := j.owner.rollbackReservedLSN(lsn); rollbackErr != nil {
			return 0, errors.Join(err, rollbackErr)
		}
		return 0, err
	}
	j.recordAppendedLSNLocked(lsn)
	return lsn, nil
}

// AppendRawKVPointCommandTrusted appends a caller-validated public raw KV point
// Set/Delete command. It preserves the same LSN reservation and rollback
// semantics as AppendRawKVSingleCommand while avoiding redundant operation
// validation in the public cached hot path.
func (j *CommandJournal) AppendRawKVPointCommandTrusted(baseAppliedLSN uint64, op RawKVOp, key, value []byte) (uint64, error) {
	if j == nil {
		return 0, errors.New("commitlog: command journal is closed")
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.appendRawKVPointCommandTrustedLocked(baseAppliedLSN, op, key, value, false, false)
}

func (j *CommandJournal) AppendRawKVPointCommandTrustedWithRotateSync(baseAppliedLSN uint64, op RawKVOp, key, value []byte, syncCurrent bool) (uint64, error) {
	if j == nil {
		return 0, errors.New("commitlog: command journal is closed")
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.appendRawKVPointCommandTrustedLocked(baseAppliedLSN, op, key, value, syncCurrent, false)
}

// AppendRawKVPointCommandTrustedAndFlush appends a caller-validated public raw
// KV point command and flushes/syncs the writer while holding the journal lock.
// When sync is true, any segment rotated before the append is also synced before
// the new frame is written, preserving durable command-WAL prefix ordering for
// sync point writes.
func (j *CommandJournal) AppendRawKVPointCommandTrustedAndFlush(baseAppliedLSN uint64, op RawKVOp, key, value []byte, sync bool) (uint64, error) {
	lsn, _, err := j.AppendRawKVPointCommandTrustedAndFlushMeasured(baseAppliedLSN, op, key, value, sync)
	return lsn, err
}

func (j *CommandJournal) AppendRawKVPointCommandTrustedAndFlushMeasured(baseAppliedLSN uint64, op RawKVOp, key, value []byte, sync bool) (uint64, CommandJournalAppendFlushTiming, error) {
	var timing CommandJournalAppendFlushTiming
	if j == nil {
		return 0, timing, errors.New("commitlog: command journal is closed")
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	observe := durabilitycut.Enabled()
	appendStart := time.Now()
	lsn, err := j.appendRawKVPointCommandTrustedLocked(baseAppliedLSN, op, key, value, sync, observe)
	timing.Append = time.Since(appendStart)
	if err != nil {
		return 0, timing, err
	}
	if err := j.emitDirectCommandWALAppendAfterLocked(observe, lsn); err != nil {
		return lsn, timing, err
	}
	flushStart := time.Now()
	if err := j.flushDirectCommandWALLocked(sync, observe); err != nil {
		timing.Flush = time.Since(flushStart)
		return lsn, timing, err
	}
	timing.Flush = time.Since(flushStart)
	return lsn, timing, nil
}

// AppendRawKVPointCommandTrustedWithRevisionAndFlush appends a caller-validated
// public raw KV point command with native entry revision metadata and
// flushes/syncs the writer while holding the journal lock.
func (j *CommandJournal) AppendRawKVPointCommandTrustedWithRevisionAndFlush(baseAppliedLSN uint64, op RawKVOp, key, value []byte, revision uint64, sync bool) (uint64, error) {
	lsn, _, err := j.AppendRawKVPointCommandTrustedWithRevisionAndFlushMeasured(baseAppliedLSN, op, key, value, revision, sync)
	return lsn, err
}

func (j *CommandJournal) AppendRawKVPointCommandTrustedWithRevisionAndFlushMeasured(baseAppliedLSN uint64, op RawKVOp, key, value []byte, revision uint64, sync bool) (uint64, CommandJournalAppendFlushTiming, error) {
	var timing CommandJournalAppendFlushTiming
	if j == nil {
		return 0, timing, errors.New("commitlog: command journal is closed")
	}
	if revision == 0 {
		return j.AppendRawKVPointCommandTrustedAndFlushMeasured(baseAppliedLSN, op, key, value, sync)
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	observe := durabilitycut.Enabled()
	appendStart := time.Now()
	lsn, err := j.appendRawKVPointCommandTrustedWithRevisionLocked(baseAppliedLSN, op, key, value, revision, sync, observe)
	timing.Append = time.Since(appendStart)
	if err != nil {
		return 0, timing, err
	}
	if err := j.emitDirectCommandWALAppendAfterLocked(observe, lsn); err != nil {
		return lsn, timing, err
	}
	flushStart := time.Now()
	if err := j.flushDirectCommandWALLocked(sync, observe); err != nil {
		timing.Flush = time.Since(flushStart)
		return lsn, timing, err
	}
	timing.Flush = time.Since(flushStart)
	return lsn, timing, nil
}

func (j *CommandJournal) AppendRawKVPointCommandTrustedWithRevisionAndRotateSync(baseAppliedLSN uint64, op RawKVOp, key, value []byte, revision uint64, syncCurrent bool) (uint64, error) {
	if j == nil {
		return 0, errors.New("commitlog: command journal is closed")
	}
	if revision == 0 {
		return j.AppendRawKVPointCommandTrustedWithRotateSync(baseAppliedLSN, op, key, value, syncCurrent)
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.appendRawKVPointCommandTrustedWithRevisionLocked(baseAppliedLSN, op, key, value, revision, syncCurrent, false)
}

func (j *CommandJournal) appendRawKVPointCommandTrustedLocked(baseAppliedLSN uint64, op RawKVOp, key, value []byte, syncCurrent, observe bool) (uint64, error) {
	return j.appendRawKVPointCommandTrustedWithRevisionLocked(baseAppliedLSN, op, key, value, 0, syncCurrent, observe)
}

func (j *CommandJournal) appendRawKVPointCommandTrustedWithRevisionLocked(baseAppliedLSN uint64, op RawKVOp, key, value []byte, revision uint64, syncCurrent, observe bool) (uint64, error) {
	if j.writer == nil || j.owner == nil {
		return 0, errors.New("commitlog: command journal is closed")
	}
	valueLen, payloadLen, size, err := trustedRawKVPointCommandFrameLens(op, key, value, revision)
	if err != nil {
		return 0, err
	}
	if err := j.writer.commandFrameSizeError(size); err != nil {
		return 0, err
	}
	if err := j.emitDirectCommandWALAppendBeforeLocked(observe); err != nil {
		return 0, err
	}
	if err := j.maybeRotateForFrameLockedObserved(size, syncCurrent, observe); err != nil {
		return 0, err
	}
	lsn, err := j.reserveLSNLocked()
	if err != nil {
		return 0, err
	}
	if err := j.writer.appendRawKVPointCommandDirectTrustedSizedWithRevision(lsn, baseAppliedLSN, op, key, value, revision, valueLen, payloadLen, size); err != nil {
		if rollbackErr := j.owner.rollbackReservedLSN(lsn); rollbackErr != nil {
			return 0, errors.Join(err, rollbackErr)
		}
		return 0, err
	}
	j.recordAppendedLSNLocked(lsn)
	return lsn, nil
}

func (j *CommandJournal) AppendRawKVBatchPayloadCommand(baseAppliedLSN uint64, payload []byte) (uint64, error) {
	if j == nil {
		return 0, errors.New("commitlog: command journal is closed")
	}
	if err := validateRawKVBatchPayload(payload); err != nil {
		return 0, err
	}
	return j.AppendRawKVBatchPayloadCommandTrusted(baseAppliedLSN, payload)
}

func (j *CommandJournal) AppendRawKVBatchPayloadCommandAndFlushMeasured(baseAppliedLSN uint64, payload []byte, sync bool) (uint64, CommandJournalAppendFlushTiming, error) {
	if j == nil {
		return 0, CommandJournalAppendFlushTiming{}, errors.New("commitlog: command journal is closed")
	}
	if err := validateRawKVBatchPayload(payload); err != nil {
		return 0, CommandJournalAppendFlushTiming{}, err
	}
	return j.AppendRawKVBatchPayloadCommandTrustedAndFlushMeasured(baseAppliedLSN, payload, sync)
}

// AppendRawKVBatchPayloadCommandTrusted appends a caller-validated canonical
// RawKVBatch payload.
func (j *CommandJournal) AppendRawKVBatchPayloadCommandTrusted(baseAppliedLSN uint64, payload []byte) (uint64, error) {
	return j.AppendRawKVBatchPayloadCommandTrustedWithRotateSync(baseAppliedLSN, payload, false)
}

func (j *CommandJournal) AppendRawKVBatchPayloadCommandTrustedWithRotateSync(baseAppliedLSN uint64, payload []byte, syncCurrent bool) (uint64, error) {
	if j == nil {
		return 0, errors.New("commitlog: command journal is closed")
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.writer == nil || j.owner == nil {
		return 0, errors.New("commitlog: command journal is closed")
	}
	size, err := commandFrameEncodedSizeFromLengths(len(payload), 0, 0, 0)
	if err != nil {
		return 0, err
	}
	if err := j.writer.commandFrameSizeError(size); err != nil {
		return 0, err
	}
	if err := j.maybeRotateForFrameLocked(size, syncCurrent); err != nil {
		return 0, err
	}
	lsn, err := j.reserveLSNLocked()
	if err != nil {
		return 0, err
	}
	if err := j.writer.AppendRawKVBatchPayloadCommandDirectTrusted(lsn, baseAppliedLSN, payload); err != nil {
		if rollbackErr := j.owner.rollbackReservedLSN(lsn); rollbackErr != nil {
			return 0, errors.Join(err, rollbackErr)
		}
		return 0, err
	}
	j.recordAppendedLSNLocked(lsn)
	return lsn, nil
}

// AppendRawKVBatchPayloadScanCommandTrusted appends a caller-validated
// replayable RawKVBatch operation source without materializing the canonical
// payload slice.
func (j *CommandJournal) AppendRawKVBatchPayloadScanCommandTrusted(baseAppliedLSN uint64, plan RawKVBatchPayloadPlan, scan RawKVBatchOperationScanner) (uint64, error) {
	return j.appendRawKVBatchPayloadScanCommandTrusted(baseAppliedLSN, plan, scan, false)
}

// AppendRawKVBatchPayloadScanCommandTrustedObserved appends a scanned payload
// and emits append boundaries under the journal lock.
func (j *CommandJournal) AppendRawKVBatchPayloadScanCommandTrustedObserved(baseAppliedLSN uint64, plan RawKVBatchPayloadPlan, scan RawKVBatchOperationScanner) (uint64, error) {
	return j.appendRawKVBatchPayloadScanCommandTrusted(baseAppliedLSN, plan, scan, durabilitycut.Enabled())
}

func (j *CommandJournal) appendRawKVBatchPayloadScanCommandTrusted(baseAppliedLSN uint64, plan RawKVBatchPayloadPlan, scan RawKVBatchOperationScanner, observe bool) (uint64, error) {
	if j == nil {
		return 0, errors.New("commitlog: command journal is closed")
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.writer == nil || j.owner == nil {
		return 0, errors.New("commitlog: command journal is closed")
	}
	if err := j.emitDirectCommandWALAppendBeforeLocked(observe); err != nil {
		return 0, err
	}
	if err := plan.validate(); err != nil {
		return 0, err
	}
	size, err := commandFrameEncodedSizeFromLengths(plan.PayloadLen, 0, 0, 0)
	if err != nil {
		return 0, err
	}
	if err := j.writer.commandFrameSizeError(size); err != nil {
		return 0, err
	}
	if err := j.maybeRotateForFrameLocked(size, false); err != nil {
		return 0, err
	}
	lsn, err := j.reserveLSNLocked()
	if err != nil {
		return 0, err
	}
	if err := j.writer.AppendRawKVBatchPayloadScanCommandDirectTrusted(lsn, baseAppliedLSN, plan, scan); err != nil {
		if rollbackErr := j.owner.rollbackReservedLSN(lsn); rollbackErr != nil {
			return 0, errors.Join(err, rollbackErr)
		}
		return 0, err
	}
	j.recordAppendedLSNLocked(lsn)
	if err := j.emitDirectCommandWALAppendAfterLocked(observe, lsn); err != nil {
		return lsn, err
	}
	return lsn, nil
}

// AppendCommandPayloadTrusted appends a caller-validated canonical command
// payload. It validates only command identity and frame size; callers must use
// this only for payloads built by the matching commitlog encoder.
func (j *CommandJournal) AppendCommandPayloadTrusted(kind CommandKind, scope CommandScope, format PayloadFormat, baseAppliedLSN uint64, payload []byte) (uint64, error) {
	return j.appendCommandPayloadTrusted(kind, scope, format, baseAppliedLSN, payload, false)
}

// AppendCommandPayloadTrustedObserved appends a trusted payload and emits
// append boundaries under the journal lock.
func (j *CommandJournal) AppendCommandPayloadTrustedObserved(kind CommandKind, scope CommandScope, format PayloadFormat, baseAppliedLSN uint64, payload []byte) (uint64, error) {
	return j.appendCommandPayloadTrusted(kind, scope, format, baseAppliedLSN, payload, durabilitycut.Enabled())
}

func (j *CommandJournal) appendCommandPayloadTrusted(kind CommandKind, scope CommandScope, format PayloadFormat, baseAppliedLSN uint64, payload []byte, observe bool) (uint64, error) {
	if j == nil {
		return 0, errors.New("commitlog: command journal is closed")
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.writer == nil || j.owner == nil {
		return 0, errors.New("commitlog: command journal is closed")
	}
	if err := j.emitDirectCommandWALAppendBeforeLocked(observe); err != nil {
		return 0, err
	}
	if err := validateCommandEnvelopeIdentity(CommandEnvelope{
		LSN:           1,
		Kind:          kind,
		Scope:         scope,
		PayloadFormat: format,
	}); err != nil {
		return 0, err
	}
	size, err := commandFrameEncodedSizeFromLengths(len(payload), 0, 0, 0)
	if err != nil {
		return 0, err
	}
	if err := j.writer.commandFrameSizeError(size); err != nil {
		return 0, err
	}
	if err := j.maybeRotateForFrameLocked(size, false); err != nil {
		return 0, err
	}
	lsn, err := j.reserveLSNLocked()
	if err != nil {
		return 0, err
	}
	if err := j.writer.AppendCommandPayloadDirectTrusted(lsn, baseAppliedLSN, kind, scope, format, payload); err != nil {
		if rollbackErr := j.owner.rollbackReservedLSN(lsn); rollbackErr != nil {
			return 0, errors.Join(err, rollbackErr)
		}
		return 0, err
	}
	j.recordAppendedLSNLocked(lsn)
	if err := j.emitDirectCommandWALAppendAfterLocked(observe, lsn); err != nil {
		return lsn, err
	}
	return lsn, nil
}

func (j *CommandJournal) flushLocked(sync bool) error {
	if err := j.stableRotationFailStopErrorLocked(); err != nil {
		return err
	}
	if j == nil || j.writer == nil {
		return errors.New("commitlog: command journal is closed")
	}
	defer j.syncAdvisoryActiveBytesLocked()
	if sync {
		return j.writer.Sync()
	}
	return j.writer.Flush()
}

func (j *CommandJournal) emitDirectCommandWALAppendBeforeLocked(observe bool) error {
	if err := j.stableRotationFailStopErrorLocked(); err != nil {
		return err
	}
	if !observe {
		return nil
	}
	return durabilitycut.EmitBasic(durabilitycut.BeforeDependencyAppend, durabilitycut.ResourceCommandWAL, j.root)
}

func (j *CommandJournal) emitDirectCommandWALAppendAfterLocked(observe bool, lsn uint64) error {
	if !observe {
		return nil
	}
	return durabilitycut.EmitPathLSN(durabilitycut.AfterDependencyAppend, durabilitycut.ResourceCommandWAL, j.root, j.path, lsn)
}

func (j *CommandJournal) flushDirectCommandWALLocked(sync, observe bool) error {
	if err := j.stableRotationFailStopErrorLocked(); err != nil {
		return err
	}
	if !observe {
		return j.flushLocked(sync)
	}
	before, after := durabilitycut.BeforeUserspaceFlush, durabilitycut.AfterUserspaceFlush
	if sync {
		before, after = durabilitycut.BeforeDependencyFileSync, durabilitycut.AfterDependencyFileSync
	}
	if err := durabilitycut.EmitStablePath(before, durabilitycut.ResourceCommandWAL, j.root, j.path, j.writer.f); err != nil {
		return err
	}
	if err := j.flushLocked(sync); err != nil {
		return err
	}
	return durabilitycut.EmitStablePath(after, durabilitycut.ResourceCommandWAL, j.root, j.path, j.writer.f)
}

// AppendRawKVBatchPayloadCommandTrustedAndFlush appends a caller-validated
// RawKVBatch payload and flushes/syncs the writer while holding the journal
// lock. If the append succeeds but the flush fails, the allocated LSN is
// returned with the flush error so callers can preserve the commit-ambiguous
// command-WAL failure contract.
func (j *CommandJournal) AppendRawKVBatchPayloadCommandTrustedAndFlush(baseAppliedLSN uint64, payload []byte, sync bool) (uint64, error) {
	lsn, _, err := j.AppendRawKVBatchPayloadCommandTrustedAndFlushMeasured(baseAppliedLSN, payload, sync)
	return lsn, err
}

func (j *CommandJournal) AppendRawKVBatchPayloadCommandTrustedAndFlushMeasured(baseAppliedLSN uint64, payload []byte, sync bool) (uint64, CommandJournalAppendFlushTiming, error) {
	var timing CommandJournalAppendFlushTiming
	if j == nil {
		return 0, timing, errors.New("commitlog: command journal is closed")
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.writer == nil || j.owner == nil {
		return 0, timing, errors.New("commitlog: command journal is closed")
	}
	appendStart := time.Now()
	size, err := commandFrameEncodedSizeFromLengths(len(payload), 0, 0, 0)
	if err != nil {
		timing.Append = time.Since(appendStart)
		return 0, timing, err
	}
	if err := j.writer.commandFrameSizeError(size); err != nil {
		timing.Append = time.Since(appendStart)
		return 0, timing, err
	}
	observe := durabilitycut.Enabled()
	if err := j.emitDirectCommandWALAppendBeforeLocked(observe); err != nil {
		timing.Append = time.Since(appendStart)
		return 0, timing, err
	}
	if err := j.maybeRotateForFrameLockedObserved(size, sync, observe); err != nil {
		timing.Append = time.Since(appendStart)
		return 0, timing, err
	}
	lsn, err := j.reserveLSNLocked()
	if err != nil {
		timing.Append = time.Since(appendStart)
		return 0, timing, err
	}
	if err := j.writer.AppendRawKVBatchPayloadCommandDirectTrusted(lsn, baseAppliedLSN, payload); err != nil {
		if rollbackErr := j.owner.rollbackReservedLSN(lsn); rollbackErr != nil {
			timing.Append = time.Since(appendStart)
			return 0, timing, errors.Join(err, rollbackErr)
		}
		timing.Append = time.Since(appendStart)
		return 0, timing, err
	}
	j.recordAppendedLSNLocked(lsn)
	timing.Append = time.Since(appendStart)
	if err := j.emitDirectCommandWALAppendAfterLocked(observe, lsn); err != nil {
		return lsn, timing, err
	}
	flushStart := time.Now()
	err = j.flushDirectCommandWALLocked(sync, observe)
	timing.Flush = time.Since(flushStart)
	if err != nil {
		return lsn, timing, err
	}
	return lsn, timing, nil
}

// AppendRawKVBatchPayloadScanCommandTrustedAndFlush appends a caller-validated
// replayable RawKVBatch operation source and flushes/syncs the writer while
// holding the journal lock.
func (j *CommandJournal) AppendRawKVBatchPayloadScanCommandTrustedAndFlush(baseAppliedLSN uint64, plan RawKVBatchPayloadPlan, scan RawKVBatchOperationScanner, sync bool) (uint64, error) {
	if j == nil {
		return 0, errors.New("commitlog: command journal is closed")
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.writer == nil || j.owner == nil {
		return 0, errors.New("commitlog: command journal is closed")
	}
	if err := plan.validate(); err != nil {
		return 0, err
	}
	size, err := commandFrameEncodedSizeFromLengths(plan.PayloadLen, 0, 0, 0)
	if err != nil {
		return 0, err
	}
	if err := j.writer.commandFrameSizeError(size); err != nil {
		return 0, err
	}
	if err := j.maybeRotateForFrameLocked(size, sync); err != nil {
		return 0, err
	}
	lsn, err := j.reserveLSNLocked()
	if err != nil {
		return 0, err
	}
	if err := j.writer.AppendRawKVBatchPayloadScanCommandDirectTrusted(lsn, baseAppliedLSN, plan, scan); err != nil {
		if rollbackErr := j.owner.rollbackReservedLSN(lsn); rollbackErr != nil {
			return 0, errors.Join(err, rollbackErr)
		}
		return 0, err
	}
	j.recordAppendedLSNLocked(lsn)
	err = j.flushLocked(sync)
	if err != nil {
		return lsn, err
	}
	return lsn, nil
}

func (j *CommandJournal) Path() string {
	if j == nil {
		return ""
	}
	return j.path
}

func (j *CommandJournal) Flush() error {
	if j == nil {
		return nil
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if err := j.stableRotationFailStopErrorLocked(); err != nil {
		return err
	}
	if j.writer == nil {
		return nil
	}
	defer j.syncAdvisoryActiveBytesLocked()
	return j.writer.Flush()
}

func (j *CommandJournal) Sync() error {
	if j == nil {
		return nil
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if err := j.stableRotationFailStopErrorLocked(); err != nil {
		return err
	}
	if j.writer == nil {
		return nil
	}
	defer j.syncAdvisoryActiveBytesLocked()
	return j.writer.Sync()
}

// FlushObserved flushes or syncs the exact active segment while holding the
// same lock used to emit its durability boundaries.
func (j *CommandJournal) FlushObserved(sync bool) error {
	if j == nil {
		return nil
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if err := j.stableRotationFailStopErrorLocked(); err != nil {
		return err
	}
	if j.writer == nil {
		return nil
	}
	return j.flushDirectCommandWALLocked(sync, durabilitycut.Enabled())
}

func (j *CommandJournal) Close() error {
	if j == nil {
		return nil
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.syncCond == nil {
		j.syncCond = sync.NewCond(&j.mu)
	}
	if j.closing {
		for !j.closed {
			j.syncCond.Wait()
		}
		return j.closeErr
	}
	j.closing = true
	j.pendingCheckpointReserveSeq = 0
	j.rotationDebt = rotationDebtRegistration{}
	j.cancelFixedWALAheadLocked()
	for (j.fixedAhead != nil && !j.fixedAhead.done) || j.fixedAheadWorkers > 0 {
		j.syncCond.Wait()
	}
	for j.syncPins != 0 {
		j.syncCond.Wait()
	}
	if j.capturedFile != nil {
		j.releaseCapturedFileLocked(j.capturedFile)
		j.capturedFile = nil
	}
	var closeErrs []error
	for _, rotation := range j.pendingStableRotations {
		rotation.Release()
	}
	j.pendingStableRotations = nil
	if pending := j.pendingStableSuccessor; pending != nil {
		if pending.file != nil {
			closeErrs = append(closeErrs, pending.file.Close())
			pending.file = nil
		}
		j.pendingStableSuccessor = nil
	}
	if j.writer != nil {
		if err := j.writer.Close(); err != nil {
			closeErrs = append(closeErrs, err)
		}
		j.writer = nil
	}
	j.syncAdvisoryActiveBytesLocked()
	if j.owner != nil {
		if !j.sharedOwner {
			closeErrs = append(closeErrs, j.owner.Close())
		}
		j.owner = nil
	}
	if j.stableParent != nil {
		closeErrs = append(closeErrs, j.stableParent.Close())
		j.stableParent = nil
	}
	closeErrs = append(closeErrs, j.fixedAheadErr, j.fileSync.err())
	j.fixedAhead = nil
	j.sealedSummaries.clear()
	j.closeErr = errors.Join(closeErrs...)
	j.closed = true
	j.syncCond.Broadcast()
	return j.closeErr
}
