package valuelog

import (
	"encoding/binary"
	"errors"
	"fmt"
	"log"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/snissn/gomap/TreeDB/internal/crc"
	"github.com/snissn/gomap/TreeDB/internal/crypto"
	"github.com/snissn/gomap/TreeDB/internal/durabilitycut"
	"github.com/snissn/gomap/TreeDB/internal/limits"
	"github.com/snissn/gomap/TreeDB/internal/retainedalloc"
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
	"github.com/snissn/gomap/TreeDB/page"
	templ "github.com/snissn/gomap/TreeDB/template"
)

const (
	// Keep decoded grouped-frame retention bounded while allowing enough entries
	// to cover hot read working sets (including K=32 128 KiB packed leaf frames).
	// Shards are lazily allocated per populated file, and bytes are capped by the
	// manager-level budget below.
	defaultGroupedFrameCacheEntries     = 4096
	defaultGroupedFrameCacheMaxRawBytes = 1 << 20
	defaultGroupedFrameCacheMaxBytes    = 64 << 20
	valueLogRecordCRCPrefixBytes        = HeaderSize - headerWithoutCRC
)

type sealedLazyMmapDenyReason uint8

const (
	sealedLazyMmapDenyNone sealedLazyMmapDenyReason = iota
	sealedLazyMmapDenyCountCap
	sealedLazyMmapDenyBytesCap
)

// File represents a value-log segment on disk.
type File struct {
	ID                 uint32
	Path               string
	File               *os.File
	remote             *remoteSegmentSource
	manager            *Manager
	RefCount           atomic.Int64
	IsZombie           atomic.Bool
	retryDeletePending atomic.Bool
	stableIdentity     rootpublication.StableIdentity
	stableNamespace    string
	stableObserved     bool
	// pendingRetiredReconcile packs into the 7-byte alignment hole after
	// stableObserved so File keeps its exact 3104-byte layout.
	pendingRetiredReconcile atomic.Bool
	// Registered parent authority is immutable and independent of pin observation.
	// Registration closes its short-lived handle; retirement retains its own.
	registeredParentIdentity rootpublication.StableIdentity
	// retirementIdentity is captured under manager.mu before retirement or
	// destructive admission. It survives Close and is independent of pins.
	retirementIdentity rootpublication.StableIdentity
	// deletionAdmissions is protected by manager.mu. Eviction must retain the
	// exact owner and parent until each admitted destructive attempt finishes.
	deletionAdmissions int
	// deletionDone is lazily allocated under manager.mu when a caller awaits
	// an in-flight deletion admission and closed when deletionAdmissions hits 0.
	deletionDone chan struct{}
	// The physical parent is captured with retirementIdentity, independently of
	// an optional pin registry. A missing configured alias is not absence proof.
	retirementParentMu       sync.Mutex
	retirementParent         *retirementParentHandle
	retirementParentIdentity rootpublication.StableIdentity
	retirementParentReleased bool
	currentWritable          atomic.Bool
	dictLookup               DictLookup
	templateLookup           TemplateLookup
	templateDecodeOpts       templ.DecodeOptions
	templateDefCache         *templateDefCache
	cipher                   *crypto.FrameCipher
	// compactLeafPayloadAllowed is derived at open time from the file ID and
	// path. Hot reads should not re-run filepath parsing for every leaf payload.
	// Tests may still construct File literals directly; those fall back to
	// deriving eligibility from ID/Path in allowsCompactLeafPayload.
	compactLeafPayloadAllowed    bool
	compactLeafPayloadAllowedSet bool

	cacheMu    sync.RWMutex
	groupedMu  sync.Mutex
	scratchMu  sync.Mutex
	cacheStart atomic.Int64
	cacheK     int
	cacheFlags byte
	cacheLen   int
	cacheOffs  [MaxFrameK + 1]uint32
	cacheRaw   []byte
	// decodeScratch retains reusable decode buffers for compressed grouped reads,
	// reducing sync.Pool churn across adjacent and parallel frame misses.
	decodeScratch      []byte
	decodeScratchSpare [][]byte
	// cacheRawPooled tracks whether cacheRaw currently owns a pooled decode
	// scratch buffer that must be returned on eviction.
	cacheRawPooled bool

	groupedFrameCacheEntries  int
	groupedFrameCacheMaxRaw   int
	groupedFrameCacheMaxBytes int64
	groupedFrameCacheBudget   *groupedFrameCacheBudget
	groupedFrameCache         atomic.Pointer[groupedFrameCache]

	closed atomic.Bool
	// Close completion and physical deletion are cold-path operations.
	closeMu                     sync.Mutex
	closeErr                    error
	closeReceipt                FileCleanupFailure
	terminalParent              *os.File
	constructionParents         [2]*os.File
	constructionParentAttempted [2]bool
	constructionParentErrors    [2]error
	terminalParentAttempted     bool
	terminalParentErr           error
	producerMetadata            *retainedalloc.Owner
	producerCharge              uint64
	terminalNext                *File
	terminalMu                  sync.Mutex
	terminalAttempted           bool
	terminalErr                 error
	failureNext                 *File
	failureRegistered           bool
	closeAttempted              bool
	terminalWalk                atomic.Bool
	producerDetached            atomic.Bool
	producerDeleteGuards        atomic.Int64
	deleteMu                    sync.Mutex
	deleteCompleted             bool // protected by deleteMu; never recheck a retired inode

	// mmapData holds the current read-only mapping. Readers load it without locks.
	mmapData         atomic.Value // stores []byte (may be nil slice)
	fileSize         atomic.Int64 // last known on-disk size; 0 means unknown
	verifiedFileSize atomic.Int64 // size observed from stat/barrier; 0 means unknown

	remapMu        sync.Mutex
	remapRequested atomic.Bool
	// Queued/running asynchronous remap borrows this original containing File.
	// closeMu serializes admission with Close; Close joins outside all locks.
	remapWorkers sync.WaitGroup

	currentMappingV6       ownedMmapV6
	legacyMappingV6        bool
	deadMappings           []ownedMmapV6
	deadMappedBytes        atomic.Uint64
	remapCount             atomic.Uint64
	deadMappingsCount      atomic.Uint64
	sealedMapDeniedByCount atomic.Uint64
	sealedMapDeniedByBytes atomic.Uint64
	sealedLazyMmapDenied   atomic.Bool
	// Deny-budget snapshot used to preserve cheap deny fast-paths while still
	// allowing recovery when global sealed mmap budgets are raised.
	sealedLazyMmapDeniedCountCap atomic.Int64
	sealedLazyMmapDeniedBytesCap atomic.Int64
	mmapReadHits                 atomic.Uint64
	mmapReadHitShards            [16]mmapReadHitShard
	mmapReadMissNoMapping        atomic.Uint64
	// mmapReadMissOutOfRange counts reads that miss because the requested record
	// range is not currently covered by the active mmap.
	mmapReadMissOutOfRange atomic.Uint64
	// mmapReadMissDeadMappingCap counts fallback reads where remap growth is
	// skipped because the dead-mapping budget is exhausted.
	mmapReadMissDeadMappingCap atomic.Uint64
	// mmapReadFallbackReadAt counts reads that ultimately fall back to ReadAt.
	mmapReadFallbackReadAt atomic.Uint64
	// readRecordCRCChecks counts value-log record checksum computations on read paths.
	readRecordCRCChecks atomic.Uint64
}

// IsCurrentWritable reports whether this segment may still receive appends.
// RegisteredParentIdentity is the immutable physical parent captured by the
// original checked file registration, not a newly opened namespace authority.
func (f *File) RegisteredParentIdentity() rootpublication.StableIdentity {
	if f == nil {
		return rootpublication.StableIdentity{}
	}
	return f.registeredParentIdentity
}

func (f *File) IsCurrentWritable() bool {
	return f != nil && !f.IsZombie.Load() && f.currentWritable.Load()
}

func (f *File) allowsCompactLeafPayload() bool {
	if f == nil {
		return false
	}
	if !f.compactLeafPayloadAllowedSet {
		return allowsCompactLeafLogPayload(f.ID, f.Path)
	}
	return f.compactLeafPayloadAllowed
}

func (f *File) maybeDecodeLeafLogPayloadTo(payload, dst []byte) ([]byte, bool, bool, error) {
	return maybeDecodeLeafLogPayloadToAllowed(f.allowsCompactLeafPayload(), payload, dst)
}

func (f *File) appendMaybeDecodeLeafLogPayload(dst, payload []byte) ([]byte, error) {
	return appendMaybeDecodeLeafLogPayloadAllowed(f.allowsCompactLeafPayload(), dst, payload)
}

func openFile(path string, id uint32, dictLookup DictLookup, templateLookup TemplateLookup, templateOpts templ.DecodeOptions, templateCache *templateDefCache) (result *File, retErr error) {
	// registerSegmentLocked admitted this exact original File and both bounded
	// parent operands before invoking the constructor. Standalone legacy users
	// retain the same payload through its actual error receipt.
	vf := &File{
		ID: id, Path: path, dictLookup: dictLookup, templateLookup: templateLookup,
		templateDecodeOpts: templateOpts, templateDefCache: templateCache,
		compactLeafPayloadAllowed:    allowsCompactLeafLogPayload(id, path),
		compactLeafPayloadAllowedSet: true,
		groupedFrameCacheEntries:     defaultGroupedFrameCacheEntries,
		groupedFrameCacheMaxRaw:      defaultGroupedFrameCacheMaxRawBytes,
		groupedFrameCacheMaxBytes:    defaultGroupedFrameCacheMaxBytes,
	}
	vf.mmapData.Store([]byte(nil))
	defer func() {
		var parentErr error
		for i := range vf.constructionParents {
			parentErr = errors.Join(parentErr, vf.closeConstructionParent(i))
		}
		retErr = errors.Join(retErr, parentErr)
		if retErr != nil {
			actual := vf.Close()
			if actual != nil {
				result = vf
				retErr = errors.Join(retErr, actual)
			} else {
				result = nil
			}
		}
	}()
	parent, parentIdentity, err := openRegisteredSegmentParent(path)
	vf.constructionParents[0] = parent
	vf.registeredParentIdentity = parentIdentity
	if err != nil && !errors.Is(err, rootpublication.ErrStableIdentityUnsupported) {
		return nil, err
	}
	supportedParent := err == nil && parent != nil
	vf.File, err = openSegmentReadHandle(path)
	if err != nil {
		return nil, err
	}
	if supportedParent {
		if err := validateRegisteredSegmentParent(path, vf, parent, parentIdentity); err != nil {
			return nil, err
		}
	}
	if info, err := vf.File.Stat(); err == nil {
		vf.noteVerifiedFileSize(info.Size())
	}
	return vf, nil
}

func atomicMaxInt64(dst *atomic.Int64, val int64) {
	for {
		cur := dst.Load()
		if cur >= val {
			return
		}
		if dst.CompareAndSwap(cur, val) {
			return
		}
	}
}

func (f *File) noteVerifiedFileSize(size int64) {
	if f == nil || size <= 0 {
		return
	}
	atomicMaxInt64(&f.fileSize, size)
	atomicMaxInt64(&f.verifiedFileSize, size)
}

var (
	managerTestHookMu sync.RWMutex
	openSegmentFile   = openFile
	scanSegmentPaths  = listSegments
)

func swapOpenSegmentFileForTest(hook func(path string, id uint32, dictLookup DictLookup, templateLookup TemplateLookup, templateOpts templ.DecodeOptions, templateCache *templateDefCache) (*File, error)) (prev func(path string, id uint32, dictLookup DictLookup, templateLookup TemplateLookup, templateOpts templ.DecodeOptions, templateCache *templateDefCache) (*File, error)) {
	managerTestHookMu.Lock()
	prev = openSegmentFile
	openSegmentFile = hook
	managerTestHookMu.Unlock()
	return prev
}

func swapScanSegmentPathsForTest(hook func(string) ([]segmentInfo, error)) (prev func(string) ([]segmentInfo, error)) {
	managerTestHookMu.Lock()
	prev = scanSegmentPaths
	scanSegmentPaths = hook
	managerTestHookMu.Unlock()
	return prev
}

func currentOpenSegmentFile() func(path string, id uint32, dictLookup DictLookup, templateLookup TemplateLookup, templateOpts templ.DecodeOptions, templateCache *templateDefCache) (*File, error) {
	managerTestHookMu.RLock()
	hook := openSegmentFile
	managerTestHookMu.RUnlock()
	return hook
}

func currentScanSegmentPaths() func(string) ([]segmentInfo, error) {
	managerTestHookMu.RLock()
	hook := scanSegmentPaths
	managerTestHookMu.RUnlock()
	return hook
}

func (f *File) setCacheRawLocked(raw []byte, pooled bool) {
	if f.cacheRawPooled && cap(f.cacheRaw) > 0 {
		f.stashDecodeScratch(f.cacheRaw)
	}
	f.cacheRaw = raw
	f.cacheRawPooled = pooled
}

const (
	fileDecodeScratchSpareKeep      = 2
	fileDecodeScratchRetainMaxBytes = 128 << 10
)

func (f *File) stashDecodeScratch(buf []byte) {
	if cap(buf) == 0 {
		return
	}
	if cap(buf) > maxDecodeScratchKeep {
		putDecodeScratch(buf)
		return
	}
	f.scratchMu.Lock()
	defer f.scratchMu.Unlock()
	f.stashDecodeScratchLocked(buf[:0])
}

func (f *File) stashDecodeScratchLocked(buf []byte) {
	if cap(buf) == 0 {
		return
	}
	if cap(buf) > fileDecodeScratchRetainMaxBytes {
		putDecodeScratch(buf)
		return
	}
	if cap(f.decodeScratch) == 0 {
		f.decodeScratch = buf
		if len(f.decodeScratchSpare) != 0 {
			f.trimDecodeScratchLocked()
		}
		return
	}
	if cap(buf) > cap(f.decodeScratch) {
		old := f.decodeScratch
		f.decodeScratch = buf
		buf = old
	}
	if len(f.decodeScratchSpare) < fileDecodeScratchSpareKeep {
		f.decodeScratchSpare = append(f.decodeScratchSpare, buf[:0])
		f.trimDecodeScratchLocked()
		return
	}
	putDecodeScratch(buf)
	f.trimDecodeScratchLocked()
}

func (f *File) trimDecodeScratchLocked() {
	total := cap(f.decodeScratch)
	for _, spare := range f.decodeScratchSpare {
		total += cap(spare)
	}
	for total > fileDecodeScratchRetainMaxBytes && len(f.decodeScratchSpare) > 0 {
		last := len(f.decodeScratchSpare) - 1
		buf := f.decodeScratchSpare[last]
		f.decodeScratchSpare[last] = nil
		f.decodeScratchSpare = f.decodeScratchSpare[:last]
		total -= cap(buf)
		putDecodeScratch(buf)
	}
	if total > fileDecodeScratchRetainMaxBytes && cap(f.decodeScratch) > 0 {
		buf := f.decodeScratch
		f.decodeScratch = nil
		putDecodeScratch(buf)
	}
}

func (f *File) decodeScratchRetainedLocked() (buffers int, bytes uint64) {
	if cap(f.decodeScratch) > 0 {
		buffers++
		bytes += uint64(cap(f.decodeScratch))
	}
	for _, buf := range f.decodeScratchSpare {
		if cap(buf) == 0 {
			continue
		}
		buffers++
		bytes += uint64(cap(buf))
	}
	return buffers, bytes
}

func (f *File) addDecodeScratchStats(stats *DecodeScratchStats) {
	if f == nil || stats == nil {
		return
	}
	f.scratchMu.Lock()
	buffers, bytes := f.decodeScratchRetainedLocked()
	f.scratchMu.Unlock()
	if buffers == 0 {
		return
	}
	stats.FileRetainedFiles++
	stats.FileRetainedBuffers += uint64(buffers)
	stats.FileRetainedBytes += bytes
}

func (f *File) takeDecodeScratch(minCap int) []byte {
	if minCap <= 0 {
		return nil
	}
	// Under concurrent parallel reads, avoid spinning on a single per-file
	// scratch mutex and fall through directly to the P-local sync.Pool.
	if !f.scratchMu.TryLock() {
		return getDecodeScratch(minCap)
	}
	if cap(f.decodeScratch) >= minCap {
		scratch := f.decodeScratch
		f.decodeScratch = nil
		f.scratchMu.Unlock()
		return scratch[:0]
	}
	for i := len(f.decodeScratchSpare) - 1; i >= 0; i-- {
		if cap(f.decodeScratchSpare[i]) < minCap {
			continue
		}
		scratch := f.decodeScratchSpare[i]
		last := len(f.decodeScratchSpare) - 1
		f.decodeScratchSpare[i] = f.decodeScratchSpare[last]
		f.decodeScratchSpare[last] = nil
		f.decodeScratchSpare = f.decodeScratchSpare[:last]
		f.scratchMu.Unlock()
		return scratch[:0]
	}
	f.scratchMu.Unlock()
	return getDecodeScratch(minCap)
}

func (f *File) releaseDecodeScratch(buf []byte) {
	if cap(buf) == 0 {
		return
	}
	if cap(buf) > maxDecodeScratchKeep {
		putDecodeScratch(buf)
		return
	}
	buf = buf[:0]
	if !f.scratchMu.TryLock() {
		putDecodeScratch(buf)
		return
	}
	f.stashDecodeScratchLocked(buf)
	f.scratchMu.Unlock()
}

// tryReleaseDecodeScratch is the strictly non-blocking counterpart used by
// peer grouped-frame cache eviction so eviction never waits on a peer file's
// scratchMu while holding the manager read lock.
func (f *File) tryReleaseDecodeScratch(buf []byte) {
	if cap(buf) == 0 {
		return
	}
	if cap(buf) > maxDecodeScratchKeep {
		putDecodeScratch(buf)
		return
	}
	buf = buf[:0]
	if !f.scratchMu.TryLock() {
		putDecodeScratch(buf)
		return
	}
	f.stashDecodeScratchLocked(buf)
	f.scratchMu.Unlock()
}

func (f *File) resetGroupedFrameCacheLocked() {
	if f == nil {
		return
	}
	old := f.groupedFrameCache.Load()
	f.groupedFrameCache.Store(nil)
	if old == nil {
		return
	}
	old.clear()
	if f.closed.Load() {
		return
	}
	f.groupedFrameCache.Store(newGroupedFrameCache(f, f.groupedFrameCacheEntries, f.groupedFrameCacheMaxRaw, f.groupedFrameCacheMaxBytes, f.groupedFrameCacheBudget))
}

func (f *File) resetGroupedFrameCacheIfPresentLocked() {
	if f == nil || f.groupedFrameCache.Load() == nil {
		return
	}
	f.resetGroupedFrameCacheLocked()
}

func (f *File) setGroupedFrameCacheBudget(budget *groupedFrameCacheBudget) {
	f.groupedMu.Lock()
	if f.groupedFrameCacheBudget == budget {
		f.groupedMu.Unlock()
		return
	}
	f.groupedFrameCacheBudget = budget
	f.resetGroupedFrameCacheIfPresentLocked()
	f.groupedMu.Unlock()
}

func (f *File) setGroupedFrameCacheEntries(entries int) {
	if entries < 0 {
		entries = 0
	}
	f.groupedMu.Lock()
	if f.groupedFrameCacheEntries == entries {
		f.groupedMu.Unlock()
		return
	}
	f.groupedFrameCacheEntries = entries
	f.resetGroupedFrameCacheIfPresentLocked()
	f.groupedMu.Unlock()
}

func (f *File) setGroupedFrameCacheMaxRawBytes(maxRaw int) {
	if maxRaw < 0 {
		maxRaw = 0
	}
	f.groupedMu.Lock()
	if f.groupedFrameCacheMaxRaw == maxRaw {
		f.groupedMu.Unlock()
		return
	}
	f.groupedFrameCacheMaxRaw = maxRaw
	f.resetGroupedFrameCacheIfPresentLocked()
	f.groupedMu.Unlock()
}

func (f *File) setGroupedFrameCacheMaxBytes(maxBytes int64) {
	if maxBytes < 0 {
		maxBytes = 0
	}
	f.groupedMu.Lock()
	if f.groupedFrameCacheMaxBytes == maxBytes {
		f.groupedMu.Unlock()
		return
	}
	f.groupedFrameCacheMaxBytes = maxBytes
	f.resetGroupedFrameCacheIfPresentLocked()
	f.groupedMu.Unlock()
}

func (f *File) ensureGroupedFrameCache() *groupedFrameCache {
	if f == nil || f.closed.Load() {
		return nil
	}
	if cache := f.groupedFrameCache.Load(); cache != nil {
		return cache
	}
	f.groupedMu.Lock()
	cache := f.groupedFrameCache.Load()
	if cache == nil && !f.closed.Load() {
		cache = newGroupedFrameCache(f, f.groupedFrameCacheEntries, f.groupedFrameCacheMaxRaw, f.groupedFrameCacheMaxBytes, f.groupedFrameCacheBudget)
		f.groupedFrameCache.Store(cache)
	}
	f.groupedMu.Unlock()
	return cache
}

func (f *File) groupedFrameCacheReadByOffsetTo(start int64, verifyCRC bool, ptr page.ValuePtr, subIndex int, dst []byte) (out []byte, usedDst bool, err error, hit bool) {
	if f == nil || f.closed.Load() {
		return nil, false, nil, false
	}
	cache := f.groupedFrameCache.Load()
	return cache.readByOffsetTo(start, verifyCRC, ptr, subIndex, dst, f)
}

func (f *File) groupedFrameCacheReadTo(start int64, verifyCRC bool, expectedK int, expectedOffsets *[MaxFrameK + 1]uint32, expectedRawLen uint32, subIndex int, dst []byte) (out []byte, usedDst bool, err error, hit bool) {
	if f == nil || f.closed.Load() {
		return nil, false, nil, false
	}
	cache := f.groupedFrameCache.Load()
	return cache.readTo(start, verifyCRC, expectedK, expectedOffsets, expectedRawLen, subIndex, dst, f)
}

func (f *File) groupedFrameCacheReadAppend(start int64, verifyCRC bool, expectedK int, expectedOffsets *[MaxFrameK + 1]uint32, expectedRawLen uint32, subIndex int, dst []byte) (out []byte, usedDst bool, err error, hit bool) {
	if f == nil || f.closed.Load() {
		return nil, false, nil, false
	}
	cache := f.groupedFrameCache.Load()
	return cache.readAppendTo(start, verifyCRC, expectedK, expectedOffsets, expectedRawLen, subIndex, dst, true, f)
}

func (f *File) groupedFrameCacheReadBatchAppend(start int64, verifyCRC bool, expectedK int, expectedOffsets *[MaxFrameK + 1]uint32, expectedRawLen uint32, ptrs []page.ValuePtr, dst [][]byte) (hit bool, err error) {
	if f == nil || f.closed.Load() {
		return false, nil
	}
	cache := f.groupedFrameCache.Load()
	return cache.readBatchAppend(start, verifyCRC, expectedK, expectedOffsets, expectedRawLen, ptrs, dst, f)
}

func (f *File) groupedFrameCacheStore(start int64, verifyCRC bool, k int, offsets [MaxFrameK + 1]uint32, raw []byte, pooled bool) bool {
	return f.groupedFrameCacheStoreWithRecordLen(start, verifyCRC, 0, k, offsets, raw, pooled)
}

func (f *File) groupedFrameCacheStoreWithRecordLen(start int64, verifyCRC bool, expectedRecordLen uint32, k int, offsets [MaxFrameK + 1]uint32, raw []byte, pooled bool) bool {
	if f == nil || f.closed.Load() || f.IsZombie.Load() {
		return false
	}
	cache := f.ensureGroupedFrameCache()
	stored := cache.storeWithRecordLen(start, verifyCRC, expectedRecordLen, k, offsets, raw, pooled)
	if stored && (f.closed.Load() || f.IsZombie.Load() || f.groupedFrameCache.Load() != cache) {
		// A rare configuration reset/close/zombie raced with admission. The cache took
		// ownership of raw; clear the now-unpublished/closed cache so pooled buffers
		// and budget reservations are released instead of leaking. Keep returning
		// true so callers do not release an already-owned pooled raw buffer again.
		cache.clear()
	}
	return stored
}

func (f *File) groupedFrameCacheStoreCOWVerified(start int64, shape COWRecordShape, offsets [MaxFrameK + 1]uint32, raw []byte, pooled bool) bool {
	if f == nil || f.closed.Load() || f.IsZombie.Load() {
		return false
	}
	cache := f.ensureGroupedFrameCache()
	stored := cache.storeCOWVerified(start, shape, offsets, raw, pooled)
	if stored && (f.closed.Load() || f.IsZombie.Load() || f.groupedFrameCache.Load() != cache) {
		cache.clear()
	}
	return stored
}

// BorrowVerifiedCOWGroupedValueCached invokes fn with a pin-scoped borrowed
// slice of a verified COW grouped value from this pinned segment's decoded
// grouped-frame cache when its COW certificate satisfies ptr, limits
// (including dictionary credit dominance), and checkShape.
//
// The cache slot's read lock is released before fn is invoked, while an atomic
// buffer pin defers releaseRaw until fn returns. Template-encoded payloads,
// compact-leaf payloads, misses, and policy mismatches return handled=false,
// err=nil so the caller falls back to the canonical decode+copy path.
func (f *File) BorrowVerifiedCOWGroupedValueCached(
	ptr page.ValuePtr,
	limits COWReadLimits,
	checkShape func(COWRecordShape) bool,
	fn func([]byte) error,
) (handled bool, err error) {
	if f == nil || fn == nil || f.ID != ptr.FileID || !page.ValuePtrIsGrouped(ptr) || f.closed.Load() {
		return false, nil
	}
	cache := f.groupedFrameCache.Load()
	if cache == nil {
		return false, nil
	}
	if err := f.cowCheckReadSource(ptr, limits, false); err != nil {
		return false, nil
	}
	return cache.readCOWVerifiedBorrowed(ptr, limits, checkShape, fn)
}

func (f *File) groupedFrameCacheStats() (hits, misses uint64, entries, capacity int) {
	stats := f.groupedFrameCacheDetailedStats()
	return stats.Hits, stats.Misses, stats.Entries, stats.Capacity
}

func (f *File) groupedFrameCacheDetailedStats() GroupedFrameCacheStats {
	if f == nil {
		return GroupedFrameCacheStats{}
	}
	cache := f.groupedFrameCache.Load()
	if cache == nil {
		return GroupedFrameCacheStats{}
	}
	return cache.stats()
}

func (f *File) groupedFrameCacheAllowsRaw(rawLen int) bool {
	if f == nil || f.closed.Load() || f.IsZombie.Load() {
		return false
	}
	f.groupedMu.Lock()
	entries := f.groupedFrameCacheEntries
	maxRaw := f.groupedFrameCacheMaxRaw
	maxBytes := f.groupedFrameCacheMaxBytes
	f.groupedMu.Unlock()
	if entries <= 0 || rawLen < 0 {
		return false
	}
	if maxRaw > 0 && rawLen > maxRaw {
		return false
	}
	return maxBytes <= 0 || int64(rawLen) <= maxBytes
}

func (f *File) dropReadCaches() {
	if f == nil {
		return
	}
	f.cacheMu.Lock()
	raw, pooled := f.cacheRaw, f.cacheRawPooled
	f.cacheRaw, f.cacheRawPooled = nil, false
	f.cacheK, f.cacheFlags, f.cacheLen = 0, 0, 0
	f.cacheStart.Store(0)
	f.cacheMu.Unlock()
	if pooled {
		putDecodeScratch(raw)
	}
	f.groupedMu.Lock()
	cache := f.groupedFrameCache.Swap(nil)
	f.groupedMu.Unlock()
	if cache != nil {
		cache.clear()
	}
	f.scratchMu.Lock()
	if f.decodeScratch != nil {
		putDecodeScratch(f.decodeScratch)
		f.decodeScratch = nil
	}
	for _, scratch := range f.decodeScratchSpare {
		putDecodeScratch(scratch)
	}
	f.decodeScratchSpare = nil
	f.scratchMu.Unlock()
}

// Close consumes the original physical handles once. Failed mappings and the
// first close result remain on this File; observing Close again never replays
// an already consumed destructor.
func (f *File) Close() error {
	if f == nil {
		return nil
	}
	f.closeMu.Lock()
	defer f.closeMu.Unlock()
	if f.closeAttempted {
		return f.closeErr
	}
	f.closed.Store(true)
	if f.remapRequested.Load() {
		f.closeMu.Unlock()
		f.remapWorkers.Wait()
		f.closeMu.Lock()
		if f.closeAttempted {
			return f.closeErr
		}
	}
	f.closeAttempted = true
	f.dropReadCaches()
	err := errors.Join(f.constructionParentErrors[0], f.constructionParentErrors[1])
	f.remapMu.Lock()
	data, _ := f.mmapData.Load().([]byte)
	f.currentMappingV6 = f.detachMmapOwnerV6Locked(data)
	if f.currentMappingV6.constructor && len(data) != 0 && !f.currentMappingV6.matchesViewV6(data) {
		// Preserve the existing ordinary whole-view cleanup for legacy views;
		// constructor ownership still names the authoritative original extent.
		_ = munmap(data)
	}
	f.mmapData.Store([]byte(nil))
	if closeErr := f.currentMappingV6.closeV6(); closeErr != nil {
		err = errors.Join(err, closeErr)
	} else {
		f.currentMappingV6 = ownedMmapV6{}
	}
	kept := 0
	var remaining uint64
	for i := range f.deadMappings {
		if closeErr := f.deadMappings[i].closeV6(); closeErr != nil {
			err = errors.Join(err, closeErr)
			f.deadMappings[kept] = f.deadMappings[i]
			remaining += uint64(len(f.deadMappings[i].data))
			kept++
		}
	}
	clear(f.deadMappings[kept:])
	f.deadMappings = f.deadMappings[:kept]
	if kept == 0 {
		f.deadMappings = nil
	}
	f.deadMappingsCount.Store(uint64(kept))
	f.deadMappedBytes.Store(remaining)
	f.remapMu.Unlock()
	if f.File != nil {
		err = errors.Join(err, f.File.Close())
	}
	if f.remote != nil && f.remote.closer != nil {
		err = errors.Join(err, f.remote.closer.Close())
	}
	if err != nil {
		f.closeReceipt.file, f.closeReceipt.cause = f, err
		f.closeErr = &f.closeReceipt
		if f.producerMetadata != nil {
			f.producerMetadata.CleanupFailed()
		}
	}
	return f.closeErr
}

func (f *File) Read(ptr page.ValuePtr, verifyCRC bool) ([]byte, error) {
	if f == nil || f.readerAt() == nil {
		return nil, errors.New("valuelog: nil file")
	}
	if err := f.ensureCurrentWritableReadableFor(ptr); err != nil {
		return nil, err
	}
	if val, err, ok := f.readViaMmap(ptr, verifyCRC); ok {
		f.recordMmapReadHit(ptr.Offset)
		if err != nil {
			return nil, err
		}
		val, _, _, err = f.maybeDecodeLeafLogPayloadTo(val, nil)
		if err != nil {
			return nil, err
		}
		return val, nil
	}
	data, _ := f.mmapData.Load().([]byte)
	if data != nil && deadMappingsCapExhausted(f.deadMappingsCount.Load(), len(data)) {
		f.mmapReadMissDeadMappingCap.Add(1)
	}
	if !verifyCRC {
		if val, _, err, ok := f.readGroupedCompressedFromFileTo(ptr, nil); ok {
			if err != nil {
				return nil, err
			}
			val, _, _, err = f.maybeDecodeLeafLogPayloadTo(val, nil)
			if err != nil {
				return nil, err
			}
			return val, nil
		}
	}
	f.mmapReadFallbackReadAt.Add(1)
	return f.readAtWithDict(ptr, verifyCRC)
}

func (f *File) ReadUnsafe(ptr page.ValuePtr, verifyCRC bool) ([]byte, error) {
	if f == nil || f.readerAt() == nil {
		return nil, errors.New("valuelog: nil file")
	}
	if err := f.ensureCurrentWritableReadableFor(ptr); err != nil {
		return nil, err
	}
	if val, err, ok := f.readViaMmapView(ptr, verifyCRC); ok {
		f.recordMmapReadHit(ptr.Offset)
		if err != nil {
			return nil, err
		}
		val, _, _, err = f.maybeDecodeLeafLogPayloadTo(val, nil)
		if err != nil {
			return nil, err
		}
		return val, nil
	}
	if !f.usesPersistentMmap() {
		if f.tryEnableSealedLazyMmap() {
			if val, err, ok := f.readViaMmapView(ptr, verifyCRC); ok {
				f.recordMmapReadHit(ptr.Offset)
				if err != nil {
					return nil, err
				}
				val, _, _, err = f.maybeDecodeLeafLogPayloadTo(val, nil)
				if err != nil {
					return nil, err
				}
				return val, nil
			}
		}
		f.mmapReadFallbackReadAt.Add(1)
		return f.readAtWithDict(ptr, verifyCRC)
	}
	// Avoid per-read Stat/lock churn once we have exhausted the dead-mapping
	// budget: remapToFileSize won't be able to grow the mapping safely again.
	data, _ := f.mmapData.Load().([]byte)
	if !deadMappingsCapExhausted(f.deadMappingsCount.Load(), len(data)) {
		f.remapToFileSize()
		if val, err, ok := f.readViaMmapView(ptr, verifyCRC); ok {
			f.recordMmapReadHit(ptr.Offset)
			if err != nil {
				return nil, err
			}
			val, _, _, err = f.maybeDecodeLeafLogPayloadTo(val, nil)
			if err != nil {
				return nil, err
			}
			return val, nil
		}
	} else {
		f.mmapReadMissDeadMappingCap.Add(1)
	}
	f.mmapReadFallbackReadAt.Add(1)
	return f.readAtWithDict(ptr, verifyCRC)
}

// ReadUnsafeTo is like ReadUnsafe, but it may return a slice backed by dst
// when dst has enough capacity for the decoded value. Callers must keep dst
// alive and avoid reusing it while they use the returned slice when usedDst is true.
func (f *File) ReadUnsafeTo(ptr page.ValuePtr, verifyCRC bool, dst []byte) ([]byte, bool, error) {
	return f.ReadUnsafeToWithWindow(ptr, verifyCRC, dst, nil)
}

// ReadUnsafeToWithWindow behaves like ReadUnsafeTo and optionally uses a
// caller-owned ReadAheadWindow on the unmapped ReadAt fallback path to
// coalesce sequential/reverse scans without enabling writable-file mmap.
func (f *File) ReadUnsafeToWithWindow(ptr page.ValuePtr, verifyCRC bool, dst []byte, win *ReadAheadWindow) ([]byte, bool, error) {
	if f == nil || f.readerAt() == nil {
		return nil, false, errors.New("valuelog: nil file")
	}
	if err := f.ensureCurrentWritableReadableFor(ptr); err != nil {
		return nil, false, err
	}
	if val, usedDst, err, ok := f.readViaMmapViewTo(ptr, verifyCRC, dst); ok {
		f.recordMmapReadHit(ptr.Offset)
		if err != nil {
			return nil, false, err
		}
		val, compactUsedDst, compactDecoded, err := f.maybeDecodeLeafLogPayloadTo(val, dst)
		if err != nil {
			return nil, false, err
		}
		if compactDecoded {
			return val, compactUsedDst, nil
		}
		return val, usedDst, nil
	}
	if !f.usesPersistentMmap() {
		if f.tryEnableSealedLazyMmap() {
			if val, usedDst, err, ok := f.readViaMmapViewTo(ptr, verifyCRC, dst); ok {
				f.recordMmapReadHit(ptr.Offset)
				if err != nil {
					return nil, false, err
				}
				val, compactUsedDst, compactDecoded, err := f.maybeDecodeLeafLogPayloadTo(val, dst)
				if err != nil {
					return nil, false, err
				}
				if compactDecoded {
					return val, compactUsedDst, nil
				}
				return val, usedDst, nil
			}
		}
		if !verifyCRC {
			if val, usedDst, err, ok := f.readGroupedCompressedFromFileTo(ptr, dst); ok {
				if err != nil {
					return nil, false, err
				}
				val, compactUsedDst, compactDecoded, err := f.maybeDecodeLeafLogPayloadTo(val, dst)
				if err != nil {
					return nil, false, err
				}
				if compactDecoded {
					return val, compactUsedDst, nil
				}
				return val, usedDst, nil
			}
		}
		f.mmapReadFallbackReadAt.Add(1)
		return f.readAtWithDictToWithWindow(ptr, verifyCRC, dst, win)
	}
	// Avoid per-read Stat/lock churn once we have exhausted the dead-mapping
	// budget: remapToFileSize won't be able to grow the mapping safely again.
	data, _ := f.mmapData.Load().([]byte)
	if !deadMappingsCapExhausted(f.deadMappingsCount.Load(), len(data)) {
		f.remapToFileSize()
		if val, usedDst, err, ok := f.readViaMmapViewTo(ptr, verifyCRC, dst); ok {
			f.recordMmapReadHit(ptr.Offset)
			if err != nil {
				return nil, false, err
			}
			val, compactUsedDst, compactDecoded, err := f.maybeDecodeLeafLogPayloadTo(val, dst)
			if err != nil {
				return nil, false, err
			}
			if compactDecoded {
				return val, compactUsedDst, nil
			}
			return val, usedDst, nil
		}
	} else {
		f.mmapReadMissDeadMappingCap.Add(1)
	}
	if !verifyCRC {
		if val, usedDst, err, ok := f.readGroupedCompressedFromFileTo(ptr, dst); ok {
			if err != nil {
				return nil, false, err
			}
			val, compactUsedDst, compactDecoded, err := f.maybeDecodeLeafLogPayloadTo(val, dst)
			if err != nil {
				return nil, false, err
			}
			if compactDecoded {
				return val, compactUsedDst, nil
			}
			return val, usedDst, nil
		}
	}
	f.mmapReadFallbackReadAt.Add(1)
	return f.readAtWithDictToWithWindow(ptr, verifyCRC, dst, win)
}

// readGroupedCompressedFromFileTo handles grouped+compressed reads on the
// non-mmap fallback path while reusing File grouped-frame cache entries.
//
// ok=false means the caller should fall back to the generic ReadAtWithDictTo
// decoder path (for non-grouped or uncompressed cases).
func (f *File) readGroupedCompressedFromFileTo(ptr page.ValuePtr, dst []byte) ([]byte, bool, error, bool) {
	return f.readGroupedCompressedFromFileToVerify(ptr, false, dst)
}

func (f *File) readGroupedCompressedFromFileToVerify(ptr page.ValuePtr, verifyCRC bool, dst []byte) (res []byte, usedDst bool, retErr error, ok bool) {
	if f == nil || f.readerAt() == nil {
		return nil, false, errors.New("valuelog: nil file"), true
	}
	if ptr.Offset < 4 || !page.ValuePtrIsGrouped(ptr) {
		return nil, false, nil, false
	}

	start := int64(ptr.Offset - 4)
	subIndex := int(page.ValuePtrSubIndex(ptr))
	if !verifyCRC {
		if out, usedDst, err, hit := f.groupedFrameCacheReadByOffsetTo(start, false, ptr, subIndex, dst); hit {
			return out, usedDst, err, true
		}
	}
	header := getHeaderScratch()
	defer func() {
		putHeaderScratch(header)
		if ok {
			f.mmapReadFallbackReadAt.Add(1)
		}
	}()
	if _, err := f.readAt(header[:], start); err != nil {
		return nil, false, err, true
	}
	if header[4] != Version {
		return nil, false, ErrCorrupt, true
	}
	if header[5]&recordFlagGrouped == 0 {
		return nil, false, nil, false
	}
	valueLen := binary.LittleEndian.Uint32(header[16:20])
	if recordSizeExceedsMax(valueLen) {
		return nil, false, ErrRecordTooLarge, true
	}
	expectedLen := uint32(headerWithoutCRC) + valueLen
	if !page.ValuePtrRecordLengthHintMatches(ptr, expectedLen) {
		return nil, false, ErrCorrupt, true
	}
	if int(valueLen) < FrameHeaderSize {
		return nil, false, ErrCorrupt, true
	}
	var verifiedPayload []byte
	if verifyCRC {
		payloadScratch := getDecodeScratch(int(valueLen))
		verifiedPayload = payloadScratch[:valueLen]
		defer putDecodeScratch(payloadScratch)
		if _, err := f.readAt(verifiedPayload, start+HeaderSize); err != nil {
			return nil, false, err, true
		}
		f.noteRecordCRCCheckAt(uint64(start))
		if crc.ChecksumParts(header[4:], verifiedPayload) != binary.LittleEndian.Uint32(header[:4]) {
			return nil, false, ErrCorrupt, true
		}
	}

	frameOff := start + HeaderSize
	var frameHeader [FrameHeaderSize]byte
	if verifyCRC {
		copy(frameHeader[:], verifiedPayload[:FrameHeaderSize])
	} else {
		if _, err := f.readAt(frameHeader[:], frameOff); err != nil {
			return nil, false, err, true
		}
	}
	if frameHeader[0] != FrameVersion {
		return nil, false, ErrCorrupt, true
	}
	k := int(frameHeader[2])
	if k <= 0 || k > MaxFrameK {
		return nil, false, ErrCorrupt, true
	}
	encoded := frameHeader[1]&frameFlagEncoded != 0
	if !encoded && !verifyCRC {
		return nil, false, nil, false
	}
	if frameHeader[1]&FrameFlagEncrypted != 0 && f.cipher == nil {
		return nil, false, crypto.ErrMissingKeyRing, true
	}

	if subIndex < 0 || subIndex >= k {
		return nil, false, ErrCorrupt, true
	}
	ridBytes := k * 8
	offsetBytes := (k + 1) * 4
	prefixLen := FrameHeaderSize + ridBytes + offsetBytes
	if int(valueLen) < prefixLen {
		return nil, false, ErrCorrupt, true
	}

	off := FrameHeaderSize + ridBytes
	const maxPrefixLen = FrameHeaderSize + (MaxFrameK * 8) + ((MaxFrameK + 1) * 4)
	var prefix [maxPrefixLen]byte
	if verifyCRC {
		copy(prefix[:prefixLen], verifiedPayload[:prefixLen])
	} else {
		if _, err := f.readAt(prefix[:prefixLen], frameOff); err != nil {
			return nil, false, err, true
		}
	}
	for ridOff, i := FrameHeaderSize, 0; i < k; i, ridOff = i+1, ridOff+8 {
		if binary.LittleEndian.Uint64(prefix[ridOff:ridOff+8]) == 0 {
			return nil, false, ErrCorrupt, true
		}
	}

	var offsets [MaxFrameK + 1]uint32
	prev := uint32(0)
	for i := 0; i < k+1; i++ {
		cur := binary.LittleEndian.Uint32(prefix[off : off+4])
		if cur < prev {
			return nil, false, ErrCorrupt, true
		}
		offsets[i] = cur
		prev = cur
		off += 4
	}
	rawLen := offsets[k]
	if limits.MaxRecordSize > 0 && int64(rawLen) > limits.MaxRecordSize {
		return nil, false, ErrRecordTooLarge, true
	}
	valStart := offsets[subIndex]
	valEnd := offsets[subIndex+1]
	if valEnd < valStart || valEnd > rawLen {
		return nil, false, ErrCorrupt, true
	}
	cacheableRaw := encoded && f.groupedFrameCacheAllowsRaw(int(rawLen))
	if encoded {
		if out, usedDst, err, hit := f.groupedFrameCacheReadTo(start, verifyCRC, k, &offsets, rawLen, subIndex, dst); hit {
			return out, usedDst, err, true
		}
	}

	frame := FrameHeader{
		Version:  frameHeader[0],
		Flags:    frameHeader[1],
		K:        uint8(k),
		Reserved: frameHeader[3],
		DictID:   binary.LittleEndian.Uint64(frameHeader[4:12]),
	}

	framePayloadLen := int(valueLen) - prefixLen
	if framePayloadLen < 0 {
		return nil, false, ErrCorrupt, true
	}
	var framePayload []byte
	var payloadScratch []byte
	if verifyCRC {
		framePayload = verifiedPayload[prefixLen:]
	} else {
		payloadScratch = getDecodeScratch(framePayloadLen)
		framePayload = payloadScratch[:framePayloadLen]
		if _, err := f.readAt(framePayload, frameOff+int64(prefixLen)); err != nil {
			putDecodeScratch(payloadScratch)
			return nil, false, err, true
		}
	}

	raw := framePayload
	var decodeScratch []byte
	pooledRaw := false
	var err error
	if encoded {
		decodeScratch = f.takeDecodeScratch(decodeScratchCapForRawLen(rawLen))
		pooledRaw = true
		raw, err = decodeFramePayloadWithCipherTo(frame, framePayload, f.dictLookup, f.cipher, f.ID, uint64(start), rawLen, decodeScratch)
	}
	if payloadScratch != nil {
		putDecodeScratch(payloadScratch)
	}
	if err != nil {
		if pooledRaw {
			f.releaseDecodeScratch(decodeScratch)
		}
		return nil, false, err, true
	}
	if uint32(len(raw)) != rawLen {
		if pooledRaw {
			f.releaseDecodeScratch(raw)
		}
		return nil, false, ErrCorrupt, true
	}
	val := raw[valStart:valEnd]
	if f.templateLookup != nil && templ.IsEncodedPayload(val) {
		encoded := append([]byte(nil), val...)
		cachedRaw := false
		if cacheableRaw {
			cachedRaw = f.groupedFrameCacheStoreWithRecordLen(start, verifyCRC, expectedLen, k, offsets, raw, pooledRaw)
		}
		if pooledRaw && !cachedRaw {
			f.releaseDecodeScratch(raw)
		}
		decoded, err := templ.DecodePayloadAppend(nil, encoded, func(id uint64) (templ.TemplateDef, error) {
			return resolveTemplateDef(id, f.templateLookup, f.templateDefCache)
		}, f.templateDecodeOpts)
		if err != nil {
			return nil, false, err, true
		}
		return decoded, false, nil, true
	}

	if dst != nil && cap(dst) >= len(val) {
		out := dst[:len(val)]
		copy(out, val)
		cachedRaw := false
		if cacheableRaw {
			cachedRaw = f.groupedFrameCacheStoreWithRecordLen(start, verifyCRC, expectedLen, k, offsets, raw, pooledRaw)
		}
		if pooledRaw && !cachedRaw {
			f.releaseDecodeScratch(raw)
		}
		return out, true, nil, true
	}
	out := make([]byte, len(val))
	copy(out, val)
	cachedRaw := false
	if cacheableRaw {
		cachedRaw = f.groupedFrameCacheStoreWithRecordLen(start, verifyCRC, expectedLen, k, offsets, raw, pooledRaw)
	}
	if pooledRaw && !cachedRaw {
		f.releaseDecodeScratch(raw)
	}
	return out, false, nil, true
}

func (f *File) ReadAppend(ptr page.ValuePtr, verifyCRC bool, dst []byte) ([]byte, error) {
	if f == nil || f.readerAt() == nil {
		return nil, errors.New("valuelog: nil file")
	}
	if err := f.ensureCurrentWritableReadableFor(ptr); err != nil {
		return nil, err
	}
	if val, err, ok := f.readViaMmapAppend(ptr, verifyCRC, dst); ok {
		f.recordMmapReadHit(ptr.Offset)
		return val, err
	}
	if !f.usesPersistentMmap() && f.tryEnableSealedLazyMmap() {
		if val, err, ok := f.readViaMmapAppend(ptr, verifyCRC, dst); ok {
			f.recordMmapReadHit(ptr.Offset)
			return val, err
		}
	}
	if verifyCRC {
		if val, usedDst, err, ok := f.readGroupedCompressedFromFileToVerify(ptr, true, dst[len(dst):cap(dst)]); ok {
			if err != nil {
				return nil, err
			}
			if !usedDst {
				noteGrowReadAppendCompressedFallback(len(val))
				noteGrowReadAppendCompressedFallbackDst(dst, len(val))
				if len(dst) == 0 {
					out, _, _, err := f.maybeDecodeLeafLogPayloadTo(val, nil)
					return out, err
				}
			}
			return f.appendMaybeDecodeLeafLogPayload(dst, val)
		}
	}
	// Fast path (bench/unsafe reads): grouped + no CRC.
	if !verifyCRC && page.ValuePtrIsGrouped(ptr) && ptr.Offset >= 4 {
		start := int64(ptr.Offset - 4)
		subIndex := int(page.ValuePtrSubIndex(ptr))
		if val, usedDst, err, hit := f.groupedFrameCacheReadByOffsetTo(start, false, ptr, subIndex, dst[len(dst):cap(dst)]); hit {
			if err != nil {
				return nil, err
			}
			if !usedDst {
				noteGrowReadAppendCompressedFallback(len(val))
				noteGrowReadAppendCompressedFallbackDst(dst, len(val))
				if len(dst) == 0 {
					out, _, _, err := f.maybeDecodeLeafLogPayloadTo(val, nil)
					return out, err
				}
			}
			return f.appendMaybeDecodeLeafLogPayload(dst, val)
		}

		// Read header to discover the frame length/flags.
		var header [HeaderSize]byte
		if _, err := f.readAt(header[:], start); err != nil {
			return nil, err
		}
		if header[4] != Version {
			return nil, ErrCorrupt
		}
		if header[5]&recordFlagGrouped == 0 {
			return nil, ErrCorrupt
		}
		valueLen := binary.LittleEndian.Uint32(header[16:20])
		if recordSizeExceedsMax(valueLen) {
			return nil, ErrRecordTooLarge
		}

		frameOff := start + HeaderSize

		// Cache hit?
		if f.cacheStart.Load() == start {
			f.cacheMu.RLock()
			hit := f.cacheStart.Load() == start && f.cacheK > 0 && f.cacheLen > 0 && subIndex < f.cacheK && f.cacheFlags&frameFlagEncoded == 0
			if hit {
				prefixLen := f.cacheLen
				valStart := f.cacheOffs[subIndex]
				valEnd := f.cacheOffs[subIndex+1]
				rawLen := f.cacheOffs[f.cacheK]
				f.cacheMu.RUnlock()

				if valEnd < valStart || valEnd > rawLen {
					return nil, ErrCorrupt
				}
				if prefixLen+int(rawLen) != int(valueLen) {
					return nil, ErrCorrupt
				}

				f.mmapReadFallbackReadAt.Add(1)
				return f.appendPayloadFromFile(dst, frameOff+int64(prefixLen)+int64(valStart), int(valEnd-valStart))
			}
			f.cacheMu.RUnlock()
		}

		// Cache miss: read frame header to get k/flags, then read full prefix.
		var frameHeader [FrameHeaderSize]byte
		if _, err := f.readAt(frameHeader[:], frameOff); err != nil {
			return nil, err
		}
		if frameHeader[0] != FrameVersion {
			return nil, ErrCorrupt
		}
		k := int(frameHeader[2])
		if k <= 0 || k > MaxFrameK {
			return nil, ErrCorrupt
		}
		fFlags := frameHeader[1]
		if fFlags&frameFlagEncoded != 0 {
			if val, usedDst, err, ok := f.readGroupedCompressedFromFileToVerify(ptr, false, dst[len(dst):cap(dst)]); ok {
				if err != nil {
					return nil, err
				}
				if !usedDst {
					noteGrowReadAppendCompressedFallback(len(val))
					noteGrowReadAppendCompressedFallbackDst(dst, len(val))
					if len(dst) == 0 {
						out, _, _, err := f.maybeDecodeLeafLogPayloadTo(val, nil)
						return out, err
					}
				}
				return f.appendMaybeDecodeLeafLogPayload(dst, val)
			}
			f.mmapReadFallbackReadAt.Add(1)
			return f.appendDecodedRecordTo(ptr, verifyCRC, dst)
		}
		f.mmapReadFallbackReadAt.Add(1)
		ridBytes := k * 8
		offsetBytes := (k + 1) * 4
		prefixLen := FrameHeaderSize + ridBytes + offsetBytes
		if int(valueLen) < prefixLen {
			return nil, ErrCorrupt
		}

		const maxPrefixLen = FrameHeaderSize + (MaxFrameK * 8) + ((MaxFrameK + 1) * 4)
		var prefix [maxPrefixLen]byte
		if _, err := f.readAt(prefix[:prefixLen], frameOff); err != nil {
			return nil, err
		}
		if subIndex < 0 || subIndex >= k {
			return nil, ErrCorrupt
		}

		off := FrameHeaderSize + ridBytes
		var offsets [MaxFrameK + 1]uint32
		prev := uint32(0)
		for i := 0; i < k+1; i++ {
			cur := binary.LittleEndian.Uint32(prefix[off : off+4])
			if cur < prev {
				return nil, ErrCorrupt
			}
			offsets[i] = cur
			prev = cur
			off += 4
		}

		rawLen := offsets[k]
		if limits.MaxRecordSize > 0 && int64(rawLen) > limits.MaxRecordSize {
			return nil, ErrRecordTooLarge
		}
		if prefixLen+int(rawLen) != int(valueLen) {
			return nil, ErrCorrupt
		}
		valStart := offsets[subIndex]
		valEnd := offsets[subIndex+1]
		if valEnd < valStart || valEnd > rawLen {
			return nil, ErrCorrupt
		}

		// Publish prefix cache for future reads from this same grouped record.
		f.cacheMu.Lock()
		f.cacheK = k
		f.cacheFlags = fFlags
		f.cacheLen = prefixLen
		f.cacheOffs = offsets
		f.cacheStart.Store(start)
		f.cacheMu.Unlock()

		return f.appendPayloadFromFile(dst, frameOff+int64(prefixLen)+int64(valStart), int(valEnd-valStart))
	}

	// Slow path: use existing decoder and append.
	f.mmapReadFallbackReadAt.Add(1)
	return f.appendDecodedRecordTo(ptr, verifyCRC, dst)
}

func (f *File) readAtWithDict(ptr page.ValuePtr, verifyCRC bool) ([]byte, error) {
	if verifyCRC {
		f.noteRecordCRCCheckAt(ptr.Offset)
	}
	return readAtWithDictCipher(f.readerAt(), ptr, verifyCRC, f.dictLookup, f.templateLookup, f.templateDefCache, f.templateDecodeOpts, f.cipher)
}

func (f *File) readAtWithDictTo(ptr page.ValuePtr, verifyCRC bool, dst []byte) ([]byte, bool, error) {
	return f.readAtWithDictToWithWindow(ptr, verifyCRC, dst, nil)
}

func (f *File) readAtWithDictToWithWindow(ptr page.ValuePtr, verifyCRC bool, dst []byte, win *ReadAheadWindow) ([]byte, bool, error) {
	if verifyCRC {
		f.noteRecordCRCCheckAt(ptr.Offset)
	}
	ra := f.readerAt()
	if win != nil {
		ra = win.bind(ptr.FileID, ra)
	}
	return readAtWithDictCipherToScratch(ra, ptr, verifyCRC, f.dictLookup, f.templateLookup, f.templateDefCache, f.templateDecodeOpts, f.cipher, dst, f.takeDecodeScratch, f.releaseDecodeScratch)
}

func (f *File) appendDecodedRecordTo(ptr page.ValuePtr, verifyCRC bool, dst []byte) ([]byte, error) {
	if f == nil || f.readerAt() == nil {
		return nil, errors.New("valuelog: nil file")
	}
	oldLen := len(dst)
	var tail []byte
	if oldLen <= cap(dst) {
		tail = dst[oldLen:cap(dst)]
	}
	val, usedDst, err := f.readAtWithDictTo(ptr, verifyCRC, tail[:0])
	if err != nil {
		return nil, err
	}
	if usedDst {
		return dst[:oldLen+len(val)], nil
	}
	noteGrowReadAppendCompressedFallback(len(val))
	noteGrowReadAppendCompressedFallbackDst(dst, len(val))
	// When the caller started with an empty destination, ReadAtWithDictTo has
	// already produced the decoded value as a standalone slice. Returning it
	// directly avoids a second allocation+copy in the compressed fallback path.
	if oldLen == 0 {
		return val, nil
	}
	dst = grow(dst, len(val))
	copy(dst[oldLen:], val)
	return dst, nil
}

func (f *File) ReadUnsafeAppend(ptr page.ValuePtr, verifyCRC bool, dst []byte) ([]byte, error) {
	return f.ReadAppend(ptr, verifyCRC, dst)
}

// ReadRIDUnverified reads only the record id metadata for a same-process
// command-WAL reference. It intentionally skips payload verification.
func (f *File) ReadRIDUnverified(ptr page.ValuePtr) (uint64, error) {
	if f == nil || f.readerAt() == nil {
		return 0, errors.New("valuelog: nil file")
	}
	if err := f.ensureCurrentWritableReadableFor(ptr); err != nil {
		return 0, err
	}
	return ReadRIDAtUnverified(f.readerAt(), f.ID, ptr)
}

func (f *File) appendPayloadFromFile(dst []byte, off int64, payloadLen int) ([]byte, error) {
	oldLen := len(dst)
	noteGrowReadAppendPayload(payloadLen)
	dst = grow(dst, payloadLen)
	payload := dst[oldLen : oldLen+payloadLen]
	if _, err := f.readAt(payload, off); err != nil {
		return nil, err
	}
	if f.templateLookup == nil || !templ.IsEncodedPayload(payload) {
		return f.appendMaybeDecodeLeafLogPayload(dst[:oldLen], payload)
	}
	encoded := append([]byte(nil), payload...)
	decoded, err := appendDecodedTemplatePayload(dst[:oldLen], encoded, f.templateLookup, f.templateDefCache, f.templateDecodeOpts)
	if err != nil {
		return nil, err
	}
	return f.appendMaybeDecodeLeafLogPayload(decoded[:oldLen], decoded[oldLen:])
}

// Set is an immutable snapshot of value-log files for snapshot isolation.
type Set struct {
	releaseMu           sync.Mutex
	retentionShape      SetRetentionSizes
	retentionKnown      bool
	Files               map[uint32]*File
	RefCount            atomic.Int64
	disableReadChecksum bool
}

// SetRetentionSizes is frozen by the Set constructor while it already visits
// the selected files. The map hint may exceed FileCount when zombies are skipped.
// It describes retained metadata, excluding OS mappings and existing backend
// decode/cache buffers governed by their own owner budgets.
type SetRetentionSizes struct {
	MapHint, FileCount                              int
	Wrapper, MapEnvelope, FileWrapper, PathEnvelope uint64
}

// RetentionSizes performs no file enumeration. Manually constructed Sets have
// no reliable capacity provenance and cannot supply bounded-capture admission.
func (s *Set) RetentionSizes() (SetRetentionSizes, bool) {
	if s == nil {
		return SetRetentionSizes{}, true
	}
	return s.retentionShape, s.retentionKnown
}

func setRetentionSizes(hint int) SetRetentionSizes {
	shape := SetRetentionSizes{MapHint: hint, Wrapper: uint64(unsafe.Sizeof(Set{})), FileWrapper: uint64(unsafe.Sizeof(File{}))}
	// Go 1.26 Swiss maps use eight-slot groups. A uint32/*File slot is at
	// most two machine words, plus one control byte. Even doubling group and
	// directory capacity, allocator rounding and map/table headers fit within
	// 512 bytes per requested slot plus 512 bytes of fixed overhead. This is an
	// intentionally conservative aggregate envelope, not a map sizeof claim.
	shape.MapEnvelope = 512 * (uint64(hint) + 1)

	return shape
}

func (shape *SetRetentionSizes) addFile(f *File) {
	shape.FileCount++
	// The constructor-created path/namespace string capacities use a conservative
	// two-times-length plus 64 bytes each rounding/header envelope. Reserve
	// future retirement metadata before snapshot/batch owner publication, even
	// when no retirement pool exists yet. Sharing can only reduce this charge.
	shape.PathEnvelope += 2*uint64(len(f.Path)+len(f.stableNamespace)) + 128 + retirementParentRetentionEnvelope
}

func (s *Set) ReadChecksumEnabled() bool {
	if s == nil {
		return true
	}
	return !s.disableReadChecksum
}

func (s *Set) Read(ptr page.ValuePtr) ([]byte, error) {
	f, ok := s.Files[ptr.FileID]
	if !ok {
		return nil, &fileNotFoundError{id: ptr.FileID, inSnapshot: true}
	}
	return f.Read(ptr, !s.disableReadChecksum)
}

func (s *Set) ReadUnsafe(ptr page.ValuePtr) ([]byte, error) {
	f, ok := s.Files[ptr.FileID]
	if !ok {
		return nil, &fileNotFoundError{id: ptr.FileID, inSnapshot: true}
	}
	return f.ReadUnsafe(ptr, !s.disableReadChecksum)
}

func (s *Set) ReadUnsafeTo(ptr page.ValuePtr, dst []byte) ([]byte, bool, error) {
	f, ok := s.Files[ptr.FileID]
	if !ok {
		return nil, false, &fileNotFoundError{id: ptr.FileID, inSnapshot: true}
	}
	return f.ReadUnsafeTo(ptr, !s.disableReadChecksum, dst)
}

func (s *Set) ReadUnsafeToWithWindow(ptr page.ValuePtr, dst []byte, win *ReadAheadWindow) ([]byte, bool, error) {
	f, ok := s.Files[ptr.FileID]
	if !ok {
		return nil, false, &fileNotFoundError{id: ptr.FileID, inSnapshot: true}
	}
	return f.ReadUnsafeToWithWindow(ptr, !s.disableReadChecksum, dst, win)
}

func (s *Set) ReadAppend(ptr page.ValuePtr, dst []byte) ([]byte, error) {
	f, ok := s.Files[ptr.FileID]
	if !ok {
		return nil, &fileNotFoundError{id: ptr.FileID, inSnapshot: true}
	}
	return f.ReadAppend(ptr, !s.disableReadChecksum, dst)
}

func (s *Set) ReadUnsafeAppend(ptr page.ValuePtr, dst []byte) ([]byte, error) {
	f, ok := s.Files[ptr.FileID]
	if !ok {
		return nil, &fileNotFoundError{id: ptr.FileID, inSnapshot: true}
	}
	return f.ReadUnsafeAppend(ptr, !s.disableReadChecksum, dst)
}

// ReadUnsafeAppendBatch resolves pointers in order, reusing file lookups for
// contiguous same-file runs to reduce scan-path overhead.
func (s *Set) ReadUnsafeAppendBatch(ptrs []page.ValuePtr, dst [][]byte) ([][]byte, error) {
	if len(ptrs) == 0 {
		return dst[:0], nil
	}
	if cap(dst) < len(ptrs) {
		dst = make([][]byte, len(ptrs))
	} else {
		dst = dst[:len(ptrs)]
	}
	var (
		fileID    uint32
		f         *File
		verifyCRC = !s.disableReadChecksum
	)
	for i := 0; i < len(ptrs); {
		ptr := ptrs[i]
		if i == 0 || ptr.FileID != fileID {
			next, ok := s.Files[ptr.FileID]
			if !ok {
				return nil, &fileNotFoundError{id: ptr.FileID, inSnapshot: true}
			}
			fileID = ptr.FileID
			f = next
		}
		runEnd := groupedRecordBatchRun(ptrs, i)
		if runEnd-i > 1 {
			ok, err := f.readUnsafeAppendGroupedRecordBatch(ptrs[i:runEnd], verifyCRC, dst[i:runEnd])
			if err != nil {
				return nil, err
			}
			if ok {
				i = runEnd
				continue
			}
		}
		var err error
		dst[i], err = f.ReadUnsafeAppend(ptr, verifyCRC, dst[i][:0])
		if err != nil {
			return nil, err
		}
		i++
	}
	return dst, nil
}

type Manager struct {
	dir           string
	extraScanDirs []string

	mu    sync.RWMutex
	files map[uint32]*File
	// retryWaitHook is an internal deterministic lifecycle-test barrier.
	retryWaitHook func()
	// Test-only cold admission barrier; set before operations and never changed
	// while an admission is active. It runs outside mu and cleanup locks.
	directDeleteAdmissionHook func()
	// Retry and synchronous deletion admission share mu and this join with Close.
	// Channels are lazy so
	// ordinary reads and writes acquire no extra allocation or routing cost.
	retryStop        chan struct{}
	retryWorkers     sync.WaitGroup
	closing          bool
	closingAtomic    atomic.Bool
	closeDone        chan struct{}
	closeErr         error
	closeRunning     bool
	closeReceipt     ManagerCleanupFailure
	failedFiles      *File
	producerMetadata *retainedalloc.Owner
	producerCharge   uint64
	_                [64]byte
	wrapperBorrows   atomic.Int64 // original Snapshot containing aliases
	_                [56]byte
	fileAliases      atomic.Int64 // original File.manager containing aliases
	// currentWritableByLane tracks segments that may still grow and therefore are
	// allowed to remap aggressively for zero-copy unsafe views. Most lanes have a
	// single current writer keyed by lane id; lanes listed in
	// multiCurrentWritableLanes are keyed by file id so independent physical
	// writers that share an encoded lane can remain current simultaneously.
	currentWritableByLane     map[uint32]uint32
	multiCurrentWritableLanes map[uint32]bool
	hiddenUnpublished         map[uint32]int

	refreshScans atomic.Uint64

	disableReadChecksum              bool
	dictLookup                       DictLookup
	cipher                           *crypto.FrameCipher
	templateLookup                   TemplateLookup
	templateDecodeOpts               templ.DecodeOptions
	templateDefCache                 *templateDefCache
	groupedFrameCacheEntries         int
	groupedFrameCacheMaxRaw          int
	groupedFrameCacheMaxBytes        int64
	groupedFrameCacheBudget          *groupedFrameCacheBudget
	groupedFrameEvictCursor          atomic.Uint64
	groupedFramePeersMu              sync.RWMutex
	groupedFramePeers                []*Manager
	groupedFrameBudgetOwner          *Manager
	currentWritableMmap              atomic.Bool
	currentWritableLeafReserveBytes  atomic.Int64
	currentWritableValueReserveBytes atomic.Int64
	skipCurrentLeafMmapCache         atomic.Bool
	currentWritableReadBarrier       atomic.Value
	stableResourcePins               *rootpublication.IdentityPinRegistry
	retiredCount                     int                   // tracked zombies; protected by mu
	retirementParents                *retirementParentPool // lazy cold ownership, protected by mu
	recoveredStableDeleteDirs        map[string]bool
	stableDeleteRecoveryEnabled      bool
	deferredDeletionSync             func(dir string, resource durabilitycut.Resource) error
	onSegmentRetiredMu               sync.Mutex
	onSegmentRetired                 func(fileID uint32)
	onRetiredBorrowReleased          func(fileID uint32)
}

// PreparedReadProfile reports the configuration that bounds value-log reads
// made while planning and publishing a prepared ordered-root mutation. It is
// allocation-free; callers must account for both encoded and decoded record
// scratch before entering a read path.
type PreparedReadProfile struct {
	RegisteredFiles              uint64
	MaxRecordBytes               int64
	HasDictionaryLookup          bool
	HasTemplateLookup            bool
	TemplateMaxDecodedBytes      int
	TemplateDefinitionCacheSize  int
	GroupedFrameCacheEntries     int
	GroupedFrameCacheMaxRawBytes int
	GroupedFrameCacheMaxBytes    int64
}

// PreparedRecordDictionaryID inspects the record prefix needed to decide
// whether reading ptr could invoke the configured dictionary callback. It does
// not read or allocate the record payload. Prepared publishers use this before
// every leaf-log read so an installed-but-unused callback is admissible while a
// dictionary-compressed source record is rejected before lookup or codec-cache
// allocation.
func (m *Manager) PreparedRecordDictionaryID(ptr page.ValuePtr) (uint64, error) {
	if m == nil {
		return 0, errors.New("valuelog: nil manager")
	}
	f, err := m.borrowFileFor(ptr.FileID)
	if err != nil {
		return 0, err
	}
	defer m.releaseFileBorrow(f)
	return f.preparedRecordDictionaryID(ptr)
}

// PreparedRecordDictionaryID reads only the fixed record/frame header prefix
// and returns the dictionary ID (0 when non-dictionary-encoded).
func (f *File) PreparedRecordDictionaryID(ptr page.ValuePtr) (uint64, error) {
	return f.preparedRecordDictionaryID(ptr)
}

func (f *File) preparedRecordDictionaryID(ptr page.ValuePtr) (uint64, error) {
	if f == nil || f.readerAt() == nil || ptr.Offset < valueLogRecordCRCPrefixBytes {
		return 0, ErrCorrupt
	}
	if err := f.ensureCurrentWritableReadableFor(ptr); err != nil {
		return 0, err
	}
	start := int64(ptr.Offset - valueLogRecordCRCPrefixBytes)
	var header [HeaderSize]byte
	if _, err := f.readAt(header[:], start); err != nil {
		return 0, err
	}
	if header[4] != Version {
		return 0, ErrCorrupt
	}
	valueLen := binary.LittleEndian.Uint32(header[16:20])
	if recordSizeExceedsMax(valueLen) {
		return 0, ErrRecordTooLarge
	}
	if !page.ValuePtrRecordLengthHintMatches(ptr, uint32(headerWithoutCRC)+valueLen) {
		return 0, ErrCorrupt
	}
	if header[5]&recordFlagGrouped == 0 {
		if page.ValuePtrIsGrouped(ptr) {
			return 0, ErrCorrupt
		}
		return 0, nil
	}
	if !page.ValuePtrIsGrouped(ptr) || valueLen < FrameHeaderSize {
		return 0, ErrCorrupt
	}
	var frame [FrameHeaderSize]byte
	if _, err := f.readAt(frame[:], start+HeaderSize); err != nil {
		return 0, err
	}
	if frame[0] != FrameVersion || frame[2] == 0 || frame[2] > MaxFrameK {
		return 0, ErrCorrupt
	}
	if frame[1]&FrameFlagCompressed == 0 {
		return 0, nil
	}
	return binary.LittleEndian.Uint64(frame[4:12]), nil
}

func (m *Manager) PreparedReadProfile() PreparedReadProfile {
	var profile PreparedReadProfile
	if m == nil {
		return profile
	}
	m.mu.RLock()
	profile.RegisteredFiles = uint64(len(m.files))
	profile.HasDictionaryLookup = m.dictLookup != nil
	profile.HasTemplateLookup = m.templateLookup != nil
	profile.TemplateMaxDecodedBytes = m.templateDecodeOpts.MaxDecodedBytes
	profile.TemplateDefinitionCacheSize = m.templateDecodeOpts.DefCacheSize
	profile.GroupedFrameCacheEntries = m.groupedFrameCacheEntries
	profile.GroupedFrameCacheMaxRawBytes = m.groupedFrameCacheMaxRaw
	profile.GroupedFrameCacheMaxBytes = m.groupedFrameCacheMaxBytes
	m.mu.RUnlock()
	// MaxRecordSize is a process configuration variable rather than Manager
	// state. Production sets it before opening DBs; concurrent mutation is not
	// supported by the record readers themselves.
	profile.MaxRecordBytes = limits.MaxRecordSize
	return profile
}

func NewManager(dir string) (*Manager, error) {
	return NewManagerWithStableResourcePinRegistry(dir, nil)
}

// NewEmptyManager creates a Manager scoped to dir without scanning existing
// segment files on disk. Callers register only the exact segments they own via
// RegisterSegment.
func NewEmptyManager(dir string) (*Manager, error) {
	return newManagerWithStableResourcePinRegistry(dir, nil, false, false)
}

// NewManagerWithStableResourcePinRegistry installs the DB-scoped physical
// identity gate before the initial directory scan, so every tracked handle is
// observed from the moment it becomes deletable.
func NewManagerWithStableResourcePinRegistry(dir string, registry *rootpublication.IdentityPinRegistry) (*Manager, error) {
	return newManagerWithStableResourcePinRegistry(dir, registry, true, true)
}

// NewManagerForBoundedRecoveryWithStableResourcePinRegistry installs the
// identity gate and reconciles stable-delete intents without enumerating value
// log segments. Recovery callers must RegisterSegment every exact path named by
// their bounded durable inventory before taking a CurrentSetNoRefresh snapshot.
func NewManagerForBoundedRecoveryWithStableResourcePinRegistry(dir string, registry *rootpublication.IdentityPinRegistry) (*Manager, error) {
	return newManagerWithStableResourcePinRegistry(dir, registry, true, false)
}

// NewReadOnlyManagerWithStableResourcePinRegistry opens segment handles
// without reconciling interrupted stable deletions. Pending quarantine intents
// fail with ErrStableDeleteRecoveryRequired and are left untouched.
func NewReadOnlyManagerWithStableResourcePinRegistry(dir string, registry *rootpublication.IdentityPinRegistry) (*Manager, error) {
	return newManagerWithStableResourcePinRegistry(dir, registry, false, true)
}

// NewReadOnlyManagerForBoundedRecoveryWithStableResourcePinRegistry is the
// read-only counterpart of NewManagerForBoundedRecoveryWithStableResourcePinRegistry.
// It rejects pending stable-delete intents but does not enumerate segments.
func NewReadOnlyManagerForBoundedRecoveryWithStableResourcePinRegistry(dir string, registry *rootpublication.IdentityPinRegistry) (*Manager, error) {
	return newManagerWithStableResourcePinRegistry(dir, registry, false, false)
}

func newManagerWithStableResourcePinRegistry(dir string, registry *rootpublication.IdentityPinRegistry, recoverStableDeletes, refresh bool) (*Manager, error) {
	metadata := registry.MetadataOwner()
	charge := uint64(0)
	if metadata != nil {
		charge = retainedalloc.AllocationCharge(uint64(unsafe.Sizeof(Manager{})))
		if err := metadata.AddPending(charge); err != nil {
			return nil, err
		}
	}
	m := &Manager{producerMetadata: metadata, producerCharge: charge,
		dir:                         dir,
		files:                       make(map[uint32]*File),
		currentWritableByLane:       make(map[uint32]uint32),
		groupedFrameCacheEntries:    defaultGroupedFrameCacheEntries,
		groupedFrameCacheMaxRaw:     defaultGroupedFrameCacheMaxRawBytes,
		groupedFrameCacheMaxBytes:   defaultGroupedFrameCacheMaxBytes,
		stableResourcePins:          registry,
		recoveredStableDeleteDirs:   make(map[string]bool),
		stableDeleteRecoveryEnabled: recoverStableDeletes,
	}
	m.groupedFrameCacheBudget = newGroupedFrameCacheBudgetWithEvict(defaultGroupedFrameCacheMaxBytes, m.evictGroupedFrameCacheBytes)
	var err error
	if refresh {
		err = m.Refresh()
	} else {
		err = m.prepareScanDir(dir)
	}
	if err != nil {
		return nil, errors.Join(err, m.Close())
	}
	return m, nil
}

func (m *Manager) SetDisableReadChecksum(disable bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.disableReadChecksum = disable
}

// SetDeferredDeletionSync installs the durability boundary used when a zombie
// segment can only be unlinked after its final snapshot or identity pin is
// released. Immediate maintenance removals remain owned by their caller so a
// caller can batch one directory sync across multiple unlinks.
func (m *Manager) SetDeferredDeletionSync(sync func(dir string, resource durabilitycut.Resource) error) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.deferredDeletionSync = sync
	m.mu.Unlock()
}

func (m *Manager) syncDeferredDeletion(path string) error {
	if m == nil {
		return nil
	}
	m.mu.RLock()
	sync := m.deferredDeletionSync
	m.mu.RUnlock()
	if sync == nil {
		return nil
	}
	return sync(filepath.Dir(path), segmentNamespaceResource(path))
}

// SetCurrentWritableMmapEnabled enables persistent read-only mmap views for
// current writable value-log segments owned by this manager.
func (m *Manager) SetCurrentWritableMmapEnabled(enabled bool) {
	if m == nil {
		return
	}
	m.currentWritableMmap.Store(enabled)
}

// NoteFlushedFileSize records the monotonic kernel-written byte frontier for
// fileID so active-segment mmap readers can verify end <= verifiedFileSize in
// a single atomic load without calling Stat().
func (m *Manager) NoteFlushedFileSize(fileID uint32, size int64) {
	if m == nil || fileID == 0 || size <= 0 {
		return
	}
	m.mu.RLock()
	f := m.files[fileID]
	m.mu.RUnlock()
	if f != nil {
		f.noteVerifiedFileSize(size)
	}
}

// SetSkipCurrentMappedLeafFrameCache skips decoded frame admission on mapped
// reads of current leaf segments when the caller already caches decoded pages.
func (m *Manager) SetSkipCurrentMappedLeafFrameCache(skip bool) {
	m.skipCurrentLeafMmapCache.Store(skip)
}

// SetMultiCurrentWritableLane allows multiple physical files with the same
// encoded lane id to remain current-writable at the same time. This is used for
// TreeDB leaf-log append lanes, where the reserved lane id identifies the leaf
// log class while file ids still identify independent writer streams.
func (m *Manager) SetMultiCurrentWritableLane(lane uint32, enabled bool) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if !enabled {
		if m.multiCurrentWritableLanes != nil {
			delete(m.multiCurrentWritableLanes, lane)
		}
		return
	}
	if m.multiCurrentWritableLanes == nil {
		m.multiCurrentWritableLanes = make(map[uint32]bool)
	}
	m.multiCurrentWritableLanes[lane] = true
}

// SetCurrentWritableReadBarrier installs an optional callback that is invoked
// before reading a segment still marked currentWritable. Cached mode uses this
// to flush the owning writer so backend-internal tree reads do not observe EOF
// from still-buffered grouped records.
func (m *Manager) SetCurrentWritableReadBarrier(fn func(fileID uint32) error) {
	if fn == nil {
		m.SetCurrentWritableReadBarrierWithSize(nil)
		return
	}
	m.SetCurrentWritableReadBarrierWithSize(func(fileID uint32) (int64, error) {
		return -1, fn(fileID)
	})
}

// SetCurrentWritableReadBarrierWithSize is like SetCurrentWritableReadBarrier,
// but lets the callback return the current on-disk size after its flush barrier.
// A positive size is used as a file-size hint for current-writable mmap reads.
func (m *Manager) SetCurrentWritableReadBarrierWithSize(fn func(fileID uint32) (int64, error)) {
	if m == nil {
		return
	}
	if fn == nil {
		var cleared func(fileID uint32) (int64, error)
		m.currentWritableReadBarrier.Store(cleared)
		return
	}
	m.currentWritableReadBarrier.Store(fn)
	// Installing a new read barrier invalidates any prior verifiedFileSize fast
	// path on currently writable segments so subsequent reads consult the new
	// barrier before trusting cached flush frontiers.
	m.mu.RLock()
	for _, f := range m.files {
		if f != nil && f.currentWritable.Load() {
			f.verifiedFileSize.Store(0)
		}
	}
	m.mu.RUnlock()
}

func (m *Manager) currentWritableBarrier() func(uint32) (int64, error) {
	if m == nil {
		return nil
	}
	if v := m.currentWritableReadBarrier.Load(); v != nil {
		if fn, ok := v.(func(uint32) (int64, error)); ok {
			return fn
		}
	}
	return nil
}

func (f *File) EnsureCurrentWritableReadableFor(ptr page.ValuePtr) error {
	return f.ensureCurrentWritableReadableFor(ptr)
}

func (f *File) ensureCurrentWritableReadable() error {
	return f.ensureCurrentWritableReadableFor(page.ValuePtr{})
}

func (f *File) ensureCurrentWritableReadableFor(ptr page.ValuePtr) error {
	if f == nil || !f.currentWritable.Load() || f.manager == nil {
		return nil
	}
	if currentWritableRecordKnownReadable(f, ptr) {
		return nil
	}
	if barrier := f.manager.currentWritableBarrier(); barrier != nil {
		size, err := barrier(f.ID)
		if err != nil {
			return err
		}
		if size > 0 {
			f.noteVerifiedFileSize(size)
		}
	}
	return nil
}

func currentWritableRecordKnownReadable(f *File, ptr page.ValuePtr) bool {
	// ValuePtr offsets point just after the record CRC prefix. Offsets before
	// that prefix cannot be converted back to a complete record range.
	if f == nil || ptr.Offset < valueLogRecordCRCPrefixBytes {
		return false
	}
	recordLen := page.ValuePtrRecordLength(ptr)
	if recordLen == 0 {
		return false
	}
	end := ptr.Offset + uint64(recordLen)
	// verifiedFileSize is int64-backed, so only use the fast path when the
	// computed exclusive end is representable without overflow or sign loss.
	if end < ptr.Offset || end > uint64(math.MaxInt64) {
		return false
	}
	return f.verifiedFileSize.Load() >= int64(end)
}

func (m *Manager) ReadChecksumEnabled() bool {
	if m == nil {
		return true
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return !m.disableReadChecksum
}

func (m *Manager) SetDictLookup(lookup DictLookup) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.dictLookup = lookup
	for _, f := range m.files {
		f.dictLookup = lookup
	}
}

// SetCipher configures an optional FrameCipher for decrypting encrypted
// value-log frames across all registered and future segment files.
func (m *Manager) SetCipher(c *crypto.FrameCipher) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.cipher = c
	for _, f := range m.files {
		f.cipher = c
		if cache := f.groupedFrameCache.Load(); cache != nil {
			cache.clear()
		}
		f.cacheMu.Lock()
		f.cacheStart.Store(-1)
		f.setCacheRawLocked(nil, false)
		f.cacheMu.Unlock()
	}
}

// Cipher returns the configured FrameCipher, or nil when encryption is disabled.
func (m *Manager) Cipher() *crypto.FrameCipher {
	if m == nil {
		return nil
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.cipher
}

func (m *Manager) SetTemplateLookup(lookup TemplateLookup, opts templ.DecodeOptions) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.templateLookup = lookup
	m.templateDecodeOpts = opts
	m.templateDefCache = newTemplateDefCache(opts.DefCacheSize)
	for _, f := range m.files {
		f.templateLookup = lookup
		f.templateDecodeOpts = opts
		f.templateDefCache = m.templateDefCache
	}
}

// EvictTemplateDefs removes the given template IDs from the manager's decoded
// template definition cache.
func (m *Manager) EvictTemplateDefs(ids []uint64) {
	if m == nil || len(ids) == 0 {
		return
	}
	m.mu.RLock()
	cache := m.templateDefCache
	m.mu.RUnlock()
	if cache != nil {
		cache.Delete(ids)
	}
}

func (m *Manager) SetGroupedFrameCacheEntries(entries int) {
	if entries < 0 {
		entries = 0
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.groupedFrameCacheEntries = entries
	for _, f := range m.files {
		f.setGroupedFrameCacheEntries(entries)
	}
}

func (m *Manager) SetGroupedFrameCacheMaxRawBytes(maxRaw int) {
	if maxRaw < 0 {
		maxRaw = 0
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.groupedFrameCacheMaxRaw = maxRaw
	for _, f := range m.files {
		f.setGroupedFrameCacheMaxRawBytes(maxRaw)
	}
}

// SetGroupedFrameCacheMaxBytes configures the manager-wide decoded grouped-frame
// byte budget. A value <= 0 disables the byte budget while preserving entry and
// per-frame raw-size bounds.
func (m *Manager) SetGroupedFrameCacheMaxBytes(maxBytes int64) {
	if m == nil {
		return
	}
	if maxBytes < 0 {
		maxBytes = 0
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.groupedFrameCacheMaxBytes = maxBytes
	if m.groupedFrameCacheBudget == nil {
		m.groupedFrameCacheBudget = newGroupedFrameCacheBudgetWithEvict(maxBytes, m.evictGroupedFrameCacheBytes)
	} else {
		m.groupedFrameCacheBudget.setLimit(maxBytes)
	}
	for _, f := range m.files {
		f.setGroupedFrameCacheMaxBytes(maxBytes)
	}
}

// ShareGroupedFrameCacheBudget attaches m to primary's grouped-frame cache
// byte budget and mirrors primary's configured entry/raw/byte limits so layered
// managers (such as caching.DB.valueLogReader and backend.DB.valueLogManager)
// share a single combined heap budget instead of duplicating cache retention.
func (m *Manager) ShareGroupedFrameCacheBudget(primary *Manager) {
	if m == nil || primary == nil || m == primary {
		return
	}
	primary.mu.RLock()
	entries := primary.groupedFrameCacheEntries
	maxRaw := primary.groupedFrameCacheMaxRaw
	maxBytes := primary.groupedFrameCacheMaxBytes
	budget := primary.groupedFrameCacheBudget
	primary.mu.RUnlock()

	m.detachSharedGroupedFrameBudget()

	primary.groupedFramePeersMu.Lock()
	alreadyRegistered := false
	for _, peer := range primary.groupedFramePeers {
		if peer == m {
			alreadyRegistered = true
			break
		}
	}
	if !alreadyRegistered {
		primary.groupedFramePeers = append(primary.groupedFramePeers, m)
	}
	primary.groupedFramePeersMu.Unlock()

	m.mu.Lock()
	m.groupedFrameBudgetOwner = primary
	m.groupedFrameCacheEntries = entries
	m.groupedFrameCacheMaxRaw = maxRaw
	m.groupedFrameCacheMaxBytes = maxBytes
	m.groupedFrameCacheBudget = budget
	for _, f := range m.files {
		f.setGroupedFrameCacheBudget(budget)
		f.setGroupedFrameCacheMaxBytes(maxBytes)
		f.setGroupedFrameCacheEntries(entries)
		f.setGroupedFrameCacheMaxRawBytes(maxRaw)
	}
	m.mu.Unlock()
}

func (m *Manager) detachSharedGroupedFrameBudget() {
	if m == nil {
		return
	}
	m.mu.Lock()
	owner := m.groupedFrameBudgetOwner
	m.groupedFrameBudgetOwner = nil
	m.mu.Unlock()
	if owner == nil {
		return
	}
	owner.groupedFramePeersMu.Lock()
	for i, peer := range owner.groupedFramePeers {
		if peer == m {
			last := len(owner.groupedFramePeers) - 1
			owner.groupedFramePeers[i] = owner.groupedFramePeers[last]
			owner.groupedFramePeers[last] = nil
			owner.groupedFramePeers = owner.groupedFramePeers[:last]
			break
		}
	}
	owner.groupedFramePeersMu.Unlock()
}

// ClearGroupedFrameCache drops all decoded grouped-frame cache entries and
// per-file decode scratch buffers across every segment tracked by m.
func (m *Manager) ClearGroupedFrameCache() {
	if m == nil {
		return
	}
	m.mu.RLock()
	files := make([]*File, 0, len(m.files))
	for _, f := range m.files {
		if f != nil {
			files = append(files, f)
		}
	}
	m.mu.RUnlock()
	for _, f := range files {
		f.dropReadCaches()
	}
}

// evictGroupedFrameCacheBytes performs strictly non-blocking eviction across
// peer files and sibling shards when a store needs space under a saturated
// manager-wide byte budget. All locks acquired here use TryRLock/TryLock so it
// can never deadlock with the caller's locked shard, concurrent configuration
// resets, or peer evictions.
func (m *Manager) evictGroupedFrameCacheBytes(_ *groupedFrameCache, need int) bool {
	if m == nil || need <= 0 {
		return false
	}
	freed := m.evictGroupedFrameCacheBytesLocal(need)
	if freed >= need {
		return true
	}
	if m.groupedFramePeersMu.TryRLock() {
		for _, peer := range m.groupedFramePeers {
			if peer == nil || peer.closingAtomic.Load() {
				continue
			}
			freed += peer.evictGroupedFrameCacheBytesLocal(need - freed)
			if freed >= need {
				break
			}
		}
		m.groupedFramePeersMu.RUnlock()
	}
	return freed > 0
}

func (m *Manager) evictGroupedFrameCacheBytesLocal(need int) int {
	if m == nil || need <= 0 {
		return 0
	}
	if !m.mu.TryRLock() {
		return 0
	}
	defer m.mu.RUnlock()
	if m.closing || len(m.files) == 0 {
		return 0
	}
	freed := 0
	cursor := m.groupedFrameEvictCursor.Add(1)
	for _, f := range m.files {
		if f == nil || f.closed.Load() {
			continue
		}
		cache := f.groupedFrameCache.Load()
		if cache == nil || len(cache.shards) == 0 || cache.retained() == 0 {
			continue
		}
		n := len(cache.shards)
		start := int(cursor % uint64(n))
		evicted := 0
		for i := 0; i < n && evicted < 8; i++ {
			idx := (start + i) % n
			if !cache.shards[idx].allocated.Load() || cache.shards[idx].liveCount.Load() <= 0 {
				continue
			}
			if got := cache.tryEvictOldestFromShard(idx); got > 0 {
				evicted++
				freed += got
				if freed >= need {
					return freed
				}
			}
		}
	}
	return freed
}

func (m *Manager) Close() error {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	if m.closeDone != nil {
		done := m.closeDone
		m.mu.Unlock()
		<-done
		m.mu.RLock()
		err := m.closeErr
		m.mu.RUnlock()
		return err
	}
	m.closeDone = make(chan struct{})
	m.closing, m.closeRunning = true, true
	m.closingAtomic.Store(true)
	if m.retryStop != nil {
		close(m.retryStop)
	}
	m.mu.Unlock()
	m.retryWorkers.Wait()
	m.detachSharedGroupedFrameBudget()
	m.mu.Lock()
	var terminal *File
	for _, f := range m.files {
		f.terminalWalk.Store(true)
		f.terminalNext = terminal
		terminal = f
	}
	m.mu.Unlock()
	// Terminal exclusion prevents all new registration/destructive admissions.
	// Original read cuts retain their files until the actual last Set release.
	// No user-held cut is synchronously awaited by DB.Close.
	for terminal != nil {
		f := terminal
		terminal, f.terminalNext = f.terminalNext, nil
		if f.RefCount.Load() == 0 {
			_ = m.finishTerminalFile(f)
		}
		f.terminalWalk.Store(false)
		f.refundProducerMetadata()
	}
	m.mu.Lock()
	m.closeRunning = false
	owner, charge := m.detachTerminalMetadataLocked()
	close(m.closeDone)
	err := m.closeErr
	m.mu.Unlock()
	if owner != nil {
		owner.RemovePending(charge)
	}
	return err
}

func (m *Manager) SegmentPath(id uint32) string {
	if m == nil {
		return segmentPath("", id)
	}
	m.mu.RLock()
	if f := m.files[id]; f != nil && strings.TrimSpace(f.Path) != "" {
		path := f.Path
		m.mu.RUnlock()
		return path
	}
	rootDir := m.dir
	m.mu.RUnlock()
	return segmentPath(rootDir, id)
}

// SegmentPath returns the canonical on-disk path for an encoded value-log file
// ID, such as an ID produced by EncodeFileID.
func SegmentPath(dir string, id uint32) string {
	return segmentPath(dir, id)
}

func segmentPath(dir string, id uint32) string {
	seg := page.ValueLogSegmentID(id)
	lane, seq := DecodeSegmentID(seg)
	name := fmt.Sprintf("value-l%d-%06d.log", lane, seq)
	if dir == "" {
		return name
	}
	return filepath.Join(dir, name)
}

// HasSegment reports whether id is already registered and not marked zombie.
func (m *Manager) HasSegment(id uint32) bool {
	if m == nil {
		return false
	}
	m.mu.RLock()
	f := m.files[id]
	m.mu.RUnlock()
	return f != nil && !f.IsZombie.Load()
}

// HasLiveSegment reports whether id is currently registered as an open,
// non-zombie segment with a non-nil file handle (the exact precondition for
// CurrentSubsetNoRefresh and stable-resource capture to resolve id).
func (m *Manager) HasLiveSegment(id uint32) bool {
	if m == nil {
		return false
	}
	m.mu.RLock()
	f := m.files[id]
	live := !m.closing && f != nil && !f.IsZombie.Load() && !f.closed.Load() && f.readerAt() != nil
	m.mu.RUnlock()
	return live
}

// RefreshScanCount returns the number of directory scans performed by Refresh().
// This is used in tests and profiling to guard against accidental rescan loops.
func (m *Manager) RefreshScanCount() uint64 {
	if m == nil {
		return 0
	}
	return m.refreshScans.Load()
}

// HideUnpublishedSegment marks fileID as an in-flight unpublished segment so
// directory scans in Refresh skip it until it is explicitly registered or
// unlinked. Calls are reference-counted per fileID.
func (m *Manager) HideUnpublishedSegment(fileID uint32) {
	if m == nil || fileID == 0 {
		return
	}
	m.mu.Lock()
	if m.hiddenUnpublished == nil {
		m.hiddenUnpublished = make(map[uint32]int)
	}
	m.hiddenUnpublished[fileID]++
	m.mu.Unlock()
}

// UnhideUnpublishedSegment releases one hidden mark placed by
// HideUnpublishedSegment.
func (m *Manager) UnhideUnpublishedSegment(fileID uint32) {
	if m == nil || fileID == 0 {
		return
	}
	m.mu.Lock()
	if m.hiddenUnpublished != nil {
		if count := m.hiddenUnpublished[fileID]; count <= 1 {
			delete(m.hiddenUnpublished, fileID)
		} else {
			m.hiddenUnpublished[fileID] = count - 1
		}
	}
	m.mu.Unlock()
}

// IsUnpublishedSegment reports whether fileID currently carries an active
// hidden-unpublished mark.
func (m *Manager) IsUnpublishedSegment(fileID uint32) bool {
	if m == nil || fileID == 0 {
		return false
	}
	m.mu.RLock()
	hidden := m.hiddenUnpublished != nil && m.hiddenUnpublished[fileID] > 0
	m.mu.RUnlock()
	return hidden
}

// Refresh scans the directory, registers any new segments, and reconciles
// unpinned non-zombie segment observations whose identities are already retired
// in the shared pin registry.
func (m *Manager) Refresh() error {
	if err := m.refreshDiscover(); err != nil {
		return err
	}
	return m.ReconcileRetiredSegments()
}

// refreshDiscover scans configured segment directories and registers new live
// segments without running unrelated secondary retired-segment reconciliation.
// Lazy read lookup (fileFor) uses this so a conflict on an unrelated retired
// segment cannot block reading a newly discovered live segment.
func (m *Manager) refreshDiscover() error {
	m.refreshScans.Add(1)
	m.mu.RLock()
	if m.closing {
		m.mu.RUnlock()
		return os.ErrClosed
	}
	dirs := make([]string, 0, 1+len(m.extraScanDirs))
	dirs = append(dirs, m.dir)
	if len(m.extraScanDirs) > 0 {
		dirs = append(dirs, m.extraScanDirs...)
	}
	m.mu.RUnlock()
	for _, dir := range dirs {
		if m.stableDeleteRecoveryEnabled {
			if err := m.recoverStableDeleteDirOnce(dir); err != nil {
				return err
			}
		} else if err := requireNoStableDeleteQuarantines(dir); err != nil {
			return err
		}
		segments, err := currentScanSegmentPaths()(dir)
		if err != nil {
			return err
		}
		m.mu.Lock()
		if m.retiredCount != 0 {
			// Retirement owns these paths independently of live discovery,
			// which can omit directories, missing names, or other entry types.
			// Use the cached identity; the retired handle may already be closed.
			for _, existing := range m.files {
				if !existing.IsZombie.Load() || filepath.Clean(filepath.Dir(existing.Path)) != filepath.Clean(dir) {
					continue
				}
				if err := validateRetirementPath(existing, existing.retirementIdentity); err != nil {
					m.mu.Unlock()
					return err
				}
			}
		}
		for _, seg := range segments {
			if m.hiddenUnpublished != nil && m.hiddenUnpublished[seg.id] > 0 {
				continue
			}
			if existing := m.files[seg.id]; existing != nil && existing.IsZombie.Load() && filepath.Clean(existing.Path) == filepath.Clean(seg.path) {
				// Retirement owns this entry until deletion (including any retry)
				// completes. Its handle may already be closed before unlink, so
				// refresh must neither stat it nor resurrect it as a live segment.
				continue
			}
			if err := m.registerSegmentLocked(seg.path, seg.id, true); err != nil {
				cleanupRefused := m.closeErr != nil
				m.mu.Unlock()
				// Error traversal can consult the same original Manager receipt.
				// A physical cleanup refusal is terminal even when its causes also
				// include the benign discovery-race sentinel.
				if !cleanupRefused && errors.Is(err, os.ErrNotExist) {
					// Online rewrite/GC can delete a segment after listSegments() sees it
					// but before we open it. Treat that as a benign refresh race and
					// keep scanning the remaining segments.
					m.mu.Lock()
					continue
				}
				return err
			}
		}
		m.mu.Unlock()
	}
	return nil
}

func (m *Manager) recoverStableDeleteDirOnce(dir string) error {
	if m == nil {
		return nil
	}
	dir = filepath.Clean(dir)
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.recoveredStableDeleteDirs == nil {
		m.recoveredStableDeleteDirs = make(map[string]bool)
	}
	if m.recoveredStableDeleteDirs[dir] {
		return nil
	}
	if err := recoverStableDeleteQuarantines(dir); err != nil {
		return err
	}
	m.recoveredStableDeleteDirs[dir] = true
	return nil
}

func (m *Manager) AddScanDir(dir string) error {
	return m.addScanDir(dir, true)
}

// AddScanDirForBoundedRecovery adds a permitted resource namespace and
// reconciles its stable-delete state without enumerating segment files.
func (m *Manager) AddScanDirForBoundedRecovery(dir string) error {
	return m.addScanDir(dir, false)
}

func (m *Manager) addScanDir(dir string, refresh bool) error {
	if m == nil || dir == "" || dir == m.dir {
		return nil
	}
	m.mu.Lock()
	for _, existing := range m.extraScanDirs {
		if existing == dir {
			m.mu.Unlock()
			return nil
		}
	}
	m.extraScanDirs = append(m.extraScanDirs, dir)
	m.mu.Unlock()
	if refresh {
		return m.Refresh()
	}
	return m.prepareScanDir(dir)
}

func (m *Manager) prepareScanDir(dir string) error {
	if m == nil {
		return nil
	}
	if m.stableDeleteRecoveryEnabled {
		return m.recoverStableDeleteDirOnce(dir)
	}
	return requireNoStableDeleteQuarantines(dir)
}

// RegisterSegment registers a newly created segment without scanning the
// filesystem. Callers that create value-log segments in-process should use this
// on the hot path so CurrentSetNoRefresh remains sufficient for immediate
// publish/read-after-write visibility.
func (m *Manager) RegisterSegment(path string, id uint32) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.registerSegmentLocked(path, id, false)
}

func (m *Manager) registerSegmentLocked(path string, id uint32, discovery bool) error {
	if m.closing {
		return os.ErrClosed
	}
	if m.files == nil {
		m.files = make(map[uint32]*File, 16)
	}
	if existing, ok := m.files[id]; ok {
		if filepath.Clean(existing.Path) != filepath.Clean(path) {
			return fmt.Errorf("%w: value-log file id %d already names %q, not %q", rootpublication.ErrResourceConflict, id, existing.Path, path)
		}
		if discovery && existing.deletionAdmissions > 0 {
			return nil
		}
		openInfo, openErr := existing.File.Stat()
		pathInfo, pathErr := os.Stat(path)
		if openErr != nil {
			return errors.Join(openErr, pathErr)
		}
		retired := existing.stableObserved && m.stableResourcePins != nil && m.stableResourcePins.IsRetired(existing.stableIdentity)
		if pathErr != nil {
			if discovery && isPendingDeleteSegmentPath(existing, path, pathErr, retired) {
				return nil
			}
			return pathErr
		}
		if !os.SameFile(openInfo, pathInfo) {
			if discovery && isPendingDeleteOrSameSegmentPath(existing, path, retired) {
				return nil
			}
			return fmt.Errorf("%w: value-log file id %d path was rebound", rootpublication.ErrResourceConflict, id)
		}
		return nil
	}
	metadata := m.producerMetadata
	charge := uint64(0)
	if metadata != nil {
		charge = retainedalloc.AllocationCharge(uint64(unsafe.Sizeof(File{}))) +
			retainedalloc.AllocationCharge(2*uint64(len(path))+128+3*retirementParentRetentionEnvelope)
		if err := metadata.AddPending(charge); err != nil {
			return err
		}
	}
	f, err := currentOpenSegmentFile()(path, id, m.dictLookup, m.templateLookup, m.templateDecodeOpts, m.templateDefCache)
	if err != nil {
		if f == nil {
			if metadata != nil {
				metadata.RemovePending(charge)
			}
			return err
		}
		m.fileAliases.Add(1)
		f.producerMetadata, f.producerCharge, f.manager = metadata, charge, m
		// A partial original callback may return its payload before complete
		// disposal. Consume each still-unattempted constituent once.
		actual := f.Close()
		for i := range f.constructionParents {
			actual = errors.Join(actual, f.closeConstructionParent(i))
		}
		if actual != nil {
			f.terminalAttempted, f.terminalErr = true, errors.Join(err, actual)
			m.retainOriginalFileFailureLocked(f)
			return m.closeErr
		}
		f.producerDetached.Store(true)
		f.refundProducerMetadata()
		return err
	}
	// Both constructor-only parents were actually consumed and scrubbed. Their
	// temporary overlap contribution ends here; the enlarged File header stays.
	if metadata != nil && f.constructionParents == ([2]*os.File{}) {
		temporary := 2 * retirementParentRetentionEnvelope
		charge -= temporary
		metadata.RemovePending(temporary)
	}
	f.producerMetadata, f.producerCharge = metadata, charge
	if err := validateRegisteredSegmentAuthority(f); err != nil {
		if m.stableResourcePins != nil || !errors.Is(err, rootpublication.ErrStableIdentityUnsupported) {
			closeErr := f.Close()
			if closeErr == nil {
				f.producerDetached.Store(true)
				f.refundProducerMetadata()
			}
			if closeErr != nil {
				m.fileAliases.Add(1)
				f.manager, f.terminalAttempted, f.terminalErr = m, true, errors.Join(err, closeErr)
				m.retainOriginalFileFailureLocked(f)
				return m.closeErr
			}
			return err
		}
	}
	m.fileAliases.Add(1)
	f.manager = m
	f.cipher = m.cipher
	f.setGroupedFrameCacheBudget(m.groupedFrameCacheBudget)
	f.setGroupedFrameCacheMaxBytes(m.groupedFrameCacheMaxBytes)
	f.setGroupedFrameCacheEntries(m.groupedFrameCacheEntries)
	f.setGroupedFrameCacheMaxRawBytes(m.groupedFrameCacheMaxRaw)
	if err := m.observeStableFileLocked(f); err != nil {
		// Only a refusal from this fresh physical observation may authorize a
		// discovery omission. An arbitrary error chain carrying an old or forged
		// witness (for example from open) grants no permission. Explicit bounded
		// recovery and writer registration always retain the original refusal.
		omitRetiringDiscovery := false
		var retirement *rootpublication.ResourceObservationRetirementError
		if discovery && errors.As(err, &retirement) {
			identity, identityErr := rootpublication.StableIdentityFromFile(f.File)
			if identityErr != nil {
				err = errors.Join(err, identityErr)
			} else {
				omitRetiringDiscovery = rootpublication.SamePhysicalIdentity(retirement.Identity(), identity)
			}
		}
		closeErr := f.Close()
		if closeErr == nil {
			f.producerDetached.Store(true)
			f.refundProducerMetadata()
		}
		if closeErr != nil {
			f.terminalAttempted, f.terminalErr = true, errors.Join(err, closeErr)
			m.retainOriginalFileFailureLocked(f)
			return m.closeErr
		}
		if omitRetiringDiscovery {
			if m.closeErr != nil {
				return errors.Join(err, m.closeErr)
			}
			// The original handle has now closed successfully. No live file or
			// read authority was acquired, just as when unlink precedes open.
			return nil
		}
		return err
	}
	m.files[id] = f
	return nil
}

// PromoteCurrentWritable marks fileID as current writable. By default this
// seals the previous current segment in the same encoded lane. Lanes enabled via
// SetMultiCurrentWritableLane instead use one current slot per file id unless a
// caller provides a previous file id with PromoteCurrentWritableReplacing.
func (m *Manager) PromoteCurrentWritable(fileID uint32) error {
	return m.PromoteCurrentWritableReplacing(fileID, 0)
}

// PromoteCurrentWritableReplacing marks fileID current-writable and, when
// previousFileID is non-zero, seals that writer's prior current segment even for
// lanes that allow multiple current writers.
func (m *Manager) PromoteCurrentWritableReplacing(fileID, previousFileID uint32) error {
	if m == nil {
		return nil
	}
	lane, _ := DecodeFileID(fileID)
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.currentWritableByLane == nil {
		m.currentWritableByLane = make(map[uint32]uint32)
	}
	f, ok := m.files[fileID]
	if !ok {
		return &fileNotFoundError{id: fileID}
	}
	key := m.currentWritableKeyLocked(lane, fileID)
	if previousFileID != 0 && previousFileID != fileID {
		m.demoteCurrentWritableLocked(previousFileID, fileID)
	}
	if prevID, ok := m.currentWritableByLane[key]; ok && prevID != 0 && prevID != fileID {
		m.demoteCurrentWritableLocked(prevID, fileID)
	}
	f.currentWritable.Store(true)
	m.currentWritableByLane[key] = fileID
	if f.currentWritablePersistentMmapEnabled() {
		f.reserveCurrentWritableMmapLocked()
	}
	return nil
}

// DemoteCurrentWritable seals fileID if it is currently tracked as writable.
func (m *Manager) DemoteCurrentWritable(fileID uint32) {
	if m == nil || fileID == 0 {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.demoteCurrentWritableLocked(fileID, 0)
}

func (m *Manager) demoteCurrentWritableLocked(fileID, nextCurrentID uint32) {
	if m == nil || fileID == 0 {
		return
	}
	for key, id := range m.currentWritableByLane {
		if id == fileID {
			delete(m.currentWritableByLane, key)
		}
	}
	prev := m.files[fileID]
	if prev == nil {
		return
	}
	prev.remapMu.Lock()
	prev.currentWritable.Store(false)
	if data, _ := prev.mmapData.Load().([]byte); len(data) > 0 {
		if nextCurrentID != 0 && m.allowDemotedCurrentMmapLocked(prev, nextCurrentID) {
			prev.sealedLazyMmapDenied.Store(false)
			prev.sealedLazyMmapDeniedCountCap.Store(0)
			prev.sealedLazyMmapDeniedBytesCap.Store(0)
		} else {
			prev.retirePersistentMmapToDeadLocked()
		}
	}
	prev.remapMu.Unlock()
}

func (m *Manager) currentWritableKeyLocked(lane, fileID uint32) uint32 {
	if m != nil && m.multiCurrentWritableLanes != nil && m.multiCurrentWritableLanes[lane] {
		return fileID
	}
	return lane
}

// CurrentWritableFileIDs returns the registered current writable value-log
// segment IDs. These files may still be held open or mapped and must not be
// physically removed by maintenance cleanup.
func (m *Manager) CurrentWritableFileIDs() []uint32 {
	if m == nil {
		return nil
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if len(m.currentWritableByLane) == 0 {
		return nil
	}
	ids := make([]uint32, 0, len(m.currentWritableByLane))
	for _, id := range m.currentWritableByLane {
		if id == 0 {
			continue
		}
		if f := m.files[id]; f != nil && !f.IsZombie.Load() && f.currentWritable.Load() {
			ids = append(ids, id)
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

// RewriteLaneHint returns a best-effort lane/start-seq hint for creating new
// rewrite segments without scanning the filesystem.
//
// It considers all currently tracked segments (including zombies) to avoid
// immediate lane/seq reuse while deletes are pending.
func (m *Manager) RewriteLaneHint() (lane uint32, startSeq uint32, ok bool) {
	if m == nil {
		return 0, 0, false
	}
	m.mu.RLock()
	defer m.mu.RUnlock()

	const lanes = 256
	var used [lanes]bool
	var maxSeq [lanes]uint32
	for id := range m.files {
		l, s := DecodeFileID(id)
		if l >= lanes {
			continue
		}
		used[l] = true
		if s > maxSeq[l] {
			maxSeq[l] = s
		}
	}
	// Lane 255 is the format-reserved outer-leaf namespace and must never be
	// offered for ordinary value-log rewrites, even when it is currently empty.
	for l := uint32(ReservedLeafLogLaneID - 1); l > 0; l-- {
		if !used[l] {
			return l, 0, true
		}
	}
	return 0, maxSeq[0], true
}

// CurrentSet returns a snapshot of the current value-log files.
func (m *Manager) CurrentSet() *Set {
	_ = m.Refresh()
	return m.CurrentSetNoRefresh()
}

// CurrentSetNoRefresh returns a snapshot of the currently registered value-log
// files without scanning the filesystem for newly created segments.
//
// Callers in hot paths should prefer this when they know no new value-log
// segments can be referenced by the state being published.
func (m *Manager) CurrentSetNoRefresh() *Set {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.currentSetLocked()
}

// RegisteredFileCountNoRefresh includes zombie entries because a later
// CurrentSetNoRefresh still walks the complete registered-file table.
func (m *Manager) RegisteredFileCountNoRefresh() int {
	if m == nil {
		return 0
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.files)
}

// CurrentSetNoRefreshWithMaxFiles has the same membership and pinning semantics
// as CurrentSetNoRefresh, but rejects before allocating a snapshot when the
// registered file table exceeds maxFiles. The count and snapshot are protected
// by the same lock, including when registrations race with this call.
func (m *Manager) CurrentSetNoRefreshWithMaxFiles(maxFiles int) (*Set, error) {
	if maxFiles < 0 {
		return nil, fmt.Errorf("value log snapshot: negative file limit %d", maxFiles)
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if len(m.files) > maxFiles {
		return nil, fmt.Errorf("value log snapshot: %d registered files exceed limit %d", len(m.files), maxFiles)
	}
	return m.currentSetLocked(), nil
}

// CurrentSetNoRefreshForPublication captures the same exact live file edges as
// CurrentSetNoRefresh. An absent physical closure is represented by nil instead
// of an empty owned Set. Limit validation, emptiness and acquisition all observe
// the same locked registry; no file can be registered between those decisions.
// Exported snapshot callers retain the nonnil CurrentSet contract.
func (m *Manager) CurrentSetNoRefreshForPublication(maxFiles *int) (*Set, error) {
	if maxFiles != nil && *maxFiles < 0 {
		return nil, fmt.Errorf("value log snapshot: negative file limit %d", *maxFiles)
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if maxFiles != nil && len(m.files) > *maxFiles {
		return nil, fmt.Errorf("value log snapshot: %d registered files exceed limit %d", len(m.files), *maxFiles)
	}
	for _, f := range m.files {
		if !m.closing && !f.IsZombie.Load() && !f.closed.Load() {
			return m.currentSetLocked(), nil
		}
	}
	return nil, nil
}

// CurrentSubsetNoRefresh pins only registered, non-zombie files named by ids.
// Unrelated registrations cannot enlarge this snapshot. The caller releases it
// through Release, just like CurrentSetNoRefresh.
func (m *Manager) CurrentSubsetNoRefresh(ids map[uint32]struct{}) *Set {
	m.mu.RLock()
	defer m.mu.RUnlock()
	files := make(map[uint32]*File, len(ids))
	shape := setRetentionSizes(len(ids))
	for id := range ids {
		if f := m.files[id]; !m.closing && f != nil && !f.IsZombie.Load() && !f.closed.Load() {
			files[id] = f
			shape.addFile(f)
			f.RefCount.Add(1)
		}
	}
	set := &Set{Files: files, disableReadChecksum: m.disableReadChecksum, retentionKnown: true}
	set.retentionShape = shape
	set.RefCount.Store(1)
	return set
}

// RegisteredFileRetentionSizes reports one exact registered file's metadata
// before a subset allocation. Its producer-stamped strings and concrete File
// wrapper are immutable; this call neither refreshes nor enumerates other files.
func (m *Manager) RegisteredFileRetentionSizes(id uint32) (SetRetentionSizes, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	f := m.files[id]
	if m.closing || f == nil || f.IsZombie.Load() || f.closed.Load() {
		return SetRetentionSizes{}, false
	}
	s := setRetentionSizes(1)
	s.addFile(f)
	return s, true
}

// currentSetLocked builds a ref-counted snapshot.
// m.mu must be held (read or write).
func (m *Manager) currentSetLocked() *Set {
	files := make(map[uint32]*File, len(m.files))
	shape := setRetentionSizes(len(m.files))
	for id, f := range m.files {
		if m.closing || f.IsZombie.Load() || f.closed.Load() {
			continue
		}
		files[id] = f
		shape.addFile(f)
		f.RefCount.Add(1)
	}
	s := &Set{
		Files:               files,
		disableReadChecksum: m.disableReadChecksum,
	}
	s.retentionKnown = true
	s.retentionShape = shape
	s.RefCount.Store(1)
	return s
}

func (m *Manager) Read(ptr page.ValuePtr) ([]byte, error) {
	f, err := m.borrowFileFor(ptr.FileID)
	if err != nil {
		return nil, err
	}
	defer m.releaseFileBorrow(f)
	return f.Read(ptr, !m.disableReadChecksum)
}

// ReadUnsafe borrows the segment for the duration of the lookup/read/decode.
// Callers that require a zero-copy mmap slice to remain valid concurrently with
// background retirement reconciliation must pin a Set via CurrentSetNoRefresh
// (or use Read / ReadAppend instead).
func (m *Manager) ReadUnsafe(ptr page.ValuePtr) ([]byte, error) {
	f, err := m.borrowFileFor(ptr.FileID)
	if err != nil {
		return nil, err
	}
	defer m.releaseFileBorrow(f)
	return f.ReadUnsafe(ptr, !m.disableReadChecksum)
}

// ReadUnsafeTo borrows the segment for the duration of the lookup/read/decode.
// Callers that require a zero-copy mmap slice (usedDst == false) to remain
// valid concurrently with background retirement reconciliation must pin a Set
// via CurrentSetNoRefresh (or use ReadAppend instead).
func (m *Manager) ReadUnsafeTo(ptr page.ValuePtr, dst []byte) ([]byte, bool, error) {
	f, err := m.borrowFileFor(ptr.FileID)
	if err != nil {
		return nil, false, err
	}
	defer m.releaseFileBorrow(f)
	return f.ReadUnsafeTo(ptr, !m.disableReadChecksum, dst)
}

func (m *Manager) ReadUnsafeToWithWindow(ptr page.ValuePtr, dst []byte, win *ReadAheadWindow) ([]byte, bool, error) {
	f, err := m.borrowFileFor(ptr.FileID)
	if err != nil {
		return nil, false, err
	}
	defer m.releaseFileBorrow(f)
	return f.ReadUnsafeToWithWindow(ptr, !m.disableReadChecksum, dst, win)
}

func (m *Manager) ReadAppend(ptr page.ValuePtr, dst []byte) ([]byte, error) {
	f, err := m.borrowFileFor(ptr.FileID)
	if err != nil {
		return nil, err
	}
	defer m.releaseFileBorrow(f)
	return f.ReadAppend(ptr, !m.disableReadChecksum, dst)
}

func (m *Manager) ReadUnsafeAppend(ptr page.ValuePtr, dst []byte) ([]byte, error) {
	f, err := m.borrowFileFor(ptr.FileID)
	if err != nil {
		return nil, err
	}
	defer m.releaseFileBorrow(f)
	return f.ReadUnsafeAppend(ptr, !m.disableReadChecksum, dst)
}

func (m *Manager) ReadUnsafeAppendBatch(ptrs []page.ValuePtr, dst [][]byte) ([][]byte, error) {
	if len(ptrs) == 0 {
		return dst[:0], nil
	}
	if cap(dst) < len(ptrs) {
		dst = make([][]byte, len(ptrs))
	} else {
		dst = dst[:len(ptrs)]
	}
	var (
		fileID    uint32
		f         *File
		verifyCRC = !m.disableReadChecksum
	)
	defer func() {
		if f != nil {
			m.releaseFileBorrow(f)
		}
	}()
	for i := 0; i < len(ptrs); {
		ptr := ptrs[i]
		if f == nil || ptr.FileID != fileID {
			if f != nil {
				m.releaseFileBorrow(f)
				f = nil
			}
			next, err := m.borrowFileFor(ptr.FileID)
			if err != nil {
				return nil, err
			}
			fileID = ptr.FileID
			f = next
		}
		runEnd := groupedRecordBatchRun(ptrs, i)
		if runEnd-i > 1 {
			ok, err := f.readUnsafeAppendGroupedRecordBatch(ptrs[i:runEnd], verifyCRC, dst[i:runEnd])
			if err != nil {
				return nil, err
			}
			if ok {
				i = runEnd
				continue
			}
		}
		var err error
		dst[i], err = f.ReadUnsafeAppend(ptr, verifyCRC, dst[i][:0])
		if err != nil {
			return nil, err
		}
		i++
	}
	return dst, nil
}

// ReadRIDUnverified reads only record id metadata through the manager's
// registered segment handle, avoiding per-lookup file opens on hot paths.
func (m *Manager) ReadRIDUnverified(ptr page.ValuePtr) (uint64, error) {
	f, err := m.borrowFileFor(ptr.FileID)
	if err != nil {
		return 0, err
	}
	defer m.releaseFileBorrow(f)
	return f.ReadRIDUnverified(ptr)
}

// borrowFileFor resolves id and pins f.RefCount under m.mu.RLock so concurrent
// retirement reconciliation, zombie deletion, or Close cannot close/unmap f
// while a manager read is active. Every successful call must be paired with
// releaseFileBorrow.
func (m *Manager) borrowFileFor(id uint32) (*File, error) {
	m.mu.RLock()
	if m.closing {
		m.mu.RUnlock()
		return nil, &fileNotFoundError{id: id}
	}
	if f, ok := m.files[id]; ok {
		if f != nil && !f.closed.Load() && f.deletionAdmissions == 0 {
			f.RefCount.Add(1)
			m.mu.RUnlock()
			return f, nil
		}
		m.mu.RUnlock()
		return nil, &fileNotFoundError{id: id}
	}
	m.mu.RUnlock()
	if err := m.refreshDiscover(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	if !m.closing {
		if f, ok := m.files[id]; ok && f != nil && !f.closed.Load() && f.deletionAdmissions == 0 {
			f.RefCount.Add(1)
			m.mu.RUnlock()
			return f, nil
		}
	}
	m.mu.RUnlock()
	return nil, &fileNotFoundError{id: id}
}

// releaseFileBorrow releases a read borrow acquired via borrowFileFor. It holds
// only m.mu.RLock on the common path so concurrent readers never serialize, while
// remaining strictly linearized with exclusive m.mu.Lock transitions in Close,
// MarkZombie, and ReconcileRetiredSegments.
func (m *Manager) releaseFileBorrow(f *File) {
	if m == nil || f == nil {
		return
	}
	m.mu.RLock()
	refs := f.RefCount.Add(-1)
	if refs != 0 {
		m.mu.RUnlock()
		return
	}
	closing := m.closing
	zombie := f.IsZombie.Load()
	pendingRetired := !closing && !zombie && f.pendingRetiredReconcile.Load()
	m.mu.RUnlock()
	if closing {
		_ = m.finishTerminalFile(f)
		f.refundProducerMetadata()
		m.mu.Lock()
		owner, charge := m.detachTerminalMetadataLocked()
		m.mu.Unlock()
		if owner != nil {
			owner.RemovePending(charge)
		}
		return
	}
	if zombie {
		if err := m.deleteZombieFile(f); err != nil {
			m.recordReleaseDeleteError(err)
		}
		f.refundProducerMetadata()
		m.mu.Lock()
		owner, charge := m.detachTerminalMetadataLocked()
		m.mu.Unlock()
		if owner != nil {
			owner.RemovePending(charge)
		}
		return
	}
	if pendingRetired && f.pendingRetiredReconcile.CompareAndSwap(true, false) {
		if onReleased := m.onRetiredBorrowReleasedSnapshot(); onReleased != nil {
			onReleased(f.ID)
		}
	}
}

func (m *Manager) recordReleaseDeleteError(err error) {
	if m == nil || err == nil {
		return
	}
	m.mu.Lock()
	if m.closeErr == nil {
		m.closeReceipt.manager, m.closeReceipt.cause = m, err
		m.closeErr = &m.closeReceipt
		if m.producerMetadata != nil {
			m.producerMetadata.CleanupFailed()
		}
	}
	existing := m.closeErr
	m.mu.Unlock()
	if existing != nil && !errors.Is(existing, err) {
		log.Printf("valuelog: deferred zombie deletion after read borrow release failed: %v", err)
	}
}

// fileFor returns the tracked File without pinning a RefCount borrow. It is
// retained only for whitebox tests; manager read methods use borrowFileFor.
func (m *Manager) fileFor(id uint32) (*File, error) {
	m.mu.RLock()
	f, ok := m.files[id]
	m.mu.RUnlock()
	if ok {
		return f, nil
	}
	if err := m.refreshDiscover(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	f, ok = m.files[id]
	m.mu.RUnlock()
	if ok {
		return f, nil
	}
	return nil, &fileNotFoundError{id: id}
}

// Acquire increments the Set refcount (O(1)).
func (m *Manager) Acquire(set *Set) {
	if set != nil {
		set.RefCount.Add(1)
	}
}

// Release decrements the Set refcount and removes zombie files once unpinned.
func (m *Manager) Release(set *Set) error {
	if set == nil {
		return nil
	}
	if m == nil {
		return rootpublication.ErrResourceOwnership
	}
	refs := set.RefCount.Add(-1)
	if refs > 0 {
		return nil
	}
	if refs < 0 {
		return rootpublication.ErrResourceOwnership
	}
	set.releaseMu.Lock()
	defer set.releaseMu.Unlock()
	// This original containing borrow keeps Manager accounting alive while
	// the last Set clears its File aliases, including terminal Close paths.
	m.mu.Lock()
	m.wrapperBorrows.Add(1)
	m.mu.Unlock()
	var err error
	for id, f := range set.Files {
		// The Set no longer names this File before its final containing refund.
		delete(set.Files, id)
		err = errors.Join(err, m.releaseOriginalFileBorrow(f))
	}
	set.Files = nil
	m.ReleaseSnapshotWrapper()
	return err
}

// Both Set release and transient exact-handle capture consume the SAME
// original File reference through its existing terminal/deletion completion.
func (m *Manager) releaseOriginalFileBorrow(f *File) error {
	if f == nil {
		return rootpublication.ErrResourceOwnership
	}
	m.mu.Lock()
	refs := f.RefCount.Add(-1)
	closing := m.closing
	m.mu.Unlock()
	if refs < 0 {
		return rootpublication.ErrResourceOwnership
	}
	if refs != 0 {
		return nil
	}
	var err error
	if closing {
		err = m.finishTerminalFile(f)
	} else if f.IsZombie.Load() {
		err = m.deleteZombieFile(f)
	} else if f.pendingRetiredReconcile.Load() && f.pendingRetiredReconcile.CompareAndSwap(true, false) {
		if onReleased := m.onRetiredBorrowReleasedSnapshot(); onReleased != nil {
			onReleased(f.ID)
		}
	}
	// This method itself checks actual physical completion and live operands;
	// consumption of a reference is not a successful last physical Close.
	f.refundProducerMetadata()
	m.mu.Lock()
	owner, charge := m.detachTerminalMetadataLocked()
	m.mu.Unlock()
	if owner != nil {
		owner.RemovePending(charge)
	}
	return err
}

// startZombieRetry admits one owned worker per exact tracked zombie.
func (m *Manager) startZombieRetry(f *File) {
	if m == nil || f == nil {
		return
	}
	m.mu.Lock()
	if m.closing || m.files[f.ID] != f || f.RefCount.Load() != 0 || !f.IsZombie.Load() || !f.retryDeletePending.CompareAndSwap(false, true) {
		m.mu.Unlock()
		return
	}
	if m.retryStop == nil {
		m.retryStop = make(chan struct{})
	}
	m.retryWorkers.Add(1)
	m.mu.Unlock()
	go func() { defer m.retryWorkers.Done(); m.retryZombieDelete(f) }()
}

func (m *Manager) waitZombieRetry(backoff time.Duration) bool {
	if m.retryWaitHook != nil {
		m.retryWaitHook()
	}
	m.mu.RLock()
	stop := m.retryStop
	m.mu.RUnlock()
	timer := time.NewTimer(backoff)
	defer timer.Stop()
	select {
	case <-stop:
		return false
	case <-timer.C:
		return true
	}
}

func (m *Manager) retryZombieDelete(f *File) {
	if m == nil || f == nil {
		return
	}
	defer f.retryDeletePending.Store(false)

	backoff := 200 * time.Millisecond
	for {
		m.mu.Lock()
		cur, exists := m.files[f.ID]
		keepRetrying := !m.closing && exists && cur == f && f.RefCount.Load() == 0 && f.IsZombie.Load()
		identity := f.retirementIdentity
		if !keepRetrying {
			m.mu.Unlock()
			return
		}
		lease, leaseErr := m.stableDeleteLease(f)
		if errors.Is(leaseErr, ErrFilePinned) {
			m.mu.Unlock()
			// The conflict can be either an identity pin or a different identity
			// holding the pathname lease. Backoff handles both without spinning on
			// an already-ready per-identity pin channel.
			if !m.waitZombieRetry(backoff) {
				return
			}
			if backoff < 2*time.Second {
				backoff *= 2
			}
			continue
		}
		if leaseErr != nil {
			complete, reconcileErr := m.reconcileRetiredSegmentLocked(f, leaseErr)
			m.mu.Unlock()
			if complete != nil {
				if err := complete(); err != nil {
					log.Printf("valuelog: retired zombie owner completion failed for %s: %v", f.Path, err)
				}
				return
			}
			log.Printf("valuelog: retry zombie delete gate failed for %s: %v", f.Path, reconcileErr)
			return
		}
		if err := validateRetirementPath(f, identity); err != nil {
			abortStableDeleteLease(lease)
			m.mu.Unlock()
			log.Printf("valuelog: retry zombie delete path validation failed for %s: %v", f.Path, err)
			return
		}

		f.deletionAdmissions++
		f.producerDeleteGuards.Add(1)
		m.mu.Unlock()
		if m.directDeleteAdmissionHook != nil {
			m.directDeleteAdmissionHook()
		}

		deleted, closeFile, removeErr := removeStableSegmentFileForRetirement(f, identity, runtime.GOOS != "windows")
		if deleted {
			syncErr := m.syncDeferredDeletion(f.Path)
			m.mu.Lock()
			// Admission must not observe registry retirement before owner detachment.
			commitStableDeleteLease(lease)
			var unobserveErr error
			var parent *os.File
			if cur, exists := m.files[f.ID]; exists && cur == f && f.RefCount.Load() == 0 && f.IsZombie.Load() {
				parent = m.forgetSegmentLocked(f)
				unobserveErr = m.unobserveStableFileLocked(f)
			}
			m.mu.Unlock()
			var closeErr error
			if closeFile != nil {
				closeErr = closeFile()
			}
			m.finishDeletionAdmission(f)
			if finishErr := m.finishOriginalDeletion(f, errors.Join(removeErr, closeErr, syncErr, unobserveErr), parent); finishErr != nil {
				log.Printf("valuelog: removed retired zombie %s with finalization error: %v", f.Path, finishErr)
			}
			if onRetired := m.onSegmentRetiredSnapshot(); onRetired != nil {
				onRetired(f.ID)
			}
			return
		} else if !isWindowsSharingViolationError(removeErr) {
			abortStableDeleteLease(lease)
			m.finishDeletionAdmission(f)
			log.Printf("valuelog: retry zombie delete failed for %s: %v", f.Path, removeErr)
			return
		}
		abortStableDeleteLease(lease)
		m.finishDeletionAdmission(f)

		if !m.waitZombieRetry(backoff) {
			return
		}
		if backoff < 2*time.Second {
			backoff *= 2
		}
	}
}

func (m *Manager) MarkZombie(id uint32) error {
	m.mu.Lock()
	if m.closing {
		m.mu.Unlock()
		return nil
	}
	f, ok := m.files[id]
	if !ok {
		m.mu.Unlock()
		return &fileNotFoundError{id: id}
	}
	if f.IsRemote() {
		m.mu.Unlock()
		return fmt.Errorf("%w: file_id=%d", ErrRemoteSegmentImmutable, id)
	}
	if _, parentToClose, err := m.prepareRetirementIdentityLocked(f); err != nil {
		m.mu.Unlock()
		return errors.Join(err, closeRetirementParent(parentToClose))
	}
	if !f.IsZombie.Load() {
		m.retiredCount++
		f.IsZombie.Store(true)
	}
	m.mu.Unlock()
	f.dropReadCaches()
	return nil
}

// IsTrackedZombie reports retirement already admitted by this Manager. A
// zombie is absent from current Sets but can still belong to an older pinned
// Set; absence from current discovery must not authorize another manager to
// remove that original file.
func (m *Manager) IsTrackedZombie(id uint32) bool {
	if m == nil {
		return false
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	file := m.files[id]
	return file != nil && file.IsZombie.Load()
}

// MarkZombieIfTracked marks id zombie when the manager still tracks it,
// including files that were already marked zombie by a previous cleanup pass.
func (m *Manager) MarkZombieIfTracked(id uint32) (tracked bool, newlyMarked bool, err error) {
	if m == nil {
		return false, false, nil
	}
	m.mu.Lock()
	if m.closing {
		m.mu.Unlock()
		return false, false, nil
	}
	f, ok := m.files[id]
	if !ok {
		m.mu.Unlock()
		return false, false, nil
	}
	if f.IsRemote() {
		m.mu.Unlock()
		return true, false, fmt.Errorf("%w: file_id=%d", ErrRemoteSegmentImmutable, id)
	}
	wasZombie := f.IsZombie.Load()
	if _, parentToClose, err := m.prepareRetirementIdentityLocked(f); err != nil {
		m.mu.Unlock()
		return true, false, errors.Join(err, closeRetirementParent(parentToClose))
	}
	if !wasZombie {
		m.retiredCount++
		f.IsZombie.Store(true)
	}
	m.mu.Unlock()
	f.dropReadCaches()
	return true, !wasZombie, nil
}

// EvictSegment closes and forgets a segment without deleting it from disk.
// This is useful when another component owns lifecycle/deletion.
func (m *Manager) EvictSegment(id uint32) error {
	m.mu.Lock()
	if m.closing {
		m.mu.Unlock()
		return nil
	}
	f, ok := m.files[id]
	if !ok {
		m.mu.Unlock()
		return nil
	}
	if f.RefCount.Load() != 0 || f.deletionAdmissions != 0 {
		m.mu.Unlock()
		return &filePinnedError{id: id, op: "evict"}
	}
	m.retryWorkers.Add(1)
	// Exclude new Sets without removing original failed-cleanup discovery.
	f.closed.Store(true)
	m.mu.Unlock()
	defer m.retryWorkers.Done()
	return m.finishTerminalFile(f)
}

// RemapStats reports aggregate remap executions and tracked dead mappings.
func (m *Manager) RemapStats() (remaps uint64, deadMappings uint64) {
	if m == nil {
		return 0, 0
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, f := range m.files {
		if f == nil {
			continue
		}
		remaps += f.remapCount.Load()
		deadMappings += f.deadMappingsCount.Load()
	}
	return remaps, deadMappings
}

func valueLogFileSizeBestEffort(f *File) uint64 {
	if f == nil {
		return 0
	}
	if known := f.fileSize.Load(); known > 0 {
		return uint64(known)
	}
	if data, _ := f.mmapData.Load().([]byte); len(data) > 0 {
		return uint64(len(data))
	}
	if f.Path != "" {
		if info, err := os.Stat(f.Path); err == nil && info.Size() > 0 {
			return uint64(info.Size())
		}
	}
	return 0
}

func valueLogFileSizeNoStat(f *File) uint64 {
	if f == nil {
		return 0
	}
	if known := f.fileSize.Load(); known > 0 {
		return uint64(known)
	}
	if data, _ := f.mmapData.Load().([]byte); len(data) > 0 {
		return uint64(len(data))
	}
	return 0
}

// SizeBestEffort returns the current best-effort segment size in bytes.
// It prefers cached size/mmap metadata and only falls back to stat when needed.
func (f *File) SizeBestEffort() int64 {
	return int64(valueLogFileSizeBestEffort(f))
}

// ZombieStats reports tracked zombie segments and their approximate byte totals.
// A zombie remains on disk until all snapshots release it (RefCount reaches 0).
func (m *Manager) ZombieStats() (segments uint64, bytes uint64, pinnedSegments uint64, pinnedBytes uint64, unpinnedSegments uint64, unpinnedBytes uint64) {
	if m == nil {
		return 0, 0, 0, 0, 0, 0
	}
	m.mu.RLock()
	for _, f := range m.files {
		if f == nil || !f.IsZombie.Load() {
			continue
		}
		segments++
		// Keep ZombieStats lock-friendly: avoid filesystem stats while the
		// manager lock is held and rely on cached segment sizes only.
		size := valueLogFileSizeNoStat(f)
		bytes += size
		if f.RefCount.Load() > 0 {
			pinnedSegments++
			pinnedBytes += size
			continue
		}
		unpinnedSegments++
		unpinnedBytes += size
	}
	m.mu.RUnlock()
	return segments, bytes, pinnedSegments, pinnedBytes, unpinnedSegments, unpinnedBytes
}

// MmapResidencyStats reports aggregate mmap residency split by segment type:
// current writable segments, sealed segments, and dead mappings/bytes.
func (m *Manager) MmapResidencyStats() (currentSegments uint64, currentBytes uint64, sealedSegments uint64, sealedBytes uint64, deadMappings uint64, deadBytes uint64) {
	if m == nil {
		return 0, 0, 0, 0, 0, 0
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, f := range m.files {
		if f == nil {
			continue
		}
		data, _ := f.mmapData.Load().([]byte)
		if len(data) > 0 {
			if f.currentWritable.Load() {
				currentSegments++
				currentBytes += uint64(len(data))
			} else {
				sealedSegments++
				sealedBytes += uint64(len(data))
			}
		}
		deadMappings += f.deadMappingsCount.Load()
		deadBytes += f.deadMappedBytes.Load()
	}
	return currentSegments, currentBytes, sealedSegments, sealedBytes, deadMappings, deadBytes
}

// SealedMapDeniedStats reports the total sealed-lazy-map deny count.
func (m *Manager) SealedMapDeniedStats() uint64 {
	byCount, byBytes := m.SealedMapDeniedByReasonStats()
	return byCount + byBytes
}

// SealedMapDeniedCount is an alias for SealedMapDeniedStats.
func (m *Manager) SealedMapDeniedCount() uint64 {
	return m.SealedMapDeniedStats()
}

// SealedMapDeniedByReasonStats reports sealed lazy-map denials split by budget:
// count-cap denials and byte-cap denials.
func (m *Manager) SealedMapDeniedByReasonStats() (countCap uint64, bytesCap uint64) {
	if m == nil {
		return 0, 0
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, f := range m.files {
		if f == nil {
			continue
		}
		countCap += f.sealedMapDeniedByCount.Load()
		bytesCap += f.sealedMapDeniedByBytes.Load()
	}
	return countCap, bytesCap
}

func effectiveMappedFileBytes(f *File, data []byte) uint64 {
	if len(data) == 0 {
		return 0
	}
	mapped := uint64(len(data))
	if f == nil {
		return mapped
	}
	actual := f.fileSize.Load()
	if verified := f.verifiedFileSize.Load(); verified > actual {
		actual = verified
	}
	if actual <= 0 && f.File != nil {
		if info, err := f.File.Stat(); err == nil {
			if sz := info.Size(); sz > 0 {
				f.noteVerifiedFileSize(sz)
				actual = sz
			}
		}
	}
	if actual > 0 && uint64(actual) < mapped {
		return uint64(actual)
	}
	return mapped
}

func (m *Manager) allowSealedLazyMmapLocked(target *File, targetSize int64) (bool, sealedLazyMmapDenyReason) {
	if m == nil || target == nil {
		return false, sealedLazyMmapDenyCountCap
	}
	targetIsLeaf := isLeafLogFileID(target.ID)
	maxSegments := MaxMappedSealedSegments
	maxBytes := MaxMappedSealedBytes
	if targetIsLeaf {
		maxSegments = MaxMappedLeafSealedSegments
		maxBytes = MaxMappedLeafSealedBytes
	}
	if maxSegments <= 0 {
		return false, sealedLazyMmapDenyCountCap
	}
	if target.currentWritable.Load() {
		return true, sealedLazyMmapDenyNone
	}
	targetData, _ := target.mmapData.Load().([]byte)
	targetMapped := len(targetData) > 0
	targetEffectiveCurrent := effectiveMappedFileBytes(target, targetData)

	var targetBytes uint64
	if maxBytes > 0 {
		if targetSize > 0 {
			targetBytes = uint64(targetSize)
		}
		if targetBytes == 0 {
			if known := target.fileSize.Load(); known > 0 {
				targetBytes = uint64(known)
			} else if target.File != nil {
				if info, err := target.File.Stat(); err == nil {
					if sz := info.Size(); sz > 0 {
						targetBytes = uint64(sz)
						target.noteVerifiedFileSize(sz)
					}
				}
			}
		}
		if targetBytes > uint64(maxBytes) {
			return false, sealedLazyMmapDenyBytesCap
		}
	}

	mappedSealed := 0
	var mappedSealedBytes uint64
	for _, f := range m.files {
		if f == nil || f.currentWritable.Load() {
			continue
		}
		if isLeafLogFileID(f.ID) != targetIsLeaf {
			continue
		}
		data, _ := f.mmapData.Load().([]byte)
		if len(data) > 0 {
			mappedSealed++
			mappedSealedBytes += effectiveMappedFileBytes(f, data)
		}
	}

	needEvict := func() (bool, sealedLazyMmapDenyReason) {
		if !targetMapped && mappedSealed >= maxSegments {
			return true, sealedLazyMmapDenyCountCap
		}
		if maxBytes > 0 && targetBytes > 0 {
			limit := uint64(maxBytes)
			if targetMapped {
				if targetBytes > targetEffectiveCurrent {
					projected := targetBytes
					if mappedSealedBytes > targetEffectiveCurrent {
						projected += mappedSealedBytes - targetEffectiveCurrent
					}
					if projected > limit {
						return true, sealedLazyMmapDenyBytesCap
					}
				}
			} else if mappedSealedBytes+targetBytes > limit {
				return true, sealedLazyMmapDenyBytesCap
			}
		}
		return false, sealedLazyMmapDenyNone
	}

	for {
		over, reason := needEvict()
		if !over {
			return true, sealedLazyMmapDenyNone
		}
		// Pick the coldest mapped sealed segment in the same class (lowest hit
		// count, tie-breaking by lowest file ID) that can still be retired.
		var victim *File
		var victimHits uint64
		var victimBytes uint64
		for _, f := range m.files {
			if f == nil || f == target || f.currentWritable.Load() {
				continue
			}
			if isLeafLogFileID(f.ID) != targetIsLeaf {
				continue
			}
			data, _ := f.mmapData.Load().([]byte)
			if len(data) == 0 {
				continue
			}
			if deadMappingsCapExhausted(f.deadMappingsCount.Load(), len(data)) {
				continue
			}
			hits := f.totalMmapReadHits()
			if victim == nil || hits < victimHits || (hits == victimHits && f.ID < victim.ID) {
				victim = f
				victimHits = hits
				victimBytes = effectiveMappedFileBytes(f, data)
			}
		}
		if victim == nil {
			return false, reason
		}
		victim.remapMu.Lock()
		retired := victim.retirePersistentMmapToDeadLocked()
		victim.remapMu.Unlock()
		if !retired {
			return false, reason
		}
		if mappedSealed > 0 {
			mappedSealed--
		}
		if mappedSealedBytes >= victimBytes {
			mappedSealedBytes -= victimBytes
		} else {
			mappedSealedBytes = 0
		}
	}
}

func (m *Manager) allowDemotedCurrentMmapLocked(target *File, nextCurrentID uint32) bool {
	if m == nil || target == nil {
		return false
	}
	targetIsLeaf := isLeafLogFileID(target.ID)
	maxSegments := MaxMappedSealedSegments
	maxBytes := MaxMappedSealedBytes
	if targetIsLeaf {
		maxSegments = MaxMappedLeafSealedSegments
		maxBytes = MaxMappedLeafSealedBytes
	}
	if maxSegments <= 0 {
		return false
	}
	mappedSealed := 0
	var mappedSealedBytes uint64
	targetData, _ := target.mmapData.Load().([]byte)
	targetMapped := len(targetData) > 0
	for _, f := range m.files {
		if f == nil || f == target || f.ID == nextCurrentID || f.currentWritable.Load() {
			continue
		}
		if isLeafLogFileID(f.ID) != targetIsLeaf {
			continue
		}
		data, _ := f.mmapData.Load().([]byte)
		if len(data) == 0 {
			continue
		}
		mappedSealed++
		mappedSealedBytes += effectiveMappedFileBytes(f, data)
	}
	projectedMappedSealed := mappedSealed
	if targetMapped {
		projectedMappedSealed++
	}
	if projectedMappedSealed > maxSegments {
		return false
	}
	if maxBytes > 0 {
		if target.File != nil {
			if info, err := target.File.Stat(); err == nil {
				if sz := info.Size(); sz > 0 {
					target.noteVerifiedFileSize(sz)
				}
			}
		}
		targetBytes := effectiveMappedFileBytes(target, targetData)
		limit := uint64(maxBytes)
		if mappedSealedBytes+targetBytes > limit {
			return false
		}
	}
	return true
}

func (m *Manager) MmapReadStats() (hits uint64, missesOutOfRange uint64, missesNoMapping uint64, missesDeadMappingCap uint64, fallbacksReadAt uint64) {
	if m == nil {
		return 0, 0, 0, 0, 0
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, f := range m.files {
		hits += f.totalMmapReadHits()
		missesOutOfRange += f.mmapReadMissOutOfRange.Load()
		missesNoMapping += f.mmapReadMissNoMapping.Load()
		missesDeadMappingCap += f.mmapReadMissDeadMappingCap.Load()
		fallbacksReadAt += f.mmapReadFallbackReadAt.Load()
	}
	return hits, missesOutOfRange, missesNoMapping, missesDeadMappingCap, fallbacksReadAt
}

func (m *Manager) TemplateDefCacheStats() (hits, misses uint64, entries, capacity int) {
	if m == nil {
		return 0, 0, 0, 0
	}
	m.mu.RLock()
	cache := m.templateDefCache
	m.mu.RUnlock()
	if cache == nil {
		return 0, 0, 0, 0
	}
	return cache.Stats()
}

func (m *Manager) GroupedFrameCacheStats() (hits, misses uint64, entries, capacity int) {
	stats := m.GroupedFrameCacheDetailedStats()
	return stats.Hits, stats.Misses, stats.Entries, stats.Capacity
}

func (m *Manager) GroupedFrameCacheDetailedStats() GroupedFrameCacheStats {
	if m == nil {
		return GroupedFrameCacheStats{}
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	var stats GroupedFrameCacheStats
	for _, f := range m.files {
		stats.add(f.groupedFrameCacheDetailedStats())
	}
	if m.groupedFrameCacheBudget != nil {
		stats.RetainedBytes = m.groupedFrameCacheBudget.retainedBytes()
		stats.BudgetBytes = m.groupedFrameCacheBudget.budgetBytes()
	}
	return stats
}

func (m *Manager) DecodeScratchStats() DecodeScratchStats {
	stats := DecodeScratchStatsSnapshot()
	if m == nil {
		return stats
	}
	m.mu.RLock()
	files := make([]*File, 0, len(m.files))
	for _, f := range m.files {
		files = append(files, f)
	}
	m.mu.RUnlock()
	for _, f := range files {
		f.addDecodeScratchStats(&stats)
	}
	return stats
}

func (m *Manager) RemoveSegment(id uint32) error {
	return m.RemoveSegmentExpectedIdentity(id, rootpublication.StableIdentity{})
}

// RemoveSegmentExpectedIdentity removes id only when the manager-observed
// physical identity matches expected. A zero expected identity preserves the
// ordinary RemoveSegment behavior.
func (m *Manager) RemoveSegmentExpectedIdentity(id uint32, expected rootpublication.StableIdentity) error {
	m.mu.Lock()
	if m.closing {
		m.mu.Unlock()
		return nil
	}
	f, ok := m.files[id]
	if !ok {
		m.mu.Unlock()
		return nil
	}
	if f.RefCount.Load() != 0 {
		m.mu.Unlock()
		return &filePinnedError{id: id, op: "remove"}
	}
	identity, parentToClose, err := m.prepareRetirementIdentityLocked(f)
	if err != nil {
		m.mu.Unlock()
		return errors.Join(err, closeRetirementParent(parentToClose))
	}
	if expected != (rootpublication.StableIdentity{}) && !rootpublication.SamePhysicalIdentity(expected, identity) {
		m.mu.Unlock()
		return fmt.Errorf("%w: value-log file id %d identity changed", rootpublication.ErrResourceConflict, id)
	}
	lease, err := m.stableDeleteLease(f)
	if err != nil {
		complete, reconcileErr := m.reconcileRetiredSegmentLocked(f, err)
		m.mu.Unlock()
		if complete != nil {
			return complete()
		}
		return reconcileErr
	}
	if err := validateRetirementPath(f, identity); err != nil {
		abortStableDeleteLease(lease)
		m.mu.Unlock()
		return err
	}
	m.retainSegmentForDeletionLocked(f)
	m.retryWorkers.Add(1)
	m.mu.Unlock()
	return m.finishDirectSegmentDeletion(f, identity, lease)
}

// RemoveSegmentIfUnpinned removes a tracked segment only when no live snapshot
// pins it. It returns false with no error when the segment is absent or still
// pinned.
func (m *Manager) RemoveSegmentIfUnpinned(id uint32) (bool, error) {
	if m == nil {
		return false, nil
	}
	m.mu.Lock()
	if m.closing {
		m.mu.Unlock()
		return false, nil
	}
	f, ok := m.files[id]
	if !ok {
		m.mu.Unlock()
		return false, nil
	}
	if f.RefCount.Load() != 0 {
		m.mu.Unlock()
		return false, nil
	}
	identity, parentToClose, err := m.prepareRetirementIdentityLocked(f)
	if err != nil {
		m.mu.Unlock()
		return false, errors.Join(err, closeRetirementParent(parentToClose))
	}
	lease, err := m.stableDeleteLease(f)
	if errors.Is(err, ErrFilePinned) {
		m.mu.Unlock()
		if f.IsZombie.Load() {
			m.startZombieRetry(f)
		}
		return false, nil
	}
	if err != nil {
		complete, reconcileErr := m.reconcileRetiredSegmentLocked(f, err)
		m.mu.Unlock()
		if complete != nil {
			// This owner observes an already absent file, not a new unlink.
			return false, complete()
		}
		return false, reconcileErr
	}
	if err := validateRetirementPath(f, identity); err != nil {
		abortStableDeleteLease(lease)
		m.mu.Unlock()
		return false, err
	}
	m.retainSegmentForDeletionLocked(f)
	m.retryWorkers.Add(1)
	m.mu.Unlock()
	// Preserve the admitted-attempt result even when physical removal fails.
	return true, m.finishDirectSegmentDeletion(f, identity, lease)
}

// RemoveUnpinnedZombies synchronously removes any tracked zombie segments that
// currently have zero snapshot references and no remaining stable-pin blockers.
// Zombies still pinned by another live Snapshot or identity pin are left
// untouched without blocking. If a concurrent deletion worker has already
// admitted a zombie, RemoveUnpinnedZombies waits for that bounded unlink
// attempt to complete so callers observe the completed unlink on return.
func (m *Manager) RemoveUnpinnedZombies() error {
	if m == nil || m.closingAtomic.Load() {
		return nil
	}
	m.mu.Lock()
	if m.closing || m.retiredCount == 0 {
		m.mu.Unlock()
		return nil
	}
	var candidates []uint32
	var inFlight []chan struct{}
	for id, f := range m.files {
		if f == nil || !f.IsZombie.Load() || f.RefCount.Load() != 0 {
			continue
		}
		if f.deletionAdmissions > 0 {
			if f.deletionDone == nil {
				f.deletionDone = make(chan struct{})
			}
			inFlight = append(inFlight, f.deletionDone)
			continue
		}
		candidates = append(candidates, id)
	}
	m.mu.Unlock()

	var firstErr error
	for _, id := range candidates {
		removed, err := m.RemoveSegmentIfUnpinned(id)
		if err != nil && firstErr == nil {
			firstErr = err
		}
		if removed {
			continue
		}
		// If a racing retry worker admitted deletion between our snapshot and
		// RemoveSegmentIfUnpinned, await that bounded unlink so it finishes
		// before RemoveUnpinnedZombies returns.
		m.mu.Lock()
		if !m.closing {
			if f := m.files[id]; f != nil && f.IsZombie.Load() && f.RefCount.Load() == 0 && f.deletionAdmissions > 0 {
				if f.deletionDone == nil {
					f.deletionDone = make(chan struct{})
				}
				inFlight = append(inFlight, f.deletionDone)
			}
		}
		m.mu.Unlock()
	}
	for _, done := range inFlight {
		<-done
	}
	if len(inFlight) > 0 && !m.closingAtomic.Load() {
		// Re-check once in case an awaited worker aborted a transient attempt
		// on a segment that is now unpinned.
		m.mu.Lock()
		var retryIDs []uint32
		if !m.closing && m.retiredCount > 0 {
			for id, f := range m.files {
				if f != nil && f.IsZombie.Load() && f.RefCount.Load() == 0 && f.deletionAdmissions == 0 {
					retryIDs = append(retryIDs, id)
				}
			}
		}
		m.mu.Unlock()
		for _, id := range retryIDs {
			if _, err := m.RemoveSegmentIfUnpinned(id); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
}

// RemoveSegmentForce removes a segment without refcount checks.
// Intended for recovery cleanup before any snapshots are live.
func (m *Manager) RemoveSegmentForce(id uint32) error {
	m.mu.Lock()
	if m.closing {
		m.mu.Unlock()
		return nil
	}
	f, ok := m.files[id]
	if !ok {
		m.mu.Unlock()
		return nil
	}
	identity, parentToClose, err := m.prepareRetirementIdentityLocked(f)
	if err != nil {
		m.mu.Unlock()
		return errors.Join(err, closeRetirementParent(parentToClose))
	}
	lease, err := m.stableDeleteLease(f)
	if err != nil {
		complete, reconcileErr := m.reconcileRetiredSegmentLocked(f, err)
		m.mu.Unlock()
		if complete != nil {
			return complete()
		}
		return reconcileErr
	}
	if err := validateRetirementPath(f, identity); err != nil {
		abortStableDeleteLease(lease)
		m.mu.Unlock()
		return err
	}
	m.retainSegmentForDeletionLocked(f)
	m.retryWorkers.Add(1)
	m.mu.Unlock()
	return m.finishDirectSegmentDeletion(f, identity, lease)
}

// Fault injection wraps the supplied operation; stable deletion supplies its
// exact-root removal rather than reopening the diagnostic pathname.
var removeSegmentPath = func(path string, remove func(string) error) error { return remove(path) }

func segmentNamespaceResource(path string) durabilitycut.Resource {
	if filepath.Base(filepath.Dir(filepath.Clean(path))) == "leaf_vlog" {
		return durabilitycut.ResourceOuterLeaf
	}
	return durabilitycut.ResourceValueLog
}

func removeSegmentFileOnce(path string) (bool, error) {
	err := removeSegmentPath(path, os.Remove)
	if err == nil {
		return true, durabilitycut.EmitNamespace(durabilitycut.NamespaceUnlink, segmentNamespaceResource(path), filepath.Dir(path), path, "")
	}
	if os.IsNotExist(err) {
		return true, nil
	}
	return false, err
}

func removeSegmentFileWithRetry(path string) (bool, error) {
	const attempts = 40
	backoff := 25 * time.Millisecond
	var lastErr error
	for i := 0; i < attempts; i++ {
		removed, err := removeSegmentFileOnce(path)
		if removed {
			return true, err
		}
		if err == nil {
			return false, nil
		}
		lastErr = err
		// On non-Windows, or on the final retry attempt, stop retrying.
		if runtime.GOOS != "windows" || i >= attempts-1 {
			break
		}
		if !isWindowsSharingViolationError(err) {
			break
		}
		time.Sleep(backoff)
		if backoff < 200*time.Millisecond {
			backoff *= 2
		}
	}
	return false, lastErr
}

func removeSegmentFileOnceStable(path string, identity rootpublication.StableIdentity, stable bool, parent *os.File) (bool, error) {
	if stable {
		return removeStableSegmentFileOnce(path, identity, parent)
	}
	return removeSegmentFileOnce(path)
}

func removeSegmentFileWithRetryStable(path string, identity rootpublication.StableIdentity, parent *os.File) (bool, error) {
	const attempts = 40
	backoff := 25 * time.Millisecond
	var lastErr error
	for i := 0; i < attempts; i++ {
		removed, err := removeSegmentFileOnceStable(path, identity, true, parent)
		if removed {
			return true, err
		}
		if err == nil {
			return false, nil
		}
		lastErr = err
		if runtime.GOOS != "windows" || i >= attempts-1 || !isWindowsSharingViolationError(err) {
			break
		}
		time.Sleep(backoff)
		if backoff < 200*time.Millisecond {
			backoff *= 2
		}
	}
	return false, lastErr
}

func isWindowsSharingViolationError(err error) bool {
	if runtime.GOOS != "windows" || err == nil {
		return false
	}
	var pathErr *os.PathError
	if errors.As(err, &pathErr) && pathErr.Err != nil {
		err = pathErr.Err
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "sharing violation") || strings.Contains(msg, "used by another process")
}

type segmentInfo struct {
	id   uint32
	path string
}

func listSegments(dir string) ([]segmentInfo, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}

	segments := make([]segmentInfo, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		const prefix = "value-"
		const suffix = ".log"
		if len(name) <= len(prefix)+len(suffix) || !strings.HasPrefix(name, prefix) || !strings.HasSuffix(name, suffix) {
			continue
		}
		var (
			id uint32
			ok bool
		)
		core := name[len(prefix) : len(name)-len(suffix)]
		if len(core) == 0 {
			continue
		}
		if core[0] == 'l' {
			laneSeq := core[1:]
			dash := strings.IndexByte(laneSeq, '-')
			if dash <= 0 || dash >= len(laneSeq)-1 {
				continue
			}
			lane, err := strconv.ParseUint(laneSeq[:dash], 10, 32)
			if err != nil {
				continue
			}
			seq, err := strconv.ParseUint(laneSeq[dash+1:], 10, 32)
			if err != nil {
				continue
			}
			id, err = EncodeFileID(uint32(lane), uint32(seq))
			ok = err == nil
		} else {
			seq, parseErr := strconv.ParseUint(core, 10, 32)
			if parseErr != nil {
				continue
			}
			if seq > maxSegmentSeq {
				// Legacy segments use raw seq; skip ones that would collide with lane-encoded IDs.
				continue
			}
			id = page.ValueLogFileID(uint32(seq))
			ok = true
		}
		if !ok {
			continue
		}

		segments = append(segments, segmentInfo{
			id:   id,
			path: filepath.Join(dir, name),
		})
	}

	sort.Slice(segments, func(i, j int) bool {
		return segments[i].id < segments[j].id
	})
	return segments, nil
}
