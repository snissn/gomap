package pager

import (
	"errors" // Added import
	"fmt"
	"github.com/snissn/gomap/TreeDB/internal/retainedalloc"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/snissn/gomap/TreeDB/internal/durabilitycut"
	"github.com/snissn/gomap/TreeDB/internal/iterator"
	"github.com/snissn/gomap/TreeDB/internal/stableio"
	"github.com/snissn/gomap/TreeDB/page"
)

var (
	ErrPageOutOfBounds = errors.New("page index out of bounds") // Added declaration
	ErrFileSize        = errors.New("file size is not a multiple of page size")
	ErrReadOnly        = errors.New("pager is read-only")
)

// testHookTruncateAfterPageCount is a package-local scheduling barrier for
// proving that overlapping grow intents do not append stale page-count deltas.
var testHookTruncateAfterPageCount func(uint64)
var testHookReadOnlyAfterAdmission func(*os.File)
var testHookReadOnlyBeforeInitialize func(*os.File)

type chunkList struct {
	data [][]byte
}

type verifiedBitset struct {
	chunks [][]uint64
}

const verifiedChunkPages = 1 << 16 // 65536 pages per chunk (8KiB bitset)
const verifiedChunkWords = verifiedChunkPages / 64

const (
	internalRouteCacheSets = 8192
	internalRouteCacheMask = internalRouteCacheSets - 1
)

// InternalRouteEntry holds an immutable, key-agnostic, GC-friendly routing
// table decoded from a verified B+Tree internal page whose children are all
// pager page IDs (ChildRefPage). All slices are owned copies and never
// reference mmap memory.
type InternalRouteEntry struct {
	PageID         uint64
	Prefix         []byte
	SuffixData     []byte
	SuffixEnds     []uint16
	Children       []uint64
	FenceLow       []byte
	FenceHigh      []byte
	HasFenceBounds bool
}

type internalRouteSet struct {
	ways     [2]atomic.Pointer[InternalRouteEntry]
	ghostTag atomic.Uint64 // last missed pageID+1 (0 = empty) for 2-hit anti-thrash admission
	victim   atomic.Uint32 // toggles replacement way when both ways are full
}

type internalRouteCache [internalRouteCacheSets]internalRouteSet

func internalRouteSlot(pageID uint64) uint64 {
	return ((pageID * 11400714819323198485) >> 51) & internalRouteCacheMask
}

type OpenOptions struct {
	// MmapPopulate enables MAP_POPULATE on Linux to pre-fault page tables for
	// mmapped index chunks (best-effort; ignored on non-Linux).
	MmapPopulate bool
	// PrefetchOnRead enables best-effort read-side prefetch support (madvise
	// WILLNEED). Callers can trigger prefetch explicitly via PrefetchPage.
	PrefetchOnRead bool
}

type prefetchBitset struct {
	words []uint64
}

// Pager manages the index.db file using chunked mmap.
type Pager struct {
	readOnlyCleanup ReadOnlyCleanupError
	// ownedFileMetadata is an already-admitted producer contribution, transferred
	// with the exact child file. It survives failed physical disposal.
	ownedFileMetadata       *retainedalloc.Owner
	ownedFileCharge         uint64
	ownedFileCloseAttempted bool
	ownedFileCloseErr       error
	file                    *os.File
	chunks                  [][]byte
	mappings                []mappingOwner
	closeWork               physicalCloseState
	atomicChunks            atomic.Pointer[chunkList] // Lock-free view for Get
	chunkSize               int64
	numPages                atomic.Uint64 // The number of pages logically allocated
	// durableFileSize is the file length covered by a completed file-wide
	// durability fence. Sparse range durability is restricted to this prefix.
	durableFileSize atomic.Int64
	dirtyMu         sync.Mutex // serializes GetForWrite dirtyChunks.set under p.mu.RLock (lock order: p.mu -> p.dirtyMu)
	dirtyChunks     dirtyChunkBits
	// Browser-only lock serializes buffered writes and physical retirement.
	mappingIO  mappedWritebackMutex
	closing    bool
	mu         sync.RWMutex
	allocMu    sync.Mutex
	path       string
	readOnly   bool
	memoryOnly bool
	// pageIDBase gives private overlay pagers a disjoint logical ID namespace.
	// IDs below the base are read through fallback and are never writable here.
	pageIDBase         uint64
	fallback           *Pager
	primaryBanks       atomic.Pointer[Pager]
	metadataReadMu     sync.RWMutex
	immutableReadRoots primaryReadRootTableV6 // Single accountable address/custody index.
	verified           atomic.Pointer[verifiedBitset]
	verifyOnRead       atomic.Bool
	internalRoutes     atomic.Pointer[internalRouteCache]

	growMu       sync.Mutex
	growStopOnce sync.Once
	growStop     chan struct{}
	growWake     chan struct{}
	growDone     chan struct{}
	growTarget   atomic.Int64 // byte capacity target (aligned to chunkSize by grower)

	syncConcurrency atomic.Int32

	mmapPopulate   bool
	prefetchOnRead bool
	prefetched     atomic.Pointer[prefetchBitset]
}

// WithStableResourceFile calls fn with the exact index handle owned by this
// pager while preventing concurrent close. The handle is callback-scoped;
// callers that need to retain it must duplicate it before fn returns.
func (p *Pager) WithStableResourceFile(fn func(*os.File) error) error {
	if p == nil || fn == nil {
		return errors.New("pager: stable resource file unavailable")
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.file == nil || p.memoryOnly {
		return errors.New("pager: stable resource file unavailable")
	}
	return fn(p.file)
}

// Open opens the pager at the given path.
// If the file doesn't exist, it creates it.
// chunkSize determines the size of each mmap region.
func Open(path string, chunkSize int64) (*Pager, error) {
	return OpenWithOptions(path, chunkSize, OpenOptions{})
}

// NewOverlay returns an in-memory private pager with a disjoint logical page
// namespace. It is intended for speculative COW work whose pages are relocated
// into a durable pager only after publication validation succeeds.
func NewOverlay(chunkSize int64, pageIDBase uint64, fallback *Pager) (*Pager, error) {
	if chunkSize <= 0 || chunkSize%page.PageSize != 0 {
		return nil, fmt.Errorf("pager: overlay chunk size must be a positive multiple of %d", page.PageSize)
	}
	if pageIDBase == 0 {
		return nil, errors.New("pager: overlay page id base must be non-zero")
	}
	if fallback == nil {
		return nil, errors.New("pager: overlay fallback is required")
	}
	p := &Pager{
		chunkSize:  chunkSize,
		memoryOnly: true,
		pageIDBase: pageIDBase,
		fallback:   fallback,
	}
	p.syncConcurrency.Store(1)
	p.verifyOnRead.Store(fallback.VerifyOnRead())
	p.prefetchOnRead = fallback.prefetchOnRead
	p.numPages.Store(pageIDBase)
	p.ensurePrefetchCapacityLocked(0)
	p.ensureVerifiedCapacityLocked(0)
	p.atomicChunks.Store(&chunkList{data: nil})
	return p, nil
}

func (p *Pager) localPageID(pageID uint64) (uint64, bool) {
	if p == nil || pageID < p.pageIDBase {
		return 0, false
	}
	return pageID - p.pageIDBase, true
}

func (p *Pager) localPageCount(logicalCount uint64) uint64 {
	if logicalCount < p.pageIDBase {
		return 0
	}
	return logicalCount - p.pageIDBase
}

// OpenWithOptions opens the pager at the given path with optional mmap behavior
// controls (Linux-only flags may be ignored on other platforms).
func OpenWithOptions(path string, chunkSize int64, opts OpenOptions) (*Pager, error) {
	if chunkSize%page.PageSize != 0 {
		return nil, fmt.Errorf("chunk size must be a multiple of page size (%d)", page.PageSize)
	}
	if chunkSize%int64(os.Getpagesize()) != 0 {
		return nil, fmt.Errorf("chunk size must be a multiple of OS page size (%d)", os.Getpagesize())
	}
	if gran := mmapOffsetGranularity(); gran > 0 && chunkSize%gran != 0 {
		return nil, fmt.Errorf("chunk size must be a multiple of mmap allocation granularity (%d)", gran)
	}

	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0600)
	if err != nil {
		return nil, err
	}
	p := newFilePager(f, path, chunkSize, opts)
	if err := initializeFilePager(p, opts); err != nil {
		_ = p.Close()
		return nil, err
	}
	return p, nil
}

// OpenOwnedFileWithOptions consumes file immediately. diagnosticPath is used
// only for observations. If cleanup fails, the returned pager owns the exact
// remaining file/mappings and is disabled until Close completes.
func OpenOwnedFileWithOptions(file *os.File, diagnosticPath string, chunkSize int64, opts OpenOptions) (*Pager, error) {
	return openOwnedFile(file, diagnosticPath, chunkSize, opts, nil, 0)
}

// OpenOwnedFileWithMetadata consumes the same exact file and a pending capacity
// contribution admitted BEFORE its creation. Only successful physical Close
// clears the file/name aliases and refunds it. Failure returns the original
// Pager, retaining its first outcome and contribution without replay.
func OpenOwnedFileWithMetadata(file *os.File, diagnosticPath string, chunkSize int64, opts OpenOptions, owner *retainedalloc.Owner, charge uint64) (*Pager, error) {
	return openOwnedFile(file, diagnosticPath, chunkSize, opts, owner, charge)
}
func openOwnedFile(file *os.File, diagnosticPath string, chunkSize int64, opts OpenOptions, owner *retainedalloc.Owner, charge uint64) (*Pager, error) {
	if file == nil {
		return nil, fmt.Errorf("nil owned pager file")
	}
	p := newFilePager(file, diagnosticPath, chunkSize, opts)
	p.ownedFileMetadata, p.ownedFileCharge = owner, charge
	fail := func(err error) (*Pager, error) {
		if closeErr := p.Close(); closeErr != nil {
			return p, errors.Join(err, closeErr)
		}
		return nil, err
	}
	if chunkSize <= 0 {
		return fail(fmt.Errorf("chunk size must be positive"))
	}
	if chunkSize%page.PageSize != 0 {
		return fail(fmt.Errorf("chunk size must be a multiple of page size (%d)", page.PageSize))
	}
	if chunkSize%int64(os.Getpagesize()) != 0 {
		return fail(fmt.Errorf("chunk size must be a multiple of OS page size (%d)", os.Getpagesize()))
	}
	if gran := mmapOffsetGranularity(); gran > 0 && chunkSize%gran != 0 {
		return fail(fmt.Errorf("chunk size must be a multiple of mmap allocation granularity (%d)", gran))
	}

	if err := initializeFilePager(p, opts); err != nil {
		return fail(err)
	}
	return p, nil
}

func newFilePager(file *os.File, path string, chunkSize int64, opts OpenOptions) *Pager {
	p := &Pager{file: file, path: path, chunkSize: chunkSize, mmapPopulate: opts.MmapPopulate, prefetchOnRead: opts.PrefetchOnRead}
	p.syncConcurrency.Store(1)
	return p
}

// Both entry points use the same mapping/growth initialization. The caller
// determines the legacy or transferred-file failure ownership contract.
func initializeFilePager(p *Pager, opts OpenOptions) error {
	f, chunkSize := p.file, p.chunkSize
	if err := mmapAvailable(); err != nil {
		return err
	}

	info, err := f.Stat()
	if err != nil {
		return err
	}

	size := info.Size()
	durableSize := size

	p.durableFileSize.Store(durableSize)

	if size > 0 {
		// Align size to chunk size if needed
		if size%chunkSize != 0 {
			newSize := ((size / chunkSize) + 1) * chunkSize
			if err := f.Truncate(newSize); err != nil {
				return err
			}
			size = newSize
		}

		numChunks := size / chunkSize
		p.chunks = make([][]byte, numChunks)
		p.mappings = make([]mappingOwner, numChunks)
		p.ensurePrefetchCapacityLocked(int(numChunks))
		p.dirtyChunks.grow(int(numChunks))

		maxSpan := int64(maxMmapSpanChunks(chunkSize))
		for i := int64(0); i < numChunks; {
			span := numChunks - i
			if span > maxSpan {
				span = maxSpan
			}
			mapping, err := mapConstructor(f.Fd(), i*chunkSize, int(span*chunkSize), opts.MmapPopulate, false)
			if err != nil {
				return err
			}
			madviseChunk(mapping.data)
			p.mappings[i] = mapping
			for k := int64(0); k < span; k++ {
				p.chunks[i+k] = mapping.data[k*chunkSize : (k+1)*chunkSize]
				if k > 0 {
					p.mappings[i+k] = mappingOwner{subchunk: true}
				}
			}
			i += span
		}

		p.atomicChunks.Store(&chunkList{data: p.chunks})

		// Initial guess for numPages (will be corrected by DB recovery)
		p.numPages.Store(uint64(size / page.PageSize))

		// Initialize verified bitset
		p.ensureVerifiedCapacityLocked(p.numPages.Load())
	} else {
		// Initialize verified bitset (empty)
		p.ensurePrefetchCapacityLocked(0)
		p.ensureVerifiedCapacityLocked(0)
		p.atomicChunks.Store(&chunkList{data: nil})
	}

	p.startGrower()
	return nil
}

// OpenReadOnly opens an existing pager at path without modifying the underlying file.
//
// The returned pager does not support Alloc/GetForWrite/Write/Sync.
func OpenReadOnly(path string, chunkSize int64) (*Pager, error) {
	return OpenReadOnlyWithOptions(path, chunkSize, OpenOptions{})
}

func OpenReadOnlyWithOptions(path string, chunkSize int64, opts OpenOptions) (*Pager, error) {
	if chunkSize <= 0 || uint64(chunkSize) > uint64(^uint(0)>>1) {
		return nil, ErrFileSize
	}
	if chunkSize%page.PageSize != 0 {
		return nil, fmt.Errorf("chunk size must be a multiple of page size (%d)", page.PageSize)
	}
	if chunkSize%int64(os.Getpagesize()) != 0 {
		return nil, fmt.Errorf("chunk size must be a multiple of OS page size (%d)", os.Getpagesize())
	}
	if gran := mmapOffsetGranularity(); gran > 0 && chunkSize%gran != 0 {
		return nil, fmt.Errorf("chunk size must be a multiple of mmap allocation granularity (%d)", gran)
	}

	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	p, err := openReadOnlyOwnedFile(f, path, chunkSize, opts, -1)
	if err != nil && p != nil {
		// Legacy path callers return the error, so the original error ownership
		// seam must itself retain this exact partial pager. Do not require those
		// callers to recover a discarded second return value.
		p.readOnlyCleanup.cause, p.readOnlyCleanup.pager = err, p
		return nil, &p.readOnlyCleanup
	}
	return p, err
}

// ReadOnlyCleanupError retains the exact original pager after failed constructor
// cleanup. Keep the fatal error (including through wrapping) until process
// shutdown. Close observes the first failure without retrying uncertain cleanup.
// The receipt is embedded in that same pager; there is no replacement owner.
type ReadOnlyCleanupError struct {
	cause error
	pager *Pager
}

func (e *ReadOnlyCleanupError) Error() string {
	return "pager: fatal readonly cleanup: " + e.cause.Error()
}
func (e *ReadOnlyCleanupError) Unwrap() error { return e.cause }
func (e *ReadOnlyCleanupError) Close() error  { return e.cause }

// OpenReadOnlyOwnedFileWithMetadata consumes the already-held file only after
// admitting its complete pager/control backing at the caller's original owner.
// A returned non-nil pager on error retains an actual failed cleanup action;
// the caller must retain it and charge without replaying Close.
func OpenReadOnlyOwnedFileWithMetadata(f *os.File, path string, chunkSize int64, opts OpenOptions, owner *retainedalloc.Owner) (*Pager, uint64, bool, error) {
	if f == nil || owner == nil || chunkSize <= 0 || uint64(chunkSize) > uint64(^uint(0)>>1) || chunkSize%page.PageSize != 0 || chunkSize%int64(os.Getpagesize()) != 0 || (mmapOffsetGranularity() > 0 && chunkSize%mmapOffsetGranularity() != 0) {
		return nil, 0, false, ErrFileSize
	}
	info, err := f.Stat()
	if err != nil {
		return nil, 0, false, err
	}
	size := info.Size()
	if size < 0 || size%page.PageSize != 0 {
		return nil, 0, false, ErrFileSize
	}
	n := uint64(size / chunkSize)
	if size%chunkSize != 0 {
		n++
	}
	v := (uint64(size/page.PageSize) + verifiedChunkPages - 1) / verifiedChunkPages
	if n > uint64(^uint(0)>>1) || v > uint64(^uint(0)>>1) {
		return nil, 0, false, ErrFileSize
	}
	charge := retainedalloc.AllocationCharge(uint64(unsafe.Sizeof(Pager{}))) + retainedalloc.AllocationCharge(uint64(len(path))) + retainedalloc.AllocationCharge(uint64(unsafe.Sizeof(chunkList{}))) + retainedalloc.AllocationCharge(uint64(unsafe.Sizeof(verifiedBitset{}))) + retainedalloc.AllocationCharge(uint64(unsafe.Sizeof(prefetchBitset{}))) + retainedalloc.AllocationCharge(n*uint64(unsafe.Sizeof([]byte{}))) + retainedalloc.AllocationCharge(n*uint64(unsafe.Sizeof(mappingOwner{}))) + retainedalloc.AllocationCharge(((n+63)/64)*8) + retainedalloc.AllocationCharge(v*uint64(unsafe.Sizeof([]uint64{}))) + v*retainedalloc.AllocationCharge(verifiedChunkWords*8)
	if err = owner.AddPending(charge); err != nil {
		return nil, 0, false, err
	}
	if testHookReadOnlyAfterAdmission != nil {
		testHookReadOnlyAfterAdmission(f)
	}
	p, err := openReadOnlyOwnedFile(f, path, chunkSize, opts, size)
	if p == nil {
		owner.RemovePending(charge)
		charge = 0
	}
	return p, charge, true, err
}

func openReadOnlyOwnedFile(f *os.File, path string, chunkSize int64, opts OpenOptions, admittedSize int64) (*Pager, error) {
	p := &Pager{file: f, chunkSize: chunkSize, path: path, readOnly: true, mmapPopulate: opts.MmapPopulate, prefetchOnRead: opts.PrefetchOnRead}
	fail := func(err error) (*Pager, error) {
		if closeErr := p.Close(); closeErr != nil {
			return p, errors.Join(err, closeErr)
		}
		return nil, err
	}
	if testHookReadOnlyBeforeInitialize != nil {
		testHookReadOnlyBeforeInitialize(f)
	}
	if err := mmapAvailable(); err != nil {
		return fail(err)
	}

	info, err := f.Stat()
	if err != nil {
		return fail(err)
	}

	size := info.Size()
	// Admission used this exact extent to size every control backing. Refuse
	// an intervening growth before allocating any extent-dependent arrays.
	if admittedSize >= 0 && size != admittedSize {
		return fail(ErrFileSize)
	}
	if size < 0 || size%int64(page.PageSize) != 0 {
		return fail(ErrFileSize)
	}

	if size > 0 {
		numChunks := size / chunkSize
		if size%chunkSize != 0 {
			numChunks++
		}
		if uint64(numChunks) > uint64(^uint(0)>>1) {
			return fail(ErrFileSize)
		}
		p.chunks = make([][]byte, numChunks)
		p.mappings = make([]mappingOwner, numChunks)
		p.ensurePrefetchCapacityLocked(int(numChunks))

		maxSpan := int64(maxMmapSpanChunks(chunkSize))
		fullChunks := size / chunkSize
		for i := int64(0); i < numChunks; {
			offset := i * chunkSize
			if i < fullChunks && maxSpan > 1 {
				span := fullChunks - i
				if span > maxSpan {
					span = maxSpan
				}
				mapping, err := mapConstructor(f.Fd(), offset, int(span*chunkSize), opts.MmapPopulate, true)
				if err != nil {
					return fail(err)
				}
				madviseChunk(mapping.data)
				p.mappings[i] = mapping
				for k := int64(0); k < span; k++ {
					p.chunks[i+k] = mapping.data[k*chunkSize : (k+1)*chunkSize]
					if k > 0 {
						p.mappings[i+k] = mappingOwner{subchunk: true}
					}
				}
				i += span
				continue
			}
			length := int(chunkSize)
			remaining := size - offset
			if remaining < int64(length) {
				length = int(remaining)
			}
			mapping, err := mapConstructor(f.Fd(), offset, length, opts.MmapPopulate, true)
			data := mapping.data
			if err != nil {
				return fail(err)
			}
			madviseChunk(data)
			p.chunks[i] = data
			p.mappings[i] = mapping
			i++
		}

		p.atomicChunks.Store(&chunkList{data: p.chunks})
		p.numPages.Store(uint64(size / int64(page.PageSize)))
		p.ensureVerifiedCapacityLocked(p.numPages.Load())
	} else {
		p.ensurePrefetchCapacityLocked(0)
		p.ensureVerifiedCapacityLocked(0)
		p.atomicChunks.Store(&chunkList{data: nil})
	}

	return p, nil
}

func (p *Pager) ensureVerifiedCapacityLocked(numPages uint64) {
	needChunks := int((numPages + verifiedChunkPages - 1) / verifiedChunkPages)
	if needChunks <= 0 {
		if p.verified.Load() == nil {
			p.verified.Store(&verifiedBitset{chunks: nil})
		}
		return
	}

	cur := p.verified.Load()
	if cur != nil && len(cur.chunks) >= needChunks {
		return
	}

	var oldChunks [][]uint64
	if cur != nil {
		oldChunks = cur.chunks
	}

	newChunks := make([][]uint64, needChunks)
	copy(newChunks, oldChunks)
	for i := len(oldChunks); i < needChunks; i++ {
		newChunks[i] = make([]uint64, verifiedChunkWords)
	}
	p.verified.Store(&verifiedBitset{chunks: newChunks})
}

func (p *Pager) ensurePrefetchCapacityLocked(numChunks int) {
	if numChunks <= 0 {
		if p.prefetched.Load() == nil {
			p.prefetched.Store(&prefetchBitset{words: nil})
		}
		return
	}
	needWords := (numChunks + 63) / 64
	cur := p.prefetched.Load()
	if cur != nil && len(cur.words) >= needWords {
		return
	}
	next := make([]uint64, needWords)
	if cur != nil {
		// Prefetch bits are set via atomics; preserve them using atomic loads to
		// avoid races under -race.
		limit := len(cur.words)
		if limit > len(next) {
			limit = len(next)
		}
		for i := 0; i < limit; i++ {
			next[i] = atomic.LoadUint64(&cur.words[i])
		}
	}
	p.prefetched.Store(&prefetchBitset{words: next})
}

// IsVerified returns true if the page has passed CRC verification.
// Thread-safe (protected by p.mu in caller, or we can add internal locking if needed,
// but Pager methods usually hold lock).
// Currently Pager.Get holds RLock.
func (p *Pager) IsVerified(pageID uint64) bool {
	if p.immutableReadRoots.retention != nil {
		return p.isVerifiedRetained(pageID)
	}
	return p.isVerifiedPage(pageID)
}

func (p *Pager) isVerifiedRetained(pageID uint64) bool {
	p.metadataReadMu.RLock()
	defer p.metadataReadMu.RUnlock()
	return p.isVerifiedPage(pageID)
}

func (p *Pager) isVerifiedPage(pageID uint64) bool {
	if isPrimaryBankID(pageID) {
		if companion := p.primaryBanks.Load(); companion != nil {
			return companion.IsVerified(pageID - page.PrimaryBankNamespace)
		}
	}
	if pageID >= PrimaryReadRootLocalBaseV6 && pageID < page.PrimaryBankNamespace {
		_, ok := p.primaryReadRootImageV6(pageID)
		return ok
	}

	localID, local := p.localPageID(pageID)
	if !local {
		return p.fallback != nil && p.fallback.IsVerified(pageID)
	}
	pageID = localID
	vb := p.verified.Load()
	if vb == nil {
		return false
	}
	chunkIdx := int(pageID / verifiedChunkPages)
	if chunkIdx < 0 || chunkIdx >= len(vb.chunks) {
		return false
	}
	wordIdx := (pageID % verifiedChunkPages) / 64
	bit := uint64(1) << (pageID % 64)
	word := atomic.LoadUint64(&vb.chunks[chunkIdx][wordIdx])
	return (word & bit) != 0
}

// VerifyOnRead reports whether checksum verification should happen on every read.
func (p *Pager) VerifyOnRead() bool {
	return p.verifyOnRead.Load()
}

// SetVerifyOnRead enables or disables checksum verification on every read.
func (p *Pager) SetVerifyOnRead(always bool) {
	p.verifyOnRead.Store(always)
	if companion := p.primaryBanks.Load(); companion != nil {
		companion.SetVerifyOnRead(always)
	}
}

// MarkVerified marks a page as verified.
func (p *Pager) MarkVerified(pageID uint64) {
	if isPrimaryBankID(pageID) {
		if companion := p.primaryBanks.Load(); companion != nil {
			companion.MarkVerified(pageID - page.PrimaryBankNamespace)
			return
		}
	}
	if pageID >= PrimaryReadRootLocalBaseV6 && pageID < page.PrimaryBankNamespace {
		return
	}

	localID, local := p.localPageID(pageID)
	if !local {
		if p.fallback != nil {
			p.fallback.MarkVerified(pageID)
		}
		return
	}
	pageID = localID
	if p.immutableReadRoots.retention != nil {
		p.metadataReadMu.RLock()
		defer p.metadataReadMu.RUnlock()
		vb := p.verified.Load()
		if vb == nil || pageID/verifiedChunkPages >= uint64(len(vb.chunks)) {
			return
		}
	}
	for {
		vb := p.verified.Load()
		if vb == nil {
			p.mu.Lock()
			p.ensureVerifiedCapacityLocked(pageID + 1)
			p.mu.Unlock()
			continue
		}
		chunkIdx := int(pageID / verifiedChunkPages)
		if chunkIdx < 0 || chunkIdx >= len(vb.chunks) {
			p.mu.Lock()
			p.ensureVerifiedCapacityLocked(pageID + 1)
			p.mu.Unlock()
			continue
		}

		wordIdx := (pageID % verifiedChunkPages) / 64
		bit := uint64(1) << (pageID % 64)
		addr := &vb.chunks[chunkIdx][wordIdx]
		for {
			old := atomic.LoadUint64(addr)
			if old&bit != 0 {
				return
			}
			if atomic.CompareAndSwapUint64(addr, old, old|bit) {
				return
			}
		}
	}
}

// MarkUnverified marks a page as unverified (dirty/reused).
func (p *Pager) MarkUnverified(pageID uint64) {
	if isPrimaryBankID(pageID) {
		if companion := p.primaryBanks.Load(); companion != nil {
			companion.MarkUnverified(pageID - page.PrimaryBankNamespace)
			return
		}
	}
	if pageID >= PrimaryReadRootLocalBaseV6 && pageID < page.PrimaryBankNamespace {
		return
	}

	localID, local := p.localPageID(pageID)
	if !local {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.markUnverifiedLocked(localID)
}

func (p *Pager) markUnverifiedLocked(pageID uint64) {
	p.invalidateInternalRouteLocal(p.pageIDBase + pageID)
	p.ensureVerifiedCapacityLocked(pageID + 1)
	vb := p.verified.Load()
	if vb == nil {
		return
	}
	chunkIdx := int(pageID / verifiedChunkPages)
	if chunkIdx < 0 || chunkIdx >= len(vb.chunks) {
		return
	}
	wordIdx := (pageID % verifiedChunkPages) / 64
	bit := uint64(1) << (pageID % 64)
	addr := &vb.chunks[chunkIdx][wordIdx]
	for {
		old := atomic.LoadUint64(addr)
		if old&bit == 0 {
			return
		}
		if atomic.CompareAndSwapUint64(addr, old, old&^bit) {
			return
		}
	}
}

// SetPageCount updates the logical page count.
// Should be called by the DB layer after recovery.
func (p *Pager) SetPageCount(count uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if count < p.pageIDBase {
		count = p.pageIDBase
	}
	p.ClearInternalRouteCache()
	p.numPages.Store(count)
	p.ensureVerifiedCapacityLocked(p.localPageCount(count))
}

// PageCount returns the current logical number of pages.
func (p *Pager) PageCount() uint64 {
	return p.numPages.Load()
}

// Close closes the pager and unmaps memory.
func (p *Pager) Close() error {
	p.ClearInternalRouteCache()
	return p.closeOrdinaryPhysical()
}

// Truncate resizes the file to the specified number of pages.
// Safety: Shrinking is forbidden. Only growing is allowed.
func (p *Pager) Truncate(targetPages uint64) error {
	if p.readOnly {
		return ErrReadOnly
	}
	currentPages := p.numPages.Load()
	if testHookTruncateAfterPageCount != nil {
		testHookTruncateAfterPageCount(currentPages)
	}
	if targetPages < currentPages {
		return fmt.Errorf("truncation (shrinking) is forbidden: current %d, target %d", currentPages, targetPages)
	}
	p.ClearInternalRouteCache()
	return p.GrowTo(targetPages)
}

// GrowTo ensures the pager contains at least targetPages pages.
func (p *Pager) GrowTo(targetPages uint64) error {
	if p.readOnly {
		return ErrReadOnly
	}
	if targetPages <= p.numPages.Load() {
		return nil
	}
	p.allocMu.Lock()
	defer p.allocMu.Unlock()
	currentPages := p.numPages.Load()
	if targetPages <= currentPages {
		return nil
	}

	diff := int(targetPages - currentPages)
	_, err := p.allocLocked(diff)
	return err
}

// Alloc allocates `count` new pages and returns the ID of the first one.
// It grows the file if necessary.
func (p *Pager) Alloc(count int) (uint64, error) {
	if p.readOnly {
		return 0, ErrReadOnly
	}
	p.allocMu.Lock()
	defer p.allocMu.Unlock()
	return p.allocLocked(count)
}

func (p *Pager) allocLocked(count int) (uint64, error) {
	if count < 0 {
		return 0, fmt.Errorf("pager: negative allocation")
	}
	start := p.numPages.Load()
	if uint64(count) > ^uint64(0)-start {
		return 0, fmt.Errorf("pager: page count overflow")
	}

	target := start + uint64(count)
	// Ordinary logical allocation reuses the same guarded count install when
	// every containing backing already covers the target. No Growth is created.
	if ready, err := p.installCountWithinCapacity(target); ready || err != nil {
		if err != nil {
			return 0, err
		}
		p.maybeSchedulePreGrow(int64(p.localPageCount(target)) * page.PageSize)
		return start, nil
	}
	g, _, e := NewGrowthForPager(p, start+uint64(count), nil)
	if e != nil {
		return 0, e
	}
	for {
		done, e := g.stepLocked(p, nil, 0, 0, nil)
		if e == ErrGrowthStale {
			g, _, e = NewGrowthForPager(p, start+uint64(count), nil)
			if e != nil {
				return 0, e
			}
			continue
		}
		if e != nil {
			return 0, e
		}
		if done {
			break
		}
	}
	p.maybeSchedulePreGrow(int64(p.localPageCount(start+uint64(count))) * page.PageSize)
	return start, nil
}

// markUnverifiedFastRLocked clears the verified bit for localID when the
// verified bitset already covers localID. Callers hold p.mu.RLock and fall back
// to markUnverifiedLocked under p.mu.Lock when capacity must grow.
func (p *Pager) markUnverifiedFastRLocked(localID uint64) bool {
	vb := p.verified.Load()
	if vb == nil {
		return false
	}
	chunkIdx := int(localID / verifiedChunkPages)
	if chunkIdx < 0 || chunkIdx >= len(vb.chunks) {
		return false
	}
	wordIdx := (localID % verifiedChunkPages) / 64
	bit := uint64(1) << (localID % 64)
	addr := &vb.chunks[chunkIdx][wordIdx]
	for {
		old := atomic.LoadUint64(addr)
		if old&bit == 0 {
			return true
		}
		if atomic.CompareAndSwapUint64(addr, old, old&^bit) {
			return true
		}
	}
}

// GetForWrite returns the byte slice for the given page ID and marks the chunk dirty.
func (p *Pager) GetForWrite(pageID uint64) ([]byte, error) {
	if isPrimaryBankID(pageID) {
		if companion := p.primaryBanks.Load(); companion != nil {
			return companion.GetForWrite(pageID - page.PrimaryBankNamespace)
		}
	}
	if p.readOnly {
		return nil, ErrReadOnly
	}
	// Fast path: when the verified bitset and dirty chunk bitmap already cover
	// the target page (the steady-state case), serve the write view under RLock
	// + dirtyMu without taking the exclusive pager lock. This prevents writers
	// from stalling behind concurrent msync/WithStableResourceFile RLock holders.
	p.mu.RLock()
	if p.closing {
		p.mu.RUnlock()
		return nil, os.ErrClosed
	}
	localID, local := p.localPageID(pageID)
	if !local || pageID >= p.numPages.Load() {
		p.mu.RUnlock()
		return nil, ErrPageOutOfBounds
	}
	byteOffset := int64(localID) * int64(page.PageSize)
	chunkIdx := int(byteOffset / p.chunkSize)
	offsetInChunk := byteOffset % p.chunkSize
	if chunkIdx >= len(p.chunks) {
		p.mu.RUnlock()
		return nil, ErrPageOutOfBounds
	}
	if chunkIdx/64 < len(p.dirtyChunks.words) && p.markUnverifiedFastRLocked(localID) {
		p.invalidateInternalRouteLocal(pageID)
		p.dirtyMu.Lock()
		p.dirtyChunks.set(chunkIdx)
		p.dirtyMu.Unlock()
		chunk := p.chunks[chunkIdx]
		p.mu.RUnlock()
		return chunk[offsetInChunk : offsetInChunk+page.PageSize], nil
	}
	p.mu.RUnlock()

	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closing {
		return nil, os.ErrClosed
	}

	localID, local = p.localPageID(pageID)
	if !local || pageID >= p.numPages.Load() {
		return nil, ErrPageOutOfBounds
	}

	p.markUnverifiedLocked(localID) // Invalidate cache

	byteOffset = int64(localID) * int64(page.PageSize)
	chunkIdx = int(byteOffset / p.chunkSize)
	offsetInChunk = byteOffset % p.chunkSize

	if chunkIdx >= len(p.chunks) {
		return nil, ErrPageOutOfBounds
	}

	p.dirtyChunks.set(chunkIdx)

	chunk := p.chunks[chunkIdx]
	return chunk[offsetInChunk : offsetInChunk+page.PageSize], nil
}

// Get returns the byte slice for the given page ID.
// CAUTION: The returned slice points directly to mmapped memory.
// Do not hold references to it after closing the pager.
func (p *Pager) Get(pageID uint64) ([]byte, error) {
	if pageID < PrimaryReadRootLocalBaseV6 && pageID >= p.pageIDBase && p.immutableReadRoots.retention == nil {
		return p.getLocalMapping(pageID, pageID-p.pageIDBase)
	}
	data, _, err := p.GetWithWork(pageID, nil)
	return data, err
}

// GetWithWork admits the actual mapping owner, page limit and chunk slot before
// reading them. The returned view belongs only to the caller's guarded cut.
// Ordinary nil work uses exactly the same mapping/fallback implementation.
func (p *Pager) GetWithWork(pageID uint64, work *iterator.OrdinalScanWork) ([]byte, bool, error) {
	if ok, err := pagerReserve(work, 3, 512); !ok || err != nil {
		return nil, false, err
	}
	return p.getWithWork(pageID, work)
}

func (p *Pager) getWithWork(pageID uint64, work *iterator.OrdinalScanWork) ([]byte, bool, error) {
	if isPrimaryBankID(pageID) {
		if companion := p.primaryBanks.Load(); companion != nil {
			return companion.GetWithWork(pageID-page.PrimaryBankNamespace, work)
		}
		// A speculative overlay borrows read authority from its retained source
		// pager. It has no bank write or allocation authority of its own.
		if p.fallback != nil {
			return p.fallback.GetWithWork(pageID, work)
		}
		return nil, false, ErrPageOutOfBounds
	}
	if pageID >= PrimaryReadRootLocalBaseV6 && pageID < page.PrimaryBankNamespace {
		if ok, err := pagerReserve(work, 1, 64); !ok || err != nil {
			return nil, ok, err
		}
		value, ok := p.primaryReadRootImageV6(pageID)
		if !ok {
			return nil, false, ErrPageOutOfBounds
		}
		return value, true, nil
	}
	localID, local := p.localPageID(pageID)
	if !local {
		if p.fallback != nil {
			return p.fallback.GetWithWork(pageID, work)
		}
		return nil, false, ErrPageOutOfBounds
	}
	// Optimization: Lock-free read path
	// p.numPages is atomic. p.atomicChunks is atomic.
	// We read chunks THEN numPages to ensure if numPages says OK, chunks must be ready.
	// Wait, earlier I said "Alloc MUST update chunks first, THEN numPages".
	// So Reader must read numPages first?
	// If reader reads numPages=100.
	// Then reads chunks. If chunks hasn't been updated yet?
	// Impossible if Alloc updates chunks BEFORE numPages.
	// So Reader reads numPages -> 100.
	// Alloc updated chunks (len=10) -> numPages=100.
	// Reader reads chunks -> len=10. OK.
	// What if reader reads chunks first?
	// Reader reads chunks (len=10).
	// Reader reads numPages (100).
	// If chunkIdx=9, OK.
	// So order in Reader doesn't strictly matter as long as bounds check uses the loaded chunks len.

	if p.immutableReadRoots.retention != nil {
		p.metadataReadMu.RLock()
		defer p.metadataReadMu.RUnlock()
	}
	data, err := p.getLocalMapping(pageID, localID)
	return data, err == nil, err
}

// getLocalMapping reads one original local DATA mapping after routing and any
// required metadata guard. Both finite and ordinary calls share this lookup.
func (p *Pager) getLocalMapping(pageID, localID uint64) ([]byte, error) {
	limit := p.numPages.Load()
	if pageID >= limit {
		return nil, ErrPageOutOfBounds
	}

	byteOffset := int64(localID) * int64(page.PageSize)
	chunkIdx := int(byteOffset / p.chunkSize)
	offsetInChunk := byteOffset % p.chunkSize

	cl := p.atomicChunks.Load()
	if cl == nil {
		return nil, ErrPageOutOfBounds
	}
	chunks := cl.data

	if chunkIdx >= len(chunks) {
		return nil, ErrPageOutOfBounds
	}

	chunk := chunks[chunkIdx]
	return chunk[offsetInChunk : offsetInChunk+page.PageSize], nil
}

// PrefetchPage issues a best-effort prefetch hint for the chunk containing
// pageID. It is safe for concurrent use.
func (p *Pager) PrefetchPage(pageID uint64) {
	if isPrimaryBankID(pageID) {
		if companion := p.primaryBanks.Load(); companion != nil {
			companion.PrefetchPage(pageID - page.PrimaryBankNamespace)
			return
		}
	}
	localID, local := p.localPageID(pageID)
	if !local {
		if p.fallback != nil {
			p.fallback.PrefetchPage(pageID)
		}
		return
	}
	if !p.prefetchOnRead {
		return
	}
	if p.immutableReadRoots.retention != nil {
		p.metadataReadMu.RLock()
		defer p.metadataReadMu.RUnlock()
	}
	limit := p.numPages.Load()
	if pageID >= limit {
		return
	}

	byteOffset := int64(localID) * int64(page.PageSize)
	chunkIdx := int(byteOffset / p.chunkSize)
	if chunkIdx < 0 {
		return
	}

	cl := p.atomicChunks.Load()
	if cl == nil {
		return
	}
	chunks := cl.data
	if chunkIdx >= len(chunks) {
		return
	}
	p.prefetchChunkOnce(chunkIdx, chunks[chunkIdx])
}

func (p *Pager) prefetchChunkOnce(chunkIdx int, data []byte) {
	if !p.prefetchOnRead || chunkIdx < 0 {
		return
	}
	bits := p.prefetched.Load()
	if bits == nil || len(bits.words) == 0 {
		return
	}
	wordIdx := chunkIdx / 64
	bit := uint64(1) << uint(chunkIdx%64)
	if wordIdx >= len(bits.words) {
		return
	}
	for {
		cur := atomic.LoadUint64(&bits.words[wordIdx])
		if cur&bit != 0 {
			return
		}
		if atomic.CompareAndSwapUint64(&bits.words[wordIdx], cur, cur|bit) {
			madviseWillNeedChunk(data)
			return
		}
	}
}

// SetSyncConcurrency configures how many goroutines may msync dirty chunks
// in parallel. Values <= 0 default to 1.
func (p *Pager) SetSyncConcurrency(n int) {
	if n <= 0 {
		n = 1
	}
	p.syncConcurrency.Store(int32(n))
}

// ReadPage returns a copy of the page data.
// Safe for concurrent use including checksum verification.
func (p *Pager) ReadPage(pageID uint64) ([]byte, error) {
	src, err := p.Get(pageID)
	if err != nil {
		return nil, err
	}
	dst := make([]byte, len(src))
	copy(dst, src)
	return dst, nil
}

// Write copies data into the page.
// The data slice must be exactly PageSize bytes (or less, but we usually write full pages).
func (p *Pager) Write(pageID uint64, data []byte) error {
	_, err := p.WriteWithWork(pageID, data, nil)
	return err
}

// FlushDirtyChunksFrom synchronously writes dirty memory-map chunks at or
// above firstChunk to the backing file without issuing a file sync. Lower
// chunks remain dirty for a later Sync at the durability boundary.
func (p *Pager) FlushDirtyChunksFrom(firstChunk int) error {
	if firstChunk < 0 {
		firstChunk = 0
	}
	return p.syncDirtyChunks(false, firstChunk)
}

// Sync makes mapped writes durable through the backing file, with explicit
// mapped-range flushes where required by the platform.
func (p *Pager) Sync() error {
	return p.syncDirtyChunks(true, 0)
}

// SyncIndexData is the production index-publication data barrier. It performs
// the same durable pager sync as Sync while exposing the named before/after
// boundary used by the power-loss oracle. Meta-page syncs continue to use Sync
// and therefore are not mislabeled as pre-publication index-data barriers.
func (p *Pager) SyncIndexData() error {
	_, err := p.syncDirtyChunksWithFileWork(true, 0, nil, nil, true, 0, 0)
	return err
}

// SyncIndexDataWithStableFile is the index-publication data barrier bound to
// an exact retained index handle. While the pager is live it claims dirty mmap
// chunks and syncs that handle, flushing mapped ranges where the platform
// requires it. After Pager.Close unmaps and closes the pager-owned descriptor,
// the retained handle still supplies the file
// durability fence required by an outstanding stable-resource token.
func (p *Pager) SyncIndexDataWithStableFile(file *os.File) error {
	_, err := p.SyncIndexDataWithStableFileWithWork(file, nil)
	return err
}

// Admission is bound to the actual dirty snapshot under mu. Refusal occurs
// before dirty detachment or durability observation; no prior writes are replayed.
func (p *Pager) SyncIndexDataWithStableFileWithWork(file *os.File, w *iterator.OrdinalScanWork) (bool, error) {
	return p.SyncIndexDataWithStableFileWithCallerControl(file, w, 0, 0)
}

// Caller controls were already reserved on this same grant. They contribute to
// fresh impossibility without charging the native snapshot a second time.
func (p *Pager) SyncIndexDataWithStableFileWithCallerControl(file *os.File, w *iterator.OrdinalScanWork, callerRecords, callerBytes uint64) (bool, error) {
	if file == nil {
		return false, errors.New("pager: stable index file unavailable")
	}
	return p.syncDirtyChunksWithFileWork(true, 0, file, w, true, callerRecords, callerBytes)
}

// SyncIndexDataWithStableFileAtPath preserves a capture's diagnostic identity
// after the original pager retires. Only the retained handle supplies authority;
// this path is never opened or used to rediscover a file.
func (p *Pager) SyncIndexDataWithStableFileAtPath(file *os.File, path string) error {
	_, err := p.syncIndexDataWithStableFileAtPath(file, path, nil, 0, 0)
	return err
}

func (p *Pager) syncIndexDataWithStableFileAtPath(file *os.File, path string, w *iterator.OrdinalScanWork, callerRecords, callerBytes uint64) (bool, error) {
	if file == nil {
		return false, errors.New("pager: stable index file unavailable")
	}
	return p.syncDirtyChunksWithFileWork(true, 0, file, w, true, callerRecords, callerBytes, path)
}

// p.mu must protect the mapped directory. Native memory mappings already
// back the file even if retired; a retired buffered browser chunk did not.
func (p *Pager) syncDirtyChunk(idx int) error {
	if idx >= len(p.chunks) || len(p.chunks[idx]) == 0 {
		if bufferedMappedWriteback {
			return fmt.Errorf("pager: buffered dirty chunk %d retired before writeback", idx)
		}
		return nil
	}
	return syncMappedRange(p.file, int64(idx)*p.chunkSize, p.chunks[idx])
}

func (p *Pager) syncDirtyChunks(syncFile bool, firstChunk int) error {
	return p.syncDirtyChunksWithFile(syncFile, firstChunk, nil)
}

func (p *Pager) syncDirtyChunksWithFile(syncFile bool, firstChunk int, syncTarget *os.File) error {
	_, err := p.syncDirtyChunksWithFileWork(syncFile, firstChunk, syncTarget, nil, false, 0, 0)
	return err
}

// A nil internal target selects the pager-owned file under mu. Public retained-
// handle entry points reject nil rather than borrowing the ordinary authority.
func (p *Pager) syncDirtyChunksWithFileWork(syncFile bool, firstChunk int, syncTarget *os.File, w *iterator.OrdinalScanWork, indexCut bool, callerRecords, callerBytes uint64, indexPath ...string) (done bool, err error) {
	if p.readOnly {
		return false, ErrReadOnly
	}
	if p.memoryOnly {
		return true, nil
	}
	p.mappingIO.Lock()
	defer p.mappingIO.Unlock()
	p.mu.Lock()
	if bufferedMappedWriteback && p.closing {
		p.mu.Unlock()
		return false, errors.New("pager: buffered index is closing")
	}
	path := p.path
	if len(indexPath) != 0 {
		path = indexPath[0]
	}
	// takeFrom scans the actual dirty word span, writes selected membership,
	// allocates its owned ordinal snapshot, then rechecks range hints. Include
	// the restoration path and the ordinary parallel worker/channel control.
	n := uint64(p.dirtyChunks.count)
	span := uint64(p.dirtyChunks.high - p.dirtyChunks.low)
	concurrency := int(p.syncConcurrency.Load())
	workers := min(uint64(max(1, concurrency)), n)
	records := uint64(5) + 4*span + 5*n + workers
	traffic := uint64(4096) + 128*span + 256*n + 1024*workers
	if bufferedMappedWriteback {
		// Unlike mmap, draining a buffered chunk copies the file bytes across
		// the Go/JS boundary. Charge the conservative whole dirty extent.
		traffic += n * uint64(p.chunkSize)
	}
	if indexCut {
		traffic += uint64(len(path))*8 + 2048
	}
	if syncFile {
		if syncTarget == nil {
			syncTarget = p.file
		}
		if syncTarget == nil {
			p.mu.Unlock()
			return false, errors.New("pager: sync file unavailable")
		}
		// Dup owns one os.File/name, two identity/extent Stats and cleanup.
		// Charge all fixed custody work before its allocation or side effects.
		records += 8
		traffic += 4096 + 8*uint64(len(syncTarget.Name()))
	}
	if err := pagerCallerMinimum(w, records, traffic, callerRecords, callerBytes); err != nil {
		p.mu.Unlock()
		return false, err
	}
	if ok, err := pagerReserve(w, records, traffic); !ok || err != nil {
		p.mu.Unlock()
		return false, err
	}
	var owned *os.File
	var coveredExtent int64
	var toSync []int
	if syncFile {
		owned, err = stableio.DuplicateFile(syncTarget, syncTarget.Name())
		if err != nil {
			p.mu.Unlock()
			return false, err
		}
	}
	// The call owns the uncancellable barrier and descriptor until it returns,
	// even when Close concurrently disposes the pager's original ownership.
	defer func() {
		if owned != nil {
			if closeErr := owned.Close(); closeErr != nil {
				err = errors.Join(err, fmt.Errorf("pager: close sync duplicate: %w", closeErr))
			}
		}
		if err != nil {
			p.mu.Lock()
			for _, idx := range toSync {
				// Union with newer dirt, but never resurrect mappings retired by Close.
				if idx < len(p.chunks) && len(p.chunks[idx]) != 0 && idx/64 < len(p.dirtyChunks.words) {
					p.dirtyChunks.set(idx)
				}
			}
			p.mu.Unlock()
			done = false
		}
	}()
	if owned != nil {
		info, statErr := owned.Stat()
		if statErr != nil {
			p.mu.Unlock()
			return false, statErr
		}
		if !info.Mode().IsRegular() {
			p.mu.Unlock()
			return false, errors.New("pager: sync target is not a regular file")
		}
		if p.file != nil && syncTarget != p.file {
			liveInfo, statErr := p.file.Stat()
			if statErr != nil {
				p.mu.Unlock()
				return false, statErr
			}
			if !os.SameFile(liveInfo, info) {
				p.mu.Unlock()
				return false, errors.New("pager: stable index file identity mismatch")
			}
		}
		// This pre-barrier prefix is conservative under concurrent later growth.
		// A retained handle after Close needs no surviving mapped directory.
		coveredExtent = info.Size()
	}
	// Duplication/validation failure above leaves dirty membership untouched.
	toSync = p.dirtyChunks.takeFrom(firstChunk)
	p.mu.Unlock()

	var syncErr error
	if indexCut {
		syncErr = durabilitycut.EmitStablePath(durabilitycut.BeforeIndexDataSync, durabilitycut.ResourceIndex, filepath.Dir(path), path, owned)
	}
	// Linux file-only sync never dereferences mappings: the duplicate carries
	// exact file custody without excluding allocations or page writes. Flush-
	// only and platforms with mapped-range fences retain mapping protection.
	mappedSync := !syncFile || mappedRangeSyncRequired()
	if mappedSync {
		p.mu.RLock()
	}

	// The file data barrier covers Linux mapped writes. Flush-only calls still
	// need msync, and other platforms retain their explicit mapped-write fence.
	if syncErr == nil && (!syncFile || mappedRangeSyncRequired()) {
		concurrency := int(p.syncConcurrency.Load())
		if concurrency <= 1 || len(toSync) <= 1 {
			for _, idx := range toSync {
				if err := p.syncDirtyChunk(idx); err != nil {
					syncErr = err
					break // Stop on first error
				}
			}
		} else {
			if concurrency > len(toSync) {
				concurrency = len(toSync)
			}
			var (
				wg    sync.WaitGroup
				jobs  = make(chan int)
				errCh = make(chan error, 1)
			)
			for i := 0; i < concurrency; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for idx := range jobs {
						if err := p.syncDirtyChunk(idx); err != nil {
							select {
							case errCh <- err:
							default:
							}
						}
					}
				}()
			}
			for _, idx := range toSync {
				jobs <- idx
			}
			close(jobs)
			wg.Wait()
			select {
			case syncErr = <-errCh:
			default:
			}
		}
	}

	// Release mapping protection before the blocking file sync barrier: owned is
	// an independently duplicated file descriptor and never dereferences p.chunks.
	if mappedSync {
		p.mu.RUnlock()
	}
	if syncErr == nil && syncFile {
		syncErr = syncPageFile(owned)
	}
	if syncErr == nil && indexCut {
		syncErr = durabilitycut.EmitStablePath(durabilitycut.AfterIndexDataSync, durabilitycut.ResourceIndex, filepath.Dir(path), path, owned)
	}
	if syncErr != nil {
		return false, syncErr
	}
	if syncFile {
		// Never claim a post-barrier Stat size, or let an older smaller attempt
		// lower a prefix already covered by another completed file barrier.
		for old := p.durableFileSize.Load(); old < coveredExtent; old = p.durableFileSize.Load() {
			if p.durableFileSize.CompareAndSwap(old, coveredExtent) {
				break
			}
		}
	}
	return true, nil
}

type syncPageRange struct {
	chunk int
	start int
	end   int
}

func alignDown(value, alignment int64) int64 {
	return value - value%alignment
}

func alignUp(value, alignment int64) int64 {
	if rem := value % alignment; rem != 0 {
		return value + alignment - rem
	}
	return value
}

func planSyncPageRanges(pageIDs []uint64, pageIDBase, pageCount uint64, chunkSize, granularity int64, chunkLengths []int) ([]syncPageRange, error) {
	if len(pageIDs) == 0 {
		return nil, nil
	}
	if granularity <= 0 {
		granularity = int64(os.Getpagesize())
	}
	ids := append([]uint64(nil), pageIDs...)
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	ranges := make([]syncPageRange, 0, len(ids))
	var previous uint64 = ^uint64(0)
	for _, pageID := range ids {
		if pageID == previous {
			continue
		}
		previous = pageID
		if pageID < pageIDBase || pageID >= pageCount {
			return nil, ErrPageOutOfBounds
		}
		localID := pageID - pageIDBase
		byteOffset := int64(localID) * int64(page.PageSize)
		chunk := int(byteOffset / chunkSize)
		if chunk < 0 || chunk >= len(chunkLengths) {
			return nil, ErrPageOutOfBounds
		}
		pageStart := byteOffset % chunkSize
		pageEnd := pageStart + int64(page.PageSize)
		start := alignDown(pageStart, granularity)
		end := alignUp(pageEnd, granularity)
		if end > int64(chunkLengths[chunk]) {
			end = int64(chunkLengths[chunk])
		}
		if start < 0 || start >= end || end > int64(chunkLengths[chunk]) {
			return nil, ErrPageOutOfBounds
		}
		n := len(ranges)
		if n > 0 && ranges[n-1].chunk == chunk && int(start) <= ranges[n-1].end {
			if int(end) > ranges[n-1].end {
				ranges[n-1].end = int(end)
			}
			continue
		}
		ranges = append(ranges, syncPageRange{chunk: chunk, start: int(start), end: int(end)})
	}
	return ranges, nil
}

// SyncPages durably synchronizes the named pages. Platforms that require an
// explicit mapped-view flush receive granularity-aligned ranges before the
// final file data-sync boundary. Linux fdatasync includes file-size metadata
// needed to retrieve appended pages; Darwin uses F_FULLFSYNC and Windows uses
// FlushFileBuffers after its mapped-view flush. Unsupported adapters fail
// closed.
// This method never promises that only the named bytes reach stable storage
// and deliberately leaves dirtyChunks unchanged so ordinary commit bookkeeping
// remains exact.
func (p *Pager) SyncPages(pageIDs []uint64) error {
	return p.SyncPagesWithStableFile(p.file, pageIDs)
}

// SyncPagesWithStableFile durably synchronizes the named mapped pages through
// an exact retained handle for this pager's file. The handle is validated
// against the live pager identity before any mapped-view or file barrier. This
// is the scoped primitive used for the durability-critical meta-page cut: it
// never reopens the diagnostic path and it fails closed on a rebound handle.
func (p *Pager) SyncPagesWithStableFile(file *os.File, pageIDs []uint64) error {
	_, err := p.SyncPagesWithStableFileWithWork(file, pageIDs, nil)
	return err
}
func (p *Pager) SyncPagesWithStableFileWithWork(file *os.File, pageIDs []uint64, w *iterator.OrdinalScanWork) (bool, error) {
	return p.SyncPagesWithStableFileWithCallerControl(file, pageIDs, w, 0, 0)
}
func (p *Pager) SyncPagesWithStableFileWithCallerControl(file *os.File, pageIDs []uint64, w *iterator.OrdinalScanWork, callerRecords, callerBytes uint64) (done bool, err error) {
	p.mappingIO.Lock()
	defer p.mappingIO.Unlock()
	if p.readOnly {
		return false, ErrReadOnly
	}
	if p.memoryOnly {
		if ok, err := pagerReserve(w, uint64(len(pageIDs))+1, uint64(len(pageIDs))*64+512); !ok || err != nil {
			return false, err
		}
		for _, pageID := range pageIDs {
			if _, local := p.localPageID(pageID); !local || pageID >= p.numPages.Load() {
				return false, ErrPageOutOfBounds
			}
		}
		return true, nil
	}
	if file == nil {
		return false, errors.New("pager: stable index file unavailable")
	}
	if len(pageIDs) == 0 {
		return true, nil
	}

	p.mu.RLock()
	n, c := uint64(len(pageIDs)), uint64(len(p.chunks))
	// The existing planner copies/sorts IDs, builds owned ranges and reads the
	// full mapped directory. n*n covers the existing sort's comparisons/shifts
	// conservatively. Oversized inputs are refused before allocation or I/O.
	records := uint64(5) + c + 8*n + 2*n*n
	traffic := uint64(4096) + 64*c + 512*n + 64*n*n
	// Exact selected page traffic, including alignment expansion. Fdatasync
	// may persist unrelated kernel pages, but performs no product-side copy of
	// that historical mapping. Kernel scheduling is not a byte-copy admission.
	traffic += n * uint64(page.PageSize+2*mmapOffsetGranularity())
	if err := pagerCallerMinimum(w, records, traffic, callerRecords, callerBytes); err != nil {
		p.mu.RUnlock()
		return false, err
	}
	if ok, err := pagerReserve(w, records, traffic); !ok || err != nil {
		p.mu.RUnlock()
		return false, err
	}
	if p.file == nil {
		p.mu.RUnlock()
		return false, errors.New("pager: stable index file unavailable")
	}
	ownedInfo, err := p.file.Stat()
	if err != nil {
		p.mu.RUnlock()
		return false, err
	}
	stableInfo, err := file.Stat()
	if err != nil {
		p.mu.RUnlock()
		return false, err
	}
	if !os.SameFile(ownedInfo, stableInfo) {
		p.mu.RUnlock()
		return false, errors.New("pager: stable index file identity mismatch")
	}
	chunkLengths := make([]int, len(p.chunks))
	for i := range p.chunks {
		chunkLengths[i] = len(p.chunks[i])
	}
	ranges, err := planSyncPageRanges(pageIDs, p.pageIDBase, p.numPages.Load(), p.chunkSize, mmapOffsetGranularity(), chunkLengths)
	if err != nil {
		p.mu.RUnlock()
		return false, err
	}
	coveredExtent := int64(len(p.chunks)) * p.chunkSize
	withinDurable := syncPageRangesWithinDurableFileSize(ranges, p.chunkSize, p.durableFileSize.Load())
	// When file is the pager-owned handle (SyncPages), duplicate it under RLock
	// so concurrent Close cannot close the fd after we drop p.mu.RLock before
	// blocking disk sync syscalls. Retained stable handles (file != p.file) are
	// already independently owned by the caller.
	syncHandle := file
	var dupHandle *os.File
	releaseBeforeFileSync := file != p.file || w == nil
	if releaseBeforeFileSync && file == p.file {
		dupHandle, err = stableio.DuplicateFile(file, file.Name())
		if err != nil {
			p.mu.RUnlock()
			return false, err
		}
		syncHandle = dupHandle
		defer func() {
			if closeErr := dupHandle.Close(); closeErr != nil {
				err = errors.Join(err, fmt.Errorf("pager: close sync-pages duplicate: %w", closeErr))
				done = false
			}
		}()
	}

	handled := false
	if withinDurable {
		handled, err = syncPageRangesFn(syncHandle, p.chunks, ranges, p.chunkSize)
		if err != nil {
			p.mu.RUnlock()
			return false, err
		}
	}
	if !handled && mappedRangeSyncRequired() {
		for _, r := range ranges {
			err := syncMappedRange(syncHandle, int64(r.chunk)*p.chunkSize+int64(r.start), p.chunks[r.chunk][r.start:r.end])
			if err != nil {
				p.mu.RUnlock()
				return false, err
			}
		}
	}
	if releaseBeforeFileSync {
		p.mu.RUnlock()
		if !handled {
			err = syncPageFile(syncHandle)
			if err == nil {
				for old := p.durableFileSize.Load(); old < coveredExtent; old = p.durableFileSize.Load() {
					if p.durableFileSize.CompareAndSwap(old, coveredExtent) {
						break
					}
				}
			}
		}
		return err == nil, err
	}
	if !handled {
		err = syncPageFile(syncHandle)
		if err == nil {
			for old := p.durableFileSize.Load(); old < coveredExtent; old = p.durableFileSize.Load() {
				if p.durableFileSize.CompareAndSwap(old, coveredExtent) {
					break
				}
			}
		}
	}
	p.mu.RUnlock()
	return err == nil, err
}

func pagerCallerMinimum(w *iterator.OrdinalScanWork, r, b, cr, cb uint64) error {
	if w == nil {
		return nil
	}
	add := func(a, b uint64) uint64 {
		if ^uint64(0)-a < b {
			return ^uint64(0)
		}
		return a + b
	}
	r, b = add(r, cr), add(b, cb)
	if r > w.RecordLimit || b > w.ByteLimit {
		return &iterator.OrdinalUnitTooLarge{Records: r, Bytes: b}
	}
	return nil
}

func isPrimaryBankID(id uint64) bool {
	return id >= page.PrimaryBankNamespace && id < 2*page.PrimaryBankNamespace
}

// AttachPrimaryBankPager installs the immutable physical routing owner once.
// The containing index generation owns both pager lifetimes. Attachment does
// not alter DATA extent, allocation or durability; resource fences cover the
// two exact physical files separately.
func (p *Pager) AttachPrimaryBankPager(companion *Pager) error {
	if p == nil || companion == nil || p == companion || p.memoryOnly || companion.memoryOnly || companion.pageIDBase != 0 {
		return errors.New("pager: invalid primary bank attachment")
	}
	if !p.primaryBanks.CompareAndSwap(nil, companion) {
		return errors.New("pager: primary bank owner already attached")
	}
	companion.SetVerifyOnRead(p.VerifyOnRead())
	return nil
}

// PrimaryBankPageCount reports only the attached companion's physical extent.
func (p *Pager) PrimaryBankPageCount() uint64 {
	if p == nil {
		return 0
	}
	if bank := p.primaryBanks.Load(); bank != nil {
		return bank.PageCount()
	}
	return 0
}

// GetInternalRoute returns the cached decoded routing entry for pageID, or nil
// on a cache miss. It is lock-free and performs zero allocations and zero
// atomic writes on cache hits.
func (p *Pager) GetInternalRoute(pageID uint64) *InternalRouteEntry {
	if p == nil {
		return nil
	}
	if pageID < PrimaryReadRootLocalBaseV6 && pageID >= p.pageIDBase {
		c := p.internalRoutes.Load()
		if c == nil {
			return nil
		}
		set := &c[internalRouteSlot(pageID)]
		if entry := set.ways[0].Load(); entry != nil && entry.PageID == pageID {
			return entry
		}
		if entry := set.ways[1].Load(); entry != nil && entry.PageID == pageID {
			return entry
		}
		return nil
	}
	return p.getInternalRouteSlow(pageID)
}

func (p *Pager) getInternalRouteSlow(pageID uint64) *InternalRouteEntry {
	if isPrimaryBankID(pageID) {
		if companion := p.primaryBanks.Load(); companion != nil {
			return companion.GetInternalRoute(pageID - page.PrimaryBankNamespace)
		}
		if p.fallback != nil {
			return p.fallback.GetInternalRoute(pageID)
		}
		return nil
	}
	if pageID >= PrimaryReadRootLocalBaseV6 && pageID < page.PrimaryBankNamespace {
		return nil
	}
	if _, local := p.localPageID(pageID); !local {
		if p.fallback != nil {
			return p.fallback.GetInternalRoute(pageID)
		}
		return nil
	}
	c := p.internalRoutes.Load()
	if c == nil {
		return nil
	}
	set := &c[internalRouteSlot(pageID)]
	if entry := set.ways[0].Load(); entry != nil && entry.PageID == pageID {
		return entry
	}
	if entry := set.ways[1].Load(); entry != nil && entry.PageID == pageID {
		return entry
	}
	return nil
}

// ShouldCacheInternalRoute decides whether pageID should be admitted to the
// internal route cache after a miss. Empty ways admit immediately; full sets
// require a 2-hit ghost-tag match so 1-hit cold streaming misses skip
// allocating an InternalRouteEntry and fall back to zero-alloc mmap search.
func (p *Pager) ShouldCacheInternalRoute(pageID uint64) bool {
	if p == nil {
		return false
	}
	if pageID < PrimaryReadRootLocalBaseV6 && pageID >= p.pageIDBase {
		return p.shouldCacheInternalRouteLocal(pageID)
	}
	return p.shouldCacheInternalRouteSlow(pageID)
}

func (p *Pager) shouldCacheInternalRouteSlow(pageID uint64) bool {
	if isPrimaryBankID(pageID) {
		if companion := p.primaryBanks.Load(); companion != nil {
			return companion.ShouldCacheInternalRoute(pageID - page.PrimaryBankNamespace)
		}
		if p.fallback != nil {
			return p.fallback.ShouldCacheInternalRoute(pageID)
		}
		return false
	}
	if pageID >= PrimaryReadRootLocalBaseV6 && pageID < page.PrimaryBankNamespace {
		return false
	}
	if _, local := p.localPageID(pageID); !local {
		if p.fallback != nil {
			return p.fallback.ShouldCacheInternalRoute(pageID)
		}
		return false
	}
	return p.shouldCacheInternalRouteLocal(pageID)
}

func (p *Pager) shouldCacheInternalRouteLocal(pageID uint64) bool {
	c := p.internalRoutes.Load()
	if c == nil {
		return true
	}
	set := &c[internalRouteSlot(pageID)]
	e0 := set.ways[0].Load()
	if e0 != nil && e0.PageID == pageID {
		return false
	}
	e1 := set.ways[1].Load()
	if e1 != nil && e1.PageID == pageID {
		return false
	}
	if e0 == nil || e1 == nil {
		return true
	}
	wantTag := pageID + 1
	if set.ghostTag.Load() == wantTag {
		return true
	}
	set.ghostTag.Store(wantTag)
	return false
}

// PutInternalRoute stores an immutable routing entry for pageID in the
// 2-way set-associative lock-free cache. When pageID belongs to an attached
// primary bank, the entry header is cloned with the bank-local page ID before
// forwarding to the companion pager.
func (p *Pager) PutInternalRoute(pageID uint64, entry *InternalRouteEntry) {
	if p == nil || entry == nil {
		return
	}
	if isPrimaryBankID(pageID) {
		if companion := p.primaryBanks.Load(); companion != nil {
			bankLocalID := pageID - page.PrimaryBankNamespace
			cloned := *entry
			cloned.PageID = bankLocalID
			companion.PutInternalRoute(bankLocalID, &cloned)
			return
		}
		if p.fallback != nil {
			p.fallback.PutInternalRoute(pageID, entry)
		}
		return
	}
	if pageID >= PrimaryReadRootLocalBaseV6 && pageID < page.PrimaryBankNamespace {
		return
	}
	if _, local := p.localPageID(pageID); !local {
		if p.fallback != nil {
			p.fallback.PutInternalRoute(pageID, entry)
		}
		return
	}
	if entry.PageID != pageID {
		return
	}
	c := p.internalRoutes.Load()
	if c == nil {
		next := &internalRouteCache{}
		if p.internalRoutes.CompareAndSwap(nil, next) {
			c = next
		} else {
			c = p.internalRoutes.Load()
			if c == nil {
				return
			}
		}
	}
	set := &c[internalRouteSlot(pageID)]
	e0 := set.ways[0].Load()
	if e0 != nil && e0.PageID == pageID {
		set.ways[0].Store(entry)
		return
	}
	e1 := set.ways[1].Load()
	if e1 != nil && e1.PageID == pageID {
		set.ways[1].Store(entry)
		return
	}
	wantTag := pageID + 1
	if e0 == nil {
		if set.ways[0].CompareAndSwap(nil, entry) {
			set.ghostTag.CompareAndSwap(wantTag, 0)
			return
		}
		if cur := set.ways[0].Load(); cur != nil && cur.PageID == pageID {
			set.ways[0].Store(entry)
			return
		}
	}
	if e1 == nil {
		if set.ways[1].CompareAndSwap(nil, entry) {
			set.ghostTag.CompareAndSwap(wantTag, 0)
			return
		}
		if cur := set.ways[1].Load(); cur != nil && cur.PageID == pageID {
			set.ways[1].Store(entry)
			return
		}
	}
	slot := set.victim.Add(1) & 1
	set.ways[slot].Store(entry)
	set.ghostTag.CompareAndSwap(wantTag, 0)
}

// InvalidateInternalRoute evicts any cached routing entry for pageID.
func (p *Pager) InvalidateInternalRoute(pageID uint64) {
	if p == nil {
		return
	}
	if isPrimaryBankID(pageID) {
		if companion := p.primaryBanks.Load(); companion != nil {
			companion.InvalidateInternalRoute(pageID - page.PrimaryBankNamespace)
		}
		return
	}
	if pageID >= PrimaryReadRootLocalBaseV6 && pageID < page.PrimaryBankNamespace {
		return
	}
	if _, local := p.localPageID(pageID); !local {
		return
	}
	p.invalidateInternalRouteLocal(pageID)
}

func (p *Pager) invalidateInternalRouteLocal(pageID uint64) {
	c := p.internalRoutes.Load()
	if c == nil {
		return
	}
	set := &c[internalRouteSlot(pageID)]
	for w := 0; w < 2; w++ {
		for {
			e := set.ways[w].Load()
			if e == nil || e.PageID != pageID {
				break
			}
			if set.ways[w].CompareAndSwap(e, nil) {
				break
			}
		}
	}
	set.ghostTag.CompareAndSwap(pageID+1, 0)
}

// ClearInternalRouteCache drops all cached internal routing entries.
func (p *Pager) ClearInternalRouteCache() {
	if p == nil {
		return
	}
	p.internalRoutes.Store(nil)
}
