package objstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"sync/atomic"
)

// DefaultBlockSize is the default block alignment used by CachedRangeReaderAt (128 KiB).
const DefaultBlockSize int64 = 128 << 10

// RangeReaderStats reports atomic counters for a CachedRangeReaderAt.
type RangeReaderStats struct {
	RangeCalls      int64
	RAMHits         int64
	DiskHits        int64
	BytesRead       int64
	OriginBytesRead int64
}

// Add accumulates other into s.
func (s *RangeReaderStats) Add(other RangeReaderStats) {
	if s == nil {
		return
	}
	s.RangeCalls += other.RangeCalls
	s.RAMHits += other.RAMHits
	s.DiskHits += other.DiskHits
	s.BytesRead += other.BytesRead
	s.OriginBytesRead += other.OriginBytesRead
}

// RangeReaderOptions configures CachedRangeReaderAt.
type RangeReaderOptions struct {
	BlockSize        int64
	PrefetchBlocks   int
	RAMCache         *SharedRangeBlockCache
	DiskCache        *DiskRangeBlockCache
	DisableDataCache bool
	ETag             string
	Context          context.Context
}

type inflightBlock struct {
	done chan struct{}
	data []byte
	err  error
}

// CachedRangeReaderAt adapts an object-storage Backend into a block-cached
// io.ReaderAt + io.Closer with singleflight miss deduplication, sequential
// coalesced prefetch, ETag/size verification, and content-addressed
// (SegmentSHA256, BlockIdx) RAM and optional CRC32C disk caching.
type CachedRangeReaderAt struct {
	backend        Backend
	verified       VerifiedRangeBackend
	key            string
	sha256         string
	size           int64
	blockSize      int64
	prefetchBlocks int
	ramCache       *SharedRangeBlockCache
	diskCache      *DiskRangeBlockCache
	ctx            context.Context

	etagMu sync.Mutex
	etag   string

	sfMu     sync.Mutex
	inflight map[BlockKey]*inflightBlock

	closed atomic.Bool

	rangeCalls      atomic.Int64
	ramHits         atomic.Int64
	diskHits        atomic.Int64
	bytesRead       atomic.Int64
	originBytesRead atomic.Int64
}

// NewCachedRangeReaderAt creates a new block-cached io.ReaderAt for the remote
// object at key with immutable content hash segmentSHA256 and exact byte length
// size.
func NewCachedRangeReaderAt(backend Backend, key, segmentSHA256 string, size int64, opts RangeReaderOptions) (*CachedRangeReaderAt, error) {
	if backend == nil {
		return nil, errors.New("objstore: backend is nil")
	}
	cleanedKey, err := cleanObjectKey(key)
	if err != nil {
		return nil, err
	}
	sha, err := normalizeSHA256Hex(segmentSHA256)
	if err != nil {
		return nil, err
	}
	if size < 0 {
		return nil, fmt.Errorf("objstore: negative remote object size %d", size)
	}
	blockSize := opts.BlockSize
	if blockSize <= 0 {
		blockSize = DefaultBlockSize
	}
	prefetch := opts.PrefetchBlocks
	if prefetch < 0 {
		prefetch = 0
	}
	ramCache := opts.RAMCache
	diskCache := opts.DiskCache
	if opts.DisableDataCache {
		ramCache = nil
		diskCache = nil
		prefetch = 0
	}
	ctx := opts.Context
	if ctx == nil {
		ctx = context.Background()
	}
	vr, _ := backend.(VerifiedRangeBackend)
	return &CachedRangeReaderAt{
		backend:        backend,
		verified:       vr,
		key:            cleanedKey,
		sha256:         sha,
		size:           size,
		blockSize:      blockSize,
		prefetchBlocks: prefetch,
		ramCache:       ramCache,
		diskCache:      diskCache,
		ctx:            ctx,
		etag:           opts.ETag,
		inflight:       make(map[BlockKey]*inflightBlock),
	}, nil
}

// Size returns the immutable byte length of the remote object.
func (r *CachedRangeReaderAt) Size() int64 {
	return r.size
}

// SegmentSHA256 returns the normalized lowercase hex SHA-256 of the object.
func (r *CachedRangeReaderAt) SegmentSHA256() string {
	return r.sha256
}

// Key returns the cleaned remote object key for this reader.
func (r *CachedRangeReaderAt) Key() string {
	return r.key
}

// Stats returns an atomic snapshot of reader counters.
func (r *CachedRangeReaderAt) Stats() RangeReaderStats {
	if r == nil {
		return RangeReaderStats{}
	}
	return RangeReaderStats{
		RangeCalls:      r.rangeCalls.Load(),
		RAMHits:         r.ramHits.Load(),
		DiskHits:        r.diskHits.Load(),
		BytesRead:       r.bytesRead.Load(),
		OriginBytesRead: r.originBytesRead.Load(),
	}
}

// ResetStats resets all atomic telemetry counters on the reader to zero.
func (r *CachedRangeReaderAt) ResetStats() {
	if r == nil {
		return
	}
	r.rangeCalls.Store(0)
	r.ramHits.Store(0)
	r.diskHits.Store(0)
	r.bytesRead.Store(0)
	r.originBytesRead.Store(0)
}

// Close marks the reader closed.
func (r *CachedRangeReaderAt) Close() error {
	r.closed.Store(true)
	return nil
}

// ReadAt implements io.ReaderAt.
func (r *CachedRangeReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if r.closed.Load() {
		return 0, os.ErrClosed
	}
	if off < 0 {
		return 0, os.ErrInvalid
	}
	if len(p) == 0 {
		return 0, nil
	}
	if off >= r.size {
		return 0, io.EOF
	}

	remaining := r.size - off
	want := int64(len(p))
	hitEOF := false
	if want > remaining {
		want = remaining
		hitEOF = true
	}

	// Direct contiguous Range pass-through when both data caches are disabled:
	// bypass fixed block slicing and issue a single Range GET for [off, off+want).
	if r.ramCache == nil && r.diskCache == nil {
		raw, err := r.fetchOriginRange(off, want)
		if err != nil {
			return 0, err
		}
		copied := copy(p[:want], raw)
		r.bytesRead.Add(int64(copied))
		if hitEOF {
			return copied, io.EOF
		}
		return copied, nil
	}

	var copied int
	pos := off
	end := off + want
	for pos < end {
		blockIdx := pos / r.blockSize
		blk, err := r.getBlock(blockIdx)
		if err != nil {
			if copied > 0 {
				r.bytesRead.Add(int64(copied))
			}
			return copied, err
		}
		inBlock := int(pos - blockIdx*r.blockSize)
		if inBlock >= len(blk) {
			if copied > 0 {
				r.bytesRead.Add(int64(copied))
			}
			return copied, fmt.Errorf("%w: short cached block %d (len=%d off=%d)", ErrRemoteSnapshotStale, blockIdx, len(blk), inBlock)
		}
		n := copy(p[copied:want], blk[inBlock:])
		copied += n
		pos += int64(n)
	}
	r.bytesRead.Add(int64(copied))
	if hitEOF {
		return copied, io.EOF
	}
	return copied, nil
}

func (r *CachedRangeReaderAt) getBlock(blockIdx int64) ([]byte, error) {
	key := BlockKey{
		SegmentSHA256: r.sha256,
		BlockSize:     r.blockSize,
		BlockIdx:      blockIdx,
	}
	// Fast path: zero-allocation RAM cache hit.
	if r.ramCache != nil {
		if blk, ok := r.ramCache.Get(key); ok {
			r.ramHits.Add(1)
			return blk, nil
		}
	}

	// Singleflight deduplication for concurrent misses on the same (sha256, blockSize, blockIdx).
	r.sfMu.Lock()
	if call, ok := r.inflight[key]; ok {
		r.sfMu.Unlock()
		<-call.done
		return call.data, call.err
	}
	call := &inflightBlock{done: make(chan struct{})}
	r.inflight[key] = call
	r.sfMu.Unlock()

	data, err := r.loadBlockMiss(blockIdx, key)
	call.data = data
	call.err = err
	close(call.done)

	r.sfMu.Lock()
	delete(r.inflight, key)
	r.sfMu.Unlock()

	return data, err
}

func (r *CachedRangeReaderAt) loadBlockMiss(blockIdx int64, key BlockKey) ([]byte, error) {
	// Re-check RAM cache in case a peer just finished populating it.
	if r.ramCache != nil {
		if blk, ok := r.ramCache.Get(key); ok {
			r.ramHits.Add(1)
			return blk, nil
		}
	}

	// Check persistent CRC32C disk cache before hitting the network.
	if r.diskCache != nil {
		if blk, ok := r.diskCache.Get(key); ok {
			wantLen := r.expectedBlockLen(blockIdx)
			if int64(len(blk)) == wantLen {
				r.diskHits.Add(1)
				if r.ramCache != nil {
					r.ramCache.Put(key, blk)
				}
				return blk, nil
			}
		}
	}

	return r.fetchRemoteBlocks(blockIdx)
}

func (r *CachedRangeReaderAt) expectedBlockLen(blockIdx int64) int64 {
	start := blockIdx * r.blockSize
	if start >= r.size {
		return 0
	}
	rem := r.size - start
	if rem > r.blockSize {
		return r.blockSize
	}
	return rem
}

func (r *CachedRangeReaderAt) fetchRemoteBlocks(blockIdx int64) ([]byte, error) {
	lastBlock := (r.size - 1) / r.blockSize
	endBlock := blockIdx + int64(r.prefetchBlocks)
	if endBlock > lastBlock {
		endBlock = lastBlock
	}
	// Stop coalescing at the first already-cached prefetch block.
	if r.ramCache != nil && endBlock > blockIdx {
		for idx := blockIdx + 1; idx <= endBlock; idx++ {
			if _, ok := r.ramCache.Get(BlockKey{SegmentSHA256: r.sha256, BlockSize: r.blockSize, BlockIdx: idx}); ok {
				endBlock = idx - 1
				break
			}
		}
	}

	startOff := blockIdx * r.blockSize
	endOff := (endBlock + 1) * r.blockSize
	if endOff > r.size {
		endOff = r.size
	}
	fetchLen := endOff - startOff
	if fetchLen <= 0 {
		return nil, io.EOF
	}

	raw, err := r.fetchOriginRange(startOff, fetchLen)
	if err != nil {
		return nil, err
	}

	var firstBlock []byte
	var pos int64
	for idx := blockIdx; idx <= endBlock; idx++ {
		bLen := r.expectedBlockLen(idx)
		chunk := raw[pos : pos+bLen]
		pos += bLen

		bKey := BlockKey{SegmentSHA256: r.sha256, BlockSize: r.blockSize, BlockIdx: idx}
		if r.ramCache != nil {
			r.ramCache.Put(bKey, chunk)
		}
		if r.diskCache != nil {
			// Best-effort disk cache write after all verifications have passed.
			_ = r.diskCache.Put(bKey, chunk)
		}
		if idx == blockIdx {
			firstBlock = chunk
		}
	}
	return firstBlock, nil
}

func (r *CachedRangeReaderAt) fetchOriginRange(startOff, fetchLen int64) ([]byte, error) {
	r.etagMu.Lock()
	expectedETag := r.etag
	r.etagMu.Unlock()

	r.rangeCalls.Add(1)

	var (
		raw      []byte
		respETag string
		err      error
	)
	if r.verified != nil {
		res, verr := r.verified.GetRangeVerified(r.ctx, r.key, startOff, fetchLen, r.size, expectedETag)
		if verr != nil {
			// Never populate RAM or Disk cache on verification failure.
			return nil, verr
		}
		raw = res.Data
		respETag = res.ETag
	} else {
		raw, err = r.backend.GetRange(r.ctx, r.key, startOff, fetchLen)
		if err != nil {
			return nil, err
		}
	}

	if len(raw) > 0 {
		r.originBytesRead.Add(int64(len(raw)))
	}

	if int64(len(raw)) != fetchLen {
		return nil, fmt.Errorf("%w: remote range length %d != expected %d for %q", ErrRemoteSnapshotStale, len(raw), fetchLen, r.key)
	}

	if respETag != "" {
		r.etagMu.Lock()
		if r.etag == "" {
			r.etag = respETag
		} else if r.etag != respETag {
			got := r.etag
			r.etagMu.Unlock()
			return nil, fmt.Errorf("%w: ETag drifted from %q to %q for %q", ErrRemoteSnapshotStale, got, respETag, r.key)
		}
		r.etagMu.Unlock()
	}

	return raw, nil
}
