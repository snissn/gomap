package objstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
	"sync"
	"sync/atomic"
)

// DefaultBlockSize is the default block alignment used by CachedRangeReaderAt (128 KiB).
const DefaultBlockSize int64 = 128 << 10

// DefaultPrefetchConcurrency is the default bounded parallelism for
// PrefetchRange and multi-block ReadAt calls when PrefetchConcurrency <= 0.
const DefaultPrefetchConcurrency = 24

const (
	maxPrefetchConcurrency               = 64
	defaultPrefetchChunkBytes      int64 = 2 << 20
	defaultMaxChunkBlocks          int64 = 16
	defaultReadRangesMergeGapBytes int64 = 4 << 10
	defaultReadRangesMaxSpanBytes  int64 = 64 << 10
	defaultReadRangesMinWorkers          = 48
	defaultReadRangesMaxWorkers          = 64
)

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
	BlockSize           int64
	PrefetchBlocks      int
	PrefetchConcurrency int
	RAMCache            *SharedRangeBlockCache
	DiskCache           *DiskRangeBlockCache
	DisableDataCache    bool
	ETag                string
	Context             context.Context
}

type inflightBlock struct {
	done chan struct{}
	data []byte
	err  error
}

// CachedRangeReaderAt adapts an object-storage Backend into a block-cached
// io.ReaderAt + io.Closer with singleflight miss deduplication, sequential
// coalesced prefetch, parallel multi-block Range prefetching, ETag/size
// verification, and content-addressed (SegmentSHA256, BlockIdx) RAM and
// optional CRC32C disk caching.
type CachedRangeReaderAt struct {
	backend             Backend
	verified            VerifiedRangeBackend
	key                 string
	sha256              string
	size                int64
	blockSize           int64
	prefetchBlocks      int
	prefetchConcurrency int
	ramCache            *SharedRangeBlockCache
	diskCache           *DiskRangeBlockCache
	ctx                 context.Context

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
	prefetchConcurrency := opts.PrefetchConcurrency
	if prefetchConcurrency <= 0 {
		prefetchConcurrency = DefaultPrefetchConcurrency
	} else if prefetchConcurrency > maxPrefetchConcurrency {
		prefetchConcurrency = maxPrefetchConcurrency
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
		backend:             backend,
		verified:            vr,
		key:                 cleanedKey,
		sha256:              sha,
		size:                size,
		blockSize:           blockSize,
		prefetchBlocks:      prefetch,
		prefetchConcurrency: prefetchConcurrency,
		ramCache:            ramCache,
		diskCache:           diskCache,
		ctx:                 ctx,
		etag:                opts.ETag,
		inflight:            make(map[BlockKey]*inflightBlock),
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
	var prefetchedThrough int64 = -1
	if r.prefetchConcurrency > 1 {
		startBlock := off / r.blockSize
		endBlock := (end - 1) / r.blockSize
		if endBlock > startBlock {
			var windowBlocks int64
			if r.ramCache != nil {
				windowBlocks = (r.ramCache.MaxBytes() / 2) / r.blockSize
			} else {
				windowBlocks = endBlock - startBlock + 1
			}
			if windowBlocks > 1 {
				winEnd := startBlock + windowBlocks - 1
				if winEnd > endBlock {
					winEnd = endBlock
				}
				if err := r.prefetchBlockRange(r.ctx, startBlock, winEnd); err != nil {
					return 0, err
				}
				prefetchedThrough = winEnd
			}
		}
	}
	for pos < end {
		blockIdx := pos / r.blockSize
		if prefetchedThrough >= 0 && blockIdx > prefetchedThrough {
			endBlock := (end - 1) / r.blockSize
			if endBlock > blockIdx && r.ramCache != nil {
				if windowBlocks := (r.ramCache.MaxBytes() / 2) / r.blockSize; windowBlocks > 1 {
					winEnd := blockIdx + windowBlocks - 1
					if winEnd > endBlock {
						winEnd = endBlock
					}
					if err := r.prefetchBlockRange(r.ctx, blockIdx, winEnd); err != nil {
						if copied > 0 {
							r.bytesRead.Add(int64(copied))
						}
						return copied, err
					}
					prefetchedThrough = winEnd
				}
			}
		}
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

type readRangeItem struct {
	origIdx int
	offset  int64
	length  int64
}

type readRangeSpan struct {
	start int64
	end   int64 // exclusive
	items []readRangeItem
}

// ReadRanges reads len(offsets) arbitrary byte ranges [offsets[i], offsets[i]+lengths[i])
// into dst[i][:lengths[i]]. Ranges whose covering blocks are already resident in
// the RAM cache are satisfied directly without hitting origin. Remaining misses
// are sorted by offset, coalesced across small gaps (<= 4 KiB, up to 64 KiB per
// span unless a single range is larger), and fetched concurrently using direct
// verified HTTP 206 Range GETs without 128 KiB block amplification.
func (r *CachedRangeReaderAt) ReadRanges(ctx context.Context, offsets, lengths []int64, dst [][]byte) error {
	if r == nil {
		return errors.New("objstore: reader is nil")
	}
	if r.closed.Load() {
		return os.ErrClosed
	}
	if len(offsets) != len(lengths) || len(offsets) != len(dst) {
		return os.ErrInvalid
	}
	if ctx == nil {
		ctx = r.ctx
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(offsets) == 0 {
		return nil
	}

	for i := range offsets {
		off := offsets[i]
		length := lengths[i]
		if off < 0 || length < 0 {
			return os.ErrInvalid
		}
		if off > r.size || length > r.size-off {
			return fmt.Errorf("%w: range [%d, +%d) exceeds object size %d", io.ErrUnexpectedEOF, off, length, r.size)
		}
		if int64(len(dst[i])) < length {
			return os.ErrInvalid
		}
	}

	var misses []readRangeItem
	for i := range offsets {
		off := offsets[i]
		length := lengths[i]
		if length == 0 {
			continue
		}
		if r.ramCache != nil {
			startBlock := off / r.blockSize
			endBlock := (off + length - 1) / r.blockSize
			if startBlock == endBlock {
				if blk, ok := r.ramCache.Get(r.blockKey(startBlock)); ok && int64(len(blk)) == r.expectedBlockLen(startBlock) {
					inBlock := int(off - startBlock*r.blockSize)
					copy(dst[i][:length], blk[inBlock:inBlock+int(length)])
					r.ramHits.Add(1)
					r.bytesRead.Add(length)
					continue
				}
			} else {
				allHit := true
				blks := make([][]byte, 0, int(endBlock-startBlock+1))
				for b := startBlock; b <= endBlock; b++ {
					blk, ok := r.ramCache.Get(r.blockKey(b))
					if !ok || int64(len(blk)) != r.expectedBlockLen(b) {
						allHit = false
						break
					}
					blks = append(blks, blk)
				}
				if allHit {
					var copied int64
					pos := off
					for idx, blk := range blks {
						b := startBlock + int64(idx)
						inBlock := int(pos - b*r.blockSize)
						n := copy(dst[i][copied:length], blk[inBlock:])
						copied += int64(n)
						pos += int64(n)
					}
					r.ramHits.Add(int64(len(blks)))
					r.bytesRead.Add(copied)
					continue
				}
			}
		}
		misses = append(misses, readRangeItem{
			origIdx: i,
			offset:  off,
			length:  length,
		})
	}
	if len(misses) == 0 {
		return nil
	}

	sort.Slice(misses, func(i, j int) bool {
		if misses[i].offset != misses[j].offset {
			return misses[i].offset < misses[j].offset
		}
		return misses[i].origIdx < misses[j].origIdx
	})

	spans := make([]readRangeSpan, 0, len(misses))
	spanStartIdx := 0
	curStart := misses[0].offset
	curEnd := misses[0].offset + misses[0].length
	for k := 1; k < len(misses); k++ {
		itemStart := misses[k].offset
		itemEnd := itemStart + misses[k].length
		mergedEnd := curEnd
		if itemEnd > mergedEnd {
			mergedEnd = itemEnd
		}
		gap := itemStart - curEnd
		if itemEnd <= curEnd || (gap <= defaultReadRangesMergeGapBytes && (mergedEnd-curStart) <= defaultReadRangesMaxSpanBytes) {
			curEnd = mergedEnd
			continue
		}
		spans = append(spans, readRangeSpan{
			start: curStart,
			end:   curEnd,
			items: misses[spanStartIdx:k],
		})
		spanStartIdx = k
		curStart = itemStart
		curEnd = itemEnd
	}
	spans = append(spans, readRangeSpan{
		start: curStart,
		end:   curEnd,
		items: misses[spanStartIdx:],
	})

	workers := r.prefetchConcurrency
	if workers != 1 {
		workers *= 2
		if workers < defaultReadRangesMinWorkers {
			workers = defaultReadRangesMinWorkers
		}
		if workers > defaultReadRangesMaxWorkers {
			workers = defaultReadRangesMaxWorkers
		}
	}
	if workers > len(spans) {
		workers = len(spans)
	}

	fetchSpan := func(fetchCtx context.Context, sp readRangeSpan) error {
		if r.closed.Load() {
			return os.ErrClosed
		}
		if err := fetchCtx.Err(); err != nil {
			return err
		}
		raw, err := r.fetchOriginRangeWithContext(fetchCtx, sp.start, sp.end-sp.start)
		if err != nil {
			return err
		}
		var spanCopied int64
		for _, item := range sp.items {
			rel := item.offset - sp.start
			copy(dst[item.origIdx][:item.length], raw[rel:rel+item.length])
			spanCopied += item.length
		}
		r.bytesRead.Add(spanCopied)
		return nil
	}

	if workers == 1 {
		for _, sp := range spans {
			if err := fetchSpan(ctx, sp); err != nil {
				return err
			}
		}
		return nil
	}

	fetchCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		wg       sync.WaitGroup
		errMu    sync.Mutex
		firstErr error
		nextIdx  atomic.Int64
	)
	isCancelErr := func(err error) bool {
		return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
	}
	recordErr := func(err error) {
		if err == nil {
			return
		}
		errMu.Lock()
		if firstErr == nil {
			firstErr = err
			cancel()
		} else if isCancelErr(firstErr) && !isCancelErr(err) {
			firstErr = err
		}
		errMu.Unlock()
	}

	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func() {
			defer wg.Done()
			for {
				if fetchCtx.Err() != nil {
					return
				}
				i := int(nextIdx.Add(1) - 1)
				if i >= len(spans) {
					return
				}
				if err := fetchSpan(fetchCtx, spans[i]); err != nil {
					recordErr(err)
					return
				}
			}
		}()
	}
	wg.Wait()
	if firstErr != nil {
		return firstErr
	}
	return ctx.Err()
}

func (r *CachedRangeReaderAt) blockKey(blockIdx int64) BlockKey {
	return BlockKey{
		SegmentSHA256: r.sha256,
		BlockSize:     r.blockSize,
		BlockIdx:      blockIdx,
	}
}

func (r *CachedRangeReaderAt) prefetchChunkBlocks() int64 {
	blocks := defaultPrefetchChunkBytes / r.blockSize
	if blocks < 1 {
		blocks = 1
	}
	if blocks > defaultMaxChunkBlocks {
		blocks = defaultMaxChunkBlocks
	}
	if pref := int64(r.prefetchBlocks) + 1; pref > blocks {
		blocks = pref
	}
	return blocks
}

// PrefetchRange warms the RAM and/or persistent disk block caches for the byte
// range [offset, offset+length) using bounded parallel coalesced HTTP Range
// GETs (up to PrefetchConcurrency concurrent workers), preserving singleflight
// deduplication, CRC32C disk verification, and ErrRemoteSnapshotStale
// fail-closed semantics.
func (r *CachedRangeReaderAt) PrefetchRange(ctx context.Context, offset, length int64) error {
	if r == nil {
		return errors.New("objstore: reader is nil")
	}
	if r.closed.Load() {
		return os.ErrClosed
	}
	if offset < 0 || length < 0 {
		return os.ErrInvalid
	}
	if ctx == nil {
		ctx = r.ctx
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if length == 0 || r.size == 0 || offset >= r.size {
		return nil
	}
	if r.ramCache == nil && r.diskCache == nil {
		return nil
	}
	end := offset + length
	if end < offset || end > r.size {
		end = r.size
	}
	startBlock := offset / r.blockSize
	endBlock := (end - 1) / r.blockSize
	if r.diskCache == nil && r.ramCache != nil {
		// Avoid eager prefetching when no disk cache is configured and the
		// requested block range cannot fit in the RAM cache: fetching the whole
		// range upfront would evict earlier blocks before ReadAt consumes them,
		// causing double origin traffic instead of letting ReadAt's windowed
		// parallel prefetch stream the range once.
		maxBlocks := r.ramCache.MaxBytes() / r.blockSize
		if maxBlocks <= 0 || (endBlock-startBlock+1) > maxBlocks {
			return nil
		}
	}
	return r.prefetchBlockRange(ctx, startBlock, endBlock)
}

type blockChunk struct {
	start int64
	end   int64 // inclusive
}

func (r *CachedRangeReaderAt) prefetchBlockRange(ctx context.Context, startBlock, endBlock int64) error {
	if r.size == 0 || startBlock < 0 || endBlock < startBlock {
		return nil
	}
	lastBlock := (r.size - 1) / r.blockSize
	if startBlock > lastBlock {
		return nil
	}
	if endBlock > lastBlock {
		endBlock = lastBlock
	}
	if ctx == nil {
		ctx = r.ctx
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	maxChunk := r.prefetchChunkBlocks()
	var chunks []blockChunk
	for idx := startBlock; idx <= endBlock; {
		if r.ramCache != nil && r.ramCache.Has(r.blockKey(idx)) {
			idx++
			continue
		}
		chunkStart := idx
		chunkEnd := idx
		for chunkEnd+1 <= endBlock && (chunkEnd-chunkStart+1) < maxChunk {
			if r.ramCache != nil && r.ramCache.Has(r.blockKey(chunkEnd+1)) {
				break
			}
			chunkEnd++
		}
		chunks = append(chunks, blockChunk{start: chunkStart, end: chunkEnd})
		idx = chunkEnd + 1
	}
	if len(chunks) == 0 {
		return nil
	}

	workers := r.prefetchConcurrency
	if workers < 1 {
		workers = 1
	}
	if workers > len(chunks) {
		workers = len(chunks)
	}
	if workers == 1 {
		for _, ch := range chunks {
			if err := r.fetchBlockChunk(ctx, ch.start, ch.end); err != nil {
				return err
			}
		}
		return nil
	}

	fetchCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		wg       sync.WaitGroup
		errMu    sync.Mutex
		firstErr error
		nextIdx  atomic.Int64
	)
	recordErr := func(err error) {
		if err == nil {
			return
		}
		errMu.Lock()
		if firstErr == nil {
			firstErr = err
			cancel()
		}
		errMu.Unlock()
	}

	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func() {
			defer wg.Done()
			for {
				if fetchCtx.Err() != nil {
					return
				}
				i := int(nextIdx.Add(1) - 1)
				if i >= len(chunks) {
					return
				}
				ch := chunks[i]
				if err := r.fetchBlockChunk(fetchCtx, ch.start, ch.end); err != nil {
					recordErr(err)
					return
				}
			}
		}()
	}
	wg.Wait()
	if firstErr != nil {
		return firstErr
	}
	return ctx.Err()
}

func (r *CachedRangeReaderAt) fetchBlockChunk(ctx context.Context, startBlock, endBlock int64) error {
	if r.closed.Load() {
		return os.ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	type ownedBlock struct {
		idx  int64
		key  BlockKey
		call *inflightBlock
		done bool
	}

	type waitBlock struct {
		idx  int64
		call *inflightBlock
	}
	var (
		owned     []ownedBlock
		waitCalls []waitBlock
	)

	r.sfMu.Lock()
	for idx := startBlock; idx <= endBlock; idx++ {
		key := r.blockKey(idx)
		if r.ramCache != nil && r.ramCache.Has(key) {
			continue
		}
		if call, ok := r.inflight[key]; ok {
			waitCalls = append(waitCalls, waitBlock{idx: idx, call: call})
			continue
		}
		call := &inflightBlock{done: make(chan struct{})}
		r.inflight[key] = call
		owned = append(owned, ownedBlock{idx: idx, key: key, call: call})
	}
	r.sfMu.Unlock()

	var retErr error
	defer func() {
		var pending []ownedBlock
		for i := range owned {
			if !owned[i].done {
				owned[i].done = true
				errToSet := retErr
				if errToSet == nil {
					errToSet = errors.New("objstore: aborted block fetch")
				}
				owned[i].call.err = errToSet
				close(owned[i].call.done)
				pending = append(pending, owned[i])
			}
		}
		if len(pending) > 0 {
			r.sfMu.Lock()
			for _, ob := range pending {
				delete(r.inflight, ob.key)
			}
			r.sfMu.Unlock()
		}
	}()

	finishOwned := func(i int, data []byte, err error) {
		ob := &owned[i]
		if ob.done {
			return
		}
		ob.done = true
		ob.call.data = data
		ob.call.err = err
		close(ob.call.done)
		r.sfMu.Lock()
		delete(r.inflight, ob.key)
		r.sfMu.Unlock()
	}

	var needOrigin []int
	for i := range owned {
		ob := owned[i]
		if r.diskCache != nil {
			if blk, ok := r.diskCache.Get(ob.key); ok {
				if int64(len(blk)) == r.expectedBlockLen(ob.idx) {
					r.diskHits.Add(1)
					if r.ramCache != nil {
						r.ramCache.Put(ob.key, blk)
					}
					finishOwned(i, blk, nil)
					continue
				}
			}
		}
		needOrigin = append(needOrigin, i)
	}

	for runPos := 0; runPos < len(needOrigin); {
		if r.closed.Load() {
			retErr = os.ErrClosed
			return retErr
		}
		if err := ctx.Err(); err != nil {
			retErr = err
			return err
		}
		runEndPos := runPos
		for runEndPos+1 < len(needOrigin) && owned[needOrigin[runEndPos+1]].idx == owned[needOrigin[runEndPos]].idx+1 {
			runEndPos++
		}
		firstIdx := owned[needOrigin[runPos]].idx
		lastIdx := owned[needOrigin[runEndPos]].idx
		startOff := firstIdx * r.blockSize
		endOff := (lastIdx + 1) * r.blockSize
		if endOff > r.size {
			endOff = r.size
		}
		fetchLen := endOff - startOff
		raw, err := r.fetchOriginRangeCtx(ctx, startOff, fetchLen)
		if err != nil {
			retErr = err
			return err
		}
		var pos int64
		for k := runPos; k <= runEndPos; k++ {
			oi := needOrigin[k]
			ob := owned[oi]
			bLen := r.expectedBlockLen(ob.idx)
			chunk := raw[pos : pos+bLen]
			pos += bLen
			if r.ramCache != nil {
				r.ramCache.Put(ob.key, chunk)
			}
			if r.diskCache != nil {
				// Best-effort disk cache write after all verifications have passed.
				_ = r.diskCache.Put(ob.key, chunk)
			}
			finishOwned(oi, chunk, nil)
		}
		runPos = runEndPos + 1
	}

	for _, wb := range waitCalls {
		select {
		case <-wb.call.done:
			if wb.call.err != nil {
				if (errors.Is(wb.call.err, context.Canceled) || errors.Is(wb.call.err, context.DeadlineExceeded)) && ctx.Err() == nil && !r.closed.Load() {
					if err := r.fetchBlockChunk(ctx, wb.idx, wb.idx); err != nil {
						retErr = err
						return err
					}
					continue
				}
				retErr = wb.call.err
				return wb.call.err
			}
		case <-ctx.Done():
			retErr = ctx.Err()
			return ctx.Err()
		}
	}
	return nil
}

func (r *CachedRangeReaderAt) getBlock(blockIdx int64) ([]byte, error) {
	key := BlockKey{
		SegmentSHA256: r.sha256,
		BlockSize:     r.blockSize,
		BlockIdx:      blockIdx,
	}
	for {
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
			if call.err != nil && (errors.Is(call.err, context.Canceled) || errors.Is(call.err, context.DeadlineExceeded)) && r.ctx.Err() == nil && !r.closed.Load() {
				continue
			}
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
	return r.fetchOriginRangeWithContext(r.ctx, startOff, fetchLen)
}

func (r *CachedRangeReaderAt) fetchOriginRangeWithContext(ctx context.Context, startOff, fetchLen int64) ([]byte, error) {
	return r.fetchOriginRangeCtx(ctx, startOff, fetchLen)
}

func (r *CachedRangeReaderAt) fetchOriginRangeCtx(ctx context.Context, startOff, fetchLen int64) ([]byte, error) {
	if ctx == nil {
		ctx = r.ctx
	}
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
		res, verr := r.verified.GetRangeVerified(ctx, r.key, startOff, fetchLen, r.size, expectedETag)
		if verr != nil {
			// Never populate RAM or Disk cache on verification failure.
			return nil, verr
		}
		raw = res.Data
		respETag = res.ETag
	} else {
		raw, err = r.backend.GetRange(ctx, r.key, startOff, fetchLen)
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
