package query

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
)

const (
	radixDefaultPartitions = 128
	radixMinPartitions     = 8
	radixWorkerBufBytes    = 8 * 1024  // 8 KiB per-worker per-partition L1 staging buffer
	radixMinWorkerBufBytes = 512       // floor for very tight memory budgets
	radixMemSlabBytes      = 64 * 1024 // 64 KiB coalesced in-memory partition chunk slab
	radixSpillIOBufBytes   = 64 * 1024 // 64 KiB buffered spill file reader/writer
	radixMaxRecursiveDepth = 4
)

// radixSpillTestHooks provides optional deterministic test instrumentation
// (only mutated by single-threaded unit tests in exec_columnar_radix_groupby_test.go).
type radixSpillTestHooks struct {
	forcePartitions int // if > 0 and power-of-two, override partition count
	forceDisable    bool
	onSpillDir      func(dir string)
	onComplete      func(stats radixExecTelemetry)
}

type radixExecTelemetry struct {
	partitions      int
	spillCount      int64
	spilledParts    int64
	spilledBytes    int64
	recursiveSplits int64
	earlyStopped    bool
	usedRadix       bool
}

var radixTestHooks atomic.Pointer[radixSpillTestHooks]

var radixSpillChunk64KPool sync.Pool

func acquireRadixSpillChunk(slabCap int) []byte {
	if slabCap == radixMemSlabBytes {
		if v := radixSpillChunk64KPool.Get(); v != nil {
			arr := v.(*[radixMemSlabBytes]byte)
			return arr[:0:radixMemSlabBytes]
		}
		return new([radixMemSlabBytes]byte)[:0:radixMemSlabBytes]
	}
	return make([]byte, 0, slabCap)
}

func releaseRadixSpillChunks(chunks [][]byte) {
	for i, ch := range chunks {
		if cap(ch) == radixMemSlabBytes {
			arr := (*[radixMemSlabBytes]byte)(ch[:radixMemSlabBytes])
			radixSpillChunk64KPool.Put(arr)
		}
		chunks[i] = nil
	}
}

type radixPartition struct {
	mu             sync.Mutex
	chunks         [][]byte
	memBytes       int64
	memBytesAtomic atomic.Int64
	totalBytes     int64
	rowCount       int64

	spilled       bool
	spillPath     string
	spillFile     *os.File
	spillBuf      *bufio.Writer
	spillBufBytes int64
	diskBytes     int64
}

// radixSpillStore manages P hash-disjoint partitions of packed binary tuples
// with bounded in-memory buffering and automatic disk spilling under os.TempDir().
//
// In-memory chunks and on-disk spill files share the exact same tuple encoding:
// each spilled chunk is framed on disk as [uint32 LE byteLen][chunkBytes...].
type radixSpillStore struct {
	numParts            int
	parts               []radixPartition
	maxMemBytes         int64
	spillTrigger        int64
	spillWriterBufBytes int
	spillReaderBufBytes int

	liveMemBytes atomic.Int64
	spillMu      sync.Mutex
	spillDir     string
	parentDir    string

	spillCount   atomic.Int64
	spilledParts atomic.Int64
	spilledBytes atomic.Int64
	closed       atomic.Bool
}

func chooseRadixPartitionLayout(workers int, maxMem int64) (numParts int, workerBufBytes int) {
	if workers < 1 {
		workers = 1
	}
	numParts = radixDefaultPartitions
	workerBufBytes = radixWorkerBufBytes

	if hooks := radixTestHooks.Load(); hooks != nil && hooks.forcePartitions > 0 {
		p := hooks.forcePartitions
		if p&(p-1) == 0 && p >= 2 && p <= 1024 {
			numParts = p
		}
	}

	if maxMem > 0 {
		// Keep total per-worker staging buffers <= maxMem/4 so tight budgets
		// leave ample room for partition buffering and Phase 2 hash tables.
		stageBudget := maxMem / 4
		if stageBudget < int64(radixMinPartitions*radixMinWorkerBufBytes) {
			numParts = radixMinPartitions
			workerBufBytes = radixMinWorkerBufBytes
			return numParts, workerBufBytes
		}
		for numParts > radixMinPartitions && int64(workers)*int64(numParts)*int64(workerBufBytes) > stageBudget {
			if workerBufBytes > radixMinWorkerBufBytes*2 {
				workerBufBytes /= 2
			} else {
				numParts /= 2
			}
		}
		for workerBufBytes > radixMinWorkerBufBytes && int64(workers)*int64(numParts)*int64(workerBufBytes) > stageBudget {
			workerBufBytes /= 2
		}
	}
	return numParts, workerBufBytes
}

func newRadixSpillStore(numParts int, maxMemBytes int64, parentDir string) *radixSpillStore {
	if numParts < 2 {
		numParts = radixMinPartitions
	}
	var trigger int64
	writerBuf := radixSpillIOBufBytes
	readerBuf := radixSpillIOBufBytes
	if maxMemBytes > 0 {
		trigger = maxMemBytes / 2
		if trigger < 16*1024 {
			trigger = 16 * 1024
		}
		// Bound total spill-writer buffer RAM across all numParts partitions to
		// <= maxMemBytes/4 so spilling stays strictly inside the memory budget.
		perPartWriter := int(maxMemBytes / int64(numParts*4))
		if perPartWriter < writerBuf {
			writerBuf = perPartWriter
		}
		if writerBuf < 1024 {
			writerBuf = 0 // direct unbuffered writes for ultra-tight budgets
		}
		if rCap := int(maxMemBytes / 8); rCap < readerBuf {
			readerBuf = max(rCap, 4096)
		}
	}
	return &radixSpillStore{
		numParts:            numParts,
		parts:               make([]radixPartition, numParts),
		maxMemBytes:         maxMemBytes,
		spillTrigger:        trigger,
		spillWriterBufBytes: writerBuf,
		spillReaderBufBytes: readerBuf,
		parentDir:           parentDir,
	}
}

func (s *radixSpillStore) ensureSpillDirLocked() (string, error) {
	if s.spillDir != "" {
		return s.spillDir, nil
	}
	var dir string
	var err error
	if s.parentDir != "" {
		dir, err = os.MkdirTemp(s.parentDir, "sub-*")
	} else {
		dir, err = os.MkdirTemp("", "treedb-radix-spill-*")
	}
	if err != nil {
		return "", fmt.Errorf("query: create radix spill dir: %w", err)
	}
	s.spillDir = dir
	if hooks := radixTestHooks.Load(); hooks != nil && hooks.onSpillDir != nil {
		hooks.onSpillDir(dir)
	}
	return dir, nil
}

// writeFramedChunkLocked writes one length-prefixed chunk to p.spillBuf (or
// directly to p.spillFile when writer buffering is disabled under tiny budgets).
// Caller must hold p.mu and ensure p.spillFile != nil.
func writeFramedChunkLocked(p *radixPartition, data []byte) error {
	if len(data) == 0 {
		return nil
	}
	if uint64(len(data)) > math.MaxUint32 {
		return ErrMemoryLimitExceeded
	}
	var hdr [4]byte
	binary.LittleEndian.PutUint32(hdr[:], uint32(len(data)))
	if p.spillBuf != nil {
		if _, err := p.spillBuf.Write(hdr[:]); err != nil {
			return err
		}
		if _, err := p.spillBuf.Write(data); err != nil {
			return err
		}
		return nil
	}
	if _, err := p.spillFile.Write(hdr[:]); err != nil {
		return err
	}
	if _, err := p.spillFile.Write(data); err != nil {
		return err
	}
	return nil
}

// AppendChunk appends a chunk of complete packed tuples (rows tuples) into
// partition partIdx. data is never retained after AppendChunk returns so the
// caller may immediately reuse its staging buffer.
func (s *radixSpillStore) AppendChunk(partIdx int, data []byte, rows int64) error {
	if len(data) == 0 || rows <= 0 {
		return nil
	}
	if s.closed.Load() {
		return errors.New("query: radix spill store closed")
	}
	p := &s.parts[partIdx]
	n := int64(len(data))

	p.mu.Lock()
	p.rowCount += rows
	p.totalBytes += n
	if p.spilled {
		err := writeFramedChunkLocked(p, data)
		if err == nil {
			p.diskBytes += n
			s.spilledBytes.Add(n)
			s.spillCount.Add(1)
		}
		p.mu.Unlock()
		return err
	}

	// Coalesce small worker flushes into bounded slabs to keep slice metadata
	// overhead tiny and maximize Phase 2 sequential throughput while accounting
	// for full backing-array capacity in liveMemBytes.
	var addedMem int64
	appended := false
	if len(p.chunks) > 0 {
		last := p.chunks[len(p.chunks)-1]
		if cap(last)-len(last) >= len(data) {
			p.chunks[len(p.chunks)-1] = append(last, data...)
			appended = true
		}
	}
	if !appended {
		slabCap := radixMemSlabBytes
		if s.spillTrigger > 0 {
			perPartCap := s.spillTrigger / int64(s.numParts*2)
			if perPartCap < 4096 {
				perPartCap = 4096
			}
			if int64(slabCap) > perPartCap {
				slabCap = int(perPartCap)
			}
		}
		if len(data) > slabCap {
			slabCap = len(data)
		}
		chunk := acquireRadixSpillChunk(slabCap)[:len(data)]
		copy(chunk, data)
		p.chunks = append(p.chunks, chunk)
		addedMem = int64(cap(chunk))
		p.memBytes += addedMem
		p.memBytesAtomic.Store(p.memBytes)
	}
	live := s.liveMemBytes.Add(addedMem)
	p.mu.Unlock()

	if s.spillTrigger > 0 && live > s.spillTrigger {
		if err := s.evictToTarget(s.spillTrigger * 3 / 4); err != nil {
			return err
		}
	}
	return nil
}

// evictToTarget spills the largest in-memory partitions to disk until
// liveMemBytes <= targetBytes (or no in-memory chunks remain).
func (s *radixSpillStore) evictToTarget(targetBytes int64) error {
	s.spillMu.Lock()
	defer s.spillMu.Unlock()

	for s.liveMemBytes.Load() > targetBytes {
		bestIdx := -1
		var bestBytes int64
		for i := range s.parts {
			if mb := s.parts[i].memBytesAtomic.Load(); mb > bestBytes {
				bestBytes = mb
				bestIdx = i
			}
		}
		if bestIdx < 0 || bestBytes == 0 {
			return nil
		}
		dir, err := s.ensureSpillDirLocked()
		if err != nil {
			return err
		}
		if err := s.spillPartitionLocked(bestIdx, dir); err != nil {
			return err
		}
	}
	return nil
}

func (s *radixSpillStore) spillPartitionLocked(partIdx int, dir string) error {
	p := &s.parts[partIdx]
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.memBytes == 0 && len(p.chunks) == 0 {
		return nil
	}
	if !p.spilled {
		path := filepath.Join(dir, fmt.Sprintf("part_%04d.bin", partIdx))
		f, err := os.Create(path)
		if err != nil {
			return fmt.Errorf("query: create spill partition file: %w", err)
		}
		p.spillPath = path
		p.spillFile = f
		if s.spillWriterBufBytes > 0 {
			p.spillBuf = bufio.NewWriterSize(f, s.spillWriterBufBytes)
			p.spillBufBytes = int64(s.spillWriterBufBytes)
			s.liveMemBytes.Add(p.spillBufBytes)
		}
		p.spilled = true
		s.spilledParts.Add(1)
	}
	var written int64
	for _, ch := range p.chunks {
		if err := writeFramedChunkLocked(p, ch); err != nil {
			return fmt.Errorf("query: write spill partition chunk: %w", err)
		}
		written += int64(len(ch))
	}
	freed := p.memBytes
	p.diskBytes += written
	chunks := p.chunks
	p.chunks = nil
	p.memBytes = 0
	p.memBytesAtomic.Store(0)
	releaseRadixSpillChunks(chunks)
	s.liveMemBytes.Add(-freed)
	s.spilledBytes.Add(written)
	s.spillCount.Add(1)
	return nil
}

// SealForRead flushes and closes all open Phase 1 spill writers so Phase 2
// workers can read each spilled partition independently without holding FDs
// open across all P partitions simultaneously.
func (s *radixSpillStore) SealForRead() error {
	for i := range s.parts {
		p := &s.parts[i]
		p.mu.Lock()
		if p.spillBuf != nil {
			flushErr := p.spillBuf.Flush()
			p.spillBuf = nil
			if p.spillBufBytes > 0 {
				s.liveMemBytes.Add(-p.spillBufBytes)
				p.spillBufBytes = 0
			}
			if flushErr != nil {
				_ = p.spillFile.Close()
				p.spillFile = nil
				p.mu.Unlock()
				return fmt.Errorf("query: flush spill partition %d: %w", i, flushErr)
			}
		}
		if p.spillFile != nil {
			if err := p.spillFile.Close(); err != nil {
				p.spillFile = nil
				p.mu.Unlock()
				return fmt.Errorf("query: close spill partition %d: %w", i, err)
			}
			p.spillFile = nil
		}
		p.mu.Unlock()
	}
	return nil
}

// EnsureMaxLiveBytes spills in-memory partitions (after SealForRead, or before
// Phase 2 begins) if liveMemBytes exceeds targetBytes, ensuring Phase 2 has
// adequate RAM headroom for active hash tables.
func (s *radixSpillStore) EnsureMaxLiveBytes(targetBytes int64) error {
	if targetBytes < 0 {
		targetBytes = 0
	}
	if s.liveMemBytes.Load() <= targetBytes {
		return nil
	}
	if err := s.evictToTarget(targetBytes); err != nil {
		return err
	}
	return s.SealForRead()
}

func (s *radixSpillStore) LiveMemBytes() int64 {
	return s.liveMemBytes.Load()
}

func (s *radixSpillStore) SpillDir() string {
	s.spillMu.Lock()
	defer s.spillMu.Unlock()
	return s.spillDir
}

func (s *radixSpillStore) PartitionRowCount(partIdx int) int64 {
	return s.parts[partIdx].rowCount
}

func (s *radixSpillStore) PartitionTotalBytes(partIdx int) int64 {
	return s.parts[partIdx].totalBytes
}

// ForEachChunk streams every packed tuple chunk belonging to partition partIdx
// (from memory or from its sealed spill file) to fn. Because it does not delete
// the partition's backing data, the caller may invoke ForEachChunk a second
// time if recursive sub-partitioning is triggered, and then call
// ReleasePartition(partIdx) once the partition is fully consumed.
func (s *radixSpillStore) ForEachChunk(partIdx int, scratchBuf *[]byte, fn func(chunk []byte) error) error {
	p := &s.parts[partIdx]
	if p.rowCount == 0 {
		return nil
	}
	if !p.spilled {
		for _, ch := range p.chunks {
			if len(ch) == 0 {
				continue
			}
			if err := fn(ch); err != nil {
				return err
			}
		}
		return nil
	}

	f, err := os.Open(p.spillPath)
	if err != nil {
		return fmt.Errorf("query: open spill partition %d: %w", partIdx, err)
	}
	defer func() { _ = f.Close() }()

	br := bufio.NewReaderSize(f, s.spillReaderBufBytes)
	var hdr [4]byte
	for {
		_, err := io.ReadFull(br, hdr[:])
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("query: read spill chunk header: %w", err)
		}
		n := int(binary.LittleEndian.Uint32(hdr[:]))
		if n == 0 {
			continue
		}
		buf := *scratchBuf
		if cap(buf) < n {
			buf = make([]byte, n)
		} else {
			buf = buf[:n]
		}
		if _, err := io.ReadFull(br, buf); err != nil {
			return fmt.Errorf("query: read spill chunk body: %w", err)
		}
		*scratchBuf = buf
		if err := fn(buf); err != nil {
			return err
		}
	}
}

// ReleasePartition immediately frees partition partIdx's in-memory chunks (and
// unlinks its spill file, if any) once Phase 2 finishes processing it.
func (s *radixSpillStore) ReleasePartition(partIdx int) {
	p := &s.parts[partIdx]
	p.mu.Lock()
	if p.memBytes > 0 {
		s.liveMemBytes.Add(-p.memBytes)
		p.memBytes = 0
		p.memBytesAtomic.Store(0)
	}
	chunks := p.chunks
	p.chunks = nil
	spillPath := p.spillPath
	p.spillPath = ""
	if p.spillBufBytes > 0 {
		s.liveMemBytes.Add(-p.spillBufBytes)
		p.spillBufBytes = 0
	}
	if p.spillFile != nil {
		_ = p.spillFile.Close()
		p.spillFile = nil
		p.spillBuf = nil
	}
	p.mu.Unlock()
	releaseRadixSpillChunks(chunks)
	if spillPath != "" {
		_ = os.Remove(spillPath)
	}
}

// Close closes any remaining open spill files, releases all in-memory chunks,
// and removes the temporary spill directory. Safe to call multiple times and
// safe on error/cancellation paths.
func (s *radixSpillStore) Close() {
	if s == nil || !s.closed.CompareAndSwap(false, true) {
		return
	}
	for i := range s.parts {
		p := &s.parts[i]
		p.mu.Lock()
		if p.spillBufBytes > 0 {
			s.liveMemBytes.Add(-p.spillBufBytes)
			p.spillBufBytes = 0
		}
		if p.spillFile != nil {
			_ = p.spillFile.Close()
			p.spillFile = nil
			p.spillBuf = nil
		}
		if p.memBytes > 0 {
			s.liveMemBytes.Add(-p.memBytes)
			p.memBytes = 0
			p.memBytesAtomic.Store(0)
		}
		chunks := p.chunks
		p.chunks = nil
		p.spillPath = ""
		p.mu.Unlock()
		releaseRadixSpillChunks(chunks)
	}
	s.spillMu.Lock()
	dir := s.spillDir
	s.spillDir = ""
	s.spillMu.Unlock()
	if dir != "" {
		_ = os.RemoveAll(dir)
	}
}
