package commitlog

import (
	"bytes"
	"encoding/binary"
	"os"
	"runtime"
	"sync"
	"sync/atomic"

	"github.com/snissn/gomap/TreeDB/internal/crc"
	"github.com/snissn/gomap/TreeDB/internal/durabilitycut"
)

const fixedWALCleanupScanChunkSize = 512

type fixedWALCleanupScanChunk struct {
	cands   [fixedWALCleanupScanChunkSize]fixedWALMappedCandidate
	results [fixedWALCleanupScanChunkSize]fixedWALMappedExtentResult
}

var fixedWALCleanupScanChunkPool = sync.Pool{
	New: func() any {
		return new(fixedWALCleanupScanChunk)
	},
}

// TryScanFixedWALFileLSNs streams validated command-frame LSNs from an intact
// unencrypted fixed-WAL file in bounded L2-cache-sized chunks without building
// full-segment extents/validatedFrames slices.
//
// When handled is true, every extent header/footer witness, zero-padding gap,
// extent CRC, frame CRC, command envelope, LSN monotonicity, and trailing-zero
// invariant has been verified with the same strictness as OpenReader +
// ScanValidatedCommandFrameLSNs. When any non-intact, corrupt, incomplete,
// uncommitted-tail, or unsupported case is encountered, it returns
// handled=false, err=nil so the caller falls back to OpenReader for exact
// recovery and error classification.
func TryScanFixedWALFileLSNs(file *os.File, opts Options, maxWorkers int, emit func(lsn uint64, logicalEnd int64) error) (logicalSize int64, emptyFixed bool, handled bool, err error) {
	if file == nil || opts.Cipher != nil || durabilitycut.Enabled() {
		return 0, false, false, nil
	}
	info, statErr := file.Stat()
	if statErr != nil || !info.Mode().IsRegular() {
		return 0, false, false, nil
	}
	fileSize := info.Size()
	if fileSize < fixedWALHeaderSize || uint64(fileSize) > uint64(^uint(0)>>1) {
		return 0, false, false, nil
	}
	mapped, mapErr := mapFixedWALReadOnly(file, fileSize)
	if mapErr != nil || int64(len(mapped)) < fileSize {
		unmapFixedWAL(mapped)
		return 0, false, false, nil
	}
	defer unmapFixedWAL(mapped)

	if !bytes.Equal(mapped[:8], fixedWALMagic[:]) {
		return 0, false, false, nil
	}
	capacity := int64(binary.LittleEndian.Uint64(mapped[24:32]))
	if capacity != fileSize || capacity < fixedWALHeaderSize {
		return 0, false, false, nil
	}
	if crc.Checksum(mapped[:32]) != binary.LittleEndian.Uint32(mapped[32:36]) || !allZeroBytes(mapped[36:fixedWALRelaxedFrontierOffset]) {
		return 0, false, false, nil
	}
	relaxedFrontier := int64(binary.LittleEndian.Uint64(mapped[fixedWALRelaxedFrontierOffset : fixedWALRelaxedFrontierOffset+8]))
	if !allZeroBytes(mapped[fixedWALRelaxedFrontierOffset+8 : fixedWALHeaderSize]) {
		return 0, false, false, nil
	}
	if relaxedFrontier != 0 && (relaxedFrontier < fixedWALHeaderSize || relaxedFrontier > capacity || relaxedFrontier%32 != 0) {
		return 0, false, false, nil
	}
	var identity [16]byte
	copy(identity[:], mapped[8:24])
	maxSegmentSize := normalizeMaxSegmentSize(opts.MaxSegmentSize)

	procs := runtime.GOMAXPROCS(0)
	workers := maxWorkers
	if workers <= 0 {
		workers = min(procs, 8)
	} else {
		workers = min(workers, min(procs, 8))
	}
	if workers < 1 {
		workers = 1
	}

	chunk := fixedWALCleanupScanChunkPool.Get().(*fixedWALCleanupScanChunk)
	defer func() {
		clear(chunk.results[:])
		fixedWALCleanupScanChunkPool.Put(chunk)
	}()

	if workers > 1 && len(mapped) >= 1<<20 {
		prefaultMappedReadOnly(mapped, workers)
	}

	pos := int64(fixedWALHeaderSize)
	logical := int64(0)
	var lastLSN uint64

	for pos < capacity {
		n := 0
		hitEOF := false
		for n < fixedWALCleanupScanChunkSize && pos < capacity {
			count := min(int64(fixedWALWitnessSize), capacity-pos)
			probe := mapped[pos : pos+count]
			if probe[0] == 0 && allZeroBytes(probe) {
				rem := mapped[pos+count : capacity]
				if len(rem) > 0 && !allZeroBytesParallel(rem, workers) {
					return 0, false, false, nil
				}
				hitEOF = true
				break
			}
			if relaxedFrontier > 0 && pos == relaxedFrontier {
				return 0, false, false, nil
			}
			if !validFixedWALWitnessPrefix(probe, fixedWALExtentMagic, identity, pos) {
				return 0, false, false, nil
			}
			start := int64(binary.LittleEndian.Uint64(probe[32:40]))
			length := int64(binary.LittleEndian.Uint64(probe[40:48]))
			end := int64(binary.LittleEndian.Uint64(probe[48:56]))
			remaining := capacity - pos
			if remaining < 2*fixedWALWitnessSize || length <= 0 || length > remaining-2*fixedWALWitnessSize || uint64(length) > uint64(^uint(0)>>1) {
				return 0, false, false, nil
			}
			footerOffset := fixedWALAlign(pos + fixedWALWitnessSize + length)
			if footerOffset > capacity-fixedWALWitnessSize {
				return 0, false, false, nil
			}
			if start != logical || end != footerOffset+fixedWALWitnessSize || end > capacity || end < pos {
				return 0, false, false, nil
			}
			if relaxedFrontier > 0 && pos < relaxedFrontier && end > relaxedFrontier {
				return 0, false, false, nil
			}
			chunk.cands[n] = fixedWALMappedCandidate{
				pos:           pos,
				start:         start,
				length:        length,
				end:           end,
				wantExtentCRC: binary.LittleEndian.Uint32(probe[72:76]),
				wantFirst:     binary.LittleEndian.Uint64(probe[56:64]),
				wantLast:      binary.LittleEndian.Uint64(probe[64:72]),
			}
			n++
			logical += length
			pos = end
		}

		if n > 0 {
			validateOne := func(i int) {
				c := chunk.cands[i]
				probe := mapped[c.pos : c.pos+fixedWALWitnessSize]
				footerOffset := c.end - fixedWALWitnessSize
				padding := mapped[c.pos+fixedWALWitnessSize+c.length : footerOffset]
				if !validFixedWALWitnessBodyCRC(probe) || !allZeroBytes(padding) {
					chunk.results[i] = fixedWALMappedExtentResult{footerMismatch: true}
					return
				}
				footer := mapped[footerOffset : footerOffset+fixedWALWitnessSize]
				if !validFixedWALFooterForHeader(probe, footer) {
					chunk.results[i] = fixedWALMappedExtentResult{footerMismatch: true}
					return
				}
				payload := mapped[c.pos+fixedWALWitnessSize : c.pos+fixedWALWitnessSize+c.length]
				validateFixedWALExtentIntoResult(payload, c.start, &chunk.results[i])
			}

			if workers > 1 && n >= 8 {
				wCount := min(workers, n)
				const subChunk = 32
				var wg sync.WaitGroup
				var cursor atomic.Int64
				for w := 0; w < wCount; w++ {
					wg.Add(1)
					go func() {
						defer wg.Done()
						for {
							lo := int(cursor.Add(subChunk) - subChunk)
							if lo >= n {
								return
							}
							hi := min(lo+subChunk, n)
							for i := lo; i < hi; i++ {
								validateOne(i)
							}
						}
					}()
				}
				wg.Wait()
			} else {
				for i := 0; i < n; i++ {
					validateOne(i)
				}
			}

			for i := 0; i < n; i++ {
				c := chunk.cands[i]
				res := &chunk.results[i]
				if res.footerMismatch || res.err != nil || res.extentCRC != c.wantExtentCRC || res.first != c.wantFirst || res.last != c.wantLast {
					return 0, false, false, nil
				}
				if lastLSN != 0 && res.first <= lastLSN {
					return 0, false, false, nil
				}
				if res.hasSingle {
					if maxSegmentSize > 0 && res.singleFrame.payloadLen > maxSegmentSize {
						return 0, false, false, nil
					}
					if emit != nil {
						if emitErr := emit(res.singleFrame.lsn, res.singleFrame.logicalEnd); emitErr != nil {
							return logical, false, true, emitErr
						}
					}
				} else {
					for _, frame := range res.extraFrames {
						if maxSegmentSize > 0 && frame.payloadLen > maxSegmentSize {
							return 0, false, false, nil
						}
						if emit != nil {
							if emitErr := emit(frame.lsn, frame.logicalEnd); emitErr != nil {
								return logical, false, true, emitErr
							}
						}
					}
				}
				lastLSN = res.last
			}
			clear(chunk.results[:n])
		}

		if hitEOF {
			break
		}
	}

	return logical, logical == 0, true, nil
}

// allZeroBytesParallel verifies that every byte in p is zero, using parallel
// 32-byte word-OR scans with early exit for large zeroed fixed-WAL tails.
func allZeroBytesParallel(p []byte, workers int) bool {
	const (
		minParallelBytes = 256 << 10
		subChunkBytes    = 128 << 10
	)
	if len(p) == 0 {
		return true
	}
	if workers <= 1 || len(p) < minParallelBytes {
		return allZeroBytes(p)
	}
	wCount := min(workers, len(p)/subChunkBytes)
	if wCount <= 1 {
		return allZeroBytes(p)
	}
	var nonZero atomic.Bool
	var wg sync.WaitGroup
	chunkLen := (len(p) + wCount - 1) / wCount
	chunkLen = (chunkLen + 31) &^ 31
	for w := 0; w < wCount; w++ {
		lo := w * chunkLen
		if lo >= len(p) {
			break
		}
		hi := min(lo+chunkLen, len(p))
		wg.Add(1)
		go func(slice []byte) {
			defer wg.Done()
			for off := 0; off < len(slice); off += subChunkBytes {
				if nonZero.Load() {
					return
				}
				end := min(off+subChunkBytes, len(slice))
				if !allZeroBytes(slice[off:end]) {
					nonZero.Store(true)
					return
				}
			}
		}(p[lo:hi])
	}
	wg.Wait()
	return !nonZero.Load()
}

var prefaultMappedSink atomic.Uint64

// prefaultMappedReadOnly touches one byte per OS page across workers so
// read-only mmap page-table installation runs in parallel before the serial
// fixed-WAL extent walk.
func prefaultMappedReadOnly(mapped []byte, workers int) {
	pageSize := os.Getpagesize()
	if pageSize <= 0 {
		pageSize = 4096
	}
	wCount := min(workers, len(mapped)/(256<<10))
	if wCount <= 1 {
		return
	}
	chunkLen := ((len(mapped) + wCount - 1) / wCount)
	chunkLen = ((chunkLen + pageSize - 1) / pageSize) * pageSize
	var wg sync.WaitGroup
	for w := 0; w < wCount; w++ {
		lo := w * chunkLen
		if lo >= len(mapped) {
			break
		}
		hi := min(lo+chunkLen, len(mapped))
		wg.Add(1)
		go func(slice []byte) {
			defer wg.Done()
			var acc uint64
			for off := 0; off < len(slice); off += pageSize {
				acc += uint64(slice[off])
			}
			if acc == ^uint64(0) {
				prefaultMappedSink.Store(acc)
			}
		}(mapped[lo:hi])
	}
	wg.Wait()
}
