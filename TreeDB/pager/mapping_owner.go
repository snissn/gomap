package pager

import (
	"errors"
	"math"
	"os"
	"unsafe"

	"github.com/snissn/gomap/TreeDB/page"
)

var ErrMappingAuthority = errors.New("pager: missing constructor mapping authority")

// mappingOwner is issued only by the physical mapping constructor. chunks is a
// read view, never a source of partial-unmap authority.
type mappingOwner struct {
	data           []byte
	extent, offset uintptr
	issued         bool
	subchunk       bool
}

// adaptiveMmapSpanTargetBytes caps the coalesced OS mmap span size when
// chunkSize is smaller than 4 MiB (for example 256 KiB default/embedded chunks).
// Coalescing up to 4 MiB per mmap prevents Linux vm.max_map_count (65530)
// exhaustion on multi-gigabyte index.db files while preserving 256 KiB initial
// disk footprint for small databases.
const adaptiveMmapSpanTargetBytes int64 = 4 << 20

func maxMmapSpanChunks(chunkSize int64) int {
	if !nativePartialMappingSupported() || chunkSize <= 0 || chunkSize >= adaptiveMmapSpanTargetBytes {
		return 1
	}
	if adaptiveMmapSpanTargetBytes%chunkSize != 0 {
		return 1
	}
	return int(adaptiveMmapSpanTargetBytes / chunkSize)
}

// ExpectedAllocatedSize returns the steady-state file size (in bytes) that an
// incrementally grown file-backed pager with chunkSize will allocate for pages
// logical pages, accounting for async pre-grow near chunk boundaries and
// adaptive 4 MiB mmap span coalescing once growth crosses
// adaptiveMmapSpanTargetBytes.
func ExpectedAllocatedSize(pages uint64, chunkSize int64) int64 {
	if chunkSize <= 0 {
		return 0
	}
	if pages == 0 {
		return chunkSize
	}
	if pages > uint64(math.MaxInt64/page.PageSize) {
		return math.MaxInt64
	}
	logicalBytes := int64(pages) * page.PageSize
	if logicalBytes > math.MaxInt64-(chunkSize-1) {
		return math.MaxInt64
	}
	target := ((logicalBytes + chunkSize - 1) / chunkSize) * chunkSize
	if chunkSize >= minAsyncPregrowChunkSize && target-logicalBytes < chunkSize/2 {
		if target > math.MaxInt64-chunkSize {
			return math.MaxInt64
		}
		target += chunkSize
	}
	if target > adaptiveMmapSpanTargetBytes && maxMmapSpanChunks(chunkSize) > 1 {
		if target > math.MaxInt64-(adaptiveMmapSpanTargetBytes-1) {
			return math.MaxInt64
		}
		target = ((target + adaptiveMmapSpanTargetBytes - 1) / adaptiveMmapSpanTargetBytes) * adaptiveMmapSpanTargetBytes
	}
	return target
}

func mappingExtent(length int) (uintptr, error) {
	page := uintptr(os.Getpagesize())
	n := uintptr(length)
	if length <= 0 || n > ^uintptr(0)-(page-1) {
		return 0, ErrMappingAuthority
	}
	return (n + page - 1) / page * page, nil
}
func (m *mappingOwner) remaining() uintptr {
	if m == nil || m.offset > m.extent {
		return 0
	}
	return m.extent - m.offset
}
func (m *mappingOwner) matches(data []byte) bool {
	return m.issued && m.offset == 0 && len(data) > 0 && len(data) <= len(m.data) && unsafe.SliceData(data) == unsafe.SliceData(m.data)
}
