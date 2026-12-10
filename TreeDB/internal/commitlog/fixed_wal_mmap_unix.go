//go:build darwin || linux || freebsd || netbsd || openbsd

package commitlog

import (
	"os"
	"runtime"
	"sync/atomic"
	"unsafe"

	"github.com/snissn/gomap/TreeDB/internal/durabilitycut"
	"golang.org/x/sys/unix"
)

const fixedWALRelaxedFrontierOffset = 40

func fixedWALWritableMmapArchSupported() bool {
	return runtime.GOARCH == "amd64" || runtime.GOARCH == "arm64"
}

func mapFixedWALWritable(file *os.File, capacity int64) ([]byte, error) {
	if file == nil || capacity <= 0 || durabilitycut.Enabled() || !fixedWALWritableMmapArchSupported() {
		return nil, nil
	}
	if uint64(capacity) > uint64(^uint(0)>>1) {
		return nil, nil
	}
	mapped, err := unix.Mmap(int(file.Fd()), 0, int(capacity), unix.PROT_READ|unix.PROT_WRITE, unix.MAP_SHARED)
	if err != nil {
		return nil, err
	}
	_ = unix.Madvise(mapped, unix.MADV_WILLNEED)
	return mapped, nil
}

func storeFixedWALRelaxedFrontier(mapped []byte, end int64) {
	if len(mapped) < fixedWALRelaxedFrontierOffset+8 || end < fixedWALHeaderSize {
		return
	}
	// Little-endian amd64/arm64 atomic 8-byte store with release semantics so
	// every preceding extent store is visible before relaxedFrontier advances.
	atomic.StoreUint64((*uint64)(unsafe.Pointer(&mapped[fixedWALRelaxedFrontierOffset])), uint64(end))
}

func mapFixedWALReadOnly(file *os.File, capacity int64) ([]byte, error) {
	if file == nil || capacity <= 0 || durabilitycut.Enabled() {
		return nil, nil
	}
	if uint64(capacity) > uint64(^uint(0)>>1) {
		return nil, nil
	}
	mapped, err := unix.Mmap(int(file.Fd()), 0, int(capacity), unix.PROT_READ, unix.MAP_SHARED)
	if err != nil {
		return nil, err
	}
	_ = unix.Madvise(mapped, unix.MADV_SEQUENTIAL)
	return mapped, nil
}

func unmapFixedWAL(b []byte) {
	if len(b) == 0 {
		return
	}
	_ = unix.Munmap(b)
}
