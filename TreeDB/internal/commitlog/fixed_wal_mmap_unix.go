//go:build darwin || linux || freebsd || netbsd || openbsd

package commitlog

import (
	"os"

	"github.com/snissn/gomap/TreeDB/internal/durabilitycut"
	"golang.org/x/sys/unix"
)

func mapFixedWALWritable(file *os.File, capacity int64) ([]byte, error) {
	if file == nil || capacity <= 0 || durabilitycut.Enabled() {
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
