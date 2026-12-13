//go:build linux

package commitlog

import (
	"io"
	"os"

	"golang.org/x/sys/unix"
)

const fixedWALSupportsPwritev = true

func writeFixedAtParts(file *os.File, offset int64, header, frame, tail []byte) (uint64, error) {
	if file == nil {
		return 0, os.ErrInvalid
	}
	rawConn, err := file.SyscallConn()
	if err != nil {
		return 0, err
	}
	parts := [3][]byte{header, frame, tail}
	remaining := parts[:]
	var syscalls uint64
	var opErr error
	ctrlErr := rawConn.Control(func(fd uintptr) {
		for len(remaining) > 0 {
			for len(remaining) > 0 && len(remaining[0]) == 0 {
				remaining = remaining[1:]
			}
			if len(remaining) == 0 {
				return
			}
			syscalls++
			n, werr := unix.Pwritev(int(fd), remaining, offset)
			if werr != nil {
				if werr == unix.EINTR || werr == unix.EAGAIN {
					continue
				}
				opErr = werr
				return
			}
			if n <= 0 {
				opErr = io.ErrShortWrite
				return
			}
			offset += int64(n)
			written := n
			for written > 0 && len(remaining) > 0 {
				if written >= len(remaining[0]) {
					written -= len(remaining[0])
					remaining = remaining[1:]
					continue
				}
				remaining[0] = remaining[0][written:]
				written = 0
			}
		}
	})
	if ctrlErr != nil {
		return syscalls, ctrlErr
	}
	return syscalls, opErr
}

// hintFixedWALWriteback asynchronously initiates writeback for a bounded
// fixed-WAL initialization chunk without blocking on per-chunk completion or
// issuing a journal-wide fsync barrier. Non-blocking SYNC_FILE_RANGE_WRITE
// drips dirty pages to storage steadily while avoiding synchronous writeback
// drains that contend with concurrent foreground fdatasyncs; the mandatory
// final fixedWALInitializeSync still guarantees full durability before
// publication.
func hintFixedWALWriteback(file *os.File, offset, length int64) {
	if file == nil || length <= 0 {
		return
	}
	rawConn, err := file.SyscallConn()
	if err != nil {
		return
	}
	const flags = unix.SYNC_FILE_RANGE_WRITE
	_ = rawConn.Control(func(fd uintptr) {
		_ = unix.SyncFileRange(int(fd), offset, length, flags)
	})
}
