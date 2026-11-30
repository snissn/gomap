//go:build unix

package valuelog

import (
	"os"
	"sync"

	"golang.org/x/sys/unix"
)

// retainInodeAcrossUnlink duplicates f's file descriptor with FD_CLOEXEC so the
// Unix kernel keeps the underlying inode alive after f.Close() and unlink until
// the returned release function is called, without leaking the descriptor to
// concurrent subprocesses. This prevents the filesystem from immediately
// reusing the freed inode for a concurrent segment creation while the
// stable-resource delete lease is still active.
func retainInodeAcrossUnlink(f *os.File) func() error {
	if f == nil {
		return nil
	}
	raw, err := f.SyscallConn()
	if err != nil {
		return nil
	}
	dupFD := -1
	var dupErr error
	if err := raw.Control(func(fd uintptr) {
		dupFD, dupErr = unix.FcntlInt(fd, unix.F_DUPFD_CLOEXEC, 0)
	}); err != nil || dupErr != nil || dupFD < 0 {
		return nil
	}
	var once sync.Once
	var closeErr error
	return func() error {
		once.Do(func() {
			closeErr = unix.Close(dupFD)
		})
		return closeErr
	}
}
