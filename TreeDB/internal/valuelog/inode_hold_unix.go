//go:build unix

package valuelog

import (
	"os"
	"sync"
	"syscall"
)

// retainInodeAcrossUnlink duplicates f's file descriptor so the Unix kernel
// keeps the underlying inode alive after f.Close() and unlink until the
// returned release function is called. This prevents the filesystem from
// immediately reusing the freed inode for a concurrent segment creation while
// the stable-resource delete lease is still active.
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
		dupFD, dupErr = syscall.Dup(int(fd))
	}); err != nil || dupErr != nil || dupFD < 0 {
		return nil
	}
	var once sync.Once
	var closeErr error
	return func() error {
		once.Do(func() {
			closeErr = syscall.Close(dupFD)
		})
		return closeErr
	}
}
