//go:build js && wasm

package lockfile

import (
	"os"
	"syscall/js"

	"github.com/snissn/gomap/TreeDB/internal/browserfs"
)

// The mount holds one exclusive origin/store Web Lock for this worker's entire
// lifetime. processLocks still arbitrates logical paths inside this Go runtime.
func browserLockCall(f *os.File, operation string) error {
	if !browserfs.Mounted() {
		return ErrUnsupported
	}
	raw, err := f.SyscallConn()
	if err != nil {
		return err
	}
	var lockErr error
	if err := raw.Control(func(fd uintptr) {
		switch js.Global().Get("fs").Call(operation, int(fd)).String() {
		case "":
		case "EBUSY":
			lockErr = ErrLocked
		default:
			lockErr = ErrUnsupported
		}
	}); err != nil {
		return err
	}
	return lockErr
}

func lockFile(f *os.File) error       { return browserLockCall(f, "treedbLock") }
func lockFileShared(f *os.File) error { return lockFile(f) }
func unlockFile(f *os.File) error     { return browserLockCall(f, "treedbUnlock") }
