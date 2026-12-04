//go:build wasip1 && wasm

// Package wasiport binds the experimental Preview 1 guest to an exclusive
// native host lease and a real native directory barrier.
package wasiport

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"unsafe"
)

var ErrHostLease = errors.New("treedb: WASI host does not hold the exclusive store lease")

//go:wasmimport treedb_host lease_present
func leasePresent() uint32

//go:wasmimport treedb_host sync_dir
func syncDir(path *byte, length uint32) uint32

//go:wasmimport wasi_snapshot_preview1 path_create_directory
func pathMkdir(fd int32, path *byte, length uint32) uint32

//go:wasmimport wasi_snapshot_preview1 path_unlink_file
func pathUnlink(fd int32, path *byte, length uint32) uint32

//go:wasmimport wasi_snapshot_preview1 path_rename
func pathRename(oldFD int32, old *byte, oldLen uint32, newFD int32, new *byte, newLen uint32) uint32

//go:wasmimport wasi_snapshot_preview1 path_link
func pathLink(oldFD int32, flags uint32, old *byte, oldLen uint32, newFD int32, new *byte, newLen uint32) uint32

type descriptorStat struct {
	Type    uint8
	_       uint8
	Flags   uint16
	_       uint32
	Base    uint64
	Inherit uint64
}

//go:wasmimport wasi_snapshot_preview1 fd_fdstat_get
func descriptorInfo(fd int32, data unsafe.Pointer) uint32

func Held() bool { return leasePresent() == 1 }

func WithFD(file *os.File, fn func(int) error) error {
	if file == nil {
		return os.ErrInvalid
	}
	if !Held() {
		return ErrHostLease
	}
	raw, err := file.SyscallConn()
	if err != nil {
		return err
	}
	var ret error
	if err := raw.Control(func(fd uintptr) { ret = fn(int(fd)) }); err != nil {
		return errors.Join(err, ret)
	}
	return ret
}

func fromErrno(err uint32) error {
	if err == 0 {
		return nil
	}
	return syscall.Errno(err)
}

func childOK(name string) bool {
	return name != "" && name != "." && name != ".." && !strings.ContainsAny(name, "/\\\x00")
}

func OpenChild(parent *os.File, name string, flags int, mode os.FileMode) (file *os.File, err error) {
	if !childOK(name) {
		return nil, os.ErrInvalid
	}
	err = WithFD(parent, func(fd int) error {
		path := filepath.Join(parent.Name(), name)
		out, e := syscall.Openat(fd, name, flags|syscall.O_NOFOLLOW, uint32(mode.Perm()))
		if e != nil {
			return &os.PathError{Op: "openat", Path: path, Err: e}
		}
		file = os.NewFile(uintptr(out), path)
		if file == nil {
			return errors.Join(os.ErrInvalid, syscall.Close(out))
		}
		return nil
	})
	return file, err
}

func Mkdir(parent *os.File, name string) error {
	if !childOK(name) {
		return os.ErrInvalid
	}
	return WithFD(parent, func(fd int) error {
		return fromErrno(pathMkdir(int32(fd), unsafe.StringData(name), uint32(len(name))))
	})
}

func Unlink(parent *os.File, name string) error {
	if !childOK(name) {
		return os.ErrInvalid
	}
	return WithFD(parent, func(fd int) error {
		return fromErrno(pathUnlink(int32(fd), unsafe.StringData(name), uint32(len(name))))
	})
}

func Transfer(parent *os.File, old, new string, link bool) error {
	if !childOK(old) || !childOK(new) {
		return os.ErrInvalid
	}
	return WithFD(parent, func(fd int) error {
		o, n := unsafe.StringData(old), unsafe.StringData(new)
		if link {
			return fromErrno(pathLink(int32(fd), 0, o, uint32(len(old)), int32(fd), n, uint32(len(new))))
		}
		return fromErrno(pathRename(int32(fd), o, uint32(len(old)), int32(fd), n, uint32(len(new))))
	})
}

// Duplicate reopens a named regular file without create/truncate and checks
// its identity against the pinned descriptor. Preview 1 has no dup. An
// unlinked/rebound pathname fails instead of transferring wrong authority.
func Duplicate(file *os.File) (duplicate *os.File, err error) {
	err = WithFD(file, func(source int) error {
		var before, after syscall.Stat_t
		if e := syscall.Fstat(source, &before); e != nil {
			return e
		}
		dir := before.Filetype == syscall.FILETYPE_DIRECTORY
		mode := syscall.O_RDONLY | syscall.O_NOFOLLOW
		if dir {
			mode |= syscall.O_DIRECTORY
		} else {
			const rightRead, rightWrite = 1 << 1, 1 << 6
			var rights descriptorStat
			if e := fromErrno(descriptorInfo(int32(source), unsafe.Pointer(&rights))); e != nil {
				return e
			}
			if rights.Base&rightWrite != 0 {
				if rights.Base&rightRead != 0 {
					mode |= syscall.O_RDWR
				} else {
					mode |= syscall.O_WRONLY
				}
			}
			if rights.Flags&1 != 0 {
				mode |= syscall.O_APPEND
			}
		}
		var fd int
		var e error
		if dir {
			fd, e = syscall.Openat(source, ".", mode, 0)
		} else {
			fd, e = syscall.Open(file.Name(), mode, 0)
		}
		if e != nil {
			return fmt.Errorf("retained WASI reopen %q (directory=%t): %w", file.Name(), dir, e)
		}
		if e = syscall.Fstat(fd, &after); e != nil {
			return errors.Join(e, syscall.Close(fd))
		}
		if before.Ino == 0 || before.Ino != after.Ino || before.Dev != after.Dev || before.Filetype != after.Filetype {
			return errors.Join(errors.New("treedb: WASI reopening changed retained file identity"), syscall.Close(fd))
		}
		// The actual path stays in Name for later checked reopens.
		duplicate = os.NewFile(uintptr(fd), file.Name())
		if duplicate == nil {
			return errors.Join(os.ErrInvalid, syscall.Close(fd))
		}
		return nil
	})
	return duplicate, err
}

// SyncDirectory checks the name against the retained directory before asking
// the exclusive host to execute the real native directory barrier.
func SyncDirectory(file *os.File) error {
	return WithFD(file, func(fd int) error {
		var pinned, atPath syscall.Stat_t
		name := file.Name()
		if e := syscall.Fstat(fd, &pinned); e != nil {
			return e
		}
		if e := syscall.Lstat(name, &atPath); e != nil {
			return e
		}
		if pinned.Filetype != syscall.FILETYPE_DIRECTORY || atPath.Filetype != syscall.FILETYPE_DIRECTORY ||
			pinned.Ino == 0 || pinned.Ino != atPath.Ino || pinned.Dev != atPath.Dev {
			return errors.New("treedb: WASI retained directory is no longer named by its host lease path")
		}
		return fromErrno(syncDir(unsafe.StringData(name), uint32(len(name))))
	})
}
