//go:build wasip1 && wasm

package rootpublication

import (
	"encoding/binary"
	"errors"
	"os"
	"syscall"

	"github.com/snissn/gomap/TreeDB/internal/wasiport"
)

func stableRelativeNamespaceSupported() bool            { return wasiport.Held() }
func stableNamespaceCreationPersistsThroughChild() bool { return false }

func openStableParent(path string) (*os.File, error) { return openStableParentNamed(path, path) }
func openStableParentNamed(path, _ string) (*os.File, error) {
	if !wasiport.Held() {
		return nil, wasiport.ErrHostLease
	}
	return os.OpenFile(path, os.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW, 0)
}
func openStableChildFile(parent *os.File, name string, flags int, mode os.FileMode) (*os.File, error) {
	return wasiport.OpenChild(parent, name, flags, mode)
}
func openOrCreateStableChildDirectory(parent *os.File, name string, mode os.FileMode) (*os.File, error) {
	if err := wasiport.Mkdir(parent, name); err != nil && !errors.Is(err, os.ErrExist) {
		return nil, err
	}
	return wasiport.OpenChild(parent, name, os.O_RDONLY|syscall.O_DIRECTORY, mode)
}
func removeStableChildFile(parent *os.File, name string) error {
	err := wasiport.Unlink(parent, name)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}
func renameStableChildFile(parent *os.File, oldName, newName string) error {
	return wasiport.Transfer(parent, oldName, newName, false)
}
func linkStableChildFileNoReplace(parent *os.File, oldName, newName string) error {
	return wasiport.Transfer(parent, oldName, newName, true)
}
func openStableAnonymousFile(*os.File, os.FileMode) (*os.File, error) {
	return nil, ErrNamespacePersistenceUnsupported
}
func stableCrossParentMoveNoReplaceSupported() bool { return false }
func moveStableChildFileNoReplace(*os.File, *os.File, string, *os.File, string) (bool, error) {
	return false, ErrNamespacePersistenceUnsupported
}
func installStableFileHandleNoReplace(*os.File, *os.File, string) (bool, error) {
	return false, ErrNamespacePersistenceUnsupported
}

func duplicateStableFile(file *os.File) (*os.File, error)     { return wasiport.Duplicate(file) }
func duplicateStableSyncFile(file *os.File) (*os.File, error) { return wasiport.Duplicate(file) }

func platformStableIdentityFromFile(file *os.File) (id StableIdentity, err error) {
	err = wasiport.WithFD(file, func(fd int) error {
		var stat syscall.Stat_t
		if e := syscall.Fstat(fd, &stat); e != nil {
			return e
		}
		if stat.Ino == 0 {
			return ErrStableIdentityUnsupported
		}
		var obj [16]byte
		binary.LittleEndian.PutUint64(obj[:8], stat.Dev)
		binary.LittleEndian.PutUint64(obj[8:], stat.Ino)
		id = StableIdentity{Platform: "wasip1", VolumeID: stat.Dev, ObjectID: obj}
		return nil
	})
	return id, err
}
func syncStableNamespace(parent *os.File) error { return wasiport.SyncDirectory(parent) }
