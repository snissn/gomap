//go:build js && wasm

package rootpublication

import (
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"syscall"

	"github.com/snissn/gomap/TreeDB/internal/browserfs"
	"github.com/snissn/gomap/TreeDB/internal/stableio"
)

func stableRelativeNamespaceSupported() bool            { return browserfs.Mounted() }
func stableNamespaceCreationPersistsThroughChild() bool { return false }

func openStableParent(path string) (*os.File, error) { return openStableParentNamed(path, path) }
func openStableParentNamed(path, diagnostic string) (*os.File, error) {
	if !browserfs.Mounted() {
		return nil, ErrStableIdentityUnsupported
	}
	return browserfs.Open(path, diagnostic, os.O_RDONLY|syscall.O_DIRECTORY, 0)
}

func withChild(parent *os.File, name string, fn func(string) error) error {
	return browserfs.WithDescriptor(parent, func(fdPath string) error {
		path, err := browserfs.Child(fdPath, name)
		if err != nil {
			return err
		}
		return fn(path)
	})
}

func openStableChildFile(parent *os.File, name string, flags int, perm os.FileMode) (out *os.File, err error) {
	err = withChild(parent, name, func(path string) error {
		var e error
		out, e = browserfs.Open(path, filepath.Join(parent.Name(), name), flags, perm)
		return e
	})
	return out, err
}

func openOrCreateStableChildDirectory(parent *os.File, name string, mode os.FileMode) (out *os.File, err error) {
	err = withChild(parent, name, func(path string) error {
		if e := os.Mkdir(path, mode); e != nil && !errors.Is(e, os.ErrExist) {
			return e
		}
		var e error
		out, e = browserfs.Open(path, filepath.Join(parent.Name(), name), os.O_RDONLY|syscall.O_DIRECTORY, 0)
		return e
	})
	return out, err
}

func openStableAnonymousFile(*os.File, os.FileMode) (*os.File, error) {
	return nil, ErrNamespacePersistenceUnsupported
}

func removeStableChildFile(parent *os.File, name string) error {
	err := withChild(parent, name, func(path string) error { return syscall.Unlink(path) })
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

func twoChildren(parent *os.File, oldName, newName string, operation func(string, string) error) error {
	return withChild(parent, oldName, func(oldPath string) error {
		return withChild(parent, newName, func(newPath string) error { return operation(oldPath, newPath) })
	})
}

func renameStableChildFile(parent *os.File, oldName, newName string) error {
	return twoChildren(parent, oldName, newName, os.Rename)
}

func linkStableChildFileNoReplace(parent *os.File, oldName, newName string) error {
	return twoChildren(parent, oldName, newName, os.Link)
}

func stableCrossParentMoveNoReplaceSupported() bool { return false }
func moveStableChildFileNoReplace(*os.File, *os.File, string, *os.File, string) (bool, error) {
	return false, ErrNamespacePersistenceUnsupported
}
func installStableFileHandleNoReplace(*os.File, *os.File, string) (bool, error) {
	return false, ErrNamespacePersistenceUnsupported
}

func duplicateStableFile(file *os.File) (*os.File, error) {
	if file == nil {
		return nil, os.ErrInvalid
	}
	return stableio.DuplicateFile(file, stableDuplicateFileName(file.Name(), "#stable-pin"))
}
func duplicateStableSyncFile(file *os.File) (*os.File, error) { return duplicateStableFile(file) }

func platformStableIdentityFromFile(file *os.File) (StableIdentity, error) {
	if file == nil || !browserfs.Mounted() {
		return StableIdentity{}, ErrStableIdentityUnsupported
	}
	info, err := file.Stat()
	if err != nil {
		return StableIdentity{}, err
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok || stat.Ino == 0 {
		return StableIdentity{}, ErrStableIdentityUnsupported
	}
	var objectID [16]byte
	binary.LittleEndian.PutUint64(objectID[:8], uint64(stat.Dev))
	binary.LittleEndian.PutUint64(objectID[8:], stat.Ino)
	return StableIdentity{Platform: "js-opfs", VolumeID: uint64(stat.Dev), ObjectID: objectID}, nil
}

func syncStableNamespace(parent *os.File) error {
	if !browserfs.Mounted() {
		return ErrNamespacePersistenceUnsupported
	}
	return parent.Sync()
}
