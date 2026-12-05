//go:build js && wasm

package stableio

import (
	"os"

	"github.com/snissn/gomap/TreeDB/internal/browserfs"
)

func DuplicateFile(file *os.File, diagnosticName string) (duplicate *os.File, err error) {
	err = browserfs.WithDescriptor(file, func(path string) error {
		var e error
		duplicate, e = browserfs.Open(path, diagnosticName, os.O_RDONLY, 0)
		return e
	})
	return duplicate, err
}

func SyncFile(file *os.File) error {
	if !browserfs.Mounted() {
		return ErrFilePersistenceUnsupported
	}
	return file.Sync()
}
