//go:build wasip1 && wasm

package stableio

import (
	"os"

	"github.com/snissn/gomap/TreeDB/internal/wasiport"
)

func DuplicateFile(file *os.File, _ string) (*os.File, error) { return wasiport.Duplicate(file) }
func SyncFile(file *os.File) error {
	if !wasiport.Held() {
		return wasiport.ErrHostLease
	}
	info, err := file.Stat()
	if err != nil {
		return err
	}
	if info.IsDir() {
		return wasiport.SyncDirectory(file)
	}
	return file.Sync()
}
func SyncDirectory(file *os.File) error { return wasiport.SyncDirectory(file) }
