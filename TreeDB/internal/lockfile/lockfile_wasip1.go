//go:build wasip1 && wasm

package lockfile

import (
	"os"

	"github.com/snissn/gomap/TreeDB/internal/wasiport"
)

// The native reactor host retains the real exclusive lock for the lifetime
// of this capability root; processLocks handles collisions within the guest.
func lockFile(*os.File) error {
	if !wasiport.Held() {
		return wasiport.ErrHostLease
	}
	return nil
}
func lockFileShared(file *os.File) error { return lockFile(file) }
func unlockFile(*os.File) error          { return nil }
