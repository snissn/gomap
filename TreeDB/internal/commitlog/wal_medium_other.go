//go:build !linux && !darwin

package commitlog

import (
	"errors"
	"os"
)

func walProbeFilesystem(_ *os.File) (walFilesystemProbe, error) {
	return walFilesystemProbe{}, errors.New("commitlog: filesystem classification unavailable")
}

func walFilesystemType(_ *os.File) (uint64, error) {
	return 0, errors.New("commitlog: filesystem classification unavailable")
}

func walIsExt4Mount(_ *os.File, _ uint64) bool {
	return false
}
