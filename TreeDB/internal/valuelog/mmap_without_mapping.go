//go:build windows || js || wasip1

package valuelog

import (
	"errors"
	"os"
	"unsafe"
)

func mmapReadOnly(_ *os.File, _ int) ([]byte, error) {
	return nil, errors.New("value-log mapping is unsupported on this platform")
}

func munmap(_ []byte) error {
	return nil
}

func mapOwnedReadOnlyV6(_ *os.File, _ int) (ownedMmapV6, error) {
	return ownedMmapV6{}, errors.New("value-log mapping is unsupported on this platform")
}
func unmapOwnedRangeV6(_ *ownedMmapV6, _ uintptr) (uintptr, error) { return 0, errOwnedMappingV6 }

var unmapOwnedPhysicalV6 = func(_ unsafe.Pointer, _ uintptr) error { return errOwnedMappingV6 }
