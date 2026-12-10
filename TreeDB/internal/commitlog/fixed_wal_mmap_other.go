//go:build !(darwin || linux || freebsd || netbsd || openbsd)

package commitlog

import "os"

func mapFixedWALReadOnly(*os.File, int64) ([]byte, error) {
	return nil, nil
}

func unmapFixedWAL([]byte) {}
