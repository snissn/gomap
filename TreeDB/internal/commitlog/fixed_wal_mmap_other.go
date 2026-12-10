//go:build !(darwin || linux || freebsd || netbsd || openbsd)

package commitlog

import "os"

const fixedWALRelaxedFrontierOffset = 40

func mapFixedWALWritable(*os.File, int64) ([]byte, error) {
	return nil, nil
}

func storeFixedWALRelaxedFrontier([]byte, int64) {}

func mapFixedWALReadOnly(*os.File, int64) ([]byte, error) {
	return nil, nil
}

func unmapFixedWAL([]byte) {}
