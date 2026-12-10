//go:build !(darwin || linux || freebsd || netbsd || openbsd)

package commitlog

import "os"

const fixedWALRelaxedFrontierOffset = 40

func fixedWALWritableMmapArchSupported() bool { return false }

func mapFixedWALWritable(*os.File, int64) ([]byte, error) {
	return nil, nil
}

func storeFixedWALRelaxedFrontier([]byte, int64) {}

func fixedWALNeedsMsyncBeforeBarrier() bool { return false }

func msyncFixedWAL([]byte, int64) error { return nil }

func mapFixedWALReadOnly(*os.File, int64) ([]byte, error) {
	return nil, nil
}

func unmapFixedWAL([]byte) {}
