//go:build darwin

package collections

import (
	"math"

	"golang.org/x/sys/unix"
)

func detectHostMemoryBytes() int64 {
	mem, err := unix.SysctlUint64("hw.memsize")
	if err != nil || mem == 0 {
		return 0
	}
	if mem > math.MaxInt64 {
		return math.MaxInt64
	}
	return int64(mem)
}
