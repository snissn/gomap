//go:build !windows && !js && !wasip1

package pager

import "os"

func mmapOffsetGranularity() int64 {
	return int64(os.Getpagesize())
}
