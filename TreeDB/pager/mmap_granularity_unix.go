//go:build !windows && !js

package pager

import "os"

func mmapOffsetGranularity() int64 {
	return int64(os.Getpagesize())
}
