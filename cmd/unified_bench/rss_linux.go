//go:build linux

package main

import (
	"os"
)

// currentRSSBytes returns the current process resident set size (RSS) in bytes.
// On Linux this reads /proc/self/status (VmRSS).
func currentRSSBytes() (uint64, bool, error) {
	b, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0, false, err
	}
	return parseProcStatusKB(b, "VmRSS:")
}

// peakRSSBytes returns the peak process resident set size (high water mark) in bytes.
// On Linux this reads /proc/self/status (VmHWM).
func peakRSSBytes() (uint64, bool, error) {
	b, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0, false, err
	}
	return parseProcStatusKB(b, "VmHWM:")
}
