//go:build darwin

package main

import "syscall"

func currentRSSBytes() (uint64, bool, error) {
	return 0, false, nil
}

// peakRSSBytes returns the process peak resident set size in bytes.
// On macOS, syscall.Rusage.Maxrss is reported in bytes.
func peakRSSBytes() (uint64, bool, error) {
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		return 0, false, err
	}
	if ru.Maxrss <= 0 {
		return 0, false, nil
	}
	return uint64(ru.Maxrss), true, nil
}
