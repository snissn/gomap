//go:build !linux && !darwin

package main

func currentRSSBytes() (uint64, bool, error) {
	return 0, false, nil
}

func peakRSSBytes() (uint64, bool, error) {
	return 0, false, nil
}
