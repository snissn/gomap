//go:build !linux

package stableio

import "os"

func writebackRange(*os.File, int64) error     { return nil }
func waitWritebackRange(*os.File, int64) error { return nil }
