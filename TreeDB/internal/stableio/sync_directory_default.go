//go:build !wasip1

package stableio

import "os"

func SyncDirectory(file *os.File) error { return file.Sync() }
