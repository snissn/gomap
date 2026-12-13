//go:build !windows

package main

import "syscall"

// syncFilesystems asks the kernel to write out every filesystem's dirty data.
func syncFilesystems() { syscall.Sync() }
