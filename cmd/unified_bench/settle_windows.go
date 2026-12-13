//go:build windows

package main

// syncFilesystems: Windows has no sync(2); settling is only the wait.
func syncFilesystems() {}
