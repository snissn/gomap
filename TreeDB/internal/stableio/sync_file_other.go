//go:build !darwin && !linux && !freebsd && !netbsd && !openbsd && !windows && !js && !wasip1

package stableio

import "os"

func SyncFile(*os.File) error { return ErrFilePersistenceUnsupported }
