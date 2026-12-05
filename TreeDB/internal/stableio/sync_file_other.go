//go:build !darwin && !linux && !freebsd && !netbsd && !openbsd && !windows && !js

package stableio

import "os"

func SyncFile(*os.File) error { return ErrFilePersistenceUnsupported }
