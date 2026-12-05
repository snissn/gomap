//go:build !darwin && !linux && !freebsd && !netbsd && !openbsd && !windows && !js && !wasip1

package stableio

import "os"

func DuplicateFile(*os.File, string) (*os.File, error) {
	return nil, ErrFilePersistenceUnsupported
}
