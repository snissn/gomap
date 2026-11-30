//go:build !unix

package valuelog

import "os"

func retainInodeAcrossUnlink(*os.File) func() error {
	return nil
}
