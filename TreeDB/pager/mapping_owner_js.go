//go:build js && wasm

package pager

import "github.com/snissn/gomap/TreeDB/internal/browserfs"

func mmapAvailable() error {
	if !browserfs.Mounted() {
		return browserfs.ErrMountRequired
	}
	return nil
}
