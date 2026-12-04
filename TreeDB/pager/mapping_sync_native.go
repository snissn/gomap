//go:build !js && !wasip1

package pager

import "os"

const bufferedMappedWriteback = false

type mappedWritebackMutex struct{}

func (*mappedWritebackMutex) Lock()   {}
func (*mappedWritebackMutex) Unlock() {}

func syncMappedRange(_ *os.File, _ int64, data []byte) error {
	return msyncFile(data)
}
