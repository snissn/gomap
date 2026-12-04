//go:build js && wasm

package pager

import (
	"io"
	"os"
	"sync"
	"syscall"

	"github.com/snissn/gomap/TreeDB/internal/browserfs"
	"github.com/snissn/gomap/TreeDB/page"
)

const bufferedMappedWriteback = true

// A file flush cannot cover heap-only bytes while another fence is still
// copying its detached dirty set. Native mmap needs no extra lock.
type mappedWritebackMutex struct{ sync.Mutex }

// Buffered chunks keep the pager's existing byte views and allocation rules.
// The browser access handle supplies positional IO, not virtual mappings.
func nativePartialMappingSupported() bool           { return false }
func mmapOffsetGranularity() int64                  { return page.PageSize }
func unmapConstructor(*mappingOwner, uintptr) error { return ErrMappingAuthority }
func munmapFile([]byte) error                       { return nil }

func mmapAvailable() error {
	if !browserfs.Mounted() {
		return browserfs.ErrMountRequired
	}
	return nil
}

func mapConstructor(fd uintptr, offset int64, length int, _, _ bool) (mappingOwner, error) {
	data := make([]byte, length)
	for read := 0; read < len(data); {
		n, err := syscall.Pread(int(fd), data[read:], offset+int64(read))
		if err != nil {
			return mappingOwner{}, err
		}
		if n <= 0 {
			return mappingOwner{}, io.ErrUnexpectedEOF
		}
		read += n
	}
	return mappingOwner{data: data}, nil
}

func syncMappedRange(file *os.File, offset int64, data []byte) error {
	if len(data) == 0 {
		return nil
	}
	if file == nil {
		return os.ErrInvalid
	}
	_, err := file.WriteAt(data, offset)
	return err
}
