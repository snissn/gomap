package remotecolumn

import (
	"io"
	"path/filepath"
	"sync"
)

type entry struct {
	reader io.ReaderAt
	size   int64
}

var (
	mu       sync.RWMutex
	registry = make(map[string][]*entry)
)

// Register binds an immutable read-only remote column asset (backed by an
// io.ReaderAt such as a block-cached HTTP Range or S3 reader) to its canonical
// local filesystem path. The returned unregister callback removes this exact
// registration and is safe to call multiple times.
func Register(absPath string, size int64, reader io.ReaderAt) func() {
	clean := filepath.Clean(absPath)
	e := &entry{
		reader: reader,
		size:   size,
	}
	mu.Lock()
	registry[clean] = append(registry[clean], e)
	mu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			mu.Lock()
			list := registry[clean]
			for i := len(list) - 1; i >= 0; i-- {
				if list[i] == e {
					list = append(list[:i], list[i+1:]...)
					break
				}
			}
			if len(list) == 0 {
				delete(registry, clean)
			} else {
				registry[clean] = list
			}
			mu.Unlock()
		})
	}
}

// Lookup returns the registered remote column asset reader and exact byte size
// for absPath, if one is currently active.
func Lookup(absPath string) (io.ReaderAt, int64, bool) {
	if absPath == "" {
		return nil, 0, false
	}
	clean := filepath.Clean(absPath)
	mu.RLock()
	list := registry[clean]
	if len(list) == 0 {
		mu.RUnlock()
		return nil, 0, false
	}
	e := list[len(list)-1]
	mu.RUnlock()
	return e.reader, e.size, true
}
