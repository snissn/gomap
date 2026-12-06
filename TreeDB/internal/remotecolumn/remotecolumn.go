package remotecolumn

import (
	"io"
	"path/filepath"
	"sync"
	"sync/atomic"
)

type entry struct {
	reader io.ReaderAt
	size   int64
	closer io.Closer
	refs   atomic.Int64
}

func (e *entry) release() error {
	if e.refs.Add(-1) != 0 {
		return nil
	}
	if e.closer != nil {
		return e.closer.Close()
	}
	return nil
}

// Lease retains a live reference to a registered remote column asset so its
// underlying io.Closer cannot be closed while a reader or read-cache still
// holds the lease.
type Lease struct {
	entry *entry
	once  sync.Once
}

// Reader returns the leased io.ReaderAt.
func (l *Lease) Reader() io.ReaderAt {
	if l == nil || l.entry == nil {
		return nil
	}
	return l.entry.reader
}

// Size returns the exact immutable byte length of the leased remote asset.
func (l *Lease) Size() int64 {
	if l == nil || l.entry == nil {
		return 0
	}
	return l.entry.size
}

// Release drops this lease. If the owning DB has already unregistered the asset
// and this was the last live lease, Release closes the asset's io.Closer.
func (l *Lease) Release() error {
	if l == nil || l.entry == nil {
		return nil
	}
	var err error
	l.once.Do(func() {
		err = l.entry.release()
	})
	return err
}

var (
	mu       sync.RWMutex
	registry = make(map[string][]*entry)
)

// Register binds an immutable read-only remote column asset (backed by an
// io.ReaderAt such as a block-cached HTTP Range or S3 reader) to its canonical
// local filesystem path. The returned unregister callback removes this exact
// registration from the lookup map and releases the owner's reference, closing
// closer once all active borrower leases have also been released.
func Register(absPath string, size int64, reader io.ReaderAt, closer io.Closer) func() error {
	clean := filepath.Clean(absPath)
	e := &entry{
		reader: reader,
		size:   size,
		closer: closer,
	}
	e.refs.Store(1)

	mu.Lock()
	registry[clean] = append(registry[clean], e)
	mu.Unlock()

	var once sync.Once
	return func() error {
		var err error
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
			err = e.release()
		})
		return err
	}
}

// Acquire returns a retained Lease for the registered remote column asset at
// absPath. Callers must call Lease.Release when done.
func Acquire(absPath string) (*Lease, bool) {
	if absPath == "" {
		return nil, false
	}
	clean := filepath.Clean(absPath)
	mu.RLock()
	list := registry[clean]
	if len(list) == 0 {
		mu.RUnlock()
		return nil, false
	}
	e := list[len(list)-1]
	e.refs.Add(1)
	mu.RUnlock()
	return &Lease{entry: e}, true
}

// Lookup returns the registered remote column asset reader and exact byte size
// for absPath without acquiring a long-lived lease (suitable for metadata/size
// checks and tests).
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

// VisitDirFileNames calls visit with the base filename of every registered
// remote column asset whose parent directory matches dir.
func VisitDirFileNames(dir string, visit func(name string)) {
	if dir == "" || visit == nil {
		return
	}
	cleanDir := filepath.Clean(dir)
	mu.RLock()
	var names []string
	for path, list := range registry {
		if len(list) == 0 {
			continue
		}
		if filepath.Dir(path) == cleanDir {
			names = append(names, filepath.Base(path))
		}
	}
	mu.RUnlock()
	for _, name := range names {
		visit(name)
	}
}

// HasDirEntries reports whether at least one remote column asset is registered
// directly inside dir.
func HasDirEntries(dir string) bool {
	if dir == "" {
		return false
	}
	cleanDir := filepath.Clean(dir)
	mu.RLock()
	defer mu.RUnlock()
	for path, list := range registry {
		if len(list) == 0 {
			continue
		}
		if filepath.Dir(path) == cleanDir {
			return true
		}
	}
	return false
}
