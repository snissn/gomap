package caching

import (
	"errors"
	"sync"

	"github.com/snissn/gomap/TreeDB/internal/iterator"
	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/page"
)

const valueLogIteratorMaxScratchBytes = 64 << 10

var valueLogIteratorKeyScratchPool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, 128)
		return &b
	},
}

func getValueLogIteratorKeyScratch() *[]byte {
	box := valueLogIteratorKeyScratchPool.Get().(*[]byte)
	*box = (*box)[:0]
	return box
}

func putValueLogIteratorKeyScratch(box *[]byte) {
	if box == nil {
		return
	}
	b := *box
	if cap(b) == 0 || cap(b) > valueLogIteratorMaxScratchBytes {
		*box = nil
		return
	}
	*box = b[:0]
	valueLogIteratorKeyScratchPool.Put(box)
}

type valueLogIterator struct {
	iter iterator.UnsafeIterator
	db   *DB
	read func(key []byte, ptr page.ValuePtr) ([]byte, error)

	cached        bool
	cachedValue   []byte
	cachedPtr     page.ValuePtr
	cachedHasPtr  bool
	keyScratchBox *[]byte
	err           error
	closed        bool
}

func newValueLogIterator(iter iterator.UnsafeIterator, read func(key []byte, ptr page.ValuePtr) ([]byte, error)) iterator.UnsafeIterator {
	if iter == nil || read == nil {
		return iter
	}
	return &valueLogIterator{
		iter: iter,
		read: read,
	}
}

func newDBValueLogIterator(iter iterator.UnsafeIterator, db *DB) iterator.UnsafeIterator {
	if iter == nil || db == nil {
		return iter
	}
	return &valueLogIterator{
		iter: iter,
		db:   db,
	}
}

func (it *valueLogIterator) Valid() bool {
	if it == nil || it.iter == nil {
		return false
	}
	return it.iter.Valid()
}

func (it *valueLogIterator) Next() {
	it.iter.Next()
	it.invalidate()
}

func (it *valueLogIterator) Seek(key []byte) {
	it.iter.Seek(key)
	it.invalidate()
}

func (it *valueLogIterator) UnsafeKey() []byte {
	return it.iter.UnsafeKey()
}

func (it *valueLogIterator) UnsafeValue() []byte {
	it.loadValue()
	return it.cachedValue
}

func (it *valueLogIterator) UnsafeEntry() ([]byte, page.ValuePtr, byte) {
	val, ptr, flags, _ := it.UnsafeEntryWithRevision()
	return val, ptr, flags
}

func (it *valueLogIterator) UnsafeEntryWithRevision() ([]byte, page.ValuePtr, byte, page.EntryRevision) {
	revision := page.LegacyEntryRevision
	if revIter, ok := it.iter.(iterator.RevisionUnsafeIterator); ok {
		_, _, _, revision = revIter.UnsafeEntryWithRevision()
	}
	if it.iter.IsDeleted() {
		return nil, page.ValuePtr{}, node.FlagTombstone, revision
	}
	it.loadValue()
	if it.cachedHasPtr {
		// Value-log pointers are materialized here; report inline semantics.
		return it.cachedValue, page.ValuePtr{}, node.FlagInline, revision
	}
	return it.cachedValue, page.ValuePtr{}, node.FlagInline, revision
}

func (it *valueLogIterator) Key() []byte {
	return it.iter.Key()
}

func (it *valueLogIterator) Value() []byte {
	return it.UnsafeValue()
}

func (it *valueLogIterator) KeyCopy(dst []byte) []byte {
	return it.iter.KeyCopy(dst)
}

func (it *valueLogIterator) ValueCopy(dst []byte) []byte {
	return append(dst[:0], it.Value()...)
}

func (it *valueLogIterator) IsDeleted() bool {
	return it.iter.IsDeleted()
}

func (it *valueLogIterator) Error() error {
	if it == nil {
		return nil
	}
	if it.iter == nil {
		return it.err
	}
	iterErr := it.iter.Error()
	if iterErr == nil {
		return it.err
	}
	if it.err == nil {
		return iterErr
	}
	return errors.Join(iterErr, it.err)
}

func (it *valueLogIterator) Close() error {
	if it == nil || it.closed {
		return nil
	}
	it.closed = true
	var closeErr error
	readErr := it.err
	if it.iter != nil {
		if iterErr := it.iter.Error(); iterErr != nil {
			if it.err == nil {
				it.err = iterErr
			} else {
				it.err = errors.Join(iterErr, it.err)
			}
		}
		closeErr = it.iter.Close()
		it.iter = nil
	}
	if it.keyScratchBox != nil {
		box := it.keyScratchBox
		it.keyScratchBox = nil
		putValueLogIteratorKeyScratch(box)
	}
	it.db = nil
	it.read = nil
	it.cachedValue = nil
	it.cached = false
	it.cachedHasPtr = false
	if closeErr == nil {
		return readErr
	}
	if readErr == nil {
		return closeErr
	}
	return errors.Join(closeErr, readErr)
}

func (it *valueLogIterator) Domain() (start, end []byte) {
	return it.iter.Domain()
}

func (it *valueLogIterator) invalidate() {
	it.cached = false
	it.cachedValue = nil
	it.cachedPtr = page.ValuePtr{}
	it.cachedHasPtr = false
}

func (it *valueLogIterator) loadValue() {
	if it.cached {
		return
	}
	it.cached = true
	val, ptr, flags := it.iter.UnsafeEntry()
	it.cachedValue = val
	if flags&node.FlagTombstone != 0 || (it.read == nil && it.db == nil) {
		return
	}
	if flags&node.FlagPointer == 0 {
		return
	}
	it.cachedHasPtr = true
	it.cachedPtr = ptr
	unsafeKey := it.iter.UnsafeKey()
	// Keep a stable key view for the read callback without per-entry allocation.
	if it.keyScratchBox == nil {
		it.keyScratchBox = getValueLogIteratorKeyScratch()
	}
	keyScratch := append((*it.keyScratchBox)[:0], unsafeKey...)
	*it.keyScratchBox = keyScratch
	var err error
	if it.read != nil {
		val, err = it.read(keyScratch, ptr)
	} else {
		val, err = it.db.readValueLog(keyScratch, ptr)
	}
	if err != nil {
		it.err = err
		return
	}
	it.cachedValue = val
}
