package collections

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"unsafe"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/page"
)

func nativeScanNeedsReconstruct(meta CollectionMeta, typed bool) bool {
	return typed && meta.Options.ColumnStore.RetainedPayload != ColumnRetainedPayloadFull
}

// Native scans retain one complete cut for traversal and document resolution.
// The original native owner has no mutable buffered writes to flush.
func (c *Collection) nativeScanDocuments(afterID []byte, maxDocuments int, documents bool, fn func(DocumentRecord) (bool, error)) (truncated bool, resultErr error) {
	if maxDocuments <= 0 {
		return false, errors.New("collections: max documents must be positive")
	}
	if fn == nil {
		return false, errors.New("collections: scan callback is nil")
	}
	if c.manager.isClosing() {
		return false, backenddb.ErrClosed
	}
	read, err := c.nativeJSON.Capture(c.name)
	if err != nil {
		return false, err
	}
	defer func() { resultErr = errors.Join(resultErr, read.Close()) }()
	return read.scanDocuments(afterID, maxDocuments, documents, fn)
}

func (r *NativeJSONRead) scanDocuments(afterID []byte, maxDocuments int, documents bool, fn func(DocumentRecord) (bool, error)) (truncated bool, resultErr error) {
	r.mu.Lock()
	if r.capture == nil || r.failure != nil || r.closing || r.visits == ^uint32(0) {
		r.mu.Unlock()
		return false, backenddb.ErrClosed
	}
	r.visits++
	defer func() {
		r.visits--
		closeRequested := r.closing && r.visits == 0
		r.mu.Unlock()
		if closeRequested {
			resultErr = errors.Join(resultErr, r.Close())
		}
	}()
	if r.domain.domain == nil {
		return false, nil
	}
	if len(afterID) > page.PageSize {
		return false, memtable.ErrCOWCapacity
	}
	charge := memtable.COWAllocationCharge(page.PageSize+1) + memtable.COWAllocationCharge(uint64(unsafe.Sizeof(nativeDomainCursor{}))) + memtable.COWAllocationCharge(2*uint64(unsafe.Sizeof(uintptr(0))))
	lease, err := r.capture.NativeAllocator().AdmitNativeBytes(charge)
	if err != nil {
		return false, err
	}
	operation := func() (truncated bool, operationErr error) {
		cursor := make([]byte, page.PageSize+1)
		var start []byte
		if len(afterID) != 0 {
			n := copy(cursor, afterID)
			cursor[n] = 0
			start = cursor[:n+1]
		}
		physical := nativeDomainCursor{read: r.domain}
		defer func() {
			operationErr = errors.Join(operationErr, physical.close())
			cursor, start = nil, nil
		}()
		admit := func(n uint64) error {
			if n > ^uint64(0)-charge {
				return memtable.ErrCOWCapacity
			}
			if err := lease.Resize(charge + n); err != nil {
				return err
			}
			charge += n
			return nil
		}
		// The physical projection retains this method value; its two-word
		// cohort was admitted alongside the cursor, as for native text scans.
		readLeaf := r.cursorReadLeaf()
		typed := nativeTypedMeta(r.meta)
		reconstruct := nativeScanNeedsReconstruct(r.meta, typed)
		scanned := 0
		forward := false
		for {
			if r.closing || r.capture == nil || r.failure != nil {
				return false, backenddb.ErrClosed
			}
			entry, found, err := physical.read.seekWithCursor(start, nil, nil, readLeaf, false, nil, &physical, forward, admit)
			if err != nil || !found {
				return false, err
			}
			if entry.Flags&node.FlagTombstone == 0 && scanned == maxDocuments {
				return true, nil
			}
			if len(entry.Key) >= len(cursor) {
				return false, memtable.ErrCOWCapacity
			}
			n := copy(cursor, entry.Key)
			cursor[n] = 0
			start = cursor[:n+1]
			forward = true
			if entry.Flags&node.FlagTombstone != 0 {
				continue
			}
			record := DocumentRecord{ID: bytes.Clone(entry.Key)}
			if documents {
				var handled bool
				record.Document, handled, err = r.pendingTypedValueLocked(record.ID, typed, nil)
				if !handled {
					record.Document, err = r.materializeEntryLocked(record.ID, entry, false, nil, reconstruct)
				}
			}
			entry = node.LeafEntry{}
			if err != nil {
				return false, err
			}
			scanned++
			// The selected entry is materialized before unlock. The callback
			// owns both outputs; reentrant Get/scan/Close can reuse read scratch
			// without changing the cursor's independently owned physical page.
			next, err := func() (bool, error) {
				r.mu.Unlock()
				defer r.mu.Lock()
				return fn(record)
			}()
			record = DocumentRecord{}
			if err != nil || !next {
				return false, err
			}
		}
	}
	truncated, resultErr = operation()
	operation = nil // detach cursor/start aliases before the original refund
	lease.Close()
	return truncated, resultErr
}

// nativeScanBorrowedDocuments scans primary records on one captured cut without
// per-row key/value cloning. The callback runs while r.mu is held and must not
// mutate or retain the borrowed slices or reenter Collection.
func (c *Collection) nativeScanBorrowedDocuments(afterID []byte, maxDocuments int, fn func(BorrowedDocumentRecord) (bool, error)) (truncated bool, resultErr error) {
	if maxDocuments <= 0 {
		return false, errors.New("collections: max documents must be positive")
	}
	if fn == nil {
		return false, errors.New("collections: scan callback is nil")
	}
	if c.manager.isClosing() {
		return false, backenddb.ErrClosed
	}
	read, err := c.nativeJSON.Capture(c.name)
	if err != nil {
		return false, err
	}
	defer func() { resultErr = errors.Join(resultErr, read.Close()) }()
	return read.scanBorrowedDocuments(afterID, maxDocuments, fn)
}

type nativeBorrowedScanCallback struct {
	id   []byte
	next bool
	fn   func(BorrowedDocumentRecord) (bool, error)
	call func([]byte) error
}

var nativeBorrowedScanCallbackPool = sync.Pool{
	New: func() any {
		cb := new(nativeBorrowedScanCallback)
		cb.call = cb.invoke
		return cb
	},
}

func (cb *nativeBorrowedScanCallback) invoke(val []byte) error {
	var err error
	cb.next, err = cb.fn(BorrowedDocumentRecord{ID: cb.id, Document: val})
	return err
}

func (r *NativeJSONRead) scanBorrowedDocuments(afterID []byte, maxDocuments int, fn func(BorrowedDocumentRecord) (bool, error)) (truncated bool, resultErr error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.capture == nil || r.failure != nil || r.closing || r.visits == ^uint32(0) {
		return false, backenddb.ErrClosed
	}
	if r.domain.domain == nil {
		return false, nil
	}
	if len(afterID) > page.PageSize {
		return false, memtable.ErrCOWCapacity
	}
	const initialValueScratchCap = 512
	valueScratchCharge := memtable.COWAllocationCharge(initialValueScratchCap)
	charge := memtable.COWAllocationCharge(page.PageSize+1) +
		memtable.COWAllocationCharge(uint64(unsafe.Sizeof(nativeDomainCursor{}))) +
		memtable.COWAllocationCharge(2*uint64(unsafe.Sizeof(uintptr(0)))) +
		valueScratchCharge
	lease, err := r.capture.NativeAllocator().AdmitNativeBytes(charge)
	if err != nil {
		return false, err
	}
	operation := func() (truncated bool, operationErr error) {
		cursor := make([]byte, page.PageSize+1)
		valueScratch := make([]byte, 0, initialValueScratchCap)
		var start []byte
		if len(afterID) != 0 {
			n := copy(cursor, afterID)
			cursor[n] = 0
			start = cursor[:n+1]
		}
		physical := nativeDomainCursor{read: r.domain}
		defer func() {
			operationErr = errors.Join(operationErr, physical.close())
			cursor, start, valueScratch = nil, nil, nil
		}()
		admit := func(n uint64) error {
			if n > ^uint64(0)-charge {
				return memtable.ErrCOWCapacity
			}
			if err := lease.Resize(charge + n); err != nil {
				return err
			}
			charge += n
			return nil
		}
		readLeaf := r.cursorReadLeaf()
		typed := nativeTypedMeta(r.meta)
		reconstruct := nativeScanNeedsReconstruct(r.meta, typed)
		physicalValInto, hasValInto := r.capture.(nativePhysicalValueIntoReader)
		physicalValBorrowed, hasValBorrowed := r.capture.(nativePhysicalValueBorrowedReader)
		var borrowedCB *nativeBorrowedScanCallback
		if hasValBorrowed && !reconstruct {
			borrowedCB = nativeBorrowedScanCallbackPool.Get().(*nativeBorrowedScanCallback)
			borrowedCB.fn = fn
			defer func() {
				borrowedCB.id = nil
				borrowedCB.fn = nil
				borrowedCB.next = false
				nativeBorrowedScanCallbackPool.Put(borrowedCB)
			}()
		}
		scanned := 0
		forward := false
		for {
			if r.closing || r.capture == nil || r.failure != nil {
				return false, backenddb.ErrClosed
			}
			entry, found, err := physical.read.seekWithCursor(start, nil, nil, readLeaf, false, nil, &physical, forward, admit)
			if err != nil || !found {
				return false, err
			}
			if entry.Flags&node.FlagTombstone == 0 && scanned == maxDocuments {
				return true, nil
			}
			if len(entry.Key) >= len(cursor) {
				return false, memtable.ErrCOWCapacity
			}
			n := copy(cursor, entry.Key)
			cursor[n] = 0
			start = cursor[:n+1]
			forward = true
			if entry.Flags&node.FlagTombstone != 0 {
				continue
			}
			id := cursor[:n]
			var doc []byte
			var handled bool
			doc, handled, err = r.pendingTypedValueLocked(id, typed, nil)
			if err != nil {
				return false, err
			}
			if !handled {
				if !reconstruct {
					if entry.Flags&node.FlagPointer != 0 {
						if borrowedCB != nil && page.ValuePtrIsGrouped(entry.ValuePtr) {
							borrowedCB.id = id
							borrowedCB.next = false
							borrowedHandled, err := physicalValBorrowed.NativeValueAtPointerBorrowed(entry.ValuePtr, borrowedCB.call)
							borrowedCB.id = nil
							if err != nil {
								return false, err
							}
							if borrowedHandled {
								entry = node.LeafEntry{}
								scanned++
								if !borrowedCB.next {
									return false, nil
								}
								continue
							}
						}
						if hasValInto {
							var val []byte
							val, err = physicalValInto.NativeValueAtPointerInto(entry.ValuePtr, valueScratch[:0], nil)
							if err != nil {
								return false, err
							}
							if newCharge := memtable.COWAllocationCharge(uint64(cap(val))); newCharge > valueScratchCharge {
								if err := admit(newCharge - valueScratchCharge); err != nil {
									return false, err
								}
								valueScratchCharge = newCharge
							}
							valueScratch = val
							doc = val
						} else {
							doc, err = r.readValue(entry.ValuePtr, nil)
							if err != nil {
								return false, err
							}
						}
					} else {
						doc = entry.Value
					}
				} else {
					doc, err = r.materializeEntryLocked(id, entry, false, nil, true)
					if err != nil {
						return false, err
					}
				}
			}
			entry = node.LeafEntry{}
			scanned++
			next, err := fn(BorrowedDocumentRecord{ID: id, Document: doc})
			doc = nil
			if err != nil || !next {
				return false, err
			}
		}
	}
	truncated, resultErr = operation()
	operation = nil // detach cursor/start/valueScratch aliases before refund
	lease.Close()
	return truncated, resultErr
}

func (c *Collection) nativeScanDocumentIDsPhysical(maxEntries int, fn func([]byte) (bool, error)) (inspected int, truncated bool, resultErr error) {
	if maxEntries < 0 {
		return 0, false, errors.New("collections: max physical entries must not be negative")
	}
	if fn == nil {
		return 0, false, errors.New("collections: scan callback is nil")
	}
	if c.manager.isClosing() {
		return 0, false, backenddb.ErrClosed
	}
	read, err := c.nativeJSON.Capture(c.name)
	if err != nil {
		return 0, false, err
	}
	defer func() { resultErr = errors.Join(resultErr, read.Close()) }()
	return read.scanDocumentIDsPhysical(maxEntries, fn)
}

func (r *NativeJSONRead) scanDocumentIDsPhysical(maxEntries int, fn func([]byte) (bool, error)) (inspected int, truncated bool, resultErr error) {
	r.mu.Lock()
	if r.capture == nil || r.failure != nil || r.closing || r.visits == ^uint32(0) {
		r.mu.Unlock()
		return 0, false, backenddb.ErrClosed
	}
	r.visits++
	defer func() {
		r.visits--
		closeRequested := r.closing && r.visits == 0
		r.mu.Unlock()
		if closeRequested {
			resultErr = errors.Join(resultErr, r.Close())
		}
	}()
	if r.domain.domain == nil {
		return 0, false, nil // exact captured metadata proves no primary sources
	}
	if maxEntries == 0 {
		return 0, true, nil
	}
	scratch, err := r.physicalScratch()
	if err != nil {
		return 0, false, err
	}
	lease, err := r.capture.NativeAllocator().AdmitNativeBytes(memtable.COWAllocationCharge(page.PageSize + 1))
	if err != nil {
		return 0, false, err
	}
	cursor := make([]byte, page.PageSize+1)
	var start []byte
	defer func() {
		clear(cursor)
		cursor, start = nil, nil
		lease.Close()
	}()
	inspect := func() error {
		if inspected == maxEntries {
			return errCollectionIndexScanWorkCap
		}
		inspected++
		return nil
	}
	for {
		if r.closing || r.failure != nil {
			return inspected, false, backenddb.ErrClosed
		}
		// Charge before every source probe, including tombstones, shadowed
		// candidates and exhausted sources. A partially probed merge never
		// reaches fn, and no further source work runs after the cap.
		entry, found, err := r.domain.seek(start, nil, scratch, r.readLeaf, false, inspect)
		if errors.Is(err, errCollectionIndexScanWorkCap) {
			return inspected, true, nil
		}
		if err != nil || !found {
			return inspected, false, err
		}
		if len(entry.Key) >= len(cursor) {
			return inspected, false, memtable.ErrCOWCapacity
		}
		n := copy(cursor, entry.Key)
		cursor[n] = 0
		start = cursor[:n+1]
		if entry.Flags&node.FlagTombstone != 0 {
			continue
		}
		id := bytes.Clone(entry.Key)
		entry = node.LeafEntry{}
		next, err := func() (bool, error) {
			r.mu.Unlock()
			defer r.mu.Lock()
			return fn(id)
		}()
		id = nil
		if err != nil || !next {
			return inspected, false, err
		}
	}
}

// These receipt families require column publication, whose metadata survives
// index removal. Only an exact captured non-column schema proves absence; native
// typed roles remain unsupported here rather than silently losing receipts.
func (c *Collection) nativeNoColumnLogicalState(ctx context.Context) (resultErr error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if c.manager.isClosing() {
		return backenddb.ErrClosed
	}
	read, err := c.nativeJSON.Capture(c.name)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, read.Close()) }()
	if columnStoreWriteEnabled(read.meta) {
		return backenddb.ErrNativeSemanticUnsupported
	}
	return nil
}
