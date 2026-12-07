package collections

import (
	"bytes"
	"errors"

	backenddb "github.com/snissn/gomap/TreeDB/db"
)

// ScanBorrowedDocumentsFunc calls fn for primary collection records in ID order
// until maxDocuments is reached, the collection is exhausted, or fn returns
// false. The returned boolean is true only when additional live documents exist
// beyond maxDocuments.
//
// BorrowedDocumentRecord.ID and BorrowedDocumentRecord.Document are borrowed
// views valid only until fn returns. Callers must not mutate or retain either
// slice, and must not reenter Collection from within fn.
func (c *Collection) ScanBorrowedDocumentsFunc(maxDocuments int, fn func(BorrowedDocumentRecord) (bool, error)) (bool, error) {
	if c.RLSEnabled() {
		return false, ErrRLSMissingPrincipal
	}
	return c.scanBorrowedDocumentsFunc(nil, maxDocuments, fn)
}

// ScanBorrowedDocumentsAfterFunc is the bounded cursor form of
// ScanBorrowedDocumentsFunc. It visits live documents whose IDs sort strictly
// after afterID.
func (c *Collection) ScanBorrowedDocumentsAfterFunc(afterID []byte, maxDocuments int, fn func(BorrowedDocumentRecord) (bool, error)) (bool, error) {
	if c.RLSEnabled() {
		return false, ErrRLSMissingPrincipal
	}
	return c.scanBorrowedDocumentsFunc(afterID, maxDocuments, fn)
}

func (c *Collection) scanBorrowedDocumentsFunc(afterID []byte, maxDocuments int, fn func(BorrowedDocumentRecord) (bool, error)) (bool, error) {
	if c != nil && columnStoreOmitPrimaryKeyIndex(c.currentMeta()) {
		return false, ErrPrimaryKeyIndexOmitted
	}
	if c != nil && c.nativeJSON != nil {
		return c.nativeScanBorrowedDocuments(afterID, maxDocuments, fn)
	}
	if c == nil {
		return false, errCollectionNil
	}
	if c.db == nil {
		return false, errCollectionDBNil
	}
	if maxDocuments <= 0 {
		return false, errors.New("collections: max documents must be positive")
	}
	if fn == nil {
		return false, errors.New("collections: scan callback is nil")
	}
	var scanStats CollectionDocumentScanStats
	defer func() { c.setLastDocumentScanStats(scanStats) }()
	if err := c.flushBufferedWrites(); err != nil {
		return false, err
	}
	snap := c.db.AcquireSnapshot()
	if snap == nil {
		return false, backenddb.ErrClosed
	}
	defer func() { _ = snap.Close() }()
	catalog, err := c.catalogForSnapshot(snap)
	if err != nil {
		return false, err
	}
	if catalog == nil {
		return false, errCollectionNotFound
	}
	it, err := collectionIteratorAtCatalogRoot(snap, catalog, collectionPrimaryRootName(catalog.meta.Name), afterID, nil, false)
	if err != nil {
		return false, err
	}
	if it == nil {
		return false, nil
	}
	defer func() { _ = it.Close() }()
	for it.Valid() && len(afterID) > 0 && bytes.Compare(it.UnsafeKey(), afterID) <= 0 {
		it.Next()
	}
	if columnStoreCanReconstructDocument(catalog.meta) {
		delegate := func(rec DocumentRecord) (bool, error) {
			return fn(BorrowedDocumentRecord{ID: rec.ID, Document: rec.Document})
		}
		if len(afterID) == 0 {
			certified, preflightDiag, preflightRan, err := c.preflightMonotonicColumnReconstruction(snap, catalog, maxDocuments)
			if err != nil {
				return false, err
			}
			if preflightRan {
				scanStats.PreflightProjectedColumns = uint64(preflightDiag.ProjectedColumns)
				scanStats.PhysicalPasses++
				scanStats.PhysicalRows += uint64(preflightDiag.RowsScanned)
				scanStats.PhysicalBytes += uint64(preflightDiag.PhysicalBytesScanned)
				scanStats.PhysicalDecodedBlocks += uint64(preflightDiag.DecodedBlocks)
			}
			if certified {
				scanStats.CertifiedMonotonicPath = true
				return c.scanDocumentsFuncWithMonotonicColumnReconstruction(snap, catalog, maxDocuments, delegate, &scanStats)
			}
		}
		scanStats.GenericFallback = true
		return c.scanDocumentsFuncWithColumnReconstruction(snap, catalog, it, maxDocuments, delegate, &scanStats)
	}
	truncated := false
	scanned := 0
	for it.Valid() {
		if it.IsDeleted() {
			it.Next()
			continue
		}
		if scanned >= maxDocuments {
			truncated = true
			break
		}
		id := it.UnsafeKey()
		doc := it.UnsafeValue()
		if doc == nil {
			if err := it.Error(); err != nil {
				return false, err
			}
		}
		scanned++
		next, err := fn(BorrowedDocumentRecord{
			ID:       id,
			Document: doc,
		})
		if err != nil {
			return false, err
		}
		if !next {
			return false, nil
		}
		it.Next()
	}
	if err := it.Error(); err != nil {
		return false, err
	}
	return truncated, nil
}
