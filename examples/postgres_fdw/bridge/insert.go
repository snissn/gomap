//go:build postgres_fdw && cgo

package main

/*
#include <stdint.h>
enum { TD_FDW_INSERT_BATCH_ROWS = 64 };
struct td_fdw_insert_row {
   int64_t id, bucket;
   void *payload;
   int len;
};
*/
import "C"

import (
	"errors"
	"fmt"
	"unsafe"

	td "github.com/snissn/gomap/TreeDB"
)

var secondaryValue = [1]byte{1}

func insertRow(id, bucket int64, p unsafe.Pointer, n int, dup *C.int) error {
	if n < 0 || n > maxPayload || (n > 0 && p == nil) {
		return fmt.Errorf("TreeDB FDW payload exceeds %d bytes", maxPayload)
	}
	payload := unsafe.Slice((*byte)(p), n)
	// The fused path is worthwhile for inline rows. Fragmented COPY
	// retains the established staging path: changing it worsened measured
	// 4 KiB ACK tails, even though the primary precondition was cheaper.
	if n > firstBytes {
		k := primaryKey(id)
		_, err := tx.GetAppend(k, headScratch[:0])
		if err == nil {
			*dup = 1
			return fmt.Errorf("duplicate TreeDB id %d", id)
		}
		if !errors.Is(err, td.ErrKeyNotFound) {
			return err
		}
		if err := writeDataBuffered(tx, k, id, bucket, payload, 0, writeScratch[:]); err != nil {
			return err
		}
		return tx.Set(secondaryKey(bucket, id), secondaryValue[:])
	}

	h := inlineRow(writeScratch[:], bucket, payload)
	// Native conditional insert checks both the opening snapshot and prior
	// staged writes. No extra read precondition is needed on the write key.
	inserted, e := tx.SetIfAbsent(primaryKey(id), h)
	if e != nil {
		return e
	}
	if !inserted {
		*dup = 1
		return fmt.Errorf("duplicate TreeDB id %d", id)
	}
	return tx.Set(secondaryKey(bucket, id), secondaryValue[:])
}

//export fdw_mutate_batch
func fdw_mutate_batch(rows *C.struct_td_fdw_insert_row, n C.int, dup *C.int) *C.char {
	*dup = 0
	if tx == nil {
		return errstr(errors.New("no active TreeDB transaction"))
	}
	if rows == nil || n < 1 || n > C.TD_FDW_INSERT_BATCH_ROWS {
		return errstr(errors.New("invalid TreeDB FDW write batch"))
	}
	lastWriteRead.valid = false
	// Staging only: the existing PostgreSQL pre-commit callback performs the
	// sole CommitSync. Errors in any group abort that entire transaction.
	for _, r := range unsafe.Slice(rows, int(n)) {
		if e := insertRow(int64(r.id), int64(r.bucket), r.payload, int(r.len), dup); e != nil {
			return errstr(e)
		}
	}
	return nil
}

type insertBatchBuf struct {
	rows []C.struct_td_fdw_insert_row
}

func newInsertBatchBuf(n int) *insertBatchBuf {
	return &insertBatchBuf{
		rows: make([]C.struct_td_fdw_insert_row, n),
	}
}

func (b *insertBatchBuf) set(i int, id, bucket int64, payload []byte) {
	var ptr unsafe.Pointer
	if len(payload) > 0 {
		ptr = unsafe.Pointer(&payload[0])
	}
	b.rows[i] = C.struct_td_fdw_insert_row{
		id:      C.int64_t(id),
		bucket:  C.int64_t(bucket),
		payload: ptr,
		len:     C.int(len(payload)),
	}
}

func (b *insertBatchBuf) exec(n int) (dup bool, err error) {
	var d C.int
	err = consumeCError(fdw_mutate_batch(&b.rows[0], C.int(n), &d))
	return d != 0, err
}
