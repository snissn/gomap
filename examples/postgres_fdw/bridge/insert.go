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
	"encoding/binary"
	"errors"
	"fmt"
	"unsafe"

	td "github.com/snissn/gomap/TreeDB"
)

var insertSecondary [17]byte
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
		return tx.Set(key(secondary, bucket, id), secondaryValue[:])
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
	insertSecondary[0] = secondary
	binary.BigEndian.PutUint64(insertSecondary[1:9], uint64(bucket)^(1<<63))
	binary.BigEndian.PutUint64(insertSecondary[9:], uint64(id)^(1<<63))
	return tx.Set(insertSecondary[:], secondaryValue[:])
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
