//go:build postgres_fdw && cgo

package main

/*
#include <stddef.h>
#include <stdint.h>

typedef struct {
	int64_t id;
	int64_t bucket;
	uint32_t off;
	uint32_t len;
} FdwScanRow;
*/
import "C"

import (
	"errors"
	"fmt"
	"unsafe"
)

const (
	scanMaxRows     = 128
	scanHeaderBytes = 4 // PostgreSQL's uncompressed VARHDRSZ, checked by scan.c
	scanAlignment   = 4 // alignment of PostgreSQL's regular varlena header
)

func (s *scan) current() (int64, rowShape, error) {
	k := s.it.Key()
	var v []byte
	var rid, expectedBucket int64
	if s.kind == secondary {
		if len(k) != 17 || k[0] != secondary {
			return 0, rowShape{}, errors.New("invalid secondary index key")
		}
		rid = num(k[9:])
		expectedBucket = num(k[1:])
		var e error
		v, e = s.src.GetAppend(primaryKey(rid), headScratch[:0])
		if e != nil {
			return 0, rowShape{}, fmt.Errorf("secondary key without primary: %w", e)
		}
	} else {
		if len(k) != 9 || k[0] != primary {
			return 0, rowShape{}, errors.New("invalid primary key")
		}
		rid = num(k[1:])
		v = s.it.Value()
	}
	r, e := parseRow(v)
	if e != nil {
		return 0, rowShape{}, e
	}
	if s.kind == secondary && r.bucket != expectedBucket {
		return 0, rowShape{}, errors.New("secondary entry does not match row")
	}
	return rid, r, nil
}

// PostgreSQL owns rows and arena and supplies neither to the iterator.
// Successful outputs start with space for an aligned PostgreSQL varlena
// header, which the caller writes before exposing the virtual tuple.
// A row that doesn't fit stays current. A caller can retry with the mandatory
// minimum `needed` for one row; never consume an oversized row on a retry.
//
//export fdw_next_batch
func fdw_next_batch(i C.uint64_t, fetchPayload C.int, rows *C.FdwScanRow, limit C.int, p unsafe.Pointer, cap C.size_t, count *C.int, needed *C.size_t) *C.char {
	*count, *needed = 0, 0
	s := scans[uint64(i)]
	if s == nil {
		return errstr(errors.New("no active TreeDB cursor"))
	}
	if s.failure != nil {
		return errstr(s.failure)
	}
	if s.it == nil {
		return nil
	}
	if limit < 1 || limit > scanMaxRows || cap > maxPayload+scanHeaderBytes+scanAlignment-1 {
		return errstr(errors.New("invalid TreeDB scan batch capacity"))
	}
	metadata := unsafe.Slice(rows, int(limit))
	at, n := 0, 0
	for n < len(metadata) && s.it.Valid() {
		rid, r, e := s.current()
		if e != nil {
			s.failure = e
			break
		}
		if fetchPayload != 0 {
			width := (scanHeaderBytes + r.n + scanAlignment - 1) &^ (scanAlignment - 1)
			if width > int(cap)-at {
				if n == 0 {
					*needed = C.size_t(width)
				}
				break
			}
			var copied C.size_t
			if e = copyOut(s.src, rid, r, unsafe.Add(p, at+scanHeaderBytes), C.size_t(r.n), &copied); e != nil {
				s.failure = e
				break
			}
			metadata[n].off = C.uint32_t(at)
			metadata[n].len = C.uint32_t(r.n)
			at += width
		}
		metadata[n].id = C.int64_t(rid)
		metadata[n].bucket = C.int64_t(r.bucket)
		n++
		s.it.Next()
	}
	if s.failure == nil && !s.it.Valid() {
		s.failure = s.it.Error()
	}
	// Don't fail a LIMIT or a portal fetch on an error in a row the caller
	// didn't ask for. The packed prefix remains valid through the next call.
	*count = C.int(n)
	if n == 0 {
		return errstr(s.failure)
	}
	return nil
}
