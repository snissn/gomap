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
func fdw_next_batch(handle C.uint64_t, fetchPayload C.int, rows *C.FdwScanRow, limit C.int, p unsafe.Pointer, cap C.size_t, count *C.int, needed *C.size_t, eof *C.int) *C.char {
	*count, *needed, *eof = 0, 0, 0
	s := lookupScan(uint64(handle))
	if s == nil {
		return errstr(errors.New("no active TreeDB cursor"))
	}
	if s.failure != nil {
		return errstr(s.failure)
	}
	if s.it == nil {
		*eof = 1
		return nil
	}
	if limit < 1 || limit > scanMaxRows || cap > maxPayload+scanHeaderBytes+scanAlignment-1 {
		return errstr(errors.New("invalid TreeDB scan batch capacity"))
	}
	metadata := unsafe.Slice(rows, int(limit))
	at, n := 0, 0
	for n < len(metadata) && s.it.Valid() {
		if fetchPayload == 0 && s.kind == secondary {
			k := s.it.Key()
			if len(k) != 17 || k[0] != secondary {
				s.failure = errors.New("invalid secondary index key")
				break
			}
			metadata[n].id = C.int64_t(num(k[9:17]))
			metadata[n].bucket = C.int64_t(num(k[1:9]))
			metadata[n].off = 0
			metadata[n].len = 0
			n++
			s.it.Next()
			continue
		}
		rid, r, e := s.current()
		if e != nil {
			s.failure = e
			break
		}
		if fetchPayload != 0 {
			slotBytes := (scanHeaderBytes + r.n + scanAlignment - 1) &^ (scanAlignment - 1)
			if slotBytes > int(cap)-at {
				if n == 0 {
					*needed = C.size_t(slotBytes)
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
			at += slotBytes
		}
		metadata[n].id = C.int64_t(rid)
		metadata[n].bucket = C.int64_t(r.bucket)
		n++
		s.it.Next()
	}
	if s.failure == nil && !s.it.Valid() {
		s.failure = s.it.Error()
	}
	if s.failure == nil && !s.it.Valid() {
		*eof = 1
	}
	// Don't fail a LIMIT or a portal fetch on an error in a row the caller
	// didn't ask for. The packed prefix remains valid through the next call.
	*count = C.int(n)
	if n == 0 {
		return errstr(s.failure)
	}
	return nil
}

type scanBatchBuf struct {
	rows  []C.FdwScanRow
	arena []byte
}

func newScanBatchBuf(maxRows, arenaBytes int) *scanBatchBuf {
	return &scanBatchBuf{
		rows:  make([]C.FdwScanRow, maxRows),
		arena: make([]byte, arenaBytes),
	}
}

func (b *scanBatchBuf) next(cursor uint64, fetchPayload bool, limit int) (count int, needed int, err error) {
	var fp C.int
	if fetchPayload {
		fp = 1
	}
	var ptr unsafe.Pointer
	if len(b.arena) > 0 {
		ptr = unsafe.Pointer(&b.arena[0])
	}
	var cnt C.int
	var need C.size_t
	var eof C.int
	err = consumeCError(fdw_next_batch(C.uint64_t(cursor), fp, &b.rows[0], C.int(limit), ptr, C.size_t(len(b.arena)), &cnt, &need, &eof))
	return int(cnt), int(need), err
}

func (b *scanBatchBuf) nextWithEOF(cursor uint64, fetchPayload bool, limit int) (count int, needed int, eof bool, err error) {
	var fp C.int
	if fetchPayload {
		fp = 1
	}
	var ptr unsafe.Pointer
	if len(b.arena) > 0 {
		ptr = unsafe.Pointer(&b.arena[0])
	}
	var cnt C.int
	var need C.size_t
	var done C.int
	err = consumeCError(fdw_next_batch(C.uint64_t(cursor), fp, &b.rows[0], C.int(limit), ptr, C.size_t(len(b.arena)), &cnt, &need, &done))
	return int(cnt), int(need), done != 0, err
}

func (b *scanBatchBuf) rowAt(i int) (id, bucket int64, off, length uint32) {
	r := b.rows[i]
	return int64(r.id), int64(r.bucket), uint32(r.off), uint32(r.len)
}

func (b *scanBatchBuf) payloadAt(i int) []byte {
	r := b.rows[i]
	start := int(r.off) + scanHeaderBytes
	return b.arena[start : start+int(r.len)]
}
