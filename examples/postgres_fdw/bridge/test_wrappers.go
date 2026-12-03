//go:build postgres_fdw && cgo

package main

/*
#include <stdlib.h>
#include <stdint.h>
*/
import "C"

import (
	"errors"
	"unsafe"
)

func consumeCError(p *C.char) error {
	if p == nil {
		return nil
	}
	msg := C.GoString(p)
	C.free(unsafe.Pointer(p))
	return errors.New(msg)
}

func callCopyOut(src reader, rid int64, r rowShape, dst []byte) (int, error) {
	var ptr unsafe.Pointer
	if len(dst) > 0 {
		ptr = unsafe.Pointer(&dst[0])
	}
	var outLen C.size_t
	err := copyOut(src, rid, r, ptr, C.size_t(len(dst)), &outLen)
	return int(outLen), err
}

func callFdwOpen(dir string, write bool) (bool, error) {
	var cdir *C.char
	if dir != "" {
		cdir = C.CString(dir)
		defer C.free(unsafe.Pointer(cdir))
	}
	var w C.int
	if write {
		w = 1
	}
	var locked C.int
	err := consumeCError(fdw_open(cdir, w, 0, &locked))
	return locked != 0, err
}

func callFdwBeginWrite() error {
	return consumeCError(fdw_begin_write(0))
}

func callFdwEnd(commit, retain bool) error {
	var c, r C.int
	if commit {
		c = 1
	}
	if retain {
		r = 1
	}
	return consumeCError(fdw_end(c, r, 0))
}

func callFdwTiming() (openNS, beginNS, bodyNS, endNS, closeNS int64) {
	var o, b, body, end, cl C.int64_t
	fdw_timing(&o, &b, &body, &end, &cl)
	return int64(o), int64(b), int64(body), int64(end), int64(cl)
}

func callFdwPoint(want int64, committed bool, dst []byte) (present bool, bucket int64, n int, err error) {
	var comm C.int
	if committed {
		comm = 1
	}
	var pres C.int
	var bkt C.int64_t
	var outLen C.size_t
	var ptr unsafe.Pointer
	if len(dst) > 0 {
		ptr = unsafe.Pointer(&dst[0])
	}
	err = consumeCError(fdw_point(C.int64_t(want), comm, &pres, &bkt, ptr, C.size_t(len(dst)), &outLen))
	return pres != 0, int64(bkt), int(outLen), err
}

func callFdwScanOpen(kind int, reverse, committed bool, lo, hi int64, secondaryID bool, idLo, idHi int64) (uint64, error) {
	var rev, comm, secID C.int
	if reverse {
		rev = 1
	}
	if committed {
		comm = 1
	}
	if secondaryID {
		secID = 1
	}
	var cursor C.uint64_t
	err := consumeCError(fdw_scan_open(C.int(kind), rev, comm, C.int64_t(lo), C.int64_t(hi), secID, C.int64_t(idLo), C.int64_t(idHi), &cursor))
	return uint64(cursor), err
}

func callFdwScanClose(cursor uint64) {
	fdw_scan_close(C.uint64_t(cursor))
}

func callFdwMutate(op int, id, bucket int64, payload []byte) (dup bool, err error) {
	var ptr unsafe.Pointer
	if len(payload) > 0 {
		ptr = unsafe.Pointer(&payload[0])
	}
	var d C.int
	err = consumeCError(fdw_mutate(C.int(op), C.int64_t(id), C.int64_t(bucket), ptr, C.int(len(payload)), &d))
	return d != 0, err
}

func callFdwNoop(id int64, dst []byte) {
	var ptr unsafe.Pointer
	if len(dst) > 0 {
		ptr = unsafe.Pointer(&dst[0])
	}
	fdw_noop(C.int64_t(id), ptr, C.size_t(len(dst)))
}

func lookupScanForTest(cursor uint64) *scan {
	return lookupScan(cursor)
}
