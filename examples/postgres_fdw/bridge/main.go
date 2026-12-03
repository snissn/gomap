//go:build postgres_fdw && cgo

// This Go runtime is loaded by the PostgreSQL backend, never by the postmaster.
package main

/*
#include <stdlib.h>
#include <stdint.h>
*/
import "C"

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"time"
	"unsafe"

	td "github.com/snissn/gomap/TreeDB"
)

const (
	primary   = 1
	secondary = 2
)

type scan struct {
	it    td.Iterator
	kind  int
	point []byte
	id    int64
}

var db *td.DB
var tx *td.ConditionalTxn
var scans = map[uint64]*scan{}
var seq uint64

func errstr(e error) *C.char {
	if e == nil {
		return nil
	}
	return C.CString(e.Error())
}
func key(k byte, nums ...int64) []byte {
	x := make([]byte, 1+8*len(nums))
	x[0] = k
	for i, n := range nums {
		binary.BigEndian.PutUint64(x[1+8*i:], uint64(n)^(1<<63))
	}
	return x
}
func num(b []byte) int64 { return int64(binary.BigEndian.Uint64(b) ^ (1 << 63)) }

var dbPath string
var openNS, beginNS, bodyNS, endNS, closeNS int64
var started time.Time

//export fdw_open
func fdw_open(path *C.char, locked *C.int) *C.char {
	*locked = 0
	dir := C.GoString(path)
	if tx != nil || (db != nil && dbPath != dir) {
		return errstr(errors.New("unexpected active TreeDB handle"))
	}
	openNS, beginNS, bodyNS, endNS, closeNS = 0, 0, 0, 0, 0
	var e error
	if db == nil {
		o := td.OptionsFor(td.ProfileCommandWALDurable, dir)
		o.MemtableMode = "cow_btree"
		// A backend handoff repeatedly opens and closes a writable store. Keeping
		// index leaves in the pager avoids creating a new value-log leaf segment
		// at each checkpoint and exhausting the COW snapshot resource budget.
		// This is a layout choice, not a weaker acknowledgement or WAL policy.
		o.IndexOuterLeavesInValueLog = false
		t := time.Now()
		db, e = td.Open(o)
		openNS = time.Since(t).Nanoseconds()
		if e != nil {
			db = nil
			if errors.Is(e, td.ErrLocked) {
				*locked = 1
			}
			return errstr(e)
		}
		dbPath = dir
	}
	t := time.Now()
	tx, e = db.NewConditionalTxnWithSnapshot()
	beginNS = time.Since(t).Nanoseconds()
	if e != nil {
		_ = db.Close()
		db = nil
		dbPath = ""
	}
	started = time.Now()
	return errstr(e)
}

//export fdw_end
func fdw_end(commit, retain C.int) *C.char {
	for i := range scans {
		stop(i)
	}
	if db == nil {
		return nil
	}
	var e error
	if tx != nil {
		t := time.Now()
		bodyNS = t.Sub(started).Nanoseconds()
		if commit != 0 {
			e = tx.CommitSync()
			if e != nil {
				_ = tx.Close()
			}
		} else {
			e = tx.Close()
		}
		endNS = time.Since(t).Nanoseconds()
		tx = nil
	}
	if retain == 0 || e != nil {
		t := time.Now()
		ce := db.Close()
		closeNS = time.Since(t).Nanoseconds()
		if e == nil {
			e = ce
		}
		db = nil
		dbPath = ""
	}
	return errstr(e)
}

//export fdw_timing
func fdw_timing(o, b, body, end, close *C.int64_t) {
	*o = C.int64_t(openNS)
	*b = C.int64_t(beginNS)
	*body = C.int64_t(bodyNS)
	*end = C.int64_t(endNS)
	*close = C.int64_t(closeNS)
}

//export fdw_mutate
func fdw_mutate(op C.int, id, bucket C.int64_t, p unsafe.Pointer, n C.int, dup *C.int) *C.char {
	if tx == nil {
		return errstr(errors.New("no active TreeDB transaction"))
	}
	*dup = 0
	if op != 3 && (n < 0 || int(n) > maxPayload) {
		return errstr(fmt.Errorf("TreeDB FDW payload exceeds %d bytes", maxPayload))
	}
	k := key(primary, int64(id))
	var prior rowShape
	old, e := tx.Get(k)
	if (old == nil && e == nil) || errors.Is(e, td.ErrKeyNotFound) {
		if op != 1 {
			return errstr(errors.New("TreeDB row not found for mutation"))
		}
	} else if e != nil {
		return errstr(e)
	} else {
		if op == 1 {
			*dup = 1
			return errstr(errors.New("duplicate TreeDB id"))
		}
		prior, e = parseRow(old)
		if e != nil {
			return errstr(e)
		}
		prev := prior.bucket
		if op == 3 || prev != int64(bucket) {
			if e = tx.Delete(key(secondary, prev, int64(id))); e != nil {
				return errstr(e)
			}
		}
	}
	if op == 3 {
		if e = removeChunks(tx, int64(id), 0, chunkCount(prior.n)); e != nil {
			return errstr(e)
		}
		return errstr(tx.Delete(k))
	}
	if e = writeData(tx, int64(id), int64(bucket), unsafe.Slice((*byte)(p), int(n)), prior.n); e != nil {
		return errstr(e)
	}
	if op == 1 || prior.bucket != int64(bucket) {
		e = tx.Set(key(secondary, int64(bucket), int64(id)), []byte{1})
	}
	return errstr(e)
}

func stop(i uint64) {
	s := scans[i]
	if s == nil {
		return
	}
	if s.it != nil {
		_ = s.it.Close()
	}
	delete(scans, i)
}

//export fdw_scan_close
func fdw_scan_close(i C.uint64_t) { stop(uint64(i)) }

// inclusive bounds supplied by PostgreSQL after intersecting matching predicates
//
//export fdw_scan_open
func fdw_scan_open(kind, empty C.int, lo, hi C.int64_t, out *C.uint64_t) *C.char {
	if tx == nil {
		return errstr(errors.New("no TreeDB transaction"))
	}
	s := &scan{kind: int(kind)}
	if empty == 0 && lo <= hi {
		if kind == primary && lo == hi {
			v, e := tx.Get(key(primary, int64(lo)))
			if e == nil {
				s.point = v
				s.id = int64(lo)
			} else if !errors.Is(e, td.ErrKeyNotFound) {
				return errstr(e)
			}
		} else {
			end := []byte{byte(kind) + 1}
			if hi < math.MaxInt64 {
				end = key(byte(kind), int64(hi)+1)
			}
			it, e := tx.Iterator(key(byte(kind), int64(lo)), end)
			if e != nil {
				return errstr(e)
			}
			s.it = it
		}
	}
	seq++
	if seq == 0 {
		seq++
	}
	scans[seq] = s
	*out = C.uint64_t(seq)
	return nil
}

//export fdw_next
func fdw_next(i C.uint64_t, present *C.int, id, bucket *C.int64_t, p *unsafe.Pointer, n *C.size_t) *C.char {
	*present = 0
	*p = nil
	*n = 0
	s := scans[uint64(i)]
	if s == nil {
		return errstr(errors.New("no active TreeDB cursor"))
	}
	var v []byte
	var rid, expectedBucket int64
	if s.point != nil {
		v = s.point
		s.point = nil
		rid = s.id
	} else if s.it != nil {
		if !s.it.Valid() {
			return errstr(s.it.Error())
		}
		k := s.it.Key()
		if s.kind == secondary {
			if len(k) != 17 || k[0] != secondary {
				return errstr(errors.New("invalid secondary index key"))
			}
			rid = num(k[9:])
			var e error
			v, e = tx.Get(key(primary, rid))
			if e != nil {
				return errstr(fmt.Errorf("secondary key without primary: %w", e))
			}
			expectedBucket = num(k[1:])
		} else {
			if len(k) != 9 || k[0] != primary {
				return errstr(errors.New("invalid primary key"))
			}
			rid = num(k[1:])
			v = append([]byte(nil), s.it.Value()...)
		}
		s.it.Next()
	} else {
		return nil
	}
	r, e := parseRow(v)
	if e != nil {
		return errstr(e)
	}
	if s.kind == secondary && r.bucket != expectedBucket {
		return errstr(errors.New("secondary entry does not match row"))
	}
	payload, e := readData(tx, rid, r)
	if e != nil {
		return errstr(e)
	}
	*id = C.int64_t(rid)
	*bucket = C.int64_t(r.bucket)
	*present = 1
	*n = C.size_t(len(payload))
	if len(payload) != 0 {
		*p = C.CBytes(payload)
	}
	return nil
}
