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

// Both the native store and an active writer implement the append/iterator
// contract. C holds the owner lease for the whole SQL transaction.
type reader interface {
	GetAppend(k, dst []byte) ([]byte, error)
	Iterator(start, end []byte) (td.Iterator, error)
}
type scan struct {
	it   td.Iterator
	src  reader
	kind int
}

var headScratch [inlineValue]byte
var pointKey [9]byte // no scan retains this backend-local synchronous point key
var fragmentKey [13]byte
var writeScratch [inlineValue]byte

// The point scan supplying UPDATE/DELETE RETURNING already validated and read
// this row in the native writer. Cache only scalar metadata, never row bytes.
var lastWriteRead struct {
	valid  bool
	id     int64
	bucket int64
	size   int
}

func primaryKey(id int64) []byte {
	pointKey[0] = primary
	binary.BigEndian.PutUint64(pointKey[1:], uint64(id)^(1<<63))
	return pointKey[:]
}

var db *td.DB
var tx *td.ConditionalTxn
var txStore td.ConditionalTxn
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
func fdw_open(path *C.char, write C.int, locked *C.int) *C.char {
	*locked = 0
	dir := dbPath
	if path != nil {
		dir = C.GoString(path)
	}
	if dir == "" || tx != nil || (db != nil && dbPath != dir) {
		return errstr(errors.New("unexpected active TreeDB handle"))
	}
	openNS, beginNS, bodyNS, endNS, closeNS = 0, 0, 0, 0, 0
	lastWriteRead.valid = false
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
	started = time.Now()
	if write != 0 {
		e = beginWrite()
		if e != nil {
			_ = db.Close()
			db = nil
			dbPath = ""
		}
	}
	return errstr(e)
}

func beginWrite() error {
	if tx != nil {
		return nil
	}
	if db == nil {
		return errors.New("no active TreeDB store")
	}
	t := time.Now()
	e := db.InitConditionalTxnWithSnapshot(&txStore)
	beginNS = time.Since(t).Nanoseconds()
	if e == nil {
		tx = &txStore
	} else {
		txStore = td.ConditionalTxn{}
	}
	return e
}

//export fdw_begin_write
func fdw_begin_write() *C.char { return errstr(beginWrite()) }

func activeReader(committed bool) reader {
	if !committed && tx != nil {
		return tx
	}
	return db
}

//export fdw_end
func fdw_end(commit, retain C.int) *C.char {
	lastWriteRead.valid = false
	for i := range scans {
		stop(i)
	}
	if db == nil {
		return nil
	}
	var e error
	bodyNS = time.Since(started).Nanoseconds()
	if tx != nil {
		t := time.Now()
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
		// Closed native transaction storage can retain its DB pointer; do
		// not pin a former store and all its caches in a backend that changes
		// ownership or subsequently performs read-only work.
		txStore = td.ConditionalTxn{}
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
	k := primaryKey(int64(id))
	var prior rowShape
	var e error
	known := op != 1 && lastWriteRead.valid && lastWriteRead.id == int64(id)
	lastWriteRead.valid = false // every staged mutation may invalidate prior metadata
	if known {
		prior = rowShape{bucket: lastWriteRead.bucket, n: lastWriteRead.size}
	} else {
		var old []byte
		old, e = tx.GetAppend(k, headScratch[:0])
		if errors.Is(e, td.ErrKeyNotFound) {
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
		}
	}
	if op == 3 || (op == 2 && prior.bucket != int64(bucket)) {
		if e = tx.Delete(key(secondary, prior.bucket, int64(id))); e != nil {
			return errstr(e)
		}
	}
	if op == 3 {
		if e = removeChunks(tx, int64(id), 0, chunkCount(prior.n)); e != nil {
			return errstr(e)
		}
		return errstr(tx.Delete(k))
	}
	if e = writeDataBuffered(tx, k, int64(id), int64(bucket), unsafe.Slice((*byte)(p), int(n)), prior.n, writeScratch[:]); e != nil {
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
func fdw_scan_open(kind, empty, committed C.int, lo, hi C.int64_t, out *C.uint64_t) *C.char {
	if db == nil {
		return errstr(errors.New("no active TreeDB store"))
	}
	src := activeReader(committed != 0)
	s := &scan{kind: int(kind), src: src}
	if empty == 0 && lo <= hi {
		end := []byte{byte(kind) + 1}
		if hi < math.MaxInt64 {
			end = key(byte(kind), int64(hi)+1)
		}
		it, e := src.Iterator(key(byte(kind), int64(lo)), end)
		if e != nil {
			return errstr(e)
		}
		s.it = it
	}
	seq++
	if seq == 0 {
		seq++
	}
	scans[seq] = s
	*out = C.uint64_t(seq)
	return nil
}

// copyOut reports actual required capacity. Without enough room it does not
// modify output bytes or consume an iterator row. PostgreSQL, not Go, owns p;
// it is only used during the current synchronous cgo call.
func copyOut(src reader, rid int64, r rowShape, p unsafe.Pointer, cap C.size_t, n *C.size_t) error {
	*n = C.size_t(r.n)
	if *n > cap {
		return nil
	}
	dst := unsafe.Slice((*byte)(p), r.n)
	copy(dst, r.first)
	if r.n == len(r.first) {
		return nil
	}
	fragmentKey[0] = overflow
	binary.BigEndian.PutUint64(fragmentKey[1:], uint64(rid)^(1<<63))
	for i, start := 0, len(r.first); start < r.n; i, start = i+1, start+inlineValue {
		need := min(inlineValue, r.n-start)
		binary.BigEndian.PutUint32(fragmentKey[9:], uint32(i))
		got, e := src.GetAppend(fragmentKey[:], dst[start:start:start+need])
		if errors.Is(e, td.ErrKeyNotFound) || (e == nil && len(got) != need) {
			return fmt.Errorf("missing or invalid TreeDB payload chunk %d for id %d", i, rid)
		}
		if e != nil {
			return e
		}
	}
	return nil
}

//export fdw_point
func fdw_point(want C.int64_t, committed C.int, present *C.int, bucket *C.int64_t, p unsafe.Pointer, cap C.size_t, n *C.size_t) *C.char {
	*present = 0
	if db == nil {
		return errstr(errors.New("no active TreeDB store"))
	}
	src := activeReader(committed != 0)
	v, e := src.GetAppend(primaryKey(int64(want)), headScratch[:0])
	if errors.Is(e, td.ErrKeyNotFound) {
		return nil
	}
	if e != nil {
		return errstr(e)
	}
	r, e := parseRow(v)
	if e != nil {
		return errstr(e)
	}
	*bucket = C.int64_t(r.bucket)
	*present = 1
	if e = copyOut(src, int64(want), r, p, cap, n); e != nil {
		return errstr(e)
	}
	if committed == 0 && tx != nil && *n <= cap {
		lastWriteRead.valid = true
		lastWriteRead.id, lastWriteRead.bucket, lastWriteRead.size = int64(want), r.bucket, r.n
	}
	return nil
}

//export fdw_next
func fdw_next(i C.uint64_t, present *C.int, id, bucket *C.int64_t, p unsafe.Pointer, cap C.size_t, n *C.size_t) *C.char {
	*present = 0
	s := scans[uint64(i)]
	if s == nil {
		return errstr(errors.New("no active TreeDB cursor"))
	}
	if s.it == nil {
		return nil
	}
	if !s.it.Valid() {
		return errstr(s.it.Error())
	}
	k := s.it.Key()
	var v []byte
	var rid, expectedBucket int64
	if s.kind == secondary {
		if len(k) != 17 || k[0] != secondary {
			return errstr(errors.New("invalid secondary index key"))
		}
		rid = num(k[9:])
		expectedBucket = num(k[1:])
		var e error
		v, e = s.src.GetAppend(primaryKey(rid), headScratch[:0])
		if e != nil {
			return errstr(fmt.Errorf("secondary key without primary: %w", e))
		}
	} else {
		if len(k) != 9 || k[0] != primary {
			return errstr(errors.New("invalid primary key"))
		}
		rid = num(k[1:])
		v = s.it.Value()
	}
	r, e := parseRow(v)
	if e != nil {
		return errstr(e)
	}
	if s.kind == secondary && r.bucket != expectedBucket {
		return errstr(errors.New("secondary entry does not match row"))
	}
	if e = copyOut(s.src, rid, r, p, cap, n); e != nil {
		return errstr(e)
	}
	*id = C.int64_t(rid)
	*bucket = C.int64_t(r.bucket)
	*present = 1
	if *n <= cap {
		s.it.Next()
	}
	return nil
}
