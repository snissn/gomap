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
	"math/bits"
	"time"
	"unsafe"

	td "github.com/snissn/gomap/TreeDB"
)

const (
	primary      = 1
	secondary    = 2
	scanPoolSize = 16
)

// Both the native store and an active writer implement the append/iterator
// contract. C holds the owner lease for the whole SQL transaction.
type reader interface {
	GetAppend(k, dst []byte) ([]byte, error)
	Iterator(start, end []byte) (td.Iterator, error)
	ReverseIterator(start, end []byte) (td.Iterator, error)
}

type scan struct {
	it       td.Iterator
	src      reader
	kind     int
	failure  error // report a prefetch failure when the executor asks for that row
	handle   uint64
	inUse    bool
	pooled   bool
	slot     int
	startBuf [17]byte
	endBuf   [17]byte
}

var headScratch [inlineValue]byte
var pointKey [9]byte // no scan retains this backend-local synchronous point key
var secondaryKeyScratch [17]byte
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

func fillPrimaryKey(dst *[9]byte, id int64) []byte {
	dst[0] = primary
	binary.BigEndian.PutUint64(dst[1:], uint64(id)^(1<<63))
	return dst[:]
}

func primaryKey(id int64) []byte {
	return fillPrimaryKey(&pointKey, id)
}

func secondaryKey(bucket, id int64) []byte {
	secondaryKeyScratch[0] = secondary
	binary.BigEndian.PutUint64(secondaryKeyScratch[1:9], uint64(bucket)^(1<<63))
	binary.BigEndian.PutUint64(secondaryKeyScratch[9:], uint64(id)^(1<<63))
	return secondaryKeyScratch[:]
}

var db *td.DB
var tx *td.ConditionalTxn
var txStore td.ConditionalTxn
var scanSlots [scanPoolSize]scan
var scanPoolMask uint16
var extraScans map[uint64]*scan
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

func allocScan() *scan {
	if scanPoolMask != ^uint16(0) {
		idx := bits.TrailingZeros16(^scanPoolMask)
		scanPoolMask |= 1 << uint(idx)
		s := &scanSlots[idx]
		*s = scan{inUse: true, pooled: true, slot: idx}
		return s
	}
	return &scan{inUse: true}
}

func releaseScan(s *scan) {
	if s == nil || !s.inUse {
		return
	}
	h := s.handle
	pooled := s.pooled
	slot := s.slot
	s.it = nil
	s.src = nil
	s.failure = nil
	s.handle = 0
	s.inUse = false
	if pooled {
		scanPoolMask &^= 1 << uint(slot)
	} else if extraScans != nil {
		delete(extraScans, h)
	}
}

func assignScanHandle(s *scan) uint64 {
	seq++
	if (seq << 5) == 0 {
		seq = 1
	}
	var h uint64
	if s.pooled {
		h = (seq << 5) | uint64(s.slot+1)
	} else {
		h = seq << 5
		if extraScans == nil {
			extraScans = map[uint64]*scan{}
		}
		extraScans[h] = s
	}
	s.handle = h
	return h
}

func lookupScan(handle uint64) *scan {
	slot := handle & 31
	if slot >= 1 && slot <= scanPoolSize {
		s := &scanSlots[slot-1]
		if s.inUse && s.handle == handle {
			return s
		}
		return nil
	}
	if extraScans == nil {
		return nil
	}
	return extraScans[handle]
}

var dbPath string
var openNS, beginNS, bodyNS, endNS, closeNS int64
var started time.Time
var timingActive bool

//export fdw_open
func fdw_open(path *C.char, write C.int, trace C.int, locked *C.int) *C.char {
	*locked = 0
	dir := dbPath
	if path != nil {
		dir = C.GoString(path)
	}
	if dir == "" || tx != nil || (db != nil && dbPath != dir) {
		return errstr(errors.New("unexpected active TreeDB handle"))
	}
	openNS, beginNS, bodyNS, endNS, closeNS = 0, 0, 0, 0, 0
	timingActive = trace != 0
	lastWriteRead.valid = false
	var e error
	if db == nil {
		o := td.OptionsFor(td.ProfileCommandWALDurable, dir)
		o.MemtableMode = "cow_btree"
		// A single PostgreSQL backend owns this store exclusively; one shard
		// avoids multi-shard cursor and merging-heap overhead on every scan.
		o.MemtableShards = 1
		// Keep index leaves in pager pages and all FDW row chunks inline so
		// backend handoffs never exhaust TreeDB's COW snapshot resource budget.
		o.IndexOuterLeavesInValueLog = false
		o.ValueLog.PointerThreshold = inlinePointerThreshold
		var t time.Time
		if timingActive {
			t = time.Now()
		}
		db, e = td.Open(o)
		if timingActive {
			openNS = time.Since(t).Nanoseconds()
		}
		if e != nil {
			db = nil
			if errors.Is(e, td.ErrLocked) {
				*locked = 1
			}
			return errstr(e)
		}
		dbPath = dir
	}
	if timingActive {
		started = time.Now()
	}
	if write != 0 {
		e = beginWrite(timingActive)
		if e != nil {
			_ = db.Close()
			db = nil
			dbPath = ""
		}
	}
	return errstr(e)
}

func beginWrite(trace bool) error {
	if tx != nil {
		return nil
	}
	if db == nil {
		return errors.New("no active TreeDB store")
	}
	var t time.Time
	if trace {
		t = time.Now()
	}
	e := db.InitConditionalTxnWithSnapshot(&txStore)
	if trace {
		beginNS = time.Since(t).Nanoseconds()
	}
	if e == nil {
		tx = &txStore
	} else {
		txStore = td.ConditionalTxn{}
	}
	return e
}

//export fdw_begin_write
func fdw_begin_write(trace C.int) *C.char { return errstr(beginWrite(trace != 0)) }

func activeReader(committed bool) reader {
	if !committed && tx != nil {
		return tx
	}
	return db
}

//export fdw_end
func fdw_end(commit, retain, trace C.int) *C.char {
	lastWriteRead.valid = false
	for scanPoolMask != 0 {
		idx := bits.TrailingZeros16(scanPoolMask)
		s := &scanSlots[idx]
		if s.it != nil {
			_ = s.it.Close()
		}
		releaseScan(s)
	}
	for i := range extraScans {
		stop(i)
	}
	if db == nil {
		timingActive = false
		return nil
	}
	measure := trace != 0
	var e error
	if measure && timingActive {
		bodyNS = time.Since(started).Nanoseconds()
	}
	if tx != nil {
		var t time.Time
		if measure {
			t = time.Now()
		}
		if commit != 0 {
			e = tx.CommitSync()
			if e != nil {
				_ = tx.Close()
			}
		} else {
			e = tx.Close()
		}
		if measure {
			endNS = time.Since(t).Nanoseconds()
		}
		tx = nil
		// Closed native transaction storage can retain its DB pointer; do
		// not pin a former store and all its caches in a backend that changes
		// ownership or subsequently performs read-only work.
		txStore = td.ConditionalTxn{}
	}
	if retain == 0 || e != nil {
		var t time.Time
		if measure {
			t = time.Now()
		}
		ce := db.Close()
		if measure {
			closeNS = time.Since(t).Nanoseconds()
		}
		if e == nil {
			e = ce
		}
		db = nil
		dbPath = ""
	}
	timingActive = false
	return errstr(e)
}

//export fdw_timing
func fdw_timing(openNSOut, beginNSOut, bodyNSOut, endNSOut, closeNSOut *C.int64_t) {
	*openNSOut = C.int64_t(openNS)
	*beginNSOut = C.int64_t(beginNS)
	*bodyNSOut = C.int64_t(bodyNS)
	*endNSOut = C.int64_t(endNS)
	*closeNSOut = C.int64_t(closeNS)
}

//export fdw_mutate
func fdw_mutate(op C.int, id, bucket C.int64_t, p unsafe.Pointer, n C.int, dup *C.int) *C.char {
	if tx == nil {
		return errstr(errors.New("no active TreeDB transaction"))
	}
	*dup = 0
	if op == 1 {
		lastWriteRead.valid = false
		return errstr(insertRow(int64(id), int64(bucket), p, int(n), dup))
	}
	if op != 3 && (n < 0 || int(n) > maxPayload) {
		return errstr(fmt.Errorf("TreeDB FDW payload exceeds %d bytes", maxPayload))
	}
	k := primaryKey(int64(id))
	var prior rowShape
	var e error
	known := lastWriteRead.valid && lastWriteRead.id == int64(id)
	lastWriteRead.valid = false // every staged mutation may invalidate prior metadata
	if known {
		prior = rowShape{bucket: lastWriteRead.bucket, n: lastWriteRead.size}
	} else {
		var old []byte
		old, e = tx.GetAppend(k, headScratch[:0])
		if errors.Is(e, td.ErrKeyNotFound) {
			return errstr(errors.New("TreeDB row not found for mutation"))
		}
		if e != nil {
			return errstr(e)
		}
		prior, e = parseRow(old)
		if e != nil {
			return errstr(e)
		}
	}
	if op == 3 || (op == 2 && prior.bucket != int64(bucket)) {
		if e = tx.Delete(secondaryKey(prior.bucket, int64(id))); e != nil {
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
	if prior.bucket != int64(bucket) {
		e = tx.Set(secondaryKey(int64(bucket), int64(id)), secondaryValue[:])
	}
	return errstr(e)
}

func stop(i uint64) {
	s := lookupScan(i)
	if s == nil {
		return
	}
	if s.it != nil {
		_ = s.it.Close()
	}
	releaseScan(s)
}

//export fdw_scan_close
func fdw_scan_close(i C.uint64_t) { stop(uint64(i)) }

// inclusive bounds supplied by PostgreSQL after intersecting matching predicates
//
//export fdw_scan_open
func fdw_scan_open(kind, reverse, committed C.int, lo, hi C.int64_t, secondaryID C.int, idLo, idHi C.int64_t, out *C.uint64_t) *C.char {
	if db == nil {
		return errstr(errors.New("no active TreeDB store"))
	}
	if lo <= hi && secondaryID != 0 && (kind != secondary || lo != hi || idLo > idHi) {
		return errstr(errors.New("invalid TreeDB composite secondary bounds"))
	}
	src := activeReader(committed != 0)
	s := allocScan()
	s.kind = int(kind)
	s.src = src
	if lo <= hi {
		var start, end []byte
		s.startBuf[0] = byte(kind)
		binary.BigEndian.PutUint64(s.startBuf[1:9], uint64(lo)^(1<<63))
		start = s.startBuf[:9]

		if hi < math.MaxInt64 {
			s.endBuf[0] = byte(kind)
			binary.BigEndian.PutUint64(s.endBuf[1:9], uint64(int64(hi)+1)^(1<<63))
			end = s.endBuf[:9]
		} else {
			s.endBuf[0] = byte(kind) + 1
			end = s.endBuf[:1]
		}

		if secondaryID != 0 {
			// Restrict the lexicographic interval only for one known bucket.
			// INT64_MAX uses the next bucket (or namespace) as exclusive end.
			binary.BigEndian.PutUint64(s.startBuf[9:17], uint64(idLo)^(1<<63))
			start = s.startBuf[:17]
			if idHi < math.MaxInt64 {
				s.endBuf[0] = secondary
				binary.BigEndian.PutUint64(s.endBuf[1:9], uint64(lo)^(1<<63))
				binary.BigEndian.PutUint64(s.endBuf[9:17], uint64(int64(idHi)+1)^(1<<63))
				end = s.endBuf[:17]
			}
		}
		var it td.Iterator
		var e error
		if reverse != 0 {
			it, e = src.ReverseIterator(start, end)
		} else {
			it, e = src.Iterator(start, end)
		}
		if e != nil {
			releaseScan(s)
			return errstr(e)
		}
		s.it = it
	}
	*out = C.uint64_t(assignScanHandle(s))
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
		if need > 0 && &got[0] != &dst[start] {
			copy(dst[start:start+need], got)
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

var noopPattern [maxPayload]byte

func init() {
	for i := range noopPattern {
		noopPattern[i] = byte(i*31 + 17)
	}
}

// fdw_noop is an explicit boundary-control entry point used to measure the
// pure cgo + full datum-copy floor without touching any TreeDB store.
// Every requested byte is deterministically overwritten so caller memory is
// never exposed uninitialized.
//
//export fdw_noop
func fdw_noop(id C.int64_t, p unsafe.Pointer, n C.size_t) {
	if n == 0 || p == nil {
		return
	}
	dst := unsafe.Slice((*byte)(p), int(n))
	for off := 0; off < len(dst); {
		off += copy(dst[off:], noopPattern[:])
	}
	if len(dst) >= 8 {
		binary.BigEndian.PutUint64(dst[:8], uint64(id))
	} else {
		dst[0] = byte(id)
	}
}
