// Experimental session-owned transactions in a PRIVATE payload protocol using the stock TDB1 frame codec.
// Deliberately not a drop-in client for the stock native collection service.
package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	td "github.com/snissn/gomap/TreeDB"
	nw "github.com/snissn/gomap/TreeDB/internal/nativewire"
)

const (
	primary   = 1
	secondary = 2
	maxFrame  = 4 << 20

	scanFlagReverse       = 0x01
	scanFlagOmitPayload   = 0x02
	scanFlagImplicitBegin = 0x04

	frameHeaderLen = 40
	maxCursors     = 16
	maxReadCache   = 256
	maxRetainOut   = 2 << 20
	maxRetainTmp   = 128 << 10

	defaultPointerThreshold = 1536
	defaultMemtableShards   = 1
)

var (
	le = binary.LittleEndian

	errBadRequest          = errors.New("malformed call or no active transaction")
	errUnknownCursor       = errors.New("unknown cursor")
	errInvalidMutation     = errors.New("invalid mutation or active cursor")
	errMissingRow          = errors.New("missing update/delete")
	errDuplicateID         = errors.New("duplicate TreeDB id")
	errSnapshotUnavailable = errors.New("snapshot unavailable")
	errSecondaryMismatch   = errors.New("secondary mismatch")
	errBadIndexedKey       = errors.New("bad indexed key")

	echoPayload        = bytes.Repeat([]byte{'a'}, 128)
	secondaryValue     = []byte{1}
	helloBanner        = []byte("FDWTXN01")
	faultFile          string
	counts             [256]atomic.Uint64
	rpcRequestDeadline = 45 * time.Second
)

func decodeInt64(b []byte) int64     { return int64(binary.BigEndian.Uint64(b) ^ (1 << 63)) }
func echoBucket(id int64) int64      { return ((id % 128) + 128) % 128 }
func add32(b []byte, n int) []byte   { return le.AppendUint32(b, uint32(n)) }
func add64(b []byte, n int64) []byte { return le.AppendUint64(b, uint64(n)) }

type cursorSlot struct {
	id               uint64
	it               td.Iterator
	snap             td.Snapshot // non-nil only for one-shot read-only snapshot cursors
	kind             byte
	omitPayload      bool
	pageNum          uint32
	isEcho           bool
	echoReverse      bool
	echoNext         int64
	echoEnd          int64
	echoStep         int64
	active           bool
	startBuf         [17]byte
	endBuf           [17]byte
	aggMode          bool
	aggSpecs         [maxAggSpecs]aggSpec
	aggNumSpecs      int
	aggRecordBytes   int
	aggNeedSumID     bool
	aggNeedSumBucket bool
}

type readMeta struct {
	id     int64
	bucket int64
}

type conn struct {
	owner        *fdwOwner
	coll         *collSession
	db           *td.DB
	tx           *td.ConditionalTxn
	txBuf        td.ConditionalTxn
	cursors      [maxCursors]cursorSlot
	cursorCount  int
	readCache    [maxReadCache]readMeta
	readCacheLen int
	sn           uint64
	echo         bool
	active       bool
	kvHasWrites  bool
	out          []byte
	tmp          []byte
	pkBuf        [9]byte
	skBuf        [17]byte
}

func (s *conn) primaryKeySlice(id int64) []byte {
	s.pkBuf[0] = primary
	binary.BigEndian.PutUint64(s.pkBuf[1:9], uint64(id)^(1<<63))
	return s.pkBuf[:]
}

func (s *conn) secondaryKeySlice(bucket, id int64) []byte {
	s.skBuf[0] = secondary
	binary.BigEndian.PutUint64(s.skBuf[1:9], uint64(bucket)^(1<<63))
	binary.BigEndian.PutUint64(s.skBuf[9:17], uint64(id)^(1<<63))
	return s.skBuf[:]
}

func (s *conn) closeSlot(idx int) {
	c := &s.cursors[idx]
	if !c.active {
		return
	}
	if c.it != nil {
		_ = c.it.Close()
		c.it = nil
	}
	if c.snap != nil {
		_ = c.snap.Close()
		c.snap = nil
	}
	*c = cursorSlot{}
	s.cursorCount--
}

func (s *conn) findCursor(id uint64) int {
	for i := range s.cursors {
		if s.cursors[i].active && s.cursors[i].id == id {
			return i
		}
	}
	return -1
}

func (s *conn) allocCursorSlot() int {
	for i := range s.cursors {
		if !s.cursors[i].active {
			return i
		}
	}
	return -1
}

func (s *conn) nextCursorID() uint64 {
	s.sn++
	if s.sn == 0 {
		s.sn = 1
	}
	return s.sn
}

func (s *conn) findReadMeta(id int64) (int64, bool) {
	for i := 0; i < s.readCacheLen; i++ {
		if s.readCache[i].id == id {
			return s.readCache[i].bucket, true
		}
	}
	return 0, false
}

func (s *conn) putReadMeta(id, bucket int64) {
	for i := 0; i < s.readCacheLen; i++ {
		if s.readCache[i].id == id {
			s.readCache[i].bucket = bucket
			return
		}
	}
	if s.readCacheLen < len(s.readCache) {
		s.readCache[s.readCacheLen] = readMeta{id: id, bucket: bucket}
		s.readCacheLen++
	}
}

func (s *conn) delReadMeta(id int64) {
	for i := 0; i < s.readCacheLen; i++ {
		if s.readCache[i].id == id {
			s.readCacheLen--
			s.readCache[i] = s.readCache[s.readCacheLen]
			return
		}
	}
}

func (s *conn) beginBenchTxn() error {
	if err := s.db.InitConditionalTxnWithSnapshot(&s.txBuf); err != nil {
		return err
	}
	s.tx = &s.txBuf
	s.echo = false
	s.active = true
	s.readCacheLen = 0
	return nil
}

func (s *conn) finish(commit bool) error {
	for i := range s.cursors {
		if s.cursors[i].active {
			s.closeSlot(i)
		}
	}
	s.readCacheLen = 0
	s.active = false
	s.echo = false
	s.kvHasWrites = false
	if s.tx == nil {
		return nil
	}
	t := s.tx
	s.tx = nil
	if commit {
		err := t.CommitSync()
		if err != nil {
			_ = t.Close()
		}
		return err
	}
	return t.Close()
}

type getter interface {
	GetAppend([]byte, []byte) ([]byte, error)
}

func appendWireRow(out []byte, id, bucket int64, payload []byte, omitPayload bool) []byte {
	out = add64(out, id)
	out = add64(out, bucket)
	if !omitPayload {
		out = add32(out, len(payload))
		out = append(out, payload...)
	}
	return out
}

func (s *conn) appendParsedRow(out []byte, id int64, v []byte, omitPayload bool) ([]byte, int64, error) {
	bucket, payload, err := parseRow(v)
	if err != nil {
		return out, 0, err
	}
	return appendWireRow(out, id, bucket, payload, omitPayload), bucket, nil
}

func (s *conn) mut(op byte, id, bucket int64, v []byte) error {
	if op < 1 || op > 3 || len(v) > maxPayload || s.cursorCount > 0 {
		return errInvalidMutation
	}
	pk := s.primaryKeySlice(id)
	if op == 1 {
		encoded, err := encodeRow(s.tmp[:0], bucket, v)
		if err != nil {
			return err
		}
		s.tmp = encoded
		inserted, err := s.tx.SetIfAbsent(pk, encoded)
		if err != nil {
			return err
		}
		if !inserted {
			return errDuplicateID
		}
		if err := s.tx.Set(s.secondaryKeySlice(bucket, id), secondaryValue); err != nil {
			return err
		}
		s.putReadMeta(id, bucket)
		return nil
	}
	var oldBucket int64
	// Reuse primary read metadata cached earlier within the SAME ConditionalTxn,
	// which already recorded pk's read revision for conflict detection.
	if cachedBucket, ok := s.findReadMeta(id); ok {
		oldBucket = cachedBucket
	} else {
		data, err := s.tx.GetAppend(pk, s.tmp[:0])
		if errors.Is(err, td.ErrKeyNotFound) {
			return errMissingRow
		}
		if err != nil {
			return err
		}
		oldBucket, _, err = parseRow(data)
		if err != nil {
			return err
		}
	}
	if op == 3 || (op == 2 && bucket != oldBucket) {
		if err := s.tx.Delete(s.secondaryKeySlice(oldBucket, id)); err != nil {
			return err
		}
	}
	if op == 3 {
		s.delReadMeta(id)
		return s.tx.Delete(pk)
	}
	encoded, err := encodeRow(s.tmp[:0], bucket, v)
	if err != nil {
		return err
	}
	s.tmp = encoded
	if err := s.tx.Set(pk, encoded); err != nil {
		return err
	}
	if bucket != oldBucket {
		if err := s.tx.Set(s.secondaryKeySlice(bucket, id), secondaryValue); err != nil {
			return err
		}
	}
	s.putReadMeta(id, bucket)
	return nil
}

func (s *conn) openRange(out []byte, kind byte, lo, hi int64, flags byte, oneshot bool, fetchFirstPage bool) ([]byte, error) {
	if (kind != primary && kind != secondary) || s.cursorCount >= maxCursors {
		return nil, errBadRequest
	}
	if lo > hi {
		out = add64(out, 0)
		out = add32(out, 1<<31)
		return out, nil
	}
	reverse := (flags & scanFlagReverse) != 0
	omitPayload := (flags & scanFlagOmitPayload) != 0

	slot := s.allocCursorSlot()
	if slot < 0 {
		return nil, errBadRequest
	}
	c := &s.cursors[slot]
	startKey, endKey := rangeBoundsInto(&c.startBuf, &c.endBuf, kind, lo, hi)
	var snap td.Snapshot
	var it td.Iterator
	var err error
	if oneshot {
		snap = s.db.AcquireSnapshot()
		if snap == nil {
			*c = cursorSlot{}
			return nil, errSnapshotUnavailable
		}
		if reverse {
			it, err = snap.ReverseIterator(startKey, endKey)
		} else {
			it, err = snap.Iterator(startKey, endKey)
		}
		if err != nil {
			_ = snap.Close()
			*c = cursorSlot{}
			return nil, err
		}
	} else {
		if reverse {
			it, err = s.tx.ReverseIterator(startKey, endKey)
		} else {
			it, err = s.tx.Iterator(startKey, endKey)
		}
		if err != nil {
			*c = cursorSlot{}
			return nil, err
		}
	}

	cid := s.nextCursorID()
	c.id = cid
	c.it = it
	c.snap = snap
	c.kind = kind
	c.omitPayload = omitPayload
	c.active = true
	s.cursorCount++

	if !fetchFirstPage {
		return add64(out, int64(cid)), nil
	}
	cidPos := len(out)
	out = add64(out, int64(cid))
	out, terminal, err := s.pageSlot(out, slot)
	if err != nil {
		s.closeSlot(slot)
		return nil, err
	}
	if terminal {
		le.PutUint64(out[cidPos:cidPos+8], 0)
	}
	return out, nil
}

func (s *conn) openComposite(out []byte, bucket, lo, hi int64, flags byte, oneshot bool) ([]byte, error) {
	if lo > hi || s.cursorCount >= maxCursors {
		return nil, errBadRequest
	}
	reverse := (flags & scanFlagReverse) != 0
	omitPayload := (flags & scanFlagOmitPayload) != 0

	slot := s.allocCursorSlot()
	if slot < 0 {
		return nil, errBadRequest
	}
	c := &s.cursors[slot]
	startKey, endKey := compositeBoundsInto(&c.startBuf, &c.endBuf, bucket, lo, hi)
	var snap td.Snapshot
	var it td.Iterator
	var err error
	if oneshot {
		snap = s.db.AcquireSnapshot()
		if snap == nil {
			*c = cursorSlot{}
			return nil, errSnapshotUnavailable
		}
		if reverse {
			it, err = snap.ReverseIterator(startKey, endKey)
		} else {
			it, err = snap.Iterator(startKey, endKey)
		}
		if err != nil {
			_ = snap.Close()
			*c = cursorSlot{}
			return nil, err
		}
	} else {
		if reverse {
			it, err = s.tx.ReverseIterator(startKey, endKey)
		} else {
			it, err = s.tx.Iterator(startKey, endKey)
		}
		if err != nil {
			*c = cursorSlot{}
			return nil, err
		}
	}

	cid := s.nextCursorID()
	c.id = cid
	c.it = it
	c.snap = snap
	c.kind = secondary
	c.omitPayload = omitPayload
	c.active = true
	s.cursorCount++

	cidPos := len(out)
	out = add64(out, int64(cid))
	out, terminal, err := s.pageSlot(out, slot)
	if err != nil {
		s.closeSlot(slot)
		return nil, err
	}
	if terminal {
		le.PutUint64(out[cidPos:cidPos+8], 0)
	}
	return out, nil
}

func (s *conn) openEchoRange(out []byte, p []byte) ([]byte, error) {
	if s.cursorCount >= maxCursors {
		return nil, errBadRequest
	}
	var lo, hi, step int64
	var flags byte
	switch len(p) {
	case 18:
		// [kind:1][lo:8][hi:8][flags:1]
		if p[0] != primary {
			return nil, errBadRequest
		}
		lo = int64(le.Uint64(p[1:9]))
		hi = int64(le.Uint64(p[9:17]))
		flags = p[17]
		step = 1
	case 25:
		// [bucket:8][lo:8][hi:8][flags:1]
		bucket := int64(le.Uint64(p[0:8]))
		lo = int64(le.Uint64(p[8:16]))
		hi = int64(le.Uint64(p[16:24]))
		flags = p[24]
		if bucket < 0 || bucket >= 128 || lo > hi {
			out = add64(out, 0)
			out = add32(out, 1<<31)
			return out, nil
		}
		rem := echoBucket(lo)
		delta := (bucket - rem + 128) % 128
		if lo > math.MaxInt64-delta {
			out = add64(out, 0)
			out = add32(out, 1<<31)
			return out, nil
		}
		lo += delta
		if lo > hi {
			out = add64(out, 0)
			out = add32(out, 1<<31)
			return out, nil
		}
		hi = int64(uint64(lo) + ((uint64(hi)-uint64(lo))/128)*128)
		step = 128
	default:
		return nil, errBadRequest
	}
	if lo > hi {
		out = add64(out, 0)
		out = add32(out, 1<<31)
		return out, nil
	}
	reverse := (flags & scanFlagReverse) != 0
	omitPayload := (flags & scanFlagOmitPayload) != 0
	slot := s.allocCursorSlot()
	if slot < 0 {
		return nil, errBadRequest
	}
	cid := s.nextCursorID()
	c := cursorSlot{
		id:          cid,
		kind:        primary,
		omitPayload: omitPayload,
		isEcho:      true,
		echoReverse: reverse,
		echoStep:    step,
		active:      true,
	}
	if reverse {
		c.echoNext = hi
		c.echoEnd = lo
	} else {
		c.echoNext = lo
		c.echoEnd = hi
	}
	s.cursors[slot] = c
	s.cursorCount++

	cidPos := len(out)
	out = add64(out, int64(cid))
	out, terminal, err := s.pageSlot(out, slot)
	if err != nil {
		s.closeSlot(slot)
		return nil, err
	}
	if terminal {
		le.PutUint64(out[cidPos:cidPos+8], 0)
	}
	return out, nil
}

func (s *conn) dispatch(b []byte, out []byte) ([]byte, error) {
	if len(b) < 1 {
		return nil, errBadRequest
	}
	op := b[0]
	p := b[1:]
	switch op {
	case 'B':
		if s.active || s.cursorCount > 0 {
			return nil, errBadRequest
		}
		if len(p) == 5 && string(p) == "bench" {
			if err := s.beginBenchTxn(); err != nil {
				return nil, err
			}
			return out, nil
		}
		if len(p) == 4 && string(p) == "echo" {
			s.echo = true
			s.active = true
			return out, nil
		}
		return nil, errBadRequest

	case 'G', 'H':
		if s.active || (len(p) != 8 && len(p) != 9) {
			return nil, errBadRequest
		}
		id := int64(le.Uint64(p))
		omitPayload := len(p) == 9 && (p[8]&scanFlagOmitPayload) != 0
		if op == 'H' {
			return appendWireRow(out, id, echoBucket(id), echoPayload, omitPayload), nil
		}
		v, err := s.db.GetAppend(s.primaryKeySlice(id), s.tmp[:0])
		if errors.Is(err, td.ErrKeyNotFound) {
			return out, nil
		}
		if err != nil {
			return nil, err
		}
		s.tmp = v
		out, _, err = s.appendParsedRow(out, id, v, omitPayload)
		return out, err

	case 'P', 'p':
		if len(p) != 8 && len(p) != 9 {
			return nil, errBadRequest
		}
		if op == 'p' {
			if s.active || s.cursorCount > 0 {
				return nil, errBadRequest
			}
			if err := s.beginBenchTxn(); err != nil {
				return nil, err
			}
		} else if !s.active {
			return nil, errBadRequest
		}
		id := int64(le.Uint64(p))
		omitPayload := len(p) == 9 && (p[8]&scanFlagOmitPayload) != 0
		if s.echo {
			return appendWireRow(out, id, echoBucket(id), echoPayload, omitPayload), nil
		}
		v, err := s.tx.GetAppend(s.primaryKeySlice(id), s.tmp[:0])
		if errors.Is(err, td.ErrKeyNotFound) {
			return out, nil
		}
		if err != nil {
			return nil, err
		}
		s.tmp = v
		var bucket int64
		out, bucket, err = s.appendParsedRow(out, id, v, omitPayload)
		if err != nil {
			return nil, err
		}
		s.putReadMeta(id, bucket)
		return out, nil

	case 'M', 'm':
		if len(p) < 4 {
			return nil, errBadRequest
		}
		if s.coll != nil && s.coll.hasAnyStagedWrites() {
			return nil, errors.New("ERR_UNSUPPORTED: cannot modify multiple TreeDB stores in one transaction")
		}
		if op == 'm' {
			if s.active || s.cursorCount > 0 {
				return nil, errBadRequest
			}
			if err := s.beginBenchTxn(); err != nil {
				return nil, err
			}
		} else if !s.active || s.echo {
			return nil, errBadRequest
		}
		n := le.Uint32(p)
		p = p[4:]
		if n == 0 || n > 512 {
			return nil, errBadRequest
		}
		if n > 1 {
			s.tx.ReserveWrites(int(n) * 2)
		}
		reservedReads := false
		for i := uint32(0); i < n; i++ {
			if len(p) < 21 {
				return nil, errBadRequest
			}
			rawLen := le.Uint32(p[17:])
			m, id, bucket := p[0], int64(le.Uint64(p[1:])), int64(le.Uint64(p[9:]))
			if !reservedReads && m != 1 && n > 1 {
				s.tx.ReserveReadSet(int(n - i))
				reservedReads = true
			}
			p = p[21:]
			if uint64(rawLen) > uint64(len(p)) {
				return nil, errBadRequest
			}
			ln := int(rawLen)
			if err := s.mut(m, id, bucket, p[:ln]); err != nil {
				return nil, err
			}
			p = p[ln:]
		}
		if len(p) != 0 {
			return nil, errBadRequest
		}
		s.kvHasWrites = true
		return out, nil

	case 'D':
		if len(p) != 24 && len(p) != 25 {
			return nil, errBadRequest
		}
		var flags byte
		if len(p) == 25 {
			flags = p[24]
		}
		if (flags & scanFlagImplicitBegin) != 0 {
			if s.active || s.cursorCount > 0 {
				return nil, errBadRequest
			}
			if err := s.beginBenchTxn(); err != nil {
				return nil, err
			}
		} else if !s.active || s.echo {
			return nil, errBadRequest
		}
		bucket, lo, hi := int64(le.Uint64(p)), int64(le.Uint64(p[8:])), int64(le.Uint64(p[16:]))
		return s.openComposite(out, bucket, lo, hi, flags, false)

	case 'd':
		if s.active || len(p) != 25 {
			return nil, errBadRequest
		}
		bucket, lo, hi := int64(le.Uint64(p)), int64(le.Uint64(p[8:])), int64(le.Uint64(p[16:]))
		return s.openComposite(out, bucket, lo, hi, p[24], true)

	case 'S', 'R':
		if len(p) != 17 && len(p) != 18 {
			return nil, errBadRequest
		}
		var flags byte
		if len(p) == 18 {
			flags = p[17]
		}
		if (flags & scanFlagImplicitBegin) != 0 {
			if s.active || s.cursorCount > 0 {
				return nil, errBadRequest
			}
			if err := s.beginBenchTxn(); err != nil {
				return nil, err
			}
		} else if !s.active || s.echo {
			return nil, errBadRequest
		}
		kind := p[0]
		lo, hi := int64(le.Uint64(p[1:])), int64(le.Uint64(p[9:]))
		return s.openRange(out, kind, lo, hi, flags, false, op == 'R')

	case 'r':
		if s.active || len(p) != 18 {
			return nil, errBadRequest
		}
		kind := p[0]
		lo, hi := int64(le.Uint64(p[1:])), int64(le.Uint64(p[9:]))
		return s.openRange(out, kind, lo, hi, p[17], true, true)

	case 'h':
		if s.active {
			return nil, errBadRequest
		}
		return s.openEchoRange(out, p)

	case 'N':
		if len(p) != 8 {
			return nil, errBadRequest
		}
		slot := s.findCursor(le.Uint64(p))
		if slot < 0 || s.cursors[slot].aggMode {
			return nil, errUnknownCursor
		}
		out, _, err := s.pageSlot(out, slot)
		return out, err

	case 'U':
		if len(p) != 8 {
			return nil, errBadRequest
		}
		slot := s.findCursor(le.Uint64(p))
		if slot < 0 || !s.cursors[slot].aggMode {
			return nil, errUnknownCursor
		}
		return s.pageAggSlot(out, slot)

	case 'X':
		if len(p) != 8 {
			return nil, errBadRequest
		}
		if slot := s.findCursor(le.Uint64(p)); slot >= 0 {
			s.closeSlot(slot)
		}
		return out, nil

	case 'Q', 'q':
		return s.execAgg(out, p, op == 'q')

	case 'C', 'A':
		if !s.active || len(p) != 0 {
			return nil, errBadRequest
		}
		return out, s.finish(op == 'C')

	case collOpPrefix:
		return s.dispatchCollection(p, out)

	default:
		return nil, errBadRequest
	}
}

func (s *conn) pageSlot(out []byte, slot int) ([]byte, bool, error) {
	c := &s.cursors[slot]
	if !c.active {
		return nil, false, errUnknownCursor
	}
	at := len(out)
	out = add32(out, 0)
	n := 0

	maxRows := 128
	maxBytes := 256 << 10
	if c.pageNum == 0 {
		if c.omitPayload {
			maxRows = 512
		}
	} else {
		if c.omitPayload {
			maxRows = 4096
		} else {
			maxRows = 256
			maxBytes = 1 << 20
		}
	}

	if c.isEcho {
		done := false
		for n < maxRows && len(out)-frameHeaderLen < maxBytes {
			id := c.echoNext
			out = appendWireRow(out, id, echoBucket(id), echoPayload, c.omitPayload)
			n++
			if c.echoReverse {
				if uint64(id)-uint64(c.echoEnd) < uint64(c.echoStep) {
					done = true
					break
				}
				c.echoNext -= c.echoStep
			} else {
				if uint64(c.echoEnd)-uint64(id) < uint64(c.echoStep) {
					done = true
					break
				}
				c.echoNext += c.echoStep
			}
		}
		flags := uint32(n)
		if done {
			flags |= 1 << 31
			s.closeSlot(slot)
		} else {
			c.pageNum++
		}
		le.PutUint32(out[at:], flags)
		return out, done, nil
	}

	var src getter
	if c.snap != nil {
		src = c.snap
	} else {
		src = s.tx
	}

	for c.it.Valid() && n < maxRows && len(out)-frameHeaderLen < maxBytes {
		k := c.it.Key()
		if c.kind == primary && len(k) == 9 {
			id := decodeInt64(k[1:])
			v := c.it.Value()
			var err error
			out, _, err = s.appendParsedRow(out, id, v, c.omitPayload)
			if err != nil {
				return nil, false, err
			}
		} else if c.kind == secondary && len(k) == 17 {
			bucket := decodeInt64(k[1:9])
			id := decodeInt64(k[9:17])
			if c.omitPayload {
				// Key-only secondary covering scan: skip primary KV lookup completely!
				out = appendWireRow(out, id, bucket, nil, true)
			} else {
				v, err := src.GetAppend(s.primaryKeySlice(id), s.tmp[:0])
				if err != nil {
					return nil, false, err
				}
				s.tmp = v
				rowBucket, payload, err := parseRow(v)
				if err != nil {
					return nil, false, err
				}
				if rowBucket != bucket {
					return nil, false, errSecondaryMismatch
				}
				out = appendWireRow(out, id, bucket, payload, false)
				if c.snap == nil && s.readCacheLen < maxReadCache {
					s.putReadMeta(id, bucket)
				}
			}
		} else {
			return nil, false, errBadIndexedKey
		}
		n++
		c.it.Next()
	}
	if err := c.it.Error(); err != nil {
		return nil, false, err
	}
	flags := uint32(n)
	terminal := !c.it.Valid()
	if terminal {
		flags |= 1 << 31
		s.closeSlot(slot)
	} else {
		c.pageNum++
	}
	le.PutUint32(out[at:], flags)
	return out, terminal, nil
}

func (s *conn) isIdle() bool {
	if s.active || s.cursorCount > 0 {
		return false
	}
	if s.coll != nil && (s.coll.explicitTxn || len(s.coll.staged) > 0 || len(s.coll.cursors) > 0 || len(s.coll.pinnedReads) > 0) {
		return false
	}
	return true
}

func session(c net.Conn, db *td.DB, secret string) {
	sessionWithOwner(c, &fdwOwner{db: db}, secret)
}

func sessionWithOwner(c net.Conn, owner *fdwOwner, secret string) {
	db := owner.db
	defer c.Close()
	if t, ok := c.(*net.TCPConn); ok {
		if err := t.SetNoDelay(true); err != nil {
			return
		}
	}
	var localCounts [256]uint64
	defer func() {
		for i, n := range localCounts {
			if n > 0 {
				counts[i].Add(n)
			}
		}
	}()

	s := conn{
		owner: owner,
		db:    db,
		out:   make([]byte, frameHeaderLen, 4096),
		tmp:   make([]byte, 0, 512),
	}
	defer func() {
		_ = s.finish(false)
		if s.coll != nil {
			s.coll.abort()
		}
	}()

	br := bufio.NewReaderSize(c, 64<<10)
	var hdr [frameHeaderLen]byte
	var buf []byte
	var errPkt []byte
	var seq uint64
	hello := false
	var lastDeadline time.Time
	expectedHello := append([]byte("FDWTXN01"), secret...)

	for {
		now := time.Now()
		if s.coll != nil && s.coll.hasDocMat() && br.Buffered() == 0 {
			_ = c.SetReadDeadline(now.Add(docMatCacheTTL))
			if _, perr := br.Peek(1); perr != nil {
				if ne, ok := perr.(net.Error); ok && ne.Timeout() {
					s.coll.closeAllDocMats()
					lastDeadline = time.Time{}
					continue
				}
				return
			}
			lastDeadline = time.Time{}
		} else if hello && s.isIdle() && br.Buffered() == 0 {
			// Healthy idle PostgreSQL backends hold persistent IPC sockets between
			// transactions; do not drop them on an idle read timeout.
			_ = c.SetDeadline(time.Time{})
			if _, perr := br.Peek(1); perr != nil {
				return
			}
			now = time.Now()
			lastDeadline = time.Time{}
		}
		if lastDeadline.IsZero() || now.Sub(lastDeadline) > 5*time.Second {
			_ = c.SetDeadline(now.Add(rpcRequestDeadline))
			lastDeadline = now
		}
		if _, err := io.ReadFull(br, hdr[:]); err != nil {
			return
		}
		h, err := nw.DecodeHeader(hdr[:], nw.Limits{MaxFrameSize: maxFrame})
		if err != nil || h.Version.Major != 1 || h.Version.Minor != 1 || h.RequestID != seq+1 || h.StreamID != 1 {
			return
		}
		seq++
		n := int(h.BodyLen)
		if cap(buf) < n {
			buf = make([]byte, n)
		}
		buf = buf[:n]
		if n > 0 {
			if _, err = io.ReadFull(br, buf); err != nil {
				return
			}
		}

		if hello && len(buf) >= 2 && buf[0] == collOpPrefix && buf[1] == collSubRebuildVector {
			_ = c.SetDeadline(time.Now().Add(10 * time.Minute))
			lastDeadline = time.Time{}
		}
		if !hello {
			if h.Type != nw.FrameHello || subtle.ConstantTimeCompare(buf, expectedHello) != 1 {
				return
			}
			hello = true
			errPkt, err = nw.AppendHeader(errPkt[:0], nw.Header{Type: nw.FrameHelloOK, StreamID: 1, RequestID: seq, BodyLen: uint64(len(helloBanner))})
			if err != nil {
				return
			}
			errPkt = append(errPkt, helloBanner...)
			if _, err = c.Write(errPkt); err != nil {
				return
			}
			continue
		}

		if h.Type == nw.FramePing {
			errPkt, err = nw.AppendHeader(errPkt[:0], nw.Header{Type: nw.FramePong, StreamID: 1, RequestID: seq, BodyLen: uint64(len(buf))})
			if err != nil {
				return
			}
			errPkt = append(errPkt, buf...)
			if _, err = c.Write(errPkt); err != nil {
				return
			}
			continue
		}

		if h.Type != nw.FrameRequest {
			return
		}
		if n > 0 {
			localCounts[buf[0]]++
		}

		resp, derr := s.dispatch(buf, s.out[:frameHeaderLen])
		if derr != nil {
			_ = s.finish(false)
			if s.coll != nil {
				s.coll.abort()
			}
			msg := derr.Error()
			errPkt, err = nw.AppendHeader(errPkt[:0], nw.Header{Type: nw.FrameError, StreamID: 1, RequestID: seq, BodyLen: uint64(len(msg))})
			if err != nil {
				return
			}
			errPkt = append(errPkt, msg...)
			if _, err = c.Write(errPkt); err != nil {
				return
			}
			continue
		}

		if len(buf) > 0 && buf[0] == 'C' && faultFile != "" {
			if err := os.Remove(faultFile); err == nil {
				return
			}
		} // deterministic test: CommitSync succeeded, ACK not delivered

		bodyLen := uint64(len(resp) - frameHeaderLen)
		if _, err = nw.AppendHeader(resp[:0], nw.Header{Type: nw.FrameResponse, StreamID: 1, RequestID: seq, BodyLen: bodyLen}); err != nil {
			return
		}
		if _, err = c.Write(resp); err != nil {
			return
		}
		if cap(resp) > maxRetainOut {
			s.out = make([]byte, frameHeaderLen, 4096)
		} else {
			s.out = resp[:frameHeaderLen]
		}
		if cap(s.tmp) > maxRetainTmp {
			s.tmp = make([]byte, 0, 512)
		}
	}
}

func defaultOwnerOptions(dir string) td.Options {
	o := td.OptionsFor(td.ProfileCommandWALDurable, dir)
	o.MemtableMode = "cow_btree"
	o.COWMemtableLimits = td.StandaloneCOWMemtableLimits()
	// Outer leaves stay in the mmapped index.db pager (IndexOuterLeavesInValueLog=false),
	// so disable the leaf_vlog outer-leaf read cache rather than allocating unused slots.
	o.LeafPageReadCacheEntries = -1
	o.IndexOuterLeavesInValueLog = false
	o.ValueLog.PointerThreshold = defaultPointerThreshold
	o.ValueLog.Compression = td.ValueLogCompressionOff
	o.MemtableShards = defaultMemtableShards
	return o
}

func main() {
	mode := flag.String("network", "unix", "unix or private loopback tcp")
	address := flag.String("addr", "", "socket path / 127.0.0.1:0")
	dir := flag.String("dir", "", "disposable TreeDB")
	flag.StringVar(&faultFile, "drop-ack-file", "", "private test marker; consume after CommitSync but before response")
	flag.Parse()
	secret := os.Getenv("FDWIPC_SECRET")
	if len(secret) != 64 || *dir == "" || (*mode != "unix" && (*mode != "tcp" || !privateTCP(*address))) {
		panic("private address and 64 hex-character session token required")
	}
	owner, err := openFDWOwner(*dir)
	if err != nil {
		panic(err)
	}
	ln, err := net.Listen(*mode, *address)
	if err != nil {
		panic(err)
	}
	if *mode == "unix" {
		if err = os.Chmod(*address, 0600); err != nil {
			panic(err)
		}
	}
	fmt.Println(ln.Addr())
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var connsMu sync.Mutex
	activeConns := make(map[net.Conn]struct{})
	go func() {
		<-ctx.Done()
		_ = ln.Close()
		connsMu.Lock()
		for c := range activeConns {
			_ = c.Close()
		}
		connsMu.Unlock()
	}()
	var wg sync.WaitGroup
	slots := make(chan struct{}, 32)
	for {
		c, err := ln.Accept()
		if err != nil {
			break
		}
		select {
		case slots <- struct{}{}:
			connsMu.Lock()
			if ctx.Err() != nil {
				connsMu.Unlock()
				_ = c.Close()
				<-slots
				continue
			}
			activeConns[c] = struct{}{}
			connsMu.Unlock()
			wg.Add(1)
			go func(conn net.Conn) {
				defer wg.Done()
				defer func() {
					connsMu.Lock()
					delete(activeConns, conn)
					connsMu.Unlock()
					<-slots
				}()
				sessionWithOwner(conn, owner, secret)
			}(c)
		default:
			_ = c.Close()
		}
	}
	wg.Wait()
	err = owner.Close()
	fmt.Fprint(os.Stderr, "rpc_counts ")
	for i := range counts {
		if n := counts[i].Load(); n > 0 {
			fmt.Fprintf(os.Stderr, "%c:%d ", i, n)
		}
	}
	fmt.Fprintln(os.Stderr, "close:", err)
}
