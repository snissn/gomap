//go:build treedb_rust_bench

package main

/*
#include <stdint.h>
*/
import "C"

import (
	"unsafe"

	"github.com/snissn/gomap/examples/treedb_interop/ops"
)

const (
	benchKeyBytes       = 8
	benchWideValueBytes = 4096
	benchMaxScanRows    = 64

	benchSet    = 0
	benchDelete = 1
)

type benchRegion struct{ start, end uintptr }

// Foreign callers retain ownership and provide memory for every declared
// length. Check nils, address wraparound and mutual non-overlap before
// creating any Go view. These checks cannot prove foreign pointer provenance.
func benchRegionFor(ptr *C.uint8_t, n int) (benchRegion, bool) {
	if ptr == nil || n <= 0 {
		return benchRegion{}, false
	}
	start := uintptr(unsafe.Pointer(ptr))
	end := start + uintptr(n)
	return benchRegion{start, end}, end > start
}

func (a benchRegion) overlaps(b benchRegion) bool {
	return a.start < b.end && b.start < a.end
}

// tdb_bench_mutate performs one DeleteSync for a one-row delete, or one
// WriteSync for the full ordered batch. The op vector is one byte per row:
// 0=put, 1=delete. Every row has an 8-byte key and a fixed value slot (ignored
// for deletes). All-delete calls may pass a nil value buffer. Pure puts stay
// on the stock tdb_io path in the Rust adapter.
//
//export tdb_bench_mutate
func tdb_bench_mutate(handle C.uint64_t, count, valueBytes C.uint32_t, flags, keys, values *C.uint8_t) (rc C.int32_t) {
	n, w := int(count), int(valueBytes)
	if (w != ops.ValueBytes && w != benchWideValueBytes) || !ops.ValidShape(n, benchKeyBytes, w) {
		return C.int32_t(ops.StatusInvalid)
	}
	tagRange, tagsOK := benchRegionFor(flags, n)
	keyRange, keysOK := benchRegionFor(keys, n*benchKeyBytes)
	if !tagsOK || !keysOK || tagRange.overlaps(keyRange) {
		return C.int32_t(ops.StatusInvalid)
	}
	tags := unsafe.Slice((*byte)(unsafe.Pointer(flags)), n)
	hasSet := false
	for _, tag := range tags {
		switch tag {
		case benchSet:
			hasSet = true
		case benchDelete:
		default:
			return C.int32_t(ops.StatusInvalid)
		}
	}
	var inputValues []byte
	if hasSet || values != nil {
		valRange, valsOK := benchRegionFor(values, n*w)
		if !valsOK || tagRange.overlaps(valRange) || keyRange.overlaps(valRange) {
			return C.int32_t(ops.StatusInvalid)
		}
		inputValues = unsafe.Slice((*byte)(unsafe.Pointer(values)), n*w)
	}
	lease, ok := ops.Acquire(uint64(handle))
	if !ok {
		return C.int32_t(ops.StatusInvalid)
	}
	defer lease.Release()
	db := lease.DB()
	inputKeys := unsafe.Slice((*byte)(unsafe.Pointer(keys)), n*benchKeyBytes)
	if n == 1 && tags[0] == benchDelete {
		if err := db.DeleteSync(inputKeys); err != nil {
			return C.int32_t(ops.StatusFailure)
		}
		return 0
	}
	batch := db.NewBatchWithSize(n)
	if batch == nil {
		return C.int32_t(ops.StatusFailure)
	}
	defer func() {
		if err := batch.Close(); err != nil && rc == 0 {
			rc = C.int32_t(ops.StatusFailure)
		}
	}()
	for i, tag := range tags {
		key := inputKeys[i*benchKeyBytes : (i+1)*benchKeyBytes]
		var err error
		if tag == benchDelete {
			err = batch.Delete(key)
		} else {
			err = batch.Set(key, inputValues[i*w:(i+1)*w])
		}
		if err != nil {
			return C.int32_t(ops.StatusFailure)
		}
	}
	if err := batch.WriteSync(); err != nil {
		return C.int32_t(ops.StatusFailure)
	}
	return 0
}

// tdb_bench_scan copies the benchmark's wide records, with an inclusive
// lower bound and at most 64 rows. The adapter uses stock tdb_scan8x128 for
// the narrow records. After a negative return, ignore all output bytes.
//
//export tdb_bench_scan
func tdb_bench_scan(handle C.uint64_t, start *C.uint8_t, maxRows C.uint32_t, keys, values *C.uint8_t) (rc C.int32_t) {
	n := int(maxRows)
	if n < 1 || n > benchMaxScanRows {
		return C.int32_t(ops.StatusInvalid)
	}
	startRange, startOK := benchRegionFor(start, benchKeyBytes)
	keyRange, keysOK := benchRegionFor(keys, n*benchKeyBytes)
	valRange, valsOK := benchRegionFor(values, n*benchWideValueBytes)
	if !startOK || !keysOK || !valsOK || startRange.overlaps(keyRange) || startRange.overlaps(valRange) || keyRange.overlaps(valRange) {
		return C.int32_t(ops.StatusInvalid)
	}
	lease, ok := ops.Acquire(uint64(handle))
	if !ok {
		return C.int32_t(ops.StatusInvalid)
	}
	defer lease.Release()
	startKey := unsafe.Slice((*byte)(unsafe.Pointer(start)), benchKeyBytes)
	iter, err := lease.DB().Iterator(startKey, nil)
	if err != nil {
		return C.int32_t(ops.StatusFailure)
	}
	defer func() {
		if err := iter.Close(); err != nil && rc >= 0 {
			rc = C.int32_t(ops.StatusFailure)
		}
	}()
	outKeys := unsafe.Slice((*byte)(unsafe.Pointer(keys)), n*benchKeyBytes)
	outValues := unsafe.Slice((*byte)(unsafe.Pointer(values)), n*benchWideValueBytes)
	row := 0
	for ; row < n && iter.Valid(); row++ {
		dstKey := outKeys[row*benchKeyBytes : (row+1)*benchKeyBytes : (row+1)*benchKeyBytes]
		// Read the key first: Value may reuse/invalidate iterator scratch.
		key := iter.KeyCopy(dstKey[:0])
		if len(key) != benchKeyBytes {
			return C.int32_t(ops.StatusWrongLength)
		}
		copy(dstKey, key)
		value := iter.Value()
		if len(value) != benchWideValueBytes {
			return C.int32_t(ops.StatusWrongLength)
		}
		copy(outValues[row*benchWideValueBytes:(row+1)*benchWideValueBytes], value)
		if row+1 < n {
			iter.Next()
		}
	}
	if iter.Error() != nil {
		return C.int32_t(ops.StatusFailure)
	}
	return C.int32_t(row)
}

//export tdb_bench_checkpoint
func tdb_bench_checkpoint(handle C.uint64_t) C.int32_t {
	lease, ok := ops.Acquire(uint64(handle))
	if !ok {
		return C.int32_t(ops.StatusInvalid)
	}
	defer lease.Release()
	if err := lease.DB().Checkpoint(); err != nil {
		return C.int32_t(ops.StatusFailure)
	}
	return 0
}
