package main

/*
#include <stdint.h>
*/
import "C"
import (
	"github.com/snissn/gomap/examples/treedb_interop/ops"
	"unsafe"
)

func main() {}

//export tdb_open
func tdb_open(path *C.char, pathLen C.uint32_t) C.uint64_t {
	if path == nil || pathLen == 0 || pathLen > 4096 {
		return 0
	}
	db, err := ops.Open(C.GoStringN(path, C.int(pathLen)))
	if err != nil {
		return 0
	}
	handle := ops.Register(db)
	if handle == 0 {
		_ = db.Close()
		return 0
	}
	return C.uint64_t(handle)
}

//export tdb_close
func tdb_close(handle C.uint64_t) C.int32_t { return C.int32_t(ops.Close(uint64(handle))) }

//export tdb_verify
func tdb_verify(handle C.uint64_t) C.int32_t {
	lease, ok := ops.Acquire(uint64(handle))
	if !ok {
		return C.int32_t(ops.StatusInvalid)
	}
	rc := ops.Verify(lease.DB())
	lease.Release()
	return C.int32_t(rc)
}

//export tdb_io
func tdb_io(handle C.uint64_t, op, batchSize, keyBytes, valueBytes C.uint32_t, keys, values *C.uint8_t) C.int32_t {
	if !ops.ValidShape(int(batchSize), int(keyBytes), int(valueBytes)) || keys == nil || (valueBytes > 0 && values == nil) {
		return C.int32_t(ops.StatusInvalid)
	}
	keyTotalBytes := uintptr(batchSize) * uintptr(keyBytes)
	valTotalBytes := uintptr(batchSize) * uintptr(valueBytes)
	keyPtr := uintptr(unsafe.Pointer(keys))
	keyEnd := keyPtr + keyTotalBytes
	if keyEnd < keyPtr {
		return C.int32_t(ops.StatusInvalid)
	}
	if valueBytes > 0 {
		valPtr := uintptr(unsafe.Pointer(values))
		valEnd := valPtr + valTotalBytes
		if valEnd < valPtr || (keyPtr < valEnd && valPtr < keyEnd) {
			return C.int32_t(ops.StatusInvalid)
		}
	}
	lease, ok := ops.Acquire(uint64(handle))
	if !ok {
		return C.int32_t(ops.StatusInvalid)
	}
	keySlice := unsafe.Slice((*byte)(unsafe.Pointer(keys)), int(keyTotalBytes))
	valSlice := unsafe.Slice((*byte)(unsafe.Pointer(values)), int(valTotalBytes))
	rc := ops.IO(lease.DB(), int(op), int(batchSize), int(keyBytes), int(valueBytes), keySlice, valSlice)
	lease.Release()
	return C.int32_t(rc)
}

// tdb_scan8x128 copies a bounded sorted range into caller-owned buffers.
// The start key is inclusive; the public iterator view and its bytes never escape Go.
// This fixed-size fixture deliberately rejects other key/value byte sizes.
//
//export tdb_scan8x128
func tdb_scan8x128(handle C.uint64_t, startKey *C.uint8_t, maxRows C.uint32_t, keys, values *C.uint8_t) C.int32_t {
	if startKey == nil || maxRows == 0 || maxRows > 1024 || keys == nil || values == nil {
		return C.int32_t(ops.StatusInvalid)
	}
	startPtr := uintptr(unsafe.Pointer(startKey))
	startEnd := startPtr + ops.KeyBytes
	keyTotalBytes := uintptr(maxRows) * ops.KeyBytes
	keyPtr := uintptr(unsafe.Pointer(keys))
	keyEnd := keyPtr + keyTotalBytes
	valTotalBytes := uintptr(maxRows) * ops.ValueBytes
	valPtr := uintptr(unsafe.Pointer(values))
	valEnd := valPtr + valTotalBytes
	if startEnd < startPtr || keyEnd < keyPtr || valEnd < valPtr ||
		(startPtr < keyEnd && keyPtr < startEnd) ||
		(startPtr < valEnd && valPtr < startEnd) ||
		(keyPtr < valEnd && valPtr < keyEnd) {
		return C.int32_t(ops.StatusInvalid)
	}
	lease, ok := ops.Acquire(uint64(handle))
	if !ok {
		return C.int32_t(ops.StatusInvalid)
	}
	defer lease.Release()
	it, err := lease.DB().Iterator(unsafe.Slice((*byte)(unsafe.Pointer(startKey)), ops.KeyBytes), nil)
	if err != nil {
		return C.int32_t(ops.StatusFailure)
	}
	defer it.Close()
	keySlice := unsafe.Slice((*byte)(unsafe.Pointer(keys)), int(keyTotalBytes))
	valSlice := unsafe.Slice((*byte)(unsafe.Pointer(values)), int(valTotalBytes))
	row := 0
	for ; row < int(maxRows) && it.Valid(); it.Next() {
		if len(it.Key()) != ops.KeyBytes || len(it.Value()) != ops.ValueBytes {
			return C.int32_t(ops.StatusWrongLength)
		}
		copy(keySlice[ops.KeyBytes*row:], it.Key())
		copy(valSlice[ops.ValueBytes*row:], it.Value())
		row++
	}
	if it.Error() != nil {
		return C.int32_t(ops.StatusFailure)
	}
	return C.int32_t(row)
}

//export tdb_go_heap_stats
func tdb_go_heap_stats(allocatedBytes, allocatedObjects *C.uint64_t) {
	if allocatedBytes == nil || allocatedObjects == nil {
		return
	}
	bytesTotal, objectsTotal := ops.HeapTotals()
	*allocatedBytes, *allocatedObjects = C.uint64_t(bytesTotal), C.uint64_t(objectsTotal)
}
