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
func tdb_open(p *C.char, n C.uint32_t) C.uint64_t {
	if p == nil || n == 0 || n > 4096 {
		return 0
	}
	d, e := ops.Open(C.GoStringN(p, C.int(n)))
	if e != nil {
		return 0
	}
	h := ops.Register(d)
	if h == 0 {
		_ = d.Close()
		return 0
	}
	return C.uint64_t(h)
}

//export tdb_close
func tdb_close(h C.uint64_t) C.int32_t { return C.int32_t(ops.Close(uint64(h))) }

//export tdb_verify
func tdb_verify(h C.uint64_t) C.int32_t {
	l, ok := ops.Acquire(uint64(h))
	if !ok {
		return C.int32_t(ops.Invalid)
	}
	rc := ops.Verify(l.DB())
	l.Release()
	return C.int32_t(rc)
}

//export tdb_io
func tdb_io(h C.uint64_t, op, n, kw, vw C.uint32_t, k, v *C.uint8_t) C.int32_t {
	if !ops.ValidShape(int(n), int(kw), int(vw)) || k == nil || (vw > 0 && v == nil) {
		return C.int32_t(ops.Invalid)
	}
	kLen := uintptr(n) * uintptr(kw)
	vLen := uintptr(n) * uintptr(vw)
	kPtr := uintptr(unsafe.Pointer(k))
	kEnd := kPtr + kLen
	if kEnd < kPtr {
		return C.int32_t(ops.Invalid)
	}
	if vw > 0 {
		vPtr := uintptr(unsafe.Pointer(v))
		vEnd := vPtr + vLen
		if vEnd < vPtr || (kPtr < vEnd && vPtr < kEnd) {
			return C.int32_t(ops.Invalid)
		}
	}
	l, ok := ops.Acquire(uint64(h))
	if !ok {
		return C.int32_t(ops.Invalid)
	}
	ks := unsafe.Slice((*byte)(unsafe.Pointer(k)), int(kLen))
	vs := unsafe.Slice((*byte)(unsafe.Pointer(v)), int(vLen))
	rc := ops.IO(l.DB(), int(op), int(n), int(kw), int(vw), ks, vs)
	l.Release()
	return C.int32_t(rc)
}

// tdb_scan8x128 copies a bounded sorted range into caller-owned buffers.
// The start is inclusive; the public iterator view and its bytes never escape Go.
// This fixed-shape fixture deliberately rejects other key/value widths.
//
//export tdb_scan8x128
func tdb_scan8x128(h C.uint64_t, start *C.uint8_t, max C.uint32_t, keys, values *C.uint8_t) C.int32_t {
	if start == nil || max == 0 || max > 1024 || keys == nil || values == nil {
		return C.int32_t(ops.Invalid)
	}
	sPtr := uintptr(unsafe.Pointer(start))
	sEnd := sPtr + 8
	kLen := uintptr(max) * 8
	kPtr := uintptr(unsafe.Pointer(keys))
	kEnd := kPtr + kLen
	vLen := uintptr(max) * 128
	vPtr := uintptr(unsafe.Pointer(values))
	vEnd := vPtr + vLen
	if sEnd < sPtr || kEnd < kPtr || vEnd < vPtr ||
		(sPtr < kEnd && kPtr < sEnd) ||
		(sPtr < vEnd && vPtr < sEnd) ||
		(kPtr < vEnd && vPtr < kEnd) {
		return C.int32_t(ops.Invalid)
	}
	l, ok := ops.Acquire(uint64(h))
	if !ok {
		return C.int32_t(ops.Invalid)
	}
	defer l.Release()
	it, e := l.DB().Iterator(unsafe.Slice((*byte)(unsafe.Pointer(start)), 8), nil)
	if e != nil {
		return C.int32_t(ops.Failure)
	}
	defer it.Close()
	k := unsafe.Slice((*byte)(unsafe.Pointer(keys)), int(kLen))
	v := unsafe.Slice((*byte)(unsafe.Pointer(values)), int(vLen))
	i := 0
	for ; i < int(max) && it.Valid(); it.Next() {
		if len(it.Key()) != 8 || len(it.Value()) != 128 {
			return C.int32_t(ops.WrongLength)
		}
		copy(k[8*i:], it.Key())
		copy(v[128*i:], it.Value())
		i++
	}
	if it.Error() != nil {
		return C.int32_t(ops.Failure)
	}
	return C.int32_t(i)
}

//export tdb_go_heap_stats
func tdb_go_heap_stats(bytes, objects *C.uint64_t) {
	if bytes == nil || objects == nil {
		return
	}
	b, o := ops.HeapTotals()
	*bytes, *objects = C.uint64_t(b), C.uint64_t(o)
}
