package vectorops

import (
	"testing"
	"unsafe"
)

func TestPrefetchNoPanicAndZeroAlloc(t *testing.T) {
	// Nil / empty / negative inputs must be safe no-ops.
	PrefetchT0(nil)
	PrefetchRangeT0(nil, 0)
	PrefetchRangeT0(nil, 128)
	PrefetchBytes(nil)
	PrefetchBytes([]byte{})
	PrefetchUint32Slice(nil)
	PrefetchUint32Slice([]uint32{})

	buf := make([]byte, 512)
	for i := range buf {
		buf[i] = byte(i)
	}
	PrefetchT0(unsafe.Pointer(&buf[0]))
	PrefetchRangeT0(unsafe.Pointer(&buf[0]), -64)
	PrefetchRangeT0(unsafe.Pointer(&buf[0]), 0)
	PrefetchRangeT0(unsafe.Pointer(&buf[0]), 1)
	PrefetchRangeT0(unsafe.Pointer(&buf[0]), 64)
	PrefetchRangeT0(unsafe.Pointer(&buf[0]), len(buf))
	PrefetchBytes(buf)

	u32 := make([]uint32, 64)
	for i := range u32 {
		u32[i] = uint32(i)
	}
	PrefetchUint32Slice(u32)

	// Verify zero allocations for all helpers.
	allocs := testing.AllocsPerRun(100, func() {
		PrefetchT0(unsafe.Pointer(&buf[0]))
		PrefetchRangeT0(unsafe.Pointer(&buf[0]), len(buf))
		PrefetchBytes(buf)
		PrefetchUint32Slice(u32)
	})
	if allocs != 0 {
		t.Fatalf("expected 0 allocs/run, got %v", allocs)
	}
}
