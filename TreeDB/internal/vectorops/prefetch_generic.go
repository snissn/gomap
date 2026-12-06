//go:build purego || (!amd64 && !arm64)

package vectorops

import "unsafe"

// PrefetchT0 is a no-op on platforms without assembly prefetch support or under -tags purego.
func PrefetchT0(ptr unsafe.Pointer) {}

// PrefetchRangeT0 is a no-op on platforms without assembly prefetch support or under -tags purego.
func PrefetchRangeT0(ptr unsafe.Pointer, n int) {}

// PrefetchBytes is a no-op on platforms without assembly prefetch support or under -tags purego.
func PrefetchBytes(b []byte) {}

// PrefetchUint32Slice is a no-op on platforms without assembly prefetch support or under -tags purego.
func PrefetchUint32Slice(s []uint32) {}
