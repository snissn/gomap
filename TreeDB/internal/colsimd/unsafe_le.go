//go:build (amd64 || arm64) && !purego && !noasm

package colsimd

import "unsafe"

func unsafePointerByte(b []byte) unsafe.Pointer {
	return unsafe.Pointer(&b[0])
}
