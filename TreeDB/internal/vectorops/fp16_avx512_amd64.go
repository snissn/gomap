//go:build amd64 && !purego

package vectorops

import "golang.org/x/sys/cpu"

var fp16AMD64HasAVX512 = fp16AMD64HasF16CAVX2FMA &&
	cpu.X86.HasAVX512F &&
	cpu.X86.HasAVX512VL

//go:noescape
func dotFloat16Float32FastAVX512(a *uint16, b *float32, n int) float32

//go:noescape
func l2SquaredFloat16Float32FastAVX512(a *uint16, b *float32, n int) float32

//go:noescape
func dotFloat16Float32Batch4FastAVX512(a0, a1, a2, a3 *uint16, b *float32, n int, out *float32)

//go:noescape
func l2SquaredFloat16Float32Batch4FastAVX512(a0, a1, a2, a3 *uint16, b *float32, n int, out *float32)
