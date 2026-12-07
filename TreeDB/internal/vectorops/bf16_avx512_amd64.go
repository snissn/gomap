//go:build amd64 && !purego

package vectorops

import "golang.org/x/sys/cpu"

var bf16AMD64HasAVX512 = cpu.X86.HasAVX2 &&
	cpu.X86.HasFMA &&
	cpu.X86.HasAVX512F &&
	cpu.X86.HasAVX512BW &&
	cpu.X86.HasAVX512VL

//go:noescape
func dotBFloat16Float32FastAVX512(a *uint16, b *float32, n int) float32

//go:noescape
func l2SquaredBFloat16Float32FastAVX512(a *uint16, b *float32, n int) float32

//go:noescape
func dotBFloat16Float32Batch4FastAVX512(a0, a1, a2, a3 *uint16, b *float32, n int, out *float32)

//go:noescape
func l2SquaredBFloat16Float32Batch4FastAVX512(a0, a1, a2, a3 *uint16, b *float32, n int, out *float32)
