//go:build amd64 && !purego

package vectorops

import "golang.org/x/sys/cpu"

var sq4Int8AMD64HasAVX512VNNI = cpu.X86.HasAVX2 &&
	cpu.X86.HasAVX512F &&
	cpu.X86.HasAVX512BW &&
	cpu.X86.HasAVX512VL &&
	cpu.X86.HasAVX512VNNI

//go:noescape
func dotSQ4Int8QueryAVX512VNNI(packed *byte, q *int8, n int) int64

//go:noescape
func dotSQ4Int8QueryBatch4AVX512VNNI(p0, p1, p2, p3 *byte, q *int8, n int, out *int64)
