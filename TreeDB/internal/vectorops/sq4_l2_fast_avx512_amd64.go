//go:build amd64 && !purego

package vectorops

import "golang.org/x/sys/cpu"

var sq4L2FastAMD64HasAVX512 = cpu.X86.HasAVX2 &&
	cpu.X86.HasFMA &&
	cpu.X86.HasAVX512F &&
	cpu.X86.HasAVX512BW &&
	cpu.X86.HasAVX512VL

//go:noescape
func l2SquaredSQ4AsymmetricFloat32FastAVX512(code *byte, query *float32, n int, minVal, scale float32) float64

//go:noescape
func l2SquaredSQ4AsymmetricFloat32Batch4FastAVX512(c0, c1, c2, c3 *byte, m0, m1, m2, m3, s0, s1, s2, s3 float32, query *float32, n int, out *float64)
