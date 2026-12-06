//go:build (!amd64 && !arm64) || purego

package vectorops

func dotSQ4Int8Query(packed []byte, q []int8, dims int) int64 {
	return dotSQ4Int8QueryScalar(packed, q, dims)
}

func dotSQ4Int8QueryBatch4(p0, p1, p2, p3 []byte, q []int8, dims int) [4]int64 {
	return dotSQ4Int8QueryBatch4Scalar(p0, p1, p2, p3, q, dims)
}
