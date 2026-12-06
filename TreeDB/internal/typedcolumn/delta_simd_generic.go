//go:build (!amd64 && !arm64) || purego || noasm

package typedcolumn

func prefixSumInt64Order1(dst []int64) {
	prefixSumInt64Order1Generic(dst)
}

func prefixSumInt64Order2(dst []int64) {
	prefixSumInt64Order2Generic(dst)
}

func diffInt64Order1(dst, src []int64) {
	diffInt64Order1Generic(dst, src)
}

func diffInt64Order2(dst, src []int64) {
	diffInt64Order2Generic(dst, src)
}
