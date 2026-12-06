//go:build arm64 && !purego && !noasm

package typedcolumn

//go:noescape
func prefixSumInt64Order1NEON(data *int64, n int)

//go:noescape
func prefixSumInt64Order2NEON(data *int64, n int)

//go:noescape
func diffInt64Order1NEON(dst, src *int64, n int)

//go:noescape
func diffInt64Order2NEON(dst, src *int64, n int)

func prefixSumInt64Order1(dst []int64) {
	if len(dst) < 4 {
		prefixSumInt64Order1Generic(dst)
		return
	}
	prefixSumInt64Order1NEON(&dst[0], len(dst))
}

func prefixSumInt64Order2(dst []int64) {
	if len(dst) < 5 {
		prefixSumInt64Order2Generic(dst)
		return
	}
	prefixSumInt64Order2NEON(&dst[0], len(dst))
}

func diffInt64Order1(dst, src []int64) {
	n := len(src)
	if n < 5 {
		diffInt64Order1Generic(dst, src)
		return
	}
	_ = dst[n-1]
	diffInt64Order1NEON(&dst[0], &src[0], n)
}

func diffInt64Order2(dst, src []int64) {
	n := len(src)
	if n < 6 {
		diffInt64Order2Generic(dst, src)
		return
	}
	_ = dst[n-1]
	diffInt64Order2NEON(&dst[0], &src[0], n)
}
