//go:build arm64 && !purego

package vectorops

import "testing"

func TestDotScalarU8CenteredIndexedARM64Int32Boundary2418(t *testing.T) {
	t.Parallel()

	const dims = dotScalarU8CenteredIndexedARM64Int32MaxDims
	queryCodes := make([]byte, dims)
	for i := range queryCodes {
		queryCodes[i] = 255
	}
	scratch := make([]ScalarU8CenteredCode, 0, dims)
	query, _, ok := PrepareScalarU8CenteredQuery(scratch, queryCodes, dims)
	if !ok {
		t.Fatalf("PrepareScalarU8CenteredQuery dims=%d failed", dims)
	}

	codes := make([]byte, 2*dims)
	for i := 0; i < dims; i++ {
		codes[i] = 255
		codes[dims+i] = 0
	}
	rowIDs := []uint32{0, 1}

	got := make([]int64, len(rowIDs))
	dotScalarU8CenteredIndexedARM64Int32(got, codes, query.values[:dims], rowIDs, dims, len(rowIDs), query.CenteredSum())
	want := []int64{int64(65025 * dims), -int64(65025 * dims)}
	assertInt64SliceExact(t, got, want)

	publicGot := make([]int64, len(rowIDs))
	status := DotScalarU8CenteredIndexed(publicGot, codes, query, rowIDs, dims)
	if status.Invalid || status.Rows != len(rowIDs) || !status.Optimized || status.Fallback {
		t.Fatalf("status=%+v want optimized public boundary rows", status)
	}
	assertInt64SliceExact(t, publicGot, want)
}

func TestDotScalarU8CenteredIndexedARM64SDOTParity(t *testing.T) {
	if !dotScalarU8CenteredIndexedARM64SDOTAvailable {
		t.Skip("ARM64 SDOT (ASIMDDP) unavailable")
	}
	for _, dims := range []int{16, 17, 31, 32, 33, 64, 100, 300, 384, 768, 1000, 1536} {
		if !DotScalarU8CenteredIndexedPreparedByteEligible(dims) {
			t.Fatalf("DotScalarU8CenteredIndexedPreparedByteEligible(%d)=false want true on ARM64 SDOT", dims)
		}
		for _, rows := range []int{1, 2, 3, 4, 5, 6, 7, 8, 17} {
			const baseRows = 53
			codes := scalarU8DotBatchTestCodes(baseRows, dims)
			query := scalarU8DotBatchTestQuery(t, dims, 71)
			queryHalf := scalarU8DotBatchQueryHalf(query)
			rowSums := scalarU8DotBatchRowSums(codes, dims)
			rowIDs := scalarU8DotBatchTestRowIDs(rows, baseRows)
			got := make([]int64, rows)
			want := make([]int64, rows)
			dotScalarU8CenteredIndexedARM64SDOT(got, codes, queryHalf, rowSums, rowIDs, dims, rows, query.CenteredSum())
			dotScalarU8CenteredIndexedScalar(want, codes, query, rowIDs, dims, rows)
			assertInt64SliceExact(t, got, want)
		}
	}
}

func TestScalarU8CenteredDotARM64Parity(t *testing.T) {
	for _, dims := range []int{16, 17, 31, 32, 33, 64, 100, 300, 384, 768, 1000, 1536} {
		row := scalarU8DotBatchTestCodes(1, dims)
		query := scalarU8DotBatchTestQuery(t, dims, 89)
		got := scalarU8CenteredDotARM64Int32(row, query.values, query.CenteredSum())
		want := scalarU8CenteredDotScalar(query, row)
		if got != want {
			t.Fatalf("scalarU8CenteredDotARM64Int32 dims=%d got=%d want=%d", dims, got, want)
		}
	}
}
