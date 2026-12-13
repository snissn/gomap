package db

import (
	"context"

	"github.com/snissn/gomap/TreeDB/page"
)

// CountRangeWithFixedScratch counts physical leaf entries in [start, end) on
// this captured root using O(1) interior leaf-page bulk counting and
// caller-admitted fixed scratch. Returns supported=false when the root uses a
// representation that cannot be counted directly (such as a PRIMARY directory).
func (r *SnapshotRootReader) CountRangeWithFixedScratch(
	ctx context.Context,
	start, end []byte,
	limit, maxScan int64,
	keyScratch, leafScratch []byte,
	readLeaf func(page.LeafLogPtr, []byte) ([]byte, error),
) (int64, bool, error) {
	readStripe, err := r.beginRead()
	if err != nil {
		return 0, false, err
	}
	defer r.owner.endRead(readStripe)
	return r.tree.CountRangeWithFixedScratch(ctx, start, end, limit, maxScan, keyScratch, leafScratch, readLeaf)
}
