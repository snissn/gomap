package tree

import (
	"testing"

	"github.com/snissn/gomap/TreeDB/page"
)

func TestSameChildRefGroupedLeafLogSubIndex(t *testing.T) {
	base := page.LeafLogChildRef(page.LogRecordRef{
		FileID:           7,
		Offset:           4096,
		RecordLengthHint: 1024,
		SubIndex:         0,
	})
	same := page.LeafLogChildRef(page.LogRecordRef{
		FileID:           7,
		Offset:           4096,
		RecordLengthHint: 2048,
		SubIndex:         0,
	})
	diffSubIndex := page.LeafLogChildRef(page.LogRecordRef{
		FileID:           7,
		Offset:           4096,
		RecordLengthHint: 1024,
		SubIndex:         1,
	})
	if !sameChildRef(base, same) {
		t.Fatalf("expected identical (FileID, Offset, SubIndex) leaf-log refs to match")
	}
	if sameChildRef(base, diffSubIndex) {
		t.Fatalf("expected distinct grouped leaf-log SubIndex refs not to match")
	}
	if sameChildRef(base, page.PageChildRef(4096)) {
		t.Fatalf("expected distinct ChildRefKind not to match")
	}
}
