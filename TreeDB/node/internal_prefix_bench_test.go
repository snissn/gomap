package node

import (
	"fmt"
	"testing"

	"github.com/snissn/gomap/TreeDB/page"
)

func BenchmarkInternalPrefixSearchAndChildRef(b *testing.B) {
	buf := make([]byte, page.PageSize)
	bld := NewBuilderWithOptions(buf, page.PageTypeInternal, BuilderOptions{
		InternalPrefixCompression: true,
		InternalBaseDelta:         true,
	})
	keys := make([][]byte, 96)
	for i := range keys {
		k := []byte(fmt.Sprintf("user-%08d@example.com", i*17))
		keys[i] = k
		ref := page.LeafLogChildRef(page.LogRecordRef{
			FileID:           uint32(10 + (i / 32)),
			Offset:           uint64(i * 4096),
			RecordLengthHint: 4096,
			SubIndex:         0,
		})
		if err := bld.AddInternalChildRef(k, ref); err != nil {
			b.Fatalf("AddInternalChildRef(%d): %v", i, err)
		}
	}
	n := bld.Finish()

	b.Run("search_internal", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			k := keys[(i*13)%len(keys)]
			_, _, err := n.SearchInternalChildRef(k)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("get_child_ref", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			idx := uint16((i * 13) % len(keys))
			_, err := n.GetInternalChildRef(idx)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
}
