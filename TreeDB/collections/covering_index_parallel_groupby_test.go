package collections

import (
	"context"
	"fmt"
	"math"
	"runtime"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
)

func TestCoveringIndexParallelInt64GroupByBoundaries(t *testing.T) {
	cases := []struct {
		name   string
		values []int64
	}{
		{
			name:   "span_equals_workers",
			values: []int64{0, 1, 2, 3, 4, 0, 2, 4, 4},
		},
		{
			name:   "extreme_int64_min_max",
			values: []int64{math.MinInt64, math.MinInt64, -1, 0, 1, math.MaxInt64, math.MaxInt64, math.MaxInt64},
		},
		{
			name: "fifty_buckets_500_rows",
			values: func() []int64 {
				out := make([]int64, 500)
				for i := range out {
					out[i] = int64(i % 50)
				}
				return out
			}(),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rawDB, err := backenddb.Open(backenddb.Options{
				Dir:        t.TempDir(),
				Durability: backenddb.DurabilityWALOffRelaxed,
			})
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			defer rawDB.Close()

			mgr := NewCollectionManager(rawDB)
			defer mgr.Close()

			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name: "par_gb_i64",
				Indexes: []IndexDefinition{
					{Name: "idx_bucket", Field: "bucket", ValueType: IndexValueInt64},
				},
			}); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("par_gb_i64")
			if err != nil {
				t.Fatalf("Collection: %v", err)
			}

			expected := make(map[int64]int64)
			for i, v := range tc.values {
				id := []byte(fmt.Sprintf("k%06d", i))
				doc := []byte(fmt.Sprintf(`{"bucket":%d}`, v))
				if _, err := col.Insert(id, doc); err != nil {
					t.Fatalf("Put %d: %v", i, err)
				}
				expected[v]++
			}
			if err := rawDB.Checkpoint(); err != nil {
				t.Fatalf("Checkpoint: %v", err)
			}

			prev := runtime.GOMAXPROCS(4)
			defer runtime.GOMAXPROCS(prev)

			res, err := col.RunCoveringIndexQuery(context.Background(), CoveringIndexQueryRequest{
				IndexName:         "idx_bucket",
				Kind:              CoveringIndexQueryGroupBy,
				GroupByComponents: 1,
			})
			if err != nil {
				t.Fatalf("RunCoveringIndexQuery: %v", err)
			}
			if len(res.Groups) != len(expected) {
				t.Fatalf("groups=%d want=%d (%+v)", len(res.Groups), len(expected), res.Groups)
			}
			var prevKey int64
			for i, g := range res.Groups {
				if len(g.Keys) != 1 || g.Keys[0].Kind != ProjectedScalarInt64 {
					t.Fatalf("group %d unexpected key: %+v", i, g.Keys)
				}
				k := g.Keys[0].Int64
				if i > 0 && k <= prevKey {
					t.Fatalf("groups not strictly ascending: prev=%d cur=%d", prevKey, k)
				}
				prevKey = k
				if g.Count != expected[k] {
					t.Fatalf("group key=%d count=%d want=%d", k, g.Count, expected[k])
				}
			}
			if res.Diagnostics.IndexEntriesScanned != int64(len(tc.values)) {
				t.Fatalf("scanned=%d want=%d", res.Diagnostics.IndexEntriesScanned, len(tc.values))
			}
		})
	}
}
