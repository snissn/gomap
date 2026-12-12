package collections

import (
	"fmt"
	"testing"
)

func TestParallelSecondaryRunsMultiIndexLargeBatch(t *testing.T) {
	for _, format := range []DocumentFormat{DocumentFormatJSON, DocumentFormatTemplateV1} {
		t.Run(string(format), func(t *testing.T) {
			mgr, cleanup := openTestCollectionManagerForTier1(t, false)
			defer cleanup()
			col := createTier2TestCollection(t, mgr, &CollectionMeta{
				Name: "par_sec_" + string(format),
				Options: CollectionOptions{
					DocumentFormat: format,
				},
				Indexes: []IndexDefinition{
					{Name: "by_email", Field: "email", ValueType: IndexValueString, Unique: true},
					{Name: "by_dept", Field: "dept", ValueType: IndexValueString},
					{Name: "by_score", Field: "score", ValueType: IndexValueInt64},
				},
			})
			const n = 2500
			enc := &TemplateV1Encoder{}
			ids := make([][]byte, n)
			docs := make([][]byte, n)
			for i := 0; i < n; i++ {
				ids[i] = []byte(fmt.Sprintf("doc-%06d", i))
				raw := []byte(fmt.Sprintf(`{"email":"u-%06d@ex.com","dept":"d-%02d","score":%d}`, (i*7919)%n, i%12, (i*31)%5000))
				if format == DocumentFormatTemplateV1 {
					encoded, err := enc.EncodeDocumentJSON(raw)
					if err != nil {
						t.Fatalf("EncodeDocumentJSON(%d): %v", i, err)
					}
					docs[i] = encoded
				} else {
					docs[i] = raw
				}
			}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				t.Fatalf("InsertBatch: %v", err)
			}
			for _, tc := range []struct {
				idx   string
				val   any
				minCt int
			}{
				{"by_email", "u-000123@ex.com", 1},
				{"by_dept", "d-05", 200},
			} {
				count := 0
				if _, err := col.ScanIndexRange(tc.idx, IndexRangeOptions{
					Lower: IndexRangeBound{Value: tc.val, Inclusive: true},
					Upper: IndexRangeBound{Value: tc.val, Inclusive: true},
				}, func(_ []byte) (bool, error) {
					count++
					return true, nil
				}); err != nil {
					t.Fatalf("ScanIndexRange(%s): %v", tc.idx, err)
				}
				if count < tc.minCt {
					t.Fatalf("index %s count=%d want>=%d", tc.idx, count, tc.minCt)
				}
			}
		})
	}
}
