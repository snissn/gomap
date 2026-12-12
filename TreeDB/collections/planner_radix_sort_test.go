package collections

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/rand"
	"slices"
	"sort"
	"testing"
)

func TestSortSecondaryByteKeysRadixEquivalence(t *testing.T) {
	rng := rand.New(rand.NewSource(7345))
	cases := []struct {
		name string
		gen  func() [][]byte
	}{
		{
			name: "empty_and_small",
			gen: func() [][]byte {
				return [][]byte{nil, {}, {0}, {0, 0}, {1}, {0, 1}, {255}, {1, 0}}
			},
		},
		{
			name: "shared_prefix_emails",
			gen: func() [][]byte {
				out := make([][]byte, 2000)
				for i := range out {
					out[i] = []byte(fmt.Sprintf("\x02user-%08d@example.com\x00doc-%08d", rng.Intn(1_000_000), i))
				}
				return out
			},
		},
		{
			name: "deep_identical_prefix_depth_guard",
			gen: func() [][]byte {
				prefix := bytes.Repeat([]byte{'a'}, 80)
				out := make([][]byte, 128)
				for i := range out {
					k := make([]byte, 88)
					copy(k, prefix)
					binary.BigEndian.PutUint64(k[80:], rng.Uint64())
					out[i] = k
				}
				return out
			},
		},
		{
			name: "variable_lengths_and_duplicates",
			gen: func() [][]byte {
				out := make([][]byte, 4096)
				for i := range out {
					n := rng.Intn(16)
					k := make([]byte, n)
					for j := range k {
						k[j] = byte(rng.Intn(8))
					}
					out[i] = k
				}
				return out
			},
		},
	}

	var scratch [][]byte
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			in := tc.gen()
			want := append([][]byte(nil), in...)
			slices.SortFunc(want, bytes.Compare)

			got := append([][]byte(nil), in...)
			scratch = sortSecondaryByteKeysRadix(got, scratch)
			if len(got) != len(want) {
				t.Fatalf("len mismatch: got=%d want=%d", len(got), len(want))
			}
			for i := range want {
				if !bytes.Equal(got[i], want[i]) {
					t.Fatalf("mismatch at %d: got=%x want=%x", i, got[i], want[i])
				}
			}
		})
	}
}

func TestTemplateV1ParallelIndexPlanningLargeBatch(t *testing.T) {
	mgr, cleanup := openTestCollectionManagerForTier1(t, false)
	defer cleanup()
	col := createTier2TestCollection(t, mgr, &CollectionMeta{
		Name: "tpl_parallel",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatTemplateV1,
		},
		Indexes: []IndexDefinition{
			{Name: "by_email", Field: "email", ValueType: IndexValueString, Unique: true},
			{Name: "by_score", Field: "score", ValueType: IndexValueInt64},
		},
	})
	const n = 2500 // > 2048 parallel threshold
	enc := &TemplateV1Encoder{}
	ids := make([][]byte, n)
	docs := make([][]byte, n)
	for i := 0; i < n; i++ {
		ids[i] = []byte(fmt.Sprintf("doc-%06d", i))
		raw := []byte(fmt.Sprintf(`{"email":"user-%06d@example.com","score":%d,"tag":"t-%d"}`, (i*7919)%n, (i*31)%10000, i%17))
		encoded, err := enc.EncodeDocumentJSON(raw)
		if err != nil {
			t.Fatalf("EncodeDocument(%d): %v", i, err)
		}
		docs[i] = encoded
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	count := 0
	if _, err := col.ScanIndexRange("by_email", IndexRangeOptions{
		Lower: IndexRangeBound{Value: "user-000042@example.com", Inclusive: true},
		Upper: IndexRangeBound{Value: "user-000042@example.com", Inclusive: true},
	}, func(id []byte) (bool, error) {
		count++
		return true, nil
	}); err != nil {
		t.Fatalf("ScanIndexRange(by_email): %v", err)
	}
	if count != 1 {
		t.Fatalf("expected 1 match for by_email, got %d", count)
	}
}

func BenchmarkSortSecondaryKeys16K(b *testing.B) {
	rng := rand.New(rand.NewSource(42))
	base := make([][]byte, 16000)
	for i := range base {
		base[i] = []byte(fmt.Sprintf("\x02user-%08d@example.com\x00doc-%08d", rng.Intn(10_000_000), i))
	}
	work := make([][]byte, len(base))

	b.Run("sort_slice", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			copy(work, base)
			sort.Slice(work, func(a, c int) bool {
				return bytes.Compare(work[a], work[c]) < 0
			})
		}
	})
	b.Run("radix_msd", func(b *testing.B) {
		var scratch [][]byte
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			copy(work, base)
			scratch = sortSecondaryByteKeysRadix(work, scratch)
		}
	})
}
