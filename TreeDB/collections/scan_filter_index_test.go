package collections

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

type scanFilterTestBackend struct {
	name string
	open func(tb testing.TB, meta CollectionMeta) (*Collection, func())
}

func scanFilterTestBackends() []scanFilterTestBackend {
	return []scanFilterTestBackend{
		{
			name: "collection_manager",
			open: func(tb testing.TB, meta CollectionMeta) (*Collection, func()) {
				tb.Helper()
				mgr, cleanup := openTestCollectionManagerForTier1(tb, false)
				col := createTier2TestCollection(tb, mgr, &meta)
				if col.nativeJSON != nil {
					cleanup()
					tb.Fatalf("expected classic CollectionManager path (nativeJSON == nil)")
				}
				return col, func() {
					cleanup()
				}
			},
		},
		{
			name: "native_json_manager",
			open: func(tb testing.TB, meta CollectionMeta) (*Collection, func()) {
				tb.Helper()
				mgr, cleanup := openTestCollectionManagerForTier1(tb, true)
				col := createTier2TestCollection(tb, mgr, &meta)
				if col.nativeJSON == nil {
					cleanup()
					tb.Fatalf("expected NativeJSONManager path (nativeJSON != nil)")
				}
				return col, cleanup
			},
		},
	}
}

func seedScanFilterIndexDocs(tb testing.TB, col *Collection, format DocumentFormat, total int, flushAt int) {
	tb.Helper()
	ids := make([][]byte, 0, total)
	docs := make([][]byte, 0, total)
	for i := 0; i < total; i++ {
		id := fmt.Sprintf("u%04d", i)
		email := fmt.Sprintf("user%011d@example.com", i)
		label := fmt.Sprintf("Item-%04d", i)
		if i == 17 || i == 250 || i == 495 {
			label = fmt.Sprintf("Alpha-%04d", i)
		}
		age := 20 + (i % 100)
		status := "active"
		if i%2 == 1 {
			status = "archived"
		}
		role := "member"
		if i%5 == 0 {
			role = "banned"
		}
		deletedPart := ""
		if i%3 == 0 {
			deletedPart = `,"deleted":true`
		}
		raw := fmt.Sprintf(
			`{"_id":%q,"email":%q,"label":%q,"age":%d,"status":%q,"role":%q%s}`,
			id, email, label, age, status, role, deletedPart,
		)
		ids = append(ids, []byte(id))
		docs = append(docs, encodeTestDocForFormat(tb, format, raw))
	}

	insertSlice := func(start, end int) {
		if start >= end {
			return
		}
		if col.nativeJSON != nil {
			if err := col.nativeJSON.InsertBatch(col.name, ids[start:end], docs[start:end]); err != nil {
				tb.Fatalf("native.InsertBatch(%d:%d): %v", start, end, err)
			}
			return
		}
		if _, err := col.InsertBatch(ids[start:end], docs[start:end]); err != nil {
			tb.Fatalf("InsertBatch(%d:%d): %v", start, end, err)
		}
	}

	if flushAt > 0 && flushAt < total {
		insertSlice(0, flushAt)
		if col.nativeJSON != nil {
			if err := col.nativeJSON.db.Checkpoint(); err != nil {
				tb.Fatalf("native Checkpoint: %v", err)
			}
		} else if col.db != nil {
			if err := col.db.Checkpoint(); err != nil {
				tb.Fatalf("db Checkpoint: %v", err)
			}
		}
		// Leave the remaining documents buffered/unflushed to exercise merged scans.
		insertSlice(flushAt, total)
	} else {
		insertSlice(0, total)
	}
}

func scanFilterIndexMeta(format DocumentFormat, withIndexes bool) CollectionMeta {
	meta := CollectionMeta{
		Name: "users",
		Options: CollectionOptions{
			DocumentFormat: format,
		},
	}
	if withIndexes {
		meta.Indexes = []IndexDefinition{
			{Name: "idx_email", Field: "email", ValueType: IndexValueString},
			{Name: "idx_label", Field: "label", ValueType: IndexValueString},
			{Name: "idx_age", Field: "age", ValueType: IndexValueBSONOrderedV2},
		}
	}
	return meta
}

func TestScanDocumentsByFilterIndexedAnchoredRegexAndOrUnion(t *testing.T) {
	ctx := context.Background()
	formats := []DocumentFormat{DocumentFormatBSON, DocumentFormatJSON, DocumentFormatTemplateV1}
	const totalDocs = 500
	const flushAt = 420

	for _, backend := range scanFilterTestBackends() {
		for _, format := range formats {
			t.Run(backend.name+"/"+string(format), func(t *testing.T) {
				col, cleanup := backend.open(t, scanFilterIndexMeta(format, true))
				defer cleanup()
				seedScanFilterIndexDocs(t, col, format, totalDocs, flushAt)

				// 1. Anchored $regex prefix (^user00000000001) over 500 docs with tight MaxScanDocuments: 15.
				// Matches u0001 and u0010..u0019 (11 docs) — impossible under scanCap=15 without index pushdown.
				t.Run("anchored_regex_user_prefix", func(t *testing.T) {
					filter := DocumentFilter{
						Predicates: []FieldPredicate{
							{Field: "email", Op: FilterOpRegex, Value: FieldString("^user00000000001")},
						},
						MaxScanDocuments: 15,
					}
					recs, truncated, err := col.ScanDocumentsByFilter(ctx, filter, 0, 15)
					if err != nil {
						t.Fatalf("ScanDocumentsByFilter: %v", err)
					}
					if truncated {
						t.Fatalf("expected truncated=false via index pushdown, got true (len=%d)", len(recs))
					}
					want := []string{"u0001"}
					got := sortedIDsFromRecords(recs)
					if !reflect.DeepEqual(got, want) {
						t.Fatalf("got IDs %v, want %v", got, want)
					}
				})

				// 2. Anchored $regex with trailing wildcard (^Alpha-.*) spanning both flushed and buffered docs.
				t.Run("anchored_regex_alpha_wildcard_flushed_and_buffered", func(t *testing.T) {
					filter := DocumentFilter{
						Predicates: []FieldPredicate{
							{Field: "label", Op: FilterOpRegex, Value: FieldString("^Alpha-.*")},
						},
						MaxScanDocuments: 15,
					}
					recs, truncated, err := col.ScanDocumentsByFilter(ctx, filter, 0, 15)
					if err != nil {
						t.Fatalf("ScanDocumentsByFilter: %v", err)
					}
					if truncated {
						t.Fatalf("expected truncated=false via index pushdown, got true (len=%d)", len(recs))
					}
					want := []string{"u0017", "u0250", "u0495"}
					got := sortedIDsFromRecords(recs)
					if !reflect.DeepEqual(got, want) {
						t.Fatalf("got IDs %v, want %v", got, want)
					}
				})

				// 3. $or union-index matching tier2_or_negation shape:
				// (age == 22 || age == 95) AND $nor:[status == "archived"] AND role $nin ["banned"] AND $not:{age == 99} AND deleted $exists:false.
				// Each age bucket has 5 docs (10 total across both branches) out of 500, so scanCap=15 proves index union!
				t.Run("or_union_tier2_negation_shape", func(t *testing.T) {
					filter := DocumentFilter{
						Predicates: []FieldPredicate{
							{Field: "role", Op: FilterOpNin, Values: []FieldValue{FieldString("banned")}},
							{Field: "deleted", Op: FilterOpExists, Value: FieldBool(false)},
						},
						Or: []DocumentFilter{
							{Predicates: []FieldPredicate{{Field: "age", Op: FilterOpEq, Value: FieldInt64(22)}}},
							{Predicates: []FieldPredicate{{Field: "age", Op: FilterOpEq, Value: FieldInt64(95)}}},
						},
						Nor: []DocumentFilter{
							{Predicates: []FieldPredicate{{Field: "status", Op: FilterOpEq, Value: FieldString("archived")}}},
						},
						Not: &DocumentFilter{
							Predicates: []FieldPredicate{{Field: "age", Op: FilterOpEq, Value: FieldInt64(99)}},
						},
						MaxScanDocuments: 15,
					}
					recs, truncated, err := col.ScanDocumentsByFilter(ctx, filter, 0, 15)
					if err != nil {
						t.Fatalf("ScanDocumentsByFilter: %v", err)
					}
					if truncated {
						t.Fatalf("expected truncated=false via $or union index pushdown, got true")
					}
					// Expected:
					// age==22 => i in {2, 102, 202, 302, 402}:
					//   all even (status=="active"), none %5==0 (role=="member"),
					//   i%3!=0 => 2, 202, 302 (102%3==0, 402%3==0).
					// age==95 => i in {75, 175, 275, 375, 475}:
					//   all odd (status=="archived"), excluded by $nor.
					want := []string{"u0002", "u0202", "u0302"}
					got := sortedIDsFromRecords(recs)
					if !reflect.DeepEqual(got, want) {
						t.Fatalf("got IDs %v, want %v", got, want)
					}

					// CountDocuments with same $or union-index filter must match.
					countRes, err := col.CountDocuments(ctx, filter, CountOptions{MaxScanDocuments: 15})
					if err != nil {
						t.Fatalf("CountDocuments: %v", err)
					}
					if countRes.Count != int64(len(want)) {
						t.Fatalf("CountDocuments=%d, want %d", countRes.Count, len(want))
					}
				})

				// 4. Cross-index $or union (age == 22 || label =~ ^Alpha-.*) with overlapping docs verified for zero duplicates.
				// i=17 has age=37, label="Alpha-0017"; i=250 has age=70, label="Alpha-0250"; i=495 has age=115, label="Alpha-0495".
				// Use age == 70 || label =~ ^Alpha-.* so u0250 matches BOTH branches!
				t.Run("or_union_cross_index_overlapping_dedup", func(t *testing.T) {
					filter := DocumentFilter{
						Or: []DocumentFilter{
							{Predicates: []FieldPredicate{{Field: "age", Op: FilterOpEq, Value: FieldInt64(70)}}},
							{Predicates: []FieldPredicate{{Field: "label", Op: FilterOpRegex, Value: FieldString("^Alpha-.*")}}},
						},
						MaxScanDocuments: 15,
					}
					recs, truncated, err := col.ScanDocumentsByFilter(ctx, filter, 0, 15)
					if err != nil {
						t.Fatalf("ScanDocumentsByFilter: %v", err)
					}
					if truncated {
						t.Fatalf("expected truncated=false, got true")
					}
					// age==70 => u0050, u0150, u0250, u0350, u0450
					// label=~^Alpha-.* => u0017, u0250, u0495
					// union without duplicates => 7 docs
					want := []string{"u0017", "u0050", "u0150", "u0250", "u0350", "u0450", "u0495"}
					got := sortedIDsFromRecords(recs)
					if !reflect.DeepEqual(got, want) {
						t.Fatalf("got IDs %v, want %v", got, want)
					}
					countRes, err := col.CountDocuments(ctx, filter, CountOptions{MaxScanDocuments: 15})
					if err != nil {
						t.Fatalf("CountDocuments: %v", err)
					}
					if countRes.Count != int64(len(want)) {
						t.Fatalf("CountDocuments=%d, want %d", countRes.Count, len(want))
					}
				})

				// 5. Contradictory/empty branch alongside valid branch, and all-empty union.
				t.Run("or_union_empty_branches", func(t *testing.T) {
					partialEmpty := DocumentFilter{
						Or: []DocumentFilter{
							{Predicates: []FieldPredicate{
								{Field: "age", Op: FilterOpEq, Value: FieldInt64(25)},
								{Field: "age", Op: FilterOpEq, Value: FieldInt64(26)},
							}},
							{Predicates: []FieldPredicate{
								{Field: "label", Op: FilterOpRegex, Value: FieldString("^Alpha-.*")},
							}},
						},
						MaxScanDocuments: 10,
					}
					recs, truncated, err := col.ScanDocumentsByFilter(ctx, partialEmpty, 0, 10)
					if err != nil {
						t.Fatalf("ScanDocumentsByFilter(partialEmpty): %v", err)
					}
					if truncated {
						t.Fatalf("expected truncated=false, got true")
					}
					want := []string{"u0017", "u0250", "u0495"}
					if got := sortedIDsFromRecords(recs); !reflect.DeepEqual(got, want) {
						t.Fatalf("partialEmpty got %v, want %v", got, want)
					}

					allEmpty := DocumentFilter{
						Or: []DocumentFilter{
							{Predicates: []FieldPredicate{
								{Field: "age", Op: FilterOpGt, Value: FieldInt64(50)},
								{Field: "age", Op: FilterOpLt, Value: FieldInt64(40)},
							}},
							{Predicates: []FieldPredicate{
								{Field: "age", Op: FilterOpEq, Value: FieldInt64(10)},
								{Field: "age", Op: FilterOpEq, Value: FieldInt64(11)},
							}},
						},
						MaxScanDocuments: 1,
					}
					recs, truncated, err = col.ScanDocumentsByFilter(ctx, allEmpty, 0, 1)
					if err != nil {
						t.Fatalf("ScanDocumentsByFilter(allEmpty): %v", err)
					}
					if truncated || len(recs) != 0 {
						t.Fatalf("allEmpty got len=%d truncated=%t, want 0 false", len(recs), truncated)
					}
					countRes, err := col.CountDocuments(ctx, allEmpty, CountOptions{MaxScanDocuments: 1})
					if err != nil {
						t.Fatalf("CountDocuments(allEmpty): %v", err)
					}
					if countRes.Count != 0 || countRes.PrimaryDocsRead != 0 || countRes.IndexEntriesScanned != 0 {
						t.Fatalf("CountDocuments(allEmpty)=%+v, want zero", countRes)
					}
				})

				// 6. Unindexed branch falls back cleanly to primary scan.
				t.Run("or_unindexed_branch_fallback", func(t *testing.T) {
					filter := DocumentFilter{
						Or: []DocumentFilter{
							{Predicates: []FieldPredicate{{Field: "age", Op: FilterOpEq, Value: FieldInt64(22)}}},
							{Predicates: []FieldPredicate{{Field: "role", Op: FilterOpEq, Value: FieldString("nonexistent")}}},
						},
					}
					// With unbounded scan, fallback returns exact results.
					recs, truncated, err := col.ScanDocumentsByFilter(ctx, filter, 0, 0)
					if err != nil {
						t.Fatalf("ScanDocumentsByFilter(fallback): %v", err)
					}
					if truncated {
						t.Fatalf("expected truncated=false on unbounded fallback")
					}
					want := []string{"u0002", "u0102", "u0202", "u0302", "u0402"}
					if got := sortedIDsFromRecords(recs); !reflect.DeepEqual(got, want) {
						t.Fatalf("fallback got %v, want %v", got, want)
					}
					// With tight scanCap=15, primary scan hits truncation.
					_, truncated, err = col.ScanDocumentsByFilter(ctx, filter, 0, 15)
					if err != nil {
						t.Fatalf("ScanDocumentsByFilter(fallback tight): %v", err)
					}
					if !truncated {
						t.Fatalf("expected truncated=true when unindexed branch forces primary scan under scanCap=15")
					}
				})

				// 7. maxResults early stop vs scanCap truncation across single-branch and multi-branch $or.
				t.Run("max_results_vs_scan_cap_truncation", func(t *testing.T) {
					// Branch 0 (age==22) has 5 docs; Branch 1 (age==23) has 5 docs (10 total).
					orFilter := DocumentFilter{
						Or: []DocumentFilter{
							{Predicates: []FieldPredicate{{Field: "age", Op: FilterOpEq, Value: FieldInt64(22)}}},
							{Predicates: []FieldPredicate{{Field: "age", Op: FilterOpEq, Value: FieldInt64(23)}}},
						},
					}

					// maxResults=3 under scanCap=100 -> early stop, truncated MUST be false.
					recs, truncated, err := col.ScanDocumentsByFilter(ctx, orFilter, 3, 100)
					if err != nil {
						t.Fatalf("early stop: %v", err)
					}
					if len(recs) != 3 || truncated {
						t.Fatalf("early stop got len=%d truncated=%t, want 3 false", len(recs), truncated)
					}

					// Exact boundary: scanCap=5 exhausts branch 0 (5 docs), branch 1 is non-empty -> truncated MUST be true.
					recs, truncated, err = col.ScanDocumentsByFilter(ctx, orFilter, 10, 5)
					if err != nil {
						t.Fatalf("exact boundary truncated: %v", err)
					}
					if len(recs) != 5 || !truncated {
						t.Fatalf("exact boundary got len=%d truncated=%t, want 5 true", len(recs), truncated)
					}

					// Exact boundary where branch 1 has 0 matching index entries -> truncated MUST be false.
					orSecondEmpty := DocumentFilter{
						Or: []DocumentFilter{
							{Predicates: []FieldPredicate{{Field: "age", Op: FilterOpEq, Value: FieldInt64(22)}}},
							{Predicates: []FieldPredicate{{Field: "age", Op: FilterOpEq, Value: FieldInt64(999)}}},
						},
					}
					recs, truncated, err = col.ScanDocumentsByFilter(ctx, orSecondEmpty, 10, 5)
					if err != nil {
						t.Fatalf("exact boundary second empty: %v", err)
					}
					if len(recs) != 5 || truncated {
						t.Fatalf("exact boundary second empty got len=%d truncated=%t, want 5 false", len(recs), truncated)
					}

					// CountDocuments with Limit=3 succeeds even under tight MaxScanDocuments=5.
					countRes, err := col.CountDocuments(ctx, orFilter, CountOptions{Limit: 3, MaxScanDocuments: 5})
					if err != nil {
						t.Fatalf("CountDocuments(limit=3): %v", err)
					}
					if countRes.Count != 3 {
						t.Fatalf("CountDocuments(limit=3)=%d, want 3", countRes.Count)
					}

					// CountDocuments without Limit under MaxScanDocuments=5 exceeds scan cap because branch 1 is non-empty.
					_, err = col.CountDocuments(ctx, orFilter, CountOptions{MaxScanDocuments: 5})
					if err == nil || !strings.Contains(err.Error(), "exceeded max scan limit") {
						t.Fatalf("CountDocuments(maxScan=5) err=%v, want exceeded max scan limit", err)
					}
				})
			})
		}
	}
}

func TestScanDocumentsByFilterOrUnionSnapshotConsistency(t *testing.T) {
	ctx := context.Background()
	filter := DocumentFilter{
		Or: []DocumentFilter{
			{Predicates: []FieldPredicate{{Field: "x", Op: FilterOpEq, Value: FieldInt64(1)}}},
			{Predicates: []FieldPredicate{{Field: "x", Op: FilterOpEq, Value: FieldInt64(2)}}},
		},
	}

	for _, backend := range scanFilterTestBackends() {
		t.Run(backend.name, func(t *testing.T) {
			meta := CollectionMeta{
				Name:    "snap_union",
				Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
				Indexes: []IndexDefinition{
					{Name: "idx_x", Field: "x", ValueType: IndexValueBSONOrderedV2},
				},
			}
			col, cleanup := backend.open(t, meta)
			defer cleanup()

			docX1 := encodeTestDocForFormat(t, DocumentFormatBSON, `{"_id":"target","x":1}`)
			docX2 := encodeTestDocForFormat(t, DocumentFormatBSON, `{"_id":"target","x":2}`)
			if _, err := col.Insert([]byte("target"), docX2); err != nil {
				t.Fatalf("Insert target: %v", err)
			}
			// Seed decoy docs so the collection has non-trivial index pages.
			for i := 0; i < 64; i++ {
				id := fmt.Sprintf("d%03d", i)
				raw := fmt.Sprintf(`{"_id":%q,"x":%d}`, id, 100+i)
				if _, err := col.Insert([]byte(id), encodeTestDocForFormat(t, DocumentFormatBSON, raw)); err != nil {
					t.Fatalf("Insert decoy %s: %v", id, err)
				}
			}

			var stop atomic.Bool
			var writerErr atomic.Value
			var wg sync.WaitGroup
			wg.Add(1)
			go func() {
				defer wg.Done()
				flip := false
				for !stop.Load() {
					doc := docX1
					if flip {
						doc = docX2
					}
					flip = !flip
					if _, err := col.Replace([]byte("target"), doc); err != nil {
						writerErr.Store(err)
						return
					}
				}
			}()

			const iterations = 400
			for i := 0; i < iterations; i++ {
				recs, truncated, err := col.ScanDocumentsByFilter(ctx, filter, 0, 0)
				if err != nil {
					stop.Store(true)
					wg.Wait()
					t.Fatalf("iter %d ScanDocumentsByFilter: %v", i, err)
				}
				if truncated || len(recs) != 1 || string(recs[0].ID) != "target" {
					stop.Store(true)
					wg.Wait()
					t.Fatalf("iter %d ScanDocumentsByFilter missed or duplicated target across $or union: len=%d truncated=%t recs=%v", i, len(recs), truncated, sortedIDsFromRecords(recs))
				}

				countRes, err := col.CountDocuments(ctx, filter, CountOptions{})
				if err != nil {
					stop.Store(true)
					wg.Wait()
					t.Fatalf("iter %d CountDocuments: %v", i, err)
				}
				if countRes.Count != 1 {
					stop.Store(true)
					wg.Wait()
					t.Fatalf("iter %d CountDocuments missed or duplicated target across $or union: count=%d", i, countRes.Count)
				}
			}

			stop.Store(true)
			wg.Wait()
			if errVal := writerErr.Load(); errVal != nil {
				t.Fatalf("concurrent Replace failed: %v", errVal)
			}
		})
	}
}

func BenchmarkScanDocumentsByFilterIndexed(b *testing.B) {
	ctx := context.Background()
	const totalDocs = 2000

	queries := []struct {
		name   string
		filter DocumentFilter
	}{
		{
			name: "anchored_regex",
			filter: DocumentFilter{
				Predicates: []FieldPredicate{
					{Field: "label", Op: FilterOpRegex, Value: FieldString("^Alpha-.*")},
				},
			},
		},
		{
			name: "or_union_index",
			filter: DocumentFilter{
				Predicates: []FieldPredicate{
					{Field: "role", Op: FilterOpNin, Values: []FieldValue{FieldString("banned")}},
					{Field: "deleted", Op: FilterOpExists, Value: FieldBool(false)},
				},
				Or: []DocumentFilter{
					{Predicates: []FieldPredicate{{Field: "age", Op: FilterOpEq, Value: FieldInt64(22)}}},
					{Predicates: []FieldPredicate{{Field: "age", Op: FilterOpEq, Value: FieldInt64(95)}}},
				},
				Nor: []DocumentFilter{
					{Predicates: []FieldPredicate{{Field: "status", Op: FilterOpEq, Value: FieldString("archived")}}},
				},
			},
		},
	}

	for _, withIndex := range []bool{false, true} {
		mode := "no_index"
		if withIndex {
			mode = "indexed"
		}
		for _, format := range []DocumentFormat{DocumentFormatBSON, DocumentFormatTemplateV1} {
			col, cleanup := scanFilterTestBackends()[0].open(b, scanFilterIndexMeta(format, withIndex))
			seedScanFilterIndexDocs(b, col, format, totalDocs, totalDocs)
			for _, q := range queries {
				b.Run(fmt.Sprintf("%s/%s/%s", q.name, format, mode), func(b *testing.B) {
					b.ReportAllocs()
					b.ResetTimer()
					for i := 0; i < b.N; i++ {
						recs, truncated, err := col.ScanDocumentsByFilter(ctx, q.filter, 0, 0)
						if err != nil {
							b.Fatalf("ScanDocumentsByFilter: %v", err)
						}
						if truncated || len(recs) == 0 {
							b.Fatalf("unexpected result: len=%d truncated=%t", len(recs), truncated)
						}
					}
				})
			}
			cleanup()
		}
	}
}
