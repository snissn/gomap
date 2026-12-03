package collections

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"
	"sync"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func openLateMatCollection(t testing.TB, format DocumentFormat, native bool, indexes []IndexDefinition) (*Collection, func() error) {
	t.Helper()
	opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, t.TempDir())
	opts.ValueLog.PointerThreshold = 128
	if native {
		opts.MemtableMode = "cow_btree"
		opts.FlushThreshold = 1 << 30
		opts.BackgroundCheckpointInterval = -1
		opts.BackgroundCheckpointIdleDuration = -1
		owner, err := treedb.Open(opts)
		if err != nil {
			t.Fatalf("open native db: %v", err)
		}
		d, err := owner.NativeSemanticBackend()
		if err != nil {
			_ = owner.Close()
			t.Fatalf("native backend: %v", err)
		}
		mgr := NewCollectionManager(d)
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name:    "items",
			Options: CollectionOptions{DocumentFormat: format},
			Indexes: indexes,
		}); err != nil {
			_ = mgr.Close()
			_ = owner.Close()
			t.Fatalf("create collection: %v", err)
		}
		col, err := mgr.OpenCollection("items")
		if err != nil {
			_ = mgr.Close()
			_ = owner.Close()
			t.Fatalf("open collection: %v", err)
		}
		return col, func() error { return errors.Join(mgr.Close(), owner.Close()) }
	}

	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("open legacy db: %v", err)
	}
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "items",
		Options: CollectionOptions{DocumentFormat: format},
		Indexes: indexes,
	}); err != nil {
		_ = mgr.Close()
		_ = cleanup()
		t.Fatalf("create collection: %v", err)
	}
	col, err := mgr.OpenCollection("items")
	if err != nil {
		_ = mgr.Close()
		_ = cleanup()
		t.Fatalf("open collection: %v", err)
	}
	return col, func() error { return errors.Join(mgr.Close(), cleanup()) }
}

func TestLateMaterializationValidationFailClosed(t *testing.T) {
	col, cleanup := openLateMatCollection(t, DocumentFormatTemplateV1, true, nil)
	defer func() { _ = cleanup() }()

	cases := []struct {
		name string
		req  LateMaterializedQueryRequest
	}{
		{name: "negative_offset", req: LateMaterializedQueryRequest{Offset: -1}},
		{name: "negative_limit", req: LateMaterializedQueryRequest{Limit: -1}},
		{name: "empty_orderby_field", req: LateMaterializedQueryRequest{OrderBy: []SortSpec{{Field: "   "}}}},
		{name: "invalid_combinator", req: LateMaterializedQueryRequest{IndexCombinator: "xor"}},
		{name: "empty_filter_expr", req: LateMaterializedQueryRequest{Filter: &ScalarFilterExpr{}}},
		{name: "invalid_filter_op", req: LateMaterializedQueryRequest{Filter: &ScalarFilterExpr{Leaf: &ScalarFilterLeaf{Field: "a", Op: ScalarFilterOpInvalid}}}},
		{name: "empty_filter_field", req: LateMaterializedQueryRequest{Filter: &ScalarFilterExpr{Leaf: &ScalarFilterLeaf{Field: "", Op: ScalarFilterOpEq, Value: ScalarInt64(1)}}}},
		{name: "nan_filter_val", req: LateMaterializedQueryRequest{Filter: &ScalarFilterExpr{Leaf: &ScalarFilterLeaf{Field: "a", Op: ScalarFilterOpGt, Value: ScalarFloat64(math.NaN())}}}},
		{name: "inf_filter_val", req: LateMaterializedQueryRequest{Filter: &ScalarFilterExpr{Leaf: &ScalarFilterLeaf{Field: "a", Op: ScalarFilterOpLt, Value: ScalarFloat64(math.Inf(1))}}}},
		{name: "prefix_non_string", req: LateMaterializedQueryRequest{Filter: &ScalarFilterExpr{Leaf: &ScalarFilterLeaf{Field: "a", Op: ScalarFilterOpPrefix, Value: ScalarInt64(1)}}}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := col.QueryLateMaterialized(context.Background(), tc.req); err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
		})
	}
}

func TestLateMaterializationAllThreeRoutesAndParity(t *testing.T) {
	indexes := []IndexDefinition{
		{Name: "idx_score", Field: "score", ValueType: IndexValueInt64},
		{Name: "idx_tenant", Field: "tenant", ValueType: IndexValueString},
	}

	for _, cfg := range []struct {
		name   string
		format DocumentFormat
		native bool
	}{
		{name: "template_v1_native", format: DocumentFormatTemplateV1, native: true},
		{name: "template_v1_legacy", format: DocumentFormatTemplateV1, native: false},
		{name: "json_native", format: DocumentFormatJSON, native: true},
		{name: "bson_native", format: DocumentFormatBSON, native: true},
	} {
		t.Run(cfg.name, func(t *testing.T) {
			col, cleanup := openLateMatCollection(t, cfg.format, cfg.native, indexes)
			defer func() { _ = cleanup() }()

			const numDocs = 200
			payloadPad := strings.Repeat("P", 256)
			ids := make([][]byte, 0, numDocs)
			docs := make([][]byte, 0, numDocs)
			var enc TemplateV1Encoder

			for i := 0; i < numDocs; i++ {
				id := fmt.Sprintf("doc-%04d", i)
				tenant := "t1"
				if i%2 == 1 {
					tenant = "t2"
				}
				status := "active"
				if i%5 == 0 {
					status = "paused"
				}
				// Deliberately create ties on score (every 4 docs share a score) to verify deterministic _id tie-breaking.
				score := int64((i / 4) * 10)
				tag := fmt.Sprintf("pre_%02d_%s", i%17, id)

				var rawDoc []byte
				var err error
				switch cfg.format {
				case DocumentFormatBSON:
					docM := bson.D{
						{Key: "_id", Value: id},
						{Key: "tenant", Value: tenant},
						{Key: "status", Value: status},
						{Key: "tag", Value: tag},
						{Key: "payload", Value: payloadPad},
					}
					if i%20 != 0 {
						docM = append(docM, bson.E{Key: "score", Value: score})
					}
					rawDoc, err = bson.Marshal(docM)
				default:
					var j string
					if i%20 == 0 {
						// Missing score field on 10 docs to exercise NullsLast.
						j = fmt.Sprintf(`{"_id":%q,"tenant":%q,"status":%q,"tag":%q,"payload":%q}`, id, tenant, status, tag, payloadPad)
					} else {
						j = fmt.Sprintf(`{"_id":%q,"tenant":%q,"status":%q,"score":%d,"tag":%q,"payload":%q}`, id, tenant, status, score, tag, payloadPad)
					}
					if cfg.format == DocumentFormatTemplateV1 {
						rawDoc, err = enc.EncodeDocumentJSON([]byte(j))
					} else {
						rawDoc = []byte(j)
					}
				}
				if err != nil {
					t.Fatalf("encode doc %d: %v", i, err)
				}
				ids = append(ids, []byte(id))
				docs = append(docs, rawDoc)
			}

			if cfg.format == DocumentFormatTemplateV1 {
				if _, err := col.InsertBatchWithTemplateV1Encoder(ids, docs, &enc); err != nil {
					t.Fatalf("insert template-v1: %v", err)
				}
			} else {
				if _, err := col.InsertBatch(ids, docs); err != nil {
					t.Fatalf("insert: %v", err)
				}
			}

			// Filter: status == "active" AND (tenant == "t1" OR tag prefix "pre_0") AND score exists AND score >= 100
			filter := FilterAnd(
				FilterLeaf("status", ScalarFilterOpEq, ScalarString("active")),
				FilterOr(
					FilterLeaf("tenant", ScalarFilterOpEq, ScalarString("t1")),
					FilterLeaf("tag", ScalarFilterOpPrefix, ScalarString("pre_0")),
				),
				FilterExists("score", true),
				FilterLeaf("score", ScalarFilterOpGte, ScalarInt64(100)),
				FilterNot(FilterIn("tag", ScalarString("never_matches"))),
			)

			// Route 1: index_order_early_stop (OrderBy score DESC, NullsLast: true)
			res1, err := col.QueryLateMaterialized(context.Background(), LateMaterializedQueryRequest{
				Filter:              &filter,
				OrderBy:             []SortSpec{{Field: "score", Desc: true, NullsLast: true}},
				Offset:              3,
				Limit:               10,
				ProjectFields:       []string{"score", "tag", "tenant"},
				MaterializeFullDocs: true,
			})
			if err != nil {
				t.Fatalf("Route 1 failed: %v", err)
			}
			if res1.Stats.Route != LateMaterializationRouteIndexOrderEarlyStop {
				t.Fatalf("Route 1 route=%q want %q", res1.Stats.Route, LateMaterializationRouteIndexOrderEarlyStop)
			}
			if len(res1.Rows) != 10 {
				t.Fatalf("Route 1 len=%d want 10", len(res1.Rows))
			}
			if res1.Stats.FullDocsMaterialized != 10 {
				t.Fatalf("Route 1 FullDocsMaterialized=%d want 10", res1.Stats.FullDocsMaterialized)
			}
			// Verify early stop: examined far fewer than all 200 docs.
			if res1.Stats.IndexCandidates >= numDocs {
				t.Fatalf("Route 1 did not stop early: IndexCandidates=%d", res1.Stats.IndexCandidates)
			}

			// Route 2: indexed_late_topn (predicate on idx_tenant, OrderBy score DESC)
			res2, err := col.QueryLateMaterialized(context.Background(), LateMaterializedQueryRequest{
				IndexPredicates: []IndexedScalarPredicate{
					{IndexName: "idx_tenant", Op: IndexedPredicateEq, Value: "t1"},
				},
				Filter:              &filter,
				OrderBy:             []SortSpec{{Field: "score", Desc: true, NullsLast: true}},
				Offset:              3,
				Limit:               10,
				ProjectFields:       []string{"score", "tag", "tenant"},
				MaterializeFullDocs: true,
			})
			if err != nil {
				t.Fatalf("Route 2 failed: %v", err)
			}
			if res2.Stats.Route != LateMaterializationRouteIndexedLateTopN {
				t.Fatalf("Route 2 route=%q want %q", res2.Stats.Route, LateMaterializationRouteIndexedLateTopN)
			}
			if res2.Stats.FullDocsMaterialized > 10 {
				t.Fatalf("Route 2 FullDocsMaterialized=%d want <= 10", res2.Stats.FullDocsMaterialized)
			}

			// Route 3: parallel_scan_late_topn (OrderBy tag ASC, score DESC -> no matching index)
			// Verify 1-worker vs 4-worker exact determinism AND string-key arena safety!
			req3 := LateMaterializedQueryRequest{
				Filter:              &filter,
				OrderBy:             []SortSpec{{Field: "score", Desc: true, NullsLast: true}, {Field: "tag", Desc: false, NullsLast: true}},
				Offset:              3,
				Limit:               10,
				ProjectFields:       []string{"score", "tag", "tenant"},
				MaterializeFullDocs: true,
				Workers:             1,
			}
			res3Single, err := col.QueryLateMaterialized(context.Background(), req3)
			if err != nil {
				t.Fatalf("Route 3 (1 worker) failed: %v", err)
			}
			if res3Single.Stats.Route != LateMaterializationRouteParallelScanTopN {
				t.Fatalf("Route 3 route=%q want %q", res3Single.Stats.Route, LateMaterializationRouteParallelScanTopN)
			}
			if res3Single.Stats.FullDocsMaterialized != 10 {
				t.Fatalf("Route 3 FullDocsMaterialized=%d want 10", res3Single.Stats.FullDocsMaterialized)
			}

			req3.Workers = 4
			res3Par, err := col.QueryLateMaterialized(context.Background(), req3)
			if err != nil {
				t.Fatalf("Route 3 (4 workers) failed: %v", err)
			}
			if len(res3Par.Rows) != len(res3Single.Rows) {
				t.Fatalf("1-worker vs 4-worker row count mismatch: %d vs %d", len(res3Single.Rows), len(res3Par.Rows))
			}
			for i := range res3Single.Rows {
				if !bytes.Equal(res3Single.Rows[i].ID, res3Par.Rows[i].ID) {
					t.Logf("single stats=%+v par stats=%+v", res3Single.Stats, res3Par.Stats)
					for j := range res3Single.Rows {
						t.Logf("  row %d: single=%q (score=%v) par=%q (score=%v)", j, res3Single.Rows[j].ID, res3Single.Rows[j].Values[0].Int64, res3Par.Rows[j].ID, res3Par.Rows[j].Values[0].Int64)
					}
					t.Fatalf("row %d ID mismatch: %q vs %q", i, res3Single.Rows[i].ID, res3Par.Rows[i].ID)
				}
				if len(res3Par.Rows[i].Document) == 0 {
					t.Fatalf("row %d missing materialized Document", i)
				}
			}

			// Verify Route 1 vs Route 3 parity when both use OrderBy score DESC (NullsLast: false forces Route 3).
			reqParity := LateMaterializedQueryRequest{
				Filter:        &filter,
				OrderBy:       []SortSpec{{Field: "score", Desc: true, NullsLast: false}},
				Offset:        3,
				Limit:         10,
				ProjectFields: []string{"score", "tag", "tenant"},
				Workers:       4,
			}
			resParity, err := col.QueryLateMaterialized(context.Background(), reqParity)
			if err != nil {
				t.Fatalf("Route 3 parity failed: %v", err)
			}
			if len(resParity.Rows) != len(res1.Rows) {
				t.Fatalf("Route 1 vs Route 3 count mismatch: %d vs %d", len(res1.Rows), len(resParity.Rows))
			}
			for i := range res1.Rows {
				if !bytes.Equal(res1.Rows[i].ID, resParity.Rows[i].ID) {
					t.Fatalf("Route 1 vs Route 3 row %d ID mismatch: %q vs %q", i, res1.Rows[i].ID, resParity.Rows[i].ID)
				}
			}

			// Verify IndexedRowQueryRequest OrderBy + Offset delegation.
			idxRes, err := col.QueryRowsWithIndexes(context.Background(), IndexedRowQueryRequest{
				Predicates: []IndexedScalarPredicate{
					{IndexName: "idx_tenant", Op: IndexedPredicateEq, Value: "t1"},
				},
				ResidualFilter: &IndexPartialFilter{
					Conditions: []IndexPartialCondition{
						{Field: "status", Op: IndexPartialOpEq, Value: "active"},
						{Field: "score", Op: IndexPartialOpGte, Value: int64(100)},
					},
				},
				ProjectFields: []string{"score", "tenant"},
				OrderBy:       []SortSpec{{Field: "score", Desc: true, NullsLast: true}},
				Offset:        2,
				Limit:         5,
			})
			if err != nil {
				t.Fatalf("QueryRowsWithIndexes OrderBy+Offset failed: %v", err)
			}
			if len(idxRes.Rows) != 5 {
				t.Fatalf("QueryRowsWithIndexes len=%d want 5", len(idxRes.Rows))
			}
			for i := 1; i < len(idxRes.Rows); i++ {
				prev := idxRes.Rows[i-1].Values[0].Int64
				cur := idxRes.Rows[i].Values[0].Int64
				if prev < cur {
					t.Fatalf("QueryRowsWithIndexes not sorted DESC at %d: %d < %d", i, prev, cur)
				}
			}
		})
	}
}

func BenchmarkLateMaterializationVsFullDecodeTopK(b *testing.B) {
	opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, b.TempDir())
	opts.MemtableMode = "cow_btree"
	opts.ValueLog.PointerThreshold = 512
	opts.FlushThreshold = 64 << 20
	owner, err := treedb.Open(opts)
	if err != nil {
		b.Fatalf("open db: %v", err)
	}
	defer func() { _ = owner.Close() }()
	d, err := owner.NativeSemanticBackend()
	if err != nil {
		b.Fatalf("native backend: %v", err)
	}
	mgr := NewCollectionManager(d)
	defer func() { _ = mgr.Close() }()
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "items",
		Options: CollectionOptions{DocumentFormat: DocumentFormatTemplateV1},
	}); err != nil {
		b.Fatalf("create collection: %v", err)
	}
	col, err := mgr.OpenCollection("items")
	if err != nil {
		b.Fatalf("open collection: %v", err)
	}

	const numDocs = 10000
	payload := strings.Repeat("A", 1536)
	var enc TemplateV1Encoder
	const batchSize = 100
	for start := 0; start < numDocs; start += batchSize {
		end := start + batchSize
		if end > numDocs {
			end = numDocs
		}
		ids := make([][]byte, 0, end-start)
		docs := make([][]byte, 0, end-start)
		for i := start; i < end; i++ {
			id := fmt.Sprintf("doc-%06d", i)
			status := "active"
			if i%3 == 0 {
				status = "archived"
			}
			score := int64((i * 7919) % 100000)
			j := fmt.Sprintf(`{"_id":%q,"status":%q,"score":%d,"region":"us-west","payload":%q,"f1":"v1","f2":"v2","f3":"v3","f4":"v4","f5":"v5"}`,
				id, status, score, payload)
			encoded, err := enc.EncodeDocumentJSON([]byte(j))
			if err != nil {
				b.Fatalf("encode %d: %v", i, err)
			}
			ids = append(ids, []byte(id))
			docs = append(docs, encoded)
		}
		if _, err := col.InsertBatchWithTemplateV1Encoder(ids, docs, &enc); err != nil {
			b.Fatalf("insert batch: %v", err)
		}
		if (start/batchSize)%10 == 9 {
			if err := owner.Checkpoint(); err != nil {
				b.Fatalf("checkpoint: %v", err)
			}
		}
	}
	if err := owner.Checkpoint(); err != nil {
		b.Fatalf("final checkpoint: %v", err)
	}

	benchFilter := FilterAnd(
		FilterLeaf("status", ScalarFilterOpEq, ScalarString("active")),
		FilterLeaf("score", ScalarFilterOpGte, ScalarInt64(50000)),
	)
	req := LateMaterializedQueryRequest{
		Filter:              &benchFilter,
		OrderBy:             []SortSpec{{Field: "score", Desc: true, NullsLast: true}},
		Limit:               20,
		MaterializeFullDocs: true,
	}

	b.Run("LateMaterializationTop20", func(b *testing.B) {
		var totalFullMat int64
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res, err := col.QueryLateMaterialized(context.Background(), req)
			if err != nil {
				b.Fatal(err)
			}
			if len(res.Rows) != 20 {
				b.Fatalf("got %d rows, want 20", len(res.Rows))
			}
			if res.Stats.FullDocsMaterialized != 20 {
				b.Fatalf("FullDocsMaterialized=%d want 20", res.Stats.FullDocsMaterialized)
			}
			totalFullMat += res.Stats.FullDocsMaterialized
		}
		b.ReportMetric(float64(totalFullMat)/float64(b.N), "full_docs_mat/op")
	})

	b.Run("FullDecodeAndSortTop20", func(b *testing.B) {
		type decodedRow struct {
			id    []byte
			score int64
			doc   []byte
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			r, err := col.nativeJSON.Capture(col.name)
			if err != nil {
				b.Fatal(err)
			}
			resolver := r.templateResolver(func(uint64) error { return nil })
			var matched []decodedRow
			err = r.scanBorrowedDocumentsRange(context.Background(), 1, nil, nil, func(_ int, next func() (BorrowedDocumentRecord, bool, error)) error {
				for {
					rec, ok, err := next()
					if err != nil {
						return err
					}
					if !ok {
						break
					}
					jsonBytes, err := templateV1StoredDocumentJSON(rec.Document, resolver)
					if err != nil {
						return err
					}
					var m map[string]any
					if err := json.Unmarshal(jsonBytes, &m); err != nil {
						return err
					}
					if m["status"] != "active" {
						continue
					}
					sc := int64(m["score"].(float64))
					if sc < 50000 {
						continue
					}
					matched = append(matched, decodedRow{
						id:    bytes.Clone(rec.ID),
						score: sc,
						doc:   jsonBytes,
					})
				}
				return nil
			})
			_ = r.Close()
			if err != nil {
				b.Fatal(err)
			}
			sort.Slice(matched, func(a, b int) bool {
				if matched[a].score != matched[b].score {
					return matched[a].score > matched[b].score
				}
				return bytes.Compare(matched[a].id, matched[b].id) < 0
			})
			if len(matched) > 20 {
				matched = matched[:20]
			}
			if len(matched) != 20 {
				b.Fatalf("got %d rows, want 20", len(matched))
			}
		}
	})
}

func TestLateMaterializationRoute1GatingEdgeCases(t *testing.T) {
	ctx := context.Background()

	// (a) Partial index must NOT be used for Route 1 when pred == nil.
	t.Run("PartialIndexRejectedWhenPredNil", func(t *testing.T) {
		indexes := []IndexDefinition{
			{
				Name:      "idx_partial_score",
				Field:     "score",
				ValueType: IndexValueInt64,
				PartialFilter: &IndexPartialFilter{
					Conditions: []IndexPartialCondition{
						{Field: "active", Op: IndexPartialOpEq, Value: true},
					},
				},
			},
		}
		opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, t.TempDir())
		d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
		if err != nil {
			t.Fatalf("open db: %v", err)
		}
		defer func() { _ = cleanup() }()
		mgr := NewCollectionManager(d)
		defer func() { _ = mgr.Close() }()
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name:    "docs",
			Options: CollectionOptions{DocumentFormat: DocumentFormatTemplateV1},
			Indexes: indexes,
		}); err != nil {
			t.Fatalf("create collection: %v", err)
		}
		col, err := mgr.OpenCollection("docs")
		if err != nil {
			t.Fatalf("open collection: %v", err)
		}

		enc := &TemplateV1Encoder{}
		var ids, docs [][]byte
		for i := 0; i < 6; i++ {
			active := i%2 == 0
			ids = append(ids, []byte(fmt.Sprintf("p%d", i)))
			raw, err := enc.EncodeDocumentJSON([]byte(fmt.Sprintf(`{"_id":"p%d","score":%d,"active":%v}`, i, (i+1)*10, active)))
			if err != nil {
				t.Fatal(err)
			}
			docs = append(docs, raw)
		}
		if _, err := col.InsertBatchWithTemplateV1Encoder(ids, docs, enc); err != nil {
			t.Fatal(err)
		}

		res, err := col.QueryLateMaterialized(ctx, LateMaterializedQueryRequest{
			OrderBy: []SortSpec{{Field: "score", Desc: true, NullsLast: true}},
			Limit:   3,
		})
		if err != nil {
			t.Fatal(err)
		}
		if res.Stats.Route == LateMaterializationRouteIndexOrderEarlyStop {
			t.Fatalf("partial index must not use Route 1 when pred == nil")
		}
		// Top 3 scores are p5 (60, active=false), p4 (50, active=true), p3 (40, active=false).
		got := []string{string(res.Rows[0].ID), string(res.Rows[1].ID), string(res.Rows[2].ID)}
		want := []string{"p5", "p4", "p3"}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("partial index fallback rows = %v, want %v", got, want)
			}
		}
	})

	// (b) Multikey index must NOT be used for Route 1.
	t.Run("MultiKeyIndexRejected", func(t *testing.T) {
		meta := CollectionMeta{
			Name: "docs",
			Indexes: []IndexDefinition{
				{Name: "idx_tags", Field: "tags", ValueType: IndexValueString, MultiKey: true},
			},
		}
		_, ok := matchIndexOrderEarlyStop(meta, LateMaterializedQueryRequest{
			OrderBy: []SortSpec{{Field: "tags", Desc: false, NullsLast: true}},
			Limit:   5,
		})
		if ok {
			t.Fatal("multikey index must not match Route 1")
		}
	})

	// (c) BSONOrderedV2 forward scan with NullsLast: true must NOT use Route 1.
	t.Run("BSONOrderedV2ForwardNullsLastRejected", func(t *testing.T) {
		indexes := []IndexDefinition{
			{
				Name:      "idx_v2_score",
				ValueType: IndexValueBSONOrderedV2,
				Components: []IndexComponent{
					{Field: "score", Direction: IndexDirectionAscending},
				},
			},
		}
		_, col, cleanup := openTestTemplateV1Collection(t, t.TempDir(), treedb.ProfileCommandWALRelaxed, indexes)
		defer func() { _ = cleanup() }()

		enc := &TemplateV1Encoder{}
		dNull, _ := enc.EncodeDocumentJSON([]byte(`{"_id":"n0","score":null,"tag":"a"}`))
		d10, _ := enc.EncodeDocumentJSON([]byte(`{"_id":"n1","score":10,"tag":"b"}`))
		d20, _ := enc.EncodeDocumentJSON([]byte(`{"_id":"n2","score":20,"tag":"c"}`))
		if _, err := col.InsertBatchWithTemplateV1Encoder([][]byte{[]byte("n0"), []byte("n1"), []byte("n2")}, [][]byte{dNull, d10, d20}, enc); err != nil {
			t.Fatal(err)
		}

		res, err := col.QueryLateMaterialized(ctx, LateMaterializedQueryRequest{
			OrderBy: []SortSpec{{Field: "score", Desc: false, NullsLast: true}},
			Limit:   2,
		})
		if err != nil {
			t.Fatal(err)
		}
		if res.Stats.Route == LateMaterializationRouteIndexOrderEarlyStop {
			t.Fatal("BSONOrderedV2 forward scan with NullsLast=true must not use Route 1")
		}
		if len(res.Rows) != 2 || string(res.Rows[0].ID) != "n1" || string(res.Rows[1].ID) != "n2" {
			t.Fatalf("got %v, want [n1, n2] (null must be last)", res.Rows)
		}
	})

	// (d) Compound BSONOrderedV2 Eq + OrderBy(NullsLast: false): k==0 is NOT predicate-constrained.
	t.Run("CompoundEqOrderByNullsFirstRejected", func(t *testing.T) {
		meta := CollectionMeta{
			Name: "docs",
			Indexes: []IndexDefinition{
				{
					Name:      "idx_status_score",
					ValueType: IndexValueBSONOrderedV2,
					Components: []IndexComponent{
						{Field: "status", Direction: IndexDirectionAscending},
						{Field: "score", Direction: IndexDirectionDescending},
					},
				},
			},
		}
		_, ok := matchIndexOrderEarlyStop(meta, LateMaterializedQueryRequest{
			IndexPredicates: []IndexedScalarPredicate{
				{IndexName: "idx_status_score", Op: IndexedPredicateEq, Value: "active"},
			},
			OrderBy: []SortSpec{{Field: "score", Desc: true, NullsLast: false}},
			Limit:   5,
		})
		if ok {
			t.Fatal("compound Eq + OrderBy(NullsLast=false) must not treat score as predicate-constrained")
		}
	})

	// (e) Sparse/missing rows with pred == nil, NullsLast: true, Limit > indexed row count:
	// Route 1 must fall back to Route 3 so unindexed missing rows are NOT dropped.
	t.Run("MissingRowsFallbackWhenLimitExceedsIndexedCount", func(t *testing.T) {
		indexes := []IndexDefinition{
			{Name: "idx_score", Field: "score", ValueType: IndexValueInt64},
		}
		_, col, cleanup := openTestTemplateV1Collection(t, t.TempDir(), treedb.ProfileCommandWALRelaxed, indexes)
		defer func() { _ = cleanup() }()

		enc := &TemplateV1Encoder{}
		d1, _ := enc.EncodeDocumentJSON([]byte(`{"_id":"a1","score":100,"name":"has1"}`))
		d2, _ := enc.EncodeDocumentJSON([]byte(`{"_id":"a2","score":50,"name":"has2"}`))
		d3, _ := enc.EncodeDocumentJSON([]byte(`{"_id":"a3","name":"missing_score"}`))
		if _, err := col.InsertBatchWithTemplateV1Encoder([][]byte{[]byte("a1"), []byte("a2"), []byte("a3")}, [][]byte{d1, d2, d3}, enc); err != nil {
			t.Fatal(err)
		}

		// Limit 2 <= indexed count (2): Route 1 succeeds with [a1, a2].
		res2, err := col.QueryLateMaterialized(ctx, LateMaterializedQueryRequest{
			OrderBy: []SortSpec{{Field: "score", Desc: true, NullsLast: true}},
			Limit:   2,
		})
		if err != nil {
			t.Fatal(err)
		}
		if res2.Stats.Route != LateMaterializationRouteIndexOrderEarlyStop {
			t.Fatalf("Limit 2 route = %s, want %s", res2.Stats.Route, LateMaterializationRouteIndexOrderEarlyStop)
		}

		// Limit 5 > indexed count (2): Route 1 must fall back to Route 3 and include a3 at the end!
		res5, err := col.QueryLateMaterialized(ctx, LateMaterializedQueryRequest{
			OrderBy: []SortSpec{{Field: "score", Desc: true, NullsLast: true}},
			Limit:   5,
		})
		if err != nil {
			t.Fatal(err)
		}
		if res5.Stats.Route != LateMaterializationRouteParallelScanTopN {
			t.Fatalf("Limit 5 route = %s, want %s", res5.Stats.Route, LateMaterializationRouteParallelScanTopN)
		}
		if len(res5.Rows) != 3 || string(res5.Rows[0].ID) != "a1" || string(res5.Rows[1].ID) != "a2" || string(res5.Rows[2].ID) != "a3" {
			t.Fatalf("Limit 5 rows = %v, want [a1, a2, a3]", res5.Rows)
		}
	})
}

func TestLateMaterializationConcurrentMultiTemplateRace(t *testing.T) {
	_, col, cleanup := openTestTemplateV1Collection(t, t.TempDir(), treedb.ProfileCommandWALRelaxed, nil)
	defer func() { _ = cleanup() }()

	enc := &TemplateV1Encoder{}
	const numDocs = 128
	ids := make([][]byte, 0, numDocs)
	docs := make([][]byte, 0, numDocs)
	for i := 0; i < numDocs; i++ {
		schemaKind := i % 8
		ids = append(ids, []byte(fmt.Sprintf("doc_%03d", i)))
		raw, err := enc.EncodeDocumentJSON([]byte(fmt.Sprintf(
			`{"_id":"doc_%03d","score":%d,"active":true,"extra_schema_%d":"val_%d","pad":"%s"}`,
			i, i*10, schemaKind, i, strings.Repeat("x", 32),
		)))
		if err != nil {
			t.Fatal(err)
		}
		docs = append(docs, raw)
	}
	if _, err := col.InsertBatchWithTemplateV1Encoder(ids, docs, enc); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := col.QueryLateMaterialized(context.Background(), LateMaterializedQueryRequest{
				Filter: &ScalarFilterExpr{
					Leaf: &ScalarFilterLeaf{
						Field: "active",
						Op:    ScalarFilterOpEq,
						Value: ProjectedScalar{Kind: ProjectedScalarBool, Bool: true},
					},
				},
				OrderBy:       []SortSpec{{Field: "score", Desc: true, NullsLast: true}},
				Limit:         10,
				Workers:       8,
				ProjectFields: []string{"score"},
			})
			if err != nil {
				errCh <- err
				return
			}
			if len(res.Rows) != 10 || string(res.Rows[0].ID) != "doc_127" {
				errCh <- fmt.Errorf("unexpected top row: len=%d first=%q", len(res.Rows), res.Rows[0].ID)
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func TestLateMaterializationNaNOrderAndOverflowGuard(t *testing.T) {
	nan := ProjectedScalar{Kind: ProjectedScalarFloat64, Float64: math.NaN()}
	negInf := ProjectedScalar{Kind: ProjectedScalarFloat64, Float64: math.Inf(-1)}
	zero := ProjectedScalar{Kind: ProjectedScalarInt64, Int64: 0}
	one := ProjectedScalar{Kind: ProjectedScalarFloat64, Float64: 1.5}
	boolT := ProjectedScalar{Kind: ProjectedScalarBool, Bool: true}
	strA := ProjectedScalar{Kind: ProjectedScalarString, Bytes: []byte("a")}

	// Filter comparisons with NaN must be incomparable (ok == false).
	for _, other := range []ProjectedScalar{nan, negInf, zero, one} {
		if _, ok := compareComparableScalars(nan, other); ok {
			t.Fatalf("compareComparableScalars(NaN, %+v) returned ok=true, want false", other)
		}
		if _, ok := compareComparableScalars(other, nan); ok {
			t.Fatalf("compareComparableScalars(%+v, NaN) returned ok=true, want false", other)
		}
	}

	// Sort ordering must be a strict weak ordering: Bool < NaN < -Inf < 0 < 1.5 < "a".
	ordered := []ProjectedScalar{boolT, nan, negInf, zero, one, strA}
	specAsc := SortSpec{Field: "x", Desc: false, NullsLast: true}
	for i := range ordered {
		if c := compareSortScalars(ordered[i], ordered[i], specAsc); c != 0 {
			t.Fatalf("reflexivity failed for idx %d: got %d", i, c)
		}
		for j := i + 1; j < len(ordered); j++ {
			c1 := compareSortScalars(ordered[i], ordered[j], specAsc)
			c2 := compareSortScalars(ordered[j], ordered[i], specAsc)
			if c1 != -1 || c2 != 1 {
				t.Fatalf("order(%d,%d) = (%d,%d), want (-1,1)", i, j, c1, c2)
			}
		}
	}

	// Offset + Limit overflow guard.
	_, col, cleanup := openTestTemplateV1Collection(t, t.TempDir(), treedb.ProfileCommandWALRelaxed, nil)
	defer func() { _ = cleanup() }()
	_, err := col.QueryLateMaterialized(context.Background(), LateMaterializedQueryRequest{
		Offset: math.MaxInt,
		Limit:  1,
	})
	if err == nil {
		t.Fatal("expected overflow error for Offset=MaxInt, Limit=1")
	}
}

func TestLateMaterializationRoute1RejectsCompoundAndHeterogeneousBSONV2(t *testing.T) {
	ctx := context.Background()

	// 1. Compound index with trailing component must preserve _id tie-breaking.
	t.Run("CompoundTrailingComponentTieBreak", func(t *testing.T) {
		indexes := []IndexDefinition{
			{
				Name:      "idx_score_extra",
				ValueType: IndexValueBSONOrderedV2,
				Components: []IndexComponent{
					{Field: "score", Direction: IndexDirectionDescending},
					{Field: "extra", Direction: IndexDirectionAscending},
				},
			},
		}
		_, col, cleanup := openTestTemplateV1Collection(t, t.TempDir(), treedb.ProfileCommandWALRelaxed, indexes)
		defer func() { _ = cleanup() }()
		enc := &TemplateV1Encoder{}
		da, _ := enc.EncodeDocumentJSON([]byte(`{"_id":"a","score":10,"extra":2}`))
		dz, _ := enc.EncodeDocumentJSON([]byte(`{"_id":"z","score":10,"extra":1}`))
		if _, err := col.InsertBatchWithTemplateV1Encoder([][]byte{[]byte("a"), []byte("z")}, [][]byte{da, dz}, enc); err != nil {
			t.Fatal(err)
		}
		res, err := col.QueryLateMaterialized(ctx, LateMaterializedQueryRequest{
			OrderBy: []SortSpec{{Field: "score", Desc: true, NullsLast: true}},
			Limit:   1,
		})
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Rows) != 1 || string(res.Rows[0].ID) != "a" {
			t.Fatalf("got %v, want [a] (ascending _id tie-break)", res.Rows)
		}
	})

	// 2. Sparse compound index must not omit higher-scoring rows missing trailing field.
	t.Run("SparseCompoundDoesNotDropWinner", func(t *testing.T) {
		indexes := []IndexDefinition{
			{
				Name:      "idx_sparse_score_extra",
				ValueType: IndexValueBSONOrderedV2,
				Sparse:    true,
				Components: []IndexComponent{
					{Field: "score", Direction: IndexDirectionDescending},
					{Field: "extra", Direction: IndexDirectionAscending},
				},
			},
		}
		_, col, cleanup := openTestTemplateV1Collection(t, t.TempDir(), treedb.ProfileCommandWALRelaxed, indexes)
		defer func() { _ = cleanup() }()
		enc := &TemplateV1Encoder{}
		dHigh, _ := enc.EncodeDocumentJSON([]byte(`{"_id":"high","score":100}`))
		dLow, _ := enc.EncodeDocumentJSON([]byte(`{"_id":"low","score":1,"extra":0}`))
		if _, err := col.InsertBatchWithTemplateV1Encoder([][]byte{[]byte("high"), []byte("low")}, [][]byte{dHigh, dLow}, enc); err != nil {
			t.Fatal(err)
		}
		res, err := col.QueryLateMaterialized(ctx, LateMaterializedQueryRequest{
			OrderBy: []SortSpec{{Field: "score", Desc: true, NullsLast: true}},
			Limit:   1,
		})
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Rows) != 1 || string(res.Rows[0].ID) != "high" {
			t.Fatalf("got %v, want [high]", res.Rows)
		}
	})

	// 3. Single-field BSONOrderedV2 with mixed bool & number must match scalarSortRank.
	t.Run("HeterogeneousBSONV2TypeOrder", func(t *testing.T) {
		indexes := []IndexDefinition{
			{Name: "idx_mixed", Field: "v", ValueType: IndexValueBSONOrderedV2},
		}
		_, col, cleanup := openTestTemplateV1Collection(t, t.TempDir(), treedb.ProfileCommandWALRelaxed, indexes)
		defer func() { _ = cleanup() }()
		enc := &TemplateV1Encoder{}
		dt, _ := enc.EncodeDocumentJSON([]byte(`{"_id":"b_true","v":true}`))
		df, _ := enc.EncodeDocumentJSON([]byte(`{"_id":"b_false","v":false}`))
		dn, _ := enc.EncodeDocumentJSON([]byte(`{"_id":"num1","v":1}`))
		if _, err := col.InsertBatchWithTemplateV1Encoder([][]byte{[]byte("b_true"), []byte("b_false"), []byte("num1")}, [][]byte{dt, df, dn}, enc); err != nil {
			t.Fatal(err)
		}
		res, err := col.QueryLateMaterialized(ctx, LateMaterializedQueryRequest{
			OrderBy: []SortSpec{{Field: "v", Desc: true, NullsLast: true}},
			Limit:   1,
		})
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Rows) != 1 || string(res.Rows[0].ID) != "num1" {
			t.Fatalf("got %v, want [num1] (number > bool in scalarSortRank)", res.Rows)
		}
	})
}

func TestQueryRowsWithIndexesOrderedPreservesArrayResidualFilter(t *testing.T) {
	ctx := context.Background()
	indexes := []IndexDefinition{
		{Name: "idx_score", Field: "score", ValueType: IndexValueInt64},
	}
	_, col, cleanup := openTestTemplateV1Collection(t, t.TempDir(), treedb.ProfileCommandWALRelaxed, indexes)
	defer func() { _ = cleanup() }()

	enc := &TemplateV1Encoder{}
	d1, _ := enc.EncodeDocumentJSON([]byte(`{"_id":"d1","score":1,"tags":["yes","other"]}`))
	d2, _ := enc.EncodeDocumentJSON([]byte(`{"_id":"d2","score":5,"tags":["no"]}`))
	d3, _ := enc.EncodeDocumentJSON([]byte(`{"_id":"d3","score":3,"tags":["yes"]}`))
	if _, err := col.InsertBatchWithTemplateV1Encoder(
		[][]byte{[]byte("d1"), []byte("d2"), []byte("d3")},
		[][]byte{d1, d2, d3}, enc,
	); err != nil {
		t.Fatal(err)
	}

	res, err := col.QueryRowsWithIndexes(ctx, IndexedRowQueryRequest{
		Predicates: []IndexedScalarPredicate{
			{IndexName: "idx_score", Op: IndexedPredicateRange, Lower: IndexRangeBound{Value: int64(0), Inclusive: true}, Upper: IndexRangeBound{Unbounded: true}},
		},
		ResidualFilter: &IndexPartialFilter{
			Conditions: []IndexPartialCondition{
				{Field: "tags", Op: IndexPartialOpEq, Value: "yes"},
			},
		},
		ProjectFields: []string{"score"},
		OrderBy:       []SortSpec{{Field: "score", Desc: true, NullsLast: true}},
		Limit:         2,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Rows) != 2 || string(res.Rows[0].ID) != "d3" || string(res.Rows[1].ID) != "d1" {
		t.Fatalf("got %v, want [d3, d1]", res.Rows)
	}
	if len(res.Rows[0].Values) != 1 || res.Rows[0].Values[0].Int64 != 3 {
		t.Fatalf("unexpected projected values: %+v", res.Rows[0].Values)
	}
}

func TestLateMaterializationRoute1AllowArrayValuesAndExtendedJSON(t *testing.T) {
	ctx := context.Background()

	// 1. Collection-wide AllowArrayValuesInIndex must disable Route 1 early stop.
	t.Run("AllowArrayValuesInIndexRejected", func(t *testing.T) {
		opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, t.TempDir())
		opts.MemtableMode = "cow_btree"
		opts.FlushThreshold = 1 << 30
		opts.BackgroundCheckpointInterval = -1
		opts.BackgroundCheckpointIdleDuration = -1
		owner, err := treedb.Open(opts)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = owner.Close() }()
		d, err := owner.NativeSemanticBackend()
		if err != nil {
			t.Fatal(err)
		}
		mgr := NewCollectionManager(d)
		defer func() { _ = mgr.Close() }()
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name: "arr_docs",
			Options: CollectionOptions{
				DocumentFormat:          DocumentFormatJSON,
				AllowArrayValuesInIndex: true,
			},
			Indexes: []IndexDefinition{
				{Name: "idx_score", Field: "score", ValueType: IndexValueInt64},
			},
		}); err != nil {
			t.Fatal(err)
		}
		col, err := mgr.OpenCollection("arr_docs")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := col.InsertBatch(
			[][]byte{[]byte("a"), []byte("z")},
			[][]byte{[]byte(`{"_id":"a","score":[0]}`), []byte(`{"_id":"z","score":1}`)},
		); err != nil {
			t.Fatal(err)
		}
		res, err := col.QueryLateMaterialized(ctx, LateMaterializedQueryRequest{
			OrderBy: []SortSpec{{Field: "score", Desc: false, NullsLast: true}},
			Limit:   1,
		})
		if err != nil {
			t.Fatal(err)
		}
		if res.Stats.Route == LateMaterializationRouteIndexOrderEarlyStop {
			t.Fatal("AllowArrayValuesInIndex must not use Route 1 early stop")
		}
		if len(res.Rows) != 1 || string(res.Rows[0].ID) != "z" {
			t.Fatalf("got %v, want [z]", res.Rows)
		}
	})

	// 2. Extended JSON numeric objects normalize consistently across Route 1 and full-scan
	//    on native JSON, legacy JSON, and TemplateV1 collections (both Int64 and Double indexes).
	for _, mode := range []struct {
		name   string
		format DocumentFormat
		native bool
	}{
		{name: "NativeJSON", format: DocumentFormatJSON, native: true},
		{name: "LegacyJSON", format: DocumentFormatJSON, native: false},
		{name: "NativeTemplateV1", format: DocumentFormatTemplateV1, native: true},
	} {
		t.Run("ExtendedJSONNumericOrderEquivalence_"+mode.name, func(t *testing.T) {
			col, cleanup := openLateMatCollection(t, mode.format, mode.native, []IndexDefinition{
				{Name: "idx_score", Field: "score", ValueType: IndexValueInt64},
				{Name: "idx_ratio", Field: "ratio", ValueType: IndexValueDouble},
			})
			defer func() { _ = cleanup() }()
			ids := [][]byte{[]byte("a"), []byte("y"), []byte("z")}
			rawJSON := [][]byte{
				[]byte(`{"_id":"a","score":{"$numberLong":"1"},"ratio":{"$numberDouble":"1.5"}}`),
				[]byte(`{"_id":"y","score":2,"ratio":{"$numberInt":"2"}}`),
				[]byte(`{"_id":"z","score":3,"ratio":0.5}`),
			}
			if mode.format == DocumentFormatTemplateV1 {
				var enc TemplateV1Encoder
				docs := make([][]byte, len(rawJSON))
				for i, j := range rawJSON {
					var err error
					docs[i], err = enc.EncodeDocumentJSON(j)
					if err != nil {
						t.Fatal(err)
					}
				}
				if _, err := col.InsertBatchWithTemplateV1Encoder(ids, docs, &enc); err != nil {
					t.Fatal(err)
				}
			} else {
				if _, err := col.InsertBatch(ids, rawJSON); err != nil {
					t.Fatal(err)
				}
			}

			for _, tc := range []struct {
				name    string
				field   string
				desc    bool
				wantAll []string
			}{
				{name: "Int64Desc", field: "score", desc: true, wantAll: []string{"z", "y", "a"}},
				{name: "Int64Asc", field: "score", desc: false, wantAll: []string{"a", "y", "z"}},
				{name: "DoubleDesc", field: "ratio", desc: true, wantAll: []string{"y", "a", "z"}},
				{name: "DoubleAsc", field: "ratio", desc: false, wantAll: []string{"z", "a", "y"}},
			} {
				// Unlimited full-scan (Route 3)
				fullRes, err := col.QueryLateMaterialized(ctx, LateMaterializedQueryRequest{
					OrderBy: []SortSpec{{Field: tc.field, Desc: tc.desc, NullsLast: true}},
				})
				if err != nil {
					t.Fatalf("%s unlimited: %v", tc.name, err)
				}
				gotAll := make([]string, len(fullRes.Rows))
				for i, r := range fullRes.Rows {
					gotAll[i] = string(r.ID)
				}
				if fmt.Sprint(gotAll) != fmt.Sprint(tc.wantAll) {
					t.Fatalf("%s unlimited got %v, want %v", tc.name, gotAll, tc.wantAll)
				}

				// Limit 1 (Route 1 early-stop) must match unlimited winner.
				limRes, err := col.QueryLateMaterialized(ctx, LateMaterializedQueryRequest{
					OrderBy: []SortSpec{{Field: tc.field, Desc: tc.desc, NullsLast: true}},
					Limit:   1,
				})
				if err != nil {
					t.Fatalf("%s limit 1: %v", tc.name, err)
				}
				if limRes.Stats.Route != LateMaterializationRouteIndexOrderEarlyStop {
					t.Fatalf("%s limit 1 route=%q, want %q", tc.name, limRes.Stats.Route, LateMaterializationRouteIndexOrderEarlyStop)
				}
				if len(limRes.Rows) != 1 || string(limRes.Rows[0].ID) != tc.wantAll[0] {
					t.Fatalf("%s limit 1 got %v, want [%s]", tc.name, limRes.Rows, tc.wantAll[0])
				}
			}
		})
	}
}

func TestQueryRowsWithIndexesResidualOrderedExtendedJSONParity(t *testing.T) {
	ctx := context.Background()
	for _, mode := range []struct {
		name   string
		format DocumentFormat
		native bool
	}{
		{name: "NativeJSON", format: DocumentFormatJSON, native: true},
		{name: "LegacyJSON", format: DocumentFormatJSON, native: false},
		{name: "NativeTemplateV1", format: DocumentFormatTemplateV1, native: true},
	} {
		t.Run(mode.name, func(t *testing.T) {
			col, cleanup := openLateMatCollection(t, mode.format, mode.native, []IndexDefinition{
				{Name: "idx_score", Field: "score", ValueType: IndexValueInt64},
			})
			defer func() { _ = cleanup() }()
			ids := [][]byte{[]byte("a"), []byte("z")}
			rawJSON := [][]byte{
				[]byte(`{"_id":"a","score":{"$numberLong":"2"}}`),
				[]byte(`{"_id":"z","score":{"$numberLong":"1"}}`),
			}
			if mode.format == DocumentFormatTemplateV1 {
				var enc TemplateV1Encoder
				docs := make([][]byte, len(rawJSON))
				for i, j := range rawJSON {
					var err error
					docs[i], err = enc.EncodeDocumentJSON(j)
					if err != nil {
						t.Fatal(err)
					}
				}
				if _, err := col.InsertBatchWithTemplateV1Encoder(ids, docs, &enc); err != nil {
					t.Fatal(err)
				}
			} else {
				if _, err := col.InsertBatch(ids, rawJSON); err != nil {
					t.Fatal(err)
				}
			}

			pred := IndexedScalarPredicate{
				IndexName: "idx_score",
				Op:        IndexedPredicateRange,
				Lower:     IndexRangeBound{Value: int64(0), Inclusive: true},
				Upper:     IndexRangeBound{Value: int64(10), Inclusive: true},
			}
			baseRes, err := col.QueryRowsWithIndexes(ctx, IndexedRowQueryRequest{
				Predicates: []IndexedScalarPredicate{pred},
				OrderBy:    []SortSpec{{Field: "score", Desc: false, NullsLast: true}},
				Limit:      1,
			})
			if err != nil {
				t.Fatalf("non-residual QueryRowsWithIndexes: %v", err)
			}
			residualRes, err := col.QueryRowsWithIndexes(ctx, IndexedRowQueryRequest{
				Predicates: []IndexedScalarPredicate{pred},
				ResidualFilter: &IndexPartialFilter{
					Conditions: []IndexPartialCondition{{Field: "score", Op: "exists", Value: true}},
				},
				OrderBy: []SortSpec{{Field: "score", Desc: false, NullsLast: true}},
				Limit:   1,
			})
			if err != nil {
				t.Fatalf("residual QueryRowsWithIndexes: %v", err)
			}
			if len(baseRes.Rows) != 1 || string(baseRes.Rows[0].ID) != "z" {
				t.Fatalf("non-residual got %v, want [z]", baseRes.Rows)
			}
			if len(residualRes.Rows) != 1 || string(residualRes.Rows[0].ID) != "z" {
				t.Fatalf("residual got %v, want [z]", residualRes.Rows)
			}
		})
	}
}

func TestLateMaterializationAndIndexedQueryTypedReconstruction(t *testing.T) {
	ctx := context.Background()
	for _, native := range []bool{true, false} {
		modeName := "LegacyJSON"
		if native {
			modeName = "NativeJSON"
		}
		t.Run(modeName, func(t *testing.T) {
			opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, t.TempDir())
			opts.MemtableMode = "cow_btree"
			opts.FlushThreshold = 1 << 30
			opts.BackgroundCheckpointInterval = -1
			opts.BackgroundCheckpointIdleDuration = -1
			opts.MaxWALBytes = -1

			var mgr *CollectionManager
			var closeDB func() error
			if native {
				owner, err := treedb.Open(opts)
				if err != nil {
					t.Fatal(err)
				}
				d, err := owner.NativeSemanticBackend()
				if err != nil {
					_ = owner.Close()
					t.Fatal(err)
				}
				mgr = NewCollectionManager(d)
				closeDB = func() error { return errors.Join(mgr.Close(), owner.Close()) }
			} else {
				d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
				if err != nil {
					t.Fatal(err)
				}
				mgr = NewCollectionManager(d)
				closeDB = func() error { return errors.Join(mgr.Close(), cleanup()) }
			}
			defer func() { _ = closeDB() }()

			var meta CollectionMeta
			if err := json.Unmarshal([]byte(`{
				"name": "typed_recon_docs",
				"options": {
					"document_format": "json",
					"column_store": {
						"enabled": true,
						"retained_payload": "non-column",
						"retained_payload_encoding": "semantic-stream-v1",
						"columns": [
							{"name": "score", "path": "score", "value_type": "int64", "owner": "typed_row_asset"}
						]
					}
				}
			}`), &meta); err != nil {
				t.Fatal(err)
			}
			if _, err := mgr.CreateCollection(&meta); err != nil {
				t.Fatal(err)
			}
			col, err := mgr.OpenCollection(meta.Name)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := col.InsertBatch(
				[][]byte{[]byte("d1"), []byte("d2")},
				[][]byte{
					[]byte(`{"_id":"d1","score":42,"payload":"yes"}`),
					[]byte(`{"_id":"d2","score":10,"payload":"no"}`),
				},
			); err != nil {
				t.Fatal(err)
			}

			res1, err := col.QueryLateMaterialized(ctx, LateMaterializedQueryRequest{
				OrderBy:             []SortSpec{{Field: "score", Desc: true, NullsLast: true}},
				Limit:               1,
				ProjectFields:       []string{"score", "payload"},
				MaterializeFullDocs: true,
			})
			if err != nil {
				t.Fatalf("QueryLateMaterialized limit 1: %v", err)
			}
			if len(res1.Rows) != 1 || string(res1.Rows[0].ID) != "d1" {
				t.Fatalf("got %v, want [d1]", res1.Rows)
			}
			if res1.Rows[0].Values[0].Kind != ProjectedScalarInt64 || res1.Rows[0].Values[0].Int64 != 42 {
				t.Fatalf("score=%+v, want int64(42)", res1.Rows[0].Values[0])
			}
			if res1.Rows[0].Values[1].Kind != ProjectedScalarString || string(res1.Rows[0].Values[1].Bytes) != "yes" {
				t.Fatalf("payload=%+v, want string(yes)", res1.Rows[0].Values[1])
			}
			if !strings.Contains(string(res1.Rows[0].Document), `"score":42`) || !strings.Contains(string(res1.Rows[0].Document), `"payload":"yes"`) {
				t.Fatalf("reconstructed doc=%s, want score=42 & payload=yes", res1.Rows[0].Document)
			}
		})
	}
}

func TestLateMaterializationCodeRabbitHardening(t *testing.T) {
	ctx := context.Background()
	col, cleanup := openLateMatCollection(t, DocumentFormatJSON, true, []IndexDefinition{
		{Name: "idx_score", Field: "score", ValueType: IndexValueInt64},
	})
	defer func() { _ = cleanup() }()
	if _, err := col.InsertBatch(
		[][]byte{[]byte("a"), []byte("b"), []byte("c")},
		[][]byte{
			[]byte(`{"_id":"a","score":10}`),
			[]byte(`{"_id":"b","score":10}`),
			[]byte(`{"_id":"c","score":10}`),
		},
	); err != nil {
		t.Fatal(err)
	}

	badExists := FilterLeaf("score", ScalarFilterOpExists, ScalarString("yes"))
	if _, err := col.QueryLateMaterialized(ctx, LateMaterializedQueryRequest{Filter: &badExists}); err == nil {
		t.Fatal("expected error for non-bool ScalarFilterOpExists")
	}

	if _, err := col.QueryLateMaterialized(ctx, LateMaterializedQueryRequest{
		Offset:        100,
		ProjectFields: []string{"x..y"},
	}); err == nil {
		t.Fatal("expected error for invalid ProjectFields path even on empty page")
	}

	resMax, err := col.QueryLateMaterialized(ctx, LateMaterializedQueryRequest{
		OrderBy: []SortSpec{{Field: "score", Desc: true, NullsLast: true}},
		Limit:   math.MaxInt,
	})
	if err != nil {
		t.Fatalf("Limit math.MaxInt: %v", err)
	}
	if len(resMax.Rows) != 3 {
		t.Fatalf("got %d rows, want 3", len(resMax.Rows))
	}

	resTie, err := col.QueryLateMaterialized(ctx, LateMaterializedQueryRequest{
		OrderBy: []SortSpec{{Field: "score", Desc: true, NullsLast: true}},
		Limit:   1,
	})
	if err != nil {
		t.Fatalf("reverse tie-group: %v", err)
	}
	if len(resTie.Rows) != 1 || string(resTie.Rows[0].ID) != "a" {
		t.Fatalf("reverse tie-group got %v, want [a]", resTie.Rows)
	}
}
