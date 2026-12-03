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
