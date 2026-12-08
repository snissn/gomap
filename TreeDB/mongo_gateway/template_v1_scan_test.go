package mongogateway

import (
	"bytes"
	"context"
	"fmt"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/mongo_gateway/wire"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func setupTemplateV1ScanTestServer(t testing.TB, count int) (*Server, *collections.Collection) {
	t.Helper()
	db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	srv := NewServer()
	srv.Collections = collections.NewCollectionManager(db)
	if _, err := srv.Collections.CreateCollection(&collections.CollectionMeta{
		Name: "testdb.items",
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatTemplateV1,
		},
	}); err != nil {
		t.Fatalf("create template-v1 collection: %v", err)
	}
	col, err := srv.Collections.OpenCollection("testdb.items")
	if err != nil {
		t.Fatalf("get template-v1 collection: %v", err)
	}

	docs := make([]bson.D, 0, count)
	for i := 0; i < count; i++ {
		region := "us-east"
		if i%3 == 1 {
			region = "eu-west"
		} else if i%3 == 2 {
			region = "ap-south"
		}
		tags := bson.A{"core", fmt.Sprintf("bucket-%02d", i%10)}
		if i%5 == 0 {
			tags = append(tags, "priority")
		}
		if i%7 == 0 {
			tags = append(tags, "canary")
		}
		events := bson.A{
			bson.D{{Key: "kind", Value: "click"}, {Key: "score", Value: int32(i % 20)}},
			bson.D{{Key: "kind", Value: "view"}, {Key: "score", Value: int32((i * 3) % 25)}},
		}
		if i%11 == 0 {
			events = append(events, bson.D{{Key: "kind", Value: "purchase"}, {Key: "score", Value: int32(90 + (i % 10))}})
		}
		doc := bson.D{
			{Key: "_id", Value: fmt.Sprintf("doc-%05d", i)},
			{Key: "seq", Value: int32(i)},
			{Key: "region", Value: region},
			{Key: "label", Value: fmt.Sprintf("Alpha-%04d", i)},
			{Key: "active", Value: i%2 == 0},
			{Key: "tags", Value: tags},
			{Key: "scores", Value: bson.A{int32(i % 10), int32(10 + (i % 15)), int32(20 + (i % 5))}},
			{Key: "events", Value: events},
		}
		if i%4 == 0 {
			doc = append(doc, bson.E{Key: "note", Value: fmt.Sprintf("memo-%d", i)})
		}
		docs = append(docs, doc)
	}

	// Insert in batches via the mongo_gateway insert command so documents are
	// stored identically to real Mongo wire traffic.
	const batchSize = 200
	for start := 0; start < len(docs); start += batchSize {
		end := start + batchSize
		if end > len(docs) {
			end = len(docs)
		}
		batch := make(bson.A, 0, end-start)
		for _, d := range docs[start:end] {
			batch = append(batch, d)
		}
		cmd, err := bson.Marshal(bson.D{
			{Key: "insert", Value: "items"},
			{Key: "$db", Value: "testdb"},
			{Key: "documents", Value: batch},
		})
		if err != nil {
			t.Fatalf("marshal insert: %v", err)
		}
		resp, err := srv.insertResponse(context.Background(), wire.Document(cmd), nil)
		if err != nil {
			t.Fatalf("insert batch: %v", err)
		}
		if okVal, ok := bson.Raw(resp).Lookup("ok").AsFloat64OK(); !ok || okVal != 1 {
			t.Fatalf("insert response not ok: %s", bson.Raw(resp).String())
		}
	}

	return srv, col
}

func docIDsFromResultSet(t testing.TB, docs []wire.Document) []string {
	t.Helper()
	out := make([]string, 0, len(docs))
	for _, doc := range docs {
		id, ok := bson.Raw(doc).Lookup("_id").StringValueOK()
		if !ok {
			t.Fatalf("document missing string _id: %s", bson.Raw(doc).String())
		}
		out = append(out, id)
	}
	return out
}

func TestTemplateV1ScanParityWithBSONPath(t *testing.T) {
	srv, col := setupTemplateV1ScanTestServer(t, 120)
	meta := col.MetaView()

	cases := []struct {
		name   string
		filter bson.D
		sort   bson.D
		skip   int32
		limit  int32
	}{
		{
			name: "tier2_elem_match_doc",
			filter: bson.D{
				{Key: "events", Value: bson.D{
					{Key: "$elemMatch", Value: bson.D{
						{Key: "kind", Value: "purchase"},
						{Key: "score", Value: bson.D{{Key: "$gte", Value: int32(95)}}},
					}},
				}},
			},
		},
		{
			name: "tier2_elem_match_scalar",
			filter: bson.D{
				{Key: "scores", Value: bson.D{
					{Key: "$elemMatch", Value: bson.D{
						{Key: "$gte", Value: int32(18)},
						{Key: "$lte", Value: int32(20)},
					}},
				}},
			},
		},
		{
			name: "tier2_type_size_all",
			filter: bson.D{
				{Key: "tags", Value: bson.D{
					{Key: "$type", Value: "array"},
					{Key: "$size", Value: int32(4)},
					{Key: "$all", Value: bson.A{"core", "priority", "canary"}},
				}},
			},
		},
		{
			name: "tier2_type_multi_and_mod",
			filter: bson.D{
				{Key: "seq", Value: bson.D{
					{Key: "$type", Value: bson.A{"int", "long"}},
					{Key: "$mod", Value: bson.A{int32(7), int32(3)}},
				}},
			},
		},
		{
			name: "tier2_or_negation",
			filter: bson.D{
				{Key: "$or", Value: bson.A{
					bson.D{{Key: "region", Value: "eu-west"}, {Key: "seq", Value: bson.D{{Key: "$not", Value: bson.D{{Key: "$lt", Value: int32(90)}}}}}},
					bson.D{{Key: "region", Value: "ap-south"}, {Key: "active", Value: true}},
				}},
			},
		},
		{
			name: "tier2_nor_and_exists",
			filter: bson.D{
				{Key: "note", Value: bson.D{{Key: "$exists", Value: true}}},
				{Key: "$nor", Value: bson.A{
					bson.D{{Key: "region", Value: "us-east"}},
					bson.D{{Key: "seq", Value: bson.D{{Key: "$lt", Value: int32(40)}}}},
				}},
			},
		},
		{
			name: "tier2_regex_ci",
			filter: bson.D{
				{Key: "label", Value: bson.D{
					{Key: "$regex", Value: "^alpha-00[23]"},
					{Key: "$options", Value: "i"},
				}},
			},
		},
		{
			name: "unsorted_skip_limit",
			filter: bson.D{
				{Key: "region", Value: bson.D{{Key: "$in", Value: bson.A{"us-east", "eu-west"}}}},
				{Key: "seq", Value: bson.D{{Key: "$gte", Value: int32(10)}}},
			},
			skip:  5,
			limit: 12,
		},
		{
			name: "sorted_skip_limit",
			filter: bson.D{
				{Key: "region", Value: "eu-west"},
			},
			sort:  bson.D{{Key: "seq", Value: int32(-1)}},
			skip:  3,
			limit: 10,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cmdDoc := bson.D{
				{Key: "find", Value: "items"},
				{Key: "$db", Value: "testdb"},
				{Key: "filter", Value: tc.filter},
			}
			if len(tc.sort) > 0 {
				cmdDoc = append(cmdDoc, bson.E{Key: "sort", Value: tc.sort})
			}
			if tc.skip > 0 {
				cmdDoc = append(cmdDoc, bson.E{Key: "skip", Value: tc.skip})
			}
			if tc.limit > 0 {
				cmdDoc = append(cmdDoc, bson.E{Key: "limit", Value: tc.limit})
			}
			rawCmd, err := bson.Marshal(cmdDoc)
			if err != nil {
				t.Fatalf("marshal find cmd: %v", err)
			}
			rawFilter, err := bson.Marshal(tc.filter)
			if err != nil {
				t.Fatalf("marshal filter: %v", err)
			}
			plan, err := parseFindPlan(wire.Document(rawCmd), wire.Document(rawFilter))
			if err != nil {
				t.Fatalf("parseFindPlan: %v", err)
			}
			plan.ctx = context.Background()

			fastRes, handled, err := srv.tryExecuteTemplateV1Find(col, meta, plan)
			if err != nil {
				t.Fatalf("tryExecuteTemplateV1Find: %v", err)
			}
			if !handled {
				t.Fatalf("expected tryExecuteTemplateV1Find to handle %s, fell back", tc.name)
			}

			view, err := col.OpenCollectionReadView()
			if err != nil {
				t.Fatalf("OpenCollectionReadView: %v", err)
			}
			defer func() { _ = view.Close() }()
			baseRes, err := srv.executeFindWithView(col, meta, view, plan)
			if err != nil {
				t.Fatalf("executeFindWithView: %v", err)
			}

			gotIDs := docIDsFromResultSet(t, fastRes.docs)
			wantIDs := docIDsFromResultSet(t, baseRes.docs)
			if len(gotIDs) != len(wantIDs) {
				t.Fatalf("result count mismatch: fast=%d baseline=%d (fast=%v baseline=%v)", len(gotIDs), len(wantIDs), gotIDs, wantIDs)
			}
			for i := range wantIDs {
				if gotIDs[i] != wantIDs[i] {
					t.Fatalf("id[%d] mismatch: fast=%q baseline=%q", i, gotIDs[i], wantIDs[i])
				}
				if !bytes.Equal(fastRes.docs[i], baseRes.docs[i]) {
					t.Fatalf("doc[%d] bytes mismatch:\nfast:     %s\nbaseline: %s", i, bson.Raw(fastRes.docs[i]).String(), bson.Raw(baseRes.docs[i]).String())
				}
			}
		})
	}
}

func BenchmarkTemplateV1Scan_Tier2Predicates(b *testing.B) {
	srv, col := setupTemplateV1ScanTestServer(b, 2000)
	meta := col.MetaView()

	queries := []struct {
		name   string
		filter bson.D
		limit  int32
	}{
		{
			name: "tier2_elem_match",
			filter: bson.D{
				{Key: "events", Value: bson.D{
					{Key: "$elemMatch", Value: bson.D{
						{Key: "kind", Value: "purchase"},
						{Key: "score", Value: bson.D{{Key: "$gte", Value: int32(95)}}},
					}},
				}},
			},
			limit: 50,
		},
		{
			name: "tier2_type_size_all",
			filter: bson.D{
				{Key: "tags", Value: bson.D{
					{Key: "$type", Value: "array"},
					{Key: "$size", Value: int32(4)},
					{Key: "$all", Value: bson.A{"core", "priority", "canary"}},
				}},
			},
			limit: 50,
		},
		{
			name: "tier2_or_negation",
			filter: bson.D{
				{Key: "$or", Value: bson.A{
					bson.D{{Key: "region", Value: "eu-west"}, {Key: "seq", Value: bson.D{{Key: "$not", Value: bson.D{{Key: "$lt", Value: int32(1900)}}}}}},
					bson.D{{Key: "region", Value: "ap-south"}, {Key: "seq", Value: bson.D{{Key: "$gte", Value: int32(1950)}}}},
				}},
			},
			limit: 50,
		},
	}

	for _, q := range queries {
		cmdBytes, err := bson.Marshal(bson.D{
			{Key: "find", Value: "items"},
			{Key: "$db", Value: "testdb"},
			{Key: "filter", Value: q.filter},
			{Key: "limit", Value: q.limit},
		})
		if err != nil {
			b.Fatalf("marshal %s: %v", q.name, err)
		}
		rawFilter, err := bson.Marshal(q.filter)
		if err != nil {
			b.Fatalf("marshal filter %s: %v", q.name, err)
		}
		plan, err := parseFindPlan(wire.Document(cmdBytes), wire.Document(rawFilter))
		if err != nil {
			b.Fatalf("parseFindPlan %s: %v", q.name, err)
		}
		plan.ctx = context.Background()

		b.Run(q.name+"/fast_template_v1", func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				res, ok, err := srv.tryExecuteTemplateV1Find(col, meta, plan)
				if err != nil || !ok || len(res.docs) == 0 {
					b.Fatalf("fast path failed: ok=%v len=%d err=%v", ok, len(res.docs), err)
				}
			}
		})

		b.Run(q.name+"/baseline_bson_transcode", func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				view, err := col.OpenCollectionReadView()
				if err != nil {
					b.Fatalf("open view: %v", err)
				}
				res, err := srv.executeFindWithView(col, meta, view, plan)
				_ = view.Close()
				if err != nil || len(res.docs) == 0 {
					b.Fatalf("baseline path failed: len=%d err=%v", len(res.docs), err)
				}
			}
		})
	}
}
