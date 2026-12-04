package collections

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

func openTestCollectionManagerForTier1(t testing.TB, native bool) (*CollectionManager, func()) {
	t.Helper()
	if !native {
		db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
		if err != nil {
			t.Fatalf("open legacy db: %v", err)
		}
		mgr := NewCollectionManager(db)
		return mgr, func() {
			_ = mgr.Close()
			_ = db.Close()
		}
	}
	opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, t.TempDir())
	opts.ValueLog.PointerThreshold = 128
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
	return mgr, func() {
		_ = mgr.Close()
		_ = owner.Close()
	}
}

func encodeTestDocForFormat(t testing.TB, format DocumentFormat, jsonText string) []byte {
	t.Helper()
	switch format {
	case DocumentFormatTemplateV1:
		out, err := EncodeTemplateV1DocumentJSON([]byte(jsonText))
		if err != nil {
			t.Fatalf("EncodeTemplateV1DocumentJSON: %v", err)
		}
		return out
	case DocumentFormatBSON:
		var doc bson.D
		if err := bson.UnmarshalExtJSON([]byte(jsonText), false, &doc); err != nil {
			t.Fatalf("UnmarshalExtJSON: %v", err)
		}
		raw, err := bson.Marshal(doc)
		if err != nil {
			t.Fatalf("bson.Marshal: %v", err)
		}
		return raw
	default:
		return []byte(jsonText)
	}
}

func decodeTestDocToMap(t testing.TB, c *Collection, format DocumentFormat, raw []byte) map[string]any {
	t.Helper()
	var jsonBytes []byte
	switch format {
	case DocumentFormatTemplateV1:
		if len(raw) > 0 && raw[0] == '{' {
			jsonBytes = raw
		} else {
			mat, err := c.NewStoredDocumentJSONMaterializer()
			if err != nil {
				t.Fatalf("NewStoredDocumentJSONMaterializer: %v", err)
			}
			defer func() { _ = mat.Close() }()
			jsonBytes, err = mat.MaterializeJSONInto(nil, raw)
			if err != nil {
				t.Fatalf("MaterializeJSONInto: %v", err)
			}
		}
	case DocumentFormatBSON:
		var err error
		jsonBytes, err = bson.MarshalExtJSON(bson.Raw(raw), false, false)
		if err != nil {
			t.Fatalf("MarshalExtJSON: %v", err)
		}
	default:
		jsonBytes = raw
	}
	var m map[string]any
	if err := json.Unmarshal(jsonBytes, &m); err != nil {
		t.Fatalf("json.Unmarshal(%q): %v", string(jsonBytes), err)
	}
	return m
}

func TestDocumentMutationAllOperatorsMultiFormat(t *testing.T) {
	formats := []DocumentFormat{DocumentFormatTemplateV1, DocumentFormatBSON, DocumentFormatJSON}
	for _, native := range []bool{false, true} {
		mode := "legacy"
		if native {
			mode = "cow"
		}
		for _, format := range formats {
			t.Run(mode+"_"+string(format), func(t *testing.T) {
				mgr, cleanup := openTestCollectionManagerForTier1(t, native)
				defer cleanup()

				meta := &CollectionMeta{
					Name:    "items",
					Options: CollectionOptions{DocumentFormat: format},
					Indexes: []IndexDefinition{
						{Name: "age_1", Field: "age", ValueType: IndexValueBSONOrderedV2},
						{Name: "group_1", Field: "group", ValueType: IndexValueBSONOrderedV2},
					},
				}
				if _, err := mgr.CreateCollection(meta); err != nil {
					t.Fatalf("CreateCollection: %v", err)
				}
				c, err := mgr.OpenCollection("items")
				if err != nil {
					t.Fatalf("OpenCollection: %v", err)
				}

				doc := encodeTestDocForFormat(t, format, `{"_id":"u1","age":20,"score":10,"low":50,"high":10,"group":"a","obsolete":"bye","oldname":"moved","tags":["x","y","z"]}`)
				if _, err := c.Insert([]byte("u1"), doc); err != nil {
					t.Fatalf("Insert: %v", err)
				}

				fixedNow := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)

				// 1. Scalar operators: $set, $unset, $inc, $min, $max, $mul, $currentDate
				res, err := c.MutateDocument([]byte("u1"), DocumentMutation{
					Now: fixedNow,
					Ops: []FieldMutation{
						{Op: FieldOpSet, Path: "group", Value: FieldString("b")},
						{Op: FieldOpUnset, Path: "obsolete"},
						{Op: FieldOpInc, Path: "age", Value: FieldInt64(5)},
						{Op: FieldOpMul, Path: "score", Value: FieldInt64(3)},
						{Op: FieldOpMin, Path: "low", Value: FieldInt64(25)},
						{Op: FieldOpMax, Path: "high", Value: FieldInt64(42)},
						{Op: FieldOpCurrentDate, Path: "updated_at"},
					},
				}, MutateOptions{})
				if err != nil {
					t.Fatalf("MutateDocument scalar ops: %v", err)
				}
				if res.MatchedCount != 1 || res.ModifiedCount != 1 {
					t.Fatalf("scalar mutate res=%+v, want matched=1 modified=1", res)
				}
				raw, err := c.Get([]byte("u1"))
				if err != nil {
					t.Fatalf("Get u1: %v", err)
				}
				m := decodeTestDocToMap(t, c, format, raw)
				if m["group"] != "b" {
					t.Fatalf("group=%v, want b", m["group"])
				}
				if _, exists := m["obsolete"]; exists {
					t.Fatalf("obsolete should be unset, got %v", m["obsolete"])
				}
				if m["age"] != float64(25) {
					t.Fatalf("age=%v, want 25", m["age"])
				}
				if m["score"] != float64(30) {
					t.Fatalf("score=%v, want 30", m["score"])
				}
				if m["low"] != float64(25) {
					t.Fatalf("low=%v, want 25", m["low"])
				}
				if m["high"] != float64(42) {
					t.Fatalf("high=%v, want 42", m["high"])
				}
				if m["updated_at"] == nil {
					t.Fatalf("expected updated_at to be set")
				}

				// 2. Extended operators: $rename, $push ($each/$slice/$position), $addToSet, $pop, $pull, $pullAll
				sliceKeep := 3
				pos := 0
				res, err = c.MutateDocument([]byte("u1"), DocumentMutation{
					Ops: []FieldMutation{
						{Op: FieldOpRename, Path: "oldname", TargetPath: "newname"},
						{Op: FieldOpPush, Path: "tags", HasEach: true, Values: []FieldValue{FieldString("w")}, Position: &pos, Slice: &sliceKeep},
					},
				}, MutateOptions{})
				if err != nil || res.ModifiedCount != 1 {
					t.Fatalf("rename+push res=%+v err=%v", res, err)
				}
				raw, _ = c.Get([]byte("u1"))
				m = decodeTestDocToMap(t, c, format, raw)
				if _, ok := m["oldname"]; ok || m["newname"] != "moved" {
					t.Fatalf("rename failed: oldname=%v newname=%v", m["oldname"], m["newname"])
				}
				tags := m["tags"].([]any)
				if len(tags) != 3 || tags[0] != "w" || tags[1] != "x" || tags[2] != "y" {
					t.Fatalf("tags after push/position/slice=%v, want [w x y]", tags)
				}

				// $addToSet (dedup), $pop (last), $pull, $pullAll
				_, err = c.MutateDocument([]byte("u1"), DocumentMutation{
					Ops: []FieldMutation{
						{Op: FieldOpAddToSet, Path: "tags", HasEach: true, Values: []FieldValue{FieldString("x"), FieldString("new1"), FieldString("new2")}},
						{Op: FieldOpPop, Path: "tags", PopDirection: 1},
						{Op: FieldOpPull, Path: "tags", Value: FieldString("w")},
						{Op: FieldOpPullAll, Path: "tags", Values: []FieldValue{FieldString("y")}},
					},
				}, MutateOptions{})
				if err != nil {
					t.Fatalf("array ops: %v", err)
				}
				raw, _ = c.Get([]byte("u1"))
				m = decodeTestDocToMap(t, c, format, raw)
				tags = m["tags"].([]any)
				if len(tags) != 2 || tags[0] != "x" || tags[1] != "new1" {
					t.Fatalf("tags after addToSet/pop/pull/pullAll=%v, want [x new1]", tags)
				}

				// 3. Upsert with $setOnInsert
				idVal := FieldString("u2")
				res, err = c.MutateDocument([]byte("u2"), DocumentMutation{
					Ops: []FieldMutation{
						{Op: FieldOpSetOnInsert, Path: "created_by", Value: FieldString("upsert")},
						{Op: FieldOpSet, Path: "group", Value: FieldString("c")},
						{Op: FieldOpInc, Path: "age", Value: FieldInt64(18)},
					},
				}, MutateOptions{Upsert: true, UpsertIDValue: &idVal})
				if err != nil {
					t.Fatalf("Upsert MutateDocument: %v", err)
				}
				if !res.Upserted || string(res.UpsertedID) != "u2" {
					t.Fatalf("Upsert res=%+v, want Upserted=true UpsertedID=u2", res)
				}
				raw, _ = c.Get([]byte("u2"))
				m = decodeTestDocToMap(t, c, format, raw)
				if m["created_by"] != "upsert" || m["group"] != "c" || m["age"] != float64(18) {
					t.Fatalf("upserted doc=%v", m)
				}

				// 4. Pure $setOnInsert on existing doc must be no-op (matched=1, modified=0).
				res, err = c.MutateDocument([]byte("u2"), DocumentMutation{
					Ops: []FieldMutation{
						{Op: FieldOpSetOnInsert, Path: "created_by", Value: FieldString("should_not_overwrite")},
					},
				}, MutateOptions{Upsert: true, UpsertIDValue: &idVal})
				if err != nil || res.MatchedCount != 1 || res.ModifiedCount != 0 || res.Upserted {
					t.Fatalf("pure $setOnInsert on existing doc res=%+v err=%v", res, err)
				}
			})
		}
	}
}

func TestMutateDeleteFindAndModifyAndCoveringMultiFormat(t *testing.T) {
	ctx := context.Background()
	formats := []DocumentFormat{DocumentFormatTemplateV1, DocumentFormatBSON, DocumentFormatJSON}
	for _, native := range []bool{false, true} {
		mode := "legacy"
		if native {
			mode = "cow"
		}
		for _, format := range formats {
			t.Run(mode+"_"+string(format), func(t *testing.T) {
				mgr, cleanup := openTestCollectionManagerForTier1(t, native)
				defer cleanup()

				meta := &CollectionMeta{
					Name:    "users",
					Options: CollectionOptions{DocumentFormat: format},
					Indexes: []IndexDefinition{
						{Name: "age_1", Field: "age", ValueType: IndexValueBSONOrderedV2},
						{Name: "dept_1", Field: "dept", ValueType: IndexValueBSONOrderedV2},
					},
				}
				if _, err := mgr.CreateCollection(meta); err != nil {
					t.Fatalf("CreateCollection: %v", err)
				}
				c, err := mgr.OpenCollection("users")
				if err != nil {
					t.Fatalf("OpenCollection: %v", err)
				}

				seed := []struct {
					id   string
					json string
				}{
					{"u1", `{"_id":"u1","dept":"eng","age":25,"rank":10}`},
					{"u2", `{"_id":"u2","dept":"eng","age":30,"rank":30}`},
					{"u3", `{"_id":"u3","dept":"sales","age":35,"rank":20}`},
					{"u4", `{"_id":"u4","dept":"ops","age":40,"rank":40}`},
				}
				for _, s := range seed {
					if _, err := c.Insert([]byte(s.id), encodeTestDocForFormat(t, format, s.json)); err != nil {
						t.Fatalf("Insert %s: %v", s.id, err)
					}
				}

				// EstimatedDocumentCount
				est, err := c.EstimatedDocumentCount()
				if err != nil || est != 4 {
					t.Fatalf("EstimatedDocumentCount=(%d, %v), want (4, nil)", est, err)
				}

				// Covering CountDocuments on indexed equality filter (PrimaryDocsRead == 0)
				cntRes, err := c.CountDocuments(ctx, DocumentFilter{
					Predicates: []FieldPredicate{{Field: "dept", Op: FilterOpEq, Value: FieldString("eng")}},
				}, CountOptions{})
				if err != nil {
					t.Fatalf("CountDocuments covering: %v", err)
				}
				if cntRes.Count != 2 || !cntRes.Covering || cntRes.PrimaryDocsRead != 0 {
					t.Fatalf("CountDocuments covering=%+v, want count=2 covering=true primaryDocsRead=0", cntRes)
				}

				// Covering Distinct on indexed field (PrimaryDocsRead == 0)
				distRes, err := c.Distinct(ctx, "dept", DocumentFilter{}, DistinctOptions{})
				if err != nil {
					t.Fatalf("Distinct covering: %v", err)
				}
				if len(distRes.Values) != 3 || !distRes.Covering || distRes.PrimaryDocsRead != 0 {
					t.Fatalf("Distinct covering=%+v, want 3 values covering=true primaryDocsRead=0", distRes)
				}

				// MutateByFilter (Multi=true) on indexed filter
				mutRes, err := c.MutateByFilter(ctx, DocumentFilter{
					Predicates: []FieldPredicate{{Field: "dept", Op: FilterOpEq, Value: FieldString("eng")}},
				}, DocumentMutation{
					Ops: []FieldMutation{{Op: FieldOpInc, Path: "age", Value: FieldInt64(1)}},
				}, MutateByFilterOptions{Multi: true})
				if err != nil || mutRes.MatchedCount != 2 || mutRes.ModifiedCount != 2 {
					t.Fatalf("MutateByFilter res=%+v err=%v, want matched=2 modified=2", mutRes, err)
				}

				// FindAndModify with indexed sort desc + ReturnNew + projection
				famMut := DocumentMutation{Ops: []FieldMutation{{Op: FieldOpInc, Path: "age", Value: FieldInt64(5)}}}
				famRes, err := c.FindAndModify(ctx, FindAndModifyRequest{
					Filter:    DocumentFilter{Predicates: []FieldPredicate{{Field: "dept", Op: FilterOpEq, Value: FieldString("eng")}}},
					Sort:      &FindAndModifySort{Field: "age", Descending: true},
					Mutation:  &famMut,
					ReturnNew: true,
					Fields:    []string{"age", "dept"},
				})
				if err != nil || !famRes.Found {
					t.Fatalf("FindAndModify indexed sort res=%+v err=%v", famRes, err)
				}
				m := decodeTestDocToMap(t, c, format, famRes.Document)
				if m["_id"] != "u2" || m["age"] != float64(36) {
					t.Fatalf("FindAndModify indexed sort doc=%v, want _id=u2 age=36", m)
				}

				// FindAndModify MaxResponseBytes pre-commit abort must NOT mutate the doc.
				_, err = c.FindAndModify(ctx, FindAndModifyRequest{
					Filter:           DocumentFilter{Predicates: []FieldPredicate{{Field: "dept", Op: FilterOpEq, Value: FieldString("sales")}}},
					Mutation:         &famMut,
					ReturnNew:        true,
					MaxResponseBytes: 1,
				})
				if !errors.Is(err, ErrResponseTooLarge) {
					t.Fatalf("expected ErrResponseTooLarge, got %v", err)
				}
				rawU3, _ := c.Get([]byte("u3"))
				if decodeTestDocToMap(t, c, format, rawU3)["age"] != float64(35) {
					t.Fatalf("u3 was mutated despite ErrResponseTooLarge")
				}

				// FindAndModify Remove with unindexed top-1 sort (rank desc -> u4 has rank=40)
				remRes, err := c.FindAndModify(ctx, FindAndModifyRequest{
					Sort:   &FindAndModifySort{Field: "rank", Descending: true},
					Remove: true,
				})
				if err != nil || !remRes.Found {
					t.Fatalf("FindAndModify remove+sort res=%+v err=%v", remRes, err)
				}
				if decodeTestDocToMap(t, c, format, remRes.Document)["_id"] != "u4" {
					t.Fatalf("expected u4 removed, got %v", decodeTestDocToMap(t, c, format, remRes.Document))
				}
				if got, _ := c.Get([]byte("u4")); len(got) != 0 {
					t.Fatalf("expected u4 deleted from storage")
				}

				// DeleteByFilter (Multi=true)
				delN, err := c.DeleteByFilter(ctx, DocumentFilter{
					Predicates: []FieldPredicate{{Field: "dept", Op: FilterOpEq, Value: FieldString("eng")}},
				}, DeleteByFilterOptions{Multi: true})
				if err != nil || delN != 2 {
					t.Fatalf("DeleteByFilter=(%d, %v), want (2, nil)", delN, err)
				}
				est, _ = c.EstimatedDocumentCount()
				if est != 1 {
					t.Fatalf("expected 1 remaining doc (u3), got %d", est)
				}
			})
		}
	}
}

func TestMutateByFilterPartialIndexMatchCountAndUpsert(t *testing.T) {
	ctx := context.Background()
	formats := []DocumentFormat{DocumentFormatTemplateV1, DocumentFormatBSON, DocumentFormatJSON}
	for _, native := range []bool{false, true} {
		modeName := "legacy"
		if native {
			modeName = "cow"
		}
		for _, format := range formats {
			t.Run(modeName+"/"+string(format), func(t *testing.T) {
				mgr, cleanup := openTestCollectionManagerForTier1(t, native)
				defer cleanup()
				if _, err := mgr.CreateCollection(&CollectionMeta{
					Name: "items",
					Options: CollectionOptions{
						DocumentFormat: format,
					},
					Indexes: []IndexDefinition{
						{Name: "idx_a", Field: "a", ValueType: IndexValueInt64},
					},
				}); err != nil {
					t.Fatalf("CreateCollection: %v", err)
				}
				c, err := mgr.OpenCollection("items")
				if err != nil {
					t.Fatalf("OpenCollection: %v", err)
				}
				if _, err := c.Insert([]byte("d1"), encodeTestDocForFormat(t, format, `{"_id":"d1","a":1,"b":0}`)); err != nil {
					t.Fatalf("insert d1: %v", err)
				}

				filter := DocumentFilter{
					Predicates: []FieldPredicate{
						{Field: "a", Op: FilterOpEq, Value: FieldInt64(1)},
						{Field: "b", Op: FilterOpEq, Value: FieldInt64(2)},
					},
				}
				mut := DocumentMutation{
					Ops: []FieldMutation{{Op: FieldOpSet, Path: "touched", Value: FieldBool(true)}},
				}

				// Without upsert: index narrows to d1 (a==1), callback rejects b==2 -> MatchedCount must be 0.
				res, err := c.MutateByFilter(ctx, filter, mut, MutateByFilterOptions{Multi: true})
				if err != nil {
					t.Fatalf("MutateByFilter no-upsert: %v", err)
				}
				if res.MatchedCount != 0 || res.ModifiedCount != 0 || res.Upserted {
					t.Fatalf("MutateByFilter no-upsert=%+v, want all zeros", res)
				}

				// With upsert: since 0 docs matched the full filter, must insert d2.
				uid := FieldString("d2")
				resUpsert, err := c.MutateByFilter(ctx, filter, mut, MutateByFilterOptions{
					Multi:         true,
					Upsert:        true,
					UpsertID:      []byte("d2"),
					UpsertIDValue: &uid,
				})
				if err != nil {
					t.Fatalf("MutateByFilter upsert: %v", err)
				}
				if resUpsert.MatchedCount != 0 || !resUpsert.Upserted {
					t.Fatalf("MutateByFilter upsert=%+v, want matched=0 upserted=true", resUpsert)
				}
				rawD2, err := c.Get([]byte("d2"))
				if err != nil || len(rawD2) == 0 {
					t.Fatalf("expected upserted d2 to exist, err=%v", err)
				}
				m2 := decodeTestDocToMap(t, c, format, rawD2)
				if m2["a"] != float64(1) || m2["b"] != float64(2) || m2["touched"] != true {
					t.Fatalf("upserted d2=%v, want a=1 b=2 touched=true", m2)
				}
			})
		}
	}
}

func TestCoveringBoundIntersectionAndContradictions(t *testing.T) {
	ctx := context.Background()
	for _, native := range []bool{false, true} {
		modeName := "legacy"
		if native {
			modeName = "cow"
		}
		t.Run(modeName, func(t *testing.T) {
			mgr, cleanup := openTestCollectionManagerForTier1(t, native)
			defer cleanup()
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name: "scores",
				Options: CollectionOptions{
					DocumentFormat: DocumentFormatBSON,
				},
				Indexes: []IndexDefinition{
					{Name: "idx_score", Field: "score", ValueType: IndexValueInt64},
					{
						Name:      "idx_dept_role",
						ValueType: IndexValueBSONOrderedV2,
						Components: []IndexComponent{
							{Field: "dept", Direction: 1},
							{Field: "role", Direction: 1},
						},
					},
				},
			}); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			c, err := mgr.OpenCollection("scores")
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}
			for _, row := range []struct {
				id    string
				score int
				dept  string
				role  string
			}{
				{"s1", 10, "eng", "ic"},
				{"s2", 20, "eng", "lead"},
				{"s3", 30, "sales", "ae"},
				{"s4", 40, "sales", "vp"},
			} {
				raw := encodeTestDocForFormat(t, DocumentFormatBSON, fmt.Sprintf(`{"_id":%q,"score":%d,"dept":%q,"role":%q}`, row.id, row.score, row.dept, row.role))
				if _, err := c.Insert([]byte(row.id), raw); err != nil {
					t.Fatalf("insert %s: %v", row.id, err)
				}
			}

			// Contradictory equality: score == 20 AND score == 10 -> 0 count, 0 distinct.
			contra := DocumentFilter{
				Predicates: []FieldPredicate{
					{Field: "score", Op: FilterOpEq, Value: FieldInt64(20)},
					{Field: "score", Op: FilterOpEq, Value: FieldInt64(10)},
				},
			}
			cnt, err := c.CountDocuments(ctx, contra, CountOptions{})
			if err != nil || cnt.Count != 0 || !cnt.Covering || cnt.PrimaryDocsRead != 0 {
				t.Fatalf("contradictory count=%+v err=%v, want count=0 covering=true primary=0", cnt, err)
			}
			dist, err := c.Distinct(ctx, "score", contra, DistinctOptions{})
			if err != nil || len(dist.Values) != 0 || !dist.Covering || dist.PrimaryDocsRead != 0 {
				t.Fatalf("contradictory distinct=%+v err=%v, want empty covering=true primary=0", dist, err)
			}

			// Repeated lower bounds in both orders: score > 20 AND score > 10 == score > 10 AND score > 20 == 2 (30, 40).
			for _, preds := range [][]FieldPredicate{
				{{Field: "score", Op: FilterOpGt, Value: FieldInt64(20)}, {Field: "score", Op: FilterOpGt, Value: FieldInt64(10)}},
				{{Field: "score", Op: FilterOpGt, Value: FieldInt64(10)}, {Field: "score", Op: FilterOpGt, Value: FieldInt64(20)}},
				{{Field: "score", Op: FilterOpGte, Value: FieldInt64(20)}, {Field: "score", Op: FilterOpGt, Value: FieldInt64(20)}},
			} {
				cnt, err := c.CountDocuments(ctx, DocumentFilter{Predicates: preds}, CountOptions{})
				if err != nil || cnt.Count != 2 || !cnt.Covering || cnt.PrimaryDocsRead != 0 {
					t.Fatalf("intersected lower count=%+v err=%v, want count=2 covering=true primary=0", cnt, err)
				}
			}

			// Repeated upper bounds: score <= 20 AND score < 30 -> 2 (10, 20); score < 20 AND score <= 20 -> 1 (10).
			cnt, err = c.CountDocuments(ctx, DocumentFilter{
				Predicates: []FieldPredicate{
					{Field: "score", Op: FilterOpLt, Value: FieldInt64(20)},
					{Field: "score", Op: FilterOpLte, Value: FieldInt64(20)},
				},
			}, CountOptions{})
			if err != nil || cnt.Count != 1 || !cnt.Covering || cnt.PrimaryDocsRead != 0 {
				t.Fatalf("intersected upper count=%+v err=%v, want count=1 covering=true primary=0", cnt, err)
			}

			// Disjoint range: score > 30 AND score < 10 -> 0.
			cnt, err = c.CountDocuments(ctx, DocumentFilter{
				Predicates: []FieldPredicate{
					{Field: "score", Op: FilterOpGt, Value: FieldInt64(30)},
					{Field: "score", Op: FilterOpLt, Value: FieldInt64(10)},
				},
			}, CountOptions{})
			if err != nil || cnt.Count != 0 || !cnt.Covering || cnt.PrimaryDocsRead != 0 {
				t.Fatalf("disjoint range count=%+v err=%v, want count=0 covering=true primary=0", cnt, err)
			}

			// Compound distinct with contradictory prefix: dept == "eng" AND dept == "sales" -> empty.
			dist, err = c.Distinct(ctx, "role", DocumentFilter{
				Predicates: []FieldPredicate{
					{Field: "dept", Op: FilterOpEq, Value: FieldString("eng")},
					{Field: "dept", Op: FilterOpEq, Value: FieldString("sales")},
				},
			}, DistinctOptions{})
			if err != nil || len(dist.Values) != 0 || !dist.Covering || dist.PrimaryDocsRead != 0 {
				t.Fatalf("compound contradictory distinct=%+v err=%v, want empty covering=true primary=0", dist, err)
			}

			// Distinct with legacy typed index + explicit null must fall back and include null.
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name:    "distinct_null",
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
				Indexes: []IndexDefinition{{Name: "idx_a", Field: "a", ValueType: IndexValueInt64}},
			}); err != nil {
				t.Fatalf("CreateCollection distinct_null: %v", err)
			}
			dn, err := mgr.OpenCollection("distinct_null")
			if err != nil {
				t.Fatalf("OpenCollection distinct_null: %v", err)
			}
			if _, err := dn.Insert([]byte("n1"), []byte(`{"_id":"n1","a":null}`)); err != nil {
				t.Fatalf("insert n1: %v", err)
			}
			if _, err := dn.Insert([]byte("n2"), []byte(`{"_id":"n2","a":15}`)); err != nil {
				t.Fatalf("insert n2: %v", err)
			}
			distNull, err := dn.Distinct(ctx, "a", DocumentFilter{}, DistinctOptions{})
			if err != nil || len(distNull.Values) != 2 {
				t.Fatalf("Distinct with legacy typed index + null = %+v err=%v, want 2 values (null and 15)", distNull, err)
			}

			// Distinct with BSONOrderedV2 index, missing-field doc, and Limit=1 must return 15 (not empty).
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name:    "distinct_missing_limit",
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
				Indexes: []IndexDefinition{{Name: "idx_a", Field: "a", ValueType: IndexValueBSONOrderedV2}},
			}); err != nil {
				t.Fatalf("CreateCollection distinct_missing_limit: %v", err)
			}
			dm, err := mgr.OpenCollection("distinct_missing_limit")
			if err != nil {
				t.Fatalf("OpenCollection distinct_missing_limit: %v", err)
			}
			if _, err := dm.Insert([]byte("m1"), []byte(`{"_id":"m1"}`)); err != nil {
				t.Fatalf("insert m1: %v", err)
			}
			if _, err := dm.Insert([]byte("m2"), []byte(`{"_id":"m2","a":15}`)); err != nil {
				t.Fatalf("insert m2: %v", err)
			}
			distLim, err := dm.Distinct(ctx, "a", DocumentFilter{}, DistinctOptions{Limit: 1})
			if err != nil || len(distLim.Values) != 1 || !distLim.Covering || distLim.PrimaryDocsRead != 0 {
				t.Fatalf("Distinct with missing field + Limit=1 = %+v err=%v, want 1 value covering=true primary=0", distLim, err)
			}
		})
	}
}

func TestFindAndModifySortedScanLimitBlocksUpsert(t *testing.T) {
	ctx := context.Background()
	mgr, cleanup := openTestCollectionManagerForTier1(t, true)
	defer cleanup()
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "queue",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
		},
		Indexes: []IndexDefinition{
			{Name: "idx_seq", Field: "seq", ValueType: IndexValueBSONOrderedV2},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	c, err := mgr.OpenCollection("queue")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	for i := 1; i <= 5; i++ {
		tag := "other"
		if i == 5 {
			tag = "needle"
		}
		raw := []byte(fmt.Sprintf(`{"_id":"q%d","seq":%d,"tag":%q}`, i, i, tag))
		if _, err := c.Insert([]byte(fmt.Sprintf("q%d", i)), raw); err != nil {
			t.Fatalf("insert q%d: %v", i, err)
		}
	}

	mut := DocumentMutation{Ops: []FieldMutation{{Op: FieldOpSet, Path: "claimed", Value: FieldBool(true)}}}
	uid := FieldString("upserted")
	_, err = c.FindAndModify(ctx, FindAndModifyRequest{
		Filter:           DocumentFilter{Predicates: []FieldPredicate{{Field: "tag", Op: FilterOpEq, Value: FieldString("needle")}}},
		Sort:             &FindAndModifySort{Field: "seq", Descending: false},
		Mutation:         &mut,
		ReturnNew:        true,
		Upsert:           true,
		UpsertID:         []byte("upserted"),
		UpsertIDValue:    &uid,
		MaxScanDocuments: 2,
	})
	if err == nil || !strings.Contains(err.Error(), "exceeded max scan limit") {
		t.Fatalf("FindAndModify truncated sorted scan err=%v, want max scan limit error", err)
	}
	if raw, _ := c.Get([]byte("upserted")); len(raw) != 0 {
		t.Fatalf("truncated sorted scan must NOT perform upsert, found doc=%s", raw)
	}

	// When a matching doc IS within MaxScanDocuments (seq == 1), it must succeed.
	if _, err := c.Insert([]byte("q0"), []byte(`{"_id":"q0","seq":0,"tag":"needle"}`)); err != nil {
		t.Fatalf("insert q0: %v", err)
	}
	res, err := c.FindAndModify(ctx, FindAndModifyRequest{
		Filter:           DocumentFilter{Predicates: []FieldPredicate{{Field: "tag", Op: FilterOpEq, Value: FieldString("needle")}}},
		Sort:             &FindAndModifySort{Field: "seq", Descending: false},
		Mutation:         &mut,
		ReturnNew:        true,
		MaxScanDocuments: 2,
	})
	if err != nil || !res.Found {
		t.Fatalf("FindAndModify within max scan res=%+v err=%v, want found", res, err)
	}
	if m := decodeTestDocToMap(t, c, DocumentFormatJSON, res.Document); m["_id"] != "q0" || m["claimed"] != true {
		t.Fatalf("FindAndModify matched=%v, want q0 claimed=true", m)
	}

	// Legacy typed index omits missing/null fields: FindAndModify ascending sort
	// must NOT skip a document missing the sort field (which sorts as null < 15).
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "legacy_sort",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
		},
		Indexes: []IndexDefinition{
			{Name: "idx_age", Field: "age", ValueType: IndexValueInt64},
		},
	}); err != nil {
		t.Fatalf("CreateCollection legacy_sort: %v", err)
	}
	lc, err := mgr.OpenCollection("legacy_sort")
	if err != nil {
		t.Fatalf("OpenCollection legacy_sort: %v", err)
	}
	if _, err := lc.Insert([]byte("with_age"), []byte(`{"_id":"with_age","age":15}`)); err != nil {
		t.Fatalf("insert with_age: %v", err)
	}
	if _, err := lc.Insert([]byte("missing_age"), []byte(`{"_id":"missing_age"}`)); err != nil {
		t.Fatalf("insert missing_age: %v", err)
	}
	lRes, err := lc.FindAndModify(ctx, FindAndModifyRequest{
		Sort:      &FindAndModifySort{Field: "age", Descending: false},
		Mutation:  &mut,
		ReturnNew: true,
	})
	if err != nil || !lRes.Found {
		t.Fatalf("FindAndModify legacy_sort=(%+v, %v), want found", lRes, err)
	}
	if m := decodeTestDocToMap(t, lc, DocumentFormatJSON, lRes.Document); m["_id"] != "missing_age" || m["claimed"] != true {
		t.Fatalf("FindAndModify legacy_sort selected=%v, want missing_age (null < 15)", m)
	}
}

func TestDeleteAndMutateByFilterRecheckConcurrentChanges(t *testing.T) {
	ctx := context.Background()
	mgr, cleanup := openTestCollectionManagerForTier1(t, true)
	defer cleanup()
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "race_check",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatTemplateV1,
		},
		Indexes: []IndexDefinition{
			{Name: "idx_state", Field: "state", ValueType: IndexValueString},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	c, err := mgr.OpenCollection("race_check")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	const n = 20
	for i := 0; i < n; i++ {
		id := []byte(fmt.Sprintf("r%02d", i))
		doc := encodeTestDocForFormat(t, DocumentFormatTemplateV1, fmt.Sprintf(`{"_id":"r%02d","state":"hot","ver":0}`, i))
		if _, err := c.Insert(id, doc); err != nil {
			t.Fatalf("insert %s: %v", id, err)
		}
	}

	// Concurrent writer flips documents from "hot" to "safe" while DeleteByFilter
	// deletes state=="hot" and MutateByFilter updates state=="hot". Any document
	// flipped to "safe" must never be deleted or have ver>0 while state=="safe"
	// unless it was mutated while still "hot".
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < n; i += 2 {
			id := []byte(fmt.Sprintf("r%02d", i))
			for attempt := 0; attempt < 20; attempt++ {
				_, mErr := c.MutateDocument(id, DocumentMutation{
					Ops: []FieldMutation{{Op: FieldOpSet, Path: "state", Value: FieldString("safe")}},
				}, MutateOptions{})
				if mErr == nil || !strings.Contains(mErr.Error(), "concurrent modification") {
					break
				}
			}
		}
	}()
	for attempt := 0; attempt < 20; attempt++ {
		_, err = c.MutateByFilter(ctx, DocumentFilter{
			Predicates: []FieldPredicate{{Field: "state", Op: FilterOpEq, Value: FieldString("hot")}},
		}, DocumentMutation{
			Ops: []FieldMutation{{Op: FieldOpInc, Path: "ver", Value: FieldInt64(1)}},
		}, MutateByFilterOptions{Multi: true})
		if err == nil || !strings.Contains(err.Error(), "concurrent modification") {
			break
		}
	}
	if err != nil {
		t.Fatalf("MutateByFilter concurrent: %v", err)
	}
	for attempt := 0; attempt < 20; attempt++ {
		_, err = c.DeleteByFilter(ctx, DocumentFilter{
			Predicates: []FieldPredicate{{Field: "state", Op: FilterOpEq, Value: FieldString("hot")}},
		}, DeleteByFilterOptions{Multi: true})
		if err == nil || !strings.Contains(err.Error(), "concurrent modification") {
			break
		}
	}
	if err != nil {
		t.Fatalf("DeleteByFilter concurrent: %v", err)
	}
	wg.Wait()

	// Final cleanup of any "hot" doc skipped by an earlier retry, then verify
	// all surviving docs are "safe".
	if _, err := c.DeleteByFilter(ctx, DocumentFilter{
		Predicates: []FieldPredicate{{Field: "state", Op: FilterOpEq, Value: FieldString("hot")}},
	}, DeleteByFilterOptions{Multi: true}); err != nil {
		t.Fatalf("DeleteByFilter final: %v", err)
	}
	_, err = c.ScanDocumentsFunc(n+1, func(rec DocumentRecord) (bool, error) {
		m := decodeTestDocToMap(t, c, DocumentFormatTemplateV1, rec.Document)
		if m["state"] != "safe" {
			t.Errorf("surviving doc %s has state=%v, want safe", rec.ID, m["state"])
		}
		return true, nil
	})
	if err != nil {
		t.Fatalf("ScanDocumentsFunc: %v", err)
	}
}

func TestCollidedFilteredUpsertDuplicatePathsAndInt64DoublePrecision(t *testing.T) {
	ctx := context.Background()
	mgr, cleanup := openTestCollectionManagerForTier1(t, true)
	defer cleanup()

	// 1. Collided filtered upsert must NOT modify an existing non-matching document.
	for _, format := range []DocumentFormat{DocumentFormatJSON, DocumentFormatBSON} {
		colName := "upsert_collide_" + string(format)
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name:    colName,
			Options: CollectionOptions{DocumentFormat: format},
		}); err != nil {
			t.Fatalf("CreateCollection %s: %v", colName, err)
		}
		c, err := mgr.OpenCollection(colName)
		if err != nil {
			t.Fatalf("OpenCollection %s: %v", colName, err)
		}
		if _, err := c.Insert([]byte("x"), encodeTestDocForFormat(t, format, `{"_id":"x","version":2}`)); err != nil {
			t.Fatalf("insert x: %v", err)
		}
		uid := FieldString("x")
		_, err = c.MutateByFilter(ctx, DocumentFilter{
			Predicates: []FieldPredicate{
				{Field: "_id", Op: FilterOpEq, Value: FieldString("x")},
				{Field: "version", Op: FilterOpEq, Value: FieldInt64(1)},
			},
		}, DocumentMutation{
			Ops: []FieldMutation{{Op: FieldOpSet, Path: "version", Value: FieldInt64(99)}},
		}, MutateByFilterOptions{
			Upsert:        true,
			UpsertID:      []byte("x"),
			UpsertIDValue: &uid,
		})
		if !errors.Is(err, ErrDocumentExists) {
			t.Fatalf("%s collided filtered upsert err=%v, want ErrDocumentExists", format, err)
		}
		rawX, _ := c.Get([]byte("x"))
		if m := decodeTestDocToMap(t, c, format, rawX); m["version"] != float64(2) {
			t.Fatalf("%s non-matching doc x was modified on collided upsert: %v", format, m)
		}

		// 2. Duplicate mutation paths on a missing field must apply sequentially (no duplicate keys).
		if _, err := c.Insert([]byte("empty"), encodeTestDocForFormat(t, format, `{"_id":"empty"}`)); err != nil {
			t.Fatalf("insert empty: %v", err)
		}
		if _, err := c.MutateDocument([]byte("empty"), DocumentMutation{
			Ops: []FieldMutation{
				{Op: FieldOpInc, Path: "a", Value: FieldInt64(1)},
				{Op: FieldOpInc, Path: "a", Value: FieldInt64(2)},
			},
		}, MutateOptions{}); err != nil {
			t.Fatalf("%s duplicate-path MutateDocument: %v", format, err)
		}
		rawEmpty, _ := c.Get([]byte("empty"))
		if format == DocumentFormatJSON && strings.Count(string(rawEmpty), `"a":`) != 1 {
			t.Fatalf("JSON duplicate keys written: %s", rawEmpty)
		}
		if m := decodeTestDocToMap(t, c, format, rawEmpty); m["a"] != float64(3) {
			t.Fatalf("%s duplicate-path result=%v, want a=3", format, m)
		}
	}

	// 3. BSON int64(9007199254740993) must NOT match FieldFloat64(9007199254740992).
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "bson_prec",
		Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
	}); err != nil {
		t.Fatalf("CreateCollection bson_prec: %v", err)
	}
	bc, err := mgr.OpenCollection("bson_prec")
	if err != nil {
		t.Fatalf("OpenCollection bson_prec: %v", err)
	}
	rawBig, err := bson.Marshal(bson.D{{Key: "_id", Value: "big"}, {Key: "n", Value: int64(9007199254740993)}})
	if err != nil {
		t.Fatalf("bson.Marshal: %v", err)
	}
	if _, err := bc.Insert([]byte("big"), rawBig); err != nil {
		t.Fatalf("insert big: %v", err)
	}
	cnt, err := bc.CountDocuments(ctx, DocumentFilter{
		Predicates: []FieldPredicate{{Field: "n", Op: FilterOpEq, Value: FieldFloat64(9007199254740992)}},
	}, CountOptions{})
	if err != nil || cnt.Count != 0 {
		t.Fatalf("int64(2^53+1) == float64(2^53) count=%+v err=%v, want 0", cnt, err)
	}

	// 4. BSON array $pull/$addToSet must preserve exact int64 precision above 2^53.
	rawArr, err := bson.Marshal(bson.D{
		{Key: "_id", Value: "arr64"},
		{Key: "vals", Value: bson.A{int64(9007199254740993)}},
	})
	if err != nil {
		t.Fatalf("bson.Marshal arr64: %v", err)
	}
	if _, err := bc.Insert([]byte("arr64"), rawArr); err != nil {
		t.Fatalf("insert arr64: %v", err)
	}
	pullWrong, err := bc.MutateDocument([]byte("arr64"), DocumentMutation{
		Ops: []FieldMutation{{Op: FieldOpPull, Path: "vals", Value: FieldInt64(9007199254740992)}},
	}, MutateOptions{})
	if err != nil || pullWrong.ModifiedCount != 0 {
		t.Fatalf("BSON $pull 2^53 unexpectedly modified 2^53+1: res=%+v err=%v", pullWrong, err)
	}
	addRes, err := bc.MutateDocument([]byte("arr64"), DocumentMutation{
		Ops: []FieldMutation{{Op: FieldOpAddToSet, Path: "vals", Value: FieldInt64(9007199254740992)}},
	}, MutateOptions{})
	if err != nil || addRes.ModifiedCount != 1 {
		t.Fatalf("BSON $addToSet 2^53 alongside 2^53+1: res=%+v err=%v, want modified=1", addRes, err)
	}

	// 5. Type-bracketed range comparison: {"a": null} must NOT match a < 10
	// whether indexed (IndexValueInt64) or unindexed.
	for _, indexed := range []bool{false, true} {
		name := fmt.Sprintf("type_bracket_%v", indexed)
		var idxs []IndexDefinition
		if indexed {
			idxs = []IndexDefinition{{Name: "idx_a", Field: "a", ValueType: IndexValueInt64}}
		}
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name:    name,
			Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			Indexes: idxs,
		}); err != nil {
			t.Fatalf("CreateCollection %s: %v", name, err)
		}
		tc, err := mgr.OpenCollection(name)
		if err != nil {
			t.Fatalf("OpenCollection %s: %v", name, err)
		}
		if _, err := tc.Insert([]byte("n"), []byte(`{"_id":"n","a":null}`)); err != nil {
			t.Fatalf("insert n: %v", err)
		}
		if _, err := tc.Insert([]byte("v"), []byte(`{"_id":"v","a":5}`)); err != nil {
			t.Fatalf("insert v: %v", err)
		}
		ltCnt, err := tc.CountDocuments(ctx, DocumentFilter{
			Predicates: []FieldPredicate{{Field: "a", Op: FilterOpLt, Value: FieldInt64(10)}},
		}, CountOptions{})
		if err != nil || ltCnt.Count != 1 {
			t.Fatalf("%s CountDocuments(a < 10)=%+v err=%v, want count=1", name, ltCnt, err)
		}
		nullCnt, err := tc.CountDocuments(ctx, DocumentFilter{
			Predicates: []FieldPredicate{{Field: "a", Op: FilterOpEq, Value: FieldNull()}},
		}, CountOptions{})
		if err != nil || nullCnt.Count != 1 {
			t.Fatalf("%s CountDocuments(a == null)=%+v err=%v, want count=1", name, nullCnt, err)
		}
	}

	// 6. Template-v1 $min/$max must preserve exact int64 vs float64 precision above 2^53.
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "tpl_prec",
		Options: CollectionOptions{DocumentFormat: DocumentFormatTemplateV1},
	}); err != nil {
		t.Fatalf("CreateCollection tpl_prec: %v", err)
	}
	tpc, err := mgr.OpenCollection("tpl_prec")
	if err != nil {
		t.Fatalf("OpenCollection tpl_prec: %v", err)
	}
	if _, err := tpc.Insert([]byte("t1"), encodeTestDocForFormat(t, DocumentFormatTemplateV1, `{"_id":"t1","a":9007199254740993}`)); err != nil {
		t.Fatalf("insert t1: %v", err)
	}
	minRes, err := tpc.MutateDocument([]byte("t1"), DocumentMutation{
		Ops: []FieldMutation{{Op: FieldOpMin, Path: "a", Value: FieldFloat64(9007199254740992)}},
	}, MutateOptions{})
	if err != nil || minRes.ModifiedCount != 1 {
		t.Fatalf("template-v1 $min(2^53) on 2^53+1: res=%+v err=%v, want modified=1", minRes, err)
	}

	// 7. Template-v1 FindAndModify with Upsert:true and ReturnNew:true (TD1I input envelope).
	famMut := DocumentMutation{Ops: []FieldMutation{{Op: FieldOpSet, Path: "v", Value: FieldInt64(42)}}}
	upID := FieldString("up1")
	famUp, err := tpc.FindAndModify(ctx, FindAndModifyRequest{
		Filter:        DocumentFilter{Predicates: []FieldPredicate{{Field: "_id", Op: FilterOpEq, Value: FieldString("up1")}}},
		Mutation:      &famMut,
		Upsert:        true,
		UpsertID:      []byte("up1"),
		UpsertIDValue: &upID,
		ReturnNew:     true,
		Fields:        []string{"v"},
	})
	if err != nil || !famUp.Upserted || len(famUp.Document) == 0 {
		t.Fatalf("template-v1 FindAndModify upsert+ReturnNew=(%+v, %v)", famUp, err)
	}
	if m := decodeTestDocToMap(t, tpc, DocumentFormatTemplateV1, famUp.Document); m["v"] != float64(42) {
		t.Fatalf("template-v1 FindAndModify upsert doc=%v, want v=42", m)
	}

	// 8. BSON cross-type $max uses total BSON scalar order (string > number).
	if _, err := bc.Insert([]byte("m1"), encodeTestDocForFormat(t, DocumentFormatBSON, `{"_id":"m1","a":5}`)); err != nil {
		t.Fatalf("insert m1: %v", err)
	}
	maxRes, err := bc.MutateDocument([]byte("m1"), DocumentMutation{
		Ops: []FieldMutation{{Op: FieldOpMax, Path: "a", Value: FieldString("z")}},
	}, MutateOptions{})
	if err != nil || maxRes.ModifiedCount != 1 {
		t.Fatalf("BSON cross-type $max(string on int): res=%+v err=%v, want modified=1", maxRes, err)
	}
	rawM1, _ := bc.Get([]byte("m1"))
	if m := decodeTestDocToMap(t, bc, DocumentFormatBSON, rawM1); m["a"] != "z" {
		t.Fatalf("BSON cross-type $max doc=%v, want a=z", m)
	}

	// 9. Descending single-field BSONOrderedV2 index must NOT break ascending FindAndModify or CountDocuments.
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "desc_idx",
		Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
		Indexes: []IndexDefinition{{
			Name:       "seq_desc",
			ValueType:  IndexValueBSONOrderedV2,
			Components: []IndexComponent{{Field: "seq", Direction: -1}},
		}},
	}); err != nil {
		t.Fatalf("CreateCollection desc_idx: %v", err)
	}
	dc, err := mgr.OpenCollection("desc_idx")
	if err != nil {
		t.Fatalf("OpenCollection desc_idx: %v", err)
	}
	for _, s := range []int{3, 1, 2} {
		id := fmt.Sprintf("d%d", s)
		if _, err := dc.Insert([]byte(id), encodeTestDocForFormat(t, DocumentFormatBSON, fmt.Sprintf(`{"_id":%q,"seq":%d}`, id, s))); err != nil {
			t.Fatalf("insert %s: %v", id, err)
		}
	}
	descCnt, err := dc.CountDocuments(ctx, DocumentFilter{
		Predicates: []FieldPredicate{{Field: "seq", Op: FilterOpEq, Value: FieldInt64(2)}},
	}, CountOptions{})
	if err != nil || descCnt.Count != 1 {
		t.Fatalf("CountDocuments with descending index=(%+v, %v), want count=1", descCnt, err)
	}
	descRem, err := dc.FindAndModify(ctx, FindAndModifyRequest{
		Sort:   &FindAndModifySort{Field: "seq", Descending: false},
		Remove: true,
	})
	if err != nil || !descRem.Found {
		t.Fatalf("FindAndModify ascending remove with descending index=(%+v, %v), want found", descRem, err)
	}
	if m := decodeTestDocToMap(t, dc, DocumentFormatBSON, descRem.Document); m["_id"] != "d1" {
		t.Fatalf("FindAndModify ascending remove selected=%v, want d1", m)
	}

	// 10. BSON Decimal128 numeric filter comparisons must match IndexValueBSONOrderedV2.
	dec5, err := bson.ParseDecimal128("5")
	if err != nil {
		t.Fatalf("ParseDecimal128: %v", err)
	}
	rawDec, err := bson.Marshal(bson.D{{Key: "_id", Value: "dec5"}, {Key: "a", Value: dec5}})
	if err != nil {
		t.Fatalf("bson.Marshal dec5: %v", err)
	}
	if _, err := bc.Insert([]byte("dec5"), rawDec); err != nil {
		t.Fatalf("insert dec5: %v", err)
	}
	decCnt, err := bc.CountDocuments(ctx, DocumentFilter{
		Predicates: []FieldPredicate{{Field: "a", Op: FilterOpEq, Value: FieldInt64(5)}},
	}, CountOptions{})
	if err != nil || decCnt.Count != 1 {
		t.Fatalf("BSON Decimal128(5) == FieldInt64(5) count=%+v err=%v, want 1", decCnt, err)
	}

	// 11. $push with math.MinInt Slice must NOT overflow or panic on upsert across JSON/BSON/template-v1.
	minSlice := math.MinInt
	for _, format := range []DocumentFormat{DocumentFormatJSON, DocumentFormatBSON, DocumentFormatTemplateV1} {
		colName := "min_slice_" + string(format)
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name:    colName,
			Options: CollectionOptions{DocumentFormat: format},
		}); err != nil {
			t.Fatalf("CreateCollection %s: %v", colName, err)
		}
		sc, err := mgr.OpenCollection(colName)
		if err != nil {
			t.Fatalf("OpenCollection %s: %v", colName, err)
		}
		upRes, err := sc.MutateDocument([]byte("ms1"), DocumentMutation{
			Ops: []FieldMutation{{Op: FieldOpPush, Path: "items", Value: FieldInt64(1), Slice: &minSlice}},
		}, MutateOptions{Upsert: true})
		if err != nil || !upRes.Upserted {
			t.Fatalf("%s $push math.MinInt slice upsert=(%+v, %v)", format, upRes, err)
		}
	}

	// 12. Covering Distinct on BSONOrderedV2 preserves exact high-precision Decimal128 values.
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "dec_distinct",
		Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
		Indexes: []IndexDefinition{{Name: "idx_d", Field: "d", ValueType: IndexValueBSONOrderedV2}},
	}); err != nil {
		t.Fatalf("CreateCollection dec_distinct: %v", err)
	}
	ddc, err := mgr.OpenCollection("dec_distinct")
	if err != nil {
		t.Fatalf("OpenCollection dec_distinct: %v", err)
	}
	d1, _ := bson.ParseDecimal128("1.00000000000000000001")
	d2, _ := bson.ParseDecimal128("1.00000000000000000002")
	for _, row := range []struct {
		id string
		v  bson.Decimal128
	}{{"dd1", d1}, {"dd2", d2}} {
		raw, err := bson.Marshal(bson.D{{Key: "_id", Value: row.id}, {Key: "d", Value: row.v}})
		if err != nil {
			t.Fatalf("marshal %s: %v", row.id, err)
		}
		if _, err := ddc.Insert([]byte(row.id), raw); err != nil {
			t.Fatalf("insert %s: %v", row.id, err)
		}
	}
	decDist, err := ddc.Distinct(ctx, "d", DocumentFilter{}, DistinctOptions{})
	if err != nil || !decDist.Covering || len(decDist.Values) != 2 {
		t.Fatalf("covering Distinct high-precision Decimal128=(%+v, %v), want 2 distinct covering values", decDist, err)
	}
	if fieldValuesEqual(decDist.Values[0], decDist.Values[1]) {
		t.Fatalf("covering Distinct collapsed distinct Decimal128 values: %+v", decDist.Values)
	}

	// 4. Decimal128 values with different scales (1.0 vs 1.00) must compare equal
	// in both unindexed Distinct and indexed BSONOrderedV2 Distinct, as well as
	// BSON $addToSet/$pull array operations.
	for _, indexed := range []bool{false, true} {
		name := "dec_scale_unindexed"
		var idxs []IndexDefinition
		if indexed {
			name = "dec_scale_indexed"
			idxs = []IndexDefinition{{Name: "idx_d", Field: "d", ValueType: IndexValueBSONOrderedV2}}
		}
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name:    name,
			Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
			Indexes: idxs,
		}); err != nil {
			t.Fatalf("CreateCollection %s: %v", name, err)
		}
		sc, err := mgr.OpenCollection(name)
		if err != nil {
			t.Fatalf("OpenCollection %s: %v", name, err)
		}
		da, _ := bson.ParseDecimal128("1.0")
		dbv, _ := bson.ParseDecimal128("1.00")
		for _, row := range []struct {
			id string
			v  bson.Decimal128
		}{{"s1", da}, {"s2", dbv}} {
			raw, err := bson.Marshal(bson.D{{Key: "_id", Value: row.id}, {Key: "d", Value: row.v}, {Key: "arr", Value: bson.A{da}}})
			if err != nil {
				t.Fatalf("marshal %s: %v", row.id, err)
			}
			if _, err := sc.Insert([]byte(row.id), raw); err != nil {
				t.Fatalf("insert %s: %v", row.id, err)
			}
		}
		gotDist, err := sc.Distinct(ctx, "d", DocumentFilter{}, DistinctOptions{})
		if err != nil || len(gotDist.Values) != 1 || gotDist.Covering != indexed {
			t.Fatalf("%s Distinct=(%+v, %v), want 1 value covering=%t", name, gotDist, err, indexed)
		}
		if !indexed {
			h, l := dbv.GetBytes()
			fv100 := FieldRawBSON(byte(bson.TypeDecimal128), bsoncore.AppendDecimal128(nil, h, l))
			addRes, err := sc.MutateDocument([]byte("s1"), DocumentMutation{
				Ops: []FieldMutation{{Op: FieldOpAddToSet, Path: "arr", Value: fv100}},
			}, MutateOptions{})
			if err != nil || addRes.ModifiedCount != 0 {
				t.Fatalf("Decimal128 $addToSet 1.00 onto [1.0]=(%+v, %v), want ModifiedCount=0", addRes, err)
			}
			pullRes, err := sc.MutateDocument([]byte("s1"), DocumentMutation{
				Ops: []FieldMutation{{Op: FieldOpPull, Path: "arr", Value: fv100}},
			}, MutateOptions{})
			if err != nil || pullRes.ModifiedCount != 1 {
				t.Fatalf("Decimal128 $pull 1.00 from [1.0]=(%+v, %v), want ModifiedCount=1", pullRes, err)
			}
		}
	}
}

func TestDocumentMutationDuplicateAndConflictingPathsAllFormats(t *testing.T) {
	ctx := context.Background()
	for _, format := range []DocumentFormat{DocumentFormatTemplateV1, DocumentFormatBSON, DocumentFormatJSON} {
		t.Run(string(format), func(t *testing.T) {
			mgr, cleanup := openTestCollectionManagerForTier1(t, false)
			defer cleanup()
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name:    "dups",
				Options: CollectionOptions{DocumentFormat: format},
			}); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			c, err := mgr.OpenCollection("dups")
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}
			readMap := func(id string) map[string]any {
				t.Helper()
				raw, err := c.Get([]byte(id))
				if err != nil || raw == nil {
					t.Fatalf("Get %s=(%v, %v)", id, raw != nil, err)
				}
				return decodeTestDocToMap(t, c, format, raw)
			}
			if _, err := c.Insert([]byte("d1"), encodeTestDocForFormat(t, format, `{"_id":"d1","a":10}`)); err != nil {
				t.Fatalf("Insert d1: %v", err)
			}
			if _, err := c.Insert([]byte("d2"), encodeTestDocForFormat(t, format, `{"_id":"d2","a":20}`)); err != nil {
				t.Fatalf("Insert d2: %v", err)
			}

			// Duplicate $inc on the same path via MutateDocument.
			dupInc := DocumentMutation{
				Ops: []FieldMutation{
					{Op: FieldOpInc, Path: "a", Value: FieldInt64(2)},
					{Op: FieldOpInc, Path: "a", Value: FieldInt64(3)},
				},
			}
			res, err := c.MutateDocument([]byte("d1"), dupInc, MutateOptions{})
			if err != nil || res.MatchedCount != 1 || res.ModifiedCount != 1 {
				t.Fatalf("MutateDocument duplicate $inc=(%+v, %v), want matched=1 modified=1", res, err)
			}
			if m := readMap("d1"); m["a"] != float64(15) {
				t.Fatalf("d1 after duplicate $inc: a=%v want 15", m["a"])
			}

			// Duplicate $inc on empty-filter MutateByFilter.
			resF, err := c.MutateByFilter(ctx, DocumentFilter{}, dupInc, MutateByFilterOptions{Multi: true})
			if err != nil || resF.MatchedCount != 2 || resF.ModifiedCount != 2 {
				t.Fatalf("MutateByFilter duplicate $inc=(%+v, %v), want matched=2 modified=2", resF, err)
			}
			if m := readMap("d1"); m["a"] != float64(20) {
				t.Fatalf("d1 after filter duplicate $inc: a=%v want 20", m["a"])
			}
			if m := readMap("d2"); m["a"] != float64(25) {
				t.Fatalf("d2 after filter duplicate $inc: a=%v want 25", m["a"])
			}

			// Duplicate top-level $set on the same path (exercises BSON UpdateBSONSet fallback).
			dupSet := DocumentMutation{
				Ops: []FieldMutation{
					{Op: FieldOpSet, Path: "a", Value: FieldInt64(100)},
					{Op: FieldOpSet, Path: "a", Value: FieldInt64(200)},
				},
			}
			resS, err := c.MutateDocument([]byte("d1"), dupSet, MutateOptions{})
			if err != nil || resS.MatchedCount != 1 || resS.ModifiedCount != 1 {
				t.Fatalf("MutateDocument duplicate $set=(%+v, %v)", resS, err)
			}
			if m := readMap("d1"); m["a"] != float64(200) {
				t.Fatalf("d1 after duplicate $set: a=%v want 200", m["a"])
			}

			// Conflicting parent+child paths ($set nested then $set nested.b) must succeed sequentially.
			conflicting := DocumentMutation{
				Ops: []FieldMutation{
					{Op: FieldOpSet, Path: "nested", Value: FieldRawJSON([]byte(`{}`))},
					{Op: FieldOpSet, Path: "nested.b", Value: FieldInt64(7)},
				},
			}
			resC, err := c.MutateDocument([]byte("d2"), conflicting, MutateOptions{})
			if err != nil || resC.MatchedCount != 1 || resC.ModifiedCount != 1 {
				t.Fatalf("MutateDocument parent+child=(%+v, %v)", resC, err)
			}
			nested, ok := readMap("d2")["nested"].(map[string]any)
			if !ok || nested["b"] != float64(7) {
				t.Fatalf("d2 after parent+child: nested=%#v want b=7", nested)
			}
		})
	}
}

func TestDistinctPreservesNativeNumericKindsForJSONAndTemplateV1(t *testing.T) {
	ctx := context.Background()
	for _, format := range []DocumentFormat{DocumentFormatJSON, DocumentFormatTemplateV1} {
		for _, indexed := range []bool{false, true} {
			name := fmt.Sprintf("%s_indexed_%t", format, indexed)
			t.Run(name, func(t *testing.T) {
				mgr, cleanup := openTestCollectionManagerForTier1(t, false)
				defer cleanup()
				var idxs []IndexDefinition
				if indexed {
					idxs = []IndexDefinition{{Name: "idx_a", Field: "a", ValueType: IndexValueBSONOrderedV2}}
				}
				if _, err := mgr.CreateCollection(&CollectionMeta{
					Name:    "nums",
					Options: CollectionOptions{DocumentFormat: format},
					Indexes: idxs,
				}); err != nil {
					t.Fatalf("CreateCollection: %v", err)
				}
				c, err := mgr.OpenCollection("nums")
				if err != nil {
					t.Fatalf("OpenCollection: %v", err)
				}
				if _, err := c.Insert([]byte("1"), encodeTestDocForFormat(t, format, `{"_id":"1","a":1.5}`)); err != nil {
					t.Fatalf("Insert 1: %v", err)
				}
				if _, err := c.Insert([]byte("2"), encodeTestDocForFormat(t, format, `{"_id":"2","a":2}`)); err != nil {
					t.Fatalf("Insert 2: %v", err)
				}

				res, err := c.Distinct(ctx, "a", DocumentFilter{}, DistinctOptions{})
				if err != nil || len(res.Values) != 2 || res.Covering != indexed {
					t.Fatalf("Distinct=(%+v, %v), want len=2 covering=%t", res, err, indexed)
				}
				sawFloat := false
				sawInt := false
				for _, v := range res.Values {
					switch v.Kind {
					case FieldValueFloat64:
						if v.Float64 == 1.5 {
							sawFloat = true
						}
					case FieldValueInt64:
						if v.Int64 == 2 {
							sawInt = true
						}
					default:
						t.Fatalf("unexpected non-native FieldValue kind %d (%+v)", v.Kind, v)
					}
					// Returned FieldValue must be reusable in JSON/template-v1 mutations.
					mRes, err := c.MutateDocument([]byte("1"), DocumentMutation{
						Ops: []FieldMutation{{Op: FieldOpSet, Path: "copied", Value: v}},
					}, MutateOptions{})
					if err != nil || mRes.MatchedCount != 1 {
						t.Fatalf("MutateDocument reusing Distinct value %+v failed: (%+v, %v)", v, mRes, err)
					}
				}
				if !sawFloat || !sawInt {
					t.Fatalf("Distinct values=%+v, want FieldValueFloat64(1.5) and FieldValueInt64(2)", res.Values)
				}
			})
		}
	}
}

func TestRawBSONScalarFilterOperands(t *testing.T) {
	ctx := context.Background()
	for _, indexed := range []bool{false, true} {
		t.Run(fmt.Sprintf("indexed_%t", indexed), func(t *testing.T) {
			mgr, cleanup := openTestCollectionManagerForTier1(t, false)
			defer cleanup()
			var idxs []IndexDefinition
			if indexed {
				idxs = []IndexDefinition{
					{Name: "idx_a", Field: "a", ValueType: IndexValueBSONOrderedV2},
					{Name: "idx_s", Field: "s", ValueType: IndexValueBSONOrderedV2},
				}
			}
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name:    "raw_bson",
				Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
				Indexes: idxs,
			}); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			c, err := mgr.OpenCollection("raw_bson")
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}
			for _, row := range []struct {
				id string
				a  int64
				s  string
			}{
				{"zero", 0, ""},
				{"five", 5, "hello"},
			} {
				raw, err := bson.Marshal(bson.D{{Key: "_id", Value: row.id}, {Key: "a", Value: row.a}, {Key: "s", Value: row.s}})
				if err != nil {
					t.Fatalf("marshal %s: %v", row.id, err)
				}
				if _, err := c.Insert([]byte(row.id), raw); err != nil {
					t.Fatalf("insert %s: %v", row.id, err)
				}
			}

			rawFive := FieldRawBSON(byte(bson.TypeInt64), bsoncore.AppendInt64(nil, 5))
			rawHello := FieldRawBSON(byte(bson.TypeString), bsoncore.AppendString(nil, "hello"))
			rawMalformed := FieldRawBSON(byte(bson.TypeInt64), []byte{1, 2})

			cnt5, err := c.CountDocuments(ctx, DocumentFilter{
				Predicates: []FieldPredicate{{Field: "a", Op: FilterOpEq, Value: rawFive}},
			}, CountOptions{})
			if err != nil || cnt5.Count != 1 {
				t.Fatalf("CountDocuments(rawFive)=(%+v, %v), want count=1", cnt5, err)
			}

			cntHello, err := c.CountDocuments(ctx, DocumentFilter{
				Predicates: []FieldPredicate{{Field: "s", Op: FilterOpEq, Value: rawHello}},
			}, CountOptions{})
			if err != nil || cntHello.Count != 1 {
				t.Fatalf("CountDocuments(rawHello)=(%+v, %v), want count=1", cntHello, err)
			}

			cntBad, err := c.CountDocuments(ctx, DocumentFilter{
				Predicates: []FieldPredicate{{Field: "a", Op: FilterOpEq, Value: rawMalformed}},
			}, CountOptions{})
			if err != nil || cntBad.Count != 0 {
				t.Fatalf("CountDocuments(rawMalformed)=(%+v, %v), want count=0", cntBad, err)
			}

			// MutateByFilter with rawFive must update "five" and never touch "zero".
			mutRes, err := c.MutateByFilter(ctx, DocumentFilter{
				Predicates: []FieldPredicate{{Field: "a", Op: FilterOpEq, Value: rawFive}},
			}, DocumentMutation{
				Ops: []FieldMutation{{Op: FieldOpSet, Path: "tag", Value: FieldString("hit")}},
			}, MutateByFilterOptions{Multi: true})
			if err != nil || mutRes.MatchedCount != 1 || mutRes.ModifiedCount != 1 {
				t.Fatalf("MutateByFilter(rawFive)=(%+v, %v), want matched=1 modified=1", mutRes, err)
			}
			zeroRaw, err := c.Get([]byte("zero"))
			if err != nil || zeroRaw == nil {
				t.Fatalf("Get zero: %v", err)
			}
			if _, ok := decodeTestDocToMap(t, c, DocumentFormatBSON, zeroRaw)["tag"]; ok {
				t.Fatalf("MutateByFilter(rawFive) wrongly mutated zero doc")
			}

			// DeleteByFilter with rawFive must delete only "five".
			delN, err := c.DeleteByFilter(ctx, DocumentFilter{
				Predicates: []FieldPredicate{{Field: "a", Op: FilterOpEq, Value: rawFive}},
			}, DeleteByFilterOptions{Multi: true})
			if err != nil || delN != 1 {
				t.Fatalf("DeleteByFilter(rawFive)=(%d, %v), want 1", delN, err)
			}
			if raw, _ := c.Get([]byte("zero")); raw == nil {
				t.Fatalf("DeleteByFilter(rawFive) wrongly deleted zero doc")
			}
			if raw, _ := c.Get([]byte("five")); raw != nil {
				t.Fatalf("DeleteByFilter(rawFive) failed to delete five doc")
			}
		})
	}
}

func TestJSONAndTemplateV1TemporalMinMaxConsistency(t *testing.T) {
	ctx := context.Background()
	oldTime := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
	oldTimeStr := oldTime.Format(time.RFC3339Nano)
	for _, format := range []DocumentFormat{DocumentFormatJSON, DocumentFormatTemplateV1} {
		t.Run(string(format), func(t *testing.T) {
			mgr, cleanup := openTestCollectionManagerForTier1(t, false)
			defer cleanup()
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name:    "temporal",
				Options: CollectionOptions{DocumentFormat: format},
			}); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			c, err := mgr.OpenCollection("temporal")
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}
			for _, id := range []string{"doc_direct", "doc_filter"} {
				raw := encodeTestDocForFormat(t, format, fmt.Sprintf(`{"_id":%q,"when":"2026-12-03T00:00:00Z","ts":2000}`, id))
				if _, err := c.Insert([]byte(id), raw); err != nil {
					t.Fatalf("Insert %s: %v", id, err)
				}
			}
			readMap := func(id string) map[string]any {
				t.Helper()
				raw, err := c.Get([]byte(id))
				if err != nil || raw == nil {
					t.Fatalf("Get %s: %v", id, err)
				}
				return decodeTestDocToMap(t, c, format, raw)
			}

			maxOlder := DocumentMutation{
				Ops: []FieldMutation{
					{Op: FieldOpMax, Path: "when", Value: FieldDateTime(oldTime.UnixMilli())},
					{Op: FieldOpMax, Path: "ts", Value: FieldTimestamp(1000, 1)},
				},
			}
			r1, err := c.MutateDocument([]byte("doc_direct"), maxOlder, MutateOptions{})
			if err != nil || r1.MatchedCount != 1 || r1.ModifiedCount != 0 {
				t.Fatalf("MutateDocument $max older=(%+v, %v), want matched=1 modified=0", r1, err)
			}
			r2, err := c.MutateByFilter(ctx, DocumentFilter{
				Predicates: []FieldPredicate{{Field: "_id", Op: FilterOpEq, Value: FieldString("doc_filter")}},
			}, maxOlder, MutateByFilterOptions{Multi: true})
			if err != nil || r2.MatchedCount != 1 || r2.ModifiedCount != 0 {
				t.Fatalf("MutateByFilter $max older=(%+v, %v), want matched=1 modified=0", r2, err)
			}
			for _, id := range []string{"doc_direct", "doc_filter"} {
				m := readMap(id)
				if m["when"] != "2026-12-03T00:00:00Z" || m["ts"] != float64(2000) {
					t.Fatalf("%s after $max older: when=%v ts=%v", id, m["when"], m["ts"])
				}
			}

			minOlder := DocumentMutation{
				Ops: []FieldMutation{
					{Op: FieldOpMin, Path: "when", Value: FieldDateTime(oldTime.UnixMilli())},
					{Op: FieldOpMin, Path: "ts", Value: FieldTimestamp(1000, 1)},
				},
			}
			r3, err := c.MutateDocument([]byte("doc_direct"), minOlder, MutateOptions{})
			if err != nil || r3.MatchedCount != 1 || r3.ModifiedCount != 1 {
				t.Fatalf("MutateDocument $min older=(%+v, %v), want matched=1 modified=1", r3, err)
			}
			r4, err := c.MutateByFilter(ctx, DocumentFilter{
				Predicates: []FieldPredicate{{Field: "_id", Op: FilterOpEq, Value: FieldString("doc_filter")}},
			}, minOlder, MutateByFilterOptions{Multi: true})
			if err != nil || r4.MatchedCount != 1 || r4.ModifiedCount != 1 {
				t.Fatalf("MutateByFilter $min older=(%+v, %v), want matched=1 modified=1", r4, err)
			}
			for _, id := range []string{"doc_direct", "doc_filter"} {
				m := readMap(id)
				if m["when"] != oldTimeStr || m["ts"] != float64(1000) {
					t.Fatalf("%s after $min older: when=%v ts=%v, want when=%q ts=1000", id, m["when"], m["ts"], oldTimeStr)
				}
			}
		})
	}
}

func TestDistinctBoundedLimitAtExactMaxScan(t *testing.T) {
	ctx := context.Background()
	for _, format := range []DocumentFormat{DocumentFormatJSON, DocumentFormatTemplateV1, DocumentFormatBSON} {
		for _, indexed := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s_indexed_%t", format, indexed), func(t *testing.T) {
				mgr, cleanup := openTestCollectionManagerForTier1(t, false)
				defer cleanup()
				var idxs []IndexDefinition
				if indexed {
					idxs = []IndexDefinition{{Name: "idx_a", Field: "a", ValueType: IndexValueBSONOrderedV2}}
				}
				if _, err := mgr.CreateCollection(&CollectionMeta{
					Name:    "bounded",
					Options: CollectionOptions{DocumentFormat: format},
					Indexes: idxs,
				}); err != nil {
					t.Fatalf("CreateCollection: %v", err)
				}
				c, err := mgr.OpenCollection("bounded")
				if err != nil {
					t.Fatalf("OpenCollection: %v", err)
				}
				if _, err := c.Insert([]byte("1"), encodeTestDocForFormat(t, format, `{"_id":"1","a":1}`)); err != nil {
					t.Fatalf("Insert 1: %v", err)
				}
				if _, err := c.Insert([]byte("2"), encodeTestDocForFormat(t, format, `{"_id":"2","a":2}`)); err != nil {
					t.Fatalf("Insert 2: %v", err)
				}

				res, err := c.Distinct(ctx, "a", DocumentFilter{}, DistinctOptions{Limit: 1, MaxScanDocuments: 1})
				if err != nil || len(res.Values) != 1 || res.Covering != indexed {
					t.Fatalf("Distinct(Limit=1,MaxScan=1)=(%+v, %v), want 1 value covering=%t", res, err, indexed)
				}

				// With a missing-field document plus a present value, Limit=1 MaxScan=2 must skip missing and return [1].
				if _, err := mgr.CreateCollection(&CollectionMeta{
					Name:    "bounded_missing",
					Options: CollectionOptions{DocumentFormat: format},
					Indexes: idxs,
				}); err != nil {
					t.Fatalf("CreateCollection bounded_missing: %v", err)
				}
				cm, err := mgr.OpenCollection("bounded_missing")
				if err != nil {
					t.Fatalf("OpenCollection bounded_missing: %v", err)
				}
				if _, err := cm.Insert([]byte("0"), encodeTestDocForFormat(t, format, `{"_id":"0","other":true}`)); err != nil {
					t.Fatalf("Insert 0: %v", err)
				}
				if _, err := cm.Insert([]byte("1"), encodeTestDocForFormat(t, format, `{"_id":"1","a":1}`)); err != nil {
					t.Fatalf("Insert 1: %v", err)
				}
				resM, err := cm.Distinct(ctx, "a", DocumentFilter{}, DistinctOptions{Limit: 1, MaxScanDocuments: 2})
				if err != nil || len(resM.Values) != 1 || resM.Covering != indexed {
					t.Fatalf("Distinct missing+value(Limit=1,MaxScan=2)=(%+v, %v), want 1 value covering=%t", resM, err, indexed)
				}
			})
		}
	}
}

func TestFilterInWithNullMatchesMissingFieldAllFormats(t *testing.T) {
	ctx := context.Background()
	for _, format := range []DocumentFormat{DocumentFormatJSON, DocumentFormatTemplateV1, DocumentFormatBSON} {
		t.Run(string(format), func(t *testing.T) {
			mgr, cleanup := openTestCollectionManagerForTier1(t, false)
			defer cleanup()
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name:    "in_null",
				Options: CollectionOptions{DocumentFormat: format},
			}); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			c, err := mgr.OpenCollection("in_null")
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}
			for _, row := range []struct {
				id  string
				doc string
			}{
				{"missing", `{"_id":"missing"}`},
				{"nullval", `{"_id":"nullval","a":null}`},
				{"one", `{"_id":"one","a":1}`},
			} {
				if _, err := c.Insert([]byte(row.id), encodeTestDocForFormat(t, format, row.doc)); err != nil {
					t.Fatalf("Insert %s: %v", row.id, err)
				}
			}

			for _, nullVal := range []FieldValue{FieldNull(), FieldRawBSON(byte(bson.TypeNull), nil)} {
				inNullFilter := DocumentFilter{
					Predicates: []FieldPredicate{{Field: "a", Op: FilterOpIn, Values: []FieldValue{nullVal, FieldInt64(99)}}},
				}
				cnt, err := c.CountDocuments(ctx, inNullFilter, CountOptions{})
				if err != nil || cnt.Count != 2 {
					t.Fatalf("CountDocuments(a IN [null, 99])=(%+v, %v), want count=2", cnt, err)
				}
			}

			inNullFilter := DocumentFilter{
				Predicates: []FieldPredicate{{Field: "a", Op: FilterOpIn, Values: []FieldValue{FieldNull()}}},
			}
			mutRes, err := c.MutateByFilter(ctx, inNullFilter, DocumentMutation{
				Ops: []FieldMutation{{Op: FieldOpSet, Path: "tagged", Value: FieldBool(true)}},
			}, MutateByFilterOptions{Multi: true})
			if err != nil || mutRes.MatchedCount != 2 || mutRes.ModifiedCount != 2 {
				t.Fatalf("MutateByFilter(a IN [null])=(%+v, %v), want matched=2 modified=2", mutRes, err)
			}
			oneRaw, err := c.Get([]byte("one"))
			if err != nil || oneRaw == nil {
				t.Fatalf("Get one: %v", err)
			}
			if _, ok := decodeTestDocToMap(t, c, format, oneRaw)["tagged"]; ok {
				t.Fatalf("MutateByFilter(a IN [null]) wrongly mutated doc one")
			}

			delN, err := c.DeleteByFilter(ctx, inNullFilter, DeleteByFilterOptions{Multi: true})
			if err != nil || delN != 2 {
				t.Fatalf("DeleteByFilter(a IN [null])=(%d, %v), want 2", delN, err)
			}
			if raw, _ := c.Get([]byte("one")); raw == nil {
				t.Fatalf("DeleteByFilter(a IN [null]) wrongly deleted doc one")
			}
		})
	}
}

func TestCountAndDistinctHonorLimitBeforeIndexTruncation(t *testing.T) {
	ctx := context.Background()
	for _, format := range []DocumentFormat{DocumentFormatJSON, DocumentFormatTemplateV1, DocumentFormatBSON} {
		for _, indexed := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s_indexed_%t", format, indexed), func(t *testing.T) {
				mgr, cleanup := openTestCollectionManagerForTier1(t, false)
				defer cleanup()
				var idxs []IndexDefinition
				if indexed {
					idxs = []IndexDefinition{{Name: "idx_a", Field: "a", ValueType: IndexValueInt64}}
				}
				if _, err := mgr.CreateCollection(&CollectionMeta{
					Name:    "trunc_limit",
					Options: CollectionOptions{DocumentFormat: format},
					Indexes: idxs,
				}); err != nil {
					t.Fatalf("CreateCollection: %v", err)
				}
				c, err := mgr.OpenCollection("trunc_limit")
				if err != nil {
					t.Fatalf("OpenCollection: %v", err)
				}
				for _, id := range []string{"1", "2"} {
					raw := encodeTestDocForFormat(t, format, fmt.Sprintf(`{"_id":%q,"a":1,"b":1}`, id))
					if _, err := c.Insert([]byte(id), raw); err != nil {
						t.Fatalf("Insert %s: %v", id, err)
					}
				}

				filter := DocumentFilter{
					Predicates: []FieldPredicate{
						{Field: "a", Op: FilterOpGte, Value: FieldInt64(0)},
						{Field: "b", Op: FilterOpEq, Value: FieldInt64(1)},
					},
				}
				cnt, err := c.CountDocuments(ctx, filter, CountOptions{Limit: 1, MaxScanDocuments: 1})
				if err != nil || cnt.Count != 1 {
					t.Fatalf("CountDocuments(Limit=1,MaxScan=1)=(%+v, %v), want count=1", cnt, err)
				}
				dist, err := c.Distinct(ctx, "b", filter, DistinctOptions{Limit: 1, MaxScanDocuments: 1})
				if err != nil || len(dist.Values) != 1 {
					t.Fatalf("Distinct(Limit=1,MaxScan=1)=(%+v, %v), want 1 value", dist, err)
				}
				fam, err := c.FindAndModify(ctx, FindAndModifyRequest{
					Filter:           filter,
					Mutation:         &DocumentMutation{Ops: []FieldMutation{{Op: FieldOpSet, Path: "seen", Value: FieldBool(true)}}},
					ReturnNew:        true,
					MaxScanDocuments: 1,
				})
				if err != nil || !fam.Found {
					t.Fatalf("FindAndModify(MaxScan=1)=(%+v, %v), want found=true", fam, err)
				}
				mutRes, err := c.MutateByFilter(ctx, filter, DocumentMutation{
					Ops: []FieldMutation{{Op: FieldOpSet, Path: "seen2", Value: FieldBool(true)}},
				}, MutateByFilterOptions{Multi: false, MaxScanDocuments: 1})
				if err != nil || mutRes.MatchedCount != 1 {
					t.Fatalf("MutateByFilter(Multi=false,MaxScan=1)=(%+v, %v), want matched=1", mutRes, err)
				}
			})
		}
	}
}

func TestImplicitMultiKeyAllowArrayValuesInIndexFallback(t *testing.T) {
	ctx := context.Background()
	for _, vt := range []IndexValueType{IndexValueInt64, IndexValueBSONOrderedV2} {
		t.Run(string(vt), func(t *testing.T) {
			mgr, cleanup := openTestCollectionManagerForTier1(t, false)
			defer cleanup()
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name: "implicit_mk",
				Options: CollectionOptions{
					DocumentFormat:          DocumentFormatJSON,
					AllowArrayValuesInIndex: true,
				},
				Indexes: []IndexDefinition{{Name: "idx_a", Field: "a", ValueType: vt}},
			}); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			c, err := mgr.OpenCollection("implicit_mk")
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}
			if _, err := c.Insert([]byte("1"), []byte(`{"_id":"1","a":5}`)); err != nil {
				t.Fatalf("Insert 1: %v", err)
			}
			if _, err := c.Insert([]byte("2"), []byte(`{"_id":"2","a":12}`)); err != nil {
				t.Fatalf("Insert 2: %v", err)
			}

			cnt, err := c.CountDocuments(ctx, DocumentFilter{
				Predicates: []FieldPredicate{{Field: "a", Op: FilterOpGte, Value: FieldInt64(0)}},
			}, CountOptions{})
			if err != nil || cnt.Count != 2 || cnt.Covering {
				t.Fatalf("CountDocuments with AllowArrayValuesInIndex=(%+v, %v), want count=2 covering=false", cnt, err)
			}

			dist, err := c.Distinct(ctx, "a", DocumentFilter{}, DistinctOptions{})
			if err != nil || len(dist.Values) != 2 || dist.Covering {
				t.Fatalf("Distinct with AllowArrayValuesInIndex=(%+v, %v), want 2 values covering=false", dist, err)
			}

			fam, err := c.FindAndModify(ctx, FindAndModifyRequest{
				Sort:      &FindAndModifySort{Field: "a", Descending: false},
				Mutation:  &DocumentMutation{Ops: []FieldMutation{{Op: FieldOpSet, Path: "picked", Value: FieldBool(true)}}},
				ReturnNew: true,
			})
			if err != nil || !fam.Found {
				t.Fatalf("FindAndModify with AllowArrayValuesInIndex=(%+v, %v), want found=true", fam, err)
			}
		})
	}
}

func TestJSONSetStringToNonStringSameLiteralNotNoOp(t *testing.T) {
	ctx := context.Background()
	for _, format := range []DocumentFormat{DocumentFormatJSON, DocumentFormatTemplateV1} {
		t.Run(string(format), func(t *testing.T) {
			mgr, cleanup := openTestCollectionManagerForTier1(t, false)
			defer cleanup()
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name:    "noop_type",
				Options: CollectionOptions{DocumentFormat: format},
			}); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			c, err := mgr.OpenCollection("noop_type")
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}
			for _, id := range []string{"d1", "d2"} {
				raw := encodeTestDocForFormat(t, format, fmt.Sprintf(`{"_id":%q,"num":"5","nul":"null","bol":"true","arr":"[]","obj":"{}"}`, id))
				if _, err := c.Insert([]byte(id), raw); err != nil {
					t.Fatalf("Insert %s: %v", id, err)
				}
			}

			mut := DocumentMutation{
				Ops: []FieldMutation{
					{Op: FieldOpSet, Path: "num", Value: FieldInt64(5)},
					{Op: FieldOpSet, Path: "nul", Value: FieldNull()},
					{Op: FieldOpSet, Path: "bol", Value: FieldBool(true)},
					{Op: FieldOpSet, Path: "arr", Value: FieldRawJSON([]byte(`[]`))},
					{Op: FieldOpSet, Path: "obj", Value: FieldRawJSON([]byte(`{}`))},
				},
			}
			r1, err := c.MutateDocument([]byte("d1"), mut, MutateOptions{})
			if err != nil || r1.MatchedCount != 1 || r1.ModifiedCount != 1 {
				t.Fatalf("MutateDocument=(%+v, %v), want matched=1 modified=1", r1, err)
			}
			r2, err := c.MutateByFilter(ctx, DocumentFilter{
				Predicates: []FieldPredicate{{Field: "_id", Op: FilterOpEq, Value: FieldString("d2")}},
			}, mut, MutateByFilterOptions{Multi: true})
			if err != nil || r2.MatchedCount != 1 || r2.ModifiedCount != 1 {
				t.Fatalf("MutateByFilter=(%+v, %v), want matched=1 modified=1", r2, err)
			}

			for _, id := range []string{"d1", "d2"} {
				raw, err := c.Get([]byte(id))
				if err != nil || raw == nil {
					t.Fatalf("Get %s: %v", id, err)
				}
				m := decodeTestDocToMap(t, c, format, raw)
				if v, ok := m["num"].(float64); !ok || v != 5 {
					t.Fatalf("%s num=%#v (%T), want float64(5)", id, m["num"], m["num"])
				}
				if m["nul"] != nil {
					t.Fatalf("%s nul=%#v (%T), want nil", id, m["nul"], m["nul"])
				}
				if v, ok := m["bol"].(bool); !ok || !v {
					t.Fatalf("%s bol=%#v (%T), want bool(true)", id, m["bol"], m["bol"])
				}
				if sl, ok := m["arr"].([]any); !ok || len(sl) != 0 {
					t.Fatalf("%s arr=%#v (%T), want empty []any", id, m["arr"], m["arr"])
				}
				if ob, ok := m["obj"].(map[string]any); !ok || len(ob) != 0 {
					t.Fatalf("%s obj=%#v (%T), want empty map", id, m["obj"], m["obj"])
				}
			}
		})
	}
}

func TestEmptyArrayMutationsPreserveNonNilArrayAllFormats(t *testing.T) {
	for _, format := range []DocumentFormat{DocumentFormatJSON, DocumentFormatTemplateV1, DocumentFormatBSON} {
		t.Run(string(format), func(t *testing.T) {
			mgr, cleanup := openTestCollectionManagerForTier1(t, false)
			defer cleanup()
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name:    "empty_arr",
				Options: CollectionOptions{DocumentFormat: format},
			}); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			c, err := mgr.OpenCollection("empty_arr")
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}
			if _, err := c.Insert([]byte("1"), encodeTestDocForFormat(t, format, `{"_id":"1","arr":[]}`)); err != nil {
				t.Fatalf("Insert 1: %v", err)
			}

			// $push with empty $each onto existing empty array must be a no-op and preserve [].
			res, err := c.MutateDocument([]byte("1"), DocumentMutation{
				Ops: []FieldMutation{{Op: FieldOpPush, Path: "arr", HasEach: true, Values: nil}},
			}, MutateOptions{})
			if err != nil || res.MatchedCount != 1 || res.ModifiedCount != 0 {
				t.Fatalf("empty $push $each on []=(%+v, %v), want matched=1 modified=0", res, err)
			}
			// Subsequent $push must succeed (field is still an array, not null).
			res2, err := c.MutateDocument([]byte("1"), DocumentMutation{
				Ops: []FieldMutation{{Op: FieldOpPush, Path: "arr", Value: FieldInt64(42)}},
			}, MutateOptions{})
			if err != nil || res2.MatchedCount != 1 || res2.ModifiedCount != 1 {
				t.Fatalf("follow-up $push 42=(%+v, %v), want matched=1 modified=1", res2, err)
			}
			// $push with empty $each onto missing field must create [] (not null).
			res3, err := c.MutateDocument([]byte("1"), DocumentMutation{
				Ops: []FieldMutation{{Op: FieldOpPush, Path: "missing_arr", HasEach: true, Values: nil}},
			}, MutateOptions{})
			if err != nil || res3.MatchedCount != 1 || res3.ModifiedCount != 1 {
				t.Fatalf("empty $push $each on missing field=(%+v, %v), want matched=1 modified=1", res3, err)
			}
			raw, err := c.Get([]byte("1"))
			if err != nil || raw == nil {
				t.Fatalf("Get 1: %v", err)
			}
			m := decodeTestDocToMap(t, c, format, raw)
			if sl, ok := m["arr"].([]any); !ok || len(sl) != 1 || sl[0] != float64(42) {
				t.Fatalf("arr=%#v (%T), want [42]", m["arr"], m["arr"])
			}
			if sl, ok := m["missing_arr"].([]any); !ok || len(sl) != 0 {
				t.Fatalf("missing_arr=%#v (%T), want empty []any", m["missing_arr"], m["missing_arr"])
			}
		})
	}
}

func TestSingleDocumentCandidateRecheckDriftContinuesScanAllFormats(t *testing.T) {
	ctx := context.Background()
	filter := DocumentFilter{
		Predicates: []FieldPredicate{{Field: "status", Op: FilterOpEq, Value: FieldString("ready")}},
	}
	for _, format := range []DocumentFormat{DocumentFormatJSON, DocumentFormatTemplateV1, DocumentFormatBSON} {
		for _, indexed := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s_indexed_%t", format, indexed), func(t *testing.T) {
				setup := func(t *testing.T) (*Collection, func()) {
					t.Helper()
					mgr, cleanup := openTestCollectionManagerForTier1(t, false)
					var idxs []IndexDefinition
					if indexed {
						idxs = []IndexDefinition{{Name: "idx_status", Field: "status", ValueType: IndexValueString}}
					}
					if _, err := mgr.CreateCollection(&CollectionMeta{
						Name:    "drift",
						Options: CollectionOptions{DocumentFormat: format},
						Indexes: idxs,
					}); err != nil {
						cleanup()
						t.Fatalf("CreateCollection: %v", err)
					}
					c, err := mgr.OpenCollection("drift")
					if err != nil {
						cleanup()
						t.Fatalf("OpenCollection: %v", err)
					}
					for _, id := range []string{"1", "2"} {
						raw := encodeTestDocForFormat(t, format, fmt.Sprintf(`{"_id":%q,"status":"ready"}`, id))
						if _, err := c.Insert([]byte(id), raw); err != nil {
							cleanup()
							t.Fatalf("Insert %s: %v", id, err)
						}
					}
					return c, cleanup
				}

				// 1. Unchanged first document succeeds immediately with MaxScanDocuments=1.
				t.Run("unchanged_first_doc", func(t *testing.T) {
					c, cleanup := setup(t)
					defer cleanup()

					mRes, err := c.MutateByFilter(ctx, filter, DocumentMutation{
						Ops: []FieldMutation{{Op: FieldOpSet, Path: "picked", Value: FieldBool(true)}},
					}, MutateByFilterOptions{Multi: false, MaxScanDocuments: 1})
					if err != nil || mRes.MatchedCount != 1 || mRes.ModifiedCount != 1 {
						t.Fatalf("MutateByFilter unchanged=(%+v, %v), want matched=1 modified=1", mRes, err)
					}
					famRes, err := c.FindAndModify(ctx, FindAndModifyRequest{
						Filter:           filter,
						Mutation:         &DocumentMutation{Ops: []FieldMutation{{Op: FieldOpSet, Path: "fam", Value: FieldBool(true)}}},
						ReturnNew:        true,
						MaxScanDocuments: 1,
					})
					if err != nil || !famRes.Found {
						t.Fatalf("FindAndModify unchanged=(%+v, %v), want found=true", famRes, err)
					}
					delN, err := c.DeleteByFilter(ctx, filter, DeleteByFilterOptions{Multi: false, MaxScanDocuments: 1})
					if err != nil || delN != 1 {
						t.Fatalf("DeleteByFilter unchanged=(%d, %v), want 1", delN, err)
					}
				})

				// 2. Concurrent drift on first candidate continues to second match without spurious upsert.
				t.Run("drift_continues_to_second_match", func(t *testing.T) {
					c, cleanup := setup(t)
					defer cleanup()

					installDriftHook := func(c *Collection) {
						fired := false
						var fn func([]byte)
						fn = func(id []byte) {
							if !fired && string(id) == "1" {
								fired = true
								_, _ = c.MutateDocument([]byte("1"), DocumentMutation{
									Ops: []FieldMutation{{Op: FieldOpSet, Path: "status", Value: FieldString("taken")}},
								}, MutateOptions{})
							}
						}
						c.testBeforeSingleCandidateRecheckHook.Store(&fn)
					}

					// 2a. MutateByFilter(!Multi, Upsert=true) must update doc "2" and NOT upsert "3".
					installDriftHook(c)
					mRes, err := c.MutateByFilter(ctx, filter, DocumentMutation{
						Ops: []FieldMutation{{Op: FieldOpSet, Path: "winner", Value: FieldString("mutate")}},
					}, MutateByFilterOptions{Multi: false, Upsert: true, UpsertID: []byte("3"), MaxScanDocuments: 2})
					c.testBeforeSingleCandidateRecheckHook.Store(nil)
					if err != nil || mRes.MatchedCount != 1 || mRes.ModifiedCount != 1 || len(mRes.UpsertedID) != 0 {
						t.Fatalf("MutateByFilter drift=(%+v, %v), want matched=1 modified=1 no upsert", mRes, err)
					}
					if raw3, _ := c.Get([]byte("3")); raw3 != nil {
						t.Fatalf("MutateByFilter drift inserted spurious upsert doc 3")
					}
					raw2, err := c.Get([]byte("2"))
					if err != nil || raw2 == nil {
						t.Fatalf("Get 2: %v", err)
					}
					if m := decodeTestDocToMap(t, c, format, raw2); m["winner"] != "mutate" {
						t.Fatalf("doc 2 winner=%v want mutate", m["winner"])
					}

					// 2b. FindAndModify(Upsert=true) must update doc "2" and NOT upsert "3".
					_, _ = c.MutateDocument([]byte("1"), DocumentMutation{
						Ops: []FieldMutation{{Op: FieldOpSet, Path: "status", Value: FieldString("ready")}},
					}, MutateOptions{})
					installDriftHook(c)
					famRes, err := c.FindAndModify(ctx, FindAndModifyRequest{
						Filter:           filter,
						Mutation:         &DocumentMutation{Ops: []FieldMutation{{Op: FieldOpSet, Path: "winner", Value: FieldString("fam")}}},
						ReturnNew:        true,
						Upsert:           true,
						UpsertID:         []byte("3"),
						MaxScanDocuments: 2,
					})
					c.testBeforeSingleCandidateRecheckHook.Store(nil)
					if err != nil || !famRes.Found || famRes.Upserted {
						t.Fatalf("FindAndModify drift=(%+v, %v), want found=true upserted=false", famRes, err)
					}
					if raw3, _ := c.Get([]byte("3")); raw3 != nil {
						t.Fatalf("FindAndModify drift inserted spurious upsert doc 3")
					}
					raw2, _ = c.Get([]byte("2"))
					if m := decodeTestDocToMap(t, c, format, raw2); m["winner"] != "fam" {
						t.Fatalf("doc 2 winner=%v want fam", m["winner"])
					}

					// 2c. DeleteByFilter(!Multi) must skip drifted doc "1" and delete doc "2".
					_, _ = c.MutateDocument([]byte("1"), DocumentMutation{
						Ops: []FieldMutation{{Op: FieldOpSet, Path: "status", Value: FieldString("ready")}},
					}, MutateOptions{})
					installDriftHook(c)
					delN, err := c.DeleteByFilter(ctx, filter, DeleteByFilterOptions{Multi: false, MaxScanDocuments: 2})
					c.testBeforeSingleCandidateRecheckHook.Store(nil)
					if err != nil || delN != 1 {
						t.Fatalf("DeleteByFilter drift=(%d, %v), want 1", delN, err)
					}
					if raw2, _ := c.Get([]byte("2")); raw2 != nil {
						t.Fatalf("DeleteByFilter drift failed to delete doc 2")
					}
				})

				// 3. MaxScanDocuments=1 is enforced during continued selection after drift.
				t.Run("max_scan_enforced_after_drift", func(t *testing.T) {
					c, cleanup := setup(t)
					defer cleanup()

					fired := false
					var fn func([]byte)
					fn = func(id []byte) {
						if !fired && string(id) == "1" {
							fired = true
							_, _ = c.MutateDocument([]byte("1"), DocumentMutation{
								Ops: []FieldMutation{{Op: FieldOpSet, Path: "status", Value: FieldString("taken")}},
							}, MutateOptions{})
						}
					}
					c.testBeforeSingleCandidateRecheckHook.Store(&fn)
					_, err := c.MutateByFilter(ctx, filter, DocumentMutation{
						Ops: []FieldMutation{{Op: FieldOpSet, Path: "winner", Value: FieldString("nope")}},
					}, MutateByFilterOptions{Multi: false, MaxScanDocuments: 1})
					c.testBeforeSingleCandidateRecheckHook.Store(nil)
					if err == nil || !strings.Contains(err.Error(), "max scan limit") {
						t.Fatalf("MutateByFilter drift over MaxScanDocuments=1 err=%v, want max scan limit error", err)
					}
				})
			})
		}
	}
}

func TestFindAndModifyIndexedSortStopsEarlyAllFormats(t *testing.T) {
	ctx := context.Background()
	for _, format := range []DocumentFormat{DocumentFormatTemplateV1, DocumentFormatBSON, DocumentFormatJSON} {
		for _, standalone := range []bool{false, true} {
			name := fmt.Sprintf("%s_standalone_%t", format, standalone)
			t.Run(name, func(t *testing.T) {
				mgr, cleanup := openTestCollectionManagerForTier1(t, standalone)
				defer cleanup()
				if _, err := mgr.CreateCollection(&CollectionMeta{
					Name:    "queue",
					Options: CollectionOptions{DocumentFormat: format},
					Indexes: []IndexDefinition{{Name: "priority_1", Field: "priority", ValueType: IndexValueBSONOrderedV2}},
				}); err != nil {
					t.Fatalf("CreateCollection: %v", err)
				}
				c, err := mgr.OpenCollection("queue")
				if err != nil {
					t.Fatalf("OpenCollection: %v", err)
				}
				for i := 1; i <= 50; i++ {
					id := fmt.Sprintf("j%02d", i)
					state := "skip"
					if i == 1 || i == 10 {
						state = "ready"
					}
					raw := fmt.Sprintf(`{"_id":%q,"priority":%d,"state":%q}`, id, i, state)
					if _, err := c.Insert([]byte(id), encodeTestDocForFormat(t, format, raw)); err != nil {
						t.Fatalf("Insert %s: %v", id, err)
					}
				}

				// 1. Empty filter + MaxScanDocuments==0 pops priority=1 in O(1).
				res1, err := c.FindAndModify(ctx, FindAndModifyRequest{
					Sort:   &FindAndModifySort{Field: "priority", Descending: false},
					Remove: true,
				})
				if err != nil || !res1.Found {
					t.Fatalf("FindAndModify empty filter=(%+v, %v), want Found=true", res1, err)
				}
				if raw, err := c.Get([]byte("j01")); err != nil || len(raw) != 0 {
					t.Fatalf("j01 after indexed FindAndModify remove=(%q, %v), want missing", raw, err)
				}

				// 2. Selective filter + MaxScanDocuments==0 skips priorities 2..9 and pops priority=10.
				res2, err := c.FindAndModify(ctx, FindAndModifyRequest{
					Filter: DocumentFilter{
						Predicates: []FieldPredicate{{Field: "state", Op: FilterOpEq, Value: FieldString("ready")}},
					},
					Sort:   &FindAndModifySort{Field: "priority", Descending: false},
					Remove: true,
				})
				if err != nil || !res2.Found {
					t.Fatalf("FindAndModify filtered=(%+v, %v), want Found=true", res2, err)
				}
				if raw, err := c.Get([]byte("j10")); err != nil || len(raw) != 0 {
					t.Fatalf("j10 after filtered indexed FindAndModify remove=(%q, %v), want missing", raw, err)
				}

				// 3. Bounded MaxScanDocuments returns max scan error when no match is within limit.
				_, err = c.FindAndModify(ctx, FindAndModifyRequest{
					Filter: DocumentFilter{
						Predicates: []FieldPredicate{{Field: "state", Op: FilterOpEq, Value: FieldString("ready")}},
					},
					Sort:             &FindAndModifySort{Field: "priority", Descending: false},
					Remove:           true,
					MaxScanDocuments: 5,
				})
				if err == nil || !strings.Contains(err.Error(), "max scan limit") {
					t.Fatalf("FindAndModify over MaxScanDocuments=5 err=%v, want max scan limit error", err)
				}
			})
		}
	}
}

func TestDocumentMutationBufferedReadYourOwnWritesAndIndexConsistency(t *testing.T) {
	profiles := []struct {
		name       string
		commandWAL bool
		durability backenddb.DurabilityMode
	}{
		{name: "command_wal_durable", commandWAL: true, durability: backenddb.DurabilityDurable},
		{name: "command_wal_relaxed", commandWAL: true, durability: backenddb.DurabilityWALOnRelaxed},
		{name: "no_wal_fast", commandWAL: false, durability: backenddb.DurabilityWALOffRelaxed},
	}
	formats := []DocumentFormat{DocumentFormatTemplateV1, DocumentFormatBSON, DocumentFormatJSON}

	for _, prof := range profiles {
		for _, format := range formats {
			t.Run(prof.name+"/"+string(format), func(t *testing.T) {
				db, err := backenddb.Open(backenddb.Options{
					Dir:                    t.TempDir(),
					CommandWAL:             prof.commandWAL,
					Durability:             prof.durability,
					DisableBackgroundPrune: true,
				})
				if err != nil {
					t.Fatalf("open db: %v", err)
				}
				mgr := NewCollectionManager(db)
				defer func() {
					_ = mgr.Close()
					_ = db.Close()
				}()

				if _, err := mgr.CreateCollection(&CollectionMeta{
					Name: "users",
					Indexes: []IndexDefinition{
						{Name: "by_age", Field: "age", ValueType: IndexValueInt64},
						{Name: "by_email", Field: "email", ValueType: IndexValueString, Unique: true},
					},
					Options: CollectionOptions{
						DocumentFormat:        format,
						BufferedIndexedWrites: true,
					},
				}); err != nil {
					t.Fatalf("create collection: %v", err)
				}
				col, err := mgr.OpenCollection("users")
				if err != nil {
					t.Fatalf("open collection: %v", err)
				}

				seedIDs := [][]byte{[]byte("u1"), []byte("u2")}
				seedDocs := [][]byte{
					encodeTestDocForFormat(t, format, `{"_id":"u1","age":30,"email":"u1@example.com","score":10,"tier1_min":50,"tier1_max":5}`),
					encodeTestDocForFormat(t, format, `{"_id":"u2","age":40,"email":"u2@example.com","score":20,"tier1_min":60,"tier1_max":6}`),
				}
				if _, err := col.InsertBatch(seedIDs, seedDocs); err != nil {
					t.Fatalf("seed InsertBatch: %v", err)
				}
				if err := col.Flush(); err != nil {
					t.Fatalf("seed Flush: %v", err)
				}

				// 1. Non-indexed $set, $inc, and $min/$max/$currentDate should stage in the
				// buffered write domain without forcing a per-call publish, while remaining
				// immediately visible to Get and keeping secondary index lookups consistent.
				if res, err := col.MutateDocument([]byte("u1"), DocumentMutation{
					Ops: []FieldMutation{{Op: FieldOpSet, Path: "score", Value: FieldInt64(15)}},
				}, MutateOptions{}); err != nil || res.MatchedCount != 1 || res.ModifiedCount != 1 {
					t.Fatalf("MutateDocument $set=(%+v, %v)", res, err)
				}
				if res, err := col.MutateDocument([]byte("u1"), DocumentMutation{
					Ops: []FieldMutation{{Op: FieldOpInc, Path: "score", Value: FieldInt64(7)}},
				}, MutateOptions{}); err != nil || res.MatchedCount != 1 || res.ModifiedCount != 1 {
					t.Fatalf("MutateDocument $inc=(%+v, %v)", res, err)
				}
				if res, err := col.MutateDocument([]byte("u1"), DocumentMutation{
					Ops: []FieldMutation{
						{Op: FieldOpMin, Path: "tier1_min", Value: FieldInt64(25)},
						{Op: FieldOpMax, Path: "tier1_max", Value: FieldInt64(99)},
						{Op: FieldOpCurrentDate, Path: "tier1_ts"},
					},
				}, MutateOptions{}); err != nil || res.MatchedCount != 1 || res.ModifiedCount != 1 {
					t.Fatalf("MutateDocument extended=(%+v, %v)", res, err)
				}

				// Read-your-own-writes immediately before Flush.
				rawU1, err := col.Get([]byte("u1"))
				if err != nil || len(rawU1) == 0 {
					t.Fatalf("Get(u1)=(%d bytes, %v)", len(rawU1), err)
				}
				docU1 := decodeTestDocToMap(t, col, format, rawU1)
				if got := docU1["score"]; got != float64(22) {
					t.Fatalf("u1.score=%v want 22", got)
				}
				if got := docU1["tier1_min"]; got != float64(25) {
					t.Fatalf("u1.tier1_min=%v want 25", got)
				}
				if got := docU1["tier1_max"]; got != float64(99) {
					t.Fatalf("u1.tier1_max=%v want 99", got)
				}
				if _, ok := docU1["tier1_ts"]; !ok {
					t.Fatalf("u1.tier1_ts missing after $currentDate: %v", docU1)
				}

				// Secondary index lookup must still match u1 at age=30.
				ids, _, err := col.FindByIndexRange("by_age", IndexRangeOptions{
					Lower: IndexRangeBound{Value: int64(30), Inclusive: true},
					Upper: IndexRangeBound{Value: int64(30), Inclusive: true},
				})
				if err != nil || len(ids) != 1 || string(ids[0]) != "u1" {
					t.Fatalf("FindByIndexRange(age=30)=(%q, %v), want [u1]", ids, err)
				}

				// 2. New template introduction (TD1T) via adding a brand-new field + $unset.
				if res, err := col.MutateDocument([]byte("u2"), DocumentMutation{
					Ops: []FieldMutation{
						{Op: FieldOpSet, Path: "brand_new_field", Value: FieldString("hello-td1t")},
						{Op: FieldOpUnset, Path: "tier1_max"},
					},
				}, MutateOptions{}); err != nil || res.MatchedCount != 1 || res.ModifiedCount != 1 {
					t.Fatalf("MutateDocument new-template=(%+v, %v)", res, err)
				}
				rawU2, err := col.Get([]byte("u2"))
				if err != nil || len(rawU2) == 0 {
					t.Fatalf("Get(u2)=(%d bytes, %v)", len(rawU2), err)
				}
				docU2 := decodeTestDocToMap(t, col, format, rawU2)
				if got := docU2["brand_new_field"]; got != "hello-td1t" {
					t.Fatalf("u2.brand_new_field=%v want hello-td1t", got)
				}
				if _, exists := docU2["tier1_max"]; exists {
					t.Fatalf("u2.tier1_max should have been unset: %v", docU2)
				}

				// 3. Indexed field updates + unique conflict rejection + JSON indexState coherency.
				if _, err := col.MutateDocument([]byte("u1"), DocumentMutation{
					Ops: []FieldMutation{{Op: FieldOpSet, Path: "email", Value: FieldString("u2@example.com")}},
				}, MutateOptions{}); !errors.Is(err, ErrUniqueIndexConflict) {
					t.Fatalf("unique conflict err=%v want ErrUniqueIndexConflict", err)
				}
				if res, err := col.MutateDocument([]byte("u1"), DocumentMutation{
					Ops: []FieldMutation{{Op: FieldOpSet, Path: "age", Value: FieldInt64(35)}},
				}, MutateOptions{}); err != nil || res.MatchedCount != 1 || res.ModifiedCount != 1 {
					t.Fatalf("MutateDocument age=35=(%+v, %v)", res, err)
				}
				// Update age a second time to verify JSON indexState had 35 (not stale 30).
				if res, err := col.MutateDocument([]byte("u1"), DocumentMutation{
					Ops: []FieldMutation{{Op: FieldOpSet, Path: "age", Value: FieldInt64(36)}},
				}, MutateOptions{}); err != nil || res.MatchedCount != 1 || res.ModifiedCount != 1 {
					t.Fatalf("MutateDocument age=36=(%+v, %v)", res, err)
				}
				for _, oldAge := range []int64{30, 35} {
					oldIDs, _, err := col.FindByIndexRange("by_age", IndexRangeOptions{
						Lower: IndexRangeBound{Value: oldAge, Inclusive: true},
						Upper: IndexRangeBound{Value: oldAge, Inclusive: true},
					})
					if err != nil || len(oldIDs) != 0 {
						t.Fatalf("stale index entry for age=%d: %q, %v", oldAge, oldIDs, err)
					}
				}
				newIDs, _, err := col.FindByIndexRange("by_age", IndexRangeOptions{
					Lower: IndexRangeBound{Value: int64(36), Inclusive: true},
					Upper: IndexRangeBound{Value: int64(36), Inclusive: true},
				})
				if err != nil || len(newIDs) != 1 || string(newIDs[0]) != "u1" {
					t.Fatalf("FindByIndexRange(age=36)=(%q, %v), want [u1]", newIDs, err)
				}

				// 4. Upsert + EstimatedDocumentCount (Opt-1 liveDocCount exactness).
				if res, err := col.MutateDocument([]byte("u3"), DocumentMutation{
					Ops: []FieldMutation{
						{Op: FieldOpSet, Path: "age", Value: FieldInt64(50)},
						{Op: FieldOpSet, Path: "email", Value: FieldString("u3@example.com")},
						{Op: FieldOpSet, Path: "score", Value: FieldInt64(30)},
					},
				}, MutateOptions{Upsert: true}); err != nil || !res.Upserted {
					t.Fatalf("MutateDocument upsert u3=(%+v, %v)", res, err)
				}
				estCount, err := col.EstimatedDocumentCount()
				if err != nil || estCount != 3 {
					t.Fatalf("EstimatedDocumentCount=(%d, %v), want 3", estCount, err)
				}
			})
		}
	}
}

func TestDocumentMutationBufferedUncheckpointedReopenRecovery(t *testing.T) {
	profiles := []struct {
		name         string
		commandWAL   bool
		durability   backenddb.DurabilityMode
		checkpoint   bool
		simulateDrop bool
	}{
		{name: "command_wal_durable_uncheckpointed", commandWAL: true, durability: backenddb.DurabilityDurable, checkpoint: false, simulateDrop: true},
		{name: "command_wal_relaxed_uncheckpointed", commandWAL: true, durability: backenddb.DurabilityWALOnRelaxed, checkpoint: false, simulateDrop: true},
		{name: "no_wal_fast_checkpointed", commandWAL: false, durability: backenddb.DurabilityWALOffRelaxed, checkpoint: true, simulateDrop: false},
	}
	formats := []DocumentFormat{DocumentFormatTemplateV1, DocumentFormatBSON, DocumentFormatJSON}

	for _, prof := range profiles {
		for _, format := range formats {
			t.Run(prof.name+"/"+string(format), func(t *testing.T) {
				dir := t.TempDir()
				openOpts := backenddb.Options{
					Dir:                    dir,
					CommandWAL:             prof.commandWAL,
					Durability:             prof.durability,
					DisableBackgroundPrune: true,
				}
				db, err := backenddb.Open(openOpts)
				if err != nil {
					t.Fatalf("open db: %v", err)
				}
				mgr := NewCollectionManager(db)
				if _, err := mgr.CreateCollection(&CollectionMeta{
					Name: "items",
					Indexes: []IndexDefinition{
						{Name: "by_age", Field: "age", ValueType: IndexValueInt64},
						{Name: "by_city", Field: "city", ValueType: IndexValueString},
					},
					Options: CollectionOptions{
						DocumentFormat:        format,
						BufferedIndexedWrites: true,
					},
				}); err != nil {
					t.Fatalf("create collection: %v", err)
				}
				col, err := mgr.OpenCollection("items")
				if err != nil {
					t.Fatalf("open collection: %v", err)
				}

				seedIDs := [][]byte{[]byte("d1"), []byte("d2"), []byte("d3")}
				seedDocs := [][]byte{
					encodeTestDocForFormat(t, format, `{"_id":"d1","age":21,"city":"honolulu","score":10,"tier1_min":100,"tier1_max":10}`),
					encodeTestDocForFormat(t, format, `{"_id":"d2","age":22,"city":"hilo","score":20,"tier1_min":200,"tier1_max":20}`),
					encodeTestDocForFormat(t, format, `{"_id":"d3","age":23,"city":"kona","score":30,"tier1_min":300,"tier1_max":30}`),
				}
				if _, err := col.InsertBatch(seedIDs, seedDocs); err != nil {
					t.Fatalf("seed InsertBatch: %v", err)
				}
				if err := col.Flush(); err != nil {
					t.Fatalf("seed Flush: %v", err)
				}
				if err := db.Checkpoint(); err != nil {
					t.Fatalf("seed Checkpoint: %v", err)
				}

				// Perform buffered mutations across $set, $inc, $min/$max/$currentDate,
				// indexed field change, and new-template (TD1T) introduction.
				if _, err := col.MutateDocument([]byte("d1"), DocumentMutation{
					Ops: []FieldMutation{{Op: FieldOpSet, Path: "score", Value: FieldInt64(111)}},
				}, MutateOptions{}); err != nil {
					t.Fatalf("d1 $set: %v", err)
				}
				if _, err := col.MutateDocument([]byte("d1"), DocumentMutation{
					Ops: []FieldMutation{{Op: FieldOpInc, Path: "score", Value: FieldInt64(9)}},
				}, MutateOptions{}); err != nil {
					t.Fatalf("d1 $inc: %v", err)
				}
				if _, err := col.MutateDocument([]byte("d2"), DocumentMutation{
					Ops: []FieldMutation{
						{Op: FieldOpMin, Path: "tier1_min", Value: FieldInt64(50)},
						{Op: FieldOpMax, Path: "tier1_max", Value: FieldInt64(500)},
						{Op: FieldOpCurrentDate, Path: "tier1_ts"},
					},
				}, MutateOptions{}); err != nil {
					t.Fatalf("d2 extended: %v", err)
				}
				// New template (TD1T) introduction on d3 + indexed age update on d3.
				if _, err := col.MutateDocument([]byte("d3"), DocumentMutation{
					Ops: []FieldMutation{
						{Op: FieldOpSet, Path: "new_schema_tag", Value: FieldString("v2-td1t")},
						{Op: FieldOpSet, Path: "age", Value: FieldInt64(99)},
					},
				}, MutateOptions{}); err != nil {
					t.Fatalf("d3 new-template+indexed: %v", err)
				}
				// Follow up with another buffered non-indexed update after TD1T.
				if _, err := col.MutateDocument([]byte("d3"), DocumentMutation{
					Ops: []FieldMutation{{Op: FieldOpInc, Path: "score", Value: FieldInt64(5)}},
				}, MutateOptions{}); err != nil {
					t.Fatalf("d3 post-td1t $inc: %v", err)
				}

				if prof.checkpoint {
					if err := col.Flush(); err != nil {
						t.Fatalf("Flush before checkpoint: %v", err)
					}
					if err := db.Checkpoint(); err != nil {
						t.Fatalf("Checkpoint: %v", err)
					}
					if err := mgr.Close(); err != nil {
						t.Fatalf("mgr.Close: %v", err)
					}
				} else if !prof.simulateDrop {
					if err := mgr.Close(); err != nil {
						t.Fatalf("mgr.Close: %v", err)
					}
				}
				// For command_wal_* uncheckpointed profiles, close db directly WITHOUT
				// mgr.Close()/Flush()/Checkpoint() so Command-WAL replay must recover
				// all buffered mutations!
				if err := db.Close(); err != nil {
					t.Fatalf("db.Close: %v", err)
				}

				// Reopen and verify full recovery.
				reopenDB, err := backenddb.Open(openOpts)
				if err != nil {
					t.Fatalf("reopen db: %v", err)
				}
				reopenMgr := NewCollectionManager(reopenDB)
				defer func() {
					_ = reopenMgr.Close()
					_ = reopenDB.Close()
				}()
				reopenCol, err := reopenMgr.OpenCollection("items")
				if err != nil {
					t.Fatalf("reopen OpenCollection: %v", err)
				}

				rawD1, err := reopenCol.Get([]byte("d1"))
				if err != nil || len(rawD1) == 0 {
					t.Fatalf("reopen Get(d1)=(%d, %v)", len(rawD1), err)
				}
				docD1 := decodeTestDocToMap(t, reopenCol, format, rawD1)
				if docD1["score"] != float64(120) {
					t.Fatalf("reopen d1.score=%v want 120", docD1["score"])
				}

				rawD2, err := reopenCol.Get([]byte("d2"))
				if err != nil || len(rawD2) == 0 {
					t.Fatalf("reopen Get(d2)=(%d, %v)", len(rawD2), err)
				}
				docD2 := decodeTestDocToMap(t, reopenCol, format, rawD2)
				if docD2["tier1_min"] != float64(50) || docD2["tier1_max"] != float64(500) {
					t.Fatalf("reopen d2 min/max=(%v, %v) want (50, 500)", docD2["tier1_min"], docD2["tier1_max"])
				}
				if _, ok := docD2["tier1_ts"]; !ok {
					t.Fatalf("reopen d2.tier1_ts missing")
				}

				rawD3, err := reopenCol.Get([]byte("d3"))
				if err != nil || len(rawD3) == 0 {
					t.Fatalf("reopen Get(d3)=(%d, %v)", len(rawD3), err)
				}
				docD3 := decodeTestDocToMap(t, reopenCol, format, rawD3)
				if docD3["new_schema_tag"] != "v2-td1t" || docD3["age"] != float64(99) || docD3["score"] != float64(35) {
					t.Fatalf("reopen d3=%v want new_schema_tag=v2-td1t age=99 score=35", docD3)
				}

				// Verify secondary index after reopen AND subsequent indexed mutation (JSON indexState check).
				ids99, _, err := reopenCol.FindByIndexRange("by_age", IndexRangeOptions{
					Lower: IndexRangeBound{Value: int64(99), Inclusive: true},
					Upper: IndexRangeBound{Value: int64(99), Inclusive: true},
				})
				if err != nil || len(ids99) != 1 || string(ids99[0]) != "d3" {
					t.Fatalf("reopen FindByIndexRange(age=99)=(%q, %v), want [d3]", ids99, err)
				}
				if _, err := reopenCol.MutateDocument([]byte("d3"), DocumentMutation{
					Ops: []FieldMutation{{Op: FieldOpSet, Path: "age", Value: FieldInt64(100)}},
				}, MutateOptions{}); err != nil {
					t.Fatalf("post-reopen indexed update d3: %v", err)
				}
				ids99After, _, err := reopenCol.FindByIndexRange("by_age", IndexRangeOptions{
					Lower: IndexRangeBound{Value: int64(99), Inclusive: true},
					Upper: IndexRangeBound{Value: int64(99), Inclusive: true},
				})
				if err != nil || len(ids99After) != 0 {
					t.Fatalf("post-reopen stale age=99 entry: %q, %v", ids99After, err)
				}
				ids100, _, err := reopenCol.FindByIndexRange("by_age", IndexRangeOptions{
					Lower: IndexRangeBound{Value: int64(100), Inclusive: true},
					Upper: IndexRangeBound{Value: int64(100), Inclusive: true},
				})
				if err != nil || len(ids100) != 1 || string(ids100[0]) != "d3" {
					t.Fatalf("post-reopen FindByIndexRange(age=100)=(%q, %v), want [d3]", ids100, err)
				}
			})
		}
	}
}

func TestDocumentMutationBufferedConcurrentWritersAndReadersRace(t *testing.T) {
	profiles := []struct {
		name       string
		commandWAL bool
		durability backenddb.DurabilityMode
	}{
		{name: "command_wal_relaxed", commandWAL: true, durability: backenddb.DurabilityWALOnRelaxed},
		{name: "no_wal_fast", commandWAL: false, durability: backenddb.DurabilityWALOffRelaxed},
	}
	formats := []DocumentFormat{DocumentFormatTemplateV1, DocumentFormatBSON, DocumentFormatJSON}

	for _, prof := range profiles {
		for _, format := range formats {
			t.Run(prof.name+"/"+string(format), func(t *testing.T) {
				db, err := backenddb.Open(backenddb.Options{
					Dir:                    t.TempDir(),
					CommandWAL:             prof.commandWAL,
					Durability:             prof.durability,
					DisableBackgroundPrune: true,
				})
				if err != nil {
					t.Fatalf("open db: %v", err)
				}
				mgr := NewCollectionManager(db)
				defer func() {
					_ = mgr.Close()
					_ = db.Close()
				}()

				if _, err := mgr.CreateCollection(&CollectionMeta{
					Name: "concurrent_items",
					Indexes: []IndexDefinition{
						{Name: "by_age", Field: "age", ValueType: IndexValueInt64},
						{Name: "by_city", Field: "city", ValueType: IndexValueString},
					},
					Options: CollectionOptions{
						DocumentFormat:        format,
						BufferedIndexedWrites: true,
					},
				}); err != nil {
					t.Fatalf("create collection: %v", err)
				}
				col, err := mgr.OpenCollection("concurrent_items")
				if err != nil {
					t.Fatalf("open collection: %v", err)
				}

				const docCount = 32
				ids := make([][]byte, docCount)
				docs := make([][]byte, docCount)
				for i := 0; i < docCount; i++ {
					ids[i] = []byte(fmt.Sprintf("doc-%02d", i))
					docs[i] = encodeTestDocForFormat(t, format, fmt.Sprintf(`{"_id":"doc-%02d","age":%d,"city":"city-%d","score":0,"tier1_min":1000,"tier1_max":0}`, i, 20+i, i%4))
				}
				if _, err := col.InsertBatch(ids, docs); err != nil {
					t.Fatalf("seed InsertBatch: %v", err)
				}
				if err := col.Flush(); err != nil {
					t.Fatalf("seed Flush: %v", err)
				}

				const workers = 4
				const iters = 40
				errCh := make(chan error, workers+2)
				doneWriters := make(chan struct{})
				var wg sync.WaitGroup
				for w := 0; w < workers; w++ {
					workerID := w
					wg.Add(1)
					go func() {
						defer wg.Done()
						for i := 0; i < iters; i++ {
							docIdx := (workerID*iters + i) % docCount
							var mut DocumentMutation
							switch i % 4 {
							case 0:
								mut = DocumentMutation{Ops: []FieldMutation{{Op: FieldOpSet, Path: "score", Value: FieldInt64(int64(workerID*1000 + i))}}}
							case 1:
								mut = DocumentMutation{Ops: []FieldMutation{{Op: FieldOpInc, Path: "score", Value: FieldInt64(1)}}}
							case 2:
								mut = DocumentMutation{Ops: []FieldMutation{
									{Op: FieldOpMin, Path: "tier1_min", Value: FieldInt64(int64(500 - i))},
									{Op: FieldOpMax, Path: "tier1_max", Value: FieldInt64(int64(i + 1))},
									{Op: FieldOpCurrentDate, Path: "tier1_ts"},
								}}
							default:
								mut = DocumentMutation{Ops: []FieldMutation{{Op: FieldOpSet, Path: fmt.Sprintf("tag_%d", workerID), Value: FieldString("ok")}}}
							}
							res, mErr := col.MutateDocument(ids[docIdx], mut, MutateOptions{})
							if mErr != nil {
								errCh <- fmt.Errorf("worker %d iter %d: %w", workerID, i, mErr)
								return
							}
							if res.MatchedCount != 1 {
								errCh <- fmt.Errorf("worker %d iter %d matched=%d want 1", workerID, i, res.MatchedCount)
								return
							}
						}
					}()
				}

				var readerWG sync.WaitGroup
				for r := 0; r < 2; r++ {
					readerID := r
					readerWG.Add(1)
					go func() {
						defer readerWG.Done()
						for i := 0; ; i++ {
							select {
							case <-doneWriters:
								return
							default:
							}
							if _, gErr := col.Get(ids[(readerID+i)%docCount]); gErr != nil {
								errCh <- fmt.Errorf("reader %d Get: %w", readerID, gErr)
								return
							}
							if _, _, fErr := col.FindByIndexRange("by_age", IndexRangeOptions{
								Lower: IndexRangeBound{Value: int64(20), Inclusive: true},
								Upper: IndexRangeBound{Value: int64(25), Inclusive: true},
							}); fErr != nil {
								errCh <- fmt.Errorf("reader %d FindByIndexRange: %w", readerID, fErr)
								return
							}
						}
					}()
				}

				wg.Wait()
				close(doneWriters)
				readerWG.Wait()
				close(errCh)
				for e := range errCh {
					t.Fatal(e)
				}

				est, err := col.EstimatedDocumentCount()
				if err != nil || est != docCount {
					t.Fatalf("EstimatedDocumentCount=(%d, %v), want %d", est, err, docCount)
				}
				if err := col.Flush(); err != nil {
					t.Fatalf("final Flush: %v", err)
				}
			})
		}
	}
}

func BenchmarkMutateDocumentAllFormats(b *testing.B) {
	profiles := []struct {
		name       string
		commandWAL bool
		durability backenddb.DurabilityMode
	}{
		{name: "command_wal_relaxed", commandWAL: true, durability: backenddb.DurabilityWALOnRelaxed},
		{name: "no_wal_fast", commandWAL: false, durability: backenddb.DurabilityWALOffRelaxed},
	}
	formats := []struct {
		name   string
		format DocumentFormat
	}{
		{name: "template_v1", format: DocumentFormatTemplateV1},
		{name: "bson", format: DocumentFormatBSON},
		{name: "json", format: DocumentFormatJSON},
	}
	ops := []struct {
		name string
		mut  func(i int) DocumentMutation
	}{
		{
			name: "set",
			mut: func(i int) DocumentMutation {
				return DocumentMutation{
					Ops: []FieldMutation{{Op: FieldOpSet, Path: "score", Value: FieldInt64(int64(100 + i))}},
				}
			},
		},
		{
			name: "inc",
			mut: func(i int) DocumentMutation {
				return DocumentMutation{
					Ops: []FieldMutation{{Op: FieldOpInc, Path: "score", Value: FieldInt64(1)}},
				}
			},
		},
		{
			name: "extended",
			mut: func(i int) DocumentMutation {
				return DocumentMutation{
					Ops: []FieldMutation{
						{Op: FieldOpMin, Path: "tier1_min", Value: FieldInt64(int64(1000 - (i % 500)))},
						{Op: FieldOpMax, Path: "tier1_max", Value: FieldInt64(int64(i % 500))},
						{Op: FieldOpCurrentDate, Path: "tier1_ts"},
					},
				}
			},
		},
	}

	const seedCount = 256
	for _, prof := range profiles {
		for _, fmtSpec := range formats {
			for _, op := range ops {
				b.Run(prof.name+"/"+fmtSpec.name+"/"+op.name, func(b *testing.B) {
					db, err := backenddb.Open(backenddb.Options{
						Dir:                    b.TempDir(),
						CommandWAL:             prof.commandWAL,
						Durability:             prof.durability,
						DisableBackgroundPrune: true,
					})
					if err != nil {
						b.Fatalf("open db: %v", err)
					}
					mgr := NewCollectionManager(db)
					defer func() {
						_ = mgr.Close()
						_ = db.Close()
					}()
					if _, err := mgr.CreateCollection(&CollectionMeta{
						Name: "items",
						Indexes: []IndexDefinition{
							{Name: "by_age", Field: "age", ValueType: IndexValueInt64},
							{Name: "by_city", Field: "city", ValueType: IndexValueString},
						},
						Options: CollectionOptions{
							DocumentFormat:        fmtSpec.format,
							BufferedIndexedWrites: true,
						},
					}); err != nil {
						b.Fatalf("create collection: %v", err)
					}
					col, err := mgr.OpenCollection("items")
					if err != nil {
						b.Fatalf("open collection: %v", err)
					}

					ids := make([][]byte, seedCount)
					docs := make([][]byte, seedCount)
					for i := 0; i < seedCount; i++ {
						ids[i] = []byte(fmt.Sprintf("doc-%04d", i))
						docs[i] = encodeTestDocForFormat(b, fmtSpec.format, fmt.Sprintf(`{"_id":"doc-%04d","age":%d,"city":"city-%d","score":%d,"tier1_min":500,"tier1_max":10,"tier1_ts":"2026-01-01T00:00:00Z"}`, i, 20+(i%50), i%10, i))
					}
					if _, err := col.InsertBatch(ids, docs); err != nil {
						b.Fatalf("seed InsertBatch: %v", err)
					}
					if err := col.Flush(); err != nil {
						b.Fatalf("seed Flush: %v", err)
					}

					b.ReportAllocs()
					b.ResetTimer()
					for i := 0; i < b.N; i++ {
						res, err := col.MutateDocument(ids[i%seedCount], op.mut(i), MutateOptions{})
						if err != nil {
							b.Fatalf("MutateDocument: %v", err)
						}
						if res.MatchedCount != 1 {
							b.Fatalf("MutateDocument matched=%d want 1", res.MatchedCount)
						}
					}
					b.StopTimer()
				})
			}
		}
	}
}

func TestTemplateV1ExtendedFieldAddingFastPathZeroAllocs(t *testing.T) {
	baseJSON := []byte(`{"_id":"doc-1","age":30,"city":"austin","score":100}`)
	targetJSON := []byte(`{"_id":"doc-1","age":30,"city":"austin","score":105,"tier1_max":42,"tier1_min":500,"tier1_mul":0,"tier1_ts":"2026-06-01T12:00:00Z"}`)

	baseEncoded := encodeTestDocForFormat(t, DocumentFormatTemplateV1, string(baseJSON))
	targetEncoded := encodeTestDocForFormat(t, DocumentFormatTemplateV1, string(targetJSON))
	resolver := &templateV1MemoryResolver{}
	opts := collectionOptions{
		documentFormat:   DocumentFormatTemplateV1,
		templateResolver: resolver,
		learnTemplateIDs: true,
	}
	prepared, _, _, nextRes, err := prepareInsertDocuments([][]byte{baseEncoded, targetEncoded}, opts)
	if err != nil {
		t.Fatalf("prepareInsertDocuments: %v", err)
	}
	current := prepared[0]

	patches := []TemplateV1FieldPatch{
		PatchIncInt64("score", 5),
		{Path: "tier1_min", Op: TemplateV1PatchMin, Value: TemplateV1PatchValue{Kind: TemplateV1PatchValueInt64, Int64: 500}},
		{Path: "tier1_max", Op: TemplateV1PatchMax, Value: TemplateV1PatchValue{Kind: TemplateV1PatchValueInt64, Int64: 42}},
		{Path: "tier1_mul", Op: TemplateV1PatchMul, Value: TemplateV1PatchValue{Kind: TemplateV1PatchValueInt64, Int64: 7}},
		{Path: "tier1_ts", Op: TemplateV1PatchCurrentDate, Value: TemplateV1PatchValue{Kind: TemplateV1PatchValueString, Str: "2026-06-01T12:00:00Z"}},
	}

	var scratch TemplateV1PatchScratch
	dst := make([]byte, 0, 512)
	out, changed, stats, err := PatchTemplateV1StoredDocumentInto(dst[:0], current, patches, nextRes, &scratch)
	if err != nil {
		t.Fatalf("PatchTemplateV1StoredDocumentInto: %v", err)
	}
	if !changed || stats.TemplateReusedWithoutJSON != 1 || stats.FastPathSpliced != 0 || stats.NewTemplatePrepared != 0 {
		t.Fatalf("unexpected stats: changed=%v stats=%+v", changed, stats)
	}

	decoded, err := appendTemplateV1StoredDocumentJSON(nil, out, nextRes)
	if err != nil {
		t.Fatalf("decodeTemplateV1DocumentJSON: %v", err)
	}
	var gotObj, wantObj map[string]any
	if err := json.Unmarshal(decoded, &gotObj); err != nil {
		t.Fatalf("unmarshal got: %v", err)
	}
	if err := json.Unmarshal(targetJSON, &wantObj); err != nil {
		t.Fatalf("unmarshal want: %v", err)
	}
	gotCanon, _ := json.Marshal(gotObj)
	wantCanon, _ := json.Marshal(wantObj)
	if string(gotCanon) != string(wantCanon) {
		t.Fatalf("decoded mismatch:\n got=%s\nwant=%s", gotCanon, wantCanon)
	}

	dst = out[:0]
	allocs := testing.AllocsPerRun(50, func() {
		var ch bool
		var st TemplateV1PatchStats
		var perr error
		dst, ch, st, perr = PatchTemplateV1StoredDocumentInto(dst[:0], current, patches, nextRes, &scratch)
		if perr != nil || !ch || st.TemplateReusedWithoutJSON != 1 {
			t.Fatalf("unexpected result in alloc check: ch=%v st=%+v err=%v", ch, st, perr)
		}
	})
	if allocs != 0 {
		t.Fatalf("field-adding TemplateReusedWithoutJSON allocs/op = %.1f, want 0", allocs)
	}
}

func TestDocumentMutationTemplateV1ExtendedFieldAddingRecovery(t *testing.T) {
	profiles := []struct {
		name              string
		profile           treedb.Profile
		requireCheckpoint bool
	}{
		{name: "command_wal_durable", profile: treedb.ProfileCommandWALDurable, requireCheckpoint: false},
		{name: "command_wal_relaxed", profile: treedb.ProfileCommandWALRelaxed, requireCheckpoint: false},
		{name: "no_wal_fast", profile: treedb.ProfileNoWALFast, requireCheckpoint: true},
	}

	for _, tc := range profiles {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			openStandalone := func() (*treedb.DB, *CollectionManager) {
				opts := treedb.OptionsFor(tc.profile, dir)
				opts.ValueLog.PointerThreshold = 128
				opts.MemtableMode = "cow_btree"
				opts.FlushThreshold = 1 << 30
				opts.BackgroundCheckpointInterval = -1
				opts.BackgroundCheckpointIdleDuration = -1
				owner, err := treedb.Open(opts)
				if err != nil {
					t.Fatalf("open treedb (%s): %v", tc.name, err)
				}
				d, err := owner.NativeSemanticBackend()
				if err != nil {
					_ = owner.Close()
					t.Fatalf("NativeSemanticBackend: %v", err)
				}
				mgr := NewCollectionManager(d)
				return owner, mgr
			}

			owner, mgr := openStandalone()
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name: "ext_items",
				Indexes: []IndexDefinition{
					{Name: "by_email", Field: "email", ValueType: IndexValueString, Unique: true},
					{Name: "by_age", Field: "age", ValueType: IndexValueInt64},
				},
				Options: CollectionOptions{
					DocumentFormat:        DocumentFormatTemplateV1,
					BufferedIndexedWrites: true,
				},
			}); err != nil {
				_ = mgr.Close()
				_ = owner.Close()
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("ext_items")
			if err != nil {
				_ = mgr.Close()
				_ = owner.Close()
				t.Fatalf("OpenCollection: %v", err)
			}

			const docCount = 16
			ids := make([][]byte, docCount)
			docs := make([][]byte, docCount)
			for i := 0; i < docCount; i++ {
				ids[i] = []byte(fmt.Sprintf("doc-%03d", i))
				docs[i] = encodeTestDocForFormat(t, DocumentFormatTemplateV1, fmt.Sprintf(`{"_id":"doc-%03d","email":"u%d@example.com","age":%d,"city":"city-%d","score":%d}`, i, i, 20+i, i%4, i*10))
			}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				t.Fatalf("InsertBatch: %v", err)
			}

			// First pass: add 3 new top-level scalar fields ($min/$max/$currentDate).
			// Doc 0 prepares the new template; docs 1..docCount-1 hit the fast
			// field-adding TemplateReusedWithoutJSON path.
			for i := 0; i < docCount; i++ {
				mut := DocumentMutation{
					Ops: []FieldMutation{
						{Op: FieldOpMin, Path: "tier1_min", Value: FieldInt64(int64(1000 - i))},
						{Op: FieldOpMax, Path: "tier1_max", Value: FieldInt64(int64(10 + i))},
						{Op: FieldOpCurrentDate, Path: "tier1_ts"},
					},
				}
				res, err := col.MutateDocument(ids[i], mut, MutateOptions{})
				if err != nil {
					t.Fatalf("pass1 MutateDocument(%d): %v", i, err)
				}
				if res.MatchedCount != 1 || res.ModifiedCount != 1 {
					t.Fatalf("pass1 MutateDocument(%d): got %+v, want matched=1 modified=1", i, res)
				}
			}

			// Rollback check: adding a brand-new field alongside a unique email
			// conflict must fail closed without poisoning the template cache.
			conflictMut := DocumentMutation{
				Ops: []FieldMutation{
					{Op: FieldOpSet, Path: "email", Value: FieldString("u0@example.com")},
					{Op: FieldOpSet, Path: "rollback_only_field", Value: FieldInt64(999)},
				},
			}
			if _, err := col.MutateDocument(ids[1], conflictMut, MutateOptions{}); err == nil {
				t.Fatalf("expected unique conflict error on rollback check")
			}

			// Second pass: update existing extended fields ($min lower, $max higher)
			// on the already-transitioned template.
			for i := 0; i < docCount; i++ {
				mut := DocumentMutation{
					Ops: []FieldMutation{
						{Op: FieldOpMin, Path: "tier1_min", Value: FieldInt64(int64(500 - i))},
						{Op: FieldOpMax, Path: "tier1_max", Value: FieldInt64(int64(100 + i))},
					},
				}
				res, err := col.MutateDocument(ids[i], mut, MutateOptions{})
				if err != nil {
					t.Fatalf("pass2 MutateDocument(%d): %v", i, err)
				}
				if res.MatchedCount != 1 || res.ModifiedCount != 1 {
					t.Fatalf("pass2 MutateDocument(%d): got %+v, want matched=1 modified=1", i, res)
				}
			}

			if tc.requireCheckpoint {
				if err := owner.Checkpoint(); err != nil {
					t.Fatalf("Checkpoint: %v", err)
				}
			}
			if err := mgr.Close(); err != nil {
				t.Fatalf("mgr.Close: %v", err)
			}
			if err := owner.Close(); err != nil {
				t.Fatalf("owner.Close: %v", err)
			}

			// Reopen and verify every document survived recovery with exact fields.
			reopenedOwner, reopenedMgr := openStandalone()
			defer func() {
				_ = reopenedMgr.Close()
				_ = reopenedOwner.Close()
			}()
			reopenedCol, err := reopenedMgr.OpenCollection("ext_items")
			if err != nil {
				t.Fatalf("reopen OpenCollection: %v", err)
			}
			for i := 0; i < docCount; i++ {
				raw, err := reopenedCol.Get(ids[i])
				if err != nil {
					t.Fatalf("reopen Get(%d): %v", i, err)
				}
				got := decodeTestDocToMap(t, reopenedCol, DocumentFormatTemplateV1, raw)
				if got["tier1_min"] != float64(500-i) {
					t.Fatalf("doc %d tier1_min=%v want %d", i, got["tier1_min"], 500-i)
				}
				if got["tier1_max"] != float64(100+i) {
					t.Fatalf("doc %d tier1_max=%v want %d", i, got["tier1_max"], 100+i)
				}
				if ts, ok := got["tier1_ts"].(string); !ok || ts == "" {
					t.Fatalf("doc %d tier1_ts=%v want non-empty timestamp string", i, got["tier1_ts"])
				}
				if _, leaked := got["rollback_only_field"]; leaked {
					t.Fatalf("doc %d unexpectedly contains rolled-back field", i)
				}
			}
		})
	}
}

func BenchmarkTemplateV1FieldAddingExtended(b *testing.B) {
	b.Run("PatchStoredDocumentInto/existing_target_template", func(b *testing.B) {
		baseJSON := []byte(`{"_id":"doc-0001","age":30,"city":"city-1","email":"user1@example.com","score":42}`)
		targetJSON := []byte(`{"_id":"doc-0001","age":30,"city":"city-1","email":"user1@example.com","score":42,"tier1_max":10,"tier1_min":500,"tier1_ts":"2026-01-01T00:00:00Z"}`)
		baseEncoded := encodeTestDocForFormat(b, DocumentFormatTemplateV1, string(baseJSON))
		targetEncoded := encodeTestDocForFormat(b, DocumentFormatTemplateV1, string(targetJSON))
		resolver := &templateV1MemoryResolver{}
		opts := collectionOptions{
			documentFormat:   DocumentFormatTemplateV1,
			templateResolver: resolver,
			learnTemplateIDs: true,
		}
		prepared, _, _, nextRes, err := prepareInsertDocuments([][]byte{baseEncoded, targetEncoded}, opts)
		if err != nil {
			b.Fatalf("prepareInsertDocuments: %v", err)
		}
		current := prepared[0]
		patches := []TemplateV1FieldPatch{
			{Path: "tier1_min", Op: TemplateV1PatchMin, Value: TemplateV1PatchValue{Kind: TemplateV1PatchValueInt64, Int64: 500}},
			{Path: "tier1_max", Op: TemplateV1PatchMax, Value: TemplateV1PatchValue{Kind: TemplateV1PatchValueInt64, Int64: 10}},
			{Path: "tier1_ts", Op: TemplateV1PatchCurrentDate, Value: TemplateV1PatchValue{Kind: TemplateV1PatchValueString, Str: "2026-01-01T00:00:00Z"}},
		}
		var scratch TemplateV1PatchScratch
		dst := make([]byte, 0, 512)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var ch bool
			var st TemplateV1PatchStats
			dst, ch, st, err = PatchTemplateV1StoredDocumentInto(dst[:0], current, patches, nextRes, &scratch)
			if err != nil || !ch || st.TemplateReusedWithoutJSON != 1 {
				b.Fatalf("PatchTemplateV1StoredDocumentInto: ch=%v st=%+v err=%v", ch, st, err)
			}
		}
	})

	profiles := []struct {
		name    string
		profile treedb.Profile
	}{
		{name: "command_wal_relaxed", profile: treedb.ProfileCommandWALRelaxed},
		{name: "no_wal_fast", profile: treedb.ProfileNoWALFast},
	}
	for _, prof := range profiles {
		b.Run("MutateDocument_standalone/"+prof.name, func(b *testing.B) {
			opts := treedb.OptionsFor(prof.profile, b.TempDir())
			opts.ValueLog.PointerThreshold = 128
			opts.MemtableMode = "cow_btree"
			opts.FlushThreshold = 1 << 30
			opts.BackgroundCheckpointInterval = -1
			opts.BackgroundCheckpointIdleDuration = -1
			owner, err := treedb.Open(opts)
			if err != nil {
				b.Fatalf("open treedb: %v", err)
			}
			d, err := owner.NativeSemanticBackend()
			if err != nil {
				_ = owner.Close()
				b.Fatalf("NativeSemanticBackend: %v", err)
			}
			mgr := NewCollectionManager(d)
			defer func() {
				_ = mgr.Close()
				_ = owner.Close()
			}()
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name: "items",
				Indexes: []IndexDefinition{
					{Name: "by_age", Field: "age", ValueType: IndexValueInt64},
					{Name: "by_city", Field: "city", ValueType: IndexValueString},
				},
				Options: CollectionOptions{
					DocumentFormat:        DocumentFormatTemplateV1,
					BufferedIndexedWrites: true,
				},
			}); err != nil {
				b.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("items")
			if err != nil {
				b.Fatalf("OpenCollection: %v", err)
			}

			seedCount := max(256, b.N+1)
			ids := make([][]byte, seedCount)
			docs := make([][]byte, seedCount)
			for i := 0; i < seedCount; i++ {
				ids[i] = []byte(fmt.Sprintf("doc-%06d", i))
				docs[i] = encodeTestDocForFormat(b, DocumentFormatTemplateV1, fmt.Sprintf(`{"_id":"doc-%06d","age":%d,"city":"city-%d","score":%d}`, i, 20+(i%50), i%10, i))
			}
			for start := 0; start < seedCount; start += 500 {
				end := min(start+500, seedCount)
				if _, err := col.InsertBatch(ids[start:end], docs[start:end]); err != nil {
					b.Fatalf("seed InsertBatch: %v", err)
				}
			}
			// Warm doc 0 so the target 3-field-added template already exists.
			warmMut := DocumentMutation{
				Ops: []FieldMutation{
					{Op: FieldOpMin, Path: "tier1_min", Value: FieldInt64(1000)},
					{Op: FieldOpMax, Path: "tier1_max", Value: FieldInt64(1)},
					{Op: FieldOpCurrentDate, Path: "tier1_ts"},
				},
			}
			if _, err := col.MutateDocument(ids[0], warmMut, MutateOptions{}); err != nil {
				b.Fatalf("warm MutateDocument: %v", err)
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				mut := DocumentMutation{
					Ops: []FieldMutation{
						{Op: FieldOpMin, Path: "tier1_min", Value: FieldInt64(int64(1000 - (i % 500)))},
						{Op: FieldOpMax, Path: "tier1_max", Value: FieldInt64(int64(i % 500))},
						{Op: FieldOpCurrentDate, Path: "tier1_ts"},
					},
				}
				res, err := col.MutateDocument(ids[1+(i%(seedCount-1))], mut, MutateOptions{})
				if err != nil || res.MatchedCount != 1 {
					b.Fatalf("MutateDocument(%d): res=%+v err=%v", i, res, err)
				}
			}
			b.StopTimer()
		})
	}
}

func TestTemplateV1CommittedCacheLifetimeIsolationAcrossSequentialDBs(t *testing.T) {
	openStandalone := func(dir string) (*treedb.DB, *backenddb.DB, *CollectionManager) {
		opts := treedb.OptionsFor(treedb.ProfileNoWALFast, dir)
		opts.ValueLog.PointerThreshold = 128
		opts.MemtableMode = "cow_btree"
		opts.FlushThreshold = 1 << 30
		opts.BackgroundCheckpointInterval = -1
		opts.BackgroundCheckpointIdleDuration = -1
		owner, err := treedb.Open(opts)
		if err != nil {
			t.Fatalf("open treedb: %v", err)
		}
		d, err := owner.NativeSemanticBackend()
		if err != nil {
			_ = owner.Close()
			t.Fatalf("NativeSemanticBackend: %v", err)
		}
		return owner, d, NewCollectionManager(d)
	}

	var firstDBID uint64
	func() {
		owner, d, mgr := openStandalone(t.TempDir())
		defer func() {
			_ = mgr.Close()
			_ = owner.Close()
		}()
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name: "items",
			Options: CollectionOptions{
				DocumentFormat:        DocumentFormatTemplateV1,
				BufferedIndexedWrites: true,
			},
		}); err != nil {
			t.Fatalf("db1 CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("items")
		if err != nil {
			t.Fatalf("db1 OpenCollection: %v", err)
		}
		ids := [][]byte{[]byte("doc-1"), []byte("doc-2")}
		docs := [][]byte{
			encodeTestDocForFormat(t, DocumentFormatTemplateV1, `{"_id":"doc-1","alpha":1,"beta":"b1","gamma":3,"score":10}`),
			encodeTestDocForFormat(t, DocumentFormatTemplateV1, `{"_id":"doc-2","alpha":2,"beta":"b2","gamma":4,"score":20}`),
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("db1 InsertBatch: %v", err)
		}
		if err := owner.Checkpoint(); err != nil {
			t.Fatalf("db1 Checkpoint: %v", err)
		}
		for i, id := range ids {
			mut := DocumentMutation{
				Ops: []FieldMutation{
					{Op: FieldOpMin, Path: "tier1_min", Value: FieldInt64(int64(100 - i))},
					{Op: FieldOpMax, Path: "tier1_max", Value: FieldInt64(int64(10 + i))},
					{Op: FieldOpCurrentDate, Path: "tier1_ts"},
				},
			}
			if _, err := col.MutateDocument(id, mut, MutateOptions{}); err != nil {
				t.Fatalf("db1 MutateDocument(%d): %v", i, err)
			}
		}
		firstDBID = globalTemplateV1CommittedCache.dbID(d)
	}()

	runtime.GC()
	runtime.GC()

	owner2, d2, mgr2 := openStandalone(t.TempDir())
	defer func() {
		_ = mgr2.Close()
		_ = owner2.Close()
	}()
	secondDBID := globalTemplateV1CommittedCache.dbID(d2)
	if secondDBID <= firstDBID {
		t.Fatalf("expected strictly monotonic dbID across sequential DBs: first=%d second=%d", firstDBID, secondDBID)
	}
	if _, err := mgr2.CreateCollection(&CollectionMeta{
		Name: "items",
		Options: CollectionOptions{
			DocumentFormat:        DocumentFormatTemplateV1,
			BufferedIndexedWrites: true,
		},
	}); err != nil {
		t.Fatalf("db2 CreateCollection: %v", err)
	}
	col2, err := mgr2.OpenCollection("items")
	if err != nil {
		t.Fatalf("db2 OpenCollection: %v", err)
	}
	ids2 := [][]byte{[]byte("doc-1"), []byte("doc-2")}
	docs2 := [][]byte{
		encodeTestDocForFormat(t, DocumentFormatTemplateV1, `{"_id":"doc-1","delta":11,"epsilon":"e1","zeta":33,"score":100}`),
		encodeTestDocForFormat(t, DocumentFormatTemplateV1, `{"_id":"doc-2","delta":22,"epsilon":"e2","zeta":44,"score":200}`),
	}
	if _, err := col2.InsertBatch(ids2, docs2); err != nil {
		t.Fatalf("db2 InsertBatch: %v", err)
	}
	if err := owner2.Checkpoint(); err != nil {
		t.Fatalf("db2 Checkpoint: %v", err)
	}
	for i, id := range ids2 {
		mut := DocumentMutation{
			Ops: []FieldMutation{
				{Op: FieldOpMin, Path: "tier1_min", Value: FieldInt64(int64(500 - i))},
				{Op: FieldOpMax, Path: "tier1_max", Value: FieldInt64(int64(50 + i))},
				{Op: FieldOpCurrentDate, Path: "tier1_ts"},
			},
		}
		res, err := col2.MutateDocument(id, mut, MutateOptions{})
		if err != nil || res.MatchedCount != 1 || res.ModifiedCount != 1 {
			t.Fatalf("db2 MutateDocument(%d): res=%+v err=%v", i, res, err)
		}
		raw, err := col2.Get(id)
		if err != nil {
			t.Fatalf("db2 Get(%d): %v", i, err)
		}
		got := decodeTestDocToMap(t, col2, DocumentFormatTemplateV1, raw)
		if got["delta"] != float64(11*(i+1)) || got["epsilon"] != fmt.Sprintf("e%d", i+1) || got["zeta"] != float64(11*(i+3)) {
			t.Fatalf("db2 doc %d corrupted fields: %+v", i, got)
		}
		if _, leaked := got["alpha"]; leaked {
			t.Fatalf("db2 doc %d leaked db1 template field alpha: %+v", i, got)
		}
		if got["tier1_min"] != float64(500-i) || got["tier1_max"] != float64(50+i) {
			t.Fatalf("db2 doc %d unexpected extended fields: %+v", i, got)
		}
	}
}
