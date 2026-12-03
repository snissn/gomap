package collections

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"go.mongodb.org/mongo-driver/v2/bson"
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
