package collections

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func encodePositionalTestDoc(t *testing.T, format DocumentFormat, jsonText string) []byte {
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

func decodePositionalTestDocMap(t *testing.T, col *Collection, format DocumentFormat, id []byte) map[string]any {
	t.Helper()
	raw, err := col.Get(id)
	if err != nil {
		t.Fatalf("Get(%q): %v", string(id), err)
	}
	return decodePositionalRawDocMap(t, col, format, raw)
}

func decodePositionalRawDocMap(t *testing.T, col *Collection, format DocumentFormat, raw []byte) map[string]any {
	t.Helper()
	var jsonBytes []byte
	switch format {
	case DocumentFormatBSON:
		var err error
		jsonBytes, err = bson.MarshalExtJSON(bson.Raw(raw), false, false)
		if err != nil {
			t.Fatalf("MarshalExtJSON: %v", err)
		}
	case DocumentFormatTemplateV1:
		if len(raw) > 0 && raw[0] == '{' {
			jsonBytes = raw
		} else {
			mat, err := col.NewStoredDocumentJSONMaterializer()
			if err != nil {
				t.Fatalf("NewStoredDocumentJSONMaterializer: %v", err)
			}
			defer func() { _ = mat.Close() }()
			jsonBytes, err = mat.MaterializeJSONInto(nil, raw)
			if err != nil {
				t.Fatalf("MaterializeJSONInto: %v", err)
			}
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

func asInt64Test(t *testing.T, v any) int64 {
	t.Helper()
	switch x := v.(type) {
	case float64:
		return int64(x)
	case int64:
		return x
	case int32:
		return int64(x)
	case int:
		return int64(x)
	case json.Number:
		iv, err := x.Int64()
		if err != nil {
			t.Fatalf("json.Number.Int64(%v): %v", x, err)
		}
		return iv
	default:
		t.Fatalf("expected numeric value, got %T (%v)", v, v)
		return 0
	}
}

func createAndOpenPositionalCollection(t *testing.T, mgr *CollectionManager, meta *CollectionMeta) *Collection {
	t.Helper()
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection(%q): %v", meta.Name, err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection(%q): %v", meta.Name, err)
	}
	return col
}

func TestPositionalArrayMutationsAllFormats(t *testing.T) {
	formats := []DocumentFormat{
		DocumentFormatBSON,
		DocumentFormatJSON,
		DocumentFormatTemplateV1,
	}

	for _, format := range formats {
		t.Run(string(format), func(t *testing.T) {
			mgr, closeDB := openTestCollectionManagerForTier1(t, false)
			defer closeDB()

			col := createAndOpenPositionalCollection(t, mgr, &CollectionMeta{
				Name:    "carts_" + string(format),
				Options: CollectionOptions{DocumentFormat: format},
			})

			seed := `{"_id":"c1","tags":["go","db","kv"],"scores":[10,20,30],"items":[{"sku":"a","qty":1,"note":"low"},{"sku":"a","qty":5,"note":"target"},{"sku":"b","qty":3,"note":"keep"}],"order":{"lines":[{"code":"x","count":2},{"code":"y","count":4}]}}`
			if _, err := col.Insert([]byte("c1"), encodePositionalTestDoc(t, format, seed)); err != nil {
				t.Fatalf("Insert: %v", err)
			}

			ctx := context.Background()

			// 1. Scalar array positional '$': $set tags.$ where tags == "db"
			res, err := col.MutateByFilter(ctx,
				DocumentFilter{Predicates: []FieldPredicate{
					{Field: "_id", Op: FilterOpEq, Value: FieldString("c1")},
					{Field: "tags", Op: FilterOpEq, Value: FieldString("db")},
				}},
				DocumentMutation{Ops: []FieldMutation{
					{Op: FieldOpSet, Path: "tags.$", Value: FieldString("treedb")},
				}},
				MutateByFilterOptions{},
			)
			if err != nil || res.MatchedCount != 1 || res.ModifiedCount != 1 {
				t.Fatalf("MutateByFilter tags.$ $set: res=%+v err=%v", res, err)
			}

			// 2. Scalar array positional '$': $inc scores.$ where scores == 20
			res, err = col.MutateByFilter(ctx,
				DocumentFilter{Predicates: []FieldPredicate{
					{Field: "_id", Op: FilterOpEq, Value: FieldString("c1")},
					{Field: "scores", Op: FilterOpEq, Value: FieldInt64(20)},
				}},
				DocumentMutation{Ops: []FieldMutation{
					{Op: FieldOpInc, Path: "scores.$", Value: FieldInt64(5)},
				}},
				MutateByFilterOptions{},
			)
			if err != nil || res.MatchedCount != 1 || res.ModifiedCount != 1 {
				t.Fatalf("MutateByFilter scores.$ $inc: res=%+v err=%v", res, err)
			}

			// 3. Scalar array positional '$': $unset tags.$ where tags == "kv" -> sets element to null
			res, err = col.MutateByFilter(ctx,
				DocumentFilter{Predicates: []FieldPredicate{
					{Field: "_id", Op: FilterOpEq, Value: FieldString("c1")},
					{Field: "tags", Op: FilterOpEq, Value: FieldString("kv")},
				}},
				DocumentMutation{Ops: []FieldMutation{
					{Op: FieldOpUnset, Path: "tags.$"},
				}},
				MutateByFilterOptions{},
			)
			if err != nil || res.MatchedCount != 1 || res.ModifiedCount != 1 {
				t.Fatalf("MutateByFilter tags.$ $unset: res=%+v err=%v", res, err)
			}

			// 4. Object array positional '$' with $elemMatch:
			// Matches items[1] ({sku:"a", qty:5}), NOT items[0] ({sku:"a", qty:1})!
			// Multiple ops targeting items.$ (including modifying the matched sku field)
			// must all apply to items[1].
			res, err = col.MutateByFilter(ctx,
				DocumentFilter{Predicates: []FieldPredicate{
					{Field: "_id", Op: FilterOpEq, Value: FieldString("c1")},
					{
						Field: "items",
						Op:    FilterOpElemMatch,
						ElemMatch: &DocumentFilter{Predicates: []FieldPredicate{
							{Field: "sku", Op: FilterOpEq, Value: FieldString("a")},
							{Field: "qty", Op: FilterOpGte, Value: FieldInt64(3)},
						}},
					},
				}},
				DocumentMutation{Ops: []FieldMutation{
					{Op: FieldOpSet, Path: "items.$.sku", Value: FieldString("a-prime")},
					{Op: FieldOpInc, Path: "items.$.qty", Value: FieldInt64(7)},
					{Op: FieldOpUnset, Path: "items.$.note"},
					{Op: FieldOpSet, Path: "items.$.meta.tag", Value: FieldString("vip")},
					{Op: FieldOpSet, Path: "updated", Value: FieldBool(true)},
				}},
				MutateByFilterOptions{},
			)
			if err != nil || res.MatchedCount != 1 || res.ModifiedCount != 1 {
				t.Fatalf("MutateByFilter items.$ $elemMatch: res=%+v err=%v", res, err)
			}

			// 5. All-elements '$[]' across scalar array, object array, and nested array path via MutateDocument (by ID).
			res, err = col.MutateDocument([]byte("c1"),
				DocumentMutation{Ops: []FieldMutation{
					{Op: FieldOpInc, Path: "scores.$[]", Value: FieldInt64(1)},
					{Op: FieldOpInc, Path: "items.$[].qty", Value: FieldInt64(2)},
					{Op: FieldOpSet, Path: "items.$[].checked", Value: FieldBool(true)},
					{Op: FieldOpInc, Path: "order.lines.$[].count", Value: FieldInt64(10)},
				}},
				MutateOptions{},
			)
			if err != nil || res.MatchedCount != 1 || res.ModifiedCount != 1 {
				t.Fatalf("MutateDocument $[]: res=%+v err=%v", res, err)
			}

			// 6. No-op positional $set reports MatchedCount=1, ModifiedCount=0.
			res, err = col.MutateDocument([]byte("c1"),
				DocumentMutation{Ops: []FieldMutation{
					{Op: FieldOpSet, Path: "items.$[].checked", Value: FieldBool(true)},
				}},
				MutateOptions{},
			)
			if err != nil || res.MatchedCount != 1 || res.ModifiedCount != 0 {
				t.Fatalf("MutateDocument no-op $[]: res=%+v err=%v", res, err)
			}

			got := decodePositionalTestDocMap(t, col, format, []byte("c1"))
			if got["updated"] != true {
				t.Fatalf("expected updated=true, got %+v", got["updated"])
			}

			tags, _ := got["tags"].([]any)
			if len(tags) != 3 || tags[0] != "go" || tags[1] != "treedb" || tags[2] != nil {
				t.Fatalf("unexpected tags: %#v", tags)
			}

			scores, _ := got["scores"].([]any)
			if len(scores) != 3 || asInt64Test(t, scores[0]) != 11 || asInt64Test(t, scores[1]) != 26 || asInt64Test(t, scores[2]) != 31 {
				t.Fatalf("unexpected scores: %#v", scores)
			}

			items, _ := got["items"].([]any)
			if len(items) != 3 {
				t.Fatalf("unexpected items len: %#v", items)
			}
			it0 := items[0].(map[string]any)
			it1 := items[1].(map[string]any)
			it2 := items[2].(map[string]any)

			if it0["sku"] != "a" || asInt64Test(t, it0["qty"]) != 3 || it0["note"] != "low" || it0["checked"] != true {
				t.Fatalf("unexpected items[0]: %#v", it0)
			}
			if it1["sku"] != "a-prime" || asInt64Test(t, it1["qty"]) != 14 || it1["checked"] != true {
				t.Fatalf("unexpected items[1]: %#v", it1)
			}
			if _, hasNote := it1["note"]; hasNote {
				t.Fatalf("expected items[1].note to be unset, got %#v", it1)
			}
			meta1, _ := it1["meta"].(map[string]any)
			if meta1["tag"] != "vip" {
				t.Fatalf("expected items[1].meta.tag=vip, got %#v", it1["meta"])
			}
			if it2["sku"] != "b" || asInt64Test(t, it2["qty"]) != 5 || it2["note"] != "keep" || it2["checked"] != true {
				t.Fatalf("unexpected items[2]: %#v", it2)
			}

			orderMap := got["order"].(map[string]any)
			lines := orderMap["lines"].([]any)
			l0 := lines[0].(map[string]any)
			l1 := lines[1].(map[string]any)
			if asInt64Test(t, l0["count"]) != 12 || asInt64Test(t, l1["count"]) != 14 {
				t.Fatalf("unexpected order.lines: %#v", lines)
			}
		})
	}
}

func TestPositionalArrayMutationsMultiAndFindAndModify(t *testing.T) {
	formats := []DocumentFormat{
		DocumentFormatBSON,
		DocumentFormatJSON,
		DocumentFormatTemplateV1,
	}

	for _, format := range formats {
		t.Run(string(format), func(t *testing.T) {
			mgr, closeDB := openTestCollectionManagerForTier1(t, false)
			defer closeDB()

			col := createAndOpenPositionalCollection(t, mgr, &CollectionMeta{
				Name:    "orders_" + string(format),
				Options: CollectionOptions{DocumentFormat: format},
			})

			for i := 1; i <= 3; i++ {
				id := fmt.Sprintf("o%d", i)
				raw := fmt.Sprintf(`{"_id":%q,"rank":%d,"tags":["alpha","beta"],"items":[{"sku":"s1","qty":%d},{"sku":"s2","qty":10}]}`, id, i, i)
				if _, err := col.Insert([]byte(id), encodePositionalTestDoc(t, format, raw)); err != nil {
					t.Fatalf("Insert %s: %v", id, err)
				}
			}

			ctx := context.Background()

			// Multi-document positional '$' update across all 3 docs.
			res, err := col.MutateByFilter(ctx,
				DocumentFilter{Predicates: []FieldPredicate{
					{Field: "tags", Op: FilterOpEq, Value: FieldString("beta")},
				}},
				DocumentMutation{Ops: []FieldMutation{
					{Op: FieldOpSet, Path: "tags.$", Value: FieldString("gamma")},
				}},
				MutateByFilterOptions{Multi: true},
			)
			if err != nil || res.MatchedCount != 3 || res.ModifiedCount != 3 {
				t.Fatalf("MutateByFilter Multi tags.$: res=%+v err=%v", res, err)
			}

			// FindAndModify with ReturnNew=true using $elemMatch + positional '$'.
			famRes, err := col.FindAndModify(ctx, FindAndModifyRequest{
				Filter: DocumentFilter{Predicates: []FieldPredicate{
					{
						Field: "items",
						Op:    FilterOpElemMatch,
						ElemMatch: &DocumentFilter{Predicates: []FieldPredicate{
							{Field: "sku", Op: FilterOpEq, Value: FieldString("s1")},
							{Field: "qty", Op: FilterOpEq, Value: FieldInt64(2)},
						}},
					},
				}},
				Mutation: &DocumentMutation{Ops: []FieldMutation{
					{Op: FieldOpInc, Path: "items.$.qty", Value: FieldInt64(50)},
				}},
				ReturnNew: true,
			})
			if err != nil || !famRes.Found {
				t.Fatalf("FindAndModify $: res=%+v err=%v", famRes, err)
			}
			famDoc := decodePositionalRawDocMap(t, col, format, famRes.Document)
			if famDoc["_id"] != "o2" {
				t.Fatalf("FindAndModify matched %v, want o2", famDoc["_id"])
			}
			items := famDoc["items"].([]any)
			if asInt64Test(t, items[0].(map[string]any)["qty"]) != 52 || asInt64Test(t, items[1].(map[string]any)["qty"]) != 10 {
				t.Fatalf("unexpected FindAndModify items: %#v", items)
			}

			// FindAndModify with positional '$[]' and ReturnNew=true.
			famAll, err := col.FindAndModify(ctx, FindAndModifyRequest{
				Filter: DocumentFilter{Predicates: []FieldPredicate{
					{Field: "_id", Op: FilterOpEq, Value: FieldString("o1")},
				}},
				Mutation: &DocumentMutation{Ops: []FieldMutation{
					{Op: FieldOpSet, Path: "tags.$[]", Value: FieldString("uniform")},
				}},
				ReturnNew: true,
			})
			if err != nil || !famAll.Found {
				t.Fatalf("FindAndModify $[]: res=%+v err=%v", famAll, err)
			}
			famAllDoc := decodePositionalRawDocMap(t, col, format, famAll.Document)
			tags := famAllDoc["tags"].([]any)
			if len(tags) != 2 || tags[0] != "uniform" || tags[1] != "uniform" {
				t.Fatalf("unexpected FindAndModify $[] tags: %#v", tags)
			}
		})
	}
}

func TestPositionalArrayMutationsSecondaryIndexConsistency(t *testing.T) {
	formats := []DocumentFormat{
		DocumentFormatBSON,
		DocumentFormatJSON,
		DocumentFormatTemplateV1,
	}

	for _, format := range formats {
		t.Run(string(format), func(t *testing.T) {
			mgr, closeDB := openTestCollectionManagerForTier1(t, false)
			defer closeDB()

			col := createAndOpenPositionalCollection(t, mgr, &CollectionMeta{
				Name:    "idx_pos_" + string(format),
				Options: CollectionOptions{DocumentFormat: format},
				Indexes: []IndexDefinition{
					{Name: "tags_1", Field: "tags", ValueType: IndexValueString, MultiKey: true},
					{Name: "items_sku_1", Field: "items.sku", ValueType: IndexValueString, MultiKey: true},
				},
			})

			seed := `{"_id":"doc1","tags":["old-tag","keep-tag"],"items":[{"sku":"sku-old","qty":2},{"sku":"sku-keep","qty":5}]}`
			if _, err := col.Insert([]byte("doc1"), encodePositionalTestDoc(t, format, seed)); err != nil {
				t.Fatalf("Insert: %v", err)
			}

			assertIndexHits := func(indexName, val string, wantCount int) {
				t.Helper()
				ids, _, err := col.FindByIndexRange(indexName, IndexRangeOptions{
					Lower: IndexRangeBound{Value: val, Inclusive: true},
					Upper: IndexRangeBound{Value: val, Inclusive: true},
				})
				if err != nil {
					t.Fatalf("FindByIndexRange(%s=%q): %v", indexName, val, err)
				}
				if len(ids) != wantCount {
					t.Fatalf("index %s=%q: got %d hits (%q), want %d", indexName, val, len(ids), ids, wantCount)
				}
			}

			assertIndexHits("tags_1", "old-tag", 1)
			if format == DocumentFormatBSON {
				assertIndexHits("items_sku_1", "sku-old", 1)
			}

			ctx := context.Background()

			// Update scalar array element via '$' -> old-tag removed, new-tag added.
			res, err := col.MutateByFilter(ctx,
				DocumentFilter{Predicates: []FieldPredicate{
					{Field: "tags", Op: FilterOpEq, Value: FieldString("old-tag")},
				}},
				DocumentMutation{Ops: []FieldMutation{
					{Op: FieldOpSet, Path: "tags.$", Value: FieldString("new-tag")},
				}},
				MutateByFilterOptions{},
			)
			if err != nil || res.ModifiedCount != 1 {
				t.Fatalf("MutateByFilter tags.$: res=%+v err=%v", res, err)
			}
			assertIndexHits("tags_1", "old-tag", 0)
			assertIndexHits("tags_1", "new-tag", 1)
			assertIndexHits("tags_1", "keep-tag", 1)

			// Update all scalar array elements via '$[]' -> old tags removed, unified tag added.
			res, err = col.MutateDocument([]byte("doc1"),
				DocumentMutation{Ops: []FieldMutation{
					{Op: FieldOpSet, Path: "tags.$[]", Value: FieldString("unified-tag")},
				}},
				MutateOptions{},
			)
			if err != nil || res.ModifiedCount != 1 {
				t.Fatalf("MutateDocument tags.$[]: res=%+v err=%v", res, err)
			}
			assertIndexHits("tags_1", "new-tag", 0)
			assertIndexHits("tags_1", "keep-tag", 0)
			assertIndexHits("tags_1", "unified-tag", 1)

			// Update object array element via '$elemMatch' + '$' -> sku-old removed, sku-new added.
			res, err = col.MutateByFilter(ctx,
				DocumentFilter{Predicates: []FieldPredicate{
					{
						Field: "items",
						Op:    FilterOpElemMatch,
						ElemMatch: &DocumentFilter{Predicates: []FieldPredicate{
							{Field: "sku", Op: FilterOpEq, Value: FieldString("sku-old")},
							{Field: "qty", Op: FilterOpEq, Value: FieldInt64(2)},
						}},
					},
				}},
				DocumentMutation{Ops: []FieldMutation{
					{Op: FieldOpSet, Path: "items.$.sku", Value: FieldString("sku-new")},
				}},
				MutateByFilterOptions{},
			)
			if err != nil || res.ModifiedCount != 1 {
				t.Fatalf("MutateByFilter items.$.sku: res=%+v err=%v", res, err)
			}
			if format == DocumentFormatBSON {
				assertIndexHits("items_sku_1", "sku-old", 0)
				assertIndexHits("items_sku_1", "sku-new", 1)
				assertIndexHits("items_sku_1", "sku-keep", 1)
			}

			// Update all object array elements via '$[]' -> old skus removed, unified sku added.
			res, err = col.MutateDocument([]byte("doc1"),
				DocumentMutation{Ops: []FieldMutation{
					{Op: FieldOpSet, Path: "items.$[].sku", Value: FieldString("sku-all")},
				}},
				MutateOptions{},
			)
			if err != nil || res.ModifiedCount != 1 {
				t.Fatalf("MutateDocument items.$[].sku: res=%+v err=%v", res, err)
			}
			if format == DocumentFormatBSON {
				assertIndexHits("items_sku_1", "sku-new", 0)
				assertIndexHits("items_sku_1", "sku-keep", 0)
				assertIndexHits("items_sku_1", "sku-all", 1)
			}
		})
	}
}

func TestPositionalArrayMutationsErrors(t *testing.T) {
	formats := []DocumentFormat{
		DocumentFormatBSON,
		DocumentFormatJSON,
		DocumentFormatTemplateV1,
	}

	for _, format := range formats {
		t.Run(string(format), func(t *testing.T) {
			mgr, closeDB := openTestCollectionManagerForTier1(t, false)
			defer closeDB()

			col := createAndOpenPositionalCollection(t, mgr, &CollectionMeta{
				Name:    "err_pos_" + string(format),
				Options: CollectionOptions{DocumentFormat: format},
			})

			seed := `{"_id":"d1","notArray":"hello","tags":["x","y"],"scores":[1,2]}`
			if _, err := col.Insert([]byte("d1"), encodePositionalTestDoc(t, format, seed)); err != nil {
				t.Fatalf("Insert: %v", err)
			}

			ctx := context.Background()

			cases := []struct {
				name       string
				run        func() error
				wantSubstr string
			}{
				{
					name: "dollar_without_array_predicate",
					run: func() error {
						_, err := col.MutateByFilter(ctx,
							DocumentFilter{Predicates: []FieldPredicate{{Field: "_id", Op: FilterOpEq, Value: FieldString("d1")}}},
							DocumentMutation{Ops: []FieldMutation{{Op: FieldOpSet, Path: "tags.$", Value: FieldString("z")}}},
							MutateByFilterOptions{},
						)
						return err
					},
					wantSubstr: "matching array predicate",
				},
				{
					name: "dollar_with_only_ne_predicate",
					run: func() error {
						_, err := col.MutateByFilter(ctx,
							DocumentFilter{Predicates: []FieldPredicate{{Field: "tags", Op: FilterOpNe, Value: FieldString("z")}}},
							DocumentMutation{Ops: []FieldMutation{{Op: FieldOpSet, Path: "tags.$", Value: FieldString("w")}}},
							MutateByFilterOptions{},
						)
						return err
					},
					wantSubstr: "matching array predicate",
				},
				{
					name: "dollar_on_mutate_document_by_id",
					run: func() error {
						_, err := col.MutateDocument([]byte("d1"),
							DocumentMutation{Ops: []FieldMutation{{Op: FieldOpSet, Path: "tags.$", Value: FieldString("z")}}},
							MutateOptions{},
						)
						return err
					},
					wantSubstr: "matching array predicate",
				},
				{
					name: "multiple_dollar_in_path",
					run: func() error {
						_, err := col.MutateByFilter(ctx,
							DocumentFilter{Predicates: []FieldPredicate{{Field: "tags", Op: FilterOpEq, Value: FieldString("x")}}},
							DocumentMutation{Ops: []FieldMutation{{Op: FieldOpSet, Path: "tags.$.sub.$", Value: FieldString("z")}}},
							MutateByFilterOptions{},
						)
						return err
					},
					wantSubstr: "multiple positional operators",
				},
				{
					name: "multiple_all_elements_in_path",
					run: func() error {
						_, err := col.MutateDocument([]byte("d1"),
							DocumentMutation{Ops: []FieldMutation{{Op: FieldOpSet, Path: "tags.$[].sub.$[]", Value: FieldString("z")}}},
							MutateOptions{},
						)
						return err
					},
					wantSubstr: "multiple positional operators",
				},
				{
					name: "root_positional",
					run: func() error {
						_, err := col.MutateDocument([]byte("d1"),
							DocumentMutation{Ops: []FieldMutation{{Op: FieldOpSet, Path: "$[].x", Value: FieldInt64(1)}}},
							MutateOptions{},
						)
						return err
					},
					wantSubstr: "root segment",
				},
				{
					name: "filtered_positional_identifier",
					run: func() error {
						_, err := col.MutateDocument([]byte("d1"),
							DocumentMutation{Ops: []FieldMutation{{Op: FieldOpSet, Path: "tags.$[elem]", Value: FieldString("z")}}},
							MutateOptions{},
						)
						return err
					},
					wantSubstr: "cannot start with '$'",
				},
				{
					name: "unsupported_op_push_with_positional",
					run: func() error {
						_, err := col.MutateDocument([]byte("d1"),
							DocumentMutation{Ops: []FieldMutation{{Op: FieldOpPush, Path: "tags.$[]", Value: FieldString("z")}}},
							MutateOptions{},
						)
						return err
					},
					wantSubstr: "only supported for $set, $inc, and $unset",
				},
				{
					name: "positional_on_upsert",
					run: func() error {
						_, err := col.MutateByFilter(ctx,
							DocumentFilter{Predicates: []FieldPredicate{{Field: "_id", Op: FilterOpEq, Value: FieldString("missing")}}},
							DocumentMutation{Ops: []FieldMutation{{Op: FieldOpSet, Path: "tags.$[]", Value: FieldString("z")}}},
							MutateByFilterOptions{Upsert: true, UpsertID: []byte("missing")},
						)
						return err
					},
					wantSubstr: "not supported on upsert",
				},
				{
					name: "non_array_target_field",
					run: func() error {
						_, err := col.MutateDocument([]byte("d1"),
							DocumentMutation{Ops: []FieldMutation{{Op: FieldOpSet, Path: "notArray.$[]", Value: FieldString("z")}}},
							MutateOptions{},
						)
						return err
					},
					wantSubstr: "must be an array",
				},
				{
					name: "subpath_on_scalar_array_element",
					run: func() error {
						_, err := col.MutateDocument([]byte("d1"),
							DocumentMutation{Ops: []FieldMutation{{Op: FieldOpSet, Path: "scores.$[].qty", Value: FieldInt64(9)}}},
							MutateOptions{},
						)
						return err
					},
					wantSubstr: "requires array elements to be documents",
				},
				{
					name: "inc_on_non_numeric_element",
					run: func() error {
						_, err := col.MutateDocument([]byte("d1"),
							DocumentMutation{Ops: []FieldMutation{{Op: FieldOpInc, Path: "tags.$[]", Value: FieldInt64(1)}}},
							MutateOptions{},
						)
						return err
					},
					wantSubstr: "non-numeric",
				},
				{
					name: "find_and_modify_dollar_without_array_predicate",
					run: func() error {
						_, err := col.FindAndModify(ctx, FindAndModifyRequest{
							Filter: DocumentFilter{Predicates: []FieldPredicate{{Field: "_id", Op: FilterOpEq, Value: FieldString("d1")}}},
							Mutation: &DocumentMutation{Ops: []FieldMutation{
								{Op: FieldOpSet, Path: "tags.$", Value: FieldString("z")},
							}},
						})
						return err
					},
					wantSubstr: "matching array predicate",
				},
			}

			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					err := tc.run()
					if err == nil {
						t.Fatalf("expected error containing %q, got nil", tc.wantSubstr)
					}
					if !strings.Contains(err.Error(), tc.wantSubstr) {
						t.Fatalf("expected error containing %q, got %q", tc.wantSubstr, err.Error())
					}
				})
			}
		})
	}
}

func TestPositionalArrayMutationsPreserveMixedOpOrder(t *testing.T) {
	formats := []DocumentFormat{
		DocumentFormatBSON,
		DocumentFormatJSON,
		DocumentFormatTemplateV1,
	}

	rawArray10 := func(format DocumentFormat) FieldValue {
		if format == DocumentFormatBSON {
			tVal, data, err := bson.MarshalValue(bson.A{int64(10)})
			if err != nil {
				t.Fatalf("bson.MarshalValue: %v", err)
			}
			return FieldRawBSON(byte(tVal), data)
		}
		return FieldRawJSON([]byte("[10]"))
	}

	rawArray100 := func(format DocumentFormat) FieldValue {
		if format == DocumentFormatBSON {
			tVal, data, err := bson.MarshalValue(bson.A{int64(100)})
			if err != nil {
				t.Fatalf("bson.MarshalValue: %v", err)
			}
			return FieldRawBSON(byte(tVal), data)
		}
		return FieldRawJSON([]byte("[100]"))
	}

	for _, format := range formats {
		t.Run(string(format), func(t *testing.T) {
			mgr, closeDB := openTestCollectionManagerForTier1(t, false)
			defer closeDB()

			col := createAndOpenPositionalCollection(t, mgr, &CollectionMeta{
				Name:    "order_pos_" + string(format),
				Options: CollectionOptions{DocumentFormat: format},
			})

			for _, doc := range []struct {
				id   string
				body string
			}{
				{"m1", `{"_id":"m1","a":[1]}`},
				{"m2", `{"_id":"m2","a":[1]}`},
				{"m3", `{"_id":"m3","a":[1]}`},
				{"m4", `{"_id":"m4","a":[1,2]}`},
			} {
				if _, err := col.Insert([]byte(doc.id), encodePositionalTestDoc(t, format, doc.body)); err != nil {
					t.Fatalf("Insert %s: %v", doc.id, err)
				}
			}

			// 1. Positional $inc followed by ordinary $set on same array: [1] -> [2] -> [10].
			res, err := col.MutateDocument([]byte("m1"), DocumentMutation{Ops: []FieldMutation{
				{Op: FieldOpInc, Path: "a.$[]", Value: FieldInt64(1)},
				{Op: FieldOpSet, Path: "a", Value: rawArray10(format)},
			}}, MutateOptions{})
			if err != nil || res.MatchedCount != 1 || res.ModifiedCount != 1 {
				t.Fatalf("MutateDocument m1: res=%+v err=%v", res, err)
			}
			got1 := decodePositionalTestDocMap(t, col, format, []byte("m1"))
			a1 := got1["a"].([]any)
			if len(a1) != 1 || asInt64Test(t, a1[0]) != 10 {
				t.Fatalf("m1: got a=%#v, want [10]", a1)
			}

			// 2. Reverse order: ordinary $set followed by positional $inc: [1] -> [10] -> [11].
			res, err = col.MutateDocument([]byte("m2"), DocumentMutation{Ops: []FieldMutation{
				{Op: FieldOpSet, Path: "a", Value: rawArray10(format)},
				{Op: FieldOpInc, Path: "a.$[]", Value: FieldInt64(1)},
			}}, MutateOptions{})
			if err != nil || res.MatchedCount != 1 || res.ModifiedCount != 1 {
				t.Fatalf("MutateDocument m2: res=%+v err=%v", res, err)
			}
			got2 := decodePositionalTestDocMap(t, col, format, []byte("m2"))
			a2 := got2["a"].([]any)
			if len(a2) != 1 || asInt64Test(t, a2[0]) != 11 {
				t.Fatalf("m2: got a=%#v, want [11]", a2)
			}

			// 3. Interleaved positional -> ordinary $push -> positional: [1] -> [2] -> [2,5] -> [12,15].
			res, err = col.MutateDocument([]byte("m3"), DocumentMutation{Ops: []FieldMutation{
				{Op: FieldOpInc, Path: "a.$[]", Value: FieldInt64(1)},
				{Op: FieldOpPush, Path: "a", Value: FieldInt64(5)},
				{Op: FieldOpInc, Path: "a.$[]", Value: FieldInt64(10)},
			}}, MutateOptions{})
			if err != nil || res.MatchedCount != 1 || res.ModifiedCount != 1 {
				t.Fatalf("MutateDocument m3: res=%+v err=%v", res, err)
			}
			got3 := decodePositionalTestDocMap(t, col, format, []byte("m3"))
			a3 := got3["a"].([]any)
			if len(a3) != 2 || asInt64Test(t, a3[0]) != 12 || asInt64Test(t, a3[1]) != 15 {
				t.Fatalf("m3: got a=%#v, want [12, 15]", a3)
			}

			// 4. Filtered positional '$' followed by ordinary $set on same array: [1,2] -> [1,7] -> [100].
			res, err = col.MutateByFilter(context.Background(),
				DocumentFilter{Predicates: []FieldPredicate{
					{Field: "_id", Op: FilterOpEq, Value: FieldString("m4")},
					{Field: "a", Op: FilterOpEq, Value: FieldInt64(2)},
				}},
				DocumentMutation{Ops: []FieldMutation{
					{Op: FieldOpInc, Path: "a.$", Value: FieldInt64(5)},
					{Op: FieldOpSet, Path: "a", Value: rawArray100(format)},
				}},
				MutateByFilterOptions{},
			)
			if err != nil || res.MatchedCount != 1 || res.ModifiedCount != 1 {
				t.Fatalf("MutateByFilter m4: res=%+v err=%v", res, err)
			}
			got4 := decodePositionalTestDocMap(t, col, format, []byte("m4"))
			a4 := got4["a"].([]any)
			if len(a4) != 1 || asInt64Test(t, a4[0]) != 100 {
				t.Fatalf("m4: got a=%#v, want [100]", a4)
			}

			// 5. Earlier operation shortens array so cached positional '$' index is out of bounds:
			// {"a":[1,2]} filtered on a == 2, $set a = [5] followed by $set a.$ = 9 must fail
			// and leave the stored document untouched across bson, json, and template-v1.
			if _, err := col.Insert([]byte("m5"), encodePositionalTestDoc(t, format, `{"_id":"m5","a":[1,2]}`)); err != nil {
				t.Fatalf("Insert m5: %v", err)
			}
			rawArray5 := func() FieldValue {
				if format == DocumentFormatBSON {
					tVal, data, err := bson.MarshalValue(bson.A{int64(5)})
					if err != nil {
						t.Fatalf("bson.MarshalValue: %v", err)
					}
					return FieldRawBSON(byte(tVal), data)
				}
				return FieldRawJSON([]byte("[5]"))
			}()
			_, err = col.MutateByFilter(context.Background(),
				DocumentFilter{Predicates: []FieldPredicate{
					{Field: "_id", Op: FilterOpEq, Value: FieldString("m5")},
					{Field: "a", Op: FilterOpEq, Value: FieldInt64(2)},
				}},
				DocumentMutation{Ops: []FieldMutation{
					{Op: FieldOpSet, Path: "a", Value: rawArray5},
					{Op: FieldOpSet, Path: "a.$", Value: FieldInt64(9)},
				}},
				MutateByFilterOptions{},
			)
			if err == nil || !strings.Contains(err.Error(), "did not match any element") {
				t.Fatalf("m5: expected out-of-bounds positional '$' error, got %v", err)
			}
			got5 := decodePositionalTestDocMap(t, col, format, []byte("m5"))
			a5 := got5["a"].([]any)
			if len(a5) != 2 || asInt64Test(t, a5[0]) != 1 || asInt64Test(t, a5[1]) != 2 {
				t.Fatalf("m5: stored document was modified on error: got a=%#v, want [1, 2]", a5)
			}
		})
	}
}

func TestPositionalArrayMutationsConcurrentRace(t *testing.T) {
	formats := []DocumentFormat{
		DocumentFormatBSON,
		DocumentFormatJSON,
		DocumentFormatTemplateV1,
	}

	for _, format := range formats {
		t.Run(string(format), func(t *testing.T) {
			mgr, closeDB := openTestCollectionManagerForTier1(t, false)
			defer closeDB()

			col := createAndOpenPositionalCollection(t, mgr, &CollectionMeta{
				Name:    "race_pos_" + string(format),
				Options: CollectionOptions{DocumentFormat: format},
				Indexes: []IndexDefinition{
					{Name: "items_sku_1", Field: "items.sku", ValueType: IndexValueString, MultiKey: true},
				},
			})

			seed := `{"_id":"r1","scores":[0,0,0],"items":[{"sku":"s1","qty":0},{"sku":"s2","qty":0}]}`
			if _, err := col.Insert([]byte("r1"), encodePositionalTestDoc(t, format, seed)); err != nil {
				t.Fatalf("Insert: %v", err)
			}

			const workers = 4
			const iters = 15
			var wg sync.WaitGroup
			errCh := make(chan error, workers*iters)

			for w := 0; w < workers; w++ {
				wg.Add(1)
				go func(worker int) {
					defer wg.Done()
					ctx := context.Background()
					for i := 0; i < iters; i++ {
						if worker%2 == 0 {
							_, err := col.MutateDocument([]byte("r1"),
								DocumentMutation{Ops: []FieldMutation{
									{Op: FieldOpInc, Path: "scores.$[]", Value: FieldInt64(1)},
								}},
								MutateOptions{},
							)
							if err != nil {
								errCh <- err
								return
							}
						} else {
							_, err := col.MutateByFilter(ctx,
								DocumentFilter{Predicates: []FieldPredicate{
									{Field: "_id", Op: FilterOpEq, Value: FieldString("r1")},
									{
										Field: "items",
										Op:    FilterOpElemMatch,
										ElemMatch: &DocumentFilter{Predicates: []FieldPredicate{
											{Field: "sku", Op: FilterOpEq, Value: FieldString("s1")},
										}},
									},
								}},
								DocumentMutation{Ops: []FieldMutation{
									{Op: FieldOpInc, Path: "items.$.qty", Value: FieldInt64(1)},
								}},
								MutateByFilterOptions{},
							)
							if err != nil {
								errCh <- err
								return
							}
						}
					}
				}(w)
			}
			wg.Wait()
			close(errCh)
			for err := range errCh {
				t.Fatalf("concurrent positional mutation error: %v", err)
			}

			got := decodePositionalTestDocMap(t, col, format, []byte("r1"))
			scores := got["scores"].([]any)
			wantScores := int64((workers / 2) * iters)
			for idx, sc := range scores {
				if asInt64Test(t, sc) != wantScores {
					t.Fatalf("scores[%d]=%v, want %d", idx, sc, wantScores)
				}
			}
			items := got["items"].([]any)
			wantQty := int64((workers / 2) * iters)
			if asInt64Test(t, items[0].(map[string]any)["qty"]) != wantQty {
				t.Fatalf("items[0].qty=%v, want %d", items[0].(map[string]any)["qty"], wantQty)
			}
			if asInt64Test(t, items[1].(map[string]any)["qty"]) != 0 {
				t.Fatalf("items[1].qty=%v, want 0", items[1].(map[string]any)["qty"])
			}
		})
	}
}
