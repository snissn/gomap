package mongogateway

import (
	"bytes"
	"context"
	"testing"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func TestPositionalArrayUpdatesDollarAndAllElements(t *testing.T) {
	srv, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	coll := client.Database("app").Collection("carts")

	// Pre-create collection with a multikey index on items.sku to verify index maintenance on positional update.
	gwName, err := gatewayCollectionName("app", "carts")
	if err != nil {
		t.Fatalf("gatewayCollectionName: %v", err)
	}
	if _, err := srv.Collections.CreateCollection(&collections.CollectionMeta{
		Name:    gwName,
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := srv.Collections.OpenCollection(gwName)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.CreateIndex(collections.IndexDefinition{
		Name:      "items_sku_1",
		Field:     "items.sku",
		ValueType: collections.IndexValueString,
		MultiKey:  true,
	}); err != nil {
		t.Fatalf("CreateIndex multikey: %v", err)
	}

	if _, err := coll.InsertOne(ctx, bson.D{
		{Key: "_id", Value: "c1"},
		{Key: "scores", Value: bson.A{int32(10), int32(20), int32(30)}},
		{Key: "items", Value: bson.A{
			bson.D{{Key: "sku", Value: "a"}, {Key: "qty", Value: int32(1)}, {Key: "note", Value: "old"}},
			bson.D{{Key: "sku", Value: "b"}, {Key: "qty", Value: int32(5)}, {Key: "note", Value: "keep"}},
		}},
	}); err != nil {
		t.Fatalf("InsertOne: %v", err)
	}

	// 1. $ with direct array scalar equality: scores: 20 -> $inc scores.$ by 5
	res, err := coll.UpdateOne(ctx,
		bson.D{{Key: "_id", Value: "c1"}, {Key: "scores", Value: int32(20)}},
		bson.D{{Key: "$inc", Value: bson.D{{Key: "scores.$", Value: int32(5)}}}},
	)
	if err != nil || res.MatchedCount != 1 || res.ModifiedCount != 1 {
		t.Fatalf("UpdateOne scores.$: res=%+v err=%v", res, err)
	}

	// 2. $ with $elemMatch: items.$elemMatch{sku:"a", qty:{$gte:1}} -> $set items.$.qty=4, $unset items.$.note
	res, err = coll.UpdateOne(ctx,
		bson.D{
			{Key: "_id", Value: "c1"},
			{Key: "items", Value: bson.D{{Key: "$elemMatch", Value: bson.D{
				{Key: "sku", Value: "a"},
				{Key: "qty", Value: bson.D{{Key: "$gte", Value: int32(1)}}},
			}}}},
		},
		bson.D{
			{Key: "$set", Value: bson.D{{Key: "items.$.qty", Value: int32(4)}}},
			{Key: "$unset", Value: bson.D{{Key: "items.$.note", Value: ""}}},
		},
	)
	if err != nil || res.MatchedCount != 1 || res.ModifiedCount != 1 {
		t.Fatalf("UpdateOne items.$: res=%+v err=%v", res, err)
	}

	// 3. $[] across all elements: $inc scores.$[] by 1 and $inc items.$[].qty by 2
	res, err = coll.UpdateOne(ctx,
		bson.D{{Key: "_id", Value: "c1"}},
		bson.D{{Key: "$inc", Value: bson.D{
			{Key: "scores.$[]", Value: int32(1)},
			{Key: "items.$[].qty", Value: int32(2)},
		}}},
	)
	if err != nil || res.MatchedCount != 1 || res.ModifiedCount != 1 {
		t.Fatalf("UpdateOne $[]: res=%+v err=%v", res, err)
	}

	var got bson.M
	if err := coll.FindOne(ctx, bson.D{{Key: "_id", Value: "c1"}}).Decode(&got); err != nil {
		t.Fatalf("FindOne: %v", err)
	}
	scores, _ := got["scores"].(bson.A)
	if len(scores) != 3 || toInt64Test(scores[0]) != 11 || toInt64Test(scores[1]) != 26 || toInt64Test(scores[2]) != 31 {
		t.Fatalf("unexpected scores: %+v", scores)
	}
	items, _ := got["items"].(bson.A)
	if len(items) != 2 {
		t.Fatalf("unexpected items len: %+v", items)
	}
	item0 := bsonDocToMap(t, items[0])
	item1 := bsonDocToMap(t, items[1])
	if toInt64Test(item0["qty"]) != 6 {
		t.Fatalf("item0 qty=%v, want 6", item0["qty"])
	}
	if _, exists := item0["note"]; exists {
		t.Fatalf("item0 note should have been unset: %+v", item0)
	}
	if toInt64Test(item1["qty"]) != 7 || item1["note"] != "keep" {
		t.Fatalf("unexpected item1: %+v", item1)
	}

	// 4. Positional $set updating indexed field items.$.sku maintains index!
	res, err = coll.UpdateOne(ctx,
		bson.D{{Key: "_id", Value: "c1"}, {Key: "items.sku", Value: "a"}},
		bson.D{{Key: "$set", Value: bson.D{{Key: "items.$.sku", Value: "z"}}}},
	)
	if err != nil || res.MatchedCount != 1 || res.ModifiedCount != 1 {
		t.Fatalf("UpdateOne items.$.sku: res=%+v err=%v", res, err)
	}
	var indexedHit bson.M
	if err := coll.FindOne(ctx, bson.D{{Key: "items.sku", Value: "z"}}).Decode(&indexedHit); err != nil {
		t.Fatalf("FindOne by updated indexed items.sku=z: %v", err)
	}
	if indexedHit["_id"] != "c1" {
		t.Fatalf("expected c1, got %+v", indexedHit)
	}
}

func TestPositionalArrayUpdatesFailClosed(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	coll := client.Database("app").Collection("badpos")
	if _, err := coll.InsertOne(ctx, bson.D{
		{Key: "_id", Value: "d1"},
		{Key: "notArray", Value: "hello"},
		{Key: "tags", Value: bson.A{"x", "y"}},
	}); err != nil {
		t.Fatalf("InsertOne: %v", err)
	}

	cases := []struct {
		name   string
		filter bson.D
		update bson.D
		upsert bool
	}{
		{
			name:   "dollar_without_array_predicate",
			filter: bson.D{{Key: "_id", Value: "d1"}},
			update: bson.D{{Key: "$set", Value: bson.D{{Key: "tags.$", Value: "z"}}}},
		},
		{
			name:   "dollar_on_upsert",
			filter: bson.D{{Key: "_id", Value: "missing"}},
			update: bson.D{{Key: "$set", Value: bson.D{{Key: "tags.$", Value: "z"}}}},
			upsert: true,
		},
		{
			name:   "nested_dollar",
			filter: bson.D{{Key: "a", Value: 1}},
			update: bson.D{{Key: "$set", Value: bson.D{{Key: "a.$.b.$", Value: 1}}}},
		},
		{
			name:   "nested_all_elements",
			filter: bson.D{{Key: "_id", Value: "d1"}},
			update: bson.D{{Key: "$set", Value: bson.D{{Key: "a.$[].b.$[]", Value: 1}}}},
		},
		{
			name:   "filtered_positional_identifier",
			filter: bson.D{{Key: "_id", Value: "d1"}},
			update: bson.D{{Key: "$set", Value: bson.D{{Key: "tags.$[elem]", Value: "z"}}}},
		},
		{
			name:   "non_array_target",
			filter: bson.D{{Key: "_id", Value: "d1"}},
			update: bson.D{{Key: "$set", Value: bson.D{{Key: "notArray.$[]", Value: "z"}}}},
		},
		{
			name:   "inc_on_non_numeric_element",
			filter: bson.D{{Key: "_id", Value: "d1"}},
			update: bson.D{{Key: "$inc", Value: bson.D{{Key: "tags.$[]", Value: int32(1)}}}},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var opts *options.UpdateOneOptionsBuilder
			if tc.upsert {
				opts = options.UpdateOne().SetUpsert(true)
			}
			_, err := coll.UpdateOne(ctx, tc.filter, tc.update, opts)
			if err == nil {
				t.Fatalf("expected BadValue error for %s, got nil", tc.name)
			}
		})
	}
}

func TestPositionalArrayUpdateCOWImmutability(t *testing.T) {
	orig, err := marshalDocument(bson.D{
		{Key: "_id", Value: "cow1"},
		{Key: "nums", Value: bson.A{int32(1), int32(2), int32(3)}},
	})
	if err != nil {
		t.Fatalf("marshalDocument: %v", err)
	}
	snapshot := bytes.Clone(orig)
	updateDoc, err := marshalDocument(bson.D{
		{Key: "$inc", Value: bson.D{{Key: "nums.$[]", Value: int32(10)}}},
	})
	if err != nil {
		t.Fatalf("marshalDocument update: %v", err)
	}
	mutation, err := parseMongoMutation(updateDoc)
	if err != nil {
		t.Fatalf("parseMongoMutation: %v", err)
	}
	updated, changed, err := applyMongoMutationWithContext(orig, mutation, false, findPlan{}, nil)
	if err != nil || !changed {
		t.Fatalf("applyMongoMutationWithContext: changed=%v err=%v", changed, err)
	}
	if !bytes.Equal(orig, snapshot) {
		t.Fatalf("COW violation: original BSON bytes were mutated in place!")
	}
	if bytes.Equal(updated, snapshot) {
		t.Fatalf("expected updated document to differ from original")
	}
}

func TestPositionalArrayUpdateCommandWALRecovery(t *testing.T) {
	dir := t.TempDir()
	openServer := func() *StandaloneServer {
		s, err := OpenStandaloneServer(StandaloneOptions{
			Dir:     dir,
			Profile: treedb.ProfileCommandWALDurable,
			DefaultCollectionOptions: collections.CollectionOptions{
				DocumentFormat: collections.DocumentFormatBSON,
			},
		})
		if err != nil {
			t.Fatalf("OpenStandaloneServer: %v", err)
		}
		return s
	}

	s1 := openServer()
	client1, cancel1, ln1, serveErr1 := startStandaloneMongoClientForTest(t, s1)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	coll1 := client1.Database("walapp").Collection("orders")
	if _, err := coll1.InsertOne(ctx, bson.D{
		{Key: "_id", Value: "w1"},
		{Key: "lines", Value: bson.A{
			bson.D{{Key: "sku", Value: "pen"}, {Key: "qty", Value: int32(2)}},
			bson.D{{Key: "sku", Value: "pad"}, {Key: "qty", Value: int32(3)}},
		}},
	}); err != nil {
		stopStandaloneMongoClientForTest(t, client1, cancel1, ln1, serveErr1, s1)
		t.Fatalf("InsertOne: %v", err)
	}
	if _, err := coll1.UpdateOne(ctx,
		bson.D{{Key: "_id", Value: "w1"}, {Key: "lines.sku", Value: "pen"}},
		bson.D{{Key: "$inc", Value: bson.D{{Key: "lines.$.qty", Value: int32(5)}}}},
	); err != nil {
		stopStandaloneMongoClientForTest(t, client1, cancel1, ln1, serveErr1, s1)
		t.Fatalf("UpdateOne $: %v", err)
	}
	if _, err := coll1.UpdateOne(ctx,
		bson.D{{Key: "_id", Value: "w1"}},
		bson.D{{Key: "$inc", Value: bson.D{{Key: "lines.$[].qty", Value: int32(1)}}}},
	); err != nil {
		stopStandaloneMongoClientForTest(t, client1, cancel1, ln1, serveErr1, s1)
		t.Fatalf("UpdateOne $[]: %v", err)
	}
	// Close without explicit checkpoint and reopen to test Command-WAL replay.
	stopStandaloneMongoClientForTest(t, client1, cancel1, ln1, serveErr1, s1)

	s2 := openServer()
	client2, cancel2, ln2, serveErr2 := startStandaloneMongoClientForTest(t, s2)
	defer stopStandaloneMongoClientForTest(t, client2, cancel2, ln2, serveErr2, s2)

	var recovered bson.M
	if err := client2.Database("walapp").Collection("orders").FindOne(ctx, bson.D{{Key: "_id", Value: "w1"}}).Decode(&recovered); err != nil {
		t.Fatalf("FindOne after WAL reopen: %v", err)
	}
	lines, _ := recovered["lines"].(bson.A)
	if len(lines) != 2 {
		t.Fatalf("recovered lines=%+v, want 2", lines)
	}
	l0 := bsonDocToMap(t, lines[0])
	l1 := bsonDocToMap(t, lines[1])
	if toInt64Test(l0["qty"]) != 8 || toInt64Test(l1["qty"]) != 4 {
		t.Fatalf("recovered qtys=(%v,%v), want (8,4)", l0["qty"], l1["qty"])
	}
}
