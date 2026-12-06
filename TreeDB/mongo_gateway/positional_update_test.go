package mongogateway

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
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
	// Snapshot the live uncheckpointed data directory before graceful Close() (which
	// runs a final checkpoint) so reopening crashDir genuinely exercises Command-WAL replay.
	if runs := s1.Stats()["treedb.cache.checkpoint.runs"]; runs != "" && runs != "0" {
		t.Fatalf("expected 0 checkpoints before crash snapshot, got %s", runs)
	}
	crashDir := t.TempDir()
	if err := filepath.Walk(dir, func(path string, info os.FileInfo, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(dir, path)
		if err != nil {
			return err
		}
		if rel == "." || filepath.Base(path) == "LOCK" {
			return nil
		}
		dst := filepath.Join(crashDir, rel)
		if info.IsDir() {
			return os.MkdirAll(dst, info.Mode())
		}
		if strings.HasSuffix(info.Name(), ".lock") || info.Name() == "LOCK" {
			return nil
		}
		srcF, err := os.Open(path)
		if err != nil {
			return err
		}
		defer srcF.Close()
		dstF, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, info.Mode())
		if err != nil {
			return err
		}
		_, cpErr := io.Copy(dstF, srcF)
		clErr := dstF.Close()
		if cpErr != nil {
			return cpErr
		}
		return clErr
	}); err != nil {
		stopStandaloneMongoClientForTest(t, client1, cancel1, ln1, serveErr1, s1)
		t.Fatalf("snapshot uncheckpointed data dir: %v", err)
	}
	stopStandaloneMongoClientForTest(t, client1, cancel1, ln1, serveErr1, s1)

	s2, err := OpenStandaloneServer(StandaloneOptions{
		Dir:     crashDir,
		Profile: treedb.ProfileCommandWALDurable,
		DefaultCollectionOptions: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatBSON,
		},
	})
	if err != nil {
		t.Fatalf("OpenStandaloneServer(crashDir): %v", err)
	}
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

func TestMongoGatewayPositionalUpdate_P01_SingleResolvePreMutation(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	coll := client.Database("app").Collection("carts_p01")
	_, err := coll.InsertMany(ctx, []any{
		bson.D{
			{Key: "_id", Value: "c1"},
			{Key: "items", Value: bson.A{
				bson.D{{Key: "sku", Value: "a"}, {Key: "qty", Value: int32(1)}},
				bson.D{{Key: "sku", Value: "a"}, {Key: "qty", Value: int32(5)}},
			}},
		},
		bson.D{
			{Key: "_id", Value: "c2"},
			{Key: "items", Value: bson.A{
				bson.D{{Key: "sku", Value: "a"}, {Key: "qty", Value: int32(1)}, {Key: "note", Value: "old"}},
				bson.D{{Key: "sku", Value: "a"}, {Key: "qty", Value: int32(5)}, {Key: "note", Value: "keep"}},
			}},
		},
	})
	if err != nil {
		t.Fatalf("InsertMany: %v", err)
	}

	// Mutating the matched key ("items.$.sku": "z") and another field ("items.$.qty": 99) in the same
	// update must apply BOTH ops to items[0], leaving items[1].qty == 5.
	res, err := coll.UpdateOne(ctx,
		bson.D{{Key: "_id", Value: "c1"}, {Key: "items.sku", Value: "a"}},
		bson.D{{Key: "$set", Value: bson.D{
			{Key: "items.$.sku", Value: "z"},
			{Key: "items.$.qty", Value: int32(99)},
		}}},
	)
	if err != nil {
		t.Fatalf("UpdateOne c1: %v", err)
	}
	if res.ModifiedCount != 1 {
		t.Fatalf("c1 ModifiedCount=%d want 1", res.ModifiedCount)
	}
	var c1 bson.M
	if err := coll.FindOne(ctx, bson.D{{Key: "_id", Value: "c1"}}).Decode(&c1); err != nil {
		t.Fatalf("FindOne c1: %v", err)
	}
	items1 := c1["items"].(bson.A)
	it0 := bsonDocToMap(t, items1[0])
	it1 := bsonDocToMap(t, items1[1])
	if it0["sku"] != "z" || toInt64Test(it0["qty"]) != 99 {
		t.Fatalf("c1 items[0]=%+v want sku=z qty=99", it0)
	}
	if it1["sku"] != "a" || toInt64Test(it1["qty"]) != 5 {
		t.Fatalf("c1 items[1]=%+v want sku=a qty=5", it1)
	}

	// $elemMatch matching qty:1 followed by $set qty:4 and $unset note:"" must apply both ops to items[0].
	res, err = coll.UpdateOne(ctx,
		bson.D{
			{Key: "_id", Value: "c2"},
			{Key: "items", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "sku", Value: "a"}, {Key: "qty", Value: int32(1)}}}}},
		},
		bson.D{
			{Key: "$set", Value: bson.D{{Key: "items.$.qty", Value: int32(4)}}},
			{Key: "$unset", Value: bson.D{{Key: "items.$.note", Value: ""}}},
		},
	)
	if err != nil {
		t.Fatalf("UpdateOne c2: %v", err)
	}
	if res.ModifiedCount != 1 {
		t.Fatalf("c2 ModifiedCount=%d want 1", res.ModifiedCount)
	}
	var c2 bson.M
	if err := coll.FindOne(ctx, bson.D{{Key: "_id", Value: "c2"}}).Decode(&c2); err != nil {
		t.Fatalf("FindOne c2: %v", err)
	}
	items2 := c2["items"].(bson.A)
	j0 := bsonDocToMap(t, items2[0])
	j1 := bsonDocToMap(t, items2[1])
	if toInt64Test(j0["qty"]) != 4 {
		t.Fatalf("c2 items[0]=%+v want qty=4", j0)
	}
	if _, hasNote := j0["note"]; hasNote {
		t.Fatalf("c2 items[0] should have note unset, got %+v", j0)
	}
	if toInt64Test(j1["qty"]) != 5 || j1["note"] != "keep" {
		t.Fatalf("c2 items[1]=%+v want qty=5 note=keep", j1)
	}
}

func TestMongoGatewayPositionalUpdate_P15_UpsertRejected(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// 1. $elemMatch + upsert: true -> BadValue (code 2)
	err := client.Database("app").RunCommand(ctx, bson.D{
		{Key: "update", Value: "carts_p15"},
		{Key: "updates", Value: bson.A{
			bson.D{
				{Key: "q", Value: bson.D{
					{Key: "_id", Value: "u1"},
					{Key: "items", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "sku", Value: "a"}}}}},
				}},
				{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "status", Value: "x"}}}}},
				{Key: "upsert", Value: true},
			},
		}},
	}).Err()
	if err == nil {
		t.Fatalf("expected BadValue for $elemMatch + upsert: true")
	}
	var ce mongo.CommandError
	if !errors.As(err, &ce) || ce.Code != commandCodeBadValue {
		t.Fatalf("expected BadValue (code %d) for $elemMatch + upsert, got: %v", commandCodeBadValue, err)
	}

	// 2. $[] + upsert: true -> BadValue (code 2)
	err = client.Database("app").RunCommand(ctx, bson.D{
		{Key: "update", Value: "carts_p15"},
		{Key: "updates", Value: bson.A{
			bson.D{
				{Key: "q", Value: bson.D{{Key: "_id", Value: "u2"}}},
				{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "items.$[].qty", Value: int32(1)}}}}},
				{Key: "upsert", Value: true},
			},
		}},
	}).Err()
	if err == nil {
		t.Fatalf("expected BadValue for $[] + upsert: true")
	}
	if !errors.As(err, &ce) || ce.Code != commandCodeBadValue {
		t.Fatalf("expected BadValue (code %d) for $[] + upsert, got: %v", commandCodeBadValue, err)
	}
	if strings.Contains(ce.Message, "positional  ") {
		t.Fatalf("error message has shell-expanded missing $: %q", ce.Message)
	}
}

func TestMongoGatewayPositionalUpdate_P24_ElemMatchLogicalOperators(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	coll := client.Database("app").Collection("carts_p24")
	_, err := coll.InsertOne(ctx, bson.D{
		{Key: "_id", Value: "d1"},
		{Key: "items", Value: bson.A{
			bson.D{{Key: "sku", Value: "a"}, {Key: "qty", Value: int32(1)}},
			bson.D{{Key: "sku", Value: "a"}, {Key: "qty", Value: int32(5)}},
		}},
	})
	if err != nil {
		t.Fatalf("InsertOne: %v", err)
	}

	// Top-level $and inside $elemMatch must be treated as document predicate, not scalar.
	res, err := coll.UpdateOne(ctx,
		bson.D{
			{Key: "_id", Value: "d1"},
			{Key: "items", Value: bson.D{{Key: "$elemMatch", Value: bson.D{
				{Key: "$and", Value: bson.A{
					bson.D{{Key: "sku", Value: "a"}},
					bson.D{{Key: "qty", Value: bson.D{{Key: "$gte", Value: int32(2)}}}},
				}},
			}}}},
		},
		bson.D{{Key: "$set", Value: bson.D{{Key: "items.$.qty", Value: int32(10)}}}},
	)
	if err != nil {
		t.Fatalf("UpdateOne $elemMatch $and: %v", err)
	}
	if res.ModifiedCount != 1 {
		t.Fatalf("ModifiedCount=%d want 1", res.ModifiedCount)
	}
	var got bson.M
	if err := coll.FindOne(ctx, bson.D{{Key: "_id", Value: "d1"}}).Decode(&got); err != nil {
		t.Fatalf("FindOne: %v", err)
	}
	items := got["items"].(bson.A)
	if toInt64Test(bsonDocToMap(t, items[0])["qty"]) != 1 || toInt64Test(bsonDocToMap(t, items[1])["qty"]) != 10 {
		t.Fatalf("items=%+v want qtys (1, 10)", items)
	}
}

func TestMongoGatewayPositionalUpdate_P25_AddRawBSONNumericDefensive(t *testing.T) {
	badDouble := bson.RawValue{Type: bson.TypeDouble, Value: nil}
	goodInt := bson.RawValue{Type: bson.TypeInt32, Value: []byte{1, 0, 0, 0}}
	if _, err := addRawBSONNumeric(badDouble, goodInt, "items.$.qty"); err == nil {
		t.Fatalf("expected error for malformed double in addRawBSONNumeric")
	}
	badInt := bson.RawValue{Type: bson.TypeInt64, Value: []byte{1, 2}}
	if _, err := addRawBSONNumeric(badInt, goodInt, "items.$.qty"); err == nil {
		t.Fatalf("expected error for malformed int64 in addRawBSONNumeric")
	}
}

func TestPositionalUpdateReviewFixesRound1(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	coll := client.Database("r1pos").Collection("items")
	if _, err := coll.InsertMany(ctx, []any{
		bson.D{{Key: "_id", Value: "d1"}, {Key: "a", Value: bson.A{int32(1), int32(2), int32(10)}}, {Key: "tags", Value: bson.A{"x", "y"}}},
	}); err != nil {
		t.Fatalf("InsertMany: %v", err)
	}

	// 1. $elemMatch-only filter marshals empty remaining filter cleanly.
	res, err := coll.UpdateOne(ctx,
		bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "$gt", Value: int32(5)}}}}}},
		bson.D{{Key: "$inc", Value: bson.D{{Key: "a.$", Value: int32(3)}}}},
	)
	if err != nil {
		t.Fatalf("$elemMatch-only UpdateOne: %v", err)
	}
	if res.ModifiedCount != 1 {
		t.Fatalf("$elemMatch-only ModifiedCount=%d, want 1", res.ModifiedCount)
	}

	// 2. findAndModify rejects $elemMatch filter predicates.
	var famOut bson.M
	if err := coll.FindOneAndUpdate(ctx,
		bson.D{{Key: "_id", Value: "d1"}, {Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "$gt", Value: int32(100)}}}}}},
		bson.D{{Key: "$set", Value: bson.D{{Key: "touched", Value: true}}}},
	).Decode(&famOut); err == nil {
		t.Fatalf("expected error for findAndModify with $elemMatch, got %+v", famOut)
	}

	// 3. findAndModify applies positional $[] modifier on exact _id.
	if err := coll.FindOneAndUpdate(ctx,
		bson.D{{Key: "_id", Value: "d1"}},
		bson.D{{Key: "$inc", Value: bson.D{{Key: "a.$[]", Value: int32(1)}}}},
	).Decode(&famOut); err != nil {
		t.Fatalf("findAndModify positional $[]: %v", err)
	}
	var after bson.M
	if err := coll.FindOne(ctx, bson.D{{Key: "_id", Value: "d1"}}).Decode(&after); err != nil {
		t.Fatalf("FindOne: %v", err)
	}
	arr, _ := after["a"].(bson.A)
	if len(arr) != 3 || toInt64Test(arr[0]) != 2 || toInt64Test(arr[1]) != 3 || toInt64Test(arr[2]) != 14 {
		t.Fatalf("after findAndModify $[]: a=%+v, want [2 3 14]", arr)
	}

	// 4. Reject mixed $ and $[] on the same array prefix.
	if _, err := coll.UpdateOne(ctx,
		bson.D{{Key: "_id", Value: "d1"}, {Key: "tags", Value: "x"}},
		bson.D{{Key: "$set", Value: bson.D{{Key: "tags.$", Value: "a"}, {Key: "tags.$[]", Value: "b"}}}},
	); err == nil {
		t.Fatalf("expected error for mixed $ and $[] on same array")
	}

	// 5. Reject negated filter ($ne) binding positional $.
	if _, err := coll.UpdateOne(ctx,
		bson.D{{Key: "_id", Value: "d1"}, {Key: "tags", Value: bson.D{{Key: "$ne", Value: "z"}}}},
		bson.D{{Key: "$set", Value: bson.D{{Key: "tags.$", Value: "bad"}}}},
	); err == nil {
		t.Fatalf("expected error for positional $ with $ne array filter")
	}
}

func TestPositionalElemMatchExactIDReservesTargetBudget(t *testing.T) {
	srv, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	coll := client.Database("r41pos").Collection("items")
	if _, err := coll.InsertMany(ctx, []any{
		bson.D{{Key: "_id", Value: "a"}, {Key: "arr", Value: bson.A{bson.D{{Key: "k", Value: int32(1)}, {Key: "v", Value: int32(0)}}}}},
		bson.D{{Key: "_id", Value: "b"}, {Key: "arr", Value: bson.A{bson.D{{Key: "k", Value: int32(1)}, {Key: "v", Value: int32(0)}}}}},
	}); err != nil {
		t.Fatalf("InsertMany: %v", err)
	}

	origLimit := srv.mongoWriteTargetLimit
	srv.mongoWriteTargetLimit = 1
	defer func() { srv.mongoWriteTargetLimit = origLimit }()

	res := client.Database("r41pos").RunCommand(ctx, bson.D{
		{Key: "update", Value: "items"},
		{Key: "updates", Value: bson.A{
			bson.D{
				{Key: "q", Value: bson.D{{Key: "_id", Value: "a"}, {Key: "arr", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "k", Value: int32(1)}}}}}}},
				{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "arr.$.v", Value: int32(10)}}}}},
			},
			bson.D{
				{Key: "q", Value: bson.D{{Key: "_id", Value: "b"}, {Key: "arr", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "k", Value: int32(1)}}}}}}},
				{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "arr.$.v", Value: int32(20)}}}}},
			},
		}},
	})
	var reply bson.M
	err := res.Decode(&reply)
	var we mongo.WriteException
	if !errors.As(err, &we) || len(we.WriteErrors) != 1 || we.WriteErrors[0].Index != 1 || !strings.Contains(we.WriteErrors[0].Message, "retained-target budget") {
		t.Fatalf("expected single WriteError at index 1 for retained-target budget, got err=%v reply=%+v", err, reply)
	}
}
