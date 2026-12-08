package mongogateway

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func openTestRoutedCRUDCluster(t *testing.T, ctx context.Context) (*ClusterBootstrapServer, *mongo.Client) {
	t.Helper()

	cluster, err := OpenClusterBootstrap(ctx, ClusterBootstrapConfig{
		DataDir:        t.TempDir(),
		Profile:        treedb.ProfileCommandWALDurable,
		MongoAddr:      "127.0.0.1:0",
		NativeAddr:     "127.0.0.1:0",
		MetricsAddr:    "127.0.0.1:0",
		ReaperInterval: 25 * time.Millisecond,
		Shards: []ClusterShardConfig{
			{GroupID: "shard-1", Replicas: []ClusterReplicaConfig{{NodeID: "shard-1-n1"}}},
			{GroupID: "shard-2", Replicas: []ClusterReplicaConfig{{NodeID: "shard-2-n1"}}},
		},
		Routes: map[string]string{
			"app.accounts": "shard-1",
			"app.ledger":   "shard-2",
		},
		DatabaseGroups: map[string][]string{
			"app": {"shard-1", "shard-2"},
		},
	})
	if err != nil {
		t.Fatalf("OpenClusterBootstrap: %v", err)
	}
	t.Cleanup(func() {
		if cerr := cluster.Close(); cerr != nil {
			t.Errorf("cluster.Close: %v", cerr)
		}
	})

	uri := fmt.Sprintf("mongodb://%s/?directConnection=true", cluster.MongoAddr())
	client, err := mongo.Connect(options.Client().ApplyURI(uri).SetRetryWrites(false).SetConnectTimeout(5 * time.Second).SetServerSelectionTimeout(5 * time.Second))
	if err != nil {
		t.Fatalf("mongo.Connect(%s): %v", uri, err)
	}
	t.Cleanup(func() {
		discCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = client.Disconnect(discCtx)
	})

	if err := client.Ping(ctx, nil); err != nil {
		t.Fatalf("client.Ping: %v", err)
	}
	return cluster, client
}

func TestClusterRoutedCRUD_EndToEndTwoShardMongoDriver(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	_, client := openTestRoutedCRUDCluster(t, ctx)
	db := client.Database("app")
	accounts := db.Collection("accounts")
	ledger := db.Collection("ledger")

	// 1. Non-transactional InsertOne & InsertMany on both shard-1 (app.accounts)
	// and shard-2 (app.ledger).
	if _, err := accounts.InsertOne(ctx, bson.D{
		{Key: "_id", Value: "acc-1"},
		{Key: "owner", Value: "alice"},
		{Key: "balance", Value: int32(1000)},
	}); err != nil {
		t.Fatalf("accounts.InsertOne: %v", err)
	}
	if _, err := accounts.InsertMany(ctx, []any{
		bson.D{{Key: "_id", Value: "acc-2"}, {Key: "owner", Value: "bob"}, {Key: "balance", Value: int32(500)}},
		bson.D{{Key: "_id", Value: "acc-3"}, {Key: "owner", Value: "carol"}, {Key: "balance", Value: int32(750)}},
	}); err != nil {
		t.Fatalf("accounts.InsertMany: %v", err)
	}

	if _, err := ledger.InsertOne(ctx, bson.D{
		{Key: "_id", Value: "led-1"},
		{Key: "account", Value: "acc-1"},
		{Key: "kind", Value: "debit"},
		{Key: "amount", Value: int32(100)},
	}); err != nil {
		t.Fatalf("ledger.InsertOne: %v", err)
	}
	if _, err := ledger.InsertMany(ctx, []any{
		bson.D{{Key: "_id", Value: "led-2"}, {Key: "account", Value: "acc-1"}, {Key: "kind", Value: "credit"}, {Key: "amount", Value: int32(250)}},
		bson.D{{Key: "_id", Value: "led-3"}, {Key: "account", Value: "acc-2"}, {Key: "kind", Value: "debit"}, {Key: "amount", Value: int32(40)}},
		bson.D{{Key: "_id", Value: "led-4"}, {Key: "account", Value: "acc-2"}, {Key: "kind", Value: "credit"}, {Key: "amount", Value: int32(300)}},
	}); err != nil {
		t.Fatalf("ledger.InsertMany: %v", err)
	}

	// Duplicate key on shard-2 must return Mongo duplicate key error (code 11000).
	_, dupErr := ledger.InsertOne(ctx, bson.D{{Key: "_id", Value: "led-1"}, {Key: "amount", Value: int32(999)}})
	if dupErr == nil || !mongo.IsDuplicateKeyError(dupErr) {
		t.Fatalf("expected duplicate key error on ledger.InsertOne, got: %v", dupErr)
	}

	// 2. Non-transactional FindOne & Find (filter, sort, limit, projection, batchSize)
	// on BOTH shard-1 and shard-2.
	var acc1 bson.M
	if err := accounts.FindOne(ctx, bson.D{{Key: "_id", Value: "acc-1"}}).Decode(&acc1); err != nil {
		t.Fatalf("accounts.FindOne(acc-1): %v", err)
	}
	if acc1["owner"] != "alice" || acc1["balance"] != int32(1000) {
		t.Fatalf("unexpected acc-1 doc: %+v", acc1)
	}

	var led2 bson.M
	if err := ledger.FindOne(ctx, bson.D{{Key: "_id", Value: "led-2"}}).Decode(&led2); err != nil {
		t.Fatalf("ledger.FindOne(led-2) on shard-2: %v", err)
	}
	if led2["account"] != "acc-1" || led2["amount"] != int32(250) {
		t.Fatalf("unexpected led-2 doc: %+v", led2)
	}

	findOpts := options.Find().
		SetSort(bson.D{{Key: "amount", Value: -1}}).
		SetLimit(2).
		SetProjection(bson.D{{Key: "amount", Value: 1}, {Key: "kind", Value: 1}}).
		SetBatchSize(1)
	cur, err := ledger.Find(ctx, bson.D{{Key: "amount", Value: bson.D{{Key: "$gte", Value: int32(100)}}}}, findOpts)
	if err != nil {
		t.Fatalf("ledger.Find on shard-2: %v", err)
	}
	var ledResults []bson.M
	if err := cur.All(ctx, &ledResults); err != nil {
		t.Fatalf("ledger.Find cur.All: %v", err)
	}
	if len(ledResults) != 2 {
		t.Fatalf("ledger.Find len=%d want 2 (%+v)", len(ledResults), ledResults)
	}
	if ledResults[0]["_id"] != "led-4" || ledResults[0]["amount"] != int32(300) {
		t.Fatalf("unexpected ledger.Find[0]: %+v", ledResults[0])
	}
	if _, hasAccount := ledResults[0]["account"]; hasAccount {
		t.Fatalf("projection did not exclude account field: %+v", ledResults[0])
	}
	if ledResults[1]["_id"] != "led-2" || ledResults[1]["amount"] != int32(250) {
		t.Fatalf("unexpected ledger.Find[1]: %+v", ledResults[1])
	}

	// 3. Non-transactional UpdateOne / UpdateMany ($set, $inc, upsert: true) on shard-2.
	u1, err := ledger.UpdateOne(ctx,
		bson.D{{Key: "_id", Value: "led-1"}},
		bson.D{{Key: "$inc", Value: bson.D{{Key: "amount", Value: int32(50)}}}, {Key: "$set", Value: bson.D{{Key: "note", Value: "adjusted"}}}},
	)
	if err != nil {
		t.Fatalf("ledger.UpdateOne: %v", err)
	}
	if u1.MatchedCount != 1 || u1.ModifiedCount != 1 {
		t.Fatalf("ledger.UpdateOne matched=%d modified=%d want 1/1", u1.MatchedCount, u1.ModifiedCount)
	}
	var led1 bson.M
	if err := ledger.FindOne(ctx, bson.D{{Key: "_id", Value: "led-1"}}).Decode(&led1); err != nil {
		t.Fatalf("ledger.FindOne(led-1) after UpdateOne: %v", err)
	}
	if led1["amount"] != int32(150) || led1["note"] != "adjusted" {
		t.Fatalf("unexpected led-1 after UpdateOne: %+v", led1)
	}

	uMany, err := ledger.UpdateMany(ctx,
		bson.D{{Key: "kind", Value: "credit"}},
		bson.D{{Key: "$inc", Value: bson.D{{Key: "amount", Value: int32(10)}}}},
	)
	if err != nil {
		t.Fatalf("ledger.UpdateMany: %v", err)
	}
	if uMany.MatchedCount != 2 || uMany.ModifiedCount != 2 {
		t.Fatalf("ledger.UpdateMany matched=%d modified=%d want 2/2", uMany.MatchedCount, uMany.ModifiedCount)
	}

	uUpsert, err := ledger.UpdateOne(ctx,
		bson.D{{Key: "_id", Value: "led-upsert"}},
		bson.D{{Key: "$set", Value: bson.D{{Key: "account", Value: "acc-3"}, {Key: "kind", Value: "credit"}, {Key: "amount", Value: int32(500)}}}},
		options.UpdateOne().SetUpsert(true),
	)
	if err != nil {
		t.Fatalf("ledger.UpdateOne(upsert): %v", err)
	}
	if uUpsert.UpsertedCount != 1 || uUpsert.UpsertedID != "led-upsert" {
		t.Fatalf("ledger.UpdateOne(upsert) count=%d id=%v want 1/led-upsert", uUpsert.UpsertedCount, uUpsert.UpsertedID)
	}

	// 4. Non-transactional CountDocuments, legacy count command, and Aggregate ($match + $group + $sort) on shard-2.
	cnt, err := ledger.CountDocuments(ctx, bson.D{{Key: "kind", Value: "credit"}})
	if err != nil {
		t.Fatalf("ledger.CountDocuments: %v", err)
	}
	if cnt != 3 {
		t.Fatalf("ledger.CountDocuments(credit)=%d want 3", cnt)
	}

	var countCmdRes bson.M
	if err := db.RunCommand(ctx, bson.D{
		{Key: "count", Value: "ledger"},
		{Key: "query", Value: bson.D{{Key: "kind", Value: "debit"}}},
	}).Decode(&countCmdRes); err != nil {
		t.Fatalf("db.RunCommand(count ledger): %v", err)
	}
	if got := countCmdRes["n"]; got != int64(2) && got != int32(2) {
		t.Fatalf("count command n=%v (%T) want 2", got, got)
	}

	aggCur, err := ledger.Aggregate(ctx, mongo.Pipeline{
		{{Key: "$match", Value: bson.D{{Key: "kind", Value: "credit"}}}},
		{{Key: "$group", Value: bson.D{
			{Key: "_id", Value: "$account"},
			{Key: "total", Value: bson.D{{Key: "$sum", Value: "$amount"}}},
		}}},
		{{Key: "$sort", Value: bson.D{{Key: "total", Value: -1}}}},
	})
	if err != nil {
		t.Fatalf("ledger.Aggregate on shard-2: %v", err)
	}
	var aggRows []struct {
		ID    string `bson:"_id"`
		Total int64  `bson:"total"`
	}
	if err := aggCur.All(ctx, &aggRows); err != nil {
		t.Fatalf("ledger.Aggregate cur.All: %v", err)
	}
	// acc-3: 500, acc-2: 310 (300+10), acc-1: 260 (250+10)
	if len(aggRows) != 3 {
		t.Fatalf("ledger.Aggregate len=%d want 3 (%+v)", len(aggRows), aggRows)
	}
	if aggRows[0].ID != "acc-3" || aggRows[0].Total != 500 {
		t.Fatalf("unexpected aggRows[0]: %+v", aggRows[0])
	}
	if aggRows[1].ID != "acc-2" || aggRows[1].Total != 310 {
		t.Fatalf("unexpected aggRows[1]: %+v", aggRows[1])
	}
	if aggRows[2].ID != "acc-1" || aggRows[2].Total != 260 {
		t.Fatalf("unexpected aggRows[2]: %+v", aggRows[2])
	}

	// 5. Non-transactional DeleteOne & DeleteMany on shard-2.
	d1, err := ledger.DeleteOne(ctx, bson.D{{Key: "_id", Value: "led-3"}})
	if err != nil {
		t.Fatalf("ledger.DeleteOne: %v", err)
	}
	if d1.DeletedCount != 1 {
		t.Fatalf("ledger.DeleteOne deleted=%d want 1", d1.DeletedCount)
	}
	dMany, err := ledger.DeleteMany(ctx, bson.D{{Key: "kind", Value: "credit"}})
	if err != nil {
		t.Fatalf("ledger.DeleteMany: %v", err)
	}
	if dMany.DeletedCount != 3 {
		t.Fatalf("ledger.DeleteMany deleted=%d want 3", dMany.DeletedCount)
	}
	remaining, err := ledger.CountDocuments(ctx, bson.D{})
	if err != nil {
		t.Fatalf("ledger.CountDocuments(all) after deletes: %v", err)
	}
	if remaining != 1 {
		t.Fatalf("remaining ledger docs=%d want 1 (led-1)", remaining)
	}

	// 6. Unrouted collection fails closed rather than silently hitting shard-1 local storage.
	unrouted := db.Collection("unrouted_coll")
	if _, err := unrouted.InsertOne(ctx, bson.D{{Key: "_id", Value: "u1"}}); err == nil {
		t.Fatalf("expected error inserting into unrouted collection, got nil")
	}
	if err := unrouted.FindOne(ctx, bson.D{{Key: "_id", Value: "u1"}}).Err(); err == nil || err == mongo.ErrNoDocuments {
		t.Fatalf("expected routing error finding in unrouted collection, got: %v", err)
	}
}

func TestClusterRoutedCRUD_TxnInteroperability(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	_, client := openTestRoutedCRUDCluster(t, ctx)
	db := client.Database("app")
	accounts := db.Collection("accounts")
	ledger := db.Collection("ledger")

	// Write non-transactionally to shard-2 (app.ledger).
	if _, err := ledger.InsertOne(ctx, bson.D{
		{Key: "_id", Value: "non-txn-1"},
		{Key: "amount", Value: int32(42)},
	}); err != nil {
		t.Fatalf("non-txn ledger.InsertOne: %v", err)
	}

	// Read that shard-2 document inside a cross-shard transaction, and write
	// to BOTH shard-1 (accounts) and shard-2 (ledger) inside the transaction.
	sess, err := client.StartSession()
	if err != nil {
		t.Fatalf("StartSession: %v", err)
	}
	defer sess.EndSession(ctx)

	_, err = sess.WithTransaction(ctx, func(txCtx context.Context) (any, error) {
		var got bson.M
		if err := ledger.FindOne(txCtx, bson.D{{Key: "_id", Value: "non-txn-1"}}).Decode(&got); err != nil {
			return nil, fmt.Errorf("txn read of non-txn shard-2 doc: %w", err)
		}
		if got["amount"] != int32(42) {
			return nil, fmt.Errorf("unexpected amount inside txn: %+v", got)
		}
		if _, err := accounts.InsertOne(txCtx, bson.D{
			{Key: "_id", Value: "txn-acc-1"},
			{Key: "balance", Value: int32(900)},
		}); err != nil {
			return nil, err
		}
		if _, err := ledger.InsertOne(txCtx, bson.D{
			{Key: "_id", Value: "txn-led-1"},
			{Key: "amount", Value: int32(100)},
		}); err != nil {
			return nil, err
		}
		return nil, nil
	})
	if err != nil {
		t.Fatalf("WithTransaction: %v", err)
	}

	// Read both transactionally-committed documents non-transactionally!
	var acc bson.M
	if err := accounts.FindOne(ctx, bson.D{{Key: "_id", Value: "txn-acc-1"}}).Decode(&acc); err != nil {
		t.Fatalf("non-txn accounts.FindOne(txn-acc-1): %v", err)
	}
	if acc["balance"] != int32(900) {
		t.Fatalf("unexpected txn-acc-1: %+v", acc)
	}

	var led bson.M
	if err := ledger.FindOne(ctx, bson.D{{Key: "_id", Value: "txn-led-1"}}).Decode(&led); err != nil {
		t.Fatalf("non-txn ledger.FindOne(txn-led-1) on shard-2: %v", err)
	}
	if led["amount"] != int32(100) {
		t.Fatalf("unexpected txn-led-1: %+v", led)
	}

	// Verify non-transactional CountDocuments on shard-2 sees both docs (non-txn-1 + txn-led-1).
	cnt, err := ledger.CountDocuments(ctx, bson.D{})
	if err != nil {
		t.Fatalf("non-txn ledger.CountDocuments: %v", err)
	}
	if cnt != 2 {
		t.Fatalf("ledger.CountDocuments=%d want 2", cnt)
	}
}

func TestClusterRoutedCRUD_OrderedAndUnorderedUpdateErrorsLookupAndRetryableWrites(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	cluster, client := openTestRoutedCRUDCluster(t, ctx)
	db := client.Database("app")
	ledger := db.Collection("ledger")

	if _, err := ledger.InsertMany(ctx, []any{
		bson.D{{Key: "_id", Value: "led-1"}, {Key: "status", Value: "open"}, {Key: "amount", Value: int32(100)}},
		bson.D{{Key: "_id", Value: "led-2"}, {Key: "status", Value: "open"}, {Key: "amount", Value: int32(200)}},
		bson.D{{Key: "_id", Value: "led-3"}, {Key: "status", Value: "open"}, {Key: "amount", Value: int32(300)}},
	}); err != nil {
		t.Fatalf("ledger.InsertMany: %v", err)
	}

	// 1. ordered: true — entry 0 succeeds, entry 1 fails at runtime ($inc on string),
	// entry 2 must NOT run; entry 0 MUST be durably committed before returning writeErrors.
	ordErr := db.RunCommand(ctx, bson.D{
		{Key: "update", Value: "ledger"},
		{Key: "ordered", Value: true},
		{Key: "updates", Value: bson.A{
			bson.D{
				{Key: "q", Value: bson.D{{Key: "_id", Value: "led-1"}}},
				{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "status", Value: "settled"}}}}},
			},
			bson.D{
				{Key: "q", Value: bson.D{{Key: "_id", Value: "led-1"}}},
				{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "status", Value: int32(1)}}}}},
			},
			bson.D{
				{Key: "q", Value: bson.D{{Key: "_id", Value: "led-2"}}},
				{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "status", Value: "should-not-run"}}}}},
			},
		}},
	}).Err()
	var ordWriteExc mongo.WriteException
	if !errors.As(ordErr, &ordWriteExc) || len(ordWriteExc.WriteErrors) != 1 || ordWriteExc.WriteErrors[0].Index != 1 {
		t.Fatalf("ordered update expected WriteException with 1 error at index 1, got: %v", ordErr)
	}
	var got1, got2 bson.M
	if err := ledger.FindOne(ctx, bson.D{{Key: "_id", Value: "led-1"}}).Decode(&got1); err != nil {
		t.Fatalf("FindOne(led-1): %v", err)
	}
	if got1["status"] != "settled" {
		t.Fatalf("ordered update entry 0 was not durably committed: %+v", got1)
	}
	if err := ledger.FindOne(ctx, bson.D{{Key: "_id", Value: "led-2"}}).Decode(&got2); err != nil {
		t.Fatalf("FindOne(led-2): %v", err)
	}
	if got2["status"] != "open" {
		t.Fatalf("ordered update entry 2 should not have run: %+v", got2)
	}

	// 2. ordered: false — entry 0 succeeds, entry 1 fails at runtime ($inc on string),
	// entry 2 MUST still execute and commit alongside entry 0!
	unordErr := db.RunCommand(ctx, bson.D{
		{Key: "update", Value: "ledger"},
		{Key: "ordered", Value: false},
		{Key: "updates", Value: bson.A{
			bson.D{
				{Key: "q", Value: bson.D{{Key: "_id", Value: "led-1"}}},
				{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "note", Value: "u0"}}}}},
			},
			bson.D{
				{Key: "q", Value: bson.D{{Key: "_id", Value: "led-1"}}},
				{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "status", Value: int32(1)}}}}},
			},
			bson.D{
				{Key: "q", Value: bson.D{{Key: "_id", Value: "led-2"}}},
				{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "note", Value: "u2"}}}}},
			},
		}},
	}).Err()
	var unordWriteExc mongo.WriteException
	if !errors.As(unordErr, &unordWriteExc) || len(unordWriteExc.WriteErrors) != 1 || unordWriteExc.WriteErrors[0].Index != 1 {
		t.Fatalf("unordered update expected WriteException with 1 error at index 1, got: %v", unordErr)
	}
	if err := ledger.FindOne(ctx, bson.D{{Key: "_id", Value: "led-1"}}).Decode(&got1); err != nil {
		t.Fatalf("FindOne(led-1) after unordered: %v", err)
	}
	if err := ledger.FindOne(ctx, bson.D{{Key: "_id", Value: "led-2"}}).Decode(&got2); err != nil {
		t.Fatalf("FindOne(led-2) after unordered: %v", err)
	}
	if got1["note"] != "u0" || got2["note"] != "u2" {
		t.Fatalf("unordered update did not commit both surviving entries: led-1=%+v led-2=%+v", got1, got2)
	}

	// 3. Routed multi-shard aggregate with $lookup executes via ReadIndex-fenced
	// cross-shard collection resolution.
	lookupCur, lookupErr := ledger.Aggregate(ctx, mongo.Pipeline{
		{{Key: "$lookup", Value: bson.D{
			{Key: "from", Value: "accounts"},
			{Key: "localField", Value: "account"},
			{Key: "foreignField", Value: "_id"},
			{Key: "as", Value: "acct"},
		}}},
	})
	if lookupErr != nil {
		t.Fatalf("expected routed aggregate $lookup to succeed, got: %v", lookupErr)
	}
	var lookupDocs []bson.M
	if err := lookupCur.All(ctx, &lookupDocs); err != nil {
		t.Fatalf("lookupCur.All: %v", err)
	}
	if len(lookupDocs) == 0 {
		t.Fatalf("expected non-empty routed $lookup result")
	}

	// 4. Stray transaction markers on non-transactional routed writes must still
	// be rejected, while valid retryable writes (lsid + positive txnNumber) are
	// deduplicated cleanly.
	lsid := testSessionDoc(0xC7)
	strayErr := db.RunCommand(ctx, bson.D{
		{Key: "update", Value: "ledger"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "_id", Value: "led-1"}}},
			{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "amount", Value: int32(1)}}}}},
		}}},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(-1)},
	}).Err()
	if strayErr == nil {
		t.Fatalf("expected routed update with non-positive txnNumber to be rejected, got nil")
	}

	// 5. Routed find with limit: 1 on shard-2 must stop before MaxFindScanDocuments
	// instead of scanning the entire collection and failing the scan cap.
	prevMaxScan := cluster.MongoServer().MaxFindScanDocuments
	cluster.MongoServer().MaxFindScanDocuments = 2
	defer func() { cluster.MongoServer().MaxFindScanDocuments = prevMaxScan }()

	cur, err := ledger.Find(ctx, bson.D{}, options.Find().SetLimit(1))
	if err != nil {
		t.Fatalf("ledger.Find(limit=1) with MaxFindScanDocuments=2 on 3 docs: %v", err)
	}
	var limited []bson.M
	if err := cur.All(ctx, &limited); err != nil {
		t.Fatalf("cur.All(limit=1): %v", err)
	}
	if len(limited) != 1 {
		t.Fatalf("expected 1 doc from limit=1 find, got %d", len(limited))
	}

	// 6. Empty-filter count / EstimatedDocumentCount on shard-2 must use covering
	// count and succeed even when MaxFindScanDocuments (2) < total docs (3).
	estCount, err := ledger.EstimatedDocumentCount(ctx)
	if err != nil {
		t.Fatalf("ledger.EstimatedDocumentCount with MaxFindScanDocuments=2 on 3 docs: %v", err)
	}
	if estCount != 3 {
		t.Fatalf("ledger.EstimatedDocumentCount=%d want 3", estCount)
	}

	// 7. CountDocuments (aggregate $match+$group) and $limit: 1 aggregate on
	// shard-2 must also use bounded planning / covering counts when
	// MaxFindScanDocuments (2) < total docs (3).
	cntDocs, err := ledger.CountDocuments(ctx, bson.D{})
	if err != nil {
		t.Fatalf("ledger.CountDocuments with MaxFindScanDocuments=2 on 3 docs: %v", err)
	}
	if cntDocs != 3 {
		t.Fatalf("ledger.CountDocuments=%d want 3", cntDocs)
	}
	limAggCur, err := ledger.Aggregate(ctx, mongo.Pipeline{
		{{Key: "$limit", Value: int32(1)}},
	})
	if err != nil {
		t.Fatalf("ledger.Aggregate($limit=1) with MaxFindScanDocuments=2 on 3 docs: %v", err)
	}
	var limAggDocs []bson.M
	if err := limAggCur.All(ctx, &limAggDocs); err != nil {
		t.Fatalf("limAggCur.All: %v", err)
	}
	if len(limAggDocs) != 1 {
		t.Fatalf("expected 1 doc from $limit=1 aggregate, got %d", len(limAggDocs))
	}

	// 8. Unsupported writeConcern (e.g. w: 2) on routed insert/update must be rejected.
	wcErr := db.RunCommand(ctx, bson.D{
		{Key: "insert", Value: "ledger"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "wc-bad"}}}},
		{Key: "writeConcern", Value: bson.D{{Key: "w", Value: int32(2)}}},
	}).Err()
	if wcErr == nil {
		t.Fatalf("expected unsupported writeConcern w:2 on routed insert to be rejected, got nil")
	}

	// 9. Routed update & delete with compound {_id: "led-3", status: "open"} must
	// use the parsed exact-ID point-read path instead of full-collection scan
	// (succeeds with MaxFindScanDocuments=2 on 3 docs).
	eqUpd, err := ledger.UpdateOne(ctx,
		bson.D{{Key: "_id", Value: "led-3"}, {Key: "status", Value: "open"}},
		bson.D{{Key: "$set", Value: bson.D{{Key: "note", Value: "eq-ok"}}}},
	)
	if err != nil {
		t.Fatalf("ledger.UpdateOne({_id: led-3, status: open}) with MaxFindScanDocuments=2: %v", err)
	}
	if eqUpd.MatchedCount != 1 || eqUpd.ModifiedCount != 1 {
		t.Fatalf("expected matched=1 modified=1 for compound exact-_id update, got %+v", eqUpd)
	}

	// 10. A parse-invalid later update entry (e.g. replacement with multi: true)
	// must fail the entire command BEFORE item 0 commits.
	parseErr := db.RunCommand(ctx, bson.D{
		{Key: "update", Value: "ledger"},
		{Key: "updates", Value: bson.A{
			bson.D{
				{Key: "q", Value: bson.D{{Key: "_id", Value: "led-3"}}},
				{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "note", Value: "must-not-commit"}}}}},
			},
			bson.D{
				{Key: "q", Value: bson.D{{Key: "_id", Value: "led-2"}}},
				{Key: "u", Value: bson.D{{Key: "replaced", Value: true}}},
				{Key: "multi", Value: true},
			},
		}},
	}).Err()
	if parseErr == nil {
		t.Fatalf("expected parse-invalid multi replacement update batch to fail, got nil")
	}
	var led3After bson.M
	if err := ledger.FindOne(ctx, bson.D{{Key: "_id", Value: "led-3"}}).Decode(&led3After); err != nil {
		t.Fatalf("FindOne(led-3) after rejected parse batch: %v", err)
	}
	if led3After["note"] != "eq-ok" {
		t.Fatalf("item 0 should not have committed on parse-invalid batch: %+v", led3After)
	}

	eqDel, err := ledger.DeleteOne(ctx, bson.D{{Key: "_id", Value: "led-3"}, {Key: "status", Value: "open"}})
	if err != nil {
		t.Fatalf("ledger.DeleteOne({_id: led-3, status: open}) with MaxFindScanDocuments=2: %v", err)
	}
	if eqDel.DeletedCount != 1 {
		t.Fatalf("expected deleted=1 for compound exact-_id delete, got %+v", eqDel)
	}
}

func TestClusterRoutedCRUD_CrossShardAndSelfLookup(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	_, client := openTestRoutedCRUDCluster(t, ctx)
	db := client.Database("app")
	accounts := db.Collection("accounts")
	ledger := db.Collection("ledger")

	if _, err := accounts.InsertMany(ctx, []any{
		bson.D{{Key: "_id", Value: "acc-1"}, {Key: "owner", Value: "alice"}},
		bson.D{{Key: "_id", Value: "acc-2"}, {Key: "owner", Value: "bob"}},
	}); err != nil {
		t.Fatalf("accounts.InsertMany: %v", err)
	}
	if _, err := ledger.InsertMany(ctx, []any{
		bson.D{{Key: "_id", Value: "led-1"}, {Key: "accountId", Value: "acc-1"}, {Key: "amount", Value: int32(100)}},
		bson.D{{Key: "_id", Value: "led-2"}, {Key: "accountId", Value: "acc-1"}, {Key: "amount", Value: int32(250)}, {Key: "parentId", Value: "led-1"}},
		bson.D{{Key: "_id", Value: "led-3"}, {Key: "accountId", Value: "acc-2"}, {Key: "amount", Value: int32(50)}},
	}); err != nil {
		t.Fatalf("ledger.InsertMany: %v", err)
	}

	// 1. Cross-shard $lookup: app.accounts (shard-1) joining from: "ledger" (shard-2).
	cur, err := accounts.Aggregate(ctx, mongo.Pipeline{
		{{Key: "$match", Value: bson.D{{Key: "_id", Value: "acc-1"}}}},
		{{Key: "$lookup", Value: bson.D{
			{Key: "from", Value: "ledger"},
			{Key: "localField", Value: "_id"},
			{Key: "foreignField", Value: "accountId"},
			{Key: "as", Value: "entries"},
		}}},
	})
	if err != nil {
		t.Fatalf("cross-shard accounts.Aggregate($lookup ledger): %v", err)
	}
	var crossDocs []bson.M
	if err := cur.All(ctx, &crossDocs); err != nil {
		t.Fatalf("cross-shard cur.All: %v", err)
	}
	if len(crossDocs) != 1 {
		t.Fatalf("expected 1 cross-shard lookup doc, got %d (%+v)", len(crossDocs), crossDocs)
	}
	entries, ok := crossDocs[0]["entries"].(bson.A)
	if !ok || len(entries) != 2 {
		t.Fatalf("expected 2 joined ledger entries for acc-1, got %T %+v", crossDocs[0]["entries"], crossDocs[0]["entries"])
	}

	// 2. Self-$lookup on shard-2: app.ledger (shard-2) joining from: "ledger" (shard-2).
	selfCur, err := ledger.Aggregate(ctx, mongo.Pipeline{
		{{Key: "$match", Value: bson.D{{Key: "_id", Value: "led-2"}}}},
		{{Key: "$lookup", Value: bson.D{
			{Key: "from", Value: "ledger"},
			{Key: "localField", Value: "parentId"},
			{Key: "foreignField", Value: "_id"},
			{Key: "as", Value: "parent"},
		}}},
	})
	if err != nil {
		t.Fatalf("self-$lookup ledger.Aggregate($lookup ledger): %v", err)
	}
	var selfDocs []bson.M
	if err := selfCur.All(ctx, &selfDocs); err != nil {
		t.Fatalf("self-$lookup cur.All: %v", err)
	}
	if len(selfDocs) != 1 {
		t.Fatalf("expected 1 self-lookup doc, got %d (%+v)", len(selfDocs), selfDocs)
	}
	parents, ok := selfDocs[0]["parent"].(bson.A)
	if !ok || len(parents) != 1 {
		t.Fatalf("expected 1 joined parent ledger entry for led-2, got %T %+v", selfDocs[0]["parent"], selfDocs[0]["parent"])
	}
}

func TestClusterRoutedCRUD_RetryableWriteDeduplication(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	_, client := openTestRoutedCRUDCluster(t, ctx)
	db := client.Database("app")
	ledger := db.Collection("ledger")

	if _, err := ledger.InsertOne(ctx, bson.D{
		{Key: "_id", Value: "ctr-1"},
		{Key: "count", Value: int32(0)},
	}); err != nil {
		t.Fatalf("ledger.InsertOne(ctr-1): %v", err)
	}

	lsid := bson.D{{Key: "id", Value: bson.Binary{
		Subtype: 4,
		Data:    []byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
	}}}

	// 1. Replay the exact same retryable $inc update (lsid + txnNumber: 1) twice on shard-2.
	updCmd := bson.D{
		{Key: "update", Value: "ledger"},
		{Key: "updates", Value: bson.A{
			bson.D{
				{Key: "q", Value: bson.D{{Key: "_id", Value: "ctr-1"}}},
				{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "count", Value: int32(1)}}}}},
			},
		}},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
	}
	var updRes1, updRes2 bson.M
	if err := db.RunCommand(ctx, updCmd).Decode(&updRes1); err != nil {
		t.Fatalf("retryable update #1: %v", err)
	}
	if err := db.RunCommand(ctx, updCmd).Decode(&updRes2); err != nil {
		t.Fatalf("retryable update #2 (replay): %v", err)
	}
	if updRes1["ok"] != 1.0 || updRes2["ok"] != 1.0 {
		t.Fatalf("expected ok:1 for both retryable updates, got %+v and %+v", updRes1, updRes2)
	}

	var ctrDoc bson.M
	if err := ledger.FindOne(ctx, bson.D{{Key: "_id", Value: "ctr-1"}}).Decode(&ctrDoc); err != nil {
		t.Fatalf("FindOne(ctr-1) after replayed update: %v", err)
	}
	if ctrDoc["count"] != int32(1) {
		t.Fatalf("expected stored count=1 after replayed retryable $inc, got %#v", ctrDoc["count"])
	}

	// 2. Replay the exact same retryable insert (lsid + txnNumber: 2) twice on shard-2.
	insCmd := bson.D{
		{Key: "insert", Value: "ledger"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "retry-ins-1"}, {Key: "v", Value: "ok"}},
		}},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(2)},
	}
	var insRes1, insRes2 bson.M
	if err := db.RunCommand(ctx, insCmd).Decode(&insRes1); err != nil {
		t.Fatalf("retryable insert #1: %v", err)
	}
	if err := db.RunCommand(ctx, insCmd).Decode(&insRes2); err != nil {
		t.Fatalf("retryable insert #2 (replay): %v", err)
	}
	if insRes1["ok"] != 1.0 || insRes1["n"] != int32(1) || insRes2["ok"] != 1.0 || insRes2["n"] != int32(1) {
		t.Fatalf("expected ok:1,n:1 for both retryable inserts, got %+v and %+v", insRes1, insRes2)
	}

	// 3. A different txnNumber: 3 executes normally and increments the counter to 2.
	updCmd3 := bson.D{
		{Key: "update", Value: "ledger"},
		{Key: "updates", Value: bson.A{
			bson.D{
				{Key: "q", Value: bson.D{{Key: "_id", Value: "ctr-1"}}},
				{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "count", Value: int32(1)}}}}},
			},
		}},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(3)},
	}
	var updRes3 bson.M
	if err := db.RunCommand(ctx, updCmd3).Decode(&updRes3); err != nil {
		t.Fatalf("retryable update txnNumber=3: %v", err)
	}
	if err := ledger.FindOne(ctx, bson.D{{Key: "_id", Value: "ctr-1"}}).Decode(&ctrDoc); err != nil {
		t.Fatalf("FindOne(ctr-1) after txnNumber=3: %v", err)
	}
	if ctrDoc["count"] != int32(2) {
		t.Fatalf("expected stored count=2 after txnNumber=3, got %#v", ctrDoc["count"])
	}

	// 4. Different stmtId under the same txnNumber executes independently and deduplicates on replay.
	stmtCmd := bson.D{
		{Key: "update", Value: "ledger"},
		{Key: "updates", Value: bson.A{
			bson.D{
				{Key: "q", Value: bson.D{{Key: "_id", Value: "ctr-1"}}},
				{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "count", Value: int32(1)}}}}},
			},
		}},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(3)},
		{Key: "stmtId", Value: int32(7)},
	}
	var stmtRes1, stmtRes2 bson.M
	if err := db.RunCommand(ctx, stmtCmd).Decode(&stmtRes1); err != nil {
		t.Fatalf("retryable update txnNumber=3 stmtId=7 #1: %v", err)
	}
	if err := db.RunCommand(ctx, stmtCmd).Decode(&stmtRes2); err != nil {
		t.Fatalf("retryable update txnNumber=3 stmtId=7 #2 (replay): %v", err)
	}
	if err := ledger.FindOne(ctx, bson.D{{Key: "_id", Value: "ctr-1"}}).Decode(&ctrDoc); err != nil {
		t.Fatalf("FindOne(ctr-1) after stmtId=7: %v", err)
	}
	if ctrDoc["count"] != int32(3) {
		t.Fatalf("expected stored count=3 after stmtId=7 replay, got %#v", ctrDoc["count"])
	}

	// 5. Multi-item retryable batch is rejected cleanly before mutation.
	multiErr := db.RunCommand(ctx, bson.D{
		{Key: "update", Value: "ledger"},
		{Key: "updates", Value: bson.A{
			bson.D{
				{Key: "q", Value: bson.D{{Key: "_id", Value: "ctr-1"}}},
				{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "count", Value: int32(10)}}}}},
			},
			bson.D{
				{Key: "q", Value: bson.D{{Key: "_id", Value: "ctr-1"}}},
				{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "count", Value: int32(20)}}}}},
			},
		}},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(4)},
	}).Err()
	if multiErr == nil {
		t.Fatalf("expected multi-item retryable update batch to be rejected, got nil")
	}
	if err := ledger.FindOne(ctx, bson.D{{Key: "_id", Value: "ctr-1"}}).Decode(&ctrDoc); err != nil {
		t.Fatalf("FindOne(ctr-1) after rejected multi-item batch: %v", err)
	}
	if ctrDoc["count"] != int32(3) {
		t.Fatalf("expected stored count=3 unchanged after rejected multi-item batch, got %#v", ctrDoc["count"])
	}
}
