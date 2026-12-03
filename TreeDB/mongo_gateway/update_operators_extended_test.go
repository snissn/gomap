package mongogateway

import (
	"math"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestExtendedUpdateOperators(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)

	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "ext"},
		{Key: "documents", Value: bson.A{
			bson.D{
				{Key: "_id", Value: "d1"},
				{Key: "low", Value: int64(50)},
				{Key: "high", Value: int64(10)},
				{Key: "price", Value: int64(20)},
				{Key: "old_name", Value: "legacy"},
				{Key: "tags", Value: bson.A{"a", "b", "c", "b", "d"}},
				{Key: "queue", Value: bson.A{int32(1), int32(2), int32(3)}},
			},
		}},
		{Key: "$db", Value: "extdb"},
	}))

	// $min, $max, $mul, $currentDate, $rename
	resp := serveCommand(t, server, 2, bson.D{
		{Key: "update", Value: "ext"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "_id", Value: "d1"}}},
			{Key: "u", Value: bson.D{
				{Key: "$min", Value: bson.D{{Key: "low", Value: int64(25)}}},
				{Key: "$max", Value: bson.D{{Key: "high", Value: int64(99)}}},
				{Key: "$mul", Value: bson.D{{Key: "price", Value: int64(3)}}},
				{Key: "$currentDate", Value: bson.D{{Key: "updatedAt", Value: true}, {Key: "ts", Value: bson.D{{Key: "$type", Value: "timestamp"}}}}},
				{Key: "$rename", Value: bson.D{{Key: "old_name", Value: "new_name"}}},
			}},
		}}},
		{Key: "$db", Value: "extdb"},
	})
	assertOK(t, resp)
	if nMod, _ := resp.Lookup("nModified").Int32OK(); nMod != 1 {
		t.Fatalf("expected nModified=1, got %d", nMod)
	}

	found := serveCommand(t, server, 3, bson.D{{Key: "find", Value: "ext"}, {Key: "filter", Value: bson.D{{Key: "_id", Value: "d1"}}}, {Key: "$db", Value: "extdb"}})
	doc := cursorFirstBatch(t, found)[0]
	if v, _ := doc.Lookup("low").AsInt64OK(); v != 25 {
		t.Fatalf("$min low=%d want 25", v)
	}
	if v, _ := doc.Lookup("high").AsInt64OK(); v != 99 {
		t.Fatalf("$max high=%d want 99", v)
	}
	if v, _ := doc.Lookup("price").AsInt64OK(); v != 60 {
		t.Fatalf("$mul price=%d want 60", v)
	}
	if v, _ := doc.Lookup("new_name").StringValueOK(); v != "legacy" {
		t.Fatalf("$rename new_name=%q want legacy", v)
	}
	if !doc.Lookup("old_name").IsZero() {
		t.Fatalf("expected old_name removed by $rename")
	}
	if doc.Lookup("updatedAt").Type != bson.TypeDateTime {
		t.Fatalf("expected DateTime for updatedAt, got %s", doc.Lookup("updatedAt").Type)
	}
	if doc.Lookup("ts").Type != bson.TypeTimestamp {
		t.Fatalf("expected Timestamp for ts, got %s", doc.Lookup("ts").Type)
	}

	// $min no-op should return nModified=0
	noopResp := serveCommand(t, server, 4, bson.D{
		{Key: "update", Value: "ext"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "_id", Value: "d1"}}},
			{Key: "u", Value: bson.D{{Key: "$min", Value: bson.D{{Key: "low", Value: int64(100)}}}}},
		}}},
		{Key: "$db", Value: "extdb"},
	})
	assertOK(t, noopResp)
	if nMod, _ := noopResp.Lookup("nModified").Int32OK(); nMod != 0 {
		t.Fatalf("expected no-op $min nModified=0, got %d", nMod)
	}

	// $pull, $pullAll, $pop
	arrResp := serveCommand(t, server, 5, bson.D{
		{Key: "update", Value: "ext"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "_id", Value: "d1"}}},
			{Key: "u", Value: bson.D{
				{Key: "$pull", Value: bson.D{{Key: "tags", Value: "b"}}},
				{Key: "$pop", Value: bson.D{{Key: "queue", Value: int32(-1)}}},
			}},
		}}},
		{Key: "$db", Value: "extdb"},
	})
	assertOK(t, arrResp)

	arrResp2 := serveCommand(t, server, 6, bson.D{
		{Key: "update", Value: "ext"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "_id", Value: "d1"}}},
			{Key: "u", Value: bson.D{
				{Key: "$pullAll", Value: bson.D{{Key: "tags", Value: bson.A{"a", "d"}}}},
			}},
		}}},
		{Key: "$db", Value: "extdb"},
	})
	assertOK(t, arrResp2)

	found2 := serveCommand(t, server, 7, bson.D{{Key: "find", Value: "ext"}, {Key: "filter", Value: bson.D{{Key: "_id", Value: "d1"}}}, {Key: "$db", Value: "extdb"}})
	doc2 := cursorFirstBatch(t, found2)[0]
	tagsArr, _ := doc2.Lookup("tags").ArrayOK()
	tagVals, _ := tagsArr.Values()
	if len(tagVals) != 1 || tagVals[0].StringValue() != "c" {
		t.Fatalf("expected tags=[\"c\"], got %v", tagVals)
	}
	queueArr, _ := doc2.Lookup("queue").ArrayOK()
	queueVals, _ := queueArr.Values()
	if len(queueVals) != 2 || queueVals[0].Int32() != 2 || queueVals[1].Int32() != 3 {
		t.Fatalf("expected queue=[2,3], got %v", queueVals)
	}
}

func TestExtendedUpdateOperatorsEdgeCases(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)

	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "edge"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "r1"}, {Key: "a", Value: int32(1)}, {Key: "b", Value: int32(1)}},
			bson.D{{Key: "_id", Value: "m1"}, {Key: "big", Value: int64(math.MaxInt64)}, {Key: "small", Value: int32(2)}},
			bson.D{{Key: "_id", Value: "p1"}, {Key: "nums", Value: bson.A{int32(1), int32(2), int32(3)}}},
		}},
		{Key: "$db", Value: "edgedb"},
	}))

	// 1. $rename onto an equal destination value must still remove source and report nModified=1.
	renResp := serveCommand(t, server, 2, bson.D{
		{Key: "update", Value: "edge"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "_id", Value: "r1"}}},
			{Key: "u", Value: bson.D{{Key: "$rename", Value: bson.D{{Key: "a", Value: "b"}}}}},
		}}},
		{Key: "$db", Value: "edgedb"},
	})
	assertOK(t, renResp)
	if nMod, _ := renResp.Lookup("nModified").Int32OK(); nMod != 1 {
		t.Fatalf("$rename onto equal value nModified=%d want 1", nMod)
	}
	foundR1 := cursorFirstBatch(t, serveCommand(t, server, 3, bson.D{
		{Key: "find", Value: "edge"},
		{Key: "filter", Value: bson.D{{Key: "_id", Value: "r1"}}},
		{Key: "$db", Value: "edgedb"},
	}))[0]
	if !foundR1.Lookup("a").IsZero() {
		t.Fatalf("expected source field a removed by $rename onto equal b")
	}
	if bVal, _ := foundR1.Lookup("b").Int32OK(); bVal != 1 {
		t.Fatalf("expected destination field b=1, got %d", bVal)
	}

	// 2. $mul integer overflow must fail without mutating the document.
	for i, mulDoc := range []bson.D{
		{{Key: "big", Value: int64(2)}},
		{{Key: "big", Value: int32(2)}},
		{{Key: "small", Value: int64(math.MaxInt64)}},
	} {
		ovfResp := serveCommand(t, server, int32(10+i), bson.D{
			{Key: "update", Value: "edge"},
			{Key: "updates", Value: bson.A{bson.D{
				{Key: "q", Value: bson.D{{Key: "_id", Value: "m1"}}},
				{Key: "u", Value: bson.D{{Key: "$mul", Value: mulDoc}}},
			}}},
			{Key: "$db", Value: "edgedb"},
		})
		assertIndexedWriteError(t, ovfResp, 0)
	}
	foundM1 := cursorFirstBatch(t, serveCommand(t, server, 20, bson.D{
		{Key: "find", Value: "edge"},
		{Key: "filter", Value: bson.D{{Key: "_id", Value: "m1"}}},
		{Key: "$db", Value: "edgedb"},
	}))[0]
	if v, _ := foundM1.Lookup("big").Int64OK(); v != math.MaxInt64 {
		t.Fatalf("overflow $mul mutated big to %d", v)
	}
	if v, _ := foundM1.Lookup("small").Int32OK(); v != 2 {
		t.Fatalf("overflow $mul mutated small to %d", v)
	}

	// 3. $pull with predicate/document operand must reject explicitly instead of silently no-oping.
	pullPred := serveCommand(t, server, 30, bson.D{
		{Key: "update", Value: "edge"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "_id", Value: "p1"}}},
			{Key: "u", Value: bson.D{{Key: "$pull", Value: bson.D{{Key: "nums", Value: bson.D{{Key: "$gte", Value: int32(2)}}}}}}},
		}}},
		{Key: "$db", Value: "edgedb"},
	})
	assertCommandError(t, pullPred, "BadValue")

	// 4. $min / $max with embedded-document or array operands must reject explicitly.
	minDoc := serveCommand(t, server, 31, bson.D{
		{Key: "update", Value: "edge"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "_id", Value: "r1"}}},
			{Key: "u", Value: bson.D{{Key: "$min", Value: bson.D{{Key: "b", Value: bson.D{{Key: "x", Value: int32(1)}}}}}}},
		}}},
		{Key: "$db", Value: "edgedb"},
	})
	assertCommandError(t, minDoc, "BadValue")

	maxArr := serveCommand(t, server, 32, bson.D{
		{Key: "update", Value: "edge"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "_id", Value: "r1"}}},
			{Key: "u", Value: bson.D{{Key: "$max", Value: bson.D{{Key: "b", Value: bson.A{int32(1)}}}}}},
		}}},
		{Key: "$db", Value: "edgedb"},
	})
	assertCommandError(t, maxArr, "BadValue")

	minBin := serveCommand(t, server, 321, bson.D{
		{Key: "update", Value: "edge"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "_id", Value: "r1"}}},
			{Key: "u", Value: bson.D{{Key: "$min", Value: bson.D{{Key: "b", Value: bson.Binary{Subtype: 0, Data: []byte{1}}}}}}},
		}}},
		{Key: "$db", Value: "edgedb"},
	})
	assertCommandError(t, minBin, "BadValue")

	// 5. $pullAll comparison work must enforce the shared equality budget before mutation.
	bigArr := make(bson.A, 350)
	for i := range bigArr {
		bigArr[i] = int32(i)
	}
	insBig := serveCommand(t, server, 33, bson.D{
		{Key: "insert", Value: "edge"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "bigpull"}, {Key: "vals", Value: bigArr}}}},
		{Key: "$db", Value: "edgedb"},
	})
	assertOK(t, insBig)
	if n, _ := insBig.Lookup("n").AsInt64OK(); n != 1 {
		t.Fatalf("insert bigpull failed: %s", insBig)
	}
	pullTargets := make(bson.A, 200)
	for i := range pullTargets {
		pullTargets[i] = int32(10000 + i)
	}
	pullOverBudget := serveCommand(t, server, 34, bson.D{
		{Key: "update", Value: "edge"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "_id", Value: "bigpull"}}},
			{Key: "u", Value: bson.D{{Key: "$pullAll", Value: bson.D{{Key: "vals", Value: pullTargets}}}}},
		}}},
		{Key: "$db", Value: "edgedb"},
	})
	if pullOverBudget.Lookup("writeErrors").IsZero() {
		t.Fatalf("expected writeErrors for over-budget $pullAll, got: %s", pullOverBudget)
	}
	assertIndexedWriteError(t, pullOverBudget, 0)
}
