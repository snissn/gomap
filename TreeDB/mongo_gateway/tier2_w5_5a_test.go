package mongogateway

import (
	"fmt"
	"strings"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/mongo_gateway/wire"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestW55aPureLiteralRegexPrefixFastPathAndEdgeCases(t *testing.T) {
	db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	server := NewServer()
	server.DefaultCollectionOptions = collections.CollectionOptions{
		DocumentFormat: collections.DocumentFormatBSON,
	}
	server.MaxFindScanDocuments = 500
	server.Collections = collections.NewCollectionManager(db)

	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "createIndexes", Value: "users"},
		{Key: "indexes", Value: bson.A{
			bson.D{{Key: "key", Value: bson.D{{Key: "email", Value: int32(1)}}}, {Key: "name", Value: "email_1"}, {Key: "unique", Value: true}},
		}},
		{Key: "$db", Value: "app"},
	}))

	longPrefix := "longprefix_" + strings.Repeat("x", 40)
	docs := bson.A{
		bson.D{{Key: "_id", Value: int32(1)}, {Key: "email", Value: "user00000000001@example.com"}, {Key: "note", Value: "line1\nuser00000000001"}, {Key: "tags", Value: bson.A{"alpha-1", "beta-2"}}},
		bson.D{{Key: "_id", Value: int32(2)}, {Key: "email", Value: "user00000000002@example.com"}, {Key: "note", Value: "USER00000000002"}, {Key: "tags", Value: bson.A{"beta-9"}}},
		bson.D{{Key: "_id", Value: int32(3)}, {Key: "email", Value: "user00000000003@example.com"}, {Key: "note", Value: "user.dot"}, {Key: "tags", Value: bson.A{"gamma-1"}}},
		bson.D{{Key: "_id", Value: int32(4)}, {Key: "email", Value: "user00000000004@example.com"}, {Key: "note", Value: "userXdot"}, {Key: "tags", Value: bson.A{"alpha-2"}}},
		bson.D{{Key: "_id", Value: int32(5)}, {Key: "email", Value: longPrefix + "_a@example.com"}, {Key: "note", Value: "other"}, {Key: "tags", Value: bson.A{"beta-3"}}},
		bson.D{{Key: "_id", Value: int32(6)}, {Key: "email", Value: longPrefix + "_b@example.com"}, {Key: "note", Value: "other"}, {Key: "tags", Value: bson.A{"delta"}}},
		bson.D{{Key: "_id", Value: int32(7)}, {Key: "email", Value: "USER00000000007@example.com"}, {Key: "note", Value: "upper"}, {Key: "tags", Value: bson.A{"UPPER"}}},
	}
	assertOK(t, serveCommand(t, server, 2, bson.D{
		{Key: "insert", Value: "users"},
		{Key: "documents", Value: docs},
		{Key: "$db", Value: "app"},
	}))

	collectAll := func(t *testing.T, cmd bson.D) []bson.Raw {
		t.Helper()
		resp := serveCommand(t, server, 10, cmd)
		assertOK(t, resp)
		cursor := bson.Raw(resp).Lookup("cursor").Document()
		firstBatch, _ := cursor.Lookup("firstBatch").Array().Values()
		var out []bson.Raw
		for _, v := range firstBatch {
			out = append(out, v.Document())
		}
		cursorID, _ := cursor.Lookup("id").Int64OK()
		reqID := int32(11)
		for cursorID != 0 {
			moreResp := serveCommand(t, server, reqID, bson.D{
				{Key: "getMore", Value: cursorID},
				{Key: "collection", Value: "users"},
				{Key: "batchSize", Value: int32(2)},
				{Key: "$db", Value: "app"},
			})
			assertOK(t, moreResp)
			mc := bson.Raw(moreResp).Lookup("cursor").Document()
			nb, _ := mc.Lookup("nextBatch").Array().Values()
			for _, v := range nb {
				out = append(out, v.Document())
			}
			cursorID, _ = mc.Lookup("id").Int64OK()
			reqID++
		}
		return out
	}

	// 1. Indexed pure literal prefix with limit=0 (no cursor needed).
	got := collectAll(t, bson.D{
		{Key: "find", Value: "users"},
		{Key: "filter", Value: bson.D{{Key: "email", Value: bson.D{{Key: "$regex", Value: "^user0000000000"}}}}},
		{Key: "$db", Value: "app"},
	})
	if len(got) != 4 {
		t.Fatalf("indexed pure prefix got %d docs, want 4", len(got))
	}

	// 2. Indexed pure literal prefix with batchSize < matches (must paginate via cursor).
	got = collectAll(t, bson.D{
		{Key: "find", Value: "users"},
		{Key: "filter", Value: bson.D{{Key: "email", Value: bson.D{{Key: "$regex", Value: "^user0000000000"}}}}},
		{Key: "batchSize", Value: int32(2)},
		{Key: "$db", Value: "app"},
	})
	if len(got) != 4 {
		t.Fatalf("indexed pure prefix paginated got %d docs, want 4", len(got))
	}

	// 3. Indexed pure literal prefix with limit=2.
	got = collectAll(t, bson.D{
		{Key: "find", Value: "users"},
		{Key: "filter", Value: bson.D{{Key: "email", Value: bson.D{{Key: "$regex", Value: "^user0000000000"}}}}},
		{Key: "limit", Value: int32(2)},
		{Key: "$db", Value: "app"},
	})
	if len(got) != 2 {
		t.Fatalf("indexed pure prefix limit=2 got %d docs, want 2", len(got))
	}

	// 4. Long pure literal prefix (> inlineBuf).
	got = collectAll(t, bson.D{
		{Key: "find", Value: "users"},
		{Key: "filter", Value: bson.D{{Key: "email", Value: bson.D{{Key: "$regex", Value: "^" + longPrefix}}}}},
		{Key: "$db", Value: "app"},
	})
	if len(got) != 2 {
		t.Fatalf("long pure prefix got %d docs, want 2", len(got))
	}

	// 5. Case-insensitive flag must NOT use case-sensitive pure literal fast path.
	got = collectAll(t, bson.D{
		{Key: "find", Value: "users"},
		{Key: "filter", Value: bson.D{{Key: "email", Value: bson.D{{Key: "$regex", Value: "^user0000000000"}, {Key: "$options", Value: "i"}}}}},
		{Key: "$db", Value: "app"},
	})
	if len(got) != 5 {
		t.Fatalf("case-insensitive regex got %d docs, want 5", len(got))
	}

	// 6. Multiline flag on unindexed field must match after newline.
	got = collectAll(t, bson.D{
		{Key: "find", Value: "users"},
		{Key: "filter", Value: bson.D{{Key: "note", Value: bson.D{{Key: "$regex", Value: "^user00000000001"}, {Key: "$options", Value: "m"}}}}},
		{Key: "$db", Value: "app"},
	})
	if len(got) != 1 {
		t.Fatalf("multiline regex got %d docs, want 1", len(got))
	}

	// 7. Escaped metacharacter (^user\.dot) must match literal dot only, not userXdot.
	got = collectAll(t, bson.D{
		{Key: "find", Value: "users"},
		{Key: "filter", Value: bson.D{{Key: "note", Value: bson.D{{Key: "$regex", Value: `^user\.dot`}}}}},
		{Key: "$db", Value: "app"},
	})
	if len(got) != 1 {
		t.Fatalf("escaped dot regex got %d docs, want 1", len(got))
	}

	// 8. Array field matching pure literal anchored prefix on unindexed scan.
	got = collectAll(t, bson.D{
		{Key: "find", Value: "users"},
		{Key: "filter", Value: bson.D{{Key: "tags", Value: bson.D{{Key: "$regex", Value: "^beta-"}}}}},
		{Key: "$db", Value: "app"},
	})
	if len(got) != 3 {
		t.Fatalf("array pure prefix regex got %d docs, want 3", len(got))
	}

	// 9. maxFindScanDocuments overflow on indexed pure literal prefix with limit=0.
	server.MaxFindScanDocuments = 3
	overflowResp := serveCommand(t, server, 20, bson.D{
		{Key: "find", Value: "users"},
		{Key: "filter", Value: bson.D{{Key: "email", Value: bson.D{{Key: "$regex", Value: "^user0000000000"}}}}},
		{Key: "$db", Value: "app"},
	})
	if okVal, _ := bson.Raw(overflowResp).Lookup("ok").DoubleOK(); okVal == 1.0 {
		t.Fatalf("expected scan cap error when MaxFindScanDocuments=3 and 4 docs match, got ok=1")
	}
}

func TestW55aOrUnionLazyDedupAndSinglePassMatcherParity(t *testing.T) {
	db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	server := NewServer()
	server.DefaultCollectionOptions = collections.CollectionOptions{
		DocumentFormat: collections.DocumentFormatBSON,
	}
	server.MaxFindScanDocuments = 10000
	server.Collections = collections.NewCollectionManager(db)

	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "createIndexes", Value: "users"},
		{Key: "indexes", Value: bson.A{
			bson.D{{Key: "key", Value: bson.D{{Key: "age", Value: int32(1)}}}, {Key: "name", Value: "age_1"}},
			bson.D{{Key: "key", Value: bson.D{{Key: "active", Value: int32(1)}}}, {Key: "name", Value: "active_1"}},
		}},
		{Key: "$db", Value: "app"},
	}))

	docs := make(bson.A, 0, 100)
	for i := 0; i < 100; i++ {
		age := int64(20 + (i % 10))
		doc := bson.D{
			{Key: "_id", Value: int32(i)},
			{Key: "age", Value: age},
			{Key: "active", Value: i%2 == 0},
		}
		switch i % 5 {
		case 0:
			doc = append(doc, bson.E{Key: "profile", Value: bson.D{{Key: "rank", Value: int64(i % 7)}}})
		case 1:
			// Array child inside embedded doc.
			doc = append(doc, bson.E{Key: "profile", Value: bson.D{{Key: "rank", Value: bson.A{int64(3), int64(4)}}}})
		case 2:
			// Array parent.
			doc = append(doc, bson.E{Key: "profile", Value: bson.A{bson.D{{Key: "rank", Value: int64(3)}}}})
		case 3:
			// Scalar parent.
			doc = append(doc, bson.E{Key: "profile", Value: "scalar"})
		case 4:
			// Missing profile.
		}
		docs = append(docs, doc)
	}
	assertOK(t, serveCommand(t, server, 2, bson.D{
		{Key: "insert", Value: "users"},
		{Key: "documents", Value: docs},
		{Key: "$db", Value: "app"},
	}))

	// Test overlapping $or branches (age==25 OR active==true) where branch 0 has
	// fewer than limit docs and branch 1 overlaps branch 0: must deduplicate!
	filter := bson.D{
		{Key: "$or", Value: bson.A{
			bson.D{{Key: "age", Value: int64(25)}},
			bson.D{{Key: "active", Value: true}},
		}},
		{Key: "$nor", Value: bson.A{
			bson.D{{Key: "profile.rank", Value: int64(3)}},
		}},
		{Key: "profile.rank", Value: bson.D{{Key: "$nin", Value: bson.A{int64(4), int64(5)}}}},
		{Key: "age", Value: bson.D{{Key: "$not", Value: bson.D{{Key: "$lt", Value: int64(21)}}}}},
		{Key: "nonexistent_field", Value: bson.D{{Key: "$exists", Value: false}}},
	}

	resp := serveCommand(t, server, 3, bson.D{
		{Key: "find", Value: "users"},
		{Key: "filter", Value: filter},
		{Key: "limit", Value: int32(40)},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, resp)
	batch, _ := bson.Raw(resp).Lookup("cursor", "firstBatch").Array().Values()
	seenIDs := make(map[int32]struct{}, len(batch))
	for _, v := range batch {
		id, _ := v.Document().Lookup("_id").Int32OK()
		if _, dup := seenIDs[id]; dup {
			t.Fatalf("duplicate _id=%d returned by overlapping or_index_union", id)
		}
		seenIDs[id] = struct{}{}
	}

	// Verify 100% parity between singlePassBSONPlanMatcher and documentMatchesPlanWithBudget
	// on every document in the collection.
	filterRaw := mustDocument(t, filter)
	preds, orB, norB, err := parseFindFilter(filterRaw)
	if err != nil {
		t.Fatalf("parseFindFilter: %v", err)
	}
	plan := finalizeFindPlan(findPlan{predicates: preds, orBranches: orB, norBranches: norB})
	matcher := compileSinglePassBSONPlanMatcher(plan)
	if !matcher.enabled {
		t.Fatalf("expected singlePassBSONPlanMatcher to be enabled")
	}

	wantCount := 0
	for i, d := range docs {
		rawDoc := wire.Document(mustDocument(t, d.(bson.D)))
		b1 := mongoQueryMaxDecimal128Normalizations
		want, err1 := documentMatchesPlanWithBudget(rawDoc, plan, &b1)
		b2 := mongoQueryMaxDecimal128Normalizations
		got, err2 := matcher.matchWithBudget(rawDoc, &b2)
		if (err1 != nil) != (err2 != nil) || want != got {
			t.Fatalf("doc %d mismatch: singlePass=(%v,%v) want=(%v,%v)", i, got, err2, want, err1)
		}
		if want {
			wantCount++
		}
	}
	wantLimited := min(wantCount, 40)
	if len(batch) != wantLimited {
		t.Fatalf("or_index_union returned %d docs, want %d", len(batch), wantLimited)
	}
}

func TestW55aDistinctDirectEncodingEdgeCases(t *testing.T) {
	db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	server := NewServer()
	server.DefaultCollectionOptions = collections.CollectionOptions{
		DocumentFormat: collections.DocumentFormatBSON,
	}
	server.MaxFindScanDocuments = 10000
	server.Collections = collections.NewCollectionManager(db)

	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "createIndexes", Value: "items"},
		{Key: "indexes", Value: bson.A{
			bson.D{{Key: "key", Value: bson.D{{Key: "age", Value: int32(1)}}}, {Key: "name", Value: "age_1"}},
			bson.D{{Key: "key", Value: bson.D{{Key: "city", Value: int32(1)}}}, {Key: "name", Value: "city_1"}},
		}},
		{Key: "$db", Value: "app"},
	}))

	// 1. Empty collection distinct.
	resp := serveCommand(t, server, 2, bson.D{
		{Key: "distinct", Value: "missing_coll"},
		{Key: "key", Value: "age"},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, resp)
	vals, _ := bson.Raw(resp).Lookup("values").Array().Values()
	if len(vals) != 0 {
		t.Fatalf("missing collection distinct got %d values, want 0", len(vals))
	}

	docs := bson.A{
		bson.D{{Key: "_id", Value: int32(1)}, {Key: "age", Value: int32(25)}, {Key: "city", Value: "austin"}, {Key: "tags", Value: bson.A{"a", "b"}}},
		bson.D{{Key: "_id", Value: int32(2)}, {Key: "age", Value: int64(25)}, {Key: "city", Value: "boston"}, {Key: "tags", Value: bson.A{"b", "c"}}},
		bson.D{{Key: "_id", Value: int32(3)}, {Key: "age", Value: int64(30)}, {Key: "city", Value: "austin"}, {Key: "tags", Value: nil}},
		bson.D{{Key: "_id", Value: int32(4)}, {Key: "age", Value: float64(35.0)}, {Key: "city", Value: "chicago"}},
		bson.D{{Key: "_id", Value: int32(5)}, {Key: "age", Value: int64(40)}, {Key: "city", Value: "denver"}},
	}
	assertOK(t, serveCommand(t, server, 3, bson.D{
		{Key: "insert", Value: "items"},
		{Key: "documents", Value: docs},
		{Key: "$db", Value: "app"},
	}))

	// 2. Indexed numeric range distinct: age in [25, 35] -> 3 distinct values (25, 30, 35.0).
	resp = serveCommand(t, server, 4, bson.D{
		{Key: "distinct", Value: "items"},
		{Key: "key", Value: "age"},
		{Key: "query", Value: bson.D{{Key: "age", Value: bson.D{{Key: "$gte", Value: int32(25)}, {Key: "$lte", Value: int32(35)}}}}},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, resp)
	vals, _ = bson.Raw(resp).Lookup("values").Array().Values()
	if len(vals) != 3 {
		t.Fatalf("indexed numeric distinct got %d values (%v), want 3", len(vals), vals)
	}

	// 3. Indexed string range distinct: city in ["austin", "chicago"].
	resp = serveCommand(t, server, 5, bson.D{
		{Key: "distinct", Value: "items"},
		{Key: "key", Value: "city"},
		{Key: "query", Value: bson.D{{Key: "city", Value: bson.D{{Key: "$gte", Value: "austin"}, {Key: "$lte", Value: "chicago"}}}}},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, resp)
	vals, _ = bson.Raw(resp).Lookup("values").Array().Values()
	if len(vals) != 3 {
		t.Fatalf("indexed string distinct got %d values, want 3", len(vals))
	}

	// 4. Empty range result.
	resp = serveCommand(t, server, 6, bson.D{
		{Key: "distinct", Value: "items"},
		{Key: "key", Value: "age"},
		{Key: "query", Value: bson.D{{Key: "age", Value: bson.D{{Key: "$gte", Value: int32(100)}, {Key: "$lte", Value: int32(200)}}}}},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, resp)
	vals, _ = bson.Raw(resp).Lookup("values").Array().Values()
	if len(vals) != 0 {
		t.Fatalf("empty range distinct got %d values, want 0", len(vals))
	}

	// 5. Unindexed array + null distinct (fallback path using marshalDistinctRawValuesResponse).
	resp = serveCommand(t, server, 7, bson.D{
		{Key: "distinct", Value: "items"},
		{Key: "key", Value: "tags"},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, resp)
	vals, _ = bson.Raw(resp).Lookup("values").Array().Values()
	if len(vals) != 4 {
		t.Fatalf("array+null distinct got %d values (%v), want 4 (a,b,c,null)", len(vals), vals)
	}
	var gotStr []string
	var sawNull bool
	for _, v := range vals {
		if v.Type == bson.TypeNull {
			sawNull = true
		} else if s, ok := v.StringValueOK(); ok {
			gotStr = append(gotStr, s)
		} else {
			t.Fatalf("unexpected distinct value type %v", v.Type)
		}
	}
	if !sawNull || len(gotStr) != 3 {
		t.Fatalf("expected 3 strings + null, got strings=%v sawNull=%v", gotStr, sawNull)
	}
	_ = fmt.Sprintf("%v", gotStr)
}

func TestW55aCodexSinglePredOrAndZeroBatchSizeRegex(t *testing.T) {
	db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	server := NewServer()
	server.DefaultCollectionOptions = collections.CollectionOptions{
		DocumentFormat: collections.DocumentFormatBSON,
	}
	server.MaxFindScanDocuments = 10000
	server.Collections = collections.NewCollectionManager(db)

	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "createIndexes", Value: "items"},
		{Key: "indexes", Value: bson.A{
			bson.D{{Key: "key", Value: bson.D{{Key: "name", Value: int32(1)}}}, {Key: "name", Value: "name_1"}},
		}},
		{Key: "$db", Value: "app"},
	}))
	assertOK(t, serveCommand(t, server, 2, bson.D{
		{Key: "insert", Value: "items"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: int32(1)}, {Key: "name", Value: "abc"}},
			bson.D{{Key: "_id", Value: int32(2)}, {Key: "name", Value: "abz"}},
			bson.D{{Key: "_id", Value: int32(3)}, {Key: "name", Value: "a123z"}},
			bson.D{{Key: "_id", Value: int32(4)}, {Key: "name", Value: "bbb"}},
		}},
		{Key: "$db", Value: "app"},
	}))

	// 1. Single-predicate $or with non-pure anchored regex ("^a.*z") must NOT
	// drop the plan when single-pass matcher is disabled (must exclude "abc").
	resp := serveCommand(t, server, 3, bson.D{
		{Key: "find", Value: "items"},
		{Key: "filter", Value: bson.D{{Key: "$or", Value: bson.A{
			bson.D{{Key: "name", Value: bson.D{{Key: "$regex", Value: "^a.*z"}}}},
		}}}},
		{Key: "limit", Value: int32(2)},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, resp)
	batch, _ := bson.Raw(resp).Lookup("cursor", "firstBatch").Array().Values()
	if len(batch) != 2 {
		t.Fatalf("single-predicate $or regex got %d docs, want 2", len(batch))
	}
	for _, v := range batch {
		name := v.Document().Lookup("name").StringValue()
		if name != "abz" && name != "a123z" {
			t.Fatalf("single-predicate $or regex returned non-matching doc name=%q", name)
		}
	}

	// 2. Indexed pure-prefix regex find with explicit batchSize: 0 and no limit
	// must return an empty firstBatch and a non-zero cursor ID that yields all
	// 3 matching documents on getMore.
	resp = serveCommand(t, server, 4, bson.D{
		{Key: "find", Value: "items"},
		{Key: "filter", Value: bson.D{{Key: "name", Value: bson.D{{Key: "$regex", Value: "^a"}}}}},
		{Key: "batchSize", Value: int32(0)},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, resp)
	firstBatch, _ := bson.Raw(resp).Lookup("cursor", "firstBatch").Array().Values()
	cursorID, _ := bson.Raw(resp).Lookup("cursor", "id").Int64OK()
	if len(firstBatch) != 0 {
		t.Fatalf("explicit batchSize:0 returned %d docs in firstBatch, want 0", len(firstBatch))
	}
	if cursorID == 0 {
		t.Fatalf("explicit batchSize:0 returned cursor id=0, want non-zero")
	}
	getMoreResp := serveCommand(t, server, 5, bson.D{
		{Key: "getMore", Value: cursorID},
		{Key: "collection", Value: "items"},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, getMoreResp)
	nextBatch, _ := bson.Raw(getMoreResp).Lookup("cursor", "nextBatch").Array().Values()
	if len(nextBatch) != 3 {
		t.Fatalf("getMore after batchSize:0 returned %d docs, want 3", len(nextBatch))
	}
}
