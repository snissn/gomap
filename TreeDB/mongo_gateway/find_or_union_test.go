package mongogateway

import (
	"fmt"
	"sort"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func newOrUnionTestServer(t testing.TB, docCount int, createIndexes bool) *Server {
	t.Helper()
	db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	server := NewServer()
	server.DefaultCollectionOptions = collections.CollectionOptions{
		DocumentFormat: collections.DocumentFormatBSON,
	}
	server.MaxFindScanDocuments = max(docCount*2, 1000)
	server.Collections = collections.NewCollectionManager(db)

	const batchSize = 100
	statuses := []string{"active", "pending", "archived", "suspended"}
	reqID := int32(10)
	for base := 0; base < docCount; base += batchSize {
		end := min(base+batchSize, docCount)
		docs := make(bson.A, 0, end-base)
		for i := base; i < end; i++ {
			age := int32(20 + (i % 50))
			active := i%3 != 0
			status := statuses[i%len(statuses)]
			email := fmt.Sprintf("user%04d@example.com", i)
			if i%10 == 0 {
				email = fmt.Sprintf("vip%04d@example.com", i)
			}
			doc := bson.D{
				{Key: "_id", Value: fmt.Sprintf("u%04d", i)},
				{Key: "age", Value: age},
				{Key: "active", Value: active},
				{Key: "status", Value: status},
				{Key: "email", Value: email},
				{Key: "score", Value: int32(i % 100)},
			}
			if i%7 == 0 {
				doc = append(doc, bson.E{Key: "deletedAt", Value: int64(1700000000 + i)})
			}
			docs = append(docs, doc)
		}
		assertOK(t, serveCommand(t, server, reqID, bson.D{
			{Key: "insert", Value: "users"},
			{Key: "documents", Value: docs},
			{Key: "$db", Value: "app"},
		}))
		reqID++
	}

	if createIndexes {
		assertOK(t, serveCommand(t, server, reqID, bson.D{
			{Key: "createIndexes", Value: "users"},
			{Key: "indexes", Value: bson.A{
				bson.D{{Key: "key", Value: bson.D{{Key: "age", Value: int32(1)}}}, {Key: "name", Value: "age_1"}},
				bson.D{{Key: "key", Value: bson.D{{Key: "email", Value: int32(1)}}}, {Key: "name", Value: "email_1"}},
			}},
			{Key: "$db", Value: "app"},
		}))
	}
	return server
}

func extractBatchIDs(t *testing.T, batch []bson.Raw) []string {
	t.Helper()
	ids := make([]string, 0, len(batch))
	for _, doc := range batch {
		id, ok := doc.Lookup("_id").StringValueOK()
		if !ok {
			t.Fatalf("missing string _id in %s", doc)
		}
		ids = append(ids, id)
	}
	return ids
}

func explainStageAndStats(t *testing.T, server *Server, findCmd bson.D) (stage string, residual bool, examined, materialized, returned int64) {
	t.Helper()
	resp := serveCommand(t, server, 900, bson.D{
		{Key: "explain", Value: findCmd},
		{Key: "verbosity", Value: "executionStats"},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, resp)
	planner := bson.Raw(resp).Lookup("queryPlanner").Document()
	winning := planner.Lookup("winningPlan").Document()
	stage, ok := winning.Lookup("stage").StringValueOK()
	if !ok {
		t.Fatalf("missing winningPlan.stage in %s", resp)
	}
	residual, _ = winning.Lookup("residualFilter").BooleanOK()
	stats := bson.Raw(resp).Lookup("executionStats").Document()
	examined, _ = stats.Lookup("candidateDocumentsExamined").Int64OK()
	materialized, _ = stats.Lookup("candidateDocumentsMaterialized").Int64OK()
	returned, _ = stats.Lookup("nReturned").Int64OK()
	return stage, residual, examined, materialized, returned
}

func TestMongoFindOrIndexUnion_SameIndexAndTier2Negation(t *testing.T) {
	const totalDocs = 500
	indexed := newOrUnionTestServer(t, totalDocs, true)
	unindexed := newOrUnionTestServer(t, totalDocs, false)

	// Exact tier2_or_negation shape: 2-branch $or on age_1 + $nor + $nin + $not + $exists:false.
	tier2Filter := bson.D{
		{Key: "$or", Value: bson.A{
			bson.D{{Key: "age", Value: int32(25)}, {Key: "active", Value: true}},
			bson.D{{Key: "age", Value: int32(42)}, {Key: "active", Value: bson.D{{Key: "$ne", Value: false}}}},
		}},
		{Key: "$nor", Value: bson.A{
			bson.D{{Key: "status", Value: "suspended"}},
		}},
		{Key: "status", Value: bson.D{{Key: "$nin", Value: bson.A{"archived"}}}},
		{Key: "score", Value: bson.D{{Key: "$not", Value: bson.D{{Key: "$lt", Value: int32(10)}}}}},
		{Key: "deletedAt", Value: bson.D{{Key: "$exists", Value: false}}},
	}

	// 3-branch $or on the same index (age_1).
	threeBranchFilter := bson.D{
		{Key: "$or", Value: bson.A{
			bson.D{{Key: "age", Value: int32(21)}},
			bson.D{{Key: "age", Value: int32(31)}},
			bson.D{{Key: "age", Value: int32(41)}},
		}},
		{Key: "active", Value: true},
	}

	for _, tc := range []struct {
		name   string
		filter bson.D
	}{
		{name: "tier2_or_negation_2branch", filter: tier2Filter},
		{name: "same_index_3branch", filter: threeBranchFilter},
	} {
		t.Run(tc.name, func(t *testing.T) {
			findCmd := bson.D{
				{Key: "find", Value: "users"},
				{Key: "filter", Value: tc.filter},
				{Key: "$db", Value: "app"},
			}
			gotResp := serveCommand(t, indexed, 100, findCmd)
			assertOK(t, gotResp)
			gotIDs := extractBatchIDs(t, cursorFirstBatch(t, gotResp))
			sort.Strings(gotIDs)

			wantResp := serveCommand(t, unindexed, 100, findCmd)
			assertOK(t, wantResp)
			wantIDs := extractBatchIDs(t, cursorFirstBatch(t, wantResp))
			sort.Strings(wantIDs)

			if len(gotIDs) == 0 {
				t.Fatalf("expected non-empty result set for %s", tc.name)
			}
			assertStringSlicesEqual(t, gotIDs, wantIDs)

			stage, residual, examined, materialized, returned := explainStageAndStats(t, indexed, findCmd)
			if stage != "or_index_union" {
				t.Fatalf("stage=%q want or_index_union", stage)
			}
			if !residual {
				t.Fatalf("residualFilter=false want true")
			}
			if returned != int64(len(wantIDs)) {
				t.Fatalf("nReturned=%d want %d", returned, len(wantIDs))
			}
			if examined >= totalDocs/2 || materialized >= totalDocs/2 {
				t.Fatalf("examined=%d materialized=%d should be much smaller than totalDocs=%d", examined, materialized, totalDocs)
			}
		})
	}
}

func TestMongoFindOrIndexUnion_DifferentIndexesWithAnchoredRegex(t *testing.T) {
	const totalDocs = 300
	indexed := newOrUnionTestServer(t, totalDocs, true)
	unindexed := newOrUnionTestServer(t, totalDocs, false)

	filter := bson.D{
		{Key: "$or", Value: bson.A{
			bson.D{{Key: "age", Value: int32(23)}},
			bson.D{{Key: "email", Value: bson.D{{Key: "$regex", Value: "^vip00"}}}},
		}},
		{Key: "active", Value: true},
	}
	findCmd := bson.D{
		{Key: "find", Value: "users"},
		{Key: "filter", Value: filter},
		{Key: "$db", Value: "app"},
	}

	gotResp := serveCommand(t, indexed, 200, findCmd)
	assertOK(t, gotResp)
	gotIDs := extractBatchIDs(t, cursorFirstBatch(t, gotResp))
	sort.Strings(gotIDs)

	wantResp := serveCommand(t, unindexed, 200, findCmd)
	assertOK(t, wantResp)
	wantIDs := extractBatchIDs(t, cursorFirstBatch(t, wantResp))
	sort.Strings(wantIDs)

	if len(gotIDs) == 0 {
		t.Fatal("expected non-empty matches across different indexes")
	}
	assertStringSlicesEqual(t, gotIDs, wantIDs)

	stage, residual, examined, _, _ := explainStageAndStats(t, indexed, findCmd)
	if stage != "or_index_union" || !residual {
		t.Fatalf("stage=%q residual=%v want or_index_union/true", stage, residual)
	}
	if examined >= totalDocs/2 {
		t.Fatalf("examined=%d want << %d", examined, totalDocs)
	}
}

func TestMongoFindOrIndexUnion_PrimaryIDAndSecondaryIndex(t *testing.T) {
	const totalDocs = 200
	indexed := newOrUnionTestServer(t, totalDocs, true)
	unindexed := newOrUnionTestServer(t, totalDocs, false)

	filter := bson.D{
		{Key: "$or", Value: bson.A{
			bson.D{{Key: "_id", Value: "u0001"}},
			bson.D{{Key: "_id", Value: bson.D{{Key: "$in", Value: bson.A{"u0002", "u0003", "u9999"}}}}},
			bson.D{{Key: "age", Value: int32(25)}},
		}},
	}
	findCmd := bson.D{
		{Key: "find", Value: "users"},
		{Key: "filter", Value: filter},
		{Key: "$db", Value: "app"},
	}

	gotResp := serveCommand(t, indexed, 300, findCmd)
	assertOK(t, gotResp)
	gotIDs := extractBatchIDs(t, cursorFirstBatch(t, gotResp))
	sort.Strings(gotIDs)

	wantResp := serveCommand(t, unindexed, 300, findCmd)
	assertOK(t, wantResp)
	wantIDs := extractBatchIDs(t, cursorFirstBatch(t, wantResp))
	sort.Strings(wantIDs)

	assertStringSlicesEqual(t, gotIDs, wantIDs)

	stage, _, examined, _, _ := explainStageAndStats(t, indexed, findCmd)
	if stage != "or_index_union" {
		t.Fatalf("stage=%q want or_index_union", stage)
	}
	if examined >= totalDocs/2 {
		t.Fatalf("examined=%d want << %d", examined, totalDocs)
	}
}

func TestMongoFindOrIndexUnion_OverlappingBranchesDedupAndPagination(t *testing.T) {
	const totalDocs = 200
	indexed := newOrUnionTestServer(t, totalDocs, true)

	// Overlapping branches: age == 25 and age in [25, 26] and _id == u0005 (which has age 25).
	filter := bson.D{
		{Key: "$or", Value: bson.A{
			bson.D{{Key: "age", Value: int32(25)}},
			bson.D{{Key: "age", Value: bson.D{{Key: "$in", Value: bson.A{int32(25), int32(26)}}}}},
			bson.D{{Key: "_id", Value: "u0005"}},
		}},
	}
	allResp := serveCommand(t, indexed, 400, bson.D{
		{Key: "find", Value: "users"},
		{Key: "filter", Value: filter},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, allResp)
	allIDs := extractBatchIDs(t, cursorFirstBatch(t, allResp))

	seen := make(map[string]struct{}, len(allIDs))
	for _, id := range allIDs {
		if _, dup := seen[id]; dup {
			t.Fatalf("duplicate _id %q returned in overlapping $or", id)
		}
		seen[id] = struct{}{}
	}
	if len(allIDs) != 8 { // 200 / 50 = 4 docs for age=25, 4 docs for age=26
		t.Fatalf("got %d unique docs want 8 (%v)", len(allIDs), allIDs)
	}

	// Verify skip + limit on unsorted streaming union returns exact slice with no duplicates.
	pagedResp := serveCommand(t, indexed, 401, bson.D{
		{Key: "find", Value: "users"},
		{Key: "filter", Value: filter},
		{Key: "skip", Value: int32(2)},
		{Key: "limit", Value: int32(3)},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, pagedResp)
	pagedIDs := extractBatchIDs(t, cursorFirstBatch(t, pagedResp))
	assertStringSlicesEqual(t, pagedIDs, allIDs[2:5])
}

func TestMongoFindOrIndexUnion_EmptyBranches(t *testing.T) {
	const totalDocs = 200
	indexed := newOrUnionTestServer(t, totalDocs, true)

	// One contradictory branch + one valid branch.
	partialEmptyCmd := bson.D{
		{Key: "find", Value: "users"},
		{Key: "filter", Value: bson.D{
			{Key: "$or", Value: bson.A{
				bson.D{{Key: "age", Value: bson.D{{Key: "$gt", Value: int32(60)}, {Key: "$lt", Value: int32(20)}}}},
				bson.D{{Key: "age", Value: int32(25)}},
			}},
		}},
		{Key: "$db", Value: "app"},
	}
	resp := serveCommand(t, indexed, 500, partialEmptyCmd)
	assertOK(t, resp)
	ids := extractBatchIDs(t, cursorFirstBatch(t, resp))
	if len(ids) != 4 {
		t.Fatalf("partial empty $or got %d docs want 4", len(ids))
	}
	stage, _, examined, _, _ := explainStageAndStats(t, indexed, partialEmptyCmd)
	if stage != "or_index_union" || examined != 4 {
		t.Fatalf("stage=%q examined=%d want or_index_union/4", stage, examined)
	}

	// All branches provably empty -> 0 docs, 0 examined, or_index_union.
	allEmptyCmd := bson.D{
		{Key: "find", Value: "users"},
		{Key: "filter", Value: bson.D{
			{Key: "$or", Value: bson.A{
				bson.D{{Key: "age", Value: bson.D{{Key: "$gt", Value: int32(60)}, {Key: "$lt", Value: int32(20)}}}},
				bson.D{{Key: "email", Value: bson.D{{Key: "$in", Value: bson.A{}}}}},
			}},
		}},
		{Key: "$db", Value: "app"},
	}
	emptyResp := serveCommand(t, indexed, 501, allEmptyCmd)
	assertOK(t, emptyResp)
	if batch := cursorFirstBatch(t, emptyResp); len(batch) != 0 {
		t.Fatalf("all-empty $or got %d docs want 0", len(batch))
	}
	stage, _, examined, materialized, returned := explainStageAndStats(t, indexed, allEmptyCmd)
	if stage != "or_index_union" || examined != 0 || materialized != 0 || returned != 0 {
		t.Fatalf("all-empty explain stage=%q examined=%d materialized=%d returned=%d want or_index_union/0/0/0",
			stage, examined, materialized, returned)
	}
}

func TestMongoFindOrIndexUnion_UnindexedBranchFallsBackToBoundedScan(t *testing.T) {
	const totalDocs = 100
	indexed := newOrUnionTestServer(t, totalDocs, true)

	findCmd := bson.D{
		{Key: "find", Value: "users"},
		{Key: "filter", Value: bson.D{
			{Key: "$or", Value: bson.A{
				bson.D{{Key: "age", Value: int32(25)}},
				bson.D{{Key: "status", Value: "pending"}}, // status is not indexed
			}},
		}},
		{Key: "$db", Value: "app"},
	}
	stage, residual, examined, _, returned := explainStageAndStats(t, indexed, findCmd)
	if stage != "bounded_scan" || !residual {
		t.Fatalf("stage=%q residual=%v want bounded_scan/true", stage, residual)
	}
	if examined != totalDocs {
		t.Fatalf("examined=%d want %d", examined, totalDocs)
	}
	if returned == 0 {
		t.Fatal("expected matches on bounded_scan fallback")
	}
}

func TestMongoFindOrIndexUnion_SortSkipLimitParity(t *testing.T) {
	const totalDocs = 300
	indexed := newOrUnionTestServer(t, totalDocs, true)
	unindexed := newOrUnionTestServer(t, totalDocs, false)

	findCmd := bson.D{
		{Key: "find", Value: "users"},
		{Key: "filter", Value: bson.D{
			{Key: "$or", Value: bson.A{
				bson.D{{Key: "age", Value: int32(25)}, {Key: "active", Value: true}},
				bson.D{{Key: "age", Value: int32(30)}},
				bson.D{{Key: "email", Value: bson.D{{Key: "$regex", Value: "^vip01"}}}},
			}},
			{Key: "$nor", Value: bson.A{bson.D{{Key: "status", Value: "suspended"}}}},
		}},
		{Key: "sort", Value: bson.D{{Key: "score", Value: int32(-1)}, {Key: "_id", Value: int32(1)}}},
		{Key: "skip", Value: int32(3)},
		{Key: "limit", Value: int32(7)},
		{Key: "$db", Value: "app"},
	}

	gotResp := serveCommand(t, indexed, 600, findCmd)
	assertOK(t, gotResp)
	gotIDs := extractBatchIDs(t, cursorFirstBatch(t, gotResp))

	wantResp := serveCommand(t, unindexed, 600, findCmd)
	assertOK(t, wantResp)
	wantIDs := extractBatchIDs(t, cursorFirstBatch(t, wantResp))

	if len(gotIDs) == 0 {
		t.Fatal("expected non-empty sorted result set")
	}
	assertStringSlicesEqual(t, gotIDs, wantIDs)

	stage, residual, examined, _, returned := explainStageAndStats(t, indexed, findCmd)
	if stage != "or_index_union" || !residual {
		t.Fatalf("sorted stage=%q residual=%v want or_index_union/true", stage, residual)
	}
	if returned != int64(len(wantIDs)) {
		t.Fatalf("nReturned=%d want %d", returned, len(wantIDs))
	}
	if examined >= totalDocs/2 {
		t.Fatalf("sorted examined=%d want << %d", examined, totalDocs)
	}
}

func TestMongoFindOrIndexUnion_ScanCapEnforcement(t *testing.T) {
	const totalDocs = 200
	indexed := newOrUnionTestServer(t, totalDocs, true)
	indexed.MaxFindScanDocuments = 5

	// 2 branches * 4 docs each = 8 unique candidates > cap of 5 -> must reject.
	overCapFilter := bson.D{
		{Key: "$or", Value: bson.A{
			bson.D{{Key: "age", Value: int32(25)}},
			bson.D{{Key: "age", Value: int32(26)}},
		}},
	}

	// Unsorted over cap -> BadValue + scan_cap_exceeded in explain.
	assertCommandError(t, serveCommand(t, indexed, 700, bson.D{
		{Key: "find", Value: "users"},
		{Key: "filter", Value: overCapFilter},
		{Key: "$db", Value: "app"},
	}), "BadValue")

	explainOver := serveCommand(t, indexed, 701, bson.D{
		{Key: "explain", Value: bson.D{
			{Key: "find", Value: "users"},
			{Key: "filter", Value: overCapFilter},
			{Key: "$db", Value: "app"},
		}},
		{Key: "verbosity", Value: "executionStats"},
		{Key: "$db", Value: "app"},
	})
	assertCommandError(t, explainOver, "BadValue")
	execStats := bson.Raw(explainOver).Lookup("executionStats").Document()
	if reason, _ := execStats.Lookup("rejectionReason").StringValueOK(); reason != "scan_cap_exceeded" {
		t.Fatalf("rejectionReason=%q want scan_cap_exceeded", reason)
	}

	// Sorted over cap -> BadValue.
	assertCommandError(t, serveCommand(t, indexed, 702, bson.D{
		{Key: "find", Value: "users"},
		{Key: "filter", Value: overCapFilter},
		{Key: "sort", Value: bson.D{{Key: "_id", Value: int32(1)}}},
		{Key: "$db", Value: "app"},
	}), "BadValue")

	// Unsorted WITH small limit (2) succeeds because early stop stays within cap of 5!
	underCapResp := serveCommand(t, indexed, 703, bson.D{
		{Key: "find", Value: "users"},
		{Key: "filter", Value: overCapFilter},
		{Key: "limit", Value: int32(2)},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, underCapResp)
	if batch := cursorFirstBatch(t, underCapResp); len(batch) != 2 {
		t.Fatalf("limit=2 under cap got %d docs want 2", len(batch))
	}
}

func assertStringSlicesEqual(t *testing.T, got, want []string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("len=%d want %d\ngot:  %v\nwant: %v", len(got), len(want), got, want)
	}
	for i := range got {
		if got[i] != want[i] {
			t.Fatalf("mismatch at index %d: got %q want %q\ngot:  %v\nwant: %v", i, got[i], want[i], got, want)
		}
	}
}

func TestMongoFindOrIndexUnion_SnapshotIsolationRangeBranch(t *testing.T) {
	const totalDocs = 100
	indexed := newOrUnionTestServer(t, totalDocs, true)

	colName, err := gatewayCollectionName("app", "users")
	if err != nil {
		t.Fatalf("collection name: %v", err)
	}
	col, err := indexed.openCollectionCached(colName)
	if err != nil {
		t.Fatalf("open collection: %v", err)
	}

	// Capture a snapshot read view before mutating documents.
	view, err := col.OpenCollectionReadView()
	if err != nil {
		t.Fatalf("open read view: %v", err)
	}
	defer func() { _ = view.Close() }()
	meta, err := view.Meta()
	if err != nil {
		t.Fatalf("view meta: %v", err)
	}

	// Move u0000 (email="vip0000@example.com", age=20) out of the ^vip00 range
	// and delete u0010 (email="vip0010@example.com") AFTER capturing the view.
	assertOK(t, serveCommand(t, indexed, 800, bson.D{
		{Key: "update", Value: "users"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "_id", Value: "u0000"}}},
			{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "email", Value: "moved@example.com"}}}}},
		}}},
		{Key: "$db", Value: "app"},
	}))
	assertOK(t, serveCommand(t, indexed, 801, bson.D{
		{Key: "delete", Value: "users"},
		{Key: "deletes", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "_id", Value: "u0010"}}},
			{Key: "limit", Value: int32(1)},
		}}},
		{Key: "$db", Value: "app"},
	}))

	filterDoc := mustDocument(t, bson.D{
		{Key: "$or", Value: bson.A{
			bson.D{{Key: "email", Value: bson.D{{Key: "$regex", Value: "^vip00"}}}},
			bson.D{{Key: "age", Value: int32(25)}},
		}},
	})
	plan, err := parseFindPlan(nil, filterDoc)
	if err != nil {
		t.Fatalf("parseFindPlan: %v", err)
	}

	res, err := indexed.executeFindWithView(col, meta, view, plan)
	if err != nil {
		t.Fatalf("executeFindWithView: %v", err)
	}
	gotIDs := make(map[string]struct{}, len(res.docs))
	for _, doc := range res.docs {
		id, _ := bson.Raw(doc).Lookup("_id").StringValueOK()
		gotIDs[id] = struct{}{}
	}
	// Both u0000 (updated out of range post-view) and u0010 (deleted post-view)
	// must still be observed through the captured view's range scan.
	for _, wantID := range []string{"u0000", "u0010"} {
		if _, ok := gotIDs[wantID]; !ok {
			t.Fatalf("snapshot-isolated range branch missed %q (got %d docs)", wantID, len(gotIDs))
		}
	}
}

func TestMongoFindOrIndexUnion_EarlyStopSmallLimitOnBroadBranch(t *testing.T) {
	db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = db.Close() }()

	server := NewServer()
	server.DefaultCollectionOptions = collections.CollectionOptions{
		DocumentFormat: collections.DocumentFormatBSON,
	}
	server.MaxFindScanDocuments = 1000
	server.Collections = collections.NewCollectionManager(db)

	// Insert 500 documents all sharing age=25 so both equality and range branches
	// match 500 documents.
	const totalDocs = 500
	reqID := int32(1)
	for base := 0; base < totalDocs; base += 100 {
		docs := make(bson.A, 0, 100)
		for i := base; i < base+100; i++ {
			docs = append(docs, bson.D{
				{Key: "_id", Value: fmt.Sprintf("b%04d", i)},
				{Key: "age", Value: int32(25)},
				{Key: "tag", Value: "common"},
			})
		}
		assertOK(t, serveCommand(t, server, reqID, bson.D{
			{Key: "insert", Value: "broad"},
			{Key: "documents", Value: docs},
			{Key: "$db", Value: "app"},
		}))
		reqID++
	}
	assertOK(t, serveCommand(t, server, reqID, bson.D{
		{Key: "createIndexes", Value: "broad"},
		{Key: "indexes", Value: bson.A{
			bson.D{{Key: "key", Value: bson.D{{Key: "age", Value: int32(1)}}}, {Key: "name", Value: "age_1"}},
		}},
		{Key: "$db", Value: "app"},
	}))

	for _, tc := range []struct {
		name   string
		filter bson.D
	}{
		{
			name: "equality_branch_limit_1",
			filter: bson.D{{Key: "$or", Value: bson.A{
				bson.D{{Key: "age", Value: int32(25)}},
				bson.D{{Key: "age", Value: int32(99)}},
			}}},
		},
		{
			name: "range_branch_limit_1",
			filter: bson.D{{Key: "$or", Value: bson.A{
				bson.D{{Key: "age", Value: bson.D{{Key: "$gte", Value: int32(20)}}}},
				bson.D{{Key: "age", Value: int32(99)}},
			}}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			findCmd := bson.D{
				{Key: "find", Value: "broad"},
				{Key: "filter", Value: tc.filter},
				{Key: "limit", Value: int32(1)},
				{Key: "$db", Value: "app"},
			}
			stage, _, examined, materialized, returned := explainStageAndStats(t, server, findCmd)
			if stage != "or_index_union" {
				t.Fatalf("stage=%q want or_index_union", stage)
			}
			if returned != 1 {
				t.Fatalf("nReturned=%d want 1", returned)
			}
			if examined > orUnionDefaultFetchBatchSize || materialized > orUnionDefaultFetchBatchSize {
				t.Fatalf("early stop failed: examined=%d materialized=%d want <= %d (total=%d)",
					examined, materialized, orUnionDefaultFetchBatchSize, totalDocs)
			}
		})
	}
}

func TestMongoFindOrIndexUnion_MultikeyDisjointAndSplitRangeBounds(t *testing.T) {
	db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = db.Close() }()

	server := NewServer()
	server.DefaultCollectionOptions = collections.CollectionOptions{
		DocumentFormat:          collections.DocumentFormatBSON,
		AllowArrayValuesInIndex: true,
	}
	server.Collections = collections.NewCollectionManager(db)

	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "items"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "array"}, {Key: "score", Value: bson.A{int32(2), int32(9)}}},
			bson.D{{Key: "_id", Value: "scalar_mid"}, {Key: "score", Value: int32(4)}},
			bson.D{{Key: "_id", Value: "scalar_high"}, {Key: "score", Value: int32(99)}},
		}},
		{Key: "$db", Value: "app"},
	}))
	assertOK(t, serveCommand(t, server, 2, bson.D{
		{Key: "createIndexes", Value: "items"},
		{Key: "indexes", Value: bson.A{
			bson.D{{Key: "key", Value: bson.D{{Key: "score", Value: int32(1)}}}, {Key: "name", Value: "score_1"}},
		}},
		{Key: "$db", Value: "app"},
	}))

	for _, tc := range []struct {
		name    string
		filter  bson.D
		wantIDs []string
	}{
		{
			name: "primary_plus_disjoint_multikey_range",
			filter: bson.D{{Key: "$or", Value: bson.A{
				bson.D{{Key: "_id", Value: "array"}, {Key: "score", Value: bson.D{{Key: "$gt", Value: int32(5)}, {Key: "$lt", Value: int32(3)}}}},
				bson.D{{Key: "_id", Value: "absent"}},
			}}},
			wantIDs: []string{"array"},
		},
		{
			name: "multikey_disjoint_range_plus_eq",
			filter: bson.D{{Key: "$or", Value: bson.A{
				bson.D{{Key: "score", Value: bson.D{{Key: "$gt", Value: int32(5)}, {Key: "$lt", Value: int32(3)}}}},
				bson.D{{Key: "score", Value: int32(99)}},
			}}},
			wantIDs: []string{"array", "scalar_high"},
		},
		{
			name: "multikey_split_range_plus_eq",
			filter: bson.D{{Key: "$or", Value: bson.A{
				bson.D{{Key: "score", Value: bson.D{{Key: "$gt", Value: int32(3)}, {Key: "$lt", Value: int32(5)}}}},
				bson.D{{Key: "score", Value: int32(99)}},
			}}},
			wantIDs: []string{"array", "scalar_high", "scalar_mid"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			findCmd := bson.D{
				{Key: "find", Value: "items"},
				{Key: "filter", Value: tc.filter},
				{Key: "$db", Value: "app"},
			}
			resp := serveCommand(t, server, 10, findCmd)
			assertOK(t, resp)
			gotIDs := extractBatchIDs(t, cursorFirstBatch(t, resp))
			sort.Strings(gotIDs)
			assertStringSlicesEqual(t, gotIDs, tc.wantIDs)

			stage, _, _, _, returned := explainStageAndStats(t, server, findCmd)
			if stage != "or_index_union" {
				t.Fatalf("stage=%q want or_index_union", stage)
			}
			if returned != int64(len(tc.wantIDs)) {
				t.Fatalf("nReturned=%d want %d", returned, len(tc.wantIDs))
			}
		})
	}
}

func TestMongoFindOrIndexUnion_NumericPrimaryIDFallback(t *testing.T) {
	db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = db.Close() }()

	server := NewServer()
	server.DefaultCollectionOptions = collections.CollectionOptions{
		DocumentFormat: collections.DocumentFormatBSON,
	}
	server.Collections = collections.NewCollectionManager(db)

	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "items"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: int32(7)}, {Key: "label", Value: "seven"}},
			bson.D{{Key: "_id", Value: "other"}, {Key: "label", Value: "other"}},
		}},
		{Key: "$db", Value: "app"},
	}))

	dec7, err := bson.ParseDecimal128("7.00")
	if err != nil {
		t.Fatalf("ParseDecimal128: %v", err)
	}

	for _, tc := range []struct {
		name   string
		filter bson.D
	}{
		{
			name: "int64_matches_int32_id",
			filter: bson.D{{Key: "$or", Value: bson.A{
				bson.D{{Key: "_id", Value: int64(7)}},
				bson.D{{Key: "_id", Value: "absent"}},
			}}},
		},
		{
			name: "double_matches_int32_id",
			filter: bson.D{{Key: "$or", Value: bson.A{
				bson.D{{Key: "_id", Value: float64(7)}},
				bson.D{{Key: "_id", Value: "absent"}},
			}}},
		},
		{
			name: "decimal128_matches_int32_id",
			filter: bson.D{{Key: "$or", Value: bson.A{
				bson.D{{Key: "_id", Value: dec7}},
				bson.D{{Key: "_id", Value: "absent"}},
			}}},
		},
		{
			name: "in_numeric_matches_int32_id",
			filter: bson.D{{Key: "$or", Value: bson.A{
				bson.D{{Key: "_id", Value: bson.D{{Key: "$in", Value: bson.A{int64(7), "missing"}}}}},
				bson.D{{Key: "_id", Value: "absent"}},
			}}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			findCmd := bson.D{
				{Key: "find", Value: "items"},
				{Key: "filter", Value: tc.filter},
				{Key: "$db", Value: "app"},
			}
			resp := serveCommand(t, server, 10, findCmd)
			assertOK(t, resp)
			batch := cursorFirstBatch(t, resp)
			if len(batch) != 1 {
				t.Fatalf("got %d docs want 1", len(batch))
			}
			if got, ok := batch[0].Lookup("_id").Int32OK(); !ok || got != 7 {
				t.Fatalf("got _id=%v ok=%v want int32(7)", got, ok)
			}
			stage, _, _, _, returned := explainStageAndStats(t, server, findCmd)
			if stage != "bounded_scan" || returned != 1 {
				t.Fatalf("stage=%q returned=%d want bounded_scan/1", stage, returned)
			}
		})
	}
}

func TestMongoFindOrIndexUnion_WholeArrayEqAndDocumentPrimaryIDFallback(t *testing.T) {
	db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = db.Close() }()

	server := NewServer()
	server.DefaultCollectionOptions = collections.CollectionOptions{
		DocumentFormat:          collections.DocumentFormatBSON,
		AllowArrayValuesInIndex: true,
	}
	server.Collections = collections.NewCollectionManager(db)

	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "items"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "array"}, {Key: "score", Value: bson.A{int32(2), int32(9)}}},
			bson.D{{Key: "_id", Value: "scalar"}, {Key: "score", Value: int32(99)}},
			bson.D{{Key: "_id", Value: bson.D{{Key: "n", Value: int32(7)}}}, {Key: "score", Value: int32(5)}},
		}},
		{Key: "$db", Value: "app"},
	}))
	assertOK(t, serveCommand(t, server, 2, bson.D{
		{Key: "createIndexes", Value: "items"},
		{Key: "indexes", Value: bson.A{
			bson.D{{Key: "key", Value: bson.D{{Key: "score", Value: int32(1)}}}, {Key: "name", Value: "score_1"}},
		}},
		{Key: "$db", Value: "app"},
	}))

	// 1. Whole-array equality on an array-capable index falls back cleanly to bounded_scan.
	for _, tc := range []struct {
		name    string
		filter  bson.D
		wantIDs []string
	}{
		{
			name: "whole_array_eq",
			filter: bson.D{{Key: "$or", Value: bson.A{
				bson.D{{Key: "score", Value: bson.A{int32(2), int32(9)}}},
				bson.D{{Key: "_id", Value: "absent"}},
			}}},
			wantIDs: []string{"array"},
		},
		{
			name: "whole_array_in",
			filter: bson.D{{Key: "$or", Value: bson.A{
				bson.D{{Key: "score", Value: bson.D{{Key: "$in", Value: bson.A{bson.A{int32(2), int32(9)}, int32(99)}}}}},
				bson.D{{Key: "_id", Value: "absent"}},
			}}},
			wantIDs: []string{"array", "scalar"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			findCmd := bson.D{
				{Key: "find", Value: "items"},
				{Key: "filter", Value: tc.filter},
				{Key: "$db", Value: "app"},
			}
			resp := serveCommand(t, server, 10, findCmd)
			assertOK(t, resp)
			gotIDs := extractBatchIDs(t, cursorFirstBatch(t, resp))
			sort.Strings(gotIDs)
			assertStringSlicesEqual(t, gotIDs, tc.wantIDs)

			stage, _, _, _, returned := explainStageAndStats(t, server, findCmd)
			if stage != "bounded_scan" || returned != int64(len(tc.wantIDs)) {
				t.Fatalf("stage=%q returned=%d want bounded_scan/%d", stage, returned, len(tc.wantIDs))
			}
		})
	}

	// 2. Embedded-document primary _id with nested numeric type mismatch falls back cleanly.
	t.Run("document_primary_id_nested_numeric", func(t *testing.T) {
		findCmd := bson.D{
			{Key: "find", Value: "items"},
			{Key: "filter", Value: bson.D{{Key: "$or", Value: bson.A{
				bson.D{{Key: "_id", Value: bson.D{{Key: "n", Value: int64(7)}}}},
				bson.D{{Key: "_id", Value: "absent"}},
			}}}},
			{Key: "$db", Value: "app"},
		}
		resp := serveCommand(t, server, 20, findCmd)
		assertOK(t, resp)
		batch := cursorFirstBatch(t, resp)
		if len(batch) != 1 {
			t.Fatalf("got %d docs want 1", len(batch))
		}
		idDoc, ok := batch[0].Lookup("_id").DocumentOK()
		if !ok {
			t.Fatalf("expected document _id in %s", batch[0])
		}
		if n, ok := idDoc.Lookup("n").Int32OK(); !ok || n != 7 {
			t.Fatalf("got _id.n=%v ok=%v want int32(7)", n, ok)
		}
		stage, _, _, _, returned := explainStageAndStats(t, server, findCmd)
		if stage != "bounded_scan" || returned != 1 {
			t.Fatalf("stage=%q returned=%d want bounded_scan/1", stage, returned)
		}
	})
}

func TestMongoFindOrIndexUnion_NINOnArrayPathAndResidual(t *testing.T) {
	newServer := func(createIndex bool) *Server {
		t.Helper()
		db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
		if err != nil {
			t.Fatalf("open db: %v", err)
		}
		t.Cleanup(func() { _ = db.Close() })
		srv := NewServer()
		srv.DefaultCollectionOptions = collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatBSON,
		}
		srv.MaxFindScanDocuments = 1000
		srv.Collections = collections.NewCollectionManager(db)

		docs := make(bson.A, 0, 120)
		for i := 0; i < 120; i++ {
			var tags bson.A
			switch i % 4 {
			case 0:
				tags = bson.A{"go", "fast"}
			case 1:
				tags = bson.A{"go", "blocked"}
			case 2:
				tags = bson.A{"rust", nil}
			default:
				tags = bson.A{}
			}
			doc := bson.D{
				{Key: "_id", Value: fmt.Sprintf("u%03d", i)},
				{Key: "age", Value: int32(20 + (i % 10))},
				{Key: "score", Value: int32(i)},
			}
			if i%5 != 0 {
				doc = append(doc, bson.E{Key: "tags", Value: tags})
			}
			docs = append(docs, doc)
		}
		assertOK(t, serveCommand(t, srv, 1, bson.D{
			{Key: "insert", Value: "users"},
			{Key: "documents", Value: docs},
			{Key: "$db", Value: "app"},
		}))
		if createIndex {
			assertOK(t, serveCommand(t, srv, 2, bson.D{
				{Key: "createIndexes", Value: "users"},
				{Key: "indexes", Value: bson.A{
					bson.D{{Key: "key", Value: bson.D{{Key: "age", Value: int32(1)}}}, {Key: "name", Value: "age_1"}},
				}},
				{Key: "$db", Value: "app"},
			}))
		}
		return srv
	}

	indexed := newServer(true)
	unindexed := newServer(false)

	for _, tc := range []struct {
		name   string
		filter bson.D
		sort   bson.D
		skip   int32
		limit  int32
	}{
		{
			name: "unsorted_nin_array_with_pagination",
			filter: bson.D{
				{Key: "$or", Value: bson.A{
					bson.D{{Key: "age", Value: int32(21)}},
					bson.D{{Key: "age", Value: int32(23)}},
				}},
				{Key: "tags", Value: bson.D{{Key: "$nin", Value: bson.A{"blocked"}}}},
			},
			skip:  2,
			limit: 10,
		},
		{
			name: "sorted_nin_null_excludes_missing_and_null_elem",
			filter: bson.D{
				{Key: "$or", Value: bson.A{
					bson.D{{Key: "age", Value: int32(22)}},
					bson.D{{Key: "age", Value: int32(24)}},
				}},
				{Key: "tags", Value: bson.D{{Key: "$nin", Value: bson.A{nil}}}},
			},
			sort: bson.D{{Key: "score", Value: int32(-1)}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			findCmd := bson.D{
				{Key: "find", Value: "users"},
				{Key: "filter", Value: tc.filter},
				{Key: "$db", Value: "app"},
			}
			if len(tc.sort) > 0 {
				findCmd = append(findCmd, bson.E{Key: "sort", Value: tc.sort})
			}
			if tc.skip > 0 {
				findCmd = append(findCmd, bson.E{Key: "skip", Value: tc.skip})
			}
			if tc.limit > 0 {
				findCmd = append(findCmd, bson.E{Key: "limit", Value: tc.limit})
			}

			gotResp := serveCommand(t, indexed, 10, findCmd)
			assertOK(t, gotResp)
			gotIDs := extractBatchIDs(t, cursorFirstBatch(t, gotResp))

			wantResp := serveCommand(t, unindexed, 10, findCmd)
			assertOK(t, wantResp)
			wantIDs := extractBatchIDs(t, cursorFirstBatch(t, wantResp))

			if len(tc.sort) == 0 && tc.skip == 0 && tc.limit == 0 {
				sort.Strings(gotIDs)
				sort.Strings(wantIDs)
			}
			if tc.limit > 0 {
				if len(gotIDs) != len(wantIDs) || len(gotIDs) == 0 {
					t.Fatalf("got %d docs want %d", len(gotIDs), len(wantIDs))
				}
			} else {
				if len(gotIDs) == 0 {
					t.Fatalf("expected non-empty result set")
				}
				assertStringSlicesEqual(t, gotIDs, wantIDs)
			}

			stage, _, _, _, returned := explainStageAndStats(t, indexed, findCmd)
			if stage != "or_index_union" {
				t.Fatalf("stage=%q want or_index_union", stage)
			}
			if returned != int64(len(gotIDs)) {
				t.Fatalf("returned=%d want %d", returned, len(gotIDs))
			}
		})
	}
}
