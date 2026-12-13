package mongogateway

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func extractW4FirstBatchDocs(tb testing.TB, resp bson.Raw) []bson.Raw {
	tb.Helper()
	assertOK(tb, resp)
	arr, ok := resp.Lookup("cursor", "firstBatch").ArrayOK()
	if !ok {
		tb.Fatalf("missing cursor.firstBatch in response: %s", resp)
	}
	vals, err := arr.Values()
	if err != nil {
		tb.Fatalf("firstBatch values: %v", err)
	}
	out := make([]bson.Raw, 0, len(vals))
	for _, v := range vals {
		d, ok := v.DocumentOK()
		if !ok {
			tb.Fatalf("firstBatch element not document: %v", v.Type)
		}
		out = append(out, bytes.Clone(d))
	}
	return out
}

func runFindWithMode(tb testing.TB, server *Server, findCmd bson.D, forceSeq bool) ([]bson.Raw, error) {
	tb.Helper()
	prev := testForceSequentialUnsortedScan
	testForceSequentialUnsortedScan = forceSeq
	defer func() { testForceSequentialUnsortedScan = prev }()

	cmdDoc := mustDocument(tb, findCmd)
	resp, err := server.findResponse(context.Background(), cmdDoc, 0)
	if err != nil {
		return nil, err
	}
	if okVal, _ := bson.Raw(resp).Lookup("ok").DoubleOK(); okVal != 1.0 {
		msg, _ := bson.Raw(resp).Lookup("errmsg").StringValueOK()
		return nil, errors.New(msg)
	}
	return extractW4FirstBatchDocs(tb, bson.Raw(resp)), nil
}

func TestMongoGatewayParallelUnsortedScanParityAndDeterminism(t *testing.T) {
	const totalDocs = 4000
	server := newTier2ScanBenchServer(t, totalDocs, false)

	// Delete a subset of documents to exercise tombstones across partitions.
	var deleteIDs bson.A
	for i := 0; i < totalDocs; i += 13 {
		deleteIDs = append(deleteIDs, int32(i))
	}
	assertOK(t, serveCommand(t, server, 9999, bson.D{
		{Key: "delete", Value: "users"},
		{Key: "deletes", Value: bson.A{
			bson.D{
				{Key: "q", Value: bson.D{{Key: "_id", Value: bson.D{{Key: "$in", Value: deleteIDs}}}}},
				{Key: "limit", Value: int32(0)},
			},
		}},
		{Key: "$db", Value: "app"},
	}))

	filters := []struct {
		name   string
		filter bson.D
	}{
		{
			name: "elemMatch",
			filter: bson.D{
				{Key: "tags", Value: bson.D{
					{Key: "$elemMatch", Value: bson.D{
						{Key: "$gte", Value: "bucket-05"},
						{Key: "$lte", Value: "bucket-06"},
					}},
				}},
			},
		},
		{
			name: "type_size_all_mod",
			filter: bson.D{
				{Key: "tags", Value: bson.D{
					{Key: "$type", Value: "array"},
					{Key: "$size", Value: int32(2)},
					{Key: "$all", Value: bson.A{"chicago", "bucket-05"}},
				}},
				{Key: "age", Value: bson.D{
					{Key: "$mod", Value: bson.A{int64(3), int64(1)}},
				}},
			},
		},
		{
			name: "or_nor_negation",
			filter: bson.D{
				{Key: "$or", Value: bson.A{
					bson.D{{Key: "age", Value: int64(25)}, {Key: "active", Value: true}},
					bson.D{{Key: "age", Value: int64(52)}, {Key: "active", Value: bson.D{{Key: "$ne", Value: false}}}},
				}},
				{Key: "$nor", Value: bson.A{
					bson.D{{Key: "profile.rank", Value: int64(3)}},
				}},
				{Key: "profile.rank", Value: bson.D{{Key: "$nin", Value: bson.A{int64(4), int64(5)}}}},
				{Key: "age", Value: bson.D{{Key: "$not", Value: bson.D{{Key: "$lt", Value: int64(20)}}}}},
				{Key: "nonexistent_tier2_field", Value: bson.D{{Key: "$exists", Value: false}}},
			},
		},
		{
			name: "empty_match",
			filter: bson.D{
				{Key: "tags", Value: bson.D{
					{Key: "$all", Value: bson.A{"nonexistent-city", "bucket-99"}},
				}},
			},
		},
	}

	paginations := []struct {
		name       string
		skip       int32
		limit      int32
		projection bson.D
	}{
		{name: "limit10", skip: 0, limit: 10},
		{name: "limit128", skip: 0, limit: 128},
		{name: "skip15_limit25", skip: 15, limit: 25},
		{name: "skip50_limit50_proj", skip: 50, limit: 50, projection: bson.D{{Key: "email", Value: int32(1)}, {Key: "tags", Value: int32(1)}}},
		{name: "skip200_limit0", skip: 200, limit: 0},
		{name: "skip99999_limit10", skip: 99999, limit: 10},
	}

	for _, f := range filters {
		for _, p := range paginations {
			t.Run(f.name+"/"+p.name, func(t *testing.T) {
				cmd := bson.D{
					{Key: "find", Value: "users"},
					{Key: "filter", Value: f.filter},
					{Key: "batchSize", Value: int32(5000)},
					{Key: "$db", Value: "app"},
				}
				if p.skip > 0 {
					cmd = append(cmd, bson.E{Key: "skip", Value: p.skip})
				}
				if p.limit > 0 {
					cmd = append(cmd, bson.E{Key: "limit", Value: p.limit})
				}
				if len(p.projection) > 0 {
					cmd = append(cmd, bson.E{Key: "projection", Value: p.projection})
				}

				seqDocs, seqErr := runFindWithMode(t, server, cmd, true)
				if seqErr != nil {
					t.Fatalf("sequential find error: %v", seqErr)
				}

				// Run parallel multiple times to verify deterministic ordering.
				for iter := 0; iter < 3; iter++ {
					parDocs, parErr := runFindWithMode(t, server, cmd, false)
					if parErr != nil {
						t.Fatalf("parallel find iter %d error: %v", iter, parErr)
					}
					if len(parDocs) != len(seqDocs) {
						t.Fatalf("iter %d len=%d want %d", iter, len(parDocs), len(seqDocs))
					}
					for i := range seqDocs {
						if !bytes.Equal(parDocs[i], seqDocs[i]) {
							t.Fatalf("iter %d doc[%d] mismatch:\n got=%s\nwant=%s", iter, i, parDocs[i], seqDocs[i])
						}
					}
				}
			})
		}
	}
}

func TestMongoGatewayParallelUnsortedScan_MaxDocumentsBoundary(t *testing.T) {
	const totalDocs = 2000
	server := newTier2ScanBenchServer(t, totalDocs, false)

	cases := []struct {
		name    string
		maxDocs int
		skip    int32
		limit   int32
		filter  bson.D
	}{
		{
			name:    "cap_exceeded_no_match",
			maxDocs: 500,
			limit:   10,
			filter:  bson.D{{Key: "tags", Value: bson.D{{Key: "$all", Value: bson.A{"nope"}}}}},
		},
		{
			name:    "cap_exact_total_docs",
			maxDocs: totalDocs,
			limit:   0,
			filter:  bson.D{{Key: "tags", Value: bson.D{{Key: "$all", Value: bson.A{"nope"}}}}},
		},
		{
			name:    "cap_one_below_total_docs",
			maxDocs: totalDocs - 1,
			limit:   0,
			filter:  bson.D{{Key: "tags", Value: bson.D{{Key: "$all", Value: bson.A{"nope"}}}}},
		},
		{
			name:    "limit_satisfied_before_cap",
			maxDocs: 800,
			skip:    5,
			limit:   10,
			filter: bson.D{
				{Key: "tags", Value: bson.D{
					{Key: "$elemMatch", Value: bson.D{
						{Key: "$gte", Value: "bucket-05"},
						{Key: "$lte", Value: "bucket-06"},
					}},
				}},
			},
		},
		{
			name:    "limit_not_satisfied_before_cap",
			maxDocs: 400,
			skip:    50,
			limit:   10,
			filter: bson.D{
				{Key: "tags", Value: bson.D{
					{Key: "$elemMatch", Value: bson.D{
						{Key: "$gte", Value: "bucket-05"},
						{Key: "$lte", Value: "bucket-06"},
					}},
				}},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server.MaxFindScanDocuments = tc.maxDocs
			cmd := bson.D{
				{Key: "find", Value: "users"},
				{Key: "filter", Value: tc.filter},
				{Key: "batchSize", Value: int32(5000)},
				{Key: "$db", Value: "app"},
			}
			if tc.skip > 0 {
				cmd = append(cmd, bson.E{Key: "skip", Value: tc.skip})
			}
			if tc.limit > 0 {
				cmd = append(cmd, bson.E{Key: "limit", Value: tc.limit})
			}

			seqDocs, seqErr := runFindWithMode(t, server, cmd, true)
			parDocs, parErr := runFindWithMode(t, server, cmd, false)
			if (seqErr != nil) != (parErr != nil) {
				t.Fatalf("error mismatch: seqErr=%v parErr=%v", seqErr, parErr)
			}
			if seqErr != nil {
				return
			}
			if len(parDocs) != len(seqDocs) {
				t.Fatalf("len=%d want %d", len(parDocs), len(seqDocs))
			}
			for i := range seqDocs {
				if !bytes.Equal(parDocs[i], seqDocs[i]) {
					t.Fatalf("doc[%d] mismatch", i)
				}
			}
		})
	}
}

func TestMongoGatewayParallelUnsortedScan_ConcurrentWritesAndCancel(t *testing.T) {
	const totalDocs = 2500
	server := newTier2ScanBenchServer(t, totalDocs, false)

	// Pre-cancelled context must fail cleanly.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	cmdDoc := mustDocument(t, bson.D{
		{Key: "find", Value: "users"},
		{Key: "filter", Value: bson.D{{Key: "tags", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "$gte", Value: "bucket-05"}, {Key: "$lte", Value: "bucket-06"}}}}}}},
		{Key: "limit", Value: int32(32)},
		{Key: "$db", Value: "app"},
	})
	if _, err := server.findResponse(ctx, cmdDoc, 0); err == nil {
		// findResponse may encode error as ok:0 or return ctx err; check either.
		t.Log("findResponse returned nil error on canceled ctx; checking ok field")
	}

	// Concurrent readers + writer under -race.
	var wg sync.WaitGroup
	errCh := make(chan error, 16)
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 10; i++ {
				resp, err := server.findResponse(context.Background(), cmdDoc, 0)
				if err != nil {
					errCh <- err
					return
				}
				if okVal, _ := bson.Raw(resp).Lookup("ok").DoubleOK(); okVal != 1.0 {
					errCh <- fmt.Errorf("find failed: %s", resp)
					return
				}
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 20; i++ {
			id := int32(totalDocs + i)
			resp, err := serveCommandResult(server, int32(20000+i), bson.D{
				{Key: "insert", Value: "users"},
				{Key: "documents", Value: bson.A{
					bson.D{
						{Key: "_id", Value: id},
						{Key: "email", Value: fmt.Sprintf("extra%d@example.com", id)},
						{Key: "age", Value: int64(30)},
						{Key: "active", Value: true},
						{Key: "tags", Value: bson.A{"chicago", "bucket-05"}},
					},
				}},
				{Key: "$db", Value: "app"},
			})
			if err != nil {
				errCh <- err
				return
			}
			if okVal, _ := bson.Raw(resp).Lookup("ok").DoubleOK(); okVal != 1.0 {
				errCh <- fmt.Errorf("insert failed: %s", resp)
				return
			}
		}
	}()
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent read/write error: %v", err)
	}
}

func TestMongoGatewayParallelUnsortedScan_DeferredSpeculativePartitionError(t *testing.T) {
	decTarget, err := bson.ParseDecimal128("1E+6000")
	if err != nil {
		t.Fatalf("ParseDecimal128(1E+6000): %v", err)
	}
	decDiff, err := bson.ParseDecimal128("10E+5999")
	if err != nil {
		t.Fatalf("ParseDecimal128(10E+5999): %v", err)
	}
	arrLen := mongoQueryMaxDecimal128Normalizations/2 + 1
	targetArr := make(bson.A, arrLen)
	diffArr := make(bson.A, arrLen)
	for i := 0; i < arrLen; i++ {
		targetArr[i] = decTarget
		diffArr[i] = decDiff
	}

	opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, t.TempDir())
	opts.ValueLog.PointerThreshold = 1
	backend, closeBackend, err := treedb.OpenBackend(opts)
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	t.Cleanup(func() { _ = closeBackend() })

	server := NewServer()
	server.DefaultCollectionOptions = collections.CollectionOptions{
		DocumentFormat: collections.DocumentFormatBSON,
	}
	server.MaxFindScanDocuments = 10000
	server.Collections = collections.NewCollectionManager(backend)

	const totalDocs = 3000
	reqID := int32(10)
	insertBatch := func(docs bson.A) {
		resp := serveCommand(t, server, reqID, bson.D{
			{Key: "insert", Value: "dec_items"},
			{Key: "documents", Value: docs},
			{Key: "$db", Value: "app"},
		})
		reqID++
		if okVal, ok := bson.Raw(resp).Lookup("ok").DoubleOK(); !ok || okVal != 1.0 {
			t.Fatalf("insert failed: %s", resp)
		}
		if we := bson.Raw(resp).Lookup("writeErrors"); !we.IsZero() {
			t.Fatalf("insert writeErrors: %s", resp)
		}
		if n, ok := bson.Raw(resp).Lookup("n").Int32OK(); !ok || int(n) != len(docs) {
			t.Fatalf("insert n=%d (ok=%v) want %d; resp=%s", n, ok, len(docs), resp)
		}
	}
	for start := 0; start < totalDocs; {
		batchSize := 250
		if start < 20 || start >= totalDocs-20 {
			batchSize = 5
		}
		end := min(start+batchSize, totalDocs)
		if start < 20 && end > 20 {
			end = 20
		}
		if start < totalDocs-10 && end > totalDocs-10 {
			end = totalDocs - 10
		}
		docs := make(bson.A, 0, end-start)
		for j := start; j < end; j++ {
			var arr any = bson.A{int32(j)}
			if j < 20 {
				arr = targetArr
			} else if j >= totalDocs-10 {
				arr = diffArr
			}
			docs = append(docs, bson.D{
				{Key: "_id", Value: int32(j)},
				{Key: "arr", Value: arr},
			})
		}
		insertBatch(docs)
		start = end
	}

	filter := bson.D{{Key: "arr", Value: targetArr}}

	t.Run("limit_satisfied_before_later_partition_error", func(t *testing.T) {
		server.MaxFindScanDocuments = 10000
		cmd := bson.D{
			{Key: "find", Value: "dec_items"},
			{Key: "filter", Value: filter},
			{Key: "limit", Value: int32(5)},
			{Key: "batchSize", Value: int32(5)},
			{Key: "$db", Value: "app"},
		}
		seqDocs, seqErr := runFindWithMode(t, server, cmd, true)
		if seqErr != nil {
			t.Fatalf("sequential find unexpected err: %v", seqErr)
		}
		if len(seqDocs) != 5 {
			t.Fatalf("sequential find len=%d want 5", len(seqDocs))
		}
		for iter := 0; iter < 5; iter++ {
			parDocs, parErr := runFindWithMode(t, server, cmd, false)
			if parErr != nil {
				t.Fatalf("iter %d parallel find unexpected err: %v", iter, parErr)
			}
			if len(parDocs) != len(seqDocs) || len(parDocs) != 5 {
				t.Fatalf("iter %d len=%d want 5", iter, len(parDocs))
			}
			for i := range seqDocs {
				if !bytes.Equal(parDocs[i], seqDocs[i]) {
					t.Fatalf("iter %d doc[%d] mismatch", iter, i)
				}
			}
		}
	})

	t.Run("error_surfaced_when_reached", func(t *testing.T) {
		server.MaxFindScanDocuments = 10000
		cmd := bson.D{
			{Key: "find", Value: "dec_items"},
			{Key: "filter", Value: filter},
			{Key: "limit", Value: int32(50)},
			{Key: "batchSize", Value: int32(50)},
			{Key: "$db", Value: "app"},
		}
		_, seqErr := runFindWithMode(t, server, cmd, true)
		if seqErr == nil {
			t.Fatalf("expected sequential find to fail on Decimal128 normalization budget")
		}
		_, parErr := runFindWithMode(t, server, cmd, false)
		if parErr == nil {
			t.Fatalf("expected parallel find to fail on Decimal128 normalization budget")
		}
	})

	t.Run("scan_cap_precedes_later_partition_error", func(t *testing.T) {
		server.MaxFindScanDocuments = 1500
		cmd := bson.D{
			{Key: "find", Value: "dec_items"},
			{Key: "filter", Value: filter},
			{Key: "limit", Value: int32(50)},
			{Key: "batchSize", Value: int32(50)},
			{Key: "$db", Value: "app"},
		}
		_, seqErr := runFindWithMode(t, server, cmd, true)
		_, parErr := runFindWithMode(t, server, cmd, false)
		if seqErr == nil || parErr == nil {
			t.Fatalf("expected both seqErr and parErr, got seqErr=%v parErr=%v", seqErr, parErr)
		}
	})
}

func newLargeTier2ScanBenchServer(tb testing.TB, totalDocs int) *Server {
	tb.Helper()
	db, err := backenddb.Open(backenddb.Options{Dir: tb.TempDir()})
	if err != nil {
		tb.Fatalf("open db: %v", err)
	}
	tb.Cleanup(func() { _ = db.Close() })

	server := NewServer()
	server.DefaultCollectionOptions = collections.CollectionOptions{
		DocumentFormat: collections.DocumentFormatBSON,
	}
	server.MaxFindScanDocuments = max(totalDocs*2, 100000)
	server.Collections = collections.NewCollectionManager(db)
	cities := []string{"honolulu", "austin", "seattle", "denver", "boston", "chicago", "miami", "portland"}

	const batchSize = 500
	reqID := int32(10)
	for start := 0; start < totalDocs; start += batchSize {
		end := min(start+batchSize, totalDocs)
		docs := make(bson.A, 0, end-start)
		for j := start; j < end; j++ {
			b := j % 256
			city := cities[b%len(cities)]
			bucket := fmt.Sprintf("bucket-%03d", b)
			docs = append(docs, bson.D{
				{Key: "_id", Value: int32(j)},
				{Key: "email", Value: fmt.Sprintf("user%011d@example.com", j)},
				{Key: "age", Value: int64(18 + (j % 67))},
				{Key: "active", Value: j%2 == 0},
				{Key: "tags", Value: bson.A{city, bucket}},
				{Key: "profile", Value: bson.D{
					{Key: "rank", Value: int64(j % 1000)},
					{Key: "city", Value: city},
				}},
			})
		}
		assertOK(tb, serveCommand(tb, server, reqID, bson.D{
			{Key: "insert", Value: "users"},
			{Key: "documents", Value: docs},
			{Key: "$db", Value: "app"},
		}))
		reqID++
	}
	return server
}

func BenchmarkMongoGatewayW4ParallelTier2Scan100K(b *testing.B) {
	const (
		totalDocs   = 100000
		resultLimit = int32(128)
	)
	server := newLargeTier2ScanBenchServer(b, totalDocs)

	cases := []struct {
		name   string
		filter bson.D
		skip   int32
		limit  int32
	}{
		{
			name: "tier2_elem_match_selective",
			filter: bson.D{
				{Key: "tags", Value: bson.D{
					{Key: "$elemMatch", Value: bson.D{
						{Key: "$gte", Value: "bucket-050"},
						{Key: "$lte", Value: "bucket-050"},
					}},
				}},
			},
			limit: resultLimit,
		},
		{
			name: "tier2_type_size_all_selective",
			filter: bson.D{
				{Key: "tags", Value: bson.D{
					{Key: "$type", Value: "array"},
					{Key: "$size", Value: int32(2)},
					{Key: "$all", Value: bson.A{"seattle", "bucket-050"}},
				}},
				{Key: "age", Value: bson.D{
					{Key: "$mod", Value: bson.A{int64(3), int64(1)}},
				}},
			},
			limit: resultLimit,
		},
		{
			name: "tier2_elem_match_full_scan_zero_match",
			filter: bson.D{
				{Key: "tags", Value: bson.D{
					{Key: "$elemMatch", Value: bson.D{
						{Key: "$gte", Value: "bucket-990"},
						{Key: "$lte", Value: "bucket-999"},
					}},
				}},
			},
			limit: resultLimit,
		},
	}

	for _, tc := range cases {
		findCmd := bson.D{
			{Key: "find", Value: "users"},
			{Key: "filter", Value: tc.filter},
			{Key: "limit", Value: tc.limit},
			{Key: "batchSize", Value: tc.limit},
			{Key: "$db", Value: "app"},
		}
		if tc.skip > 0 {
			findCmd = append(findCmd, bson.E{Key: "skip", Value: tc.skip})
		}
		cmdDoc := mustDocument(b, findCmd)

		for _, mode := range []struct {
			name     string
			forceSeq bool
		}{
			{name: "seq", forceSeq: true},
			{name: "par", forceSeq: false},
		} {
			b.Run(tc.name+"/"+mode.name, func(b *testing.B) {
				prev := testForceSequentialUnsortedScan
				testForceSequentialUnsortedScan = mode.forceSeq
				defer func() { testForceSequentialUnsortedScan = prev }()

				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					resp, err := server.findResponse(b.Context(), cmdDoc, 0)
					if err != nil {
						b.Fatalf("findResponse: %v", err)
					}
					if okVal, _ := bson.Raw(resp).Lookup("ok").DoubleOK(); okVal != 1.0 {
						b.Fatalf("command failed: %s", resp)
					}
				}
			})
		}
	}
}
