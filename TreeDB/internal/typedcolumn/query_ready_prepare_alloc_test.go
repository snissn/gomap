package typedcolumn

import (
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"unsafe"
)

func TestGranuleReaderAndColumnPartScannerCompactSizeAndPCOLazyScratch(t *testing.T) {
	if got := unsafe.Sizeof(GranuleReader{}); got >= 1024 {
		t.Fatalf("unsafe.Sizeof(GranuleReader{}) = %d bytes, want < 1024 (pco.Scratch must be lazy)", got)
	}
	if got := unsafe.Sizeof(GranuleBuilder{}); got >= 1024 {
		t.Fatalf("unsafe.Sizeof(GranuleBuilder{}) = %d bytes, want < 1024 (pco.Scratch must be lazy)", got)
	}
	if got := unsafe.Sizeof(ColumnPartScanner{}); got >= 1024 {
		t.Fatalf("unsafe.Sizeof(ColumnPartScanner{}) = %d bytes, want < 1024 (pco.Scratch must be lazy)", got)
	}

	// Non-PCO build/decode must leave pcoScratch nil.
	rawBuilder := NewGranuleBuilder(Config{Encoding: EncodingDeltaBitpack, Compression: CompressionNone})
	rawGranule, err := rawBuilder.BuildInt64([]int64{10, 20, 30, 40})
	if err != nil {
		t.Fatalf("BuildInt64(DeltaBitpack): %v", err)
	}
	if rawBuilder.pcoScratch != nil {
		t.Fatalf("non-PCO GranuleBuilder unexpectedly allocated pcoScratch")
	}
	var rawReader GranuleReader
	gotRaw, err := rawReader.DecodeInt64(rawGranule)
	if err != nil {
		t.Fatalf("DecodeInt64(DeltaBitpack): %v", err)
	}
	if !slices.Equal(gotRaw, []int64{10, 20, 30, 40}) {
		t.Fatalf("DecodeInt64(DeltaBitpack) = %v, want [10 20 30 40]", gotRaw)
	}
	if rawReader.pcoScratch != nil {
		t.Fatalf("non-PCO GranuleReader unexpectedly allocated pcoScratch")
	}

	// PCO round-trips across all supported numeric types must lazily allocate once and reuse.
	pcoBuilder := NewGranuleBuilder(Config{Encoding: EncodingPCO, Compression: CompressionNone})
	var pcoReader GranuleReader

	in64 := []int64{-500, -10, 0, 42, 1000, 999999}
	g64, err := pcoBuilder.BuildInt64(in64)
	if err != nil {
		t.Fatalf("BuildInt64(PCO): %v", err)
	}
	firstBuilderScratch := pcoBuilder.pcoScratch
	if firstBuilderScratch == nil {
		t.Fatalf("PCO GranuleBuilder did not allocate pcoScratch")
	}
	out64, err := pcoReader.DecodeInt64(g64)
	if err != nil {
		t.Fatalf("DecodeInt64(PCO): %v", err)
	}
	if !slices.Equal(out64, in64) {
		t.Fatalf("DecodeInt64(PCO) = %v, want %v", out64, in64)
	}
	firstReaderScratch := pcoReader.pcoScratch
	if firstReaderScratch == nil {
		t.Fatalf("PCO GranuleReader did not allocate pcoScratch")
	}
	count, sum, err := pcoReader.CountSumInt64(g64)
	if err != nil || count != len(in64) || sum != 1000531 {
		t.Fatalf("CountSumInt64(PCO) = (%d, %d, %v), want (%d, 1000531, nil)", count, sum, err, len(in64))
	}
	atVal, err := pcoReader.DecodeInt64At(g64, 3)
	if err != nil || atVal != 42 {
		t.Fatalf("DecodeInt64At(PCO, 3) = (%d, %v), want (42, nil)", atVal, err)
	}

	in32 := []int32{-100, 0, 7, 12345}
	g32, err := pcoBuilder.BuildInt32(in32)
	if err != nil {
		t.Fatalf("BuildInt32(PCO): %v", err)
	}
	out32, err := pcoReader.DecodeInt32(g32)
	if err != nil || !slices.Equal(out32, in32) {
		t.Fatalf("DecodeInt32(PCO) = (%v, %v), want %v", out32, err, in32)
	}

	inU32 := []uint32{0, 1, 255, 65535}
	gU32, err := pcoBuilder.BuildUint32(inU32)
	if err != nil {
		t.Fatalf("BuildUint32(PCO): %v", err)
	}
	outU32, err := pcoReader.DecodeUint32(gU32)
	if err != nil || !slices.Equal(outU32, inU32) {
		t.Fatalf("DecodeUint32(PCO) = (%v, %v), want %v", outU32, err, inU32)
	}

	inU64 := []uint64{0, 1, 1 << 32, 1 << 50}
	gU64, err := pcoBuilder.BuildUint64(inU64)
	if err != nil {
		t.Fatalf("BuildUint64(PCO): %v", err)
	}
	outU64, err := pcoReader.DecodeUint64(gU64)
	if err != nil || !slices.Equal(outU64, inU64) {
		t.Fatalf("DecodeUint64(PCO) = (%v, %v), want %v", outU64, err, inU64)
	}

	inF32 := []float32{-1.5, 0, 2.25, 100.5}
	gF32, err := pcoBuilder.BuildFloat32(inF32)
	if err != nil {
		t.Fatalf("BuildFloat32(PCO): %v", err)
	}
	outF32, err := pcoReader.DecodeFloat32(gF32)
	if err != nil || !slices.Equal(outF32, inF32) {
		t.Fatalf("DecodeFloat32(PCO) = (%v, %v), want %v", outF32, err, inF32)
	}

	inF64 := []float64{-1.5, 0, 2.25, 1000.125}
	gF64, err := pcoBuilder.BuildFloat64(inF64)
	if err != nil {
		t.Fatalf("BuildFloat64(PCO): %v", err)
	}
	outF64, err := pcoReader.DecodeFloat64(gF64)
	if err != nil || !slices.Equal(outF64, inF64) {
		t.Fatalf("DecodeFloat64(PCO) = (%v, %v), want %v", outF64, err, inF64)
	}

	if pcoBuilder.pcoScratch != firstBuilderScratch {
		t.Fatalf("PCO GranuleBuilder replaced pcoScratch pointer instead of reusing")
	}
	if pcoReader.pcoScratch != firstReaderScratch {
		t.Fatalf("PCO GranuleReader replaced pcoScratch pointer instead of reusing")
	}
}

func TestPrepareQueryReadyOperatorAllocationBudgetAndConcurrency(t *testing.T) {
	requireQueryReadyGenerationFileOpen(t)
	const numParts = 256
	const rowsPerPart = 32
	parts := make([]QueryReadyBasePartInput, numParts)
	events := make([]string, rowsPerPart)
	kinds := make([]string, rowsPerPart)
	ops := make([]string, rowsPerPart)
	dids := make([]string, rowsPerPart)
	times := make([]int64, rowsPerPart)
	pks := make([]int64, rowsPerPart)
	for r := 0; r < rowsPerPart; r++ {
		switch r % 4 {
		case 0:
			events[r] = "app.bsky.feed.like"
		case 1:
			events[r] = "app.bsky.graph.follow"
		case 2:
			events[r] = "app.bsky.feed.post"
		default:
			events[r] = "app.bsky.feed.repost"
		}
		kinds[r] = "commit"
		ops[r] = "create"
	}
	for p := 0; p < numParts; p++ {
		for r := 0; r < rowsPerPart; r++ {
			pks[r] = int64(p*rowsPerPart + r + 1)
			dids[r] = fmt.Sprintf("did:plc:%06d", (p*13+r)%5000)
			times[r] = int64(1700000000000000 + p*100000 + r*1000)
		}
		img := queryReadyJSONBenchImage(t, uint64(p+1), pks, events, dids, kinds, ops, times)
		parts[p] = QueryReadyBasePartInput{SourceGeneration: uint64(p + 1), Image: img}
	}

	identity := queryReadyBaseTestIdentity(uint64(numParts))
	built, err := BuildQueryReadyBaseGeneration(identity, parts)
	if err != nil {
		t.Fatalf("BuildQueryReadyBaseGeneration: %v", err)
	}
	path := filepath.Join(t.TempDir(), "base.qrbg")
	if err := os.WriteFile(path, built.Bytes, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	key := QueryReadyGenerationOpenKey{Identity: identity, ManifestHash: sha256.Sum256([]byte("alloc-budget-256"))}
	cache := NewQueryReadyGenerationOpenCache(key)
	t.Cleanup(func() { _ = cache.Close() })
	prepared, err := cache.Open(QueryReadyGenerationOpenFiles{
		Key:                  key,
		Base:                 QueryReadyGenerationFile{Path: path, Identity: identity, Kind: QueryReadyGenerationBase},
		SnapshotGeneration:   identity.Generation,
		SkipPayloadChecksums: true,
		Bound:                QueryReadyDeltaBoundPolicy{MaxVisibleGenerations: numParts + 1, MaxAccumulatedDeltaParts: numParts + 1},
	})
	if err != nil {
		t.Fatalf("cache.Open: %v", err)
	}

	reqs := []struct {
		name string
		req  QueryReadyOperatorRequest
	}{
		{"q1", QueryReadyOperatorRequest{Kind: QueryReadyOperatorGroupCount, GroupColumn: "event"}},
		{"q2", QueryReadyOperatorRequest{Kind: QueryReadyOperatorGroupCountAndDistinct, GroupColumn: "event", DistinctColumn: "did", Predicates: []QueryReadyStringPredicate{{Column: "kind", Values: []string{"commit"}}, {Column: "operation", Values: []string{"create"}}}}},
		{"q3_inlist", QueryReadyOperatorRequest{Kind: QueryReadyOperatorGroupHourCount, GroupColumn: "event", ValueColumn: "time_us", Predicates: []QueryReadyStringPredicate{{Column: "kind", Values: []string{"commit"}}, {Column: "operation", Values: []string{"create"}}, {Column: "event", Values: []string{"app.bsky.feed.post", "app.bsky.feed.repost", "app.bsky.feed.like"}}}}},
		{"q4_topk", QueryReadyOperatorRequest{Kind: QueryReadyOperatorGroupMinInt64, GroupColumn: "did", ValueColumn: "time_us", TopK: 3, Order: QueryReadyOrderInt64Asc, SkipEmptyGroupKey: true, Predicates: []QueryReadyStringPredicate{{Column: "kind", Values: []string{"commit"}}, {Column: "operation", Values: []string{"create"}}, {Column: "event", Values: []string{"app.bsky.feed.post"}}}}},
		{"q4_nomatch", QueryReadyOperatorRequest{Kind: QueryReadyOperatorGroupMinInt64, GroupColumn: "did", ValueColumn: "time_us", TopK: 3, Order: QueryReadyOrderInt64Asc, SkipEmptyGroupKey: true, Predicates: []QueryReadyStringPredicate{{Column: "kind", Values: []string{"nonexistent"}}, {Column: "operation", Values: []string{"create"}}, {Column: "event", Values: []string{"app.bsky.feed.post"}}}}},
	}

	// Warm execution domains once.
	for _, tc := range reqs {
		op, err := prepared.PrepareOperator(tc.req)
		if err != nil {
			t.Fatalf("warm %s PrepareOperator: %v", tc.name, err)
		}
		if _, err := op.Run(); err != nil {
			t.Fatalf("warm %s Run: %v", tc.name, err)
		}
		// Verify direct path never allocates scanners, per-part decode slices, or matchedRows.
		for i := range op.parts {
			if op.parts[i].scanner != nil || op.parts[i].values != nil || op.parts[i].nulls != nil || op.parts[i].defaults != nil {
				t.Fatalf("%s part[%d] eagerly allocated fallback scanner/buffers", tc.name, i)
			}
		}
		if op.matchedRows != nil {
			t.Fatalf("%s eagerly allocated matchedRows on direct path", tc.name)
		}
	}

	// Allocation budget check on warmed domains (skip under -race where instrumentation inflates allocs).
	if !testing.Short() {
		const maxBytesPerPart = 4096
		for _, tc := range reqs {
			allocBytes := testing.AllocsPerRun(5, func() {
				op, err := prepared.PrepareOperator(tc.req)
				if err != nil {
					t.Fatalf("%s PrepareOperator: %v", tc.name, err)
				}
				_ = op
			})
			var msBefore, msAfter runtime.MemStats
			runtime.ReadMemStats(&msBefore)
			op, err := prepared.PrepareOperator(tc.req)
			if err != nil {
				t.Fatalf("%s PrepareOperator: %v", tc.name, err)
			}
			runtime.ReadMemStats(&msAfter)
			bytesPerPart := float64(msAfter.TotalAlloc-msBefore.TotalAlloc) / float64(numParts)
			if bytesPerPart > maxBytesPerPart {
				t.Fatalf("%s PrepareOperator allocated %.1f B/part (%.0f allocs/run), want <= %d B/part", tc.name, bytesPerPart, allocBytes, maxBytesPerPart)
			}
			res, err := op.Run()
			if err != nil {
				t.Fatalf("%s Run: %v", tc.name, err)
			}
			if tc.name == "q4_nomatch" && len(res.Groups) != 0 {
				t.Fatalf("q4_nomatch returned %d groups, want 0", len(res.Groups))
			}
		}
	}

	// Concurrent PrepareOperator + Run across goroutines exercising topKPartOrders cache under -race.
	q4Req := reqs[3].req
	expectedOp, err := prepared.PrepareOperator(q4Req)
	if err != nil {
		t.Fatalf("expectedOp PrepareOperator: %v", err)
	}
	expectedRes, err := expectedOp.Run()
	if err != nil {
		t.Fatalf("expectedOp Run: %v", err)
	}
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for iter := 0; iter < 5; iter++ {
				op, err := prepared.PrepareOperator(q4Req)
				if err != nil {
					errCh <- err
					return
				}
				res, err := op.Run()
				if err != nil {
					errCh <- err
					return
				}
				if !slices.Equal(res.Groups, expectedRes.Groups) {
					errCh <- fmt.Errorf("concurrent q4 mismatch: got %+v want %+v", res.Groups, expectedRes.Groups)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func TestDirectRowMatchesSparseDomainAndBoundsErrors(t *testing.T) {
	// Exercise directRowMatches with codeWidth=2 (>256 distinct values) and sparse -1 entries,
	// plus out-of-range local code error handling.
	const rows = 300
	vals := make([]byte, rows*2)
	byPart := make([]int, rows+5)
	for i := range byPart {
		byPart[i] = -1 // sparse unmapped hole by default
	}
	byPart[10] = 0
	byPart[270] = 1
	// Row 0 -> local code 10 (allowed), row 1 -> local code 11 (sparse -1 -> false, nil),
	// row 2 -> local code 270 (mapped to global 1, not allowed -> false, nil).
	vals[0], vals[1] = 10, 0
	vals[2], vals[3] = 11, 0
	vals[4], vals[5] = byte(270&0xff), byte(270>>8)

	colView := QueryReadyExecutionColumnView{
		name:        "tag",
		kind:        QueryReadyExecutionColumnCode,
		codeWidth:   2,
		cardinality: rows,
		rows:        rows,
		values:      vals,
	}
	op := &QueryReadyOperator{
		predicates: []queryReadyExecutionPredicate{
			{
				projected: 0,
				domain: queryReadyExecutionDomain{
					byPart:      [][]int{byPart},
					emptyGlobal: -1,
				},
				allowed: []bool{true, false},
			},
		},
	}
	part := &queryReadyExecutionPart{
		direct: []QueryReadyExecutionColumnView{colView},
	}

	ok0, err := op.directRowMatches(0, part, 0)
	if err != nil || !ok0 {
		t.Fatalf("row 0 (allowed code 10) = (%v, %v), want (true, nil)", ok0, err)
	}
	ok1, err := op.directRowMatches(0, part, 1)
	if err != nil || ok1 {
		t.Fatalf("row 1 (sparse -1 local code) = (%v, %v), want (false, nil)", ok1, err)
	}
	ok2, err := op.directRowMatches(0, part, 2)
	if err != nil || ok2 {
		t.Fatalf("row 2 (disallowed code 270) = (%v, %v), want (false, nil)", ok2, err)
	}

	// Out-of-range local code must fail closed with outside-domain error.
	vals[6], vals[7] = byte(999&0xff), byte(999>>8)
	if _, err := op.directRowMatches(0, part, 3); err == nil || !strings.Contains(err.Error(), "outside domain") {
		t.Fatalf("row 3 out-of-range code err = %v, want outside domain error", err)
	}
	if _, err := op.directRowMatches(-1, part, 0); err == nil || !strings.Contains(err.Error(), "outside domain") {
		t.Fatalf("negative partIndex err = %v, want outside domain error", err)
	}
}

func TestQueryReadyOperatorFallbackLazyScannerAndMatchedRowsParity(t *testing.T) {
	// Tombstone on row 2 forces partial visibility (!visible.All) -> non-direct fallback path
	// which must lazily initialize part.scanner, decode buffers, and matchedRows.
	baseImg := queryReadyJSONBenchImage(t, 9101,
		[]int64{1, 2, 3, 4},
		[]string{"app.bsky.feed.post", "app.bsky.feed.post", "app.bsky.feed.like", "app.bsky.feed.post"},
		[]string{"did:a", "did:b", "did:c", "did:d"},
		[]string{"commit", "commit", "commit", "commit"},
		[]string{"create", "create", "create", "create"},
		[]int64{500, 100, 200, 300},
	)
	builtBase, err := BuildQueryReadyBaseGeneration(queryReadyBaseTestIdentity(1), []QueryReadyBasePartInput{{SourceGeneration: 1, Image: baseImg}})
	if err != nil {
		t.Fatalf("BuildQueryReadyBaseGeneration: %v", err)
	}
	base, err := OpenQueryReadyBaseGeneration(builtBase.Bytes, queryReadyBaseTestIdentity(1))
	if err != nil {
		t.Fatalf("OpenQueryReadyBaseGeneration: %v", err)
	}
	deltaBuilt, err := BuildQueryReadyDeltaGeneration(queryReadyBaseTestIdentity(2), nil, []Tombstone{{PrimaryID: 2, GenerationID: 2}})
	if err != nil {
		t.Fatalf("BuildQueryReadyDeltaGeneration: %v", err)
	}
	delta, err := OpenQueryReadyDeltaGeneration(deltaBuilt.Bytes, queryReadyBaseTestIdentity(2))
	if err != nil {
		t.Fatalf("OpenQueryReadyDeltaGeneration: %v", err)
	}
	reader, err := NewQueryReadyBaseDeltaReader(base, []*QueryReadyDeltaGeneration{delta}, QueryReadyBaseDeltaOptions{
		SnapshotGeneration: 2,
		Bound:              QueryReadyDeltaBoundPolicy{MaxVisibleGenerations: 4, MaxAccumulatedDeltaParts: 4, MaxRows: 64, MaxBytes: 1 << 20},
	})
	if err != nil {
		t.Fatalf("NewQueryReadyBaseDeltaReader: %v", err)
	}
	req := QueryReadyOperatorRequest{
		Kind:              QueryReadyOperatorGroupMinInt64,
		GroupColumn:       "did",
		ValueColumn:       "time_us",
		TopK:              3,
		Order:             QueryReadyOrderInt64Asc,
		SkipEmptyGroupKey: true,
		Predicates: []QueryReadyStringPredicate{
			{Column: "kind", Values: []string{"commit"}},
			{Column: "operation", Values: []string{"create"}},
			{Column: "event", Values: []string{"app.bsky.feed.post"}},
		},
	}
	op, err := PrepareQueryReadyOperator(reader, req)
	if err != nil {
		t.Fatalf("PrepareQueryReadyOperator: %v", err)
	}
	if op.parts[0].scanner != nil || op.matchedRows != nil {
		t.Fatalf("fallback operator should still defer scanner/matchedRows until Run")
	}
	want := []QueryReadyOperatorGroup{
		{Key: "did:d", Int64: 300},
		{Key: "did:a", Int64: 500},
	}
	for run := 0; run < 2; run++ {
		res, err := op.Run()
		if err != nil {
			t.Fatalf("fallback Run %d: %v", run, err)
		}
		if !slices.Equal(res.Groups, want) {
			t.Fatalf("fallback Run %d groups = %+v, want %+v", run, res.Groups, want)
		}
		if op.parts[0].scanner == nil {
			t.Fatalf("fallback Run %d did not lazily initialize part scanner", run)
		}
	}
}
