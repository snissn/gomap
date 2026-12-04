package main

import (
	"math"
	"math/big"
	"testing"

	td "github.com/snissn/gomap/TreeDB"
)

type aggSpecTest struct {
	op  byte
	col byte
}

type aggValTest struct {
	isNull bool
	v64    int64
	sumBig *big.Int
}

func buildAggReq(opcode byte, indexKind, grouped, flags byte, lo, hi int64, specs []aggSpecTest) []byte {
	req := make([]byte, 0, 21+2*len(specs))
	req = append(req, opcode, indexKind, grouped, flags)
	req = le.AppendUint64(req, uint64(lo))
	req = le.AppendUint64(req, uint64(hi))
	req = append(req, byte(len(specs)))
	for _, sp := range specs {
		req = append(req, sp.op, sp.col)
	}
	return req
}

func int128ToBig(hi int64, lo uint64) *big.Int {
	bHi := new(big.Int).SetInt64(hi)
	bHi.Lsh(bHi, 64)
	bLo := new(big.Int).SetUint64(lo)
	return bHi.Add(bHi, bLo)
}

func decodeAggResp(t *testing.T, body []byte, specs []aggSpecTest) (rowsScanned uint64, groups [][]aggValTest) {
	t.Helper()
	if len(body) < 12 {
		t.Fatalf("short agg response: %d bytes", len(body))
	}
	rowsScanned = le.Uint64(body[0:8])
	numGroups := le.Uint32(body[8:12])
	off := 12
	groups = make([][]aggValTest, numGroups)
	for g := uint32(0); g < numGroups; g++ {
		row := make([]aggValTest, len(specs))
		for i, sp := range specs {
			if sp.op == aggOpSum {
				if off+17 > len(body) {
					t.Fatalf("truncated sum value at group %d spec %d", g, i)
				}
				isNull := body[off] != 0
				hi := int64(le.Uint64(body[off+1 : off+9]))
				lo := le.Uint64(body[off+9 : off+17])
				off += 17
				var sum *big.Int
				if !isNull {
					sum = int128ToBig(hi, lo)
				}
				row[i] = aggValTest{isNull: isNull, sumBig: sum}
			} else {
				if off+9 > len(body) {
					t.Fatalf("truncated int64 value at group %d spec %d", g, i)
				}
				isNull := body[off] != 0
				val := int64(le.Uint64(body[off+1 : off+9]))
				off += 9
				row[i] = aggValTest{isNull: isNull, v64: val}
			}
		}
		groups[g] = row
	}
	if off != len(body) {
		t.Fatalf("trailing bytes in agg response: off=%d len=%d", off, len(body))
	}
	return rowsScanned, groups
}

func openAggTestDB(t *testing.T) *td.DB {
	t.Helper()
	db, err := td.Open(defaultOwnerOptions(t.TempDir()))
	if err != nil {
		t.Fatalf("td.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func seedTestRows(t *testing.T, db *td.DB, rows [][2]int64) {
	t.Helper()
	s := &conn{db: db, out: make([]byte, frameHeaderLen, 4096), tmp: make([]byte, 0, 512)}
	if err := s.beginBenchTxn(); err != nil {
		t.Fatalf("beginBenchTxn: %v", err)
	}
	payload := []byte("payload")
	for _, r := range rows {
		if err := s.mut(1, r[0], r[1], payload); err != nil {
			t.Fatalf("mut insert (%d,%d): %v", r[0], r[1], err)
		}
	}
	if err := s.finish(true); err != nil {
		t.Fatalf("commit: %v", err)
	}
}

func callDispatch(t *testing.T, s *conn, req []byte) []byte {
	t.Helper()
	resp, err := s.dispatch(req, s.out[:frameHeaderLen])
	if err != nil {
		t.Fatalf("dispatch %q failed: %v", req[0], err)
	}
	body := append([]byte(nil), resp[frameHeaderLen:]...)
	s.out = resp[:frameHeaderLen]
	return body
}

func TestAgg_EmptyTableAndEmptyRange(t *testing.T) {
	db := openAggTestDB(t)
	s := &conn{db: db, out: make([]byte, frameHeaderLen, 4096), tmp: make([]byte, 0, 512)}

	ungroupedSpecs := []aggSpecTest{
		{aggOpCount, aggColNone},
		{aggOpCount, aggColID},
		{aggOpCount, aggColBucket},
		{aggOpSum, aggColID},
		{aggOpSum, aggColBucket},
		{aggOpMin, aggColID},
		{aggOpMax, aggColID},
		{aggOpMin, aggColBucket},
		{aggOpMax, aggColBucket},
	}

	// Empty table ungrouped (secondary).
	body := callDispatch(t, s, buildAggReq('q', secondary, 0, 0, math.MinInt64, math.MaxInt64, ungroupedSpecs))
	rows, groups := decodeAggResp(t, body, ungroupedSpecs)
	if rows != 0 || len(groups) != 1 {
		t.Fatalf("empty ungrouped: rows=%d len(groups)=%d", rows, len(groups))
	}
	for i := 0; i < 3; i++ {
		if groups[0][i].isNull || groups[0][i].v64 != 0 {
			t.Fatalf("spec %d expected (false, 0), got %+v", i, groups[0][i])
		}
	}
	for i := 3; i < len(ungroupedSpecs); i++ {
		if !groups[0][i].isNull {
			t.Fatalf("spec %d expected NULL on empty table, got %+v", i, groups[0][i])
		}
	}

	// Empty table grouped (secondary).
	groupedSpecs := []aggSpecTest{
		{aggOpGroupKey, aggColBucket},
		{aggOpCount, aggColNone},
		{aggOpSum, aggColID},
	}
	body = callDispatch(t, s, buildAggReq('q', secondary, 1, 0, math.MinInt64, math.MaxInt64, groupedSpecs))
	rows, groups = decodeAggResp(t, body, groupedSpecs)
	if rows != 0 || len(groups) != 0 {
		t.Fatalf("empty grouped: rows=%d len(groups)=%d", rows, len(groups))
	}

	// Non-empty table with lo > hi (empty range).
	seedTestRows(t, db, [][2]int64{{1, 10}, {2, 20}})
	body = callDispatch(t, s, buildAggReq('q', secondary, 0, 0, 50, 10, ungroupedSpecs))
	rows, groups = decodeAggResp(t, body, ungroupedSpecs)
	if rows != 0 || len(groups) != 1 || groups[0][0].isNull || groups[0][0].v64 != 0 || !groups[0][3].isNull {
		t.Fatalf("lo>hi ungrouped: rows=%d groups=%+v", rows, groups)
	}
	body = callDispatch(t, s, buildAggReq('q', secondary, 1, 0, 50, 10, groupedSpecs))
	rows, groups = decodeAggResp(t, body, groupedSpecs)
	if rows != 0 || len(groups) != 0 {
		t.Fatalf("lo>hi grouped: rows=%d groups=%+v", rows, groups)
	}
}

func TestAgg_SignedBoundsAndInt128Overflow(t *testing.T) {
	db := openAggTestDB(t)
	seedTestRows(t, db, [][2]int64{
		{math.MinInt64, math.MinInt64},
		{math.MinInt64 + 1, math.MinInt64},
		{math.MinInt64 + 2, math.MinInt64},
		{-5, -1},
		{0, -1},
		{7, -1},
		{math.MaxInt64 - 2, math.MaxInt64},
		{math.MaxInt64 - 1, math.MaxInt64},
		{math.MaxInt64, math.MaxInt64},
	})
	s := &conn{db: db, out: make([]byte, frameHeaderLen, 4096), tmp: make([]byte, 0, 512)}

	specs := []aggSpecTest{
		{aggOpGroupKey, aggColBucket},
		{aggOpCount, aggColNone},
		{aggOpSum, aggColID},
		{aggOpSum, aggColBucket},
		{aggOpMin, aggColID},
		{aggOpMax, aggColID},
		{aggOpMin, aggColBucket},
		{aggOpMax, aggColBucket},
	}

	body := callDispatch(t, s, buildAggReq('q', secondary, 1, 0, math.MinInt64, math.MaxInt64, specs))
	rows, groups := decodeAggResp(t, body, specs)
	if rows != 9 || len(groups) != 3 {
		t.Fatalf("expected 9 rows / 3 groups, got rows=%d groups=%d", rows, len(groups))
	}

	// Group 0: bucket = MinInt64
	wantSumID0 := new(big.Int).Add(big.NewInt(math.MinInt64), big.NewInt(math.MinInt64+1))
	wantSumID0.Add(wantSumID0, big.NewInt(math.MinInt64+2))
	wantSumB0 := new(big.Int).Mul(big.NewInt(3), big.NewInt(math.MinInt64))
	if groups[0][0].v64 != math.MinInt64 || groups[0][1].v64 != 3 ||
		groups[0][2].sumBig.Cmp(wantSumID0) != 0 || groups[0][3].sumBig.Cmp(wantSumB0) != 0 ||
		groups[0][4].v64 != math.MinInt64 || groups[0][5].v64 != math.MinInt64+2 {
		t.Fatalf("group 0 mismatch: %+v wantSumID=%s wantSumB=%s", groups[0], wantSumID0, wantSumB0)
	}

	// Group 1: bucket = -1
	if groups[1][0].v64 != -1 || groups[1][1].v64 != 3 ||
		groups[1][2].sumBig.Cmp(big.NewInt(2)) != 0 || groups[1][3].sumBig.Cmp(big.NewInt(-3)) != 0 ||
		groups[1][4].v64 != -5 || groups[1][5].v64 != 7 {
		t.Fatalf("group 1 mismatch: %+v", groups[1])
	}

	// Group 2: bucket = MaxInt64
	wantSumID2 := new(big.Int).Add(big.NewInt(math.MaxInt64-2), big.NewInt(math.MaxInt64-1))
	wantSumID2.Add(wantSumID2, big.NewInt(math.MaxInt64))
	wantSumB2 := new(big.Int).Mul(big.NewInt(3), big.NewInt(math.MaxInt64))
	if groups[2][0].v64 != math.MaxInt64 || groups[2][1].v64 != 3 ||
		groups[2][2].sumBig.Cmp(wantSumID2) != 0 || groups[2][3].sumBig.Cmp(wantSumB2) != 0 ||
		groups[2][4].v64 != math.MaxInt64-2 || groups[2][5].v64 != math.MaxInt64 {
		t.Fatalf("group 2 mismatch: %+v wantSumID=%s wantSumB=%s", groups[2], wantSumID2, wantSumB2)
	}

	// Ungrouped over all 9 rows: MinInt64*3 + 3 + MaxInt64*3 - 3 + 2 = -3 + 3 - 3 + 2 ...
	// Exact sum(id) = (MinInt64+MaxInt64)*3 + (1+2-1-2) + (-5+0+7) = -3 + 0 + 2 = -1
	// Exact sum(bucket) = (MinInt64+MaxInt64)*3 + (-3) = -3 + -3 = -6
	ungSpecs := []aggSpecTest{
		{aggOpCount, aggColNone},
		{aggOpSum, aggColID},
		{aggOpSum, aggColBucket},
		{aggOpMin, aggColID},
		{aggOpMax, aggColID},
		{aggOpMin, aggColBucket},
		{aggOpMax, aggColBucket},
	}
	body = callDispatch(t, s, buildAggReq('q', secondary, 0, 0, math.MinInt64, math.MaxInt64, ungSpecs))
	rows, groups = decodeAggResp(t, body, ungSpecs)
	if rows != 9 || len(groups) != 1 || groups[0][0].v64 != 9 ||
		groups[0][1].sumBig.Cmp(big.NewInt(-1)) != 0 ||
		groups[0][2].sumBig.Cmp(big.NewInt(-6)) != 0 ||
		groups[0][3].v64 != math.MinInt64 || groups[0][4].v64 != math.MaxInt64 ||
		groups[0][5].v64 != math.MinInt64 || groups[0][6].v64 != math.MaxInt64 {
		t.Fatalf("ungrouped all mismatch: rows=%d g=%+v", rows, groups)
	}
}

func TestAgg_ZeroAggGroupByAndRangeBounds(t *testing.T) {
	db := openAggTestDB(t)
	seedTestRows(t, db, [][2]int64{
		{10, 1}, {20, 1}, {30, 2}, {40, 5}, {50, 5}, {60, 10},
	})
	s := &conn{db: db, out: make([]byte, frameHeaderLen, 4096), tmp: make([]byte, 0, 512)}

	// 0-agg GROUP BY bucket with bucket range [2, 5]
	specs := []aggSpecTest{{aggOpGroupKey, aggColBucket}}
	body := callDispatch(t, s, buildAggReq('q', secondary, 1, 0, 2, 5, specs))
	rows, groups := decodeAggResp(t, body, specs)
	if rows != 3 || len(groups) != 2 || groups[0][0].v64 != 2 || groups[1][0].v64 != 5 {
		t.Fatalf("0-agg group by range mismatch: rows=%d groups=%+v", rows, groups)
	}

	// Primary-index ungrouped range on id [20, 50]
	primSpecs := []aggSpecTest{
		{aggOpCount, aggColNone},
		{aggOpCount, aggColID},
		{aggOpSum, aggColID},
		{aggOpMin, aggColID},
		{aggOpMax, aggColID},
	}
	body = callDispatch(t, s, buildAggReq('q', primary, 0, 0, 20, 50, primSpecs))
	rows, groups = decodeAggResp(t, body, primSpecs)
	if rows != 4 || len(groups) != 1 ||
		groups[0][0].v64 != 4 || groups[0][1].v64 != 4 ||
		groups[0][2].sumBig.Cmp(big.NewInt(140)) != 0 ||
		groups[0][3].v64 != 20 || groups[0][4].v64 != 50 {
		t.Fatalf("primary ungrouped range mismatch: rows=%d groups=%+v", rows, groups)
	}
}

func TestAgg_RYWAndSnapshotIsolation(t *testing.T) {
	db := openAggTestDB(t)
	seedTestRows(t, db, [][2]int64{
		{1, 10}, {2, 10}, {3, 20},
	})
	s1 := &conn{db: db, out: make([]byte, frameHeaderLen, 4096), tmp: make([]byte, 0, 512)}
	s2 := &conn{db: db, out: make([]byte, frameHeaderLen, 4096), tmp: make([]byte, 0, 512)}
	specs := []aggSpecTest{
		{aggOpGroupKey, aggColBucket},
		{aggOpCount, aggColNone},
		{aggOpSum, aggColID},
	}

	// s1 begins txn, inserts (4, 20), moves (1, 10)->(1, 30), deletes (2, 10).
	callDispatch(t, s1, []byte("Bbench"))
	if err := s1.mut(1, 4, 20, []byte("x")); err != nil {
		t.Fatal(err)
	}
	if err := s1.mut(2, 1, 30, []byte("y")); err != nil {
		t.Fatal(err)
	}
	if err := s1.mut(3, 2, 10, nil); err != nil {
		t.Fatal(err)
	}

	// s1 in-txn 'Q' must see buckets {20: (2, sum=7), 30: (1, sum=1)}.
	body := callDispatch(t, s1, buildAggReq('Q', secondary, 1, 0, math.MinInt64, math.MaxInt64, specs))
	rows, groups := decodeAggResp(t, body, specs)
	if rows != 3 || len(groups) != 2 ||
		groups[0][0].v64 != 20 || groups[0][1].v64 != 2 || groups[0][2].sumBig.Cmp(big.NewInt(7)) != 0 ||
		groups[1][0].v64 != 30 || groups[1][1].v64 != 1 || groups[1][2].sumBig.Cmp(big.NewInt(1)) != 0 {
		t.Fatalf("s1 RYW agg mismatch: rows=%d groups=%+v", rows, groups)
	}

	// s2 one-shot 'q' must still see committed {10: (2, sum=3), 20: (1, sum=3)}.
	body = callDispatch(t, s2, buildAggReq('q', secondary, 1, 0, math.MinInt64, math.MaxInt64, specs))
	rows, groups = decodeAggResp(t, body, specs)
	if rows != 3 || len(groups) != 2 ||
		groups[0][0].v64 != 10 || groups[0][1].v64 != 2 || groups[0][2].sumBig.Cmp(big.NewInt(3)) != 0 ||
		groups[1][0].v64 != 20 || groups[1][1].v64 != 1 || groups[1][2].sumBig.Cmp(big.NewInt(3)) != 0 {
		t.Fatalf("s2 isolation agg mismatch: rows=%d groups=%+v", rows, groups)
	}

	// Rollback s1, then implicit-begin 'Q' on s1 sees original committed rows.
	callDispatch(t, s1, []byte{'A'})
	body = callDispatch(t, s1, buildAggReq('Q', secondary, 1, scanFlagImplicitBegin, math.MinInt64, math.MaxInt64, specs))
	rows, groups = decodeAggResp(t, body, specs)
	if rows != 3 || len(groups) != 2 || groups[0][0].v64 != 10 || groups[0][1].v64 != 2 {
		t.Fatalf("post-rollback agg mismatch: rows=%d groups=%+v", rows, groups)
	}

	// While s1 holds its pinned snapshot from implicit-begin 'Q', s2 commits a new row (5, 99).
	seedTestRows(t, db, [][2]int64{{5, 99}})
	// s1 still sees pinned snapshot (no bucket 99).
	body = callDispatch(t, s1, buildAggReq('Q', secondary, 1, 0, math.MinInt64, math.MaxInt64, specs))
	rows, groups = decodeAggResp(t, body, specs)
	if rows != 3 || len(groups) != 2 {
		t.Fatalf("s1 pinned snapshot leaked concurrent write: rows=%d groups=%+v", rows, groups)
	}
	callDispatch(t, s1, []byte{'A'})

	// Fresh 'q' on s1 now sees bucket 99.
	body = callDispatch(t, s1, buildAggReq('q', secondary, 1, 0, math.MinInt64, math.MaxInt64, specs))
	rows, groups = decodeAggResp(t, body, specs)
	if rows != 4 || len(groups) != 3 || groups[2][0].v64 != 99 {
		t.Fatalf("fresh oneshot agg missed concurrent commit: rows=%d groups=%+v", rows, groups)
	}
}

func TestAgg_ValidationRejectsMalformedRequests(t *testing.T) {
	db := openAggTestDB(t)
	s := &conn{db: db, out: make([]byte, frameHeaderLen, 4096), tmp: make([]byte, 0, 512)}
	validSpec := []aggSpecTest{{aggOpCount, aggColNone}}

	badReqs := [][]byte{
		buildAggReq('q', secondary, 0, 0, 0, 10, nil),                                          // 0 specs
		buildAggReq('q', primary, 1, 0, 0, 10, []aggSpecTest{{aggOpGroupKey, aggColBucket}}),   // grouped on primary
		buildAggReq('q', primary, 0, 0, 0, 10, []aggSpecTest{{aggOpSum, aggColBucket}}),        // bucket col on primary
		buildAggReq('q', secondary, 0, 0, 0, 10, []aggSpecTest{{aggOpGroupKey, aggColBucket}}), // GROUP_KEY when ungrouped
		buildAggReq('q', secondary, 0, scanFlagImplicitBegin, 0, 10, validSpec),                // implicit begin on oneshot
		buildAggReq('Q', secondary, 0, 0, 0, 10, validSpec),                                    // 'Q' without active txn
		buildAggReq('q', 9, 0, 0, 0, 10, validSpec),                                            // bad index kind
		buildAggReq('q', secondary, 2, 0, 0, 10, validSpec),                                    // bad grouped flag
		buildAggReq('q', secondary, 0, 0, 0, 10, []aggSpecTest{{99, aggColID}}),                // bad agg op
		buildAggReq('q', secondary, 0, 0, 0, 10, []aggSpecTest{{aggOpSum, aggColNone}}),        // SUM(NONE)
	}
	for i, req := range badReqs {
		if _, err := s.dispatch(req, s.out[:frameHeaderLen]); err == nil {
			t.Fatalf("case %d: expected error for malformed agg request", i)
		}
	}
}

func TestAgg_ParallelOneshotParitySkewedAndConcurrentRace(t *testing.T) {
	db := openAggTestDB(t)

	// Mix of dense buckets, huge gaps, negative extremes, and positive extremes.
	rows := make([][2]int64, 0, 2048)
	rows = append(rows,
		[2]int64{math.MinInt64, math.MinInt64},
		[2]int64{math.MinInt64 + 1, math.MinInt64},
		[2]int64{-500, -1000000},
		[2]int64{-400, -1000000},
		[2]int64{math.MaxInt64 - 1, math.MaxInt64},
		[2]int64{math.MaxInt64, math.MaxInt64},
	)
	for i := int64(0); i < 1000; i++ {
		// Skewed distribution across 50 buckets with empty gaps (bucket = (i%50)*3 - 75).
		rows = append(rows, [2]int64{i + 1, (i%50)*3 - 75})
	}
	seedTestRows(t, db, rows)

	groupedSpecs := []aggSpecTest{
		{aggOpGroupKey, aggColBucket},
		{aggOpCount, aggColNone},
		{aggOpSum, aggColID},
		{aggOpSum, aggColBucket},
		{aggOpMin, aggColID},
		{aggOpMax, aggColID},
	}
	ungroupedSpecs := []aggSpecTest{
		{aggOpCount, aggColNone},
		{aggOpSum, aggColID},
		{aggOpSum, aggColBucket},
		{aggOpMin, aggColID},
		{aggOpMax, aggColID},
		{aggOpMin, aggColBucket},
		{aggOpMax, aggColBucket},
	}

	sRef := &conn{db: db, out: make([]byte, frameHeaderLen, 16384), tmp: make([]byte, 0, 512)}
	sPar := &conn{db: db, out: make([]byte, frameHeaderLen, 16384), tmp: make([]byte, 0, 512)}

	// Compare serial in-txn 'Q' vs parallel one-shot 'q' across multiple bucket ranges.
	for _, rng := range [][2]int64{
		{math.MinInt64, math.MaxInt64},
		{-75, 75},
		{-1000000, -1000000}, // minBucket == maxBucket (falls back to serial)
		{0, 3},               // span < minParallelSpan
		{10, 50},
	} {
		callDispatch(t, sRef, []byte("Bbench"))
		refG := callDispatch(t, sRef, buildAggReq('Q', secondary, 1, 0, rng[0], rng[1], groupedSpecs))
		refU := callDispatch(t, sRef, buildAggReq('Q', secondary, 0, 0, rng[0], rng[1], ungroupedSpecs))
		callDispatch(t, sRef, []byte{'A'})

		parG := callDispatch(t, sPar, buildAggReq('q', secondary, 1, 0, rng[0], rng[1], groupedSpecs))
		parU := callDispatch(t, sPar, buildAggReq('q', secondary, 0, 0, rng[0], rng[1], ungroupedSpecs))

		if string(parG) != string(refG) {
			t.Fatalf("range %v grouped parallel vs serial mismatch", rng)
		}
		if string(parU) != string(refU) {
			t.Fatalf("range %v ungrouped parallel vs serial mismatch", rng)
		}
	}

	// 4 concurrent clients executing one-shot 'q' repeatedly under -race.
	wantG := callDispatch(t, sPar, buildAggReq('q', secondary, 1, 0, math.MinInt64, math.MaxInt64, groupedSpecs))
	wantU := callDispatch(t, sPar, buildAggReq('q', secondary, 0, 0, math.MinInt64, math.MaxInt64, ungroupedSpecs))

	errCh := make(chan error, 4)
	reqG := buildAggReq('q', secondary, 1, 0, math.MinInt64, math.MaxInt64, groupedSpecs)
	reqU := buildAggReq('q', secondary, 0, 0, math.MinInt64, math.MaxInt64, ungroupedSpecs)
	for c := 0; c < 4; c++ {
		go func() {
			ls := &conn{db: db, out: make([]byte, frameHeaderLen, 16384), tmp: make([]byte, 0, 512)}
			for iter := 0; iter < 10; iter++ {
				respG, err := ls.dispatch(reqG, ls.out[:frameHeaderLen])
				if err != nil {
					errCh <- err
					return
				}
				if string(respG[frameHeaderLen:]) != string(wantG) {
					errCh <- errBadRequest
					return
				}
				ls.out = respG[:frameHeaderLen]

				respU, err := ls.dispatch(reqU, ls.out[:frameHeaderLen])
				if err != nil {
					errCh <- err
					return
				}
				if string(respU[frameHeaderLen:]) != string(wantU) {
					errCh <- errBadRequest
					return
				}
				ls.out = respU[:frameHeaderLen]
			}
			errCh <- nil
		}()
	}
	for c := 0; c < 4; c++ {
		if err := <-errCh; err != nil {
			t.Fatalf("concurrent agg worker failed: %v", err)
		}
	}
}
