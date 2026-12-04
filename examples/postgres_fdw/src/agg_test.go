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

func decodeAggPageResp(t *testing.T, body []byte, specs []aggSpecTest) (cursorID uint64, rowsScanned uint64, groups [][]aggValTest) {
	t.Helper()
	if len(body) < 20 {
		t.Fatalf("short agg response: %d bytes", len(body))
	}
	cursorID = le.Uint64(body[0:8])
	rowsScanned = le.Uint64(body[8:16])
	numGroups := le.Uint32(body[16:20])
	off := 20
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
	return cursorID, rowsScanned, groups
}

func decodeAggResp(t *testing.T, body []byte, specs []aggSpecTest) (rowsScanned uint64, groups [][]aggValTest) {
	t.Helper()
	cid, rows, gs := decodeAggPageResp(t, body, specs)
	if cid != 0 {
		t.Fatalf("expected terminal single-page agg response, got cursorID=%d", cid)
	}
	return rows, gs
}

func drainAggPages(t *testing.T, s *conn, req []byte, specs []aggSpecTest) (totalRows uint64, allGroups [][]aggValTest, pages int) {
	t.Helper()
	body := callDispatch(t, s, req)
	for {
		pages++
		cid, rows, gs := decodeAggPageResp(t, body, specs)
		totalRows += rows
		allGroups = append(allGroups, gs...)
		if cid == 0 {
			return totalRows, allGroups, pages
		}
		var nextReq [9]byte
		nextReq[0] = 'U'
		le.PutUint64(nextReq[1:9], cid)
		body = callDispatch(t, s, nextReq[:])
	}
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
	payload := []byte("payload")
	for start := 0; start < len(rows); start += 2000 {
		end := min(len(rows), start+2000)
		if err := s.beginBenchTxn(); err != nil {
			t.Fatalf("beginBenchTxn: %v", err)
		}
		for _, r := range rows[start:end] {
			if err := s.mut(1, r[0], r[1], payload); err != nil {
				t.Fatalf("mut insert (%d,%d): %v", r[0], r[1], err)
			}
		}
		if err := s.finish(true); err != nil {
			t.Fatalf("commit: %v", err)
		}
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

	specs := []aggSpecTest{{aggOpGroupKey, aggColBucket}}
	body := callDispatch(t, s, buildAggReq('q', secondary, 1, 0, 2, 5, specs))
	rows, groups := decodeAggResp(t, body, specs)
	if rows != 3 || len(groups) != 2 || groups[0][0].v64 != 2 || groups[1][0].v64 != 5 {
		t.Fatalf("0-agg group by range mismatch: rows=%d groups=%+v", rows, groups)
	}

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

	body := callDispatch(t, s1, buildAggReq('Q', secondary, 1, 0, math.MinInt64, math.MaxInt64, specs))
	rows, groups := decodeAggResp(t, body, specs)
	if rows != 3 || len(groups) != 2 ||
		groups[0][0].v64 != 20 || groups[0][1].v64 != 2 || groups[0][2].sumBig.Cmp(big.NewInt(7)) != 0 ||
		groups[1][0].v64 != 30 || groups[1][1].v64 != 1 || groups[1][2].sumBig.Cmp(big.NewInt(1)) != 0 {
		t.Fatalf("s1 RYW agg mismatch: rows=%d groups=%+v", rows, groups)
	}

	body = callDispatch(t, s2, buildAggReq('q', secondary, 1, 0, math.MinInt64, math.MaxInt64, specs))
	rows, groups = decodeAggResp(t, body, specs)
	if rows != 3 || len(groups) != 2 ||
		groups[0][0].v64 != 10 || groups[0][1].v64 != 2 || groups[0][2].sumBig.Cmp(big.NewInt(3)) != 0 ||
		groups[1][0].v64 != 20 || groups[1][1].v64 != 1 || groups[1][2].sumBig.Cmp(big.NewInt(3)) != 0 {
		t.Fatalf("s2 isolation agg mismatch: rows=%d groups=%+v", rows, groups)
	}

	callDispatch(t, s1, []byte{'A'})
	body = callDispatch(t, s1, buildAggReq('Q', secondary, 1, scanFlagImplicitBegin, math.MinInt64, math.MaxInt64, specs))
	rows, groups = decodeAggResp(t, body, specs)
	if rows != 3 || len(groups) != 2 || groups[0][0].v64 != 10 || groups[0][1].v64 != 2 {
		t.Fatalf("post-rollback agg mismatch: rows=%d groups=%+v", rows, groups)
	}

	seedTestRows(t, db, [][2]int64{{5, 99}})
	body = callDispatch(t, s1, buildAggReq('Q', secondary, 1, 0, math.MinInt64, math.MaxInt64, specs))
	rows, groups = decodeAggResp(t, body, specs)
	if rows != 3 || len(groups) != 2 {
		t.Fatalf("s1 pinned snapshot leaked concurrent write: rows=%d groups=%+v", rows, groups)
	}
	callDispatch(t, s1, []byte{'A'})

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
		buildAggReq('q', secondary, 0, 0, 0, 10, nil),
		buildAggReq('q', primary, 1, 0, 0, 10, []aggSpecTest{{aggOpGroupKey, aggColBucket}}),
		buildAggReq('q', primary, 0, 0, 0, 10, []aggSpecTest{{aggOpSum, aggColBucket}}),
		buildAggReq('q', secondary, 0, 0, 0, 10, []aggSpecTest{{aggOpGroupKey, aggColBucket}}),
		buildAggReq('q', secondary, 0, scanFlagImplicitBegin, 0, 10, validSpec),
		buildAggReq('Q', secondary, 0, 0, 0, 10, validSpec),
		buildAggReq('q', 9, 0, 0, 0, 10, validSpec),
		buildAggReq('q', secondary, 2, 0, 0, 10, validSpec),
		buildAggReq('q', secondary, 0, 0, 0, 10, []aggSpecTest{{99, aggColID}}),
		buildAggReq('q', secondary, 0, 0, 0, 10, []aggSpecTest{{aggOpSum, aggColNone}}),
		{'U', 1, 2, 3},
		{'U', 99, 0, 0, 0, 0, 0, 0, 0},
	}
	for i, req := range badReqs {
		if _, err := s.dispatch(req, s.out[:frameHeaderLen]); err == nil {
			t.Fatalf("case %d: expected error for malformed agg request", i)
		}
	}
}

func TestAgg_ParallelOneshotParitySkewedAndConcurrentRace(t *testing.T) {
	db := openAggTestDB(t)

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

	for _, rng := range [][2]int64{
		{math.MinInt64, math.MaxInt64},
		{-75, 75},
		{-1000000, -1000000},
		{0, 3},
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

func TestAgg_InterleavedWithOpenMultiPageCursor(t *testing.T) {
	db := openAggTestDB(t)
	// Seed 1000 rows in buckets 0..19 (50 rows per bucket).
	rows := make([][2]int64, 1000)
	for i := 0; i < 1000; i++ {
		rows[i] = [2]int64{int64(i), int64(i % 20)}
	}
	seedTestRows(t, db, rows)

	s := &conn{db: db, out: make([]byte, frameHeaderLen, 65536), tmp: make([]byte, 0, 512)}
	callDispatch(t, s, []byte("Bbench"))
	defer func() { _ = s.finish(false) }()

	// Open a bounded multi-page secondary scan over buckets [0..14] = 750 rows (>512 first-page limit).
	var openReq [19]byte
	openReq[0] = 'R'
	openReq[1] = secondary
	le.PutUint64(openReq[2:10], 0)
	le.PutUint64(openReq[10:18], 14)
	openReq[18] = scanFlagOmitPayload
	body := callDispatch(t, s, openReq[:])
	cid := le.Uint64(body[0:8])
	flags := le.Uint32(body[8:12])
	n1 := int(flags & 0x7fffffff)
	terminal := (flags >> 31) != 0
	if cid == 0 || terminal || n1 == 0 || n1 >= 750 {
		t.Fatalf("expected multi-page cursor: cid=%d terminal=%v n1=%d", cid, terminal, n1)
	}

	// Interleave primary-index AND secondary-index 'Q' aggregates with DIFFERENT bounds!
	// If execAgg mutates connection-shared startBuf/endBuf, the outer cursor's upper bound gets corrupted.
	primSpecs := []aggSpecTest{{aggOpCount, aggColNone}, {aggOpSum, aggColID}}
	aggBody := callDispatch(t, s, buildAggReq('Q', primary, 0, 0, 10, 19, primSpecs))
	aRows, aGroups := decodeAggResp(t, aggBody, primSpecs)
	if aRows != 10 || aGroups[0][0].v64 != 10 || aGroups[0][1].sumBig.Cmp(big.NewInt(145)) != 0 {
		t.Fatalf("interleaved primary agg mismatch: rows=%d groups=%+v", aRows, aGroups)
	}
	secSpecs := []aggSpecTest{{aggOpGroupKey, aggColBucket}, {aggOpCount, aggColNone}}
	aggBody2 := callDispatch(t, s, buildAggReq('Q', secondary, 1, 0, 18, 19, secSpecs))
	aRows2, aGroups2 := decodeAggResp(t, aggBody2, secSpecs)
	if aRows2 != 100 || len(aGroups2) != 2 {
		t.Fatalf("interleaved secondary agg mismatch: rows=%d groups=%d", aRows2, len(aGroups2))
	}

	// Drain remaining pages of the outer cursor and verify exact row count (750) and bounds (bucket <= 14).
	total := n1
	off := 12
	for i := 0; i < n1; i++ {
		b := int64(le.Uint64(body[off+8 : off+16]))
		if b < 0 || b > 14 {
			t.Fatalf("page 1 out-of-bounds bucket=%d", b)
		}
		off += 16
	}
	for !terminal {
		var nextReq [9]byte
		nextReq[0] = 'N'
		le.PutUint64(nextReq[1:9], cid)
		body = callDispatch(t, s, nextReq[:])
		flags = le.Uint32(body[0:4])
		n := int(flags & 0x7fffffff)
		terminal = (flags >> 31) != 0
		off = 4
		for i := 0; i < n; i++ {
			b := int64(le.Uint64(body[off+8 : off+16]))
			if b < 0 || b > 14 {
				t.Fatalf("subsequent page out-of-bounds bucket=%d (startBuf/endBuf corrupted!)", b)
			}
			off += 16
		}
		total += n
	}
	if total != 750 {
		t.Fatalf("outer multi-page cursor truncated/corrupted: got %d rows want 750", total)
	}
}

func TestAgg_PaginatedHighCardinality(t *testing.T) {
	// Part A: Tiny page cap (160 B) testing multi-page 'Q' (with RYW), 'q' (parallel overflow fallback),
	// exact group & rows_scanned parity, and early 'X' close cleanup.
	t.Run("SmallPageCap_RYW_ParallelFallback_EarlyClose", func(t *testing.T) {
		origCap := aggPageMaxBytes
		aggPageMaxBytes = 160
		t.Cleanup(func() { aggPageMaxBytes = origCap })

		db := openAggTestDB(t)
		rows := make([][2]int64, 0, 300)
		for b := int64(-20); b < 30; b++ {
			for k := int64(0); k < 5; k++ {
				rows = append(rows, [2]int64{(b+100)*10 + k, b})
			}
		}
		seedTestRows(t, db, rows)

		specs := []aggSpecTest{
			{aggOpGroupKey, aggColBucket},
			{aggOpCount, aggColNone},
			{aggOpSum, aggColID},
			{aggOpMin, aggColID},
			{aggOpMax, aggColID},
		}

		// One-shot 'q' (triggers parallel overflow -> seamless paginated fallback on pinned snap).
		s1 := &conn{db: db, out: make([]byte, frameHeaderLen, 4096), tmp: make([]byte, 0, 512)}
		qRows, qGroups, qPages := drainAggPages(t, s1, buildAggReq('q', secondary, 1, 0, math.MinInt64, math.MaxInt64, specs), specs)
		if qPages < 10 {
			t.Fatalf("expected >=10 pages with 160B cap, got %d", qPages)
		}
		if qRows != 250 || len(qGroups) != 50 {
			t.Fatalf("paginated 'q' mismatch: rows=%d groups=%d", qRows, len(qGroups))
		}
		if s1.cursorCount != 0 {
			t.Fatalf("expected 0 open cursors after draining 'q', got %d", s1.cursorCount)
		}
		for i, g := range qGroups {
			wantB := int64(-20 + i)
			baseID := (wantB + 100) * 10
			wantSum := 5*baseID + 10
			if g[0].v64 != wantB || g[1].v64 != 5 || g[2].sumBig.Cmp(big.NewInt(wantSum)) != 0 ||
				g[3].v64 != baseID || g[4].v64 != baseID+4 {
				t.Fatalf("group %d mismatch: got %+v want bucket=%d", i, g, wantB)
			}
		}

		// In-txn 'Q' with staged RYW (insert new bucket 999, delete 1 row from bucket 0).
		callDispatch(t, s1, []byte("Bbench"))
		if err := s1.mut(1, 99999, 999, []byte("ryw")); err != nil {
			t.Fatal(err)
		}
		if err := s1.mut(3, 1000, 0, nil); err != nil {
			t.Fatal(err)
		}
		txRows, txGroups, txPages := drainAggPages(t, s1, buildAggReq('Q', secondary, 1, 0, math.MinInt64, math.MaxInt64, specs), specs)
		if txPages < 10 || txRows != 250 || len(txGroups) != 51 {
			t.Fatalf("paginated RYW 'Q' mismatch: pages=%d rows=%d groups=%d", txPages, txRows, len(txGroups))
		}
		if txGroups[20][0].v64 != 0 || txGroups[20][1].v64 != 4 {
			t.Fatalf("RYW deleted row still present in bucket 0: %+v", txGroups[20])
		}
		if txGroups[50][0].v64 != 999 || txGroups[50][1].v64 != 1 || txGroups[50][2].sumBig.Cmp(big.NewInt(99999)) != 0 {
			t.Fatalf("RYW inserted bucket 999 mismatch: %+v", txGroups[50])
		}
		callDispatch(t, s1, []byte{'A'})

		// Early 'X' close on page 1 (simulating LIMIT 1) must release cursor + pinned snapshot cleanly.
		body := callDispatch(t, s1, buildAggReq('q', secondary, 1, 0, math.MinInt64, math.MaxInt64, specs))
		cid, _, _ := decodeAggPageResp(t, body, specs)
		if cid == 0 {
			t.Fatal("expected non-terminal cursor on page 1")
		}
		if s1.cursorCount != 1 {
			t.Fatalf("expected 1 open agg cursor, got %d", s1.cursorCount)
		}
		// 'N' must reject an agg cursor.
		var badN [9]byte
		badN[0] = 'N'
		le.PutUint64(badN[1:9], cid)
		if _, err := s1.dispatch(badN[:], s1.out[:frameHeaderLen]); err == nil {
			t.Fatal("expected 'N' to reject agg cursor")
		}
		var closeReq [9]byte
		closeReq[0] = 'X'
		le.PutUint64(closeReq[1:9], cid)
		callDispatch(t, s1, closeReq[:])
		if s1.cursorCount != 0 {
			t.Fatalf("expected 0 open cursors after 'X', got %d", s1.cursorCount)
		}
	})

	// Part B: Real 250,000 distinct buckets with production 2 MiB page cap (exceeds single 4 MiB frame).
	t.Run("Real250kDistinctBuckets", func(t *testing.T) {
		db := openAggTestDB(t)
		const nBuckets = 250000
		sSeed := &conn{db: db, out: make([]byte, frameHeaderLen, 4096), tmp: make([]byte, 0, 512)}
		payload := []byte("p")
		for start := 0; start < nBuckets; start += 5000 {
			end := min(nBuckets, start+5000)
			if err := sSeed.beginBenchTxn(); err != nil {
				t.Fatal(err)
			}
			for i := start; i < end; i++ {
				if err := sSeed.mut(1, int64(i), int64(i), payload); err != nil {
					t.Fatal(err)
				}
			}
			if err := sSeed.finish(true); err != nil {
				t.Fatal(err)
			}
		}

		specs := []aggSpecTest{
			{aggOpGroupKey, aggColBucket},
			{aggOpCount, aggColNone},
			{aggOpSum, aggColID},
			{aggOpMin, aggColID},
			{aggOpMax, aggColID},
		}
		// 250,000 * 53B = 13.25 MiB (> 4 MiB maxFrame) -> must paginate cleanly across ~7 pages!
		s := &conn{db: db, out: make([]byte, frameHeaderLen, 4096), tmp: make([]byte, 0, 512)}
		totalRows, groups, pages := drainAggPages(t, s, buildAggReq('q', secondary, 1, 0, math.MinInt64, math.MaxInt64, specs), specs)
		if pages < 4 {
			t.Fatalf("expected multi-page (>4 pages) for 250k distinct buckets, got %d", pages)
		}
		if totalRows != nBuckets || len(groups) != nBuckets {
			t.Fatalf("250k distinct buckets mismatch: rows=%d groups=%d", totalRows, len(groups))
		}
		if groups[0][0].v64 != 0 || groups[nBuckets-1][0].v64 != nBuckets-1 ||
			groups[nBuckets-1][2].sumBig.Cmp(big.NewInt(nBuckets-1)) != 0 {
			t.Fatalf("250k boundary group mismatch: first=%+v last=%+v", groups[0], groups[nBuckets-1])
		}
		if s.cursorCount != 0 {
			t.Fatalf("expected 0 open cursors after 250k drain, got %d", s.cursorCount)
		}
	})
}
