package main

import (
	"encoding/binary"
	"fmt"
	"math"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
)

func buildF4QueryOpenReq(handle uint32, flags byte, projCols []uint16, preds []byte, numPreds uint16, orders []byte, numOrders uint16, limit, offset int64, vecTail []byte) []byte {
	req := []byte{collOpPrefix, collSubQueryOpen}
	req = le.AppendUint32(req, handle)
	req = append(req, flags)
	req = le.AppendUint16(req, uint16(len(projCols)))
	for _, ci := range projCols {
		req = le.AppendUint16(req, ci)
	}
	req = le.AppendUint16(req, numPreds)
	req = append(req, preds...)
	req = le.AppendUint16(req, numOrders)
	req = append(req, orders...)
	req = le.AppendUint64(req, uint64(limit))
	req = le.AppendUint64(req, uint64(offset))
	req = append(req, vecTail...)
	return req
}

func appendF4IntPred(dst []byte, colIdx uint16, op byte, val int64) []byte {
	dst = le.AppendUint16(dst, colIdx)
	dst = appendU16Str(dst, "")
	dst = append(dst, op, collLitInt64)
	dst = le.AppendUint64(dst, uint64(val))
	return dst
}

func appendF4TextPred(dst []byte, colIdx uint16, op byte, val string) []byte {
	dst = le.AppendUint16(dst, colIdx)
	dst = appendU16Str(dst, "")
	dst = append(dst, op, collLitText)
	dst = appendU32Bytes(dst, []byte(val))
	return dst
}

func parseRouteNameFromQueryOpen(t *testing.T, resp []byte) (string, []byte) {
	t.Helper()
	if len(resp) < 2 {
		t.Fatalf("short query_open resp: %d", len(resp))
	}
	n := int(le.Uint16(resp[:2]))
	if len(resp) < 2+n {
		t.Fatalf("truncated route name: %d < %d", len(resp), 2+n)
	}
	return string(resp[2 : 2+n]), resp[2+n:]
}

func TestF4_PKRangeRouteAndRangedUpdateExactness(t *testing.T) {
	dir := t.TempDir()
	owner, closeOwner := openTestOwner(t, dir)
	defer closeOwner()
	tc, closeClient := startOwnerClient(t, owner)
	defer closeClient()

	// 1. int8 PK range EXPLAIN + SELECT + ranged UPDATE exactness.
	cols := []testColSpec{
		{name: "id", typ: colTypeInt8, notNull: true},
		{name: "val", typ: colTypeInt8, notNull: true},
		{name: "note", typ: colTypeText, notNull: true},
	}
	openResp := tc.mustCall(buildOpenReq(testOpenReq{
		flags:  collFlagWrite,
		store:  "f4_pk_int8",
		engine: wireEngineRow,
		pkIdx:  0,
		cols:   cols,
	}))
	handle := le.Uint32(openResp[:4])

	mut := []byte{collOpPrefix, collSubMutBatch}
	mut = le.AppendUint32(mut, handle)
	mut = append(mut, 0)
	mut = le.AppendUint32(mut, 100)
	for i := int64(1); i <= 100; i++ {
		mut = append(mut, collMutInsert)
		mut = encodeTestRow(mut, cols, []testCell{
			{i64: i},
			{i64: i * 10},
			{str: fmt.Sprintf("row-%03d", i)},
		})
	}
	tc.mustCall(mut)
	tc.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1})

	// EXPLAIN WHERE id >= 20 AND id < 35 -> must route to collection_pk_range!
	var preds []byte
	preds = appendF4IntPred(preds, 0, collPredGte, 20)
	preds = appendF4IntPred(preds, 0, collPredLt, 35)
	expResp := tc.mustCall(buildF4QueryOpenReq(handle, collQueryFlagExplainOnly, []uint16{0, 1}, preds, 2, nil, 0, -1, 0, nil))
	route, _ := parseRouteNameFromQueryOpen(t, expResp)
	if route != "collection_pk_range" {
		t.Fatalf("int8 PK range EXPLAIN route = %q, want %q", route, "collection_pk_range")
	}

	// Execute SELECT WHERE id >= 20 AND id < 35 ORDER BY id DESC
	var ord []byte
	ord = le.AppendUint16(ord, 0)
	ord = appendU16Str(ord, "")
	ord = append(ord, 0x01) // DESC
	qResp := tc.mustCall(buildF4QueryOpenReq(handle, 0, []uint16{0, 1, 2}, preds, 2, ord, 1, -1, 0, nil))
	route, rest := parseRouteNameFromQueryOpen(t, qResp)
	if route != "collection_pk_range" {
		t.Fatalf("int8 PK range exec route = %q, want %q", route, "collection_pk_range")
	}
	_ = le.Uint64(rest[:8]) // cursorID
	hdr := le.Uint32(rest[8:12])
	nRows := int(hdr & 0x7fffffff)
	if nRows != 15 {
		t.Fatalf("int8 PK range returned %d rows, want 15", nRows)
	}
	p := rest[12:]
	outTypes := []byte{colTypeInt8, colTypeInt8, colTypeText}
	var fetched [][]testCell
	for i := 0; i < nRows; i++ {
		var row []testCell
		row, p = decodeTestRow(t, p, outTypes)
		wantID := int64(34 - i)
		if row[0].i64 != wantID || row[1].i64 != wantID*10 {
			t.Fatalf("row[%d] = (%d, %d), want (%d, %d)", i, row[0].i64, row[1].i64, wantID, wantID*10)
		}
		fetched = append(fetched, row)
	}

	// Ranged UPDATE exactness: update val = val + 1 for every fetched row in [20, 35).
	upd := []byte{collOpPrefix, collSubMutBatch}
	upd = le.AppendUint32(upd, handle)
	upd = append(upd, 0)
	upd = le.AppendUint32(upd, uint32(len(fetched)))
	for _, row := range fetched {
		upd = append(upd, collMutUpdate)
		upd = encodePKCell(upd, colTypeInt8, row[0])
		upd = le.AppendUint64(upd, 1<<1)
		upd = encodeTestRow(upd, cols, []testCell{
			row[0],
			{i64: row[1].i64 + 1},
			row[2],
		})
	}
	tc.mustCall(upd)
	tc.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1})

	// Verify exactness across all 100 rows: [20,35) incremented once, outside untouched.
	for i := int64(1); i <= 100; i++ {
		getReq := []byte{collOpPrefix, collSubGet}
		getReq = le.AppendUint32(getReq, handle)
		getReq = append(getReq, 0)
		getReq = encodePKCell(getReq, colTypeInt8, testCell{i64: i})
		getReq = le.AppendUint64(getReq, 0)
		gResp := tc.mustCall(getReq)
		if gResp[0] != 1 {
			t.Fatalf("id=%d missing after ranged update", i)
		}
		row, _ := decodeTestRow(t, gResp[1:], outTypes)
		wantVal := i * 10
		if i >= 20 && i < 35 {
			wantVal++
		}
		if row[1].i64 != wantVal {
			t.Fatalf("id=%d val=%d want %d", i, row[1].i64, wantVal)
		}
	}

	// 2. int4 PK range EXPLAIN
	cols4 := []testColSpec{
		{name: "id", typ: colTypeInt4, notNull: true},
		{name: "v", typ: colTypeInt8, notNull: true},
	}
	h4 := le.Uint32(tc.mustCall(buildOpenReq(testOpenReq{
		flags:  collFlagWrite,
		store:  "f4_pk_int4",
		engine: wireEngineRow,
		pkIdx:  0,
		cols:   cols4,
	}))[:4])
	var preds4 []byte
	preds4 = appendF4IntPred(preds4, 0, collPredGt, -10)
	preds4 = appendF4IntPred(preds4, 0, collPredLte, 10)
	r4, _ := parseRouteNameFromQueryOpen(t, tc.mustCall(buildF4QueryOpenReq(h4, collQueryFlagExplainOnly, []uint16{0, 1}, preds4, 2, nil, 0, -1, 0, nil)))
	if r4 != "collection_pk_range" {
		t.Fatalf("int4 PK range EXPLAIN route = %q, want %q", r4, "collection_pk_range")
	}

	// 3. text PK range EXPLAIN
	colsTxt := []testColSpec{
		{name: "k", typ: colTypeText, notNull: true},
		{name: "v", typ: colTypeInt8, notNull: true},
	}
	hTxt := le.Uint32(tc.mustCall(buildOpenReq(testOpenReq{
		flags:  collFlagWrite,
		store:  "f4_pk_text",
		engine: wireEngineRow,
		pkIdx:  0,
		cols:   colsTxt,
	}))[:4])
	var predsTxt []byte
	predsTxt = appendF4TextPred(predsTxt, 0, collPredGte, "b")
	predsTxt = appendF4TextPred(predsTxt, 0, collPredLt, "e")
	rTxt, _ := parseRouteNameFromQueryOpen(t, tc.mustCall(buildF4QueryOpenReq(hTxt, collQueryFlagExplainOnly, []uint16{0, 1}, predsTxt, 2, nil, 0, -1, 0, nil)))
	if rTxt != "collection_pk_range" {
		t.Fatalf("text PK range EXPLAIN route = %q, want %q", rTxt, "collection_pk_range")
	}
}

func TestF4_EngineVectorNonDuplicatedStorageAndLifecycle(t *testing.T) {
	dir := t.TempDir()
	owner, closeOwner := openTestOwner(t, dir)
	defer closeOwner()
	tc, closeClient := startOwnerClient(t, owner)
	defer closeClient()

	cols := []testColSpec{
		{name: "id", typ: colTypeInt8, notNull: true},
		{name: "cat", typ: colTypeText, notNull: true},
		{name: "emb", typ: colTypeFloat4Array, notNull: true},
	}
	openResp := tc.mustCall(buildOpenReq(testOpenReq{
		flags:        collFlagWrite,
		store:        "f4_vec",
		engine:       wireEngineVector,
		pkIdx:        0,
		indexesOpt:   "cat",
		vectorCol:    "emb",
		vectorDim:    4,
		vectorMetric: "cosine",
		cols:         cols,
	}))
	handle := le.Uint32(openResp[:4])

	// Check collection metadata: EngineVector must use non-duplicated column-shredded storage!
	col, err := owner.colMgr.OpenCollection("f4_vec")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	meta := col.Meta()
	if meta.Options.PrimaryLayout != collections.PrimaryLayoutColumnShredded {
		t.Fatalf("EngineVector PrimaryLayout = %q, want %q", meta.Options.PrimaryLayout, collections.PrimaryLayoutColumnShredded)
	}
	if meta.Options.ColumnStore == nil || meta.Options.ColumnStore.RetainedPayload != collections.ColumnRetainedPayloadNonColumn {
		t.Fatalf("EngineVector ColumnStore.RetainedPayload = %+v, want %q", meta.Options.ColumnStore, collections.ColumnRetainedPayloadNonColumn)
	}

	// Insert rows
	vecs := [][]float32{
		{1, 0, 0, 0},
		{0, 1, 0, 0},
		{0.7, 0.7, 0, 0},
		{0, 0, 1, 0},
	}
	mut := []byte{collOpPrefix, collSubMutBatch}
	mut = le.AppendUint32(mut, handle)
	mut = append(mut, 0)
	mut = le.AppendUint32(mut, uint32(len(vecs)))
	for i, v := range vecs {
		mut = append(mut, collMutInsert)
		mut = encodeTestRow(mut, cols, []testCell{
			{i64: int64(i + 1)},
			{str: fmt.Sprintf("c%d", i%2)},
			{vec: v},
		})
	}
	tc.mustCall(mut)
	tc.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1})

	checkEmb := func(stage string, id int64, wantCat string, wantVec []float32) {
		t.Helper()
		getReq := []byte{collOpPrefix, collSubGet}
		getReq = le.AppendUint32(getReq, handle)
		getReq = append(getReq, 0)
		getReq = encodePKCell(getReq, colTypeInt8, testCell{i64: id})
		getReq = le.AppendUint64(getReq, 0)
		gResp := tc.mustCall(getReq)
		if gResp[0] != 1 {
			t.Fatalf("%s: id=%d missing", stage, id)
		}
		row, _ := decodeTestRow(t, gResp[1:], []byte{colTypeInt8, colTypeText, colTypeFloat4Array})
		if row[1].str != wantCat {
			t.Fatalf("%s: id=%d cat=%q want %q", stage, id, row[1].str, wantCat)
		}
		if len(row[2].vec) != len(wantVec) {
			t.Fatalf("%s: id=%d vec len=%d want %d", stage, id, len(row[2].vec), len(wantVec))
		}
		for k := range wantVec {
			if math.Abs(float64(row[2].vec[k]-wantVec[k])) > 1e-5 {
				t.Fatalf("%s: id=%d vec[%d]=%v want %v", stage, id, k, row[2].vec[k], wantVec[k])
			}
		}
	}

	// 1. Before RebuildVectorIndex
	checkEmb("before_rebuild", 1, "c0", vecs[0])
	checkEmb("before_rebuild", 3, "c0", vecs[2])

	// 2. Explicit rebuild via collSubRebuildVector (opcode 8)
	rbReq := []byte{collOpPrefix, 8}
	rbReq = le.AppendUint32(rbReq, handle)
	tc.mustCall(rbReq)

	// 3. After RebuildVectorIndex + ColumnAssetGC
	checkEmb("after_rebuild", 1, "c0", vecs[0])
	checkEmb("after_rebuild", 3, "c0", vecs[2])

	// 4. UPDATE non-vector column (cat) -> emb must be preserved!
	updNonVec := []byte{collOpPrefix, collSubMutBatch}
	updNonVec = le.AppendUint32(updNonVec, handle)
	updNonVec = append(updNonVec, 0)
	updNonVec = le.AppendUint32(updNonVec, 1)
	updNonVec = append(updNonVec, collMutUpdate)
	updNonVec = encodePKCell(updNonVec, colTypeInt8, testCell{i64: 1})
	updNonVec = le.AppendUint64(updNonVec, 1<<1)
	updNonVec = encodeTestRow(updNonVec, cols, []testCell{
		{i64: 1},
		{str: "updated_cat"},
		{vec: vecs[0]},
	})
	tc.mustCall(updNonVec)
	tc.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1})
	checkEmb("after_nonvec_update", 1, "updated_cat", vecs[0])

	// 5. UPDATE vector column (emb) -> new emb must be read back!
	newVec := []float32{0, 0, 0, 1}
	updVec := []byte{collOpPrefix, collSubMutBatch}
	updVec = le.AppendUint32(updVec, handle)
	updVec = append(updVec, 0)
	updVec = le.AppendUint32(updVec, 1)
	updVec = append(updVec, collMutUpdate)
	updVec = encodePKCell(updVec, colTypeInt8, testCell{i64: 2})
	updVec = le.AppendUint64(updVec, 1<<2)
	updVec = encodeTestRow(updVec, cols, []testCell{
		{i64: 2},
		{str: "c1"},
		{vec: newVec},
	})
	tc.mustCall(updVec)
	tc.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1})
	checkEmb("after_vec_update", 2, "c1", newVec)

	// 6. Filtered ANN query returning only (id, score) must succeed without decoding emb!
	var fPreds []byte
	fPreds = appendF4TextPred(fPreds, 1, collPredEq, "c1")
	var vecTail []byte
	vecTail = le.AppendUint16(vecTail, 2) // emb colIdx
	vecTail = appendU16Str(vecTail, "cosine")
	vecTail = le.AppendUint32(vecTail, 2) // topK
	vecTail = le.AppendUint32(vecTail, 4) // dim
	for _, f := range newVec {
		vecTail = binary.LittleEndian.AppendUint32(vecTail, math.Float32bits(f))
	}
	vResp := tc.mustCall(buildF4QueryOpenReq(handle, collQueryFlagIsVector, []uint16{0, collColScore}, fPreds, 1, nil, 0, 2, 0, vecTail))
	vRoute, vRest := parseRouteNameFromQueryOpen(t, vResp)
	if vRoute != "collection_vector_filtered_ann" {
		t.Fatalf("filtered ANN route = %q, want collection_vector_filtered_ann", vRoute)
	}
	vhdr := le.Uint32(vRest[8:12])
	vn := int(vhdr & 0x7fffffff)
	if vn < 1 {
		t.Fatalf("filtered ANN returned %d rows, want >= 1", vn)
	}
	firstRow, _ := decodeTestRow(t, vRest[12:], []byte{colTypeInt8, colTypeFloat8})
	if firstRow[0].i64 != 2 || math.Abs(firstRow[1].f64) > 1e-5 {
		t.Fatalf("filtered ANN top-1 = (%d, %v), want (2, ~0)", firstRow[0].i64, firstRow[1].f64)
	}
}

func TestF4_Vector6kFilteredRecallAndParallelRace(t *testing.T) {
	dir := t.TempDir()
	owner, closeOwner := openTestOwner(t, dir)
	defer closeOwner()
	tc, closeClient := startOwnerClient(t, owner)
	defer closeClient()

	const (
		N    = 6000
		dim  = 32
		cats = 10
	)
	cols := []testColSpec{
		{name: "id", typ: colTypeInt8, notNull: true},
		{name: "cat", typ: colTypeText, notNull: true},
		{name: "emb", typ: colTypeFloat4Array, notNull: true},
	}
	h := le.Uint32(tc.mustCall(buildOpenReq(testOpenReq{
		flags:        collFlagWrite,
		store:        "f4_vec6k",
		engine:       wireEngineVector,
		pkIdx:        0,
		indexesOpt:   "cat",
		vectorCol:    "emb",
		vectorDim:    dim,
		vectorMetric: "cosine",
		cols:         cols,
	}))[:4])

	// Deterministic pseudo-random unit vectors (LCG so no extra imports needed).
	var seed uint64 = 123456789
	nextF32 := func() float32 {
		seed = seed*6364136223846793005 + 1442695040888963407
		return float32(int64(seed>>33))/float32(1<<30) - 1.0
	}
	makeUnitVec := func() []float32 {
		v := make([]float32, dim)
		var norm float64
		for d := 0; d < dim; d++ {
			f := nextF32()
			v[d] = f
			norm += float64(f) * float64(f)
		}
		inv := float32(1.0 / math.Sqrt(norm))
		for d := 0; d < dim; d++ {
			v[d] *= inv
		}
		return v
	}

	vecs := make([][]float32, N)
	const batch = 1000
	for start := 0; start < N; start += batch {
		end := start + batch
		if end > N {
			end = N
		}
		mut := []byte{collOpPrefix, collSubMutBatch}
		mut = le.AppendUint32(mut, h)
		mut = append(mut, 0)
		mut = le.AppendUint32(mut, uint32(end-start))
		for i := start; i < end; i++ {
			v := makeUnitVec()
			vecs[i] = v
			mut = append(mut, collMutInsert)
			mut = encodeTestRow(mut, cols, []testCell{
				{i64: int64(i + 1)},
				{str: fmt.Sprintf("c%d", i%cats)},
				{vec: v},
			})
		}
		tc.mustCall(mut)
		tc.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1})
	}

	// Build vector index explicitly via collSubRebuildVector + ColumnAssetGC.
	rbReq := []byte{collOpPrefix, collSubRebuildVector}
	rbReq = le.AppendUint32(rbReq, h)
	tc.mustCall(rbReq)

	// Measure filtered ANN recall@10 over 10 queries at 10% selectivity (600 candidates).
	const numQ = 10
	hits := 0
	for q := 0; q < numQ; q++ {
		qv := makeUnitVec()
		type cand struct {
			id  int64
			sim float64
		}
		cands := make([]cand, 0, N/cats)
		for i := 0; i < N; i += cats {
			var dot float64
			for d := 0; d < dim; d++ {
				dot += float64(vecs[i][d]) * float64(qv[d])
			}
			cands = append(cands, cand{id: int64(i + 1), sim: dot})
		}
		for i := 0; i < 10; i++ {
			best := i
			for j := i + 1; j < len(cands); j++ {
				if cands[j].sim > cands[best].sim {
					best = j
				}
			}
			cands[i], cands[best] = cands[best], cands[i]
		}
		gt := make(map[int64]bool, 10)
		for k := 0; k < 10; k++ {
			gt[cands[k].id] = true
		}

		var fPreds []byte
		fPreds = appendF4TextPred(fPreds, 1, collPredEq, "c0")
		var vecTail []byte
		vecTail = le.AppendUint16(vecTail, 2)
		vecTail = appendU16Str(vecTail, "cosine")
		vecTail = le.AppendUint32(vecTail, 10)
		vecTail = le.AppendUint32(vecTail, dim)
		for _, f := range qv {
			vecTail = binary.LittleEndian.AppendUint32(vecTail, math.Float32bits(f))
		}
		vResp := tc.mustCall(buildF4QueryOpenReq(h, collQueryFlagIsVector, []uint16{0, collColScore}, fPreds, 1, nil, 0, 10, 0, vecTail))
		_, vRest := parseRouteNameFromQueryOpen(t, vResp)
		vn := int(le.Uint32(vRest[8:12]) & 0x7fffffff)
		if vn != 10 {
			t.Fatalf("q=%d returned %d rows, want 10", q, vn)
		}
		p := vRest[12:]
		for i := 0; i < vn; i++ {
			var row []testCell
			row, p = decodeTestRow(t, p, []byte{colTypeInt8, colTypeFloat8})
			if gt[row[0].i64] {
				hits++
			}
		}
	}
	recall := float64(hits) / float64(numQ*10)
	if recall < 0.95 {
		t.Fatalf("6k EngineVector filtered ANN recall@10 = %.3f, want >= 0.95", recall)
	}
}
