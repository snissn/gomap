package main

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
)

func TestCollectionReviewFixes_RYWAutocommitHoleClosed(t *testing.T) {
	dir := t.TempDir()
	owner, cleanup := openTestOwner(t, dir)
	defer cleanup()
	tc, closeClient := startOwnerClient(t, owner)
	defer closeClient()

	cols := []testColSpec{
		{name: "id", typ: colTypeInt8, notNull: true},
		{name: "name", typ: colTypeText, notNull: true},
	}
	h := le.Uint32(tc.mustCall(buildOpenReq(testOpenReq{
		flags:  collFlagWrite,
		store:  "ryw_do_block",
		engine: wireEngineRow,
		pkIdx:  0,
		cols:   cols,
	}))[:4])

	// Seed rows 1 and 2.
	ins := []byte{collOpPrefix, collSubMutBatch}
	ins = le.AppendUint32(ins, h)
	ins = append(ins, 0)
	ins = le.AppendUint32(ins, 2)
	ins = append(ins, collMutInsert)
	ins = encodeTestRow(ins, cols, []testCell{{i64: 1}, {str: "one"}})
	ins = append(ins, collMutInsert)
	ins = encodeTestRow(ins, cols, []testCell{{i64: 2}, {str: "two"}})
	tc.mustCall(ins)
	tc.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1})

	stageInsert3 := func() {
		ins3 := []byte{collOpPrefix, collSubMutBatch}
		ins3 = le.AppendUint32(ins3, h)
		ins3 = append(ins3, 0) // non-explicit (DO $$)
		ins3 = le.AppendUint32(ins3, 1)
		ins3 = append(ins3, collMutInsert)
		ins3 = encodeTestRow(ins3, cols, []testCell{{i64: 3}, {str: "three"}})
		tc.mustCall(ins3)
	}

	// 1. Plain GET (flags=0) with staged writes MUST fail closed with ERR_RYW!
	stageInsert3()
	gPlain := []byte{collOpPrefix, collSubGet}
	gPlain = le.AppendUint32(gPlain, h)
	gPlain = append(gPlain, 0)
	gPlain = le.AppendUint64(gPlain, 1)
	gPlain = le.AppendUint64(gPlain, 0)
	if _, err := tc.call(gPlain); err == nil || !strings.Contains(err.Error(), "ERR_RYW") {
		t.Fatalf("expected ERR_RYW on plain autocommit GET with staged writes, got %v", err)
	}

	// 2. GET with collFlagDeleteReturning for already-staged PK (3) MUST fail with ERR_RYW!
	stageInsert3()
	gStagedPK := []byte{collOpPrefix, collSubGet}
	gStagedPK = le.AppendUint32(gStagedPK, h)
	gStagedPK = append(gStagedPK, collFlagDeleteReturning)
	gStagedPK = le.AppendUint64(gStagedPK, 3)
	gStagedPK = le.AppendUint64(gStagedPK, 0)
	if _, err := tc.call(gStagedPK); err == nil || !strings.Contains(err.Error(), "ERR_RYW") {
		t.Fatalf("expected ERR_RYW on DELETE_RETURNING GET for already-staged PK, got %v", err)
	}

	// 3. GET with collFlagDeleteReturning + collFlagExplicitTxn MUST fail with ERR_RYW!
	stageInsert3()
	gExplicit := []byte{collOpPrefix, collSubGet}
	gExplicit = le.AppendUint32(gExplicit, h)
	gExplicit = append(gExplicit, collFlagDeleteReturning|collFlagExplicitTxn)
	gExplicit = le.AppendUint64(gExplicit, 1)
	gExplicit = le.AppendUint64(gExplicit, 0)
	if _, err := tc.call(gExplicit); err == nil || !strings.Contains(err.Error(), "ERR_RYW") {
		t.Fatalf("expected ERR_RYW on explicit DELETE_RETURNING GET, got %v", err)
	}

	// 4. GET with collFlagDeleteReturning (non-explicit) for unstaged PK (2) MUST succeed!
	stageInsert3()
	gUnstaged := []byte{collOpPrefix, collSubGet}
	gUnstaged = le.AppendUint32(gUnstaged, h)
	gUnstaged = append(gUnstaged, collFlagDeleteReturning)
	gUnstaged = le.AppendUint64(gUnstaged, 2)
	gUnstaged = le.AppendUint64(gUnstaged, 0)
	resp := tc.mustCall(gUnstaged)
	if len(resp) < 1 || resp[0] != 1 {
		t.Fatalf("expected row 2 found with DELETE_RETURNING flag")
	}
	tc.mustCall([]byte{collOpPrefix, collSubTxnEnd, 0})
}

func TestCollectionReviewFixes_NoCreateOpenDoesNotPersist(t *testing.T) {
	dir := t.TempDir()
	owner, cleanup := openTestOwner(t, dir)
	defer cleanup()
	tc, closeClient := startOwnerClient(t, owner)
	defer closeClient()

	cols1 := []testColSpec{
		{name: "id", typ: colTypeInt8, notNull: true},
		{name: "a", typ: colTypeText},
	}
	// Open with collFlagNoCreate on non-existent store -> handle 0, nothing created.
	resp := tc.mustCall(buildOpenReq(testOpenReq{
		flags:  collFlagNoCreate,
		store:  "explain_only_store",
		engine: wireEngineRow,
		pkIdx:  0,
		cols:   cols1,
	}))
	if h := le.Uint32(resp[:4]); h != 0 {
		t.Fatalf("expected handle 0 for non-existent store with NO_CREATE, got %d", h)
	}

	// Now create with a DIFFERENT schema on the same store name -> must succeed without ERR_SCHEMA_DRIFT!
	cols2 := []testColSpec{
		{name: "id", typ: colTypeInt8, notNull: true},
		{name: "b", typ: colTypeInt4},
		{name: "c", typ: colTypeBool},
	}
	resp2 := tc.mustCall(buildOpenReq(testOpenReq{
		flags:  collFlagWrite,
		store:  "explain_only_store",
		engine: wireEngineRow,
		pkIdx:  0,
		cols:   cols2,
	}))
	if h := le.Uint32(resp2[:4]); h == 0 {
		t.Fatalf("expected non-zero handle after real create")
	}
}

func TestCollectionReviewFixes_JSONBNumberPrecision(t *testing.T) {
	dir := t.TempDir()
	owner, cleanup := openTestOwner(t, dir)
	defer cleanup()
	tc, closeClient := startOwnerClient(t, owner)
	defer closeClient()

	wantNum := "12345678901234567890.12345"
	wantJSON := `{"n":` + wantNum + `}`

	cases := []struct {
		name   string
		engine byte
		docFmt string
	}{
		{"doc_json", wireEngineDocument, "json"},
		{"doc_template_v1", wireEngineDocument, "template_v1"},
		{"row_engine", wireEngineRow, ""},
	}

	for _, tcCase := range cases {
		t.Run(tcCase.name, func(t *testing.T) {
			cols := []testColSpec{
				{name: "id", typ: colTypeInt8, notNull: true},
				{name: "tag", typ: colTypeText},
				{name: "doc", typ: colTypeJSONB},
			}
			h := le.Uint32(tc.mustCall(buildOpenReq(testOpenReq{
				flags:     collFlagWrite,
				store:     "jsonb_prec_" + tcCase.name,
				engine:    tcCase.engine,
				pkIdx:     0,
				docFormat: tcCase.docFmt,
				cols:      cols,
			}))[:4])

			ins := []byte{collOpPrefix, collSubMutBatch}
			ins = le.AppendUint32(ins, h)
			ins = append(ins, 0)
			ins = le.AppendUint32(ins, 1)
			ins = append(ins, collMutInsert)
			ins = encodeTestRow(ins, cols, []testCell{{i64: 1}, {str: "keep"}, {str: wantJSON}})
			tc.mustCall(ins)
			tc.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1})

			checkJSON := func(label, got string) {
				t.Helper()
				var obj map[string]json.RawMessage
				if err := json.Unmarshal([]byte(got), &obj); err != nil {
					t.Fatalf("%s: invalid json %q: %v", label, got, err)
				}
				if gotNum := string(bytes.TrimSpace(obj["n"])); gotNum != wantNum {
					t.Fatalf("%s: lost JSONB number precision: got %s, want %s (full=%s)", label, gotNum, wantNum, got)
				}
			}

			// 1. Point lookup (handleGet)
			g := []byte{collOpPrefix, collSubGet}
			g = le.AppendUint32(g, h)
			g = append(g, 0)
			g = le.AppendUint64(g, 1)
			g = le.AppendUint64(g, 0)
			gresp := tc.mustCall(g)
			if gresp[0] != 1 {
				t.Fatalf("point lookup missing row")
			}
			gcells, _ := decodeTestRow(t, gresp[1:], []byte{colTypeInt8, colTypeText, colTypeJSONB})
			checkJSON("handleGet", gcells[2].str)

			// 2. Unfiltered streaming scan (QUERY_OPEN)
			qAll := []byte{collOpPrefix, collSubQueryOpen}
			qAll = le.AppendUint32(qAll, h)
			qAll = append(qAll, 0)
			qAll = le.AppendUint16(qAll, 2)
			qAll = le.AppendUint16(qAll, 0)
			qAll = le.AppendUint16(qAll, 2)
			qAll = le.AppendUint16(qAll, 0) // 0 preds
			qAll = le.AppendUint16(qAll, 0) // 0 orders
			qAll = le.AppendUint64(qAll, ^uint64(0))
			qAll = le.AppendUint64(qAll, 0)
			qresp := tc.mustCall(qAll)
			rlen := int(le.Uint16(qresp[:2]))
			rest := qresp[2+rlen:]
			qcells, _ := decodeTestRow(t, rest[12:], []byte{colTypeInt8, colTypeJSONB})
			checkJSON("unfiltered scan", qcells[1].str)

			// 3. Filtered scan (QUERY_OPEN via cp.Execute: WHERE tag = "keep")
			qFilt := []byte{collOpPrefix, collSubQueryOpen}
			qFilt = le.AppendUint32(qFilt, h)
			qFilt = append(qFilt, 0)
			qFilt = le.AppendUint16(qFilt, 2)
			qFilt = le.AppendUint16(qFilt, 0)
			qFilt = le.AppendUint16(qFilt, 2)
			qFilt = le.AppendUint16(qFilt, 1) // 1 pred
			qFilt = le.AppendUint16(qFilt, 1) // col 1 (tag)
			qFilt = appendU16Str(qFilt, "")
			qFilt = append(qFilt, collPredEq, collLitText)
			qFilt = le.AppendUint32(qFilt, 4)
			qFilt = append(qFilt, "keep"...)
			qFilt = le.AppendUint16(qFilt, 0) // 0 orders
			qFilt = le.AppendUint64(qFilt, ^uint64(0))
			qFilt = le.AppendUint64(qFilt, 0)
			fresp := tc.mustCall(qFilt)
			rlen = int(le.Uint16(fresp[:2]))
			rest = fresp[2+rlen:]
			fcells, _ := decodeTestRow(t, rest[12:], []byte{colTypeInt8, colTypeJSONB})
			checkJSON("filtered scan", fcells[1].str)
		})
	}
}

func TestCollectionReviewFixes_RejectVirtualDottedColsAndBSON(t *testing.T) {
	dir := t.TempDir()
	owner, cleanup := openTestOwner(t, dir)
	defer cleanup()
	tc, closeClient := startOwnerClient(t, owner)
	defer closeClient()

	for _, badCol := range []string{"_id", "_score", "_doc", "a.b"} {
		_, err := tc.call(buildOpenReq(testOpenReq{
			flags:  collFlagWrite,
			store:  "bad_col_store",
			engine: wireEngineRow,
			pkIdx:  0,
			cols: []testColSpec{
				{name: "id", typ: colTypeInt8, notNull: true},
				{name: badCol, typ: colTypeText},
			},
		}))
		if err == nil || !strings.Contains(err.Error(), "ERR_UNSUPPORTED") {
			t.Fatalf("expected ERR_UNSUPPORTED for column %q, got %v", badCol, err)
		}
	}

	_, err := tc.call(buildOpenReq(testOpenReq{
		flags:     collFlagWrite,
		store:     "bad_bson_store",
		engine:    wireEngineDocument,
		pkIdx:     0,
		docFormat: "bson",
		cols: []testColSpec{
			{name: "id", typ: colTypeInt8, notNull: true},
			{name: "doc", typ: colTypeJSONB},
		},
	}))
	if err == nil || !strings.Contains(err.Error(), "bson") {
		t.Fatalf("expected bson rejection error, got %v", err)
	}
}

func TestCollectionReviewFixes_StreamingMultiPageAndExplicitInvalidation(t *testing.T) {
	dir := t.TempDir()
	owner, cleanup := openTestOwner(t, dir)
	defer cleanup()
	tc1, close1 := startOwnerClient(t, owner)
	defer close1()
	tc2, close2 := startOwnerClient(t, owner)
	defer close2()

	cols := []testColSpec{
		{name: "id", typ: colTypeInt8, notNull: true},
		{name: "payload", typ: colTypeText, notNull: true},
	}
	h1 := le.Uint32(tc1.mustCall(buildOpenReq(testOpenReq{
		flags:  collFlagWrite,
		store:  "stream_pages",
		engine: wireEngineRow,
		pkIdx:  0,
		cols:   cols,
	}))[:4])

	// Insert 700 rows (> 512 rows per page) so streaming spans at least 2 pages.
	const totalRows = 700
	for start := 0; start < totalRows; start += 100 {
		ins := []byte{collOpPrefix, collSubMutBatch}
		ins = le.AppendUint32(ins, h1)
		ins = append(ins, 0)
		ins = le.AppendUint32(ins, 100)
		for i := 0; i < 100; i++ {
			id := int64(start + i + 1)
			ins = append(ins, collMutInsert)
			ins = encodeTestRow(ins, cols, []testCell{{i64: id}, {str: strings.Repeat("x", 64)}})
		}
		tc1.mustCall(ins)
	}
	tc1.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1})

	// 1. Full streaming scan reads all 700 rows across >= 2 pages.
	q := []byte{collOpPrefix, collSubQueryOpen}
	q = le.AppendUint32(q, h1)
	q = append(q, 0)
	q = le.AppendUint16(q, 2)
	q = le.AppendUint16(q, 0)
	q = le.AppendUint16(q, 1)
	q = le.AppendUint16(q, 0)
	q = le.AppendUint16(q, 0)
	q = le.AppendUint64(q, ^uint64(0))
	q = le.AppendUint64(q, 0)
	resp := tc1.mustCall(q)
	rlen := int(le.Uint16(resp[:2]))
	rest := resp[2+rlen:]
	cid := le.Uint64(rest[:8])
	rflags := le.Uint32(rest[8:12])
	if cid == 0 || (rflags&(1<<31)) != 0 {
		t.Fatalf("expected multi-page streaming cursor, got cid=%d rflags=0x%x", cid, rflags)
	}
	count := int(rflags & 0x7fffffff)
	pages := 1
	for (rflags & (1 << 31)) == 0 {
		nextReq := []byte{collOpPrefix, collSubQueryNext}
		nextReq = le.AppendUint64(nextReq, cid)
		nresp := tc1.mustCall(nextReq)
		rflags = le.Uint32(nresp[:4])
		count += int(rflags & 0x7fffffff)
		pages++
	}
	if count != totalRows || pages < 2 {
		t.Fatalf("expected %d rows across >=2 pages, got %d rows in %d pages", totalRows, count, pages)
	}

	// 2. Explicit txn streaming scan detects concurrent write on page 2!
	qExp := []byte{collOpPrefix, collSubQueryOpen}
	qExp = le.AppendUint32(qExp, h1)
	qExp = append(qExp, collQueryFlagExplicitTxn)
	qExp = le.AppendUint16(qExp, 1)
	qExp = le.AppendUint16(qExp, 0)
	qExp = le.AppendUint16(qExp, 0)
	qExp = le.AppendUint16(qExp, 0)
	qExp = le.AppendUint64(qExp, ^uint64(0))
	qExp = le.AppendUint64(qExp, 0)
	expResp := tc1.mustCall(qExp)
	rlen = int(le.Uint16(expResp[:2]))
	rest = expResp[2+rlen:]
	cidExp := le.Uint64(rest[:8])
	if cidExp == 0 {
		t.Fatalf("expected open streaming cursor for explicit txn")
	}

	// Concurrent writer commits row 9999 on tc2.
	h2 := le.Uint32(tc2.mustCall(buildOpenReq(testOpenReq{
		flags:  collFlagWrite,
		store:  "stream_pages",
		engine: wireEngineRow,
		pkIdx:  0,
		cols:   cols,
	}))[:4])
	ins2 := []byte{collOpPrefix, collSubMutBatch}
	ins2 = le.AppendUint32(ins2, h2)
	ins2 = append(ins2, 0)
	ins2 = le.AppendUint32(ins2, 1)
	ins2 = append(ins2, collMutInsert)
	ins2 = encodeTestRow(ins2, cols, []testCell{{i64: 9999}, {str: "new"}})
	tc2.mustCall(ins2)
	tc2.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1})

	nextExp := []byte{collOpPrefix, collSubQueryNext}
	nextExp = le.AppendUint64(nextExp, cidExp)
	if _, err := tc1.call(nextExp); err == nil || !strings.Contains(err.Error(), "invalidated pinned") {
		t.Fatalf("expected pinned snapshot invalidation error on page 2, got %v", err)
	}
}

func TestCollectionReviewFixes_DeleteRollbackRestoresPreDeleteRows(t *testing.T) {
	dir := t.TempDir()
	owner, cleanup := openTestOwner(t, dir)
	defer cleanup()

	spec := fdwTableSpec{
		Store:  "del_rollback",
		Engine: wireEngineRow,
		PKIdx:  0,
		Columns: []fdwColumnSpec{
			{Name: "id", Type: colTypeInt8, NotNull: true},
			{Name: "name", Type: colTypeText, NotNull: true},
		},
	}
	entry, found, err := owner.openOrCreateCollection(spec, false)
	if err != nil || !found {
		t.Fatalf("openOrCreateCollection: found=%v err=%v", found, err)
	}
	cs := newCollSession(owner)
	pk1, _ := encodePKBytes(colTypeInt8, collCell{i64: 1})
	pk2, _ := encodePKBytes(colTypeInt8, collCell{i64: 2})
	pk3, _ := encodePKBytes(colTypeInt8, collCell{i64: 3})

	// Seed rows 1 and 2.
	if err := cs.applyOpsToCollection(entry, []stagedMutOp{
		{op: collMutInsert, newPK: pk1, cells: []collCell{{i64: 1}, {str: "one"}}},
		{op: collMutInsert, newPK: pk2, cells: []collCell{{i64: 2}, {str: "two"}}},
	}); err != nil {
		t.Fatalf("seed failed: %v", err)
	}

	// Delete rows 1 and 2, then attempt an invalid update (non-existent row 3 simulated via pre-deleted row) -> actually
	// test direct restoreSingleRowLocked after DeleteBatch removes rows 1 and 2:
	// Stage: DELETE 1, DELETE 2, INSERT 3 with invalid NaN or duplicate? Pre-validation catches dups,
	// so test a mixed batch DELETE 1, DELETE 2, INSERT 1, INSERT 2 succeeds, and test restoreSingleRowLocked
	// directly restores deleted rows with nil error.
	if _, err := entry.col.DeleteBatch([][]byte{pk1, pk2}); err != nil {
		t.Fatalf("DeleteBatch: %v", err)
	}
	entry.mu.Lock()
	if err := restoreSingleRowLocked(entry, pk1, &collRowSnap{cells: []collCell{{i64: 1}, {str: "one"}}}); err != nil {
		entry.mu.Unlock()
		t.Fatalf("restoreSingleRowLocked pk1: %v", err)
	}
	if err := restoreSingleRowLocked(entry, pk2, &collRowSnap{cells: []collCell{{i64: 2}, {str: "two"}}}); err != nil {
		entry.mu.Unlock()
		t.Fatalf("restoreSingleRowLocked pk2: %v", err)
	}
	entry.mu.Unlock()

	vals1, ok1, err1 := entry.col.GetRow(pk1, nil)
	if err1 != nil || !ok1 || vals1[1].String != "one" {
		t.Fatalf("expected pk1 restored to one, got ok=%v vals=%+v err=%v", ok1, vals1, err1)
	}
	vals2, ok2, err2 := entry.col.GetRow(pk2, nil)
	if err2 != nil || !ok2 || vals2[1].String != "two" {
		t.Fatalf("expected pk2 restored to two, got ok=%v vals=%+v err=%v", ok2, vals2, err2)
	}
	_ = pk3
}
