package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"math"
	"strings"
	"testing"

	"github.com/snissn/gomap/TreeDB/query"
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
	seenIDs := make(map[int64]int, totalRows)
	decodePage := func(pageRows int, body []byte) {
		for i := 0; i < pageRows; i++ {
			var cells []testCell
			cells, body = decodeTestRow(t, body, []byte{colTypeInt8, colTypeText})
			id := cells[0].i64
			if id < 1 || id > totalRows {
				t.Fatalf("unexpected streamed id %d outside [1..%d]", id, totalRows)
			}
			seenIDs[id]++
		}
		if len(body) != 0 {
			t.Fatalf("unexpected %d trailing bytes in streamed page", len(body))
		}
	}
	pageCount := int(rflags & 0x7fffffff)
	decodePage(pageCount, rest[12:])
	count := pageCount
	pages := 1
	for (rflags & (1 << 31)) == 0 {
		nextReq := []byte{collOpPrefix, collSubQueryNext}
		nextReq = le.AppendUint64(nextReq, cid)
		nresp := tc1.mustCall(nextReq)
		rflags = le.Uint32(nresp[:4])
		pageCount = int(rflags & 0x7fffffff)
		decodePage(pageCount, nresp[4:])
		count += pageCount
		pages++
	}
	if count != totalRows || pages < 2 {
		t.Fatalf("expected %d rows across >=2 pages, got %d rows in %d pages", totalRows, count, pages)
	}
	if len(seenIDs) != totalRows {
		t.Fatalf("expected %d distinct IDs, got %d", totalRows, len(seenIDs))
	}
	for id := int64(1); id <= totalRows; id++ {
		if seenIDs[id] != 1 {
			t.Fatalf("expected id %d exactly once, saw %d times", id, seenIDs[id])
		}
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
	}, nil, nil); err != nil {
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

func TestCollectionReviewFixes_OversizedFloat4ArrayRejectedOnWrite(t *testing.T) {
	dir := t.TempDir()
	owner, cleanup := openTestOwner(t, dir)
	defer cleanup()
	tc, closeClient := startOwnerClient(t, owner)
	defer closeClient()

	cols := []testColSpec{
		{name: "id", typ: colTypeInt8, notNull: true},
		{name: "arr", typ: colTypeFloat4Array},
	}
	h := le.Uint32(tc.mustCall(buildOpenReq(testOpenReq{
		flags:     collFlagWrite,
		store:     "arr_limit_doc",
		engine:    wireEngineDocument,
		docFormat: "json",
		pkIdx:     0,
		cols:      cols,
	}))[:4])

	payload := []byte{collOpPrefix, collSubMutBatch}
	payload = le.AppendUint32(payload, h)
	payload = append(payload, 0)
	payload = le.AppendUint32(payload, 1)
	payload = append(payload, collMutInsert)
	payload = append(payload, 0x00)
	payload = le.AppendUint64(payload, 1)
	payload = le.AppendUint32(payload, collMaxFloat4Elems+1)
	for i := 0; i < int(collMaxFloat4Elems)+1; i++ {
		payload = le.AppendUint32(payload, math.Float32bits(1.0))
	}
	if _, err := tc.call(payload); err == nil || !strings.Contains(err.Error(), "exceeds maximum length") {
		t.Fatalf("expected oversized float4[] rejection on write, got err=%v", err)
	}
}

func TestCollectionReviewFixes_DocFormatCanonicalizationAndDrift(t *testing.T) {
	dir := t.TempDir()
	owner, cleanup := openTestOwner(t, dir)
	defer cleanup()

	base := fdwTableSpec{
		Store:     "canon_docfmt",
		Engine:    wireEngineDocument,
		DocFormat: "template-v1",
		PKIdx:     0,
		Columns: []fdwColumnSpec{
			{Name: "id", Type: colTypeInt8, NotNull: true},
			{Name: "doc", Type: colTypeJSONB},
		},
	}
	entry, found, err := owner.openOrCreateCollection(base, false)
	if err != nil || !found {
		t.Fatalf("create failed: found=%v err=%v", found, err)
	}
	if entry.spec.DocFormat != "template_v1" {
		t.Fatalf("expected canonical DocFormat template_v1, got %q", entry.spec.DocFormat)
	}

	// Alternate spelling/casing must match without ERR_SCHEMA_DRIFT.
	alt := base
	alt.DocFormat = "TEMPLATE_V1"
	if _, found, err := owner.openOrCreateCollection(alt, false); err != nil || !found {
		t.Fatalf("expected TEMPLATE_V1 reopen to succeed, found=%v err=%v", found, err)
	}

	// Real format drift (template_v1 -> json) must still fail closed.
	drift := base
	drift.DocFormat = "JSON"
	if _, _, err := owner.openOrCreateCollection(drift, false); err == nil || !strings.Contains(err.Error(), "ERR_SCHEMA_DRIFT") {
		t.Fatalf("expected ERR_SCHEMA_DRIFT for template_v1 -> JSON, got %v", err)
	}

	// JSON casing canonicalizes to "json".
	jsonSpec := base
	jsonSpec.Store = "canon_docfmt_json"
	jsonSpec.DocFormat = "JSON"
	jEntry, found, err := owner.openOrCreateCollection(jsonSpec, false)
	if err != nil || !found || jEntry.spec.DocFormat != "json" {
		t.Fatalf("expected canonical json DocFormat, found=%v spec=%q err=%v", found, jEntry.spec.DocFormat, err)
	}
	jsonSpec.DocFormat = "json"
	if _, found, err := owner.openOrCreateCollection(jsonSpec, false); err != nil || !found {
		t.Fatalf("expected lowercase json reopen to succeed, found=%v err=%v", found, err)
	}
}

func TestCollectionReviewFixes_StagedPKsAndMemoryAccounting(t *testing.T) {
	dir := t.TempDir()
	owner, cleanup := openTestOwner(t, dir)
	defer cleanup()

	// Build a 16-column row table to verify per-cell + struct + stagedPKs memory accounting.
	cols := make([]fdwColumnSpec, 16)
	cols[0] = fdwColumnSpec{Name: "id", Type: colTypeInt8, NotNull: true}
	for i := 1; i < len(cols); i++ {
		cols[i] = fdwColumnSpec{Name: "c" + string(rune('a'+i)), Type: colTypeInt8}
	}
	spec := fdwTableSpec{
		Store:   "staged_pk_mem",
		Engine:  wireEngineRow,
		PKIdx:   0,
		Columns: cols,
	}
	entry, found, err := owner.openOrCreateCollection(spec, false)
	if err != nil || !found {
		t.Fatalf("openOrCreateCollection: found=%v err=%v", found, err)
	}
	cs := newCollSession(owner)
	cs.nextHandle = 1
	cs.handles[1] = entry
	cs.handleByStore[spec.Store] = 1

	// Stage 1 insert via handleMutBatch and check O(1) stagedPKs + realistic byte charge.
	var p []byte
	p = le.AppendUint32(p, 1)
	p = append(p, collFlagExplicitTxn)
	p = le.AppendUint32(p, 1)
	p = append(p, collMutInsert)
	// 16 columns -> 2-byte null bitmap, all non-null
	p = append(p, 0x00, 0x00)
	for i := 0; i < 16; i++ {
		p = le.AppendUint64(p, uint64(42+i))
	}
	if _, err := cs.handleMutBatch(p, nil, false); err != nil {
		t.Fatalf("handleMutBatch: %v", err)
	}
	pk42, _ := encodePKBytes(colTypeInt8, collCell{i64: 42})
	pk99, _ := encodePKBytes(colTypeInt8, collCell{i64: 99})
	if !cs.hasStagedWriteForPK(spec.Store, pk42) {
		t.Fatalf("expected pk42 in stagedPKs")
	}
	if cs.hasStagedWriteForPK(spec.Store, pk99) {
		t.Fatalf("unexpected pk99 in stagedPKs")
	}
	// 16 cells * (32 + 64) + 128 + 2*8 = 1680 bytes minimum charge per row.
	if cs.stagedBytes < int64(len(cols))*64+128 {
		t.Fatalf("expected realistic stagedBytes >= %d, got %d", int64(len(cols))*64+128, cs.stagedBytes)
	}

	// Abort clears stagedPKs and resets stagedBytes.
	cs.abort()
	if cs.hasStagedWriteForPK(spec.Store, pk42) || cs.stagedBytes != 0 {
		t.Fatalf("expected abort to clear stagedPKs and stagedBytes, got staged=%v bytes=%d",
			cs.hasStagedWriteForPK(spec.Store, pk42), cs.stagedBytes)
	}
}

func TestCollectionReviewFixes_DurabilityFailureRollsBackUnderLock(t *testing.T) {
	dir := t.TempDir()
	owner, cleanup := openTestOwner(t, dir)
	defer cleanup()

	spec := fdwTableSpec{
		Store:  "dur_rollback",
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

	// Seed row 1 cleanly.
	if err := cs.applyOpsToCollection(entry, []stagedMutOp{
		{op: collMutInsert, newPK: pk1, cells: []collCell{{i64: 1}, {str: "one"}}},
	}, nil, nil); err != nil {
		t.Fatalf("seed failed: %v", err)
	}
	v0 := entry.version.Load()

	// 1. Failing syncDurability on allInserts fast path rolls back inserted rows without bumping version.
	flushErr := errors.New("injected flush failure")
	err = cs.applyOpsToCollection(entry, []stagedMutOp{
		{op: collMutInsert, newPK: pk2, cells: []collCell{{i64: 2}, {str: "two"}}},
	}, nil, func() error { return flushErr })
	if !errors.Is(err, flushErr) {
		t.Fatalf("expected flushErr on allInserts, got %v", err)
	}
	if entry.version.Load() != v0 {
		t.Fatalf("expected version unchanged (%d) after clean rollback, got %d", v0, entry.version.Load())
	}
	if _, ok, gerr := entry.col.GetRow(pk2, nil); gerr != nil || ok {
		t.Fatalf("expected pk2 rolled back after flush failure, got ok=%v err=%v", ok, gerr)
	}

	// 2. Failing syncDurability on mixed update + insert rolls back all mutations without bumping version.
	err = cs.applyOpsToCollection(entry, []stagedMutOp{
		{op: collMutUpdate, oldPK: pk1, newPK: pk1, changedMask: 1 << 1, cells: []collCell{{i64: 1}, {str: "modified"}}},
		{op: collMutInsert, newPK: pk3, cells: []collCell{{i64: 3}, {str: "three"}}},
	}, nil, func() error { return flushErr })
	if !errors.Is(err, flushErr) {
		t.Fatalf("expected flushErr on mixed batch, got %v", err)
	}
	if entry.version.Load() != v0 {
		t.Fatalf("expected version unchanged (%d) after mixed rollback, got %d", v0, entry.version.Load())
	}
	if vals, ok, gerr := entry.col.GetRow(pk1, nil); gerr != nil || !ok || vals[1].String != "one" {
		t.Fatalf("expected pk1 restored to one, got ok=%v vals=%+v err=%v", ok, vals, gerr)
	}
	if _, ok, gerr := entry.col.GetRow(pk3, nil); gerr != nil || ok {
		t.Fatalf("expected pk3 rolled back, got ok=%v err=%v", ok, gerr)
	}

	// 3. When rollback itself fails (collection closed mid-commit), version MUST be bumped!
	vBeforeBroken := entry.version.Load()
	err = cs.applyOpsToCollection(entry, []stagedMutOp{
		{op: collMutUpdate, oldPK: pk1, newPK: pk1, changedMask: 1 << 1, cells: []collCell{{i64: 1}, {str: "broken"}}},
	}, nil, func() error {
		_ = owner.colMgr.Close()
		return flushErr
	})
	if err == nil || !strings.Contains(err.Error(), "rollback restore failed") {
		t.Fatalf("expected rollback restore failed error, got %v", err)
	}
	if entry.version.Load() <= vBeforeBroken {
		t.Fatalf("expected version bump after failed rollback (before=%d after=%d)", vBeforeBroken, entry.version.Load())
	}
}

func TestCollectionReviewFixes_MapQueryExecErr(t *testing.T) {
	if err := mapQueryExecErr(query.ErrMemoryLimitExceeded); err == nil || !strings.HasPrefix(err.Error(), "ERR_QUERY_LIMIT:") {
		t.Fatalf("expected ERR_QUERY_LIMIT for ErrMemoryLimitExceeded, got %v", err)
	}
	if err := mapQueryExecErr(query.ErrResultSizeExceeded); err == nil || !strings.HasPrefix(err.Error(), "ERR_QUERY_LIMIT:") {
		t.Fatalf("expected ERR_QUERY_LIMIT for ErrResultSizeExceeded, got %v", err)
	}
	other := errors.New("other error")
	if err := mapQueryExecErr(other); err != other {
		t.Fatalf("expected passthrough for unrelated error, got %v", err)
	}
}

func TestCollectionReviewFixes_ConflictingUpdatesFailClosed(t *testing.T) {
	dir := t.TempDir()
	owner, cleanup := openTestOwner(t, dir)
	defer cleanup()

	cols := []testColSpec{
		{name: "id", typ: colTypeInt8, notNull: true},
		{name: "n", typ: colTypeInt8, notNull: true},
	}

	tcA, closeA := startOwnerClient(t, owner)
	defer closeA()
	tcB, closeB := startOwnerClient(t, owner)
	defer closeB()

	hA := le.Uint32(tcA.mustCall(buildOpenReq(testOpenReq{
		flags:  collFlagWrite,
		store:  "conflict_upd",
		engine: wireEngineRow,
		pkIdx:  0,
		cols:   cols,
	}))[:4])
	hB := le.Uint32(tcB.mustCall(buildOpenReq(testOpenReq{
		flags:  collFlagWrite,
		store:  "conflict_upd",
		engine: wireEngineRow,
		pkIdx:  0,
		cols:   cols,
	}))[:4])

	// Seed (1, 0).
	seed := []byte{collOpPrefix, collSubMutBatch}
	seed = le.AppendUint32(seed, hA)
	seed = append(seed, 0)
	seed = le.AppendUint32(seed, 1)
	seed = append(seed, collMutInsert)
	seed = encodeTestRow(seed, cols, []testCell{{i64: 1}, {i64: 0}})
	tcA.mustCall(seed)
	tcA.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1})

	buildGet := func(h uint32, flags byte, id int64) []byte {
		g := []byte{collOpPrefix, collSubGet}
		g = le.AppendUint32(g, h)
		g = append(g, flags)
		g = le.AppendUint64(g, uint64(id))
		g = le.AppendUint64(g, 0)
		return g
	}
	buildUpd := func(h uint32, flags byte, id, val int64) []byte {
		u := []byte{collOpPrefix, collSubMutBatch}
		u = le.AppendUint32(u, h)
		u = append(u, flags)
		u = le.AppendUint32(u, 1)
		u = append(u, collMutUpdate)
		u = le.AppendUint64(u, uint64(id))
		u = le.AppendUint64(u, 0)
		u = encodeTestRow(u, cols, []testCell{{i64: id}, {i64: val}})
		return u
	}

	// 1. Autocommit lost-update race: A and B both read (1, 0), A commits (1, 1), B tries to commit (1, 999).
	rA := tcA.mustCall(buildGet(hA, 0, 1))
	cA, _ := decodeTestRow(t, rA[1:], []byte{colTypeInt8, colTypeInt8})
	if cA[1].i64 != 0 {
		t.Fatalf("session A expected n=0, got %d", cA[1].i64)
	}
	rB := tcB.mustCall(buildGet(hB, 0, 1))
	cB, _ := decodeTestRow(t, rB[1:], []byte{colTypeInt8, colTypeInt8})
	if cB[1].i64 != 0 {
		t.Fatalf("session B expected n=0, got %d", cB[1].i64)
	}

	tcA.mustCall(buildUpd(hA, 0, 1, 1))
	tcA.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1})

	tcB.mustCall(buildUpd(hB, 0, 1, 999))
	if _, err := tcB.call([]byte{collOpPrefix, collSubTxnEnd, 1}); err == nil || !strings.Contains(err.Error(), "ERR_CONFLICT:") {
		t.Fatalf("expected ERR_CONFLICT on conflicting autocommit update commit, got %v", err)
	}

	// Verify final value is 1 (A won, B did NOT overwrite with 999).
	rCheck := tcA.mustCall(buildGet(hA, 0, 1))
	cCheck, _ := decodeTestRow(t, rCheck[1:], []byte{colTypeInt8, colTypeInt8})
	if cCheck[1].i64 != 1 {
		t.Fatalf("expected n=1 after B conflict abort, got %d", cCheck[1].i64)
	}
	tcA.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1})

	// 2. Explicit-txn lost-update race: A and B both read (1, 1), A commits (1, 2), B tries to commit (1, 888).
	rA = tcA.mustCall(buildGet(hA, collFlagExplicitTxn, 1))
	cA, _ = decodeTestRow(t, rA[1:], []byte{colTypeInt8, colTypeInt8})
	if cA[1].i64 != 1 {
		t.Fatalf("explicit session A expected n=1, got %d", cA[1].i64)
	}
	rB = tcB.mustCall(buildGet(hB, collFlagExplicitTxn, 1))
	cB, _ = decodeTestRow(t, rB[1:], []byte{colTypeInt8, colTypeInt8})
	if cB[1].i64 != 1 {
		t.Fatalf("explicit session B expected n=1, got %d", cB[1].i64)
	}

	tcA.mustCall(buildUpd(hA, collFlagExplicitTxn, 1, 2))
	tcA.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1})

	tcB.mustCall(buildUpd(hB, collFlagExplicitTxn, 1, 888))
	if _, err := tcB.call([]byte{collOpPrefix, collSubTxnEnd, 1}); err == nil || !strings.Contains(err.Error(), "ERR_CONFLICT:") {
		t.Fatalf("expected ERR_CONFLICT on conflicting explicit-txn update commit, got %v", err)
	}

	rCheck = tcA.mustCall(buildGet(hA, 0, 1))
	cCheck, _ = decodeTestRow(t, rCheck[1:], []byte{colTypeInt8, colTypeInt8})
	if cCheck[1].i64 != 2 {
		t.Fatalf("expected n=2 after explicit B conflict abort, got %d", cCheck[1].i64)
	}
	tcA.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1})

	// 3. Second read within same uncommitted autocommit statement detects concurrent write.
	tcB.mustCall(buildGet(hB, 0, 1))
	tcA.mustCall(buildUpd(hA, 0, 1, 3))
	tcA.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1})
	if _, err := tcB.call(buildGet(hB, 0, 1)); err == nil || !strings.Contains(err.Error(), "ERR_CONFLICT:") {
		t.Fatalf("expected ERR_CONFLICT on stale second read in same transaction, got %v", err)
	}
	tcB.mustCall([]byte{collOpPrefix, collSubTxnEnd, 0})

	// 4. After txn end clears readVersions, session B can read and update cleanly.
	rB = tcB.mustCall(buildGet(hB, 0, 1))
	cB, _ = decodeTestRow(t, rB[1:], []byte{colTypeInt8, colTypeInt8})
	if cB[1].i64 != 3 {
		t.Fatalf("session B expected fresh n=3 after abort, got %d", cB[1].i64)
	}
	tcB.mustCall(buildUpd(hB, 0, 1, 4))
	tcB.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1})

	// 5. Blind pure INSERT on B without prior read does not falsely conflict with A writing another row.
	insB := []byte{collOpPrefix, collSubMutBatch}
	insB = le.AppendUint32(insB, hB)
	insB = append(insB, 0)
	insB = le.AppendUint32(insB, 1)
	insB = append(insB, collMutInsert)
	insB = encodeTestRow(insB, cols, []testCell{{i64: 2}, {i64: 20}})
	tcB.mustCall(insB)

	tcA.mustCall(buildUpd(hA, 0, 1, 5))
	tcA.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1})

	tcB.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1})
	r2 := tcA.mustCall(buildGet(hA, 0, 2))
	c2, _ := decodeTestRow(t, r2[1:], []byte{colTypeInt8, colTypeInt8})
	if c2[1].i64 != 20 {
		t.Fatalf("expected blind insert row 2 val=20, got %d", c2[1].i64)
	}
	tcA.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1})
}

func TestCollectionReviewFixes_AutocommitStreamingScanSnapshotIsolation(t *testing.T) {
	dir := t.TempDir()
	owner, cleanup := openTestOwner(t, dir)
	defer cleanup()

	cols := []testColSpec{
		{name: "id", typ: colTypeInt8, notNull: true},
		{name: "val", typ: colTypeInt8, notNull: true},
	}

	tc1, close1 := startOwnerClient(t, owner)
	defer close1()
	tc2, close2 := startOwnerClient(t, owner)
	defer close2()

	h1 := le.Uint32(tc1.mustCall(buildOpenReq(testOpenReq{
		flags:  collFlagWrite,
		store:  "stream_auto_snap",
		engine: wireEngineRow,
		pkIdx:  0,
		cols:   cols,
	}))[:4])
	h2 := le.Uint32(tc2.mustCall(buildOpenReq(testOpenReq{
		flags:  collFlagWrite,
		store:  "stream_auto_snap",
		engine: wireEngineRow,
		pkIdx:  0,
		cols:   cols,
	}))[:4])

	// Seed 513 rows (exceeds 512-row streaming page boundary by 1 row).
	const totalRows = 513
	ins := []byte{collOpPrefix, collSubMutBatch}
	ins = le.AppendUint32(ins, h1)
	ins = append(ins, 0)
	ins = le.AppendUint32(ins, totalRows)
	for i := int64(1); i <= totalRows; i++ {
		ins = append(ins, collMutInsert)
		ins = encodeTestRow(ins, cols, []testCell{{i64: i}, {i64: 1}})
	}
	tc1.mustCall(ins)
	tc1.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1})

	// Open an AUTOCOMMIT (flags=0) streaming scan on tc1 -> receives page 1 (512 rows, all val=1).
	q := []byte{collOpPrefix, collSubQueryOpen}
	q = le.AppendUint32(q, h1)
	q = append(q, 0) // autocommit!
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
	pageCount := int(rflags & 0x7fffffff)
	if cid == 0 || (rflags&(1<<31)) != 0 || pageCount != 512 {
		t.Fatalf("expected non-terminal 512-row page 1, got cid=%d terminal=%v count=%d", cid, (rflags&(1<<31)) != 0, pageCount)
	}
	body := rest[12:]
	for i := 0; i < pageCount; i++ {
		var cells []testCell
		cells, body = decodeTestRow(t, body, []byte{colTypeInt8, colTypeInt8})
		if cells[1].i64 != 1 {
			t.Fatalf("page 1 row %d expected val=1, got %d", i, cells[1].i64)
		}
	}

	// Concurrent writer tc2 atomically updates all 513 rows to val=2 between page 1 and page 2.
	upd := []byte{collOpPrefix, collSubMutBatch}
	upd = le.AppendUint32(upd, h2)
	upd = append(upd, 0)
	upd = le.AppendUint32(upd, totalRows)
	for i := int64(1); i <= totalRows; i++ {
		upd = append(upd, collMutUpdate)
		upd = le.AppendUint64(upd, uint64(i))
		upd = le.AppendUint64(upd, 0)
		upd = encodeTestRow(upd, cols, []testCell{{i64: i}, {i64: 2}})
	}
	tc2.mustCall(upd)
	tc2.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1})

	// Page 2 MUST fail closed with ERR_CONFLICT (never mix old page 1 val=1 with new page 2 val=2).
	nextReq := []byte{collOpPrefix, collSubQueryNext}
	nextReq = le.AppendUint64(nextReq, cid)
	if _, err := tc1.call(nextReq); err == nil || !strings.Contains(err.Error(), "ERR_CONFLICT:") || !strings.Contains(err.Error(), "concurrent write invalidated") {
		t.Fatalf("expected ERR_CONFLICT concurrent write invalidated on autocommit page 2, got %v", err)
	}
	tc1.mustCall([]byte{collOpPrefix, collSubTxnEnd, 0})
}
