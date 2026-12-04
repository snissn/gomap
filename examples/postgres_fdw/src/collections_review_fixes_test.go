package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"slices"
	"strings"
	"testing"
	"time"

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

func TestCollectionReviewFixes_EngineVectorExceedsOnlineDeltaMaxVectors(t *testing.T) {
	const (
		totalRows = 6000 // > OnlineDeltaMaxVectors=4096
		dim       = 16
		topK      = 10
		numCats   = 10
		batchSize = 500
	)

	// Deterministic unit vectors.
	rng := rand.New(rand.NewSource(6176))
	makeUnitVec := func() []float32 {
		v := make([]float32, dim)
		var norm float64
		for d := 0; d < dim; d++ {
			x := float32(rng.NormFloat64())
			v[d] = x
			norm += float64(x) * float64(x)
		}
		if norm == 0 {
			v[0] = 1
			return v
		}
		inv := float32(1.0 / math.Sqrt(norm))
		for d := 0; d < dim; d++ {
			v[d] *= inv
		}
		return v
	}

	vecs := make([][]float32, totalRows)
	cats := make([]int64, totalRows)
	for i := 0; i < totalRows; i++ {
		vecs[i] = makeUnitVec()
		cats[i] = int64(i % numCats)
	}
	queryVec := makeUnitVec()

	// Precompute exact top-K IDs for unfiltered and filtered (category == 0).
	type scoredID struct {
		id   int64
		dist float64
	}
	exactTopK := func(filterCat *int64) map[int64]struct{} {
		all := make([]scoredID, 0, totalRows)
		for i := 0; i < totalRows; i++ {
			if filterCat != nil && cats[i] != *filterCat {
				continue
			}
			var dot float64
			for d := 0; d < dim; d++ {
				dot += float64(vecs[i][d]) * float64(queryVec[d])
			}
			all = append(all, scoredID{id: int64(i + 1), dist: 1.0 - dot})
		}
		slices.SortFunc(all, func(a, b scoredID) int {
			if a.dist < b.dist {
				return -1
			}
			if a.dist > b.dist {
				return 1
			}
			if a.id < b.id {
				return -1
			}
			if a.id > b.id {
				return 1
			}
			return 0
		})
		out := make(map[int64]struct{}, topK)
		for i := 0; i < topK && i < len(all); i++ {
			out[all[i].id] = struct{}{}
		}
		return out
	}
	cat0 := int64(0)
	exactUnfiltered := exactTopK(nil)
	exactFiltered := exactTopK(&cat0)

	cases := []struct {
		name       string
		store      string
		indexesOpt string
		columnsOpt string
	}{
		{
			name:       "indexes_category_auto_vector_col",
			store:      "vec_6k_idx",
			indexesOpt: "category",
			columnsOpt: "",
		},
		{
			name:       "columns_category_auto_vector_col",
			store:      "vec_6k_col",
			indexesOpt: "",
			columnsOpt: "category",
		},
		{
			name:       "indexes_and_explicit_emb_column",
			store:      "vec_6k_idx_emb",
			indexesOpt: "category",
			columnsOpt: "category, emb",
		},
	}

	vecCols := []testColSpec{
		{name: "id", typ: colTypeInt8, notNull: true},
		{name: "category", typ: colTypeInt8, notNull: true},
		{name: "emb", typ: colTypeFloat4Array, notNull: true},
	}

	runVectorQuery := func(t *testing.T, tc *testClient, h uint32, filterCat *int64) ([]int64, time.Duration) {
		t.Helper()
		q := []byte{collOpPrefix, collSubQueryOpen}
		q = le.AppendUint32(q, h)
		q = append(q, collQueryFlagIsVector)
		q = le.AppendUint16(q, 3) // id, category, _score
		q = le.AppendUint16(q, 0)
		q = le.AppendUint16(q, 1)
		q = le.AppendUint16(q, collColScore)
		if filterCat != nil {
			q = le.AppendUint16(q, 1)
			q = le.AppendUint16(q, 1) // category
			q = appendU16Str(q, "")
			q = append(q, collPredEq)
			q = append(q, collLitInt64)
			q = le.AppendUint64(q, uint64(*filterCat))
		} else {
			q = le.AppendUint16(q, 0)
		}
		q = le.AppendUint16(q, 0) // regular orders
		q = le.AppendUint64(q, topK)
		q = le.AppendUint64(q, 0)
		q = le.AppendUint16(q, 2) // emb
		q = appendU16Str(q, "cosine")
		q = le.AppendUint32(q, topK)
		q = le.AppendUint32(q, dim)
		for _, f := range queryVec {
			q = le.AppendUint32(q, math.Float32bits(f))
		}
		start := time.Now()
		resp := tc.mustCall(q)
		dur := time.Since(start)
		rlen := int(le.Uint16(resp[:2]))
		vp := resp[2+rlen:]
		_ = le.Uint64(vp[:8])
		vp = vp[8:]
		vCount := int(le.Uint32(vp[:4]) & 0x7fffffff)
		vp = vp[4:]
		ids := make([]int64, 0, vCount)
		for i := 0; i < vCount; i++ {
			var cells []testCell
			cells, vp = decodeTestRow(t, vp, []byte{colTypeInt8, colTypeInt8, colTypeFloat8})
			if filterCat != nil && cells[1].i64 != *filterCat {
				t.Fatalf("filtered ANN returned wrong category=%d want %d", cells[1].i64, *filterCat)
			}
			ids = append(ids, cells[0].i64)
		}
		return ids, dur
	}

	calcRecall := func(got []int64, exact map[int64]struct{}) float64 {
		hits := 0
		for _, id := range got {
			if _, ok := exact[id]; ok {
				hits++
			}
		}
		return float64(hits) / float64(len(exact))
	}

	for _, tcCase := range cases {
		t.Run(tcCase.name, func(t *testing.T) {
			dir := t.TempDir()
			openReq := testOpenReq{
				flags:        collFlagWrite,
				store:        tcCase.store,
				engine:       wireEngineVector,
				pkIdx:        0,
				indexesOpt:   tcCase.indexesOpt,
				columnsOpt:   tcCase.columnsOpt,
				vectorCol:    "emb",
				vectorDim:    dim,
				vectorMetric: "cosine",
				cols:         vecCols,
			}

			owner, cleanup := openTestOwner(t, dir)
			tc, closeClient := startOwnerClient(t, owner)
			h := le.Uint32(tc.mustCall(buildOpenReq(openReq))[:4])

			for base := 0; base < totalRows; base += batchSize {
				end := base + batchSize
				if end > totalRows {
					end = totalRows
				}
				ins := []byte{collOpPrefix, collSubMutBatch}
				ins = le.AppendUint32(ins, h)
				ins = append(ins, 0)
				ins = le.AppendUint32(ins, uint32(end-base))
				for i := base; i < end; i++ {
					ins = append(ins, collMutInsert)
					ins = encodeTestRow(ins, vecCols, []testCell{
						{i64: int64(i + 1)},
						{i64: cats[i]},
						{vec: vecs[i]},
					})
				}
				tc.mustCall(ins)
				tc.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1})
			}

			gotUnf, durUnf := runVectorQuery(t, tc, h, nil)
			if len(gotUnf) != topK {
				t.Fatalf("unfiltered ANN returned %d rows, want %d", len(gotUnf), topK)
			}
			recUnf := calcRecall(gotUnf, exactUnfiltered)
			if recUnf < 0.95 {
				t.Fatalf("unfiltered recall@%d=%.2f < 0.95 (got=%v)", topK, recUnf, gotUnf)
			}

			gotFilt, durFilt := runVectorQuery(t, tc, h, &cat0)
			if len(gotFilt) != topK {
				t.Fatalf("filtered ANN returned %d rows, want %d", len(gotFilt), topK)
			}
			recFilt := calcRecall(gotFilt, exactFiltered)
			if recFilt < 0.95 {
				t.Fatalf("filtered recall@%d=%.2f < 0.95 (got=%v)", topK, recFilt, gotFilt)
			}
			t.Logf("%s pre-restart (%d rows): unfiltered recall=%.2f (%v), filtered recall=%.2f (%v)",
				tcCase.name, totalRows, recUnf, durUnf, recFilt, durFilt)

			// Restart owner and verify persisted vector graph + filtered ANN still work cleanly.
			closeClient()
			cleanup()

			owner2, cleanup2 := openTestOwner(t, dir)
			defer cleanup2()
			tc2, closeClient2 := startOwnerClient(t, owner2)
			defer closeClient2()
			h2 := le.Uint32(tc2.mustCall(buildOpenReq(openReq))[:4])

			gotUnf2, durUnf2 := runVectorQuery(t, tc2, h2, nil)
			if len(gotUnf2) != topK {
				t.Fatalf("post-restart unfiltered ANN returned %d rows, want %d", len(gotUnf2), topK)
			}
			recUnf2 := calcRecall(gotUnf2, exactUnfiltered)
			if recUnf2 < 0.95 {
				t.Fatalf("post-restart unfiltered recall@%d=%.2f < 0.95", topK, recUnf2)
			}

			gotFilt2, durFilt2 := runVectorQuery(t, tc2, h2, &cat0)
			if len(gotFilt2) != topK {
				t.Fatalf("post-restart filtered ANN returned %d rows, want %d", len(gotFilt2), topK)
			}
			recFilt2 := calcRecall(gotFilt2, exactFiltered)
			if recFilt2 < 0.95 {
				t.Fatalf("post-restart filtered recall@%d=%.2f < 0.95", topK, recFilt2)
			}
			t.Logf("%s post-restart (%d rows): unfiltered recall=%.2f (%v), filtered recall=%.2f (%v)",
				tcCase.name, totalRows, recUnf2, durUnf2, recFilt2, durFilt2)
		})
	}

	// Non-vector-col float4[] in columns option MUST fail closed without vector_dim.
	t.Run("non_vector_float4_array_in_columns_rejected", func(t *testing.T) {
		dir := t.TempDir()
		owner, cleanup := openTestOwner(t, dir)
		defer cleanup()
		tc, closeClient := startOwnerClient(t, owner)
		defer closeClient()
		badCols := []testColSpec{
			{name: "id", typ: colTypeInt8, notNull: true},
			{name: "arr", typ: colTypeFloat4Array, notNull: true},
		}
		msg := mustErrMsg(t, tc, buildOpenReq(testOpenReq{
			flags:      collFlagWrite,
			store:      "bad_float4_col",
			engine:     wireEngineColumn,
			pkIdx:      0,
			columnsOpt: "arr",
			cols:       badCols,
		}))
		if !strings.Contains(msg, "ERR_UNSUPPORTED") {
			t.Fatalf("expected ERR_UNSUPPORTED for non-vector float4[] column, got: %s", msg)
		}
	})
}

func TestCollectionReviewFixes_BatchedTemplateV1UpdateAndRollback(t *testing.T) {
	dir := t.TempDir()
	owner, cleanup := openTestOwner(t, dir)
	defer cleanup()
	tc, closeClient := startOwnerClient(t, owner)
	defer closeClient()

	cols := []testColSpec{
		{name: "id", typ: colTypeInt8, notNull: true},
		{name: "val", typ: colTypeInt8, notNull: true},
		{name: "payload", typ: colTypeText, notNull: true},
	}
	h := le.Uint32(tc.mustCall(buildOpenReq(testOpenReq{
		flags:  collFlagWrite,
		store:  "row_batch_upd",
		engine: wireEngineRow,
		pkIdx:  0,
		cols:   cols,
	}))[:4])

	const nRows = 500
	padA := strings.Repeat("a", 4000)
	padB := strings.Repeat("b", 4000)

	ins := []byte{collOpPrefix, collSubMutBatch}
	ins = le.AppendUint32(ins, h)
	ins = append(ins, 0)
	ins = le.AppendUint32(ins, nRows)
	for i := int64(1); i <= nRows; i++ {
		ins = append(ins, collMutInsert)
		ins = encodeTestRow(ins, cols, []testCell{
			{i64: i},
			{i64: i},
			{str: fmt.Sprintf("%06d-%s", i, padA)},
		})
	}
	tc.mustCall(ins)
	tc.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1})

	getRow := func(id int64) (int64, string) {
		t.Helper()
		g := []byte{collOpPrefix, collSubGet}
		g = le.AppendUint32(g, h)
		g = append(g, 0)
		g = le.AppendUint64(g, uint64(id))
		g = le.AppendUint64(g, 0)
		resp := tc.mustCall(g)
		if len(resp) < 1 || resp[0] != 1 {
			t.Fatalf("row %d not found", id)
		}
		cells, _ := decodeTestRow(t, resp[1:], []byte{colTypeInt8, colTypeInt8, colTypeText})
		return cells[1].i64, cells[2].str
	}

	// 1. 500-row batched UPDATE on EngineRow (template_v1) with 4 KiB payloads.
	upd := []byte{collOpPrefix, collSubMutBatch}
	upd = le.AppendUint32(upd, h)
	upd = append(upd, 0)
	upd = le.AppendUint32(upd, nRows)
	for i := int64(1); i <= nRows; i++ {
		upd = append(upd, collMutUpdate)
		upd = le.AppendUint64(upd, uint64(i))
		upd = le.AppendUint64(upd, 0)
		upd = encodeTestRow(upd, cols, []testCell{
			{i64: i},
			{i64: i + 10000},
			{str: fmt.Sprintf("%06d-%s", i, padB)},
		})
	}
	start := time.Now()
	tc.mustCall(upd)
	tc.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1})
	updDur := time.Since(start)
	t.Logf("500-row 4 KiB template_v1 UPDATE committed in %v", updDur)

	for _, id := range []int64{1, 123, 250, 500} {
		v, p := getRow(id)
		wantP := fmt.Sprintf("%06d-%s", id, padB)
		if v != id+10000 || p != wantP {
			t.Fatalf("row %d after 500-row batch update: val=%d want %d, payload match=%v", id, v, id+10000, p == wantP)
		}
	}

	// 2. Duplicate-PK same-txn sequential update ordering.
	dupUpd := []byte{collOpPrefix, collSubMutBatch}
	dupUpd = le.AppendUint32(dupUpd, h)
	dupUpd = append(dupUpd, 0)
	dupSeq := []struct {
		id  int64
		val int64
		tag string
	}{
		{10, 1001, "first-10"},
		{11, 1101, "first-11"},
		{10, 1002, "second-10"},
		{12, 1201, "only-12"},
		{10, 1003, "final-10"},
		{11, 1102, "final-11"},
	}
	dupUpd = le.AppendUint32(dupUpd, uint32(len(dupSeq)))
	for _, s := range dupSeq {
		dupUpd = append(dupUpd, collMutUpdate)
		dupUpd = le.AppendUint64(dupUpd, uint64(s.id))
		dupUpd = le.AppendUint64(dupUpd, 0)
		dupUpd = encodeTestRow(dupUpd, cols, []testCell{
			{i64: s.id},
			{i64: s.val},
			{str: s.tag},
		})
	}
	tc.mustCall(dupUpd)
	tc.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1})
	if v, p := getRow(10); v != 1003 || p != "final-10" {
		t.Fatalf("dup-PK ordering row 10: got (%d, %q), want (1003, final-10)", v, p)
	}
	if v, p := getRow(11); v != 1102 || p != "final-11" {
		t.Fatalf("dup-PK ordering row 11: got (%d, %q), want (1102, final-11)", v, p)
	}
	if v, p := getRow(12); v != 1201 || p != "only-12" {
		t.Fatalf("dup-PK ordering row 12: got (%d, %q), want (1201, only-12)", v, p)
	}

	// 3. Rollback on missing PK in a multi-row UPDATE batch (wire path).
	missUpd := []byte{collOpPrefix, collSubMutBatch}
	missUpd = le.AppendUint32(missUpd, h)
	missUpd = append(missUpd, 0)
	missUpd = le.AppendUint32(missUpd, 3)
	for _, id := range []int64{20, 21, 999999} {
		missUpd = append(missUpd, collMutUpdate)
		missUpd = le.AppendUint64(missUpd, uint64(id))
		missUpd = le.AppendUint64(missUpd, 0)
		missUpd = encodeTestRow(missUpd, cols, []testCell{
			{i64: id},
			{i64: 777777},
			{str: "should-not-commit"},
		})
	}
	tc.mustCall(missUpd)
	if msg := mustErrMsg(t, tc, []byte{collOpPrefix, collSubTxnEnd, 1}); !strings.Contains(msg, errMissingRow.Error()) {
		t.Fatalf("expected missing row error, got: %s", msg)
	}
	for _, id := range []int64{20, 21} {
		v, _ := getRow(id)
		if v != id+10000 {
			t.Fatalf("row %d mutated despite missing-PK batch error: got val=%d want %d", id, v, id+10000)
		}
	}

	// 4. Mid-apply rollback after UpdateTemplateV1PatchBatch has actually written to TreeDB:
	// force syncDurability failure and verify EVERY touched row is restored cleanly!
	owner.colMu.Lock()
	entry := owner.colHandles["row_batch_upd"]
	owner.colMu.Unlock()
	if entry == nil || !entry.isTemplateV1 {
		t.Fatalf("expected template_v1 collEntry for row_batch_upd")
	}
	cs := &collSession{owner: owner}
	ops := make([]stagedMutOp, 0, 25)
	for id := int64(30); id < 55; id++ {
		pk, err := encodePKBytes(colTypeInt8, collCell{i64: id})
		if err != nil {
			t.Fatalf("encodePKBytes: %v", err)
		}
		ops = append(ops, stagedMutOp{
			op:    collMutUpdate,
			oldPK: pk,
			newPK: pk,
			cells: []collCell{
				{i64: id},
				{i64: 888888},
				{str: "must-be-rolled-back"},
			},
		})
	}
	forcedErr := errors.New("forced sync durability failure")
	err := cs.applyOpsToCollection(entry, ops, nil, func() error { return forcedErr })
	if !errors.Is(err, forcedErr) {
		t.Fatalf("expected forced sync error, got %v", err)
	}
	for id := int64(30); id < 55; id++ {
		v, p := getRow(id)
		wantP := fmt.Sprintf("%06d-%s", id, padB)
		if v != id+10000 || p != wantP {
			t.Fatalf("row %d not restored after UpdateTemplateV1PatchBatch rollback: val=%d want %d, payload match=%v", id, v, id+10000, p == wantP)
		}
	}

	// 5. Mid-apply rollback when a multi-row UpdateTemplateV1PatchBatch is followed by a failing op
	// (e.g. second run updates PK 60..64, then a batch insert collides or invalid patch occurs) -> verify
	// all rows mutated by the earlier UpdateTemplateV1PatchBatch run are restored!
	// Specifically test: update rows 60..69, then duplicate PK 60 update whose cell fails buildTemplateV1Patches?
	// Or test: update rows 60..64, delete row 65, then force sync error so BOTH UpdateTemplateV1PatchBatch and DeleteBatch roll back!
	mixedOps := make([]stagedMutOp, 0, 7)
	for id := int64(60); id < 65; id++ {
		pk, err := encodePKBytes(colTypeInt8, collCell{i64: id})
		if err != nil {
			t.Fatalf("encodePKBytes: %v", err)
		}
		mixedOps = append(mixedOps, stagedMutOp{
			op:    collMutUpdate,
			oldPK: pk,
			newPK: pk,
			cells: []collCell{
				{i64: id},
				{i64: 999999},
				{str: "mixed-rollback"},
			},
		})
	}
	pk65, err := encodePKBytes(colTypeInt8, collCell{i64: 65})
	if err != nil {
		t.Fatalf("encodePKBytes: %v", err)
	}
	mixedOps = append(mixedOps, stagedMutOp{
		op:    collMutDelete,
		oldPK: pk65,
	})
	err = cs.applyOpsToCollection(entry, mixedOps, nil, func() error { return forcedErr })
	if !errors.Is(err, forcedErr) {
		t.Fatalf("expected forced sync error on mixed batch, got %v", err)
	}
	for id := int64(60); id <= 65; id++ {
		v, p := getRow(id)
		wantP := fmt.Sprintf("%06d-%s", id, padB)
		if v != id+10000 || p != wantP {
			t.Fatalf("row %d not restored after mixed batch rollback: val=%d want %d, payload match=%v", id, v, id+10000, p == wantP)
		}
	}
}
