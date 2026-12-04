package main

import (
	"bytes"
	"encoding/binary"
	"math"
	"net"
	"strings"
	"testing"
)

func openTestOwner(t *testing.T, dir string) (*fdwOwner, func()) {
	t.Helper()
	owner, err := openFDWOwner(dir)
	if err != nil {
		t.Fatalf("openFDWOwner: %v", err)
	}
	return owner, func() {
		if err := owner.Close(); err != nil {
			t.Errorf("owner.Close: %v", err)
		}
	}
}

func startOwnerClient(t *testing.T, owner *fdwOwner) (*testClient, func()) {
	t.Helper()
	c1, c2 := net.Pipe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		sessionWithOwner(c2, owner, testSecret)
	}()
	tc := newTestClient(t, c1)
	return tc, func() {
		_ = c1.Close()
		<-done
	}
}

func appendU16Str(dst []byte, s string) []byte {
	dst = le.AppendUint16(dst, uint16(len(s)))
	return append(dst, s...)
}

func appendU32Bytes(dst []byte, b []byte) []byte {
	dst = le.AppendUint32(dst, uint32(len(b)))
	return append(dst, b...)
}

type testColSpec struct {
	name    string
	typ     byte
	notNull bool
}

type testOpenReq struct {
	flags        byte
	store        string
	engine       byte
	pkIdx        uint16
	docFormat    string
	indexesOpt   string
	columnsOpt   string
	sortKeyOpt   string
	vectorCol    string
	vectorDim    uint32
	vectorMetric string
	cols         []testColSpec
}

func buildOpenReq(r testOpenReq) []byte {
	out := []byte{collOpPrefix, collSubOpen, r.flags}
	out = appendU16Str(out, r.store)
	out = append(out, r.engine)
	out = le.AppendUint16(out, r.pkIdx)
	out = appendU16Str(out, r.docFormat)
	out = appendU16Str(out, r.indexesOpt)
	out = appendU16Str(out, r.columnsOpt)
	out = appendU16Str(out, r.sortKeyOpt)
	out = appendU16Str(out, r.vectorCol)
	out = le.AppendUint32(out, r.vectorDim)
	out = appendU16Str(out, r.vectorMetric)
	out = le.AppendUint16(out, uint16(len(r.cols)))
	for _, c := range r.cols {
		out = appendU16Str(out, c.name)
		out = append(out, c.typ)
		if c.notNull {
			out = append(out, 1)
		} else {
			out = append(out, 0)
		}
	}
	return out
}

type testCell struct {
	isNull bool
	i64    int64
	i32    int32
	f64    float64
	b      bool
	str    string
	raw    []byte
	vec    []float32
}

func encodeTestRow(dst []byte, cols []testColSpec, vals []testCell) []byte {
	bmLen := (len(cols) + 7) / 8
	bmStart := len(dst)
	dst = append(dst, make([]byte, bmLen)...)
	for i, c := range cols {
		if vals[i].isNull {
			dst[bmStart+i/8] |= 1 << uint(i%8)
			continue
		}
		switch c.typ {
		case colTypeInt8:
			dst = le.AppendUint64(dst, uint64(vals[i].i64))
		case colTypeInt4:
			dst = le.AppendUint32(dst, uint32(vals[i].i32))
		case colTypeFloat8:
			dst = le.AppendUint64(dst, math.Float64bits(vals[i].f64))
		case colTypeBool:
			if vals[i].b {
				dst = append(dst, 1)
			} else {
				dst = append(dst, 0)
			}
		case colTypeText, colTypeJSONB:
			dst = appendU32Bytes(dst, []byte(vals[i].str))
		case colTypeBytea:
			dst = appendU32Bytes(dst, vals[i].raw)
		case colTypeFloat4Array:
			dst = le.AppendUint32(dst, uint32(len(vals[i].vec)))
			for _, f := range vals[i].vec {
				dst = le.AppendUint32(dst, math.Float32bits(f))
			}
		}
	}
	return dst
}

func decodeTestRow(t *testing.T, p []byte, types []byte) ([]testCell, []byte) {
	t.Helper()
	bmLen := (len(types) + 7) / 8
	if len(p) < bmLen {
		t.Fatalf("short row bitmap: len=%d need=%d", len(p), bmLen)
	}
	bm := p[:bmLen]
	p = p[bmLen:]
	out := make([]testCell, len(types))
	for i, typ := range types {
		if (bm[i/8]>>uint(i%8))&1 != 0 {
			out[i].isNull = true
			continue
		}
		switch typ {
		case colTypeInt8:
			out[i].i64 = int64(le.Uint64(p[:8]))
			p = p[8:]
		case colTypeInt4:
			out[i].i32 = int32(le.Uint32(p[:4]))
			p = p[4:]
		case colTypeFloat8:
			out[i].f64 = math.Float64frombits(le.Uint64(p[:8]))
			p = p[8:]
		case colTypeBool:
			out[i].b = p[0] != 0
			p = p[1:]
		case colTypeText, colTypeJSONB, colTypeNumericText:
			n := int(le.Uint32(p[:4]))
			p = p[4:]
			out[i].str = string(p[:n])
			p = p[n:]
		case colTypeBytea:
			n := int(le.Uint32(p[:4]))
			p = p[4:]
			out[i].raw = append([]byte(nil), p[:n]...)
			p = p[n:]
		case colTypeFloat4Array:
			dim := int(le.Uint32(p[:4]))
			p = p[4:]
			v := make([]float32, dim)
			for k := 0; k < dim; k++ {
				v[k] = math.Float32frombits(le.Uint32(p[:4]))
				p = p[4:]
			}
			out[i].vec = v
		default:
			t.Fatalf("unknown type %d", typ)
		}
	}
	return out, p
}

func encodePKCell(dst []byte, typ byte, val testCell) []byte {
	switch typ {
	case colTypeInt8:
		return le.AppendUint64(dst, uint64(val.i64))
	case colTypeInt4:
		return le.AppendUint64(dst, uint64(int64(val.i32)))
	case colTypeText:
		return appendU32Bytes(dst, []byte(val.str))
	default:
		panic("unsupported pk type")
	}
}

func TestCollectionRowEngine_TypedRoundTripAndPrecision(t *testing.T) {
	dir := t.TempDir()
	owner, closeOwner := openTestOwner(t, dir)
	tc, closeClient := startOwnerClient(t, owner)

	cols := []testColSpec{
		{name: "id", typ: colTypeInt8, notNull: true},
		{name: "i4", typ: colTypeInt4, notNull: false},
		{name: "score", typ: colTypeFloat8, notNull: false},
		{name: "active", typ: colTypeBool, notNull: false},
		{name: "name", typ: colTypeText, notNull: false},
		{name: "payload", typ: colTypeBytea, notNull: false},
		{name: "meta", typ: colTypeJSONB, notNull: false},
		{name: "emb", typ: colTypeFloat4Array, notNull: false},
	}

	openResp := tc.mustCall(buildOpenReq(testOpenReq{
		flags:      collFlagWrite,
		store:      "orders_row",
		engine:     wireEngineRow,
		pkIdx:      0,
		indexesOpt: "i4",
		cols:       cols,
	}))
	handle := le.Uint32(openResp[:4])

	bigID := int64(9007199254740993) // > 2^53!
	negBigID := int64(-9007199254740993)
	rawBin := []byte{0x00, 0x01, 0xff, 0xfe, 0x00, 0x7f, 0x80}

	// Insert 2 rows (one with all values including binary NULs + >2^53 int64, one with NULLs).
	mut := []byte{collOpPrefix, collSubMutBatch}
	mut = le.AppendUint32(mut, handle)
	mut = append(mut, 0) // autocommit
	mut = le.AppendUint32(mut, 2)
	mut = append(mut, collMutInsert)
	mut = encodeTestRow(mut, cols, []testCell{
		{i64: bigID},
		{i32: 42},
		{f64: 3.141592653589793},
		{b: true},
		{str: "alpha"},
		{raw: rawBin},
		{str: `{"tier":"gold","n":7}`},
		{vec: []float32{1.0, 2.5, -0.5}},
	})
	mut = append(mut, collMutInsert)
	mut = encodeTestRow(mut, cols, []testCell{
		{i64: negBigID},
		{isNull: true},
		{isNull: true},
		{b: false},
		{isNull: true},
		{isNull: true},
		{isNull: true},
		{isNull: true},
	})
	tc.mustCall(mut)
	tc.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1}) // flush + sync

	// Point Get bigID
	getReq := []byte{collOpPrefix, collSubGet}
	getReq = le.AppendUint32(getReq, handle)
	getReq = append(getReq, 0)
	getReq = encodePKCell(getReq, colTypeInt8, testCell{i64: bigID})
	getReq = le.AppendUint64(getReq, 0) // all cols
	getResp := tc.mustCall(getReq)
	if getResp[0] != 1 {
		t.Fatalf("expected row found")
	}
	types := []byte{colTypeInt8, colTypeInt4, colTypeFloat8, colTypeBool, colTypeText, colTypeBytea, colTypeJSONB, colTypeFloat4Array}
	got, rest := decodeTestRow(t, getResp[1:], types)
	if len(rest) != 0 {
		t.Fatalf("trailing bytes=%d", len(rest))
	}
	if got[0].i64 != bigID || got[1].i32 != 42 || got[2].f64 != 3.141592653589793 || !got[3].b ||
		got[4].str != "alpha" || !bytes.Equal(got[5].raw, rawBin) ||
		!strings.Contains(got[6].str, `"gold"`) || len(got[7].vec) != 3 || got[7].vec[1] != 2.5 {
		t.Fatalf("roundtrip mismatch: %+v", got)
	}

	// PatchRow via UPDATE
	upd := []byte{collOpPrefix, collSubMutBatch}
	upd = le.AppendUint32(upd, handle)
	upd = append(upd, 0)
	upd = le.AppendUint32(upd, 1)
	upd = append(upd, collMutUpdate)
	upd = encodePKCell(upd, colTypeInt8, testCell{i64: bigID})
	upd = le.AppendUint64(upd, (1<<4)|(1<<5)) // changed name + payload
	newBin := []byte{0xde, 0xad, 0xbe, 0xef, 0x00}
	upd = encodeTestRow(upd, cols, []testCell{
		{i64: bigID},
		{i32: 42},
		{f64: 3.141592653589793},
		{b: true},
		{str: "beta"},
		{raw: newBin},
		{str: `{"tier":"gold","n":7}`},
		{vec: []float32{1.0, 2.5, -0.5}},
	})
	tc.mustCall(upd)
	tc.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1})

	// Close & reopen owner to verify crash/restart durability + schema drift rejection!
	closeClient()
	closeOwner()

	owner2, closeOwner2 := openTestOwner(t, dir)
	defer closeOwner2()
	tc2, closeClient2 := startOwnerClient(t, owner2)
	defer closeClient2()

	// Schema drift: wrong engine must fail closed!
	if _, err := tc2.call(buildOpenReq(testOpenReq{
		store:  "orders_row",
		engine: wireEngineDocument,
		pkIdx:  0,
		cols:   cols,
	})); err == nil || !strings.Contains(err.Error(), "ERR_SCHEMA_DRIFT") {
		t.Fatalf("expected ERR_SCHEMA_DRIFT on engine mismatch, got: %v", err)
	}

	// Schema drift: wrong column type must fail closed!
	badCols := append([]testColSpec(nil), cols...)
	badCols[4].typ = colTypeInt8
	if _, err := tc2.call(buildOpenReq(testOpenReq{
		store:  "orders_row",
		engine: wireEngineRow,
		pkIdx:  0,
		cols:   badCols,
	})); err == nil || !strings.Contains(err.Error(), "ERR_SCHEMA_DRIFT") {
		t.Fatalf("expected ERR_SCHEMA_DRIFT on column type mismatch, got: %v", err)
	}

	// Valid reopen reads updated row durably!
	openResp2 := tc2.mustCall(buildOpenReq(testOpenReq{
		store:      "orders_row",
		engine:     wireEngineRow,
		pkIdx:      0,
		indexesOpt: "i4",
		cols:       cols,
	}))
	handle2 := le.Uint32(openResp2[:4])
	getReq2 := []byte{collOpPrefix, collSubGet}
	getReq2 = le.AppendUint32(getReq2, handle2)
	getReq2 = append(getReq2, 0)
	getReq2 = encodePKCell(getReq2, colTypeInt8, testCell{i64: bigID})
	getReq2 = le.AppendUint64(getReq2, 0)
	getResp2 := tc2.mustCall(getReq2)
	if getResp2[0] != 1 {
		t.Fatalf("expected row after reopen")
	}
	got2, _ := decodeTestRow(t, getResp2[1:], types)
	if got2[4].str != "beta" || !bytes.Equal(got2[5].raw, newBin) {
		t.Fatalf("post-reopen mismatch: name=%q bin=%x", got2[4].str, got2[5].raw)
	}
}

func TestCollectionExplicitTxnContract(t *testing.T) {
	dir := t.TempDir()
	owner, closeOwner := openTestOwner(t, dir)
	defer closeOwner()
	tcA, closeA := startOwnerClient(t, owner)
	defer closeA()
	tcB, closeB := startOwnerClient(t, owner)
	defer closeB()

	cols := []testColSpec{
		{name: "id", typ: colTypeInt8, notNull: true},
		{name: "val", typ: colTypeText, notNull: true},
		{name: "blob", typ: colTypeBytea, notNull: false},
	}

	openA := func(flags byte) uint32 {
		r := tcA.mustCall(buildOpenReq(testOpenReq{flags: flags, store: "txn_tbl", engine: wireEngineRow, pkIdx: 0, cols: cols}))
		return le.Uint32(r[:4])
	}
	openB := func(flags byte) uint32 {
		r := tcB.mustCall(buildOpenReq(testOpenReq{flags: flags, store: "txn_tbl", engine: wireEngineRow, pkIdx: 0, cols: cols}))
		return le.Uint32(r[:4])
	}

	// Seed row 1 via autocommit
	hA := openA(collFlagWrite)
	mut := []byte{collOpPrefix, collSubMutBatch}
	mut = le.AppendUint32(mut, hA)
	mut = append(mut, 0)
	mut = le.AppendUint32(mut, 1)
	mut = append(mut, collMutInsert)
	mut = encodeTestRow(mut, cols, []testCell{{i64: 1}, {str: "v1"}, {isNull: true}})
	tcA.mustCall(mut)
	tcA.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1})

	// 1. Explicit BEGIN read-only: pinned snapshot isolation!
	hA = openA(collFlagExplicitTxn)
	get1 := []byte{collOpPrefix, collSubGet}
	get1 = le.AppendUint32(get1, hA)
	get1 = append(get1, collFlagExplicitTxn)
	get1 = encodePKCell(get1, colTypeInt8, testCell{i64: 1})
	get1 = le.AppendUint64(get1, 0)
	resp1 := tcA.mustCall(get1)
	row1, _ := decodeTestRow(t, resp1[1:], []byte{colTypeInt8, colTypeText, colTypeBytea})
	if row1[1].str != "v1" {
		t.Fatalf("got %q want v1", row1[1].str)
	}

	// Session B updates row 1 to "v2" and commits.
	hB := openB(collFlagWrite)
	updB := []byte{collOpPrefix, collSubMutBatch}
	updB = le.AppendUint32(updB, hB)
	updB = append(updB, 0)
	updB = le.AppendUint32(updB, 1)
	updB = append(updB, collMutUpdate)
	updB = encodePKCell(updB, colTypeInt8, testCell{i64: 1})
	updB = le.AppendUint64(updB, 1<<1)
	updB = encodeTestRow(updB, cols, []testCell{{i64: 1}, {str: "v2"}, {isNull: true}})
	tcB.mustCall(updB)
	tcB.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1})

	// Session A (still in BEGIN read-only) MUST still see "v1"!
	resp1Again := tcA.mustCall(get1)
	row1Again, _ := decodeTestRow(t, resp1Again[1:], []byte{colTypeInt8, colTypeText, colTypeBytea})
	if row1Again[1].str != "v1" {
		t.Fatalf("pinned snapshot broken: got %q want v1", row1Again[1].str)
	}
	tcA.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1})

	// 2. Explicit BEGIN multi-statement writes: ROLLBACK discards cleanly; RYW fails closed!
	hA = openA(collFlagWrite | collFlagExplicitTxn)
	stageInsert := func(id int64, val string, blob []byte) error {
		m := []byte{collOpPrefix, collSubMutBatch}
		m = le.AppendUint32(m, hA)
		m = append(m, collFlagExplicitTxn)
		m = le.AppendUint32(m, 1)
		m = append(m, collMutInsert)
		m = encodeTestRow(m, cols, []testCell{{i64: id}, {str: val}, {isNull: blob == nil, raw: blob}})
		_, err := tcA.call(m)
		return err
	}
	if err := stageInsert(10, "staged10", nil); err != nil {
		t.Fatalf("stageInsert 10: %v", err)
	}
	if err := stageInsert(11, "staged11", nil); err != nil {
		t.Fatalf("stageInsert 11: %v", err)
	}
	// Mid-txn RYW read MUST fail closed with ERR_RYW!
	if _, err := tcA.call(get1); err == nil || !strings.Contains(err.Error(), "ERR_RYW") {
		t.Fatalf("expected ERR_RYW on mid-txn read after staged writes, got: %v", err)
	}
	// Note: FrameError calls s.finish(false) on server; verify row 10 & 11 were NOT leaked!
	hB = openB(0)
	checkB := []byte{collOpPrefix, collSubGet}
	checkB = le.AppendUint32(checkB, hB)
	checkB = append(checkB, 0)
	checkB = encodePKCell(checkB, colTypeInt8, testCell{i64: 10})
	checkB = le.AppendUint64(checkB, 0)
	if r := tcB.mustCall(checkB); r[0] != 0 {
		t.Fatalf("staged row 10 leaked after abort!")
	}

	// Explicit ROLLBACK test:
	hA = openA(collFlagWrite | collFlagExplicitTxn)
	if err := stageInsert(12, "rollback12", nil); err != nil {
		t.Fatalf("stageInsert 12: %v", err)
	}
	tcA.mustCall([]byte{collOpPrefix, collSubTxnEnd, 0}) // ROLLBACK
	checkB12 := []byte{collOpPrefix, collSubGet}
	checkB12 = le.AppendUint32(checkB12, hB)
	checkB12 = append(checkB12, 0)
	checkB12 = encodePKCell(checkB12, colTypeInt8, testCell{i64: 12})
	checkB12 = le.AppendUint64(checkB12, 0)
	if r := tcB.mustCall(checkB12); r[0] != 0 {
		t.Fatalf("staged row 12 leaked after ROLLBACK!")
	}

	// Explicit COMMIT test:
	hA = openA(collFlagWrite | collFlagExplicitTxn)
	if err := stageInsert(20, "commit20", nil); err != nil {
		t.Fatalf("stageInsert 20: %v", err)
	}
	if err := stageInsert(21, "commit21", nil); err != nil {
		t.Fatalf("stageInsert 21: %v", err)
	}
	tcA.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1}) // COMMIT
	checkB20 := []byte{collOpPrefix, collSubGet}
	checkB20 = le.AppendUint32(checkB20, hB)
	checkB20 = append(checkB20, 0)
	checkB20 = encodePKCell(checkB20, colTypeInt8, testCell{i64: 20})
	checkB20 = le.AppendUint64(checkB20, 0)
	if r := tcB.mustCall(checkB20); r[0] != 1 {
		t.Fatalf("expected committed row 20 visible!")
	}

	// 3. 64 MiB staging cap fail-closed!
	hA = openA(collFlagWrite | collFlagExplicitTxn)
	bigBlob := make([]byte, 1<<20) // 1 MiB per row -> 65 rows > 64 MiB
	var capErr error
	for i := int64(1000); i < 1070; i++ {
		if err := stageInsert(i, "big", bigBlob); err != nil {
			capErr = err
			break
		}
	}
	if capErr == nil || !strings.Contains(capErr.Error(), "ERR_STAGING_LIMIT") {
		t.Fatalf("expected ERR_STAGING_LIMIT when exceeding 64 MiB staging, got: %v", capErr)
	}
}

func TestCollectionEngines_DocumentColumnHybridVectorAndQuery(t *testing.T) {
	dir := t.TempDir()
	owner, closeOwner := openTestOwner(t, dir)
	defer closeOwner()
	tc, closeClient := startOwnerClient(t, owner)
	defer closeClient()

	// 1. Legacy KV coexists untouched on the same owner!
	tc.mustCall(append([]byte{'B'}, []byte("bench")...))
	kvMut := []byte{'M'}
	kvMut = le.AppendUint32(kvMut, 1)
	kvMut = append(kvMut, 1)
	kvMut = le.AppendUint64(kvMut, 77)
	kvMut = le.AppendUint64(kvMut, 3)
	kvMut = le.AppendUint32(kvMut, 3)
	kvMut = append(kvMut, "xyz"...)
	tc.mustCall(kvMut)
	tc.mustCall([]byte{'C'})

	// 2. Column engine + GROUP BY aggregate pushdown -> collection_column_agg!
	colCols := []testColSpec{
		{name: "id", typ: colTypeInt8, notNull: true},
		{name: "region", typ: colTypeText, notNull: true},
		{name: "amount", typ: colTypeInt8, notNull: true},
	}
	hCol := le.Uint32(tc.mustCall(buildOpenReq(testOpenReq{
		flags:      collFlagWrite,
		store:      "events_col",
		engine:     wireEngineColumn,
		pkIdx:      0,
		columnsOpt: "region,amount",
		sortKeyOpt: "region:asc",
		cols:       colCols,
	}))[:4])

	insCol := []byte{collOpPrefix, collSubMutBatch}
	insCol = le.AppendUint32(insCol, hCol)
	insCol = append(insCol, 0)
	insCol = le.AppendUint32(insCol, 4)
	rows := []struct {
		id  int64
		reg string
		amt int64
	}{
		{1, "us", 10},
		{2, "us", 25},
		{3, "eu", 40},
		{4, "eu", 60},
	}
	for _, r := range rows {
		insCol = append(insCol, collMutInsert)
		insCol = encodeTestRow(insCol, colCols, []testCell{{i64: r.id}, {str: r.reg}, {i64: r.amt}})
	}
	tc.mustCall(insCol)
	tc.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1})

	// 2a. GROUP BY region: COUNT(*) -> MUST hit RouteColumnSidecar (collection_column_agg)!
	qColCount := []byte{collOpPrefix, collSubQueryOpen}
	qColCount = le.AppendUint32(qColCount, hCol)
	qColCount = append(qColCount, collQueryFlagIsAgg)
	qColCount = le.AppendUint16(qColCount, 2)
	qColCount = append(qColCount, collAggGroupKey)
	qColCount = le.AppendUint16(qColCount, 1)
	qColCount = append(qColCount, colTypeText)
	qColCount = appendU16Str(qColCount, "")
	qColCount = append(qColCount, collAggCountStar)
	qColCount = le.AppendUint16(qColCount, 0xFFFF)
	qColCount = append(qColCount, colTypeInt8)
	qColCount = appendU16Str(qColCount, "")
	qColCount = le.AppendUint16(qColCount, 0) // 0 preds
	qColCount = le.AppendUint16(qColCount, 1) // ORDER BY region ASC
	qColCount = le.AppendUint16(qColCount, 1)
	qColCount = appendU16Str(qColCount, "")
	qColCount = append(qColCount, 0)
	qColCount = le.AppendUint64(qColCount, ^uint64(0))
	qColCount = le.AppendUint64(qColCount, 0)
	ccResp := tc.mustCall(qColCount)
	ccLen := int(le.Uint16(ccResp[:2]))
	ccRoute := string(ccResp[2 : 2+ccLen])
	if ccRoute != "collection_column_agg" {
		t.Fatalf("expected collection_column_agg route for GROUP BY COUNT(*), got %q", ccRoute)
	}

	// 2b. GROUP BY region: COUNT(*), SUM(amount), MIN(amount), MAX(amount), AVG(amount)
	qAgg := []byte{collOpPrefix, collSubQueryOpen}
	qAgg = le.AppendUint32(qAgg, hCol)
	qAgg = append(qAgg, collQueryFlagIsAgg)
	qAgg = le.AppendUint16(qAgg, 6)
	qAgg = append(qAgg, collAggGroupKey)
	qAgg = le.AppendUint16(qAgg, 1)
	qAgg = append(qAgg, colTypeText)
	qAgg = appendU16Str(qAgg, "")
	qAgg = append(qAgg, collAggCountStar)
	qAgg = le.AppendUint16(qAgg, 0xFFFF)
	qAgg = append(qAgg, colTypeInt8)
	qAgg = appendU16Str(qAgg, "")
	qAgg = append(qAgg, collAggSum)
	qAgg = le.AppendUint16(qAgg, 2)
	qAgg = append(qAgg, colTypeInt8)
	qAgg = appendU16Str(qAgg, "")
	qAgg = append(qAgg, collAggMin)
	qAgg = le.AppendUint16(qAgg, 2)
	qAgg = append(qAgg, colTypeInt8)
	qAgg = appendU16Str(qAgg, "")
	qAgg = append(qAgg, collAggMax)
	qAgg = le.AppendUint16(qAgg, 2)
	qAgg = append(qAgg, colTypeInt8)
	qAgg = appendU16Str(qAgg, "")
	qAgg = append(qAgg, collAggAvg)
	qAgg = le.AppendUint16(qAgg, 2)
	qAgg = append(qAgg, colTypeFloat8)
	qAgg = appendU16Str(qAgg, "")
	qAgg = le.AppendUint16(qAgg, 0)
	qAgg = le.AppendUint16(qAgg, 1)
	qAgg = le.AppendUint16(qAgg, 1)
	qAgg = appendU16Str(qAgg, "")
	qAgg = append(qAgg, 0)
	qAgg = le.AppendUint64(qAgg, ^uint64(0))
	qAgg = le.AppendUint64(qAgg, 0)

	aggResp := tc.mustCall(qAgg)
	rLen := int(le.Uint16(aggResp[:2]))
	p := aggResp[2+rLen:]
	_ = le.Uint64(p[:8])
	p = p[8:]
	rowFlags := le.Uint32(p[:4])
	p = p[4:]
	nRows := int(rowFlags & 0x7fffffff)
	if nRows != 2 {
		t.Fatalf("expected 2 groups, got %d", nRows)
	}
	aggTypes := []byte{colTypeText, colTypeInt8, colTypeInt8, colTypeInt8, colTypeInt8, colTypeFloat8}
	g0, p := decodeTestRow(t, p, aggTypes)
	g1, _ := decodeTestRow(t, p, aggTypes)
	if g0[0].str != "eu" || g0[1].i64 != 2 || g0[2].i64 != 100 || g0[3].i64 != 40 || g0[4].i64 != 60 || g0[5].f64 != 50.0 ||
		g1[0].str != "us" || g1[1].i64 != 2 || g1[2].i64 != 35 || g1[3].i64 != 10 || g1[4].i64 != 25 || g1[5].f64 != 17.5 {
		t.Fatalf("group mismatch: g0=%+v g1=%+v", g0, g1)
	}

	// 2c. Document engine (JSONB + secondary index) + Hybrid engine (JSONB + column sidecars)!
	docCols := []testColSpec{
		{name: "id", typ: colTypeInt8, notNull: true},
		{name: "doc", typ: colTypeJSONB, notNull: true},
	}
	hDoc := le.Uint32(tc.mustCall(buildOpenReq(testOpenReq{
		flags:      collFlagWrite,
		store:      "docs_jsonb",
		engine:     wireEngineDocument,
		pkIdx:      0,
		indexesOpt: "doc.cat",
		cols:       docCols,
	}))[:4])
	insDoc := []byte{collOpPrefix, collSubMutBatch}
	insDoc = le.AppendUint32(insDoc, hDoc)
	insDoc = append(insDoc, 0)
	insDoc = le.AppendUint32(insDoc, 2)
	insDoc = append(insDoc, collMutInsert)
	insDoc = encodeTestRow(insDoc, docCols, []testCell{{i64: 1}, {str: `{"cat":"books","price":12}`}})
	insDoc = append(insDoc, collMutInsert)
	insDoc = encodeTestRow(insDoc, docCols, []testCell{{i64: 2}, {str: `{"cat":"toys","price":25}`}})
	tc.mustCall(insDoc)
	tc.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1})

	hHyb := le.Uint32(tc.mustCall(buildOpenReq(testOpenReq{
		flags:      collFlagWrite,
		store:      "events_hyb",
		engine:     wireEngineHybrid,
		pkIdx:      0,
		columnsOpt: "doc.region:string,doc.amount:int64",
		cols:       docCols,
	}))[:4])
	insHyb := []byte{collOpPrefix, collSubMutBatch}
	insHyb = le.AppendUint32(insHyb, hHyb)
	insHyb = append(insHyb, 0)
	insHyb = le.AppendUint32(insHyb, 2)
	insHyb = append(insHyb, collMutInsert)
	insHyb = encodeTestRow(insHyb, docCols, []testCell{{i64: 1}, {str: `{"region":"apac","amount":100}`}})
	insHyb = append(insHyb, collMutInsert)
	insHyb = encodeTestRow(insHyb, docCols, []testCell{{i64: 2}, {str: `{"region":"apac","amount":200}`}})
	tc.mustCall(insHyb)
	tc.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1})

	qHybAgg := []byte{collOpPrefix, collSubQueryOpen}
	qHybAgg = le.AppendUint32(qHybAgg, hHyb)
	qHybAgg = append(qHybAgg, collQueryFlagIsAgg)
	qHybAgg = le.AppendUint16(qHybAgg, 2)
	qHybAgg = append(qHybAgg, collAggGroupKey)
	qHybAgg = le.AppendUint16(qHybAgg, 1)
	qHybAgg = append(qHybAgg, colTypeText)
	qHybAgg = appendU16Str(qHybAgg, "region")
	qHybAgg = append(qHybAgg, collAggCountStar)
	qHybAgg = le.AppendUint16(qHybAgg, 0xFFFF)
	qHybAgg = append(qHybAgg, colTypeInt8)
	qHybAgg = appendU16Str(qHybAgg, "")
	qHybAgg = le.AppendUint16(qHybAgg, 0)
	qHybAgg = le.AppendUint16(qHybAgg, 0)
	qHybAgg = le.AppendUint64(qHybAgg, ^uint64(0))
	qHybAgg = le.AppendUint64(qHybAgg, 0)
	hybResp := tc.mustCall(qHybAgg)
	hybRLen := int(le.Uint16(hybResp[:2]))
	hybRoute := string(hybResp[2 : 2+hybRLen])
	if hybRoute != "collection_column_agg" {
		t.Fatalf("expected hybrid JSONB sidecar GROUP BY COUNT(*) to hit collection_column_agg, got %q", hybRoute)
	}

	// 3. Vector engine + filtered ANN top-K!
	vecCols := []testColSpec{
		{name: "id", typ: colTypeInt8, notNull: true},
		{name: "cat", typ: colTypeText, notNull: true},
		{name: "emb", typ: colTypeFloat4Array, notNull: true},
	}
	hVec := le.Uint32(tc.mustCall(buildOpenReq(testOpenReq{
		flags:        collFlagWrite,
		store:        "items_vec",
		engine:       wireEngineVector,
		pkIdx:        0,
		indexesOpt:   "cat",
		vectorCol:    "emb",
		vectorDim:    4,
		vectorMetric: "cosine",
		cols:         vecCols,
	}))[:4])

	insVec := []byte{collOpPrefix, collSubMutBatch}
	insVec = le.AppendUint32(insVec, hVec)
	insVec = append(insVec, 0)
	insVec = le.AppendUint32(insVec, 4)
	vecs := []struct {
		id  int64
		cat string
		emb []float32
	}{
		{1, "books", []float32{1, 0, 0, 0}},
		{2, "toys", []float32{0.99, 0.01, 0, 0}},
		{3, "books", []float32{0.7, 0.7, 0, 0}},
		{4, "books", []float32{0, 0, 1, 0}},
	}
	for _, v := range vecs {
		insVec = append(insVec, collMutInsert)
		insVec = encodeTestRow(insVec, vecCols, []testCell{{i64: v.id}, {str: v.cat}, {vec: v.emb}})
	}
	tc.mustCall(insVec)
	tc.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1})

	// Filtered ANN: WHERE cat = books ORDER BY cosine([1,0,0,0]) LIMIT 2
	qVec := []byte{collOpPrefix, collSubQueryOpen}
	qVec = le.AppendUint32(qVec, hVec)
	qVec = append(qVec, collQueryFlagIsVector)
	qVec = le.AppendUint16(qVec, 3) // id, cat, _score
	qVec = le.AppendUint16(qVec, 0)
	qVec = le.AppendUint16(qVec, 1)
	qVec = le.AppendUint16(qVec, collColScore)
	// 1 pred: cat = books
	qVec = le.AppendUint16(qVec, 1)
	qVec = le.AppendUint16(qVec, 1) // col cat
	qVec = appendU16Str(qVec, "")
	qVec = append(qVec, collPredEq)
	qVec = append(qVec, collLitText)
	qVec = appendU32Bytes(qVec, []byte("books"))
	// 0 regular orders
	qVec = le.AppendUint16(qVec, 0)
	// limit=2, offset=0
	qVec = le.AppendUint64(qVec, 2)
	qVec = le.AppendUint64(qVec, 0)
	// vector spec
	qVec = le.AppendUint16(qVec, 2) // emb
	qVec = appendU16Str(qVec, "cosine")
	qVec = le.AppendUint32(qVec, 2) // topK
	qVec = le.AppendUint32(qVec, 4) // dim
	for _, f := range []float32{1, 0, 0, 0} {
		qVec = le.AppendUint32(qVec, math.Float32bits(f))
	}
	vecResp := tc.mustCall(qVec)
	vrLen := int(le.Uint16(vecResp[:2]))
	vRoute := string(vecResp[2 : 2+vrLen])
	if vRoute != "collection_vector_filtered_ann" && vRoute != "collection_vector_ann" {
		t.Fatalf("unexpected vector route: %q", vRoute)
	}
	vp := vecResp[2+vrLen:]
	_ = le.Uint64(vp[:8])
	vp = vp[8:]
	vCount := int(le.Uint32(vp[:4]) & 0x7fffffff)
	vp = vp[4:]
	if vCount != 2 {
		t.Fatalf("expected 2 filtered vector results, got %d", vCount)
	}
	vr0, vp := decodeTestRow(t, vp, []byte{colTypeInt8, colTypeText, colTypeFloat8})
	vr1, _ := decodeTestRow(t, vp, []byte{colTypeInt8, colTypeText, colTypeFloat8})
	if vr0[0].i64 != 1 || vr0[1].str != "books" || vr1[0].i64 != 3 || vr1[1].str != "books" {
		t.Fatalf("filtered vector order mismatch: vr0=%+v vr1=%+v", vr0, vr1)
	}
	if vr0[2].f64 > 1e-6 || vr1[2].f64 <= vr0[2].f64 {
		t.Fatalf("unexpected vector distances: d0=%v d1=%v", vr0[2].f64, vr1[2].f64)
	}
	_ = binary.LittleEndian
}
