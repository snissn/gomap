package main

import (
	"bytes"
	"encoding/binary"
	"math"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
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
	tcB.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1})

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
	tcB.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1})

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
	tcB.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1})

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
		columnsOpt: "doc.region:string:not_null,doc.amount:int64",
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

func mustErrMsg(t *testing.T, tc *testClient, payload []byte) string {
	t.Helper()
	_, err := tc.call(payload)
	if err == nil {
		t.Fatalf("expected error from call, got nil")
	}
	return err.Error()
}

func TestCollectionReviewFixes_AtomicStagingAndPKUpdateRejected(t *testing.T) {
	dir := t.TempDir()
	owner, cleanup := openTestOwner(t, dir)
	defer cleanup()

	tc, closeClient := startOwnerClient(t, owner)
	defer closeClient()

	cols := []testColSpec{
		{name: "id", typ: colTypeInt8, notNull: true},
		{name: "name", typ: colTypeText, notNull: false},
	}
	h1 := le.Uint32(tc.mustCall(buildOpenReq(testOpenReq{
		flags:  collFlagWrite,
		store:  "atomic_row",
		engine: wireEngineRow,
		pkIdx:  0,
		cols:   cols,
	}))[:4])

	// Seed row 1.
	seed := []byte{collOpPrefix, collSubMutBatch}
	seed = le.AppendUint32(seed, h1)
	seed = append(seed, 0)
	seed = le.AppendUint32(seed, 1)
	seed = append(seed, collMutInsert)
	seed = encodeTestRow(seed, cols, []testCell{{i64: 1}, {str: "seed"}})
	tc.mustCall(seed)
	tc.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1})

	// 1. Explicit txn: insert 2 (new), then insert 1 (duplicate). COMMIT must fail AND leave 2 uncommitted!
	mut1 := []byte{collOpPrefix, collSubMutBatch}
	mut1 = le.AppendUint32(mut1, h1)
	mut1 = append(mut1, collFlagExplicitTxn)
	mut1 = le.AppendUint32(mut1, 2)
	mut1 = append(mut1, collMutInsert)
	mut1 = encodeTestRow(mut1, cols, []testCell{{i64: 2}, {str: "should_rollback"}})
	mut1 = append(mut1, collMutInsert)
	mut1 = encodeTestRow(mut1, cols, []testCell{{i64: 1}, {str: "dup_seed"}})
	tc.mustCall(mut1)
	if msg := mustErrMsg(t, tc, []byte{collOpPrefix, collSubTxnEnd, 1}); !strings.Contains(msg, "ERR_DUP") {
		t.Fatalf("expected ERR_DUP on conflicting COMMIT, got: %s", msg)
	}
	// Verify row 2 was NOT persisted!
	g2 := []byte{collOpPrefix, collSubGet}
	g2 = le.AppendUint32(g2, h1)
	g2 = append(g2, 0)
	g2 = le.AppendUint64(g2, 2)
	g2 = le.AppendUint64(g2, 0)
	if resp := tc.mustCall(g2); len(resp) != 1 || resp[0] != 0 {
		t.Fatalf("expected row 2 absent after failed atomic COMMIT, got resp=%x", resp)
	}

	// 2. Explicit txn: insert 3, then update missing row 999 -> COMMIT fails, row 3 NOT committed!
	mut2 := []byte{collOpPrefix, collSubMutBatch}
	mut2 = le.AppendUint32(mut2, h1)
	mut2 = append(mut2, collFlagExplicitTxn)
	mut2 = le.AppendUint32(mut2, 2)
	mut2 = append(mut2, collMutInsert)
	mut2 = encodeTestRow(mut2, cols, []testCell{{i64: 3}, {str: "should_not_persist"}})
	mut2 = append(mut2, collMutUpdate)
	mut2 = le.AppendUint64(mut2, 999)
	mut2 = le.AppendUint64(mut2, 0)
	mut2 = encodeTestRow(mut2, cols, []testCell{{i64: 999}, {str: "ghost"}})
	tc.mustCall(mut2)
	_ = mustErrMsg(t, tc, []byte{collOpPrefix, collSubTxnEnd, 1})
	g3 := []byte{collOpPrefix, collSubGet}
	g3 = le.AppendUint32(g3, h1)
	g3 = append(g3, 0)
	g3 = le.AppendUint64(g3, 3)
	g3 = le.AppendUint64(g3, 0)
	if resp := tc.mustCall(g3); len(resp) != 1 || resp[0] != 0 {
		t.Fatalf("expected row 3 absent after failed UPDATE COMMIT, got resp=%x", resp)
	}

	// 3. PK-changing UPDATE must be rejected fail-closed without deleting row 1!
	pkUpd := []byte{collOpPrefix, collSubMutBatch}
	pkUpd = le.AppendUint32(pkUpd, h1)
	pkUpd = append(pkUpd, 0)
	pkUpd = le.AppendUint32(pkUpd, 1)
	pkUpd = append(pkUpd, collMutUpdate)
	pkUpd = le.AppendUint64(pkUpd, 1) // oldPK = 1
	pkUpd = le.AppendUint64(pkUpd, 0)
	pkUpd = encodeTestRow(pkUpd, cols, []testCell{{i64: 100}, {str: "moved"}}) // newPK = 100
	if msg := mustErrMsg(t, tc, pkUpd); !strings.Contains(msg, "ERR_UNSUPPORTED") {
		t.Fatalf("expected ERR_UNSUPPORTED for PK update, got: %s", msg)
	}
	// Row 1 must still exist untouched!
	g1 := []byte{collOpPrefix, collSubGet}
	g1 = le.AppendUint32(g1, h1)
	g1 = append(g1, 0)
	g1 = le.AppendUint64(g1, 1)
	g1 = le.AppendUint64(g1, 0)
	r1 := tc.mustCall(g1)
	if len(r1) < 2 || r1[0] != 1 {
		t.Fatalf("expected row 1 intact after rejected PK update, got %x", r1)
	}
	c1, _ := decodeTestRow(t, r1[1:], []byte{colTypeInt8, colTypeText})
	if c1[1].str != "seed" {
		t.Fatalf("expected row 1 name=seed, got %q", c1[1].str)
	}

	// 4. Modifying two collections in one explicit txn fails closed.
	h2 := le.Uint32(tc.mustCall(buildOpenReq(testOpenReq{
		flags:  collFlagWrite,
		store:  "atomic_row_2",
		engine: wireEngineRow,
		pkIdx:  0,
		cols:   cols,
	}))[:4])
	mA := []byte{collOpPrefix, collSubMutBatch}
	mA = le.AppendUint32(mA, h1)
	mA = append(mA, collFlagExplicitTxn)
	mA = le.AppendUint32(mA, 1)
	mA = append(mA, collMutInsert)
	mA = encodeTestRow(mA, cols, []testCell{{i64: 10}, {str: "a"}})
	tc.mustCall(mA)

	mB := []byte{collOpPrefix, collSubMutBatch}
	mB = le.AppendUint32(mB, h2)
	mB = append(mB, collFlagExplicitTxn)
	mB = le.AppendUint32(mB, 1)
	mB = append(mB, collMutInsert)
	mB = encodeTestRow(mB, cols, []testCell{{i64: 20}, {str: "b"}})
	if msg := mustErrMsg(t, tc, mB); !strings.Contains(msg, "ERR_UNSUPPORTED") {
		t.Fatalf("expected ERR_UNSUPPORTED modifying two collections in one txn, got: %s", msg)
	}
	tc.mustCall([]byte{collOpPrefix, collSubTxnEnd, 0})
}

func TestCollectionReviewFixes_PKBoundsAndEmptyText(t *testing.T) {
	dir := t.TempDir()
	owner, cleanup := openTestOwner(t, dir)
	defer cleanup()

	tc, closeClient := startOwnerClient(t, owner)
	defer closeClient()

	// int4 PK table: out-of-range int64 GET must return NOT FOUND, not truncated match!
	i4Cols := []testColSpec{
		{name: "id", typ: colTypeInt4, notNull: true},
		{name: "v", typ: colTypeText, notNull: false},
	}
	hI4 := le.Uint32(tc.mustCall(buildOpenReq(testOpenReq{
		flags:  collFlagWrite,
		store:  "pk_i4",
		engine: wireEngineRow,
		pkIdx:  0,
		cols:   i4Cols,
	}))[:4])
	ins := []byte{collOpPrefix, collSubMutBatch}
	ins = le.AppendUint32(ins, hI4)
	ins = append(ins, 0)
	ins = le.AppendUint32(ins, 1)
	ins = append(ins, collMutInsert)
	ins = encodeTestRow(ins, i4Cols, []testCell{{i32: 1}, {str: "one"}})
	tc.mustCall(ins)
	tc.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1})

	// Query with (1<<32) + 1 = 4294967297 -> truncating to int32 would falsely match 1!
	getOOB := []byte{collOpPrefix, collSubGet}
	getOOB = le.AppendUint32(getOOB, hI4)
	getOOB = append(getOOB, 0)
	getOOB = le.AppendUint64(getOOB, uint64(1<<32)+1)
	getOOB = le.AppendUint64(getOOB, 0)
	if resp := tc.mustCall(getOOB); len(resp) != 1 || resp[0] != 0 {
		t.Fatalf("expected int4 out-of-range GET to return not-found (0), got %x", resp)
	}

	// text PK table: empty text GET returns NOT FOUND (0), not error.
	txtCols := []testColSpec{
		{name: "k", typ: colTypeText, notNull: true},
		{name: "v", typ: colTypeInt8, notNull: false},
	}
	hTxt := le.Uint32(tc.mustCall(buildOpenReq(testOpenReq{
		flags:  collFlagWrite,
		store:  "pk_txt",
		engine: wireEngineRow,
		pkIdx:  0,
		cols:   txtCols,
	}))[:4])
	getEmpty := []byte{collOpPrefix, collSubGet}
	getEmpty = le.AppendUint32(getEmpty, hTxt)
	getEmpty = append(getEmpty, 0)
	getEmpty = appendU32Bytes(getEmpty, nil)
	getEmpty = le.AppendUint64(getEmpty, 0)
	if resp := tc.mustCall(getEmpty); len(resp) != 1 || resp[0] != 0 {
		t.Fatalf("expected empty text PK GET to return not-found (0), got %x", resp)
	}
}

func TestCollectionReviewFixes_NestedJSONBSidecarNullable(t *testing.T) {
	dir := t.TempDir()
	owner, cleanup := openTestOwner(t, dir)
	defer cleanup()

	tc, closeClient := startOwnerClient(t, owner)
	defer closeClient()

	hybCols := []testColSpec{
		{name: "id", typ: colTypeInt8, notNull: true},
		{name: "doc", typ: colTypeJSONB, notNull: true},
	}
	hHyb := le.Uint32(tc.mustCall(buildOpenReq(testOpenReq{
		flags:      collFlagWrite,
		store:      "hyb_nullable",
		engine:     wireEngineHybrid,
		pkIdx:      0,
		columnsOpt: "doc.region:string,doc.amount:int64",
		cols:       hybCols,
	}))[:4])

	// Row with missing/null nested fields inside NOT NULL doc jsonb must succeed!
	ins := []byte{collOpPrefix, collSubMutBatch}
	ins = le.AppendUint32(ins, hHyb)
	ins = append(ins, 0)
	ins = le.AppendUint32(ins, 2)
	ins = append(ins, collMutInsert)
	ins = encodeTestRow(ins, hybCols, []testCell{{i64: 1}, {str: `{"extra":"only"}`}})
	ins = append(ins, collMutInsert)
	ins = encodeTestRow(ins, hybCols, []testCell{{i64: 2}, {str: `{"region":null,"amount":null}`}})
	tc.mustCall(ins)
	tc.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1})
}

func TestCollectionReviewFixes_CursorPageLimitAndCap(t *testing.T) {
	dir := t.TempDir()
	owner, cleanup := openTestOwner(t, dir)
	defer cleanup()

	tc, closeClient := startOwnerClient(t, owner)
	defer closeClient()

	cols := []testColSpec{
		{name: "id", typ: colTypeInt8, notNull: true},
		{name: "payload", typ: colTypeBytea, notNull: false},
	}
	h := le.Uint32(tc.mustCall(buildOpenReq(testOpenReq{
		flags:  collFlagWrite,
		store:  "big_rows",
		engine: wireEngineRow,
		pkIdx:  0,
		cols:   cols,
	}))[:4])

	// Insert 3 rows of 1.5 MiB each (total 4.5 MiB > 4 MiB maxFrame).
	big := bytes.Repeat([]byte{0x78}, 1500*1024)
	for id := int64(1); id <= 3; id++ {
		ins := []byte{collOpPrefix, collSubMutBatch}
		ins = le.AppendUint32(ins, h)
		ins = append(ins, 0)
		ins = le.AppendUint32(ins, 1)
		ins = append(ins, collMutInsert)
		ins = encodeTestRow(ins, cols, []testCell{{i64: id}, {raw: big}})
		tc.mustCall(ins)
	}
	tc.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1})

	// Scan all 3 rows; pagination must keep every frame within maxFrame - frameHeaderLen.
	buildScan := func() []byte {
		q := []byte{collOpPrefix, collSubQueryOpen}
		q = le.AppendUint32(q, h)
		q = append(q, 0)
		q = le.AppendUint16(q, 2)
		q = le.AppendUint16(q, 0)
		q = le.AppendUint16(q, 1)
		q = le.AppendUint16(q, 0)
		q = le.AppendUint16(q, 0)
		q = le.AppendUint64(q, ^uint64(0))
		q = le.AppendUint64(q, 0)
		return q
	}

	resp := tc.mustCall(buildScan())
	rlen := int(le.Uint16(resp[:2]))
	p := resp[2+rlen:]
	cid := le.Uint64(p[:8])
	p = p[8:]
	rflags := le.Uint32(p[:4])
	total := int(rflags & 0x7fffffff)
	term := (rflags & (1 << 31)) != 0
	for !term {
		nxt := []byte{collOpPrefix, collSubQueryNext}
		nxt = le.AppendUint64(nxt, cid)
		nresp := tc.mustCall(nxt)
		nf := le.Uint32(nresp[:4])
		total += int(nf & 0x7fffffff)
		term = (nf & (1 << 31)) != 0
	}
	if total != 3 {
		t.Fatalf("expected 3 big rows across pages, got %d", total)
	}

	// Open 16 cursors without closing -> 17th must fail with ERR_CURSOR_LIMIT.
	var openCids []uint64
	for i := 0; i < 16; i++ {
		r := tc.mustCall(buildScan())
		rl := int(le.Uint16(r[:2]))
		c := le.Uint64(r[2+rl : 2+rl+8])
		if c == 0 {
			t.Fatalf("expected non-terminal multi-page cursor for 4.5 MiB table")
		}
		openCids = append(openCids, c)
	}
	if msg := mustErrMsg(t, tc, buildScan()); !strings.Contains(msg, "ERR_CURSOR_LIMIT") {
		t.Fatalf("expected ERR_CURSOR_LIMIT on 17th cursor, got: %s", msg)
	}
	for _, c := range openCids {
		cl := []byte{collOpPrefix, collSubQueryClose}
		cl = le.AppendUint64(cl, c)
		tc.mustCall(cl)
	}
}

func TestCollectionReviewFixes_TemplateV1UpdateVectorAndPinnedRace(t *testing.T) {
	dir := t.TempDir()
	owner, cleanup := openTestOwner(t, dir)
	defer cleanup()

	tc, closeClient := startOwnerClient(t, owner)
	defer closeClient()

	// 1. TemplateV1 non-RowSchema UPDATE succeeds atomically and errors on missing row.
	docCols := []testColSpec{
		{name: "id", typ: colTypeInt8, notNull: true},
		{name: "doc", typ: colTypeJSONB, notNull: true},
	}
	hDoc := le.Uint32(tc.mustCall(buildOpenReq(testOpenReq{
		flags:     collFlagWrite,
		store:     "doc_tpl_upd",
		engine:    wireEngineDocument,
		pkIdx:     0,
		docFormat: "template-v1",
		cols:      docCols,
	}))[:4])

	ins := []byte{collOpPrefix, collSubMutBatch}
	ins = le.AppendUint32(ins, hDoc)
	ins = append(ins, 0)
	ins = le.AppendUint32(ins, 1)
	ins = append(ins, collMutInsert)
	ins = encodeTestRow(ins, docCols, []testCell{{i64: 1}, {str: `{"a":1}`}})
	tc.mustCall(ins)
	tc.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1})

	upd := []byte{collOpPrefix, collSubMutBatch}
	upd = le.AppendUint32(upd, hDoc)
	upd = append(upd, 0)
	upd = le.AppendUint32(upd, 1)
	upd = append(upd, collMutUpdate)
	upd = le.AppendUint64(upd, 1)
	upd = le.AppendUint64(upd, 0)
	upd = encodeTestRow(upd, docCols, []testCell{{i64: 1}, {str: `{"a":2}`}})
	tc.mustCall(upd)
	tc.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1})

	g1 := []byte{collOpPrefix, collSubGet}
	g1 = le.AppendUint32(g1, hDoc)
	g1 = append(g1, 0)
	g1 = le.AppendUint64(g1, 1)
	g1 = le.AppendUint64(g1, 0)
	r1 := tc.mustCall(g1)
	c1, _ := decodeTestRow(t, r1[1:], []byte{colTypeInt8, colTypeJSONB})
	if !strings.Contains(c1[1].str, `"a":2`) {
		t.Fatalf("expected updated jsonb {\"a\":2}, got %q", c1[1].str)
	}

	// Missing row update must error.
	updMiss := []byte{collOpPrefix, collSubMutBatch}
	updMiss = le.AppendUint32(updMiss, hDoc)
	updMiss = append(updMiss, 0)
	updMiss = le.AppendUint32(updMiss, 1)
	updMiss = append(updMiss, collMutUpdate)
	updMiss = le.AppendUint64(updMiss, 999)
	updMiss = le.AppendUint64(updMiss, 0)
	updMiss = encodeTestRow(updMiss, docCols, []testCell{{i64: 999}, {str: `{"a":3}`}})
	tc.mustCall(updMiss)
	if msg := mustErrMsg(t, tc, []byte{collOpPrefix, collSubTxnEnd, 1}); !strings.Contains(msg, errMissingRow.Error()) {
		t.Fatalf("expected missing-row error (%q), got: %s", errMissingRow.Error(), msg)
	}

	// 2. Vector zero-norm cosine query fails closed, and wrong dim on insert fails.
	vecCols := []testColSpec{
		{name: "id", typ: colTypeInt8, notNull: true},
		{name: "emb", typ: colTypeFloat4Array, notNull: true},
	}
	hVec := le.Uint32(tc.mustCall(buildOpenReq(testOpenReq{
		flags:        collFlagWrite,
		store:        "vec_zero_check",
		engine:       wireEngineVector,
		pkIdx:        0,
		vectorCol:    "emb",
		vectorDim:    3,
		vectorMetric: "cosine",
		cols:         vecCols,
	}))[:4])

	badDim := []byte{collOpPrefix, collSubMutBatch}
	badDim = le.AppendUint32(badDim, hVec)
	badDim = append(badDim, 0)
	badDim = le.AppendUint32(badDim, 1)
	badDim = append(badDim, collMutInsert)
	badDim = encodeTestRow(badDim, vecCols, []testCell{{i64: 1}, {vec: []float32{1, 0}}})
	if msg := mustErrMsg(t, tc, badDim); !strings.Contains(msg, "dimension") {
		t.Fatalf("expected dimension error, got: %s", msg)
	}

	goodVec := []byte{collOpPrefix, collSubMutBatch}
	goodVec = le.AppendUint32(goodVec, hVec)
	goodVec = append(goodVec, 0)
	goodVec = le.AppendUint32(goodVec, 1)
	goodVec = append(goodVec, collMutInsert)
	goodVec = encodeTestRow(goodVec, vecCols, []testCell{{i64: 1}, {vec: []float32{1, 0, 0}}})
	tc.mustCall(goodVec)
	tc.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1})

	qZero := []byte{collOpPrefix, collSubQueryOpen}
	qZero = le.AppendUint32(qZero, hVec)
	qZero = append(qZero, collQueryFlagIsVector)
	qZero = le.AppendUint16(qZero, 2)
	qZero = le.AppendUint16(qZero, 0)
	qZero = le.AppendUint16(qZero, collColScore)
	qZero = le.AppendUint16(qZero, 0)
	qZero = le.AppendUint16(qZero, 0)
	qZero = le.AppendUint64(qZero, 1)
	qZero = le.AppendUint64(qZero, 0)
	qZero = le.AppendUint16(qZero, 1)
	qZero = appendU16Str(qZero, "cosine")
	qZero = le.AppendUint32(qZero, 1)
	qZero = le.AppendUint32(qZero, 3)
	for _, f := range []float32{0, 0, 0} {
		qZero = le.AppendUint32(qZero, math.Float32bits(f))
	}
	if msg := mustErrMsg(t, tc, qZero); !strings.Contains(msg, "zero magnitude") {
		t.Fatalf("expected zero magnitude cosine error, got: %s", msg)
	}

	// 3. Pinned explicit-txn snapshot isolation under concurrent writer (-race check).
	tc2, closeClient2 := startOwnerClient(t, owner)
	defer closeClient2()
	rowCols := []testColSpec{
		{name: "id", typ: colTypeInt8, notNull: true},
		{name: "val", typ: colTypeInt8, notNull: true},
	}
	hR1 := le.Uint32(tc.mustCall(buildOpenReq(testOpenReq{
		flags: collFlagWrite, store: "pin_race", engine: wireEngineRow, pkIdx: 0, cols: rowCols,
	}))[:4])
	hR2 := le.Uint32(tc2.mustCall(buildOpenReq(testOpenReq{
		flags: collFlagWrite, store: "pin_race", engine: wireEngineRow, pkIdx: 0, cols: rowCols,
	}))[:4])
	seedR := []byte{collOpPrefix, collSubMutBatch}
	seedR = le.AppendUint32(seedR, hR1)
	seedR = append(seedR, 0)
	seedR = le.AppendUint32(seedR, 1)
	seedR = append(seedR, collMutInsert)
	seedR = encodeTestRow(seedR, rowCols, []testCell{{i64: 1}, {i64: 10}})
	tc.mustCall(seedR)
	tc.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1})

	// tc opens pinned explicit txn read.
	gPin := []byte{collOpPrefix, collSubGet}
	gPin = le.AppendUint32(gPin, hR1)
	gPin = append(gPin, collFlagExplicitTxn)
	gPin = le.AppendUint64(gPin, 1)
	gPin = le.AppendUint64(gPin, 0)
	rp1 := tc.mustCall(gPin)
	cp1, _ := decodeTestRow(t, rp1[1:], []byte{colTypeInt8, colTypeInt8})
	if cp1[1].i64 != 10 {
		t.Fatalf("expected pinned val=10, got %d", cp1[1].i64)
	}

	// tc2 concurrently updates row 1 -> 20.
	uR2 := []byte{collOpPrefix, collSubMutBatch}
	uR2 = le.AppendUint32(uR2, hR2)
	uR2 = append(uR2, 0)
	uR2 = le.AppendUint32(uR2, 1)
	uR2 = append(uR2, collMutUpdate)
	uR2 = le.AppendUint64(uR2, 1)
	uR2 = le.AppendUint64(uR2, 0)
	uR2 = encodeTestRow(uR2, rowCols, []testCell{{i64: 1}, {i64: 20}})
	tc2.mustCall(uR2)
	tc2.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1})

	// tc must still see pinned val=10 on point get, and fail closed on full scan!
	rp2 := tc.mustCall(gPin)
	cp2, _ := decodeTestRow(t, rp2[1:], []byte{colTypeInt8, colTypeInt8})
	if cp2[1].i64 != 10 {
		t.Fatalf("expected pinned val=10 after concurrent write, got %d", cp2[1].i64)
	}
	qScanPin := []byte{collOpPrefix, collSubQueryOpen}
	qScanPin = le.AppendUint32(qScanPin, hR1)
	qScanPin = append(qScanPin, collQueryFlagExplicitTxn)
	qScanPin = le.AppendUint16(qScanPin, 2)
	qScanPin = le.AppendUint16(qScanPin, 0)
	qScanPin = le.AppendUint16(qScanPin, 1)
	qScanPin = le.AppendUint16(qScanPin, 0)
	qScanPin = le.AppendUint16(qScanPin, 0)
	qScanPin = le.AppendUint64(qScanPin, ^uint64(0))
	qScanPin = le.AppendUint64(qScanPin, 0)
	if msg := mustErrMsg(t, tc, qScanPin); !strings.Contains(msg, "ERR_UNSUPPORTED") {
		t.Fatalf("expected ERR_UNSUPPORTED on invalidated pinned scan, got: %s", msg)
	}
	tc.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1})

	// 4. Single row exceeding maxFrame - frameHeaderLen returns ERR_FRAME_LIMIT.
	cs := newCollSession(owner)
	oversizeCur := &collCursor{
		id:       1,
		outTypes: []byte{colTypeBytea},
		rows:     [][]collCell{{{raw: make([]byte, maxFrame)}}},
		active:   true,
	}
	if _, _, err := cs.encodeCursorPage(nil, oversizeCur); err == nil || !strings.Contains(err.Error(), "ERR_FRAME_LIMIT") {
		t.Fatalf("expected ERR_FRAME_LIMIT for oversized single row, got: %v", err)
	}
}

func TestCollectionPR6204_AutocommitAtomicLargeCopyAndUpdateRollback(t *testing.T) {
	dir := t.TempDir()
	owner, cleanup := openTestOwner(t, dir)
	defer cleanup()
	tc, closeClient := startOwnerClient(t, owner)
	defer closeClient()

	cols := []testColSpec{
		{name: "id", typ: colTypeInt8, notNull: true},
		{name: "val", typ: colTypeInt8, notNull: true},
	}
	h := le.Uint32(tc.mustCall(buildOpenReq(testOpenReq{
		flags:  collFlagWrite,
		store:  "pr6204_atomic_auto",
		engine: wireEngineRow,
		pkIdx:  0,
		cols:   cols,
	}))[:4])

	// 1. Autocommit COPY > 4096 rows (4500 rows) failing on duplicate key on row 4500
	//    must persist ZERO rows (not flush early at 4096!).
	const chunk = 500
	for base := int64(1); base <= 4500; base += chunk {
		m := []byte{collOpPrefix, collSubMutBatch}
		m = le.AppendUint32(m, h)
		m = append(m, 0) // autocommit (flags=0)
		m = le.AppendUint32(m, chunk)
		for k := int64(0); k < chunk; k++ {
			id := base + k
			if id == 4500 {
				id = 1 // duplicate of row 1 on the very last row (> 4096)!
			}
			m = append(m, collMutInsert)
			m = encodeTestRow(m, cols, []testCell{{i64: id}, {i64: id * 10}})
		}
		tc.mustCall(m)
	}
	if msg := mustErrMsg(t, tc, []byte{collOpPrefix, collSubTxnEnd, 1}); !strings.Contains(msg, "ERR_DUP") {
		t.Fatalf("expected ERR_DUP on >4096-row autocommit COPY commit, got: %s", msg)
	}
	// Row 1 MUST NOT exist!
	getRow := func(id int64) (bool, int64) {
		g := []byte{collOpPrefix, collSubGet}
		g = le.AppendUint32(g, h)
		g = append(g, 0)
		g = le.AppendUint64(g, uint64(id))
		g = le.AppendUint64(g, 0)
		resp := tc.mustCall(g)
		if resp[0] == 0 {
			return false, 0
		}
		got, _ := decodeTestRow(t, resp[1:], []byte{colTypeInt8, colTypeInt8})
		return true, got[1].i64
	}
	if ok, _ := getRow(1); ok {
		t.Fatalf("row 1 leaked from failed >4096-row autocommit COPY!")
	}
	if ok, _ := getRow(4096); ok {
		t.Fatalf("row 4096 leaked from failed >4096-row autocommit COPY!")
	}

	// 2. Seed 300 rows, then run multi-batch autocommit UPDATE (>256 rows) where
	//    batch 2 fails / statement aborts -> ZERO rows modified!
	seed := []byte{collOpPrefix, collSubMutBatch}
	seed = le.AppendUint32(seed, h)
	seed = append(seed, 0)
	seed = le.AppendUint32(seed, 300)
	for id := int64(1); id <= 300; id++ {
		seed = append(seed, collMutInsert)
		seed = encodeTestRow(seed, cols, []testCell{{i64: id}, {i64: id}})
	}
	tc.mustCall(seed)
	tc.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1})

	// Batch 1: update rows 1..256 in autocommit (staged, NOT applied live!).
	u1 := []byte{collOpPrefix, collSubMutBatch}
	u1 = le.AppendUint32(u1, h)
	u1 = append(u1, 0)
	u1 = le.AppendUint32(u1, 256)
	for id := int64(1); id <= 256; id++ {
		u1 = append(u1, collMutUpdate)
		u1 = le.AppendUint64(u1, uint64(id))
		u1 = le.AppendUint64(u1, 1<<1)
		u1 = encodeTestRow(u1, cols, []testCell{{i64: id}, {i64: id + 10000}})
	}
	tc.mustCall(u1)

	// Simulate statement abort (e.g. row 257 PK update or division by zero in PG -> TXN_END(0)).
	tc.mustCall([]byte{collOpPrefix, collSubTxnEnd, 0})

	// Rows 1 and 256 MUST still have their original values!
	for _, id := range []int64{1, 128, 256} {
		ok, v := getRow(id)
		if !ok || v != id {
			t.Fatalf("row %d mutated despite aborted autocommit UPDATE: ok=%v val=%d", id, ok, v)
		}
	}

	// 3. Unconditional single-store exclusivity in autocommit (flags=0):
	//    staging writes to store A then attempting write to store B in same txn must fail!
	h2 := le.Uint32(tc.mustCall(buildOpenReq(testOpenReq{
		flags:  collFlagWrite,
		store:  "pr6204_atomic_auto_2",
		engine: wireEngineRow,
		pkIdx:  0,
		cols:   cols,
	}))[:4])
	mA := []byte{collOpPrefix, collSubMutBatch}
	mA = le.AppendUint32(mA, h)
	mA = append(mA, 0)
	mA = le.AppendUint32(mA, 1)
	mA = append(mA, collMutInsert)
	mA = encodeTestRow(mA, cols, []testCell{{i64: 500}, {i64: 500}})
	tc.mustCall(mA)

	mB := []byte{collOpPrefix, collSubMutBatch}
	mB = le.AppendUint32(mB, h2)
	mB = append(mB, 0)
	mB = le.AppendUint32(mB, 1)
	mB = append(mB, collMutInsert)
	mB = encodeTestRow(mB, cols, []testCell{{i64: 501}, {i64: 501}})
	if msg := mustErrMsg(t, tc, mB); !strings.Contains(msg, "ERR_UNSUPPORTED") {
		t.Fatalf("expected ERR_UNSUPPORTED mixing two collections in autocommit txn, got: %s", msg)
	}
	// Verify row 500 was NOT persisted!
	if ok, _ := getRow(500); ok {
		t.Fatalf("row 500 leaked after rejected multi-store autocommit write!")
	}
}

func TestCollectionPR6204_JSONBNullVsSQLNull(t *testing.T) {
	dir := t.TempDir()
	owner, cleanup := openTestOwner(t, dir)
	defer cleanup()

	for _, eng := range []struct {
		name   string
		engine byte
		docFmt string
	}{
		{"document_template_v1", wireEngineDocument, "template_v1"},
		{"document_json", wireEngineDocument, "json"},
		{"row", wireEngineRow, ""},
	} {
		t.Run(eng.name, func(t *testing.T) {
			tc, closeClient := startOwnerClient(t, owner)
			defer closeClient()
			cols := []testColSpec{
				{name: "id", typ: colTypeInt8, notNull: true},
				{name: "req_doc", typ: colTypeJSONB, notNull: true},
				{name: "opt_doc", typ: colTypeJSONB, notNull: false},
			}
			h := le.Uint32(tc.mustCall(buildOpenReq(testOpenReq{
				flags:     collFlagWrite,
				store:     "pr6204_jnull_" + eng.name,
				engine:    eng.engine,
				docFormat: eng.docFmt,
				pkIdx:     0,
				cols:      cols,
			}))[:4])

			// Insert 3 rows:
			// id=1: req_doc=null::jsonb, opt_doc=SQL NULL
			// id=2: req_doc=null::jsonb, opt_doc=null::jsonb
			// id=3: req_doc={a:1}::jsonb, opt_doc={b:null}::jsonb
			ins := []byte{collOpPrefix, collSubMutBatch}
			ins = le.AppendUint32(ins, h)
			ins = append(ins, 0)
			ins = le.AppendUint32(ins, 3)
			ins = append(ins, collMutInsert)
			ins = encodeTestRow(ins, cols, []testCell{{i64: 1}, {str: "null"}, {isNull: true}})
			ins = append(ins, collMutInsert)
			ins = encodeTestRow(ins, cols, []testCell{{i64: 2}, {str: "null"}, {str: "null"}})
			ins = append(ins, collMutInsert)
			ins = encodeTestRow(ins, cols, []testCell{{i64: 3}, {str: `{"a":1}`}, {str: `{"b":null}`}})
			tc.mustCall(ins)
			tc.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1})

			checkGet := func(explicit bool, id int64, wantReq string, wantOptNull bool, wantOpt string) {
				t.Helper()
				g := []byte{collOpPrefix, collSubGet}
				g = le.AppendUint32(g, h)
				if explicit {
					g = append(g, collFlagExplicitTxn)
				} else {
					g = append(g, 0)
				}
				g = le.AppendUint64(g, uint64(id))
				g = le.AppendUint64(g, 0)
				resp := tc.mustCall(g)
				if resp[0] != 1 {
					t.Fatalf("get(explicit=%v, id=%d): not found", explicit, id)
				}
				got, _ := decodeTestRow(t, resp[1:], []byte{colTypeInt8, colTypeJSONB, colTypeJSONB})
				if got[1].isNull || strings.TrimSpace(got[1].str) != wantReq {
					t.Fatalf("get(explicit=%v, id=%d) req_doc: got null=%v %q, want %q", explicit, id, got[1].isNull, got[1].str, wantReq)
				}
				if got[2].isNull != wantOptNull || (!wantOptNull && strings.TrimSpace(got[2].str) != wantOpt) {
					t.Fatalf("get(explicit=%v, id=%d) opt_doc: got null=%v %q, want null=%v %q", explicit, id, got[2].isNull, got[2].str, wantOptNull, wantOpt)
				}
			}

			// Point Get (non-explicit)
			checkGet(false, 1, "null", true, "")
			checkGet(false, 2, "null", false, "null")
			checkGet(false, 3, `{"a":1}`, false, `{"b":null}`)

			// Point Get (explicit pinned view)
			checkGet(true, 1, "null", true, "")
			checkGet(true, 2, "null", false, "null")
			tc.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1})

			// Query Scan (handleQueryOpen)
			q := []byte{collOpPrefix, collSubQueryOpen}
			q = le.AppendUint32(q, h)
			q = append(q, 0)
			q = le.AppendUint16(q, 3)
			q = le.AppendUint16(q, 0)
			q = le.AppendUint16(q, 1)
			q = le.AppendUint16(q, 2)
			q = le.AppendUint16(q, 0) // preds
			q = le.AppendUint16(q, 1) // orders: id ASC
			q = le.AppendUint16(q, 0)
			q = appendU16Str(q, "")
			q = append(q, 0)
			q = le.AppendUint64(q, ^uint64(0))
			q = le.AppendUint64(q, 0)
			qResp := tc.mustCall(q)
			_, rest, err := readU16Str(qResp)
			if err != nil {
				t.Fatalf("read route: %v", err)
			}
			// skip cid(8), pageHeader(4: terminal bit | nrows)
			rowCount := int(le.Uint32(rest[8:12]) & 0x7fffffff)
			if rowCount != 3 {
				t.Fatalf("scan rowCount=%d want 3", rowCount)
			}
			rp := rest[12:]
			types := []byte{colTypeInt8, colTypeJSONB, colTypeJSONB}
			r1, rp := decodeTestRow(t, rp, types)
			r2, rp := decodeTestRow(t, rp, types)
			r3, _ := decodeTestRow(t, rp, types)
			if r1[1].isNull || r1[1].str != "null" || !r1[2].isNull {
				t.Fatalf("scan row 1 mismatch: %+v", r1)
			}
			if r2[1].isNull || r2[1].str != "null" || r2[2].isNull || r2[2].str != "null" {
				t.Fatalf("scan row 2 mismatch: %+v", r2)
			}
			if r3[1].isNull || r3[1].str != `{"a":1}` || r3[2].isNull || r3[2].str != `{"b":null}` {
				t.Fatalf("scan row 3 mismatch: %+v", r3)
			}

			// UPDATE: flip id=1 opt_doc NULL -> null::jsonb, and id=2 opt_doc null::jsonb -> NULL
			upd := []byte{collOpPrefix, collSubMutBatch}
			upd = le.AppendUint32(upd, h)
			upd = append(upd, 0)
			upd = le.AppendUint32(upd, 2)
			upd = append(upd, collMutUpdate)
			upd = le.AppendUint64(upd, 1)
			upd = le.AppendUint64(upd, 1<<2)
			upd = encodeTestRow(upd, cols, []testCell{{i64: 1}, {str: "null"}, {str: "null"}})
			upd = append(upd, collMutUpdate)
			upd = le.AppendUint64(upd, 2)
			upd = le.AppendUint64(upd, 1<<2)
			upd = encodeTestRow(upd, cols, []testCell{{i64: 2}, {str: "null"}, {isNull: true}})
			tc.mustCall(upd)
			tc.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1})

			checkGet(false, 1, "null", false, "null")
			checkGet(false, 2, "null", true, "")
		})
	}
}

func TestCollectionPR6204_ConcurrentReadersWritersNoTornReads(t *testing.T) {
	dir := t.TempDir()
	owner, cleanup := openTestOwner(t, dir)
	defer cleanup()

	cols := []testColSpec{
		{name: "id", typ: colTypeInt8, notNull: true},
		{name: "a", typ: colTypeInt8, notNull: true},
		{name: "b", typ: colTypeInt8, notNull: true},
	}
	tcSeed, closeSeed := startOwnerClient(t, owner)
	hSeed := le.Uint32(tcSeed.mustCall(buildOpenReq(testOpenReq{
		flags:  collFlagWrite,
		store:  "pr6204_conc_race",
		engine: wireEngineRow,
		pkIdx:  0,
		cols:   cols,
	}))[:4])
	seed := []byte{collOpPrefix, collSubMutBatch}
	seed = le.AppendUint32(seed, hSeed)
	seed = append(seed, 0)
	seed = le.AppendUint32(seed, 2)
	seed = append(seed, collMutInsert)
	seed = encodeTestRow(seed, cols, []testCell{{i64: 1}, {i64: 0}, {i64: 0}})
	seed = append(seed, collMutInsert)
	seed = encodeTestRow(seed, cols, []testCell{{i64: 2}, {i64: 0}, {i64: 0}})
	tcSeed.mustCall(seed)
	tcSeed.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1})
	closeSeed()

	// Invariant: row 1 and row 2 always satisfy row1.a == row1.b == row2.a == row2.b,
	// even under concurrent multi-op updates + failing batches that roll back!
	var stop atomic.Bool
	var wg sync.WaitGroup
	errCh := make(chan error, 16)

	// Writer goroutine: atomically increments both row 1 and row 2 together.
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer stop.Store(true)
		tcW, closeW := startOwnerClient(t, owner)
		defer closeW()
		hW := le.Uint32(tcW.mustCall(buildOpenReq(testOpenReq{
			flags:  collFlagWrite,
			store:  "pr6204_conc_race",
			engine: wireEngineRow,
			pkIdx:  0,
			cols:   cols,
		}))[:4])
		for v := int64(1); v <= 80; v++ {
			m := []byte{collOpPrefix, collSubMutBatch}
			m = le.AppendUint32(m, hW)
			m = append(m, 0)
			m = le.AppendUint32(m, 2)
			m = append(m, collMutUpdate)
			m = le.AppendUint64(m, 1)
			m = le.AppendUint64(m, (1<<1)|(1<<2))
			m = encodeTestRow(m, cols, []testCell{{i64: 1}, {i64: v}, {i64: v}})
			m = append(m, collMutUpdate)
			m = le.AppendUint64(m, 2)
			m = le.AppendUint64(m, (1<<1)|(1<<2))
			m = encodeTestRow(m, cols, []testCell{{i64: 2}, {i64: v}, {i64: v}})
			if _, err := tcW.call(m); err != nil {
				errCh <- err
				return
			}
			if _, err := tcW.call([]byte{collOpPrefix, collSubTxnEnd, 1}); err != nil {
				errCh <- err
				return
			}
		}
		stop.Store(true)
	}()

	// 2 reader goroutines scanning both rows concurrently via handleQueryOpen.
	for r := 0; r < 2; r++ {
		wg.Add(1)
		go func(useExplicit bool) {
			defer wg.Done()
			tcR, closeR := startOwnerClient(t, owner)
			defer closeR()
			hR := le.Uint32(tcR.mustCall(buildOpenReq(testOpenReq{
				flags:  0,
				store:  "pr6204_conc_race",
				engine: wireEngineRow,
				pkIdx:  0,
				cols:   cols,
			}))[:4])
			for !stop.Load() {
				q := []byte{collOpPrefix, collSubQueryOpen}
				q = le.AppendUint32(q, hR)
				if useExplicit {
					q = append(q, collQueryFlagExplicitTxn)
				} else {
					q = append(q, 0)
				}
				q = le.AppendUint16(q, 3)
				q = le.AppendUint16(q, 0)
				q = le.AppendUint16(q, 1)
				q = le.AppendUint16(q, 2)
				q = le.AppendUint16(q, 0)
				q = le.AppendUint16(q, 1)
				q = le.AppendUint16(q, 0)
				q = appendU16Str(q, "")
				q = append(q, 0)
				q = le.AppendUint64(q, ^uint64(0))
				q = le.AppendUint64(q, 0)
				resp, err := tcR.call(q)
				if err != nil {
					if useExplicit && strings.Contains(err.Error(), "invalidated pinned") {
						_, _ = tcR.call([]byte{collOpPrefix, collSubTxnEnd, 0})
						continue
					}
					errCh <- err
					return
				}
				_, rest, rerr := readU16Str(resp)
				if rerr != nil {
					errCh <- rerr
					return
				}
				nrows := int(le.Uint32(rest[8:12]) & 0x7fffffff)
				if nrows != 2 {
					errCh <- errBadRequest
					return
				}
				types := []byte{colTypeInt8, colTypeInt8, colTypeInt8}
				row1, rp := decodeTestRow(t, rest[12:], types)
				row2, _ := decodeTestRow(t, rp, types)
				if row1[1].i64 != row1[2].i64 || row2[1].i64 != row2[2].i64 || row1[1].i64 != row2[1].i64 {
					t.Errorf("TORN READ observed: row1=(%d,%d) row2=(%d,%d)", row1[1].i64, row1[2].i64, row2[1].i64, row2[2].i64)
					return
				}
				_, _ = tcR.call([]byte{collOpPrefix, collSubTxnEnd, 1})
			}
		}(r == 1)
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent reader/writer error: %v", err)
	}
}

func TestCollectionPR6204_ReadU32BytesOverflowSafe(t *testing.T) {
	bad := []byte{0xff, 0xff, 0xff, 0xff, 0x01, 0x02}
	if _, _, err := readU32Bytes(bad); err == nil {
		t.Fatalf("expected errBadRequest for 0xffffffff length prefix")
	}
}

func TestCollectionPR6204_AutocommitDeleteReturningAndReadOnlyKVCoexistence(t *testing.T) {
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
		store:  "pr6204_del_ret",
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

	// Simulate autocommit DELETE ... RETURNING on rows 1 and 2:
	// GET row 1 (DELETE_RETURNING) -> stage DELETE row 1 -> GET row 2 (DELETE_RETURNING, unstaged PK) -> stage DELETE row 2 -> TXN_END(1)
	getRow := func(id int64, flags byte) (bool, string) {
		g := []byte{collOpPrefix, collSubGet}
		g = le.AppendUint32(g, h)
		g = append(g, flags)
		g = le.AppendUint64(g, uint64(id))
		g = le.AppendUint64(g, 0)
		resp := tc.mustCall(g)
		if resp[0] == 0 {
			return false, ""
		}
		got, _ := decodeTestRow(t, resp[1:], []byte{colTypeInt8, colTypeText})
		return true, got[1].str
	}
	stageDel := func(id int64) {
		d := []byte{collOpPrefix, collSubMutBatch}
		d = le.AppendUint32(d, h)
		d = append(d, 0)
		d = le.AppendUint32(d, 1)
		d = append(d, collMutDelete)
		d = le.AppendUint64(d, uint64(id))
		tc.mustCall(d)
	}
	ok1, s1 := getRow(1, collFlagDeleteReturning)
	if !ok1 || s1 != "one" {
		t.Fatalf("expected row 1=one, got ok=%v %q", ok1, s1)
	}
	stageDel(1)
	ok2, s2 := getRow(2, collFlagDeleteReturning)
	if !ok2 || s2 != "two" {
		t.Fatalf("expected row 2=two while row 1 delete staged, got ok=%v %q", ok2, s2)
	}
	stageDel(2)
	tc.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1})
	if ok, _ := getRow(1, 0); ok {
		t.Fatalf("expected row 1 deleted")
	}
	if ok, _ := getRow(2, 0); ok {
		t.Fatalf("expected row 2 deleted")
	}

	// Read-only KV txn (B + A) in the same PG txn as a collection write must NOT wipe staged collection writes!
	tc.mustCall(append([]byte{'B'}, []byte("bench")...))
	ins3 := []byte{collOpPrefix, collSubMutBatch}
	ins3 = le.AppendUint32(ins3, h)
	ins3 = append(ins3, 0)
	ins3 = le.AppendUint32(ins3, 1)
	ins3 = append(ins3, collMutInsert)
	ins3 = encodeTestRow(ins3, cols, []testCell{{i64: 3}, {str: "three"}})
	tc.mustCall(ins3)
	// PG PRE_COMMIT closes read-only KV with 'A', then commits collection with COLL_SUB_TXN_END(1).
	tc.mustCall([]byte{'A'})
	tc.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1})
	if ok, s3 := getRow(3, 0); !ok || s3 != "three" {
		t.Fatalf("expected row 3=three preserved across read-only KV 'A', got ok=%v %q", ok, s3)
	}
}

func TestCollectionSortKeyFallbackPreservesDescAndFloat8(t *testing.T) {
	for _, tc := range []struct {
		name       string
		columnsOpt string
		sortKeyOpt string
		cols       []fdwColumnSpec
	}{
		{
			name:       "desc_int64",
			columnsOpt: "bucket, kind",
			sortKeyOpt: "bucket:desc",
			cols: []fdwColumnSpec{
				{Name: "id", Type: colTypeInt8, NotNull: true},
				{Name: "bucket", Type: colTypeInt8, NotNull: true},
				{Name: "kind", Type: colTypeText, NotNull: true},
			},
		},
		{
			name:       "float8_asc",
			columnsOpt: "score, kind",
			sortKeyOpt: "score",
			cols: []fdwColumnSpec{
				{Name: "id", Type: colTypeInt8, NotNull: true},
				{Name: "score", Type: colTypeFloat8, NotNull: true},
				{Name: "kind", Type: colTypeText, NotNull: true},
			},
		},
		{
			name:       "nullable_asc",
			columnsOpt: "kind, bucket",
			sortKeyOpt: "kind",
			cols: []fdwColumnSpec{
				{Name: "id", Type: colTypeInt8, NotNull: true},
				{Name: "kind", Type: colTypeText, NotNull: false},
				{Name: "bucket", Type: colTypeInt8, NotNull: true},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spec := fdwTableSpec{
				Store:      "sk_" + tc.name,
				Engine:     wireEngineColumn,
				PKIdx:      0,
				ColumnsOpt: tc.columnsOpt,
				SortKeyOpt: tc.sortKeyOpt,
				Columns:    tc.cols,
			}
			colDefs, sortKeys, _, err := parseColumnsAndSortKey(spec)
			if err != nil {
				t.Fatalf("parseColumnsAndSortKey: %v", err)
			}
			if _, err := collections.NewColumnCollectionOptions(collections.EnginePresetConfig{
				Columns: colDefs,
				SortKey: sortKeys,
			}); err != nil {
				t.Fatalf("NewColumnCollectionOptions failed for %s: %v", tc.name, err)
			}
		})
	}
}

func TestCollectionVectorQuantOptionsAndQueryModeResolution(t *testing.T) {
	defs, norm, err := parseVectorQuantOpt("scalar_u8, fp16, bfloat16, rabitq_1bit, sq8, float16, bf16")
	if err != nil {
		t.Fatalf("parseVectorQuantOpt: %v", err)
	}
	if norm != "scalar_u8,float16,bfloat16,rabitq_1bit" || len(defs) != 4 {
		t.Fatalf("norm=%q len=%d want scalar_u8,float16,bfloat16,rabitq_1bit len=4", norm, len(defs))
	}
	if defs[1].Codec != collections.QuantizedVectorCodecFloat16 || defs[2].Codec != collections.QuantizedVectorCodecBFloat16 {
		t.Fatalf("half-precision codecs mismatch: %+v", defs)
	}
	if _, _, err := parseVectorQuantOpt("bogus"); err == nil {
		t.Fatal("expected error for unknown vector_quant codec")
	}

	spec := fdwTableSpec{
		Store:        "vq_test",
		Engine:       wireEngineVector,
		PKIdx:        0,
		VectorCol:    "emb",
		VectorDim:    16,
		VectorMetric: "cosine",
		VectorQuant:  "scalar_u8,float16,bfloat16,rabitq_1bit",
		Columns: []fdwColumnSpec{
			{Name: "id", Type: colTypeInt8, NotNull: true},
			{Name: "emb", Type: colTypeFloat4Array, NotNull: true},
		},
	}
	if _, err := normalizeTableSpec(spec); err != nil {
		t.Fatalf("normalizeTableSpec valid cosine quant: %v", err)
	}
	for _, metric := range []string{"l2", "dot", "inner_product"} {
		mSpec := spec
		mSpec.VectorMetric = metric
		normSpec, err := normalizeTableSpec(mSpec)
		if err != nil {
			t.Fatalf("normalizeTableSpec valid %s quant: %v", metric, err)
		}
		if normSpec.VectorQuant != "scalar_u8,float16,bfloat16,rabitq_1bit" {
			t.Fatalf("metric=%s normalized vector_quant=%q", metric, normSpec.VectorQuant)
		}
	}

	mode, qIdx, rerank, err := resolveVectorQueryModeOptions(spec, "auto", "", 0, 10)
	if err != nil || mode != collections.VectorIndexQueryModeQuantizedRerank || qIdx != "scalar_u8" || rerank != 64 {
		t.Fatalf("auto got (%q,%q,%d,%v)", mode, qIdx, rerank, err)
	}
	mode, qIdx, rerank, err = resolveVectorQueryModeOptions(spec, "quantized_rerank", "fp16", 80, 10)
	if err != nil || mode != collections.VectorIndexQueryModeQuantizedRerank || qIdx != "float16" || rerank != 80 {
		t.Fatalf("fp16 got (%q,%q,%d,%v)", mode, qIdx, rerank, err)
	}
	mode, qIdx, rerank, err = resolveVectorQueryModeOptions(spec, "quantized_only", "bf16", 0, 10)
	if err != nil || mode != collections.VectorIndexQueryModeQuantizedOnly || qIdx != "bfloat16" || rerank != 0 {
		t.Fatalf("bf16 got (%q,%q,%d,%v)", mode, qIdx, rerank, err)
	}
	mode, qIdx, rerank, err = resolveVectorQueryModeOptions(spec, "quantized_rerank", "rabitq", 96, 10)
	if err != nil || mode != collections.VectorIndexQueryModeQuantizedRerank || qIdx != "rabitq_1bit" || rerank != 96 {
		t.Fatalf("rabitq got (%q,%q,%d,%v)", mode, qIdx, rerank, err)
	}
	mode, qIdx, rerank, err = resolveVectorQueryModeOptions(spec, "exact", "", 0, 10)
	if err != nil || mode != collections.VectorIndexQueryModeExact || qIdx != "" || rerank != 0 {
		t.Fatalf("exact got (%q,%q,%d,%v)", mode, qIdx, rerank, err)
	}
	if _, _, _, err := resolveVectorQueryModeOptions(spec, "quantized_rerank", "missing", 0, 10); err == nil {
		t.Fatal("expected error for undeclared vector_quant_index")
	}
}

func TestCollectionAutocommitROAndPartialColumnUpdate(t *testing.T) {
	owner, cleanup := openTestOwner(t, t.TempDir())
	defer cleanup()

	s1, close1 := startOwnerClient(t, owner)
	defer close1()
	s2, close2 := startOwnerClient(t, owner)
	defer close2()

	cols := []testColSpec{
		{name: "id", typ: colTypeInt8, notNull: true},
		{name: "bucket", typ: colTypeInt8, notNull: true},
		{name: "payload", typ: colTypeText, notNull: true},
	}
	openReq := buildOpenReq(testOpenReq{
		flags:      collFlagWrite,
		store:      "w3_row_test",
		engine:     wireEngineRow,
		pkIdx:      0,
		indexesOpt: "bucket",
		cols:       cols,
	})
	h1 := le.Uint32(s1.mustCall(openReq)[:4])
	h2 := le.Uint32(s2.mustCall(openReq)[:4])

	// Seed 20 rows via s1.
	ins := []byte{collOpPrefix, collSubMutBatch}
	ins = le.AppendUint32(ins, h1)
	ins = append(ins, 0)
	ins = le.AppendUint32(ins, 20)
	for i := int64(1); i <= 20; i++ {
		ins = append(ins, collMutInsert)
		ins = encodeTestRow(ins, cols, []testCell{{i64: i}, {i64: i % 5}, {str: "init-" + strconv.FormatInt(i, 10)}})
	}
	s1.mustCall(ins)
	s1.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1})

	getRow := func(c *testClient, h uint32, id int64, flags byte) (bool, int64, string) {
		req := []byte{collOpPrefix, collSubGet}
		req = le.AppendUint32(req, h)
		req = append(req, flags)
		req = le.AppendUint64(req, uint64(id))
		req = le.AppendUint64(req, 0)
		resp := c.mustCall(req)
		if resp[0] == 0 {
			return false, 0, ""
		}
		got, _ := decodeTestRow(t, resp[1:], []byte{colTypeInt8, colTypeInt8, colTypeText})
		return true, got[1].i64, got[2].str
	}

	// 1. Autocommit RO point read must return the row AND NOT record a read version.
	ok, bkt, pay := getRow(s1, h1, 1, collFlagAutocommitRO)
	if !ok || bkt != 1 || pay != "init-1" {
		t.Fatalf("autocommitRO get(1) = (%v,%d,%q), want (true,1,init-1)", ok, bkt, pay)
	}
	// Concurrent partial-column update on row 2 via s2 (changedMask = 1<<2, payload only).
	upd2 := []byte{collOpPrefix, collSubMutBatch}
	upd2 = le.AppendUint32(upd2, h2)
	upd2 = append(upd2, 0)
	upd2 = le.AppendUint32(upd2, 1)
	upd2 = append(upd2, collMutUpdate)
	upd2 = le.AppendUint64(upd2, 2)
	upd2 = le.AppendUint64(upd2, uint64(1)<<2) // payload only; bucket untouched
	upd2 = encodeTestRow(upd2, cols, []testCell{{i64: 2}, {i64: 2}, {str: "updated-by-s2"}})
	s2.mustCall(upd2)
	s2.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1})

	// Because s1 used collFlagAutocommitRO, s1 has no stale readVersion and can commit a batch update cleanly.
	updBatch := []byte{collOpPrefix, collSubMutBatch}
	updBatch = le.AppendUint32(updBatch, h1)
	updBatch = append(updBatch, 0)
	updBatch = le.AppendUint32(updBatch, 5)
	for i := int64(3); i <= 7; i++ {
		updBatch = append(updBatch, collMutUpdate)
		updBatch = le.AppendUint64(updBatch, uint64(i))
		updBatch = le.AppendUint64(updBatch, uint64(1)<<2) // payload only
		updBatch = encodeTestRow(updBatch, cols, []testCell{{i64: i}, {i64: i % 5}, {str: "batch-" + strconv.FormatInt(i, 10)}})
	}
	s1.mustCall(updBatch)
	s1.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1})

	for i := int64(3); i <= 7; i++ {
		ok, b, p := getRow(s1, h1, i, collFlagAutocommitRO)
		if !ok || b != i%5 || p != "batch-"+strconv.FormatInt(i, 10) {
			t.Fatalf("after batch update row %d = (%v,%d,%q)", i, ok, b, p)
		}
	}

	// 2. Non-RO read (flags=0) MUST still record readVersion and trigger ERR_CONFLICT on concurrent write.
	ok, _, _ = getRow(s1, h1, 1, 0)
	if !ok {
		t.Fatalf("expected row 1")
	}
	upd1 := []byte{collOpPrefix, collSubMutBatch}
	upd1 = le.AppendUint32(upd1, h2)
	upd1 = append(upd1, 0)
	upd1 = le.AppendUint32(upd1, 1)
	upd1 = append(upd1, collMutUpdate)
	upd1 = le.AppendUint64(upd1, 1)
	upd1 = le.AppendUint64(upd1, uint64(1)<<2)
	upd1 = encodeTestRow(upd1, cols, []testCell{{i64: 1}, {i64: 1}, {str: "conflict-s2"}})
	s2.mustCall(upd1)
	s2.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1})

	upd1s1 := []byte{collOpPrefix, collSubMutBatch}
	upd1s1 = le.AppendUint32(upd1s1, h1)
	upd1s1 = append(upd1s1, 0)
	upd1s1 = le.AppendUint32(upd1s1, 1)
	upd1s1 = append(upd1s1, collMutUpdate)
	upd1s1 = le.AppendUint64(upd1s1, 1)
	upd1s1 = le.AppendUint64(upd1s1, uint64(1)<<2)
	upd1s1 = encodeTestRow(upd1s1, cols, []testCell{{i64: 1}, {i64: 1}, {str: "conflict-s1"}})
	s1.mustCall(upd1s1)
	if _, err := s1.call([]byte{collOpPrefix, collSubTxnEnd, 1}); err == nil || !strings.Contains(err.Error(), "ERR_CONFLICT") {
		t.Fatalf("expected ERR_CONFLICT for non-RO read + concurrent write, got %v", err)
	}
}

func TestCollectionVectorBuildParams(t *testing.T) {
	owner, cleanup := openTestOwner(t, t.TempDir())
	defer cleanup()

	tc, closeClient := startOwnerClient(t, owner)
	defer closeClient()

	cols := []testColSpec{
		{name: "id", typ: colTypeInt8, notNull: true},
		{name: "cat", typ: colTypeText, notNull: true},
		{name: "emb", typ: colTypeFloat4Array, notNull: true},
	}
	openCustom := buildOpenReq(testOpenReq{
		flags:        collFlagWrite,
		store:        "w4_vec_custom",
		engine:       wireEngineVector,
		pkIdx:        0,
		indexesOpt:   "cat",
		vectorCol:    "emb",
		vectorDim:    4,
		vectorMetric: "cosine",
		cols:         cols,
	})
	openCustom = appendU16Str(openCustom, "scalar_u8")
	openCustom = le.AppendUint32(openCustom, 32)
	openCustom = le.AppendUint32(openCustom, 12)
	openCustom = le.AppendUint32(openCustom, 64)
	_ = tc.mustCall(openCustom)

	entry := owner.colHandles["w4_vec_custom"]
	if entry == nil {
		t.Fatalf("expected w4_vec_custom entry")
	}
	vdef := entry.col.Meta().VectorIndexes[0]
	if vdef.M != 12 || vdef.EfConstruction != 64 {
		t.Fatalf("custom M=%d EfConstruction=%d want 12, 64", vdef.M, vdef.EfConstruction)
	}

	// Default when omitted preserves TreeDB defaults (M=16, EfConstruction=128).
	openDef := buildOpenReq(testOpenReq{
		flags:        collFlagWrite,
		store:        "w4_vec_default",
		engine:       wireEngineVector,
		pkIdx:        0,
		vectorCol:    "emb",
		vectorDim:    4,
		vectorMetric: "cosine",
		cols:         cols,
	})
	_ = tc.mustCall(openDef)
	vdefDef := owner.colHandles["w4_vec_default"].col.Meta().VectorIndexes[0]
	if vdefDef.M != 16 || vdefDef.EfConstruction != 128 {
		t.Fatalf("default M=%d EfConstruction=%d want 16, 128", vdefDef.M, vdefDef.EfConstruction)
	}

	// Reopening with changed vector_ef_construction must fail closed with schema mismatch.
	openDrift := buildOpenReq(testOpenReq{
		flags:        collFlagWrite,
		store:        "w4_vec_custom",
		engine:       wireEngineVector,
		pkIdx:        0,
		indexesOpt:   "cat",
		vectorCol:    "emb",
		vectorDim:    4,
		vectorMetric: "cosine",
		cols:         cols,
	})
	openDrift = appendU16Str(openDrift, "scalar_u8")
	openDrift = le.AppendUint32(openDrift, 32)
	openDrift = le.AppendUint32(openDrift, 12)
	openDrift = le.AppendUint32(openDrift, 96)
	if _, err := tc.call(openDrift); err == nil {
		t.Fatalf("expected schema mismatch error when reopening w4_vec_custom with changed vector_ef_construction")
	}
}

func TestCollSessionDocMaterializerCacheLifecycle(t *testing.T) {
	owner, cleanup := openTestOwner(t, t.TempDir())
	defer cleanup()

	sess := newCollSession(owner)
	defer sess.closeAllPinnedReads()

	spec := fdwTableSpec{
		Store:  "hyb_mat_cache",
		Engine: wireEngineHybrid,
		Columns: []fdwColumnSpec{
			{Name: "id", Type: colTypeInt8},
			{Name: "bucket", Type: colTypeText},
			{Name: "doc", Type: colTypeJSONB},
		},
		PKIdx:      0,
		ColumnsOpt: "bucket",
	}
	entry, _, err := owner.openOrCreateCollection(spec, false)
	if err != nil {
		t.Fatalf("openOrCreateCollection: %v", err)
	}
	pk := make([]byte, 8)
	binary.BigEndian.PutUint64(pk, uint64(1)^(uint64(1)<<63))
	if err := insertJSONDocs(entry, [][]byte{pk}, [][]byte{[]byte(`{"id":1,"bucket":"b0","doc":{"x":42}}`)}); err != nil {
		t.Fatalf("insertJSONDocs: %v", err)
	}
	raw, err := entry.col.Get(pk)
	if err != nil || raw == nil {
		t.Fatalf("Get: %v raw=%v", err, raw)
	}

	// 1. Repeated decodes on the same session reuse the cached materializer
	c1, err := sess.decodeStoredDocumentForEntry(entry, raw)
	if err != nil || c1[0].i64 != 1 || c1[1].str != "b0" {
		t.Fatalf("decode 1: err=%v cells=%+v", err, c1)
	}
	cm1 := sess.docMat
	c2, err := sess.decodeStoredDocumentForEntry(entry, raw)
	if err != nil || c2[0].i64 != 1 {
		t.Fatalf("decode 2: err=%v cells=%+v", err, c2)
	}
	if len(raw) >= 4 && string(raw[:4]) == "TD1D" {
		if cm1 == nil || sess.docMat != cm1 {
			t.Fatalf("expected cached docMaterializer to be reused across lookups")
		}
		// 2. Version bump invalidates and refreshes cached materializer
		entry.version.Add(1)
		if _, err := sess.decodeStoredDocumentForEntry(entry, raw); err != nil {
			t.Fatalf("decode after version bump: %v", err)
		}
		if sess.docMat == cm1 {
			t.Fatalf("expected cached docMaterializer to refresh on entry.version change")
		}
		// 3. TTL expiry invalidates and refreshes cached materializer
		cm2 := sess.docMat
		cm2.createdAt = cm2.createdAt.Add(-2 * docMatCacheTTL)
		if _, err := sess.decodeStoredDocumentForEntry(entry, raw); err != nil {
			t.Fatalf("decode after TTL expiry: %v", err)
		}
		if sess.docMat == cm2 {
			t.Fatalf("expected cached docMaterializer to refresh after TTL expiry")
		}
	}

	// 4. Zero-value temporary collSession (allowDocMatCache=false) must not panic or retain state
	tmpSess := &collSession{}
	c3, err := tmpSess.decodeStoredDocumentForEntry(entry, raw)
	if err != nil || c3[0].i64 != 1 {
		t.Fatalf("tmpSess decode: err=%v cells=%+v", err, c3)
	}
	if tmpSess.docMat != nil {
		t.Fatalf("expected tmpSess not to retain docMat")
	}

	// 5. closeAllPinnedReads clears and closes cached materializer
	sess.closeAllPinnedReads()
	if sess.hasDocMat() {
		t.Fatalf("expected docMat cleared on closeAllPinnedReads")
	}
}

func TestCollectionMultiGet_DedupMissingExplicitAndPagination(t *testing.T) {
	owner, cleanup := openTestOwner(t, t.TempDir())
	defer cleanup()

	tc, closeClient := startOwnerClient(t, owner)
	defer closeClient()

	cols := []testColSpec{
		{name: "id", typ: colTypeInt8, notNull: true},
		{name: "bucket", typ: colTypeInt8, notNull: true},
		{name: "payload", typ: colTypeText, notNull: true},
	}
	openResp := tc.mustCall(buildOpenReq(testOpenReq{
		flags:  collFlagWrite,
		store:  "mg_row",
		engine: wireEngineRow,
		pkIdx:  0,
		cols:   cols,
	}))
	h := le.Uint32(openResp[:4])

	pad := strings.Repeat("x", 4096)
	ins := []byte{collOpPrefix, collSubMutBatch}
	ins = le.AppendUint32(ins, h)
	ins = append(ins, 0)
	ins = le.AppendUint32(ins, 600)
	for i := int64(1); i <= 600; i++ {
		ins = append(ins, collMutInsert)
		ins = encodeTestRow(ins, cols, []testCell{{i64: i}, {i64: i % 10}, {str: "r" + strconv.FormatInt(i, 10) + "-" + pad}})
	}
	tc.mustCall(ins)
	tc.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1})

	// 1. Single-page multi-get with duplicates and missing keys (autocommit RO).
	req := []byte{collOpPrefix, collSubMultiGet}
	req = le.AppendUint32(req, h)
	req = append(req, collFlagAutocommitRO)
	keys := []int64{5, 9999, 2, 5, 10, 2, -1}
	req = le.AppendUint32(req, uint32(len(keys)))
	for _, k := range keys {
		req = le.AppendUint64(req, uint64(k))
	}
	req = le.AppendUint64(req, 0)
	resp := tc.mustCall(req)
	cid := le.Uint64(resp[:8])
	rflags := le.Uint32(resp[8:12])
	if cid != 0 || (rflags&(1<<31)) == 0 {
		t.Fatalf("expected single terminal page, got cid=%d flags=%#x", cid, rflags)
	}
	nRows := int(rflags & 0x7fffffff)
	if nRows != 3 {
		t.Fatalf("expected 3 deduped found rows (5,2,10), got %d", nRows)
	}
	p := resp[12:]
	outTypes := []byte{colTypeInt8, colTypeInt8, colTypeText}
	gotIDs := make([]int64, 0, nRows)
	for i := 0; i < nRows; i++ {
		var row []testCell
		row, p = decodeTestRow(t, p, outTypes)
		gotIDs = append(gotIDs, row[0].i64)
	}
	if len(gotIDs) != 3 || gotIDs[0] != 5 || gotIDs[1] != 2 || gotIDs[2] != 10 {
		t.Fatalf("unexpected row IDs: %v", gotIDs)
	}

	// 2. Multi-page streaming (>1 MiB response across 350 x 4 KiB rows) with explicit txn pinned read.
	req2 := []byte{collOpPrefix, collSubMultiGet}
	req2 = le.AppendUint32(req2, h)
	req2 = append(req2, collFlagExplicitTxn)
	req2 = le.AppendUint32(req2, 350)
	for i := int64(1); i <= 350; i++ {
		req2 = le.AppendUint64(req2, uint64(i))
	}
	req2 = le.AppendUint64(req2, 0)
	resp2 := tc.mustCall(req2)
	cid2 := le.Uint64(resp2[:8])
	rflags2 := le.Uint32(resp2[8:12])
	if cid2 == 0 || (rflags2&(1<<31)) != 0 {
		t.Fatalf("expected multi-page streaming cursor for 350x4KiB rows, got cid=%d flags=%#x", cid2, rflags2)
	}
	totalRows := int(rflags2 & 0x7fffffff)
	pages := 1
	for (rflags2 & (1 << 31)) == 0 {
		nxt := []byte{collOpPrefix, collSubQueryNext}
		nxt = le.AppendUint64(nxt, cid2)
		nresp := tc.mustCall(nxt)
		rflags2 = le.Uint32(nresp[:4])
		totalRows += int(rflags2 & 0x7fffffff)
		pages++
	}
	if totalRows != 350 || pages < 2 {
		t.Fatalf("expected 350 rows across >=2 pages, got rows=%d pages=%d", totalRows, pages)
	}
	tc.mustCall([]byte{collOpPrefix, collSubTxnEnd, 1})

	// 3. Empty key list returns terminal 0 rows.
	req3 := []byte{collOpPrefix, collSubMultiGet}
	req3 = le.AppendUint32(req3, h)
	req3 = append(req3, collFlagAutocommitRO)
	req3 = le.AppendUint32(req3, 0)
	req3 = le.AppendUint64(req3, 0)
	resp3 := tc.mustCall(req3)
	if le.Uint64(resp3[:8]) != 0 || le.Uint32(resp3[8:12]) != (1<<31) {
		t.Fatalf("empty multi-get unexpected response: cid=%d flags=%#x", le.Uint64(resp3[:8]), le.Uint32(resp3[8:12]))
	}
}
