package main

import (
	"encoding/binary"
	"fmt"
	"strings"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
)

func TestIndexedRowScanOrderByPKLimitEarlyStopAndParity(t *testing.T) {
	dir := t.TempDir()
	owner, err := openFDWOwner(dir)
	if err != nil {
		t.Fatalf("openFDWOwner: %v", err)
	}
	defer func() { _ = owner.Close() }()

	spec := fdwTableSpec{
		Store:      "idx_order_limit_test",
		Engine:     wireEngineRow,
		PKIdx:      0,
		IndexesOpt: "cat",
		Columns: []fdwColumnSpec{
			{Name: "id", Type: colTypeInt8, NotNull: true},
			{Name: "cat", Type: colTypeText, NotNull: true},
			{Name: "payload", Type: colTypeText, NotNull: false},
		},
	}
	entry, _, err := owner.openOrCreateCollection(spec, false)
	if err != nil {
		t.Fatalf("openOrCreateCollection: %v", err)
	}

	// Insert 1,000 rows: 500 with cat="c0" (even ids) and 500 with cat="c1" (odd ids).
	// Use 2.5 KiB payload so fetching 500 rows exceeds maxPageBytes (1 MiB) and tests pagination.
	const total = 1000
	pad := strings.Repeat("p", 2500)
	ids := make([][]byte, total)
	rows := make([][]collections.RowValue, total)
	for i := 0; i < total; i++ {
		pk, _ := encodePKBytes(colTypeInt8, collCell{i64: int64(i)})
		ids[i] = pk
		rows[i] = []collections.RowValue{
			cellToRowValue(spec.Columns[0], collCell{i64: int64(i)}),
			cellToRowValue(spec.Columns[1], collCell{str: fmt.Sprintf("c%d", i%2)}),
			cellToRowValue(spec.Columns[2], collCell{str: fmt.Sprintf("%04d_%s", i, pad)}),
		}
	}
	if _, err := entry.col.InsertRowBatch(ids, rows); err != nil {
		t.Fatalf("InsertRowBatch: %v", err)
	}

	cs := newCollSession(owner)
	defer cs.abort()
	const handle uint32 = 1
	cs.handles[handle] = entry

	runQuery := func(t *testing.T, explicit bool, desc bool, limit int64, offset int64, includePayload bool) ([]int64, int) {
		t.Helper()
		var req []byte
		req = binary.LittleEndian.AppendUint32(req, handle)
		if explicit {
			req = append(req, collQueryFlagExplicitTxn)
		} else {
			req = append(req, 0)
		}
		// Projected columns: [0] or [0, 2]
		if includePayload {
			req = binary.LittleEndian.AppendUint16(req, 2)
			req = binary.LittleEndian.AppendUint16(req, 0)
			req = binary.LittleEndian.AppendUint16(req, 2)
		} else {
			req = binary.LittleEndian.AppendUint16(req, 1)
			req = binary.LittleEndian.AppendUint16(req, 0)
		}
		// 1 predicate: cat = "c0" (colIdx, jpath, op, litType, val)
		req = binary.LittleEndian.AppendUint16(req, 1)
		req = binary.LittleEndian.AppendUint16(req, 1) // colIdx=1 (cat)
		req = binary.LittleEndian.AppendUint16(req, 0) // empty jpath
		req = append(req, collPredEq)
		req = append(req, collLitText)
		req = binary.LittleEndian.AppendUint32(req, 2)
		req = append(req, "c0"...)
		// 1 ORDER BY: id ASC or DESC (colIdx, jpath, oflags)
		req = binary.LittleEndian.AppendUint16(req, 1)
		req = binary.LittleEndian.AppendUint16(req, 0) // colIdx=0 (id)
		req = binary.LittleEndian.AppendUint16(req, 0) // empty jpath
		if desc {
			req = append(req, 1)
		} else {
			req = append(req, 0)
		}
		// Limit, Offset
		req = binary.LittleEndian.AppendUint64(req, uint64(limit))
		req = binary.LittleEndian.AppendUint64(req, uint64(offset))

		resp, err := cs.handleQueryOpen(req, nil)
		if err != nil {
			t.Fatalf("handleQueryOpen(explicit=%v,desc=%v,limit=%d,offset=%d): %v", explicit, desc, limit, offset, err)
		}
		routeLen := int(binary.LittleEndian.Uint16(resp[:2]))
		rBody := resp[2+routeLen:]
		cid := binary.LittleEndian.Uint64(rBody[:8])
		pageBuf := rBody[8:]
		nCols := 1
		if includePayload {
			nCols = 2
		}
		bmLen := (nCols + 7) / 8
		var got []int64
		pages := 0
		for {
			pages++
			flagsWord := binary.LittleEndian.Uint32(pageBuf[:4])
			terminal := (flagsWord & (1 << 31)) != 0
			nrows := int(flagsWord &^ (1 << 31))
			pos := 4
			for r := 0; r < nrows; r++ {
				bm := pageBuf[pos : pos+bmLen]
				pos += bmLen
				if (bm[0] & 1) != 0 {
					t.Fatalf("unexpected NULL id at row=%d nrows=%d pages=%d cid=%d head=%x", r, nrows, pages, cid, pageBuf[:min(32, len(pageBuf))])
				}
				id := int64(binary.LittleEndian.Uint64(pageBuf[pos : pos+8]))
				pos += 8
				if includePayload && (bm[0]&2) == 0 {
					slen := int(binary.LittleEndian.Uint32(pageBuf[pos : pos+4]))
					pos += 4 + slen
				}
				got = append(got, id)
			}
			if terminal {
				break
			}
			var fetchReq []byte
			fetchReq = binary.LittleEndian.AppendUint64(fetchReq, cid)
			pageBuf, err = cs.handleQueryNext(fetchReq, nil)
			if err != nil {
				t.Fatalf("handleQueryNext: %v", err)
			}
		}
		if explicit {
			cs.abort()
		}
		return got, pages
	}

	for _, explicit := range []bool{false, true} {
		// 1. ORDER BY id ASC LIMIT 100 (fast path VisitIndexRangeIDs early-stop)
		gotAsc, _ := runQuery(t, explicit, false, 100, 0, false)
		if len(gotAsc) != 100 {
			t.Fatalf("explicit=%v ASC LIMIT 100 got %d rows", explicit, len(gotAsc))
		}
		for i := 0; i < 100; i++ {
			if gotAsc[i] != int64(i*2) {
				t.Fatalf("explicit=%v ASC row %d got %d want %d", explicit, i, gotAsc[i], i*2)
			}
		}

		// 2. ORDER BY id DESC LIMIT 50 (falls back cleanly, descending order)
		gotDesc, _ := runQuery(t, explicit, true, 50, 0, false)
		if len(gotDesc) != 50 {
			t.Fatalf("explicit=%v DESC LIMIT 50 got %d rows", explicit, len(gotDesc))
		}
		for i := 0; i < 50; i++ {
			want := int64(998 - i*2)
			if gotDesc[i] != want {
				t.Fatalf("explicit=%v DESC row %d got %d want %d", explicit, i, gotDesc[i], want)
			}
		}

		// 3. ORDER BY id ASC LIMIT 50 OFFSET 20 (falls back cleanly)
		gotOff, _ := runQuery(t, explicit, false, 50, 20, false)
		if len(gotOff) != 50 {
			t.Fatalf("explicit=%v OFFSET 20 got %d rows", explicit, len(gotOff))
		}
		for i := 0; i < 50; i++ {
			want := int64((20 + i) * 2)
			if gotOff[i] != want {
				t.Fatalf("explicit=%v OFFSET row %d got %d want %d", explicit, i, gotOff[i], want)
			}
		}

		// 4. Unbounded ORDER BY id ASC with 2.5 KiB payload (>1 MiB total -> >=2 pages)
		gotAll, pages := runQuery(t, explicit, false, -1, 0, true)
		if pages < 2 || len(gotAll) != 500 {
			t.Fatalf("explicit=%v multi-page got %d rows across %d pages, want 500 across >=2 pages", explicit, len(gotAll), pages)
		}
		for i := 0; i < 500; i++ {
			if gotAll[i] != int64(i*2) {
				t.Fatalf("explicit=%v multi-page row %d got %d want %d", explicit, i, gotAll[i], i*2)
			}
		}
	}
}
