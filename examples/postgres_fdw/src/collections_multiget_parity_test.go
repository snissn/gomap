package main

import (
	"encoding/binary"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
)

func TestMultiGetBatchedRowProjectorParityAndPagination(t *testing.T) {
	dir := t.TempDir()
	owner, err := openFDWOwner(dir)
	if err != nil {
		t.Fatalf("openFDWOwner: %v", err)
	}
	defer func() { _ = owner.Close() }()

	spec := fdwTableSpec{
		Store:  "mg_row_parity",
		Engine: wireEngineRow,
		PKIdx:  0,
		Columns: []fdwColumnSpec{
			{Name: "id", Type: colTypeInt8, NotNull: true},
			{Name: "tag", Type: colTypeText, NotNull: false},
			{Name: "score", Type: colTypeFloat8, NotNull: false},
			{Name: "payload", Type: colTypeText, NotNull: false},
		},
	}
	entry, _, err := owner.openOrCreateCollection(spec, false)
	if err != nil {
		t.Fatalf("openOrCreateCollection: %v", err)
	}
	if !entry.useRowAPI {
		t.Fatalf("expected EngineRow collection to use RowAPI")
	}

	// Insert 300 rows (~4 KiB payload each -> >1 MiB total to force multi-page rollover).
	const totalRows = 300
	bigPad := strings.Repeat("x", 4096)
	ids := make([][]byte, totalRows)
	rows := make([][]collections.RowValue, totalRows)
	for i := 0; i < totalRows; i++ {
		pk, _ := encodePKBytes(colTypeInt8, collCell{i64: int64(i)})
		ids[i] = pk
		rows[i] = []collections.RowValue{
			cellToRowValue(spec.Columns[0], collCell{i64: int64(i)}),
			cellToRowValue(spec.Columns[1], collCell{str: fmt.Sprintf("tag_%03d", i)}),
			cellToRowValue(spec.Columns[2], collCell{f64: float64(i) * 1.5}),
			cellToRowValue(spec.Columns[3], collCell{str: fmt.Sprintf("%03d_%s", i, bigPad)}),
		}
	}
	if _, err := entry.col.InsertRowBatch(ids, rows); err != nil {
		t.Fatalf("InsertRowBatch: %v", err)
	}

	cs := newCollSession(owner)
	defer cs.abort()
	const handle uint32 = 1
	cs.handles[handle] = entry

	runMultiGet := func(t *testing.T, explicit bool, projMask uint64, reqKeys []int64) ([][]collCell, int) {
		t.Helper()
		var req []byte
		req = binary.LittleEndian.AppendUint32(req, handle)
		var flags byte
		if explicit {
			flags = collFlagExplicitTxn
		} else {
			flags = collFlagAutocommitRO
		}
		req = append(req, flags)
		req = binary.LittleEndian.AppendUint32(req, uint32(len(reqKeys)))
		for _, k := range reqKeys {
			req = binary.LittleEndian.AppendUint64(req, uint64(k))
		}
		req = binary.LittleEndian.AppendUint64(req, projMask)

		var outTypes []byte
		if projMask == 0 {
			for _, c := range spec.Columns {
				outTypes = append(outTypes, c.Type)
			}
		} else {
			for i, c := range spec.Columns {
				if (projMask & (1 << uint(i))) != 0 {
					outTypes = append(outTypes, c.Type)
				}
			}
		}

		resp, err := cs.handleMultiGet(req, nil)
		if err != nil {
			t.Fatalf("handleMultiGet(explicit=%v, mask=%#x): %v", explicit, projMask, err)
		}
		cid := binary.LittleEndian.Uint64(resp[:8])
		pageBuf := resp[8:]
		pages := 0
		var got [][]collCell
		for {
			pages++
			flagsWord := binary.LittleEndian.Uint32(pageBuf[:4])
			terminal := (flagsWord & (1 << 31)) != 0
			nrows := int(flagsWord &^ (1 << 31))
			pos := 4
			bmLen := (len(outTypes) + 7) / 8
			for r := 0; r < nrows; r++ {
				bm := pageBuf[pos : pos+bmLen]
				pos += bmLen
				row := make([]collCell, len(outTypes))
				for cIdx, ct := range outTypes {
					if (bm[cIdx/8] & (1 << uint(cIdx%8))) != 0 {
						row[cIdx] = collCell{isNull: true}
						continue
					}
					switch ct {
					case colTypeInt8:
						row[cIdx] = collCell{i64: int64(binary.LittleEndian.Uint64(pageBuf[pos : pos+8]))}
						pos += 8
					case colTypeFloat8:
						bits := binary.LittleEndian.Uint64(pageBuf[pos : pos+8])
						row[cIdx] = collCell{f64: math.Float64frombits(bits)}
						pos += 8
					case colTypeText:
						slen := int(binary.LittleEndian.Uint32(pageBuf[pos : pos+4]))
						pos += 4
						row[cIdx] = collCell{str: string(pageBuf[pos : pos+slen])}
						pos += slen
					default:
						t.Fatalf("unexpected colType %d", ct)
					}
				}
				got = append(got, row)
			}
			if terminal {
				break
			}
			if cid == 0 {
				t.Fatalf("non-terminal MultiGet page returned cid=0")
			}
			var fetchReq []byte
			fetchReq = binary.LittleEndian.AppendUint64(fetchReq, cid)
			pageBuf, err = cs.handleQueryNext(fetchReq, nil)
			if err != nil {
				t.Fatalf("handleFetch: %v", err)
			}
		}
		if explicit {
			cs.abort()
		}
		return got, pages
	}

	reqKeys := make([]int64, 0, 300)
	wantPresent := make([]int64, 0, 280)
	for i := 0; i < 280; i++ {
		reqKeys = append(reqKeys, int64(i))
		wantPresent = append(wantPresent, int64(i))
		if i%14 == 0 {
			reqKeys = append(reqKeys, int64(100000+i))
		}
	}

	for _, explicit := range []bool{false, true} {
		gotAll, pages := runMultiGet(t, explicit, 0, reqKeys)
		if pages < 2 {
			t.Fatalf("explicit=%v full-row MultiGet expected >=2 pages for >1MiB response, got %d", explicit, pages)
		}
		if len(gotAll) != len(wantPresent) {
			t.Fatalf("explicit=%v full-row MultiGet got %d rows, want %d", explicit, len(gotAll), len(wantPresent))
		}
		for i, k := range wantPresent {
			if gotAll[i][0].i64 != k || gotAll[i][1].str != fmt.Sprintf("tag_%03d", k) || gotAll[i][2].f64 != float64(k)*1.5 {
				t.Fatalf("explicit=%v row %d mismatch: got (%d,%q,%v)", explicit, i, gotAll[i][0].i64, gotAll[i][1].str, gotAll[i][2].f64)
			}
		}

		const partialMask uint64 = (1 << 0) | (1 << 2)
		gotPart, _ := runMultiGet(t, explicit, partialMask, reqKeys)
		if len(gotPart) != len(wantPresent) {
			t.Fatalf("explicit=%v partial MultiGet got %d rows, want %d", explicit, len(gotPart), len(wantPresent))
		}
		for i, k := range wantPresent {
			if gotPart[i][0].i64 != k || gotPart[i][1].f64 != float64(k)*1.5 {
				t.Fatalf("explicit=%v partial row %d mismatch: got (%d,%v)", explicit, i, gotPart[i][0].i64, gotPart[i][1].f64)
			}
		}
	}
}
