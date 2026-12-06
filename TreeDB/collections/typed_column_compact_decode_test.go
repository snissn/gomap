package collections

import (
	"fmt"
	"reflect"
	"testing"
)

func TestTypedColumnCompactPartParityAndReuse(t *testing.T) {
	fields := []TypedStorageField{
		{Name: "id_num", Path: "id_num", ValueType: "int64", Nullable: false, Owner: TypedStorageOwnerColumnPart},
		{Name: "kind", Path: "kind", ValueType: "string", Nullable: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "did", Path: "did", ValueType: "string", Nullable: false, Owner: TypedStorageOwnerColumnPart},
		{Name: "flag", Path: "flag", ValueType: "bool", Nullable: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "score", Path: "score", ValueType: "double", Nullable: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "opt_num", Path: "opt_num", ValueType: "int64", Nullable: true, Owner: TypedStorageOwnerColumnPart},
	}

	buildPart := func(t *testing.T, batchTag string, rowCount int, sortByDid bool) *typedColumnAdapterPart {
		t.Helper()
		rows := make([]typedColumnAdapterRow, rowCount)
		for i := 0; i < rowCount; i++ {
			vals := map[string]columnDeclaredValue{
				"id_num": {Type: "int64", Present: true, Int64: int64(1000 + i)},
				"did":    {Type: "string", Present: true, String: fmt.Sprintf("did:plc:%s-%03d", batchTag, (rowCount-1-i)%17)},
			}
			switch i % 3 {
			case 0:
				vals["kind"] = columnDeclaredValue{Type: "string", Present: true, String: fmt.Sprintf("commit-%s-%d", batchTag, i%5)}
				vals["flag"] = columnDeclaredValue{Type: "bool", Present: true, Bool: i%2 == 0}
				vals["score"] = columnDeclaredValue{Type: "double", Present: true, Double: float64(i) * 1.25}
				vals["opt_num"] = columnDeclaredValue{Type: "int64", Present: true, Int64: int64(-i * 7)}
			case 1:
				vals["kind"] = columnDeclaredValue{Type: "string", Present: true, Null: true}
				vals["flag"] = columnDeclaredValue{Type: "bool", Present: true, Null: true}
				vals["score"] = columnDeclaredValue{Type: "double", Present: true, Null: true}
				vals["opt_num"] = columnDeclaredValue{Type: "int64", Present: true, Null: true}
			case 2:
				vals["kind"] = columnDeclaredValue{Type: "string", Present: false, Null: true}
				vals["flag"] = columnDeclaredValue{Type: "bool", Present: false, Null: true}
				vals["score"] = columnDeclaredValue{Type: "double", Present: false, Null: true}
				vals["opt_num"] = columnDeclaredValue{Type: "int64", Present: false, Null: true}
			}
			rows[i] = typedColumnAdapterRow{
				PrimaryID: int64(i),
				Values:    vals,
			}
		}

		opts := typedColumnAdapterOptions{
			Fields:        fields,
			SchemaVersion: 1,
		}
		if sortByDid {
			opts.SortKey = []ColumnSortKey{{Column: "did", Direction: ColumnSortAscending}}
		}
		built, err := buildTypedColumnAdapterPart(opts, rows)
		if err != nil {
			t.Fatalf("buildTypedColumnAdapterPart(%s): %v", batchTag, err)
		}
		img, err := built.buildImage()
		if err != nil {
			t.Fatalf("buildImage(%s): %v", batchTag, err)
		}
		readOpts := typedColumnAdapterOptions{
			Fields:          fields,
			SchemaVersion:   1,
			DictionaryModes: typedColumnValuesByCodeDictionaryModes(fields),
		}
		part, err := typedColumnAdapterPartFromBytesForReconstruction(readOpts, img.Bytes)
		if err != nil {
			t.Fatalf("typedColumnAdapterPartFromBytesForReconstruction(%s): %v", batchTag, err)
		}
		return part
	}

	var compact typedColumnCompactPart
	cases := []struct {
		tag       string
		rows      int
		sortByDid bool
	}{
		{tag: "a", rows: 64, sortByDid: false},
		{tag: "b", rows: 192, sortByDid: true},
		{tag: "c", rows: 31, sortByDid: true},
	}

	var refScratch []columnDeclaredValue
	gotRow := make([]columnDeclaredValue, len(fields))
	for _, tc := range cases {
		part := buildPart(t, tc.tag, tc.rows, tc.sortByDid)
		refDecoded, err := part.scanDecodedValuesSelectedForReconstruction(nil, true)
		if err != nil {
			t.Fatalf("scanDecodedValuesSelectedForReconstruction(%s): %v", tc.tag, err)
		}
		if err := compact.decodeFromPart(part, true); err != nil {
			t.Fatalf("compact.decodeFromPart(%s): %v", tc.tag, err)
		}
		for rowIdx := 0; rowIdx < tc.rows; rowIdx++ {
			refVals, err := refDecoded.valuesForRowInto(rowIdx, refScratch)
			if err != nil {
				t.Fatalf("ref valuesForRowInto(%s, %d): %v", tc.tag, rowIdx, err)
			}
			refScratch = refVals
			partRow, err := compact.resolveRow(rowIdx)
			if err != nil {
				t.Fatalf("compact.resolveRow(%s, %d): %v", tc.tag, rowIdx, err)
			}
			for colIdx := range fields {
				if err := compact.writeValueAt(colIdx, partRow, &gotRow[colIdx]); err != nil {
					t.Fatalf("compact.writeValueAt(%s, row=%d, col=%d): %v", tc.tag, rowIdx, colIdx, err)
				}
			}
			if !reflect.DeepEqual(gotRow, refVals) {
				t.Fatalf("parity mismatch(%s, row=%d):\ngot:  %+v\nwant: %+v", tc.tag, rowIdx, gotRow, refVals)
			}
		}
		compact.resetRefs()
	}
}

func TestTypedColumnCompactPartWriteColumnRangeZeroedParity(t *testing.T) {
	fields := []TypedStorageField{
		{Name: "id_num", Path: "id_num", ValueType: "int64", Nullable: false, Owner: TypedStorageOwnerColumnPart},
		{Name: "kind", Path: "kind", ValueType: "string", Nullable: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "did", Path: "did", ValueType: "string", Nullable: false, Owner: TypedStorageOwnerColumnPart},
		{Name: "flag", Path: "flag", ValueType: "bool", Nullable: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "dense_flag", Path: "dense_flag", ValueType: "bool", Nullable: false, Owner: TypedStorageOwnerColumnPart},
		{Name: "score", Path: "score", ValueType: "double", Nullable: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "opt_num", Path: "opt_num", ValueType: "int64", Nullable: true, Owner: TypedStorageOwnerColumnPart},
	}

	buildPart := func(t *testing.T, rowCount int, sortByDid bool, useValuesByCode bool) *typedColumnAdapterPart {
		t.Helper()
		rows := make([]typedColumnAdapterRow, rowCount)
		for i := 0; i < rowCount; i++ {
			vals := map[string]columnDeclaredValue{
				"id_num":     {Type: "int64", Present: true, Int64: int64(5000 + i)},
				"did":        {Type: "string", Present: true, String: fmt.Sprintf("did:plc:bulk-%03d", (rowCount-1-i)%23)},
				"dense_flag": {Type: "bool", Present: true, Bool: i%2 == 1},
			}
			switch i % 3 {
			case 0:
				vals["kind"] = columnDeclaredValue{Type: "string", Present: true, String: fmt.Sprintf("commit-%d", i%7)}
				vals["flag"] = columnDeclaredValue{Type: "bool", Present: true, Bool: i%2 == 0}
				vals["score"] = columnDeclaredValue{Type: "double", Present: true, Double: float64(i) * 0.75}
				vals["opt_num"] = columnDeclaredValue{Type: "int64", Present: true, Int64: int64(-i * 11)}
			case 1:
				vals["kind"] = columnDeclaredValue{Type: "string", Present: true, Null: true}
				vals["flag"] = columnDeclaredValue{Type: "bool", Present: true, Null: true}
				vals["score"] = columnDeclaredValue{Type: "double", Present: true, Null: true}
				vals["opt_num"] = columnDeclaredValue{Type: "int64", Present: true, Null: true}
			case 2:
				vals["kind"] = columnDeclaredValue{Type: "string", Present: false, Null: true}
				vals["flag"] = columnDeclaredValue{Type: "bool", Present: false, Null: true}
				vals["score"] = columnDeclaredValue{Type: "double", Present: false, Null: true}
				vals["opt_num"] = columnDeclaredValue{Type: "int64", Present: false, Null: true}
			}
			rows[i] = typedColumnAdapterRow{PrimaryID: int64(i), Values: vals}
		}
		opts := typedColumnAdapterOptions{Fields: fields, SchemaVersion: 1}
		if sortByDid {
			opts.SortKey = []ColumnSortKey{{Column: "did", Direction: ColumnSortAscending}}
		}
		built, err := buildTypedColumnAdapterPart(opts, rows)
		if err != nil {
			t.Fatalf("buildTypedColumnAdapterPart: %v", err)
		}
		img, err := built.buildImage()
		if err != nil {
			t.Fatalf("buildImage: %v", err)
		}
		readOpts := typedColumnAdapterOptions{Fields: fields, SchemaVersion: 1}
		if useValuesByCode {
			readOpts.DictionaryModes = typedColumnValuesByCodeDictionaryModes(fields)
		}
		part, err := typedColumnAdapterPartFromBytesForReconstruction(readOpts, img.Bytes)
		if err != nil {
			t.Fatalf("typedColumnAdapterPartFromBytesForReconstruction: %v", err)
		}
		return part
	}

	var compact typedColumnCompactPart
	numCols := len(fields)
	for _, tc := range []struct {
		name            string
		rows            int
		sortByDid       bool
		useValuesByCode bool
	}{
		{name: "identity_dictByCode", rows: 530, sortByDid: false, useValuesByCode: true},
		{name: "sorted_dictByCode", rows: 530, sortByDid: true, useValuesByCode: true},
		{name: "identity_revDict", rows: 137, sortByDid: false, useValuesByCode: false},
		{name: "sorted_revDict", rows: 137, sortByDid: true, useValuesByCode: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			part := buildPart(t, tc.rows, tc.sortByDid, tc.useValuesByCode)
			if err := compact.decodeFromPart(part, true); err != nil {
				t.Fatalf("decodeFromPart: %v", err)
			}
			defer compact.resetRefs()

			want := make([]columnDeclaredValue, tc.rows*numCols)
			for r := 0; r < tc.rows; r++ {
				partRow, err := compact.resolveRow(r)
				if err != nil {
					t.Fatalf("resolveRow(%d): %v", r, err)
				}
				for c := 0; c < numCols; c++ {
					if err := compact.writeValueAt(c, partRow, &want[r*numCols+c]); err != nil {
						t.Fatalf("writeValueAt(row=%d, col=%d): %v", r, c, err)
					}
				}
			}

			got := make([]columnDeclaredValue, tc.rows*numCols)
			const tileRows = 64
			for tileStart := 0; tileStart < tc.rows; tileStart += tileRows {
				tileLen := tc.rows - tileStart
				if tileLen > tileRows {
					tileLen = tileRows
				}
				tileDst := got[tileStart*numCols : (tileStart+tileLen)*numCols]
				for c := 0; c < numCols; c++ {
					if err := compact.writeColumnRangeZeroed(c, tileStart, tileLen, tileDst, c, numCols); err != nil {
						t.Fatalf("writeColumnRangeZeroed(col=%d, start=%d, len=%d): %v", c, tileStart, tileLen, err)
					}
				}
			}

			if !reflect.DeepEqual(got, want) {
				for r := 0; r < tc.rows; r++ {
					gotRow := got[r*numCols : (r+1)*numCols]
					wantRow := want[r*numCols : (r+1)*numCols]
					if !reflect.DeepEqual(gotRow, wantRow) {
						t.Fatalf("row %d mismatch:\ngot:  %+v\nwant: %+v", r, gotRow, wantRow)
					}
				}
			}
		})
	}
}

func TestColumnDeclaredValueSlabPoolReuseAndClear(t *testing.T) {
	// Size > legacy 25000 cap (e.g., 40960 = 4096 rows * 10 cols) must be cleared on release.
	const n = 40960
	slab := acquireColumnDeclaredValueSlab(n)
	if len(slab) != n {
		t.Fatalf("len(slab)=%d want %d", len(slab), n)
	}
	slab[0] = columnDeclaredValue{Type: "string", Present: true, String: "dirty"}
	slab[n-1] = columnDeclaredValue{Type: "int64", Present: true, Int64: 42}
	releaseColumnDeclaredValueSlabs([][]columnDeclaredValue{slab})

	reused := acquireColumnDeclaredValueSlabLoose(n - 100)
	if len(reused) != n-100 {
		t.Fatalf("len(reused)=%d want %d", len(reused), n-100)
	}
	if reused[0].Present || reused[0].String != "" {
		t.Fatalf("reused[0] not cleared: %+v", reused[0])
	}
	releaseColumnDeclaredValueSlabs([][]columnDeclaredValue{reused})
}

func BenchmarkTypedColumnCompactPartDecodeAndMaterialize(b *testing.B) {
	fields := []TypedStorageField{
		{Name: "kind", Path: "kind", ValueType: "string", Nullable: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "operation", Path: "commit.operation", ValueType: "string", Nullable: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "collection", Path: "commit.collection", ValueType: "string", Nullable: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "did", Path: "did", ValueType: "string", Nullable: false, Owner: TypedStorageOwnerColumnPart},
		{Name: "time_us", Path: "time_us", ValueType: "int64", Nullable: false, Owner: TypedStorageOwnerColumnPart},
	}
	const rowCount = 4096
	rows := make([]typedColumnAdapterRow, rowCount)
	for i := 0; i < rowCount; i++ {
		rows[i] = typedColumnAdapterRow{
			PrimaryID: int64(i),
			Values: map[string]columnDeclaredValue{
				"kind":              {Type: "string", Present: true, String: "commit"},
				"commit.operation":  {Type: "string", Present: true, String: "create"},
				"commit.collection": {Type: "string", Present: true, String: fmt.Sprintf("app.bsky.feed.col%d", i%4)},
				"did":               {Type: "string", Present: true, String: fmt.Sprintf("did:plc:user%04d", i%128)},
				"time_us":           {Type: "int64", Present: true, Int64: int64(1732200000000000 + i*1000)},
			},
		}
	}
	opts := typedColumnAdapterOptions{
		Fields:        fields,
		SchemaVersion: 1,
		SortKey: []ColumnSortKey{
			{Column: "did", Direction: ColumnSortAscending},
			{Column: "time_us", Direction: ColumnSortAscending},
		},
	}
	built, err := buildTypedColumnAdapterPart(opts, rows)
	if err != nil {
		b.Fatalf("buildTypedColumnAdapterPart: %v", err)
	}
	img, err := built.buildImage()
	if err != nil {
		b.Fatalf("buildImage: %v", err)
	}
	readOpts := typedColumnAdapterOptions{
		Fields:          fields,
		SchemaVersion:   1,
		DictionaryModes: typedColumnValuesByCodeDictionaryModes(fields),
	}
	part, err := typedColumnAdapterPartFromBytesForReconstruction(readOpts, img.Bytes)
	if err != nil {
		b.Fatalf("typedColumnAdapterPartFromBytesForReconstruction: %v", err)
	}
	dst := make([]columnDeclaredValue, rowCount*len(fields))

	b.Run("LegacyScanAndValuesForRowInto", func(b *testing.B) {
		var scratch []columnDeclaredValue
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			decoded, err := part.scanDecodedValuesSelectedForReconstruction(nil, true)
			if err != nil {
				b.Fatalf("scanDecodedValuesSelectedForReconstruction: %v", err)
			}
			for r := 0; r < rowCount; r++ {
				vals, err := decoded.valuesForRowInto(r, scratch)
				if err != nil {
					b.Fatalf("valuesForRowInto: %v", err)
				}
				scratch = vals
				copy(dst[r*len(fields):(r+1)*len(fields)], vals)
			}
		}
	})

	b.Run("CompactPartDecodeAndWriteValueAt", func(b *testing.B) {
		var compact typedColumnCompactPart
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if err := compact.decodeFromPart(part, true); err != nil {
				b.Fatalf("decodeFromPart: %v", err)
			}
			for r := 0; r < rowCount; r++ {
				partRow, err := compact.resolveRow(r)
				if err != nil {
					b.Fatalf("resolveRow: %v", err)
				}
				base := r * len(fields)
				for c := range fields {
					if err := compact.writeValueAt(c, partRow, &dst[base+c]); err != nil {
						b.Fatalf("writeValueAt: %v", err)
					}
				}
			}
			compact.resetRefs()
		}
	})

	b.Run("CompactPartDecodeAndWriteColumnRangeZeroed", func(b *testing.B) {
		var compact typedColumnCompactPart
		numCols := len(fields)
		const tileRows = 256
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			clear(dst)
			if err := compact.decodeFromPart(part, true); err != nil {
				b.Fatalf("decodeFromPart: %v", err)
			}
			for tileStart := 0; tileStart < rowCount; tileStart += tileRows {
				tileLen := rowCount - tileStart
				if tileLen > tileRows {
					tileLen = tileRows
				}
				tileDst := dst[tileStart*numCols : (tileStart+tileLen)*numCols]
				for c := 0; c < numCols; c++ {
					if err := compact.writeColumnRangeZeroed(c, tileStart, tileLen, tileDst, c, numCols); err != nil {
						b.Fatalf("writeColumnRangeZeroed: %v", err)
					}
				}
			}
			compact.resetRefs()
		}
	})
}
