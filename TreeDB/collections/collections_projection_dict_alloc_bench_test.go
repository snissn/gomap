package collections

import (
	"bytes"
	"fmt"
	"reflect"
	"testing"

	"github.com/buger/jsonparser"
)

func bluesky16KBenchColumnStoreConfig() ColumnStoreConfig {
	return ColumnStoreConfig{
		Columns: []ColumnStoreColumn{
			{Name: "time_us", Path: "time_us", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart, Nullable: false},
			{Name: "kind", Path: "kind", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true, Nullable: false},
			{Name: "did", Path: "did", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true, Nullable: false},
			{Name: "commit.rkey", Path: "commit.rkey", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true, Nullable: true},
			{Name: "commit.operation", Path: "commit.operation", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true, Nullable: true},
			{Name: "commit.collection", Path: "commit.collection", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true, Nullable: true},
		},
	}
}

func bluesky16KBenchDeclaredRows(rowCount int) (ColumnStoreConfig, []columnDeclaredRow) {
	cfg := bluesky16KBenchColumnStoreConfig()
	kinds := []string{"commit", "commit", "commit", "commit", "identity", "account"}
	ops := []string{"create", "create", "create", "delete", "update"}
	cols := []string{
		"app.bsky.feed.like",
		"app.bsky.feed.post",
		"app.bsky.feed.repost",
		"app.bsky.graph.follow",
		"app.bsky.graph.block",
		"app.bsky.actor.profile",
	}
	dids := make([]string, 8192)
	for i := range dids {
		dids[i] = fmt.Sprintf("did:plc:benchuser%06dabcdef", i)
	}
	rkeys := make([]string, 8192)
	for i := range rkeys {
		rkeys[i] = fmt.Sprintf("3lb%010dxy", i)
	}
	rows := make([]columnDeclaredRow, rowCount)
	baseTime := int64(1730000000000000)
	for i := 0; i < rowCount; i++ {
		kind := kinds[i%len(kinds)]
		did := dids[(i*13+i/7)%len(dids)]
		timeUS := baseTime + int64(i)*10000
		var rkeyVal, opVal, colVal columnDeclaredValue
		if kind == "commit" {
			rkeyVal = columnDeclaredValue{Type: ColumnStoreValueString, Present: true, String: rkeys[(i*17+i/5)%len(rkeys)]}
			opVal = columnDeclaredValue{Type: ColumnStoreValueString, Present: true, String: ops[i%len(ops)]}
			colVal = columnDeclaredValue{Type: ColumnStoreValueString, Present: true, String: cols[i%len(cols)]}
		} else {
			rkeyVal = columnDeclaredValue{Type: ColumnStoreValueString, Present: false, Null: true}
			opVal = columnDeclaredValue{Type: ColumnStoreValueString, Present: false, Null: true}
			colVal = columnDeclaredValue{Type: ColumnStoreValueString, Present: false, Null: true}
		}
		rows[i] = columnDeclaredRow{
			ID: []byte(fmt.Sprintf("row-%08d", i)),
			Values: []columnDeclaredValue{
				{Type: ColumnStoreValueInt64, Present: true, Int64: timeUS},
				{Type: ColumnStoreValueString, Present: true, String: kind},
				{Type: ColumnStoreValueString, Present: true, String: did},
				rkeyVal,
				opVal,
				colVal,
			},
		}
	}
	return cfg, rows
}

func BenchmarkProjectColumnDeclaredRows16K(b *testing.B) {
	cfg, rows := bluesky16KBenchDeclaredRows(16000)
	nonContig := []ColumnStoreColumn{cfg.Columns[0], cfg.Columns[2], cfg.Columns[5]}

	b.Run("ZeroSelected", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			projected, release, err := projectColumnDeclaredRowsForColumnsPooled(cfg.Columns, nil, rows)
			if err != nil {
				b.Fatalf("project: %v", err)
			}
			if len(projected) != len(rows) {
				b.Fatalf("len=%d want %d", len(projected), len(rows))
			}
			if release != nil {
				release()
			}
		}
	})

	b.Run("NonContiguous", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			projected, release, err := projectColumnDeclaredRowsForColumnsPooled(cfg.Columns, nonContig, rows)
			if err != nil {
				b.Fatalf("project: %v", err)
			}
			if len(projected) != len(rows) {
				b.Fatalf("len=%d want %d", len(projected), len(rows))
			}
			if release != nil {
				release()
			}
		}
	})
}

func BenchmarkTypedColumnStringDictTemporaryCode16K(b *testing.B) {
	_, rows := bluesky16KBenchDeclaredRows(16000)
	dids := make([]string, len(rows))
	for i := range rows {
		dids[i] = rows[i].Values[2].String
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		state := acquireTypedColumnAdapterStringDictionaryBuildState(len(dids))
		var sum int64
		for _, did := range dids {
			sum += state.temporaryCode(did)
		}
		state.release()
		if sum == 0 {
			b.Fatal("unexpected zero sum")
		}
	}
}

func BenchmarkPrepareTypedColumnAdapterBatch16K(b *testing.B) {
	cfg, rows := bluesky16KBenchDeclaredRows(16000)
	fields := make([]TypedStorageField, len(cfg.Columns))
	for i, col := range cfg.Columns {
		fields[i] = TypedStorageField{
			Name:      col.Name,
			Path:      col.Path,
			ValueType: col.ValueType,
			Nullable:  col.Nullable,
			Owner:     TypedStorageOwnerColumnPart,
		}
	}
	opts := typedColumnAdapterOptions{
		Collection:    "bluesky",
		Namespace:     "default",
		SchemaVersion: 1,
		Fields:        fields,
	}
	rowSource := newTypedColumnDeclaredRowSource(cfg.Columns, rows)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		prepared, err := prepareTypedColumnAdapterBatchFromSource(opts, rowSource)
		if err != nil {
			b.Fatalf("prepareTypedColumnAdapterBatchFromSource: %v", err)
		}
		if prepared.Batch.Rows != len(rows) {
			b.Fatalf("rows=%d want %d", prepared.Batch.Rows, len(rows))
		}
		prepared.release()
	}
}

func BenchmarkColumnDeclaredStringInterner16K(b *testing.B) {
	cfg, rows := bluesky16KBenchDeclaredRows(16000)
	rawRows := make([][]jsonParserIndexValue, len(rows))
	for i, row := range rows {
		rawVals := make([]jsonParserIndexValue, len(cfg.Columns))
		rawVals[0] = jsonParserIndexValue{raw: []byte(fmt.Sprintf("%d", row.Values[0].Int64)), valueType: jsonparser.Number}
		rawVals[1] = jsonParserIndexValue{raw: []byte(row.Values[1].String), valueType: jsonparser.String}
		rawVals[2] = jsonParserIndexValue{raw: []byte(row.Values[2].String), valueType: jsonparser.String}
		if row.Values[3].Present {
			rawVals[3] = jsonParserIndexValue{raw: []byte(row.Values[3].String), valueType: jsonparser.String}
			rawVals[4] = jsonParserIndexValue{raw: []byte(row.Values[4].String), valueType: jsonparser.String}
			rawVals[5] = jsonParserIndexValue{raw: []byte(row.Values[5].String), valueType: jsonparser.String}
		} else {
			rawVals[3] = jsonParserIndexValue{valueType: jsonparser.NotExist}
			rawVals[4] = jsonParserIndexValue{valueType: jsonparser.NotExist}
			rawVals[5] = jsonParserIndexValue{valueType: jsonparser.NotExist}
		}
		rawRows[i] = rawVals
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		interner := acquireColumnDeclaredStringInterner(nil)
		var scratch []byte
		var sum int64
		for r := range rawRows {
			vals := rawRows[r]
			for c, col := range cfg.Columns {
				var si *columnDeclaredStringInterner
				if col.ValueType == ColumnStoreValueString && col.Dictionary {
					si = interner
				}
				v, err := convertColumnDeclaredJSONParserValueWithStringInterner(col, vals[c], &scratch, si)
				if err != nil {
					b.Fatalf("convert: %v", err)
				}
				sum += v.Int64 + int64(len(v.String))
			}
		}
		interner.release()
		if sum == 0 {
			b.Fatal("unexpected zero sum")
		}
	}
}

func TestPooledProjectionDictBatchAndInternerReuseParity(t *testing.T) {
	cfg, rows := bluesky16KBenchDeclaredRows(256)
	nonContig := []ColumnStoreColumn{cfg.Columns[0], cfg.Columns[2], cfg.Columns[5]}

	// 1. Pooled projection parity across consecutive cycles and error paths.
	wantZero, err := projectColumnDeclaredRowsForColumns(cfg.Columns, nil, rows)
	if err != nil {
		t.Fatalf("project zero: %v", err)
	}
	wantNonContig, err := projectColumnDeclaredRowsForColumns(cfg.Columns, nonContig, rows)
	if err != nil {
		t.Fatalf("project non-contiguous: %v", err)
	}
	for cycle := 0; cycle < 4; cycle++ {
		gotZero, releaseZero, err := projectColumnDeclaredRowsForColumnsPooled(cfg.Columns, nil, rows)
		if err != nil {
			t.Fatalf("cycle %d pooled zero: %v", cycle, err)
		}
		if !reflect.DeepEqual(gotZero, wantZero) {
			t.Fatalf("cycle %d pooled zero mismatch", cycle)
		}
		if releaseZero != nil {
			releaseZero()
			releaseZero() // idempotent
		}

		gotNC, releaseNC, err := projectColumnDeclaredRowsForColumnsPooled(cfg.Columns, nonContig, rows)
		if err != nil {
			t.Fatalf("cycle %d pooled non-contiguous: %v", cycle, err)
		}
		if !reflect.DeepEqual(gotNC, wantNonContig) {
			t.Fatalf("cycle %d pooled non-contiguous mismatch", cycle)
		}
		if releaseNC != nil {
			releaseNC()
			releaseNC() // idempotent
		}
	}
	if _, _, err := projectColumnDeclaredRowsForColumnsPooled(cfg.Columns, nonContig, []columnDeclaredRow{{ID: []byte("bad")}}); err == nil {
		t.Fatal("expected error for malformed row width")
	}

	// 2. Pooled string dictionary build state parity across low & high cardinality cycles.
	for cycle := 0; cycle < 4; cycle++ {
		high := acquireTypedColumnAdapterStringDictionaryBuildState(len(rows))
		for i := range rows {
			high.temporaryCode(rows[i].Values[2].String)
		}
		dictH, valsH, _, _ := high.sortedDictionaryAndRecode()
		if len(dictH) == 0 || len(valsH) != len(dictH) {
			t.Fatalf("cycle %d high dict len=%d vals=%d", cycle, len(dictH), len(valsH))
		}
		high.release()

		low := acquireTypedColumnAdapterStringDictionaryBuildState(len(rows))
		for i := range rows {
			low.temporaryCode(rows[i].Values[1].String)
		}
		dictL, valsL, _, _ := low.sortedDictionaryAndRecode()
		if len(dictL) != 3 || len(valsL) != 3 {
			t.Fatalf("cycle %d low dict len=%d vals=%d want 3", cycle, len(dictL), len(valsL))
		}
		low.release()
	}

	// 3. Pooled prepared batch slabs: exact cap == rowCount and zero stale bleed-through.
	fields := make([]TypedStorageField, len(cfg.Columns))
	for i, col := range cfg.Columns {
		fields[i] = TypedStorageField{
			Name:      col.Name,
			Path:      col.Path,
			ValueType: col.ValueType,
			Nullable:  col.Nullable,
			Owner:     TypedStorageOwnerColumnPart,
		}
	}
	opts := typedColumnAdapterOptions{
		Collection:    "bluesky",
		Namespace:     "default",
		SchemaVersion: 1,
		Fields:        fields,
	}
	first, err := prepareTypedColumnAdapterBatchFromSource(opts, newTypedColumnDeclaredRowSource(cfg.Columns, rows))
	if err != nil {
		t.Fatalf("prepare first: %v", err)
	}
	for name, col := range first.Batch.Columns {
		if cap(col) != len(rows) {
			t.Fatalf("column %q cap=%d want %d", name, cap(col), len(rows))
		}
	}
	for name, nulls := range first.Batch.Nulls {
		if cap(nulls) != len(rows) {
			t.Fatalf("nulls %q cap=%d want %d", name, cap(nulls), len(rows))
		}
	}
	if first.pooledInt64Holder == nil || first.pooledBoolHolder == nil {
		t.Fatalf("expected pooled slab holders for 256-row batch")
	}
	backingWithHolders := preparedTypedBatchBackingBytes(first)
	savedInt64Holder := first.pooledInt64Holder
	savedBoolHolder := first.pooledBoolHolder
	first.pooledInt64Holder = nil
	first.pooledBoolHolder = nil
	backingWithoutHolders := preparedTypedBatchBackingBytes(first)
	first.pooledInt64Holder = savedInt64Holder
	first.pooledBoolHolder = savedBoolHolder
	wantTailBytes := int64(cap(savedInt64Holder.buf)-7*len(rows))*8 + int64(cap(savedBoolHolder.buf)-6*len(rows))
	if wantTailBytes <= 0 {
		t.Fatalf("expected positive pooled tail bytes, got %d", wantTailBytes)
	}
	if backingWithHolders-backingWithoutHolders != wantTailBytes {
		t.Fatalf("preparedTypedBatchBackingBytes tail=%d want %d", backingWithHolders-backingWithoutHolders, wantTailBytes)
	}
	first.release()
	first.release() // idempotent

	// Second batch with all non-null values (same 256-row size class as first)
	// must reuse the same bool/int64 slab buckets without seeing stale nulls/defaults.
	allCommitRows := make([]columnDeclaredRow, 256)
	for i := range allCommitRows {
		allCommitRows[i] = columnDeclaredRow{
			ID: []byte(fmt.Sprintf("c-%04d", i)),
			Values: []columnDeclaredValue{
				{Type: ColumnStoreValueInt64, Present: true, Int64: int64(i)},
				{Type: ColumnStoreValueString, Present: true, String: "commit"},
				{Type: ColumnStoreValueString, Present: true, String: fmt.Sprintf("did:plc:%04d", i)},
				{Type: ColumnStoreValueString, Present: true, String: fmt.Sprintf("rkey-%04d", i)},
				{Type: ColumnStoreValueString, Present: true, String: "create"},
				{Type: ColumnStoreValueString, Present: true, String: "app.bsky.feed.post"},
			},
		}
	}
	second, err := prepareTypedColumnAdapterBatchFromSource(opts, newTypedColumnDeclaredRowSource(cfg.Columns, allCommitRows))
	if err != nil {
		t.Fatalf("prepare second: %v", err)
	}
	for name, nulls := range second.Batch.Nulls {
		for r, isNull := range nulls {
			if isNull {
				t.Fatalf("stale null at column %q row %d after slab reuse", name, r)
			}
		}
	}
	for name, defaults := range second.Batch.Defaults {
		for r, isDefault := range defaults {
			if isDefault {
				t.Fatalf("stale default at column %q row %d after slab reuse", name, r)
			}
		}
	}
	second.release()

	// 4. Pooled string interner: previously returned strings remain immutable after release & reuse.
	interner1 := acquireColumnDeclaredStringInterner(nil)
	kept := make([]string, 64)
	for i := range kept {
		kept[i] = interner1.intern([]byte(fmt.Sprintf("did:plc:batch1-%04d", i)))
	}
	interner1.release()

	interner2 := acquireColumnDeclaredStringInterner(nil)
	for i := 0; i < 64; i++ {
		got := interner2.intern([]byte(fmt.Sprintf("did:plc:batch2-%04d", i)))
		if got != fmt.Sprintf("did:plc:batch2-%04d", i) {
			t.Fatalf("batch2 intern mismatch: %q", got)
		}
	}
	interner2.release()

	for i, s := range kept {
		want := fmt.Sprintf("did:plc:batch1-%04d", i)
		if !bytes.Equal([]byte(s), []byte(want)) {
			t.Fatalf("kept[%d]=%q corrupted after interner reuse, want %q", i, s, want)
		}
	}
}
