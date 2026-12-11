package collections

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/snissn/gomap/TreeDB/internal/crc"
)

type colSplitCountingReaderAt struct {
	data  []byte
	calls atomic.Int64
	bytes atomic.Int64

	mu     sync.Mutex
	ranges [][2]int64
}

func (c *colSplitCountingReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 || off >= int64(len(c.data)) {
		return 0, io.EOF
	}
	n := copy(p, c.data[off:])
	c.calls.Add(1)
	c.bytes.Add(int64(n))
	c.mu.Lock()
	c.ranges = append(c.ranges, [2]int64{off, off + int64(n)})
	c.mu.Unlock()
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (c *colSplitCountingReaderAt) reset() {
	c.calls.Store(0)
	c.bytes.Store(0)
	c.mu.Lock()
	c.ranges = c.ranges[:0]
	c.mu.Unlock()
}

func TestColumnSplit_AllSixTypesRoundTripAndBounds(t *testing.T) {
	const numRows = 500 // spans multiple 128-row blocks + exercises 2-byte dict (>256 unique values)
	const blockRows = 128

	schema := []ColumnSplitColumnSpec{
		{Name: "ts", Type: ColumnSplitInt64, BucketDiv: 60_000_000_000, CodecProfile: AutoCodecSpeed, HasCodecProfile: true},
		{Name: "sev_num", Type: ColumnSplitUint8, BuildRLE: true},
		{Name: "service", Type: ColumnSplitDictString, BuildRLE: true, BuildPartitionRanges: true, PartitionKeyColumn: "ts", BoundsUint8Column: "sev_num"},
		{Name: "wide_dict", Type: ColumnSplitDictString}, // >256 unique entries -> 2-byte dict IDs
		{Name: "trace_id", Type: ColumnSplitString},      // lower-hex even length -> hex nibble packed
		{Name: "body", Type: ColumnSplitString, CodecProfile: AutoCodecDensity, HasCodecProfile: true},
		{Name: "payload", Type: ColumnSplitBytes},
		{Name: "hex_bytes", Type: ColumnSplitBytes},
		{Name: "attrs", Type: ColumnSplitStringMap},
	}

	w, err := NewColumnSplitWriter(ColumnSplitWriterOptions{
		Schema:       schema,
		BlockRows:    blockRows,
		CodecProfile: AutoCodecBalanced,
	})
	if err != nil {
		t.Fatalf("NewColumnSplitWriter: %v", err)
	}

	baseTS := int64(1_700_000_000_000_000_000)
	services := []string{"auth", "billing", "checkout", "frontend"}

	wantTS := make([]int64, numRows)
	wantSev := make([]uint8, numRows)
	wantSvc := make([]string, numRows)
	wantWide := make([]string, numRows)
	wantTrace := make([]string, numRows)
	wantBody := make([]string, numRows)
	wantPayload := make([][]byte, numRows)
	wantHexBytes := make([][]byte, numRows)
	wantAttrs := make([]map[string]string, numRows)

	for i := 0; i < numRows; i++ {
		svcIdx := i / 125
		if svcIdx >= len(services) {
			svcIdx = len(services) - 1
		}
		ts := baseTS + int64(i/20)*60_000_000_000 + int64(i%20)*1_000_000
		if i == 0 {
			ts = baseTS - 120_000_000_000
		}
		sev := uint8((svcIdx*5 + (i % 4)) % 256)
		svc := services[svcIdx]
		wide := fmt.Sprintf("tag-%04d", i%310) // 310 distinct strings -> DictIDWidth == 2
		trace := ""
		if i%17 != 0 {
			trace = fmt.Sprintf("%032x", i*7919+13)
		}
		body := fmt.Sprintf("request %d service=%s status=ok detail=utf8-\xc3\xa9", i, svc)
		payload := []byte{byte(i), byte(i >> 8), 0x00, 0xFF, byte('A' + (i % 26))}
		if i%13 == 0 {
			payload = nil
		}
		hexB := []byte(fmt.Sprintf("%016x", uint64(i)*0x9e3779b97f4a7c15))
		var attrs map[string]string
		if i%5 != 0 {
			attrs = map[string]string{
				"env":    "prod",
				"region": fmt.Sprintf("us-east-%d", i%3),
				"req":    fmt.Sprintf("r-%d", i),
			}
		}

		wantTS[i] = ts
		wantSev[i] = sev
		wantSvc[i] = svc
		wantWide[i] = wide
		wantTrace[i] = trace
		wantBody[i] = body
		wantPayload[i] = payload
		wantHexBytes[i] = hexB
		wantAttrs[i] = attrs

		if err := w.AddRow([]any{ts, sev, svc, wide, trace, body, payload, hexB, attrs}); err != nil {
			t.Fatalf("AddRow(%d): %v", i, err)
		}
	}

	var buf bytes.Buffer
	st, err := w.Finish(&buf)
	if err != nil {
		t.Fatalf("Finish: %v", err)
	}
	if st.RowCount != numRows {
		t.Fatalf("RowCount=%d want %d", st.RowCount, numRows)
	}
	if st.HexPackedBlocks == 0 {
		t.Fatalf("expected hex-nibble packed blocks for trace_id / hex_bytes, got 0")
	}
	// Verify trace_id and hex_bytes used hex packing while body and payload did not.
	if st.ColumnStats[4].HexPackedBlocks != st.ColumnStats[4].BlockCount {
		t.Fatalf("trace_id HexPackedBlocks=%d want %d", st.ColumnStats[4].HexPackedBlocks, st.ColumnStats[4].BlockCount)
	}
	if st.ColumnStats[5].HexPackedBlocks != 0 {
		t.Fatalf("body unexpectedly hex-packed %d blocks", st.ColumnStats[5].HexPackedBlocks)
	}
	if st.ColumnStats[7].HexPackedBlocks != st.ColumnStats[7].BlockCount {
		t.Fatalf("hex_bytes HexPackedBlocks=%d want %d", st.ColumnStats[7].HexPackedBlocks, st.ColumnStats[7].BlockCount)
	}

	ra := &colSplitCountingReaderAt{data: buf.Bytes()}
	r, err := OpenColumnSplitReader(ra, int64(len(ra.data)))
	if err != nil {
		t.Fatalf("OpenColumnSplitReader: %v", err)
	}
	if r.RowCount() != numRows || r.BlockRows() != blockRows || r.ColumnCount() != len(schema) {
		t.Fatalf("header mismatch: rows=%d blockRows=%d cols=%d", r.RowCount(), r.BlockRows(), r.ColumnCount())
	}

	wideMeta, ok := r.ColumnMetaByName("wide_dict")
	if !ok || wideMeta.DictIDWidth != 2 || len(wideMeta.Dict) != 310 {
		t.Fatalf("wide_dict meta mismatch: ok=%v width=%d len=%d", ok, wideMeta.DictIDWidth, len(wideMeta.Dict))
	}
	svcMeta, ok := r.ColumnMetaByName("service")
	if !ok || svcMeta.DictIDWidth != 1 || len(svcMeta.Dict) != len(services) {
		t.Fatalf("service meta mismatch: ok=%v width=%d len=%d", ok, svcMeta.DictIDWidth, len(svcMeta.Dict))
	}
	if svcMeta.BoundsUint8Column != "sev_num" || len(svcMeta.DictUint8Bounds) != len(services) {
		t.Fatalf("service companion uint8 bounds missing: col=%q len=%d", svcMeta.BoundsUint8Column, len(svcMeta.DictUint8Bounds))
	}
	for d, sName := range svcMeta.Dict {
		pr, ok := r.PartitionRange("service", sName)
		if !ok || !pr.HasKeyBounds {
			t.Fatalf("missing PartitionRange for %q", sName)
		}
		if pr.DictID != uint32(d) {
			t.Fatalf("PartitionRange DictID=%d want %d", pr.DictID, d)
		}
		ub := svcMeta.DictUint8Bounds[d]
		if !ub.Valid || ub.Min > ub.Max {
			t.Fatalf("invalid uint8 bounds for %q: %+v", sName, ub)
		}
	}

	sess := r.NewSession()
	for i := 0; i < numRows; i++ {
		doc := uint32(i)
		if got, err := sess.Int64("ts", doc); err != nil || got != wantTS[i] {
			t.Fatalf("row %d ts got=%d err=%v want=%d", i, got, err, wantTS[i])
		}
		if got, err := sess.Uint8("sev_num", doc); err != nil || got != wantSev[i] {
			t.Fatalf("row %d sev got=%d err=%v want=%d", i, got, err, wantSev[i])
		}
		if got, err := sess.String("service", doc); err != nil || got != wantSvc[i] {
			t.Fatalf("row %d service got=%q err=%v want=%q", i, got, err, wantSvc[i])
		}
		if got, err := sess.String("wide_dict", doc); err != nil || got != wantWide[i] {
			t.Fatalf("row %d wide_dict got=%q err=%v want=%q", i, got, err, wantWide[i])
		}
		if got, err := sess.String("trace_id", doc); err != nil || got != wantTrace[i] {
			t.Fatalf("row %d trace_id got=%q err=%v want=%q", i, got, err, wantTrace[i])
		}
		if got, err := sess.String("body", doc); err != nil || got != wantBody[i] {
			t.Fatalf("row %d body got=%q err=%v want=%q", i, got, err, wantBody[i])
		}
		if got, err := sess.Bytes("payload", doc); err != nil || !bytes.Equal(got, wantPayload[i]) {
			t.Fatalf("row %d payload got=%x err=%v want=%x", i, got, err, wantPayload[i])
		}
		if got, err := sess.Bytes("hex_bytes", doc); err != nil || !bytes.Equal(got, wantHexBytes[i]) {
			t.Fatalf("row %d hex_bytes got=%x err=%v want=%x", i, got, err, wantHexBytes[i])
		}
		gotMap, err := sess.StringMap("attrs", doc)
		if err != nil {
			t.Fatalf("row %d attrs err=%v", i, err)
		}
		if len(gotMap) != len(wantAttrs[i]) {
			t.Fatalf("row %d attrs len=%d want=%d", i, len(gotMap), len(wantAttrs[i]))
		}
		for k, v := range wantAttrs[i] {
			if gotMap[k] != v {
				t.Fatalf("row %d attrs[%q]=%q want %q", i, k, gotMap[k], v)
			}
		}
	}

	// Verify zero-alloc typed point reads once blocks are cached in session.
	tsIdx, _ := r.ColumnIndex("ts")
	sevIdx, _ := r.ColumnIndex("sev_num")
	svcIdx, _ := r.ColumnIndex("service")
	bodyIdx, _ := r.ColumnIndex("body")
	payIdx, _ := r.ColumnIndex("payload")
	attrIdx, _ := r.ColumnIndex("attrs")
	allocs := testing.AllocsPerRun(50, func() {
		_, _ = sess.Int64At(tsIdx, 42)
		_, _ = sess.Uint8At(sevIdx, 42)
		_, _ = sess.DictIDAt(svcIdx, 42)
		_, _ = sess.StringAt(svcIdx, 42)
		_, _ = sess.StringAt(bodyIdx, 42)
		_, _ = sess.BytesAt(payIdx, 42)
		_, _ = sess.StringMapAt(attrIdx, 42)
	})
	if allocs != 0 {
		t.Fatalf("expected 0 allocs on cached point reads, got %.1f", allocs)
	}
}

func TestColumnSplit_EmptySplitRoundTrip(t *testing.T) {
	w, err := NewColumnSplitWriter(ColumnSplitWriterOptions{
		Schema: []ColumnSplitColumnSpec{
			{Name: "ts", Type: ColumnSplitInt64, BucketDiv: 60e9},
			{Name: "svc", Type: ColumnSplitDictString, BuildRLE: true, BuildPartitionRanges: true},
			{Name: "body", Type: ColumnSplitString},
		},
	})
	if err != nil {
		t.Fatalf("NewColumnSplitWriter: %v", err)
	}
	var buf bytes.Buffer
	if _, err := w.WriteTo(&buf); err != nil {
		t.Fatalf("WriteTo empty: %v", err)
	}
	r, err := OpenColumnSplitReader(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatalf("OpenColumnSplitReader empty: %v", err)
	}
	if r.RowCount() != 0 || r.NumBlocks() != 0 {
		t.Fatalf("expected 0 rows/blocks, got rows=%d blocks=%d", r.RowCount(), r.NumBlocks())
	}
	if _, _, _, ok := r.RLERuns("svc"); ok {
		t.Fatalf("expected no RLE runs on empty split")
	}
}

type failingWriter struct{}

func (failingWriter) Write(p []byte) (int, error) {
	return 0, errors.New("simulated output write error")
}

func TestColumnSplit_RepeatedFinishPreservesDictIDs(t *testing.T) {
	w, err := NewColumnSplitWriter(ColumnSplitWriterOptions{
		Schema: []ColumnSplitColumnSpec{
			{Name: "svc", Type: ColumnSplitDictString, BuildRLE: true, BuildPartitionRanges: true},
		},
		BlockRows: 8,
	})
	if err != nil {
		t.Fatalf("NewColumnSplitWriter: %v", err)
	}
	want := []string{"z", "a", "m", "a", "z"}
	if err := w.AppendDictString(0, want); err != nil {
		t.Fatalf("AppendDictString: %v", err)
	}

	// Simulate an aborted write attempt first.
	if _, err := w.Finish(failingWriter{}); err == nil {
		t.Fatalf("expected error from failingWriter")
	}

	var firstBuf, secondBuf bytes.Buffer
	if _, err := w.Finish(&firstBuf); err != nil {
		t.Fatalf("first Finish: %v", err)
	}
	if _, err := w.Finish(&secondBuf); err != nil {
		t.Fatalf("second Finish: %v", err)
	}
	if !bytes.Equal(firstBuf.Bytes(), secondBuf.Bytes()) {
		t.Fatalf("repeated Finish produced non-identical bytes (%d vs %d)", firstBuf.Len(), secondBuf.Len())
	}

	for attempt, data := range [][]byte{firstBuf.Bytes(), secondBuf.Bytes()} {
		r, err := OpenColumnSplitReader(bytes.NewReader(data), int64(len(data)))
		if err != nil {
			t.Fatalf("attempt %d OpenColumnSplitReader: %v", attempt, err)
		}
		sess := r.NewSession()
		for i, wv := range want {
			got, err := sess.String("svc", uint32(i))
			if err != nil || got != wv {
				t.Fatalf("attempt %d row %d got=%q err=%v want=%q", attempt, i, got, err, wv)
			}
		}
	}
}

func TestColumnSplit_Int64ExtremeValuesAndBucketBaseSafety(t *testing.T) {
	// Test negative timestamps and near-MaxInt64 timestamps with BucketDiv so
	// BaseBucket prevents uint32 overflow and negative truncation.
	const div = int64(60_000_000_000) // 1 minute in ns
	cases := []struct {
		name string
		vals []int64
	}{
		{
			name: "negative_to_positive_epoch",
			vals: []int64{-3*div - 1, -3 * div, -div - 5, -1, 0, div - 1, div, 2*div + 7},
		},
		{
			name: "near_max_int64",
			vals: []int64{
				math.MaxInt64 - 5*div,
				math.MaxInt64 - 5*div + 100,
				math.MaxInt64 - 2*div,
				math.MaxInt64 - div,
				math.MaxInt64,
			},
		},
		{
			name: "near_min_int64",
			vals: []int64{
				math.MinInt64,
				math.MinInt64 + div,
				math.MinInt64 + 3*div,
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w, err := NewColumnSplitWriter(ColumnSplitWriterOptions{
				Schema: []ColumnSplitColumnSpec{
					{Name: "ts", Type: ColumnSplitInt64, BucketDiv: div},
				},
				BlockRows: 4,
			})
			if err != nil {
				t.Fatalf("NewColumnSplitWriter: %v", err)
			}
			if err := w.AppendInt64(0, tc.vals); err != nil {
				t.Fatalf("AppendInt64: %v", err)
			}
			var buf bytes.Buffer
			if _, err := w.WriteTo(&buf); err != nil {
				t.Fatalf("WriteTo: %v", err)
			}
			r, err := OpenColumnSplitReader(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
			if err != nil {
				t.Fatalf("OpenColumnSplitReader: %v", err)
			}
			sess := r.NewSession()
			for i, want := range tc.vals {
				got, err := sess.Int64("ts", uint32(i))
				if err != nil || got != want {
					t.Fatalf("row %d: got=%d err=%v want=%d", i, got, err, want)
				}
			}

			runs, numBuckets, baseBucket, ok := r.RLERuns("ts")
			if !ok {
				t.Fatalf("expected RLE runs for %s", tc.name)
			}
			if numBuckets <= 0 {
				t.Fatalf("expected positive numBuckets, got %d", numBuckets)
			}
			// Reconstruct bucket per doc from runs and verify exact equality with floorDiv64(val, div).
			var doc uint32
			for _, run := range runs {
				for doc < run.EndDoc {
					wantBucket := floorDiv64(tc.vals[doc], div)
					gotBucket := baseBucket + int64(run.Bucket)
					if gotBucket != wantBucket {
						t.Fatalf("doc %d bucket=%d (base=%d + off=%d), want %d", doc, gotBucket, baseBucket, run.Bucket, wantBucket)
					}
					doc++
				}
			}
			if int(doc) != len(tc.vals) {
				t.Fatalf("RLE covered %d docs, want %d", doc, len(tc.vals))
			}
		})
	}
}

func TestColumnSplit_RLEGroupByParityWithTextV3(t *testing.T) {
	const numDocs = 2000
	const minuteNS = int64(60_000_000_000)

	services := []string{"auth", "checkout", "inventory", "payments", "search"}
	severities := []string{"DEBUG", "INFO", "WARN", "ERROR"}
	baseTS := int64(1_750_000_000_000_000_000)

	cw, err := NewColumnSplitWriter(ColumnSplitWriterOptions{
		Schema: []ColumnSplitColumnSpec{
			{Name: "service", Type: ColumnSplitDictString, BuildRLE: true, BuildPartitionRanges: true, PartitionKeyColumn: "ts"},
			{Name: "severity", Type: ColumnSplitDictString, BuildRLE: true},
			{Name: "ts", Type: ColumnSplitInt64, BucketDiv: minuteNS},
		},
		BlockRows: 256,
	})
	if err != nil {
		t.Fatalf("NewColumnSplitWriter: %v", err)
	}
	tw := NewTextV3Writer(TextV3WriterOptions{
		Analyzer:                TextAnalyzerSplitByNonAlpha,
		StorePositions:          true,
		BuildLexiconBlockFilter: true,
	})

	docSvc := make([]string, numDocs)
	docSev := make([]string, numDocs)
	docTS := make([]int64, numDocs)
	docHasErr := make([]bool, numDocs)

	for i := 0; i < numDocs; i++ {
		svc := services[(i/400)%len(services)]
		sev := severities[(i/50)%len(severities)]
		ts := baseTS + int64((i%400)/40)*minuteNS + int64(i%40)*1_000_000
		body := "request completed normally"
		if i%7 == 0 || sev == "ERROR" {
			body = "upstream timeout error while calling payment gateway"
			docHasErr[i] = true
		}
		docSvc[i] = svc
		docSev[i] = sev
		docTS[i] = ts
		if err := cw.AddRow([]any{svc, sev, ts}); err != nil {
			t.Fatalf("AddRow: %v", err)
		}
		if err := tw.AddDocument(uint32(i), body); err != nil {
			t.Fatalf("TextV3 AddDocument: %v", err)
		}
	}

	var colBuf, textBuf bytes.Buffer
	if _, err := cw.WriteTo(&colBuf); err != nil {
		t.Fatalf("ColumnSplit WriteTo: %v", err)
	}
	if _, err := tw.WriteTo(&textBuf); err != nil {
		t.Fatalf("TextV3 WriteTo: %v", err)
	}

	colRA := &colSplitCountingReaderAt{data: colBuf.Bytes()}
	colReader, err := OpenColumnSplitReader(colRA, int64(len(colRA.data)))
	if err != nil {
		t.Fatalf("OpenColumnSplitReader: %v", err)
	}
	textReader, err := OpenTextV3Reader(bytes.NewReader(textBuf.Bytes()), int64(textBuf.Len()))
	if err != nil {
		t.Fatalf("OpenTextV3Reader: %v", err)
	}

	// Reset ReadAt counter: GroupByCountRLE & GroupByCountRLEPair must perform ZERO ColumnSplit ReadAt calls!
	colRA.reset()

	svcRuns, numSvc, _, ok := colReader.RLERuns("service")
	if !ok {
		t.Fatalf("missing service RLE runs")
	}
	sevRuns, numSev, _, ok := colReader.RLERuns("severity")
	if !ok {
		t.Fatalf("missing severity RLE runs")
	}
	tsRuns, numMinutes, baseMinute, ok := colReader.RLERuns("ts")
	if !ok {
		t.Fatalf("missing ts RLE runs")
	}

	expr := TextV3Term("error")
	gotSvcCounts, err := textReader.GroupByCountRLE(expr, TextV3ExecOptions{}, numSvc, svcRuns)
	if err != nil {
		t.Fatalf("GroupByCountRLE(service): %v", err)
	}
	gotPairCounts, err := textReader.GroupByCountRLEPair(expr, TextV3ExecOptions{}, numSvc, numSev, svcRuns, sevRuns)
	if err != nil {
		t.Fatalf("GroupByCountRLEPair(service, severity): %v", err)
	}
	gotMinCounts, err := textReader.GroupByCountRLE(expr, TextV3ExecOptions{}, numMinutes, tsRuns)
	if err != nil {
		t.Fatalf("GroupByCountRLE(ts): %v", err)
	}

	if calls := colRA.calls.Load(); calls != 0 {
		t.Fatalf("expected 0 ColumnSplit ReadAt calls during footer-RLE GroupBy, got %d", calls)
	}

	// Verify exact parity against brute-force reference.
	wantSvc := make([]uint64, numSvc)
	wantPair := make([]uint64, numSvc*numSev)
	wantMin := make([]uint64, numMinutes)
	for i := 0; i < numDocs; i++ {
		if !docHasErr[i] {
			continue
		}
		sID, _ := colReader.DictLookup("service", docSvc[i])
		vID, _ := colReader.DictLookup("severity", docSev[i])
		mID := floorDiv64(docTS[i], minuteNS) - baseMinute
		wantSvc[sID]++
		wantPair[int(sID)*numSev+int(vID)]++
		wantMin[mID]++
	}

	if !slices.Equal(gotSvcCounts, wantSvc) {
		t.Fatalf("service GroupByCountRLE mismatch: got=%v want=%v", gotSvcCounts, wantSvc)
	}
	if !slices.Equal(gotPairCounts, wantPair) {
		t.Fatalf("(service, severity) GroupByCountRLEPair mismatch: got=%v want=%v", gotPairCounts, wantPair)
	}
	if !slices.Equal(gotMinCounts, wantMin) {
		t.Fatalf("ts minute GroupByCountRLE mismatch: got=%v want=%v", gotMinCounts, wantMin)
	}
}

func TestColumnSplit_ZoneMapTighteningAndMonotonicSlices(t *testing.T) {
	const blockRows = 100
	const numRows = 1000

	w, err := NewColumnSplitWriter(ColumnSplitWriterOptions{
		Schema: []ColumnSplitColumnSpec{
			{Name: "ts", Type: ColumnSplitInt64},
			{Name: "sev", Type: ColumnSplitUint8},
			{Name: "svc", Type: ColumnSplitDictString, BuildPartitionRanges: true, PartitionKeyColumn: "ts"},
		},
		BlockRows: blockRows,
	})
	if err != nil {
		t.Fatalf("NewColumnSplitWriter: %v", err)
	}
	for i := 0; i < numRows; i++ {
		ts := int64(i * 10) // strictly increasing: block b covers [b*1000, b*1000+990]
		sev := uint8(i / 100)
		svc := fmt.Sprintf("svc-%02d", i/200)
		if err := w.AddRow([]any{ts, sev, svc}); err != nil {
			t.Fatalf("AddRow: %v", err)
		}
	}
	var buf bytes.Buffer
	if _, err := w.WriteTo(&buf); err != nil {
		t.Fatalf("WriteTo: %v", err)
	}

	ra := &colSplitCountingReaderAt{data: buf.Bytes()}
	r, err := OpenColumnSplitReader(ra, int64(len(ra.data)))
	if err != nil {
		t.Fatalf("OpenColumnSplitReader: %v", err)
	}
	ra.reset()

	lo, hi, ok, err := r.TightenDocRangeInt64("ts", 0, numRows, 2500, 4200, true, true)
	if err != nil || !ok || lo != 200 || hi != 500 {
		t.Fatalf("TightenDocRangeInt64 got=(%d,%d,%v,%v), want (200,500,true,nil)", lo, hi, ok, err)
	}
	// Out-of-range query returns ok=false.
	if _, _, ok, err := r.TightenDocRangeInt64("ts", 0, numRows, 50000, 60000, true, true); err != nil || ok {
		t.Fatalf("expected empty range for out-of-bounds ts, got ok=%v err=%v", ok, err)
	}

	uLo, uHi, uOk, err := r.TightenDocRangeUint8("sev", 0, numRows, 3, 5, true, true)
	if err != nil || !uOk || uLo != 300 || uHi != 600 {
		t.Fatalf("TightenDocRangeUint8 got=(%d,%d,%v,%v), want (300,600,true,nil)", uLo, uHi, uOk, err)
	}

	svcID, found := r.DictLookup("svc", "svc-02")
	if !found {
		t.Fatalf("DictLookup svc-02 failed")
	}
	dLo, dHi, dOk, err := r.TightenDocRangeDict("svc", 0, numRows, svcID)
	if err != nil || !dOk || dLo != 400 || dHi != 600 {
		t.Fatalf("TightenDocRangeDict got=(%d,%d,%v,%v), want (400,600,true,nil)", dLo, dHi, dOk, err)
	}

	slicesOut, err := r.BuildMonotonicSlices("ts", 2500, 4200, true, true)
	if err != nil || len(slicesOut) != 1 || slicesOut[0] != (ColumnSplitDocRange{Lo: 200, Hi: 500}) {
		t.Fatalf("BuildMonotonicSlices got=%+v err=%v", slicesOut, err)
	}

	if calls := ra.calls.Load(); calls != 0 {
		t.Fatalf("expected 0 ReadAt calls for zone-map tightening, got %d", calls)
	}
}

func TestColumnSplit_LazyProjectionByteCountingAndCoalescedPrefetch(t *testing.T) {
	// Build a 16-column OTel-like split exceeding 64 KiB so open reads ONLY the
	// trailing 64 KiB in 1 ReadAt call, and projecting 2 columns reads ONLY those
	// 2 columns' compressed blocks.
	const numRows = 6000
	const blockRows = 1024

	schema := make([]ColumnSplitColumnSpec, 16)
	schema[0] = ColumnSplitColumnSpec{Name: "Timestamp", Type: ColumnSplitInt64, BucketDiv: 60e9}
	schema[1] = ColumnSplitColumnSpec{Name: "ServiceName", Type: ColumnSplitDictString, BuildRLE: true, BuildPartitionRanges: true, PartitionKeyColumn: "Timestamp"}
	schema[2] = ColumnSplitColumnSpec{Name: "SeverityNumber", Type: ColumnSplitUint8}
	schema[3] = ColumnSplitColumnSpec{Name: "SeverityText", Type: ColumnSplitDictString}
	schema[4] = ColumnSplitColumnSpec{Name: "TraceId", Type: ColumnSplitString}
	schema[5] = ColumnSplitColumnSpec{Name: "SpanId", Type: ColumnSplitString}
	schema[6] = ColumnSplitColumnSpec{Name: "Body", Type: ColumnSplitString}
	for i := 7; i < 14; i++ {
		schema[i] = ColumnSplitColumnSpec{Name: fmt.Sprintf("ExtraStr%d", i), Type: ColumnSplitString}
	}
	schema[14] = ColumnSplitColumnSpec{Name: "ResourceAttributes", Type: ColumnSplitStringMap}
	schema[15] = ColumnSplitColumnSpec{Name: "LogAttributes", Type: ColumnSplitStringMap}

	w, err := NewColumnSplitWriter(ColumnSplitWriterOptions{
		Schema:    schema,
		BlockRows: blockRows,
	})
	if err != nil {
		t.Fatalf("NewColumnSplitWriter: %v", err)
	}

	rng := rand.New(rand.NewSource(42))
	baseTS := int64(1_760_000_000_000_000_000)
	for i := 0; i < numRows; i++ {
		row := make([]any, 16)
		row[0] = baseTS + int64(i)*1_000_000
		row[1] = fmt.Sprintf("svc-%d", i/1500)
		row[2] = uint8(9 + (i % 12))
		row[3] = "INFO"
		row[4] = fmt.Sprintf("%032x", rng.Uint64())
		row[5] = fmt.Sprintf("%016x", rng.Uint64())
		row[6] = fmt.Sprintf("log body line %d random=%016x payload=alpha-beta-gamma", i, rng.Uint64())
		for c := 7; c < 14; c++ {
			row[c] = fmt.Sprintf("cold-col-%d-row-%d-rand-%016x", c, i, rng.Uint64())
		}
		row[14] = map[string]string{"host": fmt.Sprintf("h-%d", i%50), "zone": "us-west-2a"}
		row[15] = map[string]string{"path": "/v1/orders", "trace": fmt.Sprintf("t-%d", i)}
		if err := w.AddRow(row); err != nil {
			t.Fatalf("AddRow: %v", err)
		}
	}

	var buf bytes.Buffer
	st, err := w.Finish(&buf)
	if err != nil {
		t.Fatalf("Finish: %v", err)
	}
	if buf.Len() <= columnSplitInitialTailReadBytes {
		t.Fatalf("expected multi-block asset > 64 KiB, got %d bytes", buf.Len())
	}
	if st.FooterBytes+columnSplitTrailerSize > columnSplitInitialTailReadBytes {
		t.Fatalf("expected footer+trailer to fit in 64 KiB, got %d", st.FooterBytes+columnSplitTrailerSize)
	}

	ra := &colSplitCountingReaderAt{data: buf.Bytes()}
	r, err := OpenColumnSplitReader(ra, int64(len(ra.data)))
	if err != nil {
		t.Fatalf("OpenColumnSplitReader: %v", err)
	}
	if calls := ra.calls.Load(); calls != 1 {
		t.Fatalf("expected exactly 1 trailing ReadAt call on open, got %d", calls)
	}
	if readBytes := ra.bytes.Load(); readBytes != columnSplitInitialTailReadBytes {
		t.Fatalf("expected open to read %d tail bytes, got %d", columnSplitInitialTailReadBytes, readBytes)
	}

	// Reset and project ONLY columns 0 (Timestamp) and 1 (ServiceName).
	ra.reset()
	sess := r.NewSession()
	allBlocks := make([]int, r.NumBlocks())
	for b := range allBlocks {
		allBlocks[b] = b
	}
	if err := sess.PrefetchColumnBlocks("Timestamp", allBlocks); err != nil {
		t.Fatalf("PrefetchColumnBlocks(Timestamp): %v", err)
	}
	if err := sess.PrefetchColumnBlocks("ServiceName", allBlocks); err != nil {
		t.Fatalf("PrefetchColumnBlocks(ServiceName): %v", err)
	}

	// Read every row of the 2 projected columns (must hit session cache -> 0 extra reads).
	callsAfterPrefetch := ra.calls.Load()
	bytesAfterPrefetch := ra.bytes.Load()
	for i := 0; i < numRows; i++ {
		if _, err := sess.Int64("Timestamp", uint32(i)); err != nil {
			t.Fatalf("Int64(%d): %v", i, err)
		}
		if _, err := sess.String("ServiceName", uint32(i)); err != nil {
			t.Fatalf("String(%d): %v", i, err)
		}
	}
	if ra.calls.Load() != callsAfterPrefetch {
		t.Fatalf("cached reads triggered extra ReadAt calls: before=%d after=%d", callsAfterPrefetch, ra.calls.Load())
	}

	// Compute exact byte span of columns 0 and 1, and assert no other column's bytes were read.
	c0, _ := r.ColumnMeta(0)
	c1, _ := r.ColumnMeta(1)
	col0Bytes := int64(0)
	for _, b := range c0.Blocks {
		col0Bytes += int64(b.Length)
	}
	col1Bytes := int64(0)
	for _, b := range c1.Blocks {
		col1Bytes += int64(b.Length)
	}
	wantBytes := col0Bytes + col1Bytes
	if bytesAfterPrefetch != wantBytes {
		t.Fatalf("projected 2-of-16 columns read %d bytes, want exact %d (total asset=%d)", bytesAfterPrefetch, wantBytes, len(ra.data))
	}
	if bytesAfterPrefetch*5 >= int64(len(ra.data)) {
		t.Fatalf("expected 2-of-16 projection to read <20%% of asset (%d / %d)", bytesAfterPrefetch, len(ra.data))
	}
	// Verify each ReadAt was coalesced (1 ReadAt per contiguous column!).
	if callsAfterPrefetch != 2 {
		t.Fatalf("expected 2 coalesced ReadAt calls for 2 columns, got %d", callsAfterPrefetch)
	}

	// Also verify PrefetchDocIDs fetches only the targeted blocks across multiple columns.
	sess.Reset()
	ra.reset()
	if err := sess.PrefetchDocIDs([]string{"Body", "LogAttributes"}, []uint32{5, 10, 2050}); err != nil {
		t.Fatalf("PrefetchDocIDs: %v", err)
	}
	if got, err := sess.String("Body", 2050); err != nil || got == "" {
		t.Fatalf("Body(2050) got=%q err=%v", got, err)
	}
	if got, err := sess.StringMap("LogAttributes", 5); err != nil || got["path"] != "/v1/orders" {
		t.Fatalf("LogAttributes(5) got=%v err=%v", got, err)
	}
}

func TestColumnSplit_CorruptAndTruncatedFailClosed(t *testing.T) {
	w, err := NewColumnSplitWriter(ColumnSplitWriterOptions{
		Schema: []ColumnSplitColumnSpec{
			{Name: "id", Type: ColumnSplitInt64},
			{Name: "tag", Type: ColumnSplitDictString, BuildRLE: true},
			{Name: "msg", Type: ColumnSplitString},
		},
		BlockRows: 64,
	})
	if err != nil {
		t.Fatalf("NewColumnSplitWriter: %v", err)
	}
	for i := 0; i < 200; i++ {
		if err := w.AddRow([]any{int64(i * 7), fmt.Sprintf("t%d", i%5), fmt.Sprintf("message payload %d repeated repeated repeated", i)}); err != nil {
			t.Fatalf("AddRow: %v", err)
		}
	}
	var buf bytes.Buffer
	if _, err := w.WriteTo(&buf); err != nil {
		t.Fatalf("WriteTo: %v", err)
	}
	good := buf.Bytes()

	// 1. Nil reader & too small.
	if _, err := OpenColumnSplitReader(nil, int64(len(good))); !errors.Is(err, ErrColumnSplitCorrupt) {
		t.Fatalf("nil ReaderAt err=%v want ErrColumnSplitCorrupt", err)
	}
	if _, err := OpenColumnSplitReader(bytes.NewReader(good[:20]), 20); !errors.Is(err, ErrColumnSplitCorrupt) {
		t.Fatalf("too small err=%v want ErrColumnSplitCorrupt", err)
	}

	// 2. Corrupt header magic (small file fits in 64 KiB tail).
	badHdr := slices.Clone(good)
	badHdr[0] ^= 0xFF
	if _, err := OpenColumnSplitReader(bytes.NewReader(badHdr), int64(len(badHdr))); !errors.Is(err, ErrColumnSplitCorrupt) {
		t.Fatalf("bad header magic err=%v want ErrColumnSplitCorrupt", err)
	}

	// 3. Corrupt trailer magic.
	badMagic := slices.Clone(good)
	badMagic[len(badMagic)-1] ^= 0xFF
	if _, err := OpenColumnSplitReader(bytes.NewReader(badMagic), int64(len(badMagic))); !errors.Is(err, ErrColumnSplitCorrupt) {
		t.Fatalf("bad trailer magic err=%v want ErrColumnSplitCorrupt", err)
	}

	// 4. Corrupt trailer CRC.
	badTCRC := slices.Clone(good)
	badTCRC[len(badTCRC)-6] ^= 0x01
	if _, err := OpenColumnSplitReader(bytes.NewReader(badTCRC), int64(len(badTCRC))); !errors.Is(err, ErrColumnSplitCorrupt) {
		t.Fatalf("bad trailer CRC err=%v want ErrColumnSplitCorrupt", err)
	}

	// 5. Corrupt footer byte (breaks footer CRC).
	footerOff := binary.LittleEndian.Uint64(good[len(good)-columnSplitTrailerSize : len(good)-columnSplitTrailerSize+8])
	badFooter := slices.Clone(good)
	badFooter[footerOff] ^= 0x01
	if _, err := OpenColumnSplitReader(bytes.NewReader(badFooter), int64(len(badFooter))); !errors.Is(err, ErrColumnSplitCorrupt) {
		t.Fatalf("bad footer CRC err=%v want ErrColumnSplitCorrupt", err)
	}

	// 6. Truncated asset.
	trunc := good[:len(good)-10]
	if _, err := OpenColumnSplitReader(bytes.NewReader(trunc), int64(len(trunc))); !errors.Is(err, ErrColumnSplitCorrupt) {
		t.Fatalf("truncated err=%v want ErrColumnSplitCorrupt", err)
	}

	// 7. Corrupt compressed block payload -> open succeeds, reading block fails closed with ErrColumnSplitCorrupt.
	badBlk := slices.Clone(good)
	rGood, err := OpenColumnSplitReader(bytes.NewReader(good), int64(len(good)))
	if err != nil {
		t.Fatalf("open good: %v", err)
	}
	msgMeta, _ := rGood.ColumnMetaByName("msg")
	b0 := msgMeta.Blocks[0]
	for i := uint64(0); i < uint64(b0.Length); i++ {
		badBlk[b0.Offset+i] ^= 0xAA
	}
	rBadBlk, err := OpenColumnSplitReader(bytes.NewReader(badBlk), int64(len(badBlk)))
	if err != nil {
		t.Fatalf("open badBlk: %v", err)
	}
	sess := rBadBlk.NewSession()
	if _, err := sess.String("msg", 0); !errors.Is(err, ErrColumnSplitCorrupt) {
		t.Fatalf("reading corrupted block err=%v want ErrColumnSplitCorrupt", err)
	}
}

func TestColumnSplit_AddRowFailureIsAtomic(t *testing.T) {
	w, err := NewColumnSplitWriter(ColumnSplitWriterOptions{
		Schema: []ColumnSplitColumnSpec{
			{Name: "id", Type: ColumnSplitInt64},
			{Name: "svc", Type: ColumnSplitDictString},
			{Name: "sev", Type: ColumnSplitUint8},
		},
	})
	if err != nil {
		t.Fatalf("NewColumnSplitWriter: %v", err)
	}
	if err := w.AddRow([]any{int64(1), "ok-svc", uint8(9)}); err != nil {
		t.Fatalf("AddRow valid 0: %v", err)
	}
	// Column 2 has wrong type ("bad" instead of uint8); columns 0 & 1 must NOT be mutated!
	if err := w.AddRow([]any{int64(2), "poison-svc", "not-uint8"}); err == nil {
		t.Fatalf("expected AddRow type error")
	}
	if err := w.AddRow([]any{int64(3), "second-svc", uint8(17)}); err != nil {
		t.Fatalf("AddRow valid 1 after failed AddRow: %v", err)
	}
	var buf bytes.Buffer
	st, err := w.Finish(&buf)
	if err != nil {
		t.Fatalf("Finish: %v", err)
	}
	if st.RowCount != 2 {
		t.Fatalf("RowCount=%d want 2", st.RowCount)
	}
	r, err := OpenColumnSplitReader(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatalf("OpenColumnSplitReader: %v", err)
	}
	if _, found := r.DictLookup("svc", "poison-svc"); found {
		t.Fatalf("failed AddRow leaked dictionary entry 'poison-svc'")
	}
	sess := r.NewSession()
	if got, err := sess.Int64("id", 1); err != nil || got != 3 {
		t.Fatalf("row 1 id=%d err=%v want 3", got, err)
	}
	if got, err := sess.String("svc", 1); err != nil || got != "second-svc" {
		t.Fatalf("row 1 svc=%q err=%v want second-svc", got, err)
	}
}

func TestColumnSplit_Int64SparseBucketSpanOmitsRLE(t *testing.T) {
	const minuteNS = int64(60_000_000_000)
	w, err := NewColumnSplitWriter(ColumnSplitWriterOptions{
		Schema: []ColumnSplitColumnSpec{
			{Name: "ts", Type: ColumnSplitInt64, BucketDiv: minuteNS},
		},
	})
	if err != nil {
		t.Fatalf("NewColumnSplitWriter: %v", err)
	}
	// Span of 2,000,000 minute buckets exceeds columnSplitMaxRLEDenseBuckets (1,000,000).
	vals := []int64{0, 2_000_000 * minuteNS}
	if err := w.AppendInt64(0, vals); err != nil {
		t.Fatalf("AppendInt64: %v", err)
	}
	var buf bytes.Buffer
	if _, err := w.WriteTo(&buf); err != nil {
		t.Fatalf("WriteTo: %v", err)
	}
	r, err := OpenColumnSplitReader(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatalf("OpenColumnSplitReader: %v", err)
	}
	if _, _, _, ok := r.RLERuns("ts"); ok {
		t.Fatalf("expected RLE table to be omitted when bucket span exceeds dense cap")
	}
	sess := r.NewSession()
	for i, want := range vals {
		if got, err := sess.Int64("ts", uint32(i)); err != nil || got != want {
			t.Fatalf("row %d ts=%d err=%v want %d", i, got, err, want)
		}
	}
}

func TestColumnSplit_RawBlockCRC32CDetectsCorruption(t *testing.T) {
	w, err := NewColumnSplitWriter(ColumnSplitWriterOptions{
		Schema: []ColumnSplitColumnSpec{
			{Name: "sev", Type: ColumnSplitUint8},
		},
		BlockRows: 16,
	})
	if err != nil {
		t.Fatalf("NewColumnSplitWriter: %v", err)
	}
	// Tiny 8-byte block stays AutoBlockCodecRaw (< DefaultAutoCodecMinCompressBytes).
	if err := w.AppendUint8(0, []uint8{1, 2, 3, 4, 5, 6, 7, 8}); err != nil {
		t.Fatalf("AppendUint8: %v", err)
	}
	var buf bytes.Buffer
	if _, err := w.WriteTo(&buf); err != nil {
		t.Fatalf("WriteTo: %v", err)
	}
	raw := slices.Clone(buf.Bytes())
	rGood, err := OpenColumnSplitReader(bytes.NewReader(raw), int64(len(raw)))
	if err != nil {
		t.Fatalf("OpenColumnSplitReader: %v", err)
	}
	meta, _ := rGood.ColumnMeta(0)
	if meta.Blocks[0].Codec != AutoBlockCodecRaw {
		t.Fatalf("expected Raw codec for 8-byte uint8 block, got %s", meta.Blocks[0].Codec)
	}
	// Flip 1 byte in the raw uint8 block payload and verify CRC32C fails closed.
	raw[meta.Blocks[0].Offset+3] ^= 0x01
	rCorrupt, err := OpenColumnSplitReader(bytes.NewReader(raw), int64(len(raw)))
	if err != nil {
		t.Fatalf("OpenColumnSplitReader corrupt block: %v", err)
	}
	sess := rCorrupt.NewSession()
	if _, err := sess.Uint8("sev", 0); !errors.Is(err, ErrColumnSplitCorrupt) {
		t.Fatalf("expected ErrColumnSplitCorrupt on flipped Raw block byte, got %v", err)
	}
	// Also verify coalesced prefetch checks per-block CRC32C.
	if err := sess.PrefetchColumnBlocks("sev", []int{0}); !errors.Is(err, ErrColumnSplitCorrupt) {
		t.Fatalf("expected ErrColumnSplitCorrupt on PrefetchColumnBlocks for flipped Raw block, got %v", err)
	}
}

func makeSyntheticColumnSplitAsset(t *testing.T, rawFooter []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	var hdr [columnSplitHeaderSize]byte
	copy(hdr[0:4], columnSplitMagic[:])
	binary.LittleEndian.PutUint32(hdr[4:8], columnSplitFormatVersion)
	buf.Write(hdr[:])
	// Dummy 16-byte data block area.
	buf.Write(make([]byte, 16))
	footerOff := uint64(buf.Len())

	footerEnv := make([]byte, 0, 5+len(rawFooter))
	footerEnv = append(footerEnv, byte(AutoBlockCodecRaw))
	footerEnv = binary.LittleEndian.AppendUint32(footerEnv, uint32(len(rawFooter)))
	footerEnv = append(footerEnv, rawFooter...)
	footerCRC := crc.ChecksumCastagnoli(footerEnv)
	buf.Write(footerEnv)

	var trailer [columnSplitTrailerSize]byte
	binary.LittleEndian.PutUint64(trailer[0:8], footerOff)
	binary.LittleEndian.PutUint32(trailer[8:12], uint32(len(footerEnv)))
	binary.LittleEndian.PutUint32(trailer[12:16], footerCRC)
	copy(trailer[20:24], columnSplitMagic[:])
	var crcIn [20]byte
	copy(crcIn[0:16], trailer[0:16])
	copy(crcIn[16:20], trailer[20:24])
	binary.LittleEndian.PutUint32(trailer[16:20], crc.ChecksumCastagnoli(crcIn[:]))
	buf.Write(trailer[:])
	return buf.Bytes()
}

type fakeLargeTailReaderAt struct {
	size    int64
	trailer [columnSplitTrailerSize]byte
}

func (f *fakeLargeTailReaderAt) ReadAt(p []byte, off int64) (int, error) {
	clear(p)
	tOff := f.size - columnSplitTrailerSize
	for i := range p {
		pos := off + int64(i)
		if pos >= tOff && pos < f.size {
			p[i] = f.trailer[pos-tOff]
		}
	}
	return len(p), nil
}

func TestColumnSplit_FooterCapsBlockCountAndRLERunCoverageFailClosed(t *testing.T) {
	// 1. Oversized footerLen (> columnSplitMaxEncodedFooterBytes) in trailer fails closed before allocating.
	const fakeSize = int64(columnSplitMaxEncodedFooterBytes) + 1024
	oversizedFooterLen := uint32(columnSplitMaxEncodedFooterBytes + 64)
	footerOff := uint64(fakeSize) - columnSplitTrailerSize - uint64(oversizedFooterLen)
	var tr [columnSplitTrailerSize]byte
	binary.LittleEndian.PutUint64(tr[0:8], footerOff)
	binary.LittleEndian.PutUint32(tr[8:12], oversizedFooterLen)
	binary.LittleEndian.PutUint32(tr[12:16], 0)
	copy(tr[20:24], columnSplitMagic[:])
	var crcIn [20]byte
	copy(crcIn[0:16], tr[0:16])
	copy(crcIn[16:20], tr[20:24])
	binary.LittleEndian.PutUint32(tr[16:20], crc.ChecksumCastagnoli(crcIn[:]))
	if _, err := OpenColumnSplitReader(&fakeLargeTailReaderAt{size: fakeSize, trailer: tr}, fakeSize); !errors.Is(err, ErrColumnSplitCorrupt) {
		t.Fatalf("oversized footerLen err=%v want ErrColumnSplitCorrupt", err)
	}

	// 2. Huge rowCount causing wantBlocks * minBlockMetaBytes > remaining footer fails closed before allocating.
	var hugeBlocksFooter []byte
	hugeBlocksFooter = binary.LittleEndian.AppendUint32(hugeBlocksFooter, columnSplitFormatVersion)
	hugeBlocksFooter = binary.LittleEndian.AppendUint32(hugeBlocksFooter, 0)
	hugeBlocksFooter = binary.LittleEndian.AppendUint32(hugeBlocksFooter, 1_000_000_000) // rowCount
	hugeBlocksFooter = binary.LittleEndian.AppendUint32(hugeBlocksFooter, 1)             // blockRows -> 1B blocks
	hugeBlocksFooter = binary.LittleEndian.AppendUint32(hugeBlocksFooter, 1)             // numCols
	hugeBlocksFooter = binary.AppendUvarint(hugeBlocksFooter, 1)
	hugeBlocksFooter = append(hugeBlocksFooter, 'a')
	hugeBlocksFooter = append(hugeBlocksFooter, byte(ColumnSplitUint8), 0)
	hugeBlocksFooter = binary.AppendUvarint(hugeBlocksFooter, 1_000_000_000)
	hugeAsset := makeSyntheticColumnSplitAsset(t, hugeBlocksFooter)
	if _, err := OpenColumnSplitReader(bytes.NewReader(hugeAsset), int64(len(hugeAsset))); !errors.Is(err, ErrColumnSplitCorrupt) {
		t.Fatalf("huge block count err=%v want ErrColumnSplitCorrupt", err)
	}

	// 3. RLE runs stopping short of rowCount fail closed with ErrColumnSplitCorrupt.
	badRLE := encodeColumnSplitFooterRaw(10, 16, []ColumnSplitColumnMeta{{
		Name:   "sev",
		Type:   ColumnSplitUint8,
		Blocks: []ColumnSplitBlockMeta{{Offset: 16, Length: 10, RawLen: 10, Codec: AutoBlockCodecRaw}},
		HasRLE: true, NumBuckets: 4,
		RLERuns: []TextV3DocRun{{Bucket: 1, EndDoc: 9}}, // stops at 9 < rowCount(10)!
	}})
	shortRLEAsset := makeSyntheticColumnSplitAsset(t, badRLE)
	if _, err := OpenColumnSplitReader(bytes.NewReader(shortRLEAsset), int64(len(shortRLEAsset))); !errors.Is(err, ErrColumnSplitCorrupt) {
		t.Fatalf("truncated RLE coverage err=%v want ErrColumnSplitCorrupt", err)
	}
}

func TestColumnSplit_ConcurrentReadsRace(t *testing.T) {
	const numRows = 1500
	w, err := NewColumnSplitWriter(ColumnSplitWriterOptions{
		Schema: []ColumnSplitColumnSpec{
			{Name: "ts", Type: ColumnSplitInt64, BucketDiv: 60e9},
			{Name: "sev", Type: ColumnSplitUint8},
			{Name: "svc", Type: ColumnSplitDictString, BuildRLE: true, BuildPartitionRanges: true, PartitionKeyColumn: "ts"},
			{Name: "body", Type: ColumnSplitString},
			{Name: "attrs", Type: ColumnSplitStringMap},
		},
		BlockRows: 128,
	})
	if err != nil {
		t.Fatalf("NewColumnSplitWriter: %v", err)
	}
	for i := 0; i < numRows; i++ {
		if err := w.AddRow([]any{
			int64(1_700_000_000_000_000_000 + i*1_000_000),
			uint8(i % 20),
			fmt.Sprintf("svc-%d", i/300),
			fmt.Sprintf("concurrent log body %d", i),
			map[string]string{"k": fmt.Sprintf("v-%d", i)},
		}); err != nil {
			t.Fatalf("AddRow: %v", err)
		}
	}
	var buf bytes.Buffer
	if _, err := w.WriteTo(&buf); err != nil {
		t.Fatalf("WriteTo: %v", err)
	}
	r, err := OpenColumnSplitReader(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatalf("OpenColumnSplitReader: %v", err)
	}

	var wg sync.WaitGroup
	errs := make(chan error, 16)
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			sess := r.NewSession()
			for iter := 0; iter < 5; iter++ {
				if err := sess.PrefetchDocIDs([]string{"ts", "svc", "body", "attrs"}, []uint32{0, uint32((worker*97 + iter*13) % numRows), numRows - 1}); err != nil {
					errs <- err
					return
				}
				doc := uint32((worker*97 + iter*13) % numRows)
				gotTS, err := sess.Int64("ts", doc)
				if err != nil || gotTS != int64(1_700_000_000_000_000_000+int(doc)*1_000_000) {
					errs <- fmt.Errorf("worker %d doc %d ts mismatch: got=%d err=%v", worker, doc, gotTS, err)
					return
				}
				gotBody, err := sess.String("body", doc)
				if err != nil || gotBody != fmt.Sprintf("concurrent log body %d", doc) {
					errs <- fmt.Errorf("worker %d doc %d body mismatch: got=%q err=%v", worker, doc, gotBody, err)
					return
				}
				gotAttrs, err := sess.StringMap("attrs", doc)
				if err != nil || gotAttrs["k"] != fmt.Sprintf("v-%d", doc) {
					errs <- fmt.Errorf("worker %d doc %d attrs mismatch: got=%v err=%v", worker, doc, gotAttrs, err)
					return
				}
				if _, _, _, ok := sess.RLERuns("svc"); !ok {
					errs <- errors.New("missing RLE runs")
					return
				}
				sess.Reset()
			}
		}(g)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent read failure: %v", err)
	}
}

func BenchmarkColumnSplitAutoCodec(b *testing.B) {
	const numRows = 20000
	rng := rand.New(rand.NewSource(7))
	baseTS := int64(1_760_000_000_000_000_000)
	services := []string{"api-gateway", "auth-service", "checkout", "inventory", "payments", "search"}
	severities := []string{"DEBUG", "INFO", "WARN", "ERROR"}

	tsVals := make([]int64, numRows)
	sevNums := make([]uint8, numRows)
	svcVals := make([]string, numRows)
	sevTexts := make([]string, numRows)
	traceIDs := make([]string, numRows)
	spanIDs := make([]string, numRows)
	bodies := make([]string, numRows)
	attrs := make([]map[string]string, numRows)

	for i := 0; i < numRows; i++ {
		tsVals[i] = baseTS + int64(i)*500_000
		svcVals[i] = services[(i*len(services))/numRows]
		sevIdx := i % len(severities)
		sevNums[i] = uint8(5 + sevIdx*4)
		sevTexts[i] = severities[sevIdx]
		traceIDs[i] = fmt.Sprintf("%032x", rng.Uint64())
		spanIDs[i] = fmt.Sprintf("%016x", rng.Uint64())
		bodies[i] = fmt.Sprintf("GET /api/v1/orders/%d status=%d latency_ms=%d upstream=%s", i, 200+(i%5)*100, i%250, svcVals[i])
		attrs[i] = map[string]string{
			"env":     "prod",
			"cluster": "us-east-1a",
			"pod":     fmt.Sprintf("pod-%d", i%32),
		}
	}

	profiles := []AutoCodecProfile{AutoCodecSpeed, AutoCodecBalanced, AutoCodecDensity}
	for _, prof := range profiles {
		b.Run(prof.String(), func(b *testing.B) {
			schema := []ColumnSplitColumnSpec{
				{Name: "Timestamp", Type: ColumnSplitInt64, BucketDiv: 60e9},
				{Name: "SeverityNumber", Type: ColumnSplitUint8},
				{Name: "ServiceName", Type: ColumnSplitDictString, BuildRLE: true, BuildPartitionRanges: true, PartitionKeyColumn: "Timestamp"},
				{Name: "SeverityText", Type: ColumnSplitDictString, BuildRLE: true, BoundsUint8Column: "SeverityNumber"},
				{Name: "TraceId", Type: ColumnSplitString},
				{Name: "SpanId", Type: ColumnSplitString},
				{Name: "Body", Type: ColumnSplitString},
				{Name: "LogAttributes", Type: ColumnSplitStringMap},
			}
			var lastStats ColumnSplitWriteStats
			var buf bytes.Buffer
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				w, err := NewColumnSplitWriter(ColumnSplitWriterOptions{
					Schema:       schema,
					BlockRows:    4096,
					CodecProfile: prof,
				})
				if err != nil {
					b.Fatal(err)
				}
				_ = w.AppendInt64(0, tsVals)
				_ = w.AppendUint8(1, sevNums)
				_ = w.AppendDictString(2, svcVals)
				_ = w.AppendDictString(3, sevTexts)
				_ = w.AppendString(4, traceIDs)
				_ = w.AppendString(5, spanIDs)
				_ = w.AppendString(6, bodies)
				_ = w.AppendStringMap(7, attrs)
				buf.Reset()
				st, err := w.Finish(&buf)
				if err != nil {
					b.Fatal(err)
				}
				lastStats = st
			}
			b.StopTimer()
			elapsed := b.Elapsed().Seconds()
			if elapsed > 0 {
				b.ReportMetric(float64(numRows*b.N)/elapsed, "rows/s")
			}
			b.ReportMetric(float64(lastStats.TotalBytes), "bytes/split")
			b.ReportMetric(float64(lastStats.RawBlockBytes)/float64(max(lastStats.TotalBytes, 1)), "x_ratio")
			b.ReportMetric(float64(lastStats.CodecCounts[AutoBlockCodecRaw]), "blocks_raw")
			b.ReportMetric(float64(lastStats.CodecCounts[AutoBlockCodecMinLZ]), "blocks_minlz")
			b.ReportMetric(float64(lastStats.CodecCounts[AutoBlockCodecZSTD]), "blocks_zstd")
		})
	}
}

func pqopt3FlattenStringMapsWithDuplicates(rows []map[string]string) (keys, vals []string, rowEnds []uint32) {
	rowEnds = make([]uint32, 0, len(rows))
	for i, m := range rows {
		rowKeys := make([]string, 0, len(m))
		for k := range m {
			rowKeys = append(rowKeys, k)
		}
		slices.Sort(rowKeys)
		// Reverse order so the sort path is actively exercised on every multi-key row.
		slices.Reverse(rowKeys)
		for j, k := range rowKeys {
			if (i+j)%3 == 0 {
				// Inject stale earlier values for duplicate keys to verify last-write-wins.
				keys = append(keys, k)
				vals = append(vals, "stale-early-1")
				keys = append(keys, k)
				vals = append(vals, "stale-early-2")
			}
			keys = append(keys, k)
			vals = append(vals, m[k])
		}
		rowEnds = append(rowEnds, uint32(len(keys)))
	}
	return keys, vals, rowEnds
}

func TestColumnSplit_AppendStringMapPairsWireParity(t *testing.T) {
	const numRows = 40
	rows := make([]map[string]string, numRows)
	for i := 0; i < numRows; i++ {
		switch {
		case i%7 == 0:
			rows[i] = nil
		case i%7 == 1:
			rows[i] = map[string]string{}
		case i%7 == 2:
			rows[i] = map[string]string{"only": fmt.Sprintf("single-%d", i)}
		case i%7 == 3:
			// >16 entries to exercise slices.SortFunc branch + duplicate-key dedup.
			m := make(map[string]string, 24)
			for k := 0; k < 24; k++ {
				m[fmt.Sprintf("k%02d", k)] = fmt.Sprintf("v-%d-%02d", i, k)
			}
			rows[i] = m
		default:
			rows[i] = map[string]string{
				"zeta":   fmt.Sprintf("z-%d", i),
				"alpha":  "a-val",
				"middle": fmt.Sprintf("m-%d", i%5),
				"env":    "prod",
			}
		}
	}

	schema := []ColumnSplitColumnSpec{
		{Name: "id", Type: ColumnSplitInt64},
		{Name: "attrs", Type: ColumnSplitStringMap},
	}
	ids := make([]int64, numRows)
	for i := range ids {
		ids[i] = int64(i)
	}

	wMap, err := NewColumnSplitWriter(ColumnSplitWriterOptions{
		Schema:    schema,
		BlockRows: 8,
	})
	if err != nil {
		t.Fatalf("NewColumnSplitWriter(map): %v", err)
	}
	if err := wMap.AppendInt64(0, ids); err != nil {
		t.Fatalf("AppendInt64(map): %v", err)
	}
	if err := wMap.AppendStringMap(1, rows); err != nil {
		t.Fatalf("AppendStringMap: %v", err)
	}
	var mapBuf bytes.Buffer
	if _, err := wMap.Finish(&mapBuf); err != nil {
		t.Fatalf("Finish(map): %v", err)
	}

	// Build with AppendStringMapPairs across multiple batches (including a no-op empty batch)
	// and injected duplicate keys that must resolve with last-write-wins semantics.
	wPairs, err := NewColumnSplitWriter(ColumnSplitWriterOptions{
		Schema:    schema,
		BlockRows: 8,
	})
	if err != nil {
		t.Fatalf("NewColumnSplitWriter(pairs): %v", err)
	}
	if err := wPairs.AppendInt64(0, ids); err != nil {
		t.Fatalf("AppendInt64(pairs): %v", err)
	}
	if err := wPairs.AppendStringMapPairs(1, nil, nil, nil); err != nil {
		t.Fatalf("AppendStringMapPairs(empty no-op): %v", err)
	}
	splits := [][2]int{{0, 11}, {11, 11}, {11, 27}, {27, numRows}}
	for _, sp := range splits {
		k, v, ends := pqopt3FlattenStringMapsWithDuplicates(rows[sp[0]:sp[1]])
		if err := wPairs.AppendStringMapPairs(1, k, v, ends); err != nil {
			t.Fatalf("AppendStringMapPairs(%d:%d): %v", sp[0], sp[1], err)
		}
	}

	var pairsBuf1, pairsBuf2 bytes.Buffer
	if _, err := wPairs.Finish(&pairsBuf1); err != nil {
		t.Fatalf("Finish(pairs #1): %v", err)
	}
	if _, err := wPairs.Finish(&pairsBuf2); err != nil {
		t.Fatalf("Finish(pairs #2): %v", err)
	}

	if !bytes.Equal(mapBuf.Bytes(), pairsBuf1.Bytes()) {
		t.Fatalf("T3CS wire bytes differ between AppendStringMap (%d B) and AppendStringMapPairs (%d B)", mapBuf.Len(), pairsBuf1.Len())
	}
	if !bytes.Equal(pairsBuf1.Bytes(), pairsBuf2.Bytes()) {
		t.Fatalf("repeated Finish produced different T3CS wire bytes")
	}

	// Verify decoded values match every row exactly.
	r, err := OpenColumnSplitReader(bytes.NewReader(pairsBuf1.Bytes()), int64(pairsBuf1.Len()))
	if err != nil {
		t.Fatalf("OpenColumnSplitReader: %v", err)
	}
	sess := r.NewSession()
	for i := 0; i < numRows; i++ {
		got, err := sess.StringMap("attrs", uint32(i))
		if err != nil {
			t.Fatalf("row %d StringMap: %v", i, err)
		}
		if len(got) != len(rows[i]) {
			t.Fatalf("row %d len=%d want %d", i, len(got), len(rows[i]))
		}
		for k, wantV := range rows[i] {
			if got[k] != wantV {
				t.Fatalf("row %d key %q=%q want %q", i, k, got[k], wantV)
			}
		}
	}
}

func TestColumnSplit_AppendStringMapPairsValidationAtomic(t *testing.T) {
	var nilWriter *ColumnSplitWriter
	if err := nilWriter.AppendStringMapPairs(0, nil, nil, nil); err == nil {
		t.Fatal("expected error on nil writer")
	}

	w, err := NewColumnSplitWriter(ColumnSplitWriterOptions{
		Schema: []ColumnSplitColumnSpec{
			{Name: "id", Type: ColumnSplitInt64},
			{Name: "attrs", Type: ColumnSplitStringMap},
		},
		BlockRows: 8,
	})
	if err != nil {
		t.Fatalf("NewColumnSplitWriter: %v", err)
	}

	// Seed one valid row before testing invalid batches.
	if err := w.AppendInt64(0, []int64{10}); err != nil {
		t.Fatalf("AppendInt64: %v", err)
	}
	if err := w.AppendStringMapPairs(1, []string{"k1"}, []string{"v1"}, []uint32{1}); err != nil {
		t.Fatalf("AppendStringMapPairs(seed): %v", err)
	}

	invalidCases := []struct {
		name    string
		colIdx  int
		keys    []string
		vals    []string
		rowEnds []uint32
	}{
		{name: "neg_col", colIdx: -1, keys: nil, vals: nil, rowEnds: nil},
		{name: "oob_col", colIdx: 2, keys: nil, vals: nil, rowEnds: nil},
		{name: "wrong_type", colIdx: 0, keys: nil, vals: nil, rowEnds: nil},
		{name: "len_mismatch", colIdx: 1, keys: []string{"a", "b"}, vals: []string{"1"}, rowEnds: []uint32{2}},
		{name: "empty_rowEnds_with_pairs", colIdx: 1, keys: []string{"a"}, vals: []string{"1"}, rowEnds: nil},
		{name: "non_monotonic_rowEnds", colIdx: 1, keys: []string{"a", "b"}, vals: []string{"1", "2"}, rowEnds: []uint32{2, 1, 2}},
		{name: "final_end_too_small", colIdx: 1, keys: []string{"a", "b"}, vals: []string{"1", "2"}, rowEnds: []uint32{1}},
		{name: "final_end_too_large", colIdx: 1, keys: []string{"a", "b"}, vals: []string{"1", "2"}, rowEnds: []uint32{3}},
	}
	for _, tc := range invalidCases {
		if err := w.AppendStringMapPairs(tc.colIdx, tc.keys, tc.vals, tc.rowEnds); err == nil {
			t.Fatalf("case %s: expected error, got nil", tc.name)
		}
	}

	// Append a second valid row after all failed calls and verify writer state was never mutated.
	if err := w.AppendInt64(0, []int64{20}); err != nil {
		t.Fatalf("AppendInt64(#2): %v", err)
	}
	if err := w.AppendStringMapPairs(1, []string{"k2"}, []string{"v2"}, []uint32{1}); err != nil {
		t.Fatalf("AppendStringMapPairs(#2): %v", err)
	}

	var buf bytes.Buffer
	st, err := w.Finish(&buf)
	if err != nil {
		t.Fatalf("Finish: %v", err)
	}
	if st.RowCount != 2 {
		t.Fatalf("RowCount=%d want 2", st.RowCount)
	}
	r, err := OpenColumnSplitReader(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatalf("OpenColumnSplitReader: %v", err)
	}
	sess := r.NewSession()
	m0, err := sess.StringMap("attrs", 0)
	if err != nil || len(m0) != 1 || m0["k1"] != "v1" {
		t.Fatalf("row 0=%v err=%v", m0, err)
	}
	m1, err := sess.StringMap("attrs", 1)
	if err != nil || len(m1) != 1 || m1["k2"] != "v2" {
		t.Fatalf("row 1=%v err=%v", m1, err)
	}
}

func BenchmarkColumnSplit_StringMapPairs(b *testing.B) {
	const numRows = 20000
	const keysPerRow = 5

	keyNames := [keysPerRow]string{"env", "cluster", "pod", "region", "version"}
	valPool := make([]string, 64)
	for i := range valPool {
		valPool[i] = fmt.Sprintf("val-%02d", i)
	}

	flatKeys := make([]string, 0, numRows*keysPerRow)
	flatVals := make([]string, 0, numRows*keysPerRow)
	flatEnds := make([]uint32, 0, numRows)
	for i := 0; i < numRows; i++ {
		for k := 0; k < keysPerRow; k++ {
			flatKeys = append(flatKeys, keyNames[k])
			flatVals = append(flatVals, valPool[(i+k*7)%len(valPool)])
		}
		flatEnds = append(flatEnds, uint32(len(flatKeys)))
	}

	schema := []ColumnSplitColumnSpec{
		{Name: "LogAttributes", Type: ColumnSplitStringMap},
	}

	b.Run("AppendStringMap", func(b *testing.B) {
		var buf bytes.Buffer
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			maps := make([]map[string]string, numRows)
			for r := 0; r < numRows; r++ {
				m := make(map[string]string, keysPerRow)
				base := r * keysPerRow
				for k := 0; k < keysPerRow; k++ {
					m[flatKeys[base+k]] = flatVals[base+k]
				}
				maps[r] = m
			}
			w, err := NewColumnSplitWriter(ColumnSplitWriterOptions{
				Schema:       schema,
				BlockRows:    4096,
				CodecProfile: AutoCodecSpeed,
			})
			if err != nil {
				b.Fatal(err)
			}
			if err := w.AppendStringMap(0, maps); err != nil {
				b.Fatal(err)
			}
			buf.Reset()
			if _, err := w.Finish(&buf); err != nil {
				b.Fatal(err)
			}
		}
		b.StopTimer()
		if elapsed := b.Elapsed().Seconds(); elapsed > 0 {
			b.ReportMetric(float64(numRows*b.N)/elapsed, "rows/s")
		}
	})

	b.Run("AppendStringMapPairs", func(b *testing.B) {
		var buf bytes.Buffer
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			w, err := NewColumnSplitWriter(ColumnSplitWriterOptions{
				Schema:       schema,
				BlockRows:    4096,
				CodecProfile: AutoCodecSpeed,
			})
			if err != nil {
				b.Fatal(err)
			}
			if err := w.AppendStringMapPairs(0, flatKeys, flatVals, flatEnds); err != nil {
				b.Fatal(err)
			}
			buf.Reset()
			if _, err := w.Finish(&buf); err != nil {
				b.Fatal(err)
			}
		}
		b.StopTimer()
		if elapsed := b.Elapsed().Seconds(); elapsed > 0 {
			b.ReportMetric(float64(numRows*b.N)/elapsed, "rows/s")
		}
	})
}
