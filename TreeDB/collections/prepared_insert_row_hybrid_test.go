package collections

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/typedcolumn"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestRowGroupValueLogHelper(t *testing.T) {
	// Nil safety.
	ConfigureRowGroupValueLog(nil, 0)

	// Default target + zero compression -> Block + LZ4.
	var vlog backenddb.ValueLogOptions
	ConfigureRowGroupValueLog(&vlog, 0)
	if !vlog.ForcePointers {
		t.Fatalf("ForcePointers=%v, want true", vlog.ForcePointers)
	}
	if vlog.PointerThreshold != 1 {
		t.Fatalf("PointerThreshold=%d, want 1", vlog.PointerThreshold)
	}
	if vlog.BlockTargetCompressedBytes != 32<<10 {
		t.Fatalf("BlockTargetCompressedBytes=%d, want %d", vlog.BlockTargetCompressedBytes, 32<<10)
	}
	if vlog.Compression != backenddb.ValueLogCompressionBlock || vlog.BlockCodec != backenddb.ValueLogBlockLZ4 {
		t.Fatalf("compression=(%v,%v), want (Block,LZ4)", vlog.Compression, vlog.BlockCodec)
	}

	// Custom target + Auto compression -> AutoPolicy=ValueLogAutoSize.
	autoVlog := backenddb.ValueLogOptions{
		Compression: backenddb.ValueLogCompressionAuto,
	}
	ConfigureRowGroupValueLog(&autoVlog, 64<<10)
	if autoVlog.BlockTargetCompressedBytes != 64<<10 {
		t.Fatalf("BlockTargetCompressedBytes=%d, want %d", autoVlog.BlockTargetCompressedBytes, 64<<10)
	}
	if autoVlog.Compression != backenddb.ValueLogCompressionAuto || autoVlog.AutoPolicy != backenddb.ValueLogAutoSize {
		t.Fatalf("auto=(%v,%v), want (Auto,AutoSize)", autoVlog.Compression, autoVlog.AutoPolicy)
	}

	// Smoke test: open DB with ConfigureRowGroupValueLog, insert, reopen, verify durability.
	dir := t.TempDir()
	opts := backenddb.Options{Dir: dir}
	ConfigureRowGroupValueLog(&opts.ValueLog, 0)
	d, err := backenddb.Open(opts)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	currentDB := d
	t.Cleanup(func() {
		if currentDB != nil {
			_ = currentDB.Close()
		}
	})
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "rowgroup_smoke",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
	}); err != nil {
		_ = d.Close()
		t.Fatalf("create collection: %v", err)
	}
	col, err := mgr.OpenCollection("rowgroup_smoke")
	if err != nil {
		_ = d.Close()
		t.Fatalf("open collection: %v", err)
	}
	ids := make([][]byte, 64)
	docs := make([][]byte, 64)
	for i := range ids {
		ids[i] = []byte(fmt.Sprintf("k-%04d", i))
		docs[i] = []byte(fmt.Sprintf(`{"id":%d,"payload":"%s"}`, i, strings.Repeat("abc123", 16)))
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		_ = d.Close()
		t.Fatalf("InsertBatch: %v", err)
	}
	if err := d.Checkpoint(); err != nil {
		_ = d.Close()
		t.Fatalf("Checkpoint: %v", err)
	}
	currentDB = nil
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := backenddb.Open(opts)
	if err != nil {
		t.Fatalf("reopen db: %v", err)
	}
	currentDB = reopened
	reopenedCol, err := NewCollectionManager(reopened).OpenCollection("rowgroup_smoke")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	for i := range ids {
		got, err := reopenedCol.Get(ids[i])
		if err != nil {
			t.Fatalf("Get(%q): %v", ids[i], err)
		}
		if !bytes.Equal(got, docs[i]) {
			t.Fatalf("Get(%q)=%q, want %q", ids[i], got, docs[i])
		}
	}
}

func TestHybridSidecarConfigHelper(t *testing.T) {
	cols := []ColumnStoreColumn{
		{Name: "row_id", Path: "row_id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "kind", Path: "kind", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
	}
	sortKey := []ColumnSortKey{{Column: "row_id", Direction: ColumnSortAscending}}
	aggs := []ColumnAggregateMetadata{
		{
			Name: "count_commit",
			Kind: ColumnAggregateCount,
			Predicates: []ColumnPhysicalQueryPredicate{
				{Column: "kind", Kind: ColumnPhysicalQueryPredicateEqual, Value: "commit"},
			},
		},
	}
	cfg := NewProjectedColumnSidecarConfig(cols, sortKey, aggs)
	if !cfg.Enabled {
		t.Fatalf("Enabled=false, want true")
	}
	if cfg.RetainedPayload != ColumnRetainedPayloadFull {
		t.Fatalf("RetainedPayload=%q, want %q", cfg.RetainedPayload, ColumnRetainedPayloadFull)
	}
	if cfg.RetainedPayloadEncoding != ColumnRetainedPayloadEncodingJSON {
		t.Fatalf("RetainedPayloadEncoding=%q, want %q", cfg.RetainedPayloadEncoding, ColumnRetainedPayloadEncodingJSON)
	}
	if cfg.Reconstruction != ColumnReconstructionRetainedPayloadAndColumns {
		t.Fatalf("Reconstruction=%q, want %q", cfg.Reconstruction, ColumnReconstructionRetainedPayloadAndColumns)
	}
	if cfg.AssetManager == nil || cfg.AssetManager.Kind != ColumnAssetManagerValueLogShaped {
		t.Fatalf("AssetManager=%+v, want Kind=%q", cfg.AssetManager, ColumnAssetManagerValueLogShaped)
	}
	if cfg.Locator == nil || cfg.Locator.Strategy != ColumnLocatorStrategyRoot {
		t.Fatalf("Locator=%+v, want Strategy=%q", cfg.Locator, ColumnLocatorStrategyRoot)
	}

	// Mutating caller slices must not mutate cfg.
	cols[0].Name = "mutated"
	sortKey[0].Column = "mutated"
	aggs[0].Name = "mutated"
	aggs[0].Predicates[0].Value = "mutated"
	if cfg.Columns[0].Name != "row_id" || cfg.SortKey[0].Column != "row_id" ||
		cfg.AggregateMetadata[0].Name != "count_commit" || cfg.AggregateMetadata[0].Predicates[0].Value != "commit" {
		t.Fatalf("NewProjectedColumnSidecarConfig aliased caller slices: %+v", cfg)
	}
}

func TestPreparedInsertRowStore_JSON_TemplateV1_BSON(t *testing.T) {
	formats := []struct {
		name     string
		format   DocumentFormat
		walOff   bool
		rawInput bool
	}{
		{name: "json_wal_on", format: DocumentFormatJSON, walOff: false},
		{name: "json_wal_off", format: DocumentFormatJSON, walOff: true},
		{name: "template_v1_raw_json_wal_on", format: DocumentFormatTemplateV1, walOff: false, rawInput: true},
		{name: "template_v1_encoded_wal_on", format: DocumentFormatTemplateV1, walOff: false, rawInput: false},
		{name: "template_v1_raw_json_wal_off", format: DocumentFormatTemplateV1, walOff: true, rawInput: true},
		{name: "bson_wal_on", format: DocumentFormatBSON, walOff: false},
		{name: "bson_wal_off", format: DocumentFormatBSON, walOff: true},
	}

	for _, tc := range formats {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			openOpts := backenddb.Options{Dir: dir}
			if tc.walOff {
				openOpts.Durability = backenddb.DurabilityWALOffRelaxed
			} else {
				enableColumnRetainedPlacementCommandWAL(t, dir)
				openOpts.Durability = backenddb.DurabilityDurable
			}
			d, err := backenddb.Open(openOpts)
			if err != nil {
				t.Fatalf("open db: %v", err)
			}
			currentDB := d
			t.Cleanup(func() {
				if currentDB != nil {
					_ = currentDB.Close()
				}
			})
			mgr := NewCollectionManager(d)
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name:    "rows",
				Options: CollectionOptions{DocumentFormat: tc.format},
			}); err != nil {
				_ = d.Close()
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("rows")
			if err != nil {
				_ = d.Close()
				t.Fatalf("OpenCollection: %v", err)
			}

			const n = 320 // >= 256 to exercise parallel chunking
			ids := make([][]byte, n)
			docs := make([][]byte, n)
			for i := 0; i < n; i++ {
				// Intentionally unsorted IDs to verify sorting.
				idx := n - 1 - i
				ids[i] = []byte(fmt.Sprintf("doc-%05d", idx))
				jsonDoc := []byte(fmt.Sprintf(`{"row":%d,"kind":"evt","note":"payload-%05d"}`, idx, idx))
				switch tc.format {
				case DocumentFormatJSON:
					docs[i] = jsonDoc
				case DocumentFormatTemplateV1:
					if tc.rawInput {
						docs[i] = jsonDoc
					} else {
						enc, err := EncodeTemplateV1DocumentJSON(jsonDoc)
						if err != nil {
							_ = d.Close()
							t.Fatalf("EncodeTemplateV1DocumentJSON: %v", err)
						}
						docs[i] = enc
					}
				case DocumentFormatBSON:
					raw, err := bson.Marshal(bson.D{
						{Key: "row", Value: int64(idx)},
						{Key: "kind", Value: "evt"},
						{Key: "note", Value: fmt.Sprintf("payload-%05d", idx)},
					})
					if err != nil {
						_ = d.Close()
						t.Fatalf("bson.Marshal: %v", err)
					}
					docs[i] = raw
				}
			}

			// 1. maxOwnedBytes rejection.
			if p, err := col.PrepareInsertBatchOwned(ids, docs, 64); p != nil || !errors.Is(err, ErrPreparedInsertResourceLimit) {
				_ = d.Close()
				t.Fatalf("small maxOwnedBytes=(%v,%v), want ErrPreparedInsertResourceLimit", p, err)
			}

			// 2. Duplicate ID rejection.
			dupIDs := [][]byte{[]byte("dup-1"), []byte("dup-1")}
			dupDocs := [][]byte{docs[0], docs[1]}
			if p, err := col.PrepareInsertBatchOwned(dupIDs, dupDocs, preparedInsertTestRequestLimit); p != nil || !errors.Is(err, ErrDuplicateDocumentID) {
				_ = d.Close()
				t.Fatalf("duplicate ID=(%v,%v), want ErrDuplicateDocumentID", p, err)
			}

			// 3. Valid Prepare + CommitPreparedInsertBatch.
			prepared, err := col.PrepareInsertBatchOwned(ids, docs, preparedInsertTestRequestLimit)
			if err != nil {
				_ = d.Close()
				t.Fatalf("PrepareInsertBatchOwned: %v", err)
			}
			if prepared.OwnedBytes() <= 0 || prepared.ReservedBytes() < prepared.OwnedBytes() {
				prepared.Abandon()
				_ = d.Close()
				t.Fatalf("unexpected accounting: owned=%d reserved=%d", prepared.OwnedBytes(), prepared.ReservedBytes())
			}
			gotIDs, err := col.CommitPreparedInsertBatch(prepared)
			if err != nil {
				_ = d.Close()
				t.Fatalf("CommitPreparedInsertBatch: %v", err)
			}
			if len(gotIDs) != n {
				_ = d.Close()
				t.Fatalf("len(gotIDs)=%d, want %d", len(gotIDs), n)
			}

			// 4. Schema-change conflict rejection: prepare a second batch, mutate schema, commit must fail.
			extraIDs := [][]byte{[]byte("extra-1")}
			extraDocs := [][]byte{docs[0]}
			stalePrepared, err := col.PrepareInsertBatchOwned(extraIDs, extraDocs, preparedInsertTestRequestLimit)
			if err != nil {
				_ = d.Close()
				t.Fatalf("PrepareInsertBatchOwned extra: %v", err)
			}
			if tc.walOff {
				if _, err := col.CreateIndex(IndexDefinition{Name: "by_kind", Field: "kind", ValueType: IndexValueString}); err != nil {
					stalePrepared.Abandon()
					_ = d.Close()
					t.Fatalf("CreateIndex: %v", err)
				}
			} else {
				// Under command_wal_v2, catalog index mutations are rejected; simulate
				// a concurrent schema change by altering the captured prepared meta.
				stalePrepared.meta.Indexes = append(stalePrepared.meta.Indexes, IndexDefinition{Name: "by_kind", Field: "kind", ValueType: IndexValueString})
			}
			if _, err := col.CommitPreparedInsertBatch(stalePrepared); err == nil {
				_ = d.Close()
				t.Fatalf("CommitPreparedInsertBatch after schema change succeeded, want error")
			}

			if err := d.Checkpoint(); err != nil {
				_ = d.Close()
				t.Fatalf("Checkpoint: %v", err)
			}
			currentDB = nil
			if err := d.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			// 5. Reopen durability check.
			reopened, err := backenddb.Open(openOpts)
			if err != nil {
				t.Fatalf("reopen db: %v", err)
			}
			currentDB = reopened
			reopenedCol, err := NewCollectionManager(reopened).OpenCollection("rows")
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}
			for i := 0; i < n; i += 17 {
				got, err := reopenedCol.Get(ids[i])
				if err != nil {
					t.Fatalf("Get(%q): %v", ids[i], err)
				}
				switch tc.format {
				case DocumentFormatJSON:
					if !bytes.Equal(got, docs[i]) {
						t.Fatalf("Get(%q)=%q, want %q", ids[i], got, docs[i])
					}
				case DocumentFormatTemplateV1:
					if !strings.Contains(string(got), fmt.Sprintf("payload-%05d", n-1-i)) {
						t.Fatalf("Get(%q)=%q, missing expected payload", ids[i], got)
					}
				case DocumentFormatBSON:
					if !bytes.Equal(got, docs[i]) {
						t.Fatalf("Get(%q) BSON mismatch", ids[i])
					}
				}
			}
			if got, err := reopenedCol.Get([]byte("extra-1")); err != nil || got != nil {
				t.Fatalf("Get(extra-1)=(%q,%v), want (nil,nil)", got, err)
			}
		})
	}
}

func TestPreparedInsertHybridHTAP_RoundTripAndReopen(t *testing.T) {
	dir := t.TempDir()
	enableColumnRetainedPlacementCommandWAL(t, dir)
	openOpts := backenddb.Options{
		Dir:        dir,
		Durability: backenddb.DurabilityDurable,
	}
	ConfigureRowGroupValueLog(&openOpts.ValueLog, 32<<10)
	d, err := backenddb.Open(openOpts)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	currentDB := d
	t.Cleanup(func() {
		if currentDB != nil {
			_ = currentDB.Close()
		}
	})

	cols := []ColumnStoreColumn{
		{Name: "row_id", Path: "row_id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "kind", Path: "kind", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "time_us", Path: "time_us", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
	}
	sortKey := []ColumnSortKey{{Column: "time_us", Direction: ColumnSortAscending}}
	aggs := []ColumnAggregateMetadata{
		{
			Name:        "count_by_kind",
			GroupColumn: "kind",
			Kind:        ColumnAggregateCount,
		},
		{
			Name:        "min_time_us_by_kind",
			GroupColumn: "kind",
			Column:      "time_us",
			Kind:        ColumnAggregateMin,
		},
	}
	sidecarCfg := NewProjectedColumnSidecarConfig(cols, sortKey, aggs)
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "hybrid_events",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			ColumnStore:    sidecarCfg,
		},
	}); err != nil {
		_ = d.Close()
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("hybrid_events")
	if err != nil {
		_ = d.Close()
		t.Fatalf("OpenCollection: %v", err)
	}

	const totalRows = 400
	const batchSize = 200
	wantCommitCount := 0
	wantMinCommitTime := int64(1_700_000_000_000_000)
	wantMaxCommitTime := int64(0)

	for b := 0; b < totalRows/batchSize; b++ {
		ids := make([][]byte, batchSize)
		docs := make([][]byte, batchSize)
		for i := 0; i < batchSize; i++ {
			row := b*batchSize + i
			kind := "identity"
			ts := wantMinCommitTime + int64(row)*1000
			if row%2 == 0 {
				kind = "commit"
				wantCommitCount++
				if ts > wantMaxCommitTime {
					wantMaxCommitTime = ts
				}
			}
			ids[i] = []byte(fmt.Sprintf("ev-%06d", row))
			docs[i] = []byte(fmt.Sprintf(`{"row_id":%d,"kind":%q,"time_us":%d,"extra_payload":"non-projected-%06d"}`, row, kind, ts, row))
		}
		prepared, err := col.PrepareInsertBatchOwned(ids, docs, preparedInsertTestRequestLimit)
		if err != nil {
			_ = d.Close()
			t.Fatalf("batch %d PrepareInsertBatchOwned: %v", b, err)
		}
		if _, err := col.CommitPreparedInsertBatch(prepared); err != nil {
			_ = d.Close()
			t.Fatalf("batch %d CommitPreparedInsertBatch: %v", b, err)
		}
	}

	// Verify duplicate ID and maxOwnedBytes rejection on Hybrid HTAP.
	if p, err := col.PrepareInsertBatchOwned([][]byte{[]byte("d1"), []byte("d1")}, [][]byte{[]byte(`{"row_id":1,"kind":"commit","time_us":1}`), []byte(`{"row_id":2,"kind":"commit","time_us":2}`)}, preparedInsertTestRequestLimit); p != nil || !errors.Is(err, ErrDuplicateDocumentID) {
		_ = d.Close()
		t.Fatalf("hybrid duplicate ID=(%v,%v), want ErrDuplicateDocumentID", p, err)
	}
	if p, err := col.PrepareInsertBatchOwned([][]byte{[]byte("x1")}, [][]byte{[]byte(`{"row_id":1,"kind":"commit","time_us":1}`)}, 16); p != nil || !errors.Is(err, ErrPreparedInsertResourceLimit) {
		_ = d.Close()
		t.Fatalf("hybrid small maxOwnedBytes=(%v,%v), want ErrPreparedInsertResourceLimit", p, err)
	}

	verifyHybrid := func(target *Collection, label string) {
		// 1. Get(id) returns full JSON directly from primary B+Tree (including non-projected field).
		for _, row := range []int{0, 137, 399} {
			id := []byte(fmt.Sprintf("ev-%06d", row))
			got, err := target.Get(id)
			if err != nil {
				t.Fatalf("%s Get(%q): %v", label, id, err)
			}
			wantExtra := fmt.Sprintf(`"extra_payload":"non-projected-%06d"`, row)
			if !strings.Contains(string(got), wantExtra) {
				t.Fatalf("%s Get(%q)=%q, missing %s", label, id, got, wantExtra)
			}
		}

		wantCommitSpan := wantMaxCommitTime - wantMinCommitTime
		countReq := ColumnPhysicalQueryRequest{
			Kind:        ColumnPhysicalQueryGroupCount,
			GroupColumn: "kind",
			Predicates: []ColumnPhysicalQueryPredicate{
				{Column: "kind", Kind: ColumnPhysicalQueryPredicateEqual, Value: "commit"},
			},
		}
		minReq := ColumnPhysicalQueryRequest{
			Kind:        ColumnPhysicalQueryGroupMinInt64,
			GroupColumn: "kind",
			ValueColumn: "time_us",
			Predicates: []ColumnPhysicalQueryPredicate{
				{Column: "kind", Kind: ColumnPhysicalQueryPredicateEqual, Value: "commit"},
			},
		}
		spanReq := ColumnPhysicalQueryRequest{
			Kind:        ColumnPhysicalQueryGroupInt64Span,
			GroupColumn: "kind",
			ValueColumn: "time_us",
			Predicates: []ColumnPhysicalQueryPredicate{
				{Column: "kind", Kind: ColumnPhysicalQueryPredicateEqual, Value: "commit"},
			},
		}

		// 2a. RunColumnAnalyticalQuery returns exact aggregates on all platforms.
		anaCountRes, err := target.RunColumnAnalyticalQuery(context.Background(), countReq)
		if err != nil {
			t.Fatalf("%s RunColumnAnalyticalQuery(count): %v", label, err)
		}
		if len(anaCountRes.Groups) != 1 || anaCountRes.Groups[0].Key != "commit" || anaCountRes.Groups[0].Count != wantCommitCount {
			t.Fatalf("%s analytical count groups=%+v, want [{Key:commit Count:%d}]", label, anaCountRes.Groups, wantCommitCount)
		}

		anaMinRes, err := target.RunColumnAnalyticalQuery(context.Background(), minReq)
		if err != nil {
			t.Fatalf("%s RunColumnAnalyticalQuery(min): %v", label, err)
		}
		if len(anaMinRes.Groups) != 1 || anaMinRes.Groups[0].Key != "commit" || anaMinRes.Groups[0].Int64 != wantMinCommitTime {
			t.Fatalf("%s analytical min groups=%+v, want [{Key:commit Int64:%d}]", label, anaMinRes.Groups, wantMinCommitTime)
		}

		anaSpanRes, err := target.RunColumnAnalyticalQuery(context.Background(), spanReq)
		if err != nil {
			t.Fatalf("%s RunColumnAnalyticalQuery(span): %v", label, err)
		}
		if len(anaSpanRes.Groups) != 1 || anaSpanRes.Groups[0].Key != "commit" || anaSpanRes.Groups[0].Int64 != wantCommitSpan {
			t.Fatalf("%s analytical span groups=%+v, want [{Key:commit Int64:%d}]", label, anaSpanRes.Groups, wantCommitSpan)
		}

		// 2b. PrepareQueryReadyColumnGeneration + RunQueryReadyColumnPhysicalQuery returns exact aggregates where mmap is supported.
		if typedcolumn.QueryReadyGenerationFileOpenSupported() {
			prepGen, err := target.PrepareQueryReadyColumnGeneration(context.Background(), QueryReadyColumnPreparationOptions{})
			if err != nil {
				t.Fatalf("%s PrepareQueryReadyColumnGeneration: %v", label, err)
			}
			defer func() { _ = prepGen.Close() }()

			countRes, err := target.RunQueryReadyColumnPhysicalQuery(prepGen.Files(), countReq)
			if err != nil {
				t.Fatalf("%s RunQueryReadyColumnPhysicalQuery(count): %v", label, err)
			}
			if len(countRes.Groups) != 1 || countRes.Groups[0].Key != "commit" || countRes.Groups[0].Count != wantCommitCount {
				t.Fatalf("%s count groups=%+v, want [{Key:commit Count:%d}]", label, countRes.Groups, wantCommitCount)
			}

			minRes, err := target.RunQueryReadyColumnPhysicalQuery(prepGen.Files(), minReq)
			if err != nil {
				t.Fatalf("%s RunQueryReadyColumnPhysicalQuery(min): %v", label, err)
			}
			if len(minRes.Groups) != 1 || minRes.Groups[0].Key != "commit" || minRes.Groups[0].Int64 != wantMinCommitTime {
				t.Fatalf("%s min groups=%+v, want [{Key:commit Int64:%d}]", label, minRes.Groups, wantMinCommitTime)
			}
		} else {
			if _, err := target.PrepareQueryReadyColumnGeneration(context.Background(), QueryReadyColumnPreparationOptions{}); err == nil || !strings.Contains(err.Error(), "mmap") {
				t.Fatalf("%s PrepareQueryReadyColumnGeneration err=%v, want mmap-unsupported error", label, err)
			}
		}

		// 3. ScanBorrowedDocumentsParallel scans non-projected fields across all rows.
		var scanned atomic.Int64
		var matchedExtra atomic.Int64
		if err := target.ScanBorrowedDocumentsParallel(context.Background(), ParallelRowScanOptions{Workers: 4}, func(_ int, next func() (BorrowedDocumentRecord, bool, error)) error {
			for {
				rec, ok, err := next()
				if err != nil {
					return err
				}
				if !ok {
					return nil
				}
				scanned.Add(1)
				if bytes.Contains(rec.Document, []byte("non-projected-")) {
					matchedExtra.Add(1)
				}
			}
		}); err != nil {
			t.Fatalf("%s ScanBorrowedDocumentsParallel: %v", label, err)
		}
		if scanned.Load() != totalRows || matchedExtra.Load() != totalRows {
			t.Fatalf("%s parallel scan=(scanned=%d, matchedExtra=%d), want %d", label, scanned.Load(), matchedExtra.Load(), totalRows)
		}
	}

	verifyHybrid(col, "before_reopen")

	if err := d.Checkpoint(); err != nil {
		_ = d.Close()
		t.Fatalf("Checkpoint: %v", err)
	}
	currentDB = nil
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := backenddb.Open(openOpts)
	if err != nil {
		t.Fatalf("reopen db: %v", err)
	}
	currentDB = reopened
	reopenedCol, err := NewCollectionManager(reopened).OpenCollection("hybrid_events")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	verifyHybrid(reopenedCol, "after_reopen")
}

func BenchmarkPreparedInsertRowStoreVsInsertBatch(b *testing.B) {
	const totalDocs = 50_000
	const batchSize = 5_000

	makeDocs := func() ([][][]byte, [][][]byte) {
		numBatches := totalDocs / batchSize
		batchIDs := make([][][]byte, numBatches)
		batchDocs := make([][][]byte, numBatches)
		for bi := 0; bi < numBatches; bi++ {
			ids := make([][]byte, batchSize)
			docs := make([][]byte, batchSize)
			for i := 0; i < batchSize; i++ {
				row := bi*batchSize + i
				ids[i] = []byte(fmt.Sprintf("k-%07d", row))
				docs[i] = []byte(fmt.Sprintf(`{"row":%d,"kind":"commit","did":"did:plc:user%05d","text":"hello world event payload %07d"}`, row, row%1000, row))
			}
			batchIDs[bi] = ids
			batchDocs[bi] = docs
		}
		return batchIDs, batchDocs
	}

	batchIDs, batchDocs := makeDocs()

	for _, format := range []DocumentFormat{DocumentFormatJSON, DocumentFormatTemplateV1} {
		b.Run(fmt.Sprintf("%s/InsertBatch", format), func(b *testing.B) {
			b.ReportAllocs()
			for iter := 0; iter < b.N; iter++ {
				b.StopTimer()
				dir := b.TempDir()
				opts := backenddb.Options{
					Dir:        dir,
					Durability: backenddb.DurabilityWALOffRelaxed,
				}
				ConfigureRowGroupValueLog(&opts.ValueLog, 32<<10)
				d, err := backenddb.Open(opts)
				if err != nil {
					b.Fatal(err)
				}
				mgr := NewCollectionManager(d)
				if _, err := mgr.CreateCollection(&CollectionMeta{
					Name:    "bench",
					Options: CollectionOptions{DocumentFormat: format},
				}); err != nil {
					_ = d.Close()
					b.Fatal(err)
				}
				col, err := mgr.OpenCollection("bench")
				if err != nil {
					_ = d.Close()
					b.Fatal(err)
				}
				b.StartTimer()
				for bi := range batchIDs {
					docs := batchDocs[bi]
					if format == DocumentFormatTemplateV1 {
						encoded := make([][]byte, len(docs))
						for i, raw := range docs {
							enc, err := EncodeTemplateV1DocumentJSON(raw)
							if err != nil {
								b.Fatal(err)
							}
							encoded[i] = enc
						}
						docs = encoded
					}
					if _, err := col.InsertBatch(batchIDs[bi], docs); err != nil {
						b.Fatal(err)
					}
				}
				b.StopTimer()
				_ = d.Close()
			}
			b.ReportMetric(float64(totalDocs*b.N)/b.Elapsed().Seconds(), "docs/sec")
		})

		b.Run(fmt.Sprintf("%s/PreparedPipelined", format), func(b *testing.B) {
			b.ReportAllocs()
			for iter := 0; iter < b.N; iter++ {
				b.StopTimer()
				dir := b.TempDir()
				opts := backenddb.Options{
					Dir:        dir,
					Durability: backenddb.DurabilityWALOffRelaxed,
				}
				ConfigureRowGroupValueLog(&opts.ValueLog, 32<<10)
				d, err := backenddb.Open(opts)
				if err != nil {
					b.Fatal(err)
				}
				mgr := NewCollectionManager(d)
				if _, err := mgr.CreateCollection(&CollectionMeta{
					Name:    "bench",
					Options: CollectionOptions{DocumentFormat: format},
				}); err != nil {
					_ = d.Close()
					b.Fatal(err)
				}
				col, err := mgr.OpenCollection("bench")
				if err != nil {
					_ = d.Close()
					b.Fatal(err)
				}
				b.StartTimer()
				type prepRes struct {
					p   *PreparedInsertBatch
					err error
				}
				ch := make(chan prepRes, 2)
				go func() {
					defer close(ch)
					for bi := range batchIDs {
						p, err := col.PrepareInsertBatchOwned(batchIDs[bi], batchDocs[bi], preparedInsertTestRequestLimit)
						ch <- prepRes{p: p, err: err}
						if err != nil {
							return
						}
					}
				}()
				for res := range ch {
					if res.err != nil {
						b.Fatal(res.err)
					}
					if _, err := col.CommitPreparedInsertBatch(res.p); err != nil {
						b.Fatal(err)
					}
				}
				b.StopTimer()
				_ = d.Close()
			}
			b.ReportMetric(float64(totalDocs*b.N)/b.Elapsed().Seconds(), "docs/sec")
		})
	}
}

func TestPreparedInsertHybridHTAP_LinearDeclaredValueCapAccounting(t *testing.T) {
	dir := t.TempDir()
	enableColumnRetainedPlacementCommandWAL(t, dir)
	d, err := backenddb.Open(backenddb.Options{
		Dir:        dir,
		Durability: backenddb.DurabilityDurable,
	})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = d.Close() }()

	cols := []ColumnStoreColumn{
		{Name: "n", Path: "n", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
	}
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "hybrid_5k",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			ColumnStore:    NewProjectedColumnSidecarConfig(cols, nil, nil),
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("hybrid_5k")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	const n = 5000
	ids := make([][]byte, n)
	docs := make([][]byte, n)
	for i := 0; i < n; i++ {
		ids[i] = []byte(fmt.Sprintf("id-%05d", i))
		docs[i] = []byte(`{"n":1}`)
	}

	prepared, err := col.PrepareInsertBatchOwned(ids, docs, preparedInsertTestRequestLimit)
	if err != nil {
		t.Fatalf("PrepareInsertBatchOwned(5000 rows): %v", err)
	}
	if gotCap := cap(prepared.retained.declaredRows[0].Values); gotCap != 1 {
		prepared.Abandon()
		t.Fatalf("cap(declaredRows[0].Values)=%d, want 1", gotCap)
	}
	if prepared.OwnedBytes() >= 16<<20 {
		prepared.Abandon()
		t.Fatalf("OwnedBytes()=%d, want < %d (linear accounting)", prepared.OwnedBytes(), 16<<20)
	}
	if _, err := col.CommitPreparedInsertBatch(prepared); err != nil {
		t.Fatalf("CommitPreparedInsertBatch: %v", err)
	}
	got, err := col.Get([]byte("id-04999"))
	if err != nil || string(got) != `{"n":1}` {
		t.Fatalf("Get(id-04999)=(%q,%v), want ({n:1},nil)", got, err)
	}
}

func TestPreparedInsertHybridHTAP_RejectsOversizedDeclaredRowSlabBeforeAllocation(t *testing.T) {
	dir := t.TempDir()
	enableColumnRetainedPlacementCommandWAL(t, dir)
	d, err := backenddb.Open(backenddb.Options{
		Dir:        dir,
		Durability: backenddb.DurabilityDurable,
	})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = d.Close() }()

	cols := []ColumnStoreColumn{
		{Name: "c0", Path: "c0", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "c1", Path: "c1", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "c2", Path: "c2", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "c3", Path: "c3", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart},
		{Name: "c4", Path: "c4", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart},
	}
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "hybrid_16k_reject",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			ColumnStore:    NewProjectedColumnSidecarConfig(cols, nil, nil),
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("hybrid_16k_reject")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	const n = 16384
	ids := make([][]byte, n)
	docs := make([][]byte, n)
	for i := 0; i < n; i++ {
		ids[i] = []byte(fmt.Sprintf("k%05d", i))
		docs[i] = []byte(`{}`)
	}

	prepared, err := col.PrepareInsertBatchOwned(ids, docs, 5<<20)
	if prepared != nil || !errors.Is(err, ErrPreparedInsertResourceLimit) {
		if prepared != nil {
			prepared.Abandon()
		}
		t.Fatalf("PrepareInsertBatchOwned(16384x5 under 5MiB)=(%v,%v), want ErrPreparedInsertResourceLimit", prepared, err)
	}
}

func TestPreparedInsertRowStore_ForeignWALPrefixDrainRetriesCleanly(t *testing.T) {
	dir := t.TempDir()
	enableColumnRetainedPlacementCommandWAL(t, dir)
	d, err := backenddb.Open(backenddb.Options{
		Dir:        dir,
		Durability: backenddb.DurabilityDurable,
	})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = d.Close() }()

	mgr1 := NewCollectionManager(d)
	if _, err := mgr1.CreateCollection(&CollectionMeta{
		Name:    "bson_two_handles",
		Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col1, err := mgr1.OpenCollection("bson_two_handles")
	if err != nil {
		t.Fatalf("mgr1.OpenCollection: %v", err)
	}
	mgr2 := NewCollectionManager(d)
	col2, err := mgr2.OpenCollection("bson_two_handles")
	if err != nil {
		t.Fatalf("mgr2.OpenCollection: %v", err)
	}

	doc1, err := bson.Marshal(bson.D{{Key: "name", Value: "u1"}})
	if err != nil {
		t.Fatalf("bson.Marshal doc1: %v", err)
	}
	doc2, err := bson.Marshal(bson.D{{Key: "name", Value: "u2"}})
	if err != nil {
		t.Fatalf("bson.Marshal doc2: %v", err)
	}

	// Buffered insert on handle 1 leaves a pending foreign WAL prefix for handle 2.
	if _, err := col1.InsertBatchValidatedBSON([][]byte{[]byte("u1")}, [][]byte{doc1}); err != nil {
		t.Fatalf("col1.InsertBatchValidatedBSON: %v", err)
	}

	// Prepare + commit disjoint ID u2 on handle 2 must drain handle 1 prefix and retry cleanly.
	prepared, err := col2.PrepareInsertBatchOwned([][]byte{[]byte("u2")}, [][]byte{doc2}, preparedInsertTestRequestLimit)
	if err != nil {
		t.Fatalf("col2.PrepareInsertBatchOwned: %v", err)
	}
	if _, err := col2.CommitPreparedInsertBatch(prepared); err != nil {
		t.Fatalf("col2.CommitPreparedInsertBatch: %v", err)
	}

	for _, tc := range []struct {
		id   []byte
		want []byte
	}{
		{id: []byte("u1"), want: doc1},
		{id: []byte("u2"), want: doc2},
	} {
		got, err := col2.Get(tc.id)
		if err != nil {
			t.Fatalf("col2.Get(%q): %v", tc.id, err)
		}
		if !bytes.Equal(got, tc.want) {
			t.Fatalf("col2.Get(%q) mismatch", tc.id)
		}
	}
}

func TestPreparedInsertHybridHTAP_ForeignWALPrefixDrainRetriesCleanly(t *testing.T) {
	dir := t.TempDir()
	enableColumnRetainedPlacementCommandWAL(t, dir)
	d, err := backenddb.Open(backenddb.Options{
		Dir:        dir,
		Durability: backenddb.DurabilityDurable,
	})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = d.Close() }()

	mgr1 := NewCollectionManager(d)
	// Create a BSON collection on handle 1 to generate a buffered foreign WAL prefix,
	// and a Hybrid HTAP collection on handle 2 that drains handle 1 before committing.
	if _, err := mgr1.CreateCollection(&CollectionMeta{
		Name:    "foreign_bson",
		Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
	}); err != nil {
		t.Fatalf("CreateCollection foreign_bson: %v", err)
	}
	foreignCol, err := mgr1.OpenCollection("foreign_bson")
	if err != nil {
		t.Fatalf("mgr1.OpenCollection foreign_bson: %v", err)
	}

	cols := []ColumnStoreColumn{
		{Name: "row_id", Path: "row_id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "kind", Path: "kind", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
	}
	if _, err := mgr1.CreateCollection(&CollectionMeta{
		Name: "hybrid_two_handles",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			ColumnStore:    NewProjectedColumnSidecarConfig(cols, nil, nil),
		},
	}); err != nil {
		t.Fatalf("CreateCollection hybrid_two_handles: %v", err)
	}
	mgr2 := NewCollectionManager(d)
	hybridCol2, err := mgr2.OpenCollection("hybrid_two_handles")
	if err != nil {
		t.Fatalf("mgr2.OpenCollection hybrid_two_handles: %v", err)
	}

	bsonDoc, err := bson.Marshal(bson.D{{Key: "name", Value: "foreign-u1"}})
	if err != nil {
		t.Fatalf("bson.Marshal: %v", err)
	}
	if _, err := foreignCol.InsertBatchValidatedBSON([][]byte{[]byte("f1")}, [][]byte{bsonDoc}); err != nil {
		t.Fatalf("foreignCol.InsertBatchValidatedBSON: %v", err)
	}

	jsonDoc := []byte(`{"row_id":42,"kind":"commit","extra":"kept"}`)
	prepared, err := hybridCol2.PrepareInsertBatchOwned([][]byte{[]byte("h1")}, [][]byte{jsonDoc}, preparedInsertTestRequestLimit)
	if err != nil {
		t.Fatalf("hybridCol2.PrepareInsertBatchOwned: %v", err)
	}
	if _, err := hybridCol2.CommitPreparedInsertBatch(prepared); err != nil {
		t.Fatalf("hybridCol2.CommitPreparedInsertBatch: %v", err)
	}

	gotHybrid, err := hybridCol2.Get([]byte("h1"))
	if err != nil || !bytes.Equal(gotHybrid, jsonDoc) {
		t.Fatalf("hybridCol2.Get(h1)=(%q,%v), want (%q,nil)", gotHybrid, err, jsonDoc)
	}
	gotForeign, err := foreignCol.Get([]byte("f1"))
	if err != nil || !bytes.Equal(gotForeign, bsonDoc) {
		t.Fatalf("foreignCol.Get(f1) mismatch: err=%v", err)
	}
}

func TestPreparedInsertRowStore_TemplateV1RejectsStoredTD1D(t *testing.T) {
	dir := t.TempDir()
	d, err := backenddb.Open(backenddb.Options{
		Dir:        dir,
		Durability: backenddb.DurabilityWALOffRelaxed,
	})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = d.Close() }()

	mgr := NewCollectionManager(d)
	for _, name := range []string{"col_a", "col_b"} {
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name:    name,
			Options: CollectionOptions{DocumentFormat: DocumentFormatTemplateV1},
		}); err != nil {
			t.Fatalf("CreateCollection(%s): %v", name, err)
		}
	}
	colA, err := mgr.OpenCollection("col_a")
	if err != nil {
		t.Fatalf("OpenCollection(col_a): %v", err)
	}
	colB, err := mgr.OpenCollection("col_b")
	if err != nil {
		t.Fatalf("OpenCollection(col_b): %v", err)
	}

	// Learn template IDs on col_a and encode a collection-local TD1D stored document.
	encA := &TemplateV1Encoder{}
	firstDoc, err := encA.EncodeDocument([]string{"alpha"}, []any{"one"})
	if err != nil {
		t.Fatalf("encA.EncodeDocument first: %v", err)
	}
	if _, err := colA.InsertBatchWithTemplateV1Encoder([][]byte{[]byte("a1")}, [][]byte{firstDoc}, encA); err != nil {
		t.Fatalf("colA.InsertBatchWithTemplateV1Encoder: %v", err)
	}
	storedTD1D, err := encA.EncodeDocument([]string{"alpha"}, []any{"two"})
	if err != nil {
		t.Fatalf("encA.EncodeDocument second: %v", err)
	}
	if !bytes.HasPrefix(storedTD1D, []byte("TD1D")) {
		t.Fatalf("expected TD1D stored document, got prefix %q", storedTD1D[:min(4, len(storedTD1D))])
	}

	// PrepareInsertBatchOwned on col_b (and even col_a without a bound encoder) must reject TD1D.
	for _, target := range []*Collection{colA, colB} {
		prepared, err := target.PrepareInsertBatchOwned([][]byte{[]byte("x1")}, [][]byte{storedTD1D}, preparedInsertTestRequestLimit)
		if prepared != nil {
			prepared.Abandon()
		}
		if err == nil || !strings.Contains(err.Error(), "InsertBatchWithTemplateV1Encoder") {
			t.Fatalf("PrepareInsertBatchOwned(TD1D)=(%v,%v), want InsertBatchWithTemplateV1Encoder error", prepared, err)
		}
	}
}

func TestPreparedInsertHybridHTAP_NestedPathBoundedDecode(t *testing.T) {
	dir := t.TempDir()
	enableColumnRetainedPlacementCommandWAL(t, dir)
	d, err := backenddb.Open(backenddb.Options{
		Dir:        dir,
		Durability: backenddb.DurabilityDurable,
	})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = d.Close() }()

	cols := []ColumnStoreColumn{
		{Name: "a_n", Path: "a.n", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
	}
	cfg := NewProjectedColumnSidecarConfig(cols, nil, nil)
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "hybrid_nested",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			ColumnStore:    cfg,
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("hybrid_nested")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// Build a ~120 KiB JSON document with nested column a.n and an undeclared 60,001-element array.
	var sb strings.Builder
	sb.Grow(122 << 10)
	sb.WriteString(`{"a":{"n":1},"arr":[0`)
	for i := 0; i < 60000; i++ {
		sb.WriteString(",0")
	}
	sb.WriteString("]}")
	largeDoc := []byte(sb.String())
	if len(largeDoc) > preparedInsertMaxDocumentBytes {
		t.Fatalf("test doc size %d exceeds preparedInsertMaxDocumentBytes %d", len(largeDoc), preparedInsertMaxDocumentBytes)
	}

	// 1. Direct nested extraction must succeed with bounded zero-tree-alloc scanning under a tight 1,500 KiB budget.
	rows, strBytes, err := prepHybridExtractDeclaredRowsParallel(*cfg, [][]byte{[]byte("k1")}, [][]byte{largeDoc}, 1500<<10)
	if err != nil {
		t.Fatalf("prepHybridExtractDeclaredRowsParallel: %v", err)
	}
	if len(rows) != 1 || !rows[0].Values[0].Present || rows[0].Values[0].Int64 != 1 || strBytes != 0 {
		t.Fatalf("extracted=(%+v, strBytes=%d), want a.n=1, strBytes=0", rows, strBytes)
	}

	// 2. Under a 1,500 KiB total request budget, PrepareInsertBatchOwned must fail closed with ErrPreparedInsertResourceLimit.
	if p, err := col.PrepareInsertBatchOwned([][]byte{[]byte("k1")}, [][]byte{largeDoc}, 1500<<10); p != nil || !errors.Is(err, ErrPreparedInsertResourceLimit) {
		if p != nil {
			p.Abandon()
		}
		t.Fatalf("PrepareInsertBatchOwned(1500KiB)=(%v,%v), want ErrPreparedInsertResourceLimit", p, err)
	}

	// 3. Under preparedInsertTestRequestLimit, PrepareInsertBatchOwned + CommitPreparedInsertBatch succeeds and preserves full JSON.
	prepared, err := col.PrepareInsertBatchOwned([][]byte{[]byte("k1")}, [][]byte{largeDoc}, preparedInsertTestRequestLimit)
	if err != nil {
		t.Fatalf("PrepareInsertBatchOwned: %v", err)
	}
	if _, err := col.CommitPreparedInsertBatch(prepared); err != nil {
		t.Fatalf("CommitPreparedInsertBatch: %v", err)
	}
	got, err := col.Get([]byte("k1"))
	if err != nil || !bytes.Equal(got, largeDoc) {
		t.Fatalf("Get(k1) mismatch: len=%d err=%v", len(got), err)
	}
}

func TestPreparedInsertRowStore_TemplateV1RejectsWideObjectBeforeEncoding(t *testing.T) {
	dir := t.TempDir()
	d, err := backenddb.Open(backenddb.Options{
		Dir:        dir,
		Durability: backenddb.DurabilityWALOffRelaxed,
	})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = d.Close() }()

	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "tpl_wide",
		Options: CollectionOptions{DocumentFormat: DocumentFormatTemplateV1},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("tpl_wide")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// Build a ~98 KiB JSON object with 10,000 scalar fields.
	var sb strings.Builder
	sb.Grow(100 << 10)
	sb.WriteString("{")
	for i := 0; i < 10000; i++ {
		if i > 0 {
			sb.WriteString(",")
		}
		fmt.Fprintf(&sb, `"f%04d":1`, i)
	}
	sb.WriteString("}")
	wideDoc := []byte(sb.String())

	// Under a 512 KiB budget, PrepareInsertBatchOwned must fail closed before encoding.
	prepared, err := col.PrepareInsertBatchOwned([][]byte{[]byte("w1")}, [][]byte{wideDoc}, 512<<10)
	if prepared != nil {
		prepared.Abandon()
	}
	if !errors.Is(err, ErrPreparedInsertResourceLimit) {
		t.Fatalf("PrepareInsertBatchOwned(wide 10k-field doc under 512KiB)=(%v,%v), want ErrPreparedInsertResourceLimit", prepared, err)
	}
}

func TestPreparedInsertRowStore_EnforcesPreparedPublicationLimits(t *testing.T) {
	for _, walOff := range []bool{false, true} {
		name := "wal_on"
		if walOff {
			name = "wal_off"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			opts := backenddb.Options{Dir: dir}
			if walOff {
				opts.Durability = backenddb.DurabilityWALOffRelaxed
			} else {
				enableColumnRetainedPlacementCommandWAL(t, dir)
				opts.Durability = backenddb.DurabilityDurable
			}
			d, err := backenddb.Open(opts)
			if err != nil {
				t.Fatalf("open db: %v", err)
			}
			defer func() { _ = d.Close() }()

			mgr := NewCollectionManager(d)
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name:    "pub_limits",
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			}); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("pub_limits")
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}

			// Normal commit passes prepared publication limits.
			prepared, err := col.PrepareInsertBatchOwned([][]byte{[]byte("p1")}, [][]byte{[]byte(`{"ok":true}`)}, preparedInsertTestRequestLimit)
			if err != nil {
				t.Fatalf("PrepareInsertBatchOwned: %v", err)
			}
			if _, err := col.CommitPreparedInsertBatch(prepared); err != nil {
				t.Fatalf("CommitPreparedInsertBatch: %v", err)
			}

			// Tightened materialization reserve triggers ErrPreparedInsertResourceLimit via prepared publisher limits.
			tight, err := col.PrepareInsertBatchOwned([][]byte{[]byte("p2")}, [][]byte{[]byte(`{"ok":true,"pad":"` + strings.Repeat("x", 1024) + `"}`)}, preparedInsertTestRequestLimit)
			if err != nil {
				t.Fatalf("PrepareInsertBatchOwned tight: %v", err)
			}
			tight.materializeReserve = 1
			if _, err := col.CommitPreparedInsertBatch(tight); !errors.Is(err, ErrPreparedInsertResourceLimit) {
				t.Fatalf("CommitPreparedInsertBatch(materializeReserve=1) err=%v, want ErrPreparedInsertResourceLimit", err)
			}
		})
	}
}

func TestPreparedInsertHybridHTAP_NestedPathLastKeySemantics(t *testing.T) {
	cols := []ColumnStoreColumn{
		{Name: "a_n", Path: "a.n", ValueType: ColumnStoreValueInt64, Nullable: true, Owner: TypedStorageOwnerColumnPart},
	}
	cfg := NewProjectedColumnSidecarConfig(cols, nil, nil)

	cases := []struct {
		name        string
		doc         string
		wantPresent bool
		wantInt64   int64
	}{
		{name: "duplicate_leaf_key", doc: `{"a":{"n":1,"n":2}}`, wantPresent: true, wantInt64: 2},
		{name: "duplicate_parent_key", doc: `{"a":{"n":1},"a":{"n":2}}`, wantPresent: true, wantInt64: 2},
		{name: "duplicate_parent_replaces_sibling", doc: `{"a":{"n":1},"a":{"m":2}}`, wantPresent: false},
		{name: "duplicate_parent_null_clears_descendant", doc: `{"a":{"n":1},"a":null}`, wantPresent: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			id := []byte("k1")
			doc := []byte(tc.doc)
			gotRows, _, err := prepHybridExtractDeclaredRowsParallel(*cfg, [][]byte{id}, [][]byte{doc}, 1<<20)
			if err != nil {
				t.Fatalf("prepHybridExtractDeclaredRowsParallel: %v", err)
			}
			refRows, err := extractColumnDeclaredRowsFromJSONDocuments(*cfg, []columnWriteDocument{{ID: id, Document: doc}})
			if err != nil {
				t.Fatalf("extractColumnDeclaredRowsFromJSONDocuments: %v", err)
			}
			got := gotRows[0].Values[0]
			ref := refRows[0].Values[0]
			if got.Present != tc.wantPresent || (tc.wantPresent && got.Int64 != tc.wantInt64) {
				t.Fatalf("got=(Present:%v, Int64:%d), want=(Present:%v, Int64:%d)", got.Present, got.Int64, tc.wantPresent, tc.wantInt64)
			}
			if got.Present != ref.Present || got.Null != ref.Null || got.Int64 != ref.Int64 {
				t.Fatalf("parity mismatch vs extractColumnDeclaredRowsFromJSONDocuments: got=%+v ref=%+v", got, ref)
			}
		})
	}
}

func TestPreparedInsertHybridBinaryRowSidecars(t *testing.T) {
	for _, format := range []DocumentFormat{DocumentFormatTemplateV1, DocumentFormatBSON} {
		t.Run(string(format), func(t *testing.T) {
			dir := t.TempDir()
			enableColumnRetainedPlacementCommandWAL(t, dir)
			openOpts := backenddb.Options{
				Dir:        dir,
				Durability: backenddb.DurabilityDurable,
			}
			ConfigureRowGroupValueLog(&openOpts.ValueLog, 32<<10)
			d, err := backenddb.Open(openOpts)
			if err != nil {
				t.Fatalf("open db: %v", err)
			}
			currentDB := d
			t.Cleanup(func() {
				if currentDB != nil {
					_ = currentDB.Close()
				}
			})

			cols := []ColumnStoreColumn{
				{Name: "row_id", Path: "row_id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
				{Name: "kind", Path: "kind", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
				{Name: "time_us", Path: "meta.time_us", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
			}
			sortKey := []ColumnSortKey{{Column: "time_us", Direction: ColumnSortAscending}}
			aggs := []ColumnAggregateMetadata{
				{Name: "count_by_kind", GroupColumn: "kind", Kind: ColumnAggregateCount},
				{Name: "min_time_us_by_kind", GroupColumn: "kind", Column: "time_us", Kind: ColumnAggregateMin},
			}
			mgr := NewCollectionManager(d)
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name: "hybrid_binary",
				Options: CollectionOptions{
					DocumentFormat: format,
					PrimaryLayout:  PrimaryLayoutRow,
					ColumnSidecars: &ProjectedColumnSidecarsConfig{
						Columns:           cols,
						SortKey:           sortKey,
						AggregateMetadata: aggs,
					},
				},
			}); err != nil {
				_ = d.Close()
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("hybrid_binary")
			if err != nil {
				_ = d.Close()
				t.Fatalf("OpenCollection: %v", err)
			}

			// Verify unbound TD1D inputs are rejected on DocumentFormatTemplateV1.
			if format == DocumentFormatTemplateV1 {
				if p, err := col.PrepareInsertBatchOwned(
					[][]byte{[]byte("bad-td1d")},
					[][]byte{[]byte("TD1D\x01\x00")},
					preparedInsertTestRequestLimit,
				); p != nil || err == nil {
					_ = d.Close()
					t.Fatalf("expected unbound TD1D rejection, got (%v, %v)", p, err)
				}
			}

			// Commit 2 batches of 300 rows (> prepRowParallelMinDocs = 256 so parallel workers run).
			const batchSize = 300
			const totalRows = 600
			var wantCommitCount int
			var wantMinCommitTime int64 = 1 << 60
			var wantMaxCommitTime int64
			rawDocs := make([][]byte, totalRows)

			for b := 0; b < 2; b++ {
				ids := make([][]byte, batchSize)
				docs := make([][]byte, batchSize)
				for i := 0; i < batchSize; i++ {
					row := b*batchSize + i
					kind := "commit"
					if row%3 == 1 {
						kind = "identity"
					} else if row%3 == 2 {
						kind = "account"
					}
					timeUS := int64(2_000_000 + (totalRows-row)*10)
					if kind == "commit" {
						wantCommitCount++
						if timeUS < wantMinCommitTime {
							wantMinCommitTime = timeUS
						}
						if timeUS > wantMaxCommitTime {
							wantMaxCommitTime = timeUS
						}
					}
					ids[i] = []byte(fmt.Sprintf("ev-%06d", row))
					if format == DocumentFormatTemplateV1 {
						// Feed raw JSON directly into PrepareInsertBatchOwned.
						docs[i] = []byte(fmt.Sprintf(
							`{"row_id":%d,"kind":%q,"meta":{"time_us":%d},"extra_payload":"non-projected-%06d"}`,
							row, kind, timeUS, row,
						))
					} else {
						raw, err := bson.Marshal(bson.D{
							{Key: "row_id", Value: int64(row)},
							{Key: "kind", Value: kind},
							{Key: "meta", Value: bson.D{{Key: "time_us", Value: timeUS}}},
							{Key: "extra_payload", Value: fmt.Sprintf("non-projected-%06d", row)},
						})
						if err != nil {
							_ = d.Close()
							t.Fatalf("bson.Marshal: %v", err)
						}
						docs[i] = raw
					}
					rawDocs[row] = docs[i]
				}
				prepared, err := col.PrepareInsertBatchOwned(ids, docs, preparedInsertTestRequestLimit)
				if err != nil {
					_ = d.Close()
					t.Fatalf("batch %d PrepareInsertBatchOwned: %v", b, err)
				}
				gotIDs, err := col.CommitPreparedInsertBatch(prepared)
				if err != nil {
					_ = d.Close()
					t.Fatalf("batch %d CommitPreparedInsertBatch: %v", b, err)
				}
				if len(gotIDs) != batchSize {
					_ = d.Close()
					t.Fatalf("batch %d committed=%d, want %d", b, len(gotIDs), batchSize)
				}
			}

			verify := func(target *Collection, label string) {
				for _, row := range []int{0, 137, 599} {
					id := []byte(fmt.Sprintf("ev-%06d", row))
					got, err := target.Get(id)
					if err != nil || got == nil {
						t.Fatalf("%s Get(%q)=(%v,%v)", label, id, got, err)
					}
					if format == DocumentFormatTemplateV1 {
						if len(got) < 4 || string(got[:4]) != "TD1D" {
							t.Fatalf("%s Get(%q) prefix=%q, want TD1D", label, id, got[:min(len(got), 4)])
						}
						mat, err := target.NewStoredDocumentJSONMaterializer()
						if err != nil {
							t.Fatalf("%s NewStoredDocumentJSONMaterializer: %v", label, err)
						}
						jsonDoc, err := mat.StoredDocumentJSON(got)
						_ = mat.Close()
						if err != nil {
							t.Fatalf("%s StoredDocumentJSON: %v", label, err)
						}
						wantExtra := fmt.Sprintf(`"extra_payload":"non-projected-%06d"`, row)
						if !strings.Contains(string(jsonDoc), wantExtra) {
							t.Fatalf("%s StoredDocumentJSON=%q, missing %s", label, jsonDoc, wantExtra)
						}
					} else if !bytes.Equal(got, rawDocs[row]) {
						t.Fatalf("%s Get(%q) BSON mismatch", label, id)
					}
				}

				wantCommitSpan := wantMaxCommitTime - wantMinCommitTime
				countReq := ColumnPhysicalQueryRequest{
					Kind:        ColumnPhysicalQueryGroupCount,
					GroupColumn: "kind",
					Predicates: []ColumnPhysicalQueryPredicate{
						{Column: "kind", Kind: ColumnPhysicalQueryPredicateEqual, Value: "commit"},
					},
				}
				minReq := ColumnPhysicalQueryRequest{
					Kind:        ColumnPhysicalQueryGroupMinInt64,
					GroupColumn: "kind",
					ValueColumn: "time_us",
					Predicates: []ColumnPhysicalQueryPredicate{
						{Column: "kind", Kind: ColumnPhysicalQueryPredicateEqual, Value: "commit"},
					},
				}
				spanReq := ColumnPhysicalQueryRequest{
					Kind:        ColumnPhysicalQueryGroupInt64Span,
					GroupColumn: "kind",
					ValueColumn: "time_us",
					Predicates: []ColumnPhysicalQueryPredicate{
						{Column: "kind", Kind: ColumnPhysicalQueryPredicateEqual, Value: "commit"},
					},
				}

				anaCountRes, err := target.RunColumnAnalyticalQuery(context.Background(), countReq)
				if err != nil {
					t.Fatalf("%s RunColumnAnalyticalQuery(count): %v", label, err)
				}
				if len(anaCountRes.Groups) != 1 || anaCountRes.Groups[0].Key != "commit" || anaCountRes.Groups[0].Count != wantCommitCount {
					t.Fatalf("%s analytical count groups=%+v, want [{Key:commit Count:%d}]", label, anaCountRes.Groups, wantCommitCount)
				}

				anaMinRes, err := target.RunColumnAnalyticalQuery(context.Background(), minReq)
				if err != nil {
					t.Fatalf("%s RunColumnAnalyticalQuery(min): %v", label, err)
				}
				if len(anaMinRes.Groups) != 1 || anaMinRes.Groups[0].Key != "commit" || anaMinRes.Groups[0].Int64 != wantMinCommitTime {
					t.Fatalf("%s analytical min groups=%+v, want [{Key:commit Int64:%d}]", label, anaMinRes.Groups, wantMinCommitTime)
				}

				anaSpanRes, err := target.RunColumnAnalyticalQuery(context.Background(), spanReq)
				if err != nil {
					t.Fatalf("%s RunColumnAnalyticalQuery(span): %v", label, err)
				}
				if len(anaSpanRes.Groups) != 1 || anaSpanRes.Groups[0].Key != "commit" || anaSpanRes.Groups[0].Int64 != wantCommitSpan {
					t.Fatalf("%s analytical span groups=%+v, want [{Key:commit Int64:%d}]", label, anaSpanRes.Groups, wantCommitSpan)
				}

				if typedcolumn.QueryReadyGenerationFileOpenSupported() {
					prepGen, err := target.PrepareQueryReadyColumnGeneration(context.Background(), QueryReadyColumnPreparationOptions{})
					if err != nil {
						t.Fatalf("%s PrepareQueryReadyColumnGeneration: %v", label, err)
					}
					defer func() { _ = prepGen.Close() }()

					countRes, err := target.RunQueryReadyColumnPhysicalQuery(prepGen.Files(), countReq)
					if err != nil {
						t.Fatalf("%s RunQueryReadyColumnPhysicalQuery(count): %v", label, err)
					}
					if len(countRes.Groups) != 1 || countRes.Groups[0].Key != "commit" || countRes.Groups[0].Count != wantCommitCount {
						t.Fatalf("%s count groups=%+v, want [{Key:commit Count:%d}]", label, countRes.Groups, wantCommitCount)
					}

					minRes, err := target.RunQueryReadyColumnPhysicalQuery(prepGen.Files(), minReq)
					if err != nil {
						t.Fatalf("%s RunQueryReadyColumnPhysicalQuery(min): %v", label, err)
					}
					if len(minRes.Groups) != 1 || minRes.Groups[0].Key != "commit" || minRes.Groups[0].Int64 != wantMinCommitTime {
						t.Fatalf("%s min groups=%+v, want [{Key:commit Int64:%d}]", label, minRes.Groups, wantMinCommitTime)
					}
				} else {
					if _, err := target.PrepareQueryReadyColumnGeneration(context.Background(), QueryReadyColumnPreparationOptions{}); err == nil || !strings.Contains(err.Error(), "mmap") {
						t.Fatalf("%s PrepareQueryReadyColumnGeneration err=%v, want mmap-unsupported error", label, err)
					}
				}
			}

			verify(col, "before_reopen")

			if err := d.Checkpoint(); err != nil {
				_ = d.Close()
				t.Fatalf("Checkpoint: %v", err)
			}
			currentDB = nil
			if err := d.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			reopened, err := backenddb.Open(openOpts)
			if err != nil {
				t.Fatalf("reopen db: %v", err)
			}
			currentDB = reopened
			reopenedCol, err := NewCollectionManager(reopened).OpenCollection("hybrid_binary")
			if err != nil {
				t.Fatalf("OpenCollection after reopen: %v", err)
			}
			verify(reopenedCol, "after_reopen")
		})
	}
}
