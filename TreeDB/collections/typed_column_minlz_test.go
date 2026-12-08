package collections

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"sync"
	"testing"

	"github.com/minio/minlz"
	treedb "github.com/snissn/gomap/TreeDB"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/typedcolumn"
)

func TestTypedColumnMinLZPolicyAndDefaultsUnchanged(t *testing.T) {
	// Default semantic-stream-v1 retained block codec must remain unchanged (zstd).
	if got := resolveColumnRetainedSemanticStreamV1BlockCodec(""); got != "zstd" {
		t.Fatalf("default semantic-stream block codec=%q want zstd", got)
	}

	// Opt-in MinLZ parses cleanly for production validation, benchmark env, and
	// semantic-stream-v1 retained blocks.
	if err := validateTypedColumnProductionCompression(typedcolumn.CompressionMinLZ); err != nil {
		t.Fatalf("validateTypedColumnProductionCompression(minlz): %v", err)
	}
	envComp, set, err := parseTypedColumnBenchmarkCompression("minlz")
	if err != nil || !set || envComp != typedcolumn.CompressionMinLZ {
		t.Fatalf("parseTypedColumnBenchmarkCompression(minlz) = (%s, %v, %v)", envComp, set, err)
	}
	if got := resolveColumnRetainedSemanticStreamV1BlockCodec(TypedColumnCompressionMinLZ); got != TypedColumnCompressionMinLZ {
		t.Fatalf("resolveColumnRetainedSemanticStreamV1BlockCodec(minlz) = %q want %q", got, TypedColumnCompressionMinLZ)
	}
}

func TestSemanticStreamV1MinLZBlockCorruptPayloadsFailClosed(t *testing.T) {
	enc, err := newColumnRetainedSemanticStreamV1StoredBlockEncoderForCompression(TypedColumnCompressionMinLZ, false)
	if err != nil {
		t.Fatalf("new encoder: %v", err)
	}
	defer enc.close()

	raw := append([]byte(nil), columnRetainedSemanticStreamV1BlockMagic...)
	raw = append(raw, bytes.Repeat([]byte(`{"kind":"commit","text":"hello bluesky minlz block"}`), 128)...)

	stored, err := enc.encodeWithRawLimit(raw, 0)
	if err != nil {
		t.Fatalf("encodeWithRawLimit: %v", err)
	}
	if !bytes.HasPrefix(stored, columnRetainedSemanticStreamV1BlockMinLZMagic) {
		t.Fatalf("stored block prefix=%q want %q", stored[:min(len(stored), 9)], columnRetainedSemanticStreamV1BlockMinLZMagic)
	}
	decoded, err := decodeColumnRetainedSemanticStreamV1StoredBlock(stored)
	if err != nil {
		t.Fatalf("decode valid MinLZ block: %v", err)
	}
	if !bytes.Equal(decoded, raw) {
		t.Fatalf("decoded MinLZ block mismatch")
	}

	// Corrupt cases must fail closed without OOM.
	var hugeHdr []byte
	hugeHdr = append(hugeHdr, columnRetainedSemanticStreamV1BlockMinLZMagic...)
	hugeHdr = binary.AppendUvarint(hugeHdr, uint64(len(raw)))
	hugeHdr = append(hugeHdr, 0x00)
	hugeHdr = binary.AppendUvarint(hugeHdr, 1<<30)

	// Valid MinLZ payload with mismatched declared raw length.
	mismatchPayload, err := minlz.Encode(nil, append(append([]byte(nil), raw...), "extra"...), minlz.LevelFastestSIMD)
	if err != nil {
		t.Fatalf("minlz.Encode: %v", err)
	}
	var mismatchBlock []byte
	mismatchBlock = append(mismatchBlock, columnRetainedSemanticStreamV1BlockMinLZMagic...)
	mismatchBlock = binary.AppendUvarint(mismatchBlock, uint64(len(raw)))
	mismatchBlock = append(mismatchBlock, mismatchPayload...)

	corruptCases := []struct {
		name  string
		block []byte
	}{
		{name: "truncated", block: append([]byte(nil), stored[:len(stored)/2]...)},
		{name: "corrupt_body", block: append(append([]byte(nil), stored[:len(columnRetainedSemanticStreamV1BlockMinLZMagic)+3]...), bytes.Repeat([]byte{0xff}, 32)...)},
		{name: "oom_varint_header", block: hugeHdr},
		{name: "decoded_len_mismatch", block: mismatchBlock},
	}
	for _, tc := range corruptCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := decodeColumnRetainedSemanticStreamV1StoredBlock(tc.block); err == nil {
				t.Fatalf("expected error for corrupt MinLZ retained block %s", tc.name)
			}
		})
	}
}

func TestTypedColumnAndSemanticStreamMinLZEndToEndReopenScanAndRace(t *testing.T) {
	const totalRows = 2500
	const batchRows = 1250
	ids, docs := makeBlueskyLikeDocs(totalRows)

	metaJSON := []byte(`{
		"name": "events_minlz",
		"options": {
			"document_format": "json",
			"data_root_storage_policy": "compressed",
			"index_state_storage_policy": "compressed",
			"column_store": {
				"enabled": true,
				"columns": [
					{"name": "event", "path": "commit.collection", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"},
					{"name": "did", "path": "did", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"},
					{"name": "kind", "path": "kind", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"},
					{"name": "operation", "path": "commit.operation", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"},
					{"name": "time_us", "path": "time_us", "value_type": "int64", "owner": "typed_column_part"}
				],
				"sort_key": [{"column": "time_us"}],
				"retained_payload": "non-column",
				"retained_payload_encoding": "semantic-stream-v1",
				"reconstruction": "retained-payload-and-columns",
				"profile_support": "benchmark-relaxed",
				"typed_column_compression": "minlz",
				"typed_column_section_compression": "minlz"
			}
		}
	}`)

	dir := t.TempDir()
	openCol := func() (*backenddb.DB, func() error, *Collection) {
		opts := treedb.OptionsFor(treedb.ProfileDurable, dir)
		opts.DisableBackgroundPrune = true
		opts.IndexOuterLeavesInValueLog = true
		opts.ValueLog.PointerThreshold = 1
		d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
		if err != nil {
			t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
		}
		mgr := NewCollectionManager(d)
		col, err := mgr.OpenCollection("events_minlz")
		if err != nil {
			var meta CollectionMeta
			if err := json.Unmarshal(metaJSON, &meta); err != nil {
				_ = cleanup()
				t.Fatalf("Unmarshal CollectionMeta: %v", err)
			}
			if _, err := mgr.CreateCollection(&meta); err != nil {
				_ = cleanup()
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err = mgr.OpenCollection("events_minlz")
			if err != nil {
				_ = cleanup()
				t.Fatalf("OpenCollection: %v", err)
			}
		}
		return d, cleanup, col
	}

	d, cleanup, col := openCol()
	for start := 0; start < totalRows; start += batchRows {
		end := min(start+batchRows, totalRows)
		if _, err := col.InsertBatch(ids[start:end], docs[start:end]); err != nil {
			_ = cleanup()
			t.Fatalf("InsertBatch[%d:%d]: %v", start, end, err)
		}
	}

	// Verify semantic-stream-v1 retained blocks on disk use crss1mlz\x00 magic.
	snap := d.AcquireSnapshot()
	catalog, err := col.catalogForSnapshot(snap)
	if err != nil {
		_ = snap.Close()
		_ = cleanup()
		t.Fatalf("catalogForSnapshot: %v", err)
	}
	it, err := collectionIteratorAtCatalogRoot(snap, catalog, collectionRetainedSemanticStreamRootName(catalog.meta.Name), nil, nil, false)
	if err != nil {
		_ = snap.Close()
		_ = cleanup()
		t.Fatalf("iterator: %v", err)
	}
	sawMinLZBlock := false
	for ; it.Valid(); it.Next() {
		if bytes.HasPrefix(it.Value(), columnRetainedSemanticStreamV1BlockMinLZMagic) {
			sawMinLZBlock = true
			break
		}
	}
	_ = it.Close()
	_ = snap.Close()
	if !sawMinLZBlock {
		_ = cleanup()
		t.Fatalf("expected at least one crss1mlz\\x00 semantic-stream-v1 retained block")
	}

	// Close and reopen to prove durable reopen with MinLZ typed columns + retained blocks.
	if err := cleanup(); err != nil {
		t.Fatalf("close before reopen: %v", err)
	}
	_, cleanup, col = openCol()
	defer func() {
		if err := cleanup(); err != nil {
			t.Fatalf("final cleanup: %v", err)
		}
	}()

	// Point reads (Collection.Get) + concurrent -race reads.
	sampleIndices := []int{0, 1, 17, 1024, 2047, 2048, totalRows - 1}
	for _, idx := range sampleIndices {
		got, err := col.Get(ids[idx])
		if err != nil {
			t.Fatalf("Get(row=%d): %v", idx, err)
		}
		assertJSONEqualSemanticStream(t, ids[idx], got, docs[idx])
	}

	// Full scan over collection after reopen.
	var scanned int
	truncated, err := col.ScanBorrowedDocumentsFunc(totalRows, func(rec BorrowedDocumentRecord) (bool, error) {
		scanned++
		return true, nil
	})
	if err != nil {
		t.Fatalf("ScanBorrowedDocumentsFunc: %v", err)
	}
	if truncated {
		t.Fatalf("ScanBorrowedDocumentsFunc unexpectedly truncated")
	}
	if scanned != totalRows {
		t.Fatalf("ScanBorrowedDocumentsFunc count=%d want %d", scanned, totalRows)
	}

	// Prepared typed-column predicate scan and aggregate on persisted MinLZ int64
	// column must execute directly over typed_column_part without layout fallback.
	const (
		rangeLow  = int64(1725500000000000) + 100*1000
		rangeHigh = int64(1725500000000000) + 600*1000
	)
	var wantRangeCount int64
	var wantRangeSum int64
	for i := 0; i < totalRows; i++ {
		ts := int64(1725500000000000) + int64((i^0x3f))*1000
		if ts >= rangeLow && ts <= rangeHigh {
			wantRangeCount++
			wantRangeSum += ts
		}
	}
	predRes, err := col.RunTypedColumnInt64PredicateScan(TypedColumnInt64PredicateScanRequest{
		Column: "time_us",
		Kind:   TypedColumnInt64PredicateRange,
		Low:    rangeLow,
		High:   rangeHigh,
	})
	if err != nil {
		t.Fatalf("RunTypedColumnInt64PredicateScan(minlz): %v", err)
	}
	if predRes.Diagnostics.Fallback {
		t.Fatalf("RunTypedColumnInt64PredicateScan(minlz) unexpectedly fell back: reason=%q", predRes.Diagnostics.FallbackReason)
	}
	if predRes.Diagnostics.DirectTypedColumnAssetReads == 0 {
		t.Fatalf("RunTypedColumnInt64PredicateScan(minlz) expected direct typed-column asset reads")
	}
	if predRes.Diagnostics.FastDecodeUnsupportedPlans != 0 || predRes.Diagnostics.CertificationFailures != 0 {
		t.Fatalf("RunTypedColumnInt64PredicateScan(minlz) unexpected layout/cert failure: unsupported=%d cert_failures=%d reason=%q",
			predRes.Diagnostics.FastDecodeUnsupportedPlans, predRes.Diagnostics.CertificationFailures, predRes.Diagnostics.CertificationFailureReason)
	}
	if int64(len(predRes.Rows)) != wantRangeCount {
		t.Fatalf("RunTypedColumnInt64PredicateScan(minlz) rows=%d want %d", len(predRes.Rows), wantRangeCount)
	}

	aggRes, err := col.RunTypedColumnInt64PredicateAggregate(TypedColumnInt64PredicateAggregateRequest{
		Column:     "time_us",
		Kind:       TypedColumnInt64PredicateRange,
		Low:        rangeLow,
		High:       rangeHigh,
		Expression: TypedColumnInt64AggregateIdentity,
	})
	if err != nil {
		t.Fatalf("RunTypedColumnInt64PredicateAggregate(minlz): %v", err)
	}
	if aggRes.Diagnostics.Fallback {
		t.Fatalf("RunTypedColumnInt64PredicateAggregate(minlz) unexpectedly fell back: reason=%q", aggRes.Diagnostics.FallbackReason)
	}
	if aggRes.Diagnostics.DirectTypedColumnAssetReads == 0 {
		t.Fatalf("RunTypedColumnInt64PredicateAggregate(minlz) expected direct typed-column asset reads")
	}
	if aggRes.Diagnostics.FastDecodeUnsupportedPlans != 0 || aggRes.Diagnostics.CertificationFailures != 0 {
		t.Fatalf("RunTypedColumnInt64PredicateAggregate(minlz) unexpected layout/cert failure: unsupported=%d cert_failures=%d reason=%q",
			aggRes.Diagnostics.FastDecodeUnsupportedPlans, aggRes.Diagnostics.CertificationFailures, aggRes.Diagnostics.CertificationFailureReason)
	}
	if aggRes.Count != wantRangeCount || aggRes.Sum != wantRangeSum {
		t.Fatalf("RunTypedColumnInt64PredicateAggregate(minlz) count=%d sum=%d want count=%d sum=%d",
			aggRes.Count, aggRes.Sum, wantRangeCount, wantRangeSum)
	}

	// Concurrent point reads under -race.
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for worker := 0; worker < 8; worker++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 64; i++ {
				idx := (id*97 + i*31) % totalRows
				got, err := col.Get(ids[idx])
				if err != nil {
					errCh <- err
					return
				}
				if len(got) == 0 {
					errCh <- fmt.Errorf("worker %d: Get(row %d) returned empty document", id, idx)
					return
				}
			}
		}(worker)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatalf("concurrent Get failed: %v", err)
		}
	}
}
