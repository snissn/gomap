package collections

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/snissn/compress/zstd"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/remotecolumn"
	"github.com/snissn/gomap/TreeDB/page"
)

func makeSequentialHex40RowsV10(count int, deleted bool) []columnDeclaredRow {
	rows := make([]columnDeclaredRow, count)
	for i := 0; i < count; i++ {
		rows[i] = columnDeclaredRow{
			ID:      []byte(fmt.Sprintf("%040x", i+1)),
			Deleted: deleted,
		}
	}
	return rows
}

func makeIncompressibleFixedRowsV10(count, width int) []columnDeclaredRow {
	rows := make([]columnDeclaredRow, count)
	var seed [8]byte
	for i := 0; i < count; i++ {
		binary.LittleEndian.PutUint64(seed[:], uint64(i+1))
		sum := sha256.Sum256(seed[:])
		id := make([]byte, width)
		for off := 0; off < width; off += len(sum) {
			copy(id[off:], sum[:])
			sum = sha256.Sum256(sum[:])
		}
		rows[i] = columnDeclaredRow{ID: id}
	}
	return rows
}

func TestColumnPhysicalAssetFixedIDBlocksZSTDV10_SequentialHexRoundTrip(t *testing.T) {
	cfg := testColumnPhysicalRowReaderFixedIDConfigV7(t)
	const rowCount = 30000 // spans 4 blocks: 8192, 8192, 8192, 5424

	for _, tc := range []struct {
		name      string
		operation ColumnPublishOperation
		deleted   bool
	}{
		{name: "insert", operation: ColumnPublishOperationInsert, deleted: false},
		{name: "delete", operation: ColumnPublishOperationDelete, deleted: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rows := makeSequentialHex40RowsV10(rowCount, tc.deleted)
			input := columnPhysicalAssetEncodeInput{
				Collection:        "events",
				Namespace:         cfg.AssetManager.Namespace,
				Generation:        11,
				PartID:            2,
				AppliedCommandLSN: 505,
				Operation:         tc.operation,
				SchemaHash:        cfg.SchemaHash,
				Columns:           cfg.Columns,
				Rows:              rows,
			}

			encoded, summary, err := encodeColumnPhysicalAsset(input)
			if err != nil {
				t.Fatalf("encodeColumnPhysicalAsset: %v", err)
			}
			if summary.RowCount != rowCount || summary.ColumnCount != 0 || summary.PayloadBytes != int64(len(encoded)) {
				t.Fatalf("unexpected summary=%+v len=%d", summary, len(encoded))
			}

			rawIDBytes := int64(rowCount * 40)
			if int64(len(encoded))*15 >= rawIDBytes {
				t.Fatalf("expected >15x compression vs raw fixed_id: encoded=%d raw_ids=%d ratio=%.2fx", len(encoded), rawIDBytes, float64(rawIDBytes)/float64(len(encoded)))
			}

			bound, err := columnPhysicalAssetEncodedUpperBound(input)
			if err != nil {
				t.Fatalf("columnPhysicalAssetEncodedUpperBound: %v", err)
			}
			if int64(len(encoded)) > bound {
				t.Fatalf("encoded=%d exceeds upper bound=%d", len(encoded), bound)
			}

			ref := ColumnAssetRef{
				Kind:       ColumnAssetKindTCS1PartImage,
				Namespace:  cfg.AssetManager.Namespace,
				Generation: 11,
				PartID:     2,
				FileID:     1,
				Length:     int64(len(encoded)),
				Checksum:   page.Checksum(encoded),
			}
			header, version, rowsOffset, err := parseColumnPhysicalAssetScanHeader(encoded, ref, "events", cfg, tc.operation)
			if err != nil {
				t.Fatalf("parseColumnPhysicalAssetScanHeader: %v", err)
			}
			if version != columnPhysicalAssetVersionV10 || header.RowCount != rowCount || header.ColumnCount != 0 {
				t.Fatalf("version=%d header=%+v want V10 zero-column %d rows", version, header, rowCount)
			}

			cur := manifestCursor{raw: encoded, pos: rowsOffset}
			if encName := cur.string(); encName != columnPhysicalAssetRowEncodingFixedIDBlocksZSTD {
				t.Fatalf("rowEncoding=%q want %q", encName, columnPhysicalAssetRowEncodingFixedIDBlocksZSTD)
			}
			blockMeta, truncated, err := parseColumnPhysicalAssetFixedIDBlocksMeta(&cur, rowCount, int64(len(encoded)))
			if err != nil || truncated {
				t.Fatalf("parseColumnPhysicalAssetFixedIDBlocksMeta: truncated=%v err=%v", truncated, err)
			}
			if blockMeta.IDWidth != 40 || blockMeta.BlockRows != columnPhysicalAssetFixedIDBlockRows || blockMeta.BlockCount != 4 {
				t.Fatalf("unexpected blockMeta=%+v want width=40 blockRows=%d blockCount=4", blockMeta, columnPhysicalAssetFixedIDBlockRows)
			}

			// 1. decodeColumnPhysicalAsset parity.
			decoded, err := decodeColumnPhysicalAsset(encoded)
			if err != nil {
				t.Fatalf("decodeColumnPhysicalAsset: %v", err)
			}
			if len(decoded.Rows) != rowCount {
				t.Fatalf("decoded rows=%d want %d", len(decoded.Rows), rowCount)
			}
			for i, row := range decoded.Rows {
				if !bytes.Equal(row.ID, rows[i].ID) || row.Deleted != tc.deleted || len(row.Values) != 0 {
					t.Fatalf("decoded row[%d]=%+v want id=%q deleted=%v", i, row, rows[i].ID, tc.deleted)
				}
			}

			// 2. Prepared image finalize parity.
			prepared, err := encodePreparedColumnRowAssetImage(input)
			if err != nil {
				t.Fatalf("encodePreparedColumnRowAssetImage: %v", err)
			}
			finalized, finalSummary, err := prepared.finalize(99, 7, 777)
			if err != nil {
				t.Fatalf("prepared.finalize: %v", err)
			}
			if finalSummary.RowCount != rowCount || finalSummary.PayloadBytes != int64(len(finalized)) {
				t.Fatalf("finalSummary=%+v len=%d", finalSummary, len(finalized))
			}
			finalDecoded, err := decodeColumnPhysicalAsset(finalized)
			if err != nil {
				t.Fatalf("decode finalized V10: %v", err)
			}
			if finalDecoded.Header.Generation != 99 || finalDecoded.Header.PartID != 7 || finalDecoded.Header.AppliedCommandLSN != 777 {
				t.Fatalf("finalized header=%+v want gen=99 part=7 lsn=777", finalDecoded.Header)
			}
			for _, idx := range []int{0, 1, 8191, 8192, 16383, 16384, 24575, 24576, rowCount - 1} {
				if !bytes.Equal(finalDecoded.Rows[idx].ID, rows[idx].ID) || finalDecoded.Rows[idx].Deleted != tc.deleted {
					t.Fatalf("finalized row[%d]=%+v want id=%q deleted=%v", idx, finalDecoded.Rows[idx], rows[idx].ID, tc.deleted)
				}
			}

			// 3. scanColumnPhysicalAssetRows parity.
			projection, err := newColumnPhysicalScanProjection(*cfg, nil)
			if err != nil {
				t.Fatalf("newColumnPhysicalScanProjection: %v", err)
			}
			seen := 0
			scanSummary, err := scanColumnPhysicalAssetRowsWithManifestOperation(encoded, ref, "events", cfg, projection, tc.operation, func(row columnPhysicalScanRowView) error {
				if row.RowIndex != seen {
					return fmt.Errorf("row index=%d want %d", row.RowIndex, seen)
				}
				if !bytes.Equal(row.ID, rows[seen].ID) || row.Deleted != tc.deleted || len(row.Values) != 0 {
					return fmt.Errorf("scan row[%d]=%q deleted=%v want %q deleted=%v", seen, row.ID, row.Deleted, rows[seen].ID, tc.deleted)
				}
				seen++
				return nil
			})
			if err != nil {
				t.Fatalf("scanColumnPhysicalAssetRowsWithManifestOperation: %v", err)
			}
			wantDeleted := 0
			if tc.deleted {
				wantDeleted = rowCount
			}
			if seen != rowCount || scanSummary.rows != rowCount || scanSummary.deleted != wantDeleted {
				t.Fatalf("scan seen=%d summary=%+v want rows=%d deleted=%d", seen, scanSummary, rowCount, wantDeleted)
			}

			// 4. columnPhysicalRowReader random point reads across all 4 blocks.
			root := backenddb.ColumnAssetRootDirPath(t.TempDir())
			appender, err := newNextColumnPhysicalAssetSegmentAppender(root, *cfg)
			if err != nil {
				t.Fatalf("newNextColumnPhysicalAssetSegmentAppender: %v", err)
			}
			writtenRef, err := appender.append(encoded, 11, 2)
			if err != nil {
				_ = cleanupColumnAssetRewriteOpenAppender(appender)
				t.Fatalf("appender.append: %v", err)
			}
			if err := appender.close(); err != nil {
				t.Fatalf("appender.close: %v", err)
			}
			view := columnPhysicalRowReaderViewForTestV1(root, cfg, writtenRef)
			view.AssetRefs[0].Reason = tc.operation
			reader, err := newColumnPhysicalRowReaderFromSnapshotView(view, columnPhysicalRowReaderOptions{
				RequireInsertOnly: !tc.deleted,
			})
			if err != nil {
				t.Fatalf("newColumnPhysicalRowReaderFromSnapshotView: %v", err)
			}
			defer func() { _ = reader.Close() }()
			if reader.RowCount() != rowCount {
				t.Fatalf("reader.RowCount=%d want %d", reader.RowCount(), rowCount)
			}
			var scratch columnPhysicalRowReaderScratch
			sampleOrdinals := []int{rowCount - 1, 0, 8192, 8191, 24576, 16383, 16384, 24575, 12345, 42}
			for _, ord := range sampleOrdinals {
				row, err := reader.FetchRow(ord, &scratch)
				if err != nil {
					t.Fatalf("FetchRow(%d): %v", ord, err)
				}
				if !bytes.Equal(row.ID, rows[ord].ID) || row.Ordinal != ord || row.RowIndex != ord || row.Deleted != tc.deleted || len(row.Values) != 0 {
					t.Fatalf("FetchRow(%d)=%+v id=%q want %q deleted=%v", ord, row, row.ID, rows[ord].ID, tc.deleted)
				}
			}
			batchIdx := 0
			if err := reader.FetchBatch(sampleOrdinals, &scratch, func(row columnPhysicalRowReaderRow) error {
				wantOrd := sampleOrdinals[batchIdx]
				batchIdx++
				if !bytes.Equal(row.ID, rows[wantOrd].ID) || row.RowIndex != wantOrd || row.Deleted != tc.deleted {
					return fmt.Errorf("batch[%d] ord=%d id=%q want %q", batchIdx-1, wantOrd, row.ID, rows[wantOrd].ID)
				}
				return nil
			}); err != nil {
				t.Fatalf("FetchBatch: %v", err)
			}

			// Sequential FetchRow loop across all 4 blocks must decompress each block once.
			var seqScratch columnPhysicalRowReaderScratch
			for _, ord := range []int{0, 1, 2, 100, 8191, 8192, 8193, 16383, 16384, 16385, 24575, 24576, 24577, rowCount - 1} {
				row, err := reader.FetchRow(ord, &seqScratch)
				if err != nil {
					t.Fatalf("sequential FetchRow(%d): %v", ord, err)
				}
				if !bytes.Equal(row.ID, rows[ord].ID) {
					t.Fatalf("sequential FetchRow(%d) id=%q want %q", ord, row.ID, rows[ord].ID)
				}
			}
			if seqScratch.fixedIDBlockCache.decodes != 4 {
				t.Fatalf("sequential FetchRow across 4 blocks decoded %d blocks, want 4", seqScratch.fixedIDBlockCache.decodes)
			}

			// 5. Payload byte accounting parity.
			acct, err := columnStoreRowAssetPayloadAccounting(encoded, ref, "events", *cfg, tc.operation, false)
			if err != nil {
				t.Fatalf("columnStoreRowAssetPayloadAccounting: %v", err)
			}
			if acct.Rows != rowCount || acct.DeletedRows != wantDeleted {
				t.Fatalf("acct rows=%d deleted=%d want %d/%d", acct.Rows, acct.DeletedRows, rowCount, wantDeleted)
			}
			if acct.RowIDValueBytes != rawIDBytes {
				t.Fatalf("acct.RowIDValueBytes=%d want %d", acct.RowIDValueBytes, rawIDBytes)
			}
			if acct.RowIDStoredBytes <= 0 || acct.RowIDStoredBytes*15 >= rawIDBytes {
				t.Fatalf("acct.RowIDStoredBytes=%d expected >15x compression vs %d", acct.RowIDStoredBytes, rawIDBytes)
			}
			if acct.RowEncodingHeaderBytes <= 0 {
				t.Fatalf("acct.RowEncodingHeaderBytes=%d want >0", acct.RowEncodingHeaderBytes)
			}
			categoryBytes := acct.FormatHeaderBytes +
				acct.ColumnMetadataBytes +
				acct.RowEncodingHeaderBytes +
				acct.RowIDStoredBytes +
				acct.RowDeletedFlagBytes +
				acct.RowValueHeaderBytes +
				acct.RowValuePayloadBytes
			if categoryBytes != acct.TotalStoredBytes || acct.TotalStoredBytes != int64(len(encoded)) {
				t.Fatalf("categoryBytes=%d TotalStoredBytes=%d len=%d", categoryBytes, acct.TotalStoredBytes, len(encoded))
			}
		})
	}
}

func TestColumnPhysicalAssetFixedIDBlocksZSTDV10_IncompressibleFallbackToV7(t *testing.T) {
	cfg := testColumnPhysicalRowReaderFixedIDConfigV7(t)

	// Random incompressible 32-byte IDs must fall back cleanly to V7 fixed_id.
	randomRows := makeIncompressibleFixedRowsV10(4096, 32)
	encoded, _, err := encodeColumnPhysicalAsset(columnPhysicalAssetEncodeInput{
		Collection:        "events",
		Namespace:         cfg.AssetManager.Namespace,
		Generation:        12,
		PartID:            1,
		AppliedCommandLSN: 601,
		Operation:         ColumnPublishOperationInsert,
		SchemaHash:        cfg.SchemaHash,
		Columns:           cfg.Columns,
		Rows:              randomRows,
	})
	if err != nil {
		t.Fatalf("encode incompressible: %v", err)
	}
	ref := ColumnAssetRef{
		Kind:       ColumnAssetKindTCS1PartImage,
		Namespace:  cfg.AssetManager.Namespace,
		Generation: 12,
		PartID:     1,
		FileID:     1,
		Length:     int64(len(encoded)),
		Checksum:   page.Checksum(encoded),
	}
	_, version, _, err := parseColumnPhysicalAssetScanHeader(encoded, ref, "events", cfg, ColumnPublishOperationInsert)
	if err != nil {
		t.Fatalf("parseColumnPhysicalAssetScanHeader incompressible: %v", err)
	}
	if version != columnPhysicalAssetVersionV7 {
		t.Fatalf("incompressible version=%d want V7 (%d)", version, columnPhysicalAssetVersionV7)
	}
	decoded, err := decodeColumnPhysicalAsset(encoded)
	if err != nil {
		t.Fatalf("decode incompressible V7: %v", err)
	}
	for i := range randomRows {
		if !bytes.Equal(decoded.Rows[i].ID, randomRows[i].ID) {
			t.Fatalf("incompressible row[%d] mismatch", i)
		}
	}

	// Small-but-compressible single-block part (<8192 rows) emits V10 with BlockRows=RowCount, BlockCount=1.
	smallRows := makeSequentialHex40RowsV10(500, false)
	smallEnc, _, err := encodeColumnPhysicalAsset(columnPhysicalAssetEncodeInput{
		Collection:        "events",
		Namespace:         cfg.AssetManager.Namespace,
		Generation:        12,
		PartID:            2,
		AppliedCommandLSN: 602,
		Operation:         ColumnPublishOperationInsert,
		SchemaHash:        cfg.SchemaHash,
		Columns:           cfg.Columns,
		Rows:              smallRows,
	})
	if err != nil {
		t.Fatalf("encode small compressible: %v", err)
	}
	smallRef := ref
	smallRef.PartID = 2
	smallRef.Length = int64(len(smallEnc))
	smallRef.Checksum = page.Checksum(smallEnc)
	_, smallVer, rowsOffset, err := parseColumnPhysicalAssetScanHeader(smallEnc, smallRef, "events", cfg, ColumnPublishOperationInsert)
	if err != nil {
		t.Fatalf("parse small compressible: %v", err)
	}
	if smallVer != columnPhysicalAssetVersionV10 {
		t.Fatalf("small compressible version=%d want V10", smallVer)
	}
	cur := manifestCursor{raw: smallEnc, pos: rowsOffset}
	_ = cur.string()
	meta, _, err := parseColumnPhysicalAssetFixedIDBlocksMeta(&cur, len(smallRows), int64(len(smallEnc)))
	if err != nil {
		t.Fatalf("parse small block meta: %v", err)
	}
	if meta.BlockRows != 500 || meta.BlockCount != 1 {
		t.Fatalf("small block meta=%+v want BlockRows=500 BlockCount=1", meta)
	}
}

type trackingRemoteReaderAtV10 struct {
	data  []byte
	reads atomic.Int64
	bytes atomic.Int64
}

func (r *trackingRemoteReaderAtV10) ReadAt(p []byte, off int64) (int, error) {
	n, err := bytes.NewReader(r.data).ReadAt(p, off)
	r.reads.Add(1)
	r.bytes.Add(int64(n))
	return n, err
}

func TestColumnPhysicalAssetFixedIDBlocksZSTDV10_RemotePointReadBlockGranular(t *testing.T) {
	cfg := testColumnPhysicalRowReaderFixedIDConfigV7(t)
	const rowCount = 65536 // 8 full 8192-row blocks -> total compressed size >> 4 KiB prefix
	rows := makeSequentialHex40RowsV10(rowCount, false)

	encoded, _, err := encodeColumnPhysicalAsset(columnPhysicalAssetEncodeInput{
		Collection:        "events",
		Namespace:         cfg.AssetManager.Namespace,
		Generation:        21,
		PartID:            1,
		AppliedCommandLSN: 900,
		Operation:         ColumnPublishOperationInsert,
		SchemaHash:        cfg.SchemaHash,
		Columns:           cfg.Columns,
		Rows:              rows,
	})
	if err != nil {
		t.Fatalf("encodeColumnPhysicalAsset: %v", err)
	}
	if len(encoded) <= remotePointRowHeaderPrefixBytes {
		t.Fatalf("expected encoded asset len=%d > prefix=%d to exercise separate block range read", len(encoded), remotePointRowHeaderPrefixBytes)
	}

	root := backenddb.ColumnAssetRootDirPath(t.TempDir())
	readCache, err := newColumnPhysicalAssetReadCache(root, cfg.AssetManager.Namespace)
	if err != nil {
		t.Fatalf("newColumnPhysicalAssetReadCache: %v", err)
	}
	defer func() { _ = readCache.close() }()

	segmentPath := filepath.Join(readCache.segmentDir, columnAssetSegmentFileName(1))
	tracker := &trackingRemoteReaderAtV10{data: encoded}
	unreg := remotecolumn.Register(segmentPath, int64(len(encoded)), tracker, nil)
	defer unreg()

	ref := ColumnAssetRef{
		Kind:       ColumnAssetKindTCS1PartImage,
		Namespace:  cfg.AssetManager.Namespace,
		Generation: 21,
		PartID:     1,
		FileID:     1,
		Offset:     0,
		Length:     int64(len(encoded)),
		Checksum:   page.Checksum(encoded),
	}
	if !readCache.isRemoteRef(ref) {
		t.Fatalf("expected ref to be registered as remote at %s", segmentPath)
	}
	assetRef := columnManifestAssetRefForScan{
		Ref:    ref,
		Reason: ColumnPublishOperationInsert,
		Role:   ColumnManifestPartRoleBase,
		Rows:   rowCount,
	}
	col := &Collection{}
	rv := &CollectionReadView{
		collection:        col,
		rowAssetReadCache: &readCache,
	}
	view := columnPhysicalRowReaderViewForTestV1(root, cfg, ref)

	var scratch columnPhysicalRowReaderScratch
	var stats DocumentMaterializationStats

	// First point read: fetches 4 KiB header prefix + single compressed block for row 60000 (block 7).
	rowIdx := 60000
	got, handled, err := rv.fetchRemotePointRowUnresolved(view, assetRef, DocumentRowRef{
		DocumentID:        rows[rowIdx].ID,
		Generation:        21,
		PartID:            1,
		RowIndex:          rowIdx,
		AppliedCommandLSN: 900,
	}, &scratch, &stats)
	if err != nil || !handled {
		t.Fatalf("first fetchRemotePointRowUnresolved: handled=%v err=%v", handled, err)
	}
	if !bytes.Equal(got.ID, rows[rowIdx].ID) || got.RowIndex != rowIdx || got.Deleted {
		t.Fatalf("first remote point row mismatch: got id=%q rowIdx=%d deleted=%v", got.ID, got.RowIndex, got.Deleted)
	}
	if tracker.bytes.Load() >= int64(len(encoded)) {
		t.Fatalf("first remote point read fetched %d bytes >= full asset len=%d", tracker.bytes.Load(), len(encoded))
	}

	// Second point read (header now cached): must read ONLY 1 single compressed block!
	tracker.reads.Store(0)
	tracker.bytes.Store(0)
	rowIdx2 := 3*columnPhysicalAssetFixedIDBlockRows + 123
	got2, handled2, err := rv.fetchRemotePointRowUnresolved(view, assetRef, DocumentRowRef{
		DocumentID:        rows[rowIdx2].ID,
		Generation:        21,
		PartID:            1,
		RowIndex:          rowIdx2,
		AppliedCommandLSN: 900,
	}, &scratch, &stats)
	if err != nil || !handled2 {
		t.Fatalf("second fetchRemotePointRowUnresolved: handled=%v err=%v", handled2, err)
	}
	if !bytes.Equal(got2.ID, rows[rowIdx2].ID) || got2.RowIndex != rowIdx2 {
		t.Fatalf("second remote point row mismatch: got id=%q rowIdx=%d", got2.ID, got2.RowIndex)
	}
	if tracker.reads.Load() != 1 {
		t.Fatalf("cached-header remote point read issued %d reads, want 1", tracker.reads.Load())
	}
	if tracker.bytes.Load() >= int64(len(encoded))/4 {
		t.Fatalf("cached-header remote point read fetched %d bytes, expected single block << full asset %d", tracker.bytes.Load(), len(encoded))
	}

	// Consecutive remote point read in the same block must reuse decoded block cache (0 reads, 0 decodes).
	decodesBefore := scratch.fixedIDBlockCache.decodes
	rowIdx3 := 3*columnPhysicalAssetFixedIDBlockRows + 456
	got3, handled3, err := rv.fetchRemotePointRowUnresolved(view, assetRef, DocumentRowRef{
		DocumentID:        rows[rowIdx3].ID,
		Generation:        21,
		PartID:            1,
		RowIndex:          rowIdx3,
		AppliedCommandLSN: 900,
	}, &scratch, &stats)
	if err != nil || !handled3 {
		t.Fatalf("same-block remote point read: handled=%v err=%v", handled3, err)
	}
	if !bytes.Equal(got3.ID, rows[rowIdx3].ID) || got3.RowIndex != rowIdx3 {
		t.Fatalf("same-block remote point row mismatch: got id=%q rowIdx=%d", got3.ID, got3.RowIndex)
	}
	if tracker.reads.Load() != 1 || scratch.fixedIDBlockCache.decodes != decodesBefore {
		t.Fatalf("same-block remote point read issued reads=%d (want 1) decodes=%d (want %d)", tracker.reads.Load(), scratch.fixedIDBlockCache.decodes, decodesBefore)
	}

	// Large-directory remote asset (> 4 KiB BlockEndOffsets directory): verify exact directory fetch + block read.
	largeDirRaw := buildSyntheticV10AssetForTest(t, cfg.AssetManager.Namespace, cfg.SchemaHash, 22, 1, ColumnPublishOperationInsert, 600, 1, 40)
	segPath2 := filepath.Join(readCache.segmentDir, columnAssetSegmentFileName(2))
	tracker2 := &trackingRemoteReaderAtV10{data: largeDirRaw}
	unreg2 := remotecolumn.Register(segPath2, int64(len(largeDirRaw)), tracker2, nil)
	defer unreg2()

	ref2 := ColumnAssetRef{
		Kind:       ColumnAssetKindTCS1PartImage,
		Namespace:  cfg.AssetManager.Namespace,
		Generation: 22,
		PartID:     1,
		FileID:     2,
		Offset:     0,
		Length:     int64(len(largeDirRaw)),
		Checksum:   page.Checksum(largeDirRaw),
	}
	assetRef2 := columnManifestAssetRefForScan{
		Ref:    ref2,
		Reason: ColumnPublishOperationInsert,
		Role:   ColumnManifestPartRoleBase,
		Rows:   600,
	}
	view2 := columnPhysicalRowReaderViewForTestV1(root, cfg, ref2)
	wantID := []byte(fmt.Sprintf("%040x", 550+1))
	gotLarge, handledLarge, err := rv.fetchRemotePointRowUnresolved(view2, assetRef2, DocumentRowRef{
		DocumentID:        wantID,
		Generation:        22,
		PartID:            1,
		RowIndex:          550,
		AppliedCommandLSN: 100,
	}, &scratch, &stats)
	if err != nil || !handledLarge {
		t.Fatalf("large-directory fetchRemotePointRowUnresolved: handled=%v err=%v", handledLarge, err)
	}
	if !bytes.Equal(gotLarge.ID, wantID) {
		t.Fatalf("large-directory remote id=%q want %q", gotLarge.ID, wantID)
	}
}

func TestColumnPhysicalAssetFixedIDBlocksZSTDV10_CompactMergeFastPath(t *testing.T) {
	// 18 insert-only batches x 1,500 rows = 27,000 rows with 40-byte sequential hex IDs.
	// Exceeds DefaultTypedStorageCompactPartThreshold (16), so CompactStorage merges
	// all 18 V10 parts through materializeInsertOnlySingleAssetRows into 1 merged V10 part
	// spanning 4 blocks (8192, 8192, 8192, 2424).
	const (
		numBatches   = 18
		rowsPerBatch = 1500
		totalRows    = numBatches * rowsPerBatch
	)
	batches := make([][]columnPhysicalJSONBenchParityEventP0, numBatches)
	for b := 0; b < numBatches; b++ {
		batch := make([]columnPhysicalJSONBenchParityEventP0, rowsPerBatch)
		for r := 0; r < rowsPerBatch; r++ {
			idx := b*rowsPerBatch + r + 1
			batch[r] = columnPhysicalJSONBenchParityEventP0{
				ID:         fmt.Sprintf("%040x", idx),
				Kind:       "commit",
				Operation:  "create",
				Collection: "app.bsky.feed.post",
				Did:        fmt.Sprintf("did:plc:user%04d", idx%32),
				TimeUS:     int64(1732200000000000 + idx*1000),
			}
		}
		batches[b] = batch
	}

	dir, d, col, closeFn := openTypedColumnLatestVisibleFixture1953(t, typedColumnQ2ClickHouseSortKey1950(), batches)
	defer func() {
		if closeFn != nil {
			closeFn()
		}
	}()

	// Verify initial parts emitted TCPA V10.
	viewBefore, closeBefore, err := col.prepareColumnPhysicalScanSnapshotView()
	if err != nil {
		t.Fatalf("prepareColumnPhysicalScanSnapshotView before compact: %v", err)
	}
	if len(viewBefore.AssetRefs) != numBatches {
		closeBefore()
		t.Fatalf("initial asset refs=%d want %d", len(viewBefore.AssetRefs), numBatches)
	}
	rcBefore, err := newColumnPhysicalAssetReadCache(viewBefore.ColumnAssetRootDir, viewBefore.AssetNamespace)
	if err != nil {
		closeBefore()
		t.Fatalf("newColumnPhysicalAssetReadCache before: %v", err)
	}
	rawFirst, err := rcBefore.read(viewBefore.AssetRefs[0].Ref, nil)
	_ = rcBefore.close()
	if err != nil {
		closeBefore()
		t.Fatalf("read initial TCPA asset: %v", err)
	}
	_, verBefore, _, err := parseColumnPhysicalAssetScanHeader(rawFirst, viewBefore.AssetRefs[0].Ref, viewBefore.CollectionName, &viewBefore.Config, viewBefore.AssetRefs[0].Reason)
	closeBefore()
	if err != nil {
		t.Fatalf("parse initial TCPA header: %v", err)
	}
	if verBefore != columnPhysicalAssetVersionV10 {
		t.Fatalf("initial TCPA version=%d want V10 (%d)", verBefore, columnPhysicalAssetVersionV10)
	}

	// CompactStorage triggers insert-only part compaction (materializeInsertOnlySingleAssetRows).
	if _, err := col.CompactStorage(context.Background(), CompactStorageOptions{}); err != nil {
		t.Fatalf("CompactStorage: %v", err)
	}

	verifyMergedV10 := func(stage string, target *Collection) {
		t.Helper()
		viewAfter, closeAfter, err := target.prepareColumnPhysicalScanSnapshotView()
		if err != nil {
			t.Fatalf("%s: prepareColumnPhysicalScanSnapshotView: %v", stage, err)
		}
		defer closeAfter()
		if len(viewAfter.AssetRefs) != 1 {
			t.Fatalf("%s: merged asset refs=%d want 1", stage, len(viewAfter.AssetRefs))
		}
		rcAfter, err := newColumnPhysicalAssetReadCache(viewAfter.ColumnAssetRootDir, viewAfter.AssetNamespace)
		if err != nil {
			t.Fatalf("%s: newColumnPhysicalAssetReadCache: %v", stage, err)
		}
		defer func() { _ = rcAfter.close() }()
		rawMerged, err := rcAfter.read(viewAfter.AssetRefs[0].Ref, nil)
		if err != nil {
			t.Fatalf("%s: read merged TCPA asset: %v", stage, err)
		}
		hdrAfter, verAfter, rowsOffAfter, err := parseColumnPhysicalAssetScanHeader(rawMerged, viewAfter.AssetRefs[0].Ref, viewAfter.CollectionName, &viewAfter.Config, viewAfter.AssetRefs[0].Reason)
		if err != nil {
			t.Fatalf("%s: parse merged TCPA header: %v", stage, err)
		}
		if verAfter != columnPhysicalAssetVersionV10 || hdrAfter.RowCount != totalRows {
			t.Fatalf("%s: merged TCPA version=%d rows=%d want V10 / %d", stage, verAfter, hdrAfter.RowCount, totalRows)
		}
		curAfter := manifestCursor{raw: rawMerged, pos: rowsOffAfter}
		if encName := curAfter.string(); encName != columnPhysicalAssetRowEncodingFixedIDBlocksZSTD {
			t.Fatalf("%s: merged rowEncoding=%q want %q", stage, encName, columnPhysicalAssetRowEncodingFixedIDBlocksZSTD)
		}
		metaAfter, _, err := parseColumnPhysicalAssetFixedIDBlocksMeta(&curAfter, totalRows, int64(len(rawMerged)))
		if err != nil {
			t.Fatalf("%s: parse merged block meta: %v", stage, err)
		}
		if metaAfter.BlockRows != columnPhysicalAssetFixedIDBlockRows || metaAfter.BlockCount != 4 {
			t.Fatalf("%s: merged block meta=%+v want BlockRows=%d BlockCount=4", stage, metaAfter, columnPhysicalAssetFixedIDBlockRows)
		}
		if int64(len(rawMerged))*15 >= int64(totalRows*40) {
			t.Fatalf("%s: merged V10 len=%d expected >15x compression vs raw %d", stage, len(rawMerged), totalRows*40)
		}

		// Verify point lookups across all 4 blocks of the merged V10 asset.
		for _, idx := range []int{1, 2, 8192, 8193, 16384, 16385, 24576, 24577, totalRows} {
			id := fmt.Sprintf("%040x", idx)
			doc, err := target.Get([]byte(id))
			if err != nil {
				t.Fatalf("%s: col.Get(%s): %v", stage, id, err)
			}
			wantTimeUS := fmt.Sprintf(`"time_us":%d`, int64(1732200000000000+idx*1000))
			wantDid := fmt.Sprintf(`"did":"did:plc:user%04d"`, idx%32)
			if !bytes.Contains(doc, []byte(wantTimeUS)) || !bytes.Contains(doc, []byte(wantDid)) {
				t.Fatalf("%s: col.Get(%s) returned doc=%s want %s and %s", stage, id, string(doc), wantTimeUS, wantDid)
			}
		}
	}

	verifyMergedV10("pre-reopen", col)

	// Checkpoint, close, and reopen the database to verify durable V10 recovery
	// without relying on prior in-memory collection state.
	d, col, closeFn = checkpointAndReopenTypedColumnLatestVisibleFixture1953(t, dir, d, closeFn)
	verifyMergedV10("post-reopen", col)

	// Verify a full physical scan over the reopened V10 asset visits all rows.
	scannedRows := 0
	if _, err := col.scanColumnPhysicalRows(columnPhysicalScanRequest{
		Visitor: func(row columnPhysicalScanRowView) error {
			if len(row.ID) != 40 || row.Deleted {
				return fmt.Errorf("unexpected reopened scan row[%d] id_len=%d deleted=%v", scannedRows, len(row.ID), row.Deleted)
			}
			scannedRows++
			return nil
		},
	}); err != nil {
		t.Fatalf("post-reopen scanColumnPhysicalRows: %v", err)
	}
	if scannedRows != totalRows {
		t.Fatalf("post-reopen scannedRows=%d want %d", scannedRows, totalRows)
	}
}

func buildSyntheticV10AssetForTest(
	t *testing.T,
	namespace string,
	schemaHash uint64,
	generation, partID uint64,
	op ColumnPublishOperation,
	rowCount, blockRows, idWidth int,
) []byte {
	t.Helper()
	var b bytes.Buffer
	writeManifestUint32(&b, columnPhysicalAssetMagic)
	writeManifestUint16(&b, columnPhysicalAssetVersionV10)
	writeManifestString(&b, "events")
	writeManifestString(&b, namespace)
	writeManifestUint64(&b, generation)
	writeManifestUint64(&b, partID)
	writeManifestUint64(&b, 100)
	writeManifestString(&b, string(op))
	writeManifestUint64(&b, schemaHash)
	writeManifestUint64(&b, 0)
	writeManifestUint64(&b, uint64(rowCount))
	writeManifestString(&b, columnPhysicalAssetRowEncodingFixedIDBlocksZSTD)
	writeManifestUint64(&b, uint64(idWidth))
	writeManifestUint64(&b, uint64(blockRows))
	blockCount := (rowCount + blockRows - 1) / blockRows
	writeManifestUint64(&b, uint64(blockCount))

	enc, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest), zstd.WithEncoderCRC(false), zstd.WithEncoderConcurrency(1))
	if err != nil {
		t.Fatalf("zstd.NewWriter: %v", err)
	}
	defer enc.Close()

	var payload []byte
	offsets := make([]uint64, 0, blockCount)
	for start := 0; start < rowCount; start += blockRows {
		n := rowCount - start
		if n > blockRows {
			n = blockRows
		}
		rawBlk := make([]byte, n*idWidth)
		for i := 0; i < n; i++ {
			id := fmt.Sprintf("%0*x", idWidth, start+i+1)
			copy(rawBlk[i*idWidth:(i+1)*idWidth], id)
		}
		payload = enc.EncodeAll(rawBlk, payload)
		offsets = append(offsets, uint64(len(payload)))
	}
	for _, off := range offsets {
		writeManifestUint64(&b, off)
	}
	_, _ = b.Write(payload)
	return b.Bytes()
}

func TestColumnPhysicalAssetFixedIDBlocksZSTDV10_CorruptPayloadsFailClosed(t *testing.T) {
	cfg := testColumnPhysicalRowReaderFixedIDConfigV7(t)
	base := buildSyntheticV10AssetForTest(t, cfg.AssetManager.Namespace, cfg.SchemaHash, 30, 1, ColumnPublishOperationInsert, 10, 4, 16)
	// Locate rowsOffset and directory offsets inside base.
	baseRef := ColumnAssetRef{
		Kind:       ColumnAssetKindTCS1PartImage,
		Namespace:  cfg.AssetManager.Namespace,
		Generation: 30,
		PartID:     1,
		FileID:     1,
		Length:     int64(len(base)),
		Checksum:   page.Checksum(base),
	}
	header, ver, rowsOffset, err := parseColumnPhysicalAssetScanHeader(base, baseRef, "events", cfg, ColumnPublishOperationInsert)
	if err != nil || ver != columnPhysicalAssetVersionV10 {
		t.Fatalf("parse base synthetic V10: ver=%d err=%v", ver, err)
	}
	if _, err := decodeColumnPhysicalAsset(base); err != nil {
		t.Fatalf("base synthetic V10 must be valid: %v", err)
	}

	// Layout after rowsOffset:
	// [0..28):   string "fixed_id_blocks_zstd" (8 + 20 bytes)
	// [28..36):  RowIDWidth (u64)
	// [36..44):  BlockRows  (u64)
	// [44..52):  BlockCount (u64 = 3)
	// [52..76):  BlockEndOffsets[3] (3 * 8 bytes)
	// [76..):    Payload
	encStrLen := 8 + len(columnPhysicalAssetRowEncodingFixedIDBlocksZSTD)
	idWidthPos := rowsOffset + encStrLen
	blockRowsPos := idWidthPos + 8
	blockCountPos := blockRowsPos + 8
	offsetsPos := blockCountPos + 8
	payloadPos := offsetsPos + 3*8

	// Helper to build a V10 with custom compressed block 0 payload.
	buildWithCustomBlock0 := func(comp0 []byte) []byte {
		oldOff0 := binary.BigEndian.Uint64(base[offsetsPos : offsetsPos+8])
		oldOff1 := binary.BigEndian.Uint64(base[offsetsPos+8 : offsetsPos+16])
		oldOff2 := binary.BigEndian.Uint64(base[offsetsPos+16 : offsetsPos+24])
		comp1 := base[payloadPos+int(oldOff0) : payloadPos+int(oldOff1)]
		comp2 := base[payloadPos+int(oldOff1) : payloadPos+int(oldOff2)]

		var out bytes.Buffer
		out.Write(base[:offsetsPos])
		o0 := uint64(len(comp0))
		o1 := o0 + uint64(len(comp1))
		o2 := o1 + uint64(len(comp2))
		writeManifestUint64(&out, o0)
		writeManifestUint64(&out, o1)
		writeManifestUint64(&out, o2)
		out.Write(comp0)
		out.Write(comp1)
		out.Write(comp2)
		return out.Bytes()
	}

	enc, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest), zstd.WithEncoderCRC(false), zstd.WithEncoderConcurrency(1))
	if err != nil {
		t.Fatalf("zstd.NewWriter: %v", err)
	}
	defer enc.Close()
	wrongShortBlock := enc.EncodeAll(bytes.Repeat([]byte("a"), 4*16-1), nil)
	wrongLongBlock := enc.EncodeAll(bytes.Repeat([]byte("a"), 4*16+16), nil)

	type corruptCase struct {
		name              string
		mutate            func() []byte
		failsAtIndexStage bool // true when directory/header itself is corrupt
	}
	cases := []corruptCase{
		{
			name:              "row_id_width_zero",
			failsAtIndexStage: true,
			mutate: func() []byte {
				b := bytes.Clone(base)
				binary.BigEndian.PutUint64(b[idWidthPos:idWidthPos+8], 0)
				return b
			},
		},
		{
			name:              "block_rows_zero",
			failsAtIndexStage: true,
			mutate: func() []byte {
				b := bytes.Clone(base)
				binary.BigEndian.PutUint64(b[blockRowsPos:blockRowsPos+8], 0)
				return b
			},
		},
		{
			name:              "block_rows_exceeds_row_count",
			failsAtIndexStage: true,
			mutate: func() []byte {
				b := bytes.Clone(base)
				binary.BigEndian.PutUint64(b[blockRowsPos:blockRowsPos+8], 11)
				return b
			},
		},
		{
			name:              "wrong_block_count",
			failsAtIndexStage: true,
			mutate: func() []byte {
				b := bytes.Clone(base)
				binary.BigEndian.PutUint64(b[blockCountPos:blockCountPos+8], 2)
				return b
			},
		},
		{
			name:              "huge_block_count_no_oom",
			failsAtIndexStage: true,
			mutate: func() []byte {
				b := bytes.Clone(base)
				binary.BigEndian.PutUint64(b[blockCountPos:blockCountPos+8], 1<<40)
				return b
			},
		},
		{
			name:              "non_monotonic_block_end_offsets",
			failsAtIndexStage: true,
			mutate: func() []byte {
				b := bytes.Clone(base)
				off0 := binary.BigEndian.Uint64(b[offsetsPos : offsetsPos+8])
				binary.BigEndian.PutUint64(b[offsetsPos+8:offsetsPos+16], off0-1)
				return b
			},
		},
		{
			name:              "empty_block_equal_offsets",
			failsAtIndexStage: true,
			mutate: func() []byte {
				b := bytes.Clone(base)
				off0 := binary.BigEndian.Uint64(b[offsetsPos : offsetsPos+8])
				binary.BigEndian.PutUint64(b[offsetsPos+8:offsetsPos+16], off0)
				return b
			},
		},
		{
			name:              "out_of_bounds_offset",
			failsAtIndexStage: true,
			mutate: func() []byte {
				b := bytes.Clone(base)
				last := binary.BigEndian.Uint64(b[offsetsPos+16 : offsetsPos+24])
				binary.BigEndian.PutUint64(b[offsetsPos+16:offsetsPos+24], last+1)
				return b
			},
		},
		{
			name:              "trailing_bytes",
			failsAtIndexStage: true,
			mutate: func() []byte {
				b := append(bytes.Clone(base), 0xAB)
				return b
			},
		},
		{
			name:              "v7_version_with_v10_encoding",
			failsAtIndexStage: true,
			mutate: func() []byte {
				b := bytes.Clone(base)
				binary.BigEndian.PutUint16(b[4:6], columnPhysicalAssetVersionV7)
				return b
			},
		},
		{
			name:              "v8_version_with_v10_encoding",
			failsAtIndexStage: true,
			mutate: func() []byte {
				b := bytes.Clone(base)
				binary.BigEndian.PutUint16(b[4:6], columnPhysicalAssetVersionV8)
				return b
			},
		},
		{
			name:              "v10_version_with_v7_encoding",
			failsAtIndexStage: true,
			mutate: func() []byte {
				v7Enc, _, err := encodeColumnPhysicalAsset(columnPhysicalAssetEncodeInput{
					Collection:        "events",
					Namespace:         cfg.AssetManager.Namespace,
					Generation:        30,
					PartID:            1,
					AppliedCommandLSN: 100,
					Operation:         ColumnPublishOperationInsert,
					SchemaHash:        cfg.SchemaHash,
					Columns:           cfg.Columns,
					Rows:              []columnDeclaredRow{{ID: []byte("abcd")}, {ID: []byte("efgh")}},
				})
				if err != nil {
					t.Fatalf("encode v7: %v", err)
				}
				binary.BigEndian.PutUint16(v7Enc[4:6], columnPhysicalAssetVersionV10)
				return v7Enc
			},
		},
		{
			name:              "truncated_zstd_frame",
			failsAtIndexStage: false,
			mutate: func() []byte {
				oldOff0 := binary.BigEndian.Uint64(base[offsetsPos : offsetsPos+8])
				return buildWithCustomBlock0(base[payloadPos : payloadPos+int(oldOff0)/2])
			},
		},
		{
			name:              "corrupt_zstd_frame",
			failsAtIndexStage: false,
			mutate: func() []byte {
				return buildWithCustomBlock0([]byte{0xDE, 0xAD, 0xBE, 0xEF, 0x01, 0x02, 0x03, 0x04})
			},
		},
		{
			name:              "wrong_decompressed_length_short",
			failsAtIndexStage: false,
			mutate: func() []byte {
				return buildWithCustomBlock0(wrongShortBlock)
			},
		},
		{
			name:              "wrong_decompressed_length_long",
			failsAtIndexStage: false,
			mutate: func() []byte {
				return buildWithCustomBlock0(wrongLongBlock)
			},
		},
	}

	projection, err := newColumnPhysicalScanProjection(*cfg, nil)
	if err != nil {
		t.Fatalf("newColumnPhysicalScanProjection: %v", err)
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			corrupt := tc.mutate()
			ref := baseRef
			ref.Length = int64(len(corrupt))
			ref.Checksum = page.Checksum(corrupt)

			// 1. decodeColumnPhysicalAsset must fail closed.
			if _, err := decodeColumnPhysicalAsset(corrupt); err == nil {
				t.Fatalf("decodeColumnPhysicalAsset unexpectedly succeeded")
			}

			// 2. scanColumnPhysicalAssetRows must fail closed.
			if _, err := scanColumnPhysicalAssetRowsWithManifestOperation(corrupt, ref, "events", cfg, projection, ColumnPublishOperationInsert, nil); err == nil {
				t.Fatalf("scanColumnPhysicalAssetRows unexpectedly succeeded")
			}

			// 3. columnStoreRowAssetPayloadAccounting must fail closed.
			if _, err := columnStoreRowAssetPayloadAccounting(corrupt, ref, "events", *cfg, ColumnPublishOperationInsert, false); err == nil {
				t.Fatalf("columnStoreRowAssetPayloadAccounting unexpectedly succeeded")
			}

			// 4. columnPhysicalRowReader index + decode row 0 must fail closed.
			hdr, v, rOff, hdrErr := parseColumnPhysicalAssetScanHeader(corrupt, ref, "events", cfg, ColumnPublishOperationInsert)
			if hdrErr == nil {
				rowIdxMeta, idxErr := indexColumnPhysicalAssetReaderRows(corrupt, v, rOff, hdr, cfg)
				if tc.failsAtIndexStage {
					if idxErr == nil {
						t.Fatalf("indexColumnPhysicalAssetReaderRows unexpectedly succeeded")
					}
				} else if idxErr == nil {
					blk := &columnPhysicalRowReaderBlock{
						raw:           corrupt,
						version:       v,
						header:        hdr,
						rowOffsets:    rowIdxMeta.offsets,
						rowEncoding:   rowIdxMeta.rowEncoding,
						fixedIDStart:  rowIdxMeta.fixedIDStart,
						fixedIDWidth:  rowIdxMeta.fixedIDWidth,
						denseIDBase:   rowIdxMeta.denseIDBase,
						fixedIDBlocks: rowIdxMeta.fixedIDBlocks,
					}
					var rr columnPhysicalRowReader
					var sc columnPhysicalRowReaderScratch
					if _, decErr := rr.decodeRowFromBlock(blk, 0, 0, &sc); decErr == nil {
						t.Fatalf("decodeRowFromBlock unexpectedly succeeded")
					}
				}
			}

			// 5. parseColumnPhysicalAssetEncodedIDMeta must fail closed for directory corruption.
			if tc.failsAtIndexStage {
				view := columnPhysicalRowReaderViewForTestV1(t.TempDir(), cfg, ref)
				if _, ok, metaErr := parseColumnPhysicalAssetEncodedIDMeta(corrupt, ref, &view, ColumnPublishOperationInsert); metaErr == nil && ok {
					t.Fatalf("parseColumnPhysicalAssetEncodedIDMeta unexpectedly succeeded")
				}
			}

			// 6. Remote point read must fail closed.
			root := backenddb.ColumnAssetRootDirPath(t.TempDir())
			rc, err := newColumnPhysicalAssetReadCache(root, cfg.AssetManager.Namespace)
			if err != nil {
				t.Fatalf("newColumnPhysicalAssetReadCache: %v", err)
			}
			defer func() { _ = rc.close() }()
			segPath := filepath.Join(rc.segmentDir, columnAssetSegmentFileName(1))
			unreg := remotecolumn.Register(segPath, int64(len(corrupt)), bytes.NewReader(corrupt), nil)
			defer unreg()
			if !rc.isRemoteRef(ref) {
				t.Fatalf("expected corrupt remote ref at %s", segPath)
			}
			rv := &CollectionReadView{rowAssetReadCache: &rc}
			view := columnPhysicalRowReaderViewForTestV1(root, cfg, ref)
			assetRef := columnManifestAssetRefForScan{
				Ref:    ref,
				Reason: ColumnPublishOperationInsert,
				Role:   ColumnManifestPartRoleBase,
				Rows:   header.RowCount,
			}
			var sc columnPhysicalRowReaderScratch
			if _, handled, rErr := rv.fetchRemotePointRowUnresolved(view, assetRef, DocumentRowRef{
				DocumentID:        []byte("0000000000000001"),
				Generation:        30,
				PartID:            1,
				RowIndex:          0,
				AppliedCommandLSN: 100,
			}, &sc, nil); rErr == nil {
				t.Fatalf("fetchRemotePointRowUnresolved unexpectedly returned nil error (handled=%v)", handled)
			}
		})
	}
}
