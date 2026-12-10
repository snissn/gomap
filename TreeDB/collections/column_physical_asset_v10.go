package collections

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"

	"github.com/snissn/compress/zstd"
)

const (
	columnPhysicalAssetFixedIDBlockRows            = 8192
	columnPhysicalAssetFixedIDMaxDecodedBlockBytes = 64 << 20
	remotePointRowHeaderMaxDirectoryBytes          = 1 << 20
)

type columnPhysicalAssetFixedIDBlocksMeta struct {
	RowCount        int
	IDWidth         int
	BlockRows       int
	BlockCount      int
	BlockEndOffsets []uint64
	PayloadStart    int
	PayloadLen      int64
}

var (
	columnPhysicalFixedIDZSTDEncPool = sync.Pool{
		New: func() any {
			enc, err := zstd.NewWriter(nil,
				zstd.WithEncoderLevel(zstd.SpeedFastest),
				zstd.WithEncoderCRC(false),
				zstd.WithEncoderConcurrency(1),
				zstd.WithLowerEncoderMem(true),
			)
			if err != nil {
				return err
			}
			return enc
		},
	}

	columnPhysicalFixedIDZSTDDecPool = sync.Pool{
		New: func() any {
			dec, err := zstd.NewReader(nil,
				zstd.WithDecoderConcurrency(1),
				zstd.WithDecoderMaxMemory(columnPhysicalAssetFixedIDMaxDecodedBlockBytes),
				zstd.WithDecodeAllCapLimit(true),
			)
			if err != nil {
				return err
			}
			return dec
		},
	}
)

func isColumnPhysicalAssetEncodedIDVersion(version uint16) bool {
	return version == columnPhysicalAssetVersionV7 ||
		version == columnPhysicalAssetVersionV8 ||
		version == columnPhysicalAssetVersionV10
}

func validateColumnPhysicalAssetEncodedIDVersionEncoding(version uint16, rowEncoding string) error {
	switch rowEncoding {
	case columnPhysicalAssetRowEncodingFixedID:
		if version == columnPhysicalAssetVersionV10 {
			return fmt.Errorf("column physical asset row encoding %q is not valid for version %d", rowEncoding, version)
		}
		return nil
	case columnPhysicalAssetRowEncodingDenseIDRange:
		if version < columnPhysicalAssetVersionV8 {
			return fmt.Errorf("column physical asset row encoding %q requires version >= %d", rowEncoding, columnPhysicalAssetVersionV8)
		}
		if version == columnPhysicalAssetVersionV10 {
			return fmt.Errorf("column physical asset row encoding %q is not valid for version %d", rowEncoding, version)
		}
		return nil
	case columnPhysicalAssetRowEncodingFixedIDBlocksZSTD:
		if version < columnPhysicalAssetVersionV10 {
			return fmt.Errorf("column physical asset row encoding %q requires version >= %d", rowEncoding, columnPhysicalAssetVersionV10)
		}
		return nil
	default:
		return fmt.Errorf("unsupported column physical asset row encoding %q", rowEncoding)
	}
}

func decompressColumnPhysicalFixedIDBlockZSTD(dst, compressed []byte, expectedBytes int) ([]byte, error) {
	if expectedBytes <= 0 || expectedBytes > columnPhysicalAssetFixedIDMaxDecodedBlockBytes {
		return nil, fmt.Errorf("collections: fixed id zstd block expected bytes=%d invalid", expectedBytes)
	}
	if len(compressed) == 0 {
		return nil, errors.New("collections: fixed id zstd block payload is empty")
	}
	v := columnPhysicalFixedIDZSTDDecPool.Get()
	if err, ok := v.(error); ok {
		return nil, err
	}
	dec := v.(*zstd.Decoder)
	needCap := expectedBytes + zstdDecodeFastSlack
	if cap(dst) < needCap {
		dst = make([]byte, 0, needCap)
	} else {
		dst = dst[:0:needCap]
	}
	out, err := dec.DecodeAll(compressed, dst)
	if err != nil {
		dec.Close()
		return nil, fmt.Errorf("collections: decode fixed id zstd block: %w", err)
	}
	columnPhysicalFixedIDZSTDDecPool.Put(dec)
	if len(out) != expectedBytes {
		return nil, fmt.Errorf("collections: fixed id zstd block decoded length=%d want %d", len(out), expectedBytes)
	}
	return out, nil
}

func decompressColumnPhysicalFixedIDBlockZSTDReuse(scratch *[]byte, compressed []byte, expectedBytes int) ([]byte, error) {
	needCap := expectedBytes + zstdDecodeFastSlack
	if scratch != nil && cap(*scratch) >= needCap {
		return decompressColumnPhysicalFixedIDBlockZSTD((*scratch)[:0:needCap], compressed, expectedBytes)
	}
	decoded, err := decompressColumnPhysicalFixedIDBlockZSTD(nil, compressed, expectedBytes)
	if err == nil && scratch != nil {
		*scratch = decoded
	}
	return decoded, err
}

func encodeColumnPhysicalAssetFixedIDBlocksZSTDFromSource(
	rows columnDeclaredRowSource,
	rowCount int,
	idWidth int,
) (blockRows int, blockEndOffsets []uint64, payload []byte, useV10 bool, err error) {
	if rowCount <= 0 || idWidth <= 0 || uint64(idWidth) > columnPhysicalAssetFixedIDMaxDecodedBlockBytes {
		return 0, nil, nil, false, nil
	}
	v7HeaderBytes := int64(8 + len(columnPhysicalAssetRowEncodingFixedID) + 8)
	if uint64(rowCount) > uint64(math.MaxInt64-v7HeaderBytes)/uint64(idWidth) {
		return 0, nil, nil, false, nil
	}
	v7RowBytes := v7HeaderBytes + int64(rowCount)*int64(idWidth)

	blockRows = columnPhysicalAssetFixedIDBlockRows
	if maxRows := int(columnPhysicalAssetFixedIDMaxDecodedBlockBytes / uint64(idWidth)); blockRows > maxRows {
		blockRows = maxRows
	}
	if blockRows > rowCount {
		blockRows = rowCount
	}
	if blockRows <= 0 {
		return 0, nil, nil, false, nil
	}
	blockCount := rowCount / blockRows
	if rowCount%blockRows != 0 {
		blockCount++
	}
	v10HeaderBytes := int64(8 + len(columnPhysicalAssetRowEncodingFixedIDBlocksZSTD) + 8 + 8 + 8)
	if uint64(blockCount) > uint64(math.MaxInt64-v10HeaderBytes)/8 {
		return 0, nil, nil, false, nil
	}
	v10OverheadBytes := v10HeaderBytes + int64(blockCount)*8
	if v10OverheadBytes >= v7RowBytes {
		return 0, nil, nil, false, nil
	}
	maxCompressedPayloadBytes := v7RowBytes - v10OverheadBytes - 1
	if maxCompressedPayloadBytes <= 0 {
		return 0, nil, nil, false, nil
	}

	v := columnPhysicalFixedIDZSTDEncPool.Get()
	if poolErr, ok := v.(error); ok {
		return 0, nil, nil, false, fmt.Errorf("collections: create fixed id zstd encoder: %w", poolErr)
	}
	enc := v.(*zstd.Encoder)
	defer columnPhysicalFixedIDZSTDEncPool.Put(enc)

	rawBlock := make([]byte, blockRows*idWidth)
	blockEndOffsets = make([]uint64, 0, blockCount)
	for rowStart := 0; rowStart < rowCount; rowStart += blockRows {
		n := rowCount - rowStart
		if n > blockRows {
			n = blockRows
		}
		rawBytes := n * idWidth
		for i := 0; i < n; i++ {
			row, rowErr := rows.Row(rowStart + i)
			if rowErr != nil {
				return 0, nil, nil, false, fmt.Errorf("collections: column physical asset row[%d]: %w", rowStart+i, rowErr)
			}
			if len(row.ID) != idWidth {
				return 0, nil, nil, false, fmt.Errorf("collections: column physical asset fixed id row[%d] width=%d want %d", rowStart+i, len(row.ID), idWidth)
			}
			copy(rawBlock[i*idWidth:(i+1)*idWidth], row.ID)
		}
		prevLen := len(payload)
		payload = enc.EncodeAll(rawBlock[:rawBytes], payload)
		if len(payload) <= prevLen {
			return 0, nil, nil, false, nil
		}
		if int64(len(payload)) > maxCompressedPayloadBytes {
			return 0, nil, nil, false, nil
		}
		blockEndOffsets = append(blockEndOffsets, uint64(len(payload)))
	}
	if len(blockEndOffsets) != blockCount {
		return 0, nil, nil, false, nil
	}
	return blockRows, blockEndOffsets, payload, true, nil
}

// parseColumnPhysicalAssetFixedIDBlocksMeta parses the V10 fixed_id_blocks_zstd
// directory starting immediately after the RowEncoding string.
//
// assetLen is the full byte length of the asset (len(raw) for in-memory assets,
// or ref.Length for remote prefix reads). When len(cur.raw) < assetLen and the
// directory extends beyond len(cur.raw), truncatedPrefix is returned true so
// remote callers can read the exact directory prefix or fall back cleanly.
func parseColumnPhysicalAssetFixedIDBlocksMeta(
	cur *manifestCursor,
	rowCount int,
	assetLen int64,
) (meta columnPhysicalAssetFixedIDBlocksMeta, truncatedPrefix bool, err error) {
	if cur == nil {
		return meta, false, errors.New("column physical asset fixed id blocks cursor is nil")
	}
	if rowCount < 0 {
		return meta, false, fmt.Errorf("column physical asset row_count=%d invalid", rowCount)
	}
	if assetLen < int64(len(cur.raw)) {
		return meta, false, fmt.Errorf("column physical asset length=%d smaller than buffer len=%d", assetLen, len(cur.raw))
	}
	partialPrefix := int64(len(cur.raw)) < assetLen

	idWidth64 := cur.u64()
	if cur.err != nil {
		return meta, partialPrefix, cur.err
	}
	if idWidth64 == 0 || idWidth64 > uint64(maxCollectionInt) {
		return meta, false, fmt.Errorf("column physical asset fixed id width=%d invalid", idWidth64)
	}
	if idWidth64 > columnPhysicalAssetFixedIDMaxDecodedBlockBytes {
		return meta, false, fmt.Errorf("column physical asset fixed id width=%d exceeds max decoded block bytes=%d", idWidth64, columnPhysicalAssetFixedIDMaxDecodedBlockBytes)
	}

	blockRows64 := cur.u64()
	if cur.err != nil {
		return meta, partialPrefix, cur.err
	}
	if blockRows64 == 0 || blockRows64 > uint64(maxCollectionInt) {
		return meta, false, fmt.Errorf("column physical asset fixed id block_rows=%d invalid", blockRows64)
	}
	if rowCount > 0 && blockRows64 > uint64(rowCount) {
		return meta, false, fmt.Errorf("column physical asset fixed id block_rows=%d exceeds row_count=%d", blockRows64, rowCount)
	}
	if blockRows64 > columnPhysicalAssetFixedIDMaxDecodedBlockBytes/idWidth64 {
		return meta, false, fmt.Errorf("column physical asset fixed id block bytes overflow max=%d", columnPhysicalAssetFixedIDMaxDecodedBlockBytes)
	}

	blockCount64 := cur.u64()
	if cur.err != nil {
		return meta, partialPrefix, cur.err
	}
	var expectedBlockCount uint64
	if rowCount > 0 {
		expectedBlockCount = uint64(rowCount) / blockRows64
		if uint64(rowCount)%blockRows64 != 0 {
			expectedBlockCount++
		}
	}
	if blockCount64 != expectedBlockCount {
		return meta, false, fmt.Errorf("column physical asset fixed id block_count=%d want %d", blockCount64, expectedBlockCount)
	}
	if blockCount64 > uint64(maxCollectionInt) {
		return meta, false, fmt.Errorf("column physical asset fixed id block_count=%d overflows int", blockCount64)
	}

	remainingAsset := assetLen - int64(cur.pos)
	if remainingAsset < 0 || blockCount64 > uint64(remainingAsset)/8 {
		return meta, false, errors.New("short column physical asset fixed row id block directory")
	}
	dirBytes := int64(blockCount64) * 8
	payloadStart64 := int64(cur.pos) + dirBytes
	if payloadStart64 > int64(maxCollectionInt) || payloadStart64 > assetLen {
		return meta, false, errors.New("short column physical asset fixed row id block directory")
	}
	meta = columnPhysicalAssetFixedIDBlocksMeta{
		RowCount:     rowCount,
		IDWidth:      int(idWidth64),
		BlockRows:    int(blockRows64),
		BlockCount:   int(blockCount64),
		PayloadStart: int(payloadStart64),
		PayloadLen:   assetLen - payloadStart64,
	}
	if int64(len(cur.raw)-cur.pos) < dirBytes {
		return meta, partialPrefix, errors.New("short column physical asset fixed row id block directory")
	}

	if meta.BlockCount == 0 {
		if meta.PayloadLen != 0 {
			return columnPhysicalAssetFixedIDBlocksMeta{}, false, errors.New("trailing bytes in column physical asset")
		}
		return meta, false, nil
	}

	offsets := make([]uint64, meta.BlockCount)
	var prev uint64
	for i := 0; i < meta.BlockCount; i++ {
		endOff := cur.u64()
		if cur.err != nil {
			return columnPhysicalAssetFixedIDBlocksMeta{}, false, cur.err
		}
		if endOff < prev {
			return columnPhysicalAssetFixedIDBlocksMeta{}, false, fmt.Errorf("column physical asset fixed id block[%d] end offset=%d precedes previous=%d", i, endOff, prev)
		}
		if endOff == prev {
			return columnPhysicalAssetFixedIDBlocksMeta{}, false, fmt.Errorf("column physical asset fixed id block[%d] has empty compressed payload", i)
		}
		if endOff > uint64(meta.PayloadLen) {
			return columnPhysicalAssetFixedIDBlocksMeta{}, false, fmt.Errorf("column physical asset fixed id block[%d] end offset=%d exceeds payload len=%d", i, endOff, meta.PayloadLen)
		}
		offsets[i] = endOff
		prev = endOff
	}
	if prev != uint64(meta.PayloadLen) {
		return columnPhysicalAssetFixedIDBlocksMeta{}, false, errors.New("trailing bytes in column physical asset")
	}
	meta.BlockEndOffsets = offsets
	return meta, false, nil
}

func (m columnPhysicalAssetFixedIDBlocksMeta) blockRange(blockIdx int) (startOff, endOff int64, rowStart, blockRows, expectedBytes int, err error) {
	if blockIdx < 0 || blockIdx >= m.BlockCount || blockIdx >= len(m.BlockEndOffsets) {
		return 0, 0, 0, 0, 0, fmt.Errorf("column physical asset fixed id block index=%d outside block_count=%d", blockIdx, m.BlockCount)
	}
	var start uint64
	if blockIdx > 0 {
		start = m.BlockEndOffsets[blockIdx-1]
	}
	end := m.BlockEndOffsets[blockIdx]
	if end <= start || end > uint64(m.PayloadLen) {
		return 0, 0, 0, 0, 0, fmt.Errorf("column physical asset fixed id block[%d] range [%d,%d) outside payload len=%d", blockIdx, start, end, m.PayloadLen)
	}
	if m.BlockRows <= 0 || m.IDWidth <= 0 {
		return 0, 0, 0, 0, 0, errors.New("column physical asset fixed id blocks metadata invalid")
	}
	if blockIdx > maxCollectionInt/m.BlockRows {
		return 0, 0, 0, 0, 0, fmt.Errorf("column physical asset fixed id block[%d] row start overflows int", blockIdx)
	}
	rowStart = blockIdx * m.BlockRows
	blockRows = m.RowCount - rowStart
	if blockRows > m.BlockRows {
		blockRows = m.BlockRows
	}
	if blockRows <= 0 {
		return 0, 0, 0, 0, 0, fmt.Errorf("column physical asset fixed id block[%d] has invalid row count=%d", blockIdx, blockRows)
	}
	if uint64(blockRows) > columnPhysicalAssetFixedIDMaxDecodedBlockBytes/uint64(m.IDWidth) {
		return 0, 0, 0, 0, 0, fmt.Errorf("column physical asset fixed id block[%d] decoded bytes overflow max=%d", blockIdx, columnPhysicalAssetFixedIDMaxDecodedBlockBytes)
	}
	return int64(start), int64(end), rowStart, blockRows, blockRows * m.IDWidth, nil
}

func verifyColumnPhysicalFixedIDBlocksZSTD(raw []byte, meta columnPhysicalAssetFixedIDBlocksMeta) error {
	var scratch []byte
	for blockIdx := 0; blockIdx < meta.BlockCount; blockIdx++ {
		startOff, endOff, _, _, expectedBytes, err := meta.blockRange(blockIdx)
		if err != nil {
			return err
		}
		compStart := meta.PayloadStart + int(startOff)
		compEnd := meta.PayloadStart + int(endOff)
		if compStart < meta.PayloadStart || compStart >= compEnd || compEnd > len(raw) {
			return fmt.Errorf("column physical asset fixed id block[%d] range [%d,%d) outside len=%d", blockIdx, compStart, compEnd, len(raw))
		}
		if _, err := decompressColumnPhysicalFixedIDBlockZSTDReuse(&scratch, raw[compStart:compEnd], expectedBytes); err != nil {
			return fmt.Errorf("column physical asset fixed id block[%d]: %w", blockIdx, err)
		}
	}
	return nil
}

// decodeColumnPhysicalFixedIDBlocksIntoArena decodes every compressed fixed-ID
// block one block at a time using a bounded reusable scratch buffer and copies
// the contiguous row IDs into a single returned arena of size RowCount*IDWidth.
func decodeColumnPhysicalFixedIDBlocksIntoArena(ctx context.Context, raw []byte, meta columnPhysicalAssetFixedIDBlocksMeta) ([]byte, error) {
	if meta.RowCount == 0 {
		return nil, nil
	}
	if meta.IDWidth <= 0 || uint64(meta.IDWidth) > uint64(maxCollectionInt)/uint64(meta.RowCount) {
		return nil, errors.New("column physical asset fixed id arena overflows int")
	}
	idArena := make([]byte, meta.RowCount*meta.IDWidth)
	var blockScratch []byte
	for blockIdx := 0; blockIdx < meta.BlockCount; blockIdx++ {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		startOff, endOff, rowStart, blkRows, expectedBytes, err := meta.blockRange(blockIdx)
		if err != nil {
			return nil, err
		}
		compStart := meta.PayloadStart + int(startOff)
		compEnd := meta.PayloadStart + int(endOff)
		if compStart < meta.PayloadStart || compStart >= compEnd || compEnd > len(raw) {
			return nil, fmt.Errorf("column physical asset fixed id block[%d] range [%d,%d) outside len=%d", blockIdx, compStart, compEnd, len(raw))
		}
		decoded, err := decompressColumnPhysicalFixedIDBlockZSTDReuse(&blockScratch, raw[compStart:compEnd], expectedBytes)
		if err != nil {
			return nil, fmt.Errorf("column physical asset fixed id block[%d]: %w", blockIdx, err)
		}
		copy(idArena[rowStart*meta.IDWidth:(rowStart+blkRows)*meta.IDWidth], decoded)
	}
	return idArena, nil
}

func accountColumnPhysicalAssetFixedIDBlocksZSTD(
	cur *manifestCursor,
	raw []byte,
	version uint16,
	header columnPhysicalAssetScanHeader,
	rowEncodingHeaderStart int,
) (headerBytes, storedBytes, valueBytes int64, err error) {
	if err := validateColumnPhysicalAssetEncodedIDVersionEncoding(version, columnPhysicalAssetRowEncodingFixedIDBlocksZSTD); err != nil {
		return 0, 0, 0, err
	}
	meta, _, err := parseColumnPhysicalAssetFixedIDBlocksMeta(cur, header.RowCount, int64(len(raw)))
	if err != nil {
		return 0, 0, 0, err
	}
	if err := verifyColumnPhysicalFixedIDBlocksZSTD(raw, meta); err != nil {
		return 0, 0, 0, err
	}
	cur.pos = len(raw)
	if header.RowCount > 0 && uint64(meta.IDWidth) > uint64(math.MaxInt64)/uint64(header.RowCount) {
		return 0, 0, 0, errors.New("column physical asset fixed id value bytes overflow int64")
	}
	return int64(meta.PayloadStart - rowEncodingHeaderStart), meta.PayloadLen, int64(header.RowCount) * int64(meta.IDWidth), nil
}
