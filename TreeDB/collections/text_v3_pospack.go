package collections

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math/bits"
)

const (
	textV3PosBitPackChunkDocs = 256
)

func textV3BitPack256HeaderLen(numChunks int) uint64 {
	if numChunks <= 1 {
		return 5 // [codec:1B][numChunks=1:4B]
	}
	return 5 + uint64(numChunks)*4
}

// encodeTextV3BitPack256Chunk appends a self-contained 256-doc BitPack256
// position chunk for documents [docStart, docEnd) to dst, returning the updated
// dst, next posCursor, and reusable deltaScratch slice.
//
// Wire layout (LSB-first bit order matching encodeTextV3DocBlock):
//   - 2-byte header: [countBits:1B (0..32)][posBits:1B (0..32)]
//   - If countBits == 0: every doc in the chunk has count == 1 (0 bytes for
//     counts table), followed by ceil(nDocs * posBits / 8) bytes of bitpacked
//     positions (0 bytes when posBits == 0).
//   - If countBits > 0: ceil(nDocs * countBits / 8) bytes of bitpacked
//     (count - 1), followed by ceil(totalPos * posBits / 8) bytes of bitpacked
//     non-decreasing position deltas (pos[0], then pos[j] - pos[j-1] with NO -1,
//     preserving duplicate positions losslessly).
func encodeTextV3BitPack256Chunk(
	dst []byte,
	posCounts []uint32,
	positions []uint32,
	docStart, docEnd int,
	posCursor int,
	deltaScratch []uint32,
) ([]byte, int, []uint32, error) {
	nDocs := docEnd - docStart
	if nDocs <= 0 || nDocs > textV3PosBitPackChunkDocs {
		return nil, posCursor, deltaScratch, fmt.Errorf("collections: invalid bitpack256 chunk doc count %d", nDocs)
	}

	deltaScratch = deltaScratch[:0]
	var maxCountMinus1 uint32
	var maxDelta uint32
	var totalPos uint64
	cur := posCursor

	for d := docStart; d < docEnd; d++ {
		cnt := posCounts[d]
		if cnt == 0 {
			return nil, cur, deltaScratch, errors.New("collections: zero position count in bitpack256 chunk")
		}
		if cnt-1 > maxCountMinus1 {
			maxCountMinus1 = cnt - 1
		}
		totalPos += uint64(cnt)
		var prevPos uint32
		for p := uint32(0); p < cnt; p++ {
			pos := positions[cur]
			cur++
			var dlt uint32
			if p == 0 {
				dlt = pos
			} else {
				if pos < prevPos {
					return nil, cur, deltaScratch, errors.New("collections: decreasing positions in bitpack256 chunk")
				}
				dlt = pos - prevPos
			}
			prevPos = pos
			deltaScratch = append(deltaScratch, dlt)
			if dlt > maxDelta {
				maxDelta = dlt
			}
		}
	}

	countBits := bits.Len32(maxCountMinus1) // 0..32
	posBits := bits.Len32(maxDelta)         // 0..32
	dst = append(dst, byte(countBits), byte(posBits))

	if countBits > 0 {
		var countsMinus1 [textV3PosBitPackChunkDocs]uint32
		for i := 0; i < nDocs; i++ {
			countsMinus1[i] = posCounts[docStart+i] - 1
		}
		countBytes := (uint64(nDocs)*uint64(countBits) + 7) / 8
		start := len(dst)
		dst = growBytesZeroed(dst, int(countBytes))
		packBits32(dst[start:start+int(countBytes)], countsMinus1[:nDocs], countBits)
	}

	if posBits > 0 {
		posBytes := (totalPos*uint64(posBits) + 7) / 8
		if posBytes > uint64(^uint32(0)) {
			return nil, cur, deltaScratch, errors.New("exceeds 4GiB")
		}
		start := len(dst)
		dst = growBytesZeroed(dst, int(posBytes))
		packBits32(dst[start:start+int(posBytes)], deltaScratch, posBits)
	}

	return dst, cur, deltaScratch, nil
}

// encodeTextV3BitPack256Term encodes a term's complete BitPack256 positions
// payload into posOut, reusing chunkPayloads, chunkEndOffsets, and deltaScratch.
func encodeTextV3BitPack256Term(
	posOut []byte,
	chunkPayloads []byte,
	chunkEndOffsets []uint32,
	deltaScratch []uint32,
	tb *textV3TermBuilder,
) ([]byte, []byte, []uint32, []uint32, error) {
	docCount := len(tb.docIDs)
	numChunks := (docCount + textV3PosBitPackChunkDocs - 1) / textV3PosBitPackChunkDocs
	if numChunks <= 0 {
		return nil, chunkPayloads, chunkEndOffsets, deltaScratch, errors.New("collections: empty term in bitpack256 positions")
	}

	if numChunks == 1 {
		posOut = posOut[:0]
		posOut = append(posOut, textV3PosCodecBitPack256)
		posOut = binary.LittleEndian.AppendUint32(posOut, 1)
		var err error
		posOut, _, deltaScratch, err = encodeTextV3BitPack256Chunk(posOut, tb.posCounts, tb.positions, 0, docCount, 0, deltaScratch)
		if err != nil {
			return nil, chunkPayloads, chunkEndOffsets, deltaScratch, err
		}
		if uint64(len(posOut)) > uint64(^uint32(0)) {
			return nil, chunkPayloads, chunkEndOffsets, deltaScratch, errors.New("exceeds 4GiB")
		}
		return posOut, chunkPayloads, chunkEndOffsets, deltaScratch, nil
	}

	chunkEndOffsets = chunkEndOffsets[:0]
	chunkPayloads = chunkPayloads[:0]
	posCursor := 0
	for c := 0; c < numChunks; c++ {
		cStart := c * textV3PosBitPackChunkDocs
		cEnd := cStart + textV3PosBitPackChunkDocs
		if cEnd > docCount {
			cEnd = docCount
		}
		var err error
		chunkPayloads, posCursor, deltaScratch, err = encodeTextV3BitPack256Chunk(
			chunkPayloads, tb.posCounts, tb.positions, cStart, cEnd, posCursor, deltaScratch,
		)
		if err != nil {
			return nil, chunkPayloads, chunkEndOffsets, deltaScratch, err
		}
		if uint64(len(chunkPayloads)) > uint64(^uint32(0)) {
			return nil, chunkPayloads, chunkEndOffsets, deltaScratch, errors.New("exceeds 4GiB")
		}
		chunkEndOffsets = append(chunkEndOffsets, uint32(len(chunkPayloads)))
	}

	totalLen := textV3BitPack256HeaderLen(numChunks) + uint64(len(chunkPayloads))
	if totalLen > uint64(^uint32(0)) {
		return nil, chunkPayloads, chunkEndOffsets, deltaScratch, errors.New("exceeds 4GiB")
	}
	posOut = posOut[:0]
	posOut = append(posOut, textV3PosCodecBitPack256)
	posOut = binary.LittleEndian.AppendUint32(posOut, uint32(numChunks))
	for _, endOff := range chunkEndOffsets {
		posOut = binary.LittleEndian.AppendUint32(posOut, endOff)
	}
	posOut = append(posOut, chunkPayloads...)
	return posOut, chunkPayloads, chunkEndOffsets, deltaScratch, nil
}

// parseTextV3BitPack256Header validates the BitPack256 term header and returns
// the cumulative chunk end offsets relative to dataBase, along with hdrLen.
func parseTextV3BitPack256Header(hdr []byte, docFreq uint32, totalPosLen uint32) ([]uint32, uint64, error) {
	expectedChunks := (int(docFreq) + textV3PosBitPackChunkDocs - 1) / textV3PosBitPackChunkDocs
	if expectedChunks <= 0 {
		return nil, 0, fmt.Errorf("%w: bitpack256 positions empty docFreq", ErrTextV3Corrupt)
	}
	hdrLen := textV3BitPack256HeaderLen(expectedChunks)
	if uint64(len(hdr)) < hdrLen || uint64(totalPosLen) <= hdrLen {
		return nil, 0, fmt.Errorf("%w: bitpack256 positions header truncated", ErrTextV3Corrupt)
	}
	if hdr[0] != textV3PosCodecBitPack256 {
		return nil, 0, fmt.Errorf("%w: unknown bitpack256 positions codec tag %d", ErrTextV3Corrupt, hdr[0])
	}
	numChunks := int(binary.LittleEndian.Uint32(hdr[1:5]))
	if numChunks != expectedChunks {
		return nil, 0, fmt.Errorf("%w: bitpack256 positions numChunks=%d want=%d", ErrTextV3Corrupt, numChunks, expectedChunks)
	}
	dataLen := uint64(totalPosLen) - hdrLen
	if numChunks == 1 {
		if dataLen < 2 || dataLen > uint64(^uint32(0)) {
			return nil, 0, fmt.Errorf("%w: bitpack256 single-chunk dataLen %d invalid", ErrTextV3Corrupt, dataLen)
		}
		return []uint32{uint32(dataLen)}, hdrLen, nil
	}
	endOffsets := make([]uint32, numChunks)
	var prev uint32
	for c := 0; c < numChunks; c++ {
		off := binary.LittleEndian.Uint32(hdr[5+c*4 : 9+c*4])
		if off <= prev || uint64(off-prev) < 2 || uint64(off) > dataLen {
			return nil, 0, fmt.Errorf("%w: bitpack256 positions chunk %d end offset %d invalid (prev=%d dataLen=%d)", ErrTextV3Corrupt, c, off, prev, dataLen)
		}
		endOffsets[c] = off
		prev = off
	}
	if uint64(prev) != dataLen {
		return nil, 0, fmt.Errorf("%w: bitpack256 positions final end offset %d != dataLen %d", ErrTextV3Corrupt, prev, dataLen)
	}
	return endOffsets, hdrLen, nil
}

type textV3BitPack256Chunk struct {
	raw       []byte
	docCount  uint32
	countBits uint8
	posBits   uint8
}

// decodeTextV3BitPack256Chunk validates a single BitPack256 chunk and returns
// its metadata value without allocating decoded arrays (countBits == 0 is
// accessed O(1) directly; countBits > 0 is decoded lazily into
// TextV3PositionIter scratch slices).
func decodeTextV3BitPack256Chunk(chunkBytes []byte, chunkDocs uint32) (textV3BitPack256Chunk, error) {
	if chunkDocs == 0 || chunkDocs > textV3PosBitPackChunkDocs {
		return textV3BitPack256Chunk{}, fmt.Errorf("%w: invalid bitpack256 chunk docCount %d", ErrTextV3Corrupt, chunkDocs)
	}
	if len(chunkBytes) < 2 {
		return textV3BitPack256Chunk{}, fmt.Errorf("%w: bitpack256 chunk header truncated (%d bytes)", ErrTextV3Corrupt, len(chunkBytes))
	}
	countBits := chunkBytes[0]
	posBits := chunkBytes[1]
	if countBits > 32 || posBits > 32 {
		return textV3BitPack256Chunk{}, fmt.Errorf("%w: invalid bitpack256 bit widths countBits=%d posBits=%d", ErrTextV3Corrupt, countBits, posBits)
	}
	payload := chunkBytes[2:]
	if countBits == 0 {
		expectedPosBytes := (uint64(chunkDocs)*uint64(posBits) + 7) / 8
		if uint64(len(payload)) != expectedPosBytes {
			return textV3BitPack256Chunk{}, fmt.Errorf("%w: bitpack256 chunk payload len=%d want=%d", ErrTextV3Corrupt, len(payload), expectedPosBytes)
		}
		return textV3BitPack256Chunk{
			raw:       payload,
			docCount:  chunkDocs,
			countBits: 0,
			posBits:   posBits,
		}, nil
	}

	countBytes := (uint64(chunkDocs)*uint64(countBits) + 7) / 8
	if countBytes > uint64(len(payload)) {
		return textV3BitPack256Chunk{}, fmt.Errorf("%w: bitpack256 chunk counts truncated (len=%d need=%d)", ErrTextV3Corrupt, len(payload), countBytes)
	}
	var totalPos uint64
	var acc uint64
	accBits := 0
	byteIdx := 0
	cb := int(countBits)
	cMask := (uint64(1) << cb) - 1
	for i := uint32(0); i < chunkDocs; i++ {
		for accBits < cb {
			acc |= uint64(payload[byteIdx]) << accBits
			byteIdx++
			accBits += 8
		}
		cnt := (acc & cMask) + 1
		acc >>= cb
		accBits -= cb
		totalPos += cnt
		if totalPos > textV3ZSTDMaxDecodeBytes/4 {
			return textV3BitPack256Chunk{}, fmt.Errorf("%w: bitpack256 chunk totalPos %d exceeds decode cap", ErrTextV3Corrupt, totalPos)
		}
	}
	expectedPosBytes := (totalPos*uint64(posBits) + 7) / 8
	remBytes := uint64(len(payload)) - countBytes
	if remBytes != expectedPosBytes {
		return textV3BitPack256Chunk{}, fmt.Errorf("%w: bitpack256 chunk positions len=%d want=%d", ErrTextV3Corrupt, remBytes, expectedPosBytes)
	}
	return textV3BitPack256Chunk{
		raw:       payload,
		docCount:  chunkDocs,
		countBits: countBits,
		posBits:   posBits,
	}, nil
}

// readBitPack32At extracts bitWidth (1..32) LSB-first bits starting at bitOff.
func readBitPack32At(payload []byte, bitOff uint64, bitWidth uint8) uint32 {
	byteOff := bitOff >> 3
	bitShift := uint(bitOff & 7)
	mask := (uint64(1) << bitWidth) - 1
	if byteOff+8 <= uint64(len(payload)) {
		word := binary.LittleEndian.Uint64(payload[byteOff:])
		return uint32((word >> bitShift) & mask)
	}
	var word uint64
	rem := uint64(len(payload)) - byteOff
	if rem > 8 {
		rem = 8
	}
	for i := uint64(0); i < rem; i++ {
		word |= uint64(payload[byteOff+i]) << (i * 8)
	}
	return uint32((word >> bitShift) & mask)
}

func (it *TextV3PositionIter) seekDocBitPack256(docIndexInTerm int) ([]uint32, error) {
	chunkIdx := docIndexInTerm / textV3PosBitPackChunkDocs
	if chunkIdx < 0 || chunkIdx >= len(it.bpChunks) || it.bpChunks[chunkIdx].docCount == 0 {
		return nil, fmt.Errorf("collections: position chunk %d for docIndex %d was not loaded", chunkIdx, docIndexInTerm)
	}
	ch := &it.bpChunks[chunkIdx]
	inChunkDoc := docIndexInTerm % textV3PosBitPackChunkDocs

	// O(1) direct random access fast path when every doc in the chunk has count == 1.
	if ch.countBits == 0 {
		if ch.posBits == 0 {
			it.singlePosBuf[0] = 0
		} else {
			it.singlePosBuf[0] = readBitPack32At(ch.raw, uint64(inChunkDoc)*uint64(ch.posBits), ch.posBits)
		}
		it.curDocIndex = docIndexInTerm
		return it.singlePosBuf[:1], nil
	}

	if it.bpDecodedChunk != chunkIdx {
		if err := it.decodeBitPack256ChunkIntoScratch(ch); err != nil {
			it.bpDecodedChunk = -1
			return nil, err
		}
		it.bpDecodedChunk = chunkIdx
	}

	start := it.bpDocOffs[inChunkDoc]
	end := it.bpDocOffs[inChunkDoc+1]
	it.curDocIndex = docIndexInTerm
	return it.bpPositions[start:end], nil
}

func (it *TextV3PositionIter) decodeBitPack256ChunkIntoScratch(ch *textV3BitPack256Chunk) error {
	nDocs := int(ch.docCount)
	if cap(it.bpDocOffs) < nDocs+1 {
		it.bpDocOffs = make([]uint32, nDocs+1)
	} else {
		it.bpDocOffs = it.bpDocOffs[:nDocs+1]
	}

	cb := int(ch.countBits)
	countBytes := (uint64(nDocs)*uint64(cb) + 7) / 8
	countPayload := ch.raw[:countBytes]

	var totalPos uint64
	var acc uint64
	accBits := 0
	byteIdx := 0
	cMask := (uint64(1) << cb) - 1
	it.bpDocOffs[0] = 0
	for i := 0; i < nDocs; i++ {
		for accBits < cb {
			acc |= uint64(countPayload[byteIdx]) << accBits
			byteIdx++
			accBits += 8
		}
		cnt := (acc & cMask) + 1
		acc >>= cb
		accBits -= cb
		totalPos += cnt
		it.bpDocOffs[i+1] = uint32(totalPos)
	}

	nPos := int(totalPos)
	if cap(it.bpPositions) < nPos {
		it.bpPositions = make([]uint32, nPos)
	} else {
		it.bpPositions = it.bpPositions[:nPos]
	}

	pb := int(ch.posBits)
	if pb == 0 {
		clear(it.bpPositions)
		return nil
	}

	posPayload := ch.raw[countBytes:]
	acc = 0
	accBits = 0
	byteIdx = 0
	pMask := (uint64(1) << pb) - 1
	positions := it.bpPositions
	for i := 0; i < nDocs; i++ {
		start := int(it.bpDocOffs[i])
		end := int(it.bpDocOffs[i+1])
		var prev uint32
		for p := start; p < end; p++ {
			for accBits < pb {
				acc |= uint64(posPayload[byteIdx]) << accBits
				byteIdx++
				accBits += 8
			}
			d := uint32(acc & pMask)
			acc >>= pb
			accBits -= pb
			if p == start {
				prev = d
			} else {
				if uint64(prev)+uint64(d) > uint64(^uint32(0)) {
					return fmt.Errorf("%w: bitpack256 position overflow", ErrTextV3Corrupt)
				}
				prev += d
			}
			positions[p] = prev
		}
	}
	return nil
}
