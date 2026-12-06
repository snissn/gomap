// Package zlite implements Proposal B (ZLite): a split-stream fast compression
// codec combining L1-hot <=8-bit 4X Huffman literals (via snissn/compress/huff0
// ASM) with 1-byte byte-aligned repeat-offset LZ77 tokens (zero FSE sequence
// state machines).
//
// ZLite is designed for 1–64 KiB dictionary-compressed KV/JSON records where
// per-block ZSTD FSE table/state setup dominates point-read decode latency.
package zlite

import (
	"encoding/binary"
	"errors"
	"sync"

	"github.com/snissn/compress/huff0"
)

const (
	// MaxBlockSize is the maximum uncompressed block size supported by ZLite.
	MaxBlockSize = 4 << 20 // 4 MiB

	// MaxDictHistory is the maximum raw dictionary history length.
	MaxDictHistory = 64 << 10 // 64 KiB

	// MaxOffset is the maximum 24-bit LZ77 match offset.
	MaxOffset = 1 << 24

	// minMatch is the minimum LZ77 match length.
	minMatch = 4

	// huffTableLog caps Huffman tables to <= 8 bits (512-byte L1-resident DTable)
	// so huff0 always hits its fastest 8-bit 4X ASM/Go decode loops.
	huffTableLog = 8

	// minDictHuffLitLen is the minimum literal stream length to attempt 4X
	// Huffman encoding with a pre-baked dictionary table.
	minDictHuffLitLen = 64

	// minInlineHuffLitLen is the minimum literal stream length to attempt 4X
	// Huffman encoding with an inline table (when no dictionary is used).
	minInlineHuffLitLen = 256

	// Block header flag bits.
	modeRaw               = 0
	modeSplitRawLit       = 1
	modeSplitDictHuff4X   = 2
	modeSplitInlineHuff4X = 3
	modeMask              = 0x03

	flagHasDict = 0x04
	flagMask    = modeMask | flagHasDict

	// Offset modes in the 3 low bits of each 1-byte sequence token:
	//   [litLen:3][matchLen:2][offsetMode:3]
	offModeRep0  = 0 // repeat offset 0 (0 extra bytes)
	offModeRep1  = 1 // repeat offset 1 (0 extra bytes, swaps rep0 <-> rep1)
	offMode16    = 2 // 16-bit LE offset 1..65536 (2 extra bytes: off-1)
	offMode24    = 3 // 24-bit LE offset 1..16777216 (3 extra bytes: off-1)
	offModeShort = 4 // 4..7: 10-bit short offset 1..1024 (1 extra byte)

	initRep0 = 1
	initRep1 = 4

	// Encoder local hash table: 4096 entries * 8 bytes = 32 KiB.
	// Uses a generation counter so per-block reset is O(1) (no zeroing).
	encTableLog  = 12
	encTableSize = 1 << encTableLog
	encTableMask = encTableSize - 1

	// Dictionary 2-way associative hash table: 8192 buckets * 2 * 4 bytes = 64 KiB.
	dictTableLog  = 13
	dictTableSize = 1 << dictTableLog
	dictTableMask = dictTableSize - 1

	dictMagic = "ZLT1"
)

var (
	// ErrCorrupt indicates malformed, truncated, or inconsistent compressed data.
	ErrCorrupt = errors.New("zlite: corrupt input")

	// ErrBlockTooLarge indicates an uncompressed block exceeds MaxBlockSize.
	ErrBlockTooLarge = errors.New("zlite: block exceeds MaxBlockSize")

	// ErrMissingDict indicates the compressed block requires a Dict that was not supplied.
	ErrMissingDict = errors.New("zlite: dictionary required")

	// ErrInvalidDict indicates a malformed serialized dictionary.
	ErrInvalidDict = errors.New("zlite: invalid dictionary")
)

// Scratch holds reusable buffers for zero-allocation steady-state encoding and
// decoding. A Scratch instance is not safe for concurrent use by multiple
// goroutines; each goroutine should use its own Scratch or use the package-level
// Encode/Decode helpers which pool Scratch instances automatically.
type Scratch struct {
	litBuf []byte
	seqBuf []byte

	// Cached encoder Huffman scratch and the dict pointer whose CTable is loaded.
	huffEnc     *huff0.Scratch
	huffEncDict *Dict

	// Reusable decoder Huffman scratch for inline-table (no-dict) blocks.
	huffDec *huff0.Scratch

	// Local LZ77 hash table: high 32 bits = generation, low 32 bits = position.
	gen   uint32
	table [encTableSize]uint64
}

var scratchPool = sync.Pool{
	New: func() any {
		return &Scratch{}
	},
}

func getScratch() *Scratch {
	return scratchPool.Get().(*Scratch)
}

func putScratch(sc *Scratch) {
	// Avoid pinning huge buffers in the pool after unusually large blocks.
	if cap(sc.litBuf) > 256<<10 {
		sc.litBuf = nil
	}
	if cap(sc.seqBuf) > 256<<10 {
		sc.seqBuf = nil
	}
	scratchPool.Put(sc)
}

func (sc *Scratch) nextGen() uint64 {
	sc.gen++
	if sc.gen == 0 {
		clear(sc.table[:])
		sc.gen = 1
	}
	return uint64(sc.gen) << 32
}

func hash4(v uint32) uint32 {
	return (v * 0x1e35a7bd) >> (32 - dictTableLog)
}

func load32(b []byte, i int) uint32 {
	return binary.LittleEndian.Uint32(b[i:])
}

func load64(b []byte, i int) uint64 {
	return binary.LittleEndian.Uint64(b[i:])
}

func appendUvarint(dst []byte, x uint64) []byte {
	var tmp [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(tmp[:], x)
	return append(dst, tmp[:n]...)
}

func readUvarint(b []byte) (uint64, int, bool) {
	v, n := binary.Uvarint(b)
	if n <= 0 {
		return 0, 0, false
	}
	return v, n, true
}
