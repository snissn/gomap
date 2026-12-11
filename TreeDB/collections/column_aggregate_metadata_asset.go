package collections

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/minio/minlz"
)

const (
	columnAggregateMetadataAssetMagic   = uint32(0x5443414d) // TCAM
	columnAggregateMetadataAssetVersion = uint16(5)

	tcamV5CodecRaw          = uint8(0)
	tcamV5CodecMinLZChunked = uint8(1)

	tcamV5PayloadEnvelopeSize         = 1 + 4 + 4 // codec(u8) + uncompressedLen(u32) + compressedLen(u32)
	tcamV5MinCompressBytes            = 512
	tcamV5DefaultMinLZChunkSize       = 4 << 20   // 4 MiB (<= minlz.MaxBlockSize = 8 MiB)
	maxTCAMV5UncompressedPayloadBytes = 256 << 20 // 256 MiB
	tcamV5MinBytesPerEntry            = 5         // 1B groupIdx + 1B hour + 1B count + 1B min + 1B maxDelta

	tcamV5ScratchMaxPooledDecompBytes = 4 << 20
	tcamV5ScratchMaxPooledStrings     = 65536
)

// tcamV5MinLZChunkSize controls the maximum uncompressed chunk size for TCAM v5
// MinLZ framing. Production uses 4 MiB; non-parallel tests may override it
// temporarily to exercise multi-chunk on-disk payloads without >8 MiB fixtures.
var tcamV5MinLZChunkSize = tcamV5DefaultMinLZChunkSize

type tcamV5DecodeScratch struct {
	decomp  []byte
	strings [][]byte
}

var tcamV5DecodeScratchPool = sync.Pool{
	New: func() any {
		return &tcamV5DecodeScratch{}
	},
}

func getTCAMV5DecodeScratch() *tcamV5DecodeScratch {
	return tcamV5DecodeScratchPool.Get().(*tcamV5DecodeScratch)
}

func putTCAMV5DecodeScratch(s *tcamV5DecodeScratch) {
	if s == nil {
		return
	}
	clear(s.strings)
	s.strings = s.strings[:0]
	if cap(s.strings) > tcamV5ScratchMaxPooledStrings {
		s.strings = nil
	}
	if cap(s.decomp) > tcamV5ScratchMaxPooledDecompBytes {
		s.decomp = nil
	} else {
		s.decomp = s.decomp[:0]
	}
	tcamV5DecodeScratchPool.Put(s)
}

type columnAggregateMetadataEntry struct {
	Group string
	Hour  int
	Count int
	Min   int64
	Max   int64
}

type columnAggregateMetadataAsset struct {
	Collection        string
	Namespace         string
	Generation        uint64
	PartID            uint64
	AppliedCommandLSN uint64
	SchemaHash        uint64
	AggregateName     string
	GroupColumn       string
	ValueColumn       string
	Predicates        []ColumnPhysicalQueryPredicate
	Rows              int
	Entries           []columnAggregateMetadataEntry
}

type columnAggregateMetadataBuildSpec struct {
	aggregate         ColumnAggregateMetadata
	groupIdx          int
	valueIdx          int
	predicateSpecs    []columnAggregateMetadataPredicateSpec
	predicateCoverage []ColumnPhysicalQueryPredicate
	predicateKey      string
}

type columnAggregateMetadataEntryKey struct {
	group string
	hour  int
}

type columnAggregateMetadataAccumulatorKind uint8

const (
	columnAggregateMetadataAccumulatorCount columnAggregateMetadataAccumulatorKind = iota + 1
	columnAggregateMetadataAccumulatorGroupHourCount
	columnAggregateMetadataAccumulatorMinMax
)

type columnAggregateMetadataAccumulatorKey struct {
	kind         columnAggregateMetadataAccumulatorKind
	groupIdx     int
	valueIdx     int
	predicateKey string
}

type columnAggregateMetadataAccumulator struct {
	spec             columnAggregateMetadataBuildSpec
	kind             columnAggregateMetadataAccumulatorKind
	entries          []columnAggregateMetadataEntry
	indexByGroup     map[string]int
	indexByGroupHour map[columnAggregateMetadataEntryKey]int
	lastGroup        string
	lastHour         int
	lastIdx          int
}

func encodeColumnAggregateMetadataAsset(asset columnAggregateMetadataAsset) ([]byte, error) {
	if asset.Collection == "" || asset.Namespace == "" || asset.AggregateName == "" || asset.GroupColumn == "" {
		return nil, errors.New("collections: aggregate metadata asset requires collection, namespace, name, and group column")
	}
	if asset.Generation == 0 || asset.PartID == 0 {
		return nil, errors.New("collections: aggregate metadata asset requires generation and part_id")
	}
	if asset.Rows < 0 {
		return nil, errors.New("collections: aggregate metadata asset rows must be non-negative")
	}
	rawPayload, err := encodeTCAMV5Payload(asset.Entries)
	if err != nil {
		return nil, err
	}
	codec := tcamV5CodecRaw
	encodedPayload := rawPayload
	if len(rawPayload) >= tcamV5MinCompressBytes {
		comp, ok, compErr := compressTCAMV5PayloadMinLZ(rawPayload)
		if compErr != nil {
			return nil, compErr
		}
		if ok {
			codec = tcamV5CodecMinLZChunked
			encodedPayload = comp
		}
	}

	headerSize := columnAggregateMetadataHeaderEncodedSize(asset)
	var b bytes.Buffer
	b.Grow(headerSize + tcamV5PayloadEnvelopeSize + len(encodedPayload))
	writeManifestUint32(&b, columnAggregateMetadataAssetMagic)
	writeManifestUint16(&b, columnAggregateMetadataAssetVersion)
	writeManifestString(&b, asset.Collection)
	writeManifestString(&b, asset.Namespace)
	writeManifestUint64(&b, asset.Generation)
	writeManifestUint64(&b, asset.PartID)
	writeManifestUint64(&b, asset.AppliedCommandLSN)
	writeManifestUint64(&b, asset.SchemaHash)
	writeManifestString(&b, asset.AggregateName)
	writeManifestString(&b, asset.GroupColumn)
	writeManifestString(&b, asset.ValueColumn)
	writeManifestUint64(&b, uint64(len(asset.Predicates)))
	for _, predicate := range asset.Predicates {
		kind := columnPhysicalQueryPredicateKindOrDefault(predicate.Kind)
		writeManifestString(&b, predicate.Column)
		writeManifestString(&b, string(kind))
		if kind == ColumnPhysicalQueryPredicateInList {
			writeManifestUint64(&b, uint64(len(predicate.Values)))
			for _, value := range predicate.Values {
				writeManifestString(&b, value)
			}
		} else {
			writeManifestUint64(&b, 1)
			writeManifestString(&b, predicate.Value)
		}
	}
	writeManifestUint64(&b, uint64(asset.Rows))
	writeManifestUint64(&b, uint64(len(asset.Entries)))
	_ = b.WriteByte(codec)
	writeManifestUint32(&b, uint32(len(rawPayload)))
	writeManifestUint32(&b, uint32(len(encodedPayload)))
	_, _ = b.Write(encodedPayload)
	return b.Bytes(), nil
}

func encodeTCAMV5Payload(entries []columnAggregateMetadataEntry) ([]byte, error) {
	if len(entries) == 0 {
		return []byte{0}, nil
	}
	if len(entries) > maxTCAMV5UncompressedPayloadBytes/tcamV5MinBytesPerEntry {
		return nil, fmt.Errorf("collections: TCAM v5 entry count=%d exceeds maximum payload capacity", len(entries))
	}
	if len(entries) == 1 {
		entry := entries[0]
		if entry.Count <= 0 {
			return nil, errors.New("collections: aggregate metadata asset entry count must be positive")
		}
		if entry.Hour < 0 || entry.Hour >= 24 {
			return nil, errors.New("collections: aggregate metadata asset entry hour must be in [0, 23]")
		}
		payloadCap := 1 + tcamV5UvarintSize(uint64(len(entry.Group))) + len(entry.Group) + 1 + 1 + 10 + 10 + 10
		if payloadCap > maxTCAMV5UncompressedPayloadBytes {
			payloadCap = maxTCAMV5UncompressedPayloadBytes
		}
		raw := make([]byte, 0, payloadCap)
		raw = append(raw, 1) // StringCount = 1
		raw = binary.AppendUvarint(raw, uint64(len(entry.Group)))
		raw = append(raw, entry.Group...)
		raw = append(raw, 0) // groupIdx = 0
		raw = append(raw, byte(entry.Hour))
		raw = binary.AppendUvarint(raw, uint64(entry.Count))
		raw = binary.AppendVarint(raw, entry.Min)
		raw = binary.AppendVarint(raw, int64(uint64(entry.Max)-uint64(entry.Min)))
		if len(raw) > maxTCAMV5UncompressedPayloadBytes {
			return nil, fmt.Errorf("collections: TCAM v5 uncompressed payload length=%d exceeds cap %d", len(raw), maxTCAMV5UncompressedPayloadBytes)
		}
		return raw, nil
	}

	capHint := len(entries)
	if len(entries) > 256 && (entries[0].Hour != 0 || entries[1].Hour != 0) {
		capHint = len(entries)/4 + 16
	}
	groupIndices := make([]uint32, len(entries))
	stringTable := make([]string, 0, capHint)
	stringIndex := make(map[string]uint32, capHint)
	stringBytesTotal := 0
	var prevGroup string
	var prevIdx uint32
	for i, entry := range entries {
		if entry.Count <= 0 {
			return nil, errors.New("collections: aggregate metadata asset entry count must be positive")
		}
		if entry.Hour < 0 || entry.Hour >= 24 {
			return nil, errors.New("collections: aggregate metadata asset entry hour must be in [0, 23]")
		}
		if i > 0 && entry.Group == prevGroup {
			groupIndices[i] = prevIdx
			continue
		}
		idx, ok := stringIndex[entry.Group]
		if !ok {
			idx = uint32(len(stringTable))
			stringTable = append(stringTable, entry.Group)
			stringIndex[entry.Group] = idx
			stringBytesTotal += tcamV5UvarintSize(uint64(len(entry.Group))) + len(entry.Group)
		}
		groupIndices[i] = idx
		prevGroup = entry.Group
		prevIdx = idx
	}

	payloadCap := tcamV5UvarintSize(uint64(len(stringTable))) + stringBytesTotal + len(entries)*12
	if payloadCap > maxTCAMV5UncompressedPayloadBytes {
		payloadCap = maxTCAMV5UncompressedPayloadBytes
	}
	raw := make([]byte, 0, payloadCap)
	raw = binary.AppendUvarint(raw, uint64(len(stringTable)))
	for _, s := range stringTable {
		raw = binary.AppendUvarint(raw, uint64(len(s)))
		raw = append(raw, s...)
	}
	for i, entry := range entries {
		raw = binary.AppendUvarint(raw, uint64(groupIndices[i]))
		raw = append(raw, byte(entry.Hour))
		raw = binary.AppendUvarint(raw, uint64(entry.Count))
		raw = binary.AppendVarint(raw, entry.Min)
		raw = binary.AppendVarint(raw, int64(uint64(entry.Max)-uint64(entry.Min)))
	}
	if len(raw) > maxTCAMV5UncompressedPayloadBytes {
		return nil, fmt.Errorf("collections: TCAM v5 uncompressed payload length=%d exceeds cap %d", len(raw), maxTCAMV5UncompressedPayloadBytes)
	}
	return raw, nil
}

func compressTCAMV5PayloadMinLZ(raw []byte) ([]byte, bool, error) {
	maxWorthwhile := len(raw) * 9 / 10
	if maxWorthwhile <= 4 {
		return nil, false, nil
	}
	chunkSize := tcamV5MinLZChunkSize
	if chunkSize <= 0 || chunkSize > minlz.MaxBlockSize {
		chunkSize = tcamV5DefaultMinLZChunkSize
	}
	framed := make([]byte, 0, maxWorthwhile)
	var chunkBuf []byte
	for off := 0; off < len(raw); off += chunkSize {
		end := off + chunkSize
		if end > len(raw) {
			end = len(raw)
		}
		src := raw[off:end]
		maxEnc := minlz.MaxEncodedLen(len(src))
		if maxEnc < 0 {
			return nil, false, fmt.Errorf("collections: TCAM v5 minlz chunk size=%d exceeds max block size %d", len(src), minlz.MaxBlockSize)
		}
		if cap(chunkBuf) < maxEnc {
			chunkBuf = make([]byte, maxEnc)
		} else {
			chunkBuf = chunkBuf[:maxEnc]
		}
		compChunk, err := minlz.Encode(chunkBuf, src, minlz.LevelFastestSIMD)
		if err != nil {
			return nil, false, fmt.Errorf("collections: TCAM v5 minlz encode: %w", err)
		}
		if len(framed)+4+len(compChunk) >= maxWorthwhile {
			return nil, false, nil
		}
		framed = binary.BigEndian.AppendUint32(framed, uint32(len(compChunk)))
		framed = append(framed, compChunk...)
	}
	if len(framed) >= maxWorthwhile {
		return nil, false, nil
	}
	return framed, true, nil
}

func decompressTCAMV5PayloadMinLZ(compPayload []byte, uncompressedLen uint32, scratch *tcamV5DecodeScratch) ([]byte, error) {
	// Pass 1: validate all chunk headers and exact total decoded length before
	// allocating or resizing the decompression buffer.
	var totalDecoded uint64
	chunkCount := 0
	for pos := 0; pos < len(compPayload); {
		if len(compPayload)-pos < 4 {
			return nil, errors.New("collections: truncated TCAM v5 minlz chunk header")
		}
		chunkLen := binary.BigEndian.Uint32(compPayload[pos:])
		pos += 4
		if chunkLen == 0 || uint64(chunkLen) > uint64(len(compPayload)-pos) {
			return nil, errors.New("collections: truncated TCAM v5 minlz chunk payload")
		}
		chunk := compPayload[pos : pos+int(chunkLen)]
		pos += int(chunkLen)
		isMLZ, decodedLen, err := minlz.IsMinLZ(chunk)
		if err != nil {
			return nil, fmt.Errorf("collections: invalid TCAM v5 minlz chunk: %w", err)
		}
		if !isMLZ {
			return nil, errors.New("collections: TCAM v5 chunk payload is not valid minlz")
		}
		if decodedLen <= 0 || decodedLen > minlz.MaxBlockSize {
			return nil, fmt.Errorf("collections: TCAM v5 minlz chunk decoded length=%d outside (0, %d]", decodedLen, minlz.MaxBlockSize)
		}
		totalDecoded += uint64(decodedLen)
		if totalDecoded > uint64(uncompressedLen) {
			return nil, fmt.Errorf("collections: TCAM v5 minlz decoded length exceeds header uncompressed length=%d", uncompressedLen)
		}
		chunkCount++
	}
	if chunkCount == 0 || totalDecoded != uint64(uncompressedLen) {
		return nil, fmt.Errorf("collections: TCAM v5 minlz decoded length=%d want %d", totalDecoded, uncompressedLen)
	}

	targetLen := int(uncompressedLen)
	if cap(scratch.decomp) < targetLen {
		scratch.decomp = make([]byte, targetLen)
	} else {
		scratch.decomp = scratch.decomp[:targetLen]
	}

	// Pass 2: decode chunks directly into scratch.decomp.
	outPos := 0
	for pos := 0; pos < len(compPayload); {
		chunkLen := int(binary.BigEndian.Uint32(compPayload[pos:]))
		pos += 4
		chunk := compPayload[pos : pos+chunkLen]
		pos += chunkLen
		_, decodedLen, err := minlz.IsMinLZ(chunk)
		if err != nil {
			return nil, fmt.Errorf("collections: invalid TCAM v5 minlz chunk: %w", err)
		}
		dst := scratch.decomp[outPos : outPos+decodedLen : outPos+decodedLen]
		out, err := minlz.Decode(dst, chunk)
		if err != nil {
			return nil, fmt.Errorf("collections: decode TCAM v5 minlz chunk: %w", err)
		}
		if len(out) != decodedLen {
			return nil, fmt.Errorf("collections: TCAM v5 minlz decoded chunk length=%d want %d", len(out), decodedLen)
		}
		if len(out) > 0 && &out[0] != &scratch.decomp[outPos] {
			copy(scratch.decomp[outPos:outPos+decodedLen], out)
		}
		outPos += decodedLen
	}
	if outPos != targetLen {
		return nil, fmt.Errorf("collections: TCAM v5 minlz decoded total=%d want %d", outPos, targetLen)
	}
	return scratch.decomp[:targetLen], nil
}

func readTCAMV5Uvarint(b []byte, pos *int) (uint64, bool) {
	p := *pos
	if p >= len(b) {
		return 0, false
	}
	if c := b[p]; c < 0x80 {
		*pos = p + 1
		return uint64(c), true
	}
	v, n := binary.Uvarint(b[p:])
	if n <= 0 {
		return 0, false
	}
	*pos = p + n
	return v, true
}

func readTCAMV5Varint(b []byte, pos *int) (int64, bool) {
	ux, ok := readTCAMV5Uvarint(b, pos)
	if !ok {
		return 0, false
	}
	x := int64(ux >> 1)
	if ux&1 != 0 {
		x = ^x
	}
	return x, true
}

func tcamV5UvarintSize(v uint64) int {
	n := 1
	for v >= 0x80 {
		v >>= 7
		n++
	}
	return n
}

func tcamV5VarintSize(v int64) int {
	ux := uint64(v) << 1
	if v < 0 {
		ux = ^ux
	}
	return tcamV5UvarintSize(ux)
}

func columnAggregateMetadataHeaderEncodedSize(asset columnAggregateMetadataAsset) int {
	size := 4 + 2
	size += manifestStringEncodedSize(asset.Collection)
	size += manifestStringEncodedSize(asset.Namespace)
	size += 4 * 8
	size += manifestStringEncodedSize(asset.AggregateName)
	size += manifestStringEncodedSize(asset.GroupColumn)
	size += manifestStringEncodedSize(asset.ValueColumn)
	size += 8
	for _, predicate := range asset.Predicates {
		kind := columnPhysicalQueryPredicateKindOrDefault(predicate.Kind)
		size += manifestStringEncodedSize(predicate.Column)
		size += manifestStringEncodedSize(string(kind))
		size += 8
		if kind == ColumnPhysicalQueryPredicateInList {
			for _, value := range predicate.Values {
				size += manifestStringEncodedSize(value)
			}
		} else {
			size += manifestStringEncodedSize(predicate.Value)
		}
	}
	size += 2 * 8
	return size
}

// columnAggregateMetadataEncodedSize returns the exact uncompressed upper bound
// (assuming no string deduplication and no MinLZ compression) for encoding
// asset as TCAM v5. For tiny uncompressed assets with unique groups this equals
// len(encoded) exactly; deduplicated or MinLZ-compressed assets are <= this bound.
func columnAggregateMetadataEncodedSize(asset columnAggregateMetadataAsset) int {
	size := columnAggregateMetadataHeaderEncodedSize(asset) + tcamV5PayloadEnvelopeSize
	size += tcamV5UvarintSize(uint64(len(asset.Entries)))
	for i, entry := range asset.Entries {
		size += tcamV5UvarintSize(uint64(len(entry.Group))) + len(entry.Group)
		size += tcamV5UvarintSize(uint64(i))
		size += 1 // hour
		if entry.Count < 0 {
			size += binary.MaxVarintLen64
		} else {
			size += tcamV5UvarintSize(uint64(entry.Count))
		}
		size += tcamV5VarintSize(entry.Min)
		size += tcamV5VarintSize(int64(uint64(entry.Max) - uint64(entry.Min)))
	}
	return size
}

// The original metadata decoder remains authoritative. These finite byte/count
// bounds must precede its slices, including malformed count-only asset headers.
func columnAggregateMetadataCountsFit(raw []byte) error {
	cur := manifestCursor{raw: raw}
	if cur.u32() != columnAggregateMetadataAssetMagic {
		return nil // preserve the original decoder's magic diagnostic
	}
	version := cur.u16()
	if version == 0 || version > columnAggregateMetadataAssetVersion {
		return nil // preserve the original decoder's version diagnostic
	}
	cur.stringBytes()
	cur.stringBytes()
	cur.u64()
	cur.u64()
	cur.u64()
	cur.u64()
	cur.stringBytes()
	cur.stringBytes()
	cur.stringBytes()
	if version >= 2 {
		count := cur.u64()
		// Each predicate has two length prefixes and a value-count word.
		if cur.err != nil {
			return cur.err
		}
		if count > uint64((len(raw)-cur.pos)/24) {
			return errors.New("collections: aggregate metadata predicate count exceeds asset bytes")
		}
		for i := uint64(0); i < count; i++ {
			cur.stringBytes()
			cur.stringBytes()
			values := cur.u64()
			if cur.err != nil {
				return cur.err
			}
			if values == 0 || values > columnPhysicalQueryMaxPredicateValues || values > uint64((len(raw)-cur.pos)/8) {
				return errors.New("collections: aggregate metadata value count exceeds asset bytes")
			}
			for j := uint64(0); j < values; j++ {
				cur.stringBytes()
			}
		}
	}
	cur.u64() // rows: semantic checks belong to the original decoder
	entries := cur.u64()
	if cur.err != nil {
		return cur.err
	}
	if version >= 5 {
		if len(raw)-cur.pos < tcamV5PayloadEnvelopeSize {
			return errors.New("collections: short TCAM v5 aggregate metadata payload header")
		}
		codec := raw[cur.pos]
		cur.pos++
		uncompressedLen := cur.u32()
		compressedLen := cur.u32()
		if cur.err != nil {
			return cur.err
		}
		if codec != tcamV5CodecRaw && codec != tcamV5CodecMinLZChunked {
			return fmt.Errorf("collections: unsupported TCAM v5 payload codec=%d", codec)
		}
		if uncompressedLen == 0 || uncompressedLen > maxTCAMV5UncompressedPayloadBytes {
			return fmt.Errorf("collections: TCAM v5 uncompressed payload length=%d outside (0, %d]", uncompressedLen, maxTCAMV5UncompressedPayloadBytes)
		}
		if uint64(compressedLen) != uint64(len(raw)-cur.pos) {
			return fmt.Errorf("collections: TCAM v5 compressed payload length=%d does not match remaining asset bytes=%d", compressedLen, len(raw)-cur.pos)
		}
		if codec == tcamV5CodecRaw && compressedLen != uncompressedLen {
			return fmt.Errorf("collections: TCAM v5 raw payload compressed_len=%d want uncompressed_len=%d", compressedLen, uncompressedLen)
		}
		if entries > uint64(uncompressedLen)/tcamV5MinBytesPerEntry {
			return errors.New("collections: aggregate metadata entry count exceeds uncompressed payload bytes")
		}
		return nil
	}
	width := 32 // string prefix plus count/min/max
	if version >= 4 {
		width += 8
	}
	if entries > uint64((len(raw)-cur.pos)/width) {
		return errors.New("collections: aggregate metadata entry count exceeds asset bytes")
	}
	return nil
}

func resolveTCAMV5Payload(raw []byte, cur *manifestCursor, scratch *tcamV5DecodeScratch) ([]byte, error) {
	if len(raw)-cur.pos < tcamV5PayloadEnvelopeSize {
		return nil, errors.New("collections: short TCAM v5 aggregate metadata payload header")
	}
	codec := raw[cur.pos]
	cur.pos++
	uncompressedLen := cur.u32()
	compressedLen := cur.u32()
	if cur.err != nil {
		return nil, cur.err
	}
	if codec != tcamV5CodecRaw && codec != tcamV5CodecMinLZChunked {
		return nil, fmt.Errorf("collections: unsupported TCAM v5 payload codec=%d", codec)
	}
	if uncompressedLen == 0 || uncompressedLen > maxTCAMV5UncompressedPayloadBytes {
		return nil, fmt.Errorf("collections: TCAM v5 uncompressed payload length=%d outside (0, %d]", uncompressedLen, maxTCAMV5UncompressedPayloadBytes)
	}
	if uint64(compressedLen) != uint64(len(raw)-cur.pos) {
		return nil, fmt.Errorf("collections: TCAM v5 compressed payload length=%d does not match remaining asset bytes=%d", compressedLen, len(raw)-cur.pos)
	}
	encodedPayload := raw[cur.pos : cur.pos+int(compressedLen)]
	cur.pos += int(compressedLen)
	if codec == tcamV5CodecRaw {
		if compressedLen != uncompressedLen {
			return nil, fmt.Errorf("collections: TCAM v5 raw payload compressed_len=%d want uncompressed_len=%d", compressedLen, uncompressedLen)
		}
		return encodedPayload, nil
	}
	return decompressTCAMV5PayloadMinLZ(encodedPayload, uncompressedLen, scratch)
}

func decodeTCAMV5PayloadEntries(payload []byte, entryCount int) ([]columnAggregateMetadataEntry, error) {
	pos := 0
	stringCount, ok := readTCAMV5Uvarint(payload, &pos)
	if !ok {
		return nil, errors.New("collections: short TCAM v5 aggregate metadata string count")
	}
	if entryCount == 0 {
		if stringCount != 0 {
			return nil, fmt.Errorf("collections: TCAM v5 empty asset has non-zero string count=%d", stringCount)
		}
		if pos != len(payload) {
			return nil, errors.New("collections: trailing bytes in TCAM v5 aggregate metadata payload")
		}
		return make([]columnAggregateMetadataEntry, 0), nil
	}
	if stringCount == 0 || stringCount > uint64(entryCount) {
		return nil, fmt.Errorf("collections: TCAM v5 string count=%d outside [1, %d]", stringCount, entryCount)
	}
	stringsTable := make([]string, int(stringCount))
	for i := 0; i < int(stringCount); i++ {
		strLen, ok := readTCAMV5Uvarint(payload, &pos)
		if !ok || strLen > uint64(len(payload)-pos) {
			return nil, errors.New("collections: short TCAM v5 aggregate metadata string")
		}
		stringsTable[i] = string(payload[pos : pos+int(strLen)])
		pos += int(strLen)
	}
	entries := make([]columnAggregateMetadataEntry, 0, entryCount)
	for i := 0; i < entryCount; i++ {
		groupIdx, ok := readTCAMV5Uvarint(payload, &pos)
		if !ok {
			return nil, errors.New("collections: short TCAM v5 aggregate metadata entry group index")
		}
		if groupIdx >= stringCount {
			return nil, fmt.Errorf("collections: TCAM v5 entry group index=%d out of range string_count=%d", groupIdx, stringCount)
		}
		if pos >= len(payload) {
			return nil, errors.New("collections: short TCAM v5 aggregate metadata entry hour")
		}
		hour := payload[pos]
		pos++
		if hour >= 24 {
			return nil, errors.New("collections: aggregate metadata asset entry hour is outside [0, 23]")
		}
		count, ok := readTCAMV5Uvarint(payload, &pos)
		if !ok {
			return nil, errors.New("collections: short TCAM v5 aggregate metadata entry count")
		}
		if count == 0 || count > uint64(maxCollectionInt) {
			return nil, errors.New("collections: aggregate metadata asset entry count overflows int or is zero")
		}
		minVal, ok := readTCAMV5Varint(payload, &pos)
		if !ok {
			return nil, errors.New("collections: short TCAM v5 aggregate metadata entry min")
		}
		maxDelta, ok := readTCAMV5Varint(payload, &pos)
		if !ok {
			return nil, errors.New("collections: short TCAM v5 aggregate metadata entry max delta")
		}
		maxVal := int64(uint64(minVal) + uint64(maxDelta))
		entries = append(entries, columnAggregateMetadataEntry{
			Group: stringsTable[int(groupIdx)],
			Hour:  int(hour),
			Count: int(count),
			Min:   minVal,
			Max:   maxVal,
		})
	}
	if pos != len(payload) {
		return nil, errors.New("collections: trailing bytes in TCAM v5 aggregate metadata payload")
	}
	return entries, nil
}

func decodeTCAMV5PayloadInto(payload []byte, entryCount int, scratch *tcamV5DecodeScratch, acc *columnPhysicalQueryMetadataAccumulator) error {
	pos := 0
	stringCount, ok := readTCAMV5Uvarint(payload, &pos)
	if !ok {
		return errors.New("collections: short TCAM v5 aggregate metadata string count")
	}
	if entryCount == 0 {
		if stringCount != 0 {
			return fmt.Errorf("collections: TCAM v5 empty asset has non-zero string count=%d", stringCount)
		}
		if pos != len(payload) {
			return errors.New("collections: trailing bytes in TCAM v5 aggregate metadata payload")
		}
		return nil
	}
	if stringCount == 0 || stringCount > uint64(entryCount) {
		return fmt.Errorf("collections: TCAM v5 string count=%d outside [1, %d]", stringCount, entryCount)
	}
	sc := int(stringCount)
	if cap(scratch.strings) < sc {
		scratch.strings = make([][]byte, sc)
	} else {
		scratch.strings = scratch.strings[:sc]
	}
	stringsTable := scratch.strings
	for i := 0; i < sc; i++ {
		strLen, ok := readTCAMV5Uvarint(payload, &pos)
		if !ok || strLen > uint64(len(payload)-pos) {
			return errors.New("collections: short TCAM v5 aggregate metadata string")
		}
		stringsTable[i] = payload[pos : pos+int(strLen)]
		pos += int(strLen)
	}
	if acc != nil {
		acc.ensureCapacity(entryCount)
	}
	for i := 0; i < entryCount; i++ {
		groupIdx, ok := readTCAMV5Uvarint(payload, &pos)
		if !ok {
			return errors.New("collections: short TCAM v5 aggregate metadata entry group index")
		}
		if groupIdx >= stringCount {
			return fmt.Errorf("collections: TCAM v5 entry group index=%d out of range string_count=%d", groupIdx, stringCount)
		}
		if pos >= len(payload) {
			return errors.New("collections: short TCAM v5 aggregate metadata entry hour")
		}
		hour := payload[pos]
		pos++
		if hour >= 24 {
			return errors.New("collections: aggregate metadata asset entry hour is outside [0, 23]")
		}
		count, ok := readTCAMV5Uvarint(payload, &pos)
		if !ok {
			return errors.New("collections: short TCAM v5 aggregate metadata entry count")
		}
		if count == 0 || count > uint64(maxCollectionInt) {
			return errors.New("collections: aggregate metadata asset entry count overflows int or is zero")
		}
		minVal, ok := readTCAMV5Varint(payload, &pos)
		if !ok {
			return errors.New("collections: short TCAM v5 aggregate metadata entry min")
		}
		maxDelta, ok := readTCAMV5Varint(payload, &pos)
		if !ok {
			return errors.New("collections: short TCAM v5 aggregate metadata entry max delta")
		}
		maxVal := int64(uint64(minVal) + uint64(maxDelta))
		if acc != nil {
			acc.addDecoded(stringsTable[int(groupIdx)], int(hour), int(count), minVal, maxVal)
		}
	}
	if pos != len(payload) {
		return errors.New("collections: trailing bytes in TCAM v5 aggregate metadata payload")
	}
	return nil
}

func decodeColumnAggregateMetadataAsset(raw []byte, ref ColumnAssetRef, cfg ColumnStoreConfig, collection, name string) (columnAggregateMetadataAsset, error) {
	if err := columnAggregateMetadataCountsFit(raw); err != nil {
		return columnAggregateMetadataAsset{}, err
	}
	cur := manifestCursor{raw: raw}
	if magic := cur.u32(); magic != columnAggregateMetadataAssetMagic {
		return columnAggregateMetadataAsset{}, fmt.Errorf("collections: bad aggregate metadata asset magic=0x%08x", magic)
	}
	version := cur.u16()
	if version == 0 || version > columnAggregateMetadataAssetVersion {
		return columnAggregateMetadataAsset{}, fmt.Errorf("collections: unsupported aggregate metadata asset version=%d", version)
	}
	asset := columnAggregateMetadataAsset{
		Collection:        cur.string(),
		Namespace:         cur.string(),
		Generation:        cur.u64(),
		PartID:            cur.u64(),
		AppliedCommandLSN: cur.u64(),
		SchemaHash:        cur.u64(),
		AggregateName:     cur.string(),
		GroupColumn:       cur.string(),
		ValueColumn:       cur.string(),
	}
	if version >= 2 {
		predicateCount := cur.u64()
		if err := cur.err; err != nil {
			return columnAggregateMetadataAsset{}, err
		}
		if predicateCount > uint64(maxCollectionInt) {
			return columnAggregateMetadataAsset{}, errors.New("collections: aggregate metadata asset predicate count overflows int")
		}
		asset.Predicates = make([]ColumnPhysicalQueryPredicate, 0, int(predicateCount))
		for i := 0; i < int(predicateCount); i++ {
			column := cur.string()
			kind := ColumnPhysicalQueryPredicateKind(cur.string())
			valueCount := cur.u64()
			if err := cur.err; err != nil {
				return columnAggregateMetadataAsset{}, err
			}
			if valueCount == 0 || valueCount > uint64(columnPhysicalQueryMaxPredicateValues) {
				return columnAggregateMetadataAsset{}, errors.New("collections: aggregate metadata asset predicate value count is zero or too large")
			}
			values := make([]string, int(valueCount))
			for valueIdx := range values {
				values[valueIdx] = cur.string()
			}
			if err := cur.err; err != nil {
				return columnAggregateMetadataAsset{}, err
			}
			predicate := ColumnPhysicalQueryPredicate{Column: column, Kind: kind}
			if kind == ColumnPhysicalQueryPredicateInList {
				predicate.Values = values
			} else {
				if valueCount != 1 {
					return columnAggregateMetadataAsset{}, errors.New("collections: aggregate metadata asset equality predicate has multiple values")
				}
				predicate.Value = values[0]
			}
			asset.Predicates = append(asset.Predicates, predicate)
		}
	}
	rows := cur.u64()
	entryCount := cur.u64()
	if err := cur.err; err != nil {
		return columnAggregateMetadataAsset{}, err
	}
	if rows > uint64(maxCollectionInt) || entryCount > uint64(maxCollectionInt) {
		return columnAggregateMetadataAsset{}, errors.New("collections: aggregate metadata asset counts overflow int")
	}
	asset.Rows = int(rows)
	if ref.Kind != ColumnAssetKindTCS1AggregateMetadata {
		return columnAggregateMetadataAsset{}, fmt.Errorf("collections: aggregate metadata asset ref kind=%q want %q", ref.Kind, ColumnAssetKindTCS1AggregateMetadata)
	}
	if asset.Collection != collection {
		return columnAggregateMetadataAsset{}, fmt.Errorf("collections: aggregate metadata asset collection=%q want %q", asset.Collection, collection)
	}
	if cfg.AssetManager == nil {
		return columnAggregateMetadataAsset{}, errors.New("collections: aggregate metadata asset requires column asset manager")
	}
	if asset.Namespace != cfg.AssetManager.Namespace {
		return columnAggregateMetadataAsset{}, fmt.Errorf("collections: aggregate metadata asset namespace=%q want %q", asset.Namespace, cfg.AssetManager.Namespace)
	}
	if asset.Generation != ref.Generation || asset.PartID != ref.PartID {
		return columnAggregateMetadataAsset{}, fmt.Errorf("collections: aggregate metadata asset generation/part mismatch generation=%d/%d part=%d/%d", asset.Generation, ref.Generation, asset.PartID, ref.PartID)
	}
	if asset.SchemaHash != cfg.SchemaHash {
		return columnAggregateMetadataAsset{}, fmt.Errorf("collections: aggregate metadata asset schema_hash=%d want %d", asset.SchemaHash, cfg.SchemaHash)
	}
	if asset.AppliedCommandLSN > cfg.RecoveryAuthoritativeAppliedCommandLSN {
		return columnAggregateMetadataAsset{}, fmt.Errorf("collections: aggregate metadata asset applied_command_lsn=%d is newer than recovery applied_command_lsn=%d", asset.AppliedCommandLSN, cfg.RecoveryAuthoritativeAppliedCommandLSN)
	}
	if asset.AggregateName != name {
		return columnAggregateMetadataAsset{}, fmt.Errorf("collections: aggregate metadata asset name=%q want %q", asset.AggregateName, name)
	}
	predicateCoverage, err := columnAggregateMetadataCanonicalPredicates(cfg, asset.Predicates)
	if err != nil {
		return columnAggregateMetadataAsset{}, fmt.Errorf("collections: aggregate metadata asset predicate coverage is invalid: %w", err)
	}
	asset.Predicates = predicateCoverage
	if version >= 5 {
		scratch := getTCAMV5DecodeScratch()
		defer putTCAMV5DecodeScratch(scratch)
		payload, err := resolveTCAMV5Payload(raw, &cur, scratch)
		if err != nil {
			return columnAggregateMetadataAsset{}, err
		}
		entries, err := decodeTCAMV5PayloadEntries(payload, int(entryCount))
		if err != nil {
			return columnAggregateMetadataAsset{}, err
		}
		asset.Entries = entries
		return asset, nil
	}
	asset.Entries = make([]columnAggregateMetadataEntry, 0, int(entryCount))
	for i := 0; i < int(entryCount); i++ {
		group := cur.string()
		hour := uint64(0)
		if version >= 4 {
			hour = cur.u64()
		}
		count := cur.u64()
		min := int64(cur.u64())
		max := int64(cur.u64())
		if err := cur.err; err != nil {
			return columnAggregateMetadataAsset{}, err
		}
		if count == 0 || count > uint64(maxCollectionInt) {
			return columnAggregateMetadataAsset{}, errors.New("collections: aggregate metadata asset entry count overflows int or is zero")
		}
		if hour >= 24 {
			return columnAggregateMetadataAsset{}, errors.New("collections: aggregate metadata asset entry hour is outside [0, 23]")
		}
		asset.Entries = append(asset.Entries, columnAggregateMetadataEntry{Group: group, Hour: int(hour), Count: int(count), Min: min, Max: max})
	}
	if cur.pos != len(raw) {
		return columnAggregateMetadataAsset{}, errors.New("collections: trailing bytes in aggregate metadata asset")
	}
	return asset, nil
}

// decodeColumnAggregateMetadataAssetInto validates a TCAM aggregate metadata
// asset header, identity, and predicate coverage, then streams its entries into
// acc without allocating an intermediate entry slice, closure, or per-entry
// strings. If an error occurs mid-stream (e.g. invalid entry count or trailing
// bytes), acc may have already observed earlier entries, so callers must
// discard accumulator state on any non-nil error.
// The returned planMismatch boolean is true only when the asset decoded cleanly
// but its columns or predicates do not match req/aggregate (not a decode miss).
func decodeColumnAggregateMetadataAssetInto(
	raw []byte,
	ref ColumnAssetRef,
	cfg ColumnStoreConfig,
	collection string,
	aggregate ColumnAggregateMetadata,
	req ColumnPhysicalQueryRequest,
	acc *columnPhysicalQueryMetadataAccumulator,
) (int, int, bool, error) {
	if err := columnAggregateMetadataCountsFit(raw); err != nil {
		return 0, 0, false, err
	}
	cur := manifestCursor{raw: raw}
	if magic := cur.u32(); magic != columnAggregateMetadataAssetMagic {
		return 0, 0, false, fmt.Errorf("collections: bad aggregate metadata asset magic=0x%08x", magic)
	}
	version := cur.u16()
	if version == 0 || version > columnAggregateMetadataAssetVersion {
		return 0, 0, false, fmt.Errorf("collections: unsupported aggregate metadata asset version=%d", version)
	}
	collectionBytes := cur.stringBytes()
	namespaceBytes := cur.stringBytes()
	generation := cur.u64()
	partID := cur.u64()
	appliedCommandLSN := cur.u64()
	schemaHash := cur.u64()
	aggregateNameBytes := cur.stringBytes()
	groupColumnBytes := cur.stringBytes()
	valueColumnBytes := cur.stringBytes()
	var rawPredicates []ColumnPhysicalQueryPredicate
	if version >= 2 {
		predicateCount := cur.u64()
		if err := cur.err; err != nil {
			return 0, 0, false, err
		}
		if predicateCount > uint64(maxCollectionInt) {
			return 0, 0, false, errors.New("collections: aggregate metadata asset predicate count overflows int")
		}
		if predicateCount > 0 {
			rawPredicates = make([]ColumnPhysicalQueryPredicate, 0, int(predicateCount))
			for i := 0; i < int(predicateCount); i++ {
				column := cur.string()
				kind := ColumnPhysicalQueryPredicateKind(cur.string())
				valueCount := cur.u64()
				if err := cur.err; err != nil {
					return 0, 0, false, err
				}
				if valueCount == 0 || valueCount > uint64(columnPhysicalQueryMaxPredicateValues) {
					return 0, 0, false, errors.New("collections: aggregate metadata asset predicate value count is zero or too large")
				}
				values := make([]string, int(valueCount))
				for valueIdx := range values {
					values[valueIdx] = cur.string()
				}
				if err := cur.err; err != nil {
					return 0, 0, false, err
				}
				predicate := ColumnPhysicalQueryPredicate{Column: column, Kind: kind}
				if kind == ColumnPhysicalQueryPredicateInList {
					predicate.Values = values
				} else {
					if valueCount != 1 {
						return 0, 0, false, errors.New("collections: aggregate metadata asset equality predicate has multiple values")
					}
					predicate.Value = values[0]
				}
				rawPredicates = append(rawPredicates, predicate)
			}
		}
	}
	rows := cur.u64()
	entryCount := cur.u64()
	if err := cur.err; err != nil {
		return 0, 0, false, err
	}
	if rows > uint64(maxCollectionInt) || entryCount > uint64(maxCollectionInt) {
		return 0, 0, false, errors.New("collections: aggregate metadata asset counts overflow int")
	}

	// Validate header, asset identity, column match, and predicate coverage before
	// streaming entries into the caller's accumulator.
	if ref.Kind != ColumnAssetKindTCS1AggregateMetadata {
		return 0, 0, false, fmt.Errorf("collections: aggregate metadata asset ref kind=%q want %q", ref.Kind, ColumnAssetKindTCS1AggregateMetadata)
	}
	if string(collectionBytes) != collection {
		return 0, 0, false, fmt.Errorf("collections: aggregate metadata asset collection=%q want %q", string(collectionBytes), collection)
	}
	if cfg.AssetManager == nil {
		return 0, 0, false, errors.New("collections: aggregate metadata asset requires column asset manager")
	}
	if string(namespaceBytes) != cfg.AssetManager.Namespace {
		return 0, 0, false, fmt.Errorf("collections: aggregate metadata asset namespace=%q want %q", string(namespaceBytes), cfg.AssetManager.Namespace)
	}
	if generation != ref.Generation || partID != ref.PartID {
		return 0, 0, false, fmt.Errorf("collections: aggregate metadata asset generation/part mismatch generation=%d/%d part=%d/%d", generation, ref.Generation, partID, ref.PartID)
	}
	if schemaHash != cfg.SchemaHash {
		return 0, 0, false, fmt.Errorf("collections: aggregate metadata asset schema_hash=%d want %d", schemaHash, cfg.SchemaHash)
	}
	if appliedCommandLSN > cfg.RecoveryAuthoritativeAppliedCommandLSN {
		return 0, 0, false, fmt.Errorf("collections: aggregate metadata asset applied_command_lsn=%d is newer than recovery applied_command_lsn=%d", appliedCommandLSN, cfg.RecoveryAuthoritativeAppliedCommandLSN)
	}
	if string(aggregateNameBytes) != aggregate.Name {
		return 0, 0, false, fmt.Errorf("collections: aggregate metadata asset name=%q want %q", string(aggregateNameBytes), aggregate.Name)
	}
	predicateCoverage, err := columnAggregateMetadataCanonicalPredicates(cfg, rawPredicates)
	if err != nil {
		return 0, 0, false, fmt.Errorf("collections: aggregate metadata asset predicate coverage is invalid: %w", err)
	}
	if string(groupColumnBytes) != req.GroupColumn || string(valueColumnBytes) != req.ValueColumn {
		return 0, 0, true, fmt.Errorf("%w: aggregate metadata %q columns %s/%s do not match query %s/%s", ErrColumnQueryPlanUnsupported, aggregate.Name, string(groupColumnBytes), string(valueColumnBytes), req.GroupColumn, req.ValueColumn)
	}
	if !columnPhysicalQueryPredicatesExactEqual(predicateCoverage, aggregate.Predicates) {
		return 0, 0, true, fmt.Errorf("%w: aggregate metadata %q predicate coverage does not match declared metadata", ErrColumnQueryPlanUnsupported, aggregate.Name)
	}

	// Fast-path entry validation and streaming.
	entries := int(entryCount)
	if version >= 5 {
		scratch := getTCAMV5DecodeScratch()
		defer putTCAMV5DecodeScratch(scratch)
		payload, err := resolveTCAMV5Payload(raw, &cur, scratch)
		if err != nil {
			return 0, 0, false, err
		}
		if err := decodeTCAMV5PayloadInto(payload, entries, scratch, acc); err != nil {
			return 0, 0, false, err
		}
		return int(rows), entries, false, nil
	}
	if acc != nil && entries > 0 {
		acc.ensureCapacity(entries)
	}
	for i := 0; i < entries; i++ {
		groupBytes := cur.stringBytes()
		hour := uint64(0)
		if version >= 4 {
			hour = cur.u64()
		}
		count := cur.u64()
		minVal := int64(cur.u64())
		maxVal := int64(cur.u64())
		if err := cur.err; err != nil {
			return 0, 0, false, err
		}
		if count == 0 || count > uint64(maxCollectionInt) {
			return 0, 0, false, errors.New("collections: aggregate metadata asset entry count overflows int or is zero")
		}
		if hour >= 24 {
			return 0, 0, false, errors.New("collections: aggregate metadata asset entry hour is outside [0, 23]")
		}
		if acc != nil {
			acc.addDecoded(groupBytes, int(hour), int(count), minVal, maxVal)
		}
	}
	if cur.pos != len(raw) {
		return 0, 0, false, errors.New("collections: trailing bytes in aggregate metadata asset")
	}
	return int(rows), entries, false, nil
}

// buildColumnAggregateMetadataAsset supports the current insert-only metadata
// shape: every non-deleted row must have present, non-null string group values
// and any required int64 aggregate values. Rows counts the full input row set,
// including deleted rows, while Entries reflects only non-deleted,
// type-validated rows.
func buildColumnAggregateMetadataAsset(cfg ColumnStoreConfig, rows []columnDeclaredRow, aggregate ColumnAggregateMetadata, collection, namespace string, generation, partID, appliedLSN uint64) (columnAggregateMetadataAsset, bool, error) {
	spec, ok, err := newColumnAggregateMetadataBuildSpec(cfg, aggregate)
	if err != nil || !ok {
		return columnAggregateMetadataAsset{}, ok, err
	}
	metadataRows, err := columnAggregateMetadataRowsForTypedColumnGranules(cfg, aggregate, rows)
	if err != nil {
		return columnAggregateMetadataAsset{}, false, fmt.Errorf("collections: aggregate metadata %q typed-column granule rows: %w", aggregate.Name, err)
	}
	rowsPerMetadataEntrySet := len(metadataRows)
	if rowsPerMetadataEntrySet == 0 {
		rowsPerMetadataEntrySet = typedColumnDefaultRowsPerGranule()
	}
	if columnAggregateMetadataUsesTypedColumnGranules(cfg, aggregate) {
		rowsPerMetadataEntrySet = typedColumnDefaultRowsPerGranule()
	}
	entries, err := buildColumnAggregateMetadataEntriesForSpec(spec, metadataRows, rowsPerMetadataEntrySet)
	if err != nil {
		return columnAggregateMetadataAsset{}, false, err
	}
	return spec.asset(cfg.SchemaHash, collection, namespace, generation, partID, appliedLSN, len(metadataRows), entries), true, nil
}

type columnAggregateMetadataAssetBuildOptions struct {
	TypedGranuleRowOrder []int
	MaxWorkers           int
}

func buildColumnAggregateMetadataAssets(cfg ColumnStoreConfig, rows []columnDeclaredRow, aggregates []ColumnAggregateMetadata, collection, namespace string, generation, partID, appliedLSN uint64) ([]columnAggregateMetadataAsset, error) {
	return buildColumnAggregateMetadataAssetsWithOptions(cfg, rows, aggregates, collection, namespace, generation, partID, appliedLSN, columnAggregateMetadataAssetBuildOptions{})
}

func buildColumnAggregateMetadataAssetsWithOptions(cfg ColumnStoreConfig, rows []columnDeclaredRow, aggregates []ColumnAggregateMetadata, collection, namespace string, generation, partID, appliedLSN uint64, opts columnAggregateMetadataAssetBuildOptions) ([]columnAggregateMetadataAsset, error) {
	if len(aggregates) == 0 {
		return nil, nil
	}
	specs := make([]columnAggregateMetadataBuildSpec, 0, len(aggregates))
	usesTypedGranules := false
	typedGranuleModeSet := false
	for _, aggregate := range aggregates {
		spec, ok, err := newColumnAggregateMetadataBuildSpec(cfg, aggregate)
		if err != nil {
			return nil, err
		}
		if !ok {
			return buildColumnAggregateMetadataAssetsSequential(cfg, rows, aggregates, collection, namespace, generation, partID, appliedLSN)
		}
		aggregateUsesTypedGranules := columnAggregateMetadataUsesTypedColumnGranules(cfg, aggregate)
		if !typedGranuleModeSet {
			usesTypedGranules = aggregateUsesTypedGranules
			typedGranuleModeSet = true
		} else if usesTypedGranules != aggregateUsesTypedGranules {
			return buildColumnAggregateMetadataAssetsSequential(cfg, rows, aggregates, collection, namespace, generation, partID, appliedLSN)
		}
		specs = append(specs, spec)
	}
	rowsPerMetadataEntrySet := len(rows)
	metadataRows := rows
	var typedGranuleRowOrder []int
	if usesTypedGranules {
		if len(opts.TypedGranuleRowOrder) != 0 {
			if err := validateColumnAggregateMetadataTypedGranuleRowOrder(opts.TypedGranuleRowOrder, len(rows)); err != nil {
				return nil, fmt.Errorf("collections: aggregate metadata %q typed-column granule row order: %w", aggregates[0].Name, err)
			}
			typedGranuleRowOrder = opts.TypedGranuleRowOrder
		} else {
			var err error
			metadataRows, err = columnAggregateMetadataRowsForTypedColumnGranules(cfg, aggregates[0], rows)
			if err != nil {
				return nil, fmt.Errorf("collections: aggregate metadata %q typed-column granule rows: %w", aggregates[0].Name, err)
			}
		}
		rowsPerMetadataEntrySet = typedColumnDefaultRowsPerGranule()
	} else if rowsPerMetadataEntrySet == 0 {
		rowsPerMetadataEntrySet = typedColumnDefaultRowsPerGranule()
	}
	var entriesBySpec [][]columnAggregateMetadataEntry
	var err error
	if typedGranuleRowOrder != nil {
		entriesBySpec, err = buildColumnAggregateMetadataEntriesForSpecsByRowOrderWithMaxWorkers(specs, rows, typedGranuleRowOrder, rowsPerMetadataEntrySet, opts.MaxWorkers)
	} else {
		entriesBySpec, err = buildColumnAggregateMetadataEntriesForSpecsWithMaxWorkers(specs, metadataRows, rowsPerMetadataEntrySet, opts.MaxWorkers)
	}
	if err != nil {
		return nil, err
	}
	assets := make([]columnAggregateMetadataAsset, 0, len(entriesBySpec))
	for idx, entries := range entriesBySpec {
		assets = append(assets, specs[idx].asset(cfg.SchemaHash, collection, namespace, generation, partID, appliedLSN, len(metadataRows), entries))
	}
	return assets, nil
}

func validateColumnAggregateMetadataTypedGranuleRowOrder(order []int, rows int) error {
	if len(order) != rows {
		return fmt.Errorf("order rows=%d want %d", len(order), rows)
	}
	seen := make([]bool, rows)
	for partRow, rowIdx := range order {
		if rowIdx < 0 || rowIdx >= rows {
			return fmt.Errorf("order[%d]=%d outside rows=%d", partRow, rowIdx, rows)
		}
		if seen[rowIdx] {
			return fmt.Errorf("duplicate source row=%d", rowIdx)
		}
		seen[rowIdx] = true
	}
	return nil
}

func buildColumnAggregateMetadataAssetsSequential(cfg ColumnStoreConfig, rows []columnDeclaredRow, aggregates []ColumnAggregateMetadata, collection, namespace string, generation, partID, appliedLSN uint64) ([]columnAggregateMetadataAsset, error) {
	assets := make([]columnAggregateMetadataAsset, 0, len(aggregates))
	for _, aggregate := range aggregates {
		metadata, ok, err := buildColumnAggregateMetadataAsset(cfg, rows, aggregate, collection, namespace, generation, partID, appliedLSN)
		if err != nil {
			return nil, err
		}
		if ok {
			assets = append(assets, metadata)
		}
	}
	return assets, nil
}

func newColumnAggregateMetadataBuildSpec(cfg ColumnStoreConfig, aggregate ColumnAggregateMetadata) (columnAggregateMetadataBuildSpec, bool, error) {
	switch aggregate.Kind {
	case ColumnAggregateCount, ColumnAggregateGroupHourCount, ColumnAggregateMin, ColumnAggregateMax:
	default:
		return columnAggregateMetadataBuildSpec{}, false, nil
	}
	if aggregate.GroupColumn == "" {
		return columnAggregateMetadataBuildSpec{}, false, nil
	}
	if aggregate.Kind != ColumnAggregateCount && aggregate.Column == "" {
		return columnAggregateMetadataBuildSpec{}, false, fmt.Errorf("collections: aggregate metadata %q requires column", aggregate.Name)
	}
	groupIdx, valueIdx := -1, -1
	for i, col := range cfg.Columns {
		switch col.Name {
		case aggregate.GroupColumn:
			if col.ValueType != ColumnStoreValueString {
				return columnAggregateMetadataBuildSpec{}, false, fmt.Errorf("collections: aggregate metadata %q group column %q has type %q, want %q", aggregate.Name, aggregate.GroupColumn, col.ValueType, ColumnStoreValueString)
			}
			groupIdx = i
		case aggregate.Column:
			if aggregate.Kind == ColumnAggregateCount {
				continue
			}
			if col.ValueType != ColumnStoreValueInt64 {
				return columnAggregateMetadataBuildSpec{}, false, fmt.Errorf("collections: aggregate metadata %q value column %q has type %q, want %q", aggregate.Name, aggregate.Column, col.ValueType, ColumnStoreValueInt64)
			}
			valueIdx = i
		}
	}
	if groupIdx < 0 || (aggregate.Kind != ColumnAggregateCount && valueIdx < 0) {
		return columnAggregateMetadataBuildSpec{}, false, fmt.Errorf("collections: aggregate metadata %q references unknown column(s)", aggregate.Name)
	}
	predicateSpecs, err := columnAggregateMetadataPredicateSpecs(cfg, aggregate.Predicates)
	if err != nil {
		return columnAggregateMetadataBuildSpec{}, false, fmt.Errorf("collections: aggregate metadata %q predicate coverage: %w", aggregate.Name, err)
	}
	predicateCoverage, err := columnAggregateMetadataCanonicalPredicates(cfg, aggregate.Predicates)
	if err != nil {
		return columnAggregateMetadataBuildSpec{}, false, fmt.Errorf("collections: aggregate metadata %q predicate coverage: %w", aggregate.Name, err)
	}
	return columnAggregateMetadataBuildSpec{
		aggregate:         aggregate,
		groupIdx:          groupIdx,
		valueIdx:          valueIdx,
		predicateSpecs:    predicateSpecs,
		predicateCoverage: predicateCoverage,
		predicateKey:      columnAggregateMetadataPredicateAccumulatorKey(predicateCoverage),
	}, true, nil
}

func columnAggregateMetadataPredicateAccumulatorKey(predicates []ColumnPhysicalQueryPredicate) string {
	if len(predicates) == 0 {
		return ""
	}
	var b strings.Builder
	writeColumnAggregateMetadataPredicateAccumulatorKeyInt(&b, len(predicates))
	for _, predicate := range predicates {
		kind := columnPhysicalQueryPredicateKindOrDefault(predicate.Kind)
		writeColumnAggregateMetadataPredicateAccumulatorKeyString(&b, predicate.Column)
		writeColumnAggregateMetadataPredicateAccumulatorKeyString(&b, string(kind))
		if kind == ColumnPhysicalQueryPredicateInList {
			writeColumnAggregateMetadataPredicateAccumulatorKeyInt(&b, len(predicate.Values))
			for _, value := range predicate.Values {
				writeColumnAggregateMetadataPredicateAccumulatorKeyString(&b, value)
			}
		} else {
			writeColumnAggregateMetadataPredicateAccumulatorKeyInt(&b, 1)
			writeColumnAggregateMetadataPredicateAccumulatorKeyString(&b, predicate.Value)
		}
	}
	return b.String()
}

func writeColumnAggregateMetadataPredicateAccumulatorKeyInt(b *strings.Builder, value int) {
	b.WriteByte('#')
	b.WriteString(strconv.Itoa(value))
	b.WriteByte(';')
}

func writeColumnAggregateMetadataPredicateAccumulatorKeyString(b *strings.Builder, value string) {
	b.WriteString(strconv.Itoa(len(value)))
	b.WriteByte(':')
	b.WriteString(value)
	b.WriteByte(';')
}

func newColumnAggregateMetadataAccumulator(spec columnAggregateMetadataBuildSpec) columnAggregateMetadataAccumulator {
	kind := spec.accumulatorKind()
	acc := columnAggregateMetadataAccumulator{
		spec:    spec,
		kind:    kind,
		entries: make([]columnAggregateMetadataEntry, 0, 8),
		lastIdx: -1,
	}
	if kind == columnAggregateMetadataAccumulatorGroupHourCount {
		acc.indexByGroupHour = make(map[columnAggregateMetadataEntryKey]int, 8)
	} else {
		acc.indexByGroup = make(map[string]int, 8)
	}
	return acc
}

func newColumnAggregateMetadataAccumulators(specs []columnAggregateMetadataBuildSpec) ([]columnAggregateMetadataAccumulator, []int) {
	accumulators := make([]columnAggregateMetadataAccumulator, 0, len(specs))
	specAccumulatorIdx := make([]int, len(specs))
	byKey := make(map[columnAggregateMetadataAccumulatorKey]int, len(specs))
	for specIdx, spec := range specs {
		key := spec.accumulatorKey()
		if accumulatorIdx, ok := byKey[key]; ok {
			specAccumulatorIdx[specIdx] = accumulatorIdx
			continue
		}
		accumulatorIdx := len(accumulators)
		byKey[key] = accumulatorIdx
		specAccumulatorIdx[specIdx] = accumulatorIdx
		accumulators = append(accumulators, newColumnAggregateMetadataAccumulator(spec))
	}
	return accumulators, specAccumulatorIdx
}

func (spec columnAggregateMetadataBuildSpec) accumulatorKind() columnAggregateMetadataAccumulatorKind {
	switch spec.aggregate.Kind {
	case ColumnAggregateCount:
		return columnAggregateMetadataAccumulatorCount
	case ColumnAggregateGroupHourCount:
		return columnAggregateMetadataAccumulatorGroupHourCount
	case ColumnAggregateMin, ColumnAggregateMax:
		return columnAggregateMetadataAccumulatorMinMax
	default:
		return columnAggregateMetadataAccumulatorMinMax
	}
}

func (spec columnAggregateMetadataBuildSpec) accumulatorKey() columnAggregateMetadataAccumulatorKey {
	return columnAggregateMetadataAccumulatorKey{
		kind:         spec.accumulatorKind(),
		groupIdx:     spec.groupIdx,
		valueIdx:     spec.valueIdx,
		predicateKey: spec.predicateKey,
	}
}

func buildColumnAggregateMetadataEntriesForSpecs(specs []columnAggregateMetadataBuildSpec, rows []columnDeclaredRow, rowsPerMetadataEntrySet int) ([][]columnAggregateMetadataEntry, error) {
	return buildColumnAggregateMetadataEntriesForSpecsWithMaxWorkers(specs, rows, rowsPerMetadataEntrySet, 0)
}

func buildColumnAggregateMetadataEntriesForSpecsWithMaxWorkers(specs []columnAggregateMetadataBuildSpec, rows []columnDeclaredRow, rowsPerMetadataEntrySet, maxWorkers int) ([][]columnAggregateMetadataEntry, error) {
	if rowsPerMetadataEntrySet <= 0 {
		return nil, errors.New("collections: aggregate metadata rows per entry set must be positive")
	}
	entrySets := columnAggregateMetadataEntrySetCount(len(rows), rowsPerMetadataEntrySet)
	if entrySets == 0 {
		return make([][]columnAggregateMetadataEntry, len(specs)), nil
	}
	if entrySets == 1 {
		return buildColumnAggregateMetadataEntrySetForSpecs(specs, rows)
	}
	workers := columnAggregateMetadataEntrySetWorkerCount(entrySets)
	if maxWorkers > 0 && workers > maxWorkers {
		workers = maxWorkers
	}
	if workers > 1 {
		return buildColumnAggregateMetadataEntriesForSpecsParallel(specs, rows, rowsPerMetadataEntrySet, entrySets, workers)
	}
	results := make([]columnAggregateMetadataEntrySetResult, entrySets)
	for setIdx := 0; setIdx < entrySets; setIdx++ {
		start, end := columnAggregateMetadataEntrySetRange(setIdx, len(rows), rowsPerMetadataEntrySet)
		entrySet, err := buildColumnAggregateMetadataEntrySetForSpecs(specs, rows[start:end])
		if err != nil {
			return nil, err
		}
		results[setIdx].entriesBySpec = entrySet
	}
	return mergeColumnAggregateMetadataEntrySetResults(specs, results)
}

func buildColumnAggregateMetadataEntriesForSpecsByRowOrder(specs []columnAggregateMetadataBuildSpec, rows []columnDeclaredRow, order []int, rowsPerMetadataEntrySet int) ([][]columnAggregateMetadataEntry, error) {
	return buildColumnAggregateMetadataEntriesForSpecsByRowOrderWithMaxWorkers(specs, rows, order, rowsPerMetadataEntrySet, 0)
}

func buildColumnAggregateMetadataEntriesForSpecsByRowOrderWithMaxWorkers(specs []columnAggregateMetadataBuildSpec, rows []columnDeclaredRow, order []int, rowsPerMetadataEntrySet, maxWorkers int) ([][]columnAggregateMetadataEntry, error) {
	if rowsPerMetadataEntrySet <= 0 {
		return nil, errors.New("collections: aggregate metadata rows per entry set must be positive")
	}
	entrySets := columnAggregateMetadataEntrySetCount(len(order), rowsPerMetadataEntrySet)
	if entrySets == 0 {
		return make([][]columnAggregateMetadataEntry, len(specs)), nil
	}
	if entrySets == 1 {
		return buildColumnAggregateMetadataEntrySetForSpecsByRowOrder(specs, rows, order)
	}
	workers := columnAggregateMetadataEntrySetWorkerCount(entrySets)
	if maxWorkers > 0 && workers > maxWorkers {
		workers = maxWorkers
	}
	if workers > 1 {
		return buildColumnAggregateMetadataEntriesForSpecsByRowOrderParallel(specs, rows, order, rowsPerMetadataEntrySet, entrySets, workers)
	}
	results := make([]columnAggregateMetadataEntrySetResult, entrySets)
	for setIdx := 0; setIdx < entrySets; setIdx++ {
		start, end := columnAggregateMetadataEntrySetRange(setIdx, len(order), rowsPerMetadataEntrySet)
		entrySet, err := buildColumnAggregateMetadataEntrySetForSpecsByRowOrder(specs, rows, order[start:end])
		if err != nil {
			return nil, err
		}
		results[setIdx].entriesBySpec = entrySet
	}
	return mergeColumnAggregateMetadataEntrySetResults(specs, results)
}

type columnAggregateMetadataEntrySetResult struct {
	entriesBySpec [][]columnAggregateMetadataEntry
	err           error
}

func columnAggregateMetadataEntrySetCount(rows, rowsPerMetadataEntrySet int) int {
	if rows <= 0 || rowsPerMetadataEntrySet <= 0 {
		return 0
	}
	return (rows + rowsPerMetadataEntrySet - 1) / rowsPerMetadataEntrySet
}

func columnAggregateMetadataEntrySetWorkerCount(entrySets int) int {
	if entrySets < 2 {
		return 1
	}
	workers := runtime.GOMAXPROCS(0)
	if workers > entrySets {
		workers = entrySets
	}
	if workers < 1 {
		return 1
	}
	return workers
}

func columnAggregateMetadataEntrySetRange(setIdx, rows, rowsPerMetadataEntrySet int) (int, int) {
	start := setIdx * rowsPerMetadataEntrySet
	end := start + rowsPerMetadataEntrySet
	if end > rows {
		end = rows
	}
	return start, end
}

func buildColumnAggregateMetadataEntriesForSpecsParallel(specs []columnAggregateMetadataBuildSpec, rows []columnDeclaredRow, rowsPerMetadataEntrySet, entrySets, workers int) ([][]columnAggregateMetadataEntry, error) {
	results := make([]columnAggregateMetadataEntrySetResult, entrySets)
	jobs := make(chan int)
	var wg sync.WaitGroup
	wg.Add(workers)
	for workerIdx := 0; workerIdx < workers; workerIdx++ {
		go func() {
			defer wg.Done()
			for setIdx := range jobs {
				start, end := columnAggregateMetadataEntrySetRange(setIdx, len(rows), rowsPerMetadataEntrySet)
				results[setIdx].entriesBySpec, results[setIdx].err = buildColumnAggregateMetadataEntrySetForSpecs(specs, rows[start:end])
			}
		}()
	}
	for setIdx := 0; setIdx < entrySets; setIdx++ {
		jobs <- setIdx
	}
	close(jobs)
	wg.Wait()
	return mergeColumnAggregateMetadataEntrySetResults(specs, results)
}

func buildColumnAggregateMetadataEntriesForSpecsByRowOrderParallel(specs []columnAggregateMetadataBuildSpec, rows []columnDeclaredRow, order []int, rowsPerMetadataEntrySet, entrySets, workers int) ([][]columnAggregateMetadataEntry, error) {
	results := make([]columnAggregateMetadataEntrySetResult, entrySets)
	jobs := make(chan int)
	var wg sync.WaitGroup
	wg.Add(workers)
	for workerIdx := 0; workerIdx < workers; workerIdx++ {
		go func() {
			defer wg.Done()
			for setIdx := range jobs {
				start, end := columnAggregateMetadataEntrySetRange(setIdx, len(order), rowsPerMetadataEntrySet)
				results[setIdx].entriesBySpec, results[setIdx].err = buildColumnAggregateMetadataEntrySetForSpecsByRowOrder(specs, rows, order[start:end])
			}
		}()
	}
	for setIdx := 0; setIdx < entrySets; setIdx++ {
		jobs <- setIdx
	}
	close(jobs)
	wg.Wait()
	return mergeColumnAggregateMetadataEntrySetResults(specs, results)
}

func mergeColumnAggregateMetadataEntrySetResults(specs []columnAggregateMetadataBuildSpec, results []columnAggregateMetadataEntrySetResult) ([][]columnAggregateMetadataEntry, error) {
	for setIdx := range results {
		if results[setIdx].err != nil {
			return nil, results[setIdx].err
		}
	}
	entriesBySpec := make([][]columnAggregateMetadataEntry, len(specs))
	if len(specs) == 0 || len(results) == 0 {
		return entriesBySpec, nil
	}
	chunks := make([][]columnAggregateMetadataEntry, len(results))
	mergedByKey := make(map[columnAggregateMetadataAccumulatorKey][]columnAggregateMetadataEntry, len(specs))
	for specIdx, spec := range specs {
		key := spec.accumulatorKey()
		if merged, ok := mergedByKey[key]; ok {
			entriesBySpec[specIdx] = merged
			continue
		}
		for setIdx := range results {
			chunks[setIdx] = results[setIdx].entriesBySpec[specIdx]
		}
		merged, err := mergeColumnAggregateMetadataEntrySlices(chunks)
		if err != nil {
			return nil, err
		}
		mergedByKey[key] = merged
		entriesBySpec[specIdx] = merged
	}
	return entriesBySpec, nil
}

// mergeColumnAggregateMetadataEntrySlices reduces pre-sorted, per-chunk
// aggregate metadata entry slices (each strictly sorted with unique (Group,
// Hour) keys, as produced by columnAggregateMetadataAccumulator.sortedEntries)
// into a single strictly sorted, deduplicated slice per part.
func mergeColumnAggregateMetadataEntrySlices(chunks [][]columnAggregateMetadataEntry) ([]columnAggregateMetadataEntry, error) {
	nonEmptyCount := 0
	var single []columnAggregateMetadataEntry
	totalEntries := 0
	maxChunkLen := 0
	for _, chunk := range chunks {
		if len(chunk) == 0 {
			continue
		}
		nonEmptyCount++
		single = chunk
		totalEntries += len(chunk)
		if len(chunk) > maxChunkLen {
			maxChunkLen = len(chunk)
		}
	}
	if nonEmptyCount == 0 {
		return nil, nil
	}
	if nonEmptyCount == 1 {
		return single, nil
	}

	cur := make([][]columnAggregateMetadataEntry, 0, nonEmptyCount)
	for _, chunk := range chunks {
		if len(chunk) > 0 {
			cur = append(cur, chunk)
		}
	}

	var curBuf, spareBuf []columnAggregateMetadataEntry
	for len(cur) > 2 {
		var nextBuf []columnAggregateMetadataEntry
		if spareBuf != nil {
			nextBuf = spareBuf[:0]
		} else {
			capHint := totalEntries / 2
			if capHint < maxChunkLen {
				capHint = maxChunkLen
			}
			nextBuf = make([]columnAggregateMetadataEntry, 0, capHint)
		}
		nextTotal := 0
		nextMax := 0
		outIdx := 0
		var err error
		for i := 0; i+1 < len(cur); i += 2 {
			start := len(nextBuf)
			nextBuf, err = appendMergedColumnAggregateMetadataEntrySlices(nextBuf, cur[i], cur[i+1])
			if err != nil {
				return nil, err
			}
			end := len(nextBuf)
			merged := nextBuf[start:end:end]
			cur[outIdx] = merged
			outIdx++
			nextTotal += len(merged)
			if len(merged) > nextMax {
				nextMax = len(merged)
			}
		}
		if len(cur)%2 == 1 {
			tail := cur[len(cur)-1]
			start := len(nextBuf)
			nextBuf = append(nextBuf, tail...)
			end := len(nextBuf)
			copied := nextBuf[start:end:end]
			cur[outIdx] = copied
			outIdx++
			nextTotal += len(copied)
			if len(copied) > nextMax {
				nextMax = len(copied)
			}
		}
		spareBuf = curBuf
		curBuf = nextBuf
		cur = cur[:outIdx]
		totalEntries = nextTotal
		maxChunkLen = nextMax
	}

	capHint := len(cur[0])
	if len(cur[1]) > capHint {
		capHint = len(cur[1])
	}
	out := make([]columnAggregateMetadataEntry, 0, capHint)
	return appendMergedColumnAggregateMetadataEntrySlices(out, cur[0], cur[1])
}

func appendMergedColumnAggregateMetadataEntrySlices(dst, left, right []columnAggregateMetadataEntry) ([]columnAggregateMetadataEntry, error) {
	i, j := 0, 0
	for i < len(left) && j < len(right) {
		cmp := compareColumnAggregateMetadataEntryKey(left[i], right[j])
		switch {
		case cmp < 0:
			dst = append(dst, left[i])
			i++
		case cmp > 0:
			dst = append(dst, right[j])
			j++
		default:
			merged, err := mergeColumnAggregateMetadataEntries(left[i], right[j])
			if err != nil {
				return nil, err
			}
			dst = append(dst, merged)
			i++
			j++
		}
	}
	if i < len(left) {
		dst = append(dst, left[i:]...)
	}
	if j < len(right) {
		dst = append(dst, right[j:]...)
	}
	return dst, nil
}

func compareColumnAggregateMetadataEntryKey(left, right columnAggregateMetadataEntry) int {
	if left.Group != right.Group {
		if left.Group < right.Group {
			return -1
		}
		return 1
	}
	if left.Hour < right.Hour {
		return -1
	}
	if left.Hour > right.Hour {
		return 1
	}
	return 0
}

func mergeColumnAggregateMetadataEntries(left, right columnAggregateMetadataEntry) (columnAggregateMetadataEntry, error) {
	if left.Count < 0 || right.Count < 0 || left.Count > maxCollectionInt-right.Count {
		return columnAggregateMetadataEntry{}, errors.New("collections: aggregate metadata entry count overflows int")
	}
	merged := left
	merged.Count += right.Count
	if right.Min < merged.Min {
		merged.Min = right.Min
	}
	if right.Max > merged.Max {
		merged.Max = right.Max
	}
	return merged, nil
}

func buildColumnAggregateMetadataEntrySetForSpecs(specs []columnAggregateMetadataBuildSpec, rows []columnDeclaredRow) ([][]columnAggregateMetadataEntry, error) {
	accumulators, specAccumulatorIdx := newColumnAggregateMetadataAccumulators(specs)
	for idx := range accumulators {
		if err := accumulators[idx].appendRows(rows); err != nil {
			return nil, err
		}
	}
	return sortedColumnAggregateMetadataEntriesBySpec(specs, accumulators, specAccumulatorIdx), nil
}

func buildColumnAggregateMetadataEntrySetForSpecsByRowOrder(specs []columnAggregateMetadataBuildSpec, rows []columnDeclaredRow, order []int) ([][]columnAggregateMetadataEntry, error) {
	accumulators, specAccumulatorIdx := newColumnAggregateMetadataAccumulators(specs)
	for idx := range accumulators {
		if err := accumulators[idx].appendRowsByOrder(rows, order); err != nil {
			return nil, err
		}
	}
	return sortedColumnAggregateMetadataEntriesBySpec(specs, accumulators, specAccumulatorIdx), nil
}

func sortedColumnAggregateMetadataEntriesBySpec(specs []columnAggregateMetadataBuildSpec, accumulators []columnAggregateMetadataAccumulator, specAccumulatorIdx []int) [][]columnAggregateMetadataEntry {
	entriesByAccumulator := make([][]columnAggregateMetadataEntry, len(accumulators))
	for idx := range accumulators {
		entriesByAccumulator[idx] = accumulators[idx].sortedEntries()
	}
	entriesBySpec := make([][]columnAggregateMetadataEntry, len(specs))
	for idx := range specs {
		entriesBySpec[idx] = entriesByAccumulator[specAccumulatorIdx[idx]]
	}
	return entriesBySpec
}

func buildColumnAggregateMetadataEntriesForSpec(spec columnAggregateMetadataBuildSpec, rows []columnDeclaredRow, rowsPerMetadataEntrySet int) ([]columnAggregateMetadataEntry, error) {
	if rowsPerMetadataEntrySet <= 0 {
		return nil, errors.New("collections: aggregate metadata rows per entry set must be positive")
	}
	entrySets := columnAggregateMetadataEntrySetCount(len(rows), rowsPerMetadataEntrySet)
	if entrySets == 0 {
		return nil, nil
	}
	if entrySets == 1 {
		acc := newColumnAggregateMetadataAccumulator(spec)
		if err := acc.appendRows(rows); err != nil {
			return nil, err
		}
		return acc.sortedEntries(), nil
	}
	chunks := make([][]columnAggregateMetadataEntry, 0, entrySets)
	for start := 0; start < len(rows); start += rowsPerMetadataEntrySet {
		end := start + rowsPerMetadataEntrySet
		if end > len(rows) {
			end = len(rows)
		}
		acc := newColumnAggregateMetadataAccumulator(spec)
		if err := acc.appendRows(rows[start:end]); err != nil {
			return nil, err
		}
		if chunk := acc.sortedEntries(); len(chunk) > 0 {
			chunks = append(chunks, chunk)
		}
	}
	return mergeColumnAggregateMetadataEntrySlices(chunks)
}

func (a *columnAggregateMetadataAccumulator) sortedEntries() []columnAggregateMetadataEntry {
	entries := a.entries
	if len(entries) == 0 {
		return nil
	}
	if len(entries) > 1 {
		sort.Slice(entries, func(i, j int) bool {
			if entries[i].Group != entries[j].Group {
				return entries[i].Group < entries[j].Group
			}
			return entries[i].Hour < entries[j].Hour
		})
	}
	return entries
}

func (a *columnAggregateMetadataAccumulator) appendRows(rows []columnDeclaredRow) error {
	for i := range rows {
		if rows[i].Deleted {
			continue
		}
		if err := a.appendRowValues(rows[i].Values); err != nil {
			return err
		}
	}
	return nil
}

func (a *columnAggregateMetadataAccumulator) appendRowsByOrder(rows []columnDeclaredRow, order []int) error {
	for _, rowIdx := range order {
		if rows[rowIdx].Deleted {
			continue
		}
		if err := a.appendRowValues(rows[rowIdx].Values); err != nil {
			return err
		}
	}
	return nil
}

func (a *columnAggregateMetadataAccumulator) appendRowValues(values []columnDeclaredValue) error {
	spec := &a.spec
	groupIdx := spec.groupIdx
	valueIdx := spec.valueIdx
	if groupIdx >= len(values) || (a.kind != columnAggregateMetadataAccumulatorCount && valueIdx >= len(values)) {
		return errors.New("collections: aggregate metadata row is missing declared values")
	}
	if len(spec.predicateSpecs) != 0 {
		matched, err := columnAggregateMetadataPredicatesMatchRow(spec.predicateSpecs, values)
		if err != nil {
			return fmt.Errorf("collections: aggregate metadata %q predicate evaluation: %w", spec.aggregate.Name, err)
		}
		if !matched {
			return nil
		}
	}
	groupValue := &values[groupIdx]
	var group string
	if !groupValue.Null && groupValue.Present {
		if groupValue.Type != "string" {
			return fmt.Errorf("%w: aggregate metadata %q encountered incompatible row value types", ErrColumnQueryPlanUnsupported, spec.aggregate.Name)
		}
		group = groupValue.String
		if group == "" && groupValue.StringBytes != nil {
			group = string(groupValue.StringBytes)
		}
	}
	switch a.kind {
	case columnAggregateMetadataAccumulatorCount:
		if a.lastIdx >= 0 && a.lastGroup == group {
			a.entries[a.lastIdx].Count++
			return nil
		}
		pos, ok := a.indexByGroup[group]
		if !ok {
			pos = len(a.entries)
			a.entries = append(a.entries, columnAggregateMetadataEntry{Group: group, Count: 1})
			a.indexByGroup[group] = pos
		} else {
			a.entries[pos].Count++
		}
		a.lastGroup = group
		a.lastIdx = pos
		return nil
	case columnAggregateMetadataAccumulatorGroupHourCount:
		valueValue := &values[valueIdx]
		if valueValue.Null || !valueValue.Present {
			return fmt.Errorf("%w: aggregate metadata %q does not support null or missing values", ErrColumnQueryPlanUnsupported, spec.aggregate.Name)
		}
		if valueValue.Type != "int64" {
			return fmt.Errorf("%w: aggregate metadata %q encountered incompatible row value types", ErrColumnQueryPlanUnsupported, spec.aggregate.Name)
		}
		hour := columnPhysicalQueryUTCHour(valueValue.Int64)
		if a.lastIdx >= 0 && a.lastHour == hour && a.lastGroup == group {
			a.entries[a.lastIdx].Count++
			return nil
		}
		key := columnAggregateMetadataEntryKey{group: group, hour: hour}
		pos, ok := a.indexByGroupHour[key]
		if !ok {
			pos = len(a.entries)
			a.entries = append(a.entries, columnAggregateMetadataEntry{Group: group, Hour: hour, Count: 1})
			a.indexByGroupHour[key] = pos
		} else {
			a.entries[pos].Count++
		}
		a.lastGroup = group
		a.lastHour = hour
		a.lastIdx = pos
		return nil
	default:
		valueValue := &values[valueIdx]
		if valueValue.Null || !valueValue.Present {
			return fmt.Errorf("%w: aggregate metadata %q does not support null or missing values", ErrColumnQueryPlanUnsupported, spec.aggregate.Name)
		}
		if valueValue.Type != "int64" {
			return fmt.Errorf("%w: aggregate metadata %q encountered incompatible row value types", ErrColumnQueryPlanUnsupported, spec.aggregate.Name)
		}
		v := valueValue.Int64
		if a.lastIdx >= 0 && a.lastGroup == group {
			cur := &a.entries[a.lastIdx]
			cur.Count++
			if v < cur.Min {
				cur.Min = v
			}
			if v > cur.Max {
				cur.Max = v
			}
			return nil
		}
		pos, ok := a.indexByGroup[group]
		if !ok {
			pos = len(a.entries)
			a.entries = append(a.entries, columnAggregateMetadataEntry{Group: group, Count: 1, Min: v, Max: v})
			a.indexByGroup[group] = pos
		} else {
			cur := &a.entries[pos]
			cur.Count++
			if v < cur.Min {
				cur.Min = v
			}
			if v > cur.Max {
				cur.Max = v
			}
		}
		a.lastGroup = group
		a.lastIdx = pos
		return nil
	}
}

func (spec columnAggregateMetadataBuildSpec) appendRow(entriesByKey map[columnAggregateMetadataEntryKey]columnAggregateMetadataEntry, row columnDeclaredRow) error {
	aggregate := spec.aggregate
	if spec.groupIdx >= len(row.Values) || (aggregate.Kind != ColumnAggregateCount && spec.valueIdx >= len(row.Values)) {
		return errors.New("collections: aggregate metadata row is missing declared values")
	}
	matched, err := columnAggregateMetadataPredicatesMatchRow(spec.predicateSpecs, row.Values)
	if err != nil {
		return fmt.Errorf("collections: aggregate metadata %q predicate evaluation: %w", aggregate.Name, err)
	}
	if !matched {
		return nil
	}
	groupValue := row.Values[spec.groupIdx]
	if groupValue.Null || !groupValue.Present {
		groupValue = columnDeclaredValue{Type: ColumnStoreValueString, Present: true, String: ""}
	}
	if groupValue.Type != ColumnStoreValueString {
		return fmt.Errorf("%w: aggregate metadata %q encountered incompatible row value types", ErrColumnQueryPlanUnsupported, aggregate.Name)
	}
	group := groupValue.String
	if group == "" && groupValue.StringBytes != nil {
		group = string(groupValue.StringBytes)
	}
	key := columnAggregateMetadataEntryKey{group: group}
	if aggregate.Kind == ColumnAggregateCount {
		cur := entriesByKey[key]
		cur.Group = group
		cur.Count++
		entriesByKey[key] = cur
		return nil
	}
	valueValue := row.Values[spec.valueIdx]
	if valueValue.Null || !valueValue.Present {
		return fmt.Errorf("%w: aggregate metadata %q does not support null or missing values", ErrColumnQueryPlanUnsupported, aggregate.Name)
	}
	if valueValue.Type != ColumnStoreValueInt64 {
		return fmt.Errorf("%w: aggregate metadata %q encountered incompatible row value types", ErrColumnQueryPlanUnsupported, aggregate.Name)
	}
	if aggregate.Kind == ColumnAggregateGroupHourCount {
		key.hour = columnPhysicalQueryUTCHour(valueValue.Int64)
		cur := entriesByKey[key]
		cur.Group = group
		cur.Hour = key.hour
		cur.Count++
		entriesByKey[key] = cur
		return nil
	}
	cur, ok := entriesByKey[key]
	if !ok {
		entriesByKey[key] = columnAggregateMetadataEntry{Group: group, Count: 1, Min: valueValue.Int64, Max: valueValue.Int64}
		return nil
	}
	cur.Count++
	if valueValue.Int64 < cur.Min {
		cur.Min = valueValue.Int64
	}
	if valueValue.Int64 > cur.Max {
		cur.Max = valueValue.Int64
	}
	entriesByKey[key] = cur
	return nil
}

func sortedColumnAggregateMetadataEntries(entriesByKey map[columnAggregateMetadataEntryKey]columnAggregateMetadataEntry) []columnAggregateMetadataEntry {
	entries := make([]columnAggregateMetadataEntry, 0, len(entriesByKey))
	for _, entry := range entriesByKey {
		entries = append(entries, entry)
	}
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].Group != entries[j].Group {
			return entries[i].Group < entries[j].Group
		}
		return entries[i].Hour < entries[j].Hour
	})
	return entries
}

func (spec columnAggregateMetadataBuildSpec) asset(schemaHash uint64, collection, namespace string, generation, partID, appliedLSN uint64, rows int, entries []columnAggregateMetadataEntry) columnAggregateMetadataAsset {
	return columnAggregateMetadataAsset{
		Collection:        collection,
		Namespace:         namespace,
		Generation:        generation,
		PartID:            partID,
		AppliedCommandLSN: appliedLSN,
		SchemaHash:        schemaHash,
		AggregateName:     spec.aggregate.Name,
		GroupColumn:       spec.aggregate.GroupColumn,
		ValueColumn:       spec.aggregate.Column,
		Predicates:        spec.predicateCoverage,
		Rows:              rows,
		Entries:           entries,
	}
}

func columnAggregateMetadataUsesTypedColumnGranules(cfg ColumnStoreConfig, aggregate ColumnAggregateMetadata) bool {
	columns := make([]string, 0, 2+len(aggregate.Predicates))
	if aggregate.Column != "" {
		columns = append(columns, aggregate.Column)
	}
	if aggregate.GroupColumn != "" {
		columns = append(columns, aggregate.GroupColumn)
	}
	for _, predicate := range aggregate.Predicates {
		columns = append(columns, predicate.Column)
	}
	for _, name := range columns {
		col, _, ok := columnPhysicalQueryDeclaredColumn(cfg, name)
		if !ok || !columnStoreColumnIsTypedColumnPart(col) {
			return false
		}
	}
	return len(columns) > 0
}

type columnAggregateMetadataSortRow struct {
	row    columnDeclaredRow
	index  int
	values []columnDeclaredValue
}

func columnAggregateMetadataRowsForTypedColumnGranules(cfg ColumnStoreConfig, aggregate ColumnAggregateMetadata, rows []columnDeclaredRow) ([]columnDeclaredRow, error) {
	if !columnAggregateMetadataUsesTypedColumnGranules(cfg, aggregate) || len(rows) <= 1 {
		return rows, nil
	}
	sortKey, err := typedColumnPartPublicationSortKey(cfg, columnStoreTypedColumnPartFields(cfg))
	if err != nil {
		return nil, err
	}
	if len(sortKey) == 0 {
		return rows, nil
	}
	columnIdxByName := make(map[string]int, len(cfg.Columns))
	columnByName := make(map[string]ColumnStoreColumn, len(cfg.Columns))
	for idx, col := range cfg.Columns {
		columnIdxByName[col.Name] = idx
		columnByName[col.Name] = col
	}
	sortRows := make([]columnAggregateMetadataSortRow, len(rows))
	for rowIdx, row := range rows {
		sortRows[rowIdx] = columnAggregateMetadataSortRow{row: row, index: rowIdx, values: make([]columnDeclaredValue, len(sortKey))}
		if len(row.Values) != len(cfg.Columns) {
			return nil, fmt.Errorf("row[%d] values=%d columns=%d", rowIdx, len(row.Values), len(cfg.Columns))
		}
		for keyIdx, key := range sortKey {
			columnIdx, ok := columnIdxByName[key.Column]
			if !ok {
				return nil, fmt.Errorf("sort key references unknown column %q", key.Column)
			}
			value := row.Values[columnIdx]
			if err := columnAggregateMetadataValidateSortValue(columnByName[key.Column], value); err != nil {
				return nil, fmt.Errorf("row[%d] sort key column %q: %w", rowIdx, key.Column, err)
			}
			sortRows[rowIdx].values[keyIdx] = value
		}
	}
	sort.SliceStable(sortRows, func(i, j int) bool {
		for keyIdx, key := range sortKey {
			cmp := columnAggregateMetadataCompareSortValues(columnByName[key.Column], sortRows[i].values[keyIdx], sortRows[j].values[keyIdx])
			if cmp != 0 {
				if key.effectiveDirection() == ColumnSortDescending {
					return cmp > 0
				}
				return cmp < 0
			}
		}
		return sortRows[i].index < sortRows[j].index
	})
	out := make([]columnDeclaredRow, len(rows))
	for idx, sortRow := range sortRows {
		out[idx] = sortRow.row
	}
	return out, nil
}

func columnAggregateMetadataValidateSortValue(col ColumnStoreColumn, value columnDeclaredValue) error {
	if value.Null || !value.Present {
		return fmt.Errorf("null/default ordering is not defined for typed-column aggregate metadata")
	}
	if value.Type != col.ValueType {
		return fmt.Errorf("value type %q does not match column type %q", value.Type, col.ValueType)
	}
	switch col.ValueType {
	case ColumnStoreValueBool, ColumnStoreValueInt64, ColumnStoreValueString:
		return nil
	default:
		return fmt.Errorf("value_type %q is not supported for typed-column aggregate metadata sort ordering", col.ValueType)
	}
}

func columnAggregateMetadataCompareSortValues(col ColumnStoreColumn, left, right columnDeclaredValue) int {
	switch col.ValueType {
	case ColumnStoreValueBool:
		if left.Bool == right.Bool {
			return 0
		}
		if !left.Bool {
			return -1
		}
		return 1
	case ColumnStoreValueInt64:
		if left.Int64 < right.Int64 {
			return -1
		}
		if left.Int64 > right.Int64 {
			return 1
		}
		return 0
	case ColumnStoreValueString:
		leftString := left.String
		if leftString == "" && left.StringBytes != nil {
			leftString = string(left.StringBytes)
		}
		rightString := right.String
		if rightString == "" && right.StringBytes != nil {
			rightString = string(right.StringBytes)
		}
		if leftString < rightString {
			return -1
		}
		if leftString > rightString {
			return 1
		}
	}
	return 0
}
