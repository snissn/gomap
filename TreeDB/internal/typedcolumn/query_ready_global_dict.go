package typedcolumn

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/snissn/gomap/TreeDB/internal/crc"
)

const (
	queryReadyGlobalDictMagic         = uint32(0x44475251) // "QRGD", little-endian.
	queryReadyGlobalDictVersion       = uint16(1)
	queryReadyGlobalDictHeader        = 16
	queryReadyGlobalDictFlagLexSorted = uint16(1 << 0)
)

var errQueryReadyGlobalDictSkipSparse = errors.New("typedcolumn: skip sparse global dictionary")

type queryReadyPersistedGlobalDictView struct {
	name        string
	emptyGlobal int
	numValues   int
	numParts    int
	lexSorted   bool
	strings     []byte
	strEndOffs  []byte // numValues * 4 bytes (uint32 cumulative end offsets)
	partOffs    []byte // (numParts+1) * 4 bytes (uint32 remap offsets)
	remaps      []byte // remapsCount * 4 bytes (int32 partCode -> globalCode)
}

func (v *queryReadyPersistedGlobalDictView) valueAt(code int) string {
	if code < 0 || code >= v.numValues {
		return ""
	}
	start := 0
	if code > 0 {
		start = int(binary.LittleEndian.Uint32(v.strEndOffs[(code-1)*4 : code*4]))
	}
	end := int(binary.LittleEndian.Uint32(v.strEndOffs[code*4 : (code+1)*4]))
	return string(v.strings[start:end])
}

func (v *queryReadyPersistedGlobalDictView) findValue(target string) (int, bool) {
	if v.lexSorted {
		lo, hi := 0, v.numValues
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			start := 0
			if mid > 0 {
				start = int(binary.LittleEndian.Uint32(v.strEndOffs[(mid-1)*4 : mid*4]))
			}
			end := int(binary.LittleEndian.Uint32(v.strEndOffs[mid*4 : (mid+1)*4]))
			if end < start || end > len(v.strings) {
				return 0, false
			}
			if string(v.strings[start:end]) < target {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		if lo < v.numValues {
			start := 0
			if lo > 0 {
				start = int(binary.LittleEndian.Uint32(v.strEndOffs[(lo-1)*4 : lo*4]))
			}
			end := int(binary.LittleEndian.Uint32(v.strEndOffs[lo*4 : (lo+1)*4]))
			if start <= end && end <= len(v.strings) && end-start == len(target) && string(v.strings[start:end]) == target {
				return lo, true
			}
		}
		return 0, false
	}
	// Legacy unsorted QRGD (flags == 0) fallback: linear scan.
	prev := 0
	for i := 0; i < v.numValues; i++ {
		end := int(binary.LittleEndian.Uint32(v.strEndOffs[i*4 : i*4+4]))
		if end-prev == len(target) && string(v.strings[prev:end]) == target {
			return i, true
		}
		prev = end
	}
	return 0, false
}

type partDictCursor struct {
	buf      []byte
	offs     []uint32 // offset of [u32 len][bytes] in buf for each sorted entry
	codes    []int32  // nil when dense and originally sorted (localCode == idx)
	remapLen int
}

func (c *partDictCursor) entryBytes(idx int) []byte {
	off := c.offs[idx]
	n := binary.LittleEndian.Uint32(c.buf[off : off+4])
	return c.buf[off+4 : off+4+n]
}

func (c *partDictCursor) localCode(idx int) int32 {
	if c.codes == nil {
		return int32(idx)
	}
	return c.codes[idx]
}

func (c *partDictCursor) memoryBytes() int64 {
	return int64(cap(c.buf)) + int64(cap(c.offs))*4 + int64(cap(c.codes))*4
}

type partDictCursorSorter struct {
	c *partDictCursor
}

func (s partDictCursorSorter) Len() int { return len(s.c.offs) }
func (s partDictCursorSorter) Less(i, j int) bool {
	cmp := bytes.Compare(s.c.entryBytes(i), s.c.entryBytes(j))
	if cmp != 0 {
		return cmp < 0
	}
	return s.c.codes[i] < s.c.codes[j]
}
func (s partDictCursorSorter) Swap(i, j int) {
	s.c.offs[i], s.c.offs[j] = s.c.offs[j], s.c.offs[i]
	s.c.codes[i], s.c.codes[j] = s.c.codes[j], s.c.codes[i]
}

func decodeDictionarySectionPayloadInto(section ColumnPartImageSection, payload []byte, scratch []byte) ([]byte, []byte, error) {
	switch section.Encoding {
	case 0, EncodingDictionaryDense:
	default:
		return nil, scratch, fmt.Errorf("typedcolumn: dictionaries encoding=%s is unsupported", section.Encoding)
	}
	rawBytes := section.RawBytes
	if rawBytes == 0 && section.Compression == CompressionNone {
		rawBytes = section.Length
	}
	if section.Compression == CompressionZSTD {
		if len(payload) != section.Length {
			return nil, scratch, fmt.Errorf("typedcolumn: dictionaries section payload bytes=%d want section length=%d", len(payload), section.Length)
		}
		if rawBytes <= 0 || rawBytes > maxCompressedDictionarySectionRawBytes {
			return nil, scratch, fmt.Errorf("typedcolumn: dictionaries compressed raw bytes=%d invalid or exceeds max=%d", rawBytes, maxCompressedDictionarySectionRawBytes)
		}
		out, err := decodeZstdPayload("dictionaries", payload, rawBytes, scratch)
		if err != nil {
			return nil, scratch, err
		}
		nextScratch := scratch
		if cap(out) <= zstdDecoderRingMaxMemory {
			nextScratch = out[:0]
		}
		return out, nextScratch, nil
	}
	out, err := sectionPayloadBytesWithKnownRawLength(section, payload, rawBytes, maxCompressedDictionarySectionRawBytes, "dictionaries")
	return out, scratch, err
}

func extractPartDictCursorFromDictionaryBytes(dictionaryBytes []byte, encoding Encoding, target string, copyOut bool) (partDictCursor, bool, error) {
	dec := columnPartImageDecoder{data: dictionaryBytes}
	var total int
	var err error
	dense := false
	switch encoding {
	case 0:
		count, cerr := dec.u32()
		if cerr != nil {
			return partDictCursor{}, false, cerr
		}
		total, err = dec.boundedCount(count, 8, "dictionaries")
		if err != nil {
			return partDictCursor{}, false, err
		}
	case EncodingDictionaryDense:
		dense = true
		magic, merr := dec.u32()
		if merr != nil {
			return partDictCursor{}, false, merr
		}
		if magic != dictionaryDenseMagic {
			return partDictCursor{}, false, fmt.Errorf("typedcolumn: invalid dense dictionary magic 0x%x", magic)
		}
		version, verr := dec.u16()
		if verr != nil {
			return partDictCursor{}, false, verr
		}
		if version != dictionaryDenseVersion && version != dictionaryIndexedVersion {
			return partDictCursor{}, false, fmt.Errorf("typedcolumn: unsupported dense dictionary version %d", version)
		}
		if reserved, rerr := dec.u16(); rerr != nil {
			return partDictCursor{}, false, rerr
		} else if reserved != 0 {
			return partDictCursor{}, false, fmt.Errorf("typedcolumn: dense dictionary reserved=%d want 0", reserved)
		}
		count, cerr := dec.u32()
		if cerr != nil {
			return partDictCursor{}, false, cerr
		}
		if version == dictionaryIndexedVersion {
			table, terr := parseIndexedDictionaryTable(dictionaryBytes, &dec, count)
			if terr != nil {
				return partDictCursor{}, false, terr
			}
			for _, col := range table {
				if col.name != target {
					continue
				}
				blockBytes, _, derr := decompressDictionaryColumnBlockInto(col.name, dictionaryBytes[col.offset:col.offset+col.compressedLen], col.codec, col.rawLen, nil)
				if derr != nil {
					return partDictCursor{}, false, derr
				}
				return buildPartDictCursorFromColumnBytes(blockBytes, col.entryCount, col.flags&dictionaryIndexedFlagDense != 0, target, copyOut && col.codec == CompressionNone)
			}
			return partDictCursor{}, false, nil
		}
		total, err = dec.boundedCount(count, 8, "dictionaries")
		if err != nil {
			return partDictCursor{}, false, err
		}
	default:
		return partDictCursor{}, false, fmt.Errorf("typedcolumn: dictionaries encoding=%s is unsupported", encoding)
	}

	minEntryBytes := 12
	if dense {
		minEntryBytes = 4
	}
	for idx := 0; idx < total; idx++ {
		name, nerr := dec.str()
		if nerr != nil {
			return partDictCursor{}, false, nerr
		}
		entryCount, eerr := dec.u32()
		if eerr != nil {
			return partDictCursor{}, false, eerr
		}
		entries, berr := dec.boundedCount(entryCount, minEntryBytes, "dictionary entries")
		if berr != nil {
			return partDictCursor{}, false, berr
		}
		if name != target {
			for j := 0; j < entries; j++ {
				if !dense {
					if _, ierr := dec.i64(); ierr != nil {
						return partDictCursor{}, false, ierr
					}
				}
				if serr := dec.skipStr(); serr != nil {
					return partDictCursor{}, false, serr
				}
			}
			continue
		}
		return buildPartDictCursorFromDecoder(&dec, dictionaryBytes, entries, dense, target, copyOut, false)
	}
	return partDictCursor{}, false, nil
}

func buildPartDictCursorFromColumnBytes(blockBytes []byte, entries int, dense bool, target string, copyOut bool) (partDictCursor, bool, error) {
	dec := columnPartImageDecoder{data: blockBytes}
	return buildPartDictCursorFromDecoder(&dec, blockBytes, entries, dense, target, copyOut, true)
}

func buildPartDictCursorFromDecoder(dec *columnPartImageDecoder, data []byte, entries int, dense bool, target string, copyOut bool, requireFinish bool) (partDictCursor, bool, error) {
	if entries == 0 {
		if requireFinish {
			if err := dec.finish(); err != nil {
				return partDictCursor{}, false, err
			}
		}
		return partDictCursor{}, true, nil
	}
	colStart := dec.offset
	offs := make([]uint32, entries)
	var codes []int32
	if !dense {
		codes = make([]int32, entries)
	}
	maxCode := int64(-1)
	sorted := true
	var prevVal []byte
	for j := 0; j < entries; j++ {
		var code int64
		if dense {
			code = int64(j)
		} else {
			var ierr error
			code, ierr = dec.i64()
			if ierr != nil {
				return partDictCursor{}, false, ierr
			}
			if code < 0 || code > math.MaxInt32 {
				return partDictCursor{}, false, errors.New("typedcolumn: invalid global dictionary translation")
			}
			codes[j] = int32(code)
		}
		if code > maxCode {
			maxCode = code
		}
		strOff := dec.offset
		strLenU32, lerr := dec.u32()
		if lerr != nil {
			return partDictCursor{}, false, lerr
		}
		strLen := int(strLenU32)
		if strLen < 0 || strLen > len(dec.data)-dec.offset {
			return partDictCursor{}, false, io.ErrUnexpectedEOF
		}
		val := dec.data[dec.offset : dec.offset+strLen]
		dec.offset += strLen
		if strOff-colStart > math.MaxUint32 {
			return partDictCursor{}, false, errors.New("typedcolumn: global dict column offset overflow")
		}
		offs[j] = uint32(strOff - colStart)
		if j > 0 && sorted && bytes.Compare(prevVal, val) >= 0 {
			sorted = false
		}
		prevVal = val
	}
	if requireFinish {
		if err := dec.finish(); err != nil {
			return partDictCursor{}, false, err
		}
	}
	if maxCode >= 0 && maxCode+1 > int64(entries)*4+256 {
		return partDictCursor{}, false, errQueryReadyGlobalDictSkipSparse
	}
	if !dense && maxCode >= 0 {
		seen := make([]bool, maxCode+1)
		for _, code := range codes {
			if seen[code] {
				return partDictCursor{}, false, fmt.Errorf("typedcolumn: duplicate dictionary code %d in %s", code, target)
			}
			seen[code] = true
		}
	}
	colEnd := dec.offset
	var buf []byte
	if copyOut {
		buf = make([]byte, colEnd-colStart)
		copy(buf, data[colStart:colEnd])
	} else {
		buf = data[colStart:colEnd]
	}
	cursor := partDictCursor{
		buf:      buf,
		offs:     offs,
		codes:    codes,
		remapLen: int(maxCode) + 1,
	}
	if dense && !sorted {
		// Unsorted dense dictionary (e.g. synthetic test fixture): materialize
		// explicit local codes and sort in place so the loser tree sees sorted order.
		cursor.codes = make([]int32, entries)
		for j := 0; j < entries; j++ {
			cursor.codes[j] = int32(j)
		}
		sort.Sort(partDictCursorSorter{c: &cursor})
	} else if !dense && !sorted {
		sort.Sort(partDictCursorSorter{c: &cursor})
	} else if !dense {
		// Raw encoding may have equal values under distinct codes or non-contiguous codes;
		// already verified strictly increasing by value above, codes slice stays populated.
	}
	return cursor, true, nil
}

func extractPartDictCursorFromImage(img ColumnPartImage, target string, scratch []byte) (partDictCursor, []byte, bool, error) {
	if err := img.validateForRead(); err != nil {
		return partDictCursor{}, scratch, false, err
	}
	sections := img.sectionsByKind(ColumnPartImageSectionDictionaries)
	if len(sections) == 0 {
		return partDictCursor{}, scratch, false, nil
	}
	if len(sections) != 1 {
		return partDictCursor{}, scratch, false, fmt.Errorf("typedcolumn: image has %d dictionary sections, want 1", len(sections))
	}
	sec := sections[0]
	dictBytes, nextScratch, err := decodeDictionarySectionPayloadInto(sec, img.sectionBytes(sec), scratch)
	if err != nil {
		return partDictCursor{}, nextScratch, false, err
	}
	copyOut := sec.Compression != CompressionNone
	cursor, found, err := extractPartDictCursorFromDictionaryBytes(dictBytes, sec.Encoding, target, copyOut)
	return cursor, nextScratch, found, err
}

func cursorLowerBound(c *partDictCursor, target []byte) int {
	lo, hi := 0, len(c.offs)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if bytes.Compare(c.entryBytes(mid), target) < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

type mergedGlobalDictColumn struct {
	name             string
	emptyGlobal      int32
	numValues        int
	totalStringBytes int
	workerStrings    [][]byte
	workerEnds       [][]uint32
	workerByteBase   []uint32
	partOffs         []uint32
	partRemaps       []int32
}

func (m *mergedGlobalDictColumn) memoryBytes() int64 {
	var total int64
	for _, s := range m.workerStrings {
		total += int64(cap(s))
	}
	for _, e := range m.workerEnds {
		total += int64(cap(e)) * 4
	}
	total += int64(cap(m.partOffs))*4 + int64(cap(m.partRemaps))*4
	return total
}

func mergeGlobalDictColumnFromCursors(colName string, cursors []partDictCursor, hasNullable bool, maxWorkers int) (mergedGlobalDictColumn, error) {
	numParts := len(cursors)
	partOffs := make([]uint32, numParts+1)
	var totalRemapLen uint64
	var totalEntries int64
	for p := 0; p < numParts; p++ {
		partOffs[p] = uint32(totalRemapLen)
		totalRemapLen += uint64(cursors[p].remapLen)
		if totalRemapLen > math.MaxUint32 {
			return mergedGlobalDictColumn{}, fmt.Errorf("typedcolumn: global dict %s remaps overflow", colName)
		}
		totalEntries += int64(len(cursors[p].offs))
	}
	partOffs[numParts] = uint32(totalRemapLen)

	partRemaps := make([]int32, totalRemapLen)
	for p := 0; p < numParts; p++ {
		if cursors[p].codes != nil {
			start, end := partOffs[p], partOffs[p+1]
			for i := start; i < end; i++ {
				partRemaps[i] = -1
			}
		}
	}

	if maxWorkers < 1 {
		maxWorkers = 1
	}
	workers := 1
	if totalEntries >= 4096 && numParts >= 8 && maxWorkers >= 2 {
		workers = min(maxWorkers, runtime.GOMAXPROCS(0), 8)
		if workers < 1 {
			workers = 1
		}
	}

	// Build deterministic keyspace splitters for range-partitioned parallel merging.
	var splitters [][]byte
	if workers > 1 {
		const targetSamples = 1024
		step := totalEntries / targetSamples
		if step < 1 {
			step = 1
		}
		samples := make([][]byte, 0, targetSamples+16)
		var seen int64
		for p := 0; p < numParts; p++ {
			n := int64(len(cursors[p].offs))
			if n == 0 {
				continue
			}
			offset := (step - (seen % step)) % step
			for idx := offset; idx < n; idx += step {
				samples = append(samples, cursors[p].entryBytes(int(idx)))
			}
			seen += n
		}
		if len(samples) > 1 {
			sort.Slice(samples, func(i, j int) bool {
				return bytes.Compare(samples[i], samples[j]) < 0
			})
			// Deduplicate samples in place.
			uniq := samples[:0]
			for _, s := range samples {
				if len(uniq) == 0 || !bytes.Equal(uniq[len(uniq)-1], s) {
					uniq = append(uniq, s)
				}
			}
			samples = uniq
		}
		if len(samples) >= workers {
			splitters = make([][]byte, workers-1)
			for w := 1; w < workers; w++ {
				splitters[w-1] = samples[(w*len(samples))/workers]
			}
		} else {
			workers = 1
		}
	}

	bounds := make([][]int, numParts)
	for p := 0; p < numParts; p++ {
		b := make([]int, workers+1)
		b[0] = 0
		b[workers] = len(cursors[p].offs)
		for w := 1; w < workers; w++ {
			b[w] = cursorLowerBound(&cursors[p], splitters[w-1])
		}
		bounds[p] = b
	}

	workerStrings := make([][]byte, workers)
	workerEnds := make([][]uint32, workers)
	var worker0HasEmpty bool

	runWorker := func(w int) {
		activeParts := make([]int, 0, numParts)
		var activeEntries int
		for p := 0; p < numParts; p++ {
			if bounds[p][w] < bounds[p][w+1] {
				activeParts = append(activeParts, p)
				activeEntries += bounds[p][w+1] - bounds[p][w]
			}
		}
		m := len(activeParts)
		if m == 0 {
			if w == 0 && hasNullable {
				workerEnds[0] = []uint32{0}
				worker0HasEmpty = true
			}
			return
		}

		// Estimate initial capacities conservatively from actual raw string bytes
		// so repeated short strings never over-allocate backing arrays.
		var activeBufBytes int
		for _, p := range activeParts {
			activeBufBytes += len(cursors[p].buf)
		}
		activeRawStringBytes := activeBufBytes - 4*activeEntries
		if activeRawStringBytes < 0 {
			activeRawStringBytes = 0
		}
		denom := max(2, m)
		estUnique := min(activeEntries, max(64, activeEntries/denom))
		estStringBytes := min(activeRawStringBytes, max(256, activeRawStringBytes/denom), 4<<20)
		endsBuf := make([]uint32, 0, estUnique)
		stringsBuf := make([]byte, 0, estStringBytes)

		// Power-of-2 tournament loser tree over m active part cursors.
		k := 1
		for k < m {
			k <<= 1
		}
		curIdx := make([]int, k)
		endIdx := make([]int, k)
		exhausted := make([]bool, k)
		for i := 0; i < m; i++ {
			p := activeParts[i]
			curIdx[i] = bounds[p][w]
			endIdx[i] = bounds[p][w+1]
		}
		for i := m; i < k; i++ {
			exhausted[i] = true
		}

		lessSlot := func(a, b int) bool {
			ea, eb := exhausted[a], exhausted[b]
			if ea != eb {
				return !ea
			}
			if ea {
				return a < b
			}
			cmp := bytes.Compare(
				cursors[activeParts[a]].entryBytes(curIdx[a]),
				cursors[activeParts[b]].entryBytes(curIdx[b]),
			)
			if cmp != 0 {
				return cmp < 0
			}
			return a < b
		}

		// Build loser tree: tree[1..k-1] store losers, winner holds overall minimum.
		tree := make([]int, k)
		for i := range tree {
			tree[i] = -1
		}
		winner := 0
		if k > 1 {
			// Initialize bottom-up using tournament pass from each leaf.
			winners := make([]int, k)
			for i := 0; i < k; i++ {
				winners[i] = i
			}
			size := k
			offset := k >> 1
			for size > 1 {
				for i := 0; i < offset; i++ {
					left := winners[2*i]
					right := winners[2*i+1]
					if lessSlot(left, right) {
						winners[i] = left
						tree[offset+i] = right
					} else {
						winners[i] = right
						tree[offset+i] = left
					}
				}
				size = offset
				offset >>= 1
			}
			winner = winners[0]
		}

		hasPrev := false
		var prevVal []byte
		var localIdx int32
		if w == 0 && hasNullable {
			endsBuf = append(endsBuf, 0)
			hasPrev = true
			prevVal = nil
			localIdx = 0
			worker0HasEmpty = true
		}

		for !exhausted[winner] {
			p := activeParts[winner]
			idx := curIdx[winner]
			val := cursors[p].entryBytes(idx)
			if !hasPrev || !bytes.Equal(val, prevVal) {
				if w == 0 && len(val) == 0 {
					worker0HasEmpty = true
				}
				stringsBuf = append(stringsBuf, val...)
				endsBuf = append(endsBuf, uint32(len(stringsBuf)))
				localIdx = int32(len(endsBuf) - 1)
				hasPrev = true
				prevVal = val
			}
			lc := cursors[p].localCode(idx)
			partRemaps[partOffs[p]+uint32(lc)] = localIdx

			curIdx[winner]++
			if curIdx[winner] >= endIdx[winner] {
				exhausted[winner] = true
			}
			// Replay tournament from leaf `winner` up to root.
			cur := winner
			for node := (winner + k) >> 1; node > 0; node >>= 1 {
				opp := tree[node]
				if !lessSlot(cur, opp) {
					tree[node] = cur
					cur = opp
				}
			}
			winner = cur
		}

		workerStrings[w] = stringsBuf
		workerEnds[w] = endsBuf
	}

	if workers == 1 {
		runWorker(0)
	} else {
		var wg sync.WaitGroup
		wg.Add(workers)
		for w := 0; w < workers; w++ {
			go func(worker int) {
				defer wg.Done()
				runWorker(worker)
			}(w)
		}
		wg.Wait()
	}

	workerValueBase := make([]int32, workers)
	workerByteBase := make([]uint32, workers)
	var totalValues uint64
	var totalStringBytes uint64
	for w := 0; w < workers; w++ {
		if totalValues > math.MaxInt32 {
			return mergedGlobalDictColumn{}, fmt.Errorf("typedcolumn: global dict %s value count overflow", colName)
		}
		if totalStringBytes > math.MaxUint32 {
			return mergedGlobalDictColumn{}, fmt.Errorf("typedcolumn: global dict %s string bytes overflow", colName)
		}
		workerValueBase[w] = int32(totalValues)
		workerByteBase[w] = uint32(totalStringBytes)
		totalValues += uint64(len(workerEnds[w]))
		totalStringBytes += uint64(len(workerStrings[w]))
	}
	if totalValues > math.MaxInt32 || totalStringBytes > math.MaxUint32 {
		return mergedGlobalDictColumn{}, fmt.Errorf("typedcolumn: global dict %s output size overflow", colName)
	}

	// Shift worker-local global codes by workerValueBase[w] for w > 0.
	if workers > 1 {
		var wg sync.WaitGroup
		wg.Add(workers - 1)
		for w := 1; w < workers; w++ {
			go func(worker int) {
				defer wg.Done()
				base := workerValueBase[worker]
				if base == 0 {
					return
				}
				for p := 0; p < numParts; p++ {
					start, end := bounds[p][worker], bounds[p][worker+1]
					if start >= end {
						continue
					}
					pOff := partOffs[p]
					if cursors[p].codes == nil {
						s := partRemaps[pOff+uint32(start) : pOff+uint32(end)]
						for i := range s {
							s[i] += base
						}
					} else {
						for idx := start; idx < end; idx++ {
							lc := cursors[p].codes[idx]
							partRemaps[pOff+uint32(lc)] += base
						}
					}
				}
			}(w)
		}
		wg.Wait()
	}

	emptyGlobal := int32(-1)
	if worker0HasEmpty {
		emptyGlobal = 0
	}
	return mergedGlobalDictColumn{
		name:             colName,
		emptyGlobal:      emptyGlobal,
		numValues:        int(totalValues),
		totalStringBytes: int(totalStringBytes),
		workerStrings:    workerStrings,
		workerEnds:       workerEnds,
		workerByteBase:   workerByteBase,
		partOffs:         partOffs,
		partRemaps:       partRemaps,
	}, nil
}

func buildQueryReadyGlobalDictSection(partImages []ColumnPartImage) ([]byte, error) {
	numParts := len(partImages)
	if numParts == 0 {
		return nil, nil
	}
	colSet := make(map[string]bool)
	hasNullable := make(map[string]bool)
	for partIdx := range partImages {
		descSec, err := partImages[partIdx].singleSection(ColumnPartImageSectionDescriptor)
		if err != nil {
			return nil, err
		}
		_, cols, err := decodeColumnPartDescriptorSection(partImages[partIdx].sectionBytes(descSec))
		if err != nil {
			return nil, err
		}
		for _, c := range cols {
			if c.Definition.Type == ColumnTypeLowCardinalityCode {
				colSet[c.Definition.Name] = true
				if c.Definition.Encoding == EncodingNullableInt64 {
					hasNullable[c.Definition.Name] = true
				}
			}
		}
	}
	if len(colSet) == 0 {
		return nil, nil
	}
	colNames := make([]string, 0, len(colSet))
	for name := range colSet {
		colNames = append(colNames, name)
	}
	sort.Strings(colNames)

	workers := min(runtime.GOMAXPROCS(0), numParts, 8)
	if workers < 1 {
		workers = 1
	}

	encodedCols := make([]mergedGlobalDictColumn, 0, len(colNames))
	for _, colName := range colNames {
		cursors := make([]partDictCursor, numParts)
		if numParts < 8 || workers == 1 {
			var scratch []byte
			var skipSparse bool
			for p := 0; p < numParts; p++ {
				cur, nextScratch, _, err := extractPartDictCursorFromImage(partImages[p], colName, scratch)
				scratch = nextScratch
				if errors.Is(err, errQueryReadyGlobalDictSkipSparse) {
					skipSparse = true
					break
				}
				if err != nil {
					return nil, fmt.Errorf("typedcolumn: global dict part %d decode %s: %w", p, colName, err)
				}
				cursors[p] = cur
			}
			if skipSparse {
				continue
			}
		} else {
			var nextPart atomic.Int64
			var failed atomic.Bool
			workerErrs := make([]error, workers)
			var wg sync.WaitGroup
			wg.Add(workers)
			for w := 0; w < workers; w++ {
				go func(worker int) {
					defer wg.Done()
					var scratch []byte
					for {
						if failed.Load() {
							return
						}
						p := int(nextPart.Add(1) - 1)
						if p >= numParts {
							return
						}
						cur, nextScratch, _, err := extractPartDictCursorFromImage(partImages[p], colName, scratch)
						scratch = nextScratch
						if err != nil {
							if errors.Is(err, errQueryReadyGlobalDictSkipSparse) {
								workerErrs[worker] = errQueryReadyGlobalDictSkipSparse
							} else {
								workerErrs[worker] = fmt.Errorf("typedcolumn: global dict part %d decode %s: %w", p, colName, err)
							}
							failed.Store(true)
							return
						}
						cursors[p] = cur
					}
				}(w)
			}
			wg.Wait()
			var skipSparse bool
			for _, werr := range workerErrs {
				if werr != nil {
					if errors.Is(werr, errQueryReadyGlobalDictSkipSparse) {
						skipSparse = true
						continue
					}
					return nil, werr
				}
			}
			if skipSparse {
				continue
			}
		}

		merged, err := mergeGlobalDictColumnFromCursors(colName, cursors, hasNullable[colName], workers)
		cursors = nil
		if err != nil {
			return nil, err
		}
		encodedCols = append(encodedCols, merged)
	}
	if len(encodedCols) == 0 {
		return nil, nil
	}

	dirBytes := 0
	for _, c := range encodedCols {
		dirBytes += 4 + len(c.name) + 4 + 4 + 8 + 8 + 8 + 8 + 8 + 4
	}
	payloadOff := (queryReadyGlobalDictHeader + dirBytes + 7) &^ 7
	type colLayout struct {
		stringsOff  int
		stringsLen  int
		strEndsOff  int
		partOffsOff int
		remapsOff   int
		remapsCount int
	}
	layouts := make([]colLayout, len(encodedCols))
	cursor := payloadOff
	for ci, c := range encodedCols {
		l := colLayout{
			stringsOff:  cursor,
			stringsLen:  c.totalStringBytes,
			remapsCount: len(c.partRemaps),
		}
		cursor += c.totalStringBytes
		cursor = (cursor + 3) &^ 3
		l.strEndsOff = cursor
		cursor += c.numValues * 4
		l.partOffsOff = cursor
		cursor += (numParts + 1) * 4
		l.remapsOff = cursor
		cursor += len(c.partRemaps) * 4
		layouts[ci] = l
	}

	out := make([]byte, cursor)
	binary.LittleEndian.PutUint32(out[0:4], queryReadyGlobalDictMagic)
	binary.LittleEndian.PutUint16(out[4:6], queryReadyGlobalDictVersion)
	binary.LittleEndian.PutUint16(out[6:8], queryReadyGlobalDictFlagLexSorted)
	binary.LittleEndian.PutUint32(out[8:12], uint32(len(encodedCols)))
	binary.LittleEndian.PutUint32(out[12:16], uint32(numParts))

	dirPos := queryReadyGlobalDictHeader
	for ci, c := range encodedCols {
		l := layouts[ci]
		binary.LittleEndian.PutUint32(out[dirPos:dirPos+4], uint32(len(c.name)))
		dirPos += 4
		copy(out[dirPos:dirPos+len(c.name)], c.name)
		dirPos += len(c.name)
		binary.LittleEndian.PutUint32(out[dirPos:dirPos+4], uint32(c.emptyGlobal))
		dirPos += 4
		binary.LittleEndian.PutUint32(out[dirPos:dirPos+4], uint32(c.numValues))
		dirPos += 4
		binary.LittleEndian.PutUint64(out[dirPos:dirPos+8], uint64(l.stringsOff))
		dirPos += 8
		binary.LittleEndian.PutUint64(out[dirPos:dirPos+8], uint64(l.stringsLen))
		dirPos += 8
		binary.LittleEndian.PutUint64(out[dirPos:dirPos+8], uint64(l.strEndsOff))
		dirPos += 8
		binary.LittleEndian.PutUint64(out[dirPos:dirPos+8], uint64(l.partOffsOff))
		dirPos += 8
		binary.LittleEndian.PutUint64(out[dirPos:dirPos+8], uint64(l.remapsOff))
		dirPos += 8
		binary.LittleEndian.PutUint32(out[dirPos:dirPos+4], uint32(l.remapsCount))
		dirPos += 4

		sPos := l.stringsOff
		ePos := l.strEndsOff
		for w := range c.workerStrings {
			copy(out[sPos:sPos+len(c.workerStrings[w])], c.workerStrings[w])
			sPos += len(c.workerStrings[w])
			base := c.workerByteBase[w]
			for _, endOff := range c.workerEnds[w] {
				binary.LittleEndian.PutUint32(out[ePos:ePos+4], base+endOff)
				ePos += 4
			}
		}
		pPos := l.partOffsOff
		for _, po := range c.partOffs {
			binary.LittleEndian.PutUint32(out[pPos:pPos+4], po)
			pPos += 4
		}
		rPos := l.remapsOff
		for _, gCode := range c.partRemaps {
			binary.LittleEndian.PutUint32(out[rPos:rPos+4], uint32(gCode))
			rPos += 4
		}
	}
	return out, nil
}

type streamPartDictMeta struct {
	imageOffset int
	hasDictSec  bool
	dictSec     ColumnPartImageSection
	stringCols  []string
	nullableCol []string
}

type queryReadyStreamReadWriterAt interface {
	io.ReaderAt
	io.WriterAt
}

func writeAllAt(w io.WriterAt, data []byte, off int64) error {
	for len(data) > 0 {
		n, err := w.WriteAt(data, off)
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		data = data[n:]
		off += int64(n)
	}
	return nil
}

func writeZerosAt(w io.WriterAt, off int64, n int) error {
	if n <= 0 {
		return nil
	}
	var zeros [4096]byte
	for n > 0 {
		chunk := min(n, len(zeros))
		if err := writeAllAt(w, zeros[:chunk], off); err != nil {
			return err
		}
		off += int64(chunk)
		n -= chunk
	}
	return nil
}

func readFullAt(r io.ReaderAt, buf []byte, off int64) error {
	for len(buf) > 0 {
		n, err := r.ReadAt(buf, off)
		buf = buf[n:]
		off += int64(n)
		if err != nil {
			if errors.Is(err, io.EOF) && len(buf) == 0 {
				return nil
			}
			return err
		}
		if n == 0 {
			return io.ErrUnexpectedEOF
		}
	}
	return nil
}

// streamQueryReadyGlobalDictSection merges and streams QRGD V1 one string column
// at a time directly to rw starting at gdBaseOffset, freeing each column's
// cursors and buffers before starting the next column.
func streamQueryReadyGlobalDictSection(rw queryReadyStreamReadWriterAt, gdBaseOffset int64, parts []streamPartDictMeta, maxWorkers int) (int, uint32, int64, error) {
	numParts := len(parts)
	if numParts == 0 {
		return 0, 0, 0, nil
	}
	colSet := make(map[string]bool)
	hasNullable := make(map[string]bool)
	for i := range parts {
		for _, name := range parts[i].stringCols {
			colSet[name] = true
		}
		for _, name := range parts[i].nullableCol {
			hasNullable[name] = true
		}
	}
	if len(colSet) == 0 {
		return 0, 0, 0, nil
	}
	colNames := make([]string, 0, len(colSet))
	for name := range colSet {
		colNames = append(colNames, name)
	}
	sort.Strings(colNames)

	// Dense dictionaries always have maxCode == entries-1 and can never be
	// sparse. If any part uses raw dictionary encoding (Encoding == 0), pre-check
	// sparse-skip decisions so payloadStart matches buildQueryReadyGlobalDictSection
	// byte-for-byte even when some columns are skipped.
	hasRawDict := false
	for i := range parts {
		if parts[i].hasDictSec && parts[i].dictSec.Encoding == 0 && parts[i].dictSec.Length > 0 {
			hasRawDict = true
			break
		}
	}
	if hasRawDict {
		sparseCols := make(map[string]bool)
		var compScratch, decompScratch []byte
		for p := range parts {
			meta := parts[p]
			if !meta.hasDictSec || meta.dictSec.Encoding != 0 || meta.dictSec.Length == 0 {
				continue
			}
			secLen := meta.dictSec.Length
			if cap(compScratch) < secLen {
				compScratch = make([]byte, secLen)
			}
			compBuf := compScratch[:secLen]
			if err := readFullAt(rw, compBuf, int64(meta.imageOffset)+int64(meta.dictSec.Offset)); err != nil {
				return 0, 0, 0, fmt.Errorf("typedcolumn: global dict part %d sparse precheck: %w", p, err)
			}
			dictBytes, nextDecomp, err := decodeDictionarySectionPayloadInto(meta.dictSec, compBuf, decompScratch)
			decompScratch = nextDecomp
			if err != nil {
				return 0, 0, 0, fmt.Errorf("typedcolumn: global dict part %d sparse precheck: %w", p, err)
			}
			for _, colName := range colNames {
				if sparseCols[colName] {
					continue
				}
				_, _, cerr := extractPartDictCursorFromDictionaryBytes(dictBytes, meta.dictSec.Encoding, colName, false)
				if errors.Is(cerr, errQueryReadyGlobalDictSkipSparse) {
					sparseCols[colName] = true
				} else if cerr != nil {
					return 0, 0, 0, fmt.Errorf("typedcolumn: global dict part %d decode %s: %w", p, colName, cerr)
				}
			}
		}
		if len(sparseCols) > 0 {
			retained := colNames[:0]
			for _, name := range colNames {
				if !sparseCols[name] {
					retained = append(retained, name)
				}
			}
			colNames = retained
			if len(colNames) == 0 {
				return 0, 0, 0, nil
			}
		}
	}

	maxDirBytes := 0
	for _, name := range colNames {
		maxDirBytes += 4 + len(name) + 4 + 4 + 8 + 8 + 8 + 8 + 8 + 4
	}
	payloadStart := (queryReadyGlobalDictHeader + maxDirBytes + 7) &^ 7
	cursor := payloadStart

	workers := min(maxWorkers, runtime.GOMAXPROCS(0), numParts, 8)
	if workers < 1 {
		workers = 1
	}

	type streamedDirEntry struct {
		name        string
		emptyGlobal int32
		numValues   int
		stringsOff  int
		stringsLen  int
		strEndsOff  int
		partOffsOff int
		remapsOff   int
		remapsCount int
	}
	dirEntries := make([]streamedDirEntry, 0, len(colNames))
	var peakBufBytes int64
	const chunkCap = 64 << 10
	ioBuf := make([]byte, chunkCap)

	for _, colName := range colNames {
		cursors := make([]partDictCursor, numParts)
		readPart := func(p int, compScratch, decompScratch []byte) ([]byte, []byte, error) {
			meta := parts[p]
			if !meta.hasDictSec || meta.dictSec.Length == 0 {
				return compScratch, decompScratch, nil
			}
			secLen := meta.dictSec.Length
			if cap(compScratch) < secLen {
				compScratch = make([]byte, secLen)
			}
			compBuf := compScratch[:secLen]
			if err := readFullAt(rw, compBuf, int64(meta.imageOffset)+int64(meta.dictSec.Offset)); err != nil {
				return compScratch, decompScratch, err
			}
			dictBytes, nextDecomp, err := decodeDictionarySectionPayloadInto(meta.dictSec, compBuf, decompScratch)
			if err != nil {
				return compScratch, nextDecomp, err
			}
			// Always copyOut because compBuf/decompScratch are reused across parts.
			cur, _, err := extractPartDictCursorFromDictionaryBytes(dictBytes, meta.dictSec.Encoding, colName, true)
			if err != nil {
				return compScratch, nextDecomp, err
			}
			cursors[p] = cur
			return compScratch, nextDecomp, nil
		}

		if numParts < 8 || workers == 1 {
			var compScratch, decompScratch []byte
			var skipSparse bool
			for p := 0; p < numParts; p++ {
				var err error
				compScratch, decompScratch, err = readPart(p, compScratch, decompScratch)
				if errors.Is(err, errQueryReadyGlobalDictSkipSparse) {
					skipSparse = true
					break
				}
				if err != nil {
					return 0, 0, 0, fmt.Errorf("typedcolumn: global dict part %d decode %s: %w", p, colName, err)
				}
			}
			if skipSparse {
				continue
			}
		} else {
			var nextPart atomic.Int64
			var failed atomic.Bool
			workerErrs := make([]error, workers)
			var wg sync.WaitGroup
			wg.Add(workers)
			for w := 0; w < workers; w++ {
				go func(worker int) {
					defer wg.Done()
					var compScratch, decompScratch []byte
					for {
						if failed.Load() {
							return
						}
						p := int(nextPart.Add(1) - 1)
						if p >= numParts {
							return
						}
						var err error
						compScratch, decompScratch, err = readPart(p, compScratch, decompScratch)
						if err != nil {
							if errors.Is(err, errQueryReadyGlobalDictSkipSparse) {
								workerErrs[worker] = errQueryReadyGlobalDictSkipSparse
							} else {
								workerErrs[worker] = fmt.Errorf("typedcolumn: global dict part %d decode %s: %w", p, colName, err)
							}
							failed.Store(true)
							return
						}
					}
				}(w)
			}
			wg.Wait()
			var skipSparse bool
			for _, werr := range workerErrs {
				if werr != nil {
					if errors.Is(werr, errQueryReadyGlobalDictSkipSparse) {
						skipSparse = true
						continue
					}
					return 0, 0, 0, werr
				}
			}
			if skipSparse {
				continue
			}
		}

		var cursorBytes int64
		for p := range cursors {
			cursorBytes += cursors[p].memoryBytes()
		}

		merged, err := mergeGlobalDictColumnFromCursors(colName, cursors, hasNullable[colName], workers)
		cursors = nil
		if err != nil {
			return 0, 0, 0, err
		}
		if colPeak := cursorBytes + merged.memoryBytes() + int64(chunkCap); colPeak > peakBufBytes {
			peakBufBytes = colPeak
		}

		stringsOff := cursor
		sPos := int64(stringsOff)
		for w := range merged.workerStrings {
			if len(merged.workerStrings[w]) > 0 {
				if err := writeAllAt(rw, merged.workerStrings[w], gdBaseOffset+sPos); err != nil {
					return 0, 0, 0, err
				}
				sPos += int64(len(merged.workerStrings[w]))
			}
		}
		cursor += merged.totalStringBytes
		alignedEnds := (cursor + 3) &^ 3
		if pad := alignedEnds - cursor; pad > 0 {
			if err := writeZerosAt(rw, gdBaseOffset+int64(cursor), pad); err != nil {
				return 0, 0, 0, err
			}
		}
		cursor = alignedEnds

		strEndsOff := cursor
		ePos := int64(strEndsOff)
		bufPos := 0
		flushIOBuf := func() error {
			if bufPos == 0 {
				return nil
			}
			if err := writeAllAt(rw, ioBuf[:bufPos], gdBaseOffset+ePos); err != nil {
				return err
			}
			ePos += int64(bufPos)
			bufPos = 0
			return nil
		}
		for w := range merged.workerEnds {
			base := merged.workerByteBase[w]
			for _, endOff := range merged.workerEnds[w] {
				if bufPos+4 > len(ioBuf) {
					if err := flushIOBuf(); err != nil {
						return 0, 0, 0, err
					}
				}
				binary.LittleEndian.PutUint32(ioBuf[bufPos:bufPos+4], base+endOff)
				bufPos += 4
			}
		}
		if err := flushIOBuf(); err != nil {
			return 0, 0, 0, err
		}
		cursor += merged.numValues * 4

		partOffsOff := cursor
		ePos = int64(partOffsOff)
		for _, po := range merged.partOffs {
			if bufPos+4 > len(ioBuf) {
				if err := flushIOBuf(); err != nil {
					return 0, 0, 0, err
				}
			}
			binary.LittleEndian.PutUint32(ioBuf[bufPos:bufPos+4], po)
			bufPos += 4
		}
		if err := flushIOBuf(); err != nil {
			return 0, 0, 0, err
		}
		cursor += (numParts + 1) * 4

		remapsOff := cursor
		ePos = int64(remapsOff)
		for _, gCode := range merged.partRemaps {
			if bufPos+4 > len(ioBuf) {
				if err := flushIOBuf(); err != nil {
					return 0, 0, 0, err
				}
			}
			binary.LittleEndian.PutUint32(ioBuf[bufPos:bufPos+4], uint32(gCode))
			bufPos += 4
		}
		if err := flushIOBuf(); err != nil {
			return 0, 0, 0, err
		}
		cursor += len(merged.partRemaps) * 4

		dirEntries = append(dirEntries, streamedDirEntry{
			name:        colName,
			emptyGlobal: merged.emptyGlobal,
			numValues:   merged.numValues,
			stringsOff:  stringsOff,
			stringsLen:  merged.totalStringBytes,
			strEndsOff:  strEndsOff,
			partOffsOff: partOffsOff,
			remapsOff:   remapsOff,
			remapsCount: len(merged.partRemaps),
		})
	}

	if len(dirEntries) == 0 {
		return 0, 0, 0, nil
	}

	headerBuf := make([]byte, payloadStart)
	binary.LittleEndian.PutUint32(headerBuf[0:4], queryReadyGlobalDictMagic)
	binary.LittleEndian.PutUint16(headerBuf[4:6], queryReadyGlobalDictVersion)
	binary.LittleEndian.PutUint16(headerBuf[6:8], queryReadyGlobalDictFlagLexSorted)
	binary.LittleEndian.PutUint32(headerBuf[8:12], uint32(len(dirEntries)))
	binary.LittleEndian.PutUint32(headerBuf[12:16], uint32(numParts))
	dirPos := queryReadyGlobalDictHeader
	for _, d := range dirEntries {
		binary.LittleEndian.PutUint32(headerBuf[dirPos:dirPos+4], uint32(len(d.name)))
		dirPos += 4
		copy(headerBuf[dirPos:dirPos+len(d.name)], d.name)
		dirPos += len(d.name)
		binary.LittleEndian.PutUint32(headerBuf[dirPos:dirPos+4], uint32(d.emptyGlobal))
		dirPos += 4
		binary.LittleEndian.PutUint32(headerBuf[dirPos:dirPos+4], uint32(d.numValues))
		dirPos += 4
		binary.LittleEndian.PutUint64(headerBuf[dirPos:dirPos+8], uint64(d.stringsOff))
		dirPos += 8
		binary.LittleEndian.PutUint64(headerBuf[dirPos:dirPos+8], uint64(d.stringsLen))
		dirPos += 8
		binary.LittleEndian.PutUint64(headerBuf[dirPos:dirPos+8], uint64(d.strEndsOff))
		dirPos += 8
		binary.LittleEndian.PutUint64(headerBuf[dirPos:dirPos+8], uint64(d.partOffsOff))
		dirPos += 8
		binary.LittleEndian.PutUint64(headerBuf[dirPos:dirPos+8], uint64(d.remapsOff))
		dirPos += 8
		binary.LittleEndian.PutUint32(headerBuf[dirPos:dirPos+4], uint32(d.remapsCount))
		dirPos += 4
	}
	if err := writeAllAt(rw, headerBuf, gdBaseOffset); err != nil {
		return 0, 0, 0, err
	}

	// Compute QRGD Castagnoli CRC-32C sequentially via ReadAt in a 256 KiB scratch buffer.
	const crcBufSize = 256 << 10
	crcBuf := make([]byte, min(cursor, crcBufSize))
	var gdCRC uint32
	for off := 0; off < cursor; {
		n := min(len(crcBuf), cursor-off)
		if err := readFullAt(rw, crcBuf[:n], gdBaseOffset+int64(off)); err != nil {
			return 0, 0, 0, err
		}
		gdCRC = crc.UpdateCastagnoli(gdCRC, crcBuf[:n])
		off += n
	}
	return cursor, gdCRC, peakBufBytes, nil
}

func parseQueryReadyGlobalDictSection(data []byte, expectedParts int) (map[string]queryReadyPersistedGlobalDictView, error) {
	if len(data) < queryReadyGlobalDictHeader {
		return nil, fmt.Errorf("typedcolumn: global dict section bytes=%d shorter than header=%d", len(data), queryReadyGlobalDictHeader)
	}
	if got := binary.LittleEndian.Uint32(data[0:4]); got != queryReadyGlobalDictMagic {
		return nil, fmt.Errorf("typedcolumn: invalid global dict magic 0x%x", got)
	}
	if got := binary.LittleEndian.Uint16(data[4:6]); got != queryReadyGlobalDictVersion {
		return nil, fmt.Errorf("typedcolumn: unsupported global dict version %d", got)
	}
	flags := binary.LittleEndian.Uint16(data[6:8])
	if flags&^queryReadyGlobalDictFlagLexSorted != 0 {
		return nil, fmt.Errorf("typedcolumn: global dict unsupported flags 0x%x", flags)
	}
	lexSorted := flags&queryReadyGlobalDictFlagLexSorted != 0
	dataLen := uint64(len(data))
	numColsU64 := uint64(binary.LittleEndian.Uint32(data[8:12]))
	numPartsU64 := uint64(binary.LittleEndian.Uint32(data[12:16]))
	if expectedParts < 0 || numPartsU64 != uint64(expectedParts) {
		return nil, fmt.Errorf("typedcolumn: global dict parts=%d want %d", numPartsU64, expectedParts)
	}
	if numColsU64 > (dataLen-uint64(queryReadyGlobalDictHeader))/56 {
		return nil, fmt.Errorf("typedcolumn: global dict cols=%d exceed section size=%d", numColsU64, len(data))
	}
	numCols := int(numColsU64)
	numParts := int(numPartsU64)
	out := make(map[string]queryReadyPersistedGlobalDictView, numCols)
	pos := uint64(queryReadyGlobalDictHeader)
	for i := 0; i < numCols; i++ {
		if dataLen-pos < 4 {
			return nil, errors.New("typedcolumn: truncated global dict column name length")
		}
		nameLenU64 := uint64(binary.LittleEndian.Uint32(data[pos : pos+4]))
		pos += 4
		if nameLenU64 > dataLen-pos || dataLen-pos-nameLenU64 < 52 {
			return nil, errors.New("typedcolumn: truncated global dict column entry")
		}
		name := string(data[pos : pos+nameLenU64])
		pos += nameLenU64
		emptyGlobal := int(int32(binary.LittleEndian.Uint32(data[pos : pos+4])))
		pos += 4
		numValuesU64 := uint64(binary.LittleEndian.Uint32(data[pos : pos+4]))
		pos += 4
		stringsOffU64 := binary.LittleEndian.Uint64(data[pos : pos+8])
		pos += 8
		stringsLenU64 := binary.LittleEndian.Uint64(data[pos : pos+8])
		pos += 8
		strEndsOffU64 := binary.LittleEndian.Uint64(data[pos : pos+8])
		pos += 8
		partOffsOffU64 := binary.LittleEndian.Uint64(data[pos : pos+8])
		pos += 8
		remapsOffU64 := binary.LittleEndian.Uint64(data[pos : pos+8])
		pos += 8
		remapsCountU64 := uint64(binary.LittleEndian.Uint32(data[pos : pos+4]))
		pos += 4

		if stringsOffU64 > dataLen || stringsLenU64 > dataLen-stringsOffU64 {
			return nil, fmt.Errorf("typedcolumn: global dict %s strings out of bounds", name)
		}
		if numValuesU64 > dataLen/4 {
			return nil, fmt.Errorf("typedcolumn: global dict %s strEnds count overflow", name)
		}
		strEndsLenU64 := numValuesU64 * 4
		if strEndsOffU64 > dataLen || strEndsLenU64 > dataLen-strEndsOffU64 {
			return nil, fmt.Errorf("typedcolumn: global dict %s strEnds out of bounds", name)
		}
		if numPartsU64+1 > dataLen/4 {
			return nil, fmt.Errorf("typedcolumn: global dict %s partOffs count overflow", name)
		}
		partOffsLenU64 := (numPartsU64 + 1) * 4
		if partOffsOffU64 > dataLen || partOffsLenU64 > dataLen-partOffsOffU64 {
			return nil, fmt.Errorf("typedcolumn: global dict %s partOffs out of bounds", name)
		}
		if remapsCountU64 > dataLen/4 {
			return nil, fmt.Errorf("typedcolumn: global dict %s remaps count overflow", name)
		}
		remapsLenU64 := remapsCountU64 * 4
		if remapsOffU64 > dataLen || remapsLenU64 > dataLen-remapsOffU64 {
			return nil, fmt.Errorf("typedcolumn: global dict %s remaps out of bounds", name)
		}
		stringsOff, stringsLen := int(stringsOffU64), int(stringsLenU64)
		strEndsOff, strEndsLen := int(strEndsOffU64), int(strEndsLenU64)
		partOffsOff, partOffsLen := int(partOffsOffU64), int(partOffsLenU64)
		remapsOff, remapsLen := int(remapsOffU64), int(remapsLenU64)
		colStrings := data[stringsOff : stringsOff+stringsLen]
		colStrEndOffs := data[strEndsOff : strEndsOff+strEndsLen]
		if lexSorted && numValuesU64 > 0 {
			prevEnd := uint32(0)
			var prevSlice []byte
			for j := 0; j < int(numValuesU64); j++ {
				end := binary.LittleEndian.Uint32(colStrEndOffs[j*4 : j*4+4])
				if end < prevEnd || int(end) > stringsLen {
					return nil, fmt.Errorf("typedcolumn: global dict %s invalid string end offset %d at index %d", name, end, j)
				}
				curSlice := colStrings[prevEnd:end]
				if j > 0 && bytes.Compare(prevSlice, curSlice) >= 0 {
					return nil, fmt.Errorf("typedcolumn: global dict %s not strictly lex-sorted at index %d", name, j)
				}
				prevSlice = curSlice
				prevEnd = end
			}
		}
		out[name] = queryReadyPersistedGlobalDictView{
			name:        name,
			emptyGlobal: emptyGlobal,
			numValues:   int(numValuesU64),
			numParts:    numParts,
			lexSorted:   lexSorted,
			strings:     data[stringsOff : stringsOff+stringsLen],
			strEndOffs:  data[strEndsOff : strEndsOff+strEndsLen],
			partOffs:    data[partOffsOff : partOffsOff+partOffsLen],
			remaps:      data[remapsOff : remapsOff+remapsLen],
		}
	}
	return out, nil
}

func decodeRemapInt32(dst []int, raw []byte) {
	if len(dst) == 0 {
		return
	}
	_ = raw[len(dst)*4-1]
	for i := range dst {
		dst[i] = int(int32(binary.LittleEndian.Uint32(raw[i*4 : i*4+4])))
	}
}

func materializePersistedQueryReadyDomain(view queryReadyPersistedGlobalDictView, totalParts int, deltaImages []ColumnPartImage, deltaHasNullable bool) (queryReadyExecutionDomain, error) {
	var values []string
	var persisted *queryReadyPersistedGlobalDictView
	if len(deltaImages) == 0 && view.numValues > 4096 {
		// Keep zero-copy O(1) lazy view into QRBG; avoid allocating arena + 1M+ string headers.
		viewCopy := view
		persisted = &viewCopy
	} else {
		arena := string(view.strings)
		values = make([]string, view.numValues)
		prev := 0
		for i := 0; i < view.numValues; i++ {
			end := int(binary.LittleEndian.Uint32(view.strEndOffs[i*4 : i*4+4]))
			if end < prev || end > len(arena) {
				return queryReadyExecutionDomain{}, fmt.Errorf("typedcolumn: global dict %s invalid string end offset %d", view.name, end)
			}
			values[i] = arena[prev:end]
			prev = end
		}
	}
	remapsCount := len(view.remaps) / 4
	byPart := make([][]int, totalParts)
	for p := 0; p < view.numParts; p++ {
		start := int(binary.LittleEndian.Uint32(view.partOffs[p*4 : p*4+4]))
		end := int(binary.LittleEndian.Uint32(view.partOffs[(p+1)*4 : (p+1)*4+4]))
		if start < 0 || end < start || end > remapsCount {
			return queryReadyExecutionDomain{}, fmt.Errorf("typedcolumn: global dict %s invalid part[%d] remap range [%d:%d)", view.name, p, start, end)
		}
	}
	const parallelRemapThreshold = 65536
	if view.numParts >= 4 && remapsCount >= parallelRemapThreshold && runtime.GOMAXPROCS(0) > 1 {
		workers := runtime.GOMAXPROCS(0)
		if workers > view.numParts {
			workers = view.numParts
		}
		var nextPart atomic.Int64
		var wg sync.WaitGroup
		wg.Add(workers)
		for w := 0; w < workers; w++ {
			go func() {
				defer wg.Done()
				for {
					p := int(nextPart.Add(1) - 1)
					if p >= view.numParts {
						return
					}
					start := int(binary.LittleEndian.Uint32(view.partOffs[p*4 : p*4+4]))
					end := int(binary.LittleEndian.Uint32(view.partOffs[(p+1)*4 : (p+1)*4+4]))
					n := end - start
					partRemap := make([]int, n)
					decodeRemapInt32(partRemap, view.remaps[start*4:end*4])
					byPart[p] = partRemap
				}
			}()
		}
		wg.Wait()
	} else {
		remapSlab := make([]int, remapsCount)
		if remapsCount >= parallelRemapThreshold && runtime.GOMAXPROCS(0) > 1 {
			workers := runtime.GOMAXPROCS(0)
			if maxWorkers := remapsCount / parallelRemapThreshold; workers > maxWorkers {
				workers = maxWorkers
			}
			if workers > 1 {
				chunkSize := remapsCount / workers
				var wg sync.WaitGroup
				wg.Add(workers - 1)
				for w := 0; w < workers; w++ {
					lo := w * chunkSize
					hi := lo + chunkSize
					if w == workers-1 {
						hi = remapsCount
					}
					if w == 0 {
						continue
					}
					go func(lo, hi int) {
						defer wg.Done()
						decodeRemapInt32(remapSlab[lo:hi], view.remaps[lo*4:hi*4])
					}(lo, hi)
				}
				decodeRemapInt32(remapSlab[:chunkSize], view.remaps[:chunkSize*4])
				wg.Wait()
			} else {
				decodeRemapInt32(remapSlab, view.remaps)
			}
		} else {
			decodeRemapInt32(remapSlab, view.remaps)
		}
		for p := 0; p < view.numParts; p++ {
			start := int(binary.LittleEndian.Uint32(view.partOffs[p*4 : p*4+4]))
			end := int(binary.LittleEndian.Uint32(view.partOffs[(p+1)*4 : (p+1)*4+4]))
			byPart[p] = remapSlab[start:end]
		}
	}
	emptyGlobal := view.emptyGlobal
	if len(deltaImages) > 0 {
		// Incrementally merge only delta parts onto the persisted base domain.
		unique := make(map[string]int, len(values)+64)
		for i, v := range values {
			unique[v] = i
		}
		if deltaHasNullable && emptyGlobal < 0 {
			if idx, ok := unique[""]; ok {
				emptyGlobal = idx
			} else {
				emptyGlobal = len(values)
				unique[""] = emptyGlobal
				values = append(values, "")
			}
		}
		var scratch []byte
		for di, img := range deltaImages {
			var entries []dictCodeValue
			var err error
			entries, scratch, _, err = img.DictionaryEntriesForColumnInto(view.name, scratch)
			if err != nil {
				return queryReadyExecutionDomain{}, err
			}
			maxCode := int64(-1)
			for _, e := range entries {
				if e.code > maxCode {
					maxCode = e.code
				}
			}
			translation := make([]int, int(maxCode)+1)
			for i := range translation {
				translation[i] = -1
			}
			for _, e := range entries {
				if e.code < 0 || int(e.code) >= len(translation) {
					return queryReadyExecutionDomain{}, errors.New("typedcolumn: invalid delta dictionary translation")
				}
				gCode, ok := unique[e.value]
				if !ok {
					gCode = len(values)
					unique[e.value] = gCode
					values = append(values, e.value)
					if e.value == "" {
						emptyGlobal = gCode
					}
				}
				translation[e.code] = gCode
			}
			byPart[view.numParts+di] = translation
		}
	}
	return queryReadyExecutionDomain{
		values:      values,
		persisted:   persisted,
		byPart:      byPart,
		emptyGlobal: emptyGlobal,
	}, nil
}
