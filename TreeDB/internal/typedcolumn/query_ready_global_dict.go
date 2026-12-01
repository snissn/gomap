package typedcolumn

import (
	"encoding/binary"
	"errors"
	"fmt"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
)

const (
	queryReadyGlobalDictMagic   = uint32(0x44475251) // "QRGD", little-endian.
	queryReadyGlobalDictVersion = uint16(1)
	queryReadyGlobalDictHeader  = 16
)

var errQueryReadyGlobalDictSkipSparse = errors.New("typedcolumn: skip sparse global dictionary")

type queryReadyPersistedGlobalDictView struct {
	name        string
	emptyGlobal int
	numValues   int
	numParts    int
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
	// Persisted global values are not necessarily lexicographically sorted when
	// sharded; scan directly (only used by predicate columns or rare lookups).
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

func buildQueryReadyGlobalDictSection(partImages []ColumnPartImage) ([]byte, error) {
	numParts := len(partImages)
	if numParts == 0 {
		return nil, nil
	}
	// Discover all dictionary-encoded string columns across all parts.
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

	type encodedCol struct {
		name        string
		emptyGlobal int32
		values      []string
		byPart      [][]int32
	}
	encodedCols := make([]encodedCol, 0, len(colNames))
	for _, colName := range colNames {
		vals, byPart, emptyGlobal, err := buildGlobalDictColumnForPartImages(partImages, colName, hasNullable[colName])
		if errors.Is(err, errQueryReadyGlobalDictSkipSparse) {
			continue
		}
		if err != nil {
			return nil, err
		}
		encodedCols = append(encodedCols, encodedCol{
			name:        colName,
			emptyGlobal: int32(emptyGlobal),
			values:      vals,
			byPart:      byPart,
		})
	}
	if len(encodedCols) == 0 {
		return nil, nil
	}

	// Calculate total size: header + column directory + payloads.
	dirBytes := 0
	for _, c := range encodedCols {
		dirBytes += 4 + len(c.name) + 4 + 4 + 8 + 8 + 8 + 8 + 8 + 4
	}
	payloadOff := queryReadyGlobalDictHeader + dirBytes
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
		strBytes := 0
		for _, v := range c.values {
			strBytes += len(v)
		}
		remapsCount := 0
		for _, bp := range c.byPart {
			remapsCount += len(bp)
		}
		l := colLayout{
			stringsOff:  cursor,
			stringsLen:  strBytes,
			remapsCount: remapsCount,
		}
		cursor += strBytes
		cursor = (cursor + 3) &^ 3
		l.strEndsOff = cursor
		cursor += len(c.values) * 4
		l.partOffsOff = cursor
		cursor += (numParts + 1) * 4
		l.remapsOff = cursor
		cursor += remapsCount * 4
		layouts[ci] = l
	}

	out := make([]byte, cursor)
	binary.LittleEndian.PutUint32(out[0:4], queryReadyGlobalDictMagic)
	binary.LittleEndian.PutUint16(out[4:6], queryReadyGlobalDictVersion)
	binary.LittleEndian.PutUint16(out[6:8], 0)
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
		binary.LittleEndian.PutUint32(out[dirPos:dirPos+4], uint32(len(c.values)))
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

		// Write strings + cumulative end offsets.
		sPos := l.stringsOff
		ePos := l.strEndsOff
		cum := 0
		for _, v := range c.values {
			copy(out[sPos:sPos+len(v)], v)
			sPos += len(v)
			cum += len(v)
			binary.LittleEndian.PutUint32(out[ePos:ePos+4], uint32(cum))
			ePos += 4
		}
		// Write part offsets + remaps.
		pPos := l.partOffsOff
		rPos := l.remapsOff
		remapIdx := 0
		for _, bp := range c.byPart {
			binary.LittleEndian.PutUint32(out[pPos:pPos+4], uint32(remapIdx))
			pPos += 4
			for _, gCode := range bp {
				binary.LittleEndian.PutUint32(out[rPos:rPos+4], uint32(gCode))
				rPos += 4
			}
			remapIdx += len(bp)
		}
		binary.LittleEndian.PutUint32(out[pPos:pPos+4], uint32(remapIdx))
	}
	return out, nil
}

func buildGlobalDictColumnForPartImages(partImages []ColumnPartImage, column string, hasNullable bool) ([]string, [][]int32, int, error) {
	numParts := len(partImages)
	workers := min(runtime.GOMAXPROCS(0), numParts, 12)
	const numShards = 8
	const packedUnset = uint32(0xFFFFFFFF)
	const localMask = uint32((1 << 29) - 1)

	// Peek part 0 to decide whether this column is high-cardinality enough to
	// benefit from parallel 8-shard bounded-wave merging.
	firstEntries, firstScratch, _, err := partImages[0].DictionaryEntriesForColumnInto(column, nil)
	if err != nil {
		return nil, nil, -1, fmt.Errorf("typedcolumn: global dict part 0 decode %s: %w", column, err)
	}
	if numParts >= 16 && workers >= 2 && len(firstEntries) >= 128 {
		shardHash := func(s string) int {
			var h uint64 = 14695981039346656037
			n := len(s)
			if n <= 16 {
				for i := 0; i < n; i++ {
					h ^= uint64(s[i])
					h *= 1099511628211
				}
			} else {
				for i := n - 12; i < n; i++ {
					h ^= uint64(s[i])
					h *= 1099511628211
				}
				h ^= uint64(s[0]) ^ (uint64(n) << 8)
				h *= 1099511628211
			}
			return int((h ^ (h >> 33)) & (numShards - 1))
		}
		shardMaps := make([]map[string]int, numShards)
		shardVals := make([][]string, numShards)
		shardHint := min(max(1024, len(firstEntries)/numShards), 65536)
		for s := 0; s < numShards; s++ {
			shardMaps[s] = make(map[string]int, shardHint)
			shardVals[s] = make([]string, 0, shardHint)
			if s == shardHash("") && hasNullable {
				shardMaps[s][""] = 0
				shardVals[s] = append(shardVals[s], "")
			}
		}

		// Single-pass bounded-wave decode + shard insert + packed (shard<<29|localIdx) remap.
		packedByPart := make([][]uint32, numParts)
		const waveSize = 64
		waveEntries := make([][]dictCodeValue, waveSize)
		for waveStart := 0; waveStart < numParts; waveStart += waveSize {
			waveEnd := min(waveStart+waveSize, numParts)
			waveLen := waveEnd - waveStart
			var nextIdx atomic.Int64
			decErrs := make([]error, min(workers, waveLen))
			var dwg sync.WaitGroup
			dwg.Add(len(decErrs))
			for w := 0; w < len(decErrs); w++ {
				go func(worker int) {
					defer dwg.Done()
					var scratch []byte
					for {
						idx := int(nextIdx.Add(1) - 1)
						if idx >= waveLen {
							return
						}
						partIndex := waveStart + idx
						var entries []dictCodeValue
						if partIndex == 0 {
							entries = firstEntries
							firstEntries = nil
						} else {
							var derr error
							entries, scratch, _, derr = partImages[partIndex].DictionaryEntriesForColumnInto(column, scratch)
							if derr != nil {
								decErrs[worker] = fmt.Errorf("typedcolumn: global dict part %d decode %s: %w", partIndex, column, derr)
								return
							}
						}
						maxCode := int64(-1)
						for _, e := range entries {
							if e.code > maxCode {
								maxCode = e.code
							}
						}
						if maxCode >= 0 && maxCode+1 > int64(len(entries))*4+256 {
							decErrs[worker] = errQueryReadyGlobalDictSkipSparse
							return
						}
						packed := make([]uint32, int(maxCode)+1)
						for i := range packed {
							packed[i] = packedUnset
						}
						packedByPart[partIndex] = packed
						waveEntries[idx] = entries
					}
				}(w)
			}
			dwg.Wait()
			for _, derr := range decErrs {
				if derr != nil {
					return nil, nil, -1, derr
				}
			}
			// Phase A: 8 shard goroutines insert unique strings into shardMaps (zero false sharing).
			var swg sync.WaitGroup
			swg.Add(numShards)
			for s := 0; s < numShards; s++ {
				go func(shard int) {
					defer swg.Done()
					m := shardMaps[shard]
					vals := shardVals[shard]
					for idx := 0; idx < waveLen; idx++ {
						for _, e := range waveEntries[idx] {
							if shardHash(e.value) != shard {
								continue
							}
							if _, ok := m[e.value]; !ok {
								m[e.value] = len(vals)
								vals = append(vals, e.value)
							}
						}
					}
					shardVals[shard] = vals
				}(s)
			}
			swg.Wait()
			// Phase B: per-part workers fill packedByPart[waveStart+idx] with read-only shardMaps (zero false sharing, zero 2nd decode).
			var nextMapIdx atomic.Int64
			mapWorkers := min(workers, waveLen)
			mapErrs := make([]error, mapWorkers)
			var mwg sync.WaitGroup
			mwg.Add(mapWorkers)
			for w := 0; w < mapWorkers; w++ {
				go func(worker int) {
					defer mwg.Done()
					for {
						idx := int(nextMapIdx.Add(1) - 1)
						if idx >= waveLen {
							return
						}
						packed := packedByPart[waveStart+idx]
						for _, e := range waveEntries[idx] {
							if e.code < 0 || int(e.code) >= len(packed) {
								mapErrs[worker] = errors.New("typedcolumn: invalid global dictionary translation")
								return
							}
							sh := shardHash(e.value)
							localIdx := shardMaps[sh][e.value]
							packed[e.code] = (uint32(sh) << 29) | uint32(localIdx)
						}
					}
				}(w)
			}
			mwg.Wait()
			for _, merr := range mapErrs {
				if merr != nil {
					return nil, nil, -1, merr
				}
			}
			for idx := 0; idx < waveLen; idx++ {
				waveEntries[idx] = nil
			}
		}

		shardBases := make([]int32, numShards)
		totalUnique := 0
		for s := 0; s < numShards; s++ {
			shardBases[s] = int32(totalUnique)
			totalUnique += len(shardVals[s])
		}
		emptyGlobal := -1
		if emptyLocal, ok := shardMaps[shardHash("")][""]; ok {
			emptyGlobal = int(shardBases[shardHash("")]) + emptyLocal
		}
		// Release shard maps immediately before allocating final values/remaps.
		shardMaps = nil

		values := make([]string, totalUnique)
		for s := 0; s < numShards; s++ {
			copy(values[shardBases[s]:], shardVals[s])
			shardVals[s] = nil
		}
		byPart := make([][]int32, numParts)
		for partIndex, packed := range packedByPart {
			translation := make([]int32, len(packed))
			for i, p := range packed {
				if p == packedUnset {
					translation[i] = -1
				} else {
					translation[i] = shardBases[p>>29] + int32(p&localMask)
				}
			}
			byPart[partIndex] = translation
			packedByPart[partIndex] = nil
		}
		return values, byPart, emptyGlobal, nil
	}

	// Fast single-threaded path for low-cardinality columns (e.g. event/kind/operation).
	unique := make(map[string]int32, len(firstEntries)+16)
	values := make([]string, 0, len(firstEntries)+16)
	if hasNullable {
		unique[""] = 0
		values = append(values, "")
	}
	byPart := make([][]int32, numParts)
	scratch := firstScratch
	for partIndex := 0; partIndex < numParts; partIndex++ {
		var entries []dictCodeValue
		if partIndex == 0 {
			entries = firstEntries
			firstEntries = nil
		} else {
			var derr error
			entries, scratch, _, derr = partImages[partIndex].DictionaryEntriesForColumnInto(column, scratch)
			if derr != nil {
				return nil, nil, -1, fmt.Errorf("typedcolumn: global dict part %d decode %s: %w", partIndex, column, derr)
			}
		}
		maxCode := int64(-1)
		for _, e := range entries {
			if e.code > maxCode {
				maxCode = e.code
			}
		}
		if maxCode >= 0 && maxCode+1 > int64(len(entries))*4+256 {
			return nil, nil, -1, errQueryReadyGlobalDictSkipSparse
		}
		translation := make([]int32, int(maxCode)+1)
		for i := range translation {
			translation[i] = -1
		}
		for _, e := range entries {
			if e.code < 0 || int(e.code) >= len(translation) {
				return nil, nil, -1, errors.New("typedcolumn: invalid global dictionary translation")
			}
			gCode, ok := unique[e.value]
			if !ok {
				gCode = int32(len(values))
				unique[e.value] = gCode
				values = append(values, e.value)
			}
			translation[e.code] = gCode
		}
		byPart[partIndex] = translation
	}
	emptyGlobal := -1
	if emptyCode, ok := unique[""]; ok {
		emptyGlobal = int(emptyCode)
	}
	return values, byPart, emptyGlobal, nil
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
	if binary.LittleEndian.Uint16(data[6:8]) != 0 {
		return nil, errors.New("typedcolumn: global dict reserved header bytes are nonzero")
	}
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
		out[name] = queryReadyPersistedGlobalDictView{
			name:        name,
			emptyGlobal: emptyGlobal,
			numValues:   int(numValuesU64),
			numParts:    numParts,
			strings:     data[stringsOff : stringsOff+stringsLen],
			strEndOffs:  data[strEndsOff : strEndsOff+strEndsLen],
			partOffs:    data[partOffsOff : partOffsOff+partOffsLen],
			remaps:      data[remapsOff : remapsOff+remapsLen],
		}
	}
	return out, nil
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
	remapSlab := make([]int, remapsCount)
	for i := 0; i < remapsCount; i++ {
		remapSlab[i] = int(int32(binary.LittleEndian.Uint32(view.remaps[i*4 : i*4+4])))
	}
	byPart := make([][]int, totalParts)
	for p := 0; p < view.numParts; p++ {
		start := int(binary.LittleEndian.Uint32(view.partOffs[p*4 : p*4+4]))
		end := int(binary.LittleEndian.Uint32(view.partOffs[(p+1)*4 : (p+1)*4+4]))
		if start < 0 || end < start || end > remapsCount {
			return queryReadyExecutionDomain{}, fmt.Errorf("typedcolumn: global dict %s invalid part[%d] remap range [%d:%d)", view.name, p, start, end)
		}
		byPart[p] = remapSlab[start:end]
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
