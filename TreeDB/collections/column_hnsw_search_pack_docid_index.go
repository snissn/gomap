package collections

import (
	"bytes"
	"encoding/binary"
	"unsafe"
)

// columnHNSWSearchPackDocIDIndex is an immutable, pointer-free open-addressed
// hash index mapping document IDs to base-pack ordinals. It is lazily built
// once per columnHNSWSearchPackPreparedView on the first filtered search and
// shared lock-free across all concurrent readers for the lifetime of the view.
type columnHNSWSearchPackDocIDIndex struct {
	// table has power-of-2 length. Each non-empty slot encodes:
	//   (uint64(tag32) << 32) | uint64(ord+1)
	// where tag32 = uint32(hash >> 32) and ord is the 0-based pack ordinal.
	// Zero indicates an empty slot. Contains zero Go pointers (noscan for GC).
	table []uint64
	mask  uint64

	// Direct single-chunk slices borrowed from columnHNSWSearchPackPreparedView
	// to avoid chunk-search overhead in the hot probe loop.
	offsets     []uint64
	idBytes     []byte
	singleChunk bool

	// hasDuplicates is set only if the pack contained duplicate document IDs.
	// When false (the normal case), lookup terminates immediately on the first match.
	hasDuplicates bool
}

func hashDocIDBytes(b []byte) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	h := uint64(offset64) ^ uint64(len(b))
	i := 0
	for ; i+8 <= len(b); i += 8 {
		h ^= binary.LittleEndian.Uint64(b[i:])
		h *= prime64
	}
	for ; i < len(b); i++ {
		h ^= uint64(b[i])
		h *= prime64
	}
	// Murmur3 fmix64 finalizer for full avalanche across both low index bits
	// and high 32-bit tag bits.
	h ^= h >> 33
	h *= 0xff51afd7ed558ccd
	h ^= h >> 33
	h *= 0xc4ceb9fe1a85ec53
	h ^= h >> 33
	return h
}

func hashDocIDString(s string) uint64 {
	if len(s) == 0 {
		return hashDocIDBytes(nil)
	}
	return hashDocIDBytes(unsafe.Slice(unsafe.StringData(s), len(s)))
}

func (idx *columnHNSWSearchPackDocIDIndex) docIDAt(v *columnHNSWSearchPackPreparedView, ord int) ([]byte, bool) {
	if idx.singleChunk {
		if ord < 0 || ord+1 >= len(idx.offsets) {
			return nil, false
		}
		start := idx.offsets[ord]
		end := idx.offsets[ord+1]
		if end < start || end > uint64(len(idx.idBytes)) {
			return nil, false
		}
		return idx.idBytes[start:end], true
	}
	return v.documentIDForOrdinal(ord)
}

func (v *columnHNSWSearchPackPreparedView) getDocIDIndex() *columnHNSWSearchPackDocIDIndex {
	if v == nil || v.Header.Rows <= 0 {
		return nil
	}
	v.docIDIndexOnce.Do(func() {
		v.docIDIndex = v.buildDocIDIndex()
	})
	return v.docIDIndex
}

func (v *columnHNSWSearchPackPreparedView) buildDocIDIndex() *columnHNSWSearchPackDocIDIndex {
	rowCount := v.Header.Rows
	if rowCount <= 0 {
		return nil
	}
	idx := &columnHNSWSearchPackDocIDIndex{}
	if len(v.documentIDOffsetChunks.values) == 1 && len(v.documentIDByteChunks.values) == 1 && len(v.documentIDOffsetChunks.values[0]) == rowCount+1 {
		idx.offsets = v.documentIDOffsetChunks.values[0]
		idx.idBytes = v.documentIDByteChunks.values[0]
		idx.singleChunk = true
	} else if len(v.DocumentIDOffsets) == rowCount+1 && len(v.DocumentIDBytes) > 0 {
		idx.offsets = v.DocumentIDOffsets
		idx.idBytes = v.DocumentIDBytes
		idx.singleChunk = true
	}

	// Target load factor <= 60% for fast open-addressed probing (~1.3 probes/hit).
	minCap := uint64(rowCount) + uint64(rowCount)/2 + uint64(rowCount)/6 + 1
	tableCap := uint64(16)
	for tableCap < minCap {
		tableCap <<= 1
	}
	table := make([]uint64, tableCap)
	mask := tableCap - 1

	for ord := 0; ord < rowCount; ord++ {
		id, ok := idx.docIDAt(v, ord)
		if !ok {
			continue
		}
		h := hashDocIDBytes(id)
		tag := h >> 32
		slotVal := (tag << 32) | uint64(ord+1)
		pos := h & mask
		for {
			existing := table[pos]
			if existing == 0 {
				table[pos] = slotVal
				break
			}
			if !idx.hasDuplicates && (existing>>32) == tag {
				existingOrd := int(uint32(existing) - 1)
				if existingID, eok := idx.docIDAt(v, existingOrd); eok && bytes.Equal(existingID, id) {
					idx.hasDuplicates = true
				}
			}
			pos = (pos + 1) & mask
		}
	}
	idx.table = table
	idx.mask = mask
	return idx
}

// resolveDocIDsInto resolves allowIDs to ascending eligible base-pack ordinals
// and sets their corresponding bits in bitmapBuf, skipping tombstoned ordinals
// and excludedDocIDs. Duplicate or unsorted entries in allowIDs are handled in
// O(1) via bitmapBuf deduplication.
//
// Callers passing a non-nil bitmapBuf must ensure it is zeroed and has length
// >= (v.Header.Rows+63)>>6.
func (v *columnHNSWSearchPackPreparedView) resolveDocIDsInto(
	allowIDs [][]byte,
	tombstones []uint64,
	excludedDocIDs map[string]struct{},
	ordinalsBuf []uint32,
	bitmapBuf []uint64,
) ([]uint32, []uint64) {
	if v == nil || v.Header.Rows <= 0 || len(allowIDs) == 0 {
		return ordinalsBuf[:0], nil
	}
	rowCount := v.Header.Rows
	words := (rowCount + 63) >> 6
	if len(bitmapBuf) < words {
		bitmapBuf = make([]uint64, words)
	} else {
		bitmapBuf = bitmapBuf[:words]
	}
	wantCap := min(len(allowIDs), rowCount)
	if cap(ordinalsBuf) < wantCap {
		ordinalsBuf = make([]uint32, 0, wantCap)
	} else {
		ordinalsBuf = ordinalsBuf[:0]
	}

	idx := v.getDocIDIndex()
	if idx == nil || len(idx.table) == 0 {
		return ordinalsBuf, bitmapBuf
	}

	table := idx.table
	mask := idx.mask
	hasTombstones := len(tombstones) > 0
	hasExcluded := len(excludedDocIDs) > 0
	hasDuplicates := idx.hasDuplicates
	singleChunk := idx.singleChunk
	offsets := idx.offsets
	idBytes := idx.idBytes

	for _, id := range allowIDs {
		if hasExcluded {
			if _, excluded := excludedDocIDs[string(id)]; excluded {
				continue
			}
		}
		h := hashDocIDBytes(id)
		tag := h >> 32
		pos := h & mask
		for {
			entry := table[pos]
			if entry == 0 {
				break
			}
			if (entry >> 32) == tag {
				ord := uint32(entry) - 1
				var docID []byte
				var ok bool
				if singleChunk {
					start := offsets[ord]
					end := offsets[ord+1]
					if end >= start && end <= uint64(len(idBytes)) {
						docID = idBytes[start:end]
						ok = true
					}
				} else {
					docID, ok = v.documentIDForOrdinal(int(ord))
				}
				if ok && bytes.Equal(docID, id) {
					if !hasTombstones || !onlineBitsetContains(tombstones, int(ord)) {
						wordIdx := ord >> 6
						bit := uint64(1) << (ord & 63)
						if bitmapBuf[wordIdx]&bit == 0 {
							bitmapBuf[wordIdx] |= bit
							ordinalsBuf = append(ordinalsBuf, ord)
						}
					}
					if !hasDuplicates {
						break
					}
				}
			}
			pos = (pos + 1) & mask
		}
	}

	return ordinalsBuf, bitmapBuf
}

// resolveHybridScalarIDs resolves a hybridScalarIDs set to ascending eligible
// base-pack ordinals and bitmap in O(|allowSet|) time using the cached docID
// hash index.
func (v *columnHNSWSearchPackPreparedView) resolveHybridScalarIDs(allowSet hybridScalarIDs, tombstones []uint64) ([]uint32, []uint64) {
	if v == nil || !allowSet.present() || allowSet.len() == 0 || v.Header.Rows <= 0 {
		return nil, nil
	}
	rowCount := v.Header.Rows
	ordinals := make([]uint32, 0, min(rowCount, allowSet.len()))
	bits := make([]uint64, (rowCount+63)>>6)

	idx := v.getDocIDIndex()
	if idx == nil || len(idx.table) == 0 {
		return ordinals, bits
	}

	table := idx.table
	mask := idx.mask
	hasTombstones := len(tombstones) > 0
	hasDuplicates := idx.hasDuplicates
	singleChunk := idx.singleChunk
	offsets := idx.offsets
	idBytes := idx.idBytes

	allowSet.all(func(key string) bool {
		h := hashDocIDString(key)
		tag := h >> 32
		pos := h & mask
		for {
			entry := table[pos]
			if entry == 0 {
				break
			}
			if (entry >> 32) == tag {
				ord := uint32(entry) - 1
				var docID []byte
				var ok bool
				if singleChunk {
					start := offsets[ord]
					end := offsets[ord+1]
					if end >= start && end <= uint64(len(idBytes)) {
						docID = idBytes[start:end]
						ok = true
					}
				} else {
					docID, ok = v.documentIDForOrdinal(int(ord))
				}
				if ok && len(docID) == len(key) && string(docID) == key {
					if !hasTombstones || !onlineBitsetContains(tombstones, int(ord)) {
						wordIdx := ord >> 6
						bit := uint64(1) << (ord & 63)
						if bits[wordIdx]&bit == 0 {
							bits[wordIdx] |= bit
							ordinals = append(ordinals, ord)
						}
					}
					if !hasDuplicates {
						break
					}
				}
			}
			pos = (pos + 1) & mask
		}
		return true
	})

	return ordinals, bits
}
