package collections

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"unsafe"
)

// hashDocIDBytes computes a 64-bit hash with full avalanche across both low
// table-index bits and high 32-bit tag bits for the persisted mmap'd
// document_id_hash section in hnsw_search_pack_v1/v4.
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

// columnHNSWSearchPackDocIDHashTableCap returns the power-of-2 slot count for
// the persisted document_id_hash section (0 for empty packs). Targets load
// factor <= 60% for fast open-addressed probing (~1.3 probes/hit).
func columnHNSWSearchPackDocIDHashTableCap(rows int) uint64 {
	if rows <= 0 {
		return 0
	}
	minCap := uint64(rows) + uint64(rows)/2 + uint64(rows)/6 + 1
	tableCap := uint64(16)
	for tableCap < minCap {
		tableCap <<= 1
	}
	return tableCap
}

// buildColumnHNSWSearchPackDocIDHashTable constructs the open-addressed
// document_id_hash table during pack build/encoding so it can be persisted
// directly in the .tca search pack and mmap'd with zero Go-heap overhead at
// query time.
//
// Each non-empty slot encodes:
//
//	(uint64(tag32) << 32) | uint64(ord+1)
//
// where tag32 = uint32(hash >> 32) and ord is the 0-based pack ordinal.
// Zero indicates an empty slot.
func buildColumnHNSWSearchPackDocIDHashTable(rows int, offsets []uint64, idBytes []byte) []uint64 {
	if rows <= 0 {
		return nil
	}
	tableCap := columnHNSWSearchPackDocIDHashTableCap(rows)
	table := make([]uint64, tableCap)
	mask := tableCap - 1
	for ord := 0; ord < rows; ord++ {
		if ord+1 >= len(offsets) {
			continue
		}
		start := offsets[ord]
		end := offsets[ord+1]
		if end < start || end > uint64(len(idBytes)) {
			continue
		}
		id := idBytes[start:end]
		h := hashDocIDBytes(id)
		tag := h >> 32
		slotVal := (tag << 32) | uint64(ord+1)
		pos := h & mask
		for table[pos] != 0 {
			pos = (pos + 1) & mask
		}
		table[pos] = slotVal
	}
	return table
}

func validateColumnHNSWSearchPackDocIDHash(rows uint64, table []uint64) error {
	return validateColumnHNSWSearchPackDocIDHashWithContext(context.Background(), rows, table)
}

func validateColumnHNSWSearchPackDocIDHashWithContext(ctx context.Context, rows uint64, table []uint64) error {
	if ctx == nil {
		ctx = context.Background()
	}
	wantCap := columnHNSWSearchPackDocIDHashTableCap(int(rows))
	if uint64(len(table)) != wantCap {
		return fmt.Errorf("collections: hnsw_search_pack_v1 document_id_hash len=%d want %d", len(table), wantCap)
	}
	if rows == 0 {
		return nil
	}
	hasEmpty := false
	for i, entry := range table {
		if i&1023 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		if entry == 0 {
			hasEmpty = true
			continue
		}
		rawOrd := uint32(entry)
		if rawOrd == 0 || uint64(rawOrd-1) >= rows {
			return fmt.Errorf("collections: hnsw_search_pack_v1 document_id_hash[%d] ordinal=%d outside rows=%d", i, uint64(rawOrd)-1, rows)
		}
	}
	if !hasEmpty {
		return errors.New("collections: hnsw_search_pack_v1 document_id_hash has no empty slot")
	}
	return ctx.Err()
}

func (v *columnHNSWSearchPackPreparedView) docIDSingleChunk() (bool, []uint64, []byte) {
	rowCount := v.Header.Rows
	if len(v.documentIDOffsetChunks.values) == 1 && len(v.documentIDByteChunks.values) == 1 && len(v.documentIDOffsetChunks.values[0]) == rowCount+1 {
		return true, v.documentIDOffsetChunks.values[0], v.documentIDByteChunks.values[0]
	}
	if len(v.DocumentIDOffsets) == rowCount+1 && len(v.DocumentIDBytes) > 0 {
		return true, v.DocumentIDOffsets, v.DocumentIDBytes
	}
	return false, nil, nil
}

// resolveDocIDsInto resolves allowIDs to eligible base-pack ordinals and sets
// their corresponding bits in bitmapBuf, skipping tombstoned ordinals and
// excludedDocIDs. Duplicate or unsorted entries in allowIDs are handled in
// O(1) via bitmapBuf deduplication.
//
// When the pack carries the persisted mmap'd document_id_hash section (all
// v1/v4 packs), lookup runs in O(|allowIDs|) with zero Go-heap sidecar
// allocation. Older or synthetic packs without the hash section fall back
// gracefully to scanning document IDs.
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

	hasTombstones := len(tombstones) > 0
	hasExcluded := len(excludedDocIDs) > 0
	singleChunk, offsets, idBytes := v.docIDSingleChunk()

	// Fast path: probe the persisted mmap'd document_id_hash slice directly
	// (0 bytes of Go heap allocated).
	if len(v.DocumentIDHash) > 0 && (len(v.DocumentIDHash)&(len(v.DocumentIDHash)-1)) == 0 {
		table := v.DocumentIDHash
		mask := uint64(len(table) - 1)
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
					if singleChunk && int(ord) < rowCount {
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
					}
				}
				pos = (pos + 1) & mask
			}
		}
		return ordinalsBuf, bitmapBuf
	}

	// Chunked mmap path: probe documentIDHashChunks directly.
	if v.documentIDHashChunks.length > 0 && (v.documentIDHashChunks.length&(v.documentIDHashChunks.length-1)) == 0 {
		mask := v.documentIDHashChunks.length - 1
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
				entry, ok := v.documentIDHashChunks.at(pos)
				if !ok || entry == 0 {
					break
				}
				if (entry >> 32) == tag {
					ord := uint32(entry) - 1
					docID, dok := v.documentIDForOrdinal(int(ord))
					if dok && bytes.Equal(docID, id) {
						if !hasTombstones || !onlineBitsetContains(tombstones, int(ord)) {
							wordIdx := ord >> 6
							bit := uint64(1) << (ord & 63)
							if bitmapBuf[wordIdx]&bit == 0 {
								bitmapBuf[wordIdx] |= bit
								ordinalsBuf = append(ordinalsBuf, ord)
							}
						}
					}
				}
				pos = (pos + 1) & mask
			}
		}
		return ordinalsBuf, bitmapBuf
	}

	// Graceful fallback for synthetic or legacy packs without document_id_hash:
	// scan pack document IDs against a per-query allow-set (no persistent heap).
	allowed := make(map[string]struct{}, len(allowIDs))
	for _, id := range allowIDs {
		if hasExcluded {
			if _, excluded := excludedDocIDs[string(id)]; excluded {
				continue
			}
		}
		allowed[string(id)] = struct{}{}
	}
	if len(allowed) == 0 {
		return ordinalsBuf, bitmapBuf
	}
	for ord := 0; ord < rowCount; ord++ {
		if hasTombstones && onlineBitsetContains(tombstones, ord) {
			continue
		}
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
			docID, ok = v.documentIDForOrdinal(ord)
		}
		if !ok {
			continue
		}
		if _, match := allowed[string(docID)]; !match {
			continue
		}
		uord := uint32(ord)
		wordIdx := uord >> 6
		bit := uint64(1) << (uord & 63)
		if bitmapBuf[wordIdx]&bit == 0 {
			bitmapBuf[wordIdx] |= bit
			ordinalsBuf = append(ordinalsBuf, uord)
		}
	}
	return ordinalsBuf, bitmapBuf
}

// resolveHybridScalarIDs resolves a hybridScalarIDs set to eligible base-pack
// ordinals and bitmap in O(|allowSet|) time using the persisted mmap'd
// document_id_hash section (zero Go-heap sidecar allocation).
func (v *columnHNSWSearchPackPreparedView) resolveHybridScalarIDs(allowSet hybridScalarIDs, tombstones []uint64) ([]uint32, []uint64) {
	if v == nil || !allowSet.present() || allowSet.len() == 0 || v.Header.Rows <= 0 {
		return nil, nil
	}
	rowCount := v.Header.Rows
	ordinals := make([]uint32, 0, min(rowCount, allowSet.len()))
	bits := make([]uint64, (rowCount+63)>>6)
	hasTombstones := len(tombstones) > 0
	singleChunk, offsets, idBytes := v.docIDSingleChunk()

	if len(v.DocumentIDHash) > 0 && (len(v.DocumentIDHash)&(len(v.DocumentIDHash)-1)) == 0 {
		table := v.DocumentIDHash
		mask := uint64(len(table) - 1)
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
					if singleChunk && int(ord) < rowCount {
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
					}
				}
				pos = (pos + 1) & mask
			}
			return true
		})
		return ordinals, bits
	}

	if v.documentIDHashChunks.length > 0 && (v.documentIDHashChunks.length&(v.documentIDHashChunks.length-1)) == 0 {
		mask := v.documentIDHashChunks.length - 1
		allowSet.all(func(key string) bool {
			h := hashDocIDString(key)
			tag := h >> 32
			pos := h & mask
			for {
				entry, ok := v.documentIDHashChunks.at(pos)
				if !ok || entry == 0 {
					break
				}
				if (entry >> 32) == tag {
					ord := uint32(entry) - 1
					docID, dok := v.documentIDForOrdinal(int(ord))
					if dok && len(docID) == len(key) && string(docID) == key {
						if !hasTombstones || !onlineBitsetContains(tombstones, int(ord)) {
							wordIdx := ord >> 6
							bit := uint64(1) << (ord & 63)
							if bits[wordIdx]&bit == 0 {
								bits[wordIdx] |= bit
								ordinals = append(ordinals, ord)
							}
						}
					}
				}
				pos = (pos + 1) & mask
			}
			return true
		})
		return ordinals, bits
	}

	// Graceful fallback for synthetic or legacy packs without document_id_hash.
	for ord := 0; ord < rowCount; ord++ {
		if hasTombstones && onlineBitsetContains(tombstones, ord) {
			continue
		}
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
			docID, ok = v.documentIDForOrdinal(ord)
		}
		if !ok || !allowSet.contains(string(docID)) {
			continue
		}
		uord := uint32(ord)
		wordIdx := uord >> 6
		bit := uint64(1) << (uord & 63)
		if bits[wordIdx]&bit == 0 {
			bits[wordIdx] |= bit
			ordinals = append(ordinals, uord)
		}
	}
	return ordinals, bits
}
