package collections

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/tree"
)

const (
	columnPrimaryRowLocatorRangePrefix   = "\xff\xff\x00CRLR/"
	columnPrimaryRowLocatorRangeVersion  = byte(1)
	columnPrimaryRowLocatorRangeMinRows  = 16
	columnPrimaryRowLocatorRangeCodecU64 = byte(1)
	columnPrimaryRowLocatorRangeCodecDec = byte(2)
	columnPrimaryRowLocatorRangeHeaderSz = 12
	columnPrimaryRowLocatorRangeTailSz   = 36
)

var (
	columnPrimaryRowLocatorRangePrefixBytes = []byte(columnPrimaryRowLocatorRangePrefix)
	columnPrimaryRowLocatorRangeEndBytes    = []byte("\xff\xff\x00CRLR0")
	columnPrimaryRowLocatorRangeMagic       = [4]byte{'C', 'R', 'L', 'R'}
	columnPrimaryRowLocatorTombstoneMagic   = [4]byte{'C', 'R', 'L', 'D'}
)

type columnPrimaryRowLocatorRange struct {
	CodecKind         byte
	Width             uint8
	Prefix            []byte
	BaseNum           uint64
	RowCount          uint32
	Generation        uint64
	PartID            uint64
	AppliedCommandLSN uint64
}

func isColumnPrimaryRowLocatorRangeKey(key []byte) bool {
	return bytes.HasPrefix(key, columnPrimaryRowLocatorRangePrefixBytes)
}

func isColumnPrimaryRowLocatorRangeValue(value []byte) bool {
	return len(value) >= 4 &&
		value[0] == columnPrimaryRowLocatorRangeMagic[0] &&
		value[1] == columnPrimaryRowLocatorRangeMagic[1] &&
		value[2] == columnPrimaryRowLocatorRangeMagic[2] &&
		value[3] == columnPrimaryRowLocatorRangeMagic[3]
}

func isColumnPrimaryRowLocatorTombstoneValue(value []byte) bool {
	return len(value) == 4 &&
		value[0] == columnPrimaryRowLocatorTombstoneMagic[0] &&
		value[1] == columnPrimaryRowLocatorTombstoneMagic[1] &&
		value[2] == columnPrimaryRowLocatorTombstoneMagic[2] &&
		value[3] == columnPrimaryRowLocatorTombstoneMagic[3]
}

func encodeColumnPrimaryRowLocatorRangeKey(lastKey []byte) []byte {
	out := make([]byte, len(columnPrimaryRowLocatorRangePrefixBytes)+len(lastKey))
	copy(out, columnPrimaryRowLocatorRangePrefixBytes)
	copy(out[len(columnPrimaryRowLocatorRangePrefixBytes):], lastKey)
	return out
}

func appendColumnPrimaryRowLocatorRangeKey(dst, key []byte) []byte {
	dst = append(dst[:0], columnPrimaryRowLocatorRangePrefixBytes...)
	return append(dst, key...)
}

func encodeColumnPrimaryRowLocatorRangeValue(r columnPrimaryRowLocatorRange) []byte {
	out := make([]byte, columnPrimaryRowLocatorRangeHeaderSz+len(r.Prefix)+columnPrimaryRowLocatorRangeTailSz)
	copy(out[0:4], columnPrimaryRowLocatorRangeMagic[:])
	out[4] = columnPrimaryRowLocatorRangeVersion
	out[5] = r.CodecKind
	out[6] = r.Width
	out[7] = 0
	binary.BigEndian.PutUint32(out[8:12], uint32(len(r.Prefix)))
	off := columnPrimaryRowLocatorRangeHeaderSz
	copy(out[off:], r.Prefix)
	off += len(r.Prefix)
	binary.BigEndian.PutUint64(out[off:off+8], r.BaseNum)
	binary.BigEndian.PutUint32(out[off+8:off+12], r.RowCount)
	binary.BigEndian.PutUint64(out[off+12:off+20], r.Generation)
	binary.BigEndian.PutUint64(out[off+20:off+28], r.PartID)
	binary.BigEndian.PutUint64(out[off+28:off+36], r.AppliedCommandLSN)
	return out
}

func decodeColumnPrimaryRowLocatorRangeValue(value []byte) (columnPrimaryRowLocatorRange, error) {
	if len(value) < columnPrimaryRowLocatorRangeHeaderSz+columnPrimaryRowLocatorRangeTailSz ||
		value[0] != columnPrimaryRowLocatorRangeMagic[0] ||
		value[1] != columnPrimaryRowLocatorRangeMagic[1] ||
		value[2] != columnPrimaryRowLocatorRangeMagic[2] ||
		value[3] != columnPrimaryRowLocatorRangeMagic[3] {
		return columnPrimaryRowLocatorRange{}, fmt.Errorf("collections: invalid range row locator header")
	}
	if value[4] != columnPrimaryRowLocatorRangeVersion {
		return columnPrimaryRowLocatorRange{}, fmt.Errorf("collections: unsupported range row locator version %d", value[4])
	}
	codecKind := value[5]
	width := value[6]
	switch codecKind {
	case columnPrimaryRowLocatorRangeCodecU64:
		if width != 8 {
			return columnPrimaryRowLocatorRange{}, fmt.Errorf("collections: invalid uint64BE range row locator width %d", width)
		}
	case columnPrimaryRowLocatorRangeCodecDec:
		if width == 0 || width > 20 {
			return columnPrimaryRowLocatorRange{}, fmt.Errorf("collections: invalid decimal range row locator width %d", width)
		}
	default:
		return columnPrimaryRowLocatorRange{}, fmt.Errorf("collections: unsupported range row locator codec %d", codecKind)
	}
	prefixLen := int(binary.BigEndian.Uint32(value[8:12]))
	expectedLen := columnPrimaryRowLocatorRangeHeaderSz + prefixLen + columnPrimaryRowLocatorRangeTailSz
	if prefixLen < 0 || len(value) != expectedLen {
		return columnPrimaryRowLocatorRange{}, fmt.Errorf("collections: invalid range row locator length %d (expected %d)", len(value), expectedLen)
	}
	off := columnPrimaryRowLocatorRangeHeaderSz
	var prefix []byte
	if prefixLen > 0 {
		prefix = value[off : off+prefixLen]
	}
	off += prefixLen
	baseNum := binary.BigEndian.Uint64(value[off : off+8])
	rowCount := binary.BigEndian.Uint32(value[off+8 : off+12])
	generation := binary.BigEndian.Uint64(value[off+12 : off+20])
	partID := binary.BigEndian.Uint64(value[off+20 : off+28])
	appliedLSN := binary.BigEndian.Uint64(value[off+28 : off+36])
	if rowCount == 0 {
		return columnPrimaryRowLocatorRange{}, fmt.Errorf("collections: range row locator has zero rows")
	}
	if generation == 0 {
		return columnPrimaryRowLocatorRange{}, fmt.Errorf("collections: range row locator has zero generation")
	}
	if uint64(rowCount-1) > math.MaxUint64-baseNum {
		return columnPrimaryRowLocatorRange{}, fmt.Errorf("collections: range row locator overflows uint64")
	}
	return columnPrimaryRowLocatorRange{
		CodecKind:         codecKind,
		Width:             width,
		Prefix:            prefix,
		BaseNum:           baseNum,
		RowCount:          rowCount,
		Generation:        generation,
		PartID:            partID,
		AppliedCommandLSN: appliedLSN,
	}, nil
}

func parseFixedWidthDecimalUint64(b []byte) (uint64, bool) {
	if len(b) == 0 || len(b) > 20 {
		return 0, false
	}
	var n uint64
	for _, c := range b {
		if c < '0' || c > '9' {
			return 0, false
		}
		d := uint64(c - '0')
		if n > (math.MaxUint64-d)/10 {
			return 0, false
		}
		n = n*10 + d
	}
	return n, true
}

func formatFixedWidthDecimalUint64(dst []byte, n uint64, width int) bool {
	for i := width - 1; i >= 0; i-- {
		dst[i] = byte('0' + n%10)
		n /= 10
	}
	return n == 0
}

func (r columnPrimaryRowLocatorRange) formatKey(offset uint32, dst []byte) []byte {
	totalLen := len(r.Prefix) + int(r.Width)
	if cap(dst) < totalLen {
		dst = make([]byte, totalLen)
	} else {
		dst = dst[:totalLen]
	}
	copy(dst, r.Prefix)
	num := r.BaseNum + uint64(offset)
	switch r.CodecKind {
	case columnPrimaryRowLocatorRangeCodecU64:
		binary.BigEndian.PutUint64(dst[len(r.Prefix):], num)
	case columnPrimaryRowLocatorRangeCodecDec:
		formatFixedWidthDecimalUint64(dst[len(r.Prefix):], num, int(r.Width))
	}
	return dst
}

func (r columnPrimaryRowLocatorRange) firstKey() []byte {
	return r.formatKey(0, nil)
}

func (r columnPrimaryRowLocatorRange) lookup(id []byte) (DocumentRowRef, bool) {
	prefixLen := len(r.Prefix)
	if len(id) != prefixLen+int(r.Width) {
		return DocumentRowRef{}, false
	}
	if prefixLen > 0 && !bytes.Equal(id[:prefixLen], r.Prefix) {
		return DocumentRowRef{}, false
	}
	var num uint64
	switch r.CodecKind {
	case columnPrimaryRowLocatorRangeCodecU64:
		num = binary.BigEndian.Uint64(id[prefixLen:])
	case columnPrimaryRowLocatorRangeCodecDec:
		var ok bool
		num, ok = parseFixedWidthDecimalUint64(id[prefixLen:])
		if !ok {
			return DocumentRowRef{}, false
		}
	default:
		return DocumentRowRef{}, false
	}
	if num < r.BaseNum {
		return DocumentRowRef{}, false
	}
	delta := num - r.BaseNum
	if delta >= uint64(r.RowCount) {
		return DocumentRowRef{}, false
	}
	return DocumentRowRef{
		DocumentID:        id,
		Generation:        r.Generation,
		PartID:            r.PartID,
		RowIndex:          int(delta),
		AppliedCommandLSN: r.AppliedCommandLSN,
	}, true
}

func columnMetaAllowsRangeLocators(meta CollectionMeta) bool {
	if meta.Options.ColumnStore == nil {
		return false
	}
	if meta.Options.ColumnStore.ActiveManifest != nil && meta.Options.ColumnStore.ActiveManifest.Format == columnSourceDirectoryFormatV2 {
		return false
	}
	if len(meta.VectorIndexes) != 0 {
		return false
	}
	return true
}

func detectColumnPrimaryRowLocatorRangeForDocs(op ColumnPublishOperation, documents []columnWriteDocument) (columnPrimaryRowLocatorRange, []byte, []byte, bool) {
	return detectColumnPrimaryRowLocatorRange(ColumnPublishPlan{
		Operation:             op,
		Rows:                  len(documents),
		UpdatedActiveManifest: ColumnManifestIdentity{Generation: 1},
	}, documents)
}

func detectColumnPrimaryRowLocatorRange(plan ColumnPublishPlan, documents []columnWriteDocument) (columnPrimaryRowLocatorRange, []byte, []byte, bool) {
	if plan.Operation != ColumnPublishOperationInsert ||
		len(documents) < columnPrimaryRowLocatorRangeMinRows ||
		len(documents) > math.MaxUint32 ||
		plan.UpdatedActiveManifest.Generation == 0 {
		return columnPrimaryRowLocatorRange{}, nil, nil, false
	}
	first := documents[0].ID
	if len(first) == 0 || documents[0].preserved != nil || isColumnPrimaryRowLocatorRangeKey(first) {
		return columnPrimaryRowLocatorRange{}, nil, nil, false
	}
	last := documents[len(documents)-1].ID
	if len(last) != len(first) || isColumnPrimaryRowLocatorRangeKey(last) {
		return columnPrimaryRowLocatorRange{}, nil, nil, false
	}
	count := uint64(len(documents))

	// Try Codec 1: optional prefix + 8-byte big-endian uint64.
	if len(first) >= 8 {
		prefixLen := len(first) - 8
		prefix := first[:prefixLen]
		baseNum := binary.BigEndian.Uint64(first[prefixLen:])
		if count-1 <= math.MaxUint64-baseNum {
			ok := true
			for i := 1; i < len(documents); i++ {
				doc := documents[i]
				if doc.preserved != nil || len(doc.ID) != len(first) {
					ok = false
					break
				}
				if prefixLen > 0 && !bytes.Equal(doc.ID[:prefixLen], prefix) {
					ok = false
					break
				}
				if binary.BigEndian.Uint64(doc.ID[prefixLen:]) != baseNum+uint64(i) {
					ok = false
					break
				}
			}
			if ok {
				return columnPrimaryRowLocatorRange{
					CodecKind:         columnPrimaryRowLocatorRangeCodecU64,
					Width:             8,
					Prefix:            bytes.Clone(prefix),
					BaseNum:           baseNum,
					RowCount:          uint32(len(documents)),
					Generation:        plan.UpdatedActiveManifest.Generation,
					PartID:            columnPhysicalRowAssetPartID,
					AppliedCommandLSN: plan.AppliedCommandLSN,
				}, first, last, true
			}
		}
	}

	// Try Codec 2: optional prefix + fixed-width zero-padded decimal digits.
	digitEnd := len(first)
	digitStart := digitEnd
	for digitStart > 0 && digitEnd-digitStart < 20 && first[digitStart-1] >= '0' && first[digitStart-1] <= '9' {
		digitStart--
	}
	width := digitEnd - digitStart
	if width >= 1 {
		prefixLen := digitStart
		prefix := first[:prefixLen]
		if baseNum, ok := parseFixedWidthDecimalUint64(first[prefixLen:]); ok && count-1 <= math.MaxUint64-baseNum {
			var scratch [20]byte
			if formatFixedWidthDecimalUint64(scratch[:width], baseNum+count-1, width) {
				matched := true
				for i := 1; i < len(documents); i++ {
					doc := documents[i]
					if doc.preserved != nil || len(doc.ID) != len(first) {
						matched = false
						break
					}
					if prefixLen > 0 && !bytes.Equal(doc.ID[:prefixLen], prefix) {
						matched = false
						break
					}
					num, numOK := parseFixedWidthDecimalUint64(doc.ID[prefixLen:])
					if !numOK || num != baseNum+uint64(i) {
						matched = false
						break
					}
				}
				if matched {
					return columnPrimaryRowLocatorRange{
						CodecKind:         columnPrimaryRowLocatorRangeCodecDec,
						Width:             uint8(width),
						Prefix:            bytes.Clone(prefix),
						BaseNum:           baseNum,
						RowCount:          uint32(len(documents)),
						Generation:        plan.UpdatedActiveManifest.Generation,
						PartID:            columnPhysicalRowAssetPartID,
						AppliedCommandLSN: plan.AppliedCommandLSN,
					}, first, last, true
				}
			}
		}
	}

	return columnPrimaryRowLocatorRange{}, nil, nil, false
}

// detectColumnPrimaryRowLocatorRangeFromDeclaredRows mirrors
// detectColumnPrimaryRowLocatorRange directly over columnDeclaredRow slices so
// compaction workers can detect range locators without allocating an
// intermediate []columnWriteDocument slice.
func detectColumnPrimaryRowLocatorRangeFromDeclaredRows(plan ColumnPublishPlan, rows []columnDeclaredRow) (columnPrimaryRowLocatorRange, []byte, []byte, bool) {
	if plan.Operation != ColumnPublishOperationInsert ||
		len(rows) < columnPrimaryRowLocatorRangeMinRows ||
		len(rows) > math.MaxUint32 ||
		plan.UpdatedActiveManifest.Generation == 0 {
		return columnPrimaryRowLocatorRange{}, nil, nil, false
	}
	first := rows[0].ID
	if len(first) == 0 || rows[0].Preserved != nil || isColumnPrimaryRowLocatorRangeKey(first) {
		return columnPrimaryRowLocatorRange{}, nil, nil, false
	}
	last := rows[len(rows)-1].ID
	if len(last) != len(first) || isColumnPrimaryRowLocatorRangeKey(last) {
		return columnPrimaryRowLocatorRange{}, nil, nil, false
	}
	count := uint64(len(rows))

	// Try Codec 1: optional prefix + 8-byte big-endian uint64.
	if len(first) >= 8 {
		prefixLen := len(first) - 8
		prefix := first[:prefixLen]
		baseNum := binary.BigEndian.Uint64(first[prefixLen:])
		if count-1 <= math.MaxUint64-baseNum {
			ok := true
			for i := 1; i < len(rows); i++ {
				row := rows[i]
				if row.Preserved != nil || len(row.ID) != len(first) {
					ok = false
					break
				}
				if prefixLen > 0 && !bytes.Equal(row.ID[:prefixLen], prefix) {
					ok = false
					break
				}
				if binary.BigEndian.Uint64(row.ID[prefixLen:]) != baseNum+uint64(i) {
					ok = false
					break
				}
			}
			if ok {
				return columnPrimaryRowLocatorRange{
					CodecKind:         columnPrimaryRowLocatorRangeCodecU64,
					Width:             8,
					Prefix:            bytes.Clone(prefix),
					BaseNum:           baseNum,
					RowCount:          uint32(len(rows)),
					Generation:        plan.UpdatedActiveManifest.Generation,
					PartID:            columnPhysicalRowAssetPartID,
					AppliedCommandLSN: plan.AppliedCommandLSN,
				}, first, last, true
			}
		}
	}

	// Try Codec 2: optional prefix + fixed-width zero-padded decimal digits.
	digitEnd := len(first)
	digitStart := digitEnd
	for digitStart > 0 && digitEnd-digitStart < 20 && first[digitStart-1] >= '0' && first[digitStart-1] <= '9' {
		digitStart--
	}
	width := digitEnd - digitStart
	if width >= 1 {
		prefixLen := digitStart
		prefix := first[:prefixLen]
		if baseNum, ok := parseFixedWidthDecimalUint64(first[prefixLen:]); ok && count-1 <= math.MaxUint64-baseNum {
			var scratch [20]byte
			if formatFixedWidthDecimalUint64(scratch[:width], baseNum+count-1, width) {
				matched := true
				for i := 1; i < len(rows); i++ {
					row := rows[i]
					if row.Preserved != nil || len(row.ID) != len(first) {
						matched = false
						break
					}
					if prefixLen > 0 && !bytes.Equal(row.ID[:prefixLen], prefix) {
						matched = false
						break
					}
					num, numOK := parseFixedWidthDecimalUint64(row.ID[prefixLen:])
					if !numOK || num != baseNum+uint64(i) {
						matched = false
						break
					}
				}
				if matched {
					return columnPrimaryRowLocatorRange{
						CodecKind:         columnPrimaryRowLocatorRangeCodecDec,
						Width:             uint8(width),
						Prefix:            bytes.Clone(prefix),
						BaseNum:           baseNum,
						RowCount:          uint32(len(rows)),
						Generation:        plan.UpdatedActiveManifest.Generation,
						PartID:            columnPhysicalRowAssetPartID,
						AppliedCommandLSN: plan.AppliedCommandLSN,
					}, first, last, true
				}
			}
		}
	}

	return columnPrimaryRowLocatorRange{}, nil, nil, false
}

// expandColumnPrimaryRowLocatorRangeDocuments materializes point-locator
// document IDs for a detected range backed by one contiguous byte arena.
func expandColumnPrimaryRowLocatorRangeDocuments(r columnPrimaryRowLocatorRange) []columnWriteDocument {
	n := int(r.RowCount)
	if n <= 0 {
		return nil
	}
	keyLen := len(r.Prefix) + int(r.Width)
	idArena := make([]byte, n*keyLen)
	docs := make([]columnWriteDocument, n)
	for i := 0; i < n; i++ {
		off := i * keyLen
		key := idArena[off : off+keyLen : off+keyLen]
		r.formatKey(uint32(i), key)
		docs[i].ID = key
	}
	return docs
}

func rootHasColumnPrimaryRowLocatorRanges(snap *backenddb.Snapshot, roots []uint64) (bool, error) {
	if snap == nil || len(roots) == 0 {
		return false, nil
	}
	for _, rootID := range roots {
		if rootID == 0 {
			continue
		}
		it, err := snap.IteratorAtRoot(rootID, columnPrimaryRowLocatorRangePrefixBytes, columnPrimaryRowLocatorRangeEndBytes)
		if err != nil {
			return false, err
		}
		found := false
		for it.Valid() {
			if !it.IsDeleted() && isColumnPrimaryRowLocatorRangeValue(it.UnsafeValue()) {
				found = true
				break
			}
			it.Next()
		}
		itErr := it.Error()
		closeErr := it.Close()
		if err := errors.Join(itErr, closeErr); err != nil {
			return false, err
		}
		if found {
			return true, nil
		}
	}
	return false, nil
}

func columnPrimaryRowLocatorRangeCanEmit(snap *backenddb.Snapshot, roots []uint64, firstKey, lastKey []byte, ignoreGenerations map[uint64]struct{}) (bool, error) {
	if snap == nil || len(roots) == 0 {
		return true, nil
	}
	seekRangeKey := encodeColumnPrimaryRowLocatorRangeKey(firstKey)
	newRangeKey := encodeColumnPrimaryRowLocatorRangeKey(lastKey)
	for _, rootID := range roots {
		if rootID == 0 {
			continue
		}
		// 0. Reject if a user document already occupies the exact CRLR key slot.
		if entry, getErr := snap.GetEntryAtRoot(rootID, newRangeKey); getErr == nil {
			if entry.Flags&node.FlagTombstone == 0 {
				val, vErr := snap.GetAppendAtRoot(rootID, newRangeKey, nil)
				if vErr != nil {
					return false, vErr
				}
				if !isColumnPrimaryRowLocatorRangeValue(val) {
					return false, nil
				}
				existing, decErr := decodeColumnPrimaryRowLocatorRangeValue(val)
				if decErr != nil {
					return false, decErr
				}
				if _, ignored := ignoreGenerations[existing.Generation]; !ignored {
					return false, nil
				}
			}
		} else if !errors.Is(getErr, tree.ErrKeyNotFound) {
			return false, getErr
		}
		// 1. Check whether any non-superseded CRLR range overlaps [firstKey, lastKey].
		it, err := snap.IteratorAtRoot(rootID, seekRangeKey, columnPrimaryRowLocatorRangeEndBytes)
		if err != nil {
			return false, err
		}
		overlap := false
		for it.Valid() {
			if it.IsDeleted() || !isColumnPrimaryRowLocatorRangeValue(it.UnsafeValue()) {
				it.Next()
				continue
			}
			existing, decErr := decodeColumnPrimaryRowLocatorRangeValue(it.UnsafeValue())
			if decErr != nil {
				_ = it.Close()
				return false, decErr
			}
			if _, ignored := ignoreGenerations[existing.Generation]; ignored {
				it.Next()
				continue
			}
			if bytes.Compare(existing.firstKey(), lastKey) <= 0 {
				overlap = true
				break
			}
			break
		}
		itErr := it.Error()
		closeErr := it.Close()
		if err := errors.Join(itErr, closeErr); err != nil {
			return false, err
		}
		if overlap {
			return false, nil
		}

		// 2. Check whether any exact key (CRL1/CRL2/CRLD) exists in [firstKey, lastKey].
		exactIt, err := snap.IteratorAtRoot(rootID, firstKey, nil)
		if err != nil {
			return false, err
		}
		hasExact := false
		for exactIt.Valid() {
			k := exactIt.UnsafeKey()
			if bytes.Compare(k, lastKey) > 0 {
				break
			}
			if !exactIt.IsDeleted() {
				hasExact = true
				break
			}
			exactIt.Next()
		}
		exactErr := exactIt.Error()
		exactCloseErr := exactIt.Close()
		if err := errors.Join(exactErr, exactCloseErr); err != nil {
			return false, err
		}
		if hasExact {
			return false, nil
		}
	}
	return true, nil
}

func deleteSupersededColumnPrimaryRowLocatorRanges(table memtable.Table, snap *backenddb.Snapshot, roots []uint64, supersededGenerations map[uint64]struct{}) error {
	if snap == nil || len(roots) == 0 || len(supersededGenerations) == 0 {
		return nil
	}
	for _, rootID := range roots {
		if rootID == 0 {
			continue
		}
		it, err := snap.IteratorAtRoot(rootID, columnPrimaryRowLocatorRangePrefixBytes, columnPrimaryRowLocatorRangeEndBytes)
		if err != nil {
			return err
		}
		for it.Valid() {
			if it.IsDeleted() || !isColumnPrimaryRowLocatorRangeValue(it.UnsafeValue()) {
				it.Next()
				continue
			}
			existing, decErr := decodeColumnPrimaryRowLocatorRangeValue(it.UnsafeValue())
			if decErr != nil {
				_ = it.Close()
				return decErr
			}
			if _, ok := supersededGenerations[existing.Generation]; ok {
				table.DeleteSteal(bytes.Clone(it.UnsafeKey()))
			}
			it.Next()
		}
		if err := errors.Join(it.Error(), it.Close()); err != nil {
			return err
		}
	}
	return nil
}

func lookupColumnPrimaryRowLocatorRangeAtRoot(snap *backenddb.Snapshot, rootID uint64, id []byte, seekScratch []byte) (DocumentRowRef, bool, []byte, error) {
	if snap == nil || rootID == 0 {
		return DocumentRowRef{}, false, seekScratch, nil
	}
	seekScratch = appendColumnPrimaryRowLocatorRangeKey(seekScratch, id)
	it, err := snap.IteratorAtRoot(rootID, seekScratch, columnPrimaryRowLocatorRangeEndBytes)
	if err != nil {
		return DocumentRowRef{}, false, seekScratch, err
	}
	var ref DocumentRowRef
	var found bool
	for it.Valid() {
		if it.IsDeleted() || !isColumnPrimaryRowLocatorRangeValue(it.UnsafeValue()) {
			it.Next()
			continue
		}
		r, decErr := decodeColumnPrimaryRowLocatorRangeValue(it.UnsafeValue())
		if decErr != nil {
			_ = it.Close()
			return DocumentRowRef{}, false, seekScratch, decErr
		}
		ref, found = r.lookup(id)
		break
	}
	if err := errors.Join(it.Error(), it.Close()); err != nil {
		return DocumentRowRef{}, false, seekScratch, err
	}
	return ref, found, seekScratch, nil
}

func lookupColumnPrimaryRowLocatorAtCatalogRoot(snap *backenddb.Snapshot, catalog *collectionCatalog, rootName string, id, valueScratch, seekScratch []byte, scoring bool) (DocumentRowRef, bool, []byte, []byte, error) {
	decode := decodeColumnPrimaryRowLocatorBorrowedID
	if scoring {
		decode = decodeColumnScoringRowLocatorBorrowedID
	}
	if catalog != nil && catalog.nativeText != nil {
		val, found, err := catalog.nativeText.get(rootName, id, valueScratch[:0])
		if err != nil || !found {
			return DocumentRowRef{}, false, valueScratch, seekScratch, err
		}
		if isColumnPrimaryRowLocatorTombstoneValue(val) {
			return DocumentRowRef{}, false, val, seekScratch, nil
		}
		ref, err := decode(id, val)
		return ref, err == nil, val, seekScratch, err
	}
	if snap == nil {
		return DocumentRowRef{}, false, valueScratch, seekScratch, backenddb.ErrClosed
	}
	if len(catalog.overlayRootIDs(rootName)) == 0 {
		rootID := catalog.rootID(rootName)
		if rootID == 0 {
			return DocumentRowRef{}, false, valueScratch, seekScratch, nil
		}
		val, err := snap.GetAppendAtRoot(rootID, id, valueScratch[:0])
		if err == nil {
			if isColumnPrimaryRowLocatorTombstoneValue(val) {
				return DocumentRowRef{}, false, val, seekScratch, nil
			}
			if !isColumnPrimaryRowLocatorRangeValue(val) {
				ref, decErr := decode(id, val)
				return ref, decErr == nil, val, seekScratch, decErr
			}
			// Existing key is a CRLR range metadata slot, not a user document.
			return DocumentRowRef{}, false, val, seekScratch, nil
		}
		if !errors.Is(err, tree.ErrKeyNotFound) {
			return DocumentRowRef{}, false, valueScratch, seekScratch, err
		}
		ref, found, seekScratch, err := lookupColumnPrimaryRowLocatorRangeAtRoot(snap, rootID, id, seekScratch)
		return ref, found, valueScratch, seekScratch, err
	}
	useOverlayFilters := catalog.rootID(rootName) != 0
	for _, rootID := range catalog.rootStack(rootName) {
		if rootID == 0 {
			continue
		}
		checkExact := !useOverlayFilters || catalog.overlayRootMayContainKey(rootName, rootID, id)
		if checkExact {
			entry, err := snap.GetEntryAtRoot(rootID, id)
			if err == nil {
				if entry.Flags&node.FlagTombstone != 0 {
					return DocumentRowRef{}, false, valueScratch, seekScratch, nil
				}
				val, err := snap.GetAppendAtRoot(rootID, id, valueScratch[:0])
				if err != nil {
					return DocumentRowRef{}, false, valueScratch, seekScratch, err
				}
				if isColumnPrimaryRowLocatorTombstoneValue(val) {
					return DocumentRowRef{}, false, val, seekScratch, nil
				}
				if !isColumnPrimaryRowLocatorRangeValue(val) {
					ref, decErr := decode(id, val)
					return ref, decErr == nil, val, seekScratch, decErr
				}
			}
			if !errors.Is(err, tree.ErrKeyNotFound) {
				return DocumentRowRef{}, false, valueScratch, seekScratch, err
			}
		}
		ref, found, nextSeek, err := lookupColumnPrimaryRowLocatorRangeAtRoot(snap, rootID, id, seekScratch)
		seekScratch = nextSeek
		if err != nil {
			return DocumentRowRef{}, false, valueScratch, seekScratch, err
		}
		if found {
			return ref, true, valueScratch, seekScratch, nil
		}
	}
	return DocumentRowRef{}, false, valueScratch, seekScratch, nil
}

// expandCollidingColumnPrimaryRowLocatorRange checks whether exactKey currently
// holds a CRLR range metadata entry in roots. If so, it materializes every
// unshadowed row of that range into exact CRL1 entries in table so that writing
// a user document whose binary ID equals exactKey never destroys existing rows.
func expandCollidingColumnPrimaryRowLocatorRange(table memtable.Table, snap *backenddb.Snapshot, roots []uint64, exactKey []byte) (bool, error) {
	if snap == nil || len(roots) == 0 || !isColumnPrimaryRowLocatorRangeKey(exactKey) {
		return false, nil
	}
	var existing columnPrimaryRowLocatorRange
	found := false
	for _, rootID := range roots {
		if rootID == 0 {
			continue
		}
		entry, err := snap.GetEntryAtRoot(rootID, exactKey)
		if errors.Is(err, tree.ErrKeyNotFound) {
			continue
		}
		if err != nil {
			return false, err
		}
		if entry.Flags&node.FlagTombstone != 0 {
			return false, nil
		}
		val, err := snap.GetAppendAtRoot(rootID, exactKey, nil)
		if err != nil {
			return false, err
		}
		if !isColumnPrimaryRowLocatorRangeValue(val) {
			return false, nil
		}
		existing, err = decodeColumnPrimaryRowLocatorRangeValue(val)
		if err != nil {
			return false, err
		}
		found = true
		break
	}
	if !found {
		return false, nil
	}
	var keyBuf []byte
	for i := uint32(0); i < existing.RowCount; i++ {
		keyBuf = existing.formatKey(i, keyBuf[:0])
		// Skip rows already shadowed by an exact CRL1/CRL2/CRLD entry.
		shadowed := false
		for _, rootID := range roots {
			if rootID == 0 {
				continue
			}
			entry, err := snap.GetEntryAtRoot(rootID, keyBuf)
			if errors.Is(err, tree.ErrKeyNotFound) {
				continue
			}
			if err != nil {
				return false, err
			}
			if entry.Flags&node.FlagTombstone == 0 {
				shadowed = true
			}
			break
		}
		if shadowed {
			continue
		}
		ref := DocumentRowRef{
			Generation:        existing.Generation,
			PartID:            existing.PartID,
			RowIndex:          int(i),
			AppliedCommandLSN: existing.AppliedCommandLSN,
		}
		setCollectionRunValue(table, bytes.Clone(keyBuf), encodeColumnPrimaryRowLocator(ref))
	}
	return true, nil
}
