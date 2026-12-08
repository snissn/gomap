package collections

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"math/bits"
	"slices"
	"sync"
	"sync/atomic"

	internalcrc "github.com/snissn/gomap/TreeDB/internal/crc"
	"github.com/snissn/gomap/TreeDB/internal/remotecolumn"
	"github.com/snissn/gomap/TreeDB/internal/typedcolumn"
)

const (
	remoteHNSWMaxCachedFilters      = 64
	remoteHNSWFilterCoalesceMaxData = 4 << 20 // 4 MiB: read descriptor+dict+colData in 1 RTT
	remoteHNSWFilterScanConcurrency = 16
)

type remoteHNSWDeclaredFilterSpec struct {
	indexName   string
	colName     string
	isInt64     bool
	isRange     bool
	strVal      string
	intVal      int64
	hasLower    bool
	lowerVal    int64 // inclusive normalized bound
	hasUpper    bool
	upperVal    int64 // inclusive normalized bound
	alwaysEmpty bool
}

type remoteTypedColumnPartInfo struct {
	part    columnManifestPartSnapshot
	tcaPath string
}

type remoteHNSWFilterCacheKey struct {
	partsDigest [32]byte
	indexName   string
	colName     string
	isInt64     bool
	isRange     bool
	strVal      string
	intVal      int64
	hasLower    bool
	lowerVal    int64
	hasUpper    bool
	upperVal    int64
}

type remoteHNSWCompiledFilter struct {
	allowBitset   []uint64
	eligibleCount int
}

type remoteHNSWRowRefMapping struct {
	loaded    bool
	available bool
	identity  bool
	singleGen uint64
	gens      []int64 // nil when identity == true
	rowIdxs   []int64 // nil when identity == true
}

func remoteDeclaredFilterInt64Value(v any) (int64, bool) {
	switch x := v.(type) {
	case int64:
		return x, true
	case int:
		return int64(x), true
	case int32:
		return int64(x), true
	case int16:
		return int64(x), true
	case int8:
		return int64(x), true
	case uint32:
		return int64(x), true
	case uint16:
		return int64(x), true
	case uint8:
		return int64(x), true
	case uint64:
		if x > math.MaxInt64 {
			return 0, false
		}
		return int64(x), true
	case uint:
		if uint64(x) > math.MaxInt64 {
			return 0, false
		}
		return int64(x), true
	default:
		return 0, false
	}
}

// extractRemoteDeclaredScalarFilter validates whether filter is one or more
// AND-combined exact equality or int64 range predicates on declared
// typed-column sidecars (string or int64) eligible for direct remote .tca
// bitset evaluation.
func extractRemoteDeclaredScalarFilter(
	filter *HybridScalarFilter,
	catalog *collectionCatalog,
) ([]remoteHNSWDeclaredFilterSpec, bool) {
	if filter == nil || catalog == nil {
		return nil, false
	}
	if err := validateHybridScalarFilter(*filter); err != nil {
		return nil, false
	}
	layout, err := ResolveTypedStorageLayout(catalog.meta)
	if err != nil || !layout.Enabled {
		return nil, false
	}
	var out []remoteHNSWDeclaredFilterSpec
	if !appendRemoteDeclaredScalarFilterPredicates(filter, catalog, layout, 0, &out) || len(out) == 0 {
		return nil, false
	}
	return out, true
}

func appendRemoteDeclaredScalarFilterPredicates(
	filter *HybridScalarFilter,
	catalog *collectionCatalog,
	layout TypedStorageLayout,
	depth int,
	out *[]remoteHNSWDeclaredFilterSpec,
) bool {
	if filter == nil {
		return false
	}
	if len(filter.And) > 0 {
		if depth > 0 || filter.IndexName != "" || filter.Value != nil || filter.Range != nil {
			return false
		}
		for i := range filter.And {
			if !appendRemoteDeclaredScalarFilterPredicates(&filter.And[i], catalog, layout, depth+1, out) {
				return false
			}
		}
		return true
	}
	if filter.IndexName == "" {
		return false
	}
	idxDef, ok := findIndex(catalog.meta.Indexes, filter.IndexName)
	if !ok || len(idxDef.Components) != 0 || idxDef.MultiKey || idxDef.PartialFilter != nil {
		return false
	}

	var spec remoteHNSWDeclaredFilterSpec
	spec.indexName = idxDef.Name
	switch {
	case filter.Value != nil && filter.Range == nil:
		switch idxDef.ValueType {
		case IndexValueString:
			s, ok := filter.Value.(string)
			if !ok {
				return false
			}
			spec.isInt64 = false
			spec.strVal = s
		case IndexValueInt64:
			n, ok := remoteDeclaredFilterInt64Value(filter.Value)
			if !ok {
				return false
			}
			spec.isInt64 = true
			spec.intVal = n
		default:
			return false
		}
	case filter.Value == nil && filter.Range != nil:
		if idxDef.ValueType != IndexValueInt64 || filter.Range.Limit != 0 {
			return false
		}
		spec.isInt64 = true
		spec.isRange = true
		if !filter.Range.Lower.Unbounded {
			if filter.Range.Lower.Value == nil {
				return false
			}
			v, ok := remoteDeclaredFilterInt64Value(filter.Range.Lower.Value)
			if !ok {
				return false
			}
			spec.hasLower = true
			if filter.Range.Lower.Inclusive {
				spec.lowerVal = v
			} else if v == math.MaxInt64 {
				spec.alwaysEmpty = true
			} else {
				spec.lowerVal = v + 1
			}
		}
		if !filter.Range.Upper.Unbounded {
			if filter.Range.Upper.Value == nil {
				return false
			}
			v, ok := remoteDeclaredFilterInt64Value(filter.Range.Upper.Value)
			if !ok {
				return false
			}
			spec.hasUpper = true
			if filter.Range.Upper.Inclusive {
				spec.upperVal = v
			} else if v == math.MinInt64 {
				spec.alwaysEmpty = true
			} else {
				spec.upperVal = v - 1
			}
		}
		if !spec.hasLower && !spec.hasUpper {
			return false
		}
		if spec.hasLower && spec.hasUpper && spec.lowerVal > spec.upperVal {
			spec.alwaysEmpty = true
		}
	default:
		return false
	}

	wantType := "string"
	if spec.isInt64 {
		wantType = "int64"
	}
	for _, f := range layout.Fields {
		if f.Owner != TypedStorageOwnerColumnPart || f.Path != idxDef.Field {
			continue
		}
		if string(f.ValueType) != wantType {
			return false
		}
		colName := f.Name
		if colName == "" {
			colName = f.Path
		}
		spec.colName = colName
		*out = append(*out, spec)
		return true
	}
	return false
}

// findRemoteTypedColumnParts locates all base/compacted typed_column_part
// assets in the manifest when there are no mutation/delete parts and no
// sort-key reordering, returning them sorted deterministically by Generation.
// It also reports singleGenVerified=true when the manifest proves a single
// primary row_part (PartID=1) and single typed_column_part (PartID=2) at the
// same generation, allowing ensureRowRefMappingLoaded to skip reading
// SectionRowRefGeneration and SectionRowRefPartID (67% less RowRef wire).
func findRemoteTypedColumnParts(
	records []columnManifestRecord,
	graph columnVectorGraphManifestSnapshot,
	rootDir string,
) ([]remoteTypedColumnPartInfo, bool, bool) {
	var (
		parts            []remoteTypedColumnPartInfo
		rowPartCount     int
		singleRowPartGen uint64
		allRowPartsStdID = true
	)
	for _, rec := range records {
		if !bytes.HasPrefix(rec.key, columnManifestPartRecordPrefixBytes) {
			continue
		}
		part, err := decodeColumnManifestPartRecord(rec.value)
		if err != nil {
			return nil, false, false
		}
		if part.Reason == string(ColumnPublishOperationDelete) || part.Reason == string(ColumnPublishOperationUpdate) {
			return nil, false, false
		}
		if part.AssetRef.Kind == ColumnAssetKindTCS1PartImage {
			if part.AssetRef.Generation > graph.BaseManifestGeneration {
				return nil, false, false
			}
			rowPartCount++
			if part.AssetRef.PartID != columnPhysicalRowAssetPartID {
				allRowPartsStdID = false
			}
			if rowPartCount == 1 {
				singleRowPartGen = part.AssetRef.Generation
			}
			continue
		}
		if part.AssetRef.Kind != ColumnAssetKindTCS1TypedColumnPart {
			continue
		}
		if part.AssetRef.PartID != typedColumnPartAssetPartID {
			return nil, false, false
		}
		if len(part.SortKey) != 0 {
			return nil, false, false
		}
		if part.AssetRef.Generation > graph.BaseManifestGeneration {
			return nil, false, false
		}
		tcaPath, err := columnAssetSegmentPath(rootDir, part.AssetRef)
		if err != nil || tcaPath == "" {
			return nil, false, false
		}
		parts = append(parts, remoteTypedColumnPartInfo{
			part:    part,
			tcaPath: tcaPath,
		})
	}
	if len(parts) == 0 {
		return nil, false, false
	}
	slices.SortFunc(parts, func(a, b remoteTypedColumnPartInfo) int {
		return cmp.Compare(a.part.AssetRef.Generation, b.part.AssetRef.Generation)
	})
	for i := 1; i < len(parts); i++ {
		if parts[i].part.AssetRef.Generation == parts[i-1].part.AssetRef.Generation {
			return nil, false, false
		}
	}
	singleGenVerified := len(parts) == 1 && rowPartCount == 1 && allRowPartsStdID && singleRowPartGen == parts[0].part.AssetRef.Generation
	return parts, singleGenVerified, true
}

func remoteTypedColumnPartsDigest(parts []remoteTypedColumnPartInfo) [32]byte {
	h := sha256.New()
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], uint64(len(parts)))
	_, _ = h.Write(buf[:])
	for _, p := range parts {
		ref := p.part.AssetRef
		binary.LittleEndian.PutUint64(buf[:], uint64(len(ref.Kind)))
		_, _ = h.Write(buf[:])
		_, _ = h.Write([]byte(ref.Kind))
		binary.LittleEndian.PutUint64(buf[:], uint64(len(ref.Namespace)))
		_, _ = h.Write(buf[:])
		_, _ = h.Write([]byte(ref.Namespace))
		binary.LittleEndian.PutUint64(buf[:], ref.Generation)
		_, _ = h.Write(buf[:])
		binary.LittleEndian.PutUint64(buf[:], ref.PartID)
		_, _ = h.Write(buf[:])
		binary.LittleEndian.PutUint32(buf[:4], ref.FileID)
		_, _ = h.Write(buf[:4])
		binary.LittleEndian.PutUint64(buf[:], uint64(ref.Offset))
		_, _ = h.Write(buf[:])
		binary.LittleEndian.PutUint64(buf[:], uint64(ref.Length))
		_, _ = h.Write(buf[:])
		binary.LittleEndian.PutUint32(buf[:4], ref.Checksum)
		_, _ = h.Write(buf[:4])
	}
	var sum [32]byte
	h.Sum(sum[:0])
	return sum
}

// ensureRowRefMappingLoaded lazily reads SectionRowRefGeneration,
// SectionRowRefPartID, and SectionRowRefRowIndex from the remote HNSW pack in
// one parallel range read and verifies CRC32 checksums so typed-column row
// indices map 100% soundly to HNSW pack ordinals across single- and multi-part
// layouts.
func (h *remoteHNSWPackHandle) ensureRowRefMappingLoaded(
	ctx context.Context,
	packReader io.ReaderAt,
	singleGenVerified bool,
	verifiedGen uint64,
) (remoteHNSWRowRefMapping, error) {
	h.rowRefMu.Lock()
	defer h.rowRefMu.Unlock()
	if h.rowRef.loaded {
		return h.rowRef, nil
	}

	rows := h.header.Rows
	if rows == 0 {
		h.rowRef = remoteHNSWRowRefMapping{loaded: true, available: true, identity: true}
		return h.rowRef, nil
	}

	genSec, genErr := columnHNSWSearchPackFindSection(h.sections, columnHNSWSearchPackSectionRowRefGeneration, 0)
	partSec, partErr := columnHNSWSearchPackFindSection(h.sections, columnHNSWSearchPackSectionRowRefPartID, 0)
	rowIdxSec, rowErr := columnHNSWSearchPackFindSection(h.sections, columnHNSWSearchPackSectionRowRefRowIndex, 0)
	if genErr != nil || partErr != nil || rowErr != nil {
		// Pack omits RowRef sections (e.g. V7); fail closed to fallback.
		h.rowRef = remoteHNSWRowRefMapping{loaded: true, available: false}
		return h.rowRef, nil
	}
	wantLen := uint64(rows) * 8
	if genSec.Length != wantLen || genSec.Count != uint64(rows) ||
		partSec.Length != wantLen || partSec.Count != uint64(rows) ||
		rowIdxSec.Length != wantLen || rowIdxSec.Count != uint64(rows) {
		return remoteHNSWRowRefMapping{}, fmt.Errorf("collections: remote hnsw pack row-ref section shape mismatch rows=%d", rows)
	}

	appendChunked := func(offsets, lengths *[]int64, dst *[][]byte, base int64, buf []byte) {
		for pos := 0; pos < len(buf); pos += remoteHNSWSQ4ChunkBytes {
			end := pos + remoteHNSWSQ4ChunkBytes
			if end > len(buf) {
				end = len(buf)
			}
			*offsets = append(*offsets, base+int64(pos))
			*lengths = append(*lengths, int64(end-pos))
			*dst = append(*dst, buf[pos:end])
		}
	}

	// Single-generation fast path: when the manifest proves a single primary
	// row_part (PartID=1) and single typed_column_part (PartID=2) at verifiedGen
	// with zero mutations/deletes, every pack ordinal belongs to verifiedGen and
	// we only need SectionRowRefRowIndex (67% less RowRef wire: 8 MiB vs 24 MiB
	// at 1M docs).
	if singleGenVerified && verifiedGen > 0 {
		rowIdxBuf := make([]byte, rowIdxSec.Length)
		var offsets, lengths []int64
		var dst [][]byte
		appendChunked(&offsets, &lengths, &dst, h.baseOffset+int64(rowIdxSec.Offset), rowIdxBuf)
		if err := readRemoteRanges(ctx, packReader, offsets, lengths, dst); err != nil {
			return remoteHNSWRowRefMapping{}, fmt.Errorf("collections: remote hnsw pack row-ref index read: %w", err)
		}
		if got := internalcrc.Checksum(rowIdxBuf); got != rowIdxSec.Checksum {
			return remoteHNSWRowRefMapping{}, fmt.Errorf("collections: remote hnsw pack row_ref_row_index checksum=%08x want %08x", got, rowIdxSec.Checksum)
		}
		rowIdxs := decodeInt64SliceLE(rowIdxBuf)
		isIdentity := true
		for ord := 0; ord < rows; ord++ {
			if rowIdxs[ord] < 0 {
				return remoteHNSWRowRefMapping{}, fmt.Errorf("collections: remote hnsw pack row_ref_row_index[%d]=%d negative", ord, rowIdxs[ord])
			}
			if rowIdxs[ord] != int64(ord) {
				isIdentity = false
			}
		}
		mapping := remoteHNSWRowRefMapping{
			loaded:    true,
			available: true,
			identity:  isIdentity,
			singleGen: verifiedGen,
		}
		if !isIdentity {
			mapping.rowIdxs = rowIdxs
		}
		h.rowRef = mapping
		return mapping, nil
	}

	genBuf := make([]byte, genSec.Length)
	partBuf := make([]byte, partSec.Length)
	rowIdxBuf := make([]byte, rowIdxSec.Length)

	var offsets, lengths []int64
	var dst [][]byte
	appendChunked(&offsets, &lengths, &dst, h.baseOffset+int64(genSec.Offset), genBuf)
	appendChunked(&offsets, &lengths, &dst, h.baseOffset+int64(partSec.Offset), partBuf)
	appendChunked(&offsets, &lengths, &dst, h.baseOffset+int64(rowIdxSec.Offset), rowIdxBuf)
	if err := readRemoteRanges(ctx, packReader, offsets, lengths, dst); err != nil {
		return remoteHNSWRowRefMapping{}, fmt.Errorf("collections: remote hnsw pack row-ref read: %w", err)
	}
	if got := internalcrc.Checksum(genBuf); got != genSec.Checksum {
		return remoteHNSWRowRefMapping{}, fmt.Errorf("collections: remote hnsw pack row_ref_generation checksum=%08x want %08x", got, genSec.Checksum)
	}
	if got := internalcrc.Checksum(partBuf); got != partSec.Checksum {
		return remoteHNSWRowRefMapping{}, fmt.Errorf("collections: remote hnsw pack row_ref_part_id checksum=%08x want %08x", got, partSec.Checksum)
	}
	if got := internalcrc.Checksum(rowIdxBuf); got != rowIdxSec.Checksum {
		return remoteHNSWRowRefMapping{}, fmt.Errorf("collections: remote hnsw pack row_ref_row_index checksum=%08x want %08x", got, rowIdxSec.Checksum)
	}

	gens := decodeInt64SliceLE(genBuf)
	partIDs := decodeInt64SliceLE(partBuf)
	rowIdxs := decodeInt64SliceLE(rowIdxBuf)
	firstGen := gens[0]
	allSameGen := firstGen > 0
	isIdentity := true
	for ord := 0; ord < rows; ord++ {
		if gens[ord] <= 0 {
			return remoteHNSWRowRefMapping{}, fmt.Errorf("collections: remote hnsw pack row_ref_generation[%d]=%d non-positive", ord, gens[ord])
		}
		if partIDs[ord] <= 0 {
			return remoteHNSWRowRefMapping{}, fmt.Errorf("collections: remote hnsw pack row_ref_part_id[%d]=%d non-positive", ord, partIDs[ord])
		}
		if uint64(partIDs[ord]) != columnPhysicalRowAssetPartID {
			// Non-primary physical row part: fail closed to fallback.
			h.rowRef = remoteHNSWRowRefMapping{loaded: true, available: false}
			return h.rowRef, nil
		}
		if rowIdxs[ord] < 0 {
			return remoteHNSWRowRefMapping{}, fmt.Errorf("collections: remote hnsw pack row_ref_row_index[%d]=%d negative", ord, rowIdxs[ord])
		}
		if gens[ord] != firstGen {
			allSameGen = false
		}
		if rowIdxs[ord] != int64(ord) {
			isIdentity = false
		}
	}

	identity := allSameGen && isIdentity
	mapping := remoteHNSWRowRefMapping{
		loaded:    true,
		available: true,
		identity:  identity,
	}
	if identity {
		mapping.singleGen = uint64(firstGen)
	} else if allSameGen {
		mapping.singleGen = uint64(firstGen)
		mapping.rowIdxs = rowIdxs
	} else {
		mapping.gens = gens
		mapping.rowIdxs = rowIdxs
	}
	h.rowRef = mapping
	return mapping, nil
}

// scanRemoteTypedColumnPartMatches evaluates a single exact equality predicate
// on one remote typed_column_part .tca asset (reading only manifest +
// descriptor + dictionary + target column data) and returns a per-part row
// match bitset (nil when 0 rows match) together with the part's row count.
func scanRemoteTypedColumnPartMatches(
	ctx context.Context,
	spec remoteHNSWDeclaredFilterSpec,
	partInfo remoteTypedColumnPartInfo,
) ([]uint64, int, bool, error) {
	lease, acquired := remotecolumn.Acquire(partInfo.tcaPath)
	if !acquired || lease.Reader() == nil {
		if lease != nil {
			_ = lease.Release()
		}
		return nil, 0, false, nil
	}
	defer func() { _ = lease.Release() }()

	tcaReader := lease.Reader()
	ref := partInfo.part.AssetRef
	if ref.Offset < 0 || ref.Length <= 0 || (lease.Size() > 0 && ref.Offset > lease.Size()-ref.Length) {
		return nil, 0, true, fmt.Errorf("collections: remote typed_column_part range [%d,+%d) exceeds remote size=%d", ref.Offset, ref.Length, lease.Size())
	}

	// Step 1: Read initial 4 KiB header + manifest prefix.
	initLen := int64(remoteHNSWHeaderPrefetchBytes)
	if ref.Length < initLen {
		initLen = ref.Length
	}
	initBuf := make([]byte, initLen)
	if err := readRemoteRanges(ctx, tcaReader, []int64{ref.Offset}, []int64{initLen}, [][]byte{initBuf}); err != nil {
		return nil, 0, true, fmt.Errorf("collections: remote typed_column_part header read: %w", err)
	}
	if hasColumnAssetEncryptedEnvelope(initBuf) {
		return nil, 0, false, nil
	}

	manifestLen, err := typedcolumn.ColumnPartImageManifestLength(initBuf)
	if err != nil {
		return nil, 0, true, fmt.Errorf("collections: remote typed_column_part manifest header: %w", err)
	}
	if int64(manifestLen) > ref.Length {
		return nil, 0, true, fmt.Errorf("collections: remote typed_column_part manifest len=%d exceeds asset len=%d", manifestLen, ref.Length)
	}
	manifestBuf := initBuf
	if manifestLen > len(initBuf) {
		manifestBuf = make([]byte, manifestLen)
		if err := readRemoteRanges(ctx, tcaReader, []int64{ref.Offset}, []int64{int64(manifestLen)}, [][]byte{manifestBuf}); err != nil {
			return nil, 0, true, fmt.Errorf("collections: remote typed_column_part manifest read: %w", err)
		}
	}
	img, err := typedcolumn.ParseColumnPartImageManifest(manifestBuf, int(ref.Length))
	if err != nil {
		return nil, 0, true, fmt.Errorf("collections: remote typed_column_part parse manifest: %w", err)
	}
	if img.Rows < 0 {
		return nil, 0, true, fmt.Errorf("collections: remote typed_column_part negative rows=%d", img.Rows)
	}
	if img.Rows == 0 {
		return nil, 0, true, nil
	}

	var (
		descSec    typedcolumn.ColumnPartImageSection
		hasDesc    bool
		dictSec    typedcolumn.ColumnPartImageSection
		hasDict    bool
		colDataSec typedcolumn.ColumnPartImageSection
		hasColData bool
	)
	for _, sec := range img.Sections {
		switch sec.Kind {
		case typedcolumn.ColumnPartImageSectionDescriptor:
			descSec = sec
			hasDesc = true
		case typedcolumn.ColumnPartImageSectionDictionaries:
			dictSec = sec
			hasDict = true
		case typedcolumn.ColumnPartImageSectionColumnData:
			if sec.Column == spec.colName {
				colDataSec = sec
				hasColData = true
			}
		}
	}
	if !hasDesc || !hasColData {
		return nil, 0, false, nil
	}
	if !spec.isInt64 && !hasDict {
		return nil, 0, false, nil
	}

	// Step 2: Fetch descriptor (+ dictionary if string) and coalesce target
	// column data into the same parallel ReadRanges call when small.
	coalesceColData := colDataSec.Length <= remoteHNSWFilterCoalesceMaxData
	offsets := make([]int64, 0, 3)
	lengths := make([]int64, 0, 3)
	dst := make([][]byte, 0, 3)

	descBuf := make([]byte, descSec.Length)
	offsets = append(offsets, ref.Offset+int64(descSec.Offset))
	lengths = append(lengths, int64(descSec.Length))
	dst = append(dst, descBuf)

	var dictBuf []byte
	if !spec.isInt64 {
		dictBuf = make([]byte, dictSec.Length)
		offsets = append(offsets, ref.Offset+int64(dictSec.Offset))
		lengths = append(lengths, int64(dictSec.Length))
		dst = append(dst, dictBuf)
	}

	var colDataBuf []byte
	if coalesceColData {
		colDataBuf = make([]byte, colDataSec.Length)
		offsets = append(offsets, ref.Offset+int64(colDataSec.Offset))
		lengths = append(lengths, int64(colDataSec.Length))
		dst = append(dst, colDataBuf)
	}

	if err := readRemoteRanges(ctx, tcaReader, offsets, lengths, dst); err != nil {
		return nil, 0, true, fmt.Errorf("collections: remote typed_column_part metadata/column read: %w", err)
	}

	desc, columns, err := typedcolumn.DecodeColumnPartDescriptorSection(descBuf)
	if err != nil {
		return nil, 0, true, fmt.Errorf("collections: remote typed_column_part decode descriptor: %w", err)
	}
	if desc.RowCount != img.Rows || desc.VisibleRowCount != desc.RowCount {
		return nil, 0, false, nil
	}
	partRows := desc.RowCount
	col, ok := columns[spec.colName]
	if !ok {
		return nil, 0, false, nil
	}

	var targetVal int64
	if !spec.isInt64 {
		if col.Definition.Type != typedcolumn.ColumnTypeLowCardinalityCode {
			return nil, 0, false, nil
		}
		lowCard, err := typedcolumn.LowCardinalityColumnCardinalities(columns)
		if err != nil {
			return nil, 0, true, fmt.Errorf("collections: remote typed_column_part low-cardinality metadata: %w", err)
		}
		dicts, err := typedcolumn.DecodeDictionarySectionForModes(
			dictSec,
			dictBuf,
			map[string]typedcolumn.DictionaryDecodeMode{spec.colName: {Forward: true}},
			lowCard,
		)
		if err != nil {
			return nil, 0, true, fmt.Errorf("collections: remote typed_column_part decode dictionary: %w", err)
		}
		code, found := dicts.Forward[spec.colName][spec.strVal]
		if !found {
			// Value does not exist in this part's dictionary -> 0 matching rows.
			return nil, partRows, true, nil
		}
		targetVal = code
	} else {
		if col.Definition.Type != typedcolumn.ColumnTypeInt64 {
			return nil, 0, false, nil
		}
		targetVal = spec.intVal
	}

	if !coalesceColData {
		colDataBuf = make([]byte, colDataSec.Length)
		if err := readRemoteRanges(ctx, tcaReader, []int64{ref.Offset + int64(colDataSec.Offset)}, []int64{int64(colDataSec.Length)}, [][]byte{colDataBuf}); err != nil {
			return nil, 0, true, fmt.Errorf("collections: remote typed_column_part column data read: %w", err)
		}
	}

	// Attach block payloads to the target column granules.
	off := 0
	for i := range col.Blocks {
		length := col.Blocks[i].Descriptor.StoredBytes
		if length < 0 || off > len(colDataBuf) || length > len(colDataBuf)-off {
			return nil, 0, true, fmt.Errorf("collections: remote typed_column_part column %q block %d out of bounds", spec.colName, i)
		}
		col.Blocks[i].Granule.Payload = colDataBuf[off : off+length]
		col.Blocks[i].Granule.PayloadRef = typedcolumn.PayloadRef{Kind: typedcolumn.PayloadRefInline, Length: length}
		off += length
	}
	if off != len(colDataBuf) {
		return nil, 0, true, fmt.Errorf("collections: remote typed_column_part column %q consumed=%d want %d", spec.colName, off, len(colDataBuf))
	}

	rowMatches := make([]uint64, (partRows+63)>>6)
	matchedRows := 0
	var (
		gr          typedcolumn.GranuleReader
		u32Scratch  []uint32
		i64Scratch  []int64
		nullScratch []bool
		defScratch  []bool
	)

	matchesVal := func(v int64) bool {
		if !spec.isRange {
			return v == targetVal
		}
		if spec.hasLower && v < spec.lowerVal {
			return false
		}
		if spec.hasUpper && v > spec.upperVal {
			return false
		}
		return true
	}

	for _, block := range col.Blocks {
		g := block.Granule
		firstRow := block.Descriptor.FirstRow
		if g.HasMinMax {
			if !spec.isRange {
				if targetVal < g.Min || targetVal > g.Max {
					continue
				}
			} else {
				if (spec.hasLower && g.Max < spec.lowerVal) || (spec.hasUpper && g.Min > spec.upperVal) {
					continue
				}
			}
		}
		switch {
		case !spec.isInt64 && g.Encoding == typedcolumn.EncodingLowCardinalityUint32:
			codes, err := gr.DecodeUint32CodesInto(u32Scratch, g)
			if err != nil {
				return nil, 0, true, fmt.Errorf("collections: remote typed_column_part decode codes %q: %w", spec.colName, err)
			}
			u32Scratch = codes
			if firstRow < 0 || firstRow+len(codes) > partRows {
				return nil, 0, true, fmt.Errorf("collections: remote typed_column_part %q block rows [%d,+%d) outside row_count=%d", spec.colName, firstRow, len(codes), partRows)
			}
			wantCode := uint32(targetVal)
			for i, code := range codes {
				if code == wantCode {
					r := firstRow + i
					rowMatches[r>>6] |= uint64(1) << (uint(r) & 63)
					matchedRows++
				}
			}
		case g.Encoding == typedcolumn.EncodingNullableInt64:
			vals, nulls, defaults, err := gr.DecodeNullableInt64Into(i64Scratch, nullScratch, defScratch, g)
			if err != nil {
				return nil, 0, true, fmt.Errorf("collections: remote typed_column_part decode nullable %q: %w", spec.colName, err)
			}
			i64Scratch, nullScratch, defScratch = vals, nulls, defaults
			if firstRow < 0 || firstRow+len(vals) > partRows {
				return nil, 0, true, fmt.Errorf("collections: remote typed_column_part %q block rows [%d,+%d) outside row_count=%d", spec.colName, firstRow, len(vals), partRows)
			}
			for i, v := range vals {
				if nulls[i] || defaults[i] {
					continue
				}
				if !spec.isInt64 && (v < 0 || v >= int64(col.Definition.Cardinality)) {
					return nil, 0, true, fmt.Errorf("collections: remote typed_column_part %q code=%d out of cardinality=%d", spec.colName, v, col.Definition.Cardinality)
				}
				if matchesVal(v) {
					r := firstRow + i
					rowMatches[r>>6] |= uint64(1) << (uint(r) & 63)
					matchedRows++
				}
			}
		case spec.isInt64:
			vals, err := gr.DecodeInt64Into(i64Scratch, g)
			if err != nil {
				return nil, 0, true, fmt.Errorf("collections: remote typed_column_part decode int64 %q: %w", spec.colName, err)
			}
			i64Scratch = vals
			if firstRow < 0 || firstRow+len(vals) > partRows {
				return nil, 0, true, fmt.Errorf("collections: remote typed_column_part %q block rows [%d,+%d) outside row_count=%d", spec.colName, firstRow, len(vals), partRows)
			}
			for i, v := range vals {
				if matchesVal(v) {
					r := firstRow + i
					rowMatches[r>>6] |= uint64(1) << (uint(r) & 63)
					matchedRows++
				}
			}
		default:
			return nil, 0, false, nil
		}
	}

	if matchedRows == 0 {
		return nil, partRows, true, nil
	}
	return rowMatches, partRows, true, nil
}

// resolveRemoteDeclaredScalarFilters evaluates one or more AND-combined
// equality/range predicates across remote typed_column_part .tca assets in
// parallel and returns the intersected HNSW ordinal bitset.
func (h *remoteHNSWPackHandle) resolveRemoteDeclaredScalarFilters(
	ctx context.Context,
	packReader io.ReaderAt,
	specs []remoteHNSWDeclaredFilterSpec,
	parts []remoteTypedColumnPartInfo,
	singleGenVerified bool,
) ([]uint64, int, bool, error) {
	if len(specs) == 0 || len(parts) == 0 {
		return nil, 0, false, nil
	}
	for _, s := range specs {
		if s.alwaysEmpty {
			return nil, 0, true, nil
		}
	}
	if len(specs) == 1 {
		return h.resolveRemoteDeclaredScalarFilter(ctx, packReader, specs[0], parts, singleGenVerified)
	}

	type childRes struct {
		bitset   []uint64
		count    int
		eligible bool
		err      error
	}
	results := make([]childRes, len(specs))
	var wg sync.WaitGroup
	wg.Add(len(specs))
	for i := range specs {
		go func(idx int) {
			defer wg.Done()
			bm, cnt, ok, err := h.resolveRemoteDeclaredScalarFilter(ctx, packReader, specs[idx], parts, singleGenVerified)
			results[idx] = childRes{bitset: bm, count: cnt, eligible: ok, err: err}
		}(i)
	}
	wg.Wait()

	for _, r := range results {
		if !r.eligible {
			return nil, 0, false, nil
		}
		if r.err != nil {
			return nil, 0, true, r.err
		}
	}
	for _, r := range results {
		if r.count == 0 || len(r.bitset) == 0 {
			return nil, 0, true, nil
		}
	}

	nWords := len(results[0].bitset)
	for _, r := range results[1:] {
		if len(r.bitset) < nWords {
			nWords = len(r.bitset)
		}
	}
	out := make([]uint64, nWords)
	copy(out, results[0].bitset[:nWords])
	for _, r := range results[1:] {
		for w := 0; w < nWords; w++ {
			out[w] &= r.bitset[w]
		}
	}
	eligibleCount := 0
	for _, w := range out {
		eligibleCount += bits.OnesCount64(w)
	}
	if eligibleCount == 0 {
		return nil, 0, true, nil
	}
	return out, eligibleCount, true, nil
}

// resolveRemoteDeclaredScalarFilter evaluates a single equality or int64 range
// predicate directly across one or more remote typed_column_part .tca assets
// (reading only manifest + descriptor + dictionary + target column data per
// part) and caches the compiled HNSW ordinal bitset on the handle.
func (h *remoteHNSWPackHandle) resolveRemoteDeclaredScalarFilter(
	ctx context.Context,
	packReader io.ReaderAt,
	spec remoteHNSWDeclaredFilterSpec,
	parts []remoteTypedColumnPartInfo,
	singleGenVerified bool,
) ([]uint64, int, bool, error) {
	if len(parts) == 0 {
		return nil, 0, false, nil
	}
	if spec.alwaysEmpty {
		return nil, 0, true, nil
	}

	cacheKey := remoteHNSWFilterCacheKey{
		partsDigest: remoteTypedColumnPartsDigest(parts),
		indexName:   spec.indexName,
		colName:     spec.colName,
		isInt64:     spec.isInt64,
		isRange:     spec.isRange,
		strVal:      spec.strVal,
		intVal:      spec.intVal,
		hasLower:    spec.hasLower,
		lowerVal:    spec.lowerVal,
		hasUpper:    spec.hasUpper,
		upperVal:    spec.upperVal,
	}

	h.filterMu.RLock()
	if cached, ok := h.filterCache[cacheKey]; ok {
		h.filterMu.RUnlock()
		return cached.allowBitset, cached.eligibleCount, true, nil
	}
	h.filterMu.RUnlock()

	rows := h.header.Rows
	if rows == 0 {
		return nil, 0, true, nil
	}

	var verifiedGen uint64
	if singleGenVerified && len(parts) == 1 {
		verifiedGen = parts[0].part.AssetRef.Generation
	}

	// Overlap loading the pack's RowRef mapping with scanning the remote
	// typed_column_part .tca assets so both complete in parallel.
	type partScanResult struct {
		rowMatches []uint64
		rowCount   int
	}
	scanResults := make([]partScanResult, len(parts))

	var (
		rowRef    remoteHNSWRowRefMapping
		rowRefErr error
		rowRefWG  sync.WaitGroup
	)
	rowRefWG.Add(1)
	go func() {
		defer rowRefWG.Done()
		rowRef, rowRefErr = h.ensureRowRefMappingLoaded(ctx, packReader, singleGenVerified, verifiedGen)
	}()

	var (
		scanErr        error
		scanIneligible bool
	)
	if len(parts) == 1 {
		rowMatches, rowCount, eligible, err := scanRemoteTypedColumnPartMatches(ctx, spec, parts[0])
		if err != nil {
			scanErr = err
		} else if !eligible {
			scanIneligible = true
		} else {
			scanResults[0] = partScanResult{rowMatches: rowMatches, rowCount: rowCount}
		}
	} else {
		scanCtx, cancel := context.WithCancel(ctx)
		defer cancel()

		workers := remoteHNSWFilterScanConcurrency
		if len(parts) < workers {
			workers = len(parts)
		}
		var (
			nextIdx    atomic.Int64
			resMu      sync.Mutex
			firstErr   error
			ineligible bool
			wg         sync.WaitGroup
		)
		wg.Add(workers)
		for w := 0; w < workers; w++ {
			go func() {
				defer wg.Done()
				for {
					idx := int(nextIdx.Add(1) - 1)
					if idx >= len(parts) {
						return
					}
					if err := scanCtx.Err(); err != nil {
						resMu.Lock()
						if firstErr == nil && !ineligible {
							firstErr = err
						}
						resMu.Unlock()
						return
					}
					rowMatches, rowCount, eligible, err := scanRemoteTypedColumnPartMatches(scanCtx, spec, parts[idx])
					if err != nil {
						resMu.Lock()
						if firstErr == nil && !ineligible {
							firstErr = err
							cancel()
						}
						resMu.Unlock()
						return
					}
					if !eligible {
						resMu.Lock()
						if firstErr == nil && !ineligible {
							ineligible = true
							cancel()
						}
						resMu.Unlock()
						return
					}
					scanResults[idx] = partScanResult{rowMatches: rowMatches, rowCount: rowCount}
				}
			}()
		}
		wg.Wait()
		scanErr = firstErr
		scanIneligible = ineligible
	}

	rowRefWG.Wait()
	if rowRefErr != nil {
		return nil, 0, true, rowRefErr
	}
	if !rowRef.available {
		return nil, 0, false, nil
	}
	if scanErr != nil {
		return nil, 0, true, scanErr
	}
	if scanIneligible {
		return nil, 0, false, nil
	}
	if rowRef.identity {
		foundSingle := false
		for _, p := range parts {
			if p.part.AssetRef.Generation == rowRef.singleGen {
				foundSingle = true
				break
			}
		}
		if !foundSingle {
			return nil, 0, false, nil
		}
	}

	partMatches := make(map[uint64][]uint64, len(parts))
	partRowCounts := make(map[uint64]int, len(parts))
	anyPartMatched := false
	for i, p := range parts {
		gen := p.part.AssetRef.Generation
		partMatches[gen] = scanResults[i].rowMatches
		partRowCounts[gen] = scanResults[i].rowCount
		if len(scanResults[i].rowMatches) > 0 {
			anyPartMatched = true
		}
	}

	var (
		allowBitset   []uint64
		eligibleCount int
	)
	if len(parts) == 1 && rowRef.identity && rowRef.singleGen == parts[0].part.AssetRef.Generation {
		if scanResults[0].rowCount != rows {
			return nil, 0, false, nil
		}
		allowBitset = scanResults[0].rowMatches
		for _, w := range allowBitset {
			eligibleCount += bits.OnesCount64(w)
		}
	} else if rowRef.identity {
		gen := rowRef.singleGen
		partRowCount, ok := partRowCounts[gen]
		if !ok {
			return nil, 0, false, nil
		}
		if rows > partRowCount {
			return nil, 0, true, fmt.Errorf("collections: remote hnsw pack rows=%d exceeds generation=%d row_count=%d", rows, gen, partRowCount)
		}
		bm := partMatches[gen]
		if len(bm) > 0 {
			if partRowCount == rows {
				allowBitset = bm
				for _, w := range allowBitset {
					eligibleCount += bits.OnesCount64(w)
				}
			} else {
				allowBitset = make([]uint64, (rows+63)>>6)
				for ord := 0; ord < rows; ord++ {
					if onlineBitsetContains(bm, ord) {
						allowBitset[ord>>6] |= uint64(1) << (uint(ord) & 63)
						eligibleCount++
					}
				}
				if eligibleCount == 0 {
					allowBitset = nil
				}
			}
		}
	} else {
		if anyPartMatched {
			allowBitset = make([]uint64, (rows+63)>>6)
		}
		for ord := 0; ord < rows; ord++ {
			var gen uint64
			if len(rowRef.gens) == 0 {
				gen = rowRef.singleGen
			} else {
				gen = uint64(rowRef.gens[ord])
			}
			partRowCount, ok := partRowCounts[gen]
			if !ok {
				return nil, 0, false, nil
			}
			r := rowRef.rowIdxs[ord]
			if r < 0 || r >= int64(partRowCount) {
				return nil, 0, true, fmt.Errorf("collections: remote hnsw pack row_ref_row_index[%d]=%d outside generation=%d row_count=%d", ord, r, gen, partRowCount)
			}
			if bm := partMatches[gen]; len(bm) > 0 && onlineBitsetContains(bm, int(r)) {
				allowBitset[ord>>6] |= uint64(1) << (uint(ord) & 63)
				eligibleCount++
			}
		}
		if eligibleCount == 0 {
			allowBitset = nil
		}
	}

	h.storeCompiledFilter(cacheKey, allowBitset, eligibleCount)
	return allowBitset, eligibleCount, true, nil
}

func (h *remoteHNSWPackHandle) storeCompiledFilter(key remoteHNSWFilterCacheKey, allowBitset []uint64, eligibleCount int) {
	h.filterMu.Lock()
	if len(h.filterCache) >= remoteHNSWMaxCachedFilters {
		clear(h.filterCache)
	}
	h.filterCache[key] = remoteHNSWCompiledFilter{
		allowBitset:   allowBitset,
		eligibleCount: eligibleCount,
	}
	h.filterMu.Unlock()
}

// searchFilteredBitsetExact runs exact FP32 wavefront HNSW search gated by a
// compiled columnar ordinal bitset with zero DocumentIDHash reads.
func (h *remoteHNSWPackHandle) searchFilteredBitsetExact(
	ctx context.Context,
	reader io.ReaderAt,
	normalizedQuery []float32,
	opts VectorIndexSearchOptions,
	allowBitset []uint64,
	eligibleCount int,
) ([]VectorIndexSearchResult, VectorIndexSearchStats, error) {
	var stats VectorIndexSearchStats
	rows := h.header.Rows
	stats.FilteredTotalLiveVectors = uint64(rows)
	stats.FilteredEligibleDocs = uint64(eligibleCount)
	if eligibleCount == 0 {
		stats.FilteredRoute = FilteredVectorRouteExactBitmap
		return nil, stats, nil
	}

	ef := opts.EfSearch
	if ef <= 0 {
		ef = h.header.EfSearch
	}
	if ef < opts.TopK {
		ef = opts.TopK
	}
	selectivity := float64(eligibleCount) / float64(rows)
	if selectivity <= filteredVectorBitmapGatedMaxSelect {
		ef = max(ef, min(max(ef*2, 128), 512))
	}
	if ef > rows {
		ef = rows
	}

	waveWidth := remoteHNSWWavefrontWidth
	if selectivity > 0 {
		adaptive := int(float64(remoteHNSWWavefrontWidth) / selectivity)
		if adaptive < remoteHNSWWavefrontWidth {
			adaptive = remoteHNSWWavefrontWidth
		}
		if adaptive > remoteHNSWMaxFilteredWavefrontWidth {
			adaptive = remoteHNSWMaxFilteredWavefrontWidth
		}
		waveWidth = adaptive
	}

	candidates, waveStats, err := h.searchWavefront(ctx, reader, normalizedQuery, ef, waveWidth, allowBitset)
	if err != nil {
		return nil, stats, err
	}
	stats = waveStats
	stats.FilteredRoute = FilteredVectorRouteBitmapGatedHNSW
	stats.FilteredEligibleDocs = uint64(eligibleCount)
	stats.FilteredTotalLiveVectors = uint64(rows)
	stats.FilteredEffectiveEfSearch = uint64(ef)

	if len(candidates) == 0 {
		return nil, stats, nil
	}
	if len(candidates) > opts.TopK {
		candidates = candidates[:opts.TopK]
	}
	ords := make([]uint32, len(candidates))
	for i, c := range candidates {
		ords[i] = c.ordinal
	}
	docIDs, err := h.fetchDocIDs(ctx, reader, ords)
	if err != nil {
		return nil, stats, err
	}
	out := make([]VectorIndexSearchResult, len(candidates))
	for i, c := range candidates {
		out[i] = VectorIndexSearchResult{
			ID:      docIDs[i],
			Ordinal: int(c.ordinal),
			Score:   c.score,
		}
	}
	return out, stats, nil
}
