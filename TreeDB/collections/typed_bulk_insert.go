package collections

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"unicode/utf8"

	backenddb "github.com/snissn/gomap/TreeDB/db"
)

const (
	// DefaultTypedBulkInsertBatchSize is the default number of documents
	// committed per durable typed batch by BulkInsertTypedBatch.
	DefaultTypedBulkInsertBatchSize = 4096

	// DefaultTypedBulkInsertMaxChunkBytes bounds the approximate raw binary
	// typed payload per committed chunk so high-dimensional vectors stay well
	// within CommandWAL frame limits and keep peak memory bounded.
	DefaultTypedBulkInsertMaxChunkBytes = 32 << 20 // 32 MiB
)

// TypedBulkInsertOptions configures chunked durable direct-binary typed bulk
// ingestion via BulkInsertTypedBatch and BulkInsertFloat32Vectors.
type TypedBulkInsertOptions struct {
	// BatchSize is the maximum number of documents per committed typed batch.
	// Values <= 0 default to DefaultTypedBulkInsertBatchSize.
	BatchSize int

	// MaxChunkBytes bounds the approximate raw payload size per committed
	// chunk. Values <= 0 default to DefaultTypedBulkInsertMaxChunkBytes.
	MaxChunkBytes int

	// SkipFinalFlush leaves buffered write-domain state unflushed after the
	// final chunk. By default (false), BulkInsertTypedBatch calls Flush() after
	// all chunks succeed so typed assets are published and immediately ready
	// for RebuildVectorIndex, SearchVectorIndex, and Close+Reopen.
	SkipFinalFlush bool
}

// BulkInsertFloat32Vectors ingests a flat contiguous row-major slice of float32
// vectors directly into a single-vector-column typed collection without JSON
// float formatting or parsing. It validates dimensions, finiteness (rejecting
// NaN and Inf), cosine non-zero magnitude, and ID uniqueness up front (fail
// closed) before committing durable typed batches in chunks.
func (c *Collection) BulkInsertFloat32Vectors(ids [][]byte, column string, flatVectors []float32, dims int, opts TypedBulkInsertOptions) ([][]byte, CollectionInsertStats, error) {
	if column == "" {
		return nil, CollectionInsertStats{}, errors.New("collections: bulk vector column name is required")
	}
	if dims <= 0 {
		return nil, CollectionInsertStats{}, errors.New("collections: bulk vector dimensions must be positive")
	}
	if len(ids) > int(^uint(0)>>1)/dims {
		return nil, CollectionInsertStats{}, errors.New("collections: bulk vector size overflow")
	}
	if len(flatVectors) != len(ids)*dims {
		return nil, CollectionInsertStats{}, fmt.Errorf("collections: bulk vector flat length=%d want %d (rows=%d dims=%d)", len(flatVectors), len(ids)*dims, len(ids), dims)
	}
	columns := []TypedColumnBatch{{
		Name:               column,
		Float32VectorsFlat: flatVectors,
	}}
	return c.BulkInsertTypedBatch(ids, nil, columns, opts)
}

// BulkInsertTypedBatch ingests declared string and float32 vector columns in
// durable direct-binary chunks via InsertTypedBatchWithStats, bypassing JSON
// float formatting and parsing. When retained is nil, minimal canonical
// retained JSON (`{"id":...}`) is generated automatically for each document ID.
//
// Input structure, ID uniqueness, string UTF-8 validity, vector dimensions,
// finiteness (no NaN/Inf), and cosine non-zero magnitude are validated up front
// before any chunk is committed so invalid batches fail closed without partial
// writes.
func (c *Collection) BulkInsertTypedBatch(ids, retained [][]byte, columns []TypedColumnBatch, opts TypedBulkInsertOptions) ([][]byte, CollectionInsertStats, error) {
	if c.RLSEnabled() {
		return nil, CollectionInsertStats{}, ErrRLSMissingPrincipal
	}
	if c == nil || (c.db == nil && c.nativeJSON == nil) {
		return nil, CollectionInsertStats{}, errCollectionNil
	}
	if c.nativeJSON != nil {
		if c.manager != nil && c.manager.isClosing() {
			return nil, CollectionInsertStats{}, backenddb.ErrClosed
		}
	} else if err := c.ensureWriteDomainOpen(); err != nil {
		return nil, CollectionInsertStats{}, err
	}
	if retained != nil && len(retained) != len(ids) {
		return nil, CollectionInsertStats{}, errors.New("collections: typed bulk batch retained count mismatch")
	}
	if len(ids) == 0 {
		return nil, CollectionInsertStats{}, nil
	}

	colDims, vectorBytesPerRow, err := c.validateTypedBulkInsertInputs(ids, retained, columns)
	if err != nil {
		return nil, CollectionInsertStats{}, err
	}

	batchSize := opts.BatchSize
	if batchSize <= 0 {
		batchSize = DefaultTypedBulkInsertBatchSize
	}
	if batchSize > len(ids) {
		batchSize = len(ids)
	}
	maxChunkBytes := opts.MaxChunkBytes
	if maxChunkBytes <= 0 {
		maxChunkBytes = DefaultTypedBulkInsertMaxChunkBytes
	}

	out := make([][]byte, 0, len(ids))
	var aggStats CollectionInsertStats
	chunkCols := make([]TypedColumnBatch, len(columns))
	var retainedScratch []byte
	var chunkRetainedBuf [][]byte
	if retained == nil {
		chunkRetainedBuf = make([][]byte, batchSize)
	}

	for start := 0; start < len(ids); {
		end := planTypedBulkChunkEnd(start, ids, retained, columns, vectorBytesPerRow, batchSize, maxChunkBytes)
		chunkIDs := ids[start:end]
		var chunkRetained [][]byte
		if retained != nil {
			chunkRetained = retained[start:end]
		} else {
			chunkRetained, retainedScratch, err = buildMinimalRetainedIDJSONBatch(chunkIDs, chunkRetainedBuf[:len(chunkIDs)], retainedScratch[:0])
			if err != nil {
				return out, aggStats, err
			}
		}
		for i, col := range columns {
			sub := TypedColumnBatch{Name: col.Name}
			switch {
			case col.Strings != nil:
				sub.Strings = col.Strings[start:end]
			case col.Float32VectorsFlat != nil:
				dims := colDims[i]
				sub.Float32VectorsFlat = col.Float32VectorsFlat[start*dims : end*dims]
			case col.Float32Vectors != nil:
				sub.Float32Vectors = col.Float32Vectors[start:end]
			}
			chunkCols[i] = sub
		}

		chunkOut, chunkStats, err := c.InsertTypedBatchWithStats(chunkIDs, chunkRetained, chunkCols)
		if err != nil {
			return out, aggStats, err
		}
		out = append(out, chunkOut...)
		mergeCollectionInsertStats(&aggStats, chunkStats)
		start = end
	}

	if !opts.SkipFinalFlush {
		if err := c.Flush(); err != nil {
			return out, aggStats, err
		}
	}
	return out, aggStats, nil
}

func planTypedBulkChunkEnd(start int, ids, retained [][]byte, columns []TypedColumnBatch, vectorBytesPerRow, maxBatchRows, maxChunkBytes int) int {
	limit := start + maxBatchRows
	if limit > len(ids) {
		limit = len(ids)
	}
	chunkBytes := 0
	end := start
	for end < limit {
		rowBytes := 32 + len(ids[end]) + vectorBytesPerRow
		if retained != nil {
			rowBytes += len(retained[end])
		} else {
			rowBytes += len(ids[end]) + 10
		}
		for _, col := range columns {
			if col.Strings != nil {
				rowBytes += len(col.Strings[end]) + 4
			}
		}
		if end > start && chunkBytes+rowBytes > maxChunkBytes {
			break
		}
		chunkBytes += rowBytes
		end++
	}
	return end
}

func (c *Collection) validateTypedBulkInsertInputs(ids, retained [][]byte, columns []TypedColumnBatch) (colDims []int, vectorBytesPerRow int, err error) {
	meta := c.Meta()
	schemaCols, validateRetained, err := typedBulkSchemaColumns(meta)
	if err != nil {
		return nil, 0, err
	}
	if len(columns) != len(schemaCols) {
		return nil, 0, errors.New("collections: typed batch counts do not match schema")
	}

	autoRetained := retained == nil
	seenIDs := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		if len(id) == 0 {
			return nil, 0, errors.New("collections: typed batch ID is empty")
		}
		if autoRetained && !utf8.Valid(id) {
			return nil, 0, errors.New("collections: typed bulk ID is not valid UTF-8")
		}
		if _, exists := seenIDs[string(id)]; exists {
			return nil, 0, ErrDuplicateDocumentID
		}
		seenIDs[string(id)] = struct{}{}
	}

	colDims = make([]int, len(columns))
	seenCols := make([]bool, len(schemaCols))
	for i, input := range columns {
		colIndex := -1
		for j, col := range schemaCols {
			if input.Name == col.name {
				colIndex = j
				break
			}
		}
		if colIndex < 0 || seenCols[colIndex] {
			return nil, 0, errors.New("collections: unknown or duplicate typed column")
		}
		seenCols[colIndex] = true
		col := schemaCols[colIndex]
		if col.isString {
			if input.Float32Vectors != nil || input.Float32VectorsFlat != nil || len(input.Strings) != len(ids) {
				return nil, 0, errors.New("collections: typed string carrier mismatch")
			}
			for _, s := range input.Strings {
				if !utf8.ValidString(s) {
					return nil, 0, errors.New("collections: typed string is not UTF-8")
				}
			}
			continue
		}

		useFlat := input.Float32VectorsFlat != nil
		if input.Strings != nil || (useFlat && input.Float32Vectors != nil) {
			return nil, 0, errors.New("collections: typed vector carrier mismatch")
		}
		dims := col.vectorDims
		if dims <= 0 || len(ids) > int(^uint(0)>>1)/dims {
			return nil, 0, errors.New("collections: typed batch vector size overflow")
		}
		colDims[i] = dims
		vectorBytesPerRow += dims * 4

		if useFlat {
			if len(input.Float32VectorsFlat) != len(ids)*dims {
				return nil, 0, errors.New("collections: typed vector dimensions mismatch")
			}
			for row := range ids {
				vec := input.Float32VectorsFlat[row*dims : (row+1)*dims]
				if err := validateFloat32VectorFast(vec, col.requireCosineNonZero); err != nil {
					return nil, 0, err
				}
			}
		} else {
			if len(input.Float32Vectors) != len(ids) {
				return nil, 0, errors.New("collections: typed vector carrier mismatch")
			}
			for _, vec := range input.Float32Vectors {
				if len(vec) != dims {
					return nil, 0, errors.New("collections: typed vector dimensions mismatch")
				}
				if err := validateFloat32VectorFast(vec, col.requireCosineNonZero); err != nil {
					return nil, 0, err
				}
			}
		}
	}
	if retained != nil {
		if err := validateRetained(ids, retained); err != nil {
			return nil, 0, err
		}
	}
	return colDims, vectorBytesPerRow, nil
}

type typedBulkSchemaColumn struct {
	name                 string
	isString             bool
	vectorDims           int
	requireCosineNonZero bool
}

func validateFloat32VectorFast(src []float32, requireNonZeroNorm bool) error {
	var norm2 float64
	for i, v := range src {
		if math.Float32bits(v)&0x7f800000 == 0x7f800000 {
			return fmt.Errorf("collections: vector contains non-finite value at index %d", i)
		}
		if requireNonZeroNorm {
			f := float64(v)
			norm2 += f * f
		}
	}
	if requireNonZeroNorm && norm2 == 0 {
		return errors.New("collections: typed cosine vector has zero magnitude")
	}
	return nil
}

func copyAndValidateFloat32Vector(dst, src []float32, requireNonZeroNorm bool) error {
	var norm2 float64
	for i, v := range src {
		if math.Float32bits(v)&0x7f800000 == 0x7f800000 {
			return fmt.Errorf("collections: vector contains non-finite value at index %d", i)
		}
		dst[i] = v
		if requireNonZeroNorm {
			f := float64(v)
			norm2 += f * f
		}
	}
	if requireNonZeroNorm && norm2 == 0 {
		return errors.New("collections: typed cosine vector has zero magnitude")
	}
	return nil
}

func buildMinimalRetainedIDJSONBatch(ids [][]byte, dst [][]byte, scratch []byte) ([][]byte, []byte, error) {
	need := 0
	for _, id := range ids {
		need += len(id) + 12
	}
	if cap(scratch) < need {
		scratch = make([]byte, 0, need)
	}
	for i, id := range ids {
		start := len(scratch)
		if isSimpleJSONStringBytes(id) {
			scratch = append(scratch, `{"id":"`...)
			scratch = append(scratch, id...)
			scratch = append(scratch, `"}`...)
		} else {
			quoted, err := json.Marshal(string(id))
			if err != nil {
				return nil, scratch, err
			}
			scratch = append(scratch, `{"id":`...)
			scratch = append(scratch, quoted...)
			scratch = append(scratch, '}')
		}
		dst[i] = scratch[start:len(scratch):len(scratch)]
	}
	return dst, scratch, nil
}

func isSimpleJSONStringBytes(b []byte) bool {
	for _, c := range b {
		if c < 0x20 || c == '"' || c == '\\' || c >= 0x80 {
			return false
		}
	}
	return true
}

func mergeCollectionInsertStats(dst *CollectionInsertStats, src CollectionInsertStats) {
	dst.HistoryExpiryRetries += src.HistoryExpiryRetries
	dst.Documents += src.Documents
	if src.Indexes > dst.Indexes {
		dst.Indexes = src.Indexes
	}
	dst.Runs += src.Runs
	dst.BufferedIndexedBatches += src.BufferedIndexedBatches
	dst.BufferedIndexedBypassBatches += src.BufferedIndexedBypassBatches
	dst.ValidationPreflightReused += src.ValidationPreflightReused
	dst.ValidationPreflightRechecked += src.ValidationPreflightRechecked
	dst.PrepareDocuments += src.PrepareDocuments
	dst.IndexStateExtraction += src.IndexStateExtraction
	dst.DuplicateDocumentPreflight += src.DuplicateDocumentPreflight
	dst.RetainedPayloadPrepare += src.RetainedPayloadPrepare
	dst.RetainedPayloadRows += src.RetainedPayloadRows
	dst.RetainedPayloadDeclaredRows += src.RetainedPayloadDeclaredRows
	dst.RetainedPayloadSemanticStreamBlocks += src.RetainedPayloadSemanticStreamBlocks
	if src.RetainedPayloadSemanticStreamWorkerCount > dst.RetainedPayloadSemanticStreamWorkerCount {
		dst.RetainedPayloadSemanticStreamWorkerCount = src.RetainedPayloadSemanticStreamWorkerCount
	}
	dst.RetainedPayloadSemanticStreamDeclaredRowPrepare += src.RetainedPayloadSemanticStreamDeclaredRowPrepare
	dst.RetainedPayloadSemanticStreamBlockPrepareWall += src.RetainedPayloadSemanticStreamBlockPrepareWall
	dst.RetainedPayloadSemanticStreamBlockCollect += src.RetainedPayloadSemanticStreamBlockCollect
	dst.RetainedPayloadSemanticStreamBlockEncoderSetup += src.RetainedPayloadSemanticStreamBlockEncoderSetup
	dst.RetainedPayloadSemanticStreamBlockRawEncode += src.RetainedPayloadSemanticStreamBlockRawEncode
	dst.RetainedPayloadSemanticStreamBlockStoredEncode += src.RetainedPayloadSemanticStreamBlockStoredEncode
	dst.RetainedPayloadSemanticStreamBlockFinalize += src.RetainedPayloadSemanticStreamBlockFinalize
	dst.RetainedPayloadSemanticStreamTableBuild += src.RetainedPayloadSemanticStreamTableBuild
	dst.RetainedPayloadValueLogPointerize += src.RetainedPayloadValueLogPointerize
	dst.RetainedPayloadValueLogValues += src.RetainedPayloadValueLogValues
	dst.RetainedPayloadValueLogBytes += src.RetainedPayloadValueLogBytes
	dst.RetainedStreamValueLogPointerize += src.RetainedStreamValueLogPointerize
	dst.RetainedStreamValueLogValues += src.RetainedStreamValueLogValues
	dst.RetainedStreamValueLogBytes += src.RetainedStreamValueLogBytes
	dst.ColumnPublishBuildColumnDelta += src.ColumnPublishBuildColumnDelta
	dst.ColumnPublishBuildSystemDelta += src.ColumnPublishBuildSystemDelta
	dst.ColumnPublishCommit += src.ColumnPublishCommit
	dst.ColumnPublishWriteLockWait += src.ColumnPublishWriteLockWait
	dst.ColumnPublishPreflight += src.ColumnPublishPreflight
	dst.ColumnPublishCommandWALAppend += src.ColumnPublishCommandWALAppend
	dst.ColumnPublishOrderedRootApply += src.ColumnPublishOrderedRootApply
	dst.ColumnPublishSystemRootApply += src.ColumnPublishSystemRootApply
	dst.ColumnPublishFinalize += src.ColumnPublishFinalize
	dst.ColumnPublishFinalizePrepareDurability += src.ColumnPublishFinalizePrepareDurability
	dst.ColumnPublishFinalizeCandidateBuild += src.ColumnPublishFinalizeCandidateBuild
	dst.ColumnPublishFinalizeCandidateVisibleBaseClone += src.ColumnPublishFinalizeCandidateVisibleBaseClone
	dst.ColumnPublishFinalizeCandidateInheritedFilter += src.ColumnPublishFinalizeCandidateInheritedFilter
	dst.ColumnPublishFinalizeCandidateFreshCapture += src.ColumnPublishFinalizeCandidateFreshCapture
	dst.ColumnPublishFinalizeCandidateClosureAssemble += src.ColumnPublishFinalizeCandidateClosureAssemble
	dst.ColumnPublishFinalizeCandidateVisibleClone += src.ColumnPublishFinalizeCandidateVisibleClone
	dst.ColumnPublishFinalizeCandidateCOWPrepare += src.ColumnPublishFinalizeCandidateCOWPrepare
	dst.ColumnPublishFinalizeCandidateOther += src.ColumnPublishFinalizeCandidateOther
	dst.ColumnPublishFinalizeCandidateResourceWork.Add(src.ColumnPublishFinalizeCandidateResourceWork)
	dst.ColumnPublishFinalizeCandidateDependencyBytes += src.ColumnPublishFinalizeCandidateDependencyBytes
	dst.ColumnPublishFinalizeCandidateOwnedBytes += src.ColumnPublishFinalizeCandidateOwnedBytes
	if src.ColumnPublishFinalizeAdmissionPendingBytes > dst.ColumnPublishFinalizeAdmissionPendingBytes {
		dst.ColumnPublishFinalizeAdmissionPendingBytes = src.ColumnPublishFinalizeAdmissionPendingBytes
	}
	if src.ColumnPublishFinalizeAdmissionPendingCommits > dst.ColumnPublishFinalizeAdmissionPendingCommits {
		dst.ColumnPublishFinalizeAdmissionPendingCommits = src.ColumnPublishFinalizeAdmissionPendingCommits
	}
	dst.ColumnPublishFinalizeHardAdmissionCount += src.ColumnPublishFinalizeHardAdmissionCount
	dst.ColumnPublishFinalizeEnqueueActivation += src.ColumnPublishFinalizeEnqueueActivation
	dst.ColumnPublishFinalizeAdmissionWait += src.ColumnPublishFinalizeAdmissionWait
	dst.ColumnPublishFinalizeDurabilityWait += src.ColumnPublishFinalizeDurabilityWait
	dst.ColumnPublishPostFinalize += src.ColumnPublishPostFinalize
	dst.ColumnPublishDocumentExtraction += src.ColumnPublishDocumentExtraction
	dst.ColumnPublishValidatedFloat32ProjectionRows += src.ColumnPublishValidatedFloat32ProjectionRows
	dst.ColumnPublishDeclaredColumnEncoding += src.ColumnPublishDeclaredColumnEncoding
	dst.ColumnPublishAssetPreparation += src.ColumnPublishAssetPreparation
	dst.ColumnPublishRowAssetPreparation += src.ColumnPublishRowAssetPreparation
	dst.ColumnPublishTypedColumnPreparation += src.ColumnPublishTypedColumnPreparation
	dst.ColumnPublishTypedColumnDictionaryBuild += src.ColumnPublishTypedColumnDictionaryBuild
	dst.ColumnPublishTypedColumnRowMaterialization += src.ColumnPublishTypedColumnRowMaterialization
	dst.ColumnPublishTypedColumnPartBuild += src.ColumnPublishTypedColumnPartBuild
	dst.ColumnPublishTypedColumnImageBuild += src.ColumnPublishTypedColumnImageBuild
	dst.ColumnPublishDictionaryPreparation += src.ColumnPublishDictionaryPreparation
	dst.ColumnPublishInt64Preparation += src.ColumnPublishInt64Preparation
	dst.ColumnPublishAggregateMetadataPrepare += src.ColumnPublishAggregateMetadataPrepare
	dst.ColumnPublishRowSidecarSharedBuild += src.ColumnPublishRowSidecarSharedBuild
	dst.ColumnPublishAssetAppend += src.ColumnPublishAssetAppend
	dst.ColumnPublishAssetAppendOpen += src.ColumnPublishAssetAppendOpen
	dst.ColumnPublishAssetAppendWrite += src.ColumnPublishAssetAppendWrite
	dst.ColumnPublishAssetAppendClose += src.ColumnPublishAssetAppendClose
	dst.ColumnPublishAssetAppendFileSync += src.ColumnPublishAssetAppendFileSync
	dst.ColumnPublishAssetAppendFileClose += src.ColumnPublishAssetAppendFileClose
	dst.ColumnPublishAssetAppendDirSync += src.ColumnPublishAssetAppendDirSync
	dst.ColumnPublishAssetAppendCleanup += src.ColumnPublishAssetAppendCleanup
	dst.ColumnPublishAssetAppenderCloseCount += src.ColumnPublishAssetAppenderCloseCount
	dst.ColumnPublishAssetAppendFileSyncCount += src.ColumnPublishAssetAppendFileSyncCount
	dst.ColumnPublishAssetSyncEpochCount += src.ColumnPublishAssetSyncEpochCount
	dst.ColumnPublishSharedSegmentAppenderCloseCount += src.ColumnPublishSharedSegmentAppenderCloseCount
	dst.ColumnPublishSharedSegmentAppendFileSyncCount += src.ColumnPublishSharedSegmentAppendFileSyncCount
	dst.ColumnPublishSharedSegmentAppendSyncEpochCount += src.ColumnPublishSharedSegmentAppendSyncEpochCount
	dst.ColumnPublishDirectViewSegmentAppenderCloseCount += src.ColumnPublishDirectViewSegmentAppenderCloseCount
	dst.ColumnPublishDirectViewSegmentAppendFileSyncCount += src.ColumnPublishDirectViewSegmentAppendFileSyncCount
	dst.ColumnPublishDirectViewSegmentAppendSyncEpochCount += src.ColumnPublishDirectViewSegmentAppendSyncEpochCount
	dst.ColumnPublishManifestEncode += src.ColumnPublishManifestEncode
	dst.ColumnPublishAssetClosureValidation += src.ColumnPublishAssetClosureValidation
	dst.ColumnPublishRootDeltaConstruction += src.ColumnPublishRootDeltaConstruction
	dst.ColumnPublishSystemDeltaConstruction += src.ColumnPublishSystemDeltaConstruction
	dst.ColumnPublishRootDeltaMaterialization += src.ColumnPublishRootDeltaMaterialization
	dst.ColumnPublishRows += src.ColumnPublishRows
	dst.ColumnPublishPreparedAssets += src.ColumnPublishPreparedAssets
	dst.ColumnPublishRowAssetBytes += src.ColumnPublishRowAssetBytes
	dst.ColumnPublishRowAssetCount += src.ColumnPublishRowAssetCount
	dst.ColumnPublishTypedColumnBytes += src.ColumnPublishTypedColumnBytes
	dst.ColumnPublishTypedColumnCount += src.ColumnPublishTypedColumnCount
	dst.ColumnPublishDictionaryBytes += src.ColumnPublishDictionaryBytes
	dst.ColumnPublishDictionaryCount += src.ColumnPublishDictionaryCount
	dst.ColumnPublishInt64Bytes += src.ColumnPublishInt64Bytes
	dst.ColumnPublishInt64Count += src.ColumnPublishInt64Count
	dst.ColumnPublishAggregateMetadataBytes += src.ColumnPublishAggregateMetadataBytes
	dst.ColumnPublishAggregateMetadataCount += src.ColumnPublishAggregateMetadataCount
	dst.ColumnPublishSharedAppendBytes += src.ColumnPublishSharedAppendBytes
	dst.ColumnPublishSharedAppendCount += src.ColumnPublishSharedAppendCount
	dst.ColumnPublishSharedSegmentAppendBytes += src.ColumnPublishSharedSegmentAppendBytes
	dst.ColumnPublishSharedSegmentAppendCount += src.ColumnPublishSharedSegmentAppendCount
	dst.ColumnPublishDirectViewSegmentAppendBytes += src.ColumnPublishDirectViewSegmentAppendBytes
	dst.ColumnPublishDirectViewSegmentAppendCount += src.ColumnPublishDirectViewSegmentAppendCount
	dst.ColumnPublishRequiredAssetBytes += src.ColumnPublishRequiredAssetBytes
	dst.ColumnPublishManifestBytes += src.ColumnPublishManifestBytes
	dst.ColumnPublishManifestMutationRecords += src.ColumnPublishManifestMutationRecords
	dst.ColumnPublishManifestMutationBytes += src.ColumnPublishManifestMutationBytes
	dst.UniqueIndexPreflight += src.UniqueIndexPreflight
	dst.TemplateRunBuild += src.TemplateRunBuild
	dst.PrimaryRunBuild += src.PrimaryRunBuild
	dst.IndexStateRunBuild += src.IndexStateRunBuild
	dst.SecondaryRunBuild += src.SecondaryRunBuild
	dst.SourceReplacementPlan += src.SourceReplacementPlan
	dst.Publish += src.Publish
	dst.SecondaryEntries += src.SecondaryEntries
	dst.SecondaryKeyBytes += src.SecondaryKeyBytes
	dst.SecondarySortedRuns += src.SecondarySortedRuns
	dst.SecondaryUnsortedRuns += src.SecondaryUnsortedRuns
	for _, run := range src.SecondaryRuns {
		merged := false
		for i := range dst.SecondaryRuns {
			if dst.SecondaryRuns[i].IndexName == run.IndexName {
				dst.SecondaryRuns[i].Entries += run.Entries
				dst.SecondaryRuns[i].KeyBytes += run.KeyBytes
				dst.SecondaryRuns[i].AlreadySorted = dst.SecondaryRuns[i].AlreadySorted && run.AlreadySorted
				dst.SecondaryRuns[i].Build += run.Build
				merged = true
				break
			}
		}
		if !merged {
			dst.SecondaryRuns = append(dst.SecondaryRuns, run)
		}
	}
}
