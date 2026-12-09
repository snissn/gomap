package collections

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sort"
	"sync/atomic"
	"time"
	"unsafe"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/commitlog"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
)

var ErrPreparedInsertIneligible = errors.New("collections: prepared insert ineligible")

// ErrPreparedInsertResourceLimit identifies a size, structural, or admission
// precondition limit (including pending buffered collection writes that must
// drain before a prepared commit). It is distinct from ineligibility so callers
// cannot accidentally retry a rejected batch through ordinary InsertBatch; when
// returned due to buffered writes, callers must drain buffered writes and
// prepare again rather than shrinking the batch.
var ErrPreparedInsertResourceLimit = errors.New("collections: prepared insert resource limit")

// wrapPreparedOrderedRootLimitError classifies pre-WAL ordered-root
// materialization and point-profile limit rejections as
// ErrPreparedInsertResourceLimit. Post-WAL failures (assigned LSN, accepted
// publication, or ambiguous commit) are never reclassified.
func wrapPreparedOrderedRootLimitError(intent *backenddb.CommandWALIntent, err error) error {
	if err == nil || errors.Is(err, ErrPreparedInsertResourceLimit) {
		return err
	}
	if intent != nil && intent.AssignedLSN() != 0 {
		return err
	}
	if backenddb.CommitPublicationAccepted(err) || errors.Is(err, ErrCommitAmbiguous) {
		return err
	}
	if errors.Is(err, backenddb.ErrOrderedRootDeltaMaterializationLimit) ||
		errors.Is(err, backenddb.ErrPreparedRootPointProfileLimit) {
		return fmt.Errorf("%w: ordered root delta: %v", ErrPreparedInsertResourceLimit, err)
	}
	return err
}

const preparedInsertMaxRows = 256 << 10
const preparedInsertMaxDocumentBytes = 128 << 10

// A prepared primary key must fit both a leaf entry and two separators in a
// 4 KiB internal page. The latter gives cold publication a finite page-output
// bound before the command WAL frame is appended.
const preparedInsertMaxIDBytes = 1024
const preparedInsertMaxScalarColumns = 5

// Catalog validation permits longer paths and asset namespaces. Bound their
// retained schema references before copying the prepared token's metadata.
const preparedInsertMaxSchemaPathBytes = 1024
const preparedInsertMaxAssetNamespaceBytes = 512
const preparedInsertMaxRootDescriptors = 4096
const preparedInsertMaxRootDescriptorBytes = 1 << 20
const preparedInsertMaxDescriptorRootIDs = 4096
const preparedInsertMaxManifestRecords = 4096
const preparedInsertMaxManifestBytes = 1 << 20
const preparedInsertMaxAggregateMetadata = 3
const preparedInsertMaxAggregatePredicates = 3
const preparedInsertMaxAggregatePredicateValues = 4
const preparedInsertMaxAggregateConfigBytes = 8 << 10

// The stable schema copy allocates only bounded column/sort/aggregate slices
// and optional config structs; catalog strings remain shared immutable data.
const preparedInsertSchemaCopyReserveBytes = 32 << 10

// PreparedInsertBatch owns its input slices until Commit or Abandon. The caller
// must not mutate or reuse IDs and documents after handing them to Prepare.
// For byte accounting, callers must transfer complete, non-aliased backing
// allocations: cap must describe each whole underlying ID/document allocation,
// and unused outer-slice slots must not retain other buffers. A full-sliced
// view into a larger allocation does not meet that ownership contract.
// It owns no durable identity or asset; only Commit may publish the batch.
type PreparedInsertBatch struct {
	mode               prepRowInsertMode
	collection         *Collection
	nativeTxn          *NativeJSONTxn
	meta               CollectionMeta
	ids, documents     [][]byte
	entries            []noIndexBatchEntry
	retained           columnRetainedPayloadStorageDocuments
	typedBatch         *typedColumnAdapterPreparedBatch
	preparedTypedImage *preparedTypedColumnPartImage
	walPayload         []byte
	walPayloadLease    *commandWALPayloadBufLease
	walDurability      backenddb.DurabilityMode
	prepareElapsed     time.Duration
	ownedBytes         int64
	commitReserve      int64
	materializeReserve int64
	state              atomic.Uint32
}

// Capture only stable schema. Manifest progress grows with committed parts and
// is re-read at publication; copying it into every queued batch would make
// pipeline-owned memory grow with the database rather than the batch.
func preparedInsertSchemaMeta(meta CollectionMeta) CollectionMeta {
	if meta.Options.ColumnStore != nil {
		cfg := *meta.Options.ColumnStore
		cfg.ActiveManifest = nil
		cfg.RecoveryAuthoritativeManifest = nil
		cfg.RecoveryAuthoritativeAppliedCommandLSN = 0
		cfg.PhysicalMutationParts = 0
		meta.Options.ColumnStore = &cfg
	}
	return copyCollectionMeta(meta)
}

func preparedInsertInputBytes(ids, documents [][]byte) int64 {
	const maxInt64 = int64(^uint64(0) >> 1)
	outerCapacity := int64(cap(ids)) + int64(cap(documents))
	if outerCapacity > maxInt64/int64(unsafe.Sizeof([]byte{})) {
		return maxInt64
	}
	bytes := outerCapacity * int64(unsafe.Sizeof([]byte{}))
	for i := range ids {
		bytes = saturatingAddNonNegativeInt64(bytes, int64(cap(ids[i])))
		bytes = saturatingAddNonNegativeInt64(bytes, int64(cap(documents[i])))
	}
	return bytes
}

func preparedInsertUnusedOuterSlotsEmpty(ids, documents [][]byte) bool {
	for _, id := range ids[len(ids):cap(ids)] {
		if id != nil {
			return false
		}
	}
	for _, document := range documents[len(documents):cap(documents)] {
		if document != nil {
			return false
		}
	}
	return true
}

// The retained semantic encoder can hold token/path scratch and compressed
// output at the same time. Reserve generous headroom before entering it, then
// charge the actual retained backing after preparation. This is an admission
// bound, not a prediction of the encoded size.
// The eligible typed prebuild borrows declared strings. Its distinct string
// count is at most rows * columns. Four KiB per distinct value covers the
// temporary and final dictionary maps (including old/new map growth), value
// slices, sorted copy, and recode vector. The per-cell term covers fixed batch
// vectors and nullable bitmaps; the fixed term covers schema/maps. This credit
// is held only during preparation, before the token is returned.
func preparedTypedScalarPrepareReserve(rows, columns int) int64 {
	cells := preparedInsertMul(int64(rows), int64(columns))
	return saturatingAddNonNegativeInt64(preparedInsertMul(4224, cells), 8<<20)
}

// These disjoint allowances stay live together during an ordered commit:
// result IDs, command WAL, primary/semantic runs and pointerization; ordered
// root materialization; typed part and compressed image; row asset; fused row
// sidecars; and bounded catalog/manifest cloning. The prepared backing is
// charged separately. N <= 16K, C <= 5, and the row/column image codecs are
// restricted by preparation eligibility. The caller adds the separate fixed
// publisher allowance before it returns the prepared token.
type preparedInsertCommitBudget struct {
	materialization int64
	total           int64
}

func preparedInsertCommitReserveBytes(publishedBytes, keyBytes, typedDictionaryStringBytes, rowAssetStringBytes, aggregateGroupBytes int64, rows, columns, typedColumns, granules int) preparedInsertCommitBudget {
	n := int64(rows)
	c := int64(columns)
	tc := int64(typedColumns)
	g := int64(granules)
	// The two root allowances are separate: passing the whole commit credit to
	// the materializer would let it consume credit needed by the asset builders.
	materialization := preparedInsertMul(3, publishedBytes)
	materialization = saturatingAddNonNegativeInt64(materialization, preparedInsertMul(1024, n))
	materialization = saturatingAddNonNegativeInt64(materialization, 8<<20)
	// The command payload can coexist with old and replacement V2 frame
	// scratch (three source-sized copies). Result IDs, pointerized run keys and
	// inline values can add another three source-sized copies. The per-row
	// allowance covers both pooled AppendOnly entry arrays, pointerization
	// headers/ref slices, command-document headers and sort metadata.
	walAndRuns := preparedInsertMul(6, publishedBytes)
	walAndRuns = saturatingAddNonNegativeInt64(walAndRuns, preparedInsertMul(2048, n))
	walAndRuns = saturatingAddNonNegativeInt64(walAndRuns, 8<<20)
	// BuildColumnPart retains coded blocks, locators, marks and dictionaries;
	// BuildColumnPartImage retains sections, a final image, and ZSTD workspace.
	typed := int64(0)
	if typedColumns > 0 {
		typed = preparedInsertMul(12, typedDictionaryStringBytes)
		typed = saturatingAddNonNegativeInt64(typed, preparedInsertMul(1024, preparedInsertMul(n, tc)))
		typed = saturatingAddNonNegativeInt64(typed, preparedInsertMul(4096, preparedInsertMul(g, tc+1)))
		typed = saturatingAddNonNegativeInt64(typed, 64<<20)
	}
	// bytes.Buffer may hold old and replacement backing while encoding the
	// row asset; scalar strings borrow the prepared declared-row backing.
	// A row-owned string is serialized once per row. Distinct interned string
	// backing can be much smaller when many rows repeat the same value.
	rowAsset := preparedInsertMul(3, saturatingAddNonNegativeInt64(keyBytes, rowAssetStringBytes))
	rowAsset = saturatingAddNonNegativeInt64(rowAsset, preparedInsertMul(384, preparedInsertMul(n, c)))
	rowAsset = saturatingAddNonNegativeInt64(rowAsset, 1<<20)
	// Dictionary-code, int64, and at most three aggregate sidecar builders and
	// their encoded assets coexist with the row and typed outputs.
	sidecars := preparedInsertMul(1024, preparedInsertMul(n, c+3))
	// Aggregate entry sets can serialize a group again in each granule. Charge
	// the per-row source lengths across all specs and row-owned dictionaries.
	sidecarStringBytes := saturatingAddNonNegativeInt64(rowAssetStringBytes, aggregateGroupBytes)
	sidecars = saturatingAddNonNegativeInt64(sidecars, preparedInsertMul(6, sidecarStringBytes))
	sidecars = saturatingAddNonNegativeInt64(sidecars, 16<<20)
	// Pre-WAL gates cap the existing manifest and root-descriptor inputs at
	// 4096 records and 1 MiB inline bytes each.
	catalog := int64(16 << 20)
	total := materialization
	for _, allowance := range []int64{walAndRuns, typed, rowAsset, sidecars, catalog} {
		total = saturatingAddNonNegativeInt64(total, allowance)
	}
	return preparedInsertCommitBudget{materialization: materialization, total: total}
}

// A string interned once in declared rows can appear in several column
// dictionaries. The image serializes each column dictionary independently, so
// charge per-column dictionary keys before Commit rather than the unique
// interned backing size.
func preparedTypedDictionaryStringBytes(prepared *typedColumnAdapterPreparedBatch) int64 {
	if prepared == nil {
		return 0
	}
	var total int64
	for _, column := range prepared.Columns {
		for value := range column.Dictionary {
			total = saturatingAddNonNegativeInt64(total, int64(len(value)))
		}
	}
	return total
}

// These source totals are read from the prepared declared rows without cloning
// their strings. Each aggregate entry represents at least one source row, so
// the sum of all encoded group-string lengths is no greater than the per-row
// total for that aggregate, including typed-granule entry sets.
func preparedInsertRepeatedStringBytes(cfg ColumnStoreConfig, rows []columnDeclaredRow) (rowAsset, aggregateGroups int64) {
	for _, row := range rows {
		if row.Deleted || len(row.Values) != len(cfg.Columns) {
			continue
		}
		for colIdx, col := range cfg.Columns {
			value := row.Values[colIdx]
			if col.ValueType != ColumnStoreValueString || !value.Present || value.Null {
				continue
			}
			if columnStoreColumnIsTypedRowAsset(col) {
				rowAsset = saturatingAddNonNegativeInt64(rowAsset, int64(len(value.String)+len(value.StringBytes)))
			}
			for _, aggregate := range cfg.AggregateMetadata {
				if aggregate.GroupColumn == col.Name {
					aggregateGroups = saturatingAddNonNegativeInt64(aggregateGroups, int64(len(value.String)+len(value.StringBytes)))
				}
			}
		}
	}
	return rowAsset, aggregateGroups
}

func preparedInsertMul(a, b int64) int64 {
	const maxInt64 = int64(^uint64(0) >> 1)
	if a < 0 || b < 0 || b != 0 && a > maxInt64/b {
		return maxInt64
	}
	return a * b
}

func preparedInsertBoundedScalarColumns(columns []ColumnStoreColumn) bool {
	if len(columns) == 0 || len(columns) > preparedInsertMaxScalarColumns {
		return false
	}
	for _, column := range columns {
		// Other scalar types take the full-batch declared-row extractor before
		// the bounded semantic cursor runs. Keep them on ordinary InsertBatch.
		if column.Path == "" || len(column.Path) > preparedInsertMaxSchemaPathBytes ||
			!columnDeclaredJSONParserValueSupported(column.ValueType) {
			return false
		}
		switch column.ValueType {
		case ColumnStoreValueInt64, ColumnStoreValueString:
		default:
			return false
		}
	}
	return true
}

func preparedInsertBoundedAggregateMetadata(cfg ColumnStoreConfig) bool {
	if len(cfg.AggregateMetadata) > preparedInsertMaxAggregateMetadata {
		return false
	}
	configBytes := 0
	for _, aggregate := range cfg.AggregateMetadata {
		switch aggregate.Kind {
		case ColumnAggregateCount, ColumnAggregateGroupHourCount, ColumnAggregateMin:
		default:
			return false
		}
		if len(aggregate.Predicates) > preparedInsertMaxAggregatePredicates {
			return false
		}
		configBytes += len(aggregate.Name) + len(aggregate.Column) + len(aggregate.GroupColumn) + len(aggregate.Kind)
		for _, predicate := range aggregate.Predicates {
			if len(predicate.Values) > preparedInsertMaxAggregatePredicateValues {
				return false
			}
			configBytes += len(predicate.Column) + len(predicate.Kind) + len(predicate.Value)
			for _, value := range predicate.Values {
				configBytes += len(value)
			}
		}
		if configBytes > preparedInsertMaxAggregateConfigBytes {
			return false
		}
		if _, ok, err := newColumnAggregateMetadataBuildSpec(cfg, aggregate); err != nil || !ok {
			return false
		}
	}
	return true
}

func preparedSemanticStreamBackingBytes(table memtable.Table) (int64, error) {
	if table == nil {
		return 0, fmt.Errorf("%w: missing semantic-stream blocks", ErrPreparedInsertIneligible)
	}
	// The semantic-stream builder uses an append-only table with stolen, unique
	// encoded block buffers. Size() reports logical payload, not retained backing.
	appendOnly, ok := table.(*memtable.AppendOnly)
	if !ok {
		return 0, fmt.Errorf("%w: unsupported semantic-stream block table", ErrPreparedInsertIneligible)
	}
	return appendOnly.EntryBackingBytes() + appendOnly.EntryBufferCapacityBytes() + int64(appendOnly.Len())*256, nil // index/map overhead
}

func preparedDeclaredBackingBytes(rows []columnDeclaredRow, stringBackingBytes int64) int64 {
	owned := int64(cap(rows))*int64(unsafe.Sizeof(columnDeclaredRow{})) + stringBackingBytes
	for i := range rows {
		owned += int64(cap(rows[i].ID))
		owned += int64(cap(rows[i].Values)) * int64(unsafe.Sizeof(columnDeclaredValue{}))
		for j := range rows[i].Values {
			v := &rows[i].Values[j]
			owned += int64(cap(v.Float32Vector)*4 + cap(v.DenseNumericVector) +
				cap(v.Uint32List)*4 + cap(v.AdjacencyList)*4 + cap(v.Bytes) + cap(v.StringBytes))
		}
	}
	return owned
}

// The typed batch borrows strings already owned by declaredRows. Charge its
// separate vectors, schema slices and map buckets without counting those
// strings a second time. Map bucket accounting remains conservative rather
// than an exact runtime capacity measurement.
func preparedTypedBatchBackingBytes(prepared *typedColumnAdapterPreparedBatch) int64 {
	if prepared == nil {
		return 0
	}
	const mapEntryCharge = 256
	owned := int64(cap(prepared.Columns))*int64(unsafe.Sizeof(typedColumnAdapterColumn{})) +
		int64(cap(prepared.Options.Fields))*int64(unsafe.Sizeof(TypedStorageField{})) +
		int64(cap(prepared.Options.SortKey))*int64(unsafe.Sizeof(ColumnSortKey{}))
	var chargedInt64s int64
	for _, values := range prepared.Batch.Columns {
		chargedInt64s += int64(cap(values))
		owned += int64(cap(values))*8 + mapEntryCharge
	}
	if prepared.pooledInt64Holder != nil {
		if tail := int64(cap(prepared.pooledInt64Holder.buf)) - chargedInt64s; tail > 0 {
			owned += tail * 8
		}
	}
	var chargedBools int64
	for _, values := range prepared.Batch.Nulls {
		chargedBools += int64(cap(values))
		owned += int64(cap(values)) + mapEntryCharge
	}
	for _, values := range prepared.Batch.Defaults {
		chargedBools += int64(cap(values))
		owned += int64(cap(values)) + mapEntryCharge
	}
	if prepared.pooledBoolHolder != nil {
		if tail := int64(cap(prepared.pooledBoolHolder.buf)) - chargedBools; tail > 0 {
			owned += tail
		}
	}
	for _, column := range prepared.Columns {
		owned += int64(len(column.Dictionary)+len(column.ReverseDictionary))*mapEntryCharge +
			int64(cap(column.DictionaryValuesByCode))*int64(unsafe.Sizeof(""))
	}
	owned += int64(len(prepared.Options.DictionaryModes)) * mapEntryCharge
	return owned
}

// PrepareInsertBatchOwned prepares the no-index JSON semantic-stream path.
// maxOwnedBytes limits the retained request plus source-derived preparation,
// commit, WAL, and ordered-publication credit. Fixed reserves reject large
// requests before their covered allocations, and retained capacities are
// checked after encoding. The result is an admission bound for request-owned
// memory rather than heap or process-RSS telemetry. Callers may use ordinary
// InsertBatch only on configuration ineligibility; resource-limit errors must
// fail closed in bounded callers.
func (c *Collection) PrepareInsertBatchOwned(ids, documents [][]byte, maxOwnedBytes int64) (*PreparedInsertBatch, error) {
	if c.RLSEnabled() {
		return nil, ErrRLSMissingPrincipal
	}
	if c == nil {
		return nil, errCollectionNil
	}
	if c.nativeJSON != nil {
		return c.prepareNativeInsertBatchOwned(ids, documents, maxOwnedBytes)
	}
	if c.db == nil {
		return nil, errCollectionDBNil
	}
	if len(ids) != len(documents) {
		return nil, errors.New("collections: caller-provided batch ids length mismatch")
	}
	if len(ids) == 0 {
		return nil, fmt.Errorf("%w: empty batch or byte limit", ErrPreparedInsertIneligible)
	}
	for _, id := range ids {
		if len(id) == 0 {
			return nil, errors.New("collections: document id cannot be empty")
		}
	}
	unlockSchema := c.lockCollectionSchemaRead()
	defer unlockSchema()
	if err := c.ensureWriteDomainOpen(); err != nil {
		return nil, err
	}
	// The catalog is immutable and its pointer is guarded by catalogMu.
	// Preparation needs only schema; Commit binds it to the current root and
	// checks conflicts before WAL. Avoid snapshot pins and catalog/root reads
	// before the request's publication budget is admitted.
	c.catalogMu.RLock()
	catalog := c.catalog
	c.catalogMu.RUnlock()
	if catalog == nil {
		return nil, fmt.Errorf("%w: collection catalog is not cached", ErrPreparedInsertResourceLimit)
	}
	meta := catalog.meta
	if prepHybridIsEligibleMeta(meta) {
		return c.prepHybridPrepareInsertBatchOwned(meta, ids, documents, maxOwnedBytes)
	}
	if prepRowIsEligibleMeta(meta) {
		return c.prepRowPrepareInsertBatchOwned(meta, ids, documents, maxOwnedBytes)
	}
	if err := validatePreparedInsert(meta, ids, documents, maxOwnedBytes); err != nil {
		return nil, err
	}
	cfg := meta.Options.ColumnStore
	inputBytes := preparedInsertInputBytes(ids, documents)
	// The semantic builder subtracts this same batch allowance before dividing
	// credit among block workers. Check it before allocating entries or ordered
	// headers: 48 B/row for entries, 72 B/row for three [][]byte headers, and
	// 8 B/row plus 1 MiB for bounded batch tables and worker bookkeeping.
	batchHeaderCredit := saturatingAddNonNegativeInt64(inputBytes, preparedInsertMul(preparedSemanticStreamBatchHeaderBytesPerRow, int64(len(ids))))
	batchHeaderCredit = saturatingAddNonNegativeInt64(batchHeaderCredit, preparedSemanticStreamBatchReserveBytes)
	if batchHeaderCredit >= maxOwnedBytes {
		return nil, fmt.Errorf("%w: batch header credit %d leaves no retained block credit under %d", ErrPreparedInsertResourceLimit, batchHeaderCredit, maxOwnedBytes)
	}
	if err := c.requireColumnStoreCommandWAL(meta, nil); err != nil {
		return nil, err
	}
	if err := requireColumnStoreWriteOperationSupported(meta, ColumnPublishOperationInsert); err != nil {
		return nil, err
	}
	entries := make([]noIndexBatchEntry, len(ids))
	for i := range ids {
		entries[i] = noIndexBatchEntry{id: ids[i], document: documents[i]}
	}
	sort.Slice(entries, func(i, j int) bool { return bytes.Compare(entries[i].id, entries[j].id) < 0 })
	for i := 1; i < len(entries); i++ {
		if bytes.Equal(entries[i-1].id, entries[i].id) {
			return nil, ErrDuplicateDocumentID
		}
	}
	orderedIDs, orderedDocs := make([][]byte, len(entries)), make([][]byte, len(entries))
	for i := range entries {
		orderedIDs[i], orderedDocs[i] = entries[i].id, entries[i].document
	}
	start := time.Now()
	type preparedWALResult struct {
		payload    []byte
		lease      *commandWALPayloadBufLease
		durability backenddb.DurabilityMode
		err        error
	}
	var walDone chan preparedWALResult
	semanticMaxOwned := maxOwnedBytes
	if c.db != nil && c.db.CommandWALEnabled() {
		walReserveBytes := saturatingAddNonNegativeInt64(inputBytes, int64(len(orderedIDs))*64+4096)
		if walReserveBytes < maxOwnedBytes/2 {
			semanticMaxOwned = maxOwnedBytes - walReserveBytes
			walDurability := c.db.DurabilityMode()
			walName := meta.Name
			walDone = make(chan preparedWALResult, 1)
			go func() {
				docs := collectionDocumentsFromNoIndexEntries(entries)
				lease := acquireCommandWALPayloadBuf()
				var payload []byte
				var encodeErr error
				if walDurability == backenddb.DurabilityDurable {
					payload, encodeErr = commitlog.EncodeCollectionInsertBatchByIDPayloadCompressedTo(lease.buf[:0], walName, docs)
				} else {
					payload, encodeErr = commitlog.EncodeCollectionInsertBatchByIDPayloadTo(lease.buf[:0], walName, docs)
				}
				if encodeErr != nil {
					releaseCommandWALPayloadBuf(lease)
					lease = nil
				} else {
					lease.buf = payload
				}
				walDone <- preparedWALResult{payload: payload, lease: lease, durability: walDurability, err: encodeErr}
			}()
		}
	}
	waitWAL := func() preparedWALResult {
		if walDone == nil {
			return preparedWALResult{}
		}
		res := <-walDone
		walDone = nil
		return res
	}
	defer func() {
		res := waitWAL()
		releaseCommandWALPayloadBuf(res.lease)
	}()
	retained, err := prepareColumnRetainedSemanticStreamV1StorageDocumentsWithIDsBudgetAndAllocator(*cfg, orderedIDs, orderedDocs, semanticMaxOwned, c.semanticStreamBlockIDAllocator(nil, nil))
	if err != nil {
		res := waitWAL()
		releaseCommandWALPayloadBuf(res.lease)
		return nil, err
	}
	// Count every retained owner before the typed builder allocates its batch and
	// transient dictionaries. The semantic builder has finished, so its scratch
	// credit can be reused, while these retained buffers remain live.
	var retainedDocumentBytes int64
	for _, document := range retained.documents {
		retainedDocumentBytes = saturatingAddNonNegativeInt64(retainedDocumentBytes, int64(cap(document)))
	}
	ownedBeforeTyped := inputBytes + int64(cap(entries))*int64(unsafe.Sizeof(noIndexBatchEntry{})) +
		int64(cap(orderedIDs)+cap(orderedDocs)+cap(retained.documents))*int64(unsafe.Sizeof([]byte{})) +
		preparedDeclaredBackingBytes(retained.declaredRows, retained.declaredStringBackingBytes) +
		preparedDeclaredValueSlabTailBytes(retained.declaredValueSlabs)
	ownedBeforeTyped = saturatingAddNonNegativeInt64(ownedBeforeTyped, retainedDocumentBytes)
	semanticBytes, err := preparedSemanticStreamBackingBytes(retained.semanticStreamBlocks)
	if err != nil {
		if retained.semanticStreamBlocks != nil {
			resetCollectionRunTable(retained.semanticStreamBlocks)
		}
		return nil, err
	}
	ownedBeforeTyped = saturatingAddNonNegativeInt64(ownedBeforeTyped, semanticBytes)
	if columnStoreHasTypedColumnPartOwners(*cfg) &&
		(ownedBeforeTyped > maxOwnedBytes || preparedTypedScalarPrepareReserve(len(ids), len(cfg.Columns)) > maxOwnedBytes-ownedBeforeTyped) {
		if retained.semanticStreamBlocks != nil {
			resetCollectionRunTable(retained.semanticStreamBlocks)
		}
		return nil, fmt.Errorf("%w: typed preparation exceeds request credit", ErrPreparedInsertResourceLimit)
	}
	var typedBatch *typedColumnAdapterPreparedBatch
	typedBatchOwned := false
	defer func() {
		if !typedBatchOwned {
			typedBatch.release()
		}
	}()
	if columnStoreHasTypedColumnPartOwners(*cfg) {
		typedBatch, err = prepareTypedColumnPartBatchFromSource(*cfg, 0, newTypedColumnDeclaredRowSource(cfg.Columns, retained.declaredRows))
		if err != nil {
			if retained.semanticStreamBlocks != nil {
				resetCollectionRunTable(retained.semanticStreamBlocks)
			}
			return nil, err
		}
		if preparedTypedBatchHasZSTDGranule(typedBatch) {
			if retained.semanticStreamBlocks != nil {
				resetCollectionRunTable(retained.semanticStreamBlocks)
			}
			return nil, fmt.Errorf("%w: ZSTD typed granules are outside prepared insert eligibility", ErrPreparedInsertIneligible)
		}
	}
	var preparedTypedImage *preparedTypedColumnPartImage
	if typedBatch != nil && ownedBeforeTyped <= maxOwnedBytes && preparedTypedBatchBackingBytes(typedBatch) <= (maxOwnedBytes-ownedBeforeTyped)/2 {
		preparedTypedImage, err = prepareTypedColumnPartImageFromPreparedBatch(typedBatch)
		if err != nil {
			if retained.semanticStreamBlocks != nil {
				resetCollectionRunTable(retained.semanticStreamBlocks)
			}
			return nil, err
		}
	}
	// Charge backing capacities, including the semantic block arena. The caller
	// controls the size of the one batch admitted to this preparation path.
	ownedBytes := saturatingAddNonNegativeInt64(ownedBeforeTyped, preparedTypedBatchBackingBytes(typedBatch))
	ownedBytes = saturatingAddNonNegativeInt64(ownedBytes, preparedInsertSchemaCopyReserveBytes)
	var keyBytes int64
	for _, id := range ids {
		keyBytes += int64(len(id))
	}
	typedColumns, granules := 0, 0
	if typedBatch != nil {
		typedColumns = len(typedBatch.Columns) + 1 // include the primary ID
		rowsPerGranule := typedBatch.Options.RowsPerGranule
		if rowsPerGranule == 0 {
			rowsPerGranule = typedColumnDefaultRowsPerGranule()
		}
		if adaptive := typedBatch.Options.AdaptiveMarkSizing; adaptive.Enabled {
			rowsPerGranule = adaptive.MinRows
		}
		if rowsPerGranule < 1 {
			rowsPerGranule = 1
		}
		granules = (len(ids) + rowsPerGranule - 1) / rowsPerGranule
	}
	publishedBytes := saturatingAddNonNegativeInt64(inputBytes, retainedDocumentBytes)
	publishedBytes = saturatingAddNonNegativeInt64(publishedBytes, semanticBytes)
	rowAssetStringBytes, aggregateGroupBytes := preparedInsertRepeatedStringBytes(*cfg, retained.declaredRows)
	commitBudget := preparedInsertCommitReserveBytes(publishedBytes, keyBytes, preparedTypedDictionaryStringBytes(typedBatch), rowAssetStringBytes, aggregateGroupBytes,
		len(ids), len(cfg.Columns), typedColumns, granules)
	commitBudget.total = saturatingAddNonNegativeInt64(commitBudget.total, preparedInsertPublisherReserveBytes())
	walRes := waitWAL()
	if walRes.err != nil {
		if retained.semanticStreamBlocks != nil {
			resetCollectionRunTable(retained.semanticStreamBlocks)
		}
		return nil, walRes.err
	}
	var walPayload []byte
	var walPayloadLease *commandWALPayloadBufLease
	var walDurability backenddb.DurabilityMode
	if walPayloadBytes := int64(cap(walRes.payload)); walPayloadBytes > 0 {
		candidateOwned := saturatingAddNonNegativeInt64(ownedBytes, walPayloadBytes)
		if candidateOwned <= maxOwnedBytes && commitBudget.total <= maxOwnedBytes-candidateOwned {
			ownedBytes = candidateOwned
			walPayload = walRes.payload
			walPayloadLease = walRes.lease
			walDurability = walRes.durability
		} else {
			releaseCommandWALPayloadBuf(walRes.lease)
		}
	} else {
		releaseCommandWALPayloadBuf(walRes.lease)
	}
	if imgBytes := preparedTypedImage.estimatedBytes(); imgBytes > 0 {
		candidateOwned := saturatingAddNonNegativeInt64(ownedBytes, imgBytes)
		if candidateOwned <= maxOwnedBytes && commitBudget.total <= maxOwnedBytes-candidateOwned {
			ownedBytes = candidateOwned
		} else {
			preparedTypedImage = nil
		}
	}
	if ownedBytes > maxOwnedBytes || commitBudget.total > maxOwnedBytes-ownedBytes {
		releaseCommandWALPayloadBuf(walPayloadLease)
		if retained.semanticStreamBlocks != nil {
			resetCollectionRunTable(retained.semanticStreamBlocks)
		}
		return nil, fmt.Errorf("%w: prepared bytes %d plus commit reserve %d exceed %d", ErrPreparedInsertResourceLimit, ownedBytes, commitBudget.total, maxOwnedBytes)
	}
	typedBatchOwned = true
	return &PreparedInsertBatch{collection: c, meta: preparedInsertSchemaMeta(meta), ids: ids, documents: documents,
		entries: entries, retained: retained, typedBatch: typedBatch, preparedTypedImage: preparedTypedImage, walPayload: walPayload, walPayloadLease: walPayloadLease, walDurability: walDurability,
		prepareElapsed: time.Since(start), ownedBytes: ownedBytes, commitReserve: commitBudget.total,
		materializeReserve: commitBudget.materialization}, nil
}

// Shared eligibility and input gates precede either engine's preparation.
func validatePreparedInsert(meta CollectionMeta, ids, documents [][]byte, maxOwnedBytes int64) error {
	cfg := meta.Options.ColumnStore
	if cfg == nil || !cfg.Enabled || normalizedDocumentFormat(meta.Options.DocumentFormat) != DocumentFormatJSON ||
		len(meta.Indexes) != 0 || len(meta.TextIndexes) != 0 || len(meta.VectorIndexes) != 0 ||
		cfg.RetainedPayload != ColumnRetainedPayloadNonColumn ||
		columnRetainedPayloadEffectiveEncoding(cfg) != ColumnRetainedPayloadEncodingSemanticStreamV1 {
		return fmt.Errorf("%w: requires no-index JSON semantic-stream column store", ErrPreparedInsertIneligible)
	}
	if !preparedInsertBoundedScalarColumns(cfg.Columns) {
		return fmt.Errorf("%w: prepared declared-row cursor supports one to %d Int64/String column paths of at most %d bytes", ErrPreparedInsertIneligible, preparedInsertMaxScalarColumns, preparedInsertMaxSchemaPathBytes)
	}
	if cfg.AssetManager == nil || len(cfg.AssetManager.Namespace) > preparedInsertMaxAssetNamespaceBytes {
		return fmt.Errorf("%w: column asset namespace exceeds %d bytes", ErrPreparedInsertIneligible, preparedInsertMaxAssetNamespaceBytes)
	}
	// Restrict metadata fanout and spec shape before preparation. The scalar
	// JSONBench target declares three supported aggregate specs even when timed
	// queries opt out of using them.
	if !preparedInsertBoundedAggregateMetadata(*cfg) {
		return fmt.Errorf("%w: aggregate metadata is outside prepared insert eligibility", ErrPreparedInsertIneligible)
	}
	if maxOwnedBytes <= 0 {
		return fmt.Errorf("%w: byte limit %d", ErrPreparedInsertResourceLimit, maxOwnedBytes)
	}
	if len(ids) > preparedInsertMaxRows {
		return fmt.Errorf("%w: batch has %d rows, maximum %d", ErrPreparedInsertResourceLimit, len(ids), preparedInsertMaxRows)
	}
	for _, id := range ids {
		if len(id) > preparedInsertMaxIDBytes {
			return fmt.Errorf("%w: document ID has %d bytes, maximum %d", ErrPreparedInsertResourceLimit, len(id), preparedInsertMaxIDBytes)
		}
	}
	for _, document := range documents {
		if len(document) > preparedInsertMaxDocumentBytes {
			return fmt.Errorf("%w: document has %d bytes, maximum %d", ErrPreparedInsertResourceLimit, len(document), preparedInsertMaxDocumentBytes)
		}
	}
	inputBytes := preparedInsertInputBytes(ids, documents)
	if inputBytes > maxOwnedBytes {
		return fmt.Errorf("%w: input bytes %d exceed %d", ErrPreparedInsertResourceLimit, inputBytes, maxOwnedBytes)
	}
	if !preparedInsertUnusedOuterSlotsEmpty(ids, documents) {
		return fmt.Errorf("%w: unused outer-slice slots retain uncharged buffers", ErrPreparedInsertResourceLimit)
	}
	return nil
}

func (p *PreparedInsertBatch) OwnedBytes() int64 {
	if p == nil {
		return 0
	}
	return p.ownedBytes
}

// ReservedBytes includes retained preparation backing and conservative commit
// and publication credit admitted against maxOwnedBytes. It is an admission
// bound for request-owned memory, not measured heap or process RSS.
func (p *PreparedInsertBatch) ReservedBytes() int64 {
	if p == nil {
		return 0
	}
	return p.ownedBytes + p.commitReserve
}

func (p *PreparedInsertBatch) release() {
	if p.nativeTxn != nil {
		_ = p.nativeTxn.Close()
		p.nativeTxn = nil
	}
	if p.retained.semanticStreamBlocks != nil {
		resetCollectionRunTable(p.retained.semanticStreamBlocks)
	}
	if len(p.retained.declaredValueSlabs) > 0 {
		releaseColumnDeclaredValueSlabs(p.retained.declaredValueSlabs)
	}
	p.typedBatch.release()
	if p.walPayloadLease != nil {
		releaseCommandWALPayloadBuf(p.walPayloadLease)
		p.walPayloadLease = nil
	}
	p.ids, p.documents, p.entries, p.retained, p.typedBatch, p.preparedTypedImage, p.walPayload = nil, nil, nil, columnRetainedPayloadStorageDocuments{}, nil, nil, nil
	p.meta = CollectionMeta{}
	p.collection = nil
}

// Abandon discards uncommitted memory. It never changes durable state.
func (p *PreparedInsertBatch) Abandon() {
	if p != nil && p.state.CompareAndSwap(0, 1) {
		p.release()
	}
}

// Commit consumes the prepared batch once and returns only after its original
// exact physical seal receipt completes.
// PreparedInsertSealReceipt tracks physical root sealing for an accepted
// durable PreparedInsertBatch commit. Command-WAL durability and column asset
// stability are already guaranteed when CommitWithSealReceipt returns; callers
// may pipeline subsequent batches while awaiting Wait(ctx) so the
// root-publication coordinator coalesces physical root seals.
type PreparedInsertSealReceipt struct {
	receipt rootpublication.PhysicalSealReceipt
	sealed  bool
}

func (r PreparedInsertSealReceipt) Valid() bool {
	return r.sealed || r.receipt.Valid()
}

func (r PreparedInsertSealReceipt) Wait(ctx context.Context) error {
	if r.sealed {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := r.receipt.Wait(ctx); err != nil {
		return commitAmbiguousError("PreparedInsertBatch sealed completion", err)
	}
	return nil
}

// CommitPreparedInsertBatch consumes a PreparedInsertBatch created by
// PrepareInsertBatchOwned on this collection and commits it atomically.
func (c *Collection) CommitPreparedInsertBatch(prepared *PreparedInsertBatch) ([][]byte, error) {
	if c == nil {
		return nil, errCollectionNil
	}
	if prepared == nil {
		return nil, errors.New("collections: prepared insert is nil")
	}
	if prepared.collection != c {
		return nil, errors.New("collections: prepared insert belongs to a different collection")
	}
	return prepared.Commit()
}

func (p *PreparedInsertBatch) Commit() ([][]byte, error) {
	resultIDs, receipt, err := p.CommitWithSealReceipt()
	if err != nil {
		return resultIDs, err
	}
	if err := receipt.Wait(context.Background()); err != nil {
		return resultIDs, err
	}
	return resultIDs, nil
}

func (p *PreparedInsertBatch) CommitWithSealReceipt() ([][]byte, PreparedInsertSealReceipt, error) {
	if p != nil && p.collection != nil && p.collection.RLSEnabled() {
		return nil, PreparedInsertSealReceipt{}, ErrRLSMissingPrincipal
	}
	if p == nil || !p.state.CompareAndSwap(0, 1) {
		return nil, PreparedInsertSealReceipt{}, errors.New("collections: prepared insert already consumed")
	}
	switch p.mode {
	case prepRowInsertModeHybridHTAP:
		return p.prepHybridCommitWithSealReceipt()
	case prepRowInsertModeRowStore:
		return p.prepRowCommitWithSealReceipt()
	}
	if p.nativeTxn != nil {
		defer p.release()
		if p.collection.manager.isClosing() {
			return nil, PreparedInsertSealReceipt{}, errors.Join(backenddb.ErrClosed, p.nativeTxn.Close())
		}
		if err := p.nativeTxn.commit(true); err != nil {
			return nil, PreparedInsertSealReceipt{}, err
		}
		return p.ids, PreparedInsertSealReceipt{sealed: true}, nil
	}
	var intent *backenddb.CommandWALIntent
	defer func() {
		intent.ReleaseSealedReceipt()
		intent = nil
		p.release()
	}()
	c := p.collection
	// Materialization owns schema, vector admission, mutation and staging only
	// inside this scope. Exact physical sealing is awaited after every lease has
	// unwound, so another publisher or Close can provide the required progress.
	resultIDs, err := func() ([][]byte, error) {
		unlockSchema := c.lockCollectionSchemaRead()
		defer unlockSchema()
		admissionState := c.lockCollectionCommandWALAdmission()
		admission := &admissionState
		defer admission.unlock()
		var err error
		if p.walPayload != nil && c.db != nil && c.db.CommandWALEnabled() &&
			c.db.DurabilityMode() == p.walDurability && c.currentMeta().Name == p.meta.Name {
			intent, err = c.db.NewTrustedCommandWALIntent(
				commitlog.CommandKindCollectionInsertBatchByID,
				commitlog.CommandScopeCollection,
				commitlog.PayloadFormatCollectionInsertBatchByIDV1,
				p.walPayload,
			)
		} else {
			intent, err = c.newCollectionInsertCommandWALIntent(collectionDocumentsFromNoIndexEntries(p.entries), nil, nil)
		}
		if err != nil {
			return nil, err
		}
		if intent == nil {
			return nil, ErrPreparedInsertIneligible
		}
		if err = intent.PrepareSealedReceipt(); err != nil {
			return nil, err
		}
		resultIDs, err := c.insertBatchWithCommandWALIntentSchemaLocked(p.ids, p.documents, false, nil, intent,
			insertBatchExecutionOptions{admission: admission, returnResultIDs: true, prepared: p})
		if err == nil {
			err = commitAmbiguousError("PreparedInsertBatch vector index maintenance", c.notifyVectorIndexesUpsert(resultIDs))
		}
		return resultIDs, c.invalidateVectorIndexCoverageOnAcceptedMutation(err)
	}()
	if err != nil {
		return resultIDs, PreparedInsertSealReceipt{}, err
	}
	return resultIDs, PreparedInsertSealReceipt{receipt: intent.ExactSealedReceipt()}, nil
}
