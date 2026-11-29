package collections

import (
	"errors"
	"fmt"
	"strings"
	"unsafe"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
)

// Native preparation keeps the existing transaction's single opening and typed
// projection. Nested/aggregate prepared input also passes the maintained full
// semantic collector before declared fields are stripped, preserving its
// original input limits without constructing a discarded encoded carrier.
func (c *Collection) prepareNativeInsertBatchOwned(ids, documents [][]byte, maxOwnedBytes int64) (prepared *PreparedInsertBatch, resultErr error) {
	if c.manager.isClosing() {
		return nil, backenddb.ErrClosed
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
	// The handle's immutable schema permits rejecting unsupported requests and
	// limits before capturing an opening. Validate the actual bound schema too.
	if err := validatePreparedInsert(c.currentMeta(), ids, documents, maxOwnedBytes); err != nil {
		return nil, err
	}
	if err := nativeTypedProfile(c.nativeJSON.db, c.currentMeta()); err != nil {
		return nil, err
	}
	owned, reserve, err := nativePreparedInsertBudget(c.currentMeta(), ids, documents)
	if err != nil {
		return nil, err
	}
	if owned > maxOwnedBytes || reserve > maxOwnedBytes-owned {
		return nil, fmt.Errorf("%w: native prepared bytes %d plus commit reserve %d exceed %d", ErrPreparedInsertResourceLimit, owned, reserve, maxOwnedBytes)
	}
	tx, err := c.nativeJSON.Begin(c.name)
	if err != nil {
		return nil, err
	}
	defer func() {
		if resultErr != nil {
			resultErr = errors.Join(resultErr, tx.Close())
		}
	}()
	meta := tx.bindings[0].probe.meta
	if err := validatePreparedInsert(meta, ids, documents, maxOwnedBytes); err != nil {
		return nil, err
	}
	owned, reserve, err = nativePreparedInsertBudget(meta, ids, documents)
	if err != nil {
		return nil, err
	}
	if owned > maxOwnedBytes || reserve > maxOwnedBytes-owned {
		return nil, fmt.Errorf("%w: native prepared bytes %d plus commit reserve %d exceed %d", ErrPreparedInsertResourceLimit, owned, reserve, maxOwnedBytes)
	}
	fullInput := len(meta.Options.ColumnStore.AggregateMetadata) != 0
	for _, col := range meta.Options.ColumnStore.Columns {
		fullInput = fullInput || strings.Contains(col.Path, ".")
	}
	if fullInput {
		// Reuse the already bounded request's materializer/parser envelope
		// under the original allocator. Validation must see declared subtrees
		// before the native residual transform can remove them. The separate
		// publisher allowance is not parser credit or an allocator admission.
		capacity := reserve - preparedInsertPublisherReserveBytes()
		lease, err := tx.core.NativeAllocator().AdmitNativeBytes(uint64(capacity))
		if err != nil {
			return nil, err
		}
		err = nativePreparedInsertValidateFullInput(*meta.Options.ColumnStore, ids, documents, capacity)
		// The helper has dropped every temporary stream/declared-row alias
		// before this original receipt is refunded or staging begins.
		lease.Close()
		if err != nil {
			return nil, err
		}
	}
	if err := tx.InsertBatch(ids, documents); err != nil {
		return nil, err
	}
	if err := tx.admitStage(&tx.bindings[0], memtable.COWAllocationCharge(uint64(unsafe.Sizeof(PreparedInsertBatch{})))); err != nil {
		return nil, err
	}
	// The canonical command and projection already own independent input
	// copies. Keep result IDs in request order without borrowing either backing.
	resultIDs, err := cloneBatchDocumentIDs(ids)
	if err != nil {
		return nil, err
	}
	return &PreparedInsertBatch{collection: c, nativeTxn: tx, ids: resultIDs, ownedBytes: owned, commitReserve: reserve}, nil
}

// Keep the maintained prepared cursor's depth, descriptor, key/path, interning
// and emission quotas, including for declared fields absent from the residual.
// Its original fixed reserve and raw-size guard also cover the encoder/output
// checks that follow collection in full construction; no output is retained here.
// With local scratch, raw capacity and the pinned zstd maximum fit the fixed
// reserve. Declared string backing is debited from the remaining block quota,
// so final backing also fits fixed-reserve-minus-encoder plus quota.used.
func nativePreparedInsertValidateFullInput(cfg ColumnStoreConfig, ids, documents [][]byte, capacity int64) error {
	blockBudgets, err := columnRetainedSemanticStreamV1BlockBudgets(ids, documents, capacity, true)
	if err != nil {
		return err
	}
	if len(documents) == 0 {
		return nil
	}
	declaredPathTrie, boundedDeclaredRows := columnRetainedSemanticStreamV1DeclaredPathTrieForConfig(cfg, ids, len(documents))
	if !boundedDeclaredRows {
		return fmt.Errorf("%w: prepared declared rows require the bounded semantic cursor", ErrPreparedInsertIneligible)
	}
	if blockBudgets == nil {
		return fmt.Errorf("%w: full-input validation requires bounded semantic credit", ErrPreparedInsertResourceLimit)
	}
	retainedSkipTrie := columnRetainedSemanticStreamV1RetainedSkipTrieForConfig(cfg)
	for blockIdx, budget := range blockBudgets {
		start := blockIdx * columnRetainedSemanticStreamV1BlockRows
		end := min(start+columnRetainedSemanticStreamV1BlockRows, len(documents))
		// Bounded preparation always disables the recursive root fast path.
		// Each block's temporary aliases end before the next block is collected.
		if _, _, _, err := collectColumnRetainedSemanticStreamV1StorageBlockWithIDsConstruction(
			cfg, ids, documents, start, end, columnRetainedSemanticStreamV1RootFastPathPlan{}, false,
			retainedSkipTrie, declaredPathTrie, true, budget, true,
		); err != nil {
			return err
		}
	}
	return nil
}

// The request envelope reuses the native parser/materializer capacity formulas.
// Residual JSON can escape each source byte six times. Scalar strings cannot
// exceed their source; charge both string and byte backing for construction.
// Existing native receipts remain the allocation authority; this envelope only
// checks the public caller's request limit, including input ownership and results.
// Shared opening state and unrelated commands in a checkpoint retain their own
// original engine receipts and are not attributed to this request.
func nativePreparedInsertBudget(meta CollectionMeta, ids, documents [][]byte) (owned, reserve int64, err error) {
	// Use the same schema-cell parser and constructor envelopes as staging.
	retained, scratch, err := nativeTypedStageCapacity(meta, ids, documents)
	if err != nil {
		return 0, 0, err
	}
	source, err := nativeTypedManifestAppendCapacity(meta)
	if err != nil {
		return 0, 0, err
	}
	for i, doc := range documents {
		residual, e := nativeTypedCheckedMul(uint64(len(doc)), 6)
		if e != nil {
			return 0, 0, e
		}
		if e = nativeTypedCheckedAdd(&residual, 2); e != nil {
			return 0, 0, e
		}
		row, e := nativeTypedDeltaRowBuildCapacity(meta, uint64(len(ids[i])), residual)
		if e != nil {
			return 0, 0, e
		}
		for _, col := range meta.Options.ColumnStore.Columns {
			var backing uint64
			switch col.ValueType {
			case ColumnStoreValueString:
				backing, e = nativeTypedCheckedMul(uint64(len(doc)), 24)
			case ColumnStoreValueFloat32Vector:
				backing, e = nativeTypedCheckedMul(max(uint64(len(doc)), uint64(columnStoreFloat32VectorElementsPerRow(col))), 8*12)
			}
			if e != nil {
				return 0, 0, e
			}
			if e = nativeTypedCheckedAdd(&row, memtable.COWAllocationCharge(backing)); e != nil {
				return 0, 0, e
			}
			// Mirror the actual declared-row aggregate group-string bound
			// before parsing. Each matching spec can repeat this column's
			// whole source-sized string once per row/granule.
			if col.ValueType == ColumnStoreValueString {
				for _, aggregate := range meta.Options.ColumnStore.AggregateMetadata {
					if aggregate.GroupColumn != col.Name {
						continue
					}
					group, e := nativeTypedCheckedMul(uint64(len(doc)), 6)
					if e != nil {
						return 0, 0, e
					}
					if e = nativeTypedCheckedAdd(&row, memtable.COWAllocationCharge(group)); e != nil {
						return 0, 0, e
					}
				}
			}
		}
		if e = nativeTypedCheckedAdd(&source, row); e != nil {
			return 0, 0, e
		}
	}
	build, err := nativeTypedCollectionBuildCapacity(meta, source)
	if err != nil {
		return 0, 0, err
	}
	// Fixed controls plus per-row quota units cover dependency-array growth,
	// original typed headers, canonical member/header copies and result IDs.
	// Eight source copies also cover the original and composite WAL images.
	owned = saturatingAddNonNegativeInt64(preparedInsertMul(8, preparedInsertInputBytes(ids, documents)), preparedInsertMul(4096, int64(len(ids))))
	owned = saturatingAddNonNegativeInt64(owned, 1<<20)
	const maxInt64 = uint64(^uint64(0) >> 1)
	if retained > maxInt64 || scratch > maxInt64 || build > maxInt64 {
		return 0, 0, ErrPreparedInsertResourceLimit
	}
	owned = saturatingAddNonNegativeInt64(owned, int64(retained))
	reserve = saturatingAddNonNegativeInt64(int64(scratch), int64(build))
	reserve = saturatingAddNonNegativeInt64(reserve, preparedInsertPublisherReserveBytes())
	return owned, reserve, nil
}
