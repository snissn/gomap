package collections

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/maphash"
	"strings"
	"unsafe"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/commitlog"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

// BSONSetField describes one top-level BSON field assignment for UpdateBSONSet.
// Nested dotted paths are intentionally not accepted yet; keeping this path
// top-level lets the planner know exactly which secondary indexes can change.
type BSONSetField struct {
	Key   string
	Value bson.RawValue
}

// BSONSetUpdateSpec is an immutable, pre-validated BSON $set field
// specification produced by PrepareBSONSetUpdateSpec. Passing it on
// BSONSetUpdateBatchItem lets concurrent callers run field-key, BSON raw-value,
// and duplicate-key validation off the serialized batch combiner path.
// Callers must not mutate the underlying fields slice or RawValue byte slices
// until the update call returns.
type BSONSetUpdateSpec struct {
	fields       []BSONSetField
	fieldIndexes map[string]int
	prepared     bool
}

// PrepareBSONSetUpdateSpec validates fields for a top-level BSON $set update
// and returns a pre-validated spec. For <= 8 fields this allocates zero heap
// memory; larger field lists pre-build the field lookup index off the
// serialized combiner path. Callers must not mutate fields or RawValue byte
// slices while the returned spec is in use.
func PrepareBSONSetUpdateSpec(fields []BSONSetField) (BSONSetUpdateSpec, error) {
	u, err := newBSONSetUpdate(fields)
	if err != nil {
		return BSONSetUpdateSpec{}, err
	}
	return BSONSetUpdateSpec{
		fields:       u.fields,
		fieldIndexes: u.fieldIndexes,
		prepared:     true,
	}, nil
}

// Prepared reports whether the spec was produced by PrepareBSONSetUpdateSpec.
func (s BSONSetUpdateSpec) Prepared() bool {
	return s.prepared
}

// Fields returns the validated fields slice held by the spec.
func (s BSONSetUpdateSpec) Fields() []BSONSetField {
	return s.fields
}

// BSONSetUpdateBatchItem describes one structured top-level BSON $set update
// in a batch. DocumentID must be non-empty and unique within the batch.
// Callers may optionally populate Spec via PrepareBSONSetUpdateSpec or
// item.Prepare() before enqueueing onto a batch combiner so validation runs
// off the serialized combiner core.
type BSONSetUpdateBatchItem struct {
	DocumentID []byte
	Fields     []BSONSetField
	Spec       BSONSetUpdateSpec
	// Match, if non-nil, is evaluated against the current stored BSON document
	// before applying Fields. Returning (false, nil) leaves the document
	// untouched and reports Matched=false, Modified=false. Callers must not
	// mutate or retain the slice passed to Match.
	Match func(current []byte) (bool, error)
}

// Prepare validates item.Fields and populates item.Spec in place so subsequent
// batch application skips redundant per-item BSON $set validation on the
// serialized combiner path. Callers must not mutate item.Fields or RawValue
// byte slices until the batch update returns.
func (item *BSONSetUpdateBatchItem) Prepare() error {
	if item == nil {
		return errors.New("collections: nil BSON $set batch item")
	}
	spec, err := PrepareBSONSetUpdateSpec(item.Fields)
	if err != nil {
		item.Spec = BSONSetUpdateSpec{}
		return err
	}
	item.Spec = spec
	return nil
}

func (item BSONSetUpdateBatchItem) effectiveFields() []BSONSetField {
	if item.Fields == nil && item.Spec.prepared {
		return item.Spec.fields
	}
	return item.Fields
}

func (item BSONSetUpdateBatchItem) fieldCount() int {
	return len(item.effectiveFields())
}

func resolveBSONSetUpdate(item BSONSetUpdateBatchItem) (bsonSetUpdate, error) {
	if item.Spec.prepared {
		if item.Fields == nil {
			return bsonSetUpdate{
				fields:       item.Spec.fields,
				fieldIndexes: item.Spec.fieldIndexes,
			}, nil
		}
		if len(item.Fields) == len(item.Spec.fields) && unsafe.SliceData(item.Fields) == unsafe.SliceData(item.Spec.fields) {
			return bsonSetUpdate{
				fields:       item.Spec.fields,
				fieldIndexes: item.Spec.fieldIndexes,
			}, nil
		}
	}
	return newBSONSetUpdate(item.Fields)
}

type bsonSetUpdate struct {
	fields       []BSONSetField
	fieldIndexes map[string]int
}

var errBSONSetRequiresBSONFormat = errors.New("collections: BSON $set update requires BSON document format")

// bsonSetReplacementSlackBytes reserves expected growth beyond the current BSON
// document size so most changed documents append without a second grow.
const (
	bsonSetFieldIndexMapThreshold = 8
	bsonSetReplacementSlackBytes  = 64
)

var bsonSetBatchDocumentIDHashSeed = maphash.MakeSeed()

// UpdateBSONSet applies a structured top-level BSON $set update to one
// document. The collection must use DocumentFormatBSON. Missing documents
// return matched=false. If all assigned values already match the stored
// document, modified=false. Callers must not mutate fields or RawValue byte
// slices until UpdateBSONSet returns.
//
// For no-index collections, this path may stage buffered root runs in WAL-off
// relaxed and WAL-on relaxed modes. In command-WAL (WAL-on) modes, staged
// updates append their deterministic command frame before returning, and
// Flush/Close later publishes the covered roots.
func (c *Collection) UpdateBSONSet(documentID []byte, fields []BSONSetField) (bool, bool, error) {
	if c.RLSEnabled() {
		return false, false, ErrRLSMissingPrincipal
	}
	return c.updateBSONSetUnchecked(documentID, fields)
}

func (c *Collection) updateBSONSetUnchecked(documentID []byte, fields []BSONSetField) (bool, bool, error) {
	if c != nil && c.nativeJSON != nil {
		return c.nativeUpdateBSONSet(documentID, fields)
	}
	if err := validateCollectionUpdateDocumentInput(c, documentID); err != nil {
		return false, false, err
	}
	unlockSchema := c.lockCollectionSchemaRead()
	defer func() { unlockSchema() }()
	if err := c.validateBSONSetDocumentFormat(); err != nil {
		return false, false, err
	}
	spec, err := newBSONSetUpdate(fields)
	if err != nil {
		return false, false, err
	}
	unlockSchema()
	unlockSchema = func() {}
	var matched, modified bool
	if combiner, domain := c.updateFastPathWithoutCreatingCombiner(); combiner != nil {
		matched, modified, err = combiner.update(c, documentID, nil, spec, true)
	} else if domain != nil {
		defer domain.finishInlineUpdateWithoutCombiner()
		domain.observeUpdateCombineInline()
		matched, modified, err = c.updateSingleInlineWithoutCombiner(domain, documentID, nil, spec, true)
	} else if combiner := c.updateCombiner(); combiner != nil {
		matched, modified, err = combiner.update(c, documentID, nil, spec, true)
	} else {
		matched, modified, err = c.updateBSONSetDirect(documentID, spec)
	}
	err = c.invalidateVectorIndexCoverageOnAcceptedMutation(err)
	return matched, modified, err
}

// CanParallelNativeBSONSet reports whether this collection supports concurrent
// optimistic MVCC BSON $set updates without pre-commit serialization (i.e.,
// standalone COW in non-durable fast/relaxed modes).
func (c *Collection) CanParallelNativeBSONSet() bool {
	return c != nil && c.nativeJSON != nil && c.nativeJSON.db != nil && !c.nativeJSON.db.NativeCommandWALGroupCommitActive()
}

// UpdateBSONSetParallel applies one structured top-level BSON $set update
// directly on the native optimistic MVCC path without acquiring the
// collection-level native BSON-set coalescing mutex. It returns contended=true
// if a concurrent row conflict triggered a retry so callers can escalate hot
// keys to serialized batch coalescing.
func (c *Collection) UpdateBSONSetParallel(documentID []byte, fields []BSONSetField) (matched, modified, contended bool, err error) {
	if c.RLSEnabled() {
		return false, false, false, ErrRLSMissingPrincipal
	}
	if c != nil && c.nativeJSON != nil {
		matched, modified, _, contended, err = c.nativeUpdateBSONSetWithJournalObserved(documentID, fields, false)
		return matched, modified, contended, err
	}
	matched, modified, err = c.UpdateBSONSet(documentID, fields)
	return matched, modified, false, err
}

// UpdateBSONSetWithJournalReceipt runs the original singleton BSON update and
// returns any checked journal completion from its final attempt.
func (c *Collection) UpdateBSONSetWithJournalReceipt(documentID []byte, fields []BSONSetField) (matched, modified bool, completion backenddb.NativeJournalCompletion, err error) {
	if c.RLSEnabled() {
		return false, false, completion, ErrRLSMissingPrincipal
	}
	if c != nil && c.nativeJSON != nil && c.manager != nil && c.manager.CanShareStandaloneJournalBoundary() {
		matched, modified, completion, err = c.nativeUpdateBSONSetWithJournal(documentID, fields, true)
		if !c.nativeJSON.db.OwnsNativeJournalCompletion(completion) {
			completion = backenddb.NativeJournalCompletion{}
		}
		return
	}
	matched, modified, err = c.UpdateBSONSet(documentID, fields)
	return
}

func (c *Collection) validateBSONSetDocumentFormat() error {
	if c == nil {
		return errCollectionNil
	}
	if normalizedDocumentFormat(c.metadataForIngress().Options.DocumentFormat) != DocumentFormatBSON {
		return errBSONSetRequiresBSONFormat
	}
	return nil
}

func (c *Collection) updateBSONSetDirect(documentID []byte, spec bsonSetUpdate, admissions ...*collectionCommandWALAdmission) (bool, bool, error) {
	if err := c.validateBSONSetDocumentFormat(); err != nil {
		return false, false, err
	}
	var itemStorage [1]updateBatchItem
	itemStorage[0] = updateBatchItem{
		UpdateBatchItem: UpdateBatchItem{
			DocumentID: documentID,
		},
		bsonSet:    spec,
		hasBSONSet: true,
	}
	items := itemStorage[:]
	admission := collectionCommandWALAdmissionArgument(admissions)
	runBatch := func(mode updateBatchMode) ([]UpdateBatchResult, bool, error) {
		results, batched, err := c.updateBatchOwnedItems(items, mode, admission)
		if admission != nil {
			// An existing admission owns notification/finalization; the owned
			// batch helper only performs these for an admission it acquires.
			if err == nil && batched {
				err = c.notifyAdmittedUpdateResults(items, results)
			}
			err = c.invalidateVectorIndexCoverageOnAcceptedMutation(err)
		}
		return results, batched, err
	}
	mode := updateBatchModeNoSecondaryUniqueIndexChanges
	results, batched, err := runBatch(mode)
	if c.commandWALActive(nil) && err == nil && !batched {
		// updateBatchOwnedItems reports batched=false for this mode only after a
		// planning-time secondary/unique-index rejection, before staging or
		// publishing any write. Retrying in ordinary command-WAL mode therefore
		// cannot double-apply the update.
		results, batched, err = runBatch(updateBatchModeAny)
	}
	if !batched && err == nil {
		if c.commandWALActive(nil) {
			return false, false, errors.New("collections: command WAL BSON $set fallback unexpectedly unbatched")
		}
		return c.updateDirectBSONSet(documentID, spec, admission)
	}
	if err != nil {
		var itemErr *UpdateBatchItemError
		if errors.As(err, &itemErr) && itemErr.Index == 0 && itemErr.Err != nil {
			return false, false, itemErr.Err
		}
		return false, false, err
	}
	if len(results) != 1 {
		return false, false, fmt.Errorf("collections: BSON $set result count %d for single update", len(results))
	}
	return results[0].Matched, results[0].Modified, nil
}

// UpdateBSONSetBatchIfNoSecondaryUniqueIndexChanges applies a batch of
// structured top-level BSON $set updates only when no secondary unique index
// value changes in the planning snapshot. This is the BSON-set equivalent of
// UpdateBatchIfNoSecondaryUniqueIndexChanges.
func (c *Collection) UpdateBSONSetBatchIfNoSecondaryUniqueIndexChanges(items []BSONSetUpdateBatchItem) ([]UpdateBatchResult, bool, error) {
	if c.RLSEnabled() {
		return nil, false, ErrRLSMissingPrincipal
	}
	if c != nil && c.nativeJSON != nil {
		if items == nil {
			items = []BSONSetUpdateBatchItem{}
		}
		return c.nativeUpdateBatchMode(nil, updateBatchModeNoSecondaryUniqueIndexChanges, items)
	}
	unlockSchema := c.lockCollectionSchemaRead()
	defer unlockSchema()
	admissionState := c.lockCollectionCommandWALAdmission()
	admission := &admissionState
	defer admission.unlock()
	results, batched, err := c.updateBSONSetBatchSchemaLocked(items, updateBatchModeNoSecondaryUniqueIndexChanges, admission)
	if err == nil && batched {
		err = commitAmbiguousError("UpdateBSONSetBatchIfNoSecondaryUniqueIndexChanges vector index maintenance", c.notifyVectorIndexesBSONSetUpdateBatch(items, results))
	}
	err = c.invalidateVectorIndexCoverageOnAcceptedMutation(err)
	return results, batched, err
}

// UpdateBSONSetBatchIfNoSecondaryUniqueIndexChangesWithJournalReceipt is the
// opt-in operation-completion sibling of the ordinary BSON-set batch API.
// Only a changed, captured ordinary BSON publication can produce a receipt.
// A selected error is terminal even when batched is false: never replay or
// issue another fence to conceal the original completion failure. A batched
// result can report proved logical installation alongside such an error.
// Missing and unchanged rows retain the caller's fresh-fence duty.
func (c *Collection) UpdateBSONSetBatchIfNoSecondaryUniqueIndexChangesWithJournalReceipt(items []BSONSetUpdateBatchItem) (results []UpdateBatchResult, batched bool, completion backenddb.NativeJournalCompletion, err error) {
	if c.RLSEnabled() {
		return nil, false, completion, ErrRLSMissingPrincipal
	}
	if c == nil {
		return nil, false, completion, errCollectionNil
	}
	if c.nativeJSON == nil || c.manager == nil || !c.manager.CanShareStandaloneJournalBoundary() || len(items) == 0 {
		results, batched, err = c.UpdateBSONSetBatchIfNoSecondaryUniqueIndexChanges(items)
		return
	}
	journal := nativeOperationJournal{requested: true}
	results, batched, err = c.nativeUpdateBatchModeWithJournal(nil, updateBatchModeNoSecondaryUniqueIndexChanges, items, nil, &journal)
	// The transaction's checked Close and producer unlock have both completed.
	completion = journal.completion
	if !c.nativeJSON.db.OwnsNativeJournalCompletion(completion) {
		completion = backenddb.NativeJournalCompletion{}
	}
	return
}

// PrepareBSONSetUpdateBatchCommandWAL plans a BSON $set batch without applying
// it and returns the exact replacement documents that must be staged in an
// externally-owned collection update command-WAL frame. It is reserved for R3a
// deterministic apply.
func (c *Collection) PrepareBSONSetUpdateBatchCommandWAL(items []BSONSetUpdateBatchItem) ([]UpdateBatchResult, []commitlog.CollectionDocument, error) {
	if c.RLSEnabled() {
		return nil, nil, ErrRLSMissingPrincipal
	}
	if c == nil {
		return nil, nil, errCollectionNil
	}
	if c.db == nil {
		return nil, nil, errCollectionDBNil
	}
	if err := c.ensureWriteDomainOpen(); err != nil {
		return nil, nil, err
	}
	unlockSchema := c.lockCollectionSchemaRead()
	defer unlockSchema()
	if err := c.validateBSONSetDocumentFormat(); err != nil {
		return nil, nil, err
	}
	if len(items) == 0 {
		c.setLastUpdateStats(CollectionUpdateStats{})
		return nil, nil, nil
	}
	ownedItems, err := prepareBSONSetUpdateBatchItems(items)
	if err != nil {
		return nil, nil, err
	}
	unlockMutation := c.lockMutation()
	defer unlockMutation.Unlock()
	if err := c.flushBufferedWrites(); err != nil {
		return nil, nil, err
	}
	plan, err := c.buildUpdateBatchPlan(ownedItems, updateBatchModeAny, false, nil)
	if err != nil {
		return nil, nil, err
	}
	defer plan.close()
	return cloneBSONSetUpdateBatchResults(plan.results), cloneBSONSetUpdateCommandWALDocuments(plan.commandWALDocuments), nil
}

// UpdateBSONSetBatchWithCommandWALIntent applies the exact BSON $set
// replacement documents that were precomputed and encoded into an
// already-appended collection update command-WAL frame for startup/replay.
// Live append owners use WithPreparedCommandWALMutation before Append; ordinary
// callers use UpdateBSONSet or
// UpdateBSONSetBatchIfNoSecondaryUniqueIndexChanges.
func (c *Collection) UpdateBSONSetBatchWithCommandWALIntent(setItems []BSONSetUpdateBatchItem, commandWALDocuments []commitlog.CollectionDocument, commandWALIntent *backenddb.CommandWALIntent) ([]UpdateBatchResult, error) {
	if c.RLSEnabled() {
		return nil, ErrRLSMissingPrincipal
	}
	if commandWALIntent == nil {
		return nil, errors.New("collections: UpdateBSONSetBatchWithCommandWALIntent requires command WAL intent")
	}
	if c == nil {
		return nil, errCollectionNil
	}
	if c.db == nil {
		return nil, errCollectionDBNil
	}
	if err := c.ensureWriteDomainOpen(); err != nil {
		return nil, err
	}
	unlockSchema := c.lockCollectionSchemaRead()
	defer unlockSchema()
	admissionState := c.lockCollectionCommandWALAdmission()
	admission := &admissionState
	defer admission.unlock()
	if err := c.validateBSONSetDocumentFormat(); err != nil {
		return nil, err
	}
	if _, err := prepareBSONSetUpdateBatchItems(setItems); err != nil {
		return nil, err
	}
	if err := validateBSONSetCommandWALDocumentsForItems(setItems, commandWALDocuments); err != nil {
		return nil, err
	}
	ids, documents := bsonSetCommandWALDocumentsBatchInput(commandWALDocuments)
	replacementItems, err := replaceBatchUpdateItems(ids, documents)
	if err != nil {
		return nil, err
	}
	ownedItems, err := prepareUpdateBatchItems(replacementItems)
	if err != nil {
		return nil, err
	}
	if err := c.requireColumnStoreCommandWAL(c.currentMeta(), commandWALIntent); err != nil {
		return nil, err
	}
	if err := requireColumnStoreWriteOperationSupported(c.currentMeta(), ColumnPublishOperationUpdate); err != nil {
		return nil, err
	}
	results, batched, err := c.updateBatchOwnedItemsWithCommandWALIntent(ownedItems, updateBatchModeAny, commandWALIntent, admission)
	if err == nil && !batched {
		err = errors.New("collections: command WAL BSON $set update unexpectedly unbatched")
	}
	if err == nil {
		err = commitAmbiguousError("UpdateBSONSetBatchWithCommandWALIntent vector index maintenance", c.notifyVectorIndexesUpdateBatch(replacementItems, results))
	}
	return results, c.invalidateVectorIndexCoverageOnAcceptedMutation(err)
}

func validateBSONSetCommandWALDocumentsForItems(items []BSONSetUpdateBatchItem, docs []commitlog.CollectionDocument) error {
	itemIDs := make(map[string]struct{}, len(items))
	for _, item := range items {
		itemIDs[string(item.DocumentID)] = struct{}{}
	}
	seenDocs := make(map[string]struct{}, len(docs))
	for i, doc := range docs {
		if len(doc.ID) == 0 {
			return fmt.Errorf("collections: BSON $set command WAL document id cannot be empty at index %d", i)
		}
		if len(doc.Document) == 0 {
			return fmt.Errorf("collections: BSON $set command WAL document cannot be empty at index %d", i)
		}
		key := string(doc.ID)
		if _, ok := itemIDs[key]; !ok {
			return fmt.Errorf("collections: BSON $set command WAL document id %q was not preflighted", string(doc.ID))
		}
		if _, ok := seenDocs[key]; ok {
			return fmt.Errorf("%w at command WAL document index %d", ErrDuplicateDocumentID, i)
		}
		seenDocs[key] = struct{}{}
	}
	return nil
}

func bsonSetCommandWALDocumentsBatchInput(docs []commitlog.CollectionDocument) ([][]byte, [][]byte) {
	ids := make([][]byte, len(docs))
	documents := make([][]byte, len(docs))
	for i := range docs {
		ids[i] = docs[i].ID
		documents[i] = docs[i].Document
	}
	return ids, documents
}

func (c *Collection) updateBSONSetBatch(items []BSONSetUpdateBatchItem, mode updateBatchMode) ([]UpdateBatchResult, bool, error) {
	unlockSchema := c.lockCollectionSchemaRead()
	defer unlockSchema()
	return c.updateBSONSetBatchSchemaLocked(items, mode)
}

func (c *Collection) updateBSONSetBatchSchemaLocked(items []BSONSetUpdateBatchItem, mode updateBatchMode, admissions ...*collectionCommandWALAdmission) ([]UpdateBatchResult, bool, error) {
	admission := collectionCommandWALAdmissionArgument(admissions)
	if admission == nil {
		admissionState := c.lockCollectionCommandWALAdmission()
		admission = &admissionState
		defer admission.unlock()
	}
	if c == nil {
		return nil, false, errCollectionNil
	}
	if c.db == nil {
		return nil, false, errCollectionDBNil
	}
	if err := c.ensureWriteDomainOpen(); err != nil {
		return nil, false, err
	}
	if err := c.validateBSONSetDocumentFormat(); err != nil {
		return nil, false, err
	}
	if len(items) == 0 {
		c.setLastUpdateStats(CollectionUpdateStats{})
		return nil, true, nil
	}
	ownedItems, err := prepareBSONSetUpdateBatchItems(items)
	if err != nil {
		return nil, false, err
	}
	return c.updateBatchOwnedItems(ownedItems, mode, admission)
}

func cloneBSONSetUpdateBatchResults(results []UpdateBatchResult) []UpdateBatchResult {
	if len(results) == 0 {
		return nil
	}
	return append([]UpdateBatchResult(nil), results...)
}

func cloneBSONSetUpdateCommandWALDocuments(docs []commitlog.CollectionDocument) []commitlog.CollectionDocument {
	if len(docs) == 0 {
		return nil
	}
	out := make([]commitlog.CollectionDocument, len(docs))
	for i := range docs {
		out[i] = commitlog.CollectionDocument{
			ID:       bytes.Clone(docs[i].ID),
			Document: bytes.Clone(docs[i].Document),
		}
	}
	return out
}

func prepareBSONSetUpdateBatchItems(items []BSONSetUpdateBatchItem) ([]updateBatchItem, error) {
	out := make([]updateBatchItem, len(items))
	var specsBuf [32]bsonSetUpdate
	var specs []bsonSetUpdate
	if len(items) <= len(specsBuf) {
		specs = specsBuf[:0]
	} else {
		specs = make([]bsonSetUpdate, 0, len(items))
	}
	specs, err := prepareBSONSetUpdateSpecsInto(items, specs)
	if err != nil {
		return nil, err
	}
	for i := range items {
		out[i] = newBSONSetUpdateBatchItem(items[i].DocumentID, specs[i])
		out[i].bsonSetMatch = items[i].Match
	}
	return out, nil
}

func prepareBSONSetUpdateSpecsInto(items []BSONSetUpdateBatchItem, dst []bsonSetUpdate) ([]bsonSetUpdate, error) {
	n := len(items)
	if cap(dst) < n {
		dst = make([]bsonSetUpdate, n)
	} else {
		dst = dst[:n]
	}
	if n == 1 {
		if len(items[0].DocumentID) == 0 {
			return nil, fmt.Errorf("collections: document id cannot be empty at index %d", 0)
		}
		spec, err := resolveBSONSetUpdate(items[0])
		if err != nil {
			return nil, updateBatchItemError(0, err)
		}
		dst[0] = spec
		return dst, nil
	}
	if n <= 8 {
		for i, item := range items {
			if len(item.DocumentID) == 0 {
				return nil, fmt.Errorf("collections: document id cannot be empty at index %d", i)
			}
			for j := 0; j < i; j++ {
				if bytes.Equal(items[j].DocumentID, item.DocumentID) {
					return nil, fmt.Errorf("%w at index %d", ErrDuplicateDocumentID, i)
				}
			}
			spec, err := resolveBSONSetUpdate(item)
			if err != nil {
				return nil, updateBatchItemError(i, err)
			}
			dst[i] = spec
		}
		return dst, nil
	}
	if n <= 64 {
		var table [128]uint8
		var hashes [64]uint64
		for i, item := range items {
			if len(item.DocumentID) == 0 {
				return nil, fmt.Errorf("collections: document id cannot be empty at index %d", i)
			}
			hash := maphash.Bytes(bsonSetBatchDocumentIDHashSeed, item.DocumentID)
			hashes[i] = hash
			slot := int(hash & 127)
			for {
				entry := table[slot]
				if entry == 0 {
					table[slot] = uint8(i + 1)
					break
				}
				prev := int(entry - 1)
				if hashes[prev] == hash && bytes.Equal(items[prev].DocumentID, item.DocumentID) {
					return nil, fmt.Errorf("%w at index %d", ErrDuplicateDocumentID, i)
				}
				slot = (slot + 1) & 127
			}
			spec, err := resolveBSONSetUpdate(item)
			if err != nil {
				return nil, updateBatchItemError(i, err)
			}
			dst[i] = spec
		}
		return dst, nil
	}
	// Fast path for large batches already sorted in strictly ascending
	// DocumentID order (common for indexed range/equality scans): verify strict
	// ordering in O(N) with zero hash-map allocations, falling back to the hash
	// table only if an out-of-order key is encountered.
	sorted := true
	for i, item := range items {
		if len(item.DocumentID) == 0 {
			return nil, fmt.Errorf("collections: document id cannot be empty at index %d", i)
		}
		if i > 0 {
			cmp := bytes.Compare(items[i-1].DocumentID, item.DocumentID)
			if cmp == 0 {
				return nil, fmt.Errorf("%w at index %d", ErrDuplicateDocumentID, i)
			}
			if cmp > 0 {
				sorted = false
				break
			}
		}
		spec, err := resolveBSONSetUpdate(item)
		if err != nil {
			return nil, updateBatchItemError(i, err)
		}
		dst[i] = spec
	}
	if sorted {
		return dst, nil
	}
	seen := make(map[uint64]int, n)
	var collisions map[uint64][]int
	for i, item := range items {
		if len(item.DocumentID) == 0 {
			return nil, fmt.Errorf("collections: document id cannot be empty at index %d", i)
		}
		hash := maphash.Bytes(bsonSetBatchDocumentIDHashSeed, item.DocumentID)
		if first, ok := seen[hash]; ok {
			if bytes.Equal(items[first].DocumentID, item.DocumentID) {
				return nil, fmt.Errorf("%w at index %d", ErrDuplicateDocumentID, i)
			}
			for _, prev := range collisions[hash] {
				if bytes.Equal(items[prev].DocumentID, item.DocumentID) {
					return nil, fmt.Errorf("%w at index %d", ErrDuplicateDocumentID, i)
				}
			}
			if collisions == nil {
				collisions = make(map[uint64][]int)
			}
			collisions[hash] = append(collisions[hash], i)
		} else {
			seen[hash] = i
		}
		spec, err := resolveBSONSetUpdate(item)
		if err != nil {
			return nil, updateBatchItemError(i, err)
		}
		dst[i] = spec
	}
	return dst, nil
}

func newBSONSetUpdate(fields []BSONSetField) (bsonSetUpdate, error) {
	spec := bsonSetUpdate{}
	if len(fields) == 0 {
		return spec, nil
	}
	if len(fields) > bsonSetFieldIndexMapThreshold {
		fieldIndex := make(map[string]int, len(fields))
		for i, field := range fields {
			if err := validateBSONSetFieldKey(field.Key); err != nil {
				return bsonSetUpdate{}, fmt.Errorf("collections: BSON $set field %q key: %w", field.Key, err)
			}
			if err := validateBSONSetRawValue(field.Value); err != nil {
				return bsonSetUpdate{}, fmt.Errorf("collections: BSON $set field %q value: %w", field.Key, err)
			}
			if _, exists := fieldIndex[field.Key]; exists {
				return bsonSetUpdate{}, fmt.Errorf("collections: duplicate BSON $set field %q", field.Key)
			}
			fieldIndex[field.Key] = i
		}
		spec.fields = fields
		spec.fieldIndexes = fieldIndex
		return spec, nil
	}
	for i, field := range fields {
		if err := validateBSONSetFieldKey(field.Key); err != nil {
			return bsonSetUpdate{}, fmt.Errorf("collections: BSON $set field %q key: %w", field.Key, err)
		}
		if err := validateBSONSetRawValue(field.Value); err != nil {
			return bsonSetUpdate{}, fmt.Errorf("collections: BSON $set field %q value: %w", field.Key, err)
		}
		for j := 0; j < i; j++ {
			if fields[j].Key == field.Key {
				return bsonSetUpdate{}, fmt.Errorf("collections: duplicate BSON $set field %q", field.Key)
			}
		}
	}
	spec.fields = fields
	return spec, nil
}

func validateBSONSetFieldKey(key string) error {
	if key == "" {
		return errors.New("field name cannot be empty")
	}
	if key == "_id" {
		return errors.New("cannot modify _id")
	}
	if strings.Contains(key, ".") {
		return errors.New("currently supports top-level fields only")
	}
	if strings.HasPrefix(key, "$") {
		return errors.New("field names cannot start with $")
	}
	if strings.Contains(key, "\x00") {
		return errors.New("field names cannot contain NUL")
	}
	return nil
}

func validateBSONSetRawValue(value bson.RawValue) error {
	_, rem, ok := bsoncore.ReadValue(value.Value, bsoncore.Type(value.Type))
	if !ok || len(rem) != 0 {
		return errors.New("invalid BSON raw value")
	}
	return nil
}

func (u bsonSetUpdate) fieldIndex(key string) int {
	if u.fieldIndexes != nil {
		idx, ok := u.fieldIndexes[key]
		if ok {
			return idx
		}
		return -1
	}
	for i := range u.fields {
		if u.fields[i].Key == key {
			return i
		}
	}
	return -1
}

func (u bsonSetUpdate) fieldIndexBytes(key []byte) int {
	if u.fieldIndexes != nil {
		// elem.KeyBytes returns a stable slice into current for the duration of
		// apply. The unsafe string is used only for this map lookup and is never
		// retained, so it cannot outlive or observe mutation of the BSON buffer.
		idx, ok := u.fieldIndexes[unsafeStringFromBytes(key)]
		if ok {
			return idx
		}
		return -1
	}
	for i := range u.fields {
		if bytesEqualString(key, u.fields[i].Key) {
			return i
		}
	}
	return -1
}

func unsafeStringFromBytes(b []byte) string {
	if len(b) == 0 {
		return ""
	}
	return unsafe.String(unsafe.SliceData(b), len(b))
}

func (u bsonSetUpdate) apply(current []byte) ([]byte, bool, error) {
	_, replacement, changed, err := u.appendReplacement(nil, current)
	return replacement, changed, err
}

// nextBSONElement parses one BSON element at the start of rem using a fast
// inline stepper for common BSON 1.1 types, falling back to bsoncore.ReadElement
// for rare or malformed elements so validation errors stay identical.
func nextBSONElement(rem []byte) (elemType bsoncore.Type, key, valData []byte, elemLen int, ok bool) {
	if len(rem) < 2 {
		return 0, nil, nil, 0, false
	}
	t := rem[0]
	nul := bytes.IndexByte(rem[1:], 0)
	if nul < 0 {
		return 0, nil, nil, 0, false
	}
	key = rem[1 : 1+nul]
	valStart := 2 + nul
	var valLen int
	switch t {
	case 0x01, 0x09, 0x11, 0x12: // Double, DateTime, Timestamp, Int64
		valLen = 8
	case 0x10: // Int32
		valLen = 4
	case 0x08: // Boolean
		if valStart >= len(rem) || rem[valStart] > 1 {
			return nextBSONElementFallback(rem)
		}
		valLen = 1
	case 0x07: // ObjectID
		valLen = 12
	case 0x13: // Decimal128
		valLen = 16
	case 0x0A, 0xFF, 0x7F, 0x06: // Null, MinKey, MaxKey, Undefined
		valLen = 0
	case 0x02, 0x0D, 0x0E: // String, JavaScript, Symbol
		if valStart+4 > len(rem) {
			return nextBSONElementFallback(rem)
		}
		slen := int(int32(binary.LittleEndian.Uint32(rem[valStart : valStart+4])))
		if slen < 1 || slen > len(rem)-valStart-4 || rem[valStart+4+slen-1] != 0 {
			return nextBSONElementFallback(rem)
		}
		valLen = 4 + slen
	case 0x03, 0x04: // Embedded Document, Array
		if valStart+4 > len(rem) {
			return nextBSONElementFallback(rem)
		}
		dlen := int(int32(binary.LittleEndian.Uint32(rem[valStart : valStart+4])))
		if dlen < 5 || dlen > len(rem)-valStart || rem[valStart+dlen-1] != 0 {
			return nextBSONElementFallback(rem)
		}
		valLen = dlen
	case 0x05: // Binary
		if valStart+5 > len(rem) {
			return nextBSONElementFallback(rem)
		}
		blen := int(int32(binary.LittleEndian.Uint32(rem[valStart : valStart+4])))
		if blen < 0 || blen > len(rem)-valStart-5 {
			return nextBSONElementFallback(rem)
		}
		valLen = 5 + blen
	default:
		return nextBSONElementFallback(rem)
	}
	valEnd := valStart + valLen
	if valEnd > len(rem) {
		return nextBSONElementFallback(rem)
	}
	return bsoncore.Type(t), key, rem[valStart:valEnd], valEnd, true
}

func nextBSONElementFallback(rem []byte) (elemType bsoncore.Type, key, valData []byte, elemLen int, ok bool) {
	elem, _, elemOK := bsoncore.ReadElement(rem)
	if !elemOK {
		return 0, nil, nil, 0, false
	}
	val := elem.Value()
	return val.Type, elem.KeyBytes(), val.Data, len(elem), true
}

// appendReplacement appends changed replacements to dst and returns both the
// possibly-grown dst and the replacement document view. When unchanged,
// replacement aliases current. When changed, replacement aliases the returned
// dst. On error, the returned dst is restored to its original length while
// preserving any grown backing store for caller reuse.
func (u bsonSetUpdate) appendReplacement(dst, current []byte) (returned []byte, replacement []byte, changed bool, err error) {
	if len(u.fields) == 0 {
		return dst, current, false, nil
	}
	if returned, replacement, changed, ok, fastErr := u.appendSameShapeReplacement(dst, current); ok || fastErr != nil {
		return returned, replacement, changed, fastErr
	}
	return u.appendReplacementNoSameShape(dst, current)
}

func (u bsonSetUpdate) appendReplacementNoSameShape(dst, current []byte) (returned []byte, replacement []byte, changed bool, err error) {
	start := len(dst)
	var out []byte
	resetDst := func() []byte {
		if changed && out != nil {
			return out[:start]
		}
		return dst[:start]
	}
	defer func() {
		if recovered := recover(); recovered != nil {
			returned = resetDst()
			replacement = nil
			changed = false
			err = collectionUpdatePanicError("structured", recovered)
		}
	}()
	if len(u.fields) == 0 {
		return dst, current, false, nil
	}
	length, rem, ok := bsoncore.ReadLength(current)
	if !ok {
		return resetDst(), nil, false, bsoncore.NewInsufficientBytesError(current, rem)
	}
	if int(length) > len(current) {
		return resetDst(), nil, false, bsoncore.NewDocumentLengthError(int(length), len(current))
	}
	if length < 5 || current[length-1] != 0x00 {
		return resetDst(), nil, false, bsoncore.ErrMissingNull
	}
	length -= 4
	var usedInline [8]bool
	used := usedInline[:]
	if len(u.fields) > len(usedInline) {
		used = make([]bool, len(u.fields))
	} else {
		used = used[:len(u.fields)]
	}
	var idx int32
	initOut := func(elemStart int) {
		changed = true
		if cap(dst)-len(dst) < len(current)+bsonSetReplacementSlackBytes {
			grown := make([]byte, len(dst), len(dst)+len(current)+bsonSetReplacementSlackBytes)
			copy(grown, dst)
			out = grown
		} else {
			out = dst
		}
		idx, out = bsoncore.AppendDocumentStart(out)
		out = append(out, current[4:elemStart]...)
	}
	for length > 1 {
		elemStart := len(current) - len(rem)
		elemType, elemKey, valData, elemLen, elemOK := nextBSONElement(rem)
		if !elemOK {
			return resetDst(), nil, false, bsoncore.NewInsufficientBytesError(current, rem)
		}
		elem := rem[:elemLen]
		rem = rem[elemLen:]
		length -= int32(elemLen)
		replacementFieldIndex := u.fieldIndexBytes(elemKey)
		if replacementFieldIndex < 0 {
			if changed {
				out = append(out, elem...)
			}
			continue
		}
		used[replacementFieldIndex] = true
		field := u.fields[replacementFieldIndex]
		value := field.Value
		if elemType == bsoncore.Type(value.Type) && bytes.Equal(valData, value.Value) {
			if changed {
				out = append(out, elem...)
			}
			continue
		}
		if !changed {
			initOut(elemStart)
		}
		out = bsoncore.AppendValueElement(out, field.Key, bsoncore.Value{
			Type: bsoncore.Type(value.Type),
			Data: value.Value,
		})
	}
	for i, field := range u.fields {
		if used[i] {
			continue
		}
		value := field.Value
		if !changed {
			initOut(len(current) - len(rem))
		}
		out = bsoncore.AppendValueElement(out, field.Key, bsoncore.Value{
			Type: bsoncore.Type(value.Type),
			Data: value.Value,
		})
	}
	if len(rem) < 1 || rem[0] != 0x00 {
		return resetDst(), nil, false, bsoncore.ErrMissingNull
	}
	if !changed {
		return dst[:start], current, false, nil
	}
	raw, err := bsoncore.AppendDocumentEnd(out, idx)
	if err != nil {
		return resetDst(), nil, false, err
	}
	return raw, raw[start:len(raw):len(raw)], true, nil
}

// patchSameShapeInPlace mutates current in place when every $set field already
// exists in current with the exact same BSON type and byte length. Callers MUST
// exclusively own current and must not retain any immutable alias to it.
func (u bsonSetUpdate) patchSameShapeInPlace(current []byte) (changed bool, ok bool) {
	changed, ok, _ = u.patchSameShapeOrDetectPureAppend(current)
	return changed, ok
}

// patchSameShapeOrDetectPureAppend mutates current in place when every $set
// field already exists in current with the exact same BSON type and byte
// length. When current is a validated BSON document and none of u.fields exist
// in it, it returns pureAppend=true (without mutating current) so callers can
// append the new fields directly without rescanning current.
func (u bsonSetUpdate) patchSameShapeOrDetectPureAppend(current []byte) (changed bool, ok bool, pureAppend bool) {
	if len(u.fields) == 0 {
		return false, true, false
	}
	if len(current) < 5 {
		return false, false, false
	}
	docEnd := int(int32(binary.LittleEndian.Uint32(current[:4])))
	if docEnd < 5 || docEnd > len(current) || current[docEnd-1] != 0x00 {
		return false, false, false
	}
	var usedInline [8]bool
	used := usedInline[:]
	if len(u.fields) > len(usedInline) {
		used = make([]bool, len(u.fields))
	} else {
		used = used[:len(u.fields)]
	}
	type sameShapePatch struct {
		offset   int
		fieldIdx int
	}
	var patchesInline [8]sameShapePatch
	patchCount := 0
	patchesOverflow := false
	anyUsed := false
	remaining := current[4:docEnd]
	for len(remaining) > 1 {
		elemStart := docEnd - len(remaining)
		elemType, elemKey, valData, elemLen, elemOK := nextBSONElement(remaining)
		if !elemOK {
			return false, false, false
		}
		remaining = remaining[elemLen:]
		fieldIdx := u.fieldIndexBytes(elemKey)
		if fieldIdx < 0 {
			continue
		}
		used[fieldIdx] = true
		anyUsed = true
		field := u.fields[fieldIdx]
		if elemType == bsoncore.Type(field.Value.Type) && bytes.Equal(valData, field.Value.Value) {
			continue
		}
		if elemType != bsoncore.Type(field.Value.Type) || len(valData) != len(field.Value.Value) {
			return false, false, false
		}
		valueOffset := elemStart + elemLen - len(valData)
		if patchCount < len(patchesInline) {
			patchesInline[patchCount] = sameShapePatch{offset: valueOffset, fieldIdx: fieldIdx}
			patchCount++
		} else {
			patchesOverflow = true
		}
		changed = true
	}
	if len(remaining) != 1 || remaining[0] != 0x00 {
		return false, false, false
	}
	if !anyUsed {
		return false, false, true
	}
	for _, fieldUsed := range used {
		if !fieldUsed {
			return false, false, false
		}
	}
	if !changed {
		return false, true, false
	}
	if !patchesOverflow {
		for i := 0; i < patchCount; i++ {
			p := patchesInline[i]
			val := u.fields[p.fieldIdx].Value.Value
			copy(current[p.offset:p.offset+len(val)], val)
		}
	} else {
		remaining = current[4:docEnd]
		for len(remaining) > 1 {
			elemStart := docEnd - len(remaining)
			elemType, elemKey, valData, elemLen, _ := nextBSONElement(remaining)
			remaining = remaining[elemLen:]
			fieldIdx := u.fieldIndexBytes(elemKey)
			if fieldIdx < 0 {
				continue
			}
			field := u.fields[fieldIdx]
			if elemType == bsoncore.Type(field.Value.Type) && bytes.Equal(valData, field.Value.Value) {
				continue
			}
			valueOffset := elemStart + elemLen - len(valData)
			copy(current[valueOffset:valueOffset+len(field.Value.Value)], field.Value.Value)
		}
	}
	return true, true, false
}

// appendPureAppendReplacementWithCapHint builds a replacement document for a
// pre-validated BSON document where none of u.fields already exist, avoiding a
// second element-by-element scan of current.
func (u bsonSetUpdate) appendPureAppendReplacementWithCapHint(current []byte, growCapHint int) []byte {
	docEnd := int(int32(binary.LittleEndian.Uint32(current[:4])))
	needCap := docEnd
	for _, field := range u.fields {
		needCap += 1 + len(field.Key) + 1 + len(field.Value.Value)
	}
	if growCapHint > needCap {
		needCap = growCapHint
	}
	out := make([]byte, 4, needCap)
	out = append(out, current[4:docEnd-1]...)
	for _, field := range u.fields {
		out = bsoncore.AppendValueElement(out, field.Key, bsoncore.Value{
			Type: bsoncore.Type(field.Value.Type),
			Data: field.Value.Value,
		})
	}
	out = append(out, 0x00)
	binary.LittleEndian.PutUint32(out[:4], uint32(len(out)))
	return out
}

func (u bsonSetUpdate) appendSameShapeReplacement(dst, current []byte) (returned []byte, replacement []byte, changed bool, ok bool, err error) {
	start := len(dst)
	if len(u.fields) == 0 {
		return dst, current, false, true, nil
	}
	if len(current) < 5 {
		return dst[:start], nil, false, false, nil
	}
	docEnd := int(int32(binary.LittleEndian.Uint32(current[:4])))
	if docEnd < 5 || docEnd > len(current) || current[docEnd-1] != 0x00 {
		return dst[:start], nil, false, false, nil
	}
	var usedInline [8]bool
	used := usedInline[:]
	if len(u.fields) > len(usedInline) {
		used = make([]bool, len(u.fields))
	} else {
		used = used[:len(u.fields)]
	}
	type sameShapePatch struct {
		offset   int
		fieldIdx int
	}
	var patchesInline [8]sameShapePatch
	patchCount := 0
	patchesOverflow := false
	remaining := current[4:docEnd]
	for len(remaining) > 1 {
		elemStart := docEnd - len(remaining)
		elemType, elemKey, valData, elemLen, elemOK := nextBSONElement(remaining)
		if !elemOK {
			return dst[:start], nil, false, false, nil
		}
		remaining = remaining[elemLen:]
		fieldIdx := u.fieldIndexBytes(elemKey)
		if fieldIdx < 0 {
			continue
		}
		used[fieldIdx] = true
		field := u.fields[fieldIdx]
		if elemType == bsoncore.Type(field.Value.Type) && bytes.Equal(valData, field.Value.Value) {
			continue
		}
		if elemType != bsoncore.Type(field.Value.Type) || len(valData) != len(field.Value.Value) {
			return dst[:start], nil, false, false, nil
		}
		valueOffset := elemStart + elemLen - len(valData)
		if patchCount < len(patchesInline) {
			patchesInline[patchCount] = sameShapePatch{offset: valueOffset, fieldIdx: fieldIdx}
			patchCount++
		} else {
			patchesOverflow = true
		}
		changed = true
	}
	if len(remaining) != 1 || remaining[0] != 0x00 {
		return dst[:start], nil, false, false, nil
	}
	for _, fieldUsed := range used {
		if !fieldUsed {
			return dst[:start], nil, false, false, nil
		}
	}
	if !changed {
		return dst[:start], current, false, true, nil
	}
	out := append(dst, current[:docEnd]...)
	if !patchesOverflow {
		for i := 0; i < patchCount; i++ {
			p := patchesInline[i]
			val := u.fields[p.fieldIdx].Value.Value
			copy(out[start+p.offset:start+p.offset+len(val)], val)
		}
	} else {
		remaining = current[4:docEnd]
		for len(remaining) > 1 {
			elemStart := docEnd - len(remaining)
			elemType, elemKey, valData, elemLen, _ := nextBSONElement(remaining)
			remaining = remaining[elemLen:]
			fieldIdx := u.fieldIndexBytes(elemKey)
			if fieldIdx < 0 {
				continue
			}
			field := u.fields[fieldIdx]
			if elemType == bsoncore.Type(field.Value.Type) && bytes.Equal(valData, field.Value.Value) {
				continue
			}
			valueOffset := elemStart + elemLen - len(valData)
			copy(out[start+valueOffset:start+valueOffset+len(field.Value.Value)], field.Value.Value)
		}
	}
	return out, out[start:len(out):len(out)], true, true, nil
}

func callBSONSetMatchCallback(match func([]byte) (bool, error), current []byte) (matched bool, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			matched = false
			err = collectionUpdatePanicError("structured", recovered)
		}
	}()
	return match(current)
}

func callBSONSetUpdatePatchInPlaceOrPureAppend(update bsonSetUpdate, current []byte) (modified bool, sameShape bool, pureAppend bool, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			modified = false
			sameShape = false
			pureAppend = false
			err = collectionUpdatePanicError("structured", recovered)
		}
	}()
	modified, sameShape, pureAppend = update.patchSameShapeOrDetectPureAppend(current)
	return modified, sameShape, pureAppend, nil
}

func callBSONSetUpdatePatchInPlace(update bsonSetUpdate, current []byte) (modified bool, sameShape bool, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			modified = false
			sameShape = false
			err = collectionUpdatePanicError("structured", recovered)
		}
	}()
	modified, sameShape = update.patchSameShapeInPlace(current)
	return modified, sameShape, nil
}

func callBSONSetUpdateApply(update bsonSetUpdate, current []byte) (replacement []byte, changed bool, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			replacement = nil
			changed = false
			err = collectionUpdatePanicError("structured", recovered)
		}
	}()
	return update.apply(current)
}

func callBSONSetUpdateAppendReplacement(update bsonSetUpdate, dst, current []byte) (out []byte, replacement []byte, changed bool, err error) {
	return update.appendReplacement(dst, current)
}

// callBSONSetUpdateAppendReplacementWithCapHint applies update without
// pre-allocating a full growCapHint buffer when the document is unchanged or
// modified in place (same-shape). On the growing path, it allocates at most
// growCapHint (already admitted by the caller) only once a change is observed,
// without repeating the same-shape scan.
func callBSONSetUpdateAppendReplacementWithCapHint(update bsonSetUpdate, current []byte, growCapHint int) (replacement []byte, changed bool, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			replacement = nil
			changed = false
			err = collectionUpdatePanicError("structured", recovered)
		}
	}()
	if len(update.fields) == 0 {
		return current, false, nil
	}
	if _, repl, mod, ok, fastErr := update.appendSameShapeReplacement(nil, current); ok || fastErr != nil {
		return repl, mod, fastErr
	}
	var dst []byte
	if growCapHint > 0 {
		dst = make([]byte, 0, growCapHint)
	}
	_, repl, mod, applyErr := update.appendReplacementNoSameShape(dst, current)
	return repl, mod, applyErr
}

func callBSONSetUpdateAppendReplacementNoSameShapeWithCapHint(update bsonSetUpdate, current []byte, growCapHint int) (replacement []byte, changed bool, err error) {
	var dst []byte
	if growCapHint > 0 {
		dst = make([]byte, 0, growCapHint)
	}
	_, repl, mod, applyErr := update.appendReplacementNoSameShape(dst, current)
	return repl, mod, applyErr
}

func bsonCoreValueEqualRawValue(left bsoncore.Value, right bson.RawValue) bool {
	return left.Type == bsoncore.Type(right.Type) && bytes.Equal(left.Data, right.Value)
}

func bytesEqualString(b []byte, s string) bool {
	if len(b) != len(s) {
		return false
	}
	for i := range b {
		if b[i] != s[i] {
			return false
		}
	}
	return true
}

func (u bsonSetUpdate) affectedIndexMask(runtimes []indexRuntime, opts collectionOptions) (uint64, bool) {
	if normalizedDocumentFormat(opts.documentFormat) != DocumentFormatBSON || len(runtimes) > 64 {
		return 0, false
	}
	var mask uint64
	for runtimeIdx, runtime := range runtimes {
		affected := false
		paths := runtime.componentPaths
		if len(paths) == 0 {
			paths = [][]string{runtime.path}
		}
		for _, path := range paths {
			if len(path) != 0 && u.fieldIndex(path[0]) >= 0 {
				affected = true
				break
			}
		}
		if !affected && runtime.compiledPartial != nil {
			for _, cond := range runtime.compiledPartial.conditions {
				if len(cond.path) != 0 && u.fieldIndex(cond.path[0]) >= 0 {
					affected = true
					break
				}
			}
		} else if !affected && runtime.def.partialFilter != nil {
			for _, cond := range runtime.def.partialFilter.Conditions {
				path := splitIndexPath(cond.Field)
				if len(path) != 0 && u.fieldIndex(path[0]) >= 0 {
					affected = true
					break
				}
			}
		}
		if affected {
			mask |= uint64(1) << uint(runtimeIdx)
		}
	}
	return mask, true
}

// orderedIndexStateForKnownValidDocumentRuntimeMask extracts only index states
// covered by mask. Callers must pass syntactically valid BSON documents. In the
// BSON $set update planner, current documents are validated by ID snapshot
// capture before old-state extraction, and replacements are validated by ID
// preservation checks before new-state extraction. That avoids rescanning the
// whole document when mask is zero.
func orderedIndexStateForKnownValidDocumentRuntimeMask(document []byte, runtimes []indexRuntime, mask uint64, opts collectionOptions, encoder *indexEncodeArena) (orderedDocumentIndexState, error) {
	if len(runtimes) == 0 {
		return nil, nil
	}
	if encoder == nil {
		encoder = &indexEncodeArena{
			buf:       make([]byte, 0, estimateDocumentIndexEncodeArenaBytes(len(runtimes))),
			valueRefs: make([][]byte, 0, len(runtimes)),
		}
	}
	allMask := uint64(^uint64(0))
	if len(runtimes) < 64 {
		allMask = (uint64(1) << uint(len(runtimes))) - 1
	}
	mask &= allMask
	if mask == 0 {
		return encoder.appendState(len(runtimes)), nil
	}
	if mask == allMask {
		return orderedIndexStateForDocumentWithArena(document, runtimes, opts, encoder)
	}
	state := encoder.appendState(len(runtimes))
	raw := bson.Raw(document)
	for runtimeIdx, runtime := range runtimes {
		if mask&(uint64(1)<<uint(runtimeIdx)) == 0 {
			continue
		}
		if err := appendBSONIndexRuntimeState(raw, state, runtimeIdx, runtime, opts, encoder); err != nil {
			return nil, err
		}
	}
	return state, nil
}
